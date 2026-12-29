use super::*;

impl Table {
    /// Intern a symbol in the shared dictionary, returning its index.
    /// Useful before appending raw [`ColumnData::Symbol`] vectors.
    pub fn intern_symbol(&self, symbol: &str) -> Result<u32> {
        crate::lock(&self.symbols).intern(symbol)
    }

    /// Validate a raw batch against the schema without side effects: column
    /// count, per-column type, equal lengths, bool values in {0,1,2} (2=NULL), raw symbol
    /// indexes known, symbol strings free of NUL bytes.
    fn validate_batch(&self, columns: &[ColumnData]) -> Result<()> {
        if columns.len() != self.schema.len() {
            return Err(Error::BatchColumnCountMismatch {
                expected: self.schema.len(),
                found: columns.len(),
            });
        }
        let expected_rows = columns.first().map_or(0, ColumnData::len);
        for (definition, data) in self.schema.iter().zip(columns.iter()) {
            if data.column_type() != definition.ty {
                return Err(Error::ColumnTypeMismatch {
                    column: definition.name.clone(),
                    expected: definition.ty,
                    found: data.column_type(),
                });
            }
            if data.len() != expected_rows {
                return Err(Error::BatchLengthMismatch {
                    column: definition.name.clone(),
                    expected: expected_rows,
                    found: data.len(),
                });
            }
            match data {
                ColumnData::Bool(values) => {
                    if let Some(&bad) = values.iter().find(|&&v| v > crate::types::BOOL_NULL) {
                        return Err(Error::InvalidBoolValue(bad));
                    }
                }
                ColumnData::Symbol(values) => {
                    let dictionary = crate::lock(&self.symbols);
                    for &index in values {
                        dictionary.validate_index(index)?;
                    }
                }
                ColumnData::SymbolStr(values) => {
                    for value in values.iter().flatten() {
                        if value.contains('\0') {
                            return Err(Error::InvalidSymbol(value.clone()));
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Intern one `SymbolStr` column into dictionary indexes, in
    /// row order. Shared by the owned ([`Table::materialize`]) and
    /// borrowed ([`Table::materialize_borrowed`]) append paths so
    /// both assign dictionary numbers in exactly the same sequence
    /// (column-major over the batch, first-seen order) — replication
    /// convergence depends on it.
    fn intern_symbol_column(&self, values: &[Option<String>]) -> Result<Vec<u32>> {
        let mut dictionary = crate::lock(&self.symbols);
        // Per-batch repeat cache (Phase 7b), as in
        // `data_to_mem_columns`: capped linear cache over
        // the batch's own strings, dictionary on miss.
        let mut cache: Vec<(&str, u32)> = Vec::new();
        let mut indexes = Vec::with_capacity(values.len());
        for value in values {
            match value {
                Some(symbol) => {
                    let idx = match cache.iter().find(|(c, _)| *c == symbol.as_str()) {
                        Some((_, idx)) => *idx,
                        None => {
                            let idx = dictionary.intern(symbol)?;
                            if cache.len() < 64 {
                                cache.push((symbol.as_str(), idx));
                            }
                            idx
                        }
                    };
                    indexes.push(idx);
                }
                None => indexes.push(SYMBOL_NULL),
            }
        }
        Ok(indexes)
    }

    /// Replace `SymbolStr` columns with interned `Symbol` index columns.
    /// Other columns pass through unchanged. Assumes [`Table::validate_batch`]
    /// already ran, so interning cannot fail on invalid symbol text.
    fn materialize(&self, columns: Vec<ColumnData>) -> Result<Vec<ColumnData>> {
        let mut out = Vec::with_capacity(columns.len());
        for (idx, column) in columns.into_iter().enumerate() {
            match column {
                ColumnData::SymbolStr(values)
                    if self.schema.get(idx).is_some_and(|d| d.is_text_var_column()) =>
                {
                    // Declared TEXT/VARCHAR/... (issue #226): written
                    // as per-partition offsets+blob by the writer;
                    // the global dictionary is never touched.
                    out.push(ColumnData::SymbolStr(values));
                }
                ColumnData::SymbolStr(values) => {
                    let indexes = self.intern_symbol_column(&values)?;
                    out.push(ColumnData::Symbol(indexes));
                }
                other => out.push(other),
            }
        }
        Ok(out)
    }

    /// Borrowed counterpart of [`Table::materialize`]: intern every
    /// `SymbolStr` column in place-order and report the indexes as
    /// per-column overrides (`None` for columns written as-is). The
    /// source batch is only read — no `Vec` or `String` in it is
    /// cloned — which is what replication apply needs on its hot
    /// path (`columns.to_vec()` used to deep-copy the whole record,
    /// string allocations included, only for `materialize` to
    /// immediately replace the symbol columns anyway). Assumes
    /// [`Table::validate_batch`] already ran.
    fn materialize_borrowed(&self, columns: &[ColumnData]) -> Result<Vec<Option<Vec<u32>>>> {
        let mut out = Vec::with_capacity(columns.len());
        for (idx, column) in columns.iter().enumerate() {
            match column {
                ColumnData::SymbolStr(values)
                    if self.schema.get(idx).is_some_and(|d| d.is_text_var_column()) =>
                {
                    // Text-var: no override; the writer encodes the
                    // borrowed strings directly (issue #226).
                    out.push(None);
                }
                ColumnData::SymbolStr(values) => {
                    out.push(Some(self.intern_symbol_column(values)?));
                }
                _ => out.push(None),
            }
        }
        Ok(out)
    }

    /// Shared pre-write gate for the owned and borrowed append
    /// paths: writability, batch-vs-schema validation, the
    /// `.closed` fence, and the compressed-generation refusal.
    /// Runs BEFORE any symbol interning, so a refused append has
    /// no dictionary side effects.
    ///
    /// The `.closed` marker is statted on every append, cached
    /// writer or not: `Partition::close` seals a partition without
    /// dropping this table's cached writer (see its docs), so a
    /// cached writer does NOT prove the partition is still open.
    /// One statx per statement is the price of that public
    /// contract. (An earlier fast path skipped the stat when a
    /// writer was cached and broke exactly that contract —
    /// `tests/validation.rs`; the expensive per-statement probes
    /// worth removing were the partition-metadata opens behind
    /// the physical row count, which the writer-cached count in
    /// `physical_row_count_for_date` eliminates instead.) The
    /// compression refusal stays unconditional but is already
    /// syscall-free unless a compression published in this
    /// process since the partition was last probed.
    fn check_appendable(&self, date: Date, columns: &[ColumnData]) -> Result<()> {
        self.ensure_writable()?;
        // Callers hold a `TierWriteGuard` (acquired by `append` /
        // `append_borrowed` before this check), so no move can be in
        // flight for this date here. A writer cached from before a
        // switch is dropped so the append reopens in the new tier.
        if let Some(registry) = &self.tiers {
            if !registry.is_hot_only() {
                let epoch = registry.epoch(date);
                let mut writers = crate::lock(&self.writers);
                if writers
                    .map
                    .get(&date)
                    .is_some_and(|w| w.tier_epoch != epoch)
                {
                    if let Some(mut writer) = writers.remove(date) {
                        let _ = writer.sync_all();
                    }
                }
            }
        }
        self.validate_batch(columns)?;
        let path = self.partition_path(date)?;
        // #468: never append into (or replay onto) a partition
        // recovery skipped as damaged.
        self.refuse_if_damaged_path(&path)?;
        if path.join(".closed").exists() {
            return Err(Error::PartitionClosed(date));
        }
        // Even with `.closed` lost, a compressed live generation
        // must never gain raw column files (I7).
        self.refuse_if_compressed_since_checked(date)?;
        Ok(())
    }

    /// Initialize `(sorted, last_ts)` for the designated timestamp
    /// column of the partition at `path` from `.attrs` (trusted) plus
    /// the column file tail; computes by scanning existing data once
    /// when no `.attrs` exists (partitions written by older code).
    pub(super) fn init_sorted_state(
        &self,
        root: &Path,
        storage: &Path,
    ) -> (Option<String>, bool, Option<i64>) {
        let ts_col = self
            .schema
            .iter()
            .find(|c| c.is_timestamp_column())
            .map(|c| c.name.clone());
        let Some(ts_name) = ts_col.clone() else {
            return (None, true, None);
        };
        let ts_path = storage.join(crate::types::column_file_name(&ts_name));
        // `.attrs` lives at the partition root (generation-independent).
        let flags = crate::attributes::read_attrs(root);
        let recorded = flags.as_ref().and_then(|f| f.get(&ts_name).copied());
        // With the ts flag recorded (eviction and close both persist
        // it) we only need the tail value (O(1)); without it — older
        // partitions, or `.attrs` holding only a cluster line — we
        // scan the existing column once and trust nothing.
        let existing = if recorded.is_some() {
            read_ts_tail(&ts_path)
        } else {
            read_ts_file(&ts_path)
        };
        let sorted = match recorded {
            Some(s) => s,
            None => match &existing {
                Some(values) => !values.windows(2).any(|w| w[0] > w[1]),
                None => true,
            },
        };
        let last_ts = existing.and_then(|v| v.last().copied());
        (ts_col, sorted, last_ts)
    }

    /// Append one batch to the partition for `date`, creating the partition
    /// (directory, `.schema`, column files) on first use.
    ///
    /// The batch must contain exactly one vector per schema column, in schema
    /// order, all of equal length; otherwise an error is returned and nothing
    /// is written. Appending to a sealed partition likewise fails.
    ///
    /// Writes are buffered: call [`Table::flush`] to fsync. Dropping the table
    /// flushes buffers to the OS but does not fsync.
    ///
    /// Returns the number of rows appended.
    pub fn append(&mut self, date: Date, batch: crate::types::Batch) -> Result<usize> {
        let columns = batch.into_columns();
        // H1: acquire the per-date tier write guard before resolving
        // paths / checking appendability and hold it through the whole
        // append, so a concurrent MOVE either waits for this append or
        // runs before it (never straddling the location switch).
        // R5: hot-only registries skip even the inert guard
        // construction (no tier exists to fence against).
        let _tier_write = match &self.tiers {
            Some(registry) if !registry.is_hot_only() => Some(registry.begin_write(date)?),
            _ => None,
        };
        self.check_appendable(date, &columns)?;
        let materialized = self.materialize(columns)?;
        self.append_inner(date, &materialized, &[])
    }

    /// Borrowed-slice counterpart of [`Table::append`] for callers
    /// that only hold `&[ColumnData]` (replication apply): validates
    /// and interns from the borrowed batch and writes straight from
    /// it, cloning nothing — in particular no `SymbolStr` strings.
    /// Semantics (validation, closed/compressed fence, dictionary
    /// durability ordering, rollback on mid-batch failure) are
    /// identical to `append`; see there and [`Table::check_appendable`].
    pub(crate) fn append_borrowed(&mut self, date: Date, columns: &[ColumnData]) -> Result<usize> {
        let _tier_write = match &self.tiers {
            Some(registry) if !registry.is_hot_only() => Some(registry.begin_write(date)?),
            _ => None,
        };
        self.check_appendable(date, columns)?;
        let overrides = self.materialize_borrowed(columns)?;
        self.append_inner(date, columns, &overrides)
    }

    /// Shared write path behind `append`/`append_borrowed`: the
    /// batch is already validated and symbol-materialized — either
    /// owned and fully materialized (`symbol_overrides` empty) or
    /// borrowed with per-column symbol index overrides. The
    /// designated-ts column is a `Timestamp` in both shapes
    /// (validation guarantees the variant matches the schema), so
    /// the sorted-attribute maintenance below reads it from
    /// `columns` either way.
    fn append_inner(
        &mut self,
        date: Date,
        columns: &[ColumnData],
        symbol_overrides: &[Option<Vec<u32>>],
    ) -> Result<usize> {
        let path = self.partition_path(date)?;
        append_pause_checkpoint(&self.name);
        let rows = columns.first().map_or(0, ColumnData::len);
        // Phase 7a auto-seal trigger: the first batch landing in a
        // newer partition seals every still-unsealed older partition
        // of a clustered table. Best-effort — a seal failure never
        // blocks ingest (the partition simply stays ts-ordered).
        // DELETE design §8.4.3 rule 1: on a replicated node nothing
        // seals on its own — the leader proposes SealPartition records
        // that every node applies in log order. Standalone databases
        // keep the historical best-effort local auto-seal unchanged.
        if rows > 0
            && self.cluster_by.is_some()
            && self.auto_seal_allowed.load(Ordering::SeqCst)
            && !self.bg_seal_delegated.load(Ordering::SeqCst)
        {
            let first_for_date = !crate::lock(&self.writers).contains(date);
            if first_for_date {
                self.maybe_auto_seal_older(date);
            }
        }
        // Durability ordering: the symbol dictionary must be durable
        // BEFORE any column bytes referencing newly interned indexes
        // are written. The caller's materialization may have interned new
        // symbols (buffered only); flushing now fsyncs the dictionary
        // iff it is dirty — one fsync per batch that introduces new
        // symbols, none when all symbols already existed (the engine
        // append path already paid exactly this fsync after writing
        // the columns; moving it before the write keeps the count
        // identical, it does not add one per row).
        crate::lock(&self.symbols).flush()?;
        let mut writers = crate::lock(&self.writers);
        // Writer guard (#264), innermost after `writers`: held
        // across writer open + `write_batch` + rollback below, so
        // no generation switch (flip/removal + superseded deletion,
        // all of which take this same per-partition guard) can land
        // between open and write on ANY handle of this partition —
        // including a stale handle an ALTER swap left behind. The
        // entry comes from the cached writer when there is one (no
        // registry lookup on the hot path) or from the shared
        // registry for a fresh open.
        let writer_guard = writers
            .map
            .get(&date)
            .map(|w| Arc::clone(&w.writer_guard))
            .unwrap_or_else(|| crate::partition::writer_guard_entry(&path));
        let _writer_guard_lock = writer_guard.mutex.lock();
        // Stale-cache invalidation without a per-append `CURRENT`
        // read: a switch completed before this append bumped the
        // guard epoch, so a cached writer recorded under an older
        // epoch is aimed at a superseded generation — drop and
        // reopen on the live one.
        if writers.contains(date) {
            let stale = writers
                .map
                .get(&date)
                .is_some_and(|w| w.gen_epoch != writer_guard.epoch.load(Ordering::SeqCst));
            if stale {
                #[cfg(feature = "fault-inject")]
                crate::log_line!(
                    "[eno120-open] cached writer for {:?} partition {} is on a superseded generation (guard epoch {} != writer epoch {}); reopening",
                    self.name,
                    path.display(),
                    writer_guard.epoch.load(Ordering::SeqCst),
                    writers
                        .map
                        .get(&date)
                        .map(|w| w.gen_epoch)
                        .unwrap_or(u64::MAX)
                );
                if let Some(mut stale_writer) = writers.remove(date) {
                    let _ = stale_writer.sync_all();
                }
            }
        }
        if !writers.contains(date) {
            // Bound open files: evict LRU writers (flushed first) so
            // opening this partition cannot exhaust the process FD
            // limit no matter how many distinct dates were appended.
            self.evict_writers_locked(&mut writers, self.schema.len())?;
            let fresh = self.open_writer(&path)?;
            writers.insert(date, fresh);
        }
        // Fault-inject pause with writers + writer guard held,
        // after writer acquisition and before `write_batch` (#264
        // deterministic mid-append window).
        mid_append_pause_checkpoint(&self.name);
        // Maintain the sorted attribute in O(batch): batch internally
        // non-decreasing and its first value >= the stored last value.
        // Once false it stays false (no re-sorting).
        let prev_sorted;
        let prev_last_ts;
        // #381: capture the PRE-batch tracked lengths before
        // `write_batch`. A successful `write_batch` advances
        // `byte_lens`/`var_blob_lens` to the post-batch lengths
        // (its writes only land in `BufWriter`s); if the flush to
        // the OS right after it then fails (ENOSPC/EIO), rolling
        // back to the writer's *current* lengths would truncate
        // to the failed batch's lengths — `set_len` even extends
        // files whose bytes never landed with zeros — tearing the
        // partition. The rollback below must cut to these values.
        let pre_byte_lens;
        let pre_blob_lens;
        let write_outcome: Result<(bool, Option<String>)> = {
            let writer = writers
                .get_mut_touch(date)
                .expect("writer just opened or already cached");
            prev_sorted = writer.ts_sorted;
            prev_last_ts = writer.last_ts;
            pre_byte_lens = writer.byte_lens.clone();
            pre_blob_lens = writer.var_blob_lens.clone();
            if rows > 0 {
                if let Some(ts_idx) = writer.ts_idx {
                    {
                        if let Some(ColumnData::Timestamp(values)) = columns.get(ts_idx) {
                            let mut ok = writer.ts_sorted;
                            if ok {
                                if let Some(last) = writer.last_ts {
                                    if let Some(&first) = values.first() {
                                        if first < last {
                                            ok = false;
                                        }
                                    }
                                }
                                if ok {
                                    for w in values.windows(2) {
                                        if w[0] > w[1] {
                                            ok = false;
                                            break;
                                        }
                                    }
                                }
                            }
                            writer.ts_sorted = ok;
                            writer.last_ts = values.last().copied();
                        }
                    }
                }
            }
            match writer.write_batch(columns, symbol_overrides) {
                // The ts column name is needed only when the
                // sorted flag flipped (the `.attrs` rewrite below);
                // cloning it per batch was a wasted allocation on
                // every append.
                //
                // Flush userspace buffers to the OS while still
                // holding the writer guard (#264): a publisher that
                // acquires the guard after this append must see the
                // acked rows in the files its revalidation/tail-merge
                // reads; bytes left only in `BufWriter` would be
                // invisible to it and then written into the
                // superseded generation on drop. This is a `write()`
                // per column, not an fsync — statement-level sync
                // counts are unchanged.
                Ok(()) => match writer.flush_buffers() {
                    Ok(()) => Ok((
                        writer.ts_sorted,
                        if writer.ts_sorted != prev_sorted {
                            writer.ts_col.clone()
                        } else {
                            None
                        },
                    )),
                    Err(e) => Err(e),
                },
                Err(e) => Err(e),
            }
        };
        let (new_sorted, ts_name_for_attrs) = match write_outcome {
            Ok(v) => v,
            Err(e) => {
                // F-07: a mid-batch write failure (e.g. ENOSPC on
                // column 3) must not leave earlier columns holding
                // the failed batch while the cached writer carries
                // the pre-advanced ts state — a retry would then
                // splice failed-batch values into early columns and
                // retry values into late ones (Franken-rows).
                // Restore ts state, evict the writer (dropping it
                // flushes its buffers to the OS), truncate every
                // column back to its pre-batch length and sync, so
                // the next append reopens via `recover_partition_dir`
                // on aligned files.
                match writers.remove(date) {
                    Some(mut writer) => {
                        writer.ts_sorted = prev_sorted;
                        writer.last_ts = prev_last_ts;
                        let paths = writer.paths.clone();
                        let blob_paths = writer.var_blob_paths.clone();
                        // Drop first (its buffer flush is best-effort
                        // and ignored, as before), then cut every file
                        // to the PRE-batch lengths captured above —
                        // never the writer's current lengths, which a
                        // successful `write_batch` already advanced
                        // before the failing flush (#381).
                        drop(writer);
                        // Attempt EVERY file even when one fails: a
                        // sync error on column 1 must not skip the
                        // cut on columns 2..n and leave a torn
                        // partition behind. Shrinking (`set_len` to a
                        // smaller length) needs no free space, so an
                        // ENOSPC that caused the append failure does
                        // not block the rollback cuts themselves. A
                        // file already SHORTER than its pre-batch
                        // length has lost acked bytes: never extend
                        // it with zeros (that fabricates rows) —
                        // record the loss and keep cutting the rest.
                        let mut rollback_err: Option<Error> = None;
                        let mut rollback_cut_any = false;
                        let cut_one = |p: &PathBuf,
                                       len: u64,
                                       rollback_err: &mut Option<Error>,
                                       cut_any: &mut bool| {
                            let step: Result<()> = (|| {
                                let actual = fs::metadata(p)?.len();
                                if actual < len {
                                    return Err(Error::CorruptColumnFile(format!(
                                            "{}: {} bytes on disk is shorter than the pre-batch length {len}; acked bytes lost, refusing to fabricate the tail with zeros",
                                            p.display(),
                                            actual
                                        )));
                                }
                                if actual > len {
                                    *cut_any = true;
                                    // #420: COW rollback cut (pinned
                                    // mmaps keep the old inode); a
                                    // copy that cannot materialise
                                    // under the ENOSPC that provoked
                                    // the rollback fails here and is
                                    // reported with the append error
                                    // below, never an in-place cut
                                    // under a pinned reader (#429).
                                    crate::partition::cut_column_file_to_len(p, len)?;
                                }
                                Ok(())
                            })();
                            if let Err(rb) = step {
                                if rollback_err.is_none() {
                                    *rollback_err = Some(rb);
                                }
                            }
                        };
                        for (p, len) in paths.iter().zip(pre_byte_lens.iter()) {
                            cut_one(p, *len, &mut rollback_err, &mut rollback_cut_any);
                        }
                        for (p, len) in blob_paths
                            .iter()
                            .zip(pre_blob_lens.iter())
                            .filter_map(|(p, l)| p.as_ref().map(|p| (p, l)))
                        {
                            cut_one(p, *len, &mut rollback_err, &mut rollback_cut_any);
                        }
                        // #434: rolling a failed batch back is a
                        // truncate of live column files under the
                        // writer guard held by this append — bump
                        // the epoch when any file was actually cut,
                        // so a `#382` watermark recorded before the
                        // failed batch cannot cover the regrown
                        // tail. The writer was already evicted
                        // above, so no live writer goes stale here
                        // beyond the designed reopen.
                        if rollback_cut_any {
                            writer_guard.epoch.fetch_add(1, Ordering::SeqCst);
                        }
                        let rollback: Result<()> = match rollback_err {
                            None => Ok(()),
                            Some(rb) => Err(rb),
                        };
                        match rollback {
                            Ok(()) => {}
                            Err(rb) => {
                                writers.mark_dirty(date);
                                return Err(Error::Io(std::io::Error::other(format!(
                                    "append failed ({e}); column rollback to \\
                                     pre-batch lengths also failed ({rb})"
                                ))));
                            }
                        }
                    }
                    None => {
                        writers.mark_dirty(date);
                    }
                }
                return Err(e);
            }
        };
        // Phase 7b: only rewrite `.attrs` when the sorted flag actually
        // changed. When it is unchanged the persisted state is already
        // correct — or absent, in which case reopening recomputes the
        // flag by scanning the column (see `init_sorted_state`).
        if rows > 0 && new_sorted != prev_sorted {
            if let Some(ts_name) = ts_name_for_attrs {
                let mut flags = crate::attributes::read_attrs(&path).unwrap_or_default();
                flags.insert(ts_name, new_sorted);
                let _ = crate::attributes::write_attrs_atomic(&path, &flags);
            }
        }
        Ok(rows)
    }

    /// Convenience wrapper around [`Table::append`] taking raw column vectors.
    pub fn append_columns(&mut self, date: Date, columns: Vec<ColumnData>) -> Result<usize> {
        self.append(date, crate::types::Batch::new(columns))
    }
}
