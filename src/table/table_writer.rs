use super::*;

/// Name the partition, the generation a writer open resolved, the
/// generation `CURRENT` names now, and the live storage path on a
/// vanished-file failure from [`Table::open_writer`], so the error
/// identifies the exact file/generation instead of a bare ENOENT.
/// Non-NotFound errors pass through unchanged.
fn open_writer_context(e: Error, path: &Path, gen_before: &str, gen_now: &str) -> Error {
    match e {
        Error::Io(io) if io.kind() == std::io::ErrorKind::NotFound => Error::Io(
            std::io::Error::new(
                io.kind(),
                format!(
                    "open writer for partition {} (resolved generation {}, CURRENT now {}, live storage {}): {}",
                    path.display(),
                    gen_before,
                    gen_now,
                    resolve_storage_dir(path).display(),
                    io
                ),
            ),
        ),
        other => other,
    }
}

impl Table {
    /// Shared writer-cache state. Move finalization drops a date's
    /// cached writer through this Arc without taking the owning
    /// `Mutex<Table>` (see `DiskMoveBufferHook` in the catalog): a
    /// writer fenced by an in-flight move may hold that mutex while
    /// it waits, so the mover must never block on it.
    pub(crate) fn writers_state(&self) -> Arc<Mutex<WritersState>> {
        Arc::clone(&self.writers)
    }

    /// Shared auto-seal hold set (#553): captured by `DiskTable` at
    /// wrap time so hold checks never take the `Mutex<Table>` (the
    /// bg-vacuum publish rechecks the hold under the writers lock,
    /// while appends hold the table mutex then wait on writers).
    pub(crate) fn auto_seal_holds_state(&self) -> Arc<Mutex<std::collections::HashSet<Date>>> {
        Arc::clone(&self.auto_seal_holds)
    }

    /// Shared refcounted delete-hold map (see
    /// [`Self::auto_seal_holds_state`]).
    pub(crate) fn delete_holds_state(&self) -> Arc<Mutex<std::collections::HashMap<Date, usize>>> {
        Arc::clone(&self.delete_holds)
    }

    /// Take the writers mutex, flush and drop this date's cached writer,
    /// then run `f` (the short publish) while the lock is held. No append
    /// can land in the generation being superseded, and the next append
    /// reopens on the newly published generation. The lock is released as
    /// soon as `f` returns — the expensive build never takes it.
    pub(crate) fn with_writers_for_seal<R, E>(
        &self,
        date: Date,
        f: impl FnOnce() -> std::result::Result<R, E>,
    ) -> std::result::Result<R, E> {
        let mut writers = crate::lock(&self.writers);
        if let Some(mut writer) = writers.remove(date) {
            if writer.sync_all().is_err() {
                writers.mark_dirty(date);
            }
        }
        f()
    }

    /// Physical row count of `date` from its cached writer, if one
    /// is open (see [`PartitionWriter::rows`]). `None` when no
    /// writer is cached: the caller falls back to the on-disk
    /// metadata count. Read-only: deliberately does not touch the
    /// writer LRU order (a count probe is not a use).
    pub(crate) fn writer_row_count(&self, date: Date) -> Option<usize> {
        crate::lock(&self.writers)
            .map
            .get(&date)
            .map(|w| w.rows as usize)
    }

    /// Whether a writer for `date` is currently cached. The catalog
    /// snapshots the negation before an append to learn whether this
    /// batch is "first for date" — the only appends that can trigger
    /// an auto-seal of older partitions (see `append_inner`), and
    /// therefore the only ones that need the post-append watermark
    /// reconciliation sweep.
    pub(crate) fn has_writer(&self, date: Date) -> bool {
        crate::lock(&self.writers).contains(date)
    }

    /// Open (creating if needed) the buffered writers for one partition.
    /// Writes `.schema` on first creation; errors if an existing `.schema`
    /// disagrees with this table's schema.
    ///
    /// Generation-switch re-resolution: the attempt resolves the
    /// storage directory from `CURRENT` once. A publish (SEAL /
    /// VACUUM / COMPRESS / ALTER) that flips `CURRENT` and deletes
    /// the superseded generation between that resolution and the
    /// column-file opens would otherwise surface as a bare ENOENT —
    /// or worse, hand back a writer appending into a deleted
    /// generation. Since #264 every production caller holds the
    /// per-partition writer guard across the open (`append_inner`,
    /// `ensure_partition_writer`), and every flip takes the same
    /// guard, so the generation cannot move mid-open there; this
    /// bounded re-resolve is retained only for direct unguarded
    /// callers (tests, offline tools): a NotFound after the
    /// generation moved, or a completed open whose generation
    /// moved under it, drops any partial writer and reopens on the
    /// live generation (bounded; a generation that keeps moving is
    /// a loud error naming the path and both generations, never a
    /// swallowed ENOENT).
    pub(super) fn open_writer(&self, path: &PathBuf) -> Result<PartitionWriter> {
        self.refuse_if_damaged_path(path)?;
        let mut last: Option<Error> = None;
        let mut last_gen_before = String::new();
        for attempt in 0..3 {
            let _ = attempt;
            let gen_before = crate::partition::live_generation_name(path);
            last_gen_before.clone_from(&gen_before);
            match self.open_writer_once(path) {
                Ok(writer) => {
                    let gen_now = crate::partition::live_generation_name(path);
                    if gen_now == gen_before {
                        return Ok(writer);
                    }
                    #[cfg(feature = "fault-inject")]
                    crate::log_line!(
                        "[eno120-open] generation switched during writer open for {:?} partition {}: resolved {} at open, CURRENT now {}; reopening (attempt {})",
                        self.name,
                        path.display(),
                        gen_before,
                        gen_now,
                        attempt
                    );
                    drop(writer);
                    last = Some(Error::Io(std::io::Error::other(format!(
                        "partition {} generation switched during writer open (resolved {}, CURRENT now {})",
                        path.display(),
                        gen_before,
                        gen_now
                    ))));
                }
                Err(e) => {
                    let gen_now = crate::partition::live_generation_name(path);
                    let not_found =
                        matches!(&e, Error::Io(io) if io.kind() == std::io::ErrorKind::NotFound);
                    if gen_now != gen_before && not_found {
                        #[cfg(feature = "fault-inject")]
                        crate::log_line!(
                            "[eno120-open] writer open hit NotFound after generation switch for {:?} partition {}: resolved {} at open, CURRENT now {}; reopening (attempt {}): {}",
                            self.name,
                            path.display(),
                            gen_before,
                            gen_now,
                            attempt,
                            e
                        );
                        last = Some(e);
                        continue;
                    }
                    return Err(open_writer_context(e, path, &gen_before, &gen_now));
                }
            }
        }
        let gen_now = crate::partition::live_generation_name(path);
        Err(open_writer_context(
            last.expect("retry loop runs at least once"),
            path,
            &last_gen_before,
            &gen_now,
        ))
    }

    fn open_writer_once(&self, path: &PathBuf) -> Result<PartitionWriter> {
        // Record the writer-guard entry + epoch BEFORE resolving
        // (#264): if a flip lands during an unguarded open (direct
        // test callers), the epoch mismatch makes the next append
        // reopen instead of trusting this writer.
        let writer_guard = crate::partition::writer_guard_entry(path);
        let gen_epoch = writer_guard.epoch.load(Ordering::SeqCst);
        // Column files live in the live generation directory
        // (`CURRENT` target after a seal; the root itself before).
        let storage = resolve_storage_dir(path);
        // Defence in depth (callers fence first): never create raw
        // column files inside a compressed generation.
        if crate::compression::generation_is_compressed(&storage) {
            return Err(Error::CorruptColumnFile(format!(
                "refusing to open a writer into compressed generation {}",
                storage.display()
            )));
        }
        // F-09 (issue #418) + #426: journal the directory entries
        // of everything newly created at creation time (not per
        // append) — the first append acks rows against these
        // entries, so an unsynced creation can vanish wholesale
        // on power loss. `create_dir_all_synced` syncs the root
        // for a new date entry and the date dir for a new table
        // entry; a failed sync registers the chain unproven and
        // rolls it back best-effort, so a retry re-attempts the
        // syncs instead of trusting the leftover directories.
        // Existing partitions pay no sync (nothing newly created
        // or unproven). Error paths keep the `#264` context via
        // `io_path` naming, preserving the io kind.
        let named = |e: Error, p: &Path| match e {
            Error::Io(io) => crate::error::io_path(io, p),
            other => other,
        };
        crate::partition::create_dir_all_synced(path).map_err(|e| named(e, path))?;
        if storage != *path {
            crate::partition::create_dir_all_synced(&storage).map_err(|e| named(e, &storage))?;
        }
        let schema_path = path.join(".schema");
        // An empty `.schema` is a torn create (kill landed between file
        // creation and write); this handle knows the schema, so rewrite
        // it instead of failing. Non-empty mismatches stay errors.
        if schema_path.exists() && !schema_file_is_empty(&schema_path) {
            let on_disk = read_schema_file(&schema_path)?;
            if on_disk != self.schema {
                return Err(Error::SchemaMismatch(format!(
                    "table {:?} on disk at {} does not match the requested schema",
                    self.name,
                    path.display()
                )));
            }
        } else {
            write_schema_file_with_header(
                &schema_path,
                &self.schema,
                self.table_id,
                self.schema_version,
            )?;
        }
        // Torn-append recovery: a crash mid-batch can leave column files
        // with different lengths. Truncate to the minimum common row
        // count before opening writers (the WAL replay that follows on a
        // replicated node reproduces the rest positionally). A read-only
        // database never truncates (its appends are refused earlier;
        // this is defence in depth).
        //
        // The deferred-cleanup form is load-bearing here: writer opens
        // run on the live append path, concurrently with background
        // seal/vacuum/compress builds staging generations under this
        // same partition root. Full generation cleanup deletes every
        // `.seal-tmp-*`/`.vacuum-tmp-*` dir (and may adopt/flip
        // generations) — run mid-build it wipes the builder's
        // already-written column files, and the builder then publishes
        // the partial generation as the live one (a live `CURRENT`
        // whose column files are missing, surfacing later as
        // `replication log gap` / `corrupt column file`). Generation
        // GC and orphan adoption are startup-only work
        // (`Database::recover_all`, before any builder runs); the
        // append path only needs torn-tail truncation.
        if !self.is_read_only() {
            let _ = recover_partition_dir_deferred_cleanup(path, &self.schema, true)?;
        }
        // Fault-inject pause between recovery and the column-file
        // opens: the exact resolve->open window a generation switch
        // races (see `open_writer`).
        open_writer_pause_checkpoint(&self.name);
        let (ts_col, ts_sorted, last_ts) = self.init_sorted_state(path, &storage);
        let mut columns = Vec::with_capacity(self.schema.len());
        let mut var_blobs: Vec<Option<BufWriter<File>>> = Vec::with_capacity(self.schema.len());
        let mut var_blob_paths: Vec<Option<PathBuf>> = Vec::with_capacity(self.schema.len());
        let mut var_blob_lens: Vec<u64> = Vec::with_capacity(self.schema.len());
        let mut text_var: Vec<bool> = Vec::with_capacity(self.schema.len());
        let mut paths = Vec::with_capacity(self.schema.len());
        let mut byte_lens = Vec::with_capacity(self.schema.len());
        let mut created_any_column = false;
        for definition in &self.schema {
            let col_path = storage.join(crate::types::column_file_name(&definition.name));
            if !col_path.exists() {
                created_any_column = true;
            }
            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&col_path)
                .map_err(|e| crate::error::io_path(e, &col_path))?;
            let mut offsets_len = file.metadata().map(|m| m.len()).unwrap_or(0);
            if definition.is_var_blob_storage() {
                let blob_path = PathBuf::from(crate::types::var_blob_file_name(
                    &col_path.to_string_lossy(),
                ));
                if !blob_path.exists() {
                    created_any_column = true;
                }
                let blob_file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&blob_path)
                    .map_err(|e| crate::error::io_path(e, &blob_path))?;
                var_blob_lens.push(blob_file.metadata().map(|m| m.len()).unwrap_or(0));
                var_blobs.push(Some(BufWriter::with_capacity(64 * 1024, blob_file)));
                var_blob_paths.push(Some(blob_path));
                // A fresh offsets file starts with one entry (offset[0]
                // = 0): zero rows, empty blob.
                if offsets_len == 0 {
                    file.write_all(&0u64.to_le_bytes())?;
                    offsets_len = 8;
                }
            } else {
                var_blobs.push(None);
                var_blob_paths.push(None);
                var_blob_lens.push(0);
            }
            text_var.push(definition.is_text_var_column());
            byte_lens.push(offsets_len);
            paths.push(col_path);
            columns.push(BufWriter::with_capacity(64 * 1024, file));
        }
        if created_any_column {
            sync_dir_named(&storage)?;
        }
        // Seed the writer's physical row count from the file
        // lengths just opened (post-recovery, so columns agree):
        // the minimum over columns, with the variable-numeric
        // offsets file holding `rows + 1` entries.
        let mut rows: u64 = u64::MAX;
        for (definition, len) in self.schema.iter().zip(byte_lens.iter()) {
            let r = if definition.is_var_blob_storage() {
                (*len / 8).saturating_sub(1)
            } else {
                len / definition.width().max(1) as u64
            };
            rows = rows.min(r);
        }
        let rows = if rows == u64::MAX { 0 } else { rows };
        let ts_idx = self.schema.iter().position(|c| c.is_timestamp_column());
        let tier_epoch = match &self.tiers {
            Some(registry) => path
                .parent()
                .and_then(|d| d.file_name())
                .and_then(|n| Date::parse(&n.to_string_lossy()).ok())
                .map(|d| registry.epoch(d))
                .unwrap_or(0),
            None => 0,
        };
        // Seed per-column local dictionaries (round 2, #226) from the
        // existing blob pair, in record order. Seeding stops at the
        // threshold inside `seed_from`, so a high-cardinality partition
        // registers only its first THRESHOLD distinct literals; the
        // files are read whole because literal bytes for those first
        // occurrences may sit anywhere when the partition is in
        // dictionary mode (writer opens are cached per partition).
        let mut text_dicts: Vec<Option<crate::types::TextLocalDict>> =
            Vec::with_capacity(self.schema.len());
        for definition in &self.schema {
            if definition.is_text_var_column() {
                let mut dict = crate::types::TextLocalDict::new();
                let col_path = storage.join(crate::types::column_file_name(&definition.name));
                let blob_path = PathBuf::from(crate::types::var_blob_file_name(
                    &col_path.to_string_lossy(),
                ));
                if let (Ok(raw_off), Ok(blob)) = (fs::read(&col_path), fs::read(&blob_path)) {
                    if raw_off.len().is_multiple_of(8) && raw_off.len() > 8 {
                        let offsets: Vec<u64> = raw_off
                            .as_chunks::<8>()
                            .0
                            .iter()
                            .map(|c| u64::from_le_bytes(*c))
                            .collect();
                        dict.seed_from(&offsets, &blob);
                    }
                }
                text_dicts.push(Some(dict));
            } else {
                text_dicts.push(None);
            }
        }
        Ok(PartitionWriter {
            tier_epoch,
            writer_guard,
            gen_epoch,
            columns,
            var_blobs,
            var_blob_paths,
            var_blob_lens,
            text_var,
            text_dicts,
            paths,
            ts_col,
            ts_idx,
            rows,
            ts_sorted,
            last_ts,
            byte_lens,
        })
    }

    /// Persist the ts `sorted` flag into the partition's `.attrs`
    /// (merged with any existing flags/cluster line; skipped when
    /// already correct). Eviction calls this so reopening an evicted
    /// partition is O(1) (tail read) instead of a whole-column scan.
    /// Best-effort like the other `.attrs` writes: a failure only
    /// costs a scan on reopen, never correctness.
    fn persist_ts_attr(path: &Path, ts_name: &str, sorted: bool) {
        let mut flags = crate::attributes::read_attrs(path).unwrap_or_default();
        if flags.get(ts_name) == Some(&sorted) {
            return;
        }
        flags.insert(ts_name.to_string(), sorted);
        let _ = crate::attributes::write_attrs_atomic(path, &flags);
    }

    /// Fsync every column file of `date` by path (used for
    /// dirty-evicted partitions whose writers are no longer cached,
    /// and after truncation of such a partition). Missing storage
    /// directories are a no-op.
    /// Per-date tier write fence for path-resolving write helpers
    /// that run outside `append`: held across resolve+open so a MOVE
    /// finalization (which waits for active writers) cannot switch
    /// and delete the source tree mid-sync. `None` on hot-only
    /// registries (no tier exists to fence against — zero cost).
    /// Callers must NOT hold the writers-cache lock: the mover's
    /// in-fence buffer hook takes that lock, so waiting on the fence
    /// while holding it would wedge both sides.
    ///
    /// #250 rule: every layout-touching by-path operation on `Table`
    /// (close / seal / compress prepare+descriptors / vacuum
    /// prepare+descriptors+whole vacuum / recover / tombstone+layout
    /// probes) holds this guard for its WHOLE by-path operation,
    /// acquired before any writers-lock/resolve. Lock order is
    /// layout guard (outer callers) -> tier write guard -> writers
    /// lock -> commit guard at publish; the guard is reentrant on
    /// the same thread, so nested helpers (dirty sync inside
    /// close/seal/prepare) compose. A concurrent MOVE's copy phase
    /// proceeds in parallel and its finalization catch-up mirrors
    /// the finished operation (marker, sealed/compressed/vacuumed
    /// generation) into the target tier; the guard only ever waits
    /// out the short `moving`/`move_wanted` fence, never the whole
    /// move, and the mover's 30 s finalize drain bound turns a
    /// pathological overlap into a retryable move error, not a hang.
    pub(super) fn tier_write_guard(
        &self,
        date: Date,
    ) -> Result<Option<crate::tiering::TierWriteGuard>> {
        match &self.tiers {
            Some(registry) if !registry.is_hot_only() => Ok(Some(registry.begin_write(date)?)),
            _ => Ok(None),
        }
    }

    pub(super) fn sync_partition_files(&self, date: Date) -> Result<()> {
        // Resolve + open under the tier fence (#243): a MOVE cannot
        // relocate/delete this date's source tree while the guard is
        // held, so the resolved path cannot vanish mid-sync. The
        // epoch check + one retry covers a placement switch that
        // landed just before the guard was acquired (the path was
        // resolved against the old epoch); a still-missing partition
        // after that is reported as a clear retryable tier error,
        // never a raw ENOENT.
        let _tier_guard = self.tier_write_guard(date)?;
        let epoch_before = match &self.tiers {
            Some(registry) if !registry.is_hot_only() => registry.epoch(date),
            _ => 0,
        };
        for attempt in 0..2 {
            match self.sync_partition_files_once(date) {
                Ok(()) => return Ok(()),
                Err(Error::Io(io)) if io.kind() == std::io::ErrorKind::NotFound => {
                    let epoch_now = match &self.tiers {
                        Some(registry) if !registry.is_hot_only() => registry.epoch(date),
                        _ => 0,
                    };
                    if attempt == 0 && epoch_now != epoch_before {
                        continue;
                    }
                    return Err(Error::TierUnavailable(format!(
                        "partition {date} of table {:?} vanished while syncing \
                         under a tier move (tier root missing/unmounted or the \
                         partition was relocated); retry the statement",
                        self.name
                    )));
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn sync_partition_files_once(&self, date: Date) -> Result<()> {
        let path = self.partition_path(date)?;
        let storage = resolve_storage_dir(&path);
        if !storage.is_dir() {
            return Ok(());
        }
        // Compressed generations are immutable and were fsynced at
        // publish; never `create(true)` raw column files beside `.cz`.
        if crate::compression::generation_is_compressed(&storage) {
            return Ok(());
        }
        // Fault-inject pause for the resolve->open race (#243).
        sync_pause_checkpoint(&self.name);
        for definition in &self.schema {
            let file_path = storage.join(crate::types::column_file_name(&definition.name));
            if definition.is_var_blob_storage() {
                // Blob first, then offsets (design §5.4): a dirty
                // eviction must not leave committed offsets pointing
                // at blob bytes that were never made durable.
                let blob_path = PathBuf::from(crate::types::var_blob_file_name(
                    &file_path.to_string_lossy(),
                ));
                if blob_path.exists() {
                    let blob = OpenOptions::new().append(true).open(&blob_path)?;
                    blob.sync_all()?;
                    record_synced_file(&blob_path);
                }
            }
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&file_path)?;
            file.sync_all()?;
            record_synced_file(&file_path);
        }
        Ok(())
    }

    /// Flush and evict least-recently-used writers of *this* table
    /// until `incoming_files` more column files fit under the shared
    /// process-wide [`writer_file_budget`]. Other tables' writers are
    /// not touched here (lock discipline); they evict their own LRU
    /// writers on their next insert, so the shared total converges to
    /// the budget. A single partition whose schema alone exceeds the
    /// budget is still allowed (eviction stops when nothing is left
    /// to evict). Eviction flushes the victim's buffers first and
    /// persists its `.attrs`; on flush error nothing is evicted and
    /// the error propagates, so buffered rows are never silently
    /// dropped. The victim is marked dirty-evicted rather than
    /// fsynced here: fsync-at-eviction would put a sync on the ingest
    /// hot path exactly when writers are cycling, while the deferred
    /// fsync still happens at the next [`Table::flush`] (or close /
    /// seal / truncate of that partition). Must be called with the
    /// writers lock held.
    pub(super) fn evict_writers_locked(
        &self,
        writers: &mut WritersState,
        incoming_files: usize,
    ) -> Result<()> {
        while open_writer_files_total() + incoming_files > writer_file_budget() {
            let Some(lru) = writers.lru_date() else {
                break;
            };
            let Some(writer) = writers.map.get_mut(&lru) else {
                break;
            };
            writer.flush_buffers()?;
            if let (Some(ts_name), sorted) = (writer.ts_col.clone(), writer.ts_sorted) {
                Self::persist_ts_attr(&self.partition_path(lru)?, &ts_name, sorted);
            }
            writers.mark_dirty(lru);
            if let Some(writer) = writers.remove(lru) {
                drop(writer);
            }
        }
        Ok(())
    }

    /// Ensure the writers for `date` are open (creating the partition
    /// directory/`.schema`/empty column files if needed), evicting
    /// LRU writers to stay under the open-files bound. Used by the
    /// replication leader path as a preflight: `EMFILE`/`ENOSPC`
    /// opening a new partition then surfaces *before* the statement
    /// is WAL-logged, instead of failing mid-apply after earlier
    /// partitions of the statement were already written.
    pub(crate) fn ensure_partition_writer(&self, date: Date) -> Result<()> {
        // Fence on the tier write guard (#243): the partition path is
        // resolved and a writer opened/created below, so a MOVE must
        // not relocate the date between resolve and open (it would
        // recreate the partition in the superseded tier or fail
        // ENOENT). The guard is held for the whole preflight.
        let _tier_guard = self.tier_write_guard(date)?;
        // `.closed` is statted even when a writer is cached:
        // `Partition::close` seals without dropping this table's
        // writer, and this preflight must surface that before the
        // statement is WAL-logged (see `check_appendable`).
        let path = self.partition_path(date)?;
        if path.join(".closed").exists() {
            return Err(Error::PartitionClosed(date));
        }
        self.refuse_if_compressed_since_checked(date)?;
        let mut writers = crate::lock(&self.writers);
        // Writer guard (#264), innermost after `writers`, held
        // across the epoch check + open below.
        let writer_guard = writers
            .map
            .get(&date)
            .map(|w| Arc::clone(&w.writer_guard))
            .unwrap_or_else(|| crate::partition::writer_guard_entry(&path));
        let _writer_guard_lock = writer_guard.mutex.lock();
        if writers.contains(date) {
            let stale = writers
                .map
                .get(&date)
                .is_some_and(|w| w.gen_epoch != writer_guard.epoch.load(Ordering::SeqCst));
            if !stale {
                writers.touch(date);
                return Ok(());
            }
            if let Some(mut stale_writer) = writers.remove(date) {
                let _ = stale_writer.sync_all();
            }
        }
        self.evict_writers_locked(&mut writers, self.schema.len())?;
        let writer = self.open_writer(&path)?;
        writers.insert(date, writer);
        Ok(())
    }

    /// Number of partitions with currently open writers (tests:
    /// proves the open-files bound holds).
    #[cfg(test)]
    pub(crate) fn open_writer_partition_count(&self) -> usize {
        crate::lock(&self.writers).len()
    }
}
