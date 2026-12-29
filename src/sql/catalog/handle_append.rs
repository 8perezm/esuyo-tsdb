use super::*;

impl TableHandle {
    /// Flush and drop the cached partition writer for `date`
    /// (zero-copy segment publish must close writers that hold the
    /// replaced inode open; see `Table::drop_writer_for_date`).
    pub(crate) fn drop_partition_writer(&self, date: Date) -> Result<()> {
        match &self.kind {
            TableKind::Disk(disk) => disk.lock().drop_writer_for_date(date),
            TableKind::Mem(_) => Ok(()),
        }
    }

    /// Open a consistent snapshot [`Partition`] for `date` (on-disk
    /// tables only), via the per-table partition cache when enabled.
    /// The table mutex is held only for the call itself (which flushes
    /// buffered appends for that date first). The snapshot is
    /// truncated to the partition's published watermark, acquired
    /// under the publish-read lock.
    pub(crate) fn disk_snapshot(&self, date: Date) -> Result<DiskSnapshot> {
        self.check_not_retired()?;
        match &self.kind {
            TableKind::Disk(disk) => {
                let _gate = self.publish_gate.read();
                // Re-check under the gate: a swap retiring this
                // handle publishes under the same gate discipline,
                // so a snapshot starting after the swap fails loud
                // instead of opening the old generation.
                self.check_not_retired()?;
                let mut snap = disk.snapshot_inner(date, false)?;
                self.apply_disk_tx_overlay(date, &mut snap);
                Ok(snap)
            }
            TableKind::Mem(_) => Err(Error::Unsupported(
                "in-memory table has no disk partition".into(),
            )),
        }
    }

    /// Merge the calling session's uncommitted disk DML overlay for
    /// (`self.name`, `date`) into a committed snapshot. Tombstone
    /// successors replace the committed deleted state; sparse update
    /// patches replace the committed updated state. The partition
    /// template is cloned so the shared cached template is never
    /// mutated. No-op outside an explicit transaction or when the
    /// session staged nothing for this partition.
    fn apply_disk_tx_overlay(&self, date: Date, snap: &mut DiskSnapshot) {
        let Some((deleted, updated)) =
            crate::sql::explicit_tx::disk_overlay_lookup(&self.name, date)
        else {
            return;
        };
        if let Some(d) = deleted {
            snap.deleted = Some(d);
        }
        if let Some(u) = updated {
            snap.updated = Some(u);
        }
        let mut part = snap.partition.snapshot_clone(snap.row_count);
        part.set_deleted_state(snap.deleted.clone());
        part.set_updated_state(snap.updated.clone());
        snap.partition = Arc::new(part);
    }

    /// Snapshots for `dates` acquired under ONE publish-read hold, so
    /// a multi-partition query observes one statement boundary: the
    /// watermark map cannot advance between partitions (per-partition
    /// acquisition alone would let a query straddle a publish and
    /// mix pre/post-statement partitions). Results align with
    /// `dates` order; per-date errors are returned in-band so callers
    /// keep their existing fallback semantics.
    pub(crate) fn disk_snapshots_grouped(&self, dates: &[Date]) -> Vec<Result<DiskSnapshot>> {
        let out = match &self.kind {
            TableKind::Disk(disk) => {
                let _gate = self.publish_gate.read();
                if self.is_retired() {
                    let msg = format!(
                        "table {:?} schema changed (stale handle); retry the statement",
                        self.name
                    );
                    dates
                        .iter()
                        .map(|_| Err(Error::SchemaChanged(msg.clone())))
                        .collect()
                } else {
                    dates
                        .iter()
                        .map(|date| {
                            let mut snap = disk.snapshot_inner(*date, false)?;
                            self.apply_disk_tx_overlay(*date, &mut snap);
                            Ok(snap)
                        })
                        .collect()
                }
            }
            TableKind::Mem(_) => dates
                .iter()
                .map(|_| {
                    Err(Error::Unsupported(
                        "in-memory table has no disk partition".into(),
                    ))
                })
                .collect(),
        };
        // Publish-read hold is released here; a test may now SEAL the
        // table while the caller still works from these pinned snapshots.
        snapshot_pause_after_acquire(&self.name);
        out
    }

    /// Physical (watermark-bypassing) snapshot for `date`: live
    /// physical row count, uncached. Replication overlap verification
    /// reads stored rows through this (rows appended earlier in the
    /// same record are physical but not yet published).
    pub(crate) fn disk_snapshot_physical(&self, date: Date) -> Result<DiskSnapshot> {
        match &self.kind {
            TableKind::Disk(disk) => {
                let _gate = self.publish_gate.read();
                disk.snapshot_physical_inner(date)
            }
            TableKind::Mem(_) => Err(Error::Unsupported(
                "in-memory table has no disk partition".into(),
            )),
        }
    }

    /// Live physical row count of `date` (all rows present in the
    /// column files, published or not; 0 when absent). Positional
    /// replication reserves and validates `start_row` against this —
    /// never the visible watermark, which lags physical storage by
    /// design mid-statement. Errors propagate (a corrupt partition
    /// must not reserve a guessed position).
    pub fn physical_row_count_for_date(&self, date: Date) -> Result<usize> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                Ok(guard
                    .get(&date)
                    .map(|cols| cols.first().map_or(0, MemColumn::len))
                    .unwrap_or(0))
            }
            TableKind::Disk(disk) => {
                let table = disk.lock();
                // Fast path: a cached writer tracks the physical
                // count in memory (seeded at open, bumped per
                // batch). Positional replication asks this on
                // every INSERT (reserve seed + apply validation);
                // without it each ask re-read `.schema`, resolved
                // `CURRENT`, probed `.compression` and statted
                // every column file — several opens/stats per
                // statement under the pipeline submit lock. Every
                // path that rewrites the live files drops the
                // writer first, so a cached count is authoritative;
                // a cold partition (no writer) keeps the exact
                // metadata behaviour below.
                if let Some(n) = table.writer_row_count(date) {
                    return Ok(n);
                }
                table.row_count(date)
            }
        }
    }

    /// Append fully-materialized, schema-ordered `rows` to the partition
    /// for `date`, creating it if needed. Returns the row count appended.
    /// On-disk appends go through Phase 1 [`Table::append`] and are then
    /// flushed to the OS so a subsequent read on this engine sees them.
    pub fn append_rows(
        &self,
        date: Date,
        rows: &[Vec<Value>],
        mem_symbols: Option<&MemSymbols>,
    ) -> Result<usize> {
        self.check_not_retired()?;
        if rows.is_empty() {
            return Ok(0);
        }
        let appended = match &self.kind {
            TableKind::Disk(disk) => {
                // Single-partition direct append: serialize against
                // whole-statement writers, pre-insert the watermark,
                // then publish immediately (one partition = atomic
                // by itself). A streaming COPY never touches live
                // files, so nothing waits here except a commit
                // merge briefly holding the same lock.
                let _commit = self.commit_guard();
                let visible_before = disk.ensure_visible_entry(date)?;
                let columns = build_disk_columns(&self.schema, rows)?;
                let (appended, first_for_date) = {
                    let mut table = disk.lock();
                    let first_for_date = !table.has_writer(date);
                    let appended = table.append(date, Batch::new(columns))?;
                    table.flush_partition_buffers_and_symbols(date)?;
                    (appended, first_for_date)
                };
                self.publish_visible(date, visible_before + appended);
                // The append may have triggered a Table-level
                // auto-seal of older partitions (below the
                // catalog): reconcile any watermark a
                // vacuum-filtering seal left above physical. Only
                // a first-for-date append can trigger that seal
                // (`append_inner` gates on the same test), so the
                // sweep over every older partition runs at most
                // once per writer open instead of per INSERT.
                if first_for_date {
                    self.reconcile_auto_sealed_visible(date);
                }
                appended
            }
            TableKind::Mem(mem) => {
                let symbols = mem_symbols.ok_or_else(|| {
                    Error::TypeError("internal: in-memory append without a symbol store".into())
                })?;
                let columns = build_mem_columns(&self.schema, rows, symbols)?;
                mem.append(&self.schema, date, columns);
                #[cfg(feature = "server")]
                {
                    // No subscribers: never clone rows into ticks. Still
                    // advance the live seq and leave a seq-only marker so
                    // a later explicit resume fails loudly instead of
                    // silently skipping this commit.
                    if self.has_live_subscribers() {
                        let ticks = rows
                            .iter()
                            .enumerate()
                            .map(|(i, v)| super::super::subscription::TickRow {
                                ordinal: i as u64,
                                values: v.clone(),
                            })
                            .collect();
                        self.publish_live_kind(super::super::subscription::TickKind::Rows, ticks);
                    } else {
                        let seq = self.publish_visible_batch_live(&[]);
                        self.subscription_hub.publish(seq);
                    }
                }
                rows.len()
            }
        };
        // One relaxed atomic per user-facing INSERT/COPY batch. Apply-side
        // appends (`append_columns_data*`) are deliberately NOT counted:
        // the leader applies its own WAL records too, so counting both
        // would double-report every replicated insert.
        self.stats.record_inserts(appended);
        Ok(appended)
    }

    /// Published (visible) row count of one partition (0 when
    /// absent). This is the count queries observe; rows appended by
    /// an in-flight statement are not included until it publishes.
    /// Positional replication positions use
    /// [`Self::physical_row_count_for_date`] instead — the Phase 7f F
    /// error-propagation contract lives there now (this value would
    /// be wrong as a `start_row` mid-statement by design). Errors
    /// propagate on the lazy-load path (absent watermark entry
    /// against a corrupt partition).
    pub fn row_count_for_date(&self, date: Date) -> Result<usize> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                Ok(guard
                    .get(&date)
                    .map(|cols| cols.first().map_or(0, MemColumn::len))
                    .unwrap_or(0))
            }
            TableKind::Disk(disk) => {
                let _gate = self.publish_gate.read();
                disk.visible_count(date)
            }
        }
    }

    /// Append typed column vectors directly (replication positional apply).
    /// Symbols arrive as `SymbolStr` (or raw validated indexes).
    /// Disk appends are NOT published here — the caller publishes the
    /// whole statement/record at its end (see the disk branch).
    /// Crate-private: the publish counterpart is crate-private too, so
    /// external callers could append rows no reader could ever see.
    pub(crate) fn append_columns_data(
        &self,
        date: Date,
        columns: Vec<ColumnData>,
        mem_symbols: Option<&MemSymbols>,
    ) -> Result<usize> {
        // DELETE §11 adaptive scan: record that a per-statement INSERT is
        // flowing so an in-flight DELETE can pick the gentle scan pool
        // instead of starving this append.  Bulk seeds use `Table::append`
        // directly and deliberately do not touch this signal.
        let rows = columns.first().map_or(0, ColumnData::len);
        crate::delete_sched::note_append();
        crate::delete_sched::note_writer_rows(rows as u64);
        self.check_not_retired()?;
        if columns.is_empty() {
            return Err(Error::TypeError("append with no columns".into()));
        }
        let appended = match &self.kind {
            TableKind::Disk(disk) => {
                // Pre-insert the watermark BEFORE bytes land so no
                // reader can lazy-load a mid-append tail. Deliberately
                // NO publish and NO cache note here: the caller
                // publishes the whole statement/record once every
                // partition landed (`append_partitioned` standalone,
                // `apply_log_record_inner` in replication).
                disk.ensure_visible_entry(date)?;
                let (appended, first_for_date) = {
                    let mut table = disk.lock();
                    let first_for_date = !table.has_writer(date);
                    // #381: pre-append physical rows, so a failure of
                    // the flush AFTER a successful append (the
                    // append's own bytes already reached the files)
                    // rolls the partition back to exactly its
                    // pre-statement lengths instead of leaving an
                    // unpublished tail that later appends splice
                    // onto. `Table::append_inner` already rolls back
                    // its own write/flush failures; this covers the
                    // second flush (symbol dictionary + buffers).
                    let pre_rows = table
                        .writer_row_count(date)
                        .map(|n| n as u64)
                        .or_else(|| table.row_count(date).ok().map(|n| n as u64))
                        .unwrap_or(0);
                    let a = table.append(date, Batch::new(columns))?;
                    match table.flush_partition_buffers_and_symbols(date) {
                        Ok(()) => (a, first_for_date),
                        Err(fe) => {
                            let rolled = table.truncate_partition_to(date, pre_rows);
                            drop(table);
                            disk.invalidate_date(date);
                            return match rolled {
                                Ok(()) => Err(fe),
                                Err(rb) => Err(Error::OutcomeUnknown(format!(
                                    "append flushed-partition rollback to {pre_rows} rows failed ({rb}) after flush error ({fe}); outcome unknown"
                                ))),
                            };
                        }
                    }
                };
                // `Table::append` may have auto-sealed older
                // partitions below the catalog; a vacuum-filtering
                // seal leaves `visible > physical` stale there.
                // Unpublished statement tails have physical >=
                // visible, so reconcile is a no-op for them. Only a
                // first-for-date append can trigger the seal, so
                // skip the sweep on every subsequent append (the
                // single-row INSERT hot path under load).
                if first_for_date {
                    self.reconcile_auto_sealed_visible(date);
                }
                appended
            }
            TableKind::Mem(mem) => {
                let symbols = mem_symbols.ok_or_else(|| {
                    Error::TypeError("internal: in-memory append without a symbol store".into())
                })?;
                let mem_cols = data_to_mem_columns(&self.schema, columns, symbols)?;
                mem.append(&self.schema, date, mem_cols);
                rows
            }
        };
        self.stats.record_inserts(appended);
        Ok(appended)
    }

    /// Borrowed-slice counterpart of [`Self::append_columns_data`]
    /// for replication apply's no-overlap case: the record's columns
    /// are written without deep-cloning them first (the owned path
    /// used to `columns.to_vec()` — every inner `Vec` and every
    /// `SymbolStr` `String` copied — only for the disk writer to
    /// replace the symbol columns with interned indexes anyway).
    /// Disk tables append straight from the borrowed slice via
    /// [`Table::append_borrowed`]; the in-memory branch still hands
    /// `data_to_mem_columns` an owned clone (mem tables are the
    /// cheap no-WAL control path, not the disk write path this
    /// exists for). Same publish contract as the owned variant:
    /// disk appends are NOT published here.
    pub(crate) fn append_columns_data_borrowed(
        &self,
        date: Date,
        columns: &[ColumnData],
        mem_symbols: Option<&MemSymbols>,
    ) -> Result<usize> {
        let rows = columns.first().map_or(0, ColumnData::len);
        crate::delete_sched::note_append();
        crate::delete_sched::note_writer_rows(rows as u64);
        self.check_not_retired()?;
        if columns.is_empty() {
            return Err(Error::TypeError("append with no columns".into()));
        }
        let appended = match &self.kind {
            TableKind::Disk(disk) => {
                disk.ensure_visible_entry(date)?;
                let (appended, first_for_date) = {
                    let mut table = disk.lock();
                    let first_for_date = !table.has_writer(date);
                    // #381: see `append_columns_data` — roll the
                    // physical append back on a post-append flush
                    // failure so no unpublished tail survives.
                    let pre_rows = table
                        .writer_row_count(date)
                        .map(|n| n as u64)
                        .or_else(|| table.row_count(date).ok().map(|n| n as u64))
                        .unwrap_or(0);
                    let a = table.append_borrowed(date, columns)?;
                    match table.flush_partition_buffers_and_symbols(date) {
                        Ok(()) => (a, first_for_date),
                        Err(fe) => {
                            let rolled = table.truncate_partition_to(date, pre_rows);
                            drop(table);
                            disk.invalidate_date(date);
                            return match rolled {
                                Ok(()) => Err(fe),
                                Err(rb) => Err(Error::OutcomeUnknown(format!(
                                    "append flushed-partition rollback to {pre_rows} rows failed ({rb}) after flush error ({fe}); outcome unknown"
                                ))),
                            };
                        }
                    }
                };
                if first_for_date {
                    self.reconcile_auto_sealed_visible(date);
                }
                appended
            }
            TableKind::Mem(mem) => {
                let symbols = mem_symbols.ok_or_else(|| {
                    Error::TypeError("internal: in-memory append without a symbol store".into())
                })?;
                let mem_cols = data_to_mem_columns(&self.schema, columns.to_vec(), symbols)?;
                mem.append(&self.schema, date, mem_cols);
                rows
            }
        };
        self.stats.record_inserts(appended);
        Ok(appended)
    }

    /// Preflight for replicated appends: ensure writers for `date`
    /// can be opened (creating the partition if needed) so `EMFILE` /
    /// schema errors surface before the statement is WAL-logged.
    /// In-memory tables need no files and always succeed. Closed
    /// partitions fail with [`Error::PartitionClosed`].
    pub fn ensure_partition_writer(&self, date: Date) -> Result<()> {
        match &self.kind {
            TableKind::Mem(_) => {
                if self.is_closed(date) {
                    return Err(Error::PartitionClosed(date));
                }
                Ok(())
            }
            TableKind::Disk(disk) => {
                {
                    let table = disk.lock();
                    table.ensure_partition_writer(date)?;
                }
                // Pre-insert the watermark before any apply bytes can
                // land for this partition (leader preflight).
                disk.ensure_visible_entry(date)?;
                disk.note_append(date);
                Ok(())
            }
        }
    }

    /// Roll back partition `date` to `keep_rows` rows (leader-side
    /// rollback of a partially applied statement). Disk partitions
    /// truncate their column files; in-memory partitions truncate
    /// their vectors. Returns the row count now present.
    ///
    /// #414 invariant: a LIVE cut never goes below the published
    /// row count `W` (the visible watermark readers snapshot
    /// against). Readers only touch bytes below `W`, so cutting to
    /// `keep_rows >= W` cannot strand a pinned mmap; every live
    /// caller here is a rollback to the pre-append/pre-tx start,
    /// which is exactly `W`. Cuts below `W` are boot-only (startup
    /// heal, torn-tail replay), where no mapping from a previous
    /// incarnation can exist once that incarnation has drained
    /// (`RaftRuntime::shutdown`); they go through
    /// [`Self::truncate_partition_date_at_boot`]. Tx Segment
    /// rollbacks (`_for_txid` / `_for_commit_record`) are exempt
    /// from the visible-map check: there `keep_rows` is the tx's
    /// allocated start (proven by the txid/commit-record evidence),
    /// i.e. exactly the pre-tx watermark, while the visible map
    /// already counts the tx's own tail.
    pub fn truncate_partition_date(&self, date: Date, keep_rows: u64) -> Result<usize> {
        self.truncate_partition_date_for_txid(date, keep_rows, None)
    }

    /// `truncate_partition_date` for the COPY Segment rollback
    /// (`src/sql/tx.rs`): `rollback_txid` is the transaction being
    /// rolled back, passed down so a missing live column at
    /// `keep_rows == 0` is legitimized only by that txid's complete
    /// segments plus its `--start` meta (#287 round 3). All other
    /// callers use `truncate_partition_date` (strict, no txid).
    /// `truncate_partition_date` for the replicated COPY Segment
    /// rollback (#287 round 4): allocation evidence is the commit
    /// record's recorded start for `txid` (`committed_start`), not a
    /// `--start` meta file. Legitimizes only when
    /// `committed_start == keep_rows`; txid correlation and segment
    /// completeness checks are unchanged.
    pub(crate) fn truncate_partition_date_for_commit_record(
        &self,
        date: Date,
        keep_rows: u64,
        txid: u64,
        committed_start: u64,
    ) -> Result<usize> {
        match &self.kind {
            TableKind::Mem(mem) => {
                mem.truncate_to(&self.schema, date, keep_rows as usize);
                self.row_count_for_date(date)
            }
            TableKind::Disk(disk) => {
                let _gate = self.publish_gate.write();
                // #464: drop the cached template BEFORE the cut
                // decides COW vs in-place, under the write gate (no
                // new snapshot can re-pin in between: acquisition
                // takes the read gate). A snapshot clone that is
                // still live keeps the cells — and their registry
                // pins — alive, so a truly live reader still forces
                // COW; a merely cached template no longer does.
                disk.invalidate_date(date);
                // No visible-map check here (#414): this is a tx
                // rollback to the tx's allocated start recorded in
                // the commit record (`committed_start == keep_rows`
                // is enforced by the proof checks below), and the
                // visible map at this point includes the tx's own
                // segment-merged tail — the pre-tx watermark the
                // invariant names is `keep_rows` itself, by
                // construction of the proof, not the current map.
                {
                    let table = disk.lock();
                    table.truncate_partition_to_for_commit_record(
                        date,
                        keep_rows,
                        txid,
                        committed_start,
                    )?;
                }
                let actual = {
                    let table = disk.lock();
                    table.row_count(date)?
                };
                disk.set_visible_inner(date, actual);
                disk.invalidate_date(date);
                Ok(actual)
            }
        }
    }

    pub(crate) fn truncate_partition_date_for_txid(
        &self,
        date: Date,
        keep_rows: u64,
        rollback_txid: Option<u64>,
    ) -> Result<usize> {
        // Tx Segment rollback (`Some(txid)`): exempt from the
        // visible-map assert for the same reason as the
        // commit-record variant — `keep_rows` is the tx's allocated
        // start (the pre-tx watermark), while the visible map
        // already counts this tx's merged tail. The strict
        // statement-rollback path (`None`) keeps the assert.
        let allow_below_published = rollback_txid.is_some();
        self.truncate_partition_date_for_txid_inner(
            date,
            keep_rows,
            rollback_txid,
            allow_below_published,
        )
    }

    /// Boot-only cut below the published watermark (#414): startup
    /// heal and torn-tail replay, run before this incarnation
    /// serves readers and after the previous incarnation has fully
    /// drained (`RaftRuntime::shutdown` waits for its in-flight
    /// applies), so no pinned mapping from a previous incarnation
    /// can exist. Live rollbacks must use
    /// [`Self::truncate_partition_date`] (refuses `keep_rows < W`).
    pub(crate) fn truncate_partition_date_at_boot(
        &self,
        date: Date,
        keep_rows: u64,
    ) -> Result<usize> {
        self.truncate_partition_date_for_txid_inner(date, keep_rows, None, true)
    }

    fn truncate_partition_date_for_txid_inner(
        &self,
        date: Date,
        keep_rows: u64,
        rollback_txid: Option<u64>,
        allow_below_published: bool,
    ) -> Result<usize> {
        match &self.kind {
            TableKind::Mem(mem) => {
                mem.truncate_to(&self.schema, date, keep_rows as usize);
                self.row_count_for_date(date)
            }
            TableKind::Disk(disk) => {
                // Hold the publish gate across truncate + watermark
                // reset: a concurrent snapshot must never observe
                // the physical cut against the pre-truncate watermark
                // (it would fail `physical >= visible` or, worse,
                // serve rows being cut). The watermark is set
                // absolutely (not monotonic publish): physical rows
                // were just cut to `keep_rows`.
                let _gate = self.publish_gate.write();
                if !allow_below_published {
                    check_live_cut_above_published(disk, &self.name, date, keep_rows)?;
                }
                // #464: drop the cached template before the cut
                // decides COW vs in-place (see the commit-record
                // variant): cached-template pins must not force a
                // prefix copy when no live reader exists. Still
                // under the write gate, so no new pin can land
                // between this and the writer-guarded cut below.
                disk.invalidate_date(date);
                {
                    let table = disk.lock();
                    match rollback_txid {
                        None => table.truncate_partition_to(date, keep_rows)?,
                        Some(txid) => {
                            table.truncate_partition_to_for_txid(date, keep_rows, Some(txid))?
                        }
                    }
                }
                // Watermark follows the ACTUAL post-truncate physical
                // count (a missing partition truncates to a no-op 0,
                // never to `keep_rows`). F-08/#414: live cuts refuse
                // `keep_rows < W` above, so this in-place cut never
                // strands a published reader's mmap (see the note on
                // `publish_gate`); boot cuts use the exempt variant.
                let actual = {
                    let table = disk.lock();
                    table.row_count(date)?
                };
                disk.set_visible_inner(date, actual);
                disk.invalidate_date(date);
                Ok(actual)
            }
        }
    }

    /// Ensure an (empty) epoch partition exists so a created table is
    /// discoverable on disk after reopen/snapshot even with zero rows.
    pub fn ensure_epoch_partition(&self) -> Result<()> {
        let epoch = Date::new(1970, 1, 1)?;
        match &self.kind {
            TableKind::Disk(disk) => {
                // Always go through `ensure_partition_writer` (which
                // creates `.schema` + empty column files via
                // `open_writer`, and rewrites an empty/torn `.schema`)
                // instead of an empty `Table::append`: batch validation
                // rejects NUMERIC columns (no `ColumnData` variant maps
                // to them yet), and a torn epoch *directory* without a
                // readable `.schema` must be healed, not mistaken for
                // an existing partition via `dates()`.
                disk.ensure_visible_entry(epoch)?;
                match self.ensure_partition_writer(epoch) {
                    Ok(()) => {}
                    Err(Error::PartitionClosed(_)) => {
                        // A sealed epoch partition already carries a
                        // readable `.schema`; nothing to heal.
                        return Ok(());
                    }
                    Err(e) => return Err(e),
                }
                {
                    let table = disk.lock();
                    table.flush_buffers()?;
                }
                disk.note_append(epoch);
                Ok(())
            }
            TableKind::Mem(mem) => {
                let guard = mem.read();
                if guard.contains_key(&epoch) {
                    return Ok(());
                }
                drop(guard);
                let empty: Vec<MemColumn> =
                    self.schema.iter().map(MemColumn::empty_for_def).collect();
                mem.append(&self.schema, epoch, empty);
                Ok(())
            }
        }
    }

    /// Seal one partition (replication `ClosePartition` apply).
    /// Row counts are unchanged by closing (flush + `.closed`
    /// marker), so the visible watermark needs no adjustment; the
    /// commit lock only serializes against statement writers.
    pub fn close_partition_date(&self, date: Date) -> Result<()> {
        match &self.kind {
            TableKind::Mem(_) => Ok(()),
            TableKind::Disk(disk) => {
                // Clustered close seals first (§13.3) — with
                // tombstones that seal vacuum-filters (§9.1), so
                // capture the below-visible tombstone count for
                // the watermark adjustment, as in seal_partition_date.
                let (visible_before, deleted_below) = {
                    let snap = self.disk_snapshot(date)?;
                    let below = snap
                        .deleted
                        .as_ref()
                        .map_or(0, |s| s.deleted_below(snap.row_count));
                    (snap.row_count, below)
                };
                let _commit = self.commit_guard();
                {
                    let table = disk.lock();
                    table.close_partition(date)?;
                }
                disk.invalidate_date(date);
                if deleted_below > 0 {
                    self.set_visible_count(date, visible_before - deleted_below);
                }
                Ok(())
            }
        }
    }

    /// Close without sealing (replication `ClosePartition` replay
    /// whose log position precedes overlay commits already on disk;
    /// see `DiskTable::close_partition_no_seal`). No vacuum happens,
    /// so no visible-watermark adjustment applies.
    pub(crate) fn close_partition_date_no_seal(&self, date: Date) -> Result<()> {
        match &self.kind {
            TableKind::Mem(_) => Ok(()),
            TableKind::Disk(disk) => {
                let _commit = self.commit_guard();
                {
                    let table = disk.lock();
                    table.close_partition_no_seal(date)?;
                }
                disk.invalidate_date(date);
                Ok(())
            }
        }
    }

    pub(crate) fn flush_disk(&self) -> Result<()> {
        match &self.kind {
            TableKind::Mem(_) => Ok(()),
            TableKind::Disk(disk) => disk.lock().flush(),
        }
    }

    /// Flush + drop all cached disk writers (ALTER/RENAME publish).
    pub(crate) fn drop_disk_writers(&self) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.drop_all_writers();
        }
    }

    /// Flush one partition's writers + symbols to the OS (ALTER
    /// build snapshot / delta-copy freshness).
    pub(crate) fn flush_disk_date(&self, date: Date) -> Result<()> {
        match &self.kind {
            TableKind::Mem(_) => Ok(()),
            TableKind::Disk(disk) => disk.lock().flush_partition_buffers_and_symbols(date),
        }
    }

    /// Remove every on-disk partition directory of this table (DROP TABLE).
    /// In-memory tables are a no-op here (dropping the handle drops the data).
    ///
    /// Deferred removal (issue #240): physical deletion must never fail
    /// the DROP. In-flight readers hold snapshots/mmaps of the dropped
    /// table's files, background seal/vacuum publishes can land files
    /// mid-deletion, and writers flush on their own schedule — a
    /// `remove_dir_all` racing any of them can fail (`Directory not
    /// empty`, a mapped file on Windows, …), and the old code turned
    /// that into an apply error that poisoned the whole node. Instead:
    ///
    /// 1. write the durable DROP marker (crash backstop, as before);
    /// 2. drop writers/cache, then RENAME each `<date>/<table>` dir to
    ///    a unique `.drop-trash-*` sibling in whichever tier root
    ///    holds that date, under `begin_layout_dates` guards (so a
    ///    racing MOVE either finished first — we detach in the new
    ///    root — or cannot snapshot-copy mid-detach, and a later MOVE
    ///    skips the dot-named trash so it cannot resurrect the table)
    ///    — the rename atomically detaches the name (a same-name
    ///    CREATE gets a fresh directory and never sees old files)
    ///    while pinned readers keep their inodes;
    /// 3. delete the trash best-effort; failures stay on disk under
    ///    the trash name (invisible to discovery) and are retried by
    ///    `sweep_drop_trash` at the next pending-drop resolution and
    ///    at every startup (`complete_pending_drops`);
    /// 4. remove the config files, then the marker — the marker is
    ///    retained only while an original dir could not be detached
    ///    or a config file could not be removed, so startup/CREATE
    ///    resolution retries exactly those leftovers. The marker must
    ///    NOT be retained merely because trash deletion is pending:
    ///    a same-name CREATE may already be live under the detached
    ///    name, and startup marker completion would delete ITS dirs.
    ///
    /// This function therefore never returns an IO error for removal
    /// trouble: every failure is logged and deferred. The catalog
    /// change is the durable commit point (WAL record / catalog
    /// removal by the caller); garbage collection of the bytes is
    /// opportunistic and node-local.
    pub fn remove_disk_partitions(&self, root: &Path) -> Result<()> {
        match &self.kind {
            TableKind::Mem(_) => Ok(()),
            TableKind::Disk(disk) => {
                // Release cached templates (and their mmaps) before
                // detaching directories: on Windows a mapped file cannot
                // be deleted. In-flight query snapshots hold their own
                // `Arc`s and are unaffected (they keep their inodes
                // across the rename on POSIX). Drop open writers too:
                // their buffered files would also block deletion, and a
                // lingering writer must never recreate the partition
                // after the DROP.
                // Write a durable root marker BEFORE detaching anything:
                // a crash mid-detach leaves the marker behind, and the
                // next writable open finishes the job
                // (`complete_pending_drops`) before discovering tables.
                // Without this, a leftover partition can be discovered
                // from its surviving `.schema` and WAL replay fails on
                // the missing rows.
                let marker = crate::database::drop_marker_path(root, &self.name);
                let marker_tmp = {
                    let mut tmp = marker.clone().into_os_string();
                    tmp.push(".tmp");
                    std::path::PathBuf::from(tmp)
                };
                let marker_write: Result<()> = (|| {
                    use std::io::Write as _;
                    let mut f = std::fs::OpenOptions::new()
                        .create(true)
                        .write(true)
                        .truncate(true)
                        .open(&marker_tmp)?;
                    f.write_all(self.name.as_bytes())?;
                    f.sync_all()?;
                    drop(f);
                    std::fs::rename(&marker_tmp, &marker)?;
                    crate::partition::sync_dir(root)
                })();
                if let Err(e) = marker_write {
                    // Not fatal: the rename-detach below is itself
                    // atomic, and trash generations are swept at
                    // startup. Log loudly and proceed — returning the
                    // error here poisoned the node (issue #240).
                    crate::log_line!(
                        "warning: cannot write DROP marker for {:?} ({}): {e}; \
                         proceeding with detached removal",
                        self.name,
                        marker.display()
                    );
                }

                self.drop_disk_writers();
                disk.clear_cache();
                // Tier-aware detach under layout guards (main's tiering
                // semantics × issue #240 deferred removal): resolve
                // each date's directory in whichever tier root holds
                // it, holding `begin_layout_dates` guards for the whole
                // detach so a MOVE of any of these dates either
                // completed before (we then resolve the NEW root) or
                // cannot snapshot-copy while we detach (a later MOVE
                // enumerates live dirs only — the detached generation
                // sits under a dot-name it skips — so it can neither
                // resurrect nor strand the dropped table). Physical
                // deletion still never fails the DROP: trash deletion
                // failure defers, and even the parent-dir journal sync
                // below only retains the marker instead of erroring.
                let mut sync_ok = true;
                let (_detached, leftover) = match self.list_dates() {
                    Ok(dates) => {
                        let _layouts = self.tier_registry().map(|t| t.begin_layout_dates(&dates));
                        // #343: a date in an unconfigured tier has no
                        // resolvable dir to detach (never the hot
                        // root); physical deletion never fails DROP.
                        let date_dirs: Vec<std::path::PathBuf> = dates
                            .iter()
                            .map(|date| match self.tier_registry() {
                                Some(tiers) => tiers.date_root(*date),
                                None => crate::tiering::date_root_on_disk(root, *date),
                            })
                            .filter_map(|r| r.ok())
                            .collect();
                        let (detached, leftover) =
                            crate::database::detach_dropped_table_dirs_at(&date_dirs, &self.name);
                        // Journal every detach in its PARENT date
                        // directory (main's rule: fsyncing only the
                        // root leaves entry removals pending on power
                        // loss). A sync failure retains the marker
                        // (startup/CREATE resolution redoes it) — it
                        // must not fail the apply (issue #240).
                        let mut touched: Vec<std::path::PathBuf> = Vec::new();
                        for p in detached.iter().chain(leftover.iter()) {
                            if let Some(parent) = p.parent() {
                                touched.push(parent.to_path_buf());
                            }
                        }
                        touched.sort();
                        touched.dedup();
                        for date_dir in &touched {
                            if let Err(e) = crate::partition::sync_dir(date_dir) {
                                crate::log_line!(
                                    "warning: cannot sync date dir {} after DROP of {:?}: \
                                     {e} (marker retained, retried at resolution)",
                                    date_dir.display(),
                                    self.name
                                );
                                sync_ok = false;
                            }
                        }
                        let _still_pinned = crate::database::try_remove_drop_trash(&detached);
                        (detached, leftover)
                    }
                    Err(e) => {
                        // Listing failed: fall back to the disk scan
                        // across every tier root (hot + persisted
                        // tiers). Unguarded against a concurrent MOVE
                        // of an unlisted date, but the scan-by-shape
                        // detach still cannot resurrect: whatever it
                        // misses keeps the marker (below) only if a
                        // leftover is reported — log loudly.
                        crate::log_line!(
                            "warning: cannot list dates for DROP of {:?}: {e}; \
                             falling back to tier-root disk scan",
                            self.name
                        );
                        let (detached, leftover) =
                            crate::database::detach_dropped_table_dirs(root, &self.name);
                        let _still_pinned = crate::database::try_remove_drop_trash(&detached);
                        (detached, leftover)
                    }
                };
                // The CLUSTER BY config file must not survive the
                // DROP: a later CREATE of the same name without
                // CLUSTER BY would otherwise resurrect the stale
                // cluster setting on reopen. Same for the PRIMARY KEY
                // config: a later unkeyed CREATE must not resurrect a
                // key. Failures retain the marker (below) so startup /
                // CREATE resolution retries them; they never fail here.
                let mut configs_ok = true;
                for path in [
                    root.join(format!(
                        "{}.cluster",
                        crate::types::column_file_name(&self.name)
                    )),
                    root.join(format!(
                        "{}.cluster.tmp",
                        crate::types::column_file_name(&self.name)
                    )),
                    root.join(format!(
                        "{}.primarykey",
                        crate::types::column_file_name(&self.name)
                    )),
                    root.join(format!(
                        "{}.primarykey.tmp",
                        crate::types::column_file_name(&self.name)
                    )),
                ] {
                    match std::fs::remove_file(&path) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => {
                            crate::log_line!(
                                "warning: cannot remove config of dropped table {:?} \
                                 ({}): {e} (deferred)",
                                self.name,
                                path.display()
                            );
                            configs_ok = false;
                        }
                    }
                }
                // Marker last: removed only once every original dir is
                // detached, the parent date dirs are journaled, and
                // the configs are gone — i.e. once the name is fully
                // free for a fresh CREATE. Pending trash deletion does
                // not retain it (see fn docs).
                if leftover.is_empty() && configs_ok && sync_ok {
                    match std::fs::remove_file(&marker) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => {
                            crate::log_line!(
                                "warning: cannot remove DROP marker {}: {e} (deferred)",
                                marker.display()
                            );
                        }
                    }
                    if let Err(e) = crate::partition::sync_dir(root) {
                        crate::log_line!(
                            "warning: cannot sync root after DROP of {:?}: {e}",
                            self.name
                        );
                    }
                } else {
                    crate::log_line!(
                        "warning: DROP of {:?} partially deferred ({} dir(s) not \
                         detached, configs_ok={configs_ok}, sync_ok={sync_ok}); \
                         marker retained for startup/CREATE resolution",
                        self.name,
                        leftover.len()
                    );
                }
                Ok(())
            }
        }
    }
}
