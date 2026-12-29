use super::*;

impl crate::Engine {
    // -----------------------------------------------------------------------
    // TX_COMMIT publish (§3.2)
    // -----------------------------------------------------------------------

    fn seg_start_read(&self, part_root: &Path, txid: u64) -> Option<u64> {
        let path = part_root.join(partition::seg_start_file_name(txid));
        let text = std::fs::read_to_string(path).ok()?;
        text.trim().parse().ok()
    }

    pub(super) fn seg_start_write(&self, part_root: &Path, txid: u64, start: u64) -> Result<()> {
        let path = part_root.join(partition::seg_start_file_name(txid));
        {
            let mut f = File::create(&path)?;
            f.write_all(start.to_string().as_bytes())?;
            f.sync_all()?;
        }
        partition::sync_dir(part_root)?;
        Ok(())
    }

    /// One collected Segment partition's byte move (#382 follow-up 5):
    /// the former serial move-pass arm body, run fanned across
    /// partitions by `apply_tx_commit_inner`. Per-partition
    /// sync-before-return semantics are unchanged (`sync_live`
    /// is `!defer_live_sync`, exactly as the serial calls passed);
    /// only the cross-partition serialization is gone.
    #[allow(clippy::too_many_arguments)]
    fn apply_segment_merge_item(
        &self,
        handle: &TableHandle,
        txid: u64,
        date: Date,
        part_root: &Path,
        start: u64,
        row_count: u64,
        sync_live: bool,
        defer_live_sync: bool,
        fire_mid_publish: bool,
    ) -> Result<()> {
        let end = start.saturating_add(row_count);
        // .schema publish point (issue #303), formerly serial in
        // the move-pass loop: on brand-new partitions this writes
        // + syncs per partition and dominated the serial loop
        // (~100 s of the 132 s byte-moves on the copynew shim).
        self.ensure_schema_file(part_root, handle)?;
        let zero_copy_state = start == 0
            && row_count > 0
            && handle.schema().iter().all(|def| {
                let want = row_count.saturating_mul(def.width() as u64);
                let seg = part_root.join(partition::seg_file_name(txid, &def.name));
                let seg_full = std::fs::metadata(&seg).is_ok_and(|m| m.len() == want);
                let storage = partition::resolve_storage_dir(part_root);
                let live_len = std::fs::metadata(storage.join(&def.name))
                    .map(|m| m.len())
                    .unwrap_or(0);
                (live_len == 0 || live_len == want) && (seg_full || live_len == want)
            });
        let _end_visible: usize = if zero_copy_state {
            handle.drop_partition_writer(date)?;
            let mut on_renamed = || tx_fault_checkpoint(TX_FAULT_MID_SEGMENT_RENAME);
            // Syncs stay per-partition before this merge returns
            // (`sync_live` = !defer_live_sync, as the serial pass
            // passed): deferring them to an end-of-pass wave let
            // concurrent certify/delta readers consume unsynced
            // merged bytes and broke power-loss boot (seeds
            // 3002/3006, plfinal.log). The bound comes from
            // fanning partitions, not from deferring syncs.
            partition::merge_segment_into_live(
                part_root,
                handle.schema(),
                txid,
                start,
                row_count,
                sync_live,
                &mut on_renamed,
            )?;
            end as usize
        } else {
            let visible = handle.row_count_for_date(date)? as u64;
            let physical = handle.physical_row_count_for_date(date)? as u64;
            let already = visible == end && physical == end;
            if !already {
                let mut surplus_done = false;
                if visible != start {
                    if visible < start {
                        return Err(Error::LogGap(format!(
                            "TxCommit Segment tx {txid} partition {}: visible={visible} \
                 != allocated start={start} (predecessor commit missing?)",
                            date
                        )));
                    }
                    // #397 Step 1c surplus (#424 seeds
                    // 3007/3016/3017): visible > start
                    // at boot replay means the live
                    // files already hold this commit's
                    // window (and possibly later
                    // records' rows) — the power-loss
                    // frontier persisted merge writes
                    // whose WAL commit record also
                    // survived. The manifest boot cut
                    // removes the surplus where a
                    // manifest exists; where none does
                    // (no checkpoint yet), verify the
                    // [start, end) window against the
                    // durable segment: on match the
                    // rows are live exactly once and
                    // the merge is skipped; on mismatch
                    // truncate to `start` and merge
                    // from the segment — the segment +
                    // this commit record are the
                    // authority, and every later record
                    // replays after them in WAL order.
                    // Never a bare guard loosening:
                    // unverified surplus is not blessed.
                    let storage = partition::resolve_storage_dir(part_root);
                    // #556/mg78: a live generation carrying this
                    // tx's publish marker was flipped by this very
                    // commit (rewound raft reapply over its own
                    // published generation + later INSERT tail).
                    // The marker is the redo authority — never
                    // truncate it to `start` and re-flip a second
                    // generation (file sets would diverge between
                    // nodes). Later records replay after this one
                    // and re-apply their own windows over the tail.
                    let marker_published =
                        partition::live_generation_has_copy_marker(&storage, txid);
                    let window_matches = visible >= end
                        && (marker_published
                            || partition::segment_window_matches(
                                part_root,
                                &storage,
                                handle.schema(),
                                txid,
                                start,
                                row_count,
                            )
                            || partition::segment_rows_present(
                                part_root,
                                &storage,
                                handle.schema(),
                                txid,
                                row_count,
                            ));
                    if window_matches {
                        crate::log_line!(
                            "[bootcut] TxCommit Segment tx {txid} partition {}: \
                             surplus visible={visible} verified against segment \
                             window [{start},{end}); skipping merge",
                            date
                        );
                        surplus_done = true;
                    } else {
                        crate::log_line!(
                            "[bootcut] TxCommit Segment tx {txid} partition {}: \
                             surplus visible={visible} NOT verified against \
                             segment window [{start},{end}); truncating to \
                             start and re-merging from segment",
                            date
                        );
                        handle.drop_partition_writer(date)?;
                        // #454: the cut to `start` is
                        // proven by this commit record
                        // itself (the allocated pre-tx
                        // watermark the segment merge
                        // below re-lands from the
                        // durable segment), so it must
                        // not go through the strict
                        // live cut: at boot replay the
                        // visible watermark was seeded
                        // from the torn column files
                        // (599000 of 600000 in #454),
                        // and the #414 live guard then
                        // refused the whole boot. Cut
                        // boot-only during WAL replay
                        // (no reader of this incarnation
                        // exists yet); off replay use the
                        // tx-exempt variants, exactly as
                        // `tx_rollback_touched` cuts a
                        // failed Segment commit back to
                        // its allocated start.
                        let replaying = self.replication().is_some_and(|s| s.replay_in_progress());
                        if replaying {
                            handle.truncate_partition_date_at_boot(date, start)?;
                        } else if defer_live_sync {
                            handle.truncate_partition_date_for_txid(date, start, Some(txid))?;
                        } else {
                            handle.truncate_partition_date_for_commit_record(
                                date, start, txid, start,
                            )?;
                        }
                        let mut on_renamed = || tx_fault_checkpoint(TX_FAULT_MID_MERGE_COLUMN);
                        partition::merge_segment_into_live(
                            part_root,
                            handle.schema(),
                            txid,
                            start,
                            row_count,
                            sync_live,
                            &mut on_renamed,
                        )?;
                        surplus_done = true;
                    }
                }
                if !surplus_done {
                    // Drop the cached writer BEFORE the
                    // merge in every case: (a) a zero-copy
                    // rename inside the merge would strand
                    // the writer on an unlinked inode, and
                    // (b) a surviving writer's cached
                    // ts_sorted/last_ts (and its `.attrs`
                    // persist on eviction) would go stale
                    // across the merged rows. Dropping
                    // flushes buffers without persisting
                    // the flag; the merge writes the final
                    // `.attrs` itself, and the next writer
                    // re-reads it.
                    handle.drop_partition_writer(date)?;
                    let mut on_renamed = || tx_fault_checkpoint(TX_FAULT_MID_MERGE_COLUMN);
                    partition::merge_segment_into_live(
                        part_root,
                        handle.schema(),
                        txid,
                        start,
                        row_count,
                        sync_live,
                        &mut on_renamed,
                    )?;
                }
            }
            end as usize
        };
        if fire_mid_publish {
            tx_fault_checkpoint(TX_FAULT_MID_PUBLISH)?;
        }
        Ok(())
    }

    pub(crate) fn apply_tx_commit(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[TxPartitionCommit],
        record_seq: u64,
    ) -> Result<Vec<PublishTarget>> {
        self.apply_tx_commit_inner(txid, table, schema_version, partitions, false, record_seq)
    }

    /// Commit apply. With `defer_live_sync` (standalone journal
    /// mode only) segment merges skip their per-column fsync and
    /// staging files are retained; the caller fsyncs live files
    /// after publish/unlock and only then deletes staging + the
    /// journal (crash before that redoes from segments + journal).
    ///
    /// Any byte-move failure rolls every touched partition back to
    /// its allocated start (segments/registry retained for WAL or
    /// journal redo) while still holding the commit lock; if the
    /// rollback itself fails, writes are banned engine-wide until
    /// restart instead of serving uncertain physical state.
    fn apply_tx_commit_inner(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[TxPartitionCommit],
        defer_live_sync: bool,
        record_seq: u64,
    ) -> Result<Vec<PublishTarget>> {
        if self.tx_outcome_peek(txid).is_some() {
            // Already resolved (redo): physical state / flips are
            // at end; nothing to re-publish (§5.2 idempotent-complete).
            return Ok(Vec::new());
        }
        let handle = match self.lookup_table(table) {
            Ok(h) => h,
            Err(_) => {
                // Table dropped mid-tx: discard staging state,
                // record the outcome, poison-skip (never fail-stop
                // the SM on a legitimate log sequence).
                let _ = self.tx_discard_registered(txid);
                self.tx_record_outcome(
                    txid,
                    TxOutcome::Failed(format!("table {table:?} not found at commit")),
                );
                self.tx_rebuild_blocked();
                return Ok(Vec::new());
            }
        };
        if schema_version != handle.schema_version() {
            let current = handle.schema_version();
            self.tx_discard_registered(txid)?;
            self.tx_record_outcome(
                txid,
                TxOutcome::SchemaChanged(format!(
                    "tx {txid} committed at schema_version {schema_version}, \
                     current is {current}"
                )),
            );
            self.tx_rebuild_blocked();
            self.tx_drain_pending()?;
            return Ok(Vec::new());
        }
        // #397 Step 1c piece-skip (§5.2 step 5): a TxCommit piece at or
        // below its partition's certified manifest lsn is already
        // reflected in the named generation (the boot cut truncated
        // the files to the certified lengths) — skip those pieces
        // whole, before any placement guard consults them. Live
        // records always carry seq > lsn, so this only fires on
        // replay/redo.
        let manifest_covered = |part: &TxPartitionCommit| -> bool {
            if record_seq == 0 || handle.is_in_memory() {
                return false;
            }
            let Ok(Some(part_root)) = self.tx_partition_root(table, part.date) else {
                return false;
            };
            // Physically-present guard (mirrors the Append piece-skip):
            // a covered piece whose certified end rows are not on disk
            // falls through to the placement guards, which refuse
            // loudly, instead of being skipped into silent loss.
            let end = part.start_row.saturating_add(part.row_count);
            crate::manifest_recovery::cached_manifest_lsn(&part_root, handle.table_id())
                .is_some_and(|(lsn, rows)| {
                    record_seq <= lsn
                        && end <= rows
                        && handle
                            .physical_row_count_for_date(part.date)
                            .map(|cur| (cur as u64) >= end)
                            .unwrap_or(false)
                })
        };
        let original_partitions = partitions;
        let all_manifest_covered = !partitions.is_empty()
            && !handle.is_in_memory()
            && partitions.iter().all(manifest_covered);
        let filtered_partitions: Vec<TxPartitionCommit>;
        let partitions: &[TxPartitionCommit] = if !all_manifest_covered
            && !handle.is_in_memory()
            && partitions.iter().any(manifest_covered)
        {
            filtered_partitions = partitions
                .iter()
                .filter(|p| !manifest_covered(p))
                .cloned()
                .collect();
            crate::log_line!(
                "[bootcut] TxCommit tx {txid} seq {record_seq}: skipping {} \
                 manifest-covered piece(s)",
                original_partitions.len() - filtered_partitions.len()
            );
            &filtered_partitions
        } else {
            partitions
        };
        // N2: explicit/COPY transaction commit is a direct partition
        // writer (segment merges / new-partition publish / staging
        // deletes / rollback). Hold tier write guards for every touched
        // date, acquired BEFORE the table commit guard.
        let _tier_guards = if handle.is_in_memory() {
            Vec::new()
        } else {
            self.tier_write_guards(partitions.iter().map(|p| p.date))?
        };
        if !handle.is_in_memory()
            && (all_manifest_covered || self.tx_already_merged(&handle, original_partitions)?)
        {
            // Nothing to move. Drop the staging and the registry entry
            // without the truncation an abort would do.
            self.tx_registry_lock().txs.remove(&txid);
            for part in original_partitions {
                if part.placement == TxPlacement::InPlace {
                    handle.set_auto_seal_hold(part.date, false);
                }
                self.delete_staging_files_for(&handle, txid, part.date);
            }
            self.tx_record_outcome(txid, TxOutcome::Committed);
            self.tx_rebuild_blocked();
            drop(_tier_guards);
            self.tx_drain_pending()?;
            return Ok(Vec::new());
        }
        if !handle.is_in_memory() {
            for part in partitions {
                if handle.is_closed(part.date) {
                    self.tx_discard_registered(txid)?;
                    self.tx_record_outcome(txid, TxOutcome::PartitionClosed(part.date));
                    self.tx_rebuild_blocked();
                    drop(_tier_guards);
                    self.tx_drain_pending()?;
                    return Ok(Vec::new());
                }
            }
        }
        let is_mem = handle.is_in_memory();
        let mut targets: Vec<PublishTarget> = Vec::new();
        let mut touched: Vec<TxTouchedPart> = Vec::new();
        let move_result: Result<()> = {
            let _commit = handle.commit_guard();
            let mut reg = self.tx_registry_lock();
            let timing = commit_timing_enabled();
            let t_verify = std::time::Instant::now();
            let r: Result<()> = (|| {
                // #461: boot WAL replay only — no reader of this
                // incarnation exists yet and the replayed TxChunks
                // (applied just before this commit, in log order)
                // are the authority that re-lands the exact acked
                // rows. The live-stream refusals below are unchanged.
                let replaying = self.replication().is_some_and(|s| s.replay_in_progress());
                // Verification pass (§3.2): every partition must be in a
                // publishable or already-published state before any byte
                // moves.
                for part in partitions {
                    let st = reg
                        .txs
                        .get(&txid)
                        .and_then(|tx| tx.partitions.get(&part.date));
                    if let Some(st) = st {
                        if st.placement != part.placement {
                            return Err(Error::CorruptLog(format!(
                                "TxCommit tx {txid} partition {} placement {:?} != landed {:?}",
                                part.date, part.placement, st.placement
                            )));
                        }
                        if st.rows_so_far != part.row_count {
                            return Err(Error::CorruptLog(format!(
                                "TxCommit tx {txid} partition {} row_count {} != landed {}",
                                part.date, part.row_count, st.rows_so_far
                            )));
                        }
                    }
                    if !is_mem && part.placement == TxPlacement::InPlace {
                        let visible = handle.row_count_for_date(part.date)? as u64;
                        let physical = handle.physical_row_count_for_date(part.date)? as u64;
                        let end = part.start_row.saturating_add(part.row_count);
                        let ok = (visible == part.start_row && physical == end)
                            || (visible == end && physical == end);
                        // #461 torn replay: at boot the visible
                        // watermark is seeded from the torn column
                        // files, so it can sit strictly inside this
                        // tx's window (seeded from the torn tail,
                        // e.g. visible=2 of end=3) while the replayed
                        // chunks have just re-landed physical rows to
                        // exactly `end`. That state is proven by the
                        // chunk records replayed above in log order —
                        // publish (the byte-move arm returns `end`)
                        // reconciles it exactly once. A physical
                        // shortfall (no chunk source landed `end`)
                        // still refuses below, as does any such state
                        // off replay.
                        let torn_replay_ok = replaying
                            && physical == end
                            && visible >= part.start_row
                            && visible <= end;
                        if !ok && !torn_replay_ok {
                            return Err(Error::LogGap(format!(
                                "TxCommit InPlace tx {txid} partition {}: visible={visible} \
                             physical={physical}, expected start={} end={end}",
                                part.date, part.start_row
                            )));
                        }
                        if torn_replay_ok && !ok {
                            crate::log_line!(
                                "[bootcut] TxCommit InPlace tx {txid} partition {}: \
                                 torn-seeded visible={visible} inside [{}, {end}) with \
                                 physical={physical} re-landed by replayed chunks; \
                                 publishing the commit end",
                                part.date,
                                part.start_row
                            );
                        }
                    }
                    if !is_mem && part.placement == TxPlacement::NewPartition {
                        // The staging generation must still be staged
                        // (redo after a completed flip has no staging
                        // dir and passes via the row-count check in the
                        // byte-move pass). Staged + any live rows —
                        // visible, or physical-but-unpublished (an
                        // open InPlace tail) — means a concurrent
                        // writer (or a second NewPartition transaction)
                        // owns this partition: flip-replacing them
                        // would lose those rows.
                        let part_root = self
                            .tx_partition_root(handle.name(), part.date)?
                            .ok_or_else(|| {
                                Error::Repl("tx commit on a disk table without a root".into())
                            })?;
                        let staging_dir = part_root.join(partition::copy_tmp_dir_name(txid));
                        let staging_exists = staging_dir.is_dir();
                        if staging_exists {
                            let visible = handle.row_count_for_date(part.date)? as u64;
                            // Physical rows matter too, not just the
                            // watermark: an open InPlace tx's tail is
                            // physical-but-invisible (visible == 0), and
                            // flipping CURRENT would silently discard
                            // rows whose only copy is the live files.
                            let physical = handle.physical_row_count_for_date(part.date)? as u64;
                            if visible != 0 || physical != 0 {
                                // #461 torn replay: the live generation
                                // on disk is this commit's own already-
                                // flipped generation, torn (visible/
                                // physical seeded from the torn files,
                                // at most this commit's row_count), and
                                // the replayed chunks have just rebuilt
                                // the staging generation from the WAL.
                                // Flipping the rebuilt staging over the
                                // torn generation restores exactly the
                                // acked rows; later records replay after
                                // this commit in log order. Require the
                                // rebuilt staging to be complete (exact
                                // row widths) — an incomplete staging
                                // proves nothing and still refuses.
                                // Off replay, and for live rows beyond
                                // this commit, the concurrent-writer
                                // refusal below is unchanged: no reader
                                // of this incarnation exists at boot,
                                // but a live writer's rows are the only
                                // copy of those rows.
                                let staging_complete = handle.schema().iter().all(|def| {
                                    let file = staging_dir.join(&def.name);
                                    let want = if def.is_var_blob_storage() {
                                        part.row_count.saturating_add(1).saturating_mul(8)
                                    } else {
                                        match def.require_fixed_width() {
                                            Ok(w) => part.row_count.saturating_mul(w as u64),
                                            Err(_) => return false,
                                        }
                                    };
                                    let len_ok =
                                        std::fs::metadata(&file).is_ok_and(|m| m.len() == want);
                                    len_ok
                                        && (!def.is_var_blob_storage()
                                            || PathBuf::from(crate::types::var_blob_file_name(
                                                &file.to_string_lossy(),
                                            ))
                                            .exists())
                                });
                                let torn_replay_ok = replaying
                                    && visible <= part.row_count
                                    && physical <= part.row_count
                                    && staging_complete;
                                if !torn_replay_ok {
                                    return Err(Error::LogGap(format!(
                                        "TxCommit NewPartition tx {txid} partition {}: \
                                 staging present but visible rows = {visible}, \
                                 physical rows = {physical} \
                                 (concurrent writer owns this partition)",
                                        part.date
                                    )));
                                }
                                crate::log_line!(
                                    "[bootcut] TxCommit NewPartition tx {txid} partition {}: \
                                     torn live generation visible={visible} physical={physical} \
                                     (<= committed {}), staging rebuilt complete by replayed \
                                     chunks; flipping the rebuilt generation",
                                    part.date,
                                    part.row_count
                                );
                            }
                        }
                    }
                    if !is_mem && part.placement == TxPlacement::Segment {
                        let part_root = self
                            .tx_partition_root(handle.name(), part.date)?
                            .ok_or_else(|| {
                                Error::Repl("tx commit on a disk table without a root".into())
                            })?;
                        for def in handle.schema() {
                            let seg = part_root.join(partition::seg_file_name(txid, &def.name));
                            let want = if def.is_var_blob_storage() {
                                part.row_count.saturating_add(1).saturating_mul(8)
                            } else {
                                part.row_count
                                    .saturating_mul(def.require_fixed_width()? as u64)
                            };
                            match std::fs::metadata(&seg) {
                                Ok(m) if m.len() == want => {
                                    if def.is_var_blob_storage() {
                                        let blob = PathBuf::from(crate::types::var_blob_file_name(
                                            &seg.to_string_lossy(),
                                        ));
                                        if !blob.exists() {
                                            return Err(Error::CorruptColumnFile(format!(
                                                "TxCommit tx {txid} segment {} missing var blob",
                                                seg.display()
                                            )));
                                        }
                                    }
                                }
                                Ok(m) => {
                                    return Err(Error::CorruptColumnFile(format!(
                                    "TxCommit tx {txid} segment {} has {} bytes, expected {want}",
                                    seg.display(),
                                    m.len()
                                )));
                                }
                                Err(e) => {
                                    // Zero-copy publish may already have
                                    // renamed this column into place (or a
                                    // start-0 merge completed before a
                                    // crash): the live file holding the
                                    // full expected width is the renamed
                                    // segment. Standalone journal redo
                                    // (recorded start > 0, merged end in
                                    // place) lands here too.
                                    let storage = partition::resolve_storage_dir(&part_root);
                                    let live_len = std::fs::metadata(storage.join(&def.name))
                                        .map(|m| m.len())
                                        .unwrap_or(0);
                                    let end_row = part.start_row.saturating_add(part.row_count);
                                    let merged_end = if def.is_var_blob_storage() {
                                        end_row.saturating_add(1).saturating_mul(8)
                                    } else {
                                        end_row.saturating_mul(def.require_fixed_width()? as u64)
                                    };
                                    if live_len != want && live_len != merged_end {
                                        return Err(Error::CorruptColumnFile(format!(
                                            "TxCommit tx {txid} segment {} missing: {e}",
                                            seg.display()
                                        )));
                                    }
                                }
                            }
                        }
                    }
                }
                tx_fault_checkpoint(TX_FAULT_AFTER_COMMIT_VERIFY)?;
                if timing {
                    crate::log_line!(
                    "[commit-timing] tx {txid} verify+alloc-check {:?} ({} partitions, defer_sync={defer_live_sync})",
                    t_verify.elapsed(),
                    partitions.len()
                );
                }
                let t_moves = std::time::Instant::now();
                // Byte-move + target pass. Segment merges and
                // NewPartition publishes are COLLECTED here (their
                // touched entries pushed serially, for rollback)
                // and fanned out after the loop below (#382
                // follow-up 5): per-partition sync-before-return
                // semantics are preserved, but the guard-held sync
                // depth is one partition's syncs x ceil(parts/width)
                // instead of the serial sum over partitions. The
                // deferred wave of the first #382-remainder-(b)
                // cut is gone: syncing columns only after the whole
                // move pass let concurrent certify/delta readers
                // consume unsynced merged bytes (power-loss
                // boot refusals on seeds 3002/3006, plfinal.log).
                let mut seg_items: Vec<(usize, Date, PathBuf, u64, u64)> = Vec::new();
                let mut new_items: Vec<(usize, Date, PathBuf, u64)> = Vec::new();
                let mem_symbols = self.mem_symbols();
                for (idx, part) in partitions.iter().enumerate() {
                    let end_visible: usize = match (is_mem, part.placement) {
                        (true, _) => {
                            // Append the staged columns now (mem
                            // visibility is physical until B5).
                            let staged = {
                                let tx = reg.txs.get(&txid).ok_or_else(|| {
                                    Error::LogGap(format!(
                                        "TxCommit tx {txid} on mem table without staging state \
                                     (chunk records not replayed)"
                                    ))
                                })?;
                                let st = tx.partitions.get(&part.date).ok_or_else(|| {
                                    Error::LogGap(format!(
                                        "TxCommit tx {txid} partition {} has no mem staging",
                                        part.date
                                    ))
                                })?;
                                if st.mem_columns.is_empty() {
                                    Vec::new()
                                } else {
                                    st.mem_columns.clone()
                                }
                            };
                            touched.push(TxTouchedPart {
                                date: part.date,
                                placement: part.placement,
                                start_row: part.start_row,
                                commit_start_row: None,
                                row_count: part.row_count,
                                prev_current: None,
                            });
                            if !staged.is_empty() {
                                handle.append_columns_data(
                                    part.date,
                                    staged,
                                    mem_symbols.as_deref(),
                                )?;
                            }
                            handle.row_count_for_date(part.date)?
                        }
                        (false, TxPlacement::InPlace) => {
                            touched.push(TxTouchedPart {
                                date: part.date,
                                placement: part.placement,
                                start_row: part.start_row,
                                commit_start_row: None,
                                row_count: part.row_count,
                                prev_current: None,
                            });
                            (part.start_row.saturating_add(part.row_count)) as usize
                        }
                        (false, TxPlacement::Segment) => {
                            let part_root = self
                                .tx_partition_root(handle.name(), part.date)?
                                .ok_or_else(|| {
                                    Error::Repl("tx commit on a disk table without a root".into())
                                })?;
                            let registry_start = reg
                                .txs
                                .get(&txid)
                                .and_then(|tx| tx.partitions.get(&part.date))
                                .and_then(|st| st.allocated_start);
                            // The commit record carries the allocated start
                            // (recorded by the frontend under the mode's
                            // commit serialization: `commit_parts` for the
                            // WAL modes, `tx_allocate_segment_start`'s
                            // return for standalone). It is the durable
                            // source of the ORIGINAL start — on a replay
                            // after restart the registry is gone, and
                            // re-allocating from the current visible count
                            // would merge the rows twice. The registry's
                            // standalone allocation, when present, must
                            // agree with it exactly.
                            if let Some(registry_start) = registry_start {
                                if registry_start != part.start_row {
                                    return Err(Error::CorruptLog(format!(
                                        "TxCommit Segment tx {txid} partition {}: \
                                         registry allocated start {registry_start} != \
                                         commit-record start_row {}",
                                        part.date, part.start_row
                                    )));
                                }
                            }
                            let start = part.start_row;
                            // The allocated-start META is written only on
                            // the standalone (journal, deferred-sync) path,
                            // whose frontend already persisted it at
                            // allocation (`tx_allocate_segment_start`) —
                            // this read-compare rewrite only repairs a
                            // missing/torn meta before the merge whose
                            // rollback legitimizes through it. The
                            // replicated apply path writes NO meta and
                            // reads none (#287 round 4): its rollback
                            // legitimizes through the commit record's
                            // `start_row` carried in
                            // `TxTouchedPart::commit_start_row`, so a
                            // clean replicated commit pays no per-commit
                            // meta fsync (round 3's replicated write was
                            // a reproducible COPY regression).
                            if defer_live_sync
                                && self.seg_start_read(&part_root, txid) != Some(start)
                            {
                                self.seg_start_write(&part_root, txid, start)?;
                            }
                            let end = start.saturating_add(part.row_count);
                            touched.push(TxTouchedPart {
                                date: part.date,
                                placement: part.placement,
                                start_row: start,
                                commit_start_row: Some(part.start_row),
                                row_count: part.row_count,
                                prev_current: None,
                            });
                            // Publish point for the partition metadata
                            // (issue #303): segment landing deliberately
                            // writes no `.schema`, so a commit that is
                            // about to merge live bytes in is where a
                            // brand-new partition gains one. The WAL
                            // TxCommit record is already durable before
                            // apply runs, so a crash after this write
                            // replays the commit and redoes the merge.
                            // (ensure_schema_file itself runs in the
                            // fanned merge worker — see
                            // apply_segment_merge_item.)
                            // Zero-copy states (clean, torn mid-rename,
                            // or fully renamed): every live column is
                            // empty or exactly the segment width, and
                            // every segment is either intact or already
                            // renamed (live at full width). The strict
                            // visible/physical counts below cannot run
                            // here — a torn live generation fails their
                            // column-length consistency check — and the
                            // merge itself is idempotent over exactly
                            // these states. Sound because start==0 was
                            // allocated against an empty partition and
                            // log/journal order prevents any append from
                            // applying between allocation and this merge.
                            seg_items.push((
                                idx,
                                part.date,
                                part_root.clone(),
                                start,
                                part.row_count,
                            ));
                            end as usize
                        }
                        (false, TxPlacement::NewPartition) => {
                            let part_root = self
                                .tx_partition_root(handle.name(), part.date)?
                                .ok_or_else(|| {
                                    Error::Repl("tx commit on a disk table without a root".into())
                                })?;
                            let prev_current =
                                std::fs::read_to_string(part_root.join(partition::CURRENT_FILE))
                                    .ok()
                                    .map(|t| t.trim().to_string())
                                    .filter(|t| partition::is_generation_name(t));
                            touched.push(TxTouchedPart {
                                date: part.date,
                                placement: part.placement,
                                start_row: part.start_row,
                                commit_start_row: None,
                                row_count: part.row_count,
                                prev_current,
                            });
                            // Publish deferred to the fanned phases
                            // after this loop (#382 follow-up 5): the
                            // cached writer is dropped there BEFORE
                            // the flip, mirroring the serial order
                            // (writer paths point into the superseded
                            // generation; a surviving writer would
                            // append into the orphaned generation).
                            new_items.push((idx, part.date, part_root, part.row_count));
                            part.row_count as usize
                        }
                    };
                    targets.push((Arc::clone(&handle), part.date, end_visible));
                    // Segment/NewPartition idx0 fires MID_PUBLISH in
                    // its fanned phase below (after its own publish);
                    // every other arm fires here exactly as before.
                    let deferred_arm = !is_mem
                        && matches!(
                            part.placement,
                            TxPlacement::Segment | TxPlacement::NewPartition
                        );
                    if idx == 0 && !deferred_arm {
                        tx_fault_checkpoint(TX_FAULT_MID_PUBLISH)?;
                    }
                }
                // Fanned byte-move phases (#382 follow-up 5): Segment
                // merges (sync-before-return per partition, as the
                // serial pass) and NewPartition publishes (prepare
                // syncs, then flips) run side by side across
                // partitions. `touched` already holds every entry
                // above, so any phase failure rolls all of them back
                // through the existing move_result error path.
                if !seg_items.is_empty() {
                    let t_seg = std::time::Instant::now();
                    let n_seg = seg_items.len();
                    let sync_live = !defer_live_sync;
                    crate::partition::fan_out_now(
                        crate::partition::PARTITION_WIDTH * 2,
                        seg_items,
                        |(idx, date, part_root, start, row_count)| {
                            self.apply_segment_merge_item(
                                &handle,
                                txid,
                                date,
                                &part_root,
                                start,
                                row_count,
                                sync_live,
                                defer_live_sync,
                                idx == 0,
                            )
                        },
                    )?;
                    if timing {
                        crate::log_line!(
                            "[commit-timing] tx {txid} segment merges {:?} ({} partitions)",
                            t_seg.elapsed(),
                            n_seg
                        );
                    }
                }
                if !new_items.is_empty() {
                    let schema = handle.schema();
                    let prep_items = new_items.clone();
                    crate::partition::fan_out_now(
                        crate::partition::PARTITION_WIDTH * 2,
                        prep_items,
                        |(idx, date, part_root, _row_count)| {
                            handle.drop_partition_writer(date)?;
                            partition::prepare_new_partition_publish(&part_root, txid, schema)?;
                            let _ = idx;
                            Ok(())
                        },
                    )?;
                    crate::partition::fan_out_now(
                        crate::partition::PARTITION_WIDTH * 2,
                        new_items,
                        |(idx, date, part_root, row_count)| {
                            let rows =
                                partition::flip_new_partition(&part_root, txid, schema, row_count)?;
                            if rows as u64 != row_count {
                                return Err(Error::CorruptColumnFile(format!(
                                    "TxCommit NewPartition tx {txid} partition {date}: \
                                     live rows {rows} != committed {row_count}"
                                )));
                            }
                            if idx == 0 {
                                tx_fault_checkpoint(TX_FAULT_MID_PUBLISH)?;
                            }
                            Ok(())
                        },
                    )?;
                }
                tx_fault_checkpoint(TX_FAULT_AFTER_PUBLISH_MOVES)?;
                if timing {
                    crate::log_line!(
                        "[commit-timing] tx {txid} byte-moves {:?} ({} touched)",
                        t_moves.elapsed(),
                        touched.len()
                    );
                }
                // Cleanup: staging retained until publish completes
                // (above), deleted now; registry entry dropped. With a
                // deferred live sync (standalone) staging FILES stay on
                // disk as the redo source until the caller's post-publish
                // fsync finishes; only the registry entry goes.
                if !defer_live_sync {
                    for part in partitions {
                        self.delete_staging_files_for(&handle, txid, part.date);
                    }
                }
                reg.txs.remove(&txid);
                Ok(())
            })();
            r
        };
        if let Err(e) = move_result {
            // Roll back every touched partition to its allocated
            // start (still under a fresh commit hold; the registry
            // lock is released, segments/staging retained so a WAL
            // or journal redo can re-apply this commit exactly).
            // If rollback itself fails the physical state is
            // uncertain: ban writes until restart.
            if !touched.is_empty() {
                if let Err(rb) = self.tx_rollback_touched(&handle, txid, &touched, defer_live_sync)
                {
                    self.ban_writes(format!(
                        "rollback of tx {txid} after commit failure ({e}) failed: {rb}"
                    ));
                }
            }
            return Err(e);
        }
        drop(_tier_guards);
        // Release the auto-seal holds taken at chunk land for this
        // tx's in-place partitions (the tail is published now, so
        // sealing it — including by the deferred-seal drain below —
        // is safe). Abort/discard paths release in
        // `tx_discard_registered`; failure returns above keep the
        // hold because the tx stays open.
        if !is_mem {
            for part in partitions
                .iter()
                .filter(|p| p.placement == TxPlacement::InPlace)
            {
                handle.set_auto_seal_hold(part.date, false);
            }
        }
        // Disk COPY lands through TxChunk/TxCommit records and its
        // commit path uses segment merges / new-partition publish —
        // never `append_columns_data*` — so `n_tup_ins` was never
        // advanced. (In-memory COPY already goes through
        // `append_columns_data` above, which counts it.) Count the
        // committed rows once on the first successful disk apply
        // (already-resolved / already-merged redo paths return
        // above). Shared by standalone, manual and Raft modes.
        if !is_mem {
            let copied_rows: usize = partitions.iter().map(|p| p.row_count as usize).sum();
            if copied_rows > 0 {
                handle.table_stats().record_inserts(copied_rows);
            }
        }
        self.tx_record_outcome(txid, TxOutcome::Committed);
        self.tx_rebuild_blocked();
        self.tx_drain_pending()?;
        Ok(targets)
    }

    /// Standalone (journal-mode) commit: the caller fsynced the
    /// journal COMMIT record first, then publishes the returned
    /// targets under one publish hold. Live-file fsyncs are
    /// DEFERRED ([`Self::apply_tx_commit_inner`] with
    /// `defer_live_sync`): the caller publishes, releases the
    /// commit lock, fsyncs live files via
    /// [`Self::tx_finish_deferred_sync`], and only then deletes
    /// staging + journal — shrinking the INSERT pause to the
    /// copy+publish window while a crash mid-sync redoes from the
    /// retained segments + journal COMMIT.
    #[allow(dead_code)] // driven by the A3 standalone COPY frontend
    pub(crate) fn tx_commit_local(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[TxPartitionCommit],
    ) -> Result<Vec<PublishTarget>> {
        self.apply_tx_commit_inner(txid, table, schema_version, partitions, true, 0)
    }

    /// Deferred-sync completion for standalone commits: fsync every
    /// live partition file of the committed partitions, THEN delete
    /// the retained staging files. On any failure the caller bans
    /// writes and keeps the journal (recovery redoes the merge).
    #[allow(dead_code)] // driven by the A3 standalone COPY frontend
    pub(crate) fn tx_finish_deferred_sync(
        &self,
        handle: &TableHandle,
        txid: u64,
        partitions: &[TxPartitionCommit],
    ) -> Result<()> {
        // N2: fsyncing live files + deleting staging/segments resolves
        // the live partition root; guard the dates against a MOVE.
        let _tier_guards = if handle.is_in_memory() {
            Vec::new()
        } else {
            self.tier_write_guards(partitions.iter().map(|p| p.date))?
        };
        if !handle.is_in_memory() {
            // #382 round 10: partitions are independent; their live
            // syncs run side by side (staging deletion below still
            // waits for every sync, as before).
            let schema = handle.schema();
            // #382 remainder (b): standalone merges defer the
            // ts_sorted persist to this wave (see
            // `rewrite_merged_ts_sorted`); segments are retained
            // until staging deletion below, after this sync.
            let mut items: Vec<(std::path::PathBuf, Option<(u64, u64)>)> = Vec::new();
            for part in partitions {
                if let Some(part_root) = self.tx_partition_root(handle.name(), part.date)? {
                    let seg = (part.placement == TxPlacement::Segment)
                        .then_some((part.start_row, part.row_count));
                    items.push((part_root, seg));
                }
            }
            crate::partition::fan_out_now(
                crate::partition::PARTITION_WIDTH * 2,
                items,
                |(part_root, seg)| {
                    partition::sync_live_partition(&part_root, schema)?;
                    if let Some((start_row, row_count)) = seg {
                        crate::partition::rewrite_merged_ts_sorted(
                            &part_root, schema, txid, start_row, row_count,
                        )?;
                    }
                    Ok(())
                },
            )?;
        }
        for part in partitions {
            self.delete_staging_files_for(handle, txid, part.date);
        }
        Ok(())
    }

    /// Roll every touched partition back to its allocated start, in
    /// reverse touch order, under the commit hold. Segments and
    /// staging generation files are RETAINED (the redo source);
    /// only live bytes are cut/renamed back. Any failure aborts the
    /// rollback (the caller bans writes).
    fn tx_rollback_touched(
        &self,
        handle: &TableHandle,
        txid: u64,
        touched: &[TxTouchedPart],
        defer_live_sync: bool,
    ) -> Result<()> {
        let _tier_guards = if handle.is_in_memory() {
            Vec::new()
        } else {
            self.tier_write_guards(touched.iter().map(|t| t.date))?
        };
        let _commit = handle.commit_guard();
        for t in touched.iter().rev() {
            if handle.is_in_memory() {
                handle.truncate_partition_date(t.date, t.start_row)?;
                continue;
            }
            match t.placement {
                TxPlacement::Segment => {
                    let part_root =
                        self.tx_partition_root(handle.name(), t.date)?
                            .ok_or_else(|| {
                                Error::Repl("tx rollback on a disk table without a root".into())
                            })?;
                    // Renamed-back zero-copy columns first, then cut
                    // any copy-merged bytes to the allocated start.
                    // (Segments stay: rename-back only moves columns
                    // whose segment name is currently free.)
                    partition::rollback_segment_rename(
                        &part_root,
                        handle.schema(),
                        txid,
                        t.row_count,
                    )?;
                    // Thread the rolling-back txid down (#287 round
                    // 3, evidence source split round 4): at
                    // start_row == 0 a missing live column is
                    // legitimized only by THIS txid's complete
                    // segments plus allocation evidence for THIS
                    // partition — the `.seg-<txid>--start` meta on the
                    // standalone (deferred-sync) path, or the commit
                    // record's recorded start on the replicated path
                    // (no meta is written or read there), never by
                    // stale/mixed segments of any other txid.
                    if defer_live_sync {
                        handle.truncate_partition_date_for_txid(t.date, t.start_row, Some(txid))?;
                    } else {
                        let committed_start = t.commit_start_row.ok_or_else(|| {
                            Error::CorruptLog(format!(
                                "TxCommit Segment tx {txid} partition {}: \
                                     replicated rollback without a commit-record start",
                                t.date
                            ))
                        })?;
                        handle.truncate_partition_date_for_commit_record(
                            t.date,
                            t.start_row,
                            txid,
                            committed_start,
                        )?;
                    }
                }
                TxPlacement::InPlace => {
                    // No-op on disk: landed in-place bytes sit
                    // beyond the visible watermark (invisible) and
                    // are the ONLY copy of the chunk rows — cutting
                    // them would make the commit un-redoable. Abort
                    // (`tx_discard_registered`) and commit redo both
                    // reconcile the tail positionally (§5.2), which
                    // is the pre-existing discipline for this
                    // placement. (Mem InPlace is handled above:
                    // staged columns stay retained in the registry,
                    // so cutting the live vectors is redo-safe.
                    // The standalone frontend never emits disk
                    // InPlace — Segment only.)
                }
                TxPlacement::NewPartition => {
                    let part_root =
                        self.tx_partition_root(handle.name(), t.date)?
                            .ok_or_else(|| {
                                Error::Repl("tx rollback on a disk table without a root".into())
                            })?;
                    handle.drop_partition_writer(t.date)?;
                    partition::rollback_new_partition_publish(
                        &part_root,
                        txid,
                        t.prev_current.as_deref(),
                    )?;
                }
            }
        }
        Ok(())
    }
}
