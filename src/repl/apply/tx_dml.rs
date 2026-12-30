use super::*;

impl crate::Engine {
    /// Apply a `Batch` record's entries in order, coalescing runs of
    /// consecutive `Append` entries that target the same partition
    /// at contiguous `start_row`s (each entry's `start_row` equal to
    /// the previous entry's start + row count) into ONE
    /// [`Self::apply_append`] call over concatenated columns.
    ///
    /// Raft's bridge coalesces up to 64 concurrent statements into a
    /// single `Batch` entry; under small-insert load every entry of
    /// that batch is typically a 10-row append to the same
    /// partition, and applying them one by one repeated the schema
    /// validation, physical-row-count lookup, overlap verification
    /// preamble and `append_columns_data` (file append + flush) per
    /// statement — roughly eightfold work on the SM apply path.
    /// One merged append is positionally equivalent: contiguous
    /// starts mean the merged rows claim exactly the union of the
    /// per-entry ranges, the overlap prefix (if any) is the union
    /// prefix verified by the same routine, and the publish target
    /// is the final physical end (monotonic publish makes the
    /// intermediate targets no-ops). Symbols are interned entry by
    /// entry before the merged append, so dictionary numbering is the
    /// same as without grouping.
    ///
    /// Anything that is not a provably-contiguous same-shape run
    /// falls back to the per-entry path unchanged: non-Append
    /// entries, different table/date, gaps or overlaps between
    /// entries, empty entries, mismatched column counts or column
    /// variants, and partitions with a sealed (permuted) body —
    /// where per-entry overlap verification has body/tail split
    /// semantics a merged prefix does not trivially reproduce.
    /// Unknown tables / sealed-index errors also fall back, so the
    /// per-entry path produces its usual `LogGap`/error.
    pub(super) fn apply_batch_entries_locked(
        &self,
        entries: &[RecordKind],
        record_term: u64,
        record_seq: u64,
        publishes: &mut Vec<PublishTarget>,
    ) -> Result<()> {
        // Validate every layout-fenced entry BEFORE any entry applies:
        // a mismatch on a later entry must not leave an earlier entry's
        // effects behind (leader rollback depends on zero side effects).
        self.prevalidate_batch_layouts(entries, record_seq)?;
        let mut i = 0;
        while i < entries.len() {
            if let RecordKind::Append {
                table,
                date,
                start_row,
                columns,
            } = &entries[i]
            {
                let first_rows = row_count_of(columns) as u64;
                // Grouping is only attempted for an unsealed
                // partition of a known table (see doc comment).
                let groupable_partition = match self.lookup_table(table) {
                    Ok(handle) => {
                        matches!(self.sealed_parted_index(&handle, *date), Ok(None))
                    }
                    Err(_) => false,
                };
                if groupable_partition && first_rows > 0 && !columns.is_empty() {
                    let mut end = i + 1;
                    let mut total_rows = first_rows;
                    while end < entries.len() {
                        let contiguous = match &entries[end] {
                            RecordKind::Append {
                                table: t2,
                                date: d2,
                                start_row: s2,
                                columns: c2,
                            } => {
                                t2 == table
                                    && *d2 == *date
                                    && *s2 == start_row + total_rows
                                    && !c2.is_empty()
                                    && row_count_of(c2) > 0
                                    && append_columns_same_shape(columns, c2)
                            }
                            _ => false,
                        };
                        if !contiguous {
                            break;
                        }
                        if let RecordKind::Append { columns: c2, .. } = &entries[end] {
                            total_rows += row_count_of(c2) as u64;
                        }
                        end += 1;
                    }
                    if end > i + 1 {
                        let run: Vec<&[ColumnData]> = (i..end)
                            .map(|k| match &entries[k] {
                                RecordKind::Append { columns, .. } => columns.as_slice(),
                                _ => unreachable!("run entries are all Append"),
                            })
                            .collect();
                        if let Some(merged) = concat_append_columns(&run) {
                            // Dictionary numbers are handed out in
                            // first-seen order and must match what
                            // entry-by-entry apply would produce, or
                            // replicas drift apart. The merged append
                            // would visit column by column across
                            // entries, so assign them here first.
                            let run_schema: Vec<crate::types::ColumnDef> = self
                                .lookup_table(table)
                                .map(|h| h.schema().to_vec())
                                .unwrap_or_default();
                            for columns in &run {
                                self.intern_record_symbols(columns, &run_schema)?;
                            }
                            publishes.extend(
                                self.apply_append(table, *date, *start_row, &merged, record_seq)?
                                    .into_iter()
                                    .collect::<Vec<PublishTarget>>(),
                            );
                            i = end;
                            continue;
                        }
                    }
                }
            }
            publishes.extend(self.apply_kind_locked(&entries[i], record_term, record_seq)?);
            i += 1;
        }
        Ok(())
    }

    /// Rebuild an open chunked DELETE's in-memory staging from this
    /// node's own WAL when replay starts at its `DeleteCommitMarker`
    /// (the persisted `applied_seq` can run ahead of the synced/seal
    /// floors that bound replay, skipping the `DeleteBegin`/`DeleteChunk`
    /// records below the marker). Scans backwards for the matching
    /// Begin, feeds every Chunk for the txid into a local staging copy,
    /// verifies it against the marker's metadata/bitmap lengths, and
    /// only then installs it. Missing or contradictory history returns
    /// `Ok(false)` so the caller keeps its loud `LogGap`.
    fn reconstruct_delete_staging_from_wal(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[super::super::record::DeletePartitionMeta],
        record_seq: u64,
    ) -> Result<bool> {
        use crate::sql::tx::{DeleteStaging, DeleteStagingPart};
        let Some(state) = self.replication() else {
            return Ok(false);
        };
        let Some(wal) = state.wal() else {
            return Ok(false);
        };
        let first = wal.first_seq();
        if record_seq <= first {
            return Ok(false);
        }
        let entries_of = |kind: &RecordKind| -> Vec<RecordKind> {
            match kind {
                RecordKind::Batch { entries } => entries.clone(),
                other => vec![other.clone()],
            }
        };
        // Newest Begin below the marker must be the one that created it.
        let mut begin_seq = None;
        let mut begin_table = String::new();
        let mut begin_schema = 0u64;
        let mut begin_metas: Vec<super::super::record::DeletePartitionMeta> = Vec::new();
        let mut seq = record_seq - 1;
        while let Some(record) = wal.read_at(seq)? {
            let mut found_begin = false;
            for entry in entries_of(&record.kind) {
                match entry {
                    RecordKind::DeleteBegin {
                        txid: t,
                        table: tb,
                        schema_version: sv,
                        partitions: metas,
                        ..
                    } if t == txid => {
                        begin_table = tb;
                        begin_schema = sv;
                        begin_metas = metas;
                        begin_seq = Some(seq);
                        found_begin = true;
                    }
                    RecordKind::DeleteAbort { txid: t }
                    | RecordKind::DeleteCommitMarker { txid: t, .. }
                        if t == txid =>
                    {
                        return Ok(false);
                    }
                    _ => {}
                }
            }
            if found_begin {
                break;
            }
            if seq == first {
                break;
            }
            seq -= 1;
        }
        let Some(begin_seq) = begin_seq else {
            return Ok(false);
        };
        if begin_table != table || begin_schema != schema_version {
            return Ok(false);
        }
        let mut parts = std::collections::BTreeMap::new();
        for p in &begin_metas {
            parts.insert(
                p.date,
                DeleteStagingPart {
                    layout: p.layout,
                    snapshot_end: p.snapshot_end,
                    deleted_count: p.deleted_count,
                    bitmap_len: p.bitmap_len,
                    received: Vec::with_capacity(p.bitmap_len.min(1 << 20) as usize),
                },
            );
        }
        let mut cursor = begin_seq;
        while cursor < record_seq {
            let Some(record) = wal.read_at(cursor)? else {
                return Ok(false);
            };
            for entry in entries_of(&record.kind) {
                match entry {
                    RecordKind::DeleteBegin { txid: t, .. } if t == txid => {}
                    RecordKind::DeleteChunk {
                        txid: t,
                        date,
                        offset,
                        bytes,
                    } if t == txid => {
                        let Some(part) = parts.get_mut(&date) else {
                            return Ok(false);
                        };
                        let off = offset as usize;
                        let Some(end) = off.checked_add(bytes.len()) else {
                            return Ok(false);
                        };
                        if end > part.bitmap_len as usize {
                            return Ok(false);
                        }
                        if off == part.received.len() {
                            part.received.extend_from_slice(&bytes);
                        } else if end <= part.received.len() && part.received[off..end] == bytes[..]
                        {
                            // Exact re-delivery: already staged.
                        } else {
                            return Ok(false);
                        }
                    }
                    RecordKind::DeleteAbort { txid: t }
                    | RecordKind::DeleteCommitMarker { txid: t, .. }
                        if t == txid =>
                    {
                        return Ok(false);
                    }
                    _ => {}
                }
            }
            cursor += 1;
        }
        if parts.len() != partitions.len() {
            return Ok(false);
        }
        for p in partitions {
            let Some(part) = parts.get(&p.date) else {
                return Ok(false);
            };
            if part.layout != p.layout
                || part.snapshot_end != p.snapshot_end
                || part.deleted_count != p.deleted_count
                || part.bitmap_len != p.bitmap_len
                || part.received.len() as u64 != p.bitmap_len
            {
                return Ok(false);
            }
        }
        let staging = DeleteStaging {
            table: table.to_string(),
            schema_version,
            first_seq: begin_seq,
            partitions: parts,
        };
        self.install_reconstructed_delete_staging(txid, staging);
        Ok(true)
    }

    /// Prevalidate every layout-fenced entry of a `Batch` before any
    /// entry applies. Mirrors the layout fence of
    /// `apply_delete_commit` / `apply_update_commit`: positions
    /// computed under a different partition layout are refused. Running
    /// the check up front guarantees a mismatch leaves ZERO side
    /// effects from earlier batch entries (for example an already
    /// applied Append or a staged deletion), so the leader rollback can
    /// truncate the record and report a retryable `SchemaChanged`
    /// instead of poisoning the node.
    ///
    /// Missing tables, schema-version mismatches and in-memory handles
    /// are skipped: the per-entry apply paths already treat those as
    /// idempotent no-ops, and mem tables have no partition layouts.
    /// `DeleteCommitMarker` is only checked while its staging exists
    /// (duplicate markers are no-ops).
    fn prevalidate_batch_layouts(&self, entries: &[RecordKind], record_seq: u64) -> Result<()> {
        use crate::partition::current_layout_desc;
        let Some(root) = self.root() else {
            return Ok(());
        };
        let check_layout = |table: &str,
                            schema_version: u64,
                            date: Date,
                            expected: &crate::partition::LayoutDesc,
                            kind: &str|
         -> Result<()> {
            let Ok(handle) = self.lookup_table(table) else {
                return Ok(());
            };
            if handle.is_in_memory() || handle.schema_version() != schema_version {
                return Ok(());
            }
            let date_root = match handle.tier_registry() {
                Some(tiers) => tiers.date_root(date),
                None => crate::tiering::date_root_on_disk(root, date),
            }?;
            let part_root = date_root.join(table);
            let live = current_layout_desc(&part_root)?;
            if live != *expected {
                let reason = format!(
                    "{kind} layout mismatch on table {table:?} date {date}: \
                     expected {expected:?}, found {live:?}; refusing to apply positions from a \
                     different layout (snapshot resync required)"
                );
                return Err(self.layout_mismatch(record_seq, &reason));
            }
            Ok(())
        };
        for entry in entries {
            match entry {
                RecordKind::UpdateCommit {
                    txid,
                    table,
                    schema_version,
                    partitions,
                    ..
                } => {
                    for part in partitions {
                        // #474: same already-materialized exemption
                        // as `apply_update_commit` (a successor
                        // publish baked the patches while the
                        // persisted floors reverted below them).
                        let superseded = (|| {
                            let handle = self.lookup_table(table).ok()?;
                            if handle.is_in_memory() || handle.schema_version() != *schema_version {
                                return Some(true);
                            }
                            let date_root = match handle.tier_registry() {
                                Some(tiers) => tiers.date_root(part.date),
                                None => crate::tiering::date_root_on_disk(root, part.date),
                            }
                            .ok()?;
                            let part_root = date_root.join(table);
                            let live = current_layout_desc(&part_root).ok()?;
                            if live == part.layout {
                                return Some(true);
                            }
                            Some(update_commit_superseded_by_publish(
                                self, &handle, table, *txid, part, &live, &part_root, record_seq,
                            ))
                        })()
                        .unwrap_or(false);
                        if superseded {
                            continue;
                        }
                        check_layout(
                            table,
                            *schema_version,
                            part.date,
                            &part.layout,
                            "UpdateCommit",
                        )?;
                    }
                }
                RecordKind::DeleteCommit {
                    table,
                    schema_version,
                    partitions,
                    ..
                } => {
                    for part in partitions {
                        check_layout(
                            table,
                            *schema_version,
                            part.date,
                            &part.layout,
                            "DeleteCommit",
                        )?;
                    }
                }
                RecordKind::DeleteCommitMarker {
                    txid,
                    table,
                    schema_version,
                    partitions,
                    ..
                } => {
                    let Some(staging) = self.peek_delete_staging(*txid) else {
                        continue;
                    };
                    if staging.table != *table || staging.schema_version != *schema_version {
                        continue;
                    }
                    for part in partitions {
                        check_layout(
                            table,
                            *schema_version,
                            part.date,
                            &part.layout,
                            "DeleteCommit",
                        )?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Apply one chunked `DeleteCommitMarker`: assemble each
    /// partition's bitmap from the staging fed by `DeleteBegin` /
    /// `DeleteChunk` records, then run the exact legacy
    /// `DeleteCommit` publish for it. Staging is kept installed (and
    /// the blocked watermark pinned at the Begin seq) until
    /// `apply_log_record_inner_impl` finalizes it AFTER the marker's
    /// checkpoint has persisted the synced/seal floors — releasing it
    /// earlier let a concurrent checkpoint persist `applied_seq` past
    /// the marker while those floors still stopped below it, so a
    /// restart replayed the marker with no Begin staging. A marker for
    /// an already-resolved txid is a duplicate-delivery no-op (staging
    /// was dropped by the first apply).
    pub(super) fn apply_delete_commit_marker(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[super::super::record::DeletePartitionMeta],
        record_seq: u64,
    ) -> Result<()> {
        // A chunked DELETE whose staging was never rebuilt (the replay
        // started at its marker because the persisted floors split the
        // transaction) is reconstructed from its own WAL records below,
        // so an already-persisted bad watermark still boots and applies
        // the delete instead of wedging on "without a staged Begin".
        if self.peek_delete_staging(txid).is_none() && !self.delete_is_resolved(txid) {
            let _ = self.reconstruct_delete_staging_from_wal(
                txid,
                table,
                schema_version,
                partitions,
                record_seq,
            )?;
        }
        let Some(staging) = self.peek_delete_staging(txid) else {
            if self.delete_is_resolved(txid) {
                // Duplicate marker: advance the subscription watermark
                // past this seq like a fully-duplicate DeleteCommit.
                if let Ok(handle) = self.lookup_table(table) {
                    handle.publish_deleted_batch_at(&[], record_seq);
                }
                return Ok(());
            }
            return Err(Error::LogGap(format!(
                "DeleteCommitMarker seq {record_seq} for tx {txid} on {table:?} \
                 without a staged DeleteBegin (snapshot resync required)"
            )));
        };
        if staging.table != table || staging.schema_version != schema_version {
            return Err(Error::CorruptLog(format!(
                "DeleteCommitMarker for tx {txid} disagrees with staged begin \
                 ({} v{}, marker {table:?} v{schema_version})",
                staging.table, staging.schema_version
            )));
        }
        let mut assembled: Vec<DeletePartitionCommit> = Vec::with_capacity(partitions.len());
        for meta in partitions {
            let part = staging.partitions.get(&meta.date).ok_or_else(|| {
                Error::CorruptLog(format!(
                    "DeleteCommitMarker tx {txid} names unstaged partition {}",
                    meta.date
                ))
            })?;
            if part.layout != meta.layout
                || part.snapshot_end != meta.snapshot_end
                || part.deleted_count != meta.deleted_count
                || part.bitmap_len != meta.bitmap_len
            {
                return Err(Error::CorruptLog(format!(
                    "DeleteCommitMarker tx {txid} partition {} metadata disagrees \
                     with staged begin",
                    meta.date
                )));
            }
            if part.received.len() as u64 != meta.bitmap_len {
                return Err(Error::LogGap(format!(
                    "DeleteCommitMarker tx {txid} partition {} staged {} of {} \
                     bitmap bytes (missing DeleteChunk records)",
                    meta.date,
                    part.received.len(),
                    meta.bitmap_len
                )));
            }
            assembled.push(DeletePartitionCommit {
                date: meta.date,
                layout: meta.layout,
                snapshot_end: meta.snapshot_end,
                deleted_count: meta.deleted_count,
                bitmap: part.received.clone(),
            });
        }
        self.apply_delete_commit(txid, table, schema_version, &assembled, record_seq)?;
        // Staging/blocked-anchor release is deferred until after the
        // marker checkpoint in apply_log_record_inner_impl.
        Ok(())
    }

    /// Apply one `DeleteCommit` (DELETE design §8.3). The WAL record is
    /// the durable marker: bitmaps and pointers are written here, on the
    /// leader and every follower through this one path, and replay is
    /// idempotent. A layout-descriptor mismatch is a fence (reported as
    /// `CorruptLog`, which makes a streaming follower re-bootstrap from
    /// a snapshot) — a bitmap is NEVER applied against a different
    /// layout, because its bits are node-local physical positions
    /// (§1.7/§8.4.5).
    pub(super) fn apply_delete_commit(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[DeletePartitionCommit],
        record_seq: u64,
    ) -> Result<()> {
        use crate::partition::{
            current_layout_desc, live_generation_name, DeletedBitmap, DeletedPointer, DeletedState,
        };

        // A re-applied commit whose table name was reset later is
        // skipped whole at the apply entry point (durable epoch map). A
        // genuine layout mismatch here still fences for a snapshot.

        // Test-only crash point: the record is already WAL-durable, the
        // in-memory publish has not happened. A restart replays it and
        // the DELETE completes (all-or-nothing, §2.5/§18).
        crate::sql::exec::delete_fault_checkpoint(crate::sql::exec::DELETE_FAULT_AFTER_LOG)?;

        // Missing table (dropped meanwhile): poison-skip no-op, exactly
        // the TX-outcome rule the COPY substrate uses (§8.3). A stale
        // schema version likewise discards the whole commit (ALTER race,
        // §12) rather than applying bits computed against another shape.
        let handle = match self.lookup_table(table) {
            Ok(h) => h,
            Err(_) => return Ok(()),
        };
        if handle.schema_version() != schema_version {
            return Ok(());
        }
        if handle.is_in_memory() {
            // Mem tables have no bitmap files: apply the leader's bitmaps
            // by filtering the current column vectors under one write
            // hold (design §16). Rows appended after each `snapshot_end`
            // are the tail and survive, exactly as on the leader. The
            // WAL applied_seq plus the table's last-delete-txid make
            // replay/re-apply idempotent.
            let mem = handle.mem_table_arc().ok_or_else(|| {
                Error::CorruptLog("DeleteCommit on a mem handle without a mem table".into())
            })?;
            let mut changes: Vec<(crate::types::Date, usize, Vec<u8>)> =
                Vec::with_capacity(partitions.len());
            for part in partitions {
                if part.deleted_count > part.snapshot_end {
                    return Err(Error::CorruptLog(format!(
                        "DeleteCommit on {table:?} date {} has deleted_count {} > snapshot_end {}",
                        part.date, part.deleted_count, part.snapshot_end
                    )));
                }
                let physical = handle.row_count_for_date(part.date)?;
                if part.snapshot_end as usize > physical {
                    return Err(Error::CorruptLog(format!(
                        "DeleteCommit on {table:?} date {} snapshot_end {} > physical rows {}",
                        part.date, part.snapshot_end, physical
                    )));
                }
                changes.push((part.date, part.snapshot_end as usize, part.bitmap.clone()));
            }
            if changes.is_empty() {
                handle.publish_deleted_batch_at(&[], record_seq);
                return Ok(());
            }
            let active = Arc::clone(&handle);
            let verify = move || {
                if active.is_retired()
                    || !self
                        .lookup_table(table)
                        .is_ok_and(|h| Arc::ptr_eq(&h, &active))
                {
                    return Err(Error::CorruptLog(format!(
                        "DeleteCommit on {table:?}: table changed before apply"
                    )));
                }
                Ok(())
            };
            mem.publish_delete(handle.schema(), None, txid, &changes, verify)?;
            // Advance the subscription watermark/hub at this commit's seq
            // (mem publish has no WAL publish step of its own).
            handle.publish_deleted_batch_at(&[], record_seq);
            return Ok(());
        }
        let root = self.root().ok_or_else(|| {
            Error::CorruptLog("DeleteCommit on an engine without a data directory".into())
        })?;
        // N2: apply writes bitmap/pointer files directly into each
        // touched partition. Hold tier write guards (ascending date)
        // from before root resolution through the pointer flips so a
        // concurrent MOVE cannot switch the tier under this apply.
        let _tier_guards = self.tier_write_guards(partitions.iter().map(|p| p.date))?;

        // Validate EVERY partition before writing ANY file. The bitmap
        // bits are node-local physical positions, so a mismatch on one
        // partition must never leave a prefix of this commit on disk or
        // published (§2.3/§8.4.5). A mismatch fences this replica (the
        // reason is persisted) and applies nothing.
        type ApplyPlan = (
            crate::types::Date,
            std::path::PathBuf,
            DeletedPointer,
            Vec<u8>,
            Option<DeletedPointer>,
        );
        let mut plans: Vec<ApplyPlan> = Vec::with_capacity(partitions.len());
        for part in partitions {
            // H2: resolve the live tier location (partition may live
            // in warm/cold) instead of hardcoding the hot root.
            let date_root = match handle.tier_registry() {
                Some(tiers) => tiers.date_root(part.date),
                None => crate::tiering::date_root_on_disk(root, part.date),
            }?;
            let part_root = date_root.join(handle.name());
            let live_layout = current_layout_desc(&part_root)?;
            if live_layout != part.layout {
                let reason = format!(
                    "DeleteCommit layout mismatch on table {table:?} date {}: \
                     expected {:?}, found {:?}; refusing to apply positions from a \
                     different layout (snapshot resync required)",
                    part.date, part.layout, live_layout
                );
                return Err(self.layout_mismatch(record_seq, &reason));
            }
            if part.deleted_count > part.snapshot_end {
                return Err(Error::CorruptLog(format!(
                    "DeleteCommit on {table:?} date {} has deleted_count {} > snapshot_end {}",
                    part.date, part.deleted_count, part.snapshot_end
                )));
            }
            let physical = handle.row_count_for_date(part.date)? as u64;
            if part.snapshot_end > physical {
                return Err(Error::CorruptLog(format!(
                    "DeleteCommit on {table:?} date {} snapshot_end {} > physical rows {}",
                    part.date, part.snapshot_end, physical
                )));
            }

            // Duplicate/replay of this exact commit is a no-op — do not
            // rewrite the pointer (it may name a later tx on a node whose
            // log overlaps; seq order still makes the last apply win).
            // #509: except when the payload rename was lost while the
            // pointer rename survived (staging name likewise gone —
            // replicated staging is not dir-synced): then fall through
            // and re-publish, rebuilding the bitmap from the record
            // bytes. Boot recovery deferred this pointer to exactly
            // this replay; skipping here would leave it dangling.
            let previous = DeletedPointer::read_from(&part_root)?;
            // #613 follow-up, corrected by #676: a pointer written
            // by a LATER log record supersedes this commit. Boot
            // replay of the (synced, applied] window re-applies this
            // older commit over state that already carries the newer
            // tombstone — flipping the pointer back would resurrect
            // the intervening rows (`review_delete_manual` shape).
            // Delete bitmaps are cumulative, so the newer pointer
            // already includes this commit's bits: land as a no-op.
            // Ordering is by LOG POSITION (the producing record's
            // seq, stored in the pointer), never by txid: `new_tx_id`
            // is seeded per process, so a later commit routinely
            // carries a smaller txid than its predecessor, and the
            // old txid comparison silently dropped acked deletes
            // (#676). Strictly greater only: at equal seq the
            // duplicate check below decides (payload present =
            // skip, payload lost = rebuild, #509).
            if record_seq > 0 && previous.as_ref().is_some_and(|p| p.seq > record_seq) {
                continue;
            }
            if previous.as_ref().is_some_and(|p| {
                p.txid == txid
                    && p.layout == part.layout
                    && (p.bitmap_len == 0 || p.bitmap_path(&part_root).is_file())
            }) {
                continue;
            }

            let gen = live_generation_name(&part_root);
            let (mut pointer, bitmap_bytes) = if part.bitmap.is_empty() {
                (
                    DeletedPointer::for_whole_partition(txid, gen, part.layout, part.snapshot_end),
                    Vec::new(),
                )
            } else {
                let bm = DeletedBitmap::from_bytes(part.bitmap.clone(), part.snapshot_end as usize)
                    .map_err(|e| {
                        Error::CorruptLog(format!(
                            "DeleteCommit bitmap on {table:?} date {}: {e}",
                            part.date
                        ))
                    })?;
                (
                    DeletedPointer::from_bitmap(txid, gen, part.layout, &bm),
                    part.bitmap.clone(),
                )
            };
            // #676: stamp the producing record's log position so a
            // later replay can tell this pointer from an older one.
            pointer.seq = record_seq;
            plans.push((part.date, part_root, pointer, bitmap_bytes, previous));
        }

        // All checks passed: write bitmaps/pointers, then publish once.
        // Flush first (all dates): buffered appends still in userspace
        // are invisible to the path fsyncs below. Dates are
        // independent — fan the flushes out (#382 remainder (a)).
        crate::partition::fan_out_now(
            crate::partition::PARTITION_WIDTH * 2,
            plans.iter().collect::<Vec<_>>(),
            |plan| handle.flush_disk_date(plan.0),
        )?;
        // #382 round 11: TWO-PHASE publication. Phase A (parallel):
        // prepare every partition — F7 column sync (leader watermark
        // may skip it; followers/replay sync), the read-only #388
        // verify, and bitmap staging — flipping NOTHING. Only when
        // every partition prepared Ok does phase B run: per
        // partition, under its writer guard, certify (the #388
        // verify + sidecar write, immediately before the flip) and
        // rename+flip. A failure in any phase-A partition therefore
        // flips no pointer at all (review-stall5-382 blocker: the
        // single-phase fan-out flipped the other partitions before
        // poisoning). Phase-B failures are rename/write_atomic IO
        // errors after staging succeeded; the retained WAL record
        // replays idempotently over them.
        crate::partition::fan_out_now(
            crate::partition::PARTITION_WIDTH * 2,
            plans.iter().collect::<Vec<_>>(),
            |plan| {
                let (_date, part_root, pointer, bitmap_bytes, _previous) = plan;
                crate::partition::prepare_live_partition_presynced(
                    part_root,
                    handle.schema(),
                    &pointer.gen_name,
                    &pointer.layout,
                    pointer.snapshot_end,
                )
                .map_err(|e| {
                    crate::error::with_ctx(
                        e,
                        format!("prepare_live_partition({})", part_root.display()),
                    )
                })?;
                // #435 round 2: stage the bitmap (`.tmp` + fsync)
                // outside the guard (see `gc_inert_overlay_artifacts`).
                // #507: replicated variant (no directory fsync): the
                // bytes ride the WAL record, so replay re-stages them
                // after a crash. #509: phase-B publish deliberately
                // does not sync the directory either; boot recovery
                // renames the surviving staging file or defers the
                // live pointer to replay (which rebuilds the bitmap
                // from the record), and retention stays clamped
                // until a whole-tree sync persists the rename.
                // #382 remainder (a): pre-stage the pointer temp
                // here too, so phase B pays only rename + dir sync.
                if !bitmap_bytes.is_empty() {
                    crate::partition::stage_deleted_bitmap_replicated(
                        part_root,
                        txid,
                        bitmap_bytes,
                    )?;
                }
                pointer.stage_temp(part_root)?;
                Ok(())
            },
        )?;
        // Phase B: certify + flip each partition (its own writer
        // guard; tier write guards already held — tier -> ...
        // -> writer_guard order). Flips run side by side again: the
        // two-phase worth is only that none of them starts before
        // every phase-A prepare succeeded.
        type Published = (
            (crate::types::Date, std::sync::Arc<DeletedState>),
            Option<(std::path::PathBuf, u64)>,
        );
        let published: Vec<Published> = crate::partition::fan_out_now(
            crate::partition::PARTITION_WIDTH * 2,
            plans.iter().collect::<Vec<_>>(),
            |plan| {
                let (date, part_root, pointer, bitmap_bytes, previous) = plan;
                let _writer_entry = crate::partition::writer_guard_entry(part_root);
                let _writer_guard = _writer_entry.mutex.lock();
                crate::partition::certify_live_partition(part_root, handle.schema())?;
                if !bitmap_bytes.is_empty() {
                    crate::partition::publish_staged_deleted_bitmap(part_root, txid, bitmap_bytes)?;
                }
                pointer.flip_staged(part_root)?;
                let target = (
                    *date,
                    std::sync::Arc::new(DeletedState::from_validated(
                        pointer,
                        bitmap_bytes.clone(),
                    )),
                );
                let superseded = previous
                    .as_ref()
                    .filter(|prev| prev.txid != txid && prev.bitmap_len > 0)
                    .map(|prev| (part_root.clone(), prev.txid));
                Ok((target, superseded))
            },
        )?;
        let mut targets: Vec<(crate::types::Date, std::sync::Arc<DeletedState>)> =
            Vec::with_capacity(published.len());
        let mut superseded: Vec<(std::path::PathBuf, u64)> = Vec::new();
        for (target, old) in published {
            targets.push(target);
            superseded.extend(old);
        }
        crate::sql::exec::delete_fault_checkpoint(
            crate::sql::exec::DELETE_FAULT_BEFORE_APPLY_PUBLISH,
        )?;
        if !targets.is_empty() {
            handle.publish_deleted_batch_at(&targets, record_seq);
            for (part_root, prev_txid) in superseded {
                // #676: never unlink a payload the live pointer
                // still names (guarded re-read under the writer guard).
                crate::partition::remove_deleted_bitmap_if_unreferenced(&part_root, prev_txid);
            }
        } else if !partitions.is_empty() {
            // Fully-duplicate delete: nothing to publish, but the
            // subscription watermark must still advance past this seq.
            handle.publish_deleted_batch_at(&[], record_seq);
        }
        Ok(())
    }

    /// Apply one `UpdateCommit` (UPDATE design §7). The WAL record is
    /// the durable marker: successor patch files and `.updated`
    /// pointers are written here, on leader and followers through this
    /// one path, and replay is idempotent. EVERY partition is validated
    /// (layout fence, snapshot bound, schema shape) before ANY file is
    /// written, so a mismatch applies nothing. Symbol values intern
    /// into this node's dictionary.
    pub(super) fn apply_update_commit(
        &self,
        txid: u64,
        table: &str,
        schema_version: u64,
        partitions: &[UpdatePartitionCommit],
        record_seq: u64,
    ) -> Result<()> {
        use crate::partition::{
            current_layout_desc, encode_updated_patches, live_generation_name,
            updated_patch_file_name, UpdatedColumnPatch, UpdatedPointer, UpdatedState,
        };

        crate::sql::exec::update_fault_checkpoint(crate::sql::exec::UPDATE_FAULT_AFTER_LOG)?;

        let handle = match self.lookup_table(table) {
            Ok(h) => h,
            Err(_) => return Ok(()),
        };
        if handle.schema_version() != schema_version {
            return Ok(());
        }
        let schema = handle.schema().to_vec();
        if handle.is_in_memory() {
            let mem = handle.mem_table_arc().ok_or_else(|| {
                Error::CorruptLog("UpdateCommit on a mem handle without a mem table".into())
            })?;
            let mut changes: crate::sql::catalog::MemUpdateChanges =
                Vec::with_capacity(partitions.len());
            for part in partitions {
                let physical = handle.row_count_for_date(part.date)?;
                if part.snapshot_end as usize > physical {
                    return Err(Error::CorruptLog(format!(
                        "UpdateCommit on {table:?} date {} snapshot_end {} > physical rows {}",
                        part.date, part.snapshot_end, physical
                    )));
                }
                let mut patches = Vec::with_capacity(part.patches.len());
                for patch in &part.patches {
                    let Some(col_idx) = schema.iter().position(|d| d.name == patch.column) else {
                        return Err(Error::CorruptLog(format!(
                            "UpdateCommit on {table:?}: unknown column {:?}",
                            patch.column
                        )));
                    };
                    patches.push((col_idx, patch.positions.clone(), patch.values.clone()));
                }
                changes.push((part.date, part.snapshot_end as usize, patches));
            }
            if changes.is_empty() {
                handle.publish_updated_batch_at(&[], record_seq);
                return Ok(());
            }
            let active = Arc::clone(&handle);
            let verify = move || {
                if active.is_retired()
                    || !self
                        .lookup_table(table)
                        .is_ok_and(|h| Arc::ptr_eq(&h, &active))
                {
                    return Err(Error::CorruptLog(format!(
                        "UpdateCommit on {table:?}: table changed before apply"
                    )));
                }
                Ok(())
            };
            let symbols = self.mem_symbols();
            mem.publish_update(&schema, None, txid, symbols.as_deref(), &changes, verify)?;
            handle.publish_updated_batch_at(&[], record_seq);
            return Ok(());
        }
        let root = self.root().ok_or_else(|| {
            Error::CorruptLog("UpdateCommit on an engine without a data directory".into())
        })?;
        // N2: apply writes patch/pointer files directly into each
        // touched partition; hold tier write guards through the flips
        // so MOVE cannot switch tiers under this apply.
        let _tier_guards = self.tier_write_guards(partitions.iter().map(|p| p.date))?;

        type UpdateApplyPlan = (
            crate::types::Date,
            std::path::PathBuf,
            UpdatedPointer,
            Vec<UpdatedColumnPatch>,
            Option<UpdatedPointer>,
        );
        let mut plans: Vec<UpdateApplyPlan> = Vec::with_capacity(partitions.len());
        for part in partitions {
            // H2: resolve the live tier location (partition may live
            // in warm/cold) instead of hardcoding the hot root.
            let date_root = match handle.tier_registry() {
                Some(tiers) => tiers.date_root(part.date),
                None => crate::tiering::date_root_on_disk(root, part.date),
            }?;
            let part_root = date_root.join(handle.name());
            let live_layout = current_layout_desc(&part_root).map_err(|e| {
                crate::error::with_ctx(e, format!("current_layout_desc({})", part_root.display()))
            })?;
            if live_layout != part.layout {
                // #474: a power-loss cut can keep a successor
                // generation that already baked this update while
                // the persisted floors revert below it. Accept the
                // replay only when a later WAL publish explains
                // the successor AND every patched value is proven
                // present in the live body; anything else fences.
                if update_commit_superseded_by_publish(
                    self,
                    &handle,
                    table,
                    txid,
                    part,
                    &live_layout,
                    &part_root,
                    record_seq,
                ) {
                    continue;
                }
                let reason = format!(
                    "UpdateCommit layout mismatch on table {table:?} date {}: \
                     expected {:?}, found {:?}; refusing to apply positions from a \
                     different layout (snapshot resync required)",
                    part.date, part.layout, live_layout
                );
                return Err(self.layout_mismatch(record_seq, &reason));
            }
            let physical = handle.row_count_for_date(part.date).map_err(|e| {
                crate::error::with_ctx(e, format!("row_count_for_date({table:?},{})", part.date))
            })? as u64;
            if part.snapshot_end > physical {
                return Err(Error::CorruptLog(format!(
                    "UpdateCommit on {table:?} date {} snapshot_end {} > physical rows {}",
                    part.date, part.snapshot_end, physical
                )));
            }
            let previous = UpdatedPointer::read_from(&part_root).map_err(|e| {
                crate::error::with_ctx(e, format!("read .updated in {}", part_root.display()))
            })?;
            // #613 follow-up (DeleteCommit twin), corrected by
            // #676: a pointer written by a LATER log record
            // supersedes this commit — successor patches are merged
            // over the predecessor overlay, so the newer pointer
            // already carries this commit's values. Boot window
            // re-apply must not flip old values back over them.
            // Ordering is by log position (`pointer.seq`), never
            // by txid (see `apply_delete_commit`).
            if record_seq > 0 && previous.as_ref().is_some_and(|p| p.seq > record_seq) {
                continue;
            }
            // #509: duplicate-skip only when the patch payload is
            // actually present; a lost patch rename (pointer kept,
            // staging gone) falls through to re-publish from the
            // record bytes — see the DeleteCommit twin above.
            if previous.as_ref().is_some_and(|p| {
                p.txid == txid && p.layout == part.layout && p.patch_path(&part_root).is_file()
            }) {
                continue;
            }
            let gen = live_generation_name(&part_root);
            let mut patches: Vec<UpdatedColumnPatch> = Vec::with_capacity(part.patches.len());
            for patch in &part.patches {
                let Some(def) = schema.iter().find(|d| d.name == patch.column) else {
                    return Err(Error::CorruptLog(format!(
                        "UpdateCommit on {table:?}: unknown column {:?}",
                        patch.column
                    )));
                };
                if patch.values.len() != patch.positions.len() {
                    return Err(Error::CorruptLog(format!(
                        "UpdateCommit on {table:?} column {:?}: {} values vs {} positions",
                        patch.column,
                        patch.values.len(),
                        patch.positions.len()
                    )));
                }
                // Text-var patches carry strings directly (issue
                // #226): interning them would pollute the dictionary
                // and `patch_cells_from_values` ignores ids there.
                let symbol_ids = match &patch.values {
                    ColumnData::SymbolStr(strings)
                        if def.is_text_var_column()
                            && matches!(self.backend(), Backend::Disk { .. }) =>
                    {
                        let _ = strings;
                        None
                    }
                    ColumnData::SymbolStr(strings) => {
                        let mut ids = Vec::with_capacity(strings.len());
                        for s in strings {
                            match s {
                                Some(text) => ids.push(match self.backend() {
                                    Backend::Disk { db } => db.intern_symbol(text)?,
                                    Backend::Mem { symbols } => symbols.intern(text)?,
                                }),
                                None => ids.push(SYMBOL_NULL),
                            }
                        }
                        Some(ids)
                    }
                    _ => None,
                };
                let (width, cells) = crate::partition::patch_cells_from_values(
                    def,
                    &patch.values,
                    symbol_ids.as_deref(),
                )
                .map_err(|e| {
                    Error::CorruptLog(format!("UpdateCommit on {table:?} date {}: {e}", part.date))
                })?;
                patches.push(UpdatedColumnPatch::new(
                    patch.column.clone(),
                    width,
                    patch.positions.clone(),
                    cells,
                ));
            }
            // Pointer is derived from the encoded image (length/CRC).
            let bytes = encode_updated_patches(&patches);
            let mut pointer = UpdatedPointer::from_patches(
                txid,
                gen,
                part.layout,
                part.snapshot_end,
                &patches,
                &bytes,
            );
            // #676: stamp the producing record's log position.
            pointer.seq = record_seq;
            plans.push((part.date, part_root, pointer, patches, previous));
        }

        // F7 ordering (see apply_delete_commit): flush writers
        // (buffered appends live in userspace until flushed) before
        // the live columns are synced. Dates are independent —
        // fan the flushes out (#382 remainder (a)).
        crate::partition::fan_out_now(
            crate::partition::PARTITION_WIDTH * 2,
            plans.iter().collect::<Vec<_>>(),
            |plan| {
                let date = plan.0;
                handle.flush_disk_date(date).map_err(|e| {
                    crate::error::with_ctx(e, format!("flush_disk_date({table:?},{date})"))
                })
            },
        )?;
        // #382 round 11: TWO-PHASE publication (see
        // apply_delete_commit). Phase A (parallel): prepare every
        // partition (column fsync unless watermark-covered, #388
        // verify, patch staging), flipping nothing. Phase B (only
        // after every prepare succeeded): certify + rename + flip
        // per partition under its writer guard.
        crate::partition::fan_out_now(
            crate::partition::PARTITION_WIDTH * 2,
            plans.iter().collect::<Vec<_>>(),
            |plan| {
                let (_date, part_root, pointer, patches, _previous) = plan;
                crate::partition::prepare_live_partition_presynced(
                    part_root,
                    handle.schema(),
                    &pointer.gen_name,
                    &pointer.layout,
                    pointer.snapshot_end,
                )
                .map_err(|e| {
                    crate::error::with_ctx(
                        e,
                        format!("prepare_live_partition({})", part_root.display()),
                    )
                })?;
                // #435 round 2: stage outside the guard (see
                // apply_delete_commit).
                // #382 remainder (a): pre-stage the pointer temp
                // here too, so phase B pays only rename + dir sync.
                let bytes = encode_updated_patches(patches);
                crate::partition::stage_updated_patch_file_replicated(part_root, txid, &bytes)
                    .map_err(|e| {
                        crate::error::with_ctx(
                            e,
                            format!(
                                "write_updated_patch_file({})",
                                part_root.join(updated_patch_file_name(txid)).display()
                            ),
                        )
                    })?;
                pointer.stage_temp(part_root).map_err(|e| {
                    crate::error::with_ctx(e, format!("write .updated in {}", part_root.display()))
                })?;
                Ok(())
            },
        )?;
        // Phase B (parallel flips; see apply_delete_commit).
        type Published = (
            (crate::types::Date, Arc<UpdatedState>),
            Option<(std::path::PathBuf, u64)>,
        );
        let published: Vec<Published> = crate::partition::fan_out_now(
            crate::partition::PARTITION_WIDTH * 2,
            plans.iter().collect::<Vec<_>>(),
            |plan| {
                let (date, part_root, pointer, patches, previous) = plan;
                let _writer_entry = crate::partition::writer_guard_entry(part_root);
                let _writer_guard = _writer_entry.mutex.lock();
                crate::partition::certify_live_partition(part_root, handle.schema())?;
                let bytes = encode_updated_patches(patches);
                crate::partition::publish_staged_updated_patch_file(part_root, txid, &bytes)
                    .map_err(|e| {
                        crate::error::with_ctx(
                            e,
                            format!(
                                "write_updated_patch_file({})",
                                part_root.join(updated_patch_file_name(txid)).display()
                            ),
                        )
                    })?;
                pointer.flip_staged(part_root).map_err(|e| {
                    crate::error::with_ctx(e, format!("write .updated in {}", part_root.display()))
                })?;
                let target = (
                    *date,
                    Arc::new(UpdatedState::from_validated(pointer, patches.clone())),
                );
                let superseded = previous
                    .as_ref()
                    .filter(|prev| prev.txid != txid)
                    .map(|prev| (part_root.clone(), prev.txid));
                Ok((target, superseded))
            },
        )?;
        let mut targets: Vec<(crate::types::Date, Arc<UpdatedState>)> =
            Vec::with_capacity(published.len());
        let mut superseded: Vec<(std::path::PathBuf, u64)> = Vec::new();
        for (target, old) in published {
            targets.push(target);
            superseded.extend(old);
        }
        crate::sql::exec::update_fault_checkpoint(
            crate::sql::exec::UPDATE_FAULT_BEFORE_APPLY_PUBLISH,
        )?;
        if !targets.is_empty() {
            handle.publish_updated_batch_at(&targets, record_seq);
            for (part_root, prev_txid) in superseded {
                // #676: never unlink a payload the live pointer
                // still names.
                crate::partition::remove_updated_patch_if_unreferenced(&part_root, prev_txid);
            }
        } else if !partitions.is_empty() {
            handle.publish_updated_batch_at(&[], record_seq);
        }
        Ok(())
    }

    /// Apply one atomic explicit-transaction disk DML commit (kind
    /// 38): inserts, tombstone successors, and update patch
    /// successors for every table in the transaction are validated
    /// first (layout fence, schema shape, physical bounds), then
    /// written, then each table's effects publish together under one
    /// publish-gate hold. Replay is idempotent: duplicate pointers
    /// for the same txid skip, and inserts overlap-skip through
    /// `apply_append`. Missing tables and stale schema versions are
    /// poison-skipped exactly like the other commit kinds.
    pub(crate) fn apply_tx_dml_commit(&self, commit: &TxDmlCommit, record_seq: u64) -> Result<()> {
        use crate::partition::{
            current_layout_desc, encode_updated_patches, live_generation_name, DeletedBitmap,
            DeletedPointer, DeletedState, UpdatedColumnPatch, UpdatedPointer, UpdatedState,
        };

        let root = self.root().ok_or_else(|| {
            Error::CorruptLog("TxDmlCommit on an engine without a data directory".into())
        })?;
        // N2 (#339): Phase 2 writes bitmap/patch/pointer files (and
        // appends) directly into the resolved partitions. Hold tier
        // write guards from before resolution through the flips so a
        // concurrent MOVE cannot switch the tier under this apply —
        // mirroring apply_delete_commit / apply_update_commit. The
        // guards also fail closed (TierUnavailable) before anything
        // is written when the holding tier root is missing.
        let _tier_guards = self.tier_write_guards(commit.tables.iter().flat_map(|t| {
            t.deletes
                .iter()
                .map(|p| p.date)
                .chain(t.updates.iter().map(|p| p.date))
                .chain(t.inserts.iter().map(|p| p.date))
        }))?;

        struct DelPlan {
            date: Date,
            part_root: std::path::PathBuf,
            pointer: DeletedPointer,
            bitmap_bytes: Vec<u8>,
            previous: Option<DeletedPointer>,
        }
        struct UpdPlan {
            date: Date,
            part_root: std::path::PathBuf,
            pointer: UpdatedPointer,
            patches: Vec<UpdatedColumnPatch>,
            previous: Option<UpdatedPointer>,
        }
        struct InsPlan {
            date: Date,
            start_row: u64,
            columns: Vec<ColumnData>,
        }
        struct TablePlan {
            name: String,
            handle: Arc<TableHandle>,
            deletes: Vec<DelPlan>,
            updates: Vec<UpdPlan>,
            inserts: Vec<InsPlan>,
        }

        // Phase 1: resolve and validate EVERY table and partition
        // before writing any file, so a fence/shape error leaves the
        // whole record unpublished and unapplied.
        let mut plans: Vec<TablePlan> = Vec::with_capacity(commit.tables.len());
        for t in &commit.tables {
            let handle = match self.lookup_table(&t.table) {
                Ok(h) => h,
                Err(_) => continue,
            };
            if handle.schema_version() != t.schema_version {
                continue;
            }
            if handle.is_in_memory() {
                return Err(Error::CorruptLog(format!(
                    "TxDmlCommit on in-memory table {:?}",
                    t.table
                )));
            }
            let schema = handle.schema().to_vec();

            let mut deletes: Vec<DelPlan> = Vec::with_capacity(t.deletes.len());
            let mut seen_del_dates = std::collections::HashSet::new();
            for part in &t.deletes {
                if !seen_del_dates.insert(part.date) {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit on {:?}: duplicate delete partition {}",
                        t.table, part.date
                    )));
                }
                // Tier-aware resolution (#339): a partition moved to
                // warm/cold does not exist under the hot root.
                let date_root = match handle.tier_registry() {
                    Some(tiers) => tiers.date_root(part.date),
                    None => crate::tiering::date_root_on_disk(root, part.date),
                }?;
                let part_root = date_root.join(handle.name());
                let live_layout = current_layout_desc(&part_root)?;
                if live_layout != part.layout {
                    let reason = format!(
                        "TxDmlCommit layout mismatch on table {:?} date {}: \
                         expected {:?}, found {:?}; refusing to apply positions from a \
                         different layout (snapshot resync required)",
                        t.table, part.date, part.layout, live_layout
                    );
                    return Err(self.layout_mismatch(record_seq, &reason));
                }
                if part.deleted_count > part.snapshot_end {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit on {:?} date {} has deleted_count {} > snapshot_end {}",
                        t.table, part.date, part.deleted_count, part.snapshot_end
                    )));
                }
                let physical = handle.physical_row_count_for_date(part.date)? as u64;
                if part.snapshot_end > physical {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit on {:?} date {} snapshot_end {} > physical rows {}",
                        t.table, part.date, part.snapshot_end, physical
                    )));
                }
                let previous = DeletedPointer::read_from(&part_root)?;
                // #676: a pointer from a later log record wins
                // (boot-window replay must not flip back over it);
                // order by log position, never by txid.
                if record_seq > 0 && previous.as_ref().is_some_and(|p| p.seq > record_seq) {
                    continue;
                }
                // #509: duplicate-skip only with the payload present;
                // a pointer whose bitmap rename was lost falls through
                // to re-publish from the TxCommit record bytes (see
                // the DeleteCommit twin in `apply_delete_commit`).
                if previous.as_ref().is_some_and(|p| {
                    p.txid == commit.txid
                        && p.layout == part.layout
                        && (p.bitmap_len == 0 || p.bitmap_path(&part_root).is_file())
                }) {
                    continue;
                }
                let gen_name = live_generation_name(&part_root);
                let (mut pointer, bitmap_bytes) = if part.bitmap.is_empty() {
                    (
                        DeletedPointer::for_whole_partition(
                            commit.txid,
                            gen_name,
                            part.layout,
                            part.snapshot_end,
                        ),
                        Vec::new(),
                    )
                } else {
                    let bm =
                        DeletedBitmap::from_bytes(part.bitmap.clone(), part.snapshot_end as usize)
                            .map_err(|e| {
                                Error::CorruptLog(format!(
                                    "TxDmlCommit bitmap on {:?} date {}: {e}",
                                    t.table, part.date
                                ))
                            })?;
                    (
                        DeletedPointer::from_bitmap(commit.txid, gen_name, part.layout, &bm),
                        part.bitmap.clone(),
                    )
                };
                // #676: stamp the producing record's log position.
                pointer.seq = record_seq;
                deletes.push(DelPlan {
                    date: part.date,
                    part_root,
                    pointer,
                    bitmap_bytes,
                    previous,
                });
            }

            let mut updates: Vec<UpdPlan> = Vec::with_capacity(t.updates.len());
            let mut seen_upd_dates = std::collections::HashSet::new();
            for part in &t.updates {
                if !seen_upd_dates.insert(part.date) {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit on {:?}: duplicate update partition {}",
                        t.table, part.date
                    )));
                }
                let date_root = match handle.tier_registry() {
                    Some(tiers) => tiers.date_root(part.date),
                    None => crate::tiering::date_root_on_disk(root, part.date),
                }?;
                let part_root = date_root.join(handle.name());
                let live_layout = current_layout_desc(&part_root)?;
                if live_layout != part.layout {
                    let reason = format!(
                        "TxDmlCommit layout mismatch on table {:?} date {}: \
                         expected {:?}, found {:?}; refusing to apply positions from a \
                         different layout (snapshot resync required)",
                        t.table, part.date, part.layout, live_layout
                    );
                    return Err(self.layout_mismatch(record_seq, &reason));
                }
                let physical = handle.physical_row_count_for_date(part.date)? as u64;
                if part.snapshot_end > physical {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit on {:?} date {} snapshot_end {} > physical rows {}",
                        t.table, part.date, part.snapshot_end, physical
                    )));
                }
                let previous = UpdatedPointer::read_from(&part_root)?;
                // #676: later-log-record pointer wins (see the
                // delete twin above).
                if record_seq > 0 && previous.as_ref().is_some_and(|p| p.seq > record_seq) {
                    continue;
                }
                // #509: duplicate-skip only with the patch present;
                // see the delete twin above.
                if previous.as_ref().is_some_and(|p| {
                    p.txid == commit.txid
                        && p.layout == part.layout
                        && p.patch_path(&part_root).is_file()
                }) {
                    continue;
                }
                let gen_name = live_generation_name(&part_root);
                let mut patches: Vec<UpdatedColumnPatch> = Vec::with_capacity(part.patches.len());
                for patch in &part.patches {
                    let Some(def) = schema.iter().find(|d| d.name == patch.column) else {
                        return Err(Error::CorruptLog(format!(
                            "TxDmlCommit on {:?}: unknown column {:?}",
                            t.table, patch.column
                        )));
                    };
                    if patch.values.len() != patch.positions.len() {
                        return Err(Error::CorruptLog(format!(
                            "TxDmlCommit on {:?} column {:?}: {} values vs {} positions",
                            t.table,
                            patch.column,
                            patch.values.len(),
                            patch.positions.len()
                        )));
                    }
                    // Text-var patches: see the UpdateCommit arm.
                    let symbol_ids = match &patch.values {
                        ColumnData::SymbolStr(strings)
                            if def.is_text_var_column()
                                && matches!(self.backend(), Backend::Disk { .. }) =>
                        {
                            let _ = strings;
                            None
                        }
                        ColumnData::SymbolStr(strings) => {
                            let mut ids = Vec::with_capacity(strings.len());
                            for s in strings {
                                match s {
                                    Some(text) => ids.push(match self.backend() {
                                        Backend::Disk { db } => db.intern_symbol(text)?,
                                        Backend::Mem { symbols } => symbols.intern(text)?,
                                    }),
                                    None => ids.push(SYMBOL_NULL),
                                }
                            }
                            Some(ids)
                        }
                        _ => None,
                    };
                    let (width, cells) = crate::partition::patch_cells_from_values(
                        def,
                        &patch.values,
                        symbol_ids.as_deref(),
                    )
                    .map_err(|e| {
                        Error::CorruptLog(format!(
                            "TxDmlCommit on {:?} date {}: {e}",
                            t.table, part.date
                        ))
                    })?;
                    patches.push(UpdatedColumnPatch::new(
                        patch.column.clone(),
                        width,
                        patch.positions.clone(),
                        cells,
                    ));
                }
                let bytes = encode_updated_patches(&patches);
                let mut pointer = UpdatedPointer::from_patches(
                    commit.txid,
                    gen_name,
                    part.layout,
                    part.snapshot_end,
                    &patches,
                    &bytes,
                );
                // #676: stamp the producing record's log position.
                pointer.seq = record_seq;
                updates.push(UpdPlan {
                    date: part.date,
                    part_root,
                    pointer,
                    patches,
                    previous,
                });
            }

            let mut inserts: Vec<InsPlan> = Vec::with_capacity(t.inserts.len());
            let mut seen_ins_dates = std::collections::HashSet::new();
            for ins in &t.inserts {
                if !seen_ins_dates.insert(ins.date) {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit on {:?}: duplicate insert partition {}",
                        t.table, ins.date
                    )));
                }
                if ins.columns.len() != schema.len() {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit insert on {:?} has {} columns, schema has {}",
                        t.table,
                        ins.columns.len(),
                        schema.len()
                    )));
                }
                let rows = ins.columns.first().map_or(0, ColumnData::len);
                if rows == 0 {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit insert on {:?} date {} has zero rows",
                        t.table, ins.date
                    )));
                }
                if ins.columns.iter().any(|c| ColumnData::len(c) != rows) {
                    return Err(Error::CorruptLog(format!(
                        "TxDmlCommit insert on {:?} date {} has ragged columns",
                        t.table, ins.date
                    )));
                }
                for (def, col) in schema.iter().zip(ins.columns.iter()) {
                    if col.column_type() != def.ty {
                        return Err(Error::CorruptLog(format!(
                            "TxDmlCommit insert on {:?} column {:?} type {:?} != schema {:?}",
                            t.table,
                            def.name,
                            col.column_type(),
                            def.ty
                        )));
                    }
                    if matches!(col, ColumnData::Symbol(_)) {
                        return Err(Error::CorruptLog(format!(
                            "TxDmlCommit insert on {:?} carries raw symbol indexes",
                            t.table
                        )));
                    }
                }
                let current = handle.physical_row_count_for_date(ins.date)? as u64;
                if ins.start_row > current {
                    return Err(Error::LogGap(format!(
                        "TxDmlCommit insert on {:?} partition {} start_row={} ahead of current rows={}",
                        t.table, ins.date, ins.start_row, current
                    )));
                }
                // Closed-partition fence (#358), Phase 1: an insert that
                // would LAND new rows in a closed/compressed partition
                // is refused here, before any file is written, so the
                // whole record stays unapplied and a leader can roll its
                // WAL record back instead of poisoning (see
                // `rollback_failed_leader_record`). Fully-overlapping
                // inserts are exempt: their rows are already on disk
                // (idempotent replay of a landed record whose partition
                // was closed by a later record).
                if ins.start_row + rows as u64 > current
                    && (handle.is_closed(ins.date) || handle.partition_is_compressed(ins.date))
                {
                    return Err(Error::PartitionClosed(ins.date));
                }
                inserts.push(InsPlan {
                    date: ins.date,
                    start_row: ins.start_row,
                    columns: ins.columns.clone(),
                });
            }

            plans.push(TablePlan {
                name: t.table.clone(),
                handle,
                deletes,
                updates,
                inserts,
            });
        }

        // Phase 2: write files and publish each table's combined
        // effects under one publish-gate hold.
        for plan in plans {
            let mut visible: Vec<(Date, usize)> = Vec::new();
            for ins in plan.inserts {
                if let Some((_, date, rows)) = self.apply_append(
                    &plan.name,
                    ins.date,
                    ins.start_row,
                    &ins.columns,
                    record_seq,
                )? {
                    match visible.iter_mut().find(|(d, _)| *d == date) {
                        Some((_, existing)) => {
                            if rows > *existing {
                                *existing = rows;
                            }
                        }
                        None => visible.push((date, rows)),
                    }
                }
            }

            // #382 round 11: TWO-PHASE (see apply_delete_commit).
            // Phase A stages every bitmap in parallel, flipping
            // nothing; phase B flips only after all staged.
            crate::partition::fan_out(
                crate::partition::PARTITION_WIDTH,
                plan.deletes.iter().collect::<Vec<_>>(),
                |d: &DelPlan| {
                    if !d.bitmap_bytes.is_empty() {
                        // #507: replicated variant (bytes ride the TxCommit
                        // record; see `stage_deleted_bitmap_replicated`).
                        crate::partition::stage_deleted_bitmap_replicated(
                            &d.part_root,
                            commit.txid,
                            &d.bitmap_bytes,
                        )?;
                    }
                    Ok(())
                },
            )?;
            // Phase B (parallel flips; see apply_delete_commit).
            type PublishedDel = ((Date, Arc<DeletedState>), Option<(std::path::PathBuf, u64)>);
            let published_del: Vec<PublishedDel> = crate::partition::fan_out(
                crate::partition::PARTITION_WIDTH,
                plan.deletes.iter().collect::<Vec<_>>(),
                |d: &DelPlan| {
                    let _writer_entry = crate::partition::writer_guard_entry(&d.part_root);
                    let _writer_guard = _writer_entry.mutex.lock();
                    if !d.bitmap_bytes.is_empty() {
                        crate::partition::publish_staged_deleted_bitmap(
                            &d.part_root,
                            commit.txid,
                            &d.bitmap_bytes,
                        )?;
                    }
                    d.pointer.write_atomic(&d.part_root)?;
                    let target = (
                        d.date,
                        Arc::new(DeletedState::from_validated(
                            &d.pointer,
                            d.bitmap_bytes.clone(),
                        )),
                    );
                    let superseded = d
                        .previous
                        .as_ref()
                        .filter(|prev| prev.txid != commit.txid && prev.bitmap_len > 0)
                        .map(|prev| (d.part_root.clone(), prev.txid));
                    Ok((target, superseded))
                },
            )?;
            let mut deleted_targets: Vec<(Date, Arc<DeletedState>)> = Vec::new();
            let mut superseded_del: Vec<(std::path::PathBuf, u64)> = Vec::new();
            for (target, old) in published_del {
                deleted_targets.push(target);
                superseded_del.extend(old);
            }

            // F7 ordering (slow host): symbols interned while planning
            // this record sit in the dictionary BufWriter; the patch
            // files written below reference their codes, so the
            // dictionary must be flushed BEFORE any patch/pointer
            // byte lands — exactly the ordering `apply_update_commit`
            // gets from `flush_disk_date`. Without it a crash (or a
            // reopen while this engine is still alive) reads the
            // patch codes against a dictionary file that lacks the
            // new entry and yields NULLs (the slow-host
            // update_replication failure).
            if !plan.updates.is_empty() {
                self.flush_replayed_symbols()?;
            }
            // #382 round 11: TWO-PHASE (see apply_delete_commit):
            // stage every patch in parallel, then flip (phase B
            // flips may still run side by side).
            crate::partition::fan_out(
                crate::partition::PARTITION_WIDTH,
                plan.updates.iter().collect::<Vec<_>>(),
                |u: &UpdPlan| {
                    let bytes = encode_updated_patches(&u.patches);
                    crate::partition::stage_updated_patch_file_replicated(
                        &u.part_root,
                        commit.txid,
                        &bytes,
                    )?;
                    Ok(())
                },
            )?;
            type PublishedUpd = ((Date, Arc<UpdatedState>), Option<(std::path::PathBuf, u64)>);
            let published_upd: Vec<PublishedUpd> = crate::partition::fan_out(
                crate::partition::PARTITION_WIDTH,
                plan.updates.iter().collect::<Vec<_>>(),
                |u: &UpdPlan| {
                    let _writer_entry = crate::partition::writer_guard_entry(&u.part_root);
                    let _writer_guard = _writer_entry.mutex.lock();
                    let bytes = encode_updated_patches(&u.patches);
                    crate::partition::publish_staged_updated_patch_file(
                        &u.part_root,
                        commit.txid,
                        &bytes,
                    )?;
                    u.pointer.write_atomic(&u.part_root)?;
                    let target = (
                        u.date,
                        Arc::new(UpdatedState::from_validated(&u.pointer, u.patches.clone())),
                    );
                    let superseded = u
                        .previous
                        .as_ref()
                        .filter(|prev| prev.txid != commit.txid)
                        .map(|prev| (u.part_root.clone(), prev.txid));
                    Ok((target, superseded))
                },
            )?;
            let mut updated_targets: Vec<(Date, Arc<UpdatedState>)> = Vec::new();
            let mut superseded_upd: Vec<(std::path::PathBuf, u64)> = Vec::new();
            for (target, old) in published_upd {
                updated_targets.push(target);
                superseded_upd.extend(old);
            }

            plan.handle.publish_tx_dml_batch_at(
                &visible,
                &deleted_targets,
                &updated_targets,
                record_seq,
            );
            for (part_root, prev_txid) in superseded_del {
                // #676: never unlink a payload the live pointer
                // still names.
                crate::partition::remove_deleted_bitmap_if_unreferenced(&part_root, prev_txid);
            }
            for (part_root, prev_txid) in superseded_upd {
                crate::partition::remove_updated_patch_if_unreferenced(&part_root, prev_txid);
            }
        }
        Ok(())
    }

    pub(crate) fn apply_append(
        &self,
        table: &str,
        date: Date,
        start_row: u64,
        columns: &[ColumnData],
        record_seq: u64,
    ) -> Result<Option<PublishTarget>> {
        let handle = match self.lookup_table(table) {
            Ok(handle) => handle,
            Err(_) => match self.reconstruct_matview_staging_table(table, record_seq) {
                Some((handle, _)) => handle,
                None => {
                    // A replay that reaches an Append for a table which has
                    // since been dropped is a no-op: the DROP later in the
                    // same suffix removes it again. A node that never saw
                    // the CREATE, however, must fail loudly. Only a WAL can
                    // prove the lifecycle was seen; on a stream-less engine
                    // an unknown Append is always a genuine gap (the
                    // original Append behaviour). Schema-record helpers
                    // intentionally treat no-WAL as replay, so gate here.
                    let has_wal = self
                        .replication()
                        .as_ref()
                        .is_some_and(|s| s.wal().is_some());
                    if has_wal && table_lifecycle_known(self, table, 0, record_seq) {
                        return Ok(None);
                    }
                    return Err(Error::LogGap(format!(
                        "Append to unknown table {table:?} at {date} start_row={start_row}: \
                     no CREATE in this node's log"
                    )));
                }
            },
        };
        // #397 Step 1c piece-skip (§5.2 step 5): a piece at or below
        // this partition's certified manifest lsn is already reflected
        // in the generation the manifest names (the boot cut truncated
        // the files to the certified lengths) — skip it whole, BEFORE
        // the shape/overlap guards below consult it. This is what
        // closes the pre-ALTER Append hole (seed 3019): certify-before-
        // rewrite (schema_alter) leaves lsn covering the piece, so the
        // superseded-shape guards never see it. Live records always
        // carry seq > lsn; synthetic seq 0 never skips. The existing
        // guards stay on for every piece the manifest does not cover.
        if record_seq > 0 {
            if let Ok(Some(part_root)) = self.tx_partition_root(table, date) {
                if let Some((lsn, rows)) =
                    crate::manifest_recovery::cached_manifest_lsn(&part_root, handle.table_id())
                {
                    // Only skip when the certified rows are PHYSICALLY
                    // present: if a successor generation was torn below
                    // the certified count, fall through to the guards
                    // below, which refuse loudly instead of silently
                    // dropping acked rows (seed 3019's torn 03.10).
                    let piece_end =
                        start_row.saturating_add(columns.first().map_or(0, |c| c.len() as u64));
                    let physically_present = piece_end <= rows
                        && handle
                            .physical_row_count_for_date(date)
                            .map(|cur| (cur as u64) >= piece_end)
                            .unwrap_or(false);
                    if record_seq <= lsn && physically_present {
                        crate::log_line!(
                            "[bootcut] skipping Append piece for {table:?} at {date} \
                             (seq {record_seq} <= manifest lsn {lsn}, certified rows {rows})"
                        );
                        return Ok(Some((Arc::clone(&handle), date, rows as usize)));
                    }
                }
            }
        }
        // A record at or below the applied watermark is a re-apply. A
        // stale generation (name reset later) is already skipped whole
        // at the apply entry point via the durable epoch map. `replay`
        // here only relaxes the poison-skip row-count guard: a replay's
        // effects — including any later DELETE/seal that removed its
        // rows — are already reflected on disk, so there is nothing
        // left to land even when the partition is short. It is O(1)
        // (applied_seq comparison), never a log scan. On a live stream
        // the guard still protects acknowledged rows from being dropped.
        let replay = self
            .replication()
            .as_ref()
            .is_some_and(|s| record_seq <= s.applied_seq());
        // Validate column count/types against the schema. Poison-
        // skip (design §5.2): a shape mismatch against a handle at
        // schema v>1 means an ALTER_TABLE earlier in the log changed
        // the shape after this Append was written — discard the
        // statement whole (Ok(None), nothing written) instead of
        // fail-stopping the node. v1 mismatches stay CorruptLog:
        // with no ALTER to explain them they are real divergence.
        // Leader paths recheck the fresh handle schema before
        // reserving/logging (exec.rs `SchemaChanged`), so a live
        // leader INSERT never silently lands here.
        //
        // The skip is only replay-safe when the Append's rows are
        // ALREADY on disk (review fix 3): an ALTER publishes a
        // generation whose column files were all fsynced before the
        // CURRENT flip, so after a crash a partition holding
        // `>= start_row + n` physical rows provably contains this
        // Append's rows (converted). Fewer rows means the Append
        // never durably landed anywhere — skipping would drop
        // acknowledged rows silently, so fail loudly instead.
        // For a replay (`replay` above) the row-count guard no longer
        // applies: the state already includes this record and every
        // later DELETE/seal that removed its rows, so there is nothing
        // left to land even when the partition is short. The guard
        // still protects live streaming, where a short partition means
        // the rows never arrived and must not be skipped away.
        let poison_skip = handle.schema_version() > 1;
        let n = row_count_of(columns) as u64;
        if columns.len() != handle.schema().len() {
            if replay || poison_skip {
                let current = handle.physical_row_count_for_date(date)? as u64;
                if replay || current >= start_row + n {
                    crate::log_line!(
                        "[repl] discarding Append to {table:?} at {date} start_row={start_row}: \
                         {} columns vs schema v{} with {} columns (ALTER superseded it; \
                         {current} rows already on disk)",
                        columns.len(),
                        handle.schema_version(),
                        handle.schema().len()
                    );
                    return Ok(None);
                }
                return Err(Error::CorruptLog(format!(
                    "Append to {table:?} at {date} start_row={start_row} ({n} rows, old shape) \
                     is superseded by schema v{} but its rows are not on disk \
                     (partition holds {current} rows); refusing to drop rows silently",
                    handle.schema_version()
                )));
            }
            return Err(Error::CorruptLog(format!(
                "Append to {table:?} has {} columns, schema has {}",
                columns.len(),
                handle.schema().len()
            )));
        }
        for (def, col) in handle.schema().iter().zip(columns.iter()) {
            if col.column_type() != def.ty {
                if replay || poison_skip {
                    let current = handle.physical_row_count_for_date(date)? as u64;
                    if replay || current >= start_row + n {
                        crate::log_line!(
                            "[repl] discarding Append to {table:?} at {date} start_row={start_row}: \
                             column {:?} type {:?} != schema {:?} (ALTER superseded it; \
                             {current} rows already on disk)",
                            def.name,
                            col.column_type(),
                            def.ty
                        );
                        return Ok(None);
                    }
                    return Err(Error::CorruptLog(format!(
                        "Append to {table:?} at {date} start_row={start_row} ({n} rows, old shape) \
                         is superseded by schema v{} but its rows are not on disk \
                         (partition holds {current} rows); refusing to drop rows silently",
                        handle.schema_version()
                    )));
                }
                return Err(Error::CorruptLog(format!(
                    "Append to {table:?} column {:?} type {:?} != schema {:?}",
                    def.name,
                    col.column_type(),
                    def.ty
                )));
            }
            match col {
                ColumnData::SymbolStr(_)
                | ColumnData::Bool(_)
                | ColumnData::Short(_)
                | ColumnData::Int(_)
                | ColumnData::Long(_)
                | ColumnData::Real(_)
                | ColumnData::Float(_)
                | ColumnData::Numeric8(_)
                | ColumnData::Numeric16(_)
                | ColumnData::NumericVar(_)
                | ColumnData::Timestamp(_)
                | ColumnData::Uuid(_) => {}
                ColumnData::Symbol(_) => {
                    return Err(Error::CorruptLog(
                        "Append carries raw symbol indexes; refusing".into(),
                    ))
                }
            }
        }
        // Physical, not visible: earlier entries of this record may
        // already have landed rows in this partition that are not
        // published yet.
        let current = replay_physical_count(&handle, date).map_err(|e| {
            crate::error::with_ctx(e, format!("replay_physical_count({table:?},{date})"))
        })?;
        if start_row > current {
            return Err(Error::LogGap(format!(
                "Append to {table:?} partition {date} start_row={start_row} ahead of current rows={current}"
            )));
        }
        // Overlapping prefix: verify it against stored rows before
        // skipping/appending (see `verify_overlapping_prefix`). This
        // both rejects divergent records loudly and re-interns
        // symbols whose dictionary tail was lost in a crash window,
        // so replay heals the dictionary instead of leaving a
        // permanent NULL symbol. Legitimate idempotent replay —
        // including replay of a pre-seal Append after a seal has
        // physically reordered the partition — passes verification.
        let mut fully_overlapping = start_row + n <= current;
        let mut overlap: u64 = if fully_overlapping {
            n
        } else {
            current - start_row
        };
        if overlap > 0 {
            match self.verify_overlapping_prefix(
                &handle,
                table,
                date,
                start_row,
                current,
                overlap as usize,
                columns,
            ) {
                Ok(()) => self.flush_replayed_symbols()?,
                Err(e) => {
                    // Superseded-append discard (#53): this Append was
                    // written before an ALTER sequence whose final shape
                    // coincidentally matches the record's positional
                    // count/types (e.g. DROP a LONG column then ADD a
                    // LONG column with a default), so the shape checks
                    // passed but values differ by column identity. The
                    // handle is already post-ALTER (`poison_skip`) and
                    // the record is fully overlapping — its rows are on
                    // disk in final converted form — so discarding loses
                    // nothing, while failing would brick every restart.
                    // Partial overlaps still fail/heal below (their tail
                    // cannot be landed in the new shape), as do v1
                    // records (no ALTER explains a divergence there).
                    // This takes precedence over the F4 torn-tail heal
                    // only in the fully-overlapping post-ALTER case,
                    // where relanding the old-shape record under the new
                    // schema would corrupt column identity; F4 still
                    // governs v1 and partial-overlap torn tails.
                    if poison_skip && fully_overlapping && matches!(e, Error::CorruptLog(_)) {
                        crate::log_line!(
                            "[repl] discarding superseded Append to {table:?} at {date} \
                             start_row={start_row}: fully overlapping replay record \
                             diverged from on-disk rows after ALTER ({e}); \
                             {current} rows already on disk"
                        );
                        return Ok(None);
                    }
                    // F4 (durability audit): startup replay refusing
                    // to boot on a torn column tail. The record is
                    // power-loss durable in the WAL but its column
                    // append lost a page to the crash, so the stored
                    // overlap diverges. When — and only when — this
                    // is an uncheckpointed record replayed at
                    // startup (see `torn_tail_healable`), the WAL is
                    // the authority for the tail: cut the partition
                    // back to this record's start row and re-land
                    // the whole record below. Divergence anywhere
                    // else (live stream, checkpointed records,
                    // sealed body) stays a loud CorruptLog.
                    if !matches!(e, Error::CorruptLog(_))
                        || !self.torn_tail_healable(&handle, date, start_row, record_seq)
                    {
                        return Err(crate::error::with_ctx(
                            e,
                            format!("verify_overlapping_prefix({table:?},{date})"),
                        ));
                    }
                    // Boot/replay heal (#414): startup replay only
                    // (`torn_tail_healable`), previous incarnation
                    // drained — the one live-replay shape allowed
                    // to cut below the published watermark.
                    handle.truncate_partition_date_at_boot(date, start_row)?;
                    replay_verify_invalidate(&handle, date);
                    crate::log_line!(
                        "[repl] healed torn Append tail on {table:?} at {date} \
                         start_row={start_row} (record seq {record_seq}): truncated \
                         partition to the record start and re-landing from the WAL"
                    );
                    fully_overlapping = false;
                    overlap = 0;
                }
            }
        }
        if fully_overlapping {
            // Idempotent skip (verified): publish target is this
            // record's proven end (`start_row + n`), NOT the physical
            // count. Physical rows beyond the proven end can be
            // surplus from a torn-ahead column tail (entries this
            // node's log does not hold — raft_powerloss cuts 28/54/
            // 59): publishing `current` would make those unproven
            // rows visible and permanently divergent. Monotonic
            // publish makes a smaller target a no-op when already
            // visible, heals a watermark left behind by a crash
            // between append and publish (the re-applied record's
            // own end is exactly the landed end when there is no
            // surplus), and later records raise the watermark to
            // their own proven ends.
            // A keyed table's index still learns these keys
            // (idempotent re-insert; covers replay after a crash
            // that lost the in-memory index increment).
            if handle.is_keyed() {
                let rows = crate::sql::keyed::column_data_rows(
                    handle.schema(),
                    columns,
                    &self.symbol_snapshot(),
                )?;
                let keys: Vec<Vec<u8>> = rows
                    .iter()
                    .map(|r| crate::sql::keyed::encode_key(r, &handle.primary_key_indexes()))
                    .collect();
                handle.pk_index().insert_keys(&keys);
            }
            self.advance_heal_proof(table, date, record_seq, start_row + n);
            return Ok(Some((Arc::clone(&handle), date, (start_row + n) as usize)));
        }
        let skip = overlap as usize;
        let mem_symbols = self.mem_symbols();
        if skip == 0 {
            // Common case (fresh append at the physical tail): write
            // straight from the record's columns. The owned path
            // deep-cloned every column vector — `SymbolStr` strings
            // included — only for the writer to immediately replace
            // the symbol columns with interned indexes.
            if columns.is_empty() || n == 0 {
                return Ok(None);
            }
            handle
                .append_columns_data_borrowed(date, columns, mem_symbols.as_deref())
                .map_err(|e| {
                    crate::error::with_ctx(
                        e,
                        format!("append_columns_data_borrowed({table:?},{date})"),
                    )
                })?;
            self.record_append_dirty(columns);
            replay_verify_invalidate(&handle, date);
        } else {
            let to_append = slice_columns_tail(columns, skip);
            if to_append.is_empty() || row_count_of(&to_append) == 0 {
                return Ok(None);
            }
            self.record_append_dirty(&to_append);
            handle
                .append_columns_data(date, to_append, mem_symbols.as_deref())
                .map_err(|e| {
                    crate::error::with_ctx(e, format!("append_columns_data({table:?},{date})"))
                })?;
            replay_verify_invalidate(&handle, date);
        }
        // Physical rows now end at start_row + n (the overlap prefix
        // was already present; the tail appended the rest).
        // Maintain the keyed table's live-key index with the keys
        // this Append actually landed (tail rows only; the overlap
        // prefix was indexed when it first landed).
        if handle.is_keyed() {
            let rows = crate::sql::keyed::column_data_rows(
                handle.schema(),
                columns,
                &self.symbol_snapshot(),
            )?;
            let keys: Vec<Vec<u8>> = rows
                .iter()
                .skip(skip)
                .map(|r| crate::sql::keyed::encode_key(r, &handle.primary_key_indexes()))
                .collect();
            handle.pk_index().insert_keys(&keys);
        }
        self.advance_heal_proof(table, date, record_seq, start_row + n);
        Ok(Some((handle, date, (start_row + n) as usize)))
    }

    /// Log and apply one record as leader. Assumes the repl write lock is
    /// held by the caller (see `engine.log_and_apply`).
    ///
    /// # Leader atomicity guarantee (manual replication mode)
    ///
    /// A statement that returns an error is **not applied on any
    /// node** — not locally, not on replicas, and not by WAL replay
    /// after a restart — unless it returns
    /// [`Error::OutcomeUnknown`]. Three layers enforce this:
    ///
    /// 1. *Preflight* (all-`Append` statements): schema validation
    ///    identical to apply, plus opening every touched partition's
    ///    writers, run *before* the WAL append. Deterministic
    ///    failures (`EMFILE` opening a new partition, closed
    ///    partition, schema mismatch) therefore surface before
    ///    anything is logged or shipped; positional validity is
    ///    rechecked by apply itself before it writes (layer 3). The
    ///    preflight reuses each entry's `start_row` as the
    ///    pre-statement count instead of recounting (see
    ///    `preflight_appends`).
    /// 2. *Append failure*: if `wal.append` fails without indexing a
    ///    record, nothing happened. If the record was indexed but not
    ///    synced (fsync failure), it is truncated from the WAL tail;
    ///    local apply never ran and the streamer only ships records
    ///    at or below `applied_seq`, so it never reaches a replica.
    /// 3. *Apply failure*: all-`Append` statements are rolled back by
    ///    truncating every touched partition to its pre-statement row
    ///    count and truncating the WAL record; the original error is
    ///    returned and the statement may be retried. A single
    ///    `CreateTable` is rolled back by removing the new table.
    ///    Any other kind (Seal/Close/Drop/mixed batches) cannot be
    ///    rolled back safely: the node is apply-poisoned (further
    ///    leader writes refused until restart), the record is kept
    ///    in the WAL unshipped, and [`Error::OutcomeUnknown`] is
    ///    returned. If any rollback step itself fails, the same
    ///    poison + `OutcomeUnknown` outcome applies — after a restart
    ///    the retained record may then apply during replay, which is
    ///    exactly the "outcome unknown" contract: the client must
    ///    re-read and reconcile instead of assuming rejection.
    ///
    /// Raft mode never reaches this function for writes (proposals go
    /// through the Raft runtime, whose committed entries cannot be
    /// truncated); the guard below keeps the legacy
    /// append-then-apply behaviour if it ever did.
    pub(crate) fn log_and_apply_locked(&self, kind: RecordKind) -> Result<LogRecord> {
        // Atomic-statement record capture (keyed upsert / CTAS
        // publish): buffer instead of logging/applying; the flush
        // replays the buffer as one Batch frame. Pending SeqAlloc
        // marks stay pending and are prepended at flush time.
        if crate::sql::keyed::capture_active() {
            crate::sql::keyed::capture_push(kind);
            return Ok(LogRecord::new(0, 0, RecordKind::Noop));
        }
        let state = self
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let wal = state
            .wal()
            .ok_or_else(|| Error::Repl("WAL not open on this node".into()))?;
        if let Some(reason) = state.apply_poison() {
            return Err(Error::OutcomeUnknown(format!(
                "statement not attempted: leader apply state poisoned ({reason}); \
                 restart required"
            )));
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        // Serial high-water reservations made while building this (or a
        // concurrently building) statement are logged HERE, under the same
        // repl write lock and in the same atomic batch as the rows that
        // consume them — never by a direct `wal.append` in the allocator
        // (review issue 4). `applied_seq` therefore covers every SeqAlloc
        // as soon as the statement applies, and a failed write's tail
        // truncation rolls the marker back together with its rows.
        let ops = self.sequences.pending();
        let mut pending: Vec<RecordKind> = ops.iter().map(|op| op.into_record()).collect();
        let kind = if pending.is_empty() {
            kind
        } else {
            match kind {
                RecordKind::Batch { entries } => {
                    pending.extend(entries);
                    RecordKind::Batch { entries: pending }
                }
                other => {
                    pending.push(other);
                    RecordKind::Batch { entries: pending }
                }
            }
        };
        // #404 F4: never log a record over a latched job failure.
        if let Some(root) = self.root() {
            crate::bg_latch::refuse_record(root, &kind, u64::MAX)?;
        }
        let term = state.term();
        let raft_mode = state.is_raft_mode();
        // Layer 1: preflight (manual mode only; see doc comment).
        let pre_rows = if raft_mode {
            Vec::new()
        } else {
            self.preflight_appends(&kind)?
        };
        let prev_last = wal.last_seq();
        let record = match wal.append(kind, term) {
            Ok(record) => record,
            Err(e) => {
                if raft_mode {
                    return Err(e);
                }
                // Layer 2: undo an indexed-but-unsynced record. Local
                // apply has not run, and the streamer gate
                // (`seq <= applied_seq`) keeps it unshipped.
                let now_last = wal.last_seq();
                if now_last == prev_last {
                    return Err(e);
                }
                if now_last == prev_last + 1 {
                    return match wal.truncate_after(prev_last) {
                        Ok(()) => Err(e),
                        Err(rb) => {
                            state.poison_apply(format!(
                                "wal append failed ({e}); rollback truncate failed ({rb})"
                            ));
                            Err(Error::OutcomeUnknown(format!(
                                "wal append failed ({e}); outcome unknown: record seq {} \
                                 could not be truncated from the WAL tail ({rb}); node \
                                 poisoned until restart",
                                prev_last + 1
                            )))
                        }
                    };
                }
                state.poison_apply(format!(
                    "wal append failed ({e}) with unexpected wal advance {prev_last} -> {now_last}"
                ));
                return Err(Error::OutcomeUnknown(format!(
                    "wal append failed ({e}); outcome unknown: wal advanced unexpectedly \
                     ({prev_last} -> {now_last}); node poisoned until restart"
                )));
            }
        };
        // Apply (positional, idempotent); leader_write advances
        // last_write_seq together with applied_seq.
        match self.apply_log_record_inner(&record, true) {
            Ok(()) => {
                // #499 round 3: this statement just published —
                // attribute the seq to the executing session so
                // the wire layer can report exactly this publish.
                crate::sql::sessions::note_statement_published(record.seq);
                self.sequences.mark_logged(&ops);
                // Keep the WAL bounded even when every follower is dead:
                // startup replay is too early to help a long-running
                // leader. Throttled to at most one directory scan/second.
                if !raft_mode {
                    state.maybe_apply_retention();
                }
                // Bound restart replay (throttled; the write lock is
                // already held by our caller, as `mark_synced`
                // requires). Raft mode checkpoints through its own
                // snapshot machinery.
                if !raft_mode {
                    self.maybe_checkpoint_applied_locked();
                }
                Ok(record)
            }
            Err(e) => {
                if raft_mode {
                    return Err(e);
                }
                // Layer 3: roll the statement back everywhere it landed.
                self.rollback_failed_leader_record(&state, &wal, &record, &pre_rows, e)
            }
        }
    }

    /// Split-append half of [`Self::log_and_apply_locked`] for the
    /// pipelined finish (#382 follow-up, UPDATE manual-WAL twin of
    /// the chunked DELETE marker): everything
    /// `log_and_apply_locked` does BEFORE its fsyncing append —
    /// poison / read-only checks, pending SeqAlloc wrapping,
    /// latched-failure refusal, append preflight — then a
    /// no-wait WAL append under the caller's repl write lock (the
    /// caller also holds the pipeline barrier, so no seal can be
    /// logged between the caller's layout fence check and this
    /// append: nothing is logged behind a pending seal, #520).
    /// The caller drops its locks and runs
    /// [`Self::pipeline_finish_insert`]: group-fsync wait, apply
    /// turn in WAL order, apply under the repl write lock.
    /// Failure semantics after a successful index match the
    /// pipeline permanently: an indexed-but-unsynced record poisons
    /// the node and returns OutcomeUnknown (never a rollback past
    /// a durable record); deterministic failures surface at
    /// preflight, before anything is logged. Record capture is
    /// NOT handled here — the caller keeps capture on the serial
    /// `log_and_apply_locked` path. Manual-WAL mode only.
    pub(crate) fn log_append_pipeline_locked(&self, kind: RecordKind) -> Result<LogRecord> {
        let state = self
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let wal = state
            .wal()
            .ok_or_else(|| Error::Repl("WAL not open on this node".into()))?;
        if state.is_raft_mode() {
            return Err(Error::Repl(
                "log_append_pipeline_locked is manual-WAL only".into(),
            ));
        }
        if let Some(reason) = state.apply_poison() {
            return Err(Error::OutcomeUnknown(format!(
                "statement not attempted: leader apply state poisoned ({reason}); \
                 restart required"
            )));
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let ops = self.sequences.pending();
        let mut pending: Vec<RecordKind> = ops.iter().map(|op| op.into_record()).collect();
        let kind = if pending.is_empty() {
            kind
        } else {
            match kind {
                RecordKind::Batch { entries } => {
                    pending.extend(entries);
                    RecordKind::Batch { entries: pending }
                }
                other => {
                    pending.push(other);
                    RecordKind::Batch { entries: pending }
                }
            }
        };
        if let Some(root) = self.root() {
            crate::bg_latch::refuse_record(root, &kind, u64::MAX)?;
        }
        self.preflight_appends(&kind)?;
        state.pipeline_reserve_slot();
        let prev_last = wal.last_seq();
        match wal.append_no_wait(kind, state.term()) {
            Ok(record) => {
                // Indexed: the SeqAlloc marks ride this frame, so
                // they are logged even if the pipelined apply later
                // poisons (replay applies the retained batch).
                self.sequences.mark_logged(&ops);
                state.pipeline_note_submitted(record.seq);
                Ok(record)
            }
            Err(e) => {
                if wal.last_seq() == prev_last {
                    state.pipeline_rewind(&[]);
                    Err(e)
                } else {
                    state.poison_apply(format!(
                        "pipelined wal append failed ({e}) after indexing seq {}; \
                         record retained unapplied",
                        prev_last + 1
                    ));
                    state.pipeline_complete();
                    Err(Error::OutcomeUnknown(format!(
                        "wal append failed ({e}); outcome unknown: record seq {} was \
                         indexed but not synced; record retained unapplied; node \
                         poisoned until restart",
                        prev_last + 1
                    )))
                }
            }
        }
    }

    /// Validate every `Append` entry of a leader statement exactly as
    /// apply would (deterministic parts only) and open the writers of
    /// every partition the statement will extend. Returns the
    /// pre-statement row count per distinct `(table, date)` touched,
    /// in first-touch order, for rollback. Appends to a table created
    /// *earlier in the same statement* are skipped (no handle exists
    /// yet; such mixed statements are not all-`Append`, so apply
    /// failures there take the poison path instead of rollback).
    ///
    /// The pre-statement count is the entry's `start_row`, not a fresh
    /// recount: the caller holds the repl write lock (see
    /// `log_and_apply_locked`) and exec computed `start_row` from the
    /// live row count under that same lock, with no apply in between,
    /// so `start_row` *is* the count. Recounting via
    /// `row_count_for_date` (re-reads `.schema`/`CURRENT`, stats every
    /// column file) doubled the per-statement metadata syscalls on the
    /// ingest hot path for zero extra safety: `apply_append`
    /// revalidates the position against the true count before writing
    /// anything (`LogGap`), and rollback truncates to `start_row`, so
    /// a hypothetical caller violating the invariant still fails
    /// atomically (apply error + WAL/partition rollback) instead of
    /// shipping. Closed partitions are likewise rechecked by
    /// `ensure_partition_writer` (and by `Table::append` at apply), so
    /// the only explicit preflight closed check kept is the `n == 0`
    /// case, where no writer is opened.
    fn preflight_appends(&self, kind: &RecordKind) -> Result<Vec<(String, Date, u64)>> {
        use std::collections::HashSet;
        let entries: Vec<&RecordKind> = match kind {
            RecordKind::Batch { entries } => entries.iter().collect(),
            other => vec![other],
        };
        let mut created: HashSet<String> = HashSet::new();
        let mut seen: HashSet<(String, Date)> = HashSet::new();
        let mut pre_rows: Vec<(String, Date, u64)> = Vec::new();
        for entry in entries {
            match entry {
                RecordKind::CreateTable { name, .. } => {
                    created.insert(name.clone());
                }
                RecordKind::Append {
                    table,
                    date,
                    start_row,
                    columns,
                } => {
                    if created.contains(table) {
                        continue;
                    }
                    let handle = self.lookup_table(table).map_err(|_| {
                        Error::LogGap(format!(
                            "Append to unknown table {table:?} at {date} start_row={start_row}"
                        ))
                    })?;
                    if columns.len() != handle.schema().len() {
                        return Err(Error::CorruptLog(format!(
                            "Append to {table:?} has {} columns, schema has {}",
                            columns.len(),
                            handle.schema().len()
                        )));
                    }
                    for (def, col) in handle.schema().iter().zip(columns.iter()) {
                        if col.column_type() != def.ty {
                            return Err(Error::CorruptLog(format!(
                                "Append to {table:?} column {:?} type {:?} != schema {:?}",
                                def.name,
                                col.column_type(),
                                def.ty
                            )));
                        }
                        if matches!(col, ColumnData::Symbol(_)) {
                            return Err(Error::CorruptLog(
                                "Append carries raw symbol indexes; refusing".into(),
                            ));
                        }
                    }
                    let n = row_count_of(columns) as u64;
                    // Pre-statement count (see fn doc): `start_row` was
                    // computed by exec under the repl write lock this
                    // caller still holds; apply revalidates positionally.
                    let current = *start_row;
                    let key = (handle.name().to_string(), *date);
                    if seen.insert(key.clone()) {
                        pre_rows.push((key.0.clone(), key.1, current));
                    }
                    if n == 0 {
                        // No writer is opened for an empty append, so
                        // keep the closed-partition refusal explicit.
                        if handle.is_closed(*date) {
                            return Err(Error::PartitionClosed(*date));
                        }
                    } else {
                        // Opens the writer (surfacing EMFILE/ENOSPC and
                        // closed partitions before the WAL append).
                        handle.ensure_partition_writer(*date)?;
                    }
                }
                _ => {}
            }
        }
        Ok(pre_rows)
    }

    /// Log and apply a whole statement as ONE `Batch` record (atomic in
    /// the log: one frame, one CRC). Assumes the repl write lock held.
    pub(crate) fn log_and_apply_batch_locked(&self, entries: Vec<RecordKind>) -> Result<LogRecord> {
        if entries.len() == 1 {
            let kind = entries.into_iter().next().unwrap_or(RecordKind::Noop);
            return self.log_and_apply_locked(kind);
        }
        self.log_and_apply_locked(RecordKind::Batch { entries })
    }

    /// Log and apply with the write lock taken (admin/promote paths).
    pub fn log_and_apply(&self, kind: RecordKind) -> Result<LogRecord> {
        // Serial writer: barrier first so no pipelined INSERT record
        // can sit appended-but-unapplied ahead of this record (the
        // follower would apply them in WAL order, the leader would
        // not — divergence).
        let state = self.replication();
        let _barrier = match &state {
            Some(s) => Some(s.pipeline_barrier_begin()?),
            None => None,
        };
        let _lock = self.repl_write_lock().lock();
        self.log_and_apply_locked(kind)
    }

    /// Submit one pipelined INSERT statement to the WAL
    /// (the group-commit design notes steps 1–2): reserve
    /// positional `start_row`s, preflight, prepend pending `SeqAlloc`
    /// marks and append the frame WITHOUT waiting for the fsync.
    /// The caller MUST hold the pipeline submit lock (so WAL seq
    /// order equals reservation order) and MUST drop it before
    /// [`Self::pipeline_finish_insert`].
    ///
    /// Failure rule (design §3.2 step 4, PostgreSQL-style): a
    /// preflight failure, or a WAL append failure that indexed
    /// nothing (`wal.last_seq()` unchanged), rewinds the reservation
    /// and returns the clean error — nothing was logged, the
    /// statement is retryable, and the next submit reseeds/reuses
    /// the counters. A failure after the record was indexed poisons
    /// the pipeline and the node and returns
    /// [`Error::OutcomeUnknown`]; the record is retained (later
    /// frames may already follow it, so truncation is unsafe).
    pub(crate) fn pipeline_submit_insert(
        &self,
        table: &str,
        partitions: Vec<(Date, Vec<ColumnData>)>,
    ) -> Result<LogRecord> {
        let state = self
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let wal = state
            .wal()
            .ok_or_else(|| Error::Repl("WAL not open on this node".into()))?;
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let handle = self.lookup_table(table)?;
        // Canonical-coordinate seed barrier: a VACUUMING seal of a
        // touched partition scheduled between the caller's pre-wait
        // and this submit must publish before the seed below reads
        // the physical count, or the reservation would name
        // pre-vacuum positions the apply barrier then (correctly)
        // refuses. The caller holds the submit lock here; waiting
        // under it is the rare raced case only (the pre-wait in
        // `exec.rs` covers the common one without holding the lock),
        // and the publish never needs the submit lock.
        if let Some(root) = self.root() {
            let targets: Vec<(String, Date)> = partitions
                .iter()
                .map(|(d, _)| (table.to_string(), *d))
                .collect();
            crate::bg_seal::wait_pending_vacuum(root, &targets);
            crate::bg_vacuum::wait_pending_vacuum(root, &targets);
            crate::bg_compress::wait_pending_compress(root, &targets);
            crate::bg_latch::refuse_targets(root, &targets, u64::MAX)?;
        }
        let mut specs: Vec<(String, Date, u64)> = Vec::with_capacity(partitions.len());
        for (date, columns) in &partitions {
            let rows = columns.first().map_or(0, ColumnData::len) as u64;
            specs.push((table.to_string(), *date, rows));
        }
        // Lazy seed: the physical-count read runs only when the
        // reservation counter for a key is missing (pipeline idle /
        // first touch), never per statement mid-flight.
        let starts = state.pipeline_reserve(&specs, &|_t, d| {
            handle.physical_row_count_for_date(d).map(|n| n as u64)
        })?;
        let reservations: Vec<(String, Date, u64)> = specs
            .iter()
            .map(|(t, d, rows)| (t.clone(), *d, *rows))
            .collect();
        // Build the Append entries with the reserved starts.
        let mut appends: Vec<RecordKind> = Vec::with_capacity(partitions.len());
        for ((date, columns), start_row) in partitions.into_iter().zip(starts) {
            appends.push(RecordKind::Append {
                table: table.to_string(),
                date,
                start_row,
                columns,
            });
        }
        // SeqAlloc marks: snapshot under the submit lock, prepend to
        // the batch, and only mark logged once the frame is indexed.
        // A duplicate mark (two in-flight statements from the same
        // block) is safe: apply is idempotent max-set.
        let marks = self.sequences.pending();
        let kind = if marks.is_empty() && appends.len() == 1 {
            appends.into_iter().next().unwrap_or(RecordKind::Noop)
        } else {
            let mut entries: Vec<RecordKind> =
                marks.iter().copied().map(|op| op.into_record()).collect();
            entries.extend(appends);
            RecordKind::Batch { entries }
        };
        // Preflight exactly as the serial path (deterministic
        // failures surface before anything is logged).
        if let Err(e) = self.preflight_appends(&kind) {
            state.pipeline_rewind(&reservations);
            return Err(e);
        }
        // Record capture: buffer the batch and rewind the positional
        // reservation (same-table writers are fenced by the upsert's
        // delete+commit guards until the flush, so no other statement
        // can claim the rewound start rows in between). The flush
        // logs the captured Append with its reserved start_row.
        if crate::sql::keyed::capture_active() {
            crate::sql::keyed::capture_push(kind);
            state.pipeline_rewind(&reservations);
            return Ok(LogRecord::new(0, 0, RecordKind::Noop));
        }
        let prev_last = wal.last_seq();
        match wal.append_no_wait(kind, state.term()) {
            Ok(record) => {
                self.sequences.mark_logged(&marks);
                state.pipeline_note_submitted(record.seq);
                Ok(record)
            }
            Err(e) => {
                if wal.last_seq() == prev_last {
                    // Nothing indexed: clean failure, rewind.
                    state.pipeline_rewind(&reservations);
                    Err(e)
                } else {
                    // Indexed but failed (e.g. Always + fsync fault):
                    // the record stays in the WAL; poison the node
                    // and report outcome-unknown. In-flight count is
                    // completed here (no ticket is handed out).
                    state.poison_apply(format!(
                        "pipelined wal append failed ({e}) after indexing seq {}; \
                         record retained unapplied",
                        prev_last + 1
                    ));
                    state.pipeline_complete();
                    Err(Error::OutcomeUnknown(format!(
                        "wal append failed ({e}); outcome unknown: record seq {} was \
                         indexed but not synced; record retained unapplied; node \
                         poisoned until restart",
                        prev_last + 1
                    )))
                }
            }
        }
    }

    /// Finish one pipelined INSERT submitted by
    /// [`Self::pipeline_submit_insert`] (`the group-commit design notes`
    /// §3.2 steps 2–4): wait for the shared group fsync, wait for the
    /// apply turn, then apply under `repl_write_lock` in WAL order.
    /// Holds NO submit lock, so concurrent submitters keep feeding
    /// the fsync wave. Any failure after logging poisons the node
    /// and returns [`Error::OutcomeUnknown`] for this statement;
    /// every other in-flight statement of the wave observes the
    /// poison at its fsync/turn wait and also returns
    /// OutcomeUnknown — no success is ever reported for a record
    /// that was not applied. Returns the record's seq on success
    /// (the caller then runs the ack-mode wait off-lock).
    pub(crate) fn pipeline_finish_insert(&self, record: LogRecord) -> Result<u64> {
        // Record capture: the submit was buffered (and rewound), so
        // there is nothing to fsync or apply yet — the flush owns it.
        if crate::sql::keyed::capture_active() {
            return Ok(record.seq);
        }
        // No seal can land between this statement's reservation and
        // its apply: every seal-logging path takes the pipeline
        // barrier (draining this statement) before logging its seal
        // record, and append apply itself never seals.
        let seq = self.pipeline_finish_insert_inner(record)?;
        // Idle drain: with nothing in flight, drop the positional
        // counters. This must NEVER take the submit lock: a
        // multi-ticket shipper (chunked DELETE) finishes its tickets
        // one by one on this thread, and a barrier that grabbed the
        // submit lock after the first ticket's apply waits for
        // `in_flight == 0` — tickets only this thread can finish.
        // Blocking here on the submit lock would deadlock that
        // drain (and, for single-ticket INSERTs, merely stall every
        // finisher behind a snapshot barrier). `pipeline_clear_if_idle`
        // re-checks `in_flight == 0` under the inner lock — the same
        // lock every reserve increments under — so the check is
        // authoritative without the submit lock: a reserve either
        // landed first (in_flight > 0, no clear) or lands after the
        // clear and reseeds. The next submission then reseeds from
        // current physical counts, including any shrink a logged
        // seal's vacuum caused while this pipeline was busy; a
        // barrier in between would have cleared them anyway, this
        // just does not wait for one. Busy pipelines skip the clear
        // untouched.
        if let Some(state) = self.replication() {
            state.pipeline_clear_if_idle();
        }
        // Bound restart replay on long plain-INSERT runs (throttled;
        // see `maybe_checkpoint_applied`).
        self.maybe_checkpoint_applied();
        // #499 round 3: attribute this publish to the executing
        // session (see `log_and_apply_locked`).
        crate::sql::sessions::note_statement_published(seq);
        Ok(seq)
    }

    fn pipeline_finish_insert_inner(&self, record: LogRecord) -> Result<u64> {
        let state = self
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let wal = state
            .wal()
            .ok_or_else(|| Error::Repl("WAL not open on this node".into()))?;
        // Exactly-once completion ticket: every exit below disarms it
        // after completing explicitly; a panic between submission and
        // completion still completes on unwind instead of stranding
        // the in-flight count (later barriers would hang on it).
        let mut ticket = PipelineTicketGuard {
            state: Arc::clone(&state),
            done: false,
        };
        // Shared group fsync (off-lock).
        if let Err(e) = wal.wait_synced_through(record.seq) {
            state.poison_apply(format!(
                "pipelined wal fsync failed ({e}) for seq {}; records retained \
                 unapplied",
                record.seq
            ));
            state.pipeline_complete();
            ticket.done = true;
            return Err(Error::OutcomeUnknown(format!(
                "wal fsync failed ({e}); outcome unknown: seq {} may or may not \
                 be durable; node poisoned until restart",
                record.seq
            )));
        }
        // Apply turn (off-lock): all earlier records applied first,
        // so dictionary assignment and visibility stay in WAL order.
        if let Err(e) = state.wait_pipeline_turn(record.seq) {
            state.pipeline_complete();
            ticket.done = true;
            return Err(e);
        }
        let _lock = self.repl_write_lock().lock();
        if let Some(reason) = state.apply_poison() {
            state.pipeline_complete();
            ticket.done = true;
            return Err(Error::OutcomeUnknown(format!(
                "apply not attempted for seq {}: leader apply state poisoned \
                 ({reason}); outcome unknown, restart required",
                record.seq
            )));
        }
        match self.apply_log_record_inner(&record, true) {
            Ok(()) => {
                state.pipeline_complete();
                ticket.done = true;
                // Keep the WAL bounded with a dead follower, as the
                // serial path does. Later records still in flight are
                // above `applied_seq`, which retention never drops.
                state.maybe_apply_retention();
                Ok(record.seq)
            }
            Err(e) => {
                state.poison_apply(format!(
                    "pipelined apply failed for seq {}: {e}",
                    record.seq
                ));
                state.pipeline_complete();
                ticket.done = true;
                Err(Error::OutcomeUnknown(format!(
                    "apply failed ({e}); outcome unknown: record seq {} retained \
                     unapplied in WAL order; node poisoned until restart; \
                     re-read and reconcile after restart",
                    record.seq
                )))
            }
        }
    }
}
