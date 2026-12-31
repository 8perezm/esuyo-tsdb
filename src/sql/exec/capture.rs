use super::*;

/// One partition's seal fence capture (#404 F2): the physical row
/// count and next layout epoch the `SealPartition` record will
/// fence on. Captured gate-free by the explicit-SEAL path and
/// rechecked under the gate before logging (see `repl_seal`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SealCapture {
    pub(super) date: crate::types::Date,
    target_rows: u64,
    expected_epoch: u64,
}

/// Capture seal fences for `dates` with NO settle wait (the caller
/// owns settling). Reads only the cached physical row count and
/// the stored layout epoch.
pub(super) fn capture_seal_entries(
    handle: &TableHandle,
    dates: &[crate::types::Date],
) -> Result<Vec<SealCapture>> {
    let mut out = Vec::with_capacity(dates.len());
    for d in dates {
        out.push(SealCapture {
            date: *d,
            target_rows: handle.physical_row_count_for_date(*d)? as u64,
            expected_epoch: handle.current_layout_desc_for_date(*d)?.epoch + 1,
        });
    }
    Ok(out)
}

pub(super) fn seal_entries_from_captures(
    table_name: &str,
    captures: &[SealCapture],
) -> Vec<crate::repl::RecordKind> {
    captures
        .iter()
        .map(|c| crate::repl::RecordKind::SealPartition {
            table: table_name.to_string(),
            date: c.date,
            target_rows: Some(c.target_rows),
            expected_epoch: Some(c.expected_epoch),
        })
        .collect()
}

/// Leader-side capture for one `CompressPartition` record (#447):
/// the observed source fence plus the predicted codec_crc. The
/// prediction encode runs WITHOUT the write gate/barrier (the
/// target partition is closed, so its source is stable apart from
/// late writes, which the before/after fence compare and the
/// log-time recheck below catch); holding the gate across it
/// stalled every write on the node for the whole encode.
pub(super) struct CompressCapture {
    pub(super) date: crate::types::Date,
    source_desc: crate::partition::LayoutDesc,
    pub(super) rows: u64,
    codec_crc: u32,
    updated_txid: Option<u64>,
    updated_crc: u32,
}

fn compress_capture_changed(date: crate::types::Date) -> Error {
    Error::SchemaChanged(format!(
        "partition {date} changed during COMPRESS TABLE prediction; retry COMPRESS TABLE"
    ))
}

/// Capture one partition's compress fence + predicted codec,
/// lock-free (no write gate/barrier). A write landing during the
/// prediction encode (rows appended, tombstone/UPDATE overlay
/// published) changes the fence state across the encode and the
/// capture retries against the new state; persistent churn fails
/// loud and retryable instead of logging a stale codec fence.
fn capture_compress_date(
    engine: &crate::Engine,
    handle: &Arc<super::super::catalog::TableHandle>,
    date: crate::types::Date,
) -> Result<Option<CompressCapture>> {
    for _attempt in 0..3 {
        // Fence validate + prepare + prediction encode (#250): the
        // predictor reads the root `prepare_compress_date` resolved,
        // so a MOVE must not switch/delete that tree mid-encode.
        let _tier_guard = engine.tier_write_guards(std::iter::once(date))?;
        let source_desc = match handle.validate_compressible(date)? {
            Some(desc) => desc,
            None => return Ok(None), // already compressed: nothing to log
        };
        let (root, schema) = handle.prepare_compress_date(date)?;
        let before = compress_fence_state(&root, &schema)?;
        let (rows, codec_crc) = crate::compression::predict_compression(
            &root,
            &schema,
            &crate::compress::DEFAULT_SUITE,
        )?;
        if codec_crc == 0 {
            return Err(Error::CorruptColumnFile(
                "compression predicted a zero codec_crc".into(),
            ));
        }
        let after = compress_fence_state(&root, &schema)?;
        if before == after && after.rows == rows && !after.has_tombstone {
            return Ok(Some(CompressCapture {
                date,
                source_desc,
                rows,
                codec_crc,
                updated_txid: before.updated_txid,
                updated_crc: before.updated_crc,
            }));
        }
    }
    Err(compress_capture_changed(date))
}

/// Capture every target date (settling in-flight background
/// vacuums first, as the pre-#447 `compress_entries` did: followers
/// settle seal+vacuum at the apply barrier before applying
/// CompressPartition, so a vacuum still publishing here would make
/// the recorded descriptor name the pre-vacuum layout while
/// followers apply against the post-vacuum one).
pub(super) fn capture_compress(
    engine: &crate::Engine,
    table: &str,
    table_name: &str,
    dates: &[crate::types::Date],
    cancel: Option<&CancelToken>,
) -> Result<Vec<CompressCapture>> {
    if let Some(root) = engine.root() {
        let targets: Vec<(String, crate::types::Date)> =
            dates.iter().map(|d| (table_name.to_string(), *d)).collect();
        crate::bg_vacuum::wait_partitions_settled_cancellable(root, &targets, &|| {
            check_token(cancel)
        })?;
        crate::bg_compress::wait_partitions_settled_cancellable(root, &targets, &|| {
            check_token(cancel)
        })?;
    } else {
        check_token(cancel)?;
    }
    let handle = engine.lookup_table(table)?;
    let mut out = Vec::new();
    for d in dates {
        if let Some(capture) = capture_compress_date(engine, &handle, *d)? {
            out.push(capture);
        }
    }
    Ok(out)
}

/// Log-time recheck (#447): under the write gate/barrier, after the
/// pipeline has applied through the log, every captured fence must
/// still hold exactly — source descriptor, row count, no live
/// tombstone, same UPDATE overlay identity/content CRC. Any drift
/// fails the statement loud and retryable; logging a stale capture
/// would fence followers on the codec mismatch.
pub(super) fn recheck_compress_captures(
    engine: &crate::Engine,
    table: &str,
    captures: &[CompressCapture],
) -> Result<()> {
    let handle = engine.lookup_table(table)?;
    for capture in captures {
        let _tier_guard = engine.tier_write_guards(std::iter::once(capture.date))?;
        let source_desc = match handle.validate_compressible(capture.date)? {
            Some(desc) => desc,
            None => return Err(compress_capture_changed(capture.date)),
        };
        if source_desc != capture.source_desc {
            return Err(compress_capture_changed(capture.date));
        }
        let (root, schema) = handle.prepare_compress_date(capture.date)?;
        let state = compress_fence_state(&root, &schema)?;
        if state.rows != capture.rows
            || state.has_tombstone
            || state.updated_txid != capture.updated_txid
            || state.updated_crc != capture.updated_crc
        {
            return Err(compress_capture_changed(capture.date));
        }
    }
    Ok(())
}

pub(super) fn compress_entries_from_captures(
    table_name: &str,
    captures: &[CompressCapture],
) -> Vec<crate::repl::RecordKind> {
    captures
        .iter()
        .map(|capture| {
            let mut expected_desc = capture.source_desc;
            expected_desc.epoch = expected_desc.epoch.saturating_add(1);
            expected_desc.codec_crc = capture.codec_crc;
            crate::repl::RecordKind::CompressPartition {
                table: table_name.to_string(),
                date: capture.date,
                source_desc: capture.source_desc,
                expected_desc,
                suite: crate::compress::SUITE_VERSION,
                plan_id: capture.codec_crc,
            }
        })
        .collect()
}

/// One partition's vacuum fence capture (#404 F2): source layout
/// and overlay identities for one reclaimable partition. Captured
/// gate-free by `repl_vacuum` and rechecked under the gate before
/// logging.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct VacuumCapture {
    pub(super) table: String,
    pub(super) date: Date,
    fence: crate::vacuum::VacuumRecordFence,
}

/// Capture vacuum fences for every reclaimable target partition
/// (#404 F1: no predicted post-state). With `settle`, first waits
/// (gate-free — the caller holds no gate/barrier/lock) for every
/// in-flight seal/vacuum/compress publish under the engine root to
/// land, so the fences name published layouts; without `settle`
/// (the under-gate recheck) it only reads current state. The
/// flush per partition is `prepare_vacuum_date`, as before.
pub(super) fn capture_vacuums(
    engine: &crate::Engine,
    tables: &[String],
    date: Option<Date>,
    settle: bool,
) -> Result<Vec<VacuumCapture>> {
    if settle {
        if let Some(root) = engine.root() {
            crate::bg_seal::wait_all_settled(root);
            crate::bg_vacuum::wait_all_settled(root);
            crate::bg_compress::wait_all_settled(root);
        }
    }
    let targets = vacuum_targets(engine, tables, date)?;
    let mut captures = Vec::new();
    for (handle, dates) in &targets {
        if handle.is_in_memory() {
            continue;
        }
        let tname = handle.name().to_string();
        for d in dates.iter() {
            let Some((root, _schema)) = handle.vacuum_root_schema(*d) else {
                continue;
            };
            if !root.is_dir() {
                continue;
            }
            // Flush writers so the fence sees landed rows.
            let _ = handle.prepare_vacuum_date(*d)?;
            let Some(fence) = handle.vacuum_record_fence_for_date(*d)? else {
                continue; // nothing reclaimable: log nothing
            };
            captures.push(VacuumCapture {
                table: tname.clone(),
                date: *d,
                fence,
            });
        }
    }
    Ok(captures)
}

pub(super) fn vacuum_entries_from_captures(
    captures: &[VacuumCapture],
) -> Vec<crate::repl::RecordKind> {
    captures
        .iter()
        .map(|c| crate::repl::RecordKind::VacuumPartition {
            table: c.table.clone(),
            date: c.date,
            source_desc: c.fence.source_desc,
            deleted_txid: c.fence.deleted_txid,
            deleted_count: c.fence.deleted_count,
            updated_txid: c.fence.updated_txid,
            deleted_crc32c: c.fence.deleted_crc32c,
            updated_crc32c: c.fence.updated_crc32c,
            post_body_rows: c.fence.post_body_rows,
            post_parted_crc: c.fence.post_parted_crc,
            deleted_min_pos: c.fence.deleted_min_pos,
        })
        .collect()
}

/// Validate one captured UPDATE patch against the live schema and its
/// partition's `snapshot_end`/layout contract.
fn validate_captured_update_patch(
    table: &str,
    date: Date,
    schema: &[ColumnDef],
    patch: &crate::repl::record::UpdateColumnPatch,
    snapshot_end: u64,
) -> Result<()> {
    let Some(def) = schema.iter().find(|d| d.name == patch.column) else {
        return Err(Error::SchemaChanged(format!(
            "captured UPDATE on table {table:?} date {date} names unknown column {:?} \
             (schema changed); retry the statement",
            patch.column
        )));
    };
    if patch.values.len() != patch.positions.len() {
        return Err(Error::SchemaChanged(format!(
            "captured UPDATE on table {table:?} column {:?} has {} values vs {} positions; \
             retry the statement",
            patch.column,
            patch.values.len(),
            patch.positions.len()
        )));
    }
    if !column_data_variant_matches_def(def, &patch.values, true) {
        return Err(Error::SchemaChanged(format!(
            "captured UPDATE on table {table:?} column {:?} value variant does not match \
             the live schema; retry the statement",
            patch.column
        )));
    }
    let mut prev: Option<u32> = None;
    for &pos in &patch.positions {
        if u64::from(pos) >= snapshot_end {
            return Err(Error::SchemaChanged(format!(
                "captured UPDATE on table {table:?} column {:?} position {pos} is outside \
                 snapshot_end {snapshot_end}; retry the statement",
                patch.column
            )));
        }
        if prev.is_some_and(|p| pos <= p) {
            return Err(Error::SchemaChanged(format!(
                "captured UPDATE on table {table:?} column {:?} positions are not \
                 strictly increasing; retry the statement",
                patch.column
            )));
        }
        prev = Some(pos);
    }
    Ok(())
}

/// Revalidate the records buffered by a statement under capture before
/// they are logged/applied as one `Batch` frame.
///
/// The captured plan (layout descriptors, `snapshot_end` s, reserved
/// `start_row` s and auto-seal epochs) was computed while other threads
/// could still publish a background seal/vacuum. Callers invoke this
/// after `wait_layout_settled` under the transport's write gate/repl
/// write lock, so any mismatch here means a layout event raced the
/// plan before the settle: abort pre-log with a retryable
/// `SchemaChanged` (the capture undo restores local-only successor
/// overlays) instead of logging positions computed under a stale
/// layout — which would fence or poison the node at apply.
pub(super) fn validate_captured_records(
    engine: &crate::Engine,
    entries: &[crate::repl::record::RecordKind],
    undo: &[super::super::keyed::CaptureUndo],
) -> Result<()> {
    use crate::partition::{current_layout_desc, LayoutDesc, UpdatedPointer};
    use crate::repl::record::RecordKind;

    // Expected predecessor txid per `(table, date)` before the first
    // captured update published its local-only successor overlay.
    // `CaptureUndo::Updated.prev` has the shape returned by
    // `TableHandle::updated_entry`: `None` means the map had no entry
    // (mem tables / unseeded) and the check is skipped; `Some(entry)`
    // yields `entry.map(|st| st.txid)`.
    let mut expected_prev: HashMap<(String, Date), Option<u64>> = HashMap::new();
    for undo in undo {
        match undo {
            super::super::keyed::CaptureUndo::Updated { handle, date, prev } => {
                let Some(entry) = prev else { continue };
                expected_prev
                    .entry((handle.name().to_string(), *date))
                    .or_insert_with(|| entry.as_ref().map(|st| st.txid));
            }
        }
    }
    let root = engine_disk_root(engine);

    // Captured SealPartition + Append targeting the same partition
    // cannot apply together: the seal is ordered first (it was pushed
    // during the append preflight), yet the Append's `start_row` was
    // reserved against the pre-seal layout/count.
    let mut sealed_targets: HashSet<(String, Date)> = HashSet::new();
    for entry in entries {
        if let RecordKind::SealPartition { table, date, .. } = entry {
            sealed_targets.insert((table.clone(), *date));
        }
    }
    for entry in entries {
        if let RecordKind::Append { table, date, .. } = entry {
            if sealed_targets.contains(&(table.clone(), *date)) {
                return Err(Error::SchemaChanged(format!(
                    "captured statement holds a SealPartition and an Append for table \
                     {table:?} date {date}; retry the statement"
                )));
            }
        }
    }

    // Seal-before-layout-fenced-commit on one partition is refused: batch apply
    // has no settle between entries. Commit-before-seal stays accepted.
    fn seal_order_violation(entries: &[RecordKind]) -> Option<(String, Date)> {
        fn walk(
            entries: &[RecordKind],
            sealed: &mut HashSet<(String, Date)>,
        ) -> Option<(String, Date)> {
            for entry in entries {
                match entry {
                    RecordKind::Batch { entries } => {
                        if let Some(hit) = walk(entries, sealed) {
                            return Some(hit);
                        }
                    }
                    RecordKind::SealPartition { table, date, .. } => {
                        sealed.insert((table.clone(), *date));
                    }
                    _ => {
                        let (table, dates) = match entry {
                            RecordKind::UpdateCommit {
                                table, partitions, ..
                            } => (table, partitions.iter().map(|p| p.date).collect::<Vec<_>>()),
                            RecordKind::DeleteCommit {
                                table, partitions, ..
                            } => (table, partitions.iter().map(|p| p.date).collect::<Vec<_>>()),
                            RecordKind::DeleteCommitMarker {
                                table, partitions, ..
                            } => (table, partitions.iter().map(|p| p.date).collect::<Vec<_>>()),
                            _ => continue,
                        };
                        for date in dates {
                            if sealed.contains(&(table.clone(), date)) {
                                return Some((table.clone(), date));
                            }
                        }
                    }
                }
            }
            None
        }
        walk(entries, &mut HashSet::new())
    }
    if let Some((table, date)) = seal_order_violation(entries) {
        return Err(Error::SchemaChanged(format!(
            "captured statement holds a SealPartition before a layout-fenced commit \
             for table {table:?} date {date}; retry the statement"
        )));
    }

    // UpdateCommit schema-version consistency within one captured batch.
    let mut update_versions: HashMap<String, u64> = HashMap::new();
    for entry in entries {
        if let RecordKind::UpdateCommit {
            table,
            schema_version,
            ..
        } = entry
        {
            update_versions
                .entry(table.clone())
                .and_modify(|v| {
                    if *v != *schema_version {
                        *v = u64::MAX;
                    }
                })
                .or_insert(*schema_version);
        }
    }

    let mut prev_checked: HashSet<(String, Date)> = HashSet::new();
    let mut appends_seen: HashMap<(String, Date), u64> = HashMap::new();
    for entry in entries {
        match entry {
            RecordKind::UpdateCommit {
                table,
                schema_version,
                partitions,
                ..
            } => {
                if update_versions.get(table).copied() == Some(u64::MAX) {
                    return Err(Error::SchemaChanged(format!(
                        "captured statement mixes UpdateCommit schema versions for table \
                         {table:?}; retry the statement"
                    )));
                }
                let Ok(handle) = engine.lookup_table(table) else {
                    return Err(Error::SchemaChanged(format!(
                        "table {table:?} disappeared during captured statement; \
                         retry the statement"
                    )));
                };
                if handle.is_retired() {
                    return Err(Error::SchemaChanged(format!(
                        "table {table:?} changed during captured statement; retry the statement"
                    )));
                }
                if handle.schema_version() != *schema_version {
                    return Err(Error::SchemaChanged(format!(
                        "table {table:?} is at schema version {} (captured UPDATE planned \
                         against {schema_version}); retry the statement",
                        handle.schema_version()
                    )));
                }
                let schema = handle.schema().to_vec();
                for part in partitions {
                    if handle.is_in_memory() {
                        if part.layout != LayoutDesc::default() {
                            return Err(Error::SchemaChanged(format!(
                                "captured UPDATE on table {table:?} date {} carries a disk \
                                 layout for an in-memory table; retry the statement",
                                part.date
                            )));
                        }
                        let physical = handle.row_count_for_date(part.date)? as u64;
                        if part.snapshot_end > physical {
                            return Err(Error::SchemaChanged(format!(
                                "captured UPDATE on table {table:?} date {} snapshot_end {} \
                                 > rows {physical}; retry the statement",
                                part.date, part.snapshot_end
                            )));
                        }
                    } else {
                        let Some(root) = &root else {
                            return Err(Error::SchemaChanged(format!(
                                "table {table:?} lost its data root during captured statement; \
                                 retry the statement"
                            )));
                        };
                        let date_root = match handle.tier_registry() {
                            Some(tiers) => tiers.date_root(part.date),
                            None => crate::tiering::date_root_on_disk(root, part.date),
                        }?;
                        let part_root = date_root.join(table);
                        let live_layout = current_layout_desc(&part_root).map_err(|e| {
                            Error::SchemaChanged(format!(
                                "table {table:?} partition {} layout unreadable during \
                                 captured statement ({e}); retry the statement",
                                part.date
                            ))
                        })?;
                        if live_layout != part.layout {
                            return Err(Error::SchemaChanged(format!(
                                "table {table:?} partition {} changed layout during captured \
                                 UPDATE (seal/ALTER/VACUUM raced the statement); retry the \
                                 statement",
                                part.date
                            )));
                        }
                        let physical = handle.row_count_for_date(part.date)? as u64;
                        if part.snapshot_end > physical {
                            return Err(Error::SchemaChanged(format!(
                                "captured UPDATE on table {table:?} date {} snapshot_end {} \
                                 > visible rows {physical}; retry the statement",
                                part.date, part.snapshot_end
                            )));
                        }
                        if prev_checked.insert((table.clone(), part.date)) {
                            if let Some(expected) = expected_prev.get(&(table.clone(), part.date)) {
                                let current = UpdatedPointer::read_from(&part_root)
                                    .map_err(|e| {
                                        Error::SchemaChanged(format!(
                                            "table {table:?} partition {} `.updated` \
                                             unreadable during captured statement ({e}); \
                                             retry the statement",
                                            part.date
                                        ))
                                    })?
                                    .map(|p| p.txid);
                                if current != *expected {
                                    return Err(Error::SchemaChanged(format!(
                                        "table {table:?} partition {} changed during captured \
                                         UPDATE (predecessor txid moved); retry the statement",
                                        part.date
                                    )));
                                }
                            }
                        }
                    }
                    for patch in &part.patches {
                        validate_captured_update_patch(
                            table,
                            part.date,
                            &schema,
                            patch,
                            part.snapshot_end,
                        )?;
                    }
                }
            }
            RecordKind::Append {
                table,
                date,
                start_row,
                columns,
            } => {
                let Ok(handle) = engine.lookup_table(table) else {
                    return Err(Error::SchemaChanged(format!(
                        "table {table:?} disappeared during captured statement; \
                         retry the statement"
                    )));
                };
                if handle.is_retired() {
                    return Err(Error::SchemaChanged(format!(
                        "table {table:?} changed during captured statement; retry the statement"
                    )));
                }
                let schema = handle.schema();
                if columns.len() != schema.len() {
                    return Err(Error::SchemaChanged(format!(
                        "captured Append to table {table:?} has {} columns, schema has {}; \
                         retry the statement",
                        columns.len(),
                        schema.len()
                    )));
                }
                let rows = columns.first().map_or(0usize, ColumnData::len) as u64;
                for (def, col) in schema.iter().zip(columns.iter()) {
                    if col.len() as u64 != rows {
                        return Err(Error::SchemaChanged(format!(
                            "captured Append to table {table:?} column {:?} has {} rows, \
                             expected {rows}; retry the statement",
                            def.name,
                            col.len()
                        )));
                    }
                    if matches!(col, ColumnData::Symbol(_)) {
                        return Err(Error::SchemaChanged(format!(
                            "captured Append to table {table:?} carries raw symbol indexes; \
                             retry the statement"
                        )));
                    }
                    if col.column_type() != def.ty
                        || !column_data_variant_matches_def(def, col, false)
                    {
                        return Err(Error::SchemaChanged(format!(
                            "captured Append to table {table:?} column {:?} type does not \
                             match schema; retry the statement",
                            def.name
                        )));
                    }
                }
                if handle.is_closed(*date) {
                    return Err(Error::SchemaChanged(format!(
                        "captured Append to table {table:?} partition {date} is closed; \
                         retry the statement"
                    )));
                }
                let key = (table.clone(), *date);
                let physical = handle.physical_row_count_for_date(*date)? as u64;
                let prior = appends_seen.get(&key).copied().unwrap_or(0);
                let expected = physical + prior;
                if *start_row != expected {
                    return Err(Error::SchemaChanged(format!(
                        "captured Append to table {table:?} partition {date} start_row \
                         {start_row} != expected physical start {expected}; retry the statement"
                    )));
                }
                appends_seen.insert(key, prior + rows);
            }
            RecordKind::SealPartition {
                table,
                date,
                expected_epoch,
                ..
            } => {
                let Ok(handle) = engine.lookup_table(table) else {
                    return Err(Error::SchemaChanged(format!(
                        "table {table:?} disappeared during captured statement; \
                         retry the statement"
                    )));
                };
                if handle.is_retired() {
                    return Err(Error::SchemaChanged(format!(
                        "table {table:?} changed during captured statement; retry the statement"
                    )));
                }
                if let Some(expected) = expected_epoch {
                    let live_epoch = handle
                        .current_layout_desc_for_date(*date)
                        .map_err(|e| {
                            Error::SchemaChanged(format!(
                                "table {table:?} partition {date} layout unreadable during \
                                 captured statement ({e}); retry the statement"
                            ))
                        })?
                        .epoch;
                    if live_epoch < *expected && live_epoch + 1 != *expected {
                        return Err(Error::SchemaChanged(format!(
                            "table {table:?} partition {date} layout epoch {live_epoch} \
                             cannot accept captured SealPartition expected epoch {expected}; \
                             retry the statement"
                        )));
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// `(table, date)` targets named by captured records, for the
/// non-blocking in-flight recheck in [`flush_record_capture`]
/// (#496). Variants without a partition target contribute nothing.
fn captured_targets(entries: &[crate::repl::record::RecordKind]) -> Vec<(String, Date)> {
    use crate::repl::record::RecordKind;
    fn collect(entries: &[RecordKind], out: &mut Vec<(String, Date)>) {
        for e in entries {
            match e {
                RecordKind::Append { table, date, .. }
                | RecordKind::ClosePartition { table, date }
                | RecordKind::SealPartition { table, date, .. }
                | RecordKind::CompressPartition { table, date, .. }
                | RecordKind::VacuumPartition { table, date, .. } => {
                    out.push((table.clone(), *date));
                }
                RecordKind::DeleteCommit {
                    table, partitions, ..
                } => {
                    for p in partitions {
                        out.push((table.clone(), p.date));
                    }
                }
                RecordKind::UpdateCommit {
                    table, partitions, ..
                } => {
                    for p in partitions {
                        out.push((table.clone(), p.date));
                    }
                }
                RecordKind::TxCommit {
                    table, partitions, ..
                } => {
                    for p in partitions {
                        out.push((table.clone(), p.date));
                    }
                }
                RecordKind::Batch { entries: inner } => collect(inner, out),
                _ => {}
            }
        }
    }
    let mut out = Vec::new();
    collect(entries, &mut out);
    out.sort();
    out.dedup();
    out
}

/// Flush the thread-local record capture (see
/// `keyed::capture_begin`) as ONE atomic `Batch` frame (manual WAL)
/// or one Raft entry. Caller must have begun capture and pushed the
/// statement's records through the leader seams. On entry the
/// buffer is taken (dropped), so an error at/before the log write
/// aborts the statement whole: nothing was applied in memory (the
/// seams deferred apply while capturing) and nothing reaches the
/// WAL. After the log write the frame is the commit point.
///
/// #496: the layout settle runs **before** the write gate/barrier/
/// repl lock and honours the cancel token (the #382 pattern). The
/// old order held barrier+repl lock (manual) or gate+barrier
/// (Raft) across the non-cancellable `wait_layout_settled`, so a
/// minutes-long publish paused every writer behind the barrier
/// and the statement could not be cancelled out of the wait.
/// Correctness fence is unchanged: `validate_captured_records`
/// runs under the gate (a publish landing between the gate-free
/// settle and the recheck trips its layout/position fences,
/// aborting pre-log), and the non-blocking `any_layout_inflight`
/// recheck drops the locks and re-settles if a job for a captured
/// target is still building, so no publish can land between the
/// recheck and the log write.
pub(super) fn flush_record_capture(
    engine: &crate::Engine,
    cancel: Option<&CancelToken>,
) -> Result<()> {
    let super::super::keyed::CaptureFrame {
        records: entries,
        undo,
        ..
    } = super::super::keyed::capture_take();
    if entries.is_empty() {
        return Ok(());
    }
    let targets = captured_targets(&entries);
    // Commit point = the log write below (Batch append / Raft
    // proposal). Any error before it must restore the local-only
    // effects published while capturing (successor overlays — see
    // `commit_update_replicated`); after it the frame is durable and
    // replay/apply owns the state, so undo is dropped.
    let mut committed = false;
    // Taken (moved, never cloned) only at the log write itself; the
    // release-and-recheck loop above it borrows it for validation.
    let mut pending = Some(entries);
    let outcome = (|| -> Result<()> {
        batch_fault_checkpoint(BATCH_FAULT_BEFORE_LOG)?;
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let state = engine
                .replication()
                .ok_or_else(|| Error::Repl("replication not configured".into()))?;
            loop {
                wait_layout_settled_cancellable(engine, cancel)?;
                let _gate = rt.lock_write_gate_cancellable(&|| check_token(cancel))?;
                let _barrier =
                    rt.pipeline_barrier_begin_cancellable(&state, &|| check_token(cancel))?;
                rt.wait_applied_through_log_cancellable(&state, &|| check_token(cancel))?;
                check_token(cancel)?;
                validate_captured_records(engine, pending.as_ref().expect("pending"), &undo)?;
                if any_layout_inflight(engine, &targets) {
                    continue;
                }
                let to_log = pending.take().expect("pending");
                rt.propose_blocking(to_log)?;
                committed = true;
                break;
            }
            batch_fault_after_log()?;
            return Ok(());
        }
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        loop {
            wait_layout_settled_cancellable(engine, cancel)?;
            let _barrier = state.pipeline_barrier_begin_cancellable(&|| check_token(cancel))?;
            let _lock = lock_repl_write_cancellable(engine, cancel)?;
            check_token(cancel)?;
            validate_captured_records(engine, pending.as_ref().expect("pending"), &undo)?;
            if any_layout_inflight(engine, &targets) {
                continue;
            }
            let to_log = pending.take().expect("pending");
            let rec = engine.log_and_apply_batch_locked(to_log)?;
            committed = true;
            engine.wait_ack_mode(rec.seq)?;
            break;
        }
        batch_fault_after_log()?;
        Ok(())
    })();
    match outcome {
        Ok(()) => Ok(()),
        Err(e) => {
            if !committed {
                super::super::keyed::capture_restore_undo(&undo);
            }
            Err(e)
        }
    }
}

/// Whether the predicate is provably true for every row of
/// partition `date` (design §5.5 whole-partition proof, v1 rules):
/// no WHERE / literal-true always qualifies; otherwise every
/// top-level conjunct must be a designated-timestamp bound with a
/// constant endpoint, and the combined inclusive range must cover
/// the partition's whole day. Any non-ts conjunct, `<>`, `IN`, or
/// non-const bound disqualifies. Tables without a designated ts
/// get only the no-WHERE/true case (their rows all land in the
/// epoch partition, which has no date semantics to cover).
pub(super) fn whole_partition_proof(
    where_expr: Option<&Expr>,
    designated: Option<usize>,
    date: Date,
    dict: &SymSnapshot,
    now_ns: i64,
) -> bool {
    let Some(expr) = where_expr else {
        return true;
    };
    if matches!(expr, Expr::Literal(Value::Bool(true))) {
        return true;
    }
    let Some(designated_idx) = designated else {
        return false;
    };
    let mut conjuncts = Vec::new();
    collect_conjuncts(expr, &mut conjuncts);
    if conjuncts.is_empty() {
        return false;
    }
    let mut lo: Option<i64> = None;
    let mut hi: Option<i64> = None;
    for conjunct in conjuncts {
        match conjunct {
            Expr::Literal(Value::Bool(true)) => {}
            Expr::Binary {
                op, left, right, ..
            } => {
                let (op, ts) = normalize_cmp(op, left, right, designated_idx, dict, now_ns);
                match (op, ts) {
                    (Some(BinaryOp::Eq), Some(v)) => {
                        raise_lo(&mut lo, v);
                        lower_hi(&mut hi, v);
                    }
                    (Some(BinaryOp::Gt), Some(v)) => raise_lo(&mut lo, v.saturating_add(1)),
                    (Some(BinaryOp::GtEq), Some(v)) => raise_lo(&mut lo, v),
                    (Some(BinaryOp::Lt), Some(v)) => lower_hi(&mut hi, v.saturating_sub(1)),
                    (Some(BinaryOp::LtEq), Some(v)) => lower_hi(&mut hi, v),
                    _ => return false,
                }
            }
            Expr::Between {
                expr: inner,
                low,
                high,
                negated: false,
            } if is_designated_column(inner, designated_idx) => {
                let col_ty = designated_col_ty(inner);
                let (Some(l), Some(h)) = (
                    const_timestamp_for(low, col_ty, dict, now_ns),
                    const_timestamp_for(high, col_ty, dict, now_ns),
                ) else {
                    return false;
                };
                raise_lo(&mut lo, l);
                lower_hi(&mut hi, h);
            }
            _ => return false,
        }
    }
    let (Some(lo), Some(hi)) = (lo, hi) else {
        return false;
    };
    let day_start = day_start_ns(date);
    let day_last = day_start.saturating_add(crate::sql::value::NS_PER_DAY - 1);
    lo <= day_start && hi >= day_last
}

/// Seed a successor-merge map from a predecessor overlay: each raw
/// patch cell becomes its [`Value`] (symbol ids resolve through
/// `dict`; the variable tier decodes its blob records).
pub(super) fn prev_patch_values(
    schema: &[ColumnDef],
    prev: &crate::partition::UpdatedState,
    dict: &SymSnapshot,
) -> Result<BTreeMap<usize, BTreeMap<u32, Value>>> {
    let mut out: BTreeMap<usize, BTreeMap<u32, Value>> = BTreeMap::new();
    for patch in &prev.patches {
        let Some(col_idx) = schema.iter().position(|d| d.name == patch.name) else {
            continue;
        };
        let def = &schema[col_idx];
        let map = out.entry(col_idx).or_default();
        if def.is_variable_numeric() {
            for (row, rec) in patch.var_records() {
                if row as usize >= prev.snapshot_end {
                    continue;
                }
                let v = if rec.is_empty() {
                    Value::Null
                } else {
                    Value::Numeric(Decimal::from_var_blob(rec).map_err(|e| {
                        Error::CorruptColumnFile(format!("UPDATE patch for {:?}: {e}", def.name))
                    })?)
                };
                map.insert(row, v);
            }
            continue;
        }
        if def.is_text_var_column() {
            for (row, rec) in patch.var_records() {
                if row as usize >= prev.snapshot_end {
                    continue;
                }
                let v = match crate::types::text_var_decode(rec).map_err(|e| {
                    Error::CorruptColumnFile(format!("UPDATE patch for {:?}: {e}", def.name))
                })? {
                    Some(s) => Value::Text(s),
                    None => Value::Null,
                };
                map.insert(row, v);
            }
            continue;
        }
        let width = patch.width as usize;
        for (i, &row) in patch.positions.iter().enumerate() {
            if row as usize >= prev.snapshot_end {
                continue;
            }
            let Some(cell) = patch.cells.get(i * width..i * width + width) else {
                continue;
            };
            let v = raw_cell_value(def, cell, dict)?;
            map.insert(row, v);
        }
    }
    Ok(out)
}

/// Build sparse successor columns from a merged value map: positions
/// are the sorted map keys; values go through [`push_typed`] (the
/// INSERT conversion), so type/overflow errors abort pre-marker.
pub(super) fn successor_columns(
    schema: &[ColumnDef],
    merged: &BTreeMap<usize, BTreeMap<u32, Value>>,
    schema_len: usize,
) -> Result<Vec<(usize, Vec<u32>, ColumnData)>> {
    let _ = schema_len;
    let mut out = Vec::with_capacity(merged.len());
    for (&col_idx, cells) in merged {
        if cells.is_empty() {
            continue;
        }
        let def = &schema[col_idx];
        let mut positions = Vec::with_capacity(cells.len());
        let mut values = empty_column_for_def(def);
        for (&pos, v) in cells {
            positions.push(pos);
            push_typed(&mut values, def, &RawScalar::from_value_for_def(v, def))?;
        }
        out.push((col_idx, positions, values));
    }
    Ok(out)
}

/// Merge two sorted fixed-width patch cell lists: rows at or
/// above their side's cap are dropped (the predecessor-cap rule of
/// `prev_patch_values`; the new side passes `usize::MAX`);
/// on a position tie the `new` cell wins.
fn merge_fixed_patch_cells(
    prev_positions: &[u32],
    prev_cells: &[u8],
    prev_cap: usize,
    new_positions: &[u32],
    new_cells: &[u8],
    new_cap: usize,
    width: usize,
) -> (Vec<u32>, Vec<u8>) {
    let mut positions = Vec::with_capacity(prev_positions.len() + new_positions.len());
    let mut cells = Vec::with_capacity((prev_positions.len() + new_positions.len()) * width);
    let (mut i, mut j) = (0usize, 0usize);
    while i < prev_positions.len() || j < new_positions.len() {
        while i < prev_positions.len() && prev_positions[i] as usize >= prev_cap {
            i += 1;
        }
        while j < new_positions.len() && new_positions[j] as usize >= new_cap {
            j += 1;
        }
        if i >= prev_positions.len() {
            let end = new_positions.partition_point(|p| (*p as usize) < new_cap);
            positions.extend_from_slice(&new_positions[j..end]);
            cells.extend_from_slice(&new_cells[j * width..end * width]);
            break;
        }
        if j >= new_positions.len() {
            // Sorted positions: everything at/above the cap is a suffix.
            let end = prev_positions.partition_point(|p| (*p as usize) < prev_cap);
            positions.extend_from_slice(&prev_positions[i..end]);
            cells.extend_from_slice(&prev_cells[i * width..end * width]);
            break;
        }
        if prev_positions[i] < new_positions[j] {
            positions.push(prev_positions[i]);
            cells.extend_from_slice(&prev_cells[i * width..i * width + width]);
            i += 1;
        } else {
            positions.push(new_positions[j]);
            cells.extend_from_slice(&new_cells[j * width..j * width + width]);
            j += 1;
            if prev_positions[i] == positions[positions.len() - 1] {
                i += 1;
            }
        }
    }
    (positions, cells)
}

/// `(next_offset, record-with-length-prefix)` for the variable-tier
/// record starting at `off` in `cells`.
fn var_patch_record(cells: &[u8], off: usize) -> Option<(usize, &[u8])> {
    let len_bytes: [u8; 4] = cells.get(off..off + 4)?.try_into().ok()?;
    let end = off + 4 + u32::from_le_bytes(len_bytes) as usize;
    Some((end, cells.get(off..end)?))
}

/// Variable-tier analogue of [`merge_fixed_patch_cells`]: records
/// are copied verbatim (length prefix included), never decoded.
fn merge_var_patch_cells(
    prev_positions: &[u32],
    prev_cells: &[u8],
    prev_cap: usize,
    new_positions: &[u32],
    new_cells: &[u8],
    new_cap: usize,
) -> (Vec<u32>, Vec<u8>) {
    let mut positions = Vec::with_capacity(prev_positions.len() + new_positions.len());
    let mut cells = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    let (mut i_off, mut j_off) = (0usize, 0usize);
    while i < prev_positions.len() || j < new_positions.len() {
        while i < prev_positions.len() && prev_positions[i] as usize >= prev_cap {
            match var_patch_record(prev_cells, i_off) {
                Some((next, _)) => i_off = next,
                None => i = prev_positions.len(),
            }
            if i < prev_positions.len() {
                i += 1;
            }
        }
        while j < new_positions.len() && new_positions[j] as usize >= new_cap {
            match var_patch_record(new_cells, j_off) {
                Some((next, _)) => j_off = next,
                None => j = new_positions.len(),
            }
            if j < new_positions.len() {
                j += 1;
            }
        }
        if i >= prev_positions.len() {
            let end = new_positions.partition_point(|p| (*p as usize) < new_cap);
            positions.extend_from_slice(&new_positions[j..end]);
            let mut off = j_off;
            for _ in j..end {
                off = var_patch_record(new_cells, off)
                    .expect("encoded new cells")
                    .0;
            }
            cells.extend_from_slice(&new_cells[j_off..off]);
            break;
        }
        if j >= new_positions.len() {
            // Sorted positions: everything at/above the cap is a suffix.
            let end = prev_positions.partition_point(|p| (*p as usize) < prev_cap);
            positions.extend_from_slice(&prev_positions[i..end]);
            let mut off = i_off;
            for _ in i..end {
                off = var_patch_record(prev_cells, off)
                    .expect("validated prev cells")
                    .0;
            }
            cells.extend_from_slice(&prev_cells[i_off..off]);
            break;
        }
        let (_, prev_rec) = var_patch_record(prev_cells, i_off).expect("validated prev cells");
        let (j_next, new_rec) = var_patch_record(new_cells, j_off).expect("encoded new cells");
        if prev_positions[i] < new_positions[j] {
            positions.push(prev_positions[i]);
            cells.extend_from_slice(prev_rec);
            i_off += prev_rec.len();
            i += 1;
        } else {
            positions.push(new_positions[j]);
            cells.extend_from_slice(new_rec);
            j_off = j_next;
            j += 1;
            if prev_positions[i] == new_positions[j - 1] {
                i_off += prev_rec.len();
                i += 1;
            }
        }
    }
    (positions, cells)
}

/// Build successor patches for the standalone commit at the byte
/// level: predecessor patch cells are reused verbatim (they were
/// validated against the schema at load and their bytes round-trip
/// every value exactly — including NULL sentinels and variable-tier
/// records — so no `Value` round-trip can change an answer), and
/// only this statement's new cells are encoded (after the usual
/// `push_typed` validation in `successor_columns` and symbol
/// interning). Columns in neither the predecessor nor the new
/// values are absent; predecessor columns unknown to the schema are
/// skipped, exactly as `prev_patch_values` skips them.
pub(super) fn successor_patches_standalone(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    prev: Option<&crate::partition::UpdatedState>,
    new_successor: Vec<(usize, Vec<u32>, ColumnData)>,
) -> Result<Vec<crate::partition::UpdatedColumnPatch>> {
    use crate::partition::UpdatedColumnPatch;
    let bad = |def: &ColumnDef, what: &str| {
        Error::CorruptColumnFile(format!("UPDATE patch for column {:?}: {what}", def.name))
    };
    let mut new_by_col: BTreeMap<usize, (Vec<u32>, Vec<u8>)> = BTreeMap::new();
    for (col_idx, positions, values) in new_successor {
        let def = &schema[col_idx];
        let symbol_ids = intern_successor_symbols(engine, def, &values)?;
        let (width, cells) =
            crate::partition::patch_cells_from_values(def, &values, symbol_ids.as_deref())?;
        let want = if def.is_var_blob_storage() {
            0
        } else {
            def.width() as u32
        };
        if width != want {
            return Err(bad(def, "encoded width does not match the column"));
        }
        new_by_col.insert(col_idx, (positions, cells));
    }
    let mut prev_by_col: BTreeMap<usize, Vec<&UpdatedColumnPatch>> = BTreeMap::new();
    if let Some(prev) = prev {
        for patch in &prev.patches {
            if let Some(col_idx) = schema.iter().position(|d| d.name == patch.name) {
                prev_by_col.entry(col_idx).or_default().push(patch);
            }
        }
    }
    let prev_cap = prev.map(|p| p.snapshot_end).unwrap_or(0);
    let mut cols: Vec<usize> = prev_by_col.keys().copied().collect();
    for col_idx in new_by_col.keys() {
        if !cols.contains(col_idx) {
            cols.push(*col_idx);
        }
    }
    cols.sort_unstable();
    let mut out = Vec::with_capacity(cols.len());
    for col_idx in cols {
        let def = &schema[col_idx];
        let variable = def.is_var_blob_storage();
        let want = if variable { 0 } else { def.width() as u32 };
        let (mut positions, mut cells): (Vec<u32>, Vec<u8>) = (Vec::new(), Vec::new());
        if let Some(patches) = prev_by_col.get(&col_idx) {
            for patch in patches {
                if patch.width != want {
                    return Err(bad(
                        def,
                        "predecessor patch width does not match the column",
                    ));
                }
                if variable {
                    (positions, cells) = merge_var_patch_cells(
                        &positions,
                        &cells,
                        prev_cap,
                        &patch.positions,
                        &patch.cells,
                        prev_cap,
                    );
                } else {
                    (positions, cells) = merge_fixed_patch_cells(
                        &positions,
                        &cells,
                        prev_cap,
                        &patch.positions,
                        &patch.cells,
                        prev_cap,
                        want as usize,
                    );
                }
            }
        }
        if let Some((new_positions, new_cells)) = new_by_col.remove(&col_idx) {
            if variable {
                (positions, cells) = merge_var_patch_cells(
                    &positions,
                    &cells,
                    prev_cap,
                    &new_positions,
                    &new_cells,
                    usize::MAX,
                );
            } else {
                (positions, cells) = merge_fixed_patch_cells(
                    &positions,
                    &cells,
                    prev_cap,
                    &new_positions,
                    &new_cells,
                    usize::MAX,
                    want as usize,
                );
            }
        }
        if positions.is_empty() {
            continue;
        }
        out.push(UpdatedColumnPatch::new(
            def.name.clone(),
            want,
            positions,
            cells,
        ));
    }
    Ok(out)
}

/// Intern a successor symbol column's strings on this (disk) node —
/// the local ids the patch file stores. Non-symbol columns and
/// already-interned `Symbol` values need none.
pub(super) fn intern_successor_symbols(
    engine: &crate::Engine,
    def: &ColumnDef,
    values: &ColumnData,
) -> Result<Option<Vec<u32>>> {
    match values {
        ColumnData::SymbolStr(strings)
            if def.is_text_var_column()
                && matches!(
                    engine.backend(),
                    super::super::catalog::Backend::Disk { .. }
                ) =>
        {
            // Declared TEXT/VARCHAR on a disk table (issue #226):
            // patches carry the strings directly; the global
            // dictionary is never touched. (In-memory tables keep
            // the interned MemColumn::Symbol representation.)
            Ok(None)
        }
        ColumnData::SymbolStr(strings) => {
            let mut ids = Vec::with_capacity(strings.len());
            for s in strings {
                match s {
                    Some(text) => ids.push(match engine.backend() {
                        super::super::catalog::Backend::Disk { db } => db.intern_symbol(text)?,
                        super::super::catalog::Backend::Mem { symbols } => symbols.intern(text)?,
                    }),
                    None => ids.push(SYMBOL_NULL),
                }
            }
            Ok(Some(ids))
        }
        _ => Ok(None),
    }
}

/// Under record capture, publish this update's disk successor
/// overlays into the handle's seeded map — WITHOUT writing patch
/// files or pointers — so the next inner update of the same
/// statement scans against this statement's predecessor chain.
/// Without it, a later same-partition update builds its successor
/// from the pre-statement overlay and, at flush, overwrites every
/// earlier same-partition update in the batch (only the last
/// conflicting row per partition would persist). Undo entries are
/// recorded first; capture discard / pre-log flush abort restores
/// them, and the flush's apply republishes the same states from
/// the durable records. No-op when capture is inactive.
pub(super) fn publish_captured_successors(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    staged: &[StagedUpdate],
    txid: u64,
) -> Result<()> {
    if !super::super::keyed::capture_active() {
        return Ok(());
    }
    use crate::partition::{
        encode_updated_patches, UpdatedColumnPatch, UpdatedPointer, UpdatedState,
    };
    let schema = handle.schema().to_vec();
    let mut targets: Vec<(crate::types::Date, Arc<UpdatedState>)> =
        Vec::with_capacity(staged.len());
    for s in staged {
        let mut patches: Vec<UpdatedColumnPatch> = Vec::with_capacity(s.successor.len());
        for (col_idx, positions, values) in &s.successor {
            let def = &schema[*col_idx];
            // Replicated engines: NEVER intern live here. This runs
            // under record capture, where `pipeline_submit` buffers
            // the entries and returns a dummy Ok(0) — `propose_blocking`
            // has NOT proposed or applied anything yet (the flush
            // proposes the whole batch later), so a live intern here
            // assigns dictionary ids ahead of the batch's log
            // position. A concurrent new-symbol write logging in
            // between capture and flush would then take the next id
            // on the leader but an earlier id on followers (which
            // intern the batch strings only at flush apply, in log
            // order) — the same dictionary divergence that fences
            // COMPRESS. Encode the seeded cells through a detached
            // overlay snapshot instead: strings already live keep
            // their live ids; new strings get overlay ids that are
            // meaningful only for this in-capture seeded state,
            // which the flush's apply republishes from the durable
            // records with real ids. (Standalone engines intern
            // live: single node, capture order == apply order.)
            let symbol_ids = if engine.replication().is_some() {
                match values {
                    ColumnData::SymbolStr(strings) => {
                        let extra: Vec<String> = strings.iter().flatten().cloned().collect();
                        // ONE statement-wide append-only overlay for
                        // the whole capture frame: the next inner
                        // update decodes
                        // this seeded patch through the identical
                        // snapshot, so tagged ids keep their meaning
                        // across inner updates. Falls back to a
                        // one-shot overlay only if capture state is
                        // somehow absent (publish is capture-only).
                        let snap = if super::super::keyed::capture_active() {
                            super::super::keyed::capture_overlay_intern(engine, &extra)
                        } else {
                            engine.symbol_snapshot_with_overlay(&extra)
                        };
                        let mut ids = Vec::with_capacity(strings.len());
                        for s in strings {
                            match s {
                                Some(text) => ids.push(snap.resolve(text).ok_or_else(|| {
                                    Error::InvalidSymbol(format!(
                                        "overlay snapshot failed to resolve successor symbol {text:?}"
                                    ))
                                })?),
                                None => ids.push(SYMBOL_NULL),
                            }
                        }
                        Some(ids)
                    }
                    _ => None,
                }
            } else {
                intern_successor_symbols(engine, def, values)?
            };
            let (width, cells) =
                crate::partition::patch_cells_from_values(def, values, symbol_ids.as_deref())?;
            patches.push(UpdatedColumnPatch::new(
                def.name.clone(),
                width,
                positions.clone(),
                cells,
            ));
        }
        let bytes = encode_updated_patches(&patches);
        let pointer = UpdatedPointer::from_patches(
            txid,
            s.gen_name.clone(),
            s.layout,
            s.snapshot_end as u64,
            &patches,
            &bytes,
        );
        targets.push((
            s.date,
            Arc::new(UpdatedState::from_validated(&pointer, patches)),
        ));
    }
    for (date, _) in &targets {
        let prev = handle.updated_entry(*date);
        super::super::keyed::capture_note_undo(super::super::keyed::CaptureUndo::Updated {
            handle: Arc::clone(handle),
            date: *date,
            prev,
        });
    }
    handle.publish_updated_batch(&targets);
    Ok(())
}

pub(super) fn gc_superseded_update_patches(staged: &[StagedUpdate], txid: u64) {
    for s in staged {
        if let Some(prev_txid) = s.prev_txid {
            if prev_txid != txid {
                // #676: never unlink a payload the live pointer
                // still names (guarded re-read, writer guard held).
                crate::partition::remove_updated_patch_if_unreferenced(&s.part_root, prev_txid);
            }
        }
    }
}
