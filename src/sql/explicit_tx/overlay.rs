use super::*;

/// One partition's staged tombstone successor inside an explicit
/// transaction. `state` is ABSOLUTE (committed predecessor + this
/// transaction's staged deletions), while `base_*` records the
/// committed pointer state the first staged statement read so COMMIT
/// can revalidate that no another writer slipped in.
#[derive(Clone)]
pub(crate) struct DiskDeletedOverlay {
    pub(crate) state: Arc<DeletedState>,
    pub(crate) gen_name: String,
    pub(crate) layout: LayoutDesc,
    pub(crate) base_txid: Option<u64>,
    pub(crate) base_had_bitmap: bool,
}

/// One partition's staged UPDATE successor inside an explicit
/// transaction. `state` holds absolute successor patches over the
/// committed predecessor.
#[derive(Clone)]
pub(crate) struct DiskUpdatedOverlay {
    pub(crate) state: Arc<UpdatedState>,
    pub(crate) gen_name: String,
    pub(crate) layout: LayoutDesc,
    pub(crate) base_txid: Option<u64>,
    /// Absolute typed successor patches `(column name, positions,
    /// values)` carried into the atomic `TxDmlCommit` WAL record.
    pub(crate) typed: Vec<(String, Vec<u32>, ColumnData)>,
}

/// All staged disk DML for one table in an explicit transaction.
/// Sparse: only partitions touched by this transaction carry an
/// entry; tombstones are bitmaps (rows/8) and updates sparse patches,
/// never a copy of the table.
#[derive(Clone, Default)]
pub(crate) struct DiskTableOverlay {
    pub(crate) schema_version: u64,
    pub(crate) deleted: BTreeMap<Date, DiskDeletedOverlay>,
    pub(crate) updated: BTreeMap<Date, DiskUpdatedOverlay>,
}

pub(crate) struct DiskDeleteStage {
    pub(crate) date: Date,
    pub(crate) state: Arc<DeletedState>,
    pub(crate) gen_name: String,
    pub(crate) layout: LayoutDesc,
    pub(crate) base_txid: Option<u64>,
    pub(crate) base_had_bitmap: bool,
}

pub(crate) struct DiskUpdateStage {
    pub(crate) date: Date,
    pub(crate) state: Arc<UpdatedState>,
    pub(crate) gen_name: String,
    pub(crate) layout: LayoutDesc,
    pub(crate) base_txid: Option<u64>,
    pub(crate) typed: Vec<(String, Vec<u32>, ColumnData)>,
}

/// Bounded dirty-position snapshot of one table's disk overlay,
/// extracted for the in-block upsert gate (see
/// [`Engine::explicit_tx_disk_overlay_dirty_current`]).
pub(crate) struct DiskOverlayDirty {
    /// Schema version the overlay successors were staged against
    /// (0 = untracked).
    pub(crate) schema_version: u64,
    /// The dirty set could not be bounded exactly; the caller must
    /// fall back to scan classification.
    pub(crate) overflow: bool,
    /// Per-partition dirty physical row positions, sorted/deduped.
    pub(crate) positions: Vec<(Date, Vec<u32>)>,
}

pub(super) type DiskOverlayMap = Arc<std::sync::Mutex<BTreeMap<String, DiskTableOverlay>>>;

pub(super) fn install_disk_overlay_map(map: Option<DiskOverlayMap>) -> DiskOverlayGuard {
    let prev = DISK_OVERLAY_VIEW.with(|cell| {
        let mut slot = cell.borrow_mut();
        std::mem::replace(&mut *slot, map)
    });
    DiskOverlayGuard { prev }
}

pub(crate) struct DiskOverlayGuard {
    pub(super) prev: Option<DiskOverlayMap>,
}

impl Drop for DiskOverlayGuard {
    fn drop(&mut self) {
        DISK_OVERLAY_VIEW.with(|cell| {
            *cell.borrow_mut() = self.prev.take();
        });
    }
}

/// Staged deleted/updated states for one disk partition.
pub(super) type DiskOverlayStates = (Option<Arc<DeletedState>>, Option<Arc<UpdatedState>>);

/// Resolve the calling statement session's staged disk states for
/// (`table`, `date`), if any. Called on the snapshot path only; cheap
/// thread-local lookup + one short mutex acquisition when the session
/// has staged disk DML.
pub(crate) fn disk_overlay_lookup(table: &str, date: Date) -> Option<DiskOverlayStates> {
    let key = table.to_ascii_lowercase();
    DISK_OVERLAY_VIEW.with(|cell| {
        let slot = cell.borrow();
        let map = slot.as_ref()?;
        let guard = crate::lock(map);
        let table_overlay = guard.get(&key)?;
        let deleted = table_overlay
            .deleted
            .get(&date)
            .map(|d| Arc::clone(&d.state));
        let updated = table_overlay
            .updated
            .get(&date)
            .map(|u| Arc::clone(&u.state));
        if deleted.is_none() && updated.is_none() {
            None
        } else {
            Some((deleted, updated))
        }
    })
}

/// Materialise the live rows of `handle` as they will look after this
/// transaction's disk overlay is applied (materialised tombstones and
/// typed UPDATE patches), but BEFORE this transaction's staged INSERT
/// buffers are added. Used at COMMIT for constraint validation only.
fn tx_dml_effective_disk_rows(
    handle: &TableHandle,
    schema: &[ColumnDef],
    live_symbols: &SymSnapshot,
    staged_symbols: Option<&SymSnapshot>,
    ov: Option<&DiskTableOverlay>,
) -> Result<Vec<Vec<Value>>> {
    let mut dates = handle.list_dates()?;
    if let Some(ov) = ov {
        for &date in ov.deleted.keys().chain(ov.updated.keys()) {
            if !dates.contains(&date) {
                dates.push(date);
            }
        }
        dates.sort_unstable();
        dates.dedup();
    }
    let mut rows = Vec::new();
    for date in dates {
        // No explicit block view is installed here (the session state
        // was already taken by `explicit_tx_commit`), so this snapshot
        // carries the committed predecessor states.
        let snap = handle.disk_snapshot(date)?;
        let mut deleted = snap.deleted.clone();
        let mut updated = snap.updated.clone();
        if let Some(ov) = ov {
            if let Some(d) = ov.deleted.get(&date) {
                deleted = Some(Arc::clone(&d.state));
            }
            if let Some(u) = ov.updated.get(&date) {
                updated = Some(Arc::clone(&u.state));
            }
        }
        let mut part = snap.partition.snapshot_clone(snap.row_count);
        part.set_deleted_state(deleted.clone());
        part.set_updated_state(updated);
        let source = PartitionSource::Disk {
            partition: &part,
            row_count: snap.row_count,
            deleted: deleted.clone(),
        };
        // Dual id-space resolution: cells this session
        // patched carry DETACHED arena ids (or frozen-base ids) in
        // the overlay patch bytes, while untouched committed cells
        // carry LIVE ids — and both spaces start at the same numeric
        // range (`base_len` at BEGIN), so no single snapshot resolves
        // both correctly. Patched cells are overridden with the
        // session's typed successor values (strings verbatim; raw ids
        // resolved through the block snapshot), falling back to
        // resolving the patch bytes through the block snapshot;
        // every other cell resolves through the live dictionary.
        let mut patched_overrides: HashMap<(usize, usize), Value> = HashMap::new();
        let mut patched_cells: std::collections::HashSet<(usize, u32)> =
            std::collections::HashSet::new();
        if let Some(u) = ov.and_then(|o| o.updated.get(&date)) {
            for patch in &u.state.patches {
                if let Some(idx) = schema.iter().position(|d| d.name == patch.name) {
                    for &p in patch.positions.iter() {
                        patched_cells.insert((idx, p));
                    }
                }
            }
            let snap = staged_symbols.unwrap_or(live_symbols);
            for (col_name, positions, values) in &u.typed {
                let Some(idx) = schema.iter().position(|d| d.name == *col_name) else {
                    continue;
                };
                let def = &schema[idx];
                if let Ok(vals) = crate::sql::keyed::column_data_rows(
                    std::slice::from_ref(def),
                    std::slice::from_ref(values),
                    snap,
                ) {
                    for (i, &p) in positions.iter().enumerate() {
                        if let Some(v) = vals.get(i).and_then(|r| r.first()) {
                            patched_overrides.insert((idx, p as usize), v.clone());
                        }
                    }
                }
            }
        }
        let row_count = source.row_count();
        let mut slices = Vec::with_capacity(schema.len());
        for idx in 0..schema.len() {
            slices.push(source.column_slice(schema, idx)?);
        }
        for pos in 0..row_count {
            if deleted.as_ref().is_some_and(|d| d.is_deleted(pos)) {
                continue;
            }
            let mut row = Vec::with_capacity(schema.len());
            for (idx, def) in schema.iter().enumerate() {
                let v = if let Some(ov_val) = patched_overrides.get(&(idx, pos)) {
                    ov_val.clone()
                } else if patched_cells.contains(&(idx, pos as u32)) {
                    match staged_symbols {
                        Some(s) => crate::sql::exec::slice_value_at(slices[idx], pos, s, def),
                        None => {
                            crate::sql::exec::slice_value_at(slices[idx], pos, live_symbols, def)
                        }
                    }
                } else {
                    crate::sql::exec::slice_value_at(slices[idx], pos, live_symbols, def)
                };
                row.push(v);
            }
            rows.push(row);
        }
    }
    Ok(rows)
}

/// Commit-time validation of PRIMARY KEY and UNIQUE secondary indexes
/// over the post-transaction state (overlay-applied disk rows plus the
/// transaction's staged INSERT rows). Reads never see this intermediate
/// state; any violation fails COMMIT before a WAL record or journal is
/// written, leaving the transaction aborted (PostgreSQL 23505/23502).
pub(super) fn tx_dml_validate_unique(
    engine: &crate::Engine,
    handle: &TableHandle,
    schema: &[ColumnDef],
    live_symbols: &SymSnapshot,
    staged_symbols: Option<&SymSnapshot>,
    staged: Option<&StagedTable>,
    ov: Option<&DiskTableOverlay>,
) -> Result<()> {
    use std::collections::HashSet;

    use crate::sql::indexes;

    let unique_defs: Vec<indexes::IndexDef> = engine
        .indexes_for_table(handle.name())
        .iter()
        .filter(|i| i.def.unique)
        .map(|i| i.def.clone())
        .collect();

    let keyed = handle.is_keyed();
    if !keyed && unique_defs.is_empty() {
        return Ok(());
    }
    let mut staged_rows: Vec<Vec<Value>> = Vec::new();
    if let Some(s) = staged {
        for columns in s.partitions.values() {
            if columns.first().map_or(0, ColumnData::len) == 0 {
                continue;
            }
            staged_rows.extend(crate::sql::keyed::column_data_rows(
                schema,
                columns,
                staged_symbols.unwrap_or(live_symbols),
            )?);
        }
    }
    let staged_rows = staged_rows.as_slice();
    let pk_names = if keyed {
        handle.primary_key().to_vec()
    } else {
        Vec::new()
    };
    let pk_indexes = if keyed {
        handle.primary_key_indexes()
    } else {
        Vec::new()
    };
    if keyed {
        for row in staged_rows {
            for &idx in &pk_indexes {
                if matches!(row.get(idx), Some(Value::Null) | None) {
                    return Err(Error::NotNull(format!(
                        "column {:?} of relation {:?} must not be null (PRIMARY KEY)",
                        schema[idx].name,
                        handle.name()
                    )));
                }
            }
        }
    }

    let has_overlay_deletes = ov.is_some_and(|o| !o.deleted.is_empty());
    let full_pk_needed = keyed
        && !staged_rows.is_empty()
        && (has_overlay_deletes || handle.pk_index().is_overflowed());
    if keyed && !full_pk_needed && !staged_rows.is_empty() {
        let keys: Vec<Vec<u8>> = staged_rows
            .iter()
            .map(|row| crate::sql::keyed::encode_key(row, &pk_indexes))
            .collect();
        handle.pk_index().check_batch(
            &keys,
            handle.name(),
            &pk_names,
            &handle.pk_constraint_name(),
        )?;
    }
    let disk_rows_needed = full_pk_needed || !unique_defs.is_empty();
    if !disk_rows_needed {
        return Ok(());
    }
    let disk_rows = tx_dml_effective_disk_rows(handle, schema, live_symbols, staged_symbols, ov)?;

    if full_pk_needed {
        let mut seen: HashSet<Vec<u8>> =
            HashSet::with_capacity(disk_rows.len() + staged_rows.len());
        for row in &disk_rows {
            if !seen.insert(crate::sql::keyed::encode_key(row, &pk_indexes)) {
                return Err(crate::sql::keyed::unique_violation_named(
                    &handle.pk_constraint_name(),
                    &pk_names,
                ));
            }
        }
        for row in staged_rows {
            if !seen.insert(crate::sql::keyed::encode_key(row, &pk_indexes)) {
                return Err(crate::sql::keyed::unique_violation_named(
                    &handle.pk_constraint_name(),
                    &pk_names,
                ));
            }
        }
    }

    for def in &unique_defs {
        let Some(idxs) = def.column_indexes(schema) else {
            continue;
        };
        let mut seen: HashSet<Vec<u8>> =
            HashSet::with_capacity(disk_rows.len() + staged_rows.len());
        for key in indexes::canonical_keys(&disk_rows, &idxs) {
            if !seen.insert(key) {
                return Err(indexes::unique_violation_index(def));
            }
        }
        for row in staged_rows {
            if indexes::has_null_component(row, &idxs) {
                continue;
            }
            let key = crate::sql::keyed::encode_key(row, &idxs);
            if !seen.insert(key) {
                return Err(indexes::unique_violation_index(def));
            }
        }
    }
    Ok(())
}
