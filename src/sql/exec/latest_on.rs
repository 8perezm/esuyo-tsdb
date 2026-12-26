use super::*;

pub(super) fn execute_latest_on(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    if plan.table.is_some() && plan.source.is_none() {
        if let Some(rs) = try_latest_on_fast(engine, plan, dict, now_ns, stats)? {
            return Ok(rs);
        }
    }
    let latest = plan
        .latest_on
        .clone()
        .ok_or_else(|| internal_err("LATEST ON plan missing"))?;
    let rel = materialize_base_relation(engine, plan, dict, now_ns, stats)?;
    let cell = |ci: usize, i: usize| -> Value {
        match rel.cols.get(ci) {
            Some(c) => relcol_get_value(c, i, dict_ref),
            None => Value::Null,
        }
    };
    let mut best: HashMap<Vec<KeyVal>, (i64, usize)> = HashMap::new();
    for i in 0..rel.len {
        if i & (CHUNK_ROWS - 1) == 0 {
            stats.check_cancel()?;
        }
        let ts = match rel.cols.get(latest.ts_idx) {
            Some(RelCol::Timestamp(v)) => v.get(i).copied().unwrap_or(i64::MIN),
            Some(_) => value_to_ts(&cell(latest.ts_idx, i)).unwrap_or(i64::MIN),
            None => i64::MIN,
        };
        let key: Vec<KeyVal> = latest
            .key_cols
            .iter()
            .map(|&ci| asof_key_val(&cell(ci, i)))
            .collect();
        match best.get(&key) {
            Some(&(bts, _)) if ts < bts => {}
            _ => {
                best.insert(key, (ts, i));
            }
        }
    }
    let mut selected: Vec<usize> = best.values().map(|&(_, i)| i).collect();
    selected.sort_unstable();
    let opt: Vec<Option<usize>> = selected.iter().map(|&i| Some(i)).collect();
    let sub = Relation {
        len: selected.len(),
        cols: rel.cols.iter().map(|c| c.gather(&opt)).collect(),
    };
    let mut out = plan.clone();
    out.where_expr = None;
    out.latest_on = None;
    run_plan_over_relation(&out, &sub, dict, now_ns, stats.cancel_token())
}

/// Winning `(ts, row)` per group key for `latest_on_candidates`.
type LatestWinners = HashMap<Vec<KeyVal>, (usize, usize)>;

/// Per-symbol candidate seek for `LATEST ON` (Phase 7a B4): for a
/// single symbol key, take each symbol's last row directly — the
/// tail of its parted slice (clustered partitions) or the last
/// grouped-index position (ts-sorted partitions) — walking backwards
/// only while the `WHERE` mask rejects candidates. Winners merge
/// across partitions by `(ts, partition, position)`, matching the
/// generic executor's replace-on-`>=` semantics. Any unseekable
/// partition (unsorted tail, missing index, key != cluster column
/// on a parted partition) declines the whole path (`Ok(None)`, stats
/// are restored by the caller) so the generic scan stays correct.
fn latest_on_candidates(
    handle: &TableHandle,
    plan: &SelectPlan,
    latest: &super::super::plan::LatestPlan,
    dict_ref: &SymSnapshot,
    now_ns: i64,
    sources: &[PartitionSource<'_>],
    src_dates: &[Date],
    disk_parts: &[Arc<crate::Partition>],
    mem_guard: &Option<
        std::sync::RwLockReadGuard<'_, BTreeMap<Date, Vec<super::super::catalog::MemColumn>>>,
    >,
    pruning: &Pruning,
    stats: &mut ExecStats,
) -> Result<Option<LatestWinners>> {
    if latest.key_cols.len() != 1 {
        return Ok(None);
    }
    let kidx = latest.key_cols[0];
    let is_symbol = plan
        .schema
        .get(kidx)
        .map(|c| c.ty == ColumnType::Symbol)
        .unwrap_or(false);
    if !is_symbol {
        return Ok(None);
    }
    let col_name = plan.schema[kidx].name.clone();
    let conjuncts = where_conjuncts(plan);
    let sym_filter: Option<Vec<u32>> =
        match grouped_symbol_ids(&conjuncts, &plan.schema, dict_ref, now_ns) {
            Some((gcol, _, ids)) if gcol == kidx => Some(ids),
            _ => None,
        };
    // Tombstones no longer decline the candidate seeks: the
    // no-WHERE arms below walk backwards past deleted rows, and the
    // WHERE arms evaluate masks that already AND the tombstone
    // bitmap (§10.2).
    //
    // UPDATE overlays are different: a patched symbol/ts column
    // makes the persisted parted/grouped indexes (and the sorted
    // flag) describe the pre-update layout, so any disk partition
    // whose overlay patches the key or timestamp column declines
    // the candidate path wholesale. Patches to other columns keep
    // the indexes valid, and the winner rows are read back through
    // `column_slice`, which applies those patches.
    let ts_name = plan
        .schema
        .get(latest.ts_idx)
        .map(|c| c.name.clone())
        .unwrap_or_default();
    for source in sources {
        if let PartitionSource::Disk { partition, .. } = source {
            if let Some(state) = partition.updated_state() {
                if state.patches_column(&col_name) || state.patches_column(&ts_name) {
                    return Ok(None);
                }
            }
        }
    }
    // slot (symbol id, None = NULL) -> (ts, source idx, pos)
    let mut best: HashMap<Option<u32>, (i64, usize, usize)> = HashMap::new();
    let consider = |best: &mut HashMap<Option<u32>, (i64, usize, usize)>,
                    slot: Option<u32>,
                    ts: i64,
                    sidx: usize,
                    pos: usize| {
        let cand = (ts, sidx, pos);
        match best.get(&slot) {
            Some(&cur) if cur >= cand => {}
            _ => {
                best.insert(slot, cand);
            }
        }
    };
    let mut examined: u64 = 0;

    for (sidx, (source, date)) in sources.iter().zip(src_dates.iter()).enumerate() {
        stats.check_cancel()?;
        let rows = source.row_count();
        if rows == 0 {
            continue;
        }
        let ts_all: &[i64] = match source.column_slice(&plan.schema, latest.ts_idx) {
            Ok(ColumnSlice::Timestamp(v)) => v,
            _ => return Ok(None),
        };

        // --- Parted (clustered) slice seek ---
        if let Some((pcol, pi)) = source_parted(handle, *date, &plan.schema, source) {
            if pcol != kidx || pi.body_rows() > rows {
                return Ok(None); // wrong key / stale index: generic fallback
            }
            let body_rows = pi.body_rows();
            let slots: Vec<Option<u32>> = match &sym_filter {
                Some(ids) => ids.iter().map(|&id| Some(id)).collect(),
                None => {
                    let mut v: Vec<Option<u32>> = (0..pi.num_symbols() as u32).map(Some).collect();
                    if !pi.null_slice().is_empty() {
                        v.push(None);
                    }
                    v
                }
            };
            slots.par_iter().for_each(|&slot| {
                let range = match slot {
                    Some(id) => pi.slice(id),
                    None => pi.null_slice(),
                };
                if let Some(last) = range.end.checked_sub(1) {
                    if last >= range.start {
                        touch_slice_at(&ColumnSlice::Timestamp(ts_all), last);
                    }
                }
            });
            for slot in slots {
                stats.check_cancel()?;
                let full = match slot {
                    Some(id) => pi.slice(id),
                    None => pi.null_slice(),
                };
                let range = slice_ts_intersect(ts_all, full, pruning.lo, pruning.hi);
                if range.is_empty() {
                    continue;
                }
                // Seek backwards blockwise (contiguous slice).
                let mut end = range.end;
                let mut found_pos: Option<usize> = None;
                while end > range.start && found_pos.is_none() {
                    stats.check_cancel()?;
                    if plan.where_expr.is_none() {
                        // Walk backwards past tombstoned rows (§10.2):
                        // the slice tail is the max-ts row only among
                        // live rows.
                        let deleted = source.deleted_state();
                        let mut p = end;
                        while p > range.start {
                            p -= 1;
                            examined += 1;
                            if !deleted.is_some_and(|d| d.is_deleted(p)) {
                                found_pos = Some(p);
                                break;
                            }
                        }
                        break;
                    }
                    let block_start = end.saturating_sub(1024).max(range.start);
                    examined += (end - block_start) as u64;
                    let chunk = make_chunk(plan, source, block_start..end, dict_ref, now_ns)?;
                    let mask = where_mask(plan.where_expr.as_ref(), &chunk)?;
                    for i in (0..chunk.len).rev() {
                        if mask.get(i).copied().unwrap_or(false) {
                            found_pos = Some(block_start + i);
                            break;
                        }
                    }
                    end = block_start;
                }
                if let Some(pos) = found_pos {
                    let ts = ts_all.get(pos).copied().unwrap_or(i64::MIN);
                    consider(&mut best, slot, ts, sidx, pos);
                }
            }
            // Unsealed tail: rows appended after sealing sit past the
            // clustered body the parted slices describe. Scan them
            // generically (tombstone- and mask-aware, ts-window
            // pruned) and fold them into the same winners.
            if body_rows < rows {
                let syms: &[u32] = match source.column_slice(&plan.schema, kidx)? {
                    ColumnSlice::Symbol(v) => v,
                    _ => return Ok(None),
                };
                let tail_slot = |pos: usize| -> Option<u32> {
                    match syms.get(pos).copied().unwrap_or(SYMBOL_NULL) {
                        SYMBOL_NULL => None,
                        id => Some(id),
                    }
                };
                let in_window = |ts: i64| {
                    !pruning.lo.is_some_and(|lo| ts < lo) && !pruning.hi.is_some_and(|hi| ts > hi)
                };
                if plan.where_expr.is_none() {
                    let deleted = source.deleted_state();
                    for pos in body_rows..rows {
                        examined += 1;
                        if deleted.is_some_and(|d| d.is_deleted(pos)) {
                            continue;
                        }
                        let ts = ts_all.get(pos).copied().unwrap_or(i64::MIN);
                        if !in_window(ts) {
                            continue;
                        }
                        let slot = tail_slot(pos);
                        if let Some(ids) = &sym_filter {
                            if !slot.is_some_and(|id| ids.contains(&id)) {
                                continue;
                            }
                        }
                        consider(&mut best, slot, ts, sidx, pos);
                    }
                } else {
                    let mut tstart = body_rows;
                    while tstart < rows {
                        stats.check_cancel()?;
                        let tend = (tstart + 1024).min(rows);
                        examined += (tend - tstart) as u64;
                        let chunk = make_chunk(plan, source, tstart..tend, dict_ref, now_ns)?;
                        let mask = where_mask(plan.where_expr.as_ref(), &chunk)?;
                        for i in 0..chunk.len {
                            if !mask.get(i).copied().unwrap_or(false) {
                                continue;
                            }
                            let pos = tstart + i;
                            let ts = ts_all.get(pos).copied().unwrap_or(i64::MIN);
                            if !in_window(ts) {
                                continue;
                            }
                            consider(&mut best, tail_slot(pos), ts, sidx, pos);
                        }
                        tstart = tend;
                    }
                }
            }
            continue;
        }

        // --- Grouped-index seek on a ts-sorted partition ---
        if !source_ts_sorted(handle, *date, &plan.schema, source, Some(latest.ts_idx)) {
            // Unsealed/unsorted partition with no parted index (e.g.
            // a flat tail partition): scan just this partition
            // generically — tombstone/mask/ts-window aware, same
            // (ts, source, pos) winner rule as the seeks above —
            // instead of declining the seek for every partition.
            let syms: &[u32] = match source.column_slice(&plan.schema, kidx)? {
                ColumnSlice::Symbol(v) => v,
                _ => return Ok(None),
            };
            let slot_of = |pos: usize| -> Option<u32> {
                match syms.get(pos).copied().unwrap_or(SYMBOL_NULL) {
                    SYMBOL_NULL => None,
                    id => Some(id),
                }
            };
            let in_window = |ts: i64| {
                !pruning.lo.is_some_and(|lo| ts < lo) && !pruning.hi.is_some_and(|hi| ts > hi)
            };
            if plan.where_expr.is_none() {
                let deleted = source.deleted_state();
                for pos in 0..rows {
                    examined += 1;
                    if examined & (CHUNK_ROWS as u64 - 1) == 0 {
                        stats.check_cancel()?;
                    }
                    if deleted.is_some_and(|d| d.is_deleted(pos)) {
                        continue;
                    }
                    let ts = ts_all.get(pos).copied().unwrap_or(i64::MIN);
                    if !in_window(ts) {
                        continue;
                    }
                    let slot = slot_of(pos);
                    if let Some(ids) = &sym_filter {
                        if !slot.is_some_and(|id| ids.contains(&id)) {
                            continue;
                        }
                    }
                    consider(&mut best, slot, ts, sidx, pos);
                }
            } else {
                let mut tstart = 0;
                while tstart < rows {
                    stats.check_cancel()?;
                    let tend = (tstart + 1024).min(rows);
                    examined += (tend - tstart) as u64;
                    let chunk = make_chunk(plan, source, tstart..tend, dict_ref, now_ns)?;
                    let mask = where_mask(plan.where_expr.as_ref(), &chunk)?;
                    for i in 0..chunk.len {
                        if !mask.get(i).copied().unwrap_or(false) {
                            continue;
                        }
                        let pos = tstart + i;
                        let ts = ts_all.get(pos).copied().unwrap_or(i64::MIN);
                        if !in_window(ts) {
                            continue;
                        }
                        consider(&mut best, slot_of(pos), ts, sidx, pos);
                    }
                    tstart = tend;
                }
            }
            continue;
        }
        let gi: Arc<crate::attributes::GroupIndex> = if handle.is_in_memory() {
            let Some(guard) = mem_guard.as_ref() else {
                return Ok(None);
            };
            let Some(columns) = guard.get(date) else {
                continue;
            };
            match columns.get(kidx) {
                Some(super::super::catalog::MemColumn::Symbol(symbols)) => {
                    match handle.mem_group_index(*date, kidx, symbols) {
                        Some(g) => g,
                        None => return Ok(None),
                    }
                }
                _ => return Ok(None),
            }
        } else {
            match disk_parts.get(sidx) {
                Some(p) => match p.group_index(&col_name) {
                    Ok(g) => g,
                    Err(_) => return Ok(None),
                },
                None => return Ok(None),
            }
        };
        let slots: Vec<Option<u32>> = match &sym_filter {
            Some(ids) => ids.iter().map(|&id| Some(id)).collect(),
            None => {
                let mut v: Vec<Option<u32>> = (0..gi.num_symbols() as u32)
                    .filter(|&id| gi.count(id) > 0)
                    .map(Some)
                    .collect();
                if !gi.null_positions().is_empty() {
                    v.push(None);
                }
                v
            }
        };
        slots.par_iter().for_each(|&slot| {
            let positions: &[u32] = match slot {
                Some(id) => gi.positions(id),
                None => gi.null_positions(),
            };
            if let Some(&last) = positions.last() {
                touch_slice_at(&ColumnSlice::Timestamp(ts_all), last as usize);
            }
        });
        for slot in slots {
            stats.check_cancel()?;
            let positions: &[u32] = match slot {
                Some(id) => gi.positions(id),
                None => gi.null_positions(),
            };
            if positions.is_empty() {
                continue;
            }
            // Ts window over ascending positions (sorted partition).
            let ts_at = |p: u32| ts_all.get(p as usize).copied().unwrap_or(i64::MIN);
            let lo_idx = pruning
                .lo
                .map_or(0, |v| positions.partition_point(|&p| ts_at(p) < v));
            let hi_idx = pruning.hi.map_or(positions.len(), |v| {
                positions.partition_point(|&p| ts_at(p) <= v)
            });
            if hi_idx <= lo_idx {
                continue;
            }
            // Walk backwards; single-row mask checks (the first
            // candidate almost always passes).
            let mut found_pos: Option<usize> = None;
            for &p in positions[lo_idx..hi_idx].iter().rev() {
                examined += 1;
                if examined & (CHUNK_ROWS as u64 - 1) == 0 {
                    stats.check_cancel()?;
                }
                if plan.where_expr.is_none() {
                    // Skip tombstoned positions (§10.2): the index
                    // still lists them, but a deleted row can never
                    // win. (The WHERE arm's mask ANDs tombstones.)
                    if source
                        .deleted_state()
                        .is_some_and(|d| d.is_deleted(p as usize))
                    {
                        continue;
                    }
                    found_pos = Some(p as usize);
                    break;
                }
                let chunk = make_chunk(plan, source, p as usize..p as usize + 1, dict_ref, now_ns)?;
                let mask = where_mask(plan.where_expr.as_ref(), &chunk)?;
                if mask.first().copied().unwrap_or(false) {
                    found_pos = Some(p as usize);
                    break;
                }
            }
            if let Some(pos) = found_pos {
                consider(&mut best, slot, ts_at(pos as u32), sidx, pos);
            }
        }
    }

    let mut found: HashMap<Vec<KeyVal>, (usize, usize)> = HashMap::with_capacity(best.len());
    for (slot, (_ts, sidx, pos)) in best {
        let value = match slot {
            None => Value::Null,
            Some(id) => match dict_ref.get_str(id) {
                Some(s) => Value::Text(s.to_string()),
                None => Value::Null,
            },
        };
        found.insert(vec![asof_key_val(&value)], (sidx, pos));
    }
    stats.rows_scanned += examined;
    Ok(Some(found))
}

/// Fast path for `LATEST ON` on a single base table with sorted
/// partitions: scan newest→oldest partitions, backward within each,
/// stopping once every key has been found (for a single-symbol key,
/// the expected key set comes from the grouped indexes).
fn try_latest_on_fast(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Option<ResultSet>> {
    if !engine.use_attributes() {
        return Ok(None);
    }
    let Some(table) = &plan.table else {
        return Ok(None);
    };
    let Some(latest) = plan.latest_on.clone() else {
        return Ok(None);
    };
    let handle = match engine.lookup_table(table) {
        Ok(h) => h,
        Err(_) => return Ok(None),
    };
    // Staged rows have no candidate indexes: decline to the
    // generic LATEST ON scan, which includes the overlay.
    if engine.explicit_tx_has_staged_current(handle.name()) {
        return Ok(None);
    }
    if handle.designated_ts_index() != Some(latest.ts_idx) {
        return Ok(None);
    }
    let dict_ref: &SymSnapshot = dict.as_ref();
    let pruning = prune_partitions(plan, Some(latest.ts_idx), dict_ref, now_ns);
    if pruning.unknown_symbol {
        return Ok(None);
    }
    let all_dates = match handle.list_dates() {
        Ok(d) => d,
        Err(_) => return Ok(None),
    };
    stats.partitions_total += all_dates.len();
    let scanned: Vec<Date> = all_dates
        .iter()
        .copied()
        .filter(|date| date_in_pruning(*date, &pruning))
        .collect();

    let mem_guard: Option<
        std::sync::RwLockReadGuard<'_, BTreeMap<Date, Vec<super::super::catalog::MemColumn>>>,
    >;
    let mut disk_parts: Vec<Arc<crate::Partition>> = Vec::new();
    let mut disk_rows: Vec<usize> = Vec::new();
    let mut sources: Vec<PartitionSource<'_>> = Vec::new();
    let mut src_dates: Vec<Date> = Vec::new();
    if handle.is_in_memory() {
        mem_guard = handle.mem_guard();
        let Some(guard) = &mem_guard else {
            return Ok(None);
        };
        for date in &scanned {
            if let Some(columns) = guard.get(date) {
                let rc = columns
                    .first()
                    .map_or(0, super::super::catalog::MemColumn::len);
                sources.push(PartitionSource::Mem {
                    columns,
                    row_count: rc,
                });
                src_dates.push(*date);
            }
        }
    } else {
        mem_guard = None;
        for snap in handle.disk_snapshots_grouped(&scanned) {
            match snap {
                Ok(snap) => {
                    disk_rows.push(snap.row_count);
                    disk_parts.push(snap.partition);
                }
                Err(_) => return Ok(None),
            }
        }
        for ((part, &rc), date) in disk_parts.iter().zip(disk_rows.iter()).zip(scanned.iter()) {
            sources.push(PartitionSource::Disk {
                partition: part.as_ref(),
                row_count: rc,
                deleted: part.deleted_state().cloned(),
            });
            src_dates.push(*date);
        }
    }

    // Per-symbol candidate seek (B4): parted slice tails / grouped
    // index last positions, no symbol-history scan. Declines
    // (`None`) on any unseekable partition -> backward scan below
    // (sorted partitions) or the generic executor.
    {
        let saved_rows_scanned = stats.rows_scanned;
        let candidate = latest_on_candidates(
            &handle,
            plan,
            &latest,
            dict_ref,
            now_ns,
            &sources,
            &src_dates,
            &disk_parts,
            &mem_guard,
            &pruning,
            stats,
        )?;
        if let Some(candidate_found) = candidate {
            stats.partitions_scanned += sources.len();
            let mut selected: Vec<(usize, usize)> = candidate_found.values().copied().collect();
            selected.sort_unstable();
            {
                let mut gi = 0;
                while gi < selected.len() {
                    let sidx = selected[gi].0;
                    let mut gj = gi + 1;
                    while gj < selected.len() && selected[gj].0 == sidx {
                        gj += 1;
                    }
                    let group = &selected[gi..gj];
                    for &j in &plan.referenced_columns {
                        if let Ok(slice) = sources[sidx].column_slice(&plan.schema, j) {
                            group
                                .par_iter()
                                .for_each(|&(_, pos)| touch_slice_at(&slice, pos));
                        }
                    }
                    gi = gj;
                }
            }
            let types: Vec<SqlType> = plan.schema.iter().map(SqlType::from_column_def).collect();
            let mut rel = Relation::empty_with_types(&types);
            for (sidx, pos) in &selected {
                for (j, col) in rel.cols.iter_mut().enumerate() {
                    if plan.referenced_columns.contains(&j) {
                        let slice = sources[*sidx].column_slice(&plan.schema, j)?;
                        push_slice_at(col, &slice, *pos);
                    } else {
                        col.extend_nulls(1);
                    }
                }
                rel.len += 1;
            }
            let mut out = plan.clone();
            out.where_expr = None;
            out.latest_on = None;
            return Ok(Some(run_plan_over_relation(
                &out,
                &rel,
                dict,
                now_ns,
                stats.cancel_token(),
            )?));
        }
        stats.rows_scanned = saved_rows_scanned;
    }

    // Sorted check on every scanned partition.
    let ts_name = plan
        .schema
        .get(latest.ts_idx)
        .map(|c| c.name.clone())
        .unwrap_or_default();
    for (idx, date) in src_dates.iter().enumerate() {
        let sorted = if handle.is_in_memory() {
            handle.mem_sorted_flag(*date)
        } else {
            disk_parts
                .get(idx)
                .map(|p| p.sorted_attr(&ts_name).unwrap_or(false))
                .unwrap_or(false)
        };
        if !sorted {
            return Ok(None);
        }
        // An UPDATE overlay patching the timestamp or a key column
        // invalidates both the sorted flag and any index-derived
        // expectations below; the backward scan would stop at the
        // wrong row. Decline to the generic LATEST ON executor,
        // which materialises through the patched columns.
        if !handle.is_in_memory() {
            if let Some(state) = disk_parts.get(idx).and_then(|p| p.updated_state()) {
                let key_patched = latest.key_cols.iter().any(|&ci| {
                    plan.schema
                        .get(ci)
                        .is_some_and(|c| state.patches_column(&c.name))
                });
                if key_patched || state.patches_column(&ts_name) {
                    return Ok(None);
                }
            }
        }
    }

    // Expected key count (single symbol key via grouped indexes).
    let expected: Option<usize> = if latest.key_cols.is_empty() {
        Some(1)
    } else if latest.key_cols.len() == 1 {
        let kidx = latest.key_cols[0];
        let is_symbol = plan
            .schema
            .get(kidx)
            .map(|c| c.ty == ColumnType::Symbol)
            .unwrap_or(false);
        if !is_symbol {
            None
        } else {
            let col_name = plan.schema[kidx].name.clone();
            let mut syms: std::collections::HashSet<u32> = std::collections::HashSet::new();
            let mut has_null = false;
            let mut ok = true;
            for (idx, date) in src_dates.iter().enumerate() {
                let gi = if handle.is_in_memory() {
                    let Some(guard) = &mem_guard else {
                        ok = false;
                        break;
                    };
                    let Some(columns) = guard.get(date) else {
                        continue;
                    };
                    match columns.get(kidx) {
                        Some(super::super::catalog::MemColumn::Symbol(symbols)) => {
                            handle.mem_group_index(*date, kidx, symbols)
                        }
                        _ => None,
                    }
                } else {
                    match disk_parts.get(idx) {
                        Some(p) => p.group_index(&col_name).ok(),
                        None => None,
                    }
                };
                match gi {
                    Some(gi) => {
                        for s in 0..gi.num_symbols() {
                            if gi.count(s as u32) > 0 {
                                syms.insert(s as u32);
                            }
                        }
                        if !gi.null_positions().is_empty() {
                            has_null = true;
                        }
                    }
                    None => {
                        ok = false;
                        break;
                    }
                }
            }
            if ok {
                Some(syms.len() + usize::from(has_null))
            } else {
                None
            }
        }
    } else {
        None
    };

    let ts_expr = Expr::Column {
        idx: latest.ts_idx,
        name: ts_name.clone(),
        ty: SqlType::Timestamp,
    };
    let key_exprs: Vec<Expr> = latest
        .key_cols
        .iter()
        .map(|&ci| Expr::Column {
            idx: ci,
            name: plan
                .columns
                .get(ci)
                .map(|c| c.name.clone())
                .unwrap_or_default(),
            ty: plan.columns.get(ci).map(|c| c.ty).unwrap_or(SqlType::Null),
        })
        .collect();

    let mut found: HashMap<Vec<KeyVal>, (usize, usize)> = HashMap::new();
    let mut visited: usize = 0;
    let mut examined: u64 = 0;
    'scan: for sidx in (0..sources.len()).rev() {
        visited += 1;
        stats.check_cancel()?;
        let rows = sources[sidx].row_count();
        let mut chunk_end = rows;
        while chunk_end > 0 {
            stats.check_cancel()?;
            let chunk_start = chunk_end.saturating_sub(CHUNK_ROWS);
            let range = chunk_start..chunk_end;
            let chunk = make_chunk(plan, &sources[sidx], range.clone(), dict_ref, now_ns)?;
            examined += chunk.len as u64;
            let mask = where_mask(plan.where_expr.as_ref(), &chunk)?;
            let key_vecs: Vec<Vector<'_>> = key_exprs
                .iter()
                .map(|e| eval_expr(e, &chunk))
                .collect::<Result<Vec<_>>>()?;
            let _ = eval_expr(&ts_expr, &chunk)?;
            for i in (0..chunk.len).rev() {
                if !mask[i] {
                    continue;
                }
                let key: Vec<KeyVal> = key_vecs
                    .iter()
                    .map(|v| asof_key_val(&v.get_value(i, dict_ref)))
                    .collect();
                if let std::collections::hash_map::Entry::Vacant(entry) = found.entry(key) {
                    entry.insert((sidx, range.start + i));
                    if let Some(exp) = expected {
                        if found.len() >= exp {
                            break 'scan;
                        }
                    }
                }
            }
            chunk_end = chunk_start;
        }
    }
    stats.partitions_scanned += visited;
    stats.rows_scanned += examined;

    let mut selected: Vec<(usize, usize)> = found.values().copied().collect();
    selected.sort_unstable();
    let types: Vec<SqlType> = plan.schema.iter().map(SqlType::from_column_def).collect();
    let mut rel = Relation::empty_with_types(&types);
    for (sidx, pos) in &selected {
        for (j, col) in rel.cols.iter_mut().enumerate() {
            if plan.referenced_columns.contains(&j) {
                let slice = sources[*sidx].column_slice(&plan.schema, j)?;
                push_slice_at(col, &slice, *pos);
            } else {
                col.extend_nulls(1);
            }
        }
        rel.len += 1;
    }
    let mut out = plan.clone();
    out.where_expr = None;
    out.latest_on = None;
    Ok(Some(run_plan_over_relation(
        &out,
        &rel,
        dict,
        now_ns,
        stats.cancel_token(),
    )?))
}
