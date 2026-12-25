use super::*;

/// Whether any row staged earlier in this block (plain INSERTs and
/// accepted upsert inserts) carries a proposed arbiter key. Staged
/// rows are invisible to the committed `pk_index`, so a hit — or any
/// staged key cell that cannot be decoded exactly (NULL sentinel,
/// unresolved symbol id, shape mismatch) — forces scan
/// classification against the overlaid live rows. The probe reads
/// only the arbiter columns of the staged buffer, never the
/// committed table, so it stays O(staged rows), not O(table).
pub(super) fn staged_pk_intersects(
    engine: &crate::Engine,
    handle: &TableHandle,
    schema: &[ColumnDef],
    pk_indexes: &[usize],
    proposed_rows: &[Vec<Value>],
    dict: &Arc<SymSnapshot>,
) -> bool {
    if proposed_rows.is_empty() || pk_indexes.is_empty() {
        return false;
    }
    let staged = engine.explicit_tx_staged_columns_current(handle.name());
    if staged.is_empty() {
        return false;
    }
    let mut decoded: Vec<Value> = Vec::with_capacity(pk_indexes.len());
    for cols in staged.values() {
        if cols.len() != schema.len() {
            return true;
        }
        let nrows = cols.first().map_or(0, ColumnData::len);
        if pk_indexes.iter().any(|&idx| cols[idx].len() != nrows) {
            return true;
        }
        for r in 0..nrows {
            decoded.clear();
            for &idx in pk_indexes {
                let v = if schema[idx].ty == ColumnType::Bool {
                    match &cols[idx] {
                        ColumnData::Bool(bytes) => bytes
                            .get(r)
                            .and_then(|b| crate::types::bool_from_stored(*b))
                            .map(Value::Bool)
                            .unwrap_or(Value::Null),
                        _ => Value::Null,
                    }
                } else {
                    super::super::constraints::column_data_value_at(
                        &cols[idx],
                        &schema[idx],
                        r,
                        dict,
                    )
                };
                if matches!(v, Value::Null) {
                    return true;
                }
                decoded.push(v);
            }
            for proposed in proposed_rows {
                if pk_indexes.iter().zip(&decoded).all(|(&idx, v)| {
                    super::super::keyed::values_equal(proposed.get(idx).unwrap_or(&Value::Null), v)
                }) {
                    return true;
                }
            }
        }
    }
    false
}

/// Whether the session's disk overlay (staged tombstones/UPDATE
/// patches from earlier statements in this block) can change the
/// classification of any proposed row — i.e. whether scan
/// classification is required. Returns `true` (= scan) on ANY doubt.
///
/// Invariant: PRIMARY KEY columns are immutable and the committed
/// pk index holds exactly the committed-live keys, so for a
/// proposed key K the pk-index answer differs from the
/// session-visible (overlay-applied) answer only if the committed
/// row carrying K sits at a dirty position: tombstoned (visible
/// answer "no such row", index says conflict) or patched (the
/// fast path's own pre-evaluation fetch goes through the ordinary
/// SELECT executor and already sees patched values, but the gate
/// stays conservative and scans). No other row can carry K, by
/// uniqueness. So when no proposed key's stored row is dirty, the
/// fast path's index classification IS the visible classification,
/// and staged rows are handled separately by
/// [`staged_pk_intersects`]. The dirty positions come from the
/// overlay's absolute successors (see
/// `explicit_tx_disk_overlay_dirty_current`), a superset of this
/// block's touches: over-approximation can only force an
/// unnecessary scan, never a wrong fast answer. Overflow,
/// whole-partition tombstones, PK-column patches, a schema-version
/// mismatch (concurrent ALTER since the overlay staged), an
/// unreadable partition, or an undecodable stored key cell
/// (NULL/unresolved symbol) all return `true`.
pub(super) fn disk_overlay_pk_intersects(
    engine: &crate::Engine,
    handle: &TableHandle,
    schema: &[ColumnDef],
    pk_indexes: &[usize],
    proposed_rows: &[Vec<Value>],
    dict: &Arc<SymSnapshot>,
) -> bool {
    if proposed_rows.is_empty() || pk_indexes.is_empty() {
        return false;
    }
    let pk_names: Vec<String> = pk_indexes.iter().map(|&i| schema[i].name.clone()).collect();
    let Some(dirty) = engine.explicit_tx_disk_overlay_dirty_current(
        handle.name(),
        &pk_names,
        DISK_DIRTY_KEY_LIMIT,
    ) else {
        return false;
    };
    if dirty.overflow {
        return true;
    }
    if dirty.schema_version != 0 && dirty.schema_version != handle.schema_version() {
        return true;
    }
    if dirty.positions.is_empty() {
        return false;
    }
    let mut dirty_keys: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
    let slot_len = pk_indexes.iter().max().map_or(0, |m| m + 1);
    for (date, positions) in &dirty.positions {
        let snap = match handle.disk_snapshot(*date) {
            Ok(s) => s,
            Err(_) => return true,
        };
        let source = PartitionSource::Disk {
            partition: &snap.partition,
            row_count: snap.row_count,
            deleted: None,
        };
        let mut slices: Vec<ColumnSlice<'_>> = Vec::with_capacity(pk_indexes.len());
        for &idx in pk_indexes {
            match source.column_slice(schema, idx) {
                Ok(s) => slices.push(s),
                Err(_) => return true,
            }
        }
        for &pos in positions {
            let mut row: Vec<Value> = vec![Value::Null; slot_len];
            for (slot, &idx) in pk_indexes.iter().enumerate() {
                let v = slice_value_at(slices[slot], pos as usize, dict, &schema[idx]);
                if matches!(v, Value::Null) {
                    return true;
                }
                // `slice_value_at` re-tags temporal cells by typmod
                // (DATE/TIME/TIMESTAMPTZ), but proposed rows decoded
                // by `column_data_rows` always carry plain
                // `Value::Timestamp` — encodings must use the
                // proposed spelling or a dirty TIMESTAMPTZ/DATE/TIME
                // key would never match.
                let v = match v {
                    Value::TimestampTz(ns) | Value::Time(ns) | Value::Date(ns) => {
                        Value::Timestamp(ns)
                    }
                    other => other,
                };
                row[idx] = v;
            }
            dirty_keys.insert(super::super::keyed::encode_key(&row, pk_indexes));
        }
    }
    proposed_rows
        .iter()
        .any(|r| dirty_keys.contains(&super::super::keyed::encode_key(r, pk_indexes)))
}

/// Intersect `range` with `[lo, hi]` epoch bounds via binary search
/// over the (within-slice sorted) timestamp values in `ts[range]`.
pub(super) fn slice_ts_intersect(
    ts: &[i64],
    range: std::ops::Range<usize>,
    lo: Option<i64>,
    hi: Option<i64>,
) -> std::ops::Range<usize> {
    if lo.is_none() && hi.is_none() {
        return range;
    }
    let seg = ts.get(range.clone()).unwrap_or(&[]);
    let base = range.start;
    let start = lo.map_or(0, |v| seg.partition_point(|&t| t < v));
    let end = hi.map_or(seg.len(), |v| seg.partition_point(|&t| t <= v));
    if end < start {
        return base + start..base + start;
    }
    base + start..base + end
}

/// Execute `left UNION [ALL] right` with whole-result
/// `ORDER BY`/`LIMIT` (planned over the unified output columns).
/// Execute a flat query-shape `VALUES` list (H2-1): rows are
/// evaluated one at a time in a plain loop — no recursion over the
/// row count anywhere (planning, evaluation, or drop of the plan,
/// whose rows live in one `Vec`). Each cell is a constant
/// expression (no columns): literals short-circuit, everything else
/// goes through the same subquery rewrite + chunk evaluation a
/// FROM-less `SELECT` uses, over a single empty row.
pub(super) fn execute_values(
    engine: &crate::Engine,
    values: &ValuesPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let names = values.output_names.clone();
    let types = values.output_types.clone();
    let empty = Relation {
        cols: Vec::new(),
        len: 1,
    };
    // B2: charge the materialised result rows against the same
    // per-query budget (the plan charge in `plan_values_query`
    // already counts the plan; plan + result coexist here, so both
    // count toward the peak, conservatively).
    let row_count = values.row_count();
    let result_bytes = (row_count as u64).saturating_mul(
        std::mem::size_of::<Vec<Value>>() as u64
            + (values.width as u64).saturating_mul(std::mem::size_of::<Value>() as u64),
    );
    crate::sql::mem_budget::charge(result_bytes)?;
    let mut rows: Vec<Vec<Value>> = Vec::with_capacity(row_count);
    for ri in 0..row_count {
        if ri & 0x3FFF == 0 {
            stats.check_cancel()?;
        }
        let base = ri * values.width;
        let mut out_row: Vec<Value> = Vec::with_capacity(values.width);
        for ci in 0..values.width {
            let idx = base + ci;
            let value = match &values.exprs[idx] {
                // Literal fast path (B2): the value is already flat.
                None => values.values[idx].clone(),
                Some(expr) => match &**expr {
                    Expr::Literal(v) => v.clone(),
                    _ => {
                        let rewritten = rewrite_expr(engine, expr, dict, now_ns, stats)?;
                        if let Expr::Literal(v) = &rewritten {
                            v.clone()
                        } else {
                            let chunk = relation_chunk(&empty, 0..1, dict_ref, now_ns);
                            eval_expr(&rewritten, &chunk)?.get_value(0, dict_ref)
                        }
                    }
                },
            };
            out_row.push(value);
        }
        rows.push(out_row);
    }

    // B2 fast tail: no ORDER BY — apply OFFSET/LIMIT directly and
    // move rows into columns, instead of materialising an empty
    // key Vec per row, an `Entry` per row, and a clone pass.
    if values.order_by.is_empty() {
        let start = values.offset.min(rows.len());
        let take = match values.limit {
            Some(l) => l,
            None => rows.len().saturating_sub(start),
        };
        let sliced: Vec<Vec<Value>> = rows.into_iter().skip(start).take(take).collect();
        return ResultSet::from_owned_rows(names, &types, sliced);
    }

    // ORDER BY keys over the unified output (same tail as UNION).
    let keys_per_row: Vec<Vec<Value>> = {
        let rel = relation_from_rows(&rows, &types);
        let mut all: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
        let mut start = 0;
        while start < rel.len {
            stats.check_cancel()?;
            let end = (start + CHUNK_ROWS).min(rel.len);
            let chunk = relation_chunk(&rel, start..end, dict_ref, now_ns);
            let mut vecs: Vec<Vector<'_>> = Vec::with_capacity(values.order_by.len());
            for item in &values.order_by {
                vecs.push(eval_expr(&item.expr, &chunk)?);
            }
            for i in 0..chunk.len {
                all.push(vecs.iter().map(|v| v.get_value(i, dict_ref)).collect());
            }
            start = end;
        }
        all
    };

    let mut entries: Vec<Entry> = rows
        .into_iter()
        .zip(keys_per_row)
        .map(|(vals, keys)| Entry { values: vals, keys })
        .collect();
    sort_entries(
        &mut entries,
        &values.order_by,
        dict_ref,
        stats.cancel_token(),
    )?;
    let entries = apply_offset_limit(entries, values.offset, values.limit);
    let out_rows: Vec<Vec<Value>> = entries.into_iter().map(|e| e.values).collect();
    ResultSet::from_owned_rows(names, &types, out_rows)
}

pub(super) fn execute_union(
    engine: &crate::Engine,
    union: &UnionPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    // A `WITH RECURSIVE` body union (`recursive_name` set) is iterated
    // by `execute_recursive_union`: its accumulated rows ride the
    // ordinary union tail below as the left operand (the right operand
    // is empty), with `all` forced so the tail does not re-deduplicate
    // a UNION result the loop already deduplicated.
    let forced_all = union.recursive_name.is_some();
    let all = union.all || forced_all;
    let (left_rs, right_rs) = if let Some(rec_name) = &union.recursive_name {
        let rows = execute_recursive_union(engine, union, rec_name, dict, now_ns, stats)?;
        let names = union.left.output_names();
        let types = union.output_types.clone();
        (
            ResultSet::from_rows(names.clone(), &types, rows)?,
            ResultSet::from_rows(names, &types, Vec::new())?,
        )
    } else {
        (
            execute_query(engine, &union.left, dict, now_ns, stats)?,
            execute_query(engine, &union.right, dict, now_ns, stats)?,
        )
    };
    // UNION ALL without ORDER BY: concat column-wise instead of
    // materialising every cell as a `Value` row and rebuilding the
    // columns (three clones per text/symbol cell on the generic
    // path). Only when operand column kinds already match (or are
    // the symbol/text pair `append_result_columns` reconciles);
    // anything needing numeric unification stays on the generic path.
    if all && union.order_by.is_empty() {
        let compatible = left_rs.columns.len() == right_rs.columns.len()
            && left_rs
                .columns
                .iter()
                .zip(right_rs.columns.iter())
                .all(|(l, r)| {
                    matches!(
                        (l, r),
                        (ResultColumn::Bool(_), ResultColumn::Bool(_))
                            | (ResultColumn::Long(_), ResultColumn::Long(_))
                            | (ResultColumn::Float(_), ResultColumn::Float(_))
                            | (ResultColumn::Timestamp(_), ResultColumn::Timestamp(_))
                            | (ResultColumn::Text(_), ResultColumn::Text(_))
                            | (ResultColumn::Symbol { .. }, ResultColumn::Symbol { .. })
                            | (ResultColumn::Symbol { .. }, ResultColumn::Text(_))
                            | (ResultColumn::Text(_), ResultColumn::Symbol { .. })
                    )
                });
        if compatible {
            stats.check_cancel()?;
            let names = union.left.output_names();
            let mut cols: Vec<ResultColumn> = Vec::new();
            append_result_columns(&mut cols, left_rs.columns)?;
            stats.check_cancel()?;
            append_result_columns(&mut cols, right_rs.columns)?;
            if cols.is_empty() {
                cols = union
                    .output_types
                    .iter()
                    .map(|t| ResultColumn::empty_for_type(*t))
                    .collect();
            }
            if union.offset > 0 || union.limit.is_some() {
                slice_result_columns(&mut cols, union.offset, union.limit);
            }
            let column_oids = wire_oids_for_query(&names, &union.output_types);
            return Ok(ResultSet {
                column_names: names,
                columns: cols,
                column_types: union.output_types.clone(),
                column_oids,
            });
        }
    }
    let mut rows = left_rs.rows();
    rows.extend(right_rs.rows());

    if !all {
        let mut seen: HashSet<Vec<KeyVal>> = HashSet::new();
        let mut deduped: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
        for (ri, row) in rows.into_iter().enumerate() {
            if ri & (CHUNK_ROWS - 1) == 0 {
                stats.check_cancel()?;
            }
            let key: Vec<KeyVal> = row.iter().map(KeyVal::of).collect();
            if seen.insert(key) {
                deduped.push(row);
            }
        }
        rows = deduped;
    }

    let names = union.left.output_names();
    let types = union.output_types.clone();

    // ORDER BY keys over the unified output (evaluated per chunk over
    // a relation built from the operand rows).
    let keys_per_row: Vec<Vec<Value>> = if union.order_by.is_empty() {
        vec![Vec::new(); rows.len()]
    } else {
        let rel = relation_from_rows(&rows, &types);
        let mut all: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
        let mut start = 0;
        while start < rel.len {
            stats.check_cancel()?;
            let end = (start + CHUNK_ROWS).min(rel.len);
            let chunk = relation_chunk(&rel, start..end, dict_ref, now_ns);
            let mut vecs: Vec<Vector<'_>> = Vec::with_capacity(union.order_by.len());
            for item in &union.order_by {
                vecs.push(eval_expr(&item.expr, &chunk)?);
            }
            for i in 0..chunk.len {
                all.push(vecs.iter().map(|v| v.get_value(i, dict_ref)).collect());
            }
            start = end;
        }
        all
    };

    let mut entries: Vec<Entry> = rows
        .into_iter()
        .zip(keys_per_row)
        .map(|(values, keys)| Entry { values, keys })
        .collect();
    sort_entries(
        &mut entries,
        &union.order_by,
        dict_ref,
        stats.cancel_token(),
    )?;
    let entries = apply_offset_limit(entries, union.offset, union.limit);
    let out_rows: Vec<Vec<Value>> = entries.into_iter().map(|e| e.values).collect();
    ResultSet::from_rows(names, &types, out_rows)
}

/// Execute a `WITH RECURSIVE` body union: evaluate the
/// non-recursive term, then repeatedly evaluate the recursive term
/// with its self-reference bound to the working table (the rows the
/// previous iteration produced; for `UNION` (distinct) only rows not
/// already in the accumulated result feed the next round, which is
/// what makes cyclic graph walks terminate). Rows are returned in
/// iteration order, normalised to the union's output types; the
/// caller's union tail applies any outer ORDER BY/LIMIT.
fn execute_recursive_union(
    engine: &crate::Engine,
    union: &UnionPlan,
    rec_name: &str,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Vec<Vec<Value>>> {
    let names = union.left.output_names();
    let types = union.output_types.clone();
    let first = execute_query(engine, &union.left, dict, now_ns, stats)?;
    let mut result_rows = ResultSet::from_rows(names.clone(), &types, first.rows())?.rows();
    let mut seen: HashSet<Vec<KeyVal>> = HashSet::new();
    if !union.all {
        let mut deduped: Vec<Vec<Value>> = Vec::with_capacity(result_rows.len());
        for row in result_rows {
            if seen.insert(row.iter().map(KeyVal::of).collect()) {
                deduped.push(row);
            }
        }
        result_rows = deduped;
    }
    let mut working = result_rows.clone();
    let cap = max_recursive_iterations();
    let mut iterations = 0usize;
    while !working.is_empty() {
        if iterations >= cap {
            return Err(Error::StackDepthExceeded(format!(
                "WITH RECURSIVE exceeded the iteration limit of {cap} iterations \
                 (set ESUYO_MAX_RECURSIVE_ITERATIONS to raise it)"
            )));
        }
        iterations += 1;
        stats.check_cancel()?;
        let term = rewrite_recursive_ref(&union.right, rec_name, &names, &types, &working);
        let rs = execute_query(engine, &term, dict, now_ns, stats)?;
        let mut new_rows = ResultSet::from_rows(names.clone(), &types, rs.rows())?.rows();
        if !union.all {
            new_rows.retain(|row| seen.insert(row.iter().map(KeyVal::of).collect()));
        }
        if new_rows.is_empty() {
            break;
        }
        result_rows.extend(new_rows.iter().cloned());
        if result_rows.len() > MAX_RECURSIVE_ROWS {
            return Err(Error::StackDepthExceeded(format!(
                "WITH RECURSIVE produced more than {MAX_RECURSIVE_ROWS} rows"
            )));
        }
        working = new_rows;
    }
    Ok(result_rows)
}

/// Execute `left INTERSECT [ALL] right` / `left EXCEPT [ALL] right`.
///
/// Rows are normalised to the unified output types first (the same
/// `ResultSet::from_rows` round-trip `UNION` uses), then combined
/// with multiset semantics: the `ALL` forms keep
/// `min(left_count, right_count)` copies for INTERSECT and
/// `left_count - right_count` (floored at 0) for EXCEPT; the
/// `DISTINCT` forms deduplicate the left side and test membership
/// in the right side. Whole-result ORDER BY/LIMIT then applies
/// exactly as in [`execute_union`].
pub(super) fn execute_setop(
    engine: &crate::Engine,
    setop: &SetOpPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let names = setop.left.output_names();
    let types = setop.output_types.clone();
    let left_rs = execute_query(engine, &setop.left, dict, now_ns, stats)?;
    let right_rs = execute_query(engine, &setop.right, dict, now_ns, stats)?;
    let left_rows = ResultSet::from_rows(names.clone(), &types, left_rs.rows())?.rows();
    let right_rows = ResultSet::from_rows(names.clone(), &types, right_rs.rows())?.rows();
    stats.check_cancel()?;

    let key_of = |row: &[Value]| -> Vec<KeyVal> { row.iter().map(KeyVal::of).collect() };
    let mut rows: Vec<Vec<Value>> = Vec::new();
    if setop.all {
        let mut counts: std::collections::HashMap<Vec<KeyVal>, usize> =
            std::collections::HashMap::new();
        for r in &right_rows {
            *counts.entry(key_of(r)).or_insert(0) += 1;
        }
        for (i, row) in left_rows.into_iter().enumerate() {
            if i & (CHUNK_ROWS - 1) == 0 {
                stats.check_cancel()?;
            }
            let key = key_of(&row);
            let available = counts.get_mut(&key);
            match setop.op {
                SetOpKind::Intersect => {
                    if let Some(c) = available {
                        if *c > 0 {
                            *c -= 1;
                            rows.push(row);
                        }
                    }
                }
                SetOpKind::Except => {
                    if let Some(c) = available {
                        if *c > 0 {
                            *c -= 1;
                            continue;
                        }
                    }
                    rows.push(row);
                }
            }
        }
    } else {
        let right_keys: HashSet<Vec<KeyVal>> = right_rows.iter().map(|r| key_of(r)).collect();
        let mut seen: HashSet<Vec<KeyVal>> = HashSet::new();
        for (i, row) in left_rows.into_iter().enumerate() {
            if i & (CHUNK_ROWS - 1) == 0 {
                stats.check_cancel()?;
            }
            let key = key_of(&row);
            if !seen.insert(key.clone()) {
                continue;
            }
            let keep = match setop.op {
                SetOpKind::Intersect => right_keys.contains(&key),
                SetOpKind::Except => !right_keys.contains(&key),
            };
            if keep {
                rows.push(row);
            }
        }
    }

    // ORDER BY keys over the unified output (same tail as UNION).
    let keys_per_row: Vec<Vec<Value>> = if setop.order_by.is_empty() {
        vec![Vec::new(); rows.len()]
    } else {
        let rel = relation_from_rows(&rows, &types);
        let mut all: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
        let mut start = 0;
        while start < rel.len {
            stats.check_cancel()?;
            let end = (start + CHUNK_ROWS).min(rel.len);
            let chunk = relation_chunk(&rel, start..end, dict_ref, now_ns);
            let mut vecs: Vec<Vector<'_>> = Vec::with_capacity(setop.order_by.len());
            for item in &setop.order_by {
                vecs.push(eval_expr(&item.expr, &chunk)?);
            }
            for i in 0..chunk.len {
                all.push(vecs.iter().map(|v| v.get_value(i, dict_ref)).collect());
            }
            start = end;
        }
        all
    };

    let mut entries: Vec<Entry> = rows
        .into_iter()
        .zip(keys_per_row)
        .map(|(values, keys)| Entry { values, keys })
        .collect();
    sort_entries(
        &mut entries,
        &setop.order_by,
        dict_ref,
        stats.cancel_token(),
    )?;
    let entries = apply_offset_limit(entries, setop.offset, setop.limit);
    let out_rows: Vec<Vec<Value>> = entries.into_iter().map(|e| e.values).collect();
    ResultSet::from_rows(names, &types, out_rows)
}
