use super::*;

pub(super) fn finalize_agg(
    state: &AggState,
    def: &AggregateDef,
    dict: &SymSnapshot,
) -> Result<Value> {
    Ok(match &state.kind {
        AggKind::Count(n) => Value::Long(i64::try_from(*n).unwrap_or(i64::MAX)),
        AggKind::SumLong(sum, n) => {
            if *n == 0 {
                Value::Null
            } else if matches!(def.ty, SqlType::Numeric(_)) {
                // sum(bigint) → numeric (§11.4).
                Value::Numeric(Decimal::from_i128(*sum))
            } else {
                Value::Long(
                    i64::try_from(*sum)
                        .map_err(|_| Error::Overflow("sum overflowed i64".into()))?,
                )
            }
        }
        AggKind::SumDecimal(sum, n) => {
            if *n == 0 {
                Value::Null
            } else {
                Value::Numeric(sum.clone())
            }
        }
        AggKind::AvgDecimal(sum, n) => {
            if *n == 0 {
                Value::Null
            } else {
                Value::Numeric(sum.div(&Decimal::from_i64(*n as i64))?)
            }
        }
        AggKind::SumFloat(sum, n) => {
            if *n == 0 {
                Value::Null
            } else {
                float_value(sum.total())
            }
        }
        AggKind::AvgLong(sum, n) => {
            if *n == 0 {
                Value::Null
            } else if matches!(def.ty, SqlType::Numeric(_)) {
                // avg(integer family) → exact numeric (§11.4).
                Value::Numeric(Decimal::from_i128(*sum).div(&Decimal::from_i64(*n as i64))?)
            } else {
                float_value(*sum as f64 / *n as f64)
            }
        }
        AggKind::AvgFloat(sum, n) => {
            if *n == 0 {
                Value::Null
            } else {
                float_value(sum.total() / *n as f64)
            }
        }
        AggKind::MinMax(best, _) => best.clone().unwrap_or(Value::Null),
        AggKind::First(slot) | AggKind::Last(slot) => {
            slot.as_ref().map_or(Value::Null, |f| f.value.clone())
        }
        AggKind::Welford {
            n,
            mean: _,
            m2,
            sum_x: _,
            nonfinite,
            overflow,
            sample,
            sqrt,
            ..
        } => {
            let denom = if *sample { (*n).saturating_sub(1) } else { *n };
            if *n == 0 || denom == 0 {
                Value::Null
            } else {
                welford_finalize(*m2, denom, *nonfinite, *overflow, *sqrt)?
            }
        }
        AggKind::DistinctValues(values) => {
            // Fold the deduplicated values through the plain
            // accumulator (`seen: None`: already deduplicated) so the
            // result — typed sum domain, avg division scale, Welford
            // state — matches the non-distinct aggregate exactly.
            let mut tmp = AggState {
                kind: plain_accum_kind(def),
                seen: None,
            };
            for v in values {
                update_agg(&mut tmp, def, &[Some(v)], &[], dict, None)?;
            }
            finalize_agg(&tmp, def, dict)?
        }
        AggKind::Median(values) => median_value(values, dict)?,
        AggKind::Financial(st) => st.finalize(dict)?,
        AggKind::Ext(st) => {
            let AggFunc::Ext(ext) = def.func else {
                return Err(internal_err("extension aggregate state kind mismatch"));
            };
            st.finalize(ext, def, dict)?
        }
        AggKind::List(values) => {
            if values.is_empty() {
                Value::Null
            } else {
                let mut items = values.clone();
                sort_collected(&mut items, &def.order_by, dict);
                let vals: Vec<Value> = items.into_iter().map(|(v, _)| v).collect();
                // Element rendering follows the *planned* element
                // type: temporal values arrive type-erased as
                // Value::Timestamp, so DATE/TIME/TIMESTAMPTZ elements
                // must be formatted by their declared type (session
                // zone for TIMESTAMPTZ), as PostgreSQL does.
                let elem_ty = def.arg.as_ref().map_or(SqlType::Null, |a| a.ty());
                Value::Text(format_pg_array_literal(&vals, elem_ty))
            }
        }
        AggKind::StrList(values, delim) => match delim {
            None => Value::Null,
            Some(d) => {
                if values.is_empty() {
                    Value::Null
                } else {
                    let mut items = values.clone();
                    sort_collected(&mut items, &def.order_by, dict);
                    let parts: Vec<String> = items
                        .iter()
                        .map(|(v, _)| v.to_text().unwrap_or_default())
                        .collect();
                    Value::Text(parts.join(d))
                }
            }
        },
    })
}
const DENSE_FINALIZE_SLOT_LIMIT: usize = 262_144;

/// Finalize direct chunks: concat (no ORDER BY) or stable-sort a row
/// permutation over the flattened keys, then apply offset/limit —
/// mirroring the Entry path's observable ordering.
fn finalize_direct_chunks(
    plan: &SelectPlan,
    chunks: Vec<DirectChunk>,
    dict: &SymSnapshot,
    cancel: Option<&CancelToken>,
) -> Result<ResultSet> {
    check_token(cancel)?;
    let types = plan.output_types();
    let total: usize = chunks.iter().map(|c| c.kept).sum();
    if plan.order_by.is_empty() {
        let width = chunks.first().map_or(1, |c| c.cols.len().max(1)) as u64;
        crate::sql::mem_budget::charge((total as u64).saturating_mul(width).saturating_mul(16))?;
        let mut cols: Vec<ResultColumn> = Vec::new();
        for chunk in chunks {
            append_result_columns(&mut cols, chunk.cols)?;
        }
        if cols.is_empty() {
            cols = types
                .iter()
                .map(|t| ResultColumn::empty_for_type(*t))
                .collect();
        }
        if plan.offset > 0 || plan.limit.is_some() {
            slice_result_columns(&mut cols, plan.offset, plan.limit);
        }
        return Ok(ResultSet {
            column_names: plan.output_names(),
            columns: cols,
            column_types: plan.output_types(),
            column_oids: wire_oids_for_query(&plan.output_names(), &plan.output_types()),
        });
    }
    let nk = plan.order_by.len();
    // The ORDER BY key matrix is `total * nk` cells; charge before the
    // allocation so a whole-table sort with a small budget is refused.
    let width = nk
        .saturating_add(chunks.first().map_or(0, |c| c.cols.len()))
        .max(1) as u64;
    crate::sql::mem_budget::charge((total as u64).saturating_mul(width).saturating_mul(32))?;
    let mut flat_keys: Vec<DirectKey> = Vec::with_capacity(total * nk);
    let mut all_cols: Vec<ResultColumn> = Vec::new();
    // Round 4 (#226): remap chunk-local dense-part indices onto
    // this global partition list as chunks are appended.
    let mut global_parts: Vec<std::sync::Arc<Vec<Box<[u8]>>>> = Vec::new();
    for mut chunk in chunks {
        let base = global_parts.len() as u32;
        if base > 0 {
            for k in &mut chunk.keys {
                if let DirectKey::TextDense { part, .. } = k {
                    *part += base;
                }
            }
        }
        global_parts.extend(chunk.dense_parts);
        flat_keys.extend(chunk.keys);
        append_result_columns(&mut all_cols, chunk.cols)?;
    }
    if all_cols.is_empty() {
        all_cols = types
            .iter()
            .map(|t| ResultColumn::empty_for_type(*t))
            .collect();
    }
    // Classify ORDER BY columns: a column whose cells are all raw
    // symbol ids compares by lexicographic rank (built once over the
    // distinct ids present) instead of by owned strings. A mixed
    // column (defensive; one expression yields one vector kind per
    // query) is materialised back to text values once, here.
    let mut col_sym: Vec<bool> = vec![false; nk];
    let mut sym_ranks: Vec<Option<SymRank>> = (0..nk).map(|_| None).collect();
    // Round 4 (#226): TEXT-dense columns and their rank tables
    // (per global partition, over the dense ids present).
    let mut col_td: Vec<bool> = vec![false; nk];
    let mut td_ranks: Vec<Option<Vec<Vec<u32>>>> = (0..nk).map(|_| None).collect();
    if total > 0 {
        for k in 0..nk {
            let (mut has_sym, mut has_val, mut has_td) = (false, false, false);
            for row in 0..total {
                match flat_keys[row * nk + k] {
                    DirectKey::Sym(_) => has_sym = true,
                    DirectKey::Val(_) => has_val = true,
                    DirectKey::TextDense { .. } => has_td = true,
                }
                if (has_sym || has_td) && has_val {
                    break;
                }
                if has_sym && has_td {
                    break;
                }
            }
            let mixed = (has_sym && has_val) || (has_td && (has_sym || has_val));
            if mixed {
                for row in 0..total {
                    let cell = &mut flat_keys[row * nk + k];
                    let old = std::mem::replace(cell, DirectKey::Val(Value::Null));
                    match old {
                        DirectKey::Sym(id) => {
                            *cell = DirectKey::Val(match id.and_then(|i| dict.get_str(i)) {
                                Some(s) => Value::Text(s.to_string()),
                                None => Value::Null,
                            });
                        }
                        DirectKey::TextDense { part, id } => {
                            let v = id.and_then(|i| {
                                global_parts
                                    .get(part as usize)
                                    .and_then(|d| d.get(i as usize))
                                    .and_then(|b| std::str::from_utf8(b).ok())
                                    .map(|s| Value::Text(s.to_string()))
                            });
                            *cell = DirectKey::Val(v.unwrap_or(Value::Null));
                        }
                        other => *cell = other,
                    }
                }
            } else if has_sym {
                col_sym[k] = true;
                if total >= 4096 {
                    sym_ranks[k] = Some(SymRank::build(dict, &flat_keys, nk, k, total));
                }
            } else if has_td {
                col_td[k] = true;
                if total >= 4096 {
                    // Global rank over (part, id) present, ordered
                    // by string bytes; equal bytes in different
                    // partitions share one rank.
                    let mut distinct: Vec<(u32, u32)> = Vec::new();
                    for row in 0..total {
                        if let DirectKey::TextDense { part, id: Some(id) } = flat_keys[row * nk + k]
                        {
                            distinct.push((part, id));
                        }
                    }
                    distinct.sort_unstable();
                    distinct.dedup();
                    let mut texts: Vec<(&[u8], u32, u32)> = distinct
                        .iter()
                        .filter_map(|&(p, id)| {
                            let d = global_parts.get(p as usize)?;
                            let b: &[u8] = d.get(id as usize)?;
                            Some((b, p, id))
                        })
                        .collect();
                    texts.sort_unstable_by(|a, b| a.0.cmp(b.0));
                    let mut ranks: Vec<Vec<u32>> = global_parts
                        .iter()
                        .map(|d| vec![u32::MAX; d.len()])
                        .collect();
                    let mut rank: u32 = 0;
                    let mut prev: Option<&[u8]> = None;
                    for &(bytes, p, id) in &texts {
                        if prev.is_some_and(|pb| pb != bytes) {
                            rank += 1;
                        }
                        prev = Some(bytes);
                        if let Some(slot) = ranks.get_mut(p as usize) {
                            if (id as usize) < slot.len() {
                                slot[id as usize] = rank;
                            }
                        }
                    }
                    td_ranks[k] = Some(ranks);
                }
            }
        }
    }
    let cmp_rows = |a: usize, b: usize| -> std::cmp::Ordering {
        for (idx, item) in plan.order_by.iter().enumerate() {
            let ord = if let Some(ranks) = &td_ranks[idx] {
                let rank_of = |cell: &DirectKey| -> Option<u32> {
                    match cell {
                        DirectKey::TextDense { part, id: Some(id) } => ranks
                            .get(*part as usize)
                            .and_then(|v| v.get(*id as usize).copied())
                            .filter(|&r| r != u32::MAX),
                        _ => None,
                    }
                };
                cmp_ordered_opt(
                    rank_of(&flat_keys[a * nk + idx]),
                    rank_of(&flat_keys[b * nk + idx]),
                    item,
                )
            } else if col_td[idx] {
                // Small result: borrowed byte compares via the
                // shared dictionary bytes (no per-row String).
                let bytes_of = |cell: &DirectKey| -> Option<&[u8]> {
                    match cell {
                        DirectKey::TextDense { part, id: Some(id) } => global_parts
                            .get(*part as usize)
                            .and_then(|d| d.get(*id as usize))
                            .map(|b| &b[..]),
                        _ => None,
                    }
                };
                cmp_ordered_opt(
                    bytes_of(&flat_keys[a * nk + idx]),
                    bytes_of(&flat_keys[b * nk + idx]),
                    item,
                )
            } else if let Some(rank) = &sym_ranks[idx] {
                let ra = match &flat_keys[a * nk + idx] {
                    DirectKey::Sym(Some(id)) => rank.rank_of(*id),
                    _ => None,
                };
                let rb = match &flat_keys[b * nk + idx] {
                    DirectKey::Sym(Some(id)) => rank.rank_of(*id),
                    _ => None,
                };
                cmp_ordered_opt(ra, rb, item)
            } else if col_sym[idx] {
                // Small result: compare borrowed texts directly (the
                // rank build would dominate). Out-of-snapshot ids
                // resolve as NULL, as the old text materialisation did.
                let ta = match &flat_keys[a * nk + idx] {
                    DirectKey::Sym(Some(id)) => dict.get_str(*id),
                    _ => None,
                };
                let tb = match &flat_keys[b * nk + idx] {
                    DirectKey::Sym(Some(id)) => dict.get_str(*id),
                    _ => None,
                };
                cmp_ordered_opt(ta, tb, item)
            } else {
                match (&flat_keys[a * nk + idx], &flat_keys[b * nk + idx]) {
                    (DirectKey::Val(va), DirectKey::Val(vb)) => compare_key(va, vb, item, dict),
                    _ => std::cmp::Ordering::Equal,
                }
            };
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    };
    let mut perm: Vec<u32> = (0..total as u32).collect();
    let already = if let Some(token) = cancel {
        let mut already = true;
        for (wi, w) in perm.windows(2).enumerate() {
            if wi & (CHUNK_ROWS - 1) == 0 {
                token.check()?;
            }
            if cmp_rows(w[0] as usize, w[1] as usize) == std::cmp::Ordering::Greater {
                already = false;
                break;
            }
        }
        already
    } else {
        perm.windows(2)
            .all(|w| cmp_rows(w[0] as usize, w[1] as usize) != std::cmp::Ordering::Greater)
    };
    if already {
        // Identity permutation (the common clustered/window case):
        // slice the concatenated columns directly instead of
        // gathering every value through the permutation.
        let mut cols = all_cols;
        if plan.offset > 0 || plan.limit.is_some() {
            slice_result_columns(&mut cols, plan.offset, plan.limit);
        }
        return Ok(ResultSet {
            column_names: plan.output_names(),
            columns: cols,
            column_types: plan.output_types(),
            column_oids: wire_oids_for_query(&plan.output_names(), &plan.output_types()),
        });
    }
    merge_sort_cancellable(&mut perm, |&a, &b| cmp_rows(a as usize, b as usize), cancel)?;
    if plan.offset > 0 {
        let drop_n = plan.offset.min(perm.len());
        perm.drain(0..drop_n);
    }
    if let Some(l) = plan.limit {
        perm.truncate(l);
    }
    let cols = gather_result_columns(&all_cols, &perm, &types)?;
    Ok(ResultSet {
        column_names: plan.output_names(),
        columns: cols,
        column_types: plan.output_types(),
        column_oids: wire_oids_for_query(&plan.output_names(), &plan.output_types()),
    })
}

/// Run chunk tasks over prepared partition sources and finalize the
/// result set (row mode, or aggregate merge + grouping finalization).
/// Direct `SELECT DISTINCT <symbol column>` scan: instead of
/// materialising one entry per scanned row and hash-deduping them,
/// stream the raw symbol ids once and record first occurrences in a
/// dense slot bitmap (`dict_len` real slots + the trailing NULL slot).
/// Scan order is source order, then selection order (ranges in order,
/// positions in listed order), exactly the order the generic
/// chunk-task finalize would visit rows, so the no-ORDER-BY output
/// (first-occurrence order) and the ORDER BY output (same-column key
/// through the shared sort) are unchanged. `WHERE` is evaluated with
/// the shared chunk mask (which ANDs tombstones); unfiltered scans
/// consult the tombstone bitmap directly. Disk sources read through
/// `column_slice`, so UPDATE overlays on the symbol column are
/// honoured. Any shape this cannot prove equivalent declines (`None`)
/// to the generic path.
#[allow(clippy::too_many_lines)]
pub(super) fn try_distinct_symbol_direct<'a>(
    plan: &'a SelectPlan,
    sources: &[PartitionSource<'a>],
    sels: Option<&[SourceSelection]>,
    dict_ref: &'a SymSnapshot,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Option<ResultSet>> {
    if !plan.distinct
        || plan.is_aggregate
        || plan.source.is_some()
        || plan.having.is_some()
        || plan.latest_on.is_some()
        || plan.sample_by.is_some()
        || !plan.windows.is_empty()
        || !plan.group_by.is_empty()
        || !plan.distinct_on.is_empty()
        || plan.projection.len() != 1
    {
        return Ok(None);
    }
    let sym_idx = match &plan.projection[0].expr {
        Expr::Column { idx, ty, .. } if *ty == SqlType::Symbol => *idx,
        _ => return Ok(None),
    };
    if plan.schema.get(sym_idx).map(|c| c.ty) != Some(ColumnType::Symbol)
        || !plan.referenced_columns.contains(&sym_idx)
    {
        return Ok(None);
    }
    let order_ok = match plan.order_by.as_slice() {
        [] => true,
        [item] => matches!(&item.expr, Expr::Column { idx, .. } if *idx == sym_idx),
        _ => false,
    };
    if !order_ok {
        return Ok(None);
    }
    let dict_len = dict_ref.len();
    let nslots = dict_len + 1;
    // The dense bitmap is O(dictionary); decline absurd universes to
    // the generic hash path rather than allocating unbounded state.
    if nslots > (1 << 24) {
        return Ok(None);
    }
    // Symbol id -> dense slot (`SYMBOL_NULL` is the trailing slot).
    // Ids at/above the snapshot watermark decline to the generic
    // path, whose NULL rendering for unknown ids this cannot mirror.
    let slot_of = |id: u32| -> Option<usize> {
        if id == SYMBOL_NULL {
            Some(dict_len)
        } else if (id as usize) < dict_len {
            Some(id as usize)
        } else {
            None
        }
    };
    let mut seen = vec![0u8; nslots];
    let mut order: Vec<u32> = Vec::new();
    for (sidx, source) in sources.iter().enumerate() {
        stats.check_cancel()?;
        match sels.and_then(|s| s.get(sidx)) {
            Some(SourceSelection::Positions(positions)) => {
                // Mask evaluation over gathered positions needs the
                // generic chunk machinery; keep that shape generic.
                if plan.where_expr.is_some() {
                    return Ok(None);
                }
                let ColumnSlice::Symbol(syms) = source.column_slice(&plan.schema, sym_idx)? else {
                    return Ok(None);
                };
                let deleted = source.deleted_state();
                for &p in positions {
                    let pos = p as usize;
                    if deleted.is_some_and(|d| d.is_deleted(pos)) {
                        continue;
                    }
                    let id = syms.get(pos).copied().unwrap_or(SYMBOL_NULL);
                    let Some(slot) = slot_of(id) else {
                        return Ok(None);
                    };
                    if seen[slot] == 0 {
                        seen[slot] = 1;
                        order.push(slot as u32);
                    }
                }
            }
            sel => {
                let ranges: Vec<std::ops::Range<usize>> = match sel {
                    Some(SourceSelection::Range(r)) => vec![r.clone()],
                    Some(SourceSelection::Ranges(rs)) => rs.clone(),
                    Some(SourceSelection::Positions(_)) => unreachable!("handled above"),
                    None => std::iter::once(0..source.row_count()).collect(),
                };
                for range in ranges {
                    let mut start = range.start;
                    while start < range.end {
                        stats.check_cancel()?;
                        let end = (start + CHUNK_ROWS).min(range.end);
                        let chunk = make_chunk(plan, source, start..end, dict_ref, now_ns)?;
                        let syms: &[u32] = match chunk.slices.get(sym_idx).and_then(|s| s.as_ref())
                        {
                            Some(ChunkCol::Storage(ColumnSlice::Symbol(v))) => v,
                            _ => return Ok(None),
                        };
                        let mask: Option<Vec<bool>> = match &plan.where_expr {
                            Some(_) => Some(where_mask(plan.where_expr.as_ref(), &chunk)?),
                            None => None,
                        };
                        let any_del = mask.is_none() && chunk.any_deleted();
                        for i in 0..chunk.len {
                            if let Some(m) = &mask {
                                if !m.get(i).copied().unwrap_or(false) {
                                    continue;
                                }
                            } else if any_del && chunk.deleted_at(i) {
                                continue;
                            }
                            let id = syms.get(i).copied().unwrap_or(SYMBOL_NULL);
                            let Some(slot) = slot_of(id) else {
                                return Ok(None);
                            };
                            if seen[slot] == 0 {
                                seen[slot] = 1;
                                order.push(slot as u32);
                            }
                        }
                        start = end;
                    }
                }
            }
        }
    }
    let mut entries: Vec<Entry> = Vec::with_capacity(order.len());
    for slot in order {
        let values = sym_slot_key_values(slot as usize, dict_len, dict_ref);
        let keys = if plan.order_by.is_empty() {
            Vec::new()
        } else {
            values.clone()
        };
        entries.push(Entry { values, keys });
    }
    sort_entries(&mut entries, &plan.order_by, dict_ref, stats.cancel_token())?;
    let entries = apply_offset_limit(entries, plan.offset, plan.limit);
    Ok(Some(entries_to_result_set(plan, entries)?))
}

/// Float order-statistic finalisation, replicating the generic
/// `median_value` / percentile formulas on raw scalars.
pub(super) fn os_finalize_f64(func: AggFunc, p: f64, vals: &mut [f64]) -> Value {
    let n = vals.len();
    if n == 0 {
        return Value::Null;
    }
    match func {
        AggFunc::Median => median_f64_slice(vals),
        AggFunc::PercentileDisc => {
            let idx = ((p * n as f64).ceil() as i64 - 1).clamp(0, n as i64 - 1) as usize;
            Value::Float(kth_f64(vals, idx))
        }
        _ => {
            // PercentileCont (the only other admitted func).
            if n == 1 {
                return float_value(vals[0]);
            }
            let pos = p * (n - 1) as f64;
            let lo = pos.floor() as usize;
            let frac = pos - lo as f64;
            if lo + 1 >= n || frac == 0.0 {
                return float_value(kth_f64(vals, lo));
            }
            let (a, b) = kth_pair_f64(vals, lo);
            float_value(a + frac * (b - a))
        }
    }
}

/// Integer/timestamp order-statistic finalisation (see
/// [`os_finalize_f64`]; Long medians report as float, timestamp
/// medians as timestamps, discrete percentiles as the stored type).
pub(super) fn os_finalize_i64(kind: OsKind, func: AggFunc, p: f64, vals: &mut [i64]) -> Value {
    let n = vals.len();
    if n == 0 {
        return Value::Null;
    }
    match func {
        AggFunc::Median => {
            let mid = n / 2;
            if n % 2 == 1 {
                let v = kth_i64(vals, mid);
                return match kind {
                    OsKind::Ts => Value::Timestamp(v),
                    _ => float_value(v as f64),
                };
            }
            let (a, b) = kth_pair_i64(vals, mid - 1);
            match kind {
                OsKind::Ts => Value::Timestamp(ns_midpoint(a, b)),
                _ => float_value(a as f64 / 2.0 + b as f64 / 2.0),
            }
        }
        AggFunc::PercentileDisc => {
            let idx = ((p * n as f64).ceil() as i64 - 1).clamp(0, n as i64 - 1) as usize;
            let v = kth_i64(vals, idx);
            match kind {
                OsKind::Ts => Value::Timestamp(v),
                _ => Value::Long(v),
            }
        }
        _ => {
            // PercentileCont: temporal inputs interpolate in ns and
            // stay timestamps; numeric converts
            // through f64 like the generic `as_f64` path.
            if kind == OsKind::Ts {
                if n == 1 {
                    return Value::Timestamp(vals[0]);
                }
                let pos = p * (n - 1) as f64;
                let lo = pos.floor() as usize;
                let frac = pos - lo as f64;
                if lo + 1 >= n || frac == 0.0 {
                    return Value::Timestamp(kth_i64(vals, lo));
                }
                let (a, b) = kth_pair_i64(vals, lo);
                let delta = (b as i128) - (a as i128);
                let interp = (a as i128) + (frac * delta as f64).round() as i128;
                return Value::Timestamp(interp.clamp(i64::MIN as i128, i64::MAX as i128) as i64);
            }
            if n == 1 {
                return float_value(vals[0] as f64);
            }
            let pos = p * (n - 1) as f64;
            let lo = pos.floor() as usize;
            let frac = pos - lo as f64;
            if lo + 1 >= n || frac == 0.0 {
                return float_value(kth_i64(vals, lo) as f64);
            }
            let (a, b) = kth_pair_i64(vals, lo);
            let (a, b) = (a as f64, b as f64);
            float_value(a + frac * (b - a))
        }
    }
}

pub(super) fn finalize_task_outputs(
    plan: &SelectPlan,
    outputs: Vec<TaskOutput>,
    mode: AggMode,
    dict_ref: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<ResultSet> {
    check_token(cancel)?;
    // ---- finalize -------------------------------------------------------------
    if plan.is_aggregate {
        // Merge per-chunk partials into (key_values, agg_values) groups
        // in first-seen order; HAVING/projection/ORDER BY finalization
        // below is shared by both paths.
        let mut merged: Vec<(Vec<Value>, Vec<Value>)> = Vec::new();
        match mode {
            AggMode::Typed => {
                // Collect the typed chunks first so the dense
                // single-symbol merge (direct slot indexing, optional
                // parallel per-slot fold) can index them; the hash
                // merge below is the general fallback.
                let mut chunks: Vec<TypedChunk> = Vec::with_capacity(outputs.len());
                for output in outputs {
                    check_token(cancel)?;
                    match output {
                        TaskOutput::Typed(chunk_result) => chunks.push(chunk_result),
                        _ => {
                            return Err(Error::TypeError(
                                "internal: non-typed task in a typed aggregate query".into(),
                            ))
                        }
                    }
                }
                let dict_len = dict_ref.len();
                let dense_ok = !chunks.is_empty()
                    && dict_len < DENSE_FINALIZE_SLOT_LIMIT
                    // Sparse/clustered chunks use compact accumulators;
                    // the slot-indexed merge would add slot-array and
                    // parallel-dispatch overhead over the ordinary hash
                    // merge without saving anything. Keep those chunks
                    // on the pre-existing merge to avoid any regression.
                    && chunks.iter().all(|c| c.dense_slots.is_some())
                    && chunks
                        .iter()
                        .all(|c| c.metas.iter().all(|m| matches!(m.rep, GroupKey::Sym(_))));
                if dense_ok {
                    for (key_values, accs) in
                        merge_typed_dense_sym(&plan.aggregates, &chunks, dict_ref, cancel)?
                    {
                        let agg_values = accs
                            .iter()
                            .zip(plan.aggregates.iter())
                            .map(|(a, d)| finalize_acc(a, d))
                            .collect::<Result<Vec<Value>>>()?;
                        merged.push((key_values, agg_values));
                    }
                } else {
                    let stride = plan.aggregates.len();
                    let mut tgroups: Vec<(Vec<Value>, Vec<Acc>)> = Vec::new();
                    let mut index: FxHashMap<GroupKey, usize> = fx_map_with_capacity(1024);
                    // Round 4 (#226): per-partition dense-id ->
                    // final group index, for TEXT-dense chunks.
                    let mut part_maps: HashMap<usize, Vec<Option<usize>>> = HashMap::new();
                    for chunk in &chunks {
                        for (mi, meta) in chunk.metas.iter().enumerate() {
                            let base = if chunk.dense_slots.is_some() {
                                sym_rep_slot(&meta.rep, dict_len).ok_or_else(|| {
                                    internal_err("dense typed group rep out of range")
                                })?
                            } else {
                                mi
                            };
                            let seg = chunk
                                .accs
                                .get(base * stride..base * stride + stride)
                                .ok_or_else(|| {
                                    internal_err("typed chunk accumulator segment out of range")
                                })?;
                            // Round 4 (#226): TEXT-dense chunks fold
                            // by (partition, dense id) — an array
                            // index, no string hashing per chunk.
                            // The string is resolved once per
                            // distinct per partition, on first sight.
                            if let Some(tp) = chunk
                                .text_part
                                .as_ref()
                                .filter(|_| chunk.dense_present.len() == chunk.metas.len())
                            {
                                let id = chunk.dense_present[mi];
                                let slot = if id == crate::types::TEXT_DENSE_NULL {
                                    tp.dict_len
                                } else {
                                    id as usize
                                };
                                let map = part_maps
                                    .entry(tp.key)
                                    .or_insert_with(|| vec![None; tp.dict_len + 1]);
                                let mut created = false;
                                let gi = match map.get(slot).copied().flatten() {
                                    Some(g) => g,
                                    None => {
                                        let (rep_key, key_values) = if slot == tp.dict_len {
                                            (GroupKey::Vals(vec![KeyVal::Null]), vec![Value::Null])
                                        } else {
                                            let bytes =
                                                tp.dict.get(slot).map(|b| &b[..]).unwrap_or(&[]);
                                            let s = std::str::from_utf8(bytes).map_err(|_| {
                                                Error::CorruptColumnFile(
                                                    "text-var group key is not UTF-8".into(),
                                                )
                                            })?;
                                            (
                                                GroupKey::Vals(vec![KeyVal::Text(s.to_string())]),
                                                vec![Value::Text(s.to_string())],
                                            )
                                        };
                                        match index.get(&rep_key) {
                                            Some(&g) => {
                                                if slot < map.len() {
                                                    map[slot] = Some(g);
                                                }
                                                g
                                            }
                                            None => {
                                                let g = tgroups.len();
                                                index.insert(rep_key, g);
                                                if slot < map.len() {
                                                    map[slot] = Some(g);
                                                }
                                                tgroups.push((key_values, seg.to_vec()));
                                                created = true;
                                                g
                                            }
                                        }
                                    }
                                };
                                if created {
                                    continue;
                                }
                                let dst = tgroups.get_mut(gi).ok_or_else(|| {
                                    internal_err("merged typed group index out of range")
                                })?;
                                for (def, (dacc, sacc)) in plan
                                    .aggregates
                                    .iter()
                                    .zip(dst.1.iter_mut().zip(seg.iter().cloned()))
                                {
                                    merge_acc(dacc, sacc, def, dict_ref)?;
                                }
                                continue;
                            }
                            match index.get(&meta.rep) {
                                None => {
                                    index.insert(meta.rep.clone(), tgroups.len());
                                    let key_values = if meta.key_values.is_empty()
                                        && matches!(meta.rep, GroupKey::Sym(_))
                                    {
                                        sym_group_key_values(&meta.rep, dict_ref)
                                    } else if meta.key_values.is_empty() {
                                        // Round 3 (#226): TEXT-dense
                                        // reps carry the string.
                                        rep_key_values(&meta.rep)
                                            .unwrap_or_else(|| meta.key_values.clone())
                                    } else {
                                        meta.key_values.clone()
                                    };
                                    tgroups.push((key_values, seg.to_vec()));
                                }
                                Some(&gi) => {
                                    let dst = tgroups.get_mut(gi).ok_or_else(|| {
                                        internal_err("merged typed group index out of range")
                                    })?;
                                    for (def, (dacc, sacc)) in plan
                                        .aggregates
                                        .iter()
                                        .zip(dst.1.iter_mut().zip(seg.iter().cloned()))
                                    {
                                        merge_acc(dacc, sacc, def, dict_ref)?;
                                    }
                                }
                            }
                        }
                    }
                    for (key_values, accs) in tgroups {
                        let agg_values = accs
                            .iter()
                            .zip(plan.aggregates.iter())
                            .map(|(a, d)| finalize_acc(a, d))
                            .collect::<Result<Vec<Value>>>()?;
                        merged.push((key_values, agg_values));
                    }
                }
            }
            AggMode::Generic => {
                let mut order: Vec<GroupKey> = Vec::new();
                let mut groups: HashMap<GroupKey, AggGroup> = HashMap::new();
                for output in outputs {
                    check_token(cancel)?;
                    let mut chunk_result = match output {
                        TaskOutput::Agg(chunk_result) => chunk_result,
                        _ => {
                            return Err(Error::TypeError(
                                "internal: non-generic task in a generic aggregate query".into(),
                            ))
                        }
                    };
                    for key in std::mem::take(&mut chunk_result.order) {
                        match groups.get_mut(&key) {
                            None => {
                                if let Some(group) = chunk_result.groups.remove(&key) {
                                    order.push(key.clone());
                                    groups.insert(key, group);
                                }
                            }
                            Some(existing) => {
                                if let Some(incoming) = chunk_result.groups.remove(&key) {
                                    for (dst, src) in
                                        existing.states.iter_mut().zip(incoming.states)
                                    {
                                        merge_agg(dst, src, dict_ref)?;
                                    }
                                }
                            }
                        }
                    }
                }
                if plan.group_by.is_empty() && groups.is_empty() {
                    order.push(GroupKey::Empty);
                    groups.insert(
                        GroupKey::Empty,
                        AggGroup {
                            key_values: Vec::new(),
                            states: plan.aggregates.iter().map(fresh_agg_state).collect(),
                        },
                    );
                }
                for key in &order {
                    let group = groups
                        .get(key)
                        .ok_or_else(|| internal_err("merged group missing"))?;
                    let agg_values: Vec<Value> = group
                        .states
                        .iter()
                        .zip(plan.aggregates.iter())
                        .map(|(s, d)| finalize_agg(s, d, dict_ref))
                        .collect::<Result<Vec<Value>>>()?;
                    merged.push((group.key_values.clone(), agg_values));
                }
            }
        }
        if plan.group_by.is_empty() && merged.is_empty() {
            // No source produced a task (no partitions at all): the
            // single aggregate group still exists.
            let agg_values: Vec<Value> = plan
                .aggregates
                .iter()
                .map(|d| finalize_acc(&fresh_acc(d), d))
                .collect::<Result<Vec<Value>>>()?;
            merged.push((Vec::new(), agg_values));
        }

        // Materialising one Entry per group (plus sort keys) is the
        // second large allocation in an aggregate query.
        crate::sql::mem_budget::charge((merged.len() as u64).saturating_mul(256))?;
        let mut entries: Vec<Entry> = Vec::with_capacity(merged.len());
        for (gi, (key_values, agg_values)) in merged.iter().enumerate() {
            if gi & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            if let Some(having) = &plan.having {
                let verdict = eval_group_expr(
                    having,
                    &plan.group_by,
                    key_values,
                    agg_values,
                    dict_ref,
                    now_ns,
                )?;
                if !matches!(verdict, Value::Bool(true)) {
                    continue;
                }
            }
            let mut values = Vec::with_capacity(plan.projection.len());
            for item in &plan.projection {
                values.push(eval_group_expr(
                    &item.expr,
                    &plan.group_by,
                    key_values,
                    agg_values,
                    dict_ref,
                    now_ns,
                )?);
            }
            let mut keys = Vec::with_capacity(plan.order_by.len());
            for item in &plan.order_by {
                keys.push(eval_group_expr(
                    &item.expr,
                    &plan.group_by,
                    key_values,
                    agg_values,
                    dict_ref,
                    now_ns,
                )?);
            }
            entries.push(Entry { values, keys });
        }
        if plan.distinct {
            // DISTINCT over grouped output: dedupe projected rows.
            let deduped = apply_distinct(entries);
            let mut entries = deduped;
            sort_entries(&mut entries, &plan.order_by, dict_ref, cancel)?;
            let entries = apply_offset_limit(entries, plan.offset, plan.limit);
            return entries_to_result_set(plan, entries);
        }
        sort_entries(&mut entries, &plan.order_by, dict_ref, cancel)?;
        let entries = apply_offset_limit(entries, plan.offset, plan.limit);
        entries_to_result_set(plan, entries)
    } else {
        // Direct column-wise chunks (produced when the plan is a
        // plain row query) finalize without per-row Entry values.
        if outputs.iter().all(|o| matches!(o, TaskOutput::Direct(_))) {
            let mut chunks: Vec<DirectChunk> = Vec::with_capacity(outputs.len());
            for output in outputs {
                match output {
                    TaskOutput::Direct(chunk) => chunks.push(chunk),
                    _ => unreachable!(),
                }
            }
            return finalize_direct_chunks(plan, chunks, dict_ref, cancel);
        }
        let total_rows: usize = outputs
            .iter()
            .map(|o| match o {
                TaskOutput::Rows(rows) => rows.len(),
                _ => 0,
            })
            .sum();
        let width = plan
            .projection
            .len()
            .saturating_add(plan.order_by.len())
            .max(1) as u64;
        crate::sql::mem_budget::charge(
            (total_rows as u64).saturating_mul(width).saturating_mul(32),
        )?;
        let mut entries: Vec<Entry> = Vec::with_capacity(total_rows);
        for output in outputs {
            let mut rows = match output {
                TaskOutput::Rows(rows) => rows,
                _ => {
                    return Err(Error::TypeError(
                        "internal: aggregate task produced in a row query".into(),
                    ))
                }
            };
            entries.append(&mut rows);
        }
        if plan.distinct {
            entries = apply_distinct(entries);
        }
        sort_entries(&mut entries, &plan.order_by, dict_ref, cancel)?;
        let entries = apply_offset_limit(entries, plan.offset, plan.limit);
        entries_to_result_set(plan, entries)
    }
}

/// Direct typed-slice aggregate over one bucket run (Phase 7c
/// Q9all): mirrors `fused_acc_update` + `finalize_acc` semantics
/// (same null sentinels, same float→i128 error propagation,
/// same fallthroughs for bool/symbol args), but the dispatch happens
/// once per (aggregate, run) instead of once per row. Float `SUM`/`AVG`
/// use [`CompensatedSum`] so the result is accurate and order-independent
/// rather than a sequential fold's last-bit artefact.
pub(super) fn parted_direct_agg(
    def: &AggregateDef,
    arg_ty: Option<SqlType>,
    slice: Option<&ColumnSlice<'_>>,
    range: &std::ops::Range<usize>,
) -> Result<Value> {
    enum RunView<'a> {
        F(&'a [f64]),
        I(&'a [i64], i64),
        S(&'a [i16]),
        I32(&'a [i32]),
        R(&'a [f32]),
        B(&'a [u8]),
        Sym(&'a [u32]),
        Num8(&'a [i64], i32),
        Num16(&'a [i128], i32),
        None,
    }
    fn sub<'a, T>(v: &'a [T], range: &std::ops::Range<usize>) -> &'a [T] {
        v.get(range.start..range.end).unwrap_or(&[])
    }
    // Variable-tier numeric has no zero-copy RunView: decode the run
    // and drive the shared exact-Decimal accumulator so COUNT/SUM
    // (the shapes the direct kernel admits) match the generic path.
    if let Some(ColumnSlice::NumericVar { offsets, blob }) = slice {
        let len = offsets.len().saturating_sub(1);
        let vals: Vec<Option<Decimal>> = (range.start.min(len)..range.end.min(len))
            .map(|i| var_decimal_at(offsets, blob, i))
            .collect();
        return match def.func {
            AggFunc::First | AggFunc::Last => {
                // The extremal row wins even when its value is NULL
                // (issue #293): pick the first/last row, not the
                // first/last non-NULL value.
                let pick = if def.func == AggFunc::First {
                    vals.first()
                } else {
                    vals.last()
                };
                Ok(pick
                    .and_then(|v| v.clone())
                    .map_or(Value::Null, Value::Numeric))
            }
            _ => {
                let mut acc = match (def.func, def.ty) {
                    (AggFunc::Sum, _) => Acc::SumNum(NumSumState::new(0)),
                    (AggFunc::Avg, _) => Acc::AvgNum(NumSumState::new(0)),
                    (AggFunc::Min | AggFunc::Max, _) => Acc::MinMaxNum {
                        scale: 0,
                        locked: false,
                        best: None,
                        is_max: def.func == AggFunc::Max,
                    },
                    _ => fresh_acc(def),
                };
                let arg = ArgCol::NumDec(&vals);
                for i in 0..vals.len() {
                    fused_acc_update(&mut acc, def, Some(&arg), i)?;
                }
                finalize_acc(&acc, def)
            }
        };
    }
    let view = match slice {
        None => RunView::None,
        Some(ColumnSlice::Float(v)) => RunView::F(sub(v, range)),
        Some(ColumnSlice::Long(v)) => RunView::I(sub(v, range), LONG_NULL),
        Some(ColumnSlice::Timestamp(v)) => RunView::I(sub(v, range), i64::MIN),
        Some(ColumnSlice::Bool(v)) => RunView::B(sub(v, range)),
        Some(ColumnSlice::Symbol(v)) => RunView::Sym(sub(v, range)),
        Some(ColumnSlice::Short(v)) => RunView::S(sub(v, range)),
        Some(ColumnSlice::Int(v)) => RunView::I32(sub(v, range)),
        Some(ColumnSlice::Real(v)) => RunView::R(sub(v, range)),
        Some(ColumnSlice::Numeric8 { coeff, scale }) => RunView::Num8(sub(coeff, range), *scale),
        Some(ColumnSlice::Numeric16 { coeff, scale }) => RunView::Num16(sub(coeff, range), *scale),
        Some(ColumnSlice::NumericVar { .. })
        | Some(ColumnSlice::TextVar { .. })
        | Some(ColumnSlice::Uuid(_)) => RunView::None,
    };
    let run_len = range.end.saturating_sub(range.start);
    match def.func {
        AggFunc::Count => {
            let n: u64 = match &view {
                RunView::None | RunView::B(_) => run_len as u64,
                RunView::F(v) => v.iter().filter(|x| !x.is_nan()).count() as u64,
                RunView::R(v) => v.iter().filter(|x| !x.is_nan()).count() as u64,
                RunView::I(v, null) => v.iter().filter(|x| *x != null).count() as u64,
                RunView::S(v) => v.iter().filter(|x| **x != SHORT_NULL).count() as u64,
                RunView::I32(v) => v.iter().filter(|x| **x != INT_NULL).count() as u64,
                RunView::Sym(v) => v.iter().filter(|x| **x != SYMBOL_NULL).count() as u64,
                RunView::Num8(v, _) => v.iter().filter(|x| **x != NUMERIC8_NULL).count() as u64,
                RunView::Num16(v, _) => v.iter().filter(|x| **x != NUMERIC16_NULL).count() as u64,
            };
            finalize_acc(&Acc::Count(n), def)
        }
        AggFunc::Sum | AggFunc::Avg => {
            // Fixed-tier numeric runs use the typed coefficient
            // accumulator (exact promotion on overflow).
            match &view {
                RunView::Num8(v, scale) => {
                    let mut st = NumSumState::new(*scale);
                    for &x in *v {
                        if x != NUMERIC8_NULL {
                            num_sum_push_coeff(&mut st, i128::from(x), *scale)?;
                        }
                    }
                    let acc = if def.func == AggFunc::Sum {
                        Acc::SumNum(st)
                    } else {
                        Acc::AvgNum(st)
                    };
                    return finalize_acc(&acc, def);
                }
                RunView::Num16(v, scale) => {
                    let mut st = NumSumState::new(*scale);
                    for &x in *v {
                        if x != NUMERIC16_NULL {
                            num_sum_push_coeff(&mut st, x, *scale)?;
                        }
                    }
                    let acc = if def.func == AggFunc::Sum {
                        Acc::SumNum(st)
                    } else {
                        Acc::AvgNum(st)
                    };
                    return finalize_acc(&acc, def);
                }
                _ => {}
            }
            let float_target = if def.func == AggFunc::Sum {
                matches!(def.ty, SqlType::Float | SqlType::Real)
            } else {
                matches!(arg_ty, Some(SqlType::Float) | Some(SqlType::Real))
            };
            if float_target {
                let (mut acc, mut n) = (CompensatedSum::default(), 0u64);
                match &view {
                    RunView::F(v) => {
                        for &x in *v {
                            if !x.is_nan() {
                                acc.push(x);
                                n += 1;
                            }
                        }
                    }
                    RunView::R(v) => {
                        for &x in *v {
                            if !x.is_nan() {
                                acc.push(f64::from(x));
                                n += 1;
                            }
                        }
                    }
                    RunView::I(v, null) => {
                        for &x in *v {
                            if x != *null {
                                acc.push(x as f64);
                                n += 1;
                            }
                        }
                    }
                    RunView::S(v) => {
                        for &x in *v {
                            if x != SHORT_NULL {
                                acc.push(f64::from(x));
                                n += 1;
                            }
                        }
                    }
                    RunView::I32(v) => {
                        for &x in *v {
                            if x != INT_NULL {
                                acc.push(f64::from(x));
                                n += 1;
                            }
                        }
                    }
                    _ => {}
                }
                if def.func == AggFunc::Sum {
                    finalize_acc(&Acc::SumFloat(acc, n), def)
                } else {
                    finalize_acc(&Acc::AvgFloat(acc, n), def)
                }
            } else {
                let (mut sum, mut n) = (0i128, 0u64);
                match &view {
                    RunView::I(v, null) => {
                        for &x in *v {
                            if x != *null {
                                sum += i128::from(x);
                                n += 1;
                            }
                        }
                    }
                    RunView::S(v) => {
                        for &x in *v {
                            if x != SHORT_NULL {
                                sum += i128::from(x);
                                n += 1;
                            }
                        }
                    }
                    RunView::I32(v) => {
                        for &x in *v {
                            if x != INT_NULL {
                                sum += i128::from(x);
                                n += 1;
                            }
                        }
                    }
                    RunView::F(v) => {
                        for &x in *v {
                            if !x.is_nan() {
                                sum += float_value_to_i128(x)?;
                                n += 1;
                            }
                        }
                    }
                    _ => {}
                }
                if def.func == AggFunc::Sum {
                    finalize_acc(&Acc::SumLong(sum, n), def)
                } else {
                    finalize_acc(&Acc::AvgLong(sum, n), def)
                }
            }
        }
        AggFunc::Min | AggFunc::Max => {
            let is_max = def.func == AggFunc::Max;
            match &view {
                RunView::Num8(v, scale) => {
                    let mut acc = Acc::MinMaxNum {
                        scale: 0,
                        locked: false,
                        best: None,
                        is_max,
                    };
                    if let Acc::MinMaxNum {
                        scale: sc,
                        locked,
                        best: b,
                        is_max: mx,
                    } = &mut acc
                    {
                        for &x in *v {
                            if x != NUMERIC8_NULL {
                                num_minmax_push_coeff(sc, locked, b, *mx, i128::from(x), *scale)?;
                            }
                        }
                    }
                    return finalize_acc(&acc, def);
                }
                RunView::Num16(v, scale) => {
                    let mut acc = Acc::MinMaxNum {
                        scale: 0,
                        locked: false,
                        best: None,
                        is_max,
                    };
                    if let Acc::MinMaxNum {
                        scale: sc,
                        locked,
                        best: b,
                        is_max: mx,
                    } = &mut acc
                    {
                        for &x in *v {
                            if x != NUMERIC16_NULL {
                                num_minmax_push_coeff(sc, locked, b, *mx, x, *scale)?;
                            }
                        }
                    }
                    return finalize_acc(&acc, def);
                }
                _ => {}
            }
            if matches!(def.ty, SqlType::Float | SqlType::Real) {
                let mut best: Option<f64> = None;
                let mut consider = |x: f64| {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if is_max {
                                x > cur
                            } else {
                                x < cur
                            }
                        }
                    };
                    if replace {
                        best = Some(x);
                    }
                };
                match &view {
                    RunView::F(v) => {
                        for &x in *v {
                            if !x.is_nan() {
                                consider(x);
                            }
                        }
                    }
                    RunView::I(v, null) => {
                        for &x in *v {
                            if x != *null {
                                consider(x as f64);
                            }
                        }
                    }
                    RunView::R(v) => {
                        for &x in *v {
                            if !x.is_nan() {
                                consider(f64::from(x));
                            }
                        }
                    }
                    RunView::S(v) => {
                        for &x in *v {
                            if x != SHORT_NULL {
                                consider(f64::from(x));
                            }
                        }
                    }
                    RunView::I32(v) => {
                        for &x in *v {
                            if x != INT_NULL {
                                consider(f64::from(x));
                            }
                        }
                    }
                    _ => {}
                }
                finalize_acc(&Acc::MinMaxF(best, is_max), def)
            } else if def.ty == SqlType::Bool {
                let mut best: Option<u8> = None;
                if let RunView::B(v) = &view {
                    for &x in *v {
                        let x = u8::from(x != 0);
                        let replace = match best {
                            None => true,
                            Some(cur) => {
                                if is_max {
                                    x > cur
                                } else {
                                    x < cur
                                }
                            }
                        };
                        if replace {
                            best = Some(x);
                        }
                    }
                }
                finalize_acc(&Acc::MinMaxB(best, is_max), def)
            } else {
                let mut best: Option<i64> = None;
                match &view {
                    RunView::I(v, null) => {
                        for &x in *v {
                            if x != *null {
                                merge_best_i(&mut best, is_max, Some(x));
                            }
                        }
                    }
                    RunView::S(v) => {
                        for &x in *v {
                            if x != SHORT_NULL {
                                merge_best_i(&mut best, is_max, Some(i64::from(x)));
                            }
                        }
                    }
                    RunView::I32(v) => {
                        for &x in *v {
                            if x != INT_NULL {
                                merge_best_i(&mut best, is_max, Some(i64::from(x)));
                            }
                        }
                    }
                    RunView::F(v) => {
                        for &x in *v {
                            if !x.is_nan() {
                                merge_best_i(&mut best, is_max, Some(x as i64));
                            }
                        }
                    }
                    _ => {}
                }
                if def.ty == SqlType::Timestamp {
                    finalize_acc(&Acc::MinMaxTS(best, is_max), def)
                } else {
                    finalize_acc(&Acc::MinMaxI(best, is_max), def)
                }
            }
        }
        AggFunc::First | AggFunc::Last => {
            // Match the generic/typed semantics: FIRST/LAST keep the
            // extremal row's value in scan (ts-ascending slice) order
            // even when it is NULL (issue #293). NaN is the float
            // NULL sentinel.
            let first = def.func == AggFunc::First;
            let mut out = Value::Null;
            let from_i = |x: i64| -> Value {
                match def.ty {
                    SqlType::Bool => Value::Bool(x != 0),
                    SqlType::Timestamp => Value::Timestamp(x),
                    _ => Value::Long(x),
                }
            };
            match &view {
                RunView::F(v) => {
                    let pick = if first { v.first() } else { v.last() };
                    if let Some(&x) = pick {
                        if !x.is_nan() {
                            out = Value::Float(x);
                        }
                    }
                }
                RunView::R(v) => {
                    let pick = if first { v.first() } else { v.last() };
                    if let Some(&x) = pick {
                        if !x.is_nan() {
                            out = Value::Float(f64::from(x));
                        }
                    }
                }
                RunView::I(v, null) => {
                    let pick = if first { v.first() } else { v.last() };
                    if let Some(&x) = pick {
                        if x != *null {
                            out = from_i(x);
                        }
                    }
                }
                RunView::S(v) => {
                    let pick = if first { v.first() } else { v.last() };
                    if let Some(&x) = pick {
                        if x != SHORT_NULL {
                            out = from_i(i64::from(x));
                        }
                    }
                }
                RunView::I32(v) => {
                    let pick = if first { v.first() } else { v.last() };
                    if let Some(&x) = pick {
                        if x != INT_NULL {
                            out = from_i(i64::from(x));
                        }
                    }
                }
                RunView::B(v) => {
                    let pick = if first { v.first() } else { v.last() };
                    if let Some(&x) = pick {
                        out = crate::types::bool_from_stored(x)
                            .map(Value::Bool)
                            .unwrap_or(Value::Null);
                    }
                }
                _ => {}
            }
            Ok(out)
        }
        _ => Err(internal_err("direct parted SAMPLE BY arg shape changed")),
    }
}

/// Finalize one def from [`ColStats`], mirroring
/// [`parted_direct_agg`] exactly for F/I views.
pub(super) fn finalize_from_stats(
    def: &AggregateDef,
    arg_ty: Option<SqlType>,
    st: &ColStats,
) -> Result<Value> {
    match def.func {
        AggFunc::Count => finalize_acc(&Acc::Count(st.n), def),
        AggFunc::Sum | AggFunc::Avg => {
            let float_target = if def.func == AggFunc::Sum {
                def.ty == SqlType::Float
            } else {
                arg_ty == Some(SqlType::Float)
            };
            if float_target {
                if def.func == AggFunc::Sum {
                    finalize_acc(&Acc::SumFloat(st.f_sum, st.n), def)
                } else {
                    finalize_acc(&Acc::AvgFloat(st.f_sum, st.n), def)
                }
            } else if def.func == AggFunc::Sum {
                finalize_acc(&Acc::SumLong(st.i128_sum, st.n), def)
            } else {
                finalize_acc(&Acc::AvgLong(st.i128_sum, st.n), def)
            }
        }
        AggFunc::Min | AggFunc::Max => {
            let is_max = def.func == AggFunc::Max;
            if def.ty == SqlType::Float {
                finalize_acc(
                    &Acc::MinMaxF(if is_max { st.f_max } else { st.f_min }, is_max),
                    def,
                )
            } else if def.ty == SqlType::Timestamp {
                finalize_acc(
                    &Acc::MinMaxTS(if is_max { st.i_max } else { st.i_min }, is_max),
                    def,
                )
            } else {
                finalize_acc(
                    &Acc::MinMaxI(if is_max { st.i_max } else { st.i_min }, is_max),
                    def,
                )
            }
        }
        AggFunc::First | AggFunc::Last => {
            let is_first = def.func == AggFunc::First;
            if def.ty == SqlType::Float || def.ty == SqlType::Real {
                let v = if is_first { st.f_first } else { st.f_last };
                Ok(v.map_or(Value::Null, Value::Float))
            } else {
                let v = if is_first { st.i_first } else { st.i_last };
                Ok(match (v, def.ty) {
                    (Some(x), SqlType::Timestamp) => Value::Timestamp(x),
                    (Some(x), SqlType::Bool) => Value::Bool(x != 0),
                    (Some(x), _) => Value::Long(x),
                    (None, _) => Value::Null,
                })
            }
        }
        _ => Err(internal_err("direct parted SAMPLE BY arg shape changed")),
    }
}

/// `SUM(a * b)` over two plain numeric slices, folded straight into a
/// [`CompensatedSum`] without materialising the product vector. The
/// per-row product and NaN/NULL checks still mirror `eval_expr`'s
/// `price * size`, but accumulation is compensated so the VWAP numerator
/// is the accurate, order-independent sum rather than a sequential
/// fold's last-bit artefact (the old chunk-order mirroring was neither
/// exact nor stable, see D1b in the adversarial review).
pub(super) fn parted_direct_mul_sum(
    left: &ColumnSlice<'_>,
    right: &ColumnSlice<'_>,
    range: &std::ops::Range<usize>,
    def: &AggregateDef,
) -> Result<Value> {
    let (mut acc, mut n) = (CompensatedSum::default(), 0u64);
    match (left, right) {
        (ColumnSlice::Float(x), ColumnSlice::Long(y)) => {
            for i in range.clone() {
                let (Some(&a), Some(&b)) = (x.get(i), y.get(i)) else {
                    continue;
                };
                if a.is_nan() || b == LONG_NULL {
                    continue;
                }
                let v = a * (b as f64);
                if !rel_float_is_null(v) {
                    acc.push(v);
                    n += 1;
                }
            }
        }
        (ColumnSlice::Long(y), ColumnSlice::Float(x)) => {
            for i in range.clone() {
                let (Some(&b), Some(&a)) = (y.get(i), x.get(i)) else {
                    continue;
                };
                if b == LONG_NULL || a.is_nan() {
                    continue;
                }
                let v = (b as f64) * a;
                if !rel_float_is_null(v) {
                    acc.push(v);
                    n += 1;
                }
            }
        }
        (ColumnSlice::Float(x), ColumnSlice::Float(y)) => {
            for i in range.clone() {
                let (Some(&a), Some(&b)) = (x.get(i), y.get(i)) else {
                    continue;
                };
                if a.is_nan() || b.is_nan() {
                    continue;
                }
                let v = a * b;
                if !rel_float_is_null(v) {
                    acc.push(v);
                    n += 1;
                }
            }
        }
        _ => {
            return Err(internal_err(
                "direct parted SAMPLE BY mul operand shape changed",
            ))
        }
    }
    finalize_acc(&Acc::SumFloat(acc, n), def)
}

pub(super) fn nk_col<'a>(slice: ColumnSlice<'a>, kind: NkColKind) -> Option<NkCol<'a>> {
    match (slice, kind) {
        (ColumnSlice::Float(v), NkColKind::F64) => Some(NkCol::F64(v)),
        (ColumnSlice::Real(v), NkColKind::F32) => Some(NkCol::F32(v)),
        (ColumnSlice::Long(v), NkColKind::I64) => Some(NkCol::I64(v)),
        (ColumnSlice::Int(v), NkColKind::I32) => Some(NkCol::I32(v)),
        (ColumnSlice::Short(v), NkColKind::I16) => Some(NkCol::I16(v)),
        (ColumnSlice::Timestamp(v), NkColKind::Timestamp) => Some(NkCol::Timestamp(v)),
        _ => None,
    }
}

#[inline]
pub(super) fn nk_present(col: &NkCol<'_>, i: usize) -> bool {
    match col {
        NkCol::F64(v) => v.get(i).is_some_and(|x| !x.is_nan()),
        NkCol::F32(v) => v.get(i).is_some_and(|x| !x.is_nan()),
        NkCol::I64(v) | NkCol::Timestamp(v) => v.get(i).is_some_and(|&x| x != i64::MIN),
        NkCol::I32(v) => v.get(i).is_some_and(|&x| x != i32::MIN),
        NkCol::I16(v) => v.get(i).is_some_and(|&x| x != i16::MIN),
    }
}

#[inline]
pub(super) fn nk_f(col: &NkCol<'_>, i: usize) -> Option<f64> {
    match col {
        NkCol::F64(v) => v.get(i).copied().filter(|x| !x.is_nan()),
        NkCol::F32(v) => v.get(i).copied().filter(|x| !x.is_nan()).map(f64::from),
        _ => None,
    }
}

#[inline]
pub(super) fn nk_i(col: &NkCol<'_>, i: usize) -> Option<i64> {
    match col {
        NkCol::I64(v) | NkCol::Timestamp(v) => v.get(i).copied().filter(|&x| x != i64::MIN),
        NkCol::I32(v) => v.get(i).copied().filter(|&x| x != i32::MIN).map(i64::from),
        NkCol::I16(v) => v.get(i).copied().filter(|&x| x != i16::MIN).map(i64::from),
        _ => None,
    }
}

pub(super) fn nk_plan(plan: &SelectPlan, schema: &[ColumnDef]) -> Option<Vec<NkAggPlan>> {
    let kind_of = |idx: usize| -> Option<NkColKind> {
        Some(match schema.get(idx)?.ty {
            ColumnType::Float => NkColKind::F64,
            ColumnType::Real => NkColKind::F32,
            ColumnType::Long => NkColKind::I64,
            ColumnType::Int => NkColKind::I32,
            ColumnType::Short => NkColKind::I16,
            ColumnType::Timestamp => NkColKind::Timestamp,
            _ => return None,
        })
    };
    let mut out = Vec::with_capacity(plan.aggregates.len());
    for def in &plan.aggregates {
        if def.distinct || !def.extra_args.is_empty() || !def.order_by.is_empty() {
            return None;
        }
        let argv = match &def.arg {
            None => None,
            Some(Expr::Column { idx, .. }) => Some((*idx, kind_of(*idx)?)),
            Some(_) => return None,
        };
        let p = match def.func {
            AggFunc::Count => {
                if def.star {
                    if def.arg.is_some() {
                        return None;
                    }
                    NkAggPlan::CountStar
                } else {
                    let (i, k) = argv?;
                    NkAggPlan::CountArg(i, k)
                }
            }
            AggFunc::First => {
                let (i, k) = argv?;
                NkAggPlan::First(i, k)
            }
            AggFunc::Last => {
                let (i, k) = argv?;
                NkAggPlan::Last(i, k)
            }
            AggFunc::Min => {
                let (i, k) = argv?;
                NkAggPlan::Min(i, k)
            }
            AggFunc::Max => {
                let (i, k) = argv?;
                NkAggPlan::Max(i, k)
            }
            _ => return None,
        };
        out.push(p);
    }
    if out.is_empty() {
        return None;
    }
    Some(out)
}

pub(super) fn nk_finalize(plan: NkAggPlan, acc: &NkAcc, idx: usize) -> Value {
    match (plan, acc) {
        (NkAggPlan::CountStar, NkAcc::C(c)) | (NkAggPlan::CountArg(..), NkAcc::C(c)) => {
            Value::Long(i64::try_from(c[idx]).unwrap_or(i64::MAX))
        }
        (_, NkAcc::F(a)) => {
            let x = a[idx];
            if x.is_nan() {
                Value::Null
            } else {
                Value::Float(x)
            }
        }
        (p, NkAcc::I(a)) => {
            let x = a[idx];
            if x == i64::MIN {
                Value::Null
            } else if matches!(p.arg(), Some((_, NkColKind::Timestamp))) {
                Value::Timestamp(x)
            } else {
                Value::Long(x)
            }
        }
        _ => Value::Null,
    }
}
