use super::*;

/// Extract `(symbol column index, conjunct index, symbol ids)` from
/// the first usable `sym = 'X'` / `sym IN (...)` conjunct. Unknown
/// texts resolve to no ids (the pruning layer normally
/// short-circuits those queries). The conjunct index lets callers
/// record which conjunct a resulting selection enforces exactly.
pub(super) fn grouped_symbol_ids(
    conjuncts: &[Expr],
    schema: &[ColumnDef],
    dict: &SymSnapshot,
    now_ns: i64,
) -> Option<(usize, usize, Vec<u32>)> {
    let col_idx = |e: &Expr| -> Option<usize> {
        match e {
            Expr::Column { idx, .. } => schema
                .get(*idx)
                .filter(|c| c.ty == ColumnType::Symbol)
                .map(|_| *idx),
            _ => None,
        }
    };
    for (ci, conjunct) in conjuncts.iter().enumerate() {
        match conjunct {
            Expr::Binary {
                op: BinaryOp::Eq,
                left,
                right,
                ..
            } => {
                let (idx, other) = if let Some(i) = col_idx(left) {
                    (i, right.as_ref())
                } else if let Some(i) = col_idx(right) {
                    (i, left.as_ref())
                } else {
                    continue;
                };
                match const_value(other, dict, now_ns) {
                    Some(Value::Text(text)) => {
                        let ids = dict.resolve(&text).into_iter().collect();
                        return Some((idx, ci, ids));
                    }
                    Some(Value::Null) => return None,
                    _ => continue,
                }
            }
            Expr::InList {
                expr,
                list,
                negated: false,
            } => {
                let Some(idx) = col_idx(expr) else {
                    continue;
                };
                let mut ids: Vec<u32> = Vec::new();
                let mut usable = true;
                for elem in list {
                    match const_value(elem, dict, now_ns) {
                        Some(Value::Text(text)) => {
                            if let Some(id) = dict.resolve(&text) {
                                ids.push(id);
                            }
                        }
                        Some(Value::Null) => {}
                        _ => {
                            usable = false;
                            break;
                        }
                    }
                }
                if usable {
                    // A rewritten IN-subquery list repeats one entry
                    // per matching inner row (and users may repeat
                    // literals); consumers scan one slice per id, so
                    // duplicates would emit rows multiple times.
                    ids.sort_unstable();
                    ids.dedup();
                    return Some((idx, ci, ids));
                }
            }
            _ => {}
        }
    }
    None
}

/// `GROUP BY <designated ts> ORDER BY <same key> LIMIT n` with no WHERE:
/// when storage is sorted on the group key, only the first
/// `k = OFFSET + LIMIT` distinct groups can appear in the answer. The
/// scan can be trimmed to the rows containing those groups, so a
/// ten-million-group aggregate never has to build and sort all groups.
/// Returns `(desc, k)`.
pub(super) fn group_topk_shape(
    plan: &SelectPlan,
    designated: Option<usize>,
) -> Option<(bool, usize)> {
    if !plan.is_aggregate
        || plan.distinct
        || plan.where_expr.is_some()
        || plan.having.is_some()
        || plan.group_by.len() != 1
        || plan.order_by.len() != 1
    {
        return None;
    }
    let limit = plan.limit?;
    if limit == 0 {
        return None;
    }
    let k = plan.offset.saturating_add(limit);
    if k > TOPK_K_CAP {
        return None;
    }
    let ti = designated?;
    let on_ts = |e: &Expr| matches!(e, Expr::Column { idx, .. } if *idx == ti);
    if !on_ts(&plan.group_by[0]) || !on_ts(&plan.order_by[0].expr) {
        return None;
    }
    Some((plan.order_by[0].desc, k))
}

/// Row range holding the first `k` distinct non-NULL key values in sort
/// order from a sorted key slice, extended over the boundary key's whole
/// run so every kept group is complete. `None` when the key is not a
/// plain Timestamp/Long slice, the storage is unsorted, or a NULL key is
/// met inside the scanned prefix (NULL placement could change the
/// result). With fewer than `k` distinct keys the whole range is kept.
fn group_topk_range(
    source: &PartitionSource<'_>,
    schema: &[ColumnDef],
    ti: usize,
    desc: bool,
    k: usize,
    full: std::ops::Range<usize>,
    sorted: bool,
) -> Option<std::ops::Range<usize>> {
    if !sorted || full.is_empty() {
        return None;
    }
    let slice = source.column_slice(schema, ti).ok()?;
    let key: &[i64] = match slice {
        ColumnSlice::Timestamp(v) | ColumnSlice::Long(v) => v,
        _ => return None,
    };
    let null = i64::MIN; // TIMESTAMP_NULL == LONG_NULL == i64::MIN
                         // Sorted storage places NULLs (the i64::MIN sentinel) at the front of
                         // the ascending range. Their placement in DESC (nulls-first by
                         // default) would put them ahead of the largest keys, which a suffix
                         // scan cannot express, so decline the whole trim in that case.
    if key.get(full.start).copied() == Some(null) {
        return None;
    }
    let mut seen: HashSet<i64> = HashSet::with_capacity(k.min(1024));
    let mut idx = if desc { full.end } else { full.start };
    let stop_at = if desc { full.start } else { full.end };
    let mut boundary = None;
    while idx != stop_at {
        if desc {
            idx -= 1;
        }
        let v = *key.get(idx)?;
        if v == null {
            return None;
        }
        if seen.insert(v) && seen.len() == k {
            boundary = Some((idx, v));
            break;
        }
        if !desc {
            idx += 1;
        }
    }
    let Some((pos, value)) = boundary else {
        return Some(full);
    };
    if desc {
        let mut start = pos;
        while start > full.start && key[start - 1] == value {
            start -= 1;
        }
        Some(start..full.end)
    } else {
        let mut end = pos + 1;
        while end < full.end && key[end] == value {
            end += 1;
        }
        Some(full.start..end)
    }
}

/// Apply [`group_topk_range`] to one source selection. Only sorted
/// `Range`/`Ranges` selections are trimmed; `Positions` (index-driven)
/// is left whole.
pub(super) fn trim_group_selection(
    handle: &TableHandle,
    date: Date,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
    sel: SourceSelection,
    ti: usize,
    desc: bool,
    k: usize,
) -> SourceSelection {
    let sorted = source_ts_sorted(handle, date, schema, source, Some(ti));
    match sel {
        SourceSelection::Range(r) => {
            match group_topk_range(source, schema, ti, desc, k, r.clone(), sorted) {
                Some(t) => SourceSelection::Range(t),
                None => SourceSelection::Range(r),
            }
        }
        SourceSelection::Ranges(ranges) => SourceSelection::Ranges(
            ranges
                .into_iter()
                .map(|r| {
                    group_topk_range(source, schema, ti, desc, k, r.clone(), sorted).unwrap_or(r)
                })
                .collect(),
        ),
        other => other,
    }
}

/// Group key for the general path. Multi-key grouping normally packs each
/// key into a `PackedKey`, but derived tables can carry TEXT (or exact
/// numeric) group keys that have no packed word. Those use a canonical
/// per-column text key so a mixed `(TEXT, DOUBLE)` key set still groups
/// correctly instead of failing with an internal error.
#[derive(Clone, PartialEq, Eq, Hash)]
enum MultiGroupKey {
    Packed(PackedKey),
    Text(String),
}

#[inline(always)]
pub(super) fn gid_at(gids: Option<&[u32]>, i: usize) -> usize {
    match gids {
        Some(g) => g.get(i).copied().unwrap_or(0) as usize,
        None => 0,
    }
}

/// Within-chunk identity of a materialised exact-decimal group
/// key: the value-normalised `(coeff, scale)` for tier values that
/// fit i128 (trailing decimal zeros stripped, so `1.0`, `1.00` and
/// `1e2`-style spellings of one value share a key), falling back to
/// the canonical string for `Big`/special values. Cross-chunk
/// merging still goes through [`KeyVal::Numeric`] canonical keys.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) enum NumGidKey {
    I(i128, i32),
    S(String),
}

/// Dictionary size at/below which the dense symbol mapping is built.
pub(super) const DENSE_SYMBOL_LIMIT: usize = 1_000_000;

fn next_gid(reps_len: usize) -> Result<u32> {
    u32::try_from(reps_len).map_err(|_| internal_err("too many groups"))
}

/// Single-key packed gid loop over a prepared `(word, is_null)`
/// iterator (monomorphized per column flavour by the callers).
fn gid_pass_single_words<I>(
    words: I,
    mask: &MaskPred<'_>,
    len: usize,
    gids: &mut [u32],
    reps: &mut Vec<usize>,
) -> Result<()>
where
    I: Iterator<Item = (u64, bool)>,
{
    let mut table = SingleTable::new();
    for (i, (word, is_null)) in words.enumerate() {
        if i >= len {
            break;
        }
        if !kept(mask, i) {
            continue;
        }
        let candidate = next_gid(reps.len())?;
        let (gid, inserted) = table.get_or_insert(word, is_null, candidate);
        if inserted {
            reps.push(i);
        }
        if let Some(slot) = gids.get_mut(i) {
            *slot = gid;
        }
    }
    Ok(())
}

/// Reduce the group-by expressions to dense group ids over `mask`
/// (one hash lookup per kept row). `reps[gid]` is the first row that
/// created the group, used to materialize key values once per group.
// The row loops index several parallel arrays (`gids`, key columns,
// the mask) by the same row index.
#[allow(clippy::needless_range_loop)]
pub(super) fn compute_gids(
    plan: &SelectPlan,
    keycols: &[KeyCol<'_>],
    mask: &MaskPred<'_>,
    len: usize,
    dict: &SymSnapshot,
) -> Result<GidResult> {
    let mut gids = vec![0u32; len];
    let mut reps: Vec<usize> = Vec::new();
    let nkeys = keycols.len();

    // Single symbol key with a modest dictionary: dense idx -> gid
    // array, no hashing at all.
    if nkeys == 1 {
        if let KeyCol::Sym(slice) = &keycols[0] {
            if !dict.is_dual()
                && dict.len() <= DENSE_SYMBOL_LIMIT
                && dict.len() <= len.saturating_mul(4).saturating_add(8192)
            {
                let dict_len = dict.len();
                let mut dense = vec![u32::MAX; dict_len + 1];
                for i in 0..len {
                    if !kept(mask, i) {
                        continue;
                    }
                    let raw = slice.get(i).copied().unwrap_or(SYMBOL_NULL);
                    let slot = if canon_symbol(raw, dict) != SYMBOL_NULL {
                        raw as usize
                    } else {
                        dict_len
                    };
                    let gid = dense[slot];
                    if gid == u32::MAX {
                        let gid = next_gid(reps.len())?;
                        dense[slot] = gid;
                        reps.push(i);
                        gids[i] = gid;
                    } else {
                        gids[i] = gid;
                    }
                }
                return Ok(GidResult { gids, reps });
            }
        }

        // Single text-ish key over a materialized text vector or a
        // constant: probe with `&str`, clone the string only on miss.
        let textish = matches!(
            plan.group_by[0].ty(),
            SqlType::Text | SqlType::Symbol | SqlType::TypedText(_, _)
        );
        if textish {
            match &keycols[0] {
                KeyCol::Text(values) => {
                    let mut map: FxHashMap<String, u32> = fx_map_with_capacity(len.clamp(16, 8192));
                    let mut null_gid: Option<u32> = None;
                    for i in 0..len {
                        if !kept(mask, i) {
                            continue;
                        }
                        match values.get(i) {
                            Some(Some(text)) => match map.get_mut(text.as_str()) {
                                Some(gid) => gids[i] = *gid,
                                None => {
                                    let gid = next_gid(reps.len())?;
                                    map.insert(text.clone(), gid);
                                    reps.push(i);
                                    gids[i] = gid;
                                }
                            },
                            _ => match null_gid {
                                Some(gid) => gids[i] = gid,
                                None => {
                                    let gid = next_gid(reps.len())?;
                                    null_gid = Some(gid);
                                    reps.push(i);
                                    gids[i] = gid;
                                }
                            },
                        }
                    }
                    return Ok(GidResult { gids, reps });
                }
                KeyCol::TextVar {
                    offsets,
                    blob,
                    dense,
                } => {
                    // Round 3 (#226): dense ids group exactly like
                    // the symbol arm above — `dense -> gid` slot
                    // array (NULL in the extra slot), no hashing.
                    // Cross-chunk/partition merging stays by string
                    // through the representative rows, as before.
                    if let Some(dense) = dense.as_ref().filter(|d| d.ids.len() >= len) {
                        let dict_len = dense.dict.len();
                        let mut slots = vec![u32::MAX; dict_len + 1];
                        for i in 0..len {
                            if !kept(mask, i) {
                                continue;
                            }
                            let id = dense.ids[i];
                            let slot = if id == crate::types::TEXT_DENSE_NULL {
                                dict_len
                            } else {
                                id as usize
                            };
                            let gid = slots[slot];
                            if gid == u32::MAX {
                                let gid = next_gid(reps.len())?;
                                slots[slot] = gid;
                                reps.push(i);
                                gids[i] = gid;
                            } else {
                                gids[i] = gid;
                            }
                        }
                        return Ok(GidResult { gids, reps });
                    }
                    // Round 2 (#226) per-batch hash-cons over the
                    // offset-pair: reference rows probe by target
                    // offset (u32), literal rows by resolved bytes;
                    // both maps register into each other so a value
                    // occurring both ways lands in one group. Owned
                    // strings are allocated once per distinct value.
                    let mut by_bytes: FxHashMap<String, u32> =
                        fx_map_with_capacity(len.clamp(16, 8192));
                    let mut by_target: FxHashMap<u32, u32> = fx_map_with_capacity(256);
                    // Dense target->gid table when the blob is small
                    // enough to index directly (round 2, #226): the
                    // common dictionary-mode chunk then probes by
                    // plain array access instead of hashing per row.
                    let mut dense: Option<Vec<u32>> = (!blob.is_empty() && blob.len() <= 4_194_304)
                        .then(|| vec![u32::MAX; blob.len()]);
                    let mut null_gid: Option<u32> = None;
                    for i in 0..len {
                        if !kept(mask, i) {
                            continue;
                        }
                        let span_info = offsets.get(i).and_then(|&lo| {
                            let hi = *offsets.get(i + 1)?;
                            if lo == hi {
                                None
                            } else {
                                blob.get(lo as usize..hi as usize).map(|s| (lo, s))
                            }
                        });
                        let Some((lo, span)) = span_info else {
                            match null_gid {
                                Some(gid) => gids[i] = gid,
                                None => {
                                    let gid = next_gid(reps.len())?;
                                    null_gid = Some(gid);
                                    reps.push(i);
                                    gids[i] = gid;
                                }
                            }
                            continue;
                        };
                        if let Some((target, _)) = crate::types::text_var_ref_parts(span) {
                            let hit = match &dense {
                                Some(t) => {
                                    t.get(target as usize).copied().filter(|&g| g != u32::MAX)
                                }
                                None => by_target.get(&target).copied(),
                            };
                            if let Some(gid) = hit {
                                gids[i] = gid;
                                continue;
                            }
                        }
                        let bytes = match crate::types::text_var_resolved_bytes(span, blob) {
                            Ok(Some(b)) => b,
                            Ok(None) => {
                                match null_gid {
                                    Some(gid) => gids[i] = gid,
                                    None => {
                                        let gid = next_gid(reps.len())?;
                                        null_gid = Some(gid);
                                        reps.push(i);
                                        gids[i] = gid;
                                    }
                                }
                                continue;
                            }
                            Err(e) => return Err(e),
                        };
                        let s = std::str::from_utf8(bytes).map_err(|_| {
                            Error::CorruptColumnFile("text-var group key is not UTF-8".into())
                        })?;
                        match by_bytes.get(s) {
                            Some(&gid) => {
                                gids[i] = gid;
                                let reg_key = match crate::types::text_var_ref_parts(span) {
                                    Some((target, _)) => target,
                                    None => lo as u32,
                                };
                                match &mut dense {
                                    Some(t) => {
                                        if (reg_key as usize) < t.len() {
                                            t[reg_key as usize] = gid;
                                        }
                                    }
                                    None => {
                                        by_target.insert(reg_key, gid);
                                    }
                                }
                            }
                            None => {
                                let gid = next_gid(reps.len())?;
                                by_bytes.insert(s.to_string(), gid);
                                let reg_key = match crate::types::text_var_ref_parts(span) {
                                    Some((target, _)) => target,
                                    None => lo as u32,
                                };
                                match &mut dense {
                                    Some(t) => {
                                        if (reg_key as usize) < t.len() {
                                            t[reg_key as usize] = gid;
                                        }
                                    }
                                    None => {
                                        by_target.insert(reg_key, gid);
                                    }
                                }
                                reps.push(i);
                                gids[i] = gid;
                            }
                        }
                    }
                    return Ok(GidResult { gids, reps });
                }
                KeyCol::Any(Vector::Const(_)) => {
                    // Constant key: every kept row lands in group 0.
                    if len > 0 {
                        let rep = (0..len).find(|&i| kept(mask, i)).unwrap_or(0);
                        reps.push(rep);
                    }
                    return Ok(GidResult { gids, reps });
                }
                _ => {}
            }
        }
    }

    // Single-word packed path (custom open-addressing table).
    if nkeys == 1 {
        match &keycols[0] {
            KeyCol::I(I64Col::Slice(s)) => {
                gid_pass_single_words(
                    s.iter().map(|&v| {
                        if v != LONG_NULL {
                            (v as u64, false)
                        } else {
                            (0, true)
                        }
                    }),
                    mask,
                    len,
                    &mut gids,
                    &mut reps,
                )?;
            }
            KeyCol::F(F64Col::Slice(s)) => {
                gid_pass_single_words(
                    s.iter().map(|&v| {
                        let bits = v.to_bits();
                        if bits != FLOAT_NULL_BITS {
                            (f64_key_word_bits(bits), false)
                        } else {
                            (0, true)
                        }
                    }),
                    mask,
                    len,
                    &mut gids,
                    &mut reps,
                )?;
            }
            KeyCol::B(BoolCol::Slice(s)) => {
                // `s` holds *stored* bytes (0=false, 1=true, BOOL_NULL=2).
                // Decode through `bool_from_stored` so the NULL sentinel is
                // grouped as NULL, never folded into `true` by `v != 0`.
                // (A NULL group key must not match another NULL key in a
                // join, exactly like every other typed NULL sentinel.)
                gid_pass_single_words(
                    s.iter().map(|&v| match crate::types::bool_from_stored(v) {
                        Some(b) => (u64::from(b), false),
                        None => (0, true),
                    }),
                    mask,
                    len,
                    &mut gids,
                    &mut reps,
                )?;
            }
            KeyCol::Sym(s) => {
                gid_pass_single_words(
                    s.iter().map(|&idx| {
                        if canon_symbol(idx, dict) != SYMBOL_NULL {
                            (u64::from(idx), false)
                        } else {
                            (0, true)
                        }
                    }),
                    mask,
                    len,
                    &mut gids,
                    &mut reps,
                )?;
            }
            KeyCol::Num8(s, _) => {
                gid_pass_single_words(
                    s.iter().map(|&v| {
                        if v != NUMERIC8_NULL {
                            (v as u64, false)
                        } else {
                            (0, true)
                        }
                    }),
                    mask,
                    len,
                    &mut gids,
                    &mut reps,
                )?;
            }
            KeyCol::Num16(s, _) => {
                // The column scale is fixed, so the i128 coefficient
                // itself is the exact group identity.
                let mut map: FxHashMap<i128, u32> = fx_map_with_capacity(len.clamp(16, 8192));
                let mut null_gid: Option<u32> = None;
                for i in 0..len {
                    if !kept(mask, i) {
                        continue;
                    }
                    match s.get(i) {
                        Some(&v) if v != NUMERIC16_NULL => match map.entry(v) {
                            MapEntry::Occupied(e) => gids[i] = *e.get(),
                            MapEntry::Vacant(e) => {
                                let gid = next_gid(reps.len())?;
                                e.insert(gid);
                                reps.push(i);
                                gids[i] = gid;
                            }
                        },
                        _ => match null_gid {
                            Some(gid) => gids[i] = gid,
                            None => {
                                let gid = next_gid(reps.len())?;
                                null_gid = Some(gid);
                                reps.push(i);
                                gids[i] = gid;
                            }
                        },
                    }
                }
            }
            KeyCol::NumDec(s) => {
                let mut map: FxHashMap<NumGidKey, u32> = fx_map_with_capacity(len.clamp(16, 8192));
                let mut null_gid: Option<u32> = None;
                for i in 0..len {
                    if !kept(mask, i) {
                        continue;
                    }
                    match s.get(i) {
                        Some(Some(d)) => {
                            let key = num_gid_key(d);
                            match map.entry(key) {
                                MapEntry::Occupied(e) => gids[i] = *e.get(),
                                MapEntry::Vacant(e) => {
                                    let gid = next_gid(reps.len())?;
                                    e.insert(gid);
                                    reps.push(i);
                                    gids[i] = gid;
                                }
                            }
                        }
                        _ => match null_gid {
                            Some(gid) => gids[i] = gid,
                            None => {
                                let gid = next_gid(reps.len())?;
                                null_gid = Some(gid);
                                reps.push(i);
                                gids[i] = gid;
                            }
                        },
                    }
                }
            }
            _ => {
                // A non-packable single key (text/exact numeric from a
                // derived table): use its canonical text form instead of
                // failing the whole query.
                let mut map: FxHashMap<String, u32> = fx_map_with_capacity(len.clamp(16, 8192));
                for i in 0..len {
                    if !kept(mask, i) {
                        continue;
                    }
                    let key = keycols[0].key_text(i, dict);
                    let gid = match map.entry(key) {
                        MapEntry::Occupied(e) => *e.get(),
                        MapEntry::Vacant(e) => {
                            let gid = next_gid(reps.len())?;
                            e.insert(gid);
                            reps.push(i);
                            gid
                        }
                    };
                    gids[i] = gid;
                }
            }
        }
        return Ok(GidResult { gids, reps });
    }

    // Packed-key hash path (2..=4 keys). A derived table can carry a
    // TEXT/exact-numeric group key that has no packed word; use a
    // canonical text key for the whole row in that case so mixed
    // (TEXT, DOUBLE) key sets still group correctly.
    let mut map: FxHashMap<MultiGroupKey, u32> = fx_map_with_capacity(len.clamp(16, 8192));
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let mut pk = PackedKey {
            w: [0; 4],
            nulls: 0,
            len: nkeys as u32,
        };
        let mut packable = true;
        for (pos, kc) in keycols.iter().enumerate() {
            match kc.try_word(i, dict) {
                Some((word, is_null)) => {
                    pk.w[pos] = word;
                    if is_null {
                        pk.nulls |= 1 << pos;
                    }
                }
                None => {
                    packable = false;
                    break;
                }
            }
        }
        let key = if packable {
            MultiGroupKey::Packed(pk)
        } else {
            MultiGroupKey::Text(
                keycols
                    .iter()
                    .map(|kc| kc.key_text(i, dict))
                    .collect::<Vec<_>>()
                    .join("\u{1}"),
            )
        };
        match map.entry(key) {
            MapEntry::Occupied(entry) => gids[i] = *entry.get(),
            MapEntry::Vacant(entry) => {
                let gid = next_gid(reps.len())?;
                entry.insert(gid);
                reps.push(i);
                gids[i] = gid;
            }
        }
    }
    Ok(GidResult { gids, reps })
}

/// Key values for a merged single-symbol group, reconstructed from
/// its rep (the producer leaves `key_values` empty for these).
pub(super) fn sym_group_key_values(rep: &GroupKey, dict: &SymSnapshot) -> Vec<Value> {
    match rep {
        GroupKey::Sym(id) if *id != SYMBOL_NULL => {
            vec![dict
                .get_str(*id)
                .map_or(Value::Null, |s| Value::Text(s.to_string()))]
        }
        _ => vec![Value::Null],
    }
}

/// Maximal constant-`gid` runs of `gids[..len]`, or `None` when the
/// runs exceed `max_runs` (early exit: interleaved keys stay on the
/// per-row scatter kernels, which are faster there). Caller uses
/// this only under an all-pass mask, where every row's gid is live.
pub(super) fn gid_runs_capped(
    gids: &[u32],
    len: usize,
    max_runs: usize,
) -> Option<Vec<(u32, std::ops::Range<usize>)>> {
    if len == 0 || gids.len() < len {
        return None;
    }
    let mut runs: Vec<(u32, std::ops::Range<usize>)> = Vec::new();
    let mut start = 0usize;
    let mut cur = gids[0];
    for (i, &g) in gids.iter().enumerate().take(len).skip(1) {
        if g != cur {
            runs.push((cur, start..i));
            if runs.len() > max_runs {
                return None;
            }
            cur = g;
            start = i;
        }
    }
    runs.push((cur, start..len));
    (runs.len() <= max_runs).then_some(runs)
}

/// Run-based grouped kernel for one aggregate: when the group's
/// rows form long contiguous runs in storage order (symbol-clustered
/// slices, sorted keys), accumulate each run with the slice kernels
/// into registers and merge once per run instead of scattering per
/// row. Returns `None` for shapes that keep the per-row kernels
/// (non-slice args, conversions that propagate errors, Welford,
/// first/last, mul-fused operands). Float sums reassociate exactly
/// like the ungrouped slice kernels (4-lane per run); integer sums
/// and min/max are exact.
pub(super) fn kern_grouped_runs(
    def: &AggregateDef,
    arg: Option<&ArgCol<'_>>,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    runs: &[(u32, std::ops::Range<usize>)],
) -> Option<Result<()>> {
    match def.func {
        AggFunc::Count if def.star => {
            for &(gid, ref range) in runs {
                match acc_at(accs, gid as usize * stride + di) {
                    Ok(Acc::Count(n)) => *n += (range.end - range.start) as u64,
                    Ok(_) => return Some(Err(internal_err("count accumulator mismatch"))),
                    Err(e) => return Some(Err(e)),
                }
            }
            Some(Ok(()))
        }
        AggFunc::Count => {
            // Non-NULL count over a storage slice, per run.
            enum Cnt<'a> {
                F(&'a [f64]),
                I(&'a [i64]),
                Sym(&'a [u32]),
                Num8(&'a [i64]),
                Num16(&'a [i128]),
            }
            let cnt = match arg {
                Some(ArgCol::F(F64Col::Slice(s))) => Cnt::F(s),
                Some(ArgCol::I(I64Col::Slice(s))) => Cnt::I(s),
                Some(ArgCol::Sym(s)) => Cnt::Sym(s),
                Some(ArgCol::Num8(s, _)) => Cnt::Num8(s),
                Some(ArgCol::Num16(s, _)) => Cnt::Num16(s),
                _ => return None,
            };
            for &(gid, ref range) in runs {
                let n = match &cnt {
                    Cnt::F(s) => s
                        .get(range.clone())
                        .map_or(0, |v| v.iter().filter(|x| !rel_float_is_null(**x)).count())
                        as u64,
                    Cnt::I(s) => s
                        .get(range.clone())
                        .map_or(0, |v| v.iter().filter(|x| **x != LONG_NULL).count())
                        as u64,
                    Cnt::Sym(s) => s
                        .get(range.clone())
                        .map_or(0, |v| v.iter().filter(|x| **x != SYMBOL_NULL).count())
                        as u64,
                    Cnt::Num8(s) => s
                        .get(range.clone())
                        .map_or(0, |v| v.iter().filter(|x| **x != NUMERIC8_NULL).count())
                        as u64,
                    Cnt::Num16(s) => s
                        .get(range.clone())
                        .map_or(0, |v| v.iter().filter(|x| **x != NUMERIC16_NULL).count())
                        as u64,
                };
                match acc_at(accs, gid as usize * stride + di) {
                    Ok(Acc::Count(c)) => *c += n,
                    Ok(_) => return Some(Err(internal_err("count accumulator mismatch"))),
                    Err(e) => return Some(Err(e)),
                }
            }
            Some(Ok(()))
        }
        AggFunc::Sum | AggFunc::Avg => {
            let is_avg = def.func == AggFunc::Avg;
            let float_acc = matches!(fresh_acc(def), Acc::SumFloat(..) | Acc::AvgFloat(..));
            if float_acc {
                if let Some(ArgCol::F(F64Col::Slice(s))) = arg {
                    for &(gid, ref range) in runs {
                        let (sum, n, _, _) = f64_slice_stats(s.get(range.clone()).unwrap_or(&[]));
                        match acc_at(accs, gid as usize * stride + di) {
                            Ok(Acc::SumFloat(a, c)) | Ok(Acc::AvgFloat(a, c)) => {
                                a.merge(sum);
                                *c += n;
                            }
                            Ok(_) => {
                                return Some(Err(internal_err("float sum accumulator mismatch")))
                            }
                            Err(e) => return Some(Err(e)),
                        }
                    }
                    return Some(Ok(()));
                }
                if let Some(ArgCol::I(I64Col::Slice(s))) = arg {
                    for &(gid, ref range) in runs {
                        let mut sum = CompensatedSum::default();
                        let mut n = 0u64;
                        for &v in s.get(range.clone()).unwrap_or(&[]) {
                            if v != LONG_NULL {
                                sum.push(v as f64);
                                n += 1;
                            }
                        }
                        match acc_at(accs, gid as usize * stride + di) {
                            Ok(Acc::SumFloat(a, c)) | Ok(Acc::AvgFloat(a, c)) => {
                                a.merge(sum);
                                *c += n;
                            }
                            Ok(_) => {
                                return Some(Err(internal_err("float sum accumulator mismatch")))
                            }
                            Err(e) => return Some(Err(e)),
                        }
                    }
                    return Some(Ok(()));
                }
                return None;
            }
            if matches!(fresh_acc(def), Acc::SumNum(..) | Acc::AvgNum(..)) {
                match arg {
                    Some(ArgCol::Num8(s, scale)) => {
                        for &(gid, ref range) in runs {
                            let sub = s.get(range.clone()).unwrap_or(&[]);
                            let mut total: i128 = 0;
                            let mut n: u64 = 0;
                            for &v in sub {
                                if v != NUMERIC8_NULL {
                                    total += i128::from(v);
                                    n += 1;
                                }
                            }
                            match acc_at(accs, gid as usize * stride + di) {
                                Ok(Acc::SumNum(st)) | Ok(Acc::AvgNum(st)) => {
                                    if let Err(e) = num_sum_add_total(st, total, *scale, n) {
                                        return Some(Err(e));
                                    }
                                }
                                Ok(_) => {
                                    return Some(Err(internal_err(
                                        "numeric sum accumulator mismatch",
                                    )))
                                }
                                Err(e) => return Some(Err(e)),
                            }
                        }
                        return Some(Ok(()));
                    }
                    Some(ArgCol::Num16(s, scale)) => {
                        for &(gid, ref range) in runs {
                            match acc_at(accs, gid as usize * stride + di) {
                                Ok(Acc::SumNum(st)) | Ok(Acc::AvgNum(st)) => {
                                    for &v in s.get(range.clone()).unwrap_or(&[]) {
                                        if v != NUMERIC16_NULL {
                                            if let Err(e) = num_sum_push_coeff(st, v, *scale) {
                                                return Some(Err(e));
                                            }
                                        }
                                    }
                                }
                                Ok(_) => {
                                    return Some(Err(internal_err(
                                        "numeric sum accumulator mismatch",
                                    )))
                                }
                                Err(e) => return Some(Err(e)),
                            }
                        }
                        return Some(Ok(()));
                    }
                    _ => return None,
                }
            }
            if let Some(ArgCol::I(I64Col::Slice(s))) = arg {
                for &(gid, ref range) in runs {
                    let (sum, n, _, _) = i64_slice_stats(s.get(range.clone()).unwrap_or(&[]));
                    match acc_at(accs, gid as usize * stride + di) {
                        Ok(Acc::SumLong(a, c)) | Ok(Acc::AvgLong(a, c)) => {
                            match a.checked_add(sum) {
                                Some(v) => *a = v,
                                None => return Some(Err(overflow_msg(is_avg))),
                            }
                            *c += n;
                        }
                        Ok(_) => {
                            return Some(Err(internal_err("integer sum accumulator mismatch")))
                        }
                        Err(e) => return Some(Err(e)),
                    }
                }
                return Some(Ok(()));
            }
            None
        }
        AggFunc::Min | AggFunc::Max => {
            let is_max = def.func == AggFunc::Max;
            if matches!(fresh_acc(def), Acc::MinMaxNum { .. }) {
                match arg {
                    Some(ArgCol::Num8(s, scale)) => {
                        for &(gid, ref range) in runs {
                            let mut cand: Option<i64> = None;
                            for &v in s.get(range.clone()).unwrap_or(&[]) {
                                if v != NUMERIC8_NULL {
                                    let replace = match cand {
                                        None => true,
                                        Some(cur) => {
                                            if is_max {
                                                v > cur
                                            } else {
                                                v < cur
                                            }
                                        }
                                    };
                                    if replace {
                                        cand = Some(v);
                                    }
                                }
                            }
                            if let Some(v) = cand {
                                match acc_at(accs, gid as usize * stride + di) {
                                    Ok(Acc::MinMaxNum {
                                        scale: sc,
                                        locked,
                                        best: b,
                                        is_max: mx,
                                    }) => {
                                        if let Err(e) = num_minmax_push_coeff(
                                            sc,
                                            locked,
                                            b,
                                            *mx,
                                            i128::from(v),
                                            *scale,
                                        ) {
                                            return Some(Err(e));
                                        }
                                    }
                                    Ok(_) => {
                                        return Some(Err(internal_err(
                                            "numeric min/max accumulator mismatch",
                                        )))
                                    }
                                    Err(e) => return Some(Err(e)),
                                }
                            }
                        }
                        return Some(Ok(()));
                    }
                    Some(ArgCol::Num16(s, scale)) => {
                        for &(gid, ref range) in runs {
                            let mut cand: Option<i128> = None;
                            for &v in s.get(range.clone()).unwrap_or(&[]) {
                                if v != NUMERIC16_NULL {
                                    let replace = match cand {
                                        None => true,
                                        Some(cur) => {
                                            if is_max {
                                                v > cur
                                            } else {
                                                v < cur
                                            }
                                        }
                                    };
                                    if replace {
                                        cand = Some(v);
                                    }
                                }
                            }
                            if let Some(v) = cand {
                                match acc_at(accs, gid as usize * stride + di) {
                                    Ok(Acc::MinMaxNum {
                                        scale: sc,
                                        locked,
                                        best: b,
                                        is_max: mx,
                                    }) => {
                                        if let Err(e) =
                                            num_minmax_push_coeff(sc, locked, b, *mx, v, *scale)
                                        {
                                            return Some(Err(e));
                                        }
                                    }
                                    Ok(_) => {
                                        return Some(Err(internal_err(
                                            "numeric min/max accumulator mismatch",
                                        )))
                                    }
                                    Err(e) => return Some(Err(e)),
                                }
                            }
                        }
                        return Some(Ok(()));
                    }
                    _ => return None,
                }
            }
            // Float accumulator over float / integer slices.
            if matches!(fresh_acc(def), Acc::MinMaxF(..)) {
                if let Some(ArgCol::F(F64Col::Slice(s))) = arg {
                    for &(gid, ref range) in runs {
                        let (_, _, mn, mx) = f64_slice_stats(s.get(range.clone()).unwrap_or(&[]));
                        let cand = if is_max { mx } else { mn };
                        if let Some(c) = cand {
                            match acc_at(accs, gid as usize * stride + di) {
                                Ok(Acc::MinMaxF(best, m)) => {
                                    let replace = match best {
                                        None => true,
                                        Some(cur) => {
                                            if *m {
                                                c > *cur
                                            } else {
                                                c < *cur
                                            }
                                        }
                                    };
                                    if replace {
                                        *best = Some(c);
                                    }
                                }
                                Ok(_) => {
                                    return Some(Err(internal_err("min/max accumulator mismatch")))
                                }
                                Err(e) => return Some(Err(e)),
                            }
                        }
                    }
                    return Some(Ok(()));
                }
                if let Some(ArgCol::I(I64Col::Slice(s))) = arg {
                    for &(gid, ref range) in runs {
                        let (_, _, mn, mx) = i64_slice_stats(s.get(range.clone()).unwrap_or(&[]));
                        let cand = if is_max { mx } else { mn }.map(|v| v as f64);
                        if let Some(c) = cand {
                            match acc_at(accs, gid as usize * stride + di) {
                                Ok(Acc::MinMaxF(best, m)) => {
                                    let replace = match best {
                                        None => true,
                                        Some(cur) => {
                                            if *m {
                                                c > *cur
                                            } else {
                                                c < *cur
                                            }
                                        }
                                    };
                                    if replace {
                                        *best = Some(c);
                                    }
                                }
                                Ok(_) => {
                                    return Some(Err(internal_err("min/max accumulator mismatch")))
                                }
                                Err(e) => return Some(Err(e)),
                            }
                        }
                    }
                    return Some(Ok(()));
                }
                return None;
            }
            // Integer/timestamp accumulator over integer slices;
            // float slices truncate toward zero per element exactly
            // like `kern_minmax_i`'s closure (truncation is monotone,
            // so the extremum converts identically).
            if let Some(ArgCol::I(I64Col::Slice(s))) = arg {
                for &(gid, ref range) in runs {
                    let (_, _, mn, mx) = i64_slice_stats(s.get(range.clone()).unwrap_or(&[]));
                    let cand = if is_max { mx } else { mn };
                    if let Some(c) = cand {
                        match acc_at(accs, gid as usize * stride + di) {
                            Ok(Acc::MinMaxI(best, m)) | Ok(Acc::MinMaxTS(best, m)) => {
                                let replace = match best {
                                    None => true,
                                    Some(cur) => {
                                        if *m {
                                            c > *cur
                                        } else {
                                            c < *cur
                                        }
                                    }
                                };
                                if replace {
                                    *best = Some(c);
                                }
                            }
                            Ok(_) => {
                                return Some(Err(internal_err("min/max accumulator mismatch")))
                            }
                            Err(e) => return Some(Err(e)),
                        }
                    }
                }
                return Some(Ok(()));
            }
            if let Some(ArgCol::F(F64Col::Slice(s))) = arg {
                for &(gid, ref range) in runs {
                    let mut cand: Option<i64> = None;
                    for &v in s.get(range.clone()).unwrap_or(&[]) {
                        if !rel_float_is_null(v) {
                            let c = v as i64;
                            let replace = match cand {
                                None => true,
                                Some(cur) => {
                                    if is_max {
                                        c > cur
                                    } else {
                                        c < cur
                                    }
                                }
                            };
                            if replace {
                                cand = Some(c);
                            }
                        }
                    }
                    if let Some(c) = cand {
                        match acc_at(accs, gid as usize * stride + di) {
                            Ok(Acc::MinMaxI(best, m)) | Ok(Acc::MinMaxTS(best, m)) => {
                                let replace = match best {
                                    None => true,
                                    Some(cur) => {
                                        if *m {
                                            c > *cur
                                        } else {
                                            c < *cur
                                        }
                                    }
                                };
                                if replace {
                                    *best = Some(c);
                                }
                            }
                            Ok(_) => {
                                return Some(Err(internal_err("min/max accumulator mismatch")))
                            }
                            Err(e) => return Some(Err(e)),
                        }
                    }
                }
                return Some(Ok(()));
            }
            None
        }
        _ => None,
    }
}

/// Dense single-symbol typed merge (perf-queries Q6): every chunk's
/// groups are dictionary slots, so merging is a direct-index fold
/// over slot accumulators instead of a hash merge over per-chunk
/// group allocations. Groups come out in first-seen order (chunk
/// order, then meta order within the chunk) exactly like the hash
/// merge. The parallel form transposes (chunk, base) references
/// into per-slot lists band-by-band and merges each slot's list in
/// chunk order, so every accumulator sees the identical sequence of
/// `merge_acc` calls as the serial fold — float sums are
/// bit-identical, only the interleaving across groups changes.
pub(super) fn merge_typed_dense_sym(
    defs: &[AggregateDef],
    chunks: &[TypedChunk],
    dict_ref: &SymSnapshot,
    cancel: Option<&CancelToken>,
) -> Result<Vec<(Vec<Value>, Vec<Acc>)>> {
    let stride = defs.len();
    let dict_len = dict_ref.len();
    let nslots = dict_len + 1;
    let slot_and_base =
        |chunk: &TypedChunk, mi: usize, meta: &TypedGroupMeta| -> Result<(usize, usize)> {
            let slot = sym_rep_slot(&meta.rep, dict_len)
                .ok_or_else(|| internal_err("dense typed group rep out of range"))?;
            let base = if chunk.dense_slots.is_some() {
                slot
            } else {
                mi
            };
            Ok((slot, base))
        };
    // First-seen slot order (cheap: metas only, no accumulator touch).
    let mut seen = vec![false; nslots];
    let mut order: Vec<u32> = Vec::new();
    for chunk in chunks {
        for (mi, meta) in chunk.metas.iter().enumerate() {
            let (slot, _) = slot_and_base(chunk, mi, meta)?;
            if !seen[slot] {
                seen[slot] = true;
                order.push(slot as u32);
            }
        }
    }
    let total_metas: usize = chunks.iter().map(|c| c.metas.len()).sum();
    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let use_parallel = total_metas > 16_384 && threads > 1 && nslots <= (1 << 18);
    let merged_accs: Vec<(u32, Vec<Acc>)> = if use_parallel {
        // Collect chunk-ordered (chunk, base) refs per slot in a
        // single serial pass (integer pushes only), then fold each
        // slot in parallel. Each slot sees its partials in exactly
        // chunk order, so merges are bit-identical to the serial
        // path. This avoids the band transpose's O(threads * slots)
        // Vec allocations, which regressed the already-fast
        // clustered Q6 path.
        let mut slot_refs: Vec<Vec<u64>> = (0..nslots).map(|_| Vec::new()).collect();
        for (ci, chunk) in chunks.iter().enumerate() {
            if ci & 15 == 0 {
                check_token(cancel)?;
            }
            for (mi, meta) in chunk.metas.iter().enumerate() {
                let (slot, base) = slot_and_base(chunk, mi, meta)?;
                slot_refs[slot].push(((ci as u64) << 32) | base as u64);
            }
        }
        let stmt_ctx = super::super::stmt_context::StmtContext::capture();
        order
            .par_iter()
            .map(|&slot| -> Result<(u32, Vec<Acc>)> {
                let _ctx_guard = stmt_ctx.enter();
                let mut accs: Vec<Acc> = defs.iter().map(fresh_acc).collect();
                for &packed in &slot_refs[slot as usize] {
                    let ci = (packed >> 32) as usize;
                    let base = (packed & 0xffff_ffff) as usize;
                    let chunk = &chunks[ci];
                    let seg = chunk
                        .accs
                        .get(base * stride..base * stride + stride)
                        .ok_or_else(|| {
                            internal_err("typed chunk accumulator segment out of range")
                        })?;
                    for (def, (dacc, sacc)) in
                        defs.iter().zip(accs.iter_mut().zip(seg.iter().cloned()))
                    {
                        merge_acc(dacc, sacc, def, dict_ref)?;
                    }
                }
                Ok((slot, accs))
            })
            .collect::<Result<Vec<_>>>()?
    } else {
        let mut slots: Vec<Option<Vec<Acc>>> = (0..nslots).map(|_| None).collect();
        for (ci, chunk) in chunks.iter().enumerate() {
            if ci & 15 == 0 {
                check_token(cancel)?;
            }
            for (mi, meta) in chunk.metas.iter().enumerate() {
                let (slot, base) = slot_and_base(chunk, mi, meta)?;
                let seg = chunk
                    .accs
                    .get(base * stride..base * stride + stride)
                    .ok_or_else(|| internal_err("typed chunk accumulator segment out of range"))?;
                match slots[slot].as_mut() {
                    None => slots[slot] = Some(seg.to_vec()),
                    Some(dst) => {
                        for (def, (dacc, sacc)) in
                            defs.iter().zip(dst.iter_mut().zip(seg.iter().cloned()))
                        {
                            merge_acc(dacc, sacc, def, dict_ref)?;
                        }
                    }
                }
            }
        }
        order
            .iter()
            .map(|&slot| {
                let accs = slots[slot as usize]
                    .take()
                    .ok_or_else(|| internal_err("dense typed merged group missing"))?;
                Ok((slot, accs))
            })
            .collect::<Result<Vec<_>>>()?
    };
    Ok(merged_accs
        .into_iter()
        .map(|(slot, accs)| (sym_slot_key_values(slot as usize, dict_len, dict_ref), accs))
        .collect())
}
