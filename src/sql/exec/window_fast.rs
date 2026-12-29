use super::*;

/// Typed fast path for one window definition. `None` = shape not
/// covered (caller falls back to the generic implementation).
pub(super) fn compute_window_column_fast(
    def: &WindowDef,
    rel: &Relation,
    dict: &SymSnapshot,
    perm_cache: &mut WindowPermCache,
    identity_cache: &mut WindowIdentityCache,
    cancel: Option<&CancelToken>,
) -> Option<RelCol> {
    // Cancellation inside this `Option`-returning fast path is
    // reported as a decline (`None`); `compute_window_columns`
    // checks the token immediately after each call and surfaces
    // `Error::Cancelled` instead of falling back to generic.
    let cancelled_at =
        |i: usize| i & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled());
    let n = rel.len;
    if n > u32::MAX as usize {
        return None;
    }
    // FILTERed first/last value windows ride the flag on `arg2`;
    // the typed kernels have no flag input, so decline to the
    // generic kernel which honours it (issue #598).
    if matches!(def.func, WindowFunc::FirstValue | WindowFunc::LastValue) && def.arg2.is_some() {
        return None;
    }
    // Partition key: none or one plain column.
    let part_col_idx: Option<usize> = match def.partition_by.len() {
        0 => None,
        1 => Some(win_plain_column(&def.partition_by[0])?),
        _ => return None,
    };
    let part_col: Option<WinCol<'_>> = match part_col_idx {
        None => None,
        Some(idx) => Some(WinCol::from_rel(rel, idx)?),
    };
    // Order key: none or one plain numeric column.
    let mut order_col_idx: Option<usize> = None;
    let order: Option<(WinCol<'_>, bool, Option<bool>)> = match def.order_by.len() {
        0 => None,
        1 => {
            let item = &def.order_by[0];
            let oidx = win_plain_column(&item.expr)?;
            order_col_idx = Some(oidx);
            let col = WinCol::from_rel(rel, oidx)?;
            match col {
                WinCol::F(_) | WinCol::I(_) | WinCol::T(_) => {
                    Some((col, item.desc, item.nulls_first))
                }
                _ => return None,
            }
        }
        _ => return None,
    };
    // Argument / default columns.
    let arg_col: Option<WinCol<'_>> = match &def.arg {
        None => None,
        Some(a) => Some(WinCol::from_rel(rel, win_plain_column(a)?)?),
    };
    let default_col: Option<WinCol<'_>> = match &def.default {
        None => None,
        Some(d) => Some(WinCol::from_rel(rel, win_plain_column(d)?)?),
    };
    // Numeric-result windows (`sum(bigint)` / `avg(integer)`) run the
    // typed kernels for plain integer arguments and finalize them to
    // exact numerics: `sum` widens its accumulator to i128 and emits
    // `Decimal::from_i128` (matching scalar `sum(bigint)`, never
    // i64-clamped), and `avg` divides the exact i128 sum by the count
    // with `Decimal::div` (matching scalar `avg(integer)`: scale 16,
    // e.g. 1.5000000000000000). `WVal::D` carries the exact coefficient
    // through the typed kernels, keeping them fast. Everything else
    // with a numeric result — numeric arguments (declined via
    // `WinCol::from_rel`), float/timestamp arguments, and the financial
    // `Moving` functions — keeps declining to the generic path.
    if matches!(def.ty, SqlType::Numeric(_))
        && !matches!(
            (&def.func, &arg_col),
            (
                WindowFunc::Agg(AggFunc::Sum | AggFunc::Avg),
                Some(WinCol::I(_))
            )
        )
    {
        return None;
    }
    // RANGE frames with an offset bound are evaluated only by the
    // generic Value path (which computes their value-based bounds per
    // partition); never let a typed kernel approximate them.
    if def.frame.as_ref().is_some_and(|fr| {
        matches!(
            fr.start,
            FrameBound::RangePreceding(_) | FrameBound::RangeFollowing(_)
        ) || matches!(
            fr.end,
            FrameBound::RangePreceding(_) | FrameBound::RangeFollowing(_)
        )
    }) {
        return None;
    }
    // GROUPS frames and EXCLUDE clauses are evaluated only by the
    // generic Value path (peer-group bounds / direct aggregation).
    if def
        .frame
        .as_ref()
        .is_some_and(|fr| fr.groups || fr.exclude != WindowExclude::None)
    {
        return None;
    }
    // Function-specific coverage.
    match &def.func {
        WindowFunc::Agg(AggFunc::Min | AggFunc::Max) => match &arg_col {
            Some(WinCol::F(_)) | Some(WinCol::I(_)) | Some(WinCol::T(_)) => {}
            _ => return None,
        },
        WindowFunc::Agg(AggFunc::Sum | AggFunc::Avg) => match &arg_col {
            Some(WinCol::F(_)) | Some(WinCol::I(_)) | Some(WinCol::T(_)) => {}
            _ => return None,
        },
        WindowFunc::Agg(AggFunc::Count) => {}
        WindowFunc::Agg(_) => return None,
        WindowFunc::Moving(
            AggFunc::Avg
            | AggFunc::Sum
            | AggFunc::Min
            | AggFunc::Max
            | AggFunc::Count
            | AggFunc::StddevSamp,
        ) => match &arg_col {
            Some(WinCol::F(_)) | Some(WinCol::I(_)) | Some(WinCol::T(_)) => {}
            _ => return None,
        },
        WindowFunc::Deltas | WindowFunc::Ratios | WindowFunc::Fills => match &arg_col {
            Some(WinCol::F(_)) | Some(WinCol::I(_)) | Some(WinCol::T(_)) | Some(WinCol::S(_))
            | Some(WinCol::B(_)) => {}
            _ => return None,
        },
        // EMA is recursive over the whole prefix; the generic Value
        // kernel handles it (the typed per-frame kernels do not).
        // The newer ranking/value functions (percent_rank, cume_dist,
        // ntile, nth_value, prds, differ, moving median) likewise
        // decline to the generic path.
        WindowFunc::Ema | WindowFunc::Prds | WindowFunc::Differ => return None,
        WindowFunc::PercentRank | WindowFunc::CumeDist | WindowFunc::Ntile => {}
        WindowFunc::NthValue => match &arg_col {
            Some(_) => {}
            None => return None,
        },
        WindowFunc::Moving(_) => return None,
        WindowFunc::Lag | WindowFunc::Lead | WindowFunc::FirstValue | WindowFunc::LastValue => {}
        WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank => {}
    }
    let _ = &part_col;

    // Identity-order fast path (Q11 shape): plain Float argument,
    // rows already grouped by the (symbol) partition key and already
    // ordered by the order key within each group — clustered storage
    // usually guarantees this for a symbol slice, but it is verified
    // here with adjacent-pair passes, never assumed. The kernels
    // then run directly over contiguous slices with exactly the
    // generic path's prefix-sum arithmetic (no permutation
    // build/clone, no per-row enum dispatch). Any shape or ordering
    // mismatch falls through to the generic code below.
    // A dual snapshot's tagged ids would split a plain/tagged twin
    // pair of one text into two storage-order segments here, so
    // the identity path declines whenever tagged partition ids are
    // present; the counting-sort arm below merges them through
    // [`effective_symbol_id`] instead.
    let part_tagged = dict.is_dual()
        && matches!(&part_col, Some(WinCol::S(ids))
            if ids.iter().take(n).any(|&id| id & crate::sql::catalog::ARENA_TAG != 0));
    if def.ty == SqlType::Float && default_col.is_none() && !part_tagged {
        let float_arg: Option<&[f64]> = match &arg_col {
            Some(WinCol::F(v)) if v.len() >= n => Some(*v),
            _ => None,
        };
        let func_ok = matches!(def.func, WindowFunc::Lag | WindowFunc::Lead)
            || (matches!(def.func, WindowFunc::Agg(AggFunc::Avg | AggFunc::Sum))
                && matches!(&def.frame, Some(fr) if fr.rows));
        if let (Some(vals), true) = (float_arg, func_ok) {
            // Segments + ordered verdict, cached across window
            // definitions sharing this partition+order spec (Q11's
            // lag and avg previously each re-scanned both).
            // Segments: storage-order runs of equal partition key
            // (symbol ids non-decreasing, NULL group last — the same
            // group order the counting-sort permutation produces;
            // SYMBOL_NULL == u32::MAX sorts after every real id).
            let cache_key = (
                part_col_idx,
                order_col_idx,
                order.as_ref().is_some_and(|(_, desc, _)| *desc),
                order.as_ref().and_then(|(_, _, nf)| *nf),
            );
            let (segments, ordered) = if identity_cache.key == Some(cache_key) {
                (identity_cache.segments.clone(), identity_cache.ordered)
            } else {
                let segments: Option<Vec<(usize, usize)>> = match &part_col {
                    None => Some(vec![(0, n)]),
                    Some(WinCol::S(ids)) if ids.len() >= n => {
                        identity_symbol_segments(&ids[..n], cancel)?
                    }
                    _ => None,
                };
                // Storage order == sorted order within every segment
                // (typed slice scans; slices shorter than `n` decline
                // to the generic path via `ordered == false`).
                let ordered_opt: Option<bool> = match (&order, &segments) {
                    (None, Some(_)) => Some(true),
                    (Some((ocol, desc, nulls_first)), Some(segs)) => {
                        let nffe = (*nulls_first).unwrap_or(*desc);
                        match ocol {
                            WinCol::I(v) | WinCol::T(v) if v.len() >= n => {
                                identity_ordered_i64(v, segs, *desc, nffe, cancel)
                            }
                            WinCol::F(v) if v.len() >= n => {
                                identity_ordered_f64(v, segs, *desc, nffe, cancel)
                            }
                            _ => Some(false),
                        }
                    }
                    _ => Some(false),
                };
                let ordered = ordered_opt?;
                identity_cache.key = Some(cache_key);
                identity_cache.segments = segments.clone();
                identity_cache.ordered = ordered;
                (segments, ordered)
            };
            if let (Some(segs), true) = (segments, ordered) {
                let mut outv = vec![f64::NAN; n];
                if matches!(def.func, WindowFunc::Lag | WindowFunc::Lead) {
                    let is_lag = matches!(def.func, WindowFunc::Lag);
                    // u64 compare: an offset above the segment length
                    // (incl. above i64::MAX) stays "always out of
                    // range", never wraps. `outv` is pre-filled with
                    // NaN, so only in-range rows are written; NaNs are
                    // normalized to canonical `f64::NAN` per element,
                    // exactly as the old per-row kernel did.
                    let off = def.offset;
                    for &(gs, ge) in &segs {
                        if cancelled_at(gs) {
                            return None;
                        }
                        let m = ge - gs;
                        if m == 0 || off >= m as u64 {
                            continue;
                        }
                        if off == 0 {
                            for (ci, dst_chunk) in outv[gs..ge].chunks_mut(CHUNK_ROWS).enumerate() {
                                if cancelled_at(gs + ci * CHUNK_ROWS) {
                                    return None;
                                }
                                let src_start = gs + ci * CHUNK_ROWS;
                                let src = &vals[src_start..src_start + dst_chunk.len()];
                                for (d, &s) in dst_chunk.iter_mut().zip(src.iter()) {
                                    *d = s;
                                }
                            }
                        } else {
                            let offu = off as usize;
                            if is_lag {
                                for (ci, dst_chunk) in
                                    outv[gs + offu..ge].chunks_mut(CHUNK_ROWS).enumerate()
                                {
                                    if cancelled_at(gs + offu + ci * CHUNK_ROWS) {
                                        return None;
                                    }
                                    let src_start = gs + ci * CHUNK_ROWS;
                                    let src = &vals[src_start..src_start + dst_chunk.len()];
                                    for (d, &s) in dst_chunk.iter_mut().zip(src.iter()) {
                                        *d = s;
                                    }
                                }
                            } else {
                                for (ci, dst_chunk) in
                                    outv[gs..ge - offu].chunks_mut(CHUNK_ROWS).enumerate()
                                {
                                    if cancelled_at(gs + ci * CHUNK_ROWS) {
                                        return None;
                                    }
                                    let src_start = gs + offu + ci * CHUNK_ROWS;
                                    let src = &vals[src_start..src_start + dst_chunk.len()];
                                    for (d, &s) in dst_chunk.iter_mut().zip(src.iter()) {
                                        *d = s;
                                    }
                                }
                            }
                        }
                    }
                } else if let WindowFunc::Agg(func) = &def.func {
                    let is_avg = matches!(func, AggFunc::Avg);
                    let fr = def.frame.as_ref().unwrap();
                    // Trailing / unbounded frames keep a compensated
                    // running accumulator while avoiding the per-segment
                    // `m+1` prefix vectors: `UnboundedPreceding..CurrentRow`
                    // (and `Preceding(k)..CurrentRow` with `k >= m`, where
                    // the frame clamps to the segment start) needs only
                    // running scalars; a smaller `Preceding(k)` keeps a
                    // compensated sliding sum of the frame (add the
                    // entering row, compensated-subtract the leaving row).
                    // All other frames keep compensated prefix accumulators
                    // and subtract with `CompensatedSum::diff`. Plain f64
                    // prefixes discard the small part of a frame when a
                    // large pair cancels (F2). Offsets above `i64::MAX`
                    // also keep the prefix path below (its `as i64` frame
                    // arithmetic is preserved verbatim there).
                    let trailing_k: Option<Option<u64>> = match (&fr.start, &fr.end) {
                        (FrameBound::UnboundedPreceding, FrameBound::CurrentRow) => Some(None),
                        (FrameBound::Preceding(k), FrameBound::CurrentRow)
                            if *k <= i64::MAX as u64 =>
                        {
                            Some(Some(*k))
                        }
                        _ => None,
                    };
                    for &(gs, ge) in &segs {
                        if cancelled_at(gs) {
                            return None;
                        }
                        let m = ge - gs;
                        enum Trail {
                            Unbounded,
                            Ring(usize),
                            Prefix,
                        }
                        let mode = match trailing_k {
                            Some(None) => Trail::Unbounded,
                            Some(Some(k)) if k >= m as u64 => Trail::Unbounded,
                            Some(Some(k)) => Trail::Ring(k as usize),
                            None => Trail::Prefix,
                        };
                        match mode {
                            Trail::Unbounded => {
                                // Plain-f64 lane for large segments
                                // (see `WINDOW_PLAIN_MIN_SEGMENT`);
                                // any risk declines to the compensated
                                // loop below over the whole segment.
                                let mut plain_ok = m >= WINDOW_PLAIN_MIN_SEGMENT;
                                if plain_ok {
                                    let mut s = 0.0f64;
                                    let mut peak = 0.0f64;
                                    let mut risk_limit = 0.0f64;
                                    let mut cnt = 0u64;
                                    for (i, &x) in vals[gs..ge].iter().enumerate() {
                                        if i & 1023 == 0 && cancelled_at(gs + i) {
                                            return None;
                                        }
                                        let bits = x.to_bits();
                                        if bits != FLOAT_NULL_BITS {
                                            if bits & 0x7ff0_0000_0000_0000 == 0x7ff0_0000_0000_0000
                                            {
                                                plain_ok = false;
                                                break;
                                            }
                                            s += x;
                                            cnt += 1;
                                            let a = x.abs();
                                            if a > peak {
                                                peak = a;
                                                risk_limit = peak * WINDOW_RISK_RATIO;
                                            }
                                            if !s.is_finite() {
                                                plain_ok = false;
                                                break;
                                            }
                                        }
                                        if cnt > 0 {
                                            if peak > 0.0 && s.abs() <= risk_limit {
                                                plain_ok = false;
                                                break;
                                            }
                                            outv[gs + i] = rel_float_store(if is_avg {
                                                s / cnt as f64
                                            } else {
                                                s
                                            });
                                        }
                                    }
                                }
                                if !plain_ok {
                                    let mut acc = CompensatedSum::default();
                                    let mut cnt = 0u64;
                                    for (i, &x) in vals[gs..ge].iter().enumerate() {
                                        if cancelled_at(gs + i) {
                                            return None;
                                        }
                                        if !rel_float_is_null(x) {
                                            acc.push(x);
                                            cnt += 1;
                                        }
                                        if cnt > 0 {
                                            let s = acc.total();
                                            outv[gs + i] = rel_float_store(if is_avg {
                                                s / cnt as f64
                                            } else {
                                                s
                                            });
                                        }
                                    }
                                }
                            }
                            Trail::Ring(k) => {
                                // `ROWS BETWEEN k PRECEDING AND CURRENT ROW`:
                                // a compensated sliding sum of the frame.
                                // Adding/removing avoids the lossy difference
                                // of two corrupted f64 prefixes. Large
                                // segments run the plain-f64 lane first
                                // (see `WINDOW_PLAIN_MIN_SEGMENT`) and
                                // decline to this compensated loop.
                                let mut plain_ok = m >= WINDOW_PLAIN_MIN_SEGMENT;
                                if plain_ok {
                                    let mut s = 0.0f64;
                                    let mut peak = 0.0f64;
                                    // Cached `peak * WINDOW_RISK_RATIO`,
                                    // recomputed only when `peak`
                                    // grows: bit-identical to the
                                    // per-row `window_plain_risky`
                                    // product, so the fallback trigger
                                    // is unchanged, just cheaper.
                                    let mut risk_limit = 0.0f64;
                                    let mut cnt = 0u64;
                                    for (i, &x) in vals[gs..ge].iter().enumerate() {
                                        if i & 1023 == 0 && cancelled_at(gs + i) {
                                            return None;
                                        }
                                        // One bit test classifies NULL
                                        // and non-finite together.
                                        let bits = x.to_bits();
                                        if bits != FLOAT_NULL_BITS {
                                            if bits & 0x7ff0_0000_0000_0000 == 0x7ff0_0000_0000_0000
                                            {
                                                plain_ok = false;
                                                break;
                                            }
                                            s += x;
                                            cnt += 1;
                                            let a = x.abs();
                                            if a > peak {
                                                peak = a;
                                                risk_limit = peak * WINDOW_RISK_RATIO;
                                            }
                                        }
                                        if i > k {
                                            let old = vals[gs + i - k - 1];
                                            if !rel_float_is_null(old) {
                                                s -= old;
                                                cnt -= 1;
                                            }
                                        }
                                        if cnt > 0 {
                                            if !s.is_finite()
                                                || (peak > 0.0 && s.abs() <= risk_limit)
                                            {
                                                plain_ok = false;
                                                break;
                                            }
                                            outv[gs + i] = rel_float_store(if is_avg {
                                                s / cnt as f64
                                            } else {
                                                s
                                            });
                                        }
                                    }
                                }
                                if !plain_ok {
                                    let mut acc = CompensatedSum::default();
                                    let mut cnt = 0u64;
                                    for (i, &x) in vals[gs..ge].iter().enumerate() {
                                        if cancelled_at(gs + i) {
                                            return None;
                                        }
                                        if !rel_float_is_null(x) {
                                            acc.push(x);
                                            cnt += 1;
                                        }
                                        if i > k {
                                            let old = vals[gs + i - k - 1];
                                            if !rel_float_is_null(old) {
                                                acc.remove(old);
                                                cnt -= 1;
                                            }
                                        }
                                        if cnt > 0 {
                                            let s = acc.total();
                                            outv[gs + i] = rel_float_store(if is_avg {
                                                s / cnt as f64
                                            } else {
                                                s
                                            });
                                        }
                                    }
                                }
                            }
                            Trail::Prefix => {
                                // Large segments run a plain-f64 prefix
                                // lane first (see
                                // `WINDOW_PLAIN_MIN_SEGMENT`): a frame sum
                                // at most 1e-9 of the larger prefix it was
                                // differenced from is a cancellation risk
                                // and declines to the compensated prefix
                                // loop below over the whole segment.
                                let mut plain_ok = m >= WINDOW_PLAIN_MIN_SEGMENT;
                                let mi = m as i64;
                                if plain_ok {
                                    let mut pref = vec![0.0f64; m + 1];
                                    let mut cnt = vec![0u64; m + 1];
                                    for i in 0..m {
                                        if i & 1023 == 0 && cancelled_at(gs + i) {
                                            return None;
                                        }
                                        let x = vals[gs + i];
                                        pref[i + 1] = pref[i];
                                        cnt[i + 1] = cnt[i];
                                        if !rel_float_is_null(x) {
                                            if window_plain_nonfinite(x) {
                                                plain_ok = false;
                                                break;
                                            }
                                            pref[i + 1] += x;
                                            cnt[i + 1] += 1;
                                            if !pref[i + 1].is_finite() {
                                                plain_ok = false;
                                                break;
                                            }
                                        }
                                    }
                                    if plain_ok {
                                        for i in 0..m {
                                            if i & 1023 == 0 && cancelled_at(gs + i) {
                                                return None;
                                            }
                                            let ii = i as i64;
                                            let l_raw = match &fr.start {
                                                FrameBound::UnboundedPreceding => 0,
                                                FrameBound::Preceding(k) => ii - *k as i64,
                                                FrameBound::CurrentRow => ii,
                                                FrameBound::Following(k) => ii + *k as i64,
                                                FrameBound::UnboundedFollowing => mi,
                                                // RANGE-offset frames decline above.
                                                FrameBound::RangePreceding(_)
                                                | FrameBound::RangeFollowing(_) => 0,
                                            };
                                            let r_raw = match &fr.end {
                                                FrameBound::UnboundedPreceding => -1,
                                                FrameBound::Preceding(k) => ii - *k as i64,
                                                FrameBound::CurrentRow => ii,
                                                FrameBound::Following(k) => ii + *k as i64,
                                                FrameBound::UnboundedFollowing => mi - 1,
                                                FrameBound::RangePreceding(_)
                                                | FrameBound::RangeFollowing(_) => -1,
                                            };
                                            if l_raw <= r_raw && r_raw >= 0 && l_raw < mi {
                                                let l = l_raw.max(0) as usize;
                                                let r = r_raw.min(mi - 1) as usize;
                                                let c = cnt[r + 1] - cnt[l];
                                                if c > 0 {
                                                    let s = pref[r + 1] - pref[l];
                                                    let peak = pref[r + 1].abs().max(pref[l].abs());
                                                    if window_plain_risky(s, peak) {
                                                        plain_ok = false;
                                                        break;
                                                    }
                                                    outv[gs + i] = rel_float_store(if is_avg {
                                                        s / c as f64
                                                    } else {
                                                        s
                                                    });
                                                }
                                            }
                                        }
                                    }
                                }
                                if !plain_ok {
                                    // Compensated prefix accumulators; the frame
                                    // is subtracted with a compensated diff.
                                    let mut pref = vec![CompensatedSum::default(); m + 1];
                                    let mut cnt = vec![0u64; m + 1];
                                    for i in 0..m {
                                        if cancelled_at(gs + i) {
                                            return None;
                                        }
                                        let x = vals[gs + i];
                                        pref[i + 1] = pref[i];
                                        cnt[i + 1] = cnt[i];
                                        if !rel_float_is_null(x) {
                                            pref[i + 1].push(x);
                                            cnt[i + 1] += 1;
                                        }
                                    }
                                    for i in 0..m {
                                        if cancelled_at(gs + i) {
                                            return None;
                                        }
                                        let ii = i as i64;
                                        let l_raw = match &fr.start {
                                            FrameBound::UnboundedPreceding => 0,
                                            FrameBound::Preceding(k) => ii - *k as i64,
                                            FrameBound::CurrentRow => ii,
                                            FrameBound::Following(k) => ii + *k as i64,
                                            FrameBound::UnboundedFollowing => mi,
                                            // RANGE-offset frames decline above.
                                            FrameBound::RangePreceding(_)
                                            | FrameBound::RangeFollowing(_) => 0,
                                        };
                                        let r_raw = match &fr.end {
                                            FrameBound::UnboundedPreceding => -1,
                                            FrameBound::Preceding(k) => ii - *k as i64,
                                            FrameBound::CurrentRow => ii,
                                            FrameBound::Following(k) => ii + *k as i64,
                                            FrameBound::UnboundedFollowing => mi - 1,
                                            FrameBound::RangePreceding(_)
                                            | FrameBound::RangeFollowing(_) => -1,
                                        };
                                        if l_raw <= r_raw && r_raw >= 0 && l_raw < mi {
                                            let l = l_raw.max(0) as usize;
                                            let r = r_raw.min(mi - 1) as usize;
                                            let c = cnt[r + 1] - cnt[l];
                                            if c > 0 {
                                                let s = CompensatedSum::diff(pref[r + 1], pref[l]);
                                                outv[gs + i] = rel_float_store(if is_avg {
                                                    s / c as f64
                                                } else {
                                                    s
                                                });
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                return Some(RelCol::Float(outv));
            }
        }
    }

    let mut out = RelCol::empty_like(def.ty);
    if n == 0 {
        return Some(out);
    }
    out.extend_nulls(n);

    // Partition permutation (stable: input order inside each group)
    // + segments in perm order. Phase 7f E: reuse across window
    // definitions with the same partition column via `perm_cache`;
    // the local perm is a clone because the per-segment order sort
    // below mutates it in place, and the cached copy must stay
    // pristine. For a symbol partition the segments come straight
    // from the counting-sort offsets (non-empty slots, in slot
    // order) instead of a second `packed()` scan over every row.
    let (mut perm, segments): (Vec<u32>, Vec<(usize, usize)>) = if perm_cache.key
        == Some(part_col_idx)
    {
        (perm_cache.perm.clone(), perm_cache.segments.clone())
    } else {
        let mut perm: Vec<u32> = Vec::with_capacity(n);
        let mut symbol_segments: Option<Vec<(usize, usize)>> = None;
        match &part_col {
            None => perm.extend(0..n as u32),
            Some(WinCol::S(ids)) => {
                // Tagged dual ids (ARENA_TAG | index) would size
                // the counting array at ~2^31 slots, and grouping
                // by raw id would split a plain/tagged pair of one
                // text into two partitions. Remap the column to
                // effective ids first (twins merge on the live id,
                // tagged-only texts take their merged-space slot;
                // resolution is cached per distinct tagged id), and
                // let the plain counting/sparse arms below run on
                // the remapped slice unchanged. A merely sparse
                // *plain* id range keeps the sort-perm arm as before.
                let eff_ids: Vec<u32>;
                let ids: &[u32] = if dict.is_dual()
                    && ids
                        .iter()
                        .take(n)
                        .any(|&id| id & crate::sql::catalog::ARENA_TAG != 0)
                {
                    let mut cache = fx_map_with_capacity(64);
                    let mut eff = Vec::with_capacity(n);
                    for (i, &id) in ids.iter().take(n).enumerate() {
                        if i & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
                            return None;
                        }
                        eff.push(effective_symbol_id(id, dict, &mut cache));
                    }
                    eff_ids = eff;
                    &eff_ids
                } else {
                    ids
                };
                // Counting sort by symbol id (NULL group last).
                let mut max_id: Option<u32> = None;
                for (i, &id) in ids.iter().take(n).enumerate() {
                    if i & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
                        return None;
                    }
                    if id != SYMBOL_NULL {
                        max_id = Some(max_id.map_or(id, |m: u32| m.max(id)));
                    }
                }
                // Safety decline: a tagged id reaching here was not
                // remapped (non-dual snapshot), so counting-sort
                // would allocate ~2^31 slots. The generic path
                // partitions by resolved value instead.
                if max_id.is_some_and(|m| m >= crate::sql::catalog::ARENA_TAG) {
                    return None;
                }
                if max_id.is_some_and(|m| (m as usize) > n.saturating_mul(4).saturating_add(8192))
                    && ids.len() >= n
                {
                    perm.extend(0..n as u32);
                    if cancel.is_some() {
                        if merge_sort_cancellable(
                            &mut perm,
                            |&a, &b| (ids[a as usize], a).cmp(&(ids[b as usize], b)),
                            cancel,
                        )
                        .is_err()
                        {
                            return None;
                        }
                    } else {
                        perm.sort_unstable_by_key(|&row| (ids[row as usize], row));
                    }
                    let mut segs: Vec<(usize, usize)> = Vec::new();
                    let mut s = 0usize;
                    while s < n {
                        let id = ids[perm[s] as usize];
                        let mut e = s + 1;
                        while e < n && ids[perm[e] as usize] == id {
                            if cancelled_at(e) {
                                return None;
                            }
                            e += 1;
                        }
                        segs.push((s, e));
                        s = e;
                    }
                    symbol_segments = Some(segs);
                } else {
                    let slots = max_id.map_or(1, |m| m as usize + 2);
                    let mut counts = vec![0usize; slots];
                    let slot_of = |id: u32, slots: usize| -> usize {
                        if id == SYMBOL_NULL {
                            slots - 1
                        } else {
                            id as usize
                        }
                    };
                    for (i, &id) in ids.iter().take(n).enumerate() {
                        if i & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
                            return None;
                        }
                        counts[slot_of(id, slots)] += 1;
                    }
                    let mut offsets = vec![0usize; slots];
                    let mut run = 0usize;
                    for i in 0..slots {
                        if i & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
                            return None;
                        }
                        offsets[i] = run;
                        run += counts[i];
                    }
                    // Segments = non-empty slots in slot order
                    // (id ascending, NULL group last) — exactly the
                    // boundaries the old packed() scan found.
                    symbol_segments = Some(
                        (0..slots)
                            .filter(|&i| counts[i] > 0)
                            .map(|i| (offsets[i], offsets[i] + counts[i]))
                            .collect(),
                    );
                    perm.resize(n, 0);
                    let mut cursor = offsets;
                    for (row, &id) in ids.iter().take(n).enumerate() {
                        if cancelled_at(row) {
                            return None;
                        }
                        let slot = slot_of(id, slots);
                        perm[cursor[slot]] = row as u32;
                        cursor[slot] += 1;
                    }
                }
            }
            Some(col) => {
                perm.extend(0..n as u32);
                let mut keys: Vec<Option<u64>> = Vec::with_capacity(n);
                for row in 0..n {
                    if cancelled_at(row) {
                        return None;
                    }
                    keys.push(col.packed(row));
                }
                if cancel.is_some() {
                    // Cancellable merge sort replaces the
                    // uninterruptible library sort; the row
                    // tiebreaker keeps the total order identical.
                    if merge_sort_cancellable(
                        &mut perm,
                        |&a, &b| {
                            let ka = keys[a as usize];
                            let kb = keys[b as usize];
                            (ka.is_none(), ka.unwrap_or(0), a).cmp(&(
                                kb.is_none(),
                                kb.unwrap_or(0),
                                b,
                            ))
                        },
                        cancel,
                    )
                    .is_err()
                    {
                        return None;
                    }
                } else {
                    perm.sort_unstable_by_key(|&row| {
                        let k = keys[row as usize];
                        (k.is_none(), k.unwrap_or(0), row)
                    });
                }
            }
        }

        let segments = match symbol_segments {
            Some(s) => s,
            None => {
                // Partition segments in perm order (packed scan).
                let mut segments: Vec<(usize, usize)> = Vec::new();
                let mut s = 0usize;
                while s < n {
                    let mut e = s + 1;
                    if let Some(col) = &part_col {
                        let first = col.packed(perm[s] as usize);
                        while e < n && col.packed(perm[e] as usize) == first {
                            if cancelled_at(e) {
                                return None;
                            }
                            e += 1;
                        }
                    } else {
                        e = n;
                    }
                    segments.push((s, e));
                    s = e;
                }
                segments
            }
        };
        perm_cache.key = Some(part_col_idx);
        perm_cache.perm = perm.clone();
        perm_cache.segments = segments.clone();
        // Invariant the window already-ordered skips rely on
        // for their FAST path (LOW-3): within a partition
        // segment, rows are row-id ascending (stable counting
        // sort / identity / (key,row) total-order sort above).
        // The skips check the tiebreak themselves regardless;
        // this assertion makes a future perm source that is
        // merely key-sorted fail loudly in debug builds.
        #[cfg(debug_assertions)]
        if let Some(col) = &part_col {
            for &(gs, ge) in &segments {
                for p in gs + 1..ge {
                    if col.packed(perm[p - 1] as usize) == col.packed(perm[p] as usize) {
                        debug_assert!(
                            perm[p - 1] < perm[p],
                            "window perm segment is not row-id ascending within its partition"
                        );
                    }
                }
            }
        }
        (perm, segments)
    };

    // Segment kernels run sequentially for small inputs (the
    // original loop: per-segment already-ordered check, then the
    // kernel writing into the output column by original row) or in
    // parallel across segments for large ones (segments sorted by
    // packed order keys in parallel, kernels writing a
    // perm-ordered buffer slice per segment, then one scatter back
    // to original row order). Segments are independent once the
    // permutation fixed partition+order, so results are
    // thread-count invariant either way. Both paths share the
    // per-segment kernel body below through its `emit(pos, value)`
    // sink (pos = position in the segment's sorted order).
    let use_parallel = n >= 8192;
    let result: Option<RelCol> = if use_parallel {
        if let Some((ocol, desc, nulls_first)) = &order {
            let nulls_first_eff = nulls_first.unwrap_or(*desc);
            let parts = split_by_segments(&mut perm, &segments)?;
            let sorted_ok = parts
                .into_par_iter()
                .map(|seg| -> Option<()> {
                    if cancel.is_some_and(|t| t.is_cancelled()) {
                        return None;
                    }
                    let m = seg.len();
                    if m <= 1 {
                        return Some(());
                    }
                    let oriented = |row: usize| -> (u8, u64) {
                        match ocol.packed(row) {
                            None => (if nulls_first_eff { 0u8 } else { 1u8 }, 0u64),
                            Some(p) => (
                                if nulls_first_eff { 1u8 } else { 0u8 },
                                if *desc { !p } else { p },
                            ),
                        }
                    };
                    // The counting-sort permutation already groups
                    // rows by partition key in storage order; when
                    // storage order within the segment is nondecreasing
                    // in the order key (the common clustered/time-ordered
                    // case, Q17/Q18), the sort is a no-op - verify with
                    // one adjacent-pair scan instead of allocating keys
                    // and sorting every row again.
                    let mut already = true;
                    let mut prev = oriented(seg[0] as usize);
                    for pos in 1..m {
                        if pos & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
                            return None;
                        }
                        let row = seg[pos] as usize;
                        let cur = oriented(row);
                        if cur < prev || (cur == prev && seg[pos] < seg[pos - 1]) {
                            already = false;
                            break;
                        }
                        prev = cur;
                    }
                    if already {
                        return Some(());
                    }
                    // Packed order key in one u128: rank bits (NULL
                    // placement), oriented key bits, then the row id
                    // (the stable tiebreaker), so one tuple sort
                    // reproduces the `(rank, bits, row)` order.
                    let mut keys: Vec<(u128, u32)> = Vec::with_capacity(m);
                    for (pos, &row) in seg.iter().enumerate() {
                        if pos & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
                            return None;
                        }
                        let (rank, bits) = oriented(row as usize);
                        let key = ((rank as u128) << 96) | ((bits as u128) << 32) | u128::from(row);
                        keys.push((key, row));
                    }
                    if cancel.is_some() {
                        // A giant segment used to call `sort_unstable`
                        // here, an uninterruptible O(m log m) library
                        // sort that ignored the token (the defect: a
                        // cancel/timeout during a multi-million-row
                        // segment returned the full result). The packed
                        // key includes the row id, so the total order
                        // is unique and the stable cancellable merge
                        // sort produces exactly the same permutation.
                        if merge_sort_cancellable(&mut keys, |a, b| a.0.cmp(&b.0), cancel).is_err()
                        {
                            return None;
                        }
                    } else {
                        // No token: keep the fast library sort (the
                        // benchmark/library path pays nothing).
                        keys.sort_unstable();
                    }
                    for (slot, &(_, row)) in seg.iter_mut().zip(keys.iter()) {
                        *slot = row;
                    }
                    Some(())
                })
                .collect::<Option<Vec<()>>>()
                .is_some();
            if !sorted_ok {
                return None;
            }
        }
        match RelCol::empty_like(def.ty) {
            RelCol::Float(_) => {
                let buf = run_parallel(
                    def,
                    &perm,
                    &segments,
                    &arg_col,
                    &default_col,
                    &order,
                    cancel,
                    f64::NAN,
                    |slot: &mut f64, v| {
                        *slot = match v {
                            WVal::F(x) => rel_float_store(x),
                            WVal::I(x) | WVal::T(x) => x as f64,
                            _ => f64::NAN,
                        };
                    },
                )?;
                Some(RelCol::Float(buf))
            }
            RelCol::Long(_) => {
                let buf = run_parallel(
                    def,
                    &perm,
                    &segments,
                    &arg_col,
                    &default_col,
                    &order,
                    cancel,
                    LONG_NULL,
                    |slot: &mut i64, v| {
                        *slot = match v {
                            WVal::I(x) | WVal::T(x) => x,
                            _ => LONG_NULL,
                        };
                    },
                )?;
                Some(RelCol::Long(buf))
            }
            RelCol::Bool(_) => {
                let buf = run_parallel(
                    def,
                    &perm,
                    &segments,
                    &arg_col,
                    &default_col,
                    &order,
                    cancel,
                    None,
                    |slot: &mut Option<bool>, v| {
                        *slot = match v {
                            WVal::B(b) => Some(b),
                            _ => None,
                        };
                    },
                )?;
                Some(RelCol::Bool(buf))
            }
            RelCol::Timestamp(_) => {
                let buf = run_parallel(
                    def,
                    &perm,
                    &segments,
                    &arg_col,
                    &default_col,
                    &order,
                    cancel,
                    i64::MIN,
                    |slot: &mut i64, v| {
                        *slot = match v {
                            WVal::T(x) => x,
                            _ => i64::MIN,
                        };
                    },
                )?;
                Some(RelCol::Timestamp(buf))
            }
            RelCol::Symbol(_) => {
                let buf = run_parallel(
                    def,
                    &perm,
                    &segments,
                    &arg_col,
                    &default_col,
                    &order,
                    cancel,
                    SYMBOL_NULL,
                    |slot: &mut u32, v| {
                        *slot = match v {
                            WVal::S(x) => x,
                            _ => SYMBOL_NULL,
                        };
                    },
                )?;
                Some(RelCol::Symbol(buf))
            }
            RelCol::Numeric(_) => {
                let buf = run_parallel(
                    def,
                    &perm,
                    &segments,
                    &arg_col,
                    &default_col,
                    &order,
                    cancel,
                    None,
                    |slot: &mut Option<Decimal>, v| {
                        *slot = match v {
                            WVal::I(x) => Some(Decimal::from_i64(x)),
                            WVal::F(x) => Some(Decimal::from_f64(x)),
                            WVal::D(m, s) => Some(Decimal::from_coeff16(m, i32::from(s))),
                            _ => None,
                        };
                    },
                )?;
                Some(RelCol::Numeric(buf))
            }
            RelCol::Text(_) => {
                let buf = run_parallel(
                    def,
                    &perm,
                    &segments,
                    &arg_col,
                    &default_col,
                    &order,
                    cancel,
                    None,
                    |slot: &mut Option<String>, _v| {
                        *slot = None;
                    },
                )?;
                Some(RelCol::Text(buf))
            }
            RelCol::Uuid(_) => {
                let buf = run_parallel(
                    def,
                    &perm,
                    &segments,
                    &arg_col,
                    &default_col,
                    &order,
                    cancel,
                    None,
                    |slot: &mut Option<crate::uuid::Uuid>, _v| {
                        *slot = None;
                    },
                )?;
                Some(RelCol::Uuid(buf))
            }
            RelCol::Interval(_) => {
                let buf = run_parallel(
                    def,
                    &perm,
                    &segments,
                    &arg_col,
                    &default_col,
                    &order,
                    cancel,
                    None,
                    |slot: &mut Option<crate::sql::tz::PgInterval>, _v| {
                        *slot = None;
                    },
                )?;
                Some(RelCol::Interval(buf))
            }
        }
    } else {
        for &(gs, ge) in &segments {
            if cancelled_at(gs) {
                return None;
            }
            let m = ge - gs;
            if m == 0 {
                continue;
            }
            // Order within the segment: skip the sort when already ordered.
            if let Some((ocol, desc, nulls_first)) = &order {
                let nulls_first_eff = nulls_first.unwrap_or(*desc);
                let oriented = |row: usize| -> (u8, u64) {
                    match ocol.packed(row) {
                        None => (if nulls_first_eff { 0 } else { 1 }, 0),
                        Some(p) => (
                            if nulls_first_eff { 1 } else { 0 },
                            if *desc { !p } else { p },
                        ),
                    }
                };
                // Mirror the parallel branch's check exactly,
                // INCLUDING the row-id tiebreak (LOW-3): equal
                // oriented keys must also be row-id ascending or
                // the sort is not a no-op. (Every perm segment is
                // row-id-ascending within equal keys by
                // construction today — stable counting sort,
                // identity, or (key,row) total-order sort — but
                // the skip must not silently depend on it: the
                // debug assertion below guards the invariant and
                // this check keeps the skip sound regardless.)
                let mut already = true;
                let mut prev = oriented(perm[gs] as usize);
                for p in 1..m {
                    if cancelled_at(gs + p) {
                        return None;
                    }
                    let cur = oriented(perm[gs + p] as usize);
                    if cur < prev || (cur == prev && perm[gs + p] < perm[gs + p - 1]) {
                        already = false;
                        break;
                    }
                    prev = cur;
                }
                debug_assert!(
                    !already
                        || (1..m).all(|p| {
                            let a = oriented(perm[gs + p - 1] as usize);
                            let b = oriented(perm[gs + p] as usize);
                            a < b || (a == b && perm[gs + p - 1] < perm[gs + p])
                        }),
                    "sequential window skip: segment marked already-ordered but \
                     order/tiebreak scan disagrees"
                );
                if !already {
                    let seg = perm.get_mut(gs..ge)?;
                    if cancel.is_some() {
                        // Cancellable merge sort (checked per chunk of
                        // merges); row tiebreaker keeps order identical.
                        if merge_sort_cancellable(
                            seg,
                            |&a, &b| (oriented(a as usize), a).cmp(&(oriented(b as usize), b)),
                            cancel,
                        )
                        .is_err()
                        {
                            return None;
                        }
                    } else {
                        seg.sort_unstable_by_key(|&row| (oriented(row as usize), row));
                    }
                }
            }
        }
        for &(gs, ge) in &segments {
            if cancelled_at(gs) {
                return None;
            }
            let sorted = &perm[gs..ge];
            let mut emit = |pos: usize, v: WVal| win_set(&mut out, sorted[pos] as usize, v);
            window_segment_kernel(
                def,
                &arg_col,
                &default_col,
                &order,
                sorted,
                gs,
                cancel,
                &mut emit,
            )?;
        }
        Some(out)
    };

    /// Split `buf` into one mutable slice per segment. Segments
    /// must tile `buf` contiguously from 0 (both segment builders
    /// guarantee this); anything else declines (`None`).
    fn split_by_segments<'a, T>(
        buf: &'a mut [T],
        segments: &[(usize, usize)],
    ) -> Option<Vec<&'a mut [T]>> {
        let total = buf.len();
        let mut parts: Vec<&mut [T]> = Vec::with_capacity(segments.len());
        let mut rest: &mut [T] = buf;
        let mut expect = 0usize;
        for &(gs, ge) in segments {
            if gs != expect || ge < gs {
                return None;
            }
            let (head, tail) = rest.split_at_mut(ge - gs);
            parts.push(head);
            rest = tail;
            expect = ge;
        }
        if expect != total {
            return None;
        }
        Some(parts)
    }

    /// Run the segment kernels in parallel over a perm-ordered
    /// output buffer (each segment owns a disjoint buffer slice),
    /// then scatter the buffer back to original row order. `init`
    /// is the NULL sentinel for the output kind (the sequential
    /// path's `extend_nulls` prefill); `set` mirrors `win_set`'s
    /// per-kind conversion of one emitted value. Any segment
    /// declining (cancellation, unsupported shape) declines the
    /// whole call.
    fn run_parallel<T, F>(
        def: &WindowDef,
        perm: &[u32],
        segments: &[(usize, usize)],
        arg_col: &Option<WinCol<'_>>,
        default_col: &Option<WinCol<'_>>,
        order: &Option<(WinCol<'_>, bool, Option<bool>)>,
        cancel: Option<&CancelToken>,
        init: T,
        set: F,
    ) -> Option<Vec<T>>
    where
        T: Clone + Default + Send,
        F: Fn(&mut T, WVal) + Sync,
    {
        let n = perm.len();
        let mut buf: Vec<T> = vec![init; n];
        let parts = split_by_segments(&mut buf, segments)?;
        parts
            .into_par_iter()
            .zip(segments.par_iter())
            .map(|(buf_seg, &(gs, ge))| {
                let sorted = &perm[gs..ge];
                let mut emit = |pos: usize, v: WVal| set(&mut buf_seg[pos], v);
                window_segment_kernel(
                    def,
                    arg_col,
                    default_col,
                    order,
                    sorted,
                    gs,
                    cancel,
                    &mut emit,
                )
            })
            .collect::<Option<Vec<()>>>()?;
        let mut outv: Vec<T> = vec![T::default(); n];
        // The scatter back to original row order is O(n): check the
        // token per chunk so a cancel landing during the scatter
        // still aborts promptly instead of finishing the whole pass.
        for (base, chunk) in perm.chunks(CHUNK_ROWS).enumerate() {
            if cancel.is_some_and(|t| t.is_cancelled()) {
                return None;
            }
            for (j, &row) in chunk.iter().enumerate() {
                let i = base * CHUNK_ROWS + j;
                outv[row as usize] = std::mem::take(&mut buf[i]);
            }
        }
        Some(outv)
    }

    /// One partition segment's kernel over its sorted rows;
    /// `emit(pos, value)` records the result for the row at sorted
    /// position `pos`. Shared by the sequential and parallel
    /// drivers above. This is the former in-loop body of
    /// `compute_window_column_fast`, with `win_set` by original row
    /// replaced by the position-based sink.
    fn window_segment_kernel<F: FnMut(usize, WVal)>(
        def: &WindowDef,
        arg_col: &Option<WinCol<'_>>,
        default_col: &Option<WinCol<'_>>,
        order: &Option<(WinCol<'_>, bool, Option<bool>)>,
        sorted: &[u32],
        gs: usize,
        cancel: Option<&CancelToken>,
        emit: &mut F,
    ) -> Option<()> {
        let cancelled_at =
            |i: usize| i & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled());
        let m = sorted.len();
        if m == 0 {
            return Some(());
        }

        // Financial window functions use typed scalar kernels over the
        // already-partitioned/ordered permutation. Any unsupported shape
        // declines here and is handled by the generic Value path.
        if matches!(
            def.func,
            WindowFunc::Moving(_) | WindowFunc::Deltas | WindowFunc::Ratios | WindowFunc::Fills
        ) {
            let Some(arg) = &arg_col else {
                return None;
            };
            compute_financial_window_typed(def, arg, sorted, gs, cancel, emit)?;
            return Some(());
        }

        // Peer groups over the order key (when needed).
        let need_peers = matches!(
            def.func,
            WindowFunc::Rank
                | WindowFunc::DenseRank
                | WindowFunc::PercentRank
                | WindowFunc::CumeDist
        ) || match &def.frame {
            None => !def.order_by.is_empty(),
            Some(fr) => !fr.rows,
        };
        // Lazy allocation (Phase 7c Q11): ROWS-frame lag/lead/avg
        // never read peer bounds; allocating two m-sized vecs per
        // segment per window was pure overhead there. Consumers use
        // `.get(..).unwrap_or(default)` fallbacks below.
        let mut peer_start: Vec<usize> = if need_peers {
            vec![0usize; m]
        } else {
            Vec::new()
        };
        let mut peer_end: Vec<usize> = if need_peers {
            vec![m - 1; m]
        } else {
            Vec::new()
        };
        if need_peers && m > 0 {
            if let Some((ocol, _, _)) = &order {
                let mut s = 0usize;
                while s < m {
                    if cancelled_at(gs + s) {
                        return None;
                    }
                    let first = ocol.packed(sorted[s] as usize);
                    let mut e = s + 1;
                    while e < m && ocol.packed(sorted[e] as usize) == first {
                        if cancelled_at(gs + e) {
                            return None;
                        }
                        e += 1;
                    }
                    for k in s..e {
                        if cancelled_at(gs + k) {
                            return None;
                        }
                        peer_start[k] = s;
                        peer_end[k] = e - 1;
                    }
                    s = e;
                }
            }
        }

        let frame_raw = |i: usize| -> (i64, i64) {
            let mi = m as i64;
            let ii = i as i64;
            match &def.frame {
                None => {
                    if def.order_by.is_empty() {
                        (0, mi - 1)
                    } else {
                        (0, peer_end.get(i).copied().unwrap_or(m - 1) as i64)
                    }
                }
                Some(fr) if fr.rows => {
                    let start = match fr.start {
                        FrameBound::UnboundedPreceding => 0,
                        FrameBound::Preceding(k) => ii - k as i64,
                        FrameBound::CurrentRow => ii,
                        FrameBound::Following(k) => ii + k as i64,
                        FrameBound::UnboundedFollowing => mi,
                        FrameBound::RangePreceding(_) | FrameBound::RangeFollowing(_) => 0,
                    };
                    let end = match fr.end {
                        FrameBound::UnboundedPreceding => -1,
                        FrameBound::Preceding(k) => ii - k as i64,
                        FrameBound::CurrentRow => ii,
                        FrameBound::Following(k) => ii + k as i64,
                        FrameBound::UnboundedFollowing => mi - 1,
                        FrameBound::RangePreceding(_) | FrameBound::RangeFollowing(_) => -1,
                    };
                    (start, end)
                }
                Some(fr) => {
                    let start = match fr.start {
                        FrameBound::UnboundedPreceding => 0,
                        FrameBound::CurrentRow => peer_start.get(i).copied().unwrap_or(0) as i64,
                        _ => 0,
                    };
                    let end = match fr.end {
                        FrameBound::CurrentRow => peer_end.get(i).copied().unwrap_or(m - 1) as i64,
                        FrameBound::UnboundedFollowing => mi - 1,
                        _ => mi - 1,
                    };
                    (start, end)
                }
            }
        };
        let frame_range = |i: usize| -> Option<(usize, usize)> {
            let (l, r) = frame_raw(i);
            if l > r || r < 0 || l >= m as i64 {
                return None;
            }
            Some((l.max(0) as usize, r.min(m as i64 - 1) as usize))
        };

        match &def.func {
            WindowFunc::RowNumber => {
                for pos in 0..m {
                    if cancelled_at(pos) {
                        return None;
                    }
                    emit(pos, WVal::I(pos as i64 + 1));
                }
            }
            WindowFunc::Rank | WindowFunc::DenseRank => {
                let mut dense: i64 = 0;
                let mut s = 0usize;
                while s < m {
                    if cancelled_at(s) {
                        return None;
                    }
                    dense += 1;
                    let v = if matches!(def.func, WindowFunc::Rank) {
                        WVal::I(s as i64 + 1)
                    } else {
                        WVal::I(dense)
                    };
                    let e = peer_end.get(s).copied().unwrap_or(m - 1);
                    for k in s..=e {
                        if cancelled_at(gs + k) {
                            return None;
                        }
                        emit(k, v);
                    }
                    s = e + 1;
                }
            }
            WindowFunc::Lag | WindowFunc::Lead => {
                let is_lag = matches!(def.func, WindowFunc::Lag);
                let Some(arg) = &arg_col else {
                    return None;
                };
                for (pos, &row) in sorted.iter().enumerate() {
                    if cancelled_at(pos) {
                        return None;
                    }
                    // i128: see the identity-path lag/lead note.
                    let target: i128 = if is_lag {
                        pos as i128 - def.offset as i128
                    } else {
                        pos as i128 + def.offset as i128
                    };
                    let v = if target >= 0 && target < m as i128 {
                        arg.scalar(sorted[target as usize] as usize)
                    } else if let Some(d) = &default_col {
                        d.scalar(row as usize)
                    } else {
                        WVal::Null
                    };
                    emit(pos, v);
                }
            }
            WindowFunc::FirstValue | WindowFunc::LastValue => {
                let Some(arg) = &arg_col else {
                    return None;
                };
                let first = matches!(def.func, WindowFunc::FirstValue);
                for pos in 0..m {
                    if cancelled_at(pos) {
                        return None;
                    }
                    let v = match frame_range(pos) {
                        Some((l, r)) => arg.scalar(sorted[if first { l } else { r }] as usize),
                        None => WVal::Null,
                    };
                    emit(pos, v);
                }
            }
            WindowFunc::Agg(func) => match func {
                AggFunc::Count => {
                    if def.star {
                        for pos in 0..m {
                            if cancelled_at(pos) {
                                return None;
                            }
                            let len = match frame_range(pos) {
                                Some((l, r)) => r - l + 1,
                                None => 0,
                            };
                            emit(pos, WVal::I(len as i64));
                        }
                    } else {
                        let Some(arg) = &arg_col else {
                            return None;
                        };
                        let mut pref = vec![0u64; m + 1];
                        for (i, &row) in sorted.iter().enumerate() {
                            if cancelled_at(i) {
                                return None;
                            }
                            pref[i + 1] = pref[i] + if arg.is_null(row as usize) { 0 } else { 1 };
                        }
                        for pos in 0..m {
                            if cancelled_at(pos) {
                                return None;
                            }
                            let c = match frame_range(pos) {
                                Some((l, r)) => pref[r + 1] - pref[l],
                                None => 0,
                            };
                            emit(pos, WVal::I(c as i64));
                        }
                    }
                }
                AggFunc::Sum if matches!(def.ty, SqlType::Float | SqlType::Real) => {
                    let Some(arg) = &arg_col else {
                        return None;
                    };
                    let rows_frame = matches!(&def.frame, Some(fr) if fr.rows && fr.exclude == WindowExclude::None);
                    if rows_frame {
                        window_sliding_rows_sum(
                            arg,
                            sorted,
                            &frame_range,
                            &cancelled_at,
                            false,
                            emit,
                        )?;
                    } else {
                        let mut pref = vec![CompensatedSum::default(); m + 1];
                        let mut cnt = vec![0u64; m + 1];
                        for (i, &row) in sorted.iter().enumerate() {
                            if cancelled_at(i) {
                                return None;
                            }
                            let (v, c) = arg.num_f64(row as usize);
                            pref[i + 1] = pref[i];
                            cnt[i + 1] = cnt[i] + c;
                            if c > 0 {
                                pref[i + 1].push(v);
                            }
                        }
                        for pos in 0..m {
                            if cancelled_at(pos) {
                                return None;
                            }
                            let v = match frame_range(pos) {
                                Some((l, r)) if cnt[r + 1] - cnt[l] > 0 => {
                                    WVal::F(CompensatedSum::diff(pref[r + 1], pref[l]))
                                }
                                _ => WVal::Null,
                            };
                            emit(pos, v);
                        }
                    }
                }
                AggFunc::Sum => {
                    let Some(arg) = &arg_col else {
                        return None;
                    };
                    let mut pref = vec![0i128; m + 1];
                    let mut cnt = vec![0u64; m + 1];
                    for (i, &row) in sorted.iter().enumerate() {
                        if cancelled_at(i) {
                            return None;
                        }
                        let (v, c) = arg.num_i128(row as usize);
                        pref[i + 1] = pref[i] + v;
                        cnt[i + 1] = cnt[i] + c;
                    }
                    for pos in 0..m {
                        if cancelled_at(pos) {
                            return None;
                        }
                        let v = match frame_range(pos) {
                            Some((l, r)) if cnt[r + 1] - cnt[l] > 0 => {
                                let s = pref[r + 1] - pref[l];
                                if matches!(def.ty, SqlType::Numeric(_)) {
                                    // sum(bigint) → exact numeric: the
                                    // i128 prefix is the PostgreSQL result,
                                    // never clamped to i64 (review item 3).
                                    WVal::D(s, 0)
                                } else {
                                    // sum(int)/sum(short) → bigint; the
                                    // accumulator already fits in i64.
                                    WVal::I(i64::try_from(s).unwrap_or(if s > 0 {
                                        i64::MAX
                                    } else {
                                        i64::MIN
                                    }))
                                }
                            }
                            _ => WVal::Null,
                        };
                        emit(pos, v);
                    }
                }
                AggFunc::Avg => {
                    let Some(arg) = &arg_col else {
                        return None;
                    };
                    if matches!(def.ty, SqlType::Numeric(_)) {
                        // avg(integer) → exact numeric, matching the
                        // scalar AVG kernel: i128 prefix sums divided
                        // with Decimal::div (scale 16). `WVal::D` keeps
                        // the typed kernel fast; a coefficient too wide
                        // for i128 declines to the generic path.
                        let mut pref = vec![0i128; m + 1];
                        let mut cnt = vec![0u64; m + 1];
                        for (i, &row) in sorted.iter().enumerate() {
                            if cancelled_at(i) {
                                return None;
                            }
                            let (v, c) = arg.num_i128(row as usize);
                            pref[i + 1] = pref[i] + v;
                            cnt[i + 1] = cnt[i] + c;
                        }
                        for pos in 0..m {
                            if cancelled_at(pos) {
                                return None;
                            }
                            let v = match frame_range(pos) {
                                Some((l, r)) => {
                                    let c = cnt[r + 1] - cnt[l];
                                    if c > 0 {
                                        let d = Decimal::from_i128(pref[r + 1] - pref[l])
                                            .div(&Decimal::from_u64(c))
                                            .ok()?;
                                        WVal::D(d.coeff_i128()?, d.scale() as i16)
                                    } else {
                                        WVal::Null
                                    }
                                }
                                None => WVal::Null,
                            };
                            emit(pos, v);
                        }
                    } else if matches!(&def.frame, Some(fr) if fr.rows && fr.exclude == WindowExclude::None)
                    {
                        // ROWS frame: sliding compensated add/remove
                        // (see `window_sliding_rows_sum`).
                        window_sliding_rows_sum(
                            arg,
                            sorted,
                            &frame_range,
                            &cancelled_at,
                            true,
                            emit,
                        )?;
                    } else {
                        // avg(float) / avg(int) with a float result keep
                        // the compensated f64 prefix path unchanged.
                        let mut pref = vec![CompensatedSum::default(); m + 1];
                        let mut cnt = vec![0u64; m + 1];
                        for (i, &row) in sorted.iter().enumerate() {
                            if cancelled_at(i) {
                                return None;
                            }
                            let (v, c) = arg.num_f64(row as usize);
                            pref[i + 1] = pref[i];
                            cnt[i + 1] = cnt[i] + c;
                            if c > 0 {
                                pref[i + 1].push(v);
                            }
                        }
                        for pos in 0..m {
                            if cancelled_at(pos) {
                                return None;
                            }
                            let v = match frame_range(pos) {
                                Some((l, r)) => {
                                    let c = cnt[r + 1] - cnt[l];
                                    if c > 0 {
                                        WVal::F(
                                            CompensatedSum::diff(pref[r + 1], pref[l]) / c as f64,
                                        )
                                    } else {
                                        WVal::Null
                                    }
                                }
                                None => WVal::Null,
                            };
                            emit(pos, v);
                        }
                    }
                }
                AggFunc::Min | AggFunc::Max => {
                    let want_min = matches!(func, AggFunc::Min);
                    let Some(arg) = &arg_col else {
                        return None;
                    };
                    let cmp_at = |a: usize, b: usize| -> std::cmp::Ordering {
                        match arg {
                            WinCol::F(v) => {
                                v[a].partial_cmp(&v[b]).unwrap_or(std::cmp::Ordering::Equal)
                            }
                            WinCol::I(v) => v[a].cmp(&v[b]),
                            WinCol::T(v) => v[a].cmp(&v[b]),
                            _ => std::cmp::Ordering::Equal,
                        }
                    };
                    let mut deque: std::collections::VecDeque<usize> =
                        std::collections::VecDeque::new();
                    let mut inserted: i64 = 0;
                    for pos in 0..m {
                        if cancelled_at(pos) {
                            return None;
                        }
                        let (_, raw_r) = frame_raw(pos);
                        let raw_r = raw_r.min(m as i64 - 1);
                        if raw_r >= inserted {
                            while inserted <= raw_r {
                                let p = inserted as usize;
                                let row_p = sorted[p] as usize;
                                if !arg.is_null(row_p) {
                                    while let Some(&back) = deque.back() {
                                        let ord = cmp_at(sorted[back] as usize, row_p);
                                        let worse = if want_min {
                                            ord == std::cmp::Ordering::Greater
                                        } else {
                                            ord == std::cmp::Ordering::Less
                                        };
                                        if worse {
                                            deque.pop_back();
                                        } else {
                                            break;
                                        }
                                    }
                                    deque.push_back(p);
                                }
                                inserted += 1;
                            }
                        }
                        let v = match frame_range(pos) {
                            Some((l, _)) => {
                                while matches!(deque.front(), Some(&f) if f < l) {
                                    deque.pop_front();
                                }
                                match deque.front() {
                                    Some(&f) if f >= l => arg.scalar(sorted[f] as usize),
                                    _ => WVal::Null,
                                }
                            }
                            None => WVal::Null,
                        };
                        emit(pos, v);
                    }
                }
                _ => return None,
            },
            WindowFunc::PercentRank => {
                for pos in 0..m {
                    if cancelled_at(pos) {
                        return None;
                    }
                    // (rank - 1) / (rows - 1); rank is the peer
                    // group's first position + 1. A single-row
                    // partition is defined as 0 by PostgreSQL.
                    emit(
                        pos,
                        WVal::F(if m <= 1 {
                            0.0
                        } else {
                            peer_start.get(pos).copied().unwrap_or(pos) as f64 / (m - 1) as f64
                        }),
                    );
                }
            }
            WindowFunc::CumeDist => {
                for pos in 0..m {
                    if cancelled_at(pos) {
                        return None;
                    }
                    let upto = peer_end.get(pos).copied().unwrap_or(pos);
                    emit(pos, WVal::F((upto + 1) as f64 / m as f64));
                }
            }
            WindowFunc::Ntile => {
                let buckets = def.offset.max(1) as usize;
                for pos in 0..m {
                    if cancelled_at(pos) {
                        return None;
                    }
                    emit(pos, WVal::I(ntile_bucket(pos, m, buckets) as i64));
                }
            }
            WindowFunc::NthValue => {
                let Some(arg) = &arg_col else {
                    return None;
                };
                for pos in 0..m {
                    if cancelled_at(pos) {
                        return None;
                    }
                    let v = match frame_range(pos) {
                        Some((l, r)) => {
                            // `offset` is the 1-based n from the
                            // frame's first row; compare in i128 so
                            // a huge literal cannot wrap.
                            let target = l as i128 + def.offset as i128 - 1;
                            if target >= l as i128 && target <= r as i128 {
                                arg.scalar(sorted[target as usize] as usize)
                            } else {
                                WVal::Null
                            }
                        }
                        None => WVal::Null,
                    };
                    emit(pos, v);
                }
            }
            // Financial windows are handled before this match; a decline
            // here routes them to the generic Value kernel.
            _ => return None,
        }
        Some(())
    }
    result
}
