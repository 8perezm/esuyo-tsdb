use super::*;

/// Specialised fused-filter sum over one 64-row window of `vals`
/// (the `PredDeleted` word-at-a-time path): `vals` starts at chunk
/// row `start`, and the predicate's key slice is windowed from the
/// same offset (the helpers zip, so they stop at `vals.len()`).
/// `None` for shapes with no specialised helper (the caller then
/// runs the generic per-row loop).
pub(super) fn sum_long_fused_window(
    pred: &FusedPred<'_>,
    vals: &[i64],
    start: usize,
) -> Option<(i128, u64)> {
    match pred {
        FusedPred::CmpF64(px, Some(c), op) => {
            let keys = &px[start.min(px.len())..];
            sum_long_f64_const_filtered(vals, keys, *c, *op)
        }
        FusedPred::CmpI64(px, Some(c), op) => {
            let keys = &px[start.min(px.len())..];
            Some(match op {
                BinaryOp::Eq => sum_long_i64_filtered(vals, keys, |v| v != LONG_NULL && v == *c),
                BinaryOp::NotEq => sum_long_i64_filtered(vals, keys, |v| v != LONG_NULL && v != *c),
                BinaryOp::Lt => sum_long_i64_filtered(vals, keys, |v| v != LONG_NULL && v < *c),
                BinaryOp::LtEq => sum_long_i64_filtered(vals, keys, |v| v != LONG_NULL && v <= *c),
                BinaryOp::Gt => sum_long_i64_filtered(vals, keys, |v| v != LONG_NULL && v > *c),
                BinaryOp::GtEq => sum_long_i64_filtered(vals, keys, |v| v != LONG_NULL && v >= *c),
                _ => return None,
            })
        }
        FusedPred::SymCmp(px, kind, negated) => {
            let keys = &px[start.min(px.len())..];
            Some(sum_long_sym_filtered(vals, keys, *kind, *negated))
        }
        _ => None,
    }
}

/// Compute one typed column per registered window function over `rel`
/// (rows are the WHERE-filtered base rows, in storage order).
fn compute_window_columns(
    plan: &SelectPlan,
    rel: &Relation,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Vec<RelCol>> {
    check_token(cancel)?;
    // Typed fast path for covered shapes (single plain partition key,
    // single plain numeric order key, plain-column argument); anything
    // else falls back to the generic Value-based implementation.
    let mut fast: Vec<RelCol> = Vec::with_capacity(plan.windows.len());
    let mut all_fast = true;
    // Phase 7f E (Q11): share the partition permutation/segments
    // across definitions partitioned by the same column instead of
    // rebuilding them (counting sort + packed scan) per function.
    let mut perm_cache = WindowPermCache::new();
    let mut identity_cache = WindowIdentityCache::new();
    for (wi, def) in plan.windows.iter().enumerate() {
        let t0 = exec_profile_enabled().then(std::time::Instant::now);
        // FILTERed first/last value windows ride the flag on
        // `arg2`; the typed kernels have no flag input, so they
        // decline here (in the caller, keeping
        // `compute_window_column_fast` itself main-identical)
        // to the generic kernel which honours it (#598/#626).
        let col = if matches!(def.func, WindowFunc::FirstValue | WindowFunc::LastValue)
            && def.arg2.is_some()
        {
            None
        } else {
            compute_window_column_fast(def, rel, dict, &mut perm_cache, &mut identity_cache, cancel)
        };
        // The fast path reports cancellation as a decline (`None`);
        // surface it here instead of falling through to generic.
        check_token(cancel)?;
        if let Some(t) = t0 {
            crate::log_line!(
                "[exec-profile] window[{wi}] func={:?} fast={} ms={:.3}",
                def.func,
                col.is_some(),
                t.elapsed().as_secs_f64() * 1e3
            );
        }
        match col {
            Some(col) => fast.push(col),
            None => {
                all_fast = false;
                break;
            }
        }
    }
    if all_fast {
        return Ok(fast);
    }
    compute_window_columns_generic(plan, rel, dict, now_ns, cancel)
}

/// Phase 7f E (Q11): single-entry cache of the pristine
/// (pre-order-sort) partition permutation + segments, shared across
/// window definitions over the same relation with the same partition
/// column. The counting-sort perm + `packed()` segment scan were
/// previously rebuilt per window function (Q11's lag + avg paid it
/// twice). Cloning the perm per definition (~4 B/row memcpy) is far
/// cheaper than the rebuild; the cached copy stays pristine because
/// each definition sorts its own clone in place. `key`: outer `None`
/// = empty cache, `Some(None)` = unpartitioned, `Some(Some(idx))` =
/// partitioned by plain column `idx`. The cache is created fresh per
/// `compute_window_columns` call over one relation, so a key match
/// implies identical partition keys.
pub(super) struct WindowPermCache {
    pub(super) key: Option<Option<usize>>,
    pub(super) perm: Vec<u32>,
    pub(super) segments: Vec<(usize, usize)>,
}

impl WindowPermCache {
    pub(super) fn new() -> Self {
        WindowPermCache {
            key: None,
            perm: Vec::new(),
            segments: Vec::new(),
        }
    }
}

/// Single-entry cache for the identity-order verdicts (storage-order
/// partition segments + within-segment order check), shared across
/// window definitions with the same partition column and order key:
/// Q11's lag and avg previously each paid a full segment scan plus a
/// full adjacent-pair order scan over the same slice. `key`:
/// `(partition col, order col, desc, nulls_first)` with `None`
/// components for absent partition/order keys; a `None` outer key
/// means empty cache. Created fresh per `compute_window_columns`
/// call over one relation, so a key match implies identical slices.
pub(super) type WindowIdentityKey = (Option<usize>, Option<usize>, bool, Option<bool>);

pub(super) struct WindowIdentityCache {
    pub(super) key: Option<WindowIdentityKey>,
    pub(super) segments: Option<Vec<(usize, usize)>>,
    pub(super) ordered: bool,
}

impl WindowIdentityCache {
    pub(super) fn new() -> Self {
        WindowIdentityCache {
            key: None,
            segments: None,
            ordered: false,
        }
    }
}

/// Typed trailing-window / row-to-row kernels over one partition segment.
/// `sorted` holds row indexes in window order; all arithmetic is on
/// typed scalars (`f64`, `i128`, typed sentinels) with no per-row `Value`.
pub(super) fn compute_financial_window_typed<F: FnMut(usize, WVal)>(
    def: &WindowDef,
    arg: &WinCol<'_>,
    sorted: &[u32],
    gs: usize,
    cancel: Option<&CancelToken>,
    emit: &mut F,
) -> Option<()> {
    let m = sorted.len();
    if m == 0 {
        return Some(());
    }
    let checked = |p: usize| p & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled());
    let win = (def.offset as usize).min(m).max(1);
    match &def.func {
        WindowFunc::Moving(func) => match func {
            AggFunc::Sum | AggFunc::Avg => {
                let is_avg = *func == AggFunc::Avg;
                if matches!(def.ty, SqlType::Float | SqlType::Real) {
                    // Sliding compensated sum: prefix-sum subtraction is
                    // lossy when large prefixes cancel (e.g. a +/-1e300
                    // pair in the frame), so add the entering row and
                    // compensated-subtract the leaving row instead.
                    //
                    // Fast lane (round-3 SPEED): when the argument is a
                    // plain float slice and every row so far was finite
                    // with no rescaling, keep the three compensated
                    // tiers in locals and cache entering values in a
                    // small ring for the leaving read. The arithmetic
                    // is operation-for-operation the `push_finite`
                    // exp==0 path (bit-identical results); the first
                    // non-finite or overflowing row re-enters the
                    // general `CompensatedSum` loop below.
                    let mut fast_slice: Option<&[f64]> = None;
                    if win <= 65536 {
                        if let WinCol::F(s) = arg {
                            fast_slice = Some(*s);
                        }
                    }
                    if let Some(s) = fast_slice {
                        // Large segments take the plain-f64 lane (see
                        // `WINDOW_PLAIN_MIN_SEGMENT`): `corr`/`corr2`
                        // stay zero and `sum` is the plain running
                        // total; non-finite input, overflow, or
                        // cancellation risk falls back to the
                        // compensated replay below.
                        let plain = m >= WINDOW_PLAIN_MIN_SEGMENT;
                        let mut peak = 0.0f64;
                        let ring_len = win + 1;
                        let mut ring = vec![(0.0f64, 0u64); ring_len];
                        let mut enter_slot = 0usize;
                        let mut leave_slot = 0usize;
                        let (mut sum, mut corr, mut corr2) = (0.0f64, 0.0f64, 0.0f64);
                        let mut c: u64 = 0;
                        let mut pos = 0usize;
                        while pos < m {
                            if checked(gs + pos) {
                                return None;
                            }
                            let raw = s[sorted[pos] as usize];
                            let (v, vc) = if rel_float_is_null(raw) {
                                (0.0, 0u64)
                            } else {
                                (raw, 1u64)
                            };
                            let (ov, oc) = if pos >= win {
                                let t = ring[leave_slot];
                                leave_slot += 1;
                                if leave_slot == ring_len {
                                    leave_slot = 0;
                                }
                                t
                            } else {
                                (0.0, 0u64)
                            };
                            ring[enter_slot] = (v, vc);
                            enter_slot += 1;
                            if enter_slot == ring_len {
                                enter_slot = 0;
                            }
                            // Stage both updates; discard on fallback.
                            let (mut s1, mut c1, mut c2) = (sum, corr, corr2);
                            let mut fallback = false;
                            if plain {
                                if vc > 0 {
                                    if window_plain_nonfinite(v) {
                                        fallback = true;
                                    } else {
                                        s1 += v;
                                        let a = v.abs();
                                        if a > peak {
                                            peak = a;
                                        }
                                    }
                                }
                                if !fallback && oc > 0 {
                                    s1 -= ov;
                                }
                                if !fallback {
                                    let new_c = c + vc - oc;
                                    if !s1.is_finite()
                                        || (new_c > 0 && window_plain_risky(s1, peak))
                                    {
                                        fallback = true;
                                    }
                                }
                            } else if vc > 0 {
                                if v.to_bits() & 0x7ff0_0000_0000_0000 != 0x7ff0_0000_0000_0000 {
                                    let (t, e) = CompensatedSum::two_sum(s1, v);
                                    if t.is_finite() {
                                        let (u, f) = CompensatedSum::two_sum(c1, e);
                                        s1 = t;
                                        c1 = u;
                                        c2 += f;
                                    } else {
                                        fallback = true;
                                    }
                                } else {
                                    fallback = true;
                                }
                            }
                            if !plain && !fallback && oc > 0 {
                                if ov.to_bits() & 0x7ff0_0000_0000_0000 != 0x7ff0_0000_0000_0000 {
                                    let (t, e) = CompensatedSum::two_sum(s1, -ov);
                                    if t.is_finite() {
                                        let (u, f) = CompensatedSum::two_sum(c1, e);
                                        s1 = t;
                                        c1 = u;
                                        c2 += f;
                                    } else {
                                        fallback = true;
                                    }
                                } else {
                                    fallback = true;
                                }
                            }
                            if fallback {
                                let mut acc =
                                    CompensatedSum::from_parts(sum, corr, corr2, 0, 0, 0, 0);
                                for pos2 in pos..m {
                                    if checked(gs + pos2) {
                                        return None;
                                    }
                                    let (v, vc) = arg.num_f64(sorted[pos2] as usize);
                                    if vc > 0 {
                                        acc.push(v);
                                        c += vc;
                                    }
                                    if pos2 >= win {
                                        let (ov, oc) = arg.num_f64(sorted[pos2 - win] as usize);
                                        if oc > 0 {
                                            acc.remove(ov);
                                            c -= oc;
                                        }
                                    }
                                    let v = if c == 0 {
                                        WVal::Null
                                    } else {
                                        let s = acc.total();
                                        WVal::F(if is_avg { s / c as f64 } else { s })
                                    };
                                    emit(pos2, v);
                                }
                                return Some(());
                            }
                            sum = s1;
                            corr = c1;
                            corr2 = c2;
                            c += vc;
                            c -= oc;
                            let v = if c == 0 {
                                WVal::Null
                            } else {
                                let t = (sum + corr) + corr2;
                                WVal::F(if is_avg { t / c as f64 } else { t })
                            };
                            emit(pos, v);
                            pos += 1;
                        }
                        return Some(());
                    }
                    let mut acc = CompensatedSum::default();
                    let mut c: u64 = 0;
                    for pos in 0..m {
                        if checked(gs + pos) {
                            return None;
                        }
                        let (v, vc) = arg.num_f64(sorted[pos] as usize);
                        if vc > 0 {
                            acc.push(v);
                            c += vc;
                        }
                        if pos >= win {
                            let (ov, oc) = arg.num_f64(sorted[pos - win] as usize);
                            if oc > 0 {
                                acc.remove(ov);
                                c -= oc;
                            }
                        }
                        let v = if c == 0 {
                            WVal::Null
                        } else {
                            let s = acc.total();
                            WVal::F(if is_avg { s / c as f64 } else { s })
                        };
                        emit(pos, v);
                    }
                } else {
                    let mut pref = vec![0i128; m + 1];
                    let mut cnt = vec![0u64; m + 1];
                    for i in 0..m {
                        if checked(gs + i) {
                            return None;
                        }
                        let (v, c) = arg.num_i128(sorted[i] as usize);
                        pref[i + 1] = pref[i] + v;
                        cnt[i + 1] = cnt[i] + c;
                    }
                    for pos in 0..m {
                        let l = pos.saturating_sub(win - 1);
                        let c = cnt[pos + 1] - cnt[l];
                        let v = if c == 0 {
                            WVal::Null
                        } else {
                            WVal::I(i128_to_i64_clamped(pref[pos + 1] - pref[l]))
                        };
                        emit(pos, v);
                    }
                }
            }
            AggFunc::Count => {
                let mut pref = vec![0u64; m + 1];
                for i in 0..m {
                    if checked(gs + i) {
                        return None;
                    }
                    pref[i + 1] = pref[i] + u64::from(!arg.is_null(sorted[i] as usize));
                }
                for pos in 0..m {
                    let l = pos.saturating_sub(win - 1);
                    emit(pos, WVal::I((pref[pos + 1] - pref[l]) as i64));
                }
            }
            AggFunc::Min | AggFunc::Max => {
                let want_min = *func == AggFunc::Min;
                let mut deque: std::collections::VecDeque<usize> =
                    std::collections::VecDeque::new();
                let mut inserted = 0usize;
                for pos in 0..m {
                    if checked(gs + pos) {
                        return None;
                    }
                    let r = pos.min(m - 1);
                    while inserted <= r {
                        let p = inserted;
                        let row = sorted[p] as usize;
                        if !arg.is_null(row) {
                            let v = arg.scalar(row);
                            while let Some(&back) = deque.back() {
                                let bv = arg.scalar(sorted[back] as usize);
                                let worse = if want_min {
                                    wval_cmp(bv, v) == std::cmp::Ordering::Greater
                                } else {
                                    wval_cmp(bv, v) == std::cmp::Ordering::Less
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
                    let l = pos.saturating_sub(win - 1);
                    while matches!(deque.front(), Some(&f) if f < l) {
                        deque.pop_front();
                    }
                    let v = match deque.front() {
                        Some(&f) if f >= l => arg.scalar(sorted[f] as usize),
                        _ => WVal::Null,
                    };
                    emit(pos, v);
                }
            }
            AggFunc::StddevSamp => {
                let mut shift = 0.0;
                for (i, &srow) in sorted.iter().enumerate() {
                    if checked(gs + i) {
                        return None;
                    }
                    let (v, c) = arg.num_f64(srow as usize);
                    if c > 0 && v.is_finite() {
                        shift = v;
                        break;
                    }
                }
                let mut s1 = vec![0f64; m + 1];
                let mut s2 = vec![0f64; m + 1];
                let mut cnt = vec![0u64; m + 1];
                let mut nfin = vec![0u64; m + 1];
                for i in 0..m {
                    if checked(gs + i) {
                        return None;
                    }
                    let (v, c) = arg.num_f64(sorted[i] as usize);
                    let d = if c == 0 || !v.is_finite() {
                        0.0
                    } else {
                        v - shift
                    };
                    s1[i + 1] = s1[i] + d;
                    s2[i + 1] = s2[i] + d * d;
                    cnt[i + 1] = cnt[i] + c;
                    nfin[i + 1] = nfin[i] + u64::from(c > 0 && !v.is_finite());
                }
                for pos in 0..m {
                    let l = pos.saturating_sub(win - 1);
                    let c = cnt[pos + 1] - cnt[l];
                    let v = if c < 2 {
                        WVal::Null
                    } else if nfin[pos + 1] > nfin[l] {
                        WVal::F(f64::NAN)
                    } else {
                        let a = s1[pos + 1] - s1[l];
                        let b = s2[pos + 1] - s2[l];
                        let var = clamp_var((b - a * a / c as f64) / (c - 1) as f64);
                        WVal::F(var.sqrt())
                    };
                    emit(pos, v);
                }
            }
            _ => return None,
        },
        WindowFunc::Deltas => {
            let mut prev: Option<WVal> = None;
            for (pos, &srow) in sorted.iter().enumerate() {
                if checked(gs + pos) {
                    return None;
                }
                let row = srow as usize;
                let cur = arg.scalar(row);
                let v = match prev {
                    Some(p) if !p.is_null_like() && !cur.is_null_like() => match (p, cur) {
                        (WVal::I(a), WVal::I(b)) => {
                            WVal::I(i128_to_i64_clamped(i128::from(b) - i128::from(a)))
                        }
                        (WVal::T(a), WVal::T(b)) => {
                            WVal::I(i128_to_i64_clamped(i128::from(b) - i128::from(a)))
                        }
                        (a, b) => WVal::F(as_f64_wval(b) - as_f64_wval(a)),
                    },
                    _ => WVal::Null,
                };
                emit(pos, v);
                prev = Some(cur);
            }
        }
        WindowFunc::Ratios => {
            let mut prev: Option<WVal> = None;
            for (pos, &srow) in sorted.iter().enumerate() {
                if checked(gs + pos) {
                    return None;
                }
                let row = srow as usize;
                let cur = arg.scalar(row);
                let v = match prev {
                    Some(p) if !p.is_null_like() && !cur.is_null_like() => {
                        let d = as_f64_wval(p);
                        if d == 0.0 {
                            WVal::Null
                        } else {
                            WVal::F(as_f64_wval(cur) / d)
                        }
                    }
                    _ => WVal::Null,
                };
                emit(pos, v);
                prev = Some(cur);
            }
        }
        WindowFunc::Fills => {
            let mut last: WVal = WVal::Null;
            for (idx, &row) in sorted.iter().enumerate() {
                if checked(gs + row as usize) {
                    return None;
                }
                let cur = arg.scalar(row as usize);
                if !cur.is_null_like() {
                    last = cur;
                }
                emit(idx, last);
            }
        }
        _ => return None,
    }
    Some(())
}

/// Minimum segment length for the plain-f64 sliding-window lane
/// (round-4 SPEED): below this the compensated accumulator is kept
/// bit-for-bit (the small-segment exactness tests pin it); at or
/// above it the sliding kernels run a plain running sum — the same
/// accumulate/inverse-transition arithmetic PostgreSQL's float8
/// window aggregates use — and decline to the compensated replay on
/// any non-finite input, overflow, or cancellation risk (running
/// total at most 1e-9 of the largest magnitude seen, where plain
/// subtraction may have discarded the small part).
pub(super) const WINDOW_PLAIN_MIN_SEGMENT: usize = 8192;
pub(super) const WINDOW_RISK_RATIO: f64 = 1e-9;

#[inline(always)]
pub(super) fn window_plain_nonfinite(x: f64) -> bool {
    x.to_bits() & 0x7ff0_0000_0000_0000 == 0x7ff0_0000_0000_0000
}

#[inline(always)]
pub(super) fn window_plain_risky(s: f64, peak: f64) -> bool {
    peak > 0.0 && s.abs() <= peak * WINDOW_RISK_RATIO
}

/// Sliding compensated sum/avg over a ROWS frame (round-3 SPEED):
/// frame bounds from `frame_range` are monotone in the row
/// position, so each row is pushed once (entering at the right
/// edge) and removed once (leaving at the left edge) instead of
/// the prefix-vector + per-row `CompensatedSum::diff`. Any
/// inconsistency (a left edge moving backwards, cancellation)
/// declines with `None` and the caller falls back to the generic
/// path, so results stay definitionally the compensated ones.
pub(super) fn window_sliding_rows_sum<F: FnMut(usize, WVal)>(
    arg: &WinCol<'_>,
    sorted: &[u32],
    frame_range: &dyn Fn(usize) -> Option<(usize, usize)>,
    cancelled_at: &dyn Fn(usize) -> bool,
    is_avg: bool,
    emit: &mut F,
) -> Option<()> {
    let m = sorted.len();
    if m >= WINDOW_PLAIN_MIN_SEGMENT {
        // Plain-f64 lane (see `WINDOW_PLAIN_MIN_SEGMENT`): any
        // non-finite input, overflow, or cancellation risk declines
        // with `None` and the caller recomputes compensated.
        let mut s = 0.0f64;
        let mut peak = 0.0f64;
        let mut c: u64 = 0;
        let mut added = 0usize;
        let mut removed = 0usize;
        for pos in 0..m {
            // Cancellation is batched in the plain lanes (the
            // `dyn Fn` check per row cost more than the arithmetic
            // it guards); detection latency is bounded and a hit
            // still declines to the compensated recompute.
            if pos & 1023 == 0 && cancelled_at(pos) {
                return None;
            }
            match frame_range(pos) {
                Some((l, r)) => {
                    if l < removed {
                        return None;
                    }
                    while added <= r {
                        let (v, vc) = arg.num_f64(sorted[added] as usize);
                        if vc > 0 {
                            if window_plain_nonfinite(v) {
                                return None;
                            }
                            s += v;
                            c += vc;
                            let a = v.abs();
                            if a > peak {
                                peak = a;
                            }
                        }
                        added += 1;
                    }
                    while removed < l {
                        let (v, vc) = arg.num_f64(sorted[removed] as usize);
                        if vc > 0 {
                            s -= v;
                            c -= vc;
                        }
                        removed += 1;
                    }
                    let v = if c == 0 {
                        WVal::Null
                    } else {
                        if !s.is_finite() || window_plain_risky(s, peak) {
                            return None;
                        }
                        WVal::F(if is_avg { s / c as f64 } else { s })
                    };
                    emit(pos, v);
                }
                None => {
                    while removed < added {
                        let (v, vc) = arg.num_f64(sorted[removed] as usize);
                        if vc > 0 {
                            s -= v;
                            c -= vc;
                        }
                        removed += 1;
                    }
                    emit(pos, WVal::Null);
                }
            }
        }
        return Some(());
    }
    let mut acc = CompensatedSum::default();
    let mut c: u64 = 0;
    let mut added = 0usize;
    let mut removed = 0usize;
    for pos in 0..m {
        if cancelled_at(pos) {
            return None;
        }
        match frame_range(pos) {
            Some((l, r)) => {
                if l < removed {
                    return None;
                }
                while added <= r {
                    let (v, vc) = arg.num_f64(sorted[added] as usize);
                    if vc > 0 {
                        acc.push(v);
                        c += vc;
                    }
                    added += 1;
                }
                while removed < l {
                    let (v, vc) = arg.num_f64(sorted[removed] as usize);
                    if vc > 0 {
                        acc.remove(v);
                        c -= vc;
                    }
                    removed += 1;
                }
                let v = if c == 0 {
                    WVal::Null
                } else {
                    let s = acc.total();
                    WVal::F(if is_avg { s / c as f64 } else { s })
                };
                emit(pos, v);
            }
            None => {
                // Empty frame: drain the accumulator so the next
                // non-empty frame starts from a clean state. A
                // later left edge before `removed` declines above.
                while removed < added {
                    let (v, vc) = arg.num_f64(sorted[removed] as usize);
                    if vc > 0 {
                        acc.remove(v);
                        c -= vc;
                    }
                    removed += 1;
                }
                emit(pos, WVal::Null);
            }
        }
    }
    Some(())
}

/// Exact numeric window `SUM`/`AVG` over one sorted partition
/// segment. The generic window arms previously ignored
/// `Value::Numeric` arguments (window sums over numeric columns
/// returned NULL); this helper computes checked same-scale `i128`
/// coefficient prefix sums (the aggregate path's construction),
/// falling back to exact `Decimal` prefix sums on overflow or
/// mixed scales. Callers route only numeric-argument windows here:
/// bigint/smallint windows keep their legacy paths and rendering
/// (`tests/q11_window.rs` pins them exactly).
fn window_num_sum_avg(
    result: &mut [Value],
    sorted: &[usize],
    arg_vals: &[Value],
    frames: &[Option<(usize, usize)>],
    is_avg: bool,
) -> Result<()> {
    let m = sorted.len();
    let mut scale: Option<i32> = None;
    for &row in sorted {
        if let Value::Numeric(d) = &arg_vals[row] {
            if !d.is_special() {
                scale = Some(d.scale());
                break;
            }
        }
    }
    let s = scale.unwrap_or(0);
    let mut coeffs: Vec<Option<i128>> = Vec::with_capacity(m);
    let mut all_coeff = true;
    for &row in sorted {
        let c = match &arg_vals[row] {
            Value::Null => None,
            Value::Numeric(d) => match d.coeff_i128_at_scale(s) {
                Some(v) => Some(v),
                None => {
                    all_coeff = false;
                    None
                }
            },
            Value::Long(x) => match Decimal::from_i64(*x).coeff_i128_at_scale(s) {
                Some(v) => Some(v),
                None => {
                    all_coeff = false;
                    None
                }
            },
            _ => {
                all_coeff = false;
                None
            }
        };
        coeffs.push(c);
    }
    if all_coeff {
        let mut pref = vec![0i128; m + 1];
        let mut cnt = vec![0u64; m + 1];
        let mut overflow = false;
        for (i, c) in coeffs.iter().enumerate() {
            cnt[i + 1] = cnt[i];
            pref[i + 1] = pref[i];
            if let Some(v) = c {
                match pref[i].checked_add(*v) {
                    Some(nv) => pref[i + 1] = nv,
                    None => {
                        overflow = true;
                        break;
                    }
                }
                cnt[i + 1] += 1;
            }
        }
        if !overflow {
            for (pos, &row) in sorted.iter().enumerate() {
                result[row] = match frames.get(pos).copied().flatten() {
                    Some((l, r)) => {
                        let c = cnt[r + 1] - cnt[l];
                        if c == 0 {
                            Value::Null
                        } else {
                            let diff = pref[r + 1] - pref[l];
                            let sum = num_dec_at_scale(diff, s)?;
                            Value::Numeric(if is_avg {
                                sum.div(&Decimal::from_i64(c as i64))?
                            } else {
                                sum
                            })
                        }
                    }
                    None => Value::Null,
                };
            }
            return Ok(());
        }
    }
    // Exact decimal prefix fallback (mixed scales / overflow).
    let mut pref: Vec<Decimal> = Vec::with_capacity(m + 1);
    pref.push(Decimal::zero(0));
    let mut cnt = vec![0u64; m + 1];
    for (i, &row) in sorted.iter().enumerate() {
        cnt[i + 1] = cnt[i];
        let prev = pref[i].clone();
        if arg_vals[row].is_null() {
            pref.push(prev);
        } else {
            let d = value_to_decimal(&arg_vals[row])?;
            pref.push(prev.add(&d)?);
            cnt[i + 1] += 1;
        }
    }
    for (pos, &row) in sorted.iter().enumerate() {
        result[row] = match frames.get(pos).copied().flatten() {
            Some((l, r)) => {
                let c = cnt[r + 1] - cnt[l];
                if c == 0 {
                    Value::Null
                } else {
                    let diff = pref[r + 1].sub(&pref[l])?;
                    Value::Numeric(if is_avg {
                        diff.div(&Decimal::from_i64(c as i64))?
                    } else {
                        diff
                    })
                }
            }
            None => Value::Null,
        };
    }
    Ok(())
}

/// Value-based frame bounds for one partition segment under a RANGE
/// frame with offset bound(s): for every sorted position, the
/// inclusive `(first, last)` row positions whose ORDER BY key lies in
/// the frame's value interval (`None` = empty frame). Two monotone
/// pointers make this O(m); correct with duplicate keys (peers share
/// an interval) and with PRECEDING/FOLLOWING bounds on either side.
fn window_range_frames(
    fr: &WindowFrame,
    order_vals: &[Value],
    sorted: &[usize],
    desc: bool,
    nulls_first: Option<bool>,
    cancel: Option<&CancelToken>,
) -> Result<Vec<Option<(usize, usize)>>> {
    let m = sorted.len();
    let nulls_first_eff = nulls_first.unwrap_or(desc);
    // Frame keys keep NULL, ordinary values and NaN in distinct
    // classes, ordered exactly as the window sort places them
    // (NULLs by the NULLS FIRST/LAST placement, NaN as the greatest
    // value: last among non-NULLs ASC, first DESC). The previous
    // shared +-infinity sentinel for NULL and NaN broke this order
    // whenever the NaN rank differed from the NULL rank (every
    // computed-NaN key not sitting at the NULL end) and conflated
    // NaN peers with NULL peers at the same end (#21). Offset bounds
    // on a NULL or NaN current key collapse to that key's class
    // (peers only, as for the old NULL sentinel); UNBOUNDED bounds
    // extend past every class.
    #[derive(Clone, Copy)]
    enum FrameKey {
        AllMin,
        Null,
        Val(RangeKey),
        NaN,
        AllMax,
    }
    let class_rank = |k: FrameKey| -> i16 {
        match k {
            FrameKey::AllMin => -1,
            FrameKey::AllMax => 3,
            FrameKey::Null => {
                if nulls_first_eff {
                    0
                } else {
                    2
                }
            }
            FrameKey::Val(_) => match (desc, nulls_first_eff) {
                (false, true) => 1,
                (false, false) => 0,
                (true, true) => 2,
                (true, false) => 1,
            },
            FrameKey::NaN => match (desc, nulls_first_eff) {
                (false, true) => 2,
                (false, false) => 1,
                (true, true) => 1,
                (true, false) => 0,
            },
        }
    };
    let cmp_frame_key = |a: FrameKey, b: FrameKey| -> std::cmp::Ordering {
        let (ra, rb) = (class_rank(a), class_rank(b));
        if ra != rb {
            return ra.cmp(&rb);
        }
        match (a, b) {
            (FrameKey::Val(x), FrameKey::Val(y)) => x.cmp_key(y),
            _ => std::cmp::Ordering::Equal,
        }
    };
    let float_mode = sorted
        .iter()
        .any(|&r| matches!(order_vals[r], Value::Float(_)));
    let mut keys: Vec<FrameKey> = Vec::with_capacity(m);
    for (pos, &row) in sorted.iter().enumerate() {
        if pos & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        let v = &order_vals[row];
        keys.push(match v {
            Value::Null => FrameKey::Null,
            Value::Float(f) if f.is_nan() => FrameKey::NaN,
            Value::Float(f) => FrameKey::Val(RangeKey::F(if desc { -*f } else { *f })),
            Value::Long(x) => FrameKey::Val(if float_mode {
                let xf = *x as f64;
                RangeKey::F(if desc { -xf } else { xf })
            } else if desc {
                RangeKey::I(-i128::from(*x))
            } else {
                RangeKey::I(i128::from(*x))
            }),
            Value::Timestamp(ns) | Value::TimestampTz(ns) | Value::Date(ns) => {
                FrameKey::Val(if float_mode {
                    let xf = *ns as f64;
                    RangeKey::F(if desc { -xf } else { xf })
                } else if desc {
                    RangeKey::I(-i128::from(*ns))
                } else {
                    RangeKey::I(i128::from(*ns))
                })
            }
            other => {
                return Err(Error::TypeError(format!(
                    "RANGE frame with offsets over {other:?} ORDER BY values (only timestamp/integer/float keys are supported)"
                )));
            }
        });
    }
    let shifted = |cur: FrameKey, bound: FrameBound| -> Result<FrameKey> {
        Ok(match bound {
            FrameBound::UnboundedPreceding => FrameKey::AllMin,
            FrameBound::UnboundedFollowing => FrameKey::AllMax,
            FrameBound::CurrentRow => cur,
            FrameBound::RangePreceding(d) => match cur {
                FrameKey::Val(t) => FrameKey::Val(if float_mode {
                    t.sub_f(f64::from_bits(d as u64))
                } else {
                    t.sub_i(i128::from(d))
                }),
                // NULL/NaN current key: an offset bound stays at the
                // peer class (PostgreSQL compares NaN with NaN and
                // keeps NULL frames within the NULL peer group).
                other => other,
            },
            FrameBound::RangeFollowing(d) => match cur {
                FrameKey::Val(t) => FrameKey::Val(if float_mode {
                    t.add_f(f64::from_bits(d as u64))
                } else {
                    t.add_i(i128::from(d))
                }),
                other => other,
            },
            FrameBound::Preceding(_) | FrameBound::Following(_) => {
                return Err(Error::Unsupported(
                    "row-count offset in a RANGE frame (use ROWS, or an interval/numeric RANGE offset)"
                        .to_string(),
                ));
            }
        })
    };
    let mut frames: Vec<Option<(usize, usize)>> = Vec::with_capacity(m);
    let (mut l_ptr, mut r_excl) = (0usize, 0usize);
    for pos in 0..m {
        if pos & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        let cur = keys[pos];
        let lo = shifted(cur, fr.start)?;
        let hi = shifted(cur, fr.end)?;
        while r_excl < m && cmp_frame_key(keys[r_excl], hi) != std::cmp::Ordering::Greater {
            r_excl += 1;
        }
        while l_ptr < m && cmp_frame_key(keys[l_ptr], lo) == std::cmp::Ordering::Less {
            l_ptr += 1;
        }
        frames.push(if l_ptr < r_excl {
            Some((l_ptr, r_excl - 1))
        } else {
            None
        });
    }
    Ok(frames)
}

/// Direct per-row evaluation for window frames carrying an
/// `EXCLUDE` clause (generic path only): for every sorted position,
/// the frame positions left after removing the excluded rows are
/// aggregated with the scalar-aggregate machinery (`AggState`),
/// which is definitionally PostgreSQL's semantics. Returns `false`
/// when the function is not covered here (the caller then falls
/// through to the regular frame kernels).
fn window_exclude_direct(
    def: &WindowDef,
    exclude: WindowExclude,
    sorted: &[usize],
    arg_vals: &[Value],
    flag_vals: &[Value],
    result: &mut [Value],
    frame_range: &dyn Fn(usize) -> Option<(usize, usize)>,
    peer_start: &[usize],
    peer_end: &[usize],
    dict: &SymSnapshot,
    cancel: Option<&CancelToken>,
) -> Result<bool> {
    let first_last_nth = matches!(
        def.func,
        WindowFunc::FirstValue | WindowFunc::LastValue | WindowFunc::NthValue
    );
    let agg_func = match &def.func {
        WindowFunc::Agg(f)
            if matches!(
                f,
                AggFunc::Count
                    | AggFunc::Sum
                    | AggFunc::Avg
                    | AggFunc::Min
                    | AggFunc::Max
                    | AggFunc::StddevSamp
                    | AggFunc::StddevPop
                    | AggFunc::VarSamp
                    | AggFunc::VarPop
                    | AggFunc::Median
            ) =>
        {
            Some(*f)
        }
        _ => None,
    };
    if !first_last_nth && agg_func.is_none() {
        return Ok(false);
    }
    let aggdef = agg_func.map(|func| AggregateDef {
        func,
        arg: def.arg.clone(),
        extra_args: Vec::new(),
        delim: None,
        order_by: Vec::new(),
        distinct: false,
        star: def.star,
        ty: def.ty,
    });
    for pos in 0..sorted.len() {
        if pos & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        let row = sorted[pos];
        let Some((l, r)) = frame_range(pos) else {
            result[row] = match &aggdef {
                Some(a) => finalize_agg(&fresh_agg_state(a), a, dict)?,
                None => Value::Null,
            };
            continue;
        };
        let ps = peer_start.get(pos).copied().unwrap_or(pos);
        let pe = peer_end.get(pos).copied().unwrap_or(pos);
        let is_excluded = |p: usize| match exclude {
            WindowExclude::None => false,
            WindowExclude::CurrentRow => p == pos,
            WindowExclude::Group => (ps..=pe).contains(&p),
            WindowExclude::Ties => p != pos && (ps..=pe).contains(&p),
        };
        if let Some(a) = &aggdef {
            let mut st = fresh_agg_state(a);
            for p in l..=r {
                if is_excluded(p) {
                    continue;
                }
                let v = &arg_vals[sorted[p]];
                // Mirror the regular median kernel: computed NaN
                // floats do not participate.
                if a.func == AggFunc::Median && matches!(v, Value::Float(f) if f.is_nan()) {
                    continue;
                }
                // Window frames order by the frame's ORDER BY, not
                // the designated timestamp: storage-order argument.
                update_agg(&mut st, a, &[Some(v)], &[], dict, None)?;
            }
            result[row] = finalize_agg(&st, a, dict)?;
            continue;
        }
        // FILTER flag on first/last value (see the regular kernel):
        // excluded and filter-rejected rows never compete. The
        // flag presence is decided once, outside the row loop
        // (#626).
        let has_flag = def.arg2.is_some();
        let passes =
            |p: usize| -> bool { !has_flag || matches!(flag_vals[sorted[p]], Value::Bool(true)) };
        result[row] = match def.func {
            WindowFunc::FirstValue => (l..=r)
                .find(|&p| !is_excluded(p) && passes(p))
                .map(|p| arg_vals[sorted[p]].clone())
                .unwrap_or(Value::Null),
            WindowFunc::LastValue => (l..=r)
                .rev()
                .find(|&p| !is_excluded(p) && passes(p))
                .map(|p| arg_vals[sorted[p]].clone())
                .unwrap_or(Value::Null),
            WindowFunc::NthValue => {
                // 1-based over the included rows (NULL-valued rows
                // count, as in the regular kernel).
                let mut seen = 0u64;
                let mut v = Value::Null;
                for p in l..=r {
                    if is_excluded(p) {
                        continue;
                    }
                    seen += 1;
                    if seen == def.offset {
                        v = arg_vals[sorted[p]].clone();
                        break;
                    }
                }
                v
            }
            _ => Value::Null,
        };
    }
    Ok(true)
}

/// FILTERed `first_value`/`last_value` over one partition's
/// sorted rows: only rows whose flag (`arg2` values) is TRUE
/// compete for the frame edge (#598). Cold path, kept out of the
/// generic kernel so unfiltered windows keep main's exact loops
/// (#626).
#[inline(never)]
fn window_first_last_value_filtered(
    arg_vals: &[Value],
    flag_vals: &[Value],
    sorted: &[usize],
    result: &mut [Value],
    frame_range: &dyn Fn(usize) -> Option<(usize, usize)>,
    first: bool,
    cancel: Option<&CancelToken>,
) -> Result<()> {
    for (pos, &row) in sorted.iter().enumerate() {
        if pos & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        result[row] = match frame_range(pos) {
            Some((l, r)) => {
                let picked = if first {
                    (l..=r).find(|&p| matches!(flag_vals[sorted[p]], Value::Bool(true)))
                } else {
                    (l..=r)
                        .rev()
                        .find(|&p| matches!(flag_vals[sorted[p]], Value::Bool(true)))
                };
                picked
                    .map(|p| arg_vals[sorted[p]].clone())
                    .unwrap_or(Value::Null)
            }
            None => Value::Null,
        };
    }
    Ok(())
}

fn compute_window_columns_generic(
    plan: &SelectPlan,
    rel: &Relation,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Vec<RelCol>> {
    check_token(cancel)?;
    let n = rel.len;
    let mut out_cols: Vec<RelCol> = Vec::with_capacity(plan.windows.len());
    for def in &plan.windows {
        let partition_vals: Vec<Vec<Value>> = def
            .partition_by
            .iter()
            .map(|e| eval_over_relation(rel, e, dict, now_ns, cancel))
            .collect::<Result<Vec<_>>>()?;
        let order_vals: Vec<Vec<Value>> = def
            .order_by
            .iter()
            .map(|i| eval_over_relation(rel, &i.expr, dict, now_ns, cancel))
            .collect::<Result<Vec<_>>>()?;
        // Inline ORDER BY inside `array_agg(... ORDER BY ...) OVER (...)`:
        // these keys order the collected array only, not the frame.
        let collect_order_vals: Vec<Vec<Value>> = def
            .collect_order
            .iter()
            .map(|i| eval_over_relation(rel, &i.expr, dict, now_ns, cancel))
            .collect::<Result<Vec<_>>>()?;
        let arg_vals: Vec<Value> = match &def.arg {
            Some(a) => eval_over_relation(rel, a, dict, now_ns, cancel)?,
            None => vec![Value::Null; n],
        };
        // Second operand of the two-operand window aggregates
        // (`corr/covar_*/regr_*`); all-NULL when the def has none.
        let arg2_vals: Vec<Value> = match &def.arg2 {
            Some(a) => eval_over_relation(rel, a, dict, now_ns, cancel)?,
            None => vec![Value::Null; n],
        };
        let default_vals: Option<Vec<Value>> = match &def.default {
            Some(d) => Some(eval_over_relation(rel, d, dict, now_ns, cancel)?),
            None => None,
        };
        let mut result: Vec<Value> = vec![Value::Null; n];

        // Partition groups (first-seen order, input order inside).
        let mut group_order: Vec<Vec<KeyVal>> = Vec::new();
        let mut groups: HashMap<Vec<KeyVal>, Vec<usize>> = HashMap::new();
        for i in 0..n {
            if i & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            let key: Vec<KeyVal> = partition_vals.iter().map(|v| KeyVal::of(&v[i])).collect();
            match groups.get_mut(&key) {
                Some(g) => g.push(i),
                None => {
                    group_order.push(key.clone());
                    groups.insert(key, vec![i]);
                }
            }
        }

        for key in &group_order {
            check_token(cancel)?;
            let mut sorted: Vec<usize> = groups.get(key).cloned().unwrap_or_default();
            if !def.order_by.is_empty() {
                let ord_items: Vec<OrderItem> = def
                    .order_by
                    .iter()
                    .map(|i| OrderItem {
                        expr: i.expr.clone(),
                        desc: i.desc,
                        nulls_first: i.nulls_first,
                    })
                    .collect();
                if cancel.is_some() {
                    // Cancellable stable merge sort (checked per
                    // chunk of merges) instead of the stock sort.
                    merge_sort_cancellable(
                        &mut sorted,
                        |&a, &b| {
                            for (oi, item) in ord_items.iter().enumerate() {
                                let ord =
                                    compare_key(&order_vals[oi][a], &order_vals[oi][b], item, dict);
                                if ord != std::cmp::Ordering::Equal {
                                    return ord;
                                }
                            }
                            std::cmp::Ordering::Equal
                        },
                        cancel,
                    )?;
                } else {
                    sorted.sort_by(|&a, &b| {
                        for (oi, item) in ord_items.iter().enumerate() {
                            let ord =
                                compare_key(&order_vals[oi][a], &order_vals[oi][b], item, dict);
                            if ord != std::cmp::Ordering::Equal {
                                return ord;
                            }
                        }
                        std::cmp::Ordering::Equal
                    });
                }
            }
            let m = sorted.len();
            if m == 0 {
                continue;
            }
            // Peer groups over the window ORDER BY keys.
            let mut peer_start = vec![0usize; m];
            let mut peer_end = vec![0usize; m];
            {
                let mut s = 0usize;
                while s < m {
                    if s & (CHUNK_ROWS - 1) == 0 {
                        check_token(cancel)?;
                    }
                    let mut e = s + 1;
                    while e < m
                        && order_vals.iter().enumerate().all(|(oi, _)| {
                            compare_values(
                                &order_vals[oi][sorted[e]],
                                &order_vals[oi][sorted[s]],
                                dict,
                            ) == std::cmp::Ordering::Equal
                        })
                    {
                        e += 1;
                    }
                    for k in s..e {
                        peer_start[k] = s;
                        peer_end[k] = e - 1;
                    }
                    s = e;
                }
            }
            // Peer-group index per sorted position and each group's
            // first position (GROUPS frame bounds count groups).
            let mut group_starts: Vec<usize> = Vec::new();
            let mut group_id = vec![0usize; m];
            {
                let mut p = 0usize;
                while p < m {
                    let gid = group_starts.len();
                    group_starts.push(p);
                    let e = peer_end[p];
                    for slot in &mut group_id[p..=e] {
                        *slot = gid;
                    }
                    p = e + 1;
                }
            }
            // RANGE frames with offset bounds: value-based bounds for
            // this segment (see `window_range_frames`). The planner
            // guarantees exactly one ORDER BY key for such frames.
            let range_frames: Option<Vec<Option<(usize, usize)>>> = match &def.frame {
                Some(fr)
                    if !fr.rows
                        && (matches!(
                            fr.start,
                            FrameBound::RangePreceding(_) | FrameBound::RangeFollowing(_)
                        ) || matches!(
                            fr.end,
                            FrameBound::RangePreceding(_) | FrameBound::RangeFollowing(_)
                        )) =>
                {
                    if def.order_by.len() != 1 || order_vals.len() != 1 {
                        return Err(Error::TypeError(
                            "RANGE with offset PRECEDING/FOLLOWING requires one ORDER BY expression"
                                .to_string(),
                        ));
                    }
                    Some(window_range_frames(
                        fr,
                        &order_vals[0],
                        &sorted,
                        def.order_by[0].desc,
                        def.order_by[0].nulls_first,
                        cancel,
                    )?)
                }
                _ => None,
            };
            // Raw (possibly out-of-range) frame bounds per sorted position.
            let frame_raw = |i: usize| -> (i64, i64) {
                if let Some(frames) = &range_frames {
                    return match frames.get(i).copied().flatten() {
                        Some((l, r)) => (l as i64, r as i64),
                        // Empty frame: any (l > r) pair reads as empty
                        // through `frame_range`; the min/max deque only
                        // needs a non-advancing right edge here.
                        None => (1, 0),
                    };
                }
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
                    Some(fr) if fr.groups => {
                        // Bounds count peer groups: resolve the
                        // target group index, then map it to the
                        // first (start) or last (end) row of that
                        // group; a target group past either end of
                        // the partition clamps to the partition edge.
                        let ngroups = group_starts.len() as i64;
                        let gi = group_id.get(i).copied().unwrap_or(0) as i64;
                        let start = match fr.start {
                            FrameBound::UnboundedPreceding => 0,
                            FrameBound::Preceding(k) => {
                                let t = gi - k as i64;
                                if t <= 0 {
                                    0
                                } else if t < ngroups {
                                    group_starts[t as usize] as i64
                                } else {
                                    mi
                                }
                            }
                            FrameBound::CurrentRow => {
                                peer_start.get(i).copied().unwrap_or(0) as i64
                            }
                            FrameBound::Following(k) => {
                                let t = gi + k as i64;
                                if t < ngroups {
                                    group_starts[t as usize] as i64
                                } else {
                                    mi
                                }
                            }
                            FrameBound::UnboundedFollowing => mi,
                            FrameBound::RangePreceding(_) | FrameBound::RangeFollowing(_) => 0,
                        };
                        let end = match fr.end {
                            FrameBound::UnboundedPreceding => -1,
                            FrameBound::Preceding(k) => {
                                let t = gi - k as i64;
                                if t < 0 {
                                    -1
                                } else if t < ngroups {
                                    peer_end[group_starts[t as usize]] as i64
                                } else {
                                    mi - 1
                                }
                            }
                            FrameBound::CurrentRow => {
                                peer_end.get(i).copied().unwrap_or(m - 1) as i64
                            }
                            FrameBound::Following(k) => {
                                let t = gi + k as i64;
                                if t < ngroups {
                                    peer_end[group_starts[t as usize]] as i64
                                } else {
                                    mi - 1
                                }
                            }
                            FrameBound::UnboundedFollowing => mi - 1,
                            FrameBound::RangePreceding(_) | FrameBound::RangeFollowing(_) => -1,
                        };
                        (start, end)
                    }
                    Some(fr) => {
                        let start = match fr.start {
                            FrameBound::UnboundedPreceding => 0,
                            FrameBound::CurrentRow => {
                                peer_start.get(i).copied().unwrap_or(0) as i64
                            }
                            _ => 0,
                        };
                        let end = match fr.end {
                            FrameBound::CurrentRow => {
                                peer_end.get(i).copied().unwrap_or(m - 1) as i64
                            }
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

            // EXCLUDE frames are aggregated directly (see
            // `window_exclude_direct`); functions it does not cover
            // fall through to the regular frame kernels below.
            let exclude_mode = def
                .frame
                .map(|fr| fr.exclude)
                .unwrap_or(WindowExclude::None);
            let exclude_handled = exclude_mode != WindowExclude::None
                && window_exclude_direct(
                    def,
                    exclude_mode,
                    &sorted,
                    &arg_vals,
                    &arg2_vals,
                    &mut result,
                    &frame_range,
                    &peer_start,
                    &peer_end,
                    dict,
                    cancel,
                )?;
            if !exclude_handled {
                match &def.func {
                    WindowFunc::Moving(_)
                    | WindowFunc::Deltas
                    | WindowFunc::Ratios
                    | WindowFunc::Fills
                    | WindowFunc::Prds
                    | WindowFunc::Differ
                    | WindowFunc::Ema => {
                        compute_window_generic(
                            def,
                            &arg_vals,
                            &sorted,
                            &mut result,
                            dict,
                            cancel,
                            0,
                        )?;
                    }
                    WindowFunc::RowNumber => {
                        for (pos, &row) in sorted.iter().enumerate() {
                            if pos & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            result[row] = Value::Long(pos as i64 + 1);
                        }
                    }
                    WindowFunc::Rank | WindowFunc::DenseRank => {
                        let mut dense: i64 = 0;
                        let mut s = 0usize;
                        while s < m {
                            if s & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            dense += 1;
                            let v = if matches!(def.func, WindowFunc::Rank) {
                                Value::Long(s as i64 + 1)
                            } else {
                                Value::Long(dense)
                            };
                            let e = peer_end.get(s).copied().unwrap_or(m - 1);
                            for k in s..=e {
                                result[sorted[k]] = v.clone();
                            }
                            s = e + 1;
                        }
                    }
                    WindowFunc::PercentRank => {
                        for (pos, &row) in sorted.iter().enumerate() {
                            if pos & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            // (rank - 1) / (rows - 1); rank is the peer
                            // group's first position + 1. A single-row
                            // partition is defined as 0 by PostgreSQL.
                            result[row] = Value::Float(if m <= 1 {
                                0.0
                            } else {
                                peer_start.get(pos).copied().unwrap_or(pos) as f64 / (m - 1) as f64
                            });
                        }
                    }
                    WindowFunc::CumeDist => {
                        for (pos, &row) in sorted.iter().enumerate() {
                            if pos & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            // (rows preceding or peer) / partition rows.
                            let upto = peer_end.get(pos).copied().unwrap_or(pos);
                            result[row] = Value::Float((upto + 1) as f64 / m as f64);
                        }
                    }
                    WindowFunc::Ntile => {
                        let buckets = def.offset.max(1) as usize;
                        for (pos, &row) in sorted.iter().enumerate() {
                            if pos & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            result[row] = Value::Long(ntile_bucket(pos, m, buckets) as i64);
                        }
                    }
                    WindowFunc::NthValue => {
                        for (pos, &row) in sorted.iter().enumerate() {
                            if pos & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            result[row] = match frame_range(pos) {
                                Some((l, r)) => {
                                    // `offset` is the 1-based n from the
                                    // frame's first row; compare in i128 so
                                    // a huge literal cannot wrap.
                                    let target = l as i128 + def.offset as i128 - 1;
                                    if target >= l as i128 && target <= r as i128 {
                                        arg_vals[sorted[target as usize]].clone()
                                    } else {
                                        Value::Null
                                    }
                                }
                                None => Value::Null,
                            };
                        }
                    }
                    WindowFunc::Lag | WindowFunc::Lead => {
                        let is_lag = matches!(def.func, WindowFunc::Lag);
                        for (pos, &row) in sorted.iter().enumerate() {
                            if pos & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            // i128: see the identity-path lag/lead note.
                            let target: i128 = if is_lag {
                                pos as i128 - def.offset as i128
                            } else {
                                pos as i128 + def.offset as i128
                            };
                            if target >= 0 && target < m as i128 {
                                result[row] = arg_vals[sorted[target as usize]].clone();
                            } else if let Some(dv) = &default_vals {
                                result[row] = dv[row].clone();
                            } else {
                                result[row] = Value::Null;
                            }
                        }
                    }
                    WindowFunc::FirstValue => {
                        // FILTER (rides on `arg2`): only passing
                        // rows compete for the frame edge (#598).
                        // The unfiltered case keeps main's O(1)
                        // edge-read loop verbatim; the filtered
                        // scan is a cold helper (#626).
                        if def.arg2.is_some() {
                            window_first_last_value_filtered(
                                &arg_vals,
                                &arg2_vals,
                                &sorted,
                                &mut result,
                                &frame_range,
                                true,
                                cancel,
                            )?;
                        } else {
                            for (pos, &row) in sorted.iter().enumerate() {
                                if pos & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                result[row] = match frame_range(pos) {
                                    Some((l, _)) => arg_vals[sorted[l]].clone(),
                                    None => Value::Null,
                                };
                            }
                        }
                    }
                    WindowFunc::LastValue => {
                        if def.arg2.is_some() {
                            window_first_last_value_filtered(
                                &arg_vals,
                                &arg2_vals,
                                &sorted,
                                &mut result,
                                &frame_range,
                                false,
                                cancel,
                            )?;
                        } else {
                            for (pos, &row) in sorted.iter().enumerate() {
                                if pos & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                result[row] = match frame_range(pos) {
                                    Some((_, r)) => arg_vals[sorted[r]].clone(),
                                    None => Value::Null,
                                };
                            }
                        }
                    }
                    WindowFunc::Agg(func) => match func {
                        AggFunc::Count => {
                            if def.star {
                                for (pos, &row) in sorted.iter().enumerate() {
                                    if pos & (CHUNK_ROWS - 1) == 0 {
                                        check_token(cancel)?;
                                    }
                                    let len = match frame_range(pos) {
                                        Some((l, r)) => r - l + 1,
                                        None => 0,
                                    };
                                    result[row] = Value::Long(len as i64);
                                }
                            } else {
                                let mut pref = vec![0u64; m + 1];
                                for (i, &row) in sorted.iter().enumerate() {
                                    if i & (CHUNK_ROWS - 1) == 0 {
                                        check_token(cancel)?;
                                    }
                                    pref[i + 1] =
                                        pref[i] + if arg_vals[row].is_null() { 0 } else { 1 };
                                }
                                for (pos, &row) in sorted.iter().enumerate() {
                                    if pos & (CHUNK_ROWS - 1) == 0 {
                                        check_token(cancel)?;
                                    }
                                    let c = match frame_range(pos) {
                                        Some((l, r)) => pref[r + 1] - pref[l],
                                        None => 0,
                                    };
                                    result[row] = Value::Long(c as i64);
                                }
                            }
                        }
                        AggFunc::Sum if matches!(def.ty, SqlType::Float | SqlType::Real) => {
                            let mut pref = vec![CompensatedSum::default(); m + 1];
                            let mut cnt = vec![0u64; m + 1];
                            for (i, &row) in sorted.iter().enumerate() {
                                if i & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                let (v, c) = match &arg_vals[row] {
                                    Value::Float(f) => (*f, 1u64),
                                    Value::Long(x) => (*x as f64, 1u64),
                                    _ => (0.0, 0u64),
                                };
                                pref[i + 1] = pref[i];
                                cnt[i + 1] = cnt[i] + c;
                                if c > 0 {
                                    pref[i + 1].push(v);
                                }
                            }
                            for (pos, &row) in sorted.iter().enumerate() {
                                if pos & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                result[row] = match frame_range(pos) {
                                    Some((l, r)) if cnt[r + 1] - cnt[l] > 0 => {
                                        Value::Float(CompensatedSum::diff(pref[r + 1], pref[l]))
                                    }
                                    _ => Value::Null,
                                };
                            }
                        }
                        AggFunc::Sum => {
                            // Exact-decimal numeric-argument windows; the
                            // integer-argument branch below widens to i128
                            // and finalizes to numeric for `sum(bigint)`
                            // (matching scalar SUM, never i64-clamped).
                            if matches!(def.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_)))
                                || arg_vals.iter().any(|v| matches!(v, Value::Numeric(_)))
                            {
                                let frames: Vec<Option<(usize, usize)>> =
                                    (0..m).map(&frame_range).collect();
                                window_num_sum_avg(
                                    &mut result,
                                    &sorted,
                                    &arg_vals,
                                    &frames,
                                    false,
                                )?;
                            } else {
                                let mut pref = vec![0i128; m + 1];
                                let mut cnt = vec![0u64; m + 1];
                                for (i, &row) in sorted.iter().enumerate() {
                                    if i & (CHUNK_ROWS - 1) == 0 {
                                        check_token(cancel)?;
                                    }
                                    let (v, c) = match &arg_vals[row] {
                                        Value::Long(x) => (i128::from(*x), 1u64),
                                        Value::Float(f) => (*f as i128, 1u64),
                                        _ => (0i128, 0u64),
                                    };
                                    pref[i + 1] = pref[i] + v;
                                    cnt[i + 1] = cnt[i] + c;
                                }
                                for (pos, &row) in sorted.iter().enumerate() {
                                    if pos & (CHUNK_ROWS - 1) == 0 {
                                        check_token(cancel)?;
                                    }
                                    result[row] =
                                        match frame_range(pos) {
                                            Some((l, r)) if cnt[r + 1] - cnt[l] > 0 => {
                                                let s = pref[r + 1] - pref[l];
                                                if matches!(def.ty, SqlType::Numeric(_)) {
                                                    Value::Numeric(Decimal::from_i128(s))
                                                } else {
                                                    Value::Long(i64::try_from(s).unwrap_or(
                                                        if s > 0 { i64::MAX } else { i64::MIN },
                                                    ))
                                                }
                                            }
                                            _ => Value::Null,
                                        };
                                }
                            }
                        }
                        AggFunc::Avg
                            if matches!(
                                def.arg.as_ref().map(|a| a.ty()),
                                Some(SqlType::Numeric(_))
                            ) || arg_vals.iter().any(|v| matches!(v, Value::Numeric(_))) =>
                        {
                            let frames: Vec<Option<(usize, usize)>> =
                                (0..m).map(&frame_range).collect();
                            window_num_sum_avg(&mut result, &sorted, &arg_vals, &frames, true)?;
                        }
                        AggFunc::Avg if matches!(def.ty, SqlType::Numeric(_)) => {
                            // avg(integer) → exact numeric, matching scalar
                            // AVG (Decimal division, scale 16).
                            let mut pref = vec![0i128; m + 1];
                            let mut cnt = vec![0u64; m + 1];
                            for (i, &row) in sorted.iter().enumerate() {
                                if i & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                let (v, c) = match &arg_vals[row] {
                                    Value::Long(x) => (i128::from(*x), 1u64),
                                    Value::Float(f) => (*f as i128, 1u64),
                                    _ => (0i128, 0u64),
                                };
                                pref[i + 1] = pref[i] + v;
                                cnt[i + 1] = cnt[i] + c;
                            }
                            for (pos, &row) in sorted.iter().enumerate() {
                                if pos & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                result[row] = match frame_range(pos) {
                                    Some((l, r)) => {
                                        let c = cnt[r + 1] - cnt[l];
                                        if c > 0 {
                                            Value::Numeric(
                                                Decimal::from_i128(pref[r + 1] - pref[l])
                                                    .div(&Decimal::from_u64(c))?,
                                            )
                                        } else {
                                            Value::Null
                                        }
                                    }
                                    None => Value::Null,
                                };
                            }
                        }
                        AggFunc::Avg => {
                            let mut pref = vec![CompensatedSum::default(); m + 1];
                            let mut cnt = vec![0u64; m + 1];
                            for (i, &row) in sorted.iter().enumerate() {
                                if i & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                let (v, c) = match &arg_vals[row] {
                                    Value::Float(f) => (*f, 1u64),
                                    Value::Long(x) => (*x as f64, 1u64),
                                    _ => (0.0, 0u64),
                                };
                                pref[i + 1] = pref[i];
                                cnt[i + 1] = cnt[i] + c;
                                if c > 0 {
                                    pref[i + 1].push(v);
                                }
                            }
                            for (pos, &row) in sorted.iter().enumerate() {
                                if pos & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                result[row] = match frame_range(pos) {
                                    Some((l, r)) => {
                                        let c = cnt[r + 1] - cnt[l];
                                        if c > 0 {
                                            Value::Float(
                                                CompensatedSum::diff(pref[r + 1], pref[l])
                                                    / c as f64,
                                            )
                                        } else {
                                            Value::Null
                                        }
                                    }
                                    None => Value::Null,
                                };
                            }
                        }
                        AggFunc::Min | AggFunc::Max => {
                            let want_min = matches!(func, AggFunc::Min);
                            let mut deque: std::collections::VecDeque<usize> =
                                std::collections::VecDeque::new();
                            let mut inserted: i64 = 0;
                            for pos in 0..m {
                                if pos & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                let (_, raw_r) = frame_raw(pos);
                                let raw_r = raw_r.min(m as i64 - 1);
                                if raw_r >= inserted {
                                    while inserted <= raw_r {
                                        let p = inserted as usize;
                                        let v = &arg_vals[sorted[p]];
                                        if !v.is_null() {
                                            while let Some(&back) = deque.back() {
                                                let bv = &arg_vals[sorted[back]];
                                                let ord = compare_values(bv, v, dict);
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
                                let row = sorted[pos];
                                result[row] = match frame_range(pos) {
                                    Some((l, _)) => {
                                        while matches!(deque.front(), Some(&f) if f < l) {
                                            deque.pop_front();
                                        }
                                        match deque.front() {
                                            Some(&f) if f >= l => arg_vals[sorted[f]].clone(),
                                            _ => Value::Null,
                                        }
                                    }
                                    None => Value::Null,
                                };
                            }
                        }
                        AggFunc::StddevSamp
                        | AggFunc::StddevPop
                        | AggFunc::VarSamp
                        | AggFunc::VarPop => {
                            // Shifted prefix sums (shift = first non-NULL
                            // value in the partition) over the frame, the
                            // same kernel shape as `mdev`; denominator is
                            // n-1 (sample) or n (population) per PostgreSQL,
                            // NULL below 2 (sample) / 1 (population) values.
                            let sample = matches!(func, AggFunc::StddevSamp | AggFunc::VarSamp);
                            let is_stddev =
                                matches!(func, AggFunc::StddevSamp | AggFunc::StddevPop);
                            let num_at = |v: &Value| -> Option<f64> {
                                match v {
                                    Value::Float(f) => Some(*f),
                                    Value::Long(x) => Some(*x as f64),
                                    Value::Numeric(d) if !d.is_special() => Some(d.to_f64()),
                                    _ => None,
                                }
                            };
                            let shift = sorted
                                .iter()
                                .find_map(|&row| num_at(&arg_vals[row]).filter(|x| x.is_finite()))
                                .unwrap_or(0.0);
                            let mut s1 = vec![0f64; m + 1];
                            let mut s2 = vec![0f64; m + 1];
                            let mut cnt = vec![0u64; m + 1];
                            let mut nfin = vec![0u64; m + 1];
                            // Frames containing a huge finite input take
                            // the exact Welford recompute below: prefix
                            // sums stay finite there while PostgreSQL's
                            // transition overflows (22003) on the
                            // intermediate product / running sum (F3).
                            let mut huge = vec![0u64; m + 1];
                            for (i, &row) in sorted.iter().enumerate() {
                                if i & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                let raw = num_at(&arg_vals[row]);
                                let (v, _c) = raw.map_or((0.0, 0), |x| {
                                    if x.is_finite() {
                                        (x - shift, 1)
                                    } else {
                                        // Non-finite values still count
                                        // (the `nfin` branch turns any
                                        // frame containing one into NaN;
                                        // a lone-NaN population frame
                                        // is NaN, not NULL — F2).
                                        (0.0, 1)
                                    }
                                });
                                s1[i + 1] = s1[i] + v;
                                s2[i + 1] = s2[i] + v * v;
                                cnt[i + 1] = cnt[i] + u64::from(raw.is_some());
                                nfin[i + 1] =
                                    nfin[i] + u64::from(raw.is_some_and(|x| !x.is_finite()));
                                huge[i + 1] = huge[i]
                                    + u64::from(
                                        raw.is_some_and(|x| x.is_finite() && x.abs() > 1e150),
                                    );
                            }
                            for (pos, &row) in sorted.iter().enumerate() {
                                if pos & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                result[row] = match frame_range(pos) {
                                    Some((l, r)) => {
                                        let c = cnt[r + 1] - cnt[l];
                                        if c == 0 || (sample && c < 2) {
                                            Value::Null
                                        } else if nfin[r + 1] > nfin[l] {
                                            Value::Float(f64::NAN)
                                        } else {
                                            let a = s1[r + 1] - s1[l];
                                            let b = s2[r + 1] - s2[l];
                                            let denom = if sample { c - 1 } else { c } as f64;
                                            // A single-value population
                                            // frame has variance exactly
                                            // 0; prefix-sum cancellation
                                            // would otherwise leave a
                                            // tiny positive residue.
                                            let var = if c == 1 {
                                                0.0
                                            } else {
                                                clamp_var((b - a * a / c as f64) / denom)
                                            };
                                            if var.is_finite() && huge[r + 1] == huge[l] {
                                                Value::Float(if is_stddev {
                                                    var.sqrt()
                                                } else {
                                                    var
                                                })
                                            } else {
                                                // Prefix sums overflowed on finite
                                                // inputs, the true variance is
                                                // out of range, or the frame holds
                                                // huge inputs whose PostgreSQL
                                                // transition intermediates
                                                // overflow: recompute this frame
                                                // with the sequential Welford,
                                                // which decides finite vs
                                                // PostgreSQL's 22003 exactly.
                                                let (mut wn, mut wmean, mut wm2, mut wsumx) =
                                                    (0u64, 0.0f64, 0.0f64, 0.0f64);
                                                let (mut wnf, mut wov) = (false, false);
                                                for p in l..=r {
                                                    if let Some(x) = num_at(&arg_vals[sorted[p]]) {
                                                        welford_push(
                                                            &mut wn, &mut wmean, &mut wm2,
                                                            &mut wsumx, &mut wnf, &mut wov, x,
                                                        );
                                                    }
                                                }
                                                welford_finalize(
                                                    wm2,
                                                    denom as u64,
                                                    wnf,
                                                    wov,
                                                    is_stddev,
                                                )?
                                            }
                                        }
                                    }
                                    None => Value::Null,
                                };
                            }
                        }
                        AggFunc::Median => {
                            for (pos, &row) in sorted.iter().enumerate() {
                                if pos & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                result[row] = match frame_range(pos) {
                                    Some((l, r)) => {
                                        let vals: Vec<Value> = (l..=r)
                                            .map(|p| arg_vals[sorted[p]].clone())
                                            .filter(|v| {
                                                !v.is_null()
                                                    && !matches!(v, Value::Float(f) if f.is_nan())
                                            })
                                            .collect();
                                        median_value(&vals, dict)?
                                    }
                                    None => Value::Null,
                                };
                            }
                        }
                        AggFunc::ArrayAgg => {
                            // Collect the frame's values (NULLs kept, like
                            // array_agg) and emit them as a PostgreSQL array
                            // literal. An inline `ORDER BY` inside the call
                            // orders the collected values without changing the
                            // window frame (`collect_order`).
                            for (pos, &row) in sorted.iter().enumerate() {
                                if pos & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                result[row] = match frame_range(pos) {
                                    Some((l, r)) => {
                                        let mut items: Vec<(Value, Vec<Value>)> = (l..=r)
                                            .map(|p| {
                                                let rr = sorted[p];
                                                (
                                                    arg_vals[rr].clone(),
                                                    collect_order_vals
                                                        .iter()
                                                        .map(|v| v[rr].clone())
                                                        .collect(),
                                                )
                                            })
                                            .collect();
                                        if !collect_order_vals.is_empty() {
                                            items.sort_by(|a, b| {
                                                for (k, o) in def.collect_order.iter().enumerate() {
                                                    let av = a.1.get(k).unwrap_or(&Value::Null);
                                                    let bv = b.1.get(k).unwrap_or(&Value::Null);
                                                    if av.is_null() != bv.is_null() {
                                                        let nulls_first =
                                                            o.nulls_first.unwrap_or(o.desc);
                                                        let ord = if av.is_null() {
                                                            if nulls_first {
                                                                std::cmp::Ordering::Less
                                                            } else {
                                                                std::cmp::Ordering::Greater
                                                            }
                                                        } else if nulls_first {
                                                            std::cmp::Ordering::Greater
                                                        } else {
                                                            std::cmp::Ordering::Less
                                                        };
                                                        if ord != std::cmp::Ordering::Equal {
                                                            return ord;
                                                        }
                                                    } else {
                                                        let mut ord = compare_values(av, bv, dict);
                                                        if o.desc {
                                                            ord = ord.reverse();
                                                        }
                                                        if ord != std::cmp::Ordering::Equal {
                                                            return ord;
                                                        }
                                                    }
                                                }
                                                std::cmp::Ordering::Equal
                                            });
                                        }
                                        let vals: Vec<Value> =
                                            items.into_iter().map(|(v, _)| v).collect();
                                        let elem_ty =
                                            def.arg.as_ref().map_or(SqlType::Null, |a| a.ty());
                                        Value::Text(format_pg_array_literal(&vals, elem_ty))
                                    }
                                    None => Value::Null,
                                };
                            }
                        }
                        AggFunc::Corr
                        | AggFunc::CovarSamp
                        | AggFunc::CovarPop
                        | AggFunc::Ext(
                            ExtAggFunc::RegrSlope
                            | ExtAggFunc::RegrIntercept
                            | ExtAggFunc::RegrCount
                            | ExtAggFunc::RegrAvgx
                            | ExtAggFunc::RegrAvgy
                            | ExtAggFunc::RegrSxx
                            | ExtAggFunc::RegrSyy
                            | ExtAggFunc::RegrSxy
                            | ExtAggFunc::RegrR2,
                        ) => {
                            // Two-operand window aggregates over shifted
                            // prefix sums, the pair kernel shaped like
                            // the stddev arm above. Pairs with a NULL
                            // operand on either side are skipped, and
                            // `regr_count` counts the pairs (0 on an
                            // empty frame). Non-finite operands follow
                            // PostgreSQL's float8 transition/final
                            // functions per statistic (verified against
                            // a PG 18.7 oracle): the centered sums
                            // Sxx/Syy become NaN when their own variable
                            // is non-finite in the frame, Sxy becomes
                            // NaN when either variable is, the means
                            // avgx/avgy keep the sign of an infinity
                            // (NaN when both signs or a NaN appear),
                            // and the guards (`Sxx = 0`, `Syy = 0`)
                            // are applied to those centered sums before
                            // any division, so e.g. a one-pair frame
                            // with x = Infinity gives corr NULL (Syy = 0),
                            // slope NaN (Sxx = NaN), r2 1.0 (Syy = 0).
                            let num_at = |v: &Value| -> Option<f64> {
                                match v {
                                    Value::Float(f) => Some(*f),
                                    Value::Long(x) => Some(*x as f64),
                                    Value::Numeric(d) if !d.is_special() => Some(d.to_f64()),
                                    _ => None,
                                }
                            };
                            // Operand order follows the scalar
                            // aggregates: the first user operand is Y
                            // and the second is X (`regr_slope(b, a)`
                            // is the slope of b on a), so the kernel's
                            // `x` comes from `arg2` and its `y` from
                            // `arg`. `corr`/`covar_*` are symmetric.
                            let pair_at = |row: usize| -> (Option<f64>, Option<f64>) {
                                (num_at(&arg2_vals[row]), num_at(&arg_vals[row]))
                            };
                            let (mut shift_x, mut shift_y) = (0.0f64, 0.0f64);
                            let (mut seen_x, mut seen_y) = (false, false);
                            for &row in &sorted {
                                let (x, y) = pair_at(row);
                                if !seen_x {
                                    if let Some(v) = x.filter(|v| v.is_finite()) {
                                        shift_x = v;
                                        seen_x = true;
                                    }
                                }
                                if !seen_y {
                                    if let Some(v) = y.filter(|v| v.is_finite()) {
                                        shift_y = v;
                                        seen_y = true;
                                    }
                                }
                                if seen_x && seen_y {
                                    break;
                                }
                            }
                            let mut cnt_pair = vec![0u64; m + 1];
                            let mut cnt_both = vec![0u64; m + 1];
                            let mut cnt_x = vec![0u64; m + 1];
                            let mut cnt_y = vec![0u64; m + 1];
                            let mut nfin_x = vec![0u64; m + 1];
                            let mut nfin_y = vec![0u64; m + 1];
                            // Per-variable non-finite detail (NaN count
                            // and signed infinity sum: (#pos - #neg)),
                            // so the means can tell +Inf / -Inf / NaN
                            // apart inside a frame from prefix diffs.
                            let mut nan_x = vec![0u64; m + 1];
                            let mut nan_y = vec![0u64; m + 1];
                            let mut sinf_x = vec![0i64; m + 1];
                            let mut sinf_y = vec![0i64; m + 1];
                            let mut sx_b = vec![0f64; m + 1];
                            let mut sy_b = vec![0f64; m + 1];
                            let mut sxy_b = vec![0f64; m + 1];
                            let mut sx_x = vec![0f64; m + 1];
                            let mut sxx_x = vec![0f64; m + 1];
                            let mut sy_y = vec![0f64; m + 1];
                            let mut syy_y = vec![0f64; m + 1];
                            for (i, &row) in sorted.iter().enumerate() {
                                if i & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                cnt_pair[i + 1] = cnt_pair[i];
                                cnt_both[i + 1] = cnt_both[i];
                                cnt_x[i + 1] = cnt_x[i];
                                cnt_y[i + 1] = cnt_y[i];
                                nfin_x[i + 1] = nfin_x[i];
                                nfin_y[i + 1] = nfin_y[i];
                                nan_x[i + 1] = nan_x[i];
                                nan_y[i + 1] = nan_y[i];
                                sinf_x[i + 1] = sinf_x[i];
                                sinf_y[i + 1] = sinf_y[i];
                                sx_b[i + 1] = sx_b[i];
                                sy_b[i + 1] = sy_b[i];
                                sxy_b[i + 1] = sxy_b[i];
                                sx_x[i + 1] = sx_x[i];
                                sxx_x[i + 1] = sxx_x[i];
                                sy_y[i + 1] = sy_y[i];
                                syy_y[i + 1] = syy_y[i];
                                let (xn, yn) = pair_at(row);
                                if let (Some(x), Some(y)) = (xn, yn) {
                                    cnt_pair[i + 1] += 1;
                                    if x.is_finite() {
                                        let dx = x - shift_x;
                                        cnt_x[i + 1] += 1;
                                        sx_x[i + 1] += dx;
                                        sxx_x[i + 1] += dx * dx;
                                    } else {
                                        nfin_x[i + 1] += 1;
                                        if x.is_nan() {
                                            nan_x[i + 1] += 1;
                                        } else if x > 0.0 {
                                            sinf_x[i + 1] += 1;
                                        } else {
                                            sinf_x[i + 1] -= 1;
                                        }
                                    }
                                    if y.is_finite() {
                                        let dy = y - shift_y;
                                        cnt_y[i + 1] += 1;
                                        sy_y[i + 1] += dy;
                                        syy_y[i + 1] += dy * dy;
                                    } else {
                                        nfin_y[i + 1] += 1;
                                        if y.is_nan() {
                                            nan_y[i + 1] += 1;
                                        } else if y > 0.0 {
                                            sinf_y[i + 1] += 1;
                                        } else {
                                            sinf_y[i + 1] -= 1;
                                        }
                                    }
                                    if x.is_finite() && y.is_finite() {
                                        let dx = x - shift_x;
                                        let dy = y - shift_y;
                                        cnt_both[i + 1] += 1;
                                        sx_b[i + 1] += dx;
                                        sy_b[i + 1] += dy;
                                        sxy_b[i + 1] += dx * dy;
                                    }
                                }
                            }
                            let centered = |s2: f64, s1: f64, nn: u64| -> f64 {
                                let raw = s2 - s1 * s1 / nn as f64;
                                if raw.is_finite() {
                                    raw.max(0.0)
                                } else {
                                    raw
                                }
                            };
                            let is_regr_count = matches!(func, AggFunc::Ext(ExtAggFunc::RegrCount));
                            // Frame quantities are prefix differences over
                            // [l, r]; an EXCLUDE clause removes one peer
                            // interval (two for EXCLUDE TIES, which keeps
                            // the current row), so every quantity below is
                            // diff(l, r) minus the excluded interval diffs.
                            let qu = |arr: &[u64],
                                      l: usize,
                                      r: usize,
                                      s1: Option<(usize, usize)>,
                                      s2: Option<(usize, usize)>|
                             -> u64 {
                                let mut v = arr[r + 1] - arr[l];
                                if let Some((a, b)) = s1 {
                                    v -= arr[b + 1] - arr[a];
                                }
                                if let Some((a, b)) = s2 {
                                    v -= arr[b + 1] - arr[a];
                                }
                                v
                            };
                            let qi = |arr: &[i64],
                                      l: usize,
                                      r: usize,
                                      s1: Option<(usize, usize)>,
                                      s2: Option<(usize, usize)>|
                             -> i64 {
                                let mut v = arr[r + 1] - arr[l];
                                if let Some((a, b)) = s1 {
                                    v -= arr[b + 1] - arr[a];
                                }
                                if let Some((a, b)) = s2 {
                                    v -= arr[b + 1] - arr[a];
                                }
                                v
                            };
                            let qf = |arr: &[f64],
                                      l: usize,
                                      r: usize,
                                      s1: Option<(usize, usize)>,
                                      s2: Option<(usize, usize)>|
                             -> f64 {
                                let mut v = arr[r + 1] - arr[l];
                                if let Some((a, b)) = s1 {
                                    v -= arr[b + 1] - arr[a];
                                }
                                if let Some((a, b)) = s2 {
                                    v -= arr[b + 1] - arr[a];
                                }
                                v
                            };
                            for (pos, &row) in sorted.iter().enumerate() {
                                if pos & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                result[row] = match frame_range(pos) {
                                    Some((l, r)) => {
                                        // Excluded interval(s) for an
                                        // EXCLUDE clause, intersected with
                                        // the frame [l, r].
                                        let (sub1, sub2) = match exclude_mode {
                                            WindowExclude::None => (None, None),
                                            WindowExclude::CurrentRow => {
                                                if l <= pos && pos <= r {
                                                    (Some((pos, pos)), None)
                                                } else {
                                                    (None, None)
                                                }
                                            }
                                            WindowExclude::Group => {
                                                let ps =
                                                    peer_start.get(pos).copied().unwrap_or(pos);
                                                let pe = peer_end.get(pos).copied().unwrap_or(pos);
                                                let a = ps.max(l);
                                                let b = pe.min(r);
                                                if a <= b {
                                                    (Some((a, b)), None)
                                                } else {
                                                    (None, None)
                                                }
                                            }
                                            WindowExclude::Ties => {
                                                let ps =
                                                    peer_start.get(pos).copied().unwrap_or(pos);
                                                let pe = peer_end.get(pos).copied().unwrap_or(pos);
                                                let a = ps.max(l);
                                                let b = pe.min(r);
                                                if a > b {
                                                    (None, None)
                                                } else if a <= pos && pos <= b {
                                                    let left = if a < pos {
                                                        Some((a, pos - 1))
                                                    } else {
                                                        None
                                                    };
                                                    let right = if pos < b {
                                                        Some((pos + 1, b))
                                                    } else {
                                                        None
                                                    };
                                                    (left, right)
                                                } else {
                                                    (Some((a, b)), None)
                                                }
                                            }
                                        };
                                        let np = qu(&cnt_pair, l, r, sub1, sub2);
                                        let nb = qu(&cnt_both, l, r, sub1, sub2);
                                        let nx = qu(&cnt_x, l, r, sub1, sub2);
                                        let ny = qu(&cnt_y, l, r, sub1, sub2);
                                        let nfx = qu(&nfin_x, l, r, sub1, sub2);
                                        let nfy = qu(&nfin_y, l, r, sub1, sub2);
                                        if is_regr_count {
                                            Value::Long(np as i64)
                                        } else if np == 0 {
                                            Value::Null
                                        } else {
                                            let ssx = qf(&sx_b, l, r, sub1, sub2);
                                            let ssy = qf(&sy_b, l, r, sub1, sub2);
                                            let ssxy = qf(&sxy_b, l, r, sub1, sub2);
                                            let sx_x_d = qf(&sx_x, l, r, sub1, sub2);
                                            let sxx_x_d = qf(&sxx_x, l, r, sub1, sub2);
                                            let sy_y_d = qf(&sy_y, l, r, sub1, sub2);
                                            let syy_y_d = qf(&syy_y, l, r, sub1, sub2);
                                            let cxy_b = if nb > 0 {
                                                ssxy - ssx * ssy / nb as f64
                                            } else {
                                                0.0
                                            };
                                            // PostgreSQL centered sums over
                                            // ALL pairs: a variable that is
                                            // non-finite anywhere in the
                                            // frame has a NaN centered sum,
                                            // and the cross sum is NaN when
                                            // either variable is non-finite.
                                            let cxx_pg = if nfx > 0 {
                                                f64::NAN
                                            } else {
                                                centered(sxx_x_d, sx_x_d, nx)
                                            };
                                            let cyy_pg = if nfy > 0 {
                                                f64::NAN
                                            } else {
                                                centered(syy_y_d, sy_y_d, ny)
                                            };
                                            let cxy_pg =
                                                if nfx > 0 || nfy > 0 { f64::NAN } else { cxy_b };
                                            // Means over all pairs: NaN
                                            // poisons, opposite infinities
                                            // cancel to NaN, a single sign
                                            // of infinity wins.
                                            let mean_pg = |nf: u64,
                                                           nn: u64,
                                                           si: i64,
                                                           shift: f64,
                                                           s_d: f64,
                                                           nfin_cnt: u64|
                                             -> f64 {
                                                if nn > 0 {
                                                    f64::NAN
                                                } else {
                                                    let total_inf = nfin_cnt as i64 - nn as i64;
                                                    let npos = (total_inf + si) / 2;
                                                    let nneg = (total_inf - si) / 2;
                                                    if npos > 0 && nneg > 0 {
                                                        f64::NAN
                                                    } else if npos > 0 {
                                                        f64::INFINITY
                                                    } else if nneg > 0 {
                                                        f64::NEG_INFINITY
                                                    } else {
                                                        shift + s_d / nf as f64
                                                    }
                                                }
                                            };
                                            let xnan = qu(&nan_x, l, r, sub1, sub2);
                                            let ynan = qu(&nan_y, l, r, sub1, sub2);
                                            let xsinf = qi(&sinf_x, l, r, sub1, sub2);
                                            let ysinf = qi(&sinf_y, l, r, sub1, sub2);
                                            let avgx_pg =
                                                mean_pg(nx, xnan, xsinf, shift_x, sx_x_d, nfx);
                                            let avgy_pg =
                                                mean_pg(ny, ynan, ysinf, shift_y, sy_y_d, nfy);
                                            match func {
                                                AggFunc::Corr => {
                                                    if cxx_pg == 0.0 || cyy_pg == 0.0 {
                                                        Value::Null
                                                    } else {
                                                        let prod = cxx_pg * cyy_pg;
                                                        let denom = if prod.is_finite() {
                                                            prod.max(0.0).sqrt()
                                                        } else {
                                                            prod.sqrt()
                                                        };
                                                        let c = cxy_pg / denom;
                                                        Value::Float(if c.is_finite() {
                                                            c.clamp(-1.0, 1.0)
                                                        } else {
                                                            c
                                                        })
                                                    }
                                                }
                                                AggFunc::CovarPop => {
                                                    Value::Float(cxy_pg / np as f64)
                                                }
                                                AggFunc::CovarSamp => {
                                                    if np < 2 {
                                                        Value::Null
                                                    } else {
                                                        Value::Float(cxy_pg / (np - 1) as f64)
                                                    }
                                                }
                                                AggFunc::Ext(ExtAggFunc::RegrAvgx) => {
                                                    Value::Float(avgx_pg)
                                                }
                                                AggFunc::Ext(ExtAggFunc::RegrAvgy) => {
                                                    Value::Float(avgy_pg)
                                                }
                                                AggFunc::Ext(ExtAggFunc::RegrSxx) => {
                                                    Value::Float(cxx_pg)
                                                }
                                                AggFunc::Ext(ExtAggFunc::RegrSyy) => {
                                                    Value::Float(cyy_pg)
                                                }
                                                AggFunc::Ext(ExtAggFunc::RegrSxy) => {
                                                    Value::Float(cxy_pg)
                                                }
                                                AggFunc::Ext(
                                                    ExtAggFunc::RegrSlope
                                                    | ExtAggFunc::RegrIntercept,
                                                ) => {
                                                    if cxx_pg == 0.0 {
                                                        Value::Null
                                                    } else {
                                                        let slope = cxy_pg / cxx_pg;
                                                        let v = if matches!(
                                                            func,
                                                            AggFunc::Ext(ExtAggFunc::RegrSlope)
                                                        ) {
                                                            slope
                                                        } else {
                                                            avgy_pg - slope * avgx_pg
                                                        };
                                                        Value::Float(v)
                                                    }
                                                }
                                                AggFunc::Ext(ExtAggFunc::RegrR2) => {
                                                    if cxx_pg == 0.0 {
                                                        Value::Null
                                                    } else if cyy_pg == 0.0 {
                                                        Value::Float(1.0)
                                                    } else {
                                                        let rr = cxy_pg / (cxx_pg * cyy_pg).sqrt();
                                                        Value::Float(
                                                            (if rr.is_finite() {
                                                                rr.clamp(-1.0, 1.0)
                                                            } else {
                                                                rr
                                                            })
                                                            .powi(2),
                                                        )
                                                    }
                                                }
                                                _ => Value::Null,
                                            }
                                        }
                                    }
                                    None => {
                                        if is_regr_count {
                                            Value::Long(0)
                                        } else {
                                            Value::Null
                                        }
                                    }
                                };
                            }
                        }
                        other => {
                            return Err(Error::Unsupported(format!(
                                "window aggregate {}",
                                other.as_str()
                            )));
                        }
                    },
                }
            }
            let _ = &peer_start;
        }
        out_cols.push(relcol_from_values(&result, def.ty));
    }
    Ok(out_cols)
}

pub(super) fn execute_with_windows(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let prof = exec_profile_enabled();
    let t_mat = prof.then(std::time::Instant::now);
    let mut rel = materialize_base_relation(engine, plan, dict, now_ns, stats)?;
    crate::sql::mem_budget::charge(
        (rel.len as u64)
            .saturating_mul(rel.cols.len().max(1) as u64)
            .saturating_mul(32),
    )?;
    let mat_ms = t_mat.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3);
    let base_width = rel.cols.len();
    let t_win = prof.then(std::time::Instant::now);
    let win_cols = compute_window_columns(plan, &rel, dict_ref, now_ns, stats.cancel_token())?;
    let win_ms = t_win.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3);
    // Window columns are one vector per row per function; charge that
    // growth before extending the relation.
    crate::sql::mem_budget::charge(
        (rel.len as u64)
            .saturating_mul(plan.windows.len().max(1) as u64)
            .saturating_mul(32),
    )?;
    rel.cols.extend(win_cols);
    let mut out = plan.clone();
    out.where_expr = None;
    out.columns.extend(
        plan.windows
            .iter()
            .enumerate()
            .map(|(id, def)| CombinedColumn {
                qualifier: String::new(),
                underlying: None,
                name: format!("__window_{id}"),
                physical_name: format!("__window_{id}"),
                ty: def.ty,
            }),
    );
    for item in &mut out.projection {
        let e = item.expr.clone();
        item.expr = rewrite_expr_nodes(&e, &|node| match node {
            Expr::Window { id, ty } => Some(Expr::Column {
                idx: base_width + id,
                name: format!("__window_{id}"),
                ty: *ty,
            }),
            _ => None,
        });
    }
    for item in &mut out.order_by {
        let e = item.expr.clone();
        item.expr = rewrite_expr_nodes(&e, &|node| match node {
            Expr::Window { id, ty } => Some(Expr::Column {
                idx: base_width + id,
                name: format!("__window_{id}"),
                ty: *ty,
            }),
            _ => None,
        });
    }
    out.windows = Vec::new();
    let t_fin = prof.then(std::time::Instant::now);
    let rs = run_plan_over_relation(&out, &rel, dict, now_ns, stats.cancel_token())?;
    if prof {
        crate::log_line!(
            "[exec-profile] windows rows={} mat_ms={mat_ms:.3} win_ms={win_ms:.3} fin_ms={:.3}",
            rel.len,
            t_fin.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3)
        );
    }
    Ok(rs)
}

/// Sweep one key group: left rows advance in time order, so the
/// window segment `[seg_l, seg_r)` (including the prevailing row for
/// `WJ`) only moves forward and each right row enters/leaves once.
pub(super) fn sweep_window_group(
    g: &WGroup,
    w: &WindowJoinPlan,
    defs: &[AggregateDef],
    wargs: &[WArg],
    warg_extras: &[Vec<WArg>],
    dict: &SymSnapshot,
    cancel: Option<&CancelToken>,
) -> Result<Vec<(usize, Vec<Value>)>> {
    let mut states: Vec<WState> = defs.iter().map(wstate_new).collect();
    let mut cur_l = 0usize;
    let mut cur_r = 0usize;
    let mut out: Vec<(usize, Vec<Value>)> = Vec::with_capacity(g.lefts.len());
    for (li, &(lidx, t)) in g.lefts.iter().enumerate() {
        if li & 8191 == 0 {
            check_token(cancel)?;
        }
        let lo_bound = match w.lo_offset_ns {
            Some(o) => t.saturating_add(o),
            None => i64::MIN,
        };
        let hi_bound = match w.hi_offset_ns {
            Some(o) => t.saturating_add(o),
            None => i64::MAX,
        };
        let first_inside = g.times.partition_point(|&x| x < lo_bound);
        let target_r = g.times.partition_point(|&x| x <= hi_bound);
        let target_l = if w.prevailing && w.lo_offset_ns.is_some() && first_inside > 0 {
            first_inside - 1
        } else {
            first_inside
        };
        while cur_r < target_r {
            for (i, (st, (def, arg))) in states
                .iter_mut()
                .zip(defs.iter().zip(wargs.iter()))
                .enumerate()
            {
                let extras: &[WArg] = warg_extras.get(i).map(Vec::as_slice).unwrap_or(&[]);
                wstate_add(st, def, arg, extras, g.rows[cur_r], cur_r)?;
            }
            cur_r += 1;
        }
        while cur_l < target_l {
            for (st, (def, arg)) in states.iter_mut().zip(defs.iter().zip(wargs.iter())) {
                wstate_remove(st, def, arg, g.rows[cur_l], cur_l)?;
            }
            cur_l += 1;
        }
        let seg = &g.rows[cur_l..cur_r];
        let mut vals: Vec<Value> = Vec::with_capacity(defs.len());
        for (i, (st, (def, arg))) in states.iter().zip(defs.iter().zip(wargs.iter())).enumerate() {
            let extras: &[WArg] = warg_extras.get(i).map(Vec::as_slice).unwrap_or(&[]);
            vals.push(wstate_finalize(st, def, arg, extras, seg, dict)?);
        }
        out.push((lidx, vals));
    }
    Ok(out)
}
