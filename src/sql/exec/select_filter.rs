use super::*;

/// Largest `(OFFSET + LIMIT)` that takes the bounded top-K path. Beyond
/// this the candidate set is no longer meaningfully smaller than the
/// full result, so the ordinary stable-sort path is used instead.
pub(super) const TOPK_K_CAP: usize = 65_536;

/// Stable sort with cooperative cancellation.
///
/// With no token this is exactly `slice.sort_by(cmp)` (the default
/// library path pays nothing). With a token it runs a bottom-up
/// merge sort, checking the token every chunk of merged output
/// (`CHUNK_ROWS`-bounded counters, never per comparison), so a
/// cancel requested mid-sort frees the thread within one chunk
/// instead of after an uninterruptible O(n log n) library sort.
/// Stability matches `sort_by`, so results are identical either way.
pub(super) fn merge_sort_cancellable<T: Copy>(
    slice: &mut [T],
    cmp: impl Fn(&T, &T) -> std::cmp::Ordering,
    cancel: Option<&CancelToken>,
) -> Result<()> {
    let Some(token) = cancel else {
        slice.sort_by(|a, b| cmp(a, b));
        return Ok(());
    };
    token.check()?;
    let n = slice.len();
    if n < 2 {
        return Ok(());
    }
    let mut src: Vec<T> = slice.to_vec();
    let mut dst: Vec<T> = src.clone();
    let mut width = 1usize;
    while width < n {
        let mut lo = 0usize;
        while lo < n {
            let mid = (lo + width).min(n);
            let hi = (lo + 2 * width).min(n);
            let mut i = lo;
            let mut j = mid;
            let mut k = lo;
            while k < hi {
                if k & (CHUNK_ROWS - 1) == 0 {
                    token.check()?;
                }
                if j >= hi || (i < mid && cmp(&src[i], &src[j]) != std::cmp::Ordering::Greater) {
                    dst[k] = src[i];
                    i += 1;
                } else {
                    dst[k] = src[j];
                    j += 1;
                }
                k += 1;
            }
            lo += 2 * width;
        }
        std::mem::swap(&mut src, &mut dst);
        width *= 2;
    }
    slice.copy_from_slice(&src);
    Ok(())
}

// ---------------------------------------------------------------------------
// Small shared helpers
// ---------------------------------------------------------------------------

/// Evaluate `expr` over `chunk` and return the per-row keep mask for a
/// `WHERE` clause (only `true` keeps the row; `false`/`NULL` drop it).
/// Uses the typed tri-state evaluator so comparisons over column slices
/// never build per-row values.
pub(super) fn where_mask(expr: Option<&Expr>, chunk: &ChunkView<'_>) -> Result<Vec<bool>> {
    let mut mask = match expr {
        None => vec![true; chunk.len],
        Some(expr) => eval_tri_for_rows(expr, chunk, &|i| !chunk.deleted_at(i))?
            .into_iter()
            .map(|t| t == 1)
            .collect(),
    };
    // Tombstones AND into every mask (§10.2 generic path): a deleted
    // row is invisible even when the WHERE clause keeps it. No state
    // (`deleted == None`) or no bits in this chunk ⇒ unchanged.
    // Word-at-a-time (design section 19): one bitmap word covers
    // 64 mask entries — fully tombstoned blocks fill false, mixed
    // blocks clear by register bit, tombstone-free blocks (the
    // common case when deletes cluster elsewhere in the partition)
    // keep the evaluated mask untouched.
    if chunk.any_deleted() {
        if let Some(state) = &chunk.deleted {
            let mut i = 0usize;
            while i < chunk.len {
                let blen = (chunk.len - i).min(64);
                let bmask = deleted_block_mask(blen);
                let word = state.deleted_word(chunk.base_row + i) & bmask;
                if word == bmask {
                    mask[i..i + blen].fill(false);
                } else if word != 0 {
                    for j in 0..blen {
                        if ((word >> j) & 1) == 1 {
                            mask[i + j] = false;
                        }
                    }
                }
                i += blen;
            }
        }
    }
    Ok(mask)
}

/// Fused single-comparison `WHERE` predicate over a borrowed column
/// slice: the comparison is evaluated inline inside the aggregate
/// kernel loop, so filtered aggregates stream both columns in one
/// pass without materializing (and re-reading) a tri-state mask.
/// NULL operands never keep the row (three-valued semantics).
pub(super) enum FusedPred<'a> {
    CmpF64(&'a [f64], Option<f64>, BinaryOp),
    CmpI64(&'a [i64], Option<i64>, BinaryOp),
    /// Narrow integer slice vs a constant that fits the type; the
    /// value is widened to i64 in-register so the sentinel check and
    /// comparison stay tight (§9.3: same kernel shape as `CmpI64`).
    CmpI16(&'a [i16], Option<i16>, BinaryOp),
    CmpI32(&'a [i32], Option<i32>, BinaryOp),
    /// Fixed-tier numeric column vs a constant already converted to a
    /// coefficient at the column scale (same-scale kernel, §9.3).
    CmpNum8(&'a [i64], Option<i64>, BinaryOp),
    CmpBool(&'a [u8], Option<bool>, BinaryOp),
    SymCmp(&'a [u32], SymConst, bool),
    /// A compiled float-domain arithmetic expression compared to a
    /// constant, e.g. `WHERE px * qty > 100`.
    Arith(agg_expr::ArithPred<'a>),
}

#[derive(Clone, Copy)]
pub(super) enum SymConst {
    NullConst,
    Known(u32),
    Unknown,
}

impl FusedPred<'_> {
    #[inline]
    pub(super) fn test(&self, i: usize) -> bool {
        match self {
            FusedPred::CmpF64(s, c, op) => match (s.get(i), c) {
                // PostgreSQL float ordering, branch-free form (see
                // `cmp_f64_const_hit`): identical to round-4
                // `cmp_f64_pg` semantics for every v/c pair.
                (Some(&v), Some(c)) if !rel_float_is_null(v) => {
                    super::super::expr::cmp_f64_const_hit(v, *c, *op)
                }
                _ => false,
            },
            FusedPred::CmpI64(s, c, op) => match (s.get(i), c) {
                (Some(&v), Some(c)) if v != LONG_NULL => match op {
                    BinaryOp::Eq => v == *c,
                    BinaryOp::NotEq => v != *c,
                    BinaryOp::Lt => v < *c,
                    BinaryOp::LtEq => v <= *c,
                    BinaryOp::Gt => v > *c,
                    BinaryOp::GtEq => v >= *c,
                    _ => false,
                },
                _ => false,
            },
            FusedPred::CmpI16(s, c, op) => match (s.get(i), c) {
                (Some(&v), Some(c)) if v != SHORT_NULL => {
                    let v = i64::from(v);
                    let c = i64::from(*c);
                    match op {
                        BinaryOp::Eq => v == c,
                        BinaryOp::NotEq => v != c,
                        BinaryOp::Lt => v < c,
                        BinaryOp::LtEq => v <= c,
                        BinaryOp::Gt => v > c,
                        BinaryOp::GtEq => v >= c,
                        _ => false,
                    }
                }
                _ => false,
            },
            FusedPred::CmpI32(s, c, op) => match (s.get(i), c) {
                (Some(&v), Some(c)) if v != INT_NULL => {
                    let v = i64::from(v);
                    let c = i64::from(*c);
                    match op {
                        BinaryOp::Eq => v == c,
                        BinaryOp::NotEq => v != c,
                        BinaryOp::Lt => v < c,
                        BinaryOp::LtEq => v <= c,
                        BinaryOp::Gt => v > c,
                        BinaryOp::GtEq => v >= c,
                        _ => false,
                    }
                }
                _ => false,
            },
            FusedPred::CmpNum8(s, c, op) => match (s.get(i), c) {
                (Some(&v), Some(c)) if v != NUMERIC8_NULL => match op {
                    BinaryOp::Eq => v == *c,
                    BinaryOp::NotEq => v != *c,
                    BinaryOp::Lt => v < *c,
                    BinaryOp::LtEq => v <= *c,
                    BinaryOp::Gt => v > *c,
                    BinaryOp::GtEq => v >= *c,
                    _ => false,
                },
                _ => false,
            },
            FusedPred::CmpBool(s, c, op) => match (s.get(i), c) {
                (Some(&raw), Some(c)) => {
                    let Some(v) = crate::types::bool_from_stored(raw) else {
                        return false;
                    };
                    match op {
                        BinaryOp::Eq => v == *c,
                        BinaryOp::NotEq => v != *c,
                        BinaryOp::Lt => !v && *c,
                        BinaryOp::LtEq => v <= *c,
                        BinaryOp::Gt => v && !*c,
                        BinaryOp::GtEq => v >= *c,
                        _ => false,
                    }
                }
                _ => false,
            },
            FusedPred::SymCmp(s, kind, negated) => match s.get(i) {
                Some(&idx) if idx != SYMBOL_NULL => match kind {
                    SymConst::NullConst => false,
                    SymConst::Known(r) => (idx == *r) != *negated,
                    SymConst::Unknown => *negated,
                },
                _ => false,
            },
            FusedPred::Arith(p) => p.test(i),
        }
    }
}

/// Build a fused predicate for `col <op> const` (either orientation)
/// over a borrowed slice column, when the shape matches. Anything
/// else returns `Ok(None)` and the caller materializes a tri mask.
fn fused_cmp_pred<'a>(
    op: BinaryOp,
    left: &Expr,
    right: &Expr,
    chunk: &ChunkView<'a>,
) -> Result<Option<FusedPred<'a>>> {
    if !matches!(
        op,
        BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq
    ) {
        return Ok(None);
    }
    // Arithmetic expression vs a constant: evaluate the compiled typed
    // expression inline instead of materialising its full-length vector.
    let arith = match (left, right) {
        (_, Expr::Literal(cv)) => match super::super::expr::const_f64_of(cv) {
            Some(c) => agg_expr::pred_compile(left, chunk, op, c)?,
            None => None,
        },
        (Expr::Literal(cv), _) => match super::super::expr::const_f64_of(cv) {
            Some(c) => agg_expr::pred_compile(right, chunk, rev_cmp_local(op), c)?,
            None => None,
        },
        _ => None,
    };
    if let Some(p) = arith {
        return Ok(Some(FusedPred::Arith(p)));
    }
    let lv = eval_expr(left, chunk)?;
    let rv = eval_expr(right, chunk)?;
    let (col_vec, const_val, eff_op): (&Vector<'a>, &Value, BinaryOp) = match (&lv, &rv) {
        (_, Vector::Const(cv)) => (&lv, cv, op),
        (Vector::Const(cv), _) => (&rv, cv, rev_cmp_local(op)),
        _ => return Ok(None),
    };
    // a mixed TIMESTAMPTZ vs TIMESTAMP/DATE compare must not
    // fuse into the raw-ns kernel below: the plain side is read in
    // the session zone first (mirrors the `eval_tri`/`eval_binary`
    // zoned skips). Declining makes the caller materialize the
    // generic tri mask, which converts per row.
    let mixed_temporal = (left.ty() == SqlType::TimestampTz
        && matches!(right.ty(), SqlType::Timestamp | SqlType::Date))
        || (right.ty() == SqlType::TimestampTz
            && matches!(left.ty(), SqlType::Timestamp | SqlType::Date));
    if mixed_temporal {
        return Ok(None);
    }
    Ok(match col_vec {
        Vector::FloatSlice(s) => {
            super::super::expr::const_f64_of(const_val).map(|c| FusedPred::CmpF64(s, c, eff_op))
        }
        Vector::LongSlice(s) | Vector::TimestampSlice(s) => {
            super::super::expr::const_i64_of(const_val).map(|c| FusedPred::CmpI64(s, c, eff_op))
        }
        Vector::ShortSlice(s) => super::super::expr::const_i64_of(const_val)
            .and_then(|c| match c {
                None => Some(None),                         // NULL constant
                Some(v) => i16::try_from(v).ok().map(Some), // out-of-range: decline
            })
            .map(|c| FusedPred::CmpI16(s, c, eff_op)),
        Vector::IntSlice(s) => super::super::expr::const_i64_of(const_val)
            .and_then(|c| match c {
                None => Some(None),
                Some(v) => i32::try_from(v).ok().map(Some),
            })
            .map(|c| FusedPred::CmpI32(s, c, eff_op)),
        Vector::Numeric8Slice { coeff, scale } => {
            use super::super::expr::{const_coeff_at_scale, ConstCoeff};
            match const_coeff_at_scale(const_val, *scale) {
                ConstCoeff::Null => Some(FusedPred::CmpNum8(coeff, None, eff_op)),
                ConstCoeff::Exact(c) => i64::try_from(c)
                    .ok()
                    .map(|c| FusedPred::CmpNum8(coeff, Some(c), eff_op)),
                ConstCoeff::Fallback => None,
            }
        }
        Vector::BoolSlice(s) => {
            let c = match const_val {
                Value::Bool(b) => Some(Some(*b)),
                Value::Null => Some(None),
                _ => None,
            };
            c.map(|inner| FusedPred::CmpBool(s, inner, eff_op))
        }
        Vector::SymbolSlice(s) if matches!(eff_op, BinaryOp::Eq | BinaryOp::NotEq) => {
            let kind = match const_val {
                Value::Null => SymConst::NullConst,
                Value::Text(t) => match chunk.dict.resolve(t) {
                    Some(idx) => SymConst::Known(idx),
                    None => SymConst::Unknown,
                },
                _ => return Ok(None),
            };
            Some(FusedPred::SymCmp(s, kind, eff_op == BinaryOp::NotEq))
        }
        _ => None,
    })
}

/// Row filter for one chunk's `WHERE` clause: fused predicate for a
/// single comparison, materialized tri-state mask otherwise.
pub(super) fn where_mask_pred<'a>(
    expr: Option<&Expr>,
    chunk: &ChunkView<'a>,
) -> Result<MaskPred<'a>> {
    // Tombstones in this chunk must never reach the `All` kernels
    // (they would count deleted rows), but they no longer force a
    // materialised tri mask either (§19): no-`WHERE` scans keep the
    // bitmap-backed `Deleted` variant and single-comparison
    // predicates keep their fused form ANDed with the bitmap
    // (`PredDeleted`), so the typed kernels stay usable word-at-a-
    // time. Only predicates with no fused form fall back to a tri
    // mask with deleted rows zeroed (§10.2).
    if chunk.any_deleted() {
        if let Some(state) = &chunk.deleted {
            // No predicate: the bitmap alone decides the mask. Keeping it
            // as a bitmap-backed variant (instead of a `Vec<i8>`) lets
            // `sum(px)` and friends stay on their per-column slice kernels
            // with a single bit test per row, the §3.5 full-scan budget.
            let Some(expr) = expr else {
                return Ok(MaskPred::Deleted(
                    std::sync::Arc::clone(state),
                    chunk.base_row,
                ));
            };
            if let Expr::Binary {
                op, left, right, ..
            } = expr
            {
                // A deferrable row error while probing for a fused
                // form declines the fusion (the tri path below
                // re-evaluates per surviving row and raises there, as
                // PostgreSQL).
                let fused = match fused_cmp_pred(*op, left, right, chunk) {
                    Ok(p) => p,
                    Err(e) if is_deferrable_row_error(&e) => None,
                    Err(e) => return Err(e),
                };
                if let Some(pred) = fused {
                    return Ok(MaskPred::PredDeleted(
                        pred,
                        std::sync::Arc::clone(state),
                        chunk.base_row,
                    ));
                }
            }
        }
        let mut tri = match expr {
            None => vec![1i8; chunk.len],
            Some(expr) => eval_tri_for_rows(expr, chunk, &|i| !chunk.deleted_at(i))?,
        };
        for (i, t) in tri.iter_mut().enumerate() {
            if chunk.deleted_at(i) {
                *t = 0;
            }
        }
        return Ok(MaskPred::Tri(tri));
    }
    let Some(expr) = expr else {
        return Ok(MaskPred::All);
    };
    if let Expr::Binary {
        op, left, right, ..
    } = expr
    {
        let fused = match fused_cmp_pred(*op, left, right, chunk) {
            Ok(p) => p,
            Err(e) if is_deferrable_row_error(&e) => None,
            Err(e) => return Err(e),
        };
        if let Some(pred) = fused {
            return Ok(MaskPred::Pred(pred));
        }
    }
    Ok(MaskPred::Tri(eval_tri_for_rows(expr, chunk, &|i| {
        !chunk.deleted_at(i)
    })?))
}

/// Sort landed unique-key references with periodic cancellation
/// checks (LOW-4): the plain `sort_unstable` is formally
/// uninterruptible, so the comparator samples the token every
/// 8192 comparisons and, once cancelled, short-circuits the rest
/// of the sort (returning `Equal`) before the caller surfaces the
/// cancellation error. With no token this is the library sort.
pub(super) fn sort_unique_key_refs(
    sorted: &mut Vec<&Vec<u8>>,
    cancel: Option<&CancelToken>,
) -> Result<()> {
    if cancel.is_none() {
        sorted.sort_unstable();
        return Ok(());
    }
    let aborted = std::cell::Cell::new(false);
    let counter = std::cell::Cell::new(0u32);
    sorted.sort_unstable_by(|a, b| {
        if aborted.get() {
            return std::cmp::Ordering::Equal;
        }
        let c = counter.get() + 1;
        counter.set(c);
        if c.is_multiple_of(8192) && check_token(cancel).is_err() {
            aborted.set(true);
            return std::cmp::Ordering::Equal;
        }
        a.cmp(b)
    });
    if aborted.get() {
        check_token(cancel)?;
    }
    Ok(())
}

/// Flatten top-level `AND` conjuncts.
pub(super) fn collect_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    // Iterative in-order flattening (Finding 8); conjuncts are
    // emitted left-to-right exactly as the recursive form did.
    let mut stack: Vec<&'a Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Binary {
                op: BinaryOp::And,
                left,
                right,
                ..
            } => {
                stack.push(right);
                stack.push(left);
            }
            other => out.push(other),
        }
    }
}

pub(super) struct Pruning {
    /// Inclusive lower bound (ns) on the designated timestamp.
    pub(super) lo: Option<i64>,
    /// Inclusive upper bound (ns) on the designated timestamp.
    pub(super) hi: Option<i64>,
    /// Exact partition dates from an `IN` list, when present.
    in_dates: Option<BTreeSet<Date>>,
    /// A top-level `symbol = 'unknown'` (or all-unknown `IN`) conjunct
    /// makes the whole query empty without scanning.
    pub(super) unknown_symbol: bool,
}

pub(super) fn prune_partitions(
    plan: &SelectPlan,
    designated: Option<usize>,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Pruning {
    prune_from_where(plan.where_expr.as_ref(), designated, dict, now_ns)
}

/// Partition pruning from an optional predicate (also used for join
/// leaf scans with pushed-down conjuncts, whose column indexes are
/// leaf-schema indexes just like a single-table `WHERE`).
pub(super) fn prune_from_where(
    where_expr_opt: Option<&Expr>,
    designated: Option<usize>,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Pruning {
    let mut pruning = Pruning {
        lo: None,
        hi: None,
        in_dates: None,
        unknown_symbol: false,
    };
    let Some(where_expr) = where_expr_opt else {
        return pruning;
    };
    let mut conjuncts = Vec::new();
    collect_conjuncts(where_expr, &mut conjuncts);

    let designated_idx = designated;
    for conjunct in conjuncts {
        // Unknown-symbol shortcut (equality / IN on a symbol column).
        if let Some(unknown) = unknown_symbol_conjunct(conjunct, dict, now_ns) {
            if unknown {
                pruning.unknown_symbol = true;
            }
        }
        let Some(designated_idx) = designated_idx else {
            continue;
        };
        match conjunct {
            Expr::Binary {
                op, left, right, ..
            } => {
                let (op, const_side) = normalize_cmp(
                    op,
                    left.as_ref(),
                    right.as_ref(),
                    designated_idx,
                    dict,
                    now_ns,
                );
                if let (Some(op), Some(ts)) = (op, const_side) {
                    match op {
                        BinaryOp::Eq => {
                            raise_lo(&mut pruning.lo, ts);
                            lower_hi(&mut pruning.hi, ts);
                        }
                        BinaryOp::Gt => raise_lo(&mut pruning.lo, ts.saturating_add(1)),
                        BinaryOp::GtEq => raise_lo(&mut pruning.lo, ts),
                        BinaryOp::Lt => lower_hi(&mut pruning.hi, ts.saturating_sub(1)),
                        BinaryOp::LtEq => lower_hi(&mut pruning.hi, ts),
                        _ => {}
                    }
                }
            }
            Expr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                if is_designated_column(expr, designated_idx) {
                    let col_ty = designated_col_ty(expr);
                    if let Some(lo) = const_timestamp_for(low, col_ty, dict, now_ns) {
                        raise_lo(&mut pruning.lo, lo);
                    }
                    if let Some(hi) = const_timestamp_for(high, col_ty, dict, now_ns) {
                        lower_hi(&mut pruning.hi, hi);
                    }
                }
            }
            Expr::InList {
                expr,
                list,
                negated: false,
            } if is_designated_column(expr, designated_idx) => {
                let mut dates = BTreeSet::new();
                let mut all_const = true;
                let col_ty = designated_col_ty(expr);
                for elem in list {
                    match const_timestamp_for(elem, col_ty, dict, now_ns) {
                        Some(ns) => {
                            if let Ok(date) = date_of_timestamp_ns(ns) {
                                dates.insert(date);
                            }
                        }
                        None => {
                            all_const = false;
                            break;
                        }
                    }
                }
                if all_const {
                    pruning.in_dates = Some(match pruning.in_dates.take() {
                        None => dates,
                        Some(existing) => existing.intersection(&dates).copied().collect(),
                    });
                }
            }
            _ => {}
        }
    }
    pruning
}

/// Whether a top-level conjunct is `symbol_col = 'text'` (either order)
/// or `symbol_col IN (...)` whose text values are all absent from the
/// dictionary snapshot: no row can satisfy it in this snapshot.
fn unknown_symbol_conjunct(conjunct: &Expr, dict: &SymSnapshot, now_ns: i64) -> Option<bool> {
    let is_symbol_col = |e: &Expr| {
        matches!(
            e,
            Expr::Column {
                ty: SqlType::Symbol,
                ..
            }
        )
    };
    match conjunct {
        Expr::Binary {
            op: BinaryOp::Eq,
            left,
            right,
            ..
        } => {
            let (col, other) = if is_symbol_col(left) {
                (left, right)
            } else if is_symbol_col(right) {
                (right, left)
            } else {
                return None;
            };
            let _ = col;
            match const_value(other, dict, now_ns) {
                Some(Value::Text(text)) => Some(dict.resolve(&text).is_none()),
                _ => None,
            }
        }
        Expr::InList {
            expr,
            list,
            negated: false,
        } => {
            if !is_symbol_col(expr) {
                return None;
            }
            let mut saw_any = false;
            for elem in list {
                match const_value(elem, dict, now_ns) {
                    Some(Value::Text(text)) => {
                        saw_any = true;
                        if dict.resolve(&text).is_some() {
                            return Some(false);
                        }
                    }
                    Some(Value::Null) => return Some(false),
                    _ => return None,
                }
            }
            if saw_any {
                Some(true)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Does partition `date` intersect the pruning bounds?
pub(super) fn date_in_pruning(date: Date, pruning: &Pruning) -> bool {
    if let Some(dates) = &pruning.in_dates {
        if !dates.contains(&date) {
            return false;
        }
    }
    let start = day_start_ns(date);
    let end_exclusive = start.saturating_add(crate::sql::value::NS_PER_DAY);
    if let Some(hi) = pruning.hi {
        if start > hi {
            return false;
        }
    }
    if let Some(lo) = pruning.lo {
        if end_exclusive <= lo {
            return false;
        }
    }
    true
}

// ---------------------------------------------------------------------------
// Storage attribute selections (sorted ts narrowing / grouped index)
// ---------------------------------------------------------------------------

/// Per-partition row selection produced from storage attributes.
/// `Range` is a contiguous narrowed scan span; `Positions` are sorted
/// storage positions to gather (grouped-index fast path); `Ranges`
/// are several disjoint contiguous spans in scan order (parted
/// symbol slices, Phase 7a).
pub(super) enum SourceSelection {
    Range(std::ops::Range<usize>),
    Positions(Vec<u32>),
    Ranges(Vec<std::ops::Range<usize>>),
}

impl SourceSelection {
    pub(super) fn len(&self) -> usize {
        match self {
            SourceSelection::Range(r) => r.end.saturating_sub(r.start),
            SourceSelection::Positions(p) => p.len(),
            SourceSelection::Ranges(rs) => rs.iter().map(|r| r.end.saturating_sub(r.start)).sum(),
        }
    }
}

/// Whether the partition source's designated-ts storage is ascending
/// (so position order == ts order): disk `.attrs` / mem sorted flag.
pub(super) fn source_ts_sorted(
    handle: &TableHandle,
    date: Date,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
    designated: Option<usize>,
) -> bool {
    let Some(ti) = designated else {
        return false;
    };
    let Some(def) = schema.get(ti) else {
        return false;
    };
    match source {
        PartitionSource::Disk { partition, .. } => {
            partition.sorted_attr(&def.name).unwrap_or(false)
        }
        PartitionSource::Mem { .. } => handle.mem_sorted_flag(date),
        PartitionSource::Empty { .. } => false,
    }
}

/// Top-K eligibility (Phase 7a B4): `ORDER BY <designated ts>
/// [ASC|DESC] [, ...] LIMIT k` (no offset) whose WHERE conjuncts are
/// all selection-exact (ts comparisons/between/in against constants,
/// or symbol eq/in). Returns `(desc, k)` for the FIRST key. Later
/// keys are irrelevant to the trim: per-partition candidates are the
/// first `k` rows by ts with the boundary ts run extended whole, a
/// superset of the global top-`k` under any tie-break cascade whose
/// first key is ts. Returns `(desc, k)`.
pub(super) fn topk_shape(plan: &SelectPlan, designated: Option<usize>) -> Option<(bool, usize)> {
    let ti = designated?;
    if plan.is_aggregate || plan.offset != 0 {
        return None;
    }
    let limit = plan.limit?;
    if limit == 0 || limit > 1_000_000 {
        return None;
    }
    if plan.order_by.is_empty() {
        return None;
    }
    let item = &plan.order_by[0];
    let desc = match &item.expr {
        Expr::Column { idx, .. } if *idx == ti => item.desc,
        _ => return None,
    };
    // Every conjunct must be one the selections already honour
    // exactly (pruning bounds / symbol slices / grouped positions).
    for conjunct in where_conjuncts(plan) {
        if !conjunct_selection_exact(&conjunct, ti, plan) {
            return None;
        }
    }
    Some((desc, limit))
}

fn conjunct_selection_exact(conjunct: &Expr, ti: usize, plan: &SelectPlan) -> bool {
    let _ = plan;
    match conjunct {
        Expr::Binary {
            op, left, right, ..
        } if matches!(
            op,
            BinaryOp::Eq | BinaryOp::Gt | BinaryOp::Lt | BinaryOp::GtEq | BinaryOp::LtEq
        ) =>
        {
            // ts-vs-literal (either side): pruning bounds capture it
            // exactly. A non-literal side is NOT captured (pruning
            // skips it), so it must decline the trim — trimming a
            // superset selection before the row filter would drop
            // rows the filter would have kept.
            let is_col =
                |e: &Expr, want: usize| matches!(e, Expr::Column { idx, .. } if *idx == want);
            if (is_col(left, ti) && expr_is_literal(right))
                || (is_col(right, ti) && expr_is_literal(left))
            {
                return true;
            }
            // symbol = literal: exact only for slice/position
            // selections (see `topk_trim_ok`); recorded here as the
            // eligible shape.
            let is_sym = |e: &Expr| {
                matches!(
                    e,
                    Expr::Column {
                        ty: SqlType::Symbol,
                        ..
                    }
                )
            };
            (*op == BinaryOp::Eq)
                && ((is_sym(left) && expr_is_literal(right))
                    || (is_sym(right) && expr_is_literal(left)))
        }
        Expr::Between {
            expr,
            low,
            high,
            negated: false,
            ..
        } => {
            matches!(expr.as_ref(), Expr::Column { idx, .. } if *idx == ti)
                && expr_is_literal(low)
                && expr_is_literal(high)
        }
        Expr::InList {
            expr,
            list,
            negated: false,
            ..
        } => {
            (matches!(expr.as_ref(), Expr::Column { idx, .. } if *idx == ti)
                || matches!(
                    expr.as_ref(),
                    Expr::Column {
                        ty: SqlType::Symbol,
                        ..
                    }
                ))
                && list.iter().all(expr_is_literal)
        }
        _ => false,
    }
}

/// Whether the conjunct mentions only the designated ts column
/// (a ts-window conjunct, enforced by pruning bounds on a `Range`
/// selection; any other conjunct may filter rows the range keeps).
fn conjunct_is_ts_only(conjunct: &Expr, ti: usize) -> bool {
    let on_ts = |e: &Expr| matches!(e, Expr::Column { idx, .. } if *idx == ti);
    match conjunct {
        Expr::Binary {
            op, left, right, ..
        } => {
            matches!(
                op,
                BinaryOp::Eq | BinaryOp::Gt | BinaryOp::Lt | BinaryOp::GtEq | BinaryOp::LtEq
            ) && (on_ts(left) || on_ts(right))
        }
        Expr::Between {
            expr,
            negated: false,
            ..
        }
        | Expr::InList {
            expr,
            negated: false,
            ..
        } => on_ts(expr),
        _ => false,
    }
}

/// Whether `sel` already enforces every WHERE conjunct of a top-k
/// shape, so trimming it cannot discard rows the filter would keep.
/// `Positions`/`Ranges` selections come only from exact symbol
/// slices/positions (intersected with the ts window), so they are
/// always safe to trim. A plain `Range` enforces only ts-window
/// conjuncts (via pruning bounds on sorted storage — and the parted
/// per-slice trim only runs on full ranges, where ts-literal
/// conjuncts would already have produced `Ranges`); with any symbol
/// (or other) conjunct present the range may contain rows the filter
/// rejects, and trimming it to the first k storage rows could drop
/// the answer (e.g. `sym='X' ORDER BY ts LIMIT 1` on a small
/// partition whose grouped selection failed the ≤10% selectivity
/// gate and fell back to the full range).
pub(super) fn topk_trim_ok(sel: &SourceSelection, plan: &SelectPlan, ti: usize) -> bool {
    match sel {
        SourceSelection::Positions(_) | SourceSelection::Ranges(_) => true,
        SourceSelection::Range(_) => where_conjuncts(plan)
            .iter()
            .all(|c| conjunct_is_ts_only(c, ti)),
    }
}

/// Top-`k` positions by ts over an UNSORTED range: every position
/// strictly better than the boundary value, plus the whole
/// boundary-ts run (a superset of the segment's top-`k` under any
/// ordering cascade whose first key is ts). `None` when the range
/// holds a NULL ts (its placement could change the answer), when
/// `k` covers the range, or when the candidate set is not smaller
/// than the range. Only the ts column is read; no other column of a
/// rejected row is ever gathered.
fn topk_ts_positions(
    ts: &[i64],
    range: std::ops::Range<usize>,
    desc: bool,
    k: usize,
) -> Option<Vec<u32>> {
    if k == 0 || range.len() <= k {
        return None;
    }
    let seg = ts.get(range.clone())?;
    let threshold = if desc {
        let mut h: std::collections::BinaryHeap<std::cmp::Reverse<i64>> =
            std::collections::BinaryHeap::with_capacity(k + 1);
        for &v in seg {
            if v == crate::types::TIMESTAMP_NULL {
                return None;
            }
            h.push(std::cmp::Reverse(v));
            if h.len() > k {
                h.pop();
            }
        }
        h.peek().map(|r| r.0)?
    } else {
        let mut h: std::collections::BinaryHeap<i64> =
            std::collections::BinaryHeap::with_capacity(k + 1);
        for &v in seg {
            if v == crate::types::TIMESTAMP_NULL {
                return None;
            }
            h.push(v);
            if h.len() > k {
                h.pop();
            }
        }
        *h.peek()?
    };
    let mut out = Vec::new();
    for (i, &v) in seg.iter().enumerate() {
        let keep = if desc { v >= threshold } else { v <= threshold };
        if keep {
            out.push((range.start + i) as u32);
        }
    }
    (out.len() < range.len()).then_some(out)
}

/// Trim one selection to a per-segment top-k candidate set for
/// `ORDER BY ts [DESC] LIMIT k` (B4). Segments are ts-sorted storage
/// spans (sorted partitions, parted slices); per-segment top-k
/// (with boundary-tie extension, matching the stable finalize sort)
/// is a global superset of the answer. Unsorted segments and
/// segments containing NULL timestamps are left whole.
pub(super) fn trim_selection_topk(
    handle: &TableHandle,
    date: Date,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
    sel: SourceSelection,
    designated: Option<usize>,
    desc: bool,
    k: usize,
) -> SourceSelection {
    let Some(ti) = designated else {
        return sel;
    };
    let ts_of = |range: std::ops::Range<usize>| -> Option<std::ops::Range<usize>> {
        let slice = source.column_slice(schema, ti).ok()?;
        let ColumnSlice::Timestamp(ts) = slice else {
            return None;
        };
        let seg = ts.get(range.clone())?;
        if seg.is_empty() || seg.first().copied() == Some(crate::types::TIMESTAMP_NULL) {
            return None; // NULLs present: leave whole (safe)
        }
        let mut start = range.start;
        let mut end = range.end;
        if desc {
            start = end.saturating_sub(k).max(range.start);
            while start > range.start && ts[start - 1] == ts[start] {
                start -= 1;
            }
        } else {
            end = (start + k).min(range.end);
            while end < range.end && ts[end] == ts[end - 1] {
                end += 1;
            }
        }
        Some(start..end)
    };
    match sel {
        SourceSelection::Range(range) => {
            if source_ts_sorted(handle, date, schema, source, designated) {
                return match ts_of(range.clone()) {
                    Some(r) => SourceSelection::Range(r),
                    None => SourceSelection::Range(range),
                };
            }
            // Parted body under a full range: trim per slice.
            if let Some((_, pi)) = source_parted(handle, date, schema, source) {
                let body = pi.body_rows().min(range.end);
                let mut ranges = Vec::new();
                for w in pi.offsets().windows(2) {
                    let sl = w[0] as usize..(w[1] as usize).min(body);
                    if sl.end <= sl.start {
                        continue;
                    }
                    ranges.push(ts_of(sl.clone()).unwrap_or(sl));
                }
                if range.end > body {
                    // Unsorted tail: heap-select its top-k positions
                    // by ts and merge with the trimmed body ranges
                    // into one Positions selection (physical order),
                    // instead of keeping the whole tail. NULL ts in
                    // the tail declines to the whole-tail range.
                    let tail = body..range.end;
                    let tail_pos = source.column_slice(schema, ti).ok().and_then(|s| match s {
                        ColumnSlice::Timestamp(ts) => topk_ts_positions(ts, tail.clone(), desc, k),
                        _ => None,
                    });
                    if let Some(tail_pos) = tail_pos {
                        let mut all: Vec<u32> = Vec::new();
                        for r in &ranges {
                            all.extend(r.clone().map(|p| p as u32));
                        }
                        all.extend(tail_pos);
                        all.sort_unstable();
                        return SourceSelection::Positions(all);
                    }
                    ranges.push(tail); // tail: whole (unsorted)
                }
                return SourceSelection::Ranges(ranges);
            }
            // Unsorted segment: heap-select top-k positions by ts.
            if let Ok(ColumnSlice::Timestamp(ts)) = source.column_slice(schema, ti) {
                if let Some(pos) = topk_ts_positions(ts, range.clone(), desc, k) {
                    return SourceSelection::Positions(pos);
                }
            }
            SourceSelection::Range(range)
        }
        SourceSelection::Ranges(ranges) => {
            let has_null_free = ranges.iter().all(|r| {
                // Cheap null probe via first element only.
                match source.column_slice(schema, ti) {
                    Ok(ColumnSlice::Timestamp(ts)) => {
                        ts.get(r.start).copied() != Some(crate::types::TIMESTAMP_NULL)
                    }
                    _ => false,
                }
            });
            if !has_null_free {
                return SourceSelection::Ranges(ranges);
            }
            SourceSelection::Ranges(
                ranges
                    .into_iter()
                    .map(|r| ts_of(r.clone()).unwrap_or(r))
                    .collect(),
            )
        }
        SourceSelection::Positions(positions) => {
            if positions.len() <= k || !source_ts_sorted(handle, date, schema, source, designated) {
                return SourceSelection::Positions(positions);
            }
            let Ok(slice) = source.column_slice(schema, ti) else {
                return SourceSelection::Positions(positions);
            };
            let ColumnSlice::Timestamp(ts) = slice else {
                return SourceSelection::Positions(positions);
            };
            // Ascending storage positions on a sorted partition are
            // ts-ascending; NULLs (i64::MIN) sit at the front.
            if ts.get(positions[0] as usize).copied() == Some(crate::types::TIMESTAMP_NULL) {
                return SourceSelection::Positions(positions);
            }
            if desc {
                let mut start = positions.len() - k;
                let boundary = ts[positions[start] as usize];
                while start > 0 && ts[positions[start - 1] as usize] == boundary {
                    start -= 1;
                }
                SourceSelection::Positions(positions[start..].to_vec())
            } else {
                let mut end = k.min(positions.len());
                let boundary = ts[positions[end - 1] as usize];
                while end < positions.len() && ts[positions[end] as usize] == boundary {
                    end += 1;
                }
                SourceSelection::Positions(positions[..end].to_vec())
            }
        }
    }
}

/// Whether `conjunct` is a designated-ts bound comparison (or a
/// fully-constant `BETWEEN`) of exactly the forms
/// [`prune_from_where`] folds into the inclusive
/// `[Pruning::lo, Pruning::hi]` bounds. Such a conjunct is enforced
/// by any selection intersected with those bounds — provided a real
/// lower bound (`lo > i64::MIN`) was applied, which also excludes
/// NULL-ts rows (sentinel `i64::MIN` compares below every real bound,
/// but a NULL comparison is UNKNOWN, not true; with no lower bound
/// the intersected slice can still contain NULL-ts rows).
fn conjunct_ts_bound(
    conjunct: &Expr,
    designated: Option<usize>,
    dict: &SymSnapshot,
    now_ns: i64,
) -> bool {
    let Some(ti) = designated else {
        return false;
    };
    match conjunct {
        Expr::Binary {
            op, left, right, ..
        } if matches!(
            op,
            BinaryOp::Eq | BinaryOp::Gt | BinaryOp::Lt | BinaryOp::GtEq | BinaryOp::LtEq
        ) =>
        {
            normalize_cmp(op, left.as_ref(), right.as_ref(), ti, dict, now_ns)
                .0
                .is_some()
        }
        Expr::Between {
            expr,
            low,
            high,
            negated: false,
        } => {
            is_designated_column(expr, ti)
                && const_timestamp(low, dict, now_ns).is_some()
                && const_timestamp(high, dict, now_ns).is_some()
        }
        _ => false,
    }
}

/// Per-conjunct "selection enforces this conjunct exactly" mask for
/// [`attr_selection`]: `ts_exact` marks every [`conjunct_ts_bound`]
/// conjunct (only when the selection was actually intersected with
/// pruning bounds carrying a `> i64::MIN` lower bound);
/// `sym_conjunct` marks the one symbol eq/IN conjunct the selection
/// was built from. Callers may skip re-evaluating masked conjuncts
/// over the selected rows: every selected row satisfies them (the
/// Q11 shape: parted symbol slice intersected with the day window
/// discharges all three WHERE conjuncts).
fn selection_enforced_mask(
    conjuncts: &[Expr],
    designated: Option<usize>,
    dict: &SymSnapshot,
    now_ns: i64,
    ts_exact: bool,
    sym_conjunct: Option<usize>,
) -> Vec<bool> {
    conjuncts
        .iter()
        .enumerate()
        .map(|(i, c)| {
            sym_conjunct == Some(i) || (ts_exact && conjunct_ts_bound(c, designated, dict, now_ns))
        })
        .collect()
}

/// Compute the attribute selection for one partition source. Falls back
/// to the full range whenever attributes are disabled, unavailable, or
/// the grouped candidate is not selective enough (<= 10% of rows).
///
/// Also returns the per-conjunct enforced mask (see
/// [`selection_enforced_mask`]) aligned with `conjuncts`.
pub(super) fn attr_selection(
    handle: &TableHandle,
    date: Date,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
    designated: Option<usize>,
    pruning: &Pruning,
    conjuncts: &[Expr],
    dict: &SymSnapshot,
    now_ns: i64,
    engine: Option<&crate::Engine>,
    use_attributes: bool,
) -> (SourceSelection, Vec<bool>) {
    let rows = source.row_count();
    let full = SourceSelection::Range(0..rows);
    let no_mask = || vec![false; conjuncts.len()];
    if !use_attributes || rows == 0 {
        return (full, no_mask());
    }
    // A ts intersect/trim only discharges ts conjuncts when it
    // applied a lower bound above the NULL sentinel (see
    // `conjunct_ts_bound`).
    let lo_exact = pruning.lo.is_some_and(|v| v != i64::MIN);
    // Sorted-timestamp narrowing.
    let ts_range: Option<std::ops::Range<usize>> = if let (Some(ts_idx), Some(def)) =
        (designated, designated.and_then(|i| schema.get(i)))
    {
        if pruning.lo.is_some() || pruning.hi.is_some() {
            let sorted = match source {
                PartitionSource::Disk { partition, .. } => {
                    partition.sorted_attr(&def.name).unwrap_or(false)
                }
                PartitionSource::Mem { .. } => handle.mem_sorted_flag(date),
                PartitionSource::Empty { .. } => false,
            };
            if sorted {
                match source.column_slice(schema, ts_idx) {
                    Ok(ColumnSlice::Timestamp(v)) => Some(crate::attributes::binary_search_range(
                        v,
                        pruning.lo.unwrap_or(i64::MIN),
                        pruning.hi.unwrap_or(i64::MAX),
                    )),
                    _ => None,
                }
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };
    // Parted body (Phase 7a): exact symbol slices, ts-windowed per
    // slice; a non-empty tail segment unions in as positions.
    if let Some((pcol, pi)) = source_parted(handle, date, schema, source) {
        let body = pi.body_rows().min(rows);
        let tail_nonempty = body < rows;
        // Lazy (Phase 7c Q3cold/Q1): only touch the ts column file
        // when a ts bound actually needs it. Without bounds the
        // slice is unused (symbol slices / tail union are exact
        // without it), and opening it faults in a whole cold column.
        let ts_slice: Option<&[i64]> = match designated {
            Some(ti) if pruning.lo.is_some() || pruning.hi.is_some() => {
                match source.column_slice(schema, ti) {
                    Ok(ColumnSlice::Timestamp(v)) => Some(v),
                    _ => None,
                }
            }
            _ => None,
        };
        if let Some((gcol, gci, ids)) = grouped_symbol_ids(conjuncts, schema, dict, now_ns) {
            if gcol == pcol {
                let (lo, hi) = (pruning.lo, pruning.hi);
                let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
                for &id in &ids {
                    let sl = pi.slice(id);
                    let sl = sl.start..sl.end.min(body);
                    let sl = match ts_slice {
                        Some(ts) => slice_ts_intersect(ts, sl, lo, hi),
                        None => sl,
                    };
                    if sl.end > sl.start {
                        ranges.push(sl);
                    }
                }
                if !tail_nonempty {
                    // Exact symbol slices, ts-intersected when a ts
                    // slice was available: both conjunct kinds are
                    // discharged (ts only under the lo_exact guard).
                    let ts_exact = ts_slice.is_some() && lo_exact;
                    return (
                        SourceSelection::Ranges(ranges),
                        selection_enforced_mask(
                            conjuncts,
                            designated,
                            dict,
                            now_ns,
                            ts_exact,
                            Some(gci),
                        ),
                    );
                }
                let mut positions: Vec<u32> = Vec::new();
                for r in &ranges {
                    positions.extend(r.start as u32..r.end as u32);
                }
                match ts_slice {
                    Some(ts) if lo.is_some() || hi.is_some() => {
                        for (p, &t) in ts.iter().enumerate().take(rows).skip(body) {
                            if lo.is_none_or(|v| t >= v) && hi.is_none_or(|v| t <= v) {
                                positions.push(p as u32);
                            }
                        }
                    }
                    _ => positions.extend(body as u32..rows as u32),
                }
                positions.sort_unstable();
                positions.dedup();
                // Tail rows carry arbitrary symbols, so only the ts
                // conjuncts are discharged here (body slices were
                // intersected and tail rows ts-filtered, both only
                // when `ts_slice` was available).
                let ts_exact = ts_slice.is_some() && lo_exact;
                return (
                    SourceSelection::Positions(positions),
                    selection_enforced_mask(conjuncts, designated, dict, now_ns, ts_exact, None),
                );
            }
        }
        // Secondary index + ts range: when a registered index can
        // bound the non-ts conjuncts, prefer its candidates and
        // intersect with the ts window (cheaper than scanning the
        // whole ts window when the indexed predicate is selective;
        // correctness never depends on it — the mask stays
        // all-false and WHERE is re-evaluated over candidates).
        if !tail_nonempty && (pruning.lo.is_some() || pruning.hi.is_some()) {
            if let Some(engine) = engine {
                if let Some(positions) = super::super::indexes::secondary_positions(
                    engine, handle, date, schema, source, conjuncts, dict, now_ns,
                ) {
                    let positions: Vec<u32> = match ts_slice {
                        Some(ts) => positions
                            .into_iter()
                            .filter(|&p| {
                                let t = ts[p as usize];
                                pruning.lo.is_none_or(|v| t >= v)
                                    && pruning.hi.is_none_or(|v| t <= v)
                            })
                            .collect(),
                        None => positions,
                    };
                    return (SourceSelection::Positions(positions), no_mask());
                }
            }
        }
        // Timestamp-window-only probe over a fully sealed body.
        if !tail_nonempty && (pruning.lo.is_some() || pruning.hi.is_some()) {
            if let Some(ts) = ts_slice {
                let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
                for w in pi.offsets().windows(2) {
                    let sl = slice_ts_intersect(
                        ts,
                        w[0] as usize..w[1] as usize,
                        pruning.lo,
                        pruning.hi,
                    );
                    if sl.end > sl.start {
                        ranges.push(sl);
                    }
                }
                return (
                    SourceSelection::Ranges(ranges),
                    selection_enforced_mask(conjuncts, designated, dict, now_ns, lo_exact, None),
                );
            }
        }
    }
    // Grouped-index positions for a selective symbol predicate.
    if let Some((col_idx, gci, ids)) = grouped_symbol_ids(conjuncts, schema, dict, now_ns) {
        let col_name = schema.get(col_idx).map(|c| c.name.clone());
        let index: Option<Arc<crate::attributes::GroupIndex>> = match source {
            PartitionSource::Disk { partition, .. } => col_name
                .as_deref()
                .and_then(|n| partition.group_index(n).ok()),
            PartitionSource::Mem { .. } => match source.column_slice(schema, col_idx) {
                Ok(ColumnSlice::Symbol(v)) => handle.mem_group_index(date, col_idx, v),
                _ => None,
            },
            PartitionSource::Empty { .. } => None,
        };
        if let (Some(index), Some(_)) = (index, col_name) {
            let mut positions: Vec<u32> = Vec::new();
            for &id in &ids {
                positions.extend_from_slice(index.positions(id));
            }
            if ids.len() > 1 {
                positions.sort_unstable();
                positions.dedup();
            }
            // Selectivity gate: at most ~10% of the partition.
            if positions.len().saturating_mul(10) <= rows {
                let ts_trimmed = ts_range.is_some();
                if let Some(range) = &ts_range {
                    let start = positions.partition_point(|&p| (p as usize) < range.start);
                    let end = positions.partition_point(|&p| (p as usize) < range.end);
                    positions = positions.get(start..end).unwrap_or(&[]).to_vec();
                }
                return (
                    SourceSelection::Positions(positions),
                    selection_enforced_mask(
                        conjuncts,
                        designated,
                        dict,
                        now_ns,
                        ts_trimmed && lo_exact,
                        Some(gci),
                    ),
                );
            }
        }
    }
    // Secondary-index positions (registered CREATE INDEX
    // definitions other than single-column SYMBOL, which the
    // grouped branch above serves via `.gidx`): a superset hint
    // only — the enforced mask stays all-false, so the executor
    // re-evaluates every conjunct over the candidates.
    if let Some(engine) = engine {
        if let Some(mut positions) = super::super::indexes::secondary_positions(
            engine, handle, date, schema, source, conjuncts, dict, now_ns,
        ) {
            if let Some(range) = &ts_range {
                let start = positions.partition_point(|&p| (p as usize) < range.start);
                let end = positions.partition_point(|&p| (p as usize) < range.end);
                positions = positions.get(start..end).unwrap_or(&[]).to_vec();
            }
            return (SourceSelection::Positions(positions), no_mask());
        }
    }
    match ts_range {
        Some(r) => (
            SourceSelection::Range(r),
            selection_enforced_mask(conjuncts, designated, dict, now_ns, lo_exact, None),
        ),
        None => (full, no_mask()),
    }
}

/// Rows a selection skips, split by mechanism: `(ts search, index)`.
/// Shared with mutation scans so `execute_with_stats` reports the same
/// pruning signal UPDATE/DELETE get from SELECT's attribute machinery.
pub(super) fn selection_skipped(rows: usize, sel: &SourceSelection) -> (u64, u64) {
    let kept = sel.len();
    match sel {
        SourceSelection::Range(_) => ((rows.saturating_sub(kept)) as u64, 0),
        SourceSelection::Positions(_) | SourceSelection::Ranges(_) => {
            (0, (rows.saturating_sub(kept)) as u64)
        }
    }
}

/// Fold one selection into the scan statistics.
pub(super) fn attr_stats_add(stats: &mut ExecStats, rows: usize, sel: &SourceSelection) {
    let (ts, index) = selection_skipped(rows, sel);
    stats.rows_skipped_by_ts_search += ts;
    stats.rows_skipped_by_group_index += index;
}

pub(super) fn sort_entries(
    entries: &mut Vec<Entry>,
    order_by: &[OrderItem],
    dict: &SymSnapshot,
    cancel: Option<&CancelToken>,
) -> Result<()> {
    if order_by.is_empty() || entries.len() < 2 {
        return check_token(cancel);
    }
    // Already-ordered skip (Phase 7c Q11): clustered slices and
    // window outputs arrive ts-ordered; a stable sort would keep
    // that order, so detect it with one linear pass instead of
    // paying O(n log n) comparisons.
    let cmp_pair = |a: &Entry, b: &Entry| -> std::cmp::Ordering {
        for (idx, item) in order_by.iter().enumerate() {
            let ord = compare_key(&a.keys[idx], &b.keys[idx], item, dict);
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    };
    if let Some(token) = cancel {
        token.check()?;
        let mut already = true;
        for (wi, w) in entries.windows(2).enumerate() {
            if wi & (CHUNK_ROWS - 1) == 0 {
                token.check()?;
            }
            if cmp_pair(&w[0], &w[1]) == std::cmp::Ordering::Greater {
                already = false;
                break;
            }
        }
        if already {
            return Ok(());
        }
        // Cancellable path: merge-sort row indexes (checking per
        // chunk of merges), then reorder the entries by permutation.
        let mut perm: Vec<u32> = (0..entries.len() as u32).collect();
        merge_sort_cancellable(
            &mut perm,
            |&a, &b| cmp_pair(&entries[a as usize], &entries[b as usize]),
            cancel,
        )?;
        let mut taken: Vec<Option<Entry>> = std::mem::take(entries).into_iter().map(Some).collect();
        let mut reordered: Vec<Entry> = Vec::with_capacity(taken.len());
        for &i in &perm {
            match taken.get_mut(i as usize).and_then(Option::take) {
                Some(entry) => reordered.push(entry),
                None => return Err(internal_err("sort permutation lost an entry")),
            }
        }
        *entries = reordered;
        return Ok(());
    }
    if entries
        .windows(2)
        .all(|w| cmp_pair(&w[0], &w[1]) != std::cmp::Ordering::Greater)
    {
        return Ok(());
    }
    entries.sort_by(|a, b| cmp_pair(a, b));
    Ok(())
}

/// Sort collected `(value, order-keys)` pairs by the aggregate's inline
/// ORDER BY. `nulls_first` is a per-key override (PostgreSQL default:
/// NULLS LAST for ASC, NULLS FIRST for DESC when unspecified).
pub(super) fn sort_collected(
    items: &mut [(Value, Vec<Value>)],
    order_by: &[super::super::plan::AggregateOrder],
    dict: &SymSnapshot,
) {
    if order_by.is_empty() {
        return;
    }
    items.sort_by(|a, b| {
        for (k, o) in order_by.iter().enumerate() {
            let av = a.1.get(k).unwrap_or(&Value::Null);
            let bv = b.1.get(k).unwrap_or(&Value::Null);
            // NULL placement is independent of the ASC/DESC direction of
            // the non-NULL values (the same rule `compare_key` uses for a
            // plain ORDER BY). Reversing the NULL comparison for DESC, as
            // this helper did before, inverted an explicit DESC NULLS
            // FIRST/LAST clause. The default is PostgreSQL's: NULLS FIRST
            // for DESC, NULLS LAST for ASC.
            if av.is_null() != bv.is_null() {
                let nulls_first = o.nulls_first.unwrap_or(o.desc);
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

/// A fused predicate re-based on the `[start, start + len)` window
/// of its column slice (for the word-at-a-time `PredDeleted`
/// kernels, which count/sum one 64-row block at a time).
pub(super) fn fused_pred_subslice<'a>(
    pred: &FusedPred<'a>,
    start: usize,
    len: usize,
) -> FusedPred<'a> {
    fn window<T>(s: &[T], start: usize, len: usize) -> &[T] {
        let lo = start.min(s.len());
        let hi = lo.saturating_add(len).min(s.len());
        &s[lo..hi]
    }
    match *pred {
        FusedPred::CmpF64(s, c, op) => FusedPred::CmpF64(window(s, start, len), c, op),
        FusedPred::CmpI64(s, c, op) => FusedPred::CmpI64(window(s, start, len), c, op),
        FusedPred::CmpI16(s, c, op) => FusedPred::CmpI16(window(s, start, len), c, op),
        FusedPred::CmpI32(s, c, op) => FusedPred::CmpI32(window(s, start, len), c, op),
        FusedPred::CmpNum8(s, c, op) => FusedPred::CmpNum8(window(s, start, len), c, op),
        FusedPred::CmpBool(s, c, op) => FusedPred::CmpBool(window(s, start, len), c, op),
        FusedPred::SymCmp(s, kind, negated) => {
            FusedPred::SymCmp(window(s, start, len), kind, negated)
        }
        FusedPred::Arith(ref p) => FusedPred::Arith(p.rebase(start)),
    }
}

/// `(sum, n, min, max)` over a float slice with the same 4-lane
/// assignment as [`kern_sum_float_slice`]'s ungrouped branch (NaN is
/// NULL). Used by the run-based grouped kernels below.
pub(super) fn f64_slice_stats(s: &[f64]) -> (CompensatedSum, u64, Option<f64>, Option<f64>) {
    let (mut s0, mut s1, mut s2, mut s3) = (
        CompensatedSum::default(),
        CompensatedSum::default(),
        CompensatedSum::default(),
        CompensatedSum::default(),
    );
    let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
    let mut mn: Option<f64> = None;
    let mut mx: Option<f64> = None;
    macro_rules! take {
        ($v:expr, $s:ident, $n:ident) => {
            if !rel_float_is_null($v) {
                $s.push($v);
                $n += 1;
                if mn.is_none_or(|c| c.is_nan() || $v < c) {
                    mn = Some($v);
                }
                if mx.is_none_or(|c| $v.is_nan() || $v > c) {
                    mx = Some($v);
                }
            }
        };
    }
    let (chunks, remainder) = s.as_chunks::<4>();
    for &[a, b, c, d] in chunks {
        take!(a, s0, n0);
        take!(b, s1, n1);
        take!(c, s2, n2);
        take!(d, s3, n3);
    }
    for &v in remainder {
        take!(v, s0, n0);
    }
    s0.merge(s1);
    s0.merge(s2);
    s0.merge(s3);
    (s0, n0 + n1 + n2 + n3, mn, mx)
}

/// `(sum, n, min, max)` over an integer slice with the same 4-lane
/// assignment as [`kern_sum_long_slice`]'s ungrouped branch
/// (`LONG_NULL` is NULL).
pub(super) fn i64_slice_stats(s: &[i64]) -> (i128, u64, Option<i64>, Option<i64>) {
    let (mut s0, mut s1, mut s2, mut s3) = (0i128, 0i128, 0i128, 0i128);
    let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
    let mut mn: Option<i64> = None;
    let mut mx: Option<i64> = None;
    macro_rules! take {
        ($v:expr, $s:ident, $n:ident) => {
            if $v != LONG_NULL {
                $s += i128::from($v);
                $n += 1;
                if mn.is_none_or(|c| $v < c) {
                    mn = Some($v);
                }
                if mx.is_none_or(|c| $v > c) {
                    mx = Some($v);
                }
            }
        };
    }
    let (chunks, remainder) = s.as_chunks::<4>();
    for &[a, b, c, d] in chunks {
        take!(a, s0, n0);
        take!(b, s1, n1);
        take!(c, s2, n2);
        take!(d, s3, n3);
    }
    for &v in remainder {
        take!(v, s0, n0);
    }
    ((s0 + s1) + (s2 + s3), n0 + n1 + n2 + n3, mn, mx)
}

/// NULL-placement + DESC ordering for an already-extracted optional
/// key (rank or borrowed text), mirroring [`compare_key`].
pub(super) fn cmp_ordered_opt<T: Ord>(
    a: Option<T>,
    b: Option<T>,
    item: &OrderItem,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let nulls_first = item.nulls_first.unwrap_or(item.desc);
    let ord = match (a, b) {
        (None, None) => return Ordering::Equal,
        (None, Some(_)) => {
            return if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            return if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(x), Some(y)) => x.cmp(&y),
    };
    if item.desc {
        ord.reverse()
    } else {
        ord
    }
}

// ---------------------------------------------------------------------------
// Bounded partial selection for ORDER BY... LIMIT
// ---------------------------------------------------------------------------

/// Offer `item` to a bounded max-heap of at most `k` elements. `greater(a, b)`
/// is true when `a` sorts *after* `b` under the query's full ordering
/// (key cascade with physical-order tie-break). The heap root is therefore
/// the worst element currently kept; a later item displaces it only when it
/// is strictly better. Because rows are offered in physical order and the
/// tie-break is the physical index, equal-key rows never displace earlier
/// equal-key rows — this is exactly the stability of the full sort path.
fn topk_offer<T>(heap: &mut Vec<T>, k: usize, item: T, greater: impl Fn(&T, &T) -> bool) {
    if heap.len() < k {
        heap.push(item);
        let mut i = heap.len() - 1;
        while i > 0 {
            let p = (i - 1) / 2;
            if greater(&heap[i], &heap[p]) {
                heap.swap(i, p);
                i = p;
            } else {
                break;
            }
        }
        return;
    }
    if heap.is_empty() || !greater(&item, &heap[0]) {
        // `item` is better than the current worst (or the heap is empty):
        // evict the worst. Equal keys compare worse for the later row, so
        // they are rejected here and the earlier row survives.
        heap[0] = item;
        let mut i = 0usize;
        loop {
            let l = 2 * i + 1;
            let r = 2 * i + 2;
            let mut worst = i;
            if l < heap.len() && greater(&heap[l], &heap[worst]) {
                worst = l;
            }
            if r < heap.len() && greater(&heap[r], &heap[worst]) {
                worst = r;
            }
            if worst == i {
                break;
            }
            heap.swap(i, worst);
            i = worst;
        }
    }
}

/// `(OFFSET + LIMIT)` for a plain row query with a bounded top-K shape.
/// DISTINCT, window and join plans never reach this path (they use the
/// Entry/materialised-relation executors), so they keep the generic sort.
pub(super) fn direct_topk_k(plan: &SelectPlan) -> Option<usize> {
    if plan.is_aggregate || plan.distinct || plan.order_by.is_empty() {
        return None;
    }
    let limit = plan.limit?;
    if limit == 0 {
        return None;
    }
    let k = plan.offset.saturating_add(limit);
    (k <= TOPK_K_CAP).then_some(k)
}

/// Reduce one direct chunk to its local top-`k` rows before materialising
/// the chunk result. Every chunk is processed in physical order and the
/// kept rows are re-sorted by (key cascade, physical index), so the later
/// global stable sort sees exactly the same relative order as it would
/// have seen on the full chunk. Local top-`k` is a superset of global
/// top-`k`, so the merge cannot miss an answer row.
pub(super) fn reduce_direct_chunk_topk(
    plan: &SelectPlan,
    chunk: DirectChunk,
    dict: &SymSnapshot,
    k: usize,
) -> Result<DirectChunk> {
    if chunk.kept <= k || k == 0 {
        return Ok(chunk);
    }
    let nk = plan.order_by.len();
    let cmp = |a: u32, b: u32| -> std::cmp::Ordering {
        for (idx, item) in plan.order_by.iter().enumerate() {
            let ord = cmp_direct_key(
                &chunk.keys[a as usize * nk + idx],
                &chunk.keys[b as usize * nk + idx],
                item,
                dict,
                &chunk.dense_parts,
            );
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        a.cmp(&b)
    };
    let mut heap: Vec<u32> = Vec::with_capacity(k);
    for row in 0..chunk.kept as u32 {
        topk_offer(&mut heap, k, row, |a, b| {
            cmp(*a, *b) == std::cmp::Ordering::Greater
        });
    }
    heap.sort_by(|&a, &b| cmp(a, b));
    let mut keys = Vec::with_capacity(heap.len() * nk);
    for &row in &heap {
        keys.extend_from_slice(&chunk.keys[row as usize * nk..row as usize * nk + nk]);
    }
    let types = plan.output_types();
    let cols = gather_result_columns(&chunk.cols, &heap, &types)?;
    Ok(DirectChunk {
        cols,
        keys,
        kept: heap.len(),
        dense_parts: chunk.dense_parts,
    })
}

// ---------------------------------------------------------------------------
// SELECT execution
// ---------------------------------------------------------------------------

/// Execute a planned `SELECT` and fill `stats`.
/// Whether the attribute selections for *every* scanned source
/// enforce *every* WHERE conjunct exactly (the per-conjunct mask
/// from [`attr_selection`]). When true the executor may run the
/// scan with `where_expr = None`: selected rows are precisely the
/// rows the filter would keep, so re-evaluating the predicate per
/// row (tri-state mask / fused-predicate dispatch in every kernel)
/// is redundant work. Conservative guards: no drop when a top-k
/// trim is in play (the trimmed selection is a candidate superset
/// by design, and the generic filter + sort/limit tail is the
/// proved-correct combination there), and no drop unless the mask
/// vector aligns with the conjunct list for every source.
pub(super) fn all_conjuncts_enforced(
    plan: &SelectPlan,
    conjuncts: &[Expr],
    masks: &[Vec<bool>],
    topk_matched: bool,
) -> bool {
    !topk_matched
        && plan.where_expr.is_some()
        && !conjuncts.is_empty()
        && masks
            .iter()
            .all(|m| m.len() == conjuncts.len() && m.iter().all(|&b| b))
}

/// Typed direct path for a lone `median` / `percentile_cont` /
/// `percentile_disc` over one plain numeric/timestamp column,
/// ungrouped or grouped by one plain symbol column. The generic
/// path collects one `Value` per row and merges per-chunk vectors;
/// here raw scalars stream straight from the column slices into
/// per-group buffers and finish with introselect, skipping NULLs
/// (NaN floats, typed sentinels) exactly as the generic collectors
/// do. `WHERE` reuses the shared chunk mask (tombstones ANDed);
/// disk reads go through `column_slice`, so UPDATE overlays apply.
/// Everything else — non-plain arguments, distinct aggregates,
/// numeric (exact-decimal) result types, non-constant or
/// out-of-range fractions, `-0.0` inputs, unknown dictionary ids —
/// declines to the generic path, which owns those semantics.
#[allow(clippy::too_many_lines)]
pub(super) fn try_order_stats_direct<'a>(
    plan: &'a SelectPlan,
    sources: &[PartitionSource<'a>],
    sels: Option<&[SourceSelection]>,
    dict_ref: &'a SymSnapshot,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Option<ResultSet>> {
    if !plan.is_aggregate
        || plan.source.is_some()
        || plan.distinct
        || plan.latest_on.is_some()
        || plan.sample_by.is_some()
        || !plan.windows.is_empty()
        || !plan.grouping_sets.is_empty()
        || plan.aggregates.len() != 1
        || sources
            .iter()
            .any(|s| matches!(s, PartitionSource::Empty { .. }))
    {
        return Ok(None);
    }
    let def = &plan.aggregates[0];
    if def.distinct || matches!(def.ty, SqlType::Numeric(_)) {
        return Ok(None);
    }
    let func = def.func;
    if !matches!(
        func,
        AggFunc::Median | AggFunc::PercentileCont | AggFunc::PercentileDisc
    ) {
        return Ok(None);
    }
    let arg_idx = match &def.arg {
        Some(Expr::Column { idx, .. }) => *idx,
        _ => return Ok(None),
    };
    let kind = match plan.schema.get(arg_idx).map(|c| c.ty) {
        Some(ColumnType::Float) | Some(ColumnType::Real) => OsKind::F64,
        Some(ColumnType::Long) | Some(ColumnType::Int) | Some(ColumnType::Short) => OsKind::Long,
        Some(ColumnType::Timestamp) => OsKind::Ts,
        _ => return Ok(None),
    };
    if !plan.referenced_columns.contains(&arg_idx) {
        return Ok(None);
    }
    // Percentile fraction: constant literal only, in range. The
    // generic finaliser owns NULL/non-constant fractions and the
    // out-of-range error, so those shapes decline untouched.
    let p: f64 = if func == AggFunc::Median {
        0.5
    } else {
        // SQL numeric literals plan as `Value::Numeric`; the generic
        // finaliser converts them with `to_f64`, and so do we (the
        // exact-decimal result path is declined via `def.ty` above).
        match def.extra_args.first() {
            Some(Expr::Literal(Value::Float(x))) => *x,
            Some(Expr::Literal(Value::Long(x))) => *x as f64,
            Some(Expr::Literal(Value::Numeric(d))) => d.to_f64(),
            _ => return Ok(None),
        }
    };
    if func != AggFunc::Median && !(0.0..=1.0).contains(&p) {
        return Ok(None);
    }
    let (grouped, sym_idx) = match plan.group_by.as_slice() {
        [] => (false, None),
        [Expr::Column { idx, ty, .. }] if *ty == SqlType::Symbol => (true, Some(*idx)),
        _ => return Ok(None),
    };
    if grouped {
        let sidx = sym_idx.expect("grouped");
        if plan.schema.get(sidx).map(|c| c.ty) != Some(ColumnType::Symbol)
            || !plan.referenced_columns.contains(&sidx)
        {
            return Ok(None);
        }
    }
    let dict_len = dict_ref.len();
    if grouped && dict_len + 1 > (1 << 21) {
        return Ok(None);
    }
    let slot_of = |id: u32| -> Option<u32> {
        if id == SYMBOL_NULL {
            Some(dict_len as u32)
        } else if (id as usize) < dict_len {
            Some(id)
        } else {
            None
        }
    };
    let mut col = OsCollector::new(grouped, dict_len + 1, kind);
    for (sidx, source) in sources.iter().enumerate() {
        stats.check_cancel()?;
        match sels.and_then(|s| s.get(sidx)) {
            Some(SourceSelection::Positions(positions)) => {
                if plan.where_expr.is_some() {
                    return Ok(None);
                }
                let arg_slice = source.column_slice(&plan.schema, arg_idx)?;
                let sym_slice: Option<ColumnSlice<'_>> = match sym_idx {
                    Some(si) => {
                        let s = source.column_slice(&plan.schema, si)?;
                        if !matches!(s, ColumnSlice::Symbol(_)) {
                            return Ok(None);
                        }
                        Some(s)
                    }
                    None => None,
                };
                let deleted = source.deleted_state();
                for (n, &p) in positions.iter().enumerate() {
                    if n & (CHUNK_ROWS - 1) == 0 && n > 0 {
                        stats.check_cancel()?;
                        col.charge_budget()?;
                    }
                    let pos = p as usize;
                    if deleted.is_some_and(|d| d.is_deleted(pos)) {
                        continue;
                    }
                    let slot: Option<u32> = match (grouped, sym_slice) {
                        (true, Some(ColumnSlice::Symbol(syms))) => {
                            let id = syms.get(pos).copied().unwrap_or(SYMBOL_NULL);
                            let Some(slot) = slot_of(id) else {
                                return Ok(None);
                            };
                            col.mark(slot);
                            Some(slot)
                        }
                        (true, _) => return Ok(None),
                        _ => None,
                    };
                    match os_extract(&arg_slice, pos, kind) {
                        Some(Some(v)) => col.emit(slot, v),
                        Some(None) => {}
                        None => return Ok(None),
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
                        col.charge_budget()?;
                        let end = (start + CHUNK_ROWS).min(range.end);
                        let chunk = make_chunk(plan, source, start..end, dict_ref, now_ns)?;
                        let arg_slice: ColumnSlice<'_> =
                            match chunk.slices.get(arg_idx).and_then(|s| s.as_ref()) {
                                Some(ChunkCol::Storage(s)) => *s,
                                _ => return Ok(None),
                            };
                        let syms: Option<&[u32]> = match sym_idx {
                            Some(si) => match chunk.slices.get(si).and_then(|s| s.as_ref()) {
                                Some(ChunkCol::Storage(ColumnSlice::Symbol(v))) => Some(*v),
                                _ => return Ok(None),
                            },
                            None => None,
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
                            let slot: Option<u32> = match syms {
                                Some(syms) => {
                                    let id = syms.get(i).copied().unwrap_or(SYMBOL_NULL);
                                    let Some(slot) = slot_of(id) else {
                                        return Ok(None);
                                    };
                                    col.mark(slot);
                                    Some(slot)
                                }
                                None => None,
                            };
                            match os_extract(&arg_slice, i, kind) {
                                Some(Some(v)) => col.emit(slot, v),
                                Some(None) => {}
                                None => return Ok(None),
                            }
                        }
                        start = end;
                    }
                }
            }
        }
    }
    // Charge any tail values since the last chunk boundary.
    col.charge_budget()?;
    let mut entries: Vec<Entry> = Vec::new();
    if grouped {
        for slot in std::mem::take(&mut col.order) {
            let agg_value = match kind {
                OsKind::F64 => os_finalize_f64(func, p, &mut col.gf[slot as usize]),
                OsKind::Long | OsKind::Ts => {
                    os_finalize_i64(kind, func, p, &mut col.gi[slot as usize])
                }
            };
            let key_values = sym_slot_key_values(slot as usize, dict_len, dict_ref);
            if let Some(entry) = os_entry(plan, key_values, agg_value, dict_ref, now_ns)? {
                entries.push(entry);
            }
        }
    } else {
        let agg_value = match kind {
            OsKind::F64 => os_finalize_f64(func, p, &mut col.f),
            OsKind::Long | OsKind::Ts => os_finalize_i64(kind, func, p, &mut col.i),
        };
        if let Some(entry) = os_entry(plan, Vec::new(), agg_value, dict_ref, now_ns)? {
            entries.push(entry);
        }
    }
    sort_entries(&mut entries, &plan.order_by, dict_ref, stats.cancel_token())?;
    let entries = apply_offset_limit(entries, plan.offset, plan.limit);
    Ok(Some(entries_to_result_set(plan, entries)?))
}

/// Top-level `WHERE` conjuncts of a plan.
pub(super) fn where_conjuncts(plan: &SelectPlan) -> Vec<Expr> {
    match &plan.where_expr {
        Some(w) => {
            let mut v: Vec<&Expr> = Vec::new();
            collect_conjuncts(w, &mut v);
            v.into_iter().cloned().collect()
        }
        None => Vec::new(),
    }
}

/// Order-preserving packed bits for a float (with -0.0 normalized).
pub(super) fn float_ordered_bits(x: f64) -> u64 {
    let x = if x == 0.0 { 0.0 } else { x };
    let bits = x.to_bits();
    if bits >> 63 == 1 {
        !bits
    } else {
        bits | (1u64 << 63)
    }
}

/// Storage-order symbol segment scan for the identity fast path:
/// segments of equal id iff ids are non-decreasing (NULL ==
/// `SYMBOL_NULL` == `u32::MAX` therefore sorts last, matching the
/// counting-sort group order). Outer `None` = cancelled, inner
/// `None` = not grouped (decline to the generic path).
pub(super) fn identity_symbol_segments(
    ids: &[u32],
    cancel: Option<&CancelToken>,
) -> Option<Option<Vec<(usize, usize)>>> {
    let n = ids.len();
    if n == 0 {
        return Some(Some(vec![(0, 0)]));
    }
    let mut segs: Vec<(usize, usize)> = Vec::new();
    let mut start = 0usize;
    for (i, w) in ids.windows(2).enumerate() {
        let row = i + 1;
        if row & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
            return None;
        }
        let (prev, cur) = (w[0], w[1]);
        if cur < prev {
            return Some(None);
        }
        if cur != prev {
            segs.push((start, row));
            start = row;
        }
    }
    segs.push((start, n));
    Some(Some(segs))
}

/// Within-segment order check over a typed `i64` slice (Long /
/// Timestamp; both use `i64::MIN` as the NULL sentinel), replicating
/// the packed/oriented semantics exactly: NULLs sort first iff
/// `nulls_first_eff`, non-NULLs ascend iff `!desc`. Outer `None` =
/// cancelled. Callers guarantee `vals.len() >= every segment end`.
pub(super) fn identity_ordered_i64(
    vals: &[i64],
    segs: &[(usize, usize)],
    desc: bool,
    nulls_first_eff: bool,
    cancel: Option<&CancelToken>,
) -> Option<bool> {
    for &(gs, ge) in segs {
        if gs & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
            return None;
        }
        for (i, w) in vals[gs..ge].windows(2).enumerate() {
            let row = gs + i + 1;
            if row & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
                return None;
            }
            let (a, b) = (w[0], w[1]);
            let a_null = a == i64::MIN;
            let b_null = b == i64::MIN;
            match (a_null, b_null) {
                (true, true) => {}
                (true, false) => {
                    if !nulls_first_eff {
                        return Some(false);
                    }
                }
                (false, true) => {
                    if nulls_first_eff {
                        return Some(false);
                    }
                }
                (false, false) => {
                    if desc {
                        if b > a {
                            return Some(false);
                        }
                    } else if b < a {
                        return Some(false);
                    }
                }
            }
        }
    }
    Some(true)
}

/// Float variant of [`identity_ordered_i64`] (NaN = NULL);
/// non-NaN comparison matches the packed-bits order (including
/// `-0.0 == 0.0`).
pub(super) fn identity_ordered_f64(
    vals: &[f64],
    segs: &[(usize, usize)],
    desc: bool,
    nulls_first_eff: bool,
    cancel: Option<&CancelToken>,
) -> Option<bool> {
    for &(gs, ge) in segs {
        if gs & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
            return None;
        }
        for (i, w) in vals[gs..ge].windows(2).enumerate() {
            let row = gs + i + 1;
            if row & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
                return None;
            }
            let (a, b) = (w[0], w[1]);
            let a_null = rel_float_is_null(a);
            let b_null = rel_float_is_null(b);
            match (a_null, b_null) {
                (true, true) => {}
                (true, false) => {
                    if !nulls_first_eff {
                        return Some(false);
                    }
                }
                (false, true) => {
                    if nulls_first_eff {
                        return Some(false);
                    }
                }
                (false, false) => {
                    // NaN is the greatest value (PostgreSQL ordering).
                    let bad = if a.is_nan() || b.is_nan() {
                        let ord = if a.is_nan() && b.is_nan() {
                            std::cmp::Ordering::Equal
                        } else if a.is_nan() {
                            std::cmp::Ordering::Greater
                        } else {
                            std::cmp::Ordering::Less
                        };
                        if desc {
                            ord == std::cmp::Ordering::Less
                        } else {
                            ord == std::cmp::Ordering::Greater
                        }
                    } else if desc {
                        b > a
                    } else {
                        b < a
                    };
                    if bad {
                        return Some(false);
                    }
                }
            }
        }
    }
    Some(true)
}

/// Per-column statistics for fused direct parted SAMPLE BY runs:
/// one pass over a run computes everything several aggregates over
/// the same column need (Q9all: avg/min/max over `px`). Float
/// summation uses [`CompensatedSum`], matching [`parted_direct_agg`]'s
/// accuracy rather than depending on evaluation order. The i128 sum
/// (and truncated int min/max) are only
/// accumulated when some grouped def actually needs them, preserving
/// `parted_direct_agg`'s error propagation (no spurious errors from
/// defs that never convert).
pub(super) struct ColStats {
    pub(super) f_sum: CompensatedSum,
    pub(super) i128_sum: i128,
    pub(super) n: u64,
    pub(super) f_min: Option<f64>,
    pub(super) f_max: Option<f64>,
    pub(super) i_min: Option<i64>,
    pub(super) i_max: Option<i64>,
    /// Extremal-row values in scan order (FIRST/LAST, issue #293):
    /// `None` also when the extremal row's value is NULL.
    pub(super) f_first: Option<f64>,
    pub(super) f_last: Option<f64>,
    pub(super) i_first: Option<i64>,
    pub(super) i_last: Option<i64>,
}

pub(super) fn col_stats_f(v: &[f64], need_i128: bool, need_sum: bool) -> Result<ColStats> {
    let (mut acc, mut n) = (CompensatedSum::default(), 0u64);
    let (mut f_min, mut f_max): (Option<f64>, Option<f64>) = (None, None);
    let (mut i128_sum, mut i_min, mut i_max): (i128, Option<i64>, Option<i64>) = (0, None, None);
    let (mut f_first, mut f_last): (Option<f64>, Option<f64>) = (None, None);
    // FIRST/LAST track the extremal row even when NULL (#293):
    // record them for every row, outside the non-NULL guard below.
    let mut seen_row = false;
    if need_i128 {
        for &x in v.iter() {
            if !seen_row {
                f_first = if x.is_nan() { None } else { Some(x) };
                seen_row = true;
            }
            f_last = if x.is_nan() { None } else { Some(x) };
            if !x.is_nan() {
                if need_sum {
                    acc.push(x);
                }
                n += 1;
                i128_sum += float_value_to_i128(x)?;
                let xi = x as i64;
                if i_min.is_none_or(|c| xi < c) {
                    i_min = Some(xi);
                }
                if i_max.is_none_or(|c| xi > c) {
                    i_max = Some(xi);
                }
                if f_min.is_none_or(|c| x < c) {
                    f_min = Some(x);
                }
                if f_max.is_none_or(|c| x > c) {
                    f_max = Some(x);
                }
            }
        }
    } else {
        for &x in v.iter() {
            if !seen_row {
                f_first = if x.is_nan() { None } else { Some(x) };
                seen_row = true;
            }
            f_last = if x.is_nan() { None } else { Some(x) };
            if !x.is_nan() {
                if need_sum {
                    acc.push(x);
                }
                n += 1;
                if f_min.is_none_or(|c| x < c) {
                    f_min = Some(x);
                }
                if f_max.is_none_or(|c| x > c) {
                    f_max = Some(x);
                }
            }
        }
    }
    Ok(ColStats {
        f_sum: acc,
        i128_sum,
        n,
        f_min,
        f_max,
        i_min,
        i_max,
        f_first,
        f_last,
        i_first: None,
        i_last: None,
    })
}

pub(super) fn col_stats_i(v: &[i64], null: i64, need_f: bool, need_sum: bool) -> ColStats {
    let (mut i128_sum, mut n) = (0i128, 0u64);
    let (mut i_min, mut i_max): (Option<i64>, Option<i64>) = (None, None);
    let (mut i_first, mut i_last): (Option<i64>, Option<i64>) = (None, None);
    let mut acc = CompensatedSum::default();
    // FIRST/LAST track the extremal row even when NULL (#293).
    let mut seen_row = false;
    if need_f {
        for &x in v.iter() {
            if !seen_row {
                i_first = if x == null { None } else { Some(x) };
                seen_row = true;
            }
            i_last = if x == null { None } else { Some(x) };
            if x != null {
                i128_sum += i128::from(x);
                if need_sum {
                    acc.push(x as f64);
                }
                n += 1;
                if i_min.is_none_or(|c| x < c) {
                    i_min = Some(x);
                }
                if i_max.is_none_or(|c| x > c) {
                    i_max = Some(x);
                }
            }
        }
    } else {
        for &x in v.iter() {
            if !seen_row {
                i_first = if x == null { None } else { Some(x) };
                seen_row = true;
            }
            i_last = if x == null { None } else { Some(x) };
            if x != null {
                i128_sum += i128::from(x);
                n += 1;
                if i_min.is_none_or(|c| x < c) {
                    i_min = Some(x);
                }
                if i_max.is_none_or(|c| x > c) {
                    i_max = Some(x);
                }
            }
        }
    }
    // int->float conversion is monotone, so float extremes derive
    // from the int extremes without a second accumulation branch.
    ColStats {
        f_sum: acc,
        i128_sum,
        n,
        f_min: i_min.map(|x| x as f64),
        f_max: i_max.map(|x| x as f64),
        i_min,
        i_max,
        f_first: i_first.map(|x| x as f64),
        f_last: i_last.map(|x| x as f64),
        i_first,
        i_last,
    }
}
