use super::*;

/// One ORDER BY key in transformed (ascending) RANGE-frame space:
/// `DESC` keys are negated, NULL keys become the infinity sentinel at
/// the end the window ORDER BY places them, and PRECEDING/FOLLOWING
/// offsets are then simply `-`/`+` (PostgreSQL semantics, including
/// duplicate keys — peers fall inside the same value interval).
#[derive(Clone, Copy)]
pub(super) enum RangeKey {
    NegInf,
    I(i128),
    F(f64),
    PosInf,
}

impl RangeKey {
    pub(super) fn cmp_key(self, other: RangeKey) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        let rank = |k: RangeKey| match k {
            RangeKey::NegInf => 0u8,
            RangeKey::I(_) | RangeKey::F(_) => 1,
            RangeKey::PosInf => 2,
        };
        let (ra, rb) = (rank(self), rank(other));
        if ra != rb {
            return ra.cmp(&rb);
        }
        match (self, other) {
            (RangeKey::I(a), RangeKey::I(b)) => a.cmp(&b),
            (RangeKey::F(a), RangeKey::F(b)) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
            // Mixed int/float keys in one ORDER BY expression: compare
            // through f64 (the planner's type unification makes this
            // unreachable for typed columns).
            (RangeKey::I(a), RangeKey::F(b)) => {
                (a as f64).partial_cmp(&b).unwrap_or(Ordering::Equal)
            }
            (RangeKey::F(a), RangeKey::I(b)) => {
                a.partial_cmp(&(b as f64)).unwrap_or(Ordering::Equal)
            }
            _ => Ordering::Equal,
        }
    }

    pub(super) fn add_i(self, d: i128) -> RangeKey {
        match self {
            RangeKey::I(v) => RangeKey::I(v.saturating_add(d)),
            RangeKey::F(v) => RangeKey::F(v + d as f64),
            other => other,
        }
    }

    pub(super) fn sub_i(self, d: i128) -> RangeKey {
        match self {
            RangeKey::I(v) => RangeKey::I(v.saturating_sub(d)),
            RangeKey::F(v) => RangeKey::F(v - d as f64),
            other => other,
        }
    }

    pub(super) fn add_f(self, d: f64) -> RangeKey {
        match self {
            RangeKey::F(v) => RangeKey::F(v + d),
            RangeKey::I(v) => RangeKey::F(v as f64 + d),
            other => other,
        }
    }

    pub(super) fn sub_f(self, d: f64) -> RangeKey {
        match self {
            RangeKey::F(v) => RangeKey::F(v - d),
            RangeKey::I(v) => RangeKey::F(v as f64 - d),
            other => other,
        }
    }
}

pub(super) fn source_contains_asof(source: &SourcePlan) -> bool {
    match source {
        SourcePlan::Join {
            left,
            right,
            join_type,
            ..
        } => {
            *join_type == JoinType::Asof
                || *join_type == JoinType::Splice
                || *join_type == JoinType::Window
                || source_contains_asof(left)
                || source_contains_asof(right)
        }
        _ => false,
    }
}

/// Left-side top-k hint (#436): a plain row SELECT over this ASOF
/// join with `LIMIT` whose ORDER BY keys reference only left-side
/// columns (or no ORDER BY). ASOF output rows are 1:1 with left
/// rows (a missing/tolerance-expired match still emits the left
/// row with NULL right columns), so matching only the first `k`
/// left rows in ORDER BY order (stable, physical-order tie-break)
/// yields exactly the rows the downstream sort+limit would keep.
pub(super) struct LeftTopK {
    pub(super) order_by: Vec<OrderItem>,
    pub(super) k: usize,
}

/// Compare optional typed values under one ORDER BY item: the same
/// NULL placement as [`compare_key`] (PostgreSQL default: NULLS
/// LAST for ASC, NULLS FIRST for DESC, explicit clause wins).
fn cmp_topk_opt<T: Ord>(a: Option<T>, b: Option<T>, item: &OrderItem) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let nulls_first = item.nulls_first.unwrap_or(item.desc);
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(x), Some(y)) => {
            let ord = x.cmp(&y);
            if item.desc {
                ord.reverse()
            } else {
                ord
            }
        }
    }
}

/// Row comparison over plain-column ORDER BY keys: typed fast path
/// for Timestamp/Long columns, canonical `Value` comparison for
/// every other column kind (reached only when earlier keys tie).
fn cmp_rows_plain(
    rel: &Relation,
    idxs: &[usize],
    order_by: &[OrderItem],
    dict: &SymSnapshot,
    a: usize,
    b: usize,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    for (item, &ci) in order_by.iter().zip(idxs.iter()) {
        let ord = match &rel.cols[ci] {
            RelCol::Timestamp(v) => cmp_topk_opt(
                v.get(a).copied().filter(|&x| x != i64::MIN),
                v.get(b).copied().filter(|&x| x != i64::MIN),
                item,
            ),
            RelCol::Long(v) => cmp_topk_opt(
                v.get(a).copied().filter(|&x| x != LONG_NULL),
                v.get(b).copied().filter(|&x| x != LONG_NULL),
                item,
            ),
            other => compare_key(
                &relcol_get_value(other, a, dict),
                &relcol_get_value(other, b, dict),
                item,
                dict,
            ),
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

/// Bounded-heap selection of the `k` smallest row indexes under
/// `cmp` (full ordering: key cascade, then physical index, which
/// is the downstream stable sort's tie-break). The heap root is
/// the worst kept row; most rows are rejected by one comparison
/// against it.
fn topk_indices<F: Fn(usize, usize) -> std::cmp::Ordering>(
    n: usize,
    k: usize,
    cmp: F,
    cancel: Option<&CancelToken>,
) -> Result<Vec<u32>> {
    use std::cmp::Ordering;
    let full = |a: usize, b: usize| cmp(a, b).then_with(|| a.cmp(&b));
    let mut heap: Vec<u32> = Vec::with_capacity(k);
    for i in 0..n {
        if i & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        let i32v = i as u32;
        if heap.len() < k {
            heap.push(i32v);
            let mut c = heap.len() - 1;
            while c > 0 {
                let p = (c - 1) / 2;
                if full(heap[c] as usize, heap[p] as usize) == Ordering::Greater {
                    heap.swap(c, p);
                    c = p;
                } else {
                    break;
                }
            }
        } else if k > 0 && full(i, heap[0] as usize) == Ordering::Less {
            heap[0] = i32v;
            let mut c = 0usize;
            loop {
                let l = 2 * c + 1;
                let r = l + 1;
                let mut worst = c;
                if l < heap.len()
                    && full(heap[l] as usize, heap[worst] as usize) == Ordering::Greater
                {
                    worst = l;
                }
                if r < heap.len()
                    && full(heap[r] as usize, heap[worst] as usize) == Ordering::Greater
                {
                    worst = r;
                }
                if worst == c {
                    break;
                }
                heap.swap(c, worst);
                c = worst;
            }
        }
    }
    heap.sort_by(|&a, &b| full(a as usize, b as usize));
    Ok(heap)
}

/// Trim a left relation to its top-`k` rows under the hint (see
/// [`LeftTopK`]). No-op when the relation already fits.
fn trim_left_topk(
    rel: Relation,
    hint: &LeftTopK,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Relation> {
    if hint.k == 0 || rel.len <= hint.k {
        return Ok(rel);
    }
    let chosen: Vec<u32> = if hint.order_by.is_empty() {
        (0..hint.k as u32).collect()
    } else {
        let plain: Option<Vec<usize>> = hint
            .order_by
            .iter()
            .map(|item| match &item.expr {
                Expr::Column { idx, .. } if *idx < rel.cols.len() => Some(*idx),
                _ => None,
            })
            .collect();
        match plain {
            Some(idxs) => topk_indices(
                rel.len,
                hint.k,
                |a, b| cmp_rows_plain(&rel, &idxs, &hint.order_by, dict, a, b),
                cancel,
            )?,
            None => {
                let mut key_vals: Vec<Vec<Value>> = Vec::with_capacity(hint.order_by.len());
                for item in &hint.order_by {
                    key_vals.push(eval_over_relation(&rel, &item.expr, dict, now_ns, cancel)?);
                }
                topk_indices(
                    rel.len,
                    hint.k,
                    |a, b| {
                        for (idx, item) in hint.order_by.iter().enumerate() {
                            let ord = compare_key(&key_vals[idx][a], &key_vals[idx][b], item, dict);
                            if ord != std::cmp::Ordering::Equal {
                                return ord;
                            }
                        }
                        std::cmp::Ordering::Equal
                    },
                    cancel,
                )?
            }
        }
    };
    let assignments: Vec<Option<usize>> = chosen.iter().map(|&i| Some(i as usize)).collect();
    let cols: Vec<RelCol> = rel.cols.iter().map(|c| c.gather(&assignments)).collect();
    Ok(Relation {
        cols,
        len: chosen.len(),
    })
}

/// Hashable ASOF key value (numeric longs/floats unified when exact).
pub(super) fn asof_key_val(v: &Value) -> KeyVal {
    match v {
        Value::Long(x) if x.unsigned_abs() < (1u64 << 53) => KeyVal::of(&Value::Float(*x as f64)),
        _ => KeyVal::of(v),
    }
}

/// Decomposed ASOF/LT match condition.
pub(super) struct AsofDecomp {
    /// Equality key pairs over (left expr, right expr).
    pub(super) keys: Vec<(Expr, Expr)>,
    /// Left time expression.
    pub(super) left_time: Expr,
    /// Right time expression.
    pub(super) right_time: Expr,
    /// The time comparison was strict (`right < left` preceding, or
    /// `right > left` following).
    pub(super) strict_op: bool,
    /// Following lookup (`right_ts >= left_ts`, earliest row at or
    /// after) instead of the default preceding (`right_ts <=
    /// left_ts`, latest row at or before).
    pub(super) following: bool,
    /// Remaining conjuncts (must hold for a candidate right row).
    pub(super) residuals: Vec<Expr>,
}

pub(super) fn decompose_asof(
    on: Option<&Expr>,
    lwidth: usize,
    left_out: &[CombinedColumn],
    right_out: &[CombinedColumn],
    allow_following: bool,
) -> Result<AsofDecomp> {
    let mut keys: Vec<(Expr, Expr)> = Vec::new();
    let mut time: Option<(Expr, Expr, bool, bool)> = None;
    let mut residuals: Vec<Expr> = Vec::new();
    let side_of = |e: &Expr| -> (bool, bool) {
        // (references only left columns, references only right columns)
        let cols = expr_column_set(e);
        let any_left = cols.iter().any(|&c| c < lwidth);
        let any_right = cols.iter().any(|&c| c >= lwidth);
        (!any_right, !any_left)
    };
    if let Some(on_expr) = on {
        let mut conjuncts: Vec<&Expr> = Vec::new();
        collect_conjuncts(on_expr, &mut conjuncts);
        for conj in conjuncts {
            if matches!(conj, Expr::Literal(Value::Bool(true))) {
                continue;
            }
            match conj {
                Expr::Binary {
                    op, left, right, ..
                } => {
                    let (l_only_a, r_only_a) = side_of(left);
                    let (l_only_b, r_only_b) = side_of(right);
                    let has_a = !expr_column_set(left).is_empty();
                    let has_b = !expr_column_set(right).is_empty();
                    match op {
                        BinaryOp::Eq => {
                            if has_a && has_b && l_only_a && r_only_b {
                                keys.push(((**left).clone(), (**right).clone()));
                            } else if has_a && has_b && r_only_a && l_only_b {
                                keys.push(((**right).clone(), (**left).clone()));
                            } else {
                                residuals.push(conj.clone());
                            }
                        }
                        BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => {
                            // `(strict, left_is_a, following)`: every
                            // side-separated comparison is either a
                            // preceding lookup (`right_ts <= left_ts`,
                            // latest at/before) or a following one
                            // (`right_ts >= left_ts`, earliest at/after).
                            let candidate = if has_a && has_b && l_only_a && r_only_b {
                                // left <op> right.
                                match op {
                                    BinaryOp::Gt => Some((true, true, false)),
                                    BinaryOp::GtEq => Some((false, true, false)),
                                    BinaryOp::Lt => Some((true, true, true)),
                                    BinaryOp::LtEq => Some((false, true, true)),
                                    _ => None,
                                }
                            } else if has_a && has_b && r_only_a && l_only_b {
                                // right <op> left.
                                match op {
                                    BinaryOp::Lt => Some((true, false, false)),
                                    BinaryOp::LtEq => Some((false, false, false)),
                                    BinaryOp::Gt => Some((true, false, true)),
                                    BinaryOp::GtEq => Some((false, false, true)),
                                    _ => None,
                                }
                            } else {
                                None
                            };
                            // Following comparisons are only
                            // decomposed for synthesized (decorrelated)
                            // ASOF joins; hand-written ones keep the
                            // pre-existing refusal.
                            if let Some((_, _, true)) = candidate {
                                if !allow_following {
                                    return Err(Error::Unsupported(
                                        "ASOF JOIN time comparison must be \
                                         preceding (right timestamp <= left \
                                         timestamp); a following comparison \
                                         is only supported for decorrelated \
                                         subqueries"
                                            .to_string(),
                                    ));
                                }
                            }
                            match candidate {
                                Some((strict, left_is_a, following)) => {
                                    if time.is_some() {
                                        return Err(Error::Unsupported(
                                            "ASOF JOIN with multiple time comparisons is not supported"
                                                .to_string(),
                                        ));
                                    }
                                    let (le, re) = if left_is_a {
                                        ((**left).clone(), (**right).clone())
                                    } else {
                                        ((**right).clone(), (**left).clone())
                                    };
                                    time = Some((le, re, strict, following));
                                }
                                None => {
                                    residuals.push(conj.clone());
                                }
                            }
                        }
                        _ => residuals.push(conj.clone()),
                    }
                }
                other => residuals.push(other.clone()),
            }
        }
    }
    let designated = |cols: &[CombinedColumn], off: usize, side: &str| -> Result<Expr> {
        cols.iter()
            .position(|c| matches!(c.ty, SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date))
            .map(|idx| Expr::Column {
                idx: idx + off,
                name: cols[idx].name.clone(),
                ty: cols[idx].ty,
            })
            .ok_or_else(|| {
                Error::Unsupported(format!(
                    "ASOF JOIN requires a time comparison or a designated timestamp column on the {side} side"
                ))
            })
    };
    let (left_time, right_time, strict_op, following) = match time {
        Some((l, r, s, f)) => (l, r, s, f),
        None => (
            designated(left_out, 0, "left")?,
            designated(right_out, lwidth, "right")?,
            false,
            false,
        ),
    };
    for (e, side) in [(&left_time, "left"), (&right_time, "right")] {
        match e.ty() {
            SqlType::Timestamp
            | SqlType::TimestampTz
            | SqlType::Date
            | SqlType::Long
            | SqlType::Null => {}
            other => {
                return Err(Error::TypeError(format!(
                    "ASOF JOIN {side} time expression must be a timestamp, got {other}"
                )));
            }
        }
    }
    Ok(AsofDecomp {
        keys,
        left_time,
        right_time,
        strict_op,
        following,
        residuals,
    })
}

/// Scan-trim eligibility for the ASOF left side (see the call site
/// in `execute_asof_join`). Outlined (`#[inline(never)]`, round 3)
/// so the added decision code cannot perturb `execute_asof_join`'s
/// materialised-fallback codegen vs main — measured +4.151% on
/// `unsealed_post` (identical work counters) with it inline.
#[inline(never)]
fn asof_left_scan_trim(
    engine: &crate::Engine,
    left: &SourcePlan,
    left_topk: &Option<LeftTopK>,
    post_preds_empty: bool,
) -> Option<(bool, usize)> {
    match (left_topk, left) {
        (Some(hint), SourcePlan::Table { name, sample, .. })
            if sample.is_none() && engine.use_attributes() && post_preds_empty =>
        {
            match (hint.order_by.first(), engine.lookup_table(name)) {
                (Some(item), Ok(handle)) => match (&item.expr, handle.designated_ts_index()) {
                    (Expr::Column { idx, .. }, Some(ti)) if *idx == ti => Some((item.desc, hint.k)),
                    _ => None,
                },
                _ => None,
            }
        }
        _ => None,
    }
}

pub(super) fn execute_asof_join(
    engine: &crate::Engine,
    left: &SourcePlan,
    right: &SourcePlan,
    on: Option<&Expr>,
    tolerance_ns: Option<i64>,
    strict: bool,
    allow_following: bool,
    needed: &std::collections::HashSet<usize>,
    preds: &[Expr],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    left_topk: Option<LeftTopK>,
    stats: &mut ExecStats,
) -> Result<Relation> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let left_out = source_output_columns(engine, left)?;
    let right_out = source_output_columns(engine, right)?;
    let lwidth = left_out.len();
    let rwidth = right_out.len();
    let decomp = decompose_asof(on, lwidth, &left_out, &right_out, allow_following)?;
    let effective_strict = strict || decomp.strict_op;

    // Needed positions per side (+ key/time/residual columns).
    let mut left_needed: std::collections::HashSet<usize> =
        needed.iter().copied().filter(|&p| p < lwidth).collect();
    let mut right_needed: std::collections::HashSet<usize> = needed
        .iter()
        .copied()
        .filter(|&p| p >= lwidth)
        .map(|p| p - lwidth)
        .collect();
    for (le, re) in &decomp.keys {
        left_needed.extend(expr_column_set(le).into_iter().filter(|&c| c < lwidth));
        right_needed.extend(
            expr_column_set(re)
                .into_iter()
                .filter(|&c| c >= lwidth)
                .map(|c| c - lwidth),
        );
    }
    left_needed.extend(
        expr_column_set(&decomp.left_time)
            .into_iter()
            .filter(|&c| c < lwidth),
    );
    right_needed.extend(
        expr_column_set(&decomp.right_time)
            .into_iter()
            .filter(|&c| c >= lwidth)
            .map(|c| c - lwidth),
    );
    for r in &decomp.residuals {
        for c in expr_column_set(r) {
            if c < lwidth {
                left_needed.insert(c);
            } else {
                right_needed.insert(c - lwidth);
            }
        }
    }

    if let Some(hint) = &left_topk {
        for item in &hint.order_by {
            left_needed.extend(
                expr_column_set(&item.expr)
                    .into_iter()
                    .filter(|&c| c < lwidth),
            );
        }
    }

    let right_keep: Vec<usize> = (0..rwidth).collect();
    let (left_preds, _right_preds, post_preds) =
        split_join_where(preds, lwidth, JoinType::Asof, &right_keep, lwidth + rwidth);

    // #436 residual: when the top-k hint's first ORDER BY key is the
    // left table's designated ts column, trim each partition/slice
    // selection to its top-`k` by ts inside the scan itself, instead
    // of materialising the whole table and heaping over it. The
    // trimmed union is a superset of the global top-`k` (per-slice
    // top-`k` with boundary-tie extension), and `trim_left_topk`
    // below still selects the exact rows from it. Any other shape
    // keeps the materialise-then-trim path. The decision lives in
    // `asof_left_scan_trim` (outlined, round 3) so this function's
    // fallback codegen stays identical to main's.
    let scan_trim = asof_left_scan_trim(engine, left, &left_topk, post_preds.is_empty());
    let left_rel = match (left, scan_trim) {
        (
            SourcePlan::Table {
                name, sample: None, ..
            },
            Some(trim),
        ) => materialize_table(
            engine,
            name,
            &left_needed,
            &left_preds,
            dict,
            now_ns,
            stats,
            Some(trim),
        )?,
        _ => execute_source(engine, left, &left_needed, &left_preds, dict, now_ns, stats)?,
    };
    // #436: with no post-join predicates every WHERE conjunct was
    // already applied in the left scan, and ASOF emits one row per
    // left row, so only the top-k left rows can survive the
    // downstream ORDER BY + LIMIT. Post-join predicates can drop
    // trimmed rows, so the hint never applies when any exist.
    let left_rel = match (&left_topk, post_preds.is_empty()) {
        (Some(hint), true) => {
            trim_left_topk(left_rel, hint, dict_ref, now_ns, stats.cancel_token())?
        }
        _ => left_rel,
    };

    // Direct on-disk/in-memory path: binary search the right side's
    // grouped index (or whole sorted partition) without materialising
    // the right table. (Following lookups always take the
    // materialised path below.)
    if decomp.residuals.is_empty() && !decomp.following {
        if let SourcePlan::Table { name, sample, .. } = right {
            // A sampled right side declines the direct path so the
            // materialised path applies the TABLESAMPLE filter.
            if sample.is_none() {
                if let Some(result) = try_asof_direct(
                    engine,
                    name,
                    &decomp,
                    effective_strict,
                    tolerance_ns,
                    &left_rel,
                    &right_out,
                    lwidth,
                    &right_needed,
                    dict_ref,
                    now_ns,
                    stats,
                ) {
                    let rel = result?;
                    return filter_relation(
                        &rel,
                        &post_preds,
                        dict_ref,
                        now_ns,
                        stats.cancel_token(),
                    );
                }
            }
        }
    }

    // Materialised path: group the right side by key, sort each group
    // by (time, storage order), binary-search per left row (parallel
    // over left rows).
    let right_rel = execute_source(engine, right, &right_needed, &[], dict, now_ns, stats)?;
    stats.materialised_join_rows += left_rel.len as u64;

    let mut left_key_vals: Vec<Vec<Value>> = Vec::with_capacity(decomp.keys.len());
    for (le, _) in &decomp.keys {
        left_key_vals.push(eval_over_relation(
            &left_rel,
            le,
            dict_ref,
            now_ns,
            stats.cancel_token(),
        )?);
    }
    // Right-side expressions carry combined indexes (>= lwidth);
    // remap them to right-local positions for `right_rel`.
    let right_map: Vec<Option<usize>> = (0..lwidth + rwidth)
        .map(|i| if i >= lwidth { Some(i - lwidth) } else { None })
        .collect();
    let right_local = |e: &Expr| -> Expr { remap_expr_columns(e, &right_map) };
    let mut right_key_vals: Vec<Vec<Value>> = Vec::with_capacity(decomp.keys.len());
    for (_, re) in &decomp.keys {
        let local = right_local(re);
        right_key_vals.push(eval_over_relation(
            &right_rel,
            &local,
            dict_ref,
            now_ns,
            stats.cancel_token(),
        )?);
    }
    let left_times: Vec<Option<i64>> = eval_over_relation(
        &left_rel,
        &decomp.left_time,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    )?
    .iter()
    .map(value_to_ts)
    .collect();
    let right_time_local = right_local(&decomp.right_time);
    let right_times: Vec<Option<i64>> = eval_over_relation(
        &right_rel,
        &right_time_local,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    )?
    .iter()
    .map(value_to_ts)
    .collect();

    let mut left_keys: Vec<Vec<KeyVal>> = Vec::with_capacity(left_rel.len);
    if left_key_vals.is_empty() {
        for _ in 0..left_rel.len {
            left_keys.push(Vec::new());
        }
    } else {
        // Transpose the key columns row-wise (all columns have
        // `left_rel.len` entries by construction).
        let mut col_iters: Vec<std::slice::Iter<'_, Value>> =
            left_key_vals.iter().map(|c| c.iter()).collect();
        for (i, _) in left_key_vals[0].iter().enumerate() {
            if i & (CHUNK_ROWS - 1) == 0 {
                stats.check_cancel()?;
            }
            left_keys.push(
                col_iters
                    .iter_mut()
                    .map(|it| asof_key_val(it.next().expect("key column length mismatch")))
                    .collect(),
            );
        }
    }

    let mut groups: HashMap<Vec<KeyVal>, (Vec<usize>, Vec<i64>)> = HashMap::new();
    for j in 0..right_rel.len {
        if j & (CHUNK_ROWS - 1) == 0 {
            stats.check_cancel()?;
        }
        if right_times[j].is_none() {
            continue;
        }
        let mut key: Vec<KeyVal> = Vec::with_capacity(decomp.keys.len());
        let mut has_null = false;
        for (k, _) in decomp.keys.iter().enumerate() {
            let kv = asof_key_val(&right_key_vals[k][j]);
            if kv == KeyVal::Null {
                has_null = true;
            }
            key.push(kv);
        }
        if has_null {
            continue;
        }
        groups.entry(key).or_default().0.push(j);
    }
    for (rows, times) in groups.values_mut() {
        stats.check_cancel()?;
        if stats.cancel_token().is_some() {
            merge_sort_cancellable(
                rows,
                |&a, &b| {
                    right_times[a]
                        .unwrap_or(i64::MIN)
                        .cmp(&right_times[b].unwrap_or(i64::MIN))
                },
                stats.cancel_token(),
            )?;
        } else {
            rows.sort_by_key(|&j| right_times[j].unwrap_or(i64::MIN));
        }
        *times = rows
            .iter()
            .map(|&j| right_times[j].unwrap_or(i64::MIN))
            .collect();
    }

    let residuals = &decomp.residuals;
    let check_residuals = |li: usize, rj: usize| -> Result<bool> {
        if residuals.is_empty() {
            return Ok(true);
        }
        let mut cols: Vec<RelCol> = left_rel
            .cols
            .iter()
            .map(|c| c.gather(std::slice::from_ref(&Some(li))))
            .collect();
        cols.extend(
            right_rel
                .cols
                .iter()
                .map(|c| c.gather(std::slice::from_ref(&Some(rj)))),
        );
        let combined = Relation { cols, len: 1 };
        let chunk = relation_chunk(&combined, 0..1, dict_ref, now_ns);
        for r in residuals {
            if eval_tri(r, &chunk)?.first().copied().unwrap_or(0) != 1 {
                return Ok(false);
            }
        }
        Ok(true)
    };

    let cancel_token = stats.cancel_token.clone();
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let results: Vec<(Option<usize>, u64)> = (0..left_rel.len)
        .into_par_iter()
        .map(|i| -> Result<(Option<usize>, u64)> {
            let _ctx_guard = stmt_ctx.enter();
            check_token(cancel_token.as_deref())?;
            let mut examined: u64 = 0;
            let Some(lt) = left_times.get(i).copied().flatten() else {
                return Ok((None, 0));
            };
            if left_keys[i].contains(&KeyVal::Null) {
                return Ok((None, 0));
            }
            let Some((rows, times)) = groups.get(&left_keys[i]) else {
                return Ok((None, 0));
            };
            if !times.is_empty() {
                examined += u64::from((times.len() as u64).ilog2()) + 1;
            }
            if decomp.following {
                // Earliest right row at/after the left time (strict:
                // strictly after), walking forward past residuals.
                let lb = if effective_strict {
                    times.partition_point(|&t| t <= lt)
                } else {
                    times.partition_point(|&t| t < lt)
                };
                let mut cand = lb;
                while cand < times.len() {
                    examined += 1;
                    let t = times[cand];
                    if let Some(tol) = tolerance_ns {
                        if t - lt > tol {
                            return Ok((None, examined));
                        }
                    }
                    let rj = rows[cand];
                    if check_residuals(i, rj)? {
                        return Ok((Some(rj), examined));
                    }
                    cand += 1;
                }
                return Ok((None, examined));
            }
            let ub = if effective_strict {
                times.partition_point(|&t| t < lt)
            } else {
                times.partition_point(|&t| t <= lt)
            };
            let mut cand = ub;
            while cand > 0 {
                cand -= 1;
                examined += 1;
                let t = times[cand];
                if let Some(tol) = tolerance_ns {
                    if lt - t > tol {
                        return Ok((None, examined));
                    }
                }
                let rj = rows[cand];
                if check_residuals(i, rj)? {
                    return Ok((Some(rj), examined));
                }
            }
            Ok((None, examined))
        })
        .collect::<Result<Vec<(Option<usize>, u64)>>>()?;
    let mut assignments: Vec<Option<usize>> = Vec::with_capacity(results.len());
    for (a, ex) in results {
        stats.asof_right_rows_examined += ex;
        assignments.push(a);
    }

    let mut cols: Vec<RelCol> = left_rel.cols;
    cols.extend(right_rel.cols.iter().map(|c| c.gather(&assignments)));
    let out = Relation {
        len: left_rel.len,
        cols,
    };
    filter_relation(&out, &post_preds, dict_ref, now_ns, stats.cancel_token())
}

/// Direct ASOF path over a base-table right side: per left row, binary
/// search newest→oldest partitions (grouped-index positions for a
/// single symbol key, whole-partition range otherwise). Returns `None`
/// when the shape is not covered (caller falls back to materialising).
fn try_asof_direct(
    engine: &crate::Engine,
    right_name: &str,
    decomp: &AsofDecomp,
    effective_strict: bool,
    tolerance_ns: Option<i64>,
    left_rel: &Relation,
    right_out: &[CombinedColumn],
    lwidth: usize,
    right_needed: &std::collections::HashSet<usize>,
    dict: &SymSnapshot,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Option<Result<Relation>> {
    // Shape checks.
    let plain_col = |e: &Expr| match e {
        Expr::Column { idx, .. } => Some(*idx),
        _ => None,
    };
    let right_time_idx = plain_col(&decomp.right_time)? - lwidth;
    if right_out.get(right_time_idx).map(|c| c.ty) != Some(SqlType::Timestamp) {
        return None;
    }
    let key_right_idx: Option<usize> = match decomp.keys.len() {
        0 => None,
        1 => {
            let idx = plain_col(&decomp.keys[0].1)? - lwidth;
            if right_out.get(idx).map(|c| c.ty) != Some(SqlType::Symbol) {
                return None;
            }
            Some(idx)
        }
        _ => return None,
    };
    if let Some((le, _)) = decomp.keys.first() {
        plain_col(le)?;
    }
    plain_col(&decomp.left_time)?;
    let handle = match engine.lookup_table(right_name) {
        Ok(h) => h,
        Err(e) => return Some(Err(e)),
    };
    let schema = handle.schema().to_vec();
    let time_col_name = schema.get(right_time_idx)?.name.clone();
    if schema
        .get(right_time_idx)
        .is_some_and(|c| !c.is_timestamp_column())
    {
        return None;
    }
    let key_col_name: Option<String> = key_right_idx.map(|idx| schema[idx].name.clone());

    let in_memory = handle.is_in_memory();
    let mem_guard;
    let mut disk_partitions: Vec<Arc<crate::Partition>> = Vec::new();
    /// Right-side timestamp storage for one partition. Disk
    /// partitions borrow the mmap slice (the owning `Arc<Partition>`
    /// travels with it): the gallop/binary searches touch only the
    /// matched symbols' slices, so copying every partition's whole
    /// ts column (100M i64 at 1B scale, plus a page fault per page)
    /// was pure overhead. In-memory partitions keep their owned copy.
    enum TsData {
        Owned(Vec<i64>),
        Borrowed {
            _owner: Arc<crate::Partition>,
            // Address (not raw pointer) so `DirectPart` stays `Sync`
            // for the parallel match closures; the cast back happens
            // in `as_slice` under the same safety argument.
            addr: usize,
            len: usize,
        },
    }
    impl TsData {
        fn as_slice(&self) -> &[i64] {
            match self {
                TsData::Owned(v) => v.as_slice(),
                TsData::Borrowed { addr, len, .. } => {
                    // SAFETY: `_owner` keeps the `Partition` (and its
                    // mmap) alive for exactly as long as this
                    // `TsData`; `addr`/`len` were taken from
                    // `Partition::timestamp_column` on that owner and
                    // truncated to the snapshot row count, matching
                    // the old owned-copy semantics. The slice never
                    // outlives `&self`, and snapshot mmaps are
                    // read-only for the query's lifetime.
                    unsafe { std::slice::from_raw_parts(*addr as *const i64, *len) }
                }
            }
        }
    }
    /// Unsealed tail rows after a parted body (`body_rows..rows`), or
    /// a whole never-sealed partition treated as one tail. The tail
    /// candidate merges with the body-slice candidate by (ts,
    /// storage position) — the same winner the materialised path's
    /// (time, storage-order) sort would pick.
    ///
    /// Round 2 (review NO-GO): the tail used to be scanned linearly
    /// once per left row — O(left x tail), and the scan ran even for
    /// partitions newer than the left row. With a post-join
    /// predicate declining the left trim, 62k left rows x 2,000-row
    /// tails/day measured +392.8% vs main. When the estimated
    /// linear work exceeds building a per-symbol index (positions
    /// sorted by (sym, ts, position)), lookup is a binary search;
    /// small left/tail products keep the linear scan. The builder's
    /// cost comparison bounds the linear case by ~the cost of
    /// sorting the tail once, which the materialised fallback pays
    /// over the whole right side anyway.
    struct TailScan {
        range: std::ops::Range<usize>,
        kind: TailKind,
    }
    enum TailKind {
        Linear(Vec<u32>),
        Indexed {
            sorted: Vec<usize>,
            segments: Vec<(u32, std::ops::Range<usize>)>,
        },
    }
    fn build_tail_scan(
        range: std::ops::Range<usize>,
        syms: &[u32],
        ts: &[i64],
        left_len: usize,
    ) -> TailScan {
        let tail_len = range.len() as u64;
        let log = if tail_len > 1 {
            tail_len.ilog2() as u64 + 1
        } else {
            1
        };
        let linear_cost = (left_len as u64).saturating_mul(tail_len);
        let index_cost = tail_len
            .saturating_mul(log)
            .saturating_mul(3)
            .saturating_add((left_len as u64).saturating_mul(log));
        if tail_len >= 32 && index_cost < linear_cost {
            let mut sorted: Vec<usize> = range.clone().collect();
            let sym_at = |pos: usize| syms[pos - range.start];
            let ts_at = |pos: usize| ts.get(pos).copied().unwrap_or(i64::MIN);
            sorted.sort_by_key(|&a| (sym_at(a), ts_at(a), a));
            let mut segments: Vec<(u32, std::ops::Range<usize>)> = Vec::new();
            for (i, &pos) in sorted.iter().enumerate() {
                let s = sym_at(pos);
                match segments.last_mut() {
                    Some((ls, lr)) if *ls == s => lr.end = i + 1,
                    _ => segments.push((s, i..i + 1)),
                }
            }
            TailScan {
                range,
                kind: TailKind::Indexed { sorted, segments },
            }
        } else {
            TailScan {
                range,
                kind: TailKind::Linear(syms.to_vec()),
            }
        }
    }
    fn tail_candidate(
        tail: &TailScan,
        ts: &[i64],
        sym: u32,
        lt: i64,
        strict: bool,
    ) -> (Option<(i64, usize)>, u64) {
        match &tail.kind {
            TailKind::Linear(syms) => {
                let mut best: Option<(i64, usize)> = None;
                for pos in tail.range.clone() {
                    if syms[pos - tail.range.start] != sym {
                        continue;
                    }
                    let t = ts.get(pos).copied().unwrap_or(i64::MIN);
                    if t == i64::MIN {
                        continue;
                    }
                    let in_bound = if strict { t < lt } else { t <= lt };
                    if in_bound && best.is_none_or(|(bt, bp)| (t, pos) > (bt, bp)) {
                        best = Some((t, pos));
                    }
                }
                (best, tail.range.len() as u64)
            }
            TailKind::Indexed { sorted, segments } => {
                let seg_idx = segments.partition_point(|(s, _)| *s < sym);
                let Some((_, seg)) = segments.get(seg_idx).filter(|(s, _)| *s == sym) else {
                    return (None, 1);
                };
                let slice = &sorted[seg.clone()];
                let ub = slice.partition_point(|&pos| {
                    let t = ts.get(pos).copied().unwrap_or(i64::MIN);
                    if strict {
                        t < lt
                    } else {
                        t <= lt
                    }
                });
                let examined = u64::from((slice.len() as u64).ilog2()) + 2;
                if ub == 0 {
                    return (None, examined);
                }
                let pos = slice[ub - 1];
                let t = ts.get(pos).copied().unwrap_or(i64::MIN);
                if t == i64::MIN {
                    (None, examined)
                } else {
                    (Some((t, pos)), examined)
                }
            }
        }
    }
    struct DirectPart {
        ts: TsData,
        gi: Option<Arc<crate::attributes::GroupIndex>>,
        pi: Option<Arc<crate::attributes::PartedIndex>>,
        whole_sorted: bool,
        rows: usize,
        tail: Option<TailScan>,
    }
    let mut parts: Vec<DirectPart> = Vec::new();
    let dates: Vec<Date> = match handle.list_dates() {
        Ok(d) => d,
        Err(e) => return Some(Err(e)),
    };
    if in_memory {
        // Sorted attribute only tracks the designated timestamp.
        if handle.designated_ts_index() != Some(right_time_idx) {
            return None;
        }
        mem_guard = handle.mem_guard();
        let guard = mem_guard.as_ref()?;
        // Eligibility pre-pass (round 3, mirror of the disk one
        // below): decline before cloning any partition's ts column
        // when a later partition would decline the whole direct
        // path anyway (auto-sealed early partitions, unsealed tail
        // of the date range). Checks mirror the loop below exactly;
        // the loop still re-verifies everything it relies on.
        for date in &dates {
            let Some(columns) = guard.get(date) else {
                continue;
            };
            let rows = match columns.get(right_time_idx) {
                Some(super::super::catalog::MemColumn::Timestamp(v)) => v.len(),
                _ => return None,
            };
            if handle.mem_sorted_flag(*date) {
                continue;
            }
            let accepted = key_right_idx.is_some()
                && match (handle.cluster_col_idx(), handle.parted_index_for(*date)) {
                    (Some(cidx), Ok(Some(pi))) => {
                        Some(cidx) == key_right_idx && pi.body_rows() <= rows
                    }
                    (_, Err(e)) => return Some(Err(e)),
                    _ => false,
                };
            if !accepted {
                return None;
            }
        }
        for date in &dates {
            let Some(columns) = guard.get(date) else {
                continue;
            };
            let ts: Vec<i64> = match columns.get(right_time_idx) {
                Some(super::super::catalog::MemColumn::Timestamp(v)) => v.clone(),
                _ => return None,
            };
            let rows = ts.len();
            let sorted_whole = handle.mem_sorted_flag(*date);
            // Parted route: sealed by the key column; a tail after
            // the body is searched via `TailScan`.
            let pi: Option<Arc<crate::attributes::PartedIndex>> =
                if !sorted_whole && key_right_idx.is_some() {
                    match (handle.cluster_col_idx(), handle.parted_index_for(*date)) {
                        (Some(cidx), Ok(Some(pi)))
                            if Some(cidx) == key_right_idx && pi.body_rows() <= rows =>
                        {
                            Some(pi)
                        }
                        (_, Err(e)) => return Some(Err(e)),
                        _ => None,
                    }
                } else {
                    None
                };
            let tail: Option<TailScan> = match (&pi, key_right_idx) {
                (Some(pi), Some(kidx)) if pi.body_rows() < rows => match columns.get(kidx) {
                    Some(super::super::catalog::MemColumn::Symbol(symbols))
                        if symbols.len() >= rows =>
                    {
                        Some(build_tail_scan(
                            pi.body_rows()..rows,
                            &symbols[pi.body_rows()..rows],
                            &ts,
                            left_rel.len,
                        ))
                    }
                    _ => None,
                },
                _ => None,
            };
            if !sorted_whole && pi.is_none() {
                return None;
            }
            let gi = if pi.is_some() {
                None
            } else {
                match (key_right_idx, key_col_name.as_ref()) {
                    (Some(kidx), _) => match columns.get(kidx) {
                        Some(super::super::catalog::MemColumn::Symbol(symbols)) => {
                            handle.mem_group_index(*date, kidx, symbols)
                        }
                        _ => return None,
                    },
                    _ => None,
                }
            };
            parts.push(DirectPart {
                ts: TsData::Owned(ts),
                gi,
                pi,
                whole_sorted: sorted_whole,
                rows,
                tail,
            });
        }
    } else {
        mem_guard = None;
        let snaps = handle.disk_snapshots_grouped(&dates);
        // Eligibility pre-pass (round 3): run the loop's per-partition
        // decline checks (tombstones, sorted flag, parted body,
        // never-sealed cluster/cap eligibility) over ALL snapshots
        // first, using only metadata the snapshots already carry —
        // no ts/symbol column reads, no tail builds. Without it, a
        // shape whose LAST partition declines (e.g. auto-sealed
        // early partitions + an unsealed final partition over the
        // left x rows cap, `unsealed_post`) paid full per-partition
        // setup for every earlier partition before falling back
        // (+3.5% vs main at identical work counters; segment pricing
        // put the whole entry-to-decline span at ~2.2 ms of the
        // 62 ms query). The loop below re-verifies every check it
        // relies on, so acceptance semantics are unchanged.
        let mut checked_snaps = Vec::with_capacity(snaps.len());
        for snap in snaps {
            let snap = match snap {
                Ok(s) => s,
                Err(e) => return Some(Err(e)),
            };
            if snap
                .deleted
                .as_ref()
                .is_some_and(|d| d.any_deleted_in(0..snap.row_count))
            {
                return None;
            }
            let part = snap.partition.as_ref();
            let sorted_whole = matches!(part.sorted_attr(&time_col_name), Ok(true));
            let rows = match part.row_count() {
                Ok(n) => n,
                Err(e) => return Some(Err(e)),
            };
            if rows > 0 && !sorted_whole {
                let pi_ok = match key_col_name.as_ref() {
                    Some(col) => match part.parted_index(col) {
                        Ok(Some(pi)) => pi.body_rows() <= rows,
                        Ok(_) => false,
                        Err(e) => return Some(Err(e)),
                    },
                    None => false,
                };
                if !pi_ok
                    && !(key_right_idx.is_some()
                        && handle.cluster_col_idx() == key_right_idx
                        && (left_rel.len as u64).saturating_mul(rows as u64) <= 5_000_000)
                {
                    return None;
                }
            }
            checked_snaps.push(Ok(snap));
        }
        for (date, snap) in dates.iter().zip(checked_snaps) {
            let snap = match snap {
                Ok(s) => s,
                Err(e) => return Some(Err(e)),
            };
            let _ = date;
            // Direct position searches ignore the bitmap (§10.2):
            // decline to the materialized ASOF path when this
            // partition carries tombstones.
            if snap
                .deleted
                .as_ref()
                .is_some_and(|d| d.any_deleted_in(0..snap.row_count))
            {
                return None;
            }
            let part = snap.partition.as_ref();
            let sorted_whole = matches!(part.sorted_attr(&time_col_name), Ok(true));
            let rows = match part.row_count() {
                Ok(n) => n,
                Err(e) => return Some(Err(e)),
            };
            // Empty partitions (epoch) carry no candidates; skip
            // them before any per-partition reads. (Round 2: they
            // previously entered as empty tails, which kept the
            // loop alive into the first real partition on shapes
            // that then declined to materialising.)
            if rows == 0 {
                continue;
            }
            // Parted route: sealed `.parted` body for the key column
            // (slices ts-ascending); rows after the body form the
            // tail (see `TailScan`).
            let pi: Option<Arc<crate::attributes::PartedIndex>> = if !sorted_whole {
                match key_col_name.as_ref() {
                    Some(col) => match part.parted_index(col) {
                        Ok(Some(pi)) if pi.body_rows() <= rows => Some(pi),
                        Ok(_) => None,
                        Err(e) => return Some(Err(e)),
                    },
                    None => None,
                }
            } else {
                None
            };
            // Early decline (round 2): a partition with neither a
            // parted body nor never-sealed eligibility declines the
            // whole direct path HERE, before the ts read and any
            // tail symbol reads — the same point (and roughly the
            // same cost) as main's `pi.is_none()` decline. On
            // unsealed+postwhere shapes this avoids the first real
            // partition's setup+index lookups on every query that
            // then falls back to materialising (+3.9% was measured
            // without it vs main).
            if !sorted_whole
                && pi.is_none()
                && !(key_right_idx.is_some()
                    && handle.cluster_col_idx() == key_right_idx
                    && (left_rel.len as u64).saturating_mul(rows as u64) <= 5_000_000)
            {
                return None;
            }
            let ts_full = match part.timestamp_column(&time_col_name) {
                Ok(v) => v,
                Err(e) => return Some(Err(e)),
            };
            let tail: Option<TailScan> = match (&pi, key_col_name.as_ref()) {
                (Some(pi), Some(col)) if pi.body_rows() < rows => match part.symbol_column(col) {
                    Ok(syms) if syms.len() >= rows => Some(build_tail_scan(
                        pi.body_rows()..rows,
                        &syms[pi.body_rows()..rows],
                        ts_full,
                        left_rel.len,
                    )),
                    Ok(_) => None,
                    Err(e) => return Some(Err(e)),
                },
                // Never-sealed partition of a table clustered by the
                // ASOF key: whole-partition linear scan as the tail,
                // under a left×rows work cap. Unclustered tables keep
                // declining (their materialising fallback is the
                // designed path, covered by fastpath_differential).
                (None, Some(col))
                    if !sorted_whole
                        && handle.cluster_col_idx() == key_right_idx
                        && (left_rel.len as u64).saturating_mul(rows as u64) <= 5_000_000 =>
                {
                    match part.symbol_column(col) {
                        Ok(syms) if syms.len() >= rows => Some(build_tail_scan(
                            0..rows,
                            &syms[..rows],
                            ts_full,
                            left_rel.len,
                        )),
                        Ok(_) => None,
                        Err(e) => return Some(Err(e)),
                    }
                }
                _ => None,
            };
            if !sorted_whole && pi.is_none() && tail.is_none() {
                return None;
            }
            let gi = if pi.is_some() || tail.is_some() {
                None
            } else {
                match key_col_name.as_ref() {
                    Some(col) => match part.group_index(col) {
                        Ok(g) => Some(g),
                        Err(e) => return Some(Err(e)),
                    },
                    None => None,
                }
            };
            disk_partitions.push(Arc::clone(&snap.partition));
            let n = rows.min(ts_full.len());
            parts.push(DirectPart {
                ts: TsData::Borrowed {
                    _owner: Arc::clone(&snap.partition),
                    addr: ts_full.as_ptr() as usize,
                    len: n,
                },
                gi,
                pi,
                whole_sorted: sorted_whole,
                rows,
                tail,
            });
        }
    }

    let prof = exec_profile_enabled();
    let t_setup = prof.then(std::time::Instant::now);
    // Left key/time values.
    let left_times: Vec<Option<i64>> = match eval_over_relation(
        left_rel,
        &decomp.left_time,
        dict,
        now_ns,
        stats.cancel_token(),
    ) {
        Ok(vs) => vs.iter().map(value_to_ts).collect(),
        Err(e) => return Some(Err(e)),
    };
    let left_syms: Vec<Option<u32>> = match (key_right_idx, decomp.keys.first()) {
        (Some(_), Some((le, _))) => {
            // Fast path: a plain left symbol column is already raw
            // dictionary ids — never resolve text per row.
            let plain_left = match le {
                Expr::Column { idx, .. } => left_rel.cols.get(*idx).and_then(|c| match c {
                    RelCol::Symbol(v) => Some(
                        v.iter()
                            .map(|&x| if x == SYMBOL_NULL { None } else { Some(x) })
                            .collect::<Vec<Option<u32>>>(),
                    ),
                    _ => None,
                }),
                _ => None,
            };
            match plain_left {
                Some(v) => v,
                None => {
                    match eval_over_relation(left_rel, le, dict, now_ns, stats.cancel_token()) {
                        Ok(vs) => vs
                            .iter()
                            .map(|v| match v {
                                Value::Text(t) => dict.resolve(t),
                                _ => None,
                            })
                            .collect(),
                        Err(e) => return Some(Err(e)),
                    }
                }
            }
        }
        _ => vec![None; left_rel.len],
    };

    // Chunked gallop matching (Phase 7c, mirror of the streaming-agg
    // B3 path): when left times are nondecreasing per symbol, a
    // per-symbol cursor advances through each right sequence once
    // per chunk instead of binary-searching every left row
    // (Q10mat: 1M left rows over ~1k-quote sequences). Eligibility
    // mirrors `try_execute_asof_streaming_agg`.
    let gallop_direct = key_right_idx.is_some()
        && dict.len() <= 65_536
        && !parts.is_empty()
        && parts
            .iter()
            .all(|p| p.rows == 0 || ((p.pi.is_some() || p.gi.is_some()) && p.tail.is_none()))
        && {
            // Per-symbol monotonicity plus a density gate: a gallop
            // cursor examines every right row it consumes, while
            // binary search examines ~log2(seq) per left row. With
            // few left rows per symbol (sparse left side) the cursor
            // touches far more right rows than it saves; require
            // >=16 keyed left rows per distinct symbol to amortise
            // (scale shapes — Q10mat/Q10agg — are at ~200/symbol).
            let mut last: Vec<Option<i64>> = vec![None; dict.len()];
            let mut ok = true;
            let mut keyed: usize = 0;
            let mut distinct: usize = 0;
            for (ci, (&lt, &sym)) in left_times.iter().zip(left_syms.iter()).enumerate() {
                if ci & (CHUNK_ROWS - 1) == 0 {
                    if let Err(e) = stats.check_cancel() {
                        return Some(Err(e));
                    }
                }
                let (Some(t), Some(s)) = (lt, sym) else {
                    continue;
                };
                keyed += 1;
                let Some(slot) = last.get_mut(s as usize) else {
                    ok = false;
                    break;
                };
                match slot {
                    Some(prev) if t < *prev => {
                        ok = false;
                        break;
                    }
                    Some(_) => *slot = Some(t),
                    slot @ None => {
                        distinct += 1;
                        *slot = Some(t);
                    }
                }
            }
            ok && distinct > 0 && keyed >= distinct.saturating_mul(16)
        };
    if prof {
        crate::log_line!(
            "[exec-profile] asof_setup ms={:.3} parts={} gallop={}",
            t_setup.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3),
            parts.len(),
            gallop_direct
        );
    }
    let t_match = prof.then(std::time::Instant::now);
    let cancel_token = stats.cancel_token.clone();
    let results: Vec<(Option<(usize, usize)>, u64)> = if gallop_direct {
        let ts_parts: Vec<&[i64]> = parts.iter().map(|p| p.ts.as_slice()).collect();
        let pis: Vec<Option<Arc<crate::attributes::PartedIndex>>> =
            parts.iter().map(|p| p.pi.clone()).collect();
        let gis: Vec<Option<Arc<crate::attributes::GroupIndex>>> =
            parts.iter().map(|p| p.gi.clone()).collect();
        let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
        let mut start = 0;
        while start < left_rel.len {
            let end = (start + CHUNK_ROWS).min(left_rel.len);
            ranges.push(start..end);
            start = end;
        }
        let cancel_token = stats.cancel_token.clone();
        let zone = super::super::tz::current_zone();
        let chunked: Vec<AsofMatchChunk> = match ranges
            .par_iter()
            .map(|range| -> Result<AsofMatchChunk> {
                let _zone_guard = super::super::tz::enter_zone_value(&zone);
                check_token(cancel_token.as_deref())?;
                let mut cursors: Vec<Option<AsofCursor>> = vec![None; dict.len()];
                let mut out: AsofMatchChunk = Vec::with_capacity(range.end - range.start);
                for i in range.clone() {
                    let (found, ex) = match (left_times[i], left_syms[i]) {
                        (Some(lt), Some(sid)) if (sid as usize) < cursors.len() => {
                            let slot = &mut cursors[sid as usize];
                            let (cand, cand_ts, ex) = match slot {
                                None => {
                                    let (cur, ex) = asof_cursor_init(
                                        &ts_parts,
                                        &pis,
                                        &gis,
                                        sid,
                                        lt,
                                        effective_strict,
                                    );
                                    let r = (cur.cand, cur.cand_ts, ex);
                                    *slot = Some(cur);
                                    r
                                }
                                Some(cur) => {
                                    let ex = asof_cursor_advance(
                                        cur,
                                        &ts_parts,
                                        &pis,
                                        &gis,
                                        sid,
                                        lt,
                                        effective_strict,
                                    );
                                    (cur.cand, cur.cand_ts, ex)
                                }
                            };
                            let m = match cand {
                                Some(c) if tolerance_ns.is_none_or(|tol| lt - cand_ts <= tol) => {
                                    Some(c)
                                }
                                _ => None,
                            };
                            (m, ex)
                        }
                        _ => (None, 0),
                    };
                    out.push((found, ex));
                }
                Ok(out)
            })
            .collect::<Result<Vec<AsofMatchChunk>>>()
        {
            Ok(c) => c,
            Err(e) => return Some(Err(e)),
        };
        chunked.into_iter().flatten().collect()
    } else {
        let zone = super::super::tz::current_zone();
        match (0..left_rel.len)
            .into_par_iter()
            .map(|i| -> Result<(Option<(usize, usize)>, u64)> {
                let _zone_guard = super::super::tz::enter_zone_value(&zone);
                check_token(cancel_token.as_deref())?;
                let mut examined: u64 = 0;
                let mut found: Option<(usize, usize)> = None;
                if let Some(lt) = left_times[i] {
                    let sym_ok = key_right_idx.is_none() || left_syms[i].is_some();
                    if sym_ok {
                        for pdesc in 0..parts.len() {
                            let pidx = parts.len() - 1 - pdesc;
                            let part = &parts[pidx];
                            if part.rows == 0 {
                                continue;
                            }
                            // Range skip (whole-sorted partitions): all
                            // ts after the bound => no candidate here.
                            if part.whole_sorted {
                                if let Some(&first) = part.ts.as_slice().first() {
                                    let none_here = if effective_strict {
                                        first >= lt
                                    } else {
                                        first > lt
                                    };
                                    if none_here {
                                        continue;
                                    }
                                }
                            }
                            let mut cand_pos: Option<usize> = None;
                            let mut left_sym: Option<u32> = None;
                            if key_right_idx.is_some() {
                                if let Some(sym) = left_syms[i] {
                                    left_sym = Some(sym);
                                    let seq: Option<AsofSeq<'_>> = match &part.pi {
                                        Some(pi) => Some(AsofSeq::Range(pi.slice(sym))),
                                        None => part
                                            .gi
                                            .as_ref()
                                            .map(|gi| AsofSeq::Positions(gi.positions(sym))),
                                    };
                                    if let Some(seq) = seq {
                                        if seq.len() > 0 {
                                            // Parted range skip (Phase 7c):
                                            // slice is ts-ascending; first
                                            // ts past the bound means no
                                            // body candidate here (the tail
                                            // below may still qualify).
                                            let skip = matches!(&seq, AsofSeq::Range(r)
                                            if part.ts.as_slice().get(r.start).is_some_and(|&f| {
                                                if effective_strict { f >= lt } else { f > lt }
                                            }));
                                            if !skip {
                                                examined +=
                                                    u64::from((seq.len() as u64).ilog2()) + 1;
                                                let ub = seq.upper_bound(
                                                    part.ts.as_slice(),
                                                    lt,
                                                    effective_strict,
                                                );
                                                cand_pos = ub.checked_sub(1).map(|k| seq.pos_at(k));
                                            }
                                        }
                                    }
                                }
                            } else {
                                examined += u64::from((part.rows as u64).ilog2()) + 1;
                                let ub = if effective_strict {
                                    part.ts.as_slice().partition_point(|&t| t < lt)
                                } else {
                                    part.ts.as_slice().partition_point(|&t| t <= lt)
                                };
                                cand_pos = ub.checked_sub(1);
                            }
                            // Merge the tail candidate: best by
                            // (ts, storage position) across body+tail.
                            let mut best: Option<(i64, usize)> = cand_pos
                                .map(|pos| {
                                    (
                                        part.ts.as_slice().get(pos).copied().unwrap_or(i64::MIN),
                                        pos,
                                    )
                                })
                                .filter(|(t, _)| *t != i64::MIN);
                            if let (Some(sym), Some(tail)) = (left_sym, &part.tail) {
                                let (tail_cand, ex) = tail_candidate(
                                    tail,
                                    part.ts.as_slice(),
                                    sym,
                                    lt,
                                    effective_strict,
                                );
                                examined += ex;
                                if let Some((t, pos)) = tail_cand {
                                    if best.is_none_or(|(bt, bp)| (t, pos) > (bt, bp)) {
                                        best = Some((t, pos));
                                    }
                                }
                            }
                            let Some((t, pos)) = best else { continue };
                            if let Some(tol) = tolerance_ns {
                                if lt - t > tol {
                                    found = None;
                                    break;
                                }
                            }
                            examined += 1;
                            found = Some((pidx, pos));
                            break;
                        }
                    }
                }
                Ok((found, examined))
            })
            .collect::<Result<Vec<(Option<(usize, usize)>, u64)>>>()
        {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        }
    };
    if prof {
        crate::log_line!(
            "[exec-profile] asof_match ms={:.3} left_rows={}",
            t_match.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3),
            left_rel.len
        );
    }
    let t_gather = prof.then(std::time::Instant::now);
    let mut assignments: Vec<Option<(usize, usize)>> = Vec::with_capacity(results.len());
    for (a, ex) in results {
        stats.asof_right_rows_examined += ex;
        assignments.push(a);
    }

    // Gather needed right columns per partition for the selected rows.
    let needed_idx: Vec<usize> = {
        let mut v: Vec<usize> = right_needed.iter().copied().collect();
        v.sort_unstable();
        v.retain(|&idx| idx < schema.len());
        v
    };
    // per partition: gathered cols aligned to schema (None = not needed)
    let mut gathered: Vec<Vec<Option<GatheredCol>>> = (0..parts.len())
        .map(|_| (0..schema.len()).map(|_| None).collect())
        .collect();
    // Phase 7f E (Q10mat): bucket positions per partition in ONE
    // pass over assignments. The old per-partition rescan was
    // O(parts × left_rows) (365 right partitions at 1B scale).
    let mut positions_per_part: Vec<Vec<usize>> = vec![Vec::new(); parts.len()];
    for (ai, a) in assignments.iter().enumerate() {
        if ai & (CHUNK_ROWS - 1) == 0 {
            if let Err(e) = stats.check_cancel() {
                return Some(Err(e));
            }
        }
        if let Some((pidx, pos)) = a {
            if let Some(bucket) = positions_per_part.get_mut(*pidx) {
                bucket.push(*pos);
            }
        }
    }
    for (pidx, part) in parts.iter().enumerate() {
        let positions = &positions_per_part[pidx];
        if positions.is_empty() {
            continue;
        }
        let pos32: Vec<u32> = positions.iter().map(|&p| p as u32).collect();
        for &col_idx in &needed_idx {
            let slice = if in_memory {
                let guard = mem_guard.as_ref()?;
                let date = dates[pidx];
                let columns = guard.get(&date)?;
                let s = columns.get(col_idx)?.as_slice();
                s
            } else {
                match disk_partitions[pidx].column(&schema[col_idx].name) {
                    Ok(s) => s,
                    Err(e) => return Some(Err(e)),
                }
            };
            gathered[pidx][col_idx] = Some(gather_probe_slice(&slice, &pos32));
            let _ = part;
        }
    }

    // Assemble output relation. Per-partition cursors replace the
    // old (pidx,pos) HashMap lookup per row (Phase 7c): the gather
    // lists above were built by scanning `assignments` in order, so
    // the k-th assignment for a partition reads gather slot k.
    let mut right_cols: Vec<RelCol> = right_out.iter().map(|c| RelCol::empty_like(c.ty)).collect();
    let mut part_cursors: Vec<usize> = vec![0; parts.len()];
    // Unneeded right columns are pure NULLs: fill them in one bulk
    // `extend_nulls` after the loop instead of per row (Phase 7d
    // item 5; the per-row loop below only maintains needed cols).
    // Phase 7f E (Q10mat): iterate the effective needed column
    // indices directly instead of a per-row HashSet membership test
    // for every right column (6+ lookups × millions of rows). The
    // bool flags drive the final bulk NULL fill for unneeded cols.
    let eff_needed: Vec<usize> = needed_idx
        .iter()
        .copied()
        .filter(|&j| j < right_cols.len())
        .collect();
    let mut needed_flags: Vec<bool> = vec![false; right_cols.len()];
    for &j in &eff_needed {
        needed_flags[j] = true;
    }
    for (ai, a) in assignments.iter().enumerate() {
        if ai & (CHUNK_ROWS - 1) == 0 {
            if let Err(e) = stats.check_cancel() {
                return Some(Err(e));
            }
        }
        match a {
            None => {
                for &j in &eff_needed {
                    right_cols[j].extend_nulls(1);
                }
            }
            Some((pidx, _pos)) => {
                let k = match part_cursors.get_mut(*pidx) {
                    Some(slot) => {
                        let k = *slot;
                        *slot += 1;
                        k
                    }
                    None => 0,
                };
                for &j in &eff_needed {
                    match gathered
                        .get(*pidx)
                        .and_then(|cols| cols.get(j))
                        .and_then(|g| g.as_ref())
                    {
                        Some(g) => push_gathered_at(&mut right_cols[j], g, k, dict),
                        None => right_cols[j].extend_nulls(1),
                    }
                }
            }
        }
    }
    for (j, c) in right_cols.iter_mut().enumerate() {
        if !needed_flags[j] {
            c.extend_nulls(assignments.len());
        }
    }
    let mut cols: Vec<RelCol> = left_rel.cols.clone();
    cols.extend(right_cols);
    if prof {
        crate::log_line!(
            "[exec-profile] asof_gather ms={:.3}",
            t_gather.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3)
        );
    }
    Some(Ok(Relation {
        len: left_rel.len,
        cols,
    }))
}

/// One symbol's ts-ascending right-side sequence within a partition:
/// either grouped-index positions (sorted partitions) or a
/// contiguous parted slice (clustered partitions).
enum AsofSeq<'a> {
    Positions(&'a [u32]),
    Range(std::ops::Range<usize>),
}

impl AsofSeq<'_> {
    pub(super) fn len(&self) -> usize {
        match self {
            AsofSeq::Positions(p) => p.len(),
            AsofSeq::Range(r) => r.len(),
        }
    }
    pub(super) fn ts_at(&self, ts: &[i64], k: usize) -> i64 {
        match self {
            AsofSeq::Positions(p) => p
                .get(k)
                .and_then(|&pos| ts.get(pos as usize).copied())
                .unwrap_or(i64::MIN),
            AsofSeq::Range(r) => ts.get(r.start + k).copied().unwrap_or(i64::MIN),
        }
    }
    fn pos_at(&self, k: usize) -> usize {
        match self {
            AsofSeq::Positions(p) => p.get(k).copied().unwrap_or(0) as usize,
            AsofSeq::Range(r) => r.start + k,
        }
    }
    /// First index whose ts does not satisfy the ASOF bound.
    fn upper_bound(&self, ts: &[i64], lt: i64, strict: bool) -> usize {
        if strict {
            self.partition_point_ts(ts, |t| t < lt)
        } else {
            self.partition_point_ts(ts, |t| t <= lt)
        }
        .0
    }
    fn partition_point_ts(&self, ts: &[i64], pred: impl Fn(i64) -> bool) -> (usize, usize) {
        // Manual binary search over the virtual sequence (the two
        // representations have different element access).
        let (mut lo, mut hi) = (0usize, self.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if pred(self.ts_at(ts, mid)) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        (lo, self.len())
    }
}

/// The per-symbol sequence for partition `pidx`, if this partition
/// carries one (parted slice preferred over grouped positions).
fn asof_seq_for<'a>(
    pis: &[Option<Arc<crate::attributes::PartedIndex>>],
    gis: &'a [Option<Arc<crate::attributes::GroupIndex>>],
    pidx: usize,
    sym: u32,
) -> Option<AsofSeq<'a>> {
    if let Some(Some(pi)) = pis.get(pidx) {
        let r = pi.slice(sym);
        // PartedIndex::slice is 0..0 for absent/out-of-range ids;
        // the range form still yields the correct empty sequence.
        return Some(AsofSeq::Range(r));
    }
    match gis.get(pidx) {
        Some(Some(gi)) => Some(AsofSeq::Positions(gi.positions(sym))),
        _ => None,
    }
}

/// Gallop cursor over the concatenated per-symbol right sequences
/// (partitions in ascending order). `cand` is the last consumed
/// row satisfying the bound for the previous left time; `k` is the
/// next unconsumed index within partition `pidx` (`pidx == len`
/// means exhausted). Used by the streaming-agg matcher when left
/// times are nondecreasing per symbol (Phase 7a B3).
/// One chunk of direct-ASOF matches: `(match, right rows examined)`
/// per left row.
type AsofMatchChunk = Vec<(Option<(usize, usize)>, u64)>;

#[derive(Clone, Copy)]
struct AsofCursor {
    pidx: usize,
    k: usize,
    cand: Option<(usize, usize)>,
    cand_ts: i64,
}

fn asof_cursor_init(
    ts_parts: &[&[i64]],
    pis: &[Option<Arc<crate::attributes::PartedIndex>>],
    gis: &[Option<Arc<crate::attributes::GroupIndex>>],
    sym: u32,
    lt: i64,
    strict: bool,
) -> (AsofCursor, u64) {
    let mut examined: u64 = 0;
    let mut cand: Option<(usize, usize)> = None;
    let mut cand_ts = i64::MIN;
    for (pidx, &ts_part) in ts_parts.iter().enumerate() {
        let Some(seq) = asof_seq_for(pis, gis, pidx, sym) else {
            continue;
        };
        if seq.len() == 0 {
            continue;
        }
        examined += u64::from((seq.len() as u64).ilog2()) + 1;
        let ub = seq.upper_bound(ts_part, lt, strict);
        if ub == 0 {
            return (
                AsofCursor {
                    pidx,
                    k: 0,
                    cand,
                    cand_ts,
                },
                examined,
            );
        }
        cand = Some((pidx, seq.pos_at(ub - 1)));
        cand_ts = seq.ts_at(ts_part, ub - 1);
        if ub < seq.len() {
            return (
                AsofCursor {
                    pidx,
                    k: ub,
                    cand,
                    cand_ts,
                },
                examined,
            );
        }
    }
    (
        AsofCursor {
            pidx: ts_parts.len(),
            k: 0,
            cand,
            cand_ts,
        },
        examined,
    )
}

fn asof_cursor_advance(
    cur: &mut AsofCursor,
    ts_parts: &[&[i64]],
    pis: &[Option<Arc<crate::attributes::PartedIndex>>],
    gis: &[Option<Arc<crate::attributes::GroupIndex>>],
    sym: u32,
    lt: i64,
    strict: bool,
) -> u64 {
    let mut examined: u64 = 0;
    while cur.pidx < ts_parts.len() {
        let Some(seq) = asof_seq_for(pis, gis, cur.pidx, sym) else {
            cur.pidx += 1;
            cur.k = 0;
            continue;
        };
        if cur.k >= seq.len() {
            cur.pidx += 1;
            cur.k = 0;
            continue;
        }
        examined += 1;
        let t = seq.ts_at(ts_parts[cur.pidx], cur.k);
        let ok = if strict { t < lt } else { t <= lt };
        if !ok {
            break;
        }
        cur.cand = Some((cur.pidx, seq.pos_at(cur.k)));
        cur.cand_ts = t;
        cur.k += 1;
    }
    examined
}

/// Match one left row against the direct-ASOF right partitions
/// (newest→oldest), mirroring `try_asof_direct`'s candidate and
/// tolerance semantics. Returns the match and right rows examined.
/// `whole_sorted[p]` marks partitions whose whole ts slice is
/// ascending, enabling the O(1) range skip (partitions entirely
/// after `lt` contribute no candidate — bit-identical results).
fn asof_match_row(
    ts_parts: &[&[i64]],
    gis: &[Option<Arc<crate::attributes::GroupIndex>>],
    pis: &[Option<Arc<crate::attributes::PartedIndex>>],
    whole_sorted: &[bool],
    has_key: bool,
    strict: bool,
    tolerance_ns: Option<i64>,
    lt: Option<i64>,
    sym: Option<u32>,
) -> (Option<(usize, usize)>, u64) {
    let mut examined: u64 = 0;
    let Some(lt) = lt else {
        return (None, 0);
    };
    if has_key && sym.is_none() {
        return (None, 0);
    }
    for pdesc in 0..ts_parts.len() {
        let pidx = ts_parts.len() - 1 - pdesc;
        let ts = ts_parts[pidx];
        if ts.is_empty() {
            continue;
        }
        // Range skip: every ts in this (whole-sorted) partition is
        // after the bound, so the binary search would find nothing.
        if whole_sorted.get(pidx).copied().unwrap_or(false) {
            if let Some(&first) = ts.first() {
                let none_here = if strict { first >= lt } else { first > lt };
                if none_here {
                    continue;
                }
            }
        }
        let cand: Option<usize> = if has_key {
            let Some(sym) = sym else { continue };
            let Some(seq) = asof_seq_for(pis, gis, pidx, sym) else {
                continue;
            };
            if seq.len() == 0 {
                continue;
            }
            // Parted range skip (Phase 7c): a clustered slice is
            // ts-ascending, so if its first ts already violates the
            // bound the binary search would find nothing — the
            // mirror of the whole-sorted partition skip above.
            if let AsofSeq::Range(r) = &seq {
                if let Some(&f) = ts.get(r.start) {
                    let none_here = if strict { f >= lt } else { f > lt };
                    if none_here {
                        continue;
                    }
                }
            }
            examined += u64::from((seq.len() as u64).ilog2()) + 1;
            let ub = seq.upper_bound(ts, lt, strict);
            ub.checked_sub(1).map(|k| seq.pos_at(k))
        } else {
            examined += u64::from((ts.len() as u64).ilog2()) + 1;
            let ub = if strict {
                ts.partition_point(|&t| t < lt)
            } else {
                ts.partition_point(|&t| t <= lt)
            };
            ub.checked_sub(1)
        };
        let Some(pos) = cand else { continue };
        let t = ts.get(pos).copied().unwrap_or(i64::MIN);
        if t == i64::MIN {
            continue;
        }
        if let Some(tol) = tolerance_ns {
            if lt - t > tol {
                return (None, examined);
            }
        }
        examined += 1;
        return (Some((pidx, pos)), examined);
    }
    (None, examined)
}

/// Push one right-side storage value (or NULL for an unmatched ASOF
/// row) onto a chunk-local gathered column.
fn push_asof_right_value(g: &mut GatheredCol, slice: Option<&ColumnSlice<'_>>, pos: usize) {
    match g {
        GatheredCol::Bool(out) => match slice {
            // Raw byte gather: keep the stored byte verbatim (0/1/2) so the
            // NULL sentinel survives; an unmatched ASOF row is NULL, not false.
            Some(ColumnSlice::Bool(v)) => {
                out.push(v.get(pos).copied().unwrap_or(crate::types::BOOL_NULL))
            }
            _ => out.push(crate::types::BOOL_NULL),
        },
        GatheredCol::BoolOpt(out) => match slice {
            // `v` holds stored bytes; decode through the sentinel-aware helper.
            Some(ColumnSlice::Bool(v)) => {
                out.push(v.get(pos).and_then(|&b| crate::types::bool_from_stored(b)))
            }
            _ => out.push(None),
        },
        GatheredCol::Long(out) => match slice {
            Some(ColumnSlice::Long(v)) => out.push(v.get(pos).copied().unwrap_or(LONG_NULL)),
            Some(ColumnSlice::Short(v)) => {
                out.push(v.get(pos).map(|&x| widen_short(x)).unwrap_or(LONG_NULL))
            }
            Some(ColumnSlice::Int(v)) => {
                out.push(v.get(pos).map(|&x| widen_int(x)).unwrap_or(LONG_NULL))
            }
            _ => out.push(LONG_NULL),
        },
        GatheredCol::Float(out) => match slice {
            Some(ColumnSlice::Float(v)) => out.push(v.get(pos).copied().unwrap_or(f64::NAN)),
            Some(ColumnSlice::Real(v)) => {
                out.push(v.get(pos).map(|&x| x as f64).unwrap_or(f64::NAN))
            }
            _ => out.push(f64::NAN),
        },
        GatheredCol::Symbol(out) => match slice {
            Some(ColumnSlice::Symbol(v)) => out.push(v.get(pos).copied().unwrap_or(SYMBOL_NULL)),
            _ => out.push(SYMBOL_NULL),
        },
        GatheredCol::Timestamp(out) => match slice {
            Some(ColumnSlice::Timestamp(v)) => out.push(v.get(pos).copied().unwrap_or(i64::MIN)),
            _ => out.push(i64::MIN),
        },
        GatheredCol::Text(out) => out.push(None),
        GatheredCol::Interval(out) => out.push(None),
        GatheredCol::Uuid(out) => match slice {
            Some(ColumnSlice::Uuid(v)) => out.push(v.get(pos).copied().filter(|u| !u.is_null())),
            _ => out.push(None),
        },
        GatheredCol::Numeric(out) => {
            let v = match slice {
                Some(ColumnSlice::Numeric8 { coeff, scale }) => coeff
                    .get(pos)
                    .and_then(|&x| (x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale))),
                Some(ColumnSlice::Numeric16 { coeff, scale }) => coeff
                    .get(pos)
                    .and_then(|&x| (x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale))),
                Some(ColumnSlice::NumericVar { offsets, blob }) => {
                    var_decimal_at(offsets, blob, pos)
                }
                _ => None,
            };
            out.push(v);
        }
    }
}

/// Streaming aggregate over an ASOF join: materialise only the left
/// side (already column-pruned), then per chunk match right rows
/// against the direct matcher (borrowed ts slices + grouped indexes),
/// gather only the referenced right columns for matched rows, and run
/// the synthetic aggregate plan over the combined chunk. The joined
/// relation is never built (`materialised_join_rows` stays zero).
/// Returns `None` for shapes the direct matcher does not cover
/// (residuals, non-plain keys/times, unsorted right side, non-table
/// sides) so the caller keeps the materialised executor.
#[allow(unused_assignments)]
pub(super) fn try_execute_asof_streaming_agg(
    engine: &crate::Engine,
    plan: &SelectPlan,
    preds: &[Expr],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Option<Result<ResultSet>> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    if !plan.is_aggregate
        || !plan.windows.is_empty()
        || plan.sample_by.is_some()
        || plan.latest_on.is_some()
        || plan.distinct
    {
        return None;
    }
    let source = plan.source.as_ref()?;
    let SourcePlan::Join {
        left,
        right,
        join_type,
        on,
        using,
        output,
        tolerance_ns,
        strict,
        allow_following_asof: _,
        window: _,
    } = source.as_ref()
    else {
        return None;
    };
    if *join_type != JoinType::Asof || !using.is_empty() {
        return None;
    }
    // Both sides must be base tables (the direct matcher's domain).
    let left_name = match left.as_ref() {
        SourcePlan::Table { name, .. } => name.clone(),
        _ => return None,
    };
    let right_name = match right.as_ref() {
        SourcePlan::Table { name, .. } => name.clone(),
        _ => return None,
    };
    let _ = &left_name;
    let left_out = source_output_columns(engine, left.as_ref()).ok()?;
    let right_out = source_output_columns(engine, right.as_ref()).ok()?;
    let lwidth = left_out.len();
    let rwidth = right_out.len();
    if output.len() != lwidth + rwidth || plan.columns.len() != lwidth + rwidth {
        return None;
    }
    let decomp = match decompose_asof(on.as_ref(), lwidth, &left_out, &right_out, false) {
        Ok(d) => d,
        Err(_) => return None,
    };
    if !decomp.residuals.is_empty() || decomp.following {
        return None;
    }
    let effective_strict = *strict || decomp.strict_op;

    // Shape checks (mirror `try_asof_direct`).
    let plain_col = |e: &Expr| match e {
        Expr::Column { idx, .. } => Some(*idx),
        _ => None,
    };
    let right_time_local = plain_col(&decomp.right_time)?.checked_sub(lwidth)?;
    if right_out.get(right_time_local).map(|c| c.ty) != Some(SqlType::Timestamp) {
        return None;
    }
    let left_time_local = plain_col(&decomp.left_time)?;
    if left_time_local >= lwidth {
        return None;
    }
    let (key_left_local, key_right_local): (Option<usize>, Option<usize>) = match decomp.keys.len()
    {
        0 => (None, None),
        1 => {
            let li = plain_col(&decomp.keys[0].0)?;
            let ri = plain_col(&decomp.keys[0].1)?.checked_sub(lwidth)?;
            if li >= lwidth
                || right_out.get(ri).map(|c| c.ty) != Some(SqlType::Symbol)
                || left_out.get(li).map(|c| c.ty) != Some(SqlType::Symbol)
            {
                return None;
            }
            (Some(li), Some(ri))
        }
        _ => return None,
    };
    let has_key = key_right_local.is_some();

    let right_handle = match engine.lookup_table(&right_name) {
        Ok(h) => h,
        Err(e) => return Some(Err(e)),
    };
    let right_schema = right_handle.schema().to_vec();
    if right_schema
        .get(right_time_local)
        .is_some_and(|c| !c.is_timestamp_column())
    {
        return None;
    }
    let time_col_name = right_schema[right_time_local].name.clone();
    let key_col_name: Option<String> = key_right_local.map(|idx| right_schema[idx].name.clone());

    // Combined positions the aggregate chunks must carry.
    let mut wanted: BTreeSet<usize> = plan.referenced_columns.iter().copied().collect();
    if let Some(w) = &plan.where_expr {
        wanted.extend(expr_column_set(w));
    }
    for g in &plan.group_by {
        wanted.extend(expr_column_set(g));
    }
    for a in &plan.aggregates {
        if let Some(arg) = &a.arg {
            wanted.extend(expr_column_set(arg));
        }
        for extra in &a.extra_args {
            wanted.extend(expr_column_set(extra));
        }
    }
    let mut right_wanted: Vec<usize> = wanted
        .iter()
        .copied()
        .filter(|&p| p >= lwidth && p < lwidth + rwidth)
        .map(|p| p - lwidth)
        .collect();
    right_wanted.sort_unstable();
    right_wanted.dedup();

    // Left needed set + pushed predicates (mirror `execute_asof_join`).
    let mut left_needed: HashSet<usize> = plan
        .referenced_columns
        .iter()
        .copied()
        .filter(|&p| p < lwidth)
        .collect();
    left_needed.insert(left_time_local);
    if let Some(li) = key_left_local {
        left_needed.insert(li);
    }
    let right_keep: Vec<usize> = (0..rwidth).collect();
    let (left_preds, _right_preds, _post_preds) =
        split_join_where(preds, lwidth, JoinType::Asof, &right_keep, lwidth + rwidth);

    // Right matcher partitions: whole-ts-sorted partitions (grouped
    // index) or fully-sealed parted partitions (per-symbol slices).
    let dates = match right_handle.list_dates() {
        Ok(d) => d,
        Err(e) => return Some(Err(e)),
    };
    let mut snapshots: Vec<Arc<crate::Partition>> = Vec::new();
    let mut part_rows: Vec<usize> = Vec::new();
    let mut ts_slices: Vec<&[i64]> = Vec::new();
    let mut gis: Vec<Option<Arc<crate::attributes::GroupIndex>>> = Vec::new();
    let mut pis: Vec<Option<Arc<crate::attributes::PartedIndex>>> = Vec::new();
    let mut whole_sorted: Vec<bool> = Vec::new();
    let mut right_slices: Vec<Vec<Option<ColumnSlice<'_>>>> = Vec::new();
    let mem_guard;
    if right_handle.is_in_memory() {
        if right_handle.designated_ts_index() != Some(right_time_local) {
            return None;
        }
        mem_guard = right_handle.mem_guard();
        let guard = mem_guard.as_ref()?;
        for date in &dates {
            let Some(columns) = guard.get(date) else {
                continue;
            };
            let ts: &[i64] = match columns.get(right_time_local) {
                Some(super::super::catalog::MemColumn::Timestamp(v)) => v,
                _ => return None,
            };
            let sorted_whole = right_handle.mem_sorted_flag(*date);
            // Parted route: sealed partition clustered by the key
            // column with an empty tail.
            let pi_route: Option<Arc<crate::attributes::PartedIndex>> =
                if !sorted_whole && key_right_local.is_some() {
                    match (
                        right_handle.cluster_col_idx(),
                        right_handle.parted_index_for(*date),
                    ) {
                        (Some(cidx), Ok(Some(pi)))
                            if Some(cidx) == key_right_local && pi.body_rows() == ts.len() =>
                        {
                            Some(pi)
                        }
                        (_, Err(e)) => return Some(Err(e)),
                        _ => None,
                    }
                } else {
                    None
                };
            if !sorted_whole && pi_route.is_none() {
                return None;
            }
            let gi = if pi_route.is_some() {
                None
            } else {
                match key_right_local {
                    Some(kidx) => match columns.get(kidx) {
                        Some(super::super::catalog::MemColumn::Symbol(symbols)) => {
                            right_handle.mem_group_index(*date, kidx, symbols)
                        }
                        _ => return None,
                    },
                    None => None,
                }
            };
            let mut cols: Vec<Option<ColumnSlice<'_>>> = Vec::with_capacity(right_wanted.len());
            for &local in &right_wanted {
                cols.push(columns.get(local).map(|c| c.as_slice()));
            }
            ts_slices.push(ts);
            gis.push(gi);
            pis.push(pi_route);
            whole_sorted.push(sorted_whole);
            right_slices.push(cols);
            part_rows.push(ts.len());
        }
    } else {
        mem_guard = None;
        for (date, snap) in dates
            .iter()
            .zip(right_handle.disk_snapshots_grouped(&dates))
        {
            let snap = match snap {
                Ok(s) => s,
                Err(e) => return Some(Err(e)),
            };
            let _ = date;
            // Direct position searches ignore the bitmap (§10.2):
            // decline to the materialized ASOF path when this
            // partition carries tombstones.
            if snap
                .deleted
                .as_ref()
                .is_some_and(|d| d.any_deleted_in(0..snap.row_count))
            {
                return None;
            }
            let part = snap.partition.as_ref();
            let sorted_whole = matches!(part.sorted_attr(&time_col_name), Ok(true));
            let rows = snap.row_count;
            // Parted route (Phase 7a): fully-sealed `.parted` index
            // for the key column (empty tail required).
            let pi_route: Option<Arc<crate::attributes::PartedIndex>> = if !sorted_whole {
                match key_col_name.as_ref() {
                    Some(col) => match part.parted_index(col) {
                        Ok(Some(pi)) if pi.body_rows() == rows => Some(pi),
                        Ok(_) => None,
                        Err(e) => return Some(Err(e)),
                    },
                    None => None,
                }
            } else {
                None
            };
            if !sorted_whole && pi_route.is_none() {
                return None;
            }
            let gi = if pi_route.is_some() {
                None
            } else {
                match key_col_name.as_ref() {
                    Some(col) => match part.group_index(col) {
                        Ok(g) => Some(g),
                        Err(e) => return Some(Err(e)),
                    },
                    None => None,
                }
            };
            snapshots.push(Arc::clone(&snap.partition));
            part_rows.push(rows);
            gis.push(gi);
            pis.push(pi_route);
            whole_sorted.push(sorted_whole);
        }
        // Second phase (snapshots complete, never mutated again):
        // borrowed ts/value slices into the snapshot partitions.
        for (part, &rows) in snapshots.iter().zip(part_rows.iter()) {
            match part.timestamp_column(&time_col_name) {
                Ok(v) => ts_slices.push(&v[..v.len().min(rows)]),
                Err(e) => return Some(Err(e)),
            }
            let mut cols: Vec<Option<ColumnSlice<'_>>> = Vec::with_capacity(right_wanted.len());
            for &local in &right_wanted {
                let name = &right_schema[local].name;
                match part.column(name) {
                    Ok(s) => cols.push(Some(sub_slice(s, 0..rows))),
                    Err(e) => return Some(Err(e)),
                }
            }
            right_slices.push(cols);
        }
    }
    let _ = part_rows;

    // Materialise the (pruned) left side only.
    let left_rel = match execute_source(
        engine,
        left.as_ref(),
        &left_needed,
        &left_preds,
        dict,
        now_ns,
        stats,
    ) {
        Ok(r) => r,
        Err(e) => return Some(Err(e)),
    };
    if left_rel.len == 0 {
        return Some(finish_with_no_sources(plan, dict_ref, now_ns));
    }

    // Gallop eligibility (B3): per-symbol cursors need nondecreasing
    // left times *per symbol* (Phase 7c: a clustered left side is
    // materialised symbol-grouped — ts ascending inside each group
    // but resetting between groups — which failed the old global
    // monotonicity check and silently demoted the whole 50M-row
    // match to per-row binary searches, 1.87x slower than plain),
    // date-disjoint right partitions (the right time is the
    // designated/indexing column), no NULL right timestamps, and a
    // dense cursor array bounded by dictionary size. Anything else
    // keeps the per-row binary search below.
    let gallop_ok = has_key
        && right_handle.designated_ts_index() == Some(right_time_local)
        && dict_ref.len() <= 65_536
        && !ts_slices.is_empty()
        && ts_slices
            .iter()
            .zip(pis.iter())
            .zip(whole_sorted.iter())
            .zip(gis.iter())
            .all(|(((ts, pi), sorted), gi)| {
                if ts.is_empty() {
                    return true;
                }
                let capable = if *sorted { gi.is_some() } else { pi.is_some() };
                capable
                    && if *sorted {
                        ts.first().copied() != Some(i64::MIN)
                    } else if let Some(pi) = pi {
                        pi.offsets().windows(2).all(|w| {
                            let s = w[0] as usize;
                            (w[1] as usize) <= s || ts.get(s).copied() != Some(i64::MIN)
                        })
                    } else {
                        false
                    }
            })
        && {
            // Per-symbol monotonicity of the materialised left times
            // (NULL times/symbols are skipped — they match nothing
            // and never touch a cursor; symbol ids outside the dense
            // cursor array fall back to the per-row matcher anyway).
            /// `Some((keyed, distinct))` when times are per-symbol
            /// nondecreasing. The density gate mirrors the direct
            // path: gallop cursors only win when left rows per
            // symbol are plentiful (>=16/symbol); sparse left sides
            // keep the per-row binary search, which then examines
            // fewer right rows.
            fn per_sym_stats(
                times: &[i64],
                syms: &[u32],
                null_time: i64,
                dict_len: usize,
            ) -> Option<(usize, usize)> {
                if times.len() != syms.len() {
                    return None;
                }
                let mut last: Vec<Option<i64>> = vec![None; dict_len];
                let (mut keyed, mut distinct) = (0usize, 0usize);
                for (&t, &s) in times.iter().zip(syms.iter()) {
                    if t == null_time || s == SYMBOL_NULL {
                        continue;
                    }
                    let Some(slot) = last.get_mut(s as usize) else {
                        continue;
                    };
                    if slot.is_none() {
                        distinct += 1;
                    }
                    keyed += 1;
                    match slot {
                        Some(prev) if t < *prev => return None,
                        slot => *slot = Some(t),
                    }
                }
                Some((keyed, distinct))
            }
            fn gallop_dense(stats: Option<(usize, usize)>) -> bool {
                stats.is_some_and(|(keyed, distinct)| {
                    distinct > 0 && keyed >= distinct.saturating_mul(16)
                })
            }
            let sym_col = key_left_local.and_then(|li| left_rel.cols.get(li));
            match (left_rel.cols.get(left_time_local), sym_col) {
                (Some(RelCol::Timestamp(t)), Some(RelCol::Symbol(s))) => {
                    gallop_dense(per_sym_stats(t, s, i64::MIN, dict_ref.len()))
                }
                (Some(RelCol::Long(t)), Some(RelCol::Symbol(s))) => {
                    gallop_dense(per_sym_stats(t, s, LONG_NULL, dict_ref.len()))
                }
                (Some(RelCol::Timestamp(v)), _) => v.windows(2).all(|w| w[0] <= w[1]),
                (Some(RelCol::Long(v)), _) => v.windows(2).all(|w| w[0] <= w[1]),
                _ => false,
            }
        };

    let mode = agg_mode(plan);
    let tolerance = *tolerance_ns;
    let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
    let mut start = 0;
    while start < left_rel.len {
        let end = (start + CHUNK_ROWS).min(left_rel.len);
        ranges.push(start..end);
        start = end;
    }
    let cancel_token = stats.cancel_token.clone();
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let chunk_out = ranges
        .par_iter()
        .map(|range| -> Result<(TaskOutput, u64)> {
            let _ctx_guard = stmt_ctx.enter();
            check_token(cancel_token.as_deref())?;
            let left_chunk = relation_chunk(&left_rel, range.clone(), dict_ref, now_ns);
            let chunk_len = left_chunk.len;
            // Left times (typed fast path, generic fallback).
            let times: Vec<Option<i64>> = match left_chunk
                .slices
                .get(left_time_local)
                .and_then(|s| s.as_ref())
            {
                Some(ChunkCol::Storage(ColumnSlice::Timestamp(v))) => v
                    .iter()
                    .map(|&x| if x == i64::MIN { None } else { Some(x) })
                    .collect(),
                Some(ChunkCol::Storage(ColumnSlice::Long(v))) => v
                    .iter()
                    .map(|&x| if x == LONG_NULL { None } else { Some(x) })
                    .collect(),
                _ => {
                    let vec = eval_expr(&decomp.left_time, &left_chunk)?;
                    (0..chunk_len)
                        .map(|i| value_to_ts(&vec.get_value(i, dict_ref)))
                        .collect()
                }
            };
            // Left symbols (typed fast path, generic fallback).
            let syms: Vec<Option<u32>> = match key_left_local {
                None => Vec::new(),
                Some(li) => match left_chunk.slices.get(li).and_then(|s| s.as_ref()) {
                    Some(ChunkCol::Storage(ColumnSlice::Symbol(v))) => v
                        .iter()
                        .map(|&x| if x == SYMBOL_NULL { None } else { Some(x) })
                        .collect(),
                    _ => {
                        let le = &decomp.keys[0].0;
                        let vec = eval_expr(le, &left_chunk)?;
                        (0..chunk_len)
                            .map(|i| match vec.get_value(i, dict_ref) {
                                Value::Text(t) => dict_ref.resolve(t.as_str()),
                                _ => None,
                            })
                            .collect()
                    }
                },
            };
            // Match every left row in this chunk.
            let mut assignments: Vec<Option<(usize, usize)>> = Vec::with_capacity(chunk_len);
            let mut examined: u64 = 0;
            // Per-symbol gallop cursors (B3), indexed by dictionary
            // id; allocated only when eligible (see `gallop_ok`).
            let mut cursors: Vec<Option<AsofCursor>> = if gallop_ok {
                vec![None; dict_ref.len()]
            } else {
                Vec::new()
            };
            for i in 0..chunk_len {
                let sym = if has_key {
                    syms.get(i).copied().flatten()
                } else {
                    None
                };
                let lt_opt = times.get(i).copied().flatten();
                let (m, ex) = if gallop_ok {
                    match (lt_opt, sym) {
                        (Some(lt), Some(sym_id)) if (sym_id as usize) < cursors.len() => {
                            let slot = &mut cursors[sym_id as usize];
                            let (cand, cand_ts, ex) = match slot {
                                None => {
                                    let (cur, ex) = asof_cursor_init(
                                        &ts_slices,
                                        &pis,
                                        &gis,
                                        sym_id,
                                        lt,
                                        effective_strict,
                                    );
                                    let r = (cur.cand, cur.cand_ts, ex);
                                    *slot = Some(cur);
                                    r
                                }
                                Some(cur) => {
                                    let ex = asof_cursor_advance(
                                        cur,
                                        &ts_slices,
                                        &pis,
                                        &gis,
                                        sym_id,
                                        lt,
                                        effective_strict,
                                    );
                                    (cur.cand, cur.cand_ts, ex)
                                }
                            };
                            let m = match cand {
                                Some(c) if tolerance.is_none_or(|tol| lt - cand_ts <= tol) => {
                                    Some(c)
                                }
                                _ => None,
                            };
                            (m, ex)
                        }
                        (Some(_lt), sym_any) => {
                            // Symbol id outside the dense cursor
                            // array: per-row matcher. (No key at all
                            // also lands here and yields None there.)
                            asof_match_row(
                                &ts_slices,
                                &gis,
                                &pis,
                                &whole_sorted,
                                has_key,
                                effective_strict,
                                tolerance,
                                lt_opt,
                                sym_any,
                            )
                        }
                        _ => (None, 0),
                    }
                } else {
                    asof_match_row(
                        &ts_slices,
                        &gis,
                        &pis,
                        &whole_sorted,
                        has_key,
                        effective_strict,
                        tolerance,
                        lt_opt,
                        sym,
                    )
                };
                examined += ex;
                assignments.push(m);
            }
            // Gather referenced right columns for matched rows.
            let mut gathered_right: Vec<GatheredCol> = Vec::with_capacity(right_wanted.len());
            for (wi, &local) in right_wanted.iter().enumerate() {
                let ty = right_out[local].ty;
                let mut g = GatheredCol::null_for(ty, 0);
                for a in &assignments {
                    match a {
                        None => push_asof_right_value(&mut g, None, 0),
                        Some((pidx, pos)) => {
                            let sl = right_slices
                                .get(*pidx)
                                .and_then(|cols| cols.get(wi))
                                .and_then(|s| s.as_ref());
                            push_asof_right_value(&mut g, sl, *pos);
                        }
                    }
                }
                gathered_right.push(g);
            }
            // Combined chunk: left slices moved, right slices gathered.
            let mut slices: Vec<Option<ChunkCol<'_>>> =
                (0..lwidth + rwidth).map(|_| None).collect();
            for (i, c) in left_chunk.slices.into_iter().enumerate() {
                if i < lwidth {
                    slices[i] = c;
                }
            }
            for (wi, &local) in right_wanted.iter().enumerate() {
                if let Some(g) = gathered_right.get(wi) {
                    slices[lwidth + local] = Some(g.chunk_col());
                }
            }
            let chunk = ChunkView {
                slices,
                len: chunk_len,
                deleted: None,
                base_row: 0,
                dict: dict_ref,
                now_ns,
            };
            // ASOF-join output has no designated timestamp: storage
            // (join-output) order for first/last.
            let fl = FlOrd::none();
            let out = match mode {
                AggMode::Typed => TaskOutput::Typed(run_agg_chunk_typed(plan, &chunk, &fl)?),
                AggMode::Generic => TaskOutput::Agg(run_agg_chunk(plan, &chunk, &fl)?),
            };
            Ok((out, examined))
        })
        .collect::<Vec<Result<(TaskOutput, u64)>>>();
    let pairs = match collect_first_error(chunk_out) {
        Ok(v) => v,
        Err(e) => return Some(Err(e)),
    };
    let mut outputs: Vec<TaskOutput> = Vec::with_capacity(pairs.len());
    for (out, ex) in pairs {
        stats.asof_right_rows_examined += ex;
        outputs.push(out);
    }
    // Column-opened evidence for the right side (disk snapshots).
    for part in &snapshots {
        for name in part.opened_columns() {
            if !stats.columns_opened.contains(&name) {
                stats.columns_opened.push(name);
            }
        }
    }
    Some(finalize_task_outputs(
        plan,
        outputs,
        mode,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    ))
}
