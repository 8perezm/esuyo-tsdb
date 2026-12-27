use super::*;

/// One column of a materialised relation (join / derived input).
/// Long/float/timestamp/symbol use storage sentinels for NULL so rows
/// move as typed slices; bool/text (only ever produced by
/// materialisation, never by storage scans) use `Option` vectors.
/// Symbol ids always index the query's dictionary snapshot: derived
/// symbol outputs arrive as text values and are stored as text.
#[derive(Clone)]
pub(super) enum RelCol {
    Bool(Vec<Option<bool>>),
    Long(Vec<i64>),
    Float(Vec<f64>),
    Symbol(Vec<u32>),
    Timestamp(Vec<i64>),
    Text(Vec<Option<String>>),
    Numeric(Vec<Option<Decimal>>),
    Uuid(Vec<Option<crate::uuid::Uuid>>),
    /// Typed intervals (#282): materialised INTERVAL results keep
    /// their `(months, days, ns)` triple instead of travelling as
    /// PostgreSQL text, so grouping/distinct/set-op/join/order
    /// identity can use the normalised total.
    Interval(Vec<Option<crate::sql::tz::PgInterval>>),
}

impl RelCol {
    /// Empty column (for building up by appends).
    pub(super) fn empty_like(ty: SqlType) -> RelCol {
        match ty {
            SqlType::Bool => RelCol::Bool(Vec::new()),
            // Materialised relations carry Short/Int widened to Long
            // and Real widened to Float (sentinel-mapped); the declared
            // SqlType converts back at result time.
            SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null => {
                RelCol::Long(Vec::new())
            }
            SqlType::Real | SqlType::Float => RelCol::Float(Vec::new()),
            SqlType::Symbol => RelCol::Symbol(Vec::new()),
            SqlType::Timestamp | SqlType::Date | SqlType::Time | SqlType::TimestampTz => {
                RelCol::Timestamp(Vec::new())
            }
            SqlType::Interval => RelCol::Interval(Vec::new()),
            SqlType::Text
            | SqlType::TypedText(_, _)
            | SqlType::Json
            | SqlType::Jsonb
            | SqlType::Array(_) => RelCol::Text(Vec::new()),
            SqlType::Numeric(_) => RelCol::Numeric(Vec::new()),
            SqlType::Uuid => RelCol::Uuid(Vec::new()),
        }
    }

    /// Append `count` NULLs.
    pub(super) fn extend_nulls(&mut self, count: usize) {
        match self {
            RelCol::Bool(v) => v.resize(v.len() + count, None),
            RelCol::Long(v) => v.resize(v.len() + count, LONG_NULL),
            RelCol::Float(v) => v.resize(v.len() + count, f64::NAN),
            RelCol::Symbol(v) => v.resize(v.len() + count, SYMBOL_NULL),
            RelCol::Timestamp(v) => v.resize(v.len() + count, i64::MIN),
            RelCol::Text(v) => v.resize(v.len() + count, None),
            RelCol::Numeric(v) => v.resize(v.len() + count, None),
            RelCol::Uuid(v) => v.resize(v.len() + count, None),
            RelCol::Interval(v) => v.resize(v.len() + count, None),
        }
    }

    /// Gather rows by optional indexes (`None` yields NULL).
    pub(super) fn gather(&self, idxs: &[Option<usize>]) -> RelCol {
        match self {
            RelCol::Bool(v) => RelCol::Bool(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).copied().flatten()))
                    .collect(),
            ),
            RelCol::Long(v) => RelCol::Long(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).copied()).unwrap_or(LONG_NULL))
                    .collect(),
            ),
            RelCol::Float(v) => RelCol::Float(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).copied()).unwrap_or(f64::NAN))
                    .collect(),
            ),
            RelCol::Symbol(v) => RelCol::Symbol(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).copied()).unwrap_or(SYMBOL_NULL))
                    .collect(),
            ),
            RelCol::Timestamp(v) => RelCol::Timestamp(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).copied()).unwrap_or(i64::MIN))
                    .collect(),
            ),
            RelCol::Text(v) => RelCol::Text(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).and_then(|x| x.as_ref().cloned())))
                    .collect(),
            ),
            RelCol::Numeric(v) => RelCol::Numeric(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).cloned().flatten()))
                    .collect(),
            ),
            RelCol::Uuid(v) => RelCol::Uuid(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).copied().flatten()))
                    .collect(),
            ),
            RelCol::Interval(v) => RelCol::Interval(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).copied().flatten()))
                    .collect(),
            ),
        }
    }
}

/// Split pushed `WHERE` conjuncts (over a join's output positions)
/// into left-side predicates (left output positions), right-side
/// predicates (remapped to right output positions) and post-join
/// predicates. Mixed predicates and, for `LEFT JOIN`, right-side
/// predicates are never pushed below the join. Shared by the
/// materialised executor and the streaming join pipeline.
pub(super) fn split_join_where(
    preds: &[Expr],
    lwidth: usize,
    join_type: JoinType,
    right_keep: &[usize],
    output_len: usize,
) -> (Vec<Expr>, Vec<Expr>, Vec<Expr>) {
    let mut left_preds: Vec<Expr> = Vec::new();
    let mut right_preds: Vec<Expr> = Vec::new();
    let mut post_preds: Vec<Expr> = Vec::new();
    let mut right_remap: Vec<Option<usize>> = vec![None; output_len];
    for (rank, &rpos) in right_keep.iter().enumerate() {
        if lwidth + rank < right_remap.len() {
            right_remap[lwidth + rank] = Some(rpos);
        }
    }
    for pred in preds {
        let cols = expr_column_set(pred);
        if cols.is_empty() {
            post_preds.push(pred.clone());
        } else if cols.iter().all(|&c| c < lwidth) {
            left_preds.push(pred.clone());
        } else if cols.iter().all(|&c| c >= lwidth) {
            if join_type == JoinType::Left
                || join_type == JoinType::Asof
                || join_type == JoinType::Splice
            {
                post_preds.push(pred.clone());
            } else {
                right_preds.push(remap_expr_columns(pred, &right_remap));
            }
        } else {
            post_preds.push(pred.clone());
        }
    }
    (left_preds, right_preds, post_preds)
}

/// Hashable typed join key (never a per-row `Value` on the probe path).
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) enum JoinKey {
    I(i64),
    /// `f64_key_word` bits (NaN already treated as NULL).
    F(u64),
    B(bool),
    /// Raw symbol dictionary index (shared query snapshot only).
    S(u32),
    /// Resolved text (cross-dictionary symbol/text joins).
    T(String),
    /// Canonical exact decimal (`Decimal::canonical_key`), so NUMERIC
    /// equality is by value (`1.5 == 1.50`) and never through `f64`.
    N(String),
    /// UUID/GUID (16 bytes; hashed to a word for join probing).
    Uuid(crate::uuid::Uuid),
    /// Normalised interval total in nanoseconds (#282): equal
    /// PostgreSQL intervals share a join key.
    Interval(i128),
}

/// Coalesce one merged USING column: rows with no left side take
/// the right side's value (PostgreSQL `COALESCE(l, r)` semantics
/// for the merged column of RIGHT/FULL joins).
fn coalesce_using_column(
    out: &mut RelCol,
    right_col: &RelCol,
    pairs: &[(Option<usize>, Option<usize>)],
    dict: &SymSnapshot,
) {
    let from_right = |i: usize, pairs: &[(Option<usize>, Option<usize>)]| -> Option<usize> {
        match pairs.get(i) {
            Some((None, r)) => *r,
            _ => None,
        }
    };
    match (out, right_col) {
        (RelCol::Bool(l), RelCol::Bool(r)) => {
            for (i, slot) in l.iter_mut().enumerate() {
                if let Some(ri) = from_right(i, pairs) {
                    *slot = r.get(ri).copied().flatten();
                }
            }
        }
        (RelCol::Long(l), RelCol::Long(r)) => {
            for (i, slot) in l.iter_mut().enumerate() {
                if let Some(ri) = from_right(i, pairs) {
                    *slot = r.get(ri).copied().unwrap_or(LONG_NULL);
                }
            }
        }
        (RelCol::Float(l), RelCol::Float(r)) => {
            for (i, slot) in l.iter_mut().enumerate() {
                if let Some(ri) = from_right(i, pairs) {
                    *slot = r.get(ri).copied().unwrap_or(f64::NAN);
                }
            }
        }
        (RelCol::Symbol(l), RelCol::Symbol(r)) => {
            for (i, slot) in l.iter_mut().enumerate() {
                if let Some(ri) = from_right(i, pairs) {
                    *slot = r.get(ri).copied().unwrap_or(SYMBOL_NULL);
                }
            }
        }
        (RelCol::Symbol(l), RelCol::Text(r)) => {
            for (i, slot) in l.iter_mut().enumerate() {
                if let Some(ri) = from_right(i, pairs) {
                    *slot = r
                        .get(ri)
                        .and_then(|o| o.as_deref())
                        .and_then(|s| dict.resolve(s))
                        .unwrap_or(SYMBOL_NULL);
                }
            }
        }
        (RelCol::Text(l), RelCol::Text(r)) => {
            for (i, slot) in l.iter_mut().enumerate() {
                if let Some(ri) = from_right(i, pairs) {
                    *slot = r.get(ri).cloned().flatten();
                }
            }
        }
        (RelCol::Text(l), RelCol::Symbol(r)) => {
            for (i, slot) in l.iter_mut().enumerate() {
                if let Some(ri) = from_right(i, pairs) {
                    *slot = r
                        .get(ri)
                        .copied()
                        .filter(|id| *id != SYMBOL_NULL)
                        .and_then(|id| dict.get(id));
                }
            }
        }
        (RelCol::Timestamp(l), RelCol::Timestamp(r)) => {
            for (i, slot) in l.iter_mut().enumerate() {
                if let Some(ri) = from_right(i, pairs) {
                    *slot = r.get(ri).copied().unwrap_or(i64::MIN);
                }
            }
        }
        (RelCol::Numeric(l), RelCol::Numeric(r)) => {
            for (i, slot) in l.iter_mut().enumerate() {
                if let Some(ri) = from_right(i, pairs) {
                    *slot = r.get(ri).cloned().flatten();
                }
            }
        }
        (RelCol::Uuid(l), RelCol::Uuid(r)) => {
            for (i, slot) in l.iter_mut().enumerate() {
                if let Some(ri) = from_right(i, pairs) {
                    *slot = r.get(ri).copied().flatten();
                }
            }
        }
        (RelCol::Interval(l), RelCol::Interval(r)) => {
            for (i, slot) in l.iter_mut().enumerate() {
                if let Some(ri) = from_right(i, pairs) {
                    *slot = r.get(ri).copied().flatten();
                }
            }
        }
        _ => {}
    }
}

/// Build the join output relation from matched pairs (`None` side =
/// unmatched row of the preserved side, NULL-filled). `using_pairs`
/// holds `(left_pos, right_pos)` merged columns to coalesce.
fn build_join_output(
    left: &Relation,
    right: &Relation,
    pairs: &[(Option<usize>, Option<usize>)],
    right_keep: &[usize],
    using_pairs: &[(usize, usize)],
    dict: &SymSnapshot,
) -> Relation {
    let lidx: Vec<Option<usize>> = pairs.iter().map(|&(l, _)| l).collect();
    let ridx: Vec<Option<usize>> = pairs.iter().map(|&(_, r)| r).collect();
    let mut cols: Vec<RelCol> = left.cols.iter().map(|c| c.gather(&lidx)).collect();
    for &rp in right_keep {
        if let Some(c) = right.cols.get(rp) {
            cols.push(c.gather(&ridx));
        }
    }
    for &(lpos, rpos) in using_pairs {
        if let (Some(out_col), Some(rcol)) = (cols.get_mut(lpos), right.cols.get(rpos)) {
            coalesce_using_column(out_col, rcol, pairs, dict);
        }
    }
    Relation {
        len: pairs.len(),
        cols,
    }
}

/// Classify a join condition into equi-key pairs `(left_expr,
/// right_expr)` (right exprs remapped to right-side positions) plus
/// residual temp-schema (`left ++ right`) conjuncts. Shared by the
/// materialised executor and the streaming join pipeline so both see
/// identical semantics.
/// Join classification result: equi-conjuncts `(left, right)` plus
/// residual `ON` conjuncts.
type ClassifiedJoin = (Vec<(Expr, Expr)>, Vec<Expr>);

fn classify_join(
    left_out: &[CombinedColumn],
    right_out: &[CombinedColumn],
    on: Option<&Expr>,
    using: &[String],
) -> Result<ClassifiedJoin> {
    let lwidth = left_out.len();
    let rwidth = right_out.len();
    let mut equi: Vec<(Expr, Expr)> = Vec::new();
    let mut residual: Vec<Expr> = Vec::new();
    if !using.is_empty() {
        for name in using {
            let lpos = left_out
                .iter()
                .position(|c| name_eq(&c.name, name))
                .ok_or_else(|| Error::TypeError(format!("USING column {name:?} missing")))?;
            let rpos = right_out
                .iter()
                .position(|c| name_eq(&c.name, name))
                .ok_or_else(|| Error::TypeError(format!("USING column {name:?} missing")))?;
            equi.push((
                Expr::Column {
                    idx: lpos,
                    name: left_out[lpos].name.clone(),
                    ty: left_out[lpos].ty,
                },
                Expr::Column {
                    idx: rpos,
                    name: right_out[rpos].name.clone(),
                    ty: right_out[rpos].ty,
                },
            ));
        }
    } else if let Some(on_expr) = on {
        let mut conjuncts: Vec<&Expr> = Vec::new();
        collect_conjuncts(on_expr, &mut conjuncts);
        // Right-side remap: temp idx >= lwidth -> right position.
        let mut rmap: Vec<Option<usize>> = vec![None; lwidth + rwidth];
        for i in 0..rwidth {
            rmap[lwidth + i] = Some(i);
        }
        for conj in conjuncts {
            let mut handled = false;
            if let Expr::Binary {
                op: BinaryOp::Eq,
                left: a,
                right: b,
                ..
            } = conj
            {
                let ca = expr_column_set(a);
                let cb = expr_column_set(b);
                let a_left = !ca.is_empty() && ca.iter().all(|&c| c < lwidth);
                let b_right = !cb.is_empty() && cb.iter().all(|&c| c >= lwidth);
                let a_right = !ca.is_empty() && ca.iter().all(|&c| c >= lwidth);
                let b_left = !cb.is_empty() && cb.iter().all(|&c| c < lwidth);
                if a_left && b_right {
                    equi.push((a.as_ref().clone(), remap_expr_columns(b, &rmap)));
                    handled = true;
                } else if a_right && b_left {
                    equi.push((b.as_ref().clone(), remap_expr_columns(a, &rmap)));
                    handled = true;
                }
            }
            if !handled {
                residual.push(conj.clone());
            }
        }
    }
    Ok((equi, residual))
}

/// Execute one binary join over materialised sides. INNER/CROSS hash
/// joins build on the smaller side and probe in parallel (rayon);
/// LEFT JOIN probes the preserved left side. Non-equi `ON` falls back
/// to a generic nested loop over candidate pairs (exotic only).
#[allow(clippy::type_complexity)]
pub(super) fn execute_join(
    left: &Relation,
    right: &Relation,
    left_out: &[CombinedColumn],
    right_out: &[CombinedColumn],
    join_type: JoinType,
    on: Option<&Expr>,
    using: &[String],
    right_keep: &[usize],
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Relation> {
    check_token(cancel)?;
    // --- classify: equi keys (+ residual), nested loop, or cross ----
    let (equi, residual) = classify_join(left_out, right_out, on, using)?;

    let mut out_pairs: Vec<(Option<usize>, Option<usize>)> = Vec::new();

    if !equi.is_empty() {
        // ---- hash join ---------------------------------------------
        let modes: Vec<KeyMode> = equi
            .iter()
            .map(|(le, re)| match (le, re) {
                (Expr::Column { idx: li, .. }, Expr::Column { idx: ri, .. }) => {
                    match (left.cols.get(*li), right.cols.get(*ri)) {
                        (Some(lc), Some(rc)) => key_mode_for_cols(lc, rc),
                        _ => key_mode_for_tys(le.ty(), re.ty()),
                    }
                }
                _ => key_mode_for_tys(le.ty(), re.ty()),
            })
            .collect();
        let lexprs: Vec<Expr> = equi.iter().map(|(l, _)| l.clone()).collect();
        let rexprs: Vec<Expr> = equi.iter().map(|(_, r)| r.clone()).collect();
        let left_keys = extract_side_keys(left, &lexprs, &modes, dict, now_ns, cancel)?;
        let right_keys = extract_side_keys(right, &rexprs, &modes, dict, now_ns, cancel)?;

        // RIGHT/FULL probe the right (preserved) side: build on the
        // left so probe-major order walks right rows and unmatched
        // left rows can be appended for FULL.
        let build_right = join_type == JoinType::Left
            || (join_type != JoinType::Right
                && join_type != JoinType::Full
                && right.len <= left.len);
        let (build_keys, probe_keys): (&[Option<Vec<JoinKey>>], &[Option<Vec<JoinKey>>]) =
            if build_right {
                (&right_keys, &left_keys)
            } else {
                (&left_keys, &right_keys)
            };
        let mut index: std::collections::HashMap<Vec<JoinKey>, Vec<usize>> =
            std::collections::HashMap::new();
        for (row, key) in build_keys.iter().enumerate() {
            if row & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            if let Some(k) = key {
                index.entry(k.clone()).or_default().push(row);
            }
        }
        // Parallel probe (rayon); collect preserves probe order.
        // The closure cannot fail, so on cancel it yields empty
        // matches; the check right after the collect surfaces the
        // cancellation instead of using partial probe results.
        let per_probe: Vec<Vec<usize>> = probe_keys
            .par_iter()
            .map(|key| {
                if cancel.is_some_and(|t| t.is_cancelled()) {
                    return Vec::new();
                }
                match key {
                    Some(k) => index.get(k).cloned().unwrap_or_default(),
                    None => Vec::new(),
                }
            })
            .collect();
        check_token(cancel)?;
        // Candidate pairs normalized to (left, right), probe-major.
        let mut flat: Vec<(usize, usize, usize)> = Vec::new(); // (probe, l, r)
        for (probe, rows) in per_probe.iter().enumerate() {
            if probe & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            for &b in rows {
                flat.push(if build_right {
                    (probe, probe, b)
                } else {
                    (probe, b, probe)
                });
            }
        }
        // Residual filter over candidate pairs (temp schema).
        let kept_flat: Vec<(usize, usize, usize)> = if residual.is_empty() {
            flat
        } else {
            let cand: Vec<(usize, usize)> = flat.iter().map(|&(_, l, r)| (l, r)).collect();
            let temp = pair_relation(left, right, &cand);
            let mut mask = vec![true; cand.len()];
            for res in &residual {
                let m = eval_mask_relation(&temp, res, dict, now_ns, cancel)?;
                for (i, &k) in m.iter().enumerate() {
                    if !k {
                        mask[i] = false;
                    }
                }
            }
            flat.into_iter()
                .zip(mask)
                .filter(|(_, k)| *k)
                .map(|(t, _)| t)
                .collect()
        };
        if join_type == JoinType::Left {
            // Probe side is the preserved left side (probe == l); the
            // flat list is probe-major, i.e. ordered by l.
            let mut cursor = 0;
            for l in 0..left.len {
                if l & (CHUNK_ROWS - 1) == 0 {
                    check_token(cancel)?;
                }
                let mut any = false;
                while cursor < kept_flat.len() && kept_flat[cursor].1 == l {
                    out_pairs.push((Some(l), Some(kept_flat[cursor].2)));
                    any = true;
                    cursor += 1;
                }
                if !any {
                    out_pairs.push((Some(l), None));
                }
            }
        } else if join_type == JoinType::Right || join_type == JoinType::Full {
            // Probe side is the preserved right side (probe == r).
            let mut matched_left = vec![false; left.len];
            let mut cursor = 0;
            for r in 0..right.len {
                if r & (CHUNK_ROWS - 1) == 0 {
                    check_token(cancel)?;
                }
                let mut any = false;
                while cursor < kept_flat.len() && kept_flat[cursor].2 == r {
                    let l = kept_flat[cursor].1;
                    matched_left[l] = true;
                    out_pairs.push((Some(l), Some(r)));
                    any = true;
                    cursor += 1;
                }
                if !any {
                    out_pairs.push((None, Some(r)));
                }
            }
            if join_type == JoinType::Full {
                for (l, &matched) in matched_left.iter().enumerate() {
                    if !matched {
                        out_pairs.push((Some(l), None));
                    }
                }
            }
        } else {
            out_pairs = kept_flat
                .into_iter()
                .map(|(_, l, r)| (Some(l), Some(r)))
                .collect();
        }
    } else if on.is_some()
        || join_type == JoinType::Left
        || join_type == JoinType::Right
        || join_type == JoinType::Full
    {
        // ---- nested-loop fallback (non-equi ON / bare LEFT JOIN) ----
        // Generic fallback: cartesian candidates filtered by ON over a
        // gathered pair relation. Correct for exotic conditions; the
        // equi/hash path above covers the common cases.
        let mut cand: Vec<(usize, usize)> = Vec::new();
        for l in 0..left.len {
            if l & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            for r in 0..right.len {
                if r & (CHUNK_ROWS - 1) == 0 {
                    check_token(cancel)?;
                }
                cand.push((l, r));
            }
        }
        let kept: Vec<(usize, usize)> = match on {
            Some(on_expr) => {
                let temp = pair_relation(left, right, &cand);
                let mask = eval_mask_relation(&temp, on_expr, dict, now_ns, cancel)?;
                cand.into_iter()
                    .zip(mask)
                    .filter(|(_, k)| *k)
                    .map(|(p, _)| p)
                    .collect()
            }
            None => cand,
        };
        // `kept` is l-major (cartesian order filtered by ON).
        match join_type {
            JoinType::Right | JoinType::Full => {
                let mut by_right: Vec<Vec<usize>> = vec![Vec::new(); right.len];
                let mut matched_left = vec![false; left.len];
                for &(l, r) in &kept {
                    by_right[r].push(l);
                    matched_left[l] = true;
                }
                if join_type == JoinType::Full {
                    // Matched pairs first (l-major, as kept), then
                    // unmatched rows from both sides.
                    for &(l, r) in &kept {
                        out_pairs.push((Some(l), Some(r)));
                    }
                    for (l, &m) in matched_left.iter().enumerate() {
                        if !m {
                            out_pairs.push((Some(l), None));
                        }
                    }
                    for (r, ls) in by_right.iter().enumerate() {
                        if ls.is_empty() {
                            out_pairs.push((None, Some(r)));
                        }
                    }
                } else {
                    for (r, ls) in by_right.iter().enumerate() {
                        if ls.is_empty() {
                            out_pairs.push((None, Some(r)));
                        } else {
                            for &l in ls {
                                out_pairs.push((Some(l), Some(r)));
                            }
                        }
                    }
                }
            }
            _ => {
                let mut cursor = 0;
                for l in 0..left.len {
                    let mut any = false;
                    while cursor < kept.len() && kept[cursor].0 == l {
                        out_pairs.push((Some(l), Some(kept[cursor].1)));
                        any = true;
                        cursor += 1;
                    }
                    if join_type == JoinType::Left && !any {
                        out_pairs.push((Some(l), None));
                    }
                }
            }
        }
    } else {
        // ---- cross join ---------------------------------------------
        for l in 0..left.len {
            if l & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            for r in 0..right.len {
                if r & (CHUNK_ROWS - 1) == 0 {
                    check_token(cancel)?;
                }
                out_pairs.push((Some(l), Some(r)));
            }
        }
    }

    let using_pairs: Vec<(usize, usize)> = using
        .iter()
        .filter_map(|name| {
            let lpos = left_out.iter().position(|c| name_eq(&c.name, name))?;
            let rpos = right_out.iter().position(|c| name_eq(&c.name, name))?;
            Some((lpos, rpos))
        })
        .collect();
    Ok(build_join_output(
        left,
        right,
        &out_pairs,
        right_keep,
        &using_pairs,
        dict,
    ))
}

fn stream_key_mode(probe_ty: SqlType, build_col: &RelCol) -> Option<KeyMode> {
    // F3 guard: only the modes listed here can reach the streaming
    // probe path. NUMERIC keys (`SqlType::Numeric(_)` probe side or
    // `RelCol::Numeric(_)` build side) match no arm and return None,
    // so the join falls back to the fully materialised executor
    // (which handles NUMERIC equality with exact decimals). Keeping
    // this refusal here — and having no numeric `KeyMode` variant — is
    // what makes `probe_col_for`'s lack of a `ColumnSlice::Numeric*`
    // arm unreachable rather than a silent row drop.
    Some(match (probe_ty, build_col) {
        (SqlType::Symbol, RelCol::Symbol(_)) => KeyMode::SymRaw,
        (SqlType::Symbol | SqlType::Text | SqlType::TypedText(_, _), RelCol::Text(_)) => {
            KeyMode::Str
        }
        (SqlType::Bool, RelCol::Bool(_)) => KeyMode::BoolK,
        (SqlType::Float, RelCol::Float(_)) => KeyMode::F64,
        (SqlType::Long | SqlType::Timestamp, RelCol::Long(_) | RelCol::Timestamp(_)) => {
            KeyMode::I64
        }
        (SqlType::Long | SqlType::Timestamp, RelCol::Float(_)) => KeyMode::F64,
        (SqlType::Float, RelCol::Long(_) | RelCol::Timestamp(_)) => KeyMode::F64,
        (SqlType::Uuid, RelCol::Uuid(_)) => KeyMode::Uuid,
        _ => return None,
    })
}

/// One streaming-probe chunk task: pushed probe predicates → hash
/// probe → residual filter → LEFT fill → gathered combined chunk →
/// existing runners.
fn stream_join_task(
    source: &PartitionSource<'_>,
    schema: &[ColumnDef],
    range: std::ops::Range<usize>,
    plan: &SelectPlan,
    agg_mode: AggMode,
    probe_open: &[usize],
    probe_preds: &[Expr],
    keys: &[StreamKey],
    build_rel: &Relation,
    build_table: &BuildTable,
    combined_src: &[SideSrc],
    combined_types: &[SqlType],
    referenced: &[usize],
    temp_src: &[SideSrc],
    temp_types: &[SqlType],
    residual: &[Expr],
    residual_cols: &[usize],
    is_left_join: bool,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Result<TaskOutput> {
    let mut slices: Vec<Option<ChunkCol<'_>>> = (0..schema.len()).map(|_| None).collect();
    for &idx in probe_open {
        if idx < schema.len() {
            let slice = sub_slice(source.column_slice(schema, idx)?, range.clone());
            slices[idx] = Some(ChunkCol::Storage(slice));
        }
    }
    let probe_chunk = ChunkView {
        slices,
        len: range.end.saturating_sub(range.start),
        deleted: source.deleted_state().cloned(),
        base_row: range.start,
        dict,
        now_ns,
    };

    // Pushed probe-side predicates (also re-evaluated as part of the
    // full WHERE over the gathered chunk; safe per pushdown rules).
    let mut kept: Vec<u32> = Vec::with_capacity(probe_chunk.len);
    if probe_preds.is_empty() {
        kept.extend(0..probe_chunk.len as u32);
    } else {
        let mut mask = vec![true; probe_chunk.len];
        for pred in probe_preds {
            let tri = eval_tri(pred, &probe_chunk)?;
            for (i, t) in tri.iter().enumerate() {
                if *t != 1 {
                    mask[i] = false;
                }
            }
        }
        for (i, &k) in mask.iter().enumerate() {
            if k {
                kept.push(i as u32);
            }
        }
    }
    // Tombstoned probe rows are invisible to the join (§10.2 JOIN
    // leaf row): drop them from `kept` before probing/gathering, in
    // both the pushed-predicate and the all-rows cases above.
    if let Some(state) = source.deleted_state() {
        kept.retain(|&local| !state.is_deleted(range.start + local as usize));
    }

    // Hash probe: (kept-probe index, build row) pairs, probe-major,
    // build rows in insertion order per key.
    let probe_cols: Vec<ProbeCol<'_>> = keys
        .iter()
        .map(|k| probe_col_for(&probe_chunk, k.probe_leaf, k.mode))
        .collect();
    let mut pairs: Vec<(u32, u32)> = Vec::new();
    let mut words: Vec<u64> = vec![0; keys.len()];
    let mut probe_strs: Vec<Option<&str>> = vec![None; keys.len()];
    for (ki, &pos) in kept.iter().enumerate() {
        let pos = pos as usize;
        let mut ok = true;
        for (i, pc) in probe_cols.iter().enumerate() {
            match pc.word(pos, dict) {
                Some(w) => words[i] = w,
                None => {
                    ok = false;
                    break;
                }
            }
            if keys[i].mode == KeyMode::Str {
                probe_strs[i] = pc.str_at(pos, dict);
                if probe_strs[i].is_none() {
                    ok = false;
                    break;
                }
            }
        }
        if !ok {
            continue;
        }
        let (head, exact) = build_table.head_for_words(&words);
        if let Some(mut row) = head {
            loop {
                let r = row as usize;
                let good = exact
                    || (0..keys.len()).all(|i| {
                        let k = &keys[i];
                        let base = r * build_table.nkeys + i;
                        build_table.build_words[base] == words[i]
                            && (k.mode != KeyMode::Str
                                || rel_key_str(&build_rel.cols[k.build_pos], r, dict)
                                    == probe_strs[i])
                    });
                if good {
                    pairs.push((ki as u32, row as u32));
                }
                row = build_table.next[r];
                if row < 0 {
                    break;
                }
            }
        }
    }

    // Residual conjuncts over a gathered temp-schema (`left ++ right`)
    // candidate chunk.
    if !residual.is_empty() && !pairs.is_empty() {
        let probe_identity = probe_preds.is_empty()
            && kept.iter().enumerate().all(|(i, &p)| p as usize == i)
            && pairs
                .iter()
                .enumerate()
                .all(|(i, &(ki, _))| ki as usize == i);
        let temp_gathered = gather_for_sources(
            temp_src,
            temp_types,
            residual_cols,
            &probe_chunk,
            &kept,
            &pairs,
            probe_identity,
            build_rel,
        );
        let temp_chunk =
            chunk_from_gathered(&temp_gathered, residual_cols, pairs.len(), dict, now_ns);
        let mut mask = vec![true; pairs.len()];
        for res in residual {
            let tri = eval_tri(res, &temp_chunk)?;
            for (i, t) in tri.iter().enumerate() {
                if *t != 1 {
                    mask[i] = false;
                }
            }
        }
        let mut kept_pairs: Vec<(u32, u32)> = Vec::with_capacity(pairs.len());
        for (p, &k) in pairs.iter().zip(mask.iter()) {
            if k {
                kept_pairs.push(*p);
            }
        }
        pairs = kept_pairs;
    }

    // LEFT JOIN: preserved probe rows with no surviving match get one
    // NULL-extended pair.
    let pairs: Vec<(u32, u32)> = if is_left_join {
        let mut out: Vec<(u32, u32)> = Vec::with_capacity(pairs.len() + kept.len());
        let mut cur = 0usize;
        for ki in 0..kept.len() {
            let start = cur;
            while cur < pairs.len() && pairs[cur].0 == ki as u32 {
                cur += 1;
            }
            if start == cur {
                out.push((ki as u32, NO_BUILD_ROW));
            } else {
                out.extend_from_slice(&pairs[start..cur]);
            }
        }
        out
    } else {
        pairs
    };

    if pairs.is_empty() {
        // Empty gathered chunk: return the same empty partials the
        // runners would, without depending on len-0 kernel paths.
        return Ok(match (plan.is_aggregate, agg_mode) {
            (true, AggMode::Typed) => {
                if plan.group_by.is_empty() {
                    TaskOutput::Typed(TypedChunk {
                        metas: vec![TypedGroupMeta {
                            rep: GroupKey::Empty,
                            key_values: Vec::new(),
                        }],
                        accs: plan.aggregates.iter().map(fresh_acc).collect(),
                        dense_slots: None,
                        text_part: None,
                        dense_present: Vec::new(),
                    })
                } else {
                    TaskOutput::Typed(TypedChunk {
                        metas: Vec::new(),
                        accs: Vec::new(),
                        dense_slots: None,
                        text_part: None,
                        dense_present: Vec::new(),
                    })
                }
            }
            (true, AggMode::Generic) => TaskOutput::Agg(AggChunk::default()),
            (false, _) => TaskOutput::Rows(Vec::new()),
        });
    }

    let probe_identity = probe_preds.is_empty()
        && kept.iter().enumerate().all(|(i, &p)| p as usize == i)
        && pairs
            .iter()
            .enumerate()
            .all(|(i, &(ki, _))| ki as usize == i);
    let gathered = gather_for_sources(
        combined_src,
        combined_types,
        referenced,
        &probe_chunk,
        &kept,
        &pairs,
        probe_identity,
        build_rel,
    );
    let chunk = chunk_from_gathered(&gathered, referenced, pairs.len(), dict, now_ns);
    if plan.is_aggregate {
        // Join output rows carry no designated timestamp: first/last
        // keep storage (join-output) order.
        let fl = FlOrd::none();
        Ok(match agg_mode {
            AggMode::Typed => TaskOutput::Typed(run_agg_chunk_typed(plan, &chunk, &fl)?),
            AggMode::Generic => TaskOutput::Agg(run_agg_chunk(plan, &chunk, &fl)?),
        })
    } else {
        Ok(TaskOutput::Rows(run_row_chunk(plan, &chunk)?))
    }
}

/// `SPLICE JOIN` (full as-of join): every row of both sides, each
/// paired with the latest row of the other side at or before it
/// (equal keys, greatest designated timestamp `<=` its own; the
/// last such row in storage order wins ties), NULL-extended when
/// there is none (including before the first counterpart and for
/// rows with a NULL key or NULL time). A pair produced from both
/// directions is emitted once. Output order without `ORDER BY`:
/// left-anchored rows in left input order, then right-anchored
/// rows whose pair was not already emitted, in right input order.
///
/// Implementation: one merge pass per key group over both inputs
/// sorted by (time, storage order) — no per-row search. Both
/// sides are materialised (column-pruned) with evaluated key/time
/// vectors, mirroring the materialised ASOF path; plain-column
/// symbol/timestamp keys take the typed fast path above. Pushed
/// predicates are applied after the join only (pushing a left
/// predicate below the splice would wrongly keep right-anchored
/// rows whose left counterpart the predicate filtered out).
#[allow(clippy::too_many_arguments)]
pub(super) fn execute_splice_join(
    engine: &crate::Engine,
    left: &SourcePlan,
    right: &SourcePlan,
    on: Option<&Expr>,
    tolerance_ns: Option<i64>,
    strict: bool,
    needed: &std::collections::HashSet<usize>,
    preds: &[Expr],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Relation> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    if strict {
        return Err(Error::Unsupported(
            "SPLICE JOIN does not take LT (strict) semantics".to_string(),
        ));
    }
    let left_out = source_output_columns(engine, left)?;
    let right_out = source_output_columns(engine, right)?;
    let lwidth = left_out.len();
    let rwidth = right_out.len();
    let decomp = decompose_asof(on, lwidth, &left_out, &right_out, false)?;
    if decomp.strict_op || decomp.following {
        return Err(Error::Unsupported(
            "SPLICE JOIN with a strict or following time comparison is not supported \
             (use ASOF JOIN / LT JOIN)"
                .to_string(),
        ));
    }
    if !decomp.residuals.is_empty() {
        return Err(Error::Unsupported(
            "SPLICE JOIN supports only equality keys in ON (residual conditions \
             are not supported)"
                .to_string(),
        ));
    }

    // Needed positions per side (+ key/time columns), as in ASOF.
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

    let left_rel = execute_source(engine, left, &left_needed, &[], dict, now_ns, stats)?;
    let right_rel = execute_source(engine, right, &right_needed, &[], dict, now_ns, stats)?;

    let plain_col = |e: &Expr| match e {
        Expr::Column { idx, .. } => Some(*idx),
        _ => None,
    };
    let nkeys = decomp.keys.len();
    // Fast path eligibility: plain time columns of timestamp/long
    // storage kind, and plain key columns of matching storage kind
    // on both sides.
    let times_fast = match (
        plain_col(&decomp.left_time),
        plain_col(&decomp.right_time).and_then(|i| i.checked_sub(lwidth)),
    ) {
        (Some(li), Some(ri)) if li < left_rel.cols.len() && ri < right_rel.cols.len() => {
            matches!(
                (&left_rel.cols[li], &right_rel.cols[ri]),
                (RelCol::Timestamp(_), RelCol::Timestamp(_))
                    | (RelCol::Long(_), RelCol::Long(_))
                    | (RelCol::Timestamp(_), RelCol::Long(_))
                    | (RelCol::Long(_), RelCol::Timestamp(_))
            )
        }
        _ => false,
    };
    let keys_fast = decomp.keys.iter().all(|(le, re)| {
        match (
            plain_col(le),
            plain_col(re).and_then(|i| i.checked_sub(lwidth)),
        ) {
            (Some(li), Some(ri)) if li < left_rel.cols.len() && ri < right_rel.cols.len() => {
                matches!(
                    (&left_rel.cols[li], &right_rel.cols[ri]),
                    (RelCol::Symbol(_), RelCol::Symbol(_))
                        | (RelCol::Long(_), RelCol::Long(_))
                        | (RelCol::Timestamp(_), RelCol::Timestamp(_))
                        | (RelCol::Bool(_), RelCol::Bool(_))
                        | (RelCol::Float(_), RelCol::Float(_))
                        | (RelCol::Text(_), RelCol::Text(_))
                        | (RelCol::Numeric(_), RelCol::Numeric(_))
                        | (RelCol::Uuid(_), RelCol::Uuid(_))
                )
            }
            _ => false,
        }
    });

    let (left_comp, right_comp, left_times, right_times): (
        Vec<KeyVal>,
        Vec<KeyVal>,
        Vec<i64>,
        Vec<i64>,
    ) = if times_fast && keys_fast {
        let li_time = plain_col(&decomp.left_time).expect("fast time");
        let ri_time = plain_col(&decomp.right_time)
            .and_then(|i| i.checked_sub(lwidth))
            .expect("fast time");
        let left_times: Vec<i64> = (0..left_rel.len)
            .map(|i| splice_fast_time(&left_rel.cols[li_time], i))
            .collect();
        let right_times: Vec<i64> = (0..right_rel.len)
            .map(|i| splice_fast_time(&right_rel.cols[ri_time], i))
            .collect();
        let mut left_comp = vec![KeyVal::Null; left_rel.len * nkeys];
        for (k, (le, _)) in decomp.keys.iter().enumerate() {
            let li = plain_col(le).expect("fast key");
            for i in 0..left_rel.len {
                left_comp[i * nkeys + k] = splice_fast_key_component(&left_rel.cols[li], i);
            }
        }
        let mut right_comp = vec![KeyVal::Null; right_rel.len * nkeys];
        for (k, (_, re)) in decomp.keys.iter().enumerate() {
            let ri = plain_col(re)
                .and_then(|i| i.checked_sub(lwidth))
                .expect("fast key");
            for j in 0..right_rel.len {
                right_comp[j * nkeys + k] = splice_fast_key_component(&right_rel.cols[ri], j);
            }
        }
        (left_comp, right_comp, left_times, right_times)
    } else {
        // Generic path: evaluate key/time expressions per row.
        let right_local = |e: &Expr| -> Expr {
            let right_map: Vec<Option<usize>> = (0..lwidth + rwidth)
                .map(|i| if i >= lwidth { Some(i - lwidth) } else { None })
                .collect();
            remap_expr_columns(e, &right_map)
        };
        let mut left_comp = vec![KeyVal::Null; left_rel.len * nkeys];
        for (k, (le, _)) in decomp.keys.iter().enumerate() {
            let vals = eval_over_relation(&left_rel, le, dict_ref, now_ns, stats.cancel_token())?;
            for (i, v) in vals.iter().enumerate() {
                left_comp[i * nkeys + k] = asof_key_val(v);
            }
        }
        let mut right_comp = vec![KeyVal::Null; right_rel.len * nkeys];
        for (k, (_, re)) in decomp.keys.iter().enumerate() {
            let local = right_local(re);
            let vals =
                eval_over_relation(&right_rel, &local, dict_ref, now_ns, stats.cancel_token())?;
            for (j, v) in vals.iter().enumerate() {
                right_comp[j * nkeys + k] = asof_key_val(v);
            }
        }
        let left_times: Vec<i64> = eval_over_relation(
            &left_rel,
            &decomp.left_time,
            dict_ref,
            now_ns,
            stats.cancel_token(),
        )?
        .iter()
        .map(|v| value_to_ts(v).unwrap_or(i64::MIN))
        .collect();
        let right_time_local = right_local(&decomp.right_time);
        let right_times: Vec<i64> = eval_over_relation(
            &right_rel,
            &right_time_local,
            dict_ref,
            now_ns,
            stats.cancel_token(),
        )?
        .iter()
        .map(|v| value_to_ts(v).unwrap_or(i64::MIN))
        .collect();
        (left_comp, right_comp, left_times, right_times)
    };

    // Group matchable rows (non-NULL time, no NULL key component)
    // by key. Unmatchable rows keep a NULL counterpart below.
    #[derive(Default)]
    struct SpliceGroup {
        l: Vec<usize>,
        r: Vec<usize>,
    }
    let mut groups: Vec<SpliceGroup>;
    if nkeys <= 1 {
        let mut map: HashMap<KeyVal, SpliceGroup> = HashMap::new();
        for i in 0..left_rel.len {
            if i & (CHUNK_ROWS - 1) == 0 {
                stats.check_cancel()?;
            }
            if left_times[i] == i64::MIN {
                continue;
            }
            let key = if nkeys == 1 {
                left_comp[i].clone()
            } else {
                KeyVal::Bool(true)
            };
            if key == KeyVal::Null {
                continue;
            }
            map.entry(key).or_default().l.push(i);
        }
        for j in 0..right_rel.len {
            if j & (CHUNK_ROWS - 1) == 0 {
                stats.check_cancel()?;
            }
            if right_times[j] == i64::MIN {
                continue;
            }
            let key = if nkeys == 1 {
                right_comp[j].clone()
            } else {
                KeyVal::Bool(true)
            };
            if key == KeyVal::Null {
                continue;
            }
            map.entry(key).or_default().r.push(j);
        }
        groups = map.into_values().collect();
    } else {
        let mut map: HashMap<Vec<KeyVal>, SpliceGroup> = HashMap::new();
        for i in 0..left_rel.len {
            if i & (CHUNK_ROWS - 1) == 0 {
                stats.check_cancel()?;
            }
            if left_times[i] == i64::MIN {
                continue;
            }
            let key: Vec<KeyVal> = left_comp[i * nkeys..(i + 1) * nkeys].to_vec();
            if key.contains(&KeyVal::Null) {
                continue;
            }
            map.entry(key).or_default().l.push(i);
        }
        for j in 0..right_rel.len {
            if j & (CHUNK_ROWS - 1) == 0 {
                stats.check_cancel()?;
            }
            if right_times[j] == i64::MIN {
                continue;
            }
            let key: Vec<KeyVal> = right_comp[j * nkeys..(j + 1) * nkeys].to_vec();
            if key.contains(&KeyVal::Null) {
                continue;
            }
            map.entry(key).or_default().r.push(j);
        }
        groups = map.into_values().collect();
    }

    // Sort each group by (time, storage order); ts-partitioned
    // storage usually arrives sorted already, so check first.
    for g in &mut groups {
        stats.check_cancel()?;
        if g.l.windows(2).any(|w| left_times[w[0]] > left_times[w[1]]) {
            let lt = &left_times;
            g.l.sort_by_key(|&i| lt[i]);
        }
        if g.r
            .windows(2)
            .any(|w| right_times[w[0]] > right_times[w[1]])
        {
            let rt = &right_times;
            g.r.sort_by_key(|&j| rt[j]);
        }
    }

    // Merge pass per group: at each distinct timestamp, every left
    // row pairs with the latest right at-or-before it (the last
    // right row at this timestamp when present, else the last
    // right row before it) and vice versa, subject to TOLERANCE.
    let mut l2r: Vec<Option<usize>> = vec![None; left_rel.len];
    let mut r2l: Vec<Option<usize>> = vec![None; right_rel.len];
    for g in &groups {
        let (mut a, mut b) = (0usize, 0usize);
        let mut last_l: Option<usize> = None;
        let mut last_r: Option<usize> = None;
        while a < g.l.len() || b < g.r.len() {
            let t = match (a < g.l.len(), b < g.r.len()) {
                (true, true) => left_times[g.l[a]].min(right_times[g.r[b]]),
                (true, false) => left_times[g.l[a]],
                (false, true) => right_times[g.r[b]],
                (false, false) => break,
            };
            let a0 = a;
            while a < g.l.len() && left_times[g.l[a]] == t {
                a += 1;
            }
            let b0 = b;
            while b < g.r.len() && right_times[g.r[b]] == t {
                b += 1;
            }
            let within = |other_t: i64| match tolerance_ns {
                None => true,
                Some(tol) => t - other_t <= tol,
            };
            let cur_r = if b > b0 { Some(g.r[b - 1]) } else { None };
            let r_for_left = match cur_r {
                Some(rj) if within(right_times[rj]) => Some(rj),
                _ => last_r.filter(|&rj| within(right_times[rj])),
            };
            let cur_l = if a > a0 { Some(g.l[a - 1]) } else { None };
            let l_for_right = match cur_l {
                Some(li) if within(left_times[li]) => Some(li),
                _ => last_l.filter(|&li| within(left_times[li])),
            };
            for &li in &g.l[a0..a] {
                l2r[li] = r_for_left;
            }
            for &rj in &g.r[b0..b] {
                r2l[rj] = l_for_right;
            }
            if a > a0 {
                last_l = Some(g.l[a - 1]);
            }
            if b > b0 {
                last_r = Some(g.r[b - 1]);
            }
        }
    }

    // Emit left-anchored rows in left order, then right-anchored
    // rows whose pair was not already emitted by the left side.
    let mut left_assign: Vec<Option<usize>> = Vec::with_capacity(left_rel.len + right_rel.len);
    let mut right_assign: Vec<Option<usize>> = Vec::with_capacity(left_rel.len + right_rel.len);
    for (i, &r) in l2r.iter().enumerate() {
        if i & (CHUNK_ROWS - 1) == 0 {
            stats.check_cancel()?;
        }
        left_assign.push(Some(i));
        right_assign.push(r);
    }
    for (j, &l) in r2l.iter().enumerate() {
        if j & (CHUNK_ROWS - 1) == 0 {
            stats.check_cancel()?;
        }
        let already = matches!(l, Some(i) if l2r.get(i).copied().flatten() == Some(j));
        if !already {
            left_assign.push(l);
            right_assign.push(Some(j));
        }
    }
    stats.materialised_join_rows += left_assign.len() as u64;

    let mut cols: Vec<RelCol> = left_rel
        .cols
        .iter()
        .map(|c| c.gather(&left_assign))
        .collect();
    cols.extend(right_rel.cols.iter().map(|c| c.gather(&right_assign)));
    let out = Relation {
        len: left_assign.len(),
        cols,
    };
    filter_relation(&out, preds, dict_ref, now_ns, stats.cancel_token())
}

/// Try the streaming join pipeline for a join `SELECT`. Returns
/// `None` when the shape is not covered (see the eligibility comment
/// above), in which case the caller uses the materialised executor.
pub(super) fn try_execute_join_streaming(
    engine: &crate::Engine,
    plan: &SelectPlan,
    preds: &[Expr],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Option<Result<ResultSet>> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let source = plan.source.as_ref()?;
    if source_contains_asof(source) {
        return None;
    }
    let SourcePlan::Join {
        left,
        right,
        join_type,
        on,
        using,
        output,
        ..
    } = source.as_ref()
    else {
        return None;
    };
    if *join_type == JoinType::Asof || *join_type == JoinType::Window {
        return None;
    }
    if *join_type == JoinType::Cross {
        return None;
    }
    let left_out = source_output_columns(engine, left).ok()?;
    let right_out = source_output_columns(engine, right).ok()?;
    let lwidth = left_out.len();
    let rwidth = right_out.len();
    let right_keep: Vec<usize> = (0..rwidth)
        .filter(|&rp| !using.iter().any(|u| name_eq(&right_out[rp].name, u)))
        .collect();

    let (equi, residual) = classify_join(&left_out, &right_out, on.as_ref(), using).ok()?;
    if equi.is_empty() {
        return None;
    }
    // Plain-column keys only on the streaming fast path; exotic key
    // expressions keep the materialised generic path.
    let mut left_keys: Vec<usize> = Vec::with_capacity(equi.len());
    let mut right_keys: Vec<usize> = Vec::with_capacity(equi.len());
    for (le, re) in &equi {
        match (le, re) {
            (Expr::Column { idx: li, .. }, Expr::Column { idx: ri, .. }) => {
                left_keys.push(*li);
                right_keys.push(*ri);
            }
            _ => return None,
        }
    }

    let table_name_of = |src: &SourcePlan| -> Option<String> {
        match src {
            SourcePlan::Table { name, .. } => Some(name.clone()),
            _ => None,
        }
    };
    let (probe_is_left, probe_name, build_source): (bool, String, &SourcePlan) = match join_type {
        JoinType::Left => {
            let n = table_name_of(left)?;
            (true, n, right.as_ref())
        }
        JoinType::Inner => match (table_name_of(left), table_name_of(right)) {
            (Some(ln), Some(rn)) => {
                let le = estimate_table_rows(engine, &ln)?;
                let re = estimate_table_rows(engine, &rn)?;
                if re > le {
                    (false, rn, left.as_ref())
                } else {
                    (true, ln, right.as_ref())
                }
            }
            (Some(ln), None) => (true, ln, right.as_ref()),
            (None, Some(rn)) => (false, rn, left.as_ref()),
            (None, None) => return None,
        },
        JoinType::Cross
        | JoinType::Asof
        | JoinType::Splice
        | JoinType::Window
        | JoinType::Right
        | JoinType::Full => return None,
    };

    let handle = engine.lookup_table(&probe_name).ok()?;
    // The streaming probe reads committed partitions only: with
    // staged rows anywhere in this session, decline to the
    // materialised join executor (which overlays both sides).
    if engine.explicit_tx_any_staged_current() {
        return None;
    }
    let schema: Vec<ColumnDef> = handle.schema().to_vec();

    // Combined (output) and temp (`left ++ right`) position → side maps.
    let side_src = |is_left: bool, side_pos: usize| -> SideSrc {
        if probe_is_left == is_left {
            SideSrc::Probe(side_pos)
        } else {
            SideSrc::Build(side_pos)
        }
    };
    let mut combined_src: Vec<SideSrc> = Vec::with_capacity(output.len());
    for pos in 0..output.len() {
        if pos < lwidth {
            combined_src.push(side_src(true, pos));
        } else {
            match right_keep.get(pos - lwidth) {
                Some(&rp) => combined_src.push(side_src(false, rp)),
                None => return None,
            }
        }
    }
    let combined_types: Vec<SqlType> = plan.columns.iter().map(|c| c.ty).collect();
    if combined_types.len() != output.len() {
        return None;
    }
    let mut temp_src: Vec<SideSrc> = Vec::with_capacity(lwidth + rwidth);
    for i in 0..lwidth {
        temp_src.push(side_src(true, i));
    }
    for i in 0..rwidth {
        temp_src.push(side_src(false, i));
    }
    let mut temp_types: Vec<SqlType> = left_out.iter().map(|c| c.ty).collect();
    temp_types.extend(right_out.iter().map(|c| c.ty));

    let mut stream_keys: Vec<StreamKey> = Vec::with_capacity(equi.len());
    for i in 0..equi.len() {
        let (probe_leaf, build_pos) = if probe_is_left {
            (left_keys[i], right_keys[i])
        } else {
            (right_keys[i], left_keys[i])
        };
        let probe_ty = schema.get(probe_leaf).map(SqlType::from_column_def)?;
        stream_keys.push(StreamKey {
            probe_leaf,
            build_pos,
            probe_ty,
            mode: KeyMode::I64, // resolved after build materialisation
        });
    }

    let (left_preds, right_preds, _post) =
        split_join_where(preds, lwidth, *join_type, &right_keep, output.len());
    let (probe_preds, build_preds) = if probe_is_left {
        (left_preds, right_preds)
    } else {
        (right_preds, left_preds)
    };

    let mut residual_cols_set: BTreeSet<usize> = BTreeSet::new();
    for r in &residual {
        residual_cols_set.extend(expr_column_set(r));
    }
    let residual_cols: Vec<usize> = residual_cols_set.iter().copied().collect();
    let referenced: Vec<usize> = plan.referenced_columns.iter().copied().collect();

    let mut build_needed: HashSet<usize> = HashSet::new();
    for k in &stream_keys {
        build_needed.insert(k.build_pos);
    }
    let mut probe_open: BTreeSet<usize> = BTreeSet::new();
    for k in &stream_keys {
        probe_open.insert(k.probe_leaf);
    }
    for &pos in &referenced {
        match combined_src.get(pos) {
            Some(SideSrc::Build(bp)) => {
                build_needed.insert(*bp);
            }
            Some(SideSrc::Probe(lp)) => {
                probe_open.insert(*lp);
            }
            None => return None,
        }
    }
    for &t in &residual_cols {
        match temp_src.get(t) {
            Some(SideSrc::Build(bp)) => {
                build_needed.insert(*bp);
            }
            Some(SideSrc::Probe(lp)) => {
                probe_open.insert(*lp);
            }
            None => return None,
        }
    }
    for p in &probe_preds {
        probe_open.extend(expr_column_set(p));
    }
    let probe_open: Vec<usize> = probe_open.iter().copied().collect();

    // Materialise + index the build side once.
    let build_rel = match execute_source(
        engine,
        build_source,
        &build_needed,
        &build_preds,
        dict,
        now_ns,
        stats,
    ) {
        Ok(r) => r,
        Err(e) => return Some(Err(e)),
    };
    for k in &mut stream_keys {
        let col = build_rel.cols.get(k.build_pos)?;
        k.mode = stream_key_mode(k.probe_ty, col)?;
    }
    if build_rel.len > i32::MAX as usize {
        return None;
    }
    let build_table =
        match BuildTable::build(&build_rel, &stream_keys, dict_ref, stats.cancel_token()) {
            Ok(t) => t,
            Err(e) => return Some(Err(e)),
        };

    // Probe-side partition pruning from pushed probe predicates
    // (leaf-schema indexes), mirroring `materialize_table`.
    let combined_probe_pred: Option<Expr> = if probe_preds.is_empty() {
        None
    } else {
        let mut acc = probe_preds[0].clone();
        for p in &probe_preds[1..] {
            acc = Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(acc),
                right: Box::new(p.clone()),
                ty: SqlType::Bool,
            };
        }
        Some(acc)
    };
    let pruning = prune_from_where(
        combined_probe_pred.as_ref(),
        handle.designated_ts_index(),
        dict_ref,
        now_ns,
    );
    let all_dates = match handle.list_dates() {
        Ok(d) => d,
        Err(e) => return Some(Err(e)),
    };
    stats.partitions_total += all_dates.len();
    if pruning.unknown_symbol {
        return Some(finish_with_no_sources(plan, dict_ref, now_ns));
    }
    let scanned_dates: Vec<Date> = all_dates
        .iter()
        .copied()
        .filter(|date| date_in_pruning(*date, &pruning))
        .collect();
    stats.partitions_scanned += scanned_dates.len();

    // Probe partition sources (lifetimes held locally for the scan).
    let mut snapshots: Vec<Arc<crate::Partition>> = Vec::new();
    let mut snap_rows: Vec<usize> = Vec::new();
    let mem_guard;
    let mut sources: Vec<PartitionSource<'_>> = Vec::new();
    let mut total_rows: u64 = 0;
    if handle.is_in_memory() {
        mem_guard = handle.mem_guard();
        if let Some(guard) = &mem_guard {
            for date in &scanned_dates {
                if let Some(columns) = guard.get(date) {
                    let row_count = columns
                        .first()
                        .map_or(0, super::super::catalog::MemColumn::len);
                    total_rows += row_count as u64;
                    sources.push(PartitionSource::Mem { columns, row_count });
                }
            }
        }
    } else {
        for snap in handle.disk_snapshots_grouped(&scanned_dates) {
            match snap {
                Ok(snap) => {
                    snap_rows.push(snap.row_count);
                    snapshots.push(snap.partition);
                }
                Err(e) => return Some(Err(e)),
            }
        }
        for (partition, &rc) in snapshots.iter().zip(snap_rows.iter()) {
            sources.push(PartitionSource::Disk {
                partition: partition.as_ref(),
                row_count: rc,
                deleted: partition.deleted_state().cloned(),
            });
        }
        total_rows = sources.iter().map(|s| s.row_count() as u64).sum();
    }
    stats.rows_scanned += total_rows;

    #[derive(Clone, Copy)]
    struct Task {
        source: usize,
        start: usize,
        end: usize,
    }
    let mut tasks: Vec<Task> = Vec::new();
    for (source_idx, source) in sources.iter().enumerate() {
        let rows = source.row_count();
        let mut start = 0;
        while start < rows {
            let end = (start + CHUNK_ROWS).min(rows);
            tasks.push(Task {
                source: source_idx,
                start,
                end,
            });
            start = end;
        }
    }

    let agg_mode = if plan.is_aggregate {
        agg_mode(plan)
    } else {
        AggMode::Generic
    };
    let is_left_join = *join_type == JoinType::Left;
    let cancel_token = stats.cancel_token.clone();
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let outputs = tasks
        .par_iter()
        .map(|task| {
            let _ctx_guard = stmt_ctx.enter();
            check_token(cancel_token.as_deref())?;
            stream_join_task(
                &sources[task.source],
                &schema,
                task.start..task.end,
                plan,
                agg_mode,
                &probe_open,
                &probe_preds,
                &stream_keys,
                &build_rel,
                &build_table,
                &combined_src,
                &combined_types,
                &referenced,
                &temp_src,
                &temp_types,
                &residual,
                &residual_cols,
                is_left_join,
                dict_ref,
                now_ns,
            )
        })
        .collect::<Vec<Result<TaskOutput>>>();
    let outputs = match collect_first_error(outputs) {
        Ok(o) => o,
        Err(e) => return Some(Err(e)),
    };

    // Column-opened evidence for the probe scan.
    if handle.is_in_memory() {
        for &idx in &probe_open {
            if let Some(def) = schema.get(idx) {
                if !stats.columns_opened.contains(&def.name) {
                    stats.columns_opened.push(def.name.clone());
                }
            }
        }
    } else {
        for source in &sources {
            for name in source.opened_columns() {
                if !stats.columns_opened.contains(&name) {
                    stats.columns_opened.push(name);
                }
            }
        }
    }

    Some(finalize_task_outputs(
        plan,
        outputs,
        agg_mode,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    ))
}
