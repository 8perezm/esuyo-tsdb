use super::*;

// --- Decorrelation planners ---------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Pos {
    Where,
    Proj,
    Having,
    OrderBy,
    JoinOn,
}

impl Pos {
    /// Whether this position may be decorrelated in `sel` at all
    /// (before looking at the correlation info).
    fn allowed(self, sel: &sast::Select) -> bool {
        match self {
            Pos::Proj => outer_nonagg(sel),
            Pos::Where | Pos::JoinOn => true,
            // HAVING / ORDER BY of a grouped select are handled by
            // the group-by-extra mechanism (see `grouped_ok`).
            Pos::Having | Pos::OrderBy => true,
        }
    }
}

/// For HAVING / ORDER BY in a grouped outer select: every equality
/// correlation's outer expression must already be a GROUP BY
/// expression (the PostgreSQL validity condition), so the derived
/// value is functionally determined per group.
fn grouped_ok(sel: &sast::Select, info: &CorrInfo) -> bool {
    if !grouped(sel) {
        return true;
    }
    let texts: Vec<String> = match &sel.group_by {
        sast::GroupByExpr::Expressions(exprs, _) => exprs.iter().map(|e| e.to_string()).collect(),
        _ => return false,
    };
    info.pairs
        .iter()
        .all(|(_, o)| texts.iter().any(|t| t == &o.to_string()))
}

pub(super) fn plan_exists(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    let sast::Expr::Exists { subquery, negated } = cand else {
        return None;
    };
    if !pos.allowed(sel) {
        return None;
    }
    let info = analyze_corr(subquery, outer, false)?;
    // The extremal per-key summaries below are exact only for ONE
    // non-equality conjunct: `MAX(i) > o` iff some inner row exceeds
    // `o`. Two mixed conjuncts on different inner columns can be met
    // by different inner rows (e.g. `i.v > o.v AND i.d < o.d` where
    // one row has `v = NULL` and another `d = NULL`), so combining
    // independent MIN/MAX summaries would silently answer TRUE where
    // PostgreSQL answers FALSE. Decline instead: the post-pass refuses
    // with 0A000, which is safe.
    if info.mixed.len() > 1 {
        return None;
    }
    if !grouped_ok(sel, &info) {
        return None;
    }
    if info.inner_grouped || info.inner_having {
        return None;
    }
    let inner_aliases = inner_aliases_of(subquery);
    let alias = fresh_alias(outer, &inner_aliases);
    // Mixed conjuncts: the any-match semantics of EXISTS need ONE
    // derived row per key, so the inner side of each mixed
    // comparison is aggregated extremally (MAX for `inner >|>= outer`,
    // MIN for `inner <|<= outer`); `exists i: i > o` iff `MAX(i) > o`.
    // Projecting the raw inner values instead would let several
    // inner rows match and duplicate the outer row. `inner <> outer`
    // is decided by both extrema (`MIN(i) <> o OR MAX(i) <> o` iff
    // some row differs). Equality mixed conjuncts do not arise here
    // (`analyze_corr` routes equalities to key pairs); declined
    // defensively if one ever appears.
    use sast::BinaryOperator as B;
    let eff_of = |m: &MixedCond| -> B {
        if m.inner_is_left {
            m.op.clone()
        } else {
            match m.op {
                B::Gt => B::Lt,
                B::GtEq => B::LtEq,
                B::Lt => B::Gt,
                B::LtEq => B::GtEq,
                ref o => o.clone(),
            }
        }
    };
    let mut mixed_noteq = false;
    let derived = if info.mixed.is_empty() {
        let mut proj = key_projection(&info);
        proj.push(proj_as(long_lit(1), "__m"));
        build_derived(subquery, &info, proj, true, false, false)
    } else {
        let mut proj = key_projection(&info);
        for (k, m) in info.mixed.iter().enumerate() {
            match eff_of(m) {
                B::Gt | B::GtEq => {
                    proj.push(proj_as(agg_call("MAX", &m.inner)?, &format!("__m{k}")));
                }
                B::Lt | B::LtEq => {
                    proj.push(proj_as(agg_call("MIN", &m.inner)?, &format!("__m{k}")));
                }
                B::NotEq => {
                    mixed_noteq = true;
                    proj.push(proj_as(agg_call("MIN", &m.inner)?, &format!("__m{k}")));
                    proj.push(proj_as(agg_call("MAX", &m.inner)?, &format!("__m{k}x")));
                }
                _ => return None,
            }
        }
        proj.push(proj_as(long_lit(1), "__m"));
        build_derived(subquery, &info, proj, false, true, false)
    };
    let on = if mixed_noteq {
        // `on_for_pairs` cannot express the two-column `<>` test, so
        // the ON is built here; other mixed conjuncts keep the
        // single-column form.
        let mut parts: Vec<sast::Expr> = Vec::new();
        for (k, (_, outer_e)) in info.pairs.iter().enumerate() {
            parts.push(binop(
                compound(&alias, &format!("__k{k}")),
                B::Eq,
                outer_e.clone(),
            ));
        }
        for (k, m) in info.mixed.iter().enumerate() {
            if eff_of(m) == B::NotEq {
                let lo = binop(
                    compound(&alias, &format!("__m{k}")),
                    B::NotEq,
                    m.outer.clone(),
                );
                let hi = binop(
                    compound(&alias, &format!("__m{k}x")),
                    B::NotEq,
                    m.outer.clone(),
                );
                parts.push(binop(lo, B::Or, hi));
            } else {
                let col = compound(&alias, &format!("__m{k}"));
                parts.push(if m.inner_is_left {
                    binop(col, m.op.clone(), m.outer.clone())
                } else {
                    binop(m.outer.clone(), m.op.clone(), col)
                });
            }
        }
        parts.extend(info.outer_only.iter().cloned());
        corr_and_of(parts).unwrap_or_else(|| bool_lit(true))
    } else {
        on_for_pairs(&alias, &info)
    };
    let marker = compound(&alias, "__m");
    let replacement = if *negated {
        is_null(marker)
    } else {
        is_not_null(marker)
    };
    let mut out = CorrOut::new(
        vec![JoinSpec {
            derived,
            alias: alias.clone(),
            on,
            asof: false,
        }],
        replacement,
    );
    if matches!(pos, Pos::Having | Pos::OrderBy) && grouped(sel) {
        out.group_by_extra = CorrOut::derived_refs(&out.replacement, &[alias]);
    }
    Some(out)
}

pub(super) fn plan_scalar(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    let sast::Expr::Subquery(q) = cand else {
        return None;
    };
    if !pos.allowed(sel) {
        return None;
    }
    let info = analyze_corr(q, outer, true)?;
    if !grouped_ok(sel, &info) {
        return None;
    }
    if info.inner_grouped || !info.mixed.is_empty() {
        return None;
    }
    let inner_sel = inner_select(q)?;
    if let Some(having) = &inner_sel.having {
        if has_outer_qualified(having, outer) || contains_subquery(having) {
            return None;
        }
    }
    let projection = single_proj_expr(inner_sel)?;
    if has_outer_qualified(&projection, outer) || contains_subquery(&projection) {
        return None;
    }
    let (agg, win) = agg_window_flags(&projection);
    if win || !agg {
        return None;
    }
    let inner_aliases = inner_aliases_of(q);
    let alias = fresh_alias(outer, &inner_aliases);
    let mut proj = key_projection(&info);
    proj.push(proj_as(projection.clone(), "__o"));
    let derived = build_derived(q, &info, proj, false, true, true);
    let on = on_for_pairs(&alias, &info);
    let out_col = compound(&alias, "__o");
    // `count(*)` has a wildcard argument (call_args declines it), so
    // detect the bare count call by name instead.
    let is_count = matches!(
        strip_nested(&projection),
        sast::Expr::Function(f) if obj_last(&f.name) == "count"
    );
    let replacement = if is_count {
        case_expr(vec![(is_null(out_col.clone()), long_lit(0))], out_col)
    } else {
        out_col
    };
    let mut out = CorrOut::new(
        vec![JoinSpec {
            derived,
            alias: alias.clone(),
            on,
            asof: false,
        }],
        replacement,
    );
    if matches!(pos, Pos::Having | Pos::OrderBy) && grouped(sel) {
        out.group_by_extra = CorrOut::derived_refs(&out.replacement, &[alias]);
    }
    Some(out)
}

/// Two-level correlated scalar decorrelation (review F5): the middle
/// scalar subquery's WHERE holds a conjunct containing a further
/// scalar subquery that is correlated directly to the *outer* query
/// (skipping the middle level), e.g.
/// `(SELECT max(v) FROM it i WHERE i.k = o.k AND i.v >
///   (SELECT min(v) FROM it j WHERE j.k2 = o.k2))`.
/// The innermost aggregate is computed as a derived table grouped by
/// its (outer) correlation keys and CROSS JOINed inside the middle
/// derived table; the middle derived table then groups by its own
/// correlation keys PLUS the innermost keys, and the outer join's ON
/// additionally matches the innermost keys against the outer
/// expressions. For a given outer row the threshold depends only on
/// the outer-correlated keys, so the extra grouping partitions the
/// middle aggregate exactly; a missing innermost group (empty set)
/// leaves no matching middle group, so the scalar is NULL — exactly
/// PostgreSQL (the conjunct is never true against a NULL threshold).
/// Only this exactly-equivalent shape is supported: the innermost
/// subquery must be an aggregate scalar correlated to the outer
/// query by equalities alone, must not reference the middle aliases,
/// and must not be a bare `count` (whose empty-set 0 would need a
/// group row for keys with no inner rows). Anything else is declined
/// here and refused with a clear message by the post-pass in
/// `rewrite` (never a misleading unknown-column error).
/// Non-aggregate correlated scalar subquery without LIMIT:
/// PostgreSQL returns the single row's projected value, NULL on
/// zero rows, and raises 21000 ("more than one row returned by a
/// subquery used as an expression") on more than one. Decorrelated
/// exactly as a per-key grouped derived carrying `count(*)` and
/// the value (via `max`, exact when the count is one) with the
/// replacement `CASE WHEN __cnt > 1 THEN pg_cardinality_error()
/// ELSE __o END` — the error helper only fires for rows whose
/// count exceeds one (CASE per-row fallback gives the short-circuit
/// semantics). Shapes with mixed (non-equality) correlation, inner
/// GROUP BY or aggregates/windows in the projection are declined.
/// `LIMIT 1` (any offset) belongs to `plan_scalar_limit1`; `LIMIT n >
/// 1` with an OFFSET needs a ranked row and is declined, while
/// `LIMIT n > 1` with offset 0 is handled here by counting rows:
/// when at most one row qualifies the limit cannot change the value,
/// and when more qualify PostgreSQL raises 21000 regardless of `n`
/// (with or without ORDER BY).
pub(super) fn plan_scalar_cardinality(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    let sast::Expr::Subquery(q) = cand else {
        return None;
    };
    if !pos.allowed(sel) {
        return None;
    }
    if let Some((limit, offset)) = limit_offset_info(q) {
        if limit == 1 || offset != 0 {
            // LIMIT 1 (any offset) is the first-row/as-of shape; a
            // non-zero OFFSET with n > 1 would need the ranked row.
            return None;
        }
        // LIMIT n > 1, offset 0: the LIMIT only matters when more
        // than one row qualifies, which is exactly when PostgreSQL
        // raises 21000. Drop it below so the derived counts all
        // matching rows (with or without ORDER BY).
    } else if q.limit_clause.is_some() || q.fetch.is_some() {
        return None;
    }
    let mut q_wo = q.clone();
    q_wo.order_by = None;
    q_wo.limit_clause = None;
    q_wo.fetch = None;
    let info = analyze_corr(&q_wo, outer, true)?;
    if !grouped_ok(sel, &info) {
        return None;
    }
    if info.inner_grouped || !info.mixed.is_empty() {
        return None;
    }
    let inner_sel = inner_select(&q_wo)?;
    if let Some(having) = &inner_sel.having {
        if has_outer_qualified(having, outer) || contains_subquery(having) {
            return None;
        }
    }
    let projection = single_proj_expr(inner_sel)?;
    if has_outer_qualified(&projection, outer) || contains_subquery(&projection) {
        return None;
    }
    let (agg, win) = agg_window_flags(&projection);
    if agg || win {
        return None;
    }
    let inner_aliases = inner_aliases_of(&q_wo);
    let alias = fresh_alias(outer, &inner_aliases);
    let mut proj = key_projection(&info);
    proj.push(proj_as(count_star_call()?, "__cnt"));
    proj.push(proj_as(agg_call("max", &projection)?, "__o"));
    let derived = build_derived(&q_wo, &info, proj, false, true, true);
    let on = on_for_pairs(&alias, &info);
    let cnt_col = compound(&alias, "__cnt");
    let out_col = compound(&alias, "__o");
    let replacement = case_expr(
        vec![(
            binop(cnt_col, sast::BinaryOperator::Gt, long_lit(1)),
            zero_arg_call("pg_cardinality_error")?,
        )],
        out_col,
    );
    let mut out = CorrOut::new(
        vec![JoinSpec {
            derived,
            alias: alias.clone(),
            on,
            asof: false,
        }],
        replacement,
    );
    if matches!(pos, Pos::Having | Pos::OrderBy) && grouped(sel) {
        out.group_by_extra = CorrOut::derived_refs(&out.replacement, &[alias]);
    }
    Some(out)
}

pub(super) fn plan_scalar_skip_level(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    let sast::Expr::Subquery(q_mid) = cand else {
        return None;
    };
    if !pos.allowed(sel) {
        return None;
    }
    let inner_sel = inner_select(q_mid)?;
    if inner_sel.having.is_some() || grouped(inner_sel) {
        return None;
    }
    let projection = single_proj_expr(inner_sel)?;
    if has_outer_qualified(&projection, outer) || contains_subquery(&projection) {
        return None;
    }
    let (agg, win) = agg_window_flags(&projection);
    if win || !agg {
        return None;
    }
    let mid_aliases = inner_aliases_of(q_mid);
    if mid_aliases.is_empty() || mid_aliases.iter().any(|a| outer.contains(a)) {
        return None;
    }
    struct NestedPlan {
        derived_q: sast::Query,
        alias: String,
        key_cols: Vec<String>,
        outer_exprs: Vec<sast::Expr>,
    }
    let mut conjuncts: Vec<sast::Expr> = Vec::new();
    if let Some(sel_e) = &inner_sel.selection {
        corr_split_and(sel_e, &mut conjuncts);
    }
    let mut pairs: Vec<(sast::Expr, sast::Expr)> = Vec::new();
    let mut inner_only: Vec<sast::Expr> = Vec::new();
    let mut outer_only: Vec<sast::Expr> = Vec::new();
    let mut nested: Vec<NestedPlan> = Vec::new();
    let mut used: HashSet<String> = outer.clone();
    used.extend(mid_aliases.iter().cloned());
    for c0 in &conjuncts {
        let c = strip_nested(c0).clone();
        // Classify subquery-bearing conjuncts: exactly one scalar
        // subquery node, and no EXISTS / IN-subquery / ANY / ALL.
        let mut subs: Vec<sast::Expr> = Vec::new();
        let mut bad = false;
        let _ = walk_expr_read(&c, &mut |e: &sast::Expr| {
            match e {
                sast::Expr::Subquery(_) => subs.push(e.clone()),
                sast::Expr::Exists { .. }
                | sast::Expr::In {
                    target: sast::InTarget::Subquery(_),
                    ..
                }
                | sast::Expr::AnyOp { .. }
                | sast::Expr::AllOp { .. } => bad = true,
                _ => {}
            }
            Ok(())
        });
        if bad || subs.len() > 1 {
            return None;
        }
        if subs.len() == 1 {
            let sub_node = subs.into_iter().next().expect("one");
            let sast::Expr::Subquery(s_q) = &sub_node else {
                return None;
            };
            // The innermost subquery must not reference the middle
            // aliases at any depth.
            let s_text = s_q.to_string().to_ascii_lowercase();
            if mid_aliases
                .iter()
                .any(|a| text_refs_alias(&s_text, &a.to_ascii_lowercase()))
            {
                return None;
            }
            let info_s = analyze_corr(s_q, outer, true)?;
            if info_s.inner_grouped
                || info_s.inner_having
                || !info_s.mixed.is_empty()
                || !info_s.outer_only.is_empty()
                || info_s.inner_only.iter().any(contains_subquery)
                || info_s
                    .pairs
                    .iter()
                    .any(|(i_e, o_e)| contains_subquery(i_e) || contains_subquery(o_e))
            {
                return None;
            }
            let s_sel = inner_select(s_q)?;
            let s_proj = single_proj_expr(s_sel)?;
            if has_outer_qualified(&s_proj, outer) || contains_subquery(&s_proj) {
                return None;
            }
            let (s_agg, s_win) = agg_window_flags(&s_proj);
            if s_win || !s_agg {
                return None;
            }
            // A bare count's empty-set 0 cannot be represented by a
            // missing cross-join group (see module note above).
            if matches!(
                strip_nested(&s_proj),
                sast::Expr::Function(f) if obj_last(&f.name) == "count"
            ) {
                return None;
            }
            let s_aliases = inner_aliases_of(s_q);
            let mut taken = used.clone();
            taken.extend(s_aliases.iter().cloned());
            let nalias = fresh_alias(&taken, &HashSet::new());
            used.insert(nalias.clone());
            let j = nested.len();
            let mut proj_s: Vec<sast::SelectItem> = Vec::new();
            let mut key_cols: Vec<String> = Vec::new();
            for (k, (ie, _)) in info_s.pairs.iter().enumerate() {
                let col = format!("__nk{j}_{k}");
                proj_s.push(proj_as(ie.clone(), &col));
                key_cols.push(col);
            }
            proj_s.push(proj_as(s_proj.clone(), "__o"));
            let derived_s = build_derived(s_q, &info_s, proj_s, false, true, false);
            nested.push(NestedPlan {
                derived_q: derived_s,
                alias: nalias.clone(),
                key_cols,
                outer_exprs: info_s.pairs.iter().map(|(_, o)| o.clone()).collect(),
            });
            let mut conj = c.clone();
            if !replace_first_eq(&mut conj, &sub_node, &compound(&nalias, "__o")) {
                return None;
            }
            // After substitution the conjunct may reference only the
            // middle aliases and the innermost derived alias.
            let (qualified, _) = corr_refs(&conj);
            if qualified
                .iter()
                .any(|qq| !mid_aliases.contains(qq) && qq != &nalias)
            {
                return None;
            }
            inner_only.push(conj);
            continue;
        }
        // No subquery: mirror analyze_corr's classification.
        use SideClass::{Const, Inner, Outer};
        match &c {
            sast::Expr::BinaryOp {
                left,
                op: sast::BinaryOperator::Eq,
                right,
            } => {
                let lc = side_class(left, &mid_aliases, outer);
                let rc = side_class(right, &mid_aliases, outer);
                match (lc, rc) {
                    (Inner, Outer) => pairs.push(((**left).clone(), (**right).clone())),
                    (Outer, Inner) => pairs.push(((**right).clone(), (**left).clone())),
                    (Inner, Inner) | (Inner, Const) | (Const, Inner) | (Const, Const) => {
                        inner_only.push(c.clone())
                    }
                    (Outer, Outer) | (Outer, Const) | (Const, Outer) => outer_only.push(c.clone()),
                    _ => return None,
                }
            }
            _ => match side_class(&c, &mid_aliases, outer) {
                SideClass::Inner | SideClass::Const => inner_only.push(c.clone()),
                SideClass::Outer => outer_only.push(c.clone()),
                SideClass::Mixed => return None,
            },
        }
    }
    if nested.is_empty() || (pairs.is_empty() && outer_only.is_empty()) {
        return None;
    }
    let info_mid = CorrInfo {
        pairs,
        inner_only,
        outer_only,
        mixed: Vec::new(),
        inner_grouped: false,
        inner_having: false,
    };
    let mut taken = used.clone();
    taken.extend(mid_aliases.iter().cloned());
    let alias = fresh_alias(&taken, &mid_aliases);
    let mut proj = key_projection(&info_mid);
    for np in &nested {
        for col in &np.key_cols {
            proj.push(proj_as(compound(&np.alias, col), col));
        }
    }
    proj.push(proj_as(projection.clone(), "__o"));
    let mut derived_mid = build_derived(q_mid, &info_mid, proj, false, true, false);
    {
        let sast::SetExpr::Select(sel_m) = &mut *derived_mid.body else {
            return None;
        };
        let first = sel_m.from.first_mut()?;
        for np in &nested {
            first.joins.push(sast::Join {
                relation: sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(np.derived_q.clone()),
                    alias: Some(sast::TableAlias {
                        explicit: false,
                        name: ident(&np.alias),
                        columns: Vec::new(),
                        at: None,
                    }),
                    sample: None,
                },
                global: false,
                join_operator: sast::JoinOperator::CrossJoin(sast::JoinConstraint::None),
            });
        }
        if let sast::GroupByExpr::Expressions(exprs, _) = &mut sel_m.group_by {
            for np in &nested {
                for col in &np.key_cols {
                    exprs.push(compound(&np.alias, col));
                }
            }
        }
    }
    let mut on = on_for_pairs(&alias, &info_mid);
    for np in &nested {
        for (col, oe) in np.key_cols.iter().zip(np.outer_exprs.iter()) {
            on = and2(
                on,
                binop(compound(&alias, col), sast::BinaryOperator::Eq, oe.clone()),
            );
        }
    }
    let out_col = compound(&alias, "__o");
    let is_count = matches!(
        strip_nested(&projection),
        sast::Expr::Function(f) if obj_last(&f.name) == "count"
    );
    let replacement = if is_count {
        case_expr(vec![(is_null(out_col.clone()), long_lit(0))], out_col)
    } else {
        out_col
    };
    let mut out = CorrOut::new(
        vec![JoinSpec {
            derived: derived_mid,
            alias: alias.clone(),
            on,
            asof: false,
        }],
        replacement,
    );
    if matches!(pos, Pos::Having | Pos::OrderBy) && grouped(sel) {
        out.group_by_extra = CorrOut::derived_refs(&out.replacement, &[alias]);
    }
    Some(out)
}

fn const_int_expr(e: &sast::Expr) -> Option<i64> {
    match strip_nested(e) {
        sast::Expr::Value(v) => match &v.value {
            sast::Value::Number(s, _) => s.parse::<i64>().ok(),
            _ => None,
        },
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Minus,
            expr: inner,
        } => const_int_expr(inner).map(|v| -v),
        _ => None,
    }
}

/// `(limit, offset)` when the query has `LIMIT 1` (or FETCH FIRST 1)
/// with a constant offset; `None` otherwise.
fn limit_offset_info(q: &sast::Query) -> Option<(i64, i64)> {
    let mut limit: Option<i64> = None;
    let mut offset: i64 = 0;
    if let Some(fetch) = &q.fetch {
        if fetch.with_ties || fetch.percent {
            return None;
        }
        limit = match &fetch.quantity {
            Some(e) => const_int_expr(e),
            None => Some(1),
        };
    }
    match &q.limit_clause {
        Some(sast::LimitClause::LimitOffset {
            limit: l,
            offset: o,
            limit_by,
        }) => {
            if !limit_by.is_empty() {
                return None;
            }
            if let Some(le) = l {
                let v = const_int_expr(le)?;
                if limit.is_some() && limit != Some(v) {
                    return None;
                }
                limit = Some(v);
            }
            if let Some(off) = o {
                offset = const_int_expr(&off.value)?;
            }
        }
        Some(_) => return None,
        None => {}
    }
    match limit {
        Some(v) if v >= 1 && offset >= 0 => Some((v, offset)),
        _ => None,
    }
}

/// `(expr, desc, nulls_first)` for each ORDER BY item, or `None` for
/// non-expression orderings.
fn order_items_of(q: &sast::Query) -> Option<Vec<(sast::Expr, bool, Option<bool>)>> {
    let order = q.order_by.as_ref()?;
    match &order.kind {
        sast::OrderByKind::Expressions(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                if item.with_fill.is_some() {
                    return None;
                }
                let desc = matches!(item.options.sort, Some(sast::OrderBySort::Desc));
                if matches!(item.options.sort, Some(sast::OrderBySort::Using(_))) {
                    return None;
                }
                out.push((item.expr.clone(), desc, item.options.nulls_first));
            }
            Some(out)
        }
        _ => None,
    }
}

/// Non-aggregate correlated scalar subquery with `LIMIT 1` (any
/// offset, optionally with `ORDER BY ... LIMIT 1`): decorrelated either
/// by a `row_number()` window partitioned by the correlation keys (the
/// general shape, executed as a hash join over the inner rows), or —
/// for the as-of shape `q.ts <= t.ts ORDER BY q.ts DESC LIMIT 1` —
/// by a genuine ASOF join against a derived table carrying the keys,
/// the value and the bound column, which the executor answers with
/// its sorted as-of lookup rather than a nested loop. `LIMIT n > 1`
/// is declined here (it can return more than one row): PostgreSQL
/// raises 21000 in that case, handled by `plan_scalar_cardinality`.
pub(super) fn plan_scalar_limit1(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    let sast::Expr::Subquery(q) = cand else {
        return None;
    };
    if !pos.allowed(sel) {
        return None;
    }
    let (limit, offset) = limit_offset_info(q)?;
    // `LIMIT 1` (any offset) keeps the classic first-row/as-of
    // lowering. `LIMIT n > 1` with or without ORDER BY is NOT a
    // first-row lookup: a scalar subquery that would return more
    // than one row must raise PostgreSQL's 21000 (D3). Decline so
    // `plan_scalar_cardinality` owns it; the old "LIMIT n with
    // ORDER BY = first row" behaviour was a wrong answer.
    if limit > 1 {
        return None;
    }
    let inner_sel = inner_select(q)?;
    if grouped(inner_sel) || inner_sel.having.is_some() {
        return None;
    }
    let projection = single_proj_expr(inner_sel)?;
    if has_outer_qualified(&projection, outer) || contains_subquery(&projection) {
        return None;
    }
    let (agg, win) = agg_window_flags(&projection);
    if agg || win {
        return None;
    }
    let orders: Vec<(sast::Expr, bool, Option<bool>)> = match &q.order_by {
        None => Vec::new(),
        Some(_) => order_items_of(q)?,
    };
    for (e, _, _) in &orders {
        if has_outer_qualified(e, outer) || contains_subquery(e) {
            return None;
        }
        let (a, w) = agg_window_flags(e);
        if a || w {
            return None;
        }
    }
    let mut q_wo = q.clone();
    q_wo.order_by = None;
    q_wo.limit_clause = None;
    q_wo.fetch = None;
    let info = analyze_corr(&q_wo, outer, true)?;
    if info.inner_grouped || info.inner_having || !grouped_ok(sel, &info) {
        return None;
    }
    let inner_aliases = inner_aliases_of(&q_wo);
    let alias = fresh_alias(outer, &inner_aliases);
    let alias_req = alias.clone();
    let finish = |mut out: CorrOut| {
        if matches!(pos, Pos::Having | Pos::OrderBy) && grouped(sel) {
            out.group_by_extra =
                CorrOut::derived_refs(&out.replacement, std::slice::from_ref(&alias_req));
        }
        Some(out)
    };

    if info.mixed.is_empty() {
        // Window shape: one derived row per key carries rank 1.
        let partition: Vec<sast::Expr> = info.pairs.iter().map(|(i, _)| i.clone()).collect();
        let rn = row_number_call(&partition, &orders)?;
        let mut proj = key_projection(&info);
        proj.push(proj_as(projection.clone(), "__o"));
        proj.push(proj_as(rn, "__rn"));
        let inner_derived = build_derived(&q_wo, &info, proj, false, false, false);
        // Filter `__rn = offset+1` inside the derived wrapper so
        // the join probes one row per key (see `wrap_rank_filter`);
        // fall back to the ON-conjunct form if wrapping fails.
        let on_keys = on_for_pairs(&alias, &info);
        let (derived, on) = match wrap_rank_filter(inner_derived.clone(), offset + 1) {
            Some(d) => (d, on_keys),
            None => (
                inner_derived,
                and2(
                    on_keys,
                    binop(
                        compound(&alias, "__rn"),
                        sast::BinaryOperator::Eq,
                        long_lit(offset + 1),
                    ),
                ),
            ),
        };
        let repl = compound(&alias, "__o");
        return finish(CorrOut::new(
            vec![JoinSpec {
                derived,
                alias,
                on,
                asof: false,
            }],
            repl,
        ));
    }

    // As-of shapes: single mixed bound. Preceding = latest row
    // at/before (or strictly before) the outer bound, ORDER BY the
    // bound column DESC; following (reverse as-of) = earliest row
    // at/after (or strictly after), ORDER BY the bound column ASC,
    // served by the executor's following-ASOF search.
    if info.mixed.len() != 1 || offset != 0 {
        return None;
    }
    let m = &info.mixed[0];
    use sast::BinaryOperator as B;
    let (following, strict) = match (m.inner_is_left, &m.op) {
        (true, B::LtEq) => (false, false),
        (true, B::Lt) => (false, true),
        (false, B::GtEq) => (false, false),
        (false, B::Gt) => (false, true),
        (true, B::GtEq) => (true, false),
        (true, B::Gt) => (true, true),
        (false, B::LtEq) => (true, false),
        (false, B::Lt) => (true, true),
        _ => return None,
    };
    if orders.len() > 1 {
        return None;
    }
    if let Some((ord_e, desc, _)) = orders.first() {
        // Preceding needs DESC, following needs ASC.
        if *desc == following
            || strip_nested(ord_e).to_string() != strip_nested(&m.inner).to_string()
        {
            return None;
        }
    }
    // A synthesized ASOF join consumes a ts-cursor slot; decline when
    // the outer select already has ASOF/LT/WINDOW joins whose specs
    // would be misaligned.
    let sel_text = sel.to_string().to_ascii_uppercase();
    if sel_text.contains("ASOF") || sel_text.contains("LT JOIN") || sel_text.contains("WINDOW JOIN")
    {
        return None;
    }
    let mut proj = key_projection(&info);
    proj.push(proj_as(projection.clone(), "__o"));
    proj.push(proj_as(m.inner.clone(), "__b"));
    let derived = build_derived(&q_wo, &info, proj, false, false, false);
    let mut parts: Vec<sast::Expr> = Vec::new();
    for (k, (_, outer_e)) in info.pairs.iter().enumerate() {
        parts.push(binop(
            compound(&alias, &format!("__k{k}")),
            B::Eq,
            outer_e.clone(),
        ));
    }
    let cmp = if strict { B::Gt } else { B::GtEq };
    parts.push(if following {
        // `right_ts >= left_ts` — executor following-ASOF form.
        binop(compound(&alias, "__b"), cmp, m.outer.clone())
    } else {
        // `left_ts >= right_ts` — executor preceding-ASOF form.
        binop(m.outer.clone(), cmp, compound(&alias, "__b"))
    });
    parts.extend(info.outer_only.iter().cloned());
    let on = corr_and_of(parts).unwrap_or_else(|| bool_lit(true));
    let repl = compound(&alias, "__o");
    finish(CorrOut::new(
        vec![JoinSpec {
            derived,
            alias,
            on,
            asof: true,
        }],
        repl,
    ))
}

/// Replace every node structurally equal to `target`.
fn replace_all_eq(expr: &mut sast::Expr, target: &sast::Expr, replacement: &sast::Expr) -> bool {
    let mut done = false;
    let _ = walk_expr_mut(expr, &mut |e: &mut sast::Expr| {
        if *e == *target {
            *e = replacement.clone();
            done = true;
        }
        Ok(())
    });
    done
}

/// `(limit, offset)` for a constant LIMIT/FETCH clause; `None` when
/// absent or non-constant.
fn const_limit_offset(q: &sast::Query) -> Option<(i64, i64)> {
    let mut limit: Option<i64> = None;
    let mut offset: i64 = 0;
    if let Some(fetch) = &q.fetch {
        if fetch.with_ties || fetch.percent {
            return None;
        }
        limit = match &fetch.quantity {
            Some(e) => const_int_expr(e),
            None => Some(1),
        };
    }
    match &q.limit_clause {
        Some(sast::LimitClause::LimitOffset {
            limit: l,
            offset: o,
            limit_by,
        }) => {
            if !limit_by.is_empty() {
                return None;
            }
            if let Some(le) = l {
                let v = const_int_expr(le)?;
                if limit.is_some() && limit != Some(v) {
                    return None;
                }
                limit = Some(v);
            }
            if let Some(off) = o {
                offset = const_int_expr(&off.value)?;
            }
        }
        Some(_) => return None,
        None => {}
    }
    let limit = limit?;
    if limit < 0 || offset < 0 {
        return None;
    }
    Some((limit, offset))
}

/// Replace every bare `count(...)` in `expr` with the literal `0`,
/// returning whether anything changed. This yields the value an
/// aggregate projection must take on an empty group (D1): `count(*)+1`
/// becomes `0+1` = 1, a bare `count(*)` becomes 0. `walk_expr_mut` is
/// post-order, so replacements are not visited again.
fn zero_counts_in(expr: &mut sast::Expr) -> bool {
    let mut found = false;
    let _ = walk_expr_mut(expr, &mut |e: &mut sast::Expr| {
        if let sast::Expr::Function(f) = e {
            if f.over.is_none() && obj_last(&f.name) == "count" {
                *e = long_lit(0);
                found = true;
            }
        }
        Ok(())
    });
    found
}

pub(super) struct LateralPlan {
    pub(super) derived: sast::Query,
    pub(super) on: sast::Expr,
    /// An ungrouped aggregate subquery always produces one row even
    /// for an empty group, so its decorrelated join must be a LEFT join.
    pub(super) left_join: bool,
    /// Output columns that are bare counts (or contain them) and the
    /// value they take on the null-extended row, e.g. `("c", 0)`.
    pub(super) count_fixes: Vec<(String, sast::Expr)>,
}

/// Replace structurally equal `target` nodes in this select's own
/// expressions (projection / WHERE / HAVING / GROUP BY / join ON), but
/// not inside derived subqueries. Used to coalesce a LATERAL aggregate's
/// count columns on the null-extended row created by its LEFT join.
pub(super) fn replace_in_select(
    sel: &mut sast::Select,
    target: &sast::Expr,
    replacement: &sast::Expr,
) {
    let mut exprs: Vec<&mut sast::Expr> = Vec::new();
    for item in &mut sel.projection {
        match item {
            sast::SelectItem::UnnamedExpr(e) | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                exprs.push(e)
            }
            _ => {}
        }
    }
    if let Some(e) = &mut sel.selection {
        exprs.push(e);
    }
    if let Some(e) = &mut sel.having {
        exprs.push(e);
    }
    if let sast::GroupByExpr::Expressions(v, _) = &mut sel.group_by {
        for e in v {
            exprs.push(e);
        }
    }
    for twj in &mut sel.from {
        for j in &mut twj.joins {
            let c = match &mut j.join_operator {
                sast::JoinOperator::Inner(c)
                | sast::JoinOperator::Join(c)
                | sast::JoinOperator::CrossJoin(c)
                | sast::JoinOperator::Left(c)
                | sast::JoinOperator::LeftOuter(c) => Some(c),
                _ => None,
            };
            if let Some(sast::JoinConstraint::On(e)) = c {
                exprs.push(e);
            }
        }
    }
    for e in exprs {
        replace_all_eq(e, target, replacement);
    }
}

/// Decorrelate one `LATERAL (<subquery>)` factor against the aliases
/// preceding it. On success returns the derived query to join, its ON
/// condition, and the aggregate empty-group information (D1).
/// Uncorrelated laterals return the query unchanged with `ON true`
/// (the caller just drops the LATERAL marker).
pub(super) fn plan_lateral_derived(
    q: &sast::Query,
    alias: &str,
    preceding: &HashSet<String>,
) -> Option<LateralPlan> {
    let inner_sel = inner_select(q)?;
    if !inner_sel.lateral_views.is_empty() {
        return None;
    }
    // Uncorrelated: not a single outer reference at its own level.
    let mut q_wo = q.clone();
    q_wo.order_by = None;
    q_wo.limit_clause = None;
    q_wo.fetch = None;
    let info = match analyze_corr(&q_wo, preceding, true) {
        Some(info) => info,
        None => {
            // Correlated only in ways analyze_corr refuses (or not at
            // all): if the query has no preceding-alias reference at
            // its own level, it is uncorrelated and safe as-is.
            let text = own_level_refs_query(q);
            if text.iter().any(|a| preceding.contains(a)) {
                return None;
            }
            return Some(LateralPlan {
                derived: q.clone(),
                on: bool_lit(true),
                left_join: false,
                count_fixes: Vec::new(),
            });
        }
    };
    if info.inner_grouped || info.inner_having {
        return None;
    }
    if alias.is_empty() {
        return None;
    }
    // Projection: outer equality expressions become their inner
    // counterparts (equal on every joined row); anything else outer
    // declines.
    let mut proj: Vec<sast::SelectItem> = Vec::new();
    let mut has_agg = false;
    let mut count_fixes: Vec<(String, sast::Expr)> = Vec::new();
    for item in &inner_sel.projection {
        let expr = match item {
            sast::SelectItem::UnnamedExpr(e) => e.clone(),
            sast::SelectItem::ExprWithAlias { expr, .. } => expr.clone(),
            _ => return None,
        };
        if contains_subquery(&expr) {
            return None;
        }
        let (agg, win) = agg_window_flags(&expr);
        if win {
            return None;
        }
        has_agg |= agg;
        let mut e2 = expr;
        for (inner_e, outer_e) in &info.pairs {
            replace_all_eq(&mut e2, outer_e, inner_e);
        }
        if has_outer_qualified(&e2, preceding) {
            return None;
        }
        // Empty-group value of this column: counts become 0, so
        // `count(*)+1` becomes 1. Applied at the outer level because
        // the null-extended row is created by the LEFT join, outside
        // the derived table (D1).
        let mut empty_expr = e2.clone();
        if zero_counts_in(&mut empty_expr) {
            if let sast::SelectItem::ExprWithAlias {
                alias: out_alias, ..
            } = item
            {
                count_fixes.push((out_alias.value.clone(), empty_expr));
            }
        }
        proj.push(match item {
            sast::SelectItem::ExprWithAlias { alias, .. } => sast::SelectItem::ExprWithAlias {
                expr: e2,
                alias: alias.clone(),
            },
            _ => sast::SelectItem::UnnamedExpr(e2),
        });
    }
    if has_agg && !info.mixed.is_empty() {
        return None;
    }
    proj.extend(key_projection(&info));
    proj.extend(mixed_projection(&info));

    // ORDER BY / LIMIT inside the lateral subquery apply per
    // preceding row: a row_number() window partitioned by the keys
    // reproduces the per-group ranking after decorrelation.
    let limit_off = const_limit_offset(q);
    let orders: Vec<(sast::Expr, bool, Option<bool>)> = match &q.order_by {
        None => Vec::new(),
        Some(_) => order_items_of(q)?,
    };
    let mut orders2: Vec<(sast::Expr, bool, Option<bool>)> = Vec::new();
    for (e, desc, nf) in orders {
        if contains_subquery(&e) {
            return None;
        }
        let (a, w) = agg_window_flags(&e);
        if a || w {
            return None;
        }
        let mut e2 = e;
        for (inner_e, outer_e) in &info.pairs {
            replace_all_eq(&mut e2, outer_e, inner_e);
        }
        if has_outer_qualified(&e2, preceding) {
            return None;
        }
        orders2.push((e2, desc, nf));
    }

    let distinct = matches!(inner_sel.distinct, Some(sast::Distinct::Distinct));
    let derived = if let Some((limit, offset)) = limit_off {
        if has_agg {
            return None;
        }
        let partition: Vec<sast::Expr> = info.pairs.iter().map(|(i, _)| i.clone()).collect();
        let rn = row_number_call(&partition, &orders2)?;
        let mut proj_rn = proj.clone();
        proj_rn.push(proj_as(rn, "__rn"));
        let inner_derived = build_derived(&q_wo, &info, proj_rn, distinct, false, false);
        let wrap_alias = "__latw";
        let mut outer_sel: sast::Select = match Parser::parse_sql(
            &GenericDialect {},
            &format!(
                "SELECT * FROM (SELECT 1 AS __rn) {wrap_alias} \
                 WHERE {wrap_alias}.__rn > 0 AND {wrap_alias}.__rn <= 1"
            ),
        )
        .ok()?
        .into_iter()
        .next()?
        {
            sast::Statement::Query(qq) => match *qq.body {
                sast::SetExpr::Select(s) => *s,
                _ => return None,
            },
            _ => return None,
        };
        outer_sel.from = vec![sast::TableWithJoins {
            relation: sast::TableFactor::Derived {
                lateral: false,
                subquery: Box::new(inner_derived),
                alias: Some(sast::TableAlias {
                    explicit: false,
                    name: ident(wrap_alias),
                    columns: Vec::new(),
                    at: None,
                }),
                sample: None,
            },
            joins: Vec::new(),
        }];
        outer_sel.selection = Some(and2(
            binop(
                compound(wrap_alias, "__rn"),
                sast::BinaryOperator::Gt,
                long_lit(offset),
            ),
            binop(
                compound(wrap_alias, "__rn"),
                sast::BinaryOperator::LtEq,
                long_lit(offset + limit),
            ),
        ));
        sast::Query {
            with: None,
            body: Box::new(sast::SetExpr::Select(Box::new(outer_sel))),
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks: Vec::new(),
            for_clause: None,
            settings: None,
            format_clause: None,
            pipe_operators: Vec::new(),
        }
    } else {
        build_derived(&q_wo, &info, proj, distinct, has_agg, false)
    };
    let on = on_for_pairs(alias, &info);
    Some(LateralPlan {
        derived,
        on,
        left_join: has_agg,
        count_fixes,
    })
}

/// Alias names of one table factor (via a synthetic TWJ).
pub(super) fn factor_aliases(tf: &sast::TableFactor) -> HashSet<String> {
    let mut out = HashSet::new();
    // Note: SRF factors name their column after the function when
    // unaliased; corr_aliases_of_tf handles the aliased case.
    let twj = sast::TableWithJoins {
        relation: tf.clone(),
        joins: Vec::new(),
    };
    corr_aliases_of_twj(&twj, &mut out);
    out
}

pub(super) fn plan_any_corr(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    let (left, op, quant_any) = match cand {
        sast::Expr::AnyOp {
            left, compare_op, ..
        } => (left.as_ref().clone(), compare_op.clone(), true),
        sast::Expr::AllOp {
            left, compare_op, ..
        } => (left.as_ref().clone(), compare_op.clone(), false),
        _ => return None,
    };
    let right = match cand {
        sast::Expr::AnyOp { right, .. } => right.as_ref(),
        sast::Expr::AllOp { right, .. } => right.as_ref(),
        _ => unreachable!(),
    };
    let q = as_subquery(right)?;
    // The CASE template references the left operand repeatedly; a
    // subquery-carrying left must be decorrelated first (next pass).
    if contains_subquery(&left) {
        return None;
    }
    use sast::BinaryOperator as B;
    // `= ANY` / `<> ALL` are decided by membership, not summaries:
    // they are handled by plan_in_like (WHERE conjuncts and general
    // expression positions alike).
    if (quant_any && op == B::Eq) || (!quant_any && op == B::NotEq) {
        return None;
    }
    if !matches!(op, B::Gt | B::GtEq | B::Lt | B::LtEq | B::NotEq | B::Eq) {
        return None;
    }
    if !pos.allowed(sel) {
        return None;
    }
    let info = analyze_corr(q, outer, false)?;
    if info.inner_grouped || info.inner_having {
        return None;
    }
    let inner_sel = inner_select(q)?;
    let v = single_proj_expr(inner_sel)?;
    if has_outer_qualified(&v, outer) || contains_subquery(&v) {
        return None;
    }
    let inner_aliases = inner_aliases_of(q);
    let alias = fresh_alias(outer, &inner_aliases);
    if !info.mixed.is_empty() || !grouped_ok(sel, &info) {
        return None;
    }
    let mut proj = key_projection(&info);
    proj.push(proj_as(call("min", vec![v.clone()]), "__mn"));
    proj.push(proj_as(call("max", vec![v.clone()]), "__mx"));
    proj.push(proj_as(call_count_star(), "__n"));
    proj.push(proj_as(call("count", vec![v]), "__nn"));
    proj.push(proj_as(long_lit(1), "__m"));
    let derived = build_derived(q, &info, proj, false, true, false);
    let on = on_for_pairs(&alias, &info);
    let summaries = SummaryRefs {
        mn: compound(&alias, "__mn"),
        mx: compound(&alias, "__mx"),
        n: compound(&alias, "__n"),
        nn: compound(&alias, "__nn"),
        empty: is_null(compound(&alias, "__m")),
    };
    let replacement = any_all_case(op, quant_any, &left, &summaries);
    let mut out = CorrOut::new(
        vec![JoinSpec {
            derived,
            alias: alias.clone(),
            on,
            asof: false,
        }],
        replacement,
    );
    if matches!(pos, Pos::Having | Pos::OrderBy) && grouped(sel) {
        out.group_by_extra = CorrOut::derived_refs(&out.replacement, &[alias]);
    }
    Some(out)
}

fn plan_in_like(
    left: &sast::Expr,
    q: &sast::Query,
    negated: bool,
    outer: &HashSet<String>,
) -> Option<CorrOut> {
    // The left operand is referenced several times below (join ON plus
    // the CASE); a left operand carrying its own subquery must first
    // be decorrelated by the scalar planner (next loop iteration).
    if contains_subquery(left) {
        return None;
    }
    let info = analyze_corr(q, outer, false)?;
    if info.inner_grouped || info.inner_having {
        return None;
    }
    let inner_sel = inner_select(q)?;
    let v = single_proj_expr(inner_sel)?;
    if has_outer_qualified(&v, outer) || contains_subquery(&v) {
        return None;
    }
    if !info.mixed.is_empty() {
        return None;
    }
    let inner_aliases = inner_aliases_of(q);
    // Both IN and NOT IN use an equality-marker join plus a per-key
    // has-NULL join, and an exactly-three-valued CASE (the earlier
    // boolean replacements were only WHERE-filter-equivalent: they
    // returned FALSE where PostgreSQL returns NULL for a NULL left
    // operand or a NULL element in a non-empty set, which leaks into
    // the SELECT list / CASE / HAVING positions). The CASE checks the
    // empty correlated set (`__m_b IS NULL`, i.e. no group row matched
    // the correlation keys) BEFORE the NULL-left branch, reproducing
    // PostgreSQL's empty-set identity: `x IN (∅)` is FALSE and
    // `x NOT IN (∅)` is TRUE even when `x` is NULL.
    let alias_a = fresh_alias(outer, &inner_aliases);
    let mut outer_a = outer.clone();
    outer_a.insert(alias_a.clone());
    let alias_b = fresh_alias(&outer_a, &inner_aliases);
    let mut proj_a = key_projection(&info);
    proj_a.push(proj_as(v.clone(), "__v"));
    proj_a.push(proj_as(long_lit(1), "__m"));
    let derived_a = build_derived(q, &info, proj_a, true, false, false);
    let on_a = and2(
        on_for_pairs(&alias_a, &info),
        binop(
            compound(&alias_a, "__v"),
            sast::BinaryOperator::Eq,
            left.clone(),
        ),
    );
    let hasnull_agg = call(
        "sum",
        vec![case_expr(
            vec![(is_null(v.clone()), long_lit(1))],
            long_lit(0),
        )],
    );
    let mut proj_b = key_projection(&info);
    proj_b.push(proj_as(long_lit(1), "__m"));
    proj_b.push(proj_as(hasnull_agg, "__hn"));
    let derived_b = build_derived(q, &info, proj_b, false, true, false);
    let on_b = on_for_pairs(&alias_b, &info);
    let (on_match, on_empty) = if negated {
        (false, true)
    } else {
        (true, false)
    };
    let replacement = case_expr(
        vec![
            (is_not_null(compound(&alias_a, "__m")), bool_lit(on_match)),
            (is_null(compound(&alias_b, "__m")), bool_lit(on_empty)),
            (is_null(left.clone()), null_lit()),
            (
                binop(
                    compound(&alias_b, "__hn"),
                    sast::BinaryOperator::Gt,
                    long_lit(0),
                ),
                null_lit(),
            ),
        ],
        bool_lit(on_empty),
    );
    Some(CorrOut::new(
        vec![
            JoinSpec {
                derived: derived_a,
                alias: alias_a,
                on: on_a,
                asof: false,
            },
            JoinSpec {
                derived: derived_b,
                alias: alias_b,
                on: on_b,
                asof: false,
            },
        ],
        replacement,
    ))
}

pub(super) fn plan_where_in_like(
    conjunct: &sast::Expr,
    outer: &HashSet<String>,
) -> Option<CorrOut> {
    use sast::BinaryOperator as B;
    match strip_nested(conjunct) {
        sast::Expr::In {
            expr,
            target: sast::InTarget::Subquery(q),
            negated,
            global: false,
        } => plan_in_like(expr, q, *negated, outer),
        sast::Expr::AnyOp {
            left,
            compare_op: B::Eq,
            right,
            ..
        } => plan_in_like(left, as_subquery(right)?, false, outer),
        sast::Expr::AllOp {
            left,
            compare_op: B::NotEq,
            right,
        } => plan_in_like(left, as_subquery(right)?, true, outer),
        _ => None,
    }
}

/// Correlated `IN` / `NOT IN` / `= ANY` / `<> ALL` in a general
/// expression position (inside `NOT(...)`, `CASE`, the projection,
/// ...), as opposed to the top-level WHERE conjunct fast path in
/// `plan_where_in_like`. The replacement is the exact three-valued
/// CASE from `plan_in_like`, so NULL-producing positions (SELECT
/// list, CASE results) match PostgreSQL, not just WHERE filtering.
pub(super) fn plan_in_like_expr(
    cand: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<CorrOut> {
    use sast::BinaryOperator as B;
    if !pos.allowed(sel) {
        return None;
    }
    match strip_nested(cand) {
        sast::Expr::In {
            expr,
            target: sast::InTarget::Subquery(q),
            negated,
            global: false,
        } => plan_in_like(expr, q, *negated, outer),
        sast::Expr::AnyOp {
            left,
            compare_op: B::Eq,
            right,
            ..
        } => plan_in_like(left, as_subquery(right)?, false, outer),
        sast::Expr::AllOp {
            left,
            compare_op: B::NotEq,
            right,
            ..
        } => plan_in_like(left, as_subquery(right)?, true, outer),
        _ => None,
    }
}

/// Collect candidate nodes of the wanted kinds in `expr` (post-order,
/// clones). Subquery *interiors* are not walked (they are not Expr
/// children), so candidates are exactly this level's nodes.
pub(super) fn collect_candidates(expr: &sast::Expr, what: u32) -> Vec<sast::Expr> {
    let mut out = Vec::new();
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        let hit = match what {
            0 => matches!(e, sast::Expr::Exists { .. }),
            1 => matches!(e, sast::Expr::AnyOp { .. } | sast::Expr::AllOp { .. }),
            3 => matches!(
                e,
                sast::Expr::In {
                    target: sast::InTarget::Subquery(_),
                    global: false,
                    ..
                }
            ),
            _ => matches!(e, sast::Expr::Subquery(_)),
        };
        if hit {
            out.push(e.clone());
        }
        Ok(())
    });
    out
}

/// Iterative AND-split yielding references (the `pg_compat` version
/// clones each conjunct; used on the untrusted outer `WHERE` here so
/// a 500-deep OR conjunct is never cloned during the scan).
pub(super) fn split_and_refs<'a>(expr: &'a sast::Expr, out: &mut Vec<&'a sast::Expr>) {
    let mut stack: Vec<&sast::Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            sast::Expr::BinaryOp {
                left,
                op: sast::BinaryOperator::And,
                right,
            } => {
                stack.push(right);
                stack.push(left);
            }
            other => out.push(other),
        }
    }
}

/// Replace the first node structurally equal to `target`. Equality
/// (not `to_string`) so pathological chains do not recurse through
/// `Display` on the whole tree for every visited node.
pub(super) fn replace_first_eq(
    expr: &mut sast::Expr,
    target: &sast::Expr,
    replacement: &sast::Expr,
) -> bool {
    let mut done = false;
    let _ = walk_expr_mut(expr, &mut |e: &mut sast::Expr| {
        if !done && *e == *target {
            *e = replacement.clone();
            done = true;
        }
        Ok(())
    });
    done
}

// --- uncorrelated ANY/ALL -----------------------------------------------------

fn clone_q_with_proj(q: &sast::Query, proj_expr: sast::Expr) -> sast::Query {
    let mut c = q.clone();
    if let sast::SetExpr::Select(sel) = &mut *c.body {
        sel.projection = vec![proj_as(proj_expr, "__s")];
    }
    c
}

fn summary_scalars(q: &sast::Query) -> Option<SummaryRefs> {
    if q.limit_clause.is_some() || q.fetch.is_some() {
        return None;
    }
    let inner_sel = inner_select(q)?;
    if grouped(inner_sel) || inner_sel.having.is_some() {
        return None;
    }
    let v = single_proj_expr(inner_sel)?;
    if contains_subquery(&v) {
        return None;
    }
    let mn_q = clone_q_with_proj(q, call("min", vec![v.clone()]));
    let mx_q = clone_q_with_proj(q, call("max", vec![v.clone()]));
    let n_q = clone_q_with_proj(q, call_count_star());
    let nn_q = clone_q_with_proj(q, call("count", vec![v]));
    let n_expr = sast::Expr::Subquery(Box::new(n_q));
    Some(SummaryRefs {
        mn: sast::Expr::Subquery(Box::new(mn_q)),
        mx: sast::Expr::Subquery(Box::new(mx_q)),
        nn: sast::Expr::Subquery(Box::new(nn_q)),
        empty: binop(n_expr.clone(), sast::BinaryOperator::Eq, long_lit(0)),
        n: n_expr,
    })
}

/// `(left, op, is_any, elements)` for `<left> <op> ANY|ALL(<array>)`
/// whose right side is an `ARRAY[...]` literal or a constant array
/// (`'{1,2}'::int[]`); `None` for subquery/column right sides.
fn extracted_array_rhs(
    e: &sast::Expr,
) -> Option<(sast::Expr, sast::BinaryOperator, bool, Vec<sast::Expr>)> {
    let (left, op, any, right) = match e {
        sast::Expr::AnyOp {
            left,
            compare_op,
            right,
            ..
        } => ((**left).clone(), compare_op.clone(), true, right.as_ref()),
        sast::Expr::AllOp {
            left,
            compare_op,
            right,
        } => ((**left).clone(), compare_op.clone(), false, right.as_ref()),
        _ => return None,
    };
    let elems = match strip_nested(right) {
        sast::Expr::Array(arr) => arr.elem.clone(),
        other => match eval_const(other)? {
            ConstVal::Array(vals) => vals.iter().map(const_to_expr).collect::<Option<Vec<_>>>()?,
            _ => return None,
        },
    };
    Some((left, op, any, elems))
}

pub(super) fn transform_any_uncorr_in_expr(expr: &mut sast::Expr, corr_aliases: &HashSet<String>) {
    use sast::BinaryOperator as B;
    let _ = walk_expr_mut(expr, &mut |e: &mut sast::Expr| {
        // Extract owned pieces first so the assignment below cannot
        // conflict with borrows of `e`.
        let extracted = match &*e {
            sast::Expr::AnyOp {
                left,
                compare_op,
                right,
                ..
            } => Some((
                (**left).clone(),
                compare_op.clone(),
                true,
                as_subquery(right).cloned(),
            )),
            sast::Expr::AllOp {
                left,
                compare_op,
                right,
            } => Some((
                (**left).clone(),
                compare_op.clone(),
                false,
                as_subquery(right).cloned(),
            )),
            _ => None,
        };
        let Some((left, op, quant_any, Some(q))) = extracted.clone() else {
            // Not a subquery right side: an ARRAY[...] literal (or a
            // constant array text cast) folds to an OR/AND chain of
            // the comparison, which reproduces PostgreSQL's
            // three-valued ANY/ALL exactly (empty array -> the
            // identity FALSE/TRUE).
            if let Some((l, o, any, elems)) = extracted_array_rhs(&*e) {
                if !matches!(
                    o,
                    sast::BinaryOperator::Eq
                        | sast::BinaryOperator::NotEq
                        | sast::BinaryOperator::Gt
                        | sast::BinaryOperator::GtEq
                        | sast::BinaryOperator::Lt
                        | sast::BinaryOperator::LtEq
                ) {
                    return Ok(());
                }
                if contains_subquery(&l) {
                    return Ok(());
                }
                *e = if elems.is_empty() {
                    bool_lit(!any)
                } else {
                    let joiner = if any { B::Or } else { B::And };
                    let mut it = elems.into_iter();
                    let first = binop(l.clone(), o.clone(), it.next().expect("non-empty"));
                    it.fold(first, |acc, elem| {
                        binop(acc, joiner.clone(), binop(l.clone(), o.clone(), elem))
                    })
                };
            }
            return Ok(());
        };
        // Correlated to this (or an enclosing) select: leave for the
        // decorrelation pass / planner refusal.
        let qtext = q.to_string().to_ascii_lowercase();
        if corr_aliases
            .iter()
            .any(|a| text_refs_alias(&qtext, &a.to_ascii_lowercase()))
        {
            return Ok(());
        }
        // Rewriting duplicates the left operand; refuse shapes with
        // their own subqueries (bounded blow-up, clear refusal).
        if left.to_string().contains("SELECT") {
            return Ok(());
        }
        if quant_any && op == B::Eq {
            *e = sast::Expr::In {
                expr: Box::new(left),
                target: sast::InTarget::Subquery(Box::new(q)),
                negated: false,
                global: false,
            };
            return Ok(());
        }
        if !quant_any && op == B::NotEq {
            *e = sast::Expr::In {
                expr: Box::new(left),
                target: sast::InTarget::Subquery(Box::new(q)),
                negated: true,
                global: false,
            };
            return Ok(());
        }
        if !matches!(op, B::Gt | B::GtEq | B::Lt | B::LtEq | B::NotEq | B::Eq) {
            return Ok(());
        }
        if let Some(summaries) = summary_scalars(&q) {
            *e = any_all_case(op, quant_any, &left, &summaries);
        }
        Ok(())
    });
}
