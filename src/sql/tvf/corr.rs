use super::*;

// ---------------------------------------------------------------------------
// Argument helpers for the traversal
// ---------------------------------------------------------------------------

pub(super) fn grouped(sel: &sast::Select) -> bool {
    match &sel.group_by {
        sast::GroupByExpr::Expressions(v, _) => !v.is_empty(),
        sast::GroupByExpr::All(_) => true,
    }
}

pub(super) fn has_wildcard(sel: &sast::Select) -> bool {
    sel.projection.iter().any(|i| {
        matches!(
            i,
            sast::SelectItem::Wildcard(_) | sast::SelectItem::QualifiedWildcard(_, _)
        )
    })
}

pub(super) fn sel_aliases(sel: &sast::Select) -> HashSet<String> {
    let mut out = HashSet::new();
    for tfj in &sel.from {
        corr_aliases_of_twj(tfj, &mut out);
    }
    out
}

pub(super) fn contains_subquery(expr: &sast::Expr) -> bool {
    let mut found = false;
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        if matches!(e, sast::Expr::Subquery(_) | sast::Expr::Exists { .. })
            || matches!(
                e,
                sast::Expr::In {
                    target: sast::InTarget::Subquery(_),
                    ..
                }
            )
        {
            found = true;
        }
        Ok(())
    });
    found
}

/// `(has_aggregate, has_window)` over a function-call walk.
pub(super) fn agg_window_flags(expr: &sast::Expr) -> (bool, bool) {
    let (mut agg, mut win) = (false, false);
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        if let sast::Expr::Function(f) = e {
            if f.over.is_some() {
                win = true;
            }
            let name = obj_last(&f.name);
            if AggFunc::from_name(&name).is_some() {
                agg = true;
            }
        }
        Ok(())
    });
    (agg, win)
}

pub(super) fn has_outer_qualified(expr: &sast::Expr, outer: &HashSet<String>) -> bool {
    let (qualified, _) = corr_refs(expr);
    qualified.iter().any(|q| outer.contains(q))
}

/// The single projection expression of a select (alias stripped), if
/// the projection is exactly one plain expression.
pub(super) fn single_proj_expr(sel: &sast::Select) -> Option<sast::Expr> {
    match sel.projection.as_slice() {
        [sast::SelectItem::UnnamedExpr(e)] => Some(e.clone()),
        [sast::SelectItem::ExprWithAlias { expr, .. }] => Some(expr.clone()),
        _ => None,
    }
}

pub(super) fn inner_select(q: &sast::Query) -> Option<&sast::Select> {
    match q.body.as_ref() {
        sast::SetExpr::Select(sel) => Some(sel.as_ref()),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Correlated-subquery analysis (shared by all decorrelations)
// ---------------------------------------------------------------------------

pub(super) struct CorrInfo {
    pub(super) pairs: Vec<(sast::Expr, sast::Expr)>, // (inner, outer)
    pub(super) inner_only: Vec<sast::Expr>,
    pub(super) outer_only: Vec<sast::Expr>,
    /// Mixed comparison conjuncts `<inner> <op> <outer>` (or the
    /// swapped form): the inner side is projected as `__m{k}` in the
    /// derived table and the comparison moves to the join `ON`.
    /// Only exact for ungrouped derived tables (EXISTS, LIMIT 1
    /// scalars); grouped planners decline when this is non-empty.
    pub(super) mixed: Vec<MixedCond>,
    pub(super) inner_grouped: bool,
    pub(super) inner_having: bool,
}

#[derive(Clone)]
pub(super) struct MixedCond {
    pub(super) inner: sast::Expr,
    pub(super) op: sast::BinaryOperator,
    pub(super) outer: sast::Expr,
    /// `true` when the original conjunct was `<inner> <op> <outer>`.
    pub(super) inner_is_left: bool,
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum SideClass {
    Inner,
    Outer,
    Const,
    Mixed,
}

pub(super) fn side_class(
    e: &sast::Expr,
    inner: &HashSet<String>,
    outer: &HashSet<String>,
) -> SideClass {
    let (qualified, unqual) = corr_refs(e);
    let has_i = qualified.iter().any(|q| inner.contains(q));
    let has_o = qualified.iter().any(|q| outer.contains(q));
    let has_other = qualified
        .iter()
        .any(|q| !inner.contains(q) && !outer.contains(q));
    if has_other || (has_i && has_o) {
        return SideClass::Mixed;
    }
    if has_i {
        return SideClass::Inner;
    }
    if has_o {
        // An unqualified reference next to an outer qualifier is
        // ambiguous (it might be an outer column of the same name).
        return if unqual.is_empty() {
            SideClass::Outer
        } else {
            SideClass::Mixed
        };
    }
    if !unqual.is_empty() {
        SideClass::Inner
    } else {
        SideClass::Const
    }
}

fn tf_is_srf(tf: &sast::TableFactor) -> bool {
    match tf {
        sast::TableFactor::TableFunction { .. } => true,
        sast::TableFactor::Function { .. } => true,
        sast::TableFactor::Table { args, .. } => {
            matches!(args, Some(a) if !a.args.is_empty())
        }
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            tf_is_srf(&table_with_joins.relation)
                || table_with_joins
                    .joins
                    .iter()
                    .any(|j| tf_is_srf(&j.relation))
        }
        sast::TableFactor::UNNEST { .. } => true,
        _ => false,
    }
}

/// Analyse a subquery's WHERE into equality correlation pairs plus
/// inner-only / outer-only conjuncts. Returns `None` for every shape
/// the join decorrelation cannot reproduce exactly (see module docs).
pub(super) fn analyze_corr(
    q: &sast::Query,
    outer: &HashSet<String>,
    allow_simple_limit: bool,
) -> Option<CorrInfo> {
    if q.order_by.is_some() || q.fetch.is_some() || !q.locks.is_empty() {
        return None;
    }
    if q.limit_clause.is_some() {
        if !allow_simple_limit {
            return None;
        }
        match &q.limit_clause {
            Some(sast::LimitClause::LimitOffset {
                offset: None,
                limit_by,
                ..
            }) if limit_by.is_empty() => {}
            _ => return None,
        }
    }
    let inner_sel = inner_select(q)?;
    if !inner_sel.lateral_views.is_empty() || inner_sel.prewhere.is_some() {
        return None;
    }
    let mut inner_aliases: HashSet<String> = HashSet::new();
    for tfj in &inner_sel.from {
        corr_aliases_of_twj(tfj, &mut inner_aliases);
    }
    if inner_aliases.is_empty() || inner_aliases.iter().any(|a| outer.contains(a)) {
        return None;
    }
    // Unrewritten SRF factors cannot survive into a derived table.
    if inner_sel
        .from
        .iter()
        .any(|tfj| tf_is_srf(&tfj.relation) || tfj.joins.iter().any(|j| tf_is_srf(&j.relation)))
    {
        return None;
    }
    let mut conjuncts: Vec<sast::Expr> = Vec::new();
    if let Some(sel_e) = &inner_sel.selection {
        corr_split_and(sel_e, &mut conjuncts);
    }
    let mut pairs = Vec::new();
    let mut inner_only = Vec::new();
    let mut outer_only = Vec::new();
    let mut mixed = Vec::new();
    for c in &conjuncts {
        let c = strip_nested(c).clone();
        match &c {
            sast::Expr::BinaryOp {
                left,
                op: sast::BinaryOperator::Eq,
                right,
            } => {
                let lc = side_class(left, &inner_aliases, outer);
                let rc = side_class(right, &inner_aliases, outer);
                use SideClass::{Const, Inner, Outer};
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
            sast::Expr::BinaryOp { left, op, right }
                if matches!(
                    op,
                    sast::BinaryOperator::Lt
                        | sast::BinaryOperator::LtEq
                        | sast::BinaryOperator::Gt
                        | sast::BinaryOperator::GtEq
                        | sast::BinaryOperator::NotEq
                ) && !contains_subquery(&c) =>
            {
                use SideClass::{Const, Inner, Outer};
                match (
                    side_class(left, &inner_aliases, outer),
                    side_class(right, &inner_aliases, outer),
                ) {
                    (Inner, Outer) => mixed.push(MixedCond {
                        inner: (**left).clone(),
                        op: op.clone(),
                        outer: (**right).clone(),
                        inner_is_left: true,
                    }),
                    (Outer, Inner) => mixed.push(MixedCond {
                        inner: (**right).clone(),
                        op: op.clone(),
                        outer: (**left).clone(),
                        inner_is_left: false,
                    }),
                    (Inner, Inner) | (Inner, Const) | (Const, Inner) | (Const, Const) => {
                        inner_only.push(c.clone())
                    }
                    (Outer, Outer) | (Outer, Const) | (Const, Outer) => outer_only.push(c.clone()),
                    _ => return None,
                }
            }
            _ => match side_class(&c, &inner_aliases, outer) {
                SideClass::Inner | SideClass::Const => inner_only.push(c.clone()),
                SideClass::Outer => outer_only.push(c.clone()),
                SideClass::Mixed => return None,
            },
        }
    }
    if pairs.is_empty() && outer_only.is_empty() && mixed.is_empty() {
        // Uncorrelated (or correlated only in ways we refuse): the
        // planner's own subquery handling / error stays in charge.
        return None;
    }
    Some(CorrInfo {
        pairs,
        inner_only,
        outer_only,
        mixed,
        inner_grouped: grouped(inner_sel),
        inner_having: inner_sel.having.is_some(),
    })
}

/// Build the decorrelation derived table: a clone of the subquery
/// with a replaced projection/selection, optional `DISTINCT`, an
/// optional `GROUP BY` on the correlation keys, and the original
/// `HAVING` when `keep_having` (scalar aggregates).
pub(super) fn build_derived(
    q: &sast::Query,
    info: &CorrInfo,
    proj: Vec<sast::SelectItem>,
    distinct: bool,
    group_by_keys: bool,
    keep_having: bool,
) -> sast::Query {
    let mut derived = q.clone();
    derived.order_by = None;
    derived.limit_clause = None;
    derived.fetch = None;
    if let sast::SetExpr::Select(sel) = &mut *derived.body {
        sel.projection = proj;
        sel.selection = corr_and_of(info.inner_only.clone());
        sel.distinct = if distinct {
            Some(sast::Distinct::Distinct)
        } else {
            None
        };
        sel.group_by = if group_by_keys {
            sast::GroupByExpr::Expressions(
                info.pairs.iter().map(|(i, _)| i.clone()).collect(),
                Vec::new(),
            )
        } else {
            sast::GroupByExpr::Expressions(Vec::new(), Vec::new())
        };
        if !keep_having {
            sel.having = None;
        }
    }
    derived
}

pub(super) struct JoinSpec {
    pub(super) derived: sast::Query,
    pub(super) alias: String,
    pub(super) on: sast::Expr,
    /// Emit an ASOF join (the `on` expression is the match condition:
    /// equality keys plus one `right_ts <= left_ts` comparison) instead
    /// of a LEFT JOIN. Used by the as-of LIMIT 1 scalar planner.
    pub(super) asof: bool,
}

pub(super) struct CorrOut {
    pub(super) joins: Vec<JoinSpec>,
    pub(super) replacement: sast::Expr,
    /// Extra GROUP BY expressions to append when the replacement is
    /// applied in HAVING / ORDER BY of a grouped outer select (the
    /// derived columns, functionally determined by the group keys).
    pub(super) group_by_extra: Vec<sast::Expr>,
}

impl CorrOut {
    pub(super) fn new(joins: Vec<JoinSpec>, replacement: sast::Expr) -> Self {
        CorrOut {
            joins,
            replacement,
            group_by_extra: Vec::new(),
        }
    }
    /// Derived-alias compound columns referenced by `expr`.
    pub(super) fn derived_refs(expr: &sast::Expr, aliases: &[String]) -> Vec<sast::Expr> {
        let mut out: Vec<sast::Expr> = Vec::new();
        let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
            if let sast::Expr::CompoundIdentifier(parts) = e {
                if parts.len() == 2
                    && aliases
                        .iter()
                        .any(|a| a.eq_ignore_ascii_case(&parts[0].value))
                    && !out.contains(e)
                {
                    out.push(e.clone());
                }
            }
            Ok(())
        });
        out
    }
}

pub(super) fn fresh_alias(outer: &HashSet<String>, inner: &HashSet<String>) -> String {
    for k in 0..1000 {
        let a = format!("__esq_{k}");
        if !outer.contains(&a) && !inner.contains(&a) {
            return a;
        }
    }
    "__esq_x".to_string()
}

pub(super) fn inner_aliases_of(q: &sast::Query) -> HashSet<String> {
    let mut out = HashSet::new();
    if let Some(sel) = inner_select(q) {
        for tfj in &sel.from {
            corr_aliases_of_twj(tfj, &mut out);
        }
    }
    out
}

/// `alias.__k{i} = <outer expr>` for every pair, plus outer-only
/// conjuncts, ANDed together.
pub(super) fn on_for_pairs(alias: &str, info: &CorrInfo) -> sast::Expr {
    let mut parts: Vec<sast::Expr> = Vec::new();
    for (k, (_, outer_e)) in info.pairs.iter().enumerate() {
        parts.push(binop(
            compound(alias, &format!("__k{k}")),
            sast::BinaryOperator::Eq,
            outer_e.clone(),
        ));
    }
    for (k, m) in info.mixed.iter().enumerate() {
        let col = compound(alias, &format!("__m{k}"));
        parts.push(if m.inner_is_left {
            binop(col, m.op.clone(), m.outer.clone())
        } else {
            binop(m.outer.clone(), m.op.clone(), col)
        });
    }
    parts.extend(info.outer_only.iter().cloned());
    corr_and_of(parts).unwrap_or_else(|| bool_lit(true))
}

/// Projection of the mixed inner expressions as `__m{k}` columns.
pub(super) fn mixed_projection(info: &CorrInfo) -> Vec<sast::SelectItem> {
    info.mixed
        .iter()
        .enumerate()
        .map(|(k, m)| proj_as(m.inner.clone(), &format!("__m{k}")))
        .collect()
}

/// Build a `row_number() OVER (PARTITION BY <parts> ORDER BY <orders>)`
/// call node by parsing a generated fragment (robust across
/// sqlparser shapes). `orders` are `(expr, desc, nulls_first)`.
pub(super) fn row_number_call(
    partition_by: &[sast::Expr],
    orders: &[(sast::Expr, bool, Option<bool>)],
) -> Option<sast::Expr> {
    let mut spec: Vec<String> = Vec::new();
    if !partition_by.is_empty() {
        spec.push(format!(
            "PARTITION BY {}",
            partition_by
                .iter()
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if !orders.is_empty() {
        let items: Vec<String> = orders
            .iter()
            .map(|(e, desc, nf)| {
                let mut s = e.to_string();
                s.push_str(if *desc { " DESC" } else { " ASC" });
                match nf {
                    Some(true) => s.push_str(" NULLS FIRST"),
                    Some(false) => s.push_str(" NULLS LAST"),
                    None => {}
                }
                s
            })
            .collect();
        spec.push(format!("ORDER BY {}", items.join(", ")));
    }
    let sql = format!("SELECT row_number() OVER ({}) AS __rn", spec.join(" "));
    let dialect = GenericDialect {};
    let parsed = Parser::parse_sql(&dialect, &sql).ok()?;
    if let Some(sast::Statement::Query(q)) = parsed.into_iter().next() {
        if let sast::SetExpr::Select(sel) = q.body.as_ref() {
            if let Some(sast::SelectItem::ExprWithAlias { expr, .. }) = sel.projection.first() {
                return Some(expr.clone());
            }
        }
    }
    None
}

/// Wrap a derived table carrying a `__rn` row_number column in
/// `SELECT * FROM (...) __rnw WHERE __rnw.__rn = <rank>`, so the
/// *derived side itself* materialises only the ranked row(s)
/// (one per partition). Without the wrapper the outer join's
/// `__rn = <rank>` conjunct is a residual filter evaluated for
/// every same-key candidate pair — O(outer × group-size) probes
/// (measured quadratic at 1M×1M). Same pattern as the LATERAL
/// decorrelation below. `None` declines so callers can fall back
/// to the unfiltered derived + ON-conjunct form.
pub(super) fn wrap_rank_filter(derived: sast::Query, rank: i64) -> Option<sast::Query> {
    let wrap_alias = "__rnw";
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
            subquery: Box::new(derived),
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
    outer_sel.selection = Some(binop(
        compound(wrap_alias, "__rn"),
        sast::BinaryOperator::Eq,
        long_lit(rank),
    ));
    Some(sast::Query {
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
    })
}

/// Build a `<NAME>(<arg>)` aggregate call node by parsing a
/// generated fragment (same robust-across-shapes trick as
/// `row_number_call`).
pub(super) fn agg_call(name: &str, arg: &sast::Expr) -> Option<sast::Expr> {
    let sql = format!("SELECT {name}({arg}) AS __a");
    let dialect = GenericDialect {};
    let parsed = Parser::parse_sql(&dialect, &sql).ok()?;
    if let Some(sast::Statement::Query(q)) = parsed.into_iter().next() {
        if let sast::SetExpr::Select(sel) = q.body.as_ref() {
            if let Some(sast::SelectItem::ExprWithAlias { expr, .. }) = sel.projection.first() {
                return Some(expr.clone());
            }
        }
    }
    None
}

/// `count(*)` call node (parse-helper like `agg_call`).
pub(super) fn count_star_call() -> Option<sast::Expr> {
    let dialect = GenericDialect {};
    let parsed = Parser::parse_sql(&dialect, "SELECT count(*) AS __a").ok()?;
    if let Some(sast::Statement::Query(q)) = parsed.into_iter().next() {
        if let sast::SetExpr::Select(sel) = q.body.as_ref() {
            if let Some(sast::SelectItem::ExprWithAlias { expr, .. }) = sel.projection.first() {
                return Some(expr.clone());
            }
        }
    }
    None
}

/// Zero-argument call node `<name>()` (parse-helper like `agg_call`).
pub(super) fn zero_arg_call(name: &str) -> Option<sast::Expr> {
    let sql = format!("SELECT {name}() AS __a");
    let dialect = GenericDialect {};
    let parsed = Parser::parse_sql(&dialect, &sql).ok()?;
    if let Some(sast::Statement::Query(q)) = parsed.into_iter().next() {
        if let sast::SetExpr::Select(sel) = q.body.as_ref() {
            if let Some(sast::SelectItem::ExprWithAlias { expr, .. }) = sel.projection.first() {
                return Some(expr.clone());
            }
        }
    }
    None
}

pub(super) fn key_projection(info: &CorrInfo) -> Vec<sast::SelectItem> {
    info.pairs
        .iter()
        .enumerate()
        .map(|(k, (inner_e, _))| proj_as(inner_e.clone(), &format!("__k{k}")))
        .collect()
}

pub(super) fn join_from_spec(j: JoinSpec) -> sast::Join {
    sast::Join {
        relation: sast::TableFactor::Derived {
            lateral: false,
            subquery: Box::new(j.derived),
            alias: Some(sast::TableAlias {
                explicit: false,
                name: ident(&j.alias),
                columns: Vec::new(),
                at: None,
            }),
            sample: None,
        },
        global: false,
        join_operator: if j.asof {
            sast::JoinOperator::AsOf {
                match_condition: j.on,
                constraint: sast::JoinConstraint::None,
            }
        } else {
            sast::JoinOperator::Left(sast::JoinConstraint::On(j.on))
        },
    }
}

pub(super) fn push_joins(sel: &mut sast::Select, joins: Vec<JoinSpec>) {
    if let Some(first) = sel.from.first_mut() {
        for j in joins {
            first.joins.push(join_from_spec(j));
        }
    }
}

/// Append derived-column GROUP BY extras (HAVING / ORDER BY of a
/// grouped select) so grouped validation sees the replacement's
/// columns as group expressions.
pub(super) fn append_group_extras(sel: &mut sast::Select, extras: Vec<sast::Expr>) {
    if extras.is_empty() {
        return;
    }
    if let sast::GroupByExpr::Expressions(exprs, _) = &mut sel.group_by {
        for e in extras {
            if !exprs.iter().any(|x| x == &e) {
                exprs.push(e);
            }
        }
    }
}

/// Whether the outer select may receive a decorrelation join for a
/// subquery sitting in the projection: the outer query must not be
/// aggregated/grouped (a plain derived column is not a group key).
pub(super) fn outer_nonagg(sel: &sast::Select) -> bool {
    if grouped(sel) || sel.having.is_some() {
        return false;
    }
    sel.projection.iter().all(|item| {
        let e = match item {
            sast::SelectItem::UnnamedExpr(e) => e,
            sast::SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => return true,
        };
        let (agg, win) = agg_window_flags(e);
        !agg && !win
    })
}

// --- ANY/ALL CASE templates -------------------------------------------------

pub(super) struct SummaryRefs {
    pub(super) mn: sast::Expr,
    pub(super) mx: sast::Expr,
    pub(super) n: sast::Expr,
    pub(super) nn: sast::Expr,
    pub(super) empty: sast::Expr,
}

/// The exactly-equivalent `CASE` for `<left> <op> ANY|ALL (summaries)`.
///
/// Let the non-null values of the set have min `mn` and max `mx`,
/// `n = count(*)`, `nn = count(v)`. For ordering operators the
/// quantifier reduces to a single comparison against `mn`/`mx`; the
/// remaining branches reproduce PostgreSQL's three-valued logic
/// (empty set, NULL left operand, NULL elements). `<> ANY` needs
/// "some value differs" (`mn <op> L OR mx <op> L`); `= ALL` needs
/// "not all equal" (some summary differs from `L`).
pub(super) fn any_all_case(
    op: sast::BinaryOperator,
    quant_any: bool,
    left: &sast::Expr,
    s: &SummaryRefs,
) -> sast::Expr {
    use sast::BinaryOperator as B;
    let l = || left.clone();
    let hasnull = || binop(s.n.clone(), B::Gt, s.nn.clone());
    let null_guard = || or2(is_null(l()), hasnull());
    if quant_any {
        match op {
            B::Gt | B::GtEq | B::Lt | B::LtEq => {
                let (summary, sop) = if matches!(op, B::Gt | B::GtEq) {
                    (s.mn.clone(), op)
                } else {
                    (s.mx.clone(), op)
                };
                case_expr(
                    vec![
                        (s.empty.clone(), bool_lit(false)),
                        (binop(l(), sop, summary), bool_lit(true)),
                        (null_guard(), null_lit()),
                    ],
                    bool_lit(false),
                )
            }
            B::NotEq => case_expr(
                vec![
                    (s.empty.clone(), bool_lit(false)),
                    (
                        or2(
                            binop(s.mn.clone(), B::NotEq, l()),
                            binop(s.mx.clone(), B::NotEq, l()),
                        ),
                        bool_lit(true),
                    ),
                    (null_guard(), null_lit()),
                ],
                bool_lit(false),
            ),
            _ => bool_lit(false),
        }
    } else {
        match op {
            B::Gt | B::GtEq | B::Lt | B::LtEq => {
                // false iff some value violates the comparison.
                let (summary, sop) = match op {
                    B::Gt => (s.mx.clone(), B::GtEq),
                    B::GtEq => (s.mx.clone(), B::Gt),
                    B::Lt => (s.mn.clone(), B::LtEq),
                    _ => (s.mn.clone(), B::Lt),
                };
                case_expr(
                    vec![
                        (s.empty.clone(), bool_lit(true)),
                        (binop(summary, sop, l()), bool_lit(false)),
                        (null_guard(), null_lit()),
                    ],
                    bool_lit(true),
                )
            }
            B::Eq => case_expr(
                vec![
                    (s.empty.clone(), bool_lit(true)),
                    (is_null(l()), null_lit()),
                    (
                        or2(
                            and2(
                                is_not_null(s.mn.clone()),
                                binop(s.mn.clone(), B::NotEq, l()),
                            ),
                            and2(
                                is_not_null(s.mx.clone()),
                                binop(s.mx.clone(), B::NotEq, l()),
                            ),
                        ),
                        bool_lit(false),
                    ),
                    (hasnull(), null_lit()),
                ],
                bool_lit(true),
            ),
            _ => bool_lit(true),
        }
    }
}
