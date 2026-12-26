use super::*;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum FieldExprs {
    Selection,
    Projection,
    Having,
}

pub(super) fn try_field_planners(
    expr: &sast::Expr,
    sel: &sast::Select,
    outer: &HashSet<String>,
    pos: Pos,
) -> Option<(sast::Expr, CorrOut)> {
    // EXISTS candidates first (a scalar candidate inside an EXISTS
    // subquery node is never visited — its interior is not walked).
    for cand in collect_candidates(expr, 0) {
        if let Some(out) = plan_exists(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
    }
    for cand in collect_candidates(expr, 1) {
        if let Some(out) = plan_any_corr(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
    }
    // Membership forms the summaries cannot decide: correlated
    // `= ANY` / `<> ALL` and `IN` / `NOT IN` in general positions
    // (projection, CASE, NOT(...)). `plan_any_corr` declines the
    // first two; this planner owns them with the exact CASE.
    for cand in collect_candidates(expr, 1) {
        if let Some(out) = plan_in_like_expr(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
    }
    for cand in collect_candidates(expr, 3) {
        if let Some(out) = plan_in_like_expr(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
    }
    // Scalar candidates that are the right operand of an ANY/ALL are
    // handled by plan_any_corr above; skip them here even when that
    // planner refused (the planner's Unsupported stays, loudly).
    let any_rights: HashSet<String> =
        collect_candidates(expr, 1)
            .iter()
            .filter_map(|c| match c {
                sast::Expr::AnyOp { right, .. } => as_subquery(right)
                    .map(|q| sast::Expr::Subquery(Box::new(q.clone())).to_string()),
                sast::Expr::AllOp { right, .. } => as_subquery(right)
                    .map(|q| sast::Expr::Subquery(Box::new(q.clone())).to_string()),
                _ => None,
            })
            .collect();
    for cand in collect_candidates(expr, 2) {
        if !any_rights.is_empty() && any_rights.contains(&cand.to_string()) {
            continue;
        }
        if let Some(out) = plan_scalar_limit1(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
        // Two-level correlated scalar first: `plan_scalar` would
        // happily decorrelate the middle query alone and strand the
        // innermost subquery (still referencing the outer alias)
        // inside the derived table. The skip-level planner declines
        // every shape without such a conjunct, so this order is safe.
        if let Some(out) = plan_scalar_skip_level(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
        if let Some(out) = plan_scalar(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
        // Non-aggregate scalar without LIMIT: exactly one value or
        // the PostgreSQL cardinality error (21000).
        if let Some(out) = plan_scalar_cardinality(&cand, sel, outer, pos) {
            return Some((cand, out));
        }
    }
    None
}

/// First `count(DISTINCT (e1, ..., en))` (n >= 2) in `expr` whose
/// tuple elements contain no aggregates, windows or subqueries.
/// Returns (elements, FILTER expr, the whole node for replacement).
pub(super) fn find_tuple_count(
    expr: &sast::Expr,
) -> Option<(Vec<sast::Expr>, Option<sast::Expr>, sast::Expr)> {
    let mut found: Option<(Vec<sast::Expr>, Option<sast::Expr>, sast::Expr)> = None;
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        if found.is_some() {
            return Ok(());
        }
        if let sast::Expr::Function(f) = e {
            if obj_last(&f.name) == "count" && f.over.is_none() && f.within_group.is_empty() {
                if let sast::FunctionArguments::List(list) = &f.args {
                    if matches!(
                        list.duplicate_treatment,
                        Some(sast::DuplicateTreatment::Distinct)
                    ) && list.args.len() == 1
                    {
                        if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(a)) =
                            &list.args[0]
                        {
                            if let sast::Expr::Tuple(elems) = strip_nested(a) {
                                if elems.len() >= 2
                                    && elems.iter().all(|el| {
                                        !contains_subquery(el) && {
                                            let (agg, win) = agg_window_flags(el);
                                            !agg && !win
                                        }
                                    })
                                {
                                    found = Some((
                                        elems.clone(),
                                        f.filter.as_ref().map(|b| (**b).clone()),
                                        e.clone(),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    });
    found
}

/// `(SELECT count(*) FROM (SELECT DISTINCT <elems> FROM <sel.from>
/// WHERE <sel.selection> AND <filter> AND NOT (all elems NULL)) <alias>)`
/// for the select `sel` (which must be ungrouped; see caller).
pub(super) fn tuple_count_subquery(
    sel: &sast::Select,
    elems: &[sast::Expr],
    filter: Option<&sast::Expr>,
    alias: &str,
) -> sast::Expr {
    let mut inner = sel.clone();
    inner.projection = elems
        .iter()
        .enumerate()
        .map(|(i, e)| proj_as(e.clone(), &format!("__c{i}")))
        .collect();
    let mut parts: Vec<sast::Expr> = Vec::new();
    if let Some(s) = &sel.selection {
        parts.push(s.clone());
    }
    if let Some(fl) = filter {
        parts.push(fl.clone());
    }
    // NOT (every element IS NULL)  ==  OR of IS NOT NULL.
    let not_all_null = elems
        .iter()
        .map(|e| is_not_null(e.clone()))
        .reduce(or2)
        .unwrap_or_else(|| bool_lit(true));
    parts.push(not_all_null);
    inner.selection = corr_and_of(parts);
    inner.distinct = Some(sast::Distinct::Distinct);
    inner.group_by = sast::GroupByExpr::Expressions(Vec::new(), Vec::new());
    inner.having = None;
    inner.qualify = None;
    let inner_q = sast::Query {
        with: None,
        body: Box::new(sast::SetExpr::Select(Box::new(inner))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    };
    let mut outer = sel.clone();
    outer.projection = vec![sast::SelectItem::UnnamedExpr(call_count_star())];
    outer.from = vec![sast::TableWithJoins {
        relation: sast::TableFactor::Derived {
            lateral: false,
            subquery: Box::new(inner_q),
            alias: Some(sast::TableAlias {
                explicit: false,
                name: ident(alias),
                columns: Vec::new(),
                at: None,
            }),
            sample: None,
        },
        joins: Vec::new(),
    }];
    outer.selection = None;
    outer.distinct = None;
    outer.group_by = sast::GroupByExpr::Expressions(Vec::new(), Vec::new());
    outer.having = None;
    outer.qualify = None;
    outer.named_window = Vec::new();
    let outer_q = sast::Query {
        with: None,
        body: Box::new(sast::SetExpr::Select(Box::new(outer))),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    };
    sast::Expr::Subquery(Box::new(outer_q))
}

pub(super) fn transform_any_uncorr_select(
    _rw: &Rewriter,
    sel: &mut sast::Select,
    corr_aliases: &HashSet<String>,
) {
    for item in sel.projection.iter_mut() {
        match item {
            sast::SelectItem::UnnamedExpr(e) | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                transform_any_uncorr_in_expr(e, corr_aliases);
            }
            _ => {}
        }
    }
    if let Some(e) = &mut sel.selection {
        transform_any_uncorr_in_expr(e, corr_aliases);
    }
    if let Some(e) = &mut sel.having {
        transform_any_uncorr_in_expr(e, corr_aliases);
    }
    if let sast::GroupByExpr::Expressions(exprs, _) = &mut sel.group_by {
        for e in exprs.iter_mut() {
            transform_any_uncorr_in_expr(e, corr_aliases);
        }
    }
    for tfj in sel.from.iter_mut() {
        for j in tfj.joins.iter_mut() {
            if let sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
            | sast::JoinOperator::Join(sast::JoinConstraint::On(e))
            | sast::JoinOperator::CrossJoin(sast::JoinConstraint::On(e))
            | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
            | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) = &mut j.join_operator
            {
                transform_any_uncorr_in_expr(e, corr_aliases);
            }
        }
    }
}

// --- Skip-level correlation refusal (review F5) ---------------------------
//
// After decorrelation, any remaining subquery whose own level
// references an alias from an enclosing query *above its immediate
// parent* is a two-or-more-levels-up correlation the rewrites could
// not reproduce exactly (see `plan_scalar_skip_level` for the one
// supported shape). Left alone, the planner reports it as a bare
// `unknown column: "k2"` naming no alias. Refuse it here with a
// message naming the alias and the problem. Catalog-shaped selects
// are exempt: the legacy pg_compat catalog rewrite that runs after
// this pass owns those shapes.

pub(super) fn check_skip_level_stmt(stmt: &sast::Statement) -> Result<()> {
    let mut stack: Vec<HashSet<String>> = Vec::new();
    match stmt {
        sast::Statement::Query(q) => check_skip_query(q, &mut stack),
        sast::Statement::Insert(ins) => match &ins.source {
            Some(src) => check_skip_query(src, &mut stack),
            None => Ok(()),
        },
        sast::Statement::CreateTable(ct) => match &ct.query {
            Some(q) => check_skip_query(q, &mut stack),
            None => Ok(()),
        },
        _ => Ok(()),
    }
}

fn check_skip_query(q: &sast::Query, stack: &mut Vec<HashSet<String>>) -> Result<()> {
    if let Some(with) = &q.with {
        for cte in &with.cte_tables {
            check_skip_query(&cte.query, stack)?;
        }
    }
    check_skip_set_expr(&q.body, stack)?;
    if let Some(order) = &q.order_by {
        if let sast::OrderByKind::Expressions(items) = &order.kind {
            let (parent, touches) = match q.body.as_ref() {
                sast::SetExpr::Select(sel) => (sel_aliases(sel), select_touches_catalog(sel)),
                _ => (HashSet::new(), false),
            };
            for item in items {
                check_skip_expr(&item.expr, stack, &parent, touches)?;
            }
        }
    }
    Ok(())
}

fn check_skip_set_expr(body: &sast::SetExpr, stack: &mut Vec<HashSet<String>>) -> Result<()> {
    match body {
        sast::SetExpr::Select(sel) => check_skip_select(sel, stack),
        sast::SetExpr::Query(q) => check_skip_query(q, stack),
        sast::SetExpr::SetOperation { left, right, .. } => {
            check_skip_set_expr(left, stack)?;
            check_skip_set_expr(right, stack)
        }
        sast::SetExpr::Values(v) => {
            for row in &v.rows {
                for e in &row.content {
                    check_skip_expr(e, stack, &HashSet::new(), false)?;
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn check_skip_select(sel: &sast::Select, stack: &mut Vec<HashSet<String>>) -> Result<()> {
    let scope = sel_aliases(sel);
    let touches = select_touches_catalog(sel);
    for item in &sel.projection {
        match item {
            sast::SelectItem::UnnamedExpr(e) | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                check_skip_expr(e, stack, &scope, touches)?;
            }
            _ => {}
        }
    }
    if let Some(e) = &sel.selection {
        check_skip_expr(e, stack, &scope, touches)?;
    }
    if let Some(h) = &sel.having {
        check_skip_expr(h, stack, &scope, touches)?;
    }
    if let sast::GroupByExpr::Expressions(exprs, _) = &sel.group_by {
        for e in exprs {
            check_skip_expr(e, stack, &scope, touches)?;
        }
    }
    if let Some(e) = &sel.qualify {
        check_skip_expr(e, stack, &scope, touches)?;
    }
    for tfj in &sel.from {
        check_skip_twj(tfj, stack, &scope, touches)?;
    }
    Ok(())
}

fn check_skip_twj(
    tfj: &sast::TableWithJoins,
    stack: &mut Vec<HashSet<String>>,
    parent: &HashSet<String>,
    touches: bool,
) -> Result<()> {
    check_skip_factor(&tfj.relation, stack, parent, touches)?;
    for j in &tfj.joins {
        check_skip_factor(&j.relation, stack, parent, touches)?;
        let on_exprs: Vec<&sast::Expr> = match &j.join_operator {
            sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
            | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
            | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) => vec![e],
            sast::JoinOperator::AsOf {
                match_condition, ..
            } => vec![match_condition],
            _ => Vec::new(),
        };
        for e in on_exprs {
            check_skip_expr(e, stack, parent, touches)?;
        }
    }
    Ok(())
}

fn check_skip_factor(
    tf: &sast::TableFactor,
    stack: &mut Vec<HashSet<String>>,
    parent: &HashSet<String>,
    touches: bool,
) -> Result<()> {
    match tf {
        sast::TableFactor::Derived { subquery, .. } => {
            stack.push(parent.clone());
            let r = check_skip_query(subquery, stack);
            stack.pop();
            r
        }
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => check_skip_twj(table_with_joins, stack, parent, touches),
        sast::TableFactor::TableFunction { expr, .. } => {
            check_skip_expr(expr, stack, parent, touches)
        }
        sast::TableFactor::Function { args, .. } => {
            for a in args {
                if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                    check_skip_expr(e, stack, parent, touches)?;
                }
            }
            Ok(())
        }
        sast::TableFactor::Table {
            args: Some(targs), ..
        } => {
            for a in &targs.args {
                if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                    check_skip_expr(e, stack, parent, touches)?;
                }
            }
            Ok(())
        }
        sast::TableFactor::UNNEST { array_exprs, .. } => {
            for e in array_exprs {
                check_skip_expr(e, stack, parent, touches)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn check_skip_expr(
    expr: &sast::Expr,
    stack: &mut Vec<HashSet<String>>,
    parent: &HashSet<String>,
    parent_touches_catalog: bool,
) -> Result<()> {
    let mut found: Vec<sast::Query> = Vec::new();
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        match e {
            sast::Expr::Subquery(q) => found.push((**q).clone()),
            sast::Expr::Exists { subquery, .. } => found.push((**subquery).clone()),
            sast::Expr::In {
                target: sast::InTarget::Subquery(q),
                ..
            } => found.push((**q).clone()),
            _ => {}
        }
        Ok(())
    });
    if found.is_empty() {
        return Ok(());
    }
    let skip: HashSet<String> = stack.iter().flat_map(|s| s.iter().cloned()).collect();
    for inner_q in &found {
        if !parent_touches_catalog && !query_touches_catalog(inner_q) && !skip.is_empty() {
            let refs = own_level_refs_query(inner_q);
            if let Some(alias) = refs.iter().find(|a| skip.contains(*a)) {
                return Err(Error::Unsupported(format!(
                    "nested correlated subquery references outer alias \"{alias}\" two or more \
                     levels up; correlation to a non-immediate enclosing query is not \
                     supported here (correlate through the middle query, or restructure \
                     the subquery)"
                )));
            }
        }
        stack.push(parent.clone());
        let r = check_skip_query(inner_q, stack);
        stack.pop();
        r?;
    }
    Ok(())
}

fn add_expr_refs(expr: &sast::Expr, out: &mut HashSet<String>) {
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        let (qualified, _) = corr_refs(e);
        out.extend(qualified);
        Ok(())
    });
}

pub(super) fn own_level_refs_query(q: &sast::Query) -> HashSet<String> {
    let mut out = own_level_refs_set_expr(&q.body);
    if let Some(order) = &q.order_by {
        if let sast::OrderByKind::Expressions(items) = &order.kind {
            for item in items {
                add_expr_refs(&item.expr, &mut out);
            }
        }
    }
    out
}

fn own_level_refs_set_expr(body: &sast::SetExpr) -> HashSet<String> {
    let mut out = HashSet::new();
    match body {
        sast::SetExpr::Select(sel) => {
            for item in &sel.projection {
                match item {
                    sast::SelectItem::UnnamedExpr(e)
                    | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                        add_expr_refs(e, &mut out);
                    }
                    _ => {}
                }
            }
            if let Some(e) = &sel.selection {
                add_expr_refs(e, &mut out);
            }
            if let Some(h) = &sel.having {
                add_expr_refs(h, &mut out);
            }
            if let sast::GroupByExpr::Expressions(exprs, _) = &sel.group_by {
                for e in exprs {
                    add_expr_refs(e, &mut out);
                }
            }
            if let Some(e) = &sel.qualify {
                add_expr_refs(e, &mut out);
            }
            for tfj in &sel.from {
                own_level_refs_twj(tfj, &mut out);
            }
        }
        sast::SetExpr::Query(q) => out.extend(own_level_refs_query(q)),
        sast::SetExpr::SetOperation { left, right, .. } => {
            out.extend(own_level_refs_set_expr(left));
            out.extend(own_level_refs_set_expr(right));
        }
        sast::SetExpr::Values(v) => {
            for row in &v.rows {
                for e in &row.content {
                    add_expr_refs(e, &mut out);
                }
            }
        }
        _ => {}
    }
    out
}

fn own_level_refs_twj(tfj: &sast::TableWithJoins, out: &mut HashSet<String>) {
    own_level_refs_factor(&tfj.relation, out);
    for j in &tfj.joins {
        own_level_refs_factor(&j.relation, out);
        match &j.join_operator {
            sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
            | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
            | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) => {
                add_expr_refs(e, out);
            }
            sast::JoinOperator::AsOf {
                match_condition, ..
            } => add_expr_refs(match_condition, out),
            _ => {}
        }
    }
}

fn own_level_refs_factor(tf: &sast::TableFactor, out: &mut HashSet<String>) {
    match tf {
        // Derived interiors are a deeper level; not own-level refs.
        sast::TableFactor::Derived { .. } => {}
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => own_level_refs_twj(table_with_joins, out),
        sast::TableFactor::TableFunction { expr, .. } => add_expr_refs(expr, out),
        sast::TableFactor::Function { args, .. } => {
            for a in args {
                if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                    add_expr_refs(e, out);
                }
            }
        }
        sast::TableFactor::Table {
            args: Some(targs), ..
        } => {
            for a in &targs.args {
                if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                    add_expr_refs(e, out);
                }
            }
        }
        sast::TableFactor::UNNEST { array_exprs, .. } => {
            for e in array_exprs {
                add_expr_refs(e, out);
            }
        }
        _ => {}
    }
}

fn query_touches_catalog(q: &sast::Query) -> bool {
    match q.body.as_ref() {
        sast::SetExpr::Select(sel) => select_touches_catalog(sel),
        sast::SetExpr::Query(inner) => query_touches_catalog(inner),
        sast::SetExpr::SetOperation { left, right, .. } => {
            set_expr_touches_catalog(left) || set_expr_touches_catalog(right)
        }
        _ => false,
    }
}

fn set_expr_touches_catalog(body: &sast::SetExpr) -> bool {
    match body {
        sast::SetExpr::Select(sel) => select_touches_catalog(sel),
        sast::SetExpr::Query(q) => query_touches_catalog(q),
        sast::SetExpr::SetOperation { left, right, .. } => {
            set_expr_touches_catalog(left) || set_expr_touches_catalog(right)
        }
        _ => false,
    }
}

fn select_touches_catalog(sel: &sast::Select) -> bool {
    sel.from.iter().any(|tfj| {
        tf_touches_catalog(&tfj.relation)
            || tfj.joins.iter().any(|j| tf_touches_catalog(&j.relation))
    })
}

fn tf_touches_catalog(tf: &sast::TableFactor) -> bool {
    match tf {
        sast::TableFactor::Table { name, .. } => name.0.iter().any(|part| {
            if let sast::ObjectNamePart::Identifier(id) = part {
                let n = id.value.to_ascii_lowercase();
                n.starts_with("pg_")
                    || matches!(
                        n.as_str(),
                        "pg_catalog"
                            | "information_schema"
                            | "tables"
                            | "columns"
                            | "schemata"
                            | "table_constraints"
                            | "key_column_usage"
                    )
            } else {
                false
            }
        }),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            tf_touches_catalog(&table_with_joins.relation)
                || table_with_joins
                    .joins
                    .iter()
                    .any(|j| tf_touches_catalog(&j.relation))
        }
        _ => false,
    }
}

/// Append the ordinality column to generated TVF rows. The generated
/// query is rebuilt from the row expressions plus a 1-based counter.
/// Returns `None` when the template cannot be built (caller leaves the
/// factor untouched).
pub(super) fn append_ordinality(gen: GenOut, col_names: &mut Vec<String>) -> Option<sast::Query> {
    col_names.push("ordinality".to_string());
    let mut q = match gen {
        GenOut::Rows(r) => {
            let rows: Vec<Vec<sast::Expr>> = r
                .into_iter()
                .enumerate()
                .map(|(i, mut row)| {
                    // Ordinality is bigint in PostgreSQL; pin the
                    // type (a bare small literal would be `integer`).
                    row.push(cast_to(long_lit(i as i64 + 1), dt_is_int8()));
                    row
                })
                .collect();
            build_union_query(&GenOut::Rows(rows), col_names)
        }
        GenOut::Empty(mut t) => {
            t.push(cast_null(dt_is_int8()));
            build_union_query(&GenOut::Empty(t), col_names)
        }
    }?;
    // N10: a UNION ALL of literal SELECTs has no guaranteed row order, so
    // `unnest(...) WITH ORDINALITY` could emit its rows shuffled. An
    // explicit ORDER BY on the generated column restores PostgreSQL's
    // natural array order (the ordinality values themselves were already
    // correct).
    let parsed = Parser::parse_sql(&GenericDialect {}, "SELECT 1 ORDER BY ordinality").ok()?;
    if let Some(sast::Statement::Query(oq)) = parsed.into_iter().next() {
        q.order_by = oq.order_by;
    }
    Some(q)
}
