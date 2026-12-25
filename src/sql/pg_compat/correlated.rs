use super::*;

// ---------------------------------------------------------------------------
// Correlated scalar / EXISTS subqueries -> LEFT JOIN derived tables
//
// The planner rejects correlated subqueries, but psql's describe queries
// use narrow, predictable shapes, e.g.
//   (SELECT pg_catalog.pg_get_expr(ad.adbin, ad.adrelid)
//      FROM pg_catalog.pg_attrdef ad
//     WHERE ad.adrelid = a.attrelid AND ad.adnum = a.attnum)
//   NOT EXISTS (SELECT 1 FROM pg_type el
//                WHERE el.oid = t.typelem AND el.typarray = t.oid)
// (SELECT c.relkind = 'c' FROM pg_class c WHERE c.oid = t.typrelid)
//
// For a SELECT, each such subquery whose WHERE is a conjunction of
// inner-only conjuncts and `inner = outer` equalities is rewritten to a
// LEFT JOIN against a derived table built from the subquery with the
// correlated conjuncts removed; equality columns are projected from the
// derived table and matched in the JOIN... ON. The subquery expression
// becomes a qualified derived column (scalar) or
// `__pg_exists IS [NOT] NULL` (EXISTS). Uncorrelated subqueries are left
// alone (the
// planner handles those). Shapes outside this pattern are left to fail
// with the usual unsupported error. Derived-row multiplication can only
// occur when several inner rows match the same outer row; for the
// catalog lookups psql performs the correlated columns are unique keys
// (oids / (relid, attnum)), so this does not arise in practice.
// ---------------------------------------------------------------------------

struct CorrPlan {
    derived: sast::Query,
    pub(super) on: sast::Expr,
    pub(super) alias: String,
    replacement: sast::Expr,
}

fn corr_aliases_of_tf(tf: &sast::TableFactor, out: &mut HashSet<String>) {
    match tf {
        sast::TableFactor::Table { name, alias, .. } => {
            if let Some(a) = alias {
                out.insert(a.name.value.to_ascii_lowercase());
            } else if let Some(sast::ObjectNamePart::Identifier(id)) = name.0.last() {
                out.insert(id.value.to_ascii_lowercase());
            }
        }
        sast::TableFactor::Derived { alias: Some(a), .. } => {
            out.insert(a.name.value.to_ascii_lowercase());
        }
        sast::TableFactor::TableFunction { alias: Some(a), .. } => {
            out.insert(a.name.value.to_ascii_lowercase());
        }
        sast::TableFactor::Function { name, alias, .. } => {
            if let Some(a) = alias {
                out.insert(a.name.value.to_ascii_lowercase());
            } else if let Some(sast::ObjectNamePart::Identifier(id)) = name.0.last() {
                out.insert(id.value.to_ascii_lowercase());
            }
        }
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => corr_aliases_of_twj(table_with_joins, out),
        _ => {}
    }
}

pub(crate) fn corr_aliases_of_twj(tfj: &sast::TableWithJoins, out: &mut HashSet<String>) {
    corr_aliases_of_tf(&tfj.relation, out);
    for j in &tfj.joins {
        corr_aliases_of_tf(&j.relation, out);
    }
}

pub(crate) fn corr_split_and(expr: &sast::Expr, out: &mut Vec<sast::Expr>) {
    // Iterative in-order flattening of the AND tree (Finding 8);
    // leaves are emitted left-to-right exactly as the recursive form.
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
            other => out.push(other.clone()),
        }
    }
}

pub(crate) fn corr_and_of(exprs: Vec<sast::Expr>) -> Option<sast::Expr> {
    let mut iter = exprs.into_iter();
    let first = iter.next()?;
    Some(iter.fold(first, |acc, e| sast::Expr::BinaryOp {
        left: Box::new(acc),
        op: sast::BinaryOperator::And,
        right: Box::new(e),
    }))
}

/// (qualified first-components, unqualified identifiers) referenced.
pub(crate) fn corr_refs(expr: &sast::Expr) -> (HashSet<String>, Vec<String>) {
    let mut qualified: HashSet<String> = HashSet::new();
    let mut unqualified: Vec<String> = Vec::new();
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        match e {
            sast::Expr::CompoundIdentifier(parts) => {
                if let Some(first) = parts.first() {
                    // Only the qualifier counts when the identifier is
                    // actually qualified (2+ parts).
                    if parts.len() > 1 {
                        qualified.insert(first.value.to_ascii_lowercase());
                    } else {
                        unqualified.push(first.value.to_ascii_lowercase());
                    }
                }
            }
            sast::Expr::Identifier(id) => {
                unqualified.push(id.value.to_ascii_lowercase());
            }
            _ => {}
        }
        Ok(())
    });
    (qualified, unqualified)
}

fn corr_qualified_ref(
    expr: &sast::Expr,
    inner: &HashSet<String>,
    outer: &HashSet<String>,
) -> (bool, bool, bool) {
    // (has_inner, has_outer, unqualified_only)
    let (qualified, unqualified) = corr_refs(expr);
    let has_inner = qualified.iter().any(|q| inner.contains(q));
    let has_outer = qualified.iter().any(|q| outer.contains(q));
    let unqualified_only = qualified.is_empty() && !unqualified.is_empty();
    (has_inner, has_outer, unqualified_only)
}

#[allow(clippy::too_many_lines)]
fn corr_analyze(
    q: &sast::Query,
    outer: &HashSet<String>,
    alias: &str,
    exists_negated: Option<bool>,
) -> Option<CorrPlan> {
    if q.with.is_some() {
        return None;
    }
    let sast::SetExpr::Select(inner_sel0) = q.body.as_ref() else {
        return None;
    };
    let mut inner_aliases: HashSet<String> = HashSet::new();
    for tfj in &inner_sel0.from {
        corr_aliases_of_twj(tfj, &mut inner_aliases);
    }
    if inner_aliases.is_empty() || inner_aliases.iter().any(|a| outer.contains(a)) {
        return None;
    }
    // Unrewritten table-valued functions in the subquery FROM (e.g.
    // `generate_series(0, array_upper(pr.prattrs, 1))` in psql's
    // publications query — non-literal bounds survive
    // `rewrite_generate_series`) cannot survive the JOIN rewrite:
    // the derived table would still carry the SRF factor and fail
    // planning. Bail so the caller degrades the whole correlated
    // catalog subquery to NULL instead.
    fn tf_is_srf(tf: &sast::TableFactor) -> bool {
        match tf {
            sast::TableFactor::TableFunction { .. } => true,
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
            _ => false,
        }
    }
    if inner_sel0
        .from
        .iter()
        .any(|tfj| tf_is_srf(&tfj.relation) || tfj.joins.iter().any(|j| tf_is_srf(&j.relation)))
    {
        return None;
    }
    let mut conjuncts: Vec<sast::Expr> = Vec::new();
    if let Some(sel) = &inner_sel0.selection {
        corr_split_and(sel, &mut conjuncts);
    }
    let mut inner_only: Vec<sast::Expr> = Vec::new();
    let mut corr_pairs: Vec<(sast::Expr, sast::Expr)> = Vec::new();
    for c in &conjuncts {
        let sast::Expr::BinaryOp {
            left,
            op: sast::BinaryOperator::Eq,
            right,
        } = c
        else {
            // Non-equality conjunct referencing the outer query: bail.
            let (_, has_outer, _) = corr_qualified_ref(c, &inner_aliases, outer);
            if has_outer {
                return None;
            }
            inner_only.push(c.clone());
            continue;
        };
        let (li, lo, lu) = corr_qualified_ref(left, &inner_aliases, outer);
        let (ri, ro, ru) = corr_qualified_ref(right, &inner_aliases, outer);
        if (li && lo) || (ri && ro) {
            return None; // side mixes inner and outer refs
        }
        let left_inner = li && !lo;
        let right_inner = ri && !ro;
        let left_outer_qualified = lo && !li;
        let right_outer_qualified = ro && !ri;
        if left_inner && right_outer_qualified {
            corr_pairs.push(((**left).clone(), (**right).clone()));
        } else if right_inner && left_outer_qualified {
            corr_pairs.push(((**right).clone(), (**left).clone()));
        } else if lu && right_outer_qualified && !ri {
            // Unqualified (inner) column = outer column.
            corr_pairs.push(((**left).clone(), (**right).clone()));
        } else if ru && left_outer_qualified && !li {
            corr_pairs.push(((**right).clone(), (**left).clone()));
        } else if li || ri || lo || ro {
            // References one side only (or unqualified): inner-only.
            if lo || ro {
                return None;
            }
            inner_only.push(c.clone());
        } else {
            inner_only.push(c.clone());
        }
    }
    if corr_pairs.is_empty() {
        return None;
    }
    // Build the derived query from a clone of the subquery.
    let mut derived_sel = inner_sel0.clone();
    let mut proj: Vec<sast::SelectItem> = Vec::new();
    let out_name = match exists_negated {
        None => {
            let only = match derived_sel.projection.as_slice() {
                [sast::SelectItem::UnnamedExpr(e)] => e.clone(),
                _ => return None,
            };
            proj.push(sast::SelectItem::ExprWithAlias {
                expr: only,
                alias: sast::Ident::new("__pg_subq_out"),
            });
            "__pg_subq_out"
        }
        Some(_) => {
            proj.push(sast::SelectItem::ExprWithAlias {
                expr: sast::Expr::Value(sast::Value::Number("1".to_string(), false).into()),
                alias: sast::Ident::new("__pg_exists"),
            });
            "__pg_exists"
        }
    };
    let mut on_parts: Vec<sast::Expr> = Vec::new();
    for (k, (inner_e, outer_e)) in corr_pairs.iter().enumerate() {
        let corr_name = format!("__pg_corr_{k}");
        proj.push(sast::SelectItem::ExprWithAlias {
            expr: inner_e.clone(),
            alias: sast::Ident::new(corr_name.clone()),
        });
        on_parts.push(sast::Expr::BinaryOp {
            left: Box::new(sast::Expr::CompoundIdentifier(vec![
                sast::Ident::new(alias.to_string()),
                sast::Ident::new(corr_name),
            ])),
            op: sast::BinaryOperator::Eq,
            right: Box::new(outer_e.clone()),
        });
    }
    derived_sel.projection = proj;
    derived_sel.selection = corr_and_of(inner_only);
    let mut derived = q.clone();
    derived.body = Box::new(sast::SetExpr::Select(derived_sel));
    let qualified_out = sast::Expr::CompoundIdentifier(vec![
        sast::Ident::new(alias.to_string()),
        sast::Ident::new(out_name),
    ]);
    let replacement = match exists_negated {
        None => qualified_out,
        Some(false) => sast::Expr::IsNotNull(Box::new(qualified_out)),
        Some(true) => sast::Expr::IsNull(Box::new(qualified_out)),
    };
    Some(CorrPlan {
        derived,
        on: corr_and_of(on_parts)?,
        alias: alias.to_string(),
        replacement,
    })
}

fn corr_find(
    expr: &sast::Expr,
    outer: &HashSet<String>,
    alias: &str,
) -> Option<(String, CorrPlan)> {
    let mut found: Option<(String, CorrPlan)> = None;
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        if found.is_some() {
            return Ok(());
        }
        match e {
            sast::Expr::Subquery(q) => {
                if let Some(plan) = corr_analyze(q, outer, alias, None) {
                    found = Some((e.to_string(), plan));
                }
            }
            sast::Expr::Exists { subquery, negated } => {
                if let Some(plan) = corr_analyze(subquery, outer, alias, Some(*negated)) {
                    found = Some((e.to_string(), plan));
                }
            }
            _ => {}
        }
        Ok(())
    });
    found
}

fn corr_replace_once(expr: &mut sast::Expr, text: &str, replacement: &sast::Expr) {
    let mut done = false;
    let _ = walk_expr_mut(expr, &mut |e: &mut sast::Expr| {
        if !done && e.to_string() == text {
            *e = replacement.clone();
            done = true;
        }
        Ok(())
    });
}

fn corr_push_join(sel: &mut sast::Select, plan: CorrPlan) {
    if let Some(first) = sel.from.first_mut() {
        first.joins.push(sast::Join {
            relation: sast::TableFactor::Derived {
                lateral: false,
                subquery: Box::new(plan.derived),
                alias: Some(sast::TableAlias {
                    explicit: false,
                    name: sast::Ident::new(plan.alias),
                    columns: Vec::new(),
                    at: None,
                }),
                sample: None,
            },
            global: false,
            join_operator: sast::JoinOperator::Left(sast::JoinConstraint::On(plan.on)),
        });
    }
}

pub(crate) fn text_refs_alias(text: &str, alias: &str) -> bool {
    let needle = format!("{alias}.");
    let bytes = text.as_bytes();
    let mut start = 0usize;
    while let Some(pos) = text[start..].find(&needle) {
        let at = start + pos;
        let prev_ok = at == 0 || !(bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_');
        if prev_ok {
            return true;
        }
        start = at + needle.len();
    }
    false
}

/// Fallback for correlated catalog subqueries whose shape the JOIN
/// rewrite cannot handle (e.g. psql's `\dD` collation lookup with a
/// `<>` conjunct mixing outer and inner columns): degrade to NULL
/// (scalar) / the empty-table EXISTS outcome. Scoped to subqueries
/// whose FROM tables are all virtual catalogs and which reference an
/// outer alias -- user-table correlated subqueries stay Unsupported.
fn corr_find_catalog_correlated(
    expr: &sast::Expr,
    outer: &HashSet<String>,
) -> Option<(String, sast::Expr)> {
    let mut found: Option<(String, sast::Expr)> = None;
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        if found.is_some() {
            return Ok(());
        }
        let (q_owned, replacement) = match e {
            sast::Expr::Subquery(q) => ((**q).clone(), sast::Expr::Value(sast::Value::Null.into())),
            sast::Expr::Exists { subquery, negated } => (
                (**subquery).clone(),
                sast::Expr::Value(sast::Value::Boolean(*negated).into()),
            ),
            _ => return Ok(()),
        };
        let q = &q_owned;
        let mut bases: std::collections::HashMap<String, String> = std::collections::HashMap::new();
        collect_aliases_query(q, &mut bases);
        let all_catalog = !bases.is_empty()
            && bases.values().all(|b| {
                is_virtual_name(b.as_str())
                    || b.starts_with("pg_")
                    // Table-valued functions (e.g. the publications
                    // query's `generate_series(0, array_upper(...)) s`)
                    // are not relations; their alias mapping must not
                    // defeat the all-catalog check.
                    || matches!(
                        b.as_str(),
                        "generate_series"
                            | "unnest"
                            | "pg_partition_ancestors"
                            | "pg_partition_tree"
                            | "pg_options_to_table"
                            | "ts_token_type"
                    )
            });
        if !all_catalog {
            return Ok(());
        }
        let text_all = q.to_string().to_ascii_lowercase();
        if outer.iter().any(|a| text_refs_alias(&text_all, a)) {
            found = Some((e.to_string(), replacement));
        }
        Ok(())
    });
    found
}

fn corr_degrade_expr(expr: &mut sast::Expr, outer: &HashSet<String>) -> bool {
    let Some((text, replacement)) = corr_find_catalog_correlated(expr, outer) else {
        return false;
    };
    corr_replace_once(expr, &text, &replacement);
    true
}

fn corr_apply_to_expr(
    expr: &mut sast::Expr,
    outer: &HashSet<String>,
    alias: &str,
) -> Option<CorrPlan> {
    let (text, plan) = corr_find(expr, outer, alias)?;
    corr_replace_once(expr, &text, &plan.replacement);
    Some(plan)
}

/// Whether a table factor (recursively through nested joins; derived
/// tables are not descended into) names a virtual catalog relation.
fn corr_tf_mentions_virtual(tf: &sast::TableFactor) -> bool {
    match tf {
        sast::TableFactor::Table { name, .. } => name.0.last().is_some_and(|part| match part {
            sast::ObjectNamePart::Identifier(id) => is_virtual_name(&id.value.to_ascii_lowercase()),
            _ => false,
        }),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            corr_tf_mentions_virtual(&table_with_joins.relation)
                || table_with_joins
                    .joins
                    .iter()
                    .any(|j| corr_tf_mentions_virtual(&j.relation))
        }
        _ => false,
    }
}

fn corr_transform_select(sel: &mut sast::Select) {
    if sel.from.is_empty() {
        return;
    }
    // Wildcard projections (`SELECT *`, `SELECT t.*`) would leak the
    // derived rewrite columns (`__pg_subq_*`/`__pg_corr_*`) into the
    // result, so leave those selects untouched (the planner then
    // reports the correlated subquery as Unsupported, as before).
    // psql describe queries always use explicit projections.
    if sel.projection.iter().any(|item| {
        matches!(
            item,
            sast::SelectItem::Wildcard(_) | sast::SelectItem::QualifiedWildcard(_, _)
        )
    }) {
        return;
    }
    // The LEFT JOIN decorrelation below exists for psql/pgjdbc
    // *catalog* describe queries, where correlated columns are
    // unique keys.  On ordinary user tables several inner rows can
    // match one outer row and the rewrite would silently multiply
    // result rows, so only apply it when this SELECT's FROM touches
    // a virtual catalog relation; user-table correlated subqueries
    // keep the planner's documented Unsupported error.
    let touches_catalog = sel.from.iter().any(|tfj| {
        corr_tf_mentions_virtual(&tfj.relation)
            || tfj
                .joins
                .iter()
                .any(|j| corr_tf_mentions_virtual(&j.relation))
    });
    if !touches_catalog {
        return;
    }
    let mut outer: HashSet<String> = HashSet::new();
    for tfj in &sel.from {
        corr_aliases_of_twj(tfj, &mut outer);
    }
    let mut applied = 0usize;
    'outer_loop: for _ in 0..16 {
        let alias = format!("__pg_subq_{applied}");
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e) => Some(e),
                sast::SelectItem::ExprWithAlias { expr, .. } => Some(expr),
                _ => None,
            };
            if let Some(e) = e {
                if let Some(plan) = corr_apply_to_expr(e, &outer, &alias) {
                    corr_push_join(sel, plan);
                    applied += 1;
                    continue 'outer_loop;
                }
            }
        }
        if let Some(e) = &mut sel.selection {
            if let Some(plan) = corr_apply_to_expr(e, &outer, &alias) {
                corr_push_join(sel, plan);
                applied += 1;
                continue;
            }
        }
        if let Some(e) = &mut sel.having {
            if let Some(plan) = corr_apply_to_expr(e, &outer, &alias) {
                corr_push_join(sel, plan);
                applied += 1;
                continue;
            }
        }
        // No JOIN-rewritable subquery left: degrade any remaining
        // correlated *catalog* subquery to NULL / empty-EXISTS so
        // psql describe listings still render (see
        // corr_find_catalog_correlated).
        let mut degraded = false;
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e) => Some(e),
                sast::SelectItem::ExprWithAlias { expr, .. } => Some(expr),
                _ => None,
            };
            if let Some(e) = e {
                degraded |= corr_degrade_expr(e, &outer);
            }
        }
        if let Some(e) = &mut sel.selection {
            degraded |= corr_degrade_expr(e, &outer);
        }
        if let Some(e) = &mut sel.having {
            degraded |= corr_degrade_expr(e, &outer);
        }
        if degraded {
            applied += 1;
            continue;
        }
        let _ = applied;
        break;
    }
}

fn corr_walk_expr_subqueries(expr: &mut sast::Expr) {
    let _ = walk_expr_mut(expr, &mut |e: &mut sast::Expr| {
        match e {
            sast::Expr::Subquery(q) => corr_walk_query(q),
            sast::Expr::Exists { subquery, .. } => corr_walk_query(subquery),
            _ => {}
        }
        Ok(())
    });
}

fn corr_walk_tf(tf: &mut sast::TableFactor) {
    match tf {
        sast::TableFactor::Derived { subquery, .. } => corr_walk_query(subquery),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            corr_walk_tf(&mut table_with_joins.relation);
            for j in table_with_joins.joins.iter_mut() {
                corr_walk_tf(&mut j.relation);
            }
        }
        sast::TableFactor::TableFunction { expr, .. } => corr_walk_expr_subqueries(expr),
        _ => {}
    }
}

fn corr_walk_set_expr(body: &mut sast::SetExpr) {
    match body {
        sast::SetExpr::Select(sel) => {
            corr_transform_select(sel);
            for tfj in sel.from.iter_mut() {
                corr_walk_tf(&mut tfj.relation);
                for j in tfj.joins.iter_mut() {
                    corr_walk_tf(&mut j.relation);
                }
            }
            for item in sel.projection.iter_mut() {
                match item {
                    sast::SelectItem::UnnamedExpr(e)
                    | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                        corr_walk_expr_subqueries(e);
                    }
                    _ => {}
                }
            }
            if let Some(e) = &mut sel.selection {
                corr_walk_expr_subqueries(e);
            }
            if let Some(e) = &mut sel.having {
                corr_walk_expr_subqueries(e);
            }
        }
        sast::SetExpr::Query(q) => corr_walk_query(q),
        sast::SetExpr::SetOperation { left, right, .. } => {
            corr_walk_set_expr(left);
            corr_walk_set_expr(right);
        }
        _ => {}
    }
}

pub(super) fn corr_walk_query(q: &mut sast::Query) {
    if let Some(with) = &mut q.with {
        for cte in with.cte_tables.iter_mut() {
            corr_walk_query(&mut cte.query);
        }
    }
    corr_walk_set_expr(&mut q.body);
}
