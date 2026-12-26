use super::*;

/// F8 (constraints4): `(derived_alias, exported_key_column)` ->
/// `(attnum_column, ordinality_column)` for derived selects whose
/// bare `_pg_expandarray(...) AS K` item was rewritten onto a
/// `_key_columns` join (the attnum rides in K itself; a sibling
/// `__ea_n_K` item carries the ordinality).
pub(super) type ExpandMap = std::collections::HashMap<(String, String), (String, String)>;

pub(super) fn rewrite_expandarray_stmt(stmt: &mut sast::Statement, map: &mut ExpandMap) {
    match stmt {
        sast::Statement::Query(q) => {
            expand_query(q, map, true);
        }
        sast::Statement::Explain { statement, .. } => rewrite_expandarray_stmt(statement, map),
        _ => {}
    }
}

/// Returns the `(key_column_lower, ordinality_column_lower)` pairs
/// the query's top select exports for bare expandarray items.
/// `top_level` selects render a bare `_pg_expandarray(...)` item as
/// the single `(x, n)` record column PostgreSQL returns; derived
/// selects instead export attnum + a sibling ordinality column for
/// outer `(alias.K).x/.n` remapping.
fn expand_query(
    q: &mut sast::Query,
    map: &mut ExpandMap,
    top_level: bool,
) -> Vec<(String, String)> {
    if let Some(with) = &mut q.with {
        for cte in with.cte_tables.iter_mut() {
            expand_query(&mut cte.query, map, true);
        }
    }
    expand_set_expr(&mut q.body, map, top_level)
}

fn expand_set_expr(
    se: &mut sast::SetExpr,
    map: &mut ExpandMap,
    top_level: bool,
) -> Vec<(String, String)> {
    match se {
        sast::SetExpr::Select(sel) => expand_select(sel, map, top_level),
        sast::SetExpr::SetOperation { left, right, .. } => {
            expand_set_expr(left, map, top_level);
            expand_set_expr(right, map, top_level)
        }
        sast::SetExpr::Query(q) => expand_query(q, map, top_level),
        _ => Vec::new(),
    }
}

fn expand_factor(tf: &mut sast::TableFactor, map: &mut ExpandMap) {
    if let sast::TableFactor::Derived {
        subquery: query,
        alias,
        ..
    } = tf
    {
        let exported = expand_query(query, map, false);
        if let Some(a) = alias {
            let an = a.name.value.to_ascii_lowercase();
            for (k, ncol) in exported {
                map.entry((an.clone(), k.clone())).or_insert((k, ncol));
            }
        }
    }
}

/// FROM-factor alias (lowercased), if any.
fn factor_alias_name(tf: &sast::TableFactor) -> Option<String> {
    match tf {
        sast::TableFactor::Table { name, alias, .. } => {
            if let Some(a) = alias {
                Some(a.name.value.to_ascii_lowercase())
            } else {
                name.0.last().and_then(|p| match p {
                    sast::ObjectNamePart::Identifier(id) => Some(id.value.to_ascii_lowercase()),
                    _ => None,
                })
            }
        }
        sast::TableFactor::Derived { alias, .. } => {
            alias.as_ref().map(|a| a.name.value.to_ascii_lowercase())
        }
        _ => None,
    }
}

/// FROM-factor relation name (last part, lowercased) for base tables.
fn factor_rel_name(tf: &sast::TableFactor) -> Option<String> {
    match tf {
        sast::TableFactor::Table { name, .. } => name.0.last().and_then(|p| match p {
            sast::ObjectNamePart::Identifier(id) => Some(id.value.to_ascii_lowercase()),
            _ => None,
        }),
        _ => None,
    }
}

/// `(qualifier_lower?, column_lower)` of an expandarray argument.
fn expandarray_arg(arg: &sast::Expr) -> Option<(Option<String>, String)> {
    match arg {
        sast::Expr::Identifier(id) => Some((None, id.value.to_ascii_lowercase())),
        sast::Expr::CompoundIdentifier(parts) if parts.len() >= 2 => Some((
            Some(parts[parts.len() - 2].value.to_ascii_lowercase()),
            parts[parts.len() - 1].value.to_ascii_lowercase(),
        )),
        sast::Expr::CompoundFieldAccess { root, access_chain } if access_chain.len() == 1 => {
            match (&**root, &access_chain[0]) {
                (sast::Expr::Identifier(id), sast::AccessExpr::Dot(f)) => Some((
                    Some(id.value.to_ascii_lowercase()),
                    dot_field_name(f).to_ascii_lowercase(),
                )),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Resolve an expandarray argument against one select's alias map.
/// Returns `(qualifier_alias_lower, is_constraint)` when the alias
/// is a `pg_index`/`pg_constraint` factor and the column is its
/// key vector (`indkey` / `conkey`).
fn expandarray_resolve(
    arg: &sast::Expr,
    alias_rel: &std::collections::HashMap<String, String>,
) -> Option<(String, bool)> {
    let (qual, col) = expandarray_arg(arg)?;
    let (rel, is_constr) = match col.as_str() {
        "indkey" => ("pg_index", false),
        "conkey" => ("pg_constraint", true),
        _ => return None,
    };
    let qual = match qual {
        Some(q) => q,
        None => {
            let mut hits: Vec<&String> = alias_rel
                .iter()
                .filter(|(_, r)| *r == rel)
                .map(|(a, _)| a)
                .collect();
            if hits.len() != 1 {
                return None;
            }
            hits.pop().unwrap().clone()
        }
    };
    if alias_rel.get(&qual).map(String::as_str) == Some(rel) {
        Some((qual, is_constr))
    } else {
        None
    }
}

/// The `_pg_expandarray(...)` call under `e` (through Nested), if
/// this expression is exactly that call. Returns the resolved
/// `(qualifier, is_constraint)` against `alias_rel`.
fn expandarray_call(
    e: &sast::Expr,
    alias_rel: &std::collections::HashMap<String, String>,
) -> Option<(String, bool)> {
    let sast::Expr::Function(f) = strip_nested_ref(e) else {
        return None;
    };
    if func_last_name(f) != "_pg_expandarray" {
        return None;
    }
    let sast::FunctionArguments::List(list) = &f.args else {
        return None;
    };
    let arg = list.args.first()?;
    let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(arg)) = arg else {
        return None;
    };
    expandarray_resolve(arg, alias_rel)
}

fn ea_compound(qual: &str, col: &str) -> sast::Expr {
    sast::Expr::CompoundIdentifier(vec![
        sast::Ident::new(qual.to_string()),
        sast::Ident::new(col.to_string()),
    ])
}

/// Get-or-create the `_key_columns` join alias for `qual` in one
/// select. `needs` holds `(qualifier, alias, is_constraint)`;
/// `taken` holds every alias name already used in that select.
fn ea_join_alias(
    needs: &mut Vec<(String, String, bool)>,
    qual: &str,
    is_constr: bool,
    taken: &mut Vec<String>,
) -> String {
    if let Some((_, u, _)) = needs.iter().find(|(q, _, _)| q == qual) {
        return u.clone();
    }
    let mut cand = "__esuyo_keys".to_string();
    let mut n = 0;
    while taken.iter().any(|t| t == &cand) {
        n += 1;
        cand = format!("__esuyo_keys{n}");
    }
    taken.push(cand.clone());
    needs.push((qual.to_string(), cand.clone(), is_constr));
    cand
}

enum EaHit {
    None,
    /// The whole expression was a bare expandarray call for this
    /// qualifier (already replaced by `U.attnum`).
    Bare(String),
    Done,
}

/// Recursively rewrite expandarray shapes in one expression.
/// Same-select field accesses `(expandarray(C.indkey)).n/.x`
/// become `U.ordinality` / `U.attnum`; a bare call becomes
/// `U.attnum` (reported as [`EaHit::Bare`] only when it is the
/// whole expression).
fn expand_expr(
    e: &mut sast::Expr,
    alias_rel: &std::collections::HashMap<String, String>,
    needs: &mut Vec<(String, String, bool)>,
    taken: &mut Vec<String>,
    map: &mut ExpandMap,
) -> EaHit {
    // Subqueries: transform with their own FROM scope.
    if let sast::Expr::Subquery(q) = e {
        expand_query(q, map, true);
        return EaHit::Done;
    }
    // `(expandarray(...)).x` / `.n` field access.
    let field_hit: Option<(String, bool, String)> = match &*e {
        sast::Expr::CompoundFieldAccess { root, access_chain } if access_chain.len() == 1 => {
            match &access_chain[0] {
                sast::AccessExpr::Dot(field) => {
                    let fname = dot_field_name(field).to_ascii_lowercase();
                    if fname == "x" || fname == "n" {
                        expandarray_call(root, alias_rel).map(|(q, c)| {
                            (
                                q,
                                c,
                                if fname == "n" {
                                    "ordinality".to_string()
                                } else {
                                    "attnum".to_string()
                                },
                            )
                        })
                    } else {
                        None
                    }
                }
                _ => None,
            }
        }
        _ => None,
    };
    if let Some((qual, is_constr, col)) = field_hit {
        let u = ea_join_alias(needs, &qual, is_constr, taken);
        *e = ea_compound(&u, &col);
        return EaHit::Done;
    }
    // Bare expandarray call.
    if let Some((qual, is_constr)) = expandarray_call(e, alias_rel) {
        let u = ea_join_alias(needs, &qual, is_constr, taken);
        *e = ea_compound(&u, "attnum");
        return EaHit::Bare(qual);
    }
    // Otherwise descend.
    let mut hit = EaHit::None;
    for child in expr_child_ptrs_mut(e) {
        // SAFETY: expr_child_ptrs_mut returns disjoint child pointers.
        let child = unsafe { &mut *child };
        match expand_expr(child, alias_rel, needs, taken, map) {
            EaHit::Bare(_) => hit = EaHit::Done,
            EaHit::Done => hit = EaHit::Done,
            EaHit::None => {}
        }
    }
    hit
}

fn expand_select(
    sel: &mut sast::Select,
    map: &mut ExpandMap,
    top_level: bool,
) -> Vec<(String, String)> {
    // Derived factors first: their exports feed `map`.
    for twj in sel.from.iter_mut() {
        expand_factor(&mut twj.relation, map);
        for j in twj.joins.iter_mut() {
            expand_factor(&mut j.relation, map);
        }
    }
    // alias -> relation (lowercased); derived aliases map to "".
    let mut alias_rel: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    let mut taken: Vec<String> = Vec::new();
    let collect = |tf: &sast::TableFactor,
                   alias_rel: &mut std::collections::HashMap<String, String>,
                   taken: &mut Vec<String>| {
        if let Some(a) = factor_alias_name(tf) {
            taken.push(a.clone());
            alias_rel
                .entry(a)
                .or_insert_with(|| factor_rel_name(tf).unwrap_or_default());
        }
    };
    for twj in sel.from.iter() {
        collect(&twj.relation, &mut alias_rel, &mut taken);
        for j in &twj.joins {
            collect(&j.relation, &mut alias_rel, &mut taken);
        }
    }
    let mut needs: Vec<(String, String, bool)> = Vec::new();
    let mut exports: Vec<(String, String)> = Vec::new();
    let mut extra_items: Vec<sast::SelectItem> = Vec::new();
    for item in sel.projection.iter_mut() {
        match item {
            sast::SelectItem::ExprWithAlias { expr, alias } => {
                if let EaHit::Bare(qual) =
                    expand_expr(expr, &alias_rel, &mut needs, &mut taken, map)
                {
                    if let Some((_, u, _)) = needs.iter().find(|(q, _, _)| q == &qual).cloned() {
                        if top_level {
                            // PostgreSQL returns one record column
                            // for a bare expandarray projection
                            // the attnum-only
                            // form plus a leaked sibling column
                            // broke that shape.
                            *expr = make_call(
                                "__expandarray_record",
                                vec![ea_compound(&u, "attnum"), ea_compound(&u, "ordinality")],
                            );
                        } else {
                            let k = alias.value.to_ascii_lowercase();
                            let ncol = format!("__ea_n_{k}");
                            exports.push((k.clone(), ncol.clone()));
                            extra_items.push(sast::SelectItem::ExprWithAlias {
                                expr: ea_compound(&u, "ordinality"),
                                alias: sast::Ident::new(ncol),
                            });
                        }
                    }
                }
            }
            sast::SelectItem::UnnamedExpr(e) => {
                if top_level {
                    if let EaHit::Bare(qual) =
                        expand_expr(e, &alias_rel, &mut needs, &mut taken, map)
                    {
                        if let Some((_, u, _)) = needs.iter().find(|(q, _, _)| q == &qual).cloned()
                        {
                            *e = make_call(
                                "__expandarray_record",
                                vec![ea_compound(&u, "attnum"), ea_compound(&u, "ordinality")],
                            );
                        }
                    }
                } else {
                    expand_expr(e, &alias_rel, &mut needs, &mut taken, map);
                }
            }
            _ => {}
        }
    }
    sel.projection.extend(extra_items);
    if let Some(e) = &mut sel.selection {
        expand_expr(e, &alias_rel, &mut needs, &mut taken, map);
    }
    if let Some(e) = &mut sel.having {
        expand_expr(e, &alias_rel, &mut needs, &mut taken, map);
    }
    if let Some(e) = &mut sel.qualify {
        expand_expr(e, &alias_rel, &mut needs, &mut taken, map);
    }
    // Append one `_key_columns` join per referenced qualifier, in
    // the TableWithJoins that carries the qualifier's factor.
    // When this select joins pg_attribute, correlate attnum with
    // the key's attnum (as tvf::transform_expandarray_srf does for
    // same-select projections) so a pg_attribute join does not
    // cross-product with the key positions (pgjdbc getPrimaryKeys).
    let attr_alias: Option<String> = alias_rel
        .iter()
        .find(|(_, r)| r.as_str() == "pg_attribute")
        .map(|(a, _)| a.clone());
    for (qual, u, is_constr) in &needs {
        let oid_col = if *is_constr { "oid" } else { "indexrelid" };
        let relid_eq = sast::Expr::BinaryOp {
            left: Box::new(ea_compound(u, "relid")),
            op: sast::BinaryOperator::Eq,
            right: Box::new(ea_compound(qual, oid_col)),
        };
        let on = match &attr_alias {
            Some(a) => sast::Expr::BinaryOp {
                left: Box::new(relid_eq),
                op: sast::BinaryOperator::And,
                right: Box::new(sast::Expr::BinaryOp {
                    left: Box::new(ea_compound(a, "attnum")),
                    op: sast::BinaryOperator::Eq,
                    right: Box::new(ea_compound(u, "attnum")),
                }),
            },
            None => relid_eq,
        };
        let join = sast::Join {
            relation: sast::TableFactor::Table {
                name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(sast::Ident::new(
                    "_key_columns".to_string(),
                ))]),
                alias: Some(sast::TableAlias {
                    explicit: false,
                    name: sast::Ident::new(u.clone()),
                    columns: Vec::new(),
                    at: None,
                }),
                args: None,
                with_hints: Vec::new(),
                version: None,
                with_ordinality: false,
                partitions: Vec::new(),
                json_path: None,
                sample: None,
                index_directives: Vec::new(),
                inheritance: None,
            },
            global: false,
            join_operator: sast::JoinOperator::Inner(sast::JoinConstraint::On(on)),
        };
        for twj in sel.from.iter_mut() {
            let here = factor_alias_name(&twj.relation).as_deref() == Some(qual.as_str())
                || twj
                    .joins
                    .iter()
                    .any(|j| factor_alias_name(&j.relation).as_deref() == Some(qual.as_str()));
            if here {
                twj.joins.push(join);
                break;
            }
        }
    }
    exports
}

/// Remap a derived-table expandarray field reference
/// (`(D.K).x`, `(D.K).n`, in either sqlparser shape) using
/// `map`; `None` when the expression is not such a reference.
pub(super) fn expand_derived_ref(expr: &sast::Expr, map: &ExpandMap) -> Option<sast::Expr> {
    let sast::Expr::CompoundFieldAccess { root, access_chain } = expr else {
        return None;
    };
    // (alias, key_column, field) from either parse shape.
    let (a, k, f): (String, String, String) =
        match (strip_nested_ref(root), access_chain.as_slice()) {
            (sast::Expr::CompoundIdentifier(parts), [sast::AccessExpr::Dot(field)])
                if parts.len() >= 2 =>
            {
                (
                    parts[parts.len() - 2].value.to_ascii_lowercase(),
                    parts[parts.len() - 1].value.to_ascii_lowercase(),
                    dot_field_name(field).to_ascii_lowercase(),
                )
            }
            (
                sast::Expr::Identifier(id),
                [sast::AccessExpr::Dot(kf), sast::AccessExpr::Dot(field)],
            ) => (
                id.value.to_ascii_lowercase(),
                dot_field_name(kf).to_ascii_lowercase(),
                dot_field_name(field).to_ascii_lowercase(),
            ),
            _ => return None,
        };
    let (xcol, ncol) = map.get(&(a.clone(), k))?;
    let col = if f == "x" {
        xcol
    } else if f == "n" {
        ncol
    } else {
        return None;
    };
    Some(ea_compound(&a, col))
}

/// Collect `alias -> base table name` (lowercased) for base-table
/// FROM factors anywhere in the statement (used to resolve the PG
/// system column `tableoid`). Derived/CTE aliases are not recorded --
/// their `tableoid` is a real output column. First mapping wins.
pub(super) fn collect_table_aliases_stmt(
    stmt: &sast::Statement,
    map: &mut std::collections::HashMap<String, String>,
) {
    match stmt {
        sast::Statement::Query(q) => collect_aliases_query(q, map),
        sast::Statement::Insert(ins) => {
            if let Some(src) = &ins.source {
                collect_aliases_query(src, map);
            }
        }
        _ => {}
    }
}

pub(super) fn collect_aliases_query(
    q: &sast::Query,
    map: &mut std::collections::HashMap<String, String>,
) {
    if let Some(with) = &q.with {
        for cte in &with.cte_tables {
            collect_aliases_query(&cte.query, map);
        }
    }
    collect_aliases_set_expr(&q.body, map);
}

fn collect_aliases_set_expr(
    body: &sast::SetExpr,
    map: &mut std::collections::HashMap<String, String>,
) {
    match body {
        sast::SetExpr::Select(sel) => {
            for tfj in &sel.from {
                collect_aliases_twj(tfj, map);
            }
            for item in &sel.projection {
                match item {
                    sast::SelectItem::UnnamedExpr(e)
                    | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                        collect_aliases_expr(e, map);
                    }
                    _ => {}
                }
            }
            if let Some(e) = &sel.selection {
                collect_aliases_expr(e, map);
            }
            if let Some(e) = &sel.having {
                collect_aliases_expr(e, map);
            }
        }
        sast::SetExpr::Query(q) => collect_aliases_query(q, map),
        sast::SetExpr::SetOperation { left, right, .. } => {
            collect_aliases_set_expr(left, map);
            collect_aliases_set_expr(right, map);
        }
        _ => {}
    }
}

fn collect_aliases_twj(
    tfj: &sast::TableWithJoins,
    map: &mut std::collections::HashMap<String, String>,
) {
    collect_aliases_tf(&tfj.relation, map);
    for j in &tfj.joins {
        collect_aliases_tf(&j.relation, map);
        if let sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
        | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
        | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
        | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) = &j.join_operator
        {
            collect_aliases_expr(e, map);
        }
    }
}

fn collect_aliases_tf(tf: &sast::TableFactor, map: &mut std::collections::HashMap<String, String>) {
    match tf {
        sast::TableFactor::Table { name, alias, .. } => {
            if let Some(sast::ObjectNamePart::Identifier(id)) = name.0.last() {
                let base = id.value.to_ascii_lowercase();
                let key = alias
                    .as_ref()
                    .map_or_else(|| base.clone(), |a| a.name.value.to_ascii_lowercase());
                map.entry(key).or_insert(base);
            }
        }
        sast::TableFactor::Derived { subquery, .. } => {
            collect_aliases_query(subquery, map);
        }
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => collect_aliases_twj(table_with_joins, map),
        sast::TableFactor::TableFunction { expr, .. } => collect_aliases_expr(expr, map),
        _ => {}
    }
}

fn collect_aliases_expr(expr: &sast::Expr, map: &mut std::collections::HashMap<String, String>) {
    // Read-only iterative walk; the previous clone + mutable walk
    // recursed over deep chains (Finding 8).
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        match e {
            sast::Expr::Subquery(q) => collect_aliases_query(q, map),
            sast::Expr::Exists { subquery, .. } => collect_aliases_query(subquery, map),
            _ => {}
        }
        Ok(())
    });
}
