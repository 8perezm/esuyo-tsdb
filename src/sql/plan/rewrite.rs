use super::*;

/// Qualify bare (unqualified) column identifiers that name a target
/// column with `qualifier`, recursively over the common expression
/// shapes. Already-qualified references (`EXCLUDED.x`, `t.x`) and
/// non-column identifiers pass through. This implements PG's rule
/// that unqualified names in `ON CONFLICT DO UPDATE` refer to the
/// target row even though `EXCLUDED` shares the column names.
pub(super) fn qualify_unqualified_refs(
    ast: &AstExpr,
    qualifier: &str,
    target_names: &[String],
) -> AstExpr {
    match ast {
        AstExpr::Identifier(id) => {
            let wanted = norm_ident(id);
            let hit = target_names.iter().any(|n| {
                n == &wanted || (id.quote_style.is_none() && n.eq_ignore_ascii_case(&wanted))
            });
            if hit {
                AstExpr::CompoundIdentifier(vec![sast::Ident::new(qualifier), id.clone()])
            } else {
                ast.clone()
            }
        }
        AstExpr::CompoundIdentifier(_) | AstExpr::Wildcard(_) => ast.clone(),
        AstExpr::BinaryOp { left, op, right } => AstExpr::BinaryOp {
            left: Box::new(qualify_unqualified_refs(left, qualifier, target_names)),
            op: op.clone(),
            right: Box::new(qualify_unqualified_refs(right, qualifier, target_names)),
        },
        AstExpr::UnaryOp { op, expr } => AstExpr::UnaryOp {
            op: *op,
            expr: Box::new(qualify_unqualified_refs(expr, qualifier, target_names)),
        },
        AstExpr::Nested(e) => AstExpr::Nested(Box::new(qualify_unqualified_refs(
            e,
            qualifier,
            target_names,
        ))),
        AstExpr::IsNull(e) => AstExpr::IsNull(Box::new(qualify_unqualified_refs(
            e,
            qualifier,
            target_names,
        ))),
        AstExpr::IsNotNull(e) => AstExpr::IsNotNull(Box::new(qualify_unqualified_refs(
            e,
            qualifier,
            target_names,
        ))),
        AstExpr::Cast {
            kind,
            expr,
            data_type,
            format,
        } => AstExpr::Cast {
            kind: kind.clone(),
            expr: Box::new(qualify_unqualified_refs(expr, qualifier, target_names)),
            data_type: data_type.clone(),
            format: format.clone(),
        },
        AstExpr::IsDistinctFrom(a, b) => AstExpr::IsDistinctFrom(
            Box::new(qualify_unqualified_refs(a, qualifier, target_names)),
            Box::new(qualify_unqualified_refs(b, qualifier, target_names)),
        ),
        AstExpr::IsNotDistinctFrom(a, b) => AstExpr::IsNotDistinctFrom(
            Box::new(qualify_unqualified_refs(a, qualifier, target_names)),
            Box::new(qualify_unqualified_refs(b, qualifier, target_names)),
        ),
        AstExpr::Case {
            case_token,
            end_token,
            operand,
            conditions,
            else_result,
        } => AstExpr::Case {
            case_token: case_token.clone(),
            end_token: end_token.clone(),
            operand: operand
                .as_ref()
                .map(|e| Box::new(qualify_unqualified_refs(e, qualifier, target_names))),
            conditions: conditions
                .iter()
                .map(|when| sast::CaseWhen {
                    condition: qualify_unqualified_refs(&when.condition, qualifier, target_names),
                    result: qualify_unqualified_refs(&when.result, qualifier, target_names),
                })
                .collect(),
            else_result: else_result
                .as_ref()
                .map(|e| Box::new(qualify_unqualified_refs(e, qualifier, target_names))),
        },
        AstExpr::In {
            expr,
            target,
            negated,
            global,
        } => AstExpr::In {
            expr: Box::new(qualify_unqualified_refs(expr, qualifier, target_names)),
            target: match target {
                sast::InTarget::List(list) => sast::InTarget::List(
                    list.iter()
                        .map(|e| qualify_unqualified_refs(e, qualifier, target_names))
                        .collect(),
                ),
                other => other.clone(),
            },
            negated: *negated,
            global: *global,
        },
        AstExpr::Between {
            expr,
            negated,
            low,
            high,
        } => AstExpr::Between {
            expr: Box::new(qualify_unqualified_refs(expr, qualifier, target_names)),
            negated: *negated,
            low: Box::new(qualify_unqualified_refs(low, qualifier, target_names)),
            high: Box::new(qualify_unqualified_refs(high, qualifier, target_names)),
        },
        AstExpr::Like {
            expr,
            pattern,
            escape_char,
            negated,
            any,
        } => AstExpr::Like {
            expr: Box::new(qualify_unqualified_refs(expr, qualifier, target_names)),
            pattern: Box::new(qualify_unqualified_refs(pattern, qualifier, target_names)),
            escape_char: escape_char.clone(),
            negated: *negated,
            any: *any,
        },
        AstExpr::ILike {
            expr,
            pattern,
            escape_char,
            negated,
            any,
        } => AstExpr::ILike {
            expr: Box::new(qualify_unqualified_refs(expr, qualifier, target_names)),
            pattern: Box::new(qualify_unqualified_refs(pattern, qualifier, target_names)),
            escape_char: escape_char.clone(),
            negated: *negated,
            any: *any,
        },
        AstExpr::Function(func) => {
            let mut func = func.clone();
            if let sast::FunctionArguments::List(list) = &mut func.args {
                for arg in &mut list.args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = arg {
                        *e = qualify_unqualified_refs(e, qualifier, target_names);
                    }
                }
            }
            AstExpr::Function(func)
        }
        _ => ast.clone(),
    }
}

/// Output-alias -> planned projection expression (first alias wins).
pub(super) fn alias_map(projection: &[ProjectionItem]) -> HashMap<String, Expr> {
    let mut map: HashMap<String, Expr> = HashMap::new();
    for item in projection {
        map.entry(item.name.clone())
            .or_insert_with(|| item.expr.clone());
    }
    map
}

/// Recompute the referenced-column set after an outer ORDER BY/LIMIT
/// override on a parenthesized subquery.
pub(super) fn refresh_referenced(plan: &mut SelectPlan) {
    let mut columns = BTreeSet::new();
    if let Some(e) = &plan.where_expr {
        e.collect_columns(&mut columns);
    }
    for e in &plan.group_by {
        e.collect_columns(&mut columns);
    }
    if let Some(e) = &plan.having {
        e.collect_columns(&mut columns);
    }
    for item in &plan.projection {
        item.expr.collect_columns(&mut columns);
    }
    for item in &plan.order_by {
        item.expr.collect_columns(&mut columns);
    }
    for def in &plan.aggregates {
        if let Some(arg) = &def.arg {
            arg.collect_columns(&mut columns);
        }
        for arg in &def.extra_args {
            arg.collect_columns(&mut columns);
        }
        for o in &def.order_by {
            o.expr.collect_columns(&mut columns);
        }
    }
    if let Some(sample) = &plan.sample_by {
        columns.insert(sample.ts_idx);
        columns.extend(sample.key_cols.iter().copied());
    }
    if let Some(latest) = &plan.latest_on {
        columns.insert(latest.ts_idx);
        columns.extend(latest.key_cols.iter().copied());
    }
    if let Some(idx) = plan.fl_ts_idx {
        columns.insert(idx);
    }
    for def in &plan.windows {
        if let Some(arg) = &def.arg {
            arg.collect_columns(&mut columns);
        }
        if let Some(arg) = &def.arg2 {
            arg.collect_columns(&mut columns);
        }
        for e in &def.partition_by {
            e.collect_columns(&mut columns);
        }
        for item in &def.order_by {
            item.expr.collect_columns(&mut columns);
        }
        if let Some(d) = &def.default {
            d.collect_columns(&mut columns);
        }
    }
    plan.referenced_columns = columns;
}

/// Flatten `GROUP BY` items containing `ROLLUP`/`CUBE`/`GROUPING
/// SETS` into the full key list plus the expansion (one key subset
/// per leg). Returns `(flat, None)` for a plain `GROUP BY`.
#[allow(clippy::type_complexity)]
pub(super) fn flatten_group_by(
    exprs: &[AstExpr],
) -> Result<(Vec<AstExpr>, Option<Vec<Vec<AstExpr>>>)> {
    fn push_flat(flat: &mut Vec<AstExpr>, e: &AstExpr) {
        if !flat.iter().any(|f| f == e) {
            flat.push(e.clone());
        }
    }
    let mut flat: Vec<AstExpr> = Vec::new();
    let mut per_element: Vec<Vec<Vec<AstExpr>>> = Vec::new();
    let mut has_modifier = false;
    for e in exprs {
        match e {
            // sqlparser groups each ROLLUP/CUBE element into a unit
            // (`Vec<Expr>`, usually a singleton or a parenthesised
            // tuple); alternatives combine whole units.
            AstExpr::Rollup(units) => {
                has_modifier = true;
                for unit in units {
                    for k in unit {
                        push_flat(&mut flat, k);
                    }
                }
                let mut alts: Vec<Vec<AstExpr>> = Vec::with_capacity(units.len() + 1);
                for n in (0..=units.len()).rev() {
                    let mut alt: Vec<AstExpr> = Vec::new();
                    for unit in &units[..n] {
                        for k in unit {
                            if !alt.iter().any(|a| a == k) {
                                alt.push(k.clone());
                            }
                        }
                    }
                    alts.push(alt);
                }
                per_element.push(alts);
            }
            AstExpr::Cube(units) => {
                has_modifier = true;
                if units.len() > 10 {
                    return unsupported("GROUP BY CUBE with more than 10 keys");
                }
                for unit in units {
                    for k in unit {
                        push_flat(&mut flat, k);
                    }
                }
                let n = units.len();
                let mut alts: Vec<Vec<AstExpr>> = Vec::with_capacity(1usize << n);
                for mask in (0usize..(1usize << n)).rev() {
                    let mut subset: Vec<AstExpr> = Vec::new();
                    for (i, unit) in units.iter().enumerate() {
                        if mask & (1usize << (n - 1 - i)) != 0 {
                            for k in unit {
                                if !subset.iter().any(|a| a == k) {
                                    subset.push(k.clone());
                                }
                            }
                        }
                    }
                    alts.push(subset);
                }
                per_element.push(alts);
            }
            AstExpr::GroupingSets(sets) => {
                has_modifier = true;
                for s in sets {
                    for k in s {
                        push_flat(&mut flat, k);
                    }
                }
                per_element.push(sets.clone());
            }
            other => {
                push_flat(&mut flat, other);
                per_element.push(vec![vec![other.clone()]]);
            }
        }
    }
    if !has_modifier {
        return Ok((flat, None));
    }
    // Cartesian product of the per-element alternatives.
    let mut legs: Vec<Vec<AstExpr>> = vec![Vec::new()];
    for alts in &per_element {
        let mut next: Vec<Vec<AstExpr>> = Vec::new();
        for leg in &legs {
            for alt in alts {
                let mut combined = leg.clone();
                for k in alt {
                    if !combined.iter().any(|c| c == k) {
                        combined.push(k.clone());
                    }
                }
                next.push(combined);
                if next.len() > 64 {
                    return unsupported(
                        "GROUP BY ROLLUP/CUBE/GROUPING SETS expansion exceeds 64 grouping sets",
                    );
                }
            }
        }
        legs = next;
    }
    Ok((flat, Some(legs)))
}

/// Replace `GROUPING(...)` / `GROUPING_ID(...)` calls in `expr` with
/// the literal bitmask for the grouping set `present` (first
/// argument is the most significant bit; a bit is 1 when its
/// argument is aggregated away in this leg). Arguments must be
/// grouping expressions of the query (members of `flat`).
fn replace_grouping_calls(expr: &mut Expr, present: &[Expr], flat: &[Expr]) -> Result<()> {
    if let Expr::Function { name, args, .. } = &*expr {
        if name == "grouping" || name == "grouping_id" {
            let mut mask: i64 = 0;
            for arg in args {
                if !flat.iter().any(|f| f == arg) {
                    return type_error(format!(
                        "arguments to {name}() must be grouping expressions of the query"
                    ));
                }
                let bit = if present.iter().any(|p| p == arg) {
                    0i64
                } else {
                    1i64
                };
                mask = (mask << 1) | bit;
            }
            *expr = Expr::Literal(Value::Long(mask));
            return Ok(());
        }
    }
    match expr {
        Expr::Unary { expr, .. } => replace_grouping_calls(expr, present, flat),
        Expr::Binary { left, right, .. } => {
            replace_grouping_calls(left, present, flat)?;
            replace_grouping_calls(right, present, flat)
        }
        Expr::IsNull { expr, .. } => replace_grouping_calls(expr, present, flat),
        Expr::InList { expr, list, .. } => {
            replace_grouping_calls(expr, present, flat)?;
            for e in list {
                replace_grouping_calls(e, present, flat)?;
            }
            Ok(())
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            replace_grouping_calls(expr, present, flat)?;
            replace_grouping_calls(low, present, flat)?;
            replace_grouping_calls(high, present, flat)
        }
        Expr::Like { expr, pattern, .. } => {
            replace_grouping_calls(expr, present, flat)?;
            replace_grouping_calls(pattern, present, flat)
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                replace_grouping_calls(o, present, flat)?;
            }
            for (cond, res) in whens {
                replace_grouping_calls(cond, present, flat)?;
                replace_grouping_calls(res, present, flat)?;
            }
            if let Some(e) = else_result {
                replace_grouping_calls(e, present, flat)?;
            }
            Ok(())
        }
        Expr::Cast { expr, .. } => replace_grouping_calls(expr, present, flat),
        Expr::Function { args, .. } => {
            for a in args {
                replace_grouping_calls(a, present, flat)?;
            }
            Ok(())
        }
        Expr::Extract { expr, .. } => replace_grouping_calls(expr, present, flat),
        Expr::IsDistinctFrom { left, right, .. } => {
            replace_grouping_calls(left, present, flat)?;
            replace_grouping_calls(right, present, flat)
        }
        Expr::InSubquery { expr, .. } => replace_grouping_calls(expr, present, flat),
        Expr::AnyAllSubquery { expr, .. } => replace_grouping_calls(expr, present, flat),
        Expr::StrictNull { args, body, .. } => {
            for a in args {
                replace_grouping_calls(a, present, flat)?;
            }
            replace_grouping_calls(body, present, flat)
        }
        _ => Ok(()),
    }
}

/// Replace subtrees identical to an omitted grouping key with a
/// typed NULL (`CAST(NULL AS <key type>)`), so output types are
/// preserved in super-aggregate legs.
fn replace_omitted_keys(expr: &mut Expr, omitted: &[Expr]) {
    if let Some(key) = omitted.iter().find(|k| *k == expr) {
        let ty = key.ty();
        *expr = Expr::Cast {
            expr: Box::new(Expr::Literal(Value::Null)),
            target: ty,
        };
        return;
    }
    match expr {
        Expr::Unary { expr, .. } => replace_omitted_keys(expr, omitted),
        Expr::Binary { left, right, .. } => {
            replace_omitted_keys(left, omitted);
            replace_omitted_keys(right, omitted);
        }
        Expr::IsNull { expr, .. } => replace_omitted_keys(expr, omitted),
        Expr::InList { expr, list, .. } => {
            replace_omitted_keys(expr, omitted);
            for e in list {
                replace_omitted_keys(e, omitted);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            replace_omitted_keys(expr, omitted);
            replace_omitted_keys(low, omitted);
            replace_omitted_keys(high, omitted);
        }
        Expr::Like { expr, pattern, .. } => {
            replace_omitted_keys(expr, omitted);
            replace_omitted_keys(pattern, omitted);
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                replace_omitted_keys(o, omitted);
            }
            for (cond, res) in whens {
                replace_omitted_keys(cond, omitted);
                replace_omitted_keys(res, omitted);
            }
            if let Some(e) = else_result {
                replace_omitted_keys(e, omitted);
            }
        }
        Expr::Cast { expr, .. } => replace_omitted_keys(expr, omitted),
        Expr::Function { args, .. } => {
            for a in args {
                replace_omitted_keys(a, omitted);
            }
        }
        Expr::Extract { expr, .. } => replace_omitted_keys(expr, omitted),
        Expr::IsDistinctFrom { left, right, .. } => {
            replace_omitted_keys(left, omitted);
            replace_omitted_keys(right, omitted);
        }
        Expr::InSubquery { expr, .. } => replace_omitted_keys(expr, omitted),
        Expr::AnyAllSubquery { expr, .. } => replace_omitted_keys(expr, omitted),
        Expr::StrictNull { args, body, .. } => {
            for a in args {
                replace_omitted_keys(a, omitted);
            }
            replace_omitted_keys(body, omitted);
        }
        _ => {}
    }
}

/// Per-leg transforms over the select-list/HAVING/ORDER BY trees:
/// `GROUPING()` calls become literals for `present`, then omitted
/// keys become typed NULLs. Aggregate arguments live in the
/// registry and are intentionally untouched.
pub(super) fn transform_grouped_trees(
    plan: &mut SelectPlan,
    present: &[Expr],
    flat: &[Expr],
) -> Result<()> {
    for item in &mut plan.projection {
        replace_grouping_calls(&mut item.expr, present, flat)?;
    }
    if let Some(h) = &mut plan.having {
        replace_grouping_calls(h, present, flat)?;
    }
    for item in &mut plan.order_by {
        replace_grouping_calls(&mut item.expr, present, flat)?;
    }
    let omitted: Vec<Expr> = flat
        .iter()
        .filter(|k| !present.iter().any(|p| p == *k))
        .cloned()
        .collect();
    if !omitted.is_empty() {
        for item in &mut plan.projection {
            replace_omitted_keys(&mut item.expr, &omitted);
        }
        if let Some(h) = &mut plan.having {
            replace_omitted_keys(h, &omitted);
        }
        for item in &mut plan.order_by {
            replace_omitted_keys(&mut item.expr, &omitted);
        }
    }
    Ok(())
}

/// `SELECT DISTINCT ON (k...)... ORDER BY k...,...`: add a hidden
/// `row_number() OVER (PARTITION BY k... ORDER BY <query order>)`
/// projection to the inner plan and wrap it in an outer derived
/// select keeping `rn = 1`, re-applying order (by hidden column
/// where the key is not a plain projection) and limit.
pub(super) fn distinct_on_rewrite(mut plan: SelectPlan) -> Result<QueryPlan> {
    let distinct_on = std::mem::take(&mut plan.distinct_on);
    let orig_order = std::mem::take(&mut plan.order_by);
    let orig_limit = plan.limit;
    let orig_offset = plan.offset;
    plan.limit = None;
    plan.offset = 0;
    let orig_len = plan.projection.len();
    let win_order: Vec<WindowOrder> = if orig_order.is_empty() {
        distinct_on
            .iter()
            .map(|e| WindowOrder {
                expr: e.clone(),
                desc: false,
                nulls_first: None,
            })
            .collect()
    } else {
        orig_order
            .iter()
            .map(|o| WindowOrder {
                expr: o.expr.clone(),
                desc: o.desc,
                nulls_first: o.nulls_first,
            })
            .collect()
    };
    let win_id = plan.windows.len();
    plan.windows.push(WindowDef {
        func: WindowFunc::RowNumber,
        arg: None,
        arg2: None,
        star: false,
        offset: 0,
        default: None,
        partition_by: distinct_on,
        order_by: win_order,
        collect_order: Vec::new(),
        frame: None,
        ty: SqlType::Long,
    });
    plan.projection.push(ProjectionItem {
        expr: Expr::Window {
            id: win_id,
            ty: SqlType::Long,
        },
        name: "__esuyo_distinct_on_rn".to_string(),
    });
    let mut outer_order: Vec<OrderItem> = Vec::with_capacity(orig_order.len());
    for (i, item) in orig_order.iter().enumerate() {
        let idx = match plan.projection[..orig_len]
            .iter()
            .position(|p| p.expr == item.expr)
        {
            Some(pos) => pos,
            None => {
                let idx = plan.projection.len();
                plan.projection.push(ProjectionItem {
                    expr: item.expr.clone(),
                    name: format!("__esuyo_distinct_on_ord{i}"),
                });
                idx
            }
        };
        outer_order.push(OrderItem {
            expr: Expr::Column {
                idx,
                name: plan.projection[idx].name.clone(),
                ty: item.expr.ty(),
            },
            desc: item.desc,
            nulls_first: item.nulls_first,
        });
    }
    refresh_referenced(&mut plan);
    let qp = QueryPlan::Select(Box::new(plan));
    let inner_columns = qp.output_columns();
    let mut outer_ref = BTreeSet::new();
    for i in 0..orig_len {
        outer_ref.insert(i);
    }
    outer_ref.insert(orig_len);
    for o in &outer_order {
        if let Expr::Column { idx, .. } = &o.expr {
            outer_ref.insert(*idx);
        }
    }
    let projection: Vec<ProjectionItem> = inner_columns[..orig_len]
        .iter()
        .enumerate()
        .map(|(idx, c)| ProjectionItem {
            expr: Expr::Column {
                idx,
                name: c.name.clone(),
                ty: c.ty,
            },
            name: c.name.clone(),
        })
        .collect();
    let outer = SelectPlan {
        table: None,
        schema: Vec::new(),
        source: Some(Box::new(SourcePlan::Derived {
            query: Box::new(qp),
            qualifier: String::new(),
            column_aliases: Vec::new(),
            view: None,
        })),
        columns: inner_columns,
        projection,
        where_expr: Some(Expr::Binary {
            op: BinaryOp::Eq,
            left: Box::new(Expr::Column {
                idx: orig_len,
                name: "__esuyo_distinct_on_rn".to_string(),
                ty: SqlType::Long,
            }),
            right: Box::new(Expr::Literal(Value::Long(1))),
            ty: SqlType::Bool,
        }),
        group_by: Vec::new(),
        grouping_sets: Vec::new(),
        having: None,
        aggregates: Vec::new(),
        distinct: false,
        distinct_on: Vec::new(),
        order_by: outer_order,
        limit: orig_limit,
        offset: orig_offset,
        referenced_columns: outer_ref,
        is_aggregate: false,
        sample_by: None,
        latest_on: None,
        fl_ts_idx: None,
        windows: Vec::new(),
        locks: Vec::new(),
    };
    Ok(QueryPlan::Select(Box::new(outer)))
}

/// Expand `ROLLUP`/`CUBE`/`GROUPING SETS`: clone the plan per
/// grouping set with that subset as `group_by`, omitted keys and
/// `GROUPING()` folded per leg, legs folded as `UNION ALL`, and
/// the query's ORDER BY/LIMIT applied over the whole result via a
/// derived outer select (hidden order columns) or the union's own
/// limit tail when there is no ORDER BY.
pub(super) fn rollup_rewrite(mut plan: SelectPlan) -> Result<QueryPlan> {
    let sets = std::mem::take(&mut plan.grouping_sets);
    let flat = plan.group_by.clone();
    if sets.iter().any(|s| s.is_empty()) && plan.aggregates.is_empty() {
        return unsupported(
            "GROUPING SETS with an empty grouping set requires an aggregate in the select list",
        );
    }
    let orig_order = plan.order_by.clone();
    let orig_limit = plan.limit;
    let orig_offset = plan.offset;
    let orig_len = plan.projection.len();

    // Single leg: keep the plan shape (and its ORDER BY/LIMIT).
    if sets.len() == 1 {
        let mut leg = plan;
        leg.group_by = sets[0].clone();
        transform_grouped_trees(&mut leg, &sets[0], &flat)?;
        return Ok(QueryPlan::Select(Box::new(leg)));
    }

    let mut legs: Vec<QueryPlan> = Vec::with_capacity(sets.len());
    let mut unified: Option<Vec<SqlType>> = None;
    for set in &sets {
        let mut leg = plan.clone();
        leg.group_by = set.clone();
        transform_grouped_trees(&mut leg, set, &flat)?;
        // Hidden order projections (transformed per leg).
        let leg_order = leg.order_by.clone();
        for (i, item) in leg_order.iter().enumerate() {
            leg.projection.push(ProjectionItem {
                expr: item.expr.clone(),
                name: format!("__esuyo_rollup_ord{i}"),
            });
        }
        leg.order_by = Vec::new();
        leg.limit = None;
        leg.offset = 0;
        refresh_referenced(&mut leg);
        let leg_types = leg.output_types();
        unified = Some(match unified {
            None => leg_types,
            Some(prev) => {
                let mut u = Vec::with_capacity(prev.len());
                for (a, b) in prev.iter().zip(leg_types.iter()) {
                    u.push(unify_union_types(*a, *b)?);
                }
                u
            }
        });
        legs.push(QueryPlan::Select(Box::new(leg)));
    }
    let unified = unified.unwrap_or_default();
    let mut folded = legs.remove(0);
    for leg in legs {
        folded = QueryPlan::Union(Box::new(UnionPlan {
            left: Box::new(folded),
            right: Box::new(leg),
            all: true,
            recursive_name: None,
            output_types: unified.clone(),
            order_by: Vec::new(),
            limit: None,
            offset: 0,
        }));
    }
    if orig_order.is_empty() {
        if let QueryPlan::Union(u) = &mut folded {
            u.limit = orig_limit;
            u.offset = orig_offset;
        }
        return Ok(folded);
    }
    // Outer derived select: project only the original columns,
    // order by the hidden per-leg order columns, apply limit.
    let inner_columns = folded.output_columns();
    let mut outer_ref = BTreeSet::new();
    for i in 0..orig_len {
        outer_ref.insert(i);
    }
    let mut outer_order: Vec<OrderItem> = Vec::with_capacity(orig_order.len());
    for (i, item) in orig_order.iter().enumerate() {
        outer_ref.insert(orig_len + i);
        outer_order.push(OrderItem {
            expr: Expr::Column {
                idx: orig_len + i,
                name: format!("__esuyo_rollup_ord{i}"),
                ty: item.expr.ty(),
            },
            desc: item.desc,
            nulls_first: item.nulls_first,
        });
    }
    let projection: Vec<ProjectionItem> = inner_columns[..orig_len]
        .iter()
        .enumerate()
        .map(|(idx, c)| ProjectionItem {
            expr: Expr::Column {
                idx,
                name: c.name.clone(),
                ty: c.ty,
            },
            name: c.name.clone(),
        })
        .collect();
    let outer = SelectPlan {
        table: None,
        schema: Vec::new(),
        source: Some(Box::new(SourcePlan::Derived {
            query: Box::new(folded),
            qualifier: String::new(),
            column_aliases: Vec::new(),
            view: None,
        })),
        columns: inner_columns,
        projection,
        where_expr: None,
        group_by: Vec::new(),
        grouping_sets: Vec::new(),
        having: None,
        aggregates: Vec::new(),
        distinct: false,
        distinct_on: Vec::new(),
        order_by: outer_order,
        limit: orig_limit,
        offset: orig_offset,
        referenced_columns: outer_ref,
        is_aggregate: false,
        sample_by: None,
        latest_on: None,
        fl_ts_idx: None,
        windows: Vec::new(),
        locks: Vec::new(),
    };
    Ok(QueryPlan::Select(Box::new(outer)))
}

/// Apply `alias(c1, c2,...)` column renames positionally. These are
/// FROM-clause renames: they change the output `name` only, never
/// `physical_name` (the privilege collector needs the physical name
/// — review R6-1).
pub(super) fn apply_column_aliases(cols: &mut [CombinedColumn], aliases: &[String]) -> Result<()> {
    if aliases.len() > cols.len() {
        return type_error(format!(
            "table alias has {} column names for {} columns",
            aliases.len(),
            cols.len()
        ));
    }
    for (col, alias) in cols.iter_mut().zip(aliases.iter()) {
        col.name = alias.clone();
    }
    Ok(())
}

/// Relation-defining renames (a view's own column list
/// `CREATE VIEW v(x, y) AS …`, a CTE definition's column list):
/// these names *are* the relation's columns for privilege purposes,
/// so they update `physical_name` as well as `name` (review R6-1).
pub(super) fn apply_relation_column_aliases(
    cols: &mut [CombinedColumn],
    aliases: &[String],
) -> Result<()> {
    apply_column_aliases(cols, aliases)?;
    for (col, alias) in cols.iter_mut().zip(aliases.iter()) {
        col.physical_name = alias.clone();
    }
    Ok(())
}

/// Rewrite `generate_series`/`unnest` table factors in a parsed
/// query via the statement-level TVF rewrite (review F10), so
/// table-function bodies plan exactly like the same query written
/// inline (body validation calls `plan_query` directly and would
/// otherwise miss the rewrite).
pub(super) fn rewrite_tvf_query(query: &mut sast::Query) -> Result<()> {
    let mut stmt = sast::Statement::Query(Box::new(query.clone()));
    super::super::pg_compat::rewrite_generate_series(&mut stmt)?;
    if let sast::Statement::Query(q) = stmt {
        *query = *q;
    }
    Ok(())
}

/// Add `offset` to every column index in `expr` (subquery interiors keep
/// their own schema and are cloned unchanged).
pub(super) fn shift_expr_columns(expr: &Expr, offset: usize) -> Expr {
    let shift = |e: &Expr| shift_expr_columns(e, offset);
    match expr {
        Expr::Column { idx, name, ty } => Expr::Column {
            idx: idx + offset,
            name: name.clone(),
            ty: *ty,
        },
        Expr::Unary {
            op,
            expr: inner,
            ty,
        } => Expr::Unary {
            op: *op,
            expr: Box::new(shift(inner)),
            ty: *ty,
        },
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => Expr::Binary {
            op: *op,
            left: Box::new(shift(left)),
            right: Box::new(shift(right)),
            ty: *ty,
        },
        Expr::IsNull {
            expr: inner,
            negated,
        } => Expr::IsNull {
            expr: Box::new(shift(inner)),
            negated: *negated,
        },
        Expr::InList {
            expr: inner,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(shift(inner)),
            list: list.iter().map(&shift).collect(),
            negated: *negated,
        },
        Expr::Between {
            expr: inner,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(shift(inner)),
            low: Box::new(shift(low)),
            high: Box::new(shift(high)),
            negated: *negated,
        },
        Expr::Like {
            expr: inner,
            pattern,
            negated,
            case_insensitive,
        } => Expr::Like {
            expr: Box::new(shift(inner)),
            pattern: Box::new(shift(pattern)),
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => Expr::Case {
            operand: operand.as_ref().map(|o| Box::new(shift(o))),
            whens: whens.iter().map(|(c, r)| (shift(c), shift(r))).collect(),
            else_result: else_result.as_ref().map(|e| Box::new(shift(e))),
            ty: *ty,
        },
        Expr::Cast {
            expr: inner,
            target,
        } => Expr::Cast {
            expr: Box::new(shift(inner)),
            target: *target,
        },
        Expr::Function { name, args, ty } => Expr::Function {
            name: name.clone(),
            args: args.iter().map(&shift).collect(),
            ty: *ty,
        },
        Expr::Extract { field, expr: inner } => Expr::Extract {
            field: field.clone(),
            expr: Box::new(shift(inner)),
        },
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => Expr::IsDistinctFrom {
            left: Box::new(shift(left)),
            right: Box::new(shift(right)),
            negated: *negated,
        },
        Expr::InSubquery {
            expr: inner,
            plan,
            negated,
        } => Expr::InSubquery {
            expr: Box::new(shift(inner)),
            plan: plan.clone(),
            negated: *negated,
        },
        Expr::AnyAllSubquery {
            expr: inner,
            op,
            all,
            plan,
            elem_ty,
        } => Expr::AnyAllSubquery {
            expr: Box::new(shift(inner)),
            op: *op,
            all: *all,
            plan: plan.clone(),
            elem_ty: *elem_ty,
        },
        Expr::StrictNull { args, body, ty } => Expr::StrictNull {
            args: args.iter().map(&shift).collect(),
            body: Box::new(shift(body)),
            ty: *ty,
        },
        other => other.clone(),
    }
}
