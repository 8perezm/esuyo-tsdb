use super::*;

/// Refuse a function name qualified by a schema other than
/// `public` (review F4): this engine has a single user schema
/// (`public`, namespace 2200 in `pg_proc`), and silently stripping
/// arbitrary qualifiers made `nosuchschema.abs(…)` call the public
/// (or builtin) function. `pg_catalog` is accepted by callers that
/// route to builtins; it is never a user-function schema.
pub(crate) fn check_function_schema(qualifier: &[String]) -> Result<()> {
    if qualifier.is_empty() || qualifier.iter().map(|s| s.as_str()).eq(["public"]) {
        return Ok(());
    }
    Err(Error::TypeError(format!(
        "schema {:?} does not exist",
        qualifier.join(".")
    )))
}

/// Combined columns for function parameters: named parameters by
/// name, unnamed ones by their synthetic `$n` position name.
fn udf_param_columns(params: &[super::super::udf::UdfParam]) -> Vec<CombinedColumn> {
    params
        .iter()
        .enumerate()
        .map(|(i, p)| CombinedColumn {
            qualifier: String::new(),
            underlying: None,
            name: p
                .name
                .clone()
                .unwrap_or_else(|| super::super::udf::synthetic_param_name(i)),
            physical_name: p
                .name
                .clone()
                .unwrap_or_else(|| super::super::udf::synthetic_param_name(i)),
            ty: p.ty,
        })
        .collect()
}

/// Planning context for a function body: no CTEs, no outer scope
/// (bodies cannot correlate), depth advanced by one expansion.
fn udf_body_ctx(ctx: &PlanCtx) -> PlanCtx {
    let mut body_ctx = ctx.clone();
    body_ctx.ctes.clear();
    body_ctx.outer.clear();
    body_ctx.udf_depth += 1;
    body_ctx.view_depth += 1;
    body_ctx
}

/// Rewrite `$n` placeholders in a scalar body AST to the
/// synthetic/named parameter identifiers so the body can be
/// planned over the parameter columns.
fn rewrite_scalar_placeholders(
    func: &super::super::udf::UserFunction,
    mut expr: AstExpr,
) -> Result<AstExpr> {
    let args: Vec<AstExpr> = func
        .params
        .iter()
        .enumerate()
        .map(|(i, p)| {
            AstExpr::Identifier(sast::Ident::new(
                p.name
                    .clone()
                    .unwrap_or_else(|| super::super::udf::synthetic_param_name(i)),
            ))
        })
        .collect();
    let names: Vec<Option<String>> = func.params.iter().map(|p| p.name.clone()).collect();
    let mut sub = super::super::udf::ParamSubstituter::new(names, args, false);
    sub.expr(&mut expr);
    sub.finish(&func.name)?;
    Ok(expr)
}

pub(super) fn validate_user_function(
    engine: &crate::Engine,
    func: &super::super::udf::UserFunction,
    ctx: &PlanCtx,
) -> Result<()> {
    if AggFunc::from_name(&func.name).is_some() {
        return Err(Error::TypeError(format!(
            "function name {:?} collides with a built-in aggregate function and cannot be redefined",
            func.name
        )));
    }
    if is_builtin_function_name(&func.name) {
        return Err(Error::TypeError(format!(
            "function name {:?} collides with a built-in function and cannot be redefined",
            func.name
        )));
    }
    // Default expressions must be constant (no parameters, no
    // columns) and castable to the parameter type.
    let body_ctx = udf_body_ctx(ctx);
    // Planned DEFAULT expressions retained for the F2 volatility
    // check below (a volatile default bound to a multi-use
    // parameter would be re-evaluated per reference after
    // inlining; PostgreSQL evaluates it once per call).
    let mut planned_defaults: Vec<Option<Expr>> = Vec::with_capacity(func.params.len());
    for (i, p) in func.params.iter().enumerate() {
        if let Some(default_sql) = &p.default_sql {
            let ast = super::super::udf::parse_expr_text(default_sql).map_err(|e| {
                Error::TypeError(format!(
                    "function {} parameter ${} has an invalid DEFAULT: {e}",
                    func.signature(),
                    i + 1
                ))
            })?;
            let planned = plan_expr_over_columns(engine, &body_ctx, &[], &ast)?;
            super::super::udf::check_planned_expr(&planned, false)?;
            if !super::super::udf::castable(planned.ty(), p.ty) {
                return Err(Error::TypeError(format!(
                    "function {} parameter ${} DEFAULT yields {} which cannot be cast to {}",
                    func.signature(),
                    i + 1,
                    planned.ty(),
                    p.ty
                )));
            }
            planned_defaults.push(Some(planned));
        } else {
            planned_defaults.push(None);
        }
    }
    match &func.ret {
        super::super::udf::UdfReturn::Scalar(ret_ty) => {
            let ast = super::super::udf::parse_scalar_body(&func.body_sql)?;
            let ast = rewrite_scalar_placeholders(func, ast)?;
            let columns = udf_param_columns(&func.params);
            let planned = plan_expr_over_columns(engine, &body_ctx, &columns, &ast)?;
            let nodes = super::super::udf::check_planned_expr(&planned, true)?;
            if nodes > super::super::udf::MAX_UDF_BODY_NODES {
                return Err(Error::TypeError(format!(
                    "function {} body exceeds the maximum expression size",
                    func.signature()
                )));
            }
            if !super::super::udf::castable(planned.ty(), *ret_ty) {
                return Err(Error::TypeError(format!(
                    "function {} body returns {} but the declared return type is {}",
                    func.signature(),
                    planned.ty(),
                    ret_ty
                )));
            }
            // Review N14: an unknown text literal body (e.g.
            // `RETURNS BIGINT AS $$ SELECT 'hi' $$`) is castable in
            // the abstract but unparseable in fact; PostgreSQL
            // (check_function_bodies) refuses it at CREATE.
            if matches!(planned, Expr::Literal(Value::Text(_))) {
                coerce_text_literal(planned.clone(), *ret_ty).map_err(|e| {
                    Error::TypeError(format!(
                        "function {} body returns {} which cannot be cast to {}: {e}",
                        func.signature(),
                        planned.ty(),
                        ret_ty
                    ))
                })?;
            }
            // F2: a volatile DEFAULT bound to a parameter the body
            // references more than once (plus the STRICT guard)
            // would be re-evaluated per reference after inlining.
            let refs = super::super::udf::count_param_refs(&planned, func.params.len());
            for (i, default) in planned_defaults.iter().enumerate() {
                if let Some(default) = default {
                    let evals = refs[i] + usize::from(func.strict);
                    super::super::udf::check_volatile_argument(&func.name, i, default, evals)?;
                }
            }
        }
        super::super::udf::UdfReturn::SetOf(_) | super::super::udf::UdfReturn::Table(_) => {
            let declared = func.output_columns();
            let query0 = super::super::udf::parse_query_body(&func.body_sql)?;
            // F5: a parameter named like a RETURNS TABLE/SETOF
            // output column collides (PostgreSQL refuses this at
            // CREATE). Only folded (all-lowercase) parameter names
            // participate in by-name substitution, so only those
            // can collide.
            for p in &func.params {
                if let Some(pname) = &p.name {
                    if *pname != pname.to_ascii_lowercase() {
                        continue;
                    }
                    if declared
                        .iter()
                        .any(|(out_name, _)| out_name.to_ascii_lowercase() == *pname)
                    {
                        return Err(Error::TypeError(format!(
                            "function {} parameter name {pname:?} collides with an output column name",
                            func.signature()
                        )));
                    }
                }
            }
            // F5: a parameter named like a column of any table in
            // the body's FROM clause would silently replace that
            // column everywhere (bare-identifier substitution
            // happens before planning). Refuse at CREATE with a
            // rename suggestion instead of answering wrongly at
            // call time. Qualified references would still bind to
            // the column, but refusing uniformly keeps one
            // unambiguous meaning per name.
            {
                let mut body_cols: Vec<String> = Vec::new();
                for tname in super::super::udf::collect_from_table_names(&query0) {
                    if let Ok(handle) = engine.lookup_table(&tname) {
                        body_cols
                            .extend(handle.schema().iter().map(|c| c.name.to_ascii_lowercase()));
                    }
                }
                for p in &func.params {
                    if let Some(pname) = &p.name {
                        if *pname == pname.to_ascii_lowercase()
                            && body_cols.iter().any(|c| c == pname)
                        {
                            return Err(Error::TypeError(format!(
                                "function {} parameter name {pname:?} collides with a column of the same name in the function body; rename the parameter (or use $n references) so the column binds unambiguously",
                                func.signature()
                            )));
                        }
                    }
                }
            }
            // Validate the body against the current catalog.
            // Parameters are substituted with typed dummy literals
            // first (review F6): an integer dummy satisfies the
            // planner's LIMIT/OFFSET integer-constant requirement,
            // so `LIMIT n` / `LIMIT $1` bodies create cleanly. If
            // the dummy pass fails, the historical typed-NULL pass
            // runs (some bodies only type-check with NULLs, e.g.
            // IS NULL tests on the parameter); if both fail, the
            // NULL-pass error is reported (the pre-F6 messages).
            let names: Vec<Option<String>> = func.params.iter().map(|p| p.name.clone()).collect();
            let run_pass = |args_sql: Vec<String>| -> Result<usize> {
                let args: Vec<AstExpr> = args_sql
                    .iter()
                    .map(|s| super::super::udf::parse_expr_text(s))
                    .collect::<Result<Vec<_>>>()?;
                let mut q = query0.clone();
                let mut sub = super::super::udf::ParamSubstituter::new(names.clone(), args, true);
                sub.query(&mut q);
                sub.finish(&func.name)?;
                // F2 (table bodies): volatile DEFAULT substituted
                // at more than one site would evaluate per site.
                for (i, default) in planned_defaults.iter().enumerate() {
                    if let Some(default) = default {
                        super::super::udf::check_volatile_argument(
                            &func.name,
                            i,
                            default,
                            sub.refs[i],
                        )?;
                    }
                }
                rewrite_tvf_query(&mut q)?;
                let planned = plan_query(engine, &q, &body_ctx)?;
                check_table_function_outputs(&planned, &declared, &func.signature(), true)?;
                Ok(sub.refs.iter().sum())
            };
            let dummy_sql: Vec<String> = func
                .params
                .iter()
                .map(|p| super::super::udf::dummy_literal_sql(p.ty))
                .collect();
            match run_pass(dummy_sql) {
                Ok(_) => {}
                Err(dummy_err) => {
                    let null_sql: Vec<String> = func
                        .params
                        .iter()
                        .map(|p| format!("NULL::{}", super::super::udf::sql_type_name(p.ty)))
                        .collect();
                    match run_pass(null_sql) {
                        Ok(_) => {}
                        // Both passes failed: report the dummy-pass
                        // error for LIMIT/OFFSET complaints (the
                        // NULL pass can only say the same thing less
                        // precisely), else the historical NULL-pass
                        // error.
                        Err(null_err) => {
                            if dummy_err.to_string().contains("LIMIT/OFFSET") {
                                return Err(dummy_err);
                            }
                            return Err(null_err);
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn is_volatile_function(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "now"
            | "clock_timestamp"
            | "statement_timestamp"
            | "timeofday"
            | "txid_current"
            | "random"
            | "nextval"
            | "currval"
            | "lastval"
            | "setval"
            | "gen_random_uuid"
            | "gen_random_text"
            | "uuid"
            | "pg_backend_pid"
            | "pg_sleep"
            | "pg_cancel_backend"
            | "pg_terminate_backend"
            | "pg_notify"
            | "pg_notification_queue_usage"
            | "pg_listening_channels"
    )
}

/// Expand a set-returning user-defined function call in `FROM`
/// (`FROM tf(1, x := 2)`): arguments must be constants, are
/// substituted into the body query AST, and the body is planned
/// as a derived table (exactly like a view expansion, with the
/// shared depth guard). Returns `Ok(None)` when no
/// table/set-returning overload is registered under the name.
pub(super) fn plan_udf_table_factor(
    engine: &crate::Engine,
    name_obj: &sast::ObjectName,
    args: &sast::TableFunctionArgs,
    alias: &Option<sast::TableAlias>,
    ctx: &PlanCtx,
) -> Result<Option<(SourcePlan, Vec<CombinedColumn>)>> {
    // Schema qualifier (review F4): `pg_catalog.…` never expands
    // a user function; other schemas do not exist here.
    let qualifier = object_name_qualifier(name_obj)?;
    if qualifier.iter().map(|s| s.as_str()).eq(["pg_catalog"]) {
        return Ok(None);
    }
    check_function_schema(&qualifier)?;
    let table = object_name_last(name_obj)?;
    let overloads = engine.user_functions_named(&table);
    let has_scalar = overloads.iter().any(|f| f.is_scalar());
    // Review N12: scalar overloads of the same name are fallback
    // candidates in FROM, so their parameter names are "known" to
    // the named-argument pre-check below.
    let scalar_param_names: Vec<String> = overloads
        .iter()
        .filter(|f| f.is_scalar())
        .flat_map(|f| f.params.iter().filter_map(|p| p.name.clone()))
        .collect();
    let candidates: Vec<super::super::udf::UserFunction> =
        overloads.into_iter().filter(|f| !f.is_scalar()).collect();
    if candidates.is_empty() {
        if has_scalar {
            // Scalar function in FROM (review F10): PostgreSQL
            // returns one row with one column named after the
            // function. Synthesize that as a derived table.
            return plan_scalar_udf_factor(engine, &table, args, alias, ctx);
        }
        return Ok(None);
    }
    if ctx.view_depth >= 16 || ctx.udf_depth >= super::super::udf::MAX_UDF_DEPTH {
        return type_error(format!(
            "table function expansion too deep at {table} (recursive function definition?)"
        ));
    }
    let (alias_name, col_aliases): (Option<String>, Vec<String>) = match alias {
        Some(a) => (
            Some(norm_ident(&a.name)),
            a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
        ),
        None => (None, Vec::new()),
    };
    let arg_asts: Vec<sast::FunctionArg> = args.args.clone();
    let mut raw: Vec<(Option<String>, AstExpr)> = Vec::with_capacity(arg_asts.len());
    for arg in &arg_asts {
        match arg {
            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                raw.push((None, e.clone()));
            }
            sast::FunctionArg::Named {
                name: pname,
                arg: sast::FunctionArgExpr::Expr(e),
                ..
            } => {
                raw.push((Some(norm_ident(pname)), e.clone()));
            }
            _ => return unsupported(format!("arguments of table function {table}")),
        }
    }
    check_binding_syntax(&table, &raw)?;
    for (pname, _) in &raw {
        if let Some(n) = pname {
            let known = candidates.iter().any(|c| {
                c.params
                    .iter()
                    .any(|p| p.name.as_deref() == Some(n.as_str()))
            }) || scalar_param_names.iter().any(|p| p == n);
            if !known {
                return Err(Error::TypeError(format!(
                    "function {table} has no parameter named {n:?}"
                )));
            }
        }
    }
    // Bind + score candidates exactly like the scalar path, but
    // arguments must be constants (planned over an empty scope).
    // (score, defaults_used, candidate, bound AST args, planned
    // args) — type inferred from the assignments below.
    let mut best = None;
    let mut best_tie = false;
    for cand in &candidates {
        let mut slots: Vec<Option<AstExpr>> = vec![None; cand.params.len()];
        let mut positional = 0usize;
        let mut viable = true;
        for (pname, ast) in &raw {
            let slot = match pname {
                Some(n) => {
                    match cand
                        .params
                        .iter()
                        .position(|p| p.name.as_deref() == Some(n.as_str()))
                    {
                        Some(s) => s,
                        None => {
                            viable = false;
                            break;
                        }
                    }
                }
                None => {
                    let s = positional;
                    positional += 1;
                    s
                }
            };
            if slot >= slots.len() || slots[slot].is_some() {
                viable = false;
                break;
            }
            slots[slot] = Some(ast.clone());
        }
        if !viable
            || slots
                .iter()
                .zip(cand.params.iter())
                .any(|(s, p)| s.is_none() && p.default_sql.is_none())
        {
            continue;
        }
        let defaults_used = slots.iter().filter(|s| s.is_none()).count();
        let mut bound: Vec<AstExpr> = Vec::with_capacity(slots.len());
        let mut planned_bound: Vec<Expr> = Vec::with_capacity(slots.len());
        // F7: same implicit-cast scoring as the scalar path.
        let mut score = (0usize, 0usize, 0usize);
        for (slot, p) in slots.into_iter().zip(cand.params.iter()) {
            let from_default = slot.is_none();
            let ast = match slot {
                Some(ast) => ast,
                None => {
                    super::super::udf::parse_expr_text(p.default_sql.as_deref().expect("checked"))?
                }
            };
            let planned = plan_expr_over_columns(engine, ctx, &[], &ast).map_err(|e| {
                Error::TypeError(format!(
                    "table function {table} arguments must be constants: {e}"
                ))
            })?;
            super::super::udf::check_planned_expr(&planned, false)?;
            let aty = planned.ty();
            let arg_score = if from_default {
                if aty == p.ty {
                    Some((0usize, 0usize, 0usize))
                } else if aty == SqlType::Null {
                    Some((1, 0, 0))
                } else if super::super::udf::castable(aty, p.ty) {
                    Some((2, 0, 0))
                } else {
                    None
                }
            } else {
                super::super::udf::match_score(
                    aty,
                    p.ty,
                    super::super::udf::is_text_literal(&planned),
                )
            };
            match arg_score {
                Some((a, b, c)) => {
                    score.0 += a;
                    score.1 += b;
                    score.2 += c;
                }
                None => {
                    viable = false;
                    break;
                }
            }
            bound.push(ast);
            planned_bound.push(planned);
        }
        if !viable {
            continue;
        }
        match &best {
            None => {
                best = Some((score, defaults_used, cand.clone(), bound, planned_bound));
                best_tie = false;
            }
            Some((bs, bd, _, _, _)) if (score, defaults_used) < (*bs, *bd) => {
                best = Some((score, defaults_used, cand.clone(), bound, planned_bound));
                best_tie = false;
            }
            Some((bs, bd, _, _, _)) if score == *bs && defaults_used == *bd => {
                best_tie = true;
            }
            _ => {}
        }
    }
    let (_, _, cand, bound, planned_bound) = match best {
        Some(b) if !best_tie => b,
        Some(_) => {
            return Err(Error::TypeError(format!(
                "function {table} is ambiguous (multiple overloads match; cast an argument to disambiguate)"
            )));
        }
        None => {
            // Review N12: no table overload is viable for these
            // arguments — fall back to a scalar overload in FROM
            // (`SELECT * FROM scal1(41)` shape) when one exists.
            if has_scalar {
                return plan_scalar_udf_factor(engine, &table, args, alias, ctx);
            }
            return Err(Error::UndefinedFunction(format!(
                "function {table} does not exist for the supplied argument types"
            )));
        }
    };
    {
        // N7: EXECUTE privilege on the resolved overload.
        let ident = engine.session_identity_for(None);
        engine.check_function_execute(&ident, &cand.name, &cand.signature_types())?;
    }
    let declared = cand.output_columns();
    let mut query = super::super::udf::parse_query_body(&cand.body_sql)?;
    let names: Vec<Option<String>> = cand.params.iter().map(|p| p.name.clone()).collect();
    let mut sub = super::super::udf::ParamSubstituter::new(names, bound, true);
    sub.query(&mut query);
    sub.finish(&cand.name)?;
    // F2 (table bodies): a volatile constant argument substituted
    // at more than one site would evaluate per site.
    for (i, arg) in planned_bound.iter().enumerate() {
        super::super::udf::check_volatile_argument(&cand.name, i, arg, sub.refs[i])?;
    }
    rewrite_tvf_query(&mut query)?;
    let mut inner_ctx = ctx.clone();
    inner_ctx.view_depth = ctx.view_depth + 1;
    inner_ctx.udf_depth = ctx.udf_depth + 1;
    inner_ctx.ctes.clear();
    inner_ctx.outer.clear();
    let mut planned = plan_query(engine, &query, &inner_ctx)?;
    check_table_function_outputs(&planned, &declared, &cand.signature(), false)?;
    fixup_table_function_outputs(&mut planned, &declared, &cand.signature())?;
    let qualifier = alias_name.clone().unwrap_or_else(|| table.clone());
    let mut cols = planned.output_columns();
    for col in &mut cols {
        col.qualifier = qualifier.clone();
        col.underlying = Some(table.clone());
    }
    apply_column_aliases(&mut cols, &col_aliases)?;
    Ok(Some((
        SourcePlan::Derived {
            query: Box::new(planned),
            qualifier,
            column_aliases: col_aliases,
            view: None,
        },
        cols,
    )))
}

/// Plan a scalar user-defined function used in FROM
/// (`FROM scal1(41)`): a one-row, one-column derived table whose
/// column is named after the function (review F10). Built by
/// planning the synthesized `SELECT <call> AS <name>` query, so
/// overload resolution, binding checks (F12) and STRICT handling
/// are exactly the scalar-context ones. Arguments are planned
/// in the empty derived scope (constants only, like table
/// functions).
fn plan_scalar_udf_factor(
    engine: &crate::Engine,
    table: &str,
    args: &sast::TableFunctionArgs,
    alias: &Option<sast::TableAlias>,
    ctx: &PlanCtx,
) -> Result<Option<(SourcePlan, Vec<CombinedColumn>)>> {
    if ctx.view_depth >= 16 || ctx.udf_depth >= super::super::udf::MAX_UDF_DEPTH {
        return type_error(format!(
            "table function expansion too deep at {table} (recursive function definition?)"
        ));
    }
    let (alias_name, col_aliases): (Option<String>, Vec<String>) = match alias {
        Some(a) => (
            Some(norm_ident(&a.name)),
            a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
        ),
        None => (None, Vec::new()),
    };
    let args_sql: Vec<String> = args.args.iter().map(|a| a.to_string()).collect();
    let quoted = super::super::udf::quote_ident(table);
    let text = format!("SELECT {quoted}({}) AS {quoted}", args_sql.join(", "));
    let mut query = super::super::udf::parse_query_body(&text)?;
    let mut stmt = sast::Statement::Query(Box::new(query.clone()));
    super::super::pg_compat::rewrite_generate_series(&mut stmt)?;
    if let sast::Statement::Query(q) = stmt {
        query = *q;
    }
    let mut inner_ctx = ctx.clone();
    inner_ctx.view_depth = ctx.view_depth + 1;
    inner_ctx.udf_depth = ctx.udf_depth + 1;
    inner_ctx.ctes.clear();
    inner_ctx.outer.clear();
    let planned = plan_query(engine, &query, &inner_ctx)?;
    let qualifier = alias_name.clone().unwrap_or_else(|| table.to_string());
    let mut cols = planned.output_columns();
    for col in &mut cols {
        col.qualifier = qualifier.clone();
        col.underlying = Some(table.to_string());
    }
    apply_column_aliases(&mut cols, &col_aliases)?;
    Ok(Some((
        SourcePlan::Derived {
            query: Box::new(planned),
            qualifier,
            column_aliases: col_aliases,
            view: None,
        },
        cols,
    )))
}

impl<'a> ExprPlanner<'a> {
    pub(super) fn plan_function(&mut self, f: &sast::Function, allow_agg: bool) -> Result<Expr> {
        if f.over.is_some() && self.in_agg_arg {
            // PostgreSQL: a window call inside an aggregate argument
            // is a grouping error (42803), wherever it is nested in
            // the argument expression.
            return Err(Error::GroupingError(
                "aggregate function calls cannot contain window function calls".to_string(),
            ));
        }
        if f.over.is_some() && !self.allow_window {
            return Err(Error::Unsupported(
                "window functions (OVER) are only allowed in the SELECT list and ORDER BY"
                    .to_string(),
            ));
        }
        if f.null_treatment.is_some() {
            return unsupported("NULL treatment clauses");
        }
        if f.uses_odbc_syntax {
            return unsupported("ODBC function syntax");
        }
        if !matches!(f.parameters, sast::FunctionArguments::None) {
            return unsupported("parametric function parameters");
        }
        let name = object_name_last(&f.name)?;
        // Schema qualifier (review F4): `pg_catalog.fn(…)` always
        // resolves to the builtin, never a user function;
        // `public.fn(…)` is the user schema; any other qualifier
        // names a schema that does not exist here instead of
        // silently stripping it and calling the public/builtin
        // function.
        let qualifier = object_name_qualifier(&f.name)?;
        let pg_catalog_qualified = qualifier.iter().map(|s| s.as_str()).eq(["pg_catalog"]);
        if !pg_catalog_qualified {
            check_function_schema(&qualifier)?;
        }
        let (arg_asts, duplicate_treatment, agg_order) = match &f.args {
            sast::FunctionArguments::None => (Vec::new(), None, Vec::new()),
            sast::FunctionArguments::Subquery(subq) => {
                // R8-2: an ARRAY(subquery) over user tables is not
                // evaluated by this planner, but it must still be
                // privilege-checked first so an unauthorized caller
                // gets PostgreSQL's 42501 (via the collector on the
                // subquery plan) instead of a generic Unsupported —
                // and never a silently-erased success. Catalog-only
                // ARRAY subqueries were already degraded to NULL by
                // pg_compat rewrite and never reach here.
                if name.eq_ignore_ascii_case("array") {
                    if let Ok(qp) = self.plan_subquery(subq) {
                        let ident = super::super::roles::current_identity();
                        self.engine.check_query_select(&ident, &qp)?;
                    }
                }
                return unsupported("function arguments as subqueries");
            }
            sast::FunctionArguments::List(list) => {
                // `array_agg(x ORDER BY y)` / `string_agg(x, d ORDER BY y)`:
                // capture the inline ORDER BY as aggregate ordering. Other
                // clauses (WITHIN GROUP, LIMIT,...) stay unsupported.
                let mut order = Vec::new();
                for clause in &list.clauses {
                    let sast::FunctionArgumentClause::OrderBy(items) = clause else {
                        return unsupported("function argument clauses");
                    };
                    for item in items {
                        if item.with_fill.is_some() {
                            return unsupported("ORDER BY ... WITH FILL");
                        }
                        let desc = match &item.options.sort {
                            None | Some(sast::OrderBySort::Asc) => false,
                            Some(sast::OrderBySort::Desc) => true,
                            Some(sast::OrderBySort::Using(_)) => {
                                return unsupported("ORDER BY ... USING")
                            }
                        };
                        let nulls_first = item.options.nulls_first;
                        let expr = self.plan(&item.expr, false)?;
                        order.push(AggregateOrder {
                            expr,
                            desc,
                            nulls_first,
                        });
                    }
                }
                (list.args.clone(), list.duplicate_treatment, order)
            }
        };
        let distinct = match duplicate_treatment {
            Some(sast::DuplicateTreatment::Distinct) => true,
            Some(sast::DuplicateTreatment::All) | None => false,
        };

        // Aggregate `FILTER (WHERE...)`: planned over the input rows
        // (no nested aggregates or window functions), boolean-typed.
        // The aggregate planners below fold it into the aggregate
        // argument as `CASE WHEN <filter> THEN <arg> END`, which every
        // supported aggregate evaluates identically because they all
        // skip NULL inputs (PostgreSQL semantics). Rows whose filter
        // is FALSE or NULL therefore never reach the accumulator.
        let filter_expr: Option<Expr> = match &f.filter {
            Some(ast) => {
                let saved_allow_window = self.allow_window;
                self.allow_window = false;
                let planned = self.plan(ast, false);
                self.allow_window = saved_allow_window;
                let planned = planned?;
                match planned.ty() {
                    SqlType::Bool | SqlType::Null => Some(planned),
                    other => {
                        return type_error(format!("FILTER clause must be boolean, got {other}"))
                    }
                }
            }
            None => None,
        };

        if let Some(over) = &f.over {
            if !f.within_group.is_empty() {
                return unsupported("WITHIN GROUP combined with OVER");
            }
            // Inline `ORDER BY` inside `array_agg(... ORDER BY ...)` is
            // allowed with OVER: it orders the collected array without
            // changing the window frame. Other window aggregates keep the
            // refusal (their frame semantics would be ambiguous).
            if !agg_order.is_empty() && name != "array_agg" {
                return unsupported("inline ORDER BY with OVER");
            }
            // Window `EXCLUDE` clause: sqlparser cannot tokenise it
            // inside OVER (...), so the pre-parse rewrite wraps the
            // call as `__esuyo_win_exclude_<mode>(fn(args)) OVER (...)`;
            // unwrap here and thread the exclusion into the frame.
            if let Some(exclude) = window_exclude_wrapper(&name) {
                let inner_expr = match arg_asts.first() {
                    Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => e,
                    _ => {
                        return type_error(
                            "window EXCLUDE wrapper expects one function call argument",
                        )
                    }
                };
                let sast::Expr::Function(inner) = inner_expr else {
                    return type_error("window EXCLUDE wrapper expects one function call argument");
                };
                if inner.over.is_some() || !inner.within_group.is_empty() {
                    return unsupported("nested OVER / WITHIN GROUP in EXCLUDE wrapper");
                }
                let inner_name = object_name_last(&inner.name)?;
                let (inner_args, inner_distinct, inner_order) = match &inner.args {
                    sast::FunctionArguments::None => (Vec::new(), false, false),
                    sast::FunctionArguments::Subquery(_) => {
                        return unsupported("function arguments as subqueries")
                    }
                    sast::FunctionArguments::List(list) => (
                        list.args.clone(),
                        matches!(
                            list.duplicate_treatment,
                            Some(sast::DuplicateTreatment::Distinct)
                        ),
                        !list.clauses.is_empty(),
                    ),
                };
                if inner_order {
                    return unsupported("inline ORDER BY with OVER");
                }
                let inner_filter: Option<Expr> = match &inner.filter {
                    Some(ast) => {
                        let saved_allow_window = self.allow_window;
                        self.allow_window = false;
                        let planned = self.plan(ast, false);
                        self.allow_window = saved_allow_window;
                        let planned = planned?;
                        match planned.ty() {
                            SqlType::Bool | SqlType::Null => Some(planned),
                            other => {
                                return type_error(format!(
                                    "FILTER clause must be boolean, got {other}"
                                ))
                            }
                        }
                    }
                    None => None,
                };
                return self.plan_window(
                    &inner_name,
                    &inner_args,
                    inner_distinct,
                    over,
                    inner_filter,
                    exclude,
                    Vec::new(),
                );
            }
            return self.plan_window(
                &name,
                &arg_asts,
                distinct,
                over,
                filter_expr,
                WindowExclude::None,
                agg_order,
            );
        }

        if let Some(agg) = AggFunc::from_name(&name) {
            if !allow_agg {
                if self.in_agg_arg {
                    // PostgreSQL: `sum(sum(x))` is a grouping error.
                    return Err(Error::GroupingError(
                        "aggregate function calls cannot be nested".to_string(),
                    ));
                }
                return type_error(format!("aggregate function {name} is not allowed here"));
            }
            if !f.within_group.is_empty() {
                if !agg.is_ordered_set() {
                    return unsupported(format!("WITHIN GROUP with {name}"));
                }
                if distinct {
                    return unsupported(format!("DISTINCT with {name}"));
                }
                if !agg_order.is_empty() {
                    return unsupported(format!("inline ORDER BY with {name}"));
                }
                let saved_in_agg = self.in_agg_arg;
                self.in_agg_arg = true;
                let planned =
                    self.plan_financial_aggregate(agg, &arg_asts, &f.within_group, filter_expr);
                self.in_agg_arg = saved_in_agg;
                return planned;
            }
            if agg.is_financial() {
                if !agg_order.is_empty() {
                    return unsupported(format!("inline ORDER BY with {name}"));
                }
                let saved_in_agg = self.in_agg_arg;
                self.in_agg_arg = true;
                let planned = self.plan_financial_aggregate(agg, &arg_asts, &[], filter_expr);
                self.in_agg_arg = saved_in_agg;
                return planned;
            }
            if let AggFunc::Ext(ext) = agg {
                // `json_agg`/`jsonb_agg` are collecting aggregates and
                // honour inline ORDER BY (like array_agg/string_agg).
                let json_ordered = matches!(ext, ExtAggFunc::JsonAgg | ExtAggFunc::JsonbAgg);
                if !agg_order.is_empty() && !json_ordered {
                    return unsupported(format!("inline ORDER BY with {name}"));
                }
                // FILTER is folded into the first argument with the same
                // CASE rewrite the built-in aggregates use. Every extension
                // state skips a NULL first argument, so a filtered-out row
                // never contributes — including the two-argument functions
                // (max_by/min_by, twap, regr_*) whose second operand is
                // non-NULL: they check the first operand before using it.
                let saved_in_agg = self.in_agg_arg;
                self.in_agg_arg = true;
                let planned =
                    self.plan_ext_aggregate(ext, &arg_asts, distinct, &filter_expr, agg_order);
                self.in_agg_arg = saved_in_agg;
                return planned;
            }
            let saved_in_agg = self.in_agg_arg;
            self.in_agg_arg = true;
            let planned = self.plan_aggregate(agg, &arg_asts, distinct, filter_expr, agg_order);
            self.in_agg_arg = saved_in_agg;
            return planned;
        }
        if filter_expr.is_some() {
            return type_error(format!(
                "FILTER clause is only allowed on aggregate functions, not on {name}"
            ));
        }
        if !f.within_group.is_empty() {
            return unsupported("WITHIN GROUP with a non-aggregate function");
        }
        if distinct {
            return unsupported(format!("DISTINCT in scalar function {name}"));
        }
        // `pg_catalog.…` calls are always builtins (review F4).
        if !pg_catalog_qualified {
            if let Some(expr) = self.plan_udf_call(&name, &arg_asts, allow_agg)? {
                return Ok(expr);
            }
        }
        if name == "current_timestamp" {
            if !arg_asts.is_empty() {
                return type_error(format!(
                    "function current_timestamp() takes no arguments ({n} given)",
                    n = arg_asts.len()
                ));
            }
            return Ok(Expr::Function {
                name: "now".to_string(),
                args: Vec::new(),
                ty: SqlType::TimestampTz,
            });
        }
        // Review N14: clock_timestamp()/statement_timestamp() are
        // statement-time aliases of now() in this engine (there is
        // no per-row clock), instead of being unsupported.
        if (name == "clock_timestamp" || name == "statement_timestamp") && arg_asts.is_empty() {
            return Ok(Expr::Function {
                name: "now".to_string(),
                args: Vec::new(),
                ty: SqlType::TimestampTz,
            });
        }
        self.plan_scalar_function(&name, &arg_asts, allow_agg)
    }

    /// Inline a scalar user-defined function call (see
    /// `super::udf`): bind arguments (positional, named, or
    /// defaults) to the best-matching overload, coerce them to
    /// the declared parameter types, plan the body over the
    /// parameter columns, and substitute the argument
    /// expressions for the parameter references. Returns
    /// `Ok(None)` when no overload is registered under `name`
    /// (the caller falls through to built-ins); a registered
    /// name whose overloads cannot resolve is an error, never a
    /// silent fall-through to a built-in.
    fn plan_udf_call(
        &mut self,
        name: &str,
        arg_asts: &[sast::FunctionArg],
        allow_agg: bool,
    ) -> Result<Option<Expr>> {
        let overloads = self.engine.user_functions_named(name);
        if overloads.is_empty() {
            return Ok(None);
        }
        let candidates: Vec<super::super::udf::UserFunction> =
            overloads.into_iter().filter(|f| f.is_scalar()).collect();
        if candidates.is_empty() {
            return Err(Error::TypeError(format!(
                "function {name} returns a set/composite type and cannot be called as a scalar \
                 function (call it in FROM instead)"
            )));
        }
        if self.ctx.udf_depth >= super::super::udf::MAX_UDF_DEPTH {
            return Err(Error::TypeError(format!(
                "user-defined function expansion too deep at {name} \
                 (recursive function definition?)"
            )));
        }
        let mut raw: Vec<(Option<String>, AstExpr)> = Vec::with_capacity(arg_asts.len());
        for arg in arg_asts {
            match arg {
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                    raw.push((None, e.clone()));
                }
                sast::FunctionArg::Named {
                    name: pname,
                    arg: sast::FunctionArgExpr::Expr(e),
                    ..
                } => {
                    raw.push((Some(norm_ident(pname)), e.clone()));
                }
                _ => return unsupported(format!("arguments of function {name}")),
            }
        }
        check_binding_syntax(name, &raw)?;
        for (pname, _) in &raw {
            if let Some(n) = pname {
                let known = candidates.iter().any(|c| {
                    c.params
                        .iter()
                        .any(|p| p.name.as_deref() == Some(n.as_str()))
                });
                if !known {
                    return Err(Error::TypeError(format!(
                        "function {name} has no parameter named {n:?}"
                    )));
                }
            }
        }
        // Review N13: after the match score, prefer the candidate
        // filling fewer parameters from DEFAULTs (exact-arity beats
        // default-filled, as in PostgreSQL); only a further tie of
        // both keys is ambiguous.
        let mut best: Option<(
            super::super::udf::MatchScore,
            usize,
            super::super::udf::UserFunction,
            Vec<Expr>,
        )> = None;
        let mut best_tie = false;
        for cand in &candidates {
            let mut slots: Vec<Option<AstExpr>> = vec![None; cand.params.len()];
            let mut positional = 0usize;
            let mut viable = true;
            for (pname, ast) in &raw {
                let slot = match pname {
                    Some(n) => {
                        match cand
                            .params
                            .iter()
                            .position(|p| p.name.as_deref() == Some(n.as_str()))
                        {
                            Some(s) => s,
                            None => {
                                viable = false;
                                break;
                            }
                        }
                    }
                    None => {
                        let s = positional;
                        positional += 1;
                        s
                    }
                };
                if slot >= slots.len() || slots[slot].is_some() {
                    viable = false;
                    break;
                }
                slots[slot] = Some(ast.clone());
            }
            if !viable
                || slots
                    .iter()
                    .zip(cand.params.iter())
                    .any(|(s, p)| s.is_none() && p.default_sql.is_none())
            {
                continue;
            }
            let defaults_used = slots.iter().filter(|s| s.is_none()).count();
            let mut planned_args: Vec<Expr> = Vec::with_capacity(slots.len());
            // F7: implicit-cast-only resolution with widening
            // distance + preferred-type tie-break (see
            // `udf::match_score`). DEFAULT expressions were
            // already validated assignment-castable at CREATE, so
            // they keep the old castable viability at the widening
            // tier instead of poisoning resolution.
            let mut score = (0usize, 0usize, 0usize);
            for (slot, p) in slots.into_iter().zip(cand.params.iter()) {
                let from_default = slot.is_none();
                let expr = match slot {
                    Some(ast) => self.plan(&ast, allow_agg)?,
                    None => {
                        let def_ast = super::super::udf::parse_expr_text(
                            p.default_sql.as_deref().expect("checked"),
                        )?;
                        plan_expr_over_columns(self.engine, self.ctx, &[], &def_ast)?
                    }
                };
                let aty = expr.ty();
                let arg_score = if from_default {
                    if aty == p.ty {
                        Some((0usize, 0usize, 0usize))
                    } else if aty == SqlType::Null {
                        Some((1, 0, 0))
                    } else if super::super::udf::castable(aty, p.ty) {
                        Some((2, 0, 0))
                    } else {
                        None
                    }
                } else {
                    super::super::udf::match_score(
                        aty,
                        p.ty,
                        super::super::udf::is_text_literal(&expr),
                    )
                };
                match arg_score {
                    Some((a, b, c)) => {
                        score.0 += a;
                        score.1 += b;
                        score.2 += c;
                    }
                    None => {
                        viable = false;
                        break;
                    }
                }
                planned_args.push(expr);
            }
            if !viable {
                continue;
            }
            match &best {
                None => {
                    best = Some((score, defaults_used, cand.clone(), planned_args));
                    best_tie = false;
                }
                Some((bs, bd, _, _)) if (score, defaults_used) < (*bs, *bd) => {
                    best = Some((score, defaults_used, cand.clone(), planned_args));
                    best_tie = false;
                }
                Some((bs, bd, _, _)) if score == *bs && defaults_used == *bd => {
                    best_tie = true;
                }
                _ => {}
            }
        }
        let (_, _, cand, mut planned_args) = match best {
            Some(b) if !best_tie => b,
            Some(_) => {
                return Err(Error::TypeError(format!(
                    "function {name} is ambiguous (multiple overloads match the supplied \
                     argument types; cast an argument to disambiguate)"
                )));
            }
            None => {
                return Err(Error::UndefinedFunction(format!(
                    "function {name} does not exist for the supplied argument types"
                )));
            }
        };
        // N7: EXECUTE privilege on the resolved overload (default
        // PUBLIC EXECUTE until the function ACL is managed).
        {
            let ident = self.engine.session_identity_for(None);
            self.engine
                .check_function_execute(&ident, &cand.name, &cand.signature_types())?;
        }
        // Coerce arguments to the declared parameter types
        // (text literals are parsed at plan time, as elsewhere).
        for (expr, p) in planned_args.iter_mut().zip(cand.params.iter()) {
            if expr.ty() != p.ty {
                let coerced = coerce_text_literal(expr.clone(), p.ty)?;
                *expr = if coerced.ty() == p.ty {
                    coerced
                } else {
                    Expr::Cast {
                        expr: Box::new(coerced),
                        target: p.ty,
                    }
                };
            }
        }
        let ret_ty = match cand.ret {
            super::super::udf::UdfReturn::Scalar(t) => t,
            _ => unreachable!("scalar candidates only"),
        };
        let body_ast = super::super::udf::parse_scalar_body(&cand.body_sql)?;
        let body_ast = rewrite_scalar_placeholders(&cand, body_ast)?;
        let columns = udf_param_columns(&cand.params);
        let body_ctx = udf_body_ctx(self.ctx);
        let mut aggregates: Vec<AggregateDef> = Vec::new();
        let mut windows: Vec<WindowDef> = Vec::new();
        let aliases: HashMap<String, Expr> = HashMap::new();
        let planned_body = {
            let mut bp = ExprPlanner {
                depth: 0,
                columns: &columns,
                engine: self.engine,
                ctx: &body_ctx,
                aliases: &aliases,
                alias_mode: false,
                aggregates: &mut aggregates,
                windows: &mut windows,
                allow_window: false,
                in_agg_arg: false,
                named_windows: &[],
            };
            bp.plan(&body_ast, false)?
        };
        if !aggregates.is_empty() || !windows.is_empty() {
            return Err(Error::Unsupported(format!(
                "function {} body contains an aggregate or window function",
                cand.signature()
            )));
        }
        // F2: inlining clones each argument at every parameter
        // reference (the STRICT guard clones it once more), so a
        // volatile argument (random(), gen_random_uuid(),...)
        // bound to a multi-use parameter would be evaluated
        // multiple times where PostgreSQL evaluates it once.
        // Refuse with a clear error instead of answering wrongly.
        // This covers supplied arguments and DEFAULTs alike
        // (defaults also fail at CREATE, above).
        let refs = super::super::udf::count_param_refs(&planned_body, cand.params.len());
        for (i, arg) in planned_args.iter().enumerate() {
            let evals = refs[i] + usize::from(cand.strict);
            super::super::udf::check_volatile_argument(&cand.name, i, arg, evals)?;
        }
        let substituted = super::super::udf::substitute_param_columns(planned_body, &planned_args)?;
        // F9: the cap must bound the *expanded* tree, not the body
        // with leaf parameters — a doubling chain called with a
        // large argument otherwise expands without limit (each
        // parameter reference clones the whole argument subtree,
        // and the STRICT guard clones it once more).
        {
            let mut expanded = super::super::udf::count_planned_nodes(&substituted);
            if cand.strict {
                for arg in &planned_args {
                    expanded += super::super::udf::count_planned_nodes(arg) + 2;
                }
            }
            if expanded > super::super::udf::MAX_UDF_EXPANSION_NODES {
                return Err(Error::TypeError(
                    "expression exceeds the maximum size after user-defined function expansion"
                        .to_string(),
                ));
            }
        }
        let result = if substituted.ty() == ret_ty {
            substituted
        } else {
            Expr::Cast {
                expr: Box::new(substituted),
                target: ret_ty,
            }
        };
        if cand.strict && !planned_args.is_empty() {
            // STRICT (review F11): a CASE-free null-propagation
            // node. The argument expressions are *moved* (not
            // cloned) into the guard; the evaluator checks them
            // per row and only evaluates the body where every
            // argument is non-NULL, keeping plain column/constant
            // arguments on the vectorised path at inline parity.
            return Ok(Some(Expr::StrictNull {
                args: planned_args,
                body: Box::new(result),
                ty: ret_ty,
            }));
        }
        Ok(Some(result))
    }

    fn plan_scalar_function(
        &mut self,
        name: &str,
        arg_asts: &[sast::FunctionArg],
        allow_agg: bool,
    ) -> Result<Expr> {
        // PostgreSQL named notation is supported for make_interval
        // (every parameter defaults to 0): reorder named arguments
        // into the positional slots, filling gaps with zero.
        if name.eq_ignore_ascii_case("make_interval") {
            const PARAMS: [&str; 7] = ["years", "months", "weeks", "days", "hours", "mins", "secs"];
            let mut slots: [Option<Expr>; 7] = Default::default();
            let mut next = 0usize;
            for arg in arg_asts {
                match arg {
                    sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                        if next >= PARAMS.len() {
                            return type_error(format!(
                                "function {name} expects at most 7 arguments"
                            ));
                        }
                        slots[next] = Some(self.plan(e, allow_agg)?);
                        next += 1;
                    }
                    sast::FunctionArg::Named {
                        name: pname,
                        arg: e,
                        ..
                    } => {
                        let sast::FunctionArgExpr::Expr(e) = e else {
                            return unsupported(format!("arguments of function {name}"));
                        };
                        let idx = PARAMS
                            .iter()
                            .position(|p| p.eq_ignore_ascii_case(&pname.value))
                            // Report a client-safe message: the raw
                            // sqlparser `Ident` debug leaked a `Span`
                            //. PostgreSQL reports an
                            // unknown named argument as undefined
                            // function (42883).
                            .ok_or_else(|| {
                                Error::UndefinedFunction(format!(
                                    "function {name} has no parameter named {:?}",
                                    pname.value
                                ))
                            })?;
                        if slots[idx].is_some() {
                            return type_error(format!(
                                "function {name} argument {pname} given more than once"
                            ));
                        }
                        slots[idx] = Some(self.plan(e, allow_agg)?);
                        next = next.max(idx + 1);
                    }
                    _ => return unsupported(format!("arguments of function {name}")),
                }
            }
            let args: Vec<Expr> = slots
                .into_iter()
                .map(|s| s.unwrap_or(Expr::Literal(Value::Long(0))))
                .collect();
            let arg_tys: Vec<SqlType> = args.iter().map(|a| a.ty()).collect();
            for (i, ty) in arg_tys.iter().enumerate() {
                let ok = if i == 6 {
                    ty.is_numeric() || *ty == SqlType::Null
                } else {
                    ty.is_integer() || *ty == SqlType::Null
                };
                if !ok {
                    return type_error(format!(
                        "make_interval argument {} must be {}, got {ty}",
                        PARAMS[i],
                        if i == 6 { "numeric" } else { "integer" }
                    ));
                }
            }
            return Ok(Expr::Function {
                name: name.to_string(),
                args,
                ty: SqlType::Interval,
            });
        }
        let mut args: Vec<Expr> = Vec::with_capacity(arg_asts.len());
        for arg in arg_asts {
            match arg {
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                    args.push(self.plan(e, allow_agg)?);
                }
                _ => return unsupported(format!("arguments of function {name}")),
            }
        }
        let arg_tys: Vec<SqlType> = args.iter().map(|a| a.ty()).collect();
        let arity = |expected: (usize, usize)| -> Result<()> {
            if args.len() >= expected.0 && args.len() <= expected.1 {
                Ok(())
            } else {
                type_error(format!(
                    "function {name} expects {} argument(s), got {}",
                    if expected.0 == expected.1 {
                        expected.0.to_string()
                    } else {
                        format!("{}..={}", expected.0, expected.1)
                    },
                    args.len()
                ))
            }
        };
        let ty = match name {
            "to_json" => {
                arity((1, 1))?;
                SqlType::Json
            }
            "to_jsonb" => {
                arity((1, 1))?;
                SqlType::Jsonb
            }
            "json_build_object" => {
                arity((0, usize::MAX))?;
                SqlType::Json
            }
            "jsonb_build_object" => {
                arity((0, usize::MAX))?;
                SqlType::Jsonb
            }
            "json_extract_path" | "jsonb_extract_path" => {
                arity((2, usize::MAX))?;
                if name.starts_with("jsonb") {
                    SqlType::Jsonb
                } else {
                    SqlType::Json
                }
            }
            "json_extract_path_text" | "jsonb_extract_path_text" => {
                arity((2, usize::MAX))?;
                SqlType::Text
            }
            "__json_get" => {
                arity((2, 2))?;
                SqlType::Json
            }
            "__json_get_text" => {
                arity((2, 2))?;
                SqlType::Text
            }
            "__json_exists" | "__json_exists_any" | "__json_exists_all" | "__json_contains" => {
                arity((2, 2))?;
                // PostgreSQL: `jsonb ? text` only — a non-text right
                // operand is "operator does not exist" (42883), not a
                // coercion of the operand to text. `?|`/`?&` take
                // text[]; a scalar non-text operand is refused here
                // too (a text scalar fails later, as in PostgreSQL).
                if name != "__json_contains" {
                    let rhs_ty = arg_tys[1];
                    let bad = if name == "__json_exists" {
                        !matches!(
                            rhs_ty,
                            SqlType::Text
                                | SqlType::Symbol
                                | SqlType::TypedText(_, _)
                                | SqlType::Null
                        )
                    } else {
                        matches!(
                            rhs_ty,
                            SqlType::Short
                                | SqlType::Int
                                | SqlType::Long
                                | SqlType::Float
                                | SqlType::Real
                                | SqlType::Bool
                                | SqlType::Numeric(_)
                        )
                    };
                    if bad {
                        return Err(Error::UndefinedFunction(format!(
                            "operator does not exist: jsonb {op} {rhs_ty}",
                            op = if name == "__json_exists" {
                                "?"
                            } else if name == "__json_exists_any" {
                                "?|"
                            } else {
                                "?&"
                            }
                        )));
                    }
                }
                SqlType::Bool
            }
            "__json_get_path" => {
                arity((2, 2))?;
                SqlType::Json
            }
            "__json_get_path_text" => {
                arity((2, 2))?;
                SqlType::Text
            }
            "grouping" | "grouping_id" => {
                if !allow_agg {
                    return type_error(format!(
                        "{name}() is only allowed in the SELECT list, HAVING and ORDER BY"
                    ));
                }
                arity((1, usize::MAX))?;
                SqlType::Long
            }
            "now" => {
                arity((0, 0))?;
                // PG types now as timestamptz (absolute
                // instant). Typing it plain Timestamp made the
                // funnel re-read the instant as a session-zone wall
                // time on ingest (DEFAULT now() into a timestamptz
                // column under a non-UTC zone stored instant+offset).
                SqlType::TimestampTz
            }
            // Client-introspection helpers.
            "chr" => {
                arity((1, 1))?;
                if !arg_tys[0].is_integer() && arg_tys[0] != SqlType::Null {
                    return type_error("chr requires an integer");
                }
                SqlType::Text
            }
            "ascii" => {
                arity((1, 1))?;
                if !is_textish(arg_tys[0]) && arg_tys[0] != SqlType::Null {
                    return type_error("ascii requires text");
                }
                SqlType::Int
            }
            "pg_typeof" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "pg_is_in_recovery" => {
                arity((0, 0))?;
                SqlType::Bool
            }
            // Internal decorrelation helper (see tvf scalar
            // cardinality planner); never user-called.
            "pg_cardinality_error" => {
                arity((0, 0))?;
                SqlType::Null
            }
            "txid_current" | "pg_current_xact_id" => {
                arity((0, 0))?;
                SqlType::Long
            }
            "pg_postmaster_start_time" => {
                arity((0, 0))?;
                SqlType::Timestamp
            }
            "gen_random_uuid" | "gen_random_guid" => {
                arity((0, 0))?;
                SqlType::Uuid
            }
            "abs" => {
                arity((1, 1))?;
                require_numeric(arg_tys[0], name)?;
                arg_tys[0]
            }
            "round" => {
                arity((1, 2))?;
                require_numeric(arg_tys[0], name)?;
                if arg_tys.len() == 2 && !arg_tys[1].is_integer() && arg_tys[1] != SqlType::Null {
                    return type_error("round digits must be a long");
                }
                // PG has no round(float8|real, integer) (42883): the
                // two-argument form exists only for numeric, and
                // integer arguments resolve to it, returning
                // unconstrained numeric (ties away from zero).
                if arg_tys.len() == 2 && matches!(arg_tys[0], SqlType::Float | SqlType::Real) {
                    return Err(Error::UndefinedFunction(format!(
                        "function round({}, integer) does not exist",
                        arg_tys[0]
                    )));
                }
                // PG `round(numeric)` returns unconstrained numeric:
                // keeping the argument typmod made near-max values
                // overflow the precision check spuriously.
                match arg_tys[0] {
                    SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    SqlType::Float | SqlType::Real => SqlType::Float,
                    _ if arg_tys.len() == 2 => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    // PG: one-argument round(int) returns float8.
                    _ => SqlType::Float,
                }
            }
            "floor" | "ceil" | "ceiling" => {
                arity((1, 1))?;
                require_numeric(arg_tys[0], name)?;
                match arg_tys[0] {
                    SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    // PG: floor/ceil(int|real) return float8.
                    _ => SqlType::Float,
                }
            }
            "sqrt" | "ln" | "exp" => {
                arity((1, 1))?;
                require_numeric(arg_tys[0], name)?;
                SqlType::Float
            }
            "power" => {
                arity((2, 2))?;
                require_numeric(arg_tys[0], name)?;
                require_numeric(arg_tys[1], name)?;
                SqlType::Float
            }
            "coalesce" | "ifnull" => {
                arity((1, usize::MAX))?;
                unify_types(&arg_tys)?
            }
            "nullif" => {
                arity((2, 2))?;
                if !comparable(arg_tys[0], arg_tys[1]) {
                    return type_error(format!(
                        "nullif arguments of type {} and {} are not comparable",
                        arg_tys[0], arg_tys[1]
                    ));
                }
                arg_tys[0]
            }
            "lower" | "upper" | "initcap" | "length" => {
                arity((1, 1))?;
                if !is_textish(arg_tys[0]) {
                    return type_error(format!(
                        "{name} requires a text argument, got {}",
                        arg_tys[0]
                    ));
                }
                if name == "length" {
                    // PG `length(text)` returns `integer`.
                    SqlType::Int
                } else {
                    SqlType::Text
                }
            }
            "concat" => {
                arity((0, usize::MAX))?;
                SqlType::Text
            }
            "concat_ws" | "format" => {
                arity((1, usize::MAX))?;
                SqlType::Text
            }
            "date_trunc" => {
                arity((2, 3))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("date_trunc unit must be text");
                }
                if arg_tys[1] == SqlType::Interval {
                    // PostgreSQL date_trunc on an interval zeroes the
                    // fields smaller than the unit.
                    if arg_tys.len() == 3 {
                        return type_error("date_trunc on an interval takes no zone argument");
                    }
                    SqlType::Interval
                } else if !is_timestampish(arg_tys[1]) {
                    return type_error(format!(
                        "date_trunc requires a timestamp argument, got {}",
                        arg_tys[1]
                    ));
                } else if arg_tys[1] == SqlType::Text && arg_tys.len() == 2 {
                    // PostgreSQL: date_trunc(unknown, unknown) is not
                    // unique (timestamp vs timestamptz overloads) —
                    // 42725 (ambiguous_function), #653.
                    return Err(Error::AmbiguousFunction(
                        "function date_trunc(unknown, unknown) is not unique".into(),
                    ));
                } else if arg_tys.len() == 3 && !is_textish(arg_tys[2]) {
                    return type_error("date_trunc zone must be text");
                } else if arg_tys[1] == SqlType::TimestampTz
                    || arg_tys[1] == SqlType::Text
                    || arg_tys[1] == SqlType::Date
                    || (arg_tys[1] == SqlType::Timestamp && arg_tys.len() == 3)
                {
                    // Timestamptz result in PostgreSQL for: a typed
                    // timestamptz; an untyped literal in the 3-arg
                    // form (only the timestamptz overload takes a
                    // zone); a DATE argument (date -> timestamptz is
                    // the preferred cast); and a plain timestamp
                    // with an explicit zone (read in that zone, then
                    // truncated as timestamptz).
                    SqlType::TimestampTz
                } else {
                    SqlType::Timestamp
                }
            }
            "timezone" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("timezone zone must be text");
                }
                match arg_tys[1] {
                    // DATE resolves as timestamptz (preferred cast),
                    // like an untyped literal (#638 class).
                    SqlType::TimestampTz | SqlType::Date => SqlType::Timestamp,
                    SqlType::Time => SqlType::Time,
                    SqlType::Timestamp => SqlType::TimestampTz,
                    // Untyped literal: PostgreSQL resolves it as
                    // timestamptz (preferred), yielding a plain
                    // timestamp result with the offset applied (#627).
                    SqlType::Text | SqlType::Null => SqlType::Timestamp,
                    other => {
                        return type_error(format!(
                            "timezone requires a timestamp argument, got {other}"
                        ))
                    }
                }
            }
            "justify_days" | "justify_hours" | "justify_minutes" | "justify_interval" => {
                arity((1, 1))?;
                if arg_tys[0] != SqlType::Interval && arg_tys[0] != SqlType::Null {
                    return type_error(format!(
                        "{name} requires an interval argument, got {}",
                        arg_tys[0]
                    ));
                }
                SqlType::Interval
            }
            "extract" => {
                arity((2, 2))?;
                if arg_tys[1] == SqlType::Interval || is_timestampish(arg_tys[1]) {
                    // PostgreSQL 14+: EXTRACT always returns `numeric`
                    // (date_part() keeps returning double precision).
                    SqlType::Numeric(NUMERIC_UNCONSTRAINED)
                } else {
                    return type_error(format!(
                        "extract requires a timestamp argument, got {}",
                        arg_tys[1]
                    ));
                }
            }
            "greatest" | "least" => {
                arity((1, usize::MAX))?;
                // PostgreSQL returns the winning argument converted
                // to the common type WITHOUT applying a numeric
                // typmod: the winner keeps its own scale
                // (least(1::smallint, 0.0000::numeric(18,4)) = 0.0000).
                match unify_types(&arg_tys)? {
                    SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    other => other,
                }
            }
            "sign" | "signum" => {
                arity((1, 1))?;
                require_numeric(arg_tys[0], name)?;
                match arg_tys[0] {
                    SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    // PG: sign(int|real|float) returns float8.
                    _ => SqlType::Float,
                }
            }
            "trunc" => {
                arity((1, 2))?;
                require_numeric(arg_tys[0], name)?;
                if arg_tys.len() == 2 && !arg_tys[1].is_integer() && arg_tys[1] != SqlType::Null {
                    return type_error("trunc digits must be a long");
                }
                // PG has no trunc(float8|real, integer) (42883): the
                // two-argument form exists only for numeric, and
                // integer arguments resolve to it.
                if arg_tys.len() == 2 && matches!(arg_tys[0], SqlType::Float | SqlType::Real) {
                    return Err(Error::UndefinedFunction(format!(
                        "function trunc({}, integer) does not exist",
                        arg_tys[0]
                    )));
                }
                match arg_tys[0] {
                    SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    SqlType::Float | SqlType::Real => SqlType::Float,
                    _ if arg_tys.len() == 2 => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    // PG: one-argument trunc(int) returns float8.
                    _ => SqlType::Float,
                }
            }
            "log10" => {
                arity((1, 1))?;
                require_numeric(arg_tys[0], name)?;
                SqlType::Float
            }
            "substring" | "substr" => {
                arity((1, 3))?;
                if !is_textish(arg_tys[0]) {
                    return type_error(format!(
                        "{name} requires a text argument, got {}",
                        arg_tys[0]
                    ));
                }
                for ty in &arg_tys[1..] {
                    if !ty.is_integer() && *ty != SqlType::Null {
                        return type_error(format!("{name} start/length must be a long"));
                    }
                }
                SqlType::Text
            }
            "replace" => {
                arity((3, 3))?;
                for ty in &arg_tys {
                    if !is_textish(*ty) {
                        return type_error(format!("replace requires text arguments, got {ty}"));
                    }
                }
                SqlType::Text
            }
            "trim" | "btrim" | "ltrim" | "rtrim" => {
                arity((1, 2))?;
                for ty in &arg_tys {
                    if !is_textish(*ty) {
                        return type_error(format!("{name} requires text arguments, got {ty}"));
                    }
                }
                SqlType::Text
            }
            "strpos" => {
                arity((2, 2))?;
                for ty in &arg_tys {
                    if !is_textish(*ty) {
                        return type_error(format!("strpos requires text arguments, got {ty}"));
                    }
                }
                // PG `strpos` returns `integer`.
                SqlType::Int
            }
            "to_hex" => {
                arity((1, 1))?;
                if !arg_tys[0].is_integer() && arg_tys[0] != SqlType::Null {
                    return type_error("to_hex requires an integer argument");
                }
                SqlType::Text
            }
            "md5" => {
                arity((1, 1))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("md5 requires a text argument");
                }
                SqlType::Text
            }
            "translate" => {
                arity((3, 3))?;
                for ty in &arg_tys {
                    if !is_textish(*ty) {
                        return type_error(format!("translate requires text arguments, got {ty}"));
                    }
                }
                SqlType::Text
            }
            "overlay" => {
                arity((3, 4))?;
                if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                    return type_error("overlay requires text arguments");
                }
                if !arg_tys[2].is_integer()
                    && arg_tys[2] != SqlType::Null
                    && !is_textish(arg_tys[2])
                {
                    return type_error("overlay FROM must be an integer");
                }
                if let Some(ty) = arg_tys.get(3) {
                    if !ty.is_integer() && *ty != SqlType::Null && !is_textish(*ty) {
                        return type_error("overlay FOR must be an integer");
                    }
                }
                SqlType::Text
            }
            "like_escape" | "ilike_escape" => {
                arity((3, 3))?;
                for ty in &arg_tys {
                    if !is_textish(*ty) {
                        return type_error(format!("{name} requires text arguments, got {ty}"));
                    }
                }
                SqlType::Bool
            }
            "similar_to" | "not_similar_to" => {
                arity((2, 3))?;
                for ty in &arg_tys {
                    if !is_textish(*ty) {
                        return type_error(format!("SIMILAR TO requires text arguments, got {ty}"));
                    }
                }
                SqlType::Bool
            }
            "encode" | "decode" => {
                return unsupported("encode()/decode() require BYTEA, which this engine does not support; use to_hex()/md5() for hex output")
            }
            "left" | "right" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) {
                    return type_error(format!(
                        "{name} requires a text argument, got {}",
                        arg_tys[0]
                    ));
                }
                if !arg_tys[1].is_integer() && arg_tys[1] != SqlType::Null {
                    return type_error(format!("{name} count must be a long"));
                }
                SqlType::Text
            }
            "date_part" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("date_part field must be text");
                }
                if !is_timestampish(arg_tys[1]) && arg_tys[1] != SqlType::Interval {
                    return type_error(format!(
                        "date_part requires a timestamp argument, got {}",
                        arg_tys[1]
                    ));
                }
                SqlType::Float
            }
            "to_timestamp" => {
                arity((1, 2))?;
                if arg_tys.len() == 2 {
                    if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                        return type_error("to_timestamp(text, format) requires text arguments");
                    }
                } else {
                    require_numeric(arg_tys[0], name)?;
                }
                SqlType::TimestampTz
            }
            "regex_match" | "regex_match_ci" | "regex_not_match" | "regex_not_match_ci" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                    return type_error(format!("{name} requires text arguments"));
                }
                SqlType::Bool
            }
            "acldefault" => {
                // pg_dump/pg_dumpall fetch acldefault(objtype, owner) to
                // decide whether to emit GRANT/REVOKE. We have no ACLs, so
                // a NULL default matches our NULL *acl columns.
                arity((2, 2))?;
                SqlType::Text
            }
            "format_type" => {
                arity((1, 2))?;
                SqlType::Text
            }
            "to_regtype" => {
                // The regtype OID is carried as a Long in catalog queries;
                // `::regtype::text` (used by psycopg's type query) casts to
                // Long then Text, both of which are already supported.
                arity((1, 1))?;
                SqlType::Long
            }
            "pg_encoding_to_char" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "pg_tablespace_location" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "getdatabaseencoding" => {
                arity((0, 0))?;
                SqlType::Text
            }
            "pg_char_to_encoding" => {
                arity((1, 1))?;
                SqlType::Long
            }
            "pg_size_pretty" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "pg_database_size"
            | "pg_total_relation_size"
            | "pg_relation_size"
            | "pg_table_size"
            | "pg_indexes_size"
            | "pg_tablespace_size"
            | "pg_database_size_pretty" => {
                // pg_relation_size also has a (relid, fork) form.
                arity((1, 2))?;
                SqlType::Long
            }
            "quote_ident" | "quote_literal" => {
                arity((1, 1))?;
                if !is_textish(arg_tys[0]) && arg_tys[0] != SqlType::Null {
                    // quote_ident of non-text still renders via text view.
                }
                SqlType::Text
            }
            "array_to_string" => {
                arity((2, 3))?;
                SqlType::Text
            }
            "array_upper" | "array_length" => {
                arity((2, 2))?;
                SqlType::Int
            }
            "generate_subscripts" => {
                // SRF used by SQLAlchemy reflection in a SELECT target list;
                // the scalar stub returns the first subscript (Long).
                arity((2, 3))?;
                SqlType::Long
            }
            "cardinality" => {
                arity((1, 1))?;
                SqlType::Int
            }
            "string_to_array" => {
                arity((2, 3))?;
                SqlType::Array(1009)
            }
            "array_position" => {
                arity((2, 3))?;
                SqlType::Int
            }
            "array_cat" => {
                // PostgreSQL `array_cat(anyarray, anyarray)` takes
                // exactly two arguments; the result element type is
                // the unified element type of both operands (H5).
                arity((2, 2))?;
                array_result_ty(&[
                    array_arg_elem_of(arg_tys[0]),
                    array_arg_elem_of(arg_tys[1]),
                ])?
            }
            "array_append" => {
                arity((2, 2))?;
                array_result_ty(&[array_arg_elem_of(arg_tys[0]), arg_tys[1]])?
            }
            "array_prepend" => {
                arity((2, 2))?;
                array_result_ty(&[arg_tys[0], array_arg_elem_of(arg_tys[1])])?
            }
            "array_remove" => {
                arity((2, 2))?;
                array_result_ty(&[array_arg_elem_of(arg_tys[0])])?
            }
            // Internal window-EXCLUDE wrappers (planned directly by
            // `plan_function` when they carry OVER; a bare call is
            // meaningless).
            "__esuyo_win_exclude_current_row" | "__esuyo_win_exclude_group"
            | "__esuyo_win_exclude_ties" => {
                return type_error(
                    "window EXCLUDE wrapper is only valid on a call with OVER",
                );
            }
            // Internal `||` array operators (planned directly by
            // `plan_binary`; arms here keep direct calls typed).
            "__array_cat_op" => {
                arity((2, 2))?;
                array_result_ty(&[
                    array_arg_elem_of(arg_tys[0]),
                    array_arg_elem_of(arg_tys[1]),
                ])?
            }
            "__array_append_op" => {
                arity((2, 2))?;
                array_result_ty(&[array_arg_elem_of(arg_tys[0]), arg_tys[1]])?
            }
            "__array_prepend_op" => {
                arity((2, 2))?;
                array_result_ty(&[arg_tys[0], array_arg_elem_of(arg_tys[1])])?
            }
            "current_setting" => {
                arity((1, 2))?;
                SqlType::Text
            }
            "set_config" => {
                arity((3, 3))?;
                SqlType::Text
            }
            "tableoid" => {
                // Internal scalar backing the `alias.tableoid`
                // substitution in pg_compat (identity over the
                // substituted oid literal). Typed Int: OID-valued
                // columns are read as i32 by clients (r9).
                arity((1, 1))?;
                SqlType::Int
            }
            "pg_get_userbyid" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "has_table_privilege"
            | "has_any_column_privilege"
            | "has_column_privilege"
            | "has_database_privilege"
            | "has_schema_privilege"
            | "has_type_privilege"
            | "has_sequence_privilege" => {
                arity((1, 4))?;
                SqlType::Bool
            }
            "pg_table_is_visible"
            | "pg_type_is_visible"
            | "pg_function_is_visible"
            | "pg_operator_is_visible"
            | "pg_opclass_is_visible"
            | "pg_collation_is_visible"
            | "pg_conversion_is_visible"
            | "pg_ts_config_is_visible"
            | "pg_ts_dict_is_visible"
            | "pg_ts_parser_is_visible"
            | "pg_ts_template_is_visible"
            | "pg_opfamily_is_visible"
            | "pg_statistics_obj_is_visible" => {
                arity((1, 1))?;
                SqlType::Bool
            }
            _ if name.ends_with("_is_visible") => {
                arity((1, 1))?;
                SqlType::Bool
            }
            "obj_description"
            | "shobj_description"
            | "col_description"
            | "pg_get_constraintdef" => {
                arity((1, 2))?;
                SqlType::Text
            }
            "pg_get_expr" => {
                // pg_get_expr(node, relid[, pretty]) — psql's column
                // stage passes all three arguments.
                arity((2, 3))?;
                SqlType::Text
            }
            "pg_get_statisticsobjdef_columns" | "pg_get_partkeydef" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "pg_get_partition_constraintdef" => {
                arity((1, 2))?;
                SqlType::Text
            }
            "pg_get_serial_sequence" => {
                arity((2, 2))?;
                SqlType::Text
            }
            "pg_describe_object" => {
                arity((3, 3))?;
                SqlType::Text
            }
            "pg_partition_ancestors" => {
                arity((1, 1))?;
                SqlType::Long
            }
            "pg_partition_tree" | "pg_options_to_table" | "ts_token_type" => {
                // Set-returning in FROM position in real queries; as a
                // scalar these stubs return NULL (no rows exist here).
                arity((1, 1))?;
                SqlType::Text
            }
            "pg_relation_is_publishable" | "pg_has_role" => {
                arity((1, 3))?;
                SqlType::Bool
            }
            "unnest" => {
                arity((1, 1))?;
                arg_tys.first().copied().unwrap_or(SqlType::Text)
            }
            "pg_get_indexdef" => {
                arity((1, 3))?;
                SqlType::Text
            }
            "__array_elem" => {
                arity((2, 2))?;
                SqlType::Long
            }
            "__expandarray_record" => {
                arity((2, 2))?;
                SqlType::Text
            }
            "pg_get_function_result"
            | "pg_get_function_arguments"
            | "pg_get_function_identity_arguments"
            | "pg_get_functiondef"
            | "pg_get_keywords"
            | "pg_get_statisticsobjdef"
            | "pg_get_publicationdef" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "pg_get_triggerdef" | "pg_get_ruledef" | "pg_get_viewdef" => {
                arity((1, 2))?;
                SqlType::Text
            }
            "version" | "current_database" | "current_schema" => {
                arity((0, 0))?;
                SqlType::Text
            }
            "pg_backend_pid" => {
                arity((0, 0))?;
                SqlType::Long
            }
            "pg_notify" => {
                arity((2, 2))?;
                SqlType::Text
            }
            "pg_notification_queue_usage" => {
                arity((0, 0))?;
                SqlType::Float
            }
            "pg_listening_channels" => {
                arity((0, 0))?;
                SqlType::Text
            }
            "pg_cancel_backend" | "pg_terminate_backend" => {
                arity((1, 1))?;
                SqlType::Bool
            }
            "current_user" | "current_role" | "session_user" | "user" => {
                arity((0, 1))?;
                SqlType::Text
            }
            // --- scalar_extra: maths -------------------------------------
            "log" => {
                arity((1, 2))?;
                for ty in &arg_tys {
                    require_numeric(*ty, name)?;
                }
                SqlType::Float
            }
            "cbrt" | "sin" | "cos" | "tan" | "asin" | "acos" | "atan" => {
                arity((1, 1))?;
                require_numeric(arg_tys[0], name)?;
                SqlType::Float
            }
            "atan2" => {
                arity((2, 2))?;
                require_numeric(arg_tys[0], name)?;
                require_numeric(arg_tys[1], name)?;
                SqlType::Float
            }
            "pi" | "random" => {
                arity((0, 0))?;
                SqlType::Float
            }
            "width_bucket" => {
                arity((4, 4))?;
                for ty in &arg_tys[..3] {
                    require_numeric(*ty, name)?;
                }
                if !arg_tys[3].is_integer() && arg_tys[3] != SqlType::Null {
                    return type_error("width_bucket bucket count must be an integer");
                }
                SqlType::Long
            }
            "mod" | "div" => {
                arity((2, 2))?;
                require_numeric(arg_tys[0], name)?;
                require_numeric(arg_tys[1], name)?;
                // PostgreSQL div/mod exist only for integer and
                // numeric arguments (42883 for float8/real operands).
                if matches!(arg_tys[0], SqlType::Float | SqlType::Real)
                    || matches!(arg_tys[1], SqlType::Float | SqlType::Real)
                {
                    return Err(Error::UndefinedFunction(format!(
                        "function {name}({}, {}) does not exist",
                        arg_tys[0], arg_tys[1]
                    )));
                }
                if arg_tys[0].is_integer() && arg_tys[1].is_integer() {
                    SqlType::Long
                } else if matches!(arg_tys[0], SqlType::Numeric(_))
                    || matches!(arg_tys[1], SqlType::Numeric(_))
                {
                    SqlType::Numeric(NUMERIC_UNCONSTRAINED)
                } else {
                    SqlType::Float
                }
            }
            // --- scalar_extra: null / conditional ------------------------
            "iif" => {
                arity((3, 3))?;
                if arg_tys[0] != SqlType::Bool && arg_tys[0] != SqlType::Null {
                    return type_error("iif condition must be boolean");
                }
                if !comparable(arg_tys[1], arg_tys[2]) {
                    return type_error("iif result branches are not comparable");
                }
                unify_types(&[arg_tys[1], arg_tys[2]])?
            }
            // --- scalar_extra: strings -----------------------------------
            "split_part" => {
                arity((3, 3))?;
                if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                    return type_error("split_part text and delimiter must be text");
                }
                if !arg_tys[2].is_integer() && arg_tys[2] != SqlType::Null {
                    return type_error("split_part field must be an integer");
                }
                SqlType::Text
            }
            "lpad" | "rpad" => {
                arity((2, 3))?;
                if !is_textish(arg_tys[0]) {
                    return type_error(format!("{name} text must be text"));
                }
                if !arg_tys[1].is_integer() && arg_tys[1] != SqlType::Null {
                    return type_error(format!("{name} length must be an integer"));
                }
                if arg_tys.len() == 3 && !is_textish(arg_tys[2]) {
                    return type_error(format!("{name} fill must be text"));
                }
                SqlType::Text
            }
            "reverse" => {
                arity((1, 1))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("reverse requires a text argument");
                }
                SqlType::Text
            }
            "repeat" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("repeat text must be text");
                }
                if !arg_tys[1].is_integer() && arg_tys[1] != SqlType::Null {
                    return type_error("repeat count must be an integer");
                }
                SqlType::Text
            }
            "starts_with" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                    return type_error("starts_with requires text arguments");
                }
                SqlType::Bool
            }
            "regexp_replace" => {
                arity((3, 4))?;
                for ty in &arg_tys[..3] {
                    if !is_textish(*ty) {
                        return type_error("regexp_replace requires text arguments");
                    }
                }
                if arg_tys.len() == 4 && !is_textish(arg_tys[3]) {
                    return type_error("regexp_replace flags must be text");
                }
                SqlType::Text
            }
            "regexp_match" => {
                arity((2, 3))?;
                if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                    return type_error("regexp_match requires text arguments");
                }
                if arg_tys.len() == 3 && !is_textish(arg_tys[2]) {
                    return type_error("regexp_match flags must be text");
                }
                // PostgreSQL returns text[]; this engine has no array
                // type, so the array literal text is returned instead.
                SqlType::Text
            }
            // --- scalar_extra: time --------------------------------------
            "current_date" => {
                arity((0, 0))?;
                SqlType::Date
            }
            "date" => {
                arity((1, 1))?;
                if !is_timestampish(arg_tys[0]) {
                    return type_error(format!("date requires a timestamp, got {}", arg_tys[0]));
                }
                SqlType::Date
            }
            "time_bucket" | "timestamp_floor" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("time_bucket interval must be text");
                }
                if !is_timestampish(arg_tys[1]) {
                    return type_error("time_bucket requires a timestamp argument");
                }
                if arg_tys[1] == SqlType::TimestampTz {
                    SqlType::TimestampTz
                } else {
                    SqlType::Timestamp
                }
            }
            "date_bin" => {
                arity((3, 3))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("date_bin stride must be text");
                }
                if !is_timestampish(arg_tys[1]) || !is_timestampish(arg_tys[2]) {
                    return type_error("date_bin source and origin must be timestamps");
                }
                // PostgreSQL overload resolution, shared rule
                // (`resolve_temporal_ty`, #650): timestamptz partner
                // wins; else a typed plain timestamp; else timestamptz.
                resolve_temporal_ty(&arg_tys[1..])
            }
            "xbar" | "bar" => {
                arity((2, 2))?;
                if is_timestampish(arg_tys[1]) {
                    if !is_textish(arg_tys[0]) {
                        return type_error(format!("{name} time interval must be text"));
                    }
                    SqlType::Timestamp
                } else {
                    require_numeric(arg_tys[0], name)?;
                    require_numeric(arg_tys[1], name)?;
                    if arg_tys[0].is_integer() && arg_tys[1].is_integer() {
                        SqlType::Long
                    } else {
                        SqlType::Float
                    }
                }
            }
            "to_char" => {
                arity((2, 2))?;
                if arg_tys[0] == SqlType::Text {
                    // PostgreSQL: to_char(unknown, unknown) is not
                    // unique across its many overloads (#630) —
                    // 42725 (ambiguous_function), #653.
                    return Err(Error::AmbiguousFunction(
                        "function to_char(unknown, unknown) is not unique".into(),
                    ));
                }
                // PG has to_char overloads for timestamp, interval and
                // numeric/integer/real/double inputs.
                let ok_first = is_timestampish(arg_tys[0])
                    || arg_tys[0] == SqlType::Interval
                    || arg_tys[0] == SqlType::Date
                    || arg_tys[0] == SqlType::Time
                    || arg_tys[0].is_numeric()
                    || arg_tys[0] == SqlType::Null;
                if !ok_first || !is_textish(arg_tys[1]) {
                    return type_error("to_char requires (timestamp|numeric, text)");
                }
                SqlType::Text
            }
            "to_date" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                    return type_error("to_date requires (text, text)");
                }
                SqlType::Date
            }
            "make_date" => {
                arity((3, 3))?;
                for ty in &arg_tys {
                    if !ty.is_integer() && *ty != SqlType::Null {
                        return type_error("make_date requires integer arguments");
                    }
                }
                SqlType::Date
            }
            "make_time" => {
                arity((3, 3))?;
                for ty in &arg_tys[..2] {
                    if !ty.is_integer() && *ty != SqlType::Null {
                        return type_error("make_time requires integer hour and minute");
                    }
                }
                if !arg_tys[2].is_numeric() && arg_tys[2] != SqlType::Null {
                    return type_error("make_time requires a numeric second");
                }
                SqlType::Time
            }
            "make_timestamp" => {
                arity((6, 6))?;
                for ty in &arg_tys[..5] {
                    if !ty.is_integer() && *ty != SqlType::Null {
                        return type_error("make_timestamp requires integer year..minute");
                    }
                }
                require_numeric(arg_tys[5], name)?;
                SqlType::Timestamp
            }
            "make_timestamptz" => {
                arity((6, 7))?;
                for ty in &arg_tys[..5] {
                    if !ty.is_integer() && *ty != SqlType::Null {
                        return type_error("make_timestamptz requires integer year..minute");
                    }
                }
                require_numeric(arg_tys[5], name)?;
                if arg_tys.len() == 7 && !is_textish(arg_tys[6]) && arg_tys[6] != SqlType::Null {
                    return type_error("make_timestamptz zone must be text");
                }
                SqlType::TimestampTz
            }
            "make_interval" => {
                // Positional form (named notation is reordered
                // before this match); omitted trailing args are 0.
                arity((0, 7))?;
                for (i, ty) in arg_tys.iter().enumerate() {
                    let ok = if i == 6 {
                        ty.is_numeric() || *ty == SqlType::Null
                    } else {
                        ty.is_integer() || *ty == SqlType::Null
                    };
                    if !ok {
                        return type_error(format!("make_interval argument {}: {ty}", i + 1));
                    }
                }
                SqlType::Interval
            }
            "age" => {
                // PostgreSQL has `age(timestamp, timestamp)` and
                // `age(timestamp)`; `age(interval)` does not exist and
                // is reported as 42883, not an arity type error.
                if arg_tys.len() == 1 && arg_tys[0] == SqlType::Interval {
                    return Err(Error::UndefinedFunction(
                        "function age(interval) does not exist".into(),
                    ));
                }
                arity((2, 2))?;
                let ok_pair = (is_timestampish(arg_tys[0]) && is_timestampish(arg_tys[1]))
                    || (arg_tys[0] == SqlType::Interval
                        && arg_tys[1] == SqlType::Interval);
                if !ok_pair {
                    return type_error(format!(
                        "age requires two timestamp or two interval arguments, got {} and {}",
                        arg_tys[0], arg_tys[1]
                    ));
                }
                SqlType::Interval
            }
            "datediff" => {
                arity((3, 3))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("datediff unit must be text");
                }
                if !is_timestampish(arg_tys[1]) || !is_timestampish(arg_tys[2]) {
                    return type_error("datediff requires timestamp arguments");
                }
                SqlType::Long
            }
            "second" | "seconds" => {
                arity((1, 1))?;
                if !is_timestampish(arg_tys[0]) {
                    return type_error(format!("{name} requires a timestamp argument"));
                }
                SqlType::Float
            }
            "year" | "month" | "day" | "hour" | "minute" => {
                arity((1, 1))?;
                if !is_timestampish(arg_tys[0]) {
                    return type_error(format!("{name} requires a timestamp argument"));
                }
                SqlType::Long
            }
            other => return unsupported(format!("function {other}")),
        };
        // `extract`/`date_part` on TIMESTAMPTZ/TIME need the child's
        // planned type (session-zone / time-of-day semantics), which
        // the scalar function path cannot see: lower to Expr::Extract.
        if (name == "extract" || name == "date_part")
            && args.len() == 2
            && matches!(arg_tys[1], SqlType::TimestampTz | SqlType::Time)
        {
            if let Expr::Literal(Value::Text(field)) = &args[0] {
                let field = field.to_ascii_lowercase();
                super::super::value::validate_extract_unit(
                    &field,
                    arg_tys[1],
                    name == "date_part",
                )?;
                let inner = args.into_iter().nth(1).expect("two args");
                let ex = Expr::Extract {
                    field,
                    expr: Box::new(inner),
                };
                return Ok(if name == "date_part" {
                    Expr::Cast {
                        expr: Box::new(ex),
                        target: SqlType::Float,
                    }
                } else {
                    ex
                });
            }
        }
        // Temporal overload resolution (#650–#652), decided ONCE here:
        // wrap the temporal arguments to the resolved type (untyped
        // literals coerced, other types Cast with PostgreSQL's
        // session-zone implicit-cast rules) so evaluators never
        // re-derive the overload or convert per argument type.
        match name {
            "age" if args.len() == 2 && arg_tys[0] != SqlType::Interval => {
                let target = resolve_temporal_ty(&arg_tys);
                for slot in args.iter_mut() {
                    let e = std::mem::replace(slot, Expr::Literal(Value::Null));
                    *slot = wrap_temporal_arg(e, target)?;
                }
            }
            "date_bin" if args.len() == 3 => {
                let target = resolve_temporal_ty(&arg_tys[1..]);
                for slot in args[1..].iter_mut() {
                    let e = std::mem::replace(slot, Expr::Literal(Value::Null));
                    *slot = wrap_temporal_arg(e, target)?;
                }
            }
            "date_trunc" if arg_tys.len() >= 2 && arg_tys[1] != SqlType::Interval => {
                // 3-arg form exists only as (text, timestamptz, text)
                // in PostgreSQL: always cast the input to timestamptz
                // in the SESSION zone; the named zone is only for
                // truncating (#651). 2-arg DATE likewise resolves to
                // timestamptz; typed timestamp/timestamptz keep theirs.
                let target = if args.len() == 3 || arg_tys[1] == SqlType::Date {
                    SqlType::TimestampTz
                } else {
                    arg_tys[1]
                };
                let e = std::mem::replace(&mut args[1], Expr::Literal(Value::Null));
                args[1] = wrap_temporal_arg(e, target)?;
            }
            "timezone"
                if args.len() == 2 && matches!(arg_tys[1], SqlType::Date | SqlType::Text) =>
            {
                // DATE/untyped resolve as timestamptz (preferred cast);
                // a typed plain timestamp keeps the plain overload
                // (its wall reads in the named zone at eval).
                let e = std::mem::replace(&mut args[1], Expr::Literal(Value::Null));
                args[1] = wrap_temporal_arg(e, SqlType::TimestampTz)?;
            }
            _ => {}
        }
        Ok(Expr::Function {
            name: name.to_string(),
            args,
            ty,
        })
    }
}
