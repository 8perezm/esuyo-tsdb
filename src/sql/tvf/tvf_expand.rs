use super::*;

// ---------------------------------------------------------------------------
// Traversal
// ---------------------------------------------------------------------------

impl Rewriter {
    /// One LATERAL derived-table decorrelation step; `true` when a
    /// factor was rewritten (indices may have shifted).
    pub(super) fn lateral_step(
        &self,
        sel: &mut sast::Select,
        enclosing: &HashSet<String>,
    ) -> Result<bool> {
        fn lateral_derived(tf: &sast::TableFactor) -> Option<(&sast::Query, String)> {
            match tf {
                sast::TableFactor::Derived {
                    lateral: true,
                    subquery,
                    alias,
                    ..
                } => Some((
                    subquery.as_ref(),
                    alias
                        .as_ref()
                        .map(|a| a.name.value.clone())
                        .unwrap_or_default(),
                )),
                _ => None,
            }
        }
        fn derived_factor(q: sast::Query, alias: &Option<sast::TableAlias>) -> sast::TableFactor {
            sast::TableFactor::Derived {
                lateral: false,
                subquery: Box::new(q),
                alias: alias.clone(),
                sample: None,
            }
        }
        // JOIN-position laterals first (any TWJ), then the
        // second-from-item comma lateral.
        for ti in 0..sel.from.len() {
            let mut preceding = enclosing.clone();
            for prev in &sel.from[..ti] {
                corr_aliases_of_twj(prev, &mut preceding);
            }
            let mut within = {
                let mut w = preceding.clone();
                w.extend(factor_aliases(&sel.from[ti].relation));
                w
            };
            // Relation-position lateral of the second comma item:
            // moved into the first item's join list.
            if ti == 1 {
                if let Some((q, alias_name)) = lateral_derived(&sel.from[ti].relation) {
                    let q = q.clone();
                    if let Some(plan) = plan_lateral_derived(&q, &alias_name, &preceding) {
                        let LateralPlan {
                            derived,
                            on,
                            left_join: needs_left,
                            count_fixes,
                        } = plan;
                        let orig_alias = match &sel.from[ti].relation {
                            sast::TableFactor::Derived { alias, .. } => alias.clone(),
                            _ => None,
                        };
                        // Replacing the factor must not drop its
                        // sample (shared guard).
                        super::super::table_decorations::refuse_dropped_table_decorations(
                            &sel.from[ti].relation,
                        )?;
                        let mut twj = sel.from.remove(ti);
                        let moved_joins = std::mem::take(&mut twj.joins);
                        // An ungrouped aggregate lateral yields one row
                        // even on an empty group, so a LEFT join (not an
                        // inner join) keeps the outer row (D1).
                        let join_op = if needs_left {
                            sast::JoinOperator::Left(sast::JoinConstraint::On(on))
                        } else {
                            sast::JoinOperator::Inner(sast::JoinConstraint::On(on))
                        };
                        sel.from[0].joins.push(sast::Join {
                            relation: derived_factor(derived, &orig_alias),
                            global: false,
                            join_operator: join_op,
                        });
                        sel.from[0].joins.extend(moved_joins);
                        for (col, empty) in &count_fixes {
                            let ref_e = compound(&alias_name, col);
                            let repl = case_expr(
                                vec![(is_null(ref_e.clone()), empty.clone())],
                                ref_e.clone(),
                            );
                            replace_in_select(sel, &ref_e, &repl);
                        }
                        return Ok(true);
                    }
                }
            }
            for ji in 0..sel.from[ti].joins.len() {
                let join = &sel.from[ti].joins[ji];
                if let Some((q, alias_name)) = lateral_derived(&join.relation) {
                    let q = q.clone();
                    // Operator shapes we can lower.
                    let orig_cond: Option<sast::Expr> = match &join.join_operator {
                        sast::JoinOperator::Inner(c)
                        | sast::JoinOperator::Join(c)
                        | sast::JoinOperator::Left(c)
                        | sast::JoinOperator::LeftOuter(c)
                        | sast::JoinOperator::CrossJoin(c) => match c {
                            sast::JoinConstraint::On(e) => Some(e.clone()),
                            sast::JoinConstraint::None => None,
                            _ => continue,
                        },
                        _ => continue,
                    };
                    let left_side = matches!(
                        join.join_operator,
                        sast::JoinOperator::Left(_) | sast::JoinOperator::LeftOuter(_)
                    );
                    if let Some(plan) = plan_lateral_derived(&q, &alias_name, &within) {
                        let LateralPlan {
                            derived,
                            on,
                            left_join: needs_left,
                            count_fixes,
                        } = plan;
                        let orig_alias = match &sel.from[ti].joins[ji].relation {
                            sast::TableFactor::Derived { alias, .. } => alias.clone(),
                            _ => None,
                        };
                        let combined_on = match &orig_cond {
                            Some(c) => and2(on.clone(), c.clone()),
                            None => on.clone(),
                        };
                        // An aggregate lateral becomes a LEFT join so
                        // an empty inner group still yields the
                        // aggregate's one row (D1). For an inner
                        // `JOIN LATERAL ... ON <cond>` the original ON
                        // must filter *after* that LEFT join (ON ≡
                        // WHERE for an inner join); leaving it in the
                        // LEFT ON would wrongly keep a null-extended
                        // row when <cond> is true on NULLs. A genuine
                        // `LEFT JOIN LATERAL` keeps its ON as-is.
                        let (final_on, where_filter) = if needs_left && !left_side {
                            (on, orig_cond)
                        } else {
                            (combined_on, None)
                        };
                        let join_op = if left_side || needs_left {
                            sast::JoinOperator::Left(sast::JoinConstraint::On(final_on))
                        } else {
                            sast::JoinOperator::Inner(sast::JoinConstraint::On(final_on))
                        };
                        // Replacing the factor must not drop its
                        // sample (shared guard).
                        super::super::table_decorations::refuse_dropped_table_decorations(
                            &sel.from[ti].joins[ji].relation,
                        )?;
                        let j = &mut sel.from[ti].joins[ji];
                        j.relation = derived_factor(derived, &orig_alias);
                        j.join_operator = join_op;
                        if let Some(f) = where_filter {
                            sel.selection = Some(match sel.selection.take() {
                                Some(w) => and2(w, f),
                                None => f,
                            });
                        }
                        for (col, empty) in &count_fixes {
                            let ref_e = compound(&alias_name, col);
                            let repl = case_expr(
                                vec![(is_null(ref_e.clone()), empty.clone())],
                                ref_e.clone(),
                            );
                            replace_in_select(sel, &ref_e, &repl);
                        }
                        return Ok(true);
                    }
                }
                within.extend(factor_aliases(&sel.from[ti].joins[ji].relation));
            }
            // First-item relation lateral correlated only to the
            // enclosing query: only the uncorrelated lowering (drop
            // the marker) is possible here.
            if ti == 0 {
                if let Some((q, alias_name)) = lateral_derived(&sel.from[0].relation) {
                    let q = q.clone();
                    if let Some(plan) = plan_lateral_derived(&q, &alias_name, enclosing) {
                        if plan.on == bool_lit(true) {
                            let orig_alias = match &sel.from[0].relation {
                                sast::TableFactor::Derived { alias, .. } => alias.clone(),
                                _ => None,
                            };
                            // Replacing the factor must not drop its
                            // sample (shared guard).
                            super::super::table_decorations::refuse_dropped_table_decorations(
                                &sel.from[0].relation,
                            )?;
                            sel.from[0].relation = derived_factor(plan.derived, &orig_alias);
                            return Ok(true);
                        }
                    }
                }
            }
        }
        Ok(false)
    }

    /// Rewrite `JOIN LATERAL unnest(<catalog-array-col>) WITH ORDINALITY
    /// AS u(attnum, ordinality) ON ...` into a join against `_key_columns`.
    /// Returns without touching the join for every other shape.
    pub(super) fn rewrite_key_unnest(&self, join: &mut sast::Join) -> Result<()> {
        let (arg, alias) = match &mut join.relation {
            sast::TableFactor::Function {
                lateral: true,
                name,
                args,
                with_ordinality: true,
                alias,
                ..
            } if obj_last(name) == "unnest" && args.len() == 1 => {
                let arg = match &args[0] {
                    sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => e.clone(),
                    _ => return Ok(()),
                };
                (arg, alias.take())
            }
            sast::TableFactor::UNNEST {
                alias,
                array_exprs,
                with_ordinality: true,
                ..
            } if array_exprs.len() == 1 => (array_exprs[0].clone(), alias.take()),
            _ => return Ok(()),
        };
        // The array argument must be a (possibly qualified) reference to a
        // catalog key column. `indkey` lives on pg_index (backed by the
        // index oid); `conkey` lives on pg_constraint (the constraint oid).
        let parts: Vec<String> = match &arg {
            sast::Expr::CompoundIdentifier(ids) => {
                ids.iter().map(|i| i.value.to_ascii_lowercase()).collect()
            }
            sast::Expr::Identifier(id) => vec![id.value.to_ascii_lowercase()],
            _ => return Ok(()),
        };
        let col = parts.last().map(String::as_str).unwrap_or("");
        let oid_col = match col {
            "indkey" => "indexrelid",
            "conkey" => "oid",
            _ => return Ok(()),
        };
        let outer = if parts.len() >= 2 {
            parts[parts.len() - 2].clone()
        } else {
            return Ok(());
        };
        let alias_name = alias
            .as_ref()
            .map(|a| a.name.value.clone())
            .unwrap_or_else(|| "u".to_string());

        // Replacing this factor with `_key_columns` must not drop a
        // decoration (e.g. UNNEST WITH OFFSET); the ordinality flag
        // itself is honoured by the rewrite above.
        super::super::table_decorations::refuse_dropped_table_decorations(&join.relation)?;
        join.relation = sast::TableFactor::Table {
            name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(ident(
                "_key_columns",
            ))]),
            alias,
            args: None,
            with_hints: Vec::new(),
            version: None,
            with_ordinality: false,
            partitions: Vec::new(),
            json_path: None,
            sample: None,
            index_directives: Vec::new(),
            inheritance: None,
        };
        let pred = binop(
            compound(&alias_name, "relid"),
            sast::BinaryOperator::Eq,
            compound(&outer, oid_col),
        );
        let constraint = match &mut join.join_operator {
            sast::JoinOperator::Join(c)
            | sast::JoinOperator::Inner(c)
            | sast::JoinOperator::Left(c)
            | sast::JoinOperator::LeftOuter(c)
            | sast::JoinOperator::Right(c)
            | sast::JoinOperator::RightOuter(c)
            | sast::JoinOperator::FullOuter(c)
            | sast::JoinOperator::CrossJoin(c) => Some(c),
            _ => None,
        };
        if let Some(c) = constraint {
            match c {
                sast::JoinConstraint::On(e) => {
                    let old = e.clone();
                    *e = and2(old, pred);
                }
                other => *other = sast::JoinConstraint::On(pred),
            }
        }
        Ok(())
    }

    fn tvf_to_derived(
        &self,
        fname: &str,
        arg_exprs: &[sast::Expr],
        with_ordinality: bool,
    ) -> Result<Option<(sast::Query, Vec<String>)>> {
        let Some((gen, mut col_names)) = gen_tvf_rows(fname, arg_exprs, self.memory_limit)? else {
            return Ok(None);
        };
        if with_ordinality {
            match append_ordinality(gen, &mut col_names) {
                Some(q) => Ok(Some((q, col_names))),
                None => Ok(None),
            }
        } else {
            match build_union_query(&gen, &col_names) {
                Some(q) => Ok(Some((q, col_names))),
                None => Ok(None),
            }
        }
    }

    pub(super) fn transform_factor(&self, tf: &mut sast::TableFactor) -> Result<()> {
        // Converting a factor to a derived table below would drop its
        // decorations silently; refuse first with the shared guard
        // (issues #298/#300). Only factors this function actually
        // rewrites are checked here — others keep their decorations
        // for the planner, which refuses them in plan_table_factor.
        // `TableFunction` carries no decorations beyond the alias and
        // expression the rewrite honours, so it needs no check.
        let will_rewrite = match tf {
            sast::TableFactor::Table {
                name,
                args: Some(_),
                ..
            } => matches!(obj_last(name).as_str(), "generate_series" | "unnest"),
            sast::TableFactor::Function { name, .. } => {
                matches!(obj_last(name).as_str(), "generate_series" | "unnest")
            }
            sast::TableFactor::UNNEST {
                with_offset: false, ..
            } => true,
            _ => false,
        };
        if will_rewrite {
            super::super::table_decorations::refuse_dropped_table_decorations(tf)?;
        }
        match tf {
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.transform_twj(table_with_joins),
            sast::TableFactor::Table {
                name,
                alias,
                args: Some(targs),
                with_ordinality,
                ..
            } => {
                let fname = obj_last(name);
                if fname != "generate_series" && fname != "unnest" {
                    return Ok(());
                }
                let Some(arg_exprs) = table_fn_args(&targs.args) else {
                    return Ok(());
                };
                let Some((query, _cols)) =
                    self.tvf_to_derived(&fname, &arg_exprs, *with_ordinality)?
                else {
                    return Ok(());
                };
                let final_alias = match alias.take() {
                    // PostgreSQL: a bare alias on a single-output
                    // TVF renames the output column (`FROM
                    // generate_series(1,2) g`); with an explicit
                    // column list the user's names win (M6).
                    Some(mut a) => {
                        if a.columns.is_empty() && _cols.len() == 1 {
                            a.columns =
                                vec![sast::TableAliasColumnDef::from_name(a.name.value.clone())];
                        }
                        Some(a)
                    }
                    None => Some(sast::TableAlias {
                        explicit: false,
                        name: ident(&fname),
                        columns: Vec::new(),
                        at: None,
                    }),
                };
                *tf = sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(query),
                    alias: final_alias,
                    sample: None,
                };
                Ok(())
            }
            sast::TableFactor::TableFunction { expr, alias } => {
                let Some((fname, arg_exprs)) = call_args(expr) else {
                    return Ok(());
                };
                if fname != "generate_series" && fname != "unnest" {
                    return Ok(());
                }
                let Some((query, _cols)) = self.tvf_to_derived(&fname, &arg_exprs, false)? else {
                    return Ok(());
                };
                let final_alias = match alias.take() {
                    // PostgreSQL: a bare alias on a single-output
                    // TVF renames the output column (`FROM
                    // generate_series(1,2) g`); with an explicit
                    // column list the user's names win (M6).
                    Some(mut a) => {
                        if a.columns.is_empty() && _cols.len() == 1 {
                            a.columns =
                                vec![sast::TableAliasColumnDef::from_name(a.name.value.clone())];
                        }
                        Some(a)
                    }
                    None => Some(sast::TableAlias {
                        explicit: false,
                        name: ident(&fname),
                        columns: Vec::new(),
                        at: None,
                    }),
                };
                *tf = sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(query),
                    alias: final_alias,
                    sample: None,
                };
                Ok(())
            }
            sast::TableFactor::Function {
                name,
                args,
                with_ordinality,
                alias,
                ..
            } => {
                let fname = obj_last(name);
                if fname != "generate_series" && fname != "unnest" {
                    return Ok(());
                }
                let Some(arg_exprs) = table_fn_args(args) else {
                    return Ok(());
                };
                let Some((query, _cols)) =
                    self.tvf_to_derived(&fname, &arg_exprs, *with_ordinality)?
                else {
                    return Ok(());
                };
                let final_alias = match alias.take() {
                    // PostgreSQL: a bare alias on a single-output
                    // TVF renames the output column (`FROM
                    // generate_series(1,2) g`); with an explicit
                    // column list the user's names win (M6).
                    Some(mut a) => {
                        if a.columns.is_empty() && _cols.len() == 1 {
                            a.columns =
                                vec![sast::TableAliasColumnDef::from_name(a.name.value.clone())];
                        }
                        Some(a)
                    }
                    None => Some(sast::TableAlias {
                        explicit: false,
                        name: ident(&fname),
                        columns: Vec::new(),
                        at: None,
                    }),
                };
                *tf = sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(query),
                    alias: final_alias,
                    sample: None,
                };
                Ok(())
            }
            sast::TableFactor::UNNEST {
                array_exprs,
                alias,
                with_ordinality,
                with_offset: false,
                ..
            } => {
                let arg_exprs = array_exprs.clone();
                let Some((query, _cols)) =
                    self.tvf_to_derived("unnest", &arg_exprs, *with_ordinality)?
                else {
                    return Ok(());
                };
                let mut taken_alias = alias.take();
                if _cols.len() == 1 {
                    if let Some(a) = &mut taken_alias {
                        if a.columns.is_empty() {
                            a.columns =
                                vec![sast::TableAliasColumnDef::from_name(a.name.value.clone())];
                        }
                    }
                }
                *tf = sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(query),
                    alias: taken_alias,
                    sample: None,
                };
                Ok(())
            }
            _ => Ok(()),
        }
    }

    // --- SELECT-list SRF ------------------------------------------------------

    /// Expand `information_schema._pg_expandarray(<catalog key vector>)`
    /// set-returning functions in the SELECT list into joins against the
    /// synthetic `_key_columns` view. Each call yields `(x, n)` rows: `x`
    /// is a key column's `attnum`, `n` its 1-based ordinality. pgjdbc's
    /// getPrimaryKeys/getIndexInfo use `(...).n` for KEY_SEQ and
    /// ORDINAL_POSITION; SQLAlchemy's multi-column reflection uses the
    /// same vectors. The expansion is correlated to the catalog owner's
    /// oid and, for `pg_attribute` joins, to `attnum` so one row is
    /// produced per key column rather than a cross product.
    pub(super) fn transform_expandarray_srf(&self, sel: &mut sast::Select) -> Result<()> {
        if grouped(sel) || sel.having.is_some() || !sel.lateral_views.is_empty() {
            return Ok(());
        }
        // One entry per distinct key vector argument: the same vector is
        // referenced bare and through `.n` in pgjdbc's queries, and must
        // expand once.
        let mut args: Vec<(sast::Expr, String, String)> = Vec::new();
        for item in &sel.projection {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            // `walk_expr_read` does not descend into CompoundFieldAccess
            // roots, so inspect those nodes explicitly (the common
            // `(…_pg_expandarray(…)).n` shape).
            let _ = walk_expr_read(e, &mut |x: &sast::Expr| {
                let probe = match x {
                    sast::Expr::CompoundFieldAccess { root, .. } => unwrap_nested(root),
                    other => other,
                };
                if let sast::Expr::Function(f) = probe {
                    if obj_last(&f.name) == "_pg_expandarray" && f.over.is_none() {
                        if let Some((_, a)) = call_args(probe) {
                            if a.len() == 1 {
                                if let Some((oid_col, outer)) = expandarray_key_arg(&a[0]) {
                                    if !args.iter().any(|(old, _, _)| *old == a[0]) {
                                        args.push((a[0].clone(), oid_col, outer));
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(())
            });
        }
        if args.is_empty() {
            return Ok(());
        }
        // Find the pg_attribute alias, if any, to correlate key positions
        // and avoid an attnum x key cross product.
        let attr_alias = sel.from.iter().find_map(|twj| {
            let mut factors =
                std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation));
            factors.find_map(|tf| match tf {
                sast::TableFactor::Table {
                    name,
                    alias: Some(a),
                    ..
                } if obj_last(name) == "pg_attribute" => Some(a.name.value.clone()),
                _ => None,
            })
        });
        let existing = sel_aliases(sel);
        let mut aliases: Vec<String> = Vec::with_capacity(args.len());
        for (idx, (_arg, oid_col, outer)) in args.iter().enumerate() {
            let mut alias = format!("__esuyo_exp{}", idx);
            let mut k = 0usize;
            while existing.contains(&alias) {
                k += 1;
                alias = format!("__esuyo_exp{}_{}", idx, k);
            }
            aliases.push(alias.clone());
            sel.from.push(sast::TableWithJoins {
                relation: sast::TableFactor::Table {
                    name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(ident(
                        "_key_columns",
                    ))]),
                    alias: Some(sast::TableAlias {
                        explicit: false,
                        name: ident(&alias),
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
                joins: Vec::new(),
            });
            let mut pred = binop(
                compound(&alias, "relid"),
                sast::BinaryOperator::Eq,
                compound(outer, oid_col),
            );
            if let Some(a) = &attr_alias {
                pred = and2(
                    pred,
                    binop(
                        compound(a, "attnum"),
                        sast::BinaryOperator::Eq,
                        compound(&alias, "attnum"),
                    ),
                );
            }
            sel.selection = Some(match sel.selection.take() {
                Some(old) => and2(old, pred),
                None => pred,
            });
        }
        // Pass 1: replace `(..._pg_expandarray(...)).x/.n` composites.
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            let _ = walk_expr_mut(e, &mut |x: &mut sast::Expr| {
                if let sast::Expr::CompoundFieldAccess { root, access_chain } = x {
                    if is_expandarray_call(root) && access_chain.len() == 1 {
                        if let sast::AccessExpr::Dot(field) = &access_chain[0] {
                            let fname = dot_field(field);
                            if fname.eq_ignore_ascii_case("n") || fname.eq_ignore_ascii_case("x") {
                                if let Some((_, a)) = call_args(unwrap_nested(root)) {
                                    if a.len() == 1 {
                                        if let Some(pos) =
                                            args.iter().position(|(old, _, _)| *old == a[0])
                                        {
                                            let col = if fname.eq_ignore_ascii_case("n") {
                                                "ordinality"
                                            } else {
                                                "attnum"
                                            };
                                            *x = compound(&aliases[pos], col);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(())
            });
        }
        // Pass 2: replace remaining bare calls (the `KEYS` column).
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            let _ = walk_expr_mut(e, &mut |x: &mut sast::Expr| {
                if is_expandarray_call(x) {
                    if let Some((_, a)) = call_args(x) {
                        if a.len() == 1 {
                            if let Some(pos) = args.iter().position(|(old, _, _)| *old == a[0]) {
                                // Bare `_pg_expandarray(key)` projection
                                // (pgjdbc's KEYS column): render the
                                // `(attnum, ordinality)` record text rather
                                // than a bare integer.
                                *x = mk_call(
                                    "__expandarray_record",
                                    vec![
                                        compound(&aliases[pos], "attnum"),
                                        compound(&aliases[pos], "ordinality"),
                                    ],
                                );
                            }
                        }
                    }
                }
                Ok(())
            });
        }
        Ok(())
    }

    /// SQLAlchemy's constraint/index reflection issues two *row-dependent*
    /// set-returning functions in the same projection subquery over a catalog
    /// key vector:
    ///
    ///   unnest(pg_index.indkey) AS attnum
    ///   generate_subscripts(pg_index.indkey, 1) AS ord
    ///
    /// PostgreSQL zips these in lockstep. `transform_proj_srf` only handles a
    /// single *constant* SRF, so this shape was left for the planner to
    /// refuse. Rewrite both calls into one join against `_key_columns`
    /// (attnum, ordinality, relid), correlated on the owning index/constraint
    /// oid. This is the same mechanism as `transform_expandarray_srf`, but for
    /// the `unnest`/`generate_subscripts` spelling SQLAlchemy uses.
    pub(super) fn transform_catalog_key_proj_srf(&self, sel: &mut sast::Select) -> Result<()> {
        if grouped(sel) || sel.having.is_some() || !sel.lateral_views.is_empty() {
            return Ok(());
        }
        // (key-vector arg, oid column on owner, owner alias)
        let mut unnests: Vec<(sast::Expr, String, String)> = Vec::new();
        let mut gsubs: Vec<(sast::Expr, String, String)> = Vec::new();
        for item in &sel.projection {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            let _ = walk_expr_read(e, &mut |x: &sast::Expr| {
                if let sast::Expr::Function(f) = x {
                    let name = obj_last(&f.name);
                    if f.over.is_none() && (name == "unnest" || name == "generate_subscripts") {
                        if let Some((_, a)) = call_args(x) {
                            if let Some(first) = a.first() {
                                if let Some((oid_col, outer)) = expandarray_key_arg(first) {
                                    let entry = (first.clone(), oid_col, outer);
                                    let target = if name == "unnest" {
                                        &mut unnests
                                    } else {
                                        &mut gsubs
                                    };
                                    if !target.iter().any(|(old, _, _)| *old == *first) {
                                        target.push(entry);
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(())
            });
        }
        // Only rewrite vectors that appear in *both* roles (the zipped pair).
        let mut keys: Vec<(sast::Expr, String, String)> = Vec::new();
        for (arg, oid_col, outer) in &unnests {
            if gsubs.iter().any(|(a, _, _)| a == arg) {
                keys.push((arg.clone(), oid_col.clone(), outer.clone()));
            }
        }
        if keys.is_empty() {
            return Ok(());
        }
        let existing = sel_aliases(sel);
        let mut aliases: Vec<String> = Vec::with_capacity(keys.len());
        for (idx, (_arg, oid_col, outer)) in keys.iter().enumerate() {
            let mut alias = format!("__esuyo_kc{}", idx);
            let mut k = 0usize;
            while existing.contains(&alias) {
                k += 1;
                alias = format!("__esuyo_kc{}_{}", idx, k);
            }
            aliases.push(alias.clone());
            sel.from.push(sast::TableWithJoins {
                relation: sast::TableFactor::Table {
                    name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(ident(
                        "_key_columns",
                    ))]),
                    alias: Some(sast::TableAlias {
                        explicit: false,
                        name: ident(&alias),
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
                joins: Vec::new(),
            });
            let pred = binop(
                compound(&alias, "relid"),
                sast::BinaryOperator::Eq,
                compound(outer, oid_col),
            );
            sel.selection = Some(match sel.selection.take() {
                Some(old) => and2(old, pred),
                None => pred,
            });
        }
        // Replace unnest(<keyvec>) -> <alias>.attnum and
        // generate_subscripts(<keyvec>, ...) -> <alias>.ordinality.
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            let _ = walk_expr_mut(e, &mut |x: &mut sast::Expr| {
                if let sast::Expr::Function(f) = x {
                    let name = obj_last(&f.name);
                    if f.over.is_none() && (name == "unnest" || name == "generate_subscripts") {
                        if let Some((_, a)) = call_args(x) {
                            if let Some(first) = a.first() {
                                if let Some(pos) = keys.iter().position(|(old, _, _)| old == first)
                                {
                                    let col = if name == "unnest" {
                                        "attnum"
                                    } else {
                                        "ordinality"
                                    };
                                    *x = compound(&aliases[pos], col);
                                }
                            }
                        }
                    }
                }
                Ok(())
            });
        }
        Ok(())
    }

    pub(super) fn transform_proj_srf(&self, sel: &mut sast::Select) -> Result<()> {
        if grouped(sel) || sel.having.is_some() || !sel.lateral_views.is_empty() {
            return Ok(());
        }
        // Find every generate_series/unnest call in the projection.
        let mut calls: Vec<(String, Vec<sast::Expr>, sast::Expr)> = Vec::new();
        for item in sel.projection.iter() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e) => e,
                sast::SelectItem::ExprWithAlias { expr, .. } => expr,
                _ => continue,
            };
            let _ = walk_expr_read(e, &mut |x: &sast::Expr| {
                if let sast::Expr::Function(f) = x {
                    let name = obj_last(&f.name);
                    if (name == "generate_series" || name == "unnest") && f.over.is_none() {
                        if let Some((_, args)) = call_args(x) {
                            calls.push((name, args, x.clone()));
                        }
                    }
                }
                Ok(())
            });
        }
        if calls.is_empty() {
            return Ok(());
        }
        if calls.len() > 1 {
            // PostgreSQL cycles multiple SRFs (zip with wraparound);
            // a cross join would be silently wrong, so refuse when
            // they are constant (the only shapes we could expand).
            let all_const = calls
                .iter()
                .all(|(_, args, _)| args.iter().all(|a| eval_const(a).is_some()));
            if all_const {
                return Err(Error::Unsupported(
                    "multiple set-returning functions in the SELECT list are not supported \
                     (use a single FROM clause TVF)"
                        .to_string(),
                ));
            }
            return Ok(());
        }
        let (fname, arg_exprs, call_node) = calls.into_iter().next().expect("one");
        let Some((gen, col_names)) = gen_tvf_rows(&fname, &arg_exprs, self.memory_limit)? else {
            return Ok(());
        };
        if col_names.len() != 1 {
            return Err(Error::Unsupported(
                "multi-column unnest() in the SELECT list is not supported \
                 (use FROM unnest(...))"
                    .to_string(),
            ));
        }
        let col_name = col_names[0].clone();
        let Some(query) = build_union_query(&gen, &col_names) else {
            return Ok(());
        };
        let existing = sel_aliases(sel);
        let mut alias = "__esuyo_srf".to_string();
        let mut k = 0usize;
        while existing.contains(&alias) {
            k += 1;
            alias = format!("__esuyo_srf{k}");
        }
        sel.from.push(sast::TableWithJoins {
            relation: sast::TableFactor::Derived {
                lateral: false,
                subquery: Box::new(query),
                alias: Some(sast::TableAlias {
                    explicit: false,
                    name: ident(&alias),
                    columns: vec![sast::TableAliasColumnDef::from_name(col_name.clone())],
                    at: None,
                }),
                sample: None,
            },
            joins: Vec::new(),
        });
        let replacement = compound(&alias, &col_name);
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e) => e,
                sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => continue,
            };
            replace_first_eq(e, &call_node, &replacement);
        }
        Ok(())
    }

    // --- decorrelation ---------------------------------------------------------

    // --- count(DISTINCT tuple) ------------------------------------------
    //
    // PostgreSQL counts distinct row values: duplicates collapse with
    // NULL-extended equality (NULL components compare equal), and a
    // row value whose fields are *all* NULL is itself NULL, so
    // `count` skips it. For an ungrouped aggregate select this is
    // exactly `(SELECT count(*) FROM (SELECT DISTINCT <elems> FROM
    // <from> WHERE <selection> AND <filter> AND NOT (every elem IS
    // NULL)) __dt)`: the inner FROM/WHERE are replicated verbatim
    // (references resolve to the replicated tables, which are the
    // same rows), DISTINCT provides the null-extended dedup, and the
    // NOT-all-NULL conjunct reproduces the null-row skip. Grouped
    // selects would need per-group correlation with alias renaming;
    // those stay refused by the planner rather than risk a
    // whole-table count leaking into every group.

    pub(super) fn transform_count_distinct_tuple(&self, sel: &mut sast::Select) -> Result<()> {
        if grouped(sel)
            || sel.top.is_some()
            || sel.prewhere.is_some()
            || !sel.lateral_views.is_empty()
            || sel.qualify.is_some()
            || !sel.connect_by.is_empty()
            || !sel.cluster_by.is_empty()
            || !sel.distribute_by.is_empty()
            || !sel.sort_by.is_empty()
            || sel.into.is_some()
        {
            return Ok(());
        }
        for _ in 0..16 {
            let mut cand: Option<(Vec<sast::Expr>, Option<sast::Expr>, sast::Expr)> = None;
            let mut in_having = false;
            for item in sel.projection.iter() {
                let e = match item {
                    sast::SelectItem::UnnamedExpr(e) => e,
                    sast::SelectItem::ExprWithAlias { expr, .. } => expr,
                    _ => continue,
                };
                if let Some(c) = find_tuple_count(e) {
                    cand = Some(c);
                    break;
                }
            }
            if cand.is_none() {
                if let Some(h) = &sel.having {
                    if let Some(c) = find_tuple_count(h) {
                        cand = Some(c);
                        in_having = true;
                    }
                }
            }
            let Some((elems, filter, node)) = cand else {
                break;
            };
            let existing = sel_aliases(sel);
            let mut alias = "__es_dt".to_string();
            let mut k = 0usize;
            while existing.contains(&alias) {
                k += 1;
                alias = format!("__es_dt{k}");
            }
            let repl = tuple_count_subquery(sel, &elems, filter.as_ref(), &alias);
            // Keep the outer select an aggregate query (one row, even
            // when it was the only aggregate): `count(*)` marks it
            // without changing the value (`* 0` and `* 1` are exact
            // for the bigint both sides carry).
            let repl = binop(
                binop(repl, sast::BinaryOperator::Multiply, long_lit(1)),
                sast::BinaryOperator::Plus,
                binop(
                    call_count_star(),
                    sast::BinaryOperator::Multiply,
                    long_lit(0),
                ),
            );
            let done = if in_having {
                match &mut sel.having {
                    Some(h) => replace_first_eq(h, &node, &repl),
                    None => false,
                }
            } else {
                let mut done = false;
                for item in sel.projection.iter_mut() {
                    let e = match item {
                        sast::SelectItem::UnnamedExpr(e) => e,
                        sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                        _ => continue,
                    };
                    if !done {
                        done = replace_first_eq(e, &node, &repl);
                    }
                }
                done
            };
            if !done {
                break;
            }
        }
        Ok(())
    }
}
