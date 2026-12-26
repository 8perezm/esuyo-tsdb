use super::*;

/// Rewrite one statement (see module docs). Called from
/// `pg_compat::rewrite_statement` before the legacy rewrites.
pub(crate) fn rewrite(engine: &crate::Engine, stmt: &mut sast::Statement) -> Result<()> {
    // Limits-batch: honour the session override (`SET
    // esuyo_query_memory_limit`, including 0 = unlimited) exactly
    // like the execution guards, instead of always using the engine
    // default. `effective_limit` mirrors `QueryGuard::enter`.
    let rw = Rewriter {
        memory_limit: super::super::mem_budget::effective_limit(
            engine.options().query_memory_limit_bytes,
        ),
    };
    let result = match stmt {
        sast::Statement::Query(q) => rw.process_query(q, &HashSet::new()),
        sast::Statement::Insert(ins) => match &mut ins.source {
            Some(src) => rw.process_query(src, &HashSet::new()),
            None => Ok(()),
        },
        sast::Statement::CreateTable(ct) => match &mut ct.query {
            Some(q) => rw.process_query(q, &HashSet::new()),
            None => Ok(()),
        },
        _ => Ok(()),
    };
    result.and_then(|()| check_skip_level_stmt(stmt))
}

pub(super) struct Rewriter {
    pub(super) memory_limit: u64,
}

// ---------------------------------------------------------------------------
// Traversal
// ---------------------------------------------------------------------------

impl Rewriter {
    fn process_query(&self, q: &mut sast::Query, enclosing: &HashSet<String>) -> Result<()> {
        if let Some(with) = &mut q.with {
            for cte in with.cte_tables.iter_mut() {
                self.process_query(&mut cte.query, enclosing)?;
            }
        }
        self.process_set_expr(&mut q.body, enclosing)?;
        if let sast::SetExpr::Select(sel) = q.body.as_mut() {
            if let Some(order) = &mut q.order_by {
                self.decorrelate_order_by(sel, order)?;
            }
        }
        if let Some(order) = &mut q.order_by {
            let aliases = match q.body.as_ref() {
                sast::SetExpr::Select(sel) => {
                    let mut a = sel_aliases(sel);
                    a.extend(enclosing.iter().cloned());
                    a
                }
                _ => enclosing.clone(),
            };
            if let sast::OrderByKind::Expressions(items) = &mut order.kind {
                for item in items.iter_mut() {
                    let expr = &mut item.expr;
                    transform_any_uncorr_in_expr(expr, &aliases);
                }
            }
        }
        Ok(())
    }

    fn process_set_expr(
        &self,
        body: &mut sast::SetExpr,
        enclosing: &HashSet<String>,
    ) -> Result<()> {
        match body {
            sast::SetExpr::Select(sel) => self.process_select(sel, enclosing),
            sast::SetExpr::Query(q) => self.process_query(q, enclosing),
            sast::SetExpr::SetOperation { left, right, .. } => {
                self.process_set_expr(left, enclosing)?;
                self.process_set_expr(right, enclosing)
            }
            sast::SetExpr::Values(v) => {
                for row in v.rows.iter_mut() {
                    for e in row.iter_mut() {
                        self.process_expr_subqueries(e, enclosing)?;
                        transform_any_uncorr_in_expr(e, enclosing);
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn transform_lateral_select(
        &self,
        sel: &mut sast::Select,
        enclosing: &HashSet<String>,
    ) -> Result<()> {
        if sel.from.is_empty() || has_wildcard(sel) {
            return Ok(());
        }
        for _ in 0..32 {
            if !self.lateral_step(sel, enclosing)? {
                break;
            }
        }
        Ok(())
    }

    fn process_select(&self, sel: &mut sast::Select, enclosing: &HashSet<String>) -> Result<()> {
        // 0. LATERAL derived tables referencing preceding FROM items
        //    become decorrelated joins.
        self.transform_lateral_select(sel, enclosing)?;
        // 1. Recurse into existing FROM subqueries / join conditions.
        let pre_aliases = sel_aliases(sel);
        let mut inside = pre_aliases.clone();
        inside.extend(enclosing.iter().cloned());
        for tfj in sel.from.iter_mut() {
            self.recurse_twj(tfj, &inside)?;
        }
        // 2. Constant TVFs in FROM -> derived tables.
        for tfj in sel.from.iter_mut() {
            self.transform_twj(tfj)?;
        }
        // 3. `_pg_expandarray(catalog-key-vector)` SRFs in the projection
        //    -> joins against `_key_columns` producing (attnum, ordinality).
        self.transform_expandarray_srf(sel)?;
        // 3b. SQLAlchemy's zipped unnest(indkey) + generate_subscripts(indkey)
        //     projection SRFs -> one correlated _key_columns join.
        self.transform_catalog_key_proj_srf(sel)?;
        // 3a. Single constant SRF in the projection -> cross join.
        self.transform_proj_srf(sel)?;
        // 4. Recurse into subqueries in this select's expressions.
        let own_aliases = sel_aliases(sel);
        let mut ctx = own_aliases.clone();
        ctx.extend(enclosing.iter().cloned());
        for item in sel.projection.iter_mut() {
            match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                    self.process_expr_subqueries(e, &ctx)?;
                }
                _ => {}
            }
        }
        if let Some(e) = &mut sel.selection {
            self.process_expr_subqueries(e, &ctx)?;
        }
        if let Some(e) = &mut sel.having {
            self.process_expr_subqueries(e, &ctx)?;
        }
        if let sast::GroupByExpr::Expressions(exprs, _) = &mut sel.group_by {
            for e in exprs.iter_mut() {
                self.process_expr_subqueries(e, &ctx)?;
            }
        }
        // 5. `count(DISTINCT (a, b, ...))` tuple aggregates (ungrouped
        //    selects) become a scalar count over a DISTINCT derived
        //    table; grouped shapes stay planner-refused.
        self.transform_count_distinct_tuple(sel)?;
        // 6. Correlated-subquery decorrelation at this level.
        self.decorrelate_select(sel, &own_aliases)?;
        // 7. Uncorrelated ANY/ALL in this select's expressions.
        transform_any_uncorr_select(self, sel, &ctx);
        Ok(())
    }

    fn recurse_twj(&self, tfj: &mut sast::TableWithJoins, ctx: &HashSet<String>) -> Result<()> {
        self.recurse_factor(&mut tfj.relation, ctx)?;
        for j in tfj.joins.iter_mut() {
            self.recurse_factor(&mut j.relation, ctx)?;
            if let sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
            | sast::JoinOperator::Join(sast::JoinConstraint::On(e))
            | sast::JoinOperator::CrossJoin(sast::JoinConstraint::On(e))
            | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
            | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
            | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) = &mut j.join_operator
            {
                self.process_expr_subqueries(e, ctx)?;
            }
        }
        Ok(())
    }

    fn recurse_factor(&self, tf: &mut sast::TableFactor, ctx: &HashSet<String>) -> Result<()> {
        match tf {
            sast::TableFactor::Derived { subquery, .. } => self.process_query(subquery, ctx),
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.recurse_twj(table_with_joins, ctx),
            sast::TableFactor::TableFunction { expr, .. } => {
                self.process_expr_subqueries(expr, ctx)
            }
            sast::TableFactor::Table {
                args: Some(targs), ..
            } => {
                for a in targs.args.iter_mut() {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        self.process_expr_subqueries(e, ctx)?;
                    }
                }
                Ok(())
            }
            sast::TableFactor::Function { args, .. } => {
                for a in args.iter_mut() {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        self.process_expr_subqueries(e, ctx)?;
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn process_expr_subqueries(&self, expr: &mut sast::Expr, ctx: &HashSet<String>) -> Result<()> {
        walk_expr_mut(expr, &mut |e: &mut sast::Expr| match e {
            sast::Expr::Subquery(q) => self.process_query(q, ctx),
            sast::Expr::Exists { subquery, .. } => self.process_query(subquery, ctx),
            sast::Expr::In {
                target: sast::InTarget::Subquery(q),
                ..
            } => self.process_query(q, ctx),
            _ => Ok(()),
        })
    }

    // --- FROM TVFs -----------------------------------------------------------

    pub(super) fn transform_twj(&self, tfj: &mut sast::TableWithJoins) -> Result<()> {
        self.transform_factor(&mut tfj.relation)?;
        for j in tfj.joins.iter_mut() {
            // SQLAlchemy / pgjdbc index & PK reflection joins
            // `LATERAL unnest(ix.indkey) WITH ORDINALITY` (or
            // `unnest(co.conkey)`). The argument is a row-dependent catalog
            // column, which a FROM TVF cannot express here. Lower it to a
            // plain join against the synthetic `_key_columns` view and add
            // the correlation predicate to the join's ON clause.
            self.rewrite_key_unnest(j)?;
            self.transform_factor(&mut j.relation)?;
        }
        Ok(())
    }
}
