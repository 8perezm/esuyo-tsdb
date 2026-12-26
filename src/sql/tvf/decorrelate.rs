use super::*;

// ---------------------------------------------------------------------------
// Traversal
// ---------------------------------------------------------------------------

impl Rewriter {
    pub(super) fn decorrelate_select(
        &self,
        sel: &mut sast::Select,
        _own: &HashSet<String>,
    ) -> Result<()> {
        if sel.from.is_empty() || has_wildcard(sel) {
            return Ok(());
        }
        for _ in 0..32 {
            let outer = sel_aliases(sel);
            // 1. WHERE-conjunct IN / NOT IN / = ANY / <> ALL. Split
            //    by reference: `corr_split_and` clones each conjunct,
            //    and a single 500-deep OR conjunct recursed in clone
            //    glue and overflowed the stack (Finding 8). Clones
            //    happen only once a conjunct actually plans.
            let mut did = false;
            let planned_in: Option<(Vec<sast::Expr>, CorrOut)> = {
                let mut found: Option<(Vec<sast::Expr>, CorrOut)> = None;
                if let Some(selection) = &sel.selection {
                    let mut conjuncts: Vec<&sast::Expr> = Vec::new();
                    split_and_refs(selection, &mut conjuncts);
                    for (idx, conj) in conjuncts.iter().enumerate() {
                        if let Some(out) = plan_where_in_like(conj, &outer) {
                            let mut new_conjuncts: Vec<sast::Expr> =
                                conjuncts.iter().map(|e| (*e).clone()).collect();
                            new_conjuncts[idx] = out.replacement.clone();
                            found = Some((new_conjuncts, out));
                            break;
                        }
                    }
                }
                found
            };
            if let Some((new_conjuncts, out)) = planned_in {
                sel.selection = corr_and_of(new_conjuncts);
                push_joins(sel, out.joins);
                did = true;
            }
            if did {
                continue;
            }
            // 2. EXISTS / ANY-ALL / scalar candidates in WHERE, then
            //    the projection.
            let mut applied = false;
            for (pos, field_exprs) in [
                (Pos::Where, FieldExprs::Selection),
                (Pos::Having, FieldExprs::Having),
                (Pos::Proj, FieldExprs::Projection),
            ] {
                if applied {
                    break;
                }
                // Plan against borrowed expressions: cloning a
                // 500-deep AND/OR chain here recursed (clone/drop
                // glue over the whole tree) and overflowed the stack
                // on long flat chains (Finding 8 regression).
                let planned: Option<(sast::Expr, CorrOut)> = {
                    let exprs: Vec<&sast::Expr> = match field_exprs {
                        FieldExprs::Selection => match &sel.selection {
                            Some(e) => vec![e],
                            None => Vec::new(),
                        },
                        FieldExprs::Having => match &sel.having {
                            Some(e) => vec![e],
                            None => Vec::new(),
                        },
                        FieldExprs::Projection => sel
                            .projection
                            .iter()
                            .filter_map(|i| match i {
                                sast::SelectItem::UnnamedExpr(e) => Some(e),
                                sast::SelectItem::ExprWithAlias { expr, .. } => Some(expr),
                                _ => None,
                            })
                            .collect(),
                    };
                    let mut found = None;
                    for expr in &exprs {
                        if let Some(p) = try_field_planners(expr, sel, &outer, pos) {
                            found = Some(p);
                            break;
                        }
                    }
                    found
                };
                if let Some((cand, out)) = planned {
                    // Replace in the live field (first structural
                    // match of the candidate, so identical twins are
                    // handled one per iteration).
                    let replaced = match field_exprs {
                        FieldExprs::Selection => match &mut sel.selection {
                            Some(e) => replace_first_eq(e, &cand, &out.replacement),
                            None => false,
                        },
                        FieldExprs::Having => match &mut sel.having {
                            Some(e) => replace_first_eq(e, &cand, &out.replacement),
                            None => false,
                        },
                        FieldExprs::Projection => {
                            let mut done = false;
                            for item in sel.projection.iter_mut() {
                                let e = match item {
                                    sast::SelectItem::UnnamedExpr(e) => e,
                                    sast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                                    _ => continue,
                                };
                                if !done {
                                    done = replace_first_eq(e, &cand, &out.replacement);
                                }
                            }
                            done
                        }
                    };
                    if replaced {
                        append_group_extras(sel, out.group_by_extra.clone());
                        push_joins(sel, out.joins);
                        applied = true;
                        break;
                    }
                }
            }
            if applied {
                continue;
            }
            // 3. Correlated subqueries in inner JOIN ... ON
            //    conditions. The derived join is inserted immediately
            //    after the join whose ON it decorrelates (so its ON
            //    can reference everything in scope there), and the
            //    decorrelated conjunct moves from ON to WHERE: a
            //    join's ON is planned before the inserted derived
            //    join exists, and ON -> WHERE is exact for inner
            //    joins. Outer joins keep their refusal (ON filtering
            //    of null-extended rows cannot move to WHERE).
            //    Note: plain `JOIN` parses as `JoinOperator::Join`
            //    (not `Inner`) in sqlparser — include every
            //    inner-family variant or plain JOINs are skipped.
            let mut join_applied = false;
            'joins: for ti in 0..sel.from.len() {
                for ji in 0..sel.from[ti].joins.len() {
                    let is_inner = matches!(
                        sel.from[ti].joins[ji].join_operator,
                        sast::JoinOperator::Inner(_)
                            | sast::JoinOperator::Join(_)
                            | sast::JoinOperator::CrossJoin(_)
                    );
                    if !is_inner {
                        continue;
                    }
                    // Clone the ON expression so the planners can
                    // borrow the whole select while the FROM clause
                    // is only read through indices.
                    let on_clone = match &sel.from[ti].joins[ji].join_operator {
                        sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
                        | sast::JoinOperator::Join(sast::JoinConstraint::On(e))
                        | sast::JoinOperator::CrossJoin(sast::JoinConstraint::On(e)) => e.clone(),
                        _ => continue,
                    };
                    let planned_on = try_field_planners(&on_clone, sel, &outer, Pos::JoinOn);
                    if let Some((cand, out)) = planned_on {
                        let mut conjuncts: Vec<sast::Expr> = Vec::new();
                        corr_split_and(&on_clone, &mut conjuncts);
                        let idx = conjuncts.iter().position(|c| {
                            let mut found = false;
                            let _ = walk_expr_read(c, &mut |e: &sast::Expr| {
                                if e == &cand {
                                    found = true;
                                }
                                Ok(())
                            });
                            found
                        });
                        if let Some(idx) = idx {
                            let mut moved = conjuncts.remove(idx);
                            if !replace_first_eq(&mut moved, &cand, &out.replacement) {
                                continue;
                            }
                            let new_constraint = match corr_and_of(conjuncts) {
                                Some(e) => sast::JoinConstraint::On(e),
                                None => sast::JoinConstraint::None,
                            };
                            {
                                let twj = &mut sel.from[ti];
                                match &mut twj.joins[ji].join_operator {
                                    sast::JoinOperator::Inner(c)
                                    | sast::JoinOperator::Join(c)
                                    | sast::JoinOperator::CrossJoin(c) => *c = new_constraint,
                                    _ => unreachable!("inner join checked above"),
                                }
                                for (k, spec) in out.joins.into_iter().enumerate() {
                                    twj.joins.insert(ji + 1 + k, join_from_spec(spec));
                                }
                            }
                            sel.selection = Some(match sel.selection.take() {
                                Some(w) => and2(w, moved),
                                None => moved,
                            });
                            join_applied = true;
                            break 'joins;
                        }
                    }
                }
            }
            if join_applied {
                continue;
            }
            break;
        }
        Ok(())
    }

    /// Decorrelate correlated subqueries in this query's ORDER BY
    /// (the ORDER BY lives on the `Query`, the joins on its body
    /// select).
    pub(super) fn decorrelate_order_by(
        &self,
        sel: &mut sast::Select,
        order_by: &mut sast::OrderBy,
    ) -> Result<()> {
        if sel.from.is_empty() || has_wildcard(sel) {
            return Ok(());
        }
        for _ in 0..32 {
            let outer = sel_aliases(sel);
            let items: Vec<sast::Expr> = match &order_by.kind {
                sast::OrderByKind::Expressions(items) => {
                    items.iter().map(|i| i.expr.clone()).collect()
                }
                _ => return Ok(()),
            };
            let mut applied = false;
            for cand_expr in &items {
                if let Some((cand, out)) = try_field_planners(cand_expr, sel, &outer, Pos::OrderBy)
                {
                    let done = match &mut order_by.kind {
                        sast::OrderByKind::Expressions(items) => {
                            let mut done = false;
                            for item in items.iter_mut() {
                                if !done {
                                    done =
                                        replace_first_eq(&mut item.expr, &cand, &out.replacement);
                                }
                            }
                            done
                        }
                        _ => false,
                    };
                    if done {
                        append_group_extras(sel, out.group_by_extra.clone());
                        push_joins(sel, out.joins);
                        applied = true;
                        break;
                    }
                }
            }
            if !applied {
                break;
            }
        }
        Ok(())
    }
}
