use super::*;

/// Evaluate `expr` over a group (one row): group-key subexpressions come
/// from `key_values`, aggregates from `agg_values` (indexed by id).
/// Used for HAVING / projection / ORDER BY in aggregate queries.
/// Evaluate a flat AND/OR chain iteratively (Finding 8) in the
/// scalar group context, folding `apply_binary_scalar` in order. A
/// left-spine subchain that is itself a group-by expression is
/// evaluated as a single operand (matching the recursive form's
/// group-position check).
fn eval_group_bool_chain(
    expr: &Expr,
    group_exprs: &[Expr],
    key_values: &[Value],
    agg_values: &[Value],
    dict: &SymSnapshot,
    now_ns: i64,
) -> Result<Value> {
    let (target_op, ty) = match expr {
        Expr::Binary { op, ty, .. } => (*op, *ty),
        _ => {
            return eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns);
        }
    };
    let is_and = matches!(target_op, BinaryOp::And);
    let mut operands: Vec<&Expr> = Vec::new();
    let mut cur = expr;
    while let Expr::Binary {
        op, left, right, ..
    } = cur
    {
        if !std::ptr::eq(cur, expr) && group_exprs.iter().any(|g| g == cur) {
            break;
        }
        let same =
            (is_and && matches!(op, BinaryOp::And)) || (!is_and && matches!(op, BinaryOp::Or));
        if !same {
            break;
        }
        operands.push(right.as_ref());
        cur = left.as_ref();
    }
    operands.push(cur);
    operands.reverse();
    let mut iter = operands.into_iter();
    let first = match iter.next() {
        Some(f) => f,
        None => return Ok(Value::Bool(is_and)),
    };
    let mut acc = eval_group_expr(first, group_exprs, key_values, agg_values, dict, now_ns)?;
    let mut acc_ty = first.ty();
    for operand in iter {
        let rv = eval_group_expr(operand, group_exprs, key_values, agg_values, dict, now_ns)?;
        let out = apply_binary_scalar(
            target_op,
            value_scalar(&acc),
            value_scalar(&rv),
            acc_ty,
            operand.ty(),
            ty,
            dict,
        )?;
        acc = cast_scalar(value_scalar(&out), ty, dict)?;
        acc_ty = ty;
    }
    Ok(acc)
}

pub fn eval_group_expr(
    expr: &Expr,
    group_exprs: &[Expr],
    key_values: &[Value],
    agg_values: &[Value],
    dict: &SymSnapshot,
    now_ns: i64,
) -> Result<Value> {
    if let Some(pos) = group_exprs.iter().position(|g| g == expr) {
        return Ok(key_values.get(pos).cloned().unwrap_or(Value::Null));
    }
    match expr {
        Expr::Literal(v) => Ok(v.clone()),
        Expr::Default => Err(Error::Unsupported(
            "DEFAULT is only valid in INSERT VALUES".into(),
        )),
        Expr::Aggregate { id, .. } => Ok(agg_values.get(*id).cloned().unwrap_or(Value::Null)),
        Expr::Window { .. } => Err(Error::Unsupported(
            "window functions are not allowed in an aggregate context".into(),
        )),
        Expr::Column { name, .. } => Err(Error::TypeError(format!(
            "column {name:?} must appear in the GROUP BY clause or be used in an aggregate"
        ))),
        Expr::Unary { op, expr, ty } => {
            let v = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            let out = apply_unary_scalar(*op, value_scalar(&v))?;
            cast_scalar(value_scalar(&out), *ty, dict)
        }
        Expr::Binary {
            op: BinaryOp::And | BinaryOp::Or,
            ..
        } => eval_group_bool_chain(expr, group_exprs, key_values, agg_values, dict, now_ns),
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => {
            let lv = eval_group_expr(left, group_exprs, key_values, agg_values, dict, now_ns)?;
            let rv = eval_group_expr(right, group_exprs, key_values, agg_values, dict, now_ns)?;
            let out = apply_binary_scalar(
                *op,
                value_scalar(&lv),
                value_scalar(&rv),
                left.ty(),
                right.ty(),
                *ty,
                dict,
            )?;
            cast_scalar(value_scalar(&out), *ty, dict)
        }
        Expr::IsNull { expr, negated } => {
            let v = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            Ok(Value::Bool(v.is_null() != *negated))
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let lv = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            let left = value_scalar(&lv);
            // Empty list decides by identity (FALSE / TRUE) before the
            // NULL left operand matters; fall through to the loop.
            if left.is_null() && !list.is_empty() {
                return Ok(Value::Null);
            }
            let mut found = false;
            let mut saw_null = false;
            for e in list {
                let v = eval_group_expr(e, group_exprs, key_values, agg_values, dict, now_ns)?;
                let cand = value_scalar(&v);
                if cand.is_null() {
                    saw_null = true;
                    continue;
                }
                if let Ok(Some(Ordering::Equal)) = compare_scalars(left, cand, dict) {
                    found = true;
                    break;
                }
            }
            Ok(if found {
                Value::Bool(!*negated)
            } else if saw_null {
                Value::Null
            } else {
                Value::Bool(*negated)
            })
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let xv = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            let lov = eval_group_expr(low, group_exprs, key_values, agg_values, dict, now_ns)?;
            let hiv = eval_group_expr(high, group_exprs, key_values, agg_values, dict, now_ns)?;
            let (x, lo, hi) = (value_scalar(&xv), value_scalar(&lov), value_scalar(&hiv));
            let ge = if x.is_null() || lo.is_null() {
                None
            } else {
                compare_scalars(x, lo, dict)?.map(|o| o != Ordering::Less)
            };
            let le = if x.is_null() || hi.is_null() {
                None
            } else {
                compare_scalars(x, hi, dict)?.map(|o| o != Ordering::Greater)
            };
            Ok(match and3(ge, le) {
                Some(b) => Value::Bool(b != *negated),
                None => Value::Null,
            })
        }
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => {
            let xv = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            let pv = eval_group_expr(pattern, group_exprs, key_values, agg_values, dict, now_ns)?;
            let x = value_scalar(&xv);
            let p = value_scalar(&pv);
            if x.is_null() || p.is_null() {
                return Ok(Value::Null);
            }
            let xs = text_of(x, dict)?;
            let ps = text_of(p, dict)?;
            Ok(match (xs, ps) {
                (Some(xs), Some(ps)) => {
                    Value::Bool(like_match(&xs, &ps, *case_insensitive) != *negated)
                }
                _ => Value::Null,
            })
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => {
            let operand_value = match operand {
                Some(o) => Some(eval_group_expr(
                    o,
                    group_exprs,
                    key_values,
                    agg_values,
                    dict,
                    now_ns,
                )?),
                None => None,
            };
            let mut chosen: Option<Value> = None;
            for (cond, res) in whens {
                let cv = eval_group_expr(cond, group_exprs, key_values, agg_values, dict, now_ns)?;
                let hit = match &operand_value {
                    Some(ov) => {
                        let (os, cs) = (value_scalar(ov), value_scalar(&cv));
                        !os.is_null()
                            && !cs.is_null()
                            && matches!(compare_scalars(os, cs, dict), Ok(Some(Ordering::Equal)))
                    }
                    None => matches!(cv, Value::Bool(true)),
                };
                if hit {
                    chosen = Some(eval_group_expr(
                        res,
                        group_exprs,
                        key_values,
                        agg_values,
                        dict,
                        now_ns,
                    )?);
                    break;
                }
            }
            let value = match chosen {
                Some(v) => v,
                None => match else_result {
                    Some(e) => {
                        eval_group_expr(e, group_exprs, key_values, agg_values, dict, now_ns)?
                    }
                    None => Value::Null,
                },
            };
            cast_scalar(value_scalar(&value), *ty, dict)
        }
        Expr::Cast { expr, target } => {
            let v = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            cast_expr_scalar(value_scalar(&v), expr.ty(), *target, dict)
        }
        Expr::Function { name, args, ty } => {
            // pg_typeof from the planned argument type (see the
            // vector evaluator): TIME/DATE/TIMESTAMPTZ would
            // otherwise read back as plain timestamps.
            if name == "pg_typeof" {
                if let Some(arg) = args.first() {
                    if arg.ty() != SqlType::Null {
                        return Ok(Value::Text(arg.ty().pg_typeof_name().to_string()));
                    }
                }
            }
            let mut values = Vec::with_capacity(args.len());
            for a in args {
                values.push(eval_group_expr(
                    a,
                    group_exprs,
                    key_values,
                    agg_values,
                    dict,
                    now_ns,
                )?);
            }
            let scalars: Vec<ScalarRef<'_>> = values.iter().map(value_scalar).collect();
            apply_function_scalar(
                name,
                &scalars,
                &args.iter().map(|a| a.ty()).collect::<Vec<_>>(),
                *ty,
                dict,
                now_ns,
            )
        }
        Expr::Extract { field, expr } => {
            let v = eval_group_expr(expr, group_exprs, key_values, agg_values, dict, now_ns)?;
            if v == Value::Null {
                return Ok(Value::Null);
            }
            if let Value::Interval(iv) = v {
                if let Some(f) = tz::extract_interval_float(field, iv) {
                    return Ok(extract_value_from_f64(field, f));
                }
                return tz::extract_interval_int(field, iv)
                    .map(|x| Value::Numeric(Decimal::from_i64(x)))
                    .ok_or_else(|| {
                        Error::Unsupported(format!(
                            "extract part {field:?} is not supported for interval"
                        ))
                    });
            }
            if expr.ty() == SqlType::Time
                && field.trim().eq_ignore_ascii_case("hour")
                && matches!(v, Value::Time(ns) if ns == crate::sql::value::NS_PER_DAY)
            {
                return Ok(Value::Numeric(Decimal::from_i64(24)));
            }
            if expr.ty() == SqlType::TimestampTz {
                let ns = scalar_to_timestamp(value_scalar(&v))?.unwrap_or(0);
                if field.trim().eq_ignore_ascii_case("julian") {
                    let wall = tz::current_zone().utc_to_wall(ns);
                    return Ok(Value::Numeric(super::super::value::pg_julian_numeric(
                        wall, false,
                    )));
                }
                if extract_float_field(field, 0).is_some()
                    && !field.trim().eq_ignore_ascii_case("timezone")
                {
                    let eff = if field.trim().eq_ignore_ascii_case("epoch") {
                        ns
                    } else {
                        tz::current_zone().utc_to_wall(ns)
                    };
                    return Ok(match extract_float_field(field, eff) {
                        Some(f) => extract_value_from_f64(field, f),
                        None => Value::Null,
                    });
                }
                return tz::extract_from_instant(field, ns, &tz::current_zone())
                    .map(|x| Value::Numeric(Decimal::from_i64(x)));
            }
            if field.trim().eq_ignore_ascii_case("julian") {
                let ns = scalar_to_timestamp(value_scalar(&v))?.unwrap_or(0);
                let date_only = expr.ty() == SqlType::Date;
                return Ok(Value::Numeric(super::super::value::pg_julian_numeric(
                    ns, date_only,
                )));
            }
            let scalars = [ScalarRef::Text(field), value_scalar(&v)];
            apply_function_scalar(
                "extract",
                &scalars,
                &[SqlType::Text, SqlType::Timestamp],
                SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED),
                dict,
                now_ns,
            )
        }
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => {
            let lv = eval_group_expr(left, group_exprs, key_values, agg_values, dict, now_ns)?;
            let rv = eval_group_expr(right, group_exprs, key_values, agg_values, dict, now_ns)?;
            let distinct = is_distinct_scalars(value_scalar(&lv), value_scalar(&rv), dict)?;
            Ok(Value::Bool(distinct != *negated))
        }
        Expr::StrictNull { args, body, ty } => {
            // Review F11: any NULL strict argument yields NULL
            // without evaluating the body.
            for a in args {
                let v = eval_group_expr(a, group_exprs, key_values, agg_values, dict, now_ns)?;
                if v.is_null() {
                    // `is_null` on Value: NULL literal only.
                    return Ok(Value::Null);
                }
            }
            let v = eval_group_expr(body, group_exprs, key_values, agg_values, dict, now_ns)?;
            cast_scalar(value_scalar(&v), *ty, dict)
        }
        Expr::ScalarSubquery { .. }
        | Expr::InSubquery { .. }
        | Expr::AnyAllSubquery { .. }
        | Expr::Exists { .. } => Err(Error::Unsupported(
            "subquery was not rewritten before evaluation (internal)".into(),
        )),
    }
}
