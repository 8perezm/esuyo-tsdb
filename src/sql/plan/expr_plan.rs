use super::*;

// ---------------------------------------------------------------------------
// Expression planning
// ---------------------------------------------------------------------------

/// Stateful expression planner: combined schema + alias map +
/// aggregate registry, plus the engine / planning context needed to
/// plan nested subqueries (with correlated-reference detection).
pub(super) struct ExprPlanner<'a> {
    pub(super) columns: &'a [CombinedColumn],
    pub(super) engine: &'a crate::Engine,
    pub(super) ctx: &'a PlanCtx,
    /// Output-alias -> planned projection expression (alias mode only).
    pub(super) aliases: &'a HashMap<String, Expr>,
    /// Whether bare identifiers may resolve through `aliases` first.
    pub(super) alias_mode: bool,
    pub(super) aggregates: &'a mut Vec<AggregateDef>,
    /// Window-function registry being built for this SELECT.
    pub(super) windows: &'a mut Vec<WindowDef>,
    /// Whether `OVER (...)` functions may be planned here (SELECT list
    /// and ORDER BY only; never WHERE/GROUP BY/HAVING/ON).
    pub(super) allow_window: bool,
    /// Whether the planner is currently inside an aggregate function's
    /// argument (PostgreSQL refuses window calls there with 42803
    /// "aggregate function calls cannot contain window function
    /// calls" and nested aggregates with 42803 "aggregate function
    /// calls cannot be nested").
    pub(super) in_agg_arg: bool,
    /// `WINDOW name AS (...)` definitions of the owning SELECT (empty
    /// outside a SELECT projection/ORDER BY). Named-window references
    /// (`OVER name`, `OVER (name...)`) resolve against this list.
    pub(super) named_windows: &'a [sast::NamedWindowDefinition],
    /// Current expression nesting depth (Finding 8); flat AND/OR
    /// chains do not accumulate depth (see `plan_and_or`).
    pub(super) depth: usize,
}

impl<'a> ExprPlanner<'a> {
    pub(super) fn plan(&mut self, ast: &AstExpr, allow_agg: bool) -> Result<Expr> {
        if self.depth >= super::super::pg_compat::MAX_EXPR_DEPTH {
            return Err(Error::Parse(format!(
                "expression nesting exceeds the maximum depth of {}",
                super::super::pg_compat::MAX_EXPR_DEPTH
            )));
        }
        self.depth += 1;
        let result = self.plan_inner(ast, allow_agg).map(fold_float_constants);
        self.depth -= 1;
        result
    }

    fn plan_inner(&mut self, ast: &AstExpr, allow_agg: bool) -> Result<Expr> {
        match ast {
            AstExpr::Nested(inner) => self.plan(inner, allow_agg),
            AstExpr::Value(v) => self.plan_literal(v),
            AstExpr::TypedString(ts) => self.plan_typed_string(ts),
            AstExpr::Identifier(ident) => self.plan_identifier(ident),
            AstExpr::CompoundIdentifier(parts) => {
                // `qualifier.col`: the qualifier is the penultimate part.
                if parts.len() < 2 {
                    return unsupported("empty compound identifier");
                }
                let qualifier = norm_ident(&parts[parts.len() - 2]);
                self.plan_column_ref(Some(&qualifier), &parts[parts.len() - 1])
            }
            AstExpr::UnaryOp { op, expr } => self.plan_unary(*op, expr, allow_agg),
            AstExpr::BinaryOp { left, op, right } => self.plan_binary(op, left, right, allow_agg),
            AstExpr::IsNull(expr) => {
                let inner = self.plan(expr, allow_agg)?;
                Ok(Expr::IsNull {
                    expr: Box::new(inner),
                    negated: false,
                })
            }
            AstExpr::IsNotNull(expr) => {
                let inner = self.plan(expr, allow_agg)?;
                Ok(Expr::IsNull {
                    expr: Box::new(inner),
                    negated: true,
                })
            }
            AstExpr::IsTrue(expr) => self.plan_is_bool(expr, allow_agg, true, true),
            AstExpr::IsNotTrue(expr) => self.plan_is_bool(expr, allow_agg, true, false),
            AstExpr::IsFalse(expr) => self.plan_is_bool(expr, allow_agg, false, true),
            AstExpr::IsNotFalse(expr) => self.plan_is_bool(expr, allow_agg, false, false),
            AstExpr::IsUnknown(expr) => {
                let inner = self.plan(expr, allow_agg)?;
                Ok(Expr::IsNull {
                    expr: Box::new(inner),
                    negated: false,
                })
            }
            AstExpr::IsNotUnknown(expr) => {
                let inner = self.plan(expr, allow_agg)?;
                Ok(Expr::IsNull {
                    expr: Box::new(inner),
                    negated: true,
                })
            }
            AstExpr::In {
                expr,
                target,
                negated,
                global,
            } => {
                if *global {
                    return unsupported("GLOBAL IN");
                }
                match target {
                    sast::InTarget::List(elems) => {
                        let left = self.plan(expr, allow_agg)?;
                        // Single-string interval-IN forms (see
                        // `bare_interval_in_literal`): the marked bare
                        // form for any left type, and an unmarked
                        // parenthesised single string operand only
                        // when the resolved left type is temporal.
                        // The decision uses the planned type, never text.
                        if elems.len() == 1 {
                            if let Some(lit) = bare_interval_in_literal(&elems[0], true) {
                                return lower_bare_interval_in(left, &lit, *negated);
                            }
                            if matches!(
                                left.ty(),
                                SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date
                            ) {
                                if let Some(lit) = bare_interval_in_literal(&elems[0], false) {
                                    return lower_bare_interval_in(left, &lit, *negated);
                                }
                            }
                        }
                        let mut list = Vec::with_capacity(elems.len());
                        for e in elems {
                            let planned = self.plan(e, allow_agg)?;
                            let planned = coerce_text_literal(planned, left.ty())?;
                            if !comparable(left.ty(), planned.ty()) {
                                return type_error(format!(
                                    "IN list element of type {} is not comparable with {}",
                                    planned.ty(),
                                    left.ty()
                                ));
                            }
                            list.push(planned);
                        }
                        Ok(Expr::InList {
                            expr: Box::new(left),
                            list,
                            negated: *negated,
                        })
                    }
                    sast::InTarget::Subquery(subquery) => {
                        let left = self.plan(expr, allow_agg)?;
                        let qp = self.plan_subquery(subquery)?;
                        let tys = qp.output_types();
                        if tys.len() != 1 {
                            return type_error(format!(
                                "IN subquery must return exactly one column, got {}",
                                tys.len()
                            ));
                        }
                        if !comparable(left.ty(), tys[0]) {
                            return type_error(format!(
                                "IN subquery column of type {} is not comparable with {}",
                                tys[0],
                                left.ty()
                            ));
                        }
                        Ok(Expr::InSubquery {
                            expr: Box::new(left),
                            plan: Box::new(qp),
                            negated: *negated,
                        })
                    }
                    _ => unsupported("IN (table/unnest)"),
                }
            }
            AstExpr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let value = self.plan(expr, allow_agg)?;
                let lo = self.plan(low, allow_agg)?;
                let lo = coerce_text_literal(lo, value.ty())?;
                let hi = self.plan(high, allow_agg)?;
                let hi = coerce_text_literal(hi, value.ty())?;
                if !comparable(value.ty(), lo.ty()) || !comparable(value.ty(), hi.ty()) {
                    return type_error("BETWEEN bounds must be comparable with the tested value");
                }
                Ok(Expr::Between {
                    expr: Box::new(value),
                    low: Box::new(lo),
                    high: Box::new(hi),
                    negated: *negated,
                })
            }
            AstExpr::Like {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => self.plan_like(
                false,
                *negated,
                *any,
                escape_char.as_deref(),
                expr,
                pattern,
                allow_agg,
            ),
            AstExpr::ILike {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => self.plan_like(
                true,
                *negated,
                *any,
                escape_char.as_deref(),
                expr,
                pattern,
                allow_agg,
            ),
            AstExpr::Cast {
                kind,
                expr,
                data_type,
                format,
            } => {
                if format.is_some() {
                    return unsupported("CAST ... FORMAT");
                }
                let _ = kind; // CAST and TRY_CAST share semantics here.
                let target = sql_type_from_data_type(data_type)?;
                let inner = self.plan(expr, allow_agg)?;
                // Untyped literals resolve to int4 in a bool cast
                // context in PG, so width checks skip literals.
                let is_literal = matches!(inner, Expr::Literal(_));
                validate_explicit_cast(inner.ty(), target, is_literal)?;
                // Temporal casts must follow pg_cast exactly:
                // time->date/timestamp(/tz), date->time/interval,
                // interval->date/timestamp(/tz), timestamp(/tz)->interval
                // are all refused with 42846.
                super::super::value::validate_temporal_cast(inner.ty(), target)?;
                Ok(Expr::Cast {
                    expr: Box::new(inner),
                    target,
                })
            }
            AstExpr::Array(array) => {
                // `ARRAY[expr,...]` constructor: plan elements,
                // unify to one element type, and evaluate through
                // the synthetic `__array_ctor` function (which casts
                // each element to the element type at runtime).
                let mut elems = Vec::with_capacity(array.elem.len());
                let mut tys: Vec<SqlType> = Vec::with_capacity(array.elem.len());
                for e in &array.elem {
                    let planned = self.plan(e, allow_agg)?;
                    tys.push(planned.ty());
                    elems.push(planned);
                }
                let elem_ty = if tys.is_empty() {
                    SqlType::Text
                } else {
                    unify_types(&tys)?
                };
                Ok(Expr::Function {
                    name: "__array_ctor".to_string(),
                    args: elems,
                    ty: SqlType::Array(array_oid_for(elem_ty)),
                })
            }
            AstExpr::Interval(_) => match super::super::pg_compat::interval_literal_full(ast) {
                Some(iv) => Ok(Expr::Literal(Value::Interval(iv))),
                None => unsupported(format!("interval literal {ast}")),
            },
            AstExpr::AtTimeZone {
                timestamp,
                time_zone,
                ..
            } => {
                let mut inner = self.plan(timestamp, allow_agg)?;
                let zone_expr = self.plan(time_zone, allow_agg)?;
                // Resolve once here like `timezone()` (#650–#652):
                // DATE/untyped inputs cast/coerce to timestamptz so
                // the evaluator only sees resolved types.
                if matches!(inner.ty(), SqlType::Date | SqlType::Text) {
                    inner = wrap_temporal_arg(inner, SqlType::TimestampTz)?;
                }
                if !is_textish(zone_expr.ty()) {
                    return type_error(format!(
                        "AT TIME ZONE requires a text zone argument, got {}",
                        zone_expr.ty()
                    ));
                }
                let ty = match inner.ty() {
                    // DATE resolves as timestamptz here too (the
                    // date -> timestamptz cast is preferred over
                    // date -> timestamp): midnight in the session
                    // zone, then read in the named zone (#638 class).
                    SqlType::TimestampTz | SqlType::Date => SqlType::Timestamp,
                    SqlType::Time => SqlType::Time,
                    SqlType::Timestamp => SqlType::TimestampTz,
                    // An untyped literal resolves as timestamptz in
                    // PostgreSQL (preferred type), so the result is a
                    // plain timestamp and the offset converts (#627).
                    SqlType::Text | SqlType::Null => SqlType::Timestamp,
                    other => {
                        return type_error(format!(
                            "AT TIME ZONE requires a timestamp argument, got {other}"
                        ))
                    }
                };
                Ok(Expr::Function {
                    name: "__at_time_zone".to_string(),
                    args: vec![zone_expr, inner],
                    ty,
                })
            }
            AstExpr::Extract { field, expr, .. } => {
                let inner = self.plan(expr, allow_agg)?;
                if !is_timestampish(inner.ty()) && inner.ty() != SqlType::Interval {
                    return type_error(format!(
                        "EXTRACT requires a timestamp argument, got {}",
                        inner.ty()
                    ));
                }
                // PostgreSQL's full field×type matrix:
                // an unsupported unit is 0A000, not a silently computed
                // value and not a generic 42804 type error.
                let f = field.to_string().to_ascii_lowercase();
                super::super::value::validate_extract_unit(&f, inner.ty(), false)?;
                Ok(Expr::Extract {
                    field: f,
                    expr: Box::new(inner),
                })
            }
            AstExpr::Ceil { expr, field } => self.plan_ceil_floor("ceil", expr, field, allow_agg),
            AstExpr::Floor { expr, field } => self.plan_ceil_floor("floor", expr, field, allow_agg),
            AstExpr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => self.plan_case(
                operand.as_deref(),
                conditions,
                else_result.as_deref(),
                allow_agg,
            ),
            AstExpr::Function(f) => self.plan_function(f, allow_agg),
            AstExpr::IsDistinctFrom(left, right) => {
                self.plan_is_distinct(left, right, false, allow_agg)
            }
            AstExpr::IsNotDistinctFrom(left, right) => {
                self.plan_is_distinct(left, right, true, allow_agg)
            }
            AstExpr::Subquery(subquery) => {
                let qp = self.plan_subquery(subquery)?;
                let tys = qp.output_types();
                if tys.len() != 1 {
                    return type_error(format!(
                        "scalar subquery must return exactly one column, got {}",
                        tys.len()
                    ));
                }
                Ok(Expr::ScalarSubquery {
                    plan: Box::new(qp),
                    ty: tys[0],
                })
            }
            AstExpr::Exists { subquery, negated } => {
                let qp = self.plan_subquery(subquery)?;
                Ok(Expr::Exists {
                    plan: Box::new(qp),
                    negated: *negated,
                })
            }
            AstExpr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                let text = self.plan(expr, allow_agg)?;
                if !is_textish(text.ty()) {
                    return type_error(format!(
                        "substring requires a text argument, got {}",
                        text.ty()
                    ));
                }
                let mut args = vec![text];
                match substring_from {
                    Some(from) => {
                        let planned = self.plan(from, allow_agg)?;
                        if !planned.ty().is_integer() && planned.ty() != SqlType::Null {
                            return type_error("substring start must be a long");
                        }
                        args.push(planned);
                    }
                    None => args.push(Expr::Literal(Value::Long(1))),
                }
                if let Some(for_expr) = substring_for {
                    let planned = self.plan(for_expr, allow_agg)?;
                    if !planned.ty().is_integer() && planned.ty() != SqlType::Null {
                        return type_error("substring length must be a long");
                    }
                    args.push(planned);
                }
                Ok(Expr::Function {
                    name: "substring".to_string(),
                    args,
                    ty: SqlType::Text,
                })
            }
            AstExpr::Trim {
                trim_where,
                trim_what,
                expr,
                trim_characters,
            } => {
                let text = self.plan(expr, allow_agg)?;
                if !is_textish(text.ty()) {
                    return type_error(format!("trim requires a text argument, got {}", text.ty()));
                }
                let chars_ast = trim_what
                    .as_deref()
                    .or_else(|| trim_characters.as_ref().and_then(|v| v.first()));
                let name = match trim_where {
                    Some(sast::TrimWhereField::Leading) => "ltrim",
                    Some(sast::TrimWhereField::Trailing) => "rtrim",
                    _ => "trim",
                };
                let mut args = vec![text];
                if let Some(chars) = chars_ast {
                    let planned = self.plan(chars, allow_agg)?;
                    if !is_textish(planned.ty()) {
                        return type_error("trim characters must be text");
                    }
                    args.push(planned);
                }
                Ok(Expr::Function {
                    name: name.to_string(),
                    args,
                    ty: SqlType::Text,
                })
            }
            AstExpr::Position { expr, r#in } => {
                // POSITION(needle IN haystack) == strpos(haystack, needle).
                let needle = self.plan(expr, allow_agg)?;
                let haystack = self.plan(r#in, allow_agg)?;
                if !is_textish(needle.ty()) || !is_textish(haystack.ty()) {
                    return type_error("POSITION requires text arguments");
                }
                Ok(Expr::Function {
                    name: "strpos".to_string(),
                    args: vec![haystack, needle],
                    // PG `strpos` returns `integer`.
                    ty: SqlType::Int,
                })
            }
            AstExpr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
            } => {
                let mut args = vec![
                    self.plan(expr, allow_agg)?,
                    self.plan(overlay_what, allow_agg)?,
                    self.plan(overlay_from, allow_agg)?,
                ];
                if let Some(count) = overlay_for {
                    args.push(self.plan(count, allow_agg)?);
                }
                Ok(Expr::Function {
                    name: "overlay".to_string(),
                    args,
                    ty: SqlType::Text,
                })
            }
            AstExpr::SimilarTo {
                negated,
                expr,
                pattern,
                escape_char,
            } => {
                let mut args = vec![self.plan(expr, allow_agg)?, self.plan(pattern, allow_agg)?];
                if let Some(esc) = escape_char {
                    args.push(self.plan(esc, allow_agg)?);
                }
                Ok(Expr::Function {
                    name: if *negated {
                        "not_similar_to"
                    } else {
                        "similar_to"
                    }
                    .to_string(),
                    args,
                    ty: SqlType::Bool,
                })
            }
            AstExpr::AnyOp {
                left,
                compare_op,
                right,
                ..
            } => self.plan_any_all(left, compare_op.clone(), right, false, allow_agg),
            AstExpr::AllOp {
                left,
                compare_op,
                right,
            } => self.plan_any_all(left, compare_op.clone(), right, true, allow_agg),
            AstExpr::CompoundFieldAccess { root, access_chain } => {
                // Array subscript `arr[1]` (1-based) on an
                // array-text value: catalog key vectors
                // (`conkey[1]`, `indkey[1]`, `indoption[i]`) reach
                // here through the pg_compat catalog-rewrite
                // exemption (constraints4 F7/F8). Lower to the
                // internal `__array_subscript` scalar; every other
                // field-access shape keeps the Unsupported error.
                if access_chain.len() == 1 {
                    if let sast::AccessExpr::Subscript(sast::Subscript::Index { index }) =
                        &access_chain[0]
                    {
                        let base = self.plan(root, allow_agg)?;
                        // Only catalog key-vector columns execute
                        // for real; every other subscript keeps the
                        // Unsupported error (ordinary `x[1]` queries).
                        let is_key_vector = matches!(
                            &base,
                            Expr::Column { name, .. }
                                if matches!(
                                    name.to_ascii_lowercase().as_str(),
                                    "conkey"
                                        | "indkey"
                                        | "indoption"
                                        | "i_indoption"
                                        | "indclass"
                                        | "indcollation"
                                )
                        );
                        if !is_key_vector {
                            return unsupported("field access / subscript expression");
                        }
                        let idx = self.plan(index, allow_agg)?;
                        return Ok(Expr::Function {
                            name: "__array_subscript".to_string(),
                            args: vec![base, idx],
                            ty: SqlType::Long,
                        });
                    }
                }
                unsupported("field access / subscript expression")
            }
            other => unsupported(format!("expression: {other}")),
        }
    }

    fn plan_literal(&mut self, value: &sast::Value) -> Result<Expr> {
        // Stringy literals first (into_string covers every quote style).
        if let Some(text) = value.clone().into_string() {
            return Ok(Expr::Literal(Value::Text(text)));
        }
        match value {
            sast::Value::Number(text, _) => Ok(Expr::Literal(number_literal(text)?)),
            sast::Value::Boolean(b) => Ok(Expr::Literal(Value::Bool(*b))),
            sast::Value::Null => Ok(Expr::Literal(Value::Null)),
            sast::Value::Placeholder(_) => unsupported("parameter placeholders (?)"),
            other => unsupported(format!("literal: {other}")),
        }
    }

    fn plan_typed_string(&mut self, ts: &sast::TypedString) -> Result<Expr> {
        let text = ts
            .value
            .clone()
            .into_string()
            .ok_or_else(|| Error::Unsupported("typed string literal without text".into()))?;
        let target = sql_type_from_data_type(&ts.data_type)?;
        if target == SqlType::Timestamp {
            let ns = parse_timestamp_ns(&text)?;
            return Ok(Expr::Literal(Value::Timestamp(ns)));
        }
        if target == SqlType::Date {
            let ns = parse_date_ns(&text)?;
            return Ok(Expr::Literal(Value::Date(ns)));
        }
        if target == SqlType::TimestampTz {
            let ns = parse_timestamptz_ns(&text, super::super::tz::current_zone())?;
            return Ok(Expr::Literal(Value::TimestampTz(ns)));
        }
        if target == SqlType::Time {
            let ns = parse_time_ns(&text)?;
            return Ok(Expr::Literal(Value::Time(ns)));
        }
        Ok(Expr::Cast {
            expr: Box::new(Expr::Literal(Value::Text(text))),
            target,
        })
    }

    fn plan_identifier(&mut self, ident: &sast::Ident) -> Result<Expr> {
        self.plan_column_ref(None, ident)
    }

    /// Resolve a (possibly qualified) column reference: output aliases
    /// (bare names in alias mode), then this query's columns, then —
    /// for correlated subqueries — an `Unsupported` error, else
    /// `UnknownColumn`.
    fn plan_column_ref(&mut self, qualifier: Option<&str>, ident: &sast::Ident) -> Result<Expr> {
        let name = norm_ident(ident);
        if qualifier.is_none() && self.alias_mode {
            if let Some(expr) = self.aliases.get(&name) {
                return Ok(expr.clone());
            }
            if ident.quote_style.is_none() {
                if let Some((_, expr)) = self
                    .aliases
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(&name))
                {
                    return Ok(expr.clone());
                }
            }
        }
        match resolve_combined(self.columns, qualifier, ident)? {
            Some(idx) => Ok(Expr::Column {
                idx,
                name: self.columns[idx].name.clone(),
                ty: self.columns[idx].ty,
            }),
            None => {
                if outer_has(&self.ctx.outer, qualifier, ident) {
                    unsupported("correlated subqueries")
                } else {
                    Err(Error::UnknownColumn(name))
                }
            }
        }
    }

    /// Plan a nested query with this query's columns as the outer scope
    /// (correlated references are rejected during planning).
    pub(super) fn plan_subquery(&mut self, query: &sast::Query) -> Result<QueryPlan> {
        let inner_ctx = self.ctx.with_outer(self.columns);
        plan_query(self.engine, query, &inner_ctx)
    }

    /// Plan `left <compare_op> ANY/ALL(right)` for every comparison
    /// operator. Literal-array right sides were already folded to
    /// OR/AND/IN trees by pg_compat; here the right side is either a
    /// subquery (materialised once by the executor) or an
    /// array-valued expression (evaluated through the
    /// `pg_any_all_array` scalar, which parses the array-as-text
    /// representation array columns/constructors produce).
    fn plan_any_all(
        &mut self,
        left_ast: &AstExpr,
        compare_op: sast::BinaryOperator,
        right_ast: &AstExpr,
        all: bool,
        allow_agg: bool,
    ) -> Result<Expr> {
        let (op, op_text): (BinaryOp, &'static str) = match compare_op {
            sast::BinaryOperator::Eq => (BinaryOp::Eq, "="),
            sast::BinaryOperator::NotEq => (BinaryOp::NotEq, "<>"),
            sast::BinaryOperator::Lt => (BinaryOp::Lt, "<"),
            sast::BinaryOperator::LtEq => (BinaryOp::LtEq, "<="),
            sast::BinaryOperator::Gt => (BinaryOp::Gt, ">"),
            sast::BinaryOperator::GtEq => (BinaryOp::GtEq, ">="),
            other => return unsupported(format!("ANY/ALL with operator {other:?}")),
        };
        let left = self.plan(left_ast, allow_agg)?;
        fn unwrap_subquery(e: &AstExpr) -> Option<&sast::Query> {
            match e {
                AstExpr::Subquery(q) => Some(q),
                AstExpr::Nested(inner) => unwrap_subquery(inner),
                _ => None,
            }
        }
        if let Some(subquery) = unwrap_subquery(right_ast) {
            let qp = self.plan_subquery(subquery)?;
            let tys = qp.output_types();
            if tys.len() != 1 {
                return type_error(format!(
                    "ANY/ALL subquery must return exactly one column, got {}",
                    tys.len()
                ));
            }
            if !comparable(left.ty(), tys[0]) && !is_textish(tys[0]) && tys[0] != SqlType::Null {
                return type_error(format!(
                    "ANY/ALL subquery column of type {} is not comparable with {}",
                    tys[0],
                    left.ty()
                ));
            }
            return Ok(Expr::AnyAllSubquery {
                expr: Box::new(left),
                op,
                all,
                plan: Box::new(qp),
                elem_ty: tys[0],
            });
        }
        let r = self.plan(right_ast, allow_agg)?;
        if is_textish(r.ty()) || comparable(left.ty(), r.ty()) {
            if !all && op == BinaryOp::Eq {
                // Legacy fast path (catalog stubs).
                return Ok(Expr::Function {
                    name: "pg_any_array_eq".to_string(),
                    args: vec![left, r],
                    ty: SqlType::Bool,
                });
            }
            Ok(Expr::Function {
                name: "pg_any_all_array".to_string(),
                args: vec![
                    left,
                    r,
                    Expr::Literal(Value::Text(op_text.to_string())),
                    Expr::Literal(Value::Long(if all { 1 } else { 0 })),
                ],
                ty: SqlType::Bool,
            })
        } else {
            unsupported(format!("expression: {op_text} ANY/ALL(...)"))
        }
    }

    fn plan_is_distinct(
        &mut self,
        left_ast: &AstExpr,
        right_ast: &AstExpr,
        negated: bool,
        allow_agg: bool,
    ) -> Result<Expr> {
        let left = self.plan(left_ast, allow_agg)?;
        let right = self.plan(right_ast, allow_agg)?;
        let (left, right) = coerce_comparison_pair(left, right)?;
        if !comparable(left.ty(), right.ty()) {
            return type_error(format!(
                "cannot compare {} with {} for IS DISTINCT FROM",
                left.ty(),
                right.ty()
            ));
        }
        Ok(Expr::IsDistinctFrom {
            left: Box::new(left),
            right: Box::new(right),
            negated,
        })
    }

    fn plan_unary(
        &mut self,
        op: sast::UnaryOperator,
        expr: &AstExpr,
        allow_agg: bool,
    ) -> Result<Expr> {
        let inner = self.plan(expr, allow_agg)?;
        let (mapped, ty) = match op {
            sast::UnaryOperator::Minus => {
                if inner.ty() == SqlType::Interval {
                    return Ok(Expr::Unary {
                        op: UnaryOp::Minus,
                        expr: Box::new(inner),
                        ty: SqlType::Interval,
                    });
                }
                require_numeric(inner.ty(), "unary -")?;
                // PG promotes smallint/integer operands to integer
                // for unary minus (so `-x` of the smallest smallint
                // value is 32768, not an overflow).
                let ty = match inner.ty() {
                    SqlType::Short | SqlType::Int => SqlType::Int,
                    t => t,
                };
                (UnaryOp::Minus, ty)
            }
            sast::UnaryOperator::Plus => {
                if inner.ty() == SqlType::Interval {
                    return Ok(Expr::Unary {
                        op: UnaryOp::Plus,
                        expr: Box::new(inner),
                        ty: SqlType::Interval,
                    });
                }
                require_numeric(inner.ty(), "unary +")?;
                (UnaryOp::Plus, inner.ty())
            }
            sast::UnaryOperator::Not | sast::UnaryOperator::BangNot => {
                require_bool(inner.ty(), "NOT")?;
                (UnaryOp::Not, SqlType::Bool)
            }
            other => return unsupported(format!("unary operator {other}")),
        };
        Ok(Expr::Unary {
            op: mapped,
            expr: Box::new(inner),
            ty,
        })
    }

    /// Plan a flat AND/OR chain iteratively (Finding 8): operands
    /// along the left spine are collected without recursion and each
    /// is planned at the same depth, so a chain of hundreds of
    /// predicates neither overflows the stack nor counts against
    /// the nesting-depth limit. The rebuilt tree keeps the usual
    /// left-leaning shape (evaluators flatten it the same way).
    fn plan_and_or(
        &mut self,
        is_and: bool,
        left_ast: &AstExpr,
        right_ast: &AstExpr,
        allow_agg: bool,
    ) -> Result<Expr> {
        let mapped = if is_and { BinaryOp::And } else { BinaryOp::Or };
        let same = |op: &sast::BinaryOperator| {
            (is_and && matches!(op, sast::BinaryOperator::And))
                || (!is_and && matches!(op, sast::BinaryOperator::Or))
        };
        let mut operands: Vec<&AstExpr> = Vec::new();
        let mut cur = left_ast;
        loop {
            match cur {
                AstExpr::BinaryOp { left, op, right } if same(op) => {
                    operands.push(right.as_ref());
                    cur = left.as_ref();
                }
                AstExpr::Nested(inner) => match inner.as_ref() {
                    AstExpr::BinaryOp { op, .. } if same(op) => {
                        cur = inner.as_ref();
                    }
                    _ => break,
                },
                _ => break,
            }
        }
        operands.push(cur);
        operands.reverse();
        operands.push(right_ast);
        let mut iter = operands.into_iter();
        let Some(first) = iter.next() else {
            return unsupported("empty AND/OR chain");
        };
        let mut acc = self.plan(first, allow_agg)?;
        require_bool(acc.ty(), "AND/OR")?;
        for operand in iter {
            let planned = self.plan(operand, allow_agg)?;
            require_bool(planned.ty(), "AND/OR")?;
            acc = Expr::Binary {
                op: mapped,
                left: Box::new(acc),
                right: Box::new(planned),
                ty: SqlType::Bool,
            };
        }
        Ok(acc)
    }

    /// Compare two row constructors (`ROW(a,b)` or `(a,b)`) with
    /// PostgreSQL semantics. Expanded into scalar comparisons with
    /// three-valued logic so NULLs behave exactly like the equivalent
    /// AND/OR expression, e.g. `(a,b) < (c,d)` becomes
    /// `a<c OR (a=c AND b<d)`, and `<>` becomes `NOT (a=c AND b=d)`.
    fn plan_row_comparison(
        &mut self,
        op: &sast::BinaryOperator,
        left_ast: &AstExpr,
        right_ast: &AstExpr,
        allow_agg: bool,
    ) -> Result<Option<Expr>> {
        fn row_items(ast: &AstExpr) -> Option<Vec<&AstExpr>> {
            match ast {
                AstExpr::Tuple(items) => Some(items.iter().collect()),
                AstExpr::Function(f) if f.name.to_string().eq_ignore_ascii_case("row") => {
                    match &f.args {
                        sast::FunctionArguments::List(list) => Some(
                            list.args
                                .iter()
                                .filter_map(|a| match a {
                                    sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                                        Some(e)
                                    }
                                    _ => None,
                                })
                                .collect(),
                        ),
                        _ => None,
                    }
                }
                _ => None,
            }
        }
        let (Some(l), Some(r)) = (row_items(left_ast), row_items(right_ast)) else {
            return Ok(None);
        };
        if l.len() != r.len() {
            return type_error(format!(
                "cannot compare rows of different lengths ({} vs {})",
                l.len(),
                r.len()
            ));
        }
        if l.is_empty() {
            return Err(Error::Unsupported("empty ROW comparison".into()));
        }
        let op_kind = match op {
            sast::BinaryOperator::Eq => BinaryOp::Eq,
            sast::BinaryOperator::NotEq => BinaryOp::NotEq,
            sast::BinaryOperator::Lt => BinaryOp::Lt,
            sast::BinaryOperator::LtEq => BinaryOp::LtEq,
            sast::BinaryOperator::Gt => BinaryOp::Gt,
            sast::BinaryOperator::GtEq => BinaryOp::GtEq,
            _ => return Ok(None),
        };
        let mut pairs = Vec::with_capacity(l.len());
        for (a, b) in l.iter().zip(r.iter()) {
            let left = self.plan(a, allow_agg)?;
            let right = self.plan(b, allow_agg)?;
            if !comparable(left.ty(), right.ty()) {
                return type_error(format!(
                    "cannot compare {} with {} in ROW",
                    left.ty(),
                    right.ty()
                ));
            }
            pairs.push((left, right));
        }
        let cmp = |l: Expr, r: Expr, op: BinaryOp| Expr::Binary {
            op,
            left: Box::new(l),
            right: Box::new(r),
            ty: SqlType::Bool,
        };
        let and = |a: Expr, b: Expr| Expr::Binary {
            op: BinaryOp::And,
            left: Box::new(a),
            right: Box::new(b),
            ty: SqlType::Bool,
        };
        let or = |a: Expr, b: Expr| Expr::Binary {
            op: BinaryOp::Or,
            left: Box::new(a),
            right: Box::new(b),
            ty: SqlType::Bool,
        };
        let result = if op_kind == BinaryOp::Eq || op_kind == BinaryOp::NotEq {
            let mut acc = cmp(pairs[0].0.clone(), pairs[0].1.clone(), BinaryOp::Eq);
            for (a, b) in pairs.iter().skip(1) {
                acc = and(acc, cmp(a.clone(), b.clone(), BinaryOp::Eq));
            }
            if op_kind == BinaryOp::NotEq {
                Expr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(acc),
                    ty: SqlType::Bool,
                }
            } else {
                acc
            }
        } else {
            // Lexicographic: earlier equal fields defer to later ones.
            // PostgreSQL compares the first field *strictly* for <= / >=:
            // `a <= c` is `(a < c) OR (a = c AND b <= d)`. Using the
            // non-strict operator on the first pair would decide the whole
            // comparison as soon as the leading fields are equal.
            let first_op = match op_kind {
                BinaryOp::LtEq => BinaryOp::Lt,
                BinaryOp::GtEq => BinaryOp::Gt,
                other => other,
            };
            let mut acc = cmp(pairs[0].0.clone(), pairs[0].1.clone(), first_op);
            let mut prefix = cmp(pairs[0].0.clone(), pairs[0].1.clone(), BinaryOp::Eq);
            for (a, b) in pairs.iter().skip(1) {
                let tail = and(prefix.clone(), cmp(a.clone(), b.clone(), op_kind));
                acc = or(acc, tail);
                prefix = and(prefix, cmp(a.clone(), b.clone(), BinaryOp::Eq));
            }
            acc
        };
        Ok(Some(result))
    }

    fn plan_binary(
        &mut self,
        op: &sast::BinaryOperator,
        left_ast: &AstExpr,
        right_ast: &AstExpr,
        allow_agg: bool,
    ) -> Result<Expr> {
        use sast::BinaryOperator as B;
        if matches!(op, B::And | B::Or) {
            let is_and = matches!(op, B::And);
            return self.plan_and_or(is_and, left_ast, right_ast, allow_agg);
        }
        if let Some(row) = self.plan_row_comparison(op, left_ast, right_ast, allow_agg)? {
            return Ok(row);
        }
        // PostgreSQL regex / LIKE operator spellings (also produced for
        // `OPERATOR(pg_catalog.~)` etc. by sqlparser's PG custom-operator
        // parsing): lower directly to scalar functions / LIKE planning.
        {
            // `OPERATOR(pg_catalog.~)` parses as PGCustomBinaryOperator;
            // its Display form is `OPERATOR(pg_catalog.~)`, so unwrap the
            // OPERATOR(...) wrapper before stripping the qualifier.
            let op_str = op.to_string();
            let op_trim = op_str.trim();
            let op_inner = op_trim
                .strip_prefix("OPERATOR(")
                .map(|s| s.trim_end_matches(')').trim())
                .unwrap_or(op_trim);
            // Strip a schema qualifier (`pg_catalog.~` from OPERATOR(...)).
            let op_key = op_inner.rsplit('.').next().unwrap_or(op_inner).trim();
            let regex_name = match op_key {
                "~" => Some("regex_match"),
                "~*" => Some("regex_match_ci"),
                "!~" => Some("regex_not_match"),
                "!~*" => Some("regex_not_match_ci"),
                _ => None,
            };
            if let Some(fname) = regex_name {
                let left = self.plan(left_ast, allow_agg)?;
                let right = self.plan(right_ast, allow_agg)?;
                if !is_textish(left.ty()) || !is_textish(right.ty()) {
                    return type_error(format!(
                        "regex operator {op_key} requires text operands, got {} and {}",
                        left.ty(),
                        right.ty()
                    ));
                }
                return Ok(Expr::Function {
                    name: fname.to_string(),
                    args: vec![left, right],
                    ty: SqlType::Bool,
                });
            }
            let like_spec = match op_key {
                "~~" => Some((false, false)),
                "~~*" => Some((true, false)),
                "!~~" => Some((false, true)),
                "!~~*" => Some((true, true)),
                _ => None,
            };
            if let Some((ci, neg)) = like_spec {
                return self.plan_like(ci, neg, false, None, left_ast, right_ast, allow_agg);
            }
            // jsonb existence (`?`/`?|`/`?&`, rewritten by the
            // pre-parse rewrite to OPERATOR(pg_catalog.?) /
            // sentinels @@@ (any) and @@@@ (all) that sqlparser
            // tokenises), containment (`@>`/`<@`) and path
            // (`#>`/`#>>`) operators.
            let json_op = match op_key {
                "?" => Some("__json_exists"),
                "?|" | "@@@" => Some("__json_exists_any"),
                "?&" | "@@@@" => Some("__json_exists_all"),
                "@>" => Some("__json_contains"),
                "<@" => Some("__json_contains"),
                "#>" => Some("__json_get_path"),
                "#>>" => Some("__json_get_path_text"),
                _ => None,
            };
            if let Some(fname) = json_op {
                let left = self.plan(left_ast, allow_agg)?;
                // PostgreSQL defines these operators only for jsonb;
                // the plain `json` type has no such operators (42883).
                if left.ty() == SqlType::Json {
                    let display = match op_key {
                        "@@@" => "?|",
                        "@@@@" => "?&",
                        other => other,
                    };
                    return Err(Error::TypeError(format!(
                        "operator does not exist: {display} json"
                    )));
                }
                let right = self.plan(right_ast, allow_agg)?;
                let swap = op_key == "<@";
                let ty = match fname {
                    "__json_get_path" => SqlType::Json,
                    "__json_get_path_text" => SqlType::Text,
                    _ => SqlType::Bool,
                };
                return Ok(Expr::Function {
                    name: fname.to_string(),
                    args: if swap {
                        vec![right, left]
                    } else {
                        vec![left, right]
                    },
                    ty,
                });
            }
        }
        let mapped = match op {
            B::Plus => BinaryOp::Plus,
            B::Minus => BinaryOp::Minus,
            B::Multiply => BinaryOp::Multiply,
            B::Divide => BinaryOp::Divide,
            B::Modulo => BinaryOp::Modulo,
            B::StringConcat => BinaryOp::StringConcat,
            B::Eq => BinaryOp::Eq,
            B::NotEq => BinaryOp::NotEq,
            B::Lt => BinaryOp::Lt,
            B::LtEq => BinaryOp::LtEq,
            B::Gt => BinaryOp::Gt,
            B::GtEq => BinaryOp::GtEq,
            B::And => BinaryOp::And,
            B::Or => BinaryOp::Or,
            // Integer bitwise ops (pgjdbc getIndexInfo reads
            // `indoption[i] & 1` for ASC_OR_DESC): internal scalars.
            B::BitwiseAnd | B::BitwiseOr => {
                let left = self.plan(left_ast, allow_agg)?;
                let right = self.plan(right_ast, allow_agg)?;
                for (side, ty) in [("left", left.ty()), ("right", right.ty())] {
                    if !matches!(
                        ty,
                        SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null
                    ) {
                        return type_error(format!(
                            "bitwise operator requires integer operands ({side} is {ty})"
                        ));
                    }
                }
                return Ok(Expr::Function {
                    name: if matches!(op, B::BitwiseAnd) {
                        "__bitwise_and"
                    } else {
                        "__bitwise_or"
                    }
                    .to_string(),
                    args: vec![left, right],
                    ty: SqlType::Long,
                });
            }
            // `a ^ b`: PGExp in the Postgres dialect, BitwiseXor in the
            // generic dialect — either way it means exponentiation here.
            B::PGExp | B::BitwiseXor => {
                // Map `a ^ b` onto the `power` scalar function.
                let left = self.plan(left_ast, allow_agg)?;
                let right = self.plan(right_ast, allow_agg)?;
                require_numeric(left.ty(), "power")?;
                require_numeric(right.ty(), "power")?;
                return Ok(Expr::Function {
                    name: "power".to_string(),
                    args: vec![left, right],
                    ty: SqlType::Float,
                });
            }
            // JSON extraction: `json -> key` returns json, `->>` returns
            // text. The right operand may be a string key or an integer
            // array index; the evaluator picks the right path step.
            B::Arrow | B::LongArrow => {
                let is_text = *op == B::LongArrow;
                let left = self.plan(left_ast, allow_agg)?;
                let right = self.plan(right_ast, allow_agg)?;
                return Ok(Expr::Function {
                    name: if is_text {
                        "__json_get_text".to_string()
                    } else {
                        "__json_get".to_string()
                    },
                    args: vec![left, right],
                    ty: if is_text {
                        SqlType::Text
                    } else {
                        SqlType::Json
                    },
                });
            }
            other => return unsupported(format!("binary operator {other}")),
        };
        // INTERVAL literals have a real expression type now. The old
        // nanosecond-LONG fold is kept for the proven fast path
        // (plain TIMESTAMP ± fixed-length interval, where partition
        // pruning and the typed kernels expect a Long operand);
        // everything else (calendar months, TIMESTAMPTZ/DATE/TIME
        // operands, interval op interval) plans generically through
        // `arith_result` and the scalar evaluator.
        if matches!(mapped, BinaryOp::Plus | BinaryOp::Minus) {
            let left_full = super::super::pg_compat::interval_literal_full(left_ast);
            let right_full = super::super::pg_compat::interval_literal_full(right_ast);
            let left_ns = super::super::pg_compat::interval_literal_ns(left_ast);
            let right_ns = super::super::pg_compat::interval_literal_ns(right_ast);
            let fixed_ns = match (left_ns, right_ns) {
                (Some(ns), None) if left_full.is_none_or(|iv| iv.months == 0) => Some(ns),
                (None, Some(ns)) if right_full.is_none_or(|iv| iv.months == 0) => Some(ns),
                _ => None,
            };
            if let Some(ns) = fixed_ns {
                let interval_on_left = left_full.is_some();
                let other = if interval_on_left {
                    self.plan(right_ast, allow_agg)?
                } else {
                    self.plan(left_ast, allow_agg)?
                };
                if other.ty() == SqlType::Timestamp
                    && !(interval_on_left && mapped == BinaryOp::Minus)
                {
                    let folded = Expr::Literal(Value::Long(ns));
                    let (left, right) = if interval_on_left {
                        (folded, other)
                    } else {
                        (other, folded)
                    };
                    return Ok(Expr::Binary {
                        op: mapped,
                        left: Box::new(left),
                        right: Box::new(right),
                        ty: SqlType::Timestamp,
                    });
                }
                if other.ty() == SqlType::Timestamp && interval_on_left {
                    return type_error("operator is not defined for interval and timestamp");
                }
                // Non-timestamp calendar operand: fall through to the
                // generic interval-typed planning below.
            }
        }
        let left = self.plan(left_ast, allow_agg)?;
        let right = self.plan(right_ast, allow_agg)?;
        // Unknown-typed text literals coerce to the other side's
        // numeric/bool type (psql passes oids as quoted literals).
        let (left, right) = if matches!(
            mapped,
            BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
        ) {
            coerce_comparison_pair(left, right)?
        } else {
            (left, right)
        };
        // H5: `||` with an array operand is array concatenation /
        // append / prepend in PostgreSQL, not text concatenation.
        if mapped == BinaryOp::StringConcat {
            if let Some(array_expr) = plan_array_concat_op(left.clone(), right.clone())? {
                return Ok(array_expr);
            }
        }
        // N5: the general `fold_float_constants` pass (applied by
        // `plan` after this node is built) folds constant numeric
        // operands of float/real operators to float8.
        let ty = match mapped {
            BinaryOp::And | BinaryOp::Or => {
                require_bool(left.ty(), "AND/OR")?;
                require_bool(right.ty(), "AND/OR")?;
                SqlType::Bool
            }
            BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq => {
                if !comparable(left.ty(), right.ty()) {
                    return type_error(format!("cannot compare {} with {}", left.ty(), right.ty()));
                }
                SqlType::Bool
            }
            BinaryOp::StringConcat => SqlType::Text,
            _ => arith_result(mapped, left.ty(), right.ty())?,
        };
        Ok(Expr::Binary {
            op: mapped,
            left: Box::new(left),
            right: Box::new(right),
            ty,
        })
    }

    /// `e IS [NOT] TRUE/FALSE` lowered to null-safe boolean algebra:
    /// `IS TRUE` is `(e IS NOT NULL) AND (e = TRUE)`, etc.
    fn plan_is_bool(
        &mut self,
        ast: &AstExpr,
        allow_agg: bool,
        target: bool,
        positive: bool,
    ) -> Result<Expr> {
        let inner = self.plan(ast, allow_agg)?;
        require_bool(inner.ty(), "IS TRUE/FALSE")?;
        let not_null = Expr::IsNull {
            expr: Box::new(inner.clone()),
            negated: true,
        };
        let eq = Expr::Binary {
            op: BinaryOp::Eq,
            left: Box::new(inner),
            right: Box::new(Expr::Literal(Value::Bool(target))),
            ty: SqlType::Bool,
        };
        let both = Expr::Binary {
            op: BinaryOp::And,
            left: Box::new(not_null),
            right: Box::new(eq),
            ty: SqlType::Bool,
        };
        if positive {
            Ok(both)
        } else {
            Ok(Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(both),
                ty: SqlType::Bool,
            })
        }
    }

    fn plan_like(
        &mut self,
        case_insensitive: bool,
        negated: bool,
        any: bool,
        escape_ast: Option<&AstExpr>,
        expr_ast: &AstExpr,
        pattern_ast: &AstExpr,
        allow_agg: bool,
    ) -> Result<Expr> {
        if any {
            return unsupported("LIKE ANY");
        }
        let value = self.plan(expr_ast, allow_agg)?;
        let pattern = self.plan(pattern_ast, allow_agg)?;
        if !is_textish(value.ty()) {
            return type_error(format!("LIKE requires a text operand, got {}", value.ty()));
        }
        if !is_textish(pattern.ty()) {
            return type_error(format!("LIKE pattern must be text, got {}", pattern.ty()));
        }
        if let Some(escape) = escape_ast {
            // ESCAPE is lowered to a scalar function so the existing
            // evaluator need not change (shared exec code).
            let esc = self.plan(escape, allow_agg)?;
            if !is_textish(esc.ty()) && esc.ty() != SqlType::Null {
                return type_error("LIKE ESCAPE must be a single-character text value");
            }
            let name = if case_insensitive {
                "ilike_escape"
            } else {
                "like_escape"
            }
            .to_string();
            let matched = Expr::Function {
                name,
                args: vec![value, pattern, esc],
                ty: SqlType::Bool,
            };
            return Ok(if negated {
                Expr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(matched),
                    ty: SqlType::Bool,
                }
            } else {
                matched
            });
        }
        Ok(Expr::Like {
            expr: Box::new(value),
            pattern: Box::new(pattern),
            negated,
            case_insensitive,
        })
    }

    fn plan_ceil_floor(
        &mut self,
        name: &str,
        expr_ast: &AstExpr,
        field: &sast::CeilFloorKind,
        allow_agg: bool,
    ) -> Result<Expr> {
        match field {
            // `floor(x, 0)` scale form is just `floor(x)`; other scales
            // are not supported.
            sast::CeilFloorKind::Scale(v) => {
                let scale_zero = matches!(&v.value, sast::Value::Number(n, _) if n == "0");
                if !scale_zero {
                    return unsupported(format!("{name} scale argument"));
                }
            }
            // A plain `floor(x)` call arrives as DateTimeField(NoDateTime).
            sast::CeilFloorKind::DateTimeField(sast::DateTimeField::NoDateTime) => {}
            sast::CeilFloorKind::DateTimeField(_) => {
                return unsupported(format!("{name}(... TO ...) datetime form"))
            }
        }
        let arg = self.plan(expr_ast, allow_agg)?;
        require_numeric(arg.ty(), name)?;
        let ty = match arg.ty() {
            // N5: decimal literals are numeric; PG's floor/ceil(numeric)
            // return numeric and the runtime keeps the exact value.
            SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
            // PG: floor/ceil(int|real|float) return float8.
            _ => SqlType::Float,
        };
        Ok(Expr::Function {
            name: name.to_string(),
            args: vec![arg],
            ty,
        })
    }

    fn plan_case(
        &mut self,
        operand_ast: Option<&AstExpr>,
        conditions: &[sast::CaseWhen],
        else_ast: Option<&AstExpr>,
        allow_agg: bool,
    ) -> Result<Expr> {
        let operand = match operand_ast {
            Some(ast) => Some(Box::new(self.plan(ast, allow_agg)?)),
            None => None,
        };
        let mut whens = Vec::with_capacity(conditions.len());
        let mut result_tys = Vec::new();
        for when in conditions {
            let cond = self.plan(&when.condition, allow_agg)?;
            let cond = match &operand {
                Some(op) => coerce_text_literal(cond, op.ty())?,
                None => cond,
            };
            let res = self.plan(&when.result, allow_agg)?;
            if let Some(op) = &operand {
                if !comparable(op.ty(), cond.ty()) {
                    return type_error(format!(
                        "CASE operand of type {} cannot be compared with WHEN value of type {}",
                        op.ty(),
                        cond.ty()
                    ));
                }
            } else {
                require_bool(cond.ty(), "CASE WHEN")?;
            }
            result_tys.push(res.ty());
            whens.push((cond, res));
        }
        let else_result = match else_ast {
            Some(ast) => {
                let planned = self.plan(ast, allow_agg)?;
                result_tys.push(planned.ty());
                Some(Box::new(planned))
            }
            None => None,
        };
        let ty = unify_types(&result_tys)?;
        Ok(Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        })
    }

    /// Plan the extension aggregates defined in `sql::ext_agg`. They are
    /// collecting aggregates: the two operands (where present) stay on
    /// the `AggregateDef` just like the financial kernels, so the generic
    /// executor can evaluate them beside the primary argument.
    pub(super) fn plan_ext_aggregate(
        &mut self,
        func: ExtAggFunc,
        arg_asts: &[sast::FunctionArg],
        distinct: bool,
        filter: &Option<Expr>,
        order_by: Vec<AggregateOrder>,
    ) -> Result<Expr> {
        let name = func.as_str();
        let is_json = matches!(
            func,
            ExtAggFunc::JsonAgg
                | ExtAggFunc::JsonbAgg
                | ExtAggFunc::JsonObjectAgg
                | ExtAggFunc::JsonbObjectAgg
        );
        if distinct && !is_json {
            return unsupported(format!("{name} (DISTINCT ...)"));
        }
        let expr_arg = |planner: &mut Self, ast: &sast::FunctionArg| -> Result<Expr> {
            match ast {
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                    planner.plan(e, false)
                }
                _ => type_error(format!("{name} expects expression arguments")),
            }
        };
        if arg_asts.len() != func.argc() {
            return type_error(format!(
                "{name} expects exactly {} argument(s)",
                func.argc()
            ));
        }
        // A FILTER (WHERE p) rejects a row exactly like a NULL first
        // argument; all extension states skip NULL first arguments, so the
        // row is discarded before the second operand is ever inspected.
        // JSON aggregates keep real NULL inputs as JSON `null`, so a FILTER
        // cannot be folded into the value argument with the CASE rewrite.
        // Instead its boolean is a trailing planned argument the state checks.
        let first = if is_json {
            expr_arg(self, &arg_asts[0])?
        } else {
            wrap_filter_arg(filter, expr_arg(self, &arg_asts[0])?)
        };
        let second = if func.argc() == 2 {
            let key = expr_arg(self, &arg_asts[1])?;
            // max_by/min_by keep a genuine NULL value at the
            // extremal key (issue #293), so the FILTER CASE-wrap on
            // the value alone can no longer reject filtered rows
            // (they arrive as NULL values).  Wrapping the key too
            // makes a rejected row carry a NULL key, which never
            // wins; a genuine NULL value with a passing filter
            // keeps its key and still competes.
            if matches!(func, ExtAggFunc::MaxBy | ExtAggFunc::MinBy) {
                Some(wrap_filter_arg(filter, key))
            } else {
                Some(key)
            }
        } else {
            None
        };
        let ty = match func {
            ExtAggFunc::BoolAnd | ExtAggFunc::BoolOr => {
                require_bool(first.ty(), name)?;
                SqlType::Bool
            }
            ExtAggFunc::CountIf => {
                require_bool(first.ty(), name)?;
                // count_if(cond) is planned as count(CASE WHEN cond THEN 1 END):
                // the CASE yields NULL for false/NULL conditions, so the
                // ordinary COUNT kernel counts exactly the true rows in
                // every execution mode (plain, GROUP BY, SAMPLE BY, parallel).
                let case = Expr::Case {
                    operand: None,
                    whens: vec![(first, Expr::Literal(Value::Long(1)))],
                    else_result: None,
                    ty: SqlType::Long,
                };
                return Ok(self.register_aggregate(AggregateDef {
                    func: AggFunc::Count,
                    arg: Some(case),
                    extra_args: Vec::new(),
                    delim: None,
                    order_by: Vec::new(),
                    distinct: false,
                    star: false,
                    ty: SqlType::Long,
                }));
            }
            ExtAggFunc::MaxBy | ExtAggFunc::MinBy => first.ty(),
            ExtAggFunc::Mode => first.ty(),
            ExtAggFunc::Product => {
                require_numeric(first.ty(), name)?;
                // Product grows much faster than sum: keep integer inputs
                // exact instead of truncating an overflowing bigint result.
                if matches!(
                    first.ty(),
                    SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null
                ) {
                    SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED)
                } else {
                    first.ty()
                }
            }
            ExtAggFunc::Twap => {
                // `twap(ts, px)`: first operand is the timestamp,
                // second the (numeric) price.
                let price = second.as_ref().expect("twap has two arguments");
                require_numeric(price.ty(), name)?;
                if !matches!(first.ty(), SqlType::Timestamp | SqlType::Long) {
                    return type_error(format!(
                        "twap requires a timestamp first argument, got {}",
                        first.ty()
                    ));
                }
                avg_result_ty(price.ty())
            }
            ExtAggFunc::RegrSlope
            | ExtAggFunc::RegrIntercept
            | ExtAggFunc::RegrCount
            | ExtAggFunc::RegrAvgx
            | ExtAggFunc::RegrAvgy
            | ExtAggFunc::RegrSxx
            | ExtAggFunc::RegrSyy
            | ExtAggFunc::RegrSxy
            | ExtAggFunc::RegrR2 => {
                let y = &first;
                let x = second.as_ref().expect("regr has two arguments");
                require_numeric(y.ty(), name)?;
                require_numeric(x.ty(), name)?;
                if func == ExtAggFunc::RegrCount {
                    SqlType::Long
                } else {
                    SqlType::Float
                }
            }
            ExtAggFunc::Skewness | ExtAggFunc::Kurtosis => {
                require_numeric(first.ty(), name)?;
                SqlType::Float
            }
            ExtAggFunc::BitAnd | ExtAggFunc::BitOr => {
                if !first.ty().is_integer() {
                    return type_error(format!("{name} requires an integer argument"));
                }
                first.ty()
            }
            ExtAggFunc::JsonAgg | ExtAggFunc::JsonObjectAgg => SqlType::Json,
            ExtAggFunc::JsonbAgg | ExtAggFunc::JsonbObjectAgg => SqlType::Jsonb,
        };
        let mut extra: Vec<Expr> = second.into_iter().collect();
        if is_json {
            extra.push(filter.clone().unwrap_or(Expr::Literal(Value::Bool(true))));
        }
        Ok(self.register_aggregate(AggregateDef {
            func: AggFunc::Ext(func),
            arg: Some(first),
            extra_args: extra,
            delim: None,
            order_by,
            distinct,
            star: false,
            ty,
        }))
    }

    /// Plan the ordered-set (`percentile_*... WITHIN GROUP`) and
    /// two-operand weighted aggregates. Both keep their extra operands
    /// on the `AggregateDef` so the executor can evaluate them beside
    /// the primary argument.
    pub(super) fn plan_financial_aggregate(
        &mut self,
        func: AggFunc,
        arg_asts: &[sast::FunctionArg],
        within: &[sast::OrderByExpr],
        filter: Option<Expr>,
    ) -> Result<Expr> {
        let expr_arg = |planner: &mut Self, ast: &sast::FunctionArg| -> Result<Expr> {
            match ast {
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                    planner.plan(e, false)
                }
                _ => type_error(format!("{} expects expression arguments", func.as_str())),
            }
        };
        if func.is_ordered_set() {
            if arg_asts.len() != 1 {
                return type_error(format!("{} expects exactly one argument", func.as_str()));
            }
            if within.len() != 1 {
                return unsupported(format!(
                    "{} requires exactly one WITHIN GROUP (ORDER BY ...) expression",
                    func.as_str()
                ));
            }
            let ob = &within[0];
            if !matches!(ob.options.sort, None | Some(sast::OrderBySort::Asc)) {
                return unsupported(format!(
                    "{} WITHIN GROUP (ORDER BY ... DESC)",
                    func.as_str()
                ));
            }
            if ob.with_fill.is_some() {
                return unsupported("WITHIN GROUP ORDER BY ... WITH FILL");
            }
            let fraction = expr_arg(self, &arg_asts[0])?;
            require_numeric(fraction.ty(), "percentile fraction")?;
            // Reject an out-of-range literal at planning time; a
            // column-valued fraction is checked per group at finalize.
            if let Expr::Literal(v) = &fraction {
                let p = match v {
                    Value::Float(x) => Some(*x),
                    Value::Long(x) => Some(*x as f64),
                    Value::Numeric(d) => Some(d.to_f64()),
                    _ => None,
                };
                if p.is_some_and(|p| !(0.0..=1.0).contains(&p)) {
                    return Err(Error::TypeError(
                        "percentile fraction must be between 0 and 1".into(),
                    ));
                }
            }
            let value = self.plan(&ob.expr, false)?;
            let value = wrap_filter_arg(&filter, value);
            let ty = match func {
                AggFunc::PercentileCont => {
                    // PostgreSQL interpolates temporal/interval inputs
                    // in their own type (date promotes to timestamp).
                    match value.ty() {
                        SqlType::Numeric(_) => {
                            SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED)
                        }
                        SqlType::TimestampTz
                        | SqlType::Timestamp
                        | SqlType::Interval
                        | SqlType::Time => value.ty(),
                        SqlType::Date => SqlType::Timestamp,
                        _ => SqlType::Float,
                    }
                }
                _ => value.ty(),
            };
            return Ok(self.register_aggregate(AggregateDef {
                func,
                arg: Some(value),
                extra_args: vec![fraction],
                delim: None,
                order_by: Vec::new(),
                distinct: false,
                star: false,
                ty,
            }));
        }
        if !within.is_empty() {
            return unsupported(format!("WITHIN GROUP with {}", func.as_str()));
        }
        if func.is_moment() {
            if arg_asts.len() != 2 {
                return type_error(format!("{} expects exactly two arguments", func.as_str()));
            }
            let x = expr_arg(self, &arg_asts[0])?;
            let y = expr_arg(self, &arg_asts[1])?;
            require_numeric(x.ty(), func.as_str())?;
            require_numeric(y.ty(), func.as_str())?;
            let x = wrap_filter_arg(&filter, x);
            let y = wrap_filter_arg(&filter, y);
            return Ok(self.register_aggregate(AggregateDef {
                func,
                arg: Some(x),
                extra_args: vec![y],
                delim: None,
                order_by: Vec::new(),
                distinct: false,
                star: false,
                ty: SqlType::Float,
            }));
        }
        if arg_asts.len() != 2 {
            return type_error(format!("{} expects exactly two arguments", func.as_str()));
        }
        let first = expr_arg(self, &arg_asts[0])?;
        let second = expr_arg(self, &arg_asts[1])?;
        require_numeric(first.ty(), func.as_str())?;
        require_numeric(second.ty(), func.as_str())?;
        let ty = if matches!(first.ty(), SqlType::Numeric(_))
            || matches!(second.ty(), SqlType::Numeric(_))
        {
            SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED)
        } else {
            SqlType::Float
        };
        // `wavg(weight, value)` and `weighted_sum(weight, value)` keep the
        // first operand as the weight. `vwap(price, size)` is the finance
        // convention `sum(price*size)/sum(size)`, so the *second* operand
        // is the weight: swap them into the accumulator's (weight, value)
        // argument order. This makes vwap(px, qty) equal
        // sum(px*qty)/sum(qty) exactly.
        let first = wrap_filter_arg(&filter, first);
        let second = wrap_filter_arg(&filter, second);
        let (weight, value) = if func == AggFunc::VWap {
            (second, first)
        } else {
            (first, second)
        };
        Ok(self.register_aggregate(AggregateDef {
            func,
            arg: Some(weight),
            extra_args: vec![value],
            delim: None,
            order_by: Vec::new(),
            distinct: false,
            star: false,
            ty,
        }))
    }

    pub(super) fn plan_aggregate(
        &mut self,
        func: AggFunc,
        arg_asts: &[sast::FunctionArg],
        distinct: bool,
        filter: Option<Expr>,
        order_by: Vec<AggregateOrder>,
    ) -> Result<Expr> {
        if !order_by.is_empty() && !matches!(func, AggFunc::ArrayAgg | AggFunc::StringAgg) {
            return unsupported(format!("inline ORDER BY with {}", func.as_str()));
        }
        let star = arg_asts.len() == 1
            && matches!(
                &arg_asts[0],
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Wildcard)
            );
        if star {
            if func != AggFunc::Count {
                return type_error(format!("{}(*) is not supported", func.as_str()));
            }
            if distinct {
                return type_error("count(DISTINCT *) is not valid");
            }
            let def = if filter.is_some() {
                AggregateDef {
                    func,
                    arg: Some(filter_count_arg(&filter)),
                    extra_args: Vec::new(),
                    delim: None,
                    order_by: Vec::new(),
                    distinct: false,
                    star: false,
                    ty: SqlType::Long,
                }
            } else {
                AggregateDef {
                    func,
                    arg: None,
                    extra_args: Vec::new(),
                    delim: None,
                    order_by: Vec::new(),
                    distinct: false,
                    star: true,
                    ty: SqlType::Long,
                }
            };
            return Ok(self.register_aggregate(def));
        }
        // `string_agg(value, delim[,...])`: the delimiter is carried
        // as a literal on the def (describe.c always passes a literal);
        // ORDER BY forms and non-literal delimiters are unsupported.
        let mut agg_delim: Option<String> = None;
        if func == AggFunc::StringAgg {
            if arg_asts.len() != 2 {
                return type_error("string_agg expects exactly two arguments");
            }
            let delim_ast = match &arg_asts[1] {
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => e,
                _ => return unsupported("string_agg delimiter argument"),
            };
            let delim_expr = self.plan(delim_ast, false)?;
            agg_delim = match &delim_expr {
                Expr::Literal(Value::Text(s)) => Some(s.clone()),
                Expr::Literal(Value::Null) => None,
                _ => return unsupported(
                    "string_agg with a non-literal delimiter (only literal delimiters supported)",
                ),
            };
        } else if arg_asts.len() != 1 {
            return type_error(format!("{} expects exactly one argument", func.as_str()));
        }
        // DISTINCT is supported for the single-argument aggregates
        // below: the generic kernel de-duplicates argument values
        // (NULLs never become members) before accumulating, in both
        // the grouped and chunked paths. Two-argument and financial
        // aggregates keep their own DISTINCT rejections.
        if distinct
            && !matches!(
                func,
                AggFunc::Count
                    | AggFunc::Sum
                    | AggFunc::Avg
                    | AggFunc::Min
                    | AggFunc::Max
                    | AggFunc::StddevSamp
                    | AggFunc::StddevPop
                    | AggFunc::VarSamp
                    | AggFunc::VarPop
                    | AggFunc::ArrayAgg
                    | AggFunc::StringAgg
            )
        {
            return unsupported(format!(
                "{} (DISTINCT ...) (DISTINCT is not supported for this aggregate)",
                func.as_str()
            ));
        }
        let arg_ast = match &arg_asts[0] {
            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => e,
            sast::FunctionArg::Unnamed(_) => {
                return unsupported("wildcard arguments in aggregate calls")
            }
            _ => return unsupported("named arguments in aggregate calls"),
        };
        let arg = self.plan(arg_ast, false)?;
        // `array_agg` keeps NULL inputs as array elements, so folding
        // FILTER into the argument with `CASE WHEN p THEN arg END` would
        // insert spurious NULLs. Instead carry the filter's boolean as a
        // trailing operand; the array_agg kernel skips rows whose flag is
        // not TRUE (exactly PostgreSQL's FILTER semantics) while keeping
        // genuine NULL inputs. Every other aggregate keeps the CASE wrap.
        let mut filter_extra: Vec<Expr> = Vec::new();
        // first()/last() keep a genuine NULL extremal value (issue
        // #293), so a FILTER CASE-wrap on the argument cannot
        // reject filtered rows (they would arrive as NULL values
        // and wrongly win).  Carry the filter as a trailing flag
        // operand instead, like array_agg; the generic kernel
        // skips rows whose flag is not TRUE.
        let arg = if matches!(func, AggFunc::ArrayAgg | AggFunc::First | AggFunc::Last)
            && filter.is_some()
        {
            filter_extra.push(filter.clone().expect("checked above"));
            arg
        } else {
            wrap_filter_arg(&filter, arg)
        };
        let ty = match func {
            AggFunc::Count => SqlType::Long,
            AggFunc::Sum => {
                require_numeric(arg.ty(), "sum")?;
                numeric_result_ty(arg.ty())
            }
            AggFunc::Avg => {
                require_numeric(arg.ty(), "avg")?;
                avg_result_ty(arg.ty())
            }
            AggFunc::StddevSamp | AggFunc::StddevPop | AggFunc::VarSamp | AggFunc::VarPop => {
                require_numeric(arg.ty(), func.as_str())?;
                SqlType::Float
            }
            AggFunc::Median => {
                if arg.ty().is_integer() || arg.ty() == SqlType::Null {
                    // Integer medians are reported as floats (the even-n
                    // average of two middles need not be integral).
                    SqlType::Float
                } else {
                    arg.ty()
                }
            }
            AggFunc::Min | AggFunc::Max | AggFunc::First | AggFunc::Last => arg.ty(),
            AggFunc::ArrayAgg => SqlType::Array(array_oid_for(arg.ty())),
            AggFunc::StringAgg => SqlType::Text,
            // Routed to `plan_financial_aggregate` before reaching here.
            AggFunc::PercentileCont
            | AggFunc::PercentileDisc
            | AggFunc::WAvg
            | AggFunc::VWap
            | AggFunc::WeightedSum
            | AggFunc::CovarSamp
            | AggFunc::CovarPop
            | AggFunc::Corr
            | AggFunc::Ext(_) => {
                return Err(Error::Unsupported(
                    "special aggregate reached the generic planner".into(),
                ))
            }
        };
        let def = AggregateDef {
            func,
            arg: Some(arg),
            extra_args: filter_extra,
            delim: agg_delim,
            order_by,
            distinct,
            star: false,
            ty,
        };
        Ok(self.register_aggregate(def))
    }

    fn register_aggregate(&mut self, def: AggregateDef) -> Expr {
        if let Some(pos) = self.aggregates.iter().position(|d| *d == def) {
            return Expr::Aggregate {
                id: pos,
                ty: def.ty,
            };
        }
        let id = self.aggregates.len();
        let ty = def.ty;
        self.aggregates.push(def);
        Expr::Aggregate { id, ty }
    }
}
