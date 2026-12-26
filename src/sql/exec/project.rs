use super::*;

/// Evaluate a literal-only boolean expression (all columns already
/// substituted) over a one-row empty chunk.
pub(super) fn eval_bool_literal_expr(
    expr: &Expr,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
) -> Result<bool> {
    let chunk = ChunkView {
        slices: Vec::new(),
        len: 1,
        deleted: None,
        base_row: 0,
        dict: dict.as_ref(),
        now_ns,
    };
    Ok(eval_tri(expr, &chunk)?[0] == 1)
}

/// Evaluate a column-independent expression default (no column
/// references) over a synthetic one-row chunk.
pub(super) fn eval_row_default(
    expr: &super::super::expr::Expr,
    dict: &super::super::SymSnapshot,
    now_ns: i64,
) -> Result<Value> {
    let chunk = ChunkView {
        slices: Vec::new(),
        len: 1,
        deleted: None,
        base_row: 0,
        dict,
        now_ns,
    };
    let vector = eval_expr(expr, &chunk)?;
    Ok(vector.get_value(0, dict))
}

/// Evaluate the per-row expression default for `idx`, when one is
/// attached (returns `None` on the constraint-free fast path). A
/// free function over disjoint fields keeps `push_row`'s mutable
/// borrow of `by_date` intact.
pub(super) fn eval_row_default_for(
    expr_defaults: &[Option<super::super::expr::Expr>],
    eval_dict: Option<&Arc<super::super::SymSnapshot>>,
    idx: usize,
    now_ns: i64,
) -> Result<Option<RawScalar<'static>>> {
    if let (Some(expr), Some(dict)) = (expr_defaults.get(idx).and_then(|e| e.as_ref()), eval_dict) {
        // tag by the planned expression type so `push_typed`
        // applies the assignment cast (e.g. CURRENT_DATE into a
        // TIMESTAMPTZ column, now() into a plain TIMESTAMP column).
        let v = eval_row_default(expr, dict, now_ns)?;
        Ok(Some(match &v {
            Value::Timestamp(ns) | Value::TimestampTz(ns) | Value::Date(ns) | Value::Time(ns) => {
                match expr.ty() {
                    SqlType::TimestampTz => RawScalar::TimestampTz(*ns),
                    SqlType::Date => RawScalar::Date(*ns),
                    SqlType::Timestamp | SqlType::Time => RawScalar::Timestamp(*ns),
                    _ => value_to_owned_scalar(v),
                }
            }
            _ => value_to_owned_scalar(v),
        }))
    } else {
        Ok(None)
    }
}

/// Whether `expr` needs chunk-level evaluation (aggregate, window
/// or subquery): such RETURNING items keep the per-row path, whose
/// UPDATE capture evaluates them over the post-update row chunk.
pub(super) fn expr_contains_special(expr: &Expr) -> bool {
    match expr {
        Expr::Aggregate { .. }
        | Expr::Window { .. }
        | Expr::ScalarSubquery { .. }
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::AnyAllSubquery { .. } => true,
        Expr::Literal(_) | Expr::Default | Expr::Column { .. } => false,
        Expr::Unary { expr, .. } => expr_contains_special(expr),
        Expr::Binary { left, right, .. } | Expr::IsDistinctFrom { left, right, .. } => {
            expr_contains_special(left) || expr_contains_special(right)
        }
        Expr::IsNull { expr, .. } => expr_contains_special(expr),
        Expr::InList { expr, list, .. } => {
            expr_contains_special(expr) || list.iter().any(expr_contains_special)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_contains_special(expr) || expr_contains_special(low) || expr_contains_special(high)
        }
        Expr::Like { expr, pattern, .. } => {
            expr_contains_special(expr) || expr_contains_special(pattern)
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(expr_contains_special)
                || whens
                    .iter()
                    .any(|(a, b)| expr_contains_special(a) || expr_contains_special(b))
                || else_result.as_deref().is_some_and(expr_contains_special)
        }
        Expr::Cast { expr, .. } | Expr::Extract { expr, .. } => expr_contains_special(expr),
        Expr::Function { args, .. } => args.iter().any(expr_contains_special),
        Expr::StrictNull { args, body, .. } => {
            args.iter().any(expr_contains_special) || expr_contains_special(body)
        }
    }
}

// ---------------------------------------------------------------------------
// Phase 7b: fast INSERT literal/param template parser
// ---------------------------------------------------------------------------
//
// A hand-written cursor parser for the ingest shape
// `INSERT INTO t [(cols)] VALUES (...), (...)` with literal values
// (strings incl. `E'...'`, numbers, TRUE/FALSE, NULL, DEFAULT, typed
// strings) and `$n` / `?` placeholders, plus trailing `::type` casts. Anything
// else (expressions, RETURNING, ON CONFLICT, INSERT... SELECT,
// subqueries) returns `None` and the caller falls back to the AST
// path, preserving its exact semantics and errors.

#[derive(Debug, Clone)]
pub(crate) enum FastCast {
    Bool,
    Long,
    Float,
    Text,
    Timestamp,
    /// `::timestamptz`: offset-less text reads in the session zone.
    TimestampTz,
    /// `::date`: calendar-day parse.
    Date,
    /// `::time`: time-of-day parse.
    Time,
    Numeric,
}

/// A quoted literal: either a byte range into `FastInsert::sql` (the
/// common case — no escaping) or an owned, unescaped string. Borrowing
/// the range avoids one `String` allocation per text literal per
/// statement (two per trades-style row, 20k for a 10k-row INSERT).
#[derive(Debug, Clone)]
pub(crate) enum FastText {
    Borrowed(usize, usize),
    Owned(String),
}

#[derive(Debug, Clone)]
pub(crate) enum FastValue {
    Null,
    /// The bare SQL `DEFAULT` keyword in a VALUES cell.
    Default,
    Bool(bool),
    Long(i64),
    /// IEEE-754 target value (bare numeric literals canonicalise a
    /// zero's sign to unsigned, as PostgreSQL's numeric-to-float8 cast
    /// does; see `float_number`).
    Float(f64),
    /// N5 (D4): a decimal/exponent literal is `numeric`, not float8.
    Numeric(Decimal),
    /// A decimal/exponent literal whose target type is not yet known.
    /// `try_fast_insert` resolves it once `fast_builder` has the schema:
    /// straight to `Float` for DOUBLE/REAL (skipping `Decimal::parse`),
    /// to `Numeric` everywhere else so numeric columns stay exact and
    /// integer targets keep PG's half-away rounding.
    Number(String),
    Text(FastText),
    Param(usize),
    Cast(Box<FastValue>, FastCast),
}

fn apply_fast_cast<'a>(raw: RawScalar<'a>, kind: &FastCast) -> Result<RawScalar<'a>> {
    if matches!(raw, RawScalar::Null | RawScalar::Default) {
        return Ok(raw);
    }
    match kind {
        FastCast::Bool => match &raw {
            RawScalar::Bool(b) => Ok(RawScalar::Bool(*b)),
            RawScalar::Long(n) => Ok(RawScalar::Bool(*n != 0)),
            RawScalar::Text(t) => match parse_bool_text(t) {
                Some(b) => Ok(RawScalar::Bool(b)),
                None => Err(Error::TypeError(format!(
                    "invalid boolean literal: {:?}",
                    t.trim().to_ascii_lowercase()
                ))),
            },
            RawScalar::OwnedText(t) => match parse_bool_text(t) {
                Some(b) => Ok(RawScalar::Bool(b)),
                None => Err(Error::TypeError(format!(
                    "invalid boolean literal: {:?}",
                    t.trim().to_ascii_lowercase()
                ))),
            },
            other => Err(Error::TypeError(format!(
                "cannot cast {} to boolean",
                other.kind()
            ))),
        },
        FastCast::Long => match &raw {
            RawScalar::Long(n) => Ok(RawScalar::Long(*n)),
            RawScalar::Float(f) => Ok(RawScalar::Long(float_to_i64_round(*f)?)),
            RawScalar::Numeric(d) => Ok(RawScalar::Long(decimal_to_i64_round(d)?)),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = raw.as_str().unwrap_or_default().trim();
                t.parse::<i64>()
                    .map(RawScalar::Long)
                    .map_err(|_| Error::TypeError(format!("invalid long literal: {t:?}")))
            }
            other => Err(Error::TypeError(format!(
                "cannot cast {} to long",
                other.kind()
            ))),
        },
        FastCast::Float => match &raw {
            RawScalar::Float(f) => Ok(RawScalar::Float(*f)),
            RawScalar::Long(n) => Ok(RawScalar::Float(*n as f64)),
            RawScalar::Numeric(d) => Ok(RawScalar::Float(d.to_f64())),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = raw.as_str().unwrap_or_default().trim();
                t.parse::<f64>()
                    .map(RawScalar::Float)
                    .map_err(|_| Error::TypeError(format!("invalid double literal: {t:?}")))
            }
            other => Err(Error::TypeError(format!(
                "cannot cast {} to double",
                other.kind()
            ))),
        },
        FastCast::Text => Ok(RawScalar::OwnedText(raw.to_text_string())),
        FastCast::Numeric => match &raw {
            RawScalar::Numeric(d) => Ok(RawScalar::Numeric(d.clone())),
            RawScalar::Long(n) => Ok(RawScalar::Numeric(Decimal::from_i64(*n))),
            RawScalar::Float(f) => Ok(RawScalar::Numeric(Decimal::from_f64(*f))),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => Ok(RawScalar::Numeric(Decimal::parse(
                raw.as_str().unwrap_or_default().trim(),
            )?)),
            other => Err(Error::TypeError(format!(
                "cannot cast {} to numeric",
                other.kind()
            ))),
        },
        // casts compose on the tagged source kind — a
        // TIMESTAMPTZ instant cast to TIMESTAMP reads the session
        // wall clock, a naive TIMESTAMP cast to TIMESTAMPTZ reads
        // wall time in the session zone (previously both were the
        // identity on the erased ns, the root cause for casts).
        FastCast::Timestamp => match &raw {
            RawScalar::Timestamp(ns) | RawScalar::Date(ns) => Ok(RawScalar::Timestamp(*ns)),
            RawScalar::TimestampTz(ns) => Ok(RawScalar::Timestamp(
                super::super::tz::current_zone().utc_to_wall(*ns),
            )),
            RawScalar::Text(t) => Ok(RawScalar::Timestamp(parse_timestamp_ns(t)?)),
            RawScalar::OwnedText(t) => Ok(RawScalar::Timestamp(parse_timestamp_ns(t)?)),
            other => Err(Error::TypeError(format!(
                "cannot use {} as a timestamp",
                other.kind()
            ))),
        },
        FastCast::TimestampTz => match &raw {
            RawScalar::Timestamp(ns) | RawScalar::Date(ns) => Ok(RawScalar::TimestampTz(
                super::super::tz::current_zone().wall_to_utc(*ns),
            )),
            RawScalar::TimestampTz(ns) => Ok(RawScalar::TimestampTz(*ns)),
            RawScalar::Text(t) => Ok(RawScalar::TimestampTz(parse_timestamptz_ns(
                t,
                super::super::tz::current_zone(),
            )?)),
            RawScalar::OwnedText(t) => Ok(RawScalar::TimestampTz(parse_timestamptz_ns(
                t,
                super::super::tz::current_zone(),
            )?)),
            other => Err(Error::TypeError(format!(
                "cannot use {} as a timestamptz",
                other.kind()
            ))),
        },
        FastCast::Date => match &raw {
            RawScalar::Timestamp(ns) | RawScalar::Date(ns) => {
                Ok(RawScalar::Date(crate::sql::value::start_of_day_ns(*ns)))
            }
            RawScalar::TimestampTz(ns) => Ok(RawScalar::Date(crate::sql::value::start_of_day_ns(
                super::super::tz::current_zone().utc_to_wall(*ns),
            ))),
            RawScalar::Text(t) => Ok(RawScalar::Date(parse_date_ns(t)?)),
            RawScalar::OwnedText(t) => Ok(RawScalar::Date(parse_date_ns(t)?)),
            other => Err(Error::TypeError(format!(
                "cannot use {} as a date",
                other.kind()
            ))),
        },
        FastCast::Time => match &raw {
            RawScalar::Timestamp(ns) | RawScalar::Date(ns) => {
                Ok(RawScalar::Timestamp(ns.rem_euclid(86_400_000_000_000)))
            }
            RawScalar::TimestampTz(ns) => Ok(RawScalar::Timestamp(
                super::super::tz::current_zone()
                    .utc_to_wall(*ns)
                    .rem_euclid(86_400_000_000_000),
            )),
            RawScalar::Text(t) => Ok(RawScalar::Timestamp(parse_time_ns(t)?)),
            RawScalar::OwnedText(t) => Ok(RawScalar::Timestamp(parse_time_ns(t)?)),
            other => Err(Error::TypeError(format!(
                "cannot use {} as a time",
                other.kind()
            ))),
        },
    }
}

pub(super) fn eval_fast_value<'a>(
    template: &'a FastValue,
    sql: &'a str,
    params: &[Value],
    hints: &[Option<u32>],
) -> Result<RawScalar<'a>> {
    Ok(match template {
        FastValue::Null => RawScalar::Null,
        FastValue::Default => RawScalar::Default,
        FastValue::Bool(b) => RawScalar::Bool(*b),
        FastValue::Long(n) => RawScalar::Long(*n),
        FastValue::Float(f) => RawScalar::Float(*f),
        FastValue::Numeric(d) => RawScalar::Numeric(d.clone()),
        // Safety net: execution paths resolve these before pushing rows.
        // Defaulting to exact numeric keeps integer/numeric semantics if
        // a future caller forgets to resolve.
        FastValue::Number(raw) => RawScalar::Numeric(Decimal::parse(raw)?),
        // Borrow the statement's literal bytes (or the rare unescaped
        // copy) instead of cloning a String per text field per row.
        FastValue::Text(FastText::Borrowed(a, b)) => RawScalar::Text(&sql[*a..*b]),
        FastValue::Text(FastText::Owned(s)) => RawScalar::Text(s.as_str()),
        FastValue::Param(idx) => {
            let value = params.get(*idx).ok_or_else(|| {
                Error::TypeError(format!(
                    "bind supplies {} parameters, but prepared statement requires a value for ${}",
                    params.len(),
                    idx + 1
                ))
            })?;
            let hint = hints.get(*idx).copied().flatten();
            param_value_to_raw(value, hint)?
        }
        FastValue::Cast(inner, kind) => {
            let raw = eval_fast_value(inner, sql, params, hints)?;
            apply_fast_cast(raw, kind)?
        }
    })
}

/// A literal (optionally negated) — the only "other side" a
/// selection can honour exactly via pruning/slices.
pub(super) fn expr_is_literal(e: &Expr) -> bool {
    match e {
        Expr::Literal(_) => true,
        Expr::Unary {
            op: UnaryOp::Minus,
            expr,
            ..
        } => matches!(expr.as_ref(), Expr::Literal(_)),
        _ => false,
    }
}

/// Rewrite `GROUP BY sym, <time bucket>` into the equivalent SAMPLE BY
/// plan so both spellings share the symbol-slice bucket kernel. The
/// bucket expression in the projection/ORDER BY becomes a bare
/// reference to the designated timestamp, which `sample_synthetic_parts`
/// then replaces with the synthetic bucket column. Anything this cannot
/// prove equivalent (other keys, HAVING, LIMIT, non-aligned buckets)
/// returns `None` and keeps the generic GROUP BY path.
pub(super) fn rewrite_sym_time_bucket_group(
    engine: &crate::Engine,
    plan: &SelectPlan,
) -> Option<SelectPlan> {
    #[cfg(feature = "fault-inject")]
    if !bars_fastpath_enabled() {
        return None;
    }
    if plan.sample_by.is_some()
        || plan.latest_on.is_some()
        || plan.source.is_some()
        || !plan.windows.is_empty()
        || plan.group_by.len() != 2
        || plan.having.is_some()
        || plan.distinct
        || plan.limit.is_some()
        || plan.offset != 0
        || plan.table.is_none()
    {
        return None;
    }
    let table = plan.table.as_ref()?;
    let handle = engine.lookup_table(table).ok()?;
    let ts_idx = handle.designated_ts_index()?;
    // The fixed-width bucket kernels are UTC-aligned and emit plain
    // timestamps. A TIMESTAMPTZ column must be truncated in the session
    // zone and keep its type (incl. DST crossings), so leave those
    // queries on the generic path.
    if !handle
        .schema()
        .get(ts_idx)
        .is_some_and(|c| c.is_timestamp_column() && !c.is_timestamptz())
    {
        return None;
    }
    let sym_pos = plan.group_by.iter().position(|e| {
        matches!(
            e,
            Expr::Column {
                ty: SqlType::Symbol,
                ..
            }
        )
    })?;
    let bucket_expr = &plan.group_by[1 - sym_pos];
    let interval = sym_bucket_interval(bucket_expr, ts_idx)?;
    let sym_idx = match &plan.group_by[sym_pos] {
        Expr::Column { idx, .. } => *idx,
        _ => return None,
    };
    if interval <= 0 || crate::sql::value::NS_PER_DAY % interval != 0 {
        return None;
    }

    let mut out = plan.clone();
    let ts_ref = Expr::Column {
        idx: ts_idx,
        name: plan
            .columns
            .get(ts_idx)
            .map(|c| c.name.clone())
            .unwrap_or_else(|| "ts".to_string()),
        ty: SqlType::Timestamp,
    };
    let replace_bucket = |e: &Expr| -> Expr {
        rewrite_expr_nodes(e, &|node| (node == bucket_expr).then(|| ts_ref.clone()))
    };
    for item in &mut out.projection {
        item.expr = replace_bucket(&item.expr);
    }
    for item in &mut out.order_by {
        item.expr = replace_bucket(&item.expr);
    }
    out.group_by = Vec::new();
    out.sample_by = Some(SamplePlan {
        interval_ns: interval,
        calendar: None,
        fill: FillSpec::None,
        align_first: false,
        ts_idx,
        key_cols: vec![sym_idx],
        zone: None,
        offset_ns: 0,
        from_wall_ns: None,
        to_wall_ns: None,
    });
    out.is_aggregate = true;
    Some(out)
}

/// Rewrite `GROUP BY <time bucket>` (a single bucket key, no other group
/// keys) into an equivalent keyless `SAMPLE BY` plan so the streaming
/// bucket kernel handles plain hour/minute bucket aggregates. This is the
/// no-symbol companion to [`rewrite_sym_time_bucket_group`]: Q5-Q8/Q14 in
/// the performance suite use `GROUP BY date_trunc('hour'/'minute', ts)`
/// with no symbol key and previously took the materialised GROUP BY path.
///
/// The bucket expression in the projection/ORDER BY becomes a bare
/// reference to the designated timestamp, which `sample_synthetic_parts`
/// then replaces with the synthetic bucket column. Anything this cannot
/// prove equivalent (other keys, HAVING, DISTINCT, LIMIT/OFFSET, fill,
/// non-epoch-aligned buckets) returns `None` and keeps the generic path.
pub(super) fn rewrite_time_bucket_group(
    engine: &crate::Engine,
    plan: &SelectPlan,
) -> Option<SelectPlan> {
    #[cfg(feature = "fault-inject")]
    if !bars_fastpath_enabled() {
        return None;
    }
    if plan.sample_by.is_some()
        || plan.latest_on.is_some()
        || plan.source.is_some()
        || !plan.windows.is_empty()
        || plan.group_by.len() != 1
        || plan.having.is_some()
        || plan.distinct
        || plan.limit.is_some()
        || plan.offset != 0
        || plan.table.is_none()
    {
        return None;
    }
    // Only exact integer aggregates take this path. The generic typed
    // GROUP BY kernel accumulates float AVG in 64Ki-row partial sums,
    // while a direct bucket scan sums all rows into one f64; those differ
    // by tens of ULP. First/Last/Min/Max likewise prefer the generic
    // typed OHLC path. Leave every such shape untouched.
    if plan
        .aggregates
        .iter()
        .any(|d| !matches!(d.func, AggFunc::Count | AggFunc::Sum))
    {
        return None;
    }
    let table = plan.table.as_ref()?;
    let handle = engine.lookup_table(table).ok()?;
    let ts_idx = handle.designated_ts_index()?;
    // Same zoned-truncation guard as the symbol-keyed rewrite: only a
    // plain TIMESTAMP column may take the UTC-aligned bucket kernels.
    if !handle
        .schema()
        .get(ts_idx)
        .is_some_and(|c| c.is_timestamp_column() && !c.is_timestamptz())
    {
        return None;
    }
    let bucket_expr = &plan.group_by[0];
    let interval = sym_bucket_interval(bucket_expr, ts_idx)?;
    if interval <= 0 || crate::sql::value::NS_PER_DAY % interval != 0 {
        return None;
    }
    let mut out = plan.clone();
    let ts_ref = Expr::Column {
        idx: ts_idx,
        name: plan
            .columns
            .get(ts_idx)
            .map(|c| c.name.clone())
            .unwrap_or_else(|| "ts".to_string()),
        ty: SqlType::Timestamp,
    };
    let replace_bucket = |e: &Expr| -> Expr {
        rewrite_expr_nodes(e, &|node| (node == bucket_expr).then(|| ts_ref.clone()))
    };
    for item in &mut out.projection {
        item.expr = replace_bucket(&item.expr);
    }
    for item in &mut out.order_by {
        item.expr = replace_bucket(&item.expr);
    }
    out.group_by = Vec::new();
    out.sample_by = Some(SamplePlan {
        interval_ns: interval,
        calendar: None,
        fill: FillSpec::None,
        align_first: false,
        ts_idx,
        key_cols: Vec::new(),
        zone: None,
        offset_ns: 0,
        from_wall_ns: None,
        to_wall_ns: None,
    });
    out.is_aggregate = true;
    Some(out)
}

/// Rewrite an expression tree, replacing nodes for which `f` returns
/// `Some` (subquery interiors are left untouched).
pub(super) fn rewrite_expr_nodes(expr: &Expr, f: &dyn Fn(&Expr) -> Option<Expr>) -> Expr {
    if let Some(e) = f(expr) {
        return e;
    }
    // Flat AND/OR chains rebuild iteratively along the left spine
    // (Finding 8). `f` is still consulted top-down on every spine
    // node; a replacement cuts the spine there exactly as the
    // recursive form short-circuited the subtree.
    if let Expr::Binary { op, .. } = expr {
        if matches!(op, BinaryOp::And | BinaryOp::Or) {
            let target_op = *op;
            let is_and = matches!(target_op, BinaryOp::And);
            let mut spine: Vec<(&Expr, SqlType)> = Vec::new();
            let mut cur = expr;
            let mut replacement: Option<Expr> = None;
            loop {
                match cur {
                    Expr::Binary {
                        op: spine_op,
                        left,
                        right,
                        ty,
                    } if (is_and && matches!(spine_op, BinaryOp::And))
                        || (!is_and && matches!(spine_op, BinaryOp::Or)) =>
                    {
                        if !std::ptr::eq(cur, expr) {
                            if let Some(e) = f(cur) {
                                replacement = Some(e);
                                break;
                            }
                        }
                        spine.push((right.as_ref(), *ty));
                        cur = left.as_ref();
                    }
                    _ => break,
                }
            }
            let mut acc = match replacement {
                Some(e) => e,
                None => rewrite_expr_nodes(cur, f),
            };
            for (right, ty) in spine.into_iter().rev() {
                let rewritten = rewrite_expr_nodes(right, f);
                acc = Expr::Binary {
                    op: target_op,
                    left: Box::new(acc),
                    right: Box::new(rewritten),
                    ty,
                };
            }
            return acc;
        }
    }
    let rec = |e: &Expr| rewrite_expr_nodes(e, f);
    match expr {
        Expr::Unary { op, expr, ty } => Expr::Unary {
            op: *op,
            expr: Box::new(rec(expr)),
            ty: *ty,
        },
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => Expr::Binary {
            op: *op,
            left: Box::new(rec(left)),
            right: Box::new(rec(right)),
            ty: *ty,
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(rec(expr)),
            negated: *negated,
        },
        Expr::InList {
            expr,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(rec(expr)),
            list: list.iter().map(rec).collect(),
            negated: *negated,
        },
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(rec(expr)),
            low: Box::new(rec(low)),
            high: Box::new(rec(high)),
            negated: *negated,
        },
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => Expr::Like {
            expr: Box::new(rec(expr)),
            pattern: Box::new(rec(pattern)),
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => Expr::Case {
            operand: operand.as_ref().map(|o| Box::new(rec(o))),
            whens: whens.iter().map(|(c, r)| (rec(c), rec(r))).collect(),
            else_result: else_result.as_ref().map(|e| Box::new(rec(e))),
            ty: *ty,
        },
        Expr::Cast { expr, target } => Expr::Cast {
            expr: Box::new(rec(expr)),
            target: *target,
        },
        Expr::Function { name, args, ty } => Expr::Function {
            name: name.clone(),
            args: args.iter().map(rec).collect(),
            ty: *ty,
        },
        Expr::Extract { field, expr } => Expr::Extract {
            field: field.clone(),
            expr: Box::new(rec(expr)),
        },
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => Expr::IsDistinctFrom {
            left: Box::new(rec(left)),
            right: Box::new(rec(right)),
            negated: *negated,
        },
        Expr::InSubquery {
            expr,
            plan,
            negated,
        } => Expr::InSubquery {
            expr: Box::new(rec(expr)),
            plan: plan.clone(),
            negated: *negated,
        },
        Expr::AnyAllSubquery {
            expr,
            op,
            all,
            plan,
            elem_ty,
        } => Expr::AnyAllSubquery {
            expr: Box::new(rec(expr)),
            op: *op,
            all: *all,
            plan: plan.clone(),
            elem_ty: *elem_ty,
        },
        Expr::StrictNull { args, body, ty } => Expr::StrictNull {
            args: args.iter().map(rec).collect(),
            body: Box::new(rec(body)),
            ty: *ty,
        },
        other => other.clone(),
    }
}

/// Rewrite every subquery node in `expr` (executing uncorrelated
/// subqueries once) and rebuild the expression tree.
pub(super) fn rewrite_expr(
    engine: &crate::Engine,
    expr: &Expr,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Expr> {
    // Flat AND/OR chains rewrite iteratively along the left spine
    // (Finding 8): operands rewrite left-to-right (subqueries in an
    // operand still execute in the same order), then the chain is
    // rebuilt left-leaning with each spine node's own type.
    if let Expr::Binary { op, .. } = expr {
        if matches!(op, BinaryOp::And | BinaryOp::Or) {
            let target_op = *op;
            let is_and = matches!(target_op, BinaryOp::And);
            let mut operands: Vec<&Expr> = Vec::new();
            let mut tys: Vec<SqlType> = Vec::new();
            let mut cur = expr;
            while let Expr::Binary {
                op: spine_op,
                left,
                right,
                ty,
            } = cur
            {
                let same = (is_and && matches!(spine_op, BinaryOp::And))
                    || (!is_and && matches!(spine_op, BinaryOp::Or));
                if !same {
                    break;
                }
                tys.push(*ty);
                operands.push(right.as_ref());
                cur = left.as_ref();
            }
            operands.push(cur);
            operands.reverse();
            tys.reverse();
            let mut iter = operands.into_iter();
            let first = iter.next().expect("non-empty AND/OR spine");
            let mut acc = rewrite_expr(engine, first, dict, now_ns, stats)?;
            for (operand, ty) in iter.zip(tys) {
                let rewritten = rewrite_expr(engine, operand, dict, now_ns, stats)?;
                acc = Expr::Binary {
                    op: target_op,
                    left: Box::new(acc),
                    right: Box::new(rewritten),
                    ty,
                };
            }
            return Ok(acc);
        }
    }
    Ok(match expr {
        Expr::Literal(_)
        | Expr::Default
        | Expr::Column { .. }
        | Expr::Aggregate { .. }
        | Expr::Window { .. } => expr.clone(),
        Expr::ScalarSubquery { plan, ty } => {
            let rs = execute_query(engine, plan, dict, now_ns, stats)?;
            let rows = rs.rows();
            if rows.len() > 1 {
                return Err(Error::TypeError(
                    "scalar subquery returned more than one row".into(),
                ));
            }
            let value = rows
                .first()
                .and_then(|r| r.first().cloned())
                .unwrap_or(Value::Null);
            literal_for_type(value, *ty)
        }
        Expr::InSubquery {
            expr: inner,
            plan,
            negated,
        } => {
            let rewritten = rewrite_expr(engine, inner, dict, now_ns, stats)?;
            let rs = execute_query(engine, plan, dict, now_ns, stats)?;
            let list = rs
                .rows()
                .into_iter()
                .map(|r| Expr::Literal(r.into_iter().next().unwrap_or(Value::Null)))
                .collect();
            Expr::InList {
                expr: Box::new(rewritten),
                list,
                negated: *negated,
            }
        }
        Expr::AnyAllSubquery {
            expr: inner,
            op,
            all,
            plan,
            elem_ty,
        } => {
            // Materialise the subquery once and fold comparisons:
            // ANY -> OR chain, ALL -> AND chain. The executor's
            // AND/OR three-valued logic gives PostgreSQL ANY/ALL
            // NULL semantics; empty sets fold to the identity
            // (ANY -> FALSE, ALL -> TRUE).
            let rewritten = rewrite_expr(engine, inner, dict, now_ns, stats)?;
            let rs = execute_query(engine, plan, dict, now_ns, stats)?;
            let values: Vec<Value> = rs
                .rows()
                .into_iter()
                .map(|r| r.into_iter().next().unwrap_or(Value::Null))
                .collect();
            if values.is_empty() {
                Expr::Literal(Value::Bool(*all))
            } else {
                let joiner = if *all { BinaryOp::And } else { BinaryOp::Or };
                let mut iter = values.into_iter();
                let first = iter.next().expect("non-empty");
                let mut acc = Expr::Binary {
                    op: *op,
                    left: Box::new(rewritten.clone()),
                    right: Box::new(literal_for_type(first, *elem_ty)),
                    ty: SqlType::Bool,
                };
                for v in iter {
                    let cmp = Expr::Binary {
                        op: *op,
                        left: Box::new(rewritten.clone()),
                        right: Box::new(literal_for_type(v, *elem_ty)),
                        ty: SqlType::Bool,
                    };
                    acc = Expr::Binary {
                        op: joiner,
                        left: Box::new(acc),
                        right: Box::new(cmp),
                        ty: SqlType::Bool,
                    };
                }
                acc
            }
        }
        Expr::Exists { plan, negated } => {
            let rs = execute_query(engine, plan, dict, now_ns, stats)?;
            Expr::Literal(Value::Bool((rs.row_count() > 0) != *negated))
        }
        Expr::Unary {
            op,
            expr: inner,
            ty,
        } => Expr::Unary {
            op: *op,
            expr: Box::new(rewrite_expr(engine, inner, dict, now_ns, stats)?),
            ty: *ty,
        },
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => Expr::Binary {
            op: *op,
            left: Box::new(rewrite_expr(engine, left, dict, now_ns, stats)?),
            right: Box::new(rewrite_expr(engine, right, dict, now_ns, stats)?),
            ty: *ty,
        },
        Expr::IsNull {
            expr: inner,
            negated,
        } => Expr::IsNull {
            expr: Box::new(rewrite_expr(engine, inner, dict, now_ns, stats)?),
            negated: *negated,
        },
        Expr::InList {
            expr: inner,
            list,
            negated,
        } => {
            let rewritten = rewrite_expr(engine, inner, dict, now_ns, stats)?;
            let mut new_list = Vec::with_capacity(list.len());
            for e in list {
                new_list.push(rewrite_expr(engine, e, dict, now_ns, stats)?);
            }
            Expr::InList {
                expr: Box::new(rewritten),
                list: new_list,
                negated: *negated,
            }
        }
        Expr::Between {
            expr: inner,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(rewrite_expr(engine, inner, dict, now_ns, stats)?),
            low: Box::new(rewrite_expr(engine, low, dict, now_ns, stats)?),
            high: Box::new(rewrite_expr(engine, high, dict, now_ns, stats)?),
            negated: *negated,
        },
        Expr::Like {
            expr: inner,
            pattern,
            negated,
            case_insensitive,
        } => Expr::Like {
            expr: Box::new(rewrite_expr(engine, inner, dict, now_ns, stats)?),
            pattern: Box::new(rewrite_expr(engine, pattern, dict, now_ns, stats)?),
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => {
            let operand = match operand {
                Some(o) => Some(Box::new(rewrite_expr(engine, o, dict, now_ns, stats)?)),
                None => None,
            };
            let mut new_whens = Vec::with_capacity(whens.len());
            for (cond, res) in whens {
                new_whens.push((
                    rewrite_expr(engine, cond, dict, now_ns, stats)?,
                    rewrite_expr(engine, res, dict, now_ns, stats)?,
                ));
            }
            let else_result = match else_result {
                Some(e) => Some(Box::new(rewrite_expr(engine, e, dict, now_ns, stats)?)),
                None => None,
            };
            Expr::Case {
                operand,
                whens: new_whens,
                else_result,
                ty: *ty,
            }
        }
        Expr::Cast {
            expr: inner,
            target,
        } => Expr::Cast {
            expr: Box::new(rewrite_expr(engine, inner, dict, now_ns, stats)?),
            target: *target,
        },
        Expr::Function { name, args, ty } => {
            let mut new_args = Vec::with_capacity(args.len());
            for a in args {
                new_args.push(rewrite_expr(engine, a, dict, now_ns, stats)?);
            }
            Expr::Function {
                name: name.clone(),
                args: new_args,
                ty: *ty,
            }
        }
        Expr::Extract { field, expr: inner } => Expr::Extract {
            field: field.clone(),
            expr: Box::new(rewrite_expr(engine, inner, dict, now_ns, stats)?),
        },
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => Expr::IsDistinctFrom {
            left: Box::new(rewrite_expr(engine, left, dict, now_ns, stats)?),
            right: Box::new(rewrite_expr(engine, right, dict, now_ns, stats)?),
            negated: *negated,
        },
        Expr::StrictNull { args, body, ty } => {
            let mut new_args = Vec::with_capacity(args.len());
            for a in args {
                new_args.push(rewrite_expr(engine, a, dict, now_ns, stats)?);
            }
            Expr::StrictNull {
                args: new_args,
                body: Box::new(rewrite_expr(engine, body, dict, now_ns, stats)?),
                ty: *ty,
            }
        }
    })
}

/// Rewrite subqueries in a `JOIN... ON` tree (derived/CTE bodies are
/// rewritten when they execute, via [`execute_query`]).
fn rewrite_source(
    engine: &crate::Engine,
    source: &SourcePlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<SourcePlan> {
    Ok(match source {
        SourcePlan::Join {
            left,
            right,
            join_type,
            on,
            using,
            output,
            tolerance_ns,
            strict,
            allow_following_asof,
            window,
        } => SourcePlan::Join {
            left: Box::new(rewrite_source(engine, left, dict, now_ns, stats)?),
            right: Box::new(rewrite_source(engine, right, dict, now_ns, stats)?),
            join_type: *join_type,
            on: match on {
                Some(e) => Some(rewrite_expr(engine, e, dict, now_ns, stats)?),
                None => None,
            },
            using: using.clone(),
            output: output.clone(),
            tolerance_ns: *tolerance_ns,
            strict: *strict,
            allow_following_asof: *allow_following_asof,
            window: match window {
                Some(w) => Some(WindowJoinPlan {
                    lo_offset_ns: w.lo_offset_ns,
                    hi_offset_ns: w.hi_offset_ns,
                    prevailing: w.prevailing,
                    left_time: rewrite_expr(engine, &w.left_time, dict, now_ns, stats)?,
                    right_time: rewrite_expr(engine, &w.right_time, dict, now_ns, stats)?,
                    left_width: w.left_width,
                }),
                None => None,
            },
        },
        other => other.clone(),
    })
}

/// Rewrite all expressions of one `SELECT` plan.
pub(super) fn rewrite_select_plan(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<SelectPlan> {
    let mut out = plan.clone();
    if let Some(w) = &plan.where_expr {
        out.where_expr = Some(rewrite_expr(engine, w, dict, now_ns, stats)?);
    }
    let mut new_group = Vec::with_capacity(plan.group_by.len());
    for e in &plan.group_by {
        new_group.push(rewrite_expr(engine, e, dict, now_ns, stats)?);
    }
    out.group_by = new_group;
    if let Some(h) = &plan.having {
        out.having = Some(rewrite_expr(engine, h, dict, now_ns, stats)?);
    }
    for item in &mut out.projection {
        let e = item.expr.clone();
        item.expr = rewrite_expr(engine, &e, dict, now_ns, stats)?;
    }
    for item in &mut out.order_by {
        let e = item.expr.clone();
        item.expr = rewrite_expr(engine, &e, dict, now_ns, stats)?;
    }
    for def in &mut out.aggregates {
        if let Some(a) = def.arg.clone() {
            def.arg = Some(rewrite_expr(engine, &a, dict, now_ns, stats)?);
        }
        for extra in &mut def.extra_args {
            let e = extra.clone();
            *extra = rewrite_expr(engine, &e, dict, now_ns, stats)?;
        }
    }
    if let Some(src) = &plan.source {
        out.source = Some(Box::new(rewrite_source(engine, src, dict, now_ns, stats)?));
    }
    Ok(out)
}

/// Rebuild `expr` with column indexes remapped through `map`
/// (`None` leaves the index unchanged; used only for indexes that
/// cannot occur in the expression being remapped).
pub(super) fn remap_expr_columns(expr: &Expr, map: &[Option<usize>]) -> Expr {
    // Flat AND/OR chains rebuild iteratively along the left spine
    // (Finding 8), preserving each spine node's own type.
    if let Expr::Binary { op, .. } = expr {
        if matches!(op, BinaryOp::And | BinaryOp::Or) {
            let target_op = *op;
            let is_and = matches!(target_op, BinaryOp::And);
            let mut operands: Vec<&Expr> = Vec::new();
            let mut tys: Vec<SqlType> = Vec::new();
            let mut cur = expr;
            while let Expr::Binary {
                op: spine_op,
                left,
                right,
                ty,
            } = cur
            {
                let same = (is_and && matches!(spine_op, BinaryOp::And))
                    || (!is_and && matches!(spine_op, BinaryOp::Or));
                if !same {
                    break;
                }
                tys.push(*ty);
                operands.push(right.as_ref());
                cur = left.as_ref();
            }
            operands.push(cur);
            operands.reverse();
            tys.reverse();
            let mut iter = operands.into_iter();
            let first = iter.next().expect("non-empty AND/OR spine");
            let mut acc = remap_expr_columns(first, map);
            for (operand, ty) in iter.zip(tys) {
                let rewritten = remap_expr_columns(operand, map);
                acc = Expr::Binary {
                    op: target_op,
                    left: Box::new(acc),
                    right: Box::new(rewritten),
                    ty,
                };
            }
            return acc;
        }
    }
    let remap = |e: &Expr| remap_expr_columns(e, map);
    match expr {
        Expr::Column { idx, name, ty } => Expr::Column {
            idx: map.get(*idx).copied().flatten().unwrap_or(*idx),
            name: name.clone(),
            ty: *ty,
        },
        Expr::Unary {
            op,
            expr: inner,
            ty,
        } => Expr::Unary {
            op: *op,
            expr: Box::new(remap(inner)),
            ty: *ty,
        },
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => Expr::Binary {
            op: *op,
            left: Box::new(remap(left)),
            right: Box::new(remap(right)),
            ty: *ty,
        },
        Expr::IsNull {
            expr: inner,
            negated,
        } => Expr::IsNull {
            expr: Box::new(remap(inner)),
            negated: *negated,
        },
        Expr::InList {
            expr: inner,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(remap(inner)),
            list: list.iter().map(&remap).collect(),
            negated: *negated,
        },
        Expr::Between {
            expr: inner,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(remap(inner)),
            low: Box::new(remap(low)),
            high: Box::new(remap(high)),
            negated: *negated,
        },
        Expr::Like {
            expr: inner,
            pattern,
            negated,
            case_insensitive,
        } => Expr::Like {
            expr: Box::new(remap(inner)),
            pattern: Box::new(remap(pattern)),
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => Expr::Case {
            operand: operand.as_ref().map(|o| Box::new(remap(o))),
            whens: whens.iter().map(|(c, r)| (remap(c), remap(r))).collect(),
            else_result: else_result.as_ref().map(|e| Box::new(remap(e))),
            ty: *ty,
        },
        Expr::Cast {
            expr: inner,
            target,
        } => Expr::Cast {
            expr: Box::new(remap(inner)),
            target: *target,
        },
        Expr::Function { name, args, ty } => Expr::Function {
            name: name.clone(),
            args: args.iter().map(&remap).collect(),
            ty: *ty,
        },
        Expr::Extract { field, expr: inner } => Expr::Extract {
            field: field.clone(),
            expr: Box::new(remap(inner)),
        },
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => Expr::IsDistinctFrom {
            left: Box::new(remap(left)),
            right: Box::new(remap(right)),
            negated: *negated,
        },
        other => other.clone(),
    }
}

/// Column indexes referenced by `expr`.
pub(super) fn expr_column_set(expr: &Expr) -> std::collections::BTreeSet<usize> {
    let mut out = std::collections::BTreeSet::new();
    expr.collect_columns(&mut out);
    out
}

/// Clone the recursive term with every `CteRef` to `name` rebound to
/// a `VALUES` relation holding the current working rows. A nested
/// recursive CTE of the same name shadows the outer one and is left
/// untouched.
pub(super) fn rewrite_recursive_ref(
    q: &QueryPlan,
    name: &str,
    out_names: &[String],
    out_types: &[SqlType],
    rows: &[Vec<Value>],
) -> QueryPlan {
    match q {
        QueryPlan::Select(sel) => {
            let mut sel = (**sel).clone();
            if let Some(src) = &mut sel.source {
                rewrite_recursive_source(src, name, out_names, out_types, rows);
            }
            QueryPlan::Select(Box::new(sel))
        }
        QueryPlan::Union(u) => {
            if u.recursive_name.as_deref() == Some(name) {
                return q.clone();
            }
            QueryPlan::Union(Box::new(UnionPlan {
                left: Box::new(rewrite_recursive_ref(
                    &u.left, name, out_names, out_types, rows,
                )),
                right: Box::new(rewrite_recursive_ref(
                    &u.right, name, out_names, out_types, rows,
                )),
                all: u.all,
                recursive_name: u.recursive_name.clone(),
                output_types: u.output_types.clone(),
                order_by: u.order_by.clone(),
                limit: u.limit,
                offset: u.offset,
            }))
        }
        QueryPlan::SetOp(s) => QueryPlan::SetOp(Box::new(SetOpPlan {
            left: Box::new(rewrite_recursive_ref(
                &s.left, name, out_names, out_types, rows,
            )),
            right: Box::new(rewrite_recursive_ref(
                &s.right, name, out_names, out_types, rows,
            )),
            op: s.op,
            all: s.all,
            output_types: s.output_types.clone(),
            order_by: s.order_by.clone(),
            limit: s.limit,
            offset: s.offset,
        })),
        QueryPlan::Values(_) => q.clone(),
    }
}

fn rewrite_recursive_source(
    src: &mut SourcePlan,
    name: &str,
    out_names: &[String],
    out_types: &[SqlType],
    rows: &[Vec<Value>],
) {
    match src {
        SourcePlan::CteRef { query, name: n, .. } if n == name => {
            let width = out_types.len();
            let mut values: Vec<Value> = Vec::with_capacity(rows.len() * width);
            for r in rows {
                values.extend(r.iter().cloned());
            }
            **query = QueryPlan::Values(Box::new(ValuesPlan {
                width,
                values,
                exprs: vec![None; rows.len() * width],
                output_types: out_types.to_vec(),
                output_names: out_names.to_vec(),
                order_by: Vec::new(),
                limit: None,
                offset: 0,
            }));
        }
        SourcePlan::CteRef { query, .. } => {
            **query = rewrite_recursive_ref(query, name, out_names, out_types, rows);
        }
        SourcePlan::Derived { query, .. } => {
            **query = rewrite_recursive_ref(query, name, out_names, out_types, rows);
        }
        SourcePlan::Join { left, right, .. } => {
            rewrite_recursive_source(left, name, out_names, out_types, rows);
            rewrite_recursive_source(right, name, out_names, out_types, rows);
        }
        SourcePlan::Table { .. } => {}
    }
}
