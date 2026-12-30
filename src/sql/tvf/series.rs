use super::*;
use crate::SqlType;

/// Hard cap on rows a single TVF/SRF expansion may materialise, on top
/// of the per-statement memory estimate in [`check_points`].
pub(super) const MAX_TVF_POINTS: u128 = 100_000;
/// Conservative per-row byte estimate for an expansion (AST nodes plus
/// the materialised relation row and its executor overhead).
pub(super) const TVF_ROW_BYTES: u128 = 256;

// ---------------------------------------------------------------------------
// Series / unnest row generation
// ---------------------------------------------------------------------------

pub(super) enum GenOut {
    /// Materialised literal rows (one expr per output column).
    Rows(Vec<Vec<sast::Expr>>),
    /// Zero rows; the single template row types the empty result.
    Empty(Vec<sast::Expr>),
}

pub(super) fn gen_series(
    args: &[ConstVal],
    limit: u64,
    null_is_int8: bool,
) -> Result<Option<(GenOut, String)>> {
    if args.len() < 2 || args.len() > 3 {
        return Ok(None);
    }
    let any_null = args.iter().any(ConstVal::is_null);
    // Integer overload: every non-null bound is an integer.
    let all_int = args
        .iter()
        .all(|a| matches!(a, ConstVal::Long(..) | ConstVal::Null));
    if all_int {
        if any_null {
            if args.iter().all(ConstVal::is_null) {
                return Ok(None);
            }
            let int4 = !null_is_int8
                && args.iter().all(|a| match a {
                    ConstVal::Null => true,
                    ConstVal::Long(_, i4) => *i4,
                    _ => false,
                });
            let template = cast_null(if int4 { dt_is_int4() } else { dt_is_int8() });
            return Ok(Some((
                GenOut::Empty(vec![template]),
                "generate_series".into(),
            )));
        }
        let lo = args[0].as_long().expect("checked");
        let hi = args[1].as_long().expect("checked");
        let int4 = args.iter().all(|a| matches!(a, ConstVal::Long(_, true)));
        let step: i64 = if args.len() == 3 {
            args[2].as_long().expect("checked")
        } else {
            1
        };
        if step == 0 {
            return Err(Error::TypeError("step size must not be zero".to_string()));
        }
        let span = (i128::from(hi) - i128::from(lo)).unsigned_abs();
        let step_abs = i128::from(step).unsigned_abs();
        let count: u128 = if (step > 0 && lo <= hi) || (step < 0 && lo >= hi) {
            span / step_abs + 1
        } else {
            0
        };
        check_points(count, limit, "generate_series")?;
        if count == 0 {
            // Wrong-direction bounds: typed zero-row result (leaving
            // this as Rows([]) would fall through to the legacy
            // rewrite, which disagrees).
            let template = cast_null(if int4 { dt_is_int4() } else { dt_is_int8() });
            return Ok(Some((
                GenOut::Empty(vec![template]),
                "generate_series".into(),
            )));
        }
        let mut rows = Vec::with_capacity(count as usize);
        for i in 0..count {
            let v = (i128::from(lo) + i128::from(step) * i as i128) as i64;
            rows.push(vec![const_to_expr(&ConstVal::Long(v, int4)).expect("long")]);
        }
        return Ok(Some((GenOut::Rows(rows), "generate_series".into())));
    }
    // Double-precision overload: at least one float argument and every
    // argument numeric (`generate_series(1.0, 2.0, 0.5)`), as
    // PostgreSQL's numeric/double series. Rows are emitted as
    // `value::double precision` literals so Describe reports FLOAT8.
    // The count is computed before any row is built (with a small
    // epsilon so an exactly-reachable endpoint is included despite
    // binary rounding, e.g. span 0.3 by step 0.1).
    let all_numeric = args
        .iter()
        .all(|a| matches!(a, ConstVal::Long(..) | ConstVal::Float(_) | ConstVal::Null));
    let any_float = args.iter().any(|a| matches!(a, ConstVal::Float(_)));
    if all_numeric && any_float {
        let dt_double = sast::DataType::Double(sast::ExactNumberInfo::None);
        if any_null {
            return Ok(Some((
                GenOut::Empty(vec![cast_null(dt_double)]),
                "generate_series".into(),
            )));
        }
        let num = |a: &ConstVal| -> f64 {
            match a {
                ConstVal::Long(v, _) => *v as f64,
                ConstVal::Float(f) => *f,
                _ => 0.0,
            }
        };
        let lo = num(&args[0]);
        let hi = num(&args[1]);
        let step: f64 = if args.len() == 3 { num(&args[2]) } else { 1.0 };
        if step == 0.0 {
            return Err(Error::TypeError("step size must not be zero".to_string()));
        }
        let directed = (step > 0.0 && lo <= hi) || (step < 0.0 && lo >= hi);
        if !directed {
            return Ok(Some((
                GenOut::Empty(vec![cast_null(dt_double)]),
                "generate_series".into(),
            )));
        }
        let ratio = (hi - lo).abs() / step.abs() + 1e-9;
        if !ratio.is_finite() || ratio > MAX_TVF_POINTS as f64 {
            // The exact count may be astronomically large (or the
            // ratio infinite); refuse by lower bound, not by an
            // invented exact count (#103).
            check_points_at_least(MAX_TVF_POINTS + 1, limit, "generate_series")?;
        }
        let count = ratio.floor() as u128 + 1;
        check_points(count, limit, "generate_series")?;
        let mut rows = Vec::with_capacity(count as usize);
        for i in 0..count {
            let v = lo + step * i as f64;
            rows.push(vec![cast_to(
                sast::Expr::Value(sast::Value::Number(format!("{v}"), false).into()),
                dt_double.clone(),
            )]);
        }
        return Ok(Some((GenOut::Rows(rows), "generate_series".into())));
    }
    // Timestamp overload (dates cast to timestamp, as in PostgreSQL).
    // PostgreSQL requires the step argument for timestamps. A
    // TIMESTAMPTZ bound selects the timestamptz overload: plain
    // timestamp/date bounds read in the session zone, month/day
    // steps advance the zone wall clock, time-only steps are
    // absolute (so an hourly series includes the repeated fall-back
    // hour), and rows are typed timestamptz.
    if args.len() != 3 {
        return Ok(None);
    }
    // PostgreSQL overload resolution via the one shared planner rule
    // (`resolve_temporal_ty`, #650): timestamptz bound wins; else a
    // typed plain timestamp bound selects the plain overload (its
    // text partner's offset is then ignored); DATE/untyped bounds
    // resolve timestamptz.
    let bound_tys: [SqlType; 2] = [
        match &args[0] {
            ConstVal::TimestampTz(_) => SqlType::TimestampTz,
            ConstVal::Timestamp(_) => SqlType::Timestamp,
            ConstVal::Date(_) => SqlType::Date,
            ConstVal::Null => SqlType::Null,
            _ => SqlType::Text,
        },
        match &args[1] {
            ConstVal::TimestampTz(_) => SqlType::TimestampTz,
            ConstVal::Timestamp(_) => SqlType::Timestamp,
            ConstVal::Date(_) => SqlType::Date,
            ConstVal::Null => SqlType::Null,
            _ => SqlType::Text,
        },
    ];
    let is_tz = crate::sql::plan::resolve_temporal_ty(&bound_tys) == SqlType::TimestampTz;
    let ts_args_ok = matches!(
        args[0],
        ConstVal::Timestamp(_)
            | ConstVal::TimestampTz(_)
            | ConstVal::Date(_)
            | ConstVal::Text(_)
            | ConstVal::Null
    ) && matches!(
        args[1],
        ConstVal::Timestamp(_)
            | ConstVal::TimestampTz(_)
            | ConstVal::Date(_)
            | ConstVal::Text(_)
            | ConstVal::Null
    ) && matches!(args[2], ConstVal::Interval(_) | ConstVal::Null);
    if !ts_args_ok {
        return Ok(None);
    }
    let template = if is_tz {
        dt_timestamptz()
    } else {
        dt_timestamp()
    };
    let mk = |ns: i64| -> ConstVal {
        if is_tz {
            ConstVal::TimestampTz(ns)
        } else {
            ConstVal::Timestamp(ns)
        }
    };
    if any_null {
        return Ok(Some((
            GenOut::Empty(vec![cast_null(template)]),
            "generate_series".into(),
        )));
    }
    let zone = super::super::tz::current_zone();
    // Untyped text bounds parse under the resolved overload; an
    // unparseable bound declines the expansion (Ok(None) below via
    // the `bound` Option), leaving the planner to report it.
    let bound = |a: &ConstVal| -> Option<i64> {
        match a {
            ConstVal::Text(t) => {
                if is_tz {
                    parse_timestamptz_ns(t, zone.clone()).ok()
                } else {
                    parse_timestamp_ns(t).ok()
                }
            }
            _ => {
                let ns = a.as_ts_ns()?;
                Some(if is_tz && !matches!(a, ConstVal::TimestampTz(_)) {
                    zone.wall_to_utc(ns)
                } else {
                    ns
                })
            }
        }
    };
    let (Some(lo), Some(hi)) = (bound(&args[0]), bound(&args[1])) else {
        return Ok(None);
    };
    let ConstVal::Interval(step) = &args[2] else {
        return Ok(None);
    };
    if step.months == 0 && step.days == 0 && step.ns == 0 {
        return Err(Error::TypeError("step size must not be zero".to_string()));
    }
    if step.months == 0 && step.days == 0 {
        let count: u128 = if step.ns > 0 && lo <= hi {
            ((i128::from(hi) - i128::from(lo)) / i128::from(step.ns) + 1) as u128
        } else if step.ns < 0 && lo >= hi {
            ((i128::from(lo) - i128::from(hi)) / i128::from(-step.ns) + 1) as u128
        } else {
            0
        };
        check_points(count, limit, "generate_series")?;
        if count == 0 {
            return Ok(Some((
                GenOut::Empty(vec![cast_null(template)]),
                "generate_series".into(),
            )));
        }
        let mut rows = Vec::with_capacity(count as usize);
        for i in 0..count {
            let ns = (i128::from(lo) + i128::from(step.ns) * i as i128) as i64;
            rows.push(vec![const_to_expr(&mk(ns)).expect("ts")]);
        }
        return Ok(Some((GenOut::Rows(rows), "generate_series".into())));
    }
    // Calendar step: iterate, capped (the count is not known ahead).
    // TIMESTAMPTZ steps go through the zone-aware addition (months
    // and days on the wall clock, time absolute).
    let step_pg = super::super::tz::PgInterval {
        months: step.months,
        days: step.days,
        ns: step.ns,
    };
    let advance = |cur: i64| -> Option<i64> {
        if is_tz {
            super::super::tz::add_interval_to_instant(cur, step_pg, zone.clone()).ok()
        } else {
            add_interval(cur, step)
        }
    };
    let first = advance(lo);
    let Some(first) = first else { return Ok(None) };
    if first == lo {
        return Err(Error::TypeError("step size must not be zero".to_string()));
    }
    let positive = first > lo;
    let mut rows: Vec<Vec<sast::Expr>> = Vec::new();
    let mut cur = lo;
    loop {
        if positive && cur > hi {
            break;
        }
        if !positive && cur < hi {
            break;
        }
        if rows.len() as u128 >= MAX_TVF_POINTS {
            // At least one row past the cap is still coming; state
            // the lower bound that is actually known (#103).
            check_points_at_least(MAX_TVF_POINTS + 1, limit, "generate_series")?;
            return Err(Error::ResultTooLarge(format!(
                "generate_series would produce more than {MAX_TVF_POINTS} rows, \
                 exceeding the {MAX_TVF_POINTS}-row expansion cap"
            )));
        }
        rows.push(vec![const_to_expr(&mk(cur)).expect("ts")]);
        let Some(next) = advance(cur) else {
            return Ok(None);
        };
        if next == cur || (positive && next < cur) || (!positive && next > cur) {
            // Non-progressing calendar step: PostgreSQL would loop;
            // refuse with the memory/termination guard instead.
            return Err(Error::ResultTooLarge(
                "generate_series step does not advance toward the stop value".to_string(),
            ));
        }
        cur = next;
    }
    check_points(rows.len() as u128, limit, "generate_series")?;
    if rows.is_empty() {
        return Ok(Some((
            GenOut::Empty(vec![cast_null(template)]),
            "generate_series".into(),
        )));
    }
    Ok(Some((GenOut::Rows(rows), "generate_series".into())))
}

/// Typed empty template for `unnest(ARRAY[]::int[])` shapes: the cast
/// on the (empty) array argument names the element type.
fn array_cast_template(expr: &sast::Expr) -> Option<sast::Expr> {
    match strip_nested(expr) {
        sast::Expr::Cast { data_type, .. } => {
            let head = data_type.to_string().to_ascii_uppercase();
            let head = head.rsplit('.').next().unwrap_or(&head).trim();
            let dt = if head.contains("BIGINT") || head.contains("INT8") {
                dt_is_int8()
            } else if head.contains("SMALLINT") {
                sast::DataType::SmallInt(None)
            } else if head.contains("INT") {
                dt_is_int4()
            } else if head.contains("TIMESTAMP") {
                dt_timestamp()
            } else if head.contains("DATE") {
                sast::DataType::Date
            } else if head.contains("DOUBLE") {
                sast::DataType::Double(sast::ExactNumberInfo::None)
            } else if head.contains("REAL") || head.contains("FLOAT") {
                sast::DataType::Float(sast::ExactNumberInfo::None)
            } else if head.contains("BOOL") {
                sast::DataType::Boolean
            } else if head.contains("OID") {
                // pg_dump emits `unnest('{}'::pg_catalog.oid[])` to feed
                // table OIDs to its catalog queries. We model oid as Long.
                dt_is_int8()
            } else if head.contains("TEXT") || head.contains("CHAR") {
                sast::DataType::Varchar(None)
            } else {
                return None;
            };
            Some(cast_null(dt))
        }
        _ => None,
    }
}

fn gen_unnest(
    args: &[ConstVal],
    arg_exprs: &[sast::Expr],
    limit: u64,
) -> Result<Option<(GenOut, Vec<String>)>> {
    if args.is_empty() {
        return Ok(None);
    }
    // A whole-array parameter reaches us as PostgreSQL array text
    // (`'{1,2,3}'`, possibly via a cast the folder already handled);
    // parse it like the cast path does.
    let mut arrays: Vec<Vec<ConstVal>> = Vec::with_capacity(args.len());
    for a in args {
        match a {
            ConstVal::Array(v) => arrays.push(v.clone()),
            ConstVal::Text(t) => match parse_array_text_const(t.trim()) {
                Some(v) => arrays.push(v),
                None => return Ok(None),
            },
            _ => return Ok(None),
        }
    }
    let names: Vec<String> = vec!["unnest".to_string(); args.len()];
    let max_len = arrays.iter().map(|v| v.len()).max().unwrap_or(0);
    if max_len == 0 {
        let mut template = Vec::with_capacity(args.len());
        for e in arg_exprs {
            match array_cast_template(e) {
                Some(t) => template.push(t),
                None => return Ok(None),
            }
        }
        return Ok(Some((GenOut::Empty(template), names)));
    }
    check_points(max_len as u128, limit, "unnest")?;
    let mut rows = Vec::with_capacity(max_len);
    for i in 0..max_len {
        let mut row = Vec::with_capacity(arrays.len());
        for arr in &arrays {
            let v = arr.get(i).cloned().unwrap_or(ConstVal::Null);
            match const_to_expr(&v) {
                Some(e) => row.push(e),
                None => return Ok(None),
            }
        }
        rows.push(row);
    }
    // Array literals are homogeneous in PostgreSQL; our literal rows
    // keep each element's own type, and the planner's UNION type
    // resolution refuses a genuinely mixed array rather than guessing.
    Ok(Some((GenOut::Rows(rows), names)))
}

/// Evaluate constant arguments and dispatch to the series/unnest
/// generators. `None` means "not a constant TVF we expand" (the
/// caller leaves the node for the legacy rewrite / planner).
pub(super) fn gen_tvf_rows(
    fname: &str,
    arg_exprs: &[sast::Expr],
    limit: u64,
) -> Result<Option<(GenOut, Vec<String>)>> {
    let mut consts: Vec<ConstVal> = Vec::with_capacity(arg_exprs.len());
    for e in arg_exprs {
        match eval_const(e) {
            Some(c) => consts.push(c),
            None => return Ok(None),
        }
    }
    // A `NULL::bigint` bound lost its flavour in constant folding;
    // recover it (PostgreSQL would pick the int8 overload).
    let null_is_int8 = arg_exprs.iter().any(|e| {
        matches!(strip_nested(e), sast::Expr::Cast { data_type, expr: inner, .. }
        if {
            let t = data_type.to_string().to_ascii_uppercase();
            (t.contains("BIGINT") || t.contains("INT8"))
                && matches!(eval_const(inner), Some(ConstVal::Null))
        })
    });
    match fname {
        "generate_series" => match gen_series(&consts, limit, null_is_int8)? {
            Some((out, name)) => Ok(Some((out, vec![name]))),
            None => Ok(None),
        },
        "unnest" => gen_unnest(&consts, arg_exprs, limit),
        _ => Ok(None),
    }
}

/// Build a derived-table query of literal rows (balanced `UNION ALL`
/// of `SELECT`s, like the legacy integer-series rewrite). `col_names`
/// names the output columns; `Empty(template)` builds a typed
/// zero-row query from the template row.
pub(super) fn build_union_query(gen: &GenOut, col_names: &[String]) -> Option<sast::Query> {
    let (rows, template): (&[Vec<sast::Expr>], Option<&[sast::Expr]>) = match gen {
        GenOut::Rows(r) => (r.as_slice(), None),
        GenOut::Empty(t) => (&[], Some(t.as_slice())),
    };
    let first_row: &[sast::Expr] = if rows.is_empty() { template? } else { &rows[0] };
    if first_row.len() != col_names.len() {
        return None;
    }
    let items: Vec<String> = first_row
        .iter()
        .zip(col_names.iter())
        .map(|(e, c)| format!("{e} AS {c}"))
        .collect();
    let sql = if rows.is_empty() {
        format!("SELECT {} WHERE false", items.join(", "))
    } else {
        format!("SELECT {}", items.join(", "))
    };
    let dialect = GenericDialect {};
    let parsed = Parser::parse_sql(&dialect, &sql).ok()?;
    let template_q = match parsed.into_iter().next()? {
        sast::Statement::Query(q) => *q,
        _ => return None,
    };
    let template_body = template_q.body.clone();
    let mut bodies: Vec<sast::SetExpr> = Vec::new();
    if rows.is_empty() {
        bodies.push(*template_body);
    } else {
        for row in rows {
            let mut body = template_body.clone();
            if let sast::SetExpr::Select(sel) = &mut *body {
                for (item, e) in sel.projection.iter_mut().zip(row.iter()) {
                    if let sast::SelectItem::ExprWithAlias { expr, .. } = item {
                        *expr = e.clone();
                    }
                }
            }
            bodies.push(*body);
        }
    }
    let mut outer = template_q;
    outer.body = combine_union_halving(bodies)?;
    Some(outer)
}

/// Combine row bodies into one `UNION ALL` tree by recursive
/// halving. The tree shape is balanced (depth log2 n) *and*
/// order-preserving: a FIFO queue combine rotates the output
/// (`pop_front` twice, `push_back` the combined node) and scrambles
/// row order for `generate_series` (5..10,1..4 instead of 1..10).
fn combine_union_halving(mut bodies: Vec<sast::SetExpr>) -> Option<Box<sast::SetExpr>> {
    match bodies.len() {
        0 => None,
        1 => bodies.into_iter().next().map(Box::new),
        n => {
            let right = bodies.split_off(n / 2);
            let left = combine_union_halving(bodies)?;
            let right = combine_union_halving(right)?;
            Some(Box::new(sast::SetExpr::SetOperation {
                left,
                right,
                op: sast::SetOperator::Union,
                set_quantifier: sast::SetQuantifier::All,
            }))
        }
    }
}
