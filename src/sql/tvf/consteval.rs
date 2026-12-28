use super::*;

// ---------------------------------------------------------------------------
// Constant folding (TVF arguments)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub(super) struct IntervalVal {
    pub(super) months: i64,
    /// Whole days (calendar part for TIMESTAMPTZ series steps:
    /// PostgreSQL adds an interval's day field on the zone wall
    /// clock, while its time part is absolute).
    pub(super) days: i64,
    pub(super) ns: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum ConstVal {
    Null,
    /// `int4` marks plain integer literals that fit in `INTEGER`
    /// (PostgreSQL's `generate_series(int, int)` overload); explicit
    /// `::bigint` casts clear it.
    Long(i64, bool),
    Float(f64),
    Text(String),
    Bool(bool),
    Timestamp(i64),
    TimestampTz(i64),
    Date(i64),
    Interval(IntervalVal),
    Array(Vec<ConstVal>),
}

impl ConstVal {
    pub(super) fn is_null(&self) -> bool {
        matches!(self, ConstVal::Null)
    }
    pub(super) fn as_long(&self) -> Option<i64> {
        match self {
            ConstVal::Long(v, _) => Some(*v),
            _ => None,
        }
    }
    pub(super) fn as_ts_ns(&self) -> Option<i64> {
        match self {
            ConstVal::Timestamp(ns) | ConstVal::TimestampTz(ns) | ConstVal::Date(ns) => Some(*ns),
            _ => None,
        }
    }
}

fn number_const(text: &str) -> Option<ConstVal> {
    if let Ok(v) = text.parse::<i64>() {
        return Some(ConstVal::Long(v, i32::try_from(v).is_ok()));
    }
    // Magnitude of i64::MIN (handled by the unary-minus caller) and
    // other out-of-range integers stay unfolded (left to fail later).
    if text.contains('.') || text.contains('e') || text.contains('E') {
        let f: f64 = text.parse().ok()?;
        if f.is_finite() {
            return Some(ConstVal::Float(f));
        }
    }
    None
}

/// Parse a PostgreSQL interval text into calendar months + fixed ns,
/// delegating to the shared engine parser so whole days are not
/// folded out of the time field (a `'24 hours'` step stays an
/// absolute 24-hour duration; `'1 day'` stays a calendar day).
pub(super) fn parse_interval_full(text: &str) -> Option<IntervalVal> {
    super::super::tz::parse_interval_full(text).map(|iv| IntervalVal {
        months: iv.months,
        days: iv.days,
        ns: iv.ns,
    })
}

fn interval_const_text(text: &str) -> Option<ConstVal> {
    parse_interval_full(text).map(ConstVal::Interval)
}

pub(super) fn eval_const(expr: &sast::Expr) -> Option<ConstVal> {
    match expr {
        sast::Expr::Nested(inner) => eval_const(inner),
        sast::Expr::Value(v) => match &v.value {
            sast::Value::Number(text, _) => number_const(text),
            sast::Value::Boolean(b) => Some(ConstVal::Bool(*b)),
            sast::Value::Null => Some(ConstVal::Null),
            _ => v.clone().into_string().map(ConstVal::Text),
        },
        sast::Expr::TypedString(ts) => {
            let text = ts.value.clone().into_string()?;
            eval_typed_text(&ts.data_type.to_string(), &text)
        }
        sast::Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => eval_cast(eval_const(inner)?, data_type, inner),
        sast::Expr::UnaryOp { op, expr: inner } => {
            // i64::MIN arrives as -(9223372036854775808).
            if matches!(op, sast::UnaryOperator::Minus) {
                if let sast::Expr::Value(v) = strip_nested(inner) {
                    if let sast::Value::Number(text, _) = &v.value {
                        if let Ok(mag) = text.parse::<i128>() {
                            if let Ok(n) = i64::try_from(-mag) {
                                return Some(ConstVal::Long(n, i32::try_from(n).is_ok()));
                            }
                        }
                        // A float magnitude (`-0.5`) falls through to
                        // the generic negation below.
                        if !text.contains(['.', 'e', 'E']) {
                            return None;
                        }
                    }
                }
            }
            let v = eval_const(inner)?;
            match (op, &v) {
                (sast::UnaryOperator::Plus, _) => Some(v),
                (sast::UnaryOperator::Minus, ConstVal::Long(x, i4)) => {
                    x.checked_neg().map(|n| ConstVal::Long(n, *i4))
                }
                (sast::UnaryOperator::Minus, ConstVal::Float(f)) => Some(ConstVal::Float(-f)),
                (sast::UnaryOperator::Minus, ConstVal::Interval(iv)) => {
                    Some(ConstVal::Interval(IntervalVal {
                        months: iv.months.checked_neg()?,
                        days: iv.days.checked_neg()?,
                        ns: iv.ns.checked_neg()?,
                    }))
                }
                _ => None,
            }
        }
        sast::Expr::BinaryOp { left, op, right } => {
            eval_binary(eval_const(left)?, op.clone(), eval_const(right)?)
        }
        sast::Expr::Array(arr) => {
            let mut out = Vec::with_capacity(arr.elem.len());
            for e in &arr.elem {
                out.push(eval_const(e)?);
            }
            Some(ConstVal::Array(out))
        }
        sast::Expr::Interval(_) => {
            let shown = expr.to_string();
            let first = shown.find('\'')?;
            let last = shown.rfind('\'')?;
            if last <= first {
                return None;
            }
            interval_const_text(&shown[first + 1..last].replace("''", "'"))
        }
        _ => None,
    }
}

fn eval_typed_text(data_type: &str, text: &str) -> Option<ConstVal> {
    let head = data_type.to_ascii_uppercase();
    let head = head.rsplit('.').next().unwrap_or(&head).trim();
    if head.starts_with("TIMESTAMPTZ") || head.contains("WITH TIME ZONE") {
        // Offset-less text reads in the session zone.
        parse_timestamptz_ns(text, super::super::tz::current_zone())
            .ok()
            .map(ConstVal::TimestampTz)
    } else if head.starts_with("TIMESTAMP") {
        parse_timestamp_ns(text).ok().map(ConstVal::Timestamp)
    } else if head.starts_with("DATE") {
        parse_date_ns(text).ok().map(ConstVal::Date)
    } else if head.starts_with("INTERVAL") {
        interval_const_text(text)
    } else if head.starts_with("BIGINT") || head.starts_with("INT8") || head.starts_with("LONG") {
        text.parse::<i64>().ok().map(|v| ConstVal::Long(v, false))
    } else if head.starts_with("INT") || head.starts_with("INTEGER") || head.starts_with("SMALLINT")
    {
        text.parse::<i64>().ok().map(|v| ConstVal::Long(v, true))
    } else if head.starts_with("DOUBLE") || head.starts_with("FLOAT") || head.starts_with("REAL") {
        text.parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .map(ConstVal::Float)
    } else if head.starts_with("BOOL") {
        match text.trim().to_ascii_lowercase().as_str() {
            "true" | "t" | "yes" | "on" | "1" => Some(ConstVal::Bool(true)),
            "false" | "f" | "no" | "off" | "0" => Some(ConstVal::Bool(false)),
            _ => None,
        }
    } else if head.starts_with("TEXT")
        || head.starts_with("VARCHAR")
        || head.starts_with("CHAR")
        || head.starts_with("CHARACTER")
    {
        Some(ConstVal::Text(text.to_string()))
    } else {
        None
    }
}

fn eval_cast(
    inner: ConstVal,
    data_type: &sast::DataType,
    inner_expr: &sast::Expr,
) -> Option<ConstVal> {
    // A cast of NULL is NULL whatever the target type (the int4/int8
    // flavour of a NULL series bound is recovered separately in
    // `gen_tvf_rows` from the cast spelling).
    if matches!(inner, ConstVal::Null) {
        return Some(ConstVal::Null);
    }
    let head_full = data_type.to_string().to_ascii_uppercase();
    let head = head_full
        .rsplit('.')
        .next()
        .unwrap_or(&head_full)
        .trim()
        .to_string();
    // Array casts: `ARRAY[...]::int[]`, `'{1,2}'::bigint[]`.
    if head.ends_with("[]") {
        return match &inner {
            ConstVal::Array(_) => {
                let _ = inner_expr;
                Some(inner)
            }
            ConstVal::Text(text) => parse_array_text_const(text).map(|elems| {
                // Keep the cast's element flavour: `::bigint[]`
                // elements stay int8 (not int4), `::double
                // precision[]` elements become floats.
                let elems = if head.contains("BIGINT") || head.contains("INT8") {
                    elems
                        .into_iter()
                        .map(|e| match e {
                            ConstVal::Long(v, _) => ConstVal::Long(v, false),
                            other => other,
                        })
                        .collect()
                } else if head.contains("DOUBLE") || head.contains("FLOAT8") {
                    elems
                        .into_iter()
                        .map(|e| match e {
                            ConstVal::Long(v, _) => ConstVal::Float(v as f64),
                            other => other,
                        })
                        .collect()
                } else {
                    elems
                };
                ConstVal::Array(elems)
            }),
            _ => None,
        };
    }
    if head.contains("TIMESTAMPTZ") || head.contains("WITH TIME ZONE") {
        let zone = super::super::tz::current_zone();
        return match &inner {
            ConstVal::TimestampTz(ns) => Some(ConstVal::TimestampTz(*ns)),
            // Plain timestamp/date -> timestamptz reads the wall
            // time in the session zone.
            ConstVal::Timestamp(ns) | ConstVal::Date(ns) => {
                Some(ConstVal::TimestampTz(zone.wall_to_utc(*ns)))
            }
            ConstVal::Text(t) => parse_timestamptz_ns(t, zone)
                .ok()
                .map(ConstVal::TimestampTz),
            _ => None,
        };
    }
    if head.contains("TIMESTAMP") {
        return match &inner {
            ConstVal::Timestamp(ns) => Some(ConstVal::Timestamp(*ns)),
            ConstVal::TimestampTz(ns) => Some(ConstVal::Timestamp(*ns)),
            ConstVal::Date(ns) => Some(ConstVal::Timestamp(*ns)),
            ConstVal::Text(t) => parse_timestamp_ns(t).ok().map(ConstVal::Timestamp),
            _ => None,
        };
    }
    if head == "DATE" || head.starts_with("DATE(") {
        return match &inner {
            ConstVal::Date(ns) => Some(ConstVal::Date(*ns)),
            ConstVal::TimestampTz(ns) => {
                let wall = super::super::tz::current_zone().utc_to_wall(*ns);
                Some(ConstVal::Date(wall - wall.rem_euclid(NS_PER_DAY)))
            }
            ConstVal::Timestamp(ns) => Some(ConstVal::Date(ns - ns.rem_euclid(NS_PER_DAY))),
            ConstVal::Text(t) => parse_date_ns(t).ok().map(ConstVal::Date),
            _ => None,
        };
    }
    if head.starts_with("INTERVAL") {
        return match &inner {
            ConstVal::Interval(_) => Some(inner),
            ConstVal::Text(t) => interval_const_text(t),
            _ => None,
        };
    }
    if head.starts_with("BIGINT") || head.starts_with("INT8") {
        return match &inner {
            ConstVal::Long(v, _) => Some(ConstVal::Long(*v, false)),
            ConstVal::Text(t) => t
                .trim()
                .parse::<i64>()
                .ok()
                .map(|v| ConstVal::Long(v, false)),
            _ => None,
        };
    }
    if head.starts_with("INT") || head.starts_with("INTEGER") || head.starts_with("SMALLINT") {
        return match &inner {
            ConstVal::Long(v, _) => Some(ConstVal::Long(*v, true)),
            ConstVal::Text(t) => t
                .trim()
                .parse::<i64>()
                .ok()
                .map(|v| ConstVal::Long(v, true)),
            _ => None,
        };
    }
    if head.starts_with("DOUBLE") || head.starts_with("FLOAT") || head.starts_with("REAL") {
        return match &inner {
            ConstVal::Float(f) => Some(ConstVal::Float(*f)),
            ConstVal::Long(v, _) => Some(ConstVal::Float(*v as f64)),
            ConstVal::Text(t) => t
                .trim()
                .parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .map(ConstVal::Float),
            _ => None,
        };
    }
    if head.starts_with("BOOL") {
        return match &inner {
            ConstVal::Bool(_) => Some(inner),
            ConstVal::Text(t) => eval_typed_text("boolean", t),
            _ => None,
        };
    }
    if head.starts_with("TEXT")
        || head.starts_with("VARCHAR")
        || head.starts_with("CHAR")
        || head.starts_with("CHARACTER")
        || head.starts_with("NAME")
    {
        return match &inner {
            ConstVal::Text(_) => Some(inner),
            ConstVal::Long(v, _) => Some(ConstVal::Text(v.to_string())),
            ConstVal::Timestamp(ns) => Some(ConstVal::Text(format_timestamp_ns(*ns))),
            ConstVal::Date(ns) => Some(ConstVal::Text(format_date_ns(*ns))),
            ConstVal::Bool(b) => Some(ConstVal::Text(if *b {
                "true".into()
            } else {
                "false".into()
            })),
            _ => None,
        };
    }
    if head.starts_with("NUMERIC") || head.starts_with("DECIMAL") {
        return match &inner {
            ConstVal::Long(v, _) => Some(ConstVal::Float(*v as f64)),
            ConstVal::Float(_) => Some(inner),
            ConstVal::Text(t) => t
                .trim()
                .parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .map(ConstVal::Float),
            _ => None,
        };
    }
    None
}

pub(super) fn parse_array_text_const(text: &str) -> Option<Vec<ConstVal>> {
    let inner = text.trim().strip_prefix('{')?.strip_suffix('}')?;
    if inner.trim().is_empty() {
        return Some(Vec::new());
    }
    let mut out = Vec::new();
    for raw in inner.split(',') {
        let tok = raw.trim();
        let quoted = tok.len() >= 2 && tok.starts_with('"') && tok.ends_with('"');
        let tok = if quoted { &tok[1..tok.len() - 1] } else { tok };
        if !quoted && tok.eq_ignore_ascii_case("null") {
            out.push(ConstVal::Null);
        } else if let Ok(v) = tok.parse::<i64>() {
            out.push(ConstVal::Long(v, i32::try_from(v).is_ok()));
        } else if let Ok(f) = tok.parse::<f64>() {
            if !f.is_finite() {
                return None;
            }
            out.push(ConstVal::Float(f));
        } else if tok.eq_ignore_ascii_case("true") {
            out.push(ConstVal::Bool(true));
        } else if tok.eq_ignore_ascii_case("false") {
            out.push(ConstVal::Bool(false));
        } else {
            out.push(ConstVal::Text(tok.to_string()));
        }
    }
    Some(out)
}

fn eval_binary(l: ConstVal, op: sast::BinaryOperator, r: ConstVal) -> Option<ConstVal> {
    use sast::BinaryOperator as B;
    match (op, &l, &r) {
        (B::Plus, ConstVal::Long(a, x), ConstVal::Long(b, y)) => {
            a.checked_add(*b).map(|v| ConstVal::Long(v, *x && *y))
        }
        (B::Minus, ConstVal::Long(a, x), ConstVal::Long(b, y)) => {
            a.checked_sub(*b).map(|v| ConstVal::Long(v, *x && *y))
        }
        (B::Multiply, ConstVal::Long(a, x), ConstVal::Long(b, y)) => {
            a.checked_mul(*b).map(|v| ConstVal::Long(v, *x && *y))
        }
        (B::Divide, ConstVal::Long(a, x), ConstVal::Long(b, y)) => {
            if *b == 0 {
                None
            } else {
                a.checked_div(*b).map(|v| ConstVal::Long(v, *x && *y))
            }
        }
        (B::Plus, ConstVal::Timestamp(ns), ConstVal::Interval(iv))
        | (B::Plus, ConstVal::Interval(iv), ConstVal::Timestamp(ns)) => {
            add_interval(*ns, iv).map(ConstVal::Timestamp)
        }
        (B::Plus, ConstVal::Date(ns), ConstVal::Interval(iv))
        | (B::Plus, ConstVal::Interval(iv), ConstVal::Date(ns)) => {
            add_interval(*ns, iv).map(ConstVal::Timestamp)
        }
        (B::Minus, ConstVal::Timestamp(ns), ConstVal::Interval(iv)) => {
            let neg = IntervalVal {
                months: iv.months.checked_neg()?,
                days: iv.days.checked_neg()?,
                ns: iv.ns.checked_neg()?,
            };
            add_interval(*ns, &neg).map(ConstVal::Timestamp)
        }
        (B::Minus, ConstVal::Timestamp(a), ConstVal::Timestamp(b)) => a.checked_sub(*b).map(|ns| {
            ConstVal::Interval(IntervalVal {
                months: 0,
                days: 0,
                ns,
            })
        }),
        (B::Minus, ConstVal::Date(a), ConstVal::Date(b)) => a
            .checked_sub(*b)
            .map(|ns| ConstVal::Long(ns / NS_PER_DAY, true)),
        (B::Plus, ConstVal::Interval(a), ConstVal::Interval(b)) => {
            Some(ConstVal::Interval(IntervalVal {
                months: a.months.checked_add(b.months)?,
                days: a.days.checked_add(b.days)?,
                ns: a.ns.checked_add(b.ns)?,
            }))
        }
        (B::Minus, ConstVal::Interval(a), ConstVal::Interval(b)) => {
            Some(ConstVal::Interval(IntervalVal {
                months: a.months.checked_sub(b.months)?,
                days: a.days.checked_sub(b.days)?,
                ns: a.ns.checked_sub(b.ns)?,
            }))
        }
        _ => None,
    }
}

/// PostgreSQL timestamp + interval: calendar months first (day
/// clamped to the target month's length), then the fixed remainder.
pub(super) fn add_interval(ns: i64, step: &IntervalVal) -> Option<i64> {
    let fixed = step.days.checked_mul(NS_PER_DAY)?.checked_add(step.ns)?;
    if step.months == 0 {
        return ns.checked_add(fixed);
    }
    let days = ns.div_euclid(NS_PER_DAY);
    let tod = ns.rem_euclid(NS_PER_DAY);
    let (y, m, d) = civil_from_days(days);
    let total_months = i128::from(y) * 12 + i128::from(m) - 1 + i128::from(step.months);
    let ny = i64::try_from(total_months.div_euclid(12)).ok()?;
    let nm = i64::try_from(total_months.rem_euclid(12)).ok()? + 1;
    let first_next = days_from_civil(ny, nm + 1, 1);
    let dim = first_next - days_from_civil(ny, nm, 1);
    let nd = i64::from(d).min(dim);
    let base = days_from_civil(ny, nm, nd)
        .checked_mul(NS_PER_DAY)?
        .checked_add(tod)?;
    base.checked_add(fixed)
}

/// Format `ns` preserving sub-microsecond digits (the engine's own
/// formatter stops at microseconds).
fn format_ts_full(ns: i64) -> String {
    let base = format_timestamp_ns(ns);
    let extra = ns.rem_euclid(1_000);
    if extra == 0 {
        base
    } else {
        format!("{base}{extra:03}")
    }
}

pub(super) fn const_to_expr(v: &ConstVal) -> Option<sast::Expr> {
    Some(match v {
        ConstVal::Null => null_lit(),
        ConstVal::Long(x, int4) => {
            let lit = long_lit(*x);
            if *int4 && i32::try_from(*x).is_ok() {
                cast_to(lit, dt_is_int4())
            } else if i32::try_from(*x).is_ok() {
                // int8-flavoured values stay bigint even when small
                // (a bare literal would be typed `integer`).
                cast_to(lit, dt_is_int8())
            } else {
                lit
            }
        }
        ConstVal::Float(f) => {
            if !f.is_finite() {
                return None;
            }
            sast::Expr::Value(sast::Value::Number(format!("{f}"), false).into())
        }
        ConstVal::Text(s) => {
            sast::Expr::Value(sast::Value::SingleQuotedString(s.replace('\'', "''")).into())
        }
        ConstVal::Bool(b) => bool_lit(*b),
        ConstVal::Timestamp(ns) => sast::Expr::TypedString(sast::TypedString {
            data_type: dt_timestamp(),
            value: sast::Value::SingleQuotedString(format_ts_full(*ns)).into(),
            uses_odbc_syntax: false,
        }),
        ConstVal::TimestampTz(ns) => sast::Expr::TypedString(sast::TypedString {
            data_type: dt_timestamptz(),
            value: sast::Value::SingleQuotedString(format_timestamptz_ns(
                *ns,
                super::super::tz::current_zone(),
            ))
            .into(),
            uses_odbc_syntax: false,
        }),
        ConstVal::Date(ns) => sast::Expr::TypedString(sast::TypedString {
            data_type: sast::DataType::Date,
            value: sast::Value::SingleQuotedString(format_date_ns(*ns)).into(),
            uses_odbc_syntax: false,
        }),
        ConstVal::Interval(_) | ConstVal::Array(_) => return None,
    })
}

/// Refuse an expansion that would exceed the statement memory budget
/// (or the hard expansion cap) — computed from the row count alone,
/// before any row is built.
pub(super) fn check_points(count: u128, limit_bytes: u64, what: &str) -> Result<()> {
    // 0 = unlimited, as on every other guard (limits-batch); the
    // hard `MAX_TVF_POINTS` expansion cap below still applies.
    let eff: u128 = if limit_bytes == 0 {
        u128::MAX
    } else {
        u128::from(limit_bytes)
    };
    let est = count.saturating_mul(TVF_ROW_BYTES);
    if count > MAX_TVF_POINTS && est > eff {
        return Err(Error::ResultTooLarge(format!(
            "{what} would produce {count} rows (about {est} bytes), exceeding both \
             the {MAX_TVF_POINTS}-row expansion cap and the per-query memory \
             limit of {eff} bytes"
        )));
    }
    if count > MAX_TVF_POINTS {
        let qualifier = if limit_bytes == 0 {
            String::new()
        } else {
            format!(" (per-query memory limit {eff} bytes was not the binding limit)")
        };
        return Err(Error::ResultTooLarge(format!(
            "{what} would produce {count} rows (about {est} bytes), exceeding the \
             {MAX_TVF_POINTS}-row expansion cap{qualifier}"
        )));
    }
    if est > eff {
        return Err(Error::ResultTooLarge(format!(
            "{what} would produce {count} rows (about {est} bytes), exceeding the \
             per-query memory limit of {eff} bytes"
        )));
    }
    Ok(())
}

/// Refuse an expansion known only by a lower bound on its row
/// count (`count_at_least`, e.g. `MAX_TVF_POINTS + 1` for a float
/// or calendar series whose exact count is not computed): the
/// message states the bound truthfully ("more than N rows")
/// instead of inventing an exact count (#103). The memory limit
/// is named as exceeded only when even the lower-bound estimate
/// passes it, so it is certainly binding too.
pub(super) fn check_points_at_least(
    count_at_least: u128,
    limit_bytes: u64,
    what: &str,
) -> Result<()> {
    let eff: u128 = if limit_bytes == 0 {
        u128::MAX
    } else {
        u128::from(limit_bytes)
    };
    let est = count_at_least.saturating_mul(TVF_ROW_BYTES);
    if est > eff {
        return Err(Error::ResultTooLarge(format!(
            "{what} would produce more than {MAX_TVF_POINTS} rows \
             (at least about {est} bytes), exceeding both \
             the {MAX_TVF_POINTS}-row expansion cap and the per-query memory \
             limit of {eff} bytes"
        )));
    }
    Err(Error::ResultTooLarge(format!(
        "{what} would produce more than {MAX_TVF_POINTS} rows \
         (at least about {est} bytes), exceeding the \
         {MAX_TVF_POINTS}-row expansion cap"
    )))
}
