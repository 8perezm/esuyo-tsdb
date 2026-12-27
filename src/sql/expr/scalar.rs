use super::*;

/// Binary operators in the typed expression tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BinaryOp {
    /// `a + b`
    Plus,
    /// `a - b`
    Minus,
    /// `a * b`
    Multiply,
    /// `a / b` (integer division by zero is an error; floats are IEEE)
    Divide,
    /// `a % b`
    Modulo,
    /// `a || b` (string concatenation; NULL propagates, unlike `concat()`)
    StringConcat,
    /// `a = b`
    Eq,
    /// `a <> b`
    NotEq,
    /// `a < b`
    Lt,
    /// `a <= b`
    LtEq,
    /// `a > b`
    Gt,
    /// `a >= b`
    GtEq,
    /// `a AND b` (three-valued logic)
    And,
    /// `a OR b` (three-valued logic)
    Or,
}

pub(super) fn scalar_to_text_string(s: ScalarRef<'_>, dict: &SymSnapshot) -> Option<String> {
    scalar_text_cow(s, dict).map(|cow| cow.into_owned())
}

/// PostgreSQL float ordering (`float8cmp`): NaN is equal to NaN and
/// greater than every non-NaN value (including ±Inf).
pub(crate) fn cmp_f64_pg(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

/// PostgreSQL hit test for `v <op> c` where `c` is a constant,
/// written branch-free (for a non-NaN `c`) so slice kernels classify
/// with plain IEEE compares the compiler can vectorise — the
/// [`cmp_f64_pg`] match + `partial_cmp` per element defeats
/// vectorisation (round-4 filter regression). For non-NaN `c` a NaN
/// `v` is greatest, so `>`/`>=` gain `v != v` and the other
/// operators are plain IEEE (`v < c`/`v <= c` are already false for
/// NaN, `v == c` false, `v != c` true). For NaN `c` every non-NaN
/// `v` is Less and a NaN `v` is Equal. Callers exclude the
/// canonical-NULL-bits `v` themselves (slice kernels map it to
/// NULL); this helper agrees with `cmp_hit(op, cmp_f64_pg(v, c))`
/// for every `v`/`c` pair, NULL bits included.
#[inline(always)]
#[allow(clippy::eq_op)] // `v != v` is the NaN test these arms need
pub(crate) fn cmp_f64_const_hit(v: f64, c: f64, op: BinaryOp) -> bool {
    if c.is_nan() {
        let v_nan = v.is_nan();
        match op {
            BinaryOp::Eq | BinaryOp::GtEq => v_nan,
            BinaryOp::NotEq | BinaryOp::Lt => !v_nan,
            BinaryOp::LtEq => true,
            _ => false,
        }
    } else {
        match op {
            BinaryOp::Eq => v == c,
            BinaryOp::NotEq => v != c,
            BinaryOp::Lt => v < c,
            BinaryOp::LtEq => v <= c,
            BinaryOp::Gt => (v > c) | (v != v),
            BinaryOp::GtEq => (v >= c) | (v != v),
            _ => false,
        }
    }
}

fn compare_long_float(long: i64, f: f64) -> Option<Ordering> {
    if f.is_nan() {
        // PG: NaN is the largest float value.
        return Some(Ordering::Less);
    }
    if f.is_infinite() {
        return Some(if f > 0.0 {
            Ordering::Less
        } else {
            Ordering::Greater
        });
    }
    // Exact path for integral floats inside the i64 range.
    if f == f.trunc() && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&f) {
        return Some(long.cmp(&(f as i64)));
    }
    if f >= 9_223_372_036_854_775_808.0 {
        return Some(Ordering::Less);
    }
    if f < -9_223_372_036_854_775_808.0 {
        return Some(Ordering::Greater);
    }
    (long as f64).partial_cmp(&f)
}

/// Compare two scalars under SQL rules. Returns `None` when either side is
/// NULL (the comparison result is then NULL). Symbol ordering is by
/// dictionary string (lexicographic), equality by index.
pub fn compare_scalars(
    a: ScalarRef<'_>,
    b: ScalarRef<'_>,
    dict: &SymSnapshot,
) -> Result<Option<Ordering>> {
    if a.is_null() || b.is_null() {
        return Ok(None);
    }
    // PostgreSQL float comparisons never yield NULL for NaN: NaN
    // equals NaN and sorts above all non-NaN numbers. Applied when
    // the other side is numeric (a text other side goes through the
    // literal-parse arms below, which use the same ordering).
    {
        let float_nan = |s: ScalarRef<'_>| matches!(s, ScalarRef::Float(f) if f.is_nan());
        let is_numeric = |s: ScalarRef<'_>| {
            matches!(
                s,
                ScalarRef::Long(_)
                    | ScalarRef::Float(_)
                    | ScalarRef::Numeric8(..)
                    | ScalarRef::Numeric16(..)
                    | ScalarRef::Decimal(_)
            )
        };
        if float_nan(a) && is_numeric(b) {
            return Ok(Some(if float_nan(b) {
                Ordering::Equal
            } else {
                Ordering::Greater
            }));
        }
        if float_nan(b) && is_numeric(a) {
            return Ok(Some(Ordering::Less));
        }
    }
    let numeric = |s: ScalarRef<'_>| {
        matches!(
            s,
            ScalarRef::Long(_)
                | ScalarRef::Float(_)
                | ScalarRef::Numeric8(..)
                | ScalarRef::Numeric16(..)
                | ScalarRef::Decimal(_)
        )
    };
    if numeric(a) && numeric(b) {
        // Exact decimal path whenever either side is decimal-family
        // (PG compares numeric exactly; never through f64).
        if scalar_is_decimal_family(a) || scalar_is_decimal_family(b) {
            // Same-scale fixed-tier fast path (§9.3): coefficient
            // order is value order at a shared scale.
            match (a, b) {
                (ScalarRef::Numeric8(x, sa), ScalarRef::Numeric8(y, sb)) if sa == sb => {
                    return Ok(Some(x.cmp(&y)));
                }
                (ScalarRef::Numeric16(x, sa), ScalarRef::Numeric16(y, sb)) if sa == sb => {
                    return Ok(Some(x.cmp(&y)));
                }
                _ => {}
            }
            return Ok(Some(match (scalar_to_decimal(a)?, scalar_to_decimal(b)?) {
                (Some(x), Some(y)) => x.cmp(&y),
                _ => Ordering::Equal,
            }));
        }
        return Ok(Some(match (a, b) {
            (ScalarRef::Long(x), ScalarRef::Long(y)) => x.cmp(&y),
            (ScalarRef::Long(x), ScalarRef::Float(y)) => {
                compare_long_float(x, y).unwrap_or(Ordering::Equal)
            }
            (ScalarRef::Float(x), ScalarRef::Long(y)) => compare_long_float(y, x)
                .map(Ordering::reverse)
                .unwrap_or(Ordering::Equal),
            (ScalarRef::Float(x), ScalarRef::Float(y)) => cmp_f64_pg(x, y),
            _ => Ordering::Equal,
        }));
    }
    match (a, b) {
        (ScalarRef::Interval(x), ScalarRef::Interval(y)) => {
            Ok(Some(x.total_ns_pg().cmp(&y.total_ns_pg())))
        }
        (ScalarRef::Interval(_), ScalarRef::Text(_))
        | (ScalarRef::Text(_), ScalarRef::Interval(_)) => {
            let parse = |s: ScalarRef<'_>| -> Result<Option<PgInterval>> {
                match s {
                    ScalarRef::Interval(iv) => Ok(Some(iv)),
                    ScalarRef::Text(t) => tz::parse_interval_full(t).map(Some).ok_or_else(|| {
                        Error::TypeError(format!("invalid input syntax for type interval: {t:?}"))
                    }),
                    _ => Ok(None),
                }
            };
            match (parse(a)?, parse(b)?) {
                (Some(x), Some(y)) => Ok(Some(x.total_ns_pg().cmp(&y.total_ns_pg()))),
                _ => Ok(None),
            }
        }
        (ScalarRef::Timestamp(x), ScalarRef::Timestamp(y)) => Ok(Some(x.cmp(&y))),
        (ScalarRef::Timestamp(_), ScalarRef::Text(_))
        | (ScalarRef::Text(_), ScalarRef::Timestamp(_)) => {
            let ta = scalar_to_timestamp(a)?;
            let tb = scalar_to_timestamp(b)?;
            match (ta, tb) {
                (Some(x), Some(y)) => Ok(Some(x.cmp(&y))),
                _ => Ok(None),
            }
        }
        (ScalarRef::Bool(x), ScalarRef::Bool(y)) => Ok(Some(x.cmp(&y))),
        (ScalarRef::Uuid(x), ScalarRef::Uuid(y)) => Ok(Some(x.cmp(&y))),
        (ScalarRef::Uuid(u), ScalarRef::Text(t)) => {
            let v = crate::uuid::Uuid::parse(t).map_err(|_| {
                Error::TypeError(format!("invalid input syntax for type uuid: {t:?}"))
            })?;
            Ok(Some(u.cmp(&v)))
        }
        (ScalarRef::Text(t), ScalarRef::Uuid(u)) => {
            let v = crate::uuid::Uuid::parse(t).map_err(|_| {
                Error::TypeError(format!("invalid input syntax for type uuid: {t:?}"))
            })?;
            Ok(Some(v.cmp(&u)))
        }
        (ScalarRef::Text(x), ScalarRef::Text(y)) => Ok(Some(x.cmp(y))),
        (ScalarRef::Symbol(x), ScalarRef::Symbol(y)) => {
            if x == y {
                Ok(Some(Ordering::Equal))
            } else {
                match (dict.get_str(x), dict.get_str(y)) {
                    (Some(sx), Some(sy)) => Ok(Some(sx.cmp(sy))),
                    _ => Ok(Some(x.cmp(&y))),
                }
            }
        }
        (ScalarRef::Symbol(idx), ScalarRef::Text(t)) => match dict.get_str(idx) {
            Some(s) => Ok(Some(s.cmp(t))),
            None => Ok(None),
        },
        (ScalarRef::Text(t), ScalarRef::Symbol(idx)) => match dict.get_str(idx) {
            Some(s) => Ok(Some(t.cmp(s))),
            None => Ok(None),
        },
        // Safety net for comparison paths that bypass the planner's
        // literal coercion: a text value compared against a numeric /
        // bool parses like a PG unknown-typed literal.
        (ScalarRef::Long(x), ScalarRef::Text(t)) => {
            let y: i64 = t.trim().parse().map_err(|_| {
                Error::TypeError(format!("invalid input syntax for type bigint: {t:?}"))
            })?;
            Ok(Some(x.cmp(&y)))
        }
        (ScalarRef::Text(t), ScalarRef::Long(y)) => {
            let x: i64 = t.trim().parse().map_err(|_| {
                Error::TypeError(format!("invalid input syntax for type bigint: {t:?}"))
            })?;
            Ok(Some(x.cmp(&y)))
        }
        (ScalarRef::Float(x), ScalarRef::Text(t)) => {
            let y: f64 = t.trim().parse().map_err(|_| {
                Error::TypeError(format!(
                    "invalid input syntax for type double precision: {t:?}"
                ))
            })?;
            Ok(Some(cmp_f64_pg(x, y)))
        }
        (ScalarRef::Text(t), ScalarRef::Float(y)) => {
            let x: f64 = t.trim().parse().map_err(|_| {
                Error::TypeError(format!(
                    "invalid input syntax for type double precision: {t:?}"
                ))
            })?;
            Ok(Some(cmp_f64_pg(x, y)))
        }
        (ScalarRef::Bool(x), ScalarRef::Text(t)) => {
            let y = parse_bool_literal(t).ok_or_else(|| {
                Error::TypeError(format!("invalid input syntax for type boolean: {t:?}"))
            })?;
            Ok(Some(x.cmp(&y)))
        }
        (ScalarRef::Text(t), ScalarRef::Bool(y)) => {
            let x = parse_bool_literal(t).ok_or_else(|| {
                Error::TypeError(format!("invalid input syntax for type boolean: {t:?}"))
            })?;
            Ok(Some(x.cmp(&y)))
        }
        // Decimal-family vs text safety net (PG unknown-literal parse).
        (x, ScalarRef::Text(t))
            if matches!(
                x,
                ScalarRef::Numeric8(..) | ScalarRef::Numeric16(..) | ScalarRef::Decimal(_)
            ) =>
        {
            let dx = scalar_to_decimal(x)?.unwrap_or_else(|| Decimal::zero(0));
            let dy = Decimal::parse(t)?;
            Ok(Some(dx.cmp(&dy)))
        }
        (ScalarRef::Text(t), y)
            if matches!(
                y,
                ScalarRef::Numeric8(..) | ScalarRef::Numeric16(..) | ScalarRef::Decimal(_)
            ) =>
        {
            let dx = Decimal::parse(t)?;
            let dy = scalar_to_decimal(y)?.unwrap_or_else(|| Decimal::zero(0));
            Ok(Some(dx.cmp(&dy)))
        }
        _ => Err(Error::TypeError(format!(
            "cannot compare {} with {}",
            scalar_kind(a),
            scalar_kind(b)
        ))),
    }
}

/// Compare two result [`Value`]s (used for ORDER BY and min/max merges).
/// NULLs sort last here; callers apply their own NULLS FIRST/LAST policy
/// before deferring to this. Mixed numeric types compare numerically.
pub fn compare_values(a: &Value, b: &Value, dict: &SymSnapshot) -> Ordering {
    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Greater,
        (_, Value::Null) => Ordering::Less,
        _ => {
            let sa = value_scalar(a);
            let sb = value_scalar(b);
            match compare_scalars(sa, sb, dict) {
                Ok(Some(ord)) => ord,
                Ok(None) => Ordering::Equal,
                Err(_) => value_kind_rank(a).cmp(&value_kind_rank(b)),
            }
        }
    }
}

/// Cast a scalar to `target` (the runtime half of `CAST`, also used for
/// CASE/coalesce unification and INSERT coercion paths in the executor).
pub fn cast_scalar(s: ScalarRef<'_>, target: SqlType, dict: &SymSnapshot) -> Result<Value> {
    if s.is_null() {
        return Ok(Value::Null);
    }
    // PostgreSQL has no boolean->numeric cast except int4 (42846 for
    // int2/int8/float/real/numeric; M3). The planner rejects the
    // invalid explicit CASTs; here bool falls through to the
    // per-target arms, which error for numeric targets (except Int)
    // and render `true`/`false` for text targets.
    if let ScalarRef::Symbol(idx) = s {
        return match dict.get_str(idx) {
            Some(text) => cast_scalar(ScalarRef::Text(text), target, dict),
            None => Ok(Value::Null),
        };
    }
    match target {
        SqlType::Null => Ok(Value::Null),
        SqlType::Bool => match s {
            ScalarRef::Bool(b) => Ok(Value::Bool(b)),
            ScalarRef::Long(v) => Ok(Value::Bool(v != 0)),
            ScalarRef::Text(orig) => {
                let t = orig.trim().to_ascii_lowercase();
                match t.as_str() {
                    "t" | "true" | "1" | "yes" | "y" | "on" => Ok(Value::Bool(true)),
                    "f" | "false" | "0" | "no" | "n" | "off" => Ok(Value::Bool(false)),
                    _ => Err(Error::TypeError(format!(
                        "invalid input syntax for type boolean: {orig:?}"
                    ))),
                }
            }
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to boolean",
                scalar_kind(s)
            ))),
        },
        SqlType::Short => match s {
            ScalarRef::Long(v) => Ok(Value::Long(i64::from(checked_short(v)?))),
            ScalarRef::Float(f) => Ok(Value::Long(i64::from(checked_short(float_to_i64_round(
                f,
            )?)?))),
            ScalarRef::Text(t) => {
                let n = parse_int_input(t, "smallint")?;
                // PG names the offending input value (22003).
                Ok(Value::Long(i64::from(checked_short(n).map_err(|_| {
                    Error::Overflow(format!("value {t:?} is out of range for type smallint"))
                })?)))
            }
            s if scalar_is_decimal_family(s) => Ok(Value::Long(i64::from(checked_short(
                decimal_to_i64_round(&scalar_decimal_required(s)?)?,
            )?))),
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to smallint",
                scalar_kind(s)
            ))),
        },
        SqlType::Int => match s {
            // PG: bool -> int4 is the one bool->numeric cast (1/0).
            ScalarRef::Bool(b) => Ok(Value::Long(i64::from(b))),
            ScalarRef::Long(v) => Ok(Value::Long(i64::from(checked_int(v)?))),
            ScalarRef::Float(f) => Ok(Value::Long(i64::from(checked_int(float_to_i64_round(f)?)?))),
            ScalarRef::Text(t) => {
                let n = parse_int_input(t, "integer")?;
                Ok(Value::Long(i64::from(checked_int(n).map_err(|_| {
                    Error::Overflow(format!("value {t:?} is out of range for type integer"))
                })?)))
            }
            s if scalar_is_decimal_family(s) => Ok(Value::Long(i64::from(checked_int(
                decimal_to_i64_round(&scalar_decimal_required(s)?)?,
            )?))),
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to integer",
                scalar_kind(s)
            ))),
        },
        SqlType::Long => match s {
            ScalarRef::Long(v) => Ok(Value::Long(v)),
            ScalarRef::Float(f) => Ok(Value::Long(float_to_i64_round(f)?)),
            ScalarRef::Text(t) => Ok(Value::Long(parse_int_input(t, "bigint")?)),
            s if scalar_is_decimal_family(s) => Ok(Value::Long(decimal_to_i64_round(
                &scalar_decimal_required(s)?,
            )?)),
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to long",
                scalar_kind(s)
            ))),
        },
        SqlType::Real => match s {
            ScalarRef::Long(v) => Ok(Value::Float(f64::from(v as f32))),
            ScalarRef::Float(f) => {
                if f.is_finite() && (f as f32).is_infinite() {
                    Err(Error::Overflow("value out of range: overflow".into()))
                } else {
                    Ok(Value::Float(f64::from(f as f32)))
                }
            }
            ScalarRef::Text(t) => {
                let t = t.trim();
                match t.parse::<f32>() {
                    Ok(f) => {
                        if float_text_out_of_range(t, f64::from(f), f.is_infinite()) {
                            Err(Error::Overflow(format!(
                                "\"{t}\" is out of range for type real"
                            )))
                        } else {
                            Ok(Value::Float(f64::from(f)))
                        }
                    }
                    Err(_) => Err(Error::TypeError(format!(
                        "invalid input syntax for type real: {t:?}"
                    ))),
                }
            }
            s if scalar_is_decimal_family(s) => {
                let d = scalar_decimal_required(s)?;
                let f64v = d.to_f64();
                let f = f64v as f32;
                if !d.is_special() && f.is_infinite() {
                    Err(Error::Overflow("value out of range: overflow".into()))
                } else {
                    Ok(Value::Float(f64::from(f)))
                }
            }
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to real",
                scalar_kind(s)
            ))),
        },
        SqlType::Float => match s {
            ScalarRef::Long(v) => Ok(Value::Float(v as f64)),
            ScalarRef::Float(f) => Ok(Value::Float(f)),
            ScalarRef::Text(t) => {
                let t = t.trim();
                match t.parse::<f64>() {
                    Ok(f) => {
                        if float_text_out_of_range(t, f, f.is_infinite()) {
                            Err(Error::Overflow(format!(
                                "\"{t}\" is out of range for type double precision"
                            )))
                        } else {
                            Ok(Value::Float(f))
                        }
                    }
                    Err(_) => Err(Error::TypeError(format!(
                        "invalid input syntax for type double precision: {t:?}"
                    ))),
                }
            }
            s if scalar_is_decimal_family(s) => {
                Ok(Value::Float(scalar_decimal_required(s)?.to_f64()))
            }
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to double",
                scalar_kind(s)
            ))),
        },
        SqlType::Numeric(tm) => {
            // §8.4: convert, then round half-away to the typmod scale
            // and range-check the precision (22003 "numeric field
            // overflow"). Unconstrained (-1) is the identity;
            // specials pass through here and are rejected only by
            // fixed-tier storage writers.
            let d = scalar_decimal_required(s)?;
            // PG: ±Inf into a precision-bearing numeric typmod is
            // 22003 numeric field overflow (NaN passes through).
            if d.is_infinite() && crate::types::numeric_precision(tm).is_some() {
                return Err(Error::Overflow("numeric field overflow".into()));
            }
            let applied = d.apply_precision_scale(
                crate::types::numeric_precision(tm),
                crate::types::numeric_scale(tm),
            )?;
            Ok(Value::Numeric(applied))
        }
        SqlType::Uuid => match s {
            ScalarRef::Uuid(u) => Ok(Value::Uuid(u)),
            ScalarRef::Text(t) => {
                let u = crate::uuid::Uuid::parse(t)?.checked()?;
                Ok(Value::Uuid(u))
            }
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to uuid",
                scalar_kind(s)
            ))),
        },
        // PG: bool -> text renders `true`/`false` (the `t`/`f` form is
        // only bool's output function, not its text cast). TypedText
        // targets (name/int2vector/oidvector catalog columns) render
        // like text too.
        SqlType::Text | SqlType::Symbol | SqlType::TypedText(_, _) => match s {
            ScalarRef::Bool(b) => Ok(Value::Text(if b { "true" } else { "false" }.to_string())),
            _ => match scalar_to_text_string(s, dict) {
                Some(text) => Ok(Value::Text(text)),
                None => Ok(Value::Null),
            },
        },
        SqlType::Timestamp => match scalar_to_timestamp(s)? {
            Some(ns) => Ok(Value::Timestamp(ns)),
            None => Ok(Value::Null),
        },
        // PostgreSQL takes the calendar day in a date context: a
        // timestamp keeps its day and loses its time-of-day; a text
        // literal is parsed as a date.
        SqlType::Date => match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Date(start_of_day_ns(ns))),
            ScalarRef::Text(t) => Ok(Value::Date(parse_date_ns(t)?)),
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to date",
                scalar_kind(s)
            ))),
        },
        SqlType::Time => match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Time(ns.rem_euclid(NS_PER_DAY))),
            // pg_cast: interval -> time is an assignment cast; the
            // time field of the interval becomes the clock reading.
            ScalarRef::Interval(iv) => Ok(Value::Time(iv.ns.rem_euclid(NS_PER_DAY))),
            ScalarRef::Text(t) => Ok(Value::Time(parse_time_ns(t)?)),
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to time",
                scalar_kind(s)
            ))),
        },
        SqlType::TimestampTz => match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::TimestampTz(ns)),
            ScalarRef::Text(t) => Ok(Value::TimestampTz(parse_timestamptz_ns(
                t,
                tz::current_zone(),
            )?)),
            _ => Err(Error::TypeError(format!(
                "cannot cast {} to timestamptz",
                scalar_kind(s)
            ))),
        },
        SqlType::Interval => match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Interval(iv) => Ok(Value::Interval(iv)),
            // TIME values travel as Timestamp scalars; PG casts
            // time -> interval (date/timestamp sources are rejected
            // by the planner's cast validation).
            ScalarRef::Timestamp(ns) => Ok(Value::Interval(PgInterval {
                months: 0,
                days: 0,
                ns,
            })),
            ScalarRef::Text(t) => {
                tz::parse_interval_full(t)
                    .map(Value::Interval)
                    .ok_or_else(|| {
                        Error::TypeError(format!("invalid input syntax for type interval: {t:?}"))
                    })
            }
            ScalarRef::Long(ns) => Ok(Value::Interval(PgInterval {
                months: 0,
                days: 0,
                ns,
            })),
            _ => Err(Error::TypeError(format!(
                "cannot cast type {} to interval",
                super::super::value::pg_temporal_type_name(target)
            ))),
        },
        // A cast to `json`/`jsonb` validates the text and keeps its
        // PostgreSQL text-format representation (canonical for jsonb).
        SqlType::Json | SqlType::Jsonb => match scalar_to_text_string(s, dict) {
            None => Ok(Value::Null),
            Some(text) => Ok(Value::Text(super::super::json_value::normalize_json_text(
                &text,
                target == SqlType::Jsonb,
            )?)),
        },
        SqlType::Array(oid) => {
            // `'{...}'::elem[]`: parse the PostgreSQL array-literal
            // text, cast every element to the element type, and
            // re-render canonically. A bare scalar (no braces) is a
            // one-element array, which is how folded bare array
            // parameters arrive.
            let elem_ty = SqlType::from_array_oid(oid).ok_or_else(|| {
                Error::Unsupported(format!("cast to array OID {oid} is not supported"))
            })?;
            let rendered = match s {
                ScalarRef::Null => return Ok(Value::Null),
                ScalarRef::Text(t) => cast_array_literal_text(t, elem_ty, dict)?,
                ScalarRef::Symbol(idx) => {
                    let t = dict
                        .get(idx)
                        .ok_or_else(|| Error::TypeError("invalid symbol in array cast".into()))?;
                    cast_array_literal_text(&t, elem_ty, dict)?
                }
                other => {
                    let elem = format_array_element_text(other, elem_ty, elem_ty, dict)?;
                    format_pg_array_literal(&[Some(elem)])
                        .ok_or_else(|| Error::TypeError("cannot render array element".into()))?
                }
            };
            Ok(Value::Text(rendered))
        }
    }
}

/// Cast every element of an array-literal text to `elem_ty` and
/// re-render it canonically (the runtime side of `text::elem[]` and
/// of bare whole-array parameters).
fn cast_array_literal_text(text: &str, elem_ty: SqlType, dict: &SymSnapshot) -> Result<String> {
    let elements = parse_pg_array_literal(text)?;
    let mut rendered: Vec<Option<String>> = Vec::with_capacity(elements.len());
    for elem in elements {
        match elem {
            None => rendered.push(None),
            Some(t) => {
                let s = ScalarRef::Text(&t);
                rendered.push(Some(format_array_element_text(
                    s,
                    SqlType::Text,
                    elem_ty,
                    dict,
                )?));
            }
        }
    }
    format_pg_array_literal(&rendered)
        .ok_or_else(|| Error::TypeError("cannot render array literal".into()))
}

/// Cast a scalar to `target`, using the source expression's type to keep
/// DATE's calendar-day text rendering. DATE values travel through the
/// type-erased evaluator as midnight `ScalarRef::Timestamp`, so `cast_scalar`
/// alone cannot tell `date::text` from `timestamp::text`; the planner's
/// source type is the only place that distinction survives.
pub(super) fn cast_expr_scalar(
    s: ScalarRef<'_>,
    source: SqlType,
    target: SqlType,
    dict: &SymSnapshot,
) -> Result<Value> {
    if source == SqlType::Real && matches!(target, SqlType::Text | SqlType::Symbol) {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Float(f) => Ok(Value::Text(format_real(f as f32))),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::Date
        && matches!(
            target,
            SqlType::Text | SqlType::Symbol | SqlType::TypedText(_, _)
        )
    {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Text(format_date_ns(ns))),
            _ => cast_scalar(s, target, dict),
        };
    }
    // TIME / TIMESTAMPTZ travel as Timestamp scalars; the source type
    // decides the conversion (session-zone wall clock for TIMESTAMPTZ).
    if matches!(
        target,
        SqlType::Text | SqlType::Symbol | SqlType::TypedText(_, _)
    ) {
        if source == SqlType::Time {
            return match s {
                ScalarRef::Null => Ok(Value::Null),
                ScalarRef::Timestamp(ns) => Ok(Value::Text(format_time_ns(ns))),
                _ => cast_scalar(s, target, dict),
            };
        }
        if source == SqlType::TimestampTz {
            return match s {
                ScalarRef::Null => Ok(Value::Null),
                ScalarRef::Timestamp(ns) => {
                    Ok(Value::Text(format_timestamptz_ns(ns, tz::current_zone())))
                }
                _ => cast_scalar(s, target, dict),
            };
        }
        if source == SqlType::Interval {
            return match s {
                ScalarRef::Null => Ok(Value::Null),
                ScalarRef::Interval(iv) => Ok(Value::Text(tz::format_interval_pg(iv))),
                _ => cast_scalar(s, target, dict),
            };
        }
    }
    // pg_cast allows time -> interval (implicit) and interval -> time
    // (assignment). TIME travels as a Timestamp scalar, so the source
    // type is the only place that distinction survives.
    if source == SqlType::Time && target == SqlType::Interval {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Interval(PgInterval {
                months: 0,
                days: 0,
                ns,
            })),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::Interval && target == SqlType::Time {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Interval(iv) => Ok(Value::Time(iv.ns.rem_euclid(NS_PER_DAY))),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::TimestampTz && target == SqlType::Timestamp {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Timestamp(tz::current_zone().utc_to_wall(ns))),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::Timestamp && target == SqlType::TimestampTz {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::TimestampTz(tz::current_zone().wall_to_utc(ns))),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::TimestampTz && target == SqlType::Time {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Time(
                tz::current_zone().utc_to_wall(ns).rem_euclid(NS_PER_DAY),
            )),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::TimestampTz && target == SqlType::Date {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Date(start_of_day_ns(
                tz::current_zone().utc_to_wall(ns),
            ))),
            _ => cast_scalar(s, target, dict),
        };
    }
    if source == SqlType::Time && target == SqlType::Text {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::Text(format_time_ns(ns))),
            _ => cast_scalar(s, target, dict),
        };
    }
    // DATE -> TIMESTAMPTZ: midnight of that calendar day read in the
    // session zone (PostgreSQL). The stored ns is the zoneless
    // midnight wall reading, so the zone conversion shifts it.
    if source == SqlType::Date && target == SqlType::TimestampTz {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => Ok(Value::TimestampTz(tz::current_zone().wall_to_utc(ns))),
            _ => cast_scalar(s, target, dict),
        };
    }
    // TIME -> TIMESTAMP / TIMESTAMPTZ / DATE: PostgreSQL anchors a
    // bare time at 2000-01-01.
    if source == SqlType::Time
        && matches!(
            target,
            SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date
        )
    {
        return match s {
            ScalarRef::Null => Ok(Value::Null),
            ScalarRef::Timestamp(ns) => {
                let anchor = days_from_civil(2000, 1, 1) * NS_PER_DAY;
                let wall = anchor.saturating_add(ns);
                Ok(match target {
                    SqlType::Timestamp => Value::Timestamp(wall),
                    SqlType::TimestampTz => {
                        Value::TimestampTz(tz::current_zone().wall_to_utc(wall))
                    }
                    _ => Value::Date(anchor),
                })
            }
            _ => cast_scalar(s, target, dict),
        };
    }
    cast_scalar(s, target, dict)
}

/// Apply a binary operator to two scalars (shared by vector loops and
/// grouped evaluation).
pub fn apply_binary_scalar(
    op: BinaryOp,
    l: ScalarRef<'_>,
    r: ScalarRef<'_>,
    left_ty: SqlType,
    right_ty: SqlType,
    result_ty: SqlType,
    dict: &SymSnapshot,
) -> Result<Value> {
    match op {
        BinaryOp::And => {
            let a = scalar_as_bool(l);
            let b = scalar_as_bool(r);
            return Ok(match (a, b) {
                (Some(false), _) | (_, Some(false)) => Value::Bool(false),
                (Some(true), Some(true)) => Value::Bool(true),
                _ => Value::Null,
            });
        }
        BinaryOp::Or => {
            let a = scalar_as_bool(l);
            let b = scalar_as_bool(r);
            return Ok(match (a, b) {
                (Some(true), _) | (_, Some(true)) => Value::Bool(true),
                (Some(false), Some(false)) => Value::Bool(false),
                _ => Value::Null,
            });
        }
        BinaryOp::StringConcat => {
            if l.is_null() || r.is_null() {
                return Ok(Value::Null);
            }
            let left = scalar_to_text_string(l, dict).unwrap_or_default();
            let right = scalar_to_text_string(r, dict).unwrap_or_default();
            return Ok(Value::Text(format!("{left}{right}")));
        }
        BinaryOp::Eq
        | BinaryOp::NotEq
        | BinaryOp::Lt
        | BinaryOp::LtEq
        | BinaryOp::Gt
        | BinaryOp::GtEq => {
            if l.is_null() || r.is_null() {
                return Ok(Value::Null);
            }
            // Mixed TIMESTAMPTZ vs TIMESTAMP/DATE: PostgreSQL reads the
            // plain timestamp (or date midnight) in the session zone
            // before comparing instants.
            let mixed_zone = (left_ty == SqlType::TimestampTz
                && matches!(right_ty, SqlType::Timestamp | SqlType::Date))
                || (right_ty == SqlType::TimestampTz
                    && matches!(left_ty, SqlType::Timestamp | SqlType::Date));
            let ord = if mixed_zone {
                let zone = tz::current_zone();
                let conv = |s: ScalarRef<'_>, t: SqlType| -> Result<i64> {
                    let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                    Ok(if t == SqlType::TimestampTz {
                        ns
                    } else {
                        zone.wall_to_utc(ns)
                    })
                };
                conv(l, left_ty)?.cmp(&conv(r, right_ty)?)
            } else {
                match compare_scalars(l, r, dict)? {
                    Some(o) => o,
                    None => return Ok(Value::Null),
                }
            };
            let hit = match op {
                BinaryOp::Eq => ord == Ordering::Equal,
                BinaryOp::NotEq => ord != Ordering::Equal,
                BinaryOp::Lt => ord == Ordering::Less,
                BinaryOp::LtEq => ord != Ordering::Greater,
                BinaryOp::Gt => ord == Ordering::Greater,
                BinaryOp::GtEq => ord != Ordering::Less,
                _ => {
                    return Err(Error::TypeError(
                        "internal: non-comparison operator in comparison".into(),
                    ))
                }
            };
            return Ok(Value::Bool(hit));
        }
        BinaryOp::Plus
        | BinaryOp::Minus
        | BinaryOp::Multiply
        | BinaryOp::Divide
        | BinaryOp::Modulo => {}
    }
    // Arithmetic.
    if l.is_null() || r.is_null() {
        return Ok(Value::Null);
    }
    // Interval / TIME / TIMESTAMPTZ arithmetic (PostgreSQL rules).
    {
        let iv = |s: ScalarRef<'_>| -> Option<PgInterval> {
            match s {
                ScalarRef::Interval(v) => Some(v),
                _ => None,
            }
        };
        let ts_ns = |s: ScalarRef<'_>| -> Result<i64> {
            scalar_to_timestamp(s)?.ok_or_else(|| overflow_err("timestamp out of range"))
        };
        let cal_ty = |t: SqlType| {
            matches!(
                t,
                SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date | SqlType::Time
            )
        };
        // interval / interval -> double ratio (PostgreSQL 16 has
        // this operator).
        if op == BinaryOp::Divide {
            if let (Some(a), Some(b)) = (iv(l), iv(r)) {
                let total_us = |v: PgInterval| -> f64 {
                    let days = (v.months as i128)
                        .checked_mul(30)
                        .and_then(|m| m.checked_add(v.days as i128))
                        .unwrap_or(0);
                    (days as f64) * 86_400_000_000.0 + (v.ns as f64) / 1_000.0
                };
                let (ta, tb) = (total_us(a), total_us(b));
                if tb == 0.0 {
                    return Err(Error::DivisionByZero);
                }
                return Ok(Value::Float(ta / tb));
            }
        }
        // interval op interval / interval * number / number * interval.
        if result_ty == SqlType::Interval {
            if let (Some(a), Some(b)) = (iv(l), iv(r)) {
                return match op {
                    BinaryOp::Plus => a
                        .add(b)
                        .map(Value::Interval)
                        .ok_or_else(|| overflow_err("interval overflowed")),
                    BinaryOp::Minus => a
                        .add(b.negated())
                        .map(Value::Interval)
                        .ok_or_else(|| overflow_err("interval overflowed")),
                    _ => Err(Error::TypeError(format!(
                        "operator {op:?} is not defined for interval and interval"
                    ))),
                };
            }
            if let Some(a) = iv(l) {
                if matches!(op, BinaryOp::Multiply | BinaryOp::Divide) {
                    let f = scalar_as_f64(r)
                        .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
                    let f = if op == BinaryOp::Divide {
                        if f == 0.0 {
                            return Err(Error::DivisionByZero);
                        }
                        1.0 / f
                    } else {
                        f
                    };
                    return a
                        .scale(f)
                        .map(Value::Interval)
                        .ok_or_else(|| overflow_err("interval overflowed"));
                }
            }
            if let Some(b) = iv(r) {
                if op == BinaryOp::Multiply {
                    let f = scalar_as_f64(l)
                        .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
                    return b
                        .scale(f)
                        .map(Value::Interval)
                        .ok_or_else(|| overflow_err("interval overflowed"));
                }
            }
            // timestamp/timestamptz differences and time - time ->
            // interval (mixed plain/timestamptz reads the plain side
            // in the session zone, as PostgreSQL does).
            if op == BinaryOp::Minus
                && ((left_ty == SqlType::TimestampTz && right_ty == SqlType::TimestampTz)
                    || (left_ty == SqlType::Time && right_ty == SqlType::Time)
                    || (left_ty == SqlType::Timestamp && right_ty == SqlType::Timestamp)
                    || (matches!(left_ty, SqlType::Timestamp | SqlType::TimestampTz)
                        && matches!(right_ty, SqlType::Timestamp | SqlType::TimestampTz)
                        && (left_ty == SqlType::TimestampTz || right_ty == SqlType::TimestampTz)))
            {
                let zone = tz::current_zone();
                let conv = |s: ScalarRef<'_>, t: SqlType| -> Result<i64> {
                    let ns = ts_ns(s)?;
                    Ok(
                        if t == SqlType::Timestamp && left_ty == SqlType::TimestampTz
                            || t == SqlType::Timestamp && right_ty == SqlType::TimestampTz
                        {
                            zone.wall_to_utc(ns)
                        } else {
                            ns
                        },
                    )
                };
                let a = conv(l, left_ty)?;
                let b = conv(r, right_ty)?;
                return a
                    .checked_sub(b)
                    .map(|diff| {
                        // PostgreSQL splits timestamp differences into a
                        // trunc-toward-zero day count plus a same-sign
                        // time remainder; TIME differences (< 24h) stay a
                        // pure time field.
                        let (days, ns) = if left_ty == SqlType::Time {
                            (0, diff)
                        } else {
                            let d = diff / crate::sql::value::NS_PER_DAY;
                            (d, diff - d * crate::sql::value::NS_PER_DAY)
                        };
                        Value::Interval(PgInterval {
                            months: 0,
                            days,
                            ns,
                        })
                    })
                    .ok_or_else(|| overflow_err("interval overflowed"));
            }
            return Err(Error::TypeError(format!(
                "operator {op:?} is not defined for {left_ty} and {right_ty}"
            )));
        }
        // calendar +/- interval (either order for '+').
        if (cal_ty(left_ty) && iv(r).is_some()) || (cal_ty(right_ty) && iv(l).is_some()) {
            let (base_s, base_ty, interval, sign) = if iv(r).is_some() {
                (l, left_ty, iv(r).expect("interval"), 1i64)
            } else {
                (r, right_ty, iv(l).expect("interval"), 1i64)
            };
            if iv(l).is_some() && op == BinaryOp::Minus {
                return Err(Error::TypeError(
                    "operator is not defined for interval and a timestamp type".into(),
                ));
            }
            let iv = if op == BinaryOp::Minus && iv(r).is_some() {
                interval.negated()
            } else {
                let _ = sign;
                interval
            };
            let base = ts_ns(base_s)?;
            let zone = tz::current_zone();
            return match base_ty {
                SqlType::Timestamp => tz::add_interval_to_wall(base, iv).map(Value::Timestamp),
                SqlType::TimestampTz => {
                    tz::add_interval_to_instant(base, iv, zone).map(Value::TimestampTz)
                }
                SqlType::Date => {
                    // PostgreSQL date +/- interval yields a timestamp
                    // (time part kept), not a DATE.
                    tz::add_interval_to_wall(base, iv).map(Value::Timestamp)
                }
                SqlType::Time => Ok(Value::Time(tz::add_interval_to_time(base, iv))),
                _ => Err(Error::TypeError("internal: calendar operand".into())),
            };
        }
        // date +/- interval handled above; tstz must not fall into the
        // plain-timestamp block below with raw-ns semantics for
        // integer operands (no such PG operator) — planner refuses.
    }
    // Date arithmetic: +/- whole days keeps the midnight value (a DATE),
    // date - date yields an integer number of days. Timestamps carrying a
    // time-of-day never take this path: the planner refuses those operators.
    if left_ty == SqlType::Date || right_ty == SqlType::Date || result_ty == SqlType::Date {
        if left_ty == SqlType::Date && right_ty == SqlType::Date && op == BinaryOp::Minus {
            let a = match scalar_to_timestamp(l)? {
                Some(v) => v,
                None => return Ok(Value::Null),
            };
            let b = match scalar_to_timestamp(r)? {
                Some(v) => v,
                None => return Ok(Value::Null),
            };
            return date_diff_days(a, b).map(Value::Long);
        }
        if matches!(op, BinaryOp::Plus | BinaryOp::Minus) {
            let date_on_left = left_ty == SqlType::Date;
            let (base, delta) = if date_on_left { (l, r) } else { (r, l) };
            let base = match scalar_to_timestamp(base)? {
                Some(v) => v,
                None => return Ok(Value::Null),
            };
            let days = match delta {
                ScalarRef::Long(v) => v,
                ScalarRef::Null => return Ok(Value::Null),
                _ => {
                    return Err(Error::UndefinedFunction(format!(
                        "operator {op:?} is not defined for {left_ty} and {right_ty}"
                    )))
                }
            };
            // `date - integer` negates the day count; `integer + date`
            // is addition (the planner rejects `integer - date`).
            let days = if date_on_left && op == BinaryOp::Minus {
                days.checked_neg()
                    .ok_or_else(|| overflow_err("date arithmetic overflowed"))?
            } else {
                days
            };
            return date_add_days(base, days).map(Value::Date);
        }
        return Err(Error::UndefinedFunction(format!(
            "operator {op:?} is not defined for {left_ty} and {right_ty}"
        )));
    }
    // Timestamp arithmetic: ts +/- long -> ts; ts - ts -> long (ns diff).
    if result_ty == SqlType::Timestamp
        || (left_ty == SqlType::Timestamp && right_ty == SqlType::Timestamp)
    {
        if left_ty == SqlType::Timestamp && right_ty == SqlType::Timestamp && op == BinaryOp::Minus
        {
            let a = scalar_to_timestamp(l)?.unwrap_or(0);
            let b = scalar_to_timestamp(r)?.unwrap_or(0);
            return a
                .checked_sub(b)
                .map(Value::Long)
                .ok_or_else(|| overflow_err("timestamp difference overflowed"));
        }
        if left_ty == SqlType::Timestamp
            && right_ty.is_integer()
            && matches!(op, BinaryOp::Plus | BinaryOp::Minus)
        {
            let a = scalar_to_timestamp(l)?.unwrap_or(0);
            let b = scalar_as_i64(r).unwrap_or(0);
            let out = if op == BinaryOp::Plus {
                a.checked_add(b)
            } else {
                a.checked_sub(b)
            };
            // A result landing exactly on TIMESTAMP_NULL (i64::MIN)
            // would read back as SQL NULL; reject it as out of range.
            return out
                .filter(|v| *v != TIMESTAMP_NULL)
                .map(Value::Timestamp)
                .ok_or_else(|| overflow_err("timestamp arithmetic overflowed"));
        }
        if left_ty.is_integer() && right_ty == SqlType::Timestamp && op == BinaryOp::Plus {
            let a = scalar_as_i64(l).unwrap_or(0);
            let b = scalar_to_timestamp(r)?.unwrap_or(0);
            return a
                .checked_add(b)
                .filter(|v| *v != TIMESTAMP_NULL)
                .map(Value::Timestamp)
                .ok_or_else(|| overflow_err("timestamp arithmetic overflowed"));
        }
        return Err(Error::TypeError(format!(
            "operator {op:?} is not defined for timestamp operands"
        )));
    }
    if let SqlType::Numeric(tm) = result_ty {
        // Exact decimal arithmetic (§8.3): PG scale rules live in
        // `Decimal` (add/sub/rem dscale = max, mul dscale = sum,
        // div = `select_div_scale`); the result typmod computed by
        // the planner is then applied (round + precision check).
        let a = scalar_decimal_required(l)?;
        let b = scalar_decimal_required(r)?;
        let out = match op {
            BinaryOp::Plus => a.add(&b)?,
            BinaryOp::Minus => a.sub(&b)?,
            BinaryOp::Multiply => a.mul(&b)?,
            BinaryOp::Divide => a.div(&b)?,
            BinaryOp::Modulo => a.rem(&b)?,
            _ => {
                return Err(Error::TypeError(
                    "internal: non-arithmetic operator in arithmetic".into(),
                ))
            }
        };
        let applied = out.apply_precision_scale(
            crate::types::numeric_precision(tm),
            crate::types::numeric_scale(tm),
        )?;
        return Ok(Value::Numeric(applied));
    }
    if result_ty == SqlType::Real {
        // Real arithmetic: compute in f64, round the result to f32
        // once (identical rounding in the typed kernel avoids
        // scalar/kernel divergence). Computed NaN is a genuine
        // value; finite overflow (f64 or f32 range) is `22003`.
        let a = scalar_as_f64(l)
            .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
        let b = scalar_as_f64(r)
            .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
        if matches!(op, BinaryOp::Divide | BinaryOp::Modulo) {
            check_float_divisor(a, b)?;
        }
        let out = match op {
            BinaryOp::Plus => a + b,
            BinaryOp::Minus => a - b,
            BinaryOp::Multiply => a * b,
            BinaryOp::Divide => a / b,
            BinaryOp::Modulo => a % b,
            _ => {
                return Err(Error::TypeError(
                    "internal: non-arithmetic operator in arithmetic".into(),
                ))
            }
        };
        let out32 = out as f32;
        if a.is_finite() && b.is_finite() && out32.is_infinite() {
            return Err(Error::Overflow("value out of range: overflow".into()));
        }
        return Ok(Value::Float(f64::from(out32)));
    }
    if result_ty == SqlType::Float {
        let a = scalar_as_f64(l)
            .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
        let b = scalar_as_f64(r)
            .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
        if matches!(op, BinaryOp::Divide | BinaryOp::Modulo) {
            check_float_divisor(a, b)?;
        }
        let out = match op {
            BinaryOp::Plus => a + b,
            BinaryOp::Minus => a - b,
            BinaryOp::Multiply => a * b,
            BinaryOp::Divide => a / b, // x/0 is a 22012 error (above), not ±Inf
            BinaryOp::Modulo => a % b,
            _ => {
                return Err(Error::TypeError(
                    "internal: non-arithmetic operator in arithmetic".into(),
                ))
            }
        };
        return Ok(float_value(check_float_overflow(out, a, b)?));
    }
    // Integer arithmetic (checked; division by zero is an error).
    let a = scalar_as_i64(l).ok_or_else(|| Error::TypeError("expected a long operand".into()))?;
    let b = scalar_as_i64(r).ok_or_else(|| Error::TypeError("expected a long operand".into()))?;
    let out = match op {
        BinaryOp::Plus => a.checked_add(b),
        BinaryOp::Minus => a.checked_sub(b),
        BinaryOp::Multiply => a.checked_mul(b),
        BinaryOp::Divide => {
            if b == 0 {
                return Err(Error::DivisionByZero);
            }
            a.checked_div(b)
        }
        BinaryOp::Modulo => {
            if b == 0 {
                return Err(Error::DivisionByZero);
            }
            a.checked_rem(b)
        }
        _ => {
            return Err(Error::TypeError(
                "internal: non-arithmetic operator in arithmetic".into(),
            ))
        }
    };
    let v = out.ok_or_else(|| overflow_err("integer arithmetic overflowed"))?;
    // Width check for integer/real-promoted results: an Int result
    // (e.g. `int4 + int4`, `smallint + smallint`) is checked in i32
    // and overflows as `22003` ("integer out of range"), exactly like
    // PG. Long results keep the i64 checked-arithmetic error above.
    match result_ty {
        SqlType::Int => Ok(Value::Long(i64::from(checked_int(v)?))),
        SqlType::Short => Ok(Value::Long(i64::from(checked_short(v)?))),
        _ => Ok(Value::Long(v)),
    }
}

pub(super) fn cmp_hit(op: BinaryOp, ord: Ordering) -> bool {
    match op {
        BinaryOp::Eq => ord == Ordering::Equal,
        BinaryOp::NotEq => ord != Ordering::Equal,
        BinaryOp::Lt => ord == Ordering::Less,
        BinaryOp::LtEq => ord != Ordering::Greater,
        BinaryOp::Gt => ord == Ordering::Greater,
        BinaryOp::GtEq => ord != Ordering::Less,
        _ => false,
    }
}

/// Map a boolean hit to the tri-state encoding (1 = true, 0 = false).
pub(super) fn tri_hit(hit: bool) -> i8 {
    if hit {
        1
    } else {
        0
    }
}

fn cmp_i64_tri(op: BinaryOp, a: &I64Col<'_>, b: &I64Col<'_>, len: usize) -> Vec<i8> {
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(match (a.get(i), b.get(i)) {
            (Some(x), Some(y)) => tri_hit(cmp_hit(op, x.cmp(&y))),
            _ => -1,
        });
    }
    out
}

fn cmp_f64_tri(op: BinaryOp, a: &F64Col<'_>, b: &F64Col<'_>, len: usize) -> Vec<i8> {
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(match (a.get(i), b.get(i)) {
            (Some(x), Some(y)) => tri_hit(cmp_hit(op, cmp_f64_pg(x, y))),
            _ => -1,
        });
    }
    out
}

fn cmp_bool_tri(op: BinaryOp, a: &BoolCol<'_>, b: &BoolCol<'_>, len: usize) -> Vec<i8> {
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(match (a.get(i), b.get(i)) {
            (Some(x), Some(y)) => tri_hit(cmp_hit(op, x.cmp(&y))),
            _ => -1,
        });
    }
    out
}

/// Float slice vs constant comparison kernel: the operator is matched
/// once, outside the row loop. Only the canonical quiet-NaN bits are
/// NULL (storage sentinel); a genuine NaN (escaped payload in a
/// relation chunk, or any payload in a computed slice) compares under
/// PostgreSQL ordering: NaN equals NaN and is greater than every
/// non-NaN value, including ±Inf. The per-element form is the
/// branch-free equivalent of `cmp_hit(op, cmp_f64_pg(v, c))` (see
/// [`cmp_f64_const_hit`]); a NaN constant is dispatched once above.
#[inline]
#[allow(clippy::eq_op)] // `v != v` is the NaN test the `>`/`>=` arms need
pub(super) fn cmp_f64_slice_const(s: &[f64], c: f64, op: BinaryOp) -> Vec<i8> {
    let is_null = |v: f64| v.to_bits() == crate::types::FLOAT_NULL_BITS;
    // A NaN constant is dispatched once, outside the loop: every
    // non-NaN `v` is Less than it and a genuine NaN `v` is Equal
    // (see `cmp_f64_const_hit`). The hot non-NaN-`c` arms below use
    // plain IEEE compares (plus `v != v` for `>`/`>=`, where a NaN
    // `v` wins under PG ordering) so the loop vectorises exactly
    // like the pre-round-4 kernel; semantics are unchanged.
    if c.is_nan() {
        return match op {
            BinaryOp::Eq | BinaryOp::GtEq => s
                .iter()
                .map(|&v| if is_null(v) { -1 } else { tri_hit(v.is_nan()) })
                .collect(),
            BinaryOp::NotEq | BinaryOp::Lt => s
                .iter()
                .map(|&v| if is_null(v) { -1 } else { tri_hit(!v.is_nan()) })
                .collect(),
            BinaryOp::LtEq => s.iter().map(|&v| if is_null(v) { -1 } else { 1 }).collect(),
            BinaryOp::Gt => s.iter().map(|&v| if is_null(v) { -1 } else { 0 }).collect(),
            _ => s
                .iter()
                .map(|&v| if !is_null(v) { 0 } else { -1 })
                .collect(),
        };
    }
    match op {
        BinaryOp::Eq => s
            .iter()
            .map(|&v| if is_null(v) { -1 } else { tri_hit(v == c) })
            .collect(),
        BinaryOp::NotEq => s
            .iter()
            .map(|&v| if is_null(v) { -1 } else { tri_hit(v != c) })
            .collect(),
        BinaryOp::Lt => s
            .iter()
            .map(|&v| if is_null(v) { -1 } else { tri_hit(v < c) })
            .collect(),
        BinaryOp::LtEq => s
            .iter()
            .map(|&v| if is_null(v) { -1 } else { tri_hit(v <= c) })
            .collect(),
        BinaryOp::Gt => s
            .iter()
            .map(|&v| {
                if is_null(v) {
                    -1
                } else {
                    tri_hit((v > c) | (v != v))
                }
            })
            .collect(),
        BinaryOp::GtEq => s
            .iter()
            .map(|&v| {
                if is_null(v) {
                    -1
                } else {
                    tri_hit((v >= c) | (v != v))
                }
            })
            .collect(),
        _ => s
            .iter()
            .map(|&v| if !is_null(v) { 0 } else { -1 })
            .collect(),
    }
}

/// Integer/timestamp slice vs constant comparison kernel (operator
/// matched once). The NULL sentinel is NULL.
#[inline]
/// Text-var slice vs constant bytes (round 2, #226): resolve each
/// row's span (literal inline, dictionary reference via target) and
/// compare bytes — no `String` allocation per row, NULL rows tri -1.
/// Round 3 (#226): when the partition carries dense ids, scan those
/// exactly like main's dictionary-id path — `=`/`<>` resolve the
/// constant to one dense id and compare ids; ordering operators
/// evaluate the comparison once per distinct id.
fn cmp_text_var_const(
    offsets: &[u64],
    blob: &[u8],
    dense: Option<&crate::types::TextVarDense<'_>>,
    c: &[u8],
    op: BinaryOp,
    len: usize,
) -> Vec<i8> {
    use std::cmp::Ordering;
    let tri_of = |b: &[u8]| -> i8 {
        let ord = b.cmp(c);
        let hit = match op {
            BinaryOp::Eq => ord == Ordering::Equal,
            BinaryOp::NotEq => ord != Ordering::Equal,
            BinaryOp::Lt => ord == Ordering::Less,
            BinaryOp::LtEq => ord != Ordering::Greater,
            BinaryOp::Gt => ord == Ordering::Greater,
            BinaryOp::GtEq => ord != Ordering::Less,
            _ => false,
        };
        tri_hit(hit)
    };
    if let Some(dense) = dense.filter(|d| d.ids.len() >= len) {
        let ids = &dense.ids[..len];
        if matches!(op, BinaryOp::Eq | BinaryOp::NotEq) {
            let negated = op == BinaryOp::NotEq;
            // Round 4 (#226): branch-free arithmetic select (hit /
            // null terms) so the loop vectorizes like the symbol
            // kernel; the branchy map form measured ~7x the
            // scan-over-baseline of pristine on warm decomps.
            let hit_tri: i32 = tri_hit(!negated) as i32;
            let miss_tri: i32 = tri_hit(negated) as i32;
            let mut out = vec![0i8; len];
            match dense.id_of(blob, c) {
                Some(target) => {
                    for (slot, &id) in out.iter_mut().zip(ids.iter()) {
                        let is_null = i32::from(id == crate::types::TEXT_DENSE_NULL);
                        let hit = i32::from(id == target);
                        *slot = (miss_tri + (hit_tri - miss_tri) * hit + (-1 - miss_tri) * is_null)
                            as i8;
                    }
                }
                None => {
                    for (slot, &id) in out.iter_mut().zip(ids.iter()) {
                        let is_null = i32::from(id == crate::types::TEXT_DENSE_NULL);
                        *slot = (miss_tri + (-1 - miss_tri) * is_null) as i8;
                    }
                }
            }
            return out;
        }
        // Ordering operators: one comparison per distinct value,
        // mapped over the dense ids (sentinel 2 = uncomputed).
        let mut by_id = vec![2i8; dense.dict.len()];
        let mut out = Vec::with_capacity(len);
        for &id in ids {
            if id == crate::types::TEXT_DENSE_NULL {
                out.push(-1);
                continue;
            }
            let slot = &mut by_id[id as usize];
            if *slot == 2 {
                *slot = match dense.bytes_at(blob, id) {
                    Some(b) => tri_of(b),
                    None => -1,
                };
            }
            out.push(*slot);
        }
        return out;
    }
    // Round 2 (#226): dictionary references memo by target offset in
    // a direct-mapped cache (tri-state per distinct value), so a
    // low-cardinality scan degrades to the u32-id compare shape.
    const CCACHE: usize = 8192;
    let mut cache: Vec<(u32, i8)> = vec![(u32::MAX, 0); CCACHE];
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let (Some(&lo), Some(&hi)) = (offsets.get(i), offsets.get(i + 1)) else {
            out.push(-1);
            continue;
        };
        if lo == hi {
            out.push(-1);
            continue;
        }
        let Some(span) = blob.get(lo as usize..hi as usize) else {
            out.push(-1);
            continue;
        };
        if let Some((target, _)) = crate::types::text_var_ref_parts(span) {
            let slot = (target.wrapping_mul(2654435761) >> 19) as usize & (CCACHE - 1);
            if cache[slot].0 == target {
                out.push(cache[slot].1);
                continue;
            }
            let t = match text_var_bytes_at(offsets, blob, i) {
                Some(b) => tri_of(b),
                None => -1,
            };
            cache[slot] = (target, t);
            out.push(t);
        } else {
            match text_var_bytes_at(offsets, blob, i) {
                Some(b) => out.push(tri_of(b)),
                None => out.push(-1),
            }
        }
    }
    out
}

fn cmp_i64_slice_const(s: &[i64], c: i64, op: BinaryOp) -> Vec<i8> {
    match op {
        BinaryOp::Eq => s
            .iter()
            .map(|&v| if v != LONG_NULL { tri_hit(v == c) } else { -1 })
            .collect(),
        BinaryOp::NotEq => s
            .iter()
            .map(|&v| if v != LONG_NULL { tri_hit(v != c) } else { -1 })
            .collect(),
        BinaryOp::Lt => s
            .iter()
            .map(|&v| if v != LONG_NULL { tri_hit(v < c) } else { -1 })
            .collect(),
        BinaryOp::LtEq => s
            .iter()
            .map(|&v| if v != LONG_NULL { tri_hit(v <= c) } else { -1 })
            .collect(),
        BinaryOp::Gt => s
            .iter()
            .map(|&v| if v != LONG_NULL { tri_hit(v > c) } else { -1 })
            .collect(),
        BinaryOp::GtEq => s
            .iter()
            .map(|&v| if v != LONG_NULL { tri_hit(v >= c) } else { -1 })
            .collect(),
        _ => s
            .iter()
            .map(|&v| if v != LONG_NULL { 0 } else { -1 })
            .collect(),
    }
}

/// Same-scale fixed-tier comparison kernel (§9.3): at a shared
/// scale, coefficient order is value order, so the typed loop is a
/// plain integer compare (the NULL sentinel reads as NULL).
fn cmp_num_slice_tri<T: Ord + Copy>(
    op: BinaryOp,
    a: &[T],
    b: &[T],
    null: T,
    len: usize,
) -> Vec<i8> {
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(match (a.get(i), b.get(i)) {
            (Some(&x), Some(&y)) if x != null && y != null => tri_hit(cmp_hit(op, x.cmp(&y))),
            _ => -1,
        });
    }
    out
}

/// 16-byte-tier slice vs constant comparison kernel (operator
/// matched once).
#[inline]
fn cmp_i128_slice_const(s: &[i128], c: i128, op: BinaryOp) -> Vec<i8> {
    match op {
        BinaryOp::Eq => s
            .iter()
            .map(|&v| {
                if v != NUMERIC16_NULL {
                    tri_hit(v == c)
                } else {
                    -1
                }
            })
            .collect(),
        BinaryOp::NotEq => s
            .iter()
            .map(|&v| {
                if v != NUMERIC16_NULL {
                    tri_hit(v != c)
                } else {
                    -1
                }
            })
            .collect(),
        BinaryOp::Lt => s
            .iter()
            .map(|&v| {
                if v != NUMERIC16_NULL {
                    tri_hit(v < c)
                } else {
                    -1
                }
            })
            .collect(),
        BinaryOp::LtEq => s
            .iter()
            .map(|&v| {
                if v != NUMERIC16_NULL {
                    tri_hit(v <= c)
                } else {
                    -1
                }
            })
            .collect(),
        BinaryOp::Gt => s
            .iter()
            .map(|&v| {
                if v != NUMERIC16_NULL {
                    tri_hit(v > c)
                } else {
                    -1
                }
            })
            .collect(),
        BinaryOp::GtEq => s
            .iter()
            .map(|&v| {
                if v != NUMERIC16_NULL {
                    tri_hit(v >= c)
                } else {
                    -1
                }
            })
            .collect(),
        _ => s
            .iter()
            .map(|&v| if v != NUMERIC16_NULL { 0 } else { -1 })
            .collect(),
    }
}

/// Typed comparison producing a tri-state mask (1 = true, 0 = false,
/// -1 = NULL). Returns `Ok(None)` when no typed kernel applies and the
/// caller should use the generic scalar path (mixed column-vs-column
/// numeric types, timestamp-vs-text, symbol ordering,...).
pub(crate) fn cmp_tri(
    op: BinaryOp,
    lv: &Vector<'_>,
    rv: &Vector<'_>,
    chunk: &ChunkView<'_>,
) -> Result<Option<Vec<i8>>> {
    let len = chunk.len;
    // Hot direct loops: slice vs broadcast constant.
    match (lv, rv) {
        (Vector::FloatSlice(s), Vector::Const(cv)) => {
            if let Some(c) = const_f64_of(cv) {
                return Ok(Some(match c {
                    None => vec![-1; len],
                    Some(c) => cmp_f64_slice_const(s, c, op),
                }));
            }
        }
        (Vector::Const(cv), Vector::FloatSlice(s)) => {
            if let Some(c) = const_f64_of(cv) {
                let rop = rev_cmp(op);
                return Ok(Some(match c {
                    None => vec![-1; len],
                    Some(c) => cmp_f64_slice_const(s, c, rop),
                }));
            }
        }
        (Vector::TimestampSlice(s), Vector::Const(Value::Text(t))) => {
            // Timestamp literal: parse once per chunk (the generic
            // scalar path would re-parse it for every row).
            if let Ok(c) = parse_timestamp_ns(t) {
                return Ok(Some(cmp_i64_slice_const(s, c, op)));
            }
        }
        (Vector::Const(Value::Text(t)), Vector::TimestampSlice(s)) => {
            if let Ok(c) = parse_timestamp_ns(t) {
                let rop = rev_cmp(op);
                return Ok(Some(cmp_i64_slice_const(s, c, rop)));
            }
        }
        (Vector::LongSlice(s) | Vector::TimestampSlice(s), Vector::Const(cv)) => {
            if let Some(c) = const_i64_of(cv) {
                return Ok(Some(match c {
                    None => vec![-1; len],
                    Some(c) => cmp_i64_slice_const(s, c, op),
                }));
            }
        }
        (Vector::Const(cv), Vector::LongSlice(s) | Vector::TimestampSlice(s)) => {
            if let Some(c) = const_i64_of(cv) {
                let rop = rev_cmp(op);
                return Ok(Some(match c {
                    None => vec![-1; len],
                    Some(c) => cmp_i64_slice_const(s, c, rop),
                }));
            }
        }
        (
            Vector::TextVarSlice {
                offsets,
                blob,
                dense,
            },
            Vector::Const(cv),
        ) => match cv {
            Value::Null => return Ok(Some(vec![-1; len])),
            Value::Text(t) => {
                return Ok(Some(cmp_text_var_const(
                    offsets,
                    blob,
                    dense.as_ref(),
                    t.as_bytes(),
                    op,
                    len,
                )));
            }
            _ => {}
        },
        (
            Vector::Const(cv),
            Vector::TextVarSlice {
                offsets,
                blob,
                dense,
            },
        ) => match cv {
            Value::Null => return Ok(Some(vec![-1; len])),
            Value::Text(t) => {
                let rop = rev_cmp(op);
                return Ok(Some(cmp_text_var_const(
                    offsets,
                    blob,
                    dense.as_ref(),
                    t.as_bytes(),
                    rop,
                    len,
                )));
            }
            _ => {}
        },
        (Vector::SymbolSlice(s), Vector::Const(cv))
        | (Vector::Const(cv), Vector::SymbolSlice(s)) => {
            if matches!(op, BinaryOp::Eq | BinaryOp::NotEq) {
                // Resolve the constant once per chunk; unknown symbols
                // never equal (without scanning strings), mirroring the
                // generic scalar semantics.
                enum Resolved {
                    NullConst,
                    Known(u32),
                    Unknown,
                }
                let resolved = match cv {
                    Value::Null => Some(Resolved::NullConst),
                    Value::Text(t) => Some(match chunk.dict.resolve(t) {
                        Some(idx) => Resolved::Known(idx),
                        None => Resolved::Unknown,
                    }),
                    _ => None,
                };
                if let Some(resolved) = resolved {
                    let negated = op == BinaryOp::NotEq;
                    return Ok(Some(match resolved {
                        Resolved::NullConst => vec![-1; len],
                        Resolved::Known(r) => s
                            .iter()
                            .map(|&idx| {
                                if idx == SYMBOL_NULL {
                                    -1
                                } else {
                                    tri_hit((idx == r) != negated)
                                }
                            })
                            .collect(),
                        Resolved::Unknown => s
                            .iter()
                            .map(|&idx| {
                                if idx == SYMBOL_NULL {
                                    -1
                                } else {
                                    tri_hit(negated)
                                }
                            })
                            .collect(),
                    }));
                }
            }
        }
        _ => {}
    }
    // Same-scale fixed-tier numeric kernels (§9.3).
    match (lv, rv) {
        (
            Vector::Numeric8Slice {
                coeff: a,
                scale: sa,
            },
            Vector::Numeric8Slice {
                coeff: b,
                scale: sb,
            },
        ) if sa == sb => {
            return Ok(Some(cmp_num_slice_tri(op, a, b, NUMERIC8_NULL, len)));
        }
        (
            Vector::Numeric16Slice {
                coeff: a,
                scale: sa,
            },
            Vector::Numeric16Slice {
                coeff: b,
                scale: sb,
            },
        ) if sa == sb => {
            return Ok(Some(cmp_num_slice_tri(op, a, b, NUMERIC16_NULL, len)));
        }
        (Vector::Numeric8Slice { coeff: a, scale }, Vector::Const(cv)) => {
            match const_coeff_at_scale(cv, *scale) {
                ConstCoeff::Null => return Ok(Some(vec![-1; len])),
                ConstCoeff::Exact(c) => {
                    if let Ok(c) = i64::try_from(c) {
                        return Ok(Some(cmp_i64_slice_const(a, c, op)));
                    }
                }
                ConstCoeff::Fallback => {}
            }
        }
        (Vector::Const(cv), Vector::Numeric8Slice { coeff: a, scale }) => {
            match const_coeff_at_scale(cv, *scale) {
                ConstCoeff::Null => return Ok(Some(vec![-1; len])),
                ConstCoeff::Exact(c) => {
                    if let Ok(c) = i64::try_from(c) {
                        return Ok(Some(cmp_i64_slice_const(a, c, rev_cmp(op))));
                    }
                }
                ConstCoeff::Fallback => {}
            }
        }
        (Vector::Numeric16Slice { coeff: a, scale }, Vector::Const(cv)) => {
            match const_coeff_at_scale(cv, *scale) {
                ConstCoeff::Null => return Ok(Some(vec![-1; len])),
                ConstCoeff::Exact(c) => {
                    return Ok(Some(cmp_i128_slice_const(a, c, op)));
                }
                ConstCoeff::Fallback => {}
            }
        }
        (Vector::Const(cv), Vector::Numeric16Slice { coeff: a, scale }) => {
            match const_coeff_at_scale(cv, *scale) {
                ConstCoeff::Null => return Ok(Some(vec![-1; len])),
                ConstCoeff::Exact(c) => {
                    return Ok(Some(cmp_i128_slice_const(a, c, rev_cmp(op))));
                }
                ConstCoeff::Fallback => {}
            }
        }
        _ => {}
    }
    // Generic typed-pair kernels.
    if let (Some(a), Some(b)) = (i64_col(lv), i64_col(rv)) {
        return Ok(Some(cmp_i64_tri(op, &a, &b, len)));
    }
    if let (Some(a), Some(b)) = (f64_col(lv), f64_col(rv)) {
        return Ok(Some(cmp_f64_tri(op, &a, &b, len)));
    }
    // A float column against an exactly-representable integer constant
    // (and vice versa for integral float constants) stays typed.
    if let Some(a) = f64_col(lv) {
        if let Vector::Const(Value::Long(x)) = rv {
            if i64_exact_as_f64(*x) {
                let b = F64Col::Const(Some(*x as f64));
                return Ok(Some(cmp_f64_tri(op, &a, &b, len)));
            }
        }
    }
    if let Some(b) = f64_col(rv) {
        if let Vector::Const(Value::Long(x)) = lv {
            if i64_exact_as_f64(*x) {
                let a = F64Col::Const(Some(*x as f64));
                return Ok(Some(cmp_f64_tri(op, &a, &b, len)));
            }
        }
    }
    if let Some(a) = i64_col(lv) {
        if let Vector::Const(cv) = rv {
            if let Some(c) = const_i64_of(cv) {
                return Ok(Some(cmp_i64_tri(op, &a, &I64Col::Const(c), len)));
            }
        }
    }
    if let Some(b) = i64_col(rv) {
        if let Vector::Const(cv) = lv {
            if let Some(c) = const_i64_of(cv) {
                return Ok(Some(cmp_i64_tri(op, &I64Col::Const(c), &b, len)));
            }
        }
    }
    if let (Some(a), Some(b)) = (bool_col(lv), bool_col(rv)) {
        return Ok(Some(cmp_bool_tri(op, &a, &b, len)));
    }
    Ok(None)
}

/// Convert a tri-state mask to a boolean vector.
pub(super) fn tri_to_boolvec(tri: Vec<i8>) -> Vector<'static> {
    Vector::BoolVec(
        tri.into_iter()
            .map(|t| match t {
                1 => Some(true),
                0 => Some(false),
                _ => None,
            })
            .collect(),
    )
}

/// Typed arithmetic over numeric columns. Mirrors `apply_binary_scalar`
/// exactly (NULL propagation first, then checked integer ops with
/// division-by-zero errors; float division-by-zero and finite-input
/// overflow are errors too; computed NaN stays a value).
/// Returns `Ok(None)` when no typed kernel applies.
pub(super) fn typed_arith(
    op: BinaryOp,
    lv: &Vector<'_>,
    rv: &Vector<'_>,
    left_ty: SqlType,
    right_ty: SqlType,
    result_ty: SqlType,
    len: usize,
) -> Option<Result<Vector<'static>>> {
    // DATE operands are carried type-erased as midnight `TimestampVec` s, so
    // `i64_col` would happily feed their nanoseconds to the integer kernel.
    // `date - date` is typed `Int` but means whole *days* (see
    // `apply_binary_scalar`'s `date_diff_days` arm); raw subtraction not
    // only overflows i32 for any gap, it returns the wrong unit.
    // `DATE '…'` literals escape this kernel only because they stay a
    // `Vector::Const(Value::Date)` that `i64_col` refuses — casts and
    // columns do not. Route every DATE arithmetic expression through the
    // scalar kernel so both forms agree.
    if left_ty == SqlType::Date || right_ty == SqlType::Date {
        return None;
    }
    match result_ty {
        SqlType::Float => {
            let a = f64_src(lv)?;
            let b = f64_src(rv)?;
            // Slice×slice fast path (the common gathered/storage
            // shape): zip directly instead of per-row enum dispatch,
            // with the operator selected once outside the loop.
            // Storage NaN inputs are NULL (None); computed NaN
            // results are genuine values (Some(NaN)). Division by
            // zero is a 22012 error and finite-input overflow a
            // 22003 error, mirroring `apply_binary_scalar`.
            fn zip_arith<F: Fn(f64, f64) -> f64>(
                x: &[f64],
                y: &[f64],
                len: usize,
                is_div_op: bool,
                f: F,
            ) -> Result<Vec<Option<f64>>> {
                let n = x.len().min(y.len()).min(len);
                let mut out: Vec<Option<f64>> = Vec::with_capacity(len);
                for (&p, &q) in x[..n].iter().zip(y[..n].iter()) {
                    // Only the canonical quiet-NaN bits are the storage
                    // NULL sentinel; a genuine NaN (escaped payload)
                    // propagates through the arithmetic like PG.
                    if p.to_bits() == crate::types::FLOAT_NULL_BITS
                        || q.to_bits() == crate::types::FLOAT_NULL_BITS
                    {
                        out.push(None);
                        continue;
                    }
                    if is_div_op && q == 0.0 && !p.is_nan() {
                        return Err(Error::DivisionByZero);
                    }
                    let v = f(p, q);
                    check_float_overflow(v, p, q)?;
                    out.push(Some(v));
                }
                out.resize(len, None);
                Ok(out)
            }
            if let (
                F64Src::Num(NumCol::F(F64Col::Slice(x))),
                F64Src::Num(NumCol::F(F64Col::Slice(y))),
            ) = (&a, &b)
            {
                let is_div_op = matches!(op, BinaryOp::Divide | BinaryOp::Modulo);
                let out = match op {
                    BinaryOp::Plus => zip_arith(x, y, len, is_div_op, |p, q| p + q),
                    BinaryOp::Minus => zip_arith(x, y, len, is_div_op, |p, q| p - q),
                    BinaryOp::Multiply => zip_arith(x, y, len, is_div_op, |p, q| p * q),
                    BinaryOp::Divide => zip_arith(x, y, len, is_div_op, |p, q| p / q),
                    BinaryOp::Modulo => zip_arith(x, y, len, is_div_op, |p, q| p % q),
                    _ => return None,
                };
                return Some(out.map(Vector::FloatVec));
            }
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match (a.get(i), b.get(i)) {
                        (Some(x), Some(y)) => {
                            if matches!(op, BinaryOp::Divide | BinaryOp::Modulo) {
                                check_float_divisor(x, y)?;
                            }
                            let v = match op {
                                BinaryOp::Plus => x + y,
                                BinaryOp::Minus => x - y,
                                BinaryOp::Multiply => x * y,
                                BinaryOp::Divide => x / y,
                                BinaryOp::Modulo => x % y,
                                _ => {
                                    return Err(Error::TypeError(
                                        "internal: non-arithmetic operator in arithmetic".into(),
                                    ))
                                }
                            };
                            Some(check_float_overflow(v, x, y)?)
                        }
                        _ => None,
                    });
                }
                Ok(Vector::FloatVec(out))
            })())
        }
        SqlType::Long => {
            // Timestamp difference: ts - ts -> long nanoseconds.
            if left_ty == SqlType::Timestamp && right_ty == SqlType::Timestamp {
                if op != BinaryOp::Minus {
                    return None;
                }
                let a = i64_col(lv)?;
                let b = i64_col(rv)?;
                return Some((|| {
                    let mut out = Vec::with_capacity(len);
                    for i in 0..len {
                        out.push(match (a.get(i), b.get(i)) {
                            (Some(x), Some(y)) => {
                                Some(x.checked_sub(y).ok_or_else(|| {
                                    overflow_err("timestamp difference overflowed")
                                })?)
                            }
                            _ => None,
                        });
                    }
                    Ok(Vector::LongVec(out))
                })());
            }
            let a = i64_col(lv)?;
            let b = i64_col(rv)?;
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match (a.get(i), b.get(i)) {
                        (Some(x), Some(y)) => {
                            let v = match op {
                                BinaryOp::Plus => x.checked_add(y),
                                BinaryOp::Minus => x.checked_sub(y),
                                BinaryOp::Multiply => x.checked_mul(y),
                                BinaryOp::Divide => {
                                    if y == 0 {
                                        return Err(Error::DivisionByZero);
                                    }
                                    x.checked_div(y)
                                }
                                BinaryOp::Modulo => {
                                    if y == 0 {
                                        return Err(Error::DivisionByZero);
                                    }
                                    x.checked_rem(y)
                                }
                                _ => {
                                    return Err(Error::TypeError(
                                        "internal: non-arithmetic operator in arithmetic".into(),
                                    ))
                                }
                            };
                            Some(v.ok_or_else(|| overflow_err("integer arithmetic overflowed"))?)
                        }
                        _ => None,
                    });
                }
                Ok(Vector::LongVec(out))
            })())
        }
        SqlType::Real => {
            // Mirror `apply_binary_scalar`'s Real arm exactly: f64
            // compute, one f32 rounding of the result.
            let a = f64_src(lv)?;
            let b = f64_src(rv)?;
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match (a.get(i), b.get(i)) {
                        (Some(x), Some(y)) => {
                            if matches!(op, BinaryOp::Divide | BinaryOp::Modulo) {
                                check_float_divisor(x, y)?;
                            }
                            let v = match op {
                                BinaryOp::Plus => x + y,
                                BinaryOp::Minus => x - y,
                                BinaryOp::Multiply => x * y,
                                BinaryOp::Divide => x / y,
                                BinaryOp::Modulo => x % y,
                                _ => {
                                    return Err(Error::TypeError(
                                        "internal: non-arithmetic operator in arithmetic".into(),
                                    ))
                                }
                            };
                            let v32 = v as f32;
                            if x.is_finite() && y.is_finite() && v32.is_infinite() {
                                return Err(Error::Overflow("value out of range: overflow".into()));
                            }
                            Some(f64::from(v32))
                        }
                        _ => None,
                    });
                }
                Ok(Vector::FloatVec(out))
            })())
        }
        SqlType::Int | SqlType::Short => {
            // Integer arithmetic checked in i64, then range-checked
            // at the result width (Int -> i32; Short results do not
            // arise from `arith_result` but are checked anyway).
            let a = i64_col(lv)?;
            let b = i64_col(rv)?;
            let check = |v: i64| -> Result<i64> {
                Ok(match result_ty {
                    SqlType::Short => i64::from(checked_short(v)?),
                    _ => i64::from(checked_int(v)?),
                })
            };
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match (a.get(i), b.get(i)) {
                        (Some(x), Some(y)) => {
                            let v = match op {
                                BinaryOp::Plus => x.checked_add(y),
                                BinaryOp::Minus => x.checked_sub(y),
                                BinaryOp::Multiply => x.checked_mul(y),
                                BinaryOp::Divide => {
                                    if y == 0 {
                                        return Err(Error::DivisionByZero);
                                    }
                                    x.checked_div(y)
                                }
                                BinaryOp::Modulo => {
                                    if y == 0 {
                                        return Err(Error::DivisionByZero);
                                    }
                                    x.checked_rem(y)
                                }
                                _ => {
                                    return Err(Error::TypeError(
                                        "internal: non-arithmetic operator in arithmetic".into(),
                                    ))
                                }
                            };
                            let v =
                                v.ok_or_else(|| overflow_err("integer arithmetic overflowed"))?;
                            Some(check(v)?)
                        }
                        _ => None,
                    });
                }
                Ok(Vector::LongVec(out))
            })())
        }
        SqlType::Timestamp => {
            let a = i64_col(lv)?;
            let b = i64_col(rv)?;
            let valid = (left_ty == SqlType::Timestamp
                && right_ty.is_integer()
                && matches!(op, BinaryOp::Plus | BinaryOp::Minus))
                || (left_ty.is_integer() && right_ty == SqlType::Timestamp && op == BinaryOp::Plus);
            if !valid {
                return None;
            }
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match (a.get(i), b.get(i)) {
                        (Some(x), Some(y)) => {
                            let v = if op == BinaryOp::Plus {
                                x.checked_add(y)
                            } else {
                                x.checked_sub(y)
                            };
                            let v =
                                v.ok_or_else(|| overflow_err("timestamp arithmetic overflowed"))?;
                            if v == TIMESTAMP_NULL {
                                return Err(overflow_err("timestamp arithmetic overflowed"));
                            }
                            Some(v)
                        }
                        _ => None,
                    });
                }
                // Timestamp arithmetic yields a TimestampVec whose NULL
                // sentinel semantics match storage (i64::MIN = NULL);
                // a result landing on the sentinel is rejected above
                // instead of silently reading back as NULL.
                Ok(Vector::TimestampVec(out))
            })())
        }
        SqlType::Numeric(tm) => {
            // Exact decimal kernel: per-row `Decimal` ops (§8.3
            // scale rules), then the planner's result typmod.
            if !vector_decimal_capable(lv) || !vector_decimal_capable(rv) {
                return None;
            }
            Some((|| {
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    out.push(match (vector_decimal_at(lv, i), vector_decimal_at(rv, i)) {
                        (Some(a), Some(b)) => {
                            let v = match op {
                                BinaryOp::Plus => a.add(&b)?,
                                BinaryOp::Minus => a.sub(&b)?,
                                BinaryOp::Multiply => a.mul(&b)?,
                                BinaryOp::Divide => a.div(&b)?,
                                BinaryOp::Modulo => a.rem(&b)?,
                                _ => {
                                    return Err(Error::TypeError(
                                        "internal: non-arithmetic operator in arithmetic".into(),
                                    ))
                                }
                            };
                            Some(v.apply_precision_scale(
                                crate::types::numeric_precision(tm),
                                crate::types::numeric_scale(tm),
                            )?)
                        }
                        _ => None,
                    });
                }
                Ok(Vector::NumericVec(out))
            })())
        }
        _ => None,
    }
}

/// Materialize a boolean vector as a tri-state mask (fallback path).
pub(super) fn vector_to_tri(v: &Vector<'_>, chunk: &ChunkView<'_>) -> Vec<i8> {
    match v {
        Vector::BoolSlice(s) => s
            .iter()
            .map(|&b| crate::types::bool_from_stored(b).map_or(-1, tri_hit))
            .collect(),
        Vector::BoolVec(s) => s
            .iter()
            .map(|o| match o {
                Some(true) => 1,
                Some(false) => 0,
                None => -1,
            })
            .collect(),
        Vector::BoolOptSlice(s) => s
            .iter()
            .map(|o| match o {
                Some(true) => 1,
                Some(false) => 0,
                None => -1,
            })
            .collect(),
        Vector::Const(cv) => match cv {
            Value::Bool(true) => vec![1; chunk.len],
            Value::Bool(false) => vec![0; chunk.len],
            _ => vec![-1; chunk.len],
        },
        _ => (0..chunk.len)
            .map(|i| match v.get_scalar(i, chunk.dict) {
                ScalarRef::Bool(true) => 1,
                ScalarRef::Bool(false) => 0,
                _ => -1,
            })
            .collect(),
    }
}

/// `IS [NOT] NULL` over any vector, as a tri-state mask (never NULL).
pub(super) fn is_null_tri(v: &Vector<'_>, negated: bool, len: usize) -> Vec<i8> {
    let hit = |is_null: bool| tri_hit(is_null != negated);
    match v {
        Vector::Const(cv) => vec![hit(cv.is_null()); len],
        Vector::BoolSlice(s) => s
            .iter()
            .map(|&b| hit(crate::types::bool_from_stored(b).is_none()))
            .collect(),
        Vector::BoolVec(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::LongSlice(s) | Vector::TimestampSlice(s) => {
            s.iter().map(|&x| hit(x == LONG_NULL)).collect()
        }
        Vector::ShortSlice(s) => s.iter().map(|&x| hit(x == SHORT_NULL)).collect(),
        Vector::IntSlice(s) => s.iter().map(|&x| hit(x == INT_NULL)).collect(),
        Vector::LongVec(s) | Vector::TimestampVec(s) => {
            s.iter().map(|o| hit(o.is_none())).collect()
        }
        Vector::RealSlice(s) => s.iter().map(|&x| hit(x.is_nan())).collect(),
        Vector::FloatSlice(s) => s
            .iter()
            .map(|&x| hit(x.to_bits() == crate::types::FLOAT_NULL_BITS))
            .collect(),
        Vector::FloatVec(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::SymbolSlice(s) => s.iter().map(|&x| hit(x == SYMBOL_NULL)).collect(),
        Vector::TextVec(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::BoolOptSlice(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::TextSlice(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::Numeric8Slice { coeff, .. } => {
            coeff.iter().map(|&x| hit(x == NUMERIC8_NULL)).collect()
        }
        Vector::Numeric16Slice { coeff, .. } => {
            coeff.iter().map(|&x| hit(x == NUMERIC16_NULL)).collect()
        }
        Vector::NumericVec(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::NumericOptSlice(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::NumericVar { offsets, blob, .. } => decode_numeric_var(offsets, blob)
            .iter()
            .map(|o| hit(o.is_none()))
            .collect(),
        Vector::TextVarSlice {
            offsets,
            dense: Some(dense),
            ..
        } if dense.ids.len() >= len => dense
            .ids
            .iter()
            .take(len)
            .map(|&id| hit(id == crate::types::TEXT_DENSE_NULL))
            .collect(),
        Vector::TextVarSlice { offsets, .. } => {
            offsets.windows(2).map(|w| hit(w[0] == w[1])).collect()
        }
        Vector::UuidSlice(s) => s.iter().map(|u| hit(u.is_null())).collect(),
        Vector::UuidVec(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::UuidOptSlice(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::IntervalVec(s) => s.iter().map(|o| hit(o.is_none())).collect(),
        Vector::IntervalSlice(s) => s.iter().map(|o| hit(o.is_none())).collect(),
    }
}

/// Three-valued negation (NULL stays NULL).
pub(super) fn tri_not(t: Vec<i8>) -> Vec<i8> {
    t.into_iter()
        .map(|x| match x {
            1 => 0,
            0 => 1,
            _ => -1,
        })
        .collect()
}

pub(super) fn tri_and(a: Vec<i8>, b: Vec<i8>) -> Vec<i8> {
    a.into_iter()
        .zip(b)
        .map(|(x, y)| {
            if x == 0 || y == 0 {
                0
            } else if x == 1 && y == 1 {
                1
            } else {
                -1
            }
        })
        .collect()
}

pub(super) fn tri_or(a: Vec<i8>, b: Vec<i8>) -> Vec<i8> {
    a.into_iter()
        .zip(b)
        .map(|(x, y)| {
            if x == 1 || y == 1 {
                1
            } else if x == 0 && y == 0 {
                0
            } else {
                -1
            }
        })
        .collect()
}

/// Generic per-scalar comparison fallback (used when no typed kernel
/// applies), producing a tri-state mask.
pub(super) fn generic_cmp_tri(
    op: BinaryOp,
    lv: &Vector<'_>,
    rv: &Vector<'_>,
    left_ty: SqlType,
    right_ty: SqlType,
    chunk: &ChunkView<'_>,
) -> Result<Vec<i8>> {
    let mut out = Vec::with_capacity(chunk.len);
    for i in 0..chunk.len {
        let v = apply_binary_scalar(
            op,
            lv.get_scalar(i, chunk.dict),
            rv.get_scalar(i, chunk.dict),
            left_ty,
            right_ty,
            SqlType::Bool,
            chunk.dict,
        )?;
        out.push(match v {
            Value::Bool(true) => 1,
            Value::Bool(false) => 0,
            _ => -1,
        });
    }
    Ok(out)
}

/// Typed `IN` list evaluation (constant elements only), mirroring
/// `eval_in_list` semantics: a match wins over NULL elements, otherwise
/// a NULL element (or NULL left operand) yields NULL. Returns `None`
/// to fall back to the generic path.
pub(super) fn typed_in_tri(
    lv: &Vector<'_>,
    elems: &[Vector<'_>],
    negated: bool,
    chunk: &ChunkView<'_>,
) -> Option<Vec<i8>> {
    let len = chunk.len;
    // Empty list: PostgreSQL's quantified-comparison identity decides
    // before the NULL left operand matters (`x IN (∅)` is FALSE and
    // `x NOT IN (∅)` is TRUE even when `x` is NULL).
    let empty_list = elems.is_empty();
    let finish = |found: bool, saw_null_elem: bool, is_null_left: bool| -> i8 {
        if empty_list {
            tri_hit(negated)
        } else if is_null_left {
            -1
        } else if found {
            tri_hit(!negated)
        } else if saw_null_elem {
            -1
        } else {
            tri_hit(negated)
        }
    };
    // Symbol left operand with constant text/symbol/NULL elements.
    if let Vector::SymbolSlice(s) = lv {
        let mut set: Vec<u32> = Vec::with_capacity(elems.len());
        let mut saw_null_elem = false;
        for e in elems {
            match e {
                Vector::Const(Value::Null) => saw_null_elem = true,
                Vector::Const(Value::Text(t)) => {
                    if let Some(idx) = chunk.dict.resolve(t) {
                        set.push(idx);
                    }
                }
                _ => return None,
            }
        }
        return Some(
            s.iter()
                .map(|&idx| {
                    if idx == SYMBOL_NULL {
                        finish(false, saw_null_elem, true)
                    } else {
                        finish(set.contains(&idx), saw_null_elem, false)
                    }
                })
                .collect(),
        );
    }
    // Text-var left operand (round 2, #226): constant text/NULL
    // elements resolved once; per-row resolved-span membership, no
    // allocation.
    if let Vector::TextVarSlice {
        offsets,
        blob,
        dense,
    } = lv
    {
        let mut set: Vec<&[u8]> = Vec::with_capacity(elems.len());
        let mut saw_null_elem = false;
        for e in elems {
            match e {
                Vector::Const(Value::Null) => saw_null_elem = true,
                Vector::Const(Value::Text(t)) => set.push(t.as_bytes()),
                _ => return None,
            }
        }
        // Round 3 (#226): resolve constants to dense ids once and
        // scan ids like the symbol arm above, with the tri-state
        // outcomes hoisted out of the per-row closure.
        if !empty_list {
            if let Some(dense) = dense.as_ref().filter(|d| d.ids.len() >= len) {
                let mut id_set: Vec<u32> = Vec::with_capacity(set.len());
                for b in &set {
                    if let Some(id) = dense.id_of(blob, b) {
                        id_set.push(id);
                    }
                }
                let found_tri = finish(true, saw_null_elem, false);
                let missed_tri = finish(false, saw_null_elem, false);
                let ids = &dense.ids[..len];
                if id_set.len() == 1 {
                    let target = id_set[0];
                    return Some(
                        ids.iter()
                            .map(|&id| {
                                if id == crate::types::TEXT_DENSE_NULL {
                                    -1
                                } else if id == target {
                                    found_tri
                                } else {
                                    missed_tri
                                }
                            })
                            .collect(),
                    );
                }
                // Round 4 (#226): for short lists scan the resolved
                // ids directly (the symbol arm's shape: a handful of
                // u32 compares in registers) instead of loading a
                // mark byte per row from a dict-sized array; for
                // long lists fold the mark array into a per-id
                // tri-state table so the per-row work is one load of
                // the final i8, with no found/missed select branch.
                if id_set.len() <= 16 {
                    // Round 4 (#226): explicit compares for the
                    // common short lists + arithmetic select, so
                    // the loop vectorizes (warm decomp: the map /
                    // contains form scanned ~8x slower than the
                    // pristine symbol arm).
                    let found = found_tri as i32;
                    let missed = missed_tri as i32;
                    let mut out = vec![0i8; len];
                    match id_set.len() {
                        0 => {
                            for (slot, &id) in out.iter_mut().zip(ids.iter()) {
                                let is_null = i32::from(id == crate::types::TEXT_DENSE_NULL);
                                *slot = (missed + (-1 - missed) * is_null) as i8;
                            }
                        }
                        1..=4 => {
                            let (t0, t1, t2, t3) = (
                                id_set[0],
                                id_set.get(1).copied().unwrap_or(u32::MAX),
                                id_set.get(2).copied().unwrap_or(u32::MAX),
                                id_set.get(3).copied().unwrap_or(u32::MAX),
                            );
                            for (slot, &id) in out.iter_mut().zip(ids.iter()) {
                                let is_null = i32::from(id == crate::types::TEXT_DENSE_NULL);
                                // Pad targets are u32::MAX, the
                                // NULL sentinel: mask them out.
                                let hit =
                                    i32::from((id == t0) | (id == t1) | (id == t2) | (id == t3))
                                        & (1 - is_null);
                                *slot = (missed + (found - missed) * hit + (-1 - missed) * is_null)
                                    as i8;
                            }
                        }
                        _ => {
                            for (slot, &id) in out.iter_mut().zip(ids.iter()) {
                                *slot = if id == crate::types::TEXT_DENSE_NULL {
                                    -1
                                } else if id_set.contains(&id) {
                                    found_tri
                                } else {
                                    missed_tri
                                };
                            }
                        }
                    }
                    return Some(out);
                }
                let mut by_id = vec![missed_tri; dense.dict.len()];
                for &id in &id_set {
                    by_id[id as usize] = found_tri;
                }
                let mut out = Vec::with_capacity(len);
                for &id in ids {
                    out.push(if id == crate::types::TEXT_DENSE_NULL {
                        -1
                    } else {
                        by_id[id as usize]
                    });
                }
                return Some(out);
            }
        }
        // Direct-mapped memo by reference target (round 2, #226).
        const ICACHE: usize = 8192;
        let mut cache: Vec<(u32, bool)> = vec![(u32::MAX, false); ICACHE];
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            let (Some(&lo), Some(&hi)) = (offsets.get(i), offsets.get(i + 1)) else {
                out.push(finish(false, saw_null_elem, true));
                continue;
            };
            if lo == hi {
                out.push(finish(false, saw_null_elem, true));
                continue;
            }
            let Some(span) = blob.get(lo as usize..hi as usize) else {
                out.push(finish(false, saw_null_elem, true));
                continue;
            };
            if let Some((target, _)) = crate::types::text_var_ref_parts(span) {
                let slot = (target.wrapping_mul(2654435761) >> 19) as usize & (ICACHE - 1);
                if cache[slot].0 == target {
                    out.push(finish(cache[slot].1, saw_null_elem, false));
                    continue;
                }
                let found = match text_var_bytes_at(offsets, blob, i) {
                    Some(b) => set.contains(&b),
                    None => false,
                };
                cache[slot] = (target, found);
                out.push(finish(found, saw_null_elem, false));
            } else {
                out.push(match text_var_bytes_at(offsets, blob, i) {
                    None => finish(false, saw_null_elem, true),
                    Some(b) => finish(set.contains(&b), saw_null_elem, false),
                });
            }
        }
        return Some(out);
    }
    // Integer left operand with constant integer/NULL elements.
    if let Some(col) = i64_col(lv) {
        let mut set: Vec<i64> = Vec::with_capacity(elems.len());
        let mut saw_null_elem = false;
        for e in elems {
            match e {
                Vector::Const(Value::Null) => saw_null_elem = true,
                Vector::Const(Value::Long(x)) | Vector::Const(Value::Timestamp(x)) => set.push(*x),
                _ => return None,
            }
        }
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            out.push(match col.get(i) {
                None => finish(false, saw_null_elem, true),
                Some(x) => finish(set.contains(&x), saw_null_elem, false),
            });
        }
        return Some(out);
    }
    // Float left operand with constant float/NULL elements (integer
    // constants only when exactly representable, matching comparison
    // semantics).
    if let Some(col) = f64_col(lv) {
        let mut set: Vec<f64> = Vec::with_capacity(elems.len());
        let mut saw_null_elem = false;
        // A NaN element is a genuine value under PG ordering (NaN =
        // NaN), never a NULL element: track it separately because
        // `f64` equality in `set.contains` can never match it.
        let mut saw_nan_elem = false;
        for e in elems {
            match e {
                Vector::Const(Value::Null) => saw_null_elem = true,
                Vector::Const(Value::Float(f)) => {
                    if f.is_nan() {
                        saw_nan_elem = true;
                    } else {
                        set.push(*f);
                    }
                }
                Vector::Const(Value::Long(x)) if i64_exact_as_f64(*x) => set.push(*x as f64),
                _ => return None,
            }
        }
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            out.push(match col.get(i) {
                None => finish(false, saw_null_elem, true),
                Some(x) => finish(
                    set.contains(&x) || (saw_nan_elem && x.is_nan()),
                    saw_null_elem,
                    false,
                ),
            });
        }
        return Some(out);
    }
    // Boolean left operand with constant boolean/NULL elements.
    if let Some(col) = bool_col(lv) {
        let mut set: Vec<bool> = Vec::with_capacity(elems.len());
        let mut saw_null_elem = false;
        for e in elems {
            match e {
                Vector::Const(Value::Null) => saw_null_elem = true,
                Vector::Const(Value::Bool(b)) => set.push(*b),
                _ => return None,
            }
        }
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            out.push(match col.get(i) {
                None => finish(false, saw_null_elem, true),
                Some(x) => finish(set.contains(&x), saw_null_elem, false),
            });
        }
        return Some(out);
    }
    None
}

pub(super) fn tri_bool(t: i8) -> Option<bool> {
    match t {
        1 => Some(true),
        0 => Some(false),
        _ => None,
    }
}
