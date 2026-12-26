use super::*;

/// A single SQL value in a result set.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// SQL NULL (any type).
    Null,
    /// Boolean value.
    Bool(bool),
    /// 64-bit integer.
    Long(i64),
    /// 64-bit float. Computed results may carry a genuine NaN (as in
    /// PostgreSQL); only storage slices use NaN as their NULL sentinel,
    /// and those surface as [`Value::Null`] when read.
    Float(f64),
    /// Text (symbol columns surface here as their dictionary string).
    Text(String),
    /// Timestamp, nanoseconds since the Unix epoch (UTC).
    Timestamp(i64),
    /// Date, stored as UTC-midnight nanoseconds since the epoch. The
    /// bytes are exactly those a `TIMESTAMP` at midnight would carry;
    /// the separate variant keeps SQL `date` semantics (day arithmetic,
    /// `YYYY-MM-DD` text, OID 1082) distinct from `timestamp`.
    Date(i64),
    /// Time of day, nanoseconds since midnight (0..86_400e9). Like
    /// `DATE`, it travels type-erased as a small `ScalarRef::Timestamp`
    /// through the vector evaluator and is re-tagged by planned type.
    Time(i64),
    /// Timestamp with time zone, nanoseconds since the Unix epoch
    /// (UTC instant — identical bytes to `Timestamp`; displayed in
    /// the session zone).
    TimestampTz(i64),
    /// Interval: (months, days, time nanoseconds), PostgreSQL's
    /// three-field representation. Expression-only.
    Interval(crate::sql::tz::PgInterval),
    /// Exact decimal value (specials are genuine values here:
    /// `NaN`/`±Infinity` are not NULL for numeric).
    Numeric(Decimal),
    /// UUID/GUID (16 bytes; the all-zero GUID is NULL).
    Uuid(Uuid),
}

impl Value {
    /// Whether this value is SQL NULL.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// Render Postgres-style: `t`/`f` for bools, `YYYY-MM-DD HH:MM:SS.ffffff`
    /// for timestamps, a plain decimal for numbers, the string itself for
    /// text, and `None` for NULL. A computed float NaN renders as `NaN`.
    pub fn to_text(&self) -> Option<String> {
        self.to_text_with_precision(6)
    }

    /// Same as [`Self::to_text`], but renders timestamps with `digits`
    /// fractional digits (6 = PostgreSQL default, 9 = lossless tick data).
    pub fn to_text_with_precision(&self, digits: usize) -> Option<String> {
        match self {
            Value::Null => None,
            Value::Bool(b) => Some(if *b { "t".to_string() } else { "f".to_string() }),
            Value::Long(v) => Some(v.to_string()),
            Value::Float(v) => Some(format_float(*v)),
            Value::Text(s) => Some(s.clone()),
            Value::Timestamp(ns) => Some(format_timestamp_ns_precision(*ns, digits)),
            Value::TimestampTz(ns) => Some(format_timestamptz_ns_precision(
                *ns,
                crate::sql::tz::current_zone(),
                digits,
            )),
            Value::Time(ns) => Some(format_time_ns_precision(*ns, digits)),
            Value::Interval(iv) => Some(crate::sql::tz::format_interval_pg(*iv)),
            Value::Date(ns) => Some(format_date_ns(*ns)),
            Value::Numeric(d) => Some(d.to_display_string()),
            Value::Uuid(u) => {
                if u.is_null() {
                    None
                } else {
                    Some(u.to_string())
                }
            }
        }
    }
}

/// Format an `f64` the Postgres way (Rust's `Display` already matches for
/// ordinary values, e.g. `10.0` prints as `10`; infinities use PG spelling).
pub(crate) fn format_float(v: f64) -> String {
    let mut out = String::with_capacity(24);
    let _ = write_float(v, &mut out);
    out
}

/// Same bytes as [`format_float`], written straight into any `fmt::Write`.
/// The columnar COPY encoder uses this to format into a shared byte buffer
/// instead of allocating a `String` per float cell.
///
/// PostgreSQL's `float8out` picks scientific notation when the decimal
/// exponent is < -4 or >= 15 (`DBL_DIG`), using the shortest round-trip
/// digits and an `e±XX` exponent with at least two digits (verified on
/// the PG 18.7 oracle: `1e14` -> `100000000000000`, `1e15` -> `1e+15`,
/// `1e-5` -> `1e-05`, `5e-324` -> `5e-324`).
pub(crate) fn write_float<W: std::fmt::Write + ?Sized>(v: f64, w: &mut W) -> std::fmt::Result {
    if v.is_infinite() {
        if v > 0.0 {
            w.write_str("Infinity")
        } else {
            w.write_str("-Infinity")
        }
    } else if v.is_nan() {
        w.write_str("NaN")
    } else if v == 0.0 {
        // PostgreSQL renders negative zero as `-0`
        // (`'-0'::float8::text` -> '-0', verified on the PG 18.7 oracle).
        w.write_str(if v.is_sign_negative() { "-0" } else { "0" })
    } else {
        write_shortest_decimal(w, &format!("{v:e}"), 15)
    }
}

/// Render Rust's shortest scientific form (`[-]d[.ddd]e<exp>`) the way
/// PostgreSQL does: fixed notation unless `exp < -4 || exp >= sci_limit`,
/// scientific exponents signed with at least two digits.
fn write_shortest_decimal<W: std::fmt::Write + ?Sized>(
    w: &mut W,
    sci: &str,
    sci_limit: i32,
) -> std::fmt::Result {
    let (mantissa, exp_str) = sci.split_once('e').expect("LowerExp form");
    let exp: i32 = exp_str.parse().expect("LowerExp exponent");
    let (neg, mantissa) = match mantissa.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, mantissa),
    };
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    if neg {
        w.write_str("-")?;
    }
    if exp < -4 || exp >= sci_limit {
        w.write_str(&digits[..1])?;
        if digits.len() > 1 {
            w.write_str(".")?;
            w.write_str(&digits[1..])?;
        }
        let sign = if exp < 0 { "-" } else { "+" };
        let magnitude = exp.unsigned_abs();
        if magnitude < 10 {
            write!(w, "e{sign}0{magnitude}")
        } else {
            write!(w, "e{sign}{magnitude}")
        }
    } else if exp >= 0 {
        let int_len = (exp as usize) + 1;
        if digits.len() <= int_len {
            w.write_str(&digits)?;
            for _ in digits.len()..int_len {
                w.write_str("0")?;
            }
        } else {
            w.write_str(&digits[..int_len])?;
            w.write_str(".")?;
            w.write_str(&digits[int_len..])?;
        }
        Ok(())
    } else {
        w.write_str("0.")?;
        for _ in 0..(-exp - 1) {
            w.write_str("0")?;
        }
        w.write_str(&digits)
    }
}

/// Format an `f32` the Postgres `real` way: the shortest decimal that
/// round-trips to the same `f32` (Rust's `Display` for `f32` already
/// produces the shortest round-trip form, e.g. `0.1` for the `f32`
/// nearest 0.1 — widening to `f64` first would print
/// `0.10000000149011612` instead).
pub(crate) fn format_real(v: f32) -> String {
    let mut out = String::with_capacity(16);
    let _ = write_real(v, &mut out);
    out
}

/// Same bytes as [`format_real`], written straight into any `fmt::Write`
/// (the columnar COPY encoder's shared byte buffer).
///
/// PostgreSQL's `float4out` uses the `f32` shortest digits with the
/// `FLT_DIG` (6) scientific threshold: `999999` -> `999999`,
/// `1000000` -> `1e+06` (oracle-verified).
pub(crate) fn write_real<W: std::fmt::Write + ?Sized>(v: f32, w: &mut W) -> std::fmt::Result {
    if v.is_infinite() {
        if v > 0.0 {
            w.write_str("Infinity")
        } else {
            w.write_str("-Infinity")
        }
    } else if v.is_nan() {
        w.write_str("NaN")
    } else if v == 0.0 {
        w.write_str(if v.is_sign_negative() { "-0" } else { "0" })
    } else {
        write_shortest_decimal(w, &format!("{v:e}"), 6)
    }
}
