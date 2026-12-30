//! Additional scalar functions (maths, strings, time) kept in their own
//! module so the shared `expr.rs` / `plan.rs` dispatchers only need small
//! match arms.  Every function here is strict (NULL in => NULL out) except
//! `iif`, which follows CASE semantics.
//!
//! PostgreSQL names and result values are followed where PostgreSQL has
//! the function; where only kdb+ has it (`xbar`, `bar`, `signum`) the kdb+
//! meaning is exposed under a SQL-style name.  Unsupported format codes
//! and interval units are refused with a clear error instead of being
//! rendered silently wrong.

use std::cell::{Cell, RefCell};

use crate::decimal::Decimal;
use crate::error::{Error, Result};

use super::catalog::SymSnapshot;
use super::expr::{scalar_text_cow, scalar_to_timestamp, ScalarRef};
use super::value::{civil_from_days, days_from_civil, start_of_day_ns, SqlType, Value};

const NS_PER_SECOND: i64 = 1_000_000_000;
const NS_PER_DAY: i64 = 86_400 * NS_PER_SECOND;
/// Upper bound on generated regexp text. The engine's query memory limit
/// is enforced on result sets; keep a single scalar well below it so a
/// pathological replacement pattern cannot blow the budget on its own.
const REGEX_OUTPUT_LIMIT: usize = 64 * 1024;

thread_local! {
    /// Non-cryptographic PRNG for `random()` (PG's `random()` is not
    /// cryptographic either).  Seeded from the monotonic clock once per
    /// thread; a zero state is replaced with a fixed non-zero value.
    static RANDOM_STATE: Cell<u64> = Cell::new(seed_random());
    /// One-entry `BucketSpec` cache (#283): the interval text of the
    /// last successfully parsed bucket call on this thread, with its
    /// compact flag. Keyed by *content*, so a hit is correct for any
    /// call site, dictionary or query; a miss costs one parse and
    /// replaces the entry. Errors are never cached.
    static BUCKET_SPEC_CACHE: RefCell<Option<(String, bool, BucketSpec)>> =
        const { RefCell::new(None) };
}

fn seed_random() -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0x9e37_79b9_7f4a_7c15);
    let ptr = &RANDOM_STATE as *const _ as usize as u64;
    let seed = now ^ ptr.rotate_left(17) ^ std::process::id() as u64;
    if seed == 0 {
        0x9e37_79b9_7f4a_7c15
    } else {
        seed
    }
}

/// xorshift64*: returns a float in `[0, 1)`.
fn next_random() -> f64 {
    RANDOM_STATE.with(|cell| {
        let mut x = cell.get();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        cell.set(x);
        (x.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 11) as f64 / (1u64 << 53) as f64
    })
}

fn float_value(f: f64) -> Value {
    // Computed results carry genuine NaN (PostgreSQL semantics); only
    // storage slices use NaN as their NULL sentinel.
    Value::Float(f)
}

fn kind(s: ScalarRef<'_>) -> &'static str {
    match s {
        ScalarRef::Null => "null",
        ScalarRef::Bool(_) => "boolean",
        ScalarRef::Long(_) => "long",
        ScalarRef::Float(_) => "double",
        ScalarRef::Timestamp(_) => "timestamp",
        ScalarRef::Symbol(_) => "symbol",
        ScalarRef::Text(_) => "text",
        ScalarRef::Numeric8(..) | ScalarRef::Numeric16(..) | ScalarRef::Decimal(_) => "numeric",
        ScalarRef::Uuid(_) => "uuid",
        ScalarRef::Interval(_) => "interval",
    }
}

fn arg<'a>(args: &'a [ScalarRef<'a>], i: usize) -> ScalarRef<'a> {
    args.get(i).copied().unwrap_or(ScalarRef::Null)
}

fn num(s: ScalarRef<'_>) -> Result<f64> {
    match s {
        ScalarRef::Long(v) => Ok(v as f64),
        ScalarRef::Float(f) => Ok(f),
        ScalarRef::Numeric8(c, scale) => Ok(Decimal::from_coeff8(c, scale).to_f64()),
        ScalarRef::Numeric16(c, scale) => Ok(Decimal::from_coeff16(c, scale).to_f64()),
        ScalarRef::Decimal(d) => Ok(d.to_f64()),
        other => Err(Error::TypeError(format!(
            "expected a numeric argument, got {}",
            kind(other)
        ))),
    }
}

fn decimal_arg(s: ScalarRef<'_>) -> Result<Decimal> {
    match s {
        ScalarRef::Long(v) => Ok(Decimal::from_i64(v)),
        ScalarRef::Float(f) => Ok(Decimal::from_f64(f)),
        ScalarRef::Numeric8(c, scale) => Ok(Decimal::from_coeff8(c, scale)),
        ScalarRef::Numeric16(c, scale) => Ok(Decimal::from_coeff16(c, scale)),
        ScalarRef::Decimal(d) => Ok(d.clone()),
        other => Err(Error::TypeError(format!(
            "expected a numeric argument, got {}",
            kind(other)
        ))),
    }
}

fn int_arg(s: ScalarRef<'_>, what: &str) -> Result<i64> {
    match s {
        ScalarRef::Long(v) => Ok(v),
        ScalarRef::Float(f) if f.is_finite() && f.fract() == 0.0 => Ok(f as i64),
        other => Err(Error::TypeError(format!(
            "{what} must be an integer, got {}",
            kind(other)
        ))),
    }
}

fn text_arg<'a>(s: ScalarRef<'a>, dict: &'a SymSnapshot) -> Result<String> {
    scalar_text_cow(s, dict)
        .map(|c| c.into_owned())
        .ok_or_else(|| Error::TypeError(format!("expected a text argument, got {}", kind(s))))
}

fn ts_arg(s: ScalarRef<'_>) -> Result<i64> {
    scalar_to_timestamp(s)?.ok_or_else(|| Error::TypeError("expected a timestamp argument".into()))
}

/// Number of whole 10^n seconds in an interval unit. Case-insensitive
/// and allocation-free (#283): callers pass the raw unit text.
fn interval_unit_ns(unit: &str) -> Option<i128> {
    const SECOND: i128 = NS_PER_SECOND as i128;
    let u = unit.trim_end_matches(['s', 'S']);
    if u.eq_ignore_ascii_case("nanosecond") {
        Some(1)
    } else if u.eq_ignore_ascii_case("microsecond") {
        Some(1_000)
    } else if u.eq_ignore_ascii_case("millisecond") {
        Some(1_000_000)
    } else if u.eq_ignore_ascii_case("second") {
        Some(SECOND)
    } else if u.eq_ignore_ascii_case("minute") {
        Some(60 * SECOND)
    } else if u.eq_ignore_ascii_case("hour") {
        Some(3_600 * SECOND)
    } else if u.eq_ignore_ascii_case("day") {
        Some(86_400 * SECOND)
    } else if u.eq_ignore_ascii_case("week") {
        Some(7 * 86_400 * SECOND)
    } else {
        None
    }
}

/// Session-zone day/week bucket for timestamptz inputs:
/// `date_trunc` boundaries in the session zone. Retained for the
/// day-stride timestamptz shapes (`'1 day'`, and a 7-day stride
/// spelled with days, which keeps its existing session-zone week
/// truncation); week-spelled intervals are handled before this by
/// [`bucket_value`] via the shared ISO-week helper.
fn bucket_day_week(ns: i64, stride: i128, is_tstz: bool) -> Option<i64> {
    if !is_tstz {
        return None;
    }
    let unit = if stride == NS_PER_DAY as i128 {
        "day"
    } else if stride == 7 * NS_PER_DAY as i128 {
        "week"
    } else {
        return None;
    };
    crate::sql::tz::date_trunc_in_zone(unit, ns, &crate::sql::tz::current_zone()).ok()
}

/// Whole-week count when interval text denotes weeks (`'1w'`, `'2w'`,
/// bare `'w'`, `'1 week'`, `'2 weeks'`), else `None`. Week-spelled
/// intervals are calendar weeks (ISO Monday grid, the
/// `SAMPLE BY 1w`/`2w` semantics); day-spelled intervals of the same
/// nanosecond width (`'7d'`, `'7 days'`) are fixed epoch-stride
/// durations. The reference dialect draws exactly this distinction
/// in `timestamp_floor` (probed 2026-12-22: `'1w'` -> Monday,
/// `'7d'` -> epoch Thursday), and `SAMPLE BY` does too, so the
/// bucket functions key on the spelling, not just the stride.
/// Fractional week counts (`'1.5 weeks'`) have no Monday grid and
/// fall back to the fixed stride.
fn bucket_week_weeks(raw: &str) -> Option<i128> {
    // Allocation-free and case-insensitive (#283): this runs only
    // when the stride is a whole number of weeks (see `BucketSpec`),
    // and must not lowercase-allocate even then.
    let t = raw.trim();
    if t.eq_ignore_ascii_case("w") {
        return Some(1);
    }
    if let Some(split) = t.find(|c: char| !c.is_ascii_digit()) {
        let (digits, unit) = t.split_at(split);
        if !digits.is_empty() && unit.eq_ignore_ascii_case("w") {
            return digits.parse::<i128>().ok().filter(|&w| w >= 1);
        }
    }
    let mut parts = t.split_whitespace();
    let count_text = parts.next()?;
    let unit = parts.next()?;
    if parts.next().is_some()
        || !(unit.eq_ignore_ascii_case("week") || unit.eq_ignore_ascii_case("weeks"))
    {
        return None;
    }
    let count: f64 = count_text.parse().ok()?;
    if count >= 1.0 && count.fract() == 0.0 && count <= i64::MAX as f64 {
        Some(count as i128)
    } else {
        None
    }
}

/// Floor `ts_ns` to a bucket of width `stride` for `xbar` /
/// `time_bucket` / `timestamp_floor`, applying the week rule: a
/// week-spelled interval floors to the shared ISO-Monday week grid
/// (in the session zone for `timestamptz` inputs, plain wall clock
/// otherwise); other intervals keep the existing behaviour
/// (session-zone day/week truncation for timestamptz, epoch stride
/// otherwise).
fn bucket_value(name: &str, spec: BucketSpec, ts_ns: i64, is_tstz: bool) -> Result<Value> {
    let BucketSpec { stride, week_weeks } = spec;
    let week_ns = 7 * NS_PER_DAY as i128;
    if let Some(weeks) = week_weeks.filter(|&w| w >= 1 && stride == w * week_ns) {
        let b = if is_tstz {
            crate::sql::tz::week_bucket_in_zone(weeks, ts_ns, &crate::sql::tz::current_zone())?
        } else {
            let v = crate::sql::value::iso_week_bucket_start_i128(i128::from(ts_ns), weeks);
            return checked_timestamp(v, name);
        };
        return checked_timestamp(i128::from(b), name);
    }
    if let Some(b) = bucket_day_week(ts_ns, stride, is_tstz) {
        return checked_timestamp(i128::from(b), name);
    }
    let ts = i128::from(ts_ns);
    checked_timestamp(ts.div_euclid(stride) * stride, name)
}

/// Parse a compact interval spelling (`'1h'`, `'30m'`, `'500ms'`) for
/// the bucket functions, whose reference-dialect idiom is the compact form.
/// Calendar units (`M` month, `y` year) have no fixed width and are
/// refused, never guessed. Returns None when the text is not compact.
fn parse_compact_interval(raw: &str) -> Option<i128> {
    let t = raw.trim();
    // Bare `'w'` is a one-week interval in the reference dialect
    // (probed: `timestamp_floor('w', ts)` -> Monday bucket).
    if t == "w" {
        return Some(7 * 86_400 * NS_PER_SECOND as i128);
    }
    let split = t.find(|c: char| !c.is_ascii_digit())?;
    let (digits, unit) = t.split_at(split);
    if digits.is_empty() || unit.is_empty() || unit.eq_ignore_ascii_case("m") && unit == "M" {
        return None;
    }
    let count: i128 = digits.parse().ok()?;
    let mult: i128 = match unit {
        "ns" | "n" => 1,
        "us" | "U" => 1_000,
        "ms" | "T" => 1_000_000,
        "s" => NS_PER_SECOND as i128,
        "m" => 60 * NS_PER_SECOND as i128,
        "h" => 3_600 * NS_PER_SECOND as i128,
        "d" => 86_400 * NS_PER_SECOND as i128,
        "w" => 7 * 86_400 * NS_PER_SECOND as i128,
        _ => return None,
    };
    let ns = count.checked_mul(mult)?;
    (ns >= 1).then_some(ns)
}

/// A parsed bucket interval for `timestamp_floor` / `xbar` / `bar` /
/// `time_bucket` (#283): the fixed stride plus, for week-spelled
/// intervals, the whole-week count of the ISO-Monday grid. Built
/// once per constant argument (vector path) or cached by content
/// (scalar path), so the per-row path is pure integer arithmetic
/// with no string work. `week_weeks` is only computed when the
/// stride is a whole number of weeks — the only case the week rule
/// can apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BucketSpec {
    pub(crate) stride: i128,
    pub(crate) week_weeks: Option<i128>,
}

impl BucketSpec {
    /// Parse interval text into a spec. `compact` additionally
    /// accepts the compact spellings (`'1h'`, `'7d'`, bare `'w'`)
    /// that `timestamp_floor` accepts (and, since #261, so do
    /// `xbar`/`bar`/`time_bucket`).
    pub(crate) fn from_text(raw: &str, compact: bool) -> Result<Self> {
        let stride = match parse_interval_str(raw) {
            Ok(ns) => ns,
            Err(e) => {
                if !compact {
                    return Err(e);
                }
                parse_compact_interval(raw).ok_or(e)?
            }
        };
        let week_ns = 7 * NS_PER_DAY as i128;
        let week_weeks = if stride % week_ns == 0 {
            bucket_week_weeks(raw)
        } else {
            None
        };
        Ok(Self { stride, week_weeks })
    }

    /// Spec for one scalar interval argument: one borrowed text view
    /// (no owned materialisation for text/symbol scalars), served
    /// from the one-entry content cache when the same text was the
    /// last one parsed on this thread.
    pub(crate) fn from_scalar(s: ScalarRef<'_>, dict: &SymSnapshot, compact: bool) -> Result<Self> {
        let raw = scalar_text_cow(s, dict).ok_or_else(|| {
            Error::TypeError(format!("expected a text argument, got {}", kind(s)))
        })?;
        if let Some(spec) = BUCKET_SPEC_CACHE.with(|cache| {
            let cache = cache.borrow();
            match cache.as_ref() {
                Some((text, c, spec)) if *c == compact && text.as_str() == raw.as_ref() => {
                    Some(*spec)
                }
                _ => None,
            }
        }) {
            return Ok(spec);
        }
        let spec = Self::from_text(&raw, compact)?;
        BUCKET_SPEC_CACHE.with(|cache| {
            *cache.borrow_mut() = Some((raw.into_owned(), compact, spec));
        });
        Ok(spec)
    }
}

/// The bucket functions and whether their interval may use compact
/// spellings: all of them accept `'1h'`/`'7d'`/`'w'` exactly as
/// `timestamp_floor` does (issue #261).
/// `xbar`/`bar` return a timestamp only for the timestamp overload.
pub(crate) fn bucket_compact(name: &str, ty: SqlType) -> Option<bool> {
    match name {
        "timestamp_floor" | "time_bucket" => Some(true),
        "xbar" | "bar" if ty == SqlType::Timestamp => Some(true),
        _ => None,
    }
}

/// Spec parsed from a *constant* interval scalar (the vector path's
/// broadcast argument), or `None` when `name` is not a bucket
/// function for this result type. The caller keeps the `Err` until
/// a row actually needs it, preserving NULL short-circuiting.
pub(crate) fn const_bucket_spec(
    name: &str,
    ty: SqlType,
    arg0: ScalarRef<'_>,
    dict: &SymSnapshot,
) -> Option<Result<BucketSpec>> {
    let compact = bucket_compact(name, ty)?;
    Some(BucketSpec::from_scalar(arg0, dict, compact))
}

/// Bucket one timestamp scalar with a pre-parsed spec: pure integer
/// arithmetic apart from `ts_arg` on text timestamps.
pub(crate) fn bucket_from_scalar(
    name: &str,
    spec: BucketSpec,
    ts: ScalarRef<'_>,
    is_tstz: bool,
) -> Result<Value> {
    bucket_value(name, spec, ts_arg(ts)?, is_tstz)
}

/// Parse a text interval such as `'5 minutes'` or `'1 day'`.
/// `'250ms'` is *not* accepted (no silent guesses). Unknown units
/// are refused. Allocation-free (#283): operates on the borrowed
/// text, case-insensitively.
fn parse_interval_str(raw: &str) -> Result<i128> {
    let mut parts = raw.split_whitespace();
    let count_text = parts.next().ok_or_else(|| {
        Error::Unsupported("interval must look like '5 minutes' (got an empty string)".into())
    })?;
    let unit = parts.next().ok_or_else(|| {
        Error::Unsupported(format!("interval {raw:?} needs a unit (e.g. '5 minutes')"))
    })?;
    if parts.next().is_some() {
        return Err(Error::Unsupported(format!(
            "interval {raw:?} must be a single count + unit"
        )));
    }
    let count: f64 = count_text.parse().map_err(|_| {
        Error::Unsupported(format!("interval count {count_text:?} is not a number"))
    })?;
    let mult = interval_unit_ns(unit).ok_or_else(|| {
        Error::Unsupported(format!(
            "interval unit {unit:?} (supported: nanosecond, microsecond, millisecond, \
             second, minute, hour, day, week)"
        ))
    })?;
    let ns = count * mult as f64;
    if !ns.is_finite() || ns.fract() != 0.0 || ns < 1.0 || ns > i64::MAX as f64 {
        return Err(Error::Unsupported(format!(
            "interval {raw:?} is out of range or not a whole number of nanoseconds"
        )));
    }
    Ok(ns as i128)
}

/// Borrowed-text `parse_interval` for scalar arguments (one text
/// view per call, no owned materialisation for text/symbol scalars).
fn parse_interval(s: ScalarRef<'_>, dict: &SymSnapshot) -> Result<i128> {
    let raw = scalar_text_cow(s, dict)
        .ok_or_else(|| Error::TypeError(format!("expected a text argument, got {}", kind(s))))?;
    parse_interval_str(&raw)
}

fn checked_timestamp(ns: i128, context: &str) -> Result<Value> {
    if ns <= i64::MIN as i128 || ns >= i64::MAX as i128 {
        return Err(Error::Overflow(format!(
            "{context} is out of timestamp range"
        )));
    }
    Ok(Value::Timestamp(ns as i64))
}

/// The integer-valued calendar/time fields shared by `extract`,
/// `date_part` and the short `year(...)`-style functions.  The field
/// table itself lives in `value.rs` so the vectorised `EXTRACT` path and
/// the scalar function path cannot disagree.
pub(crate) fn extract_int_field(field: &str, ns: i64) -> Result<i64> {
    super::value::extract_part_ns(field, ns)
}

/// Fractional fields return a `float8`, matching PostgreSQL, rather than
/// silently truncating the sub-second part.
pub(crate) fn extract_float_field(field: &str, ns: i64) -> Option<f64> {
    // No lowercased allocation: this runs per row on the scalar function
    // path and once per column on the vector path.
    let f = field.trim();
    if f.eq_ignore_ascii_case("epoch") {
        // Decompose into whole seconds + sub-second remainder like
        // PostgreSQL: `ns as f64 / 1e9` loses the last microsecond
        // for large |ns| (e.g. 1965-01-02 03:04:05.999999 gave
        // -157668954.00000098 instead of -157668954.000001).
        Some(
            ns.div_euclid(NS_PER_SECOND) as f64
                + ns.rem_euclid(NS_PER_SECOND) as f64 / NS_PER_SECOND as f64,
        )
    } else if f.eq_ignore_ascii_case("julian") {
        // PostgreSQL julian: midnight-based day count (1970-01-01
        // 00:00 is JD 2440588;).
        Some(super::value::pg_julian(ns))
    } else if f.eq_ignore_ascii_case("second") || f.eq_ignore_ascii_case("seconds") {
        // PostgreSQL keeps the fractional part for SECOND too; the
        // milliseconds/microseconds fields below already do this.
        Some(ns.rem_euclid(60 * NS_PER_SECOND) as f64 / NS_PER_SECOND as f64)
    } else if f.eq_ignore_ascii_case("millisecond") || f.eq_ignore_ascii_case("milliseconds") {
        Some(ns.rem_euclid(60 * NS_PER_SECOND) as f64 / 1_000_000.0)
    } else if f.eq_ignore_ascii_case("microsecond") || f.eq_ignore_ascii_case("microseconds") {
        Some(ns.rem_euclid(60 * NS_PER_SECOND) as f64 / 1_000.0)
    } else {
        None
    }
}

/// Date-returning helpers build a midnight timestamp first; re-tag it as
/// the engine's DATE value (the bytes are the same UTC-midnight ns).
fn as_date_value(v: Value) -> Value {
    match v {
        Value::Timestamp(ns) => Value::Date(super::value::start_of_day_ns(ns)),
        other => other,
    }
}

fn days_in_month(year: i64, month: i64) -> i64 {
    days_from_civil(year + (month == 12) as i64, (month % 12) + 1, 1)
        - days_from_civil(year, month, 1)
}

fn pg_error_secs(second: f64) -> String {
    let s = format!("{second}");
    if s.len() == 1 && s.as_bytes()[0].is_ascii_digit() {
        format!("0{s}")
    } else {
        s
    }
}

fn make_timestamp_wall_ns(
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    minute: i64,
    second: f64,
) -> Result<i64> {
    // PG make_timestamp_internal validation: year 0 / bad month/day is
    // a date field error (22008); hour 24 and second 60 are accepted
    // only in their normalizing forms; out-of-range engine timestamps
    // report PostgreSQL's "timestamp out of range" (22008).
    if year == 0 || !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return Err(Error::TypeError(format!(
            "date field value out of range: {year}-{month:02}-{day:02}"
        )));
    }
    // PostgreSQL validates the second field after rounding it to
    // microseconds (rint): 60.0000001 is accepted (rounds to exactly
    // 60s and carries), 60.000001 is not; hour 24 requires minute 0
    // and a second field that rounds to zero.
    let sec_us = (second * 1_000_000.0).round_ties_even();
    if !second.is_finite()
        || !(0..=24).contains(&hour)
        || !(0..=59).contains(&minute)
        || !(0.0..=60_000_000.0).contains(&sec_us)
        || (hour == 24 && (minute != 0 || sec_us != 0.0))
    {
        return Err(Error::TypeError(format!(
            "time field value out of range: {hour}:{minute:02}:{}",
            pg_error_secs(second)
        )));
    }
    let days = days_from_civil(year, month, day);
    // Combine the whole time-of-day and the fractional second before
    // rounding so 59.9999999996 carries into the next day instead of
    // leaving the timestamp and its extracted fields inconsistent.
    let secs_of_day = (hour * 3600 + minute * 60) as f64 + second;
    let ns_of_day = (secs_of_day * NS_PER_SECOND as f64).round() as i128;
    let ns = days as i128 * NS_PER_DAY as i128 + ns_of_day;
    if ns <= i64::MIN as i128 || ns >= i64::MAX as i128 {
        return Err(Error::TypeError(format!(
            "timestamp out of range: {year}-{month:02}-{day:02} {hour}:{minute:02}:{}",
            pg_error_secs(second)
        )));
    }
    Ok(ns as i64)
}

fn make_timestamp_value(
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    minute: i64,
    second: f64,
) -> Result<Value> {
    Ok(Value::Timestamp(make_timestamp_wall_ns(
        year, month, day, hour, minute, second,
    )?))
}

/// A tiny `to_char` / `to_date` / `to_timestamp` format interpreter.
/// Pattern matching is case-insensitive; the output
/// case of textual patterns follows the pattern's case. Only
/// documented tokens are accepted; anything else uppercase is refused.
fn format_token_at(bytes: &[u8], i: usize) -> Option<(&'static str, usize)> {
    const TOKENS: &[&str] = &[
        "MONTH", "HH24", "HH12", "YYYY", "IYYY", "SSSS", "DAY", "MON", "TZH", "TZM", "YY", "MM",
        "DDD", "DD", "HH", "MI", "SS", "MS", "US", "AM", "PM", "TZ", "OF", "DY", "RM", "IW", "WW",
        "D", "Q", "W",
    ];
    for tok in TOKENS {
        let t = tok.as_bytes();
        if bytes.len() >= i + t.len() && bytes[i..i + t.len()].eq_ignore_ascii_case(t) {
            return Some((tok, t.len()));
        }
    }
    None
}

// Temporal `to_char` formatting lives in
// `to_char_temporal`; the dispatch arm below
// delegates timestamp/date/time/timestamptz/interval inputs
// there. `format_token_at` above is retained for the
// `to_date`/`to_timestamp` parsers.

/// PostgreSQL `to_char` for NaN/±Infinity (formatting.c special-value
/// handling, oracle-verified; M8): infinities that do not fit the
/// integer digit slots overflow to `#` across the digit positions
/// (keeping `.`/groups), a wide-enough pattern prints the word
/// `Infinity` right-aligned; `NaN` prints right-aligned in the
/// integer field (fraction dropped), or hashes when the pattern
/// starts with a mandatory `0` digit. `FM` suppresses sign/blank
/// padding.
fn to_char_special(value: &Decimal, fmt: &str) -> Result<Value> {
    #[derive(Clone, PartialEq)]
    enum ST {
        Lit(String),
        Fm,
        Digit(char),
        Dot,
        Comma,
        Sign,
    }
    let chars: Vec<char> = fmt.chars().collect();
    let mut toks: Vec<ST> = Vec::new();
    let mut i = 0usize;
    while i < chars.len() {
        let c = chars[i];
        let up = c.to_ascii_uppercase();
        let peek2 = if i + 1 < chars.len() {
            chars[i + 1].to_ascii_uppercase()
        } else {
            '\0'
        };
        match c {
            '"' => {
                i += 1;
                let mut lit = String::new();
                while i < chars.len() && chars[i] != '"' {
                    lit.push(chars[i]);
                    i += 1;
                }
                if i >= chars.len() {
                    return Err(Error::Unsupported(
                        "to_char: unterminated quoted literal".into(),
                    ));
                }
                i += 1;
                toks.push(ST::Lit(lit));
            }
            'F' | 'f' if peek2 == 'M' => {
                toks.push(ST::Fm);
                i += 2;
            }
            'M' | 'm' if peek2 == 'I' => {
                toks.push(ST::Sign);
                i += 2;
            }
            'S' | 's' if peek2 == 'G' => {
                toks.push(ST::Sign);
                i += 2;
            }
            '9' | '0' => {
                toks.push(ST::Digit(c));
                i += 1;
            }
            '.' | 'D' | 'd' => {
                toks.push(ST::Dot);
                i += 1;
            }
            ',' | 'G' | 'g' => {
                toks.push(ST::Comma);
                i += 1;
            }
            _ => {
                let _ = up;
                toks.push(ST::Lit(c.to_string()));
                i += 1;
            }
        }
    }
    let fm = toks.contains(&ST::Fm);
    let is_nan = value.is_nan();
    let neg_inf = !is_nan && value.is_negative();
    let has_sign_tok = toks.contains(&ST::Sign);
    let dot_pos = toks
        .iter()
        .position(|t| *t == ST::Dot)
        .unwrap_or(usize::MAX);
    let int_field_len = toks[..dot_pos.min(toks.len())]
        .iter()
        .filter(|t| matches!(t, ST::Digit(_) | ST::Comma))
        .count();
    let int_digit_slots = toks[..dot_pos.min(toks.len())]
        .iter()
        .filter(|t| matches!(t, ST::Digit(_)))
        .count();
    let first_digit = toks.iter().find_map(|t| match t {
        ST::Digit(c) => Some(*c),
        _ => None,
    });
    // Mode: word ("NaN"/"Infinity" right-aligned in the integer
    // field), or hashes across every digit slot.
    #[derive(PartialEq)]
    enum Mode {
        Word(&'static str),
        Hash,
    }
    let mode = if is_nan {
        if first_digit == Some('0') || int_digit_slots < 3 {
            Mode::Hash
        } else {
            Mode::Word("NaN")
        }
    } else if int_field_len >= 8 {
        Mode::Word("Infinity")
    } else {
        Mode::Hash
    };
    let sign_char: Option<&str> = if neg_inf {
        Some("-")
    } else if fm {
        None
    } else {
        Some(" ")
    };
    let mut out = String::new();
    let mut laid_word = false;
    let mut implicit_sign_done = has_sign_tok;
    let mut word_pending = matches!(mode, Mode::Word(_));
    for (idx, tok) in toks.iter().enumerate() {
        match tok {
            ST::Fm => {}
            ST::Lit(s) => out.push_str(s),
            ST::Sign => {
                if let Some(sc) = sign_char {
                    out.push_str(sc);
                }
            }
            ST::Digit(_) | ST::Comma | ST::Dot => {
                if !implicit_sign_done {
                    if let Some(sc) = sign_char {
                        out.push_str(sc);
                    }
                    implicit_sign_done = true;
                }
                if word_pending {
                    // Word is laid at the first digit/comma slot;
                    // dot and beyond are dropped for specials.
                    if matches!(tok, ST::Digit(_) | ST::Comma) {
                        if let Mode::Word(w) = mode {
                            if !fm {
                                let pad = int_field_len.saturating_sub(w.len());
                                out.extend(std::iter::repeat_n(' ', pad));
                            }
                            out.push_str(w);
                        }
                        laid_word = true;
                        word_pending = false;
                    }
                    continue;
                }
                if laid_word {
                    continue;
                }
                match tok {
                    ST::Digit(_) => out.push('#'),
                    ST::Comma => out.push(','),
                    ST::Dot => out.push('.'),
                    _ => unreachable!(),
                }
                let _ = idx;
            }
        }
    }
    Ok(Value::Text(out))
}

/// PostgreSQL numeric `to_char` (formatting.c): digit patterns
/// `9`/`0`, `.`, `,`, `V`, `S`, `MI`, `PR`, `L`, `$`, `TH`, `RN`,
/// `Eeee` and the `FM` blank-suppression modifier, verified against
/// a PostgreSQL 18 oracle (C locale: `L` renders as a blank).
/// Overflow renders `#` across the whole pattern width.
fn to_char_num(value: &Decimal, fmt: &str) -> Result<Value> {
    if value.is_special() {
        return to_char_special(value, fmt);
    }
    type NT = TcTok;
    // Tokenise the format (patterns are case-insensitive in PG).
    let chars: Vec<char> = fmt.chars().collect();
    let mut toks: Vec<NT> = Vec::new();
    let mut i = 0usize;
    while i < chars.len() {
        let c = chars[i];
        let up = c.to_ascii_uppercase();
        let peek =
            |j: usize| -> char { chars.get(j).copied().unwrap_or('\0').to_ascii_uppercase() };
        match c {
            '"' => {
                i += 1;
                let mut lit = String::new();
                while i < chars.len() && chars[i] != '"' {
                    lit.push(chars[i]);
                    i += 1;
                }
                if i >= chars.len() {
                    return Err(Error::Unsupported(
                        "to_char: unterminated quoted literal".into(),
                    ));
                }
                i += 1;
                toks.push(NT::Lit(lit));
            }
            'F' | 'f' if peek(i + 1) == 'M' => {
                toks.push(NT::FM);
                i += 2;
            }
            '9' | '0' => {
                toks.push(NT::Digit(c));
                i += 1;
            }
            '.' => {
                toks.push(NT::Dot);
                i += 1;
            }
            ',' | 'G' | 'g' => {
                toks.push(NT::Comma);
                i += 1;
            }
            'V' | 'v' => {
                toks.push(NT::V);
                i += 1;
            }
            'S' | 's' => {
                toks.push(NT::SignS);
                i += 1;
            }
            'M' | 'm' if peek(i + 1) == 'I' => {
                toks.push(NT::MI);
                i += 2;
            }
            'P' | 'p' if peek(i + 1) == 'R' => {
                toks.push(NT::PR);
                i += 2;
            }
            'L' | 'l' => {
                toks.push(NT::Cur(' '));
                i += 1;
            }
            '$' => {
                toks.push(NT::Cur('$'));
                i += 1;
            }
            'T' | 't' if peek(i + 1) == 'H' => {
                toks.push(NT::TH(c.is_ascii_uppercase()));
                i += 2;
            }
            'R' | 'r' if peek(i + 1) == 'N' => {
                toks.push(NT::RN(c.is_ascii_uppercase()));
                i += 2;
            }
            'E' | 'e' if peek(i + 1) == 'E' && peek(i + 2) == 'E' && peek(i + 3) == 'E' => {
                toks.push(NT::Eeee);
                i += 4;
            }
            'B' | 'b' => {
                return Err(Error::Unsupported(
                    "to_char format code 'B' is not supported".into(),
                ));
            }
            _ => {
                let _ = up;
                toks.push(NT::Lit(c.to_string()));
                i += 1;
            }
        }
    }

    let neg = !value.is_zero() && value.to_display_string().starts_with('-');
    let abs = value.abs();
    let mut fm = false;
    let mut out = String::new();
    let mut pre_sign: Option<TcSign> = None;
    let mut post_sign: Option<TcSign> = None;
    let mut pre_cur = String::new();
    let mut pr = false;
    let mut ti = 0usize;
    // Helper closures cannot borrow `out`; rendering is inline below.
    while ti < toks.len() {
        match &toks[ti] {
            NT::Lit(s) => {
                out.push_str(s);
                ti += 1;
            }
            NT::FM => {
                fm = !fm;
                ti += 1;
            }
            NT::RN(upper) => {
                let n = abs.round(0).to_display_string();
                let v: i64 = n.parse().unwrap_or(0);
                let roman = if (1..=3999).contains(&v) {
                    roman_numeral(v)
                } else {
                    String::new()
                };
                let roman = if *upper {
                    roman
                } else {
                    roman.to_ascii_lowercase()
                };
                if fm {
                    out.push_str(&roman);
                } else {
                    out.push_str(&format!("{roman:>15}"));
                }
                ti += 1;
            }
            NT::SignS => {
                // A sign token before the digit run is a prefix sign
                // (segments are single-run in practice).
                if pre_sign.is_none() && post_sign.is_none() {
                    pre_sign = Some(TcSign::S);
                }
                ti += 1;
            }
            NT::MI => {
                if pre_sign.is_none() && post_sign.is_none() {
                    pre_sign = Some(TcSign::MI);
                }
                ti += 1;
            }
            NT::PR => {
                pr = true;
                ti += 1;
            }
            NT::Cur(c) => {
                pre_cur.push(*c);
                ti += 1;
            }
            NT::Digit(_) | NT::Dot | NT::Comma | NT::V | NT::Eeee => {
                // Collect digit run + trailing modifiers.
                let mut run: Vec<NT> = Vec::new();
                let mut th: Option<bool> = None;
                let mut post_cur = String::new();
                let mut eeee = false;
                while ti < toks.len() {
                    match &toks[ti] {
                        NT::Digit(_) | NT::Dot | NT::Comma | NT::V => {
                            run.push(toks[ti].clone());
                            ti += 1;
                        }
                        NT::TH(u) => {
                            th = Some(*u);
                            ti += 1;
                        }
                        NT::Eeee => {
                            eeee = true;
                            ti += 1;
                        }
                        NT::PR => {
                            pr = true;
                            ti += 1;
                        }
                        NT::SignS => {
                            post_sign = Some(TcSign::S);
                            ti += 1;
                        }
                        NT::MI => {
                            post_sign = Some(TcSign::MI);
                            ti += 1;
                        }
                        NT::Cur(c) => {
                            post_cur.push(*c);
                            ti += 1;
                        }
                        NT::FM => {
                            fm = !fm;
                            ti += 1;
                        }
                        _ => break,
                    }
                }
                if eeee && fm {
                    return Err(Error::TypeError(
                        "\"EEEE\" is incompatible with other formats".into(),
                    ));
                }
                out.push_str(&render_num_pattern(
                    &abs, neg, fm, &run, pre_sign, post_sign, pr, th, eeee, &pre_cur, &post_cur,
                )?);
                pre_sign = None;
                post_sign = None;
                pre_cur = String::new();
                pr = false;
            }
            NT::TH(_) => {
                ti += 1;
            }
        }
    }
    Ok(Value::Text(out))
}

#[derive(Clone, Copy, PartialEq)]
enum TcSign {
    S,
    MI,
}

#[derive(Clone)]
enum TcTok {
    Lit(String),
    FM,
    Digit(char),
    Dot,
    Comma,
    V,
    SignS,
    MI,
    PR,
    Cur(char),
    TH(bool),
    RN(bool),
    Eeee,
}

/// Render one digit run of a numeric `to_char` pattern. `run` contains
/// only Digit/Dot/Comma/V tokens (tokenised by [`to_char_num`]).
fn render_num_pattern(
    abs: &Decimal,
    neg: bool,
    fm: bool,
    run: &[TcTok],
    pre_sign: Option<TcSign>,
    post_sign: Option<TcSign>,
    pr: bool,
    th: Option<bool>,
    eeee: bool,
    pre_cur: &str,
    post_cur: &str,
) -> Result<String> {
    // Split the run into integer slots (digits and commas), fraction
    // digit placeholders, and the decimal point / V marker.
    #[derive(Clone, Copy)]
    enum ISlot {
        D(char),
        Comma,
    }
    let mut int_slots: Vec<ISlot> = Vec::new();
    let mut frac_slots: Vec<char> = Vec::new();
    let mut has_dot = false;
    let mut is_v = false;
    let mut in_frac = false;
    for t in run {
        match t {
            TcTok::Digit(c) => {
                if in_frac {
                    frac_slots.push(*c);
                } else {
                    int_slots.push(ISlot::D(*c));
                }
            }
            TcTok::Comma => {
                if !in_frac {
                    int_slots.push(ISlot::Comma);
                } else {
                    frac_slots.push(',');
                }
            }
            TcTok::Dot => {
                has_dot = true;
                in_frac = true;
            }
            TcTok::V => {
                is_v = true;
                in_frac = true;
            }
            _ => {}
        }
    }
    let int_digit_count = int_slots
        .iter()
        .filter(|s| matches!(s, ISlot::D(_)))
        .count();
    let frac_n = frac_slots.len();

    if eeee {
        return Ok(render_scientific(
            abs, neg, fm, 1, frac_n, pre_sign, pre_cur, post_cur,
        ));
    }

    let rounded = if is_v {
        let scale = Decimal::parse(&format!("1{}", "0".repeat(frac_n)))
            .map_err(|e| Error::TypeError(format!("to_char: {e}")))?;
        abs.mul(&scale)
            .map_err(|e| Error::TypeError(format!("to_char: {e}")))?
            .round(0)
    } else {
        abs.round(frac_n as i32)
    };
    let text = rounded.to_display_string();
    let (int_str, frac_raw) = match text.split_once('.') {
        Some((a, b)) => (a.to_string(), b.to_string()),
        None => (text.clone(), String::new()),
    };
    let mut frac_str = frac_raw;
    while frac_str.len() < frac_n {
        frac_str.push('0');
    }
    frac_str.truncate(frac_n);
    let has_zero_slot = int_slots.iter().any(|s| matches!(s, ISlot::D('0')));
    // A zero integer part is suppressed before a decimal point
    // (unless a `0` placeholder forces it, or FM keeps the single
    // zero of an exactly-zero value: FM999.99 of 0 -> '0.').
    let effective_int: &str =
        if int_str == "0" && has_dot && !is_v && !has_zero_slot && !(fm && rounded.is_zero()) {
            ""
        } else {
            &int_str
        };

    // Overflow keeps the pattern structure (sign space, decimal
    // point, group commas) with every digit slot replaced by '#';
    // suffixes such as TH are dropped.
    let digit_limit = if is_v {
        int_digit_count + frac_n
    } else {
        int_digit_count
    };
    let overflow = effective_int.len() > digit_limit;

    // Integer part, right-aligned into the slots.
    let eff: Vec<char> = effective_int.chars().collect();
    let mut ichars: Vec<char> = Vec::with_capacity(int_slots.len());
    let mut digit_ord = 0usize; // digit slots seen so far, left to right
    for slot in &int_slots {
        match slot {
            ISlot::D(c) => {
                // For a V pattern every digit slot (before and after
                // the V) holds the scaled integer's digits.
                let total_slots = if is_v {
                    int_digit_count + frac_n
                } else {
                    int_digit_count
                };
                let from_right = total_slots - digit_ord; // 1-based
                digit_ord += 1;
                let ch = if overflow {
                    '#'
                } else if from_right <= eff.len() {
                    eff[eff.len() - from_right]
                } else if *c == '0' {
                    '0'
                } else {
                    ' '
                };
                ichars.push(ch);
            }
            ISlot::Comma => ichars.push('\0'),
        }
    }
    for (idx, slot) in int_slots.iter().enumerate() {
        if matches!(slot, ISlot::Comma) {
            ichars[idx] = if overflow || ichars[..idx].iter().any(|c| *c != ' ') {
                ','
            } else {
                ' '
            };
        }
    }

    // Fraction part. FM trims trailing zeros but keeps the decimal
    // point (FM999.99 of 5 -> '5.'). Overflow fills with '#'. An
    // explicit `0` placeholder forces its digit (and everything
    // before it), as in the integer part: FM99999999999990.0000 of 0
    // -> '0.0000', not '0.': emit through the later of the last
    // nonzero value digit and the last explicit `0` slot.
    let mut fchars: Vec<char> = if overflow {
        vec!['#'; frac_n]
    } else {
        frac_str.chars().collect()
    };
    if fm && has_dot && !overflow {
        let last_sig = fchars.iter().rposition(|&c| c != '0').map_or(0, |i| i + 1);
        let last_zero_slot = frac_slots
            .iter()
            .rposition(|&s| s == '0')
            .map_or(0, |i| i + 1);
        fchars.truncate(last_sig.max(last_zero_slot));
    }
    let mut core: Vec<char> = ichars;
    if is_v {
        if overflow {
            core.extend(vec!['#'; frac_n]);
        } else {
            // Trailing scaled digits live in the after-V slots.
            for (j, slot) in frac_slots.iter().enumerate() {
                if *slot == ',' {
                    core.push(' ');
                    continue;
                }
                let from_right = frac_n - j;
                let ch = if from_right <= eff.len() {
                    eff[eff.len() - from_right]
                } else if *slot == '0' {
                    '0'
                } else {
                    ' '
                };
                core.push(ch);
            }
        }
    } else if has_dot {
        core.push('.');
        core.extend(fchars);
    } else {
        core.extend(fchars);
    }

    // Sign assembly.
    let mut seg: Vec<char> = core;
    if pr {
        let mut v = vec![if neg { '<' } else { ' ' }];
        v.extend(seg);
        v.push(if neg { '>' } else { ' ' });
        seg = v;
    } else {
        match pre_sign {
            Some(TcSign::S) => {
                seg = anchor_sign_prefix(seg, if neg { '-' } else { '+' });
            }
            Some(TcSign::MI) => {
                let mut v = vec![if neg { '-' } else { ' ' }];
                v.extend(seg);
                seg = v;
            }
            None => {
                if post_sign.is_none() {
                    seg = anchor_sign_prefix(seg, if neg { '-' } else { ' ' });
                }
            }
        }
        match post_sign {
            Some(TcSign::S) => {
                seg = anchor_sign_suffix(seg, if neg { '-' } else { '+' });
            }
            Some(TcSign::MI) => {
                seg.push(if neg { '-' } else { ' ' });
            }
            None => {}
        }
    }
    if let Some(upper) = th.filter(|_| !overflow) {
        seg.extend(num_ordinal_suffix(&int_str, upper).chars());
    }
    if fm {
        seg.retain(|c| *c != ' ');
    }
    let mut out = String::from(pre_cur);
    out.extend(seg);
    out.push_str(post_cur);
    Ok(out)
}

fn anchor_sign_prefix(chars: Vec<char>, sign: char) -> Vec<char> {
    let mut v = vec![' '];
    v.extend(chars);
    match v.iter().position(|c| *c != ' ') {
        Some(f) if f > 0 => v[f - 1] = sign,
        Some(_) => {}
        None => {
            let l = v.len();
            v[l - 1] = sign;
        }
    }
    v
}

fn anchor_sign_suffix(chars: Vec<char>, sign: char) -> Vec<char> {
    let mut v = chars;
    v.push(' ');
    if let Some(l) = v.iter().rposition(|c| *c != ' ') {
        if l + 1 < v.len() {
            v[l + 1] = sign;
        }
    }
    v
}

fn num_ordinal_suffix(int_str: &str, upper: bool) -> String {
    let digits = int_str.trim_start_matches('0');
    let digits = if digits.is_empty() { "0" } else { digits };
    let last1 = digits.chars().last().unwrap_or('0');
    let last2: u32 = digits
        .chars()
        .rev()
        .take(2)
        .collect::<String>()
        .chars()
        .rev()
        .filter(|c| c.is_ascii_digit())
        .collect::<String>()
        .parse()
        .unwrap_or(0);
    let suf = if (11..=13).contains(&last2) {
        "th"
    } else {
        match last1 {
            '1' => "st",
            '2' => "nd",
            '3' => "rd",
            _ => "th",
        }
    };
    if upper {
        suf.to_ascii_uppercase()
    } else {
        suf.to_string()
    }
}

fn render_scientific(
    abs: &Decimal,
    neg: bool,
    _fm: bool,
    int_n: usize,
    frac_n: usize,
    pre_sign: Option<TcSign>,
    pre_cur: &str,
    post_cur: &str,
) -> String {
    let text = abs.to_display_string();
    let (mut exp, mantissa) = if abs.is_zero() {
        (0i32, Decimal::zero(frac_n as i16))
    } else {
        let (ip, fp) = match text.split_once('.') {
            Some((a, b)) => (a, b),
            None => (text.as_str(), ""),
        };
        let (e, digits) = if ip != "0" && !ip.is_empty() {
            (ip.len() as i32 - 1, format!("{ip}{fp}"))
        } else {
            match fp.find(|c: char| c != '0') {
                Some(idx) => (-(idx as i32) - 1, fp[idx..].to_string()),
                None => (0, "0".to_string()),
            }
        };
        let mant = if digits.len() == 1 {
            Decimal::parse(&format!("{digits}.0")).unwrap_or_else(|_| Decimal::zero(0))
        } else {
            Decimal::parse(&format!("{}.{}", &digits[..1], &digits[1..]))
                .unwrap_or_else(|_| Decimal::zero(0))
        };
        (e, mant)
    };
    let mut m = mantissa.round(frac_n as i32);
    if m.to_display_string().starts_with("10") {
        exp += 1;
        m = Decimal::parse(&format!("1{}", ".".to_string() + &"0".repeat(frac_n)))
            .unwrap_or_else(|_| Decimal::zero(0))
            .round(frac_n as i32);
    }
    let mtext = m.to_display_string();
    let (mip, mfp) = match mtext.split_once('.') {
        Some((a, b)) => (a.to_string(), b.to_string()),
        None => (mtext.clone(), String::new()),
    };
    let mut mfp = mfp;
    while mfp.len() < frac_n {
        mfp.push('0');
    }
    mfp.truncate(frac_n);
    let mut mantissa_str = format!("{mip:>width$}", width = int_n);
    if frac_n > 0 {
        mantissa_str.push('.');
        mantissa_str.push_str(&mfp);
    }
    let seg: Vec<char> = match pre_sign {
        Some(TcSign::S) => {
            anchor_sign_prefix(mantissa_str.chars().collect(), if neg { '-' } else { '+' })
        }
        Some(TcSign::MI) => {
            let mut v = vec![if neg { '-' } else { ' ' }];
            v.extend(mantissa_str.chars());
            v
        }
        None => anchor_sign_prefix(mantissa_str.chars().collect(), if neg { '-' } else { ' ' }),
    };
    let mut out = String::from(pre_cur);
    out.extend(seg);
    out.push('e');
    out.push(if exp >= 0 { '+' } else { '-' });
    out.push_str(&format!("{:02}", exp.abs()));
    out.push_str(post_cur);
    out
}

fn roman_numeral(mut v: i64) -> String {
    const TABLE: [(i64, &str); 13] = [
        (1000, "M"),
        (900, "CM"),
        (500, "D"),
        (400, "CD"),
        (100, "C"),
        (90, "XC"),
        (50, "L"),
        (40, "XL"),
        (10, "X"),
        (9, "IX"),
        (5, "V"),
        (4, "IV"),
        (1, "I"),
    ];
    let mut out = String::new();
    for (n, s) in TABLE {
        while v >= n {
            out.push_str(s);
            v -= n;
        }
    }
    out
}

#[cfg(test)]
fn to_char_ts(ns: i64, fmt: &str) -> Result<Value> {
    super::to_char_temporal::to_char_temporal(&super::to_char_temporal::TcKind::Timestamp(ns), fmt)
}

// Issue #368: parse mismatches, garbage and field-less formats are
// `InvalidDate`, which pgwire maps to 22007 (invalid_datetime_format),
// as PostgreSQL reports. Out-of-range field values stay `TypeError`
// ("... field value out of range: ...") -> 22008, and unsupported
// format codes stay `Unsupported` -> 0A000.
fn parse_digits(input: &str, pos: &mut usize, count: usize) -> Result<i64> {
    let bytes = input.as_bytes();
    if *pos + count > bytes.len() {
        return Err(Error::InvalidDate(
            "to_date/to_timestamp: input too short".into(),
        ));
    }
    let s = &input[*pos..*pos + count];
    if !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::InvalidDate(format!(
            "to_date/to_timestamp: {s:?} is not numeric"
        )));
    }
    *pos += count;
    s.parse::<i64>()
        .map_err(|e| Error::InvalidDate(format!("to_date/to_timestamp: {e}")))
}

fn parse_timestamp_fmt(text: &str, fmt: &str, want_midnight: bool) -> Result<Value> {
    let mut year = 1970i64;
    let mut month = 1i64;
    let mut day = 1i64;
    let mut hour = 0i64;
    let mut minute = 0i64;
    let mut second = 0.0f64;
    let mut fpos = 0usize;
    let mut ipos = 0usize;
    // Issue #294: a format with no date fields at all (literal-only
    // or time-only patterns such as 'hello') must not silently
    // produce the default epoch date; it is an error.
    let mut has_date_field = false;
    let fbytes = fmt.as_bytes();
    while fpos < fbytes.len() {
        if fbytes[fpos] == b'"' {
            fpos += 1;
            let start = fpos;
            while fpos < fbytes.len() && fbytes[fpos] != b'"' {
                fpos += 1;
            }
            if fpos >= fbytes.len() {
                return Err(Error::InvalidDate(
                    "to_date/to_timestamp: unterminated literal".into(),
                ));
            }
            let lit = &fmt[start..fpos];
            if !text[ipos..].starts_with(lit) {
                return Err(Error::InvalidDate(format!(
                    "to_date/to_timestamp: expected literal {lit:?} at position {ipos}"
                )));
            }
            ipos += lit.len();
            fpos += 1;
            continue;
        }
        if let Some((tok, len)) = format_token_at(fbytes, fpos) {
            match tok {
                "YYYY" => {
                    year = parse_digits(text, &mut ipos, 4)?;
                    has_date_field = true;
                }
                "YY" => {
                    let y = parse_digits(text, &mut ipos, 2)?;
                    year = if y >= 70 { 1900 + y } else { 2000 + y };
                    has_date_field = true;
                }
                "MM" => {
                    month = parse_digits(text, &mut ipos, 2)?;
                    has_date_field = true;
                }
                "DD" => {
                    day = parse_digits(text, &mut ipos, 2)?;
                    has_date_field = true;
                }
                "HH24" | "HH12" | "HH" => hour = parse_digits(text, &mut ipos, 2)?,
                "MI" => minute = parse_digits(text, &mut ipos, 2)?,
                "SS" => second = parse_digits(text, &mut ipos, 2)? as f64,
                "MS" => second += parse_digits(text, &mut ipos, 3)? as f64 / 1_000.0,
                "US" => second += parse_digits(text, &mut ipos, 6)? as f64 / 1_000_000.0,
                other => {
                    return Err(Error::Unsupported(format!(
                        "to_date/to_timestamp format code {other:?} is not supported"
                    )))
                }
            }
            fpos += len;
            continue;
        }
        if fbytes[fpos].is_ascii_uppercase() {
            return Err(Error::Unsupported(format!(
                "to_date/to_timestamp format code {:?} is not supported",
                fbytes[fpos] as char
            )));
        }
        let ch = fmt[fpos..].chars().next().expect("non-empty slice");
        if !text[ipos..].starts_with(ch) {
            return Err(Error::InvalidDate(format!(
                "to_date/to_timestamp: expected {ch:?} at position {ipos}"
            )));
        }
        ipos += ch.len_utf8();
        fpos += ch.len_utf8();
    }
    if ipos != text.len() {
        return Err(Error::InvalidDate(format!(
            "to_date/to_timestamp: trailing input {:?}",
            &text[ipos..]
        )));
    }
    if !has_date_field {
        return Err(Error::InvalidDate(
            "to_date/to_timestamp: format has no date fields".into(),
        ));
    }
    if want_midnight {
        hour = 0;
        minute = 0;
        second = 0.0;
    }
    make_timestamp_value(year, month, day, hour, minute, second)
}

fn split_ns(ns: i64) -> (i64, u32, u32, i64, i64, i64, i64) {
    let days = ns.div_euclid(NS_PER_DAY);
    let rem = ns.rem_euclid(NS_PER_DAY);
    let (year, month, day) = civil_from_days(days);
    let hour = rem / (3600 * NS_PER_SECOND);
    let minute = (rem % (3600 * NS_PER_SECOND)) / (60 * NS_PER_SECOND);
    let second = (rem % (60 * NS_PER_SECOND)) / NS_PER_SECOND;
    let sub = rem.rem_euclid(NS_PER_SECOND);
    (year, month, day, hour, minute, second, sub)
}

/// Replace `\\1`..`\\9` in a replacement string with capture groups.
fn expand_replacement(repl: &str, caps: &regex::Captures<'_>) -> Result<String> {
    let mut out = String::with_capacity(repl.len());
    let mut chars = repl.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('\\') => out.push('\\'),
            Some(d @ '1'..='9') => {
                let idx = d as usize - '0' as usize;
                out.push_str(caps.get(idx).map(|m| m.as_str()).unwrap_or(""));
            }
            Some('0') => out.push_str(&caps[0]),
            Some(other) => {
                return Err(Error::Unsupported(format!(
                    "regexp_replace replacement \\{other} is not supported (use \\1..\\9)"
                )));
            }
            None => {
                return Err(Error::Unsupported(
                    "regexp_replace ends with a backslash".into(),
                ))
            }
        }
        if out.len() > REGEX_OUTPUT_LIMIT {
            return Err(Error::Unsupported(
                "regexp_replace output exceeds the 64 KiB guard".into(),
            ));
        }
    }
    Ok(out)
}

fn regexp_replace(text: &str, pattern: &str, repl: &str, flags: &str) -> Result<Value> {
    let mut global = false;
    let mut insensitive = false;
    for f in flags.chars() {
        match f {
            'g' => global = true,
            'i' => insensitive = true,
            other => {
                return Err(Error::Unsupported(format!(
                    "regexp_replace flag {other:?} is not supported (supported: g, i)"
                )));
            }
        }
    }
    let re = regex::RegexBuilder::new(pattern)
        .case_insensitive(insensitive)
        .build()
        .map_err(|e| Error::Unsupported(format!("invalid regular expression: {e}")))?;
    let mut out = String::with_capacity(text.len().min(REGEX_OUTPUT_LIMIT));
    let mut last = 0usize;
    for caps in re.captures_iter(text) {
        let m = caps.get(0).expect("capture 0");
        out.push_str(&text[last..m.start()]);
        out.push_str(&expand_replacement(repl, &caps)?);
        last = m.end();
        if out.len() > REGEX_OUTPUT_LIMIT {
            return Err(Error::Unsupported(
                "regexp_replace output exceeds the 64 KiB guard".into(),
            ));
        }
        if !global {
            break;
        }
    }
    out.push_str(&text[last..]);
    if out.len() > REGEX_OUTPUT_LIMIT {
        return Err(Error::Unsupported(
            "regexp_replace output exceeds the 64 KiB guard".into(),
        ));
    }
    Ok(Value::Text(out))
}

fn regexp_match(text: &str, pattern: &str, flags: &str) -> Result<Value> {
    for f in flags.chars() {
        if f != 'i' {
            return Err(Error::Unsupported(format!(
                "regexp_match flag {f:?} is not supported (supported: i)"
            )));
        }
    }
    let re = regex::RegexBuilder::new(pattern)
        .case_insensitive(flags.contains('i'))
        .build()
        .map_err(|e| Error::Unsupported(format!("invalid regular expression: {e}")))?;
    match re.captures(text) {
        None => Ok(Value::Null),
        Some(caps) => {
            let mut out = String::from("{");
            // PostgreSQL returns only the parenthesised groups when the
            // pattern has any; the whole match is returned only when
            // there are none.
            let first = if caps.len() > 1 { 1 } else { 0 };
            for i in first..caps.len() {
                if i > first {
                    out.push(',');
                }
                let s = caps.get(i).map(|m| m.as_str()).unwrap_or("");
                out.push('"');
                for c in s.chars() {
                    if c == '"' || c == '\\' {
                        out.push('\\');
                    }
                    out.push(c);
                }
                out.push('"');
                if out.len() > REGEX_OUTPUT_LIMIT {
                    return Err(Error::Unsupported(
                        "regexp_match output exceeds the 64 KiB guard".into(),
                    ));
                }
            }
            out.push('}');
            Ok(Value::Text(out))
        }
    }
}

fn datediff(unit: &str, start: i64, end: i64) -> Result<Value> {
    let u = unit.trim().to_ascii_lowercase();
    let months = |ns: i64| {
        let (y, m, d, _, _, _, _) = split_ns(ns);
        (y, i64::from(m), i64::from(d))
    };
    let (diff, ok): (i128, bool) = match u.as_str() {
        "year" | "years" => {
            let (sy, sm, sd) = months(start);
            let (ey, em, ed) = months(end);
            let mut m = (ey - sy) * 12 + (em - sm);
            if ed < sd {
                m -= 1;
            }
            (i128::from(m / 12), true)
        }
        "month" | "months" => {
            let (sy, sm, sd) = months(start);
            let (ey, em, ed) = months(end);
            let mut m = (ey - sy) * 12 + (em - sm);
            if ed < sd {
                m -= 1;
            }
            (i128::from(m), true)
        }
        "day" | "days" => ((end as i128 - start as i128) / NS_PER_DAY as i128, true),
        "week" | "weeks" => (
            (end as i128 - start as i128) / (7 * NS_PER_DAY as i128),
            true,
        ),
        "hour" | "hours" => (
            (end as i128 - start as i128) / (3600 * NS_PER_SECOND as i128),
            true,
        ),
        "minute" | "minutes" => (
            (end as i128 - start as i128) / (60 * NS_PER_SECOND as i128),
            true,
        ),
        "second" | "seconds" => ((end as i128 - start as i128) / NS_PER_SECOND as i128, true),
        "millisecond" | "milliseconds" => ((end as i128 - start as i128) / 1_000_000, true),
        "microsecond" | "microseconds" => ((end as i128 - start as i128) / 1_000, true),
        _ => (0, false),
    };
    if !ok {
        return Err(Error::Unsupported(format!(
            "datediff unit {u:?} (supported: year, month, day, week, hour, minute, second, \
             millisecond, microsecond)"
        )));
    }
    Ok(Value::Long(i64::try_from(diff).map_err(|_| {
        Error::Overflow("datediff result is out of bigint range".into())
    })?))
}

/// Apply an extra scalar function. `Ok(None)` means the name is unknown
/// to this module (the caller then reports the usual unsupported error).
pub(crate) fn apply_extra(
    name: &str,
    args: &[ScalarRef<'_>],
    arg_tys: &[SqlType],
    ty: SqlType,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Result<Option<Value>> {
    // Report-style PostgreSQL functions live in their own module so the
    // shared dispatchers stay small (see <https://tsdb.esuyo.com/docs/reference/functions/>).
    match name {
        "to_hex" => return super::report_funcs::to_hex(args).map(Some),
        "md5" => return super::report_funcs::md5(args, dict).map(Some),
        "translate" => return super::report_funcs::translate(args, dict).map(Some),
        "overlay" => return super::report_funcs::overlay(args, dict).map(Some),
        "like_escape" | "ilike_escape" => {
            return super::report_funcs::like_escape(args, dict, false, name == "ilike_escape")
                .map(Some)
        }
        "similar_to" | "not_similar_to" => {
            return super::report_funcs::similar_to(args, dict, name == "not_similar_to").map(Some)
        }
        _ => {}
    }
    let value = match name {
        "cbrt" => {
            if arg(args, 0).is_null() {
                Value::Null
            } else {
                float_value(num(arg(args, 0))?.cbrt())
            }
        }
        "pi" => float_value(std::f64::consts::PI),
        "random" => float_value(next_random()),
        "sin" | "cos" | "tan" | "asin" | "acos" | "atan" => {
            if arg(args, 0).is_null() {
                Value::Null
            } else {
                let x = num(arg(args, 0))?;
                // PostgreSQL: sin/cos/tan of ±Inf is 22003 ("input is
                // out of range"), and asin/acos outside [-1, 1] is
                // 22003 too; NaN propagates through all of them.
                if matches!(name, "sin" | "cos" | "tan") && x.is_infinite() {
                    return Err(Error::Overflow("input is out of range".into()));
                }
                let r = match name {
                    "sin" => x.sin(),
                    "cos" => x.cos(),
                    "tan" => x.tan(),
                    "asin" => {
                        if !x.is_nan() && !(-1.0..=1.0).contains(&x) {
                            return Err(Error::Overflow("input is out of range".into()));
                        }
                        x.asin()
                    }
                    "acos" => {
                        if !x.is_nan() && !(-1.0..=1.0).contains(&x) {
                            return Err(Error::Overflow("input is out of range".into()));
                        }
                        x.acos()
                    }
                    _ => x.atan(),
                };
                float_value(r)
            }
        }
        "atan2" => {
            if arg(args, 0).is_null() || arg(args, 1).is_null() {
                Value::Null
            } else {
                float_value(num(arg(args, 0))?.atan2(num(arg(args, 1))?))
            }
        }
        "log" => {
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else if args.len() == 1 {
                let x = num(arg(args, 0))?;
                if x < 0.0 {
                    return Err(Error::FloatDomain(
                        "cannot take logarithm of a negative number".into(),
                    ));
                }
                if x == 0.0 {
                    return Err(Error::FloatDomain("cannot take logarithm of zero".into()));
                }
                float_value(x.log10())
            } else {
                let base = num(arg(args, 0))?;
                let x = num(arg(args, 1))?;
                if base.is_nan() || x.is_nan() {
                    float_value(f64::NAN)
                } else if x < 0.0 || base < 0.0 {
                    return Err(Error::FloatDomain(
                        "cannot take logarithm of a negative number".into(),
                    ));
                } else if x == 0.0 || base == 0.0 {
                    return Err(Error::FloatDomain("cannot take logarithm of zero".into()));
                } else if base == 1.0 {
                    return Err(Error::DivisionByZero);
                } else {
                    float_value(x.log(base))
                }
            }
        }
        "mod" | "div" => {
            // PostgreSQL has no div/mod(float8|real, ...) overloads
            // (42883); the planned-type check in plan/functions.rs
            // refuses them first, and this guard covers scalar paths
            // that reach here without planned argument types.
            if arg_tys
                .iter()
                .any(|t| matches!(t, SqlType::Float | SqlType::Real))
                || matches!(arg(args, 0), ScalarRef::Float(_))
                || matches!(arg(args, 1), ScalarRef::Float(_))
            {
                return Err(Error::UndefinedFunction(format!(
                    "function {name}({}, {}) does not exist",
                    arg_tys.first().copied().unwrap_or(SqlType::Float),
                    arg_tys.get(1).copied().unwrap_or(SqlType::Float)
                )));
            }
            if arg(args, 0).is_null() || arg(args, 1).is_null() {
                Value::Null
            } else if ty == SqlType::Long {
                let a = int_arg(arg(args, 0), name)?;
                let b = int_arg(arg(args, 1), name)?;
                if b == 0 {
                    return Err(Error::DivisionByZero);
                }
                if name == "mod" {
                    Value::Long(a.checked_rem(b).ok_or_else(|| {
                        Error::Overflow(format!("{name} result is out of bigint range"))
                    })?)
                } else {
                    Value::Long(a.checked_div(b).ok_or_else(|| {
                        Error::Overflow(format!("{name} result is out of bigint range"))
                    })?)
                }
            } else if matches!(ty, SqlType::Numeric(_)) {
                let a = match arg(args, 0) {
                    ScalarRef::Decimal(d) => d.clone(),
                    other => decimal_arg(other)?,
                };
                let b = match arg(args, 1) {
                    ScalarRef::Decimal(d) => d.clone(),
                    other => decimal_arg(other)?,
                };
                if b.is_zero() {
                    return Err(Error::DivisionByZero);
                }
                let r = if name == "mod" {
                    a.rem(&b)?
                } else {
                    a.div(&b)?.trunc(0)
                };
                Value::Numeric(r)
            } else {
                let a = num(arg(args, 0))?;
                let b = num(arg(args, 1))?;
                if b == 0.0 {
                    return Err(Error::DivisionByZero);
                }
                float_value(if name == "mod" {
                    a % b
                } else {
                    (a / b).trunc()
                })
            }
        }
        "width_bucket" => {
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else {
                let x = num(arg(args, 0))?;
                let low = num(arg(args, 1))?;
                let high = num(arg(args, 2))?;
                let count = int_arg(arg(args, 3), "width_bucket count")?;
                if count <= 0 {
                    return Err(Error::TypeError(
                        "width_bucket number of buckets must be greater than zero".into(),
                    ));
                }
                if high <= low {
                    return Err(Error::TypeError(
                        "width_bucket upper boundary must be greater than lower boundary".into(),
                    ));
                }
                let bucket = if x < low {
                    0
                } else if x >= high {
                    count + 1
                } else {
                    (((x - low) / (high - low)) * count as f64).floor() as i64 + 1
                };
                Value::Long(bucket)
            }
        }
        "xbar" | "bar" => {
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else if ty == SqlType::Timestamp {
                let spec = BucketSpec::from_scalar(arg(args, 0), dict, true)?;
                let ts_ns = ts_arg(arg(args, 1))?;
                let is_tstz = matches!(arg_tys.get(1), Some(SqlType::TimestampTz));
                bucket_value(name, spec, ts_ns, is_tstz)?
            } else if ty == SqlType::Long {
                let width = int_arg(arg(args, 0), name)?;
                let x = int_arg(arg(args, 1), name)?;
                if width <= 0 {
                    return Err(Error::TypeError(format!("{name} width must be positive")));
                }
                Value::Long(
                    i64::try_from((x as i128).div_euclid(width as i128) * width as i128).map_err(
                        |_| Error::Overflow(format!("{name} result is out of bigint range")),
                    )?,
                )
            } else {
                let width = num(arg(args, 0))?;
                let x = num(arg(args, 1))?;
                if width <= 0.0 {
                    return Err(Error::TypeError(format!("{name} width must be positive")));
                }
                float_value((x / width).floor() * width)
            }
        }
        "iif" => {
            let cond = arg(args, 0);
            if cond.is_null() {
                // CASE semantics: NULL is not true, so take the ELSE arm.
                if arg(args, 2).is_null() {
                    Value::Null
                } else {
                    super::expr::cast_scalar(arg(args, 2), ty, dict)?
                }
            } else {
                let c = match cond {
                    ScalarRef::Bool(b) => b,
                    other => {
                        return Err(Error::TypeError(format!(
                            "iif condition must be boolean, got {}",
                            kind(other)
                        )));
                    }
                };
                let chosen = if c { arg(args, 1) } else { arg(args, 2) };
                if chosen.is_null() {
                    Value::Null
                } else {
                    super::expr::cast_scalar(chosen, ty, dict)?
                }
            }
        }
        "split_part" => {
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else {
                let text = text_arg(arg(args, 0), dict)?;
                let delim = text_arg(arg(args, 1), dict)?;
                let n = int_arg(arg(args, 2), "split_part field")?;
                if n == 0 {
                    return Err(Error::TypeError(
                        "split_part field position 0 is invalid".into(),
                    ));
                }
                if delim.is_empty() {
                    // PostgreSQL refuses it (or treats the whole string as
                    // one field depending on version); refuse rather than
                    // guess which meaning a client expects.
                    return Err(Error::Unsupported(
                        "split_part delimiter must not be empty".into(),
                    ));
                }
                let owned: Vec<String> = text.split(&delim).map(str::to_string).collect();
                let parts: Vec<&str> = owned.iter().map(String::as_str).collect();
                let idx = if n > 0 {
                    n as i128 - 1
                } else {
                    parts.len() as i128 + n as i128
                };
                if idx < 0 || idx >= parts.len() as i128 {
                    Value::Text(String::new())
                } else {
                    Value::Text(parts[idx as usize].to_string())
                }
            }
        }
        "lpad" | "rpad" => {
            if arg(args, 0).is_null()
                || arg(args, 1).is_null()
                || (args.len() > 2 && arg(args, 2).is_null())
            {
                Value::Null
            } else {
                let text = text_arg(arg(args, 0), dict)?;
                let len = int_arg(arg(args, 1), name)?;
                let fill = if args.len() > 2 {
                    text_arg(arg(args, 2), dict)?
                } else {
                    " ".to_string()
                };
                if len < 0 {
                    return Err(Error::TypeError(format!(
                        "{name} length must not be negative"
                    )));
                }
                let target = len as usize;
                if target > REGEX_OUTPUT_LIMIT {
                    return Err(Error::Unsupported(format!(
                        "{name} output exceeds the 64 KiB guard"
                    )));
                }
                let chars: Vec<char> = text.chars().collect();
                if chars.len() >= target {
                    Value::Text(chars[..target].iter().collect())
                } else {
                    let fills: Vec<char> = fill.chars().collect();
                    if fills.is_empty() {
                        Value::Text(chars.iter().collect())
                    } else {
                        let pad: String = (0..target - chars.len())
                            .map(|i| fills[i % fills.len()])
                            .collect();
                        Value::Text(if name == "lpad" {
                            format!("{pad}{}", chars.iter().collect::<String>())
                        } else {
                            format!("{}{pad}", chars.iter().collect::<String>())
                        })
                    }
                }
            }
        }
        "reverse" => {
            if arg(args, 0).is_null() {
                Value::Null
            } else {
                Value::Text(text_arg(arg(args, 0), dict)?.chars().rev().collect())
            }
        }
        "repeat" => {
            if arg(args, 0).is_null() || arg(args, 1).is_null() {
                Value::Null
            } else {
                let text = text_arg(arg(args, 0), dict)?;
                let n = int_arg(arg(args, 1), "repeat count")?;
                if n <= 0 {
                    Value::Text(String::new())
                } else {
                    if text.len().saturating_mul(n as usize) > REGEX_OUTPUT_LIMIT {
                        return Err(Error::Unsupported(
                            "repeat output exceeds the 64 KiB guard".into(),
                        ));
                    }
                    Value::Text(text.repeat(n as usize))
                }
            }
        }
        "starts_with" => {
            if arg(args, 0).is_null() || arg(args, 1).is_null() {
                Value::Null
            } else {
                let text = text_arg(arg(args, 0), dict)?;
                let prefix = text_arg(arg(args, 1), dict)?;
                Value::Bool(text.starts_with(&prefix))
            }
        }
        "regexp_replace" => {
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else {
                let text = text_arg(arg(args, 0), dict)?;
                let pattern = text_arg(arg(args, 1), dict)?;
                let repl = text_arg(arg(args, 2), dict)?;
                let flags = if args.len() > 3 {
                    text_arg(arg(args, 3), dict)?
                } else {
                    String::new()
                };
                regexp_replace(&text, &pattern, &repl, &flags)?
            }
        }
        "regexp_match" => {
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else {
                let text = text_arg(arg(args, 0), dict)?;
                let pattern = text_arg(arg(args, 1), dict)?;
                let flags = if args.len() > 2 {
                    text_arg(arg(args, 2), dict)?
                } else {
                    String::new()
                };
                regexp_match(&text, &pattern, &flags)?
            }
        }
        "current_date" => Value::Date(start_of_day_ns(now_ns)),
        "date" => {
            if arg(args, 0).is_null() {
                Value::Null
            } else {
                // date(timestamptz) is the session-zone calendar
                // day; date(timestamp/date/text) keeps the written
                // day (#638 class).
                let ns = ts_arg(arg(args, 0))?;
                let day_ns = if matches!(arg_tys.first(), Some(SqlType::TimestampTz)) {
                    start_of_day_ns(super::tz::current_zone().utc_to_wall(ns))
                } else {
                    start_of_day_ns(ns)
                };
                Value::Date(day_ns)
            }
        }
        "time_bucket" => {
            if arg(args, 0).is_null() || arg(args, 1).is_null() {
                Value::Null
            } else {
                let spec = BucketSpec::from_scalar(arg(args, 0), dict, true)?;
                let ts_ns = ts_arg(arg(args, 1))?;
                let is_tstz = matches!(arg_tys.get(1), Some(SqlType::TimestampTz));
                bucket_value(name, spec, ts_ns, is_tstz)?
            }
        }
        "timestamp_floor" => {
            if arg(args, 0).is_null() || arg(args, 1).is_null() {
                Value::Null
            } else {
                let spec = BucketSpec::from_scalar(arg(args, 0), dict, true)?;
                let ts_ns = ts_arg(arg(args, 1))?;
                let is_tstz = matches!(arg_tys.get(1), Some(SqlType::TimestampTz));
                bucket_value(name, spec, ts_ns, is_tstz)?
            }
        }
        "date_bin" => {
            // PostgreSQL semantics, deliberately NOT the ISO-Monday
            // week grid: `date_bin` bins from the explicit origin
            // (`origin + floor((ts-origin)/stride)*stride`, instant
            // stride even for timestamptz — PG-oracle verified
            // 2026-12-22), so a Thursday origin yields Thursday
            // week labels and a Monday origin yields Monday ones.
            // The reference dialect has no `date_bin`; PG's
            // origin-anchored definition governs.
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else {
                let stride = parse_interval(arg(args, 0), dict)?;
                // The planner resolved the overload and wrapped both
                // temporal arguments to it (#650–#652): in timestamptz
                // mode they are already instants (typed timestamp/date
                // went through the session-zone cast), in plain mode
                // they already are wall readings. Just bin them.
                debug_assert!(arg_tys
                    .get(1..3)
                    .map(|pair| pair[0] == pair[1] || pair.contains(&SqlType::Null))
                    .unwrap_or(true));
                let ts = ts_arg(arg(args, 1))? as i128;
                let origin = ts_arg(arg(args, 2))? as i128;
                checked_timestamp(origin + (ts - origin).div_euclid(stride) * stride, name)?
            }
        }
        "to_char" => {
            if arg(args, 0).is_null() || arg(args, 1).is_null() {
                Value::Null
            } else {
                // Keep both overloads: PG numeric to_char (oracle-
                // verified) and the temporal engine (interval/time/date
                // fake-tm, session-zone TZ/OF, FX/FM, +).
                use super::to_char_temporal::{to_char_temporal, TcKind};
                let fmt = text_arg(arg(args, 1), dict)?;
                let numeric = match arg(args, 0) {
                    ScalarRef::Long(_)
                    | ScalarRef::Float(_)
                    | ScalarRef::Numeric8(..)
                    | ScalarRef::Numeric16(..)
                    | ScalarRef::Decimal(_) => {
                        Some(super::expr::scalar_decimal_required(arg(args, 0))?)
                    }
                    _ => None,
                };
                match numeric {
                    Some(d) => to_char_num(&d, &fmt)?,
                    None => {
                        let tc_kind = match arg_tys.first().copied() {
                            Some(SqlType::Interval) => match arg(args, 0) {
                                ScalarRef::Interval(iv) => TcKind::Interval(iv),
                                other => {
                                    return Err(Error::TypeError(format!(
                                        "to_char requires an interval argument, got {}",
                                        kind(other)
                                    )))
                                }
                            },
                            Some(SqlType::Date) => TcKind::Date(ts_arg(arg(args, 0))?),
                            Some(SqlType::Time) => TcKind::Time(ts_arg(arg(args, 0))?),
                            Some(SqlType::TimestampTz) => {
                                TcKind::TimestampTz(ts_arg(arg(args, 0))?)
                            }
                            _ => TcKind::Timestamp(ts_arg(arg(args, 0))?),
                        };
                        to_char_temporal(&tc_kind, &fmt)?
                    }
                }
            }
        }
        "to_date" => {
            if arg(args, 0).is_null() || arg(args, 1).is_null() {
                Value::Null
            } else {
                let text = text_arg(arg(args, 0), dict)?;
                let fmt = text_arg(arg(args, 1), dict)?;
                as_date_value(parse_timestamp_fmt(&text, &fmt, true)?)
            }
        }
        "to_timestamp" => {
            if args.len() == 2 {
                if arg(args, 0).is_null() || arg(args, 1).is_null() {
                    Value::Null
                } else {
                    let text = text_arg(arg(args, 0), dict)?;
                    let fmt = text_arg(arg(args, 1), dict)?;
                    // PostgreSQL to_timestamp(text, format) returns
                    // timestamptz: the parsed wall time is read in the
                    // session zone.
                    match parse_timestamp_fmt(&text, &fmt, false)? {
                        Value::Timestamp(wall) => {
                            Value::TimestampTz(crate::sql::tz::current_zone().wall_to_utc(wall))
                        }
                        other => other,
                    }
                }
            } else {
                // Handled by the native one-argument arm in expr.rs.
                return Ok(None);
            }
        }
        "make_date" => {
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else {
                let y = int_arg(arg(args, 0), "make_date year")?;
                let m = int_arg(arg(args, 1), "make_date month")?;
                let d = int_arg(arg(args, 2), "make_date day")?;
                as_date_value(make_timestamp_value(y, m, d, 0, 0, 0.0)?)
            }
        }
        "make_time" => {
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else {
                let h = int_arg(arg(args, 0), "make_time hour")?;
                let m = int_arg(arg(args, 1), "make_time min")?;
                let s = num(arg(args, 2))?;
                // PostgreSQL make_time: hour 24 is accepted only as
                // exactly 24:00:00 after rounding the second field to
                // microseconds, and a second field of 60 (after that
                // rounding) carries into the next minute -- so
                // make_time(12,0,60) is 12:01:00 and
                // make_time(23,59,60) is the maximum TIME 24:00:00.
                let sec_us = (s * 1_000_000.0).round_ties_even();
                if !(0..=24).contains(&h)
                    || !(0..=59).contains(&m)
                    || !s.is_finite()
                    || !(0.0..=60_000_000.0).contains(&sec_us)
                    || (h == 24 && (m != 0 || sec_us != 0.0))
                {
                    return Err(Error::TypeError(format!(
                        "time field value out of range: {h}:{m:02}:{s}"
                    )));
                }
                // PG stores TIME at microsecond resolution (rounded).
                let total_us = (h * 3600 + m * 60) * 1_000_000 + sec_us as i64;
                Value::Time(total_us * 1000)
            }
        }
        "make_timestamp" => {
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else {
                let y = int_arg(arg(args, 0), "make_timestamp year")?;
                let mo = int_arg(arg(args, 1), "make_timestamp month")?;
                let d = int_arg(arg(args, 2), "make_timestamp day")?;
                let h = int_arg(arg(args, 3), "make_timestamp hour")?;
                let mi = int_arg(arg(args, 4), "make_timestamp minute")?;
                let s = num(arg(args, 5))?;
                make_timestamp_value(y, mo, d, h, mi, s)?
            }
        }
        "make_timestamptz" => {
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else {
                let y = int_arg(arg(args, 0), "make_timestamptz year")?;
                let mo = int_arg(arg(args, 1), "make_timestamptz month")?;
                let d = int_arg(arg(args, 2), "make_timestamptz day")?;
                let h = int_arg(arg(args, 3), "make_timestamptz hour")?;
                let mi = int_arg(arg(args, 4), "make_timestamptz minute")?;
                let s = num(arg(args, 5))?;
                let wall = make_timestamp_wall_ns(y, mo, d, h, mi, s)?;
                let zone = if let Some(z) = args.get(6) {
                    let name = text_arg(*z, dict)?;
                    crate::sql::tz::parse_zone_explicit(&name)?
                } else {
                    crate::sql::tz::current_zone()
                };
                let instant = zone.wall_to_utc(wall);
                if instant == i64::MIN {
                    return Err(Error::TypeError(format!(
                        "timestamp out of range: {y}-{mo:02}-{d:02} {h}:{mi:02}:{}",
                        pg_error_secs(s)
                    )));
                }
                Value::TimestampTz(instant)
            }
        }
        "make_interval" => {
            // PostgreSQL make_interval(years, months, weeks, days,
            // hours, mins, secs): every argument defaults to 0 and
            // the planner pads omitted (named) arguments, so a
            // missing tail here is also 0.
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else {
                let get = |i: usize, what: &str| -> Result<i64> {
                    match args.get(i) {
                        Some(a) if !a.is_null() => int_arg(*a, what),
                        _ => Ok(0),
                    }
                };
                let years = get(0, "make_interval years")?;
                let months = get(1, "make_interval months")?;
                let weeks = get(2, "make_interval weeks")?;
                let days = get(3, "make_interval days")?;
                let hours = get(4, "make_interval hours")?;
                let mins = get(5, "make_interval mins")?;
                let secs = match args.get(6) {
                    Some(a) if !a.is_null() => num(*a)?,
                    _ => 0.0,
                };
                if !secs.is_finite() {
                    return Err(Error::TypeError("make_interval secs is not finite".into()));
                }
                let total_months = years
                    .checked_mul(12)
                    .and_then(|y| y.checked_add(months))
                    .ok_or_else(|| Error::Overflow("make_interval months overflow".into()))?;
                let total_days = weeks
                    .checked_mul(7)
                    .and_then(|w| w.checked_add(days))
                    .ok_or_else(|| Error::Overflow("make_interval days overflow".into()))?;
                // PostgreSQL stores interval time at microsecond
                // resolution (rounded). Checked (#548 audit): huge
                // hour/minute arguments must overflow cleanly.
                let whole_secs = hours
                    .checked_mul(3600)
                    .and_then(|h| h.checked_add(mins.checked_mul(60)?))
                    .ok_or_else(|| Error::Overflow("make_interval time overflow".into()))?;
                let total_us = (whole_secs as f64 + secs) * 1_000_000.0;
                if !total_us.is_finite() || total_us.abs() > (i64::MAX / 1000) as f64 {
                    return Err(Error::Overflow("make_interval time overflow".into()));
                }
                let ns = (total_us.round() as i64)
                    .checked_mul(1000)
                    .ok_or_else(|| Error::Overflow("make_interval time overflow".into()))?;
                Value::Interval(super::tz::PgInterval {
                    months: total_months,
                    days: total_days,
                    ns,
                })
            }
        }
        "datediff" => {
            if args.iter().any(|a| a.is_null()) {
                Value::Null
            } else {
                let unit = text_arg(arg(args, 0), dict)?;
                let start = ts_arg(arg(args, 1))?;
                let end = ts_arg(arg(args, 2))?;
                datediff(&unit, start, end)?
            }
        }
        "second" | "seconds" => {
            if arg(args, 0).is_null() {
                Value::Null
            } else {
                let mut ns = ts_arg(arg(args, 0))?;
                if matches!(arg_tys.first(), Some(SqlType::TimestampTz)) {
                    ns = crate::sql::tz::current_zone().utc_to_wall(ns);
                }
                // PostgreSQL's second() keeps the fractional part.
                Value::Float(extract_float_field("second", ns).unwrap_or(0.0))
            }
        }
        "year" | "month" | "day" | "hour" | "minute" => {
            if arg(args, 0).is_null() {
                Value::Null
            } else {
                let mut ns = ts_arg(arg(args, 0))?;
                if matches!(arg_tys.first(), Some(SqlType::TimestampTz)) {
                    ns = crate::sql::tz::current_zone().utc_to_wall(ns);
                }
                Value::Long(extract_int_field(name, ns)?)
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(value))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interval_units_and_iso_week() {
        assert_eq!(
            interval_unit_ns("minutes"),
            Some(60 * NS_PER_SECOND as i128)
        );
        assert_eq!(interval_unit_ns("week"), Some(7 * NS_PER_DAY as i128));
        assert_eq!(interval_unit_ns("fortnight"), None);
        // 1970-01-01 was ISO 1970-W01, Thursday.
        assert_eq!(extract_int_field("isoyear", 0).unwrap(), 1970);
        assert_eq!(extract_int_field("week", 0).unwrap(), 1);
        // 2026-12-11 is ISO 2026-W50.
        let ns = days_from_civil(2026, 12, 11) * NS_PER_DAY;
        assert_eq!(extract_int_field("week", ns).unwrap(), 50);
        assert_eq!(extract_int_field("isoyear", ns).unwrap(), 2026);
    }

    #[test]
    fn bucket_week_spelling_detection() {
        // Week spellings denote calendar weeks; day spellings of the
        // same width and everything else do not (#272).
        assert_eq!(bucket_week_weeks("1w"), Some(1));
        assert_eq!(bucket_week_weeks("2w"), Some(2));
        assert_eq!(bucket_week_weeks("w"), Some(1));
        assert_eq!(bucket_week_weeks("1 week"), Some(1));
        assert_eq!(bucket_week_weeks("2 Weeks"), Some(2));
        assert_eq!(bucket_week_weeks("12 weeks"), Some(12));
        assert_eq!(bucket_week_weeks("7d"), None);
        assert_eq!(bucket_week_weeks("7 days"), None);
        assert_eq!(bucket_week_weeks("14 days"), None);
        assert_eq!(bucket_week_weeks("1.5 weeks"), None);
        assert_eq!(bucket_week_weeks("1 hour"), None);
        assert_eq!(bucket_week_weeks(""), None);
        assert_eq!(bucket_week_weeks("0w"), None);
        // The bare-'w' compact parse agrees with the detector.
        assert_eq!(parse_compact_interval("w"), Some(7 * NS_PER_DAY as i128));
        assert_eq!(parse_compact_interval("2w"), Some(14 * NS_PER_DAY as i128));
        // Case-insensitive spellings, no allocation (#283).
        assert_eq!(bucket_week_weeks("W"), Some(1));
        assert_eq!(bucket_week_weeks("2W"), Some(2));
        assert_eq!(bucket_week_weeks(" 1 Week "), Some(1));
        assert_eq!(bucket_week_weeks("3 WEEKS"), Some(3));
    }

    #[test]
    fn bucket_spec_parsing_matches_round2_spellings() {
        // (text, compact, stride_days_or_hours_check, week_weeks)
        // Strides are asserted in ns via NS_PER_DAY / hour multiples.
        let hour = 3_600 * NS_PER_SECOND as i128;
        let day = NS_PER_DAY as i128;
        let cases: &[(&str, bool, i128, Option<i128>)] = &[
            ("1h", true, hour, None),
            ("1 hour", false, hour, None),
            ("1d", true, day, None),
            ("1 day", false, day, None),
            ("1w", true, 7 * day, Some(1)),
            ("w", true, 7 * day, Some(1)),
            ("2w", true, 14 * day, Some(2)),
            ("1 week", false, 7 * day, Some(1)),
            ("2 weeks", false, 14 * day, Some(2)),
            ("7d", true, 7 * day, None),
            ("7 days", false, 7 * day, None),
            ("14 days", false, 14 * day, None),
            ("1.5 weeks", false, (3 * 7 * day) / 2, None),
        ];
        assert_eq!(cases.len(), 13);
        for &(text, compact, stride, weeks) in cases {
            let spec = BucketSpec::from_text(text, compact)
                .unwrap_or_else(|e| panic!("{text:?} compact={compact}: {e}"));
            assert_eq!(spec.stride, stride, "{text:?}");
            assert_eq!(spec.week_weeks, weeks, "{text:?}");
            // Re-parsing (cache-miss path) is stable.
            let again = BucketSpec::from_text(text, compact).unwrap();
            assert_eq!(again, spec, "{text:?}");
        }
        // Compact spellings stay refused without the compact flag,
        // and junk is refused either way.
        assert!(BucketSpec::from_text("1h", false).is_err());
        assert!(BucketSpec::from_text("1w", false).is_err());
        assert!(BucketSpec::from_text("junk", true).is_err());
        assert!(BucketSpec::from_text("", true).is_err());
        // Verbose parsing is case-insensitive without allocating.
        assert_eq!(BucketSpec::from_text("1 HOUR", false).unwrap().stride, hour);
        assert_eq!(
            BucketSpec::from_text("2 Weeks", false).unwrap().week_weeks,
            Some(2)
        );
    }

    #[test]
    fn extract_fields_against_independent_values() {
        // Reference values computed with Python's datetime module:
        // datetime(2026,12,11,10,20,30,123456)
        let ns = match make_timestamp_value(2026, 12, 11, 10, 20, 30.123456).unwrap() {
            Value::Timestamp(ns) => ns,
            other => panic!("expected timestamp, got {other:?}"),
        };
        assert_eq!(extract_int_field("dow", ns).unwrap(), 5); // Friday
        assert_eq!(extract_int_field("isodow", ns).unwrap(), 5);
        assert_eq!(extract_int_field("doy", ns).unwrap(), 345);
        assert_eq!(extract_int_field("week", ns).unwrap(), 50);
        assert_eq!(extract_int_field("isoyear", ns).unwrap(), 2026);
        assert_eq!(extract_int_field("quarter", ns).unwrap(), 4);
        assert_eq!(extract_int_field("milliseconds", ns).unwrap(), 30_123);
        assert_eq!(extract_int_field("microseconds", ns).unwrap(), 30_123_456);
        assert_eq!(extract_float_field("milliseconds", ns), Some(30_123.456));
        assert_eq!(extract_float_field("microseconds", ns), Some(30_123_456.0));
        assert!(extract_int_field("nonesuch", ns).is_err());
    }

    #[test]
    fn fractional_seconds_carry_into_the_next_day() {
        let v = make_timestamp_value(2026, 12, 31, 23, 59, 59.999_999_999_6).unwrap();
        let ns = match v {
            Value::Timestamp(ns) => ns,
            other => panic!("expected timestamp, got {other:?}"),
        };
        assert_eq!(extract_int_field("year", ns).unwrap(), 2027);
        assert_eq!(extract_int_field("month", ns).unwrap(), 1);
        assert_eq!(extract_int_field("day", ns).unwrap(), 1);
        assert_eq!(extract_int_field("hour", ns).unwrap(), 0);
    }

    #[test]
    fn make_timestamp_hour24_and_second60_carry() {
        let next_midnight = match make_timestamp_value(2024, 1, 2, 0, 0, 0.0).unwrap() {
            Value::Timestamp(ns) => ns,
            other => panic!("expected timestamp, got {other:?}"),
        };
        // Hour 24 with zero minute/second is the next midnight.
        assert_eq!(
            make_timestamp_value(2024, 1, 1, 24, 0, 0.0).unwrap(),
            Value::Timestamp(next_midnight)
        );
        // A second field of 60 carries into the next minute.
        assert_eq!(
            make_timestamp_value(2024, 1, 1, 12, 0, 60.0).unwrap(),
            make_timestamp_value(2024, 1, 1, 12, 1, 0.0).unwrap()
        );
        // Validation happens on the second field rounded to
        // microseconds: values that round to 60s (or to 0 at hour
        // 24) are accepted, values a microsecond past are refused.
        assert!(make_timestamp_value(2024, 1, 1, 24, 0, 0.0000001).is_ok());
        assert!(make_timestamp_value(2024, 1, 1, 12, 0, 60.0000001).is_ok());
        assert!(make_timestamp_value(2024, 1, 1, 24, 0, 0.000001).is_err());
        assert!(make_timestamp_value(2024, 1, 1, 12, 0, 60.000001).is_err());
        assert!(make_timestamp_value(2024, 1, 1, 24, 1, 0.0).is_err());
        assert!(make_timestamp_value(2024, 1, 1, 25, 0, 0.0).is_err());
    }

    #[test]
    fn to_char_unknown_codes_are_literal_pg_style() {
        let ns = match make_timestamp_value(2026, 12, 11, 10, 20, 30.0).unwrap() {
            Value::Timestamp(ns) => ns,
            other => panic!("expected timestamp, got {other:?}"),
        };
        assert_eq!(
            to_char_ts(ns, "YYYY-MM-DD HH24:MI:SS").unwrap(),
            Value::Text("2026-12-11 10:20:30".into())
        );
        assert_eq!(
            to_char_ts(0, "Q").unwrap(),
            Value::Text("1".into()),
            "Q is a supported quarter code"
        );
        // PG copies unknown format text literally.
        assert_eq!(to_char_ts(0, "ZX").unwrap(), Value::Text("ZX".into()));
        assert!(parse_timestamp_fmt("2026-12-11", "YYYY-MM-Q", true).is_err());
    }
}
