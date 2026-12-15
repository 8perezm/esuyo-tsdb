//! IANA time-zone conversions with PostgreSQL semantics.
//!
//! The IANA database is compiled into the binary via the pure-Rust
//! `chrono-tz` crate (MIT OR Apache-2.0; `chrono` itself is MIT /
//! Apache-2.0) — there is no operating-system tzdata dependency.
//!
//! Storage stays nanoseconds since the Unix epoch (UTC). A "wall"
//! time is represented as a *naive* nanosecond count: the same
//! numeric value the wall clock reading would have if it were UTC.
//! Converting instant <-> wall goes through this module.
//!
//! PostgreSQL's resolution rules for wall times are implemented
//! exactly (and match Python `zoneinfo` with `fold=0`):
//! * Ambiguous wall time (fall back, the wall hour repeats): the
//!   earlier instant wins — i.e. the offset in effect *before* the
//!   transition (usually the DST offset). Example: `01:30` on the
//!   US fall-back day in `America/New_York` is EDT (`-04:00`), so
//!   `05:30` UTC, not `06:30` UTC.
//! * Nonexistent wall time (spring forward): interpreted with the
//!   offset in effect *before* the transition, which lands the
//!   result after the gap. Example: `02:30` on the US spring-forward
//!   day in `America/New_York` is read as EST (`-05:00`), so `07:30`
//!   UTC — the wall clock then reads `03:30` EDT.
//!
//! The session zone (`SET TIME ZONE`) lives in a thread-local,
//! mirroring the engine's other session state (`currval`): the
//! embedded API sets it with a `SET TIME ZONE` statement on the
//! calling thread; the pgwire server enters the connection's zone
//! around each blocking engine call (see [`enter_zone`]).

use std::cell::RefCell;
use std::str::FromStr;

use chrono::{DateTime, Offset, Utc};

use crate::error::{Error, Result};
use crate::sql::value::{date_trunc_ns, ExtractPart, NS_PER_DAY};

/// A resolved time zone: an IANA name or a fixed UTC offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Zone {
    /// Named IANA zone from the compiled-in database.
    Named(chrono_tz::Tz),
    /// Fixed offset from UTC, in seconds (e.g. `+05:30`).
    Fixed(i32),
}

impl Zone {
    /// UTC.
    pub fn utc() -> Zone {
        Zone::Named(chrono_tz::Tz::UTC)
    }

    /// Offset from UTC in seconds in effect at instant `ns`.
    pub fn offset_at(&self, ns: i64) -> i32 {
        match *self {
            Zone::Fixed(off) => off,
            Zone::Named(tz) => {
                let dt = DateTime::<Utc>::from_timestamp_nanos(ns).with_timezone(&tz);
                dt.offset().fix().local_minus_utc()
            }
        }
    }

    /// Wall-clock reading (naive ns) of instant `ns` in this zone.
    pub fn utc_to_wall(&self, ns: i64) -> i64 {
        match *self {
            Zone::Fixed(off) => ns.saturating_add(i64::from(off) * 1_000_000_000),
            Zone::Named(tz) => {
                let dt = DateTime::<Utc>::from_timestamp_nanos(ns).with_timezone(&tz);
                dt.naive_local()
                    .and_utc()
                    .timestamp_nanos_opt()
                    .unwrap_or(i64::MAX)
            }
        }
    }

    /// Instant (`ns`) of wall time `wall_ns` in this zone, with
    /// PostgreSQL's fold=0 resolution (see module docs).
    pub fn wall_to_utc(&self, wall_ns: i64) -> i64 {
        match *self {
            Zone::Fixed(off) => wall_ns.saturating_sub(i64::from(off) * 1_000_000_000),
            Zone::Named(tz) => named_wall_to_utc(tz, wall_ns),
        }
    }
}

const DAY_NS: i64 = NS_PER_DAY;

/// Sampled-probe resolution for a named zone. Candidate offsets are
/// sampled around the wall time; any candidate that round-trips is a
/// real interpretation (one for ordinary times, two in an overlap —
/// the earlier instant wins). When none round-trips the wall time is
/// in a gap, and PostgreSQL uses the pre-transition offset.
fn named_wall_to_utc(tz: chrono_tz::Tz, wall_ns: i64) -> i64 {
    let offset_at = |instant_ns: i64| -> i32 {
        DateTime::<Utc>::from_timestamp_nanos(instant_ns)
            .with_timezone(&tz)
            .offset()
            .fix()
            .local_minus_utc()
    };
    let probes: [i64; 9] = [
        -3 * DAY_NS,
        -DAY_NS,
        -12 * 3_600_000_000_000,
        -2 * 3_600_000_000_000,
        0,
        2 * 3_600_000_000_000,
        12 * 3_600_000_000_000,
        DAY_NS,
        3 * DAY_NS,
    ];
    let mut best: Option<i64> = None;
    let mut max_off: i32 = i32::MIN;
    for p in probes.iter() {
        let off = offset_at(wall_ns.saturating_add(*p));
        max_off = max_off.max(off);
        let cand = wall_ns - i64::from(off) * 1_000_000_000;
        let wall_back = DateTime::<Utc>::from_timestamp_nanos(cand)
            .with_timezone(&tz)
            .naive_local()
            .and_utc()
            .timestamp_nanos_opt()
            .unwrap_or(i64::MAX);
        if wall_back == wall_ns {
            best = Some(match best {
                Some(b) => b.min(cand),
                None => cand,
            });
        }
    }
    if let Some(b) = best {
        return b;
    }
    // Gap: use the offset in effect just before the transition. The
    // earliest candidate instant (`wall - max_off`) precedes the
    // transition, so the offset there is the pre-transition offset.
    let pre = offset_at(wall_ns - i64::from(max_off) * 1_000_000_000 - 1_000_000_000);
    wall_ns - i64::from(pre) * 1_000_000_000
}

/// Error for an unrecognized zone: PostgreSQL raises
/// `22023` (`invalid_parameter_value`) with this message shape
/// (`time zone "X" not recognized`); the wire mapping keys on the
/// `not recognized` wording.
pub fn zone_error(name: &str) -> Error {
    Error::TypeError(format!("time zone {name:?} not recognized"))
}

/// Parse a zone name the way PostgreSQL accepts one: an IANA name
/// (`America/New_York`, `Europe/London`, `Etc/GMT+5`), `UTC`/`GMT`,
/// POSIX-style names present in the IANA database (`EST5EDT`), or a
/// fixed offset (`+05:30`, `-0500`, `+05`). Surrounding quotes are
/// stripped.
pub fn parse_zone(name: &str) -> Result<Zone> {
    let raw = name.trim().trim_matches(|c| c == '\'' || c == '"');
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(zone_error(name));
    }
    let upper = raw.to_ascii_uppercase();
    if matches!(
        upper.as_str(),
        "UTC" | "GMT" | "Z" | "Etc/UTC" | "Etc/GMT" | "UNIVERSAL" | "ZULU"
    ) {
        return Ok(Zone::utc());
    }
    if let Ok(tz) = chrono_tz::Tz::from_str(raw) {
        return Ok(Zone::Named(tz));
    }
    // Case-insensitive fallback (`america/new_york`): PostgreSQL
    // accepts zone names case-insensitively.
    for tz in chrono_tz::TZ_VARIANTS {
        if tz.to_string().eq_ignore_ascii_case(raw) {
            return Ok(Zone::Named(tz));
        }
    }
    if let Some(off) = parse_fixed_offset(raw) {
        return Ok(Zone::Fixed(off));
    }
    Err(zone_error(raw))
}

/// Parse `±HH`, `±HHMM`, `±HH:MM`, `±HH:MM:SS` (and a leading `UTC`
/// prefix) into offset seconds. `None` when the shape is not a
/// fixed offset.
pub fn parse_fixed_offset(s: &str) -> Option<i32> {
    let s = s.trim();
    let body = s
        .strip_prefix("UTC")
        .or_else(|| s.strip_prefix("utc"))
        .map(str::trim)
        .unwrap_or(s);
    let (sign, rest) = match body.strip_prefix('-') {
        Some(r) => (-1i64, r),
        None => (1i64, body.strip_prefix('+')?),
    };
    let (h, m, sec): (i64, i64, i64) = if rest.contains(':') {
        let mut it = rest.split(':');
        let h: i64 = it.next()?.parse().ok()?;
        let m: i64 = it.next().and_then(|x| x.parse::<i64>().ok())?;
        let sec: i64 = match it.next() {
            Some(x) => x.parse().ok()?,
            None => 0,
        };
        if it.next().is_some() {
            return None;
        }
        (h, m, sec)
    } else if rest.len() == 4 && rest.bytes().all(|b| b.is_ascii_digit()) {
        (rest[..2].parse().ok()?, rest[2..].parse().ok()?, 0)
    } else if !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()) {
        (rest.parse().ok()?, 0, 0)
    } else {
        return None;
    };
    if !(0..24).contains(&h) || !(0..60).contains(&m) || !(0..60).contains(&sec) {
        return None;
    }
    Some((sign * (h * 3600 + m * 60 + sec)) as i32)
}

// ---------------------------------------------------------------------------
// Session zone (thread-local)
// ---------------------------------------------------------------------------

thread_local! {
    static SESSION_ZONE_NAME: RefCell<String> = RefCell::new("UTC".to_string());
    static SESSION_ZONE_CACHE: std::cell::Cell<Option<(Zone, u64)>> =
        const { std::cell::Cell::new(None) };
}

/// The session zone name as last set (default `UTC`).
pub fn current_zone_name() -> String {
    SESSION_ZONE_NAME.with(|z| z.borrow().clone())
}

/// The session zone.
pub fn current_zone() -> Zone {
    // Zones are Copy; cache the parse keyed by the name's hash so the
    // hot path stays cheap and allocation-free for the common case.
    let name = current_zone_name();
    let key = name
        .bytes()
        .fold(0u64, |a, b| a.wrapping_mul(131).wrapping_add(u64::from(b)));
    if let Some((zone, k)) = SESSION_ZONE_CACHE.with(|c| c.get()) {
        if k == key {
            return zone;
        }
    }
    let zone = parse_zone(&name).unwrap_or_else(|_| Zone::utc());
    SESSION_ZONE_CACHE.with(|c| c.set(Some((zone, key))));
    zone
}

/// Set the session zone (validating first). Used by the embedded
/// `SET TIME ZONE` statement handling.
pub fn set_current_zone(name: &str) -> Result<()> {
    parse_zone(name)?;
    SESSION_ZONE_NAME.with(|z| {
        *z.borrow_mut() = name
            .trim()
            .trim_matches(|c| c == '\'' || c == '"')
            .to_string()
    });
    SESSION_ZONE_CACHE.with(|c| c.set(None));
    Ok(())
}

/// RAII guard entering a session zone on this thread (the pgwire
/// server wraps each blocking engine call in it).
pub struct ZoneGuard {
    prev: String,
}

impl Drop for ZoneGuard {
    fn drop(&mut self) {
        let prev = std::mem::replace(&mut self.prev, "UTC".to_string());
        SESSION_ZONE_NAME.with(|z| *z.borrow_mut() = prev);
        SESSION_ZONE_CACHE.with(|c| c.set(None));
    }
}

/// Enter `name` as the session zone on this thread until drop.
pub fn enter_zone(name: &str) -> ZoneGuard {
    let prev =
        SESSION_ZONE_NAME.with(|z| std::mem::replace(&mut *z.borrow_mut(), name.to_string()));
    SESSION_ZONE_CACHE.with(|c| c.set(None));
    ZoneGuard { prev }
}

// ---------------------------------------------------------------------------
// Calendar helpers in a zone
// ---------------------------------------------------------------------------

/// `date_trunc(unit, instant)` in `zone`: convert to the zone wall
/// clock, truncate there, convert back with PostgreSQL's rules.
/// Returns the instant of the truncated wall time.
pub fn date_trunc_in_zone(unit: &str, instant_ns: i64, zone: Zone) -> Result<i64> {
    let wall = zone.utc_to_wall(instant_ns);
    let trunc = date_trunc_ns(unit, wall)?;
    Ok(zone.wall_to_utc(trunc))
}

/// Extract a field from an instant as a `TIMESTAMPTZ` in `zone`
/// (PostgreSQL session-zone semantics), except `epoch` (the true
/// UTC epoch seconds, zone-independent) and `timezone` (the zone
/// offset in seconds). `apply_wall` operates on wall nanoseconds.
pub fn extract_from_instant(field: &str, instant_ns: i64, zone: Zone) -> Result<i64> {
    let f = field.trim().to_ascii_lowercase();
    match f.as_str() {
        "timezone" => Ok(i64::from(zone.offset_at(instant_ns))),
        "epoch" => Ok(instant_ns / 1_000_000_000),
        _ => {
            let wall = zone.utc_to_wall(instant_ns);
            Ok(ExtractPart::parse(&f)
                .map_err(Error::Unsupported)?
                .apply(wall))
        }
    }
}

/// Days in a Gregorian month (proleptic).
fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

/// Add `months` (with PostgreSQL month-end clamping: Jan 31 + 1
/// month = Feb 28) and then `days` to a wall-time nanosecond count.
/// The time-of-day nanoseconds are preserved by the month step;
/// day/month arithmetic is exact integer calendar math.
pub fn add_months_days_wall(wall_ns: i64, months: i64, days: i64) -> Result<i64> {
    let (year, month, day, hour, minute, second, sub) = crate::sql::value::split_ns_pub(wall_ns);
    let total_months = year
        .checked_mul(12)
        .and_then(|y| y.checked_add(i64::from(month) - 1))
        .and_then(|m| m.checked_add(months))
        .ok_or_else(|| Error::Overflow("timestamp out of range".into()))?;
    let new_year = total_months.div_euclid(12);
    let new_month = total_months.rem_euclid(12) + 1;
    let clamped_day = i64::from(day).min(days_in_month(new_year, new_month));
    let days_from = crate::sql::value::days_from_civil(new_year, new_month, clamped_day);
    let out_days = days_from
        .checked_add(days)
        .ok_or_else(|| Error::Overflow("timestamp out of range".into()))?;
    let secs = hour * 3600 + minute * 60 + second;
    let ns = i128::from(out_days) * i128::from(NS_PER_DAY)
        + i128::from(secs) * 1_000_000_000i128
        + i128::from(sub);
    i64::try_from(ns)
        .ok()
        .filter(|v| *v != i64::MIN)
        .ok_or_else(|| Error::Overflow("timestamp out of range".into()))
}

/// A PostgreSQL interval value: `months`, `days`, and time-of-day
/// nanoseconds kept as separate fields (as in PostgreSQL), because
/// months and days are calendar units whose length depends on the
/// anchor timestamp. This type is expression-only: INTERVAL columns
/// are not supported (a clear error at CREATE TABLE).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgInterval {
    /// Calendar months (years fold in as 12 months).
    pub months: i64,
    /// Calendar days (weeks fold in as 7 days).
    pub days: i64,
    /// Time component in nanoseconds.
    pub ns: i64,
}

impl PgInterval {
    /// The zero interval.
    pub const ZERO: PgInterval = PgInterval {
        months: 0,
        days: 0,
        ns: 0,
    };

    /// Negate every field.
    pub fn negated(self) -> PgInterval {
        PgInterval {
            months: -self.months,
            days: -self.days,
            ns: -self.ns,
        }
    }

    /// Add two intervals field-wise (PostgreSQL keeps the fields
    /// separate; no normalization happens).
    pub fn add(self, o: PgInterval) -> Option<PgInterval> {
        Some(PgInterval {
            months: self.months.checked_add(o.months)?,
            days: self.days.checked_add(o.days)?,
            ns: self.ns.checked_add(o.ns)?,
        })
    }

    /// Scale by a factor (PostgreSQL `interval * float8`): each
    /// field is scaled and rounded to the nearest integer (the time
    /// field to the nearest nanosecond here; PostgreSQL rounds to
    /// microseconds). `None` on overflow/non-finite results.
    pub fn scale(self, factor: f64) -> Option<PgInterval> {
        if !factor.is_finite() {
            return None;
        }
        let r = |v: i64| -> Option<i64> {
            let x = v as f64 * factor;
            if !x.is_finite() || x >= 9.223372036854776e18 || x < -9.223372036854776e18 {
                None
            } else {
                Some(x.round() as i64)
            }
        };
        Some(PgInterval {
            months: r(self.months)?,
            days: r(self.days)?,
            ns: r(self.ns)?,
        })
    }

    /// Total length in nanoseconds assuming PostgreSQL's
    /// extract-from-interval conventions (1 month = 30 days,
    /// 1 day = 24 hours). Used for comparisons and `epoch`.
    pub fn total_ns_pg(&self) -> i128 {
        (i128::from(self.months) * 30 + i128::from(self.days)) * i128::from(NS_PER_DAY)
            + i128::from(self.ns)
    }

    /// Whether any field is nonzero.
    pub fn is_zero(&self) -> bool {
        self.months == 0 && self.days == 0 && self.ns == 0
    }
}

/// Parse a PostgreSQL interval literal's text into a [`PgInterval`].
/// Accepts the forms clients send (`'1 year 2 months 3 days 04:05:06'`,
/// `'1 day -2 hours'`, `'60 seconds'`, `'01:30:00'`, `'1h30m'`,
/// fractional seconds and sub-second units). Month/year/week/day
/// fields must be integral (fractional calendar fields are refused
/// rather than approximated).
pub fn parse_interval_full(text: &str) -> Option<PgInterval> {
    let lowered = text.trim().to_ascii_lowercase();
    if lowered.is_empty() {
        return None;
    }
    // Clock form `[days ]HH:MM:SS[.fff]` (optionally signed whole).
    if lowered.contains(':') && !lowered.contains(|c: char| c.is_ascii_alphabetic()) {
        let (sign, s) = if let Some(rest) = lowered.strip_prefix('-') {
            (-1i64, rest.trim())
        } else if let Some(rest) = lowered.strip_prefix('+') {
            (1i64, rest.trim())
        } else {
            (1i64, lowered.as_str())
        };
        let mut parts = s.split_whitespace();
        let first = parts.next()?;
        let (days, clock) = match parts.next() {
            Some(second) => {
                if parts.next().is_some() {
                    return None;
                }
                (first.parse::<i64>().ok()?, second)
            }
            None => (0, first),
        };
        let mut it = clock.split(':');
        let h: i64 = it.next()?.parse().ok()?;
        let m: i64 = it.next()?.parse().ok()?;
        let sec_s = it.next()?;
        if it.next().is_some() || !(0..60).contains(&m) {
            return None;
        }
        let (sec_i, frac_ns) = parse_sec_frac(sec_s)?;
        let ns = h
            .checked_mul(3_600_000_000_000)?
            .checked_add(m.checked_mul(60_000_000_000)?)?
            .checked_add(sec_i.checked_mul(1_000_000_000)?.checked_add(frac_ns)?)?;
        return Some(PgInterval {
            months: 0,
            days: sign.checked_mul(days)?,
            ns: sign.checked_mul(ns)?,
        });
    }
    let bytes = lowered.as_bytes();
    let mut out = PgInterval::ZERO;
    let mut saw_any = false;
    let mut i = 0usize;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let sign: i64 = if bytes[i] == b'-' {
            i += 1;
            -1
        } else if bytes[i] == b'+' {
            i += 1;
            1
        } else {
            1
        };
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let num_start = i;
        let mut seen_dot = false;
        while i < bytes.len() && (bytes[i].is_ascii_digit() || (bytes[i] == b'.' && !seen_dot)) {
            seen_dot = seen_dot || bytes[i] == b'.';
            i += 1;
        }
        if num_start == i {
            return None;
        }
        let num_text = &lowered[num_start..i];
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let unit_start = i;
        while i < bytes.len() {
            let c = lowered[i..].chars().next()?;
            if c.is_ascii_alphabetic() || c == 'µ' {
                i += c.len_utf8();
            } else {
                break;
            }
        }
        let unit = &lowered[unit_start..i];
        // Clock-style time field without a unit (`04:05:06` inside a
        // longer interval such as `1 day 04:05:06`).
        if unit.is_empty() && lowered[i..].starts_with(':') {
            // Re-parse from the number start as HH:MM:SS.
            let rest = &lowered[num_start..];
            let end = rest
                .find(|c: char| !(c.is_ascii_digit() || c == ':' || c == '.'))
                .unwrap_or(rest.len());
            let clock = &rest[..end];
            i = num_start + end;
            let mut it = clock.split(':');
            let h: i64 = it.next()?.parse().ok()?;
            let m: i64 = it.next()?.parse().ok()?;
            let (sec_i, frac_ns) = parse_sec_frac(it.next()?)?;
            if it.next().is_some() || !(0..60).contains(&m) || sec_i >= 60 {
                return None;
            }
            let ns = h
                .checked_mul(3_600_000_000_000)?
                .checked_add(m.checked_mul(60_000_000_000)?)?
                .checked_add(sec_i.checked_mul(1_000_000_000)?.checked_add(frac_ns)?)?;
            out.ns = out.ns.checked_add(sign.checked_mul(ns)?)?;
            saw_any = true;
            continue;
        }
        if !add_field(&mut out, sign, num_text, unit)? {
            return None;
        }
        saw_any = true;
    }
    saw_any.then_some(out)
}

/// Split `SS[.fff]` into (whole seconds, fractional nanoseconds).
fn parse_sec_frac(s: &str) -> Option<(i64, i64)> {
    let (sec_s, frac) = match s.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (s, None),
    };
    let sec: i64 = sec_s.parse().ok()?;
    if sec < 0 {
        return None;
    }
    let mut ns: i64 = 0;
    if let Some(f) = frac {
        if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let mut scale: i64 = 100_000_000;
        for b in f.bytes().take(9) {
            ns += i64::from(b - b'0') * scale;
            scale /= 10;
        }
    }
    Some((sec, ns))
}

/// Add one `sign * number unit` field into `out`. Returns
/// `Ok(false)` for an unrecognized unit (caller refuses the whole
/// literal), `Err` never happens today.
fn add_field(out: &mut PgInterval, sign: i64, num_text: &str, unit: &str) -> Option<bool> {
    const SEC: i64 = 1_000_000_000;
    let integral = |t: &str| -> Option<i64> {
        // Calendar fields must be whole numbers; a trailing `.0` is
        // accepted (`1.0 days`).
        let v: f64 = t.parse().ok()?;
        if v == v.trunc() && v.is_finite() && v.abs() < 9.0e18 {
            Some(v as i64)
        } else {
            None
        }
    };
    let fractional_ns = |t: &str, unit_ns: i64| -> Option<i64> {
        let v: f64 = t.parse().ok()?;
        let x = v * unit_ns as f64;
        if !x.is_finite() || x.abs() >= 9.0e18 {
            None
        } else {
            Some(x.round() as i64)
        }
    };
    let add = |slot: &mut i64, v: i64| -> Option<()> {
        *slot = slot.checked_add(sign.checked_mul(v)?)?;
        Some(())
    };
    match unit {
        "" => {
            // Bare number: seconds (PostgreSQL).
            add(&mut out.ns, fractional_ns(num_text, SEC)?)?;
        }
        "y" | "yr" | "yrs" | "year" | "years" => {
            add(&mut out.months, integral(num_text)?.checked_mul(12)?)?;
        }
        "mon" | "mons" | "month" | "months" => {
            add(&mut out.months, integral(num_text)?)?;
        }
        "w" | "week" | "weeks" => {
            add(&mut out.days, integral(num_text)?.checked_mul(7)?)?;
        }
        "d" | "day" | "days" => {
            add(&mut out.days, integral(num_text)?)?;
        }
        "h" | "hr" | "hrs" | "hour" | "hours" => {
            add(&mut out.ns, fractional_ns(num_text, 3_600 * SEC)?)?;
        }
        "m" | "min" | "mins" | "minute" | "minutes" => {
            add(&mut out.ns, fractional_ns(num_text, 60 * SEC)?)?;
        }
        "s" | "sec" | "secs" | "second" | "seconds" => {
            add(&mut out.ns, fractional_ns(num_text, SEC)?)?;
        }
        "ms" | "millisecond" | "milliseconds" => {
            add(&mut out.ns, fractional_ns(num_text, 1_000_000)?)?;
        }
        "us" | "µs" | "microsecond" | "microseconds" => {
            add(&mut out.ns, fractional_ns(num_text, 1_000)?)?;
        }
        _ => return Some(false),
    }
    Some(true)
}

/// PostgreSQL `justify_days`: fold whole 30-day groups from the day
/// field into the month field (sign-aware: PostgreSQL adjusts using
/// the month field's sign for mixed-sign intervals; same-sign and
/// zero-month intervals — the overwhelmingly common shapes — are
/// exact here, and mixed signs follow PostgreSQL's rule that the
/// adjustment takes the sign of `months`).
pub fn justify_days(iv: PgInterval) -> PgInterval {
    let adj = iv.days / 30;
    let extra = if adj != 0 && iv.months != 0 && (adj < 0) != (iv.months < 0) {
        // PostgreSQL: when days and months disagree in sign, the
        // fold goes the other way so the remainder keeps the
        // months' sign.
        if iv.days > 0 && iv.months < 0 {
            (iv.days + 29) / 30
        } else if iv.days < 0 && iv.months > 0 {
            -((-iv.days + 29) / 30)
        } else {
            adj
        }
    } else {
        adj
    };
    PgInterval {
        months: iv.months.saturating_add(extra),
        days: iv.days - extra * 30,
        ns: iv.ns,
    }
}

/// PostgreSQL `justify_hours`: fold whole 24-hour groups from the
/// time field into the day field.
pub fn justify_hours(iv: PgInterval) -> PgInterval {
    let day_ns = 86_400 * 1_000_000_000i64;
    let adj = iv.ns / day_ns;
    PgInterval {
        months: iv.months,
        days: iv.days.saturating_add(adj),
        ns: iv.ns - adj * day_ns,
    }
}

/// PostgreSQL `justify_minutes`: the time field is a single
/// microsecond count in PostgreSQL, so "minutes >= 60 become hours"
/// is already how the field displays (`90 minutes` prints as
/// `01:30:00`); justify_minutes only normalizes the sign split
/// between fields for mixed-sign intervals, which our single-count
/// time field already satisfies. Identity.
pub fn justify_minutes(iv: PgInterval) -> PgInterval {
    iv
}

/// PostgreSQL `justify_interval`: justify_days, then justify_hours,
/// then justify_minutes (in that order).
pub fn justify_interval(iv: PgInterval) -> PgInterval {
    justify_minutes(justify_hours(justify_days(iv)))
}

/// Add an interval to a wall time (plain `TIMESTAMP`/`DATE`
/// semantics): months and days are calendar steps, the time field
/// is added to the time-of-day.
pub fn add_interval_to_wall(wall_ns: i64, iv: PgInterval) -> Result<i64> {
    let base = add_months_days_wall(wall_ns, iv.months, iv.days)?;
    base.checked_add(iv.ns)
        .filter(|v| *v != i64::MIN)
        .ok_or_else(|| Error::Overflow("timestamp out of range".into()))
}

/// Add an interval to an instant in `zone` (PostgreSQL
/// `TIMESTAMPTZ ± INTERVAL`): months and days step the zone wall
/// clock, the time field is an absolute duration added afterwards.
pub fn add_interval_to_instant(instant_ns: i64, iv: PgInterval, zone: Zone) -> Result<i64> {
    let wall = zone.utc_to_wall(instant_ns);
    let wall2 = add_months_days_wall(wall, iv.months, iv.days)?;
    let inst = zone.wall_to_utc(wall2);
    inst.checked_add(iv.ns)
        .filter(|v| *v != i64::MIN)
        .ok_or_else(|| Error::Overflow("timestamp out of range".into()))
}

/// Add an interval to a TIME value (nanoseconds since midnight):
/// only the time-field matters modulo one day (calendar fields are
/// whole days/months of 30 days, all congruent to 0 mod 24h after
/// PostgreSQL's month=30d convention is *not* applied — PostgreSQL
/// adds the interval's time part only). Result wraps into
/// `[0, 24h)`.
pub fn add_interval_to_time(time_ns: i64, iv: PgInterval) -> i64 {
    time_ns.saturating_add(iv.ns).rem_euclid(NS_PER_DAY)
}

/// Render an offset in seconds the PostgreSQL `TIMESTAMPTZ` way:
/// `-05`, `+05:30`, or (pre-standardization offsets with seconds)
/// `-04:56:02`.
pub fn format_offset(off_secs: i32) -> String {
    let sign = if off_secs < 0 { '-' } else { '+' };
    let a = off_secs.unsigned_abs();
    let (h, m, s) = (a / 3600, (a % 3600) / 60, a % 60);
    if s != 0 {
        format!("{sign}{h:02}:{m:02}:{s:02}")
    } else if m != 0 {
        format!("{sign}{h:02}:{m:02}")
    } else {
        format!("{sign}{h:02}")
    }
}

/// Render an interval the PostgreSQL way (`1 year 2 mons 3 days
/// 04:05:06.789`, postgres intervalstyle). Zero renders as
/// `00:00:00`.
pub fn format_interval_pg(iv: PgInterval) -> String {
    let mut parts: Vec<String> = Vec::new();
    let years = iv.months / 12;
    let mons = iv.months % 12;
    if years != 0 {
        parts.push(format!(
            "{years} {}",
            if years.abs() == 1 { "year" } else { "years" }
        ));
    }
    if mons != 0 {
        parts.push(format!(
            "{mons} {}",
            if mons.abs() == 1 { "mon" } else { "mons" }
        ));
    }
    if iv.days != 0 {
        parts.push(format!(
            "{} {}",
            iv.days,
            if iv.days.abs() == 1 { "day" } else { "days" }
        ));
    }
    // Time part: sign lives on the whole time field in PG output.
    let t = iv.ns;
    let neg = t < 0;
    let a = (t as i128).unsigned_abs();
    let secs = a / 1_000_000_000;
    let h = secs / 3600;
    let mi = (secs % 3600) / 60;
    let se = secs % 60;
    let sub = a % 1_000_000_000;
    if iv.ns != 0 || parts.is_empty() {
        let frac = if sub != 0 {
            let mut f = format!("{sub:09}");
            while f.ends_with('0') {
                f.pop();
            }
            format!(".{f}")
        } else {
            String::new()
        };
        parts.push(format!(
            "{}{:02}:{:02}:{:02}{frac}",
            if neg { "-" } else { "" },
            h,
            mi,
            se
        ));
    }
    parts.join(" ")
}

/// Extract an integer field from an interval (PostgreSQL rules:
/// years are `months/12` truncated toward zero, `month` is the
/// remainder, time fields truncate toward zero). `None` for
/// float-valued or unsupported fields.
pub fn extract_interval_int(field: &str, iv: PgInterval) -> Option<i64> {
    let f = field.trim().to_ascii_lowercase();
    let hour_ns = 3_600_000_000_000i64;
    let min_ns = 60_000_000_000i64;
    Some(match f.as_str() {
        "year" | "years" => iv.months / 12,
        "month" | "months" => iv.months % 12,
        "day" | "days" => iv.days,
        "hour" | "hours" => iv.ns / hour_ns,
        "minute" | "minutes" => (iv.ns % hour_ns) / min_ns,
        "quarter" | "quarters" => {
            let r = iv.months % 12;
            r / 3 + if r >= 0 { 1 } else { 0 }
        }
        _ => return None,
    })
}

/// Extract a float-valued field from an interval (`epoch`,
/// fractional `second`/`millisecond`/`microsecond`).
pub fn extract_interval_float(field: &str, iv: PgInterval) -> Option<f64> {
    let f = field.trim().to_ascii_lowercase();
    let within_min = iv.ns.rem_euclid(60_000_000_000);
    // PostgreSQL: the seconds fraction carries the sign of `ns`.
    let signed_within = if iv.ns < 0 && within_min != 0 {
        within_min - 60_000_000_000
    } else {
        within_min
    };
    Some(match f.as_str() {
        "epoch" => iv.total_ns_pg() as f64 / NS_PER_DAY as f64 * 86_400.0,
        "second" | "seconds" => signed_within as f64 / 1_000_000_000.0,
        "millisecond" | "milliseconds" => signed_within as f64 / 1_000_000.0,
        "microsecond" | "microseconds" => signed_within as f64 / 1_000.0,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::value::{format_timestamp_ns, parse_timestamp_ns};

    fn ny() -> Zone {
        parse_zone("America/New_York").expect("NY")
    }

    #[test]
    fn dst_gap_and_overlap_use_pg_rules() {
        let z = ny();
        // Spring forward 2024-03-10: 02:00 EST -> 03:00 EDT.
        // Nonexistent 02:30 wall is read with EST (-05) => 07:30 UTC.
        let gap_wall = parse_timestamp_ns("2024-03-10 02:30:00").expect("wall");
        assert_eq!(
            format_timestamp_ns(z.wall_to_utc(gap_wall)),
            "2024-03-10 07:30:00.000000"
        );
        // Fall back 2024-11-03: 01:30 occurs twice (EDT then EST).
        // PG picks the FIRST (EDT, -04) => 05:30 UTC.
        let amb_wall = parse_timestamp_ns("2024-11-03 01:30:00").expect("wall");
        assert_eq!(
            format_timestamp_ns(z.wall_to_utc(amb_wall)),
            "2024-11-03 05:30:00.000000"
        );
        // Ordinary winter/summer times.
        let jan = parse_timestamp_ns("2024-01-15 12:00:00").expect("wall");
        assert_eq!(z.offset_at(z.wall_to_utc(jan)), -5 * 3600);
        let jul = parse_timestamp_ns("2024-07-15 12:00:00").expect("wall");
        assert_eq!(z.offset_at(z.wall_to_utc(jul)), -4 * 3600);
        // 23h and 25h days in New York.
        let mar10 = z.wall_to_utc(parse_timestamp_ns("2024-03-10 00:00:00").expect("w"));
        let mar11 = z.wall_to_utc(parse_timestamp_ns("2024-03-11 00:00:00").expect("w"));
        assert_eq!(mar11 - mar10, 23 * 3_600_000_000_000);
        let nov3 = z.wall_to_utc(parse_timestamp_ns("2024-11-03 00:00:00").expect("w"));
        let nov4 = z.wall_to_utc(parse_timestamp_ns("2024-11-04 00:00:00").expect("w"));
        assert_eq!(nov4 - nov3, 25 * 3_600_000_000_000);
        // date_trunc('day') in zone lands on local midnight.
        let t = parse_timestamp_ns("2024-07-15 12:00:00+00:00").expect("instant");
        let trunc = date_trunc_in_zone("day", t, z).expect("trunc");
        assert_eq!(format_timestamp_ns(trunc), "2024-07-15 04:00:00.000000");
        let t2 = parse_timestamp_ns("2024-01-15 12:00:00+00:00").expect("instant");
        let trunc2 = date_trunc_in_zone("day", t2, z).expect("trunc");
        assert_eq!(format_timestamp_ns(trunc2), "2024-01-15 05:00:00.000000");
    }

    #[test]
    fn interval_parsing_and_calendar_add() {
        assert_eq!(
            parse_interval_full("1 month"),
            Some(PgInterval {
                months: 1,
                days: 0,
                ns: 0
            })
        );
        assert_eq!(
            parse_interval_full("1 year 2 mons 3 days 04:05:06"),
            Some(PgInterval {
                months: 14,
                days: 3,
                ns: (4 * 3600 + 5 * 60 + 6) * 1_000_000_000
            })
        );
        assert_eq!(
            parse_interval_full("-1 day 2 hours"),
            Some(PgInterval {
                months: 0,
                days: -1,
                ns: 2 * 3_600_000_000_000
            })
        );
        assert_eq!(parse_interval_full("1.5 days"), None);
        // Jan 31 + 1 month clamps to Feb 28 (2023, non-leap).
        let jan31 = parse_timestamp_ns("2023-01-31 10:00:00").expect("ts");
        let out = add_interval_to_wall(
            jan31,
            PgInterval {
                months: 1,
                days: 0,
                ns: 0,
            },
        )
        .expect("add");
        assert_eq!(format_timestamp_ns(out), "2023-02-28 10:00:00.000000");
        // Mar 31 2024 - 1 month = Feb 29 (leap).
        let mar31 = parse_timestamp_ns("2024-03-31 10:00:00").expect("ts");
        let out = add_interval_to_wall(
            mar31,
            PgInterval {
                months: -1,
                days: 0,
                ns: 0,
            },
        )
        .expect("add");
        assert_eq!(format_timestamp_ns(out), "2024-02-29 10:00:00.000000");
        // justify_days: 45 days -> 1 mon 15 days.
        assert_eq!(
            justify_days(PgInterval {
                months: 0,
                days: 45,
                ns: 0
            }),
            PgInterval {
                months: 1,
                days: 15,
                ns: 0
            }
        );
        assert_eq!(
            justify_days(PgInterval {
                months: 0,
                days: -45,
                ns: 0
            }),
            PgInterval {
                months: -1,
                days: -15,
                ns: 0
            }
        );
    }

    /// Every IANA transition 1970-2100 from Python `zoneinfo`
    /// (generated by `scripts/gen_tz_vectors.py`): the compiled-in
    /// chrono-tz database must agree on the offset before/after each
    /// transition instant, and `wall_to_utc` must implement the
    /// PostgreSQL fold=0 rule that follows from the same vectors:
    /// a wall time inside a spring-forward gap reads with the
    /// pre-transition offset; a wall time inside a fall-back overlap
    /// reads with the pre-transition offset (its first occurrence).
    #[test]
    fn python_transition_vectors() {
        let data = include_str!("../../tests/tz_transitions.txt");
        let sec_ns: i64 = 1_000_000_000;
        let mut cached: Option<(String, Zone)> = None;
        let mut checked: u64 = 0;
        let mut mismatches: Vec<String> = Vec::new();
        for line in data.lines() {
            let mut it = line.split('\t');
            let (name, epoch_s, before_s, after_s) = (
                it.next().expect("zone"),
                it.next().expect("epoch"),
                it.next().expect("before"),
                it.next().expect("after"),
            );
            let (epoch, before, after): (i64, i64, i64) = (
                epoch_s.parse().expect("epoch secs"),
                before_s.parse().expect("before secs"),
                after_s.parse().expect("after secs"),
            );
            let zone = match &cached {
                Some((n, z)) if n == name => *z,
                _ => {
                    let z = parse_zone(name).unwrap_or_else(|e| panic!("{name}: {e}"));
                    cached = Some((name.to_string(), z));
                    z
                }
            };
            let at = epoch * sec_ns;
            let mut bad = |what: &str, got: i64, want: i64| {
                mismatches.push(format!("{name} {what} at {epoch}: got {got}, want {want}"));
            };
            if i64::from(zone.offset_at(at)) != after {
                bad("offset at", i64::from(zone.offset_at(at)), after);
            }
            if i64::from(zone.offset_at(at - sec_ns)) != before {
                bad(
                    "offset before",
                    i64::from(zone.offset_at(at - sec_ns)),
                    before,
                );
            }
            let delta = after - before;
            if delta > 0 {
                // Gap: mid-gap wall time uses the pre-transition offset.
                let wall = (epoch + before + delta / 2) * sec_ns;
                let got = zone.wall_to_utc(wall);
                if got != wall - before * sec_ns {
                    bad("gap wall", got, wall - before * sec_ns);
                }
            } else if delta < 0 {
                // Overlap: mid-overlap wall time uses the pre-transition
                // offset, i.e. its first (earlier) occurrence.
                let wall = (epoch + after + (-delta) / 2) * sec_ns;
                let got = zone.wall_to_utc(wall);
                if got != wall - before * sec_ns {
                    bad("overlap wall", got, wall - before * sec_ns);
                }
            }
            checked += 1;
        }
        assert!(
            checked > 30_000,
            "expected the full vector file, got {checked}"
        );
        assert!(
            mismatches.is_empty(),
            "{} mismatches (first 40):\n{}",
            mismatches.len(),
            mismatches[..mismatches.len().min(40)].join("\n")
        );
    }

    #[test]
    fn zone_name_parsing() {
        assert_eq!(parse_zone("UTC").expect("utc"), Zone::utc());
        assert!(parse_zone("America/New_York").is_ok());
        assert!(parse_zone("america/new_york").is_ok());
        assert!(parse_zone("No/Such_Zone").is_err());
        assert_eq!(parse_zone("+05:30").expect("off"), Zone::Fixed(19_800));
        assert_eq!(parse_zone("-0500").expect("off"), Zone::Fixed(-18_000));
    }
}
