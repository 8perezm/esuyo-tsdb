use super::*;

// ---------------------------------------------------------------------------
// UTC calendar helpers (proleptic Gregorian, Howard Hinnant's algorithms)
// ---------------------------------------------------------------------------

/// Nanoseconds in one UTC day.
pub(crate) const NS_PER_DAY: i64 = 86_400 * 1_000_000_000;
pub(super) const NS_PER_SECOND: i64 = 1_000_000_000;

/// Days since the Unix epoch for a civil date (Hinnant's `days_from_civil`).
pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400; // [0, 399]
    let mp = (month + 9) % 12; // [0, 11], Mar=0
    let doy = (153 * mp + 2) / 5 + day - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    era * 146_097 + doe - 719_468
}

/// Civil date for a day count since the Unix epoch (inverse of
/// [`days_from_civil`]).
pub(crate) fn civil_from_days(z_in: i64) -> (i64, u32, u32) {
    let z = z_in + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11], Mar=0
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m as u32, d as u32)
}

/// One-entry thread-local civil-date caches (Phase 7d item 4):
/// COPY/INSERT ingest converts the same calendar date for every
/// row in a batch, and both conversion directions are a handful
/// of i64 divisions each. Keyed exactly (packed y/m/d, resp. day
/// count); only validated in-range dates are stored, so a hit is
/// always identical to recomputing. Pure functions, no behaviour
/// change beyond speed.
fn pack_ymd(year: i64, month: i64, day: i64) -> u64 {
    ((year as u64) << 14) | ((month as u64) << 7) | (day as u64)
}

fn unpack_ymd(packed: u64) -> (i64, i64, i64) {
    (
        (packed >> 14) as i64,
        ((packed >> 7) & 0x7f) as i64,
        (packed & 0x7f) as i64,
    )
}

/// [`days_from_civil`] behind the one-entry cache plus the same
/// `Date::new` validation the fast timestamp parser applied.
/// `None` = invalid date.
pub(super) fn days_from_civil_validated(year: i64, month: i64, day: i64) -> Option<i64> {
    let key = pack_ymd(year, month, day);
    if let Some(days) = DAYS_FROM_CIVIL_CACHE.with(|c| {
        let (k, d) = c.get();
        if k == key && k != 0 {
            Some(d)
        } else {
            None
        }
    }) {
        return Some(days);
    }
    Date::new(year as u16, month as u8, day as u8).ok()?;
    let days = days_from_civil(year, month, day);
    DAYS_FROM_CIVIL_CACHE.with(|c| c.set((key, days)));
    Some(days)
}

/// [`civil_from_days`] behind the one-entry cache (in-range
/// results only; out-of-range days recompute each time and keep
/// the caller's range error identical).
fn civil_from_days_cached(days: i64) -> (i64, u32, u32) {
    if let Some(packed) = CIVIL_FROM_DAYS_CACHE.with(|c| {
        let (d, p) = c.get();
        if d == days && p != 0 {
            Some(p)
        } else {
            None
        }
    }) {
        let (y, m, d) = unpack_ymd(packed);
        return (y, m as u32, d as u32);
    }
    let out = civil_from_days(days);
    if (0..=9999).contains(&out.0) {
        CIVIL_FROM_DAYS_CACHE
            .with(|c| c.set((days, pack_ymd(out.0, i64::from(out.1), i64::from(out.2)))));
    }
    out
}

/// Start (ns since epoch) of the UTC day containing `ns`.
pub(crate) fn start_of_day_ns(ns: i64) -> i64 {
    ns.div_euclid(NS_PER_DAY).saturating_mul(NS_PER_DAY)
}

/// Start (ns since epoch) of a partition date.
pub(crate) fn day_start_ns(date: Date) -> i64 {
    days_from_civil(
        i64::from(date.year()),
        i64::from(date.month()),
        i64::from(date.day()),
    )
    .saturating_mul(NS_PER_DAY)
}

/// The UTC partition date containing timestamp `ns`.
pub(crate) fn date_of_timestamp_ns(ns: i64) -> Result<Date> {
    let days = ns.div_euclid(NS_PER_DAY);
    let (year, month, day) = civil_from_days_cached(days);
    if !(0..=9999).contains(&year) {
        return Err(Error::InvalidDate(format!(
            "timestamp {ns} is outside the supported date range"
        )));
    }
    Date::new(year as u16, month as u8, day as u8)
}

/// Split `ns` into civil date and time-of-day components.
pub(super) fn split_ns(ns: i64) -> (i64, u32, u32, i64, i64, i64, i64) {
    // (year, month, day, hour, minute, second, subsecond nanoseconds)
    let days = ns.div_euclid(NS_PER_DAY);
    let rem = ns.rem_euclid(NS_PER_DAY);
    let (year, month, day) = civil_from_days(days);
    let secs = rem / NS_PER_SECOND;
    let sub = rem % NS_PER_SECOND;
    (
        year,
        month,
        day,
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60,
        sub,
    )
}

/// Combine civil date/time parts into timestamp ns with exact
/// (i128) arithmetic, rejecting results outside the representable
/// range. The supported range is `(i64::MIN, i64::MAX]`: `i64::MIN`
/// is the TIMESTAMP NULL/`TIMESTAMP_NULL` sentinel, so the one
/// nanosecond that maps to it cannot be a real timestamp. (PostgreSQL
/// stores timestamps as int64 microseconds with a much wider civil
/// range and likewise rejects out-of-range input; esuyo's nanosecond
/// storage saturates at roughly 1677..2262 and must reject anything
/// beyond instead of wrapping/saturating onto another instant.)
pub(super) fn timestamp_ns_from_parts(
    days: i64,
    secs: i64,
    sub_ns: i64,
    offset_ns: i64,
) -> Option<i64> {
    let ns = i128::from(days) * i128::from(NS_PER_DAY)
        + i128::from(secs) * i128::from(NS_PER_SECOND)
        + i128::from(sub_ns)
        - i128::from(offset_ns);
    if ns <= i128::from(i64::MIN) || ns > i128::from(i64::MAX) {
        None
    } else {
        Some(ns as i64)
    }
}

/// Add whole days to a DATE. The stored bytes stay UTC-midnight ns; only
/// the day count changes (no time-of-day is ever introduced).
pub(crate) fn date_add_days(ns: i64, days: i64) -> Result<i64> {
    let out = i128::from(ns) + i128::from(days) * i128::from(NS_PER_DAY);
    let out = i64::try_from(out).map_err(|_| Error::Overflow("date out of range".into()))?;
    if out == i64::MIN {
        return Err(Error::Overflow("date out of range".into()));
    }
    Ok(out)
}

/// PostgreSQL `date - date` returns `integer`: the whole-day difference.
pub(crate) fn date_diff_days(a: i64, b: i64) -> Result<i64> {
    let days = (i128::from(a) - i128::from(b)) / i128::from(NS_PER_DAY);
    i64::try_from(days).map_err(|_| Error::Overflow("date difference overflowed".into()))
}

/// Days offset used by PostgreSQL's binary date format (2000-01-01 is day 0).
const PG_DATE_EPOCH_DAYS: i64 = 10_957;

/// Encode a DATE as PostgreSQL's 4-byte binary date (days since 2000-01-01).
pub(crate) fn date_to_pg_days(ns: i64) -> i32 {
    (ns.div_euclid(NS_PER_DAY) - PG_DATE_EPOCH_DAYS) as i32
}

/// Decode PostgreSQL's 4-byte binary date into UTC-midnight ns.
pub(crate) fn pg_days_to_date_ns(days: i32) -> Result<i64> {
    (i64::from(days) + PG_DATE_EPOCH_DAYS)
        .checked_mul(NS_PER_DAY)
        .filter(|ns| *ns != i64::MIN)
        .ok_or_else(|| Error::TypeError("date out of range".into()))
}

/// ISO-week bucket start (wall reading `v`, nanoseconds) on the
/// epoch-anchored Monday grid: `weeks` consecutive ISO weeks per
/// bucket, stepping from Monday 1969-12-29 (epoch day -3) for
/// `weeks > 1`. This is the one shared week-bucket helper: `SAMPLE
/// BY 1w`/`2w`/..., `date_trunc('week', ...)` (the `weeks = 1` case)
/// and the week-spelled bucket functions (`timestamp_floor('1w')`,
/// `xbar('1 week')`, `time_bucket('1 week')`) all floor through it,
/// so every week bucket agrees by construction. Origin-anchored
/// grids (`date_bin`) and anchor-relative grids (`FROM`-anchored or
/// `ALIGN TO FIRST OBSERVATION` SAMPLE BY) deliberately do not use
/// it. `weeks <= 0` degenerates to the day floor.
pub(crate) fn iso_week_bucket_start_i128(v: i128, weeks: i128) -> i128 {
    let day_ns = i128::from(NS_PER_DAY);
    let days = v.div_euclid(day_ns);
    if weeks <= 0 {
        return days * day_ns;
    }
    // Epoch day 0 (1970-01-01) was a Thursday: Monday = 3 with Mon=0.
    let monday = days - (days + 3).rem_euclid(7);
    let step_days = weeks.saturating_mul(7);
    let bucket_monday = -3 + (monday + 3).div_euclid(step_days) * step_days;
    bucket_monday * day_ns
}
