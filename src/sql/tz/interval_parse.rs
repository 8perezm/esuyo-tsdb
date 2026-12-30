use super::*;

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

    /// Negate every field. Saturating (#548): a field at `i64::MIN`
    /// negates to `i64::MAX` instead of panicking. Fallible paths
    /// (parsing, SQL arithmetic) use [`Self::checked_negated`] so the
    /// overflow becomes a clean error, as PostgreSQL reports.
    pub fn negated(self) -> PgInterval {
        PgInterval {
            months: self.months.saturating_neg(),
            days: self.days.saturating_neg(),
            ns: self.ns.saturating_neg(),
        }
    }

    /// Checked negation of every field: `None` when any field is
    /// `i64::MIN` (its negation is not representable).
    pub fn checked_negated(self) -> Option<PgInterval> {
        Some(PgInterval {
            months: self.months.checked_neg()?,
            days: self.days.checked_neg()?,
            ns: self.ns.checked_neg()?,
        })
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

    /// Subtract two intervals field-wise. Field-wise checked
    /// subtraction (not add-of-negation) matches PostgreSQL's
    /// `interval_pl/mi` and accepts e.g. `-5 - i64::MIN` per field
    /// where the negation itself would overflow (#548).
    pub fn checked_sub(self, o: PgInterval) -> Option<PgInterval> {
        Some(PgInterval {
            months: self.months.checked_sub(o.months)?,
            days: self.days.checked_sub(o.days)?,
            ns: self.ns.checked_sub(o.ns)?,
        })
    }

    /// Scale by a factor (PostgreSQL `interval * float8` /
    /// `interval / float8`): the fractional part of each field
    /// spills into the next smaller field (1 mon = 30 days,
    /// 1 day = 24 h) instead of being truncated or rounded away,
    /// and the time field rounds to the nearest microsecond, as in
    /// PG (whose time field is microsecond-resolution). Examples:
    /// `1 month * 0.5 = 15 days`, `1 day / 3 = 08:00:00`,
    /// `1 microsecond * 1.5 = 00:00:00.000002`. `None` on
    /// overflow/non-finite results.
    pub fn scale(self, factor: f64) -> Option<PgInterval> {
        if !factor.is_finite() {
            return None;
        }
        let fits = |x: f64| x.is_finite() && x.abs() < 9.0e18;
        // Months: integer part stays, fraction becomes days.
        let months_f = self.months as f64 * factor;
        if !fits(months_f) {
            return None;
        }
        let months = months_f.trunc();
        let days_f = self.days as f64 * factor + (months_f - months) * 30.0;
        if !fits(days_f) {
            return None;
        }
        let days = days_f.trunc();
        let ns_f = self.ns as f64 * factor + (days_f - days) * (NS_PER_DAY as f64);
        if !fits(ns_f) {
            return None;
        }
        // Round the time field to the nearest microsecond (PG).
        let ns = (ns_f / 1_000.0).round() * 1_000.0;
        if !fits(ns) {
            return None;
        }
        Some(PgInterval {
            months: months as i64,
            days: days as i64,
            ns: ns as i64,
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

    /// Canonical binary key bytes for internal index/grouping keys:
    /// the normalised total in nanoseconds (1 month = 30 days,
    /// 1 day = 24 hours, as in [`Self::total_ns_pg`]) as a big-endian
    /// i128. Style-independent by construction (never styled text)
    /// and aligned with PostgreSQL equality: equal keys iff the
    /// intervals compare equal (`1 mon` and `30 days` share a key,
    /// #282), even though their `(months, days, ns)` triples differ.
    pub fn canonical_key_bytes(self) -> [u8; 16] {
        self.total_ns_pg().to_be_bytes()
    }
}

/// Fractional-spill accumulator for interval parsing: calendar
/// fields accumulate as `f64` so fractional years/months/weeks/days
/// spill into smaller fields exactly as PostgreSQL does
/// (`1.5 days` = 1 day 12 h, `0.5 months` = 15 days).
#[derive(Default)]
struct IntervalAcc {
    pub(super) months: f64,
    pub(super) days: f64,
    pub(super) ns: i64,
}

fn spill_interval(acc: &IntervalAcc) -> Option<PgInterval> {
    let in_range = |x: f64| x.is_finite() && x.abs() < 9.0e18;
    if !in_range(acc.months) || !in_range(acc.days) {
        return None;
    }
    let months = acc.months.trunc();
    let days2 = acc.days + (acc.months - months) * 30.0;
    if !in_range(days2) {
        return None;
    }
    let days = days2.trunc();
    let ns_f = acc.ns as f64 + (days2 - days) * NS_PER_DAY as f64;
    if !in_range(ns_f) {
        return None;
    }
    Some(PgInterval {
        months: months as i64,
        days: days as i64,
        ns: ns_f.round() as i64,
    })
}

/// One ISO-8601 time field in nanoseconds, range-checked before the
/// float-to-int cast so a huge field is refused instead of saturating
/// the cast and wrapping into an accepted value (#528; mirrors the
/// bound `add_field` applies).
fn iso_ns(x: f64) -> Option<i64> {
    if !x.is_finite() || x.abs() >= 9.0e18 {
        return None;
    }
    Some(x.round() as i64)
}

/// ISO 8601 duration (`P1Y2M3DT4H5M6.789S`, `P1W`, optional leading
/// sign), as PostgreSQL accepts.
fn parse_iso8601(s: &str) -> Option<PgInterval> {
    let bytes = s.as_bytes();
    let mut i = 0usize;
    let mut sign = 1.0f64;
    if i < bytes.len() && (bytes[i] == b'-' || bytes[i] == b'+') {
        if bytes[i] == b'-' {
            sign = -1.0;
        }
        i += 1;
    }
    if i >= bytes.len() || bytes[i] != b'p' {
        return None;
    }
    i += 1;
    let mut acc = IntervalAcc::default();
    let mut in_time = false;
    let mut any = false;
    while i < bytes.len() {
        if bytes[i] == b't' {
            if in_time {
                return None;
            }
            in_time = true;
            i += 1;
            continue;
        }
        let start = i;
        let mut seen_dot = false;
        let mut seen_digit = false;
        while i < bytes.len() && (bytes[i].is_ascii_digit() || (bytes[i] == b'.' && !seen_dot)) {
            seen_dot = seen_dot || bytes[i] == b'.';
            seen_digit = seen_digit || bytes[i].is_ascii_digit();
            i += 1;
        }
        if !seen_digit || i >= bytes.len() {
            return None;
        }
        let v: f64 = s[start..i].parse().ok()?;
        let unit = bytes[i] as char;
        i += 1;
        let sv = sign * v;
        const SEC: f64 = 1_000_000_000.0;
        match (in_time, unit) {
            (false, 'y') => acc.months += sv * 12.0,
            (false, 'm') => acc.months += sv,
            (false, 'w') => acc.days += sv * 7.0,
            (false, 'd') => acc.days += sv,
            (true, 'h') => {
                acc.ns = acc.ns.checked_add(iso_ns(sv * 3600.0 * SEC)?)?;
            }
            (true, 'm') => {
                acc.ns = acc.ns.checked_add(iso_ns(sv * 60.0 * SEC)?)?;
            }
            (true, 's') => {
                acc.ns = acc.ns.checked_add(iso_ns(sv * SEC)?)?;
            }
            _ => return None,
        }
        any = true;
    }
    if !any {
        return None;
    }
    spill_interval(&acc)
}

/// SQL-standard year-month(-day) prefix of `s` (`1-2`, `-1-2`,
/// `1-2-3`): returns the interval and the byte length consumed.
/// A leading sign applies to every field, as in PostgreSQL
/// (`'-1-2'` = −1 year −2 mons).
fn parse_ymd_prefix(s: &str) -> Option<(PgInterval, usize)> {
    let token = s.split_whitespace().next()?;
    let (sign, body) = if let Some(rest) = token.strip_prefix('-') {
        (-1i64, rest)
    } else if let Some(rest) = token.strip_prefix('+') {
        (1i64, rest)
    } else {
        (1i64, token)
    };
    let parts: Vec<&str> = body.split('-').collect();
    if parts.len() != 2 && parts.len() != 3 {
        return None;
    }
    if !parts[0].bytes().all(|b| b.is_ascii_digit()) || parts[0].is_empty() {
        return None;
    }
    let years: i64 = parts[0].parse().ok()?;
    let months_part: i64 = parts[1].parse().ok()?;
    if !parts[1].bytes().all(|b| b.is_ascii_digit()) || parts[1].is_empty() {
        return None;
    }
    let days_part: i64 = if parts.len() == 3 {
        if !parts[2].bytes().all(|b| b.is_ascii_digit()) || parts[2].is_empty() {
            return None;
        }
        parts[2].parse().ok()?
    } else {
        0
    };
    Some((
        PgInterval {
            months: sign.checked_mul(years.checked_mul(12)?.checked_add(months_part)?)?,
            days: sign.checked_mul(days_part)?,
            ns: 0,
        },
        token.len(),
    ))
}

/// Does `s` contain an explicit `+`/`-` sign before a number
/// (used for sql_standard leading-sign distribution)?
fn rest_has_explicit_sign(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    let mut prev_was_space_or_start = true;
    while i < b.len() {
        let c = b[i];
        if (c == b'-' || c == b'+') && prev_was_space_or_start {
            let mut j = i + 1;
            while j < b.len() && (b[j] == b' ' || b[j] == b'\t') {
                j += 1;
            }
            if j < b.len() && (b[j].is_ascii_digit() || b[j] == b'.') {
                return true;
            }
        }
        prev_was_space_or_start = c.is_ascii_whitespace();
        i += 1;
    }
    false
}

/// Parse a PostgreSQL interval literal's text into a [`PgInterval`].
/// Accepts the forms clients send (`'1 year 2 months 3 days 04:05:06'`,
/// `'1 day -2 hours'`, `'60 seconds'`, `'01:30:00'`, `'1h30m'`,
/// fractional seconds and sub-second units, fractional calendar
/// units with spill (`'1.5 days'`), ISO 8601 durations, SQL-standard
/// `'1-2'` year-month forms, a leading `@` and a trailing `ago`).
pub fn parse_interval_full(text: &str) -> Option<PgInterval> {
    let lowered = text.trim().to_ascii_lowercase();
    if lowered.is_empty() {
        return None;
    }
    // PostgreSQL permits a leading '@' and a trailing 'ago', which
    // negates the whole interval.
    let stripped = lowered.trim_start_matches('@').trim();
    let (stripped, ago) = match stripped.strip_suffix(" ago") {
        Some(rest) => (rest.trim_end(), true),
        None => (stripped, false),
    };
    // `ago` negates the whole interval; a field at `i64::MIN` has
    // no representable negation, so the literal is refused (#548).
    let finish = |iv: PgInterval| if ago { iv.checked_negated() } else { Some(iv) };
    // ISO 8601 duration form.
    {
        let body = stripped
            .strip_prefix('-')
            .or_else(|| stripped.strip_prefix('+'))
            .unwrap_or(stripped);
        if body.starts_with('p') {
            return parse_iso8601(stripped).and_then(finish);
        }
    }
    // SQL-standard `Y-M[-D]` form (optionally followed by a time part).
    if let Some((ymd, consumed)) = parse_ymd_prefix(stripped) {
        let rest = stripped[consumed..].trim();
        if rest.is_empty() {
            return finish(ymd);
        }
        let mut tail = parse_interval_full(rest)?;
        // sql_standard distribution over the tail: a leading `-`
        // on the Y-M group negates an all-unsigned tail.
        let lead_neg = stripped.starts_with('-');
        if !ago
            && lead_neg
            && current_interval_style() == IntervalStyle::SqlStandard
            && !rest_has_explicit_sign(rest)
        {
            tail = tail.checked_negated()?;
        }
        return finish(PgInterval {
            months: ymd.months.checked_add(tail.months)?,
            days: ymd.days.checked_add(tail.days)?,
            ns: ymd.ns.checked_add(tail.ns)?,
        });
    }
    let lowered = stripped;
    // Clock form `[days ]HH:MM:SS[.fff]`. Signs are per-component
    // (SQL-standard input): `-3 -04:05:06` is -3 days and -04:05:06
    // (a whole-string sign must not be re-applied).
    if lowered.contains(':') && !lowered.contains(|c: char| c.is_ascii_alphabetic()) {
        let mut parts = lowered.split_whitespace();
        let first = parts.next()?;
        let mut second_present = false;
        let (days, clock) = match parts.next() {
            Some(second) => {
                if parts.next().is_some() {
                    return None;
                }
                second_present = true;
                (first.parse::<i64>().ok()?, second)
            }
            None => (0, first),
        };
        // Same magnitude bound `spill_interval` applies to days
        // parsed through the field loop: a bare `i64::MIN` day count
        // here used to reach `negated()` (the `ago` form and unary
        // minus) and panic (#548; PostgreSQL refuses the literal).
        if days <= -9_000_000_000_000_000_000 || days >= 9_000_000_000_000_000_000 {
            return None;
        }
        let clock_sign: i64 = if clock.starts_with('-') { -1 } else { 1 };
        let clock_body = clock.trim_start_matches(['-', '+']);
        let mut it = clock_body.split(':');
        let h: i64 = it.next()?.parse().ok()?;
        let m: i64 = it.next()?.parse().ok()?;
        // Seconds are optional (`12:34` is HH:MM).
        let sec_s = it.next().unwrap_or("0");
        if it.next().is_some() || !(0..60).contains(&m) || h < 0 {
            return None;
        }
        let (sec_i, frac_ns) = parse_sec_frac(sec_s)?;
        let ns_mag = h
            .checked_mul(3_600_000_000_000)?
            .checked_add(m.checked_mul(60_000_000_000)?)?
            .checked_add(sec_i.checked_mul(1_000_000_000)?.checked_add(frac_ns)?)?;
        // sql_standard distribution: `-3 4:05:06` negates the
        // unsigned clock field too.
        let negate_clock = current_interval_style() == IntervalStyle::SqlStandard
            && !ago
            && second_present
            && first.starts_with('-')
            && !clock.starts_with('-')
            && !clock.starts_with('+');
        return finish(PgInterval {
            months: 0,
            days,
            ns: if negate_clock {
                ns_mag.checked_neg()?
            } else {
                clock_sign.checked_mul(ns_mag)?
            },
        });
    }
    let bytes = lowered.as_bytes();
    let mut acc = IntervalAcc::default();
    let mut saw_any = false;
    let mut i = 0usize;
    // sql_standard input distribution (oracle-verified):
    // a leading `-` negates every later unsigned field, but only
    // when no later field carries an explicit sign. Track the
    // first field's explicit sign, any later explicit sign, and
    // the accumulated contribution of unsigned later fields.
    let mut field_idx = 0usize;
    let mut first_explicit_sign: Option<i64> = None;
    let mut later_explicit = false;
    let mut unsigned_months = 0.0f64;
    let mut unsigned_days = 0.0f64;
    // i128 (#528): unsigned contributions can be cancelled out of the
    // total by later explicit-negative fields and then repeated, so
    // their running sum is not bounded by the i64 total.
    let mut unsigned_ns = 0i128;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let explicit_sign = bytes[i] == b'-' || bytes[i] == b'+';
        let sign: i64 = if bytes[i] == b'-' {
            i += 1;
            -1
        } else if bytes[i] == b'+' {
            i += 1;
            1
        } else {
            1
        };
        if field_idx == 0 && explicit_sign {
            first_explicit_sign = Some(sign);
        } else if field_idx > 0 && explicit_sign {
            later_explicit = true;
        }
        let before = (acc.months, acc.days, acc.ns);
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
            let (sec_i, frac_ns) = parse_sec_frac(it.next().unwrap_or("0"))?;
            if it.next().is_some() || !(0..60).contains(&m) || sec_i >= 60 {
                return None;
            }
            let ns = h
                .checked_mul(3_600_000_000_000)?
                .checked_add(m.checked_mul(60_000_000_000)?)?
                .checked_add(sec_i.checked_mul(1_000_000_000)?.checked_add(frac_ns)?)?;
            acc.ns = acc.ns.checked_add(sign.checked_mul(ns)?)?;
            saw_any = true;
            if field_idx > 0 && !explicit_sign {
                unsigned_months += acc.months - before.0;
                unsigned_days += acc.days - before.1;
                unsigned_ns += i128::from(acc.ns) - i128::from(before.2);
            }
            field_idx += 1;
            continue;
        }
        if !add_field(&mut acc, sign, num_text, unit)? {
            return None;
        }
        saw_any = true;
        if field_idx > 0 && !explicit_sign {
            unsigned_months += acc.months - before.0;
            unsigned_days += acc.days - before.1;
            unsigned_ns += i128::from(acc.ns) - i128::from(before.2);
        }
        field_idx += 1;
    }
    if current_interval_style() == IntervalStyle::SqlStandard
        && !ago
        && first_explicit_sign == Some(-1)
        && !later_explicit
    {
        acc.months -= 2.0 * unsigned_months;
        acc.days -= 2.0 * unsigned_days;
        let adj = i128::from(acc.ns).checked_sub(unsigned_ns.checked_mul(2)?)?;
        acc.ns = i64::try_from(adj).ok()?;
    }
    if saw_any {
        spill_interval(&acc).and_then(finish)
    } else {
        None
    }
}

/// Whether `text` carries a numeric field at or beyond this
/// engine's `< 9e18` field bound (see [`spill_interval`]). Used only
/// to classify a failed parse: PostgreSQL 18.7 reports an
/// out-of-range interval field as `22015` ("interval field value
/// out of range"), while a merely malformed literal is `22007`
/// (#548). Digit runs are accumulated with saturation.
pub fn interval_text_overflows(text: &str) -> bool {
    let mut run: u64 = 0;
    for b in text.bytes() {
        if b.is_ascii_digit() {
            run = run.saturating_mul(10).saturating_add(u64::from(b - b'0'));
            if run >= 9_000_000_000_000_000_000 {
                return true;
            }
        } else {
            run = 0;
        }
    }
    false
}

/// The clean SQL error for a refused interval literal: out-of-range
/// fields get PostgreSQL's `22015` shape, everything else the
/// invalid-input-syntax `22007` shape (the wire mapping lives in
/// `pg/classify.rs`). Never a panic (#548).
pub fn interval_text_error(text: &str) -> Error {
    if interval_text_overflows(text) {
        Error::Overflow(format!("interval field value out of range: {text:?}"))
    } else {
        Error::TypeError(format!("invalid input syntax for type interval: {text:?}"))
    }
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

/// Add one `sign * number unit` field into `acc`. Calendar units
/// may be fractional; their fractions spill in
/// [`spill_interval`]. Returns `Some(false)` for an unrecognized
/// unit and `None` on overflow (caller refuses the whole literal).
fn add_field(acc: &mut IntervalAcc, sign: i64, num_text: &str, unit: &str) -> Option<bool> {
    const SEC: i64 = 1_000_000_000;
    let v: f64 = num_text.parse().ok()?;
    if !v.is_finite() {
        return None;
    }
    let sv = sign as f64 * v;
    let add_ns = |acc: &mut IntervalAcc, unit_ns: i64| -> Option<()> {
        let x = sv * unit_ns as f64;
        if !x.is_finite() || x.abs() >= 9.0e18 {
            return None;
        }
        acc.ns = acc.ns.checked_add(x.round() as i64)?;
        Some(())
    };
    match unit {
        "" => {
            // Bare number: seconds (PostgreSQL).
            add_ns(acc, SEC)?;
        }
        "y" | "yr" | "yrs" | "year" | "years" => acc.months += sv * 12.0,
        "decade" | "decades" => acc.months += sv * 120.0,
        "century" | "centuries" => acc.months += sv * 1200.0,
        "millennium" | "millennia" => acc.months += sv * 12000.0,
        "mon" | "mons" | "month" | "months" => acc.months += sv,
        "w" | "week" | "weeks" => acc.days += sv * 7.0,
        "d" | "day" | "days" => acc.days += sv,
        "h" | "hr" | "hrs" | "hour" | "hours" => add_ns(acc, 3_600 * SEC)?,
        "m" | "min" | "mins" | "minute" | "minutes" => add_ns(acc, 60 * SEC)?,
        "s" | "sec" | "secs" | "second" | "seconds" => add_ns(acc, SEC)?,
        "ms" | "millisecond" | "milliseconds" => add_ns(acc, 1_000_000)?,
        "us" | "µs" | "microsecond" | "microseconds" => add_ns(acc, 1_000)?,
        _ => return Some(false),
    }
    Some(true)
}
