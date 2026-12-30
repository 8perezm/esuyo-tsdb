use super::*;

/// Nanoseconds for a unit suffix, if supported.
fn unit_ns(unit: &str) -> Option<i64> {
    // A bare uppercase `M` is a MONTH in the reference dialect
    // (`SAMPLE BY 1M`), not a minute: calendar months have no fixed
    // nanosecond width, so refuse it instead of silently bucketing by
    // minute (sql-gap-219). Lowercase `m` stays minute.
    if unit == "M" {
        return None;
    }
    let u = unit.to_ascii_lowercase();
    Some(match u.as_str() {
        "us" => 1_000i64,
        "ms" => 1_000_000i64,
        "s" => 1_000_000_000i64,
        "m" => 60 * 1_000_000_000i64,
        "h" => 3_600 * 1_000_000_000i64,
        "d" => 86_400 * 1_000_000_000i64,
        "w" => 604_800 * 1_000_000_000i64,
        _ => return None,
    })
}

/// Parse one interval token's text (`<digits><unit>`).
fn parse_interval_token(text: &str) -> std::result::Result<i64, String> {
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (digits, unit) = text.split_at(split);
    if digits.is_empty() || unit.is_empty() {
        return Err(format!("invalid interval {text:?} (expected <n><unit>)"));
    }
    let n: i64 = digits
        .parse()
        .map_err(|_| format!("invalid interval {text:?} (expected <n><unit>)"))?;
    let mult = unit_ns(unit).ok_or_else(|| {
        format!("unsupported interval unit in {text:?} (supported: us, ms, s, m, h, d, w)")
    })?;
    n.checked_mul(mult)
        .ok_or_else(|| format!("interval {text:?} is too large"))
}

/// Parse an interval starting at token `i` (one or more compound parts
/// like `1m`, `500ms`, `1 m`, or `1m30s`). Returns `(ns, next_index)`.
pub(super) fn parse_interval(
    input: &str,
    toks: &[Tok],
    mut i: usize,
) -> std::result::Result<(i64, usize), Error> {
    let mut total: i64 = 0;
    let mut parts = 0usize;
    loop {
        let tok = toks.get(i).copied();
        match tok {
            Some(t) if t.kind == TokKind::Interval => {
                let text = tok_text(input, &t);
                let ns = parse_interval_token(text).map_err(Error::Parse)?;
                total = total
                    .checked_add(ns)
                    .ok_or_else(|| Error::Parse("interval is too large".to_string()))?;
                parts += 1;
                i += 1;
            }
            Some(t) if t.kind == TokKind::Number => {
                // Spaced form `<n> <unit>`.
                let unit_tok = toks.get(i + 1).copied();
                let is_unit = matches!(unit_tok, Some(u) if u.kind == TokKind::Word)
                    && unit_tok.is_some_and(|u| unit_ns(tok_text(input, &u)).is_some());
                if !is_unit {
                    break;
                }
                let text = tok_text(input, &t);
                let n: i64 = text
                    .parse()
                    .map_err(|_| Error::Parse(format!("invalid interval count {text:?}")))?;
                let unit = tok_text(input, &unit_tok.expect("unit token"));
                let mult = unit_ns(unit)
                    .ok_or_else(|| Error::Parse(format!("unsupported interval unit {unit:?}")))?;
                total = total
                    .checked_add(
                        n.checked_mul(mult)
                            .ok_or_else(|| Error::Parse("interval is too large".to_string()))?,
                    )
                    .ok_or_else(|| Error::Parse("interval is too large".to_string()))?;
                parts += 1;
                i += 2;
            }
            _ => break,
        }
    }
    if parts == 0 {
        return Err(Error::Parse(
            "expected a time interval like 1m, 500ms, 10s (supported units: us, ms, s, m, h, d, w)"
                .to_string(),
        ));
    }
    Ok((total, i))
}

/// Parse an `ALIGN TO CALENDAR WITH OFFSET` string: `[+-]HH:MM[:SS]`
/// with exactly two digits per field and hour at most 23 (the
/// reference dialect's `invalid offset` shape).
pub(super) fn parse_offset_ns(text: &str) -> std::result::Result<i64, Error> {
    let err = || Error::Parse(format!("invalid offset: {text:?} (expected 'hh:mm')"));
    let (sign, rest) = match text.strip_prefix('-') {
        Some(r) => (-1i64, r),
        None => (1i64, text.strip_prefix('+').unwrap_or(text)),
    };
    let parts: Vec<&str> = rest.split(':').collect();
    if parts.len() != 2 && parts.len() != 3 {
        return Err(err());
    }
    let mut fields = [0i64; 3];
    for (k, p) in parts.iter().enumerate() {
        if p.len() != 2 || !p.bytes().all(|b| b.is_ascii_digit()) {
            return Err(err());
        }
        fields[k] = p.parse().map_err(|_| err())?;
    }
    if fields[0] > 23 || fields[1] > 59 || fields[2] > 59 {
        return Err(err());
    }
    Ok(sign * (fields[0] * 3600 + fields[1] * 60 + fields[2]) * 1_000_000_000)
}

/// Parse the `SAMPLE BY` interval starting at token `i`: a bare
/// one-letter unit (`h`, `d`, `M`, `y`, `w`, ...), a single calendar
/// unit (`2M`, `3y`, `2w`), or the general fixed-width interval
/// (`30m`, `1m30s`, spaced `1 h`). Returns
/// `(interval_ns, calendar, next_index)`; `interval_ns` is 0 for
/// calendar units. Spaced calendar units (`1 M`) are refused, as in
/// the reference dialect.
pub(super) fn parse_sample_interval(
    input: &str,
    toks: &[Tok],
    i: usize,
) -> std::result::Result<(i64, Option<SampleCalendar>, usize), Error> {
    let tok = toks.get(i).copied();
    // Bare one-letter unit: `SAMPLE BY h` / `SAMPLE BY M` / ...
    if let Some(t) = tok {
        if t.kind == TokKind::Word {
            let text = tok_text(input, &t);
            let cal = match text {
                "M" => Some(SampleCalendar::Months(1)),
                "y" => Some(SampleCalendar::Years(1)),
                "w" => Some(SampleCalendar::Weeks(1)),
                _ => None,
            };
            let fixed = match text {
                "s" => Some(1_000_000_000i64),
                "m" => Some(60 * 1_000_000_000),
                "h" => Some(3_600 * 1_000_000_000),
                "d" => Some(86_400 * 1_000_000_000),
                _ => None,
            };
            if cal.is_some() || fixed.is_some() {
                return Ok((fixed.unwrap_or(0), cal, i + 1));
            }
            // Other words (incl. bare `ms`/`us`/`H`) fall through to
            // the fixed parser, which refuses them.
        }
    }
    // Single calendar-unit interval token: `2M`, `3y`, `2w`.
    if let Some(t) = tok {
        if t.kind == TokKind::Interval {
            let text = tok_text(input, &t);
            let split = text
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(text.len());
            let (digits, unit) = text.split_at(split);
            let cal = match unit {
                "M" => digits.parse::<i64>().ok().map(SampleCalendar::Months),
                "y" => digits.parse::<i64>().ok().map(SampleCalendar::Years),
                "w" => digits.parse::<i64>().ok().map(SampleCalendar::Weeks),
                _ => None,
            };
            if let Some(c) = cal {
                // A calendar unit cannot be compounded.
                let next = toks.get(i + 1).copied();
                let compounded = match next {
                    Some(nt) if nt.kind == TokKind::Interval => true,
                    Some(nt) if nt.kind == TokKind::Number => {
                        matches!(toks.get(i + 2).map(|u| u.kind), Some(TokKind::Word))
                    }
                    _ => false,
                };
                if compounded {
                    return Err(Error::Parse(
                        "calendar SAMPLE BY interval must be a single unit (e.g. 1M, 2y, 1w)"
                            .to_string(),
                    ));
                }
                return Ok((0, Some(c), i + 1));
            }
            if unit.bytes().any(|b| b.is_ascii_uppercase()) {
                return Err(Error::Parse(format!(
                    "unsupported interval unit in {text:?} (supported: us, ms, s, m, h, d, w, M, y)"
                )));
            }
        }
        // Spaced calendar unit (`1 M`): refused like the reference.
        if t.kind == TokKind::Number {
            if let Some(u) = toks.get(i + 1).copied() {
                if u.kind == TokKind::Word {
                    let unit = tok_text(input, &u);
                    if matches!(unit, "M" | "y" | "w") {
                        let text = tok_text(input, &t);
                        return Err(Error::Parse(format!(
                            "unsupported SAMPLE BY interval {text:?} {unit:?} (calendar units are written compactly, e.g. 1M, 1y, 1w)"
                        )));
                    }
                }
            }
        }
    }
    let (ns, next) = parse_interval(input, toks, i)?;
    Ok((ns, None, next))
}

/// Parse a `FROM '…' TO '…'` timestamp string at token `i` (an
/// optional `TIMESTAMP` keyword may precede the string). Returns
/// the naive wall-ns reading and the next token index.
pub(super) fn parse_sample_timestamp(
    input: &str,
    toks: &[Tok],
    mut i: usize,
    what: &str,
) -> std::result::Result<(i64, usize), Error> {
    if is_word(input, toks.get(i), "TIMESTAMP") {
        i += 1;
    }
    let tok = toks
        .get(i)
        .copied()
        .ok_or_else(|| Error::Parse(format!("SAMPLE BY {what} requires a timestamp string")))?;
    if tok.kind != TokKind::Str {
        return Err(Error::Parse(format!(
            "SAMPLE BY {what} requires a quoted timestamp string"
        )));
    }
    let text = unquote_string_token(tok_text(input, &tok));
    let ns = crate::sql::value::parse_timestamp_ns(&text)
        .map_err(|e| Error::Parse(format!("invalid SAMPLE BY {what} timestamp {text:?}: {e}")))?;
    Ok((ns, i + 1))
}

/// Rewrite `x BETWEEN SYMMETRIC a AND b` into PostgreSQL's documented
/// `CASE WHEN a <= b THEN x BETWEEN a AND b ELSE x BETWEEN b AND a END`
/// at the text level: sqlparser 0.64's `Between` node has no symmetric
/// flag and GenericDialect does not accept the keyword. The CASE form
/// matters for NULL bounds: a NULL `a <= b` condition takes the ELSE
/// branch, so `5 BETWEEN SYMMETRIC NULL AND 10` is `false`, not NULL
/// (the OR form would give NULL). Only a simple left-hand expression
/// (column, literal or parenthesised expression) is accepted; anything
/// wider is refused clearly.
/// Precision of an interval-IN literal start that carries no
/// `;duration` part: the half-open range is one unit of the
/// literal's own precision (a bare date is a whole day, `YYYY-MM`
/// a whole month, `YYYY` a whole year, a minute timestamp one
/// minute, and so on).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IntervalPrecision {
    Year,
    Month,
    Day,
    Minute,
    Second,
    /// Fractional-second digits given (width = 10^(9-k) ns).
    Frac(usize),
}

fn interval_in_days_in_month(year: i64, month: i64) -> i64 {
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

/// Add calendar years/months to a UTC timestamp, clamping the
/// day-of-month to the target month's length (31 Jan + 1M lands on
/// 28/29 Feb, 29 Feb + 1y on 28 Feb). Returns i128 so out-of-range
/// results clamp at the call site instead of wrapping.
fn add_calendar_ns(ns: i64, years: i64, months: i64) -> i128 {
    let (y, mo, d, h, mi, s, sub) = split_ns_pub(ns);
    let total: i128 =
        i128::from(y) * 12 + i128::from(mo) - 1 + i128::from(years) * 12 + i128::from(months);
    let ny = total.div_euclid(12);
    // #528: a calendar part near i64::MAX would wrap the `as i64` cast
    // below (and overflow inside `days_from_civil`). The true result is
    // far outside the i64-ns timestamp range, so saturate here and let
    // the call site clamp it, exactly as out-of-range results already do.
    if ny > 1_000_000_000 {
        return i128::MAX;
    }
    if ny < -1_000_000_000 {
        return i128::MIN;
    }
    let nmo = total.rem_euclid(12) + 1;
    let nd = i64::from(d).min(interval_in_days_in_month(ny as i64, nmo as i64));
    let days = days_from_civil(ny as i64, nmo as i64, nd);
    i128::from(days) * i128::from(NS_PER_DAY)
        + i128::from(h * 3600 + mi * 60 + s) * 1_000_000_000
        + i128::from(sub)
}

/// Precision of a full timestamp literal (already accepted by
/// [`parse_timestamp_ns`]), from its written shape.
fn interval_precision_of(s: &str) -> IntervalPrecision {
    let Some(sep) = s.find(['T', 't', ' ']) else {
        return IntervalPrecision::Day;
    };
    let time = s[sep + 1..].trim();
    if time.is_empty() {
        return IntervalPrecision::Day;
    }
    // Offset-only time (`+05`): midnight in that offset — day precision.
    if time.starts_with(['+', '-']) {
        return IntervalPrecision::Day;
    }
    let mut core = time;
    if core.ends_with(['Z', 'z']) {
        core = &core[..core.len() - 1];
    } else if let Some(pos) = core.find(['+', '-']) {
        core = &core[..pos];
    }
    if let Some(sp) = core.find(' ') {
        core = core[..sp].trim();
    }
    if let Some((_, frac)) = core.split_once('.') {
        let k = frac.bytes().take_while(|b| b.is_ascii_digit()).count();
        return IntervalPrecision::Frac(k.max(1));
    }
    match core.matches(':').count() {
        0 => IntervalPrecision::Day,
        1 => IntervalPrecision::Minute,
        _ => IntervalPrecision::Second,
    }
}

/// Parse the start part of an interval-IN literal: a year, a
/// year-month, or anything the shared timestamp parser accepts
/// (date, date-time with `T`/space separator, fractional seconds,
/// numeric offsets, trailing `Z`). Returns the start instant (UTC
/// ns) and the literal's precision. The offset APPLIES here: this
/// dialect range is defined over UTC instants, so the start is read
/// as timestamptz (`09:00+01:00` = 08:00 UTC), NOT as a plain
/// timestamp wall reading (#603 changed the plain parser to ignore
/// offsets; using it here silently shifted ranges — merge check
/// mg113, `sql_interval_in_257`).
fn parse_interval_start(s: &str) -> std::result::Result<(i64, IntervalPrecision), Error> {
    let bad_date = || {
        Error::Parse(format!(
            "Invalid date: {s:?} in interval literal (expected '<date>[;<interval>]')"
        ))
    };
    let all_digits = |a: &str| !a.is_empty() && a.bytes().all(|b| b.is_ascii_digit());
    let from_days128 = |days: i128| -> std::result::Result<i64, Error> {
        let ns = days * i128::from(NS_PER_DAY);
        if ns < i128::from(i64::MIN) || ns > i128::from(i64::MAX) {
            return Err(Error::Parse(format!(
                "timestamp out of range: {s:?} in interval literal"
            )));
        }
        Ok(ns as i64)
    };
    if s.len() == 4 && all_digits(s) {
        let y: i64 = s.parse().map_err(|_| bad_date())?;
        if !(1..=9999).contains(&y) {
            return Err(bad_date());
        }
        return Ok((
            from_days128(i128::from(days_from_civil(y, 1, 1)))?,
            IntervalPrecision::Year,
        ));
    }
    if s.len() == 7 && s.as_bytes()[4] == b'-' && all_digits(&s[..4]) && all_digits(&s[5..]) {
        let y: i64 = s[..4].parse().map_err(|_| bad_date())?;
        let m: i64 = s[5..].parse().map_err(|_| bad_date())?;
        crate::types::Date::new(y as u16, m as u8, 1).map_err(|_| bad_date())?;
        return Ok((
            from_days128(i128::from(days_from_civil(y, m, 1)))?,
            IntervalPrecision::Month,
        ));
    }
    let ns = crate::sql::value::parse_timestamp_ns_applying_offset(s).map_err(|_| bad_date())?;
    Ok((ns, interval_precision_of(s)))
}

struct IntervalDuration {
    neg: bool,
    years: i64,
    months: i64,
    fixed_ns: i128,
}

/// Parse a `;duration` body: one or more `<n><unit>` groups with
/// unit in `s m h d w M y` (case-sensitive; `M` is a calendar
/// month, `y` a calendar year), no spaces. Compound forms such as
/// `1h30m` are accepted. An optional leading sign negates the
/// whole duration. A magnitude that overflows is `Error::Overflow`
/// (#528), so the wire code is a range error (22008) as in
/// PostgreSQL, never a panic or a wrapped duration.
fn parse_interval_duration(s: &str, whole: &str) -> std::result::Result<IntervalDuration, Error> {
    let mut rest = s;
    let mut neg = false;
    if let Some(r) = rest.strip_prefix('-') {
        neg = true;
        rest = r;
    } else if let Some(r) = rest.strip_prefix('+') {
        rest = r;
    }
    let bad_format = || {
        Error::Parse(format!(
            "Invalid interval format: {whole:?} (expected '<date>[;<interval>]')"
        ))
    };
    if rest.is_empty() {
        return Err(bad_format());
    }
    let mut dur = IntervalDuration {
        neg,
        years: 0,
        months: 0,
        fixed_ns: 0,
    };
    let bytes = rest.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let num_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if num_start == i {
            let ch = rest[i..].chars().next().unwrap_or('?');
            return Err(Error::Parse(format!(
                "Expected number before unit '{ch}' in interval literal {whole:?}"
            )));
        }
        let n: i64 = rest[num_start..i]
            .parse()
            .map_err(|_| Error::Overflow(format!("interval literal {whole:?} is too large")))?;
        if i >= bytes.len() {
            return Err(bad_format());
        }
        let unit = rest[i..].chars().next().unwrap_or('?');
        i += unit.len_utf8();
        let mult: i128 = match unit {
            's' => 1_000_000_000,
            'm' => 60 * 1_000_000_000,
            'h' => 3_600 * 1_000_000_000i128,
            'd' => 86_400 * 1_000_000_000i128,
            'w' => 604_800 * 1_000_000_000i128,
            'M' => {
                dur.months = dur
                    .months
                    .checked_add(n)
                    .ok_or_else(|| Error::Overflow(format!("interval literal {whole:?} is too large")))?;
                continue;
            }
            'y' => {
                dur.years = dur
                    .years
                    .checked_add(n)
                    .ok_or_else(|| Error::Overflow(format!("interval literal {whole:?} is too large")))?;
                continue;
            }
            other => {
                return Err(Error::Parse(format!(
                    "Invalid duration unit: {other} in interval literal {whole:?} (supported units: s, m, h, d, w, M, y)"
                )))
            }
        };
        // #528: a compound duration can repeat a near-i64::MAX part
        // enough times to overflow i128; refuse it cleanly (as the
        // count and calendar parts above already do) instead of
        // panicking in debug builds or wrapping in release builds.
        let part = i128::from(n)
            .checked_mul(mult)
            .ok_or_else(|| Error::Overflow(format!("interval literal {whole:?} is too large")))?;
        dur.fixed_ns = dur
            .fixed_ns
            .checked_add(part)
            .ok_or_else(|| Error::Overflow(format!("interval literal {whole:?} is too large")))?;
    }
    Ok(dur)
}

/// Marker type name for the bare (unparenthesised) IN-string form
/// `<expr> [NOT] IN '<string>'` (issues #257, #275, #276): the
/// pre-parser rewrites the bare form to
/// `<expr> IN (__interval_in_257 '<string>')` so sqlparser yields a
/// distinct typed/prefixed literal node, and the planner recognises the
/// marker, deciding from the resolved left-hand type whether to
/// lower to the interval range (TIMESTAMP/TIMESTAMPTZ/DATE, #284) or
/// to ordinary single-string equality (every other type, as
/// reference engine B does). A user-written parenthesised list stays
/// an ordinary `IN` list.
pub(crate) const INTERVAL_IN_MARKER: &str = "__interval_in_257";

/// Parse an interval-IN literal `'<date>[;<interval>]'` into the
/// half-open range `[lo, hi)` of UTC nanoseconds it denotes.
/// Without `;<interval>` the range is one unit of the start
/// literal's precision; a trailing bare `;` is a zero-width range;
/// a negative duration yields an empty range.
pub(crate) fn parse_interval_literal(lit: &str) -> Result<(i64, i64)> {
    let s = lit.trim();
    if s.is_empty() {
        return Err(Error::Parse(
            "empty interval literal (expected '<date>[;<interval>]')".to_string(),
        ));
    }
    let mut parts = s.split(';');
    let start_part = parts.next().unwrap_or("");
    let dur_part = parts.next();
    if parts.next().is_some() {
        return Err(Error::Parse(format!(
            "Invalid interval format: {lit:?} (expected '<date>[;<interval>]')"
        )));
    }
    let (start_ns, prec) = parse_interval_start(start_part.trim())?;
    let end128: i128 = match dur_part {
        None => match prec {
            IntervalPrecision::Year => add_calendar_ns(start_ns, 1, 0),
            IntervalPrecision::Month => add_calendar_ns(start_ns, 0, 1),
            IntervalPrecision::Day => i128::from(start_ns) + i128::from(NS_PER_DAY),
            IntervalPrecision::Minute => i128::from(start_ns) + 60_000_000_000i128,
            IntervalPrecision::Second => i128::from(start_ns) + 1_000_000_000i128,
            IntervalPrecision::Frac(k) => {
                let shift = 9u32.saturating_sub(k as u32);
                i128::from(start_ns) + 10i128.pow(shift)
            }
        },
        Some(d) => {
            let d = d.trim();
            if d.is_empty() {
                i128::from(start_ns)
            } else {
                let dur = parse_interval_duration(d, lit)?;
                let sign: i64 = if dur.neg { -1 } else { 1 };
                // Partial starts (`2026-12`, `2026`) with a duration:
                // reference engine B widens the end by the start's own
                // precision unit minus one day (probed: '2026-12;1M'
                // ends 2027-01-31, '2026-12;1d' ends 2027-01-01,
                // '2026;1d' ends 2027-01-01). Full-date and datetimes
                // keep the plain start+duration end.
                let base: i128 = match prec {
                    IntervalPrecision::Year => {
                        add_calendar_ns(start_ns, 1, 0) - i128::from(NS_PER_DAY)
                    }
                    IntervalPrecision::Month => {
                        add_calendar_ns(start_ns, 0, 1) - i128::from(NS_PER_DAY)
                    }
                    _ => i128::from(start_ns),
                };
                // `base` is midnight-aligned in the partial cases, so
                // the calendar part can be re-added on its i64 form.
                let base_i64 = base.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
                let cal = add_calendar_ns(base_i64, sign * dur.years, sign * dur.months);
                // Saturating, never wrapping: both parts can be near
                // i128 bounds (the calendar part saturates above), and
                // the clamp to the i64 timestamp range below decides
                // the final end.
                cal.saturating_add(if dur.neg { -dur.fixed_ns } else { dur.fixed_ns })
            }
        }
    };
    let hi = end128.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
    Ok((start_ns, hi))
}
