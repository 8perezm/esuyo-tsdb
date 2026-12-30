use super::*;

/// Parse a timestamp string to ns since the epoch (UTC). Accepts
/// `YYYY-MM-DD`, `YYYY-MM-DD HH:MM:SS[.fraction]` and the `T` separator
/// variant, with an optional trailing `Z`.
/// Fast path for the canonical `YYYY-MM-DD[ T]HH:MM:SS[.frac][Z]`
/// shape (the COPY/INSERT ingest hot loop). Returns `None` for any
/// other shape; the caller falls back to the general parser.
pub(super) fn parse_timestamp_fast(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    if b.len() < 19 {
        return None;
    }
    let dig = |i: usize| -> Option<i64> {
        let c = *b.get(i)?;
        if c.is_ascii_digit() {
            Some((c - b'0') as i64)
        } else {
            None
        }
    };
    let num2 = |i: usize| -> Option<i64> { Some(dig(i)? * 10 + dig(i + 1)?) };
    if b[4] != b'-'
        || b[7] != b'-'
        || (b[10] != b' ' && b[10] != b'T' && b[10] != b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let year = dig(0)? * 1000 + dig(1)? * 100 + dig(2)? * 10 + dig(3)?;
    let month = num2(5)?;
    let day = num2(8)?;
    let hour = num2(11)?;
    let minute = num2(14)?;
    let second = num2(17)?;
    let mut sub_ns: i64 = 0;
    let mut idx = 19usize;
    if b.get(idx) == Some(&b'.') {
        idx += 1;
        let start = idx;
        let mut val: i64 = 0;
        let mut scale: i64 = 100_000_000;
        while let Some(c) = b.get(idx) {
            if !c.is_ascii_digit() {
                break;
            }
            if idx - start < 9 {
                val += ((c - b'0') as i64) * scale;
                scale /= 10;
            }
            idx += 1;
        }
        if idx == start || idx - start > 9 {
            return None;
        }
        sub_ns = val;
    }
    if idx < b.len() && !(b.len() - idx == 1 && (b[idx] == b'Z' || b[idx] == b'z')) {
        return None;
    }
    if !(0..24).contains(&hour) || !(0..60).contains(&minute) || !(0..60).contains(&second) {
        return None;
    }
    let days = days_from_civil_validated(year, month, day)?;
    // Out-of-range results fall through to the general parser, which
    // reports them as errors (never a saturated instant).
    timestamp_ns_from_parts(days, hour * 3600 + minute * 60 + second, sub_ns, 0)
}

/// Parse a `timestamp without time zone` value: PostgreSQL ignores
/// any zone designator (numeric offset, `Z`, `UTC`/`GMT`) in this
/// input function and stores the wall clock exactly as written
/// (#603). `parse_timestamp_ns_applying_offset` is the timestamptz
/// reading of the same text, where the offset converts to UTC.
pub(crate) fn parse_timestamp_ns(text: &str) -> Result<i64> {
    parse_timestamp_ns_inner(text, false)
}

/// [`parse_timestamp_ns`] with the explicit zone offset applied
/// (converted to UTC): the timestamptz reading.
pub(crate) fn parse_timestamp_ns_applying_offset(text: &str) -> Result<i64> {
    parse_timestamp_ns_inner(text, true)
}

fn parse_timestamp_ns_inner(text: &str, apply_offset: bool) -> Result<i64> {
    if let Some(ns) = parse_timestamp_fast(text.trim()) {
        return Ok(ns);
    }
    {
        // A date-only text glued to a numeric offset
        // (`2024-03-10+05:30`): PostgreSQL reads midnight as
        // written for `timestamp`, ignoring the offset, and
        // applies it for `timestamptz` (midnight at that offset =
        // 2024-03-09 18:30 UTC; PG 18.7-verified, #662). Mirror
        // `parse_date_attached_offset_ns`'s acceptance exactly (no
        // whitespace/`T`, offset body digits/colons only, whole
        // token parses); malformed shapes fall through to the
        // general parser and are refused there.
        let t = text.trim();
        if !t
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b == b'T' || b == b't')
        {
            if let Some(i) = t
                .bytes()
                .enumerate()
                .skip(1)
                .find(|(_, b)| *b == b'+')
                .map(|(i, _)| i)
            {
                let body = &t[i + 1..];
                if !body.is_empty() && body.bytes().all(|b| b.is_ascii_digit() || b == b':') {
                    if let Some(off) = parse_iso_offset_token_ns(&t[i..]) {
                        if let Ok(wall) = parse_timestamp_ns(&t[..i]) {
                            return Ok(if apply_offset { wall - off } else { wall });
                        }
                    }
                }
            }
        }
    }
    // Two PostgreSQL classes: malformed text is 22007 (via the
    // `invalid input syntax` message mapped in the wire layer);
    // well-formed text with impossible field values is 22008.
    let invalid = || Error::TypeError(format!("invalid input syntax for type timestamp: {text:?}"));
    let range = || Error::TypeError(format!("date/time field value out of range: {text:?}"));
    let text = text.trim();
    // PG supports BC dates (and years outside the i64-nanosecond
    // timestamp range); this engine's range is 1677-09-21..2262-04-11,
    // so refuse BC literals clearly as out of range (SQLSTATE 22008)
    // rather than reporting invalid syntax.
    let out_of_range = || {
        Error::TypeError(format!(
            "timestamp out of range: {text:?} (supported range is 1677-09-21 00:12:43.145224193 to 2262-04-11 23:47:16.854775807)"
        ))
    };
    // every BC suffix ends in C/c; skip the four probes otherwise.
    let bc_trimmed = if text.ends_with(['C', 'c']) {
        text.strip_suffix(" BC")
            .or_else(|| text.strip_suffix(" bc"))
            .or_else(|| text.strip_suffix(" Bc"))
            .or_else(|| text.strip_suffix(" bC"))
    } else {
        None
    };
    if bc_trimmed.is_some() {
        return Err(out_of_range());
    }
    let had_z_suffix = text.ends_with(['Z', 'z']);
    let mut text = text
        .strip_suffix('Z')
        .or_else(|| text.strip_suffix('z'))
        .unwrap_or(text);
    if had_z_suffix {
        // `Z` after a numeric offset (`12:00:00+05:30Z`) is malformed
        // input syntax in PostgreSQL, not a redundant designator:
        // refuse it instead of stripping the `Z` and accepting the
        // offset. A sign-less time field keeps the plain `Z` reading.
        let sep = match (text.find(['T', 't']), text.find(' ')) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        if sep.is_some_and(|p| text[p + 1..].bytes().any(|b| b == b'+' || b == b'-')) {
            return Err(invalid());
        }
    }
    // Trailing named UTC/GMT zone (e.g. `'2026-12-15 10:00 UTC'::timestamptz`):
    // UTC/GMT are fixed offset 0, so strip the name before parsing the wall
    // clock. Only an uppercase/mixed-case zone token is stripped.
    {
        let lower = text.to_ascii_lowercase();
        if let Some(stripped) = lower
            .strip_suffix(" utc")
            .or_else(|| lower.strip_suffix(" gmt"))
        {
            let cut = stripped.len();
            if text.len() >= cut + 4 {
                text = text[..cut].trim_end();
            }
        }
    }
    if text.is_empty() {
        return Err(invalid());
    }
    // Split date and optional time on 'T'/'t' (PostgreSQL accepts the
    // lowercase ISO separator) or the first space after the date,
    // whichever comes first: a 't' inside a later zone token is not
    // the separator.
    let t_pos = text.find(['T', 't']);
    let sp_pos = text.find(' ');
    let (date_part, time_part) = match (t_pos, sp_pos) {
        (Some(pos), _) if sp_pos.is_none_or(|sp| pos < sp) => {
            (&text[..pos], Some(&text[pos + 1..]))
        }
        (_, Some(pos)) => (&text[..pos], Some(text[pos + 1..].trim())),
        (Some(pos), None) => (&text[..pos], Some(&text[pos + 1..])),
        (None, None) => (text, None),
    };
    let mut date_fields = date_part.split('-');
    let year: i64 = date_fields
        .next()
        .and_then(|s| s.trim().parse().ok())
        .ok_or_else(invalid)?;
    let month: i64 = date_fields
        .next()
        .and_then(|s| s.trim().parse().ok())
        .ok_or_else(invalid)?;
    let day: i64 = date_fields
        .next()
        .and_then(|s| s.trim().parse().ok())
        .ok_or_else(invalid)?;
    if date_fields.next().is_some() || !(0..=9999).contains(&year) {
        return Err(invalid());
    }
    if year == 0 {
        return Err(out_of_range());
    }
    let date = Date::new(year as u16, month as u8, day as u8).map_err(|_| range())?;
    let days = days_from_civil(
        i64::from(date.year()),
        i64::from(date.month()),
        i64::from(date.day()),
    );
    let mut secs: i64 = 0;
    let mut sub_ns: i64 = 0;
    let mut offset_ns: i64 = 0;
    if let Some(time) = time_part {
        if time.is_empty() {
            return Err(invalid());
        }
        // Optional numeric timezone offset ±HH[:MM[:SS]] / ±HHMM / ±HH
        // (PG interval-style). Convert to UTC by subtracting the offset.
        let (time, offset_ns_inner) = {
            let mut found: Option<usize> = None;
            // A date with a bare numeric offset and no time-of-day
            // (`'2026-12-15 +00'::timestamptz`): the offset starts the time
            // field. Also accept the usual time+offset form.
            for (i, b) in time.bytes().enumerate() {
                if (b == b'+' || b == b'-') && (i > 0 || time.trim_start().starts_with(['+', '-']))
                {
                    found = Some(i);
                    break;
                }
            }
            match found {
                Some(pos) => {
                    let suffix = time[pos..].trim();
                    let sign: i64 = if suffix.starts_with('-') { -1 } else { 1 };
                    let body = &suffix[1..];
                    if body.is_empty() || !body.bytes().all(|b| b.is_ascii_digit() || b == b':') {
                        // A second sign (`++05:30`, `+-05:30`) or any
                        // other junk in the offset body is malformed
                        // input syntax, as PostgreSQL reports it --
                        // `i64::from_str` would otherwise accept a
                        // leading `+` on the first field.
                        return Err(invalid());
                    }
                    let parse_part =
                        |s: &str| -> Result<i64> { s.parse::<i64>().map_err(|_| invalid()) };
                    let (oh, om, os): (i64, i64, i64) = if body.contains(':') {
                        let mut it = body.split(':');
                        let h = parse_part(it.next().unwrap_or(""))?;
                        let m = match it.next() {
                            Some(s) => parse_part(s)?,
                            None => 0,
                        };
                        let s = match it.next() {
                            Some(x) => parse_part(x)?,
                            None => 0,
                        };
                        if it.next().is_some() {
                            return Err(invalid());
                        }
                        (h, m, s)
                    } else if body.len() == 4 {
                        (parse_part(&body[..2])?, parse_part(&body[2..])?, 0)
                    } else if body.len() <= 2 {
                        (parse_part(body)?, 0, 0)
                    } else {
                        return Err(invalid());
                    };
                    if !(0..24).contains(&oh) || !(0..60).contains(&om) || !(0..60).contains(&os) {
                        return Err(range());
                    }
                    let off = sign
                        .saturating_mul(
                            oh.saturating_mul(3600)
                                .saturating_add(om.saturating_mul(60))
                                .saturating_add(os),
                        )
                        .saturating_mul(NS_PER_SECOND);
                    (&time[..pos], off)
                }
                None => (time, 0),
            }
        };
        offset_ns = offset_ns_inner;
        // Offset-only time part (`+00`): midnight in that offset
        // (midnight as written when the offset is ignored).
        if time.trim().is_empty() {
            let applied = if apply_offset { offset_ns } else { 0 };
            return timestamp_ns_from_parts(days, 0, 0, applied).ok_or_else(|| {
                Error::TypeError(format!(
                    "timestamp out of range: {text:?} (supported range is 1677-09-21 to 2262-04-11)"
                ))
            });
        }
        let mut fields = time.split(':');
        let hour: i64 = fields
            .next()
            .and_then(|s| s.trim().parse().ok())
            .ok_or_else(invalid)?;
        let minute: i64 = fields
            .next()
            .and_then(|s| s.trim().parse().ok())
            .ok_or_else(invalid)?;
        let second_field = fields.next().unwrap_or("0");
        if fields.next().is_some() {
            return Err(invalid());
        }
        let (second_str, frac_str) = match second_field.trim().split_once('.') {
            Some((s, f)) => (s, Some(f)),
            None => (second_field.trim(), None),
        };
        let second: i64 = second_str.parse().map_err(|_| invalid())?;
        secs = hour * 3600 + minute * 60 + second;
        if let Some(frac) = frac_str {
            if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid());
            }
            let mut digits = String::with_capacity(9);
            for b in frac.bytes().take(9) {
                digits.push(char::from(b));
            }
            while digits.len() < 9 {
                digits.push('0');
            }
            sub_ns = digits.parse().map_err(|_| invalid())?;
        }
        // Field ranges follow PostgreSQL's timestamp input: hour
        // 24 is accepted only as exactly 24:00:00 (second field
        // rounding to zero microseconds, as in make_timestamp),
        // and a second field of 60 (after that rounding) carries
        // into the next minute. The fast paths above decline these
        // shapes and land here, so the hot path is unchanged.
        let sec_us =
            second.saturating_mul(1_000_000) + (sub_ns as f64 / 1000.0).round_ties_even() as i64;
        if !(0..=24).contains(&hour)
            || !(0..60).contains(&minute)
            || !(0..=60_000_000).contains(&sec_us)
            || (hour == 24 && (minute != 0 || sec_us != 0))
        {
            return Err(range());
        }
    }
    // PostgreSQL validates the offset's syntax/range above but, for
    // `timestamp without time zone`, discards it: the stored value
    // is the wall clock as written (#603).
    let applied_offset = if apply_offset { offset_ns } else { 0 };
    timestamp_ns_from_parts(days, secs, sub_ns, applied_offset).ok_or_else(|| {
        Error::TypeError(format!(
            "timestamp out of range: {text:?} (supported range is 1677-09-21 00:12:43.145224193 to 2262-04-11 23:47:16.854775807)"
        ))
    })
}

/// Format timestamp `ns` the PostgreSQL way: `YYYY-MM-DD HH:MM:SS`
/// plus a fractional part only when needed (trailing zeros trimmed,
/// at most 6 digits — PostgreSQL timestamps are microsecond
/// precision; sub-microsecond digits are truncated).
pub(crate) fn format_timestamp_ns(ns: i64) -> String {
    format_timestamp_ns_precision(ns, 6)
}

/// Format a timestamp with an explicit maximum number of fractional
/// digits (6 or 9). Trailing zeros are trimmed and the fractional
/// part dropped when zero, matching PostgreSQL's text output; a
/// request for 9 digits is the opt-in session setting so tick data
/// can be exported without losing sub-microsecond precision (only
/// zero digits are ever dropped there). Truncation beyond `digits`
/// only ever happens by explicit request here — the caller picks
/// `digits`, the stored `i64` nanoseconds are intact.
pub(crate) fn format_timestamp_ns_precision(ns: i64, digits: usize) -> String {
    let mut out = String::with_capacity(32);
    let _ = write_timestamp_ns_precision(ns, digits, &mut out);
    out
}

/// Same bytes as [`format_timestamp_ns_precision`], written straight into
/// any `fmt::Write` (the columnar COPY encoder's shared byte buffer).
pub(crate) fn write_timestamp_ns_precision<W: std::fmt::Write + ?Sized>(
    ns: i64,
    digits: usize,
    w: &mut W,
) -> std::fmt::Result {
    let (year, month, day, hour, minute, second, sub) = split_ns(ns);
    write!(
        w,
        "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}"
    )?;
    if digits > 0 {
        // `sub` is nanoseconds within the second (0..1e9).
        let frac9 = format!("{sub:09}");
        let take = digits.min(9);
        let frac = frac9[..take].trim_end_matches('0');
        if !frac.is_empty() {
            write!(w, ".{frac}")?;
        }
    }
    Ok(())
}

/// Format a DATE (UTC-midnight ns) as `YYYY-MM-DD`, PostgreSQL's date
/// output form (no time-of-day, no fractional seconds).
pub(crate) fn format_date_ns(ns: i64) -> String {
    let (year, month, day) = civil_from_days(ns.div_euclid(NS_PER_DAY));
    format!("{year:04}-{month:02}-{day:02}")
}

/// Parse a DATE from text. PostgreSQL accepts a timestamp string in a
/// date context and takes its calendar day, so reuse the timestamp
/// parser and truncate to midnight.
pub(crate) fn parse_date_ns(text: &str) -> Result<i64> {
    // Reuse the timestamp parser for acceptance, but PostgreSQL
    // names the target type (`date`, 22007) in syntax errors on a
    // date cast; out-of-range fields keep the 22008 wording.
    parse_timestamp_ns(text)
        .map(start_of_day_ns)
        .map_err(|e| match e {
            Error::TypeError(m) if m.starts_with("invalid input syntax for type timestamp") => {
                Error::TypeError(m.replace("type timestamp", "type date"))
            }
            other => other,
        })
}

/// Split `ns` into civil components, exposed for the calendar
/// helpers in `tz`.
pub(crate) fn split_ns_pub(ns: i64) -> (i64, u32, u32, i64, i64, i64, i64) {
    split_ns(ns)
}

/// Format a TIME (ns since midnight) as `HH:MM:SS.ffffff`.
pub(crate) fn format_time_ns(ns: i64) -> String {
    format_time_ns_precision(ns, 6)
}

/// [`format_time_ns`] with an explicit fractional-digit count.
/// Trailing zeros are trimmed (and the fraction dropped when zero),
/// as in PostgreSQL's `time` output.
pub(crate) fn format_time_ns_precision(ns_in: i64, digits: usize) -> String {
    // PostgreSQL keeps the parsed value 24:00:00 distinct (it is the
    // maximum TIME); only arithmetic wraps it. Preserve exactly-24h.
    let ns = if ns_in == NS_PER_DAY {
        ns_in
    } else {
        ns_in.rem_euclid(NS_PER_DAY)
    };
    let secs = ns / NS_PER_SECOND;
    let sub = ns % NS_PER_SECOND;
    let mut out = format!(
        "{:02}:{:02}:{:02}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    );
    if digits > 0 {
        let frac9 = format!("{sub:09}");
        let take = digits.min(9);
        let frac = frac9[..take].trim_end_matches('0');
        if !frac.is_empty() {
            out.push('.');
            out.push_str(frac);
        }
    }
    out
}

/// Parse a TIME literal to ns since midnight. Accepts `HH:MM`,
/// `HH:MM:SS[.frac]`, a trailing `am`/`pm`, an optional date prefix
/// (`YYYY-MM-DD HH:MM...`, taking the time part, as PostgreSQL
/// does), and an ignored numeric offset suffix (`timetz` input is
/// treated as plain `time` — documented deviation).
pub(crate) fn parse_time_ns(text: &str) -> Result<i64> {
    let invalid = || Error::TypeError(format!("invalid input syntax for type time: {text:?}"));
    let range = || Error::TypeError(format!("date/time field value out of range: {text:?}"));
    let mut s = text.trim();
    if s.is_empty() {
        return Err(invalid());
    }
    // Datetime text: keep the part after the date separator.
    // (Only uppercase `T` here, as before: PostgreSQL rejects a
    // `T`/`t` separator in TIME input altogether, so the lowercase
    // extension for timestamps does not apply to this parser.)
    if let Some(pos) = s.find('T') {
        if s[..pos].contains('-') {
            s = &s[pos + 1..];
        }
    } else if s.len() > 10 && s.as_bytes().get(10) == Some(&b' ') && s[..10].contains('-') {
        s = s[11..].trim();
    }
    // am/pm suffix.
    let lower = s.to_ascii_lowercase();
    let (s, pm) = if let Some(stripped) = lower.strip_suffix("pm") {
        (stripped.trim_end(), true)
    } else if let Some(stripped) = lower.strip_suffix("am") {
        (stripped.trim_end(), false)
    } else {
        (s, false)
    };
    let has_ampm = lower.ends_with("pm") || lower.ends_with("am");
    // Strip an ignored numeric offset suffix (timetz-style input).
    let s = {
        let mut cut: Option<usize> = None;
        for (i, b) in s.bytes().enumerate() {
            if (b == b'+' || b == b'-') && i > 0 {
                cut = Some(i);
                break;
            }
        }
        match cut {
            Some(pos) => s[..pos].trim_end(),
            None => s,
        }
    };
    let mut fields = s.split(':');
    let hour_raw: i64 = fields
        .next()
        .ok_or_else(invalid)?
        .trim()
        .parse()
        .map_err(|_| invalid())?;
    let minute: i64 = match fields.next() {
        Some(f) => f.trim().parse().map_err(|_| invalid())?,
        None => return Err(invalid()),
    };
    let second_field = fields.next().unwrap_or("0");
    if fields.next().is_some() {
        return Err(invalid());
    }
    if !(0..60).contains(&minute) {
        return Err(range());
    }
    let (sec_s, frac_s) = match second_field.trim().split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (second_field.trim(), None),
    };
    let second: i64 = sec_s.parse().map_err(|_| invalid())?;
    if !(0..60).contains(&second) {
        return Err(range());
    }
    let mut hour = hour_raw;
    if has_ampm {
        if !(1..=12).contains(&hour) {
            return Err(range());
        }
        if pm && hour != 12 {
            hour += 12;
        } else if !pm && hour == 12 {
            hour = 0;
        }
    } else if !(0..24).contains(&hour) {
        // PostgreSQL accepts 24:00:00 as a distinct parsed value
        // (the maximum TIME); it is not wrapped here — only
        // arithmetic wraps. Keep hour = 24 so the stored value is
        // exactly NS_PER_DAY.
        if !(hour == 24
            && minute == 0
            && second == 0
            && frac_s.is_none_or(|f| f.bytes().all(|b| b == b'0')))
        {
            return Err(range());
        }
    }
    let mut sub_ns: i64 = 0;
    if let Some(frac) = frac_s {
        if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid());
        }
        let mut scale: i64 = 100_000_000;
        for b in frac.bytes().take(9) {
            sub_ns += i64::from(b - b'0') * scale;
            scale /= 10;
        }
    }
    Ok((hour * 3600 + minute * 60 + second) * NS_PER_SECOND + sub_ns)
}

/// Format a TIMESTAMPTZ instant in `zone` the PostgreSQL way:
/// `YYYY-MM-DD HH:MM:SS.ffffff±HH[:MM[:SS]]`.
pub(crate) fn format_timestamptz_ns(ns: i64, zone: crate::sql::tz::Zone) -> String {
    format_timestamptz_ns_precision(ns, zone, 6)
}

/// Format an exact i128 wall reading the way
/// [`format_timestamp_ns_precision`] formats an in-range one. Only
/// the range-edge window (within one zone offset of either end)
/// produces a wall reading outside the `i64` instant range; the
/// civil date still fits an `i64` day count there, so the split is
/// exact. The fractional part follows the same rule (trailing
/// zeros trimmed, at most `digits` digits).
fn format_wall128_precision(wall128: i128, digits: usize) -> String {
    let days = wall128.div_euclid(i128::from(NS_PER_DAY)) as i64;
    let rem = wall128.rem_euclid(i128::from(NS_PER_DAY)) as i64;
    let (year, month, day) = civil_from_days(days);
    let secs = rem / NS_PER_SECOND;
    let sub = rem % NS_PER_SECOND;
    let mut out = format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    );
    if digits > 0 {
        let frac9 = format!("{sub:09}");
        let take = digits.min(9);
        let frac = frac9[..take].trim_end_matches('0');
        if !frac.is_empty() {
            out.push_str(&format!(".{frac}"));
        }
    }
    out
}

/// Format a TIMESTAMPTZ instant's exact wall reading in `zone`
/// (saturating only where the i128 form is not used, i.e. never on
/// the display paths): the in-range reading takes the plain
/// formatter, an edge reading falls outside the `i64` instant
/// range and is formatted exactly instead of clamped onto the
/// range end.
fn format_timestamptz_wall(ns: i64, zone: &crate::sql::tz::Zone, digits: usize) -> String {
    let off = zone.offset_at(ns);
    let wall128 = i128::from(ns) + i128::from(off) * 1_000_000_000;
    match i64::try_from(wall128) {
        Ok(wall) => format_timestamp_ns_precision(wall, digits),
        Err(_) => format_wall128_precision(wall128, digits),
    }
}

/// [`format_timestamptz_ns`] with an explicit fractional-digit count.
pub(crate) fn format_timestamptz_ns_precision(
    ns: i64,
    zone: crate::sql::tz::Zone,
    digits: usize,
) -> String {
    let base = format_timestamptz_wall(ns, &zone, digits);
    format!(
        "{base}{}",
        crate::sql::tz::format_offset(zone.offset_at(ns))
    )
}

/// Trim a `.ffffff` fractional suffix the PostgreSQL JSON-way: trailing
/// zeros removed, and the suffix dropped entirely when zero.
fn trim_fraction(base: &str) -> String {
    if let Some((head, frac)) = base.split_once('.') {
        let trimmed = frac.trim_end_matches('0');
        if trimmed.is_empty() {
            return head.to_string();
        }
        return format!("{head}.{trimmed}");
    }
    base.to_string()
}

/// PostgreSQL JSON/ISO rendering of a plain timestamp:
/// `YYYY-MM-DDTHH:MM:SS[.fraction]`.
pub(crate) fn format_timestamp_iso(ns: i64) -> String {
    let base = format_timestamp_ns_precision(ns, 6);
    trim_fraction(&base).replacen(' ', "T", 1)
}

/// PostgreSQL JSON rendering of a `TIME`: `HH:MM:SS[.fraction]`.
pub(crate) fn format_time_iso(ns: i64) -> String {
    trim_fraction(&format_time_ns(ns))
}

/// PostgreSQL JSON rendering of a `TIMESTAMPTZ` instant in `zone`:
/// `YYYY-MM-DDTHH:MM:SS[.fraction]±HH:MM[:SS]` — always a colon-form
/// offset, as `to_json`/`to_jsonb`/`row_to_json` produce.
pub(crate) fn format_timestamptz_iso(ns: i64, zone: crate::sql::tz::Zone) -> String {
    let wall128 = zone.utc_to_wall128(ns);
    let mut out = match i64::try_from(wall128) {
        Ok(wall) => format_timestamp_iso(wall),
        Err(_) => trim_fraction(&format_wall128_precision(wall128, 6)).replacen(' ', "T", 1),
    };
    let off = crate::sql::tz::format_offset(zone.offset_at(ns));
    if off.len() == 3 {
        // `+HH` -> `+HH:00` (JSON always carries minutes).
        out.push_str(&off);
        out.push_str(":00");
    } else {
        out.push_str(&off);
    }
    out
}

/// Whether a timestamp text carries an explicit zone designator
/// (trailing `Z` or a numeric offset after the time part).
pub(crate) fn text_has_zone_offset(text: &str) -> bool {
    let t = text.trim();
    if t.ends_with(['Z', 'z']) {
        return true;
    }
    // Named fixed zones accepted by PostgreSQL timestamp input.
    let lower = t.to_ascii_lowercase();
    if lower.ends_with(" utc") || lower.ends_with(" gmt") {
        return true;
    }
    // Offset sign must appear after the time separator (`T`, `t` or
    // space, whichever comes first; or start the time field, as in
    // `'2026-12-15 +00'`).
    let sep = match (t.find(['T', 't']), t.find(' ')) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };
    let Some(start) = sep.map(|p| p + 1) else {
        // No date/time separator: a date-only string (`YYYY-MM-DD`,
        // whose hyphens are field separators, not signs) carries no
        // offset designator and reads in the session zone, as
        // PostgreSQL does. A `+` offset glued straight onto the
        // date is handled by the caller before this classifier is
        // consulted for the wall-time route.
        return false;
    };
    let rest = &t[start..];
    rest.bytes().any(|b| b == b'+' || b == b'-')
}

/// Parse a spaced numeric offset token from a timestamptz literal
/// (`+05:30`, `-0500`, `+05`) as written (ISO-east, literal
/// rule) into nanoseconds. `None` when not that shape.
pub(super) fn parse_iso_offset_token_ns(tok: &str) -> Option<i64> {
    let (sign, body) = match tok.strip_prefix('-') {
        Some(r) => (-1i64, r),
        None => (1i64, tok.strip_prefix('+')?),
    };
    if body.is_empty() {
        return None;
    }
    let (h, m, sec): (i64, i64, i64) = if body.contains(':') {
        let mut it = body.split(':');
        let h: i64 = it.next()?.parse().ok()?;
        let m: i64 = it.next()?.parse().ok()?;
        let sec: i64 = match it.next() {
            Some(x) => x.parse().ok()?,
            None => 0,
        };
        if it.next().is_some() {
            return None;
        }
        (h, m, sec)
    } else if body.len() == 4 && body.bytes().all(|b| b.is_ascii_digit()) {
        (body[..2].parse().ok()?, body[2..].parse().ok()?, 0)
    } else if body.len() <= 2 && body.bytes().all(|b| b.is_ascii_digit()) {
        (body.parse().ok()?, 0, 0)
    } else {
        return None;
    };
    if !(0..24).contains(&h) || !(0..60).contains(&m) || !(0..60).contains(&sec) {
        return None;
    }
    Some(sign * (h * 3600 + m * 60 + sec) * NS_PER_SECOND)
}

/// Parse a TIMESTAMPTZ literal: with an explicit offset/`Z` the
/// instant is direct; without one the wall time is read in `zone`
/// (PostgreSQL session-zone rule), with PostgreSQL DST resolution
/// (second occurrence in an overlap).
///
/// A *spaced* trailing token is a zone designator:
/// numeric tokens stay ISO-east as written (`00:00:00 +05:30`),
/// while named tokens are zone names with POSIX signs
/// (`00:00:00 UTC+3` is UTC−03, `00:00:00 America/New_York` reads
/// the wall time in that zone). Attached numeric offsets keep the
/// existing east reading via [`parse_timestamp_ns_applying_offset`].
/// single-pass attached-offset classifier for the
/// fast path. Returns true exactly when the condition held:
/// `text_has_zone_offset(trimmed)` and the last whitespace token
/// is not a standalone `+`/`-` designator or `Z`/`z`. One forward
/// byte pass collects first-`T`, first-` `, last-whitespace and
/// sign-after-time-start — the facts `text_has_zone_offset` and
/// the `rfind` token probe derived from separate scans.
/// Non-ASCII text keeps the two-scan logic verbatim
/// (unicode whitespace handling); equivalence of the ASCII pass
/// is pinned by the 200k-case differential fuzz in `mod tests`.
fn attached_offset_fast(text: &str) -> bool {
    let trimmed = text.trim();
    if !trimmed.is_ascii() {
        if !text_has_zone_offset(trimmed) {
            return false;
        }
        return match trimmed.rfind(|c: char| c.is_whitespace()) {
            Some(sp) => {
                let tok = trimmed[sp..].trim_start();
                !(tok.starts_with(['+', '-'])
                    || tok.eq_ignore_ascii_case("z")
                    || tok.chars().next().is_some_and(|c| c.is_alphabetic()))
            }
            None => true,
        };
    }
    let b = trimmed.as_bytes();
    let ends_z = matches!(b.last(), Some(b'Z' | b'z'));
    let mut first_t: Option<usize> = None;
    let mut first_space: Option<usize> = None;
    let mut last_ws: Option<usize> = None;
    for (i, &c) in b.iter().enumerate() {
        match c {
            b'T' | b't' => {
                if first_t.is_none() {
                    first_t = Some(i);
                }
            }
            b' ' => {
                if first_space.is_none() {
                    first_space = Some(i);
                }
                last_ws = Some(i);
            }
            b'\t' | b'\n' | 0x0b | 0x0c | b'\r' => {
                last_ws = Some(i);
            }
            _ => {}
        }
    }
    // Mirror `text_has_zone_offset`: with no `T`/`t`/space separator
    // there is no time field, so a sign in the date fields (the
    // hyphens of `YYYY-MM-DD`) is not an offset sign. The separator
    // is whichever of `T`/`t` and space comes first.
    let time_start = match (first_t, first_space) {
        (Some(a), Some(b)) => Some(a.min(b) + 1),
        (Some(p), None) => Some(p + 1),
        (None, Some(p)) => Some(p + 1),
        (None, None) => None,
    };
    let has_sign = match time_start {
        Some(start) => b
            .iter()
            .enumerate()
            .any(|(i, &c)| i > start && (c == b'+' || c == b'-')),
        None => false,
    };
    if !(ends_z || has_sign) {
        return false;
    }
    match last_ws {
        None => true,
        Some(sp) => {
            let tok = &b[sp + 1..];
            // An alphabetic last token is a named zone designator
            // (`... PST`, `... UTC+3`, `... America/New_York`): the
            // spaced-token scan below reads it (POSIX signs inside
            // the name included), the direct wall parse cannot.
            !(tok.first().is_some_and(|c| c.is_ascii_alphabetic())
                || tok.first() == Some(&b'+')
                || tok.first() == Some(&b'-')
                || tok.eq_ignore_ascii_case(b"z"))
        }
    }
}

/// fast path for the dominant timestamptz text shape
/// `YYYY-MM-DD[ T]HH:MM:SS[.frac][Z|z|±HH[:MM[:SS]]|±HHMM]` and
/// the offset-less form (read in `zone`): one pass over the bytes,
/// zero allocation, returning `None` for ANY deviation so the
/// caller falls through to the full parser below (which then
/// reproduces results and errors byte-identically for every
/// other shape, including all error cases). Accepted ranges
/// mirror the general parser's (hour<24, min/sec<60, offset
/// h<24 m/s<60, leap-aware day validation, year != 0); anything
/// outside them is a `None`, never a converted instant.
pub(super) fn parse_timestamptz_fast(text: &str, zone: &crate::sql::tz::Zone) -> Option<i64> {
    if !text.is_ascii() {
        return None;
    }
    let b = text.as_bytes();
    let mut lo = 0usize;
    let mut hi = b.len();
    while lo < hi && matches!(b[lo], b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r') {
        lo += 1;
    }
    while hi > lo && matches!(b[hi - 1], b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r') {
        hi -= 1;
    }
    let b = &b[lo..hi];
    if b.len() < 19 {
        return None;
    }
    let dig = |i: usize| -> Option<i64> {
        let c = *b.get(i)?;
        if c.is_ascii_digit() {
            Some((c - b'0') as i64)
        } else {
            None
        }
    };
    let num2 = |i: usize| -> Option<i64> { Some(dig(i)? * 10 + dig(i + 1)?) };
    if b[4] != b'-'
        || b[7] != b'-'
        || (b[10] != b' ' && b[10] != b'T' && b[10] != b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let year = dig(0)? * 1000 + dig(1)? * 100 + dig(2)? * 10 + dig(3)?;
    if year == 0 {
        return None;
    }
    let month = num2(5)?;
    let day = num2(8)?;
    let hour = num2(11)?;
    let minute = num2(14)?;
    let second = num2(17)?;
    if !(0..24).contains(&hour) || !(0..60).contains(&minute) || !(0..60).contains(&second) {
        return None;
    }
    let mut sub_ns: i64 = 0;
    let mut idx = 19usize;
    if b.get(idx) == Some(&b'.') {
        idx += 1;
        let start = idx;
        let mut val: i64 = 0;
        let mut scale: i64 = 100_000_000;
        while let Some(c) = b.get(idx) {
            if !c.is_ascii_digit() {
                break;
            }
            if idx - start < 9 {
                val += ((c - b'0') as i64) * scale;
                scale /= 10;
            }
            idx += 1;
        }
        if idx == start || idx - start > 9 {
            return None;
        }
        sub_ns = val;
    }
    let days = days_from_civil_validated(year, month, day)?;
    let secs = hour * 3600 + minute * 60 + second;
    if idx == b.len() {
        // Offset-less: wall time read in the session zone.
        let wall = timestamp_ns_from_parts(days, secs, sub_ns, 0)?;
        return Some(zone.wall_to_utc(wall));
    }
    match b[idx] {
        b'Z' | b'z' => {
            if idx + 1 == b.len() {
                timestamp_ns_from_parts(days, secs, sub_ns, 0)
            } else {
                None
            }
        }
        b'+' | b'-' => {
            let sign: i64 = if b[idx] == b'-' { -1 } else { 1 };
            let rest = &b[idx + 1..];
            let (oh, om, os, used): (i64, i64, i64, usize) = if rest.len() >= 5
                && rest[2] == b':'
                && rest[0].is_ascii_digit()
                && rest[1].is_ascii_digit()
                && rest[3].is_ascii_digit()
                && rest[4].is_ascii_digit()
            {
                let h = (rest[0] - b'0') as i64 * 10 + (rest[1] - b'0') as i64;
                let m = (rest[3] - b'0') as i64 * 10 + (rest[4] - b'0') as i64;
                if rest.len() == 5 {
                    (h, m, 0, 5)
                } else if rest.len() == 8
                    && rest[5] == b':'
                    && rest[6].is_ascii_digit()
                    && rest[7].is_ascii_digit()
                {
                    let s = (rest[6] - b'0') as i64 * 10 + (rest[7] - b'0') as i64;
                    (h, m, s, 8)
                } else {
                    return None;
                }
            } else if rest.len() == 4 && rest.iter().all(|c| c.is_ascii_digit()) {
                let h = (rest[0] - b'0') as i64 * 10 + (rest[1] - b'0') as i64;
                let m = (rest[2] - b'0') as i64 * 10 + (rest[3] - b'0') as i64;
                (h, m, 0, 4)
            } else if rest.len() == 2 && rest.iter().all(|c| c.is_ascii_digit()) {
                let h = (rest[0] - b'0') as i64 * 10 + (rest[1] - b'0') as i64;
                (h, 0, 0, 2)
            } else {
                return None;
            };
            if used != rest.len()
                || !(0..24).contains(&oh)
                || !(0..60).contains(&om)
                || !(0..60).contains(&os)
            {
                return None;
            }
            let offset_ns = sign * (oh * 3600 + om * 60 + os) * NS_PER_SECOND;
            timestamp_ns_from_parts(days, secs, sub_ns, offset_ns)
        }
        _ => None,
    }
}

/// A numeric offset glued straight onto a date-only text
/// (`2024-03-10+05:30`): PostgreSQL reads midnight at that offset.
/// Only a `+` suffix qualifies (a `-` there is a field separator
/// continuation and invalid input syntax in PostgreSQL), the text
/// carries no time separator, the suffix parses as a whole ISO
/// offset token, and the prefix parses as a date on its own. Any
/// other shape is `None` and the caller falls through unchanged.
/// The qualifying `+` is the first sign after the date fields (a
/// leading `+` on a signed year is not it) and the offset body
/// after it is digits/colons alone: a second sign (`++05:30`,
/// `+-05:30`) or trailing junk after the offset (`+05:30+`,
/// `+05:30Z`) is malformed input PostgreSQL refuses, not an
/// offset glued to a longer prefix.
pub(super) fn parse_date_attached_offset_ns(text: &str) -> Option<i64> {
    let t = text.trim();
    if t.bytes()
        .any(|b| b == b' ' || b == b'T' || b == b't' || b.is_ascii_whitespace())
    {
        return None;
    }
    let i = t
        .bytes()
        .enumerate()
        .skip(1)
        .find(|(_, b)| *b == b'+')
        .map(|(i, _)| i)?;
    let body = &t[i + 1..];
    if body.is_empty() || body.bytes().any(|b| !b.is_ascii_digit() && b != b':') {
        return None;
    }
    let off_ns = parse_iso_offset_token_ns(&t[i..])?;
    let wall = parse_timestamp_ns(&t[..i]).ok()?;
    Some(wall.saturating_sub(off_ns))
}

pub(crate) fn parse_timestamptz_ns(text: &str, zone: crate::sql::tz::Zone) -> Result<i64> {
    if let Some(ns) = parse_timestamptz_fast(text, &zone) {
        return Ok(ns);
    }
    if let Some(ns) = parse_date_attached_offset_ns(text) {
        return Ok(ns);
    }
    let trimmed = text.trim();
    // attached-offset fast path,
    // classifier single-pass: text COPY and multi-row VALUES
    // literals carry the offset attached to the time
    // (`... 12:00:00+00`). When an explicit offset is present and
    // the last whitespace token is not a standalone designator
    // (does not start with `+`/`-`, not `Z`/`z`), the token scan
    // below can only fall through to `parse_timestamp_ns(text)` —
    // take it directly. Standalone tokens (`...+05:30`, `... Z`,
    // `... PST`, `... BC`) keep the full scan below unchanged.
    if attached_offset_fast(text) {
        return parse_timestamp_ns_applying_offset(text);
    }
    if let Some(sp) = trimmed.rfind(|c: char| c.is_whitespace()) {
        let (head, tok) = (&trimmed[..sp], trimmed[sp..].trim_start());
        if !head.is_empty() && !tok.is_empty() {
            if tok.eq_ignore_ascii_case("BC") {
                return Err(Error::TypeError(format!(
                    "timestamp out of range: {trimmed:?} (supported range is 1677-09-21 00:12:43.145224193 to 2262-04-11 23:47:16.854775807)"
                )));
            }
            if let Some(off_ns) = parse_iso_offset_token_ns(tok) {
                if let Ok(wall) = parse_timestamp_ns_applying_offset(head) {
                    return Ok(wall.saturating_sub(off_ns));
                }
            } else if tok == "Z" || tok == "z" {
                // A spaced `Z`/`z` after a head that already carries
                // a numeric offset (`12:00:00+05:30 Z`) is malformed
                // input syntax in PostgreSQL, not a redundant
                // designator: refuse it through the general parser
                // below (the same guard `parse_timestamp_ns` applies
                // to the attached `+05:30Z` form), for every date/
                // time separator (`T`, `t` and space alike). Only a
                // sign-less head keeps the plain `Z` reading.
                if !text_has_zone_offset(head) {
                    if let Ok(wall) = parse_timestamp_ns(head) {
                        return Ok(wall);
                    }
                }
            } else if (tok.as_bytes()[0].is_ascii_alphabetic() || tok.starts_with('<'))
                && !text_has_zone_offset(head)
            {
                if let Ok(wall) = parse_timestamp_ns(head) {
                    let z = crate::sql::tz::parse_zone_explicit(tok)?;
                    return Ok(z.wall_to_utc(wall));
                }
            }
        }
    }
    if text_has_zone_offset(text) {
        return parse_timestamp_ns_applying_offset(text);
    }
    let wall = parse_timestamp_ns(text)?;
    Ok(zone.wall_to_utc(wall))
}

/// `date_trunc(unit, ts)` (UTC) with PostgreSQL semantics for
/// `second`/`minute`/`hour`/`day`/`week`/`month`/`quarter`/`year`
/// (plurals accepted, as in PG).  `week` truncates to Monday of the
/// ISO week (PG `date_trunc('week',...)`), `quarter` to the first
/// day of the calendar quarter.
pub(crate) fn date_trunc_ns(unit: &str, ns: i64) -> Result<i64> {
    let out = date_trunc_i128(unit, i128::from(ns))?;
    // A truncation below the representable range (e.g. millennium of
    // 1999 is 1001-01-01, century of 1678 is 1601-01-01) is reported
    // the way every other out-of-range result in this engine is --
    // `make_timestamp`, literal parsing and date arithmetic all raise
    // `timestamp out of range` (22008) instead of saturating onto
    // i64::MIN, the NULL sentinel (which rendered as SQL NULL), or
    // wrapping. i64::MIN itself is the sentinel, never a value.
    if out <= i128::from(i64::MIN) || out > i128::from(i64::MAX) {
        return Err(Error::TypeError(format!(
            "timestamp out of range: date_trunc({:?}, {})",
            unit.trim().to_ascii_lowercase(),
            format_timestamp_ns(ns)
        )));
    }
    Ok(out as i64)
}

/// `date_trunc` on an i128 wall reading, with no range check: the
/// zoned path uses it only where the wall reading itself falls
/// outside the i64 instant range near the edges (within one zone
/// offset of either end), and range-checks the converted-back
/// instant instead.
pub(crate) fn date_trunc_i128(unit: &str, v: i128) -> Result<i128> {
    let unit = unit.trim().to_ascii_lowercase();
    let days_i64 = v.div_euclid(i128::from(NS_PER_DAY)) as i64;
    let out: i128 = match unit.as_str() {
        "microsecond" | "microseconds" => v - v.rem_euclid(1_000),
        "millisecond" | "milliseconds" => v - v.rem_euclid(1_000_000),
        "second" | "seconds" => v - v.rem_euclid(i128::from(NS_PER_SECOND)),
        "minute" | "minutes" => v - v.rem_euclid(60 * i128::from(NS_PER_SECOND)),
        "hour" | "hours" => v - v.rem_euclid(3600 * i128::from(NS_PER_SECOND)),
        "day" | "days" => v.div_euclid(i128::from(NS_PER_DAY)) * i128::from(NS_PER_DAY),
        "week" | "weeks" => iso_week_bucket_start_i128(v, 1),
        "month" | "months" | "quarter" | "quarters" | "year" | "years" => {
            let (year, month, _) = civil_from_days(days_i64);
            let (ty, tm) = match unit.as_str() {
                "year" | "years" => (year, 1),
                "quarter" | "quarters" => (year, (i64::from(month) - 1) / 3 * 3 + 1),
                _ => (year, i64::from(month)),
            };
            i128::from(days_from_civil(ty, tm, 1)) * i128::from(NS_PER_DAY)
        }
        // PostgreSQL decade/century/millennium: truncate the year to
        // the start of the period containing it. Centuries and
        // millennia are 1-based (2001–2100 is the 21st century), so
        // the boundary year is `floor((year-1)/span)*span + 1`.
        "decade" | "decades" | "century" | "centuries" | "millennium" | "millennia" => {
            let (year, _, _) = civil_from_days(days_i64);
            let ty = match unit.as_str() {
                "decade" | "decades" => year.div_euclid(10) * 10,
                "century" | "centuries" => (year - 1).div_euclid(100) * 100 + 1,
                _ => (year - 1).div_euclid(1_000) * 1_000 + 1,
            };
            i128::from(days_from_civil(ty, 1, 1)) * i128::from(NS_PER_DAY)
        }
        other => {
            return Err(Error::Unsupported(format!(
                "date_trunc unit {other:?} \
                 (supported: microsecond, millisecond, second, minute, hour, day, week, \
                  month, quarter, year, decade, century, millennium)"
            )));
        }
    };
    Ok(out)
}
