use super::*;

/// Parse a POSIX TZ offset (`5`, `-5:30`, `+05:30:15`) into signed
/// seconds *as written*; POSIX offsets are inverted vs UTC offsets.
pub(super) fn parse_posix_offset(s: &str) -> Option<(i64, usize)> {
    let b = s.as_bytes();
    let mut i = 0usize;
    let mut sign = 1i64;
    if i < b.len() && (b[i] == b'-' || b[i] == b'+') {
        if b[i] == b'-' {
            sign = -1;
        }
        i += 1;
    }
    let start = i;
    let mut secs = 0i64;
    let mut parts = 0;
    while i < b.len() && parts < 3 {
        let hstart = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if hstart == i {
            break;
        }
        let v: i64 = s[hstart..i].parse().ok()?;
        secs = secs * 60 + v;
        parts += 1;
        if i < b.len() && b[i] == b':' {
            i += 1;
        } else {
            break;
        }
    }
    if parts == 0 || i == start {
        return None;
    }
    // secs accumulated base-60 across parts: h -> hours value,
    // h:mm -> minutes, h:mm:ss -> seconds. Scale to seconds.
    let secs = match parts {
        1 => secs * 3600,
        2 => secs * 60,
        _ => secs,
    };
    Some((sign * secs, i))
}

pub(super) fn parse_posix_abbrev(s: &str) -> Option<(String, usize)> {
    let b = s.as_bytes();
    if b.first() == Some(&b'<') {
        let end = s.find('>')?;
        return Some((s[1..end].to_string(), end + 1));
    }
    let mut i = 0;
    while i < b.len() && !(b[i].is_ascii_digit() || b[i] == b'-' || b[i] == b'+' || b[i] == b',') {
        i += 1;
    }
    if i == 0 {
        return None;
    }
    Some((s[..i].to_string(), i))
}

#[derive(Clone, Copy)]
pub(super) enum TzRule {
    MonthWeekDay { month: i64, week: i64, weekday: i64 },
    JulianDay { day: i64 }, // Jn: 1..365, Feb 29 ignored
    DayOfYear { day: i64 }, // n: 0-based, leap counted
}

pub(super) fn parse_tz_rule(s: &str) -> Option<(TzRule, i64, usize)> {
    // returns (rule, time_sec_signed, bytes consumed incl. /time)
    let (rule, mut i) = if let Some(rest) = s.strip_prefix('M') {
        let parts: Vec<&str> = rest.splitn(3, '.').collect();
        if parts.len() != 3 {
            return None;
        }
        let month: i64 = parts[0].parse().ok()?;
        let week: i64 = parts[1].parse().ok()?;
        let mut wd_end = 0;
        for (k, c) in parts[2].char_indices() {
            if c.is_ascii_digit() {
                wd_end = k + 1;
            } else {
                break;
            }
        }
        let weekday: i64 = parts[2][..wd_end].parse().ok()?;
        (
            TzRule::MonthWeekDay {
                month,
                week,
                weekday,
            },
            1 + (rest.len() - parts[2].len() + wd_end),
        )
    } else if let Some(rest) = s.strip_prefix('J') {
        let mut e = 0;
        for (k, c) in rest.char_indices() {
            if c.is_ascii_digit() {
                e = k + 1;
            } else {
                break;
            }
        }
        (
            TzRule::JulianDay {
                day: rest[..e].parse().ok()?,
            },
            1 + e,
        )
    } else {
        let mut e = 0;
        for (k, c) in s.char_indices() {
            if c.is_ascii_digit() {
                e = k + 1;
            } else {
                break;
            }
        }
        (
            TzRule::DayOfYear {
                day: s[..e].parse().ok()?,
            },
            e,
        )
    };
    let mut time = 2 * 3600i64; // POSIX default transition time 02:00
    if s[i..].starts_with('/') {
        let (v, used) = parse_posix_offset(&s[i + 1..])?;
        // rule times are signed local times (not inverted)
        time = v;
        i += 1 + used;
    }
    Some((rule, time, i))
}

pub(super) fn tz_rule_epoch(rule: TzRule, time_sec: i64, year: i64, utc_off_before: i32) -> i64 {
    let days = match rule {
        TzRule::MonthWeekDay {
            month,
            week,
            weekday,
        } => {
            let first = crate::sql::value::days_from_civil(year, month, 1);
            let wd1 = (first + 4).rem_euclid(7); // Sunday = 0
            let mut dom = 1 + (weekday - wd1).rem_euclid(7) + (week - 1) * 7;
            if dom > days_in_month(year, month) {
                dom -= 7;
            }
            crate::sql::value::days_from_civil(year, month, dom)
        }
        TzRule::JulianDay { day } => {
            let jan1 = crate::sql::value::days_from_civil(year, 1, 1);
            let mut d = jan1 + (day - 1);
            if is_leap_year(year) && day >= 60 {
                d += 1;
            }
            d
        }
        TzRule::DayOfYear { day } => crate::sql::value::days_from_civil(year, 1, 1) + day,
    };
    days.saturating_mul(86_400)
        .saturating_add(time_sec)
        .saturating_sub(i64::from(utc_off_before))
}

/// Fixed-offset abbreviation like `-05`/`+05:30` (PostgreSQL style).
pub fn format_offset_abbrev(off_sec: i32) -> String {
    let sign = if off_sec < 0 { '-' } else { '+' };
    let a = off_sec.unsigned_abs();
    let (h, m, s) = (a / 3600, (a % 3600) / 60, a % 60);
    if m == 0 && s == 0 {
        format!("{sign}{h:02}")
    } else if s == 0 {
        format!("{sign}{h:02}:{m:02}")
    } else {
        format!("{sign}{h:02}:{m:02}:{s:02}")
    }
}
