//! Temporal `to_char(timestamp/date/time/timestamptz/interval, fmt)`
//! (review tz4/R3), verified against a live PostgreSQL 18 oracle.
//!
//! PostgreSQL's format parser is greedy-longest-match with strict
//! case rules, all reproduced here:
//! * a multi-character token matches only when the pattern text is
//!   ALL-UPPER, all-lower, or Title (first letter upper, rest
//!   lower) — `mOnTh`, `hH24`, `sS` are literal text. Single-letter
//!   tokens (`Y`, `I`, `D`, `Q`, `W`, `J`) match any case.
//! * `AM`/`PM`/`A.M.`/`P.M.`/`RM`/`BC`/`CC` and the zone tokens
//!   `TZ`/`OF`/`TZH`/`TZM` accept only UPPER or lower (`Am`, `Rm`,
//!   `Tz` are literal).
//! * `FM`/`FX` prefixes (exact case pairs only: `FM`/`fm`,
//!   `FX`/`fx`) are consumed once, even before a non-token;
//!   `FM` suppresses zero/blank padding for its token.
//! * A `TH`/`th`/`Th` suffix after a token is the ordinal suffix
//!   (`DDTH` → `15TH`, `DDTh` → `15Th`); `tH` is literal.
//! * Unknown letters and words are copied literally (`Epoch`,
//!   `Lorem`, `ZX`, a lone `S`); `S` is never a sign token. An
//!   unterminated `"…` copies the rest verbatim (no error).
//!
//! Field semantics per input type (all oracle-checked): plain
//! timestamps render `TZ` empty and `OF` as `+00`; dates take
//! `TZ`/`OF` from the session zone at local midnight; timestamptz
//! renders in the session zone (abbreviation computed lazily —
//! only when a `TZ` pattern appears, tz4/R6). `time` and
//! `interval` use PG's fake `pg_tm` (year = trunc(months/12),
//! mon = remainder, day = days, signed truncating time
//! components) and reject `MONTH`/`MON`/`DAY`/`DY`/`D`/`ID`/
//! `TZ`/`OF`/`TZH`/`TZM`/`BC` with 22007. Numeric `to_char` lives
//! elsewhere (another worker owns it) and is untouched here.

use crate::error::{Error, Result};
use crate::sql::tz::{current_zone, PgInterval, Zone};
use crate::sql::value::{
    century_of, civil_from_days, days_from_civil, display_year_of, split_ns_pub, Value,
};

const NS_PER_SECOND: i64 = 1_000_000_000;
#[cfg(test)]
const NS_PER_DAY: i64 = 86_400 * NS_PER_SECOND;

/// Which temporal input a `to_char` call formats.
pub(crate) enum TcKind {
    /// Plain timestamp (wall ns).
    Timestamp(i64),
    /// Timestamptz instant (ns); rendered in the session zone.
    TimestampTz(i64),
    /// Date (UTC-midnight ns of the calendar day).
    Date(i64),
    /// Time (ns since midnight, may be exactly one day).
    Time(i64),
    /// Interval (fake-tm semantics).
    Interval(PgInterval),
}

#[derive(Clone, Copy, PartialEq)]
enum PatCase {
    Upper,
    Lower,
    Title,
}

#[derive(Clone)]
enum ZoneInfo {
    /// `interval`/`time`: zone tokens are a 22007 error.
    Invalid,
    /// Plain timestamp: `TZ` empty, offset `+00`.
    Plain,
    /// Session-zone offset, with the zone + instant kept for lazy
    /// abbreviation resolution.
    Zoned { off: i32, zone: Zone, instant: i64 },
}

struct Tm {
    astro_year: i64,
    display_year: i64,
    month: i64,
    day: i64,
    hour: i64,
    minute: i64,
    second: i64,
    sub_ns: i64,
    // Interval-like signed sub-second components.
    ms_comp: i64,
    us_comp: i64,
    sss_total: i64,
    doy: i64,
    dow0: i64,
    iso_year: i64,
    iso_week: i64,
    iso_dow: i64,
    jdn: i64,
    months_total: i64,
    interval_like: bool,
    zone: ZoneInfo,
}

/// ISO-8601 week-date of a civil day count: (iso astro year, week).
fn iso_week(days: i64) -> (i64, i64) {
    let dow_mon1 = (days + 3).rem_euclid(7) + 1; // Mon=1..Sun=7; epoch Thu
    let thursday = days + (4 - dow_mon1);
    let (iso_year, _, _) = civil_from_days(thursday);
    let jan4 = days_from_civil(iso_year, 1, 4);
    let jan4_dow = (jan4 + 3).rem_euclid(7) + 1;
    let week1_monday = jan4 - (jan4_dow - 1);
    (iso_year, (days - week1_monday).div_euclid(7) + 1)
}

fn tm_from_wall(wall_ns: i64, zone: ZoneInfo) -> Tm {
    let (year, month, day, hour, minute, second, sub) = split_ns_pub(wall_ns);
    let month = i64::from(month);
    let day = i64::from(day);
    let days = days_from_civil(year, month, day);
    let doy = days - days_from_civil(year, 1, 1) + 1;
    let dow0 = (days + 4).rem_euclid(7); // 0=Sunday; epoch was Thursday
    let (iso_year, iso_week) = iso_week(days);
    Tm {
        astro_year: year,
        display_year: display_year_of(year),
        month,
        day,
        hour,
        minute,
        second,
        sub_ns: sub,
        ms_comp: sub / 1_000_000,
        us_comp: sub / 1_000,
        sss_total: hour * 3600 + minute * 60 + second,
        doy,
        dow0,
        iso_year,
        iso_week,
        iso_dow: (days + 3).rem_euclid(7) + 1,
        jdn: days + 2_440_588,
        months_total: 0,
        interval_like: false,
        zone,
    }
}

/// PG fake-tm for `interval`/`time`: components truncate toward
/// zero (C semantics) and may be negative or out of range.
fn tm_from_interval(months: i64, days: i64, total_ns: i64) -> Tm {
    let years = months / 12;
    let mon_rem = months % 12;
    let hour = total_ns / (3600 * NS_PER_SECOND);
    let rem = total_ns - hour * 3600 * NS_PER_SECOND;
    let minute = rem / (60 * NS_PER_SECOND);
    let rem2 = rem - minute * 60 * NS_PER_SECOND;
    let second = rem2 / NS_PER_SECOND;
    let sub_ns = rem2 - second * NS_PER_SECOND;
    let fake_days = days_from_civil(years, mon_rem, days);
    let (iso_year, iso_week) = iso_week(fake_days);
    Tm {
        astro_year: years,
        display_year: years,
        month: mon_rem,
        day: days,
        hour,
        minute,
        second,
        sub_ns,
        ms_comp: (total_ns / 1_000_000) % 1000,
        us_comp: (total_ns / 1_000) % 1_000_000,
        sss_total: total_ns / NS_PER_SECOND,
        doy: months * 30 + days,
        dow0: (fake_days + 4).rem_euclid(7),
        iso_year,
        iso_week,
        iso_dow: (fake_days + 3).rem_euclid(7) + 1,
        jdn: fake_days + 2_440_588,
        months_total: months,
        interval_like: true,
        zone: ZoneInfo::Invalid,
    }
}

fn build_tm(kind: &TcKind) -> Tm {
    match *kind {
        TcKind::Timestamp(ns) => tm_from_wall(ns, ZoneInfo::Plain),
        TcKind::TimestampTz(instant) => {
            let zone = current_zone();
            let wall = zone.utc_to_wall(instant);
            let off = zone.offset_at(instant);
            tm_from_wall(wall, ZoneInfo::Zoned { off, zone, instant })
        }
        TcKind::Date(ns) => {
            let zone = current_zone();
            // PG: DATE takes TZ/OF from the session zone at the
            // date's local midnight.
            let instant = zone.wall_to_utc(ns);
            let off = zone.offset_at(instant);
            tm_from_wall(ns, ZoneInfo::Zoned { off, zone, instant })
        }
        TcKind::Time(ns) => tm_from_interval(0, 0, ns),
        TcKind::Interval(iv) => tm_from_interval(iv.months, iv.days, iv.ns),
    }
}

const MONTH_FULL: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const MONTH_ABBR: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const WEEKDAY_FULL: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];
const WEEKDAY_ABBR: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

fn pat_case_of(matched: &[u8]) -> Option<PatCase> {
    let mut first: Option<u8> = None;
    let mut all_upper = true;
    let mut all_lower = true;
    let mut rest_lower = true;
    let mut seen = false;
    for &b in matched.iter().filter(|b| b.is_ascii_alphabetic()) {
        if !seen {
            first = Some(b);
            seen = true;
        } else if b.is_ascii_uppercase() {
            rest_lower = false;
        }
        if b.is_ascii_lowercase() {
            all_upper = false;
        }
        if b.is_ascii_uppercase() {
            all_lower = false;
        }
    }
    if !seen {
        return Some(PatCase::Upper);
    }
    if all_upper {
        return Some(PatCase::Upper);
    }
    if all_lower {
        return Some(PatCase::Lower);
    }
    if first.is_some_and(|b| b.is_ascii_uppercase()) && rest_lower {
        return Some(PatCase::Title);
    }
    None
}

fn apply_case(s: &str, case: PatCase) -> String {
    match case {
        PatCase::Upper => s.to_ascii_uppercase(),
        PatCase::Lower => s.to_ascii_lowercase(),
        PatCase::Title => {
            let lower = s.to_ascii_lowercase();
            let mut out = String::with_capacity(lower.len());
            let mut first = true;
            for c in lower.chars() {
                if first && c.is_ascii_alphabetic() {
                    // Abbreviations like `-05` keep the sign first.
                    out.extend(c.to_uppercase());
                    first = false;
                } else {
                    out.push(c);
                }
            }
            out
        }
    }
}

/// C `printf`-style zero pad with total width including any sign
/// (`%02d` of −3 is `-3`, `%03d` is `-03`); FM suppresses padding.
fn pad_c(v: i64, width: usize, fm: bool) -> String {
    if fm {
        v.to_string()
    } else {
        format!("{v:0width$}")
    }
}

/// Sign + zero-padded absolute value (`-0001`, `-02`); FM
/// suppresses the zero padding (sign kept).
fn pad_sa(v: i64, width: usize, fm: bool) -> String {
    if fm {
        return v.to_string();
    }
    let sign = if v < 0 { "-" } else { "" };
    format!("{sign}{:0width$}", v.unsigned_abs())
}

fn ordinal_suffix(v: i64) -> &'static str {
    let a = v.unsigned_abs() % 100;
    if (11..=13).contains(&a) {
        return "TH";
    }
    match v.unsigned_abs() % 10 {
        1 => "ST",
        2 => "ND",
        3 => "RD",
        _ => "TH",
    }
}

fn roman(v: i64) -> &'static str {
    match v {
        1 => "I",
        2 => "II",
        3 => "III",
        4 => "IV",
        5 => "V",
        6 => "VI",
        7 => "VII",
        8 => "VIII",
        9 => "IX",
        10 => "X",
        11 => "XI",
        12 => "XII",
        _ => "",
    }
}

/// Tokens rejected for `interval`/`time` inputs (PG 22007).
fn interval_invalid_token(canon: &str) -> bool {
    matches!(
        canon,
        "MONTH" | "MON" | "DAY" | "DY" | "D" | "ID" | "TZ" | "OF" | "TZH" | "TZM" | "BC"
    )
}

/// Tokens accepting only UPPER or lower case (Title is literal).
fn upper_lower_only(canon: &str) -> bool {
    matches!(
        canon,
        "AM" | "PM"
            | "A.M."
            | "P.M."
            | "RM"
            | "BC"
            | "CC"
            | "TZ"
            | "OF"
            | "TZH"
            | "TZM"
            | "FF1"
            | "FF2"
            | "FF3"
            | "FF4"
            | "FF5"
            | "FF6"
    )
}

/// Format tokens, longest first. Single-letter tokens match any
/// case; multi-letter tokens need a valid case class.
const TOKENS: &[&str] = &[
    "MILLISECONDS",
    "MONTH",
    "SSSSS",
    "Y,YYY",
    "YYYY",
    "IYYY",
    "SSSS",
    "HH24",
    "HH12",
    "A.M.",
    "P.M.",
    "YYY",
    "IYY",
    "DDD",
    "MON",
    "DAY",
    "TZH",
    "TZM",
    "YY",
    "MM",
    "DD",
    "HH",
    "MI",
    "SS",
    "FF1",
    "FF2",
    "FF3",
    "FF4",
    "FF5",
    "FF6",
    "MS",
    "US",
    "AM",
    "PM",
    "TZ",
    "OF",
    "DY",
    "RM",
    "BC",
    "CC",
    "IW",
    "WW",
    "ID",
    "IY",
    "Y",
    "I",
    "D",
    "Q",
    "W",
    "J",
];

fn match_token(bytes: &[u8], i: usize) -> Option<(&'static str, usize, PatCase)> {
    for &canon in TOKENS {
        let c = canon.as_bytes();
        if bytes.len() < i + c.len() {
            continue;
        }
        let matched = &bytes[i..i + c.len()];
        if !matched.eq_ignore_ascii_case(c) {
            continue;
        }
        let class = pat_case_of(matched)?;
        if canon.len() > 1 && class == PatCase::Title && upper_lower_only(canon) {
            continue;
        }
        return Some((canon, c.len(), class));
    }
    None
}

/// `OF` rendering: `±HH` when minutes and seconds are zero,
/// `±HH:MM` when seconds are zero, else `±HH:MM:SS` (PG).
fn format_of(off: i32) -> String {
    let sign = if off < 0 { '-' } else { '+' };
    let a = off.unsigned_abs();
    let (h, m, s) = (a / 3600, (a % 3600) / 60, a % 60);
    if s != 0 {
        format!("{sign}{h:02}:{m:02}:{s:02}")
    } else if m != 0 {
        format!("{sign}{h:02}:{m:02}")
    } else {
        format!("{sign}{h:02}")
    }
}

/// Format a temporal value with `to_char` semantics (tz4/R3).
pub(crate) fn to_char_temporal(kind: &TcKind, fmt: &str) -> Result<Value> {
    let tm = build_tm(kind);
    let bytes = fmt.as_bytes();
    let mut out = String::with_capacity(fmt.len() + 16);
    // Lazily resolved zone abbreviation (tz4/R6): only computed
    // when a `TZ` token actually appears.
    let mut abbrev_cache: Option<String> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            i += 1;
            let start = i;
            while i < bytes.len() && bytes[i] != b'"' {
                i += 1;
            }
            // Unterminated quote: PG copies the rest verbatim.
            out.push_str(&fmt[start..i]);
            if i < bytes.len() {
                i += 1; // closing quote
            }
            continue;
        }
        // FM/FX modifier: exact case pairs, consumed once even if
        // no token follows (`FMfm` → `fm`, `FMTYYY` → `T024`).
        let mut fm = false;
        let mut tok_at = i;
        if bytes.len() >= i + 2 {
            let p = &bytes[i..i + 2];
            if p == b"FM" || p == b"fm" {
                fm = true;
                tok_at = i + 2;
            } else if p == b"FX" || p == b"fx" {
                tok_at = i + 2;
            }
        }
        let Some((canon, len, case)) = match_token(bytes, tok_at) else {
            // Literal char after any consumed modifier (the
            // modifier stays consumed, as in PG: `FMfm` → `fm`).
            let ch = fmt[tok_at..].chars().next().expect("non-empty slice");
            out.push(ch);
            i = tok_at + ch.len_utf8();
            continue;
        };
        if tm.interval_like && interval_invalid_token(canon) {
            return Err(Error::InvalidDate(
                "invalid format specification for an interval value".into(),
            ));
        }
        // Numeric value used by the TH ordinal suffix.
        let mut th_value: i64 = tm.day;
        let num = |v: i64, width: usize| pad_sa(v, width, fm);
        let num_c = |v: i64, width: usize| pad_c(v, width, fm);
        match canon {
            "YYYY" => {
                th_value = tm.display_year;
                out.push_str(&num(tm.display_year, 4));
            }
            "YYY" => {
                let v = tm.display_year % 1000;
                th_value = v;
                out.push_str(&num(v, 3));
            }
            "YY" => {
                let v = tm.display_year % 100;
                th_value = v;
                out.push_str(&num(v, 2));
            }
            "Y" => {
                let v = tm.display_year % 10;
                th_value = v;
                out.push_str(&num(v, 1));
            }
            "Y,YYY" => {
                th_value = tm.display_year;
                out.push_str(&format!(
                    "{},{}",
                    tm.display_year / 1000,
                    num_c(tm.display_year % 1000, 3)
                ));
            }
            "IYYY" | "IYY" | "IY" | "I" => {
                let iso_disp = if tm.interval_like {
                    tm.iso_year
                } else {
                    display_year_of(tm.iso_year)
                };
                th_value = iso_disp;
                // Oracle quirk: interval/time with a zero year count
                // (iso year -1) pads C-style within the total width
                // (`-001`, `-01`, `-1`); every other negative iso
                // year is sign + zero-padded absolute (`-0003`).
                let c_pad = tm.interval_like && tm.astro_year == 0 && iso_disp < 0;
                let inum = |v: i64, width: usize| {
                    if c_pad {
                        num_c(v, width)
                    } else {
                        num(v, width)
                    }
                };
                match canon {
                    "IYYY" => out.push_str(&inum(iso_disp, 4)),
                    "IYY" => out.push_str(&inum(iso_disp % 1000, 3)),
                    "IY" => out.push_str(&inum(iso_disp % 100, 2)),
                    _ => out.push_str(&inum(iso_disp % 10, 1)),
                }
            }
            "CC" => {
                let v = if tm.interval_like {
                    tm.display_year / 100
                } else {
                    century_of(tm.astro_year)
                };
                th_value = v;
                out.push_str(&num(v, 2));
            }
            "BC" => {
                let bc = tm.astro_year <= 0;
                let s = match (bc, case) {
                    (true, PatCase::Lower) => "bc",
                    (true, _) => "BC",
                    (false, PatCase::Lower) => "ad",
                    (false, _) => "AD",
                };
                out.push_str(s);
            }
            "J" => {
                th_value = tm.jdn;
                out.push_str(&tm.jdn.to_string());
            }
            "MM" => {
                th_value = tm.month;
                out.push_str(&num(tm.month, 2));
            }
            "DD" => {
                th_value = tm.day;
                out.push_str(&num_c(tm.day, 2));
            }
            "DDD" => {
                th_value = tm.doy;
                out.push_str(&num_c(tm.doy, 3));
            }
            "D" => {
                th_value = tm.dow0 + 1;
                out.push_str(&num(tm.dow0 + 1, 1));
            }
            "ID" => {
                th_value = tm.iso_dow;
                out.push_str(&num(tm.iso_dow, 1));
            }
            "MONTH" => {
                let idx = (tm.month - 1).clamp(0, 11) as usize;
                let s = apply_case(MONTH_FULL[idx], case);
                if fm {
                    out.push_str(&s);
                } else {
                    out.push_str(&format!("{s:<9}"));
                }
            }
            "MON" => {
                let idx = (tm.month - 1).clamp(0, 11) as usize;
                out.push_str(&apply_case(MONTH_ABBR[idx], case));
            }
            "DAY" => {
                let name = WEEKDAY_FULL[(tm.dow0.rem_euclid(7)) as usize];
                let s = apply_case(name, case);
                if fm {
                    out.push_str(&s);
                } else {
                    out.push_str(&format!("{s:<9}"));
                }
            }
            "DY" => {
                out.push_str(&apply_case(
                    WEEKDAY_ABBR[(tm.dow0.rem_euclid(7)) as usize],
                    case,
                ));
            }
            "Q" => {
                let v = if tm.interval_like && tm.month == 0 {
                    // PG: zero month remainder prints empty.
                    out.push_str("");
                    0
                } else {
                    let q = (tm.month - 1) / 3 + 1;
                    out.push_str(&num(q, 1));
                    q
                };
                th_value = v;
            }
            "W" => {
                let v = (tm.day - 1) / 7 + 1;
                th_value = v;
                out.push_str(&v.to_string());
            }
            "WW" => {
                let v = (tm.doy - 1) / 7 + 1;
                th_value = v;
                out.push_str(&num(v, 2));
            }
            "IW" => {
                th_value = tm.iso_week;
                out.push_str(&num(tm.iso_week, 2));
            }
            "HH24" => {
                th_value = tm.hour;
                out.push_str(&num(tm.hour, 2));
            }
            "HH12" | "HH" => {
                if tm.interval_like {
                    let r = tm.hour % 12;
                    if r == 0 {
                        th_value = 12;
                        // Oracle: hour=-12 → `012` (sign position
                        // zero-padded against the replaced 0).
                        if tm.hour < 0 && !fm {
                            out.push_str("012");
                        } else {
                            out.push_str("12");
                        }
                    } else {
                        th_value = r;
                        out.push_str(&num(r, 2));
                    }
                } else {
                    let h12 = if tm.hour % 12 == 0 { 12 } else { tm.hour % 12 };
                    th_value = h12;
                    out.push_str(&num(h12, 2));
                }
            }
            "MI" => {
                th_value = tm.minute;
                out.push_str(&num(tm.minute, 2));
            }
            "SS" => {
                th_value = tm.second;
                out.push_str(&num(tm.second, 2));
            }
            "SSSS" | "SSSSS" => {
                th_value = tm.sss_total;
                out.push_str(&tm.sss_total.to_string());
            }
            "MS" | "MILLISECONDS" => {
                th_value = tm.ms_comp;
                out.push_str(&num(tm.ms_comp, 3));
            }
            "US" => {
                th_value = tm.us_comp;
                out.push_str(&num(tm.us_comp, 6));
            }
            // FF1..FF6: the first n digits of the six-digit
            // microsecond fraction (PG 18 oracle; bare `FF` and
            // `FF7`+ are literal text).
            "FF1" | "FF2" | "FF3" | "FF4" | "FF5" | "FF6" => {
                let n: usize = canon[2..].parse().expect("FF digit");
                let us = tm.sub_ns.unsigned_abs() / 1_000;
                let frac = format!("{us:06}");
                th_value = us as i64;
                // Negative interval sub-seconds keep their sign
                // (`-789`, `-7`; oracle-verified).
                if tm.sub_ns < 0 {
                    out.push('-');
                }
                out.push_str(&frac[..n]);
            }
            "AM" | "PM" => {
                let is_am = tm.hour < 12;
                let s = if is_am { "AM" } else { "PM" };
                out.push_str(&apply_case(s, case));
            }
            "A.M." | "P.M." => {
                let is_am = tm.hour < 12;
                let s = if is_am { "A.M." } else { "P.M." };
                out.push_str(&apply_case(s, case));
            }
            "RM" => {
                th_value = tm.month;
                let (text, blank_pad) = if tm.interval_like {
                    if tm.months_total == 0 {
                        (String::new(), false)
                    } else {
                        let r = tm.month;
                        let v = if r > 0 {
                            r
                        } else if r < 0 {
                            13 + r
                        } else if tm.months_total > 0 {
                            12
                        } else {
                            1
                        };
                        (apply_case(roman(v), case), true)
                    }
                } else {
                    (apply_case(roman(tm.month), case), true)
                };
                if fm || !blank_pad {
                    out.push_str(&text);
                } else {
                    out.push_str(&format!("{text:<4}"));
                }
            }
            "TZ" => match &tm.zone {
                ZoneInfo::Plain => {}
                ZoneInfo::Invalid => unreachable!("rejected above"),
                ZoneInfo::Zoned { zone, instant, .. } => {
                    if abbrev_cache.is_none() {
                        abbrev_cache = Some(zone.abbrev_at(*instant));
                    }
                    out.push_str(&apply_case(abbrev_cache.as_deref().unwrap_or(""), case));
                }
            },
            "OF" => {
                let off = match &tm.zone {
                    ZoneInfo::Plain => 0,
                    ZoneInfo::Zoned { off, .. } => *off,
                    ZoneInfo::Invalid => unreachable!("rejected above"),
                };
                out.push_str(&format_of(off));
            }
            "TZH" => {
                let off = match &tm.zone {
                    ZoneInfo::Plain => 0,
                    ZoneInfo::Zoned { off, .. } => *off,
                    ZoneInfo::Invalid => unreachable!("rejected above"),
                };
                let sign = if off < 0 { '-' } else { '+' };
                out.push_str(&format!("{sign}{:02}", off.unsigned_abs() / 3600));
            }
            "TZM" => {
                let off = match &tm.zone {
                    ZoneInfo::Plain => 0,
                    ZoneInfo::Zoned { off, .. } => *off,
                    ZoneInfo::Invalid => unreachable!("rejected above"),
                };
                out.push_str(&format!("{:02}", (off.unsigned_abs() % 3600) / 60));
            }
            _ => unreachable!("token table covered by match"),
        }
        i = tok_at + len;
        // Ordinal suffix TH/th/Th (not tH), consumed once.
        if i + 2 <= bytes.len() {
            let p = &bytes[i..i + 2];
            let th_case = if p == b"TH" {
                Some(PatCase::Upper)
            } else if p == b"th" {
                Some(PatCase::Lower)
            } else if p == b"Th" {
                Some(PatCase::Title)
            } else {
                None
            };
            if let Some(tc) = th_case {
                out.push_str(&apply_case(ordinal_suffix(th_value), tc));
                i += 2;
            }
        }
    }
    Ok(Value::Text(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::tz::enter_zone;
    use crate::sql::value::parse_timestamp_ns;

    fn ts(s: &str) -> TcKind {
        TcKind::Timestamp(parse_timestamp_ns(s).expect("ts"))
    }
    fn txt(kind: &TcKind, fmt: &str) -> String {
        match to_char_temporal(kind, fmt).expect("to_char") {
            Value::Text(s) => s,
            other => panic!("expected text, got {other:?}"),
        }
    }

    #[test]
    fn pg_token_case_and_literal_rules() {
        let k = ts("2024-06-15 13:30:45.123456");
        assert_eq!(txt(&k, "Y,YYY"), "2,024");
        assert_eq!(txt(&k, "YYY YY Y"), "024 24 4");
        assert_eq!(txt(&k, "Y3 Y4"), "43 44");
        assert_eq!(txt(&k, "J"), "2460477");
        assert_eq!(txt(&k, "ID IW I"), "6 24 4");
        assert_eq!(txt(&k, "SSSS SSSSS"), "48645 48645");
        assert_eq!(
            txt(&k, "FF FF1 FF3 FF6 FF7 ff2 Ff2"),
            "FF 1 123 123456 FF7 12 Ff2"
        );
        assert_eq!(txt(&k, "SSS"), "45S");
        assert_eq!(txt(&k, "S"), "S");
        assert_eq!(txt(&k, "Epoch ZX Lorem"), "Epoch ZX Lorem");
        assert_eq!(txt(&k, "mOnTh MoNtH"), "mOnTh MoNtH");
        assert_eq!(txt(&k, "DDtH DDTh"), "15tH 15Th");
        assert_eq!(txt(&k, "fMYYYY FxYYYY"), "fM2024 Fx2024");
        assert_eq!(txt(&k, "FMfm"), "fm");
        assert_eq!(txt(&k, "FMTYYY"), "T024");
        assert_eq!(txt(&k, "\"unterminated"), "unterminated");
        assert_eq!(txt(&k, "RM Rm rm"), "VI   Rm vi  ");
        assert_eq!(txt(&k, "A.M. P.M. Am Pm"), "P.M. P.M. Am Pm");
    }

    #[test]
    fn interval_fake_tm_rules() {
        let iv = TcKind::Interval(PgInterval {
            months: 14,
            days: 3,
            ns: (4 * 3600 + 5 * 60 + 6) * NS_PER_SECOND + 789_000_000,
        });
        assert_eq!(
            txt(&iv, "YYYY-MM-DD HH24:MI:SS.MS"),
            "0001-02-03 04:05:06.789"
        );
        assert_eq!(txt(&iv, "SSSSS"), "14706");
        assert_eq!(txt(&iv, "J"), "1721459");
        assert_eq!(txt(&iv, "DDD WW"), "423 61");
        assert_eq!(txt(&iv, "RM"), "II  ");
        assert!(to_char_temporal(&iv, "MONTH").is_err());
        assert!(to_char_temporal(&iv, "TZ").is_err());
        let neg = TcKind::Interval(PgInterval {
            months: -14,
            days: -3,
            ns: -((4 * 3600 + 5 * 60 + 6) * NS_PER_SECOND + 789_000_000),
        });
        assert_eq!(txt(&neg, "YYYY"), "-0001");
        assert_eq!(txt(&neg, "MM"), "-02");
        assert_eq!(txt(&neg, "DD"), "-3");
        assert_eq!(txt(&neg, "DDD"), "-423");
        assert_eq!(txt(&neg, "RM"), "XI  ");
        assert_eq!(txt(&neg, "Q"), "0");
        assert_eq!(txt(&neg, "HH24"), "-04");
        assert_eq!(txt(&neg, "MS"), "-789");
        assert_eq!(txt(&neg, "FF3"), "-789");
        // Zero-year interval/time iso year -1 pads C-style (oracle).
        assert_eq!(txt(&TcKind::Time(0), "IYYY|IYY|IY|I"), "-001|-01|-1|-1");
        assert_eq!(
            txt(
                &TcKind::Interval(PgInterval {
                    months: -300,
                    days: 0,
                    ns: 0
                }),
                "IYYY"
            ),
            "-0026"
        );
    }

    #[test]
    fn date_uses_session_zone_for_tz() {
        let _g = enter_zone("America/New_York");
        let ns = days_from_civil(2024, 6, 15) * NS_PER_DAY;
        assert_eq!(txt(&TcKind::Date(ns), "TZ OF"), "EDT -04");
        assert_eq!(txt(&TcKind::Timestamp(ns), "TZ|OF"), "|+00");
    }
}
