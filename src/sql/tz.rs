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
            Zone::Named(tz) => tz_offset_at(tz, ns),
        }
    }

    /// Timezone abbreviation (e.g. `EST`, `-05`) in effect at `ns`.
    /// Used by `to_char` TZ patterns (review tz3/T3).
    pub fn abbrev_at(&self, ns: i64) -> String {
        match *self {
            Zone::Fixed(off) => format_offset_abbrev(off),
            Zone::Named(tz) => {
                let sec = ns.div_euclid(1_000_000_000);
                if let Some(zone) = blob_zone(&tz.to_string()) {
                    let i = zone.transitions.partition_point(|(e, _)| *e <= sec);
                    if sec < zone.transitions.last().map(|t| t.0).unwrap_or(i64::MIN) {
                        let ti = if i == 0 {
                            zone.init
                        } else {
                            zone.transitions[i - 1].1
                        };
                        if let Some(t) = zone.types.get(ti) {
                            return t.2.clone();
                        }
                    } else if let Some(off) = footer_offset(&zone.footer, sec) {
                        if let Some(ab) = footer_abbrev(&zone.footer, off) {
                            return ab;
                        }
                    }
                }
                let dt =
                    DateTime::<Utc>::from_timestamp_nanos(mapped_instant_ns(ns)).with_timezone(&tz);
                dt.format("%Z").to_string()
            }
        }
    }

    /// Wall-clock reading (naive ns) of instant `ns` in this zone.
    pub fn utc_to_wall(&self, ns: i64) -> i64 {
        match *self {
            Zone::Fixed(off) => ns.saturating_add(i64::from(off) * 1_000_000_000),
            Zone::Named(tz) => ns.saturating_add(i64::from(tz_offset_at(tz, ns)) * 1_000_000_000),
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

    /// Every instant whose wall reading is exactly `wall_ns`, sorted
    /// ascending: one for ordinary wall times, two inside a fall-back
    /// overlap, none inside a spring-forward gap. Used for zoned
    /// `SAMPLE BY` bucket boundaries, where the repeated fall-back
    /// hour must stay two distinct buckets labelled by their start
    /// instants.
    pub fn wall_candidates(&self, wall_ns: i64) -> Vec<i64> {
        match *self {
            Zone::Fixed(off) => {
                vec![wall_ns.saturating_sub(i64::from(off) * 1_000_000_000)]
            }
            Zone::Named(tz) => named_wall_candidates(tz, wall_ns),
        }
    }

    /// First instant whose wall reading is at or after `wall_ns`,
    /// for a `wall_ns` inside a spring-forward gap: that is the
    /// transition instant, where the wall clock jumps past the gap.
    /// (For ordinary wall times this is just the round-tripping
    /// instant; callers use it only for gap walls.) The wall reading
    /// is monotonic over the ±2 day window around a spring
    /// transition, so a binary search finds it.
    pub fn gap_boundary_instant(&self, wall_ns: i64) -> i64 {
        let approx = self.wall_to_utc(wall_ns);
        let mut lo = approx.saturating_sub(2 * DAY_NS);
        let mut hi = approx.saturating_add(2 * DAY_NS);
        // Invariant: wall(lo) < wall_ns <= wall(hi) (checked by
        // construction for the offsets tzdata can produce; the
        // search degrades to the fold-0 instant if not).
        if self.utc_to_wall(lo) >= wall_ns || self.utc_to_wall(hi) < wall_ns {
            return approx;
        }
        while lo + 1 < hi {
            let mid = lo + (hi - lo) / 2;
            if self.utc_to_wall(mid) >= wall_ns {
                hi = mid;
            } else {
                lo = mid;
            }
        }
        hi
    }
}

const DAY_NS: i64 = NS_PER_DAY;

/// First instant year the compiled-in tzdata table does not cover:
/// `chrono-tz` transitions end at 2099, after which the table would
/// freeze the end-2099 offset forever. For instants from 2100 on we
/// apply the zone's recurring rule by mapping the instant to an
/// equivalent year inside 2000..=2099 with the identical calendar
/// (same weekday of Jan 1 and same leap flag — the Gregorian
/// calendar, and therefore every nth/last-weekday DST rule, repeats
/// exactly for such years). Verified against Python `zoneinfo` for
/// every month of every year to 2200 (30 zones) in
/// `tests/sql_timezones.rs`-adjacent unit tests.
const TZ_TABLE_LAST_YEAR: i64 = 2099;

fn is_leap_year(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

/// Weekday of Jan 1 of `year`, Sunday = 0. Day 0 (1970-01-01) was a
/// Thursday (= 4 with Sunday = 0).
fn jan1_weekday(year: i64) -> i64 {
    let days = crate::sql::value::days_from_civil(year, 1, 1);
    (days + 4).rem_euclid(7)
}

/// A year in 2000..=2099 whose calendar is identical to `year`'s
/// (same Jan-1 weekday and leap flag). The 28-year Gregorian cycle
/// inside 2000..=2099 covers every such class, so one always exists
/// for the years we map (asserted in tests for 2100..=2600).
///
/// The search runs *down* from 2099 so the match is the latest
/// equivalent year: every calendar class recurs within 28 years
/// inside 2001..=2099, so the result is ≥ 2072 and therefore falls
/// under each zone's modern recurring rules. (Searching up from
/// 2000 could land in a superseded rule era — e.g. pre-2007 US DST
/// starting in April instead of the second Sunday of March.)
fn equivalent_year(year: i64) -> i64 {
    let wd = jan1_weekday(year);
    let leap = is_leap_year(year);
    (2000..=2099)
        .rev()
        .find(|&y| is_leap_year(y) == leap && jan1_weekday(y) == wd)
        .unwrap_or(year)
}

/// Map an instant in year ≥ 2100 to the same month/day/time in the
/// equivalent in-table year; in-range instants are unchanged.
fn mapped_instant_ns(ns: i64) -> i64 {
    let (year, month, day, hour, minute, second, sub) = crate::sql::value::split_ns_pub(ns);
    if year <= TZ_TABLE_LAST_YEAR {
        return ns;
    }
    let ey = equivalent_year(year);
    let days = crate::sql::value::days_from_civil(ey, i64::from(month), i64::from(day));
    let secs = days
        .saturating_mul(86_400)
        .saturating_add(hour * 3600 + minute * 60 + second);
    secs.saturating_mul(1_000_000_000).saturating_add(sub)
}

/// Embedded IANA transition tables (tzdata **2026f**; regenerate
/// with `scripts/gen_tzdata.py`). chrono-tz 0.10.4's prebuilt tables
/// diverge from IANA in LMT-era and some post-2026 rules (review
/// tz3/T1: matches neither tzdata 2025b nor 2026f), so named-zone
/// offsets come from these tables — explicit transitions to ~2038
/// plus the TZif POSIX footer evaluated for later instants. Zones
/// absent from the blob fall back to chrono-tz.
static TZDATA: &[u8] = include_bytes!("tzdata.bin");

struct BlobZone {
    footer: String,
    types: Vec<(i32, bool, String)>,
    init: usize,
    transitions: Vec<(i64, usize)>,
}

fn blob_index() -> &'static [(String, u32, u32)] {
    static INDEX: std::sync::OnceLock<Vec<(String, u32, u32)>> = std::sync::OnceLock::new();
    INDEX.get_or_init(|| {
        let mut v = Vec::new();
        if TZDATA.len() < 8 {
            return v;
        }
        let count = u32::from_le_bytes(TZDATA[4..8].try_into().unwrap()) as usize;
        let mut p = 8usize;
        for _ in 0..count {
            if p + 2 > TZDATA.len() {
                break;
            }
            let nl = u16::from_le_bytes(TZDATA[p..p + 2].try_into().unwrap()) as usize;
            p += 2;
            let name = String::from_utf8_lossy(&TZDATA[p..p + nl]).into_owned();
            p += nl;
            let off = u32::from_le_bytes(TZDATA[p..p + 4].try_into().unwrap());
            let len = u32::from_le_bytes(TZDATA[p + 4..p + 8].try_into().unwrap());
            p += 8;
            v.push((name, off, len));
        }
        v.sort();
        v
    })
}

fn blob_zone(name: &str) -> Option<std::sync::Arc<BlobZone>> {
    static CACHE: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<BlobZone>>>,
    > = std::sync::OnceLock::new();
    let cache = CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    if let Some(z) = cache.lock().ok().and_then(|m| m.get(name).cloned()) {
        return Some(z);
    }
    let idx = blob_index();
    let pos = idx
        .binary_search_by(|(n, _, _)| n.as_str().cmp(name))
        .ok()?;
    let (_, off, len) = idx[pos];
    let data = &TZDATA[off as usize..(off + len) as usize];
    let parse = |data: &[u8]| -> Option<BlobZone> {
        let mut p = 0usize;
        let rd8 = |d: &[u8], p: &mut usize| -> u8 {
            let v = d[*p];
            *p += 1;
            v
        };
        let fl = rd8(data, &mut p) as usize;
        let footer = String::from_utf8_lossy(&data[p..p + fl]).into_owned();
        p += fl;
        let nt = rd8(data, &mut p) as usize;
        let mut types = Vec::with_capacity(nt);
        for _ in 0..nt {
            let o = i32::from_le_bytes(data[p..p + 4].try_into().ok()?);
            p += 4;
            let d = rd8(data, &mut p) != 0;
            let al = u16::from_le_bytes(data[p..p + 2].try_into().ok()?) as usize;
            p += 2;
            let ab = String::from_utf8_lossy(&data[p..p + al]).into_owned();
            p += al;
            types.push((o, d, ab));
        }
        let init = rd8(data, &mut p) as usize;
        let ntr = u32::from_le_bytes(data[p..p + 4].try_into().ok()?) as usize;
        p += 4;
        let mut transitions = Vec::with_capacity(ntr);
        for _ in 0..ntr {
            let e = i64::from_le_bytes(data[p..p + 8].try_into().ok()?);
            p += 8;
            let ti = rd8(data, &mut p) as usize;
            transitions.push((e, ti));
        }
        Some(BlobZone {
            footer,
            types,
            init,
            transitions,
        })
    };
    let zone = std::sync::Arc::new(parse(data)?);
    if let Ok(mut m) = cache.lock() {
        m.insert(name.to_string(), zone.clone());
    }
    Some(zone)
}

/// Parse a POSIX TZ offset (`5`, `-5:30`, `+05:30:15`) into signed
/// seconds *as written*; POSIX offsets are inverted vs UTC offsets.
fn parse_posix_offset(s: &str) -> Option<(i64, usize)> {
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

fn parse_posix_abbrev(s: &str) -> Option<(String, usize)> {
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
enum TzRule {
    MonthWeekDay { month: i64, week: i64, weekday: i64 },
    JulianDay { day: i64 }, // Jn: 1..365, Feb 29 ignored
    DayOfYear { day: i64 }, // n: 0-based, leap counted
}

fn parse_tz_rule(s: &str) -> Option<(TzRule, i64, usize)> {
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

fn tz_rule_epoch(rule: TzRule, time_sec: i64, year: i64, utc_off_before: i32) -> i64 {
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

/// Abbreviation from a POSIX footer for the given UTC offset.
fn footer_abbrev(footer: &str, off: i32) -> Option<String> {
    let s = footer.trim();
    let (std_ab, i) = parse_posix_abbrev(s)?;
    let (std_val, used) = parse_posix_offset(&s[i..])?;
    let std_off = -(std_val as i32);
    let rest = &s[i + used..];
    if rest.is_empty() {
        return Some(std_ab);
    }
    let (dst_ab, i2) = parse_posix_abbrev(rest)?;
    let rest2 = &rest[i2..];
    let dst_val = if rest2.starts_with(',') || rest2.is_empty() {
        std_val - 3600
    } else {
        parse_posix_offset(rest2)?.0
    };
    let dst_off = -(dst_val as i32);
    Some(if off == dst_off && off != std_off {
        dst_ab
    } else {
        std_ab
    })
}

/// UTC offset from a TZif POSIX footer at `epoch_sec`.
fn footer_offset(footer: &str, epoch_sec: i64) -> Option<i32> {
    let s = footer.trim();
    if s.is_empty() {
        return None;
    }
    let (_, i) = parse_posix_abbrev(s)?;
    let (std_val, used) = parse_posix_offset(&s[i..])?;
    let std_off = -(std_val as i32);
    let rest = &s[i + used..];
    if rest.is_empty() {
        return Some(std_off);
    }
    let (_, i2) = parse_posix_abbrev(rest)?;
    let rest2 = &rest[i2..];
    let (dst_val, used2) = if rest2.starts_with(',') || rest2.is_empty() {
        (std_val - 3600, 0)
    } else {
        parse_posix_offset(rest2)?
    };
    let dst_off = -(dst_val as i32);
    let rules = &rest2[used2..];
    if rules.is_empty() {
        // DST abbrev but no rules: tzfiles written by zic always
        // carry rules; fall back to the US default rule.
        return footer_offset(&format!("{s},M3.2.0/2,M11.1.0/2"), epoch_sec);
    }
    let rules = rules.strip_prefix(',')?;
    let (start_rule, start_time, n1) = parse_tz_rule(rules)?;
    let rem = rules[n1..].strip_prefix(',')?;
    let (end_rule, end_time, _) = parse_tz_rule(rem)?;
    let ns = epoch_sec.saturating_mul(1_000_000_000);
    let year = crate::sql::value::split_ns_pub(ns).0;
    let mut events: Vec<(i64, bool)> = Vec::new(); // (epoch, is_start)
    for y in year - 1..=year + 1 {
        // The start time is written in the pre-transition (std)
        // offset, the end time in DST.
        events.push((tz_rule_epoch(start_rule, start_time, y, std_off), true));
        events.push((tz_rule_epoch(end_rule, end_time, y, dst_off), false));
    }
    events.sort();
    let mut dst = false;
    for (e, is_start) in &events {
        if epoch_sec >= *e {
            dst = *is_start;
        } else {
            break;
        }
    }
    Some(if dst { dst_off } else { std_off })
}

/// Offset at `epoch_sec` from the embedded tables, if the zone is
/// present. Explicit transitions, then the POSIX footer.
fn blob_offset_at(name: &str, epoch_sec: i64) -> Option<i32> {
    let zone = blob_zone(name)?;
    let i = zone.transitions.partition_point(|(e, _)| *e <= epoch_sec);
    if i == 0 {
        return zone.types.get(zone.init).map(|t| t.0);
    }
    if i < zone.transitions.len() {
        return zone.types.get(zone.transitions[i - 1].1).map(|t| t.0);
    }
    // at/after the last explicit transition: footer governs
    if let Some(off) = footer_offset(&zone.footer, epoch_sec) {
        return Some(off);
    }
    zone.types.get(zone.transitions[i - 1].1).map(|t| t.0)
}

/// Named-zone offset at `ns`: embedded 2026f tables first, chrono-tz
/// (with the ≥2100 recurring-rule mapping) as fallback.
fn tz_offset_at(tz: chrono_tz::Tz, ns: i64) -> i32 {
    if tz == chrono_tz::Tz::UTC {
        return 0;
    }
    if let Some(off) = blob_offset_at(tz.name(), ns.div_euclid(1_000_000_000)) {
        return off;
    }
    let dt = DateTime::<Utc>::from_timestamp_nanos(mapped_instant_ns(ns)).with_timezone(&tz);
    dt.offset().fix().local_minus_utc()
}

/// Sampled-probe resolution for a named zone. Candidate offsets are
/// sampled around the wall time; any candidate that round-trips is a
/// real interpretation (one for ordinary times, two in an overlap —
/// the earlier instant wins). When none round-trips the wall time is
/// in a gap, and PostgreSQL uses the pre-transition offset.
fn named_wall_to_utc(tz: chrono_tz::Tz, wall_ns: i64) -> i64 {
    // Probe through the ≥2100-aware Zone methods so wall times past
    // the compiled table resolve by the recurring rule too.
    let zone = Zone::Named(tz);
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
        let off = zone.offset_at(wall_ns.saturating_add(*p));
        max_off = max_off.max(off);
        let cand = wall_ns - i64::from(off) * 1_000_000_000;
        if zone.utc_to_wall(cand) == wall_ns {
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
    let pre = zone.offset_at(wall_ns - i64::from(max_off) * 1_000_000_000 - 1_000_000_000);
    wall_ns - i64::from(pre) * 1_000_000_000
}

/// All round-tripping instants for `wall_ns` in a named zone (see
/// [`Zone::wall_candidates`]): the same sampled-probe scan
/// [`named_wall_to_utc`] uses, collecting every distinct candidate
/// instead of only the earliest.
fn named_wall_candidates(tz: chrono_tz::Tz, wall_ns: i64) -> Vec<i64> {
    let zone = Zone::Named(tz);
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
    let mut out: Vec<i64> = Vec::new();
    for p in probes.iter() {
        let off = zone.offset_at(wall_ns.saturating_add(*p));
        let cand = wall_ns.saturating_sub(i64::from(off) * 1_000_000_000);
        if zone.utc_to_wall(cand) == wall_ns && !out.contains(&cand) {
            out.push(cand);
        }
    }
    out.sort_unstable();
    out
}

/// Error for an unrecognized zone: PostgreSQL raises
/// `22023` (`invalid_parameter_value`) with this message shape
/// (`time zone "X" not recognized`); the wire mapping keys on the
/// `not recognized` wording.
pub fn zone_error(name: &str) -> Error {
    Error::TypeError(format!("time zone {name:?} not recognized"))
}

/// PostgreSQL timezone abbreviations, resolved as *fixed* offsets
/// (as in PG: `CET` is always +01, never the DST-aware Europe/CET
/// zone). Offsets are the tzdb abbreviation values PG ships. This
/// table is checked before IANA zone names, matching PG precedence
/// for names that are both (`CET`, `WET`, `EST`, …).
const ZONE_ABBREVIATIONS: &[(&str, i32)] = &[
    ("ACDT", 10 * 3600 + 1800),
    ("ACST", 9 * 3600 + 1800),
    ("ACT", -5 * 3600),
    ("ADT", -3 * 3600),
    ("AEST", 10 * 3600),
    ("AEDT", 11 * 3600),
    ("AKDT", -8 * 3600),
    ("AKST", -9 * 3600),
    ("ALMT", 6 * 3600),
    ("AMST", -4 * 3600),
    ("AMT", -4 * 3600),
    ("ART", -3 * 3600),
    ("AST", -4 * 3600),
    ("AWST", 8 * 3600),
    ("AZOT", -3600),
    ("AZT", 4 * 3600),
    ("BDT", 6 * 3600),
    ("BIOT", 6 * 3600),
    ("BIT", -12 * 3600),
    ("BOT", -4 * 3600),
    ("BRST", -3 * 3600),
    ("BRT", -3 * 3600),
    ("BST", 3600),
    ("BTT", 6 * 3600),
    ("CAT", 2 * 3600),
    ("CCT", 6 * 3600 + 1800),
    ("CDT", -5 * 3600),
    ("CEST", 2 * 3600),
    ("CET", 3600),
    ("CHADT", 12 * 3600 + 2700),
    ("CHAST", 12 * 3600 + 2700),
    ("CHOT", 8 * 3600),
    ("CHST", 10 * 3600),
    ("CHUT", 10 * 3600),
    ("CIT", 7 * 3600),
    ("CKT", -10 * 3600),
    ("CLST", -3 * 3600),
    ("CLT", -4 * 3600),
    ("COST", -4 * 3600),
    ("COT", -5 * 3600),
    ("CST", -6 * 3600),
    ("CVT", -3600),
    ("CWST", 8 * 3600),
    ("CXT", 7 * 3600),
    ("DAVT", 7 * 3600),
    ("DDUT", 11 * 3600),
    ("DFT", 3600),
    ("EASST", -5 * 3600),
    ("EAST", -6 * 3600),
    ("EAT", 3 * 3600),
    ("ECT", -5 * 3600),
    ("EDT", -4 * 3600),
    ("EEST", 3 * 3600),
    ("EET", 2 * 3600),
    ("EGST", 0),
    ("EGT", -3600),
    ("EIT", 9 * 3600),
    ("EST", -5 * 3600),
    ("FET", 3 * 3600),
    ("FJT", 12 * 3600),
    ("FKST", -3 * 3600),
    ("FKT", -4 * 3600),
    ("FNT", -2 * 3600),
    ("GALT", -6 * 3600),
    ("GAMT", -9 * 3600),
    ("GET", 4 * 3600),
    ("GFT", -3 * 3600),
    ("GILT", 12 * 3600),
    ("GIT", -6 * 3600),
    ("GST", 4 * 3600),
    ("HADT", -9 * 3600),
    ("HAEC", 2 * 3600),
    ("HAST", -10 * 3600),
    ("HKT", 8 * 3600),
    ("HMT", 5 * 3600),
    ("HOVST", 8 * 3600),
    ("HOVT", 7 * 3600),
    ("ICT", 7 * 3600),
    ("IDT", 3 * 3600),
    ("IRDT", 4 * 3600 + 1800),
    ("IRKT", 8 * 3600),
    ("IRST", 3 * 3600 + 1800),
    ("IST", 5 * 3600 + 1800),
    ("JST", 9 * 3600),
    ("KGT", 6 * 3600),
    ("KRAT", 7 * 3600),
    ("KRET", 6 * 3600 + 1800),
    ("KST", 9 * 3600),
    ("LHST", 10 * 3600 + 1800),
    ("LINT", 14 * 3600),
    ("MAGT", 11 * 3600),
    ("MAWT", 5 * 3600),
    ("MDT", -6 * 3600),
    ("MET", 3600),
    ("MEST", 2 * 3600),
    ("MHT", 12 * 3600),
    ("MIST", 11 * 3600),
    ("MIT", -(9 * 3600 + 1800)),
    ("MMT", 6 * 3600 + 1800),
    ("MSK", 3 * 3600),
    ("MST", -7 * 3600),
    ("MUT", 4 * 3600),
    ("MVT", 5 * 3600),
    ("MYT", 8 * 3600),
    ("NCT", 11 * 3600),
    ("NDT", -(2 * 3600 + 1800)),
    ("NFT", -(3 * 3600 + 1800)),
    ("NOVT", 7 * 3600),
    ("NPT", 5 * 3600 + 2700),
    ("NST", -(3 * 3600 + 1800)),
    ("NUT", -11 * 3600),
    ("NZDT", 13 * 3600),
    ("NZST", 12 * 3600),
    ("OMST", 6 * 3600),
    ("ORAT", 5 * 3600),
    ("PDT", -7 * 3600),
    ("PET", -5 * 3600),
    ("PETT", 12 * 3600),
    ("PGT", 10 * 3600),
    ("PHOT", 13 * 3600),
    ("PHT", 8 * 3600),
    ("PKT", 5 * 3600),
    ("PMDT", -2 * 3600),
    ("PMST", -3 * 3600),
    ("PONT", 11 * 3600),
    ("PST", -8 * 3600),
    ("RET", 4 * 3600),
    ("ROTT", -3 * 3600),
    ("SAKT", 11 * 3600),
    ("SAMT", 4 * 3600),
    ("SAST", 2 * 3600),
    ("SBT", 11 * 3600),
    ("SCT", 4 * 3600),
    ("SDT", -10 * 3600),
    ("SGT", 8 * 3600),
    ("SLST", 5 * 3600 + 1800),
    ("SRET", 11 * 3600),
    ("SRT", -3 * 3600),
    ("SST", -11 * 3600),
    ("SYOT", 3 * 3600),
    ("TAHT", -10 * 3600),
    ("TFT", 5 * 3600),
    ("TJT", 5 * 3600),
    ("TKT", 13 * 3600),
    ("TLT", 9 * 3600),
    ("TMT", 5 * 3600),
    ("TOT", 13 * 3600),
    ("TRT", -3 * 3600),
    ("TVT", 12 * 3600),
    ("ULAST", 9 * 3600),
    ("ULAT", 8 * 3600),
    ("UYST", -2 * 3600),
    ("UYT", -3 * 3600),
    ("UZT", 5 * 3600),
    ("VET", -4 * 3600),
    ("VLAT", 10 * 3600),
    ("VOLT", 4 * 3600),
    ("VOST", 6 * 3600),
    ("VUT", 11 * 3600),
    ("WAKT", 12 * 3600),
    ("WAST", 2 * 3600),
    ("WAT", 3600),
    ("WEST", 3600),
    ("WET", 0),
    ("WIT", 7 * 3600),
    ("WST", 13 * 3600),
];

/// IANA link names `chrono-tz` does not carry by that spelling,
/// mapped to the canonical zone. (PG accepts all tzdb link names;
/// `localtime` is deliberately *not* mapped — it names the host's
/// zone file, and this engine has no OS tzdata by design. See
/// USER-GUIDE.)
const ZONE_ALIASES: &[(&str, chrono_tz::Tz)] = &[
    ("Pacific/Chatham_Islands", chrono_tz::Tz::Pacific__Chatham),
    ("Asia/Calcutta", chrono_tz::Tz::Asia__Kolkata),
];

/// Canonical display name of a zone, as PostgreSQL's `SHOW TIME
/// ZONE` reports it: the IANA name, or a fixed `±HH[:MM]` offset.
pub fn canonical_zone_name(zone: Zone) -> String {
    match zone {
        Zone::Named(tz) => tz.to_string(),
        Zone::Fixed(off) => format_offset(off),
    }
}

/// Parse a zone name the way PostgreSQL accepts one: an IANA name
/// (`America/New_York`, `Europe/London`, `Etc/GMT+5`), `UTC`/`GMT`,
/// POSIX-style names present in the IANA database (`EST5EDT`), a
/// fixed offset (`+05:30`, `-0500`, `+05`), a timezone abbreviation
/// (fixed offset, checked after IANA zone names, as in PG), or an IANA
/// link name `chrono-tz` spells differently. Names with surrounding
/// whitespace are refused, as in PG. One pair of surrounding quotes
/// (from callers that pass SQL-literal text) is stripped.
pub fn parse_zone(name: &str) -> Result<Zone> {
    let bytes = name.as_bytes();
    let raw = if bytes.len() >= 2
        && ((bytes[0] == b'\'' && bytes[bytes.len() - 1] == b'\'')
            || (bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"'))
    {
        &name[1..name.len() - 1]
    } else {
        name
    };
    if raw.is_empty() || raw != raw.trim() {
        return Err(zone_error(name));
    }
    let upper = raw.to_ascii_uppercase();
    if matches!(
        upper.as_str(),
        "UTC" | "GMT" | "Z" | "Etc/UTC" | "Etc/GMT" | "UNIVERSAL" | "ZULU"
    ) {
        return Ok(Zone::utc());
    }
    if upper == "FACTORY" {
        return Ok(Zone::Fixed(0));
    }
    // IANA zone names are tried before the abbreviation table
    // (PostgreSQL loads a tzdata zone file named e.g. `CET` — with
    // DST rules — and only falls back to fixed-offset abbreviations
    // like `EDT` when no zone file matches; review tz3/T1 grid).
    for &(alias, tz) in ZONE_ALIASES {
        if alias.eq_ignore_ascii_case(raw) {
            return Ok(Zone::Named(tz));
        }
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
    // Abbreviation fallback (fixed offsets) for names with no IANA
    // zone file (`EDT`, `BST`, `IST`, ...).
    if raw.bytes().all(|b| b.is_ascii_alphabetic()) {
        if let Some(&(_, off)) = ZONE_ABBREVIATIONS.iter().find(|(a, _)| *a == upper) {
            return Ok(Zone::Fixed(off));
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
    /// Parsed zone mirroring `SESSION_ZONE_NAME` (kept in sync by
    /// every mutation site). Lets parallel-task entry compare
    /// without allocating, and `current_zone` skip the name parse.
    static SESSION_ZONE_VALUE: std::cell::Cell<Option<Zone>> =
        const { std::cell::Cell::new(None) };
}

/// The session zone name as last set (default `UTC`).
pub fn current_zone_name() -> String {
    SESSION_ZONE_NAME.with(|z| z.borrow().clone())
}

/// The session zone.
pub fn current_zone() -> Zone {
    if let Some(zone) = SESSION_ZONE_VALUE.with(|v| v.get()) {
        return zone;
    }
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
    SESSION_ZONE_VALUE.with(|v| v.set(Some(zone)));
    zone
}

/// Set the session zone (validating first). Used by the embedded
/// `SET TIME ZONE` statement handling.
pub fn set_current_zone(name: &str) -> Result<()> {
    // Store the canonical name so SHOW echoes PG-style spelling
    // (`asia/kolkata` → `Asia/Kolkata`, `+05` → `+05`).
    let zone = parse_zone(name)?;
    let canonical = canonical_zone_name(zone);
    SESSION_ZONE_NAME.with(|z| *z.borrow_mut() = canonical);
    SESSION_ZONE_CACHE.with(|c| c.set(None));
    SESSION_ZONE_VALUE.with(|v| v.set(Some(zone)));
    Ok(())
}

/// RAII guard entering a session zone on this thread (the pgwire
/// server wraps each blocking engine call in it).
pub struct ZoneGuard {
    prev: Option<String>,
    prev_value: Option<Zone>,
}

impl Drop for ZoneGuard {
    fn drop(&mut self) {
        let Some(prev) = self.prev.take() else {
            return;
        };
        SESSION_ZONE_NAME.with(|z| *z.borrow_mut() = prev);
        SESSION_ZONE_CACHE.with(|c| c.set(None));
        SESSION_ZONE_VALUE.with(|v| v.set(self.prev_value.take()));
    }
}

/// Enter `name` as the session zone on this thread until drop.
pub fn enter_zone(name: &str) -> ZoneGuard {
    let prev =
        SESSION_ZONE_NAME.with(|z| std::mem::replace(&mut *z.borrow_mut(), name.to_string()));
    let prev_value = SESSION_ZONE_VALUE.with(|v| v.get());
    SESSION_ZONE_CACHE.with(|c| c.set(None));
    SESSION_ZONE_VALUE.with(|v| v.set(parse_zone(name).ok()));
    ZoneGuard {
        prev: Some(prev),
        prev_value,
    }
}

/// Enter an already-parsed [`Zone`] on this thread until drop.
/// Parallel (rayon) task closures capture the query's zone at
/// dispatch time and enter it like this, because pool threads do
/// not inherit the dispatching thread's thread-local session zone
/// (multi-partition scans silently fell back to UTC otherwise).
/// No-op (and allocation-free) when this thread already has the
/// zone entered, which is the common case for back-to-back tasks
/// of one query on one pool thread.
pub fn enter_zone_value(zone: Zone) -> ZoneGuard {
    if SESSION_ZONE_VALUE.with(|v| v.get()) == Some(zone) {
        return ZoneGuard {
            prev: None,
            prev_value: None,
        };
    }
    enter_zone(&canonical_zone_name(zone))
}

// ---------------------------------------------------------------------------
// Calendar helpers in a zone
// ---------------------------------------------------------------------------

/// `date_trunc(unit, instant)` in `zone`: convert to the zone wall
/// clock, truncate there, convert back with PostgreSQL's rules.
///
/// The truncated wall time can be ambiguous (inside a fall-back
/// overlap): the result is the occurrence PostgreSQL picks — the
/// latest candidate instant that is not after the source instant
/// (so `01:30 EST` truncates the hour to `01:00 EST` = 06:00 UTC,
/// not to the EDT occurrence at 05:00 UTC). Inside a spring-forward
/// gap no candidate exists and the fold=0 (pre-transition offset)
/// reading applies, exactly like `wall_to_utc`.
pub fn date_trunc_in_zone(unit: &str, instant_ns: i64, zone: Zone) -> Result<i64> {
    if let Some(v) = date_trunc_in_zone_fast(unit, instant_ns, zone)? {
        return Ok(v);
    }
    let wall = zone.utc_to_wall(instant_ns);
    let trunc = date_trunc_ns(unit, wall)?;
    let mut best: Option<i64> = None;
    for cand in zone.wall_candidates(trunc) {
        if cand <= instant_ns {
            best = Some(match best {
                Some(b) => b.max(cand),
                None => cand,
            });
        }
    }
    Ok(match best {
        Some(b) => b,
        None => zone.wall_to_utc(trunc),
    })
}

/// Cheap `date_trunc` kernel: `Some(result)` when the obvious
/// candidate (the truncated wall read with the instant's own offset)
/// round-trips and is not after the instant — the overwhelmingly
/// common case, including both occurrences of a repeated fall-back
/// hour. `None` means the caller must take the full
/// candidate-enumerating path in [`date_trunc_in_zone`]. This is the
/// per-row fast path that keeps zoned `date_trunc` GROUP BY at
/// plain-timestamp speed (a couple of offset lookups instead of the
/// sampled probes of a full wall resolution).
pub fn date_trunc_in_zone_fast(unit: &str, instant_ns: i64, zone: Zone) -> Result<Option<i64>> {
    // UTC is Named (for abbreviation/canonical-name fidelity) but its
    // offset is identically zero, so it takes the Fixed euclid path.
    // (Round-3 perf recheck: the Named arm's per-row blob lookups made
    // zoned GROUP BY truncation ~30x slower than the tz2 baseline.)
    let zone = match zone {
        Zone::Named(chrono_tz::Tz::UTC) => Zone::Fixed(0),
        z => z,
    };
    match zone {
        Zone::Fixed(off) => {
            let off_ns = i64::from(off) * 1_000_000_000;
            let shifted = instant_ns.saturating_add(off_ns);
            // Sub-day units (and days, which are epoch-aligned) are
            // pure euclid divisions in the shifted frame — no civil
            // conversion needed. This is the hot GROUP BY path.
            let span: Option<i64> = match unit.trim().to_ascii_lowercase().as_str() {
                "day" | "days" => Some(86_400_000_000_000),
                "hour" | "hours" => Some(3_600_000_000_000),
                "minute" | "minutes" => Some(60_000_000_000),
                "second" | "seconds" => Some(1_000_000_000),
                "millisecond" | "milliseconds" => Some(1_000_000),
                "microsecond" | "microseconds" => Some(1_000),
                _ => None,
            };
            let trunc = match span {
                Some(span) => shifted.div_euclid(span) * span,
                None => date_trunc_ns(unit, shifted)?,
            };
            Ok(Some(trunc.saturating_sub(off_ns)))
        }
        Zone::Named(_) => {
            let wall = zone.utc_to_wall(instant_ns);
            let trunc = date_trunc_ns(unit, wall)?;
            let off_ns = i64::from(zone.offset_at(instant_ns)) * 1_000_000_000;
            let cand = trunc.saturating_sub(off_ns);
            if cand <= instant_ns && zone.utc_to_wall(cand) == trunc {
                Ok(Some(cand))
            } else {
                Ok(None)
            }
        }
    }
}

/// Extract a field from an instant as a `TIMESTAMPTZ` in `zone`
/// (PostgreSQL session-zone semantics), except `epoch` (the true
/// UTC epoch seconds, zone-independent) and `timezone` (the zone
/// offset in seconds). `apply_wall` operates on wall nanoseconds.
pub fn extract_from_instant(field: &str, instant_ns: i64, zone: Zone) -> Result<i64> {
    let f = field.trim().to_ascii_lowercase();
    match f.as_str() {
        "timezone" => Ok(i64::from(zone.offset_at(instant_ns))),
        // PostgreSQL truncates toward zero for both parts (C `%`/`/`).
        "timezone_hour" | "timezone_hours" => Ok(i64::from(zone.offset_at(instant_ns) / 3600)),
        "timezone_minute" | "timezone_minutes" => {
            Ok(i64::from((zone.offset_at(instant_ns) % 3600) / 60))
        }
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
}

/// Fractional-spill accumulator for interval parsing: calendar
/// fields accumulate as `f64` so fractional years/months/weeks/days
/// spill into smaller fields exactly as PostgreSQL does
/// (`1.5 days` = 1 day 12 h, `0.5 months` = 15 days).
#[derive(Default)]
struct IntervalAcc {
    months: f64,
    days: f64,
    ns: i64,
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
            (true, 'h') => acc.ns = acc.ns.checked_add((sv * 3600.0 * SEC).round() as i64)?,
            (true, 'm') => acc.ns = acc.ns.checked_add((sv * 60.0 * SEC).round() as i64)?,
            (true, 's') => acc.ns = acc.ns.checked_add((sv * SEC).round() as i64)?,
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
    let finish = |iv: PgInterval| if ago { iv.negated() } else { iv };
    // ISO 8601 duration form.
    {
        let body = stripped
            .strip_prefix('-')
            .or_else(|| stripped.strip_prefix('+'))
            .unwrap_or(stripped);
        if body.starts_with('p') {
            return parse_iso8601(stripped).map(finish);
        }
    }
    // SQL-standard `Y-M[-D]` form (optionally followed by a time part).
    if let Some((ymd, consumed)) = parse_ymd_prefix(stripped) {
        let rest = stripped[consumed..].trim();
        if rest.is_empty() {
            return Some(finish(ymd));
        }
        let tail = parse_interval_full(rest)?;
        return Some(finish(PgInterval {
            months: ymd.months.checked_add(tail.months)?,
            days: ymd.days.checked_add(tail.days)?,
            ns: ymd.ns.checked_add(tail.ns)?,
        }));
    }
    let lowered = stripped;
    // Clock form `[days ]HH:MM:SS[.fff]`. Signs are per-component
    // (SQL-standard input): `-3 -04:05:06` is -3 days and -04:05:06
    // (review tz3/T10; a whole-string sign must not be re-applied).
    if lowered.contains(':') && !lowered.contains(|c: char| c.is_ascii_alphabetic()) {
        let mut parts = lowered.split_whitespace();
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
        let clock_sign: i64 = if clock.starts_with('-') { -1 } else { 1 };
        let clock_body = clock.trim_start_matches(['-', '+']);
        let mut it = clock_body.split(':');
        let h: i64 = it.next()?.parse().ok()?;
        let m: i64 = it.next()?.parse().ok()?;
        // Seconds are optional (`12:34` is HH:MM, review tz3/T13).
        let sec_s = it.next().unwrap_or("0");
        if it.next().is_some() || !(0..60).contains(&m) || h < 0 {
            return None;
        }
        let (sec_i, frac_ns) = parse_sec_frac(sec_s)?;
        let ns_mag = h
            .checked_mul(3_600_000_000_000)?
            .checked_add(m.checked_mul(60_000_000_000)?)?
            .checked_add(sec_i.checked_mul(1_000_000_000)?.checked_add(frac_ns)?)?;
        return Some(finish(PgInterval {
            months: 0,
            days,
            ns: clock_sign.checked_mul(ns_mag)?,
        }));
    }
    let bytes = lowered.as_bytes();
    let mut acc = IntervalAcc::default();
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
            continue;
        }
        if !add_field(&mut acc, sign, num_text, unit)? {
            return None;
        }
        saw_any = true;
    }
    if saw_any {
        spill_interval(&acc).map(finish)
    } else {
        None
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

/// PostgreSQL `justify_days`: fold whole 30-day groups from the day
/// field into the month field, truncating toward zero (PG:
/// `justify_days('1 mon -45 days')` folds −45 d to −1 mon −15 d,
/// which then cancels the month inside `justify_interval`).
pub fn justify_days(iv: PgInterval) -> PgInterval {
    let adj = iv.days / 30;
    PgInterval {
        months: iv.months.saturating_add(adj),
        days: iv.days - adj * 30,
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

/// PostgreSQL `justify_interval`: justify hours into days first,
/// then days into months, then borrow across fields until months,
/// days and time all share one sign (PG `interval_justify` sign
/// adjustment): a month lends 30 days, a day lends 24 hours.
/// Examples: `'1 mon -3 hours'` → `29 days 21:00:00`;
/// `'3000 hours'` → `4 mons 5 days`; `'1 mon -45 days'` → `-15 days`.
pub fn justify_interval(iv: PgInterval) -> PgInterval {
    let mut iv = justify_days(justify_hours(iv));
    loop {
        let mut changed = false;
        while iv.months > 0 && iv.days < 0 {
            iv.months -= 1;
            iv.days += 30;
            changed = true;
        }
        while iv.months < 0 && iv.days > 0 {
            iv.months += 1;
            iv.days -= 30;
            changed = true;
        }
        while iv.days > 0 && iv.ns < 0 {
            iv.days -= 1;
            iv.ns += NS_PER_DAY;
            changed = true;
        }
        while iv.days < 0 && iv.ns > 0 {
            iv.days += 1;
            iv.ns -= NS_PER_DAY;
            changed = true;
        }
        while iv.months > 0 && iv.ns < 0 {
            iv.months -= 1;
            iv.days += 30;
            changed = true;
        }
        while iv.months < 0 && iv.ns > 0 {
            iv.months += 1;
            iv.days -= 30;
            changed = true;
        }
        if !changed {
            break;
        }
    }
    iv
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

/// Fixed-offset zone name for `SET TIME ZONE INTERVAL '...'` (the
/// PostgreSQL interval form): the interval must be a whole-second
/// time/days value (no months) within ±16 h. Returns the canonical
/// `±HH[:MM]` name, or `None` if `text` is not that form / is out of
/// range. `text` may be the raw remainder (`INTERVAL '5 hours'`) or
/// the already-unquoted literal.
pub fn zone_name_from_interval_text(text: &str) -> Option<String> {
    let t = text.trim().trim_end_matches(';').trim();
    // Only the keyword form (`INTERVAL '5 hours'`) qualifies: a bare
    // string such as `'5 hours'` is a zone *name* PostgreSQL rejects,
    // and `+05` must not be re-read as a 5-second interval.
    let t = if t.len() >= 8 && t[..8].eq_ignore_ascii_case("interval") {
        let rest = t[8..].trim_start().strip_prefix('\'')?;
        rest.strip_suffix('\'')?
    } else {
        return None;
    };
    let iv = parse_interval_full(t)?;
    if iv.months != 0 {
        return None;
    }
    let total_ns = iv.days.checked_mul(NS_PER_DAY)?.checked_add(iv.ns)?;
    if total_ns % 1_000_000_000 != 0 {
        return None;
    }
    let secs = total_ns / 1_000_000_000;
    if !(-16 * 3600..16 * 3600).contains(&secs) {
        return None;
    }
    Some(format_offset(secs as i32))
}

/// PostgreSQL `intervalstyle` values (review tz3/T4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntervalStyle {
    Postgres,
    PostgresVerbose,
    SqlStandard,
    Iso8601,
}

impl IntervalStyle {
    pub fn parse(s: &str) -> Option<IntervalStyle> {
        match s.trim().to_ascii_lowercase().as_str() {
            "postgres" => Some(IntervalStyle::Postgres),
            "postgres_verbose" => Some(IntervalStyle::PostgresVerbose),
            "sql_standard" => Some(IntervalStyle::SqlStandard),
            "iso_8601" => Some(IntervalStyle::Iso8601),
            _ => None,
        }
    }
    pub fn canonical(self) -> &'static str {
        match self {
            IntervalStyle::Postgres => "postgres",
            IntervalStyle::PostgresVerbose => "postgres_verbose",
            IntervalStyle::SqlStandard => "sql_standard",
            IntervalStyle::Iso8601 => "iso_8601",
        }
    }
}

thread_local! {
    static SESSION_INTERVAL_STYLE: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

pub fn current_interval_style() -> IntervalStyle {
    match SESSION_INTERVAL_STYLE.with(|c| c.get()) {
        1 => IntervalStyle::PostgresVerbose,
        2 => IntervalStyle::SqlStandard,
        3 => IntervalStyle::Iso8601,
        _ => IntervalStyle::Postgres,
    }
}

pub struct IntervalStyleGuard {
    prev: IntervalStyle,
}

impl Drop for IntervalStyleGuard {
    fn drop(&mut self) {
        set_current_interval_style(self.prev);
    }
}

/// Enter an intervalstyle on this thread until drop (pgwire dispatch).
pub fn enter_interval_style(style: IntervalStyle) -> IntervalStyleGuard {
    let prev = current_interval_style();
    set_current_interval_style(style);
    IntervalStyleGuard { prev }
}

pub fn set_current_interval_style(style: IntervalStyle) {
    SESSION_INTERVAL_STYLE.with(|c| {
        c.set(match style {
            IntervalStyle::Postgres => 0,
            IntervalStyle::PostgresVerbose => 1,
            IntervalStyle::SqlStandard => 2,
            IntervalStyle::Iso8601 => 3,
        })
    });
}

/// Validate + canonicalise a `datestyle` value (`ISO, MDY`, `SQL`,
/// `German, DMY`, ...). Returns the canonical SHOW spelling.
pub fn canonical_datestyle(s: &str) -> Option<String> {
    let mut style: Option<&str> = None;
    let mut order = "MDY";
    for part in s.split(',') {
        for tok in part.split_whitespace() {
            match tok.to_ascii_lowercase().as_str() {
                t @ ("iso" | "sql" | "postgres" | "german") => {
                    if style.is_some() {
                        return None;
                    }
                    style = Some(match t {
                        "iso" => "ISO",
                        "sql" => "SQL",
                        "postgres" => "Postgres",
                        _ => "German",
                    });
                }
                t @ ("mdy" | "dmy" | "ydm") => {
                    order = match t {
                        "mdy" => "MDY",
                        "dmy" => "DMY",
                        _ => "YMD",
                    };
                    if t == "ydm" {
                        order = "YMD";
                    }
                }
                _ => return None,
            }
        }
    }
    style.map(|st| format!("{st}, {order}"))
}

thread_local! {
    static SESSION_DATESTYLE: RefCell<String> = RefCell::new("ISO, MDY".to_string());
}

pub fn current_datestyle() -> String {
    SESSION_DATESTYLE.with(|s| s.borrow().clone())
}

pub fn set_current_datestyle(s: &str) {
    SESSION_DATESTYLE.with(|v| *v.borrow_mut() = s.to_string());
}

/// Validate an `intervalstyle` value; returns its canonical name.
pub fn canonical_intervalstyle(s: &str) -> Option<String> {
    IntervalStyle::parse(s).map(|st| st.canonical().to_string())
}

/// Render an interval in the session intervalstyle (review tz3/T4).
pub fn format_interval_pg(iv: PgInterval) -> String {
    match current_interval_style() {
        IntervalStyle::Postgres => format_interval_postgres(iv),
        IntervalStyle::PostgresVerbose => format_interval_verbose(iv),
        IntervalStyle::SqlStandard => format_interval_sql_standard(iv),
        IntervalStyle::Iso8601 => format_interval_iso8601(iv),
    }
}

fn frac_str(sub: u64) -> String {
    if sub == 0 {
        return String::new();
    }
    let mut f = format!("{sub:09}");
    while f.ends_with('0') {
        f.pop();
    }
    format!(".{f}")
}

fn format_interval_sql_standard(iv: PgInterval) -> String {
    let years = iv.months / 12;
    let mons = iv.months % 12;
    let ym = if iv.months < 0 {
        format!("{}-{}", years, mons.unsigned_abs())
    } else {
        format!("{years}-{mons}")
    };
    let t = iv.ns;
    let neg = t < 0;
    let a = (t as i128).unsigned_abs();
    let secs = a / 1_000_000_000;
    let (h, mi, se) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    let frac = frac_str((a % 1_000_000_000) as u64);
    format!(
        "{ym} {} {}{}:{:02}:{:02}{frac}",
        iv.days,
        if neg { "-" } else { "" },
        h,
        mi,
        se
    )
}

fn format_interval_iso8601(iv: PgInterval) -> String {
    let all_neg =
        iv.months <= 0 && iv.days <= 0 && iv.ns <= 0 && (iv.months < 0 || iv.days < 0 || iv.ns < 0);
    let mut out = String::from(if all_neg { "-P" } else { "P" });
    let sgn = |neg: bool| if neg && !all_neg { "-" } else { "" };
    let years = iv.months / 12;
    let mons = iv.months % 12;
    if years != 0 {
        out.push_str(&format!("{}{}Y", sgn(years < 0), years.unsigned_abs()));
    }
    if mons != 0 {
        out.push_str(&format!("{}{}M", sgn(mons < 0), mons.unsigned_abs()));
    }
    if iv.days != 0 {
        out.push_str(&format!("{}{}D", sgn(iv.days < 0), iv.days.unsigned_abs()));
    }
    let t = iv.ns;
    let a = (t as i128).unsigned_abs();
    let secs = a / 1_000_000_000;
    let (h, mi, se) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    let sub = (a % 1_000_000_000) as u64;
    if iv.ns != 0 || out == "P" || out == "-P" {
        out.push('T');
        if h != 0 {
            out.push_str(&format!("{}{}H", sgn(t < 0), h));
        }
        if mi != 0 {
            out.push_str(&format!("{}M", mi));
        }
        if se != 0 || sub != 0 || (h == 0 && mi == 0) {
            out.push_str(&format!("{se}{}S", frac_str(sub)));
        }
    }
    out
}

fn format_interval_verbose(iv: PgInterval) -> String {
    let all_neg =
        iv.months <= 0 && iv.days <= 0 && iv.ns <= 0 && (iv.months < 0 || iv.days < 0 || iv.ns < 0);
    let abs = if all_neg {
        PgInterval {
            months: -iv.months,
            days: -iv.days,
            ns: -iv.ns,
        }
    } else {
        iv
    };
    let mut parts: Vec<String> = vec!["@".to_string()];
    let years = abs.months / 12;
    let mons = abs.months % 12;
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
    if abs.days != 0 {
        parts.push(format!(
            "{} {}",
            abs.days,
            if abs.days.abs() == 1 { "day" } else { "days" }
        ));
    }
    let t = abs.ns;
    let a = (t as i128).unsigned_abs();
    let secs = a / 1_000_000_000;
    let (h, mi, se) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    let sub = (a % 1_000_000_000) as u64;
    let tsign = if t < 0 { "-" } else { "" };
    if h != 0 {
        parts.push(format!(
            "{tsign}{h} {}",
            if h == 1 { "hour" } else { "hours" }
        ));
    }
    if mi != 0 {
        parts.push(format!("{mi} {}", if mi == 1 { "min" } else { "mins" }));
    }
    if se != 0 || sub != 0 {
        parts.push(format!(
            "{se}{} {}",
            frac_str(sub),
            if se == 1 && sub == 0 { "sec" } else { "secs" }
        ));
    }
    if parts.len() == 1 {
        parts.push("0 secs".to_string());
    }
    if all_neg {
        parts.push("ago".to_string());
    }
    parts.join(" ")
}

/// Render an interval the PostgreSQL way (`1 year 2 mons 3 days
/// 04:05:06.789`, postgres intervalstyle). Zero renders as
/// `00:00:00`.
pub fn format_interval_postgres(iv: PgInterval) -> String {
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
        "decade" | "decades" => (iv.months / 12) / 10,
        // Interval century/millennium are plain truncating divisions
        // of the year count (unlike the 1-based calendar rule):
        // 150 years -> 1 century.
        "century" | "centuries" => (iv.months / 12) / 100,
        "millennium" | "millennia" => (iv.months / 12) / 1000,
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

/// Field index of an interval field name, in PostgreSQL's typmod
/// order (year=0, month=1, day=2, hour=3, minute=4, second=5).
/// `None` for non-field names.
pub fn interval_field_index(name: &str) -> Option<i64> {
    let n = name.trim().to_ascii_lowercase();
    Some(match n.as_str() {
        "year" | "years" => 0,
        "month" | "months" => 1,
        "day" | "days" => 2,
        "hour" | "hours" => 3,
        "minute" | "minutes" => 4,
        "second" | "seconds" => 5,
        _ => return None,
    })
}

/// Apply an interval typmod (`INTERVAL [lead] [TO last]`) to a
/// value: fields smaller than `last` are dropped (truncated toward
/// zero), and a leading field of day-or-smaller drops the month
/// part. Field indexes per [`interval_field_index`]; `None` means
/// the PostgreSQL default (month..second). This is the masking
/// PostgreSQL applies on cast/literal with an explicit typmod.
pub fn apply_interval_typmod(iv: PgInterval, lead: Option<i64>, last: Option<i64>) -> PgInterval {
    let mut out = iv;
    if let Some(f) = lead {
        if f >= 2 {
            // DAY or smaller leading field: no month component.
            out.months = 0;
        }
    }
    match last.unwrap_or(5) {
        0 => {
            out.months = (out.months / 12) * 12;
            out.days = 0;
            out.ns = 0;
        }
        1 => {
            out.days = 0;
            out.ns = 0;
        }
        2 => {
            out.ns = 0;
        }
        3 => {
            let hour_ns = 3_600_000_000_000i64;
            out.ns = (out.ns / hour_ns) * hour_ns;
        }
        4 => {
            let min_ns = 60_000_000_000i64;
            out.ns = (out.ns / min_ns) * min_ns;
        }
        _ => {
            // SECOND (microsecond storage resolution).
            out.ns -= out.ns % 1000;
        }
    }
    out
}

/// `date_trunc(unit, interval)`: zero every field smaller than
/// `unit` (PostgreSQL semantics; month fields truncate toward zero
/// to whole years/quarters).
pub fn date_trunc_interval(unit: &str, iv: PgInterval) -> Result<PgInterval> {
    let u = unit.trim().to_ascii_lowercase();
    let hour_ns = 3_600_000_000_000i64;
    let min_ns = 60_000_000_000i64;
    Ok(match u.as_str() {
        "year" | "years" => PgInterval {
            months: (iv.months / 12) * 12,
            days: 0,
            ns: 0,
        },
        "quarter" | "quarters" => PgInterval {
            months: (iv.months / 3) * 3,
            days: 0,
            ns: 0,
        },
        "month" | "months" => PgInterval {
            months: iv.months,
            days: 0,
            ns: 0,
        },
        "week" | "weeks" => PgInterval {
            months: iv.months,
            days: (iv.days / 7) * 7,
            ns: 0,
        },
        "day" | "days" => PgInterval {
            months: iv.months,
            days: iv.days,
            ns: 0,
        },
        "hour" | "hours" => PgInterval {
            months: iv.months,
            days: iv.days,
            ns: (iv.ns / hour_ns) * hour_ns,
        },
        "minute" | "minutes" => PgInterval {
            months: iv.months,
            days: iv.days,
            ns: (iv.ns / min_ns) * min_ns,
        },
        "second" | "seconds" => PgInterval {
            months: iv.months,
            days: iv.days,
            ns: iv.ns - iv.ns % 1_000_000_000,
        },
        "millisecond" | "milliseconds" => PgInterval {
            months: iv.months,
            days: iv.days,
            ns: iv.ns - iv.ns % 1_000_000,
        },
        "microsecond" | "microseconds" => PgInterval {
            months: iv.months,
            days: iv.days,
            ns: iv.ns - iv.ns % 1000,
        },
        _ => {
            return Err(Error::Unsupported(format!(
                "date_trunc unit {unit:?} is not supported for intervals"
            )))
        }
    })
}

/// PostgreSQL `age(a, b)`: the symbolic difference `a - b` as an
/// interval, computed field-wise (in UTC/calendar terms) with
/// borrowing from the next larger field. When `a < b` the result is
/// the negation of `age(b, a)`.
pub fn age_interval(a_ns: i64, b_ns: i64) -> PgInterval {
    let (negate, hi, lo) = if a_ns < b_ns {
        (true, b_ns, a_ns)
    } else {
        (false, a_ns, b_ns)
    };
    let (mut hy, hmo, hd, hh, hm, hs, hsub) = crate::sql::value::split_ns_pub(hi);
    let (ly, lmo_u, ld_u, lh, lm, ls, lsub) = crate::sql::value::split_ns_pub(lo);
    let lmo = i64::from(lmo_u);
    let ld = i64::from(ld_u);
    let (mut ah, mut am, mut asec, mut asub) = (hh, hm, hs, hsub);
    let (mut ady, mut amo) = (i64::from(hd), i64::from(hmo));
    if asub < lsub {
        asub += 1_000_000_000;
        am -= 1;
    }
    if asec < ls {
        asec += 60;
        am -= 1;
    }
    if am < lm {
        am += 60;
        ah -= 1;
    }
    if ah < lh {
        ah += 24;
        ady -= 1;
    }
    if ady < ld {
        // Borrow one month: days in the month preceding `hi`'s.
        let (py, pm) = if amo <= 1 {
            (hy - 1, 12)
        } else {
            (hy, amo - 1)
        };
        ady += days_in_month(py, pm);
        amo -= 1;
    }
    if amo < lmo {
        amo += 12;
        hy -= 1;
    }
    let months = (hy - ly) * 12 + (amo - lmo);
    let days = ady - ld;
    let ns = ((ah - lh) * 3600 + (am - lm) * 60 + (asec - ls)) * 1_000_000_000 + (asub - lsub);
    let out = PgInterval { months, days, ns };
    if negate {
        out.negated()
    } else {
        out
    }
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
        // Fractional calendar units spill into days/time (PG, #11):
        // 1.5 days = 1 day + 12 hours.
        assert_eq!(
            parse_interval_full("1.5 days"),
            Some(PgInterval {
                months: 0,
                days: 1,
                ns: 43_200_000_000_000
            })
        );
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
            // PostgreSQL resolves timezone *abbreviations* as fixed
            // offsets before IANA names (defect #15), so the IANA
            // zones CET/EET/MET/WET — whose Python-`zoneinfo` vectors
            // carry DST — intentionally do not describe what
            // `parse_zone` returns for those names. Their fixed-offset
            // behaviour is covered by the abbreviations tests instead.
            if matches!(name, "CET" | "EET" | "MET" | "WET") {
                checked += 1;
                continue;
            }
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
        // Abbreviations are fixed offsets with precedence over the
        // IANA zones of the same name (PG, defect #15); `Factory` is
        // fixed zero, and surrounding whitespace is refused (#21).
        // `CET` is also an IANA zone (DST-aware); IANA names win over
        // the fixed-offset abbreviation table (PG zone lookup order).
        assert_eq!(
            parse_zone("CET").expect("cet"),
            Zone::Named(chrono_tz::Tz::CET)
        );
        assert_eq!(parse_zone("EDT").expect("edt"), Zone::Fixed(-14_400));
        assert_eq!(parse_zone("Factory").expect("factory"), Zone::Fixed(0));
        assert!(parse_zone(" America/New_York").is_err());
        assert!(parse_zone("America/New_York ").is_err());
    }
}
