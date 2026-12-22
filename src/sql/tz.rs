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
//! exactly (verified against a live PostgreSQL 18 oracle,
//!; this is Python `zoneinfo` with `fold=1` for overlaps):
//! * Ambiguous wall time (fall back, the wall hour repeats): the
//!   *second* instant wins — i.e. the offset in effect *after* the
//!   transition (usually the standard offset). Example: `01:30` on
//!   the US fall-back day in `America/New_York` is EST (`-05:00`),
//!   so `06:30` UTC, not `05:30` UTC.
//! * Nonexistent wall time (spring forward): interpreted with the
//!   offset in effect *before* the transition, which lands the
//!   result after the gap. Example: `02:30` on the US spring-forward
//!   day in `America/New_York` is read as EST (`-05:00`), so `07:30`
//!   UTC — the wall clock then reads `03:30` EDT.
//!
//! Zone *names* follow PostgreSQL too: POSIX-signed strings
//! (`UTC+3`, `+05:30` as a zone name, `ABC-3`) use the POSIX sign
//! convention — the written offset is inverted vs UTC (`UTC+3` is
//! UTC−03, abbreviation `UTC`). Bare hour-only names (`+05`, `3`)
//! are the exception PG constructs as `<+05>-05` (east). Numeric
//! offsets inside timestamptz *literals* (`'2024-01-01 00:00+05:30'`)
//! are ISO offsets as written, east — a different rule that applies
//! only to literals, not to zone names. Legacy permissiveness kept:
//! IANA link names PG 18 rejects (`CET`/`EST`/`Europe/Kiev` as zone
//! files) are still accepted here.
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Zone {
    /// Named IANA zone from the compiled-in database.
    Named(chrono_tz::Tz),
    /// Fixed offset from UTC, in seconds.
    Fixed(i32),
    /// POSIX TZ string (`UTC+3`, `+05:30`, `EST5EDT,…`) held inline
    /// behind an `Arc` owned by this zone/session. The written POSIX
    /// offset is inverted vs UTC, as in PostgreSQL. No global
    /// interning: distinct zone strings never accumulate in process
    /// memory.
    Posix(std::sync::Arc<PosixSpec>),
}

/// One resolved POSIX zone.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PosixSpec {
    /// Canonical display name (`SHOW TIME ZONE`): for abbreviation
    /// forms the input spelling with abbreviations uppercased; for
    /// bare hour-only forms the constructed `<±HH>∓HH`; for bare
    /// `±HH:MM` forms the input as-is.
    display: String,
    /// Standard-time abbreviation (may be empty for bare `±HH:MM`).
    std_abbrev: String,
    /// Standard-time UTC offset in seconds (already inverted).
    std_off: i32,
    /// Full POSIX spec for DST evaluation (`footer_offset` input),
    /// present only when a DST rule applies.
    dst_spec: Option<String>,
}

fn make_posix(spec: PosixSpec) -> Zone {
    Zone::Posix(std::sync::Arc::new(spec))
}

fn posix_display(spec: &PosixSpec) -> String {
    spec.display.clone()
}

fn posix_offset_at(spec: &PosixSpec, ns: i64) -> i32 {
    match &spec.dst_spec {
        Some(dst) => footer_offset(dst, ns.div_euclid(1_000_000_000)).unwrap_or(spec.std_off),
        None => spec.std_off,
    }
}

fn posix_abbrev_at(spec: &PosixSpec, ns: i64) -> String {
    match &spec.dst_spec {
        Some(dst) => {
            let off = footer_offset(dst, ns.div_euclid(1_000_000_000)).unwrap_or(spec.std_off);
            footer_abbrev(dst, off).unwrap_or_else(|| spec.std_abbrev.clone())
        }
        None => spec.std_abbrev.clone(),
    }
}

impl Zone {
    /// UTC.
    pub fn utc() -> Zone {
        Zone::Named(chrono_tz::Tz::UTC)
    }

    /// Offset from UTC in seconds in effect at instant `ns`.
    pub fn offset_at(&self, ns: i64) -> i32 {
        match self {
            Zone::Fixed(off) => *off,
            Zone::Named(tz) => tz_offset_at(*tz, ns),
            Zone::Posix(spec) => posix_offset_at(spec, ns),
        }
    }

    /// Timezone abbreviation (e.g. `EST`, `-05`) in effect at `ns`.
    /// Used by `to_char` TZ patterns.
    pub fn abbrev_at(&self, ns: i64) -> String {
        match self {
            Zone::Fixed(off) => format_offset_abbrev(*off),
            Zone::Posix(spec) => posix_abbrev_at(spec, ns),
            Zone::Named(tz) => {
                let tz = *tz;
                let sec = ns.div_euclid(1_000_000_000);
                if let Some(zone) = blob_zone_for(tz) {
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

    /// Exact wall-clock reading (naive ns) of instant `ns` in this
    /// zone as an `i128`, with no saturation: within one zone offset
    /// of either representable end the true wall reading falls
    /// outside the `i64` instant range (e.g. the last representable
    /// instant reads as the next day in a positive-offset zone).
    /// Display paths format this exact reading; arithmetic paths
    /// that must produce an instant range-check the result instead.
    pub fn utc_to_wall128(&self, ns: i64) -> i128 {
        i128::from(ns) + i128::from(self.offset_at(ns)) * 1_000_000_000
    }

    /// Wall-clock reading (naive ns) of instant `ns` in this zone.
    pub fn utc_to_wall(&self, ns: i64) -> i64 {
        match self {
            Zone::Fixed(off) => ns.saturating_add(i64::from(*off) * 1_000_000_000),
            Zone::Named(tz) => ns.saturating_add(i64::from(tz_offset_at(*tz, ns)) * 1_000_000_000),
            Zone::Posix(spec) => {
                ns.saturating_add(i64::from(posix_offset_at(spec, ns)) * 1_000_000_000)
            }
        }
    }

    /// Vectorised instant-to-wall conversion over a timestamp slice
    /// (`null` marks SQL NULL). Equivalent to calling
    /// [`Zone::utc_to_wall`] per element, but resolves the embedded
    /// IANA blob zone and its transitions once per call; monotonic
    /// inputs advance a transition cursor instead of binary-searching
    /// every row (perf). Null slots are preserved.
    pub fn utc_to_wall_slice(&self, src: &[i64], null: i64) -> Vec<Option<i64>> {
        let mut out: Vec<Option<i64>> = Vec::with_capacity(src.len());
        match self {
            Zone::Fixed(off) => {
                let delta = i64::from(*off) * 1_000_000_000;
                for &ns in src {
                    if ns == null {
                        out.push(None);
                    } else {
                        out.push(Some(ns.saturating_add(delta)));
                    }
                }
            }
            Zone::Named(tz) => {
                if let Some(zone) = blob_zone_for(*tz) {
                    let trans = &zone.transitions;
                    let n = trans.len();
                    let mut cursor = 0usize;
                    let mut have_cursor = false;
                    let mut prev_sec = 0i64;
                    let mut cur_i = usize::MAX;
                    let mut cur_off: Option<i32> = None;
                    for &ns in src {
                        if ns == null {
                            out.push(None);
                            have_cursor = false;
                            continue;
                        }
                        let sec = ns.div_euclid(1_000_000_000);
                        let i = if have_cursor && sec >= prev_sec {
                            let mut j = cursor;
                            while j < n && trans[j].0 <= sec {
                                j += 1;
                            }
                            j
                        } else {
                            let mut lo = 0usize;
                            let mut hi = n;
                            while lo < hi {
                                let mid = lo + (hi - lo) / 2;
                                if trans[mid].0 <= sec {
                                    lo = mid + 1;
                                } else {
                                    hi = mid;
                                }
                            }
                            lo
                        };
                        cursor = i;
                        have_cursor = true;
                        prev_sec = sec;
                        // The offset only depends on the bounded interval
                        // index `i` until the footer era (i == n), where
                        // the recurring POSIX rule must be evaluated at
                        // each instant.
                        let off = if i < n {
                            if i != cur_i {
                                cur_i = i;
                                cur_off = if i == 0 {
                                    zone.types.get(zone.init).map(|t| t.0)
                                } else {
                                    zone.types.get(trans[i - 1].1).map(|t| t.0)
                                };
                            }
                            cur_off
                        } else if let Some(off) = footer_offset(&zone.footer, sec) {
                            Some(off)
                        } else {
                            zone.types.get(trans[i - 1].1).map(|t| t.0)
                        };
                        match off {
                            Some(off) => {
                                out.push(Some(ns.saturating_add(i64::from(off) * 1_000_000_000)))
                            }
                            None => out.push(Some(
                                ns.saturating_add(i64::from(tz_offset_at(*tz, ns)) * 1_000_000_000),
                            )),
                        }
                    }
                } else {
                    for &ns in src {
                        if ns == null {
                            out.push(None);
                        } else {
                            out.push(Some(self.utc_to_wall(ns)));
                        }
                    }
                }
            }
            Zone::Posix(spec) => {
                for &ns in src {
                    if ns == null {
                        out.push(None);
                    } else {
                        let off = posix_offset_at(spec, ns);
                        out.push(Some(ns.saturating_add(i64::from(off) * 1_000_000_000)));
                    }
                }
            }
        }
        out
    }

    /// Instant (`ns`) of wall time `wall_ns` in this zone, with
    /// PostgreSQL's resolution (see module docs): a fall-back
    /// overlap resolves to the second (post-transition) instant; a
    /// spring-forward gap uses the pre-transition offset.
    pub fn wall_to_utc(&self, wall_ns: i64) -> i64 {
        match self {
            Zone::Fixed(off) => wall_ns.saturating_sub(i64::from(*off) * 1_000_000_000),
            Zone::Named(tz) => named_wall_to_utc(*tz, wall_ns),
            Zone::Posix(spec) => match &spec.dst_spec {
                None => wall_ns.saturating_sub(i64::from(spec.std_off) * 1_000_000_000),
                Some(_) => sampled_wall_to_utc(self, wall_ns),
            },
        }
    }

    /// Every instant whose wall reading is exactly `wall_ns`, sorted
    /// ascending: one for ordinary wall times, two inside a fall-back
    /// overlap, none inside a spring-forward gap. Used for zoned
    /// `SAMPLE BY` bucket boundaries, where the repeated fall-back
    /// hour must stay two distinct buckets labelled by their start
    /// instants.
    pub fn wall_candidates(&self, wall_ns: i64) -> Vec<i64> {
        match self {
            Zone::Fixed(off) => {
                vec![wall_ns.saturating_sub(i64::from(*off) * 1_000_000_000)]
            }
            Zone::Named(tz) => named_wall_candidates(*tz, wall_ns),
            Zone::Posix(spec) => match &spec.dst_spec {
                None => vec![wall_ns.saturating_sub(i64::from(spec.std_off) * 1_000_000_000)],
                Some(_) => sampled_wall_candidates(self, wall_ns),
            },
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
/// diverge from IANA in LMT-era and some post-2026 rules
/// (matches neither tzdata 2025b nor 2026f), so named-zone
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

thread_local! {
    /// One-entry thread-local cache of the last blob zone used
    /// per-row zone work repeatedly resolves the
    /// same zone; this avoids the global cache mutex, the
    /// `tz.to_string()` allocation, and the Arc clone churn on
    /// every offset lookup.
    static BLOB_LOCAL: std::cell::RefCell<Option<(chrono_tz::Tz, std::sync::Arc<BlobZone>)>> =
        const { std::cell::RefCell::new(None) };
}

fn blob_zone_for(tz: chrono_tz::Tz) -> Option<std::sync::Arc<BlobZone>> {
    if let Some(z) = BLOB_LOCAL.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|(t, z)| (*t == tz).then(|| z.clone()))
    }) {
        return Some(z);
    }
    let z = blob_zone(&tz.to_string())?;
    BLOB_LOCAL.with(|c| *c.borrow_mut() = Some((tz, z.clone())));
    Some(z)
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
fn blob_offset_in(zone: &BlobZone, epoch_sec: i64) -> Option<i32> {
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
    if let Some(zone) = blob_zone_for(tz) {
        if let Some(off) = blob_offset_in(&zone, ns.div_euclid(1_000_000_000)) {
            return off;
        }
    }
    let dt = DateTime::<Utc>::from_timestamp_nanos(mapped_instant_ns(ns)).with_timezone(&tz);
    dt.offset().fix().local_minus_utc()
}

/// Direct blob-transition wall resolution (fast
/// path): collect the distinct offsets in effect within ±3 days of
/// the wall time from the embedded transition table and keep every
/// candidate that round-trips, choosing the *latest* (PostgreSQL's
/// second-occurrence rule). `None` when no candidate
/// round-trips (a gap, or the footer era) — the caller falls back
/// to the sampled probes.
fn blob_wall_fast(zone: &BlobZone, wall_ns: i64) -> Option<i64> {
    let trans = &zone.transitions;
    if trans.is_empty() {
        return None;
    }
    let ws = wall_ns.div_euclid(1_000_000_000);
    let lo = ws.saturating_sub(3 * 86_400);
    let hi = ws.saturating_add(3 * 86_400);
    if lo > trans.last().map(|t| t.0).unwrap_or(i64::MIN) {
        return None; // footer era: sampled probes (recurring rule)
    }
    let start_idx = trans.partition_point(|(e, _)| *e <= lo);
    let mut offs: [i32; 4] = [0; 4];
    let mut noffs = 0usize;
    let push_off = |o: i32, offs: &mut [i32; 4], n: &mut usize| {
        if !offs[..*n].contains(&o) && *n < offs.len() {
            offs[*n] = o;
            *n += 1;
        }
    };
    let init_off = if start_idx == 0 {
        zone.types.get(zone.init)?.0
    } else {
        zone.types.get(trans[start_idx - 1].1)?.0
    };
    push_off(init_off, &mut offs, &mut noffs);
    let mut j = start_idx;
    while j < trans.len() && trans[j].0 <= hi {
        push_off(zone.types.get(trans[j].1)?.0, &mut offs, &mut noffs);
        j += 1;
    }
    let mut best: Option<i64> = None;
    for &off in &offs[..noffs] {
        let cand = wall_ns.saturating_sub(i64::from(off) * 1_000_000_000);
        if blob_offset_in(zone, cand.div_euclid(1_000_000_000)) == Some(off) {
            best = Some(match best {
                Some(b) => b.max(cand),
                None => cand,
            });
        }
    }
    best
}

const WALL_PROBES: [i64; 9] = [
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

/// Sampled-probe resolution for a zone without a direct table path
/// (POSIX DST specs; also the gap/footer fallback for named zones).
/// Candidate offsets are sampled around the wall time; any
/// candidate that round-trips is a real interpretation (one for
/// ordinary times, two in an overlap — PostgreSQL picks the later,
/// second instant). When none round-trips the wall time is
/// in a gap, and PostgreSQL uses the pre-transition offset.
fn sampled_wall_to_utc(zone: &Zone, wall_ns: i64) -> i64 {
    let mut best: Option<i64> = None;
    let mut max_off: i32 = i32::MIN;
    for p in WALL_PROBES.iter() {
        let off = zone.offset_at(wall_ns.saturating_add(*p));
        max_off = max_off.max(off);
        let cand = wall_ns.saturating_sub(i64::from(off) * 1_000_000_000);
        if zone.utc_to_wall(cand) == wall_ns {
            best = Some(match best {
                Some(b) => b.max(cand),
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

fn sampled_wall_candidates(zone: &Zone, wall_ns: i64) -> Vec<i64> {
    let mut out: Vec<i64> = Vec::new();
    for p in WALL_PROBES.iter() {
        let off = zone.offset_at(wall_ns.saturating_add(*p));
        let cand = wall_ns.saturating_sub(i64::from(off) * 1_000_000_000);
        if zone.utc_to_wall(cand) == wall_ns && !out.contains(&cand) {
            out.push(cand);
        }
    }
    out.sort_unstable();
    out
}

/// Named-zone wall resolution: direct blob fast path first (the
/// per-row `AT TIME ZONE` hot path), sampled probes for gaps and
/// the post-table footer era. Probes go through the ≥2100-aware
/// Zone methods so wall times past the compiled table resolve by
/// the recurring rule too.
fn named_wall_to_utc(tz: chrono_tz::Tz, wall_ns: i64) -> i64 {
    if let Some(zone) = blob_zone_for(tz) {
        if let Some(v) = blob_wall_fast(&zone, wall_ns) {
            return v;
        }
    }
    let z = Zone::Named(tz);
    sampled_wall_to_utc(&z, wall_ns)
}

/// All round-tripping instants for `wall_ns` in a named zone (see
/// [`Zone::wall_candidates`]): the same sampled-probe scan
/// [`sampled_wall_to_utc`] uses, collecting every distinct
/// candidate instead of only the chosen one.
fn named_wall_candidates(tz: chrono_tz::Tz, wall_ns: i64) -> Vec<i64> {
    let z = Zone::Named(tz);
    sampled_wall_candidates(&z, wall_ns)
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
    ("AMST", 4 * 3600),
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
    ("BRST", -2 * 3600),
    ("BRT", -3 * 3600),
    ("BST", 3600),
    ("BTT", 6 * 3600),
    ("CAT", 2 * 3600),
    ("CCT", 8 * 3600),
    ("CDT", -5 * 3600),
    ("CEST", 2 * 3600),
    ("CET", 3600),
    ("CHADT", 13 * 3600 + 2700),
    ("CHAST", 12 * 3600 + 2700),
    ("CHOT", 8 * 3600),
    ("CHST", 10 * 3600),
    ("CHUT", 10 * 3600),
    ("CIT", 7 * 3600),
    ("CKT", -10 * 3600),
    ("CLST", -3 * 3600),
    ("CLT", -3 * 3600),
    ("COST", -4 * 3600),
    ("COT", -5 * 3600),
    ("CST", -6 * 3600),
    ("CVT", -3600),
    ("CWST", 8 * 3600),
    ("CXT", 7 * 3600),
    ("DAVT", 7 * 3600),
    ("DDUT", 10 * 3600),
    ("DFT", 3600),
    ("EASST", -5 * 3600),
    ("EAST", -5 * 3600),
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
    ("FKT", -3 * 3600),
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
    ("IST", 2 * 3600),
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
    ("VOLT", 3 * 3600),
    ("VOST", 6 * 3600),
    ("VUT", 11 * 3600),
    ("WAKT", 12 * 3600),
    ("WAST", 7 * 3600),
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
/// ZONE` reports it: the IANA name, a fixed `±HH[:MM]` offset, or
/// the POSIX display spelling (`UTC+3`, `<+05>-05`, …). The result
/// round-trips through [`parse_zone`] with identical behaviour.
pub fn canonical_zone_name(zone: Zone) -> String {
    match zone {
        Zone::Named(tz) => tz.to_string(),
        Zone::Fixed(off) => format_offset(off),
        Zone::Posix(spec) => posix_display(&spec),
    }
}

thread_local! {
    /// One-entry thread-local `parse_zone` cache: the
    /// per-row `AT TIME ZONE` path used to uppercase, scan every
    /// chrono-tz variant and rebuild strings for every row.
    static PARSE_ZONE_CACHE: std::cell::RefCell<Option<(String, Zone)>> =
        const { std::cell::RefCell::new(None) };
    /// One-entry cache for explicit-zone lookups (`AT TIME ZONE`,
    /// `timezone()`, `date_trunc(..., zone)`, named literals), which
    /// try the fixed-offset abbreviation table before zone files.
    static PARSE_ZONE_EXPLICIT_CACHE: std::cell::RefCell<Option<(String, Zone)>> =
        const { std::cell::RefCell::new(None) };
}

fn zone_raw_name(name: &str) -> Result<&str> {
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
    Ok(raw)
}

/// Fixed-offset abbreviation lookup used by explicit zone
/// arguments (PostgreSQL `AT TIME ZONE 'CET'` reads the `CET`
/// abbreviation at +01, unlike `SET TIME ZONE 'CET'` which loads
/// the DST-aware zone file). Includes the UTC aliases PG ships in
/// `pg_timezone_abbrevs` (`Z`, `ZULU`, `UTC`, `GMT`).
fn explicit_abbrev_offset(upper: &str) -> Option<i32> {
    match upper {
        "UTC" | "GMT" | "Z" | "ZULU" | "UNIVERSAL" => Some(0),
        _ => ZONE_ABBREVIATIONS
            .iter()
            .find(|(a, _)| *a == upper)
            .map(|(_, off)| *off),
    }
}

/// Parse a zone name for an explicit zone argument (`AT TIME ZONE`,
/// `timezone()`, `date_trunc(..., zone)`, `make_timestamptz`,
/// named timestamp literals): PostgreSQL resolves fixed-offset
/// abbreviations first, so `'CET'` means +01 even in summer.
pub fn parse_zone_explicit(name: &str) -> Result<Zone> {
    let raw = zone_raw_name(name)?;
    if let Some(z) = PARSE_ZONE_EXPLICIT_CACHE.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|(n, z)| (n == raw).then(|| z.clone()))
    }) {
        return Ok(z);
    }
    let zone = parse_zone_explicit_inner(raw)?;
    PARSE_ZONE_EXPLICIT_CACHE.with(|c| *c.borrow_mut() = Some((raw.to_string(), zone.clone())));
    Ok(zone)
}

fn parse_zone_explicit_inner(raw: &str) -> Result<Zone> {
    if raw.bytes().all(|b| b.is_ascii_alphabetic()) {
        let upper = raw.to_ascii_uppercase();
        if let Some(off) = explicit_abbrev_offset(&upper) {
            return Ok(Zone::Fixed(off));
        }
    }
    parse_zone_inner(raw)
}

/// Parse a zone name the way PostgreSQL accepts one, verified
/// against a live PG 18 oracle:
/// * IANA names (`America/New_York`, `Etc/GMT+5`), case-insensitive,
///   tried before the abbreviation table (PG loads a tzdata zone
///   file named e.g. `CET` and only falls back to fixed-offset
///   abbreviations like `EDT` when no zone file matches).
/// * POSIX TZ strings (`UTC+3`, `GMT-03:00`, `<UTC+3>-3`,
///   `XYZ5ABC,M3.2.0/2,M11.1.0/2`): the written offset is inverted
///   vs UTC; abbreviations are uppercased in the display name.
///   Minutes/seconds must be < 60 and a nonzero seconds field is
///   rejected (leap seconds), as in PG.
/// * Bare offsets: `±HH:MM[:00]` (also unsigned `05:30`) keeps its
///   spelling, has an empty abbreviation and an inverted offset;
///   bare hours (`+05`, `3`, `+100`) display as `<±HH>∓HH` with the
///   offset as written (east for `+`). Four-digit `±HHMM` forms
///   (`-0500`, `+0530`, `0500`) are rejected, as in PG.
/// * `Z` is rejected as a session zone (PG 22023); `Zulu`/`Universal`
///   are accepted as UTC aliases with canonical display names,
///   `localtime` maps to UTC (lowercase display, no host tzdata), and
///   `posixrules` models PostgreSQL's default US rules; `Factory` is
///   accepted with abbreviation `-00`; legacy link names PG rejects
///   on some builds (`EST`, `Europe/Kiev`) remain accepted (documented
///   permissiveness). Explicit zone lookups first resolve fixed
///   abbreviations via [`parse_zone_explicit`].
///
/// Names with surrounding whitespace are refused, as in PG. One
/// pair of surrounding quotes (from callers that pass SQL-literal
/// text) is stripped.
pub fn parse_zone(name: &str) -> Result<Zone> {
    let raw = zone_raw_name(name)?;
    if let Some(z) = PARSE_ZONE_CACHE.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|(n, z)| (n == raw).then(|| z.clone()))
    }) {
        return Ok(z);
    }
    let zone = parse_zone_inner(raw)?;
    PARSE_ZONE_CACHE.with(|c| *c.borrow_mut() = Some((raw.to_string(), zone.clone())));
    Ok(zone)
}

fn parse_zone_inner(raw: &str) -> Result<Zone> {
    let upper = raw.to_ascii_uppercase();
    if upper == "Z" {
        return Err(zone_error(raw));
    }
    if upper == "UTC" {
        return Ok(Zone::utc());
    }
    if upper == "ZULU" || upper == "UNIVERSAL" {
        // PG 18 accepts these tzdata UTC aliases as session zones and
        // reports the canonical spelling in SHOW TIME ZONE.
        let display = if upper == "ZULU" { "Zulu" } else { "Universal" };
        return Ok(make_posix(PosixSpec {
            display: display.to_string(),
            std_abbrev: "UTC".to_string(),
            std_off: 0,
            dst_spec: None,
        }));
    }
    if upper == "LOCALTIME" {
        // System-only tzdata name: this build embeds no host zone file;
        // the oracle's localtime is UTC, so accept it as a UTC zone
        // while preserving PostgreSQL's lowercase SHOW spelling.
        return Ok(make_posix(PosixSpec {
            display: "localtime".to_string(),
            std_abbrev: "UTC".to_string(),
            std_off: 0,
            dst_spec: None,
        }));
    }
    if upper == "POSIXRULES" {
        // tzdata installs posixrules as a copy of the default US zone
        // (America/New_York); model its post-2007 rules while keeping
        // PostgreSQL's echoed name.
        return Ok(make_posix(PosixSpec {
            display: "posixrules".to_string(),
            std_abbrev: "EST".to_string(),
            std_off: -5 * 3600,
            dst_spec: Some("EST5EDT,M3.2.0,M11.1.0".to_string()),
        }));
    }
    if upper == "GMT" {
        for tz in chrono_tz::TZ_VARIANTS {
            if tz.to_string().eq_ignore_ascii_case("GMT") {
                return Ok(Zone::Named(tz));
            }
        }
        return Ok(make_posix(PosixSpec {
            display: "GMT".to_string(),
            std_abbrev: "GMT".to_string(),
            std_off: 0,
            dst_spec: None,
        }));
    }
    if upper == "FACTORY" {
        return Ok(make_posix(PosixSpec {
            display: "Factory".to_string(),
            std_abbrev: "-00".to_string(),
            std_off: 0,
            dst_spec: None,
        }));
    }
    // POSIX spellings starting with `<`, `+`, `-` or a digit cannot be
    // IANA zone names; skip the alias/chrono scans so distinct POSIX
    // names stay O(1) per parse.
    let first = raw.as_bytes().first().copied();
    let posix_only =
        matches!(first, Some(b'<' | b'+' | b'-')) || first.is_some_and(|b| b.is_ascii_digit());
    if !posix_only {
        // IANA zone names are tried before the abbreviation table
        // (PostgreSQL loads a tzdata zone file named e.g. `CET` — with
        // DST rules — and only falls back to fixed-offset abbreviations
        // like `EDT` when no zone file matches; /T1 grid).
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
        // zone file (`EDT`, `BST`, `IST`,...).
        if raw.bytes().all(|b| b.is_ascii_alphabetic()) {
            if let Some(&(_, off)) = ZONE_ABBREVIATIONS.iter().find(|(a, _)| *a == upper) {
                return Ok(Zone::Fixed(off));
            }
        }
    }
    if let Some(zone) = parse_posix_zone(raw) {
        return Ok(zone);
    }
    Err(zone_error(raw))
}

/// Strict POSIX zone offset for zone *names*: `[+-]hh[:mm[:ss]]`
/// with minutes/seconds < 60 and seconds == 0 (PG rejects nonzero
/// seconds as leap seconds). Returns (signed seconds as written,
/// bytes consumed). Hours are unbounded (PG accepts `+100`).
fn parse_strict_zone_offset(s: &str) -> Option<(i64, usize)> {
    let b = s.as_bytes();
    let mut i = 0usize;
    let mut sign = 1i64;
    if i < b.len() && (b[i] == b'-' || b[i] == b'+') {
        if b[i] == b'-' {
            sign = -1;
        }
        i += 1;
    }
    let mut vals = [0i64; 3];
    let mut parts = 0usize;
    while parts < 3 {
        let start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if start == i {
            return None;
        }
        vals[parts] = s[start..i].parse().ok()?;
        parts += 1;
        if parts < 3 && i < b.len() && b[i] == b':' {
            i += 1;
        } else {
            break;
        }
    }
    let (h, m, sec) = (vals[0], vals[1], vals[2]);
    if m >= 60 || sec >= 60 || sec != 0 {
        return None;
    }
    let total = h.checked_mul(3600)?.checked_add(m.checked_mul(60)?)?;
    Some((sign.checked_mul(total)?, i))
}

/// `±HH` with hours zero-padded to at least two digits (`+05`,
/// `-25`, `+100`) — the bare-hour abbreviation/display format.
fn fmt_signed_hours(v: i64) -> String {
    if v < 0 {
        format!("-{:02}", v.unsigned_abs())
    } else {
        format!("+{:02}", v)
    }
}

/// Format a POSIX written offset for an internally built footer
/// spec: no `+` sign, `-` when negative, `h[:mm]`.
fn fmt_posix_written(secs: i64) -> String {
    let a = secs.unsigned_abs();
    let (h, m) = (a / 3600, (a % 3600) / 60);
    let sign = if secs < 0 { "-" } else { "" };
    if m == 0 {
        format!("{sign}{h}")
    } else {
        format!("{sign}{h}:{m:02}")
    }
}

/// Parse a POSIX abbrev at the start of `s`: bracketed (`<…>`,
/// content kept as-is) or bare alphabetic letters (uppercased).
/// Returns (rendered for display, abbreviation text, consumed).
fn parse_zone_abbrev(s: &str) -> Option<(String, String, usize)> {
    if s.starts_with('<') {
        let end = s.find('>')?;
        let content = &s[1..end];
        if content.is_empty()
            || !content
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'-' || b == b':')
        {
            return None;
        }
        return Some((s[..=end].to_string(), content.to_string(), end + 1));
    }
    let mut i = 0;
    while i < s.len() && s.as_bytes()[i].is_ascii_alphabetic() {
        i += 1;
    }
    if i == 0 {
        return None;
    }
    let ab = s[..i].to_ascii_uppercase();
    Some((ab.clone(), ab, i))
}

/// Parse a POSIX zone name. `None`= not a POSIX
/// form (the caller then raises the zone-not-recognized error).
fn parse_posix_zone(s: &str) -> Option<Zone> {
    let b = s.as_bytes();
    // Bare offset forms: optional sign then digits (with colons).
    if !b.is_empty() && (b[0].is_ascii_digit() || b[0] == b'+' || b[0] == b'-') {
        return parse_bare_zone_offset(s);
    }
    // Abbreviation forms: abbrev + offset [+ dst [...]].
    let (std_rendered, std_abbrev, n1) = parse_zone_abbrev(s)?;
    let rest = &s[n1..];
    let (std_written, n2) = parse_strict_zone_offset(rest)?;
    let std_written_text = &rest[..n2];
    let std_off = i32::try_from(std_written.checked_neg()?).ok()?;
    let after = &rest[n2..];
    if after.is_empty() {
        return Some(make_posix(PosixSpec {
            display: format!("{std_rendered}{std_written_text}"),
            std_abbrev,
            std_off,
            dst_spec: None,
        }));
    }
    if after.starts_with(',') {
        return None; // rules without a DST abbreviation: PG rejects
    }
    let (dst_rendered, _dst_abbrev, n3) = parse_zone_abbrev(after)?;
    let rest2 = &after[n3..];
    let (dst_written, dst_written_text) = match parse_strict_zone_offset(rest2) {
        Some((w, n)) => (w, rest2[..n].to_string()),
        None => (std_written - 3600, String::new()),
    };
    let rules_part = &rest2[dst_written_text.len()..];
    let (rules_text, display) = if rules_part.is_empty() {
        (
            "M3.2.0/2,M11.1.0/2".to_string(),
            format!("{std_rendered}{std_written_text}{dst_rendered}{dst_written_text}"),
        )
    } else {
        let rules = rules_part.strip_prefix(',')?;
        // Validate `rule,rule` fully consumed.
        let (_, _, used1) = parse_tz_rule(rules)?;
        let rem = rules[used1..].strip_prefix(',')?;
        let (_, _, used2) = parse_tz_rule(rem)?;
        if used2 != rem.len() {
            return None;
        }
        (
            rules.to_string(),
            format!("{std_rendered}{std_written_text}{dst_rendered}{dst_written_text},{rules}"),
        )
    };
    let dst_written_spec = if dst_written_text.is_empty() {
        fmt_posix_written(dst_written)
    } else {
        dst_written_text.clone()
    };
    let footer =
        format!("{std_rendered}{std_written_text}{dst_rendered}{dst_written_spec},{rules_text}");
    Some(make_posix(PosixSpec {
        display,
        std_abbrev,
        std_off,
        dst_spec: Some(footer),
    }))
}

/// Bare zone offsets (`+05:30`, `05:30`, `+05`, `3`) per PG.
fn parse_bare_zone_offset(s: &str) -> Option<Zone> {
    let (sign, rest) = match s.strip_prefix('-') {
        Some(r) => (-1i64, r),
        None => match s.strip_prefix('+') {
            Some(r) => (1i64, r),
            None => (1i64, s),
        },
    };
    if rest.contains(':') {
        // `±HH:MM[:SS]`: spelling kept, empty abbreviation, offset
        // inverted — PG treats this as an abbrev-less POSIX zone.
        let (written, used) = parse_strict_zone_offset(s)?;
        if used != s.len() {
            return None;
        }
        let utc = i32::try_from(written.checked_neg()?).ok()?;
        Some(make_posix(PosixSpec {
            display: s.to_string(),
            std_abbrev: String::new(),
            std_off: utc,
            dst_spec: None,
        }))
    } else {
        // Bare hours: `±HHMM` (4 digits) is rejected by PG;
        // otherwise PG builds `<±HH>∓HH`, offset as written.
        if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) || rest.len() == 4 {
            return None;
        }
        let hours: i64 = rest.parse().ok()?;
        let signed = sign.checked_mul(hours)?;
        let utc = i32::try_from(signed.checked_mul(3600)?).ok()?;
        let abbrev = fmt_signed_hours(signed);
        Some(make_posix(PosixSpec {
            display: format!("<{abbrev}>{}", fmt_signed_hours(-signed)),
            std_abbrev: abbrev,
            std_off: utc,
            dst_spec: None,
        }))
    }
}

// ---------------------------------------------------------------------------
// Session zone (thread-local)
// ---------------------------------------------------------------------------

thread_local! {
    static SESSION_ZONE_NAME: RefCell<String> = RefCell::new("UTC".to_string());
    static SESSION_ZONE_CACHE: RefCell<Option<(Zone, u64)>> = const { RefCell::new(None) };
    /// Parsed zone mirroring `SESSION_ZONE_NAME` (kept in sync by
    /// every mutation site). Lets parallel-task entry compare
    /// without allocating, and `current_zone` skip the name parse.
    static SESSION_ZONE_VALUE: RefCell<Option<Zone>> = const { RefCell::new(None) };
}

/// The session zone name as last set (default `UTC`).
pub fn current_zone_name() -> String {
    SESSION_ZONE_NAME.with(|z| z.borrow().clone())
}

/// The session zone.
pub fn current_zone() -> Zone {
    if let Some(zone) = SESSION_ZONE_VALUE.with(|v| v.borrow().clone()) {
        return zone;
    }
    // Cache the parse keyed by the name's hash so the hot path stays
    // cheap; `Zone` is a cheap clone (Arc for POSIX specs).
    let name = current_zone_name();
    let key = name
        .bytes()
        .fold(0u64, |a, b| a.wrapping_mul(131).wrapping_add(u64::from(b)));
    if let Some(zone) = SESSION_ZONE_CACHE.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|(zone, k)| (*k == key).then(|| zone.clone()))
    }) {
        return zone;
    }
    let zone = parse_zone(&name).unwrap_or_else(|_| Zone::utc());
    SESSION_ZONE_CACHE.with(|c| *c.borrow_mut() = Some((zone.clone(), key)));
    SESSION_ZONE_VALUE.with(|v| *v.borrow_mut() = Some(zone.clone()));
    zone
}

/// Set the session zone (validating first). Used by the embedded
/// `SET TIME ZONE` statement handling.
pub fn set_current_zone(name: &str) -> Result<()> {
    // Store the canonical name so SHOW echoes PG-style spelling
    // (`asia/kolkata` → `Asia/Kolkata`, `+05` → `+05`).
    let zone = parse_zone(name)?;
    let canonical = canonical_zone_name(zone.clone());
    SESSION_ZONE_NAME.with(|z| *z.borrow_mut() = canonical);
    SESSION_ZONE_CACHE.with(|c| *c.borrow_mut() = None);
    SESSION_ZONE_VALUE.with(|v| *v.borrow_mut() = Some(zone));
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
        SESSION_ZONE_CACHE.with(|c| *c.borrow_mut() = None);
        SESSION_ZONE_VALUE.with(|v| *v.borrow_mut() = self.prev_value.take());
    }
}

/// Enter `name` as the session zone on this thread until drop.
pub fn enter_zone(name: &str) -> ZoneGuard {
    let prev =
        SESSION_ZONE_NAME.with(|z| std::mem::replace(&mut *z.borrow_mut(), name.to_string()));
    let prev_value = SESSION_ZONE_VALUE.with(|v| v.borrow_mut().take());
    SESSION_ZONE_CACHE.with(|c| *c.borrow_mut() = None);
    SESSION_ZONE_VALUE.with(|v| *v.borrow_mut() = parse_zone(name).ok());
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
pub fn enter_zone_value(zone: &Zone) -> ZoneGuard {
    if SESSION_ZONE_VALUE.with(|v| v.borrow().as_ref() == Some(zone)) {
        return ZoneGuard {
            prev: None,
            prev_value: None,
        };
    }
    enter_zone(&canonical_zone_name(zone.clone()))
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
pub fn date_trunc_in_zone(unit: &str, instant_ns: i64, zone: &Zone) -> Result<i64> {
    if let Some(v) = date_trunc_in_zone_fast(unit, instant_ns, zone)? {
        return Ok(v);
    }
    let wall = zone.utc_to_wall(instant_ns);
    // Edge window: within one zone offset of either range end the
    // wall reading itself falls outside the i64 instant range and
    // `utc_to_wall` saturates it, which would truncate the wrong
    // wall time (or error where the true result is representable,
    // e.g. a negative-zone microsecond truncation at the first
    // representable instant). Truncate the exact i128 wall reading
    // and range-check the converted-back instant instead.
    let wall128 = zone.utc_to_wall128(instant_ns);
    // The truncated wall reading can also leave the i64 range while
    // the wall reading itself is in range: in a negative-offset zone
    // near i64::MIN the wall reading is up to one offset earlier
    // than the instant, so truncating it (e.g. to its local day)
    // lands below MIN even though subtracting the offset yields a
    // representable instant. Route that shape through the same
    // exact i128 resolution below and range-check only the
    // converted-back instant.
    let trunc_pre = crate::sql::value::date_trunc_i128(unit, wall128)?;
    if wall128 != i128::from(wall)
        || trunc_pre <= i128::from(i64::MIN)
        || trunc_pre > i128::from(i64::MAX)
    {
        // Resolve the truncated wall reading exactly, in i128:
        // sample the offsets in effect around it (the instant's own
        // offset first, then the usual wall probes, clamped into
        // the representable instant range) and keep every candidate
        // instant that round-trips to the truncated wall reading
        // and is not after the source instant — the latest such
        // candidate wins, exactly as in the in-range path below.
        // Never fall through to the saturated-wall path here: it
        // would truncate the clamped edge reading instead of the
        // true one. When no candidate round-trips the truncated
        // wall reading sits in a spring-forward gap and the
        // pre-transition offset applies (the largest sampled offset
        // gives the earliest candidate, which precedes the
        // transition), as in `sampled_wall_to_utc`. Only a result
        // instant outside the representable range is an error.
        let trunc128 = crate::sql::value::date_trunc_i128(unit, wall128)?;
        let clamp_instant =
            |v: i128| -> i64 { v.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64 };
        let mut offs: Vec<i32> = vec![zone.offset_at(instant_ns)];
        for p in WALL_PROBES {
            let o = zone.offset_at(clamp_instant(trunc128 + i128::from(p)));
            if !offs.contains(&o) {
                offs.push(o);
            }
        }
        let mut best: Option<i128> = None;
        for o in &offs {
            let cand128 = trunc128 - i128::from(*o) * 1_000_000_000;
            if cand128 <= i128::from(i64::MIN)
                || cand128 > i128::from(i64::MAX)
                || cand128 > i128::from(instant_ns)
            {
                continue;
            }
            let cand = cand128 as i64;
            if zone.utc_to_wall128(cand) == trunc128 {
                best = Some(match best {
                    Some(b) => b.max(cand128),
                    None => cand128,
                });
            }
        }
        if let Some(b) = best {
            return Ok(b as i64);
        }
        let max_off = *offs.iter().max().unwrap_or(&0);
        let pre = zone.offset_at(clamp_instant(
            trunc128 - i128::from(max_off) * 1_000_000_000 - 1_000_000_000,
        ));
        let cand128 = trunc128 - i128::from(pre) * 1_000_000_000;
        if cand128 <= i128::from(i64::MIN) || cand128 > i128::from(i64::MAX) {
            return Err(Error::TypeError(format!(
                "timestamp out of range: date_trunc({unit:?}, {})",
                crate::sql::value::format_timestamp_ns(instant_ns)
            )));
        }
        return Ok(cand128 as i64);
    }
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
    let out = match best {
        Some(b) => b,
        None => zone.wall_to_utc(trunc),
    };
    // Wall candidates saturate at i64::MIN when the truncated wall
    // reading converts back below the representable instant range;
    // that is the same out-of-range outcome `date_trunc_ns` reports
    // for a plain timestamp (22008), never the MIN sentinel (NULL)
    // or a clamped edge instant.
    if out == i64::MIN {
        return Err(Error::TypeError(format!(
            "timestamp out of range: date_trunc({unit:?}, {})",
            crate::sql::value::format_timestamp_ns(instant_ns)
        )));
    }
    Ok(out)
}

/// Multi-week ISO bucket start of `instant_ns` in `zone`: the
/// zoned counterpart of [`date_trunc_in_zone`] for `weeks > 1`
/// (`weeks == 1` delegates to it, hot path included). The wall
/// reading is floored by the shared
/// [`crate::sql::value::iso_week_bucket_start_i128`] helper and the
/// truncated wall reading is resolved back occurrence-aware, with
/// the same i128 edge handling as `date_trunc_in_zone`.
pub fn week_bucket_in_zone(weeks: i128, instant_ns: i64, zone: &Zone) -> Result<i64> {
    if weeks <= 1 {
        return date_trunc_in_zone("week", instant_ns, zone);
    }
    let wall = zone.utc_to_wall(instant_ns);
    let wall128 = zone.utc_to_wall128(instant_ns);
    let trunc_pre = crate::sql::value::iso_week_bucket_start_i128(wall128, weeks);
    if wall128 == i128::from(wall)
        && trunc_pre > i128::from(i64::MIN)
        && trunc_pre <= i128::from(i64::MAX)
    {
        let trunc = trunc_pre as i64;
        let mut best: Option<i64> = None;
        for cand in zone.wall_candidates(trunc) {
            if cand <= instant_ns {
                best = Some(match best {
                    Some(b) => b.max(cand),
                    None => cand,
                });
            }
        }
        let out = match best {
            Some(b) => b,
            None => zone.wall_to_utc(trunc),
        };
        if out == i64::MIN {
            return Err(Error::TypeError(format!(
                "timestamp out of range: week bucket ({weeks} weeks, {})",
                crate::sql::value::format_timestamp_ns(instant_ns)
            )));
        }
        return Ok(out);
    }
    // Edge window (see date_trunc_in_zone): resolve the exact i128
    // truncated wall reading by sampling offsets around it.
    let trunc128 = trunc_pre;
    let clamp_instant =
        |v: i128| -> i64 { v.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64 };
    let mut offs: Vec<i32> = vec![zone.offset_at(instant_ns)];
    for p in WALL_PROBES {
        let o = zone.offset_at(clamp_instant(trunc128 + i128::from(p)));
        if !offs.contains(&o) {
            offs.push(o);
        }
    }
    let mut best: Option<i128> = None;
    for o in &offs {
        let cand128 = trunc128 - i128::from(*o) * 1_000_000_000;
        if cand128 <= i128::from(i64::MIN)
            || cand128 > i128::from(i64::MAX)
            || cand128 > i128::from(instant_ns)
        {
            continue;
        }
        let cand = cand128 as i64;
        if zone.utc_to_wall128(cand) == trunc128 {
            best = Some(match best {
                Some(b) => b.max(cand128),
                None => cand128,
            });
        }
    }
    if let Some(b) = best {
        return Ok(b as i64);
    }
    let max_off = *offs.iter().max().unwrap_or(&0);
    let pre = zone.offset_at(clamp_instant(
        trunc128 - i128::from(max_off) * 1_000_000_000 - 1_000_000_000,
    ));
    let cand128 = trunc128 - i128::from(pre) * 1_000_000_000;
    if cand128 <= i128::from(i64::MIN) || cand128 > i128::from(i64::MAX) {
        return Err(Error::TypeError(format!(
            "timestamp out of range: week bucket ({weeks} weeks, {})",
            crate::sql::value::format_timestamp_ns(instant_ns)
        )));
    }
    Ok(cand128 as i64)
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
pub fn date_trunc_in_zone_fast(unit: &str, instant_ns: i64, zone: &Zone) -> Result<Option<i64>> {
    // UTC is Named (for abbreviation/canonical-name fidelity) but its
    // offset is identically zero, so it takes the Fixed euclid path.
    // (perf recheck: the Named arm's per-row blob lookups made
    // zoned GROUP BY truncation ~30x slower than the previous baseline.)
    let utc_fast = matches!(zone, Zone::Named(chrono_tz::Tz::UTC));
    if utc_fast {
        return date_trunc_in_zone_fast(unit, instant_ns, &Zone::Fixed(0));
    }
    match zone {
        Zone::Fixed(off) => {
            let off_ns = i64::from(*off) * 1_000_000_000;
            let shifted = instant_ns.saturating_add(off_ns);
            if i128::from(instant_ns) + i128::from(off_ns) != i128::from(shifted) {
                // Wall reading saturated at a range edge: the full
                // path truncates the exact i128 wall reading.
                return Ok(None);
            }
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
            // Span arithmetic in i128: truncating a shifted wall
            // reading near i64::MIN (e.g. the first representable
            // instant at day/second width) mathematically lands
            // below MIN, and i64 multiplication would wrap that to
            // a positive near-MAX value instead of erroring.
            let out128 = match span {
                Some(span) => {
                    let s = i128::from(shifted);
                    let sp = i128::from(span);
                    s.div_euclid(sp) * sp - i128::from(off_ns)
                }
                // Calendar units truncate the shifted wall reading in
                // i128: the truncated wall can sit below i64::MIN
                // near the low edge while the converted-back instant
                // (the range check below) is representable.
                None => {
                    crate::sql::value::date_trunc_i128(unit, i128::from(shifted))?
                        - i128::from(off_ns)
                }
            };
            if out128 <= i128::from(i64::MIN) || out128 > i128::from(i64::MAX) {
                return Err(Error::TypeError(format!(
                    "timestamp out of range: date_trunc({unit:?}, {})",
                    crate::sql::value::format_timestamp_ns(instant_ns)
                )));
            }
            Ok(Some(out128 as i64))
        }
        Zone::Named(_) | Zone::Posix(_) => {
            let wall = zone.utc_to_wall(instant_ns);
            if i128::from(instant_ns) + i128::from(zone.offset_at(instant_ns)) * 1_000_000_000
                != i128::from(wall)
            {
                return Ok(None);
            }
            // Truncate in i128: near i64::MIN in a negative-offset
            // zone the truncated wall reading falls below MIN while
            // the instant converted back with this zone's offset is
            // representable. Defer every such shape (and any
            // saturated candidate) to the full path, which resolves
            // the exact wall reading and range-checks only the
            // converted-back instant.
            let trunc128 = crate::sql::value::date_trunc_i128(unit, i128::from(wall))?;
            if trunc128 <= i128::from(i64::MIN) || trunc128 > i128::from(i64::MAX) {
                return Ok(None);
            }
            let trunc = trunc128 as i64;
            let off_ns = i64::from(zone.offset_at(instant_ns)) * 1_000_000_000;
            let cand = trunc.saturating_sub(off_ns);
            if cand == i64::MIN {
                return Ok(None);
            }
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
pub fn extract_from_instant(field: &str, instant_ns: i64, zone: &Zone) -> Result<i64> {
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

    /// Canonical binary key bytes for internal index/grouping keys:
    /// `(months, days, ns)` as big-endian i64s. Style-independent by
    /// construction (never styled text) and injective over the
    /// triple, so equal keys iff equal triples. The wire format
    /// carries the time field in microseconds; internally `ns` is
    /// kept exact so sub-microsecond values stay distinct.
    pub fn canonical_key_bytes(self) -> [u8; 24] {
        let mut out = [0u8; 24];
        out[0..8].copy_from_slice(&self.months.to_be_bytes());
        out[8..16].copy_from_slice(&self.days.to_be_bytes());
        out[16..24].copy_from_slice(&self.ns.to_be_bytes());
        out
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
        let mut tail = parse_interval_full(rest)?;
        // sql_standard distribution over the tail: a leading `-`
        // on the Y-M group negates an all-unsigned tail.
        let lead_neg = stripped.starts_with('-');
        if !ago
            && lead_neg
            && current_interval_style() == IntervalStyle::SqlStandard
            && !rest_has_explicit_sign(rest)
        {
            tail = tail.negated();
        }
        return Some(finish(PgInterval {
            months: ymd.months.checked_add(tail.months)?,
            days: ymd.days.checked_add(tail.days)?,
            ns: ymd.ns.checked_add(tail.ns)?,
        }));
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
        return Some(finish(PgInterval {
            months: 0,
            days,
            ns: if negate_clock {
                ns_mag.checked_neg()?
            } else {
                clock_sign.checked_mul(ns_mag)?
            },
        }));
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
    let mut unsigned_ns = 0i64;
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
                unsigned_ns += acc.ns - before.2;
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
            unsigned_ns += acc.ns - before.2;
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
        acc.ns = acc.ns.checked_sub(unsigned_ns.checked_mul(2)?)?;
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
    let mut out = PgInterval {
        months: iv.months.saturating_add(adj),
        days: iv.days - adj * 30,
        ns: iv.ns,
    };
    // PostgreSQL also borrows a whole month when the day field and
    // the month field have opposite signs (oracle 18.7): a month
    // lends 30 days so the two share one sign.
    while out.days < 0 && out.months > 0 {
        out.months -= 1;
        out.days += 30;
    }
    while out.days > 0 && out.months < 0 {
        out.months += 1;
        out.days -= 30;
    }
    out
}

/// PostgreSQL `justify_hours`: fold whole 24-hour groups from the
/// time field into the day field.
pub fn justify_hours(iv: PgInterval) -> PgInterval {
    let day_ns = 86_400 * 1_000_000_000i64;
    let adj = iv.ns / day_ns;
    let mut out = PgInterval {
        months: iv.months,
        days: iv.days.saturating_add(adj),
        ns: iv.ns - adj * day_ns,
    };
    // PostgreSQL borrows a day when the day and time fields have
    // opposite signs (oracle 18.7): a day lends 24 hours.
    while out.days < 0 && out.ns > 0 {
        out.days += 1;
        out.ns -= day_ns;
    }
    while out.days > 0 && out.ns < 0 {
        out.days -= 1;
        out.ns += day_ns;
    }
    out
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
    // PG builds the POSIX string `<{abbrev}>{-offset}`: for a
    // +05:00 interval the zone displays as `<+05>-05` (abbreviation
    // `+05`, UTC offset +05 east). `format_offset` already renders
    // whole hours as `±HH` and minutes as `±HH:MM`.
    Some(format!(
        "<{}>{}",
        format_offset(secs as i32),
        format_offset(-(secs as i32))
    ))
}

/// PostgreSQL `intervalstyle` values.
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
/// `German, DMY`,...). Returns the canonical SHOW spelling.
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

/// RAII guard entering a session datestyle on this thread until drop
/// (mirrors [`IntervalStyleGuard`]); used to carry the statement's
/// datestyle onto parallel chunk workers (#247).
pub struct DatestyleGuard {
    prev: String,
}

impl Drop for DatestyleGuard {
    fn drop(&mut self) {
        set_current_datestyle(&self.prev);
    }
}

/// Enter `style` as this thread's datestyle until the guard drops.
pub fn enter_datestyle(style: &str) -> DatestyleGuard {
    let prev = current_datestyle();
    set_current_datestyle(style);
    DatestyleGuard { prev }
}

/// Validate an `intervalstyle` value; returns its canonical name.
pub fn canonical_intervalstyle(s: &str) -> Option<String> {
    IntervalStyle::parse(s).map(|st| st.canonical().to_string())
}

/// Render an interval in the session intervalstyle.
pub fn format_interval_pg(iv: PgInterval) -> String {
    format_interval_pg_with(iv, current_interval_style())
}

/// Render an interval in an explicitly carried intervalstyle (#262).
/// Wire encoders pass the style captured once per statement instead
/// of reading this thread's TLS on rayon/tokio pool threads.
pub fn format_interval_pg_with(iv: PgInterval, style: IntervalStyle) -> String {
    match style {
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

/// `H:MM:SS[.frac]` of an interval time field, unsigned (abs).
fn time_abs_str(ns: i64) -> String {
    let a = (ns as i128).unsigned_abs();
    let secs = a / 1_000_000_000;
    let frac = frac_str((a % 1_000_000_000) as u64);
    format!(
        "{}:{:02}:{:02}{frac}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    )
}

/// PostgreSQL `sql_standard` output (oracle-verified):
/// the signed-full form `±Y-M ±D ±H:MM:SS` (all three groups, zero
/// groups included) is used when months mix with a nonzero day or
/// time field, or for nonzero day and time fields of opposite
/// signs;
/// otherwise the compact form drops zero groups (`1-0`, `-3
/// 0:00:00`, `4:05:06`, `0`).
fn format_interval_sql_standard(iv: PgInterval) -> String {
    let years = iv.months / 12;
    let mons = iv.months % 12;
    // With no months, the full form is used exactly when days and
    // time are both nonzero with opposite signs (oracle matrix via
    // make_interval: (d=-3, t=+1h) -> `+0-0 -3 +1:00:00`, while
    // same-sign pairs stay compact).
    let full = (iv.months != 0 && (iv.days != 0 || iv.ns != 0))
        || (iv.months == 0 && iv.days != 0 && iv.ns != 0 && ((iv.days < 0) != (iv.ns < 0)));
    if full {
        let sgn = |neg: bool| if neg { '-' } else { '+' };
        return format!(
            "{}{}-{abs_m} {}{abs_d} {}{}",
            sgn(iv.months < 0),
            years.unsigned_abs(),
            sgn(iv.days < 0),
            sgn(iv.ns < 0),
            time_abs_str(iv.ns),
            abs_m = mons.unsigned_abs(),
            abs_d = iv.days.unsigned_abs(),
        );
    }
    if iv.months != 0 {
        format!(
            "{}{}-{}",
            if iv.months < 0 { "-" } else { "" },
            years.unsigned_abs(),
            mons.unsigned_abs()
        )
    } else if iv.days != 0 {
        format!("{} {}", iv.days, time_abs_str(iv.ns))
    } else if iv.ns != 0 {
        format!(
            "{}{}",
            if iv.ns < 0 { "-" } else { "" },
            time_abs_str(iv.ns)
        )
    } else {
        "0".to_string()
    }
}

fn format_interval_iso8601(iv: PgInterval) -> String {
    // Oracle-verified: never a leading `-P`; every field
    // carries its own sign (`P-1DT-12H`, `PT-4H-5M-6S`).
    let mut out = String::from("P");
    let sgn = |neg: bool| if neg { "-" } else { "" };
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
    if iv.ns != 0 || out == "P" {
        out.push('T');
        let ts = sgn(t < 0);
        if h != 0 {
            out.push_str(&format!("{ts}{h}H"));
        }
        if mi != 0 {
            out.push_str(&format!("{ts}{mi}M"));
        }
        if se != 0 || sub != 0 || (h == 0 && mi == 0) {
            out.push_str(&format!("{ts}{se}{}S", frac_str(sub)));
        }
    }
    out
}

fn format_interval_verbose(iv: PgInterval) -> String {
    // Oracle-verified: negate everything and append
    // `ago` iff the first nonzero field (months, then days, then
    // time) is negative; singular iff the signed value is exactly
    // 1 (seconds: absolute value 1). Zero renders as `@ 0`.
    let flip = if iv.months != 0 {
        iv.months < 0
    } else if iv.days != 0 {
        iv.days < 0
    } else {
        iv.ns < 0
    };
    let abs = if flip { iv.negated() } else { iv };
    let mut parts: Vec<String> = vec!["@".to_string()];
    let years = abs.months / 12;
    let mons = abs.months % 12;
    if years != 0 {
        parts.push(format!(
            "{years} {}",
            if years == 1 { "year" } else { "years" }
        ));
    }
    if mons != 0 {
        parts.push(format!("{mons} {}", if mons == 1 { "mon" } else { "mons" }));
    }
    if abs.days != 0 {
        parts.push(format!(
            "{} {}",
            abs.days,
            if abs.days == 1 { "day" } else { "days" }
        ));
    }
    let t = abs.ns;
    let a = (t as i128).unsigned_abs();
    let secs = a / 1_000_000_000;
    let (h, mi, se) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    let sub = (a % 1_000_000_000) as u64;
    let tsign = if t < 0 { "-" } else { "" };
    if h != 0 {
        let hv = if t < 0 { -(h as i64) } else { h as i64 };
        parts.push(format!(
            "{tsign}{h} {}",
            if hv == 1 { "hour" } else { "hours" }
        ));
    }
    if mi != 0 {
        let mv = if t < 0 { -(mi as i64) } else { mi as i64 };
        parts.push(format!(
            "{tsign}{mi} {}",
            if mv == 1 { "min" } else { "mins" }
        ));
    }
    if se != 0 || sub != 0 {
        parts.push(format!(
            "{tsign}{se}{} {}",
            frac_str(sub),
            if se == 1 && sub == 0 { "sec" } else { "secs" }
        ));
    }
    if parts.len() == 1 {
        parts.push("0".to_string());
    }
    if flip {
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
    // Singular iff the signed value is exactly 1 (
    // `-1 days`, `-1 years`, but `1 day`).
    if years != 0 {
        parts.push(format!(
            "{years} {}",
            if years == 1 { "year" } else { "years" }
        ));
    }
    if mons != 0 {
        parts.push(format!("{mons} {}", if mons == 1 { "mon" } else { "mons" }));
    }
    // Oracle sign matrix: a positive day count following
    // negative months carries an explicit `+` (`-1 mons +3 days`),
    // and that consumes the one `+` slot — otherwise a positive
    // time following a negative month/day field gets it
    // (`-3 days +02:00:00`, `1 mon -3 days +02:00:00`).
    let days_plus = iv.months < 0 && iv.days > 0;
    if iv.days != 0 {
        parts.push(format!(
            "{}{} {}",
            if days_plus { "+" } else { "" },
            iv.days,
            if iv.days == 1 { "day" } else { "days" }
        ));
    }
    // Time part: `-` when the time is negative, else `+` when a
    // printed month/day field is negative and the day field did
    // not already take the `+`.
    let t = iv.ns;
    let tsign = if t < 0 {
        "-"
    } else if !days_plus && (iv.months < 0 || iv.days < 0) {
        "+"
    } else {
        ""
    };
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
        parts.push(format!("{tsign}{h:02}:{mi:02}:{se:02}{frac}"));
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
        // PostgreSQL defines `week` from an interval as 0: an interval
        // has no ISO week (oracle 18.7 /).
        "week" | "weeks" => 0,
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
        // Borrow one month: PostgreSQL borrows the length of the
        // *earlier* date's month (`timestamp_age` in PG's timestamp.c),
        // which keeps the day component non-negative at month ends.
        ady += days_in_month(ly, lmo);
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
        // PostgreSQL 18 counts a *year* in an interval as 365.25 days
        // (31_557_600 s) and a remaining month as 30 days, while an
        // interval's ordering comparison still uses 30 days/month.
        // Keep `total_ns_pg` (360-day) for comparisons and use the
        // calendar-accurate year length only for `extract(epoch)`:
        // 1 year = 31557600 s, 1 mon = 2592000 s (oracle-18.7 verified).
        "epoch" => {
            let years = iv.months / 12;
            let mons = iv.months % 12;
            years as f64 * 31_557_600.0
                + mons as f64 * 2_592_000.0
                + iv.days as f64 * 86_400.0
                + iv.ns as f64 / 1_000_000_000.0
        }
        "second" | "seconds" => signed_within as f64 / 1_000_000_000.0,
        "millisecond" | "milliseconds" => signed_within as f64 / 1_000_000.0,
        "microsecond" | "microseconds" => signed_within as f64 / 1_000.0,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::value::{format_timestamp_ns, format_timestamptz_ns, parse_timestamp_ns};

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
            "2024-03-10 07:30:00"
        );
        // Fall back 2024-11-03: 01:30 occurs twice (EDT then EST).
        // PG picks the SECOND (EST, -05) => 06:30 UTC
        // oracle-verified).
        let amb_wall = parse_timestamp_ns("2024-11-03 01:30:00").expect("wall");
        assert_eq!(
            format_timestamp_ns(z.wall_to_utc(amb_wall)),
            "2024-11-03 06:30:00"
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
        let trunc = date_trunc_in_zone("day", t, &z).expect("trunc");
        assert_eq!(format_timestamp_ns(trunc), "2024-07-15 04:00:00");
        let t2 = parse_timestamp_ns("2024-01-15 12:00:00+00:00").expect("instant");
        let trunc2 = date_trunc_in_zone("day", t2, &z).expect("trunc");
        assert_eq!(format_timestamp_ns(trunc2), "2024-01-15 05:00:00");
    }

    #[test]
    fn date_trunc_in_zone_out_of_range_is_error() {
        // Zoned truncation agrees with the plain path: a result
        // below the representable range is an out-of-range error in
        // every zone shape (UTC, fixed offset, named zone), never a
        // clamped edge instant or the NULL sentinel; representable
        // results are unchanged.
        let instant = parse_timestamp_ns("1999-06-15 12:00:00+00:00").expect("instant");
        for zone in [
            Zone::utc(),
            parse_zone("+05:30").expect("fixed"),
            parse_zone("America/New_York").expect("ny"),
            parse_zone("Asia/Kolkata").expect("kolkata"),
        ] {
            let err = date_trunc_in_zone("millennium", instant, &zone)
                .expect_err("millennium of 1999 is out of range");
            assert!(
                format!("{err:?}").contains("timestamp out of range"),
                "{zone:?}: {err:?}"
            );
            let ok = date_trunc_in_zone("century", instant, &zone).expect("century in range");
            assert!(ok > i64::MIN, "{zone:?}");
        }
        // The first representable instant truncates by microsecond
        // in a fixed positive zone only via an error-free path when
        // the wall result stays in range (1677-10-01 in Kolkata).
        let oct = parse_timestamp_ns("1677-10-01 12:34:56.123456+00:00").expect("instant");
        let kolkata = parse_zone("Asia/Kolkata").expect("kolkata");
        let trunc = date_trunc_in_zone("month", oct, &kolkata).expect("october in range");
        assert!(trunc > i64::MIN);
        // Edge window: the wall reading leaves the i64 range within
        // one offset of an end. A negative-zone instant at the
        // first representable microseconds truncates exactly (its
        // wall reading is the previous day), and a positive-zone
        // instant near the maximum truncates to its local day.
        let ny = parse_zone("America/New_York").expect("ny");
        let first = parse_timestamp_ns("1677-09-21 00:12:43.145225+00:00").expect("first instant");
        assert_eq!(
            date_trunc_in_zone("microsecond", first, &ny).expect("edge trunc"),
            first
        );
        let last = parse_timestamp_ns("2262-04-11 23:47:16.854775+00:00").expect("last instant");
        assert_eq!(
            format_timestamp_ns(date_trunc_in_zone("day", last, &kolkata).expect("edge day")),
            "2262-04-11 18:30:00"
        );
        // The timestamptz rendering of an edge instant uses the
        // exact wall reading, never the saturated range end: the
        // last instant reads as the next local day in a positive
        // zone, and its day/second truncations render on that day.
        // (PostgreSQL 18.7 values, verified against its oracle.)
        assert_eq!(
            format_timestamptz_ns(last, kolkata.clone()),
            "2262-04-12 05:17:16.854775+05:30"
        );
        assert_eq!(
            format_timestamptz_ns(
                date_trunc_in_zone("day", last, &kolkata).expect("edge day"),
                kolkata.clone()
            ),
            "2262-04-12 00:00:00+05:30"
        );
        assert_eq!(
            format_timestamptz_ns(
                date_trunc_in_zone("second", last, &kolkata).expect("edge second"),
                kolkata.clone()
            ),
            "2262-04-12 05:17:16+05:30"
        );
        let kathmandu = parse_zone("Asia/Kathmandu").expect("kathmandu");
        assert_eq!(
            format_timestamptz_ns(
                date_trunc_in_zone("day", last, &kathmandu).expect("edge day"),
                kathmandu
            ),
            "2262-04-12 00:00:00+05:45"
        );
        // Low edge: the first representable instant reads as the
        // previous local day in a negative-offset zone, and a
        // microsecond truncation there renders exactly (its result
        // instant is the first instant itself).
        assert_eq!(
            format_timestamptz_ns(first, ny.clone()),
            "1677-09-20 19:16:41.145225-04:56:02"
        );
        assert_eq!(
            format_timestamptz_ns(
                date_trunc_in_zone("microsecond", first, &ny).expect("edge trunc"),
                ny
            ),
            "1677-09-20 19:16:41.145225-04:56:02"
        );
        // Calendar fields at the edges whose results stay in range
        // render on the truncated local period too.
        for unit in ["week", "month", "quarter", "year"] {
            let rendered = format_timestamptz_ns(
                date_trunc_in_zone(unit, last, &kolkata).expect("edge trunc"),
                kolkata.clone(),
            );
            assert!(rendered.starts_with("2262-"), "{unit}: {rendered}");
        }
        // Low edge in negative-offset zones: the wall reading is
        // in range but its day truncation (local midnight) falls
        // below i64::MIN as a naive value, while the instant
        // converted back (midnight plus the westward offset) is
        // representable and must be returned, not a 22008 error
        // raised on the wall reading. PostgreSQL 18.7 values.
        let low = parse_timestamp_ns("1677-09-22 00:12:43.145225+00:00").expect("low instant");
        let low2 = parse_timestamp_ns("1677-09-21 05:00:00.000000+00:00").expect("low2 instant");
        let mut low_checked = 0u64;
        for (zone_name, instant, expected) in [
            ("Etc/GMT+5", low, "1677-09-21 00:00:00-05"),
            ("Etc/GMT+12", low, "1677-09-21 00:00:00-12"),
            ("+05:30", low, "1677-09-21 00:00:00-05:30"),
            ("+05:45", low, "1677-09-21 00:00:00-05:45"),
            ("America/New_York", low, "1677-09-21 00:00:00-04:56:02"),
            ("America/St_Johns", low, "1677-09-21 00:00:00-03:30:52"),
            ("America/St_Johns", low2, "1677-09-21 00:00:00-03:30:52"),
            ("America/Chicago", low, "1677-09-21 00:00:00-05:50:36"),
        ] {
            let zone = parse_zone(zone_name).expect("zone");
            assert_eq!(
                format_timestamptz_ns(
                    date_trunc_in_zone("day", instant, &zone).expect("low edge day"),
                    zone
                ),
                expected,
                "{zone_name}"
            );
            low_checked += 1;
        }
        // The same instant at week/month width truncates to a wall
        // midnight whose converted-back instant precedes the
        // representable range, so those stay out-of-range errors.
        let gmt5 = parse_zone("Etc/GMT+5").expect("gmt+5");
        for unit in ["week", "month", "quarter", "year"] {
            let err = date_trunc_in_zone(unit, low, &gmt5).expect_err("below range");
            assert!(
                format!("{err:?}").contains("timestamp out of range"),
                "{unit}: {err:?}"
            );
            low_checked += 1;
        }
        assert!(low_checked >= 12, "low_checked={low_checked}");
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
        assert_eq!(format_timestamp_ns(out), "2023-02-28 10:00:00");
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
        assert_eq!(format_timestamp_ns(out), "2024-02-29 10:00:00");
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
    /// PostgreSQL rule that follows from the same vectors
    /// oracle-verified): a wall time inside a spring-forward gap
    /// reads with the pre-transition offset; a wall time inside a
    /// fall-back overlap reads with the post-transition offset
    /// (its second, standard-time occurrence).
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
                Some((n, z)) if n == name => z.clone(),
                _ => {
                    let z = parse_zone(name).unwrap_or_else(|e| panic!("{name}: {e}"));
                    cached = Some((name.to_string(), z.clone()));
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
                // Overlap: mid-overlap wall time uses the
                // post-transition offset, i.e. its second (later)
                // occurrence.
                let wall = (epoch + after + (-delta) / 2) * sec_ns;
                let got = zone.wall_to_utc(wall);
                if got != wall - after * sec_ns {
                    bad("overlap wall", got, wall - after * sec_ns);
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
        // POSIX-signed zone names oracle-verified): the
        // written offset is inverted vs UTC. Bare `±HH:MM` keeps its
        // spelling, has an empty abbreviation and an inverted
        // offset; `±HHMM` is rejected; bare hours display as
        // `<±HH>∓HH` with the offset as written.
        let z = parse_zone("+05:30").expect("off");
        assert_eq!(z.offset_at(0), -19_800);
        assert_eq!(z.abbrev_at(0), "");
        assert_eq!(canonical_zone_name(z), "+05:30");
        assert!(parse_zone("-0500").is_err());
        assert!(parse_zone("+0530").is_err());
        assert!(parse_zone("Z").is_err());
        assert!(parse_zone("+05:30:15").is_err());
        // PG accepts tzdata UTC aliases and system zone names for
        // the session zone, keeping PG's SHOW spelling.
        let z = parse_zone("Zulu").expect("zulu");
        assert_eq!(z.offset_at(0), 0);
        assert_eq!(z.abbrev_at(0), "UTC");
        assert_eq!(canonical_zone_name(z), "Zulu");
        assert_eq!(
            canonical_zone_name(parse_zone("zulu").expect("zulu")),
            "Zulu"
        );
        let z = parse_zone("Universal").expect("universal");
        assert_eq!(canonical_zone_name(z), "Universal");
        let z = parse_zone("localtime").expect("localtime");
        assert_eq!(z.offset_at(0), 0);
        assert_eq!(z.abbrev_at(0), "UTC");
        assert_eq!(canonical_zone_name(z), "localtime");
        let z = parse_zone("posixrules").expect("posixrules");
        // America/New_York rules: EDT in July.
        let jul = parse_timestamp_ns("2024-07-15 12:00:00").expect("jul");
        assert_eq!(z.offset_at(z.wall_to_utc(jul)), -4 * 3600);
        assert_eq!(canonical_zone_name(z), "posixrules");
        let z = parse_zone("UTC+3").expect("utc+3");
        assert_eq!(z.offset_at(0), -10_800);
        assert_eq!(z.abbrev_at(0), "UTC");
        assert_eq!(canonical_zone_name(z), "UTC+3");
        assert_eq!(parse_zone("UTC-3").expect("utc-3").offset_at(0), 10_800);
        let z = parse_zone("+05").expect("+05");
        assert_eq!(z.offset_at(0), 18_000);
        assert_eq!(z.abbrev_at(0), "+05");
        assert_eq!(canonical_zone_name(z), "<+05>-05");
        // Abbreviations are fixed offsets with precedence over the
        // IANA zones of the same name (PG, defect #15); `Factory` is
        // a fixed-zero POSIX zone (abbrev `-00`), and surrounding
        // whitespace is refused (#21).
        // `CET` is also an IANA zone (DST-aware); IANA names win over
        // the fixed-offset abbreviation table (PG zone lookup order).
        assert_eq!(parse_zone("EDT").expect("edt"), Zone::Fixed(-14_400));
        // explicit zone lookups resolve abbreviations first, so
        // `'CET'` is the fixed +01 abbreviation even in summer; the
        // session zone `'CET'` is the DST-aware IANA zone.
        assert_eq!(
            parse_zone_explicit("CET").expect("cet exp"),
            Zone::Fixed(3600)
        );
        assert_eq!(
            parse_zone_explicit("cet").expect("cet exp"),
            Zone::Fixed(3600)
        );
        assert_eq!(
            parse_zone("CET").expect("cet"),
            Zone::Named(chrono_tz::Tz::CET)
        );
        let f = parse_zone("Factory").expect("factory");
        assert_eq!(f.offset_at(0), 0);
        assert_eq!(f.abbrev_at(0), "-00");
        assert_eq!(canonical_zone_name(f), "Factory");
        assert!(parse_zone(" America/New_York").is_err());
        assert!(parse_zone("America/New_York ").is_err());
    }

    #[test]
    fn intervalstyles_match_pg_oracle() {
        let iv = |months: i64, days: i64, ns: i64| PgInterval { months, days, ns };
        let h = 3_600_000_000_000i64;
        let s = 1_000_000_000i64;
        // postgres: singular iff signed value == 1; negative date
        // fields flip the time sign to `+`.
        assert_eq!(format_interval_postgres(iv(-1, 0, 0)), "-1 mons");
        assert_eq!(format_interval_postgres(iv(0, -1, 0)), "-1 days");
        assert_eq!(format_interval_postgres(iv(12, 0, 0)), "1 year");
        assert_eq!(
            format_interval_postgres(iv(-12, 0, 100 * h)),
            "-1 years +100:00:00"
        );
        assert_eq!(
            format_interval_postgres(iv(0, 1, -2 * h)),
            "1 day -02:00:00"
        );
        // Oracle sign matrix: positive days after negative months
        // take the `+`; the time takes it only if days did not.
        assert_eq!(format_interval_postgres(iv(-1, 3, 0)), "-1 mons +3 days");
        assert_eq!(
            format_interval_postgres(iv(-1, 3, 2 * h)),
            "-1 mons +3 days 02:00:00"
        );
        assert_eq!(
            format_interval_postgres(iv(-1, 3, -2 * h)),
            "-1 mons +3 days -02:00:00"
        );
        assert_eq!(
            format_interval_postgres(iv(0, -3, 2 * h)),
            "-3 days +02:00:00"
        );
        assert_eq!(
            format_interval_postgres(iv(1, -3, 2 * h)),
            "1 mon -3 days +02:00:00"
        );
        // sql_standard: compact vs signed-full forms.
        assert_eq!(format_interval_sql_standard(iv(0, 0, 0)), "0");
        assert_eq!(format_interval_sql_standard(iv(13, 0, 0)), "1-1");
        assert_eq!(format_interval_sql_standard(iv(-11, 0, 0)), "-0-11");
        // Opposite-sign day/time pairs take the full form either
        // way round (oracle make_interval matrix).
        assert_eq!(
            format_interval_sql_standard(iv(0, -3, 4 * h + 5 * 60 * s + 6 * s)),
            "+0-0 -3 +4:05:06"
        );
        assert_eq!(
            format_interval_sql_standard(iv(0, 1, -2 * h)),
            "+0-0 +1 -2:00:00"
        );
        assert_eq!(
            format_interval_sql_standard(iv(0, -1, 2 * h)),
            "+0-0 -1 +2:00:00"
        );
        assert_eq!(
            format_interval_sql_standard(iv(14, 3, 4 * h + 5 * 60 * s + 6 * s)),
            "+1-2 +3 +4:05:06"
        );
        // iso_8601: per-field signs, never a leading `-P`.
        assert_eq!(format_interval_iso8601(iv(-12, 0, -12 * h)), "P-1YT-12H");
        assert_eq!(format_interval_iso8601(iv(0, -1, -12 * h)), "P-1DT-12H");
        assert_eq!(format_interval_iso8601(iv(0, 0, 0)), "PT0S");
        assert_eq!(format_interval_iso8601(iv(11, 0, 0)), "P11M");
        assert_eq!(
            format_interval_iso8601(iv(0, 0, -(4 * h + 5 * 60 * s + 6 * s))),
            "PT-4H-5M-6S"
        );
        // postgres_verbose: flip-all + `ago` iff first nonzero
        // field is negative; secs singular by absolute value.
        assert_eq!(
            format_interval_verbose(iv(-14, 3, 4 * h + 5 * 60 * s + 6 * s)),
            "@ 1 year 2 mons -3 days -4 hours -5 mins -6 secs ago"
        );
        assert_eq!(format_interval_verbose(iv(0, 0, 0)), "@ 0");
        assert_eq!(
            format_interval_verbose(iv(1, 0, -(h + 60 * s + s))),
            "@ 1 mon -1 hours -1 mins -1 sec"
        );
    }

    #[test]
    fn sql_standard_input_sign_distribution() {
        // Oracle-verified: under sql_standard, a leading
        // `-` negates every later unsigned field, but only when no
        // later field has an explicit sign.
        let _g = enter_interval_style(IntervalStyle::SqlStandard);
        let t = 4 * 3_600_000_000_000i64 + 5 * 60_000_000_000 + 6_000_000_000;
        assert_eq!(
            parse_interval_full("-14 mons 3 days 4:05:06"),
            Some(PgInterval {
                months: -14,
                days: -3,
                ns: -t
            })
        );
        assert_eq!(
            parse_interval_full("-25 years 5 mons 3 days 100 hours"),
            Some(PgInterval {
                months: -305,
                days: -3,
                ns: -100 * 3_600_000_000_000
            })
        );
        // An explicit sign anywhere later disables distribution.
        assert_eq!(
            parse_interval_full("-3 years 1 mons 45 days -100 hours"),
            Some(PgInterval {
                months: -35,
                days: 45,
                ns: -100 * 3_600_000_000_000
            })
        );
        assert_eq!(
            parse_interval_full("-1-2 3 04:05:06"),
            Some(PgInterval {
                months: -14,
                days: -3,
                ns: -t
            })
        );
        assert_eq!(
            parse_interval_full("-3 04:05:06"),
            Some(PgInterval {
                months: 0,
                days: -3,
                ns: -t
            })
        );
    }

    #[test]
    fn posix_zone_parsing_bounded_1m_names_16_threads() {
        // Determinism (#244): the old version asserted a wall-clock
        // ratio (`second_half <= first_half*8 + 500ms`, two timing
        // samples that are not ordered on a loaded host — the
        // leader-attached flake) and a process-wide RSS-growth
        // bound (unattributable in a parallel `--lib` binary, where
        // sibling tests allocate concurrently). Both are gone. The
        // retained proof is state-based:
        //   * correctness — all 1M distinct names parse to the
        //     right offset, and re-parsing sampled names yields
        //     identical canonical names;
        //   * bounded memory by construction — the `parse_zone`
        //     cache exercised here is a one-entry thread-local
        //     (`Option<(String, Zone)>`): after parsing many
        //     distinct names on this thread it still holds exactly
        //     one entry, the last name parsed. There is no
        //     per-name accumulation to grow with distinct inputs,
        //     which is the structural form of the old RSS bound.
        // The 120 s elapsed check remains only as an anti-hang
        // guard (a catastrophic complexity regression would blow
        // the harness timeout long before it).
        use std::sync::{Arc, Barrier};
        use std::time::{Duration, Instant};
        const THREADS: usize = 16;
        const PER_THREAD: usize = 62_500; // 1,000,000 distinct strings total
        let barrier = Arc::new(Barrier::new(THREADS));
        let t0 = Instant::now();
        let mut handles = Vec::with_capacity(THREADS);
        for tid in 0..THREADS {
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                let mut samples: Vec<(String, String)> = Vec::new();
                for i in 0..PER_THREAD {
                    let name = format!("<Z{tid}x{i}>-05");
                    let zone = parse_zone(&name).unwrap_or_else(|e| panic!("{name}: {e}"));
                    assert_eq!(zone.offset_at(0), 5 * 3600);
                    if samples.len() < 64 {
                        samples.push((name, canonical_zone_name(zone)));
                    }
                }
                // Repeated parses of the same strings must be identical.
                for (name, want_display) in &samples {
                    let zone = parse_zone(name).unwrap_or_else(|e| panic!("{name}: {e}"));
                    assert_eq!(zone.offset_at(0), 5 * 3600);
                    assert_eq!(&canonical_zone_name(zone), want_display);
                }
            }));
        }
        for h in handles {
            h.join().expect("worker thread must not panic or deadlock");
        }
        // Structural bound on this thread: parse 1,000 more
        // distinct names; the one-entry cache must hold exactly
        // the last one (N=1000 distinct names, 1 retained entry).
        let mut last = String::new();
        for i in 0..1000 {
            last = format!("<Zmainx{i}>-05");
            let zone = parse_zone(&last).unwrap_or_else(|e| panic!("{last}: {e}"));
            assert_eq!(zone.offset_at(0), 5 * 3600);
        }
        PARSE_ZONE_CACHE.with(|c| {
            let held = c.borrow();
            match held.as_ref() {
                Some((name, zone)) => {
                    assert_eq!(
                        name, &last,
                        "one-entry parse_zone cache must retain only the last parsed name"
                    );
                    assert_eq!(zone.offset_at(0), 5 * 3600);
                }
                None => panic!("parse_zone cache empty after parsing distinct names"),
            }
        });
        let elapsed = t0.elapsed();
        eprintln!(
            "posix_zone_parsing_bounded: 1M names parsed in {elapsed:?} (anti-hang bound 120s)"
        );
        assert!(
            elapsed < Duration::from_secs(120),
            "1M distinct zone parses took {elapsed:?} (anti-hang)"
        );
    }

    #[test]
    fn utc_to_wall_slice_matches_scalar_conversion() {
        // 2024-01-15, 2024-03-10 (spring gap), 2024-11-03 (fall overlap),
        // 1969, and 2099 (after the last explicit transition -> footer era).
        let mut samples: Vec<i64> = Vec::new();
        for (y, mo, d, h) in [
            (2024, 1, 15, 12),
            (2024, 3, 10, 6),
            (2024, 3, 10, 7),
            (2024, 11, 3, 5),
            (2024, 11, 3, 6),
            (2024, 11, 3, 7),
            (1969, 12, 31, 23),
            (2099, 7, 1, 12),
            (2099, 12, 1, 12),
        ] {
            let days =
                crate::sql::value::days_from_civil(i64::from(y), i64::from(mo), i64::from(d));
            samples.push(
                days * 86_400 * 1_000_000_000 + i64::from(h) * 3_600_000_000_000 + 123_456_789,
            );
        }
        // Ascending with a NULL slot, duplicates, descending order, and an
        // isolated NULL.
        let mut input = Vec::new();
        for &ns in &samples[..5] {
            input.push(ns);
        }
        input.push(i64::MIN);
        for &ns in samples[5..].iter().rev() {
            input.push(ns);
        }
        input.push(samples[0]);
        input.push(i64::MIN);
        input.push(samples[3]);

        for name in ["America/New_York", "Europe/Amsterdam", "UTC", "UTC+3"] {
            let zone = parse_zone(name).expect(name);
            let got = zone.utc_to_wall_slice(&input, i64::MIN);
            assert_eq!(got.len(), input.len());
            for (idx, (&ns, got)) in input.iter().zip(&got).enumerate() {
                let want = if ns == i64::MIN {
                    None
                } else {
                    Some(zone.utc_to_wall(ns))
                };
                assert_eq!(*got, want, "{name} index {idx} ns {ns}");
            }
        }
        assert!(parse_zone("America/New_York")
            .unwrap()
            .utc_to_wall_slice(&[i64::MIN, i64::MIN], i64::MIN)
            .iter()
            .all(|v| v.is_none()));
    }
}
