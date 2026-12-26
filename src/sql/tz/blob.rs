use super::*;

pub(super) const DAY_NS: i64 = NS_PER_DAY;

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

pub(super) fn is_leap_year(y: i64) -> bool {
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
pub(super) fn mapped_instant_ns(ns: i64) -> i64 {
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
static TZDATA: &[u8] = include_bytes!("../tzdata.bin");

pub(super) struct BlobZone {
    pub(super) footer: String,
    pub(super) types: Vec<(i32, bool, String)>,
    pub(super) init: usize,
    pub(super) transitions: Vec<(i64, usize)>,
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

pub(super) fn blob_zone_for(tz: chrono_tz::Tz) -> Option<std::sync::Arc<BlobZone>> {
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

/// Abbreviation from a POSIX footer for the given UTC offset.
pub(super) fn footer_abbrev(footer: &str, off: i32) -> Option<String> {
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
pub(super) fn footer_offset(footer: &str, epoch_sec: i64) -> Option<i32> {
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
pub(super) fn tz_offset_at(tz: chrono_tz::Tz, ns: i64) -> i32 {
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
pub(super) fn blob_wall_fast(zone: &BlobZone, wall_ns: i64) -> Option<i64> {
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

pub(super) const WALL_PROBES: [i64; 9] = [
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
pub(super) fn sampled_wall_to_utc(zone: &Zone, wall_ns: i64) -> i64 {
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

pub(super) fn sampled_wall_candidates(zone: &Zone, wall_ns: i64) -> Vec<i64> {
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
