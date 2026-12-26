use super::*;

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
