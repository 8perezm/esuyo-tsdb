use super::*;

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

pub fn current_interval_style() -> IntervalStyle {
    match SESSION_INTERVAL_STYLE.with(|c| c.get()) {
        1 => IntervalStyle::PostgresVerbose,
        2 => IntervalStyle::SqlStandard,
        3 => IntervalStyle::Iso8601,
        _ => IntervalStyle::Postgres,
    }
}

pub struct IntervalStyleGuard {
    pub(super) prev: IntervalStyle,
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
    pub(super) prev: String,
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
pub(super) fn format_interval_sql_standard(iv: PgInterval) -> String {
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

pub(super) fn format_interval_iso8601(iv: PgInterval) -> String {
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

pub(super) fn format_interval_verbose(iv: PgInterval) -> String {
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
/// interval, field-wise over the wall readings `a_ns`/`b_ns` with
/// borrowing from the next larger field, exactly as PG's
/// `timestamp_age`/`timestamptz_age`: form the field differences,
/// negate every field when `a` is the earlier *instant*
/// (`a_before_b`; for timestamptz inputs PG compares instants, not
/// wall readings — the two orders differ inside a fall-back fold,
/// where the first-occurrence wall reading precedes the source's
/// wall reading but its instant does not), propagate negative
/// fields upward (the day borrow takes the length of `a`'s month
/// when `a_before_b`, else `b`'s month), then restore the sign.
pub fn age_interval(a_ns: i64, b_ns: i64, a_before_b: bool) -> PgInterval {
    let (ay, amo_u, ad, ah, am, asec, asub) = crate::sql::value::split_ns_pub(a_ns);
    let (by, bmo_u, bd, bh, bm, bsec, bsub) = crate::sql::value::split_ns_pub(b_ns);
    let sgn: i64 = if a_before_b { -1 } else { 1 };
    let mut usec = sgn * (asub - bsub);
    let mut sec = sgn * (asec - bsec);
    let mut min = sgn * (am - bm);
    let mut hour = sgn * (ah - bh);
    let mut mday = sgn * (i64::from(ad) - i64::from(bd));
    let mut mon = sgn * (i64::from(amo_u) - i64::from(bmo_u));
    let mut year = sgn * (ay - by);
    while usec < 0 {
        usec += 1_000_000_000;
        sec -= 1;
    }
    while sec < 0 {
        sec += 60;
        min -= 1;
    }
    while min < 0 {
        min += 60;
        hour -= 1;
    }
    while hour < 0 {
        hour += 24;
        mday -= 1;
    }
    while mday < 0 {
        if a_before_b {
            mday += days_in_month(ay, i64::from(amo_u));
        } else {
            mday += days_in_month(by, i64::from(bmo_u));
        }
        mon -= 1;
    }
    while mon < 0 {
        mon += 12;
        year -= 1;
    }
    if a_before_b {
        usec = -usec;
        sec = -sec;
        min = -min;
        hour = -hour;
        mday = -mday;
        mon = -mon;
        year = -year;
    }
    PgInterval {
        months: year * 12 + mon,
        days: mday,
        ns: (hour * 3600 + min * 60 + sec) * 1_000_000_000 + usec,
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
