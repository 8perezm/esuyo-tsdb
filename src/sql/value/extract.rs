use super::*;

/// A parsed `extract(part FROM ts)` field.
///
/// Parsing used to happen inside the per-row loop (`extract_part_ns`
/// lowercased and allocated a `String` for every row of a 1B-row scan).
/// Callers that evaluate `extract` over a column resolve the part once
/// per chunk into this enum and then call [`ExtractPart::apply`] per row.
/// `extract_part_ns` is retained for the scalar/generic paths with the
/// exact same results and error text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExtractPart {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
    /// PostgreSQL `dow`: Sunday = 0.. Saturday = 6.
    Dow,
    /// PostgreSQL `isodow`: Monday = 1.. Sunday = 7.
    IsoDow,
    /// Day of year, 1-based.
    Doy,
    /// ISO week number, 1..53.
    Week,
    /// ISO week-numbering year.
    IsoYear,
    /// Calendar quarter, 1..4.
    Quarter,
    /// The seconds field times 1000, as PostgreSQL (fractional fields are
    /// handled by `extract_float_field` on the vector path).
    Milliseconds,
    /// The seconds field times 1 000 000, as PostgreSQL.
    Microseconds,
    /// `floor(astronomical_year / 10)`, as PostgreSQL.
    Decade,
    /// Calendar century of the astronomical year, as PostgreSQL:
    /// `(y-1)/100+1` for `y > 0`, `floor((y-1)/100)` otherwise.
    Century,
    /// Calendar millennium, analogous to [`ExtractPart::Century`].
    Millennium,
}

/// PostgreSQL display year for an astronomical year: years ≤ 0 are
/// BC, so astronomical −43 displays as −44 (44 BC), 0 as −1 (1 BC).
#[inline]
pub(crate) fn display_year_of(astro_year: i64) -> i64 {
    if astro_year <= 0 {
        astro_year - 1
    } else {
        astro_year
    }
}

#[inline]
pub(crate) fn century_of(year: i64) -> i64 {
    // `year` is the astronomical year (0 = 1 BC). Oracle-verified
    // 1 BC → −1, 100 BC → −1, 101 BC → −2.
    if year > 0 {
        (year - 1) / 100 + 1
    } else {
        (year - 1).div_euclid(100)
    }
}

#[inline]
fn millennium_of(year: i64) -> i64 {
    if year > 0 {
        (year - 1) / 1000 + 1
    } else {
        (year - 1).div_euclid(1000)
    }
}

/// PostgreSQL `extract(julian …)`: days since the Julian epoch
/// with the day starting at midnight — for unix day `d`
/// and within-day fraction `f`, `d + 2440588 + f`. Applied to the
/// wall-clock reading for timestamptz (session zone), to the naive
/// reading for timestamp/date.
pub(crate) fn pg_julian(ns: i64) -> f64 {
    ns.div_euclid(NS_PER_DAY) as f64
        + 2_440_588.0
        + ns.rem_euclid(NS_PER_DAY) as f64 / NS_PER_DAY as f64
}

/// Exact PostgreSQL `extract(julian FROM...)` numeric result.
///
/// PostgreSQL computes `numeric_add(date2j, numeric_div(time_usec,
/// 86400000000))` where `select_div_scale` uses base-10000 digit
/// groups and at least 16 significant digits. Reproduce that scale
/// and rounding directly so the displayed numeric has the same
/// fractional digits as PG 18 (28 for midnight, 20 or 24 depending
/// on the leading digit of the time field). `date_only` returns the
/// bare integer day (dscale 0), matching `extract(julian FROM date)`.
pub(crate) fn pg_julian_numeric(ns: i64, date_only: bool) -> Decimal {
    let day = ns.div_euclid(NS_PER_DAY) + 2_440_588;
    if date_only {
        return Decimal::from_i128(i128::from(day));
    }
    // PostgreSQL TIMESTAMP stores microseconds; the time-of-day
    // numerator is the positive microsecond count within the day.
    let rem_ns = ns.rem_euclid(NS_PER_DAY);
    let time_usec = (rem_ns / 1_000) as i128;
    const DENOM: i128 = 86_400_000_000; // SECS_PER_DAY * 1_000_000
                                        // Base-10000 weight/first digit of the denominator 86400000000
                                        // is weight 2, first digit 864. For the numerator, derive the
                                        // leading group from its decimal digit count.
    let digits = if time_usec == 0 {
        0usize
    } else {
        time_usec.to_string().len()
    };
    let (weight1, firstdigit1) = if digits == 0 {
        (0i32, 0i128)
    } else {
        let w = ((digits - 1) / 4) as i32;
        let lead_len = (digits - 1) % 4 + 1;
        let scale = 10i128.pow((digits - lead_len) as u32);
        (w, time_usec / scale)
    };
    let mut qweight = weight1 - 2;
    if firstdigit1 <= 864 {
        qweight -= 1;
    }
    let rscale = (16 - qweight * 4).clamp(0, 28) as usize;
    // Long division of time_usec / DENOM to rscale fractional digits,
    // rounded half away from zero (PG numeric division rounding).
    let mut rem = time_usec;
    let mut frac: Vec<u8> = Vec::with_capacity(rscale);
    for _ in 0..rscale {
        rem *= 10;
        let d = (rem / DENOM) as u8;
        rem %= DENOM;
        frac.push(b'0' + d);
    }
    let mut int_day = day;
    if rem * 2 >= DENOM {
        let mut carry = true;
        for b in frac.iter_mut().rev() {
            if *b == b'9' {
                *b = b'0';
            } else {
                *b += 1;
                carry = false;
                break;
            }
        }
        if carry {
            int_day += 1;
        }
    }
    let frac_str = std::str::from_utf8(&frac).unwrap_or("0");
    let text = format!("{int_day}.{frac_str}");
    Decimal::parse(&text).unwrap_or_else(|_| Decimal::from_i128(i128::from(int_day)))
}

impl ExtractPart {
    /// Parse a field name. Case-insensitive and whitespace-tolerant,
    /// matching the legacy `trim().to_ascii_lowercase()` behaviour. The
    /// success path allocates nothing; the error message is built only
    /// on the error path.
    pub(crate) fn parse(part: &str) -> std::result::Result<Self, String> {
        let p = part.trim();
        if p.eq_ignore_ascii_case("year") || p.eq_ignore_ascii_case("years") {
            Ok(ExtractPart::Year)
        } else if p.eq_ignore_ascii_case("month") || p.eq_ignore_ascii_case("months") {
            Ok(ExtractPart::Month)
        } else if p.eq_ignore_ascii_case("day") || p.eq_ignore_ascii_case("days") {
            Ok(ExtractPart::Day)
        } else if p.eq_ignore_ascii_case("hour") || p.eq_ignore_ascii_case("hours") {
            Ok(ExtractPart::Hour)
        } else if p.eq_ignore_ascii_case("minute") || p.eq_ignore_ascii_case("minutes") {
            Ok(ExtractPart::Minute)
        } else if p.eq_ignore_ascii_case("second") || p.eq_ignore_ascii_case("seconds") {
            Ok(ExtractPart::Second)
        } else if p.eq_ignore_ascii_case("dow") {
            Ok(ExtractPart::Dow)
        } else if p.eq_ignore_ascii_case("isodow") {
            Ok(ExtractPart::IsoDow)
        } else if p.eq_ignore_ascii_case("doy") {
            Ok(ExtractPart::Doy)
        } else if p.eq_ignore_ascii_case("week") || p.eq_ignore_ascii_case("weeks") {
            Ok(ExtractPart::Week)
        } else if p.eq_ignore_ascii_case("isoyear") {
            Ok(ExtractPart::IsoYear)
        } else if p.eq_ignore_ascii_case("quarter") || p.eq_ignore_ascii_case("quarters") {
            Ok(ExtractPart::Quarter)
        } else if p.eq_ignore_ascii_case("millisecond") || p.eq_ignore_ascii_case("milliseconds") {
            Ok(ExtractPart::Milliseconds)
        } else if p.eq_ignore_ascii_case("microsecond") || p.eq_ignore_ascii_case("microseconds") {
            Ok(ExtractPart::Microseconds)
        } else if p.eq_ignore_ascii_case("decade") || p.eq_ignore_ascii_case("decades") {
            Ok(ExtractPart::Decade)
        } else if p.eq_ignore_ascii_case("century") || p.eq_ignore_ascii_case("centuries") {
            Ok(ExtractPart::Century)
        } else if p.eq_ignore_ascii_case("millennium") || p.eq_ignore_ascii_case("millennia") {
            Ok(ExtractPart::Millennium)
        } else {
            let other = p.to_ascii_lowercase();
            Err(format!(
                "extract part {other:?} (supported: year, month, day, hour, minute, second, \
                 dow, isodow, doy, week, isoyear, quarter, decade, century, millennium, \
                 julian, epoch, milliseconds, microseconds)"
            ))
        }
    }

    /// The extracted component for `ns` (UTC). Time-of-day parts use
    /// arithmetic on the within-day remainder, identical to `split_ns`
    /// because `split_ns` also takes `rem_euclid(NS_PER_DAY)` first;
    /// calendar parts reuse `split_ns` itself.
    #[inline]
    pub(crate) fn apply(self, ns: i64) -> i64 {
        match self {
            // PG `year` is the *display* year (44 BC → −44).
            ExtractPart::Year => display_year_of(split_ns(ns).0),
            ExtractPart::Month => i64::from(split_ns(ns).1),
            ExtractPart::Day => i64::from(split_ns(ns).2),
            ExtractPart::Hour | ExtractPart::Minute | ExtractPart::Second => {
                let rem = ns.rem_euclid(NS_PER_DAY);
                match self {
                    ExtractPart::Hour => rem / (3600 * NS_PER_SECOND),
                    ExtractPart::Minute => (rem % (3600 * NS_PER_SECOND)) / (60 * NS_PER_SECOND),
                    ExtractPart::Second => (rem % (60 * NS_PER_SECOND)) / NS_PER_SECOND,
                    _ => unreachable!(),
                }
            }
            // Calendar fields use the same day count as `split_ns`;
            // epoch day 0 (1970-01-01) was a Thursday (dow 4 / isodow 4).
            ExtractPart::Dow => (ns.div_euclid(NS_PER_DAY) + 4).rem_euclid(7),
            ExtractPart::IsoDow => (ns.div_euclid(NS_PER_DAY) + 3).rem_euclid(7) + 1,
            ExtractPart::Doy => {
                let days = ns.div_euclid(NS_PER_DAY);
                days - days_from_civil(civil_from_days(days).0, 1, 1) + 1
            }
            ExtractPart::Week | ExtractPart::IsoYear => {
                let days = ns.div_euclid(NS_PER_DAY);
                // ISO year = calendar year of the Thursday in this week.
                let dow_mon = (days + 3).rem_euclid(7);
                let thursday = days + 3 - dow_mon;
                let iso_year = civil_from_days(thursday).0;
                if self == ExtractPart::IsoYear {
                    display_year_of(iso_year)
                } else {
                    // ISO week from day-of-year and ISO weekday:
                    // (doy - isodow + 10) / 7.  Dec 28 is always in the
                    // last ISO week, so it supplies 52/53 for the
                    // previous-year boundary case.
                    let week_of = |day: i64| -> i64 {
                        let yr = civil_from_days(day).0;
                        let doy = day - days_from_civil(yr, 1, 1) + 1;
                        let isodow = (day + 3).rem_euclid(7) + 1;
                        (doy - isodow + 10) / 7
                    };
                    let year = civil_from_days(days).0;
                    if iso_year < year {
                        week_of(days_from_civil(iso_year, 12, 28))
                    } else if iso_year > year {
                        1
                    } else {
                        week_of(days)
                    }
                }
            }
            ExtractPart::Quarter => (i64::from(split_ns(ns).1) - 1) / 3 + 1,
            ExtractPart::Milliseconds => ns.rem_euclid(60 * NS_PER_SECOND) / 1_000_000,
            ExtractPart::Microseconds => ns.rem_euclid(60 * NS_PER_SECOND) / 1_000,
            // floor division on the astronomical year:
            // 1 BC (astro 0) → 0, 9 BC (astro −8) → −1, 44 BC → −5.
            ExtractPart::Decade => split_ns(ns).0.div_euclid(10),
            ExtractPart::Century => century_of(split_ns(ns).0),
            ExtractPart::Millennium => millennium_of(split_ns(ns).0),
        }
    }

    /// Like [`apply`](Self::apply) for a `TIME` value: the distinct
    /// parsed `24:00:00` (ns = one day) extracts hour 24, as in PG,
    /// instead of wrapping to hour 0.
    #[inline]
    pub(crate) fn apply_time(self, ns: i64) -> i64 {
        if ns == NS_PER_DAY && self == ExtractPart::Hour {
            24
        } else {
            self.apply(ns)
        }
    }
}

/// `extract(part FROM ts)` for year/month/day/hour/minute/second (UTC).
pub(crate) fn extract_part_ns(part: &str, ns: i64) -> Result<i64> {
    let part = ExtractPart::parse(part).map_err(Error::Unsupported)?;
    Ok(part.apply(ns))
}

/// Reject temporal casts PostgreSQL does not define (`pg_cast`, oracle
/// 18.7). Casts to `text` (I/O) and everything not involving a temporal
/// source are outside this matrix and stay permitted. An illegal cast
/// is `cannot_coerce` (42846) in PostgreSQL.
pub(crate) fn validate_temporal_cast(from: SqlType, to: SqlType) -> Result<()> {
    let temporal = |t: SqlType| {
        matches!(
            t,
            SqlType::Date
                | SqlType::Time
                | SqlType::Timestamp
                | SqlType::TimestampTz
                | SqlType::Interval
        )
    };
    if !temporal(from) || to == SqlType::Text || to == SqlType::Null || from == SqlType::Null {
        return Ok(());
    }
    let allowed = match from {
        SqlType::Date => matches!(
            to,
            SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date
        ),
        SqlType::Time => matches!(to, SqlType::Interval | SqlType::Time),
        SqlType::Timestamp => matches!(
            to,
            SqlType::Date | SqlType::Time | SqlType::TimestampTz | SqlType::Timestamp
        ),
        SqlType::TimestampTz => matches!(
            to,
            SqlType::Date | SqlType::Time | SqlType::Timestamp | SqlType::TimestampTz
        ),
        SqlType::Interval => matches!(to, SqlType::Time | SqlType::Interval),
        _ => true,
    };
    if allowed {
        Ok(())
    } else {
        Err(Error::TypeError(format!(
            "cannot cast type {} to {}",
            pg_temporal_type_name(from),
            pg_temporal_type_name(to)
        )))
    }
}

/// The PostgreSQL display name of the source type in an `extract`
/// "unit not supported for type" error (oracle 18.7).
pub(crate) fn pg_temporal_type_name(ty: SqlType) -> &'static str {
    match ty {
        SqlType::Timestamp => "timestamp without time zone",
        SqlType::TimestampTz => "timestamp with time zone",
        SqlType::Date => "date",
        SqlType::Time => "time without time zone",
        SqlType::Interval => "interval",
        _ => "unknown",
    }
}

/// Validate an `extract`/`date_part` field against its source type using
/// PostgreSQL 18's full field×type matrix (oracle-verified on PG 18.7).
///
/// * timestamp / timestamptz: every calendar and time field; `timezone*`
///   only on timestamptz.
/// * date: calendar fields + `epoch` + `julian`, never clock fields or
///   `timezone*`.
/// * time: only clock fields (`hour`…`microsecond`) + `epoch`.
/// * interval: symbolic date/time fields + `epoch` + `week` (which PG
///   defines as 0), but no `doy`/`dow`/`isodow`/`isoyear`/`julian`/`timezone*`.
///
/// An unsupported combination is a `feature_not_supported` (0A000) in
/// PostgreSQL; the engine's `Error::Unsupported` maps to that SQLSTATE.
pub(crate) fn validate_extract_unit(field: &str, ty: SqlType, date_part: bool) -> Result<()> {
    let f = field.trim().to_ascii_lowercase();
    let time_field = matches!(
        f.as_str(),
        "hour"
            | "hours"
            | "minute"
            | "minutes"
            | "second"
            | "seconds"
            | "millisecond"
            | "milliseconds"
            | "microsecond"
            | "microseconds"
    );
    let tz_field = matches!(
        f.as_str(),
        "timezone" | "timezone_hour" | "timezone_hours" | "timezone_minute" | "timezone_minutes"
    );
    let calendar_field = matches!(
        f.as_str(),
        "year"
            | "years"
            | "month"
            | "months"
            | "day"
            | "days"
            | "quarter"
            | "quarters"
            | "week"
            | "weeks"
            | "doy"
            | "dow"
            | "isodow"
            | "isoyear"
            | "decade"
            | "decades"
            | "century"
            | "centuries"
            | "millennium"
            | "millennia"
    );
    // Only validate *recognised* PostgreSQL temporal fields. A completely
    // unknown field (e.g. "fortnight") is rejected downstream by the
    // existing `extract part` path, whose error text existing tests rely
    // on; is about fields PG recognises but disallows for a type.
    let known = time_field || tz_field || calendar_field || f == "julian" || f == "epoch";
    if !known {
        return Ok(());
    }
    let ok = match ty {
        SqlType::TimestampTz => {
            time_field || tz_field || calendar_field || f == "julian" || f == "epoch"
        }
        SqlType::Timestamp => time_field || calendar_field || f == "julian" || f == "epoch",
        // `date_part(text, date)` is more permissive than
        // `extract(field FROM date)`: PG returns 0 for clock fields on a
        // DATE through the function form (oracle 18.7), while EXTRACT
        // rejects them with 0A000.
        SqlType::Date => {
            calendar_field || f == "julian" || f == "epoch" || (date_part && time_field)
        }
        SqlType::Time => time_field || f == "epoch",
        SqlType::Interval => time_field || calendar_field || f == "epoch",
        _ => false,
    };
    // Interval rejects the purely-calendar day-of-year/weekday fields and
    // `julian`/`timezone*` even though it accepts year/month/day/quarter.
    let ok = ok
        && !(ty == SqlType::Interval
            && matches!(
                f.as_str(),
                "doy"
                    | "dow"
                    | "isodow"
                    | "isoyear"
                    | "julian"
                    | "timezone"
                    | "timezone_hour"
                    | "timezone_hours"
                    | "timezone_minute"
                    | "timezone_minutes"
            ));
    if ok {
        Ok(())
    } else {
        Err(Error::Unsupported(format!(
            "unit {:?} not supported for type {}",
            field.trim(),
            pg_temporal_type_name(ty)
        )))
    }
}

/// Current time as ns since the Unix epoch.
pub(crate) fn now_ns() -> i64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
        Err(_) => 0,
    }
}
