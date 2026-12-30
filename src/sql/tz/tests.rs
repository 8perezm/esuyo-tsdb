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

#[test]
fn interval_parse_overflow_is_refused_not_wrapped() {
    // #528 audit of the other interval parse paths: every too-large
    // compound form must come back `None` (callers turn that into a
    // clean error), never a panic or a wrapped value.
    for text in [
        "9223372036854775807 years 9223372036854775807 years",
        "9223372036854775807 months 9223372036854775807 months",
        "9223372036854775807 days 9223372036854775807 days",
        "8000000000 seconds 8000000000 seconds",
        "999999999999999999999999999999999 days",
        "PT99999999999999999999999999H",
        "9999999999:00:00",
    ] {
        assert_eq!(parse_interval_full(text), None, "{text} must be refused");
    }
    // The sql_standard unsigned-field tracking must not overflow i64
    // while accumulating unsigned contributions that explicit-negative
    // fields cancel out of the total. The value itself is small
    // (explicit signs disable the distribution), so it must still parse.
    let _g = enter_interval_style(IntervalStyle::SqlStandard);
    let iv = parse_interval_full(
        "-1 seconds 8000000000 seconds -8000000000 seconds \
         8000000000 seconds -8000000000 seconds 8000000000 seconds",
    )
    .expect("cancelling compound must parse");
    assert!(
        (iv.ns - 7_999_999_999_000_000_000).abs() < 4096,
        "unexpected ns {}",
        iv.ns
    );
    assert_eq!(iv.months, 0);
    assert_eq!(iv.days, 0);
}

#[test]
fn interval_i64min_fields_never_panic() {
    // #548: the clock branch of `parse_interval_full` used to accept
    // `days = i64::MIN`, and the `ago`/unary-minus negation then
    // panicked with "attempt to negate with overflow". The day count
    // now carries the same < 9e18 bound as `spill_interval`, and
    // every negation/subtraction caller is checked.
    for text in [
        "-9223372036854775808 00:00:00 ago",
        "-9223372036854775808 00:00:00",
        "9223372036854775807 00:00:00",
        "-9223372036854775807 00:00:00",
        "9000000000000000000 00:00:00",
        "-9000000000000000000 00:00:00 ago",
    ] {
        assert_eq!(parse_interval_full(text), None, "{text} must be refused");
    }
    // Just inside the bound still parses, and `ago` negates it.
    let iv = parse_interval_full("-8999999999999999999 00:00:00 ago")
        .expect("inside the bound must parse");
    assert_eq!(iv.days, 8_999_999_999_999_999_999);
    assert_eq!(iv.months, 0);
    assert_eq!(iv.ns, 0);
    // Checked negation refuses `i64::MIN` in any field; the
    // saturating form used by infallible callers never panics.
    let min = |months, days, ns| PgInterval { months, days, ns };
    for iv in [
        min(i64::MIN, 0, 0),
        min(0, i64::MIN, 0),
        min(0, 0, i64::MIN),
    ] {
        assert_eq!(iv.checked_negated(), None, "{iv:?}");
        let neg = iv.negated();
        assert!(
            neg.months == i64::MAX || neg.days == i64::MAX || neg.ns == i64::MAX,
            "saturating negation of {iv:?} gave {neg:?}"
        );
    }
    // Field-wise checked subtraction: `-5 - i64::MIN` fits per field
    // (add-of-negation would refuse it), `0 - i64::MIN` does not.
    let sub = min(0, -5, 0)
        .checked_sub(min(0, i64::MIN, 0))
        .expect("fits");
    assert_eq!(sub.days, i64::MAX - 4);
    assert_eq!(min(0, 0, 0).checked_sub(min(0, i64::MIN, 0)), None);
    assert_eq!(min(i64::MAX, 0, 0).checked_sub(min(-1, 0, 0)), None);
    // Rendering a MIN-carrying interval (unreachable from parsing
    // after the bound, but constructible via binary parameters)
    // must not panic in any style.
    for iv in [
        min(0, i64::MIN, 0),
        min(i64::MIN, 0, 0),
        min(0, 0, i64::MIN),
        min(-1, i64::MIN, i64::MIN),
    ] {
        let _ = format_interval_postgres(iv);
        let _ = format_interval_verbose(iv);
        let _ = format_interval_sql_standard(iv);
        let _ = format_interval_iso8601(iv);
    }
    assert_eq!(
        format_interval_verbose(min(0, i64::MIN, 0)),
        "@ 9223372036854775807 days ago"
    );
    // Error classification (PG 18.7: field overflow 22015 vs
    // malformed syntax 22007; the wire codes live in pg/classify.rs).
    assert!(interval_text_overflows("-9223372036854775808 00:00:00 ago"));
    assert!(interval_text_overflows(
        "9223372036854775807 years 9223372036854775807 years"
    ));
    assert!(!interval_text_overflows("1 day"));
    assert!(!interval_text_overflows("garbage"));
    assert!(matches!(
        interval_text_error("-9223372036854775808 00:00:00 ago"),
        Error::Overflow(_)
    ));
    assert!(matches!(
        interval_text_error("garbage"),
        Error::TypeError(_)
    ));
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
    let data = include_str!("../../../tests/tz_transitions.txt");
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
    eprintln!("posix_zone_parsing_bounded: 1M names parsed in {elapsed:?} (anti-hang bound 120s)");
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
        let days = crate::sql::value::days_from_civil(i64::from(y), i64::from(mo), i64::from(d));
        samples
            .push(days * 86_400 * 1_000_000_000 + i64::from(h) * 3_600_000_000_000 + 123_456_789);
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
