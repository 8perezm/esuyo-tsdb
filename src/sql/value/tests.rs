use super::*;

#[test]
fn date_helpers_match_independent_calendar_arithmetic() {
    // Python reference: date(2024,1,1) + timedelta(days=5) == 2024-01-06;
    // (date(2024,3,1) - date(2024,2,28)).days == 2.
    let d = parse_date_ns("2024-01-01").expect("date");
    assert_eq!(format_date_ns(d), "2024-01-01");
    assert_eq!(
        format_date_ns(date_add_days(d, 5).expect("+5")),
        "2024-01-06"
    );
    assert_eq!(
        format_date_ns(date_add_days(d, -1).expect("-1")),
        "2023-12-31"
    );
    assert_eq!(
        date_diff_days(
            parse_date_ns("2024-03-01").expect("d1"),
            parse_date_ns("2024-02-28").expect("d2")
        )
        .expect("diff"),
        2
    );
    // A timestamp cast to date drops the time of day, keeping the day.
    assert_eq!(
        format_date_ns(start_of_day_ns(
            parse_timestamp_ns("2024-01-10 23:59:59").expect("ts")
        )),
        "2024-01-10"
    );
    // Binary date: 4-byte signed days since 2000-01-01 (day 0).
    assert_eq!(
        date_to_pg_days(parse_date_ns("2000-01-01").expect("epoch")),
        0
    );
    assert_eq!(date_to_pg_days(d), 8_766);
    assert_eq!(
        format_date_ns(pg_days_to_date_ns(8_766).expect("decode")),
        "2024-01-01"
    );
    assert!(pg_days_to_date_ns(i32::MAX).is_err());
    // Out-of-range day arithmetic is refused, never silently wrapped.
    assert!(date_add_days(i64::MAX - 1, 1).is_err());
}

#[test]
fn timestamp_parse_format_round_trip() {
    let ns = parse_timestamp_ns("2026-12-11").expect("date only");
    assert_eq!(format_timestamp_ns(ns), "2026-12-11 00:00:00");
    let ns2 = parse_timestamp_ns("2026-12-11T10:20:30.123456").expect("with T");
    assert_eq!(format_timestamp_ns(ns2), "2026-12-11 10:20:30.123456");
    assert_eq!(
        ns2 - ns,
        (10 * 3600 + 20 * 60 + 30) * NS_PER_SECOND + 123_456_000
    );
    let ns3 = parse_timestamp_ns("2026-12-11 10:20:30.5Z").expect("space + Z");
    assert_eq!(format_timestamp_ns(ns3), "2026-12-11 10:20:30.5");
    // #603: `timestamp without time zone` input ignores the zone
    // designator (PostgreSQL stores the wall clock as written);
    // only the timestamptz parser converts by the offset.
    let off = parse_timestamp_ns("2026-12-11T12:00:00+02:00").expect("offset");
    assert_eq!(format_timestamp_ns(off), "2026-12-11 12:00:00");
    assert_eq!(
        format_timestamp_ns(
            parse_timestamp_ns_applying_offset("2026-12-11T12:00:00+02:00")
                .expect("offset applied")
        ),
        "2026-12-11 10:00:00"
    );
    let off2 = parse_timestamp_ns("2026-12-11T05:00:00-0500").expect("offset2");
    assert_eq!(format_timestamp_ns(off2), "2026-12-11 05:00:00");
    assert!(parse_timestamp_ns("2026-12-11T10:00:00+25:00").is_err());
    assert!(parse_timestamp_ns("2026-13-01").is_err());
    assert!(parse_timestamp_ns("2026-02-30").is_err());
    assert!(parse_timestamp_ns("nonsense").is_err());
    assert!(parse_timestamp_ns("2026-12-11 25:00:00").is_err());
    // Pre-epoch timestamps round-trip through euclid division.
    let neg = parse_timestamp_ns("1969-12-31 23:59:59").expect("pre epoch");
    assert_eq!(neg, -NS_PER_SECOND);
    assert_eq!(format_timestamp_ns(neg), "1969-12-31 23:59:59");
    assert_eq!(
        date_of_timestamp_ns(ns2).expect("date"),
        Date::new(2026, 12, 11).expect("date")
    );
    assert_eq!(start_of_day_ns(ns2), ns);
}

/// #603 table (expected values per PostgreSQL's documented input
/// rules for `timestamp`/`timestamptz`/`date`, verified against
/// the PostgreSQL 18.7 oracle): a zone designator is IGNORED by
/// `timestamp without time zone` and by `date` (the date part as
/// written), and CONVERTED by `timestamptz`. The same text must
/// give the plain-timestamp stored value of its offset-less wall
/// clock on every path that funnels through `parse_timestamp_ns`.
#[test]
fn timestamp_without_tz_ignores_zone_designator_pg_table() {
    let utc = crate::sql::tz::Zone::utc();
    // (text, timestamp wall clock as written,
    //  timestamptz instant in UTC, date as written)
    let rows: &[(&str, &str, &str, &str)] = &[
        (
            "2024-01-15 12:00:00+05:30",
            "2024-01-15 12:00:00",
            "2024-01-15 06:30:00",
            "2024-01-15",
        ),
        (
            "2024-01-15 12:00:00-0500",
            "2024-01-15 12:00:00",
            "2024-01-15 17:00:00",
            "2024-01-15",
        ),
        (
            "2024-01-15T12:00:00Z",
            "2024-01-15 12:00:00",
            "2024-01-15 12:00:00",
            "2024-01-15",
        ),
        (
            "2024-01-15 12:00:00 +05:30",
            "2024-01-15 12:00:00",
            "2024-01-15 06:30:00",
            "2024-01-15",
        ),
        (
            "2024-01-15 12:00:00.5+05:30",
            "2024-01-15 12:00:00.5",
            "2024-01-15 06:30:00.5",
            "2024-01-15",
        ),
        (
            "2024-01-15 12:00:00 UTC",
            "2024-01-15 12:00:00",
            "2024-01-15 12:00:00",
            "2024-01-15",
        ),
        (
            "2024-01-15 12:00:00+00",
            "2024-01-15 12:00:00",
            "2024-01-15 12:00:00",
            "2024-01-15",
        ),
        (
            "2024-03-10+05:30",
            "2024-03-10 00:00:00",
            "2024-03-09 18:30:00",
            "2024-03-10",
        ),
        (
            "2024-03-10 +05:30",
            "2024-03-10 00:00:00",
            "2024-03-09 18:30:00",
            "2024-03-10",
        ),
        (
            // Near midnight: ignoring the offset keeps the written
            // day; applying it would move the date back a day.
            "2024-01-15 00:30:00+05:30",
            "2024-01-15 00:30:00",
            "2024-01-14 19:00:00",
            "2024-01-15",
        ),
    ];
    let mut checked = 0usize;
    for (text, wall, tstz_instant, date) in rows {
        let plain = parse_timestamp_ns(text).expect(text);
        assert_eq!(format_timestamp_ns(plain), *wall, "{text:?} timestamp");
        assert_eq!(
            plain,
            parse_timestamp_ns(wall).expect("wall text"),
            "{text:?} must store the same value as its offset-less text"
        );
        assert_eq!(
            format_timestamp_ns(parse_timestamptz_ns(text, utc.clone()).expect(text)),
            *tstz_instant,
            "{text:?} timestamptz"
        );
        assert_eq!(
            format_date_ns(parse_date_ns(text).expect(text)),
            *date,
            "{text:?} date"
        );
        checked += 1;
    }
    assert_eq!(checked, rows.len());
    // Malformed or out-of-range designators stay refused for the
    // plain timestamp too (validation is not the same as applying).
    for text in [
        "2024-01-15 12:00:00+25:00",
        "2024-01-15 12:00:00+05:30Z",
        "2024-03-10++05:30",
    ] {
        assert!(parse_timestamp_ns(text).is_err(), "{text:?} timestamp");
        assert!(
            parse_timestamptz_ns(text, utc.clone()).is_err(),
            "{text:?} timestamptz"
        );
    }
}

#[test]
fn timestamp_out_of_range_rejected_not_saturated() {
    // Years far outside the i64-ns range must error (the old
    // saturating arithmetic stored year 9999 as 2262 and year
    // 1677 as the NULL sentinel instead).
    assert!(parse_timestamp_ns("9999-01-01 00:00:00").is_err());
    assert!(parse_timestamp_ns("1677-01-01 00:00:00").is_err());
    assert!(parse_timestamp_ns("9999-01-01").is_err());
    // The exact representable bounds: i64::MAX and i64::MIN + 1.
    assert_eq!(
        parse_timestamp_ns("2262-04-11 23:47:16.854775807").expect("max ns"),
        i64::MAX
    );
    assert_eq!(
        parse_timestamp_ns("1677-09-21 00:12:43.145224193").expect("min ns + 1"),
        i64::MIN + 1
    );
    // One nanosecond past either end (the low end is the NULL
    // sentinel itself).
    assert!(parse_timestamp_ns("2262-04-11 23:47:16.854775808").is_err());
    assert!(parse_timestamp_ns("1677-09-21 00:12:43.145224192").is_err());
    // #603: for `timestamp` the offset is ignored, so the range
    // check applies to the wall clock as written (previously this
    // text was accepted because the offset pulled the instant
    // into range); the timestamptz reading still accepts it.
    assert!(parse_timestamp_ns("2262-04-12 01:47:16.854775807+02:00").is_err());
    assert!(parse_timestamptz_ns(
        "2262-04-12 01:47:16.854775807+02:00",
        crate::sql::tz::Zone::utc()
    )
    .is_ok());
    assert!(parse_timestamp_ns("1677-01-01 00:00:00+00:00").is_err());
}

#[test]
fn float_to_i64_round_pg_semantics() {
    // Round half to even (PG `rint`), not truncation.
    assert_eq!(float_to_i64_round(1.9).expect("1.9"), 2);
    assert_eq!(float_to_i64_round(-1.9).expect("-1.9"), -2);
    assert_eq!(float_to_i64_round(2.5).expect("2.5"), 2);
    assert_eq!(float_to_i64_round(3.5).expect("3.5"), 4);
    assert_eq!(float_to_i64_round(-2.5).expect("-2.5"), -2);
    assert_eq!(float_to_i64_round(0.5).expect("0.5"), 0);
    assert_eq!(float_to_i64_round(-0.5).expect("-0.5"), 0);
    assert_eq!(float_to_i64_round(1.4).expect("1.4"), 1);
    // Range edges: the largest f64 below 2^63 rounds to itself
    // and fits; 2^63 itself does not.
    assert_eq!(
        float_to_i64_round(9_223_372_036_854_775_000.0).expect("in range"),
        i64::MAX - 1023
    );
    assert_eq!(
        float_to_i64_round(-9_223_372_036_854_775_808.0).expect("min"),
        i64::MIN
    );
    assert!(float_to_i64_round(9_223_372_036_854_775_808.0).is_err());
    assert!(float_to_i64_round(1e30).is_err());
    assert!(float_to_i64_round(-1e30).is_err());
    // Non-finite values are errors (PG: integer out of range).
    assert!(float_to_i64_round(f64::NAN).is_err());
    assert!(float_to_i64_round(f64::INFINITY).is_err());
    assert!(float_to_i64_round(f64::NEG_INFINITY).is_err());
}

#[test]
fn date_trunc_and_extract_parts() {
    let ns = parse_timestamp_ns("2026-12-11 10:20:30.123456").expect("ts");
    assert_eq!(
        format_timestamp_ns(date_trunc_ns("day", ns).expect("day")),
        "2026-12-11 00:00:00"
    );
    assert_eq!(
        format_timestamp_ns(date_trunc_ns("hour", ns).expect("hour")),
        "2026-12-11 10:00:00"
    );
    assert_eq!(
        format_timestamp_ns(date_trunc_ns("minute", ns).expect("minute")),
        "2026-12-11 10:20:00"
    );
    assert_eq!(
        format_timestamp_ns(date_trunc_ns("second", ns).expect("second")),
        "2026-12-11 10:20:30"
    );
    // Calendar units (PostgreSQL semantics; 2026-12-11 is a
    // Friday, so its ISO week starts Monday 2026-12-07).
    assert_eq!(
        format_timestamp_ns(date_trunc_ns("week", ns).expect("week")),
        "2026-12-07 00:00:00"
    );
    assert_eq!(
        format_timestamp_ns(date_trunc_ns("month", ns).expect("month")),
        "2026-12-01 00:00:00"
    );
    assert_eq!(
        format_timestamp_ns(date_trunc_ns("quarter", ns).expect("quarter")),
        "2026-10-01 00:00:00"
    );
    assert_eq!(
        format_timestamp_ns(date_trunc_ns("year", ns).expect("year")),
        "2026-01-01 00:00:00"
    );
    // Leap day, month end, ISO-week Sunday, and pre-epoch cases
    // (hand-computed):
    // (input, unit, expected) — 2024-02-29 Thu (leap year),
    // 2026-01-04 Sun (week starts 2025-12-29), 1969-12-31 Wed
    // (pre-epoch), 1960-02-29 Mon (pre-epoch leap day),
    // 1970-01-01 Thu (epoch; week starts 1969-12-29).
    let cases: &[(&str, &str, &str)] = &[
        ("2024-02-29 15:04:05", "week", "2024-02-26 00:00:00"),
        ("2024-02-29 15:04:05", "month", "2024-02-01 00:00:00"),
        ("2024-02-29 15:04:05", "quarter", "2024-01-01 00:00:00"),
        ("2024-02-29 15:04:05", "year", "2024-01-01 00:00:00"),
        ("2026-01-04 23:59:59", "week", "2025-12-29 00:00:00"),
        ("2026-01-31 12:00:00", "week", "2026-01-26 00:00:00"),
        ("1969-12-31 23:59:59", "week", "1969-12-29 00:00:00"),
        ("1969-12-31 23:59:59", "month", "1969-12-01 00:00:00"),
        ("1969-12-31 23:59:59", "quarter", "1969-10-01 00:00:00"),
        ("1969-12-31 23:59:59", "year", "1969-01-01 00:00:00"),
        ("1960-02-29 00:00:00", "week", "1960-02-29 00:00:00"),
        ("1960-02-29 00:00:00", "month", "1960-02-01 00:00:00"),
        ("1970-01-01 00:00:00", "week", "1969-12-29 00:00:00"),
        ("1970-01-01 00:00:00", "month", "1970-01-01 00:00:00"),
        ("2026-12-11 10:20:30", "weeks", "2026-12-07 00:00:00"),
        ("2026-12-11 10:20:30", "quarters", "2026-10-01 00:00:00"),
    ];
    for (input, unit, expected) in cases {
        let v = parse_timestamp_ns(input).expect("ts");
        assert_eq!(
            format_timestamp_ns(date_trunc_ns(unit, v).expect("trunc")),
            *expected,
            "date_trunc({unit:?}, {input:?})"
        );
    }
    // decade/century/millennium and sub-second units (2026-12-11 in `ns`).
    assert_eq!(
        format_timestamp_ns(date_trunc_ns("decade", ns).expect("decade")),
        "2020-01-01 00:00:00"
    );
    assert_eq!(
        format_timestamp_ns(date_trunc_ns("century", ns).expect("century")),
        "2001-01-01 00:00:00"
    );
    assert_eq!(
        format_timestamp_ns(date_trunc_ns("millennium", ns).expect("millennium")),
        "2001-01-01 00:00:00"
    );
    assert!(date_trunc_ns("fortnight", ns).is_err());
    assert_eq!(extract_part_ns("year", ns).expect("year"), 2026);
    assert_eq!(extract_part_ns("month", ns).expect("month"), 12);
    assert_eq!(extract_part_ns("day", ns).expect("day"), 11);
    assert_eq!(extract_part_ns("hour", ns).expect("hour"), 10);
    assert_eq!(extract_part_ns("minute", ns).expect("minute"), 20);
    assert_eq!(extract_part_ns("second", ns).expect("second"), 30);
    // Quarter, ISO week/date fields and day-of-week were added by the
    // scalar-functions work; the old "unsupported" expectation is gone.
    assert_eq!(extract_part_ns("quarter", ns).expect("quarter"), 4);
    assert_eq!(extract_part_ns("dow", ns).expect("dow"), 5);
    assert_eq!(extract_part_ns("week", ns).expect("week"), 50);
}

#[test]
fn date_trunc_out_of_range_is_error_not_sentinel() {
    // Truncations whose result predates the representable range
    // (millennium of 1999 is 1001-01-01, century of 1678 is
    // 1601-01-01, decade of 1677 is 1670-01-01) must be a clear
    // out-of-range error, like make_timestamp and literal
    // parsing -- never i64::MIN (the NULL sentinel, which used
    // to render as SQL NULL) and never a wrapped value.
    let mut checked = 0u64;
    for (input, unit) in [
        ("1999-06-15 12:00:00", "millennium"),
        ("2000-06-15 12:00:00", "millennium"),
        ("1800-06-15 12:00:00", "millennium"),
        ("1678-06-15 12:00:00", "century"),
        ("1677-10-15 12:00:00", "decade"),
        ("1677-12-15 12:00:00", "year"),
        ("1677-09-21 00:12:43.145224193", "microsecond"),
        ("1677-09-21 00:12:43.145224193", "second"),
        ("1677-09-21 00:12:43.145224193", "day"),
        ("1677-09-21 00:12:43.145224193", "month"),
    ] {
        let ns = parse_timestamp_ns(input).expect("ts");
        let err = date_trunc_ns(unit, ns).expect_err("out of range");
        let msg = format!("{err:?}");
        assert!(
            msg.contains("timestamp out of range"),
            "{unit} of {input}: {msg}"
        );
        checked += 1;
    }
    // Representable truncations near the edges stay exact.
    for (input, unit, expected) in [
        ("1999-06-15 12:00:00", "century", "1901-01-01 00:00:00"),
        ("1999-06-15 12:00:00", "decade", "1990-01-01 00:00:00"),
        ("2001-06-15 12:00:00", "millennium", "2001-01-01 00:00:00"),
        ("1678-01-01 00:00:00", "year", "1678-01-01 00:00:00"),
        (
            "2262-04-11 23:47:16.854775807",
            "year",
            "2262-01-01 00:00:00",
        ),
        (
            "2262-04-11 23:47:16.854775807",
            "second",
            "2262-04-11 23:47:16",
        ),
        ("1677-10-01 12:34:56.123456", "month", "1677-10-01 00:00:00"),
    ] {
        let ns = parse_timestamp_ns(input).expect("ts");
        assert_eq!(
            format_timestamp_ns(date_trunc_ns(unit, ns).expect("trunc")),
            expected,
            "date_trunc({unit:?}, {input:?})"
        );
        checked += 1;
    }
    assert!(checked >= 16, "checked={checked}");
}

#[test]
fn parse_lowercase_t_and_z_separators() {
    let utc = crate::sql::tz::Zone::utc();
    let plain = parse_timestamp_ns("2024-03-10 12:00:00").expect("plain");
    // Every lowercase combination reads exactly like its
    // uppercase counterpart, in the plain parser, both fast
    // paths, the timestamptz classifier and the attached-offset
    // classifier.
    for text in [
        "2024-03-10t12:00:00",
        "2024-03-10t12:00:00z",
        "2024-03-10t12:00:00Z",
        "2024-03-10T12:00:00z",
        "2024-03-10 12:00:00z",
        "2024-03-10t12:00:00.123456z",
    ] {
        let want = if text.contains(".123456") {
            plain + 123_456_000
        } else {
            plain
        };
        assert_eq!(parse_timestamp_ns(text).expect(text), want, "{text:?}");
        assert_eq!(
            parse_timestamptz_ns(text, utc.clone()).expect(text),
            want,
            "{text:?} timestamptz"
        );
        assert!(
            text_has_zone_offset(text) || !text.ends_with(['z', 'Z']),
            "{text:?}"
        );
    }
    // Lowercase separator with a numeric offset (attached and
    // spaced) and with a named zone token.
    let off = parse_timestamp_ns_applying_offset("2024-03-10 12:00:00+05:30").expect("off");
    assert_eq!(
        parse_timestamptz_ns("2024-03-10t12:00:00+05:30", utc.clone()).expect("t+off"),
        off
    );
    assert_eq!(
        parse_timestamptz_ns("2024-03-10t12:00:00 +05:30", utc.clone()).expect("t spaced off"),
        off
    );
    assert!(parse_timestamptz_fast("2024-03-10t12:00:00+05:30", &utc).is_some());
    assert!(parse_timestamptz_fast("2024-03-10t12:00:00z", &utc).is_some());
    assert_eq!(parse_timestamp_fast("2024-03-10t12:00:00"), Some(plain));
    // `++` offset forms stay refused in every separator case.
    for text in [
        "2024-03-10t12:00:00++05:30",
        "2024-03-10T12:00:00++05:30",
        "2024-03-10t12:00:00+05:30Z",
        "2024-03-10++05:30",
    ] {
        assert!(
            parse_timestamptz_ns(text, utc.clone()).is_err(),
            "{text:?} must be refused"
        );
    }
    // A spaced `Z`/`z` after a numeric offset is malformed in
    // every separator and offset spelling (PostgreSQL 22007):
    // the spaced-token route must refuse it exactly like the
    // attached `+05:30Z` form above, in the timestamptz parser
    // and the plain parser alike. A spaced `Z` after a
    // sign-less time stays accepted with the plain reading.
    for text in [
        "2024-03-10t12:00:00+05:30 Z",
        "2024-03-10t12:00:00+05:30 z",
        "2024-03-10T12:00:00+05:30 Z",
        "2024-03-10 12:00:00+05:30 Z",
        "2024-03-10t12:00:00+0530 Z",
        "2024-03-10t12:00:00-08 z",
        "2024-03-10t12:00:00+05 Z",
        "2024-03-10t12:00:00+05:30  Z",
        "2024-03-10t12:00:00+05:30\tZ",
        "2024-03-10t12:00:00.123456+05:30 Z",
    ] {
        assert!(
            parse_timestamptz_ns(text, utc.clone()).is_err(),
            "{text:?} must be refused (timestamptz)"
        );
        assert!(
            parse_timestamp_ns(text).is_err(),
            "{text:?} must be refused (timestamp)"
        );
    }
    for text in [
        "2024-03-10t12:00:00 Z",
        "2024-03-10T12:00:00 z",
        "2024-03-10 12:00:00 Z",
    ] {
        assert_eq!(
            parse_timestamptz_ns(text, utc.clone()).expect(text),
            plain,
            "{text:?} spaced Z keeps the plain reading"
        );
    }
    // A date-only string glued to an offset still goes through
    // the date-attached route, and a lowercase `t` never makes
    // that route swallow a datetime.
    assert!(parse_date_attached_offset_ns("2024-03-10t12:00:00+05:30").is_none());
    assert!(parse_date_attached_offset_ns("2024-03-10+05:30").is_some());
    // TIME input rejects a `t` separator in PostgreSQL; the
    // lowercase extension above is for timestamps only, and
    // this parser keeps its pre-existing uppercase-`T` reading.
    assert!(parse_time_ns("2024-03-10t12:00:00").is_err());
    // Hour 24 and second 60 carry, in every separator case.
    let next = parse_timestamp_ns("2024-03-11 00:00:00").expect("next");
    for text in [
        "2024-03-10t24:00:00z",
        "2024-03-10 23:59:60",
        "2024-03-10T23:59:60Z",
    ] {
        assert_eq!(parse_timestamp_ns(text).expect(text), next, "{text:?}");
    }
    // A sub-microsecond tail on 24:00:00 rounds to zero at
    // PostgreSQL's microsecond precision (the stored ns value
    // keeps the digits, as everywhere in this engine).
    assert_eq!(
        format_timestamp_ns(
            parse_timestamp_ns("2024-03-10 24:00:00.0000001").expect("24:00:00.1us")
        ),
        "2024-03-11 00:00:00"
    );
    assert_eq!(
        parse_timestamptz_ns("2024-03-10t24:00:00+05:30", utc.clone()).expect("24 off"),
        next - 5 * 3600 * NS_PER_SECOND - 1800 * NS_PER_SECOND
    );
    for text in [
        "2024-03-10 24:00:01",
        "2024-03-10 24:01:00",
        "2024-03-10 24:00:00.000001",
    ] {
        assert!(
            parse_timestamp_ns(text).is_err(),
            "{text:?} must be refused"
        );
    }
}

#[test]
fn symbol_column_watermark_and_equality() {
    let snap = SymSnapshot::from_list(vec!["AAA".to_string(), "BBB".to_string()]);
    // id 2 is at/beyond the watermark (interned after the
    // snapshot): it must resolve as NULL, exactly as the old
    // owned-text materialisation produced NULL for it.
    let col =
        ResultColumn::from_symbol_ids(vec![Some(0), Some(1), None, Some(2), Some(u32::MAX)], &snap);
    assert_eq!(col.len(), 5);
    assert_eq!(col.text_at(0), Some("AAA"));
    assert_eq!(col.text_at(1), Some("BBB"));
    assert_eq!(col.text_at(2), None);
    assert_eq!(col.text_at(3), None, "out-of-snapshot id resolves NULL");
    assert_eq!(col.text_at(4), None);
    assert_eq!(column_value(&col, 0), Value::Text("AAA".to_string()));
    assert_eq!(column_value(&col, 3), Value::Null);

    // Cross-representation equality: Symbol == Text with the same
    // resolved texts (out-of-snapshot id == NULL text cell).
    let text_col = ResultColumn::Text(vec![
        Some("AAA".to_string()),
        Some("BBB".to_string()),
        None,
        None,
        None,
    ]);
    assert_eq!(col, text_col);
    assert_eq!(text_col, col);
    //...and a differing text breaks equality.
    let other_text = ResultColumn::Text(vec![
        Some("AAA".to_string()),
        Some("CCC".to_string()),
        None,
        None,
        None,
    ]);
    assert_ne!(col, other_text);

    // Symbol == Symbol over a different arena with same texts.
    let snap2 = SymSnapshot::from_list(vec!["AAA".to_string(), "BBB".to_string()]);
    let col2 = ResultColumn::from_symbol_ids(
        vec![Some(0), Some(1), None, Some(2), Some(u32::MAX)],
        &snap2,
    );
    assert_eq!(col, col2);
    let col3 = ResultColumn::from_symbol_ids(vec![Some(1)], &snap2);
    let col4 = ResultColumn::from_symbol_ids(vec![Some(0)], &snap2);
    assert_ne!(col3, col4);
}

#[test]
fn from_symbol_ids_materialises_overlay_snapshot_to_text() {
    // Overlay snapshots (virtual-catalog queries) must never
    // produce Symbol columns: overlay ids do not exist in the
    // database arena a Symbol column carries.
    let base = SymSnapshot::from_list(vec!["AAA".to_string()]);
    let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(&[
        "pg_catalog".to_string()
    ]));
    let merged = SymSnapshot::merged(base.shared_arena(), base.len(), overlay);
    assert!(merged.has_overlay());
    assert_eq!(merged.resolve("AAA"), Some(0), "database id wins");
    assert_eq!(
        merged.resolve("pg_catalog"),
        Some(1),
        "overlay above watermark"
    );
    let col = ResultColumn::from_symbol_ids(vec![Some(0), Some(1), None, Some(2)], &merged);
    assert!(
        matches!(col, ResultColumn::Text(_)),
        "overlay column materialises"
    );
    assert_eq!(col.text_at(0), Some("AAA"));
    assert_eq!(col.text_at(1), Some("pg_catalog"));
    assert_eq!(col.text_at(2), None);
    assert_eq!(col.text_at(3), None, "out-of-snapshot id resolves NULL");
    assert_eq!(
        col,
        ResultColumn::Text(vec![
            Some("AAA".to_string()),
            Some("pg_catalog".to_string()),
            None,
            None,
        ])
    );
    // The plain (non-overlay) path still carries dictionary ids.
    let plain = ResultColumn::from_symbol_ids(vec![Some(0)], &base);
    assert!(matches!(plain, ResultColumn::Symbol { .. }));
}

/// On a tagged dual snapshot a result with NO tagged
/// cells stays dictionary-encoded over the live arena (base
/// watermark), while any tagged cell materialises the whole
/// column to text with dual-correct rendering.
#[test]
fn from_symbol_ids_dual_encoded_until_tagged() {
    let base = SymSnapshot::from_list(vec!["AAA".to_string(), "BBB".to_string()]);
    let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(&[
        "STAGED".to_string()
    ]));
    let dual = SymSnapshot::dual_merged(base.shared_arena(), base.len(), overlay);
    assert!(dual.is_dual());
    let tagged = dual
        .resolve("STAGED")
        .expect("overlay-only resolves tagged");
    assert_ne!(tagged, 0);
    // Untagged-only (incl. NULL sentinel passed as Some(MAX) and
    // an out-of-watermark untagged id): stays encoded, renders
    // live texts / NULL exactly like the dual snapshot.
    let col =
        ResultColumn::from_symbol_ids(vec![Some(0), Some(1), None, Some(2), Some(u32::MAX)], &dual);
    assert!(
        matches!(col, ResultColumn::Symbol { .. }),
        "untagged-only dual result stays encoded: {col:?}"
    );
    assert_eq!(col.text_at(0), Some("AAA"));
    assert_eq!(col.text_at(1), Some("BBB"));
    assert_eq!(col.text_at(2), None);
    assert_eq!(col.text_at(3), None, "at/above live watermark");
    assert_eq!(col.text_at(4), None, "NULL sentinel");
    // One tagged cell forces the text path, still dual-correct.
    let col = ResultColumn::from_symbol_ids(vec![Some(0), Some(tagged), None], &dual);
    assert!(
        matches!(col, ResultColumn::Text(_)),
        "tagged cell materialises: {col:?}"
    );
    assert_eq!(col.text_at(0), Some("AAA"));
    assert_eq!(col.text_at(1), Some("STAGED"));
    assert_eq!(col.text_at(2), None);
}

#[test]
fn symbol_column_append_value_resolution() {
    let snap = SymSnapshot::from_list(vec!["AAA".to_string(), "BBB".to_string()]);
    let mut col = ResultColumn::from_symbol_ids(Vec::new(), &snap);
    col.append_value(Value::Text("BBB".to_string()))
        .expect("in-snapshot text resolves");
    col.append_value(Value::Null).expect("null appends");
    assert_eq!(col.text_at(0), Some("BBB"));
    assert_eq!(col.text_at(1), None);
    // Failure case: text outside the snapshot cannot be stored.
    assert!(col.append_value(Value::Text("ZZZ".to_string())).is_err());
    assert!(col.append_value(Value::Long(1)).is_err());
    // Failed appends must not have pushed a cell.
    assert_eq!(col.len(), 2);
}

#[test]
fn value_text_rendering() {
    assert_eq!(Value::Bool(true).to_text(), Some("t".to_string()));
    assert_eq!(Value::Bool(false).to_text(), Some("f".to_string()));
    assert_eq!(Value::Null.to_text(), None);
    // Computed NaN is a genuine float value (PG), not NULL.
    assert_eq!(Value::Float(f64::NAN).to_text(), Some("NaN".to_string()));
    assert_eq!(
        Value::Float(f64::INFINITY).to_text(),
        Some("Infinity".to_string())
    );
    assert_eq!(Value::Float(10.0).to_text(), Some("10".to_string()));
    assert_eq!(Value::Float(1.5).to_text(), Some("1.5".to_string()));
    assert_eq!(Value::Long(-3).to_text(), Some("-3".to_string()));
}

/// Independent copy of the old per-row implementation (full
/// `split_ns` + lowercased string match). The hoisted/arithmetic
/// path must agree with it bit-for-bit for every part and timestamp.
fn reference_extract(part: &str, ns: i64) -> Option<i64> {
    let part = part.trim().to_ascii_lowercase();
    let (year, month, day, hour, minute, second, _) = split_ns(ns);
    match part.as_str() {
        "year" | "years" => Some(year),
        "month" | "months" => Some(i64::from(month)),
        "day" | "days" => Some(i64::from(day)),
        "hour" | "hours" => Some(hour),
        "minute" | "minutes" => Some(minute),
        "second" | "seconds" => Some(second),
        _ => None,
    }
}

#[test]
fn extract_part_fast_path_matches_reference_across_parts_and_timestamps() {
    let fields = [
        "year", "years", " YEAR ", "month", "months", " MoNtH\t", "day", "days", " Day ", "hour",
        "hours", " HOUR ", "minute", "minutes", "\tMiNuTe", "second", "seconds", " Second ",
    ];
    let times: [i64; 14] = [
        0,
        1,
        NS_PER_SECOND - 1,
        NS_PER_SECOND,
        59 * NS_PER_SECOND,
        60 * NS_PER_SECOND,
        3599 * NS_PER_SECOND,
        3600 * NS_PER_SECOND,
        86399 * NS_PER_SECOND,
        NS_PER_DAY - 1,
        NS_PER_DAY,
        -1,
        -NS_PER_DAY - 1,
        4_102_444_800_000_000_000, // 2100-03-01
    ];
    for field in fields {
        let parsed = ExtractPart::parse(field).expect("valid field");
        for &ns in &times {
            let want = reference_extract(field, ns).expect("reference value");
            assert_eq!(
                parsed.apply(ns),
                want,
                "field={field:?} ns={ns}: hoisted apply vs reference"
            );
            assert_eq!(
                extract_part_ns(field, ns).expect("wrapper value"),
                want,
                "field={field:?} ns={ns}: wrapper vs reference"
            );
        }
    }
}

#[test]
fn extract_part_invalid_field_keeps_legacy_error_message() {
    for field in ["fortnight", "  weeky ", "HOURS2", "\tfoo"] {
        let want_other = field.trim().to_ascii_lowercase();
        let want = format!(
            "extract part {want_other:?} (supported: year, month, day, hour, minute, second, \
                 dow, isodow, doy, week, isoyear, quarter, decade, century, millennium, julian, \
                 epoch, milliseconds, microseconds)"
        );
        match extract_part_ns(field, 0) {
            Err(Error::Unsupported(msg)) => assert_eq!(msg, want),
            other => panic!("expected Unsupported, got {other:?}"),
        }
        assert_eq!(ExtractPart::parse(field).unwrap_err(), want);
    }
}

/// the attached-offset fast path must agree with the
/// spaced-token path and with pristine main's offset-first check
/// for every explicit-offset shape; offset-less text still reads
/// in the supplied zone; BC still refuses. A drive-by failure of
/// any arm here was the shape of the COPY/INSERT
/// regressions.
#[test]
fn parse_timestamptz_attached_offset_paths() {
    let zone = crate::sql::tz::Zone::utc();
    let wall = parse_timestamp_ns("2024-06-15 12:00:00").expect("parse");
    for text in [
        "2024-06-15 12:00:00+00",
        "2024-06-15 12:00:00Z",
        "2024-06-15 12:00:00 +00",
        "2024-06-15 12:00:00 +0000",
        "2024-06-15 12:00:00 +00:00",
    ] {
        assert_eq!(
            parse_timestamptz_ns(text, zone.clone()).expect(text),
            wall,
            "{text}"
        );
    }
    let expect = wall - (5 * 3600 + 1800) * NS_PER_SECOND;
    assert_eq!(
        parse_timestamptz_ns("2024-06-15 12:00:00+05:30", zone.clone()).expect("attached"),
        expect
    );
    assert_eq!(
        parse_timestamptz_ns("2024-06-15 12:00:00 +05:30", zone.clone()).expect("spaced"),
        expect
    );
    let ny = crate::sql::tz::parse_zone("America/New_York").expect("zone");
    assert_eq!(
        parse_timestamptz_ns("2024-06-15 12:00:00", ny).expect("offset-less"),
        wall + 4 * 3600 * NS_PER_SECOND,
        "offset-less June wall reads in EDT"
    );
    assert!(parse_timestamptz_ns("2024-01-01 12:00:00+00 BC", zone.clone()).is_err());
    assert!(parse_timestamptz_ns("2024-01-01 12:00:00 BC", zone).is_err());
}

/// A date-only timestamptz text carries no offset designator:
/// PostgreSQL reads it as midnight in the session zone (oracle
/// PG 18.7, `SET TIME ZONE x; SELECT 'D'::timestamptz` gives the
/// midnight wall time with x's offset at that instant). The
/// offsets below were read off that oracle. Trailing/leading
/// spaces and single-digit month/day forms read the same way.
#[test]
fn parse_timestamptz_date_only_reads_in_session_zone() {
    // (session zone, date, offset seconds east at local midnight)
    let cases: [(&str, &str, i64); 14] = [
        ("America/New_York", "2024-03-10", -5 * 3600),
        ("America/New_York", "2024-11-03", -4 * 3600),
        ("America/New_York", "2024-06-15", -4 * 3600),
        ("Asia/Kolkata", "2024-03-10", 5 * 3600 + 1800),
        ("Asia/Kathmandu", "2024-03-10", 5 * 3600 + 2700),
        ("Europe/London", "2024-03-31", 0),
        ("Europe/London", "2024-04-15", 3600),
        ("Australia/Lord_Howe", "2024-04-07", 11 * 3600),
        ("Australia/Lord_Howe", "2024-10-06", 10 * 3600 + 1800),
        ("Pacific/Chatham", "2024-04-07", 13 * 3600 + 2700),
        ("Pacific/Chatham", "2024-09-29", 12 * 3600 + 2700),
        ("Etc/GMT+5", "2024-03-10", -5 * 3600),
        ("Etc/GMT-8", "2024-03-10", 8 * 3600),
        ("UTC", "2024-03-10", 0),
    ];
    let mut checked = 0u64;
    for &(zname, date, offset_s) in &cases {
        let zone = crate::sql::tz::parse_zone(zname).expect("zone");
        let wall = parse_timestamp_ns(date).expect("date wall");
        let want = wall - offset_s * NS_PER_SECOND;
        assert_eq!(
            i64::from(zone.offset_at(want)),
            offset_s,
            "oracle offset table stale for {zname} {date}"
        );
        let (y, m, d) = (&date[0..4], &date[5..7], &date[8..10]);
        let md = m.trim_start_matches('0');
        let dd = d.trim_start_matches('0');
        for text in [
            date.to_string(),
            format!("{date} "),
            format!("  {date}  "),
            format!("{y}-{md}-{dd}"),
        ] {
            assert_eq!(
                parse_timestamptz_ns(&text, zone.clone()).expect(&text),
                want,
                "{zname} {text:?} must be session-zone midnight"
            );
            checked += 1;
        }
    }
    // Genuine designators on a date-only text still win over the
    // session zone: attached `+` offsets, spaced offsets, `Z`,
    // UTC/GMT names, and spaced named zones (fixed, IANA and
    // POSIX-signed), all as PostgreSQL 18.7 reads them.
    let ny = crate::sql::tz::parse_zone("America/New_York").expect("ny");
    let midnight = parse_timestamp_ns("2024-03-10").expect("wall");
    let h = NS_PER_SECOND;
    for (text, want) in [
        ("2024-03-10+05:30", midnight - (5 * 3600 + 1800) * h),
        ("2024-03-10+05", midnight - 5 * 3600 * h),
        ("2024-03-10+0530", midnight - (5 * 3600 + 1800) * h),
        ("2024-3-1+05:30", {
            let w = parse_timestamp_ns("2024-03-01").expect("wall");
            w - (5 * 3600 + 1800) * h
        }),
        ("2024-03-10 +05:30", midnight - (5 * 3600 + 1800) * h),
        ("2024-03-10Z", midnight),
        ("2024-03-10 UTC", midnight),
        ("2024-03-10 GMT", midnight),
        ("2024-03-10 PST", midnight + 8 * 3600 * h),
        ("2024-03-10 America/New_York", midnight + 5 * 3600 * h),
        // POSIX sign: UTC+3 is UTC-03, Etc/GMT+5 is UTC-05.
        ("2024-03-10 UTC+3", midnight + 3 * 3600 * h),
        ("2024-03-10 Etc/GMT+5", midnight + 5 * 3600 * h),
        ("2024-03-10 12:00:00 UTC+3", {
            let w = parse_timestamp_ns("2024-03-10 12:00:00").expect("wall");
            w + 3 * 3600 * h
        }),
    ] {
        assert_eq!(
            parse_timestamptz_ns(text, ny.clone()).expect(text),
            want,
            "{text:?}"
        );
        checked += 1;
    }
    // A `-` glued to the date is not an offset designator in
    // PostgreSQL (invalid input syntax); keep refusing it, and
    // keep refusing impossible dates and BC.
    for text in [
        "2024-03-10-05:30",
        "2024-02-30",
        "2024-03-10 BC",
        "2024-03-10 12:00:00 <-03>3",
    ] {
        assert!(parse_timestamptz_ns(text, ny.clone()).is_err(), "{text}");
        checked += 1;
    }
    assert!(checked >= 70, "checked={checked}");
}

/// Malformed offsets glued onto a date-only text are refused,
/// as PostgreSQL 18.7 refuses them (22007; `+05+30` is 22009
/// there — asserted error-only here): a doubled or mixed sign
/// (`++05:30`, `+-05:30`, `+ +05:30`), a sign or `Z` after the
/// offset, and trailing junk. Expected results are the
/// oracle's (`probe_pg_forms.py` on PG 18.7), not this
/// parser's reference. Genuine attached offsets still read
/// midnight at the stated offset in every session zone.
#[test]
fn parse_timestamptz_malformed_date_attached_offset_rejected() {
    let zones = ["UTC", "America/New_York", "Asia/Kolkata"]
        .map(|z| crate::sql::tz::parse_zone(z).expect("zone"));
    let midnight = parse_timestamp_ns("2024-03-10").expect("wall");
    let h = NS_PER_SECOND;
    let mut checked = 0u64;
    // (malformed text, PG verdict: all refuse)
    for text in [
        "2024-03-10++05:30",
        "2024-03-10++05",
        "2024-03-10++0530",
        "2024-03-10++5:30",
        "2024-03-10+-05:30",
        "2024-03-10+ +05:30",
        "2024-03-10+05:30+",
        "2024-03-10+0530+",
        "2024-03-10+05:30Z",
        "2024-03-10+05:30z",
        "2024-03-10+05:30x",
        "2024-03-10+05:30:00Z",
        "2024-03-10+05:30:00+00",
        "2024-03-10+05+30",
        "2024-03-10-05:30",
    ] {
        assert_eq!(
            parse_date_attached_offset_ns(text),
            None,
            "{text:?} must not qualify as date-attached offset"
        );
        for zone in &zones {
            assert!(
                parse_timestamptz_ns(text, zone.clone()).is_err(),
                "{text:?} must be refused"
            );
            checked += 1;
        }
    }
    // Genuine designators: PG accepts these, midnight at the
    // stated offset regardless of session zone.
    for (text, off_s) in [
        ("2024-03-10+05:30", 5 * 3600 + 1800),
        ("2024-03-10+05", 5 * 3600),
        ("2024-03-10+0530", 5 * 3600 + 1800),
        ("2024-03-10+5:30", 5 * 3600 + 1800),
        ("2024-03-10+05:30:00", 5 * 3600 + 1800),
        ("2024-03-10+05:30:30", 5 * 3600 + 1830),
    ] {
        let want = midnight - off_s * h;
        assert_eq!(
            parse_date_attached_offset_ns(text),
            Some(want),
            "{text:?} helper"
        );
        for zone in &zones {
            assert_eq!(
                parse_timestamptz_ns(text, zone.clone()).expect(text),
                want,
                "{text:?}"
            );
            checked += 1;
        }
    }
    // Fast path (datetime shapes): genuine offsets parse;
    // malformed fast shapes are refused by the fast parser
    // itself. (The general wall parser's handling of a
    // doubled sign after a time field is pre-existing main
    // behaviour, out of scope here.)
    let utc = crate::sql::tz::Zone::utc();
    for text in ["2024-03-10 12:00:00+05:30", "2024-03-10T12:00:00+05:30"] {
        assert!(
            parse_timestamptz_fast(text, &utc).is_some(),
            "fast path must take {text:?}"
        );
        checked += 1;
    }
    for text in [
        "2024-03-10 12:00:00++05:30",
        "2024-03-10 12:00:00+05:30+",
        "2024-03-10 12:00:00+05:30Z",
        "2024-03-10T12:00:00++05:30",
    ] {
        assert!(
            parse_timestamptz_fast(text, &utc).is_none(),
            "fast path must refuse {text:?}"
        );
        checked += 1;
    }
    assert!(checked >= 60, "checked={checked}");
}

/// the single-pass classifier must be decision-identical
/// to the two-scan fast path + slow scan on 200k generated
/// timestamp strings (all shapes) across four zones: same ns
/// or same error. The reference below is the body verbatim.
#[test]
fn parse_timestamptz_fuzz_vs_old() {
    use crate::sql::tz::Zone;
    fn old_parse(text: &str, zone: Zone) -> Result<i64> {
        // Reference semantics are PostgreSQL's, verified against
        // the 18.7 oracle (not the pre-fix branch behaviour):
        // date-attached `+` offsets and alphabetic named-zone
        // tokens go through their dedicated arms below.
        if let Some(ns) = parse_date_attached_offset_ns(text) {
            return Ok(ns);
        }
        let trimmed = text.trim();
        if text_has_zone_offset(trimmed) {
            match trimmed.rfind(|c: char| c.is_whitespace()) {
                Some(sp) => {
                    let tok = trimmed[sp..].trim_start();
                    if !(tok.starts_with(['+', '-'])
                        || tok.eq_ignore_ascii_case("z")
                        || tok.chars().next().is_some_and(|c| c.is_alphabetic()))
                    {
                        return parse_timestamp_ns_applying_offset(text);
                    }
                }
                None => return parse_timestamp_ns_applying_offset(text),
            }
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
                    if let Ok(wall) = parse_timestamp_ns(head) {
                        return Ok(wall);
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
    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
            &xs[(self.next() % xs.len() as u64) as usize]
        }
    }
    let zones = [
        Zone::utc(),
        crate::sql::tz::parse_zone("America/New_York").expect("ny"),
        crate::sql::tz::parse_zone("Asia/Kathmandu").expect("ktm"),
        crate::sql::tz::parse_zone("+05:30").expect("pos"),
    ];
    let years = [
        0i64, 1, 999, 1677, 1678, 1900, 1969, 1999, 2023, 2024, 2025, 2262, 2263, 9999,
    ];
    let offs = [
        "+00",
        "-05:30",
        "+05:30",
        "Z",
        "z",
        "+0000",
        "-0500",
        "+14:00",
        "-12",
        "+5",
        "",
        "+25:00",
        "+24:00",
        "+23:60",
        "+00:00:60",
        "+00:00:00",
        "+23:59:59",
        "-00:30",
        "+000",
        "+00:",
        "+:00",
    ];
    let toks = [
        "UTC",
        "PST",
        "EST",
        "GMT",
        "America/New_York",
        "Asia/Tokyo",
        "UTC+3",
        "<-03>3",
        "XYZ",
        "BC",
        "AD",
        "UTC-3",
    ];
    let garbage = "0123456789-:TZz+/. abcXYZ<>PSTBC\t";
    let gchars: Vec<char> = garbage.chars().collect();
    let mut lcg = Lcg(0x9E37_79B9_7F4A_7C15);
    let mut cases = 0u64;
    for i in 0..200_000u64 {
        let y = *lcg.pick(&years);
        let mo = lcg.next() % 15;
        let d = lcg.next() % 33;
        let h = lcg.next() % 26;
        let mi = lcg.next() % 61;
        let s = lcg.next() % 62;
        let sep = if lcg.next().is_multiple_of(4) {
            'T'
        } else {
            ' '
        };
        let frac = if lcg.next().is_multiple_of(3) {
            format!(".{:09}", lcg.next() % 1_000_000_000)
        } else {
            String::new()
        };
        let core = format!("{y:04}-{mo:02}-{d:02}{sep}{h:02}:{mi:02}:{s:02}{frac}");
        let text = match lcg.next() % 15 {
            0 => format!("{core}{}", lcg.pick(&offs)),
            1 => format!("{core} {}", lcg.pick(&offs)),
            2 => format!("{core} {}", lcg.pick(&toks)),
            3 => {
                if lcg.next().is_multiple_of(2) {
                    format!("  {core}  ")
                } else {
                    core
                }
            }
            4 => format!("{y:04}-{mo:02}-{d:02}"),
            5 => format!("{core} {}", lcg.pick(&["X", "+", "-", ".", "UTC+3x", "Zz"])),
            6 => {
                let len = 1 + (lcg.next() % 28) as usize;
                (0..len)
                    .map(|_| gchars[(lcg.next() % gchars.len() as u64) as usize])
                    .collect()
            }
            7 => format!("{core}{}", lcg.pick(&offs)),
            8 => format!("{core} {} {}", lcg.pick(&offs), lcg.pick(&toks)),
            9 => format!("{core}{} {}", lcg.pick(&offs), lcg.pick(&toks)),
            // Date-only shapes the identity reference used to
            // share with the fast path only by construction:
            // trailing-space dates, signed/2-digit years,
            // offsets glued onto the date, and named zones
            // (with signs inside the name) after the date.
            10 => {
                let date = format!("{y:04}-{mo:02}-{d:02}");
                match lcg.next() % 3 {
                    0 => format!("{date} "),
                    1 => format!("  {date}"),
                    _ => format!("{date}  "),
                }
            }
            11 => match lcg.next() % 3 {
                0 => format!("+{y:04}-{mo:02}-{d:02}"),
                1 => format!("-{y:04}-{mo:02}-{d:02}"),
                _ => format!("{:02}-{mo:02}-{d:02}", y.rem_euclid(100)),
            },
            12 => format!("{y:04}-{mo:02}-{d:02}{}", lcg.pick(&offs)),
            13 => format!("{y:04}-{mo:02}-{d:02} {}", lcg.pick(&toks)),
            // Malformed offsets glued onto the date: doubled
            // or mixed signs, sign/Z after the offset,
            // trailing junk. PostgreSQL refuses every one
            // (oracle-verified; the directed test above pins
            // the verdict, this arm pins fast/general agree).
            _ => format!(
                "{y:04}-{mo:02}-{d:02}{}",
                lcg.pick(&[
                    "++05:30",
                    "+-05:30",
                    "+ +05:30",
                    "+05:30+",
                    "+0530+",
                    "+05:30Z",
                    "+05:30x",
                    "+05:30:00Z",
                ])
            ),
        };
        let zone = &zones[(i % 4) as usize];
        cases += 1;
        let a = parse_timestamptz_ns(&text, zone.clone());
        let b = old_parse(&text, zone.clone());
        match (a, b) {
            (Ok(x), Ok(y)) => assert_eq!(x, y, "ns mismatch for {text:?}"),
            (Err(e1), Err(e2)) => {
                assert_eq!(
                    format!("{e1:?}"),
                    format!("{e2:?}"),
                    "error mismatch for {text:?}"
                )
            }
            (a, b) => panic!("result kind mismatch for {text:?}: new={a:?} old={b:?}"),
        }
    }
    assert_eq!(cases, 200_000);
    // directed near-misses for the fast-path shape: leap
    // validity, field ranges, offset forms/ranges, fraction
    // truncation (>9 digits falls back), boundary years.
    for text in [
        "2024-02-29 12:00:00+00",
        "2023-02-29 12:00:00+00",
        "2024-02-30 12:00:00+00",
        "2024-04-31 12:00:00Z",
        "2024-01-01 24:00:00+00",
        "2024-01-01 23:60:00+00",
        "2024-01-01 23:59:60+00",
        "2024-01-01 23:59:59+24:00",
        "2024-01-01 23:59:59+23:59:59",
        "2024-01-01 23:59:59+23:59:60",
        "2024-01-01 23:59:59.1234567895+00",
        "2024-01-01 23:59:59.123456789+05:30",
        "2024-01-01T23:59:59-0000",
        "2024-01-01 23:59:59+00:00:00",
        "2024-01-01 23:59:59+0",
        "2024-01-01 23:59:59+000",
        "2024-01-01 23:59:59z",
        "2024-01-01 23:59:59Zz",
        "0000-01-01 00:00:00+00",
        "1677-09-21 00:12:43.145224193+00",
        "1677-09-21 00:12:43.145224192+00",
        "2262-04-11 23:47:16.854775807+00",
        "2262-04-11 23:47:16.854775808+00",
        "9999-12-31 23:59:59+00",
        "2024-01-01 12:00:00",
        "2024-01-01T12:00:00",
        " 2024-01-01 12:00:00+00 ",
        "2024-01-01 12:00:00.000000001-05:30",
        "2024-01-01 12:00:00+00 BC",
        "2024-01-01 12:00:00 PST",
        "2024-01-01 12:00:00 +00",
        "2024-01-01t12:00:00+00",
        "2024-1-01 12:00:00+00",
        "2024-01-01 12:00:00.+00",
        "2024-03-10",
        "2024-03-10 ",
        "2024-03-10+05:30",
        "2024-03-10+05",
        "2024-03-10-05:30",
        "2024-03-10 PST",
        "2024-03-10 UTC+3",
        "2024-03-10 America/New_York",
        "2024-03-10 Etc/GMT+5",
        "+2024-03-10",
        "24-03-10",
        "2024-3-1+05:30",
        "2024-03-10++05:30",
        "2024-03-10++05",
        "2024-03-10++0530",
        "2024-03-10+-05:30",
        "2024-03-10+ +05:30",
        "2024-03-10+05:30+",
        "2024-03-10+0530+",
        "2024-03-10+05:30Z",
        "2024-03-10+05:30x",
        "2024-03-10+05:30:00",
    ] {
        for zone in &zones {
            cases += 1;
            let a = parse_timestamptz_ns(text, zone.clone());
            let b = old_parse(text, zone.clone());
            match (a, b) {
                (Ok(x), Ok(y)) => assert_eq!(x, y, "directed ns mismatch for {text:?}"),
                (Err(e1), Err(e2)) => assert_eq!(
                    format!("{e1:?}"),
                    format!("{e2:?}"),
                    "directed error mismatch for {text:?}"
                ),
                (a, b) => {
                    panic!("directed kind mismatch for {text:?}: new={a:?} old={b:?}")
                }
            }
        }
    }
    assert_eq!(cases, 200_000 + 56 * 4);
}

/// microbench (explicit run only): dominant-shape parse
/// cost, fast path vs the general parser main uses.
/// `cargo test --release --lib parse_timestamptz_microbench -- --ignored --nocapture`
#[test]
#[ignore]
fn parse_timestamptz_microbench() {
    let zone = crate::sql::tz::Zone::utc();
    let texts = [
        "2024-06-15 12:00:00+00",
        "2024-06-15 12:00:00.123456+05:30",
        "2024-06-15 12:00:00Z",
        "2024-06-15 12:00:00",
    ];
    for text in texts {
        let n = 200_000u64;
        let t0 = std::time::Instant::now();
        let mut acc: i64 = 0;
        for _ in 0..n {
            acc ^= parse_timestamptz_ns(text, zone.clone()).expect("parse");
        }
        let fast_ns = t0.elapsed().as_nanos() as f64 / n as f64;
        let t0 = std::time::Instant::now();
        for _ in 0..n {
            acc ^= parse_timestamp_ns(text).unwrap_or(0);
        }
        let gen_ns = t0.elapsed().as_nanos() as f64 / n as f64;
        eprintln!("MICROBENCH {text:?} tstz_fast={fast_ns:.1}ns general={gen_ns:.1}ns acc={acc}");
    }
}
