//! PostgreSQL INTERVAL calendar arithmetic (expression-only type):
//! month-end clamping, interval scaling, justification, extract,
//! and interval differences of timestamps/times.
//!
//! PostgreSQL semantics: `timestamp ± interval` applies months
//! (clamping the day to the target month's length: Jan 31 + 1 mon
//! = Feb 28/29), then days, then the time field.

use esuyo_tsdb::{Engine, QueryResult, SqlType};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn one(engine: &Engine, sql: &str) -> String {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows()[0][0]
            .clone()
            .unwrap_or_else(|| panic!("NULL result for {sql}")),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

#[test]
fn month_end_clamping() {
    let e = Engine::in_memory();
    for (sql, want) in [
        // 2023 is not a leap year: Jan 31 + 1 month = Feb 28.
        (
            "SELECT TIMESTAMP '2023-01-31 10:00:00' + interval '1 month'",
            "2023-02-28 10:00:00",
        ),
        // 2024 is a leap year: Jan 31 + 1 month = Feb 29.
        (
            "SELECT TIMESTAMP '2024-01-31 10:00:00' + interval '1 month'",
            "2024-02-29 10:00:00",
        ),
        (
            "SELECT TIMESTAMP '2024-03-31 10:00:00' - interval '1 month'",
            "2024-02-29 10:00:00",
        ),
        (
            "SELECT TIMESTAMP '2023-03-31 10:00:00' - interval '1 month'",
            "2023-02-28 10:00:00",
        ),
        // Years fold to 12 months; Feb 29 + 1 year clamps to Feb 28.
        (
            "SELECT TIMESTAMP '2024-02-29 00:00:00' + interval '1 year'",
            "2025-02-28 00:00:00",
        ),
        // Oct 31 + 1 month = Nov 30 (30-day month clamps too).
        (
            "SELECT TIMESTAMP '2024-10-31 00:00:00' + interval '1 month'",
            "2024-11-30 00:00:00",
        ),
        // DATE +/- interval follows the same calendar rules but, as
        // in PostgreSQL, yields a TIMESTAMP (review tz3/T5).
        (
            "SELECT DATE '2023-01-31' + interval '1 month'",
            "2023-02-28 00:00:00",
        ),
        // interval + timestamp (commuted) agrees.
        (
            "SELECT interval '1 month' + TIMESTAMP '2023-01-31 10:00:00'",
            "2023-02-28 10:00:00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

#[test]
fn interval_arithmetic_and_scaling() {
    let e = Engine::in_memory();
    for (sql, want) in [
        (
            "SELECT interval '1 month' + interval '1 day'",
            "1 mon 1 day",
        ),
        ("SELECT interval '2 hours' * 3", "06:00:00"),
        ("SELECT 3 * interval '2 hours'", "06:00:00"),
        ("SELECT interval '90 minutes' * 2", "03:00:00"),
        ("SELECT interval '1 month' * 2", "2 mons"),
        // Fields stay separate (no normalization), as in PostgreSQL.
        (
            "SELECT interval '1 day' - interval '25 hours'",
            "1 day -25:00:00",
        ),
        // PG `postgres` style singularizes only signed value 1, so -1 is plural.
        ("SELECT -interval '1 day'", "-1 days"),
        ("SELECT interval '1'", "00:00:01"),
        (
            "SELECT interval '1 year 2 mons 3 days 04:05:06'",
            "1 year 2 mons 3 days 04:05:06",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Interval subtraction of timestamps yields an interval.
    assert_eq!(
        one(
            &e,
            "SELECT TIMESTAMPTZ '2024-01-02 00:00:00+00' - TIMESTAMPTZ '2024-01-01 00:00:00+00'"
        ),
        "1 day"
    );
    // Result type of a pure interval expression is INTERVAL.
    match ok(&e, "SELECT interval '1 day'") {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::Interval]),
        other => panic!("unexpected {other:?}"),
    }
    // INTERVAL columns are not supported storage: clear refusal.
    let err = e
        .execute("CREATE TABLE bad (ts TIMESTAMP, iv INTERVAL)")
        .expect_err("INTERVAL column must be refused");
    assert!(
        err.to_string().to_ascii_lowercase().contains("interval"),
        "error should mention interval: {err}"
    );
}

#[test]
fn justify_functions() {
    let e = Engine::in_memory();
    for (sql, want) in [
        // 45 days = 1 mon (30d) + 15 days.
        ("SELECT justify_days(interval '45 days')", "1 mon 15 days"),
        (
            "SELECT justify_days(interval '-45 days')",
            "-1 mons -15 days",
        ),
        // 30 hours = 1 day + 06:00:00.
        (
            "SELECT justify_hours(interval '30 hours')",
            "1 day 06:00:00",
        ),
        // 90 minutes = 1 hour + 30 minutes.
        ("SELECT justify_minutes(interval '90 minutes')", "01:30:00"),
        // justify_interval applies days, then hours, then minutes:
        // 1 mon 45d -> 2 mons 15d; 49h -> +2d 01:00:00 => 2 mons 17 days 01:00:00.
        (
            "SELECT justify_interval(interval '1 mon 45 days 49:00:00')",
            "2 mons 17 days 01:00:00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

#[test]
fn interval_extract() {
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT extract(year FROM interval '14 months')", "1"),
        ("SELECT extract(month FROM interval '14 months')", "2"),
        (
            "SELECT extract(day FROM interval '1 year 2 mons 3 days')",
            "3",
        ),
        ("SELECT extract(hour FROM interval '1 day 04:05:06')", "4"),
        ("SELECT extract(minute FROM interval '04:05:06')", "5"),
        (
            "SELECT extract(epoch FROM interval '1 day')",
            "86400.000000",
        ),
        (
            "SELECT extract(epoch FROM interval '1 month')",
            "2592000.000000",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

#[test]
fn interval_over_columns_and_nulls() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, v LONG)");
    ok(
        &e,
        "INSERT INTO t VALUES ('2023-01-31 10:00:00', 1), ('2023-02-28 10:00:00', 2), ('2023-03-31 10:00:00', 3)",
    );
    // Column arithmetic applies the calendar clamp per row.
    assert_eq!(
        one(&e, "SELECT ts + interval '1 month' FROM t WHERE v = 1"),
        "2023-02-28 10:00:00"
    );
    assert_eq!(
        one(&e, "SELECT ts + interval '1 month' FROM t WHERE v = 2"),
        "2023-03-28 10:00:00"
    );
    assert_eq!(
        one(&e, "SELECT ts - interval '1 month' FROM t WHERE v = 3"),
        "2023-02-28 10:00:00"
    );
    // NULL interval / NULL timestamp propagate to NULL.
    assert_eq!(
        match ok(&e, "SELECT ts + NULL::interval FROM t WHERE v = 1") {
            QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("unexpected {other:?}"),
        },
        vec![vec![None]]
    );
    assert_eq!(
        match ok(&e, "SELECT NULL::timestamp + interval '1 month'") {
            QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("unexpected {other:?}"),
        },
        vec![vec![None]]
    );
}

#[test]
fn interval_scaling_spills_fractions() {
    // Defect #6: `*`/`/` carry the fractional remainder into smaller
    // fields (month -> 30 days -> 24 h -> time), rounding the time
    // field to the nearest microsecond, as in PostgreSQL.
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT (interval '1 day'/3)::text", "08:00:00"),
        ("SELECT (interval '1 day 12:00:00'/3)::text", "12:00:00"),
        ("SELECT (interval '1 day'*1.5)::text", "1 day 12:00:00"),
        ("SELECT (interval '1 month'*2.5)::text", "2 mons 15 days"),
        ("SELECT (interval '1 month'*0.5)::text", "15 days"),
        ("SELECT (interval '6 months'/4)::text", "1 mon 15 days"),
        ("SELECT (interval '2 days'/4)::text", "12:00:00"),
        (
            "SELECT (interval '1 microsecond'*1.5)::text",
            "00:00:00.000002",
        ),
        ("SELECT (interval '1 year'/2)::text", "6 mons"),
        ("SELECT (interval '1 year 6 months'/2)::text", "9 mons"),
        ("SELECT (interval '90 minutes'*0.5)::text", "00:45:00"),
        ("SELECT (interval '-1 day'/3)::text", "-08:00:00"),
        ("SELECT (interval '1 month'*-0.5)::text", "-15 days"),
        ("SELECT (interval '3 days'*0)::text", "00:00:00"),
        // 2.5 microseconds rounds half away from zero to 3 us
        // (existing text precision is microseconds).
        (
            "SELECT (interval '5 microseconds'/2)::text",
            "00:00:00.000003",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Division by zero is an error, not a silent truncation.
    assert!(e.execute("SELECT interval '1 day'/0").is_err());
}

#[test]
fn interval_ym_dash_literals() {
    // Defect #9: SQL-standard `Y-M` / `Y-M-D` spellings.
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT (interval '1-2')::text", "1 year 2 mons"),
        ("SELECT (interval '-1-2')::text", "-1 years -2 mons"),
        ("SELECT (interval '2-3')::text", "2 years 3 mons"),
        ("SELECT (interval '1-2-3')::text", "1 year 2 mons 3 days"),
        (
            "SELECT (interval '-1-2-3')::text",
            "-1 years -2 mons -3 days",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

#[test]
fn interval_literal_spellings() {
    // Defect #11: ISO 8601 durations, `@`, `ago`, decade/century/
    // millennium and fractional calendar units.
    let e = Engine::in_memory();
    for (sql, want) in [
        (
            "SELECT (interval 'P1Y2M3DT4H5M6.789S')::text",
            "1 year 2 mons 3 days 04:05:06.789",
        ),
        ("SELECT (interval 'PT1H30M')::text", "01:30:00"),
        ("SELECT (interval 'P1W')::text", "7 days"),
        ("SELECT (interval 'P1DT2H')::text", "1 day 02:00:00"),
        ("SELECT (interval '1 day ago')::text", "-1 days"),
        ("SELECT (interval '@ 1 day ago')::text", "-1 days"),
        ("SELECT (interval '@ 1 day')::text", "1 day"),
        (
            "SELECT (interval '@ 1 day 2 hours ago')::text",
            "-1 days -02:00:00",
        ),
        ("SELECT (interval '1 decade')::text", "10 years"),
        ("SELECT (interval '1 century')::text", "100 years"),
        ("SELECT (interval '1 millennium')::text", "1000 years"),
        ("SELECT (interval '2 centuries')::text", "200 years"),
        ("SELECT (interval '1.5 days')::text", "1 day 12:00:00"),
        ("SELECT (interval '0.5 months')::text", "15 days"),
        ("SELECT (interval '2.5 years')::text", "2 years 6 mons"),
        ("SELECT (interval '1.5 weeks')::text", "10 days 12:00:00"),
        ("SELECT (interval '-1.5 days')::text", "-1 days -12:00:00"),
        ("SELECT (interval '1.5 hours')::text", "01:30:00"),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Malformed variants are refused rather than misparsed.
    for bad in [
        "SELECT interval 'P1X'",
        "SELECT interval 'PT'",
        "SELECT interval '1 fortnight'",
    ] {
        assert!(e.execute(bad).is_err(), "{bad} must fail");
    }
}

#[test]
fn justify_interval_pg_order_and_sign_borrowing() {
    // Defect #10: justify_hours, then justify_days, then sign
    // borrowing (month lends 30 days, day lends 24 h).
    let e = Engine::in_memory();
    for (sql, want) in [
        (
            "SELECT (justify_interval(interval '1 mon -3 hours'))::text",
            "29 days 21:00:00",
        ),
        (
            "SELECT (justify_interval(interval '-1 mon 3 hours'))::text",
            "-29 days -21:00:00",
        ),
        (
            "SELECT (justify_interval(interval '1 mon -45 days'))::text",
            "-15 days",
        ),
        (
            "SELECT (justify_interval(interval '3000 hours'))::text",
            "4 mons 5 days",
        ),
        (
            "SELECT (justify_interval(interval '1 mon 45 days 50 hours'))::text",
            "2 mons 17 days 02:00:00",
        ),
        (
            "SELECT (justify_interval(interval '-30 hours'))::text",
            "-1 days -06:00:00",
        ),
        (
            "SELECT (justify_interval(interval '2 mons -10 days 50 hours'))::text",
            "1 mon 22 days 02:00:00",
        ),
        // justify_hours alone does not re-fold days into months.
        (
            "SELECT (justify_hours(interval '3000 hours'))::text",
            "125 days",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

#[test]
fn timestamp_minus_timestamp_is_interval() {
    // Defect #19: TIMESTAMP - TIMESTAMP is an interval (days split
    // truncating toward zero, same-sign time remainder), scalar,
    // vector/column and aggregate paths alike.
    let e = Engine::in_memory();
    for (sql, want) in [
        (
            "SELECT (TIMESTAMP '2024-01-16 12:00:00' - TIMESTAMP '2024-01-15 11:00:00')::text",
            "1 day 01:00:00",
        ),
        (
            "SELECT (TIMESTAMP '2024-01-15 11:00:00' - TIMESTAMP '2024-01-16 12:00:00')::text",
            "-1 days -01:00:00",
        ),
        (
            "SELECT (TIMESTAMP '2024-01-15 12:00:00' - TIMESTAMP '2024-01-15 11:00:00')::text",
            "01:00:00",
        ),
        (
            "SELECT (TIMESTAMP '2024-01-15 11:00:00' - TIMESTAMP '2024-01-15 12:00:00')::text",
            "-01:00:00",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    match ok(
        &e,
        "SELECT TIMESTAMP '2024-01-16 12:00:00' - TIMESTAMP '2024-01-15 11:00:00'",
    ) {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::Interval]),
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(
        one(
            &e,
            "SELECT pg_typeof(TIMESTAMP '2024-01-16 12:00:00' - TIMESTAMP '2024-01-15 11:00:00')"
        ),
        "interval"
    );
    // Over a column (vector path), and inside an aggregate.
    ok(&e, "CREATE TABLE tt19 (ts TIMESTAMP, v LONG)");
    ok(
        &e,
        "INSERT INTO tt19 VALUES ('2024-01-16 12:00:00', 1), ('2024-01-15 11:00:00', 2)",
    );
    assert_eq!(
        one(
            &e,
            "SELECT (ts - TIMESTAMP '2024-01-15 11:00:00')::text FROM tt19 WHERE v = 1"
        ),
        "1 day 01:00:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT (max(ts - TIMESTAMP '2024-01-15 11:00:00'))::text FROM tt19"
        ),
        "1 day 01:00:00"
    );
}
