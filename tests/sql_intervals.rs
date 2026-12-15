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
            "2023-02-28 10:00:00.000000",
        ),
        // 2024 is a leap year: Jan 31 + 1 month = Feb 29.
        (
            "SELECT TIMESTAMP '2024-01-31 10:00:00' + interval '1 month'",
            "2024-02-29 10:00:00.000000",
        ),
        (
            "SELECT TIMESTAMP '2024-03-31 10:00:00' - interval '1 month'",
            "2024-02-29 10:00:00.000000",
        ),
        (
            "SELECT TIMESTAMP '2023-03-31 10:00:00' - interval '1 month'",
            "2023-02-28 10:00:00.000000",
        ),
        // Years fold to 12 months; Feb 29 + 1 year clamps to Feb 28.
        (
            "SELECT TIMESTAMP '2024-02-29 00:00:00' + interval '1 year'",
            "2025-02-28 00:00:00.000000",
        ),
        // Oct 31 + 1 month = Nov 30 (30-day month clamps too).
        (
            "SELECT TIMESTAMP '2024-10-31 00:00:00' + interval '1 month'",
            "2024-11-30 00:00:00.000000",
        ),
        // DATE +/- interval follows the same calendar rules.
        (
            "SELECT DATE '2023-01-31' + interval '1 month'",
            "2023-02-28",
        ),
        // interval + timestamp (commuted) agrees.
        (
            "SELECT interval '1 month' + TIMESTAMP '2023-01-31 10:00:00'",
            "2023-02-28 10:00:00.000000",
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
        ("SELECT -interval '1 day'", "-1 day"),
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
            "-1 mon -15 days",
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
        ("SELECT extract(epoch FROM interval '1 day')", "86400"),
        ("SELECT extract(epoch FROM interval '1 month')", "2592000"),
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
        "2023-02-28 10:00:00.000000"
    );
    assert_eq!(
        one(&e, "SELECT ts + interval '1 month' FROM t WHERE v = 2"),
        "2023-03-28 10:00:00.000000"
    );
    assert_eq!(
        one(&e, "SELECT ts - interval '1 month' FROM t WHERE v = 3"),
        "2023-02-28 10:00:00.000000"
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
