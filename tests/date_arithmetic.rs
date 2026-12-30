//! PostgreSQL-conformant DATE / TIMESTAMP arithmetic.
//!
//! Every expected value below was computed independently (calendar
//! arithmetic, not by calling this engine): `date + n` adds n calendar
//! days, `date - date` is a whole-day integer, and a date cast drops the
//! time of day. Combinations PostgreSQL does not define are refused with
//! SQLSTATE 42883 rather than answered with a wrong value or type.
//!
//! The same checks run in memory and on disk (across day partitions),
//! with NULLs, empty input, sealed data and deleted/updated rows.

use esuyo_tsdb::{Engine, QueryResult, SqlType};
use tempfile::tempdir;

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn one(engine: &Engine, sql: &str) -> String {
    rows(engine, sql)[0][0]
        .clone()
        .unwrap_or_else(|| panic!("NULL result for {sql}"))
}

fn row(cells: &[Option<&str>]) -> Vec<Option<String>> {
    cells.iter().map(|c| c.map(str::to_string)).collect()
}

fn seed(engine: &Engine) {
    ok(engine, "CREATE TABLE t (ts TIMESTAMP, id LONG, note TEXT)");
    ok(
        engine,
        "INSERT INTO t VALUES \
         ('2024-01-10 06:30:00', 1, 'a'), \
         ('2024-01-10 23:59:59', 2, 'b'), \
         ('2024-01-11 00:00:00', 3, 'c'), \
         ('2024-01-12 07:00:00', 4, NULL)",
    );
}

#[test]
fn date_plus_integer_adds_calendar_days() {
    let e = Engine::in_memory();
    // 2024 is a leap year: 02-28 + 1 = 02-29, + 2 = 03-01.
    for (sql, want) in [
        ("SELECT DATE '2024-01-01' + 5", "2024-01-06"),
        ("SELECT DATE '2024-01-01' + 1", "2024-01-02"),
        ("SELECT 5 + DATE '2024-01-01'", "2024-01-06"),
        ("SELECT DATE '2024-02-28' + 1", "2024-02-29"),
        ("SELECT DATE '2024-02-28' + 2", "2024-03-01"),
        ("SELECT DATE '2024-01-01' - 1", "2023-12-31"),
        ("SELECT DATE '2024-01-10' - 5", "2024-01-05"),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

#[test]
fn date_minus_date_returns_integer_days() {
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT DATE '2024-01-10' - DATE '2024-01-01'", "9"),
        ("SELECT DATE '2024-03-01' - DATE '2024-02-28'", "2"),
        ("SELECT DATE '2024-01-01' - DATE '2024-01-01'", "0"),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Result type is PostgreSQL `integer` (OID 23), not bigint/timestamp.
    match ok(&e, "SELECT DATE '2024-01-10' - DATE '2024-01-01'") {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::Int]),
        other => panic!("unexpected: {other:?}"),
    }
}

#[test]
fn timestamp_plus_integer_is_refused_not_silently_ignored() {
    let e = Engine::in_memory();
    seed(&e);
    for sql in [
        "SELECT TIMESTAMP '2024-01-01' + 5",
        "SELECT TIMESTAMP '2024-01-01' - 5",
        "SELECT ts + 5 FROM t",
        "SELECT ts - 5 FROM t",
        "SELECT 5 + ts FROM t",
    ] {
        let err = e.execute(sql).expect_err("{sql} must be refused");
        assert!(
            err.to_string().contains("operator does not exist"),
            "{sql}: {err}"
        );
    }
    // TIMESTAMP +/- interval must keep working (fixed 86400-second day).
    assert_eq!(
        one(&e, "SELECT ts + interval '1 day' FROM t WHERE id = 1"),
        "2024-01-11 06:30:00"
    );
    assert_eq!(
        one(&e, "SELECT ts - interval '1 hour' FROM t WHERE id = 1"),
        "2024-01-10 05:30:00"
    );
}

#[test]
fn cast_to_date_truncates_time_and_reports_date_type() {
    let e = Engine::in_memory();
    seed(&e);
    for sql in [
        "SELECT ts::date FROM t ORDER BY id",
        "SELECT CAST(ts AS DATE) FROM t ORDER BY id",
    ] {
        match ok(&e, sql) {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.column_types, vec![SqlType::Date], "{sql}");
                assert_eq!(
                    rs.to_text_rows(),
                    vec![
                        row(&[Some("2024-01-10")]),
                        row(&[Some("2024-01-10")]),
                        row(&[Some("2024-01-11")]),
                        row(&[Some("2024-01-12")]),
                    ],
                    "{sql}"
                );
            }
            other => panic!("unexpected: {other:?}"),
        }
    }
    // DATE -> TIMESTAMP restores midnight, not the original time-of-day.
    assert_eq!(
        one(&e, "SELECT (ts::date)::timestamp FROM t WHERE id = 1"),
        "2024-01-10 00:00:00"
    );
}

#[test]
fn date_comparisons_filters_and_partition_bounds() {
    let e = Engine::in_memory();
    seed(&e);
    // Equality/inequality, BETWEEN and IN over a derived date.
    assert_eq!(
        rows(
            &e,
            "SELECT id FROM t WHERE ts::date = DATE '2024-01-10' ORDER BY id"
        ),
        vec![row(&[Some("1")]), row(&[Some("2")])]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT id FROM t WHERE ts::date <> DATE '2024-01-10' ORDER BY id"
        ),
        vec![row(&[Some("3")]), row(&[Some("4")])]
    );
    assert_eq!(rows(&e, "SELECT id FROM t WHERE ts::date BETWEEN DATE '2024-01-10' AND DATE '2024-01-11' ORDER BY id"), vec![row(&[Some("1")]), row(&[Some("2")]), row(&[Some("3")])]);
    assert_eq!(
        rows(&e, "SELECT id FROM t WHERE ts::date IN (DATE '2024-01-12')"),
        vec![row(&[Some("4")])]
    );
    // Direct timestamp-vs-date comparison uses the date's midnight bound.
    assert_eq!(
        rows(
            &e,
            "SELECT id FROM t WHERE ts >= DATE '2024-01-11' ORDER BY id"
        ),
        vec![row(&[Some("3")]), row(&[Some("4")])]
    );
    // A date literal compared with a text literal is typed as a date.
    assert_eq!(
        one(&e, "SELECT DATE '2024-01-01' = '2024-01-01 12:00'"),
        "t"
    );
}

#[test]
fn date_aggregates_group_order_and_join_keys() {
    let e = Engine::in_memory();
    seed(&e);
    assert_eq!(
        rows(
            &e,
            "SELECT ts::date AS d, count(*) FROM t GROUP BY d ORDER BY d"
        ),
        vec![
            row(&[Some("2024-01-10"), Some("2")]),
            row(&[Some("2024-01-11"), Some("1")]),
            row(&[Some("2024-01-12"), Some("1")]),
        ]
    );
    assert_eq!(one(&e, "SELECT min(ts::date) FROM t"), "2024-01-10");
    assert_eq!(one(&e, "SELECT max(ts::date) FROM t"), "2024-01-12");
    assert_eq!(
        rows(&e, "SELECT DISTINCT ts::date FROM t ORDER BY 1"),
        vec![
            row(&[Some("2024-01-10")]),
            row(&[Some("2024-01-11")]),
            row(&[Some("2024-01-12")]),
        ]
    );
    // DATE arithmetic on a column, not just on literals (column evaluator).
    assert_eq!(
        rows(&e, "SELECT ts::date + 1 FROM t WHERE id = 3"),
        vec![row(&[Some("2024-01-12")])]
    );
}

#[test]
fn date_trunc_extract_and_casts_both_ways() {
    let e = Engine::in_memory();
    seed(&e);
    assert_eq!(
        one(&e, "SELECT extract(year from ts::date) FROM t WHERE id = 1"),
        "2024"
    );
    // PG 18.7 (oracle): date_trunc on a DATE resolves to the
    // timestamptz overload (date -> timestamptz preferred), so the
    // result carries the session offset. Was plain `2024-01-10
    // 00:00:00` before the #638-class fix.
    assert_eq!(
        one(&e, "SELECT date_trunc('day', ts::date) FROM t WHERE id = 1"),
        "2024-01-10 00:00:00+00"
    );
    for (sql, want) in [
        ("SELECT '2024-01-01'::date", "2024-01-01"),
        ("SELECT DATE '2024-01-01'::text", "2024-01-01"),
        ("SELECT DATE '2024-01-01'::timestamp", "2024-01-01 00:00:00"),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Combinations PostgreSQL does not define must be refused, not guessed.
    for sql in [
        "SELECT DATE '2024-01-01' * 2",
        "SELECT DATE '2024-01-01' / 2",
        "SELECT DATE '2024-01-01' + 1.5",
        "SELECT DATE '2024-01-01' + TIMESTAMP '2024-01-01'",
        "SELECT DATE '2024-01-01' - 1.5",
    ] {
        let err = e.execute(sql).expect_err("{sql} must be refused");
        assert!(
            err.to_string().contains("operator does not exist"),
            "{sql}: {err}"
        );
    }
}

#[test]
fn nulls_and_empty_inputs_stay_null_and_empty() {
    let e = Engine::in_memory();
    assert_eq!(
        rows(&e, "SELECT DATE '2024-01-01' + NULL"),
        vec![row(&[None])]
    );
    assert_eq!(rows(&e, "SELECT NULL::date"), vec![row(&[None])]);
    assert_eq!(
        rows(&e, "SELECT DATE '2024-01-10' - NULL::date"),
        vec![row(&[None])]
    );
    ok(&e, "CREATE TABLE empty_t (ts TIMESTAMP, id LONG)");
    assert!(rows(&e, "SELECT ts::date FROM empty_t").is_empty());
    // NULL row data keeps NULL dates (the designated timestamp column,
    // which must be non-NULL, is `day`; `ts` is a nullable TIMESTAMP).
    ok(&e, "CREATE TABLE n (day TIMESTAMP, ts TIMESTAMP, id LONG)");
    ok(&e, "INSERT INTO n VALUES ('2024-01-01', NULL, 1)");
    assert_eq!(rows(&e, "SELECT ts::date FROM n"), vec![row(&[None])]);
}

#[test]
fn on_disk_multi_day_sealed_deleted_updated() {
    let dir = tempdir().expect("tempdir");
    let e = Engine::open(dir.path()).expect("open disk engine");
    seed(&e);
    // Sealed data needs a CLUSTER BY table; dates on sealed partitions
    // must read exactly like unsealed ones.
    ok(
        &e,
        "CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, id LONG) CLUSTER BY (sym)",
    );
    ok(
        &e,
        "INSERT INTO c VALUES \
         ('2024-01-10 06:30:00', 'a', 1), \
         ('2024-01-10 23:00:00', 'b', 2), \
         ('2024-01-11 00:00:00', 'c', 3)",
    );
    ok(&e, "SEAL TABLE c FOR DATE '2024-01-10'");
    ok(&e, "DELETE FROM c WHERE id = 2");
    ok(&e, "UPDATE c SET sym = 'seen' WHERE id = 3");
    assert_eq!(
        rows(&e, "SELECT ts::date, count(*) FROM c GROUP BY 1 ORDER BY 1"),
        vec![
            row(&[Some("2024-01-10"), Some("1")]),
            row(&[Some("2024-01-11"), Some("1")]),
        ]
    );
    ok(&e, "DELETE FROM t WHERE id = 2");
    ok(&e, "UPDATE t SET note = 'seen' WHERE id = 3");
    assert_eq!(
        rows(&e, "SELECT ts::date, count(*) FROM t GROUP BY 1 ORDER BY 1"),
        vec![
            row(&[Some("2024-01-10"), Some("1")]),
            row(&[Some("2024-01-11"), Some("1")]),
            row(&[Some("2024-01-12"), Some("1")]),
        ]
    );
    // Pruning must keep the day selected by a date comparison.
    assert_eq!(
        rows(
            &e,
            "SELECT id FROM t WHERE ts >= DATE '2024-01-11' ORDER BY id"
        ),
        vec![row(&[Some("3")]), row(&[Some("4")])]
    );
    // Reopen: stored bytes are the same midnight-nanosecond timestamps.
    drop(e);
    let e2 = Engine::open(dir.path()).expect("reopen disk engine");
    assert_eq!(one(&e2, "SELECT DATE '2024-01-01' + 5"), "2024-01-06");
    assert_eq!(
        rows(&e2, "SELECT ts::date FROM t ORDER BY id"),
        vec![
            row(&[Some("2024-01-10")]),
            row(&[Some("2024-01-11")]),
            row(&[Some("2024-01-12")]),
        ]
    );
}
