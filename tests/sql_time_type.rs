//! PostgreSQL `TIME` type: literals, casts, comparisons, arithmetic,
//! extract, and persisted TIME columns (disk + reopen).
//!
//! Expected values are plain time-of-day arithmetic: `time +
//! interval` adds the interval's time field modulo 24h.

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

#[test]
fn time_literals_casts_and_extract() {
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT TIME '06:30:15'", "06:30:15.000000"),
        ("SELECT TIME '6:30'", "06:30:00.000000"),
        ("SELECT '06:30:15'::time", "06:30:15.000000"),
        (
            "SELECT TIMESTAMP '2024-01-15 06:30:15'::time",
            "06:30:15.000000",
        ),
        ("SELECT extract(hour FROM TIME '06:30:15')", "6"),
        ("SELECT extract(minute FROM TIME '06:30:15')", "30"),
        // date_part is the function form of extract.
        ("SELECT date_part('hour', TIME '06:30:15')", "6"),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    match ok(&e, "SELECT TIME '06:30:15'") {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::Time]),
        other => panic!("unexpected {other:?}"),
    }
    // Invalid times are refused, not wrapped.
    assert!(e.execute("SELECT TIME '25:00:00'").is_err());
    assert!(e.execute("SELECT TIME '06:60:00'").is_err());
}

#[test]
fn time_arithmetic_and_differences() {
    let e = Engine::in_memory();
    for (sql, want) in [
        (
            "SELECT TIME '23:00:00' + interval '2 hours'",
            "01:00:00.000000",
        ),
        (
            "SELECT TIME '00:30:00' - interval '1 hour'",
            "23:30:00.000000",
        ),
        ("SELECT TIME '06:30:00' - TIME '05:30:00'", "01:00:00"),
        ("SELECT TIME '05:30:00' - TIME '06:30:00'", "-01:00:00"),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
}

fn seed(e: &Engine) {
    ok(e, "CREATE TABLE tt (ts TIMESTAMP, t TIME, v LONG)");
    ok(
        e,
        "INSERT INTO tt VALUES \
         ('2024-01-01 00:00:00', '06:30:00', 1), \
         ('2024-01-01 01:00:00', '12:00:00', 2), \
         ('2024-01-02 00:00:00', '23:59:59', 3), \
         ('2024-01-02 01:00:00', NULL, 4)",
    );
}

#[test]
fn time_column_queries() {
    let e = Engine::in_memory();
    seed(&e);
    assert_eq!(
        rows(&e, "SELECT t FROM tt ORDER BY v"),
        vec![
            row(&[Some("06:30:00.000000")]),
            row(&[Some("12:00:00.000000")]),
            row(&[Some("23:59:59.000000")]),
            row(&[None]),
        ]
    );
    // Comparisons and BETWEEN against TIME literals.
    assert_eq!(
        rows(&e, "SELECT v FROM tt WHERE t > TIME '12:00:00' ORDER BY v"),
        vec![row(&[Some("3")])]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT v FROM tt WHERE t BETWEEN TIME '06:00:00' AND TIME '13:00:00' ORDER BY v"
        ),
        vec![row(&[Some("1")]), row(&[Some("2")])]
    );
    // timestamp::time projection over the column.
    assert_eq!(
        rows(&e, "SELECT ts::time FROM tt WHERE v = 1"),
        vec![row(&[Some("00:00:00.000000")])]
    );
    // Aggregates over time.
    assert_eq!(one(&e, "SELECT min(t) FROM tt"), "06:30:00.000000");
    assert_eq!(one(&e, "SELECT max(t) FROM tt"), "23:59:59.000000");
    // GROUP BY a time value: NULL forms its own group.
    assert_eq!(
        rows(&e, "SELECT t, COUNT(*) FROM tt GROUP BY t ORDER BY t"),
        vec![
            row(&[Some("06:30:00.000000"), Some("1")]),
            row(&[Some("12:00:00.000000"), Some("1")]),
            row(&[Some("23:59:59.000000"), Some("1")]),
            row(&[None, Some("1")]),
        ]
    );
    // Column type reports TIME.
    match ok(&e, "SELECT t FROM tt") {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::Time]),
        other => panic!("unexpected {other:?}"),
    }
    // Empty table: aggregates over no rows read NULL / 0, no panic.
    ok(&e, "CREATE TABLE empty_t (ts TIMESTAMP, t TIME, v LONG)");
    assert_eq!(
        rows(&e, "SELECT t FROM empty_t"),
        Vec::<Vec<Option<String>>>::new()
    );
    assert_eq!(
        rows(&e, "SELECT min(t), COUNT(*) FROM empty_t"),
        vec![row(&[None, Some("0")])]
    );
}

#[test]
fn time_column_persists_on_disk() {
    let dir = tempdir().expect("tempdir");
    let e = Engine::open(dir.path()).expect("open disk engine");
    seed(&e);
    drop(e);
    let e2 = Engine::open(dir.path()).expect("reopen disk engine");
    assert_eq!(
        rows(&e2, "SELECT t FROM tt ORDER BY v"),
        vec![
            row(&[Some("06:30:00.000000")]),
            row(&[Some("12:00:00.000000")]),
            row(&[Some("23:59:59.000000")]),
            row(&[None]),
        ]
    );
    match ok(&e2, "SELECT t FROM tt") {
        QueryResult::Rows(rs) => assert_eq!(rs.column_types, vec![SqlType::Time]),
        other => panic!("unexpected {other:?}"),
    }
    // The distinct `time` schema token round-trips: reopened writes
    // to the TIME column still parse as times.
    ok(
        &e2,
        "INSERT INTO tt VALUES ('2024-01-03 00:00:00', '01:02:03', 5)",
    );
    assert_eq!(one(&e2, "SELECT t FROM tt WHERE v = 5"), "01:02:03.000000");
}

#[test]
fn time_column_updates_and_patch_overlay() {
    // In-memory UPDATE ... RETURNING sees the post-update TIME value,
    // and a SET expression reading the old TIME column works.
    let e = Engine::in_memory();
    seed(&e);
    assert_eq!(
        rows(
            &e,
            "UPDATE tt SET t = t + interval '1 hour' WHERE v = 1 RETURNING t"
        ),
        vec![row(&[Some("07:30:00.000000")])]
    );
    assert_eq!(one(&e, "SELECT t FROM tt WHERE v = 1"), "07:30:00.000000");

    // Disk: a second UPDATE must read the first update's patch overlay
    // (raw patch cells are re-tagged by the column typmod), and the
    // result survives reopen.
    let dir = tempdir().expect("tempdir");
    let d = Engine::open(dir.path()).expect("open disk engine");
    seed(&d);
    ok(&d, "UPDATE tt SET t = TIME '07:45:00' WHERE v = 2");
    ok(
        &d,
        "UPDATE tt SET t = t + interval '30 minutes' WHERE v = 2",
    );
    assert_eq!(one(&d, "SELECT t FROM tt WHERE v = 2"), "08:15:00.000000");
    // Untouched rows and NULLs are preserved across patch merges.
    assert_eq!(one(&d, "SELECT t FROM tt WHERE v = 1"), "06:30:00.000000");
    match ok(&d, "SELECT t FROM tt WHERE v = 4") {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.to_text_rows(), vec![row(&[None])]);
        }
        other => panic!("unexpected {other:?}"),
    }
    drop(d);
    let d2 = Engine::open(dir.path()).expect("reopen disk engine");
    assert_eq!(one(&d2, "SELECT t FROM tt WHERE v = 2"), "08:15:00.000000");
}

#[test]
fn time_240000_is_distinct_maximum_value() {
    // Defect #16: TIME '24:00:00' parses as the distinct range
    // maximum (PG), not wrapped to 00:00:00. Arithmetic on it still
    // wraps modulo 24h, as in PG.
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT TIME '24:00:00'", "24:00:00.000000"),
        ("SELECT '24:00:00'::time", "24:00:00.000000"),
        ("SELECT DISTINCT '24:00:00'::time", "24:00:00.000000"),
        ("SELECT extract(hour FROM '24:00:00'::time)", "24"),
        // A genuine timestamp at midnight still casts to 00:00:00;
        // only the parsed TIME maximum is distinct.
        (
            "SELECT '1970-01-02 00:00:00'::timestamp::time",
            "00:00:00.000000",
        ),
        ("SELECT extract(hour FROM TIME '24:00:00')", "24"),
        ("SELECT extract(minute FROM TIME '24:00:00')", "0"),
        ("SELECT TIME '24:00:00' > TIME '23:59:59'", "t"),
        ("SELECT TIME '24:00:00' = TIME '00:00:00'", "f"),
        ("SELECT TIME '24:00:00' >= TIME '24:00:00'", "t"),
        // Arithmetic wraps at parse-distinct maximum, PG-style.
        (
            "SELECT TIME '24:00:00' + interval '0 seconds'",
            "00:00:00.000000",
        ),
        (
            "SELECT TIME '24:00:00' + interval '1 second'",
            "00:00:01.000000",
        ),
        (
            "SELECT TIME '23:59:59' + interval '1 second'",
            "00:00:00.000000",
        ),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Only exactly 24:00:00 (with zero sub-hour fields) is allowed.
    for bad in ["SELECT TIME '24:00:01'", "SELECT TIME '24:01:00'"] {
        assert!(e.execute(bad).is_err(), "{bad} must fail");
    }
    // Stored TIME columns keep the 24:00:00 value through a disk
    // round trip, including extract (vector path) on the second
    // partition.
    let dir = tempdir().expect("tempdir");
    let d = Engine::open(dir.path()).expect("open disk engine");
    ok(&d, "CREATE TABLE t24 (ts TIMESTAMP, t TIME, v LONG)");
    ok(
        &d,
        "INSERT INTO t24 VALUES \
         ('2024-01-01 00:00:00', '24:00:00', 1), \
         ('2024-02-01 00:00:00', '24:00:00', 2)",
    );
    assert_eq!(one(&d, "SELECT t FROM t24 WHERE v = 1"), "24:00:00.000000");
    assert_eq!(
        one(&d, "SELECT extract(hour FROM t) FROM t24 WHERE v = 2"),
        "24"
    );
    assert_eq!(
        rows(&d, "SELECT v FROM t24 WHERE t > TIME '23:59:59' ORDER BY v"),
        vec![row(&[Some("1")]), row(&[Some("2")])]
    );
    drop(d);
    let d2 = Engine::open(dir.path()).expect("reopen disk engine");
    assert_eq!(one(&d2, "SELECT t FROM t24 WHERE v = 1"), "24:00:00.000000");
    assert_eq!(
        one(&d2, "SELECT extract(hour FROM t) FROM t24 WHERE v = 2"),
        "24"
    );
}
