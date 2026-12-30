//! #603: a TIMESTAMP literal carrying a zone offset stores the
//! wall clock as written (PostgreSQL ignores the offset for
//! `timestamp without time zone`), on every text-to-temporal
//! path, while `timestamptz` converts by the offset. Expected
//! values are PostgreSQL's documented input rules, verified
//! against the PostgreSQL 18.7 oracle (see the job report).

use esuyo_tsdb::{Engine, QueryResult};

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
fn timestamp_literal_and_cast_ignore_offset_timestamptz_applies() {
    let e = Engine::in_memory();
    // Typed literal and ::timestamp cast: offset ignored.
    assert_eq!(
        one(&e, "SELECT TIMESTAMP '2024-01-15 12:00:00+05:30'"),
        "2024-01-15 12:00:00"
    );
    assert_eq!(
        one(&e, "SELECT '2024-01-15 12:00:00+05:30'::timestamp"),
        "2024-01-15 12:00:00"
    );
    assert_eq!(
        one(&e, "SELECT '2024-01-15T12:00:00Z'::timestamp"),
        "2024-01-15 12:00:00"
    );
    assert_eq!(
        one(&e, "SELECT '2024-01-15 00:30:00-05:00'::timestamp"),
        "2024-01-15 00:30:00"
    );
    // timestamptz: the same texts convert by their offset.
    assert_eq!(
        one(&e, "SELECT '2024-01-15 12:00:00+05:30'::timestamptz"),
        "2024-01-15 06:30:00+00"
    );
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2024-01-15 12:00:00-0500'"),
        "2024-01-15 17:00:00+00"
    );
    // DATE keeps the written calendar day.
    assert_eq!(
        one(&e, "SELECT '2024-01-15 00:30:00+05:30'::date"),
        "2024-01-15"
    );
    // An invalid offset is still refused, not silently dropped.
    assert!(e
        .execute("SELECT TIMESTAMP '2024-01-15 12:00:00+25:00'")
        .is_err());
}

#[test]
fn insert_default_and_comparison_paths_agree() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, v LONG)");
    ok(
        &e,
        "INSERT INTO t VALUES \
         ('2024-01-15 12:00:00+05:30', 1), \
         ('2024-01-15 12:00:00', 2), \
         ('2024-01-15 00:30:00', 3), \
         ('2024-01-16 01:00:00', 4)",
    );
    // The offset text and its offset-less twin store identically.
    assert_eq!(
        rows(&e, "SELECT ts FROM t ORDER BY v"),
        vec![
            row(&[Some("2024-01-15 12:00:00")]),
            row(&[Some("2024-01-15 12:00:00")]),
            row(&[Some("2024-01-15 00:30:00")]),
            row(&[Some("2024-01-16 01:00:00")]),
        ]
    );
    // Comparison with an offset literal reads the wall clock
    // (this is also the partition-pruning bound: the 00:30 row
    // is found on its written day, not the previous one).
    assert_eq!(
        rows(&e, "SELECT v FROM t WHERE ts = '2024-01-15 00:30:00+05:30'"),
        vec![row(&[Some("3")])]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT v FROM t WHERE ts > '2024-01-15 23:00:00-02:00' ORDER BY v"
        ),
        vec![row(&[Some("4")])]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT v FROM t WHERE ts = TIMESTAMP '2024-01-15 12:00:00+05:30' ORDER BY v"
        ),
        vec![row(&[Some("1")]), row(&[Some("2")])]
    );

    // DEFAULT fills with the wall clock as written.
    ok(
        &e,
        "CREATE TABLE d (ts TIMESTAMP DEFAULT '2024-01-15 12:00:00+05:30', v LONG)",
    );
    ok(&e, "INSERT INTO d (v) VALUES (1)");
    assert_eq!(
        rows(&e, "SELECT ts FROM d"),
        vec![row(&[Some("2024-01-15 12:00:00")])]
    );

    // A timestamptz column still converts the same text.
    ok(&e, "CREATE TABLE z (at TIMESTAMPTZ, v LONG)");
    ok(&e, "INSERT INTO z VALUES ('2024-01-15 12:00:00+05:30', 1)");
    assert_eq!(
        rows(&e, "SELECT at FROM z"),
        vec![row(&[Some("2024-01-15 06:30:00+00")])]
    );

    // A DATE column takes the written day.
    ok(&e, "CREATE TABLE dd (d DATE, v LONG)");
    ok(&e, "INSERT INTO dd VALUES ('2024-01-15 00:30:00+05:30', 1)");
    assert_eq!(
        rows(&e, "SELECT d FROM dd"),
        vec![row(&[Some("2024-01-15")])]
    );
}

/// #662: date-only text glued to a numeric offset, and the other
/// literal shapes around it (date+hour, date+time, spaced offset),
/// inside and outside casts. Every expectation PG 18.7-verified
/// (oracle round 2026-12-30, UTC session): glued `+offset` applies
/// for timestamptz and is ignored for timestamp/date; glued
/// `-offset` and hour-only forms are input errors; `+25:00` and
/// trailing `Z` after an offset stay refused.
#[test]
fn date_only_attached_offset_shapes_662() {
    let e = Engine::in_memory();
    // timestamp: offset ignored, wall midnight kept.
    for lit in [
        "2026-12-11+05:30",
        "2026-12-11+02",
        "2026-12-11+0530",
        "2026-12-11Z",
    ] {
        assert_eq!(
            one(&e, &format!("SELECT TIMESTAMP '{lit}'")),
            "2026-12-11 00:00:00",
            "timestamp {lit}"
        );
        assert_eq!(
            one(&e, &format!("SELECT '{lit}'::date")),
            "2026-12-11",
            "date {lit}"
        );
    }
    // timestamptz: glued and spaced offsets apply.
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2026-12-11+05:30'"),
        "2026-12-10 18:30:00+00"
    );
    assert_eq!(
        one(&e, "SELECT '2026-12-11+02'::timestamptz"),
        "2026-12-10 22:00:00+00"
    );
    assert_eq!(
        one(&e, "SELECT '2026-12-11 +05:30'::timestamptz"),
        "2026-12-10 18:30:00+00"
    );
    assert_eq!(
        one(&e, "SELECT TIMESTAMP '2026-12-11 +05:30'"),
        "2026-12-11 00:00:00"
    );
    // date+time shapes with and without offset.
    assert_eq!(
        one(&e, "SELECT TIMESTAMPTZ '2026-12-11T09:30:00+0530'"),
        "2026-12-11 04:00:00+00"
    );
    assert_eq!(
        one(&e, "SELECT TIMESTAMP '2026-12-11T09:30:00+0530'"),
        "2026-12-11 09:30:00"
    );
    assert_eq!(
        one(&e, "SELECT TIMESTAMP '2026-12-11T09:30'"),
        "2026-12-11 09:30:00"
    );
    // Errors, as in PG: glued negative offset, hour-only, bad range/Z.
    for sql in [
        "SELECT TIMESTAMP '2026-12-11-05:30'",
        "SELECT TIMESTAMPTZ '2026-12-11-02'",
        "SELECT TIMESTAMP '2026-12-11T09'",
        "SELECT TIMESTAMPTZ '2026-12-11T09+01:00'",
        "SELECT TIMESTAMP '2026-12-11+25:00'",
        "SELECT TIMESTAMPTZ '2026-12-11+05:30Z'",
    ] {
        assert!(e.execute(sql).is_err(), "expected error: {sql}");
    }
    // Storage: glued-offset date-only text into both column types.
    ok(&e, "CREATE TABLE g6 (ts TIMESTAMP, at TIMESTAMPTZ)");
    ok(
        &e,
        "INSERT INTO g6 VALUES ('2026-12-11+05:30', '2026-12-11+05:30')",
    );
    assert_eq!(
        rows(&e, "SELECT ts, at FROM g6"),
        vec![row(&[
            Some("2026-12-11 00:00:00"),
            Some("2026-12-10 18:30:00+00")
        ])]
    );
}
