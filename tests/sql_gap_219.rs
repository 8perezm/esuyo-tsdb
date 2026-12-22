//! sql-gap-219: two small reference-dialect parity fixes found by the
//! differential harness (jobs/sql/sql-gap-219-harness in the private repo).
//!
//! 1. `SAMPLE BY 1M`: an uppercase `M` is a calendar month in the
//!    reference dialect, not a minute. (Originally refused here
//!    because months have no fixed width and silently bucketing by
//!    minute returned wrong rows; calendar month buckets themselves
//!    landed in issue #256, see `tests/sample_calendar_256.rs`.)
//!    The spaced form `1 M` remains refused, as in the reference.
//! 2. `timestamp_floor('<compact>', ts)`: the reference-dialect name for
//!    bucket flooring accepts compact spellings (`'1h'`, `'30m'`,
//!    `'500ms'`). The pre-existing functions keep their stricter parser.

use esuyo_tsdb::{Engine, QueryResult};

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn engine() -> Engine {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create trades");
    e.execute(
        "INSERT INTO trades VALUES \
         ('2026-12-11 09:30:00','AAPL',100.0,10),\
         ('2026-12-11 09:31:00','AAPL',101.0,20),\
         ('2026-12-11 10:05:00','AAPL',110.0,40),\
         ('2026-12-12 09:30:00','AAPL',120.0,50)",
    )
    .expect("insert trades");
    e
}

#[test]
fn sample_by_month_unit_is_refused_not_minute() {
    let e = engine();
    // Happy path guard: lowercase 1m still buckets by minute.
    let rs = rows(
        &e,
        "SELECT ts, count(*) FROM trades SAMPLE BY 1m ORDER BY ts",
    );
    assert_eq!(rs.len(), 4, "1m buckets: {rs:?}");
    // 1M is a calendar month bucket (one bucket here, all rows in
    // December 2026), never the minute bucketing it once silently
    // meant (that was the sql-gap-219 wrong-rows bug).
    let rs = rows(
        &e,
        "SELECT ts, count(*) FROM trades SAMPLE BY 1M ORDER BY ts",
    );
    assert_eq!(rs.len(), 1, "1M month buckets: {rs:?}");
    assert_eq!(rs[0][0].as_deref(), Some("2026-12-01 00:00:00"));
    assert_eq!(rs[0][1].as_deref(), Some("4"));
    // The spaced form stays refused, as in the reference dialect.
    assert!(e
        .execute("SELECT ts, count(*) FROM trades SAMPLE BY 1 M ORDER BY ts")
        .is_err());
}

#[test]
fn timestamp_floor_compact_spellings() {
    let e = engine();
    let rs = rows(
        &e,
        "SELECT timestamp_floor('1h', ts) AS b, count(*) AS n FROM trades GROUP BY b ORDER BY b",
    );
    assert_eq!(rs.len(), 3, "1h floors: {rs:?}");
    assert_eq!(rs[0][1].as_deref(), Some("2"));
    assert_eq!(rs[1][1].as_deref(), Some("1"));
    let rs = rows(
        &e,
        "SELECT timestamp_floor('30m', ts) AS b, count(*) AS n FROM trades GROUP BY b ORDER BY b",
    );
    assert_eq!(rs.len(), 3, "30m floors: {rs:?}");
    // Verbose spelling keeps working through the shared parser.
    let rs = rows(
        &e,
        "SELECT timestamp_floor('1 hour', ts) FROM trades ORDER BY ts LIMIT 1",
    );
    assert_eq!(rs[0][0].as_deref(), Some("2026-12-11 09:00:00"));
    // NULL in -> NULL out.
    let rs = rows(
        &e,
        "SELECT timestamp_floor('1h', NULL::timestamp) FROM trades LIMIT 1",
    );
    assert_eq!(rs[0][0], None);
}

#[test]
fn timestamp_floor_refuses_calendar_units() {
    let e = engine();
    for unit in ["1M", "1y", "1 month"] {
        let sql = format!("SELECT timestamp_floor('{unit}', ts) FROM trades LIMIT 1");
        assert!(
            e.execute(&sql).is_err(),
            "{sql} must be refused (no fixed ns width)"
        );
    }
}
