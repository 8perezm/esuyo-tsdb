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

use esuyo_tsdb::{Engine, QueryResult, Value};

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
fn bucket_functions_accept_compact_spellings_261() {
    // Issue #261: xbar/bar/time_bucket must accept exactly the compact
    // spellings timestamp_floor accepts ('1h', '30m', '500ms', '7d',
    // '1w', 'w', ...), with results identical to the verbose form and
    // to timestamp_floor — in the plain projection, GROUP BY, the
    // sym-bucket rewrite shape, column-valued and $1 intervals.
    let e = engine();
    let spellings = [
        ("1h", "1 hour"),
        ("30m", "30 minutes"),
        ("1s", "1 second"),
        ("500ms", "500 milliseconds"),
        ("1d", "1 day"),
        ("7d", "7 days"),
        ("1w", "1 week"),
        ("w", "1 week"),
        ("2w", "2 weeks"),
    ];
    for (compact, verbose) in spellings {
        for f in ["xbar", "bar", "time_bucket"] {
            let plain_c = rows(
                &e,
                &format!("SELECT {f}('{compact}', ts) FROM trades ORDER BY ts"),
            );
            let plain_v = rows(
                &e,
                &format!("SELECT {f}('{verbose}', ts) FROM trades ORDER BY ts"),
            );
            assert_eq!(plain_c, plain_v, "{f}('{compact}') plain vs verbose");
            let floor_c = rows(
                &e,
                &format!("SELECT timestamp_floor('{compact}', ts) FROM trades ORDER BY ts"),
            );
            assert_eq!(
                plain_c, floor_c,
                "{f}('{compact}') plain vs timestamp_floor"
            );
            let group_c = rows(
                &e,
                &format!(
                    "SELECT {f}('{compact}', ts) AS b, count(*) AS n FROM trades GROUP BY b ORDER BY b"
                ),
            );
            let group_v = rows(
                &e,
                &format!(
                    "SELECT {f}('{verbose}', ts) AS b, count(*) AS n FROM trades GROUP BY b ORDER BY b"
                ),
            );
            assert_eq!(group_c, group_v, "{f}('{compact}') GROUP BY vs verbose");
            let total: i64 = group_c
                .iter()
                .map(|r| r[1].as_deref().unwrap().parse::<i64>().unwrap())
                .sum();
            assert_eq!(
                total, 4,
                "{f}('{compact}') bucket counts must cover all rows"
            );
        }
    }
    // The sym-bucket rewrite shape (GROUP BY sym, bucket) takes the
    // compact spellings too and matches the verbose form row for row.
    for f in ["xbar", "time_bucket"] {
        let compact = rows(
            &e,
            &format!(
                "SELECT sym, {f}('1h', ts) AS b, count(*) AS n FROM trades GROUP BY sym, b ORDER BY b, sym"
            ),
        );
        let verbose = rows(
            &e,
            &format!(
                "SELECT sym, {f}('1 hour', ts) AS b, count(*) AS n FROM trades GROUP BY sym, b ORDER BY b, sym"
            ),
        );
        assert_eq!(compact, verbose, "{f}('1h') sym-group vs verbose");
        // Week-spelled compact forms keep the ISO-Monday week rule in
        // the grouped shape (the rewrite must not epoch-floor them).
        let compact_w = rows(
            &e,
            &format!(
                "SELECT sym, {f}('1w', ts) AS b, count(*) AS n FROM trades GROUP BY sym, b ORDER BY b, sym"
            ),
        );
        let verbose_w = rows(
            &e,
            &format!(
                "SELECT sym, {f}('1 week', ts) AS b, count(*) AS n FROM trades GROUP BY sym, b ORDER BY b, sym"
            ),
        );
        assert_eq!(compact_w, verbose_w, "{f}('1w') sym-group vs verbose");
        assert_eq!(
            compact_w[0][1].as_deref(),
            Some("2026-12-07 00:00:00"),
            "{f}('1w') must floor Friday 2026-12-11 to Monday 2026-12-07: {compact_w:?}"
        );
    }
    // Column-valued and $1-parameter compact intervals agree with the
    // constant form.
    e.execute("CREATE TABLE ivt (ts TIMESTAMP, iv TEXT)")
        .expect("create ivt");
    e.execute(
        "INSERT INTO ivt VALUES \
         ('2026-12-11 09:30:00','1h'),('2026-12-11 10:05:00','1h')",
    )
    .expect("insert ivt");
    let const_rs = rows(&e, "SELECT xbar('1h', ts) FROM ivt ORDER BY ts");
    let col_rs = rows(&e, "SELECT xbar(iv, ts) FROM ivt ORDER BY ts");
    assert_eq!(col_rs, const_rs, "xbar column interval disagrees");
    match e.execute_params(
        "SELECT xbar($1, ts) FROM ivt ORDER BY ts",
        &[Value::Text("1h".into())],
    ) {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(rs.to_text_rows(), const_rs, "xbar $1 interval disagrees")
        }
        other => panic!("xbar $1: {other:?}"),
    }
    // NULL handling is unchanged: compact interval + NULL timestamp.
    let rs = rows(
        &e,
        "SELECT xbar('1h', NULL::timestamp), time_bucket('1h', NULL::timestamp) FROM trades LIMIT 1",
    );
    assert_eq!(rs.len(), 1, "{rs:?}");
    assert!(
        rs[0].iter().all(Option::is_none),
        "NULL ts must stay NULL: {rs:?}"
    );
    // Spellings timestamp_floor refuses stay refused everywhere:
    // calendar units (no fixed ns width), junk, compound compact
    // forms and the empty string.
    for f in ["xbar", "bar", "time_bucket"] {
        for unit in ["1M", "1y", "junk", "1h30m", ""] {
            let sql = format!("SELECT {f}('{unit}', ts) FROM trades LIMIT 1");
            assert!(e.execute(&sql).is_err(), "{sql} must be refused");
        }
    }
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
