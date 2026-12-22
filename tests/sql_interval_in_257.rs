//! Issues #257 / #259: the reference-dialect interval-literal filter
//! `WHERE ts IN '<date>[;<interval>]'` and the bare-column
//! `ASOF JOIN ... ON (col[, ...])` form.
//!
//! The interval literal expands to the half-open range on the
//! left-hand expression, so its results (and plan shape) must match
//! the explicit `>= lo AND < hi` spelling exactly. The bare ASOF
//! form must match the qualified-equality form row for row.

use esuyo_tsdb::{Engine, QueryResult};

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn count(engine: &Engine, sql: &str) -> i64 {
    let rs = rows(engine, sql);
    assert_eq!(rs.len(), 1, "{sql}: {rs:?}");
    rs[0][0]
        .as_deref()
        .unwrap_or_else(|| panic!("null count for {sql}"))
        .parse()
        .unwrap_or_else(|_| panic!("non-numeric count for {sql}: {:?}", rs[0][0]))
}

fn engine() -> Engine {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, s2 SYMBOL, px DOUBLE, qty LONG)")
        .expect("create trades");
    e.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, s2 SYMBOL, px DOUBLE)")
        .expect("create quotes");
    e.execute(
        "INSERT INTO trades VALUES \
         ('2026-11-30 23:59:00','AAPL','X',1.0,1),\
         ('2026-12-01 00:00:00','AAPL','X',2.0,1),\
         ('2026-12-11 00:00:00','AAPL','X',3.0,1),\
         ('2026-12-11 09:00:00','AAPL','X',4.0,1),\
         ('2026-12-11 09:00:30','AAPL','Y',5.0,1),\
         ('2026-12-11 09:30:00','AAPL','Y',6.0,1),\
         ('2026-12-11 09:45:00','MSFT','X',7.0,1),\
         ('2026-12-11 10:00:00','MSFT','X',8.0,1),\
         ('2026-12-12 00:00:00','AAPL','X',9.0,1),\
         ('2026-12-25 12:00:00','MSFT','X',10.0,1),\
         ('2027-01-01 00:00:00','AAPL','X',11.0,1),\
         ('2024-02-28 12:00:00','LEAP','X',12.0,1),\
         ('2024-02-29 00:00:00','LEAP','X',13.0,1),\
         ('2024-02-29 12:00:00','LEAP','X',14.0,1),\
         ('2024-03-01 00:00:00','LEAP','X',15.0,1),\
         ('2024-03-10 06:30:00','DST','X',16.0,1),\
         ('2024-03-10 07:30:00','DST','X',17.0,1),\
         ('2024-11-03 05:30:00','DST','X',18.0,1),\
         ('2024-11-03 06:30:00','DST','X',19.0,1)",
    )
    .expect("insert trades");
    e.execute(
        "INSERT INTO quotes VALUES \
         ('2026-12-11 09:29:00','AAPL','X',99.0),\
         ('2026-12-11 09:31:00','AAPL','Y',101.5),\
         ('2026-12-11 10:00:00','AAPL','X',109.0),\
         ('2026-12-11 09:30:00','MSFT','X',199.0),\
         ('2026-12-11 09:50:00','MSFT','X',215.0)",
    )
    .expect("insert quotes");
    e
}

#[test]
fn interval_in_matches_explicit_range() {
    let e = engine();
    // (interval literal, lo, hi) — results must be identical, row for row.
    let cases = [
        (
            "SELECT ts, sym, px FROM trades WHERE ts IN '2026-12-11' ORDER BY ts, sym",
            "SELECT ts, sym, px FROM trades WHERE ts >= '2026-12-11 00:00:00' AND ts < '2026-12-12 00:00:00' ORDER BY ts, sym",
        ),
        (
            "SELECT ts, sym, px FROM trades WHERE ts IN '2026-12-11;1d' ORDER BY ts, sym",
            "SELECT ts, sym, px FROM trades WHERE ts >= '2026-12-11 00:00:00' AND ts < '2026-12-12 00:00:00' ORDER BY ts, sym",
        ),
        (
            "SELECT ts, sym, px FROM trades WHERE ts IN '2026-12-11;2d' ORDER BY ts, sym",
            "SELECT ts, sym, px FROM trades WHERE ts >= '2026-12-11 00:00:00' AND ts < '2026-12-13 00:00:00' ORDER BY ts, sym",
        ),
        (
            "SELECT ts, sym, px FROM trades WHERE ts IN '2026-12' ORDER BY ts, sym",
            "SELECT ts, sym, px FROM trades WHERE ts >= '2026-12-01 00:00:00' AND ts < '2027-01-01 00:00:00' ORDER BY ts, sym",
        ),
        (
            // Partial-month start + duration: reference engine B widens
            // the end by the precision unit minus a day (probed), so
            // '2026-12;1M' ends 2027-01-31, not 2027-01-01.
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12;1M'",
            "SELECT count(*) AS n FROM trades WHERE ts >= '2026-12-01 00:00:00' AND ts < '2027-01-31 00:00:00'",
        ),
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026'",
            "SELECT count(*) AS n FROM trades WHERE ts >= '2026-01-01 00:00:00' AND ts < '2027-01-01 00:00:00'",
        ),
        (
            "SELECT ts, sym, px FROM trades WHERE ts IN '2026-12-11T09:00:00;1h' ORDER BY ts, sym",
            "SELECT ts, sym, px FROM trades WHERE ts >= '2026-12-11 09:00:00' AND ts < '2026-12-11 10:00:00' ORDER BY ts, sym",
        ),
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11T09:00:00;1h30m'",
            "SELECT count(*) AS n FROM trades WHERE ts >= '2026-12-11 09:00:00' AND ts < '2026-12-11 10:30:00'",
        ),
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11;1M'",
            "SELECT count(*) AS n FROM trades WHERE ts >= '2026-12-11 00:00:00' AND ts < '2027-01-11 00:00:00'",
        ),
        (
            "SELECT count(*) AS n FROM trades WHERE ts NOT IN '2026-12-11'",
            "SELECT count(*) AS n FROM trades WHERE ts < '2026-12-11 00:00:00' OR ts >= '2026-12-12 00:00:00'",
        ),
    ];
    for (interval_sql, range_sql) in cases {
        assert_eq!(
            rows(&e, interval_sql),
            rows(&e, range_sql),
            "interval form must match explicit range:\n{interval_sql}\nvs\n{range_sql}"
        );
    }
    // The harness probes from #257, on this data: day = 6, 1d = 6, and
    // '2026-12;1M' = 10 (the 2027-01-01 row sits inside B's widened end).
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11'"
        ),
        6
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11;1d'"
        ),
        6
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12;1M'"
        ),
        10
    );
}

#[test]
fn interval_in_precision_and_edges() {
    let e = engine();
    // Datetime to the second is an exact-instant range (09:00:30 excluded).
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11 09:00:00'"
        ),
        1
    );
    // Minute precision is one minute wide (09:00:00 and 09:00:30 inside).
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11T09:00'"
        ),
        2
    );
    // Leap day 2024-02-29 is a whole day; 28 Feb and 1 Mar are excluded.
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2024-02-29'"
        ),
        2
    );
    // Calendar month from 31 Jan clamps to 29 Feb (2024 is a leap year):
    // [2024-01-31, 2024-02-29) holds only the 28 Feb row.
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2024-01-31;1M'"
        ),
        1
    );
    // DST dates are plain UTC days here: both 2024-03-10 rows are inside.
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2024-03-10'"
        ),
        2
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2024-11-03'"
        ),
        2
    );
    // Zero-width and negative ranges are empty, not errors.
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11;0d'"
        ),
        0
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11;-1d'"
        ),
        0
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11;'"
        ),
        0
    );
    // Numeric offset in the start is honoured (09:00+01:00 = 08:00 UTC).
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11T09:00:00+01:00;1h'"
        ),
        0
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11T10:00:00+01:00;1h'"
        ),
        4
    );
    // Qualified and cast left-hand sides work.
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades t WHERE t.ts IN '2026-12-11;1d'"
        ),
        6
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts::date IN '2026-12-11'"
        ),
        6
    );
}

#[test]
fn interval_in_refusals() {
    let e = engine();
    for lit in [
        "2026-13-01",
        "2026-02-30",
        "2023-02-29",
        "2026-12-11;500ms",
        "2026-12-11;1us",
        "2026-12-11;1min",
        "2026-12-11;1D",
        "2026-12-11;1d;3",
        "2026-12-11;1 day",
        "not-a-date",
    ] {
        let sql = format!("SELECT count(*) AS n FROM trades WHERE ts IN '{lit}'");
        assert!(e.execute(&sql).is_err(), "{sql} must be refused");
    }
    // The error names the problem instead of a bare parse failure.
    let err = e
        .execute("SELECT count(*) AS n FROM trades WHERE ts IN '2023-02-29'")
        .expect_err("invalid leap date must error");
    assert!(err.to_string().contains("Invalid date"), "{err}");
    // A non-timestamp column compared with the range is a type error,
    // not a silent string comparison.
    assert!(e
        .execute("SELECT count(*) AS n FROM trades WHERE qty IN '2026-12-11'")
        .is_err());
}

#[test]
fn interval_in_composes_with_sample_and_latest() {
    let e = engine();
    // SAMPLE BY over the interval day: 3 hourly buckets hold the 6 rows.
    let rs = rows(
        &e,
        "SELECT ts, count(*) AS n FROM trades WHERE ts IN '2026-12-11' SAMPLE BY 1h ORDER BY ts",
    );
    let total: i64 = rs
        .iter()
        .map(|r| r[1].as_deref().unwrap_or("0").parse::<i64>().unwrap())
        .sum();
    assert_eq!(total, 6, "sample buckets over interval day: {rs:?}");
    // LATEST ON filtered by the interval literal.
    let rs = rows(
        &e,
        "SELECT sym, px FROM trades WHERE ts IN '2026-12-11' LATEST ON ts PARTITION BY sym ORDER BY sym",
    );
    assert_eq!(rs.len(), 2, "{rs:?}");
    assert_eq!(rs[0][1].as_deref(), Some("6")); // AAPL 09:30 row
    assert_eq!(rs[1][1].as_deref(), Some("8")); // MSFT 10:00 row
}

#[test]
fn position_in_separator_untouched() {
    let e = engine();
    // POSITION's IN is a separator, not an interval predicate (found
    // by the full suite, tests/sql_suite.rs functions2).
    let rs = rows(
        &e,
        "SELECT POSITION('ll' IN 'hello') AS p FROM trades LIMIT 1",
    );
    assert_eq!(rs[0][0].as_deref(), Some("3"));
}

#[test]
fn interval_in_plan_matches_range_plan() {
    let e = engine();
    let explain = |sql: &str| -> String {
        rows(&e, &format!("EXPLAIN {sql}"))
            .iter()
            .filter_map(|r| r[0].clone())
            .collect::<Vec<_>>()
            .join("\n")
    };
    let interval_plan = explain("SELECT ts, sym FROM trades WHERE ts IN '2026-12-11;1d'");
    let range_plan = explain(
        "SELECT ts, sym FROM trades WHERE ts >= '2026-12-11 00:00:00' AND ts < '2026-12-12 00:00:00'",
    );
    assert_eq!(
        interval_plan, range_plan,
        "interval form must plan identically to the explicit range"
    );
}

#[test]
fn asof_bare_column_matches_qualified() {
    let e = engine();
    let bare = "SELECT t.sym, t.ts, q.px AS qpx FROM trades t ASOF JOIN quotes q ON (sym) ORDER BY t.ts, t.sym, t.px";
    let qualified = "SELECT t.sym, t.ts, q.px AS qpx FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym, t.px";
    assert_eq!(rows(&e, bare), rows(&e, qualified));
    // Paren-less bare form.
    let bare_noparens = "SELECT t.sym, t.ts, q.px AS qpx FROM trades t ASOF JOIN quotes q ON sym ORDER BY t.ts, t.sym, t.px";
    assert_eq!(rows(&e, bare_noparens), rows(&e, qualified));
    // Quoted and upper-case spellings.
    let bare_quoted = "SELECT t.sym, t.ts, q.px AS qpx FROM trades t ASOF JOIN quotes q ON (\"sym\") ORDER BY t.ts, t.sym, t.px";
    assert_eq!(rows(&e, bare_quoted), rows(&e, qualified));
    let bare_upper = "SELECT t.sym, t.ts, q.px AS qpx FROM trades t ASOF JOIN quotes q ON (SYM) ORDER BY t.ts, t.sym, t.px";
    assert_eq!(rows(&e, bare_upper), rows(&e, qualified));
    // LT JOIN bare form equals its qualified form.
    let lt_bare = "SELECT t.sym, t.ts, q.px AS qpx FROM trades t LT JOIN quotes q ON (sym) ORDER BY t.ts, t.sym, t.px";
    let lt_qualified = "SELECT t.sym, t.ts, q.px AS qpx FROM trades t LT JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym, t.px";
    assert_eq!(rows(&e, lt_bare), rows(&e, lt_qualified));
    // Tolerance composes with the bare form.
    let tol_bare = "SELECT t.sym, t.ts, q.px AS qpx FROM trades t ASOF JOIN quotes q ON (sym) TOLERANCE 1h ORDER BY t.ts, t.sym, t.px";
    let tol_qualified = "SELECT t.sym, t.ts, q.px AS qpx FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 1h ORDER BY t.ts, t.sym, t.px";
    assert_eq!(rows(&e, tol_bare), rows(&e, tol_qualified));
}

#[test]
fn asof_bare_two_columns_and_errors() {
    let e = engine();
    // Two bare keys: equality on sym AND s2 (the AAPL/Y 09:30 trade must
    // not match the AAPL/X 09:29 quote).
    let bare = rows(
        &e,
        "SELECT t.sym, t.s2, t.ts, q.px AS qpx FROM trades t ASOF JOIN quotes q ON (sym, s2) WHERE t.ts IN '2026-12-11;1d' ORDER BY t.ts, t.sym, t.s2",
    );
    let qualified = rows(
        &e,
        "SELECT t.sym, t.s2, t.ts, q.px AS qpx FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym AND t.s2 = q.s2) WHERE t.ts IN '2026-12-11;1d' ORDER BY t.ts, t.sym, t.s2",
    );
    assert_eq!(bare, qualified);
    // The AAPL/Y trade at 09:30 has no earlier AAPL/Y quote (09:31 is later).
    let aapl_y = bare
        .iter()
        .find(|r| {
            r[0].as_deref() == Some("AAPL")
                && r[1].as_deref() == Some("Y")
                && r[2].as_deref() == Some("2026-12-11 09:30:00")
        })
        .expect("AAPL/Y 09:30 row present");
    assert_eq!(
        aapl_y[3], None,
        "no AAPL/Y quote at or before 09:30: {bare:?}"
    );
    // Missing on both sides.
    let err = e
        .execute("SELECT count(*) AS n FROM trades t ASOF JOIN quotes q ON (nosuchcol)")
        .expect_err("unknown bare column must error");
    assert!(err.to_string().contains("nosuchcol"), "{err}");
    // Present on the left only (qty exists on trades, not quotes).
    assert!(e
        .execute("SELECT count(*) AS n FROM trades t ASOF JOIN quotes q ON (qty)")
        .is_err());
    // A duplicate bare key is harmless (matches the reference engine).
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades t ASOF JOIN quotes q ON (sym, sym)"
        ),
        count(
            &e,
            "SELECT count(*) AS n FROM trades t ASOF JOIN quotes q ON (sym)"
        )
    );
}
