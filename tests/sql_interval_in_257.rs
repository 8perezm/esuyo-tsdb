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
    e.execute("CREATE TABLE txt (ts TIMESTAMP, sym SYMBOL, note TEXT, in_col TEXT)")
        .expect("create txt");
    e.execute(
        "INSERT INTO txt VALUES \
         ('2026-12-11 00:00:00','2026-12-11','ts IN ''2026-12-11''','2026-12-11'),\
         ('2026-12-11 12:00:00','2026-12-11 00:00:00','IN ''2026-12-11''','2026-12-11 00:00:00'),\
         ('2026-12-12 00:00:00','AAPL','plain','AAPL'),\
         ('2026-12-13 00:00:00','2026-12-12','2026-12-11','2026-12-12')",
    )
    .expect("insert txt");
    e.execute("CREATE TABLE tztt (ts TIMESTAMP, at TIMESTAMPTZ, v LONG)")
        .expect("create tztt");
    e.execute(
        "INSERT INTO tztt VALUES \
         ('2026-12-11 00:00:00', TIMESTAMPTZ '2026-12-11 00:00:00+00', 1),\
         ('2026-12-11 01:00:00', TIMESTAMPTZ '2026-12-11 09:00:00+00', 2),\
         ('2026-12-12 00:00:00', TIMESTAMPTZ '2026-12-12 00:00:00+00', 3)",
    )
    .expect("insert tztt");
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
fn date_lhs_partial_interval_in_284() {
    // Issue #284: a DATE-typed left side (`ts::date`, or a DATE column)
    // must lower partial/duration interval literals to the same
    // half-open range as a TIMESTAMP left side, instead of falling
    // through to date equality and refusing '2026-12' / '2026' /
    // '2026-12-11;1d' with 22007.
    let e = engine();
    // Fixture: 9 rows in Dec 2026, 10 in calendar 2026 (incl. 30 Nov),
    // 6 on 2026-12-11 (probed against reference engine B).
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts::date IN '2026-12'"
        ),
        9
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts::date IN '2026'"
        ),
        10
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts::date IN '2026-12-11;1d'"
        ),
        6
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts::date IN '2026-12-11;2d'"
        ),
        7
    );
    // A one-day-wide range on a DATE left side is equality to that day.
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts::date IN '2026-12-11;24h'"
        ),
        6
    );
    // Partial-month start + duration widens the end exactly as on a
    // TIMESTAMP left side ('2026-12;1M' ends 2027-01-31, so the
    // 2027-01-01 row is inside).
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts::date IN '2026-12;1M'"
        ),
        10
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts::date NOT IN '2026-12'"
        ),
        10
    );
    // Zero-width and negative ranges are empty, not errors.
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts::date IN '2026-12-11;'"
        ),
        0
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts::date IN '2026-12-11;-1d'"
        ),
        0
    );
    // The DATE form matches the explicit half-open date range row for row.
    assert_eq!(
        rows(
            &e,
            "SELECT ts, sym, px FROM trades WHERE ts::date IN '2026-12' ORDER BY ts, sym"
        ),
        rows(
            &e,
            "SELECT ts, sym, px FROM trades WHERE ts::date >= DATE '2026-12-01' AND ts::date < DATE '2027-01-01' ORDER BY ts, sym"
        )
    );
    // A parenthesised single string operand is the same interval form
    // on a DATE left side; a multi-element list keeps ordinary IN
    // equality (unchanged result).
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts::date IN ('2026-12')"
        ),
        9
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts::date IN ('2026-12-11','2026-12-12')"
        ),
        7
    );
    // Junk and invalid dates still refuse on a DATE left side.
    for lit in ["AAPL", "2023-02-29", "2026-13"] {
        let sql = format!("SELECT count(*) AS n FROM trades WHERE ts::date IN '{lit}'");
        assert!(e.execute(&sql).is_err(), "{sql} must be refused");
    }
    // A DATE column (not just a cast) lowers the same way.
    e.execute("CREATE TABLE dcol (d DATE, v LONG)")
        .expect("create dcol");
    e.execute(
        "INSERT INTO dcol VALUES \
         ('2026-12-01',1),('2026-12-15',2),('2027-01-01',3),(NULL,4)",
    )
    .expect("insert dcol");
    assert_eq!(
        count(&e, "SELECT count(*) AS n FROM dcol WHERE d IN '2026-12'"),
        2
    );
    assert_eq!(
        count(&e, "SELECT count(*) AS n FROM dcol WHERE d IN '2026'"),
        2
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM dcol WHERE d NOT IN '2026-12'"
        ),
        1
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

#[test]
fn nontimestamp_in_is_equality_never_range() {
    // Review attack probes (issue #276): a date-like string on a
    // SYMBOL/TEXT column is plain equality, as reference engine B,
    // never a lexicographic range compare.
    let e = engine();
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM txt WHERE sym IN '2026-12-11'"
        ),
        1
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM txt WHERE note IN '2026-12-11'"
        ),
        1
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM txt WHERE in_col IN '2026-12-11'"
        ),
        1
    );
    assert_eq!(
        count(&e, "SELECT count(*) AS n FROM txt WHERE sym IN 'AAPL'"),
        1
    );
    assert_eq!(
        count(&e, "SELECT count(*) AS n FROM txt WHERE note IN 'plain'"),
        1
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM txt WHERE sym NOT IN '2026-12-11'"
        ),
        3
    );
    let rs = rows(
        &e,
        "SELECT sym FROM txt WHERE sym IN '2026-12-11' ORDER BY ts",
    );
    assert_eq!(rs.len(), 1, "{rs:?}");
    assert_eq!(rs[0][0].as_deref(), Some("2026-12-11"));
    // A numeric column still refuses a date string (coercion error),
    // it is never range-compared.
    assert!(e
        .execute("SELECT count(*) AS n FROM trades WHERE qty IN '2026-12-11'")
        .is_err());
}

#[test]
fn cast_and_parenthesised_after_in_are_exact_instants() {
    // Review attack (issue #276): `::timestamp` after the literal is
    // part of the operand, so this is equality to midnight (1 row),
    // not the whole-day interval (6 rows).
    let e = engine();
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11'::timestamp"
        ),
        1
    );
    // A parenthesised single string operand is the same interval
    // operand on a timestamp LHS (reference engine B, probed
    // differentially in round 2); a cast operand stays equality.
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN ('2026-12-11')"
        ),
        6
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN ('2026-12-11;1d')"
        ),
        6
    );
    // ...but on a SYMBOL LHS even the parenthesised single string
    // is plain equality (the lowering is type-aware, never textual).
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM txt WHERE sym IN ('2026-12-11')"
        ),
        1
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN ('2026-12-11'::timestamp)"
        ),
        1
    );
    // A pure-literal concatenation folds to the bare string (the
    // reference engine counts the whole day here).
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11' || ''"
        ),
        6
    );
}

#[test]
fn dollar_quoted_strings_and_position_untouched() {
    // Review attack probes (issue #275): dollar-quoted bodies are
    // opaque, and POSITION's IN separator (plain or parenthesised
    // LHS) keeps working exactly as on pristine main.
    let e = engine();
    let rs = rows(
        &e,
        "SELECT $$ WHERE ts IN '2026-12-11' $$ AS s FROM trades LIMIT 1",
    );
    assert_eq!(rs[0][0].as_deref(), Some(" WHERE ts IN '2026-12-11' "));
    let rs = rows(
        &e,
        "SELECT $tag$ts IN '2026-12-11'$tag$ AS s FROM trades LIMIT 1",
    );
    assert_eq!(rs[0][0].as_deref(), Some("ts IN '2026-12-11'"));
    let rs = rows(
        &e,
        "SELECT POSITION(('ll') IN 'hello') AS p FROM trades LIMIT 1",
    );
    assert_eq!(rs[0][0].as_deref(), Some("3"));
    let rs = rows(
        &e,
        "SELECT POSITION('2026-12-11' IN '2026-12-11 00:00:00') AS p FROM trades LIMIT 1",
    );
    assert_eq!(rs[0][0].as_deref(), Some("1"));
}

#[test]
fn interval_in_precedence_and_contexts() {
    // Review attack probes that held up in round 1 must keep their
    // results under the planner lowering: AND/OR precedence, CASE,
    // HAVING, JOIN ON, subqueries, IS TRUE / = false grouping.
    let e = engine();
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE sym = 'AAPL' OR ts NOT IN '2026-12-11' AND px > 5"
        ),
        17
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE sym = 'AAPL' OR ts IN '2026-12-11' AND px > 5"
        ),
        10
    );
    let rs = rows(
        &e,
        "SELECT CASE WHEN ts IN '2026-12-11' THEN 1 ELSE 0 END AS hit, count(*) AS n FROM trades GROUP BY 1 ORDER BY 1",
    );
    assert_eq!(rs.len(), 2, "{rs:?}");
    assert_eq!(rs[0][1].as_deref(), Some("13"));
    assert_eq!(rs[1][1].as_deref(), Some("6"));
    // HAVING over an aggregate timestamp: only MSFT's earliest
    // trade (09:45 on the 11th) is inside the day... its min is
    // 2026-12-11 09:45, inside; AAPL's min is 2026-11-30, outside.
    let rs = rows(
        &e,
        "SELECT sym, count(*) AS n FROM trades GROUP BY sym HAVING min(ts) IN '2026-12-11' ORDER BY sym",
    );
    assert_eq!(rs.len(), 1, "{rs:?}");
    assert_eq!(rs[0][0].as_deref(), Some("MSFT"));
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades t JOIN quotes q ON (t.sym = q.sym AND t.ts IN '2026-12-11')"
        ),
        16
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11' IS TRUE"
        ),
        6
    );
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11' = false"
        ),
        13
    );
    // Interval IN inside subqueries (ours accepts these shapes).
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades t WHERE EXISTS (SELECT 1 FROM quotes q WHERE q.ts IN '2026-12-11' AND q.sym = t.sym)"
        ),
        11
    );
    let rs = rows(
        &e,
        "SELECT (SELECT count(*) FROM trades WHERE ts IN '2026-12-11') AS c FROM trades LIMIT 1",
    );
    assert_eq!(rs[0][0].as_deref(), Some("6"));
    // BETWEEN applied to the boolean result is a type error on both
    // engines (reference engine B refuses it too).
    assert!(e
        .execute("SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11' BETWEEN '2026-01-01' AND '2027-01-01'")
        .is_err());
}

#[test]
fn interval_in_with_parameters() {
    use esuyo_tsdb::Value;
    let e = engine();
    // A parameter alongside the interval literal binds normally.
    match e.execute_params(
        "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11' AND sym = $1",
        &[Value::Text("AAPL".to_string())],
    ) {
        Ok(QueryResult::Rows(rs)) => {
            let text = rs.to_text_rows();
            assert_eq!(text[0][0].as_deref(), Some("4"));
        }
        other => panic!("expected rows, got {other:?}"),
    }
    // A bare parameter as the IN operand is a pre-existing parser
    // gap (reference engine B reads it as a whole-day range); it
    // must refuse cleanly, never silently range-compare.
    assert!(e
        .execute_params(
            "SELECT count(*) AS n FROM trades WHERE ts IN $1",
            &[Value::Text("2026-12-11".to_string())],
        )
        .is_err());
}

#[test]
fn interval_in_timestamptz_lowering() {
    // TIMESTAMPTZ (designated or not) lowers like TIMESTAMP.
    let e = engine();
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM tztt WHERE at IN '2026-12-11'"
        ),
        2
    );
    assert_eq!(
        rows(
            &e,
            "SELECT count(*) AS n FROM tztt WHERE at IN '2026-12-11'"
        ),
        rows(
            &e,
            "SELECT count(*) AS n FROM tztt WHERE at >= TIMESTAMPTZ '2026-12-11 00:00:00+00' AND at < TIMESTAMPTZ '2026-12-12 00:00:00+00'"
        )
    );
}

#[test]
fn interval_in_explain_analyze_scans_one_partition() {
    // EXPLAIN ANALYZE proof: the interval spelling scans exactly
    // one partition with the same row count as the explicit range.
    let e = engine();
    let analyze = |sql: &str| -> String {
        rows(&e, &format!("EXPLAIN ANALYZE {sql}"))
            .iter()
            .filter_map(|r| r[0].clone())
            .collect::<Vec<_>>()
            .join("\n")
    };
    let interval = analyze("SELECT ts, sym FROM trades WHERE ts IN '2026-12-11'");
    let range = analyze(
        "SELECT ts, sym FROM trades WHERE ts >= '2026-12-11 00:00:00' AND ts < '2026-12-12 00:00:00'",
    );
    for (label, text) in [("interval", &interval), ("range", &range)] {
        assert!(
            text.contains("Partitions scanned: 1"),
            "{label} must scan 1 partition:\n{text}"
        );
        assert!(
            text.contains("Rows scanned: 6"),
            "{label} must scan the 6 day rows:\n{text}"
        );
    }
}

#[test]
fn interval_in_compound_overflow_is_clean_error() {
    // #528: a compound duration literal far beyond the i128 range must
    // surface as a clean SQL error, never a panic or a wrapped range
    // that silently matches the wrong rows.
    let e = engine();
    let big = "9223372036854775807w".repeat(40_000);
    let sql = format!("SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11;{big}'");
    let err = e
        .execute(&sql)
        .expect_err("too-large compound duration must error");
    assert!(
        err.to_string().contains("too large"),
        "expected a too-large range error, got: {err}"
    );
    // The engine is unharmed afterwards.
    assert_eq!(
        count(
            &e,
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11;1d'"
        ),
        6
    );
}

#[test]
fn splice_bare_on_matches_qualified() {
    // The merged #255 SPLICE JOIN shares the multi-column
    // bare-column expansion with ASOF/LT (one code path).
    let e = engine();
    let bare = rows(
        &e,
        "SELECT t.sym, t.ts, q.px AS qpx FROM trades t SPLICE JOIN quotes q ON (sym) ORDER BY t.ts, t.sym, t.px",
    );
    let qualified = rows(
        &e,
        "SELECT t.sym, t.ts, q.px AS qpx FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym, t.px",
    );
    assert_eq!(bare, qualified);
    let bare2 = rows(
        &e,
        "SELECT t.sym, t.s2, t.ts, q.px AS qpx FROM trades t SPLICE JOIN quotes q ON (sym, s2) ORDER BY t.ts, t.sym, t.s2, t.px",
    );
    let qualified2 = rows(
        &e,
        "SELECT t.sym, t.s2, t.ts, q.px AS qpx FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym AND t.s2 = q.s2) ORDER BY t.ts, t.sym, t.s2, t.px",
    );
    assert_eq!(bare2, qualified2);
}

/// #662: date-only starts glued to a numeric offset (and the
/// neighbouring shapes) inside INTERVAL IN. The dialect range is
/// over UTC instants, so the start takes the timestamptz reading
/// (PG 18.7: `2026-12-11+05:30` = 2026-12-10 18:30 UTC) — accepted,
/// with the offset applied. Glued negative offsets, hour-only
/// starts, out-of-range offsets and offset+Z stay errors, as in PG.
#[test]
fn interval_in_date_only_attached_offset_662() {
    let e = engine();
    // Fixture rows on 2026-12-11: 00:00, 09:00, 09:00:30, 09:30,
    // 09:45, 10:00 (6 rows); none on 2026-12-10 evening.
    let cases: &[(&str, i64)] = &[
        // Day-precision range from the applied instant: [12-10 18:30, 12-11 18:30).
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11+05:30'",
            6,
        ),
        // [12-10 18:30, 19:30): empty. (Offset ignored would give
        // [00:00,01:00) and count the midnight row.)
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11+05:30;1h'",
            0,
        ),
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11+0530;1h'",
            0,
        ),
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11 +05:30;1h'",
            0,
        ),
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11+02;1h'",
            0,
        ),
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11Z;1h'",
            1,
        ),
        // Date+time starts: 09:30+01:00 = 08:30 UTC; [08:30,09:30)
        // holds the 09:00 and 09:00:30 rows.
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11T09:30:00+01:00;1h'",
            2,
        ),
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11T09:30+01:00;1h'",
            2,
        ),
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11 09:30:00+01:00;1h'",
            2,
        ),
        // No-offset controls.
        (
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11'",
            6,
        ),
        (
            // [09:30, 10:30): the 09:30, 09:45 and 10:00 rows.
            "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11T09:30:00;1h'",
            3,
        ),
    ];
    for (sql, want) in cases {
        assert_eq!(count(&e, sql), *want, "{sql}");
    }
    for bad in [
        "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11-05:30'",
        "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11+25:00'",
        "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11+05:30Z'",
        "SELECT count(*) AS n FROM trades WHERE ts IN '2026-12-11T09+01:00;1h'",
    ] {
        assert!(e.execute(bad).is_err(), "expected error: {bad}");
    }
}
