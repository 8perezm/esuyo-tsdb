//! New SQL query shapes: aggregate `FILTER (WHERE ...)`, `DISTINCT
//! ON`, `QUALIFY`, `INTERSECT`/`EXCEPT`, `RIGHT`/`FULL OUTER` and
//! `NATURAL` joins, `GROUP BY ROLLUP/CUBE/GROUPING SETS` (+
//! `GROUPING()`), and `EXPLAIN [ANALYZE]`.
//!
//! Expected values were computed independently (Python
//! cross-check) from the seed rows below, not from the engine:
//!
//! ```text
//! AAPL 10:00 px=10 qty=100 up=t
//! AAPL 10:01 px=20 qty=50  up=f
//! MSFT 10:02 px=30 qty=200 up=t
//! MSFT 09:00(d2) px=40 qty=NULL up=t
//! AAPL 09:01(d2) px=NULL qty=10 up=f
//! GOOG 09:02(d2) px=50 qty=25 up=t
//! ```

use esuyo_tsdb::{Engine, QueryResult, SqlType, Value};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

fn row(cells: &[Option<String>]) -> Vec<Option<String>> {
    cells.to_vec()
}

/// Run `f` against a fresh in-memory engine and a fresh on-disk one.
fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    f(&engine);
}

fn seed(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, up BOOLEAN)",
    );
    ok(
        engine,
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:00', 'AAPL', 10.0, 100, true), \
         ('2026-12-11 10:01:00', 'AAPL', 20.0, 50, false), \
         ('2026-12-11 10:02:00', 'MSFT', 30.0, 200, true), \
         ('2026-12-12 09:00:00', 'MSFT', 40.0, NULL, true), \
         ('2026-12-12 09:01:00', 'AAPL', NULL, 10, false), \
         ('2026-12-12 09:02:00', 'GOOG', 50.0, 25, true)",
    );
    ok(engine, "CREATE TABLE quotes (sym SYMBOL, bid DOUBLE)");
    ok(
        engine,
        "INSERT INTO quotes VALUES ('AAPL', 9.0), ('MSFT', 29.0), ('IBM', 5.0)",
    );
}

// ---------------------------------------------------------------------------
// Aggregate FILTER
// ---------------------------------------------------------------------------

#[test]
fn filter_plain_aggregate() {
    both_backends(|engine| {
        seed(engine);
        // count(up)=4; sum(qty|up)=100+200+25=325 (NULL qty skipped);
        // sum(qty|AAPL)=160; count(px|qty>60)=2 (NULL qty row excluded
        // by three-valued logic).
        assert_eq!(
            text_rows(
                engine,
                "SELECT count(*) FILTER (WHERE up), \
                        sum(qty) FILTER (WHERE up), \
                        sum(qty) FILTER (WHERE sym = 'AAPL'), \
                        count(px) FILTER (WHERE qty > 60) \
                 FROM trades"
            ),
            vec![row(&[some("4"), some("325"), some("160"), some("2")])]
        );
        // No passing rows: sum is NULL, count is 0.
        let none = None;
        assert_eq!(
            text_rows(
                engine,
                "SELECT sum(qty) FILTER (WHERE false), count(*) FILTER (WHERE false) FROM trades"
            ),
            vec![row(&[none, some("0")])]
        );
        // Empty input behaves the same.
        assert_eq!(
            text_rows(
                engine,
                "SELECT count(*) FILTER (WHERE up), sum(qty) FILTER (WHERE up) \
                 FROM trades WHERE sym = 'ZZZZ'"
            ),
            vec![row(&[some("0"), None])]
        );
    });
}

#[test]
fn filter_grouped_and_errors() {
    both_backends(|engine| {
        seed(engine);
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, count(*) FILTER (WHERE up) AS c, \
                        sum(px) FILTER (WHERE NOT up) AS s \
                 FROM trades GROUP BY sym ORDER BY sym"
            ),
            vec![
                row(&[some("AAPL"), some("1"), some("20")]),
                row(&[some("GOOG"), some("1"), None]),
                row(&[some("MSFT"), some("2"), None]),
            ]
        );
        // Non-boolean FILTER is a type error.
        let err = engine
            .execute("SELECT sum(qty) FILTER (WHERE qty) FROM trades")
            .expect_err("non-boolean FILTER must error");
        assert!(err.to_string().contains("boolean"), "got: {err}");
        // FILTER on a non-aggregate is an error, never silently ignored.
        assert!(engine
            .execute("SELECT abs(qty) FILTER (WHERE up) FROM trades")
            .is_err());
        // array_agg keeps genuine NULLs, so FILTER is supported: only
        // rows where `up` is true contribute (px 10, 30, 40, 50).
        assert_eq!(
            text_rows(engine, "SELECT array_agg(px) FILTER (WHERE up) FROM trades"),
            vec![row(&[some("{10,30,40,50}")])]
        );
    });
}

#[test]
fn filter_window_and_sample_by() {
    both_backends(|engine| {
        seed(engine);
        // Running sum of px over up-rows only: 10,10,40,80,80,130.
        let rows = text_rows(
            engine,
            "SELECT sum(px) FILTER (WHERE up) OVER \
              (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s \
             FROM trades ORDER BY ts",
        );
        let got: Vec<Option<String>> = rows.into_iter().map(|r| r[0].clone()).collect();
        assert_eq!(
            got,
            vec![
                some("10"),
                some("10"),
                some("40"),
                some("80"),
                some("80"),
                some("130")
            ]
        );
        // SAMPLE BY buckets: 12-11 up-qty = 100+200 = 300; 12-12 = 25.
        assert_eq!(
            text_rows(
                engine,
                "SELECT ts, sum(qty) FILTER (WHERE up) AS s FROM trades SAMPLE BY 1d ORDER BY ts"
            ),
            vec![
                row(&[some("2026-12-11 00:00:00.000000"), some("300")]),
                row(&[some("2026-12-12 00:00:00.000000"), some("25")]),
            ]
        );
    });
}

#[test]
fn filter_with_params_and_prepare_types() {
    both_backends(|engine| {
        seed(engine);
        match engine
            .execute_params(
                "SELECT sum(qty) FILTER (WHERE up) FROM trades WHERE sym = $1",
                &[Value::Text("AAPL".to_string())],
            )
            .expect("params filter")
        {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.to_text_rows(), vec![row(&[some("100")])]);
                // SUM over LONG reports the engine's numeric type.
                assert!(
                    matches!(rs.column_types[0], SqlType::Numeric(_)),
                    "sum type: {:?}",
                    rs.column_types[0]
                );
            }
            other => panic!("expected rows, got {other:?}"),
        }
        let prepared = engine
            .prepare("SELECT count(*) FILTER (WHERE up), sum(px) FILTER (WHERE up) FROM trades")
            .expect("prepare filter");
        assert_eq!(prepared.result_columns[0].ty, SqlType::Long);
        assert_eq!(prepared.result_columns[1].ty, SqlType::Float);
    });
}

// ---------------------------------------------------------------------------
// DISTINCT ON
// ---------------------------------------------------------------------------

#[test]
fn distinct_on_picks_first_per_group_in_order() {
    both_backends(|engine| {
        seed(engine);
        assert_eq!(
            text_rows(
                engine,
                "SELECT DISTINCT ON (sym) sym, px, ts FROM trades \
                 ORDER BY sym, px DESC NULLS LAST"
            ),
            vec![
                row(&[some("AAPL"), some("20"), some("2026-12-11 10:01:00.000000")]),
                row(&[some("GOOG"), some("50"), some("2026-12-12 09:02:00.000000")]),
                row(&[some("MSFT"), some("40"), some("2026-12-12 09:00:00.000000")]),
            ]
        );
        // LIMIT applies after the distinct-on pick.
        let rows = text_rows(
            engine,
            "SELECT DISTINCT ON (sym) sym FROM trades ORDER BY sym LIMIT 2",
        );
        assert_eq!(rows, vec![row(&[some("AAPL")]), row(&[some("GOOG")])]);
        // DISTINCT ON keys must match the leftmost ORDER BY keys.
        let err = engine
            .execute("SELECT DISTINCT ON (sym) sym, px FROM trades ORDER BY px")
            .expect_err("mismatched DISTINCT ON order must error");
        assert!(err.to_string().contains("DISTINCT ON"), "got: {err}");
        // Grouped DISTINCT ON is refused (wrap in a derived table).
        assert!(engine
            .execute(
                "SELECT DISTINCT ON (sym) sym, count(*) FROM trades \
                     GROUP BY sym ORDER BY sym"
            )
            .is_err());
    });
}

// ---------------------------------------------------------------------------
// QUALIFY
// ---------------------------------------------------------------------------

#[test]
fn qualify_window_and_aggregate_conditions() {
    both_backends(|engine| {
        seed(engine);
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, px, row_number() OVER \
                  (PARTITION BY sym ORDER BY px DESC NULLS LAST) AS rn \
                 FROM trades QUALIFY rn = 1 ORDER BY sym"
            ),
            vec![
                row(&[some("AAPL"), some("20"), some("1")]),
                row(&[some("GOOG"), some("50"), some("1")]),
                row(&[some("MSFT"), some("40"), some("1")]),
            ]
        );
        // Aggregate condition in QUALIFY (after GROUP BY/HAVING phase).
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, count(*) AS c FROM trades GROUP BY sym \
                 QUALIFY count(*) > 1 ORDER BY sym"
            ),
            vec![
                row(&[some("AAPL"), some("3")]),
                row(&[some("MSFT"), some("2")])
            ]
        );
        // QUALIFY must be boolean.
        assert!(engine
            .execute("SELECT sym FROM trades QUALIFY qty")
            .is_err());
        // QUALIFY + SAMPLE BY is refused.
        assert!(engine
            .execute("SELECT ts, count(*) FROM trades SAMPLE BY 1d QUALIFY count(*) > 0")
            .is_err());
    });
}

// ---------------------------------------------------------------------------
// INTERSECT / EXCEPT
// ---------------------------------------------------------------------------

#[test]
fn set_operations_intersect_except() {
    both_backends(|engine| {
        seed(engine);
        // DISTINCT forms (default).
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym FROM trades INTERSECT SELECT sym FROM trades ORDER BY sym"
            ),
            vec![
                row(&[some("AAPL")]),
                row(&[some("GOOG")]),
                row(&[some("MSFT")]),
            ]
        );
        // Left: AAPL x3, MSFT x2, GOOG x1. Right (day 1): AAPL x2, MSFT x1.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym FROM trades \
                 INTERSECT ALL \
                 SELECT sym FROM trades WHERE ts < '2026-12-12' ORDER BY sym"
            ),
            vec![
                row(&[some("AAPL")]),
                row(&[some("AAPL")]),
                row(&[some("MSFT")]),
            ]
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym FROM trades \
                 EXCEPT ALL \
                 SELECT sym FROM trades WHERE ts < '2026-12-12' ORDER BY sym"
            ),
            vec![
                row(&[some("AAPL")]),
                row(&[some("GOOG")]),
                row(&[some("MSFT")]),
            ]
        );
        // EXCEPT DISTINCT and empty results.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym FROM trades WHERE qty >= 100 \
                 EXCEPT SELECT sym FROM trades WHERE qty >= 100"
            ),
            Vec::<Vec<Option<String>>>::new()
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym FROM trades WHERE sym = 'GOOG' \
                 EXCEPT SELECT sym FROM trades WHERE sym = 'AAPL' ORDER BY sym"
            ),
            vec![row(&[some("GOOG")])]
        );
        // Column-count mismatch is a type error.
        assert!(engine
            .execute("SELECT sym FROM trades INTERSECT SELECT sym, px FROM trades")
            .is_err());
        // Prepared Describe reports the unified left type.
        let prepared = engine
            .prepare("SELECT sym FROM trades INTERSECT SELECT sym FROM trades")
            .expect("prepare intersect");
        assert_eq!(prepared.result_columns[0].name, "sym");
        assert_eq!(prepared.result_columns[0].ty, SqlType::Symbol);
    });
}

// ---------------------------------------------------------------------------
// RIGHT / FULL OUTER / NATURAL joins
// ---------------------------------------------------------------------------

#[test]
fn right_and_full_outer_joins() {
    both_backends(|engine| {
        seed(engine);
        // RIGHT: every quote row kept; IBM has no trades.
        assert_eq!(
            text_rows(
                engine,
                "SELECT t.sym, q.bid FROM trades t RIGHT JOIN quotes q \
                 ON t.sym = q.sym ORDER BY q.bid, t.sym"
            ),
            vec![
                row(&[None, some("5")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("MSFT"), some("29")]),
                row(&[some("MSFT"), some("29")]),
            ]
        );
        // FULL: plus the unmatched GOOG trade (bid NULL, last).
        assert_eq!(
            text_rows(
                engine,
                "SELECT t.sym, q.bid FROM trades t FULL OUTER JOIN quotes q \
                 ON t.sym = q.sym ORDER BY q.bid NULLS LAST, t.sym"
            ),
            vec![
                row(&[None, some("5")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("MSFT"), some("29")]),
                row(&[some("MSFT"), some("29")]),
                row(&[some("GOOG"), None]),
            ]
        );
        // RIGHT JOIN ... USING: merged sym coalesces from the right
        // side for the unmatched IBM quote.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, bid FROM trades RIGHT JOIN quotes USING (sym) ORDER BY bid"
            ),
            vec![
                row(&[some("IBM"), some("5")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("MSFT"), some("29")]),
                row(&[some("MSFT"), some("29")]),
            ]
        );
    });
}

#[test]
fn natural_joins() {
    both_backends(|engine| {
        seed(engine);
        // Common column is sym only.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, bid FROM trades NATURAL JOIN quotes ORDER BY sym, bid"
            ),
            vec![
                row(&[some("AAPL"), some("9")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("MSFT"), some("29")]),
                row(&[some("MSFT"), some("29")]),
            ]
        );
        // NATURAL LEFT JOIN keeps GOOG with a NULL bid.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, bid FROM trades NATURAL LEFT JOIN quotes \
                 ORDER BY sym, bid NULLS LAST"
            ),
            vec![
                row(&[some("AAPL"), some("9")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("AAPL"), some("9")]),
                row(&[some("GOOG"), None]),
                row(&[some("MSFT"), some("29")]),
                row(&[some("MSFT"), some("29")]),
            ]
        );
    });
}

// ---------------------------------------------------------------------------
// ROLLUP / CUBE / GROUPING SETS / GROUPING()
// ---------------------------------------------------------------------------

#[test]
fn rollup_cube_and_grouping_sets() {
    both_backends(|engine| {
        seed(engine);
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, up, count(*) AS c, sum(qty) AS s FROM trades \
                 GROUP BY ROLLUP (sym, up) ORDER BY sym NULLS LAST, up NULLS LAST"
            ),
            vec![
                // Boolean ASC puts false before true.
                row(&[some("AAPL"), some("f"), some("2"), some("60")]),
                row(&[some("AAPL"), some("t"), some("1"), some("100")]),
                row(&[some("AAPL"), None, some("3"), some("160")]),
                row(&[some("GOOG"), some("t"), some("1"), some("25")]),
                row(&[some("GOOG"), None, some("1"), some("25")]),
                row(&[some("MSFT"), some("t"), some("2"), some("200")]),
                row(&[some("MSFT"), None, some("2"), some("200")]),
                row(&[None, None, some("6"), some("385")]),
            ]
        );
        // CUBE adds the (up)-only leg: t=4 rows, f=2 rows, sym NULL.
        let cube = text_rows(
            engine,
            "SELECT sym, up, count(*) AS c FROM trades GROUP BY CUBE (sym, up) \
             ORDER BY sym NULLS LAST, up NULLS LAST",
        );
        assert_eq!(cube.len(), 10); // 4 detail + 3 by-sym + 2 by-up + 1 grand total
        assert!(cube.contains(&row(&[None, some("t"), some("4")])));
        assert!(cube.contains(&row(&[None, some("f"), some("2")])));
        assert!(cube.contains(&row(&[None, None, some("6")])));
        // Explicit GROUPING SETS with an empty set.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, up, count(*) AS c FROM trades \
                 GROUP BY GROUPING SETS ((sym), (up), ()) \
                 ORDER BY sym NULLS LAST, up NULLS LAST"
            ),
            vec![
                row(&[some("AAPL"), None, some("3")]),
                row(&[some("GOOG"), None, some("1")]),
                row(&[some("MSFT"), None, some("2")]),
                row(&[None, some("f"), some("2")]),
                row(&[None, some("t"), some("4")]),
                row(&[None, None, some("6")]),
            ]
        );
    });
}

#[test]
fn grouping_function_bits() {
    both_backends(|engine| {
        seed(engine);
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, grouping(sym) AS g, count(*) AS c FROM trades \
                 GROUP BY ROLLUP (sym) ORDER BY sym NULLS LAST"
            ),
            vec![
                row(&[some("AAPL"), some("0"), some("3")]),
                row(&[some("GOOG"), some("0"), some("1")]),
                row(&[some("MSFT"), some("0"), some("2")]),
                row(&[None, some("1"), some("6")]),
            ]
        );
        // Two-argument bitmask: (sym, up) detail=0b00, (sym)=0b01,
        // grand total = 0b11.
        let rows = text_rows(
            engine,
            "SELECT sym, up, grouping(sym, up) AS g, grouping_id(sym, up) AS gid, \
                    count(*) AS c FROM trades GROUP BY ROLLUP (sym, up) \
             ORDER BY sym NULLS LAST, up NULLS LAST",
        );
        assert!(rows.contains(&row(&[
            some("AAPL"),
            some("t"),
            some("0"),
            some("0"),
            some("1")
        ])));
        assert!(rows.contains(&row(&[some("AAPL"), None, some("1"), some("1"), some("3")])));
        assert!(rows.contains(&row(&[None, None, some("3"), some("3"), some("6")])));
        // Plain GROUP BY: every key is present, bits are 0.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, grouping(sym) AS g FROM trades GROUP BY sym ORDER BY sym"
            ),
            vec![
                row(&[some("AAPL"), some("0")]),
                row(&[some("GOOG"), some("0")]),
                row(&[some("MSFT"), some("0")]),
            ]
        );
        // grouping() of a non-grouping column is an error.
        assert!(engine
            .execute("SELECT grouping(px) FROM trades GROUP BY sym")
            .is_err());
    });
}

// ---------------------------------------------------------------------------
// EXPLAIN
// ---------------------------------------------------------------------------

#[test]
fn explain_and_explain_analyze() {
    both_backends(|engine| {
        seed(engine);
        let rows = text_rows(
            engine,
            "EXPLAIN SELECT sym, count(*) FROM trades WHERE qty > 10 GROUP BY sym",
        );
        let joined = rows
            .iter()
            .map(|r| r[0].clone().unwrap_or_default())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(joined.contains("Seq Scan on trades"), "plan:\n{joined}");
        assert!(joined.contains("GroupAggregate"), "plan:\n{joined}");
        assert!(joined.contains("Filter:"), "plan:\n{joined}");

        let rows = text_rows(engine, "EXPLAIN ANALYZE SELECT count(*) FROM trades");
        let joined = rows
            .iter()
            .map(|r| r[0].clone().unwrap_or_default())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(joined.contains("Rows scanned:"), "plan:\n{joined}");
        assert!(joined.contains("Execution time:"), "plan:\n{joined}");
        assert!(joined.contains("Rows returned: 1"), "plan:\n{joined}");

        // EXPLAIN (ANALYZE, FORMAT TEXT) option spelling.
        let rows = text_rows(
            engine,
            "EXPLAIN (ANALYZE, FORMAT TEXT) SELECT sym FROM trades",
        );
        assert!(!rows.is_empty());

        // FORMAT JSON is supported (PostgreSQL-shaped plan array);
        // genuinely unknown formats are refused, not approximated.
        let json = text_rows(engine, "EXPLAIN (FORMAT JSON) SELECT 1");
        assert_eq!(json.len(), 1);
        assert!(json[0][0].as_deref().unwrap_or("").contains("\"Plan\""));
        assert!(engine.execute("EXPLAIN QUERY PLAN SELECT 1").is_err());
        assert!(engine.execute("EXPLAIN (FORMAT YAML) SELECT 1").is_err());

        // Describe reports the single text column `QUERY PLAN`.
        let prepared = engine
            .prepare("EXPLAIN SELECT sym FROM trades")
            .expect("prepare explain");
        assert_eq!(prepared.result_columns.len(), 1);
        assert_eq!(prepared.result_columns[0].name, "QUERY PLAN");
        assert_eq!(prepared.result_columns[0].ty, SqlType::Text);
    });
}

// ---------------------------------------------------------------------------
// Disk: sealed partitions, reopen, DELETE/UPDATE visibility
// ---------------------------------------------------------------------------

#[test]
fn shapes_on_sealed_disk_with_delete_update() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        // SEAL requires a CLUSTER BY table.
        ok(
            &engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, up BOOLEAN) \
             CLUSTER BY (sym)",
        );
        ok(
            &engine,
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 10.0, 100, true), \
             ('2026-12-11 10:01:00', 'AAPL', 20.0, 50, false), \
             ('2026-12-11 10:02:00', 'MSFT', 30.0, 200, true), \
             ('2026-12-12 09:00:00', 'MSFT', 40.0, NULL, true), \
             ('2026-12-12 09:01:00', 'AAPL', NULL, 10, false), \
             ('2026-12-12 09:02:00', 'GOOG', 50.0, 25, true)",
        );
        ok(&engine, "SEAL TABLE trades FOR DATE '2026-12-11'");
        ok(
            &engine,
            "DELETE FROM trades WHERE ts = '2026-12-11 10:01:00'",
        );
        ok(&engine, "UPDATE trades SET qty = 75 WHERE sym = 'GOOG'");
        // After delete+update: 5 live rows, 4 of them up-rows;
        // sum(qty|up)=100+200+75=375.
        assert_eq!(
            text_rows(
                &engine,
                "SELECT count(*) FILTER (WHERE up), sum(qty) FILTER (WHERE up) FROM trades"
            ),
            vec![row(&[some("4"), some("375")])]
        );
        // AAPL's best px is now the 10.0 row (20.0 row deleted).
        assert_eq!(
            text_rows(
                &engine,
                "SELECT DISTINCT ON (sym) sym, px FROM trades \
                 ORDER BY sym, px DESC NULLS LAST"
            ),
            vec![
                row(&[some("AAPL"), some("10")]),
                row(&[some("GOOG"), some("50")]),
                row(&[some("MSFT"), some("40")]),
            ]
        );
        // Rollup grand total counts live rows only.
        let rows = text_rows(
            &engine,
            "SELECT sym, grouping(sym) g, count(*) c FROM trades \
             GROUP BY ROLLUP (sym) ORDER BY sym NULLS LAST",
        );
        assert_eq!(
            rows.last().cloned(),
            Some(row(&[None, some("1"), some("5")]))
        );
    }
    // Reopen: sealed data + tombstones survive.
    let engine = Engine::open(dir.path()).expect("reopen");
    assert_eq!(
        text_rows(&engine, "SELECT count(*) FILTER (WHERE up) FROM trades"),
        vec![row(&[some("4")])]
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym FROM trades EXCEPT ALL SELECT sym FROM trades WHERE up \
             ORDER BY sym"
        ),
        vec![row(&[some("AAPL")])]
    );
}

#[test]
fn qualify_can_use_a_named_window() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE q (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .unwrap();
    engine
        .execute(
            "INSERT INTO q VALUES ('2026-01-01 10:00:00','a',1.0),\
             ('2026-01-01 10:00:01','a',2.0),('2026-01-02 10:00:00','b',3.0)",
        )
        .unwrap();
    let named = engine
        .execute(
            "SELECT sym, px FROM q WINDOW w AS (PARTITION BY sym ORDER BY ts DESC) \
             QUALIFY row_number() OVER w = 1 ORDER BY sym",
        )
        .unwrap();
    let inline = engine
        .execute(
            "SELECT sym, px FROM q QUALIFY row_number() OVER \
             (PARTITION BY sym ORDER BY ts DESC) = 1 ORDER BY sym",
        )
        .unwrap();
    assert_eq!(format!("{named:?}"), format!("{inline:?}"));
    assert!(format!("{named:?}").contains('2'), "{named:?}");
}
