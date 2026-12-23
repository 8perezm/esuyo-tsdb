//! Issue #298: every FROM-clause tail the parser accepts must be
//! either implemented (correct rows) or refused loudly — never
//! silently ignored.
//!
//! Audit summary (each construct has a test below):
//! - implemented: standard PIVOT / UNPIVOT, TABLESAMPLE on plain
//!   tables, WITH ORDINALITY on generate_series/unnest, supported
//!   LATERAL shapes, alias column lists `t AS x(a, b, ...)`.
//! - refused (pre-existing): PIVOT after WHERE/GROUP BY/ORDER BY
//!   (42601), MATCH_RECOGNIZE (0A000), FOR SYSTEM_TIME AS OF and
//!   other AS OF forms (42601), a second alias (42601), index hints
//!   (42601), JSON_TABLE / OPENJSON (0A000), unsupported LATERAL
//!   derived tables (0A000).
//! - refused (this fix, issue #298): table hints `WITH (...)`,
//!   partition selection `PARTITION (...)`, the `t *` inheritance
//!   marker, WITH ORDINALITY on a plain table, TABLESAMPLE on a
//!   table function, table-version tails — in every FROM position
//!   (plain, join side, subquery, CTE body, PIVOT inner, TVF), and
//!   on the `pg_compat` stub TVFs (`pg_get_keywords()` /
//!   `pg_available_extensions()`) whose rewrite used to drop them
//!   (issue #300).
//! - accepted as a no-op (issue #301): `ONLY t` in SELECT, DELETE
//!   and UPDATE — this engine has no table inheritance, so `ONLY t`
//!   is exactly `t`, including `ONLY pg_catalog.*` client queries.
//!
//! The original #298 report claimed `SELECT * FROM inv PIVOT (...)`
//! (no WHERE) returned the raw rows with the tail swallowed. It does
//! not: the standard-form PIVOT is implemented, and on a table whose
//! remaining columns are unique per row the pivoted output has the
//! same rowcount as the input (implicit GROUP BY on every other
//! column), which is what the inventory probe saw. QuestDB's
//! whole-table pivot semantics for that shape are #258's scope.

use esuyo_tsdb::{Engine, Error, QueryResult};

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

fn err(engine: &Engine, sql: &str) -> Error {
    engine
        .execute(sql)
        .err()
        .unwrap_or_else(|| panic!("expected an error for {sql:?}"))
}

fn s(x: &str) -> Option<String> {
    Some(x.to_string())
}

fn seed(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE inv (ts TIMESTAMP, sym SYMBOL, db DOUBLE)",
    );
    ok(
        engine,
        "INSERT INTO inv VALUES \
         ('2026-12-11 09:30:00','AAPL',101.5), \
         ('2026-12-11 09:31:00','MSFT',210.25), \
         ('2024-03-10 06:30:00','DST',-1.5)",
    );
    ok(engine, "CREATE TABLE sales (d DATE, sym SYMBOL, qty INT)");
    ok(
        engine,
        "INSERT INTO sales VALUES \
         ('2026-01-01','AAPL',10),('2026-01-01','MSFT',20),('2026-01-02','AAPL',5)",
    );
    ok(engine, "CREATE TABLE wide (d DATE, aapl INT, msft INT)");
    ok(
        engine,
        "INSERT INTO wide VALUES ('2026-01-01',10,20),('2026-01-02',5,NULL)",
    );
    ok(engine, "CREATE TABLE orders (k INT, amt INT)");
    ok(engine, "INSERT INTO orders VALUES (1,10),(2,20)");
    ok(engine, "CREATE TABLE items (k INT)");
    ok(engine, "INSERT INTO items VALUES (1),(1),(2)");
}

#[test]
fn pivot_standard_form_is_implemented_not_swallowed() {
    let e = Engine::in_memory();
    seed(&e);
    // The exact inventory-219 probe shape: pivoted columns are
    // present (not raw inv rows), grouped by every column except
    // the pivot column and the aggregate argument.
    match ok(
        &e,
        "SELECT * FROM inv PIVOT (avg(db) FOR sym IN ('AAPL','MSFT')) ORDER BY ts",
    ) {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.column_names, vec!["ts", "AAPL", "MSFT"]);
        }
        other => panic!("expected rows, got {other:?}"),
    }
    assert_eq!(
        rows(
            &e,
            "SELECT * FROM inv PIVOT (avg(db) FOR sym IN ('AAPL','MSFT')) ORDER BY ts"
        ),
        vec![
            vec![s("2024-03-10 06:30:00"), None, None],
            vec![s("2026-12-11 09:30:00"), s("101.5"), None],
            vec![s("2026-12-11 09:31:00"), None, s("210.25")],
        ]
    );
    // Grouped pivot with a small group key.
    assert_eq!(
        rows(
            &e,
            "SELECT * FROM sales PIVOT (sum(qty) FOR sym IN ('AAPL','MSFT')) ORDER BY d"
        ),
        vec![
            vec![s("2026-01-01"), s("10"), s("20")],
            vec![s("2026-01-02"), s("5"), None],
        ]
    );
    // PIVOT after WHERE / GROUP BY / ORDER BY / LIMIT (the QuestDB
    // clause order from #258) is refused, never ignored.
    for sql in [
        "SELECT * FROM inv WHERE db > 0 PIVOT (avg(db) FOR sym IN ('AAPL'))",
        "SELECT * FROM inv GROUP BY sym PIVOT (avg(db) FOR sym IN ('AAPL'))",
        "SELECT * FROM inv ORDER BY ts PIVOT (avg(db) FOR sym IN ('AAPL'))",
        "SELECT * FROM inv LIMIT 1 PIVOT (avg(db) FOR sym IN ('AAPL'))",
    ] {
        let e = err(&e, sql);
        assert!(
            matches!(e, Error::Parse(_)) && e.to_string().contains("PIVOT"),
            "{sql}: expected 42601 parse refusal at PIVOT, got {e}"
        );
    }
}

#[test]
fn unpivot_and_tablesample_and_alias_lists_are_implemented() {
    let e = Engine::in_memory();
    seed(&e);
    assert_eq!(
        rows(
            &e,
            "SELECT * FROM wide UNPIVOT (qty FOR sym IN (aapl, msft)) ORDER BY d, sym"
        ),
        vec![
            vec![s("2026-01-01"), s("10"), s("aapl")],
            vec![s("2026-01-01"), s("20"), s("msft")],
            vec![s("2026-01-02"), s("5"), s("aapl")],
        ]
    );
    // UNPIVOT column aliases rename the emitted name value (issue
    // #302): `aapl AS A` emits `A`, an unaliased column emits its own
    // name.
    assert_eq!(
        rows(
            &e,
            "SELECT * FROM wide UNPIVOT (qty FOR sym IN (aapl AS A, msft AS M)) ORDER BY d, sym"
        ),
        vec![
            vec![s("2026-01-01"), s("10"), s("A")],
            vec![s("2026-01-01"), s("20"), s("M")],
            vec![s("2026-01-02"), s("5"), s("A")],
        ]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT * FROM wide UNPIVOT (qty FOR sym IN (aapl AS A, msft)) ORDER BY d, sym"
        ),
        vec![
            vec![s("2026-01-01"), s("10"), s("A")],
            vec![s("2026-01-01"), s("20"), s("msft")],
            vec![s("2026-01-02"), s("5"), s("A")],
        ]
    );
    // TABLESAMPLE 100 keeps every row; 0 keeps none (deterministic).
    assert_eq!(
        rows(&e, "SELECT count(*) FROM inv TABLESAMPLE BERNOULLI (100)"),
        vec![vec![s("3")]]
    );
    assert_eq!(
        rows(&e, "SELECT count(*) FROM inv TABLESAMPLE BERNOULLI (0)"),
        vec![vec![s("0")]]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT count(*) FROM inv TABLESAMPLE SYSTEM (100) REPEATABLE (1)"
        ),
        vec![vec![s("3")]]
    );
    // Alias column list renames positionally...
    assert_eq!(
        rows(
            &e,
            "SELECT a, c FROM inv AS x(a,b,c) WHERE c > 100 ORDER BY a"
        ),
        vec![
            vec![s("2026-12-11 09:30:00"), s("101.5")],
            vec![s("2026-12-11 09:31:00"), s("210.25")],
        ]
    );
    // ...and a wrong number of names is refused, not truncated.
    let e2 = err(&e, "SELECT * FROM inv AS x(a,b,c,dd)");
    assert!(
        e2.to_string().contains("4 column names for 3 columns"),
        "expected alias-count refusal, got {e2}"
    );
}

#[test]
fn with_ordinality_and_lateral_supported_shapes() {
    let e = Engine::in_memory();
    seed(&e);
    assert_eq!(
        rows(
            &e,
            "SELECT v, o FROM generate_series(10,12) WITH ORDINALITY AS t(v,o) ORDER BY o"
        ),
        vec![
            vec![s("10"), s("1")],
            vec![s("11"), s("2")],
            vec![s("12"), s("3")],
        ]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT v, o FROM unnest(ARRAY[10,20]) WITH ORDINALITY AS t(v,o) ORDER BY o"
        ),
        vec![vec![s("10"), s("1")], vec![s("20"), s("2")]]
    );
    // Equality-correlated LATERAL derived table (decorrelated).
    assert_eq!(
        rows(
            &e,
            "SELECT o.k, s.c FROM orders o \
             CROSS JOIN LATERAL (SELECT count(*) AS c FROM items i WHERE i.k = o.k) s \
             ORDER BY o.k"
        ),
        vec![vec![s("1"), s("2")], vec![s("2"), s("1")]]
    );
    // LATERAL table function.
    assert_eq!(
        rows(
            &e,
            "SELECT count(*) FROM inv, LATERAL generate_series(1,2) AS g(v)"
        ),
        vec![vec![s("6")]]
    );
    // An unsupported LATERAL derived shape is refused, not ignored.
    let e = err(&e, "SELECT * FROM inv, LATERAL (SELECT 1 AS one) s");
    assert!(
        matches!(e, Error::Unsupported(_)) && e.to_string().contains("LATERAL"),
        "expected LATERAL refusal, got {e}"
    );
}

#[test]
fn unimplemented_tails_are_refused_in_every_position() {
    let e = Engine::in_memory();
    seed(&e);
    // (sql, substring the 0A000 message must contain)
    let refused_0a000: &[(&str, &str)] = &[
        // Table hints.
        ("SELECT * FROM inv WITH (NOLOCK)", "table hints"),
        ("SELECT * FROM inv AS x WITH (NOLOCK)", "table hints"),
        ("SELECT * FROM inv JOIN inv i2 WITH (NOLOCK) ON inv.sym = i2.sym", "table hints"),
        ("SELECT * FROM inv, inv i2 WITH (NOLOCK)", "table hints"),
        ("SELECT * FROM (SELECT * FROM inv WITH (NOLOCK)) s", "table hints"),
        ("WITH c AS (SELECT * FROM inv WITH (NOLOCK)) SELECT * FROM c", "table hints"),
        ("SELECT * FROM inv WITH (NOLOCK) PIVOT (avg(db) FOR sym IN ('AAPL'))", "table hints"),
        ("SELECT * FROM generate_series(1,4) WITH (NOLOCK)", "table hints"),
        // Partition selection.
        ("SELECT * FROM inv PARTITION (p0)", "partition selection"),
        // The `t *` inheritance marker (ONLY itself is a no-op, see
        // `only_is_a_no_op_everywhere`).
        ("SELECT * FROM inv *", "ONLY"),
        // WITH ORDINALITY on a plain table.
        ("SELECT * FROM inv WITH ORDINALITY", "WITH ORDINALITY"),
        ("SELECT * FROM inv WITH ORDINALITY AS t(a,b,c,d)", "WITH ORDINALITY"),
        // TABLESAMPLE on a table function (sample must not be dropped).
        ("SELECT * FROM generate_series(1,4) TABLESAMPLE BERNOULLI (50)", "TABLESAMPLE on a table function"),
        ("SELECT * FROM generate_series(1,4) TABLESAMPLE BERNOULLI (100)", "TABLESAMPLE on a table function"),
        // MATCH_RECOGNIZE.
        (
            "SELECT * FROM inv MATCH_RECOGNIZE (PARTITION BY sym ORDER BY ts MEASURES avg(db) AS a PATTERN (x) DEFINE x AS db > 0)",
            "MATCH_RECOGNIZE",
        ),
        // Other unsupported table factors.
        (
            "SELECT * FROM JSON_TABLE('[]','$[*]' COLUMNS (a INT PATH '$.a')) AS jt",
            "JSON_TABLE",
        ),
        ("SELECT * FROM OPENJSON('[1,2]')", "OPENJSON"),
    ];
    for (sql, needle) in refused_0a000 {
        let err = err(&e, sql);
        assert!(
            matches!(err, Error::Unsupported(_)) && err.to_string().contains(needle),
            "{sql}: expected 0A000 containing {needle:?}, got {err}"
        );
    }
    // Syntax/refused-at-parse tails: 42601 class, still refused.
    for sql in [
        "SELECT * FROM inv FOR SYSTEM_TIME AS OF '2026-12-11 09:30:00'",
        "SELECT * FROM inv FOR SYSTEM_TIME AS OF TIMESTAMP '2026-12-11 09:30:00'",
        "SELECT * FROM inv AS x FOR SYSTEM_TIME AS OF '2026-12-11'",
        "SELECT * FROM inv TIMESTAMP AS OF '2026-12-11'",
        "SELECT * FROM inv VERSION AS OF 2",
        "SELECT * FROM inv AS x y",
        "SELECT * FROM inv x y",
        "SELECT * FROM inv AS x INDEXED BY idx",
        "SELECT * FROM inv NOT INDEXED",
        "SELECT * FROM inv, inv i2 PARTITION (p0)",
        "SELECT * FROM inv, inv i2 *",
        "SELECT * FROM inv TABLESAMPLE CUSTOM (100)",
        "SELECT * FROM inv TABLESAMPLE BERNOULLI (100 ROWS)",
    ] {
        let err = err(&e, sql);
        assert!(
            matches!(err, Error::Parse(_) | Error::Unsupported(_)),
            "{sql}: expected refusal, got {err}"
        );
    }
}

#[test]
fn refused_tails_do_not_break_neighbouring_queries() {
    let e = Engine::in_memory();
    seed(&e);
    // Negative-control neighbours: the same FROM items without the
    // tail still work, and the refusals above are about the tail,
    // not the table or the position.
    assert_eq!(rows(&e, "SELECT count(*) FROM inv"), vec![vec![s("3")]]);
    assert_eq!(
        rows(&e, "SELECT count(*) FROM inv AS x(a,b,c)"),
        vec![vec![s("3")]]
    );
    assert_eq!(
        rows(&e, "SELECT count(*) FROM generate_series(1,4)"),
        vec![vec![s("4")]]
    );
    assert_eq!(
        rows(&e, "SELECT count(*) FROM inv TABLESAMPLE BERNOULLI (100)"),
        vec![vec![s("3")]]
    );
    // A refused statement leaves the engine usable.
    let _ = err(&e, "SELECT * FROM inv WITH (NOLOCK)");
    assert_eq!(rows(&e, "SELECT count(*) FROM inv"), vec![vec![s("3")]]);
}

#[test]
fn only_is_a_no_op_everywhere() {
    let e = Engine::in_memory();
    seed(&e);
    // SELECT: ONLY returns exactly the rows without it.
    let plain = rows(&e, "SELECT ts, sym, db FROM inv ORDER BY ts, sym");
    for sql in [
        "SELECT ts, sym, db FROM ONLY inv ORDER BY ts, sym",
        "SELECT ts, sym, db FROM ONLY (inv) ORDER BY ts, sym",
        "SELECT i.ts FROM ONLY inv i ORDER BY i.ts",
    ] {
        let expect = if sql.contains(" i ") || sql.contains(" i ORDER") {
            rows(&e, "SELECT i.ts FROM inv i ORDER BY i.ts")
        } else {
            plain.clone()
        };
        assert_eq!(rows(&e, sql), expect, "{sql}");
    }
    // The 6 pg_catalog reflection shapes from issue #301.
    for (only_sql, plain_sql) in [
        (
            "SELECT oid, relname FROM ONLY pg_catalog.pg_class ORDER BY oid LIMIT 3",
            "SELECT oid, relname FROM pg_catalog.pg_class ORDER BY oid LIMIT 3",
        ),
        (
            "SELECT attname FROM ONLY pg_catalog.pg_attribute WHERE attrelid = 'inv'::regclass ORDER BY attnum",
            "SELECT attname FROM pg_catalog.pg_attribute WHERE attrelid = 'inv'::regclass ORDER BY attnum",
        ),
        (
            "SELECT typname FROM ONLY pg_catalog.pg_type ORDER BY oid LIMIT 3",
            "SELECT typname FROM pg_catalog.pg_type ORDER BY oid LIMIT 3",
        ),
        (
            "SELECT nspname FROM ONLY pg_catalog.pg_namespace ORDER BY oid LIMIT 3",
            "SELECT nspname FROM pg_catalog.pg_namespace ORDER BY oid LIMIT 3",
        ),
        (
            "SELECT indexname FROM ONLY pg_catalog.pg_indexes LIMIT 3",
            "SELECT indexname FROM pg_catalog.pg_indexes LIMIT 3",
        ),
        (
            "SELECT c.relname FROM ONLY pg_catalog.pg_class c JOIN ONLY pg_catalog.pg_namespace n ON n.oid = c.relnamespace LIMIT 3",
            "SELECT c.relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace LIMIT 3",
        ),
    ] {
        assert_eq!(rows(&e, only_sql), rows(&e, plain_sql), "{only_sql}");
    }
    // UPDATE / DELETE targets accept ONLY too.
    ok(&e, "UPDATE ONLY inv SET db = db + 1 WHERE sym = 'DST'");
    assert_eq!(
        rows(&e, "SELECT db FROM inv WHERE sym = 'DST'"),
        vec![vec![s("-0.5")]]
    );
    ok(&e, "DELETE FROM ONLY inv WHERE sym = 'DST'");
    assert_eq!(rows(&e, "SELECT count(*) FROM inv"), vec![vec![s("2")]]);
    // The `*` descendants marker stays refused in SELECT/UPDATE/DELETE.
    for sql in [
        "SELECT * FROM inv *",
        "UPDATE inv * SET db = 0",
        "DELETE FROM inv * WHERE sym = 'AAPL'",
    ] {
        let err = err(&e, sql);
        assert!(
            matches!(err, Error::Unsupported(_)) && err.to_string().contains("ONLY"),
            "{sql}: expected 0A000 inheritance refusal, got {err}"
        );
    }
}

#[test]
fn stub_tvf_decorations_are_refused_not_dropped() {
    let e = Engine::in_memory();
    seed(&e);
    // Issue #300 probes: TABLESAMPLE (0), WITH ORDINALITY and hints
    // on the pg_get_keywords() stub were silently dropped.
    for (sql, needle) in [
        (
            "SELECT count(*) FROM pg_get_keywords() TABLESAMPLE BERNOULLI (0)",
            "TABLESAMPLE on a table function",
        ),
        (
            "SELECT * FROM pg_get_keywords() WITH ORDINALITY AS k(w,o) LIMIT 2",
            "WITH ORDINALITY",
        ),
        (
            "SELECT count(*) FROM pg_get_keywords() WITH (NOLOCK)",
            "table hints",
        ),
        (
            "SELECT count(*) FROM pg_available_extensions() TABLESAMPLE BERNOULLI (0)",
            "TABLESAMPLE on a table function",
        ),
        (
            "SELECT * FROM pg_available_extensions() WITH ORDINALITY AS k(a,b)",
            "WITH ORDINALITY",
        ),
        (
            "SELECT count(*) FROM pg_available_extensions() WITH (NOLOCK)",
            "table hints",
        ),
    ] {
        let err = err(&e, sql);
        assert!(
            matches!(err, Error::Unsupported(_)) && err.to_string().contains(needle),
            "{sql}: expected 0A000 containing {needle:?}, got {err}"
        );
    }
    // Neighbours without the decoration still work, and ONLY on a
    // stub is the usual no-op (same 18 keyword rows).
    assert_eq!(
        rows(&e, "SELECT count(*) FROM pg_get_keywords()"),
        vec![vec![s("18")]]
    );
    assert_eq!(
        rows(&e, "SELECT count(*) FROM ONLY pg_get_keywords()"),
        vec![vec![s("18")]]
    );
    assert_eq!(
        rows(&e, "SELECT count(*) FROM pg_available_extensions()"),
        vec![vec![s("0")]]
    );
    assert_eq!(
        rows(&e, "SELECT count(*) FROM ONLY pg_available_extensions()"),
        vec![vec![s("0")]]
    );
}
