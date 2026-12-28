//! Tests for the SQL features PostgreSQL accepts around issues
//! #48/#32: aggregates as window functions (two-operand
//! `corr`/`covar_*`/`regr_*`, plus the esuyo-extension `first`/`last`
//! OVER), the PostgreSQL errors for window-in-aggregate nesting,
//! `WITH RECURSIVE`, and `TABLESAMPLE BERNOULLI/SYSTEM`.
//!
//! Expected values were cross-checked against PostgreSQL 18.7 (the
//! differential probe in the private jobs harness), not captured
//! from this implementation alone. Float cells asserted here are
//! ones where the engine's rendering was bit-identical to PG's;
//! last-ulp float cells (e.g. some `regr_intercept`/`regr_r2`
//! renderings) are deliberately not asserted cell-for-cell.

use esuyo_tsdb::{Engine, QueryResult};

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

fn err_text(engine: &Engine, sql: &str) -> String {
    match engine.execute(sql) {
        Ok(other) => panic!("expected error for {sql:?}, got {other:?}"),
        Err(e) => e.to_string(),
    }
}

fn assert_err_contains(engine: &Engine, sql: &str, needle: &str) {
    let msg = err_text(engine, sql);
    assert!(
        msg.contains(needle),
        "error for {sql:?} should contain {needle:?}, got: {msg}"
    );
}

macro_rules! row {
    ($($c:expr),* $(,)?) => {
        vec![$($c.map(str::to_string)),*]
    };
}

fn build(engine: &Engine) {
    ok(engine, "CREATE TABLE p (id INT, a DOUBLE, b DOUBLE)");
    ok(
        engine,
        "INSERT INTO p VALUES (1, 10.0, 2.0), (2, 9.0, 0.0), (3, 8.0, 2.0), \
         (4, 6.0, 3.0), (5, NULL, 1.0)",
    );
    ok(engine, "CREATE TABLE nodes (id INT, parent INT)");
    ok(
        engine,
        "INSERT INTO nodes VALUES (1, NULL), (2, 1), (3, 1), (4, 2), (5, 3)",
    );
    ok(engine, "CREATE TABLE edges (a INT, b INT)");
    ok(
        engine,
        "INSERT INTO edges VALUES (1, 2), (2, 3), (3, 1), (3, 4)",
    );
}

#[test]
fn two_operand_aggregates_as_windows() {
    let engine = Engine::in_memory();
    build(&engine);
    // Hand-computed prefix values over (10,2),(9,0),(8,2),(6,3) with
    // the NULL row contributing nothing; identical to PG 18.7.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, corr(a, b) OVER (ORDER BY id) FROM p ORDER BY id"
        ),
        vec![
            row!(Some("1"), None),
            row!(Some("2"), Some("1")),
            row!(Some("3"), Some("0")),
            row!(Some("4"), Some("-0.581675050747111")),
            row!(Some("5"), Some("-0.581675050747111")),
        ]
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, covar_pop(a, b) OVER (ORDER BY id) FROM p ORDER BY id"
        ),
        vec![
            row!(Some("1"), Some("0")),
            row!(Some("2"), Some("0.5")),
            row!(Some("3"), Some("0")),
            row!(Some("4"), Some("-0.9375")),
            row!(Some("5"), Some("-0.9375")),
        ]
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, covar_samp(a, b) OVER (ORDER BY id) FROM p ORDER BY id"
        ),
        vec![
            row!(Some("1"), None),
            row!(Some("2"), Some("1")),
            row!(Some("3"), Some("0")),
            row!(Some("4"), Some("-1.25")),
            row!(Some("5"), Some("-1.25")),
        ]
    );
    // regr_* operand order: first argument is y, second is x (the
    // scalar convention). regr_slope(b, a) prefix at row 4 is
    // -3/7 in PG's rendering.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, regr_slope(b, a) OVER (ORDER BY id), \
             regr_count(b, a) OVER (ORDER BY id), \
             regr_sxx(b, a) OVER (ORDER BY id) \
             FROM p ORDER BY id"
        ),
        vec![
            row!(Some("1"), None, Some("1"), Some("0")),
            row!(Some("2"), Some("2"), Some("2"), Some("0.5")),
            row!(Some("3"), Some("0"), Some("3"), Some("2")),
            row!(
                Some("4"),
                Some("-0.42857142857142855"),
                Some("4"),
                Some("8.75")
            ),
            row!(
                Some("5"),
                Some("-0.42857142857142855"),
                Some("4"),
                Some("8.75")
            ),
        ]
    );
    // A sliding frame still applies the pair kernel per frame.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, corr(a, b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING \
             AND CURRENT ROW) FROM p ORDER BY id"
        ),
        vec![
            row!(Some("1"), None),
            row!(Some("2"), Some("1")),
            row!(Some("3"), Some("-1")),
            row!(Some("4"), Some("-1")),
            row!(Some("5"), None),
        ]
    );
    // Degenerate inputs: constant input and a single row give NULL
    // corr, exactly as PG.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT corr(a, a) OVER (ORDER BY id) FROM \
             (SELECT 1 AS id, 2.0::DOUBLE AS a UNION ALL SELECT 2, 2.0) s \
             ORDER BY id"
        ),
        vec![row!(None), row!(None)]
    );
    assert_eq!(
        text_rows(&engine, "SELECT corr(a, b) OVER () FROM p WHERE id = 1"),
        vec![row!(None)]
    );
    // A one-pair frame has Sxx == Syy == 0: PG's regr_r2 is NULL
    // (prefix-sum cancellation must not manufacture a 1.0 here).
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, regr_r2(b, a) OVER (ORDER BY id ROWS BETWEEN \
             CURRENT ROW AND CURRENT ROW) FROM p ORDER BY id"
        ),
        vec![
            row!(Some("1"), None),
            row!(Some("2"), None),
            row!(Some("3"), None),
            row!(Some("4"), None),
            row!(Some("5"), None),
        ]
    );
    // Wrong argument count refuses (PG says 42883; ours says the
    // window aggregate expects two arguments — documented gap).
    assert_err_contains(
        &engine,
        "SELECT corr(a) OVER (ORDER BY id) FROM p",
        "expects exactly two arguments",
    );
}

#[test]
fn stddev_pop_single_value_frame_is_zero() {
    // A one-value population frame has stddev/var exactly 0 in PG;
    // prefix-sum cancellation must not manufacture a residue.
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE s (id INT, v DOUBLE)");
    ok(
        &engine,
        "INSERT INTO s VALUES (1, 3.539), (2, -27.359), (3, -48.104), \
         (4, -19.899), (5, -3.165)",
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, stddev_pop(v) OVER (ORDER BY id ROWS BETWEEN \
             CURRENT ROW AND CURRENT ROW), \
             var_pop(v) OVER (ORDER BY id ROWS BETWEEN \
             CURRENT ROW AND CURRENT ROW) FROM s ORDER BY id"
        ),
        vec![
            row!(Some("1"), Some("0"), Some("0")),
            row!(Some("2"), Some("0"), Some("0")),
            row!(Some("3"), Some("0"), Some("0")),
            row!(Some("4"), Some("0"), Some("0")),
            row!(Some("5"), Some("0"), Some("0")),
        ]
    );
}

#[test]
fn first_last_over_are_first_last_in_frame() {
    // esuyo extension: PG has no first()/last() aggregates at all;
    // OVER maps them to first_value / last_value over the frame.
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE f (id INT, g TEXT, x DOUBLE)");
    ok(
        &engine,
        "INSERT INTO f VALUES (1, 'a', 1.5), (2, 'a', 2.5), (3, 'b', 3.5), (4, 'b', NULL)",
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, first(x) OVER (PARTITION BY g ORDER BY id), \
             last(x) OVER (PARTITION BY g ORDER BY id) FROM f ORDER BY id"
        ),
        vec![
            row!(Some("1"), Some("1.5"), Some("1.5")),
            row!(Some("2"), Some("1.5"), Some("2.5")),
            row!(Some("3"), Some("3.5"), Some("3.5")),
            // last-in-frame skips nothing: the frame's last row has
            // x NULL, and last() returns NULL for the frame.
            row!(Some("4"), Some("3.5"), None),
        ]
    );
}

#[test]
fn window_in_aggregate_and_nested_aggregate_errors() {
    let engine = Engine::in_memory();
    build(&engine);
    assert_err_contains(
        &engine,
        "SELECT sum(sum(a) OVER ()) FROM p",
        "aggregate function calls cannot contain window function calls",
    );
    assert_err_contains(
        &engine,
        "SELECT sum(sum(a)) FROM p",
        "aggregate function calls cannot be nested",
    );
    assert_err_contains(
        &engine,
        "SELECT avg(sum(a) OVER ()) FROM p",
        "aggregate function calls cannot contain window function calls",
    );
}

#[test]
fn with_recursive_counter_tree_and_cycle() {
    let engine = Engine::in_memory();
    build(&engine);
    assert_eq!(
        text_rows(
            &engine,
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL \
             SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r"
        ),
        vec![row!(Some("1")), row!(Some("2")), row!(Some("3"))]
    );
    assert_eq!(
        text_rows(
            &engine,
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION \
             SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r"
        ),
        vec![row!(Some("1")), row!(Some("2")), row!(Some("3"))]
    );
    assert_eq!(
        text_rows(
            &engine,
            "WITH RECURSIVE t(id) AS (SELECT id FROM nodes WHERE parent IS NULL \
             UNION ALL SELECT n.id FROM nodes n JOIN t ON n.parent = t.id) \
             SELECT * FROM t ORDER BY id"
        ),
        vec![
            row!(Some("1")),
            row!(Some("2")),
            row!(Some("3")),
            row!(Some("4")),
            row!(Some("5")),
        ]
    );
    // UNION (distinct) over a cyclic graph terminates because only
    // not-yet-seen rows feed the next round.
    assert_eq!(
        text_rows(
            &engine,
            "WITH RECURSIVE r(a, b) AS (SELECT a, b FROM edges UNION \
             SELECT e.a, e.b FROM edges e JOIN r ON e.a = r.b) \
             SELECT * FROM r ORDER BY a, b"
        ),
        vec![
            row!(Some("1"), Some("2")),
            row!(Some("2"), Some("3")),
            row!(Some("3"), Some("1")),
            row!(Some("3"), Some("4")),
        ]
    );
    // A non-recursive entry of the same WITH RECURSIVE list plans
    // as a plain CTE and is visible to the recursive entry.
    assert_eq!(
        text_rows(
            &engine,
            "WITH RECURSIVE base(x) AS (SELECT 10), \
             r(n) AS (SELECT x FROM base UNION ALL \
             SELECT n + 1 FROM r WHERE n < 12) SELECT * FROM r ORDER BY n"
        ),
        vec![row!(Some("10")), row!(Some("11")), row!(Some("12"))]
    );
    // Recursive CTE inside a derived table in FROM.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT * FROM (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL \
             SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r) s"
        ),
        vec![row!(Some("1")), row!(Some("2")), row!(Some("3"))]
    );
}

#[test]
fn with_recursive_pg_errors() {
    let engine = Engine::in_memory();
    build(&engine);
    assert_err_contains(
        &engine,
        "WITH RECURSIVE r(n) AS (SELECT n + 1 FROM r UNION ALL SELECT 1) \
         SELECT * FROM r",
        "must not appear within its non-recursive term",
    );
    assert_err_contains(
        &engine,
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL \
         SELECT n + 1 FROM r r1 JOIN r r2 ON r1.n = r2.n WHERE r1.n < 3) \
         SELECT * FROM r",
        "must not appear more than once",
    );
    assert_err_contains(
        &engine,
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL \
         SELECT n + 1, n FROM r WHERE n < 3) SELECT * FROM r",
        "each UNION query must have the same number of columns",
    );
    // Without the RECURSIVE keyword the self-reference is just an
    // unknown table, as in PG.
    assert_err_contains(
        &engine,
        "WITH r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) \
         SELECT * FROM r",
        "table not found",
    );
}

#[test]
fn tablesample_extremes_and_errors() {
    let engine = Engine::in_memory();
    build(&engine);
    assert_eq!(
        text_rows(&engine, "SELECT count(*) FROM p TABLESAMPLE BERNOULLI(0)"),
        vec![row!(Some("0"))]
    );
    assert_eq!(
        text_rows(&engine, "SELECT count(*) FROM p TABLESAMPLE BERNOULLI(100)"),
        vec![row!(Some("5"))]
    );
    assert_eq!(
        text_rows(&engine, "SELECT count(*) FROM p TABLESAMPLE SYSTEM(100)"),
        vec![row!(Some("5"))]
    );
    assert_err_contains(
        &engine,
        "SELECT count(*) FROM p TABLESAMPLE BERNOULLI(101)",
        "sample percentage must be between 0 and 100",
    );
    assert_err_contains(
        &engine,
        "SELECT count(*) FROM p TABLESAMPLE BERNOULLI(-1)",
        "sample percentage must be between 0 and 100",
    );
    // Sampling happens before WHERE (FROM-clause semantics).
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id FROM p TABLESAMPLE BERNOULLI(100) WHERE id > 3 ORDER BY id"
        ),
        vec![row!(Some("4")), row!(Some("5"))]
    );
    // Alias may precede the clause, as in PG.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT count(*) FROM p AS q TABLESAMPLE BERNOULLI(100)"
        ),
        vec![row!(Some("5"))]
    );
    // Constant percentage expressions fold.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT count(*) FROM p TABLESAMPLE BERNOULLI(50 + 50)"
        ),
        vec![row!(Some("5"))]
    );
}

#[test]
fn tablesample_repeatable_is_deterministic_and_subset() {
    let engine = Engine::in_memory();
    build(&engine);
    let first = text_rows(
        &engine,
        "SELECT id FROM p TABLESAMPLE BERNOULLI(50) REPEATABLE(42) ORDER BY id",
    );
    let second = text_rows(
        &engine,
        "SELECT id FROM p TABLESAMPLE BERNOULLI(50) REPEATABLE(42) ORDER BY id",
    );
    assert_eq!(first, second, "REPEATABLE must reproduce the same sample");
    for r in &first {
        let id = r[0].as_deref().expect("id cell");
        assert!(
            ["1", "2", "3", "4", "5"].contains(&id),
            "sampled id {id} must come from p"
        );
    }
    // SYSTEM with a seed is likewise reproducible, and a float seed
    // is accepted (PG accepts REPEATABLE(1.5)).
    let sys_first = text_rows(
        &engine,
        "SELECT id FROM p TABLESAMPLE SYSTEM(50) REPEATABLE(7) ORDER BY id",
    );
    let sys_second = text_rows(
        &engine,
        "SELECT id FROM p TABLESAMPLE SYSTEM(50) REPEATABLE(7) ORDER BY id",
    );
    assert_eq!(sys_first, sys_second);
    let _ = text_rows(
        &engine,
        "SELECT count(*) FROM p TABLESAMPLE BERNOULLI(50) REPEATABLE(1.5)",
    );
}

#[test]
fn tablesample_refusals_match_pg_shapes() {
    let engine = Engine::in_memory();
    build(&engine);
    ok(&engine, "CREATE VIEW vp AS SELECT * FROM p");
    // PG: 0A000 "TABLESAMPLE clause can only be applied to tables
    // and materialized views" — for CTEs and views alike, and it
    // wins over the percentage range check.
    assert_err_contains(
        &engine,
        "WITH c AS (SELECT * FROM p) SELECT count(*) FROM c TABLESAMPLE BERNOULLI(100)",
        "can only be applied to tables and materialized views",
    );
    assert_err_contains(
        &engine,
        "WITH c AS (SELECT * FROM p) SELECT count(*) FROM c TABLESAMPLE BERNOULLI(101)",
        "can only be applied to tables and materialized views",
    );
    assert_err_contains(
        &engine,
        "SELECT count(*) FROM vp TABLESAMPLE BERNOULLI(100)",
        "can only be applied to tables and materialized views",
    );
    // PG: syntax error at TABLESAMPLE on a derived table.
    assert_err_contains(
        &engine,
        "SELECT * FROM (SELECT * FROM p) s TABLESAMPLE BERNOULLI(50)",
        "syntax error at or near \"TABLESAMPLE\"",
    );
    assert_err_contains(
        &engine,
        "SELECT count(*) FROM p TABLESAMPLE (50)",
        "syntax error at or near \"(\"",
    );
    assert_err_contains(
        &engine,
        "SELECT count(*) FROM p TABLESAMPLE BERNOULLI(2 ROWS)",
        "syntax error at or near \"ROWS\"",
    );
}

#[test]
fn two_operand_window_infinities_match_pg() {
    // Every non-finite shape, expected values from PostgreSQL 18.7
    // (scalar and window finals agree on the same pair set). Table
    // e: (x, y) = (1, 2), (2, 4), (Infinity, 6), (4, -Infinity).
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE e (id INT, x DOUBLE, y DOUBLE)");
    ok(
        &engine,
        "INSERT INTO e VALUES (1, 1.0, 2.0), (2, 2.0, 4.0), \
         (3, 'Infinity', 6.0), (4, 4.0, '-Infinity')",
    );
    let cum = "OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)";
    let one = "OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW)";
    // regr_avgx over x: 1, 1.5, +Inf, +Inf (the mean keeps the sign).
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT id, regr_avgx(y, x) {cum} FROM e ORDER BY id")
        ),
        vec![
            row!(Some("1"), Some("1")),
            row!(Some("2"), Some("1.5")),
            row!(Some("3"), Some("Infinity")),
            row!(Some("4"), Some("Infinity")),
        ]
    );
    // regr_avgy(x, y): the second argument is x here, so this is the
    // mean of the x column again.
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT id, regr_avgy(x, y) {cum} FROM e ORDER BY id")
        ),
        vec![
            row!(Some("1"), Some("1")),
            row!(Some("2"), Some("1.5")),
            row!(Some("3"), Some("Infinity")),
            row!(Some("4"), Some("Infinity")),
        ]
    );
    // regr_sxx cum: 0, 0.5, NaN, NaN.
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT id, regr_sxx(y, x) {cum} FROM e ORDER BY id")
        ),
        vec![
            row!(Some("1"), Some("0")),
            row!(Some("2"), Some("0.5")),
            row!(Some("3"), Some("NaN")),
            row!(Some("4"), Some("NaN")),
        ]
    );
    // One-pair slope: NULL, NULL, NaN (Sxx is NaN, not 0), NULL
    // (Sxx is 0 for the finite x of row 4).
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT id, regr_slope(y, x) {one} FROM e ORDER BY id")
        ),
        vec![
            row!(Some("1"), None),
            row!(Some("2"), None),
            row!(Some("3"), Some("NaN")),
            row!(Some("4"), None),
        ]
    );
    // One-pair r2: NULL, NULL, 1 (Syy = 0 while Sxx is NaN), NULL.
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT id, regr_r2(y, x) {one} FROM e ORDER BY id")
        ),
        vec![
            row!(Some("1"), None),
            row!(Some("2"), None),
            row!(Some("3"), Some("1")),
            row!(Some("4"), None),
        ]
    );
    // One-pair corr: NULL everywhere (a zero centered sum on one side).
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT id, corr(y, x) {one} FROM e ORDER BY id")
        ),
        vec![
            row!(Some("1"), None),
            row!(Some("2"), None),
            row!(Some("3"), None),
            row!(Some("4"), None),
        ]
    );
    // One-pair covar_pop: 0, 0, NaN, NaN. covar_samp: NULL (N < 2).
    assert_eq!(
        text_rows(
            &engine,
            &format!(
                "SELECT id, covar_pop(y, x) {one}, covar_samp(y, x) {one} \
                 FROM e ORDER BY id"
            )
        ),
        vec![
            row!(Some("1"), Some("0"), None),
            row!(Some("2"), Some("0"), None),
            row!(Some("3"), Some("NaN"), None),
            row!(Some("4"), Some("NaN"), None),
        ]
    );
    // Cumulative corr/covar/regr_slope/regr_r2/regr_sxy/regr_syy:
    // NaN from the first non-finite pair onwards.
    for (label, expr) in [
        ("corr", "corr(y, x)"),
        ("covar_pop", "covar_pop(y, x)"),
        ("regr_slope", "regr_slope(y, x)"),
        ("regr_intercept", "regr_intercept(y, x)"),
        ("regr_r2", "regr_r2(y, x)"),
        ("regr_sxy", "regr_sxy(y, x)"),
        ("regr_syy", "regr_syy(y, x)"),
    ] {
        let rows = text_rows(
            &engine,
            &format!("SELECT id, {expr} {cum} FROM e ORDER BY id"),
        );
        if label == "regr_syy" {
            // y is finite through row 3 (Syy = 8); -Infinity joins at row 4.
            assert_eq!(rows[2][1].as_deref(), Some("8"), "{label} row 3");
        } else {
            assert_eq!(rows[2][1].as_deref(), Some("NaN"), "{label} row 3");
        }
        assert_eq!(rows[3][1].as_deref(), Some("NaN"), "{label} row 4");
    }
    // Both infinities in x cancel to a NaN mean.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT regr_avgx(y, x) OVER (ORDER BY id ROWS BETWEEN \
             UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM \
             (SELECT 1 AS id, 'Infinity'::DOUBLE AS x, 1.0 AS y \
              UNION ALL SELECT 2, '-Infinity'::DOUBLE, 2.0) s ORDER BY id",
        ),
        vec![row!(Some("NaN")), row!(Some("NaN"))]
    );
    // regr_count counts pairs including non-finite ones.
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT id, regr_count(y, x) {cum} FROM e ORDER BY id")
        ),
        vec![
            row!(Some("1"), Some("1")),
            row!(Some("2"), Some("2")),
            row!(Some("3"), Some("3")),
            row!(Some("4"), Some("4")),
        ]
    );
}

/// #190: the scalar forms of the same aggregates must apply
/// PostgreSQL's float8 transition/final rules to non-finite pairs
/// instead of silently skipping them. Expected values measured on
/// PostgreSQL 18.7 (and 16.16) oracles; they agree with the window
/// forms above over the same pair sets.
#[test]
fn scalar_corr_regr_nonfinite_match_pg() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE e (id INT, x DOUBLE, y DOUBLE)");
    ok(
        &engine,
        "INSERT INTO e VALUES (1, 1.0, 2.0), (2, 2.0, 4.0), \
         (3, 'Infinity', 6.0), (4, 4.0, '-Infinity')",
    );
    // PG 18.7: (nan, nan, nan, inf, -inf, nan, nan, nan, nan, nan, nan, 4)
    assert_eq!(
        text_rows(
            &engine,
            "SELECT corr(y, x), covar_pop(y, x), covar_samp(y, x), \
             regr_avgx(y, x), regr_avgy(y, x), regr_slope(y, x), \
             regr_intercept(y, x), regr_r2(y, x), regr_sxx(y, x), \
             regr_syy(y, x), regr_sxy(y, x), regr_count(y, x) FROM e"
        ),
        vec![row!(
            Some("NaN"),
            Some("NaN"),
            Some("NaN"),
            Some("Infinity"),
            Some("-Infinity"),
            Some("NaN"),
            Some("NaN"),
            Some("NaN"),
            Some("NaN"),
            Some("NaN"),
            Some("NaN"),
            Some("4")
        )]
    );
    // One-pair frames (WHERE id = 3 has x = +Infinity, y = 6):
    // corr NULL (Syy = 0), slope NaN (Sxx = NaN), r2 1 (Syy = 0).
    assert_eq!(
        text_rows(
            &engine,
            "SELECT corr(y, x), covar_pop(y, x), covar_samp(y, x), \
             regr_avgx(y, x), regr_avgy(y, x), regr_slope(y, x), \
             regr_intercept(y, x), regr_r2(y, x), regr_sxx(y, x), \
             regr_syy(y, x), regr_sxy(y, x), regr_count(y, x) \
             FROM e WHERE id = 3"
        ),
        vec![row!(
            None,
            Some("NaN"),
            None,
            Some("Infinity"),
            Some("6"),
            Some("NaN"),
            Some("NaN"),
            Some("1"),
            Some("NaN"),
            Some("0"),
            Some("NaN"),
            Some("1")
        )]
    );
    // One pair with x = 4, y = -Infinity: corr/slope/r2 NULL (Sxx = 0).
    assert_eq!(
        text_rows(
            &engine,
            "SELECT corr(y, x), covar_pop(y, x), regr_avgx(y, x), \
             regr_avgy(y, x), regr_slope(y, x), regr_r2(y, x), \
             regr_sxx(y, x), regr_syy(y, x), regr_count(y, x) \
             FROM e WHERE id = 4"
        ),
        vec![row!(
            None,
            Some("NaN"),
            Some("4"),
            Some("-Infinity"),
            None,
            None,
            Some("0"),
            Some("NaN"),
            Some("1")
        )]
    );
    // x finite in every pair but one y = +Infinity: avgx and Sxx
    // stay finite over ALL pairs (PG counts the pair for x).
    ok(&engine, "CREATE TABLE e2 (x DOUBLE, y DOUBLE)");
    ok(
        &engine,
        "INSERT INTO e2 VALUES (1.0, 2.0), (2.0, 'Infinity'), (3.0, 4.0)",
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT corr(y, x), covar_pop(y, x), regr_avgx(y, x), \
             regr_avgy(y, x), regr_slope(y, x), regr_r2(y, x), \
             regr_sxx(y, x), regr_syy(y, x), regr_sxy(y, x), \
             regr_count(y, x) FROM e2"
        ),
        vec![row!(
            Some("NaN"),
            Some("NaN"),
            Some("2"),
            Some("Infinity"),
            Some("NaN"),
            Some("NaN"),
            Some("2"),
            Some("NaN"),
            Some("NaN"),
            Some("3")
        )]
    );
    // A NaN x poisons avgx/Sxx/corr but not avgy/Syy. (Via a
    // derived VALUES table: a NaN stored in a column loads back
    // as NULL — the storage sentinel — in both scalar and window
    // forms alike, so the genuine-NaN value case is exercised
    // with computed rows.)
    assert_eq!(
        text_rows(
            &engine,
            "SELECT corr(y, x), regr_avgx(y, x), regr_avgy(y, x), \
             regr_slope(y, x), regr_r2(y, x), regr_sxx(y, x), \
             regr_syy(y, x), regr_count(y, x) \
             FROM (VALUES (1.0, 2.0), ('NaN'::DOUBLE, 4.0), (3.0, 6.0)) AS t(x, y)"
        ),
        vec![row!(
            Some("NaN"),
            Some("NaN"),
            Some("4"),
            Some("NaN"),
            Some("NaN"),
            Some("NaN"),
            Some("8"),
            Some("3")
        )]
    );
    // Both infinities in x cancel to a NaN mean; the count still
    // includes the non-finite pairs.
    ok(&engine, "CREATE TABLE e4 (x DOUBLE, y DOUBLE)");
    ok(
        &engine,
        "INSERT INTO e4 VALUES ('Infinity', 1.0), ('-Infinity', 2.0)",
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT regr_avgx(y, x), regr_avgy(y, x), corr(y, x), \
             regr_slope(y, x), regr_r2(y, x), regr_count(y, x) FROM e4"
        ),
        vec![row!(
            Some("NaN"),
            Some("1.5"),
            Some("NaN"),
            Some("NaN"),
            Some("NaN"),
            Some("2")
        )]
    );
    // GROUP BY exercises the per-group merge of the non-finite
    // counters: group 1 is the finite pair set, group 2 has the
    // infinities.
    ok(&engine, "CREATE TABLE e5 (g INT, x DOUBLE, y DOUBLE)");
    ok(
        &engine,
        "INSERT INTO e5 VALUES (1, 1.0, 2.0), (1, 2.0, 4.0), \
         (2, 1.0, 2.0), (2, 'Infinity', 6.0), (2, 4.0, '-Infinity')",
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT g, corr(y, x), regr_avgx(y, x), regr_count(y, x), \
             covar_pop(y, x) FROM e5 GROUP BY g ORDER BY g"
        ),
        vec![
            row!(Some("1"), Some("1"), Some("1.5"), Some("2"), Some("0.5")),
            row!(
                Some("2"),
                Some("NaN"),
                Some("Infinity"),
                Some("3"),
                Some("NaN")
            ),
        ]
    );
    // Finite pairs still give the ordinary answers (no poisoning
    // from the tracking itself).
    assert_eq!(
        text_rows(
            &engine,
            "SELECT corr(y, x), covar_pop(y, x), regr_slope(y, x), \
             regr_intercept(y, x), regr_r2(y, x), regr_count(y, x) \
             FROM e WHERE x IN (1.0, 2.0)"
        ),
        vec![row!(
            Some("1"),
            Some("0.5"),
            Some("2"),
            Some("0"),
            Some("1"),
            Some("2")
        )]
    );
}

#[test]
fn two_operand_window_exclude_and_groups_frames() {
    let engine = Engine::in_memory();
    build(&engine);
    // EXCLUDE CURRENT ROW over the whole partition: corr of the
    // other four rows; PG agrees (row 5's NULL a contributes no pair
    // in any case, and excluding the current row from row 4 leaves
    // (10,2),(9,0),(8,2)).
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, corr(a, b) OVER (ORDER BY id ROWS BETWEEN \
             UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING \
             EXCLUDE CURRENT ROW) FROM p ORDER BY id"
        ),
        vec![
            row!(Some("1"), Some("-0.9285714285714285")),
            row!(Some("2"), Some("-0.8660254037844385")),
            row!(Some("3"), Some("-0.5765566601970552")),
            row!(Some("4"), Some("0")),
            row!(Some("5"), Some("-0.581675050747111")),
        ]
    );
    // EXCLUDE NO OTHERS is the plain frame.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, regr_count(a, b) OVER (ORDER BY id ROWS BETWEEN \
             UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING \
             EXCLUDE NO OTHERS) FROM p ORDER BY id"
        ),
        vec![
            row!(Some("1"), Some("4")),
            row!(Some("2"), Some("4")),
            row!(Some("3"), Some("4")),
            row!(Some("4"), Some("4")),
            row!(Some("5"), Some("4")),
        ]
    );
    // EXCLUDE GROUP with ties on id: each peer group is the row
    // itself (id is unique), so this matches EXCLUDE CURRENT ROW.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, covar_pop(a, b) OVER (ORDER BY id ROWS BETWEEN \
             UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING \
             EXCLUDE GROUP) FROM p ORDER BY id"
        ),
        vec![
            row!(Some("1"), Some("-1.4444444444444446")),
            row!(Some("2"), Some("-0.6666666666666666")),
            row!(Some("3"), Some("-1.2222222222222223")),
            row!(Some("4"), Some("0")),
            row!(Some("5"), Some("-0.9375")),
        ]
    );
    // EXCLUDE TIES keeps the current row: with unique ids it is the
    // plain frame.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, corr(a, b) OVER (ORDER BY id ROWS BETWEEN \
             UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING \
             EXCLUDE TIES) FROM p ORDER BY id"
        ),
        vec![
            row!(Some("1"), Some("-0.581675050747111")),
            row!(Some("2"), Some("-0.581675050747111")),
            row!(Some("3"), Some("-0.581675050747111")),
            row!(Some("4"), Some("-0.581675050747111")),
            row!(Some("5"), Some("-0.581675050747111")),
        ]
    );
    // GROUPS frames are supported (peer groups by id = rows here):
    // sum over the group window matches ROWS on unique keys.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, sum(b) OVER (ORDER BY id GROUPS BETWEEN \
             1 PRECEDING AND 1 FOLLOWING) FROM \
             (SELECT 1 AS id, 1.0 AS b UNION ALL SELECT 2, 2.0 \
              UNION ALL SELECT 3, 3.0 UNION ALL SELECT 4, 1.0) s \
             ORDER BY id"
        ),
        vec![
            row!(Some("1"), Some("3.0")),
            row!(Some("2"), Some("6.0")),
            row!(Some("3"), Some("6.0")),
            row!(Some("4"), Some("4.0")),
        ]
    );
}
