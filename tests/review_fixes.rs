//! Regressions for the independent review's PIVOT / report-SQL findings.
//!
//! Every assertion here fails on the reviewed binary and passes after the
//! fixes. Expected values come from PostgreSQL / DuckDB documented
//! semantics (see `docs/review-pivot.md` in the review worktree), never
//! from this engine.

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

fn cell(rows: &[Vec<Option<String>>], r: usize, c: usize) -> &str {
    rows[r][c].as_deref().unwrap_or("NULL")
}

fn seed(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE t (d SYMBOL, sym SYMBOL, qty LONG, px DOUBLE)",
    );
    ok(
        engine,
        "INSERT INTO t VALUES ('m','AAPL',10,100),('m','AAPL',20,101),\
         ('m','MSFT',5,200),('t',NULL,3,50)",
    );
    ok(engine, "CREATE TABLE w (id LONG, a LONG, b DOUBLE)");
    ok(engine, "INSERT INTO w VALUES (1,10,20.5),(2,NULL,30.5)");
}

#[test]
fn row_le_ge_with_equal_leading_fields() {
    let e = Engine::in_memory();
    // Finding 1: <= / >= must compare the first field strictly.
    assert_eq!(cell(&rows(&e, "SELECT (1,2) <= (1,1)"), 0, 0), "f");
    assert_eq!(cell(&rows(&e, "SELECT (1,2) >= (1,3)"), 0, 0), "f");
    assert_eq!(cell(&rows(&e, "SELECT (1,2) <= (2,0)"), 0, 0), "t");
    assert_eq!(cell(&rows(&e, "SELECT (1,2) >= (0,9)"), 0, 0), "t");
    assert_eq!(cell(&rows(&e, "SELECT ROW(1,2) <= ROW(1,2)"), 0, 0), "t");
    assert_eq!(cell(&rows(&e, "SELECT (NULL,2) < (NULL,3)"), 0, 0), "NULL");
}

#[test]
fn between_symmetric_in_every_query_position() {
    let e = Engine::in_memory();
    seed(&e);
    // Finding 2: clause keywords after the upper bound used to be swallowed.
    assert_eq!(
        cell(&rows(&e, "SELECT 5 BETWEEN SYMMETRIC 10 AND 1 AS x"), 0, 0),
        "t"
    );
    assert_eq!(
        cell(
            &rows(&e, "SELECT 1 BETWEEN SYMMETRIC 0 AND 2 FROM t LIMIT 1"),
            0,
            0
        ),
        "t"
    );
    // Range [5,20]: 5, 10 and 20 match, 3 does not. ORDER BY qty LIMIT 1
    // therefore returns 5. (The review harness hardcodes 3 here, which
    // contradicts its own model's pg_between_symmetric(3,20,5) = False.)
    assert_eq!(
        rows(
            &e,
            "SELECT qty FROM t WHERE qty BETWEEN SYMMETRIC 20 AND 5 ORDER BY qty LIMIT 1"
        ),
        vec![vec![Some("5".into())]]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT 1 WHERE 1 BETWEEN SYMMETRIC 0 AND 2 AND 2 BETWEEN SYMMETRIC 1 AND 3"
        ),
        vec![vec![Some("1".into())]]
    );
    // Finding 4: a NULL bound takes the CASE ELSE branch and yields false.
    assert_eq!(
        cell(&rows(&e, "SELECT 5 BETWEEN SYMMETRIC NULL AND 10"), 0, 0),
        "f"
    );
    assert_eq!(
        cell(&rows(&e, "SELECT 5 BETWEEN SYMMETRIC 1 AND NULL"), 0, 0),
        "f"
    );
    // Finding 3: a missing bound is a clean error, never a panic.
    assert!(e.execute("SELECT 1 BETWEEN SYMMETRIC 1 AND").is_err());
    assert!(e.execute("SELECT 1 BETWEEN SYMMETRIC NULL").is_err());
}

#[test]
fn similar_to_and_like_escape_semantics() {
    let e = Engine::in_memory();
    // Finding 5: the escaped escape character must be reproduced.
    assert_eq!(
        cell(&rows(&e, "SELECT '!' SIMILAR TO '!!' ESCAPE '!'"), 0, 0),
        "t"
    );
    assert_eq!(
        cell(&rows(&e, "SELECT '%' SIMILAR TO '%%' ESCAPE '%'"), 0, 0),
        "t"
    );
    assert_eq!(
        cell(&rows(&e, "SELECT '\\' SIMILAR TO '\\\\' ESCAPE '\\'"), 0, 0),
        "t"
    );
    // Finding 6: ESCAPE '' disables escaping as PostgreSQL does. `_` is
    // still a one-character wildcard, so 'a_b' needs three characters;
    // 'ab' cannot match it. (The review harness hardcodes true here,
    // contradicted by its own model, which rejects ESCAPE '' outright.)
    assert_eq!(
        cell(&rows(&e, "SELECT 'abc' LIKE 'a_c' ESCAPE ''"), 0, 0),
        "t"
    );
    assert_eq!(
        cell(&rows(&e, "SELECT 'ab' SIMILAR TO 'a_b' ESCAPE ''"), 0, 0),
        "f"
    );
    assert_eq!(
        cell(&rows(&e, "SELECT 'ab' SIMILAR TO 'a%' ESCAPE ''"), 0, 0),
        "t"
    );
    // An ordinary non-backslash escape still escapes wildcards.
    assert_eq!(
        cell(&rows(&e, r"SELECT 'a_c%d' LIKE 'a!_c!%d' ESCAPE '!'"), 0, 0),
        "t"
    );
    assert!(e.execute("SELECT 'a' LIKE 'a' ESCAPE 'xy'").is_err());
}

#[test]
fn overlay_rejects_start_below_one() {
    let e = Engine::in_memory();
    // Finding 7: out-of-range-below start is an error, not a clamp.
    assert!(e
        .execute("SELECT overlay('abcdef' PLACING 'X' FROM 0)")
        .is_err());
    assert!(e
        .execute("SELECT overlay('abcdef' PLACING 'X' FROM -1)")
        .is_err());
    assert_eq!(
        cell(
            &rows(&e, "SELECT overlay('abcdef' PLACING 'X' FROM 99)"),
            0,
            0
        ),
        "abcdefX"
    );
    assert_eq!(
        cell(
            &rows(&e, "SELECT overlay('abcdef' PLACING 'X' FROM 2 FOR 3)"),
            0,
            0
        ),
        "aXef"
    );
}

#[test]
fn pivot_over_cte_and_subquery_with_double_group_key() {
    let e = Engine::in_memory();
    seed(&e);
    // Finding 8: the mixed TEXT/SYMBOL + DOUBLE group key used to reach
    // the packed grouping kernel and fail internally. It must at least
    // produce rows without an internal error, matching the direct pivot.
    let direct = rows(
        &e,
        "SELECT d, a FROM t PIVOT (sum(qty) FOR sym IN ('AAPL' AS a)) ORDER BY d",
    );
    let cte = rows(
        &e,
        "WITH c AS (SELECT * FROM t) SELECT d, a FROM c \
         PIVOT (sum(qty) FOR sym IN ('AAPL' AS a)) ORDER BY d",
    );
    let sub = rows(
        &e,
        "SELECT d, a FROM (SELECT * FROM t) s \
         PIVOT (sum(qty) FOR sym IN ('AAPL' AS a)) ORDER BY d",
    );
    assert_eq!(cte, direct, "CTE pivot must match direct pivot");
    assert_eq!(sub, direct, "subquery pivot must match direct pivot");
    assert!(!cte.is_empty());
}

#[test]
fn pivot_null_in_list_matches_null_rows() {
    let e = Engine::in_memory();
    seed(&e);
    // Finding 9: NULL in the pivot IN list must match the NULL pivot value.
    let got = rows(
        &e,
        "SELECT d, n FROM t PIVOT (sum(qty) FOR sym IN (NULL AS n)) ORDER BY d",
    );
    assert_eq!(
        got,
        vec![
            vec![Some("m".into()), None],
            vec![Some("m".into()), None],
            vec![Some("m".into()), None],
            vec![Some("t".into()), Some("3".into())],
        ]
    );
}

#[test]
fn format_numeric_conversion_errors_instead_of_guessing() {
    let e = Engine::in_memory();
    // Finding 10: a failed integer conversion must not emit an empty string.
    assert!(e.execute("SELECT format('%d', 'x')").is_err());
    assert!(e.execute("SELECT format('%.2d', 'x')").is_err());
    assert!(e.execute("SELECT format('%f', 'x')").is_err());
    assert_eq!(
        cell(&rows(&e, "SELECT format('%s-%d', 'x', 5)"), 0, 0),
        "x-5"
    );
}

#[test]
fn garbage_new_syntax_never_panics() {
    let e = Engine::in_memory();
    seed(&e);
    let prefixes = [
        "SELECT * FROM t PIVOT (",
        "SELECT * FROM w UNPIVOT (",
        "SELECT 1 BETWEEN SYMMETRIC",
        "SELECT 1 ORDER BY 1 USING",
        "EXPLAIN (",
        "PIVOT t ON",
    ];
    let suffixes = [
        "",
        ")",
        "()",
        ",",
        "(",
        "'",
        "NULL",
        " AND",
        " AND ",
        " AND 1",
        " AS",
        " FROM t",
        " ORDER BY",
        " LIMIT",
        " USING <",
        " IN (ANY)",
        " IN ('A'",
        " FOR sym IN (a,))",
        " '%' ESCAPE '\\'",
        " 1 AND 2 AND 3",
        " 2 PERCENT",
        " '😀😀'",
    ];
    // Deterministic cross-product of short adversarial fragments: a
    // panic (the review's finding 3) aborts this test.
    let mut n = 0usize;
    for p in prefixes {
        for s in suffixes {
            let sql = format!("{p}{s}");
            let _ = e.execute(&sql);
            n += 1;
        }
    }
    assert!(n >= 100, "generated {n} cases");
    // The connection/engine remains usable after all of them.
    assert_eq!(rows(&e, "SELECT 1").len(), 1);
}
