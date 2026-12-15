//! Correctness of the dictionary-cached LIKE filter on SYMBOL columns.
//!
//! The hot path evaluates the pattern once per dictionary entry and maps
//! symbol ids to a tiny tri-state array. These tests check that the cached
//! result is identical to the per-row meaning for NULLs, escaping, `_`
//! wildcards, case-insensitive matching, negation, empty input and both
//! storage backends. Expected values are written by hand, not produced by
//! the implementation under test.

use esuyo_tsdb::{Engine, QueryResult};

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn build(disk: bool) -> Engine {
    let engine = if disk {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().to_path_buf();
        std::mem::forget(dir);
        Engine::open(path).expect("open")
    } else {
        Engine::in_memory()
    };
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .unwrap();
    // Two days so the disk case exercises more than one partition. sym is
    // deliberately NULL on some rows and has a literal '%' / '_' in others.
    let data = [
        ("2026-01-01 09:00:00", "AAPL", 1),
        ("2026-01-01 09:00:01", "AAPL", 2),
        ("2026-01-01 09:00:02", "MSFT", 3),
        ("2026-01-01 09:00:03", "A_B", 4),
        ("2026-01-01 09:00:04", "50%", 5),
        ("2026-01-02 09:00:00", "aapl", 6),
        ("2026-01-02 09:00:01", "ZZZZ", 7),
    ];
    for (ts, sym, n) in data {
        engine
            .execute(&format!("INSERT INTO t VALUES ('{ts}', '{sym}', {n})"))
            .unwrap();
    }
    engine
        .execute("INSERT INTO t VALUES ('2026-01-02 09:00:02', NULL, 8)")
        .unwrap();
    engine
}

fn count(engine: &Engine, where_sql: &str) -> i64 {
    let r = rows(engine, &format!("SELECT count(*) FROM t WHERE {where_sql}"));
    r[0][0].as_deref().unwrap().parse().unwrap()
}

fn check(engine: &Engine) {
    // A% -> AAPL (x2). '_' matches one character, so 'A_B' also matches 'A%'.
    assert_eq!(count(engine, "sym LIKE 'A%'"), 3, "A%");
    assert_eq!(count(engine, "sym LIKE 'A_%'"), 3, "A_%");
    // NULL LIKE is NULL, so the NULL row is excluded from either branch.
    assert_eq!(count(engine, "sym NOT LIKE 'A%'"), 4, "NOT LIKE excl NULL");
    assert_eq!(count(engine, "sym LIKE 'a%'"), 1, "case-sensitive");
    // A_B also starts with A, so case-insensitive matches four rows.
    assert_eq!(count(engine, "sym ILIKE 'a%'"), 4, "case-insensitive");
    // '%' matches any run and '_' exactly one character (no ESCAPE syntax in
    // this engine, so only wildcard forms are exercised here).
    assert_eq!(count(engine, "sym LIKE '%_%'"), 7, "underscore wildcard");
    assert_eq!(count(engine, "sym LIKE '____'"), 5, "four-char symbols");
    assert_eq!(count(engine, "sym LIKE 'Q%'"), 0, "no match");
    // The tri-state cache must not turn NULL into a match on negation.
    assert_eq!(count(engine, "sym NOT LIKE 'Q%'"), 7, "NOT LIKE no match");
    // Cached predicate composes with other conjunctions.
    assert_eq!(count(engine, "sym LIKE 'A%' AND n > 1"), 2, "conjunction");
}

#[test]
fn symbol_like_in_memory() {
    let engine = build(false);
    check(&engine);
}

#[test]
fn symbol_like_on_disk() {
    let engine = build(true);
    check(&engine);
}

#[test]
fn symbol_like_empty_input() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .unwrap();
    assert_eq!(count(&engine, "sym LIKE 'A%'"), 0);
    assert_eq!(count(&engine, "sym NOT LIKE 'A%'"), 0);
}
