//! Zero sorts by value against numerics of a finer scale.

#![cfg(feature = "server")]

use esuyo_tsdb::{Engine, QueryResult, Value};

fn ok(engine: &Engine, sql: &str) {
    engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn one(engine: &Engine, sql: &str) -> String {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(v) => format!("{v:?}"),
            None => "<no rows>".into(),
        },
        other => panic!("{sql}: {other:?}"),
    }
}

fn as_bool(v: &str) -> bool {
    match v {
        "Bool(true)" => true,
        "Bool(false)" => false,
        other => panic!("unexpected boolean {other:?}"),
    }
}

/// A zero at scale 2 (`0.00`) must compare *less than* a positive value at
/// scale 4 (`0.0001`). It does not: the comparison says `0.00 > 0.0001`.
#[test]
fn zero_numeric_compares_greater_than_finer_scale_positive() {
    let engine = Engine::in_memory();
    assert_eq!(
        one(
            &engine,
            "SELECT CAST('0.00' AS NUMERIC(10,2)) < CAST('0.0001' AS NUMERIC(38,4))"
        ),
        "Bool(true)",
        "0.00 < 0.0001 must be true"
    );
    assert_eq!(
        one(
            &engine,
            "SELECT CAST('0.00' AS NUMERIC(10,2)) > CAST('0.0001' AS NUMERIC(38,4))"
        ),
        "Bool(false)",
        "0.00 > 0.0001 must be false"
    );
    assert!(!as_bool(&one(
        &engine,
        "SELECT CAST('0.00' AS NUMERIC(10,2)) = CAST('0.0001' AS NUMERIC(38,4))"
    )));
}

/// On a disk/WAL engine the same bad predicate silently leaves rows that
/// should have been deleted: a plain differential against a clean table
/// holding only the survivors fails.
#[test]
fn delete_does_not_remove_zero_vs_finer_scale_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("disk engine");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, a NUMERIC(10,2), b NUMERIC(38,4))",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', '0.00', '0.0001')",
    );
    let deleted = match engine.execute("DELETE FROM t WHERE a < b").expect("delete") {
        QueryResult::Command { rows_affected, .. } => rows_affected,
        other => panic!("{other:?}"),
    };
    assert_eq!(deleted, 1, "0.00 < 0.0001, so the row must be deleted");
    let left = match engine.execute("SELECT COUNT(*) FROM t").expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    };
    assert_eq!(left, 0, "the deleted row is still present");
}
