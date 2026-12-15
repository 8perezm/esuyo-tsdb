//! CREATE TABLE AS crash boundaries (standalone): the staging +
//! rename publish makes the statement all-or-nothing. Both fault
//! arms live in ONE test in their own binary because the batch
//! fault point is a process-global one-shot.

#![cfg(feature = "fault-inject")]

use esuyo_tsdb::{Engine, Error, QueryResult, Value};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn l(n: i64) -> Value {
    Value::Long(n)
}

#[test]
fn ctas_crash_boundaries_are_all_or_nothing() {
    // BEFORE the publish: abort whole — OR REPLACE target keeps its
    // old (keyed) contents; the staging orphan is cleaned at open.
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        ok(&engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(&engine, "INSERT INTO t VALUES (1, 10)");
        esuyo_tsdb::set_batch_fault(esuyo_tsdb::BATCH_FAULT_BEFORE_LOG);
        let err = engine
            .execute("CREATE OR REPLACE TABLE t AS SELECT 2 AS id, 20 AS v")
            .expect_err("injected pre-publish fault must error");
        assert!(
            matches!(err, Error::Io(_)),
            "expected injected Io fault, got {err:?}"
        );
    }
    {
        let engine = Engine::open(dir.path()).expect("reopen");
        assert_eq!(
            value_rows(&engine, "SELECT id, v FROM t"),
            vec![vec![l(1), l(10)]],
            "OR REPLACE target must keep its old rows after a pre-publish crash"
        );
        assert!(
            matches!(
                engine.execute("INSERT INTO t VALUES (1, 99)"),
                Err(Error::UniqueViolation(_))
            ),
            "old table must still be keyed"
        );
    }

    // AFTER the publish: committed whole — client sees
    // outcome-unknown, reopen shows the complete new table.
    let dir2 = tempfile::tempdir().expect("tempdir2");
    {
        let engine = Engine::open(dir2.path()).expect("open2");
        esuyo_tsdb::set_batch_fault(esuyo_tsdb::BATCH_FAULT_AFTER_LOG);
        let err = engine
            .execute("CREATE TABLE t AS SELECT 1 AS id, 10 AS v UNION ALL SELECT 2, 20")
            .expect_err("injected post-publish fault must error");
        assert!(
            matches!(err, Error::OutcomeUnknown(_)),
            "expected OutcomeUnknown, got {err:?}"
        );
    }
    let engine = Engine::open(dir2.path()).expect("reopen2");
    assert_eq!(
        value_rows(&engine, "SELECT id, v FROM t ORDER BY id"),
        vec![vec![l(1), l(10)], vec![l(2), l(20)]],
        "published CTAS must be wholly visible after reopen"
    );
}
