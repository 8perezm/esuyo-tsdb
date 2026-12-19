//! Materialized-view refresh crash boundaries (standalone disk
//! engine): a refresh publishes by atomically swapping the
//! catalog handle to a freshly built staging generation, so a
//! crash before the publish keeps the OLD contents readable and a
//! crash after it keeps the NEW contents — never a partial view.
//! Both fault arms run sequentially in ONE test in their own
//! binary because the batch fault point is a process-global
//! one-shot (same pattern as `keyed_ctas_crash.rs`).

#![cfg(feature = "fault-inject")]

use esuyo_tsdb::{Engine, Error, QueryResult, Value};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => {
            let mut rows = rs.to_text_rows();
            rows.sort();
            rows
        }
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn v(n: i64) -> Value {
    Value::Long(n)
}

#[test]
fn refresh_crash_boundaries_are_all_or_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    // A non-bucket GROUP BY shape: refresh always takes the full
    // staging+publish path (the incremental path's internal CTAS
    // would consume the one-shot fault and fall back, which is
    // correct behaviour but not what this test can observe).
    let expected_live =
        |engine: &Engine| text_rows(engine, "SELECT sym, SUM(qty), COUNT(*) FROM t GROUP BY sym");

    // Generation 1: create the matview over the initial rows.
    {
        let engine = Engine::open(dir.path()).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
        );
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:15:00', 'AAA', 100.0, 5)",
        );
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:45:00', 'BBB', 110.0, 7)",
        );
        ok(
            &engine,
            "CREATE MATERIALIZED VIEW mv AS SELECT sym, SUM(qty), COUNT(*) FROM t GROUP BY sym",
        );
    }

    // BEFORE_LOG arm: the refresh computes + builds staging, then
    // the injected fault aborts before the publish swap. The old
    // generation must keep serving reads, in this process and
    // after reopen (the staging orphan is discovery-cleaned).
    {
        let engine = Engine::open(dir.path()).expect("reopen 1");
        let before = text_rows(&engine, "SELECT * FROM mv");
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:05:00', 'CCC', 90.0, 11)",
        );
        let live_now = expected_live(&engine);
        assert_ne!(
            before, live_now,
            "test setup: append must change the live result"
        );

        esuyo_tsdb::set_batch_fault(esuyo_tsdb::BATCH_FAULT_BEFORE_LOG);
        let err = engine
            .execute("REFRESH MATERIALIZED VIEW mv")
            .expect_err("injected pre-publish fault must error");
        assert!(
            matches!(err, Error::Io(_)),
            "expected Io fault, got {err:?}"
        );
        assert_eq!(
            text_rows(&engine, "SELECT * FROM mv"),
            before,
            "pre-publish crash must keep the old generation readable"
        );
    }
    {
        let engine = Engine::open(dir.path()).expect("reopen 2");
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 11:15:00', 'AAA', 95.0, 3)",
        );
        let live_now = expected_live(&engine);
        ok(&engine, "REFRESH MATERIALIZED VIEW mv");
        assert_eq!(
            text_rows(&engine, "SELECT * FROM mv"),
            live_now,
            "clean refresh after reopen must publish the new generation"
        );
    }

    // AFTER_LOG arm: the publish record is durable + applied, so
    // the statement reports OutcomeUnknown but the NEW generation
    // is in effect (and survives reopen) — never a torn mix.
    {
        let engine = Engine::open(dir.path()).expect("reopen 3");
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 11:45:00', 'CCC', 99.0, 13)",
        );
        let live_now = expected_live(&engine);
        esuyo_tsdb::set_batch_fault(esuyo_tsdb::BATCH_FAULT_AFTER_LOG);
        let err = engine
            .execute("REFRESH MATERIALIZED VIEW mv")
            .expect_err("injected post-publish fault must error");
        assert!(
            matches!(err, Error::OutcomeUnknown(_)),
            "expected OutcomeUnknown, got {err:?}"
        );
        assert_eq!(
            text_rows(&engine, "SELECT * FROM mv"),
            live_now,
            "post-publish crash must keep the new generation"
        );
        // Sanity: a plain count still agrees with the source.
        let rows = match ok(&engine, "SELECT COUNT(*) FROM t") {
            QueryResult::Rows(rs) => rs.rows(),
            other => panic!("count: {other:?}"),
        };
        assert_eq!(rows, vec![vec![v(5)]]);
    }
    {
        let engine = Engine::open(dir.path()).expect("reopen 4");
        assert_eq!(
            text_rows(&engine, "SELECT * FROM mv"),
            expected_live(&engine),
            "new generation must survive reopen after post-publish crash"
        );
    }
}
