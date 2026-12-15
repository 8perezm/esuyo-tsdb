//! Memory-limit behaviour: oversized materialising queries fail with a
//! clear `ResultTooLarge` error (SQLSTATE 53200 over the wire) while the
//! engine/server keeps serving reads and writes.
//!
//! These tests are deliberately small (a few tens of thousands of rows)
//! — they exercise the same allocation points the multi-million-row
//! queries hit, without making CI use gigabytes.

use std::sync::Arc;

use esuyo_tsdb::{Engine, EngineOptions, Error, QueryResult};

fn load(engine: &Engine, rows: usize) {
    engine
        .execute("CREATE TABLE ml (k LONG, v LONG)")
        .expect("create table");
    const BATCH: usize = 1_000;
    let mut loaded = 0usize;
    while loaded < rows {
        let n = BATCH.min(rows - loaded);
        let mut sql = String::with_capacity(n * 24 + 32);
        sql.push_str("INSERT INTO ml VALUES ");
        for i in 0..n {
            if i > 0 {
                sql.push(',');
            }
            let k = (loaded + i) as i64;
            let v = (k * 2_654_435_761).wrapping_add(101) & 0x7fff_ffff;
            sql.push_str(&format!("({k},{v})"));
        }
        match engine.execute(&sql) {
            Ok(QueryResult::Command { .. }) => {}
            other => panic!("insert failed: {other:?}"),
        }
        loaded += n;
    }
}

fn rows(engine: &Engine, sql: &str) -> usize {
    match engine.execute(sql).expect("query") {
        QueryResult::Rows(rs) => rs.row_count(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn scalar(engine: &Engine, sql: &str) -> i64 {
    match engine.execute(sql).expect("query") {
        QueryResult::Rows(rs) => rs.to_text_rows()[0][0]
            .as_deref()
            .expect("non-null scalar")
            .parse()
            .expect("integer scalar"),
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn defaults_are_enabled_and_sensible() {
    let opts = EngineOptions::default();
    assert!(
        opts.query_memory_limit_bytes >= 64 * 1024 * 1024,
        "default per-query budget should be meaningful: {}",
        opts.query_memory_limit_bytes
    );
    assert!(
        opts.total_memory_limit_bytes >= opts.query_memory_limit_bytes,
        "total budget should not be smaller than one query's budget"
    );
    assert!(
        opts.total_memory_limit_bytes <= 8 * 1024 * 1024 * 1024,
        "default total budget should stay within the test host cap"
    );
}

#[test]
fn huge_order_by_is_rejected_before_materialising() {
    let engine = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 100_000,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    load(&engine, 20_000);

    let err = engine
        .execute("SELECT k, v FROM ml ORDER BY v")
        .expect_err("oversized ORDER BY must fail");
    match &err {
        Error::ResultTooLarge(msg) => {
            assert!(msg.contains("per-query limit"), "unexpected message: {msg}");
            assert!(msg.contains("bytes"), "unexpected message: {msg}");
        }
        other => panic!("expected ResultTooLarge, got {other:?}"),
    }
}

#[test]
fn offending_query_does_not_stop_writes_or_small_reads() {
    let engine = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 100_000,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    load(&engine, 20_000);
    assert!(engine.execute("SELECT k, v FROM ml ORDER BY v").is_err());

    // INSERTs keep flowing, and a small query still succeeds.
    engine
        .execute("INSERT INTO ml VALUES (100000, 7), (100001, 8)")
        .expect("insert after rejection");
    assert_eq!(scalar(&engine, "SELECT count(*) FROM ml"), 20_002);
    assert_eq!(rows(&engine, "SELECT 1 AS one"), 1);

    // A second oversized query is rejected too (budget was released).
    assert!(engine.execute("SELECT k, v FROM ml ORDER BY v").is_err());
}

#[test]
fn high_cardinality_group_by_is_rejected_but_small_group_by_is_not() {
    let engine = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 200_000,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    load(&engine, 20_000);

    // One group per row: the group hash map alone blows the budget.
    let err = engine
        .execute("SELECT k, count(*) FROM ml GROUP BY k")
        .expect_err("high-cardinality GROUP BY must fail");
    assert!(matches!(err, Error::ResultTooLarge(_)), "{err:?}");

    // A two-group aggregate over the same rows stays cheap and works.
    assert_eq!(
        rows(&engine, "SELECT k % 2 AS g, count(*) FROM ml GROUP BY g"),
        2
    );
    // Even a full-table count is cheap: no per-scanned-row charge.
    assert_eq!(rows(&engine, "SELECT count(*) FROM ml"), 1);
}

#[cfg(feature = "server")]
mod wire {
    use super::*;
    use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
    use tokio_postgres::{Client, Config, NoTls, SimpleQueryMessage};

    async fn setup(query_limit: u64) -> (Client, ServerHandle) {
        let engine = Arc::new(Engine::in_memory());
        engine
            .execute("CREATE TABLE ml (k LONG, v LONG)")
            .expect("create");
        let mut sql = String::from("INSERT INTO ml VALUES ");
        for i in 0..20_000i64 {
            if i > 0 {
                sql.push(',');
            }
            sql.push_str(&format!(
                "({i},{})",
                (i * 2_654_435_761).rem_euclid(1 << 30)
            ));
        }
        engine.execute(&sql).expect("insert");

        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            query_memory_limit_bytes: query_limit,
            ..PgConfig::default()
        };
        let server = start(engine, cfg).await.expect("start pg");
        let addr = server.local_addr();
        let mut cfg = Config::new();
        cfg.host("127.0.0.1")
            .port(addr.port())
            .user("esuyo")
            .dbname("esuyo");
        let (client, connection) = cfg.connect(NoTls).await.expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        (client, server)
    }

    #[tokio::test]
    async fn oversized_query_returns_53200_and_connection_stays_usable() {
        let (client, _server) = setup(100_000).await;

        // Big ORDER BY is a materialising shape: it must be refused with
        // SQLSTATE 53200, not take down the server.
        let err = client
            .simple_query("SELECT k, v FROM ml ORDER BY v")
            .await
            .expect_err("oversized query must return an ErrorResponse");
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("53200"),
            "unexpected error: {err:?}"
        );
        let msg = err
            .as_db_error()
            .map(|e| e.message().to_string())
            .unwrap_or_default();
        assert!(
            msg.contains("per-query limit") || msg.contains("total memory limit"),
            "{msg}"
        );

        // Same connection: a write and a small read still work.
        client
            .simple_query("INSERT INTO ml VALUES (100000, 7)")
            .await
            .expect("INSERT after 53200");
        let count = client
            .query_one("SELECT count(*) FROM ml", &[])
            .await
            .expect("small read after 53200");
        let n: i64 = count.get(0);
        assert_eq!(n, 20_001);

        // Per-session override: disabling the guard lets the big query
        // through, proving the limit is configurable from the wire.
        client
            .simple_query("SET esuyo_query_memory_limit = '0'")
            .await
            .expect("SET");
        let msgs = client
            .simple_query("SELECT k, v FROM ml ORDER BY v")
            .await
            .expect("big query with guard disabled");
        assert!(
            msgs.iter().any(|m| matches!(m, SimpleQueryMessage::Row(_))),
            "expected data rows with the guard disabled"
        );
    }
}
