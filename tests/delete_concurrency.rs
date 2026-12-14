//! A DELETE scan holds no lock that INSERT or COPY needs (design §11).
//! Pause the scan after its statement snapshot, then prove both writers
//! make progress and their rows survive the DELETE even when they match
//! its predicate (they sit beyond the captured `snapshot_end`).

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    arm_delete_pause_for, delete_pause_reached, release_delete_pause, Database, Engine,
    EngineOptions, QueryResult, ReplConfig, ReplState,
};
use futures::SinkExt;

fn open(root: &std::path::Path) -> (Arc<Engine>, Arc<ReplState>) {
    let _ = Database::lock_data_dir(root);
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: "leader".into(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open");
    (Arc::new(engine), state)
}

fn count(engine: &Engine, where_sym: Option<&str>) -> i64 {
    let q = match where_sym {
        Some(s) => format!("SELECT COUNT(*) FROM t WHERE sym = '{s}'"),
        None => "SELECT COUNT(*) FROM t".to_string(),
    };
    match engine.execute(&q).expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

async fn copy(engine: &Arc<Engine>, state: &Arc<ReplState>, data: &'static str) {
    let server = pg_start(
        Arc::clone(engine),
        PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".into(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 5,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(Arc::clone(state)),
            copy_chunk_rows: 2,
            result_memory_limit_bytes: 0,
            ..Default::default()
        },
    )
    .await
    .expect("pg start");
    let port = server.local_addr().port();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        tokio_postgres::NoTls,
    )
    .await
    .expect("connect");
    let connection = tokio::spawn(connection);
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY t FROM STDIN")
        .await
        .expect("copy");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from_static(data.as_bytes()))
        .await
        .expect("send");
    sink.finish().await.expect("finish");
    drop(client);
    let _ = connection.await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn inserts_and_copy_flow_during_delete_scan() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = open(dir.path());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    // Four rows match the predicate at statement start.
    for i in 0..8 {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{:02}:00', '{}', {})",
                i,
                if i < 4 { "A" } else { "B" },
                100.0 + i as f64
            ))
            .expect("insert");
    }
    assert_eq!(count(&engine, None), 8);
    assert_eq!(count(&engine, Some("A")), 4);

    arm_delete_pause_for("t");
    let eng = Arc::clone(&engine);
    let delete_thread = std::thread::spawn(move || eng.execute("DELETE FROM t WHERE sym = 'A'"));

    let deadline = Instant::now() + Duration::from_secs(15);
    while !delete_pause_reached() {
        assert!(
            Instant::now() < deadline,
            "DELETE never reached its pause point"
        );
        std::thread::sleep(Duration::from_millis(1));
    }

    // Both writers must complete while the scan is paused. Their rows
    // carry `sym = 'A'` too, so a scan that mistakenly included them
    // would delete rows it must have left alone.
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 11:00:00', 'A', 500.0)")
        .expect("insert during scan");
    copy(
        &engine,
        &state,
        "2026-12-11 12:00:00\tA\t1\n2026-12-11 12:00:01\tA\t2\n2026-12-11 12:00:02\tA\t3\n",
    )
    .await;

    release_delete_pause();
    match delete_thread.join().expect("delete thread") {
        Ok(QueryResult::Command { tag, rows_affected }) => {
            assert_eq!(tag, "DELETE");
            assert_eq!(
                rows_affected, 4,
                "DELETE counted rows inserted after its snapshot"
            );
        }
        other => panic!("unexpected DELETE result: {other:?}"),
    }

    // The four pre-snapshot 'A' rows are gone; every row written during
    // the scan survives.
    assert_eq!(count(&engine, None), 8 - 4 + 1 + 3);
    assert_eq!(
        count(&engine, Some("A")),
        4,
        "a post-snapshot row was deleted"
    );
}

/// The exact reported failure: a server with a data directory always has
/// a manual-mode leader + WAL, so DELETE used to be refused over pgwire.
/// Drive it through a real PG connection and check the tag and restart.
#[tokio::test(flavor = "multi_thread")]
async fn pgwire_delete_on_server_like_engine() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = open(dir.path());
    {
        let server = pg_start(
            Arc::clone(&engine),
            PgConfig {
                listen: "127.0.0.1:0".parse().expect("listen"),
                user: "esuyo".into(),
                password: None,
                auth: AuthMode::Trust,
                max_connections: 5,
                idle_timeout_secs: 0,
                statement_timeout_ms: 0,
                max_message_bytes: 16 * 1024 * 1024,
                log_queries: false,
                replication: Some(Arc::clone(&state)),
                copy_chunk_rows: 2,
                result_memory_limit_bytes: 0,
                ..Default::default()
            },
        )
        .await
        .expect("pg start");
        let p = server.local_addr().port();
        // Keep the server alive for the duration of the awaits below by
        // storing it in the engine slot temporarily is impossible; use a
        // scoped task instead (see the client work inside this block).
        {
            let (client, connection) = tokio_postgres::connect(
                &format!("host=127.0.0.1 port={p} user=esuyo dbname=esuyo"),
                tokio_postgres::NoTls,
            )
            .await
            .expect("connect");
            let connection = tokio::spawn(connection);
            client
                .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)", &[])
                .await
                .expect("create");
            for i in 0..6 {
                client
                    .execute(
                        &format!(
                            "INSERT INTO t VALUES ('2026-12-11 10:{:02}:00', 'A', {}.0)",
                            i, i
                        ),
                        &[],
                    )
                    .await
                    .expect("insert");
            }
            let pg_count = || async {
                let row = client
                    .query_one("SELECT COUNT(*) FROM t", &[])
                    .await
                    .expect("count");
                let v: i64 = row.get(0);
                v
            };
            assert_eq!(pg_count().await, 6);
            let tag = client
                .execute("DELETE FROM t WHERE sym = 'A'", &[])
                .await
                .expect("DELETE over pgwire must work on a server-like engine");
            assert_eq!(tag, 6);
            assert_eq!(pg_count().await, 0);
            drop(client);
            let _ = connection.await;
        }
        server.shutdown().await;
    }

    drop(state);
    drop(engine);
    let (reopened, _state) = open(dir.path());
    assert_eq!(
        count(&reopened, None),
        0,
        "pgwire DELETE did not survive restart"
    );
}
