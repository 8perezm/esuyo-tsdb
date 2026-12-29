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
    arm_delete_pause_for, arm_update_pause_for, delete_pause_reached, release_delete_pause,
    release_update_pause, update_pause_reached, Database, Engine, EngineOptions, QueryResult,
    ReplConfig, ReplState,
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

fn count(engine: &Engine, table: &str, where_sym: Option<&str>) -> i64 {
    let q = match where_sym {
        Some(s) => format!("SELECT COUNT(*) FROM {table} WHERE sym = '{s}'"),
        None => format!("SELECT COUNT(*) FROM {table}"),
    };
    match engine.execute(&q).expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

async fn copy(engine: Arc<Engine>, state: Arc<ReplState>, table: &'static str, data: &'static str) {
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
    let port = server.local_addr().port();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        tokio_postgres::NoTls,
    )
    .await
    .expect("connect");
    let connection = tokio::spawn(connection);
    let sink = client
        .copy_in::<_, bytes::Bytes>(&format!("COPY {table} FROM STDIN"))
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
    // Unique table name per test: the delete-pause arm is process-global
    // and keyed by table name, so a same-named table in the parallel
    // pgwire test could consume this test's arm (the FULL failure:
    // DELETE reported 5 rows, expected 4).
    const TABLE: &str = "pause_scan_t";
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = open(dir.path());
    engine
        .execute(&format!(
            "CREATE TABLE {TABLE} (ts TIMESTAMP, sym SYMBOL, px DOUBLE)"
        ))
        .expect("create");
    // Four rows match the predicate at statement start.
    for i in 0..8 {
        engine
            .execute(&format!(
                "INSERT INTO {TABLE} VALUES ('2026-12-11 10:{:02}:00', '{}', {})",
                i,
                if i < 4 { "A" } else { "B" },
                100.0 + i as f64
            ))
            .expect("insert");
    }
    assert_eq!(count(&engine, TABLE, None), 8);
    assert_eq!(count(&engine, TABLE, Some("A")), 4);

    arm_delete_pause_for(TABLE);
    let eng = Arc::clone(&engine);
    let delete_thread =
        std::thread::spawn(move || eng.execute(&format!("DELETE FROM {TABLE} WHERE sym = 'A'")));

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
        .execute(&format!(
            "INSERT INTO {TABLE} VALUES ('2026-12-11 11:00:00', 'A', 500.0)"
        ))
        .expect("insert during scan");
    // COPY must COMPLETE (chunks landed and committed) while the
    // scan is paused. Awaiting completion is stricter than the old
    // segment-file poll: that proxy assumed landed `.seg-*` staging
    // persists until release, which held only while a DELETE took
    // the delete guard for its whole scan (the COPY commit then
    // serialized behind it). The #382 deferred guard is taken only
    // in the bounded commit closure, so the COPY commit lands
    // inside the pause and consumes its segment files almost
    // immediately — a visibility poll races the merge. If the flow
    // regresses (COPY stalls behind the scan), the bounded await
    // fails here, before release.
    let mut copy_task = tokio::spawn(copy(
        Arc::clone(&engine),
        Arc::clone(&state),
        TABLE,
        "2026-12-11 12:00:00\tA\t1\n2026-12-11 12:00:01\tA\t2\n2026-12-11 12:00:02\tA\t3\n",
    ));
    match tokio::time::timeout(Duration::from_secs(15), &mut copy_task).await {
        Ok(joined) => joined.expect("copy task"),
        Err(_) => {
            release_delete_pause();
            let _ = delete_thread.join();
            panic!("COPY did not complete while the DELETE scan was paused");
        }
    }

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
    assert_eq!(count(&engine, TABLE, None), 8 - 4 + 1 + 3);
    assert_eq!(
        count(&engine, TABLE, Some("A")),
        4,
        "a post-snapshot row was deleted"
    );
}

/// UPDATE twin of `inserts_and_copy_flow_during_delete_scan`: the
/// after-snapshot pause parks the UPDATE scan; INSERT and COPY
/// (chunks landed and committed) must complete inside the pause,
/// and the UPDATE must then touch exactly its snapshot rows —
/// rows committed after the snapshot keep their written values.
#[tokio::test(flavor = "multi_thread")]
async fn copy_and_insert_flow_during_update_scan() {
    // Unique table name (see inserts_and_copy_flow_during_delete_scan).
    const TABLE: &str = "upd_pause_t";
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = open(dir.path());
    engine
        .execute(&format!(
            "CREATE TABLE {TABLE} (ts TIMESTAMP, sym SYMBOL, px DOUBLE)"
        ))
        .expect("create");
    for i in 0..8 {
        engine
            .execute(&format!(
                "INSERT INTO {TABLE} VALUES ('2026-12-11 10:{:02}:00', '{}', {})",
                i,
                if i < 4 { "A" } else { "B" },
                100.0 + i as f64
            ))
            .expect("insert");
    }
    assert_eq!(count(&engine, TABLE, None), 8);
    assert_eq!(count(&engine, TABLE, Some("A")), 4);

    arm_update_pause_for(TABLE);
    let eng = Arc::clone(&engine);
    let update_thread = std::thread::spawn(move || {
        eng.execute(&format!("UPDATE {TABLE} SET px = 999 WHERE sym = 'A'"))
    });

    let deadline = Instant::now() + Duration::from_secs(15);
    while !update_pause_reached() {
        assert!(
            Instant::now() < deadline,
            "UPDATE never reached its pause point"
        );
        std::thread::sleep(Duration::from_millis(1));
    }

    // Both writers must complete while the scan is paused. Their
    // rows match the UPDATE predicate too, so a scan that
    // mistakenly included them would rewrite rows it must leave
    // alone (asserted by value below).
    engine
        .execute(&format!(
            "INSERT INTO {TABLE} VALUES ('2026-12-11 11:00:00', 'A', 500.0)"
        ))
        .expect("insert during scan");
    let mut copy_task = tokio::spawn(copy(
        Arc::clone(&engine),
        Arc::clone(&state),
        TABLE,
        "2026-12-11 12:00:00\tA\t1\n2026-12-11 12:00:01\tA\t2\n2026-12-11 12:00:02\tA\t3\n",
    ));
    match tokio::time::timeout(Duration::from_secs(15), &mut copy_task).await {
        Ok(joined) => joined.expect("copy task"),
        Err(_) => {
            release_update_pause();
            let _ = update_thread.join();
            panic!("COPY did not complete while the UPDATE scan was paused");
        }
    }

    release_update_pause();
    match update_thread.join().expect("update thread") {
        Ok(QueryResult::Command { tag, rows_affected }) => {
            assert_eq!(tag, "UPDATE");
            assert_eq!(
                rows_affected, 4,
                "UPDATE touched rows inserted after its snapshot"
            );
        }
        other => panic!("unexpected UPDATE result: {other:?}"),
    }

    assert_eq!(count(&engine, TABLE, None), 12);
    assert_eq!(
        count(&engine, TABLE, Some("A")),
        8,
        "an 'A' row written during the scan was lost"
    );
    assert_eq!(count(&engine, TABLE, Some("B")), 4);
    // Snapshot 'A' rows carry the new value; every row written
    // during the scan keeps exactly the value it was written with.
    let px_a: Vec<f64> = match engine
        .execute(&format!(
            "SELECT px FROM {TABLE} WHERE sym = 'A' ORDER BY px"
        ))
        .expect("select A px")
    {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .map(|r| match r.first() {
                Some(esuyo_tsdb::Value::Float(v)) => *v,
                other => panic!("unexpected px {other:?}"),
            })
            .collect(),
        other => panic!("unexpected SELECT result: {other:?}"),
    };
    assert_eq!(
        px_a,
        vec![1.0, 2.0, 3.0, 500.0, 999.0, 999.0, 999.0, 999.0],
        "UPDATE rewrote a post-snapshot row (or missed a snapshot row)"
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
            // Distinct table name (see inserts_and_copy_flow_during_delete_scan):
            // its DELETE must never consume the other test's pause arm.
            const TABLE: &str = "delconc_pg_t";
            client
                .execute(
                    &format!("CREATE TABLE {TABLE} (ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
                    &[],
                )
                .await
                .expect("create");
            for i in 0..6 {
                client
                    .execute(
                        &format!(
                            "INSERT INTO {TABLE} VALUES ('2026-12-11 10:{:02}:00', 'A', {}.0)",
                            i, i
                        ),
                        &[],
                    )
                    .await
                    .expect("insert");
            }
            let pg_count = || async {
                let row = client
                    .query_one(&format!("SELECT COUNT(*) FROM {TABLE}"), &[])
                    .await
                    .expect("count");
                let v: i64 = row.get(0);
                v
            };
            assert_eq!(pg_count().await, 6);
            let tag = client
                .execute(&format!("DELETE FROM {TABLE} WHERE sym = 'A'"), &[])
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
        count(&reopened, "delconc_pg_t", None),
        0,
        "pgwire DELETE did not survive restart"
    );
}
