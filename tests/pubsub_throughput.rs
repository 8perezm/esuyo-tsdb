//! INSERT-throughput regression for live subscriptions (PUBSUB design §11).
//!
//! The feed is off the write path: a subscriber that never drains its
//! bounded channel must not slow a publisher. This test measures a baseline
//! batch and the same batch with a stalled subscriber attached, prints both
//! rates, and asserts only a loose bound so it is stable under CI noise.

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::Instant;

use esuyo_tsdb::pg::{start, AuthMode, PgConfig};
use esuyo_tsdb::{Engine, EngineOptions, ReplConfig, ReplState, Role, WalSync};
use tokio_postgres::{Client, NoTls};

fn engine(root: &std::path::Path) -> Arc<Engine> {
    let rcfg = ReplConfig {
        node_id: "pubsub-throughput".to_string(),
        initial_role: Some(Role::Leader),
        wal_sync: WalSync::Always,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    Arc::new(
        Engine::open_with_options(
            root,
            EngineOptions {
                replication: Some(state),
                ..Default::default()
            },
        )
        .expect("open engine"),
    )
}

async fn server(engine: Arc<Engine>) -> (u16, esuyo_tsdb::pg::ServerHandle) {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let handle = start(engine, cfg).await.expect("start server");
    (handle.local_addr().port(), handle)
}

async fn connect(port: u16) -> Client {
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        NoTls,
    )
    .await
    .expect("connect");
    tokio::spawn(async move { conn.await.expect("conn task") });
    client
}

const ROWS: usize = 300;

async fn insert_batch(client: &Client, tag: &str, start: usize) {
    for i in start..start + ROWS {
        client
            .execute(
                &format!("INSERT INTO trades VALUES ('2026-12-11 10:00:00', '{tag}', {i}.5, {i})"),
                &[],
            )
            .await
            .expect("insert");
    }
}

#[tokio::test]
async fn stalled_subscriber_does_not_stall_writers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let eng = engine(dir.path());
    eng.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    let (port, server) = server(Arc::clone(&eng)).await;
    let writer = connect(port).await;

    // Baseline: no subscribers attached.
    let t0 = Instant::now();
    insert_batch(&writer, "base", 0).await;
    let base = t0.elapsed();

    // Attach a live subscriber that deliberately never reads the stream.
    // Its channel fills; the publisher must keep committing at full speed.
    let stalled = connect(port).await;
    let stmt = stalled
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let _stream = stalled.copy_out(&stmt).await.expect("copy_out");
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    let t1 = Instant::now();
    insert_batch(&writer, "sub", ROWS).await;
    let with_sub = t1.elapsed();

    let base_rps = ROWS as f64 / base.as_secs_f64();
    let sub_rps = ROWS as f64 / with_sub.as_secs_f64();
    eprintln!(
        "INSERT throughput: baseline {base_rps:.0} rows/s, stalled subscriber {sub_rps:.0} rows/s"
    );

    // A subscriber must not impose more than ~2.5x slowdown. Debugging builds
    // and fsync noise make a tighter bound flaky; the key claim is that the
    // feed never blocks the write path at all.
    assert!(
        with_sub.as_secs_f64() <= base.as_secs_f64() * 2.5 + 0.5,
        "subscriber stalled writers: base={base:?} with_sub={with_sub:?}"
    );
    drop(server);
}
