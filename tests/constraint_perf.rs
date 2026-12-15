//! Best-effort before/after performance probe for constraint-free tables.
//!
//! Ignored by default; run with
//! `cargo test --all-features --test constraint_perf -- --ignored --nocapture`.
//! The very same file is built against the pre-change tree and the
//! post-change tree so the two numbers are directly comparable.

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::Instant;

use esuyo_tsdb::pg::{AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::Engine;
use futures::SinkExt;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Config, NoTls};

async fn setup() -> (Client, ServerHandle) {
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE perf (ts TIMESTAMP, sym SYMBOL, v LONG)")
        .expect("create");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg).await.expect("start");
    let addr = server.local_addr();
    let mut cc = Config::new();
    cc.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cc.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, server)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "bench: run with --ignored --nocapture"]
async fn copy_5m_and_single_insert() {
    let (client, _server) = setup().await;

    // --- COPY 5M rows (text format, streamed in chunks) ---
    const ROWS: usize = 5_000_000;
    const CHUNK: usize = 50_000;
    let start = Instant::now();
    let stmt = client
        .prepare("COPY perf FROM STDIN")
        .await
        .expect("prepare");
    let sink = client.copy_in(&stmt).await.expect("copy_in");
    tokio::pin!(sink);
    let mut sent = 0usize;
    let mut buf = String::with_capacity(CHUNK * 40);
    while sent < ROWS {
        let n = CHUNK.min(ROWS - sent);
        buf.clear();
        for i in 0..n {
            buf.push_str(&format!(
                "2026-12-11 10:00:00\tS{:04}\t{}\n",
                (sent + i) % 100,
                sent + i
            ));
        }
        sink.as_mut()
            .send(bytes::Bytes::copy_from_slice(buf.as_bytes()))
            .await
            .expect("send chunk");
        sent += n;
    }
    let copied = sink.as_mut().finish().await.expect("finish");
    let copy_elapsed = start.elapsed();
    assert_eq!(copied, ROWS as u64);
    println!(
        "COPY_5M: rows={} elapsed={:?} rate={:.0} rows/s",
        copied,
        copy_elapsed,
        ROWS as f64 / copy_elapsed.as_secs_f64()
    );

    // --- single-row INSERT throughput (parameterized) ---
    const INSERTS: usize = 20_000;
    let stmt = client
        .prepare_typed(
            "INSERT INTO perf VALUES ('2026-12-11 10:00:00', 'S0001', $1)",
            &[Type::INT8],
        )
        .await
        .expect("prepare insert");
    let start = Instant::now();
    for i in 0..INSERTS {
        client.execute(&stmt, &[&(i as i64)]).await.expect("insert");
    }
    let ins_elapsed = start.elapsed();
    println!(
        "SINGLE_INSERT: rows={} elapsed={:?} rate={:.0} rows/s",
        INSERTS,
        ins_elapsed,
        INSERTS as f64 / ins_elapsed.as_secs_f64()
    );
}
