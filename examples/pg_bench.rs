//! Tiny PostgreSQL-wire load check (Phase 4).
//!
//! Starts the in-process server (`pg::start`, trust auth, port 0) over an
//! in-memory engine, then times client-visible operations through
//! `tokio-postgres`: prepared INSERT throughput, a full aggregate scan,
//! a prepared point query, and streamed row fetch. Prints a markdown
//! table suitable for pasting into a benchmark report.
//!
//! Usage: `cargo run --release --example pg_bench [-- <rows>]`
//! Default rows: 20,000. Debug builds are dominated by engine debug
//! overhead; `--release` numbers are the meaningful ones.

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::Instant;

use esuyo_tsdb::pg::{AuthMode, PgConfig};
use esuyo_tsdb::Engine;
use tokio_postgres::{Config, NoTls};

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let rows: i64 = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(20_000);

    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen addr"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg)
        .await
        .expect("start server");
    let addr = server.local_addr();

    let mut client_cfg = Config::new();
    client_cfg
        .host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = client_cfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });

    client
        .batch_execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .await
        .expect("create table");

    // --- prepared INSERT throughput ------------------------------------
    // Explicit client types: tokio-postgres cannot encode f64 against an
    // Unknown parameter OID. The timestamp goes over as TEXT and the
    // server infers/casts it (same as psycopg string params).
    use tokio_postgres::types::Type;
    let insert = client
        .prepare_typed(
            "INSERT INTO trades VALUES ($1, $2, $3, $4)",
            &[Type::TEXT, Type::VARCHAR, Type::FLOAT8, Type::INT8],
        )
        .await
        .expect("prepare insert");
    let t0 = Instant::now();
    for i in 0..rows {
        let sym = ["AAPL", "MSFT", "GOOG", "TSLA"][(i % 4) as usize];
        client
            .execute(
                &insert,
                &[
                    &format!("2026-12-11 10:{:02}:{:02}", (i / 60) % 60, i % 60),
                    &sym.to_string(),
                    &(100.0 + (i % 1000) as f64 * 0.01),
                    &(i % 500),
                ],
            )
            .await
            .expect("insert row");
    }
    let insert_ms = t0.elapsed().as_secs_f64() * 1000.0;

    // --- full aggregate scan --------------------------------------------
    let t0 = Instant::now();
    let agg = client
        .query_one("SELECT count(*), sum(px) FROM trades", &[])
        .await
        .expect("aggregate");
    let agg_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let count: i64 = agg.get(0);
    let sum: f64 = agg.get(1);

    // --- prepared point query -------------------------------------------
    let point = client
        .prepare("SELECT px FROM trades WHERE sym = $1 ORDER BY ts LIMIT 1")
        .await
        .expect("prepare point");
    let t0 = Instant::now();
    let n_point = 200;
    for _ in 0..n_point {
        client
            .query(&point, &[&"AAPL".to_string()])
            .await
            .expect("point query");
    }
    let point_ms = t0.elapsed().as_secs_f64() * 1000.0;

    // --- streamed fetch of all rows -------------------------------------
    let t0 = Instant::now();
    let fetch_stmt = client
        .prepare("SELECT px FROM trades")
        .await
        .expect("prepare fetch");
    let stream = client
        .query_raw(&fetch_stmt, std::iter::empty::<&str>())
        .await
        .expect("query_raw");
    let mut fetched: i64 = 0;
    let mut acc = 0.0f64;
    tokio::pin!(stream);
    while let Some(row) = futures::StreamExt::next(&mut stream).await {
        let row = row.expect("stream row");
        acc += row.get::<_, f64>(0);
        fetched += 1;
    }
    let fetch_ms = t0.elapsed().as_secs_f64() * 1000.0;

    println!("| operation | rows | time (ms) | rows/s |");
    println!("|---|---:|---:|---:|");
    println!(
        "| prepared INSERT (extended, one round-trip per row) | {count} | {insert_ms:.1} | {:.0} |",
        count as f64 / (insert_ms / 1000.0)
    );
    println!(
        "| SELECT count(*), sum(px) full scan | {count} | {agg_ms:.1} | {:.0} |",
        count as f64 / (agg_ms / 1000.0).max(1e-9)
    );
    println!(
        "| prepared point query (sym = $1 ORDER BY ts LIMIT 1), {n_point} runs | {n_point} | {point_ms:.1} | {:.0} |",
        n_point as f64 / (point_ms / 1000.0)
    );
    println!(
        "| streamed SELECT px fetch-all (sum check {acc:.2} vs agg {sum:.2}) | {fetched} | {fetch_ms:.1} | {:.0} |",
        fetched as f64 / (fetch_ms / 1000.0).max(1e-9)
    );

    drop(client);
    server.shutdown().await;
}
