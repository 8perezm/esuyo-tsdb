//! Phase 7b ingest benchmark: real-client shapes over the PostgreSQL
//! wire protocol against an in-process server (trust auth, port 0,
//! in-memory engine unless `--data-dir` is given).
//!
//! Shapes: 1-row literal INSERT (simple), 100- and 1000-row literal
//! INSERT statements, prepared 1-row INSERT (extended, one round-trip
//! per row), COPY text / CSV / binary, and 4 concurrent connections
//! doing 100-row INSERTs. COPY scenarios are attempted but reported
//! as `unsupported` instead of failing the run on engines without
//! COPY support, so the same binary produces the "before" table.
//!
//! Usage: `cargo run --release --example ingest_bench [-- <scale>]`
//! where scale multiplies the COPY row counts (default 1 = 200k rows).

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::Instant;

use esuyo_tsdb::pg::{AuthMode, PgConfig};
use esuyo_tsdb::Engine;
use futures::SinkExt;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Config, NoTls};

const SYMS: [&str; 4] = ["AAPL", "MSFT", "GOOG", "TSLA"];

fn ts_text(i: i64) -> String {
    format!("2026-12-11 10:{:02}:{:02}", (i / 60) % 60, i % 60)
}

fn ts_us(i: i64) -> i64 {
    // 2026-12-11 10:00:00 UTC in PG binary timestamp units
    // (microseconds since 2000-01-01): unix_us 1_796_983_200_000_000
    // minus PG_EPOCH_US 946_684_800_000_000.
    850_298_400_000_000 + i * 1_000_000
}

async fn connect(port: u16) -> Client {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(port)
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

fn report(name: &str, rows: i64, ms: f64) {
    println!(
        "| {name} | {rows} | {ms:.1} | {:.0} |",
        rows as f64 / (ms / 1000.0).max(1e-9)
    );
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    // Phase 7d item 4: dedicated COPY throughput mode —
    // `ingest_bench copy [rows]` builds each payload ONCE, then
    // runs 5 fresh-table COPYs per format and reports min+median
    // rows/s (payload construction and table setup excluded).
    if args.get(1).map(String::as_str) == Some("copy") {
        let rows: i64 = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(200_000);
        copy_bench(rows.max(1) as usize).await;
        return;
    }
    let scale: i64 = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(1);
    let copy_rows: i64 = 200_000 * scale.max(1);

    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen addr"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg)
        .await
        .expect("start server");
    let port = server.local_addr().port();

    let client = connect(port).await;
    println!("| operation | rows | time (ms) | rows/s |");
    println!("|---|---:|---:|---:|");

    // --- 1-row literal INSERT via simple query -------------------------
    client
        .batch_execute("CREATE TABLE t_lit1 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .await
        .expect("create t_lit1");
    let n1: i64 = 20_000;
    let t0 = Instant::now();
    for i in 0..n1 {
        client
            .simple_query(&format!(
                "INSERT INTO t_lit1 VALUES ('{}', '{}', {}, {})",
                ts_text(i),
                SYMS[(i % 4) as usize],
                100.0 + (i % 1000) as f64 * 0.01,
                i % 500
            ))
            .await
            .expect("lit1 insert");
    }
    report(
        "INSERT 1 row/stmt (simple literal)",
        n1,
        t0.elapsed().as_secs_f64() * 1000.0,
    );

    // --- multi-row literal INSERT --------------------------------------
    for (rows_per_stmt, n_stmts) in [(100i64, 200i64), (1000i64, 200i64)] {
        let table = format!("t_lit{rows_per_stmt}");
        client
            .batch_execute(&format!(
                "CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"
            ))
            .await
            .expect("create multi-row table");
        let t0 = Instant::now();
        for s in 0..n_stmts {
            let mut sql = format!("INSERT INTO {table} VALUES ");
            for r in 0..rows_per_stmt {
                let i = s * rows_per_stmt + r;
                if r > 0 {
                    sql.push(',');
                }
                sql.push_str(&format!(
                    "('{}','{}',{:.2},{})",
                    ts_text(i),
                    SYMS[(i % 4) as usize],
                    100.0 + (i % 1000) as f64 * 0.01,
                    i % 500
                ));
            }
            client.simple_query(&sql).await.expect("multi-row insert");
        }
        report(
            &format!("INSERT {rows_per_stmt} rows/stmt (simple literal)"),
            rows_per_stmt * n_stmts,
            t0.elapsed().as_secs_f64() * 1000.0,
        );
    }

    // --- prepared 1-row INSERT (extended) -------------------------------
    client
        .batch_execute("CREATE TABLE t_prep (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .await
        .expect("create t_prep");
    let prep = client
        .prepare_typed(
            "INSERT INTO t_prep VALUES ($1, $2, $3, $4)",
            &[Type::TEXT, Type::VARCHAR, Type::FLOAT8, Type::INT8],
        )
        .await
        .expect("prepare insert");
    let n_prep: i64 = 20_000;
    let t0 = Instant::now();
    for i in 0..n_prep {
        client
            .execute(
                &prep,
                &[
                    &ts_text(i),
                    &SYMS[(i % 4) as usize].to_string(),
                    &(100.0 + (i % 1000) as f64 * 0.01),
                    &(i % 500),
                ],
            )
            .await
            .expect("prepared insert");
    }
    report(
        "INSERT 1 row/stmt (prepared extended)",
        n_prep,
        t0.elapsed().as_secs_f64() * 1000.0,
    );

    // --- COPY text -------------------------------------------------------
    client
        .batch_execute("CREATE TABLE t_copy (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .await
        .expect("create t_copy");
    let mut text_data = String::with_capacity((copy_rows as usize) * 40);
    for i in 0..copy_rows {
        text_data.push_str(&format!(
            "{}\t{}\t{:.2}\t{}\n",
            ts_text(i),
            SYMS[(i % 4) as usize],
            100.0 + (i % 1000) as f64 * 0.01,
            i % 500
        ));
    }
    match copy_text(&client, &text_data).await {
        Ok(ms) => report("COPY text FROM STDIN", copy_rows, ms),
        Err(e) => println!("| COPY text FROM STDIN | {copy_rows} | unsupported ({e}) | 0 |"),
    }

    // --- COPY CSV ---------------------------------------------------------
    let mut csv_data = String::with_capacity((copy_rows as usize) * 40);
    for i in 0..copy_rows {
        csv_data.push_str(&format!(
            "{},{},{:.2},{}\n",
            ts_text(i),
            SYMS[(i % 4) as usize],
            100.0 + (i % 1000) as f64 * 0.01,
            i % 500
        ));
    }
    match copy_csv(&client, &csv_data).await {
        Ok(ms) => report("COPY CSV FROM STDIN", copy_rows, ms),
        Err(e) => println!("| COPY CSV FROM STDIN | {copy_rows} | unsupported ({e}) | 0 |"),
    }

    // --- COPY binary -------------------------------------------------------
    let bin_data = binary_payload(copy_rows);
    match copy_binary(&client, &bin_data).await {
        Ok(ms) => report("COPY binary FROM STDIN", copy_rows, ms),
        Err(e) => println!("| COPY binary FROM STDIN | {copy_rows} | unsupported ({e}) | 0 |"),
    }

    // --- 4 connections, 100-row literal INSERTs ----------------------------
    client
        .batch_execute("CREATE TABLE t_par (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .await
        .expect("create t_par");
    let rows_per_client: i64 = 50_000;
    let t0 = Instant::now();
    let mut handles = Vec::new();
    for c in 0..4i64 {
        handles.push(tokio::spawn(async move {
            let cl = connect(port).await;
            let per_stmt: i64 = 100;
            let stmts = rows_per_client / per_stmt;
            for s in 0..stmts {
                let mut sql = String::from("INSERT INTO t_par VALUES ");
                for r in 0..per_stmt {
                    let i = (c * rows_per_client) + s * per_stmt + r;
                    if r > 0 {
                        sql.push(',');
                    }
                    sql.push_str(&format!(
                        "('{}','{}',{:.2},{})",
                        ts_text(i),
                        SYMS[(i % 4) as usize],
                        100.0 + (i % 1000) as f64 * 0.01,
                        i % 500
                    ));
                }
                cl.simple_query(&sql).await.expect("parallel insert");
            }
        }));
    }
    for h in handles {
        h.await.expect("spawned client");
    }
    report(
        "INSERT 100 rows/stmt, 4 connections",
        rows_per_client * 4,
        t0.elapsed().as_secs_f64() * 1000.0,
    );

    drop(client);
    server.shutdown().await;
}

async fn copy_bench(rows: usize) {
    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen addr"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg)
        .await
        .expect("start server");
    let port = server.local_addr().port();
    let client = connect(port).await;

    // Pre-built payloads (construction excluded from timings).
    let mut text_data = String::with_capacity(rows * 40);
    let mut csv_data = String::with_capacity(rows * 40);
    for i in 0..rows as i64 {
        text_data.push_str(&format!(
            "{}\t{}\t{:.2}\t{}\n",
            ts_text(i),
            SYMS[(i % 4) as usize],
            100.0 + (i % 1000) as f64 * 0.01,
            i % 500
        ));
        csv_data.push_str(&format!(
            "{},{},{:.2},{}\n",
            ts_text(i),
            SYMS[(i % 4) as usize],
            100.0 + (i % 1000) as f64 * 0.01,
            i % 500
        ));
    }
    let bin_data = binary_payload(rows as i64);

    println!("| COPY format | rows/run | min rows/s | median rows/s | runs (rows/s) |");
    println!("|---|---:|---:|---:|---|");
    for (name, sql, payload) in [
        ("text", "COPY t_copy FROM STDIN", text_data.as_bytes()),
        (
            "csv",
            "COPY t_copy FROM STDIN WITH (FORMAT csv)",
            csv_data.as_bytes(),
        ),
        (
            "binary",
            "COPY t_copy FROM STDIN WITH (FORMAT binary)",
            bin_data.as_slice(),
        ),
    ] {
        let mut rates: Vec<f64> = Vec::new();
        for run in 0..5 {
            client
                .batch_execute("DROP TABLE IF EXISTS t_copy")
                .await
                .expect("drop");
            client
                .batch_execute(
                    "CREATE TABLE t_copy (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
                )
                .await
                .expect("create");
            let stmt = client.prepare(sql).await.expect("prepare copy");
            let sink = client.copy_in(&stmt).await.expect("copy_in");
            tokio::pin!(sink);
            let t0 = Instant::now();
            let chunk_size: usize = std::env::var("INGEST_BENCH_CHUNK")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(64 * 1024);
            for chunk in payload.chunks(chunk_size) {
                sink.as_mut()
                    .send(bytes::Bytes::copy_from_slice(chunk))
                    .await
                    .expect("copy send");
            }
            let send_secs = t0.elapsed().as_secs_f64();
            sink.as_mut().close().await.expect("copy close");
            eprintln!(
                "{name} run{run}: send_loop={send_secs:.3}s close_wait={:.3}s",
                t0.elapsed().as_secs_f64() - send_secs
            );
            let secs = t0.elapsed().as_secs_f64();
            let rate = rows as f64 / secs;
            rates.push(rate);
            eprintln!("{name} run{run}: {rate:.0} rows/s ({secs:.3}s)");
        }
        let mut sorted = rates.clone();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let median = sorted[sorted.len() / 2];
        let list: Vec<String> = rates.iter().map(|r| format!("{r:.0}")).collect();
        println!(
            "| {name} | {rows} | {:.0} | {median:.0} | {} |",
            sorted[0],
            list.join(", ")
        );
    }
    drop(client);
    server.shutdown().await;
}

async fn copy_text(client: &Client, data: &str) -> Result<f64, String> {
    let stmt = client
        .prepare("COPY t_copy FROM STDIN")
        .await
        .map_err(|e| e.to_string())?;
    let sink = client.copy_in(&stmt).await.map_err(|e| e.to_string())?;
    tokio::pin!(sink);
    let t0 = Instant::now();
    for chunk in data.as_bytes().chunks(64 * 1024) {
        sink.as_mut()
            .send(bytes::Bytes::copy_from_slice(chunk))
            .await
            .map_err(|e| e.to_string())?;
    }
    sink.as_mut().close().await.map_err(|e| e.to_string())?;
    Ok(t0.elapsed().as_secs_f64() * 1000.0)
}

async fn copy_csv(client: &Client, data: &str) -> Result<f64, String> {
    let stmt = client
        .prepare("COPY t_copy FROM STDIN WITH (FORMAT csv)")
        .await
        .map_err(|e| e.to_string())?;
    let sink = client.copy_in(&stmt).await.map_err(|e| e.to_string())?;
    tokio::pin!(sink);
    let t0 = Instant::now();
    for chunk in data.as_bytes().chunks(64 * 1024) {
        sink.as_mut()
            .send(bytes::Bytes::copy_from_slice(chunk))
            .await
            .map_err(|e| e.to_string())?;
    }
    sink.as_mut().close().await.map_err(|e| e.to_string())?;
    Ok(t0.elapsed().as_secs_f64() * 1000.0)
}

fn binary_payload(rows: i64) -> Vec<u8> {
    let mut buf = Vec::with_capacity(rows as usize * 36);
    buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    buf.extend_from_slice(&0i32.to_be_bytes());
    buf.extend_from_slice(&0i32.to_be_bytes());
    for i in 0..rows {
        buf.extend_from_slice(&4i16.to_be_bytes());
        // ts: int64 BE microseconds since 2000-01-01
        buf.extend_from_slice(&8i32.to_be_bytes());
        buf.extend_from_slice(&ts_us(i).to_be_bytes());
        // sym: varchar bytes
        let sym = SYMS[(i % 4) as usize];
        buf.extend_from_slice(&(sym.len() as i32).to_be_bytes());
        buf.extend_from_slice(sym.as_bytes());
        // px: float8 BE
        buf.extend_from_slice(&8i32.to_be_bytes());
        buf.extend_from_slice(&(100.0 + (i % 1000) as f64 * 0.01).to_be_bytes());
        // qty: int8 BE
        buf.extend_from_slice(&8i32.to_be_bytes());
        buf.extend_from_slice(&(i % 500).to_be_bytes());
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    buf
}

async fn copy_binary(client: &Client, data: &[u8]) -> Result<f64, String> {
    let stmt = client
        .prepare("COPY t_copy FROM STDIN WITH (FORMAT binary)")
        .await
        .map_err(|e| e.to_string())?;
    let sink = client.copy_in(&stmt).await.map_err(|e| e.to_string())?;
    tokio::pin!(sink);
    let t0 = Instant::now();
    for chunk in data.chunks(64 * 1024) {
        sink.as_mut()
            .send(bytes::Bytes::copy_from_slice(chunk))
            .await
            .map_err(|e| e.to_string())?;
    }
    sink.as_mut().close().await.map_err(|e| e.to_string())?;
    Ok(t0.elapsed().as_secs_f64() * 1000.0)
}
