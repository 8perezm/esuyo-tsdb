//! N8 performance gates (design the numeric-types design notes §15/N8, §9.3).
//!
//! All workloads use data on disk (Engine::open / a disk-backed server),
//! never an in-memory engine, so the numbers reflect the real mmap path.
//! Run the whole suite or a single workload:
//!
//! ```text
//! cargo run --release --example n8_bench -- [rows] [workload]
//!   workload = all | insert | scan | copy | serial | var   (default: all)
//! ```
//!
//! A failing gate is printed as `FAIL` and the process exits 1 (same
//! convention as `bench_delete.rs`). Gates (design §15/N8):
//!   * smallint/integer scan rows/s >= bigint scan rows/s
//!   * numeric(10,2) scan + aggregate within 10% of bigint
//!   * serial INSERT within 5% of plain integer INSERT (group commit,
//!     concurrent clients)
//!
//! COPY numeric parse throughput and the variable-numeric scan are
//! reported as baseline numbers (no gate).
//!
//! Set `N8_SCRATCH` to a disk-backed scratch directory. The harness
//! creates and removes subdirectories under it; it never writes outside.

#![cfg(feature = "server")]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use esuyo_tsdb::pg::{AuthMode, PgConfig};
use esuyo_tsdb::{
    Batch, ColumnData, ColumnDef, ColumnType, Database, Date, Engine, EngineOptions, QueryResult,
    ReplConfig, ReplState, Role, Value,
};
use tokio_postgres::{Client, Config as ClientConfig, NoTls};

/// xorshift64* — deterministic value stream shared across workloads.
fn step(x: &mut u64) -> u64 {
    *x ^= *x << 13;
    *x ^= *x >> 7;
    *x ^= *x << 17;
    *x
}

fn scratch_dir(name: &str) -> PathBuf {
    let base = std::env::var("N8_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir());
    std::fs::create_dir_all(&base).expect("create scratch base");
    let dir = base.join(format!("esuyo_n8_{}_{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create workload dir");
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

fn count(engine: &Engine, sql: &str) -> i64 {
    match engine.execute(sql).expect("query") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected result for {sql}: {other:?}"),
        },
        other => panic!("expected rows for {sql}: {other:?}"),
    }
}

/// Time a query once as a warmup, then time it and return (seconds, rows).
fn timed(engine: &Engine, sql: &str) -> (f64, usize) {
    let _ = engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let t0 = Instant::now();
    let r = engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let secs = t0.elapsed().as_secs_f64();
    let n = match r {
        QueryResult::Rows(rs) => rs.row_count(),
        _ => 0,
    };
    (secs, n)
}

// ---------------------------------------------------------------------------
// Gate 1: int2 / int4 insert + scan rows/s vs int8 (expect >= int8).
// ---------------------------------------------------------------------------
fn bench_insert(rows: usize) {
    println!("## INSERT throughput (disk, SQL 1000-row INSERT, {rows} rows)");
    println!("| type | rows | rows/s |");
    println!("|---|---:|---:|");
    for (label, sqlty) in [
        ("smallint", "SMALLINT"),
        ("integer", "INTEGER"),
        ("bigint", "BIGINT"),
    ] {
        let dir = scratch_dir(&format!("insert_{label}"));
        let engine = Engine::open(&dir).expect("open engine");
        engine
            .execute(&format!("CREATE TABLE t (ts TIMESTAMP, v {sqlty})"))
            .expect("create");
        let mut x = 0x9e3779b97f4a7c15u64;
        let t0 = Instant::now();
        let mut done = 0usize;
        while done < rows {
            let n = 1000usize.min(rows - done);
            let mut sql = String::with_capacity(n * 48 + 24);
            sql.push_str("INSERT INTO t VALUES ");
            for i in 0..n {
                let v = (step(&mut x) % 30000) as i64; // fits smallint, > MIN sentinel
                if i > 0 {
                    sql.push(',');
                }
                sql.push_str(&format!("('2026-12-11 10:00:00', {v})"));
            }
            engine
                .execute(&sql)
                .unwrap_or_else(|e| panic!("insert: {e}"));
            done += n;
        }
        let secs = t0.elapsed().as_secs_f64();
        println!("| {label} | {rows} | {:.0} |", rows as f64 / secs);
        let col = dir.join("2026.12.11").join("t").join("v");
        let bytes = std::fs::metadata(&col).map(|m| m.len()).unwrap_or(0);
        println!(
            "  {label} on-disk value column: {bytes} bytes ({:.2} B/row)",
            bytes as f64 / rows as f64
        );
        drop(engine);
        cleanup(&dir);
    }
}

// ---------------------------------------------------------------------------
// Gate 1 (scan) + Gate 2: fixed-numeric scan/aggregate vs bigint.
// ---------------------------------------------------------------------------
fn build_scan_table(dir: &Path, label: &str, sqlty: &str, rows: usize, numeric: bool) -> Engine {
    // Low-level append so building 10s of millions of rows is fast and
    // does not pollute the scan timing (same data, same disk path).
    {
        let db = Database::open(dir).expect("open db");
        let ty = match sqlty {
            "SMALLINT" => ColumnType::Short,
            "INTEGER" => ColumnType::Int,
            "BIGINT" => ColumnType::Long,
            _ => ColumnType::Numeric,
        };
        let mut def = ColumnDef::new("v", ty).expect("column def");
        if numeric {
            // numeric(10,2): PG typmod ((10 << 16) | 2) + 4.
            def.typmod = ((10i32) << 16 | 2) + 4;
        }
        let mut t = db.create_table("t", vec![def]).expect("create");
        let date = Date::new(2026, 12, 11).expect("date");
        let mut x = 0x243f6a8885a308d3u64;
        let mut done = 0usize;
        while done < rows {
            let n = 1_000_000usize.min(rows - done);
            let col = match sqlty {
                "SMALLINT" => {
                    ColumnData::Short((0..n).map(|_| (step(&mut x) % 30000) as i16).collect())
                }
                "INTEGER" => {
                    ColumnData::Int((0..n).map(|_| (step(&mut x) % 30000) as i32).collect())
                }
                "BIGINT" => {
                    ColumnData::Long((0..n).map(|_| (step(&mut x) % 30000) as i64).collect())
                }
                _ => ColumnData::Numeric8(
                    (0..n)
                        .map(|_| {
                            let raw = step(&mut x);
                            let whole = (raw % 100000) as i64;
                            let frac = ((raw >> 24) % 100) as i64;
                            whole * 100 + frac // value * 10^2
                        })
                        .collect(),
                ),
            };
            t.append(date, Batch::new(vec![col]))
                .unwrap_or_else(|e| panic!("append: {e}"));
            done += n;
        }
        t.flush().expect("flush table");
        db.flush().expect("flush db");
    }
    let engine = Engine::open(dir).expect("open engine");
    println!(
        "  built {label}: {} rows",
        count(&engine, "SELECT COUNT(*) FROM t")
    );
    engine
}

fn bench_scan(rows: usize) -> bool {
    println!("\n## Scan + aggregate throughput (disk, {rows} rows)");
    let specs: [(&str, &str, bool); 4] = [
        ("smallint", "SMALLINT", false),
        ("integer", "INTEGER", false),
        ("bigint", "BIGINT", false),
        ("numeric(10,2)", "NUMERIC(10,2)", true),
    ];
    let mut results: Vec<(&str, f64, f64)> = Vec::new(); // (label, scan Mrows/s, agg Mrows/s)
    for (label, sqlty, numeric) in specs {
        let dir = scratch_dir(&format!("scan_{}", label.replace(['(', ',', ')'], "_")));
        let engine = build_scan_table(&dir, label, sqlty, rows, numeric);
        let pred = if numeric {
            "SELECT COUNT(*) FROM t WHERE v > 500.00"
        } else {
            "SELECT COUNT(*) FROM t WHERE v > 500"
        };
        let agg = "SELECT SUM(v) FROM t";
        // Best of three timed runs after warmup to damp noise.
        let mut sp = f64::INFINITY;
        let mut sa = f64::INFINITY;
        for _ in 0..3 {
            sp = sp.min(timed(&engine, pred).0);
            sa = sa.min(timed(&engine, agg).0);
        }
        results.push((label, rows as f64 / sp / 1e6, rows as f64 / sa / 1e6));
        drop(engine);
        cleanup(&dir);
    }

    println!("| type | scan Mrows/s | aggregate Mrows/s |");
    println!("|---|---:|---:|");
    for (label, scan, agg) in &results {
        println!("| {label} | {scan:.1} | {agg:.1} |");
    }

    let big_scan = results[2].1;
    let big_agg = results[2].2;
    let num_scan = results[3].1;
    let num_agg = results[3].2;
    let mut failed = false;
    for (label, narrow_scan, _) in &results[..2] {
        let ok = *narrow_scan >= big_scan;
        println!(
            "GATE {label} scan >= bigint: {:.1} vs {:.1} Mrows/s ({:.2}x) -> {}",
            narrow_scan,
            big_scan,
            narrow_scan / big_scan,
            if ok { "PASS" } else { "FAIL" }
        );
        failed |= !ok;
    }
    let sr = num_scan / big_scan;
    let ar = num_agg / big_agg;
    let sok = sr >= 0.90;
    let aok = ar >= 0.90;
    println!(
        "GATE numeric(10,2) scan within 10% of bigint: {:.1} vs {:.1} Mrows/s ({:.2}x) -> {}",
        num_scan,
        big_scan,
        sr,
        if sok { "PASS" } else { "FAIL" }
    );
    println!(
        "GATE numeric(10,2) aggregate within 10% of bigint: {:.1} vs {:.1} Mrows/s ({:.2}x) -> {}",
        num_agg,
        big_agg,
        ar,
        if aok { "PASS" } else { "FAIL" }
    );
    failed |= !sok || !aok;
    failed
}

// ---------------------------------------------------------------------------
// COPY numeric parse throughput (text + csv) vs bigint baseline.
// ---------------------------------------------------------------------------
async fn connect(port: u16) -> Client {
    let mut cfg = ClientConfig::new();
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

async fn bench_copy(rows: usize) {
    use futures::SinkExt;
    let dir = scratch_dir("copy");
    let engine = Arc::new(Engine::open(&dir).expect("open engine"));
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("addr"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(Arc::clone(&engine), cfg)
        .await
        .expect("start server");
    let port = server.local_addr().port();
    let client = connect(port).await;

    println!("\n## COPY parse throughput (disk, {rows} rows/run, min of 3 runs)");
    println!("| format | type | rows/s |");
    println!("|---|---|---:|");

    // Pre-build the payloads once so payload construction is not timed.
    let mut big_text = String::with_capacity(rows * 12);
    let mut num_text = String::with_capacity(rows * 16);
    let mut num_csv = String::with_capacity(rows * 16);
    for i in 0..rows {
        let v = (i % 100000) as u64;
        big_text.push_str(&format!("{v}\n"));
        let whole = v % 100000;
        let frac = (v >> 7) % 100;
        num_text.push_str(&format!("{whole}.{frac:02}\n"));
        num_csv.push_str(&format!("{whole}.{frac:02}\n"));
    }

    for (fmt_opt, ddl, payload, label) in [
        (
            "",
            "CREATE TABLE tc (v BIGINT)",
            big_text.as_bytes(),
            "bigint",
        ),
        (
            "",
            "CREATE TABLE tc (v NUMERIC(10,2))",
            num_text.as_bytes(),
            "numeric(10,2)",
        ),
        (
            " WITH (FORMAT csv)",
            "CREATE TABLE tc (v NUMERIC(10,2))",
            num_csv.as_bytes(),
            "numeric(10,2)",
        ),
    ] {
        let fmt_label = if fmt_opt.is_empty() { "text" } else { "csv" };
        let mut rates = Vec::new();
        for _ in 0..3 {
            client
                .batch_execute("DROP TABLE IF EXISTS tc")
                .await
                .expect("drop");
            client.batch_execute(ddl).await.expect("create");
            let stmt = client
                .prepare(&format!("COPY tc FROM STDIN{fmt_opt}"))
                .await
                .expect("prepare copy");
            let sink = client.copy_in(&stmt).await.expect("copy_in");
            tokio::pin!(sink);
            let t0 = Instant::now();
            for chunk in payload.chunks(64 * 1024) {
                sink.as_mut()
                    .send(bytes::Bytes::copy_from_slice(chunk))
                    .await
                    .expect("copy send");
            }
            sink.as_mut().close().await.expect("copy close");
            rates.push(rows as f64 / t0.elapsed().as_secs_f64());
        }
        println!(
            "| {fmt_label} | {label} | {:.0} |",
            rates.into_iter().fold(f64::INFINITY, f64::min)
        );
    }

    drop(client);
    server.shutdown().await;
    drop(engine);
    cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Serial INSERT vs plain integer INSERT with group commit + concurrent
// clients (design §15/N8: within 5%).
// ---------------------------------------------------------------------------
async fn insert_round(port: u16, table: &str, serial: bool, rows: usize, clients: usize) -> f64 {
    let per = rows / clients;
    let total = per.max(1) * clients;
    let mut handles = Vec::new();
    for c in 0..clients {
        let table = table.to_string();
        let per = per.max(1);
        let lo = c * per;
        handles.push(tokio::spawn(async move {
            let cl = connect(port).await;
            let mut done = 0usize;
            while done < per {
                let n = 100usize.min(per - done);
                let mut sql = String::with_capacity(n * 56 + 64);
                if serial {
                    sql.push_str(&format!("INSERT INTO {table} (ts, v) VALUES "));
                } else {
                    sql.push_str(&format!("INSERT INTO {table} VALUES "));
                }
                for r in 0..n {
                    if r > 0 {
                        sql.push(',');
                    }
                    if serial {
                        sql.push_str(&format!(
                            "('2026-12-11 10:00:00', {}.0)",
                            (lo + done + r) % 100
                        ));
                    } else {
                        sql.push_str(&format!(
                            "({}, '2026-12-11 10:00:00', {}.0)",
                            lo + done + r,
                            (lo + done + r) % 100
                        ));
                    }
                }
                cl.simple_query(&sql).await.expect("parallel insert");
                done += n;
            }
        }));
    }
    let t0 = Instant::now();
    for h in handles {
        h.await.expect("client task");
    }
    total as f64 / t0.elapsed().as_secs_f64()
}

async fn bench_serial(rows: usize, clients: usize) -> bool {
    let dir = scratch_dir("serial");
    let root = dir.clone();
    let state = Arc::new(
        ReplState::new(
            root.clone(),
            ReplConfig {
                node_id: "n8-serial".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state"),
    );
    let engine = Arc::new(
        Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("open leader engine"),
    );
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("addr"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(Arc::clone(&engine), cfg)
        .await
        .expect("start server");
    let port = server.local_addr().port();
    let setup = connect(port).await;
    setup
        .batch_execute("CREATE TABLE t_serial (id SERIAL, ts TIMESTAMP, v DOUBLE)")
        .await
        .expect("create serial table");
    setup
        .batch_execute("CREATE TABLE t_int (id INTEGER, ts TIMESTAMP, v DOUBLE)")
        .await
        .expect("create int table");
    drop(setup);

    println!(
        "\n## Serial vs integer INSERT (disk leader/WAL group commit, {clients} clients, {rows} rows/run)"
    );

    // Warm up both paths with a small round (pops the first sequence block).
    let _ = insert_round(port, "t_int", false, clients * 100, clients).await;
    let _ = insert_round(port, "t_serial", true, clients * 100, clients).await;

    let int_rates = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let ser_rates = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    for _ in 0..3 {
        let r = insert_round(port, "t_int", false, rows, clients).await;
        int_rates.lock().unwrap().push(r);
        let r = insert_round(port, "t_serial", true, rows, clients).await;
        ser_rates.lock().unwrap().push(r);
    }
    let int_med = median(
        std::sync::Arc::try_unwrap(int_rates)
            .unwrap()
            .into_inner()
            .unwrap(),
    );
    let ser_med = median(
        std::sync::Arc::try_unwrap(ser_rates)
            .unwrap()
            .into_inner()
            .unwrap(),
    );
    println!("| shape | median rows/s |");
    println!("|---|---:|");
    println!("| plain integer | {int_med:.0} |");
    println!("| serial | {ser_med:.0} |");

    let total_int = count(&engine, "SELECT COUNT(*) FROM t_int");
    let total_ser = count(&engine, "SELECT COUNT(*) FROM t_serial");
    println!("rows landed: int={total_int} serial={total_ser}");

    let ratio = ser_med / int_med;
    let ok = ratio >= 0.95;
    println!(
        "GATE serial INSERT within 5% of plain integer: {:.0} vs {:.0} rows/s ({:.3}x) -> {}",
        ser_med,
        int_med,
        ratio,
        if ok { "PASS" } else { "FAIL" }
    );

    server.shutdown().await;
    drop(engine);
    cleanup(&dir);
    !ok
}

// ---------------------------------------------------------------------------
// Variable-numeric baseline (documented slow path, no gate).
// ---------------------------------------------------------------------------
fn bench_var(rows: usize) {
    println!("\n## Variable numeric baseline (disk, {rows} rows, no gate)");
    let dir = scratch_dir("var");
    let engine = Engine::open(&dir).expect("open engine");
    engine
        .execute("CREATE TABLE t (v NUMERIC)")
        .expect("create");
    let mut done = 0usize;
    while done < rows {
        let n = 1000usize.min(rows - done);
        let mut sql = String::with_capacity(n * 96 + 20);
        sql.push_str("INSERT INTO t VALUES ");
        for i in 0..n {
            if i > 0 {
                sql.push(',');
            }
            // 40 significant digits -> variable tier.
            let v = (done + i) as u128 % 100_000_000_000_000_000_000u128;
            sql.push_str(&format!("({v:020}.{v:020})"));
        }
        engine
            .execute(&sql)
            .unwrap_or_else(|e| panic!("insert: {e}"));
        done += n;
    }
    let (secs, _result_rows) = timed(&engine, "SELECT SUM(v) FROM t");
    println!(
        "| workload | rows | time (ms) | rows/s |\n|---|---:|---:|---:|\n| SUM(v) variable numeric | {rows} | {:.1} | {:.0} |",
        secs * 1e3,
        rows as f64 / secs
    );
    drop(engine);
    cleanup(&dir);
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let rows: usize = args
        .iter()
        .find(|a| a.chars().all(|c| c.is_ascii_digit()))
        .and_then(|a| a.parse().ok())
        .unwrap_or(1_000_000);
    let workload = args
        .iter()
        .find(|a| {
            matches!(
                a.as_str(),
                "all" | "insert" | "scan" | "copy" | "serial" | "var"
            )
        })
        .map(String::as_str)
        .unwrap_or("all");
    println!(
        "# N8 performance gates; rows={rows}, workload={workload}, CPU={}",
        std::env::var("PROCESSOR_IDENTIFIER").unwrap_or_default()
    );

    let mut failed = false;
    match workload {
        "insert" => bench_insert(rows),
        "scan" => failed |= bench_scan(rows),
        "var" => bench_var(rows),
        "copy" => {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("tokio runtime");
            rt.block_on(bench_copy(rows));
        }
        "serial" => {
            let clients: usize = std::env::var("N8_CLIENTS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(4);
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("tokio runtime");
            failed |= rt.block_on(bench_serial(rows, clients));
        }
        _ => {
            bench_insert(rows);
            failed |= bench_scan(rows);
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("tokio runtime");
            rt.block_on(bench_copy(rows.min(200_000)));
            let clients: usize = std::env::var("N8_CLIENTS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(4);
            failed |= rt.block_on(bench_serial(rows.min(100_000), clients));
            bench_var(rows.min(200_000));
        }
    }

    if failed {
        eprintln!("N8: one or more gates FAILED");
        std::process::exit(1);
    }
}
