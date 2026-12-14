//! COPY ... TO STDOUT wire benchmark: server peak RSS, time-to-first-byte
//! and total time for a large table.
//!
//! Builds a disk-backed `trades` table of `--rows` rows (default 20M)
//! with the low-level append API, starts the in-process PostgreSQL-wire
//! server on loopback (trust auth), then drives a raw frontend client:
//! the client sends `COPY trades TO STDOUT` (or `--query ...` for a
//! `COPY (SELECT ...) TO STDOUT`) and records when the first CopyData
//! message arrives (TTFB) and when CommandComplete arrives (total).
//! A sampling thread reads /proc/self/statm during the measurement
//! window and records peak resident set size.
//!
//! Run (release, under the shared bench lock):
//!   flock -x ~/bench/bench.lock ./copy_out_bench --rows 20000000
//!
//! All output is a small markdown table on stdout; one line per format
//! unless --format is given.

#![cfg(feature = "server")]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::pg::{AuthMode, PgConfig};
use esuyo_tsdb::{Batch, ColumnData, ColumnDef, ColumnType, Database, Date, Engine};

fn step(x: &mut u64) -> u64 {
    *x ^= *x << 13;
    *x ^= *x >> 7;
    *x ^= *x << 17;
    *x
}

fn rss_mb() -> usize {
    let s = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    let pages = s
        .split_whitespace()
        .nth(1)
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    pages * page_size() / (1024 * 1024)
}

fn page_size() -> usize {
    unsafe { libc::sysconf(libc::_SC_PAGESIZE) as usize }.max(4096)
}

/// Sample RSS every 1 ms while `active` is true; store the peak in MB.
fn spawn_rss_sampler(active: Arc<AtomicBool>) -> Arc<std::sync::atomic::AtomicUsize> {
    let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let out = peak.clone();
    std::thread::spawn(move || {
        while active.load(Ordering::Relaxed) {
            let r = rss_mb();
            out.fetch_max(r, Ordering::Relaxed);
            std::thread::sleep(Duration::from_millis(1));
        }
    });
    peak
}

fn build_data(dir: &std::path::Path, rows: usize) {
    let db = Database::open(dir).expect("open db");
    let mut trades = db
        .create_table(
            "trades",
            vec![
                ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                ColumnDef::new("px", ColumnType::Float).unwrap(),
                ColumnDef::new("qty", ColumnType::Long).unwrap(),
            ],
        )
        .unwrap();
    let syms: Vec<u32> = (0..1000)
        .map(|i| db.intern_symbol(&format!("S{i:04}")).unwrap())
        .collect();
    let day = Date::new(2026, 12, 11).unwrap();
    let base: i64 = 1_796_947_200_000_000_000;
    let chunk = 1_000_000usize;
    let mut x: u64 = 88172645463325252;
    let mut done = 0usize;
    while done < rows {
        let n = chunk.min(rows - done);
        let mut ts = Vec::with_capacity(n);
        let mut sy = Vec::with_capacity(n);
        let mut px = Vec::with_capacity(n);
        let mut q = Vec::with_capacity(n);
        for i in 0..n {
            let v = step(&mut x);
            ts.push(base + (done + i) as i64 * 1000);
            sy.push(syms[(v % 1000) as usize]);
            px.push((v % 100000) as f64 / 100.0);
            q.push((v % 1000) as i64);
        }
        trades
            .append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(ts),
                    ColumnData::Symbol(sy),
                    ColumnData::Float(px),
                    ColumnData::Long(q),
                ]),
            )
            .unwrap();
        done += n;
    }
    trades.flush().unwrap();
    drop(trades);
    drop(db);
}

fn read_msg(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 5];
    stream.read_exact(&mut hdr).expect("read message header");
    let ty = hdr[0];
    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
    if len < 4 {
        panic!("bad message length {len}");
    }
    let mut body = vec![0u8; (len - 4) as usize];
    stream.read_exact(&mut body).expect("read message body");
    (ty, body)
}

fn connect(port: u16) -> TcpStream {
    let mut s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    s.set_nodelay(true).ok();
    let mut params = b"user\0esuyo\0database\0esuyo\0".to_vec();
    let mut pkt = Vec::new();
    pkt.extend_from_slice(&(8 + params.len() as i32).to_be_bytes());
    pkt.extend_from_slice(&196608i32.to_be_bytes()); // protocol 3.0
    pkt.append(&mut params);
    s.write_all(&pkt).expect("send startup");
    loop {
        let (ty, body) = read_msg(&mut s);
        match ty {
            b'R' => {
                let code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
                assert_eq!(code, 0, "only trust auth supported by bench");
            }
            b'Z' => break,
            b'E' => panic!("startup error: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }
    s
}

/// Run one COPY TO STDOUT; return (ttfb_ms, total_ms, payload_bytes).
fn copy_once(stream: &mut TcpStream, sql: &str) -> (f64, f64, u64) {
    let mut q = Vec::with_capacity(sql.len() + 5);
    q.push(b'Q');
    q.extend_from_slice(&(4 + sql.len() as i32 + 1).to_be_bytes());
    q.extend_from_slice(sql.as_bytes());
    q.push(0);
    stream.write_all(&q).expect("send query");

    let mut ttfb: Option<Instant> = None;
    let start = Instant::now();
    let mut bytes = 0u64;
    loop {
        let (ty, body) = read_msg(stream);
        match ty {
            b'd' => {
                if ttfb.is_none() {
                    ttfb = Some(Instant::now());
                }
                bytes += body.len() as u64;
            }
            b'C' => {
                return (
                    ttfb.map(|t| t.duration_since(start).as_secs_f64() * 1000.0)
                        .unwrap_or(0.0),
                    start.elapsed().as_secs_f64() * 1000.0,
                    bytes,
                );
            }
            b'E' => panic!("COPY error: {}", String::from_utf8_lossy(&body)),
            b'N' | b'S' | b'H' | b'Z' | b'T' | b'D' | b'c' => {}
            other => panic!(
                "unexpected message {} (body {} bytes)",
                other as char,
                body.len()
            ),
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let rows: usize = args
        .iter()
        .position(|a| a == "--rows")
        .and_then(|i| args.get(i + 1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(20_000_000);
    let format = args
        .iter()
        .position(|a| a == "--format")
        .and_then(|i| args.get(i + 1))
        .cloned()
        .unwrap_or_else(|| "text".to_string());
    let query = args
        .iter()
        .position(|a| a == "--query")
        .and_then(|i| args.get(i + 1))
        .cloned();

    let dir = std::env::temp_dir().join(format!("esuyo_copy_out_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    println!("# copy-out bench: rows={rows} format={format}");
    let t0 = Instant::now();
    build_data(&dir, rows);
    println!("build: {:.1}s", t0.elapsed().as_secs_f64());

    let engine = Arc::new(Engine::open(&dir).expect("open engine"));
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg)
        .await
        .expect("start server");
    let port = server.local_addr().port();

    let sql = query.unwrap_or_else(|| match format.as_str() {
        "text" => "COPY trades TO STDOUT".to_string(),
        "csv" => "COPY trades TO STDOUT WITH (FORMAT csv)".to_string(),
        "binary" => "COPY trades TO STDOUT WITH (FORMAT binary)".to_string(),
        other => panic!("unknown format {other}"),
    });

    // Warm the page cache with one COUNT so the timing reflects the
    // COPY path, not cold file opens.
    {
        let mut s = connect(port);
        let mut q = b"Q".to_vec();
        let warm = "SELECT count(*) FROM trades";
        q.extend_from_slice(&(4 + warm.len() as i32 + 1).to_be_bytes());
        q.extend_from_slice(warm.as_bytes());
        q.push(0);
        s.write_all(&q).unwrap();
        loop {
            let (ty, _) = read_msg(&mut s);
            if ty == b'Z' {
                break;
            }
        }
    }

    let active = Arc::new(AtomicBool::new(true));
    let peak = spawn_rss_sampler(active.clone());
    let mut stream = connect(port);
    let rss_before = rss_mb();
    let (ttfb, total, bytes) = copy_once(&mut stream, &sql);
    let rss_after = rss_mb();
    active.store(false, Ordering::Relaxed);

    println!("| metric | value |");
    println!("|---|---:|");
    println!("| rows | {rows} |");
    println!("| payload bytes | {bytes} |");
    println!("| rss before (MB) | {rss_before} |");
    println!("| rss after (MB) | {rss_after} |");
    println!(
        "| peak rss during copy (MB) | {} |",
        peak.load(Ordering::Relaxed)
    );
    println!("| time to first byte (ms) | {ttfb:.1} |");
    println!("| total time (ms) | {total:.1} |");
    println!(
        "| throughput (MB/s) | {:.1} |",
        bytes as f64 / 1e6 / (total / 1000.0).max(1e-9)
    );

    drop(stream);
    server.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
