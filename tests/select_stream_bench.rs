//! Manual benchmark for bounded-memory SELECT streaming.
//!
//! Run explicitly (Linux only, reads `/proc/self/statm`):
//!   cargo test --all-features --test select_stream_bench -- --ignored --exact \
//!       select_stream_peak_rss_and_ttfb --nocapture
//!
//! `ESUYO_BENCH_ROWS` (default 1_000_000) sets the table size. The test
//! samples the process's resident set on a background thread while a
//! raw pgwire client reads a large SELECT, and reports the peak RSS
//! during the query plus the time to the first DataRow.
#![cfg(target_os = "linux")]
#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use esuyo_tsdb::pg::{start, AuthMode, PgConfig};
use esuyo_tsdb::Engine;

struct RawConn {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl RawConn {
    async fn connect(addr: SocketAddr) -> RawConn {
        let mut stream = TcpStream::connect(addr).await.expect("tcp");
        let mut body = 196_608i32.to_be_bytes().to_vec();
        for kv in ["user", "esuyo", "database", "esuyo"] {
            body.extend_from_slice(kv.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut frame = Vec::with_capacity(body.len() + 4);
        frame.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        frame.extend_from_slice(&body);
        stream.write_all(&frame).await.expect("startup");
        let mut conn = RawConn {
            stream,
            buf: Vec::new(),
        };
        loop {
            let (tag, _) = conn.read_msg().await;
            if tag == b'Z' {
                break;
            }
        }
        conn
    }

    async fn read_msg(&mut self) -> (u8, Vec<u8>) {
        loop {
            if self.buf.len() >= 5 {
                let len = i32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]);
                let total = 1 + len.max(4) as usize;
                if self.buf.len() >= total {
                    let tag = self.buf[0];
                    let payload = self.buf[5..total].to_vec();
                    self.buf.drain(..total);
                    return (tag, payload);
                }
            }
            let mut tmp = [0u8; 16384];
            let n = self.stream.read(&mut tmp).await.expect("read");
            assert!(n > 0, "connection closed mid-message");
            self.buf.extend_from_slice(&tmp[..n]);
        }
    }

    async fn start_query(&mut self, sql: &str) {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        frame.extend_from_slice(&payload);
        self.stream.write_all(&frame).await.expect("query");
    }

    async fn simple_query(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> {
        self.start_query(sql).await;
        let mut out = Vec::new();
        loop {
            let m = self.read_msg().await;
            let done = m.0 == b'Z';
            out.push(m);
            if done {
                return out;
            }
        }
    }
}

fn rss_kb() -> u64 {
    let s = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    let pages = s
        .split_whitespace()
        .nth(1)
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    pages * (unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64) / 1024
}

#[tokio::test]
#[ignore = "manual benchmark: cargo test --all-features --test select_stream_bench -- --ignored --exact select_stream_peak_rss_and_ttfb --nocapture"]
async fn select_stream_peak_rss_and_ttfb() {
    let rows: usize = std::env::var("ESUYO_BENCH_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000);

    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute("CREATE TABLE bench (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, pad TEXT)")
        .expect("create");
    for base in (0..rows).step_by(10_000) {
        let end = (base + 10_000).min(rows);
        let vals = (base..end)
            .map(|i| {
                format!(
                    "('2026-12-11 10:{:02}:{:02}', 'S', {}.0, {}, 'padding-value-{}')",
                    (i / 60) % 60,
                    i % 60,
                    i % 1000,
                    i,
                    i
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .execute(&format!("INSERT INTO bench VALUES {vals}"))
            .expect("seed");
    }

    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = start(engine, cfg).await.expect("start server");
    let mut raw = RawConn::connect(server.local_addr()).await;

    let stop = Arc::new(AtomicBool::new(false));
    let peak = Arc::new(AtomicU64::new(0));
    let stop_monitor = stop.clone();
    let peak_monitor = peak.clone();
    let monitor = std::thread::spawn(move || {
        while !stop_monitor.load(Ordering::Relaxed) {
            let r = rss_kb();
            peak_monitor.fetch_max(r, Ordering::Relaxed);
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    });

    let before = rss_kb();
    let t0 = std::time::Instant::now();
    raw.start_query("SELECT ts, sym, px, qty, pad FROM bench WHERE qty >= 0")
        .await;
    let mut ttfb = None;
    let mut rows_read = 0usize;
    let mut tags = Vec::new();
    loop {
        let (tag, _) = raw.read_msg().await;
        match tag {
            b'D' => {
                if ttfb.is_none() {
                    ttfb = Some(t0.elapsed());
                }
                rows_read += 1;
            }
            b'C' => tags.push(()),
            b'E' => panic!("SELECT error"),
            b'Z' => break,
            _ => {}
        }
    }
    let total = t0.elapsed();
    stop.store(true, Ordering::Relaxed);
    monitor.join().expect("monitor");
    let after = rss_kb();
    let peak = peak.load(Ordering::Relaxed);

    eprintln!(
        "BENCH rows={rows} rows_read={rows_read} ttfb_ms={:.2} total_ms={:.2} \
         rss_before_kb={before} rss_after_kb={after} rss_peak_kb={peak} \
         rss_delta_kb={}",
        ttfb.unwrap_or(total).as_secs_f64() * 1000.0,
        total.as_secs_f64() * 1000.0,
        peak.saturating_sub(before)
    );
    assert_eq!(rows_read, rows, "all rows returned");
    assert_eq!(tags.len(), 1);
    server.shutdown().await;
}

/// Small-query latency: a streamable SELECT and a materialised one,
/// each run enough times to average out noise. Run explicitly with
/// `cargo test --all-features --test select_stream_bench -- --ignored --exact
///  select_stream_small_query_latency --nocapture`.
#[tokio::test]
#[ignore = "manual benchmark: small-query latency"]
async fn select_stream_small_query_latency() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute("CREATE TABLE small (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    for base in (0..200usize).step_by(50) {
        let vals = (base..base + 50)
            .map(|i| {
                format!(
                    "('2026-12-11 10:{:02}:{:02}', 'S', {}.0)",
                    i / 60,
                    i % 60,
                    i % 10
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .execute(&format!("INSERT INTO small VALUES {vals}"))
            .expect("seed");
    }
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = start(engine, cfg).await.expect("start server");
    let mut raw = RawConn::connect(server.local_addr()).await;

    async fn bench(raw: &mut RawConn, sql: &str, iters: usize) -> f64 {
        // Warm up.
        for _ in 0..10 {
            let _ = raw.simple_query(sql).await;
        }
        let t0 = std::time::Instant::now();
        for _ in 0..iters {
            let msgs = raw.simple_query(sql).await;
            assert!(!msgs.iter().any(|(t, _)| *t == b'E'), "query error");
        }
        t0.elapsed().as_secs_f64() * 1_000_000.0 / iters as f64
    }

    let streamable = bench(&mut raw, "SELECT ts, sym, px FROM small WHERE px >= 0", 300).await;
    let materialized = bench(
        &mut raw,
        "SELECT * FROM (SELECT ts, sym, px FROM small WHERE px >= 0) x",
        300,
    )
    .await;
    eprintln!("BENCH small streamable_us={streamable:.1} materialized_us={materialized:.1}");
    server.shutdown().await;
}
