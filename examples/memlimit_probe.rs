//! Peak-memory probe for materialising queries.
//!
//! Loads `N` rows into an in-memory table, runs one memory-hungry query,
//! and reports Linux peak RSS (`VmHWM`) before and after. Run under a
//! `ulimit -v` cap so a pathological query can never put the host at risk:
//!
//! ```sh
//! (ulimit -v 8388608; time ./target/release/examples/memlimit_probe \
//!     --rows 8000000 --query order)
//! ```
//!
//! This is a measurement harness, not a test: it prints numbers and
//! exits. `tests/memlimit.rs` asserts the enforced limits.

use esuyo_tsdb::{Engine, EngineOptions, QueryResult};
use std::time::Instant;

fn peak_rss_kb() -> u64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for line in s.lines() {
        if let Some(v) = line.strip_prefix("VmHWM:") {
            return v
                .split_whitespace()
                .next()
                .and_then(|x| x.parse().ok())
                .unwrap_or(0);
        }
    }
    0
}

fn arg(name: &str, default: &str) -> String {
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        if a == name {
            return it.next().unwrap_or_else(|| default.to_string());
        }
    }
    default.to_string()
}

fn main() {
    let rows: usize = arg("--rows", "8000000").parse().expect("bad --rows");
    let query = arg("--query", "order");
    let batch = 10_000usize;

    // Use the engine defaults here: the point of the baseline is to see
    // what today's unbounded materialisation costs. After the fix the
    // same harness with a small `--query-memory-limit` should reject the
    // big query well before the cap; that is covered by the tests.
    let engine = Engine::in_memory_with_options(EngineOptions::default());
    engine
        .execute("CREATE TABLE probe (k LONG, v LONG)")
        .expect("create");
    let t = Instant::now();
    let mut loaded = 0usize;
    while loaded < rows {
        let n = batch.min(rows - loaded);
        let mut sql = String::with_capacity(n * 24 + 32);
        sql.push_str("INSERT INTO probe VALUES ");
        for i in 0..n {
            if i > 0 {
                sql.push(',');
            }
            let k = (loaded + i) as i64;
            // A deterministic pseudo-random key so sorting does no
            // shortcut on an already ordered input.
            let v = (k.wrapping_mul(2_654_435_761).wrapping_add(101)) & 0x7fff_ffff;
            sql.push_str(&format!("({k},{v})"));
        }
        match engine.execute(&sql) {
            Ok(QueryResult::Command { .. }) => {}
            Ok(_) => panic!("unexpected row result from INSERT"),
            Err(e) => panic!("insert failed: {e}"),
        }
        loaded += n;
    }
    println!(
        "loaded rows={rows} load_ms={:.0} peak_rss_kb={}",
        t.elapsed().as_secs_f64() * 1e3,
        peak_rss_kb()
    );

    let before = peak_rss_kb();
    let t = Instant::now();
    let sql = match query.as_str() {
        "order" => "SELECT k, v FROM probe ORDER BY v",
        "group" => "SELECT k % 1000000 AS g, count(*) FROM probe GROUP BY g",
        "window" => "SELECT k, row_number() OVER (ORDER BY v) AS rn FROM probe",
        other => panic!("unknown --query {other}"),
    };
    match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => println!(
            "query={query} rows={} query_ms={:.0} peak_rss_before_kb={before} peak_rss_after_kb={}",
            rs.row_count(),
            t.elapsed().as_secs_f64() * 1e3,
            peak_rss_kb()
        ),
        Ok(QueryResult::Command { tag, .. }) => println!("query={query} command={tag}"),
        Err(e) => println!(
            "query={query} error={e} query_ms={:.0} peak_rss_kb={}",
            t.elapsed().as_secs_f64() * 1e3,
            peak_rss_kb()
        ),
    }
}
