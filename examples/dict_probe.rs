//! Step 0 probe: per-query symbol-dictionary snapshot cost.
//!
//! Builds two on-disk databases (1k and 1M dictionary symbols), each
//! with the same 3-row `tiny` table, then times a tiny query
//! (`SELECT COUNT(*) FROM tiny`) on both. Before the O(1) shared-arena
//! snapshot fix, the 1M-symbol dictionary added ~250-300 ms to every
//! query; after the fix the times should be nearly identical and the
//! fixed per-query overhead should be well under 0.3 ms in release.
//!
//! Usage: `cargo run --release --example dict_probe`

use std::time::Instant;

use esuyo_tsdb::{Database, Engine};

fn build(n_symbols: usize, prefix: &str, tag: &str) -> (std::path::PathBuf, Engine) {
    let dir = std::env::temp_dir().join(format!("dictprobe_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let db = Database::open(&dir).expect("open db");
        for i in 0..n_symbols {
            db.intern_symbol(&format!("{prefix}{i}")).expect("intern");
        }
        db.flush().expect("flush dict");
    }
    let engine = Engine::open(&dir).expect("open engine");
    engine
        .execute("CREATE TABLE tiny (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create tiny");
    engine
        .execute(&format!(
            "INSERT INTO tiny VALUES ('2026-12-11 10:00:00', '{prefix}1', 1.5), \
             ('2026-12-11 10:01:00', '{prefix}2', 2.5), \
             ('2026-12-11 10:02:00', '{prefix}1', 3.5)"
        ))
        .expect("insert tiny");
    (dir, engine)
}

fn time_queries(engine: &Engine, label: &str, iters: usize) -> (f64, f64) {
    // Warmup.
    for _ in 0..10 {
        let _ = engine.execute("SELECT COUNT(*) FROM tiny").expect("query");
    }
    let mut times: Vec<f64> = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        let _ = engine.execute("SELECT COUNT(*) FROM tiny").expect("query");
        times.push(t0.elapsed().as_secs_f64() * 1e3);
    }
    times.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let min = times.first().copied().unwrap_or(0.0);
    let median = times.get(times.len() / 2).copied().unwrap_or(0.0);
    println!("{label}: min {min:.3} ms, median {median:.3} ms over {iters} runs");
    (min, median)
}

fn main() {
    let iters: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(50);
    let (dir_small, small) = build(1_000, "S", "small");
    let (dir_large, large) = build(1_000_000, "W", "large");

    let (small_min, small_med) = time_queries(&small, "dict=1k  ", iters);
    let (large_min, large_med) = time_queries(&large, "dict=1M  ", iters);

    println!(
        "ratio 1M/1k: min {:.2}x, median {:.2}x",
        large_min / small_min.max(1e-9),
        large_med / small_med.max(1e-9)
    );
    println!(
        "fixed tiny-query overhead target < 0.3 ms: small min {small_min:.3} ms, large min {large_min:.3} ms"
    );

    let _ = std::fs::remove_dir_all(&dir_small);
    let _ = std::fs::remove_dir_all(&dir_large);
}
