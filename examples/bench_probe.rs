//! Phase 7c micro-probe: split per-query fixed overhead for point
//! lookups (Q12 shape) into parse vs plan/execute components.
//!
//!   cargo run --release --example bench_probe -- <root> [n]
use std::time::Instant;

use esuyo_tsdb::{Engine, QueryResult};

fn timeit<F: FnMut() -> R, R>(label: &str, n: usize, mut f: F) {
    // warmup
    for _ in 0..50 {
        let _ = f();
    }
    let t0 = Instant::now();
    for _ in 0..n {
        let _ = f();
    }
    let us = t0.elapsed().as_secs_f64() * 1e6 / n as f64;
    println!("{label}: {us:.2} us/op");
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let root = args.first().cloned().unwrap_or_else(|| ":memory:".into());
    let n: usize = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(2000);
    let engine = if root == ":memory:" {
        let e = Engine::in_memory();
        for sql in [
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
            "INSERT INTO trades VALUES \
             ('2026-01-01 00:00:00', 'S0042', 10.0, 1), \
             ('2026-01-01 00:00:01', 'S0042', 11.0, 2), \
             ('2026-01-01 00:00:02', 'S0000', 12.0, 3)",
        ] {
            e.execute(sql).expect("seed");
        }
        e
    } else {
        Engine::open(&root).expect("open")
    };

    let same_sql = "SELECT px FROM trades WHERE sym = 'S0042' AND ts = '2026-01-01 00:00:01'";
    let probe_ts = [
        "2026-01-02 00:00:00.171339202",
        "2026-01-02 00:00:01.000000000",
        "2026-01-02 00:00:02.500000000",
    ];

    timeit("execute SELECT 1", n, || {
        engine.execute("SELECT 1").expect("q")
    });
    timeit("execute point (same sql)", n, || {
        engine.execute(same_sql).expect("q")
    });
    {
        let mut i = 0usize;
        timeit("execute point (varying sql)", n, || {
            let sql = format!(
                "SELECT px FROM trades WHERE sym = 'S0042' AND ts = '{}'",
                probe_ts[i % probe_ts.len()]
            );
            i += 1;
            engine.execute(&sql).expect("q")
        });
    }
    timeit("sqlparser parse only", n, || {
        sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, same_sql)
            .expect("parse")
    });
    timeit("execute count sym", n, || {
        engine
            .execute("SELECT count(*) FROM trades WHERE sym = 'S0042'")
            .expect("q")
    });
    timeit("execute point no-ts LIMIT 1", n, || {
        engine
            .execute("SELECT px FROM trades WHERE sym = 'S0042' LIMIT 1")
            .expect("q")
    });
    timeit("execute ts-eq only", n, || {
        engine
            .execute("SELECT px FROM trades WHERE ts = '2026-01-02 00:00:00.171339202'")
            .expect("q")
    });
    timeit("execute point ORDER+LIMIT", n, || {
        engine
            .execute(
                "SELECT px FROM trades WHERE sym = 'S0042' AND ts = '2026-01-02 00:00:00.171339202' ORDER BY ts LIMIT 1",
            )
            .expect("q")
    });

    if root != ":memory:" {
        let rootp = std::path::Path::new(&root);
        timeit("fs read_dir root", n, || {
            std::fs::read_dir(rootp).map(|rd| rd.count())
        });
        let part = rootp.join("2026.01.02").join("trades");
        let gen = part.join("gen-000001");
        timeit("fs metadata x4 + CURRENT read + .closed exists", n, || {
            let mut acc = 0u64;
            for c in ["ts", "sym", "px", "qty"] {
                acc += std::fs::metadata(gen.join(c)).map(|m| m.len()).unwrap_or(0);
            }
            acc += std::fs::read_to_string(part.join("CURRENT"))
                .map(|s| s.len() as u64)
                .unwrap_or(0);
            acc += part.join(".closed").exists() as u64;
            acc
        });
        timeit("fs read_dir partition root", n, || {
            std::fs::read_dir(rootp.join("2026.01.02").join("trades")).map(|rd| rd.count())
        });
    }
}

#[allow(dead_code)]
fn _rows(_: QueryResult) {}
