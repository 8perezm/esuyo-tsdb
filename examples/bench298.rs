//! Speed probe for fix-from-tail-298 (parse/planner path only).
//! Usage: bench298 point|insert100
//! Prints elapsed milliseconds and a checksum so both binaries can
//! be checked to have done identical work.
use esuyo_tsdb::{Engine, QueryResult};
use std::time::Instant;

fn ts_of(i: i64) -> String {
    // 2026-01-01 00:00:00 + i minutes, formatted manually.
    let days = 1 + i / 1440;
    let mins = i % 1440;
    format!("2026-01-{:02} {:02}:{:02}:00", days, mins / 60, mins % 60)
}

fn rows_text(rs: &esuyo_tsdb::QueryResult) -> Vec<Vec<Option<String>>> {
    match rs {
        QueryResult::Rows(r) => r.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn main() {
    let mode = std::env::args()
        .nth(1)
        .expect("usage: bench298 point|insert100");
    let e = Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .unwrap();
    let syms = ["AAPL", "MSFT", "IBM", "DST"];
    if mode == "point" {
        // Seed 20,000 rows in 1000-row batches (untimed).
        for base in (0..20_000i64).step_by(1000) {
            let vals: Vec<String> = (base..base + 1000)
                .map(|i| format!("('{}','{}',{}.5)", ts_of(i), syms[(i % 4) as usize], i))
                .collect();
            e.execute(&format!("INSERT INTO t VALUES {}", vals.join(",")))
                .unwrap();
        }
        let probes: Vec<String> = (0..20_000i64)
            .map(|i| {
                format!(
                    "SELECT px FROM t WHERE ts = '{}' AND sym = '{}'",
                    ts_of(i),
                    syms[(i % 4) as usize]
                )
            })
            .collect();
        let t0 = Instant::now();
        let mut checksum = String::new();
        for q in &probes {
            let r = e.execute(q).unwrap();
            let rows = rows_text(&r);
            assert_eq!(rows.len(), 1, "point select must hit exactly one row: {q}");
            checksum = rows[0][0].clone().unwrap_or_default();
        }
        println!(
            "mode=point n=20000 elapsed_ms={} last={}",
            t0.elapsed().as_millis(),
            checksum
        );
    } else if mode == "insert100" {
        // 200 timed 100-row INSERTs (20,000 rows).
        let batches: Vec<String> = (0..200i64)
            .map(|b| {
                let vals: Vec<String> = (0..100i64)
                    .map(|j| {
                        let i = b * 100 + j;
                        format!("('{}','{}',{}.5)", ts_of(i), syms[(i % 4) as usize], i)
                    })
                    .collect();
                format!("INSERT INTO t VALUES {}", vals.join(","))
            })
            .collect();
        let t0 = Instant::now();
        for q in &batches {
            e.execute(q).unwrap();
        }
        let ms = t0.elapsed().as_millis();
        let cnt = rows_text(&e.execute("SELECT count(*) FROM t").unwrap());
        println!(
            "mode=insert100 n=20000 elapsed_ms={} count={:?}",
            ms, cnt[0][0]
        );
    } else {
        panic!("unknown mode {mode}");
    }
}
