//! Correlated-subquery measurement driver (round 2).
//!
//! Usage: `cargo run --release --example corr_bench -- [rows]`
//!   * default 1,000,000 trades x 1,000,000 quotes (100 symbols)
//!
//! Generates trades/quotes in memory, then times the correlated
//! shapes against hand-written equivalents where they exist,
//! printing seconds, result rows and a value checksum per query
//! (checksums make scalar-subquery vs hand-ASOF equivalence
//! verifiable from the output alone).

use std::time::Instant;

use esuyo_tsdb::*;

/// xorshift64* step (same generator family as examples/bench.rs).
fn step(x: &mut u64) -> u64 {
    *x ^= *x << 13;
    *x ^= *x >> 7;
    *x ^= *x << 17;
    *x
}

/// Format an epoch-ns timestamp as `YYYY-MM-DD HH:MM:SS.fff`
/// (Howard Hinnant's civil-from-days algorithm).
fn fmt_ts(ns: i64) -> String {
    let secs = ns.div_euclid(1_000_000_000);
    let ms = ns.rem_euclid(1_000_000_000) / 1_000_000;
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{:03}",
        sod / 3600,
        (sod / 60) % 60,
        sod % 60,
        ms
    )
}

fn fnum(v: &Value) -> f64 {
    match v {
        Value::Float(x) => *x,
        Value::Long(x) => *x as f64,
        Value::Null => 0.0,
        other => panic!("numeric expected, got {other:?}"),
    }
}

/// Time one query (warmup + timed run); returns (secs, rows, checksum).
fn timed(engine: &Engine, sql: &str) -> (f64, usize, f64) {
    let run = |engine: &Engine| -> (usize, f64) {
        match engine.execute(sql).unwrap() {
            QueryResult::Rows(rs) => {
                let rows = rs.rows();
                let n = rows.len();
                let mut sum = 0.0f64;
                for r in &rows {
                    for v in r {
                        sum += fnum(v);
                    }
                }
                (n, sum)
            }
            other => panic!("expected rows for {sql:?}, got {other:?}"),
        }
    };
    let _ = run(engine);
    let t0 = Instant::now();
    let (n, sum) = run(engine);
    (t0.elapsed().as_secs_f64(), n, sum)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let rows: usize = args
        .first()
        .map(|a| a.parse().expect("rows argument must be a number"))
        .unwrap_or(1_000_000);
    let syms = 100usize;

    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .unwrap();
    engine
        .execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)")
        .unwrap();

    // 2024-01-01T00:00:00Z in epoch ns; step 0.6s per row (~7 days).
    let base: i64 = 1_704_067_200_000_000_000;
    let step_ns: i64 = 600_000_000;
    let mut x: u64 = 0x9E3779B97F4A7C15;
    let t_gen = Instant::now();
    let chunk = 5_000usize;
    let mut done = 0usize;
    while done < rows {
        let n = chunk.min(rows - done);
        let mut sql = String::with_capacity(n * 48);
        sql.push_str("INSERT INTO trades VALUES ");
        for i in 0..n {
            let v = step(&mut x);
            let ts = fmt_ts(base + (done + i) as i64 * step_ns);
            let px = (v % 100_000) as f64 / 100.0;
            if i > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("('{ts}', 'S{:03}', {px})", v % syms as u64));
        }
        engine.execute(&sql).unwrap();
        done += n;
    }
    done = 0;
    while done < rows {
        let n = chunk.min(rows - done);
        let mut sql = String::with_capacity(n * 48);
        sql.push_str("INSERT INTO quotes VALUES ");
        for i in 0..n {
            let v = step(&mut x);
            let ts = fmt_ts(base + (done + i) as i64 * step_ns + step_ns / 2);
            let bid = (v % 100_000) as f64 / 100.0;
            if i > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("('{ts}', 'S{:03}', {bid})", v % syms as u64));
        }
        engine.execute(&sql).unwrap();
        done += n;
    }
    println!("# corr_bench: {rows} trades x {rows} quotes, {syms} symbols");
    println!("# data generation: {:.2}s", t_gen.elapsed().as_secs_f64());
    println!();

    let queries: &[(&str, &str)] = &[
        (
            "asof_scalar (decorrelated)",
            "SELECT (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.ts <= t.ts \
             ORDER BY q.ts DESC LIMIT 1) FROM trades t",
        ),
        (
            "asof_hand_join",
            "SELECT q.bid FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym)",
        ),
        (
            "rev_asof_scalar (following)",
            "SELECT (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.ts >= t.ts \
             ORDER BY q.ts ASC LIMIT 1) FROM trades t",
        ),
        (
            "limit1_window",
            "SELECT (SELECT q.bid FROM quotes q WHERE q.sym = t.sym \
             ORDER BY q.ts DESC LIMIT 1) FROM trades t",
        ),
        (
            "exists_mixed_count",
            "SELECT count(*) FROM trades t WHERE EXISTS \
             (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.bid > t.px)",
        ),
        (
            "not_exists_mixed_count",
            "SELECT count(*) FROM trades t WHERE NOT EXISTS \
             (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.bid > t.px)",
        ),
        (
            "lateral_limit2_count",
            "SELECT count(*) FROM trades t, LATERAL \
             (SELECT q.bid FROM quotes q WHERE q.sym = t.sym ORDER BY q.ts DESC LIMIT 2) s",
        ),
        (
            "in_correlated_count",
            "SELECT count(*) FROM trades t WHERE t.px IN \
             (SELECT q.bid FROM quotes q WHERE q.sym = t.sym)",
        ),
    ];

    println!("| query | secs | rows | checksum |");
    println!("|---|---|---|---|");
    for (name, sql) in queries {
        let (secs, n, sum) = timed(&engine, sql);
        println!("| {name} | {secs:.3} | {n} | {sum:.2} |");
    }
}
