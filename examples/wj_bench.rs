//! WINDOW JOIN (`wj`/`wj1`) benchmark driver.
//!
//! Builds `quotes`/`trades` tables (round-robin symbols, timestamps
//! strictly increasing in storage order, quotes spanning the same
//! interval as trades) in one or more layouts, then times the
//! headline plain-column WINDOW JOIN query per rayon thread count:
//!
//! * `plain`   — on-disk partitioned, no clustering (grouped index
//!   over time-sorted storage serves the direct executor);
//! * `cluster` — `CLUSTER BY (sym)` with the partition sealed
//!   (parted index serves the direct executor);
//! * `mem`     — in-memory engine, loaded with SQL INSERTs (keep the
//!   scale modest there; it is meant for small/medium comparisons).
//!
//! Usage:
//!   cargo run --release --example wj_bench -- [--quotes N] [--trades N]
//!       [--syms N] [--window 1s] [--layouts plain,cluster,mem]
//!       [--threads 1,4,20] [--runs 3] [--warmup 1] [--modes WJ,WJ1]
//!
//! Defaults mirror the reference shape: 20M quotes / 2M trades,
//! 100 symbols, ±1s windows. The quotes span (rows × 4µs) must stay
//! within one day for the single-partition disk layouts. One warmup
//! run per (layout, mode, thread count) precedes the timed runs
//! (it also builds the shared group-index cache); a COUNT(*)
//! checksum is printed per run and cross-checked across thread
//! counts so a silently different result cannot hide in the timings.

use std::time::Instant;

use esuyo_tsdb::*;

/// xorshift64* step, shared by the disk and in-memory builders so
/// both layouts see the identical value sequence.
fn step(x: &mut u64) -> u64 {
    *x ^= *x << 13;
    *x ^= *x >> 7;
    *x ^= *x << 17;
    *x
}

const BASE_NS: i64 = 1_796_947_200_000_000_000; // 2026-12-11 00:00:00 UTC
const QUOTE_INTERVAL_NS: i64 = 4_000;
const QUOTE_SEED: u64 = 1442695040888963407;
const TRADE_SEED: u64 = 88172645463325252;

fn cpu_label() -> String {
    std::env::var("PROCESSOR_IDENTIFIER").unwrap_or_else(|_| "unknown CPU".to_string())
}

fn get_arg(args: &[String], name: &str) -> Option<String> {
    let prefix = format!("{name}=");
    for (i, a) in args.iter().enumerate() {
        if let Some(v) = a.strip_prefix(&prefix) {
            return Some(v.to_string());
        }
        if a == name {
            return args.get(i + 1).cloned();
        }
    }
    None
}

fn get_usize(args: &[String], name: &str, def: usize) -> usize {
    get_arg(args, name)
        .and_then(|v| v.parse().ok())
        .unwrap_or(def)
}

fn schema() -> Vec<ColumnDef> {
    vec![
        ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
        ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
        ColumnDef::new("px", ColumnType::Float).unwrap(),
        ColumnDef::new("qty", ColumnType::Long).unwrap(),
    ]
}

/// Append `rows` generated rows (round-robin symbols, increasing
/// timestamps) to one disk table in `db`, flushing at the end and
/// sealing the partition when `cluster` is set.
#[allow(clippy::too_many_arguments)]
fn build_disk_table(
    db: &Database,
    name: &str,
    rows: usize,
    interval_ns: i64,
    sym_ids: &[u32],
    seed: u64,
    cluster: bool,
    date: Date,
) {
    let mut tbl = db
        .create_table_with_options(
            name,
            schema(),
            if cluster {
                Some("sym".to_string())
            } else {
                None
            },
        )
        .unwrap();
    let mut x = seed;
    let mut done = 0usize;
    while done < rows {
        let n = 1_000_000usize.min(rows - done);
        let mut ts = Vec::with_capacity(n);
        let mut sy = Vec::with_capacity(n);
        let mut px = Vec::with_capacity(n);
        let mut q = Vec::with_capacity(n);
        for i in 0..n {
            let idx = done + i;
            let v = step(&mut x);
            ts.push(BASE_NS + idx as i64 * interval_ns);
            sy.push(sym_ids[idx % sym_ids.len()]);
            px.push(90.0 + (v % 4000) as f64 / 100.0);
            q.push((v % 9 + 1) as i64);
        }
        tbl.append(
            date,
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
    tbl.flush().unwrap();
    if cluster {
        tbl.close_partition(date).unwrap();
    }
}

fn build_disk_layout(
    dir: &std::path::Path,
    cluster: bool,
    n_quotes: usize,
    n_trades: usize,
    trade_interval_ns: i64,
    nsyms: usize,
) -> Engine {
    let _ = std::fs::remove_dir_all(dir);
    let db = Database::open(dir).unwrap();
    let sym_ids: Vec<u32> = (0..nsyms)
        .map(|i| db.intern_symbol(&format!("S{i:03}")).unwrap())
        .collect();
    let date = Date::new(2026, 12, 11).unwrap();
    build_disk_table(
        &db,
        "quotes",
        n_quotes,
        QUOTE_INTERVAL_NS,
        &sym_ids,
        QUOTE_SEED,
        cluster,
        date,
    );
    build_disk_table(
        &db,
        "trades",
        n_trades,
        trade_interval_ns,
        &sym_ids,
        TRADE_SEED,
        cluster,
        date,
    );
    db.flush().unwrap();
    Engine::open(dir).unwrap()
}

/// Days-from-civil (Howard Hinnant's algorithm), for formatting
/// in-memory insert timestamps.
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y_adj = if m <= 2 { y - 1 } else { y };
    let era = if y_adj >= 0 { y_adj } else { y_adj - 399 } / 400;
    let yoe = y_adj - era * 400;
    let mp = ((m + 9) % 12) as i64;
    let doy = (153 * mp + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn fmt_offset_ts(offset_ns: i64) -> String {
    let total_secs = offset_ns / 1_000_000_000;
    let nanos = offset_ns % 1_000_000_000;
    let days = total_secs.div_euclid(86_400);
    let sod = total_secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days_from_civil(2026, 12, 11) + days);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{:09}",
        sod / 3600,
        (sod % 3600) / 60,
        sod % 60,
        nanos
    )
}

/// Load one in-memory table with chunked SQL INSERTs, generating the
/// same value sequence as [`build_disk_table`].
fn build_mem_table(
    engine: &Engine,
    name: &str,
    rows: usize,
    interval_ns: i64,
    nsyms: usize,
    seed: u64,
) {
    engine
        .execute(&format!(
            "CREATE TABLE {name} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"
        ))
        .unwrap();
    let mut x = seed;
    let mut done = 0usize;
    while done < rows {
        let n = 5_000usize.min(rows - done);
        let mut vals = String::with_capacity(n * 48);
        for i in 0..n {
            let idx = done + i;
            let v = step(&mut x);
            if i > 0 {
                vals.push_str(", ");
            }
            vals.push_str(&format!(
                "('{}', 'S{:03}', {:.2}, {})",
                fmt_offset_ts(idx as i64 * interval_ns),
                idx % nsyms,
                90.0 + (v % 4000) as f64 / 100.0,
                (v % 9 + 1) as i64,
            ));
        }
        engine
            .execute(&format!("INSERT INTO {name} VALUES {vals}"))
            .unwrap();
        done += n;
    }
}

fn build_mem_layout(
    n_quotes: usize,
    n_trades: usize,
    trade_interval_ns: i64,
    nsyms: usize,
) -> Engine {
    let engine = Engine::in_memory();
    build_mem_table(
        &engine,
        "quotes",
        n_quotes,
        QUOTE_INTERVAL_NS,
        nsyms,
        QUOTE_SEED,
    );
    build_mem_table(
        &engine,
        "trades",
        n_trades,
        trade_interval_ns,
        nsyms,
        TRADE_SEED,
    );
    engine
}

/// Execute `sql` once; returns (seconds, row count, COUNT(*)
/// column checksum). Timing stops before the checksum walk.
fn timed(engine: &Engine, sql: &str) -> (f64, usize, i64) {
    let t0 = Instant::now();
    let r = engine.execute(sql).unwrap();
    let secs = t0.elapsed().as_secs_f64();
    match r {
        QueryResult::Rows(rs) => {
            let n = rs.row_count();
            let mut checksum: i64 = 0;
            for row in rs.rows().iter() {
                if let Some(Value::Long(v)) = row.get(1) {
                    checksum += v;
                }
            }
            (secs, n, checksum)
        }
        _ => (secs, 0, 0),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let n_quotes = get_usize(&args, "--quotes", 20_000_000);
    let n_trades = get_usize(&args, "--trades", 2_000_000);
    let nsyms = get_usize(&args, "--syms", 100).max(1);
    let window = get_arg(&args, "--window").unwrap_or_else(|| "1s".to_string());
    let layouts = get_arg(&args, "--layouts").unwrap_or_else(|| "plain,cluster".to_string());
    let threads_arg = get_arg(&args, "--threads").unwrap_or_else(|| "1,4,20".to_string());
    let modes_arg = get_arg(&args, "--modes").unwrap_or_else(|| "WJ,WJ1".to_string());
    let runs = get_usize(&args, "--runs", 3).max(1);
    let warmup = get_usize(&args, "--warmup", 1);

    let thread_list: Vec<usize> = threads_arg
        .split(',')
        .filter_map(|s| s.trim().parse::<usize>().ok())
        .filter(|&t| t > 0)
        .collect();
    let thread_list = if thread_list.is_empty() {
        vec![1]
    } else {
        thread_list
    };
    // Trades spaced so both tables span the same interval.
    let trade_interval_ns =
        ((n_quotes.max(1) as i64 * QUOTE_INTERVAL_NS) / (n_trades.max(1) as i64)).max(1);

    println!("# esuyo-tsdb WINDOW JOIN benchmark");
    println!();
    println!("- quotes: {n_quotes}");
    println!("- trades: {n_trades}");
    println!("- symbols: {nsyms}");
    println!("- window: ±{window}");
    println!("- layouts: {layouts}");
    println!(
        "- threads: {}",
        thread_list
            .iter()
            .map(usize::to_string)
            .collect::<Vec<_>>()
            .join(",")
    );
    println!("- runs: {runs} (+{warmup} warmup)");
    println!("- CPU: {}", cpu_label());
    println!(
        "- available parallelism: {}",
        std::thread::available_parallelism()
            .map(|n| n.get().to_string())
            .unwrap_or_else(|_| "unknown".to_string())
    );
    println!();

    for layout in layouts.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let t_build = Instant::now();
        let engine = match layout {
            "plain" => {
                let dir =
                    std::env::temp_dir().join(format!("wj_bench_plain_{}", std::process::id()));
                build_disk_layout(&dir, false, n_quotes, n_trades, trade_interval_ns, nsyms)
            }
            "cluster" => {
                let dir =
                    std::env::temp_dir().join(format!("wj_bench_cluster_{}", std::process::id()));
                build_disk_layout(&dir, true, n_quotes, n_trades, trade_interval_ns, nsyms)
            }
            "mem" => build_mem_layout(n_quotes, n_trades, trade_interval_ns, nsyms),
            other => panic!("unknown layout {other:?} (expected plain, cluster or mem)"),
        };
        println!(
            "layout={layout} build_secs={:.1}",
            t_build.elapsed().as_secs_f64()
        );

        for mode in modes_arg
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let sql = format!(
                "SELECT t.sym, COUNT(*), SUM(q.px), AVG(q.px), MIN(q.px), MAX(q.px), \
                 FIRST(q.px), LAST(q.px), SUM(q.qty) \
                 FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
                 RANGE BETWEEN {window} PRECEDING AND {window} FOLLOWING {mode}"
            );
            let mut expected_checksum: Option<i64> = None;
            for &threads in &thread_list {
                let pool = rayon::ThreadPoolBuilder::new()
                    .num_threads(threads)
                    .build()
                    .expect("rayon pool");
                for _ in 0..warmup {
                    let _ = pool.install(|| engine.execute(&sql).unwrap());
                }
                for run in 1..=runs {
                    let (secs, nrows, checksum) = pool.install(|| timed(&engine, &sql));
                    let consistent = match expected_checksum {
                        None => {
                            expected_checksum = Some(checksum);
                            true
                        }
                        Some(c) => c == checksum,
                    };
                    println!(
                        "layout={layout} mode={mode} window={window} threads={threads} \
                         run={run} secs={secs:.3} trades_per_sec={:.0} rows={nrows} \
                         count_checksum={checksum} checksum_consistent={consistent}",
                        n_trades as f64 / secs.max(1e-9),
                    );
                }
            }
        }
        drop(engine);
        if layout != "mem" {
            let dir =
                std::env::temp_dir().join(format!("wj_bench_{layout}_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
