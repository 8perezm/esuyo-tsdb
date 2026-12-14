// DELETE performance gates (DELETE design §19, task 13).
//
// Self-contained, Linux-only benchmark. It measures, in one process:
//
//   1. DELETE throughput for a full-scan predicate, a symbol-pruned
//      predicate, a whole-table delete and a sealed (clustered) slice.
//   2. Read cost on the *same* rows with 0%, 1%, 10% and 50% tombstones
//      (full scan, selective scan, count(*) and a narrowed count(*)).
//   3. INSERT p50/p99 while a large DELETE is scanning versus the same
//      INSERTs with no DELETE running — the owner's first priority (§11).
//
// Usage (release build, under the shared bench lock on the Linux node):
//
//   cargo run --release --example bench_delete -- \
//       --rows 5000000 --days 4 --inserts 2000 --insert-batch 20
//
// All numbers are printed as a markdown table plus a `GATE` line per
// budget. A violated gate makes the process exit non-zero so the script
// can be used as an acceptance check, not just a number printer.
//
// No kdb content, no private data, loopback/embedded API only.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::{Batch, ColumnData, Database, Date, Engine, QueryResult, Value};

#[derive(Clone, Debug)]
struct Args {
    rows: usize,
    days: usize,
    inserts: usize,
    insert_batch: usize,
    syms: usize,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            rows: 20_000_000,
            days: 4,
            inserts: 5000,
            insert_batch: 20,
            syms: 100,
        }
    }
}

fn parse_args() -> Args {
    let mut a = Args::default();
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < argv.len() {
        let val = |name: &str| -> usize {
            argv.get(i + 1)
                .unwrap_or_else(|| panic!("{name} needs a value"))
                .parse()
                .unwrap_or_else(|e| panic!("bad {name}: {e}"))
        };
        match argv[i].as_str() {
            "--rows" => a.rows = val("--rows"),
            "--days" => a.days = val("--days"),
            "--inserts" => a.inserts = val("--inserts"),
            "--insert-batch" => a.insert_batch = val("--insert-batch"),
            "--syms" => a.syms = val("--syms"),
            other => panic!("unknown arg {other}"),
        }
        i += 2;
    }
    a
}

fn scalar(engine: &Engine, sql: &str) -> f64 {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Float(v)) => *v,
            Some(Value::Long(v)) => *v as f64,
            other => panic!("unexpected scalar {other:?} for {sql}"),
        },
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn command(engine: &Engine, sql: &str) -> u64 {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Command { rows_affected, .. } => rows_affected,
        other => panic!("expected command for {sql}, got {other:?}"),
    }
}

fn create_table(engine: &Engine, name: &str, clustered: bool) {
    let cluster = if clustered { " CLUSTER BY (sym)" } else { "" };
    command(
        engine,
        &format!("CREATE TABLE {name} (ts TIMESTAMP, sym SYMBOL, px DOUBLE){cluster}"),
    );
}

/// Bulk-load `n` deterministic rows starting at `base` into `table`
/// through the fast `Table::append` path (SQL multi-row INSERT would
/// dominate setup time at tens of millions of rows). `px` cycles over
/// 1000 steps (0.0, 0.1, .. 99.9) so `px < 1.0` is exactly 1% of the
/// table, `px < 10.0` is 10% and `px < 50.0` is 50%. All rows share one
/// date; the queries filter on px/sym, not ts.
fn insert_rows(root: &std::path::Path, table: &str, base: usize, n: usize, syms: usize) {
    let db = Database::open(root).expect("bulk-load db open");
    let mut handle = db.table(table).expect("bulk-load table");
    let ids: Vec<u32> = (0..syms)
        .map(|s| db.intern_symbol(&format!("S{s:04}")).expect("intern"))
        .collect();
    let date = Date::parse("2026.12.11").expect("date");
    const CHUNK: usize = 1_000_000;
    let mut done = 0;
    while done < n {
        let take = CHUNK.min(n - done);
        let mut ts = Vec::with_capacity(take);
        let mut sy = Vec::with_capacity(take);
        let mut px = Vec::with_capacity(take);
        for j in 0..take {
            let idx = base + done + j;
            ts.push(1_767_000_000_000_000_000i64 + idx as i64 * 1_000_000);
            sy.push(ids[idx % syms]);
            px.push((idx % 1000) as f64 / 10.0);
        }
        handle
            .append(
                date,
                Batch::new(vec![
                    ColumnData::Timestamp(ts),
                    ColumnData::Symbol(sy),
                    ColumnData::Float(px),
                ]),
            )
            .expect("append");
        done += take;
    }
    handle.flush().expect("flush");
}

fn timed<F: FnOnce() -> T, T>(f: F) -> (Duration, T) {
    let t = Instant::now();
    let out = f();
    (t.elapsed(), out)
}

fn pct(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

/// Time a DELETE shape. `rows` is the number matched (asserted > 0 so a
/// broken predicate cannot pass as a fast delete).
fn delete_shape(
    root: &std::path::Path,
    name: &str,
    clustered: bool,
    rows: usize,
    sql: &str,
    select_sql: &str,
) -> (f64, f64) {
    {
        let setup = Engine::open(root).expect("setup delete shape");
        command(&setup, &format!("DROP TABLE IF EXISTS {name}"));
        create_table(&setup, name, clustered);
    }
    insert_rows(root, name, 0, rows, 100);
    let engine = Engine::open(root).expect("open delete shape");
    // Warm both paths, then time the equivalent SELECT and the DELETE
    // on the same rows: the §19 budget is DELETE ≤1.25× SELECT.
    let _ = scalar(&engine, select_sql);
    let (sel, _) = timed(|| scalar(&engine, select_sql));
    let (del, n) = timed(|| command(&engine, sql));
    assert!(n > 0, "DELETE shape {name} matched no rows");
    let live = scalar(&engine, &format!("SELECT COUNT(*) FROM {name}"));
    assert_eq!(live as usize, rows - n as usize, "wrong tag for {name}");
    drop(engine);
    (del.as_secs_f64(), sel.as_secs_f64())
}

#[derive(Clone, Copy)]
struct ReadCase {
    label: &'static str,
    sql: &'static str,
}

const READS: [ReadCase; 4] = [
    ReadCase {
        label: "sum(px) full scan",
        sql: "SELECT SUM(px) FROM reads",
    },
    ReadCase {
        label: "sum(px) where sym='S0042'",
        sql: "SELECT SUM(px) FROM reads WHERE sym = 'S0042'",
    },
    ReadCase {
        label: "count(*)",
        sql: "SELECT COUNT(*) FROM reads",
    },
    ReadCase {
        label: "count(*) where px<200",
        sql: "SELECT COUNT(*) FROM reads WHERE px < 200.0",
    },
];

/// Read degradation at increasing tombstone fractions. The 0% column is
/// measured first on the untouched table; each later column follows the
/// matching DELETE, so all columns read the same physical rows.
fn read_degradation(root: &std::path::Path, rows: usize) -> Vec<(String, [f64; 4])> {
    {
        let setup = Engine::open(root).expect("setup reads");
        command(&setup, "DROP TABLE IF EXISTS reads");
        create_table(&setup, "reads", false);
    }
    insert_rows(root, "reads", 0, rows, 100);
    let engine = Engine::open(root).expect("open reads");

    let measure = |engine: &Engine| -> [f64; 4] {
        // Median of several runs: at these row counts a single timed
        // pass is dominated by page-fault and scheduler noise.
        const REPS: usize = 9;
        let mut samples: Vec<[f64; 4]> = Vec::with_capacity(REPS);
        for rep in 0..REPS {
            let mut out = [0.0; 4];
            for (i, r) in READS.iter().enumerate() {
                let (d, _) = timed(|| scalar(engine, r.sql));
                out[i] = d.as_secs_f64();
            }
            if rep > 0 {
                samples.push(out); // discard the cold pass
            }
        }
        let mut out = [0.0; 4];
        for i in 0..4 {
            samples.sort_by(|a, b| a[i].partial_cmp(&b[i]).unwrap());
            out[i] = samples[samples.len() / 2][i];
        }
        out
    };

    let mut out = Vec::new();
    out.push(("0% (baseline)".to_string(), measure(&engine)));
    let cuts = [
        ("1%", "DELETE FROM reads WHERE px < 1.0"),
        ("10%", "DELETE FROM reads WHERE px < 10.0"),
        ("50%", "DELETE FROM reads WHERE px < 50.0"),
    ];
    for (label, sql) in cuts {
        command(&engine, sql);
        out.push((label.to_string(), measure(&engine)));
    }
    drop(engine);
    out
}

/// INSERT latency under a concurrent large DELETE. The DELETE thread
/// sets `in_flight` before its scan and clears it on return; only INSERTs
/// that actually overlap are counted in the "during" sample, and the
/// overlap count is reported so a too-short run cannot look like a pass.
fn insert_during_delete(
    root: &std::path::Path,
    rows: usize,
    inserts: usize,
    batch: usize,
) -> (Vec<Duration>, Vec<Duration>, usize) {
    {
        let setup = Engine::open(root).expect("setup flow");
        command(&setup, "DROP TABLE IF EXISTS flow");
        create_table(&setup, "flow", false);
    }
    insert_rows(root, "flow", 0, rows, 100);
    let engine = Arc::new(Engine::open(root).expect("open insert/delete"));
    command(&engine, "DROP TABLE IF EXISTS flow_ins");
    create_table(&engine, "flow_ins", false);

    // Baseline: same INSERT load with no DELETE in flight.
    let mut baseline = Vec::with_capacity(inserts);
    for i in 0..inserts {
        let sql = insert_sql("flow_ins", i * batch, batch, 100);
        let (d, _) = timed(|| command(&engine, &sql));
        baseline.push(d);
    }
    command(&engine, "DELETE FROM flow_ins");

    let in_flight = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&in_flight);
    let del_engine = Arc::clone(&engine);
    let handle = std::thread::spawn(move || {
        flag.store(true, Ordering::SeqCst);
        let (d, n) = timed(|| command(&del_engine, "DELETE FROM flow WHERE px < 50.0"));
        flag.store(false, Ordering::SeqCst);
        (d, n)
    });
    while !in_flight.load(Ordering::SeqCst) {
        std::hint::spin_loop();
    }

    let mut during = Vec::with_capacity(inserts);
    let mut overlapped = 0;
    for i in 0..inserts {
        let sql = insert_sql("flow_ins", i * batch, batch, 100);
        let (d, _) = timed(|| command(&engine, &sql));
        if in_flight.load(Ordering::SeqCst) {
            during.push(d);
            overlapped += 1;
        }
    }
    let (delete_time, deleted) = handle.join().expect("DELETE thread");
    assert!(deleted > 0 && delete_time > Duration::ZERO);
    baseline.sort();
    during.sort();
    (baseline, during, overlapped)
}

fn insert_sql(table: &str, base: usize, n: usize, syms: usize) -> String {
    let mut sql = format!("INSERT INTO {table} VALUES ");
    for j in 0..n {
        let idx = base + j;
        if j > 0 {
            sql.push(',');
        }
        sql.push_str(&format!(
            "('2026-12-11 12:00:00', 'S{:04}', {})",
            idx % syms,
            (idx % 1000) as f64 / 10.0
        ));
    }
    sql
}

fn main() {
    let args = parse_args();
    let root = std::env::temp_dir().join(format!("esuyo-bench-delete-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("mkdir");
    println!(
        "BENCH_DELETE rows={} days={} inserts={}",
        args.rows, args.days, args.inserts
    );

    // ---- 1. DELETE throughput ---------------------------------------------
    let shapes = [
        (
            "full-scan predicate",
            "d_scan",
            false,
            "DELETE FROM d_scan WHERE px < 50.0",
            "SELECT SUM(px) FROM d_scan WHERE px < 50.0",
        ),
        (
            "symbol-pruned",
            "d_prune",
            true,
            "DELETE FROM d_prune WHERE sym = 'S0042'",
            "SELECT SUM(px) FROM d_prune WHERE sym = 'S0042'",
        ),
        (
            "whole-table",
            "d_whole",
            false,
            "DELETE FROM d_whole",
            "SELECT COUNT(*) FROM d_whole",
        ),
        (
            "sealed slice",
            "d_seal",
            true,
            "DELETE FROM d_seal WHERE sym = 'S0007'",
            "SELECT SUM(px) FROM d_seal WHERE sym = 'S0007'",
        ),
    ];
    let mut throughput_rows: Vec<(String, f64, f64, u64)> = Vec::new();
    for (label, table, clustered, sql, select_sql) in shapes {
        let (del, sel) = delete_shape(&root, table, clustered, args.rows, sql, select_sql);
        throughput_rows.push((
            label.to_string(),
            del,
            sel,
            (args.rows as f64 / del).round() as u64,
        ));
    }

    // ---- 2. Read degradation ----------------------------------------------
    let reads = read_degradation(&root, args.rows);

    // ---- 3. INSERT during DELETE ------------------------------------------
    let (baseline, during, overlapped) =
        insert_during_delete(&root, args.rows, args.inserts, args.insert_batch);

    // ---- report -----------------------------------------------------------
    println!("\n| DELETE shape | seconds | SELECT equivalent (s) | scan ratio | rows/s |");
    println!("|---|---:|---:|---:|---:|");
    for (label, s, sel, rate) in &throughput_rows {
        println!(
            "| {label} | {s:.3} | {sel:.3} | {:.2}x | {rate} |",
            s / sel.max(f64::EPSILON)
        );
    }

    print!("\n| deleted |");
    for r in &READS {
        print!(" {} (ms) |", r.label);
    }
    println!(" full-scan ratio |");
    print!("|---|");
    for _ in &READS {
        print!("---:|");
    }
    println!("---:|");
    let base_full = reads[0].1[0];
    for (label, t) in &reads {
        println!(
            "| {label} | {:.1} | {:.1} | {:.1} | {:.1} | {:.2}x |",
            ms(Duration::from_secs_f64(t[0])),
            ms(Duration::from_secs_f64(t[1])),
            ms(Duration::from_secs_f64(t[2])),
            ms(Duration::from_secs_f64(t[3])),
            t[0] / base_full
        );
    }

    let b50 = pct(&baseline, 0.5);
    let b99 = pct(&baseline, 0.99);
    let d50 = pct(&during, 0.5);
    let d99 = pct(&during, 0.99);
    println!("\n| INSERT load | samples | p50 (ms) | p99 (ms) | p99 vs baseline |");
    println!("|---|---:|---:|---:|---:|");
    println!(
        "| no DELETE | {} | {:.3} | {:.3} | 1.00x |",
        baseline.len(),
        ms(b50),
        ms(b99)
    );
    println!(
        "| during DELETE | {} | {:.3} | {:.3} | {:.2}x |",
        during.len(),
        ms(d50),
        ms(d99),
        d99.as_secs_f64() / b99.as_secs_f64().max(f64::EPSILON)
    );
    println!("OVERLAP INSERTs={overlapped}/{}", args.inserts);

    // ---- gates (§19) ------------------------------------------------------
    let mut failed = false;
    let scan_ratio = throughput_rows[0].1 / throughput_rows[0].2.max(f64::EPSILON);
    println!(
        "GATE DELETE scan <=1.25x SELECT-equivalent: {:.2}x -> {}",
        scan_ratio,
        if scan_ratio <= 1.25 { "PASS" } else { "FAIL" }
    );
    failed |= scan_ratio > 1.25;

    let read_ratio = reads.last().unwrap().1[0] / base_full;
    let read_ok = read_ratio <= 1.2;
    println!(
        "GATE full-scan read <=1.2x at 50% deleted: {:.2}x -> {}",
        read_ratio,
        if read_ok { "PASS" } else { "FAIL" }
    );
    failed |= !read_ok;

    let insert_ratio = d99.as_secs_f64() / b99.as_secs_f64().max(f64::EPSILON);
    // The design says "within noise"; a 1.5x p99 is a clear regression,
    // not noise, and is the gate we fail on.
    let insert_ok = overlapped > 0 && insert_ratio <= 1.5;
    println!(
        "GATE INSERT p99 during DELETE <=1.5x baseline: {:.2}x (overlap {overlapped}) -> {}",
        insert_ratio,
        if insert_ok { "PASS" } else { "FAIL" }
    );
    failed |= !insert_ok;

    let _ = std::fs::remove_dir_all(&root);
    if failed {
        std::process::exit(1);
    }
}
