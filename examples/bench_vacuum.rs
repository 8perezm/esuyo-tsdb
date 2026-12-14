// VACUUM performance gates (DELETE design §9, task 13 follow-up).
//
// Self-contained, Linux-only benchmark. It measures, in one process:
//
//   1. Space reclaimed by `VACUUM` on a partition with ~50% tombstoned
//      rows (physical bytes under the partition root, before vs after).
//   2. Explicit `VACUUM` wall time (statement waits for the publish).
//   3. INSERT p50/p99 into the *same* partition while the background
//      vacuum build runs, versus the same INSERTs with no vacuum in
//      flight — the owner's gate is p99 <= 1.1x baseline (§9.5). Late
//      rows appended after the fence must survive as a tail-merge.
//
// Usage (release build, on the Linux node):
//
//   cargo run --release --example bench_vacuum -- \
//       --rows 2000000 --inserts 5000 --insert-batch 20
//
// All numbers are printed as markdown tables plus a `GATE` line. A
// violated p99 gate makes the process exit non-zero. No kdb content,
// no private data, loopback/embedded API only.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::{Batch, ColumnData, Database, Date, Engine, QueryResult, Value};

#[derive(Clone, Debug)]
struct Args {
    rows: usize,
    inserts: usize,
    insert_batch: usize,
    syms: usize,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            rows: 2_000_000,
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
            "--inserts" => a.inserts = val("--inserts"),
            "--insert-batch" => a.insert_batch = val("--insert-batch"),
            "--syms" => a.syms = val("--syms"),
            other => panic!("unknown arg {other}"),
        }
        i += 2;
    }
    a
}

fn command(engine: &Engine, sql: &str) -> u64 {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Command { rows_affected, .. } => rows_affected,
        other => panic!("expected command for {sql}, got {other:?}"),
    }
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

/// Bulk-load `n` deterministic rows through the fast `Table::append`
/// path (same layout as bench_delete: `px < 50.0` is exactly 50%).
fn insert_rows(root: &std::path::Path, table: &str, n: usize, syms: usize) {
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
            let idx = done + j;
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

fn insert_sql(base: usize, n: usize, syms: usize) -> String {
    let mut sql = String::from("INSERT INTO t VALUES ");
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

fn dir_bytes(path: &std::path::Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            total += dir_bytes(&p);
        } else if let Ok(m) = entry.metadata() {
            total += m.len();
        }
    }
    total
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

fn main() {
    let args = parse_args();
    let root = std::env::temp_dir().join(format!("esuyo-bench-vacuum-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("mkdir");
    println!(
        "BENCH_VACUUM rows={} inserts={} insert_batch={}",
        args.rows, args.inserts, args.insert_batch
    );

    command(
        &Engine::open(&root).expect("setup engine"),
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    insert_rows(&root, "t", args.rows, args.syms);
    let engine = Arc::new(Engine::open(&root).expect("open"));

    // Baseline INSERT latency into the same partition (no vacuum).
    let mut baseline = Vec::with_capacity(args.inserts);
    for i in 0..args.inserts {
        let sql = insert_sql(i * args.insert_batch, args.insert_batch, args.syms);
        let (d, _) = timed(|| command(&engine, &sql));
        baseline.push(d);
    }

    // Tombstone ~50% of everything physical (seed + baseline rows).
    let deleted = command(&engine, "DELETE FROM t WHERE px < 50.0");
    assert!(deleted > 0, "DELETE matched no rows");
    let live_before = scalar(&engine, "SELECT COUNT(*) FROM t") as u64;
    let part = root.join("2026.12.11").join("t");
    let bytes_before = dir_bytes(&part);
    assert!(
        part.join(".deleted").is_file(),
        "tombstone pointer expected"
    );

    // VACUUM in a thread (the statement waits for its publish) while
    // INSERTs keep flowing into the same partition.
    let in_flight = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&in_flight);
    let vac_engine = Arc::clone(&engine);
    let vac = std::thread::spawn(move || {
        flag.store(true, Ordering::SeqCst);
        let (d, _) = timed(|| command(&vac_engine, "VACUUM TABLE t FOR DATE '2026-12-11'"));
        flag.store(false, Ordering::SeqCst);
        d
    });
    while !in_flight.load(Ordering::SeqCst) {
        std::hint::spin_loop();
    }

    let mut during = Vec::with_capacity(args.inserts);
    let mut overlapped = 0usize;
    let mut during_rows: u64 = 0;
    for i in 0..args.inserts {
        let base = args.rows + i * args.insert_batch;
        let sql = insert_sql(base, args.insert_batch, args.syms);
        let (d, _) = timed(|| command(&engine, &sql));
        during_rows += args.insert_batch as u64;
        if in_flight.load(Ordering::SeqCst) {
            during.push(d);
            overlapped += 1;
        }
    }
    let vacuum_time = vac.join().expect("VACUUM thread");

    // Every row inserted from vacuum-start onward must survive
    // (tail-merge / post-publish append), and tombstones are gone.
    let live_after = scalar(&engine, "SELECT COUNT(*) FROM t") as u64;
    assert_eq!(
        live_after,
        live_before + during_rows,
        "row count drifted across vacuum"
    );
    assert!(
        !part.join(".deleted").exists(),
        "tombstone pointer survived"
    );
    let bytes_after = dir_bytes(&part);
    baseline.sort();
    during.sort();

    println!("\n| metric | value |");
    println!("|---|---:|");
    println!("| rows seeded | {} |", args.rows);
    println!("| rows tombstoned | {deleted} |");
    println!("| live rows before vacuum | {live_before} |");
    println!("| live rows after vacuum (+during inserts) | {live_after} |");
    println!("| partition bytes before vacuum | {bytes_before} |");
    println!("| partition bytes after vacuum | {bytes_after} |");
    println!(
        "| space reclaimed | {} ({:.1}%) |",
        bytes_before.saturating_sub(bytes_after),
        100.0 * (bytes_before.saturating_sub(bytes_after)) as f64 / bytes_before.max(1) as f64
    );
    println!(
        "| VACUUM wall time (s) | {:.3} |",
        vacuum_time.as_secs_f64()
    );

    let b50 = pct(&baseline, 0.5);
    let b99 = pct(&baseline, 0.99);
    let d50 = pct(&during, 0.5);
    let d99 = pct(&during, 0.99);
    println!("\n| INSERT load | samples | p50 (ms) | p99 (ms) | p99 vs baseline |");
    println!("|---|---:|---:|---:|---:|");
    println!(
        "| no VACUUM | {} | {:.3} | {:.3} | 1.00x |",
        baseline.len(),
        ms(b50),
        ms(b99)
    );
    println!(
        "| during VACUUM | {} | {:.3} | {:.3} | {:.2}x |",
        during.len(),
        ms(d50),
        ms(d99),
        d99.as_secs_f64() / b99.as_secs_f64().max(f64::EPSILON)
    );
    println!("OVERLAP INSERTs={overlapped}/{}", args.inserts);

    let insert_ratio = d99.as_secs_f64() / b99.as_secs_f64().max(f64::EPSILON);
    let insert_ok = overlapped >= 20 && insert_ratio <= 1.1;
    println!(
        "GATE INSERT p99 during VACUUM <=1.1x baseline: {:.2}x (overlap {overlapped}) -> {}",
        insert_ratio,
        if insert_ok { "PASS" } else { "FAIL" }
    );

    let _ = std::fs::remove_dir_all(&root);
    if !insert_ok {
        std::process::exit(1);
    }
}
