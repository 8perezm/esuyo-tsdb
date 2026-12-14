//! Release benchmark for UPDATE (UPDATE design §9/§11), ignored by
//! default: run with
//!   cargo test --release --all-features --test update_bench -- --ignored --nocapture
//!
//! Measures, on a 1M-row disk table:
//! * single-row INSERT latency (p50/p99/max) at baseline vs while a
//!   full-table UPDATE scan is running (gate: p99 ratio printed; the
//!   design target is <= 1.1x, asserted here with load headroom), and
//! * wall time of a 1-row UPDATE vs the full 1M-row UPDATE.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::{Engine, QueryResult};

fn row_sql(i: i64) -> String {
    // Wrap the day within December so large seed offsets stay valid dates.
    let day = 11 + ((i / 86_400) % 20);
    let within = i % 86_400;
    format!(
        "('2026-12-{:02} {:02}:{:02}:{:02}', 'S{}', {}.5, {})",
        day,
        within / 3600,
        (within / 60) % 60,
        within % 60,
        i % 16,
        (i % 1000) as f64,
        i
    )
}

fn percentiles(mut samples: Vec<Duration>) -> (Duration, Duration, Duration) {
    samples.sort();
    let at = |q: f64| samples[((samples.len() as f64 * q) as usize).min(samples.len() - 1)];
    (at(0.50), at(0.99), *samples.last().expect("samples"))
}

fn timed_inserts(e: &Engine, base: i64, count: usize) -> Vec<Duration> {
    let mut out = Vec::with_capacity(count);
    for k in 0..count {
        let t0 = Instant::now();
        e.execute(&format!(
            "INSERT INTO t VALUES {}",
            row_sql(base + k as i64)
        ))
        .expect("timed insert");
        out.push(t0.elapsed());
    }
    out
}

#[test]
#[ignore = "release bench: 1M-row UPDATE + INSERT latency; run with --release --ignored"]
fn update_insert_latency_and_costs() {
    const ROWS: i64 = 1_000_000;
    let dir = tempfile::tempdir().expect("tempdir");
    let e = Arc::new(Engine::open(dir.path()).expect("open"));
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)")
        .expect("create");

    let seed_t0 = Instant::now();
    for start in (0..ROWS).step_by(10_000) {
        let mut values = String::with_capacity(10_000 * 48);
        for i in start..(start + 10_000) {
            if i > start {
                values.push_str(", ");
            }
            values.push_str(&row_sql(i));
        }
        e.execute(&format!("INSERT INTO t VALUES {values}"))
            .expect("seed batch");
    }
    eprintln!("[bench] seeded {ROWS} rows in {:?}", seed_t0.elapsed());

    // Baseline single-row INSERT latency (no UPDATE running). Thousands
    // of samples: at µs-scale latencies a 100-sample p99 is just noise.
    let baseline = timed_inserts(&e, 2_000_000, 2_000);
    let (b50, b99, bmax) = percentiles(baseline);
    eprintln!(
        "[bench] baseline insert ({} samples) p50={b50:?} p99={b99:?} max={bmax:?}",
        2_000
    );

    // Full-table UPDATE in a scoped thread; timed inserts stream in
    // continuously from this thread until the UPDATE completes, so the
    // samples cover the whole scan rather than one 1ms slice of it.
    let done = AtomicBool::new(false);
    let (during, full_update, matched) = std::thread::scope(|scope| {
        let e2 = Arc::clone(&e);
        let done_ref = &done;
        let handle = scope.spawn(move || {
            let t0 = Instant::now();
            let res = e2.execute("UPDATE t SET px = px + 1").expect("full update");
            let matched = match res {
                QueryResult::Command { rows_affected, .. } => rows_affected,
                other => panic!("unexpected {other:?}"),
            };
            done_ref.store(true, Ordering::Release);
            (t0.elapsed(), matched)
        });
        let mut during = Vec::new();
        let mut next = 2_100_000i64;
        while !done.load(Ordering::Acquire) {
            let t0 = Instant::now();
            e.execute(&format!("INSERT INTO t VALUES {}", row_sql(next)))
                .expect("timed insert");
            during.push(t0.elapsed());
            next += 1;
        }
        let (elapsed, matched) = handle.join().expect("update thread");
        (during, elapsed, matched)
    });
    eprintln!("[bench] during-update samples: {}", during.len());
    assert!(matched >= ROWS as u64, "full update matched {matched}");
    let (d50, d99, dmax) = percentiles(during);
    let ratio = d99.as_secs_f64() / b99.as_secs_f64().max(f64::MIN_POSITIVE);
    eprintln!(
        "[bench] during-update insert p50={d50:?} p99={d99:?} max={dmax:?} p99_ratio={ratio:.3}"
    );
    eprintln!("[bench] full {ROWS}-row UPDATE took {full_update:?} ({matched} rows)");

    // 1-row-matching UPDATE on the big table (still scans in v1) and on a
    // dedicated 1-row table, for the cost comparison.
    let t0 = Instant::now();
    for _ in 0..5 {
        match e
            .execute("UPDATE t SET px = px + 1 WHERE n = 12345")
            .expect("1-row")
        {
            QueryResult::Command { rows_affected, .. } => assert_eq!(rows_affected, 1),
            other => panic!("unexpected {other:?}"),
        }
    }
    let one_row_big = t0.elapsed() / 5;
    e.execute("CREATE TABLE one (ts TIMESTAMP, px DOUBLE)")
        .expect("create one");
    e.execute("INSERT INTO one VALUES ('2026-12-11 10:00:00', 1.0)")
        .expect("insert one");
    let t0 = Instant::now();
    for _ in 0..50 {
        e.execute("UPDATE one SET px = px + 1")
            .expect("tiny update");
    }
    let tiny = t0.elapsed() / 50;
    eprintln!("[bench] 1-row-matching UPDATE on 1M table: {one_row_big:?}; 1-row table: {tiny:?}");

    assert!(
        ratio <= 1.5,
        "INSERT p99 during UPDATE regressed beyond headroom: ratio {ratio:.3} (design gate 1.1x)"
    );
}
