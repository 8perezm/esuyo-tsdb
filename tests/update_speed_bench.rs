//! Release benchmark for the index-driven mutation scan, ignored by
//! default:
//!   cargo test --release --all-features --test update_speed_bench -- --ignored --nocapture
//!
//! On a 1M-row disk table it measures:
//!   * a 1-row-matching UPDATE with a non-indexed predicate (partition
//!     parallelism is the only lever),
//!   * the same with a symbol predicate (index pruning + parallelism),
//!   * a grouped-index DELETE, and
//!   * read latency after 200 small UPDATEs (overlay merge + read
//!     materialisation cost).
//!
//! `ESUYO_MUTATION_LEGACY_SCAN=1` forces the pre-change full sequential
//! scan on the new binary, so one release build can report both modes.
//! Running the same ignored test against the unmodified HEAD binary
//! gives the true "before" numbers (the env var is simply absent there).

use std::path::Path;
use std::time::{Duration, Instant};

use esuyo_tsdb::{Engine, QueryResult};

fn open(dir: &Path) -> Engine {
    Engine::open(dir).expect("open")
}

fn ok(e: &Engine, sql: &str) {
    e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
}

fn affected(e: &Engine, sql: &str) -> u64 {
    match e.execute(sql).expect(sql) {
        QueryResult::Command { rows_affected, .. } => rows_affected,
        other => panic!("{sql}: expected command, got {other:?}"),
    }
}

fn row_sql(i: i64) -> String {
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

fn seed(e: &Engine, rows: i64) {
    for start in (0..rows).step_by(10_000) {
        let mut vals = String::with_capacity(10_000 * 48);
        for i in start..(start + 10_000).min(rows) {
            if !vals.is_empty() {
                vals.push_str(", ");
            }
            vals.push_str(&row_sql(i));
        }
        ok(e, &format!("INSERT INTO t VALUES {vals}"));
    }
}

fn time_update(e: &Engine, sql: &str, reps: usize) -> Duration {
    let t0 = Instant::now();
    for _ in 0..reps {
        affected(e, sql);
    }
    t0.elapsed() / reps as u32
}

#[test]
#[ignore = "release bench: run with --release --ignored --nocapture"]
fn update_mutation_scan_costs() {
    const ROWS: i64 = 1_000_000;
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path());
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    let t0 = Instant::now();
    seed(&e, ROWS);
    eprintln!("[bench] seeded {ROWS} rows in {:?}", t0.elapsed());

    let legacy = std::env::var("ESUYO_MUTATION_LEGACY_SCAN").is_ok_and(|v| v == "1");
    eprintln!("[bench] mode = {}", if legacy { "LEGACY" } else { "FAST" });

    // 1 row matches `n = 12345` (n is not indexed): only partition
    // parallelism can help. `sym = 'S3' AND n = 12345` additionally
    // exercises the group-index fast path.
    let plain = time_update(&e, "UPDATE t SET px = px + 1 WHERE n = 12345", 5);
    let indexed = time_update(
        &e,
        "UPDATE t SET px = px + 1 WHERE sym = 'S3' AND n = 12345",
        5,
    );
    eprintln!("[bench] 1-row UPDATE (n only): {plain:?}");
    eprintln!("[bench] 1-row UPDATE (sym + n): {indexed:?}");

    // Grouped-index DELETE on an equal 1M-row table (separate so the
    // timing does not interact with the UPDATE overlays).
    ok(
        &e,
        "CREATE TABLE d (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_into(&e, "d", ROWS);
    let t0 = Instant::now();
    for rep in 0..3i64 {
        affected(
            &e,
            &format!("DELETE FROM d WHERE sym = 'S3' AND n = {}", 12_345 + rep),
        );
    }
    let del = t0.elapsed() / 3;
    eprintln!("[bench] 1-row DELETE (sym + n): {del:?}");

    // Read after many small updates: overlay merge cost and the read
    // funnel's patched-column materialisation. 200 one-row corrections
    // on distinct rows, then a full grouped aggregate.
    let t0 = Instant::now();
    for k in 0..200i64 {
        affected(
            &e,
            &format!("UPDATE t SET n = n + 1 WHERE n = {}", 500_000 + k),
        );
    }
    let writes = t0.elapsed();
    let t1 = Instant::now();
    for _ in 0..3 {
        let _ = e.execute("SELECT sym, SUM(px), SUM(n) FROM t GROUP BY sym ORDER BY sym");
    }
    let reads = t1.elapsed() / 3;
    eprintln!("[bench] 200 small UPDATEs: {writes:?}");
    eprintln!("[bench] read after overlays (grouped SUM): {reads:?}");
    eprintln!(
        "[bench] DONE mode={}",
        if legacy { "LEGACY" } else { "FAST" }
    );
}

fn seed_into(e: &Engine, table: &str, rows: i64) {
    for start in (0..rows).step_by(10_000) {
        let mut vals = String::with_capacity(10_000 * 48);
        for i in start..(start + 10_000).min(rows) {
            if !vals.is_empty() {
                vals.push_str(", ");
            }
            vals.push_str(&row_sql(i));
        }
        ok(e, &format!("INSERT INTO {table} VALUES {vals}"));
    }
}
