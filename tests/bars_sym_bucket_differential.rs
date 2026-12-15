//! Randomised differential tests for the symbol+time-bucket fast paths.
//!
//! The same SQL is executed twice: once with the new typed/parted kernel
//! enabled and once with it disarmed (`set_bars_fastpath_enabled(false)`),
//! which routes the identical query through the pre-existing materialised
//! generic GROUP BY / SAMPLE BY path. Every cell must agree (float sums
//! use a documented relative tolerance and a deterministic accumulation
//! order). Data includes NULLs, several days, late unsorted inserts,
//! deletions, updates and filters.

use esuyo_tsdb::{
    bars_fastpath_hits, reset_bars_fastpath_hits, set_bars_fastpath_enabled, Engine, QueryResult,
};

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn ok(engine: &Engine, sql: &str) {
    if let Err(e) = engine.execute(sql) {
        panic!("{sql}: {e}");
    }
}

fn cell_eq(a: Option<&str>, b: Option<&str>, ctx: &str) {
    match (a, b) {
        (None, None) => {}
        (Some(x), Some(y)) => match (x.parse::<f64>(), y.parse::<f64>()) {
            (Ok(x), Ok(y)) if x == y => {} // includes infinities and -0
            (Ok(x), Ok(y)) => {
                let tol = 1e-9 * (1.0 + x.abs().max(y.abs()));
                assert!((x - y).abs() <= tol, "{ctx}: {x} != {y}");
            }
            _ => assert_eq!(x, y, "{ctx}"),
        },
        _ => panic!("{ctx}: {a:?} != {b:?}"),
    }
}

fn same(engine: &Engine, sql: &str, label: &str) {
    reset_bars_fastpath_hits();
    set_bars_fastpath_enabled(true);
    let fast = rows(engine, sql);
    let fast_hits = bars_fastpath_hits();
    reset_bars_fastpath_hits();
    set_bars_fastpath_enabled(false);
    let generic = rows(engine, sql);
    let generic_hits = bars_fastpath_hits();
    set_bars_fastpath_enabled(true);
    assert_eq!(fast.len(), generic.len(), "{label}: row count");
    for (i, (ra, rb)) in fast.iter().zip(generic.iter()).enumerate() {
        assert_eq!(ra.len(), rb.len(), "{label}: column count at row {i}");
        for (j, (ca, cb)) in ra.iter().zip(rb.iter()).enumerate() {
            cell_eq(ca.as_deref(), cb.as_deref(), &format!("{label} r{i}c{j}"));
        }
    }
    // Diagnostic only: which side actually took the new kernel.
    eprintln!(
        "{label}: fast_hits={fast_hits} generic_hits={generic_hits} rows={}",
        fast.len()
    );
    assert_eq!(generic_hits, 0, "{label}: fast path ran while disarmed");
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Build a clustered table with randomised rows over three days and seal
/// it so the (sym, ts)-sorted parted slices qualify for the fast kernel.
fn build(disk: bool, seed: u64) -> Engine {
    let engine = if disk {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().to_path_buf();
        std::mem::forget(dir);
        Engine::open(path).expect("open")
    } else {
        Engine::in_memory()
    };
    ok(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    let mut rng = Rng(seed);
    // Insert in ts order per day so the seal produces sorted symbol slices.
    for day in 1..=3u32 {
        for k in 0..180u32 {
            let sec = 9 * 3600 + k * 60 + (rng.below(60) as u32);
            let ts = format!(
                "2026-01-{day:02} {:02}:{:02}:{:02}.{:06}",
                sec / 3600,
                (sec / 60) % 60,
                sec % 60,
                rng.below(1_000_000)
            );
            let sym = format!("S{}", rng.below(5));
            let px = if rng.below(13) == 0 {
                "NULL".to_string()
            } else {
                format!("{:.2}", 10.0 + rng.below(900) as f64 / 100.0)
            };
            let qty = if rng.below(17) == 0 {
                "NULL".to_string()
            } else {
                (1 + rng.below(1000)).to_string()
            };
            ok(
                &engine,
                &format!("INSERT INTO trades VALUES ('{ts}', '{sym}', {px}, {qty})"),
            );
        }
    }
    // `SEAL TABLE` skips the empty epoch partition that CREATE
    // materialises; the real (disk) workload seals it via background
    // flush, so seal it explicitly here too or the parted kernel
    // declines the scan with an unclustered partition.
    ok(&engine, "SEAL TABLE trades FOR DATE '1970-01-01'");
    ok(&engine, "SEAL TABLE trades");
    engine
}

const Q4: &str = "SELECT ts, sym, FIRST(px) AS open, MAX(px) AS high, MIN(px) AS low, \
                  LAST(px) AS close, SUM(qty) AS volume, COUNT(*) AS n \
                  FROM trades SAMPLE BY 1d ORDER BY ts, sym";

const Q6: &str = "SELECT sym, date_trunc('day', ts) AS day, \
                  SUM(px * qty) / SUM(qty) AS vwap, SUM(qty) AS volume \
                  FROM trades GROUP BY sym, date_trunc('day', ts) ORDER BY day, sym";

fn compare_all(engine: &Engine, label: &str) {
    same(engine, Q4, &format!("{label}/Q4"));
    same(engine, Q6, &format!("{label}/Q6"));
    same(
        engine,
        "SELECT ts, sym, FIRST(px), MAX(px), MIN(px), LAST(px), SUM(qty), COUNT(*) \
         FROM trades SAMPLE BY 1h ORDER BY ts, sym",
        &format!("{label}/Q4-hour"),
    );
    same(
        engine,
        "SELECT sym, date_trunc('hour', ts) AS hour, SUM(px * qty) / SUM(qty), SUM(qty) \
         FROM trades GROUP BY sym, date_trunc('hour', ts) ORDER BY hour, sym",
        &format!("{label}/Q6-hour"),
    );
    // Filters: symbol eq (slice-pruned), ts range (partition-pruned),
    // and a non-key predicate (must fall back to the generic path).
    same(
        engine,
        &Q4.replace("FROM trades", "FROM trades WHERE sym = 'S2'"),
        &format!("{label}/Q4-sym-filter"),
    );
    same(
        engine,
        &Q6.replace(
            "FROM trades",
            "FROM trades WHERE ts >= '2026-01-02 00:00:00' AND ts < '2026-01-04 00:00:00'",
        ),
        &format!("{label}/Q6-ts-filter"),
    );
    same(
        engine,
        &Q6.replace("FROM trades", "FROM trades WHERE px > 15.0"),
        &format!("{label}/Q6-px-filter"),
    );
    same(
        engine,
        &Q4.replace("FROM trades", "FROM trades WHERE px > 15.0"),
        &format!("{label}/Q4-px-filter"),
    );
    // Other bucket spellings and buckets that cross day partitions.
    same(
        engine,
        "SELECT sym, time_bucket('1 day', ts) AS day, SUM(px * qty) / SUM(qty), SUM(qty) \
         FROM trades GROUP BY sym, time_bucket('1 day', ts) ORDER BY day, sym",
        &format!("{label}/Q6-time-bucket"),
    );
    same(
        engine,
        "SELECT sym, xbar('1 day', ts) AS day, SUM(px * qty) / SUM(qty), SUM(qty) \
         FROM trades GROUP BY sym, xbar('1 day', ts) ORDER BY day, sym",
        &format!("{label}/Q6-xbar"),
    );
    same(
        engine,
        "SELECT sym, time_bucket('2 day', ts) AS bucket, SUM(px * qty) / SUM(qty), SUM(qty) \
         FROM trades GROUP BY sym, time_bucket('2 day', ts) ORDER BY bucket, sym",
        &format!("{label}/Q6-cross-partition"),
    );
}

#[test]
fn bars_sym_bucket_randomised_differential() {
    set_bars_fastpath_enabled(true);

    // Clean clustered+sealed data: the fast kernel must actually run.
    let engine = build(false, 0x5eed_1234);
    reset_bars_fastpath_hits();
    let _ = rows(&engine, Q4);
    assert!(
        bars_fastpath_hits() > 0,
        "Q4 did not take the parted kernel"
    );
    reset_bars_fastpath_hits();
    let _ = rows(&engine, Q6);
    assert!(
        bars_fastpath_hits() > 0,
        "Q6 did not take the bucket kernel"
    );
    compare_all(&engine, "mem-clean");

    // Late, unsorted rows in the tail: parted index no longer covers the
    // whole partition, so the engine must fall back without changing rows.
    ok(
        &engine,
        "INSERT INTO trades VALUES \
         ('2026-01-01 00:00:00.000000', 'S1', 12.5, 7), \
         ('2026-01-03 23:59:59.000000', 'S0', 88.0, 3)",
    );
    compare_all(&engine, "mem-late");

    // Deleted rows (tombstones) and updated rows both disable direct
    // slice kernels; results must still match the generic path.
    ok(&engine, "DELETE FROM trades WHERE sym = 'S4' AND px > 20.0");
    compare_all(&engine, "mem-deleted");
    ok(
        &engine,
        "UPDATE trades SET px = 42.0 WHERE sym = 'S0' AND qty < 100",
    );
    compare_all(&engine, "mem-updated");

    // Same shapes on the disk backend with a different random draw.
    let disk = build(true, 0xbeef_9876);
    reset_bars_fastpath_hits();
    let _ = rows(&disk, Q4);
    assert!(
        bars_fastpath_hits() > 0,
        "disk Q4 did not take the parted kernel"
    );
    compare_all(&disk, "disk-clean");
}
