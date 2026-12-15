//! Differential tests for the keyless `GROUP BY <time bucket>` rewrite.
//!
//! `date_trunc('hour'/'minute', ts)` with no other group key is rewritten
//! to a keyless `SAMPLE BY` so it shares the bucket kernels. These tests
//! run the same SQL twice: once with the fast path enabled and once with
//! it disarmed (generic materialised GROUP BY). Integer/text/NULL cells
//! must match exactly; prices are quarter dollars (exact in f64) so
//! SUM/AVG agree bit-for-bit too. The rewrite must decline cleanly for
//! shapes it cannot prove equivalent.

use esuyo_tsdb::{
    bars_fastpath_hits, reset_bars_fastpath_hits, set_bars_fastpath_enabled, Engine, QueryResult,
};

/// The toggle and hit counter are process-global; do not overlap tests.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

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

/// Clustered, sealed table with two days of random quarter-dollar prices
/// (plus NULLs and tied timestamps) so both hour and minute buckets are
/// exercised and float aggregates are exactly representable.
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
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    let mut rng = Rng(seed);
    for day in 1..=2u32 {
        for k in 0..240u32 {
            let sec = 9 * 3600 + k * 15 + (rng.below(15) as u32);
            let ts = format!(
                "2026-01-{day:02} {:02}:{:02}:{:02}.{:06}",
                sec / 3600,
                (sec / 60) % 60,
                sec % 60,
                rng.below(1_000_000)
            );
            let sym = format!("S{}", rng.below(4));
            let px = if rng.below(11) == 0 {
                "NULL".to_string()
            } else {
                format!("{:.2}", 10.0 + rng.below(60) as f64 * 0.25)
            };
            let qty = if rng.below(13) == 0 {
                "NULL".to_string()
            } else {
                (1 + rng.below(500)).to_string()
            };
            ok(
                &engine,
                &format!("INSERT INTO t VALUES ('{ts}', '{sym}', {px}, {qty})"),
            );
        }
    }
    ok(&engine, "SEAL TABLE t FOR DATE '1970-01-01'");
    ok(&engine, "SEAL TABLE t");
    engine
}

/// Run `sql` both ways and assert byte-identical text rows. Also verify
/// the fast path actually fired when `expect_rewrite` is true. OHLC-style
/// aggregates (first/min/max/last) deliberately decline the keyless
/// rewrite: the generic executor's typed OHLC path is faster for them.
fn same(engine: &Engine, sql: &str, label: &str, expect_rewrite: bool) {
    reset_bars_fastpath_hits();
    set_bars_fastpath_enabled(true);
    let fast = rows(engine, sql);
    let fast_hits = bars_fastpath_hits();
    set_bars_fastpath_enabled(false);
    let generic = rows(engine, sql);
    set_bars_fastpath_enabled(true);
    assert_eq!(fast.len(), generic.len(), "{label}: row count");
    for (i, (ra, rb)) in fast.iter().zip(generic.iter()).enumerate() {
        assert_eq!(ra, rb, "{label}: row {i}");
    }
    if expect_rewrite {
        assert!(fast_hits > 0, "{label}: keyless rewrite did not fire");
    }
}

const SHAPES: &[(&str, &str, bool)] = &[
    (
        "count-hour",
        "SELECT date_trunc('hour', ts) h, count(*) FROM t GROUP BY 1 ORDER BY 1",
        true,
    ),
    (
        "sum-hour",
        "SELECT date_trunc('hour', ts) h, sum(qty) FROM t GROUP BY 1 ORDER BY 1",
        true,
    ),
    (
        "count-minute",
        "SELECT date_trunc('minute', ts) m, count(*) FROM t GROUP BY 1 ORDER BY 1",
        true,
    ),
    (
        "avg-minute",
        "SELECT date_trunc('minute', ts) m, avg(px) FROM t GROUP BY 1 ORDER BY 1",
        false,
    ),
    (
        "ohlc-minute",
        "SELECT date_trunc('minute', ts) m, first(px), max(px), min(px), last(px) \
         FROM t GROUP BY 1 ORDER BY 1",
        false,
    ),
    (
        "count-second",
        "SELECT date_trunc('second', ts) s, count(*) FROM t GROUP BY 1 ORDER BY 1",
        true,
    ),
];

fn compare_all(engine: &Engine, label: &str) {
    for &(name, sql, expect) in SHAPES {
        same(engine, sql, &format!("{label}/{name}"), expect);
    }
    // WHERE on a non-key column still takes the rewrite (the streaming
    // kernel applies the mask), and answers must be identical.
    same(
        engine,
        "SELECT date_trunc('hour', ts) h, count(*) FROM t WHERE px > 15.0 GROUP BY 1 ORDER BY 1",
        &format!("{label}/filter"),
        true,
    );
    // DISTINCT / HAVING / LIMIT / non-aligned bucket decline the rewrite.
    for (name, sql) in [
        (
            "distinct",
            "SELECT DISTINCT date_trunc('hour', ts) FROM t ORDER BY 1",
        ),
        (
            "having",
            "SELECT date_trunc('hour', ts) h, count(*) FROM t GROUP BY 1 HAVING count(*) > 1 ORDER BY 1",
        ),
        (
            "limit",
            "SELECT date_trunc('hour', ts) h, count(*) FROM t GROUP BY 1 ORDER BY 1 LIMIT 5",
        ),
        (
            "week",
            "SELECT date_trunc('week', ts) w, count(*) FROM t GROUP BY 1 ORDER BY 1",
        ),
    ] {
        same(engine, sql, &format!("{label}/decline-{name}"), false);
    }
}

#[test]
fn bars_time_bucket_randomised_differential() {
    let _serial = serial();
    set_bars_fastpath_enabled(true);

    let engine = build(false, 0x51de_1234);
    compare_all(&engine, "mem-clean");

    // An unsealed tail and a DELETE overlay must not change answers.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-01-02 23:59:59.000000', 'S0', 12.5, 7)",
    );
    compare_all(&engine, "mem-tail");
    ok(&engine, "DELETE FROM t WHERE sym = 'S3' AND px > 20.0");
    compare_all(&engine, "mem-deleted");

    // Same shapes on disk with a different random draw.
    let disk = build(true, 0xc0ff_ee01);
    compare_all(&disk, "disk-clean");
}

#[test]
fn bars_time_bucket_empty_partition() {
    let _serial = serial();
    set_bars_fastpath_enabled(true);
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE e (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    // Only the empty epoch partition exists.
    same(
        &engine,
        "SELECT date_trunc('hour', ts) h, count(*) FROM e GROUP BY 1 ORDER BY 1",
        "empty",
        true,
    );
    // NULL timestamps are rejected at ingest (designated ts is
    // NOT NULL), so cover two distinct minute buckets instead.
    ok(
        &engine,
        "INSERT INTO e VALUES ('2026-01-01 09:00:00.000000', 'S0', 1.0), \
                              ('2026-01-01 09:01:00.000000', 'S1', 2.0)",
    );
    same(
        &engine,
        "SELECT date_trunc('minute', ts) m, count(*), sum(px) FROM e GROUP BY 1 ORDER BY 1",
        "two-minutes",
        false,
    );
}
