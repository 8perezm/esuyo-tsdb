//! Randomised differential tests for the symbol+time-bucket fast paths.
//!
//! The same SQL is executed twice: once with the new typed/parted kernel
//! enabled and once with it disarmed (`set_bars_fastpath_enabled(false)`),
//! which routes the identical query through the pre-existing materialised
//! generic GROUP BY / SAMPLE BY path. Integer, text and NULL cells must
//! agree exactly; float cells must agree to within one ULP (the fast path
//! uses compensated summation, the generic path accumulates in a different
//! order, so a last-bit difference is expected and acceptable). Accuracy
//! against *exact arithmetic* is asserted separately in
//! `fast_path_float_sums_exact`, including the +/-1e300 cancellation case
//! and sealed-vs-unsealed (hybrid) execution.

use esuyo_tsdb::{
    bars_fastpath_hits, reset_bars_fastpath_hits, set_bars_fastpath_enabled, Engine, QueryResult,
};

/// The fast-path toggle and hit counter are process-global, so these tests must not overlap.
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

/// Number of representable f64 steps between two finite values (0 for
/// -0/+0, 1 for adjacent values). This is the tight bound used for float
/// cells: never a relative tolerance such as `1e-9 * (1 + max(|x|,|y|))`,
/// which would silently hide last-bit differences.
fn ulp_distance(a: f64, b: f64) -> u64 {
    fn ordered(x: f64) -> u64 {
        let bits = x.to_bits();
        if bits >> 63 != 0 {
            !bits
        } else {
            bits | (1 << 63)
        }
    }
    let (oa, ob) = (ordered(a), ordered(b));
    oa.max(ob) - oa.min(ob)
}

/// Compare one cell exactly -- integers, text, NULL *and* floats. The
/// generated prices are quarter dollars (exactly representable), so both
/// the compensated fast path and the generic path produce the same exact
/// float bits; no relative tolerance is needed or allowed. Adversarial
/// magnitudes are checked against exact arithmetic in
/// `fast_path_float_sums_exact`, not by this differential comparison.
fn cell_eq(a: Option<&str>, b: Option<&str>, ctx: &str) {
    match (a, b) {
        (None, None) => {}
        (Some(x), Some(y)) => assert_eq!(x, y, "{ctx}"),
        _ => panic!("{ctx}: {a:?} != {b:?}"),
    }
}

/// Assert a returned float cell is within one ULP of an exact-arithmetic
/// reference. `exact` is built from integer arithmetic over exactly
/// representable inputs, so the comparison is not against the generic
/// path's (order-dependent) result.
fn assert_exact_float(actual: Option<&str>, exact: f64, ctx: &str) {
    let text = actual.unwrap_or_else(|| panic!("{ctx}: missing value"));
    let value: f64 = text
        .parse()
        .unwrap_or_else(|_| panic!("{ctx}: not a float: {text}"));
    assert!(
        value == exact || (value.is_finite() && ulp_distance(value, exact) <= 1),
        "{ctx}: {value} != exact {exact} (more than 1 ULP)",
    );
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
                // Quarter dollars are exactly representable in f64, so
                // float SUM/AVG/VWAP must agree bit-for-bit across the
                // two accumulators (no 1e-9 tolerance to hide D1).
                format!("{:.2}", 10.0 + rng.below(60) as f64 * 0.25)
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
    let _serial = serial();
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

/// Build a two-day clustered table whose prices are exact quarter-dollars
/// plus a `+1e300`/`-1e300` pair that cancels *exactly* in the same bucket.
/// Day 1 is sealed; day 2 is sealed only when `seal_day2` is true, which
/// exercises the sealed/unsealed hybrid tail.
fn build_exact(seal_day2: bool) -> Engine {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    // Day 1: 10 quarter-dollar rows + the cancelling pair (qty NULL so
    // they do not affect SUM(px*qty)/SUM(qty)). Quarters sum to 660,
    // count is 12, quarter*qty sums to 3312 and SUM(qty) is 55.
    let day1 = [
        ("10.0", "1"),
        ("10.25", "2"),
        ("11.5", "3"),
        ("-2.75", "4"),
        ("100.0", "5"),
        ("1e300", "NULL"),
        ("-1e300", "NULL"),
        ("7.25", "6"),
        ("8.5", "7"),
        ("9.75", "8"),
        ("12.0", "9"),
        ("-1.5", "10"),
    ];
    let mut stmts = Vec::new();
    for (i, (px, qty)) in day1.iter().enumerate() {
        stmts.push(format!(
            "INSERT INTO t VALUES ('2026-01-01 09:{:02}:00.000000', 'S1', {}, {})",
            i, px, qty
        ));
    }
    // Day 2: two quarter-dollar rows. Quarters sum to 16, count 2,
    // quarter*qty 28, SUM(qty) 3.
    stmts.push("INSERT INTO t VALUES ('2026-01-02 09:00:00.000000', 'S1', 1.0, 1)".to_string());
    stmts.push("INSERT INTO t VALUES ('2026-01-02 09:01:00.000000', 'S1', 3.0, 2)".to_string());
    for s in stmts {
        ok(&engine, &s);
    }
    ok(&engine, "SEAL TABLE t FOR DATE '1970-01-01'");
    ok(&engine, "SEAL TABLE t FOR DATE '2026-01-01'");
    if seal_day2 {
        ok(&engine, "SEAL TABLE t FOR DATE '2026-01-02'");
    }
    engine
}

const EXACT_SQL: &str = "SELECT sym, date_trunc('day', ts) AS d, SUM(px) AS s, AVG(px) AS a, \
                         SUM(px * qty) AS pq, SUM(qty) AS q, SUM(px * qty) / SUM(qty) AS vwap \
                         FROM t GROUP BY sym, date_trunc('day', ts) ORDER BY d, sym";

/// Exact-arithmetic check of the fast path. With exactly representable
/// quarter-dollar prices carried as i128 quarters, the exact bucket sums
/// are: day 1 -> SUM=165, AVG=13.75, SUM(px*qty)=828, SUM(qty)=55,
/// VWAP=828/55; day 2 -> SUM=4, AVG=2, SUM(px*qty)=7, SUM(qty)=3,
/// VWAP=7/3. The +/-1e300 pair must cancel to give the true day-1 sum
/// (neither the old 203254.24... nor the reviewed 201093.56...).
#[test]
fn fast_path_float_sums_exact() {
    let _serial = serial();
    set_bars_fastpath_enabled(true);

    for &seal_day2 in &[true, false] {
        let engine = build_exact(seal_day2);
        let label = if seal_day2 { "sealed" } else { "hybrid" };

        // The GROUP BY rewrite and the SAMPLE BY kernel must both run.
        reset_bars_fastpath_hits();
        let g = rows(&engine, EXACT_SQL);
        assert!(
            bars_fastpath_hits() > 0,
            "{label}: GROUP BY did not take the fast path"
        );
        let s = rows(
            &engine,
            "SELECT ts, sym, SUM(px), AVG(px) FROM t SAMPLE BY 1d ORDER BY ts, sym",
        );
        assert_eq!(g.len(), 2, "{label}: expected two day buckets");

        for (i, (sum, avg, pq, vwap)) in [
            (165.0f64, 13.75f64, 828.0f64, 828.0 / 55.0),
            (4.0, 2.0, 7.0, 7.0 / 3.0),
        ]
        .iter()
        .enumerate()
        {
            let r = &g[i];
            assert_exact_float(r[2].as_deref(), *sum, &format!("{label} d{i} SUM(px)"));
            assert_exact_float(r[3].as_deref(), *avg, &format!("{label} d{i} AVG(px)"));
            assert_exact_float(r[4].as_deref(), *pq, &format!("{label} d{i} SUM(px*qty)"));
            let qty_text = if i == 0 { "55" } else { "3" };
            assert_eq!(r[5].as_deref(), Some(qty_text), "{label} d{i} SUM(qty)");
            assert_exact_float(r[6].as_deref(), *vwap, &format!("{label} d{i} VWAP"));
        }
        let day1 = s
            .iter()
            .find(|r| r[0].as_deref().is_some_and(|t| t.starts_with("2026-01-01")))
            .expect("{label}: no day-1 SAMPLE BY row");
        assert_exact_float(
            day1[2].as_deref(),
            165.0,
            &format!("{label} SAMPLE BY SUM(px)"),
        );
        assert_exact_float(
            day1[3].as_deref(),
            13.75,
            &format!("{label} SAMPLE BY AVG(px)"),
        );
    }
}

/// D2 (issue #261): compact interval spellings are accepted by the
/// generic path exactly as `timestamp_floor` accepts them, and the
/// sym-bucket rewrite accepts the same compact forms (with identical
/// results to the verbose spellings) instead of declining them.
#[test]
fn rewrite_accepts_compact_interval_spellings() {
    let _serial = serial();
    set_bars_fastpath_enabled(true);
    let engine = build(false, 99);
    for (compact, verbose) in [("1h", "1 hour"), ("2h", "2 hours"), ("1s", "1 second")] {
        for func in ["time_bucket", "xbar"] {
            let compact_sql = format!(
                "SELECT sym, {func}('{compact}', ts) AS b, SUM(qty) FROM trades \
                 GROUP BY sym, {func}('{compact}', ts) ORDER BY b, sym"
            );
            let verbose_sql = format!(
                "SELECT sym, {func}('{verbose}', ts) AS b, SUM(qty) FROM trades \
                 GROUP BY sym, {func}('{verbose}', ts) ORDER BY b, sym"
            );
            assert_eq!(
                rows(&engine, &compact_sql),
                rows(&engine, &verbose_sql),
                "{func}('{compact}') sym-group vs verbose"
            );
        }
    }
    // A compact day-divisor spelling takes the rewrite itself.
    reset_bars_fastpath_hits();
    let ok_sql = "SELECT sym, xbar('1h', ts) AS b, SUM(qty) FROM trades \
                  GROUP BY sym, xbar('1h', ts) ORDER BY b, sym";
    let _ = rows(&engine, ok_sql);
    assert!(
        bars_fastpath_hits() > 0,
        "compact interval did not take the rewrite"
    );
    reset_bars_fastpath_hits();
    let ok_sql = "SELECT sym, date_trunc('day', ts) AS b, SUM(qty) FROM trades \
                  GROUP BY sym, date_trunc('day', ts) ORDER BY b, sym";
    let _ = rows(&engine, ok_sql);
    assert!(
        bars_fastpath_hits() > 0,
        "verbose interval did not take the rewrite"
    );
}

/// R1: every float SUM/AVG path — not just the bars fast kernel — must be
/// compensated. With the bars fast path deliberately disarmed, the same
/// cancellation dataset used by `fast_path_float_sums_exact` must produce
/// the exact answers on the generic/materialised path, byte-for-byte
/// identical whether the data is sealed or unsealed. Filtering and window
/// `msum`/`mavg` (which use compensated add/remove) are checked too.
#[test]
fn generic_float_sums_exact_across_seal_and_filter() {
    let _serial = serial();
    set_bars_fastpath_enabled(false);

    let sealed = build_exact(true);
    let hybrid = build_exact(false);

    // Same query, sealed vs unsealed partitions: identical float bits.
    let gs = rows(&sealed, EXACT_SQL);
    let gh = rows(&hybrid, EXACT_SQL);
    assert_eq!(gs.len(), gh.len(), "seal-state row count");
    for (i, (a, b)) in gs.iter().zip(gh.iter()).enumerate() {
        for (j, (ca, cb)) in a.iter().zip(b.iter()).enumerate() {
            cell_eq(ca.as_deref(), cb.as_deref(), &format!("seal r{i}c{j}"));
        }
    }

    // Generic path must be accurate, not merely self-consistent.
    for (i, (sum, avg, pq, vwap)) in [
        (165.0f64, 13.75f64, 828.0f64, 828.0 / 55.0),
        (4.0, 2.0, 7.0, 7.0 / 3.0),
    ]
    .iter()
    .enumerate()
    {
        let r = &gs[i];
        assert_exact_float(r[2].as_deref(), *sum, &format!("generic d{i} SUM(px)"));
        assert_exact_float(r[3].as_deref(), *avg, &format!("generic d{i} AVG(px)"));
        assert_exact_float(r[4].as_deref(), *pq, &format!("generic d{i} SUM(px*qty)"));
        assert_exact_float(r[6].as_deref(), *vwap, &format!("generic d{i} VWAP"));
    }

    // WHERE-filtered generic path: the +/-1e300 pair is retained (px IS NOT
    // NULL is true for all rows), so the filter still exercises cancellation.
    let filtered = rows(
        &sealed,
        "SELECT sym, date_trunc('day', ts) AS d, SUM(px) AS s, AVG(px) AS a \
         FROM t WHERE px IS NOT NULL GROUP BY sym, date_trunc('day', ts) ORDER BY d, sym",
    );
    assert_eq!(filtered.len(), 2, "filtered group count");
    assert_exact_float(filtered[0][2].as_deref(), 165.0, "filtered SUM(px)");
    assert_exact_float(filtered[0][3].as_deref(), 13.75, "filtered AVG(px)");

    set_bars_fastpath_enabled(true);
}

/// F1: a finite sum whose *intermediate* value overflows must be finite and
/// identical on every execution path. The scaled accumulator rescales before
/// overflow, so `1e308 + 1e308 - 1e308` is `1e308`, never `NULL`/`Infinity`.
#[test]
fn overflow_sum_is_finite_and_consistent_across_paths() {
    let _serial = serial();
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE ovf (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    for (i, v) in ["1e308", "1e308", "-1e308"].iter().enumerate() {
        ok(
            &engine,
            &format!("INSERT INTO ovf VALUES ('2026-01-01 09:{i:02}:00.000000', 'S0', {v}, 1)"),
        );
    }

    for &enabled in &[true, false] {
        set_bars_fastpath_enabled(enabled);
        let label = if enabled { "fast" } else { "generic" };

        let plain = rows(&engine, "SELECT SUM(px), AVG(px) FROM ovf");
        assert_exact_float(plain[0][0].as_deref(), 1e308, &format!("{label} plain SUM"));
        assert_exact_float(
            plain[0][1].as_deref(),
            1e308 / 3.0,
            &format!("{label} plain AVG"),
        );

        for (sql, name) in [
            (
                "SELECT sym, SUM(px), AVG(px) FROM ovf GROUP BY sym",
                "group",
            ),
            (
                "SELECT sym, SUM(px), AVG(px) FROM ovf GROUP BY sym HAVING COUNT(*) >= 0",
                "having",
            ),
        ] {
            let r = rows(&engine, sql);
            assert_eq!(r.len(), 1, "{label} {name} row count");
            assert_exact_float(r[0][1].as_deref(), 1e308, &format!("{label} {name} SUM"));
            assert_exact_float(
                r[0][2].as_deref(),
                1e308 / 3.0,
                &format!("{label} {name} AVG"),
            );
        }

        let sampled = rows(&engine, "SELECT SUM(px), AVG(px) FROM ovf SAMPLE BY 1d");
        assert_exact_float(
            sampled[0][0].as_deref(),
            1e308,
            &format!("{label} SAMPLE BY SUM"),
        );
        assert_exact_float(
            sampled[0][1].as_deref(),
            1e308 / 3.0,
            &format!("{label} SAMPLE BY AVG"),
        );

        // The filter drops the -1e308 row, so the remaining 1e308 + 1e308
        // genuinely overflows: every path must report +Infinity, never NULL.
        let filtered = rows(&engine, "SELECT SUM(px) FROM ovf WHERE px > -1e308");
        let fv: f64 = filtered[0][0]
            .as_deref()
            .unwrap_or_else(|| panic!("{label} filtered SUM is NULL"))
            .parse()
            .expect("float text");
        assert!(
            fv.is_infinite() && fv.is_sign_positive(),
            "{label} filtered SUM = {fv}, expected +Infinity"
        );

        // Window frames must agree with the plain aggregate on the same rows.
        let win = rows(
            &engine,
            "SELECT ts, SUM(px) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING \
             AND UNBOUNDED FOLLOWING) FROM ovf ORDER BY ts",
        );
        for row in &win {
            assert_exact_float(
                row[1].as_deref(),
                1e308,
                &format!("{label} window full SUM"),
            );
        }
    }
    set_bars_fastpath_enabled(true);
}

/// F2: ordinary `SUM/AVG(x) OVER (...)` must use the shared compensated
/// accumulator for running, full and moving frames. Naive f64 prefixes lose
/// the small `1 + 2` when `1e300` and `-1e300` cancel: the full frame returns
/// 3.0 instead of 6.0 and the 2-preceding frame returns -1 instead of 2.
#[test]
fn ordinary_window_sum_avg_over_compensated() {
    let _serial = serial();
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE w (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    for (i, v) in ["1.0", "2.0", "1e300", "-1e300", "3.0"].iter().enumerate() {
        ok(
            &engine,
            &format!("INSERT INTO w VALUES ('2026-01-01 09:{i:02}:00.000000', 'S', {v}, 1)"),
        );
    }

    let check_col = |out: &[Vec<Option<String>>], col: usize, want: &[f64], label: &str| {
        assert_eq!(out.len(), want.len(), "{label} row count");
        for (i, &e) in want.iter().enumerate() {
            assert_exact_float(out[i][col].as_deref(), e, &format!("{label} r{i}"));
        }
    };

    let running = rows(
        &engine,
        "SELECT ts, SUM(px) OVER (ORDER BY ts ROWS UNBOUNDED PRECEDING), \
                AVG(px) OVER (ORDER BY ts ROWS UNBOUNDED PRECEDING) FROM w ORDER BY ts",
    );
    check_col(&running, 1, &[1.0, 3.0, 1e300, 3.0, 6.0], "running SUM");
    check_col(
        &running,
        2,
        &[1.0, 1.5, 1e300 / 3.0, 0.75, 1.2],
        "running AVG",
    );

    let full = rows(
        &engine,
        "SELECT ts, SUM(px) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING \
         AND UNBOUNDED FOLLOWING), \
         AVG(px) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING \
         AND UNBOUNDED FOLLOWING) FROM w ORDER BY ts",
    );
    check_col(&full, 1, &[6.0; 5], "full SUM");
    check_col(&full, 2, &[1.2; 5], "full AVG");

    let moving = rows(
        &engine,
        "SELECT ts, SUM(px) OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), \
                AVG(px) OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) \
         FROM w ORDER BY ts",
    );
    check_col(&moving, 1, &[1.0, 3.0, 1e300, 2.0, 3.0], "moving SUM");
    check_col(
        &moving,
        2,
        &[1.0, 1.5, 1e300 / 3.0, 2.0 / 3.0, 1.0],
        "moving AVG",
    );

    // An expression argument exercises the generic (non-column) window path.
    let expr = rows(
        &engine,
        "SELECT ts, SUM(px * 2.0) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING \
         AND UNBOUNDED FOLLOWING) FROM w ORDER BY ts",
    );
    check_col(&expr, 1, &[12.0; 5], "generic full SUM");
}

/// R1: sliding window `msum`/`mavg` use compensated add/remove, so a frame
/// containing a cancelling 1e300 pair still yields the exact small sum.
/// A naive prefix-sum difference would return 3.0 instead of 6.0 here.
#[test]
fn window_sliding_sum_compensated_add_remove() {
    let _serial = serial();
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE w (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    let vals = ["1.0", "2.0", "1e300", "-1e300", "3.0"];
    for (i, v) in vals.iter().enumerate() {
        ok(
            &engine,
            &format!("INSERT INTO w VALUES ('2026-01-01 09:{i:02}:00.000000', 'S', {v})"),
        );
    }
    let out = rows(
        &engine,
        "SELECT ts, msum(px, 5) OVER (ORDER BY ts) AS s, \
                mavg(px, 5) OVER (ORDER BY ts) AS a FROM w ORDER BY ts",
    );
    assert_eq!(out.len(), 5, "window row count");
    // The last frame spans all five rows: 1 + 2 + 1e300 - 1e300 + 3 = 6.
    assert_exact_float(out[4][1].as_deref(), 6.0, "window msum with cancellation");
    assert_exact_float(
        out[4][2].as_deref(),
        6.0 / 5.0,
        "window mavg with cancellation",
    );
}
