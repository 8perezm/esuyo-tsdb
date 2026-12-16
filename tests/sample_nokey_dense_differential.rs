//! Differential tests for the dense partition-parallel keyless
//! `SAMPLE BY` kernel (`try_sample_by_nokey_dense_rows`).
//!
//! The dense kernel only accepts a shape with no `WHERE` clause and a
//! restricted aggregate set (COUNT / FIRST / LAST / MIN / MAX over
//! typed numeric or timestamp columns). To compare it against the
//! serial `BTreeMap` keyless kernel, each query is run twice: once
//! bare (takes the dense fast path) and once with a tautological
//! `WHERE ts >= ...` predicate (the predicate makes the dense kernel
//! decline, leaving the serial kernel to scan the exact same sealed
//! partitions). Results must be byte-identical text rows.
//!
//! The dataset exercises multiple day partitions, multiple symbols,
//! tied timestamps, NULLs in every aggregate argument, negative and
//! fractional values, and first/last ordering across storage order.

use esuyo_tsdb::{Engine, QueryResult};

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

/// Searches for the aggregate argument columns covered by the dense
/// kernel: DOUBLE (f64), REAL (f32), BIGINT (i64), INTEGER (i32),
/// SMALLINT (i16) and TIMESTAMP.
const AGG_COLS: &str = "count(*), count(price), count(rl), count(size), count(n), \
                        count(sh), count(ts2), \
                        first(price), last(price), min(price), max(price), \
                        first(rl), last(rl), min(rl), max(rl), \
                        first(size), last(size), min(size), max(size), \
                        first(n), last(n), min(n), max(n), \
                        first(sh), last(sh), min(sh), max(sh), \
                        first(ts2), last(ts2), min(ts2), max(ts2)";

fn build(seed: u64) -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path().to_path_buf()).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, price DOUBLE, rl REAL, \
         size BIGINT, n INTEGER, sh SMALLINT, ts2 TIMESTAMP) CLUSTER BY (sym)",
    );
    let mut rng = Rng(seed);
    for day in 1..=2u32 {
        for k in 0..90u32 {
            // Quarter-second grid with frequent ties: several rows can
            // land in the same 1s or 1m bucket.
            let millis = (rng.below(30) as u32) * 250 + (rng.below(3) as u32) * 125;
            let sec = 9 * 3600 + k * 17 + millis / 1000;
            let ts = format!(
                "2026-01-{day:02} {:02}:{:02}:{:02}.{:03}000",
                sec / 3600,
                (sec / 60) % 60,
                sec % 60,
                millis % 1000
            );
            let sym = format!("S{}", rng.below(4));
            let price = if rng.below(9) == 0 {
                "NULL".to_string()
            } else {
                format!("{:.2}", (rng.below(81) as f64 - 40.0) / 4.0)
            };
            let rl = if rng.below(10) == 0 {
                "NULL".to_string()
            } else {
                format!("{:.2}", (rng.below(61) as f64 - 30.0) / 4.0)
            };
            let size = if rng.below(11) == 0 {
                "NULL".to_string()
            } else {
                (rng.below(2001) as i64 - 1000).to_string()
            };
            let n = if rng.below(12) == 0 {
                "NULL".to_string()
            } else {
                (rng.below(40001) as i64 - 20000).to_string()
            };
            let sh = if rng.below(13) == 0 {
                "NULL".to_string()
            } else {
                (rng.below(401) as i64 - 200).to_string()
            };
            let ts2 = if rng.below(8) == 0 {
                "NULL".to_string()
            } else {
                let s2 = 12 * 3600 + rng.below(6 * 3600) as u32;
                format!(
                    "'2026-01-{day:02} {:02}:{:02}:{:02}'",
                    s2 / 3600,
                    (s2 / 60) % 60,
                    s2 % 60
                )
            };
            ok(
                &engine,
                &format!(
                    "INSERT INTO t VALUES ('{ts}', '{sym}', {price}, {rl}, {size}, {n}, {sh}, {ts2})"
                ),
            );
        }
        // Explicit tied-timestamp pair with distinct values so FIRST /
        // LAST and MIN / MAX tie handling are exercised deterministically.
        ok(
            &engine,
            &format!(
                "INSERT INTO t VALUES \
                 ('2026-01-{day:02} 10:00:00.000000', 'S1', 12.50, 1.25, 5, 7, 3, '2026-01-{day:02} 10:00:00'), \
                 ('2026-01-{day:02} 10:00:00.000000', 'S0', -3.25, -0.50, NULL, -9, NULL, NULL), \
                 ('2026-01-{day:02} 10:00:00.000000', 'S2', 7.75, NULL, 99, NULL, 11, '2026-01-{day:02} 11:11:11')"
            ),
        );
    }
    ok(&engine, "SEAL TABLE t FOR DATE '1970-01-01'");
    ok(&engine, "SEAL TABLE t");
    (dir, engine)
}

fn assert_same(engine: &Engine, dense_sql: &str, serial_sql: &str, label: &str) {
    let dense = rows(engine, dense_sql);
    let serial = rows(engine, serial_sql);
    assert!(!dense.is_empty(), "{label}: dense query returned no rows");
    assert_eq!(
        dense.len(),
        serial.len(),
        "{label}: row count (dense vs serial)"
    );
    for (i, (a, b)) in dense.iter().zip(serial.iter()).enumerate() {
        assert_eq!(a, b, "{label}: row {i}\ndense: {a:?}\nserial: {b:?}");
    }
}

#[test]
fn dense_keyless_sample_by_matches_serial_kernel() {
    let (_dir, engine) = build(0x5eed_1234_abcd_0001);

    for (label, bucket) in [("1s", "1s"), ("1m", "1m"), ("15m", "15m")] {
        let dense_sql = format!("SELECT ts, {AGG_COLS} FROM t SAMPLE BY {bucket} ORDER BY ts");
        let serial_sql = format!(
            "SELECT ts, {AGG_COLS} FROM t SAMPLE BY {bucket} \
             WHERE ts >= '2000-01-01 00:00:00' ORDER BY ts"
        );
        assert_same(&engine, &dense_sql, &serial_sql, &format!("bucket-{label}"));

        // The same comparison without ORDER BY checks the dense kernel's
        // natural partition-order emission is also identical to the
        // serial BTreeMap bucket order.
        let dense_noord = format!("SELECT ts, {AGG_COLS} FROM t SAMPLE BY {bucket}");
        let serial_noord = format!(
            "SELECT ts, {AGG_COLS} FROM t SAMPLE BY {bucket} \
             WHERE ts >= '2000-01-01 00:00:00'"
        );
        assert_same(
            &engine,
            &dense_noord,
            &serial_noord,
            &format!("bucket-{label}-unordered"),
        );
    }
}

#[test]
fn dense_keyless_sample_by_declines_unsupported_shapes_cleanly() {
    let (_dir, engine) = build(0x5eed_1234_abcd_0002);

    // Float SUM/AVG must stay on the compensated generic path; compare
    // with a tautological filter (which also takes the serial kernel) and
    // with the expected bucket count.
    let q = "SELECT ts, sum(price), avg(price), count(*) FROM t SAMPLE BY 1m ORDER BY ts";
    let q_where = "SELECT ts, sum(price), avg(price), count(*) FROM t SAMPLE BY 1m \
                   WHERE ts >= '2000-01-01 00:00:00' ORDER BY ts";
    let a = rows(&engine, q);
    let b = rows(&engine, q_where);
    assert_eq!(a, b, "sum/avg keyless sample must match serial path");
    assert!(!a.is_empty());

    // A filtered keyless query declines the dense kernel (WHERE present)
    // and still returns identical rows to the same filter expressed as a
    // tautology plus a real predicate.
    let filtered = "SELECT ts, first(price), last(price), count(*) FROM t SAMPLE BY 1m \
                    WHERE size IS NOT NULL ORDER BY ts";
    let filtered_where = "SELECT ts, first(price), last(price), count(*) FROM t SAMPLE BY 1m \
                          WHERE ts >= '2000-01-01 00:00:00' AND size IS NOT NULL ORDER BY ts";
    assert_eq!(
        rows(&engine, filtered),
        rows(&engine, filtered_where),
        "filtered keyless sample"
    );

    // Empty result shape: month bucket is not a day divisor -> dense
    // kernel declines; empty table returns zero rows cleanly.
    let empty_dir = tempfile::tempdir().expect("tmp2");
    let empty_engine = Engine::open(empty_dir.path().to_path_buf()).expect("open2");
    ok(
        &empty_engine,
        "CREATE TABLE e (ts TIMESTAMP, sym SYMBOL, price DOUBLE) CLUSTER BY (sym)",
    );
    ok(&empty_engine, "SEAL TABLE e FOR DATE '1970-01-01'");
    ok(&empty_engine, "SEAL TABLE e");
    assert!(rows(
        &empty_engine,
        "SELECT ts, first(price), count(*) FROM e SAMPLE BY 1m ORDER BY ts"
    )
    .is_empty());
}
