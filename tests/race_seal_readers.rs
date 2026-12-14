//! A SEAL racing a reader must never make the statement fail or return
//! rows from the wrong generation.
//!
//! Snapshot acquisition pins the generation's column mmaps, `.attrs`
//! flags and parted metadata under the table lock (the same lock SEAL
//! holds while it flips `CURRENT`, rewrites `.attrs` and removes the
//! superseded files). So a seal in the middle of a statement cannot
//! turn a later lazy column open into `CorruptColumnFile`, nor retarget
//! the statement's ts pruning to a different row order.
//!
//! These tests use a test-only pause hook that freezes a grouped
//! snapshot acquisition right after it has captured and pinned its
//! snapshots; the main thread SEALs in that window and releases it.

#![cfg(feature = "server")]

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::{
    arm_snapshot_pause_for, release_snapshot_pause, snapshot_pause_reached, Engine, QueryResult,
    Value,
};

// The pause hook is process-global; keep these tests from stealing each
// other's arm when the harness runs them in parallel.
static PAUSE_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn wait_pause(what: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !snapshot_pause_reached() {
        assert!(
            Instant::now() < deadline,
            "{what}: snapshot pause not reached"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn float_rows(result: esuyo_tsdb::Result<QueryResult>) -> Vec<f64> {
    let rs = match result.expect("reader must not fail while a SEAL runs") {
        QueryResult::Rows(rs) => rs,
        other => panic!("unexpected result: {other:?}"),
    };
    rs.rows()
        .iter()
        .map(|row| match row[0] {
            Value::Float(f) => f,
            ref other => panic!("unexpected value: {other:?}"),
        })
        .collect()
}

fn var_rows(result: esuyo_tsdb::Result<QueryResult>) -> Vec<Vec<Option<String>>> {
    let rs = match result.expect("reader must not fail while a SEAL runs") {
        QueryResult::Rows(rs) => rs,
        other => panic!("unexpected result: {other:?}"),
    };
    rs.to_text_rows()
}

/// Seed a clustered table with an unconstrained numeric column. The
/// first older-day row fixes the symbol order so a seal of 2026-12-11
/// really permutes (and rewrites) the variable pair.
fn seed_var_table(engine: &Arc<Engine>) {
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v NUMERIC) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-10 10:00:00', 'A', 1.5)")
        .expect("seed symbol order");
    for i in 0..8 {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{i:02}:00', '{}', {i}.25)",
                if i % 2 == 0 { "B" } else { "A" }
            ))
            .expect("insert");
    }
}

const VAR_SQL: &str = "SELECT v FROM t WHERE ts >= '2026-12-11' ORDER BY ts";

fn open(root: &std::path::Path) -> Arc<Engine> {
    Arc::new(Engine::open(root).expect("open disk engine"))
}

/// Freeze a SELECT right after it captured its snapshot, seal the
/// partition in that window, then let the scan finish. Its columns were
/// pinned at acquisition, so removing the superseded files cannot make
/// it fail; it reads exactly the generation it snapshotted.
#[test]
fn select_seal_race_reads_its_own_generation() {
    let _serial = PAUSE_SERIAL.lock().unwrap();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = open(dir.path());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    // Give 'A' the lower symbol id so SEAL permutes the two groups.
    engine
        .execute("INSERT INTO t VALUES ('2026-12-10 10:00:00', 'A', -1.0)")
        .expect("seed symbol order");
    for i in 0..8 {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{i:02}:00', '{}', {i}.0)",
                if i % 2 == 0 { "B" } else { "A" }
            ))
            .expect("insert");
    }

    arm_snapshot_pause_for("t");
    let eng = Arc::clone(&engine);
    let query = std::thread::spawn(move || {
        eng.execute("SELECT px FROM t WHERE ts >= '2026-12-11' ORDER BY ts")
    });
    wait_pause("select");
    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect("seal");
    release_snapshot_pause();

    let got = float_rows(query.join().expect("select thread"));
    assert_eq!(got, (0..8).map(|i| i as f64).collect::<Vec<_>>());
}

/// Variable numeric columns are a `(<col>, <col>~var)` pair. Pinning the
/// offsets mmap alone is not enough: the blob is mapped lazily on first
/// read, so a SEAL that removes the superseded generation between
/// snapshot acquisition and the scan would make the reader fail. The
/// snapshot must pin both files of the pair.
#[test]
fn select_numeric_var_seal_race_reads_its_own_generation() {
    let _serial = PAUSE_SERIAL.lock().unwrap();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = open(dir.path());
    seed_var_table(&engine);
    // Do NOT issue a baseline SELECT here: that would warm the cached
    // template's var mmap and hide the missing pin in `pin_snapshot_state`.
    let expected = (0..8)
        .map(|i| vec![Some(format!("{i}.25"))])
        .collect::<Vec<Vec<Option<String>>>>();

    arm_snapshot_pause_for("t");
    let eng = Arc::clone(&engine);
    let query = std::thread::spawn(move || eng.execute(VAR_SQL));
    wait_pause("select numeric-var");
    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect("seal");
    release_snapshot_pause();

    assert_eq!(var_rows(query.join().expect("select thread")), expected);
}

/// The same race through an auto-seal triggered by a newer-day append.
/// The offsets and blob mmaps must both be pinned under the table lock
/// before the publish-read hold is released.
#[test]
fn auto_seal_during_numeric_var_select_is_harmless() {
    let _serial = PAUSE_SERIAL.lock().unwrap();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = open(dir.path());
    engine
        .execute("CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, v NUMERIC) CLUSTER BY (sym)")
        .expect("create u");
    for i in 0..8 {
        engine
            .execute(&format!(
                "INSERT INTO u VALUES ('2026-12-10 10:{i:02}:00', '{}', {i}.5)",
                if i % 2 == 0 { "A" } else { "B" }
            ))
            .expect("insert older day");
    }
    let sql = "SELECT v FROM u WHERE ts < '2026-12-11' ORDER BY ts";
    // Expected values are hardcoded for the same reason as above.
    let expected = (0..8)
        .map(|i| vec![Some(format!("{i}.5"))])
        .collect::<Vec<Vec<Option<String>>>>();

    arm_snapshot_pause_for("u");
    let eng = Arc::clone(&engine);
    let query = std::thread::spawn(move || eng.execute(sql));
    wait_pause("select numeric-var(auto-seal)");
    // First batch into a newer date auto-seals the older partition.
    engine
        .execute("INSERT INTO u VALUES ('2026-12-11 10:00:00', 'A', 100.5)")
        .expect("insert newer day (auto-seals u)");
    release_snapshot_pause();

    assert_eq!(var_rows(query.join().expect("select thread")), expected);
}

/// The seal rewrites `.attrs` (a single-symbol body becomes globally
/// ts-sorted) while this snapshot still reads the unsorted generation.
/// Pruning must keep using the snapshot's pinned flags, not the live
/// ones, or a binary search over unsorted rows returns the wrong set.
#[test]
fn select_seal_race_uses_pinned_attrs_not_live_ones() {
    let _serial = PAUSE_SERIAL.lock().unwrap();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = open(dir.path());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    // Deliberately out of ts order, one symbol: the pre-seal generation
    // is unsorted, but the sealed generation is globally sorted.
    for (minute, px) in [(5, 50.0), (1, 10.0), (9, 90.0), (3, 30.0), (7, 70.0)] {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{minute:02}:00', 'A', {px})"
            ))
            .expect("insert");
    }

    arm_snapshot_pause_for("t");
    let eng = Arc::clone(&engine);
    let query = std::thread::spawn(move || {
        eng.execute(
            "SELECT px FROM t \
             WHERE ts >= '2026-12-11 10:02:00' AND ts <= '2026-12-11 10:08:00'",
        )
    });
    wait_pause("select(attrs)");
    engine
        .execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect("seal");
    release_snapshot_pause();

    let mut got = float_rows(query.join().expect("select thread"));
    got.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(got, vec![30.0, 50.0, 70.0]);
}

/// The same race with an *auto*-seal: appending the first batch to a
/// newer date seals the older partition the reader is scanning, below
/// the catalog. It takes the table lock like an explicit SEAL, so the
/// reader's pinned generation stays intact.
#[test]
fn auto_seal_during_select_scan_is_harmless() {
    let _serial = PAUSE_SERIAL.lock().unwrap();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = open(dir.path());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    for i in 0..8 {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-10 10:{i:02}:00', '{}', {i}.0)",
                if i % 2 == 0 { "A" } else { "B" }
            ))
            .expect("insert older day");
    }

    arm_snapshot_pause_for("t");
    let eng = Arc::clone(&engine);
    let query = std::thread::spawn(move || {
        eng.execute("SELECT px FROM t WHERE ts < '2026-12-11' ORDER BY ts")
    });
    wait_pause("select(auto-seal)");
    // First batch into a newer date triggers auto-seal of 2026-12-10.
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 100.0)")
        .expect("insert newer day (auto-seals older)");
    release_snapshot_pause();

    let got = float_rows(query.join().expect("select thread"));
    assert_eq!(got, (0..8).map(|i| i as f64).collect::<Vec<_>>());
}

/// Freeze each specialised kernel right after its snapshot and seal in
/// the window. Every one of them must still return a result (never a
/// `CorruptColumnFile` from a lazily opened, now-removed file).
#[test]
fn specialised_kernels_survive_a_seal_during_snapshot() {
    let _serial = PAUSE_SERIAL.lock().unwrap();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = open(dir.path());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create t");
    engine
        .execute("CREATE TABLE dim (sym SYMBOL, mult DOUBLE)")
        .expect("create dim");
    engine
        .execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) CLUSTER BY (sym)")
        .expect("create quotes");
    for i in 0..8 {
        let sym = if i % 2 == 0 { "A" } else { "B" };
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{i:02}:00', '{sym}', {i}.0)"
            ))
            .expect("insert t");
        engine
            .execute(&format!(
                "INSERT INTO quotes VALUES ('2026-12-11 10:{i:02}:00', '{sym}', {}.0)",
                i * 2
            ))
            .expect("insert quotes");
    }
    engine
        .execute("INSERT INTO dim VALUES ('A', 1.0), ('B', 2.0)")
        .expect("insert dim");

    let queries = [
        "SELECT ts, sym, AVG(px) FROM t SAMPLE BY 1m",
        "SELECT sym, ts, px FROM t LATEST ON ts PARTITION BY sym",
        "SELECT sym, ts, AVG(px) OVER (PARTITION BY sym ORDER BY ts \
             ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM t",
        "SELECT px FROM t ORDER BY ts DESC LIMIT 3",
        "SELECT COUNT(*), SUM(t.px * d.mult) FROM t JOIN dim d ON t.sym = d.sym",
        "SELECT t.sym, q.bid FROM t ASOF JOIN quotes q ON (t.sym = q.sym)",
    ];
    for (round, sql) in queries.into_iter().enumerate() {
        arm_snapshot_pause_for("t");
        let eng = Arc::clone(&engine);
        let q = std::thread::spawn(move || eng.execute(sql));
        wait_pause(sql);
        // A fresh tail makes every SEAL rewrite into a new generation
        // (an idempotent no-op would not exercise the race).
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{:02}:00', 'A', 99.0)",
                8 + round
            ))
            .expect("append tail");
        engine
            .execute("SEAL TABLE t FOR DATE '2026-12-11'")
            .expect("seal");
        release_snapshot_pause();
        let result = q.join().expect("query thread");
        assert!(result.is_ok(), "query failed under seal: {sql}: {result:?}");
    }
}

/// Stress: readers keep scanning while the writer appends a tail and
/// seals it into a fresh generation over and over. Every reader must
/// succeed and every `ORDER BY ts` result must stay logically ordered
/// (a wrong-generation read would surface as a px ordering violation).
#[test]
fn stress_readers_against_repeated_seals() {
    let _serial = PAUSE_SERIAL.lock().unwrap();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = open(dir.path());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    for i in 0..16 {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{i:02}:00', '{}', {i}.0)",
                if i % 2 == 0 { "A" } else { "B" }
            ))
            .expect("insert");
    }

    let errors: Arc<std::sync::Mutex<Vec<String>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut readers = Vec::new();
    for r in 0..4 {
        let eng = Arc::clone(&engine);
        let errors = Arc::clone(&errors);
        let stop = Arc::clone(&stop);
        readers.push(std::thread::spawn(move || {
            for _ in 0..60 {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                match eng.execute("SELECT px FROM t ORDER BY ts") {
                    Ok(QueryResult::Rows(rs)) => {
                        let vals: Vec<f64> = rs
                            .rows()
                            .iter()
                            .map(|row| match row[0] {
                                Value::Float(f) => f,
                                ref other => panic!("unexpected value: {other:?}"),
                            })
                            .collect();
                        for pair in vals.windows(2) {
                            if pair[0] > pair[1] {
                                errors.lock().unwrap().push(format!(
                                    "reader {r}: ORDER BY ts returned {} before {}",
                                    pair[0], pair[1]
                                ));
                                break;
                            }
                        }
                    }
                    Ok(other) => errors
                        .lock()
                        .unwrap()
                        .push(format!("unexpected: {other:?}")),
                    Err(e) => errors.lock().unwrap().push(format!("reader failed: {e:?}")),
                }
            }
        }));
    }

    let sealer = {
        let eng = Arc::clone(&engine);
        std::thread::spawn(move || {
            for i in 16..36 {
                eng.execute(&format!(
                    "INSERT INTO t VALUES ('2026-12-11 10:{i:02}:00', '{}', {i}.0)",
                    if i % 2 == 0 { "A" } else { "B" }
                ))
                .expect("append tail");
                eng.execute("SEAL TABLE t FOR DATE '2026-12-11'")
                    .expect("seal tail");
            }
        })
    };
    sealer.join().expect("sealer thread");
    stop.store(true, Ordering::Relaxed);
    for r in readers {
        r.join().expect("reader thread");
    }

    let errors = errors.lock().unwrap();
    assert!(errors.is_empty(), "reader failures under seal: {errors:?}");
    let final_rows = match engine.execute("SELECT px FROM t").expect("final scan") {
        QueryResult::Rows(rs) => rs.rows().len(),
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(final_rows, 36, "every appended row must be readable");
}
