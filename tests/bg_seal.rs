//! Background day-seal: INSERTs stay flowing while the expensive build
//! runs off the write path, late rows are never dropped, and failed
//! builds leave the day unsealed and are retried.

#![cfg(all(feature = "server", feature = "fault-inject"))]

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use esuyo_tsdb::bg_seal;
use esuyo_tsdb::Engine;

// The fault hooks are process-global; serialize the tests that arm them.
static HOOK_LOCK: Mutex<()> = Mutex::new(());
fn hook_lock() -> std::sync::MutexGuard<'static, ()> {
    HOOK_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn open(root: &Path) -> Engine {
    Engine::open(root).expect("open")
}

fn seeded(root: &Path) -> Engine {
    let engine = open(root);
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-10 10:00:00', 'AAA'), \
             ('2026-12-10 10:00:01', 'BBB')",
        )
        .expect("seed day 10");
    engine
}

fn rows(engine: &Engine) -> Vec<String> {
    match engine
        .execute("SELECT sym FROM t ORDER BY ts")
        .expect("select")
    {
        esuyo_tsdb::QueryResult::Rows(rs) => rs
            .to_text_rows()
            .into_iter()
            .map(|r| r.first().cloned().flatten().unwrap_or_default())
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn wait(root: &Path, date: &str) -> bool {
    let d = esuyo_tsdb::Date::parse(date).expect("date");
    bg_seal::wait_for_seal(&root.join(date).join("t"), d, Duration::from_secs(10))
}

#[test]
fn build_holds_no_insert_lock() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("dir");
    let engine = Arc::new(seeded(dir.path()));
    bg_seal::set_pause(2);
    let roll = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            engine
                .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'CCC')")
                .expect("rollover INSERT")
        })
    };
    assert!(
        bg_seal::wait_pause(2, Duration::from_secs(5)),
        "worker must reach the after-build pause"
    );
    // While the build is parked, unrelated INSERTs must still complete.
    let t0 = Instant::now();
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 11:00:00', 'DDD')")
        .expect("concurrent INSERT during build");
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "INSERT stalled behind the background build: {:?}",
        t0.elapsed()
    );
    bg_seal::release_pause();
    roll.join().expect("rollover thread");
    wait(dir.path(), "2026.12.10");
    assert_eq!(rows(&engine), vec!["AAA", "BBB", "CCC", "DDD"]);
}

#[test]
fn late_rows_during_build_are_merged_as_tail() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("dir");
    let engine = Arc::new(seeded(dir.path()));
    bg_seal::set_pause(2);
    let roll = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            engine
                .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'CCC')")
                .expect("rollover")
        })
    };
    assert!(bg_seal::wait_pause(2, Duration::from_secs(5)));
    // Late rows for the OLD day arrive while the body is being built.
    engine
        .execute("INSERT INTO t VALUES ('2026-12-10 12:00:00', 'ZZZ')")
        .expect("late row");
    bg_seal::release_pause();
    roll.join().expect("rollover thread");
    wait(dir.path(), "2026.12.10");
    assert_eq!(
        rows(&engine),
        vec!["AAA", "BBB", "ZZZ", "CCC"],
        "late row must survive as a post-seal tail"
    );
}

#[test]
fn delete_during_build_waits_for_publish_then_deletes() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("dir");
    let engine = Arc::new(seeded(dir.path()));
    bg_seal::set_pause(2);
    let roll = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            engine
                .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'CCC')")
                .expect("rollover")
        })
    };
    assert!(bg_seal::wait_pause(2, Duration::from_secs(5)));
    // DELETE is layout-sensitive: it must wait for the seal to publish
    // (settled layout), not compute tombstone bits against the
    // pre-seal generation and race the flip. The worker is parked, so
    // the DELETE cannot complete yet.
    let deleted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let del = {
        let engine = Arc::clone(&engine);
        let deleted = Arc::clone(&deleted);
        std::thread::spawn(move || {
            engine
                .execute("DELETE FROM t WHERE sym = 'BBB'")
                .expect("delete during build");
            deleted.store(true, std::sync::atomic::Ordering::SeqCst);
        })
    };
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !deleted.load(std::sync::atomic::Ordering::SeqCst),
        "DELETE must wait for the background seal to publish"
    );
    bg_seal::release_pause();
    roll.join().expect("rollover thread");
    del.join().expect("delete thread");
    assert!(wait(dir.path(), "2026.12.10"), "seal must have published");
    assert_eq!(
        rows(&engine),
        vec!["AAA", "CCC"],
        "row deleted after the publish must stay gone (no resurrection)"
    );
}

#[test]
fn failed_build_leaves_day_unsealed_and_is_retried() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("dir");
    let engine = seeded(dir.path());
    bg_seal::fail_next_build();
    let t0 = Instant::now();
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'CCC')")
        .expect("INSERT must not fail because the seal build failed");
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "rollover INSERT waited for the build"
    );
    assert!(
        wait(dir.path(), "2026.12.10"),
        "failed build must be retried"
    );
    assert_eq!(rows(&engine), vec!["AAA", "BBB", "CCC"]);
}

/// Seed helper for the tombstone test: day-10 rows AAA/BBB/CCC.
fn seeded_extra(root: &Path) -> Engine {
    let engine = open(root);
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-10 10:00:00', 'AAA'), \
             ('2026-12-10 10:00:01', 'BBB'), \
             ('2026-12-10 10:00:02', 'CCC')",
        )
        .expect("seed day 10");
    engine
}

/// Tombstone fence + late append landing DURING the build: the publish
/// must tail-merge the late row after the vacuumed survivor body —
/// the exact bytes the synchronous seal (SEAL TABLE, then the same
/// late append) produces — and the visible watermark must keep the
/// late row visible. Regression coverage for two bugs: rebuilding
/// over fence+tail sorted the tail into the body (timing-dependent
/// bytes vs. a peer that published first), and the watermark was
/// rewound by the schedule-time count minus tombstones, hiding the
/// late row.
#[test]
fn tombstone_fence_late_row_tail_merges_byte_identical_to_sync_seal() {
    let _g = hook_lock();
    // Twin A: background seal with a late row appended mid-build.
    let dir_a = tempfile::tempdir().expect("dir a");
    let engine_a = Arc::new(seeded_extra(dir_a.path()));
    engine_a
        .execute("DELETE FROM t WHERE sym = 'BBB'")
        .expect("delete BBB (live tombstone)");
    bg_seal::set_pause(2);
    let roll = {
        let engine = Arc::clone(&engine_a);
        std::thread::spawn(move || {
            engine
                .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'DDD')")
                .expect("rollover")
        })
    };
    assert!(bg_seal::wait_pause(2, Duration::from_secs(5)));
    engine_a
        .execute("INSERT INTO t VALUES ('2026-12-10 12:00:00', 'ZZZ')")
        .expect("late row during build");
    bg_seal::release_pause();
    roll.join().expect("rollover thread");
    assert!(wait(dir_a.path(), "2026.12.10"), "seal must publish");

    // Twin B: synchronous semantics — seal first (SEAL TABLE waits for
    // its build), then the same late append as tail. Statement order
    // (hence dictionary interning order AAA,BBB,CCC,DDD,ZZZ) matches
    // twin A exactly; only the seal timing differs.
    let dir_b = tempfile::tempdir().expect("dir b");
    let engine_b = seeded_extra(dir_b.path());
    engine_b
        .execute("DELETE FROM t WHERE sym = 'BBB'")
        .expect("delete BBB (live tombstone)");
    engine_b
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'DDD')")
        .expect("rollover (dict order parity with twin A)");
    engine_b
        .execute("SEAL TABLE t FOR DATE '2026-12-10'")
        .expect("sync seal");
    engine_b
        .execute("INSERT INTO t VALUES ('2026-12-10 12:00:00', 'ZZZ')")
        .expect("late row after seal");

    let expected = vec!["AAA", "CCC", "ZZZ", "DDD"];
    assert_eq!(
        rows(&engine_a),
        expected,
        "bg seal: tombstone vacuumed, late row visible as tail"
    );
    assert_eq!(rows(&engine_b), expected, "sync twin rows");

    // Byte-identical sealed generation CONTENTS whatever the build
    // timing was. (Generation NUMBERS may differ: twin B seals twice
    // — auto-seal on the rollover insert, then the explicit SEAL —
    // so only the file contents are compared, not the gen name. The
    // in-generation `.layout` descriptor marker is likewise
    // excluded: it records the publish's own epoch (1 vs 2 under
    // the twins' different publish counts) while describing the
    // identical body bytes compared here. `.checksums` is excluded
    // for the same reason: it records column lengths/CRCs as of
    // THIS publish (twin A's sidecar covers the merged tail, twin
    // B's predates its post-seal append and verifies as a prefix);
    // its correctness is covered by the F3 sidecar unit tests.)
    let gen_files = |root: &Path| -> Vec<(String, Vec<u8>)> {
        let part = root.join("2026.12.10").join("t");
        let current = std::fs::read_to_string(part.join("CURRENT"))
            .expect("CURRENT")
            .trim()
            .to_string();
        let gen = part.join(&current);
        let mut names: Vec<String> = std::fs::read_dir(&gen)
            .expect("gen dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .filter(|n| n != ".layout" && n != ".checksums")
            .collect();
        names.sort();
        names
            .into_iter()
            .map(|n| {
                let mut bytes = std::fs::read(gen.join(&n)).expect("read gen file");
                if n == "sym.parted" {
                    // Why (issue #560 round 4): the .parted header
                    // stamp (bytes 32..48) binds the publishing
                    // generation identity, and the twins publish
                    // different generation numbers by design (see
                    // above) — same publish-count-dependent class
                    // as the excluded `.layout`/`.checksums`. Mask
                    // it; body bytes and the offsets payload hash
                    // remain byte-compared. (Leader/replica seals
                    // publish the SAME generation and stay fully
                    // byte-identical, stamp included.)
                    for b in &mut bytes[32..48] {
                        *b = 0;
                    }
                }
                (n, bytes)
            })
            .collect()
    };
    assert_eq!(
        gen_files(dir_a.path()),
        gen_files(dir_b.path()),
        "bg publish must produce the synchronous seal's bytes"
    );
    // The tombstone pointer is gone on both (vacuumed by the seal).
    for root in [dir_a.path(), dir_b.path()] {
        let part = root.join("2026.12.10").join("t");
        assert!(
            !part.join(".deleted").exists(),
            "deleted pointer must be GC'd after vacuum seal in {}",
            root.display()
        );
    }
}

/// Variable-numeric (offset/blob pair) columns through a background
/// build with a late row appended mid-build: the build must dispatch
/// the pair-aware permuted writer and the publish must tail-merge
/// the late pair rebased. Regression: the bg build/tail paths called
/// `require_fixed_width` unconditionally, so any table carrying a
/// variable numeric column failed every background seal.
#[test]
fn varnum_column_background_build_and_late_tail() {
    let _g = hook_lock();
    const WIDE: &str = "123456789012345678901234567890123456789.25";
    let dir = tempfile::tempdir().expect("dir");
    let engine = Arc::new(open(dir.path()));
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v NUMERIC) CLUSTER BY (sym)")
        .expect("create varnum clustered");
    engine
        .execute(&format!(
            "INSERT INTO t VALUES ('2026-12-10 10:00:00', 'BBB', 1.5), \
             ('2026-12-10 10:00:01', 'AAA', '{WIDE}'), \
             ('2026-12-10 10:00:02', 'CCC', NULL)"
        ))
        .expect("seed day 10");
    bg_seal::set_pause(2);
    let roll = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            engine
                .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'DDD', 4.5)")
                .expect("rollover")
        })
    };
    assert!(bg_seal::wait_pause(2, Duration::from_secs(5)));
    // Late row with a wide variable value lands during the build and
    // must survive as a correctly rebased tail pair.
    engine
        .execute(&format!(
            "INSERT INTO t VALUES ('2026-12-10 12:00:00', 'ZZZ', '{WIDE}')"
        ))
        .expect("late varnum row");
    bg_seal::release_pause();
    roll.join().expect("rollover thread");
    assert!(
        wait(dir.path(), "2026.12.10"),
        "varnum background seal must publish"
    );
    assert!(
        dir.path()
            .join("2026.12.10")
            .join("t")
            .join("CURRENT")
            .exists(),
        "partition must be sealed (generation flipped)"
    );

    let got: Vec<Vec<Option<String>>> = match engine
        .execute("SELECT v FROM t ORDER BY ts")
        .expect("select v")
    {
        esuyo_tsdb::QueryResult::Rows(rs) => rs
            .to_text_rows()
            .into_iter()
            .map(|r| r.into_iter().collect())
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(
        got,
        vec![
            vec![Some("1.5".to_string())],
            vec![Some(WIDE.to_string())],
            vec![None],
            vec![Some(WIDE.to_string())],
            vec![Some("4.5".to_string())],
        ],
        "varnum values (incl. late tail pair) must round-trip exactly"
    );
    assert_eq!(
        rows(&engine),
        vec!["BBB", "AAA", "CCC", "ZZZ", "DDD"],
        "late varnum row must be visible as tail"
    );
}

/// ASOF JOIN and WINDOW JOIN reading a clustered table while its
/// background seal build is parked before publish: the joins acquire
/// grouped snapshots against the pre-publish generation (plus the
/// visible rollover tail), and the results must match the oracle
/// exactly — and match again after the publish lands. A torn
/// snapshot (mixed generation/watermark) would show up as a wrong
/// or missing row on one side of the pause.
#[test]
fn asof_and_window_join_across_paused_seal_publish() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("dir");
    let engine = open(dir.path());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create t");
    engine
        .execute("CREATE TABLE q (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)")
        .expect("create q");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-10 10:00:00', 'AAA', 1.0), \
             ('2026-12-10 10:00:00', 'BBB', 3.0), \
             ('2026-12-10 10:05:00', 'AAA', 2.0)",
        )
        .expect("seed t day 10");
    engine
        .execute(
            "INSERT INTO q VALUES ('2026-12-10 09:59:00', 'AAA', 10.0), \
             ('2026-12-10 09:59:00', 'BBB', 30.0), \
             ('2026-12-10 10:04:00', 'AAA', 20.0)",
        )
        .expect("seed q");
    let asof_sql = "SELECT t.sym, q.bid FROM t ASOF JOIN q \
                    ON (t.sym = q.sym) ORDER BY t.ts, t.sym";
    let wj_sql = "SELECT t.sym, count(q.bid) FROM t WINDOW JOIN q \
                  ON (t.sym = q.sym) \
                  RANGE BETWEEN 1h PRECEDING AND 1h FOLLOWING WJ ORDER BY t.sym";
    let text = |sql: &str| match engine.execute(sql).expect("join query") {
        esuyo_tsdb::QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    };
    // Day-10-only oracle (before the rollover tail exists).
    let asof_day10 = text(asof_sql);
    assert_eq!(
        asof_day10,
        vec![
            vec![Some("AAA".into()), Some("10".into())],
            vec![Some("BBB".into()), Some("30".into())],
            vec![Some("AAA".into()), Some("20".into())],
        ]
    );
    let wj_day10 = text(wj_sql);

    bg_seal::set_pause(2);
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'CCC', 4.0)")
        .expect("rollover insert");
    assert!(
        bg_seal::wait_pause(2, Duration::from_secs(10)),
        "worker must park after the day-10 build, before publish"
    );
    // Publish pending: joins see the pre-seal generation plus the
    // visible day-11 tail row (CCC has no quote -> None bid).
    let asof_during = text(asof_sql);
    let wj_during = text(wj_sql);
    bg_seal::release_pause();
    wait(dir.path(), "2026.12.10");
    let asof_after = text(asof_sql);
    let wj_after = text(wj_sql);

    let mut expected = asof_day10;
    expected.push(vec![Some("CCC".into()), None]);
    assert_eq!(
        asof_during, expected,
        "ASOF during parked publish must read a coherent generation"
    );
    assert_eq!(asof_after, expected, "ASOF after publish must match");
    assert_eq!(
        wj_during, wj_after,
        "WINDOW JOIN must not change across the generation swap"
    );
    assert_ne!(
        wj_during, wj_day10,
        "WINDOW JOIN must see the visible rollover tail row"
    );
}
