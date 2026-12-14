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
fn delete_during_build_triggers_redo_not_row_loss() {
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
    engine
        .execute("DELETE FROM t WHERE sym = 'BBB'")
        .expect("delete during build");
    bg_seal::release_pause();
    roll.join().expect("rollover thread");
    wait(dir.path(), "2026.12.10");
    assert_eq!(
        rows(&engine),
        vec!["AAA", "CCC"],
        "vacuumed row must stay gone"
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
