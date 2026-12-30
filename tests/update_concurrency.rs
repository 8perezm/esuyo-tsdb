//! Concurrency contract for UPDATE (UPDATE design §5): INSERT/COPY flow
//! during a paused UPDATE scan (rows appended past the snapshot are
//! untouched and absent from RETURNING), while UPDATE-vs-UPDATE and
//! UPDATE-vs-DELETE serialise on the per-table delete guard (no lost
//! updates). Uses the deterministic post-snapshot pause hook.

#![cfg(feature = "fault-inject")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::{
    arm_update_pause_for, release_update_pause, update_pause_reached, Engine, QueryResult,
    ResultSet,
};

/// The UPDATE pause hook is process-global single-slot state
/// (`arm_update_pause_for` / `update_pause_reached` /
/// `release_update_pause` in `src/sql/exec.rs`): armed_for is one
/// table name, and every test here uses table `t`. Running these
/// tests in parallel lets one test arm/consume/release another
/// test's pause — observed on a bench host as RETURNING including the
/// concurrent-insert row (pause released early by a sibling test)
/// and as `wait_paused` timeouts (pause stolen). Serialise the
/// whole binary's tests on one lock; each test's logic is unchanged.
static PAUSE_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn pause_serial_guard() -> std::sync::MutexGuard<'static, ()> {
    PAUSE_SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn rows(e: &Engine, sql: &str) -> ResultSet {
    match e.execute(sql).expect(sql) {
        QueryResult::Rows(rs) => rs,
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

fn text(rs: &ResultSet) -> Vec<Vec<String>> {
    rs.to_text_rows()
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|v| v.unwrap_or_else(|| "NULL".to_string()))
                .collect()
        })
        .collect()
}

fn text_of(e: &Engine, sql: &str) -> Vec<Vec<String>> {
    rows(e, sql)
        .to_text_rows()
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|v| v.unwrap_or_else(|| "NULL".to_string()))
                .collect()
        })
        .collect()
}

fn wait_paused(what: &str) {
    let started = Instant::now();
    while !update_pause_reached() {
        // Condition wait (pause flag), deadline generous: the waiter
        // is a spawned thread that a loaded machine may starve well
        // past 10s; the hook itself self-releases after 60s.
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "{what} pause not reached"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn insert_during_update_scan_is_untouched_and_not_returned() {
    let _serial = pause_serial_guard();
    let dir = tempfile::tempdir().expect("tempdir");
    let e = Arc::new(Engine::open(dir.path()).expect("open"));
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .expect("create");
    e.execute(
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
         ('2026-12-11 10:01:00', 'A', 2)",
    )
    .expect("insert");

    arm_update_pause_for("t");
    let updater = {
        let e = Arc::clone(&e);
        std::thread::spawn(move || {
            e.execute("UPDATE t SET n = n + 100 WHERE sym = 'A' RETURNING n")
                .expect("update")
        })
    };
    wait_paused("update");

    // Snapshot taken (n=1,2); this matching row lands beyond it.
    let t0 = Instant::now();
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:02:00', 'A', 3)")
        .expect("insert during scan");
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "INSERT stalled behind the UPDATE scan"
    );
    release_update_pause();
    let result = updater.join().expect("updater thread");
    let rs = match result {
        QueryResult::Rows(rs) => rs,
        other => panic!("expected RETURNING rows, got {other:?}"),
    };
    assert_eq!(
        text(&rs),
        vec![vec!["101"], vec!["102"]],
        "RETURNING names only snapshotted rows, with new values"
    );
    assert_eq!(
        text_of(&e, "SELECT n FROM t ORDER BY ts"),
        vec![vec!["101"], vec!["102"], vec!["3"]],
        "the concurrent row survives untouched"
    );
}

/// #465: an explicit SEAL (routine maintenance layout change) landing
/// while an UPDATE scan is paused must not surface to the client: the
/// server retries the statement internally against the new layout and
/// applies it exactly once. N=3 seeded rows, 2 matched.
#[test]
fn seal_during_update_scan_retries_internally_and_applies_once() {
    let _serial = pause_serial_guard();
    let dir = tempfile::tempdir().expect("tempdir");
    let e = Arc::new(Engine::open(dir.path()).expect("open"));
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)")
        .expect("create");
    e.execute(
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
         ('2026-12-11 10:01:00', 'A', 2), \
         ('2026-12-11 10:02:00', 'B', 3)",
    )
    .expect("insert");

    arm_update_pause_for("t");
    let updater = {
        let e = Arc::clone(&e);
        std::thread::spawn(move || e.execute("UPDATE t SET n = n + 100 WHERE sym = 'A'"))
    };
    wait_paused("update seal race");

    e.execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect("seal during scanned update");
    release_update_pause();

    let result = updater.join().expect("updater thread");
    match result {
        Ok(QueryResult::Command { tag, rows_affected }) => {
            assert_eq!(tag, "UPDATE");
            assert_eq!(rows_affected, 2, "exactly the two A rows, applied once");
        }
        other => panic!("seal racing UPDATE must succeed internally, got {other:?}"),
    }
    assert_eq!(
        text_of(&e, "SELECT n FROM t ORDER BY ts"),
        vec![vec!["101"], vec!["102"], vec!["3"]],
        "A rows updated exactly once, B row untouched"
    );
}

#[test]
fn concurrent_updates_serialise_no_lost_update() {
    let _serial = pause_serial_guard();
    let e = Arc::new(Engine::in_memory());
    e.execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
        .expect("insert");

    // U1 (n = n+1) pauses holding the guard; U2 (n = n*10) queues behind it.
    arm_update_pause_for("t");
    let u1 = {
        let e = Arc::clone(&e);
        std::thread::spawn(move || e.execute("UPDATE t SET n = n + 1").expect("u1"))
    };
    wait_paused("u1");
    let u2 = {
        let e = Arc::clone(&e);
        std::thread::spawn(move || e.execute("UPDATE t SET n = n * 10").expect("u2"))
    };
    std::thread::sleep(Duration::from_millis(100));
    release_update_pause();
    u1.join().expect("u1 thread");
    u2.join().expect("u2 thread");

    // Serial order U1 then U2: (1+1)*10 = 20. U2-first would give 11.
    assert_eq!(text_of(&e, "SELECT n FROM t"), vec![vec!["20"]]);
}

#[test]
fn concurrent_delete_sees_fully_applied_update() {
    let _serial = pause_serial_guard();
    let e = Arc::new(Engine::in_memory());
    e.execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
        .expect("insert");

    arm_update_pause_for("t");
    let updater = {
        let e = Arc::clone(&e);
        std::thread::spawn(move || {
            e.execute("UPDATE t SET n = 100 WHERE n = 1")
                .expect("update")
        })
    };
    wait_paused("update");
    let deleter = {
        let e = Arc::clone(&e);
        std::thread::spawn(move || e.execute("DELETE FROM t WHERE n = 100").expect("delete"))
    };
    std::thread::sleep(Duration::from_millis(100));
    release_update_pause();
    updater.join().expect("updater thread");
    let del = deleter.join().expect("deleter thread");
    match del {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!((tag.as_str(), rows_affected), ("DELETE", 1))
        }
        other => panic!("unexpected delete result {other:?}"),
    }
    assert_eq!(text_of(&e, "SELECT n FROM t"), Vec::<Vec<String>>::new());
}
