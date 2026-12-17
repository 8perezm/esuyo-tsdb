//! A replicated DELETE is all-or-nothing across a crash: the WAL commit
//! record is the single point of no return (DELETE design §§2.5, 6.2, 18).
//! Crash before the marker ⇒ nothing deleted; crash after the marker but
//! before applying ⇒ startup replay completes the delete.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    delete_fault_checkpoint_disarm, set_delete_fault, Database, Engine, EngineOptions, QueryResult,
    ReplConfig, ReplMode, ReplState, DELETE_FAULT_AFTER_LOG, DELETE_FAULT_BEFORE_LOG,
};

// The fault-injection hooks are a single process-global point. Two tests in
// this binary arm/disarm them, so run those tests one at a time; otherwise a
// parallel test overwrites the armed point and the fault never fires.
static FAULT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn open(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let _ = Database::lock_data_dir(root);
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: "leader".into(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open");
    (Arc::new(engine), state)
}

fn count(engine: &Engine) -> i64 {
    match engine.execute("SELECT COUNT(*) FROM t").expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

fn seed(engine: &Engine) {
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    for i in 0..10 {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{:02}:00', 'S{}', {})",
                i,
                i % 2,
                100.0 + i as f64
            ))
            .expect("insert");
    }
    assert_eq!(count(engine), 10);
}

#[test]
fn raft_mode_without_a_runtime_is_no_longer_refused() {
    // Task 7 enables DELETE in Raft mode. A Raft-mode engine with no
    // started Raft runtime has no propose path, so it uses the same
    // manual WAL marker every other replicated leader uses — DELETE
    // must neither be refused nor silently skipped.
    // Take the fault lock too: the sibling crash tests arm a
    // process-global fault point, and this test's DELETE must not
    // run while one is armed (pre-existing cross-talk flake).
    let _guard = FAULT_LOCK.lock().expect("fault lock");
    let dir = tempfile::tempdir().expect("tempdir");
    let state = ReplState::new(
        dir.path().to_path_buf(),
        ReplConfig {
            mode: ReplMode::Raft,
            node_id: "1".into(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("raft state");
    let engine = Engine::open_with_options(
        dir.path(),
        EngineOptions {
            replication: Some(state),
            ..Default::default()
        },
    )
    .expect("raft engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0)")
        .expect("insert");
    match engine.execute("DELETE FROM t").expect("raft DELETE") {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            assert_eq!(rows_affected, 1);
        }
        other => panic!("unexpected DELETE result: {other:?}"),
    }
    assert_eq!(count(&engine), 0);
}

#[test]
fn crash_before_marker_deletes_nothing() {
    let _guard = FAULT_LOCK.lock().expect("fault lock");
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = open(dir.path());
    seed(&engine);

    set_delete_fault(DELETE_FAULT_BEFORE_LOG);
    assert!(
        engine.execute("DELETE FROM t WHERE sym = 'S0'").is_err(),
        "armed fault must abort the DELETE"
    );
    delete_fault_checkpoint_disarm();

    drop(_state);
    drop(engine);
    let (reopened, _state) = open(dir.path());
    assert_eq!(count(&reopened), 10, "a pre-marker crash deleted rows");
}

#[test]
fn crash_after_marker_replays_the_whole_delete() {
    let _guard = FAULT_LOCK.lock().expect("fault lock");
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = open(dir.path());
    seed(&engine);

    set_delete_fault(DELETE_FAULT_AFTER_LOG);
    assert!(
        engine.execute("DELETE FROM t WHERE sym = 'S0'").is_err(),
        "armed fault must abort the statement (simulated crash)"
    );
    delete_fault_checkpoint_disarm();

    drop(_state);
    drop(engine);
    let (reopened, _state) = open(dir.path());
    assert_eq!(count(&reopened), 5, "post-marker crash lost the delete");

    // A second restart must not resurrect or double-apply it.
    drop(_state);
    drop(reopened);
    let (again, _state) = open(dir.path());
    assert_eq!(
        count(&again),
        5,
        "replay of a committed delete is not idempotent"
    );
}
