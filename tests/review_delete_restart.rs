//! A DELETE must not be acknowledged on a rename that could be lost.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    set_sync_dir_fault, Database, Engine, EngineOptions, QueryResult, ReplConfig, ReplState, Value,
};

fn open(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match Database::lock_data_dir(root) {
            Ok(guard) => {
                drop(guard);
                break;
            }
            Err(e) => assert!(Instant::now() < deadline, "data dir stayed locked: {e}"),
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: "leader".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = match Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    ) {
        Ok(engine) => engine,
        Err(e) => panic!("restart failed to open the data directory: {e}"),
    };
    (Arc::new(engine), state)
}

fn px_values(engine: &Engine) -> Vec<f64> {
    match engine
        .execute("SELECT px FROM t ORDER BY ts")
        .expect("select px")
    {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .map(|r| match &r[0] {
                Value::Float(v) => *v,
                other => panic!("px is not a float: {other:?}"),
            })
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

/// A DELETE whose directory sync fails must not report success, since
/// recovery or a checkpoint would then rely on a rename that can be
/// lost. Whatever it leaves behind, the server restarts and a later
/// DELETE sticks.
#[test]
fn delete_with_failing_directory_sync_is_not_reported_as_done() {
    for replicated in [true, false] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let reopen = || {
            if replicated {
                let (engine, state) = open(&root);
                (engine, Some(state))
            } else {
                (Arc::new(Engine::open(&root).expect("open")), None)
            }
        };
        let (engine, state) = reopen();
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 10.0), \
                 ('2026-12-11 10:00:01', 20.0), ('2026-12-11 10:00:02', 30.0)",
            )
            .expect("insert");

        set_sync_dir_fault(true);
        let failed = engine.execute("DELETE FROM t WHERE px = 10.0");
        set_sync_dir_fault(false);
        assert!(failed.is_err(), "replicated={replicated}: {failed:?}");

        drop(state);
        drop(engine);
        let (engine, state) = reopen();
        engine
            .execute("DELETE FROM t WHERE px = 10.0")
            .expect("delete after restart");
        assert_eq!(px_values(&engine), vec![20.0, 30.0]);
        drop(state);
        drop(engine);
        let (engine, _state) = reopen();
        assert_eq!(px_values(&engine), vec![20.0, 30.0]);
    }
}
