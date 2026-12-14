//! A crashed UPDATE is all-or-nothing (UPDATE design §6): before the
//! commit marker nothing changes; after it, startup recovery (standalone
//! journal) or WAL replay (replicated) completes the whole statement.
//! Fault points mirror `DELETE_FAULT_*` one-for-one.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    set_update_fault, update_fault_checkpoint_disarm, Database, Engine, EngineOptions, QueryResult,
    ReplConfig, ReplState, UPDATE_FAULT_AFTER_FLIPS, UPDATE_FAULT_AFTER_JOURNAL,
    UPDATE_FAULT_AFTER_LOG, UPDATE_FAULT_AFTER_PUBLISH, UPDATE_FAULT_AFTER_STAGING,
    UPDATE_FAULT_BEFORE_APPLY_PUBLISH, UPDATE_FAULT_BEFORE_JOURNAL_FSYNC, UPDATE_FAULT_BEFORE_LOG,
    UPDATE_FAULT_BETWEEN_FLIPS,
};

// The fault hook is process-global: serialise the sub-cases.
static FAULT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

const SEED: &str = "INSERT INTO t VALUES \
    ('2026-12-11 10:00:00', 'A', 1), ('2026-12-11 11:00:00', 'B', 2), \
    ('2026-12-12 10:00:00', 'A', 3), ('2026-12-12 11:00:00', 'B', 4)";

fn values(e: &Engine) -> Vec<String> {
    match e.execute("SELECT n FROM t ORDER BY ts").expect("select") {
        QueryResult::Rows(rs) => rs
            .to_text_rows()
            .into_iter()
            .map(|r| r[0].clone().unwrap_or_else(|| "NULL".into()))
            .collect(),
        other => panic!("unexpected {other:?}"),
    }
}

fn seed_standalone(e: &Engine) {
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .expect("create");
    e.execute(SEED).expect("insert");
}

#[test]
fn standalone_crash_points_are_all_or_nothing() {
    let _guard = FAULT_LOCK.lock().expect("fault lock");
    // (point, expect_new_values)
    let cases: &[(u32, bool)] = &[
        (UPDATE_FAULT_AFTER_STAGING, false),
        (UPDATE_FAULT_BEFORE_JOURNAL_FSYNC, false),
        (UPDATE_FAULT_AFTER_JOURNAL, true),
        (UPDATE_FAULT_BETWEEN_FLIPS, true),
        (UPDATE_FAULT_AFTER_FLIPS, true),
        (UPDATE_FAULT_AFTER_PUBLISH, true),
    ];
    for &(point, expect_new) in cases {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let e = Engine::open(dir.path()).expect("open");
            seed_standalone(&e);
            set_update_fault(point);
            assert!(
                e.execute("UPDATE t SET n = n + 1000").is_err(),
                "fault {point} must abort the statement"
            );
            update_fault_checkpoint_disarm();
        }
        let e = Engine::open(dir.path()).expect("reopen");
        let got = values(&e);
        if expect_new {
            assert_eq!(
                got,
                vec!["1001", "1002", "1003", "1004"],
                "post-marker fault {point} must roll the whole UPDATE forward on reopen"
            );
        } else {
            assert_eq!(
                got,
                vec!["1", "2", "3", "4"],
                "pre-marker fault {point} must leave every row unchanged"
            );
        }
        // Idempotent: a second restart changes nothing further.
        drop(e);
        let e = Engine::open(dir.path()).expect("second reopen");
        assert_eq!(values(&e), got, "fault {point}: replay is not idempotent");
    }
}

fn open_replicated(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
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

#[test]
fn replicated_crash_points_are_all_or_nothing() {
    let _guard = FAULT_LOCK.lock().expect("fault lock");
    let cases: &[(u32, bool)] = &[
        (UPDATE_FAULT_BEFORE_LOG, false),
        (UPDATE_FAULT_AFTER_LOG, true),
        (UPDATE_FAULT_BEFORE_APPLY_PUBLISH, true),
    ];
    for &(point, expect_new) in cases {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let (e, _state) = open_replicated(dir.path());
            seed_standalone(&e);
            set_update_fault(point);
            assert!(
                e.execute("UPDATE t SET n = n + 1000 WHERE sym = 'A'")
                    .is_err(),
                "fault {point} must abort the statement"
            );
            update_fault_checkpoint_disarm();
        }
        let (e, _state) = open_replicated(dir.path());
        let got = values(&e);
        if expect_new {
            assert_eq!(
                got,
                vec!["1001", "2", "1003", "4"],
                "post-marker fault {point} must replay the whole UPDATE"
            );
        } else {
            assert_eq!(
                got,
                vec!["1", "2", "3", "4"],
                "pre-marker fault {point} must leave every row unchanged"
            );
        }
        drop(_state);
        drop(e);
        let (e, _state) = open_replicated(dir.path());
        assert_eq!(values(&e), got, "fault {point}: WAL replay not idempotent");
    }
}
