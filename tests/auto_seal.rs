//! A CLUSTER BY table seals its older partitions when a newer day
//! receives rows, whichever way the statement is committed.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, ReplConfig, ReplState};

fn open(root: &Path, replicated: bool) -> Engine {
    if !replicated {
        return Engine::open(root).expect("open");
    }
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
    Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open")
}

/// Sealing publishes a new generation, named by `CURRENT`.
fn sealed(root: &Path, date: &str) -> bool {
    root.join(date).join("t").join("CURRENT").exists()
}

#[test]
fn a_newer_day_seals_the_older_ones() {
    for replicated in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let engine = open(root, replicated);
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL) CLUSTER BY (sym)")
            .expect("create");
        let day = |d: u32| {
            format!(
                "INSERT INTO t VALUES ('2026-12-{d} 10:00:00', 'A'), \
                 ('2026-12-{d} 10:00:01', 'B'), ('2026-12-{d} 10:00:02', 'A')"
            )
        };
        engine.execute(&day(10)).expect("first day");
        assert!(!sealed(root, "2026.12.10"), "replicated={replicated}");
        engine.execute(&day(11)).expect("second day");
        assert!(sealed(root, "2026.12.10"), "replicated={replicated}");
        assert!(!sealed(root, "2026.12.11"), "replicated={replicated}");
        // Two new days in one statement.
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-12 10:00:00', 'B'), \
                 ('2026-12-12 10:00:01', 'A'), ('2026-12-13 10:00:00', 'A')",
            )
            .expect("two days");
        assert!(sealed(root, "2026.12.11"), "replicated={replicated}");
        assert!(!sealed(root, "2026.12.13"), "replicated={replicated}");
        // A replicated node logs its seals ahead of the statement that
        // rolls the date, so the earlier day of that one comes now.
        assert_eq!(sealed(root, "2026.12.12"), !replicated);
        engine.execute(&day(14)).expect("next day");
        assert!(sealed(root, "2026.12.12"), "replicated={replicated}");
        assert!(sealed(root, "2026.12.13"), "replicated={replicated}");
    }
}
