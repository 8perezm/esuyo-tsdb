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

/// Auto-seal builds in the background; join the worker before asserting.
/// Asserts the join actually happened: a lost/duplicated trigger that
/// never scheduled a job must fail here, not slip past as a direct
/// `sealed()` false negative in a later check.
fn wait_seal(root: &Path, date: &str) {
    let d = esuyo_tsdb::Date::parse(date).expect("date");
    let part = root.join(date).join("t");
    assert!(
        esuyo_tsdb::bg_seal::wait_for_seal(&part, d, std::time::Duration::from_secs(10)),
        "background seal for {date} never settled (trigger lost?)"
    );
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
        wait_seal(root, "2026.12.10");
        assert!(sealed(root, "2026.12.10"), "replicated={replicated}");
        assert!(!sealed(root, "2026.12.11"), "replicated={replicated}");
        // Two new days in one statement.
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-12 10:00:00', 'B'), \
                 ('2026-12-12 10:00:01', 'A'), ('2026-12-13 10:00:00', 'A')",
            )
            .expect("two days");
        wait_seal(root, "2026.12.11");
        assert!(sealed(root, "2026.12.11"), "replicated={replicated}");
        assert!(!sealed(root, "2026.12.13"), "replicated={replicated}");
        // The earlier day of a multi-date statement seals within the
        // same statement in both modes: replicated nodes log a
        // post-append seal round for partitions the batch itself
        // created, instead of waiting for the next statement's
        // preflight.
        wait_seal(root, "2026.12.12");
        assert!(sealed(root, "2026.12.12"), "replicated={replicated}");
        engine.execute(&day(14)).expect("next day");
        wait_seal(root, "2026.12.13");
        assert!(sealed(root, "2026.12.12"), "replicated={replicated}");
        assert!(sealed(root, "2026.12.13"), "replicated={replicated}");
    }
}
