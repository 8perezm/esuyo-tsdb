//! `SEAL TABLE` must report the same `rows_affected` on every execution
//! path: standalone (in-memory, no WAL) and replicated (manual WAL).
//! The number is the count of partitions sealed, not the count of rows
//! rewritten — these differ whenever a partition holds more than one row,
//! or when `FOR DATE` targets a partition with no rows at all.

#![cfg(feature = "server")]

use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

/// Replicated engine over manual WAL (copied from `tests/delete_replication.rs`).
fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ack_mode: esuyo_tsdb::AckMode::Local,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(role);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("engine");
    (Arc::new(engine), state)
}

const CREATE: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL) CLUSTER BY (sym)";

fn exec_ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql} failed: {e}"));
}

/// Execute a `SEAL TABLE` statement and return its `rows_affected`.
fn seal_rows(engine: &Engine, sql: &str) -> u64 {
    match engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql} failed: {e}"))
    {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "SEAL TABLE", "statement {sql:?}");
            rows_affected
        }
        other => panic!("expected SEAL TABLE command for {sql:?}, got {other:?}"),
    }
}

/// Seed two fresh engines identically, run the same `SEAL` on each, and
/// assert both report the same count (and the expected partition count).
fn compare(inserts: &[&str], seal_sql: &str, expected: u64) {
    // Standalone path: in-memory engine has no replication, so this goes
    // through `execute_seal`.
    let mem = Engine::in_memory();
    exec_ok(&mem, CREATE);
    for sql in inserts {
        exec_ok(&mem, sql);
    }
    let standalone = seal_rows(&mem, seal_sql);

    // Replicated path: manual WAL, so this goes through `repl_seal`.
    let dir = tempfile::tempdir().expect("tempdir");
    let (repl, _state) = repl_engine(dir.path(), Role::Leader, "leader");
    exec_ok(&repl, CREATE);
    for sql in inserts {
        exec_ok(&repl, sql);
    }
    let replicated = seal_rows(&repl, seal_sql);

    assert_eq!(
        standalone, replicated,
        "standalone and replicated paths disagree for {seal_sql:?}"
    );
    assert_eq!(
        standalone, expected,
        "{seal_sql:?} must report partitions sealed, not rows"
    );
}

#[test]
fn seal_all_reports_partitions_not_rows() {
    // Three rows across two dates: partitions = 2, rows = 3.
    compare(
        &[
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A')",
            "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'B')",
            "INSERT INTO t VALUES ('2026-12-12 10:00:00', 'C')",
        ],
        "SEAL TABLE t",
        2,
    );
}

#[test]
fn seal_for_date_with_rows_reports_one_partition() {
    // Two rows on one date: partitions = 1, rows = 2.
    compare(
        &[
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A')",
            "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'B')",
        ],
        "SEAL TABLE t FOR DATE '2026-12-11'",
        1,
    );
}

#[test]
fn seal_for_date_without_rows_agrees_on_both_paths() {
    // A partition without rows is not counted.
    compare(
        &["INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A')"],
        "SEAL TABLE t FOR DATE '2026-12-13'",
        0,
    );
}

#[test]
fn seal_empty_table_reports_zero_on_both_paths() {
    // The empty epoch partition materialised at CREATE is excluded by
    // `seal_dates`, so an unqualified seal of an empty table reports 0.
    compare(&[], "SEAL TABLE t", 0);
}
