//! Adversarial review of the variable-length numeric tier (task N6).
//!
//! Every disk path that copies, rewrites or truncates a column file must
//! handle BOTH files of a variable numeric `(offsets, ~var blob)` pair.
//! These tests try to lose the blob through snapshot transfer and through
//! an ALTER of an unrelated column, and check that the values survive.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn var_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("select") {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

const WIDE: &str = "1234567890123456789012345678901234567890.01";

fn seed_var_table(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, v NUMERIC, note LONG)",
    );
    ok(
        engine,
        &format!(
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 1.5, 10), \
             ('2026-12-11 10:01:00', NULL, 20), \
             ('2026-12-11 10:02:00', '{WIDE}', 30)"
        ),
    );
}

fn repl_engine(root: &Path, node: &str, role: Role) -> (Arc<Engine>, Arc<ReplState>) {
    std::fs::create_dir_all(root).expect("root dir");
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(role);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
}

/// A replication snapshot is a truncated whole-tree copy: the offsets
/// file needs `rows + 1` entries, not `rows × width`, and its `~var`
/// companion must be copied and truncated to `offsets[rows]`. Losing the
/// blob (or one offsets entry) loses every variable numeric value.
#[test]
fn snapshot_transfer_preserves_numeric_var_pair() {
    let base = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(&base.path().join("leader"), "lead", Role::Leader);
    seed_var_table(&leader);
    let expected = var_rows(&leader, "SELECT v FROM t ORDER BY ts");

    let snap_dir = base.path().join("snapshot");
    let manifest =
        create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot of a numeric-var table");

    // The snapshot tree itself must be readable and hold all values.
    let snap = Engine::open(&snap_dir).expect("open snapshot tree");
    assert_eq!(
        var_rows(&snap, "SELECT v FROM t ORDER BY ts"),
        expected,
        "snapshot tree lost the numeric-var blob"
    );
    // Round 4 (#514): install takes an exclusive directory lock on
    // the incoming tree; drop the oracle engine holding it first.
    drop(snap);

    // A follower bootstrapped from the same snapshot must agree.
    let (follower, fstate) = repl_engine(&base.path().join("follower"), "follow", Role::Replica);
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false)
        .expect("install snapshot with numeric-var pair");
    assert_eq!(
        var_rows(&follower, "SELECT v FROM t ORDER BY ts"),
        expected,
        "installed follower lost the numeric-var blob"
    );
}

/// ALTER of an unrelated column rebuilds partition generations. A
/// `Link` action for the variable column must carry its blob file too,
/// and row counting must use the offsets entry count, not a fixed width.
#[test]
fn alter_unrelated_column_preserves_numeric_var_pair() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    seed_var_table(&engine);
    let expected = var_rows(&engine, "SELECT v FROM t ORDER BY ts");

    ok(&engine, "ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 2.5");
    assert_eq!(
        var_rows(&engine, "SELECT v FROM t ORDER BY ts"),
        expected,
        "ADD COLUMN lost the numeric-var blob"
    );

    ok(&engine, "ALTER TABLE t RENAME COLUMN note TO remark");
    assert_eq!(
        var_rows(&engine, "SELECT v FROM t ORDER BY ts"),
        expected,
        "RENAME COLUMN lost the numeric-var blob"
    );

    ok(&engine, "ALTER TABLE t DROP COLUMN extra");
    assert_eq!(
        var_rows(&engine, "SELECT v FROM t ORDER BY ts"),
        expected,
        "DROP COLUMN lost the numeric-var blob"
    );
}

/// A typed retype of an unrelated column must also leave the pair intact.
#[test]
fn alter_retype_unrelated_column_preserves_numeric_var_pair() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    seed_var_table(&engine);
    let expected = var_rows(&engine, "SELECT v FROM t ORDER BY ts");

    ok(&engine, "ALTER TABLE t ALTER COLUMN note TYPE DOUBLE");
    assert_eq!(
        var_rows(&engine, "SELECT v FROM t ORDER BY ts"),
        expected,
        "retype lost the numeric-var blob"
    );

    // Rows appended after the ALTER still use the pair.
    ok(
        &engine,
        &format!("INSERT INTO t VALUES ('2026-12-11 10:03:00', '{WIDE}', 40)"),
    );
    assert_eq!(
        var_rows(&engine, "SELECT v FROM t ORDER BY ts"),
        vec![
            vec![Some("1.5".into())],
            vec![None],
            vec![Some(WIDE.into())],
            vec![Some(WIDE.into())],
        ]
    );
}

/// The in-memory backend has no file pair, but it must still accept
/// unconstrained numeric values through the same statement paths.
#[test]
fn in_memory_var_column_accepts_inserts() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, v NUMERIC)");
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.5), \
         ('2026-12-11 10:01:00', NULL), \
         ('2026-12-11 10:02:00', '1234567890123456789012345678901234567890.01')",
    );
    assert_eq!(
        var_rows(&engine, "SELECT v FROM t ORDER BY ts"),
        vec![
            vec![Some("1.5".into())],
            vec![None],
            vec![Some(WIDE.into())],
        ]
    );
}

/// ENOSPC on either half of the pair must roll BOTH files back to the
/// pre-batch length. The fault hook now reaches the blob and the
/// offsets writes of the variable tier, so both write orders are
/// exercised (blob first, then offsets).
#[cfg(feature = "fault-inject")]
#[test]
fn diskfull_on_either_var_file_rolls_back_the_pair() {
    use esuyo_tsdb::{set_column_write_fault, Error};

    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, v NUMERIC)");
    ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.5)");
    let seed = var_rows(&engine, "SELECT v FROM t ORDER BY ts");

    // 1 successful write = ts; the next (blob) write fails.
    // 2 successful writes = ts + blob; the offsets write fails.
    let mut baseline = seed;
    for fault_at in [1i64, 2] {
        set_column_write_fault(fault_at);
        let err = engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:01:00', 2.5)")
            .expect_err("injected ENOSPC must fail INSERT");
        set_column_write_fault(-1);
        assert!(
            matches!(&err, Error::Io(io) if io.kind() == std::io::ErrorKind::StorageFull),
            "fault at write {fault_at} gave {err:?}"
        );
        assert_eq!(
            var_rows(&engine, "SELECT v FROM t ORDER BY ts"),
            baseline,
            "fault at write {fault_at} left a partial pair visible"
        );
        // A retry after the fault clears must write the whole pair.
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:01:00', 2.5)");
        baseline = var_rows(&engine, "SELECT v FROM t ORDER BY ts");
    }
    assert_eq!(&var_rows(&engine, "SELECT v FROM t ORDER BY ts"), &baseline);
    drop(engine);
    let reopened = Engine::open(dir.path()).expect("reopen");
    assert_eq!(var_rows(&reopened, "SELECT v FROM t ORDER BY ts"), baseline);
}

/// Reopening after the ALTER must produce the same bytes: a missing blob
/// is not a lazy-open problem, it is permanent data loss.
#[test]
fn numeric_var_pair_survives_reopen_after_alter() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open disk engine");
        seed_var_table(&engine);
        ok(&engine, "ALTER TABLE t ADD COLUMN extra LONG DEFAULT 7");
    }
    let engine = Engine::open(dir.path()).expect("reopen disk engine");
    assert_eq!(
        var_rows(&engine, "SELECT v FROM t ORDER BY ts"),
        vec![
            vec![Some("1.5".into())],
            vec![None],
            vec![Some(WIDE.into())],
        ]
    );
}
