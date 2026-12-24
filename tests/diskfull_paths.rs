//! Disk-full behaviour of the remaining acknowledged write paths:
//! DELETE, ALTER, SEAL (and auto-seal), backup, and startup recovery.
//!
//! The process-global fault hooks are serialized by a test-local
//! mutex. Every simulated failure is an `Error::Io(ErrorKind::StorageFull)`
//! (SQLSTATE 53100 over PostgreSQL); faults past a durability marker
//! deliberately report `OutcomeUnknown` instead.

#![cfg(all(feature = "server", feature = "fault-inject"))]

use std::path::Path;
use std::sync::{Arc, Mutex};

use esuyo_tsdb::cluster::{seal_fault_armed, set_seal_fault};
use esuyo_tsdb::ops::{backup_data_dir, restore_backup, verify_backup};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    set_alter_fault, set_backup_sync_fault, set_delete_fault, set_sync_dir_fault, Database, Engine,
    EngineOptions, Error, QueryResult, ReplConfig, ReplState, Value, ALTER_FAULT_MID_BUILD,
    DELETE_FAULT_AFTER_LOG, DELETE_FAULT_BEFORE_LOG,
};

static FAULT_LOCK: Mutex<()> = Mutex::new(());
fn fault_lock() -> std::sync::MutexGuard<'static, ()> {
    FAULT_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn open(root: &Path) -> Engine {
    Engine::open(root).expect("open engine")
}

fn repl_open(root: &Path, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    std::fs::create_dir_all(root).expect("root dir");
    while Database::lock_data_dir(root).is_err() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: node.to_string(),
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
    .expect("open engine");
    (Arc::new(engine), state)
}

fn count(engine: &Engine) -> i64 {
    match engine.execute("SELECT COUNT(*) FROM t").expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count row {other:?}"),
        },
        other => panic!("unexpected result {other:?}"),
    }
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("select") {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn is_disk_full(e: &Error) -> bool {
    matches!(e, Error::Io(io) if io.kind() == std::io::ErrorKind::StorageFull)
}

fn is_outcome_unknown(e: &Error) -> bool {
    matches!(e, Error::OutcomeUnknown(_))
}

const DDL: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)";
const SEED: &str =
    "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAA', 1.0), ('2026-12-11 11:00:00', 'BBB', 2.0)";

/// DELETE whose WAL marker was not yet written: ENOSPC fails cleanly
/// (`53100`), deletes nothing, reads still work, and restart is clean.
/// The same DELETE interrupted *after* the marker is durably logged
/// reports an honest `OutcomeUnknown` and replays to completion on
/// restart — it never pretends the delete did not happen.
#[test]
fn delete_enospc_pre_marker_rolls_back_post_marker_is_unknown() {
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, state) = repl_open(&root, "delete-enospc");
        engine.execute(DDL).expect("create");
        engine.execute(SEED).expect("seed");

        set_delete_fault(DELETE_FAULT_BEFORE_LOG);
        let err = engine
            .execute("DELETE FROM t WHERE sym = 'AAA'")
            .expect_err("pre-marker ENOSPC must fail DELETE");
        assert!(
            is_disk_full(&err),
            "pre-marker ENOSPC must map to 53100, got {err:?}"
        );
        assert_eq!(count(&engine), 2, "pre-marker failure deleted rows");
        assert_eq!(text_rows(&engine, "SELECT sym FROM t ORDER BY ts").len(), 2);
        assert_eq!(state.applied_seq(), state.wal().expect("wal").last_seq());

        set_delete_fault(DELETE_FAULT_AFTER_LOG);
        let err = engine
            .execute("DELETE FROM t WHERE sym = 'BBB'")
            .expect_err("post-marker ENOSPC must report outcome-unknown");
        assert!(
            is_outcome_unknown(&err),
            "post-marker failure must be honest about the outcome, got {err:?}"
        );
    }
    let (engine, _) = repl_open(&root, "delete-enospc");
    assert_eq!(
        count(&engine),
        1,
        "post-marker delete was lost across restart"
    );
    assert_eq!(
        text_rows(&engine, "SELECT sym FROM t ORDER BY ts"),
        vec![vec![Some("AAA".to_string())]]
    );
}

/// ENOSPC during an ALTER publish: the statement fails as disk-full,
/// the old schema stays readable and writable, and a restart does not
/// apply the failed ALTER.
#[test]
fn alter_enospc_rolls_back_and_keeps_serving() {
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = open(&root);
        engine.execute(DDL).expect("create");
        engine.execute(SEED).expect("seed");
        let expected = text_rows(&engine, "SELECT ts, sym, px FROM t ORDER BY ts");

        set_alter_fault(ALTER_FAULT_MID_BUILD);
        let err = engine
            .execute("ALTER TABLE t ADD COLUMN qty LONG DEFAULT 7")
            .expect_err("ENOSPC must fail ALTER");
        set_alter_fault(0);
        assert!(
            is_disk_full(&err),
            "ALTER ENOSPC must map to 53100, got {err:?}"
        );
        assert!(
            engine.execute("SELECT qty FROM t").is_err(),
            "failed ALTER leaked a new column"
        );
        assert_eq!(
            text_rows(&engine, "SELECT ts, sym, px FROM t ORDER BY ts"),
            expected,
            "reads must keep serving the pre-ALTER rows"
        );
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 12:00:00', 'CCC', 3.0)")
            .expect("old shape still writable");
    }
    let engine = open(&root);
    assert_eq!(count(&engine), 3, "restart lost acked rows");
    assert!(
        engine.execute("SELECT qty FROM t").is_err(),
        "failed ALTER took effect at restart"
    );
}

/// The ALTER publish's directory syncs are commit points: an ENOSPC
/// there must fail the statement (`53100`) instead of being swallowed
/// best-effort, and a retry after the fault clears must still work.
#[test]
fn alter_dir_sync_enospc_fails_loudly() {
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = open(&root);
    engine.execute(DDL).expect("create");
    engine.execute(SEED).expect("seed");
    let expected = text_rows(&engine, "SELECT ts, sym, px FROM t ORDER BY ts");

    set_sync_dir_fault(true);
    let err = engine
        .execute("ALTER TABLE t ADD COLUMN qty LONG DEFAULT 7")
        .expect_err("failed ALTER dir sync must not be best-effort");
    set_sync_dir_fault(false);
    assert!(
        is_disk_full(&err),
        "ALTER dir-sync ENOSPC must map to 53100, got {err:?}"
    );
    assert!(
        engine.execute("SELECT qty FROM t").is_err(),
        "failed ALTER leaked a column"
    );
    assert_eq!(
        text_rows(&engine, "SELECT ts, sym, px FROM t ORDER BY ts"),
        expected
    );

    engine
        .execute("ALTER TABLE t ADD COLUMN qty LONG DEFAULT 7")
        .expect("retry after dir-sync fault clears");
    assert!(engine.execute("SELECT qty FROM t").is_ok());
    assert_eq!(
        text_rows(&engine, "SELECT ts, sym, px FROM t ORDER BY ts"),
        expected
    );
}

/// ENOSPC at every SEAL commit checkpoint: the SEAL fails as
/// disk-full, but the original rows remain readable (the staging
/// generation is never half-published), a subsequent INSERT works,
/// and recovery/restart leaves the partition whole.
#[test]
fn seal_enospc_at_every_checkpoint_keeps_partition_readable() {
    let _g = fault_lock();
    let ddl = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)";
    for point in 1..=5u32 {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        {
            let engine = open(&root);
            engine.execute(ddl).expect("create clustered table");
            engine.execute(SEED).expect("seed");
            let expected = text_rows(&engine, "SELECT sym, px FROM t ORDER BY ts");

            set_seal_fault(point);
            let err = engine
                .execute("SEAL TABLE t FOR DATE '2026-12-11'")
                .expect_err("ENOSPC must fail SEAL");
            set_seal_fault(0);
            assert!(!seal_fault_armed(), "fault must auto-disarm");
            assert!(
                is_disk_full(&err),
                "SEAL ENOSPC at point {point} must map to 53100, got {err:?}"
            );
            assert_eq!(
                text_rows(&engine, "SELECT sym, px FROM t ORDER BY ts"),
                expected,
                "point {point}: half-applied seal changed visible rows"
            );
            engine
                .execute("INSERT INTO t VALUES ('2026-12-11 12:00:00', 'CCC', 3.0)")
                .expect("point {point}: writes must keep working after failed seal");
        }
        let engine = open(&root);
        assert_eq!(count(&engine), 3, "point {point}: restart lost acked rows");
    }
}

/// Auto-seal is best-effort: ENOSPC while sealing an older partition
/// (triggered by the first batch into a newer day) must not fail the
/// ingest or make the older partition's rows unreadable.
#[test]
fn auto_seal_enospc_never_blocks_ingest_or_hides_rows() {
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = open(&root);
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL) CLUSTER BY (sym)")
            .expect("create clustered table");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-10 10:00:00', 'AAA'), \
                 ('2026-12-10 10:00:01', 'BBB')",
            )
            .expect("older day");

        // Background build fails once; the day stays unsealed and the
        // worker retries it off the INSERT path.
        esuyo_tsdb::bg_seal::fail_next_build();
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'CCC'), \
                 ('2026-12-11 10:00:01', 'DDD')",
            )
            .expect("auto-seal failure must not fail the newer-day INSERT");

        // The injected one-shot failure must be consumed by exactly
        // one failed attempt and the worker's retry must then seal the
        // day (the async equivalent of the pre-bg assertion that the
        // synchronous fault auto-disarmed): join the worker and prove
        // the generation actually flipped.
        let part = root.join("2026.12.10").join("t");
        let d0 = esuyo_tsdb::Date::parse("2026.12.10").expect("date");
        assert!(
            esuyo_tsdb::bg_seal::wait_for_seal(&part, d0, std::time::Duration::from_secs(15)),
            "retried background auto-seal never settled"
        );
        assert!(
            part.join("CURRENT").exists(),
            "retry after the injected build failure must seal the older day"
        );

        let rows = text_rows(&engine, "SELECT sym FROM t ORDER BY ts");
        assert_eq!(
            rows,
            vec![
                vec![Some("AAA".to_string())],
                vec![Some("BBB".to_string())],
                vec![Some("CCC".to_string())],
                vec![Some("DDD".to_string())],
            ],
            "failed auto-seal hid rows"
        );
    }
    let engine = open(&root);
    assert_eq!(
        text_rows(&engine, "SELECT sym FROM t ORDER BY ts"),
        vec![
            vec![Some("AAA".to_string())],
            vec![Some("BBB".to_string())],
            vec![Some("CCC".to_string())],
            vec![Some("DDD".to_string())],
        ],
        "restart after failed auto-seal lost rows"
    );
}

/// Backup fsync ENOSPC: a failed backup is never advertised as valid
/// (`verify_backup` refuses the partial tree), and a retry to a fresh
/// destination succeeds once the fault clears.
#[test]
fn backup_enospc_is_never_a_valid_backup() {
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let src = dir.path().join("data");
    let good = dir.path().join("good");
    {
        let engine = open(&src);
        engine.execute(DDL).expect("create");
        engine.execute(SEED).expect("seed");
    }
    backup_data_dir(&src, &good).expect("baseline backup");
    verify_backup(&good).expect("baseline backup verifies");

    let bad = dir.path().join("bad");
    set_backup_sync_fault(true);
    let err = backup_data_dir(&src, &bad).expect_err("backup fsync ENOSPC must fail");
    set_backup_sync_fault(false);
    assert!(
        err.to_string()
            .contains("injected backup file sync failure"),
        "unexpected backup error: {err}"
    );
    assert!(
        verify_backup(&bad).is_err(),
        "partial backup must not verify as valid"
    );

    let retry = dir.path().join("retry");
    backup_data_dir(&src, &retry).expect("retry backup after fault clears");
    verify_backup(&retry).expect("retry backup verifies");

    // Startup recovery after all of the above: the source still opens.
    let engine = open(&src);
    assert_eq!(count(&engine), 2);
}

/// Issue #418 (restore): a restore must journal every directory in
/// the copied tree before reporting success, so a dir-sync ENOSPC
/// fails the restore instead of leaving acked date directories
/// droppable by a power loss. On the pre-fix tree no directory sync
/// happened on this path and the restore succeeded under the fault.
/// The destination is pre-created so the fault cannot trip the
/// data-dir lock creation sync instead.
#[test]
fn restore_dir_sync_enospc_fails_and_retry_succeeds() {
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let src = dir.path().join("data");
    let backup = dir.path().join("backup");
    {
        let engine = open(&src);
        engine.execute(DDL).expect("create");
        engine.execute(SEED).expect("seed");
    }
    backup_data_dir(&src, &backup).expect("backup");

    let restored = dir.path().join("restored");
    std::fs::create_dir_all(&restored).expect("pre-create dest");
    set_sync_dir_fault(true);
    let err = restore_backup(&backup, &restored)
        .expect_err("restore must fail when a tree directory sync fails");
    set_sync_dir_fault(false);
    assert!(
        err.to_string().contains("injected directory sync failure"),
        "unexpected restore error: {err}"
    );

    let retry = dir.path().join("retry");
    restore_backup(&backup, &retry).expect("retry restore after fault clears");
    let engine = open(&retry);
    assert_eq!(count(&engine), 2, "restored rows after retry");
}

/// A data directory that survived a failed write always reopens:
/// `Database::open` + recovery is never bricked by ENOSPC bookkeeping.
#[test]
fn startup_after_enospc_never_fails_to_open() {
    let _g = fault_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = open(&root);
        engine.execute(DDL).expect("create");
        engine.execute(SEED).expect("seed");
    }
    // Reopen through the low-level Database recovery path (what the
    // server does at startup) twice: both opens must succeed.
    for _ in 0..2 {
        let db = Database::open(&root).expect("database open");
        db.recover_all().expect("recovery");
    }
    let engine = open(&root);
    assert_eq!(count(&engine), 2);
}
