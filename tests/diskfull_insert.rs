//! Disk-full behaviour of the INSERT write path and its commit points.
//!
//! Simulated ENOSPC uses the test-only fault hooks, which return an
//! `Error::Io(ErrorKind::StorageFull)`. The PostgreSQL layer maps that to
//! SQLSTATE `53100` (`disk_full`). Each test asserts the four required
//! properties: no half-applied rows become visible, reads keep working,
//! a retry succeeds once the fault clears, and a restart keeps exactly
//! the rows that were acknowledged.

#![cfg(all(feature = "server", feature = "fault-inject"))]

use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    set_column_write_fault, set_symbol_flush_fault, set_sync_dir_fault, Database, Engine,
    EngineOptions, Error, QueryResult, RecordKind, ReplConfig, ReplState, Value, Wal, WalConfig,
    WalSync,
};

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

fn syms(engine: &Engine) -> Vec<String> {
    match engine
        .execute("SELECT sym FROM t ORDER BY ts")
        .expect("select")
    {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .map(|r| match &r[0] {
                Value::Text(s) => s.clone(),
                other => panic!("unexpected sym value {other:?}"),
            })
            .collect(),
        other => panic!("unexpected result {other:?}"),
    }
}

fn is_disk_full(e: &Error) -> bool {
    matches!(e, Error::Io(io) if io.kind() == std::io::ErrorKind::StorageFull)
}

const TWO_ROWS: &str = "INSERT INTO t VALUES \
    ('2026-12-11 11:00:00', 'MSFT', 2.0), \
    ('2026-12-11 12:00:00', 'NVDA', 3.0)";

/// ENOSPC in the middle of a single INSERT batch (the 2nd of 3 columns):
/// the statement fails as disk-full, the first column's bytes are
/// truncated back, no rows are visible, SELECT still serves the prior
/// ack, the identical INSERT succeeds once the fault clears, and a
/// restart keeps exactly the retried rows.
#[test]
fn insert_mid_batch_enospc_rolls_back_and_retries() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = open(&root);
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0)")
            .expect("seed row");

        // Three columns: allow the timestamp column then fail the
        // symbol column of THIS batch (the first two writes belong to
        // the seed INSERT which already succeeded).
        set_column_write_fault(1);
        let err = engine
            .execute(TWO_ROWS)
            .expect_err("ENOSPC must fail INSERT");
        set_column_write_fault(-1);
        assert!(
            is_disk_full(&err),
            "simulated ENOSPC must be ErrorKind::StorageFull (SQLSTATE 53100), got {err:?}"
        );
        assert!(
            err.to_string().contains("injected column write failure"),
            "unexpected error: {err}"
        );
        assert_eq!(count(&engine), 1, "partial batch became visible");
        assert_eq!(
            syms(&engine),
            vec!["AAPL"],
            "reads must keep serving acked rows"
        );

        engine.execute(TWO_ROWS).expect("retry after fault clears");
        assert_eq!(count(&engine), 3);
        assert_eq!(syms(&engine), vec!["AAPL", "MSFT", "NVDA"]);
    }
    let engine = open(&root);
    assert_eq!(count(&engine), 3, "restart must keep only acked rows");
    assert_eq!(syms(&engine), vec!["AAPL", "MSFT", "NVDA"]);
}

/// ENOSPC while flushing the symbol dictionary (which is fsynced
/// before column bytes that reference newly interned indexes): the
/// INSERT fails as disk-full, no row is visible, and the retry writes
/// the buffered symbol exactly once.
#[test]
fn symbol_dictionary_flush_enospc_is_clean() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = open(&root);
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0)")
            .expect("seed row");

        let sql = "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'BRAND-NEW-SYMBOL', 2.0)";
        set_symbol_flush_fault(true);
        let err = engine
            .execute(sql)
            .expect_err("symbol flush ENOSPC must fail INSERT");
        set_symbol_flush_fault(false);
        assert!(
            is_disk_full(&err),
            "symbol flush ENOSPC must map to 53100, got {err:?}"
        );
        assert_eq!(
            count(&engine),
            1,
            "row with unfSynced symbol became visible"
        );
        assert_eq!(
            syms(&engine),
            vec!["AAPL"],
            "reads must survive the failure"
        );

        engine
            .execute(sql)
            .expect("retry after symbol fault clears");
        assert_eq!(count(&engine), 2);
        assert_eq!(syms(&engine), vec!["AAPL", "BRAND-NEW-SYMBOL"]);
    }
    let engine = open(&root);
    assert_eq!(count(&engine), 2);
    assert_eq!(syms(&engine), vec!["AAPL", "BRAND-NEW-SYMBOL"]);
}

/// WAL fsync ENOSPC on the replicated leader under group commit: the
/// record was already logged (the pipelined submit indexed it) before
/// the shared fsync wave failed, so the failure is NOT a clean
/// disk-full error — the statement is `OutcomeUnknown` and the node
/// is poisoned until restart. The retained record is never applied
/// or visible in the poisoned process (and a retry there is refused
/// as poisoned before logging, never a clean success), but a restart
/// replays exactly the retained records: restart consistency is
/// "every acknowledged row,
/// plus exactly the logged-but-unacknowledged OutcomeUnknown rows".
#[test]
fn wal_fsync_enospc_after_logging_is_outcome_unknown_and_replays_after_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let sql = "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'MSFT', 2.0)";
    let retained_rows: i64;
    {
        let (engine, state) = repl_open(&root, "wal-enospc");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        let wal = state.wal().expect("wal");
        let before = wal.last_seq();
        wal.set_fault_fsync(true);
        let err = engine
            .execute(sql)
            .expect_err("WAL fsync ENOSPC must fail INSERT");
        wal.set_fault_fsync(false);

        assert!(
            matches!(&err, Error::OutcomeUnknown(m) if m.contains("poisoned")),
            "fsync failure after logging must be OutcomeUnknown + poisoned, got {err:?}"
        );
        assert_eq!(count(&engine), 0, "unapplied retained row became visible");
        assert!(
            state.apply_poison().is_some(),
            "fsync wave failure must poison the node until restart"
        );
        assert!(
            wal.last_seq() > before,
            "the logged-but-unsynced record must be retained, not truncated"
        );

        // Retry in the poisoned process: refused before logging (the
        // poisoned-apply ReadOnlyReplica), never a clean success,
        // never visible.
        let err2 = engine
            .execute(sql)
            .expect_err("poisoned node must not accept the retry cleanly");
        assert!(
            matches!(&err2, Error::OutcomeUnknown(_))
                || matches!(&err2, Error::ReadOnlyReplica(m) if m.contains("poisoned")),
            "retry on a poisoned node must be OutcomeUnknown or a poisoned refusal, got {err2:?}"
        );
        assert_eq!(count(&engine), 0, "poisoned retry became visible");
        retained_rows = (wal.last_seq() - before) as i64;
        assert!(retained_rows >= 1, "at least the first record is retained");
    }
    // Restart: replay applies exactly the retained records — no fewer
    // (the OutcomeUnknown row(s) reconcile), no duplicates beyond the
    // logged copies — and the node is healthy again.
    let (engine, state) = repl_open(&root, "wal-enospc");
    assert_eq!(
        count(&engine),
        retained_rows,
        "restart must replay exactly the retained records"
    );
    assert_eq!(
        syms(&engine),
        vec!["MSFT".to_string(); retained_rows as usize]
    );
    assert_eq!(state.applied_seq(), state.wal().expect("wal").last_seq());
    assert!(state.apply_poison().is_none(), "restart clears the poison");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 12:00:00', 'NVDA', 3.0)")
        .expect("node must accept writes again after restart");
    assert_eq!(count(&engine), retained_rows + 1);
    drop(engine);
    drop(state);
    let (engine, _state) = repl_open(&root, "wal-enospc");
    assert_eq!(
        count(&engine),
        retained_rows + 1,
        "post-restart write survives"
    );
}

/// WAL compaction: ENOSPC on the post-deletion directory sync must
/// surface as disk-full rather than silently reporting the segments
/// purged. The WAL stays readable/appendable and reopens cleanly.
#[test]
fn wal_compact_dir_sync_enospc_fails_and_wal_stays_usable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal_dir = dir.path().join("wal");
    let config = WalConfig {
        segment_bytes: 128, // force rotation after a few frames
        sync: WalSync::None,
    };
    let wal = Wal::open(&wal_dir, config.clone()).expect("open wal");
    for _ in 0..8 {
        wal.append(RecordKind::Noop, 1).expect("append");
    }
    assert!(
        wal.segment_infos().len() >= 2,
        "small segment_bytes should have rotated"
    );
    let last = wal.last_seq();

    set_sync_dir_fault(true);
    let err = wal
        .compact_before(last)
        .expect_err("dir sync ENOSPC must fail compaction");
    set_sync_dir_fault(false);
    assert!(
        is_disk_full(&err),
        "compaction dir-sync ENOSPC must map to 53100, got {err:?}"
    );

    assert_eq!(wal.last_seq(), last, "compaction changed WAL contents");
    wal.append(RecordKind::Noop, 1)
        .expect("WAL still appendable");
    wal.compact_before(wal.last_seq())
        .expect("retry compaction");
    let after = wal.last_seq();
    drop(wal);

    let reopened = Wal::open(&wal_dir, config).expect("wal reopens after ENOSPC");
    assert_eq!(reopened.last_seq(), after, "restart lost WAL records");
}
