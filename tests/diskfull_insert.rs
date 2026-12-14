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

/// WAL fsync ENOSPC on the replicated leader: the statement fails as
/// disk-full, applies no rows, logs no record (so restart cannot
/// resurrect it), and the same INSERT succeeds after the fault clears.
#[test]
fn wal_fsync_enospc_neither_applies_nor_replays() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let sql = "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'MSFT', 2.0)";
    {
        let (engine, state) = repl_open(&root, "wal-enospc");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        let before = state.wal().expect("wal").last_seq();
        state.wal().expect("wal").set_fault_fsync(true);
        let err = engine
            .execute(sql)
            .expect_err("WAL fsync ENOSPC must fail INSERT");
        state.wal().expect("wal").set_fault_fsync(false);

        assert!(
            is_disk_full(&err),
            "WAL fsync ENOSPC must map to 53100, got {err:?}"
        );
        assert_eq!(count(&engine), 0, "row with unsynced WAL became visible");
        assert_eq!(
            state.wal().expect("wal").last_seq(),
            before,
            "failed statement logged a record"
        );

        engine.execute(sql).expect("retry after WAL fault clears");
        assert_eq!(count(&engine), 1);
    }
    let (engine, state) = repl_open(&root, "wal-enospc");
    assert_eq!(count(&engine), 1, "restart resurrected the failed INSERT");
    assert_eq!(state.applied_seq(), state.wal().expect("wal").last_seq());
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
