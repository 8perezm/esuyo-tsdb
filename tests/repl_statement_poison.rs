//! Regression tests for the "logged before validated" poison-record
//! class (originally: a failed `SEAL TABLE` on an unclustered disk
//! table WAL-logged an invalid `SealPartition`, apply failed, and
//! every restart replayed the record and refused to open the data
//! directory).
//!
//! For every statement error path: run the failing statement on a
//! WAL-backed (replicated leader, disk) engine, then restart on the
//! same directory and require the store to open cleanly. Pre-log
//! (preflight) failures leave the pre-error state intact; failures
//! after logging on the pipelined INSERT path poison the node and
//! retain the record for replay, reported as `OutcomeUnknown`
//! (design §3.2 step 4 / §3.4). Also: hand-log an already-poisoned
//! `SealPartition`
//! (simulating a directory bricked by an older build) and require
//! replay to skip it as a warned no-op instead of wedging.

use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    set_column_write_fault, ColumnData, Date, Engine, EngineOptions, Error, LogRecord, QueryResult,
    RecordKind, ReplConfig, ReplState, ResultColumn, Value,
};

/// A complete CRC-valid `.attrs` rendering (header + records + `#end`
/// trailer), as every current writer emits (issues #390/#395: readers
/// distrust trailer-less files).
fn attrs_text(sorted_ts: bool, cluster: &str) -> String {
    let mut s = format!(
        "# esuyo-tsdb partition attributes v1\nsorted ts {}\ncluster {cluster}\n",
        if sorted_ts { 1 } else { 0 }
    );
    let crc = esuyo_tsdb::ops::crc32c(s.as_bytes());
    s.push_str(&format!("#end {crc:08x}\n"));
    s
}

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    if role == Role::Leader {
        let _ = state.set_role(Role::Leader);
    }
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("open engine");
    (Arc::new(engine), state)
}

fn count(engine: &Engine, table: &str) -> i64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .expect("count")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count row {other:?}"),
        },
        other => panic!("unexpected result {other:?}"),
    }
}

const PLAIN_DDL: &str = "CREATE TABLE plain (ts TIMESTAMP, sym SYMBOL, px DOUBLE)";
const PLAIN_ROW: &str = "INSERT INTO plain VALUES ('2026-12-11 10:00:00', 'AAPL', 191.5)";

/// The reported bricking sequence: unclustered disk table + WAL,
/// `SEAL TABLE` must fail *before* logging, and the directory must
/// reopen cleanly afterwards.
#[test]
fn failed_seal_unclustered_disk_table_neither_logs_nor_bricks() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let wal_last;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-seal");
        engine.execute(PLAIN_DDL).expect("create");
        engine.execute(PLAIN_ROW).expect("insert");
        wal_last = state.wal().expect("wal").last_seq();
        let err = engine
            .execute("SEAL TABLE plain")
            .expect_err("sealing an unclustered table must fail");
        assert!(
            matches!(err, Error::Unsupported(ref m) if m.contains("CLUSTER BY")),
            "expected Unsupported CLUSTER BY, got {err:?}"
        );
        // FOR DATE form fails the same way.
        assert!(engine
            .execute("SEAL TABLE plain FOR DATE '2026-12-11'")
            .is_err());
        // Nothing was logged for either attempt.
        assert_eq!(state.wal().expect("wal").last_seq(), wal_last);
        assert_eq!(state.applied_seq(), wal_last);
    }
    // Restart: the directory must open (previously: "cannot open data dir").
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-seal");
    assert_eq!(count(&engine2, "plain"), 1);
    assert_eq!(state2.applied_seq(), wal_last);
    // And the store is still writable.
    engine2
        .execute("INSERT INTO plain VALUES ('2026-12-11 11:00:00', 'MSFT', 1.0)")
        .expect("insert after restart");
    assert_eq!(count(&engine2, "plain"), 2);
}

/// A `SealPartition` record logged by an older (pre-validation)
/// build must replay as a deterministic no-op: the directory opens,
/// later records still apply, and applied_seq advances past it.
#[test]
fn already_logged_invalid_seal_partition_replays_as_noop() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let poison_seq;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-poison");
        engine.execute(PLAIN_DDL).expect("create");
        engine.execute(PLAIN_ROW).expect("insert");
        // Simulate the old build: append the invalid seal straight
        // to the WAL without applying it (crash before apply).
        let wal = state.wal().expect("wal");
        let rec = wal
            .append(
                RecordKind::SealPartition {
                    table: "plain".to_string(),
                    date: Date::new(2026, 12, 11).expect("date"),
                    target_rows: None,
                    expected_epoch: None,
                },
                state.term(),
            )
            .expect("append poison record");
        poison_seq = rec.seq;
    }
    // Restart: replay must skip the poison record, not fail to open.
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-poison");
    assert_eq!(state2.applied_seq(), poison_seq);
    assert_eq!(count(&engine2, "plain"), 1);
    // Writes continue normally after the skipped record.
    engine2
        .execute("INSERT INTO plain VALUES ('2026-12-11 12:00:00', 'MSFT', 2.0)")
        .expect("insert after poison replay");
    assert_eq!(count(&engine2, "plain"), 2);
}

/// Direct apply of invalid seal records (single and inside a Batch)
/// is a no-op that still advances and leaves sibling entries applied
/// — the follower/Raft-state-machine wedge case.
#[test]
fn apply_of_invalid_seal_partition_is_warned_noop() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Replica, "r-seal-poison");
    let schema = vec![
        esuyo_tsdb::ColumnDef::new("ts", esuyo_tsdb::ColumnType::Timestamp).expect("c"),
        esuyo_tsdb::ColumnDef::new("sym", esuyo_tsdb::ColumnType::Symbol).expect("c"),
        esuyo_tsdb::ColumnDef::new("px", esuyo_tsdb::ColumnType::Float).expect("c"),
    ];
    engine
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "plain".to_string(),
                schema,
                cluster_by: None,
                primary_key: Vec::new(),
            },
        ))
        .expect("create");
    let date = Date::new(2026, 12, 11).expect("date");
    engine
        .apply_log_record(&LogRecord::new(
            2,
            1,
            RecordKind::SealPartition {
                table: "plain".to_string(),
                date,
                target_rows: None,
                expected_epoch: None,
            },
        ))
        .expect("invalid seal applies as no-op");
    assert_eq!(state.applied_seq(), 2);
    // Batch: invalid seal skipped, the append in the same record applies.
    engine
        .apply_log_record(&LogRecord::new(
            3,
            1,
            RecordKind::Batch {
                entries: vec![
                    RecordKind::SealPartition {
                        table: "plain".to_string(),
                        date,
                        target_rows: None,
                        expected_epoch: None,
                    },
                    RecordKind::Append {
                        table: "plain".to_string(),
                        date,
                        start_row: 0,
                        columns: vec![
                            ColumnData::Timestamp(vec![1_765_440_000_000_000_000]),
                            ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
                            ColumnData::Float(vec![1.0]),
                        ],
                    },
                ],
            },
        ))
        .expect("batch with invalid seal applies its append");
    assert_eq!(count(&engine, "plain"), 1);
    // Seal of a missing table stays an idempotent no-op (pre-existing).
    engine
        .apply_log_record(&LogRecord::new(
            4,
            1,
            RecordKind::SealPartition {
                table: "gone".to_string(),
                date,
                target_rows: None,
                expected_epoch: None,
            },
        ))
        .expect("seal of missing table is a no-op");
}

/// Validation must mirror apply: a disk partition carrying its own
/// persisted `.attrs` cluster line (offline-converted) makes
/// `SEAL TABLE` valid even without a table-level CLUSTER BY.
#[test]
fn seal_with_persisted_cluster_line_validates_and_seals() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, _state) = repl_engine(&root, Role::Leader, "leader-persisted");
        engine.execute(PLAIN_DDL).expect("create unclustered");
        engine.execute(PLAIN_ROW).expect("insert");
        engine
            .execute("INSERT INTO plain VALUES ('2026-12-11 09:00:00', 'MSFT', 2.0)")
            .expect("insert 2");
        // Simulate an offline conversion marking this partition
        // clustered by `sym` (its own persisted cluster line).
        let attrs = root.join("2026.12.11").join("plain").join(".attrs");
        std::fs::write(&attrs, attrs_text(false, "sym")).expect("write .attrs");
        // Seal that partition specifically: the empty epoch
        // partition every created table carries has no `.attrs`
        // line, so `SEAL TABLE plain` (all dates) still fails on
        // it exactly as apply would — the persisted line makes
        // *this* partition sealable.
        engine
            .execute("SEAL TABLE plain FOR DATE '2026-12-11'")
            .expect("seal via persisted line");
        assert_eq!(count(&engine, "plain"), 2);
    }
    let (engine2, _state2) = repl_engine(&root, Role::Leader, "leader-persisted");
    assert_eq!(count(&engine2, "plain"), 2);
    match engine2
        .execute("SELECT px FROM plain WHERE sym = 'MSFT'")
        .expect("probe sealed partition")
    {
        QueryResult::Rows(rs) => assert_eq!(rs.rows().len(), 1),
        other => panic!("expected rows, got {other:?}"),
    }
}

/// In-memory replicated seal: unclustered tables are rejected before
/// logging (this path was already guarded; lock the WAL-state and
/// restart behaviour in).
#[test]
fn failed_seal_in_memory_replicated_table_restart_opens() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let make = |root: &std::path::Path| {
        let rcfg = ReplConfig {
            node_id: "mem-leader".to_string(),
            initial_role: Some(Role::Leader),
            wal_dir: Some(root.join("wal")),
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        let _ = state.set_role(Role::Leader);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        };
        let engine = Engine::in_memory_with_options(opts);
        engine.init_replication().expect("init replication");
        (engine, state)
    };
    let wal_last;
    {
        let (engine, state) = make(&root);
        engine.execute(PLAIN_DDL).expect("create");
        engine
            .execute("INSERT INTO plain VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0)")
            .expect("insert");
        wal_last = state.wal().expect("wal").last_seq();
        assert!(engine.execute("SEAL TABLE plain").is_err());
        assert_eq!(state.wal().expect("wal").last_seq(), wal_last);
    }
    let (engine2, state2) = make(&root);
    assert_eq!(state2.applied_seq(), wal_last);
    assert_eq!(count(&engine2, "plain"), 1);
}

/// CREATE error paths: duplicate table, and invalid CLUSTER BY
/// (non-symbol / missing column) — none may be logged, and the
/// directory must reopen.
#[test]
fn failed_create_statements_neither_log_nor_brick() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let wal_last;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-create");
        engine.execute(PLAIN_DDL).expect("create");
        wal_last = state.wal().expect("wal").last_seq();
        // Duplicate without IF NOT EXISTS / OR REPLACE.
        let err = engine
            .execute(PLAIN_DDL)
            .expect_err("duplicate create must fail");
        assert!(matches!(err, Error::TableExists(_)), "got {err:?}");
        // Invalid CLUSTER BY shapes are rejected at plan time.
        assert!(engine
            .execute("CREATE TABLE t1 (ts TIMESTAMP, px DOUBLE) CLUSTER BY (px)")
            .is_err());
        assert!(engine
            .execute("CREATE TABLE t2 (ts TIMESTAMP, sym SYMBOL) CLUSTER BY (nope)")
            .is_err());
        assert_eq!(state.wal().expect("wal").last_seq(), wal_last);
    }
    let (engine2, _state2) = repl_engine(&root, Role::Leader, "leader-create");
    engine2.execute(PLAIN_ROW).expect("insert after restart");
    assert_eq!(count(&engine2, "plain"), 1);
}

/// DROP error path: missing table (without IF EXISTS), including a
/// multi-table drop whose later name is missing — the whole
/// statement must fail before logging (no partial drop survives a
/// restart).
#[test]
fn failed_drop_statements_neither_log_nor_brick() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let wal_last;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-drop");
        engine.execute(PLAIN_DDL).expect("create");
        engine.execute(PLAIN_ROW).expect("insert");
        wal_last = state.wal().expect("wal").last_seq();
        let err = engine
            .execute("DROP TABLE nope")
            .expect_err("drop of missing table must fail");
        assert!(matches!(err, Error::TableNotFound(_)), "got {err:?}");
        assert!(engine.execute("DROP TABLE plain, nope").is_err());
        assert_eq!(state.wal().expect("wal").last_seq(), wal_last);
        assert_eq!(count(&engine, "plain"), 1);
    }
    let (engine2, _state2) = repl_engine(&root, Role::Leader, "leader-drop");
    assert_eq!(count(&engine2, "plain"), 1);
}

/// INSERT error paths: type errors (VALUES and SELECT sources),
/// unknown table, NUL-bearing symbol, and appends to a closed
/// partition — none may be logged, and the directory must reopen
/// with the pre-error rows intact. (Newline-bearing symbols are
/// storable since disk format v5, issue #214.)
#[test]
fn failed_insert_statements_neither_log_nor_brick() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = Date::new(2026, 12, 11).expect("date");
    let wal_last;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-insert");
        engine.execute(PLAIN_DDL).expect("create");
        engine.execute(PLAIN_ROW).expect("insert");
        // Type error in VALUES (builder rejects before append).
        assert!(engine
            .execute("INSERT INTO plain VALUES ('2026-12-11 10:00:00', 'MSFT', 'xx')")
            .is_err());
        // Type error via INSERT ... SELECT (source text into DOUBLE).
        assert!(engine
            .execute("INSERT INTO plain SELECT ts, sym, 'xx' FROM plain")
            .is_err());
        // Unknown table.
        assert!(engine
            .execute("INSERT INTO nope VALUES ('2026-12-11 10:00:00', 'X', 1.0)")
            .is_err());
        // Unknown target column.
        assert!(engine
            .execute("INSERT INTO plain (ts, nope, px) VALUES ('2026-12-11 10:00:00', 'X', 1.0)")
            .is_err());
        // Symbol containing a NUL byte (rejected pre-log; newlines are
        // storable since disk format v5).
        assert!(engine
            .execute("INSERT INTO plain VALUES ('2026-12-11 10:00:00', 'A\0B', 1.0)")
            .is_err());
        assert_eq!(count(&engine, "plain"), 1);
        // Close the partition (a legitimately logged record), then
        // appending into it must fail before logging.
        engine
            .close_partition("plain", date)
            .expect("close partition");
        wal_last = state.wal().expect("wal").last_seq();
        let err = engine
            .execute("INSERT INTO plain VALUES ('2026-12-11 12:00:00', 'MSFT', 2.0)")
            .expect_err("insert into closed partition must fail");
        assert!(matches!(err, Error::PartitionClosed(_)), "got {err:?}");
        assert_eq!(state.wal().expect("wal").last_seq(), wal_last);
    }
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-insert");
    assert_eq!(count(&engine2, "plain"), 1);
    assert!(state2.applied_seq() >= wal_last);
    // A different (open) date still accepts rows after restart.
    engine2
        .execute("INSERT INTO plain VALUES ('2026-12-12 10:00:00', 'MSFT', 2.0)")
        .expect("insert into open partition");
    assert_eq!(count(&engine2, "plain"), 2);
}

/// `Engine::close_partition` error paths: missing table, and a
/// clustered disk partition whose persisted cluster column is
/// invalid (close would seal first and fail deterministically).
/// Both must fail before logging; restart must open.
#[test]
fn failed_close_partition_neither_logs_nor_bricks() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = Date::new(2026, 12, 11).expect("date");
    let wal_last;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-close");
        engine.execute(PLAIN_DDL).expect("create");
        engine.execute(PLAIN_ROW).expect("insert");
        let err = engine
            .close_partition("nope", date)
            .expect_err("close of missing table must fail");
        assert!(matches!(err, Error::TableNotFound(_)), "got {err:?}");
        // Corrupt the persisted cluster line, then close must fail
        // pre-log (apply would otherwise seal by `nope` and fail).
        let attrs = root.join("2026.12.11").join("plain").join(".attrs");
        std::fs::write(&attrs, attrs_text(true, "nope")).expect("write .attrs");
        assert!(engine.close_partition("plain", date).is_err());
        wal_last = state.wal().expect("wal").last_seq();
    }
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-close");
    assert_eq!(state2.applied_seq(), wal_last);
    assert_eq!(count(&engine2, "plain"), 1);
}

/// `esuyo_wait_for_seq` contract (<https://tsdb.esuyo.com/docs/run/replication/>): BOOLEAN
/// true/false (not a seq, not NULL), the sole-projection form only
/// (mixed select lists are rejected, never silently swallowed), and
/// string literals mentioning the name are left alone.
#[test]
fn wait_for_seq_returns_bool_and_rejects_mixed_selects() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Leader, "leader-wait");
    engine.execute(PLAIN_DDL).expect("create");
    let applied = state.applied_seq();

    // Reached -> Bool(true) in a Bool column named after the function.
    match engine
        .execute(&format!("SELECT esuyo_wait_for_seq({applied}, 1000)"))
        .expect("wait reached")
    {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.column_names(), &["esuyo_wait_for_seq".to_string()]);
            assert!(
                matches!(rs.column_data()[0], ResultColumn::Bool(ref v) if *v == vec![Some(true)]),
                "expected Bool [true], got {:?}",
                rs.column_data()[0]
            );
            assert_eq!(rs.rows()[0][0], Value::Bool(true));
        }
        other => panic!("expected rows, got {other:?}"),
    }
    // Timeout -> Bool(false) (not NULL, not the seq).
    match engine
        .execute("SELECT esuyo_wait_for_seq(999999, 10)")
        .expect("wait timeout")
    {
        QueryResult::Rows(rs) => assert_eq!(rs.rows()[0][0], Value::Bool(false)),
        other => panic!("expected rows, got {other:?}"),
    }
    // Optional alias names the column.
    match engine
        .execute(&format!("SELECT esuyo_wait_for_seq({applied}, 1000) AS w"))
        .expect("wait with alias")
    {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.column_names(), &["w".to_string()]);
            assert_eq!(rs.rows()[0][0], Value::Bool(true));
        }
        other => panic!("expected rows, got {other:?}"),
    }
    // Mixed select lists must NOT silently swallow the other
    // columns: they are rejected (the planner's unknown-function
    // error), in either position.
    assert!(
        engine
            .execute(&format!("SELECT esuyo_wait_for_seq({applied}, 1000), 42"))
            .is_err(),
        "mixed select (call first) must be rejected, not swallowed"
    );
    assert!(
        engine
            .execute(&format!("SELECT 42, esuyo_wait_for_seq({applied}, 1000)"))
            .is_err(),
        "mixed select (call second) must be rejected, not swallowed"
    );
    // A string literal that merely mentions the call is untouched.
    match engine
        .execute("SELECT 'esuyo_wait_for_seq(1, 2)'")
        .expect("literal mentioning wait_for_seq")
    {
        QueryResult::Rows(rs) => {
            assert_eq!(
                rs.rows()[0][0],
                Value::Text("esuyo_wait_for_seq(1, 2)".to_string())
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

/// Mid-apply I/O failure (simulated ENOSPC via the column-write fault
/// hook) halfway through a multi-partition INSERT, on the pipelined
/// group-commit path (the group-commit design notes §3.2 step 4,
/// decided PostgreSQL-style): the record is already logged and later
/// frames may follow it, so positional rollback/truncation is
/// unsafe. The statement returns `OutcomeUnknown`, the node is
/// apply-poisoned until restart, no partial rows become visible,
/// the record is retained unapplied (`applied_seq < wal_last` and
/// the streamer gate keeps it off replicas), and after a restart
/// replay applies it whole — exactly the outcome-unknown contract
/// (the client reconciles by re-reading). Deterministic failures
/// are still caught by preflight before logging (see the preflight
/// test below) and stay ordinary retryable errors.
#[test]
fn failed_mid_batch_apply_poisons_and_retains_record_outcome_unknown() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let two_rows = "INSERT INTO plain VALUES \
        ('2026-12-11 12:00:00', 'MSFT', 2.0), \
        ('2026-12-12 12:00:00', 'NVDA', 3.0)";
    let wal_last;
    let failed_seq;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-midbatch");
        engine.execute(PLAIN_DDL).expect("create");
        engine.execute(PLAIN_ROW).expect("insert setup row");
        wal_last = state.wal().expect("wal").last_seq();
        failed_seq = wal_last + 1;
        // Column writes per INSERT entry = 3 (ts/sym/px). Allow the
        // 2026-12-11 entry (3 writes) plus one write of the
        // 2026-12-12 entry, then fail: apply dies mid-second-partition
        // with the first partition already written.
        set_column_write_fault(4);
        let err = engine
            .execute(two_rows)
            .expect_err("mid-batch ENOSPC must fail the statement");
        assert!(
            matches!(&err, Error::OutcomeUnknown(m)
                if m.contains("apply failed") && m.contains("outcome unknown")),
            "expected OutcomeUnknown reporting the apply failure, got {err:?}"
        );
        // No partial visibility: the failed record's publishes were
        // deferred to whole-record success, so the visible count is
        // still the setup row only.
        assert_eq!(
            count(&engine, "plain"),
            1,
            "partial batch must not be visible"
        );
        // The record is retained in the WAL, unapplied, and the node
        // is poisoned (further leader writes refused until restart).
        assert_eq!(state.wal().expect("wal").last_seq(), failed_seq);
        assert_eq!(state.applied_seq(), wal_last);
        let reason = state
            .apply_poison()
            .expect("pipelined apply failure must poison the node");
        assert!(
            reason.contains("pipelined apply failed"),
            "poison reason should name the apply failure: {reason}"
        );
        let err2 = engine
            .execute(two_rows)
            .expect_err("poisoned node must refuse writes");
        assert!(
            matches!(&err2, Error::OutcomeUnknown(m) | Error::ReadOnlyReplica(m) if m.contains("poisoned")),
            "expected poisoned refusal, got {err2:?}"
        );
        assert_eq!(state.wal().expect("wal").last_seq(), failed_seq);
    }
    // Restart: the fault hook auto-disarmed after firing, so replay
    // applies the retained record whole (positional/idempotent) —
    // the statement may now be present, which is precisely what
    // OutcomeUnknown told the client to reconcile against.
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-midbatch");
    assert_eq!(state2.applied_seq(), failed_seq);
    assert_eq!(count(&engine2, "plain"), 3, "retained record replays whole");
    assert_eq!(state2.applied_seq(), state2.wal().expect("wal").last_seq());
    // And the restarted node writes normally again.
    engine2
        .execute("INSERT INTO plain VALUES ('2026-12-13 12:00:00', 'TSLA', 4.0)")
        .expect("insert after restart");
    assert_eq!(count(&engine2, "plain"), 4);
}

/// WAL fsync failure on the pipelined leader path (`Batch` group
/// commit): the frame is indexed without waiting, the shared fsync
/// fails, and the waiter must error promptly (not hang, as it did
/// when the flusher skipped faulted syncs forever) with
/// `OutcomeUnknown`. Per the decided §3.4 semantics the record is
/// retained unapplied and the node is poisoned — later frames may
/// already follow it in the wave, so truncation is unsafe. After a
/// restart (fault cleared) replay applies the retained record:
/// the client was told the outcome was unknown and reconciles by
/// re-reading. A statement that reported success is always present;
/// a statement that reported OutcomeUnknown may be.
#[test]
fn failed_fsync_append_poisons_and_retains_record_outcome_unknown() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let wal_last;
    let failed_seq;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-fsync");
        engine.execute(PLAIN_DDL).expect("create");
        engine.execute(PLAIN_ROW).expect("insert setup row");
        let wal = state.wal().expect("wal");
        wal_last = wal.last_seq();
        failed_seq = wal_last + 1;
        wal.set_fault_fsync(true);
        let err = engine
            .execute("INSERT INTO plain VALUES ('2026-12-11 13:00:00', 'MSFT', 9.0)")
            .expect_err("fsync failure must fail the statement, not hang");
        assert!(
            matches!(&err, Error::OutcomeUnknown(m)
                if m.contains("fsync failed") && m.contains("outcome unknown")),
            "expected OutcomeUnknown reporting the fsync failure, got {err:?}"
        );
        assert_eq!(
            count(&engine, "plain"),
            1,
            "failed statement must not apply or become visible"
        );
        // Record retained unapplied; node poisoned.
        assert_eq!(wal.last_seq(), failed_seq, "failed record is retained");
        assert_eq!(state.applied_seq(), wal_last);
        assert!(
            state.apply_poison().is_some(),
            "fsync failure in a pipelined wave must poison the node"
        );
        wal.set_fault_fsync(false);
        // Still poisoned in-process: writes are refused, not logged.
        let err2 = engine
            .execute("INSERT INTO plain VALUES ('2026-12-11 13:00:00', 'MSFT', 9.0)")
            .expect_err("poisoned node must refuse writes");
        assert!(
            matches!(&err2, Error::OutcomeUnknown(m) | Error::ReadOnlyReplica(m) if m.contains("poisoned")),
            "expected poisoned refusal, got {err2:?}"
        );
        assert_eq!(wal.last_seq(), failed_seq);
    }
    // Restart with the fault cleared: replay applies the retained
    // record (outcome-unknown reconciliation), and the node writes.
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-fsync");
    assert_eq!(state2.applied_seq(), failed_seq);
    assert_eq!(count(&engine2, "plain"), 2, "retained record replays whole");
    engine2
        .execute("INSERT INTO plain VALUES ('2026-12-11 14:00:00', 'NVDA', 1.0)")
        .expect("insert after restart");
    assert_eq!(count(&engine2, "plain"), 3);
}

/// Preflight: opening a *new* partition's writers fails (read-only
/// partition directory — the `EMFILE`/permission analogue) before
/// the statement is logged. Nothing is logged, nothing partial is
/// written to earlier partitions of the same statement, and the
/// directory reopens cleanly.
#[cfg(unix)]
#[test]
fn preflight_unopenable_partition_neither_logs_nor_partially_applies() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let wal_last;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-preflight");
        engine.execute(PLAIN_DDL).expect("create");
        engine.execute(PLAIN_ROW).expect("insert setup row");
        wal_last = state.wal().expect("wal").last_seq();
        // Pre-create tomorrow's partition dir read-only (with the
        // valid .schema already in place, so the failure is opening
        // the column files for append, not a schema problem).
        let part = root.join("2026.12.12").join("plain");
        std::fs::create_dir_all(&part).expect("mkdir partition");
        std::fs::write(part.join(".schema"), "ts:timestamp\nsym:symbol\npx:float\n")
            .expect("write schema");
        std::fs::set_permissions(&part, std::fs::Permissions::from_mode(0o555))
            .expect("chmod read-only");
        let res = engine.execute(
            "INSERT INTO plain VALUES \
             ('2026-12-11 12:00:00', 'MSFT', 2.0), \
             ('2026-12-12 12:00:00', 'NVDA', 3.0)",
        );
        // Restore writability whatever the outcome was.
        let _ = std::fs::set_permissions(&part, std::fs::Permissions::from_mode(0o755));
        res.expect_err("statement touching an unopenable partition must fail");
        assert_eq!(
            state.wal().expect("wal").last_seq(),
            wal_last,
            "must not log"
        );
        assert_eq!(state.applied_seq(), wal_last);
        assert_eq!(
            count(&engine, "plain"),
            1,
            "no partial first-partition rows"
        );
        engine
            .execute("INSERT INTO plain VALUES ('2026-12-12 12:00:00', 'NVDA', 3.0)")
            .expect("insert once partition is writable");
        assert_eq!(count(&engine, "plain"), 2);
    }
    let (engine2, _state2) = repl_engine(&root, Role::Leader, "leader-preflight");
    assert_eq!(count(&engine2, "plain"), 2);
}

/// Mid-apply ENOSPC on the pipelined path: no rollback is attempted
/// at all (later frames may already follow this record in the WAL,
/// so positional rollback/truncation is unsafe — design §3.2
/// step 4). The outcome is unknown by contract: the statement
/// returns `OutcomeUnknown`, the node is apply-poisoned (further
/// leader writes refused, not attempted), and the WAL record is
/// retained unapplied (`applied_seq < wal_last`) rather than
/// silently dropped or shipped. After a restart replay applies the
/// retained record whole — exactly the outcome-unknown semantics
/// the client must reconcile against. (The serial barrier path
/// keeps its rollback semantics; see
/// `append_with_start_row_ahead_fails_atomically_without_poison`.)
#[test]
fn failed_pipelined_apply_poisons_node_and_retains_record_unapplied() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let failed_seq;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-rbpoison");
        engine.execute(PLAIN_DDL).expect("create");
        engine.execute(PLAIN_ROW).expect("insert setup row");
        let wal_last = state.wal().expect("wal").last_seq();
        failed_seq = wal_last + 1;
        // Mid-apply failure like the mid-batch test above (3 writes
        // for the first partition entry + 1 into the second).
        set_column_write_fault(4);
        let err = engine
            .execute(
                "INSERT INTO plain VALUES \
                 ('2026-12-11 12:00:00', 'MSFT', 2.0), \
                 ('2026-12-12 12:00:00', 'NVDA', 3.0)",
            )
            .expect_err("failed pipelined apply must surface");
        assert!(
            matches!(err, Error::OutcomeUnknown(ref m) if m.contains("apply failed")),
            "expected OutcomeUnknown reporting the apply failure, got {err:?}"
        );
        // Poisoned: reason recorded, record retained in the WAL
        // above applied_seq (never truncated, never applied).
        let reason = state
            .apply_poison()
            .expect("node must be apply-poisoned after failed pipelined apply");
        assert!(
            reason.contains("pipelined apply failed"),
            "poison reason should name the apply failure: {reason}"
        );
        assert_eq!(state.wal().expect("wal").last_seq(), failed_seq);
        assert_eq!(state.applied_seq(), wal_last);
        // Further leader writes are refused *unattempted*: the WAL
        // does not advance and the error says restart is required.
        let err2 = engine
            .execute("INSERT INTO plain VALUES ('2026-12-11 13:00:00', 'MSFT', 9.0)")
            .expect_err("poisoned node must refuse writes");
        // The exec-layer write gate refuses first with
        // ReadOnlyReplica naming the poison (the log-layer check
        // would give OutcomeUnknown); either is a refusal, and the
        // WAL assertions below prove nothing was attempted/logged.
        assert!(
            matches!(&err2, Error::OutcomeUnknown(m) | Error::ReadOnlyReplica(m) if m.contains("poisoned")),
            "expected poisoned refusal, got {err2:?}"
        );
        assert_eq!(state.wal().expect("wal").last_seq(), failed_seq);
        assert_eq!(state.applied_seq(), wal_last);
    }
    // Both fault hooks auto-disarmed after firing, so restart
    // replay now applies the retained record whole (outcome was
    // genuinely unknown; the client reconciles by re-reading).
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-rbpoison");
    assert_eq!(state2.applied_seq(), failed_seq);
    assert_eq!(count(&engine2, "plain"), 3, "retained record replays whole");
}

/// Preflight no longer recounts rows (it reuses the entry's
/// `start_row`, which exec computes under the repl write lock; see
/// `preflight_appends`); the positional backstop is `apply_append`'s
/// own `LogGap` check. A direct `log_and_apply` Append whose
/// `start_row` is ahead of the true count must therefore still fail
/// atomically via the rollback path: `LogGap` surfaced, nothing
/// applied, the WAL record truncated away, the node NOT poisoned,
/// and later writes proceed.
#[test]
fn append_with_start_row_ahead_fails_atomically_without_poison() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let wal_last;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-gap");
        engine.execute(PLAIN_DDL).expect("create");
        engine.execute(PLAIN_ROW).expect("insert setup row");
        wal_last = state.wal().expect("wal").last_seq();
        let err = engine
            .log_and_apply(RecordKind::Append {
                table: "plain".to_string(),
                date: Date::new(2026, 12, 11).expect("date"),
                start_row: 5,
                columns: vec![
                    ColumnData::Timestamp(vec![1_765_440_000_000_000_000]),
                    ColumnData::SymbolStr(vec![Some("MSFT".to_string())]),
                    ColumnData::Float(vec![2.0]),
                ],
            })
            .expect_err("append ahead of the true row count must fail");
        assert!(
            matches!(&err, Error::LogGap(m) if m.contains("ahead of current rows=1")),
            "expected positional LogGap from apply, got {err:?}"
        );
        // Atomic failure: nothing applied, record truncated from the
        // WAL (not retained), node not poisoned.
        assert_eq!(count(&engine, "plain"), 1);
        assert_eq!(state.wal().expect("wal").last_seq(), wal_last);
        assert_eq!(state.applied_seq(), wal_last);
        assert!(
            state.apply_poison().is_none(),
            "positional failure must not poison the node"
        );
        // Retryable: a well-formed statement still applies.
        engine
            .execute("INSERT INTO plain VALUES ('2026-12-11 11:00:00', 'MSFT', 1.0)")
            .expect("insert after gap failure");
        assert_eq!(count(&engine, "plain"), 2);
    }
    // Restart: the bogus record is gone for good; both real rows stay.
    let (engine2, _state2) = repl_engine(&root, Role::Leader, "leader-gap");
    assert_eq!(count(&engine2, "plain"), 2);
}
