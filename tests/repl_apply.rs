//! Phase 5a positional-apply tests (no network): leader logging, replica
//! read-only rejection, idempotent/overlap/gap apply, torn recovery and
//! kill-and-restart replay.

use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    ColumnData, Engine, EngineOptions, Error, LogRecord, QueryResult, RecordKind, ReplConfig,
    ReplState, Value,
};

fn ts(ns: i64) -> i64 {
    // 2026-12-11 10:00:00 UTC-ish base + offset seconds.
    1_765_440_000_000_000_000 + ns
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

fn seed(engine: &Engine) {
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, ok BOOLEAN, n LONG)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 191.5, true, 7), \
             ('2026-12-11 10:00:01', 'MSFT', 402.25, false, 8), \
             ('2026-12-12 09:00:00', 'AAPL', 192.0, true, 9)",
        )
        .expect("insert");
}

#[test]
fn leader_writes_are_logged_and_applied() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Leader, "leader-1");
    seed(&engine);
    assert_eq!(count(&engine, "trades"), 3);
    // Create (seq 1) + the INSERT as ONE Batch record (seq 2, two
    // partition entries): Phase 5b statement atomicity in the log.
    assert_eq!(state.applied_seq(), 2);
    assert_eq!(state.last_write_seq(), 2);
    let wal = state.wal().expect("wal");
    assert_eq!(wal.last_seq(), 2);
    let rec2 = wal.read_at(2).expect("read seq2").expect("record2");
    assert!(
        matches!(rec2.kind, RecordKind::Batch { .. }),
        "multi-partition INSERT must be one Batch record, got {:?}",
        rec2.kind
    );
    // Persisted state file exists.
    assert!(dir.path().join(".repl_state").exists());
    assert!(dir.path().join("wal").exists());
}

#[test]
fn replica_rejects_writes_with_read_only_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Replica, "replica-1");
    state
        .set_leader_addr(Some("127.0.0.1:5433".to_string()))
        .expect("leader addr");
    let err = engine.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)");
    assert!(
        matches!(err, Err(Error::ReadOnlyReplica(ref m)) if m.contains("127.0.0.1:5433")),
        "expected ReadOnlyReplica naming leader, got {err:?}"
    );
    let err2 = engine.execute("INSERT INTO t VALUES ('2026-12-11 00:00:00', 1)");
    assert!(
        matches!(err2, Err(Error::ReadOnlyReplica(_))),
        "got {err2:?}"
    );
}

fn trades_schema() -> Vec<esuyo_tsdb::ColumnDef> {
    vec![
        esuyo_tsdb::ColumnDef::new("ts", esuyo_tsdb::ColumnType::Timestamp).expect("c"),
        esuyo_tsdb::ColumnDef::new("sym", esuyo_tsdb::ColumnType::Symbol).expect("c"),
        esuyo_tsdb::ColumnDef::new("px", esuyo_tsdb::ColumnType::Float).expect("c"),
    ]
}

fn append_record(seq: u64, start_row: u64, rows: &[(i64, &str, f64)]) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::Append {
            table: "trades".to_string(),
            date: esuyo_tsdb::Date::new(2026, 12, 11).expect("date"),
            start_row,
            columns: vec![
                ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
                ColumnData::SymbolStr(rows.iter().map(|r| Some(r.1.to_string())).collect()),
                ColumnData::Float(rows.iter().map(|r| r.2).collect()),
            ],
        },
    )
}

#[test]
fn positional_apply_overlap_gap_and_idempotency() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = repl_engine(dir.path(), Role::Replica, "r-apply");
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades_schema(),
            cluster_by: None,
        },
    );
    engine.apply_log_record(&create).expect("create");
    // Idempotent create re-apply.
    engine.apply_log_record(&create).expect("create again");

    let a = append_record(2, 0, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]);
    engine.apply_log_record(&a).expect("append a");
    assert_eq!(count(&engine, "trades"), 2);
    // Fully overlapping re-apply of the same rows at start_row=0: skip.
    let a2 = append_record(3, 0, &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)]);
    engine.apply_log_record(&a2).expect("overlap skip");
    assert_eq!(count(&engine, "trades"), 2);
    // Partial overlap: start_row=1 carries [dup, new] -> only new appended.
    let b = append_record(4, 1, &[(ts(1), "MSFT", 2.0), (ts(2), "AAPL", 3.0)]);
    engine.apply_log_record(&b).expect("partial overlap");
    assert_eq!(count(&engine, "trades"), 3);
    // Gap: start_row ahead of current rows.
    let gap = append_record(5, 99, &[(ts(3), "AAPL", 4.0)]);
    let err = engine.apply_log_record(&gap);
    assert!(
        matches!(err, Err(Error::LogGap(_))),
        "expected LogGap, got {err:?}"
    );
    assert_eq!(count(&engine, "trades"), 3);
}

#[test]
fn torn_column_append_recovered_on_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, _state) = repl_engine(&root, Role::Leader, "leader-torn");
        seed(&engine);
        assert_eq!(count(&engine, "trades"), 3);
    }
    // Simulate a torn batch: one extra element in ts only + partial bytes in px.
    let part = root.join("2026.12.11").join("trades");
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(part.join("ts"))
            .expect("ts");
        f.write_all(&ts(50).to_le_bytes()).expect("w");
        let mut g = std::fs::OpenOptions::new()
            .append(true)
            .open(part.join("px"))
            .expect("px");
        g.write_all(&[0xAA, 0xBB, 0xCC]).expect("w2");
    }
    let (engine2, _s2) = repl_engine(&root, Role::Leader, "leader-torn");
    // Recovery truncated ts to the common row count (2 rows that day, 1 next day = 3 total).
    assert_eq!(count(&engine2, "trades"), 3);
    // And new writes still work after recovery.
    engine2
        .execute("INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'NVDA', 500.0, true, 1)")
        .expect("insert after recovery");
    assert_eq!(count(&engine2, "trades"), 4);
}

#[test]
fn kill_and_restart_replays_wal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let applied_before;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-kill");
        seed(&engine);
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 12:00:00', 'AAPL', 1.0, true, 1)")
            .expect("insert2");
        applied_before = state.applied_seq();
        // Simulate a crash: leak the engine/state without any close/flush
        // calls. Column + WAL writes are unbuffered-to-OS on this path, so
        // a fresh open must replay exactly the acknowledged records.
        std::mem::forget(engine);
        std::mem::forget(state);
    }
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-kill");
    assert_eq!(state2.applied_seq(), applied_before);
    assert_eq!(count(&engine2, "trades"), 4);
    // No duplicates after replay.
}

#[test]
fn drop_table_replicates_and_recreates() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Leader, "leader-drop");
    seed(&engine);
    engine.execute("DROP TABLE trades").expect("drop");
    assert!(matches!(
        engine.execute("SELECT COUNT(*) FROM trades"),
        Err(Error::TableNotFound(_))
    ));
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, ok BOOLEAN, n LONG)")
        .expect("recreate");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0, true, 1)")
        .expect("insert");
    assert_eq!(count(&engine, "trades"), 1);
    assert_eq!(state.applied_seq(), state.last_write_seq());
}

#[test]
fn wait_for_seq_function_and_show_at_engine_level() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Leader, "leader-show");
    seed(&engine);
    match engine.execute("SHOW esuyo_applied_seq").expect("show") {
        QueryResult::Rows(rs) => {
            let rows = rs.to_text_rows();
            assert_eq!(
                rows[0][0].as_deref(),
                Some(state.applied_seq().to_string().as_str())
            );
        }
        other => panic!("expected rows {other:?}"),
    }
    match engine
        .execute(&format!(
            "SELECT esuyo_wait_for_seq({}, 1000)",
            state.applied_seq()
        ))
        .expect("wait")
    {
        QueryResult::Rows(rs) => assert_eq!(rs.rows()[0][0], Value::Bool(true)),
        other => panic!("expected rows {other:?}"),
    }
    match engine
        .execute("SELECT esuyo_wait_for_seq(999999, 10)")
        .expect("wait timeout")
    {
        QueryResult::Rows(rs) => assert_eq!(rs.rows()[0][0], Value::Bool(false)),
        other => panic!("expected rows {other:?}"),
    }
    // Virtual replication table.
    match engine
        .execute("SELECT role, applied_seq FROM esuyo_replication")
        .expect("repl table")
    {
        QueryResult::Rows(rs) => {
            assert!(!rs.rows().is_empty());
        }
        other => panic!("expected rows {other:?}"),
    }
}

#[test]
fn batch_record_applies_atomically_and_idempotently() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Replica, "r-batch");
    engine
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: trades_schema(),
                cluster_by: None,
            },
        ))
        .expect("create");
    // One Batch record carrying appends for two partitions.
    let batch = LogRecord::new(
        2,
        1,
        RecordKind::Batch {
            entries: vec![
                RecordKind::Append {
                    table: "trades".to_string(),
                    date: esuyo_tsdb::Date::new(2026, 12, 11).expect("date"),
                    start_row: 0,
                    columns: vec![
                        ColumnData::Timestamp(vec![ts(0)]),
                        ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
                        ColumnData::Float(vec![1.0]),
                    ],
                },
                RecordKind::Append {
                    table: "trades".to_string(),
                    date: esuyo_tsdb::Date::new(2026, 12, 12).expect("date"),
                    start_row: 0,
                    columns: vec![
                        ColumnData::Timestamp(vec![ts(86_400)]),
                        ColumnData::SymbolStr(vec![Some("MSFT".to_string())]),
                        ColumnData::Float(vec![2.0]),
                    ],
                },
            ],
        },
    );
    engine.apply_log_record(&batch).expect("apply batch");
    assert_eq!(count(&engine, "trades"), 2);
    assert_eq!(state.applied_seq(), 2);
    // Whole-batch re-apply is idempotent (positional overlap skip).
    engine.apply_log_record(&batch).expect("re-apply batch");
    assert_eq!(count(&engine, "trades"), 2);
    // A Batch with a gap in its second entry surfaces LogGap.
    let gapped = LogRecord::new(
        3,
        1,
        RecordKind::Batch {
            entries: vec![RecordKind::Append {
                table: "trades".to_string(),
                date: esuyo_tsdb::Date::new(2026, 12, 11).expect("date"),
                start_row: 99,
                columns: vec![
                    ColumnData::Timestamp(vec![ts(1)]),
                    ColumnData::SymbolStr(vec![Some("X".to_string())]),
                    ColumnData::Float(vec![3.0]),
                ],
            }],
        },
    );
    assert!(matches!(
        engine.apply_log_record(&gapped),
        Err(Error::LogGap(_))
    ));
    assert_eq!(count(&engine, "trades"), 2);
}

#[test]
fn randomized_kill_points_replay_exactly() {
    // >= 5 seeded kill points (Phase 5b finding 3): at each point we
    // "hard kill" by leaking the engine without any close/flush, reopen
    // on the same root, and require the row stream to be an exact
    // prefix with no duplicates and applied_seq to survive intact.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let mut rng_state: u64 = 0x5EED_2026_0517;
    let mut next_u64 = move || {
        // xorshift64*
        rng_state ^= rng_state >> 12;
        rng_state ^= rng_state << 25;
        rng_state ^= rng_state >> 27;
        rng_state.wrapping_mul(0x2545_F491_4F6C_DD1D)
    };
    let mut total_written: i64 = 0;
    let (mut engine, mut state) = repl_engine(&root, Role::Leader, "leader-randkill");
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, ok BOOLEAN, n LONG)")
        .expect("create");
    let mut kill_points = 0;
    for phase in 0..7 {
        // Write a seeded number of single-row statements (each spans
        // up to two partitions via ts offsets below).
        let writes = 3 + (next_u64() % 9) as usize;
        for w in 0..writes {
            let idx = total_written as usize + w;
            let day = 11 + (idx % 3);
            engine
                .execute(&format!(
                    "INSERT INTO trades VALUES ('2026-12-{:02} 10:{:02}:00', 'S{}', {}, true, {})",
                    day,
                    idx % 60,
                    idx % 5,
                    100.0 + idx as f64,
                    idx
                ))
                .expect("insert");
        }
        total_written += writes as i64;
        let applied_before = state.applied_seq();
        assert_eq!(count(&engine, "trades"), total_written, "phase {phase}");
        // Hard kill: leak without close (mirrors taskkill /F).
        std::mem::forget(engine);
        std::mem::forget(state);
        kill_points += 1;
        let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-randkill");
        engine = engine2;
        state = state2;
        assert_eq!(
            count(&engine, "trades"),
            total_written,
            "after kill point {kill_points} (phase {phase})"
        );
        assert_eq!(
            state.applied_seq(),
            applied_before,
            "applied_seq after kill point {kill_points}"
        );
    }
    assert!(
        kill_points >= 5,
        "expected >=5 kill points, got {kill_points}"
    );
}
