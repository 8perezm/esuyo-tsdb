//! Review fixes for N4 serial/sequence safety.
//!
//! Five regressions, one per review issue:
//!   1. Raft mode must refuse serial DDL/ingest with `0A000` (`Error::Unsupported`).
//!   2. A manual replica must persist the high-water on `observe`, before the
//!      record counts as applied, so a promoted/restarted replica cannot reissue ids.
//!   3. Snapshot / backup bootstrap must carry `.seq`; a promoted bootstrap
//!      follower must continue the sequence.
//!   4. `SeqAlloc` must be logged on the leader's locked commit path, not by a
//!      direct `wal.append` in the allocator.
//!   5. DROP + recreate and a crash after `.seq` but before the WAL record
//!      must never reuse an id within a table's lifetime.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
use esuyo_tsdb::{
    ColumnData, Date, Engine, EngineOptions, Error, QueryResult, RecordKind, ReplConfig, ReplMode,
    ReplState, Role, Value,
};

const CREATE_SERIAL: &str = "CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE)";

fn insert_sql(ts: &str, px: f64) -> String {
    format!("INSERT INTO t (ts, sym, px) VALUES ('{ts}', 'AAPL', {px})")
}

fn ids(engine: &Engine) -> Vec<i64> {
    match engine
        .execute("SELECT id FROM t ORDER BY ts")
        .expect("select ids")
    {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .map(|r| match &r[0] {
                Value::Long(v) => *v,
                other => panic!("serial id is not a long: {other:?}"),
            })
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn repl_engine(root: &Path, mode: ReplMode, role: Role, node_id: &str) -> (Engine, Arc<ReplState>) {
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            mode,
            node_id: node_id.to_string(),
            initial_role: Some(role),
            ..Default::default()
        },
    )
    .expect("repl state");
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("engine");
    (engine, state)
}

fn apply_all(state: &Arc<ReplState>, dst: &Engine) {
    let wal = state.wal().expect("wal");
    for seq in wal.first_seq().max(1)..=wal.last_seq() {
        if let Some(rec) = wal.read_at(seq).expect("read wal record") {
            dst.apply_log_record(&rec).expect("apply record");
        }
    }
}

fn is_0a000(e: &Error) -> bool {
    matches!(e, Error::Unsupported(_))
}

// --- Issue 1: Raft mode must refuse serial ----------------------------------

#[test]
fn raft_refuses_serial_create_or_replace_alter_and_ingest() {
    let dir = tempfile::tempdir().expect("dir");
    let (engine, _state) = repl_engine(dir.path(), ReplMode::Raft, Role::Leader, "1");

    // CREATE TABLE with a serial column is refused (0A000 / Unsupported).
    let err = engine
        .execute(CREATE_SERIAL)
        .expect_err("raft CREATE serial");
    assert!(is_0a000(&err), "expected 0A000, got {err:?}");

    // CREATE OR REPLACE with a serial column is refused too.
    engine
        .execute("CREATE TABLE plain (ts TIMESTAMP, px DOUBLE)")
        .expect("plain create");
    let err = engine
        .execute("CREATE OR REPLACE TABLE plain (ts TIMESTAMP, id SERIAL, px DOUBLE)")
        .expect_err("raft CREATE OR REPLACE serial");
    assert!(is_0a000(&err), "expected 0A000, got {err:?}");

    // ALTER ADD COLUMN serial stays refused.
    let err = engine
        .execute("ALTER TABLE plain ADD COLUMN id SERIAL")
        .expect_err("raft ALTER serial");
    assert!(is_0a000(&err), "expected 0A000, got {err:?}");

    // A plain table still accepts writes (the refusal is serial-specific).
    engine
        .execute("INSERT INTO plain (ts, px) VALUES ('2026-12-11 10:00:00', 1.0)")
        .expect("plain insert");
}

#[test]
fn raft_refuses_ingest_into_a_preexisting_serial_table() {
    // A table created before the node joined a Raft cluster still carries a
    // serial default. Ingest must be refused there too, not allocate from
    // the new leader's private state (which would duplicate ids).
    let dir = tempfile::tempdir().expect("dir");
    {
        let standalone = Engine::open(dir.path()).expect("standalone engine");
        standalone.execute(CREATE_SERIAL).expect("create");
        standalone
            .execute(&insert_sql("2026-12-11 10:00:00", 100.0))
            .expect("insert");
    }
    let (engine, _state) = repl_engine(dir.path(), ReplMode::Raft, Role::Leader, "1");
    assert_eq!(ids(&engine), vec![1], "serial table survived reopen");
    let err = engine
        .execute(&insert_sql("2026-12-11 10:01:00", 200.0))
        .expect_err("raft ingest into serial table");
    assert!(is_0a000(&err), "expected 0A000, got {err:?}");
    assert_eq!(
        ids(&engine),
        vec![1],
        "refused ingest must not append a row"
    );
}

// --- Issue 2: replica persists high-water on observe ------------------------

#[test]
fn promoted_replica_keeps_high_water_across_restart() {
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl_engine(ldir.path(), ReplMode::Manual, Role::Leader, "leader");
    leader.execute(CREATE_SERIAL).expect("create serial");
    leader
        .execute(&insert_sql("2026-12-11 10:00:00", 100.0))
        .expect("insert 1");
    // A dropped table checkpoint on apply advances `synced_seq`, which makes
    // the next startup set `replay_floor` past the SeqAlloc record: replay
    // will NOT revisit it, so only a durable `.seq` can preserve the mark.
    leader
        .execute("CREATE TABLE junk (ts TIMESTAMP)")
        .expect("create junk");
    leader.execute("DROP TABLE junk").expect("drop junk");

    let (replica, _rstate) = repl_engine(rdir.path(), ReplMode::Manual, Role::Replica, "replica");
    apply_all(&lstate, &replica);
    assert_eq!(ids(&replica), vec![1]);
    assert!(
        rdir.path().join(".seq").exists(),
        "a replica must persist observed sequence high-water to .seq before the record is applied"
    );

    // Cold restart on the same root, then promote. The pre-restart id must
    // never be handed out again.
    replica.abandon_replication();
    drop(replica);
    let (promoted, pstate) = repl_engine(rdir.path(), ReplMode::Manual, Role::Replica, "replica");
    pstate.set_role(Role::Leader).expect("promote");
    promoted
        .execute(&insert_sql("2026-12-11 10:01:00", 200.0))
        .expect("insert after promotion");
    let got = ids(&promoted);
    assert_eq!(got.len(), 2);
    assert!(
        got[1] > got[0],
        "promoted replica reissued id {} (already handed out: {})",
        got[1],
        got[0]
    );
}

// --- Issue 3: snapshot / backup bootstrap carries .seq ---------------------

#[test]
fn snapshot_bootstrap_promote_insert_no_duplicate() {
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let snap_dir = ldir.path().join("snapshot");

    let (leader, lstate) = repl_engine(ldir.path(), ReplMode::Manual, Role::Leader, "leader");
    leader.execute(CREATE_SERIAL).expect("create serial");
    leader
        .execute(&insert_sql("2026-12-11 10:00:00", 100.0))
        .expect("insert 1");
    leader
        .execute(&insert_sql("2026-12-11 10:01:00", 200.0))
        .expect("insert 2");

    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("create snapshot");
    assert!(
        manifest.entries.iter().any(|e| e.path == ".seq"),
        "snapshot manifest must carry the sequence state (.seq)"
    );

    let (follower, fstate) = repl_engine(rdir.path(), ReplMode::Manual, Role::Replica, "follower");
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false).expect("install snapshot");
    assert_eq!(
        ids(&follower),
        vec![1, 2],
        "bootstrap carries committed rows"
    );
    assert!(
        rdir.path().join(".seq").exists(),
        "installed root must carry .seq"
    );

    fstate.set_role(Role::Leader).expect("promote follower");
    follower
        .execute(&insert_sql("2026-12-11 10:02:00", 300.0))
        .expect("insert after promotion");
    let got = ids(&follower);
    assert_eq!(got.len(), 3);
    assert!(
        got[2] > got[1],
        "snapshot-bootstrapped follower reissued id {} (max {})",
        got[2],
        got[1]
    );
}

// --- Issue 4: SeqAlloc logged on the locked commit path ---------------------

#[test]
fn serial_allocator_never_appends_to_wal_directly() {
    let dir = tempfile::tempdir().expect("dir");
    let (engine, _state) = repl_engine(dir.path(), ReplMode::Manual, Role::Leader, "leader");
    engine.execute(CREATE_SERIAL).expect("create serial");
    let before = engine.direct_wal_appends();
    engine
        .execute(&insert_sql("2026-12-11 10:00:00", 100.0))
        .expect("insert");
    assert_eq!(
        engine.direct_wal_appends(),
        before,
        "next_value must not call wal.append directly; SeqAlloc belongs in the locked batch"
    );
    // The batch that carried the row also carried the high-water, so
    // applied_seq covers every WAL record written by the statement.
    let state = engine.replication().expect("repl");
    let wal = state.wal().expect("wal");
    assert_eq!(
        state.applied_seq(),
        wal.last_seq(),
        "every WAL record must be covered by applied_seq after the statement"
    );
}

#[test]
fn failed_serial_batch_rolls_back_without_poisoning_the_node() {
    let dir = tempfile::tempdir().expect("dir");
    let (engine, _state) = repl_engine(dir.path(), ReplMode::Manual, Role::Leader, "leader");
    engine
        .execute("CREATE TABLE t2 (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    // A batch carrying a SeqAlloc plus an Append whose recorded start_row
    // is ahead of the physical count passes preflight but fails in apply.
    // It must roll back like a plain Append, not poison the leader with
    // OutcomeUnknown (the SeqAlloc writes no partitions).
    let bad = RecordKind::Batch {
        entries: vec![
            RecordKind::SeqAlloc {
                seq_id: 99,
                high_water: 1025,
            },
            RecordKind::Append {
                table: "t2".to_string(),
                date: Date::new(2026, 12, 11).expect("date"),
                start_row: 999,
                columns: vec![
                    ColumnData::Timestamp(vec![1765442400000000000]),
                    ColumnData::Float(vec![1.0]),
                ],
            },
        ],
    };
    let err = engine.log_and_apply(bad).expect_err("apply must fail");
    assert!(
        !matches!(err, Error::OutcomeUnknown(_)),
        "serial batch failure must not poison the node: {err:?}"
    );
    engine
        .execute("INSERT INTO t2 (ts, px) VALUES ('2026-12-11 10:00:00', 2.0)")
        .expect("node still writable after rollback");
}

// --- Issue 5: no reuse within one table lifetime ---------------------------

#[test]
fn drop_and_recreate_never_reuses_ids() {
    let dir = tempfile::tempdir().expect("dir");
    let (engine, _state) = repl_engine(dir.path(), ReplMode::Manual, Role::Leader, "leader");
    engine.execute(CREATE_SERIAL).expect("create serial");
    for i in 0..3 {
        engine
            .execute(&insert_sql(
                &format!("2026-12-11 10:0{}:00", i),
                100.0 + i as f64,
            ))
            .expect("insert");
    }
    let first = ids(&engine);

    engine.execute("DROP TABLE t").expect("drop");
    engine.execute(CREATE_SERIAL).expect("recreate");
    engine
        .execute(&insert_sql("2026-12-11 11:00:00", 400.0))
        .expect("insert after recreate");
    let second = ids(&engine);
    assert_eq!(second.len(), 1);
    assert!(
        second[0] > *first.iter().max().expect("first ids"),
        "recreated table reused id {} from the dropped generation {first:?}",
        second[0]
    );
}

/// A whole-root backup copied while inserts are in flight still carries a
/// complete `.seq` (atomic temp+rename): restoring and continuing must not
/// reissue any id that existed at the backup point (review issue 3).
#[test]
fn serial_backup_during_writes_restore_no_duplicate() {
    fn copy_tree(src: &Path, dst: &Path) {
        std::fs::create_dir_all(dst).expect("mkdir");
        for entry in std::fs::read_dir(src).expect("read_dir") {
            let entry = entry.expect("entry");
            let to = dst.join(entry.file_name());
            if entry.path().is_dir() {
                copy_tree(&entry.path(), &to);
            } else {
                // `.seq` is atomically renamed; a transient `.tmp` or a
                // file replaced between listing and copy is not data.
                let _ = std::fs::copy(entry.path(), &to);
            }
        }
    }

    let dir = tempfile::tempdir().expect("dir");
    let backup = tempfile::tempdir().expect("backup");
    let state = ReplState::new(
        dir.path().to_path_buf(),
        ReplConfig {
            node_id: "leader".into(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let engine = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine.execute(CREATE_SERIAL).expect("create serial");
    engine
        .execute(&insert_sql("2026-12-11 09:00:00", 100.0))
        .expect("seed insert");

    let stop = Arc::new(AtomicBool::new(false));
    let writer = Arc::clone(&engine);
    let writer_stop = Arc::clone(&stop);
    let handle = std::thread::spawn(move || {
        let mut i = 0u32;
        while !writer_stop.load(Ordering::Relaxed) {
            let ts = format!("2026-12-11 10:{:02}:{:02}", i / 60 % 60, i % 60);
            let _ = writer.execute(&insert_sql(&ts, 200.0 + i as f64));
            i += 1;
        }
    });

    // Copy the live data directory while the writer is active.
    std::thread::sleep(Duration::from_millis(30));
    copy_tree(dir.path(), backup.path());
    stop.store(true, Ordering::Relaxed);
    handle.join().expect("writer thread");
    drop(engine);
    drop(state);

    // The backup may hold a torn WAL tail, but `.seq` is always complete.
    // Replaying/reopening must continue the sequence past every id that
    // existed at the backup point.
    let (restored, _rst) = repl_engine(backup.path(), ReplMode::Manual, Role::Leader, "leader");
    let before = ids(&restored);
    assert!(!before.is_empty(), "backup must carry the seeded row");
    let max_before = *before.iter().max().expect("max backed-up id");
    restored
        .execute(&insert_sql("2026-12-11 12:00:00", 999.0))
        .expect("insert after restore");
    let got = ids(&restored);
    assert_eq!(got.len(), before.len() + 1);
    assert!(
        *got.iter().max().expect("max restored id") > max_before,
        "restored tree reused an id from the backup point (max {max_before})"
    );
}

#[test]
fn crash_after_seq_persisted_never_reuses_ids() {
    let dir = tempfile::tempdir().expect("dir");
    let (engine, _state) = repl_engine(dir.path(), ReplMode::Manual, Role::Leader, "leader");
    engine.execute(CREATE_SERIAL).expect("create serial");
    let seq = engine
        .sequence_id_for("t", "id")
        .expect("serial column sequence");
    // Simulate a crash after `.seq` was written but before the WAL record
    // carrying this high-water reached disk: the durable mark is authoritative.
    // Write the file directly (the in-memory test hook is not durable).
    std::fs::write(dir.path().join(".seq"), format!("{seq}\t5000\n")).expect("write .seq");
    drop(engine);

    let (engine, _state) = repl_engine(dir.path(), ReplMode::Manual, Role::Leader, "leader");
    engine
        .execute(&insert_sql("2026-12-11 10:00:00", 100.0))
        .expect("insert after crash");
    let got = ids(&engine);
    assert_eq!(got.len(), 1);
    assert!(
        got[0] >= 5000,
        "id {} reused a value at/below the durable high-water 5000",
        got[0]
    );
}

/// The mark of a new block is logged even when the statement that
/// reserved it fails, because later rows use ids from that block.
#[test]
fn a_failed_statement_does_not_lose_its_block_mark() {
    let dir = tempfile::tempdir().expect("dir");
    let (engine, state) = repl_engine(dir.path(), ReplMode::Manual, Role::Leader, "leader");
    engine.execute(CREATE_SERIAL).expect("create");
    engine
        .execute(&insert_sql("2026-12-10 10:00:00", 1.0))
        .expect("first insert");
    let marks = |state: &Arc<ReplState>| {
        let wal = state.wal().expect("wal");
        let mut marks = Vec::new();
        for seq in wal.first_seq().max(1)..=wal.last_seq() {
            let record = wal.read_at(seq).expect("read").expect("record");
            let entries = match record.kind {
                RecordKind::Batch { entries } => entries,
                other => vec![other],
            };
            for entry in entries {
                if let RecordKind::SeqAlloc { seq_id, high_water } = entry {
                    marks.push((seq_id, high_water));
                }
            }
        }
        marks
    };
    let (seq_id, _) = marks(&state)[0];
    engine
        .close_partition("t", Date::new(2026, 12, 10).expect("date"))
        .expect("close");
    engine.set_sequence_next_for_test(seq_id, 5000);
    engine
        .execute(&insert_sql("2026-12-10 11:00:00", 2.0))
        .expect_err("closed partition");
    // A write that fails while being logged and applied, with the new
    // block's mark still waiting to be logged.
    engine
        .log_and_apply(RecordKind::Append {
            table: "t".to_string(),
            date: Date::new(2026, 12, 12).expect("date"),
            start_row: 999,
            columns: vec![
                ColumnData::Int(vec![1]),
                ColumnData::Timestamp(vec![1_765_530_000_000_000_000]),
                ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
                ColumnData::Float(vec![1.0]),
            ],
        })
        .expect_err("start row is past the end");
    engine
        .execute(&insert_sql("2026-12-11 10:00:00", 3.0))
        .expect("insert");
    let last = *ids(&engine).last().expect("id");
    assert!(last > 5000, "the failed statement used part of the block");
    let logged = marks(&state).iter().map(|m| m.1).max().expect("mark");
    assert!(
        logged > last,
        "id {last} is above every logged mark {logged}"
    );
}
