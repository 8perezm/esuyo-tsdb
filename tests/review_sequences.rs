//! `.seq` must hold a serial high-water mark before anything relies on it,
//! including after a failed write of the file.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    set_sync_dir_fault, Database, Engine, EngineOptions, LogRecord, QueryResult, RecordKind,
    ReplConfig, ReplState, Value,
};

static SERIAL_LOCK: Mutex<()> = Mutex::new(());

const CREATE_SERIAL: &str = "CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE)";
const INSERT_AUTO: &str = "INSERT INTO t (ts, sym, px) VALUES ('2026-12-11 10:00:00', 'AUTO', 1.0)";
const INSERT_AUTO2: &str =
    "INSERT INTO t (ts, sym, px) VALUES ('2026-12-11 11:00:00', 'AUTO', 2.0)";
// Explicit-id seed: creates the partition (so later strict dir syncs on
// the INSERT path cannot fail before the allocator runs) without
// consuming any sequence value.
const INSERT_SEED: &str =
    "INSERT INTO t (id, ts, sym, px) VALUES (999999, '2026-12-11 09:00:00', 'SEED', 0.0)";

fn open(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match Database::lock_data_dir(root) {
            Ok(guard) => {
                drop(guard);
                break;
            }
            Err(e) => assert!(Instant::now() < deadline, "data dir stayed locked: {e}"),
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: "leader".to_string(),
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

fn auto_ids(engine: &Engine) -> Vec<i64> {
    match engine
        .execute("SELECT id FROM t WHERE sym = 'AUTO' ORDER BY ts")
        .expect("select auto ids")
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

fn seq_lines(root: &Path) -> Vec<(u64, i64)> {
    let text = std::fs::read_to_string(root.join(".seq")).expect("read .seq");
    text.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            let (id, hi) = l.split_once('\t').expect(".seq line");
            (id.parse().expect("seq id"), hi.parse().expect("high water"))
        })
        .collect()
}

/// Leader allocator path: a persist failure inside `next_value` must not
/// let a later retry hand out values from a block whose high-water was
/// never durably persisted (nor logged as `SeqAlloc`).
#[test]
fn next_value_persist_failure_then_rename_revert_duplicates_serial() {
    let _serial = SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = open(&root);
    engine.execute(CREATE_SERIAL).expect("create");
    engine.execute(INSERT_SEED).expect("seed explicit row");

    // Fail the `.seq` persist (temp+fsync+rename succeed; the strict
    // parent-dir sync after the rename fails) during the first
    // auto-allocation. The INSERT must fail and hand out nothing.
    set_sync_dir_fault(true);
    let failed = engine.execute(INSERT_AUTO);
    set_sync_dir_fault(false);
    assert!(
        failed.is_err(),
        "insert with failing .seq dir-sync must fail, got {failed:?}"
    );

    // Simulate power loss reverting the failed persist's rename: the
    // directory entry was never journaled, so `.seq` reverts to absent.
    let _ = std::fs::remove_file(root.join(".seq"));

    // Retry against the still-running engine: correct behaviour
    // re-persists the block high-water before hand-out.
    engine.execute(INSERT_AUTO).expect("retry insert");
    let after_retry = auto_ids(&engine);
    assert_eq!(after_retry.len(), 1, "exactly one auto row so far");

    drop(state);
    drop(engine);
    let (engine, _state) = open(&root);
    engine.execute(INSERT_AUTO2).expect("insert after restart");
    let final_ids = auto_ids(&engine);
    assert_eq!(final_ids.len(), 2);
    assert!(
        final_ids[1] > final_ids[0],
        "serial value {} was handed out twice (ids {final_ids:?}); \
         the unpersisted block reservation was lost across restart",
        final_ids[1]
    );
}

/// Follower/replay `observe` path: a persist failure must abort the
/// apply *and* be retried on re-apply of the same record. Counting the
/// record applied while `.seq` was never persisted loses the
/// high-water once a checkpoint advances the replay floor past the
/// `SeqAlloc` (replay then skips it as on-disk).
#[test]
fn observe_persist_failure_retry_skips_repersist() {
    let _serial = SERIAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = open(&root);
    engine.execute(CREATE_SERIAL).expect("create");
    engine.execute(INSERT_SEED).expect("seed explicit row");
    engine.execute(INSERT_AUTO).expect("first auto insert");
    assert_eq!(auto_ids(&engine), vec![1]);

    let lines = seq_lines(&root);
    assert_eq!(lines.len(), 1, ".seq must hold one sequence: {lines:?}");
    let (seq_id, hi0) = lines[0];
    assert_eq!(hi0, 1025, "first block reservation is [1, 1025)");

    // A committed SeqAlloc raising the high-water to 5000 (as a follower
    // would receive it in the leader's batch).
    let rec = LogRecord::new(
        state.applied_seq() + 1,
        state.term(),
        RecordKind::SeqAlloc {
            seq_id,
            high_water: 5000,
        },
    );

    set_sync_dir_fault(true);
    let failed = engine.apply_log_record(&rec);
    set_sync_dir_fault(false);
    assert!(
        failed.is_err(),
        "SeqAlloc apply with failing .seq dir-sync must fail, got {failed:?}"
    );

    // Simulate power loss reverting the failed write's rename: the file
    // goes back to the pre-SeqAlloc content.
    std::fs::write(root.join(".seq"), format!("{seq_id}\t{hi0}\n")).expect("revert .seq");

    // Re-delivery of the same record must now persist and succeed.
    engine
        .apply_log_record(&rec)
        .expect("retried SeqAlloc apply");

    // Checkpoint past the SeqAlloc (a real DELETE): persisted
    // applied/synced now cover rec.seq, so restart replay will not
    // revisit the SeqAlloc.
    engine
        .execute("DELETE FROM t WHERE sym = 'SEED'")
        .expect("delete seed (checkpoint)");
    drop(state);
    drop(engine);

    let (engine, _state) = open(&root);
    engine.execute(INSERT_AUTO2).expect("insert after restart");
    let ids = auto_ids(&engine);
    assert_eq!(ids, vec![1, ids[1]], "first auto id must survive restart");
    assert!(
        ids[1] >= 5000,
        "post-restart id {} reissues values below the acked SeqAlloc \
         high-water 5000 (ids {ids:?})",
        ids[1]
    );
}
