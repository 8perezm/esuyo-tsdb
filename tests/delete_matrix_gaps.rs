//! Design obligations that the current implementation does not meet.
//! These are kept as `#[ignore]`d, executable specifications: unignore
//! them after the fix lands and they become regression tests.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    arm_delete_pause_for, delete_pause_reached, release_delete_pause, Database, Date, Engine,
    EngineOptions, ReplConfig, ReplState,
};

static PAUSE_LOCK: Mutex<()> = Mutex::new(());

fn repl(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let _ = Database::lock_data_dir(root);
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: "gap-leader".into(),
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
    .expect("engine");
    (Arc::new(engine), state)
}

fn seed(engine: &Engine) {
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    for i in 0..4 {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{i:02}:00', 'A', {})",
                i as f64
            ))
            .expect("insert");
    }
}

fn wait_for_pause() {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !delete_pause_reached() {
        assert!(Instant::now() < deadline, "pause never reached");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// §8.1 requires a `DeleteBegin` (and chunk records) before the scan so a
/// follower can fence at Begin and a leader crash mid-scan leaves a
/// registry entry to abort on recovery. Today the executor emits a single
/// `DeleteCommit` at the end, so no record exists while the scan runs.
/// Fix: add DeleteBegin/DeleteChunk/DeleteAbort kinds, register them in
/// `apply_kind_locked`, and log Begin before the scan (with fence check #1)
/// and Abort on cancel/SEAL.
#[test]
#[ignore = "no DeleteBegin record: replicated DELETE emits only DeleteCommit"]
fn delete_begin_is_durable_before_the_scan() {
    let _g = PAUSE_LOCK.lock().expect("pause lock");
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl(dir.path());
    seed(&engine);
    let before = state.wal().expect("wal").last_seq();

    arm_delete_pause_for("t");
    let eng = Arc::clone(&engine);
    let worker = std::thread::spawn(move || eng.execute("DELETE FROM t WHERE sym = 'A'"));
    wait_for_pause();
    let during = state.wal().expect("wal").last_seq();
    release_delete_pause();
    let _ = worker.join().expect("worker");

    assert!(
        during > before,
        "DeleteBegin must be in the WAL before the scan starts"
    );
}

/// §8.4.6: a SEAL arriving between DeleteBegin and DeleteCommit must be
/// preceded by a logged `DeleteAbort` so recovery can discard the open
/// DELETE even when the leader dies before the abort reaches the client.
/// Today the seal wins via the commit-time descriptor recheck and no
/// abort record exists. Fix: open-delete registry check in `repl_seal`
/// and an `[DeleteAbort, SealPartition]` batch under the write lock/gate,
/// plus startup abort of open DELETEs whose Begin descriptor moved.
#[test]
#[ignore = "no DeleteAbort record: seal wins via commit-time recheck only"]
fn seal_between_begin_and_commit_logs_delete_abort() {
    let _g = PAUSE_LOCK.lock().expect("pause lock");
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl(dir.path());
    seed(&engine);
    let before = state.wal().expect("wal").last_seq();

    arm_delete_pause_for("t");
    let eng = Arc::clone(&engine);
    let worker = std::thread::spawn(move || eng.execute("DELETE FROM t WHERE sym = 'A'"));
    wait_for_pause();
    assert!(engine.execute("SEAL TABLE t").is_ok());
    release_delete_pause();
    let res = worker.join().expect("worker");
    assert!(res.is_err(), "the seal must abort the DELETE");

    let after = state.wal().expect("wal").last_seq();
    assert_eq!(
        after,
        before + 2,
        "expected a logged DeleteAbort followed by SealPartition"
    );
}

/// One `DeleteCommit` carries every bitmap; the replication frame cap is
/// 256 MiB (≈2.1 billion deleted rows of bits). Past that the record
/// cannot be framed at all, and there is no chunking fallback.
/// Fix: emit `DeleteChunk` records (max payload per chunk) and keep the
/// marker metadata-only, as §8.1 specifies; then this encoded marker
/// must stay far below the cap. Ignored because it allocates >256 MiB.
#[test]
#[ignore = "DeleteCommit is a single unbounded record; no DeleteChunk fallback exists"]
fn delete_commit_beyond_frame_cap_is_chunked() {
    use esuyo_tsdb::repl::record::{encode_payload, DeletePartitionCommit, RecordKind};

    let cap = 256 * 1024 * 1024;
    let bitmap = vec![0u8; cap + 1];
    let kind = RecordKind::DeleteCommit {
        txid: 1,
        table: "t".to_string(),
        schema_version: 1,
        now_ns: 0,
        partitions: vec![DeletePartitionCommit {
            date: Date::new(2026, 12, 11).expect("date"),
            layout: Default::default(),
            snapshot_end: (bitmap.len() * 8) as u64,
            deleted_count: 0,
            bitmap,
        }],
    };
    let encoded = encode_payload(&kind).expect("encode DeleteCommit");
    assert!(
        encoded.len() < cap,
        "the marker must be chunked below the replication frame cap"
    );
}
