//! Chunked replicated DELETE (p99 fix): successor bitmaps ship as
//! `DeleteBegin`/`DeleteChunk` records ahead of the write gate and
//! only the small `DeleteCommitMarker` is logged under it. These
//! tests pin multi-chunk convergence + replay across restart (manual
//! WAL), the WAL shape of the protocol, and abort-after-seal cleanup.

#![cfg(feature = "server")]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::record::RecordKind;
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    arm_delete_pause_for, delete_pause_reached, release_delete_pause, AckMode, Engine,
    EngineOptions, QueryResult, ReplConfig, ReplState,
};

static PAUSE_LOCK: Mutex<()> = Mutex::new(());

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ack_mode: AckMode::Local,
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

async fn serve(
    engine: Arc<Engine>,
    state: Arc<ReplState>,
    secret: &[u8],
    follow: Option<String>,
) -> NodeHandle {
    start_node(
        engine,
        state,
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret.to_vec()),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: follow,
        },
    )
    .await
    .expect("node")
}

fn count(engine: &Engine, table: &str) -> i64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .expect("count")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

fn wait_seq(state: &ReplState, seq: u64, what: &str) {
    assert!(
        state.wait_for_seq(seq, Duration::from_secs(30)),
        "{what} did not reach seq {seq}: {:?}",
        state.status_rows()
    );
}

/// Kinds present in the leader WAL in `(from, to]`.
fn wal_kinds(state: &ReplState, from: u64, to: u64) -> Vec<RecordKind> {
    let wal = state.wal().expect("wal");
    let mut out = Vec::new();
    for seq in (from + 1)..=to {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            out.push(rec.kind);
        }
    }
    out
}

/// A DELETE whose bitmap exceeds one 32 KiB chunk ships as
/// Begin + >=2 Chunks + Marker (never a legacy DeleteCommit), the
/// follower converges, and both nodes reproduce the delete from
/// their own WALs after restart.
#[tokio::test(flavor = "multi_thread")]
async fn multi_chunk_delete_converges_and_replays() {
    let secret = b"chunked-delete-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    // 300k rows => 37_500-byte bitmap > one 32 KiB chunk.
    const ROWS: usize = 300_000;
    for base in (0..ROWS).step_by(2_000) {
        let mut sql = String::from("INSERT INTO trades VALUES ");
        for i in base..(base + 2_000).min(ROWS) {
            if i > base {
                sql.push_str(", ");
            }
            sql.push_str(&format!(
                "('2026-12-11 10:00:00', 'S{}', {})",
                i % 4,
                i as f64
            ));
        }
        leader.execute(&sql).expect("seed batch");
    }
    assert_eq!(count(&leader, "trades"), ROWS as i64);

    let leader_node = serve(Arc::clone(&leader), Arc::clone(&lstate), &secret, None).await;
    let laddr = leader_node.repl_addr().unwrap().to_string();
    let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert!(fstate.set_leader_addr(Some(laddr.clone())).is_ok());
    let fnode = serve(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        &secret,
        Some(laddr.clone()),
    )
    .await;
    wait_seq(&fstate, lstate.applied_seq(), "follower (seed)");
    assert_eq!(count(&follower, "trades"), ROWS as i64);

    let seeded_seq = lstate.applied_seq();
    let deleted = match leader.execute("DELETE FROM trades WHERE sym = 'S2'") {
        Ok(QueryResult::Command { rows_affected, .. }) => rows_affected,
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(deleted, (ROWS / 4) as u64);
    let after = lstate.applied_seq();
    wait_seq(&fstate, after, "follower (chunked delete)");
    assert_eq!(count(&leader, "trades"), (ROWS * 3 / 4) as i64);
    assert_eq!(count(&follower, "trades"), (ROWS * 3 / 4) as i64);

    // WAL shape: exactly one Begin and Marker, at least two Chunks,
    // and no legacy single-record DeleteCommit for this statement.
    let kinds = wal_kinds(&lstate, seeded_seq, after);
    let n_begin = kinds
        .iter()
        .filter(|k| matches!(k, RecordKind::DeleteBegin { .. }))
        .count();
    let n_chunk = kinds
        .iter()
        .filter(|k| matches!(k, RecordKind::DeleteChunk { .. }))
        .count();
    let n_marker = kinds
        .iter()
        .filter(|k| matches!(k, RecordKind::DeleteCommitMarker { .. }))
        .count();
    let n_legacy = kinds
        .iter()
        .filter(|k| matches!(k, RecordKind::DeleteCommit { .. }))
        .count();
    assert_eq!(n_begin, 1, "kinds: {kinds:?}");
    assert!(
        n_chunk >= 2,
        "expected multi-chunk shipping, kinds: {kinds:?}"
    );
    assert_eq!(n_marker, 1, "kinds: {kinds:?}");
    assert_eq!(n_legacy, 0, "chunked delete must not log DeleteCommit");

    // Restart both nodes: each replays Begin/Chunks/Marker from its
    // own WAL and must reproduce the delete unaided.
    fnode.shutdown();
    leader_node.shutdown();
    // #617: cold-restart shape -- release the writer claim before
    // drop/reopen (detached tasks may still hold Arc<Engine>).
    follower.abandon_replication();
    drop(follower);
    drop(fstate);
    leader.abandon_replication();
    drop(leader);
    drop(lstate);
    let (leader2, lstate2) = repl_engine(ldir.path(), Role::Leader, "leader");
    assert_eq!(
        count(&leader2, "trades"),
        (ROWS * 3 / 4) as i64,
        "leader replay lost the chunked delete"
    );
    let (follower2, _fstate2) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert_eq!(
        count(&follower2, "trades"),
        (ROWS * 3 / 4) as i64,
        "follower replay lost the chunked delete"
    );
    drop(leader2);
    drop(lstate2);
    drop(follower2);
}

/// A seal landing between the scan and the commit marker fences the
/// first DELETE attempt: its chunked staging is discarded with a
/// logged `DeleteAbort` (rows intact at that point). Since #465 the
/// server then retries the DELETE internally against the new layout,
/// so the client sees one successful DELETE (applied exactly once)
/// and the log holds abort-then-marker for the two attempts.
#[test]
fn seal_after_scan_aborts_with_logged_delete_abort() {
    let _g = PAUSE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("dir");
    let (engine, state) = repl_engine(dir.path(), Role::Leader, "leader");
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
    let seeded_seq = state.applied_seq();

    arm_delete_pause_for("t");
    let eng = Arc::clone(&engine);
    let worker = std::thread::spawn(move || eng.execute("DELETE FROM t WHERE sym = 'A'"));
    let deadline = Instant::now() + Duration::from_secs(15);
    while !delete_pause_reached() {
        assert!(Instant::now() < deadline, "pause never reached");
        std::thread::sleep(Duration::from_millis(1));
    }
    engine
        .execute("SEAL TABLE t")
        .expect("seal while delete paused");
    release_delete_pause();
    let res = worker.join().expect("worker");
    match res {
        Ok(QueryResult::Command { rows_affected, .. }) => {
            assert_eq!(
                rows_affected, 4,
                "internal retry deletes exactly the A rows"
            );
        }
        other => panic!("seal racing the scan must succeed internally (#465): {other:?}"),
    }
    assert_eq!(
        count(&engine, "t"),
        0,
        "retried delete removed its rows once"
    );

    let kinds = wal_kinds(&state, seeded_seq, state.applied_seq());
    assert!(
        kinds
            .iter()
            .any(|k| matches!(k, RecordKind::DeleteAbort { .. })),
        "fenced first attempt must log a DeleteAbort, kinds: {kinds:?}"
    );
    assert!(
        kinds
            .iter()
            .any(|k| matches!(k, RecordKind::DeleteCommitMarker { .. })),
        "internal retry must log a DeleteCommitMarker, kinds: {kinds:?}"
    );

    // A further DELETE against the sealed layout is a no-op success.
    let deleted = match engine.execute("DELETE FROM t WHERE sym = 'A'") {
        Ok(QueryResult::Command { rows_affected, .. }) => rows_affected,
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(deleted, 0);
    assert_eq!(count(&engine, "t"), 0);
}

fn sum_px(engine: &Engine, table: &str) -> f64 {
    match engine
        .execute(&format!("SELECT SUM(px) FROM {table}"))
        .expect("sum")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Float(v)) => *v,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

/// Cross-feature convergence after the kind renumbering: a
/// multi-chunk DELETE over a table carrying an UPDATE overlay,
/// followed by VACUUM, replays from the leader WAL onto a fresh
/// replica with identical visible state at every stage — the
/// chunked tombstone publish, the overlay bake at vacuum, and the
/// generation flip must all agree.
#[test]
fn chunked_delete_with_update_overlay_then_vacuum_converges() {
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    // 300k rows => 37_500-byte bitmap > one 32 KiB chunk.
    const ROWS: usize = 300_000;
    for base in (0..ROWS).step_by(2_000) {
        let mut sql = String::from("INSERT INTO trades VALUES ");
        for i in base..(base + 2_000).min(ROWS) {
            if i > base {
                sql.push_str(", ");
            }
            sql.push_str(&format!(
                "('2026-12-11 10:00:00', 'S{}', {})",
                i % 4,
                i as f64
            ));
        }
        leader.execute(&sql).expect("seed batch");
    }
    // UPDATE overlay on the tail rows (some later deleted, some kept).
    leader
        .execute("UPDATE trades SET px = px + 1000000 WHERE px >= 299900")
        .expect("update overlay");
    // Chunked DELETE (multi-chunk bitmap) over the overlaid table.
    let deleted = match leader.execute("DELETE FROM trades WHERE sym = 'S2'") {
        Ok(QueryResult::Command { rows_affected, .. }) => rows_affected,
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(deleted, (ROWS / 4) as u64);
    leader
        .execute("VACUUM TABLE trades FOR DATE '2026-12-11'")
        .expect("vacuum");

    // Wait for the leader's background vacuum publish (pointers GC'd).
    let lpart = ldir.path().join("2026.12.11").join("trades");
    let deadline = Instant::now() + Duration::from_secs(30);
    while lpart.join(".deleted").exists() || lpart.join(".updated").exists() {
        assert!(
            Instant::now() < deadline,
            "leader vacuum did not publish in time"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let expected_count = count(&leader, "trades");
    let expected_sum = sum_px(&leader, "trades");
    assert_eq!(expected_count, (ROWS * 3 / 4) as i64);

    // Replay the whole leader WAL onto a fresh replica.
    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 100_000).expect("read leader wal");
    assert!(
        records
            .iter()
            .any(|r| matches!(r.kind, RecordKind::DeleteChunk { .. })),
        "expected chunked delete records in leader WAL"
    );
    assert!(
        records
            .iter()
            .any(|r| matches!(r.kind, RecordKind::UpdateCommit { .. })),
        "expected UpdateCommit in leader WAL"
    );
    assert!(
        records
            .iter()
            .any(|r| matches!(r.kind, RecordKind::VacuumPartition { .. })),
        "expected VacuumPartition in leader WAL"
    );
    let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    for rec in &records {
        replica.apply_log_record(rec).expect("replica replay");
    }
    // Replica vacuum is background too: wait for its publish, then
    // compare visible state (count + overlay-baked sum).
    let rpart = rdir.path().join("2026.12.11").join("trades");
    let deadline = Instant::now() + Duration::from_secs(30);
    while rpart.join(".deleted").exists() || rpart.join(".updated").exists() {
        assert!(
            Instant::now() < deadline,
            "replica vacuum did not publish in time"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(count(&replica, "trades"), expected_count);
    assert_eq!(sum_px(&replica, "trades"), expected_sum);
}
