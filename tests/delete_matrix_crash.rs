//! DELETE crash matrix (design §18), driven through the fault hooks at
//! every durable step. Each case restarts the engine and compares exact
//! rows, not just a count, so a partial roll-forward cannot hide behind an
//! aggregate. The replicated cases check the leader and a WAL-fed follower.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use esuyo_tsdb::cluster::set_seal_fault;
use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    arm_delete_pause_for, delete_fault_checkpoint_disarm, delete_pause_reached,
    release_delete_pause, set_delete_fault, CancelToken, Database, Engine, EngineOptions,
    QueryResult, ReplConfig, ReplState, DELETE_FAULT_AFTER_FLIPS, DELETE_FAULT_AFTER_JOURNAL,
    DELETE_FAULT_AFTER_PUBLISH, DELETE_FAULT_AFTER_STAGING, DELETE_FAULT_BEFORE_APPLY_PUBLISH,
    DELETE_FAULT_BEFORE_JOURNAL_FSYNC, DELETE_FAULT_BETWEEN_FLIPS,
};

// The hooks are process-global one-shots; serialise tests in this binary.
static FAULT_LOCK: Mutex<()> = Mutex::new(());

fn arm(point: u32) {
    set_delete_fault(point);
}

fn disarm() {
    delete_fault_checkpoint_disarm();
    release_delete_pause();
}

fn standalone(root: &Path) -> Engine {
    Engine::open(root).expect("open standalone engine")
}

fn repl(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let _ = Database::lock_data_dir(root);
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
    .expect("open replicated engine");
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

fn run(engine: &Engine, sql: &str) -> QueryResult {
    engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn count(engine: &Engine) -> i64 {
    match run(engine, "SELECT COUNT(*) FROM t") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            other => panic!("unexpected count row {other:?}"),
        },
        other => panic!("unexpected count result {other:?}"),
    }
}

/// Deterministic full row set. Ordering makes a partial delete (one
/// partition flipped, the other missed) visible as a diff.
fn exact_rows(engine: &Engine) -> Vec<String> {
    match run(engine, "SELECT ts, sym, px FROM t ORDER BY ts, sym, px") {
        QueryResult::Rows(rs) => rs.to_text_rows().iter().map(|r| format!("{r:?}")).collect(),
        other => panic!("unexpected row result {other:?}"),
    }
}

fn seed(engine: &Engine) {
    run(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    for i in 0..4 {
        run(
            engine,
            &format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{i:02}:00', 'A', {})",
                100.0 + i as f64
            ),
        );
        run(
            engine,
            &format!(
                "INSERT INTO t VALUES ('2026-12-12 10:{i:02}:00', 'B', {})",
                200.0 + i as f64
            ),
        );
    }
    assert_eq!(count(engine), 8);
}

fn pointer_files(root: &Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for date in ["2026.12.11", "2026.12.12"] {
        let p = root.join(date).join("t").join(".deleted");
        if p.exists() {
            out.push(p);
        }
    }
    out
}

#[test]
fn scan_cancel_deletes_nothing_after_restart() {
    let _g = FAULT_LOCK.lock().expect("fault lock");
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(standalone(dir.path()));
    seed(&engine);
    let before = exact_rows(&engine);

    let token = Arc::new(CancelToken::new());
    arm_delete_pause_for("t");
    let eng = Arc::clone(&engine);
    let tok = Arc::clone(&token);
    let worker =
        std::thread::spawn(move || eng.execute_with_cancel("DELETE FROM t WHERE sym = 'A'", tok));
    let deadline = Instant::now() + Duration::from_secs(15);
    while !delete_pause_reached() {
        assert!(Instant::now() < deadline, "DELETE never reached the pause");
        std::thread::sleep(Duration::from_millis(1));
    }
    token.cancel();
    let res = worker.join().expect("DELETE worker");
    disarm();
    assert!(res.is_err(), "a cancel mid-scan must abort the DELETE");

    drop(engine);
    let reopened = standalone(dir.path());
    assert_eq!(
        exact_rows(&reopened),
        before,
        "cancelled DELETE deleted rows"
    );
    assert!(pointer_files(dir.path()).is_empty());
}

#[test]
fn pre_marker_standalone_faults_delete_nothing() {
    let _g = FAULT_LOCK.lock().expect("fault lock");
    for point in [
        DELETE_FAULT_AFTER_STAGING,
        DELETE_FAULT_BEFORE_JOURNAL_FSYNC,
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = standalone(dir.path());
        seed(&engine);
        let before = exact_rows(&engine);

        arm(point);
        let res = engine.execute("DELETE FROM t WHERE sym = 'A'");
        disarm();
        assert!(res.is_err(), "fault {point} must abort the statement");

        drop(engine);
        let reopened = standalone(dir.path());
        assert_eq!(
            exact_rows(&reopened),
            before,
            "pre-marker fault {point} deleted rows"
        );
        assert!(
            pointer_files(dir.path()).is_empty(),
            "pre-marker fault {point} published a pointer"
        );
        for date in ["2026.12.11", "2026.12.12"] {
            let part = dir.path().join(date).join("t");
            let leftovers: Vec<_> = std::fs::read_dir(&part)
                .expect("partition dir")
                .flatten()
                .filter(|e| {
                    let n = e.file_name();
                    let n = n.to_string_lossy();
                    n.starts_with(".del-") || n == ".tx"
                })
                .map(|e| e.file_name().to_string_lossy().to_string())
                .collect();
            assert!(
                leftovers.is_empty(),
                "pre-marker fault {point} left staging {leftovers:?}"
            );
        }
    }
}

#[test]
fn post_marker_standalone_faults_roll_forward_every_partition() {
    let _g = FAULT_LOCK.lock().expect("fault lock");
    for point in [
        DELETE_FAULT_AFTER_JOURNAL,
        DELETE_FAULT_BETWEEN_FLIPS,
        DELETE_FAULT_AFTER_FLIPS,
        DELETE_FAULT_AFTER_PUBLISH,
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = standalone(dir.path());
        seed(&engine);

        arm(point);
        let err = engine.execute("DELETE FROM t").expect_err("injected fault");
        disarm();
        let msg = err.to_string();
        assert!(
            msg.contains("committed"),
            "post-marker fault {point} must surface as outcome-unknown, got {msg}"
        );

        drop(engine);
        let reopened = standalone(dir.path());
        assert_eq!(
            count(&reopened),
            0,
            "post-marker fault {point} lost the delete"
        );
        assert_eq!(
            pointer_files(dir.path()).len(),
            2,
            "post-marker fault {point} did not flip both partitions"
        );
        drop(reopened);
        let again = standalone(dir.path());
        assert_eq!(
            count(&again),
            0,
            "post-marker fault {point} was not idempotent on a second restart"
        );
    }
}

#[test]
fn torn_bitmap_in_committed_pointer_is_a_hard_open_error() {
    let _g = FAULT_LOCK.lock().expect("fault lock");
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = standalone(dir.path());
    seed(&engine);
    let deleted = match run(&engine, "DELETE FROM t WHERE sym = 'A'") {
        QueryResult::Command { rows_affected, .. } => rows_affected,
        other => panic!("unexpected DELETE {other:?}"),
    };
    assert_eq!(deleted, 4);
    drop(engine);

    let part = dir.path().join("2026.12.11").join("t");
    let pointer_path = part.join(".deleted");
    let pointer = std::fs::read_to_string(&pointer_path).expect("pointer");
    let txid = pointer
        .split_whitespace()
        .nth(1)
        .expect("txid field in pointer");
    let bitmap = part.join(format!(".del-{txid}.bm"));
    let mut bytes = std::fs::read(&bitmap).expect("bitmap");
    bytes[0] ^= 0xff; // CRC / popcount now disagree with the pointer
    std::fs::write(&bitmap, bytes).expect("corrupt bitmap");

    assert!(
        Engine::open(dir.path()).is_err(),
        "a committed pointer with a torn bitmap must fail open loudly"
    );
    // The evidence is preserved: no silent un-delete, no GC of the file
    // that an operator may restore from a replica.
    assert!(pointer_path.exists(), "pointer was silently dropped");
    assert!(bitmap.exists(), "committed bitmap was silently dropped");
}

/// §18 "during vacuum copy" / "during vacuum flip window". Vacuum is
/// reached through vacuum-on-seal (§9.1): seal rewrites survivors into a
/// new generation. Point 3 is after the new generation is built but
/// before the `CURRENT` flip; point 4 is just after the flip. Both must
/// converge to exactly the post-DELETE rows, never tombstoned corpses
/// and never a resurrected row.
#[test]
fn vacuum_on_seal_crash_around_flip_keeps_delete_exact() {
    let _g = FAULT_LOCK.lock().expect("fault lock");
    for point in [3u32, 4u32] {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = standalone(dir.path());
        run(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
        );
        for i in 0..4 {
            run(
                &engine,
                &format!(
                    "INSERT INTO t VALUES ('2026-12-11 10:{i:02}:00', 'A', {})",
                    100.0 + i as f64
                ),
            );
            run(
                &engine,
                &format!(
                    "INSERT INTO t VALUES ('2026-12-11 11:{i:02}:00', 'B', {})",
                    200.0 + i as f64
                ),
            );
        }
        assert_eq!(
            run(&engine, "DELETE FROM t WHERE sym = 'A'"),
            QueryResult::Command {
                tag: "DELETE".to_string(),
                rows_affected: 4
            }
        );
        let expected = exact_rows(&engine);
        assert_eq!(expected.len(), 4);
        drop(engine);

        set_seal_fault(point);
        let crashed = standalone(dir.path());
        let res = crashed.execute("SEAL TABLE t FOR DATE '2026-12-11'");
        assert!(res.is_err(), "seal fault {point} must abort the seal");
        set_seal_fault(0);
        drop(crashed);

        let reopened = standalone(dir.path());
        assert_eq!(
            exact_rows(&reopened),
            expected,
            "seal-crash at point {point} changed the deleted row set"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn replicated_delete_restart_exact_rows_on_leader_and_follower() {
    let secret = b"delete-matrix-crash".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl(ldir.path(), Role::Leader, "leader");
    seed(&leader);
    let lnode = serve(Arc::clone(&leader), Arc::clone(&lstate), &secret, None).await;
    let laddr = lnode.repl_addr().expect("leader addr").to_string();

    let (follower, fstate) = repl(rdir.path(), Role::Replica, "follower");
    assert!(fstate.set_leader_addr(Some(laddr.clone())).is_ok());
    let fnode = serve(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        &secret,
        Some(laddr.clone()),
    )
    .await;
    let seed_seq = lstate.applied_seq();
    assert!(
        fstate.wait_for_seq(seed_seq, Duration::from_secs(20)),
        "follower did not catch up to the seed"
    );
    let before = exact_rows(&leader);
    assert_eq!(exact_rows(&follower), before);

    // Hold FAULT_LOCK across the DELETE and the follower's apply of it:
    // the delete fault point armed by
    // `replicated_apply_fault_before_publish_replays_committed_delete`
    // is a process-global one-shot, so an unserialised DELETE here (or
    // the follower apply on its background thread) can consume a fault
    // armed for that test — which then reports the statement succeeded
    // and poisons FAULT_LOCK for every sibling test sharing it.
    let expected: Vec<String> = before
        .into_iter()
        .filter(|r| !r.contains("\"A\""))
        .collect();
    {
        let _g = FAULT_LOCK.lock().expect("fault lock");
        let deleted = match run(&leader, "DELETE FROM t WHERE sym = 'A'") {
            QueryResult::Command { rows_affected, .. } => rows_affected,
            other => panic!("unexpected DELETE {other:?}"),
        };
        assert_eq!(deleted, 4);
        let seq = lstate.applied_seq();
        assert!(
            fstate.wait_for_seq(seq, Duration::from_secs(20)),
            "follower did not apply the DELETE"
        );
        assert_eq!(exact_rows(&leader), expected);
        assert_eq!(exact_rows(&follower), expected, "follower rows differ");
    }

    // Restart the follower from its own WAL/tree, then the leader: replay
    // must reproduce the same exact row set on both.
    fnode.shutdown();
    // #617: release the writer claim before drop/reopen (detached
    // net tasks may still hold Arc<Engine> clones).
    follower.abandon_replication();
    drop(follower);
    drop(fstate);
    let (follower2, fstate2) = repl(rdir.path(), Role::Replica, "follower");
    assert_eq!(
        exact_rows(&follower2),
        expected,
        "follower restart lost the delete"
    );
    let fnode2 = serve(
        Arc::clone(&follower2),
        Arc::clone(&fstate2),
        &secret,
        Some(laddr),
    )
    .await;

    lnode.shutdown();
    fnode2.shutdown();
    drop(follower2);
    drop(fstate2);
    // #617: release the writer claim before drop/reopen (detached
    // net tasks may still hold Arc<Engine> clones).
    leader.abandon_replication();
    drop(leader);
    drop(lstate);
    let (leader2, _lstate2) = repl(ldir.path(), Role::Leader, "leader");
    assert_eq!(
        exact_rows(&leader2),
        expected,
        "leader restart lost the delete"
    );
}

#[test]
fn replicated_apply_fault_before_publish_replays_committed_delete() {
    let _g = FAULT_LOCK.lock().expect("fault lock");
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _state) = repl(dir.path(), Role::Leader, "apply-fault-leader");
    seed(&engine);

    arm(DELETE_FAULT_BEFORE_APPLY_PUBLISH);
    let err = engine
        .execute("DELETE FROM t WHERE sym = 'A'")
        .expect_err("apply fault must stop the statement");
    disarm();
    assert!(
        err.to_string().contains("outcome unknown"),
        "apply fault must be outcome-unknown: {err}"
    );

    drop(engine);
    drop(_state);
    let (reopened, _state2) = repl(dir.path(), Role::Leader, "apply-fault-leader");
    assert_eq!(count(&reopened), 4, "replay lost the committed DELETE");
    assert_eq!(exact_rows(&reopened).len(), 4);
}
