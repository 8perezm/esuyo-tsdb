//! Atomic keyed upsert / CTAS crash boundaries on a replicated
//! manual-WAL leader. Both fault arms run sequentially in ONE test
//! in their own binary because the batch fault point is a
//! process-global one-shot: BEFORE_LOG aborts the statement whole
//! (nothing logged/applied/shipped); AFTER_LOG has committed whole
//! (logged+applied+shipped; replay after reopen reproduces it).

#![cfg(all(feature = "server", feature = "fault-inject"))]

use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, Error, QueryResult, ReplConfig, ReplState, Value};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn l(n: i64) -> Value {
    Value::Long(n)
}

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ack_mode: esuyo_tsdb::AckMode::Local,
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

fn wait_seq(state: &ReplState, seq: u64, what: &str) {
    assert!(
        state.wait_for_seq(seq, Duration::from_secs(30)),
        "{what} did not reach seq {seq}: {:?}",
        state.status_rows()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn replicated_upsert_and_ctas_atomic_at_each_boundary() {
    let secret = b"keyed-atomic-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    ok(&leader, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
    ok(&leader, "INSERT INTO t VALUES (1, 10)");
    ok(&leader, "CREATE TABLE dst AS SELECT id, v FROM t");
    let leader_node = serve(Arc::clone(&leader), Arc::clone(&lstate), &secret, None).await;
    let laddr = leader_node.repl_addr().unwrap().to_string();
    let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert!(fstate.set_leader_addr(Some(laddr.clone())).is_ok());
    let _fnode = serve(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        &secret,
        Some(laddr.clone()),
    )
    .await;
    wait_seq(&fstate, lstate.applied_seq(), "follower (seed)");

    // ---- Upsert BEFORE_LOG: whole statement aborted.
    let upsert = "INSERT INTO t VALUES (1, 11), (2, 20) \
                  ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v";
    let seq_before = lstate.applied_seq();
    esuyo_tsdb::set_batch_fault(esuyo_tsdb::BATCH_FAULT_BEFORE_LOG);
    let err = leader
        .execute(upsert)
        .expect_err("injected pre-log fault must error");
    assert!(
        matches!(err, Error::Io(_)),
        "expected injected Io fault, got {err:?}"
    );
    assert_eq!(lstate.applied_seq(), seq_before, "nothing may be logged");
    assert_eq!(
        rows(&leader, "SELECT id, v FROM t ORDER BY id"),
        vec![vec![l(1), l(10)]],
        "leader must be unchanged after a pre-log crash"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        fstate.applied_seq(),
        seq_before,
        "follower must see nothing"
    );
    assert_eq!(
        rows(&follower, "SELECT id, v FROM t ORDER BY id"),
        vec![vec![l(1), l(10)]]
    );

    // ---- Upsert AFTER_LOG: committed whole (one Batch frame).
    esuyo_tsdb::set_batch_fault(esuyo_tsdb::BATCH_FAULT_AFTER_LOG);
    let err = leader
        .execute(upsert)
        .expect_err("injected post-log fault must error");
    assert!(
        matches!(err, Error::OutcomeUnknown(_)),
        "expected OutcomeUnknown, got {err:?}"
    );
    wait_seq(&fstate, lstate.applied_seq(), "follower (upsert)");
    assert_eq!(
        rows(&follower, "SELECT id, v FROM t ORDER BY id"),
        vec![vec![l(1), l(11)], vec![l(2), l(20)]],
        "post-log crash must ship the whole upsert"
    );

    // ---- CTAS BEFORE_LOG on the publish flush: OR REPLACE target
    // keeps its old contents on leader and follower.
    esuyo_tsdb::set_batch_fault(esuyo_tsdb::BATCH_FAULT_BEFORE_LOG);
    let err = leader
        .execute("CREATE OR REPLACE TABLE dst AS SELECT 9 AS id, 90 AS v")
        .expect_err("injected pre-log fault must error");
    assert!(
        matches!(err, Error::Io(_)),
        "expected injected Io fault, got {err:?}"
    );
    assert_eq!(
        rows(&leader, "SELECT id, v FROM dst ORDER BY id"),
        vec![vec![l(1), l(10)]],
        "leader CTAS target must keep old rows"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        rows(&follower, "SELECT id, v FROM dst ORDER BY id"),
        vec![vec![l(1), l(10)]],
        "follower CTAS target must keep old rows"
    );
    // Retry (fault was one-shot): publish lands whole on both nodes.
    ok(
        &leader,
        "CREATE OR REPLACE TABLE dst AS SELECT 9 AS id, 90 AS v",
    );
    wait_seq(&fstate, lstate.applied_seq(), "follower (ctas retry)");
    assert_eq!(
        rows(&follower, "SELECT id, v FROM dst ORDER BY id"),
        vec![vec![l(9), l(90)]]
    );

    // ---- Leader restart: WAL replay reproduces the whole upsert
    // and CTAS publish; the rebuilt index rejects duplicates.
    leader_node.shutdown();
    // #617: cold-restart shape -- release the writer claim before
    // drop/reopen (detached tasks may still hold Arc<Engine>).
    leader.abandon_replication();
    drop(leader);
    drop(lstate);
    let (leader2, _lstate2) = repl_engine(ldir.path(), Role::Leader, "leader");
    assert_eq!(
        rows(&leader2, "SELECT id, v FROM t ORDER BY id"),
        vec![vec![l(1), l(11)], vec![l(2), l(20)]]
    );
    assert_eq!(
        rows(&leader2, "SELECT id, v FROM dst ORDER BY id"),
        vec![vec![l(9), l(90)]]
    );
    assert!(
        matches!(
            leader2.execute("INSERT INTO t VALUES (2, 99)"),
            Err(Error::UniqueViolation(_))
        ),
        "replayed leader index must reject duplicates"
    );
}
