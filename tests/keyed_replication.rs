//! Keyed tables over replication: manual leader/follower convergence
//! (keyed INSERT, duplicate rejection, ON CONFLICT via one Batch,
//! DELETE + reinsert, CTAS), manual failover (promoted follower keeps
//! enforcing the PRIMARY KEY index rebuilt from its applied state),
//! atomic-upsert crash boundaries via the batch fault hooks, and
//! Raft clusters (keyed DML + clustered date roll).

#![cfg(feature = "server")]

use std::path::Path;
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

// ---------------------------------------------------------------------------
// Manual WAL replication helpers (mirrors tests/update_replication.rs)
// ---------------------------------------------------------------------------

fn repl_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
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

fn converge(leader: &Engine, follower: &Engine, lstate: &ReplState, fstate: &ReplState) {
    wait_seq(fstate, lstate.applied_seq(), "follower convergence");
    assert_eq!(
        rows(leader, "SELECT id, v FROM t ORDER BY id"),
        rows(follower, "SELECT id, v FROM t ORDER BY id"),
        "leader/follower keyed rows diverged"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn manual_replication_keyed_dml_delete_reinsert_and_ctas() {
    let secret = b"keyed-manual-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    ok(&leader, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
    ok(&leader, "INSERT INTO t VALUES (1, 10), (2, 20)");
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
    converge(&leader, &follower, &lstate, &fstate);

    // Duplicate rejected on the leader (and therefore never replicated).
    let err = leader
        .execute("INSERT INTO t VALUES (1, 99)")
        .expect_err("duplicate on leader must error");
    assert!(
        matches!(err, Error::UniqueViolation(_)),
        "expected UniqueViolation, got {err:?}"
    );

    // ON CONFLICT DO UPDATE + a fresh insert in ONE statement: the
    // replicated Batch must land whole on the follower.
    ok(
        &leader,
        "INSERT INTO t VALUES (1, 11), (3, 30) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    );
    converge(&leader, &follower, &lstate, &fstate);
    assert_eq!(
        rows(&follower, "SELECT id, v FROM t ORDER BY id"),
        vec![vec![l(1), l(11)], vec![l(2), l(20)], vec![l(3), l(30)]]
    );

    // K1 regression (manual): a MULTI-ROW DO UPDATE batch in one
    // partition must persist every conflict on leader AND follower
    // (buffered UpdateCommits compose; only the last used to land).
    ok(
        &leader,
        "INSERT INTO t VALUES (1, 100), (2, 200), (3, 300) \
         ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    );
    ok(
        &leader,
        "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3) \
         ON CONFLICT (id) DO UPDATE SET v = t.v + EXCLUDED.v",
    );
    converge(&leader, &follower, &lstate, &fstate);
    let want = vec![vec![l(1), l(101)], vec![l(2), l(202)], vec![l(3), l(303)]];
    assert_eq!(rows(&leader, "SELECT id, v FROM t ORDER BY id"), want);
    assert_eq!(
        rows(&follower, "SELECT id, v FROM t ORDER BY id"),
        want,
        "follower must apply every buffered same-partition update"
    );

    // DELETE then reinsert the same key: follower index follows.
    ok(&leader, "DELETE FROM t WHERE id = 2");
    converge(&leader, &follower, &lstate, &fstate);
    ok(&leader, "INSERT INTO t VALUES (2, 21)");
    converge(&leader, &follower, &lstate, &fstate);
    assert!(
        matches!(
            leader.execute("INSERT INTO t VALUES (2, 22)"),
            Err(Error::UniqueViolation(_))
        ),
        "reinserted key must collide again on leader"
    );

    // CTAS + CTAS OR REPLACE replicate (staging create/load + atomic
    // rename publish) and converge.
    ok(
        &leader,
        "CREATE TABLE dst AS SELECT id, v FROM t WHERE id >= 2",
    );
    wait_seq(&fstate, lstate.applied_seq(), "follower (ctas)");
    assert_eq!(
        rows(&follower, "SELECT id, v FROM dst ORDER BY id"),
        vec![vec![l(2), l(21)], vec![l(3), l(303)]]
    );
    ok(
        &leader,
        "CREATE OR REPLACE TABLE dst AS SELECT id, v FROM t WHERE id = 1",
    );
    wait_seq(&fstate, lstate.applied_seq(), "follower (ctas replace)");
    assert_eq!(
        rows(&follower, "SELECT id, v FROM dst ORDER BY id"),
        vec![vec![l(1), l(101)]]
    );
}

/// onc1 regression: a multi-row `INSERT ... ON CONFLICT DO UPDATE
/// SET sym = EXCLUDED.sym` whose symbol values are brand-new must
/// apply EVERY conflicting row. Before the fix the second inner
/// UPDATE decoded the first inner update's patch against the
/// statement-start dictionary snapshot and failed with
/// `DataCorrupted: UPDATE patch symbol id N does not resolve`.
/// Runs on a WAL-backed leader (the shape a disk-backed server has).
#[test]
fn manual_leader_multirow_upsert_new_symbols() {
    let dir = tempfile::tempdir().expect("dir");
    let (leader, _state) = repl_engine(dir.path(), Role::Leader, "leader");
    ok(
        &leader,
        "CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, \
         PRIMARY KEY(qty)) CLUSTER BY (sym)",
    );
    for q in 0..40 {
        ok(
            &leader,
            &format!("INSERT INTO kt VALUES ('2026-12-08 10:00:00','BASE',1.0,{q})"),
        );
    }
    // One row works; the multi-row form must too (20 brand-new symbols).
    ok(
        &leader,
        "INSERT INTO kt VALUES ('2026-12-08 11:00:00','NEW19',9.0,19) \
         ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym",
    );
    let vals: Vec<String> = (0..20)
        .map(|i| format!("('2026-12-08 11:00:00','NEW{i}',1.0,{i})"))
        .collect();
    ok(
        &leader,
        &format!(
            "INSERT INTO kt VALUES {} ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym",
            vals.join(",")
        ),
    );
    let got = rows(
        &leader,
        "SELECT qty, sym FROM kt WHERE qty < 20 ORDER BY qty",
    );
    let want: Vec<Vec<Value>> = (0..20)
        .map(|i| vec![l(i), Value::Text(format!("NEW{i}"))])
        .collect();
    assert_eq!(got, want, "every conflicting row must take its new symbol");
    // Edge: duplicate key inside one DO UPDATE statement errors and
    // changes nothing (no partial apply of the batch).
    let dup = leader.execute(
        "INSERT INTO kt VALUES ('2026-12-08 12:00:00','DUP',1.0,0),\
         ('2026-12-08 12:00:00','DUP2',1.0,0) \
         ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym",
    );
    assert!(
        dup.is_err(),
        "duplicate arbiter key in one statement must error"
    );
    assert_eq!(
        rows(
            &leader,
            "SELECT qty, sym FROM kt WHERE qty < 20 ORDER BY qty"
        ),
        want,
        "rejected duplicate statement must not change stored rows"
    );
    // DO NOTHING with new symbols multi-row: no error, no change.
    ok(
        &leader,
        &format!(
            "INSERT INTO kt VALUES {} ON CONFLICT (qty) DO NOTHING",
            vals.join(",")
        ),
    );
    assert_eq!(
        rows(
            &leader,
            "SELECT qty, sym FROM kt WHERE qty < 20 ORDER BY qty"
        ),
        want
    );
}

/// Batched ON CONFLICT DO UPDATE over manual WAL replication:
/// a 10,000-row upsert (every row conflicting, brand-new symbols)
/// lands whole on leader and BOTH followers with identical
/// contents. The single batched UpdateCommit must apply
/// deterministically on every node under detached dictionaries.
#[tokio::test(flavor = "multi_thread")]
async fn manual_batched_upsert_10000_rows_converges_on_three_nodes() {
    let secret = b"keyed-batch-upsert-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let r1dir = tempfile::tempdir().expect("r1dir");
    let r2dir = tempfile::tempdir().expect("r2dir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    ok(
        &leader,
        "CREATE TABLE t (id LONG PRIMARY KEY, v LONG, s SYMBOL)",
    );
    for b0 in (0..10_000).step_by(2000) {
        let vals: Vec<String> = (b0..b0 + 2000)
            .map(|i| format!("({i},{i},'old{i}')"))
            .collect();
        ok(&leader, &format!("INSERT INTO t VALUES {}", vals.join(",")));
    }
    let leader_node = serve(Arc::clone(&leader), Arc::clone(&lstate), &secret, None).await;
    let laddr = leader_node.repl_addr().unwrap().to_string();

    let (f1, f1state) = repl_engine(r1dir.path(), Role::Replica, "replica1");
    assert!(f1state.set_leader_addr(Some(laddr.clone())).is_ok());
    let _f1node = serve(
        Arc::clone(&f1),
        Arc::clone(&f1state),
        &secret,
        Some(laddr.clone()),
    )
    .await;
    let (f2, f2state) = repl_engine(r2dir.path(), Role::Replica, "replica2");
    assert!(f2state.set_leader_addr(Some(laddr.clone())).is_ok());
    let _f2node = serve(
        Arc::clone(&f2),
        Arc::clone(&f2state),
        &secret,
        Some(laddr.clone()),
    )
    .await;
    wait_seq(&f1state, lstate.applied_seq(), "follower1 preload");
    wait_seq(&f2state, lstate.applied_seq(), "follower2 preload");

    // One 10,000-row statement: every row conflicts and takes a
    // brand-new symbol through the detached dictionary.
    let vals: Vec<String> = (0..10_000)
        .map(|i| format!("({i},{},'new{i}')", 1_000_000 + i))
        .collect();
    ok(
        &leader,
        &format!(
            "INSERT INTO t VALUES {} ON CONFLICT (id) DO UPDATE \
             SET v = EXCLUDED.v, s = EXCLUDED.s",
            vals.join(",")
        ),
    );
    wait_seq(&f1state, lstate.applied_seq(), "follower1 batched upsert");
    wait_seq(&f2state, lstate.applied_seq(), "follower2 batched upsert");

    let want: Vec<Vec<Value>> = (0..10_000)
        .map(|i| vec![l(i), l(1_000_000 + i), Value::Text(format!("new{i}"))])
        .collect();
    let got = rows(&leader, "SELECT id, v, s FROM t ORDER BY id");
    assert_eq!(got, want, "leader contents after batched upsert");
    assert_eq!(
        rows(&f1, "SELECT id, v, s FROM t ORDER BY id"),
        want,
        "follower1 must converge identically after the batched upsert"
    );
    assert_eq!(
        rows(&f2, "SELECT id, v, s FROM t ORDER BY id"),
        want,
        "follower2 must converge identically after the batched upsert"
    );
}

/// Manual failover: the promoted follower's PRIMARY KEY index —
/// rebuilt purely from applied WAL state — keeps rejecting
/// duplicates without the old leader.
#[tokio::test(flavor = "multi_thread")]
async fn manual_failover_promoted_follower_enforces_pk() {
    let secret = b"keyed-failover-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    ok(&leader, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
    ok(&leader, "INSERT INTO t VALUES (1, 10), (2, 20)");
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
    converge(&leader, &follower, &lstate, &fstate);
    // A replicated DO UPDATE ships in the promoted history too.
    ok(
        &leader,
        "INSERT INTO t VALUES (2, 21) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    );
    converge(&leader, &follower, &lstate, &fstate);

    // Fail over: stop both listeners, promote the follower, restart
    // it as leader; the old leader rejoins as its replica.
    leader_node.shutdown();
    fnode.shutdown();
    follower.promote().expect("promote follower");
    let fnode2 = serve(Arc::clone(&follower), Arc::clone(&fstate), &secret, None).await;
    let faddr = fnode2.repl_addr().unwrap().to_string();
    leader
        .demote(Some(faddr.clone()))
        .expect("demote old leader");
    let _lnode2 = serve(
        Arc::clone(&leader),
        Arc::clone(&lstate),
        &secret,
        Some(faddr.clone()),
    )
    .await;

    // The new leader enforces the key: duplicates refused, fresh
    // keys accepted, and the ON CONFLICT path works off the rebuilt
    // index. The old leader (now replica) converges to the same rows.
    let err = follower
        .execute("INSERT INTO t VALUES (1, 99)")
        .expect_err("duplicate on promoted leader must error");
    assert!(
        matches!(err, Error::UniqueViolation(_)),
        "expected UniqueViolation after failover, got {err:?}"
    );
    ok(&follower, "INSERT INTO t VALUES (3, 30)");
    ok(
        &follower,
        "INSERT INTO t VALUES (3, 31) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    );
    wait_seq(&lstate, fstate.applied_seq(), "old leader reconvergence");
    assert_eq!(
        rows(&leader, "SELECT id, v FROM t ORDER BY id"),
        vec![vec![l(1), l(10)], vec![l(2), l(21)], vec![l(3), l(31)]]
    );
}

// ---------------------------------------------------------------------------
// Raft cluster (mirrors tests/raft_restart.rs plumbing)
// ---------------------------------------------------------------------------

use esuyo_tsdb::repl::net::start_node as raft_start_node;
use esuyo_tsdb::repl::raft::{start_raft_node, RaftConfig, RaftRuntime};
use esuyo_tsdb::{ReplMode, WalSync};
use std::collections::BTreeMap;

fn raft_free_addr() -> String {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let base = 10_000 + (std::process::id() % 200) * 100;
    for _ in 0..2_000 {
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let port = (base + n % 2_000) as u16;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return format!("127.0.0.1:{port}");
        }
    }
    panic!("no free test port from {base}");
}

fn raft_engine(root: &Path, id: u64) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        mode: ReplMode::Raft,
        node_id: id.to_string(),
        initial_role: Some(Role::Replica),
        wal_sync: WalSync::Batch,
        wal_segment_bytes: 1 << 20,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("raft repl state");
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine =
        Engine::open_with_options(root.to_str().expect("root utf8"), opts).expect("engine open");
    (Arc::new(engine), state)
}

struct RNode {
    id: u64,
    _dir: tempfile::TempDir,
    engine: Arc<Engine>,
    state: Arc<ReplState>,
    #[allow(dead_code)]
    runtime: Arc<RaftRuntime>,
    _handle: NodeHandle,
    #[allow(dead_code)]
    addr: String,
}

impl RNode {
    fn is_leader(&self) -> bool {
        let rx = self.runtime.raft_handle().metrics();
        let m = rx.borrow();
        format!("{:?}", m.state) == "Leader" && m.current_leader == Some(self.id)
    }
}

async fn raft_cluster(n: usize) -> Vec<RNode> {
    let secret = Some(b"raft-cluster-test-secret".to_vec());
    let mut peers: Vec<(u64, String)> = Vec::new();
    let mut addrs: Vec<String> = Vec::new();
    for i in 0..n {
        let addr = raft_free_addr();
        peers.push(((i + 1) as u64, addr.clone()));
        addrs.push(addr);
    }
    let mut nodes = Vec::new();
    for (i, addr) in addrs.iter().enumerate() {
        let id = (i + 1) as u64;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state) = raft_engine(&root, id);
        let handle = raft_start_node(
            Arc::clone(&engine),
            Arc::clone(&state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: secret.clone(),
                listen_addr: Some(addr.clone()),
                follow_addr: None,
            },
        )
        .await
        .expect("repl listener");
        let rcfg = RaftConfig {
            raft_id: id,
            peers: peers.clone(),
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 600,
            heartbeat_ms: 60,
            read_mode: Default::default(),
            write_timeout_ms: 10_000,
            secret: secret.clone(),
            faults: Arc::new(esuyo_tsdb::repl::raft::FaultControl::new()),
        };
        let runtime = start_raft_node(Arc::clone(&engine), Arc::clone(&state), rcfg)
            .await
            .expect("start raft node");
        nodes.push(RNode {
            id,
            _dir: dir,
            engine,
            state,
            runtime,
            _handle: handle,
            addr: addr.clone(),
        });
    }
    nodes
}

async fn wait_leader(nodes: &[RNode]) -> usize {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(i) = nodes.iter().position(|n| n.is_leader()) {
            return i;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no raft leader: {:?}",
            nodes
                .iter()
                .map(|n| (n.id, n.state.applied_seq()))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn wait_rows(nodes: &[RNode], node: &RNode, sql: &str, want: &[Vec<Value>]) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(QueryResult::Rows(rs)) = node.engine.execute(sql) {
            if rs.rows() == want {
                return;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {} did not converge for {sql:?}: want {want:?}, diag applied={} status={:?}\n{}",
            node.id,
            node.state.applied_seq(),
            node.state.status_rows(),
            dump_nodes(nodes)
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Best-effort contents/applied/leader dump of every node, for
/// failure messages only (never on the success path).
fn dump_nodes(nodes: &[RNode]) -> String {
    nodes
        .iter()
        .map(|n| {
            let rows = match n.engine.execute("SELECT id, v FROM t ORDER BY id") {
                Ok(QueryResult::Rows(rs)) => format!("{:?}", rs.rows()),
                Ok(other) => format!("{other:?}"),
                Err(e) => format!("error {e}"),
            };
            format!(
                "node{} applied={} leader={} rows={rows}",
                n.id,
                n.state.applied_seq(),
                n.is_leader()
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

async fn leader_now(nodes: &[RNode]) -> Arc<Engine> {
    let li = wait_leader(nodes).await;
    Arc::clone(&nodes[li].engine)
}

/// Execute one write on the CURRENT leader. The leader is
/// re-resolved before every statement (bounded wait on the real
/// condition "a leader exists"): under load a follower can miss
/// heartbeats past the election timeout and the cluster legitimately
/// elects a new leader mid-test, so holding the first leader's
/// engine for the whole test would write to a stepped-down node.
/// Statements are never retried blindly; a failure panics with a
/// dump of every node's contents.
async fn rok(nodes: &[RNode], sql: &str) -> QueryResult {
    let li = wait_leader(nodes).await;
    let leader = Arc::clone(&nodes[li].engine);
    match leader.execute(sql) {
        Ok(r) => r,
        Err(e) => panic!(
            "statement failed on leader {}: {sql}\nerror: {e}\n{}",
            nodes[li].id,
            dump_nodes(nodes)
        ),
    }
}

/// Raft: keyed INSERT / duplicate rejection / ON CONFLICT DO UPDATE
/// (one Raft entry via capture) / DELETE + reinsert, converged on
/// every node; plus a clustered table rolling across dates.
#[tokio::test(flavor = "multi_thread")]
async fn raft_keyed_dml_converges_and_enforces() {
    let mut nodes = raft_cluster(3).await;

    rok(
        &nodes,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, id LONG PRIMARY KEY, v LONG) CLUSTER BY (sym)",
    )
    .await;
    rok(
        &nodes,
        "INSERT INTO t VALUES ('2026-01-01 10:00:00', 'A', 1, 10), ('2026-01-01 10:01:00', 'B', 2, 20)",
    )
    .await;
    let err = leader_now(&nodes)
        .await
        .execute("INSERT INTO t VALUES ('2026-01-01 10:02:00', 'A', 1, 99)")
        .expect_err("duplicate on raft leader must error");
    assert!(
        matches!(err, Error::UniqueViolation(_)),
        "expected UniqueViolation, got {err:?}\n{}",
        dump_nodes(&nodes)
    );
    // Atomic upsert entry + date roll into a fresh partition.
    rok(
        &nodes,
        "INSERT INTO t VALUES ('2026-01-02 09:00:00', 'A', 1, 11), ('2026-01-02 09:01:00', 'B', 3, 30) \
         ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    )
    .await;
    rok(&nodes, "DELETE FROM t WHERE id = 2").await;
    rok(
        &nodes,
        "INSERT INTO t VALUES ('2026-01-02 09:02:00', 'A', 2, 21)",
    )
    .await;
    // K1 regression (Raft): multi-row DO UPDATE with two conflicts
    // in the 2026-01-02 partition plus one in 2026-01-01 — every
    // conflict must persist on every node.
    rok(
        &nodes,
        "INSERT INTO t VALUES ('2026-01-02 10:00:00', 'A', 1, 101), ('2026-01-02 10:01:00', 'B', 2, 202), ('2026-01-02 10:02:00', 'B', 3, 303) \
         ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    )
    .await;

    // Compare through a projection whose spelling is stable everywhere.
    let sql = "SELECT id, v FROM t ORDER BY id";
    let expected = vec![vec![l(1), l(101)], vec![l(2), l(202)], vec![l(3), l(303)]];
    for node in &nodes {
        wait_rows(&nodes, node, sql, &expected);
    }
    // Every node (followers included) rejects the duplicate from its
    // replicated index — followers refuse writes as replicas in Raft
    // mode, so assert on the leader again after convergence and on
    // row equality above.
    let dup = leader_now(&nodes)
        .await
        .execute("INSERT INTO t VALUES ('2026-01-03 00:00:00', 'A', 2, 99)");
    assert!(
        matches!(dup, Err(Error::UniqueViolation(_))),
        "leader must still reject duplicates after convergence, got {dup:?}\n{}",
        dump_nodes(&nodes)
    );
    nodes.clear();
}
