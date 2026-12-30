//! Phase 6 Raft membership-change end-to-end tests (the gap called out
//! in <https://tsdb.esuyo.com/docs/run/automatic-failover/> §Membership): grow a running 3-node cluster by
//! adding a pristine node 4 through the real admin path
//! (`admin_command` -> repl listener -> `RaftRuntime::admin_blocking`
//! -> openraft `add_learner` + `change_membership`), verify the new
//! node catches up and serves the replicated prefix byte-identically,
//! then remove node 4, then remove the sitting leader and verify the
//! survivors elect a new leader and keep serving writes.
//!
//! The harness mirrors `tests/raft_cluster.rs` (in-process nodes over
//! the real TCP transport, port 0 allocated first) trimmed to what
//! membership operations need.
//!
//! (Fixed: the admin path used to block an async worker on a sync
//! reply channel (`admin_blocking` from `handle_conn`), stranding
//! the bridge task's wakeup in that worker's local run queue so
//! `BridgeMsg::Admin` was never processed and every admin op timed
//! out. The path is async end-to-end now — `admin_async` + a tokio
//! oneshot reply; see `RaftRuntime::admin_async`.)
//!
//! Run: `cargo test --features server --test raft_membership`

#![cfg(feature = "server")]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::net::{admin_command, start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::raft::{
    start_raft_node, FaultControl, RaftConfig, RaftReadMode, RaftRuntime,
};
use esuyo_tsdb::{
    Engine, EngineOptions, Error, QueryResult, ReplConfig, ReplMode, ReplState, Role, Value,
    WalSync,
};

const ELECTION_MIN_MS: u64 = 300;
const ELECTION_MAX_MS: u64 = 600;
const HEARTBEAT_MS: u64 = 60;
const SECRET: &[u8] = b"raft-membership-test-secret";
const ADMIN_LABEL: &str = "membership-test-admin";

fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind free port");
    let addr = l.local_addr().expect("local addr").to_string();
    drop(l);
    addr
}

fn make_engine(root: &Path, id: u64) -> (Arc<Engine>, Arc<ReplState>) {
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

struct Node {
    id: u64,
    _dir: tempfile::TempDir,
    root: PathBuf,
    engine: Option<Arc<Engine>>,
    state: Option<Arc<ReplState>>,
    raft_addr: String,
    secret: Option<Vec<u8>>,
    node_handle: Option<NodeHandle>,
    runtime: Option<Arc<RaftRuntime>>,
}

impl Node {
    fn eng(&self) -> Arc<Engine> {
        Arc::clone(self.engine.as_ref().expect("engine present"))
    }
    fn st(&self) -> Arc<ReplState> {
        Arc::clone(self.state.as_ref().expect("state present"))
    }
    fn applied(&self) -> u64 {
        self.st().applied_seq()
    }
    fn is_leader(&self) -> bool {
        // Prefer the Raft core's live metrics (updated immediately)
        // over the watcher's mirrored raft_state (refreshed ~300ms).
        if let Some(rt) = &self.runtime {
            let rx = rt.raft_handle().metrics();
            let m = rx.borrow();
            return format!("{:?}", m.state) == "Leader" && m.current_leader == Some(self.id);
        }
        false
    }
    /// Current voter set from the node's Raft metrics (effective
    /// membership; during a joint-consensus transition this is the
    /// union until the new config commits, so callers poll).
    fn voters(&self) -> BTreeSet<u64> {
        match &self.runtime {
            Some(rt) => {
                let rx = rt.raft_handle().metrics();
                let m = rx.borrow();
                m.membership_config.membership().voter_ids().collect()
            }
            None => BTreeSet::new(),
        }
    }
    fn diag(&self) -> String {
        let mut s = format!(
            "node {} raft_state={} term={} applied={} voters={:?} failed={:?}",
            self.id,
            self.st().raft_info().raft_state,
            self.st().term(),
            self.applied(),
            self.voters(),
            self.st().raft_info().failed,
        );
        if let Some(rt) = &self.runtime {
            let rx = rt.raft_handle().metrics();
            let m = rx.borrow();
            s.push_str(&format!(
                " core(state={:?} term={} leader={:?} last_log={:?} last_applied={:?}) runtime_failed={} reason={:?}",
                m.state,
                m.current_term,
                m.current_leader,
                m.last_log_index,
                m.last_applied,
                rt.is_failed(),
                rt.failed_reason()
            ));
        }
        s
    }
}

struct Cluster {
    nodes: Vec<Node>,
}

impl Cluster {
    /// Start `n` pristine nodes (ids 1..=n) as one Raft cluster whose
    /// initial membership is exactly those nodes.
    ///
    /// Ports are allocated by binding port 0 (slow host): every repl
    /// listener is started FIRST on `127.0.0.1:0`, the OS-assigned
    /// address is learned from the handle, and only then are the Raft
    /// runtimes started with the real peer addresses. The previous
    /// bind-probe-drop-rebind scheme (`free_addr`) raced itself when
    /// two suites ran on one machine: the probed port was released,
    /// another suite could take it, and this node's listener then
    /// failed (or, worse, the retry loop waited out its 15s).
    async fn start(n: usize) -> Cluster {
        let mut nodes: Vec<Node> = Vec::new();
        for i in 0..n {
            let id = (i + 1) as u64;
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("data");
            std::fs::create_dir_all(&root).expect("root");
            let (engine, state) = make_engine(&root, id);
            nodes.push(Node {
                id,
                _dir: dir,
                root,
                engine: Some(engine),
                state: Some(state),
                // Filled in by `start_listener` from the port-0 bind.
                raft_addr: String::new(),
                secret: Some(SECRET.to_vec()),
                node_handle: None,
                runtime: None,
            });
        }
        let mut cluster = Cluster { nodes };
        for idx in 0..cluster.nodes.len() {
            cluster.start_listener(idx).await;
        }
        let peers: Vec<(u64, String)> = cluster
            .nodes
            .iter()
            .map(|node| (node.id, node.raft_addr.clone()))
            .collect();
        for idx in 0..cluster.nodes.len() {
            cluster.start_raft(idx, &peers).await;
        }
        cluster
    }

    /// Bind this node's repl listener on port 0 and record the
    /// OS-assigned address as its Raft address. Binding port 0 can
    /// never collide with another suite's listener (slow host: the
    /// old probe-drop-rebind scheme could, when two suites ran on
    /// one machine).
    async fn start_listener(&mut self, idx: usize) {
        let node = &self.nodes[idx];
        let handle = start_node(
            node.eng(),
            node.st(),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: node.secret.clone(),
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: None,
            },
        )
        .await
        .expect("repl listener on port 0");
        let addr = handle
            .repl_addr()
            .expect("listener bound address")
            .to_string();
        let node = &mut self.nodes[idx];
        node.raft_addr = addr;
        node.node_handle = Some(handle);
    }

    async fn start_raft(&mut self, idx: usize, peers: &[(u64, String)]) {
        let peers: Vec<(u64, String)> = peers.to_vec();
        let (id, secret) = {
            let node = &self.nodes[idx];
            (node.id, node.secret.clone())
        };
        let node = &self.nodes[idx];
        let rcfg = RaftConfig {
            raft_id: id,
            peers,
            dial_overrides: std::collections::BTreeMap::new(),
            election_timeout_min_ms: ELECTION_MIN_MS,
            election_timeout_max_ms: ELECTION_MAX_MS,
            heartbeat_ms: HEARTBEAT_MS,
            read_mode: RaftReadMode::ReadIndex,
            // Explicit generous timeout (see raft_cluster.rs): the
            // derived default is too tight under parallel-suite load.
            write_timeout_ms: 10_000,
            secret: secret.clone(),
            faults: Arc::new(FaultControl::new()),
        };
        let runtime = start_raft_node(node.eng(), node.st(), rcfg)
            .await
            .expect("start raft node");
        let node = &mut self.nodes[idx];
        node.runtime = Some(runtime);
    }

    /// Append a pristine node (next id) NOT yet in the running
    /// cluster's membership: its RaftConfig lists the whole target
    /// peer set (including itself, as `start_raft_node` requires),
    /// but because it is not the smallest id it does not call
    /// `initialize()` — it waits as a learner-to-be until the leader
    /// adds it via `add-node`. Returns the new node's index.
    async fn add_pristine_node(&mut self) -> usize {
        let id = self.nodes.iter().map(|n| n.id).max().unwrap_or(0) + 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state) = make_engine(&root, id);
        self.nodes.push(Node {
            id,
            _dir: dir,
            root,
            engine: Some(engine),
            state: Some(state),
            // Filled in by `start_listener` from the port-0 bind.
            raft_addr: String::new(),
            secret: Some(SECRET.to_vec()),
            node_handle: None,
            runtime: None,
        });
        let idx = self.nodes.len() - 1;
        self.start_listener(idx).await;
        let mut peers: Vec<(u64, String)> = self
            .nodes
            .iter()
            .map(|n| (n.id, n.raft_addr.clone()))
            .collect();
        peers.sort_by_key(|(id, _)| *id);
        self.start_raft(idx, &peers).await;
        idx
    }

    /// Shut one node's Raft core + repl listener down (disk data
    /// survives, exactly as after a process kill).
    async fn kill(&mut self, idx: usize) {
        let node = &mut self.nodes[idx];
        if let Some(rt) = node.runtime.take() {
            rt.shutdown().await;
        }
        if let Some(h) = node.node_handle.take() {
            h.shutdown();
        }
    }

    async fn stop_all(&mut self) {
        for idx in 0..self.nodes.len() {
            self.kill(idx).await;
        }
    }

    fn leader_idx(&self) -> Option<usize> {
        self.nodes.iter().position(|n| n.is_leader())
    }

    fn all_diag(&self) -> String {
        self.nodes
            .iter()
            .map(|n| n.diag())
            .collect::<Vec<_>>()
            .join(" | ")
    }

    async fn wait_leader(&self, timeout: Duration) -> usize {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(i) = self.leader_idx() {
                return i;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no raft leader elected within {timeout:?}: {}",
                self.all_diag()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn wait_voters(&self, idx: usize, want: &BTreeSet<u64>, timeout: Duration) {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let got = self.nodes[idx].voters();
            if &got == want {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "node {} voters never became {want:?} (last={got:?}): {}",
                self.nodes[idx].id,
                self.all_diag()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Create the `trades` table on whoever is leader, retrying
    /// across (rare, under parallel load) leader changes.
    async fn create_trades_on_leader(&self) -> usize {
        let deadline = std::time::Instant::now() + Duration::from_secs(25);
        loop {
            if let Some(idx) = self.leader_idx() {
                match self.nodes[idx]
                    .eng()
                    .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
                {
                    Ok(_) => return idx,
                    Err(Error::TableExists(_)) => return idx,
                    Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                    Err(e) => panic!("create trades: {e:?}"),
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "create trades never succeeded on a leader: {}",
                self.all_diag()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Insert one batch on whoever is leader right now, retrying
    /// across leader changes; `OutcomeUnknown` is settled against the
    /// current leader's count before any retry (a real client must
    /// do the same; positional apply makes replay safe).
    async fn insert_batch_on_leader(&self, start_n: i64, count: usize) -> usize {
        let want = start_n + count as i64;
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(idx) = self.leader_idx() {
                match insert_batch(&self.nodes[idx].eng(), start_n, count) {
                    Ok(()) => return idx,
                    Err(Error::NotLeader(_)) => {}
                    Err(Error::OutcomeUnknown(_)) => {
                        let settle = std::time::Instant::now() + Duration::from_secs(3);
                        loop {
                            if let Some(lidx) = self.leader_idx() {
                                if let Some(n) = try_count(&self.nodes[lidx].eng()) {
                                    if n >= want {
                                        return lidx;
                                    }
                                }
                            }
                            if std::time::Instant::now() >= settle {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                    Err(e) => panic!("insert on leader: {e:?}"),
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "insert_batch_on_leader never acked start={start_n} count={count}: {}",
                self.all_diag()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

// ---------------------------------------------------------------------
// SQL helpers (same shapes as tests/raft_cluster.rs)
// ---------------------------------------------------------------------

fn insert_batch_sql(start_n: i64, count: usize) -> String {
    let mut values = String::new();
    for i in 0..count {
        let n = start_n + i as i64;
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', {})",
            (n / 60) % 60,
            n % 60,
            n
        ));
    }
    format!("INSERT INTO trades VALUES {values}")
}

fn insert_batch(engine: &Engine, start_n: i64, count: usize) -> Result<(), Error> {
    engine
        .execute(&insert_batch_sql(start_n, count))
        .map(|_| ())
}

fn try_count(engine: &Engine) -> Option<i64> {
    match engine.execute("SELECT COUNT(*) FROM trades") {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Some(*n),
            _ => None,
        },
        _ => None,
    }
}

fn values(engine: &Engine) -> Vec<i64> {
    // Retry through transient leader-read errors during elections.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        match engine.execute("SELECT n FROM trades") {
            Ok(QueryResult::Rows(rs)) => {
                let mut out: Vec<i64> = rs
                    .rows()
                    .iter()
                    .map(|r| match r.first() {
                        Some(Value::Long(n)) => *n,
                        other => panic!("unexpected value {other:?}"),
                    })
                    .collect();
                out.sort_unstable();
                return out;
            }
            Ok(other) => panic!("unexpected result {other:?}"),
            Err(e) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "select n never succeeded within 20s: {e:?}"
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

async fn wait_count(node: &Node, want: i64, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    let engine = node.eng();
    loop {
        let last_seen = try_count(&engine);
        if let Some(n) = last_seen {
            if n >= want {
                return;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {} count never reached {want} (last={last_seen:?}): {}",
            node.id,
            node.diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn assert_prefix(vals: &[i64], expected_len: usize) {
    assert_eq!(
        vals.len(),
        expected_len,
        "row count mismatch (vals tail: {:?})",
        &vals[vals.len().saturating_sub(10)..]
    );
    for (i, v) in vals.iter().enumerate() {
        assert_eq!(*v, i as i64, "values are not the exact prefix 0..N at {i}");
    }
}

/// Recursive digest of every state-machine file under an engine root
/// (WAL, snapshots and repl-state bookkeeping excluded: those are
/// node-local metadata, not state machine contents).
/// `#397 Step 1b oracle change:` `.manifest` excluded for the same
/// reason (per-node certification lsn; see raft_cluster.rs).
fn state_digest(root: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    fn walk(dir: &Path, base: &Path, map: &mut std::collections::BTreeMap<String, Vec<u8>>) {
        let entries = match std::fs::read_dir(dir) {
            Ok(e) => e,
            Err(_) => return,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().to_string();
            if path.is_dir() {
                if name == "wal" || name == ".snapshots" {
                    continue;
                }
                walk(&path, base, map);
            } else if name != ".repl_state" && name != "snapshot.manifest" && name != ".manifest" {
                let rel = path
                    .strip_prefix(base)
                    .expect("rel")
                    .to_string_lossy()
                    .replace('\\', "/");
                if let Ok(bytes) = std::fs::read(&path) {
                    map.insert(rel, bytes);
                }
            }
        }
    }
    let mut map = std::collections::BTreeMap::new();
    walk(root, root, &mut map);
    map
}

async fn assert_byte_identical(nodes: &[Node]) {
    // Give page-cache writes a moment to settle, then compare.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let first = state_digest(&nodes[0].root);
    for node in &nodes[1..] {
        let other = state_digest(&node.root);
        assert_eq!(
            first.keys().collect::<Vec<_>>(),
            other.keys().collect::<Vec<_>>(),
            "file sets differ between node {} and node {} ({first:?} vs {other:?})",
            nodes[0].id,
            node.id
        );
        for (k, v) in &first {
            assert_eq!(
                v, &other[k],
                "file {k} differs between node {} and node {}",
                nodes[0].id, node.id
            );
        }
    }
}

/// One signed admin operation against a node's repl listener (the
/// same path `esuyo-server admin ...` uses). Note `admin_command`
/// caps the reply wait at 30s internally; the membership operations
/// on a small local cluster complete far sooner.
async fn admin(node: &Node, op: &str, arg: &str) -> Result<String, String> {
    let secret = node.secret.clone();
    admin_command(&node.raft_addr, &secret, ADMIN_LABEL, op, arg)
        .await
        .map_err(|e| e.to_string())
}

fn voter_set(ids: &[u64]) -> BTreeSet<u64> {
    ids.iter().copied().collect()
}

// ---------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------

/// End-to-end membership change: add a pristine node to a running
/// 3-node cluster (it catches up and becomes a voter), serve quorum
/// writes in the 4-node configuration, remove node 4, then remove
/// the sitting leader and verify the two survivors elect a new
/// leader and keep serving writes with no acknowledged data lost.
#[tokio::test(flavor = "multi_thread")]
async fn membership_add_catchup_remove_and_remove_leader() {
    let mut cluster = Cluster::start(3).await;
    let leader = cluster.create_trades_on_leader().await;
    cluster.insert_batch_on_leader(0, 100).await;
    let leader_applied = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            let engine = node.eng();
            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            loop {
                if node.applied() >= leader_applied {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "node {} never applied the pre-add prefix: {}",
                    node.id,
                    cluster.all_diag()
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert_eq!(try_count(&engine), Some(100), "node {} prefix", node.id);
        }
    }

    // --- add node 4 ---------------------------------------------------
    // Start node 4 pristine (empty data dir, own Raft core listening)
    // but NOT yet a member; the leader promotes it learner -> voter.
    let idx4 = cluster.add_pristine_node().await;
    assert_eq!(cluster.nodes[idx4].id, 4);
    let addr4 = cluster.nodes[idx4].raft_addr.clone();
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let reply = admin(&cluster.nodes[leader], "add-node", &format!("4={addr4}"))
        .await
        .unwrap_or_else(|e| {
            panic!(
                "add-node 4 admin command failed: {e}; cluster: {}",
                cluster.all_diag()
            )
        });
    assert!(
        reply.starts_with("added node 4"),
        "unexpected add-node reply: {reply:?}; cluster: {}",
        cluster.all_diag()
    );
    cluster
        .wait_voters(leader, &voter_set(&[1, 2, 3, 4]), Duration::from_secs(30))
        .await;

    // Catch-up: node 4's state machine reaches the pre-add prefix
    // (replicated log and/or snapshot) without operator help.
    wait_count(&cluster.nodes[idx4], 100, Duration::from_secs(30)).await;
    let node4_applied = cluster.nodes[idx4].applied();
    assert!(
        node4_applied >= leader_applied,
        "node 4 applied {node4_applied} < pre-add leader applied {leader_applied}: {}",
        cluster.nodes[idx4].diag()
    );

    // Quorum writes in the 4-node configuration land everywhere,
    // byte-identically (node 4 now holds a full replica).
    cluster.insert_batch_on_leader(100, 100).await;
    for node in &cluster.nodes {
        wait_count(node, 200, Duration::from_secs(30)).await;
    }
    assert_byte_identical(&cluster.nodes).await;

    // --- remove node 4 ------------------------------------------------
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let reply = admin(&cluster.nodes[leader], "remove-node", "4")
        .await
        .unwrap_or_else(|e| {
            panic!(
                "remove-node 4 admin command failed: {e}; cluster: {}",
                cluster.all_diag()
            )
        });
    assert!(
        reply.starts_with("removed node 4"),
        "unexpected remove-node reply: {reply:?}; cluster: {}",
        cluster.all_diag()
    );
    cluster
        .wait_voters(leader, &voter_set(&[1, 2, 3]), Duration::from_secs(30))
        .await;
    cluster.kill(idx4).await;

    cluster.insert_batch_on_leader(200, 50).await;
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != idx4 {
            wait_count(node, 250, Duration::from_secs(30)).await;
        }
    }

    // --- remove the sitting leader ------------------------------------
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let leader_id = cluster.nodes[leader].id;
    let survivors: Vec<u64> = voter_set(&[1, 2, 3])
        .into_iter()
        .filter(|id| *id != leader_id)
        .collect();
    let expected: BTreeSet<u64> = survivors.iter().copied().collect();
    let reply = admin(
        &cluster.nodes[leader],
        "remove-node",
        &leader_id.to_string(),
    )
    .await
    .unwrap_or_else(|e| {
        panic!(
            "remove-node leader {leader_id} admin command failed: {e}; cluster: {}",
            cluster.all_diag()
        )
    });
    assert!(
        reply.starts_with(&format!("removed node {leader_id}")),
        "unexpected remove-leader reply: {reply:?}; cluster: {}",
        cluster.all_diag()
    );

    // The removed leader must step down (it is no longer a voter) and
    // the two survivors must elect a new leader between themselves.
    let deadline = std::time::Instant::now() + Duration::from_secs(45);
    let new_leader = loop {
        if !cluster.nodes[leader].is_leader() {
            if let Some(i) = cluster.leader_idx() {
                if i != leader && i != idx4 {
                    break i;
                }
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no surviving leader 45s after removing leader {leader_id} \
             (ex-leader still_leader={}): {}",
            cluster.nodes[leader].is_leader(),
            cluster.all_diag()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    for (i, _node) in cluster.nodes.iter().enumerate() {
        if i != leader && i != idx4 {
            cluster
                .wait_voters(i, &expected, Duration::from_secs(30))
                .await;
        }
    }

    // Writes resume on the new leader; every acknowledged row
    // survives the membership churn, exactly once.
    cluster.insert_batch_on_leader(250, 50).await;
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader && i != idx4 {
            wait_count(node, 300, Duration::from_secs(30)).await;
        }
    }
    let vals = values(&cluster.nodes[new_leader].eng());
    assert_prefix(&vals, 300);

    // The removed ex-leader (still running) must refuse writes: it is
    // not a voter and cannot commit anything.
    let err = insert_batch(&cluster.nodes[leader].eng(), 10_000, 5)
        .expect_err("removed ex-leader must refuse writes");
    match &err {
        Error::NotLeader(_) | Error::OutcomeUnknown(_) => {}
        other => panic!("expected NotLeader/OutcomeUnknown from ex-leader, got {other:?}"),
    }

    cluster.stop_all().await;
}

/// Failure/edge cases for the membership admin path: malformed
/// arguments and membership operations addressed to a follower are
/// refused (with an `error:` reply, never a panic, never a
/// half-applied change), and the cluster keeps serving writes with
/// its membership unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn membership_admin_errors_do_not_change_membership() {
    let mut cluster = Cluster::start(3).await;
    cluster.create_trades_on_leader().await;
    cluster.insert_batch_on_leader(0, 10).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let before = voter_set(&[1, 2, 3]);
    assert_eq!(cluster.nodes[leader].voters(), before);

    // Malformed add-node argument (no `<id>=<addr>`).
    let reply = admin(&cluster.nodes[leader], "add-node", "garbage")
        .await
        .expect("admin connection");
    assert!(
        reply.starts_with("error:"),
        "malformed add-node must be refused, got {reply:?}"
    );

    // Bad remove-node id.
    let reply = admin(&cluster.nodes[leader], "remove-node", "abc")
        .await
        .expect("admin connection");
    assert!(
        reply.starts_with("error:"),
        "bad remove-node id must be refused, got {reply:?}"
    );

    // Membership operations are leader-only: addressing one to a
    // follower must fail rather than change anything.
    let follower = (0..cluster.nodes.len())
        .find(|&i| i != leader)
        .expect("a follower");
    let stray_addr = free_addr();
    let reply = admin(
        &cluster.nodes[follower],
        "add-node",
        &format!("9={stray_addr}"),
    )
    .await
    .expect("admin connection");
    assert!(
        reply.starts_with("error:"),
        "add-node via follower must be refused, got {reply:?}; cluster: {}",
        cluster.all_diag()
    );

    // Nothing changed: same voters on the leader, writes still acked.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(cluster.nodes[leader].voters(), before);
    cluster.insert_batch_on_leader(10, 10).await;
    for node in &cluster.nodes {
        wait_count(node, 20, Duration::from_secs(20)).await;
    }
    assert_eq!(cluster.nodes[leader].voters(), before);

    cluster.stop_all().await;
}

/// `snapshot` and `compact` admin operations take the same bridge
/// path as membership changes (in Raft mode `compact` triggers a
/// snapshot): they must reply promptly on the leader, change no
/// membership, and leave the cluster serving writes with every
/// acknowledged row intact.
#[tokio::test(flavor = "multi_thread")]
async fn membership_snapshot_and_compact_admin() {
    let mut cluster = Cluster::start(3).await;
    cluster.create_trades_on_leader().await;
    cluster.insert_batch_on_leader(0, 100).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let before = voter_set(&[1, 2, 3]);

    let reply = admin(&cluster.nodes[leader], "snapshot", "")
        .await
        .unwrap_or_else(|e| {
            panic!(
                "snapshot admin command failed: {e}; cluster: {}",
                cluster.all_diag()
            )
        });
    assert!(
        reply.starts_with("snapshot"),
        "unexpected snapshot reply: {reply:?}; cluster: {}",
        cluster.all_diag()
    );

    let reply = admin(&cluster.nodes[leader], "compact", "")
        .await
        .unwrap_or_else(|e| {
            panic!(
                "compact admin command failed: {e}; cluster: {}",
                cluster.all_diag()
            )
        });
    assert!(
        reply.starts_with("snapshot"),
        "unexpected compact reply: {reply:?}; cluster: {}",
        cluster.all_diag()
    );

    // Membership unchanged; writes still acked everywhere after the
    // snapshot/compact admin operations.
    assert_eq!(cluster.nodes[leader].voters(), before);
    cluster.insert_batch_on_leader(100, 100).await;
    for node in &cluster.nodes {
        wait_count(node, 200, Duration::from_secs(30)).await;
    }
    assert_byte_identical(&cluster.nodes).await;
    assert_eq!(cluster.nodes[leader].voters(), before);

    cluster.stop_all().await;
}
