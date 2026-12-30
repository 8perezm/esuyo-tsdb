//! fence1 regression: 2-node Raft fence/vote circular deadlock.
//!
//! A node whose data dir was wiped while its sibling
//! `.raft_meta.json` survives (committed index > 0, empty WAL) is
//! fenced by startup damaged-log reconciliation: it must not
//! campaign, and it must not vote for a candidate whose log does
//! not cover its remembered commit point. But the fence lifts
//! only via a leader's AppendEntries — and in a 2-node cluster
//! the surviving node needs the fenced node's vote to elect
//! itself leader. On pristine main this deadlock stalls forever:
//! the survivor campaigns indefinitely, no leader is ever elected,
//! and the wiped node never heals.
//!
//! This test reproduces the exact state (small and deterministic):
//! write rows on a 2-node cluster, kill both nodes, wipe the
//! follower's data dir but keep its `.raft_meta.json`, restart
//! the survivor, then restart the wiped follower. With the fix
//! the fenced node votes for the survivor (whose log covers the
//! fence commit point), a leader is elected within a bounded
//! time, the follower heals to the full row set, and new writes
//! replicate. On pristine main the `wait_leader` bound expires
//! and the test fails — that is the negative control.
//!
//! The pure vote-decision cases (cover / no-cover / stale term /
//! both-fenced / unknown point) are unit-tested in
//! `src/repl/raft.rs` (`fenced_may_vote_only_for_covering_candidate`).

#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU32;
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::raft::{start_raft_node, FaultControl, RaftConfig, RaftRuntime};
use esuyo_tsdb::{
    Engine, EngineOptions, QueryResult, ReplConfig, ReplMode, ReplState, Role, Value, WalSync,
};

// Kept fast like raft_cluster/raft_restart so the deadlock bound
// below (60 s) is generous over a healthy ~1 s election.
const ELECTION_MIN_MS: u64 = 300;
const ELECTION_MAX_MS: u64 = 600;
const HEARTBEAT_MS: u64 = 60;
const SECRET: &[u8] = b"raft-fence-test-secret";
const ROWS: i64 = 200;

fn free_addr() -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let [_, a, b, c] = std::process::id().to_be_bytes();
    let host = if cfg!(target_os = "linux") {
        format!("127.{a}.{b}.{c}")
    } else {
        "127.0.0.1".to_string()
    };
    for _ in 0..20_000 {
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let port = (10_000 + n % 20_000) as u16;
        if std::net::TcpListener::bind((host.as_str(), port)).is_ok() {
            return format!("{host}:{port}");
        }
    }
    panic!("no free test port on {host}");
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

fn meta_path(root: &Path) -> PathBuf {
    let parent = root.parent().expect("root parent");
    let name = root.file_name().expect("root name").to_string_lossy();
    parent.join(format!("{name}.raft_meta.json"))
}

/// Extract `"index":N` following `"<key>":` in the meta JSON text.
fn meta_log_index(text: &str, key: &str) -> Option<u64> {
    let at = text.find(key)?;
    let rest = &text[at + key.len()..];
    let idx_at = rest.find("\"index\":")?;
    let num: String = rest[idx_at + 8..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    num.parse().ok()
}

struct RNode {
    id: u64,
    _dir: tempfile::TempDir,
    root: PathBuf,
    engine: Option<Arc<Engine>>,
    state: Option<Arc<ReplState>>,
    faults: Arc<FaultControl>,
    raft_addr: String,
    node_handle: Option<NodeHandle>,
    runtime: Option<Arc<RaftRuntime>>,
}

impl RNode {
    fn eng(&self) -> Arc<Engine> {
        Arc::clone(self.engine.as_ref().expect("engine present"))
    }
    fn st(&self) -> Arc<ReplState> {
        Arc::clone(self.state.as_ref().expect("state present"))
    }
    fn is_leader(&self) -> bool {
        if let Some(rt) = &self.runtime {
            let rx = rt.raft_handle().metrics();
            let m = rx.borrow();
            return format!("{:?}", m.state) == "Leader" && m.current_leader == Some(self.id);
        }
        false
    }
    fn diag(&self) -> String {
        format!(
            "node {} applied={} term={} status={:?}",
            self.id,
            self.st().applied_seq(),
            self.st().term(),
            self.st().status_rows()
        )
    }
}

struct Cluster {
    nodes: Vec<RNode>,
    peers: Vec<(u64, String)>,
}

impl Cluster {
    async fn start(n: usize) -> Cluster {
        let mut nodes = Vec::new();
        let mut peers = Vec::new();
        for i in 0..n {
            let id = (i + 1) as u64;
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("data");
            std::fs::create_dir_all(&root).expect("root");
            let (engine, state) = make_engine(&root, id);
            let raft_addr = free_addr();
            peers.push((id, raft_addr.clone()));
            nodes.push(RNode {
                id,
                _dir: dir,
                root,
                engine: Some(engine),
                state: Some(state),
                faults: Arc::new(FaultControl::new()),
                raft_addr,
                node_handle: None,
                runtime: None,
            });
        }
        let mut cluster = Cluster { nodes, peers };
        for idx in 0..cluster.nodes.len() {
            cluster.start_runtime(idx).await;
        }
        cluster
    }

    async fn start_runtime(&mut self, idx: usize) {
        let peers = self.peers.clone();
        let (id, raft_addr, faults) = {
            let node = &self.nodes[idx];
            (node.id, node.raft_addr.clone(), Arc::clone(&node.faults))
        };
        let mut handle = None;
        let mut last_err = String::new();
        for _attempt in 0..150 {
            let node = &self.nodes[idx];
            let res = start_node(
                node.eng(),
                node.st(),
                NodeConfig {
                    allow_insecure_loopback: false,
                    secret: Some(SECRET.to_vec()),
                    listen_addr: Some(raft_addr.clone()),
                    follow_addr: None,
                },
            )
            .await;
            match res {
                Ok(h) => {
                    handle = Some(h);
                    break;
                }
                Err(e) => {
                    last_err = e.to_string();
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
        let handle =
            handle.unwrap_or_else(|| panic!("repl listener start addr={raft_addr}: {last_err}"));
        let rcfg = RaftConfig {
            raft_id: id,
            peers,
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: ELECTION_MIN_MS,
            election_timeout_max_ms: ELECTION_MAX_MS,
            heartbeat_ms: HEARTBEAT_MS,
            read_mode: Default::default(),
            write_timeout_ms: 10_000,
            secret: Some(SECRET.to_vec()),
            faults,
        };
        let runtime = start_raft_node(self.nodes[idx].eng(), self.nodes[idx].st(), rcfg)
            .await
            .expect("start raft node");
        let node = &mut self.nodes[idx];
        node.node_handle = Some(handle);
        node.runtime = Some(runtime);
    }

    async fn kill(&mut self, idx: usize) {
        let node = &mut self.nodes[idx];
        if let Some(rt) = node.runtime.take() {
            rt.shutdown().await;
        }
        if let Some(h) = node.node_handle.take() {
            h.shutdown();
        }
    }

    /// Cold restart: kill, drop engine/state, run `damage` on the
    /// data root while down (on-disk edits only), reopen, restart.
    async fn restart_cold(&mut self, idx: usize, damage: &dyn Fn(&Path)) {
        self.kill(idx).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        let (root, id) = {
            let node = &self.nodes[idx];
            (node.root.clone(), node.id)
        };
        {
            let node = &mut self.nodes[idx];
            let old_engine = node.engine.take();
            // #617: cold restart = process death; detached tasks may
            // still hold the old `Arc<Engine>` and its writer claim.
            if let Some(e) = &old_engine {
                e.abandon_replication();
            }
            drop(old_engine);
            drop(node.state.take());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        damage(&root);
        let (engine, state) = make_engine(&root, id);
        let node = &mut self.nodes[idx];
        node.engine = Some(engine);
        node.state = Some(state);
        self.start_runtime(idx).await;
    }

    async fn stop_all(&mut self) {
        for idx in 0..self.nodes.len() {
            self.kill(idx).await;
        }
    }

    fn leader_idx(&self) -> Option<usize> {
        self.nodes.iter().position(|n| n.is_leader())
    }

    async fn wait_leader(&self, timeout: Duration) -> usize {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(i) = self.leader_idx() {
                return i;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no leader elected within {timeout:?} (fence/vote deadlock?): {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

fn try_count(engine: &Engine) -> Option<i64> {
    match engine.execute("SELECT COUNT(*) FROM fences") {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Some(*n),
            _ => None,
        },
        _ => None,
    }
}

async fn wait_count(node: &RNode, want: i64, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    let engine = node.eng();
    loop {
        let last = try_count(&engine);
        if last == Some(want) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {} count never reached {want} (last={last:?}): {}",
            node.id,
            node.diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wiped_follower_meta_survives_two_node_cluster_recovers() {
    let mut cluster = Cluster::start(2).await;
    let leader = cluster.wait_leader(Duration::from_secs(30)).await;
    let follower = 1 - leader;
    let leader_engine = cluster.nodes[leader].eng();
    leader_engine
        .execute("CREATE TABLE fences (ts TIMESTAMP, n LONG)")
        .expect("create table");
    // One row per statement: many commits, so the follower's
    // persisted committed index in its meta file is non-zero well
    // before shutdown (tiered persistence writes every 128 saves).
    for n in 0..ROWS {
        leader_engine
            .execute(&format!(
                "INSERT INTO fences VALUES ('2026-12-11 10:{:02}:{:02}', {n})",
                (n / 60) % 60,
                n % 60
            ))
            .expect("insert row");
    }
    wait_count(&cluster.nodes[follower], ROWS, Duration::from_secs(30)).await;

    // Precondition (non-vacuous): the follower's sibling meta file
    // carries a committed index — that file surviving the data-dir
    // wipe is exactly what triggers the startup fence.
    let follower_root = cluster.nodes[follower].root.clone();
    let follower_meta = meta_path(&follower_root);
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let text = std::fs::read_to_string(&follower_meta).unwrap_or_default();
        if meta_log_index(&text, "\"committed\":").unwrap_or(0) > 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "follower meta never persisted a committed index: {text}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Kill BOTH nodes (survivor first would re-elect via the intact
    // follower before the wipe, masking the deadlock), restart the
    // survivor alone, then wipe-recreate the follower's data dir
    // (meta sibling untouched) and restart it.
    cluster.kill(follower).await;
    cluster.restart_cold(leader, &|_| {}).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    cluster
        .restart_cold(follower, &|root: &Path| {
            std::fs::remove_dir_all(root).expect("wipe follower data dir");
            std::fs::create_dir_all(root).expect("recreate follower data dir");
        })
        .await;

    // Bounded recovery: the survivor must win an election (with
    // the fenced node's vote, its log covers the fence point) and
    // heal the follower to the full pre-wipe row set.
    let new_leader = cluster.wait_leader(Duration::from_secs(60)).await;
    assert_eq!(
        new_leader,
        leader,
        "the intact-log survivor must be the leader: {}",
        cluster.nodes[new_leader].diag()
    );
    wait_count(&cluster.nodes[follower], ROWS, Duration::from_secs(60)).await;

    // The healed cluster serves new writes and replicates them.
    cluster.nodes[new_leader]
        .eng()
        .execute("INSERT INTO fences VALUES ('2026-12-11 11:00:00', 9999)")
        .expect("post-heal insert");
    wait_count(&cluster.nodes[follower], ROWS + 1, Duration::from_secs(30)).await;

    cluster.stop_all().await;
}
