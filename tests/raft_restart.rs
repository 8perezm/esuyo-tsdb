//! Killed-node restart regression tests (in-process clusters over the
//! real TCP transport; cold restart = drop engine/state and reopen
//! from the same on-disk files, exactly as a relaunched process).
//!
//! The field failure: after a snapshot purge had compacted the WAL,
//! a SIGKILLed node's `.repl_state` still carried a stale
//! `applied_seq` (it is only persisted opportunistically), so on
//! relaunch Openraft tried to re-apply entries `(applied, committed]`
//! that compaction had already removed and startup died with
//! "Failed to get log entries, expected index: [N, N+64), got
//! [None, None)". After two such nodes the cluster had no quorum.

#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::log::{Wal, WalConfig};
use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::raft::{start_raft_node, FaultControl, RaftConfig, RaftRuntime};
use esuyo_tsdb::{
    Engine, EngineOptions, Error, QueryResult, ReplConfig, ReplMode, ReplState, Role, Value,
    WalSync,
};

const ELECTION_MIN_MS: u64 = 300;
const ELECTION_MAX_MS: u64 = 600;
const HEARTBEAT_MS: u64 = 60;
const SECRET: &[u8] = b"raft-cluster-test-secret";

fn default_secret() -> Option<Vec<u8>> {
    Some(SECRET.to_vec())
}

/// A listener address below the usual ephemeral range, distinct per
/// call. Nodes are restarted on the same port, and a port the OS also
/// hands to outgoing connections (which is what binding port 0 returns)
/// can be taken while the node is down.
fn free_addr() -> String {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    // 10_000 + 19_900 + 1_999 stays below Linux's 32_768.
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

/// Extract `"index":N` following `"<key>":{` in the meta JSON text.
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

fn set_persisted_applied_seq(root: &Path, wal_seq: u64) {
    let path = root.join(".repl_state");
    let text = std::fs::read_to_string(&path).expect(".repl_state exists");
    let mut out = String::new();
    for line in text.lines() {
        // Strip the stale CRC trailer; a fresh one is recomputed
        // over the rewritten body below (loader requires it).
        if line.starts_with("crc=") {
            continue;
        }
        if line.starts_with("applied_seq=") {
            out.push_str(&format!("applied_seq={wal_seq}"));
        } else {
            out.push_str(line);
        }
        out.push('\n');
    }
    out.push_str(&format!(
        "crc={:08x}\n",
        esuyo_tsdb::repl::log::crc32c(out.as_bytes())
    ));
    std::fs::write(&path, out).expect("rewrite .repl_state");
}

struct RNode {
    id: u64,
    _dir: tempfile::TempDir,
    root: PathBuf,
    engine: Option<Arc<Engine>>,
    state: Option<Arc<ReplState>>,
    faults: Arc<FaultControl>,
    raft_addr: String,
    secret: Option<Vec<u8>>,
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
            "node {} applied={} status={:?}",
            self.id,
            self.st().applied_seq(),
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
                secret: default_secret(),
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
        let (id, raft_addr, faults, secret) = {
            let node = &self.nodes[idx];
            (
                node.id,
                node.raft_addr.clone(),
                Arc::clone(&node.faults),
                node.secret.clone(),
            )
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
                    secret: secret.clone(),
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
            secret,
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

    /// Cold restart: drop engine/state entirely, reopen from disk.
    /// `damage` runs while the node is down (on-disk edits only).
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
                "no leader: {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn wait_leader_excluding(&self, exclude: usize, timeout: Duration) -> usize {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            for (i, n) in self.nodes.iter().enumerate() {
                if i != exclude && n.is_leader() {
                    return i;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no new leader: {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn partition(&self, idx: usize) {
        let id = self.nodes[idx].id;
        for (i, other) in self.nodes.iter().enumerate() {
            if i == idx {
                continue;
            }
            self.nodes[idx].faults.cut(id, other.id);
            self.nodes[i].faults.set_edge(other.id, id, true, 0);
        }
    }

    fn heal_all(&self) {
        for n in &self.nodes {
            n.faults.heal_all();
        }
    }
}

// ---------------------------------------------------------------------
// SQL helpers (row value `n` doubles as the 1-based row ordinal).
// ---------------------------------------------------------------------

fn try_long(engine: &Engine, sql: &str) -> Option<i64> {
    match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Some(*n),
            _ => None,
        },
        _ => None,
    }
}

fn try_count(engine: &Engine) -> Option<i64> {
    try_long(engine, "SELECT COUNT(*) FROM trades")
}

fn try_sum(engine: &Engine) -> Option<i64> {
    match engine.execute("SELECT SUM(n) FROM trades") {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Some(*n),
            // Task N3 (§11.4): sum(bigint) returns exact numeric.
            Some(Value::Numeric(d)) => i64::try_from(d.coeff_i128_at_scale(0)?).ok(),
            _ => None,
        },
        _ => None,
    }
}

async fn wait_count(node: &RNode, want: i64, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    let engine = node.eng();
    loop {
        if let Some(n) = try_count(&engine) {
            if n >= want {
                return;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {} count never reached {want}: {}",
            node.id,
            node.diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Create the table on whoever is currently leader, retrying
/// across leader changes (mirrors `tests/raft_cluster.rs`).
async fn create_trades_on_leader(cluster: &Cluster) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx]
                .eng()
                .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
            {
                Ok(_) => return,
                Err(Error::TableExists(_)) => return,
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                Err(e) => panic!("create trades: {e:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "create trades never succeeded on a leader: {}",
            cluster
                .nodes
                .iter()
                .map(|n| n.diag())
                .collect::<Vec<_>>()
                .join(" | ")
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Insert the single row with ordinal `n` (value == n) on the current
/// leader, retrying across leader changes. Returns once acked.
async fn insert_one_on_leader(cluster: &Cluster, n: i64) {
    let sql = format!("INSERT INTO trades VALUES ('2026-12-11 10:00:00', {n})");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx].eng().execute(&sql) {
                Ok(_) => return,
                Err(Error::NotLeader(_)) => {}
                Err(Error::OutcomeUnknown(_)) => {
                    // Settle: the row may have committed; only treat
                    // the write as acked once the count proves it.
                    let settle = std::time::Instant::now() + Duration::from_secs(3);
                    loop {
                        if let Some(lidx) = cluster.leader_idx() {
                            if let Some(c) = try_count(&cluster.nodes[lidx].eng()) {
                                if c >= n {
                                    return;
                                }
                            }
                        }
                        if std::time::Instant::now() >= settle {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
                Err(e) => panic!("insert {n}: {e:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "insert {n} never acked"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_purged_at_least(node_root: &Path, min_index: u64, timeout: Duration) {
    let path = meta_path(node_root);
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if let Ok(text) = std::fs::read_to_string(&path) {
            if let Some(idx) = meta_log_index(&text, "\"purged\":") {
                if idx >= min_index {
                    return;
                }
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "purged never reached {min_index}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn trigger_snapshot_and_purge(cluster: &Cluster, idx: usize) {
    let rt = Arc::clone(cluster.nodes[idx].runtime.as_ref().expect("runtime"));
    rt.trigger_snapshot().await.expect("trigger snapshot");
    wait_purged_at_least(&cluster.nodes[idx].root, 40, Duration::from_secs(60)).await;
}

/// The exact field state: snapshot purge has compacted the WAL past
/// the persisted `.repl_state` applied watermark (hand-set to 0,
/// simulating the lag a SIGKILL froze in place). The relaunched
/// node must boot, elect itself, and serve every acked row.
#[tokio::test(flavor = "multi_thread")]
async fn cold_restart_after_purge_with_stale_applied() {
    let mut cluster = Cluster::start(1).await;
    cluster.wait_leader(Duration::from_secs(30)).await;
    create_trades_on_leader(&cluster).await;
    let leader = cluster.leader_idx().expect("leader");
    for n in 1..=150i64 {
        insert_one_on_leader(&cluster, n).await;
    }
    trigger_snapshot_and_purge(&cluster, leader).await;

    cluster
        .restart_cold(0, &|root| set_persisted_applied_seq(root, 0))
        .await;

    cluster.wait_leader(Duration::from_secs(30)).await;
    let got = try_count(&cluster.nodes[0].eng()).expect("count after restart");
    assert_eq!(got, 150, "acked rows lost across cold restart");
    let sum = try_sum(&cluster.nodes[0].eng()).expect("sum after restart");
    assert_eq!(sum, (150 * 151) / 2);
    cluster.stop_all().await;
}

/// A node whose WAL floor genuinely jumped past every durable
/// coverage proof (here: `reset_to(100_000)` while down, as a torn
/// install/compaction crash window can leave) must still start:
/// it boots fenced (refuses to vote/campaign), heals from the
/// leader's snapshot, and only then resumes normal participation.
#[tokio::test(flavor = "multi_thread")]
async fn damaged_wal_floor_gap_boots_fenced_and_heals_from_snapshot() {
    let mut cluster = Cluster::start(3).await;
    cluster.wait_leader(Duration::from_secs(30)).await;
    create_trades_on_leader(&cluster).await;
    let leader = cluster.leader_idx().expect("leader");
    for n in 1..=150i64 {
        insert_one_on_leader(&cluster, n).await;
    }
    for node in &cluster.nodes {
        wait_count(node, 150, Duration::from_secs(30)).await;
    }
    trigger_snapshot_and_purge(&cluster, leader).await;

    let victim = (0..3).find(|&i| i != leader).expect("a follower");
    cluster.partition(victim);
    cluster
        .restart_cold(victim, &|root| {
            let wal_dir = root.join("wal");
            let wal = Wal::open(
                &wal_dir,
                WalConfig {
                    segment_bytes: 1 << 20,
                    sync: WalSync::Batch,
                },
            )
            .expect("open wal for damage");
            wal.reset_to(100_000, 1, 1).expect("damage: wal floor jump");
            wal.close().expect("close damaged wal");
        })
        .await;

    // Booted (start_runtime expects success) and fenced while cut
    // off from the leader: it must not campaign or grant votes.
    let mpath = meta_path(&cluster.nodes[victim].root);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let text = std::fs::read_to_string(&mpath).unwrap_or_default();
        if text.contains("\"fenced\":true") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "damaged node never entered fenced state; meta={text}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(
        !cluster.nodes[victim].is_leader(),
        "fenced damaged node must never become leader"
    );

    // Heal: the leader's snapshot replaces its state wholesale.
    cluster.heal_all();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        assert!(
            !cluster.nodes[victim].is_leader(),
            "damaged node became leader during heal"
        );
        if try_count(&cluster.nodes[victim].eng()) == Some(150) {
            let text = std::fs::read_to_string(&mpath).unwrap_or_default();
            if !text.contains("\"fenced\":true") {
                break;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "damaged node did not heal: {}",
            cluster.nodes[victim].diag()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for node in &cluster.nodes {
        wait_count(node, 150, Duration::from_secs(30)).await;
        let sum = try_sum(&node.eng()).expect("sum");
        assert_eq!(sum, (150 * 151) / 2, "node {} sum mismatch", node.id);
    }
    cluster.stop_all().await;
}

/// Kill/relaunch loop (in-process cold restarts): alternate leader
/// and follower victims; after every round every acknowledged row
/// must be present, with the exact expected sum, on all nodes.
#[tokio::test(flavor = "multi_thread")]
async fn kill_relaunch_loop_preserves_acked_rows() {
    let mut cluster = Cluster::start(3).await;
    cluster.wait_leader(Duration::from_secs(30)).await;
    create_trades_on_leader(&cluster).await;
    let mut acked: i64 = 0;
    for n in 1..=160i64 {
        insert_one_on_leader(&cluster, n).await;
        acked = n;
    }
    trigger_snapshot_and_purge(&cluster, cluster.leader_idx().expect("leader")).await;
    for node in &cluster.nodes {
        wait_count(node, acked, Duration::from_secs(30)).await;
    }

    for round in 1..=6u32 {
        for _ in 0..10 {
            acked += 1;
            insert_one_on_leader(&cluster, acked).await;
        }
        let want_sum = acked * (acked + 1) / 2;
        for node in &cluster.nodes {
            wait_count(node, acked, Duration::from_secs(30)).await;
        }
        let cur_leader = cluster.leader_idx().expect("leader");
        let victim = if round % 2 == 1 {
            cur_leader
        } else {
            (0..3).find(|&i| i != cur_leader).expect("follower")
        };
        if victim == cur_leader {
            // Survivors must elect a new leader while the victim is
            // still down (restarting it first lets it simply re-win
            // the election, which proves nothing about quorum).
            cluster.kill(victim).await;
            cluster
                .wait_leader_excluding(victim, Duration::from_secs(30))
                .await;
            cluster.restart_cold(victim, &|_| {}).await;
        } else {
            cluster.restart_cold(victim, &|_| {}).await;
        }
        cluster.wait_leader(Duration::from_secs(30)).await;
        for node in &cluster.nodes {
            wait_count(node, acked, Duration::from_secs(30)).await;
            let sum = try_sum(&node.eng()).expect("sum");
            assert_eq!(
                sum, want_sum,
                "round {round}: node {} lost acked rows",
                node.id
            );
        }
        println!("round {round}: victim {victim} restarted, {acked} rows intact");
    }
    cluster.stop_all().await;
}
