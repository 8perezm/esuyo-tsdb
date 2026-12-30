//! #304 in-process regression tests for snapshot package identity.
//!
//! Pattern from `tests/raft_snapshot_stream.rs`: a real 2-node
//! Raft cluster, rows loaded on the leader, leader snapshot built
//! and log purged. Then, per attack case (the harness sequence in
//! `package_attacks.py att_other_cluster`, adapted in-process):
//! stop all nodes, delete every `.pkg`, restart all nodes, place
//! one tampered package into the new leader's `.snapshots/`, wipe
//! one follower and prove it heals with rows identical to the
//! cluster's, no node fail-stops, and the tampered file is left
//! on disk (ignored, never deleted, never served).
//!
//! Attack cases (N=1 each here; the binary harness runs the
//! foreign-cluster case N>=5 against main and branch):
//!   * renamed own package (valid CRCs, wrong recorded name)
//!   * truncated own package (recorded name, short body)
//!   * bit-flipped own package (recorded name, flipped body byte)
//!
//! The deterministic identity-gate cases (foreign cluster tag,
//! digest-only mismatch, builds counter, follower tag gate) live
//! in the `src/repl/raft.rs` unit tests
//! (`snapshot304_tampered_persisted_packages_are_ignored_and_rebuilt`,
//! `snapshot304_cluster_tag_gate_and_derivation`).
//!
//! Run: `cargo test --features server --test raft_snapshot_identity_304`

#![cfg(feature = "server")]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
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
const SECRET: &[u8] = b"raft-snapshot-identity-304-test-secret";
// >5000 logs: the snapshot policy (LogsSinceLast(5000)) must fire
// during the load so the leader's log is purged past the keep
// window before the attack phases (same shape as
// `raft_snapshot_stream`).
const TOTAL_ROWS: i64 = 12000;
const BATCH: i64 = 100;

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
        ..Default::default()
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
    fn is_leader(&self) -> bool {
        if let Some(rt) = &self.runtime {
            let rx = rt.raft_handle().metrics();
            let m = rx.borrow();
            return format!("{:?}", m.state) == "Leader" && m.current_leader == Some(self.id);
        }
        false
    }
    fn diag(&self) -> String {
        let mut s = format!(
            "node {} failed={:?}",
            self.id,
            self.state
                .as_ref()
                .map(|st| st.raft_info().failed)
                .unwrap_or_default(),
        );
        if let Some(rt) = &self.runtime {
            let rx = rt.raft_handle().metrics();
            let m = rx.borrow();
            s.push_str(&format!(
                " core(state={:?} term={} leader={:?} last_log={:?}) runtime_failed={} reason={:?}",
                m.state,
                m.current_term,
                m.current_leader,
                m.last_log_index,
                rt.is_failed(),
                rt.failed_reason()
            ));
        }
        s
    }
    fn meta_text(&self) -> String {
        let meta = self.root.parent().expect("parent").join(format!(
            "{}.raft_meta.json",
            self.root.file_name().expect("name").to_string_lossy()
        ));
        std::fs::read_to_string(meta).unwrap_or_default()
    }
    fn snap_dir(&self) -> PathBuf {
        self.root.join(".snapshots")
    }
}

struct Cluster {
    nodes: Vec<Node>,
    peers: Vec<(u64, String)>,
}

impl Cluster {
    async fn start(n: usize) -> Cluster {
        std::env::set_var("ESUYO_SNAPSHOT_CHUNK_BYTES", "65536");
        let mut peers: Vec<(u64, String)> = Vec::new();
        let mut nodes: Vec<Node> = Vec::new();
        for i in 0..n {
            let id = (i + 1) as u64;
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("data");
            std::fs::create_dir_all(&root).expect("root");
            let (engine, state) = make_engine(&root, id);
            let raft_addr = free_addr();
            peers.push((id, raft_addr.clone()));
            nodes.push(Node {
                id,
                _dir: dir,
                root,
                engine: Some(engine),
                state: Some(state),
                raft_addr,
                secret: Some(SECRET.to_vec()),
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
        let (node, id, raft_addr, secret) = {
            let node = &self.nodes[idx];
            (
                node.engine.clone(),
                node.id,
                node.raft_addr.clone(),
                node.secret.clone(),
            )
        };
        let engine = node.expect("engine present for start_runtime");
        let state = Arc::clone(self.nodes[idx].state.as_ref().expect("state present"));
        let mut last_err = String::new();
        let mut handle = None;
        for _attempt in 0..150 {
            let res = start_node(
                Arc::clone(&engine),
                Arc::clone(&state),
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
            dial_overrides: std::collections::BTreeMap::new(),
            election_timeout_min_ms: ELECTION_MIN_MS,
            election_timeout_max_ms: ELECTION_MAX_MS,
            heartbeat_ms: HEARTBEAT_MS,
            read_mode: RaftReadMode::ReadIndex,
            write_timeout_ms: 10_000,
            secret: secret.clone(),
            faults: Arc::new(FaultControl::new()),
        };
        let runtime = start_raft_node(Arc::clone(&engine), state, rcfg)
            .await
            .expect("start raft node");
        let node = &mut self.nodes[idx];
        node.node_handle = Some(handle);
        node.runtime = Some(runtime);
    }

    /// Stop one node's runtime/listener and drop its engine+state
    /// (files closed), keeping its root on disk for a reopen.
    async fn stop_node(&mut self, idx: usize) {
        if let Some(rt) = self.nodes[idx].runtime.take() {
            rt.shutdown().await;
        }
        if let Some(h) = self.nodes[idx].node_handle.take() {
            h.shutdown();
        }
        // #617: release the writer claim before drop/reopen (detached
        // net/raft tasks may still hold Arc<Engine> clones; aborting
        // them does not join them).
        if let Some(engine) = &self.nodes[idx].engine {
            engine.abandon_replication();
        }
        let _ = self.nodes[idx].engine.take();
        let _ = self.nodes[idx].state.take();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    /// Reopen one stopped node on its existing root.
    async fn reopen_node(&mut self, idx: usize) {
        let (id, root) = (self.nodes[idx].id, self.nodes[idx].root.clone());
        let (engine, state) = make_engine(&root, id);
        self.nodes[idx].engine = Some(engine);
        self.nodes[idx].state = Some(state);
        self.start_runtime(idx).await;
    }

    /// Wipe one node's root and restart it pristine (it can only
    /// catch up from the leader's snapshot / purged log).
    async fn wipe_and_restart(&mut self, idx: usize) {
        self.stop_node(idx).await;
        let root = self.nodes[idx].root.clone();
        std::fs::remove_dir_all(&root).expect("wipe victim root");
        std::fs::create_dir_all(&root).expect("recreate victim root");
        self.reopen_node(idx).await;
    }

    async fn stop_all(&mut self) {
        for idx in 0..self.nodes.len() {
            self.stop_node(idx).await;
        }
    }

    async fn restart_all(&mut self) {
        for idx in 0..self.nodes.len() {
            self.reopen_node(idx).await;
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

    async fn create_wide_on_leader(&self) -> usize {
        let deadline = std::time::Instant::now() + Duration::from_secs(25);
        loop {
            if let Some(idx) = self.leader_idx() {
                match self.nodes[idx]
                    .eng()
                    .execute("CREATE TABLE wide (ts TIMESTAMP, n LONG, s TEXT)")
                {
                    Ok(_) => return idx,
                    Err(Error::TableExists(_)) => return idx,
                    Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                    Err(e) => panic!("create wide: {e:?}"),
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "create wide never succeeded on a leader: {}",
                self.all_diag()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn insert_wide_on_leader(&self, start_n: i64, count: i64) {
        let want = start_n + count;
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(idx) = self.leader_idx() {
                match insert_wide_batch(&self.nodes[idx].eng(), start_n, count) {
                    Ok(()) => return,
                    Err(Error::NotLeader(_)) => {}
                    Err(Error::OutcomeUnknown(_)) => {
                        let settle = std::time::Instant::now() + Duration::from_secs(3);
                        loop {
                            if let Some(lidx) = self.leader_idx() {
                                if let Some(n) = try_count(&self.nodes[lidx].eng()) {
                                    if n >= want {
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
                    Err(e) => panic!("insert wide on leader: {e:?}"),
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "insert_wide_on_leader never acked start={start_n} count={count}: {}",
                self.all_diag()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

fn payload_for(n: i64) -> String {
    let mut x = (n as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut s = String::with_capacity(128);
    for _ in 0..128 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let c = (x % 62) as u8;
        s.push(match c {
            0..=25 => (b'a' + c) as char,
            26..=51 => (b'A' + c - 26) as char,
            _ => (b'0' + c - 52) as char,
        });
    }
    s
}

fn insert_wide_batch(engine: &Engine, start_n: i64, count: i64) -> Result<(), Error> {
    let mut values = String::new();
    for i in 0..count {
        let n = start_n + i;
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', {}, '{}')",
            (n / 60) % 60,
            n % 60,
            n,
            payload_for(n)
        ));
    }
    engine
        .execute(&format!("INSERT INTO wide VALUES {values}"))
        .map(|_| ())
}

fn try_count(engine: &Engine) -> Option<i64> {
    match engine.execute("SELECT COUNT(*) FROM wide") {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Some(*n),
            _ => None,
        },
        _ => None,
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

/// (count, fnv1a over sorted (n, payload) rows).
fn wide_digest(engine: &Engine) -> (i64, u64) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match engine.execute("SELECT n, s FROM wide") {
            Ok(QueryResult::Rows(rs)) => {
                let mut rows: Vec<(i64, String)> = Vec::new();
                for r in rs.rows() {
                    match (r.first(), r.get(1)) {
                        (Some(Value::Long(n)), Some(Value::Text(s))) => rows.push((*n, s.clone())),
                        other => panic!("unexpected row shape {other:?}"),
                    }
                }
                rows.sort();
                let mut h: u64 = 0xcbf2_9ce4_8422_2325;
                for (n, s) in &rows {
                    for b in n.to_le_bytes().into_iter().chain(s.bytes()) {
                        h ^= b as u64;
                        h = h.wrapping_mul(0x0000_0100_0000_01b3);
                    }
                }
                return (rows.len() as i64, h);
            }
            Ok(other) => panic!("unexpected result {other:?}"),
            Err(e) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "select wide digest never succeeded: {e:?}"
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

fn raft_purged_index(root: &Path) -> u64 {
    let meta = root.parent().expect("parent").join(format!(
        "{}.raft_meta.json",
        root.file_name().expect("name").to_string_lossy()
    ));
    let Ok(text) = std::fs::read_to_string(meta) else {
        return 0;
    };
    let Some(at) = text.find("\"purged\":{") else {
        return 0;
    };
    let tail = &text[at..];
    let Some(iat) = tail.find("\"index\":") else {
        return 0;
    };
    tail[iat + 8..]
        .chars()
        .skip_while(|c| *c == ' ')
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>()
        .parse()
        .unwrap_or(0)
}

async fn wait_purged_at_least(root: &Path, min: u64, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let idx = raft_purged_index(root);
        if idx >= min {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "purged never reached {min} (last={idx}) root={}",
            root.display()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn list_pkgs(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            let p = e.path();
            if p.extension().is_some_and(|x| x == "pkg") {
                out.push(p);
            }
        }
    }
    out.sort();
    out
}

/// Tampered persisted packages placed in a restarted leader's
/// `.snapshots/` are ignored (never served, never deleted): a
/// wiped follower still heals from the leader's own rebuilt
/// snapshot with identical rows and no fail-stop on any node.
#[tokio::test(flavor = "multi_thread")]
async fn snapshot304_tampered_packages_ignored_follower_heals() {
    let mut cluster = Cluster::start(2).await;
    cluster.create_wide_on_leader().await;
    let mut n = 0;
    while n < TOTAL_ROWS {
        cluster.insert_wide_on_leader(n, BATCH).await;
        n += BATCH;
    }
    for node in &cluster.nodes {
        wait_count(node, TOTAL_ROWS, Duration::from_secs(30)).await;
    }
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    cluster.nodes[leader]
        .runtime
        .as_ref()
        .expect("leader runtime")
        .trigger_snapshot()
        .await
        .expect("trigger snapshot");
    wait_purged_at_least(&cluster.nodes[leader].root, 20, Duration::from_secs(60)).await;

    // The leader's persisted package + recorded #304 identity.
    let valid_pkg = {
        let dir = cluster.nodes[leader].snap_dir();
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            let pkgs = list_pkgs(&dir);
            let meta_ok = cluster.nodes[leader]
                .meta_text()
                .contains("\"snapshot_pkg_digest\"");
            if !pkgs.is_empty() && meta_ok {
                break pkgs[0].clone();
            }
            assert!(
                std::time::Instant::now() < deadline,
                "leader never recorded a snapshot package identity: {}",
                cluster.nodes[leader].diag()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let valid_bytes = std::fs::read(&valid_pkg).expect("read valid pkg");
    let valid_name = valid_pkg
        .file_name()
        .expect("pkg name")
        .to_string_lossy()
        .into_owned();
    let leader_digest = wide_digest(&cluster.nodes[leader].eng());
    assert_eq!(leader_digest.0, TOTAL_ROWS);

    // (attack label, file name to place, bytes to place)
    let mut renamed = valid_bytes.clone();
    let attacked_truncated: Vec<u8> = valid_bytes[..valid_bytes.len() - 16].to_vec();
    let mut bitflipped = valid_bytes.clone();
    let mid = bitflipped.len() / 2;
    bitflipped[mid] ^= 0xFF;
    let attacks: Vec<(&str, String, Vec<u8>)> = vec![
        (
            "renamed-own",
            "raft-9999999998-renamed-own.pkg".to_string(),
            std::mem::take(&mut renamed),
        ),
        ("truncated", valid_name.clone(), attacked_truncated),
        ("bit-flipped", valid_name.clone(), bitflipped),
    ];

    for (label, name, bytes) in &attacks {
        // Harness sequence: stop all, delete every package,
        // restart all, place the attack in the leader's dir.
        cluster.stop_all().await;
        for node in &cluster.nodes {
            for p in list_pkgs(&node.snap_dir()) {
                let _ = std::fs::remove_file(p);
            }
        }
        cluster.restart_all().await;
        let lid = cluster.wait_leader(Duration::from_secs(30)).await;
        let snap_dir = cluster.nodes[lid].snap_dir();
        std::fs::create_dir_all(&snap_dir).expect("snap dir");
        let attack_path = snap_dir.join(name);
        std::fs::write(&attack_path, bytes).expect("place attack package");
        eprintln!(
            "snapshot304 case {label}: placed {} on leader {}",
            attack_path.display(),
            cluster.nodes[lid].id
        );

        // Wipe a follower: it must heal from the leader's own
        // snapshot (built on demand after the attack file is
        // ignored), never from the tampered package.
        let victim = if lid == 0 { 1 } else { 0 };
        cluster.wipe_and_restart(victim).await;
        wait_count(&cluster.nodes[victim], TOTAL_ROWS, Duration::from_secs(90)).await;

        let want = wide_digest(&cluster.nodes[lid].eng());
        for (i, node) in cluster.nodes.iter().enumerate() {
            assert_eq!(
                wide_digest(&node.eng()),
                want,
                "case {label}: node {} rows differ from leader",
                node.id
            );
            assert!(
                !node.runtime.as_ref().expect("runtime").is_failed(),
                "case {label}: node {} fail-stopped: {}",
                i,
                node.diag()
            );
        }
        assert!(
            attack_path.exists(),
            "case {label}: ignored attack file must not be deleted"
        );
        eprintln!("snapshot304 case {label}: PASS (healed, fingerprints equal)");
    }
    cluster.stop_all().await;
}
