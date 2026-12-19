//! Snap1 (round 2) in-repo end-to-end tests for chunked Raft
//! snapshot streaming (`src/repl/raft.rs` RPCs 26/27, package v2).
//!
//! Each test drives the REAL add-node catch-up path: a 2-node
//! cluster loads a few MiB of payload rows, the leader snapshots
//! and purges its log (persisted `purged` index advances past the
//! keep-window, the same oracle `raft_cluster.rs` uses), then a
//! pristine node 3 is added via the signed admin `add-node` path.
//! Because the leader's log no longer reaches index 0, node 3 can
//! only catch up by receiving the leader's snapshot package.
//!
//! The chunk size is forced to the product minimum (64 KiB) via
//! `ESUYO_SNAPSHOT_CHUNK_BYTES` before any node starts (the var is
//! read when the Raft `Config` is built, `snapshot_chunk_bytes()`),
//! so a few-MiB package must arrive as many chunks. Two
//! test-only counters on `FaultControl` make the behaviour
//! observable instead of vacuous:
//!   * `snapshot_chunks_sent()` — chunks sent by the leader;
//!   * `snapshot_chunk_crc_refusals()` — corrupt chunks refused
//!     by the follower.
//!   * the follower's persisted raft-meta `purged` index proves a
//!     snapshot really was installed (log replay never advances it).
//!
//! Negative controls (run by hand in a scratch copy, recorded in
//! snapshot streaming): (a) ignoring the chunk-size env (always
//! 4 MiB) makes the multi-chunk assertion fail; (b) removing the
//! receiver CRC check makes the refusal counter stay 0 and the
//! corrupt-chunk assertion fail; (c) restoring the 200 ms
//! `install_snapshot_timeout` makes the slow-install test fail
//! its zero-failed-attempts assertion (the 3 s install delay
//! inside the final chunk RPC exceeds the leader's patience and
//! the attempt fails; the follower still installs, so eventual
//! catch-up alone would NOT detect it — the failed-attempt
//! counter assertion does).
//!
//! Run: `cargo test --features server --test raft_snapshot_stream`
//! All tests in this binary set the same chunk-size env value, so
//! they are safe under the default parallel test runner.

#![cfg(feature = "server")]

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
const SECRET: &[u8] = b"raft-snapshot-stream-test-secret";
const ADMIN_LABEL: &str = "snapshot-stream-test-admin";
/// 20_000 rows x 128-byte payloads ~= 2.6 MB of table data, i.e.
/// ~40 chunks at the 64 KiB test chunk size.
const TOTAL_ROWS: i64 = 20_000;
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
        if let Some(rt) = &self.runtime {
            let rx = rt.raft_handle().metrics();
            let m = rx.borrow();
            return format!("{:?}", m.state) == "Leader" && m.current_leader == Some(self.id);
        }
        false
    }
    fn voters(&self) -> std::collections::BTreeSet<u64> {
        match &self.runtime {
            Some(rt) => {
                let rx = rt.raft_handle().metrics();
                let m = rx.borrow();
                m.membership_config.membership().voter_ids().collect()
            }
            None => std::collections::BTreeSet::new(),
        }
    }
    fn faults(&self) -> Arc<FaultControl> {
        self.runtime.as_ref().expect("runtime present").faults()
    }
    fn diag(&self) -> String {
        let mut s = format!(
            "node {} applied={} voters={:?} failed={:?}",
            self.id,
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
    async fn start(n: usize) -> Cluster {
        // Force the minimum product chunk size BEFORE any Raft
        // Config is built (read at node start).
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
        let mut cluster = Cluster { nodes };
        for idx in 0..cluster.nodes.len() {
            cluster.start_runtime(idx, &peers).await;
        }
        cluster
    }

    async fn start_runtime(&mut self, idx: usize, peers: &[(u64, String)]) {
        let peers: Vec<(u64, String)> = peers.to_vec();
        let (mut handle, id, raft_addr, secret) = {
            let node = &self.nodes[idx];
            (None, node.id, node.raft_addr.clone(), node.secret.clone())
        };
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
        let node = &self.nodes[idx];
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
        let runtime = start_raft_node(node.eng(), node.st(), rcfg)
            .await
            .expect("start raft node");
        let node = &mut self.nodes[idx];
        node.node_handle = Some(handle);
        node.runtime = Some(runtime);
    }

    async fn add_pristine_node(&mut self) -> usize {
        let id = self.nodes.iter().map(|n| n.id).max().unwrap_or(0) + 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state) = make_engine(&root, id);
        let raft_addr = free_addr();
        self.nodes.push(Node {
            id,
            _dir: dir,
            root,
            engine: Some(engine),
            state: Some(state),
            raft_addr: raft_addr.clone(),
            secret: Some(SECRET.to_vec()),
            node_handle: None,
            runtime: None,
        });
        let idx = self.nodes.len() - 1;
        let mut peers: Vec<(u64, String)> = self
            .nodes
            .iter()
            .map(|n| (n.id, n.raft_addr.clone()))
            .collect();
        peers.sort_by_key(|(id, _)| *id);
        self.start_runtime(idx, &peers).await;
        idx
    }

    async fn stop_all(&mut self) {
        for node in self.nodes.iter_mut() {
            if let Some(rt) = node.runtime.take() {
                rt.shutdown().await;
            }
            if let Some(h) = node.node_handle.take() {
                h.shutdown();
            }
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

    async fn wait_voters(&self, idx: usize, want: &[u64], timeout: Duration) {
        let want: std::collections::BTreeSet<u64> = want.iter().copied().collect();
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let got = self.nodes[idx].voters();
            if got == want {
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

    /// Insert `count` wide rows starting at `start_n` on whoever is
    /// leader now, retrying across leader changes (settling
    /// `OutcomeUnknown` against the row count first).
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

/// Deterministic 128-char payload per row (xorshift64): varied
/// enough that the snapshot package is really a few MiB.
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

/// (count, fnv1a over sorted (n, payload) rows) — equal iff the
/// two nodes hold the same rows byte-for-byte at the SQL level.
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

/// Persisted purged Raft log index from a node's raft meta file
/// (mirrors the `raft_cluster.rs` oracle).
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

async fn admin(node: &Node, op: &str, arg: &str) -> Result<String, String> {
    let secret = node.secret.clone();
    admin_command(&node.raft_addr, &secret, ADMIN_LABEL, op, arg)
        .await
        .map_err(|e| e.to_string())
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Clean,
    CorruptChunk,
    SlowInstall,
}

/// Shared scenario: 2-node cluster, few-MiB wide load, leader
/// snapshot + purge, then add pristine node 3 through the real
/// admin path and prove snapshot catch-up (rows, digest, follower
/// purged index). Returns (total chunks sent cluster-wide,
/// follower CRC refusals, follower purged index, add->catchup
/// elapsed, failed stream attempts).
async fn run_scenario(mode: Mode) -> (u64, u64, u64, Duration, u64) {
    let mut cluster = Cluster::start(2).await;
    cluster.create_wide_on_leader().await;
    let mut n = 0;
    while n < TOTAL_ROWS {
        cluster.insert_wide_on_leader(n, BATCH).await;
        n += BATCH;
    }
    // Wait for the load to apply everywhere before snapshot+purge.
    for node in &cluster.nodes {
        wait_count(node, TOTAL_ROWS, Duration::from_secs(30)).await;
    }
    // Snapshot + purge on the leader so node 3 cannot log-catch-up.
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    cluster.nodes[leader]
        .runtime
        .as_ref()
        .expect("leader runtime")
        .trigger_snapshot()
        .await
        .expect("trigger snapshot");
    wait_purged_at_least(&cluster.nodes[leader].root, 20, Duration::from_secs(60)).await;

    let idx3 = cluster.add_pristine_node().await;
    assert_eq!(cluster.nodes[idx3].id, 3);
    match mode {
        Mode::CorruptChunk => {
            // Arm the one-shot corruption on every current node;
            // only the leader's snapshot sender will consume it.
            for node in &cluster.nodes[..idx3] {
                node.faults().corrupt_next_snapshot_chunk();
            }
        }
        Mode::SlowInstall => {
            cluster.nodes[idx3]
                .faults()
                .set_snapshot_install_delay_ms(3_000);
        }
        Mode::Clean => {}
    }

    let addr3 = cluster.nodes[idx3].raft_addr.clone();
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let t0 = std::time::Instant::now();
    let reply = admin(&cluster.nodes[leader], "add-node", &format!("3={addr3}"))
        .await
        .unwrap_or_else(|e| {
            panic!(
                "add-node 3 admin command failed: {e}; cluster: {}",
                cluster.all_diag()
            )
        });
    assert!(
        reply.starts_with("added node 3"),
        "unexpected add-node reply: {reply:?}; cluster: {}",
        cluster.all_diag()
    );
    cluster
        .wait_voters(leader, &[1, 2, 3], Duration::from_secs(60))
        .await;
    wait_count(&cluster.nodes[idx3], TOTAL_ROWS, Duration::from_secs(60)).await;
    let elapsed = t0.elapsed();

    // Snapshot (not log replay) delivered node 3: its persisted
    // purged index advanced past the leader's purge point.
    let purged3 = raft_purged_index(&cluster.nodes[idx3].root);
    assert!(
        purged3 > 20,
        "node 3 never installed a snapshot (its purged index={purged3}): {}",
        cluster.nodes[idx3].diag()
    );
    // Rows identical to the leader's, payloads included.
    let (c3, h3) = wide_digest(&cluster.nodes[idx3].eng());
    let (cl, hl) = wide_digest(&cluster.nodes[leader].eng());
    assert_eq!((c3, h3), (cl, hl), "node 3 rows differ from leader");
    assert_eq!(c3, TOTAL_ROWS);

    let chunks_sent: u64 = cluster
        .nodes
        .iter()
        .map(|node| node.faults().snapshot_chunks_sent())
        .sum();
    let crc_refusals = cluster.nodes[idx3].faults().snapshot_chunk_crc_refusals();
    let stream_failures: u64 = cluster
        .nodes
        .iter()
        .map(|node| node.faults().snapshot_stream_attempt_failures())
        .sum();
    cluster.stop_all().await;
    (chunks_sent, crc_refusals, purged3, elapsed, stream_failures)
}

/// Multi-chunk streaming through real add-node catch-up at the
/// minimum chunk size. Fails if the chunk-size env is ignored
/// (package would go in ~1 chunk), if the snapshot path is
/// bypassed (follower purged index stays 0), or if rows differ.
#[tokio::test(flavor = "multi_thread")]
async fn snapshot_stream_multichunk_add_node_catchup() {
    let (chunks, crc, purged3, _elapsed, failures) = run_scenario(Mode::Clean).await;
    assert_eq!(crc, 0, "clean transfer must not see CRC refusals");
    assert_eq!(failures, 0, "clean transfer must not see stream failures");
    assert!(
        chunks >= 8,
        "expected a multi-chunk transfer (>=8 chunks of 64 KiB), sent {chunks}"
    );
    assert!(purged3 > 20, "follower purged index {purged3}");
}

/// One corrupted chunk is refused at the receiver (CRC) and the
/// leader's retry delivers the full correct snapshot. Fails if
/// the CRC check / refusal counting is removed (counter stays 0)
/// or if corrupted bytes were installed (digest mismatch).
#[tokio::test(flavor = "multi_thread")]
async fn snapshot_stream_corrupt_chunk_refused_and_retried() {
    let (chunks, crc, _purged3, _elapsed, _failures) = run_scenario(Mode::CorruptChunk).await;
    assert!(
        crc >= 1,
        "corrupt chunk was never refused by the follower (refusals={crc}, chunks_sent={chunks})"
    );
    // Retry after the refusal re-sends the package: strictly more
    // chunks than one clean multi-chunk transfer (>=8).
    assert!(
        chunks >= 9,
        "expected refusal + full retry (>=9 chunks sent), sent {chunks}"
    );
}

/// A follower whose snapshot install takes 3 s still catches up:
/// the final chunk RPC (which contains the install) must not be
/// killed by a short leader-side timeout. Fails (wait_count
/// timeout) if `install_snapshot_timeout` regresses to the old
/// 200 ms default, because every attempt would exceed it. The
/// elapsed>=2.5s assertion proves the 3 s delay really ran.
#[tokio::test(flavor = "multi_thread")]
async fn snapshot_stream_slow_install_catches_up() {
    let (chunks, crc, _purged3, elapsed, failures) = run_scenario(Mode::SlowInstall).await;
    assert_eq!(crc, 0, "slow-install transfer must not see CRC refusals");
    assert_eq!(
        failures, 0,
        "slow install must not fail any stream attempt \
         (a regressed install_snapshot_timeout makes the leader \
         time out the final-chunk RPC and retry)"
    );
    assert!(
        chunks >= 8,
        "expected a multi-chunk transfer (>=8 chunks), sent {chunks}"
    );
    assert!(
        elapsed >= Duration::from_millis(2_500),
        "3s install delay did not run (add->catchup took {elapsed:?})"
    );
}
