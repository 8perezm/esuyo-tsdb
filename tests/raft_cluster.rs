//! Phase 6a Raft consensus tests: in-process 1/3/5-node clusters over
//! the real TCP transport (port 0 allocated first), an in-process
//! per-edge fault layer (drop/delay/partition/heal, apply pause), and
//! kill/restart at seeded points.
//!
//! Ignored soak variants (documented long runs):
//!   cargo test --features server --test raft_cluster -- --ignored
//! These repeat the acked-writes-survive-leader-kill loop with many
//! more seeds / longer churn and are excluded from the default
//! (<180s debug) suite.

#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use esuyo_tsdb::gateway::{start as gw_start, GatewayConfig, NodeSpec};
use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::repl::net::{admin_command, start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::raft::{
    start_raft_node, FaultControl, RaftConfig, RaftReadMode, RaftRuntime,
};
#[cfg(feature = "fault-inject")]
use esuyo_tsdb::{
    arm_delete_pause_for, delete_pause_reached, release_delete_pause, set_alter_fault,
    ALTER_FAULT_AFTER_FLIP, ALTER_FAULT_AFTER_MARKER, ALTER_FAULT_MID_BUILD,
    ALTER_FAULT_MID_SCHEMA, ALTER_FAULT_PRE_FLIP,
};
use esuyo_tsdb::{
    CancelToken, Engine, EngineOptions, Error, QueryResult, ReplConfig, ReplMode, ReplState, Role,
    Value, WalSync,
};

const ELECTION_MIN_MS: u64 = 300;
const ELECTION_MAX_MS: u64 = 600;
const HEARTBEAT_MS: u64 = 60;
const SECRET: &[u8] = b"raft-cluster-test-secret";

/// A listener address below the usual ephemeral range, distinct per
/// call. Nodes are restarted on the same port, and a port the OS also
/// hands to outgoing connections (which is what binding port 0 returns)
/// can be taken while the node is down. Each test process gets its own
/// loopback address: every cluster here uses the same secret and node
/// ids, so a port shared with a concurrent run would join the two.
fn free_addr() -> String {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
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
    pg: Option<ServerHandle>,
    pg_addr: Option<std::net::SocketAddr>,
}

impl RNode {
    fn eng(&self) -> Arc<Engine> {
        Arc::clone(self.engine.as_ref().expect("engine present"))
    }
    fn st(&self) -> Arc<ReplState> {
        Arc::clone(self.state.as_ref().expect("state present"))
    }
    fn raft_state(&self) -> String {
        self.st().raft_info().raft_state
    }
    fn diag(&self) -> String {
        let mut s = format!(
            "node {} raft_state={} term={} applied={} failed={:?} status_rows={:?}",
            self.id,
            self.raft_state(),
            self.st().term(),
            self.applied(),
            self.st().raft_info().failed,
            self.st().status_rows()
        );
        if let Some(rt) = &self.runtime {
            let h = rt.raft_handle();
            let rx = h.metrics();
            let m = rx.borrow();
            s.push_str(&format!(
                " core(state={:?} term={} leader={:?} running={:?} last_log={:?} last_applied={:?}) runtime_failed={} reason={:?}",
                m.state,
                m.current_term,
                m.current_leader,
                m.running_state,
                m.last_log_index,
                m.last_applied,
                rt.is_failed(),
                rt.failed_reason()
            ));
        }
        s
    }
    fn is_leader(&self) -> bool {
        // Prefer the Raft core's live metrics (updated immediately)
        // over the watcher's mirrored raft_state (refreshed ~300ms).
        if let Some(rt) = &self.runtime {
            let rx = rt.raft_handle().metrics();
            let m = rx.borrow();
            return format!("{:?}", m.state) == "Leader" && m.current_leader == Some(self.id);
        }
        self.raft_state() == "leader"
    }
    fn applied(&self) -> u64 {
        self.st().applied_seq()
    }
}

struct Cluster {
    nodes: Vec<RNode>,
    peers: Vec<(u64, String)>,
    read_mode: RaftReadMode,
    write_timeout_ms: u64,
}

impl Cluster {
    async fn start(n: usize, read_mode: RaftReadMode, secret: Option<Vec<u8>>) -> Cluster {
        Self::start_with_write_timeout(n, read_mode, secret, 10_000).await
    }

    async fn start_with_write_timeout(
        n: usize,
        read_mode: RaftReadMode,
        secret: Option<Vec<u8>>,
        write_timeout_ms: u64,
    ) -> Cluster {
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
                secret: secret.clone(),
                node_handle: None,
                runtime: None,
                pg: None,
                pg_addr: None,
            });
        }
        let mut cluster = Cluster {
            nodes,
            peers,
            read_mode,
            write_timeout_ms,
        };
        for idx in 0..cluster.nodes.len() {
            cluster.start_runtime(idx).await;
        }
        cluster
    }

    async fn start_runtime(&mut self, idx: usize) {
        // (Re)bind the repl listener (retry: a socket we just aborted
        // may linger in TIME_WAIT for a moment), then start Raft.
        let peers = self.peers.clone();
        let (mut handle, id, raft_addr, secret, faults, read_mode, write_timeout_ms) = {
            let node = &self.nodes[idx];
            (
                None,
                node.id,
                node.raft_addr.clone(),
                node.secret.clone(),
                Arc::clone(&node.faults),
                self.read_mode,
                self.write_timeout_ms,
            )
        };
        let mut last_err = String::new();
        for _attempt in 0..150 {
            let node = &self.nodes[idx];
            let res = start_node(
                node.eng(),
                node.st(),
                NodeConfig {
                    allow_insecure_loopback: secret.is_none(),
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
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: ELECTION_MIN_MS,
            election_timeout_max_ms: ELECTION_MAX_MS,
            heartbeat_ms: HEARTBEAT_MS,
            read_mode,
            // Explicit generous timeout: the derived default
            // (4x election_max = 2.4s here) is too tight for a commit
            // round under parallel-suite CPU contention. Long
            // ignored tests (400k COPY) raise it via
            // `start_with_write_timeout` — a 400k-row commit merge
            // confirmation legitimately exceeds 10s in debug builds
            // under server load.
            write_timeout_ms,
            secret: secret.clone(),
            faults,
        };
        let runtime = start_raft_node(node.eng(), node.st(), rcfg)
            .await
            .expect("start raft node");
        let node = &mut self.nodes[idx];
        node.node_handle = Some(handle);
        node.runtime = Some(runtime);
    }

    /// Simulate a crash of one node: shut its Raft core down and abort
    /// its listener. The engine/state (disk data) survive, exactly as
    /// files survive a process kill; a cold restart is `restart_cold`.
    async fn kill(&mut self, idx: usize) {
        let node = &mut self.nodes[idx];
        if let Some(pg) = node.pg.take() {
            pg.shutdown().await;
            node.pg_addr = None;
        }
        if let Some(rt) = node.runtime.take() {
            rt.shutdown().await;
        }
        if let Some(h) = node.node_handle.take() {
            h.shutdown();
        }
    }

    /// Warm restart: same in-memory engine, new Raft core + listener.
    async fn restart_warm(&mut self, idx: usize) {
        self.start_runtime(idx).await;
    }

    /// Cold restart: drop engine/state entirely, reopen from disk.
    async fn restart_cold(&mut self, idx: usize) {
        self.kill(idx).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        let (root, id) = {
            let node = &self.nodes[idx];
            (node.root.clone(), node.id)
        };
        {
            let node = &mut self.nodes[idx];
            let old_engine = node.engine.take();
            let old_state = node.state.take();
            drop(old_engine);
            drop(old_state);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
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
                "no raft leader elected within {timeout:?}: {}",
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
                "no new leader elected within {timeout:?} (excluding {exclude}): {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join("\n")
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Create the `trades` table on whoever is currently leader,
    /// retrying across (rare, under parallel load) leader changes
    /// between election observation and the first write. Returns the
    /// leader index that acked the create.
    async fn create_trades_on_leader(&self) -> usize {
        let deadline = std::time::Instant::now() + Duration::from_secs(25);
        loop {
            if let Some(idx) = self.leader_idx() {
                match self.nodes[idx]
                    .eng()
                    .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
                {
                    Ok(_) => return idx,
                    // A previous attempt whose ack was lost may have
                    // committed; the retry then reports TableExists.
                    Err(Error::TableExists(_)) => return idx,
                    Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                    Err(e) => panic!("create trades: {e:?}"),
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "create trades never succeeded on a leader: {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Insert one batch on whoever is leader right now, retrying
    /// across leader changes (routine under parallel-suite load: the
    /// observed leader can step down between `leader_idx()` and the
    /// propose). `OutcomeUnknown` is settled against the current
    /// leader's linearizable count before any retry, exactly like a
    /// real client must. Returns the leader index that acked.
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
                "insert_batch_on_leader never acked start={start_n} count={count}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Execute one mutating statement on whoever is leader right
    /// now, retrying across leader changes (routine under
    /// parallel-suite load: the observed leader can step down
    /// between `leader_idx()` and the propose — issue #341).
    /// `OutcomeUnknown` is settled against the current leader by
    /// the `settled` observation before any retry, exactly like a
    /// real client must; a non-leader error whose effect is already
    /// observable (e.g. a retried CREATE/ALTER landing twice) also
    /// settles. Returns the leader index that acked.
    async fn execute_write_on_leader(&self, sql: &str, settled: impl Fn(&Engine) -> bool) -> usize {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(idx) = self.leader_idx() {
                match self.nodes[idx].eng().execute(sql) {
                    Ok(_) => return idx,
                    Err(Error::NotLeader(_)) => {}
                    Err(Error::OutcomeUnknown(_)) => {
                        let settle = std::time::Instant::now() + Duration::from_secs(3);
                        while std::time::Instant::now() < settle {
                            if let Some(lidx) = self.leader_idx() {
                                if settled(&self.nodes[lidx].eng()) {
                                    return lidx;
                                }
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                    Err(e) => {
                        if settled(&self.nodes[idx].eng()) {
                            return idx;
                        }
                        panic!("execute_write_on_leader({sql:?}): {e:?}");
                    }
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "execute_write_on_leader never acked {sql:?}: {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Cut all traffic between node `idx` and every other node
    /// (directed-edge faults in both directions).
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

    async fn start_pg(&mut self, idx: usize) {
        let node = &mut self.nodes[idx];
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 50,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(node.st()),
            copy_chunk_rows: 100_000,
            result_memory_limit_bytes: 0,
            ..Default::default()
        };
        let server = pg_start(node.eng(), cfg).await.expect("pg start");
        let node = &mut self.nodes[idx];
        node.pg_addr = Some(server.local_addr());
        node.pg = Some(server);
    }
}

// ---------------------------------------------------------------------
// SQL helpers
// ---------------------------------------------------------------------

fn create_table(engine: &Engine) {
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
        .expect("create trades");
}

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

fn count(engine: &Engine) -> i64 {
    // Retry through transient leader-read errors (election churn
    // under parallel-suite load): the value itself is still asserted
    // exactly once a read succeeds.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(n) = try_count(engine) {
            return n;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "count never succeeded within 20s"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

async fn wait_count(node: &RNode, want: i64, timeout: Duration) {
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

async fn wait_applied(node: &RNode, want: u64, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if node.applied() >= want {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {} applied never reached {want}: {}",
            node.id,
            node.diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn values(engine: &Engine) -> Vec<i64> {
    // Retry through transient leader-read errors (see count()).
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        match engine.execute("SELECT n FROM trades") {
            Ok(result) => break values_from_result(result),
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

fn values_from_result(result: QueryResult) -> Vec<i64> {
    match result {
        QueryResult::Rows(rs) => {
            let mut out: Vec<i64> = rs
                .rows()
                .iter()
                .map(|r| match r.first() {
                    Some(Value::Long(n)) => *n,
                    other => panic!("unexpected value {other:?}"),
                })
                .collect();
            out.sort_unstable();
            out
        }
        other => panic!("unexpected result {other:?}"),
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
/// `#397 Step 1b oracle change:` the per-partition `.manifest` is
/// also excluded — its `lsn`/trailer CRC certify at each node's own
/// checkpoint-sample times, so byte equality across nodes is not a
/// valid oracle for it (its column CRCs still mirror `.checksums`,
/// which IS compared).
fn state_digest(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(dir: &Path, base: &Path, map: &mut BTreeMap<String, Vec<u8>>) {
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
    let mut map = BTreeMap::new();
    walk(root, root, &mut map);
    map
}

/// `.attrs` is a per-node cache written when a partition is closed or
/// evicted, so one replica may have it while another does not yet. A
/// one-sided file must still tell the truth about that node's column;
/// when both sides have it, the bytes are compared like any other file.
fn drop_one_sided_attrs(map: &mut BTreeMap<String, Vec<u8>>, other: &BTreeMap<String, Vec<u8>>) {
    let one_sided: Vec<String> = map
        .keys()
        .filter(|k| k.ends_with("/.attrs") && !other.contains_key(*k))
        .cloned()
        .collect();
    for key in one_sided {
        let dir = key.trim_end_matches(".attrs").to_string();
        let text = String::from_utf8_lossy(&map[&key]).into_owned();
        for line in text.lines() {
            let parts: Vec<&str> = line.split_whitespace().collect();
            if let ["sorted", column, "1"] = parts[..] {
                let bytes = &map[&format!("{dir}{column}")];
                let values: Vec<i64> = bytes
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .map(|c| i64::from_le_bytes(*c))
                    .collect();
                assert!(
                    values.windows(2).all(|w| w[0] <= w[1]),
                    "{key} claims {column} is sorted but it is not"
                );
            }
        }
        map.remove(&key);
    }
}

async fn assert_byte_identical(cluster: &Cluster) {
    // Let any background seal publish settle before comparing files; a
    // mid-build temp generation is transient and node-local. Settled
    // waits (no timeout escape): a seal still building here would
    // otherwise race the digest — and a FAILED seal still settles, so
    // the byte comparison below remains the divergence check.
    for node in &cluster.nodes {
        esuyo_tsdb::bg_seal::wait_all_settled(&node.root);
    }
    // Give page-cache writes a moment to settle, then compare.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let digest = state_digest(&cluster.nodes[0].root);
    for node in &cluster.nodes[1..] {
        let mut other = state_digest(&node.root);
        let mut first = digest.clone();
        drop_one_sided_attrs(&mut first, &other);
        drop_one_sided_attrs(&mut other, &digest);
        assert_eq!(
            first.keys().collect::<Vec<_>>(),
            other.keys().collect::<Vec<_>>(),
            "file sets differ between node 1 and node {} ({first:?} vs {other:?})",
            node.id
        );
        for (k, v) in &first {
            assert_eq!(
                v, &other[k],
                "file {k} differs between node 1 and node {}",
                node.id
            );
        }
    }
}

fn default_secret() -> Option<Vec<u8>> {
    Some(SECRET.to_vec())
}

// ---------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn single_node_raft_and_restart() {
    let mut cluster = Cluster::start(1, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    assert_eq!(leader, 0);
    let engine = cluster.nodes[0].eng();
    create_table(&engine);
    insert_batch(&engine, 0, 10).expect("insert");
    assert_eq!(count(&engine), 10);

    // Cold restart: data + raft hard state survive, node re-elects
    // itself and keeps accepting writes.
    cluster.restart_cold(0).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    let engine = cluster.nodes[0].eng();
    assert_eq!(count(&engine), 10);
    insert_batch(&engine, 10, 5).expect("insert after restart");
    assert_eq!(count(&engine), 15);
    assert_prefix(&values(&engine), 15);
    cluster.stop_all().await;
}

/// Idle Raft nodes must not busy-loop. The watcher used to ask the
/// Raft core for its committed index through `with_raft_state()` on
/// every metrics-watch wakeup; the core's `flush_metrics()` then sent
/// on that same watch channel, re-waking the watcher before it could
/// ever park. In a 3-node cluster the leader's heartbeats kept this
/// ping-pong alive indefinitely (~24k eventfd wakeups/s, ~1.4 cores
/// per node, no network/disk bytes). Count watcher iterations over a
/// quiet second: bounded by the heartbeat cadence, not a spin.
#[tokio::test(flavor = "multi_thread")]
async fn idle_raft_watcher_does_not_spin() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let before: Vec<u64> = cluster
        .nodes
        .iter()
        .map(|n| n.runtime.as_ref().expect("runtime").watcher_iterations())
        .collect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after: Vec<u64> = cluster
        .nodes
        .iter()
        .map(|n| n.runtime.as_ref().expect("runtime").watcher_iterations())
        .collect();
    for (i, (b, a)) in before.iter().zip(after.iter()).enumerate() {
        let delta = a.saturating_sub(*b);
        assert!(
            delta < 200,
            "node {} watcher ran {delta} iterations in 1 s idle \
             (self-sustaining metrics-watch ping-pong regression)",
            i + 1
        );
    }
    cluster.stop_all().await;
}

/// Edge case: a loaded-then-idle cluster, including after a leader
/// kill/failover, must also settle down. WAL append/apply wake many
/// tasks; none may leave a self-retriggering metrics loop behind.
#[tokio::test(flavor = "multi_thread")]
async fn loaded_then_idle_and_failover_watcher_does_not_spin() {
    let mut cluster = Cluster::start(3, RaftReadMode::Lease, default_secret()).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    let leader = cluster.leader_idx().expect("leader");
    let engine = cluster.nodes[leader].eng();
    create_table(&engine);
    insert_batch(&engine, 0, 100).expect("insert");
    let applied = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, applied, Duration::from_secs(20)).await;
        }
    }
    // Fail over: kill the leader and wait for a new one, then idle.
    cluster.kill(leader).await;
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(20))
        .await;
    assert_ne!(new_leader, leader);
    tokio::time::sleep(Duration::from_millis(500)).await;

    let live: Vec<usize> = (0..cluster.nodes.len()).filter(|i| *i != leader).collect();
    let before: Vec<u64> = live
        .iter()
        .map(|i| {
            cluster.nodes[*i]
                .runtime
                .as_ref()
                .expect("runtime")
                .watcher_iterations()
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after: Vec<u64> = live
        .iter()
        .map(|i| {
            cluster.nodes[*i]
                .runtime
                .as_ref()
                .expect("runtime")
                .watcher_iterations()
        })
        .collect();
    for (idx, (b, a)) in before.iter().zip(after.iter()).enumerate() {
        let delta = a.saturating_sub(*b);
        assert!(
            delta < 200,
            "node {} watcher ran {delta} iterations in 1 s after failover \
             (self-sustaining metrics-watch ping-pong regression)",
            live[idx] + 1
        );
    }
    cluster.stop_all().await;
}

/// ALTER after DELETE on an unclustered table (DELETE §22.2). The
/// tombstones must ride through the ALTER generation flip on the
/// leader AND on every follower: no deleted row may reappear and no
/// live row may vanish, including after a cold leader restart.
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn raft_alter_after_delete_carries_tombstones() {
    // This test's ALTER must not run while another test in this
    // binary has the process-global ALTER fault armed (#410): it
    // would consume the fault and fail with "injected ALTER fault".
    #[cfg(feature = "fault-inject")]
    let _g = raft_alter_test_lock();
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    // Every write goes through execute_write_on_leader /
    // insert_batch_on_leader: under parallel-suite load the leader
    // observed by wait_leader can step down before the next
    // statement proposes, so a bare `.expect()` on a fixed leader
    // flakes with NotLeader (issue #341). The retries are
    // condition-based (current leader + settled outcome), never
    // fixed sleeps.
    cluster
        .execute_write_on_leader("CREATE TABLE trades (ts TIMESTAMP, n LONG)", |e| {
            try_count(e).is_some()
        })
        .await;
    let leader = cluster.insert_batch_on_leader(0, 6).await;
    let engine = cluster.nodes[leader].eng();
    assert_eq!(count(&engine), 6);

    // Delete every odd n. This leaves 0, 2, 4 visible.
    let leader = cluster
        .execute_write_on_leader("DELETE FROM trades WHERE n = 1 OR n = 3 OR n = 5", |e| {
            try_count(e) == Some(3)
        })
        .await;
    let engine = cluster.nodes[leader].eng();
    assert_eq!(count(&engine), 3);
    let applied_delete = cluster.nodes[leader].applied();

    let leader = cluster
        .execute_write_on_leader("ALTER TABLE trades ADD COLUMN qty LONG DEFAULT 7", |e| {
            matches!(
                e.execute("SELECT qty FROM trades"),
                Ok(QueryResult::Rows(_))
            )
        })
        .await;
    let applied_alter = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, applied_alter, Duration::from_secs(20)).await;
        }
    }
    assert!(applied_alter > applied_delete, "ALTER was not proposed");

    // Every node must agree on the exact surviving set.
    for node in &cluster.nodes {
        let eng = node.eng();
        assert_eq!(count(&eng), 3, "node {} resurrected a deleted row", node.id);
        assert_eq!(
            values(&eng),
            vec![0, 2, 4],
            "node {} row set changed across ALTER",
            node.id
        );
        // The new column is readable with its default.
        match eng.execute("SELECT qty FROM trades ORDER BY n") {
            Ok(QueryResult::Rows(rs)) => assert_eq!(rs.rows().len(), 3, "altered column lost rows"),
            other => panic!("node {}: altered column unreadable: {other:?}", node.id),
        }
    }

    // Cold-restart the leader: replay of DeleteCommit + AlterTable must
    // re-establish the carried bitmap, never resurrect the odd rows.
    cluster.restart_cold(leader).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    let leader = cluster.leader_idx().expect("a leader after restart");
    let engine = cluster.nodes[leader].eng();
    assert_eq!(count(&engine), 3, "restart resurrected a deleted row");
    assert_eq!(
        values(&engine),
        vec![0, 2, 4],
        "restart changed the row set"
    );
    cluster.stop_all().await;
}

/// UPDATE (UPDATE design §7) is proposed once as a single
/// `UpdateCommit` (WAL kind 22) and applied identically on every node:
/// same values everywhere, and still the same after a cold leader
/// restart replays the log.
#[tokio::test(flavor = "multi_thread")]
async fn raft_update_converges_and_survives_leader_restart() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let engine = cluster.nodes[leader].eng();
    create_table(&engine); // trades(ts, n)
    insert_batch(&engine, 0, 12).expect("insert");
    assert_eq!(count(&engine), 12);

    let res = engine
        .execute("UPDATE trades SET n = n + 100 WHERE n < 4")
        .expect("update");
    match res {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!((tag.as_str(), rows_affected), ("UPDATE", 4))
        }
        other => panic!("unexpected UPDATE result: {other:?}"),
    }
    let applied_update = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, applied_update, Duration::from_secs(20)).await;
        }
    }

    let mut expected: Vec<i64> = vec![100, 101, 102, 103, 4, 5, 6, 7, 8, 9, 10, 11];
    expected.sort_unstable();
    for node in &cluster.nodes {
        let eng = node.eng();
        let mut got = values(&eng);
        got.sort_unstable();
        assert_eq!(got, expected, "node {} diverged after UPDATE", node.id);
    }

    // Cold-restart the leader: replaying the UpdateCommit must reproduce
    // the same image; followers keep the converged one throughout.
    cluster.restart_cold(leader).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    for node in &cluster.nodes {
        let eng = node.eng();
        let mut got = values(&eng);
        got.sort_unstable();
        assert_eq!(got, expected, "node {} changed across restart", node.id);
    }

    // UPDATE + DELETE, then VACUUM (kind 21) through Raft: every node
    // must bake the overlay into its vacuumed generation (follower
    // builds fence on the leader's predicted descriptor) and GC both
    // pointers — values identical everywhere.
    let leader = cluster.leader_idx().expect("leader after restart");
    let engine = cluster.nodes[leader].eng();
    engine
        .execute("UPDATE trades SET n = n + 1000 WHERE n < 10")
        .expect("second update");
    engine
        .execute("DELETE FROM trades WHERE n >= 1007")
        .expect("delete over updated rows");
    engine
        .execute("VACUUM TABLE trades FOR DATE '2026-12-11'")
        .expect("vacuum");
    let applied_vacuum = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, applied_vacuum, Duration::from_secs(20)).await;
        }
    }
    let expected_vacuum: Vec<i64> = vec![10, 11, 100, 101, 102, 103, 1004, 1005, 1006];
    for node in &cluster.nodes {
        let eng = node.eng();
        let mut got = values(&eng);
        got.sort_unstable();
        assert_eq!(
            got, expected_vacuum,
            "node {} diverged after VACUUM",
            node.id
        );
    }
    // Follower vacuum builds are background: bounded wait until every
    // node's baked generation has GC'd the overlay + tombstone.
    for node in &cluster.nodes {
        let part = node.root.join("2026.12.11").join("trades");
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while part.join(".updated").exists() || part.join(".deleted").exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "node {} vacuum never published (updated/deleted still live): {}",
                node.id,
                node.diag()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    // A fresh UPDATE overlay on the vacuumed generation, a newer day
    // (so day 11 auto-closes), then COMPRESS through Raft (kind 20):
    // compress bakes the overlay identically on every node.
    let leader = cluster.leader_idx().expect("leader before compress");
    let engine = cluster.nodes[leader].eng();
    engine
        .execute("UPDATE trades SET n = n + 7 WHERE n = 10")
        .expect("third update");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12 10:00:00', 555)")
        .expect("insert newest day");
    let res = engine
        .execute("COMPRESS TABLE trades FOR DATE '2026-12-11'")
        .expect("compress");
    match res {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!((tag.as_str(), rows_affected), ("COMPRESS TABLE", 1))
        }
        other => panic!("unexpected COMPRESS result: {other:?}"),
    }
    let applied_compress = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, applied_compress, Duration::from_secs(20)).await;
        }
    }
    let expected_final: Vec<i64> = vec![11, 17, 100, 101, 102, 103, 555, 1004, 1005, 1006];
    for node in &cluster.nodes {
        let eng = node.eng();
        let mut got = values(&eng);
        got.sort_unstable();
        assert_eq!(
            got, expected_final,
            "node {} diverged after COMPRESS",
            node.id
        );
        assert!(
            !node
                .root
                .join("2026.12.11")
                .join("trades")
                .join(".updated")
                .exists(),
            "node {} still carries the baked overlay pointer",
            node.id
        );
    }

    // Cold-restart the (possibly new) leader: the baked, compressed
    // image must reproduce exactly from the log + tree.
    let leader = cluster.leader_idx().expect("leader before final restart");
    cluster.restart_cold(leader).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    for node in &cluster.nodes {
        let eng = node.eng();
        let mut got = values(&eng);
        got.sort_unstable();
        assert_eq!(
            got, expected_final,
            "node {} changed across final restart",
            node.id
        );
    }
    cluster.stop_all().await;
}

/// Task N7: the variable-numeric retype is proposed once by the Raft
/// leader and applied identically on every node. All nodes must read
/// the same exact decimals and materialise byte-identical offset/blob
/// pairs (the same determinism contract the manual follower test
/// checks).
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn raft_variable_numeric_retype_all_nodes_agree() {
    // See raft_alter_after_delete_carries_tombstones (#410): no
    // ALTER in this binary may run under another test's armed fault.
    #[cfg(feature = "fault-inject")]
    let _g = raft_alter_test_lock();
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let engine = cluster.nodes[leader].eng();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
        .expect("create");
    for (h, v) in [(10, 1), (11, 2), (12, 3)] {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 {h:02}:00:00', {v})"
            ))
            .expect("insert");
    }
    engine
        .execute("ALTER TABLE t ALTER COLUMN n SET DATA TYPE NUMERIC(39,2)")
        .expect("variable retype");
    let seq = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, seq, Duration::from_secs(20)).await;
        }
    }

    let want: Vec<Vec<Value>> = [1, 2, 3]
        .iter()
        .map(|n| {
            vec![Value::Numeric(
                esuyo_tsdb::Decimal::parse(&format!("{n}.00")).expect("decimal"),
            )]
        })
        .collect();
    for node in &cluster.nodes {
        match node.eng().execute("SELECT n FROM t ORDER BY ts") {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(rs.rows(), want, "node {} read different decimals", node.id)
            }
            other => panic!("node {}: variable column unreadable: {other:?}", node.id),
        }
    }

    let pair_bytes = |root: &Path| {
        let part = root.join("2026.12.11").join("t");
        let current = fs::read_to_string(part.join("CURRENT")).unwrap_or_default();
        let name = current.trim();
        let live = if name.starts_with("gen-") {
            part.join(name)
        } else {
            part
        };
        (
            fs::read(live.join("n")).expect("offsets"),
            fs::read(live.join("n~var")).expect("blob"),
        )
    };
    let baseline = pair_bytes(&cluster.nodes[0].root);
    for node in &cluster.nodes[1..] {
        assert_eq!(
            pair_bytes(&node.root),
            baseline,
            "node {} variable pair bytes diverged",
            node.id
        );
    }
    cluster.stop_all().await;
}

/// A failed `SEAL TABLE` (unclustered table) must be validated
/// before proposing: no Raft entry is appended for it, the leader
/// keeps accepting writes, and a cold restart re-elects and serves
/// the pre-error state (previously the invalid `SealPartition`
/// entry wedged apply on every restart).
#[tokio::test(flavor = "multi_thread")]
async fn raft_failed_seal_unclustered_neither_proposed_nor_bricks() {
    let mut cluster = Cluster::start(1, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    assert_eq!(leader, 0);
    let engine = cluster.nodes[0].eng();
    create_table(&engine); // trades(ts, n): no CLUSTER BY
    insert_batch(&engine, 0, 3).expect("insert");
    let applied_before = cluster.nodes[0].applied();

    let err = engine
        .execute("SEAL TABLE trades")
        .expect_err("sealing an unclustered table must fail");
    assert!(
        matches!(err, Error::Unsupported(ref m) if m.contains("CLUSTER BY")),
        "expected Unsupported CLUSTER BY, got {err:?}"
    );
    assert_eq!(
        cluster.nodes[0].applied(),
        applied_before,
        "failed seal must not append a Raft entry"
    );

    cluster.restart_cold(0).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    let engine = cluster.nodes[0].eng();
    assert_eq!(count(&engine), 3);
    insert_batch(&engine, 3, 2).expect("insert after restart");
    assert_eq!(count(&engine), 5);
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn election_write_path_byte_identical_and_follower_reject() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let mut leader = cluster.create_trades_on_leader().await;
    for batch in 0..6 {
        leader = cluster.insert_batch_on_leader(batch * 10, 10).await;
    }
    let leader_engine = cluster.nodes[leader].eng();
    let leader_applied = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, leader_applied, Duration::from_secs(20)).await;
        }
    }
    assert_byte_identical(&cluster).await;

    // Follower writes are rejected 25006 (Error::NotLeader) naming the
    // current leader (id and raft address).
    let (follower_idx, _) = cluster
        .nodes
        .iter()
        .enumerate()
        .find(|(i, _)| *i != leader)
        .expect("a follower");
    let follower_engine = cluster.nodes[follower_idx].eng();
    let err = insert_batch(&follower_engine, 10_000, 5).expect_err("follower write must fail");
    match &err {
        Error::NotLeader(msg) => {
            let leader_id = cluster.nodes[leader].id;
            let leader_addr = &cluster.peers[leader].1;
            assert!(
                msg.contains(&leader_id.to_string()) || msg.contains(leader_addr.as_str()),
                "NotLeader message {msg:?} must name the leader ({leader_id} at {leader_addr})"
            );
        }
        other => panic!("expected NotLeader (SQLSTATE 25006), got {other:?}"),
    }
    // No data reached the follower's state machine from the rejected write.
    assert_eq!(count(&leader_engine), 60);
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rejoin_catch_up_after_follower_restart() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("insert 1");

    let follower = (0..3).find(|&i| i != leader).expect("follower");
    cluster.kill(follower).await;
    for batch in 0..4 {
        cluster.insert_batch_on_leader(10 + batch * 10, 10).await;
    }
    cluster.restart_cold(follower).await;
    wait_count(&cluster.nodes[follower], 50, Duration::from_secs(25)).await;
    let leader_applied = cluster.nodes[leader].applied();
    wait_applied(
        &cluster.nodes[follower],
        leader_applied,
        Duration::from_secs(20),
    )
    .await;
    assert_prefix(&values(&cluster.nodes[follower].eng()), 50);
    cluster.stop_all().await;
}

async fn acked_survive_leader_kill_once(kill_after_batches: usize, inflight_kill: bool) {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let mut leader = cluster.create_trades_on_leader().await;

    let mut acked_rows: i64 = 0;
    for _ in 0..kill_after_batches {
        // Acked = committed+applied (helper settles OutcomeUnknown
        // against the leader count) — the invariant counted below.
        leader = cluster.insert_batch_on_leader(acked_rows, 5).await;
        acked_rows += 5;
    }
    let leader_engine = cluster.nodes[leader].eng();

    if inflight_kill {
        // Writer thread hammering the leader while we kill it: acked
        // batches must survive; the in-flight batch is all-or-nothing.
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel::<i64>();
        let writer_engine = Arc::clone(&leader_engine);
        let writer_stop = Arc::clone(&stop);
        let writer = std::thread::spawn(move || {
            let mut next = 0i64;
            loop {
                if writer_stop.load(Ordering::SeqCst) {
                    break;
                }
                match insert_batch(&writer_engine, next, 5) {
                    Ok(()) => {
                        next += 5;
                        if tx.send(next).is_err() {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(15));
                    }
                    Err(_) => break,
                }
            }
            next
        });
        // Let it ack several batches, then kill the leader mid-stream.
        tokio::time::sleep(Duration::from_millis(600)).await;
        cluster.kill(leader).await;
        let mut final_acked = acked_rows;
        while let Ok(v) = rx.try_recv() {
            final_acked = v;
        }
        let _ = writer.join();
        acked_rows = final_acked;
    } else {
        // One refused write against the about-to-be-killed leader
        // would never be acked; kill first, then prove the dead
        // leader rejects writes instead of acking them.
        cluster.kill(leader).await;
        let err = insert_batch(&leader_engine, acked_rows, 5);
        assert!(err.is_err(), "dead leader acked a write: {err:?}");
    }

    // Automatic election among the survivors.
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    let new_leader_engine = cluster.nodes[new_leader].eng();
    // All-or-nothing: whatever the in-flight batch did, the count on
    // the new leader is a whole number of batches, at least the acked
    // prefix, with no partial batch.
    let committed = count(&new_leader_engine);
    assert_eq!(committed % 5, 0, "partial batch visible: {committed}");
    assert!(
        committed >= acked_rows,
        "acked writes lost: committed {committed} < acked {acked_rows}"
    );
    assert_prefix(&values(&new_leader_engine), committed as usize);

    // Resume on the new leader from the linearizable count.
    let mut next = committed;
    for _ in 0..5 {
        insert_batch(&new_leader_engine, next, 5).expect("resume insert");
        next += 5;
    }

    // The old leader rejoins and converges byte-for-byte.
    cluster.restart_warm(leader).await;
    for (i, node) in cluster.nodes.iter().enumerate() {
        wait_count(node, next, Duration::from_secs(25)).await;
        assert_prefix(&values(&node.eng()), next as usize);
        let _ = i;
    }
    let leader_applied = cluster.nodes[new_leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(20)).await;
    }
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn acked_writes_survive_leader_kill_loop() {
    // >=8 seeded kill points: 0..7 batches acked before the kill,
    // plus a mid-stream in-flight kill.
    for kill_after in 0..7usize {
        acked_survive_leader_kill_once(kill_after, false).await;
    }
    acked_survive_leader_kill_once(0, true).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "soak variant: run with `cargo test --features server --test raft_cluster -- --ignored`"]
async fn acked_writes_survive_leader_kill_soak() {
    for kill_after in 0..20usize {
        acked_survive_leader_kill_once(kill_after % 9, kill_after % 3 == 2).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn minority_leader_partition_never_acks_and_heal_truncates() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed insert");

    // Partition the leader away from the quorum.
    cluster.partition(leader);
    // The majority side elects a new leader on its own.
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;

    // Writes to the isolated old leader must fail (never acked).
    let err = insert_batch(&leader_engine, 10_000, 5);
    assert!(err.is_err(), "partitioned leader acked a write: {err:?}");
    match &err.unwrap_err() {
        Error::OutcomeUnknown(_) | Error::NotLeader(_) => {}
        other => panic!("partitioned write error shape changed: {other:?}"),
    }

    // Majority-side writes proceed on the new leader.
    let new_leader_engine = cluster.nodes[new_leader].eng();
    insert_batch(&new_leader_engine, 10, 5).expect("majority insert");

    // Heal: the uncommitted tail on the old leader is truncated by
    // Raft rules; its batch (n=10000..) is absent everywhere and all
    // state machines converge byte-for-byte.
    cluster.heal_all();
    let expected_applied = cluster.nodes[new_leader].applied();
    for node in &cluster.nodes {
        wait_count(node, 15, Duration::from_secs(25)).await;
        wait_applied(node, expected_applied, Duration::from_secs(20)).await;
    }
    // Give the old leader a chance to receive the truncating entries,
    // then verify convergence + absence of the partitioned batch.
    tokio::time::sleep(Duration::from_millis(500)).await;
    for node in &cluster.nodes {
        let vals = values(&node.eng());
        assert_prefix(&vals, 15);
        assert!(
            !vals.iter().any(|v| *v >= 10_000),
            "uncommitted partitioned write became visible on node {}",
            node.id
        );
    }
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stale_read_safety_readindex_vs_none() {
    // ReadIndex: a partitioned ex-leader must not serve a stale count
    // while it still believes it is leader.
    {
        let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
        let leader = cluster.create_trades_on_leader().await;
        let leader_engine = cluster.nodes[leader].eng();
        insert_batch(&leader_engine, 0, 10).expect("seed");
        cluster.partition(leader);
        let new_leader = cluster
            .wait_leader_excluding(leader, Duration::from_secs(25))
            .await;
        insert_batch(&cluster.nodes[new_leader].eng(), 10, 5).expect("majority write");
        match leader_engine.execute("SELECT COUNT(*) FROM trades") {
            Err(Error::NotLeader(_)) => {}
            Ok(QueryResult::Rows(rs)) => {
                let n = match rs.rows().first().and_then(|r| r.first()) {
                    Some(Value::Long(n)) => *n,
                    other => panic!("unexpected {other:?}"),
                };
                // Served only if it has (correctly) stepped down, or
                // the count is the fresh one.
                assert!(
                    n == 15 || !cluster.nodes[leader].is_leader(),
                    "readindex leader served stale count {n} while still leader"
                );
            }
            other => panic!("unexpected read result {other:?}"),
        }
        cluster.stop_all().await;
    }
    // None: stale reads are explicitly allowed (documented semantics).
    {
        let mut cluster = Cluster::start(3, RaftReadMode::None, default_secret()).await;
        let leader = cluster.create_trades_on_leader().await;
        let leader_engine = cluster.nodes[leader].eng();
        insert_batch(&leader_engine, 0, 10).expect("seed");
        cluster.partition(leader);
        let new_leader = cluster
            .wait_leader_excluding(leader, Duration::from_secs(25))
            .await;
        insert_batch(&cluster.nodes[new_leader].eng(), 10, 5).expect("majority write");
        // 'none' mode: the partitioned ex-leader returns its stale
        // local count without any quorum confirmation.
        match leader_engine.execute("SELECT COUNT(*) FROM trades") {
            Ok(QueryResult::Rows(rs)) => {
                let n = match rs.rows().first().and_then(|r| r.first()) {
                    Some(Value::Long(n)) => *n,
                    other => panic!("unexpected {other:?}"),
                };
                assert_eq!(n, 10, "none mode should serve the stale local count");
            }
            Err(e) => panic!("none mode read must not be gated, got {e:?}"),
            Ok(other) => panic!("unexpected result {other:?}"),
        }
        cluster.stop_all().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshot_catch_up_after_purge() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed");

    let follower = (0..3).find(|&i| i != leader).expect("follower");
    cluster.kill(follower).await;

    // Advance the log well past the snapshot keep-window so the
    // leader purges entries the rejoined follower needs: catch-up
    // then has to come from a snapshot. Purge progress is judged by
    // the persisted purged LogId in the leader's raft meta file —
    // the WAL deletes at segment granularity, so wal.first_seq()
    // alone does not move while the active segment is retained.
    let mut next: i64 = 10;
    let leader_root = cluster.nodes[leader].root.clone();
    let leader_meta_path = leader_root.parent().expect("root parent").join(format!(
        "{}.raft_meta.json",
        leader_root
            .file_name()
            .expect("root name")
            .to_string_lossy()
    ));
    let leader_purged = |path: &PathBuf| -> u64 {
        let Ok(text) = std::fs::read_to_string(path) else {
            return 0;
        };
        let Some(at) = text.find("\"purged\":{") else {
            return 0;
        };
        let tail = &text[at..];
        let Some(iat) = tail.find("\"index\":") else {
            return 0;
        };
        let num: String = tail[iat + 8..]
            .chars()
            .skip_while(|c| *c == ' ')
            .take_while(|c| c.is_ascii_digit())
            .collect();
        num.parse().unwrap_or(0)
    };
    for round in 0..10 {
        for _ in 0..40 {
            insert_batch(&leader_engine, next, 1).expect("advance log");
            next += 1;
        }
        if let Some(rt) = &cluster.nodes[leader].runtime {
            let _ = rt.trigger_snapshot().await;
        }
        // Purge runs asynchronously after the snapshot; poll briefly.
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            if leader_purged(&leader_meta_path) > 20 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if leader_purged(&leader_meta_path) > 20 {
            break;
        }
        assert!(
            round < 9,
            "leader never purged log entries (purged index={})",
            leader_purged(&leader_meta_path)
        );
    }
    assert!(
        leader_purged(&leader_meta_path) > 20,
        "expected purged log on leader, purged index={}",
        leader_purged(&leader_meta_path)
    );

    cluster.restart_warm(follower).await;
    wait_count(&cluster.nodes[follower], next, Duration::from_secs(30)).await;
    wait_applied(
        &cluster.nodes[follower],
        cluster.nodes[leader].applied(),
        Duration::from_secs(20),
    )
    .await;
    assert_prefix(&values(&cluster.nodes[follower].eng()), next as usize);
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn hard_state_vote_persistence_across_restart() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed");

    let follower = (0..3).find(|&i| i != leader).expect("follower");
    let term_before = cluster.nodes[follower].st().term();
    let applied_before = cluster.nodes[follower].applied();

    // The vote must be durable in the sibling raft meta file before
    // any election response was acknowledged.
    let root = cluster.nodes[follower].root.clone();
    let meta_path = root.parent().expect("root parent").join(format!(
        "{}.raft_meta.json",
        root.file_name().expect("root name").to_string_lossy()
    ));
    assert!(
        meta_path.exists(),
        "raft meta file missing at {meta_path:?}"
    );
    let meta_text = std::fs::read_to_string(&meta_path).expect("meta text");
    assert!(
        meta_text.contains("vote"),
        "meta file has no vote: {meta_text}"
    );

    cluster.restart_cold(follower).await;
    // Term + applied progress survive the cold restart.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let node = &cluster.nodes[follower];
        if node.st().term() >= term_before && node.applied() >= applied_before {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "term/applied not recovered after cold restart (term={} want>={term_before}, applied={} want>={applied_before})",
            node.st().term(),
            node.applied()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // And the restarted node rejoins and catches up new writes.
    insert_batch(&leader_engine, 10, 5).expect("post-restart write");
    wait_count(&cluster.nodes[follower], 15, Duration::from_secs(25)).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn apply_pause_commit_before_apply_not_visible() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed");
    let applied_before = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, applied_before, Duration::from_secs(20)).await;
    }

    // Pause apply on every state machine: the next entry can be
    // logged and committed cluster-wide, but must not become visible
    // anywhere until apply resumes.
    for node in &cluster.nodes {
        node.faults.set_apply_paused(true);
    }
    let (tx, rx) = std::sync::mpsc::channel::<std::result::Result<(), String>>();
    let writer_engine = Arc::clone(&leader_engine);
    std::thread::spawn(move || {
        let res = insert_batch(&writer_engine, 10, 5).map_err(|e| e.to_string());
        let _ = tx.send(res);
    });

    for _ in 0..6 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        for (i, node) in cluster.nodes.iter().enumerate() {
            // Leader SELECTs are not asserted here: linearizable reads
            // queue behind the in-flight paused write in the bridge
            // task, so a leader SELECT may legitimately time out while
            // paused. Followers serve local reads and must not see the
            // unapplied entry; every node's applied_seq must stay put.
            if i != leader {
                assert_eq!(
                    try_count(&node.eng()),
                    Some(10),
                    "unapplied (paused) entry visible on node {}",
                    node.id
                );
            }
            assert_eq!(node.applied(), applied_before);
        }
    }

    for node in &cluster.nodes {
        node.faults.set_apply_paused(false);
    }
    rx.recv_timeout(Duration::from_secs(15))
        .expect("writer thread result")
        .expect("paused write eventually acks");
    for node in &cluster.nodes {
        wait_count(node, 15, Duration::from_secs(20)).await;
    }
    cluster.stop_all().await;
}

/// The applied-through-log wait must observe the statement's cancel
/// token: while the leader state machine is held behind its log
/// (apply paused behind a committed, unapplied entry), a DDL and an
/// INSERT into a fresh partition carrying a 2 s statement deadline
/// fail with `Cancelled("statement timeout")` at that deadline (not
/// after the internal `write_timeout + 30 s` bound with 40001), a
/// cancel request fails with `Cancelled("user request")` promptly,
/// and nothing is proposed by the cancelled statements. With no
/// token the wait keeps its old behaviour: still waiting after
/// 2.5 s, then completing once apply catches up.
#[tokio::test(flavor = "multi_thread")]
async fn statement_deadline_and_cancel_bound_applied_wait() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed");
    let applied_before = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, applied_before, Duration::from_secs(20)).await;
    }
    let leader_faults = Arc::clone(&cluster.nodes[leader].faults);
    let leader_state = cluster.nodes[leader].st();
    let wal_last = |st: &ReplState| st.wal().map(|w| w.last_seq()).unwrap_or(0);
    // Hold the leader's state machine behind one committed entry: a
    // writer thread proposes it and blocks awaiting apply.
    leader_faults.set_apply_paused(true);
    let (tx, rx) = std::sync::mpsc::channel::<std::result::Result<(), String>>();
    let writer_engine = Arc::clone(&leader_engine);
    std::thread::spawn(move || {
        let _ = tx.send(insert_batch(&writer_engine, 10, 5).map_err(|e| e.to_string()));
    });
    let lag_deadline = std::time::Instant::now() + Duration::from_secs(15);
    while wal_last(&leader_state) <= leader_state.applied_seq() {
        assert!(
            std::time::Instant::now() < lag_deadline,
            "leader log never got ahead of applied while paused"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    type SpawnedResult = std::result::Result<QueryResult, Error>;
    // Case 1: statement deadline bounds a DDL's applied-through-log
    // (pipeline barrier) wait.
    // Determinism (#244): no elapsed-window assert. The payload
    // `Cancelled("statement timeout")` + the token's own cancelled
    // state prove the 2 s deadline fired inside the applied wait
    // (an ignored deadline would surface as the internal bound's
    // error, or not return within the anti-hang receive); the
    // `[1500ms, 2500ms]` window flaked on loaded hosts.
    let (ctx, crx) = std::sync::mpsc::channel::<SpawnedResult>();
    let ddl_engine = Arc::clone(&leader_engine);
    let ddl_token = Arc::new(CancelToken::with_timeout(Duration::from_secs(2)));
    let ddl_token_observed = Arc::clone(&ddl_token);
    std::thread::spawn(move || {
        let res = ddl_engine
            .execute_with_cancel("CREATE TABLE t_deadline (ts TIMESTAMP, n LONG)", ddl_token);
        let _ = ctx.send(res);
    });
    let res = crx
        .recv_timeout(Duration::from_secs(15))
        .expect("deadline-bounded DDL did not return (anti-hang 15s; statement timeout ignored by the applied wait)");
    assert!(
        ddl_token_observed.is_cancelled(),
        "DDL deadline token must be cancelled at return"
    );
    assert!(
        matches!(res, Err(Error::Cancelled("statement timeout"))),
        "DDL deadline: expected Cancelled(statement timeout), got {res:?}"
    );

    // Case 2: an explicit cancel request ends the same wait.
    // Determinism (#244): bounded poll on the statement's started
    // flag (state) replaces the fixed 400 ms sleep, and the
    // `<1s after cancel` elapsed bound is dropped — the payload
    // plus token state under a 15 s anti-hang receive are the
    // proof (a cancel the wait ignored would not return at all
    // while apply stays paused).
    let (ctx, crx) = std::sync::mpsc::channel::<SpawnedResult>();
    let ddl_engine = Arc::clone(&leader_engine);
    let cancel_token = Arc::new(CancelToken::new());
    let cancel_clone = Arc::clone(&cancel_token);
    let ddl_started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ddl_started2 = Arc::clone(&ddl_started);
    std::thread::spawn(move || {
        ddl_started2.store(true, std::sync::atomic::Ordering::SeqCst);
        let res = ddl_engine
            .execute_with_cancel("CREATE TABLE t_cancel (ts TIMESTAMP, n LONG)", cancel_clone);
        let _ = ctx.send(res);
    });
    let started_deadline = std::time::Instant::now() + Duration::from_secs(15);
    while !ddl_started.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(
            std::time::Instant::now() < started_deadline,
            "cancel-case DDL thread never started (anti-hang 15s)"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Apply is still paused with the log ahead (state): the DDL
    // cannot complete before the cancel lands.
    assert!(
        wal_last(&leader_state) > leader_state.applied_seq(),
        "leader log must still be ahead of applied while paused"
    );
    cancel_token.cancel();
    let res = crx
        .recv_timeout(Duration::from_secs(15))
        .expect("cancel-request DDL did not return (anti-hang 15s)");
    assert!(cancel_token.is_cancelled());
    assert!(
        matches!(res, Err(Error::Cancelled("user request"))),
        "cancel request: expected Cancelled(user request), got {res:?}"
    );

    // Case 3: statement deadline bounds an INSERT's reserve-time
    // applied-through-log wait (fresh partition => counters must be
    // seeded from a fully applied log). Nothing may be proposed.
    let (ctx, crx) = std::sync::mpsc::channel::<SpawnedResult>();
    let ins_engine = Arc::clone(&leader_engine);
    let ins_token = Arc::new(CancelToken::with_timeout(Duration::from_secs(2)));
    let ins_token_observed = Arc::clone(&ins_token);
    std::thread::spawn(move || {
        let res = ins_engine.execute_with_cancel(
            "INSERT INTO trades VALUES ('2027-01-05 10:00:00', 999)",
            ins_token,
        );
        let _ = ctx.send(res);
    });
    let res = crx
        .recv_timeout(Duration::from_secs(15))
        .expect("deadline-bounded INSERT did not return (anti-hang 15s; statement timeout ignored by the applied wait)");
    assert!(
        ins_token_observed.is_cancelled(),
        "INSERT deadline token must be cancelled at return"
    );
    assert!(
        matches!(res, Err(Error::Cancelled("statement timeout"))),
        "INSERT deadline: expected Cancelled(statement timeout), got {res:?}"
    );

    // Release apply: the held writer lands exactly its 5 rows, the
    // cancelled statements left nothing behind on any node.
    leader_faults.set_apply_paused(false);
    rx.recv_timeout(Duration::from_secs(15))
        .expect("held writer thread result")
        .expect("held write eventually acks");
    for node in &cluster.nodes {
        wait_count(node, 15, Duration::from_secs(20)).await;
    }
    assert!(
        leader_engine
            .execute("SELECT COUNT(*) FROM t_deadline")
            .is_err(),
        "cancelled CREATE TABLE t_deadline was proposed anyway"
    );
    assert!(
        leader_engine
            .execute("SELECT COUNT(*) FROM t_cancel")
            .is_err(),
        "cancelled CREATE TABLE t_cancel was proposed anyway"
    );
    assert_eq!(
        leader_engine
            .execute("SELECT COUNT(*) FROM trades WHERE ts >= '2027-01-01'")
            .map(|r| match r {
                QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
                    Some(Value::Long(n)) => *n,
                    _ => -1,
                },
                _ => -1,
            })
            .unwrap_or(-1),
        0,
        "cancelled INSERT into the fresh partition landed a row"
    );

    // Case 4: no token => old behaviour. A direct applied-through-log
    // wait is still blocked after 2.5 s while apply is paused, and
    // completes once apply catches up.
    leader_faults.set_apply_paused(true);
    let applied_before = leader_state.applied_seq();
    let (tx, rx) = std::sync::mpsc::channel::<std::result::Result<(), String>>();
    let writer_engine = Arc::clone(&leader_engine);
    std::thread::spawn(move || {
        let _ = tx.send(insert_batch(&writer_engine, 15, 5).map_err(|e| e.to_string()));
    });
    let lag_deadline = std::time::Instant::now() + Duration::from_secs(15);
    while wal_last(&leader_state) <= applied_before {
        assert!(
            std::time::Instant::now() < lag_deadline,
            "leader log never got ahead of applied (case 4)"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let runtime = Arc::clone(
        cluster.nodes[leader]
            .runtime
            .as_ref()
            .expect("leader runtime present"),
    );
    let (wtx, wrx) = std::sync::mpsc::channel::<std::result::Result<(), String>>();
    let wait_state = Arc::clone(&leader_state);
    std::thread::spawn(move || {
        let _ = wtx.send(
            runtime
                .wait_applied_through_log(&wait_state)
                .map_err(|e| e.to_string()),
        );
    });
    // Retained deliberately (#244): this is the safe direction —
    // with apply paused the wait *cannot* return, so the 2.5 s
    // negative receive can only fail if the token-less wait gained
    // a spurious early return; host load makes it block longer,
    // never shorter. It proves no short internal bound exists.
    assert!(
        wrx.recv_timeout(Duration::from_millis(2500)).is_err(),
        "token-less applied wait returned early while apply was paused (old bound changed)"
    );
    leader_faults.set_apply_paused(false);
    wrx.recv_timeout(Duration::from_secs(15))
        .expect("token-less wait thread result")
        .expect("token-less applied wait completes after catch-up");
    rx.recv_timeout(Duration::from_secs(15))
        .expect("case-4 writer thread result")
        .expect("case-4 held write eventually acks");
    for node in &cluster.nodes {
        wait_count(node, 20, Duration::from_secs(20)).await;
    }
    // The connection/engine is unpoisoned: a fresh write still lands.
    insert_batch(&leader_engine, 20, 5).expect("post-cancel write");
    for node in &cluster.nodes {
        wait_count(node, 25, Duration::from_secs(20)).await;
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lagging_leader_plans_after_apply_catchup() {
    // Regression: a newly elected leader whose state machine has not
    // yet applied its committed log tail must not plan a positional
    // insert against stale row counts (the batch would apply as a
    // fully-overlapping skip: acked but silently lost).
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed batch");
    for node in &cluster.nodes {
        wait_count(node, 10, Duration::from_secs(20)).await;
    }
    // Freeze follower apply: the next acked batch commits to the log
    // but stays unapplied on both followers.
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            node.faults.set_apply_paused(true);
        }
    }
    insert_batch(&leader_engine, 10, 10).expect("batch acked while followers paused");
    cluster.kill(leader).await;
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    // Unpause apply shortly after the first post-election insert
    // attempt begins; the insert must wait for catch-up, then plan
    // start_row against the fully applied state.
    let faults: Vec<Arc<FaultControl>> = cluster
        .nodes
        .iter()
        .map(|n| Arc::clone(&n.faults))
        .collect();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(700));
        for f in &faults {
            f.set_apply_paused(false);
        }
    });
    let new_leader_engine = cluster.nodes[new_leader].eng();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        match insert_batch(&new_leader_engine, 20, 10) {
            Ok(()) => break,
            Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "post-election insert never acked"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("post-election insert: {e:?}"),
        }
    }
    cluster.restart_warm(leader).await;
    for node in &cluster.nodes {
        wait_count(node, 30, Duration::from_secs(20)).await;
    }
    assert_prefix(&values(&new_leader_engine), 30);
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn five_node_election_and_leader_kill() {
    let mut cluster = Cluster::start(5, RaftReadMode::ReadIndex, default_secret()).await;
    let mut leader = cluster.create_trades_on_leader().await;
    for batch in 0..3 {
        leader = cluster.insert_batch_on_leader(batch * 5, 5).await;
    }
    cluster.kill(leader).await;
    cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    cluster.insert_batch_on_leader(15, 5).await;
    cluster.restart_warm(leader).await;
    // Custom wait so a timeout dumps every node's diag (leader's
    // per-peer match/next included), not just the lagging node's.
    let deadline = std::time::Instant::now() + Duration::from_secs(25);
    loop {
        if cluster
            .nodes
            .iter()
            .all(|n| try_count(&n.eng()) == Some(20))
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "five-node cluster never converged to 20: {}",
            cluster_diag(&cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for node in &cluster.nodes {
        assert_prefix(&values(&node.eng()), 20);
    }
    cluster.stop_all().await;
}

fn cluster_diag(cluster: &Cluster) -> String {
    cluster
        .nodes
        .iter()
        .map(|n| n.diag())
        .collect::<Vec<_>>()
        .join(" | ")
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "soak variant: run with `cargo test --features server --test raft_cluster -- --ignored`"]
async fn five_node_churn_soak() {
    // Repeated leader kills with automatic re-election.
    for round in 0..6 {
        let mut cluster = Cluster::start(5, RaftReadMode::ReadIndex, default_secret()).await;
        let mut leader = cluster.create_trades_on_leader().await;
        let mut next: i64 = 0;
        for _ in 0..3 {
            leader = cluster.insert_batch_on_leader(next, 5).await;
            next += 5;
        }
        for _ in 0..round {
            cluster.kill(leader).await;
            cluster
                .wait_leader_excluding(leader, Duration::from_secs(25))
                .await;
            leader = cluster.insert_batch_on_leader(next, 5).await;
            next += 5;
        }
        for node in &cluster.nodes {
            wait_count(node, next, Duration::from_secs(25)).await;
        }
        cluster.stop_all().await;
    }
}

async fn gw_connect(port: u16) -> std::result::Result<tokio_postgres::Client, String> {
    use tokio_postgres::NoTls;
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        NoTls,
    )
    .await
    .map_err(|e| e.to_string())?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_through_automatic_election() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(20)).await;
    for idx in 0..3 {
        cluster.start_pg(idx).await;
    }
    let specs: Vec<NodeSpec> = cluster
        .nodes
        .iter()
        .map(|n| NodeSpec {
            pg_addr: n.pg_addr.expect("pg addr"),
            repl_addr: n.raft_addr.parse().expect("repl addr"),
        })
        .collect();
    let gw = gw_start(GatewayConfig {
        listen: "127.0.0.1:0".parse().expect("gw listen"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        nodes: specs,
        cluster_secret: Some(SECRET.to_vec()),
        backend_user: "esuyo".to_string(),
        backend_password: None,
        backend_auth: AuthMode::Trust,
        max_lag_records: 0,
        max_lag_ms: 0,
        poll_interval_ms: 100,
        wait_for_seq_timeout_ms: 600,
        max_connections: 50,
        idle_timeout_secs: 0,
        log_routing: false,
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
    })
    .await
    .expect("gateway start");
    let gw_port = gw.local_addr().port();

    // Ingest through the gateway against the Raft cluster. The
    // gateway's leader discovery polls node roles, so the first write
    // may briefly land on a just-deposed leader (25006) under load:
    // poll-retry like the post-election phase below, using the
    // linearizable count to avoid duplicating an ambiguous insert.
    {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            assert!(
                std::time::Instant::now() < deadline,
                "gateway never completed initial create+insert"
            );
            let mut done = false;
            if let Ok(client) = gw_connect(gw_port).await {
                match client
                    .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)", &[])
                    .await
                {
                    Ok(_) => {}
                    Err(e) if e.to_string().contains("already exists") => {}
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
                match client.query("SELECT COUNT(*) FROM trades", &[]).await {
                    Ok(rows) if rows[0].get::<_, i64>(0) == 10 => done = true,
                    Ok(rows)
                        if rows[0].get::<_, i64>(0) == 0
                            && client.execute(&insert_batch_sql(0, 10), &[]).await.is_ok() =>
                    {
                        done = true;
                    }
                    _ => {}
                }
            }
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        // Poll: a fresh gateway session may read a lagging replica
        // until it catches up; the count must converge to exactly 10.
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let got = match gw_connect(gw_port).await {
                Ok(client) => client
                    .query("SELECT COUNT(*) FROM trades", &[])
                    .await
                    .ok()
                    .map(|rows| rows[0].get::<_, i64>(0)),
                Err(_) => None,
            };
            if got == Some(10) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "gateway initial count never reached 10 (last={got:?})"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    // Kill the leader node outright (no operator promote): the
    // gateway must rediscover the automatically elected leader.
    cluster.kill(leader).await;

    let mut successes: i64 = 0;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while successes < 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "gateway never reached the new leader (successes={successes})"
        );
        if let Ok(client) = gw_connect(gw_port).await {
            let sql = insert_batch_sql(10 + successes, 1);
            if client.execute(&sql, &[]).await.is_ok() {
                successes += 1;
            }
        }
        if successes < 3 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    {
        // Poll: this fresh session has no read-your-writes seq yet, so
        // the count may transiently come from a not-yet-caught-up
        // replica; it must converge to exactly 10 + successes.
        let want = 10 + successes;
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let got = match gw_connect(gw_port).await {
                Ok(client) => client
                    .query("SELECT COUNT(*) FROM trades", &[])
                    .await
                    .ok()
                    .map(|rows| rows[0].get::<_, i64>(0)),
                Err(_) => None,
            };
            if got == Some(want) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "gateway count never reached {want} (last={got:?})"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    gw.shutdown().await;

    // The killed leader rejoins (warm) and converges.
    cluster.restart_warm(leader).await;
    for node in &cluster.nodes {
        wait_count(node, 10 + successes, Duration::from_secs(25)).await;
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_write_across_leader_kill_no_client_retry() {
    // Phase 7f Bug #23 regression: a single unpinned leader-bound
    // execute on an EXISTING gateway connection, issued while the
    // leader is dead and its replacement is still electing, must
    // succeed with NO client retry. Pre-fix the gateway failed the
    // batch immediately (57P03 "no leader available" / 08006), so
    // clients needed their own retry loop across every election
    // (see gateway_through_automatic_election). The gateway now
    // re-discovers the leader on demand within a bounded budget
    // and retries only when nothing was forwarded to the client
    // or the backend definitively refused with 25006.
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let _leader = cluster.wait_leader(Duration::from_secs(20)).await;
    cluster.create_trades_on_leader().await;
    let leader = cluster.insert_batch_on_leader(0, 10).await;
    for idx in 0..3 {
        cluster.start_pg(idx).await;
    }
    let specs: Vec<NodeSpec> = cluster
        .nodes
        .iter()
        .map(|n| NodeSpec {
            pg_addr: n.pg_addr.expect("pg addr"),
            repl_addr: n.raft_addr.parse().expect("repl addr"),
        })
        .collect();
    let gw = gw_start(GatewayConfig {
        listen: "127.0.0.1:0".parse().expect("gw listen"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        nodes: specs,
        cluster_secret: Some(SECRET.to_vec()),
        backend_user: "esuyo".to_string(),
        backend_password: None,
        backend_auth: AuthMode::Trust,
        max_lag_records: 0,
        max_lag_ms: 0,
        poll_interval_ms: 100,
        wait_for_seq_timeout_ms: 600,
        max_connections: 50,
        idle_timeout_secs: 0,
        log_routing: false,
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
    })
    .await
    .expect("gateway start");
    let gw_port = gw.local_addr().port();

    // One existing client connection; a warm write through it
    // establishes this session's pooled backend connection to the
    // leader, so the cross-kill execute below starts from the
    // realistic mid-session state (dead cached backend).
    let client = gw_connect(gw_port).await.expect("gw connect");
    {
        // Setup only: poll-retry until the warm write lands exactly
        // once (count-check before any re-execute avoids duplicates
        // if an attempt's ack is ever ambiguous).
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            assert!(
                std::time::Instant::now() < deadline,
                "warm write never landed"
            );
            match client.execute(&insert_batch_sql(10, 1), &[]).await {
                Ok(_) => break,
                Err(_) => {
                    if let Ok(rows) = client.query("SELECT COUNT(*) FROM trades", &[]).await {
                        if rows[0].get::<_, i64>(0) == 11 {
                            break;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }
    }

    // Kill the leader outright. The successor is still electing
    // (test timeouts: lease 600ms + rand 300-600ms) when the single
    // execute below is issued on the same connection.
    cluster.kill(leader).await;

    let started = std::time::Instant::now();
    let res = tokio::time::timeout(
        Duration::from_secs(20),
        client.execute(&insert_batch_sql(11, 1), &[]),
    )
    .await
    .expect("single execute across leader kill hung past 20s");
    let rows = res.unwrap_or_else(|e| {
        panic!(
            "single execute across leader kill failed with no client retry \
             (Bug #23 regression): {e}"
        )
    });
    assert_eq!(rows, 1);
    eprintln!(
        "[bug23] cross-kill execute acked after {:?} (single attempt, no client retry)",
        started.elapsed()
    );

    // Applied exactly once: 10 seeded + warm (n=10) + cross-kill
    // (n=11) = the 12-row prefix, converged on every node after
    // the old leader rejoins.
    drop(client);
    gw.shutdown().await;
    cluster.restart_warm(leader).await;
    for node in &cluster.nodes {
        wait_count(node, 12, Duration::from_secs(25)).await;
    }
    for node in &cluster.nodes {
        assert_prefix(&values(&node.eng()), 12);
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_poll_publishes_leader_without_waiting_for_silent_node() {
    // A gateway poll round must publish each node's status as it
    // arrives. With one node's repl endpoint silently accepting TCP
    // and never replying (a frozen or partitioned node), the answers
    // from the healthy nodes must become visible immediately, not
    // only after the silent node's 3 s poll timeout: the old
    // join_all-then-apply round delayed publishing a newly elected
    // leader by up to two timeouts across round boundaries.
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(20)).await;
    cluster.create_trades_on_leader().await;
    for idx in 0..3 {
        cluster.start_pg(idx).await;
    }

    // Silent repl endpoint for the (soon to be killed) leader node:
    // accepts connections and never replies; sockets are held open.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("silent bind");
    let silent_addr = silent.local_addr().expect("silent addr");
    let silent_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = silent.accept().await {
            held.push(sock);
        }
    });

    let specs: Vec<NodeSpec> = cluster
        .nodes
        .iter()
        .enumerate()
        .map(|(idx, n)| NodeSpec {
            pg_addr: n.pg_addr.expect("pg addr"),
            repl_addr: if idx == leader {
                silent_addr
            } else {
                n.raft_addr.parse().expect("repl addr")
            },
        })
        .collect();
    // Long poll interval: only the initial round and the explicit
    // round below run during the test.
    let gw = gw_start(GatewayConfig {
        listen: "127.0.0.1:0".parse().expect("gw listen"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        nodes: specs,
        cluster_secret: Some(SECRET.to_vec()),
        backend_user: "esuyo".to_string(),
        backend_password: None,
        backend_auth: AuthMode::Trust,
        max_lag_records: 0,
        max_lag_ms: 0,
        poll_interval_ms: 60_000,
        wait_for_seq_timeout_ms: 600,
        max_connections: 50,
        idle_timeout_secs: 0,
        log_routing: false,
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
    })
    .await
    .expect("gateway start");
    let infos = gw.cluster.snapshot().await;
    assert!(
        infos.iter().any(|i| i.healthy && i.role.is_some()),
        "healthy nodes' status not published by initial poll: {infos:?}"
    );

    // Kill the leader; the survivors (both with healthy repl views)
    // elect a new leader.
    cluster.kill(leader).await;
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(20))
        .await;

    // One explicit poll round while the silent node is still
    // pending: the new leader must be published long before the
    // round's silent-node timeout (3 s) elapses.
    let cluster_state = Arc::clone(&gw.cluster);
    let round = tokio::spawn(async move {
        cluster_state.poll_once().await;
    });
    let started = std::time::Instant::now();
    let deadline = started + Duration::from_millis(2500);
    loop {
        let infos = gw.cluster.snapshot().await;
        if infos
            .iter()
            .any(|i| i.idx == new_leader && i.role == Some(Role::Leader))
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "new leader {new_leader} not published within 2.5s of poll \
             start (silent node blocked publication): {infos:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    eprintln!("[poll] new leader published after {:?}", started.elapsed());
    round.abort();
    gw.shutdown().await;
    silent_task.abort();
    cluster.stop_all().await;
}

fn frame_bytes(ty: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 5);
    out.extend_from_slice(&((payload.len() + 1) as u32).to_le_bytes());
    out.push(ty);
    out.extend_from_slice(payload);
    out
}

async fn read_raw_frame(
    stream: &mut tokio::net::TcpStream,
    timeout: Duration,
) -> Option<(u8, Vec<u8>)> {
    let mut len_buf = [0u8; 4];
    tokio::time::timeout(timeout, stream.read_exact(&mut len_buf))
        .await
        .ok()?
        .ok()?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > 1024 * 1024 {
        return None;
    }
    let mut body = vec![0u8; len];
    tokio::time::timeout(timeout, stream.read_exact(&mut body))
        .await
        .ok()?
        .ok()?;
    Some((body[0], body[1..].to_vec()))
}

#[tokio::test(flavor = "multi_thread")]
async fn decoder_robustness_fuzz_no_panic() {
    // Single node with no cluster secret (loopback): lets the test
    // drive the framing/handshake/RPC decoders directly.
    let mut cluster = Cluster::start(1, RaftReadMode::ReadIndex, None).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    let engine = cluster.nodes[0].eng();
    create_table(&engine);
    insert_batch(&engine, 0, 5).expect("seed");
    let addr = cluster.nodes[0].raft_addr.clone();

    // Deterministic pseudo-random garbage (LCG).
    let mut state: u64 = 0x1234_5678_9abc_def0;
    let mut next_byte = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state & 0xff) as u8
    };

    // 1) Raw pre-handshake garbage: random bytes, bogus length
    // prefixes (0, huge), truncated frames.
    for _ in 0..12 {
        if let Ok(mut s) = tokio::net::TcpStream::connect(&addr).await {
            let n = 1 + (next_byte() as usize % 200);
            let junk: Vec<u8> = (0..n).map(|_| next_byte()).collect();
            let _ = s.write_all(&junk).await;
            let _ = s.shutdown().await;
        }
    }
    for hdr in [
        vec![0u8; 4],
        vec![0xff, 0xff, 0xff, 0xff],
        vec![0x00, 0x00, 0x01, 0x00], // 65536 declared, never sent
        vec![5, 0, 0, 0, 20, 1, 2],
    ] {
        if let Ok(mut s) = tokio::net::TcpStream::connect(&addr).await {
            let _ = s.write_all(&hdr).await;
            let _ = s.shutdown().await;
        }
    }

    // 2) Post-handshake garbage Raft RPC payloads: every one must
    // get an error reply or a clean close, never a panic/hang.
    let garbage_payloads: Vec<Vec<u8>> = vec![
        Vec::new(),
        b"not json".to_vec(),
        b"{\"vote\":".to_vec(),
        b"{}".to_vec(),
        b"[]".to_vec(),
        vec![0xff; 64],
        vec![0u8; 128],
        // Truncated snapshot envelope: huge vote_len.
        vec![0xff, 0xff, 0xff, 0x7f, 1, 2, 3],
        // Random blobs.
        (0..300).map(|_| next_byte()).collect(),
        (0..5000).map(|_| next_byte()).collect(),
    ];
    for ty in [20u8, 22, 24] {
        for payload in &garbage_payloads {
            let Ok(mut s) = tokio::net::TcpStream::connect(&addr).await else {
                continue;
            };
            // Challenge.
            let _ = read_raw_frame(&mut s, Duration::from_secs(2)).await;
            // Hello: proto=1, term=0, empty proof, node_id="fuzz".
            let mut hello = Vec::new();
            hello.extend_from_slice(&1u32.to_le_bytes());
            hello.extend_from_slice(&0u64.to_le_bytes());
            hello.extend_from_slice(&0u32.to_le_bytes());
            hello.extend_from_slice(&4u32.to_le_bytes());
            hello.extend_from_slice(b"fuzz");
            if s.write_all(&frame_bytes(2, &hello)).await.is_err() {
                continue;
            }
            // Welcome.
            let _ = read_raw_frame(&mut s, Duration::from_secs(2)).await;
            if s.write_all(&frame_bytes(ty, payload)).await.is_err() {
                continue;
            }
            // Any outcome is acceptable (error frame, EOF) as long as
            // it arrives/closes promptly.
            let _ = read_raw_frame(&mut s, Duration::from_millis(500)).await;
        }
    }

    // The node survived the storm: still leader, still serving.
    let status = admin_command(&addr, &None, "fuzz", "status", "")
        .await
        .expect("admin status after fuzz");
    assert!(
        status.contains("leader"),
        "status after fuzz should report raft leader: {status}"
    );
    insert_batch(&engine, 5, 5).expect("insert after fuzz");
    assert_eq!(count(&engine), 10);
    cluster.stop_all().await;
}

#[test]
fn mode_mixing_refused() {
    // Raft dir opened in manual mode: always refused.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let rcfg = ReplConfig {
            mode: ReplMode::Raft,
            node_id: "7".to_string(),
            initial_role: Some(Role::Replica),
            ..Default::default()
        };
        let _state = ReplState::new(root.clone(), rcfg).expect("raft state");
        drop(_state);
        match ReplState::new(root.clone(), ReplConfig::default()) {
            Err(Error::Repl(msg)) => {
                assert!(msg.contains("Raft"), "unexpected message: {msg}");
            }
            other => panic!("manual open of raft dir must fail, got {other:?}"),
        }
    }
    // Manual dir with data opened in Raft mode: refused.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        {
            let rcfg = ReplConfig {
                node_id: "manual1".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            };
            let state = ReplState::new(root.clone(), rcfg).expect("manual state");
            let opts = EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..EngineOptions::default()
            };
            let engine =
                Engine::open_with_options(root.to_str().expect("utf8"), opts).expect("engine");
            create_table(&engine);
            insert_batch(&engine, 0, 3).expect("manual insert");
        }
        let rcfg = ReplConfig {
            mode: ReplMode::Raft,
            node_id: "3".to_string(),
            initial_role: Some(Role::Replica),
            ..Default::default()
        };
        match ReplState::new(root.clone(), rcfg) {
            Err(Error::Repl(msg)) => {
                assert!(msg.contains("Raft"), "unexpected message: {msg}");
            }
            other => panic!("raft open of manual dir must fail, got {other:?}"),
        }
    }
}

#[cfg(feature = "fault-inject")]
async fn wait_node_failed(node: &RNode, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let runtime_failed = node
            .runtime
            .as_ref()
            .map(|rt| rt.is_failed())
            .unwrap_or(false);
        let info_failed = node.st().raft_info().failed.is_some();
        if runtime_failed || info_failed {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {} never entered failed-stop (raft_state={})",
            node.id,
            node.raft_state()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn fail_stop_on_injected_fsync_failure() {
    // Leader fail-stop: an fsync failure on the leader's WAL must
    // fail-stop the node (loud failed status, writes refused, the
    // unacked batch never applied) instead of acking unsynced data.
    {
        let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
        let leader = cluster.create_trades_on_leader().await;
        let leader_engine = cluster.nodes[leader].eng();
        insert_batch(&leader_engine, 0, 10).expect("seed");
        for node in &cluster.nodes {
            wait_count(node, 10, Duration::from_secs(20)).await;
        }
        let applied_before = cluster.nodes[leader].applied();

        cluster.nodes[leader]
            .st()
            .wal()
            .expect("leader wal")
            .set_fault_fsync(true);
        let err = insert_batch(&leader_engine, 100, 5);
        assert!(err.is_err(), "leader acked despite fsync failure: {err:?}");
        wait_node_failed(&cluster.nodes[leader], Duration::from_secs(20)).await;
        let reason = cluster.nodes[leader]
            .runtime
            .as_ref()
            .expect("runtime")
            .failed_reason()
            .or_else(|| cluster.nodes[leader].st().raft_info().failed.clone());
        assert!(
            reason.as_deref().unwrap_or("").contains("fatal")
                || reason.as_deref().unwrap_or("").contains("Fatal")
                || reason.as_deref().unwrap_or("").contains("storage")
                || reason.as_deref().unwrap_or("").contains("Storage"),
            "failed-stop reason should name the fatal storage error, got {reason:?}"
        );
        // The failed batch never applied and further writes refuse.
        assert_eq!(cluster.nodes[leader].applied(), applied_before);
        assert!(insert_batch(&leader_engine, 200, 5).is_err());

        // Disarm + restart: the uncommitted tail (n=100..) is gone
        // everywhere after the node rejoins under the new leader.
        cluster.nodes[leader]
            .st()
            .wal()
            .expect("leader wal")
            .set_fault_fsync(false);
        cluster.kill(leader).await;
        cluster.restart_warm(leader).await;
        let _new_leader = cluster.wait_leader(Duration::from_secs(25)).await;
        for node in &cluster.nodes {
            wait_count(node, 10, Duration::from_secs(20)).await;
            let vals = values(&node.eng());
            assert_prefix(&vals, 10);
        }
        // Retry across a possible leader change between observing
        // the leader and proposing (routine under full-suite load;
        // the failed node's rejoin can force one re-election).
        cluster.insert_batch_on_leader(10, 5).await;
        for node in &cluster.nodes {
            wait_count(node, 15, Duration::from_secs(25)).await;
        }
        cluster.stop_all().await;
    }

    // Follower fail-stop: the same fault on a follower fail-stops
    // only that follower (quorum writes still ack on the leader);
    // after disarm + restart it catches up.
    {
        let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
        let leader = cluster.create_trades_on_leader().await;
        let leader_engine = cluster.nodes[leader].eng();
        insert_batch(&leader_engine, 0, 10).expect("seed");

        let follower = (0..3).find(|&i| i != leader).expect("follower");
        let follower_applied_before = cluster.nodes[follower].applied();
        cluster.nodes[follower]
            .st()
            .wal()
            .expect("follower wal")
            .set_fault_fsync(true);
        // Quorum (leader + other follower) still acks.
        insert_batch(&leader_engine, 10, 5).expect("quorum write acks");
        wait_node_failed(&cluster.nodes[follower], Duration::from_secs(20)).await;
        assert!(
            cluster.nodes[follower].applied() < cluster.nodes[leader].applied(),
            "failed follower must not have applied the quorum batch"
        );
        let _ = follower_applied_before;

        cluster.nodes[follower]
            .st()
            .wal()
            .expect("follower wal")
            .set_fault_fsync(false);
        cluster.kill(follower).await;
        cluster.restart_warm(follower).await;
        wait_count(&cluster.nodes[follower], 15, Duration::from_secs(25)).await;
        assert_prefix(&values(&cluster.nodes[follower].eng()), 15);
        cluster.stop_all().await;
    }
}

// ---------------------------------------------------------------------
// Phase 7b Raft write-pipelining safety tests. Concurrent writers on
// the leader exercise `pipeline_reserve`/`client_write_ff`: their
// `start_row` reservations and bridge enqueues interleave freely,
// yet the SM must apply whole batches in an order consistent with
// the reservations (no lost rows, no duplicates, no partial batch,
// no `LogGap`).
// ---------------------------------------------------------------------

/// Spawn `workers` threads that allocate disjoint value ranges from a
/// shared counter starting at `alloc_start` and insert
/// `batch_rows`-row batches on `engine` until the allocation reaches
/// `alloc_max` (or `stop` is set / a write errors). Acked batch bases
/// are reported on the returned channel; each handle returns
/// `(acked_batches, failed)`.
fn start_writers(
    engine: Arc<Engine>,
    workers: usize,
    batch_rows: i64,
    alloc_start: i64,
    alloc_max: i64,
    stop: Arc<AtomicBool>,
) -> (
    Vec<std::thread::JoinHandle<(u64, bool)>>,
    std::sync::mpsc::Receiver<i64>,
) {
    let alloc = Arc::new(AtomicI64::new(alloc_start));
    let (tx, rx) = std::sync::mpsc::channel::<i64>();
    let mut handles = Vec::new();
    for _ in 0..workers {
        let eng = Arc::clone(&engine);
        let alloc = Arc::clone(&alloc);
        let tx = tx.clone();
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            let mut acked: u64 = 0;
            loop {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                let base = alloc.fetch_add(batch_rows, Ordering::SeqCst);
                if base >= alloc_max {
                    break;
                }
                match insert_batch(&eng, base, batch_rows as usize) {
                    Ok(()) => {
                        acked += 1;
                        let _ = tx.send(base);
                        if stop.load(Ordering::SeqCst) {
                            break;
                        }
                    }
                    Err(_) => return (acked, true),
                }
            }
            (acked, false)
        }));
    }
    drop(tx);
    (handles, rx)
}

fn drain_acked(rx: &std::sync::mpsc::Receiver<i64>) -> Vec<i64> {
    let mut out = Vec::new();
    while let Ok(base) = rx.try_recv() {
        out.push(base);
    }
    out
}

/// Every aligned range `[start, start+batch)` (step `batch`) is
/// either fully present or fully absent in `vals` (sorted), values
/// are unique, and every base in `acked` is fully present.
fn assert_batches_atomic(
    vals: &[i64],
    range_start: i64,
    range_end: i64,
    batch: i64,
    acked: &[i64],
) {
    for w in vals.windows(2) {
        assert!(w[0] < w[1], "duplicate rows in values: {:?}", w);
    }
    let mut start = range_start;
    while start < range_end {
        let present = (0..batch)
            .filter(|i| vals.binary_search(&(start + i)).is_ok())
            .count();
        assert!(
            present == 0 || present as i64 == batch,
            "partial batch at base {start}: {present}/{batch} rows present"
        );
        start += batch;
    }
    for &base in acked {
        for i in 0..batch {
            assert!(
                vals.binary_search(&(base + i)).is_ok(),
                "acked batch at {base} lost row {}",
                base + i
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pipelined_concurrent_writers_linearizable() {
    // 6 concurrent writers on the leader, 10-row batches, disjoint
    // value ranges allocated atomically: afterwards the table is
    // exactly the prefix 0..600 (no lost/duplicated rows despite
    // pipelined reservations interleaving), and a concurrent reader
    // only ever observes whole-batch counts, non-decreasing.
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();

    let stop = Arc::new(AtomicBool::new(false));
    let samples: Arc<std::sync::Mutex<Vec<i64>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let reader = {
        let eng = Arc::clone(&leader_engine);
        let stop = Arc::clone(&stop);
        let samples = Arc::clone(&samples);
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                if let Some(n) = try_count(&eng) {
                    samples.lock().expect("samples lock").push(n);
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        })
    };

    let (handles, rx) = start_writers(leader_engine.clone(), 6, 10, 0, 600, Arc::clone(&stop));
    let mut total_acked: u64 = 0;
    let mut any_failed = false;
    for h in handles {
        let (acked, failed) = h.join().expect("writer join");
        total_acked += acked;
        any_failed |= failed;
    }
    stop.store(true, Ordering::SeqCst);
    let _ = reader.join();
    assert!(!any_failed, "a pipelined write failed on a stable leader");
    assert_eq!(total_acked, 60, "expected 60 acked 10-row batches");

    let acked_bases = drain_acked(&rx);
    assert_eq!(acked_bases.len(), 60);
    let mut sorted = acked_bases.clone();
    sorted.sort_unstable();
    let expected: Vec<i64> = (0..600i64).step_by(10).collect();
    assert_eq!(sorted, expected, "acked ranges must tile 0..600 exactly");

    let samples = samples.lock().expect("samples lock").clone();
    for w in samples.windows(2) {
        assert!(w[1] >= w[0], "leader count went backwards: {}", w[0]);
    }
    for &s in &samples {
        assert_eq!(s % 10, 0, "observed partial batch count {s}");
        assert!(s <= 600);
    }

    assert_eq!(count(&leader_engine), 600);
    assert_prefix(&values(&leader_engine), 600);
    for node in &cluster.nodes {
        wait_count(node, 600, Duration::from_secs(25)).await;
    }
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pipelined_leader_kill_at_seeded_points() {
    // >=10 seeded kill points with a concurrent pipelined writer
    // stream in flight on the leader: batches acked before the kill
    // survive on the new leader, each in-flight batch is
    // all-or-nothing, and the restarted old leader converges.
    for seed in 0..10i64 {
        let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
        let mut leader = cluster.create_trades_on_leader().await;
        let prefix_batches = (seed % 4) as usize;
        let mut acked_rows: i64 = 0;
        for _ in 0..prefix_batches {
            leader = cluster.insert_batch_on_leader(acked_rows, 5).await;
            acked_rows += 5;
        }
        let leader_engine = cluster.nodes[leader].eng();

        let stop = Arc::new(AtomicBool::new(false));
        let stream_max = acked_rows + 300;
        let (handles, rx) = start_writers(
            leader_engine.clone(),
            3,
            5,
            acked_rows,
            stream_max,
            Arc::clone(&stop),
        );
        // Seeded kill delay: 120ms..~930ms of pipelined stream.
        tokio::time::sleep(Duration::from_millis(120 + (seed as u64) * 90)).await;
        cluster.kill(leader).await;
        stop.store(true, Ordering::SeqCst);
        for h in handles {
            let _ = h.join();
        }
        let acked_bases = drain_acked(&rx);

        let new_leader = cluster
            .wait_leader_excluding(leader, Duration::from_secs(25))
            .await;
        let new_engine = cluster.nodes[new_leader].eng();
        let vals = values(&new_engine);
        // Sequential prefix intact, stream batches atomic, acked
        // stream batches present.
        assert_prefix(
            &vals[..vals.len().min(acked_rows as usize)],
            acked_rows as usize,
        );
        assert_batches_atomic(&vals, acked_rows, stream_max, 5, &acked_bases);

        // Resume on the new leader with fresh high ranges.
        let resume_base = 900_000 + seed * 1_000;
        for i in 0..4 {
            insert_batch(&new_engine, resume_base + i * 5, 5).expect("resume insert");
        }
        let total_after = (vals.len() + 20) as i64;

        cluster.restart_warm(leader).await;
        for node in &cluster.nodes {
            wait_count(node, total_after, Duration::from_secs(25)).await;
        }
        let leader_applied = cluster.nodes[new_leader].applied();
        for node in &cluster.nodes {
            wait_applied(node, leader_applied, Duration::from_secs(20)).await;
        }
        assert_byte_identical(&cluster).await;
        cluster.stop_all().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pipelined_leader_stepdown_mid_stream() {
    // Partitioning the leader away mid-pipeline: in-flight writes
    // on the old leader must fail (never ack), acked batches survive
    // on the majority leader, and after healing the NEW leader
    // accepts a fresh pipelined stream (counters were poisoned and
    // reseeded, not stale).
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed insert");

    let stop = Arc::new(AtomicBool::new(false));
    let (handles, rx) = start_writers(leader_engine.clone(), 3, 5, 10, 410, Arc::clone(&stop));
    tokio::time::sleep(Duration::from_millis(400)).await;
    cluster.partition(leader);
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    stop.store(true, Ordering::SeqCst);
    for h in handles {
        let _ = h.join();
    }
    let acked_bases = drain_acked(&rx);

    let new_engine = cluster.nodes[new_leader].eng();
    let vals = values(&new_engine);
    assert_batches_atomic(&vals, 0, 410, 5, &acked_bases);
    let present_after_partition = vals.len() as i64;

    // Heal and run a fresh concurrent stream on the new leader:
    // every batch must ack (exercises post-poison reseeding).
    cluster.heal_all();
    let (handles2, rx2) = start_writers(
        new_engine.clone(),
        3,
        10,
        500_000,
        500_000 + 200,
        Arc::new(AtomicBool::new(false)),
    );
    let mut any_failed = false;
    for h in handles2 {
        let (_, failed) = h.join().expect("phase2 writer join");
        any_failed |= failed;
    }
    assert!(!any_failed, "post-stepdown pipelined writes failed");
    let acked2 = drain_acked(&rx2);
    assert_eq!(acked2.len(), 20, "phase2 must ack all 20 batches");

    let total = present_after_partition + 200;
    for node in &cluster.nodes {
        wait_count(node, total, Duration::from_secs(25)).await;
    }
    let leader_applied = cluster.nodes[new_leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(20)).await;
    }
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pipelined_follower_restart_mid_stream() {
    // Kill + warm-restart a follower while pipelined writes stream
    // to the leader: the stream must not stall or lose rows (the
    // remaining quorum commits), and the restarted follower catches
    // up byte-for-byte.
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    let follower = (leader + 1) % 3;

    let stop = Arc::new(AtomicBool::new(false));
    let (handles, rx) = start_writers(leader_engine.clone(), 3, 10, 0, 600, Arc::clone(&stop));
    tokio::time::sleep(Duration::from_millis(250)).await;
    cluster.kill(follower).await;
    tokio::time::sleep(Duration::from_millis(350)).await;
    cluster.restart_warm(follower).await;

    let mut any_failed = false;
    for h in handles {
        let (_, failed) = h.join().expect("writer join");
        any_failed |= failed;
    }
    assert!(!any_failed, "stream failed while a follower was down");
    let acked_bases = drain_acked(&rx);
    assert_eq!(acked_bases.len(), 60);

    assert_eq!(count(&leader_engine), 600);
    assert_prefix(&values(&leader_engine), 600);
    for node in &cluster.nodes {
        wait_count(node, 600, Duration::from_secs(25)).await;
    }
    let leader_applied = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(20)).await;
    }
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

// ---------------------------------------------------------------------
// Phase 7d item 6: failover latency + heal-disruption safety.
// ---------------------------------------------------------------------

/// Live Raft core term (not the watcher mirror): reads the openraft
/// metrics directly, like `RNode::is_leader`.
fn core_term(node: &RNode) -> u64 {
    if let Some(rt) = &node.runtime {
        return rt.raft_handle().metrics().borrow().current_term;
    }
    node.st().term()
}

#[tokio::test(flavor = "multi_thread")]
async fn failover_unavailability_breakdown() {
    // Timestamped failover budget: last ack before the kill -> leader
    // process down -> new leader visible in core metrics -> first
    // acked write on the new leader. This harness runs scaled-down
    // election timeouts (300-600ms vs production 1000-2000ms), so the
    // full last-ack->first-ack unavailability must land well inside
    // the 3s production budget (asserted at 3s here). The segment
    // timings are printed (`--nocapture`) for the manual record:
    // detection is bounded by the election-timeout max, the ack wait
    // by one commit round, and in production the gateway adds at
    // most ~2 status polls (500ms at the 250ms default poll).
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed insert");
    for node in &cluster.nodes {
        wait_count(node, 10, Duration::from_secs(20)).await;
    }
    let last_ack = std::time::Instant::now();

    let kill_start = std::time::Instant::now();
    cluster.kill(leader).await;
    let killed = std::time::Instant::now();

    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(20))
        .await;
    let new_leader_ready = std::time::Instant::now();

    // First acked write on the new leader. NotLeader retries are
    // safe (rejected before propose); an OutcomeUnknown is settled
    // against the linearizable count before any retry, exactly like
    // a real client must.
    let new_engine = cluster.nodes[new_leader].eng();
    let first_ack = loop {
        match insert_batch(&new_engine, 10, 5) {
            Ok(()) => break std::time::Instant::now(),
            Err(Error::NotLeader(_)) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(Error::OutcomeUnknown(_)) => {
                let settle = std::time::Instant::now() + Duration::from_secs(5);
                let mut settled_at = None;
                loop {
                    if try_count(&new_engine) == Some(15) {
                        settled_at = Some(std::time::Instant::now());
                        break;
                    }
                    if std::time::Instant::now() >= settle {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                if let Some(t) = settled_at {
                    break t;
                }
            }
            Err(e) => panic!("post-failover insert: {e:?}"),
        }
    };

    let kill_ms = killed.duration_since(kill_start).as_millis();
    let detection_ms = new_leader_ready.duration_since(killed).as_millis();
    let ack_wait_ms = first_ack.duration_since(new_leader_ready).as_millis();
    let unavailability_ms = first_ack.duration_since(last_ack).as_millis();
    eprintln!(
        "failover breakdown (scaled election {ELECTION_MIN_MS}-{ELECTION_MAX_MS}ms): \
         kill={kill_ms}ms detection={detection_ms}ms ack_wait={ack_wait_ms}ms \
         unavailability(last_ack->first_ack)={unavailability_ms}ms"
    );
    assert!(
        detection_ms <= 3_000,
        "detection segment {detection_ms}ms exceeds the 3s budget"
    );
    assert!(
        unavailability_ms <= 3_000,
        "total unavailability {unavailability_ms}ms exceeds the 3s budget"
    );
    assert_eq!(count(&new_engine), 15);
    assert_prefix(&values(&new_engine), 15);

    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn isolated_follower_heal_converges_no_data_loss() {
    // Phase 7d item 6 disruption safety. openraft 0.9.26 has NO
    // pre-vote (verified in its sources: no PreCandidate state), so a
    // follower cut off for >4 election rounds (2.5s here vs 600ms max
    // timeout) inflates its term campaigning alone — observed term
    // 1 -> 6. The properties that must still hold:
    //   * while partitioned, the healthy leader is undisturbed (same
    //     term, still leader) and quorum writes keep acking;
    //   * on heal, the inflated term may force at most one disruptive
    //     re-election, but safety is unaffected (election restriction:
    //     the stale-log node cannot win; log matching truncates
    //     nothing committed) — the cluster converges byte-identical
    //     with no acked write lost.
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed insert");
    for node in &cluster.nodes {
        wait_count(node, 10, Duration::from_secs(20)).await;
    }
    let follower = (0..3).find(|&i| i != leader).expect("follower");
    let leader_term0 = core_term(&cluster.nodes[leader]);

    cluster.partition(follower);
    tokio::time::sleep(Duration::from_millis(2_500)).await;

    let isolated_term = core_term(&cluster.nodes[follower]);
    let leader_term_iso = core_term(&cluster.nodes[leader]);
    eprintln!(
        "isolated follower term={isolated_term} leader term={leader_term_iso} (baseline leader term={leader_term0})"
    );
    // Documented 0.9.26 behaviour: term inflation while isolated.
    // (If a future openraft adds pre-vote this flips and docs/RAFT.md
    // must be updated together with this assertion.)
    assert!(
        isolated_term > leader_term_iso,
        "expected term inflation without pre-vote: isolated={isolated_term} leader={leader_term_iso}"
    );
    assert_eq!(
        leader_term_iso, leader_term0,
        "healthy leader term changed during follower isolation"
    );
    assert!(
        cluster.nodes[leader].is_leader(),
        "healthy leader stepped down during follower isolation: {}",
        cluster.nodes[leader].diag()
    );

    // Quorum writes continue on the original leader during isolation.
    insert_batch(&leader_engine, 10, 5).expect("quorum write during isolation");

    cluster.heal_all();
    // The stale node's inflated term forces the old leader down on
    // heal (it learns the higher term from the vote RPC even while
    // denying the vote on log freshness), so a brief leaderless
    // window and one re-election at a higher term are expected. A
    // fresh-log node then wins (election restriction), the stale
    // node catches up via AppendEntries, and the term stabilises —
    // inserts retrying across leaders must ack throughout.
    cluster.insert_batch_on_leader(15, 5).await;
    for node in &cluster.nodes {
        wait_count(node, 20, Duration::from_secs(20)).await;
    }
    let healed_leader = cluster.wait_leader(Duration::from_secs(20)).await;
    let healed_engine = cluster.nodes[healed_leader].eng();
    // Term must be stable across >2 election rounds: no loop.
    let stable_term = core_term(&cluster.nodes[healed_leader]);
    tokio::time::sleep(Duration::from_millis(1_300)).await;
    assert!(
        cluster.nodes[healed_leader].is_leader(),
        "leader lost leadership after stabilising: {}",
        cluster.nodes[healed_leader].diag()
    );
    assert_eq!(
        core_term(&cluster.nodes[healed_leader]),
        stable_term,
        "term still churning after heal: {}",
        cluster.nodes[healed_leader].diag()
    );
    insert_batch(&healed_engine, 20, 5).expect("write on stabilised leader");

    // No acked write lost; every node converges to the exact prefix.
    for node in &cluster.nodes {
        wait_count(node, 25, Duration::from_secs(20)).await;
    }
    assert_prefix(&values(&healed_engine), 25);
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raft_gateway_session_sets_survive_leader_change() {
    // Phase 7e regression (Raft flavour): session SET/SHOW through
    // the gateway must agree on every backend, including across a
    // leader kill mid-loop. Pre-fix, SHOW read-routed to a
    // pre-existing backend connection returned that backend's
    // startup default ('esuyo-gateway') ~1/3 of runs.
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(20)).await;
    for idx in 0..3 {
        cluster.start_pg(idx).await;
    }
    let specs: Vec<NodeSpec> = cluster
        .nodes
        .iter()
        .map(|n| NodeSpec {
            pg_addr: n.pg_addr.expect("pg addr"),
            repl_addr: n.raft_addr.parse().expect("repl addr"),
        })
        .collect();
    let gw = gw_start(GatewayConfig {
        listen: "127.0.0.1:0".parse().expect("gw listen"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        nodes: specs,
        cluster_secret: Some(SECRET.to_vec()),
        backend_user: "esuyo".to_string(),
        backend_password: None,
        backend_auth: AuthMode::Trust,
        max_lag_records: 0,
        max_lag_ms: 0,
        poll_interval_ms: 100,
        wait_for_seq_timeout_ms: 600,
        max_connections: 50,
        idle_timeout_secs: 0,
        log_routing: false,
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
    })
    .await
    .expect("gateway start");
    let gw_port = gw.local_addr().port();

    let client = gw_connect(gw_port).await.expect("gateway connect");
    // DDL + seed through the gateway, retrying across any brief
    // leader-discovery churn (writes are leader-bound).
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match client
            .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)", &[])
            .await
        {
            Ok(_) => break,
            Err(e) if e.to_string().contains("already exists") => break,
            Err(_) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "gateway never completed create"
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match client.execute(&insert_batch_sql(0, 10), &[]).await {
            Ok(_) => break,
            Err(_) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "gateway never completed seed insert"
                );
                let _ = try_count(&cluster.nodes[leader].eng());
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    // Wait until every node has applied the seed before spreading
    // eventual reads: routing uses poll snapshots that can predate
    // the CREATE/INSERT, so a follower can be eligible-by-stale-
    // snapshot while it has not applied the table yet (E42P01) —
    // the same race Bug #20's fix canonicalised with wait_caught_up.
    // (Observed flaking under parallel-suite load: passes alone.)
    for node in &cluster.nodes {
        wait_count(node, 10, Duration::from_secs(30)).await;
    }
    client
        .query("SET esuyo.consistency = 'eventual'", &[])
        .await
        .expect("set eventual");

    // Spread eventual reads across both followers first, so backend
    // connections exist on them before any session SET is recorded.
    for _ in 0..80 {
        let rows = client
            .query("SELECT COUNT(*) FROM trades", &[])
            .await
            .expect("spread read");
        assert_eq!(rows[0].get::<_, i64>(0), 10);
    }

    // SET/SHOW loop with a leader kill in the middle. In eventual
    // mode the follower backends serve throughout the election.
    for i in 0..60i64 {
        if i == 30 {
            cluster.kill(leader).await;
        }
        let val = format!("raft-{i}");
        client
            .execute(&format!("SET application_name = '{val}'"), &[])
            .await
            .unwrap_or_else(|e| panic!("SET round {i}: {e}"));
        let rows = client
            .query("SHOW application_name", &[])
            .await
            .unwrap_or_else(|e| panic!("SHOW round {i}: {e}"));
        assert_eq!(
            rows[0].get::<_, String>(0),
            val,
            "SHOW application_name round {i}; old leader diag: {}",
            cluster.nodes[leader].diag()
        );
    }

    // New leader serves writes again through the gateway.
    cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match client.execute(&insert_batch_sql(10, 5), &[]).await {
            Ok(_) => break,
            Err(_) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "gateway never reached the new leader for writes"
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    let rows = client
        .query("SHOW application_name", &[])
        .await
        .expect("final SHOW");
    assert_eq!(rows[0].get::<_, String>(0), "raft-59");

    gw.shutdown().await;
    cluster.stop_all().await;
}

// ---------------------------------------------------------------------
// A1 (atomic COPY design §10): a single-statement multi-partition
// INSERT must never be partially visible on a follower while its
// Raft entry applies there. Each round is one statement of
// DATES*PER_DATE rows tagged with the round number in `qty`; a
// follower reader counting that round must see only 0 or the full
// round size. Transient read errors (election churn) are skipped;
// a successful count is asserted exactly.
// ---------------------------------------------------------------------

fn vis_insert_sql_raft(round: i64, dates: usize, per_date: usize) -> String {
    let mut values = String::with_capacity(dates * per_date * 40);
    for d in 0..dates {
        for i in 0..per_date {
            if !values.is_empty() {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-{:02} 10:{:02}:{:02}', {})",
                d + 1,
                (i / 60) % 60,
                i % 60,
                round
            ));
        }
    }
    format!("INSERT INTO vis VALUES {values}")
}

fn try_vis_count_qty(engine: &Engine, round: i64) -> Option<i64> {
    match engine.execute(&format!("SELECT COUNT(*) FROM vis WHERE qty = {round}")) {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Some(*n),
            _ => None,
        },
        _ => None,
    }
}

fn try_vis_count_all(engine: &Engine) -> Option<i64> {
    match engine.execute("SELECT COUNT(*) FROM vis") {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Some(*n),
            _ => None,
        },
        _ => None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn insert_statement_never_partially_visible_on_raft_follower() {
    use std::sync::atomic::AtomicBool;
    use std::sync::Mutex as StdMutex;
    const DATES: usize = 6;
    const PER_DATE: usize = 1000;
    const ROUNDS: i64 = 12;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    cluster.create_trades_on_leader().await;
    // Create + warmup insert on whoever is leader *now*, retrying
    // across leader changes (routine under parallel-suite load: the
    // observed leader can step down between election observation and
    // the propose — see `insert_batch_on_leader`). OutcomeUnknown is
    // settled against the leader's linearizable count before any
    // retry, exactly like a real client must.
    let full = (DATES * PER_DATE) as i64;
    {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            let idx = cluster.wait_leader(Duration::from_secs(20)).await;
            match cluster.nodes[idx]
                .eng()
                .execute("CREATE TABLE vis (ts TIMESTAMP, qty LONG)")
            {
                Ok(_) => break,
                Err(Error::TableExists(_)) => break,
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                Err(e) => panic!("create vis: {e:?}"),
            }
            assert!(
                std::time::Instant::now() < deadline,
                "create vis never acked"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        'warmup: loop {
            let idx = cluster.wait_leader(Duration::from_secs(20)).await;
            match cluster.nodes[idx]
                .eng()
                .execute(&vis_insert_sql_raft(0, DATES, PER_DATE))
            {
                Ok(_) => break 'warmup,
                Err(Error::NotLeader(_)) => {}
                Err(Error::OutcomeUnknown(_)) => {
                    let settle = std::time::Instant::now() + Duration::from_secs(15);
                    loop {
                        if let Some(lidx) = cluster.leader_idx() {
                            if matches!(
                                try_vis_count_qty(&cluster.nodes[lidx].eng(), 0),
                                Some(n) if n >= full
                            ) {
                                break 'warmup;
                            }
                        }
                        if std::time::Instant::now() >= settle {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
                Err(e) => panic!("warmup insert: {e:?}"),
            }
            assert!(
                std::time::Instant::now() < deadline,
                "warmup insert never acked"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let leader = cluster.wait_leader(Duration::from_secs(20)).await;
    let applied = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, applied, Duration::from_secs(20)).await;
    }

    let follower = (0..cluster.nodes.len())
        .find(|&i| i != leader)
        .expect("a follower");
    let done = Arc::new(AtomicBool::new(false));
    let current = Arc::new(std::sync::atomic::AtomicI64::new(0));
    let failure: Arc<StdMutex<Option<String>>> = Arc::new(StdMutex::new(None));
    let mut readers = Vec::new();
    for _ in 0..3 {
        let engine = cluster.nodes[follower].eng();
        let done = Arc::clone(&done);
        let current = Arc::clone(&current);
        let failure = Arc::clone(&failure);
        readers.push(std::thread::spawn(move || {
            while !done.load(Ordering::SeqCst) {
                let round = current.load(Ordering::SeqCst);
                if round == 0 {
                    continue;
                }
                // Fast total-count probe: every completed statement
                // adds exactly `full` rows (warmup included), so the
                // visible total must always be a multiple of `full`.
                if let Some(n) = try_vis_count_all(&engine) {
                    if n % full != 0 {
                        let mut slot = failure.lock().expect("failure lock");
                        if slot.is_none() {
                            *slot = Some(format!(
                                "raft follower saw partial statement: round {round} \
                                 total {n}, expected a multiple of {full}"
                            ));
                        }
                        return;
                    }
                }
                // Pace the observers: three busy-spinning readers can
                // saturate every core on a small Windows laptop and
                // starve the Raft heartbeat/RPC tasks past their
                // TTL — and, once the observed follower is itself
                // elected leader, can starve the SM apply's publish
                // lock behind back-to-back shared acquisitions.
                // Millisecond pacing still samples hundreds of times
                // across each round's apply (publish windows are
                // tens of ms) while leaving the cluster CPU and the
                // publish gate room to make progress.
                std::thread::sleep(Duration::from_millis(2));
            }
        }));
    }

    // Writer follows leadership: under parallel-suite load the leader
    // can step down mid-test (election timers are 300-600ms), and a
    // fixed-leader writer would fail with NotLeader even though the
    // cluster is healthy. NotLeader (refused pre-proposal) retries on
    // the new leader; OutcomeUnknown is settled against the current
    // leader's linearizable count before any retry (same contract as
    // `insert_batch_on_leader`).
    let writer_engines: Vec<Arc<Engine>> = cluster.nodes.iter().map(|n| n.eng()).collect();
    let writer_runtimes: Vec<Arc<RaftRuntime>> = cluster
        .nodes
        .iter()
        .map(|n| Arc::clone(n.runtime.as_ref().expect("runtime")))
        .collect();
    let writer_current = Arc::clone(&current);
    let (tx, rx) = std::sync::mpsc::channel::<std::result::Result<(), String>>();
    std::thread::spawn(move || {
        let probe_leader = |runtimes: &[Arc<RaftRuntime>]| -> Option<usize> {
            runtimes.iter().position(|rt| {
                let m = rt.raft_handle().metrics().borrow().clone();
                format!("{:?}", m.state) == "Leader" && m.current_leader == Some(rt.self_id())
            })
        };
        let res = (|| -> std::result::Result<(), String> {
            for round in 1..=ROUNDS {
                writer_current.store(round, Ordering::SeqCst);
                let sql = vis_insert_sql_raft(round, DATES, PER_DATE);
                // Generous: one attempt can legitimately burn the
                // bridge's 10s ack wait plus a freshly-elected
                // leader's applied-through-log wait (write_timeout +
                // 30s) before refusing, and under parallel-suite
                // load several attempts may be needed to land a
                // commit. The deadline bounds liveness only; the
                // visibility assertions are unaffected.
                let deadline = std::time::Instant::now() + Duration::from_secs(180);
                'round: loop {
                    if let Some(idx) = probe_leader(&writer_runtimes) {
                        // At-least-once retry hygiene: a previous
                        // attempt may have committed after its ack
                        // timed out (bridge deadline under load). The
                        // leader's linearizable count says so; never
                        // insert a second copy on top of a landed one
                        // if we can see it (>= full: a landed copy is
                        // always a whole statement by atomic publish).
                        if matches!(
                            try_vis_count_qty(&writer_engines[idx], round),
                            Some(n) if n >= full
                        ) {
                            break 'round;
                        }
                        match writer_engines[idx].execute(&sql) {
                            Ok(_) => break 'round,
                            Err(Error::NotLeader(_)) => {}
                            Err(Error::OutcomeUnknown(e))
                                if e.to_string().contains("statement not proposed") =>
                            {
                                // Refused before proposal (leader SM
                                // lagging at reservation time): nothing
                                // was logged, retry immediately.
                            }
                            Err(Error::OutcomeUnknown(_)) => {
                                // Settle against the leader's
                                // linearizable count before any retry.
                                // Under parallel-suite load the entry
                                // can commit seconds after the ack
                                // deadline; poll long enough to see it.
                                let settle = std::time::Instant::now() + Duration::from_secs(15);
                                loop {
                                    if let Some(lidx) = probe_leader(&writer_runtimes) {
                                        if matches!(
                                            try_vis_count_qty(&writer_engines[lidx], round),
                                            Some(n) if n >= full
                                        ) {
                                            break 'round;
                                        }
                                    }
                                    if std::time::Instant::now() >= settle {
                                        break;
                                    }
                                    std::thread::sleep(Duration::from_millis(100));
                                }
                            }
                            Err(e) => return Err(format!("round {round}: {e:?}")),
                        }
                    }
                    if std::time::Instant::now() >= deadline {
                        return Err(format!("round {round}: insert never acked"));
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
            Ok(())
        })();
        let _ = tx.send(res);
    });
    rx.recv_timeout(Duration::from_secs(600))
        .expect("writer thread result")
        .expect("raft inserts");
    done.store(true, Ordering::SeqCst);
    for handle in readers {
        handle.join().expect("reader panicked");
    }
    let message = {
        let mut slot = failure.lock().expect("failure lock");
        slot.take()
    };
    if let Some(message) = message {
        panic!("{message}");
    }
    let end_leader = cluster.wait_leader(Duration::from_secs(20)).await;
    let applied = cluster.nodes[end_leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, applied, Duration::from_secs(20)).await;
    }
    for node in &cluster.nodes {
        assert_eq!(
            try_vis_count_qty(&node.eng(), ROUNDS),
            Some(full),
            "node {} final round count",
            node.id
        );
    }
    cluster.stop_all().await;
}

/// Gap 2 (A3): a COPY transaction left open by a dead/divorced
/// leader (client never sends CopyDone) must be aborted by the next
/// leader — otherwise the durable watermark stays pinned below its
/// BEGIN forever and the log can never purge past it. The old
/// leader is partitioned first so its own frontend abort (on pg
/// shutdown) cannot commit and mask the watcher path.
#[tokio::test(flavor = "multi_thread")]
async fn raft_copy_orphan_aborted_by_new_leader() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;

    // pgwire on the leader with a tiny COPY chunk so two rows are
    // enough to land (and replicate) an open transaction.
    let pg_addr = {
        let node = &mut cluster.nodes[leader];
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 50,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(node.st()),
            copy_chunk_rows: 2,
            result_memory_limit_bytes: 0,
            ..Default::default()
        };
        let server = pg_start(node.eng(), cfg).await.expect("pg start");
        let addr = server.local_addr();
        cluster.nodes[leader].pg_addr = Some(addr);
        cluster.nodes[leader].pg = Some(server);
        addr
    };
    let client = gw_connect(pg_addr.port())
        .await
        .expect("connect to leader pg");
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:00:00\t1\n2026-12-11 10:00:01\t2\n",
        ))
        .await
        .expect("send copy rows");

    // The open transaction pins the watermark on the leader and,
    // once replicated, on at least one follower.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let leader_blocked = cluster.nodes[leader].st().blocked_before_seq() > 0;
        let follower_blocked = cluster
            .nodes
            .iter()
            .enumerate()
            .any(|(i, n)| i != leader && n.st().blocked_before_seq() > 0);
        if leader_blocked && follower_blocked {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "open COPY never replicated: leader_blocked={leader_blocked} follower_blocked={follower_blocked}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Divorce the old leader (its frontend abort cannot reach a
    // quorum), then kill it with the COPY still open.
    cluster.partition(leader);
    cluster.kill(leader).await;

    // The new leader's watcher must abort the orphan transaction.
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(30))
        .await;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if cluster.nodes[new_leader].st().blocked_before_seq() == 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "orphan COPY tx never aborted by new leader: {}",
            cluster.nodes[new_leader].diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let new_eng = cluster.nodes[new_leader].eng();
    assert_eq!(count(&new_eng), 0, "orphaned COPY rows must not appear");
    insert_batch(&new_eng, 0, 5).expect("insert after orphan abort");
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_count(node, 5, Duration::from_secs(25)).await;
        }
    }
    drop(client);
    cluster.stop_all().await;
}

/// Start pgwire on one node with a tiny COPY chunk (2 rows land).
async fn start_pg_chunk2(cluster: &mut Cluster, idx: usize) -> std::net::SocketAddr {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        max_connections: 50,
        idle_timeout_secs: 0,
        statement_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        log_queries: false,
        replication: Some(cluster.nodes[idx].st()),
        copy_chunk_rows: 2,
        result_memory_limit_bytes: 0,
        ..Default::default()
    };
    let server = pg_start(cluster.nodes[idx].eng(), cfg)
        .await
        .expect("pg start");
    let addr = server.local_addr();
    cluster.nodes[idx].pg_addr = Some(addr);
    cluster.nodes[idx].pg = Some(server);
    addr
}

fn assert_no_failed_nodes(cluster: &Cluster) {
    for node in &cluster.nodes {
        if let Some(rt) = &node.runtime {
            assert!(
                !rt.is_failed(),
                "node {} fail-stopped: {:?} ({})",
                node.id,
                rt.failed_reason(),
                node.diag()
            );
        }
    }
}

/// Review item 3: under continuous INSERT load on another date
/// (the Raft pipeline never drains, so reservation counters are
/// never cleared), INSERT d -> COPY d -> INSERT d must not reserve
/// a stale pre-COPY start_row for the second INSERT. The COPY
/// commit runs under the write gate + pipeline barrier, so the
/// next INSERT reseeds its counter from the applied log.
#[tokio::test(flavor = "multi_thread")]
async fn raft_copy_commit_under_continuous_load_no_failstop() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let leader_eng = cluster.nodes[leader].eng();

    let stop = Arc::new(AtomicBool::new(false));
    let load_ok = Arc::new(AtomicI64::new(0));
    let mut handles = Vec::new();
    for t in 0..3i64 {
        let eng = Arc::clone(&leader_eng);
        let stop = Arc::clone(&stop);
        let load_ok = Arc::clone(&load_ok);
        handles.push(std::thread::spawn(move || {
            let mut n = 1_000_000 + t * 1_000_000;
            while !stop.load(Ordering::SeqCst) {
                n += 1;
                let sql = format!(
                    "INSERT INTO trades VALUES ('2026-12-10 10:{:02}:{:02}', {})",
                    (n / 60) % 60,
                    n % 60,
                    n
                );
                if eng.execute(&sql).is_ok() {
                    load_ok.fetch_add(1, Ordering::SeqCst);
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }));
    }

    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    for d in ["2026-12-13", "2026-12-14", "2026-12-15"] {
        leader_eng
            .execute(&format!("INSERT INTO trades VALUES ('{d} 10:00:00', 100)"))
            .expect("first insert");
        let stmt = client
            .prepare("COPY trades FROM STDIN")
            .await
            .expect("prepare copy");
        let sink = client.copy_in(&stmt).await.expect("copy_in sink");
        tokio::pin!(sink);
        let payload =
            format!("{d} 10:00:10\t200\n{d} 10:00:11\t201\n{d} 10:00:12\t202\n{d} 10:00:13\t203\n");
        sink.as_mut()
            .send(bytes::Bytes::from(payload))
            .await
            .expect("send copy rows");
        let copied = sink.as_mut().finish().await.expect("copy finish");
        assert_eq!(copied, 4);
        leader_eng
            .execute(&format!("INSERT INTO trades VALUES ('{d} 10:01:00', 101)"))
            .expect("second insert after COPY must not reserve a stale start");
    }

    stop.store(true, Ordering::SeqCst);
    for h in handles {
        let _ = h.join();
    }
    assert_no_failed_nodes(&cluster);
    let want = load_ok.load(Ordering::SeqCst) + 18;
    assert_eq!(
        count(&leader_eng),
        want,
        "exact total after load + sequences"
    );
    for node in &cluster.nodes {
        wait_count(node, want, Duration::from_secs(25)).await;
    }
    let vals = values(&leader_eng);
    for sentinel in [100i64, 101, 200, 201, 202, 203] {
        assert_eq!(
            vals.iter().filter(|v| **v == sentinel).count(),
            3,
            "sentinel {sentinel} must appear once per date"
        );
    }
    drop(client);
    cluster.stop_all().await;
}

/// A replicated Segment commit runs under the write gate +
/// pipeline barrier (owner decision): its start row allocates at
/// apply against a fully applied log, so a competing COPY commit
/// or pipelined INSERT racing it lands either wholly before the
/// merge (the segment allocates after those rows) or wholly
/// after (its own allocation/start clears the merged rows) —
/// never in between, where the merge would truncate it. All
/// three COPYs here are Segment-only; B's commit races C's.
#[tokio::test(flavor = "multi_thread")]
async fn raft_segment_commit_rechecked_under_barrier() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let leader_eng = cluster.nodes[leader].eng();
    let client_a = gw_connect(pg_addr.port()).await.expect("connect A");
    let client_b = gw_connect(pg_addr.port()).await.expect("connect B");
    let client_c = gw_connect(pg_addr.port()).await.expect("connect C");

    let mut expected: Vec<i64> = Vec::new();
    for (i, d) in [
        "2026-12-13",
        "2026-12-14",
        "2026-12-15",
        "2026-12-16",
        "2026-12-17",
    ]
    .iter()
    .enumerate()
    {
        let base = 1000 * (i as i64 + 1);
        let (na, nb, nc) = (base + 10, base + 20, base + 30);
        // A lands Segment rows on d and stays open.
        let stmt = client_a
            .prepare("COPY trades FROM STDIN")
            .await
            .expect("prepare A");
        let sink_a = client_a.copy_in(&stmt).await.expect("copy_in A");
        tokio::pin!(sink_a);
        sink_a
            .as_mut()
            .send(bytes::Bytes::from(format!(
                "{d} 10:00:00\t{na}\n{d} 10:00:01\t{}\n",
                na + 1
            )))
            .await
            .expect("send A");
        tokio::time::sleep(Duration::from_millis(400)).await;
        // B lands Segment on d concurrently and stays open.
        let stmt = client_b
            .prepare("COPY trades FROM STDIN")
            .await
            .expect("prepare B");
        let sink_b = client_b.copy_in(&stmt).await.expect("copy_in B");
        // Box::pin (not tokio::pin!) so the sink can move into the
        // spawned commit task below.
        let mut sink_b = Box::pin(sink_b);
        sink_b
            .as_mut()
            .send(bytes::Bytes::from(format!(
                "{d} 10:01:00\t{nb}\n{d} 10:01:01\t{}\n",
                nb + 1
            )))
            .await
            .expect("send B");
        tokio::time::sleep(Duration::from_millis(400)).await;
        // A commits.
        assert_eq!(sink_a.as_mut().finish().await.expect("finish A"), 2);
        // B's segment commit starts racing C's COPY on d.
        let fb = tokio::spawn(async move {
            sink_b
                .as_mut()
                .finish()
                .await
                .map(|n: u64| n)
                .map_err(|e| e.to_string())
        });
        let stmt = client_c
            .prepare("COPY trades FROM STDIN")
            .await
            .expect("prepare C");
        let sink_c = client_c.copy_in(&stmt).await.expect("copy_in C");
        tokio::pin!(sink_c);
        sink_c
            .as_mut()
            .send(bytes::Bytes::from(format!(
                "{d} 10:02:00\t{nc}\n{d} 10:02:01\t{}\n",
                nc + 1
            )))
            .await
            .expect("send C");
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(sink_c.as_mut().finish().await.expect("finish C"), 2);
        let b_done = tokio::time::timeout(Duration::from_secs(30), fb)
            .await
            .expect("segment commit B hung")
            .expect("segment commit B task");
        assert_eq!(b_done.expect("finish B"), 2);
        expected.extend([na, na + 1, nb, nb + 1, nc, nc + 1]);
    }

    assert_no_failed_nodes(&cluster);
    let want = expected.len() as i64;
    assert_eq!(count(&leader_eng), want, "exact total");
    for node in &cluster.nodes {
        wait_count(node, want, Duration::from_secs(25)).await;
    }
    let mut vals = values(&leader_eng);
    vals.sort_unstable();
    let mut want_vals = expected.clone();
    want_vals.sort_unstable();
    assert_eq!(vals, want_vals, "exact row multiset");
    drop(client_a);
    drop(client_b);
    drop(client_c);
    cluster.stop_all().await;
}

/// Review item 6: the orphan-abort watcher on a re-elected leader
/// must not abort a COPY whose frontend is live on this very node.
/// Followers' applies are paused before the COPY lands so their
/// own watcher aborts stall in the barrier (they cannot abort the
/// tx either); cycling partitions until the original leader is
/// re-elected then proves the live-frontend skip.
#[tokio::test(flavor = "multi_thread")]
async fn raft_live_copy_survives_leader_reelection() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            node.faults.set_apply_paused(true);
        }
    }
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:00:00\t1\n2026-12-11 10:00:01\t2\n",
        ))
        .await
        .expect("send copy rows");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    // The transaction's begin record and its data chunk are written
    // separately. Cutting the leader off before the chunk commits would
    // rightly fail the COPY, so wait until every node has both.
    loop {
        let st = cluster.nodes[leader].st();
        let begin = st.blocked_before_seq();
        if begin > 0 && st.applied_seq() > begin {
            let rt = cluster.nodes[leader]
                .runtime
                .as_ref()
                .expect("node runtime");
            let rx = rt.raft_handle().metrics();
            let metrics = rx.borrow().clone();
            if metrics.replication.as_ref().is_some_and(|peers| {
                peers.len() == cluster.nodes.len()
                    && peers
                        .values()
                        .all(|log| log.as_ref().map(|l| l.index) == metrics.last_log_index)
            }) {
                break;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "live COPY never landed on leader: {}",
            cluster.nodes[leader].diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Move leadership away, then back to the original leader in a new
    // term. Openraft draws each node's election timeout once, so
    // cycling partitions until the original happens to win never ends
    // when it drew the longest; only the original may campaign for the
    // second election.
    // Follower-side watcher aborts hang in their barriers (apply
    // paused, chunk entries unapplied), so only the re-elected
    // leader's watcher can act on the open transaction.
    cluster.partition(leader);
    let interim = cluster
        .wait_leader_excluding(leader, Duration::from_secs(30))
        .await;
    let interim_term = cluster.nodes[interim].st().term();
    cluster.heal_all();
    // The healed original still calls itself leader of the old term
    // until it hears from the interim leader, and nobody may vote for
    // it until its log matches theirs. Equal log lengths do not show
    // that: its old uncommitted tail can be just as long. Wait for the
    // interim leader to report every node as matched.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let metrics = {
            let rt = cluster.nodes[interim]
                .runtime
                .as_ref()
                .expect("node runtime");
            let rx = rt.raft_handle().metrics();
            let metrics = rx.borrow().clone();
            metrics
        };
        let matched = metrics.replication.as_ref().is_some_and(|peers| {
            peers.len() == cluster.nodes.len()
                && peers
                    .values()
                    .all(|log| log.as_ref().map(|l| l.index) == metrics.last_log_index)
        });
        if matched
            && !cluster.nodes[leader].is_leader()
            && cluster.nodes[leader].st().term() >= interim_term
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "original leader never stepped down and caught up: {:?} {}",
            metrics.replication,
            cluster.nodes[leader].diag()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            let rt = node.runtime.as_ref().expect("node runtime");
            rt.raft_handle().runtime_config().elect(false);
        }
    }
    cluster.partition(interim);
    // Ask for the election rather than waiting for a timer: a node that
    // lost an earlier one may back off for a long time.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !cluster.nodes[leader].is_leader() {
        assert!(
            std::time::Instant::now() < deadline,
            "original leader never re-elected: {}",
            cluster
                .nodes
                .iter()
                .map(|n| n.diag())
                .collect::<Vec<_>>()
                .join("\n")
        );
        let rt = cluster.nodes[leader]
            .runtime
            .as_ref()
            .expect("node runtime");
        let _ = rt.raft_handle().trigger().elect().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    // Give the re-elected leader's watcher abort ample time to run.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        cluster.nodes[leader].st().blocked_before_seq() > 0,
        "watcher aborted the live COPY tx on its own leader: {}",
        cluster.nodes[leader].diag()
    );
    let copied = match sink.as_mut().finish().await {
        Ok(rows) => rows,
        Err(e) => panic!(
            "live COPY must commit: {e:?}; original={leader} interim={interim}: {}",
            cluster
                .nodes
                .iter()
                .map(|n| n.diag())
                .collect::<Vec<_>>()
                .join("\n")
        ),
    };
    assert_eq!(copied, 2);

    cluster.heal_all();
    for node in &cluster.nodes {
        node.faults.set_apply_paused(false);
    }
    assert_no_failed_nodes(&cluster);
    let leader_eng = cluster.nodes[leader].eng();
    assert_eq!(count(&leader_eng), 2);
    for node in &cluster.nodes {
        wait_count(node, 2, Duration::from_secs(25)).await;
    }
    drop(client);
    cluster.stop_all().await;
}

// ---------------------------------------------------------------------
// Review fixes 1+2 in raft mode: publish fault rollback + PG retry
// ---------------------------------------------------------------------

fn raft_seed_three_dates(engine: &Engine) {
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .expect("create t");
    for d in 0..3u32 {
        for r in 0..3i64 {
            engine
                .execute(&format!(
                    "INSERT INTO t VALUES ('2026-12-{} 10:0{r}:00', 'S{d}{r}', {})",
                    11 + d,
                    d as i64 * 10 + r
                ))
                .expect("seed insert");
        }
    }
}

fn raft_expected_pairs() -> Vec<(String, i64)> {
    let mut v: Vec<(String, i64)> = Vec::new();
    for d in 0..3i64 {
        for r in 0..3i64 {
            v.push((format!("S{d}{r}"), d * 10 + r));
        }
    }
    for d in 0..3i64 {
        v.push((format!("P{d}"), 90 + d));
    }
    v.sort_by_key(|(_, n)| *n);
    v
}

fn raft_pairs(engine: &Engine) -> Option<Vec<(String, i64)>> {
    match engine.execute("SELECT sym, n FROM t ORDER BY n") {
        Ok(QueryResult::Rows(rs)) => {
            let mut out = Vec::new();
            for r in rs.rows() {
                match (&r[0], &r[1]) {
                    (Value::Text(s), Value::Long(n)) => out.push((s.clone(), *n)),
                    _ => return None,
                }
            }
            Some(out)
        }
        _ => None,
    }
}

/// Review fix 1 (raft): inject a fault at every ALTER fault point
/// on a single-node raft leader. The proposed ALTER must fail
/// without corrupting converted partitions: old-shape INSERTs
/// into every partition keep working on the leader, and after a
/// cold restart (log replay rolls the ALTER forward) every
/// acknowledged row is present and aligned.
/// Serializes the raft tests that run ALTER (the ALTER fault
/// hook is process-global; see `tests/schema_alter.rs`).
#[cfg(feature = "fault-inject")]
static RAFT_ALTER_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(feature = "fault-inject")]
fn raft_alter_test_lock() -> std::sync::MutexGuard<'static, ()> {
    match RAFT_ALTER_TEST_LOCK.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

#[cfg(feature = "fault-inject")]
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn raft_alter_publish_fault_rolls_back() {
    let _g = raft_alter_test_lock();
    let points = [
        ALTER_FAULT_MID_BUILD,
        ALTER_FAULT_AFTER_MARKER,
        ALTER_FAULT_PRE_FLIP,
        ALTER_FAULT_AFTER_FLIP,
        ALTER_FAULT_MID_SCHEMA,
    ];
    for point in points {
        let mut cluster = Cluster::start(1, RaftReadMode::ReadIndex, default_secret()).await;
        let leader = cluster.wait_leader(Duration::from_secs(25)).await;
        let engine = cluster.nodes[leader].eng();
        raft_seed_three_dates(&engine);

        set_alter_fault(point);
        let res = engine.execute("ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
        set_alter_fault(0);
        assert!(
            res.is_err(),
            "raft fault point {point}: ALTER unexpectedly succeeded ({res:?})"
        );
        // Post-fault old-shape writes into every partition: with a
        // clean rollback the leader keeps accepting them
        // (MID_BUILD aborted pre-propose); where the raft apply
        // failure poisoned the node they are rejected (not
        // acknowledged) until restart — the review's fallback.
        // Either way, only ACKED rows may be required later.
        let mut expected = raft_expected_pairs();
        expected.retain(|(_, n)| *n < 90);
        for d in 0..3i64 {
            let sql = format!(
                "INSERT INTO t VALUES ('2026-12-{} 12:00:00', 'P{d}', {})",
                11 + d,
                90 + d
            );
            match engine.execute(&sql) {
                Ok(_) => {
                    expected.push((format!("P{d}"), 90 + d));
                    expected.sort_by_key(|(_, n)| *n);
                }
                Err(e) => {
                    eprintln!("raft point {point}: post-fault insert rejected: {e}");
                }
            }
        }
        // In-process reads only make sense while the node is alive:
        // a poisoned node (failed-stop) rejects reads too, and the
        // restart check below is the real convergence assertion.
        if let Some(pairs) = raft_pairs(&engine) {
            assert_eq!(
                pairs,
                expected.clone(),
                "raft point {point}: in-process rows missing/misaligned"
            );
        } else {
            eprintln!("raft point {point}: node in failed-stop; deferring to restart check");
        }

        // Cold restart: replay applies the logged ALTER (fault was
        // one-shot) and converts every physical row.
        cluster.restart_cold(leader).await;
        let leader = cluster.wait_leader(Duration::from_secs(25)).await;
        let engine = cluster.nodes[leader].eng();
        let expected_row_count = expected.len();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            if raft_pairs(&engine).as_ref() == Some(&expected) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "raft point {point}: rows not converged after restart: {:?}",
                raft_pairs(&engine)
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if point == ALTER_FAULT_MID_BUILD {
            // Pre-build abort: nothing was ever proposed.
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(
                engine.execute("SELECT px FROM t").is_err(),
                "raft MID_BUILD abort must leave the old schema"
            );
        } else {
            // Replay rolled the ALTER forward: px filled everywhere.
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            loop {
                let px_ok = match engine.execute("SELECT px FROM t") {
                    Ok(QueryResult::Rows(rs)) => {
                        let rows = rs.rows();
                        rows.len() == expected_row_count
                            && rows.iter().all(|r| r[0] == Value::Float(1.5))
                    }
                    _ => false,
                };
                if px_ok {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "raft point {point}: px not filled after restart replay"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        cluster.stop_all().await;
    }
}

/// Review fix 2 (raft): PG inserts during a raft ALTER publish
/// must see ZERO client errors (simple + extended protocol); the
/// server retries SchemaChanged internally.
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn raft_pg_inserts_no_errors_during_alter() {
    #[cfg(feature = "fault-inject")]
    let _g = raft_alter_test_lock();
    use std::sync::atomic::AtomicU64;
    let mut cluster = Cluster::start(1, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(25)).await;
    let engine = cluster.nodes[leader].eng();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .expect("create t");
    // 20 dates x 2000 rows: wide publish window.
    for d in 1..=20u32 {
        let mut values = String::with_capacity(2000 * 44);
        for i in 0..2000 {
            if i != 0 {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-{d:02} 10:{:02}:{:02}', 'S', {i})",
                i / 60 % 60,
                i % 60
            ));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {values}"))
            .expect("seed insert");
    }
    cluster.start_pg(leader).await;
    let pg_addr = cluster.nodes[leader].pg_addr.expect("pg addr");
    let client = gw_connect(pg_addr.port()).await.expect("pg connect");

    let stop = Arc::new(AtomicBool::new(false));
    let inserted = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));
    let first_error: Arc<std::sync::Mutex<Option<String>>> = Arc::new(std::sync::Mutex::new(None));
    let writer = {
        let stop = Arc::clone(&stop);
        let inserted = Arc::clone(&inserted);
        let errors = Arc::clone(&errors);
        let first_error = Arc::clone(&first_error);
        tokio::spawn(async move {
            let mut i: i64 = 2_000_000;
            let mut simple = true;
            while !stop.load(Ordering::Relaxed) {
                let outcome: Result<(), tokio_postgres::Error> = if simple {
                    let sql = format!(
                        "INSERT INTO t (ts, sym, n) VALUES \
                         ('2026-12-11 12:00:00', 'W', {i})"
                    );
                    client.simple_query(&sql).await.map(|_| ())
                } else {
                    // Extended protocol (Parse/Bind/Execute) with
                    // literal values (bind types stay Unknown
                    // server-side, which tokio-postgres cannot
                    // serialize Rust types against).
                    let sql = format!(
                        "INSERT INTO t (ts, sym, n) VALUES \
                         ('2026-12-11 12:00:00', 'W', {i})"
                    );
                    client.execute(sql.as_str(), &[]).await.map(|_| ())
                };
                match outcome {
                    Ok(()) => {
                        inserted.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                        let mut guard = first_error.lock().unwrap();
                        if guard.is_none() {
                            *guard = Some(format!(
                                "{e:?} sqlstate={:?}",
                                e.as_db_error().map(|d| d.code().code().to_string())
                            ));
                        }
                    }
                }
                simple = !simple;
                i += 1;
            }
        })
    };

    let alter_engine = cluster.nodes[leader].eng();
    let alter_res = tokio::task::spawn_blocking(move || {
        alter_engine.execute("ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5")
    })
    .await
    .expect("alter join");
    alter_res.unwrap_or_else(|e| panic!("raft ALTER failed: {e}"));
    tokio::time::sleep(Duration::from_millis(150)).await;
    stop.store(true, Ordering::Relaxed);
    let _ = writer.await;

    let n_err = errors.load(Ordering::Relaxed);
    let n_ins = inserted.load(Ordering::Relaxed);
    assert_eq!(
        n_err,
        0,
        "raft PG client saw {n_err} errors during ALTER (first: {:?}); \
         SchemaChanged must be retried inside the server",
        first_error.lock().unwrap()
    );
    assert!(n_ins > 0, "no raft PG INSERT completed during ALTER");
    match engine.execute("SELECT COUNT(*) FROM t") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(
                rs.rows().first().and_then(|r| r.first()),
                Some(&Value::Long(40_000 + n_ins as i64)),
                "rows lost during raft ALTER"
            );
        }
        other => panic!("count query failed: {other:?}"),
    }
    cluster.stop_all().await;
}

// ---------------------------------------------------------------------
// Phase A4 F3 + large Raft COPY: partition/commit-durability and
// the >=400k-row Raft COPY with follower snapshot catch-up.
// ---------------------------------------------------------------------

/// Start pgwire on one node with a configurable COPY chunk size.
async fn start_pg_chunkn(
    cluster: &mut Cluster,
    idx: usize,
    copy_chunk_rows: usize,
) -> std::net::SocketAddr {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        max_connections: 50,
        idle_timeout_secs: 0,
        statement_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        log_queries: false,
        replication: Some(cluster.nodes[idx].st()),
        copy_chunk_rows,
        result_memory_limit_bytes: 0,
        ..Default::default()
    };
    let server = pg_start(cluster.nodes[idx].eng(), cfg)
        .await
        .expect("pg start");
    let addr = server.local_addr();
    cluster.nodes[idx].pg_addr = Some(addr);
    cluster.nodes[idx].pg = Some(server);
    addr
}

fn sum_n(engine: &Engine) -> i64 {
    match engine.execute("SELECT SUM(n) FROM trades") {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            Some(Value::Float(f)) => *f as i64,
            other => panic!("unexpected SUM row {other:?}"),
        },
        other => panic!("unexpected SUM result {other:?}"),
    }
}

/// F3: partition the leader mid-COPY (FaultControl edge cuts).
/// The client's finish must fail (never success-with-prefix);
/// after healing, the new leader's watcher aborts the orphan and
/// every node converges on zero COPY rows.
#[tokio::test(flavor = "multi_thread")]
async fn raft_copy_partitioned_leader_finish_fails_orphan_aborted() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:00:00\t1\n2026-12-11 10:00:01\t2\n",
        ))
        .await
        .expect("send copy rows");

    // Chunk replicated (open tx pins leader + a follower).
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let leader_blocked = cluster.nodes[leader].st().blocked_before_seq() > 0;
        let follower_blocked = cluster
            .nodes
            .iter()
            .enumerate()
            .any(|(i, n)| i != leader && n.st().blocked_before_seq() > 0);
        if leader_blocked && follower_blocked {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "open COPY never replicated: {}",
            cluster.nodes[leader].diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    cluster.partition(leader);
    // Drive finish concurrently with the majority-side election
    // (minority-partition precedent): a partitioned leader's
    // commit/abort waits are bounded by internal deadlines
    // (bridge write timeout, barrier applied-wait incl. the
    // synchronous abort's re-check against the uncommitted tail)
    // and resolve promptly once heal/step-down truncates that
    // tail. Poll finish while waiting for the new leader, heal,
    // then require an error — never a success-with-prefix.
    let finish_fut = sink.as_mut().finish();
    tokio::pin!(finish_fut);
    let mut finish_res: Option<Result<u64, tokio_postgres::Error>> = None;
    let new_leader = tokio::select! {
        res = &mut finish_fut => {
            finish_res = Some(res);
            cluster
                .wait_leader_excluding(leader, Duration::from_secs(30))
                .await
        }
        nl = cluster.wait_leader_excluding(leader, Duration::from_secs(30)) => nl,
    };
    cluster.heal_all();
    let finish_res = match finish_res {
        Some(r) => r,
        None => tokio::time::timeout(Duration::from_secs(90), &mut finish_fut)
            .await
            .expect("COPY finish against partitioned leader hung even after heal"),
    };
    assert!(
        finish_res.is_err(),
        "partitioned leader must not ack a COPY commit: {finish_res:?}"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if cluster.nodes[new_leader].st().blocked_before_seq() == 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "orphan COPY tx never aborted after heal: {}",
            cluster.nodes[new_leader].diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let new_eng = cluster.nodes[new_leader].eng();
    assert_eq!(count(&new_eng), 0, "partitioned COPY must land zero rows");
    insert_batch(&new_eng, 0, 5).expect("insert after orphan abort");
    for node in &cluster.nodes {
        wait_count(node, 5, Duration::from_secs(25)).await;
    }
    assert_eq!(values(&new_eng), vec![0, 1, 2, 3, 4]);
    assert_no_failed_nodes(&cluster);
    drop(client);
    cluster.stop_all().await;
}

/// F3: a COPY whose commit is quorum-durable while follower apply
/// is paused must still publish in full after the leader is
/// killed and a follower is elected (0-or-full, never prefix).
#[tokio::test(flavor = "multi_thread")]
async fn raft_copy_commit_durable_survives_leader_kill() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_eng = cluster.nodes[leader].eng();
    insert_batch(&leader_eng, 0, 5).expect("seed");
    for node in &cluster.nodes {
        wait_count(node, 5, Duration::from_secs(20)).await;
    }

    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            node.faults.set_apply_paused(true);
        }
    }
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:01:00\t100\n2026-12-11 10:01:01\t101\n\
              2026-12-11 10:01:02\t102\n2026-12-11 10:01:03\t103\n",
        ))
        .await
        .expect("send copy rows");
    let copied = tokio::time::timeout(Duration::from_secs(30), sink.as_mut().finish())
        .await
        .expect("COPY finish hung")
        .expect("COPY commit must ack while followers are apply-paused");
    assert_eq!(copied, 4);
    assert_eq!(count(&leader_eng), 9, "leader applied the full COPY");

    cluster.kill(leader).await;
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(30))
        .await;
    for node in &cluster.nodes {
        node.faults.set_apply_paused(false);
    }
    wait_count(&cluster.nodes[new_leader], 9, Duration::from_secs(30)).await;

    cluster.restart_warm(leader).await;
    for node in &cluster.nodes {
        wait_count(node, 9, Duration::from_secs(30)).await;
    }
    assert_no_failed_nodes(&cluster);
    let new_eng = cluster.nodes[new_leader].eng();
    assert_eq!(
        values(&new_eng),
        vec![0, 1, 2, 3, 4, 100, 101, 102, 103],
        "survivors converge on the full committed COPY, never a prefix"
    );
    drop(client);
    cluster.stop_all().await;
}

/// A4 perf/integration gate: Raft COPY of 400,000 rows with a
/// follower killed beforehand, then snapshot catch-up of that
/// follower after the leader purges its log. Asserts the exact
/// SUM(n) (missing/duplicated rows change it) and prints timings.
///
/// Ignored: run explicitly with
///   cargo test --features server --test raft_cluster -- --ignored raft_copy_400k
#[tokio::test(flavor = "multi_thread")]
#[ignore = "long: 400k-row Raft COPY + snapshot catch-up; run with --ignored"]
async fn raft_copy_400k_rows_follower_snapshot_catchup() {
    use futures::SinkExt;
    const ROWS: i64 = 400_000;
    let mut cluster =
        Cluster::start_with_write_timeout(3, RaftReadMode::ReadIndex, default_secret(), 60_000)
            .await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_eng = cluster.nodes[leader].eng();
    // Scratch table whose inserts advance the log past the
    // snapshot keep-window later (does not pollute `trades`).
    leader_eng
        .execute("CREATE TABLE scratch (ts TIMESTAMP, n LONG)")
        .expect("create scratch");

    let follower = (0..3).find(|&i| i != leader).expect("follower");
    let survivor = (0..3)
        .find(|&i| i != leader && i != follower)
        .expect("survivor");
    cluster.kill(follower).await;

    let pg_addr = start_pg_chunkn(&mut cluster, leader, 50_000).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    let t0 = std::time::Instant::now();
    let mut i: i64 = 0;
    while i < ROWS {
        let end = (i + 8192).min(ROWS);
        let mut payload = String::with_capacity(((end - i) as usize) * 40);
        for n in i..end {
            payload.push_str(&format!(
                "2026-12-11 10:{:02}:{:02}\t{n}\n",
                (n / 60) % 60,
                n % 60
            ));
        }
        sink.as_mut()
            .send(bytes::Bytes::from(payload))
            .await
            .expect("send copy rows");
        i = end;
    }
    let copied = sink.as_mut().finish().await.expect("COPY finish");
    assert_eq!(copied, ROWS as u64);
    let copy_elapsed = t0.elapsed();
    eprintln!("[a4-400k] raft COPY of {ROWS} rows finished in {copy_elapsed:?}");
    wait_count(&cluster.nodes[survivor], ROWS, Duration::from_secs(90)).await;
    let want_sum = ROWS * (ROWS - 1) / 2;
    assert_eq!(sum_n(&leader_eng), want_sum, "leader SUM(n) exact");

    // Advance + snapshot + purge on the leader so the rejoined
    // follower cannot catch up from the log alone.
    let leader_root = cluster.nodes[leader].root.clone();
    let leader_meta_path = leader_root.parent().expect("root parent").join(format!(
        "{}.raft_meta.json",
        leader_root
            .file_name()
            .expect("root name")
            .to_string_lossy()
    ));
    let leader_purged = |path: &PathBuf| -> u64 {
        let Ok(text) = std::fs::read_to_string(path) else {
            return 0;
        };
        let Some(at) = text.find("\"purged\":{") else {
            return 0;
        };
        let tail = &text[at..];
        let Some(iat) = tail.find("\"index\":") else {
            return 0;
        };
        let num: String = tail[iat + 8..]
            .chars()
            .skip_while(|c| *c == ' ')
            .take_while(|c| c.is_ascii_digit())
            .collect();
        num.parse().unwrap_or(0)
    };
    let t1 = std::time::Instant::now();
    let mut scratch_n: i64 = 0;
    for round in 0..10 {
        for _ in 0..40 {
            leader_eng
                .execute(&format!(
                    "INSERT INTO scratch VALUES ('2026-12-11 10:00:00', {scratch_n})"
                ))
                .expect("advance log");
            scratch_n += 1;
        }
        if let Some(rt) = &cluster.nodes[leader].runtime {
            let _ = rt.trigger_snapshot().await;
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            if leader_purged(&leader_meta_path) > 20 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if leader_purged(&leader_meta_path) > 20 {
            break;
        }
        assert!(
            round < 9,
            "leader never purged log entries (purged index={})",
            leader_purged(&leader_meta_path)
        );
    }
    assert!(
        leader_purged(&leader_meta_path) > 20,
        "expected purged log on leader, purged index={}",
        leader_purged(&leader_meta_path)
    );

    cluster.restart_warm(follower).await;
    wait_count(&cluster.nodes[follower], ROWS, Duration::from_secs(90)).await;
    wait_applied(
        &cluster.nodes[follower],
        cluster.nodes[leader].applied(),
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(
        sum_n(&cluster.nodes[follower].eng()),
        want_sum,
        "snapshot-caught-up follower SUM(n) exact"
    );
    assert_no_failed_nodes(&cluster);
    eprintln!(
        "[a4-400k] snapshot catch-up of follower {} done in {:?}; total elapsed {:?}",
        cluster.nodes[follower].id,
        t1.elapsed(),
        t0.elapsed()
    );
    drop(client);
    cluster.stop_all().await;
}

/// Every node restarts from disk after a COPY followed by more writes
/// to the same partition, and after a table name was dropped and used
/// again. Raft re-applies from the last persisted position, over data
/// that may already be newer than the records.
#[tokio::test(flavor = "multi_thread")]
async fn raft_nodes_restart_after_copy_and_recreate() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY trades FROM STDIN")
        .await
        .expect("copy_in");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from_static(
        b"2026-12-11 10:00:00\t1\n2026-12-11 10:00:01\t2\n2026-12-11 10:00:02\t3\n",
    ))
    .await
    .expect("send");
    sink.finish().await.expect("finish");
    let engine = cluster.nodes[leader].eng();
    for sql in [
        "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 4)",
        "CREATE TABLE other (ts TIMESTAMP, n LONG)",
        "INSERT INTO other VALUES ('2026-12-11 09:00:00', 1)",
        "DROP TABLE other",
        "CREATE TABLE other (ts TIMESTAMP, n LONG)",
        "INSERT INTO other VALUES ('2026-12-11 12:00:00', 2)",
    ] {
        engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    drop(engine);
    drop(client);
    cluster.nodes[leader]
        .pg
        .take()
        .expect("pg")
        .shutdown()
        .await;
    for node in &cluster.nodes {
        wait_count(node, 4, Duration::from_secs(20)).await;
    }
    for i in 0..3 {
        cluster.restart_cold(i).await;
        wait_count(&cluster.nodes[i], 4, Duration::from_secs(30)).await;
    }
    cluster.wait_leader(Duration::from_secs(30)).await;
    for node in &cluster.nodes {
        wait_count(node, 4, Duration::from_secs(20)).await;
    }
    assert_no_failed_nodes(&cluster);
    assert_byte_identical(&cluster).await;
}

/// The persisted applied position is written lazily, so after a crash a
/// node may re-apply a COPY over data that later writes already extended.
#[tokio::test(flavor = "multi_thread")]
async fn raft_node_reapplies_copy_over_newer_data() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY trades FROM STDIN")
        .await
        .expect("copy_in");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from_static(
        b"2026-12-11 10:00:00\t1\n2026-12-11 10:00:01\t2\n2026-12-11 10:00:02\t3\n",
    ))
    .await
    .expect("send");
    sink.finish().await.expect("finish");
    cluster.nodes[leader]
        .eng()
        .execute("INSERT INTO trades VALUES ('2026-12-11 11:00:00', 4)")
        .expect("insert");
    drop(client);
    cluster.nodes[leader]
        .pg
        .take()
        .expect("pg")
        .shutdown()
        .await;
    for node in &cluster.nodes {
        wait_count(node, 4, Duration::from_secs(20)).await;
    }
    let follower = (leader + 1) % 3;
    cluster.kill(follower).await;
    let path = cluster.nodes[follower].root.join(".repl_state");
    cluster.nodes[follower].engine = None;
    cluster.nodes[follower].state = None;
    tokio::time::sleep(Duration::from_millis(200)).await;
    if let Ok(text) = std::fs::read_to_string(&path) {
        let rewound: Vec<&str> = text
            .lines()
            // Strip the stale CRC trailer; a fresh one is
            // recomputed over the rewound body below.
            .filter(|l| !l.starts_with("crc="))
            .map(|l| {
                if l.starts_with("applied_seq=") {
                    "applied_seq=0"
                } else if l.starts_with("synced_seq=") {
                    // As after a crash before anything was checkpointed.
                    "synced_seq=0"
                } else {
                    l
                }
            })
            .collect();
        let body = rewound.join("\n") + "\n";
        let sealed = format!(
            "{body}crc={:08x}\n",
            esuyo_tsdb::repl::log::crc32c(body.as_bytes())
        );
        std::fs::write(&path, sealed).expect("rewind");
    }
    let root = cluster.nodes[follower].root.clone();
    let id = cluster.nodes[follower].id;
    let (engine, state) = make_engine(&root, id);
    cluster.nodes[follower].engine = Some(engine);
    cluster.nodes[follower].state = Some(state);
    cluster.restart_warm(follower).await;
    wait_count(&cluster.nodes[follower], 4, Duration::from_secs(30)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_no_failed_nodes(&cluster);
    assert_byte_identical(&cluster).await;
}

// ---------------------------------------------------------------------
// Task 7: DELETE in Raft mode
// ---------------------------------------------------------------------

/// The DELETE pause hook is process-global and keyed by table name;
/// serialise these tests so one test's arm is never consumed by a
/// concurrent DELETE from another (the suite runs tests in parallel).
static RAFT_DELETE_TEST_LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> =
    std::sync::OnceLock::new();

async fn raft_delete_lock() -> tokio::sync::MutexGuard<'static, ()> {
    RAFT_DELETE_TEST_LOCK
        .get_or_init(|| tokio::sync::Mutex::new(()))
        .lock()
        .await
}

/// Run a DELETE on whoever is leader now, retrying the routine
/// not-leader races. Returns the command-tag row count.
async fn delete_on_leader(cluster: &Cluster, sql: &str) -> u64 {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx].eng().execute(sql) {
                Ok(QueryResult::Command { tag, rows_affected }) => {
                    assert_eq!(tag, "DELETE", "unexpected command tag {tag:?}");
                    return rows_affected;
                }
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                other => panic!("DELETE {sql:?} on leader: {other:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE {sql:?} never acked: {}",
            cluster_diag(cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// CREATE the CLUSTER BY variant of `trades` on the current leader.
async fn create_clustered_trades_on_leader(cluster: &Cluster) -> usize {
    let deadline = std::time::Instant::now() + Duration::from_secs(25);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx]
                .eng()
                .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)")
            {
                Ok(_) => return idx,
                Err(Error::TableExists(_)) => return idx,
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                Err(e) => panic!("create clustered trades: {e:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "clustered trades never created"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn insert_clustered_sql(date: &str, start: i64, count: usize) -> String {
    let mut values = String::new();
    for i in 0..count {
        let n = start + i as i64;
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('{date} 10:{:02}:{:02}', 'S{}', {})",
            (n / 60) % 60,
            n % 60,
            n % 2,
            n
        ));
    }
    format!("INSERT INTO trades VALUES {values}")
}

async fn insert_clustered_on_leader(cluster: &Cluster, date: &str, start: i64, count: usize) {
    let sql = insert_clustered_sql(date, start, count);
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx].eng().execute(&sql) {
                Ok(_) => return,
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                Err(e) => panic!("insert clustered: {e:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "clustered insert never acked: {}",
            cluster_diag(cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// On-disk bytes that define a clustered partition's physical layout:
/// live-generation column files (row ORDER), the `.parted` offsets and
/// the `.layout` descriptor. Tombstone files (`.deleted`/`.del-*`) are
/// excluded — they are node-local bookkeeping whose GC is best-effort
/// and whose effect is checked via the surviving row values. Two nodes
/// applying the same log must produce identical bytes here (design
/// §8.4.3, option O1).
fn clustered_layout_bytes(node_root: &Path, table: &str, date: &str) -> BTreeMap<String, Vec<u8>> {
    // On-disk partition dirs use the dot form (`2026.12.11`), while
    // the SQL dates in these tests use dashes.
    let prefix = format!("{}/{table}/", date.replace('-', "."));
    state_digest(node_root)
        .into_iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .filter(|(k, _)| {
            let name = k.rsplit('/').next().unwrap_or("");
            // `.manifest` excluded (#397 Step 1b): node-local
            // certification mark (lsn sampled per node), like `.attrs`.
            !name.ends_with(".attrs") && !name.starts_with(".del") && name != ".manifest"
        })
        .collect()
}

/// Assert every node's clustered partition for `date` has an identical
/// layout descriptor AND identical physical row order.
fn assert_clustered_layout_equal(cluster: &Cluster, table: &str, date: &str) {
    let first = clustered_layout_bytes(&cluster.nodes[0].root, table, date);
    assert!(
        !first.is_empty(),
        "no clustered layout files for {date}/{table}; root={:?} all_keys={:?}",
        cluster.nodes[0].root,
        state_digest(&cluster.nodes[0].root)
            .keys()
            .collect::<Vec<_>>()
    );
    for node in &cluster.nodes[1..] {
        let other = clustered_layout_bytes(&node.root, table, date);
        assert_eq!(
            first, other,
            "node {} layout differs for {date}/{table}",
            node.id
        );
    }
}

/// Run a DDL/INSERT statement on whoever is leader, retrying the usual
/// not-leader / outcome-unknown races. Unlike `delete_on_leader` this
/// does not interpret the command tag.
async fn sql_on_leader(cluster: &Cluster, sql: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx].eng().execute(sql) {
                Ok(_) => return,
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                Err(e) => panic!("{sql:?} on leader: {e:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{sql:?} never acked: {}",
            cluster_diag(cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// INSERT arbitrary `(symbol, n)` rows into one clustered date, so a
/// test can vary the symbol dictionary across dates and late rows.
fn insert_clustered_syms_sql(date: &str, rows: &[(&str, i64)]) -> String {
    let values: Vec<String> = rows
        .iter()
        .enumerate()
        .map(|(i, (sym, n))| {
            format!(
                "('{date} 10:{:02}:{:02}', '{}', {})",
                (i / 60) % 60,
                i % 60,
                sym,
                n
            )
        })
        .collect();
    format!("INSERT INTO trades VALUES {}", values.join(", "))
}

/// Wait for every node to apply at least `leader`'s current watermark.
async fn wait_all_applied(cluster: &Cluster) {
    let leader = cluster.leader_idx().expect("a leader");
    let applied = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, applied, Duration::from_secs(25)).await;
    }
    // SealPartition records schedule a background build when applied;
    // wait for the short publish before assertions inspect generations.
    // Settled (no timeout escape): a build slower than an arbitrary
    // deadline must not leak an unsettled generation into assertions.
    for node in &cluster.nodes {
        esuyo_tsdb::bg_seal::wait_all_settled(&node.root);
    }
}

/// Wait until every node has applied at least the leader's watermark,
/// then assert the same count AND the same exact row set on all of
/// them. A DELETE may remove a non-prefix set (e.g. `n % 2 = 0`), so
/// the surviving values are compared across nodes, not to a prefix.
async fn assert_delete_converged(cluster: &Cluster, want_count: usize) {
    let leader = cluster.leader_idx().expect("a leader");
    let leader_applied = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(25)).await;
    }
    for node in &cluster.nodes {
        wait_count(node, want_count as i64, Duration::from_secs(25)).await;
        assert_eq!(count(&node.eng()), want_count as i64, "node {}", node.id);
    }
    let expected = values(&cluster.nodes[0].eng());
    assert_eq!(expected.len(), want_count, "first node row count");
    for node in &cluster.nodes[1..] {
        assert_eq!(values(&node.eng()), expected, "node {} values", node.id);
    }
    assert_no_failed_nodes(cluster);
}

/// DELETE proposed through Raft, applied on every node, byte-identical
/// state machines afterwards (task 7 core requirement).
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_all_nodes_equal() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let _ = cluster.create_trades_on_leader().await;
    for batch in 0..4 {
        cluster.insert_batch_on_leader(batch * 10, 10).await;
    }
    let leader_applied = cluster.nodes[cluster.leader_idx().unwrap()].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(20)).await;
    }

    let deleted = delete_on_leader(&cluster, "DELETE FROM trades WHERE n >= 20").await;
    assert_eq!(deleted, 20, "DELETE n >= 20 must remove 20 rows");
    assert_delete_converged(&cluster, 20).await;
    assert_byte_identical(&cluster).await;

    // Re-application: a DELETE that matched nothing is a no-op, and a
    // second DELETE catches rows inserted after the first's snapshot.
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n >= 0").await,
        20
    );
    assert_delete_converged(&cluster, 0).await;
    // Rows inserted after the DELETE's snapshot survive (§2.2) and a
    // later DELETE catches them.
    cluster.insert_batch_on_leader(100, 3).await;
    let leader = cluster.leader_idx().unwrap();
    let leader_applied = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(20)).await;
        assert_eq!(values(&node.eng()), vec![100, 101, 102], "node {}", node.id);
    }
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// `DELETE ... RETURNING` through the Raft pipeline: the leader returns
/// exactly the rows its `DeleteCommit` removes (expressions and aliases
/// included), and every follower converges to the same live set.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_returning_matches_committed_rows() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let _ = cluster.create_trades_on_leader().await;
    for batch in 0..4 {
        cluster.insert_batch_on_leader(batch * 10, 10).await;
    }
    let seeded = cluster.nodes[cluster.leader_idx().unwrap()].applied();
    for node in &cluster.nodes {
        wait_applied(node, seeded, Duration::from_secs(20)).await;
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let rs = loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx]
                .eng()
                .execute("DELETE FROM trades WHERE n >= 20 RETURNING n, n * 2 AS dbl")
            {
                Ok(QueryResult::Rows(rs)) => break rs,
                Err(Error::NotLeader(_)) => {}
                other => panic!("DELETE RETURNING on leader: {other:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no leader for DELETE RETURNING"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(rs.column_names, vec!["n", "dbl"]);
    assert_eq!(rs.rows().len(), 20, "RETURNING rows = rows committed");
    // Every returned row is one that was removed: 20..39, doubled.
    let mut got: Vec<i64> = rs
        .rows()
        .iter()
        .map(|r| match r[0] {
            Value::Long(n) => n,
            ref other => panic!("expected long, got {other:?}"),
        })
        .collect();
    got.sort_unstable();
    assert_eq!(got, (20..40).collect::<Vec<_>>());

    assert_delete_converged(&cluster, 20).await;
    cluster.stop_all().await;
}

/// The tombstone is a durable file in the partition root: cold
/// restarting every node in turn must not resurrect deleted rows.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_survives_cold_restart_of_each_node() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let _ = cluster.create_trades_on_leader().await;
    for batch in 0..4 {
        cluster.insert_batch_on_leader(batch * 10, 10).await;
    }
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n < 30").await,
        30
    );
    assert_delete_converged(&cluster, 10).await;

    for idx in 0..3 {
        // Persist the applied watermark so the restarted SM does not
        // re-apply the committed tail against a fresh reader cache.
        cluster.nodes[idx]
            .st()
            .persist_state()
            .expect("persist state");
        cluster.restart_cold(idx).await;
        cluster.wait_leader(Duration::from_secs(20)).await;
        assert_delete_converged(&cluster, 10).await;
    }
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

/// The committed DELETE must be visible on a newly elected leader and
/// on the deposed leader when it rejoins.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_survives_leader_change() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    for batch in 0..4 {
        cluster.insert_batch_on_leader(batch * 10, 10).await;
    }
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n % 2 = 0").await,
        20
    );
    assert_delete_converged(&cluster, 20).await;

    cluster.kill(leader).await;
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    let want: Vec<i64> = (0..40).filter(|n| n % 2 == 1).collect();
    assert_eq!(values(&cluster.nodes[new_leader].eng()), want);
    // The deposed leader rejoins before the next DELETE so the whole
    // cluster can be checked for equality after it commits.
    cluster.restart_warm(leader).await;
    cluster.wait_leader(Duration::from_secs(25)).await;
    // A fresh DELETE proposed to the (possibly re-elected) leader also
    // works: the committed DELETE survives the leadership change.
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n = 1").await,
        1
    );
    assert_delete_converged(&cluster, 19).await;

    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// A follower that was offline while the DELETE committed catches up
/// through the Raft log and ends with the exact same row set.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_with_node_offline_during_commit() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    for batch in 0..4 {
        cluster.insert_batch_on_leader(batch * 10, 10).await;
    }
    let offline = (0..3).find(|&i| i != leader).expect("a follower");
    cluster.kill(offline).await;

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n >= 10").await,
        30
    );
    cluster.restart_cold(offline).await;
    cluster.wait_leader(Duration::from_secs(20)).await;
    assert_delete_converged(&cluster, 10).await;
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

/// Assert every node has sealed (CURRENT flip + `.layout` descriptor)
/// the partition for `date`.
fn assert_partition_sealed_everywhere(cluster: &Cluster, table: &str, date: &str) {
    let dotted = date.replace('-', ".");
    for node in &cluster.nodes {
        let root = node.root.join(&dotted).join(table);
        assert!(
            root.join("CURRENT").is_file(),
            "node {} partition {date}/{table} has no CURRENT (not sealed); root={root:?}",
            node.id
        );
        assert!(
            root.join(".layout").is_file(),
            "node {} partition {date}/{table} has no .layout descriptor; root={root:?}",
            node.id
        );
    }
}

fn text_column_values(engine: &Engine, sql: &str) -> Vec<String> {
    match engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("query {sql:?}: {e}"))
    {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .filter_map(|r| match r.first() {
                Some(Value::Text(s)) => Some(s.clone()),
                _ => None,
            })
            .collect(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

/// Catalogue queries must NEVER intern into the node's real symbol
/// dictionary (logged-seal review, problem 1): a follower whose
/// `pg_catalog` reads interned `name`/`relname` early would assign
/// later data symbols different ids than the leader, sealing rows in
/// a different physical order and fencing the DELETE. The dictionaries
/// (and therefore the sealed layouts) must stay identical, and the
/// DELETE must converge.
#[tokio::test(flavor = "multi_thread")]
async fn raft_catalog_query_on_follower_does_not_diverge_layout_or_delete() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    wait_all_applied(&cluster).await;

    // Query the catalogs on ONE follower only. `name` (a pg_type
    // typname) and `relname` (a pg_attribute attname) are exactly the
    // strings later inserted as DATA below.
    let leader = cluster.leader_idx().expect("a leader");
    let follower = (0..cluster.nodes.len())
        .find(|&i| i != leader)
        .expect("a follower");
    let follower_eng = cluster.nodes[follower].eng();
    assert_eq!(
        text_column_values(
            &follower_eng,
            "SELECT typname FROM pg_type WHERE typname = 'name'"
        ),
        vec!["name".to_string()]
    );
    let attnames = text_column_values(
        &follower_eng,
        "SELECT attname FROM pg_attribute WHERE attname = 'relname'",
    );
    assert!(
        !attnames.is_empty() && attnames.iter().all(|v| v == "relname"),
        "unexpected pg_attribute attnames: {attnames:?}"
    );
    assert_eq!(
        text_column_values(
            &follower_eng,
            "SELECT relname FROM pg_class WHERE relname = 'trades'"
        ),
        vec!["trades".to_string()]
    );

    // Data rows whose symbols collide with catalog strings, inserted
    // AFTER the pollution attempt, on the leader. Interning order on
    // the leader is ZZZ, name, AAA, relname; a polluted follower would
    // place `name`/`relname` BEFORE ZZZ/AAA and seal in a different
    // physical order.
    sql_on_leader(
        &cluster,
        "INSERT INTO trades VALUES \
         ('2026-12-11 11:00:00', 'ZZZ', 100), \
         ('2026-12-11 11:00:01', 'name', 101), \
         ('2026-12-11 11:00:02', 'AAA', 102), \
         ('2026-12-11 11:00:03', 'relname', 103), \
         ('2026-12-11 11:00:04', 'ZZZ', 104), \
         ('2026-12-11 11:00:05', 'name', 105)",
    )
    .await;
    // Date roll: seals 2026-12-11 (by symbol id) on every node.
    sql_on_leader(
        &cluster,
        "INSERT INTO trades VALUES \
         ('2026-12-12 10:00:00', 'name', 200), \
         ('2026-12-12 10:00:01', 'AAA', 201), \
         ('2026-12-12 10:00:02', 'relname', 202)",
    )
    .await;
    wait_all_applied(&cluster).await;

    // The symbol dictionaries themselves must be byte-identical: the
    // catalog reads left no trace in the follower's dictionary.
    let syms: Vec<Vec<u8>> = cluster
        .nodes
        .iter()
        .map(|n| std::fs::read(n.root.join("sym")).expect("sym file"))
        .collect();
    assert!(
        syms.windows(2).all(|w| w[0] == w[1]),
        "node symbol dictionaries diverged after a follower-only catalog query: {syms:?}"
    );
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    // 'name' rows: 2 on day 1 + 1 on day 2.
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'name'").await,
        3
    );
    assert_delete_converged(&cluster, 6).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// A single INSERT statement spanning two dates creates the older
/// partition AND rolls the date in the same batch: the older day must
/// still be sealed (via the log) before DELETE runs.
#[tokio::test(flavor = "multi_thread")]
async fn raft_multidate_single_insert_seals_older_day_then_delete() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    sql_on_leader(
        &cluster,
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:00', 'S1', 1), ('2026-12-11 10:00:01', 'S2', 2), \
         ('2026-12-12 10:00:00', 'S1', 3), ('2026-12-12 10:00:01', 'S3', 4)",
    )
    .await;
    wait_all_applied(&cluster).await;
    assert_partition_sealed_everywhere(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        2
    );
    assert_delete_converged(&cluster, 2).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Days since 1970-01-01 for a civil date (Howard Hinnant's algorithm).
fn days_from_civil_raft(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn epoch_ns_at_10am(y: i64, mo: i64, d: i64) -> i64 {
    (days_from_civil_raft(y, mo, d) * 86_400 + 10 * 3_600) * 1_000_000_000
}

/// The server fast-INSERT path (prepared template via
/// `try_fast_insert`) spanning two dates in one execute must seal the
/// older day like every other append path.
#[tokio::test(flavor = "multi_thread")]
async fn raft_multidate_fast_insert_seals_older_day_then_delete() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    let params = vec![
        Value::Timestamp(epoch_ns_at_10am(2026, 12, 11)),
        Value::Text("S1".to_string()),
        Value::Long(1),
        Value::Timestamp(epoch_ns_at_10am(2026, 12, 12)),
        Value::Text("S2".to_string()),
        Value::Long(2),
    ];
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx].eng().execute_params(
                "INSERT INTO trades VALUES ($1, $2, $3), ($4, $5, $6)",
                &params,
            ) {
                Ok(_) => break,
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                Err(e) => panic!("fast insert: {e:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "fast insert never acked: {}",
            cluster_diag(&cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    wait_all_applied(&cluster).await;
    assert_partition_sealed_everywhere(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        1
    );
    assert_delete_converged(&cluster, 1).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

// --- Minimal raw pgwire helpers (extended protocol) for the pipelined
// executemany test below; mirrors tests/pg_protocol.rs.
fn rawpg_frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 5);
    out.push(kind);
    out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn rawpg_cstr(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

async fn rawpg_read_msg(stream: &mut tokio::net::TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    match tokio::time::timeout(Duration::from_secs(30), stream.read_exact(&mut header)).await {
        Ok(Ok(_)) => {}
        _ => return None,
    }
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    if !(4..=64 * 1024 * 1024).contains(&len) {
        return None;
    }
    let mut payload = vec![0u8; (len - 4) as usize];
    match tokio::time::timeout(Duration::from_secs(30), stream.read_exact(&mut payload)).await {
        Ok(Ok(_)) => Some((header[0], payload)),
        _ => None,
    }
}

async fn rawpg_read_until_ready(stream: &mut tokio::net::TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut msgs = Vec::new();
    loop {
        match rawpg_read_msg(stream).await {
            Some((kind, payload)) => {
                let done = kind == b'Z';
                msgs.push((kind, payload));
                if done {
                    return msgs;
                }
            }
            None => panic!("connection closed before ReadyForQuery; got {msgs:?}"),
        }
    }
}

/// The extended-protocol pipelined executemany batch
/// (`try_execute_insert_many` coalescing) spanning two dates must seal
/// the older day created by the same batch.
#[tokio::test(flavor = "multi_thread")]
async fn raft_multidate_executemany_batch_seals_older_day_then_delete() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    cluster.start_pg(leader).await;
    let pg_addr = cluster.nodes[leader].pg_addr.expect("pg addr");

    let mut stream = tokio::net::TcpStream::connect(pg_addr)
        .await
        .expect("raw connect leader pg");
    let mut startup = Vec::new();
    let mut body = Vec::new();
    body.extend_from_slice(&196_608i32.to_be_bytes());
    body.extend_from_slice(&rawpg_cstr("user"));
    body.extend_from_slice(&rawpg_cstr("esuyo"));
    body.extend_from_slice(&rawpg_cstr("database"));
    body.extend_from_slice(&rawpg_cstr("esuyo"));
    body.push(0);
    startup.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    startup.extend_from_slice(&body);
    stream.write_all(&startup).await.expect("write startup");
    let _ = rawpg_read_until_ready(&mut stream).await;

    // Parse INSERT INTO trades VALUES ($1,$2,$3) with text params.
    let sql = "INSERT INTO trades VALUES ($1, $2, $3)";
    let mut payload = rawpg_cstr("insx");
    payload.extend_from_slice(&rawpg_cstr(sql));
    payload.extend_from_slice(&3i16.to_be_bytes());
    for oid in [1114u32, 1043, 20] {
        payload.extend_from_slice(&oid.to_be_bytes());
    }
    let mut wire = rawpg_frame(b'P', &payload);
    wire.extend_from_slice(&rawpg_frame(b'S', &[]));
    stream.write_all(&wire).await.expect("parse");
    let _ = rawpg_read_until_ready(&mut stream).await;

    let bind_execute = |ts: &str, sym: &str, n: &str| -> Vec<u8> {
        let params: Vec<Option<Vec<u8>>> = vec![
            Some(ts.as_bytes().to_vec()),
            Some(sym.as_bytes().to_vec()),
            Some(n.as_bytes().to_vec()),
        ];
        let mut p = rawpg_cstr("");
        p.extend_from_slice(&rawpg_cstr("insx"));
        p.extend_from_slice(&1i16.to_be_bytes());
        p.extend_from_slice(&0i16.to_be_bytes());
        p.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for param in &params {
            match param {
                None => p.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    p.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    p.extend_from_slice(bytes);
                }
            }
        }
        p.extend_from_slice(&0i16.to_be_bytes());
        let mut w = rawpg_frame(b'B', &p);
        let mut e = rawpg_cstr("");
        e.extend_from_slice(&0i32.to_be_bytes());
        w.extend_from_slice(&rawpg_frame(b'E', &e));
        w
    };

    // One pipelined batch (single Sync) spanning both dates: the
    // server coalesces it into ONE append_partitioned call.
    let mut wire = Vec::new();
    wire.extend_from_slice(&bind_execute("2026-12-11 10:00:00", "S1", "1"));
    wire.extend_from_slice(&bind_execute("2026-12-11 10:00:01", "S2", "2"));
    wire.extend_from_slice(&bind_execute("2026-12-12 10:00:00", "S1", "3"));
    wire.extend_from_slice(&bind_execute("2026-12-12 10:00:01", "S2", "4"));
    wire.extend_from_slice(&rawpg_frame(b'S', &[]));
    stream.write_all(&wire).await.expect("pipeline");
    let msgs = rawpg_read_until_ready(&mut stream).await;
    let errors = msgs.iter().filter(|(k, _)| *k == b'E').count();
    let completes = msgs.iter().filter(|(k, _)| *k == b'C').count();
    assert_eq!(errors, 0, "executemany errors: {msgs:?}");
    assert_eq!(completes, 4, "expected 4 CommandCompletes: {msgs:?}");
    drop(stream);

    wait_all_applied(&cluster).await;
    assert_partition_sealed_everywhere(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        2
    );
    assert_delete_converged(&cluster, 2).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// A replicated COPY whose rows span two NEW dates must seal the older
/// day once the transaction commits (the COPY itself created it).
#[tokio::test(flavor = "multi_thread")]
async fn raft_multidate_copy_seals_older_day_then_delete() {
    use futures::SinkExt;
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");

    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    let payload = "2026-12-11 10:00:00\tS1\t1\n\
                   2026-12-11 10:00:01\tS2\t2\n\
                   2026-12-12 10:00:00\tS1\t3\n\
                   2026-12-12 10:00:01\tS2\t4\n";
    sink.as_mut()
        .send(bytes::Bytes::from(payload))
        .await
        .expect("send copy rows");
    assert_eq!(sink.as_mut().finish().await.expect("copy finish"), 4);
    drop(client);

    wait_all_applied(&cluster).await;
    assert_partition_sealed_everywhere(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S2'").await,
        2
    );
    assert_delete_converged(&cluster, 2).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// A replicated COPY that rolls the date against a pre-existing older
/// partition seals the older day (land-time preflight, before the
/// transaction begins) exactly like an INSERT would.
#[tokio::test(flavor = "multi_thread")]
async fn raft_copy_date_roll_seals_older_day_then_delete() {
    use futures::SinkExt;
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    // Day 1 exists via INSERT (unsealed: no roll yet).
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 4).await;
    wait_all_applied(&cluster).await;

    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    let payload = "2026-12-12 10:00:00\tS1\t100\n2026-12-12 10:00:01\tS2\t101\n";
    sink.as_mut()
        .send(bytes::Bytes::from(payload))
        .await
        .expect("send copy rows");
    assert_eq!(sink.as_mut().finish().await.expect("copy finish"), 2);
    drop(client);

    wait_all_applied(&cluster).await;
    assert_partition_sealed_everywhere(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    // 'S1' rows: two from the day-1 INSERT (`insert_clustered_sql`
    // cycles symbols S0/S1), one from the day-2 COPY.
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        3
    );
    assert_delete_converged(&cluster, 3).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Core O1 proof (design §8.4.3): the leader logs the date-roll seal,
/// every node applies it at the same log position, so the two nodes'
/// layout descriptors AND physical row order are identical. DELETE on
/// that clustered table then converges, as do SEAL and DELETE again.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_layouts_identical_then_seal_then_delete() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    // D1 body is sealed by the first append to D2 (a logged event).
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    insert_clustered_on_leader(&cluster, "2026-12-12", 100, 8).await;
    wait_all_applied(&cluster).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-12");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        8
    );
    assert_delete_converged(&cluster, 8).await;
    assert_byte_identical(&cluster).await;

    sql_on_leader(&cluster, "SEAL TABLE trades").await;
    wait_all_applied(&cluster).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-12");
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n >= 0").await,
        8
    );
    assert_delete_converged(&cluster, 0).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Restart of every node at the points around a date-roll seal: after
/// the older write (before the seal is triggered) and immediately
/// after the newer write (which triggers + logs the seal). The seal is
/// a log record, so a restart between a write and the seal it triggers
/// cannot lose it; layouts stay identical and the DELETE converges.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_survives_restart_around_seal() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    wait_all_applied(&cluster).await;

    // Before the trigger: cold-restart each node in turn.
    for idx in 0..3 {
        cluster.nodes[idx].st().persist_state().expect("persist");
        cluster.restart_cold(idx).await;
        cluster.wait_leader(Duration::from_secs(25)).await;
        wait_all_applied(&cluster).await;
        assert_delete_converged(&cluster, 8).await;
    }
    // This append triggers and logs the seal of D1.
    insert_clustered_on_leader(&cluster, "2026-12-12", 100, 8).await;
    // Immediately after the trigger: kill a follower that may not have
    // applied the seal yet; replay from its WAL must re-derive it.
    cluster.nodes[1].st().persist_state().expect("persist");
    cluster.restart_cold(1).await;
    cluster.wait_leader(Duration::from_secs(25)).await;
    wait_all_applied(&cluster).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        8
    );
    assert_delete_converged(&cluster, 8).await;
    assert_byte_identical(&cluster).await;
    // Restart every node after the DELETE: tombstones are durable.
    for idx in 0..3 {
        cluster.nodes[idx].st().persist_state().expect("persist");
        cluster.restart_cold(idx).await;
        cluster.wait_leader(Duration::from_secs(25)).await;
        wait_all_applied(&cluster).await;
        assert_delete_converged(&cluster, 8).await;
    }
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// A follower that was offline while the seal was logged and the
/// DELETE committed catches up and ends with the exact same layout and
/// row set (no resync needed).
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_offline_node_catches_up() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    insert_clustered_on_leader(&cluster, "2026-12-12", 100, 8).await;
    let offline = (0..3).find(|&i| i != leader).expect("a follower");
    cluster.kill(offline).await;

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        8
    );
    cluster.restart_cold(offline).await;
    cluster.wait_leader(Duration::from_secs(25)).await;
    wait_all_applied(&cluster).await;
    assert_delete_converged(&cluster, 8).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// After a leader change the new leader must resume sealing (an older
/// partition must not stay unsorted for ever): the term change resets
/// its date-roll view, so the next insert logs a seal. The committed
/// DELETE is visible on the deposed leader when it rejoins.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_survives_leader_change_and_reseals() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    insert_clustered_on_leader(&cluster, "2026-12-12", 100, 8).await;
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        8
    );
    assert_delete_converged(&cluster, 8).await;

    cluster.kill(leader).await;
    cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    cluster.restart_warm(leader).await;
    cluster.wait_leader(Duration::from_secs(25)).await;
    wait_all_applied(&cluster).await;
    // New leader, new term: D2 was never sealed, the next date roll
    // must seal it and every node must land on the same layout.
    insert_clustered_on_leader(&cluster, "2026-12-13", 200, 4).await;
    wait_all_applied(&cluster).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-12");
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        2
    );
    assert_delete_converged(&cluster, 10).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Late rows arriving in an older day (after that day was sealed) carry
/// new symbol-dictionary entries. They append to the live tail and all
/// nodes apply them in log order, so symbol ids, row order and the
/// layout descriptor stay identical; DELETE by symbol converges.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_late_rows_and_symbol_dictionary() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    sql_on_leader(
        &cluster,
        &insert_clustered_syms_sql("2026-12-11", &[("A", 0), ("B", 1), ("A", 2), ("B", 3)]),
    )
    .await;
    sql_on_leader(
        &cluster,
        &insert_clustered_syms_sql(
            "2026-12-12",
            &[("A", 100), ("B", 101), ("A", 102), ("B", 103)],
        ),
    )
    .await; // seals D1
            // Late rows into the sealed older day, with NEW symbols C and D.
    sql_on_leader(
        &cluster,
        &insert_clustered_syms_sql("2026-12-11", &[("C", 50), ("D", 51)]),
    )
    .await;
    wait_all_applied(&cluster).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'B'").await,
        4
    );
    assert_delete_converged(&cluster, 6).await;
    sql_on_leader(&cluster, "SEAL TABLE trades").await;
    wait_all_applied(&cluster).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'C'").await,
        1
    );
    assert_delete_converged(&cluster, 5).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// An in-flight DELETE holds its partitions (§12): a concurrent date
/// roll must not seal that partition under the scan. The layout stays
/// unchanged, the DELETE commits the snapshot rows on every node, and
/// a following SEAL + DELETE still converge.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_in_flight_delete_holds_partition() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    insert_clustered_on_leader(&cluster, "2026-12-12", 100, 8).await;
    let leader = cluster.leader_idx().expect("a leader");
    let leader_engine = Arc::clone(&cluster.nodes[leader].eng());

    arm_delete_pause_for("trades");
    let eng = Arc::clone(&leader_engine);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = eng
            .execute("DELETE FROM trades WHERE sym = 'S1'")
            .map_err(|e| e.to_string());
        let _ = tx.send(res);
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE never reached pause"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Date roll while the DELETE holds D2: the seal is skipped, not
    // forced under the scan.
    insert_clustered_on_leader(&cluster, "2026-12-13", 200, 4).await;
    release_delete_pause();
    match rx
        .recv_timeout(Duration::from_secs(30))
        .expect("delete thread result")
        .expect("DELETE after concurrent insert")
    {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            assert_eq!(rows_affected, 8, "only snapshot rows counted");
        }
        other => panic!("unexpected DELETE result {other:?}"),
    }
    wait_all_applied(&cluster).await;
    assert_delete_converged(&cluster, 12).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-12");
    assert_byte_identical(&cluster).await;
    sql_on_leader(&cluster, "SEAL TABLE trades").await;
    wait_all_applied(&cluster).await;
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        2
    );
    assert_delete_converged(&cluster, 10).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Purged Raft log index (0 when no snapshot has purged yet), read
/// from the leader's persisted raft metadata. Mirrors the proven
/// `snapshot_catch_up_after_purge` helper.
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

/// A follower bootstrapped from a leader snapshot (its log was purged
/// while it was down) still converges: the installed tree carries the
/// leader's exact sealed layout and published tombstones.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_snapshot_bootstrapped_follower() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    insert_clustered_on_leader(&cluster, "2026-12-12", 100, 8).await;
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        8
    );
    assert_delete_converged(&cluster, 8).await;

    let follower = (0..3).find(|&i| i != leader).expect("a follower");
    cluster.kill(follower).await;
    let leader_root = cluster.nodes[leader].root.clone();
    let leader_engine = cluster.nodes[leader].eng();
    let mut next: i64 = 1000;
    for round in 0..12 {
        for _ in 0..40 {
            let sql = format!(
                "INSERT INTO trades VALUES ('2026-12-12 11:{:02}:{:02}', 'Z', {})",
                (next / 60) % 60,
                next % 60,
                next
            );
            leader_engine.execute(&sql).expect("advance log");
            next += 1;
        }
        if let Some(rt) = &cluster.nodes[leader].runtime {
            let _ = rt.trigger_snapshot().await;
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            if raft_purged_index(&leader_root) > 40 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if raft_purged_index(&leader_root) > 40 {
            break;
        }
        assert!(round < 11, "leader never purged the log");
    }
    assert!(
        raft_purged_index(&leader_root) > 40,
        "expected a purged snapshot on the leader"
    );
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'Z'").await,
        (next - 1000) as u64
    );
    cluster.restart_warm(follower).await;
    wait_count(&cluster.nodes[follower], 8, Duration::from_secs(30)).await;
    wait_all_applied(&cluster).await;
    assert_delete_converged(&cluster, 8).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    // SEAL + DELETE again on a snapshot-bootstrapped layout.
    sql_on_leader(&cluster, "SEAL TABLE trades").await;
    wait_all_applied(&cluster).await;
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n >= 0").await,
        8
    );
    assert_delete_converged(&cluster, 0).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// A clustered-table COPY committed while a DELETE scan is paused lands
/// beyond the snapshot and survives on every node; the DELETE commits
/// the pre-COPY rows against an identical layout everywhere.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_copy_racing_scan_survives() {
    use futures::SinkExt;
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    let leader_eng = Arc::clone(&cluster.nodes[leader].eng());
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");

    arm_delete_pause_for("trades");
    let eng = Arc::clone(&leader_eng);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = eng
            .execute("DELETE FROM trades WHERE n >= 5")
            .map_err(|e| e.to_string());
        let _ = tx.send(res);
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE never reached pause"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    let payload = "2026-12-11 10:01:40\tS0\t100\n2026-12-11 10:01:41\tS1\t101\n";
    sink.as_mut()
        .send(bytes::Bytes::from(payload))
        .await
        .expect("send copy rows");
    assert_eq!(sink.as_mut().finish().await.expect("copy finish"), 2);
    release_delete_pause();
    match rx
        .recv_timeout(Duration::from_secs(30))
        .expect("delete thread result")
        .expect("DELETE after concurrent COPY")
    {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            // n = 5, 6, 7 of the eight pre-COPY rows.
            assert_eq!(rows_affected, 3);
        }
        other => panic!("unexpected DELETE result {other:?}"),
    }
    wait_all_applied(&cluster).await;
    // 8 - 3 = 5 pre-COPY survivors + 2 COPY rows = 7 rows, same on all.
    assert_delete_converged(&cluster, 7).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Rows inserted while a DELETE scan is paused sit beyond its
/// statement snapshot and must survive; the DELETE commits only the
/// rows it scanned, identically on all nodes.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_concurrent_insert_after_snapshot_survives() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    cluster.insert_batch_on_leader(0, 10).await;
    let leader_engine = Arc::clone(&cluster.nodes[leader].eng());

    arm_delete_pause_for("trades");
    let eng = Arc::clone(&leader_engine);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = eng
            .execute("DELETE FROM trades WHERE n >= 5")
            .map_err(|e| e.to_string());
        let _ = tx.send(res);
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE never reached pause"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Landed after the DELETE's snapshot: must survive even though it
    // matches the predicate.
    insert_batch(&leader_engine, 100, 3).expect("concurrent insert");
    release_delete_pause();

    match rx
        .recv_timeout(Duration::from_secs(30))
        .expect("delete thread result")
        .expect("DELETE after concurrent insert")
    {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            assert_eq!(rows_affected, 5, "only snapshot rows counted");
        }
        other => panic!("unexpected DELETE result {other:?}"),
    }
    let leader_applied = cluster.nodes[cluster.leader_idx().unwrap()].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(25)).await;
        assert_eq!(values(&node.eng()), vec![0, 1, 2, 3, 4, 100, 101, 102]);
    }
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// An ALTER bumping the schema version while the DELETE scan is paused
/// must abort the DELETE (retryable 40001) and delete nothing on any
/// node — the committed ALTER is applied identically everywhere.
#[cfg(feature = "fault-inject")]
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_alter_racing_scan_aborts_without_rows_deleted() {
    let _lock = raft_delete_lock().await;
    // Its ALTER must not consume a fault another ALTER test armed.
    let _alter = raft_alter_test_lock();
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    cluster.insert_batch_on_leader(0, 10).await;
    let before = values(&cluster.nodes[leader].eng());

    arm_delete_pause_for("trades");
    let eng = Arc::clone(&cluster.nodes[leader].eng());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = eng
            .execute("DELETE FROM trades WHERE n >= 5")
            .map(|_| ())
            .map_err(|e| e.to_string());
        let _ = tx.send(res);
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE never reached pause"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Schema version changes under the same Raft write gate the DELETE
    // commit recheck uses, so the staged delete must be rejected.
    cluster.nodes[leader]
        .eng()
        .execute("ALTER TABLE trades ADD COLUMN px DOUBLE DEFAULT 1.5")
        .expect("ALTER during delete scan");
    release_delete_pause();
    let err = rx
        .recv_timeout(Duration::from_secs(30))
        .expect("delete thread result")
        .expect_err("DELETE must abort when ALTER raced its scan");
    eprintln!("[raft delete concurrency] ALTER-racing DELETE error: {err}");

    let leader_applied = cluster.nodes[cluster.leader_idx().unwrap()].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(25)).await;
        assert_eq!(values(&node.eng()), before, "node {} lost rows", node.id);
    }
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// COPY rows committed while a DELETE scan is paused land beyond the
/// statement snapshot and must survive; the DELETE commits only the
/// rows it scanned, identically on all nodes.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_copy_racing_scan_survives() {
    use futures::SinkExt;
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    cluster.insert_batch_on_leader(0, 10).await;
    let leader_eng = Arc::clone(&cluster.nodes[leader].eng());
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");

    arm_delete_pause_for("trades");
    let eng = Arc::clone(&leader_eng);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = eng
            .execute("DELETE FROM trades WHERE n >= 5")
            .map_err(|e| e.to_string());
        let _ = tx.send(res);
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE never reached pause"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // COPY commits after the DELETE's snapshot: these rows match the
    // predicate but must survive.
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    let payload = "2026-12-11 10:01:40\t100\n2026-12-11 10:01:41\t101\n2026-12-11 10:01:42\t102\n";
    sink.as_mut()
        .send(bytes::Bytes::from(payload))
        .await
        .expect("send copy rows");
    let copied = sink.as_mut().finish().await.expect("copy finish");
    assert_eq!(copied, 3, "COPY rows landed");
    release_delete_pause();

    match rx
        .recv_timeout(Duration::from_secs(30))
        .expect("delete thread result")
        .expect("DELETE after concurrent COPY")
    {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            assert_eq!(rows_affected, 5, "only snapshot rows counted");
        }
        other => panic!("unexpected DELETE result {other:?}"),
    }
    let leader_applied = cluster.nodes[cluster.leader_idx().unwrap()].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(25)).await;
        assert_eq!(values(&node.eng()), vec![0, 1, 2, 3, 4, 100, 101, 102]);
    }
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Review issue 1: serial columns are refused with 0A000 on a real Raft
/// cluster, both at CREATE/CREATE OR REPLACE/ALTER and after a leader
/// change — so there is no serial state for a new leader to reissue.
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn raft_refuses_serial_ddl_before_and_after_leader_change() {
    // See raft_alter_after_delete_carries_tombstones (#410): this
    // test issues an ALTER, so it takes the same serialization.
    #[cfg(feature = "fault-inject")]
    let _g = raft_alter_test_lock();
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, None).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let engine = cluster.nodes[leader].eng();

    // Plain DDL/ingest still works (the refusal is serial-specific).
    engine
        .execute("CREATE TABLE p (ts TIMESTAMP, px DOUBLE)")
        .expect("plain create");
    engine
        .execute("INSERT INTO p VALUES ('2026-12-11 10:00:00', 1.0)")
        .expect("plain insert");

    for sql in [
        "CREATE TABLE s (ts TIMESTAMP, id SERIAL)",
        "CREATE OR REPLACE TABLE p (ts TIMESTAMP, id SERIAL, px DOUBLE)",
        "ALTER TABLE p ADD COLUMN id SERIAL",
    ] {
        let err = engine.execute(sql).expect_err("serial DDL must be refused");
        assert!(
            matches!(err, Error::Unsupported(_)),
            "expected 0A000 for {sql:?}, got {err:?}"
        );
    }

    // Leader change: the new leader refuses serial too.
    cluster.kill(leader).await;
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    let engine2 = cluster.nodes[new_leader].eng();
    let err = engine2
        .execute("CREATE TABLE s2 (ts TIMESTAMP, id SERIAL)")
        .expect_err("serial DDL must be refused by the new leader");
    assert!(
        matches!(err, Error::Unsupported(_)),
        "expected 0A000 after leader change, got {err:?}"
    );
}

/// Concurrent pipelined INSERTs racing a date roll over a tombstoned,
/// unsealed clustered partition (group commit × logged sealing in
/// Raft mode): the first newer-date insert logs the older partition's
/// seal under the pipeline barrier while older-date inserts reserve
/// positions on both sides of the vacuum. Every statement succeeds
/// exactly once, every node converges byte-identical (sealed layout
/// included), and a leader restart keeps the exact count.
#[tokio::test(flavor = "multi_thread")]
async fn raft_concurrent_date_rollover_tombstone_byte_identical() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 3).await;
    wait_all_applied(&cluster).await;
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n = 1").await,
        1,
        "tombstone in the still-unsealed older partition"
    );

    let leader = cluster.leader_idx().expect("a leader");
    let engine = cluster.nodes[leader].eng();
    let mut handles = Vec::new();
    for id in 0..4 {
        let engine = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            for i in 0..10 {
                let older_n = 1000 + id * 100 + i;
                engine
                    .execute(&format!(
                        "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:{:02}', 'S{}', {older_n})",
                        (older_n / 60) % 60,
                        older_n % 60,
                        older_n % 3
                    ))
                    .expect("older-date racing insert must succeed");
                let newer_n = 2000 + id * 100 + i;
                engine
                    .execute(&format!(
                        "INSERT INTO trades VALUES ('2026-12-12 10:{:02}:{:02}', 'S{}', {newer_n})",
                        (newer_n / 60) % 60,
                        newer_n % 60,
                        newer_n % 3
                    ))
                    .expect("newer-date racing insert (date roll) must succeed");
            }
        }));
    }
    for h in handles {
        h.join().expect("worker panicked");
    }
    wait_all_applied(&cluster).await;

    let mut want: Vec<i64> = vec![0, 2];
    for id in 0..4 {
        for i in 0..10 {
            want.push(1000 + id * 100 + i);
            want.push(2000 + id * 100 + i);
        }
    }
    want.sort_unstable();
    for node in &cluster.nodes {
        assert_eq!(count(&node.eng()), 82, "node {} count", node.id);
        assert_eq!(values(&node.eng()), want, "node {} row set", node.id);
    }
    assert_partition_sealed_everywhere(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-12");
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);

    // Leader restart: replay must not resurrect the vacuumed tombstone
    // or re-apply pre-seal appends into the compacted tree.
    cluster.nodes[leader]
        .st()
        .persist_state()
        .expect("persist state");
    cluster.restart_cold(leader).await;
    cluster.wait_leader(Duration::from_secs(25)).await;
    wait_all_applied(&cluster).await;
    assert_eq!(
        count(&cluster.nodes[leader].eng()),
        82,
        "restart keeps exact count"
    );
    assert_eq!(values(&cluster.nodes[leader].eng()), want);
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

/// Variable numeric through Raft: the `(offsets, ~var blob)` pair must
/// replicate to every follower with byte-identical files and decode to
/// the exact values (wide digits, NULL), including after a cold leader
/// restart that replays the WAL.
#[tokio::test(flavor = "multi_thread")]
async fn raft_var_pair_byte_identical() {
    const WIDE: &str = "1234567890123456789012345678901234567890.01";
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let eng = cluster.nodes[leader].eng();
    eng.execute("CREATE TABLE v (ts TIMESTAMP, v NUMERIC, note LONG)")
        .expect("create var table");
    for (i, val) in [
        "1.5",
        "NULL",
        WIDE,
        "-0.125",
        "9999999999999999999999999999999999999999.99",
    ]
    .into_iter()
    .enumerate()
    {
        let lit = if val == "NULL" {
            "NULL".to_string()
        } else {
            format!("'{val}'")
        };
        eng.execute(&format!(
            "INSERT INTO v VALUES ('2026-12-11 10:{i:02}:00', {lit}, {i})"
        ))
        .expect("insert var");
    }
    let applied = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, applied, Duration::from_secs(20)).await;
        }
    }

    let expected = vec![
        vec![Some("1.5".into())],
        vec![None],
        vec![Some(WIDE.into())],
        vec![Some("-0.125".into())],
        vec![Some("9999999999999999999999999999999999999999.99".into())],
    ];
    for node in &cluster.nodes {
        let e = node.eng();
        let rows = match e.execute("SELECT v FROM v ORDER BY note").expect("select") {
            QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(rows, expected, "node {} var values differ", node.id);
    }
    assert_byte_identical(&cluster).await;

    cluster.restart_cold(leader).await;
    let new_leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let e = cluster.nodes[new_leader].eng();
    let rows = match e
        .execute("SELECT v FROM v ORDER BY note")
        .expect("select after restart")
    {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(rows, expected, "cold restart changed var values");
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}
