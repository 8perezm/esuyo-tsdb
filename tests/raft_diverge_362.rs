//! Issue #362: a follower/restarted node permanently lost acked
//! COPY rows (and, with an `.updated` overlay, hit
//! "snapshot_end exceeds recovered physical rows").
//!
//! Root cause (fixed in `src/repl/apply.rs`): the startup heal
//! (`heal_excess_rows_beyond_log`) folds the surviving WAL into an
//! applied-proven physical end per partition. It modelled
//! `Append`/`TxDmlCommit` inserts at absolute ends but only
//! *poisoned* chunked-tx records, never modelling the COPY
//! substrate's `TxCommit` placements. A partition whose rows
//! arrived ONLY via COPY therefore had no proof entry and fell
//! into the zero-proof path (proven 0); on restart the heal
//! truncated its acked rows away, and the Raft SM never
//! re-delivered the already-applied commit — permanent
//! divergence. Under a live `.updated` overlay the truncation
//! also left `snapshot_end` beyond the recovered physical rows.
//!
//! Minimal shape (this file): 3-node in-process Raft cluster,
//! one multi-date COPY whose newest date exists only from that
//! COPY, one UPDATE on that COPY-only partition (`.updated`
//! overlay), then a cold restart of every node. All nodes must
//! keep the exact row set and verify-data must stay clean.
//! Negative control: seeds 10/22/13 of hunt356.py reproduce the
//! loss/corruption on the pre-fix binary (see harness), and the
//! unit test `startup_heal_keeps_copy_committed_rows` pins the
//! heal behaviour at the row-record level.

#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig, ServerHandle};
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
const SECRET: &[u8] = b"raft-diverge-362-secret";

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
    fn diag(&self) -> String {
        format!(
            "node {} raft_state={} applied={} failed={:?}",
            self.id,
            self.st().raft_info().raft_state,
            self.st().applied_seq(),
            self.st().raft_info().failed
        )
    }
    fn is_leader(&self) -> bool {
        if let Some(rt) = &self.runtime {
            let rx = rt.raft_handle().metrics();
            let m = rx.borrow();
            return format!("{:?}", m.state) == "Leader" && m.current_leader == Some(self.id);
        }
        self.st().raft_info().raft_state == "leader"
    }
}

struct Cluster {
    nodes: Vec<RNode>,
    peers: Vec<(u64, String)>,
}

impl Cluster {
    async fn start(n: usize) -> Cluster {
        let secret = Some(SECRET.to_vec());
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
                pg: None,
                pg_addr: None,
            });
        }
        let mut cluster = Cluster { nodes, peers };
        for idx in 0..cluster.nodes.len() {
            cluster.start_runtime(idx, &secret).await;
        }
        cluster
    }

    async fn start_runtime(&mut self, idx: usize, secret: &Option<Vec<u8>>) {
        let peers = self.peers.clone();
        let raft_addr = self.nodes[idx].raft_addr.clone();
        let mut handle = None;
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
            raft_id: node.id,
            peers,
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: ELECTION_MIN_MS,
            election_timeout_max_ms: ELECTION_MAX_MS,
            heartbeat_ms: HEARTBEAT_MS,
            read_mode: RaftReadMode::ReadIndex,
            write_timeout_ms: 10_000,
            secret: secret.clone(),
            faults: Arc::clone(&node.faults),
        };
        let runtime = start_raft_node(node.eng(), node.st(), rcfg)
            .await
            .expect("start raft node");
        let node = &mut self.nodes[idx];
        node.node_handle = Some(handle);
        node.runtime = Some(runtime);
    }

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
            // #617: cold restart = process death; detached tasks may
            // still hold the old `Arc<Engine>` and its writer claim.
            if let Some(e) = &old_engine {
                e.abandon_replication();
            }
            drop(old_engine);
            drop(node.state.take());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        let (engine, state) = make_engine(&root, id);
        let node = &mut self.nodes[idx];
        node.engine = Some(engine);
        node.state = Some(state);
        self.start_runtime(idx, &Some(SECRET.to_vec())).await;
    }

    /// #371/#383: cold-restart one node in the blocked-clamp crash
    /// shape — persisted `applied_seq` rewound to 0 while the
    /// persisted SYNCED watermark still covers every record the SM
    /// applied (a checkpoint fsynced + certified `synced_seq`
    /// while an open tx's blocked watermark clamped the durable
    /// applied value at persist time). The startup heal floor must
    /// include synced: on main's applied-only floor the heal cut
    /// the synced-window rows and replay then skipped their
    /// re-delivery as on-disk, losing acked rows permanently.
    /// The blocked=1 input below is a disclosed stand-in (see the
    /// construction); the pair it persists is the reachable
    /// blocked-clamp file shape.
    async fn restart_cold_rewound(&mut self, idx: usize) {
        self.kill(idx).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        let (root, id) = {
            let node = &self.nodes[idx];
            (node.root.clone(), node.id)
        };
        let applied_now = self.nodes[idx].st().applied_seq();
        assert!(applied_now > 0, "victim must have applied records");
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
        {
            let rcfg = ReplConfig {
                mode: ReplMode::Raft,
                node_id: id.to_string(),
                initial_role: Some(Role::Replica),
                wal_sync: WalSync::Batch,
                wal_segment_bytes: 1 << 20,
                ..Default::default()
            };
            let st = ReplState::new(root.clone(), rcfg).expect("rewind state");
            st.force_set_applied_persisted(0).expect("rewind applied");
            drop(st);
            // Round 4 (#392): this external test crate cannot call
            // the crate-private `mark_synced_to`, so the two synced
            // lines are rewritten to exactly what `persist_locked`
            // writes for the blocked-clamp shape (in-memory applied
            // N, blocked_before=1: synced=N, seal_synced=N,
            // applied=0). Disclosed stand-in: this cluster's WAL has
            // no TxBegin at seq 1, so blocked=1 cannot arise here
            // literally; the reachable form (TxBegin at k>1, pair
            // (k-1, N), produced by the real persist path) is
            // unit-covered in `startup_heal_synced_floor_proof_383`.
            // The heal reads only the persisted pair, which is
            // byte-identical either way.
            let state_path = root.join(".repl_state");
            let text = std::fs::read_to_string(&state_path).expect("read .repl_state");
            let rewritten = text
                .lines()
                // Strip the stale CRC trailer; a fresh one is
                // recomputed over the rewritten body below.
                .filter(|l| !l.starts_with("crc="))
                .map(|l| {
                    if l.starts_with("synced_seq=") {
                        format!("synced_seq={applied_now}")
                    } else if l.starts_with("seal_synced_seq=") {
                        format!("seal_synced_seq={applied_now}")
                    } else {
                        l.to_string()
                    }
                })
                .collect::<Vec<_>>()
                .join("\n");
            let body = rewritten + "\n";
            let sealed = format!(
                "{body}crc={:08x}\n",
                esuyo_tsdb::repl::log::crc32c(body.as_bytes())
            );
            std::fs::write(&state_path, sealed).expect("rewrite synced");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        let (engine, state) = make_engine(&root, id);
        let node = &mut self.nodes[idx];
        node.engine = Some(engine);
        node.state = Some(state);
        self.start_runtime(idx, &Some(SECRET.to_vec())).await;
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
                "no raft leader: {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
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

fn try_values(engine: &Engine) -> Option<Vec<i64>> {
    match engine.execute("SELECT n FROM trades ORDER BY n") {
        Ok(QueryResult::Rows(rs)) => {
            let mut out = Vec::new();
            for r in rs.rows() {
                match r.first() {
                    Some(Value::Long(n)) => out.push(*n),
                    _ => return None,
                }
            }
            Some(out)
        }
        _ => None,
    }
}

fn values(engine: &Engine) -> Vec<i64> {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(v) = try_values(engine) {
            return v;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "SELECT n never succeeded within 30s"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

async fn wait_values(node: &RNode, want: &[i64], timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    let engine = node.eng();
    loop {
        if let Some(v) = try_values(&engine) {
            if v == want {
                return;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {} never converged to {want:?}: {}",
            node.id,
            node.diag()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn pg_connect(port: u16) -> tokio_postgres::Client {
    use tokio_postgres::NoTls;
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        NoTls,
    )
    .await
    .expect("pg connect");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

/// Execute a mutating statement on the current leader, retrying
/// across leader changes (settling OutcomeUnknown by observation).
async fn execute_write_on_leader(cluster: &Cluster, sql: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx].eng().execute(sql) {
                Ok(_) => return,
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                Err(e) => panic!("execute_write_on_leader({sql:?}): {e:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "write never acked: {sql:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn raft_copy_only_partition_survives_cold_restart_all_nodes() {
    use futures::SinkExt;

    let mut cluster = Cluster::start(3).await;
    let leader = cluster.wait_leader(Duration::from_secs(25)).await;
    cluster.nodes[leader]
        .eng()
        .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
        .expect("create trades");
    for node in &cluster.nodes {
        wait_values(node, &[], Duration::from_secs(20)).await;
    }

    // Multi-date COPY: 2026-12-11 gets two rows, 2026-12-12 (the
    // newest date) exists ONLY from this COPY — the seed-10/22
    // shape. No Append ever touches 2026-12-12.
    cluster.start_pg(leader).await;
    let pg_port = cluster.nodes[leader].pg_addr.expect("pg addr").port();
    let client = pg_connect(pg_port).await;
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:01:00\t1\n2026-12-11 10:02:00\t2\n\
              2026-12-12 10:01:00\t3\n",
        ))
        .await
        .expect("send copy rows");
    let copied = tokio::time::timeout(Duration::from_secs(30), sink.as_mut().finish())
        .await
        .expect("COPY finish hung")
        .expect("COPY must ack");
    assert_eq!(copied, 3);
    drop(client);
    if let Some(pg) = cluster.nodes[leader].pg.take() {
        pg.shutdown().await;
        cluster.nodes[leader].pg_addr = None;
    }

    for node in &cluster.nodes {
        wait_values(node, &[1, 2, 3], Duration::from_secs(30)).await;
    }

    // UPDATE the COPY-only partition's sole row: creates a live
    // `.updated` overlay with snapshot_end = 1 over the COPY row
    // (the seed-13 shape — truncating the partition to the old
    // zero proof left snapshot_end 1+ beyond 0 physical rows).
    execute_write_on_leader(&cluster, "UPDATE trades SET n = 33 WHERE n = 3").await;
    for node in &cluster.nodes {
        wait_values(node, &[1, 2, 33], Duration::from_secs(30)).await;
    }

    // Cold-restart every node in turn (the startup heal runs on
    // each). The acked COPY row and its update overlay must
    // survive on every node, exactly.
    for idx in 0..3 {
        cluster.restart_cold(idx).await;
        cluster.wait_leader(Duration::from_secs(25)).await;
        for node in &cluster.nodes {
            wait_values(node, &[1, 2, 33], Duration::from_secs(30)).await;
        }
    }
    for node in &cluster.nodes {
        assert_eq!(
            values(&node.eng()),
            vec![1, 2, 33],
            "node {} diverged after cold restarts: {}",
            node.id,
            node.diag()
        );
    }

    // Shut down and verify-data every node's tree (rc=0 shape:
    // Ok + every partition report clean).
    let roots: Vec<PathBuf> = cluster.nodes.iter().map(|n| n.root.clone()).collect();
    cluster.stop_all().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    for (i, root) in roots.iter().enumerate() {
        let reports = esuyo_tsdb::verify_data_dir(root)
            .unwrap_or_else(|e| panic!("verify-data node {} failed: {e}", i + 1));
        assert!(
            reports.iter().all(|(_, r)| r.is_clean()),
            "verify-data node {} not clean: {:?}",
            i + 1,
            reports
                .iter()
                .flat_map(|(_, r)| r.meta_issues.iter().cloned())
                .collect::<Vec<_>>()
        );
    }
}

/// Issue #371/#383: with the persisted applied watermark lagging
/// the persisted SYNCED watermark (blocked-clamp crash shape),
/// the startup heal must prove the synced-covered rows EXACTLY,
/// not 0. On main's applied-only floor the heal proved the
/// COPY-only partition 0, wrote a heal-provenance marker for the
/// understated proof, cut the rows — and replay then skipped
/// their re-delivery (seq <= synced replay floor), losing acked
/// rows permanently; only the live-overlay veto stopped the cut
/// from truncating under the `.updated` overlay. Post-fix (heal
/// floor includes `persisted_synced_seq`): no marker for the
/// exactly-proven partitions, rows exact on every node,
/// verify-data clean. Round 1/2 instead extended the proof by
/// physical/payload chain matching above the floor — removed in
/// round 3 because it also kept uncommitted rows (#383).
#[tokio::test(flavor = "multi_thread")]
async fn raft_heal_proof_exact_for_applied_not_persisted_371() {
    use futures::SinkExt;

    let mut cluster = Cluster::start(3).await;
    let leader = cluster.wait_leader(Duration::from_secs(25)).await;
    cluster.nodes[leader]
        .eng()
        .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
        .expect("create trades");
    for node in &cluster.nodes {
        wait_values(node, &[], Duration::from_secs(20)).await;
    }
    cluster.start_pg(leader).await;
    let pg_port = cluster.nodes[leader].pg_addr.expect("pg addr").port();
    let client = pg_connect(pg_port).await;
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:01:00\t1\n2026-12-11 10:02:00\t2\n\
              2026-12-12 10:01:00\t3\n",
        ))
        .await
        .expect("send copy rows");
    let copied = tokio::time::timeout(Duration::from_secs(30), sink.as_mut().finish())
        .await
        .expect("COPY finish hung")
        .expect("COPY must ack");
    assert_eq!(copied, 3);
    drop(client);
    if let Some(pg) = cluster.nodes[leader].pg.take() {
        pg.shutdown().await;
        cluster.nodes[leader].pg_addr = None;
    }
    for node in &cluster.nodes {
        wait_values(node, &[1, 2, 3], Duration::from_secs(30)).await;
    }
    // Live `.updated` overlay over the COPY-only partition.
    execute_write_on_leader(&cluster, "UPDATE trades SET n = 33 WHERE n = 3").await;
    for node in &cluster.nodes {
        wait_values(node, &[1, 2, 33], Duration::from_secs(30)).await;
    }

    // Crash-recovery shape: a follower restarts with persisted
    // applied_seq rewound to 0 while persisted synced_seq covers
    // every applied record (blocked-clamp persist shape).
    let victim = (0..3).find(|&i| i != leader).expect("a follower");
    let victim_root = cluster.nodes[victim].root.clone();
    cluster.restart_cold_rewound(victim).await;
    cluster.wait_leader(Duration::from_secs(25)).await;
    for node in &cluster.nodes {
        wait_values(node, &[1, 2, 33], Duration::from_secs(30)).await;
    }

    // The heal must have proven both partitions exactly: no
    // heal-provenance marker entry for `trades` may exist on the
    // victim (main's applied-only floor wrote proven-0 entries,
    // relied on the overlay veto to avoid the cut, and lost the
    // non-overlaid partition's rows to the on-disk replay skip).
    let mut marker_text = String::new();
    for cand in [
        victim_root.join("wal").join(".healproof"),
        victim_root.join(".healproof"),
    ] {
        if let Ok(t) = std::fs::read_to_string(&cand) {
            marker_text.push_str(&t);
            marker_text.push('\n');
        }
    }
    assert!(
        !marker_text.lines().any(|l| l.starts_with("trades\t")),
        "heal must not write an understated proof marker for exactly-proven rows (#371): {marker_text:?}"
    );

    let roots: Vec<PathBuf> = cluster.nodes.iter().map(|n| n.root.clone()).collect();
    cluster.stop_all().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    for (i, root) in roots.iter().enumerate() {
        let reports = esuyo_tsdb::verify_data_dir(root)
            .unwrap_or_else(|e| panic!("verify-data node {} failed: {e}", i + 1));
        assert!(
            reports.iter().all(|(_, r)| r.is_clean()),
            "verify-data node {} not clean: {:?}",
            i + 1,
            reports
                .iter()
                .flat_map(|(_, r)| r.meta_issues.iter().cloned())
                .collect::<Vec<_>>()
        );
    }
}
