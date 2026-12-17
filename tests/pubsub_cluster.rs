//! Cluster-level live subscription tests (PUBSUB design §6.4/§11).
//!
//! Covers the cases a single-node replay test cannot: Raft leader failover
//! mid-feed with the same client cursor, a lagging manual replica (never
//! emit beyond `applied_seq`), gateway relay with live (not CopyDone)
//! latency, SEAL + atomic COPY + DELETE during a feed, and a crash in the
//! middle of a publish recovered by WAL replay.
//!
//! These use the real in-process Raft/replication/gateway stack over
//! loopback only (no external services).

#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls};

use esuyo_tsdb::gateway::{start as gw_start, GatewayConfig, NodeSpec};
use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::raft::{
    start_raft_node, FaultControl, RaftConfig, RaftReadMode, RaftRuntime,
};
use esuyo_tsdb::{AckMode, Engine, EngineOptions, ReplConfig, ReplMode, ReplState, Role, WalSync};

const ELECTION_MIN_MS: u64 = 300;
const ELECTION_MAX_MS: u64 = 600;
const HEARTBEAT_MS: u64 = 60;
const SECRET: &[u8] = b"pubsub-cluster-test-secret";

// ---------------------------------------------------------------------------
// Wire helpers (binary COPY envelope decoding)
// ---------------------------------------------------------------------------

type Row = Vec<Option<Vec<u8>>>;

fn decode_binary(buf: &[u8]) -> Vec<Row> {
    let mut out = Vec::new();
    if buf.len() < 19 {
        return out;
    }
    let mut pos = 19;
    while pos + 2 <= buf.len() {
        let nf = i16::from_be_bytes([buf[pos], buf[pos + 1]]);
        pos += 2;
        if nf <= 0 {
            break;
        }
        let mut row = Vec::with_capacity(nf as usize);
        for _ in 0..nf {
            if pos + 4 > buf.len() {
                return out;
            }
            let len = i32::from_be_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]);
            pos += 4;
            if len < 0 {
                row.push(None);
            } else {
                let len = len as usize;
                if pos + len > buf.len() {
                    return out;
                }
                row.push(Some(buf[pos..pos + len].to_vec()));
                pos += len;
            }
        }
        out.push(row);
    }
    out
}

fn i64_field(row: &Row, i: usize) -> i64 {
    i64::from_be_bytes(
        row[i]
            .as_ref()
            .expect("non-null field")
            .as_slice()
            .try_into()
            .expect("i64"),
    )
}

fn text_field(row: &Row, i: usize) -> String {
    String::from_utf8(row[i].clone().unwrap_or_default()).expect("utf8")
}

async fn read_rows(
    stream: &mut std::pin::Pin<Box<tokio_postgres::CopyOutStream>>,
    want: usize,
    secs: u64,
) -> Vec<Row> {
    let mut buf = Vec::new();
    let fut = async {
        while decode_binary(&buf).len() < want {
            match stream.as_mut().next().await {
                Some(Ok(c)) => buf.extend_from_slice(&c),
                Some(Err(e)) => panic!("copy out stream error: {e}"),
                None => break,
            }
        }
    };
    let _ = timeout(Duration::from_secs(secs), fut).await;
    let mut rows = decode_binary(&buf);
    rows.truncate(want);
    rows
}

/// Wait for at least `want` rows, failing if the stream ends early.
async fn read_rows_strict(
    stream: &mut std::pin::Pin<Box<tokio_postgres::CopyOutStream>>,
    want: usize,
    secs: u64,
) -> Vec<Row> {
    let rows = read_rows(stream, want, secs).await;
    assert_eq!(
        rows.len(),
        want,
        "feed delivered {}/{want} rows",
        rows.len()
    );
    rows
}

fn next_pos(rows: &[Row]) -> (u64, u64) {
    let last = rows.last().expect("at least one row");
    (i64_field(last, 0) as u64, i64_field(last, 1) as u64 + 1)
}

async fn connect(addr: std::net::SocketAddr) -> Client {
    let (client, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=esuyo dbname=esuyo",
            addr.port()
        ),
        NoTls,
    )
    .await
    .expect("connect");
    tokio::spawn(async move { conn.await.expect("conn task") });
    client
}

async fn subscribe(
    addr: std::net::SocketAddr,
    extra: &str,
) -> (Client, std::pin::Pin<Box<tokio_postgres::CopyOutStream>>) {
    let client = connect(addr).await;
    let sql = format!("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE{extra})");
    let stmt = timeout(Duration::from_secs(15), client.prepare(&sql))
        .await
        .expect("prepare subscribe timed out")
        .expect("prepare subscribe");
    let stream = Box::pin(
        timeout(Duration::from_secs(15), client.copy_out(&stmt))
            .await
            .expect("copy_out subscribe timed out")
            .expect("copy_out"),
    );
    (client, stream)
}

fn assert_unique_ordered(rows: &[Row]) {
    let mut positions: Vec<(u64, u64)> = rows
        .iter()
        .map(|r| (i64_field(r, 0) as u64, i64_field(r, 1) as u64))
        .collect();
    let before = positions.len();
    positions.sort_unstable();
    positions.dedup();
    assert_eq!(positions.len(), before, "duplicate (seq, ordinal) in feed");
}

// ---------------------------------------------------------------------------
// Raft cluster fixture (trimmed from tests/raft_cluster.rs)
// ---------------------------------------------------------------------------

fn free_addr() -> String {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let [_, a, b, c] = std::process::id().to_be_bytes();
    let host = if cfg!(target_os = "linux") {
        format!("127.{a}.{b}.{c}")
    } else {
        "127.0.0.1".to_string()
    };
    for _ in 0..20_000 {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = (10_000 + n % 20_000) as u16;
        if std::net::TcpListener::bind((host.as_str(), port)).is_ok() {
            return format!("{host}:{port}");
        }
    }
    panic!("no free test port");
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
    let engine = Engine::open_with_options(root, opts).expect("engine open");
    (Arc::new(engine), state)
}

struct RNode {
    id: u64,
    _dir: tempfile::TempDir,
    engine: Arc<Engine>,
    state: Arc<ReplState>,
    raft_addr: String,
    secret: Vec<u8>,
    node_handle: Option<NodeHandle>,
    runtime: Option<Arc<RaftRuntime>>,
    pg: Option<ServerHandle>,
    pg_addr: Option<std::net::SocketAddr>,
}

impl RNode {
    fn is_leader(&self) -> bool {
        if let Some(rt) = &self.runtime {
            let metrics = rt.raft_handle().metrics();
            let m = metrics.borrow();
            return format!("{:?}", m.state) == "Leader" && m.current_leader == Some(self.id);
        }
        false
    }
}

struct RaftCluster {
    nodes: Vec<RNode>,
    peers: Vec<(u64, String)>,
}

impl RaftCluster {
    async fn start(n: usize) -> Self {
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
                engine,
                state,
                raft_addr,
                secret: SECRET.to_vec(),
                node_handle: None,
                runtime: None,
                pg: None,
                pg_addr: None,
            });
        }
        let mut cluster = RaftCluster { nodes, peers };
        for idx in 0..cluster.nodes.len() {
            cluster.start_runtime(idx).await;
        }
        cluster
    }

    async fn start_runtime(&mut self, idx: usize) {
        let peers = self.peers.clone();
        let (id, raft_addr, secret) = {
            let node = &self.nodes[idx];
            (node.id, node.raft_addr.clone(), node.secret.clone())
        };
        let mut handle = None;
        let mut last_err = String::new();
        for _ in 0..150 {
            let node = &self.nodes[idx];
            match start_node(
                Arc::clone(&node.engine),
                Arc::clone(&node.state),
                NodeConfig {
                    allow_insecure_loopback: false,
                    secret: Some(secret.clone()),
                    listen_addr: Some(raft_addr.clone()),
                    follow_addr: None,
                },
            )
            .await
            {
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
        let handle = handle.unwrap_or_else(|| panic!("repl listener {raft_addr}: {last_err}"));
        let node = &self.nodes[idx];
        let rcfg = RaftConfig {
            raft_id: id,
            peers,
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: ELECTION_MIN_MS,
            election_timeout_max_ms: ELECTION_MAX_MS,
            heartbeat_ms: HEARTBEAT_MS,
            read_mode: RaftReadMode::ReadIndex,
            write_timeout_ms: 15_000,
            secret: Some(secret),
            faults: Arc::new(FaultControl::new()),
        };
        let rt = start_raft_node(Arc::clone(&node.engine), Arc::clone(&node.state), rcfg)
            .await
            .expect("start raft node");
        let node = &mut self.nodes[idx];
        node.node_handle = Some(handle);
        node.runtime = Some(rt);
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

    fn leader_idx(&self) -> Option<usize> {
        self.nodes.iter().position(|n| n.is_leader())
    }

    async fn wait_leader(&self, secs: u64) -> usize {
        let deadline = Instant::now() + Duration::from_secs(secs);
        loop {
            if let Some(i) = self.leader_idx() {
                return i;
            }
            assert!(Instant::now() < deadline, "no Raft leader elected");
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }

    async fn wait_leader_excluding(&self, exclude: usize, secs: u64) -> usize {
        let deadline = Instant::now() + Duration::from_secs(secs);
        loop {
            if let Some(i) = self.leader_idx() {
                if i != exclude {
                    return i;
                }
            }
            assert!(Instant::now() < deadline, "no replacement leader elected");
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }

    async fn start_pg(&mut self, idx: usize) -> std::net::SocketAddr {
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            replication: Some(Arc::clone(&self.nodes[idx].state)),
            ..Default::default()
        };
        let handle = pg_start(Arc::clone(&self.nodes[idx].engine), cfg)
            .await
            .expect("pg start");
        let addr = handle.local_addr();
        self.nodes[idx].pg_addr = Some(addr);
        self.nodes[idx].pg = Some(handle);
        addr
    }

    async fn create_trades_on_leader(&self) -> usize {
        let leader = self.leader_idx().expect("leader");
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let res = self.nodes[leader]
                .engine
                .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)");
            match res {
                Ok(_) => return leader,
                Err(e) => {
                    let msg = e.to_string();
                    assert!(msg.contains("not leader") || msg.contains("leader"), "{e}");
                    assert!(Instant::now() < deadline, "CREATE never accepted: {e}");
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
            }
        }
    }

    async fn stop_all(&mut self) {
        for idx in 0..self.nodes.len() {
            self.kill(idx).await;
        }
    }
}

async fn copy_in(client: &Client, sql: &str, payload: &[u8]) {
    let stmt = client.prepare(sql).await.expect("prepare copy in");
    let sink = client.copy_in(&stmt).await.expect("copy_in");
    tokio::pin!(sink);
    sink.as_mut()
        .send(Bytes::copy_from_slice(payload))
        .await
        .expect("send rows");
    sink.as_mut().finish().await.expect("copy finish");
}

/// 3-node Raft: kill the leader mid-feed, reconnect via a PG server on
/// the new leader with the same `(seq, ordinal)` cursor. No gap, no dup.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_failover_same_cursor() {
    let mut cluster = RaftCluster::start(3).await;
    let leader = cluster.wait_leader(30).await;
    let _ = cluster.create_trades_on_leader().await;
    let addr = cluster.start_pg(leader).await;
    let writer = connect(addr).await;
    for i in 0..3 {
        writer
            .execute(
                &format!("INSERT INTO trades VALUES ('2026-12-11 10:00:0{i}', 'A', {i}.5)"),
                &[],
            )
            .await
            .expect("insert before failover");
    }

    // The inserts are already committed when we attach, so replay them via
    // FROM_SEQ 0 (no FROM_SEQ would start at the *current* seq and deliver
    // nothing). The cursor after them is then reused across failover.
    let (_sub, mut stream) = subscribe(addr, ", FROM_SEQ 0, FROM_ORDINAL 0").await;
    let first = read_rows_strict(&mut stream, 3, 20).await;
    assert_unique_ordered(&first);
    let (seq, ordinal) = next_pos(&first);

    // Kill the leader while the feed is live.
    cluster.kill(leader).await;
    let new_leader = cluster.wait_leader_excluding(leader, 40).await;
    let new_addr = cluster.start_pg(new_leader).await;
    let writer2 = connect(new_addr).await;
    for i in 3..6 {
        writer2
            .execute(
                &format!("INSERT INTO trades VALUES ('2026-12-11 10:00:0{i}', 'B', {i}.5)"),
                &[],
            )
            .await
            .expect("insert after failover");
    }

    let (_sub2, mut stream2) = subscribe(
        new_addr,
        &format!(", FROM_SEQ {seq}, FROM_ORDINAL {ordinal}"),
    )
    .await;
    let second = read_rows_strict(&mut stream2, 3, 30).await;
    let mut all = first.clone();
    all.extend(second);
    assert_unique_ordered(&all);
    assert_eq!(all.len(), 6, "exactly one copy of each row across failover");
    assert_eq!(text_field(&all[3], 5), "B");
    drop(stream);
    drop(stream2);
    cluster.stop_all().await;
}

// ---------------------------------------------------------------------------
// Manual replication fixture (trimmed from tests/gateway.rs)
// ---------------------------------------------------------------------------

fn manual_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        wal_segment_bytes: 1 << 20,
        ack_mode: AckMode::Local,
        ack_timeout_ms: 400,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("state");
    let _ = state.set_role(role);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("engine");
    (Arc::new(engine), state)
}

/// Pausable TCP proxy between a replica's replication client and the
/// leader, so a replica can be genuinely lagging but still admin-healthy.
struct PausableProxy {
    addr: std::net::SocketAddr,
    paused: Arc<AtomicBool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl PausableProxy {
    fn set_paused(&self, v: bool) {
        self.paused.store(v, Ordering::Relaxed);
    }
    async fn shutdown(mut self) {
        if let Some(t) = self.task.take() {
            t.abort();
        }
    }
}

async fn pump<R, W>(mut src: R, mut dst: W, paused: Arc<AtomicBool>)
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut buf = vec![0u8; 8192];
    loop {
        match src.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                while paused.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                if dst.write_all(&buf[..n]).await.is_err() {
                    break;
                }
            }
        }
    }
    let _ = tokio::io::AsyncWriteExt::shutdown(&mut dst).await;
}

async fn start_proxy(target: std::net::SocketAddr) -> PausableProxy {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("proxy bind");
    let addr = listener.local_addr().expect("proxy addr");
    let paused = Arc::new(AtomicBool::new(false));
    let task = tokio::spawn({
        let paused = Arc::clone(&paused);
        async move {
            loop {
                let (client, _) = match listener.accept().await {
                    Ok(v) => v,
                    Err(_) => break,
                };
                let upstream = match tokio::net::TcpStream::connect(target).await {
                    Ok(s) => s,
                    Err(_) => continue,
                };
                let (cr, cw) = client.into_split();
                let (ur, uw) = upstream.into_split();
                let p1 = Arc::clone(&paused);
                let p2 = Arc::clone(&paused);
                tokio::spawn(async move { pump(cr, uw, p1).await });
                tokio::spawn(async move { pump(ur, cw, p2).await });
            }
        }
    });
    PausableProxy {
        addr,
        paused,
        task: Some(task),
    }
}

struct MNode {
    _dir: tempfile::TempDir,
    engine: Arc<Engine>,
    state: Arc<ReplState>,
    node: Option<NodeHandle>,
    pg: Option<ServerHandle>,
    pg_addr: std::net::SocketAddr,
}

impl MNode {
    fn spec(&self) -> NodeSpec {
        NodeSpec {
            pg_addr: self.pg_addr,
            repl_addr: self
                .node
                .as_ref()
                .expect("repl node")
                .repl_addr()
                .expect("repl addr"),
        }
    }
    async fn start_pg(&mut self) {
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            replication: Some(Arc::clone(&self.state)),
            ..Default::default()
        };
        let handle = pg_start(Arc::clone(&self.engine), cfg)
            .await
            .expect("pg start");
        self.pg_addr = handle.local_addr();
        self.pg = Some(handle);
    }
}

struct ManualCluster {
    leader: MNode,
    replica: MNode,
    proxy: PausableProxy,
    secret: Vec<u8>,
}

impl ManualCluster {
    async fn start() -> Self {
        let secret = SECRET.to_vec();
        let mk = |role: Role, name: &str| {
            let dir = tempfile::tempdir().expect("tempdir");
            let (engine, state) = manual_engine(dir.path(), role, name);
            MNode {
                _dir: dir,
                engine,
                state,
                node: None,
                pg: None,
                pg_addr: "127.0.0.1:0".parse().expect("addr"),
            }
        };
        let mut leader = mk(Role::Leader, "leader");
        let mut replica = mk(Role::Replica, "replica");
        let lh = start_node(
            Arc::clone(&leader.engine),
            Arc::clone(&leader.state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".into()),
                follow_addr: None,
            },
        )
        .await
        .expect("leader node");
        let leader_repl = lh.repl_addr().expect("leader repl addr");
        leader.node = Some(lh);

        let proxy = start_proxy(leader_repl).await;
        replica
            .state
            .set_leader_addr(Some(leader_repl.to_string()))
            .expect("leader addr");
        let rh = start_node(
            Arc::clone(&replica.engine),
            Arc::clone(&replica.state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".into()),
                follow_addr: Some(proxy.addr.to_string()),
            },
        )
        .await
        .expect("replica node");
        replica.node = Some(rh);

        leader.start_pg().await;
        replica.start_pg().await;
        ManualCluster {
            leader,
            replica,
            proxy,
            secret,
        }
    }

    fn specs(&self) -> Vec<NodeSpec> {
        vec![self.leader.spec(), self.replica.spec()]
    }

    async fn gw(&self) -> std::net::SocketAddr {
        let cfg = GatewayConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            nodes: self.specs(),
            cluster_secret: Some(self.secret.clone()),
            backend_user: "esuyo".to_string(),
            backend_password: None,
            backend_auth: AuthMode::Trust,
            max_lag_records: 1000,
            max_lag_ms: 0,
            poll_interval_ms: 100,
            wait_for_seq_timeout_ms: 2000,
            max_connections: 50,
            idle_timeout_secs: 0,
            log_routing: false,
            max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
        };
        let handle = gw_start(cfg).await.expect("gateway start");
        let addr = handle.local_addr();
        // Keep the gateway handle alive for the test by leaking it into a
        // detached task (tests are short-lived processes).
        tokio::spawn(async move {
            std::future::pending::<()>().await;
            drop(handle);
        });
        addr
    }
}

/// A lagging replica's subscription must wait for WAL seq rather than
/// emit a row whose seq is beyond its `applied_seq`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn manual_replica_wait_for_seq() {
    let cluster = ManualCluster::start().await;
    cluster
        .leader
        .engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create on leader");
    assert!(
        cluster
            .replica
            .state
            .wait_for_seq(1, Duration::from_secs(20)),
        "replica never applied CREATE"
    );

    // Pause the replica's replication stream, then publish on the leader.
    cluster.proxy.set_paused(true);
    for i in 0..2 {
        cluster
            .leader
            .engine
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:00:0{i}', 'A')"
            ))
            .expect("insert on leader");
    }
    // Subscribe directly to the replica. It has applied only the CREATE;
    // the two inserts are beyond its applied_seq and must not appear yet.
    let (_sub, mut stream) = subscribe(cluster.replica.pg_addr, "").await;
    let none = read_rows(&mut stream, 1, 1).await;
    assert!(
        none.is_empty(),
        "lagging replica emitted a row before applying it"
    );
    assert!(
        cluster.replica.state.applied_seq() < 3,
        "replica unexpectedly applied the paused commits"
    );

    // Heal the stream: the same feed then delivers the rows exactly once.
    cluster.proxy.set_paused(false);
    let rows = read_rows_strict(&mut stream, 2, 30).await;
    assert_unique_ordered(&rows);
    drop(stream);
    cluster.proxy.shutdown().await;
}

/// COPY TO STDOUT SUBSCRIBE through the gateway is relayed frame-by-frame
/// with live latency (not buffered until CopyDone) and stays leader-bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gateway_relay_streams_live() {
    let cluster = ManualCluster::start().await;
    cluster
        .leader
        .engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    let addr = cluster.gw().await;
    let (gw_client, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=esuyo dbname=esuyo",
            addr.port()
        ),
        NoTls,
    )
    .await
    .expect("gw connect");
    tokio::spawn(async move { conn.await.expect("gw conn") });

    // Sanity-check gateway routing before the COPY relay.
    let probe = timeout(Duration::from_secs(10), gw_client.simple_query("SELECT 1"))
        .await
        .expect("gateway SELECT 1 timed out")
        .expect("gateway SELECT 1");
    assert!(!probe.is_empty());
    let stmt = gw_client
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare via gateway");
    let mut stream = Box::pin(
        timeout(Duration::from_secs(15), gw_client.copy_out(&stmt))
            .await
            .expect("gateway copy_out timed out (COPY TO STDOUT relay)")
            .expect("copy_out via gateway"),
    );

    let t0 = Instant::now();
    cluster
        .leader
        .engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A')")
        .expect("insert on leader");
    let rows = read_rows_strict(&mut stream, 1, 15).await;
    let latency = t0.elapsed();
    assert_eq!(text_field(&rows[0], 5), "A");
    eprintln!("gateway relay live latency: {latency:?}");
    assert!(
        latency < Duration::from_secs(5),
        "gateway buffered the feed: {latency:?}"
    );
    drop(stream);
    cluster.proxy.shutdown().await;
}

/// SEAL and atomic COPY commit mid-feed; DELETE emits a layout-independent
/// rebaseline control row. All data rows stay in seq order.
#[tokio::test]
async fn seal_copy_and_delete_during_subscription() {
    let dir = tempfile::tempdir().expect("tempdir");
    let rcfg = ReplConfig {
        node_id: "pubsub-cluster-seal".to_string(),
        initial_role: Some(Role::Leader),
        wal_sync: WalSync::Always,
        ..Default::default()
    };
    let state = ReplState::new(dir.path().to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    // A clustered table gives SEAL a partition to work on.
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL) CLUSTER BY (sym)")
        .expect("create");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        replication: Some(Arc::clone(&state)),
        ..Default::default()
    };
    let server = pg_start(Arc::clone(&engine), cfg).await.expect("pg start");
    let addr = server.local_addr();
    let (_client, mut stream) = subscribe(addr, "").await;

    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A')")
        .expect("insert");
    // Plain SEAL keeps the partition open for tail appends, so the
    // following atomic COPY still commits normally (atomic_copy.rs F5).
    engine.execute("SEAL TABLE trades").expect("seal");
    // COPY-IN needs its own connection: `_client` is parked in COPY-OUT
    // mode by the live subscription and cannot start a second COPY.
    let writer = connect(addr).await;
    copy_in(
        &writer,
        "COPY trades FROM STDIN",
        b"2026-12-11 10:00:01\tB\n2026-12-11 10:00:02\tC\n",
    )
    .await;
    engine
        .execute("DELETE FROM trades WHERE sym = 'A'")
        .expect("delete");

    // Read the whole feed in ONE buffer: the 19-byte PGCOPY header only
    // accompanies the first row chunk, so a fresh decoder per read would
    // silently drop every row after the first.
    let rows = read_rows_strict(&mut stream, 4, 30).await;
    assert_unique_ordered(&rows);
    assert_eq!(text_field(&rows[0], 2), "I");
    assert_eq!(text_field(&rows[0], 5), "A");
    assert_eq!(text_field(&rows[1], 2), "I");
    assert_eq!(text_field(&rows[1], 5), "B");
    assert_eq!(text_field(&rows[2], 2), "I");
    assert_eq!(text_field(&rows[2], 5), "C");
    assert_eq!(
        text_field(&rows[3], 2),
        "D",
        "DELETE is a rebaseline control"
    );
    assert!(text_field(&rows[3], 3).starts_with("rebase:trades:"));

    // The WAL seq chain survived SEAL + COPY + DELETE intact.
    let wal = state.wal().expect("wal");
    assert!(wal.last_seq() >= 4);
    drop(stream);
    drop(server);
}

/// Crash after appending/publishing a batch but before the subscriber can
/// drain it: replay from the last durable cursor recovers it exactly once.
#[tokio::test]
async fn crash_mid_publish_replays_exactly_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let rcfg = ReplConfig {
        node_id: "pubsub-cluster-crash".to_string(),
        initial_role: Some(Role::Leader),
        wal_sync: WalSync::Always,
        ..Default::default()
    };
    let state = ReplState::new(dir.path().to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");

    // Publish a batch, then simulate a process crash by dropping every
    // handle and reopening the engine from its WAL on the same directory.
    for i in 0..4 {
        engine
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:00:0{i}', 'A')"
            ))
            .expect("insert");
    }
    let wal = state.wal().expect("wal");
    let durable = wal.last_seq();
    drop(wal);
    drop(engine);
    drop(state);

    let rcfg2 = ReplConfig {
        node_id: "pubsub-cluster-crash".to_string(),
        initial_role: Some(Role::Leader),
        wal_sync: WalSync::Always,
        wal_segment_bytes: 512,
        ..Default::default()
    };
    let state2 = ReplState::new(dir.path().to_path_buf(), rcfg2).expect("reopen state");
    let _ = state2.set_role(Role::Leader);
    let engine2 = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state2)),
                ..Default::default()
            },
        )
        .expect("reopen engine"),
    );
    let wal2 = state2.wal().expect("wal2");
    assert!(
        wal2.last_seq() >= durable,
        "WAL lost committed seqs on restart"
    );
    drop(wal2);

    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        replication: Some(Arc::clone(&state2)),
        ..Default::default()
    };
    let server = pg_start(Arc::clone(&engine2), cfg).await.expect("pg start");
    let addr = server.local_addr();
    // A client that saw none of the batch resumes from the first committed
    // seq after CREATE and receives each row once from the durable WAL.
    // FROM_SEQ is the last seq the client processed (CREATE at seq 1), so
    // replay resumes at seq 2 and delivers all four inserts.
    let (_sub, mut stream) = subscribe(addr, ", FROM_SEQ 1, FROM_ORDINAL 0").await;
    let rows = read_rows_strict(&mut stream, 4, 20).await;
    assert_unique_ordered(&rows);
    drop(stream);
    drop(server);
}
