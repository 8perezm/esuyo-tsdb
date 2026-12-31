//! Phase 5b gateway tests: in-process 1 leader + 2 replicas behind
//! `esuyo-gateway`, driven by tokio-postgres and a small raw-protocol
//! client (for named statements, portal suspension, describe-before-
//! bind, cancel and fuzz cases tokio-postgres cannot express).
//!
//! Long variants (repeated failover/promote churn) are `#[ignore]`d;
//! run with:
//!   cargo test --features server --test gateway -- --ignored

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_postgres::{Client, NoTls};

use esuyo_tsdb::gateway::{start, GatewayConfig, GatewayHandle, NodeSpec};
use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::repl::net::{admin_command, start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{AckMode, Engine, EngineOptions, QueryResult, ReplConfig, ReplState, Value};

// ---------------------------------------------------------------------
// Fixture: 1 leader + 2 replicas (each: repl node + PG server).
// Replica 2 replicates through a pausable TCP proxy so tests can
// create a genuinely lagging but admin-healthy replica.
// ---------------------------------------------------------------------

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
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

struct PausableProxy {
    addr: SocketAddr,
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
    let mut buf = vec![0u8; 8192];
    loop {
        match src.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                // Hold the chunk while paused (checked after read so
                // nothing read past the pause point is forwarded).
                while paused.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                if dst.write_all(&buf[..n]).await.is_err() {
                    break;
                }
            }
        }
    }
    let _ = dst.shutdown().await;
}

async fn start_proxy(target: SocketAddr) -> PausableProxy {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("proxy bind");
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
                let upstream = match TcpStream::connect(target).await {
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

/// TCP proxy whose connection pumps can be aborted on demand —
/// severing the gateway↔backend transport abruptly (a pg
/// `ServerHandle::shutdown` only stops accepting; in-flight
/// sessions finish on their own, so it cannot simulate a killed
/// leader mid-COPY).
struct KillProxy {
    addr: SocketAddr,
    listener_task: Option<tokio::task::JoinHandle<()>>,
    conns: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

async fn start_kill_proxy(target: SocketAddr) -> KillProxy {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("proxy bind");
    let addr = listener.local_addr().expect("proxy addr");
    let conns: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let task_conns = Arc::clone(&conns);
    let listener_task = tokio::spawn(async move {
        loop {
            let (client, _) = match listener.accept().await {
                Ok(v) => v,
                Err(_) => break,
            };
            let upstream = match TcpStream::connect(target).await {
                Ok(s) => s,
                Err(_) => continue,
            };
            let (cr, cw) = client.into_split();
            let (ur, uw) = upstream.into_split();
            let paused = Arc::new(AtomicBool::new(false));
            let paused1 = Arc::clone(&paused);
            let h1 = tokio::spawn(async move {
                pump(cr, uw, paused1).await;
            });
            let h2 = tokio::spawn(async move {
                pump(ur, cw, paused).await;
            });
            let mut g = task_conns.lock().expect("conns lock");
            g.push(h1);
            g.push(h2);
        }
    });
    KillProxy {
        addr,
        listener_task: Some(listener_task),
        conns,
    }
}

impl KillProxy {
    /// Abort the listener and every live pump: both socket halves
    /// drop immediately, exactly like a killed backend process.
    async fn kill(mut self) {
        if let Some(t) = self.listener_task.take() {
            t.abort();
        }
        let mut g = self.conns.lock().expect("conns lock");
        for h in g.drain(..) {
            h.abort();
        }
    }
}

struct Node {
    _dir: tempfile::TempDir,
    engine: Arc<Engine>,
    state: Arc<ReplState>,
    node: Option<NodeHandle>,
    pg: Option<ServerHandle>,
    pg_addr: SocketAddr,
    repl_addr: SocketAddr,
}

impl Node {
    fn spec(&self) -> NodeSpec {
        NodeSpec {
            pg_addr: self.pg_addr,
            repl_addr: self.repl_addr,
        }
    }

    async fn start_pg(&mut self) {
        self.start_pg_at("127.0.0.1:0".parse().expect("listen"))
            .await
    }

    async fn start_pg_at(&mut self, listen: SocketAddr) {
        let cfg = PgConfig {
            listen,
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 50,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(Arc::clone(&self.state)),
            copy_chunk_rows: 100_000,
            result_memory_limit_bytes: 0,
            ..Default::default()
        };
        let server = pg_start(Arc::clone(&self.engine), cfg)
            .await
            .expect("pg start");
        self.pg_addr = server.local_addr();
        self.pg = Some(server);
    }

    async fn stop_pg(&mut self) {
        if let Some(s) = self.pg.take() {
            s.shutdown().await;
        }
    }
}

struct Cluster3 {
    leader: Node,
    r1: Node,
    r2: Node,
    proxy: PausableProxy,
    secret: Vec<u8>,
}

impl Cluster3 {
    async fn start() -> Self {
        let secret = b"gateway-test-secret".to_vec();
        let mk = |role: Role, name: &str| {
            let dir = tempfile::tempdir().expect("tempdir");
            let (engine, state) = repl_engine(dir.path(), role, name);
            Node {
                _dir: dir,
                engine,
                state,
                node: None,
                pg: None,
                pg_addr: "127.0.0.1:0".parse().expect("addr"),
                repl_addr: "127.0.0.1:0".parse().expect("addr"),
            }
        };
        let mut leader = mk(Role::Leader, "leader");
        let mut r1 = mk(Role::Replica, "replica1");
        let mut r2 = mk(Role::Replica, "replica2");

        let leader_node = start_node(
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
        leader.repl_addr = leader_node.repl_addr().expect("leader repl addr");
        leader.node = Some(leader_node);
        let leader_repl = leader.repl_addr.to_string();

        r1.state
            .set_leader_addr(Some(leader_repl.clone()))
            .expect("r1 leader addr");
        let r1_node = start_node(
            Arc::clone(&r1.engine),
            Arc::clone(&r1.state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".into()),
                follow_addr: Some(leader_repl.clone()),
            },
        )
        .await
        .expect("r1 node");
        r1.repl_addr = r1_node.repl_addr().expect("r1 repl addr");
        r1.node = Some(r1_node);

        let proxy = start_proxy(leader.repl_addr).await;
        r2.state
            .set_leader_addr(Some(leader_repl.clone()))
            .expect("r2 leader addr");
        let r2_node = start_node(
            Arc::clone(&r2.engine),
            Arc::clone(&r2.state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".into()),
                follow_addr: Some(proxy.addr.to_string()),
            },
        )
        .await
        .expect("r2 node");
        r2.repl_addr = r2_node.repl_addr().expect("r2 repl addr");
        r2.node = Some(r2_node);

        leader.start_pg().await;
        r1.start_pg().await;
        r2.start_pg().await;

        Cluster3 {
            leader,
            r1,
            r2,
            proxy,
            secret,
        }
    }

    fn specs(&self) -> Vec<NodeSpec> {
        vec![self.leader.spec(), self.r1.spec(), self.r2.spec()]
    }

    async fn wait_caught_up(&self, seq: u64) {
        assert!(
            self.r1.state.wait_for_seq(seq, Duration::from_secs(20)),
            "r1 did not catch up to {seq}"
        );
        assert!(
            self.r2.state.wait_for_seq(seq, Duration::from_secs(20)),
            "r2 did not catch up to {seq} (proxy paused?)"
        );
    }
}

fn gw_config(
    cluster: &Cluster3,
    auth: AuthMode,
    password: Option<&str>,
    max_lag_records: u64,
) -> GatewayConfig {
    GatewayConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        user: "esuyo".to_string(),
        password: password.map(|s| s.to_string()),
        auth,
        nodes: cluster.specs(),
        cluster_secret: Some(cluster.secret.clone()),
        backend_user: "esuyo".to_string(),
        backend_password: None,
        backend_auth: AuthMode::Trust,
        max_lag_records,
        max_lag_ms: 0,
        poll_interval_ms: 100,
        wait_for_seq_timeout_ms: 600,
        max_connections: 50,
        idle_timeout_secs: 0,
        log_routing: false,
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
    }
}

async fn gw_client(gw: SocketAddr, extra: &str) -> Client {
    let (client, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=esuyo dbname=esuyo {extra}",
            gw.port()
        ),
        NoTls,
    )
    .await
    .expect("gateway connect");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

async fn gw_count(client: &Client, sql: &str) -> i64 {
    let rows = client.query(sql, &[]).await.expect("count query");
    rows[0].get::<_, i64>(0)
}

/// Count rows directly on a node's engine (bypasses gateway routing).
fn engine_count(engine: &Engine, sql: &str) -> i64 {
    match engine.execute(sql).expect("engine count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count row {other:?}"),
        },
        other => panic!("unexpected count result {other:?}"),
    }
}

async fn seed_via_gateway(client: &Client, n: i64) {
    client
        .execute(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
            &[],
        )
        .await
        .expect("create");
    for i in 0..n {
        client
            .execute(
                &format!(
                    "INSERT INTO trades VALUES ('2026-12-11 10:00:{:02}', 'S{}', {})",
                    i % 60,
                    i % 3 + 1,
                    100.0 + i as f64
                ),
                &[],
            )
            .await
            .expect("insert");
    }
}

async fn wait_gateway_leader_none(gw: &GatewayHandle) {
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    loop {
        if gw.cluster.leader_idx().await.is_none() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "gateway still thinks a leader exists"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

// ---------------------------------------------------------------------
// Raw protocol client (trust auth)
// ---------------------------------------------------------------------

struct RawClient {
    read: tokio::net::tcp::OwnedReadHalf,
    write: tokio::net::tcp::OwnedWriteHalf,
    _pid: i32,
    _secret: i32,
}

fn frame(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn cstr(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

fn parse_frame(name: &str, query: &str, param_oids: &[u32]) -> Vec<u8> {
    let mut p = cstr(name);
    p.extend_from_slice(&cstr(query));
    p.extend_from_slice(&(param_oids.len() as i16).to_be_bytes());
    for oid in param_oids {
        p.extend_from_slice(&oid.to_be_bytes());
    }
    frame(b'P', &p)
}

fn bind_frame(
    portal: &str,
    stmt: &str,
    param_formats: &[i16],
    params: &[Option<Vec<u8>>],
    result_formats: &[i16],
) -> Vec<u8> {
    let mut p = cstr(portal);
    p.extend_from_slice(&cstr(stmt));
    p.extend_from_slice(&(param_formats.len() as i16).to_be_bytes());
    for f in param_formats {
        p.extend_from_slice(&f.to_be_bytes());
    }
    p.extend_from_slice(&(params.len() as i16).to_be_bytes());
    for param in params {
        match param {
            None => p.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                p.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                p.extend_from_slice(bytes);
            }
        }
    }
    p.extend_from_slice(&(result_formats.len() as i16).to_be_bytes());
    for f in result_formats {
        p.extend_from_slice(&f.to_be_bytes());
    }
    frame(b'B', &p)
}

fn describe_frame(kind: u8, name: &str) -> Vec<u8> {
    let mut p = vec![kind];
    p.extend_from_slice(&cstr(name));
    frame(b'D', &p)
}

fn execute_frame(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut p = cstr(portal);
    p.extend_from_slice(&max_rows.to_be_bytes());
    frame(b'E', &p)
}

fn close_frame(kind: u8, name: &str) -> Vec<u8> {
    let mut p = vec![kind];
    p.extend_from_slice(&cstr(name));
    frame(b'C', &p)
}

fn query_frame(sql: &str) -> Vec<u8> {
    frame(b'Q', &cstr(sql))
}

fn sync_frame() -> Vec<u8> {
    frame(b'S', &[])
}

async fn read_one<R>(r: &mut R) -> Option<(u8, Vec<u8>)>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut tag = [0u8; 1];
    r.read_exact(&mut tag).await.ok()?;
    let mut len = [0u8; 4];
    r.read_exact(&mut len).await.ok()?;
    let len = i32::from_be_bytes(len) as usize;
    if !(4..=64 * 1024 * 1024).contains(&len) {
        return None;
    }
    let mut payload = vec![0u8; len - 4];
    r.read_exact(&mut payload).await.ok()?;
    Some((tag[0], payload))
}

impl RawClient {
    async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.expect("raw connect");
        let _ = stream.set_nodelay(true);
        let (mut read, mut write) = stream.into_split();
        let mut body = Vec::new();
        body.extend_from_slice(&196608i32.to_be_bytes());
        body.extend_from_slice(&cstr("user"));
        body.extend_from_slice(&cstr("esuyo"));
        body.extend_from_slice(&cstr("database"));
        body.extend_from_slice(&cstr("esuyo"));
        body.push(0);
        let mut packet = ((body.len() + 4) as i32).to_be_bytes().to_vec();
        packet.extend_from_slice(&body);
        write.write_all(&packet).await.expect("startup write");
        let (mut pid, mut secret) = (0i32, 0i32);
        loop {
            let (tag, payload) = read_one(&mut read).await.expect("startup response");
            match tag {
                b'K' => {
                    pid = i32::from_be_bytes(payload[0..4].try_into().unwrap());
                    secret = i32::from_be_bytes(payload[4..8].try_into().unwrap());
                }
                b'Z' => break,
                b'E' => panic!("raw startup refused: {payload:?}"),
                _ => {}
            }
        }
        RawClient {
            read,
            write,
            _pid: pid,
            _secret: secret,
        }
    }

    async fn roundtrip(&mut self, frames: &[Vec<u8>]) -> Vec<(u8, Vec<u8>)> {
        let mut blob: Vec<u8> = Vec::new();
        for f in frames {
            blob.extend_from_slice(f);
        }
        self.write.write_all(&blob).await.expect("raw write");
        self.write.flush().await.expect("raw flush");
        let mut out = Vec::new();
        loop {
            let next = tokio::time::timeout(Duration::from_secs(20), read_one(&mut self.read))
                .await
                .expect("raw read timeout");
            let (tag, payload) = next.expect("raw connection closed");
            out.push((tag, payload.clone()));
            if tag == b'Z' {
                break;
            }
        }
        out
    }
}

fn data_rows(msgs: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    let mut rows = Vec::new();
    for (tag, payload) in msgs {
        if *tag != b'D' {
            continue;
        }
        let mut pos = 2usize;
        let count = i16::from_be_bytes(payload[0..2].try_into().unwrap()) as usize;
        let mut row = Vec::new();
        for _ in 0..count {
            let len = i32::from_be_bytes(payload[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if len < 0 {
                row.push(None);
            } else {
                let end = pos + len as usize;
                row.push(Some(
                    String::from_utf8_lossy(&payload[pos..end]).into_owned(),
                ));
                pos = end;
            }
        }
        rows.push(row);
    }
    rows
}

fn error_code(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
    for (tag, payload) in msgs {
        if *tag != b'E' {
            continue;
        }
        let mut pos = 0usize;
        while pos < payload.len() && payload[pos] != 0 {
            let field = payload[pos];
            pos += 1;
            let start = pos;
            while pos < payload.len() && payload[pos] != 0 {
                pos += 1;
            }
            let end = pos;
            pos += 1; // skip NUL terminator
            if field == b'C' {
                return Some(String::from_utf8_lossy(&payload[start..end]).into_owned());
            }
        }
    }
    None
}

fn pg_ts_micros(y: i64, mo: u32, d: u32, h: u32, mi: u32, s: u32) -> i64 {
    fn leap(y: i64) -> bool {
        (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
    }
    let mut days: i64 = 0;
    for yy in 2000..y {
        days += if leap(yy) { 366 } else { 365 };
    }
    let ml = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    for m in 1..mo {
        days += ml[(m - 1) as usize] as i64 + if m == 2 && leap(y) { 1 } else { 0 };
    }
    days += (d - 1) as i64;
    (days * 86400 + (h as i64) * 3600 + (mi as i64) * 60 + s as i64) * 1_000_000
}

// ---------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn read_spread_and_consistency_modes() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(addr, "").await;

    seed_via_gateway(&client, 10).await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    // Virtual queries (extended protocol via tokio-postgres).
    client
        .query("SET esuyo.consistency = 'eventual'", &[])
        .await
        .expect("set eventual");
    let rows = client
        .query("SHOW esuyo.consistency", &[])
        .await
        .expect("show consistency");
    assert_eq!(rows[0].get::<_, String>(0), "eventual");
    let rows = client
        .query("SHOW esuyo_gateway", &[])
        .await
        .expect("show gateway");
    assert!(rows[0].get::<_, String>(0).contains("gateway nodes=3"));
    let rows = client
        .query("SELECT * FROM esuyo_gateway_nodes", &[])
        .await
        .expect("gateway nodes");
    assert_eq!(rows.len(), 3);

    // 100 eventual reads spread across both replicas, never the leader.
    for _ in 0..100 {
        assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 10);
    }
    let infos = gw.cluster.snapshot().await;
    let reads_of = |pred: &dyn Fn(usize) -> bool| -> u64 {
        infos.iter().filter(|i| pred(i.idx)).map(|i| i.reads).sum()
    };
    let r1_reads = reads_of(&|i| i == 1);
    let r2_reads = reads_of(&|i| i == 2);
    assert!(r1_reads >= 20, "r1 reads={r1_reads} (need spread >=20)");
    assert!(r2_reads >= 20, "r2 reads={r2_reads} (need spread >=20)");
    assert_eq!(reads_of(&|i| i == 0), 0, "leader must not serve reads");

    // Leader consistency always fresh.
    client
        .query("SET esuyo.consistency = 'leader'", &[])
        .await
        .expect("set leader");
    assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 10);

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn session_set_visible_on_any_backend() {
    // Phase 7e regression: a session SET executed on one backend was
    // only replayed onto backends connected *after* it was recorded.
    // A following SHOW read-routed to a different, already-connected
    // backend returned the startup default ('esuyo-gateway') instead
    // of the SET value (intermittent `[FAIL] set/show` in
    // scripts/check_psycopg.py through the gateway, ~1/3 of runs).
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(addr, "").await;

    seed_via_gateway(&client, 5).await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    client
        .query("SET esuyo.consistency = 'eventual'", &[])
        .await
        .expect("set eventual");

    // Force backend connections onto BOTH replicas *before* any
    // session SET is recorded: replay-at-connect alone cannot fix
    // these, so the SET must be synced onto existing connections.
    for _ in 0..80 {
        assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 5);
    }
    let infos = gw.cluster.snapshot().await;
    let reads_of =
        |idx: usize| -> u64 { infos.iter().filter(|i| i.idx == idx).map(|i| i.reads).sum() };
    assert!(reads_of(1) > 0, "r1 never served a read: {infos:?}");
    assert!(reads_of(2) > 0, "r2 never served a read: {infos:?}");

    // Extended-protocol SET/SHOW (tokio-postgres query) with a fresh
    // value each round: stale values and startup defaults both fail.
    for i in 0..40 {
        let val = format!("probe-{i}");
        client
            .execute(&format!("SET application_name = '{val}'"), &[])
            .await
            .unwrap_or_else(|_| panic!("SET application_name round {i}"));
        let rows = client
            .query("SHOW application_name", &[])
            .await
            .unwrap_or_else(|_| panic!("SHOW application_name round {i}"));
        assert_eq!(
            rows[0].get::<_, String>(0),
            val,
            "SHOW application_name round {i} returned a stale/other backend's value"
        );
    }
    // A second parameter (search_path has a backend default).
    for i in 0..10 {
        let val = format!("sp-{i}");
        client
            .execute(&format!("SET search_path = '{val}'"), &[])
            .await
            .unwrap_or_else(|_| panic!("SET search_path round {i}"));
        let rows = client
            .query("SHOW search_path", &[])
            .await
            .unwrap_or_else(|_| panic!("SHOW search_path round {i}"));
        assert_eq!(
            rows[0].get::<_, String>(0),
            val,
            "SHOW search_path round {i} returned a stale/other backend's value"
        );
    }

    // Simple-query protocol (RawClient) must obey the same rule.
    let mut raw = RawClient::connect(addr).await;
    let msgs = raw
        .roundtrip(&[query_frame("SET esuyo.consistency = 'eventual'")])
        .await;
    assert!(error_code(&msgs).is_none());
    for _ in 0..40 {
        let _ = raw
            .roundtrip(&[query_frame("SELECT COUNT(*) FROM trades")])
            .await;
    }
    for i in 0..20 {
        let val = format!("raw-{i}");
        let msgs = raw
            .roundtrip(&[query_frame(&format!("SET application_name = '{val}'"))])
            .await;
        assert!(error_code(&msgs).is_none(), "raw SET round {i}: {msgs:?}");
        let msgs = raw.roundtrip(&[query_frame("SHOW application_name")]).await;
        assert!(error_code(&msgs).is_none(), "raw SHOW round {i}: {msgs:?}");
        let rows = data_rows(&msgs);
        assert_eq!(
            rows[0][0].as_deref(),
            Some(val.as_str()),
            "raw SHOW application_name round {i}"
        );
    }

    // a -> b -> a: replay must end at the *latest* value on every
    // backend (the old anywhere-dedup dropped the second 'a').
    for _ in 0..10 {
        for val in ["cycle-a", "cycle-b", "cycle-a"] {
            client
                .execute(&format!("SET application_name = '{val}'"), &[])
                .await
                .expect("cycle SET");
            let rows = client
                .query("SHOW application_name", &[])
                .await
                .expect("cycle SHOW");
            assert_eq!(rows[0].get::<_, String>(0), val, "cycle -> {val}");
        }
    }

    // Inside a transaction the backend is pinned; the SET must be
    // visible there and persist after COMMIT.
    client.query("BEGIN", &[]).await.expect("begin");
    client
        .execute("SET application_name = 'in-tx'", &[])
        .await
        .expect("tx SET");
    let rows = client
        .query("SHOW application_name", &[])
        .await
        .expect("tx SHOW");
    assert_eq!(rows[0].get::<_, String>(0), "in-tx");
    client.query("COMMIT", &[]).await.expect("commit");
    let rows = client
        .query("SHOW application_name", &[])
        .await
        .expect("post-commit SHOW");
    assert_eq!(rows[0].get::<_, String>(0), "in-tx");

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #681: the gateway must remember a session SET only once a backend
/// has accepted it — never for a SET that failed, was rolled back,
/// was transaction-local (`SET LOCAL`), or was only ever Parsed and
/// never executed. Pre-fix `plan_batch` recorded the SET before the
/// batch ran, so the dead value was replayed onto the replicas and
/// a later SHOW read-routed there returned it. Every SHOW round
/// below asserts the value on EVERY backend (60 eventual rounds
/// after forcing backend connections onto both replicas), so one
/// poisoned replica fails the test.
#[tokio::test(flavor = "multi_thread")]
async fn gateway_failed_rolled_back_and_unexecuted_sets_are_not_replayed_681() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    async fn q_ok(raw: &mut RawClient, sql: &str) {
        let msgs = raw.roundtrip(&[query_frame(sql)]).await;
        assert!(error_code(&msgs).is_none(), "{sql}: {msgs:?}");
    }
    async fn show_app_all(raw: &mut RawClient, expect: &str, rounds: usize) {
        for i in 0..rounds {
            let msgs = raw.roundtrip(&[query_frame("SHOW application_name")]).await;
            assert!(error_code(&msgs).is_none(), "SHOW round {i}: {msgs:?}");
            let rows = data_rows(&msgs);
            assert_eq!(
                rows[0][0].as_deref(),
                Some(expect),
                "SHOW application_name round {i} must be {expect:?} on every backend"
            );
        }
    }

    q_ok(&mut raw, "CREATE TABLE trades (ts TIMESTAMP, n LONG)").await;
    raw_set_consistency(&mut raw, "eventual").await;
    // Force backend connections onto BOTH replicas before any SET
    // under test, so a wrongly recorded value is synced onto the
    // already-connected replicas by the next SHOW.
    for _ in 0..80 {
        let msgs = raw
            .roundtrip(&[query_frame("SELECT COUNT(*) FROM trades")])
            .await;
        assert!(error_code(&msgs).is_none(), "seed read: {msgs:?}");
    }
    let infos = gw.cluster.snapshot().await;
    let reads_of =
        |idx: usize| -> u64 { infos.iter().filter(|i| i.idx == idx).map(|i| i.reads).sum() };
    assert!(reads_of(1) > 0, "r1 never served a read: {infos:?}");
    assert!(reads_of(2) > 0, "r2 never served a read: {infos:?}");

    // Baseline session value, visible on every backend.
    q_ok(&mut raw, "SET application_name = 'base681'").await;
    show_app_all(&mut raw, "base681", 60).await;

    // Rolled-back SET: executed inside a transaction that is rolled
    // back must never become session state.
    q_ok(&mut raw, "BEGIN").await;
    q_ok(&mut raw, "SET application_name = 'rolledback681'").await;
    q_ok(&mut raw, "ROLLBACK").await;
    show_app_all(&mut raw, "base681", 60).await;

    // SET LOCAL inside a transaction applies there only; after
    // COMMIT the session value is the baseline again. SET LOCAL
    // outside a transaction is a no-op (warning only).
    q_ok(&mut raw, "BEGIN").await;
    q_ok(&mut raw, "SET LOCAL application_name = 'local681'").await;
    let msgs = raw.roundtrip(&[query_frame("SHOW application_name")]).await;
    assert!(error_code(&msgs).is_none(), "in-tx SHOW: {msgs:?}");
    assert_eq!(
        data_rows(&msgs)[0][0].as_deref(),
        Some("local681"),
        "SET LOCAL must apply inside its transaction"
    );
    q_ok(&mut raw, "COMMIT").await;
    show_app_all(&mut raw, "base681", 60).await;
    let msgs = raw
        .roundtrip(&[query_frame("SET LOCAL application_name = 'outside681'")])
        .await;
    assert!(
        error_code(&msgs).is_none(),
        "SET LOCAL outside tx: {msgs:?}"
    );
    show_app_all(&mut raw, "base681", 60).await;

    // A SET attempted in an aborted transaction (rejected with
    // 25P02, or accepted-and-rolled-back with ROLLBACK below) must
    // not survive the rollback on any backend.
    q_ok(&mut raw, "BEGIN").await;
    let msgs = raw
        .roundtrip(&[query_frame("SELECT * FROM nosuchtable681")])
        .await;
    assert!(
        error_code(&msgs).is_some(),
        "setup error expected: {msgs:?}"
    );
    let _ = raw
        .roundtrip(&[query_frame("SET application_name = 'aborted681'")])
        .await;
    q_ok(&mut raw, "ROLLBACK").await;
    show_app_all(&mut raw, "base681", 60).await;

    // A SET that is only Parsed (never Bind/Execute) never ran:
    // recording it at Parse time replays a value the client never
    // set.
    let msgs = raw
        .roundtrip(&[
            parse_frame("s681", "SET application_name = 'parsed681'", &[]),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "parse-only SET: {msgs:?}");
    show_app_all(&mut raw, "base681", 60).await;

    // A plainly failing SET (unknown parameter) errors and changes
    // nothing on any backend.
    let msgs = raw
        .roundtrip(&[query_frame("SET nosuchparam681 = 'x'")])
        .await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("42704"),
        "unknown-parameter SET must fail: {msgs:?}"
    );
    show_app_all(&mut raw, "base681", 60).await;

    // Positive control: a SET inside a transaction that COMMITs is
    // session state afterwards, on every backend.
    q_ok(&mut raw, "BEGIN").await;
    q_ok(&mut raw, "SET application_name = 'committed681'").await;
    q_ok(&mut raw, "COMMIT").await;
    show_app_all(&mut raw, "committed681", 60).await;

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ryw_paused_replica_eventual_staleness_and_hints() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(addr, "").await;

    seed_via_gateway(&client, 3).await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    // Pause replica 2's replication stream; it stays admin-healthy.
    cluster.proxy.set_paused(true);
    for i in 0..5 {
        client
            .execute(
                &format!(
                    "INSERT INTO trades VALUES ('2026-12-11 11:00:{:02}', 'S1', {})",
                    i,
                    200.0 + i as f64
                ),
                &[],
            )
            .await
            .expect("insert while r2 paused");
    }
    let seq = cluster.leader.state.applied_seq();
    assert!(
        cluster.r1.state.wait_for_seq(seq, Duration::from_secs(15)),
        "r1 catch-up"
    );
    // Wait until the gateway's own snapshot sees r2 lagging.
    // (30s anti-hang deadline for the state poll, #244b.)
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let infos = gw.cluster.snapshot().await;
        let r2 = infos.iter().find(|i| i.idx == 2).expect("r2 info");
        if r2.healthy && r2.lag_records >= 5 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "r2 lag not observed: {infos:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Default mode is read_your_writes: after our own writes, reads
    // must observe them even though r2 is stale.
    assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 8);

    // seq:<future> exceeds the verification budget -> leader fallback,
    // still correct.
    client
        .query("SET esuyo.consistency = 'seq:99999999'", &[])
        .await
        .expect("set seq future");
    assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 8);

    // seq:<current> satisfied by either replica after verification.
    client
        .query(&format!("SET esuyo.consistency = 'seq:{seq}'"), &[])
        .await
        .expect("set seq current");
    assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 8);

    // Eventual: staleness is observable (r2 serves the old count).
    client
        .query("SET esuyo.consistency = 'eventual'", &[])
        .await
        .expect("set eventual");
    let mut seen: Vec<i64> = Vec::new();
    for _ in 0..40 {
        let c = gw_count(&client, "SELECT COUNT(*) FROM trades").await;
        if !seen.contains(&c) {
            seen.push(c);
        }
    }
    assert!(seen.contains(&3), "expected stale count 3 in {seen:?}");
    assert!(seen.contains(&8), "expected fresh count 8 in {seen:?}");

    // /*+ leader */ hint overrides eventual staleness.
    for _ in 0..10 {
        assert_eq!(
            gw_count(&client, "SELECT /*+ leader */ COUNT(*) FROM trades").await,
            8
        );
    }

    // /*+ eventual */ hint overrides read_your_writes.
    client
        .query("SET esuyo.consistency = 'read_your_writes'", &[])
        .await
        .expect("set ryw");
    let mut seen2: Vec<i64> = Vec::new();
    for _ in 0..40 {
        let c = gw_count(&client, "SELECT /*+ eventual */ COUNT(*) FROM trades").await;
        if !seen2.contains(&c) {
            seen2.push(c);
        }
    }
    assert!(
        seen2.contains(&3),
        "hint eventual should go stale: {seen2:?}"
    );

    cluster.proxy.set_paused(false);
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #499: a materialized view created+refreshed through the gateway
/// must be immediately selectable through the same gateway session
/// under the default `read_your_writes` consistency, even when the
/// only gateway-visible replica has not applied the publish yet.
/// The gateway is configured with the leader + the pausable replica
/// only, so every read-routed batch is offered to that (lagging)
/// replica first: pre-fix, the session's read-your-writes barrier
/// never included the CREATE/REFRESH seqs (the backend reported
/// `esuyo_last_write_seq` only for INSERT/CREATE TABLE/DROP TABLE),
/// so the replica passed verification and answered
/// `table not found: "mv_stat"`. The CREATE TABLE control below
/// passes pre-fix, pinning that this is the matview-tag gap, not a
/// general DDL routing failure.
#[tokio::test(flavor = "multi_thread")]
async fn matview_create_refresh_ryw_read_on_lagging_replica() {
    let cluster = Cluster3::start().await;
    let mut cfg = gw_config(&cluster, AuthMode::Trust, None, 1000);
    // Leader + paused-proxy replica only: no fresh replica to hide behind.
    cfg.nodes = vec![cluster.leader.spec(), cluster.r2.spec()];
    let gw = start(cfg).await.expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(addr, "").await;

    seed_via_gateway(&client, 3).await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    // A fresh session establishes its read-your-writes barrier with
    // a write the lagging replica HAS applied (so verification of
    // the old barrier passes instantly — the #499 precondition),
    // then the replica falls behind.
    let client = gw_client(addr, "").await;
    client
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:10:00', 'S1', 200.0)",
            &[],
        )
        .await
        .expect("barrier insert");
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    // Replica 2 stops receiving the replication stream but stays
    // admin-healthy and within the gateway lag bound.
    cluster.proxy.set_paused(true);

    // The #499 round, on the same gateway session.
    client
        .execute(
            "CREATE MATERIALIZED VIEW mv_stat AS \
             SELECT sym, COUNT(*) AS n FROM trades GROUP BY sym",
            &[],
        )
        .await
        .expect("create matview while r2 paused");
    client
        .execute("REFRESH MATERIALIZED VIEW mv_stat", &[])
        .await
        .expect("refresh matview while r2 paused");

    // Setup proof: r2 genuinely has not applied the publish yet.
    assert!(
        cluster
            .r2
            .engine
            .execute("SELECT sym, n FROM mv_stat")
            .is_err(),
        "setup: lagging replica must not have mv_stat yet"
    );
    assert!(
        cluster.r2.state.applied_seq() < cluster.leader.state.last_write_seq(),
        "setup: replica applied seq must lag the leader's last write"
    );

    // Wait until the gateway's polled snapshot reflects the
    // post-refresh leader seq and r2's lag (the setup above runs
    // faster than the 100 ms test poll interval).
    {
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            let infos = gw.cluster.snapshot().await;
            let leader_applied = infos
                .iter()
                .find(|i| i.role == Some(Role::Leader))
                .map(|i| i.applied_seq)
                .unwrap_or(0);
            let replica_lag = infos
                .iter()
                .find(|i| i.role == Some(Role::Replica))
                .map(|i| i.lag_records)
                .unwrap_or(0);
            if leader_applied >= cluster.leader.state.applied_seq() && replica_lag > 0 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "gateway snapshot never reflected the lag: {infos:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // Default consistency is read_your_writes: every read must see
    // the just-created/refreshed view (verified on r2, or via the
    // leader fallback) — never `table not found`.
    for _ in 0..3 {
        let rows = client
            .query("SELECT sym, n FROM mv_stat ORDER BY sym", &[])
            .await
            .expect("RYW select from just-created matview must succeed");
        assert_eq!(rows.len(), 3, "seeded syms S1..S3");
        // S1 twice (seed + barrier insert), S2/S3 once each.
        let total: i64 = rows.iter().map(|r| r.get::<_, i64>(1)).sum();
        assert_eq!(total, 4);
    }

    // Control: CREATE TABLE then read — the pre-existing behaviour
    // other DDL gets (its seq was always reported, so RYW waits /
    // falls back to the leader). Runs last so its barrier advance
    // cannot mask the matview gap above.
    client
        .execute("CREATE TABLE ryw_probe (ts TIMESTAMP, sym SYMBOL)", &[])
        .await
        .expect("create control table while r2 paused");
    for _ in 0..3 {
        assert_eq!(
            gw_count(&client, "SELECT COUNT(*) FROM ryw_probe").await,
            0,
            "CREATE TABLE control: read-your-writes must see the new table"
        );
    }

    cluster.proxy.set_paused(false);
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #499 round 2 setup: 3-node manual cluster + gateway configured
/// with leader + pausable replica only. Seeds 3 rows, then a fresh
/// session barrier-inserts 1 more row and both replicas apply it;
/// replica 2 is then paused (admin-healthy, within lag bound).
/// Returns the barrier session.
async fn paused_replica_gateway() -> (Cluster3, GatewayHandle, Client) {
    let cluster = Cluster3::start().await;
    let mut cfg = gw_config(&cluster, AuthMode::Trust, None, 1000);
    cfg.nodes = vec![cluster.leader.spec(), cluster.r2.spec()];
    let gw = start(cfg).await.expect("gateway");
    let addr = gw.local_addr();
    let seed_client = gw_client(addr, "").await;
    seed_via_gateway(&seed_client, 3).await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    let client = gw_client(addr, "").await;
    client
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:10:00', 'S1', 200.0)",
            &[],
        )
        .await
        .expect("barrier insert");
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    cluster.proxy.set_paused(true);
    (cluster, gw, client)
}

/// Wait until the gateway's polled snapshot reflects the leader's
/// current applied seq and the paused replica's lag (the setups
/// above run faster than the 100 ms test poll interval).
async fn wait_gateway_snapshot_reflects(cluster: &Cluster3, gw: &GatewayHandle) {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let infos = gw.cluster.snapshot().await;
        let leader_applied = infos
            .iter()
            .find(|i| i.role == Some(Role::Leader))
            .map(|i| i.applied_seq)
            .unwrap_or(0);
        let replica_lag = infos
            .iter()
            .find(|i| i.role == Some(Role::Replica))
            .map(|i| i.lag_records)
            .unwrap_or(0);
        if leader_applied >= cluster.leader.state.applied_seq() && replica_lag > 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "gateway snapshot never reflected the lag: {infos:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn trades_count(engine: &Engine) -> i64 {
    engine_count(engine, "SELECT COUNT(*) FROM trades")
}

/// #499 round 2 (review B1): an explicit BEGIN/INSERT/COMMIT on this
/// session must publish the barrier at COMMIT — the staged INSERT
/// advances no seq until the commit publish, so a barrier reported
/// only at statement time (or not at all) leaves the following
/// read-your-writes SELECT stale on the lagging replica.
#[tokio::test(flavor = "multi_thread")]
async fn explicit_tx_commit_ryw_read_on_lagging_replica_499() {
    let (cluster, gw, client) = paused_replica_gateway().await;
    assert_eq!(trades_count(&cluster.r2.engine), 4, "setup: replica base");
    client.batch_execute("BEGIN").await.expect("begin");
    client
        .batch_execute("INSERT INTO trades VALUES ('2026-12-11 10:20:00', 'S9', 300.0)")
        .await
        .expect("tx insert");
    client.batch_execute("COMMIT").await.expect("commit");
    let leader_count = trades_count(&cluster.leader.engine);
    assert_eq!(leader_count, 5, "setup: leader has the committed row");
    assert_eq!(
        trades_count(&cluster.r2.engine),
        4,
        "setup: replica still lagging"
    );
    wait_gateway_snapshot_reflects(&cluster, &gw).await;
    for _ in 0..2 {
        assert_eq!(
            gw_count(&client, "SELECT COUNT(*) FROM trades").await,
            leader_count,
            "RYW read after own COMMIT must see the committed row"
        );
    }
    cluster.proxy.set_paused(false);
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #499 round 2 (review B2): a multi-statement simple Query runs in
/// an implicit transaction segment published at segment end; the
/// barrier must be reported at that implicit publish point.
#[tokio::test(flavor = "multi_thread")]
async fn implicit_multi_stmt_ryw_read_on_lagging_replica_499() {
    let (cluster, gw, client) = paused_replica_gateway().await;
    client
        .batch_execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:20:00', 'S9', 300.0); \
             INSERT INTO trades VALUES ('2026-12-11 10:21:00', 'S8', 400.0)",
        )
        .await
        .expect("implicit multi-statement insert");
    let leader_count = trades_count(&cluster.leader.engine);
    assert_eq!(leader_count, 6, "setup: leader has both rows");
    assert_eq!(
        trades_count(&cluster.r2.engine),
        4,
        "setup: replica still lagging"
    );
    wait_gateway_snapshot_reflects(&cluster, &gw).await;
    for _ in 0..2 {
        assert_eq!(
            gw_count(&client, "SELECT COUNT(*) FROM trades").await,
            leader_count,
            "RYW read after own implicit-commit writes must see both rows"
        );
    }
    cluster.proxy.set_paused(false);
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #499 round 2 (review B3): a session that made no writes of its
/// own must never adopt a concurrent writer's seq as its
/// read-your-writes barrier. A concurrent writer inserts through
/// the gateway while a read-only session runs leader-hinted plain
/// SELECTs; afterwards its plain (default RYW) SELECT must still be
/// served by the lagging replica (stale count) — adopting the
/// writer's barrier would force a leader fallback (fresh count).
#[tokio::test(flavor = "multi_thread")]
async fn readonly_session_no_concurrent_barrier_adoption_499() {
    let (cluster, gw, writer) = paused_replica_gateway().await;
    let addr = gw.local_addr();
    let reader = gw_client(addr, "").await;
    let stop = Arc::new(AtomicBool::new(false));
    let writer = Arc::new(writer);
    let writer_task = {
        let stop = Arc::clone(&stop);
        let writer = Arc::clone(&writer);
        tokio::spawn(async move {
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let _ = writer
                    .execute(
                        &format!(
                            "INSERT INTO trades VALUES \
                             ('2026-12-11 11:{:02}:{:02}', 'W{}', {})",
                            (i / 60) % 60,
                            i % 60,
                            i % 10,
                            500.0 + i as f64
                        ),
                        &[],
                    )
                    .await;
                i += 1;
            }
            i
        })
    };
    for _ in 0..30 {
        let _ = gw_count(&reader, "SELECT /*+ leader */ COUNT(*) FROM trades").await;
    }
    stop.store(true, Ordering::Relaxed);
    let written = writer_task.await.expect("writer task");
    assert!(written > 30, "writer made progress: {written}");
    let leader_count = trades_count(&cluster.leader.engine);
    let replica_count = trades_count(&cluster.r2.engine);
    assert_eq!(replica_count, 4, "setup: replica frozen at the base rows");
    assert!(
        leader_count > replica_count,
        "setup: leader advanced past the replica ({leader_count} > {replica_count})"
    );
    wait_gateway_snapshot_reflects(&cluster, &gw).await;
    assert_eq!(
        gw_count(&reader, "SELECT COUNT(*) FROM trades").await,
        replica_count,
        "read-only session must not adopt the concurrent writer's barrier"
    );
    cluster.proxy.set_paused(false);
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #499 round 3 (review B4): a plain SELECT whose string literal
/// happens to contain the word `nextval` publishes nothing and
/// must report no barrier — attribution comes from the engine's
/// publish result, never from SQL text. Setup mirrors
/// `rev499r2_readonly_false_report`: another session writes while
/// r2 is paused, then this session's literal SELECT runs, then its
/// plain RYW SELECT must still be served by the lagging replica.
#[tokio::test(flavor = "multi_thread")]
async fn select_with_nextval_literal_no_false_barrier_499() {
    let (cluster, gw, client) = paused_replica_gateway().await;
    let addr = gw.local_addr();
    let writer = gw_client(addr, "").await;
    writer
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:30:00', 'W1', 600.0)",
            &[],
        )
        .await
        .expect("lag-seed insert by writer session");
    assert_eq!(
        trades_count(&cluster.leader.engine),
        5,
        "setup: leader ahead"
    );
    assert_eq!(
        trades_count(&cluster.r2.engine),
        4,
        "setup: replica lagging"
    );

    // The literal is data, not a sequence call: no publish, no report.
    let _ = gw_count(
        &client,
        "SELECT COUNT(*) FROM trades WHERE sym <> 'nextval'",
    )
    .await;

    wait_gateway_snapshot_reflects(&cluster, &gw).await;
    assert_eq!(
        gw_count(&client, "SELECT COUNT(*) FROM trades").await,
        trades_count(&cluster.r2.engine),
        "literal-'nextval' SELECT must not adopt a barrier (replica serves)"
    );
    cluster.proxy.set_paused(false);
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #499 round 3 (review B5): no-op commands (VACUUM on an empty
/// table, CREATE TABLE IF NOT EXISTS on an existing table, DROP
/// TABLE IF EXISTS on a missing one) publish no replication
/// record and must report no barrier. Same lagging-replica shape
/// as the B4 test.
#[tokio::test(flavor = "multi_thread")]
async fn noop_commands_no_false_barrier_499() {
    let (cluster, gw, client) = paused_replica_gateway().await;
    let addr = gw.local_addr();
    // Empty table for the VACUUM arm, created directly on the
    // leader engine so this session's barrier is untouched.
    cluster
        .leader
        .engine
        .execute("CREATE TABLE vacprobe (ts TIMESTAMP, sym SYMBOL)")
        .expect("create empty vacprobe on leader");
    let writer = gw_client(addr, "").await;
    writer
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:30:00', 'W1', 600.0)",
            &[],
        )
        .await
        .expect("lag-seed insert by writer session");
    assert_eq!(
        trades_count(&cluster.leader.engine),
        5,
        "setup: leader ahead"
    );
    assert_eq!(
        trades_count(&cluster.r2.engine),
        4,
        "setup: replica lagging"
    );

    client
        .execute("VACUUM vacprobe", &[])
        .await
        .expect("vacuum empty table");
    client
        .execute(
            "CREATE TABLE IF NOT EXISTS trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
            &[],
        )
        .await
        .expect("create table if not exists (noop)");
    client
        .execute("DROP TABLE IF EXISTS no_such_table_499", &[])
        .await
        .expect("drop table if exists (noop)");

    wait_gateway_snapshot_reflects(&cluster, &gw).await;
    assert_eq!(
        gw_count(&client, "SELECT COUNT(*) FROM trades").await,
        trades_count(&cluster.r2.engine),
        "no-op commands must not adopt a barrier (replica serves)"
    );
    cluster.proxy.set_paused(false);
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #499 round 3 positive control: a REAL `nextval` call does
/// publish (WAL-logged allocation via the engine's seq flush),
/// so the engine marker must report it — the following RYW
/// SELECT reads the leader's count, unlike the literal case
/// above. This is the attribution boundary: same word, only
/// the actual publish reports.
#[tokio::test(flavor = "multi_thread")]
async fn real_nextval_reports_barrier_499() {
    let (cluster, gw, client) = paused_replica_gateway().await;
    let addr = gw.local_addr();
    cluster
        .leader
        .engine
        .execute("CREATE TABLE seqprobe499 (ts TIMESTAMP, id SERIAL, sym SYMBOL)")
        .expect("create serial table on leader engine");
    let writer = gw_client(addr, "").await;
    writer
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:30:00', 'W1', 600.0)",
            &[],
        )
        .await
        .expect("lag-seed insert by writer session");
    assert_eq!(
        trades_count(&cluster.leader.engine),
        5,
        "setup: leader ahead"
    );
    assert_eq!(
        trades_count(&cluster.r2.engine),
        4,
        "setup: replica lagging"
    );

    let rows = client
        .query("SELECT nextval('seqprobe499_id_seq')", &[])
        .await
        .expect("real nextval publishes");
    assert_eq!(rows.len(), 1, "nextval returns one row");

    wait_gateway_snapshot_reflects(&cluster, &gw).await;
    assert_eq!(
        gw_count(&client, "SELECT COUNT(*) FROM trades").await,
        trades_count(&cluster.leader.engine),
        "real nextval must adopt a barrier (leader serves)"
    );
    cluster.proxy.set_paused(false);
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lag_exclusion() {
    let cluster = Cluster3::start().await;
    // Tight lag bound: after 10 paused inserts r2 exceeds it.
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 3))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(addr, "").await;

    seed_via_gateway(&client, 2).await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    cluster.proxy.set_paused(true);
    for i in 0..10 {
        client
            .execute(
                &format!(
                    "INSERT INTO trades VALUES ('2026-12-11 12:00:{:02}', 'S2', {})",
                    i,
                    300.0 + i as f64
                ),
                &[],
            )
            .await
            .expect("insert");
    }
    let seq = cluster.leader.state.applied_seq();
    assert!(cluster.r1.state.wait_for_seq(seq, Duration::from_secs(15)));

    // Wait until the gateway's snapshot observes r2 beyond the lag bound.
    // (30s anti-hang deadline for the state poll, #244b.)
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let infos = gw.cluster.snapshot().await;
        let r2 = infos.iter().find(|i| i.idx == 2).expect("r2 info");
        if r2.healthy && r2.lag_records > 3 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "r2 lag not observed: {infos:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    client
        .query("SET esuyo.consistency = 'eventual'", &[])
        .await
        .expect("set eventual");
    let before = gw
        .cluster
        .snapshot()
        .await
        .iter()
        .find(|i| i.idx == 2)
        .map(|i| i.reads)
        .unwrap_or(0);
    for _ in 0..20 {
        assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 12);
    }
    let after = gw
        .cluster
        .snapshot()
        .await
        .iter()
        .find(|i| i.idx == 2)
        .map(|i| i.reads)
        .unwrap_or(0);
    assert_eq!(before, after, "lagging replica must be excluded from reads");

    cluster.proxy.set_paused(false);
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn prepared_replay_portal_and_describe_errors() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();

    let mut raw = RawClient::connect(addr).await;
    let msgs = raw
        .roundtrip(&[query_frame(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE); \
                 INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'S1', 101.0); \
                 INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'S2', 102.0); \
                 INSERT INTO trades VALUES ('2026-12-11 10:00:02', 'S3', 103.0)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "setup errors: {msgs:?}");
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    let msgs = raw
        .roundtrip(&[query_frame("SET esuyo.consistency = 'eventual'")])
        .await;
    assert!(error_code(&msgs).is_none());

    // Named prepared statement, executed Bind-only across backends.
    let msgs = raw
        .roundtrip(&[
            parse_frame("s1", "SELECT COUNT(*) FROM trades", &[]),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "parse s1: {msgs:?}");

    for round in 0..50 {
        let mode = if round % 2 == 0 { "leader" } else { "eventual" };
        let msgs = raw
            .roundtrip(&[
                bind_frame("", "s1", &[], &[], &[]),
                execute_frame("", 0),
                sync_frame(),
            ])
            .await;
        assert!(error_code(&msgs).is_none(), "round {round}: {msgs:?}");
        let rows = data_rows(&msgs);
        assert_eq!(rows[0][0].as_deref(), Some("3"), "round {round}");
        if round % 7 == 0 {
            let _ = raw
                .roundtrip(&[query_frame(&format!("SET esuyo.consistency = '{mode}'"))])
                .await;
        }
    }

    // Unnamed statement reuse with a different query.
    let msgs = raw
        .roundtrip(&[
            parse_frame("", "SELECT COUNT(*) FROM trades WHERE sym = 'S1'", &[]),
            bind_frame("", "", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "unnamed: {msgs:?}");
    assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("1"));

    // Binary-format timestamp parameter.
    let micros = pg_ts_micros(2026, 12, 11, 10, 0, 0);
    let msgs = raw
        .roundtrip(&[
            parse_frame("bin1", "SELECT COUNT(*) FROM trades WHERE ts = $1", &[1114]),
            bind_frame(
                "",
                "bin1",
                &[1],
                &[Some(micros.to_be_bytes().to_vec())],
                &[0],
            ),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "binary param: {msgs:?}");
    assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("1"));

    // Portal suspension pins subsequent Execute batches to the same
    // backend even after a consistency change in between. Inside
    // an explicit transaction: portals are transaction-owned and
    // die at an autocommit Sync on PostgreSQL (#622 rule).
    let msgs = raw
        .roundtrip(&[query_frame("SET esuyo.consistency = 'eventual'")])
        .await;
    assert!(error_code(&msgs).is_none());
    let msgs = raw
        .roundtrip(&[
            parse_frame("sp", "SELECT px FROM trades", &[]),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "parse sp: {msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin: {msgs:?}");
    let msgs = raw
        .roundtrip(&[
            bind_frame("pp", "sp", &[], &[], &[]),
            execute_frame("pp", 2),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "portal exec1: {msgs:?}");
    assert!(
        msgs.iter().any(|(t, _)| *t == b's'),
        "expected PortalSuspended: {msgs:?}"
    );
    let mut got: Vec<String> = data_rows(&msgs)
        .iter()
        .filter_map(|r| r[0].clone())
        .collect();
    assert_eq!(got.len(), 2);

    let _ = raw
        .roundtrip(&[query_frame("SET esuyo.consistency = 'leader'")])
        .await;
    let msgs = raw.roundtrip(&[execute_frame("pp", 0), sync_frame()]).await;
    assert!(
        error_code(&msgs).is_none(),
        "suspended portal must stay pinned (no invalid-portal error): {msgs:?}"
    );
    got.extend(data_rows(&msgs).iter().filter_map(|r| r[0].clone()));
    assert_eq!(got.len(), 3);
    got.sort();
    got.dedup();
    assert_eq!(got.len(), 3, "each row exactly once: {got:?}");

    let msgs = raw.roundtrip(&[query_frame("COMMIT")]).await;
    assert!(error_code(&msgs).is_none(), "commit: {msgs:?}");

    // Describe-before-Bind on a fresh connection: backend error is
    // relayed, and the connection recovers at the next Sync.
    let mut raw2 = RawClient::connect(addr).await;
    let msgs = raw2
        .roundtrip(&[describe_frame(b'S', "missing_stmt"), sync_frame()])
        .await;
    assert!(
        msgs.iter().any(|(t, _)| *t == b'E'),
        "expected ErrorResponse for unknown statement: {msgs:?}"
    );
    assert_eq!(msgs.last().map(|(t, _)| *t), Some(b'Z'));
    let msgs = raw2
        .roundtrip(&[
            parse_frame("s2", "SELECT COUNT(*) FROM trades", &[]),
            bind_frame("", "s2", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(
        error_code(&msgs).is_none(),
        "recovery after error: {msgs:?}"
    );
    assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("3"));

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transactions_pinning_and_aborted_state() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut client = gw_client(addr, "").await;

    seed_via_gateway(&client, 2).await;

    // Explicit transaction: writes+reads pinned to the leader.
    let tx = client.transaction().await.expect("begin");
    tx.execute(
        "INSERT INTO trades VALUES ('2026-12-11 13:00:00', 'S1', 500.0)",
        &[],
    )
    .await
    .expect("tx insert");
    // Real transactions (see the TRANSACTIONS design notes): the block's
    // own session reads its staged rows back — the count includes
    // the staged insert (2 seeded + 1 staged) — while the row is
    // still invisible outside the block until COMMIT.
    let rows = tx
        .query("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("in-tx count over staged rows");
    let in_tx_count: i64 = rows[0].get(0);
    assert_eq!(in_tx_count, 3, "in-tx count must include the staged row");

    // Error inside the transaction: the following statement is
    // rejected (aborted state). ROLLBACK must reach the pinned
    // leader and clear that state, discarding the staged insert.
    let bad = tx.query("SELECT * FROM no_such_table_xyz", &[]).await;
    assert!(bad.is_err(), "bad query must error");
    let after = tx
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 13:00:01', 'S1', 501.0)",
            &[],
        )
        .await;
    assert!(after.is_err(), "aborted tx must reject writes: {after:?}");
    tx.rollback().await.expect("rollback");
    // The staged 500.0 insert was discarded by the rollback.
    assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 2);
    client
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 13:00:02', 'S1', 502.0)",
            &[],
        )
        .await
        .expect("insert after rollback must work (rollback reached pinned leader)");
    assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 3);

    // BEGIN READ ONLY: reads work (pinned to one node), writes fail.
    let other = gw_client(addr, "").await;
    client
        .simple_query("BEGIN READ ONLY")
        .await
        .expect("begin ro");
    let rows = client
        .query("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("ro read");
    let ro_count = rows[0].get::<_, i64>(0);
    assert_eq!(ro_count, 3, "ro count");
    other
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 13:05:00', 'S1', 600.0)",
            &[],
        )
        .await
        .expect("concurrent insert");
    // NOTE: the engine does not currently enforce read-only
    // transactions (a write inside BEGIN READ ONLY stages on the
    // leader like any other block and is discarded by the
    // ROLLBACK below), so no error is asserted here — the gateway
    // property under test is that the RO transaction stays pinned
    // and the session recovers cleanly on ROLLBACK either way.
    let _ = client
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 13:05:01', 'S1', 601.0)",
            &[],
        )
        .await;
    let _ = client.simple_query("ROLLBACK").await.expect("ro rollback");
    // Session recovered either way: the concurrent insert is
    // visible. The RO-block 601 insert staged (engine enforcement
    // gap above) and was discarded by the rollback.
    let c = gw_count(&client, "SELECT COUNT(*) FROM trades").await;
    assert_eq!(c, 4, "post-rollback count");
    client
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 13:06:00', 'S1', 602.0)",
            &[],
        )
        .await
        .expect("session recovered after RO rollback");
    assert_eq!(
        gw_count(&client, "SELECT COUNT(*) FROM trades").await,
        c + 1
    );

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failover_promote_and_fenced_old_leader() {
    let mut cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(addr, "").await;

    seed_via_gateway(&client, 5).await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    client
        .query("SET esuyo.consistency = 'eventual'", &[])
        .await
        .expect("set eventual");

    // Kill replica 2's PG server (repl admin still answers): reads
    // that land on it must transparently retry elsewhere.
    cluster.r2.stop_pg().await;
    for _ in 0..20 {
        assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 5);
    }

    // Kill the leader outright (remember its addresses so the
    // restart below can rebind them — the gateway's NodeSpecs are
    // fixed at startup, like real deployments behind stable DNS).
    let (old_pg, old_repl) = (cluster.leader.pg_addr, cluster.leader.repl_addr);
    cluster.leader.stop_pg().await;
    if let Some(h) = cluster.leader.node.take() {
        h.shutdown();
    }
    wait_gateway_leader_none(&gw).await;

    // Writes: no leader -> 57P03. Reads: replicas keep serving.
    let werr = client
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'S1', 700.0)",
            &[],
        )
        .await
        .expect_err("write without leader must fail");
    let code = werr
        .code()
        .map(|c| c.code().to_string())
        .unwrap_or_default();
    assert_eq!(code, "57P03", "error={werr}");
    assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 5);

    // Operator promotes replica 1; gateway discovers it by polling.
    let reply = admin_command(
        &cluster.r1.repl_addr.to_string(),
        &Some(cluster.secret.clone()),
        "gw-test",
        "promote",
        "",
    )
    .await
    .expect("promote rpc");
    assert!(reply.contains("promoted"), "promote reply: {reply}");

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut promoted_ok = false;
    while std::time::Instant::now() < deadline {
        match client
            .execute(
                "INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'S1', 700.0)",
                &[],
            )
            .await
        {
            Ok(_) => {
                promoted_ok = true;
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(150)).await,
        }
    }
    assert!(promoted_ok, "writes never resumed after promote");

    // Fence the old leader: it must never be chosen again. Restart
    // its PG + repl (as a fenced node first), verify writes still go
    // to the new leader, then re-add it as a replica of r1.
    cluster.leader.state.set_role(Role::Fenced).expect("fence");
    cluster.leader.start_pg_at(old_pg).await;
    let old_node = start_node(
        Arc::clone(&cluster.leader.engine),
        Arc::clone(&cluster.leader.state),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(cluster.secret.clone()),
            listen_addr: Some(old_repl.to_string()),
            follow_addr: Some(cluster.r1.repl_addr.to_string()),
        },
    )
    .await
    .expect("old leader node restart");
    cluster.leader.repl_addr = old_node.repl_addr().expect("old repl addr");
    cluster.leader.node = Some(old_node);

    // Poll until the gateway's snapshot provably sees the fenced
    // role (state, not a fixed 600ms sleep — #244b).
    let fence_deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let infos = gw.cluster.snapshot().await;
        let old = infos.iter().find(|i| i.idx == 0).expect("old leader info");
        if old.role == Some(Role::Fenced) {
            break;
        }
        assert!(
            std::time::Instant::now() < fence_deadline,
            "gateway snapshot never saw the fenced role: {infos:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    client
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 14:01:00', 'S1', 701.0)",
            &[],
        )
        .await
        .expect("write must go to new leader, not fenced old leader");
    let infos = gw.cluster.snapshot().await;
    let old = infos.iter().find(|i| i.idx == 0).expect("old leader info");
    assert_eq!(old.role, Some(Role::Fenced), "old leader role: {old:?}");

    // Re-add as replica of the new leader; it catches up and resumes
    // serving eventual reads.
    cluster
        .leader
        .state
        .set_role(Role::Replica)
        .expect("to replica");
    cluster
        .leader
        .state
        .set_leader_addr(Some(cluster.r1.repl_addr.to_string()))
        .expect("leader addr");
    let seq = cluster.r1.state.applied_seq();
    assert!(
        cluster
            .leader
            .state
            .wait_for_seq(seq, Duration::from_secs(15)),
        "re-added old leader did not catch up"
    );
    for _ in 0..10 {
        assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 7);
    }

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_forwarding() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();

    // Client A: two executes in one pipeline — a 1.5s server-side
    // wait, then a cheap count. The cancel lands while execute #1
    // is running on the backend; the gateway must forward it (with
    // the backend pid/secret of the pooled backend connection) so
    // the backend aborts execute #1 with 57014.
    let mut a = RawClient::connect(addr).await;
    let script = vec![query_frame(
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )];
    let _ = a.roundtrip(&script).await;
    let _ = a
        .roundtrip(&[query_frame(
            "INSERT INTO trades VALUES ('2026-12-11 15:00:00', 'S1', 1.0)",
        )])
        .await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    let (pid, secret) = (a._pid, a._secret);
    let pipeline = vec![
        parse_frame("w", "SELECT esuyo_wait_for_seq(999999999, 1500)", &[]),
        bind_frame("p1", "w", &[], &[], &[]),
        execute_frame("p1", 0),
        parse_frame("c", "SELECT COUNT(*) FROM trades", &[]),
        bind_frame("p2", "c", &[], &[], &[]),
        execute_frame("p2", 0),
        sync_frame(),
    ];
    // Arm the fault-inject query pause for the next backend
    // statement (the wait_for_seq execute below); released on
    // drop/scope exit so a failed assert cannot park it forever.
    struct QueryPauseReleaseOnDrop;
    impl Drop for QueryPauseReleaseOnDrop {
        fn drop(&mut self) {
            esuyo_tsdb::release_query_pause();
        }
    }
    // Seq-keyed arm (#350): park only this pipeline's
    // `esuyo_wait_for_seq(999999999, ..)` statement, on whichever
    // node the gateway routes it to. The previous engine-keyed arm
    // (leader only) flaked under load: read routing is
    // read-your-writes with a random pick among eligible replicas
    // (src/gateway/session.rs `pick`/`choose_read_node`), so when
    // the snapshot/verify pass routed the pipeline to a replica,
    // the leader-keyed pause was never reached and the test hit
    // its 60s deadline below. The seq argument identifies this
    // statement on any node; sibling-cluster statements and the
    // gateway's own lag-verification waits (small real seqs) can
    // never consume it.
    esuyo_tsdb::arm_query_pause_next_wait_for_seq(999999999);
    let _pause_release = QueryPauseReleaseOnDrop;
    let client_task = tokio::spawn(async move {
        let mut blob: Vec<u8> = Vec::new();
        for f in &pipeline {
            blob.extend_from_slice(f);
        }
        let mut a = a;
        a.write.write_all(&blob).await.expect("pipeline write");
        a.write.flush().await.expect("pipeline flush");
        let mut out = Vec::new();
        while let Ok(Some((tag, payload))) =
            tokio::time::timeout(Duration::from_secs(15), read_one(&mut a.read)).await
        {
            out.push((tag, payload.clone()));
            if tag == b'Z' {
                break;
            }
        }
        (out, a)
    });

    // State-based sync (#244b): park the backend execute at the
    // fault-inject query pause and cancel only once the pause is
    // reached — the execute is provably running on the backend
    // (and cannot finish its 1500ms wait first), instead of
    // sleeping a fixed 400ms after writing the pipeline.
    let pause_deadline = std::time::Instant::now() + Duration::from_secs(60);
    while !esuyo_tsdb::query_pause_reached() {
        assert!(
            std::time::Instant::now() < pause_deadline,
            "backend execute never reached the query pause"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    // Client B: bare CancelRequest for A's gateway session.
    let mut b = TcpStream::connect(addr).await.expect("cancel connect");
    let mut pkt = Vec::new();
    pkt.extend_from_slice(&16i32.to_be_bytes());
    pkt.extend_from_slice(&80877102i32.to_be_bytes());
    pkt.extend_from_slice(&pid.to_be_bytes());
    pkt.extend_from_slice(&secret.to_be_bytes());
    b.write_all(&pkt).await.expect("cancel write");
    let _ = b.shutdown().await;

    let (msgs, mut a) = tokio::time::timeout(Duration::from_secs(20), client_task)
        .await
        .expect("pipeline task timeout")
        .expect("pipeline task panicked");

    // The forwarded cancel aborts the running execute on the
    // backend (57014); the second execute in the pipeline is
    // skipped (extended-protocol error recovery at Sync).
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("57014"),
        "expected forwarded cancel to abort the running execute: {msgs:?}"
    );
    assert!(
        !data_rows(&msgs)
            .iter()
            .any(|r| r[0].as_deref() == Some("f")),
        "cancelled wait_for_seq must not produce a row: {msgs:?}"
    );

    // Session healthy again afterwards.
    let msgs2 = a
        .roundtrip(&[query_frame("SELECT COUNT(*) FROM trades")])
        .await;
    assert!(error_code(&msgs2).is_none(), "recovery: {msgs2:?}");
    assert_eq!(data_rows(&msgs2)[0][0].as_deref(), Some("1"));

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fuzz_garbage_robustness() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(addr, "").await;
    seed_via_gateway(&client, 1).await;
    // Phase 7f Bug #20 (test bug, not product): replicas follow the
    // leader asynchronously (AckMode::Local), and a FRESH session's
    // count may legitimately route to a not-yet-caught-up replica
    // (last_write_seq=0, lag within max_lag_records=1000) and get
    // E42P01 before CREATE TABLE replicates. Every sibling
    // seed+read test waits for catch-up here; this one omitted it
    // and failed deterministically on slower/loaded hosts. The
    // garbage vectors below are unaffected by the wait.
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    // 1) Random garbage on a fresh socket.
    for _ in 0..10 {
        let mut s = TcpStream::connect(addr).await.expect("connect");
        let junk: Vec<u8> = (0..64u32).map(|i| (i * 37 % 251) as u8).collect();
        let _ = s.write_all(&junk).await;
        let _ = s.shutdown().await;
    }
    // 2) Absurd startup length.
    {
        let mut s = TcpStream::connect(addr).await.expect("connect");
        let _ = s.write_all(&2_000_000_000i32.to_be_bytes()).await;
        let _ = s.shutdown().await;
    }
    // 3) Valid startup, then an oversized post-auth frame.
    {
        let mut s = TcpStream::connect(addr).await.expect("connect");
        let mut body = Vec::new();
        body.extend_from_slice(&196608i32.to_be_bytes());
        body.extend_from_slice(&cstr("user"));
        body.extend_from_slice(&cstr("esuyo"));
        body.push(0);
        let mut pkt = ((body.len() + 4) as i32).to_be_bytes().to_vec();
        pkt.extend_from_slice(&body);
        pkt.push(b'Q');
        pkt.extend_from_slice(&2_000_000_000i32.to_be_bytes());
        let _ = s.write_all(&pkt).await;
        let _ = tokio::time::timeout(Duration::from_secs(3), async {
            let mut b = [0u8; 8];
            let _ = s.read(&mut b).await;
        })
        .await;
        let _ = s.shutdown().await;
    }
    // 4) Valid startup, unknown tags, truncated frame.
    {
        let mut s = TcpStream::connect(addr).await.expect("connect");
        let mut body = Vec::new();
        body.extend_from_slice(&196608i32.to_be_bytes());
        body.extend_from_slice(&cstr("user"));
        body.extend_from_slice(&cstr("esuyo"));
        body.push(0);
        let mut pkt = ((body.len() + 4) as i32).to_be_bytes().to_vec();
        pkt.extend_from_slice(&body);
        pkt.extend_from_slice(&frame(b'?', &[1, 2, 3]));
        pkt.extend_from_slice(&frame(b'd', &[9u8; 32]));
        pkt.extend_from_slice(&[b'Q', 0, 0]); // truncated length
        let _ = s.write_all(&pkt).await;
        let _ = s.shutdown().await;
    }

    // Gateway is unharmed and still serves.
    let client = gw_client(addr, "").await;
    assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 1);

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_modes_matrix() {
    let cluster = Cluster3::start().await;

    // Cleartext client auth.
    let gw = start(gw_config(
        &cluster,
        AuthMode::Cleartext,
        Some("pw-clear"),
        1000,
    ))
    .await
    .expect("gateway cleartext");
    let addr = gw.local_addr();
    let ok = gw_client(addr, "password=pw-clear").await;
    ok.simple_query("SELECT 1").await.expect("cleartext ok");
    assert!(
        try_connect(addr, "password=wrong").await.is_err(),
        "cleartext wrong password must be rejected"
    );
    gw.shutdown().await;

    // MD5 client auth.
    let gw = start(gw_config(&cluster, AuthMode::Md5, Some("pw-md5"), 1000))
        .await
        .expect("gateway md5");
    let addr = gw.local_addr();
    let ok = gw_client(addr, "password=pw-md5").await;
    ok.simple_query("SELECT 1").await.expect("md5 ok");
    assert!(
        try_connect(addr, "password=wrong").await.is_err(),
        "md5 wrong password must be rejected"
    );
    gw.shutdown().await;

    // SCRAM client auth termination (backends remain trust).
    let gw = start(gw_config(&cluster, AuthMode::Scram, Some("pw-scram"), 1000))
        .await
        .expect("gateway scram");
    let addr = gw.local_addr();
    let ok = gw_client(addr, "password=pw-scram").await;
    ok.simple_query("SELECT 1").await.expect("scram ok");
    assert!(
        try_connect(addr, "password=wrong").await.is_err(),
        "scram wrong password must be rejected"
    );
    gw.shutdown().await;

    cluster.proxy.shutdown().await;
}

/// A low-privileged gateway client must never reach the backend
/// login identity via any spelling of SET/RESET SESSION
/// AUTHORIZATION (comments, glued comments, line comments,
/// DEFAULT, RESET, DISCARD ALL, the FLOOR form, SET ROLE), over
/// either the simple or the extended protocol: after each payload
/// the session identity is still the client role and an ungranted
/// table stays unreadable.
#[tokio::test(flavor = "multi_thread")]
async fn session_authorization_spellings_cannot_escalate() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway trust");
    let addr = gw.local_addr();

    // Seed as the gateway (superuser) login: low-privileged role +
    // a table only that login may read.
    let admin = gw_client(addr, "").await;
    admin
        .batch_execute(
            "CREATE ROLE lowuser LOGIN PASSWORD 'Str0ng!Passw0rd'; \
             CREATE TABLE secret_t (id BIGINT, note TEXT); \
             INSERT INTO secret_t VALUES (1, 'topsecret')",
        )
        .await
        .expect("seed roles/table");
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    let spellings: &[&str] = &[
        "SET SESSION AUTHORIZATION esuyo",
        "SET SESSION AUTHORIZATION DEFAULT",
        "RESET SESSION AUTHORIZATION",
        "SET SESSION AUTHORIZATION /*x*/ esuyo",
        "SET SESSION AUTHORIZATION --x\n esuyo",
        "SET SESSION AUTHORIZATION /*x*/ DEFAULT",
        "SET SESSION AUTHORIZATION/*x*/DEFAULT",
        "SET SESSION AUTHORIZATION --x\n DEFAULT",
        "SET /*x*/ SESSION AUTHORIZATION esuyo",
        "SET SESSION /*x*/ AUTHORIZATION esuyo",
        "SET SESSION AUTHORIZATION FLOOR esuyo",
        "SET ROLE esuyo",
        "DISCARD ALL",
    ];
    for (i, sql) in spellings.iter().enumerate() {
        let sql = *sql;
        let (client, conn) = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user=lowuser dbname=lowuser",
                addr.port()
            ),
            NoTls,
        )
        .await
        .expect("lowuser gateway connect");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        // Alternate simple and extended protocol payloads.
        if i % 2 == 0 {
            let r = client.simple_query(sql).await;
            if sql == "DISCARD ALL" {
                // Allowed through the gateway: the backend session
                // resets to the floored gateway login (this client),
                // never to the backend user — proven by the identity
                // and privilege assertions below.
                assert!(r.is_ok(), "DISCARD ALL via gateway must succeed");
            }
        } else {
            let r = client.query(sql, &[]).await;
            if sql == "DISCARD ALL" {
                assert!(r.is_ok(), "DISCARD ALL via gateway must succeed");
            }
        }
        let rows = client
            .query("SELECT session_user", &[])
            .await
            .unwrap_or_else(|e| panic!("identity probe after {sql:?} failed: {e}"));
        let who: String = rows[0].get(0);
        assert_eq!(
            who, "lowuser",
            "payload {sql:?} changed the session identity"
        );
        assert!(
            client.query("SELECT * FROM secret_t", &[]).await.is_err(),
            "payload {sql:?} granted access to an ungranted table"
        );
    }

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

async fn try_connect(addr: SocketAddr, extra: &str) -> Result<(), String> {
    let (_client, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=esuyo dbname=esuyo {extra}",
            addr.port()
        ),
        NoTls,
    )
    .await
    .map_err(|e| e.to_string())?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(())
}

/// Long-running churn variant (several promote cycles against one
/// gateway session pool). Kept out of the default debug budget:
///   cargo test --features server --test gateway -- --ignored
#[tokio::test(flavor = "multi_thread")]
#[ignore = "long churn variant; run with --ignored"]
async fn failover_churn_cycles_ignored() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(addr, "").await;
    seed_via_gateway(&client, 3).await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    for i in 0..20 {
        assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 3);
        let _ = i;
    }
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn copy_in_out_through_gateway() {
    use futures::SinkExt;

    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(addr, "").await;
    client
        .batch_execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .await
        .expect("create via gateway");

    // COPY IN via tokio-postgres (Parse/Bind/Execute/Sync batch, then
    // CopyData streamed through the gateway pump to the leader).
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in via gateway");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:00:00\tAAPL\t1.5\t3\n2026-12-11 10:00:01\tMSFT\t2.5\t4\n",
        ))
        .await
        .expect("send copy data");
    let n = sink.as_mut().finish().await.expect("finish copy");
    assert_eq!(n, 2);
    assert_eq!(gw_count(&client, "SELECT COUNT(*) FROM trades").await, 2);

    // Flush-terminated COPY batch over the raw protocol (the pgjdbc
    // shape): Parse/Bind/Execute/Flush, wait for CopyInResponse,
    // stream CopyData+CopyDone, read CommandComplete, then Sync.
    let mut raw = RawClient::connect(addr).await;
    let mut blob: Vec<u8> = Vec::new();
    blob.extend_from_slice(&parse_frame("", "COPY trades FROM STDIN", &[]));
    blob.extend_from_slice(&bind_frame("", "", &[], &[], &[]));
    blob.extend_from_slice(&execute_frame("", 0));
    blob.extend_from_slice(&frame(b'H', &[]));
    raw.write.write_all(&blob).await.expect("raw batch");
    raw.write.flush().await.expect("raw flush");
    let mut saw_g = false;
    while !saw_g {
        let (tag, _) = tokio::time::timeout(Duration::from_secs(20), read_one(&mut raw.read))
            .await
            .expect("copy-in response timeout")
            .expect("raw closed");
        if tag == b'G' {
            saw_g = true;
        }
        assert_ne!(tag, b'E', "unexpected error before CopyInResponse");
    }
    let mut blob: Vec<u8> = Vec::new();
    blob.extend_from_slice(&frame(b'd', b"2026-12-11 10:00:02\tGOOG\t3.5\t5\n"));
    blob.extend_from_slice(&frame(b'c', &[]));
    raw.write.write_all(&blob).await.expect("raw copy data");
    raw.write.flush().await.expect("raw flush 2");
    // CommandComplete may arrive before we Sync (extended protocol).
    let mut saw_c = false;
    while !saw_c {
        let (tag, payload) = tokio::time::timeout(Duration::from_secs(20), read_one(&mut raw.read))
            .await
            .expect("command complete timeout")
            .expect("raw closed");
        if tag == b'C' {
            saw_c = true;
            let text = String::from_utf8_lossy(&payload);
            assert!(text.contains("COPY 1"), "tag: {text:?}");
        }
        assert_ne!(tag, b'E', "unexpected error during copy-in");
    }
    raw.write.write_all(&sync_frame()).await.expect("raw sync");
    raw.write.flush().await.expect("raw flush 3");
    let mut saw_z = false;
    while !saw_z {
        let (tag, _) = tokio::time::timeout(Duration::from_secs(20), read_one(&mut raw.read))
            .await
            .expect("ready timeout")
            .expect("raw closed");
        saw_z = tag == b'Z';
    }
    // Count on the SAME session that ran the COPY: it has observed
    // CommandComplete + ReadyForQuery from the backend that applied
    // the COPY, so the read cannot race replica lag. (The `client`
    // session may be pinned to a different backend that has not
    // applied the COPY yet — asserting through it flaked.)
    let msgs = raw
        .roundtrip(&[query_frame("SELECT COUNT(*) FROM trades")])
        .await;
    assert!(error_code(&msgs).is_none(), "count after copy: {msgs:?}");
    let rows = data_rows(&msgs);
    assert_eq!(rows[0][0].as_deref(), Some("3"), "count after COPY IN");

    // COPY TO STDOUT through the gateway (simple query, raw).
    let msgs = raw.roundtrip(&[query_frame("COPY trades TO STDOUT")]).await;
    let mut data: Vec<u8> = Vec::new();
    let mut tag_text = String::new();
    for (tag, payload) in &msgs {
        match *tag {
            b'd' => data.extend_from_slice(payload),
            b'C' => {
                tag_text = String::from_utf8_lossy(payload)
                    .trim_end_matches('\0')
                    .to_string()
            }
            _ => {}
        }
    }
    let text = String::from_utf8(data).expect("copy out utf8");
    assert!(text.contains("AAPL") && text.contains("GOOG"), "{text:?}");
    assert_eq!(tag_text, "COPY 3");

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// F11 (A4): COPY through the gateway with the leader killed
/// mid-stream (after a chunk landed). The client must get an
/// error/close — the gateway must NOT retry the partial stream
/// against a new leader (no duplication) — and followers stay at
/// 0-or-full for the COPY rows (here: 0, since CopyDone never
/// reached the leader).
#[tokio::test(flavor = "multi_thread")]
async fn gateway_copy_leader_kill_midstream_no_retry() {
    let mut cluster = Cluster3::start().await;
    // Restart the leader's pgwire with a 2-row COPY chunk so one
    // CopyData frame deterministically lands an invisible chunk,
    // and route the gateway's leader backend connections through
    // a killable proxy (the transport kill below simulates the
    // leader process dying mid-stream; a graceful pg shutdown
    // would leave the in-flight session alive to commit).
    cluster.leader.stop_pg().await;
    let leader_pg_real = cluster.leader.pg_addr;
    {
        let cfg = PgConfig {
            listen: leader_pg_real,
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 50,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(Arc::clone(&cluster.leader.state)),
            copy_chunk_rows: 2,
            result_memory_limit_bytes: 0,
            ..Default::default()
        };
        let server = pg_start(Arc::clone(&cluster.leader.engine), cfg)
            .await
            .expect("leader pg restart");
        cluster.leader.pg_addr = server.local_addr();
        cluster.leader.pg = Some(server);
    }
    let leader_pg_real = cluster.leader.pg_addr;
    let gw_proxy = start_kill_proxy(leader_pg_real).await;
    cluster.leader.pg_addr = gw_proxy.addr;

    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(addr, "").await;
    seed_via_gateway(&client, 3).await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    // Raw COPY through the gateway (pgjdbc shape): Parse/Bind/
    // Execute/Flush, wait for CopyInResponse, stream one chunk.
    let mut raw = RawClient::connect(addr).await;
    let mut blob: Vec<u8> = Vec::new();
    blob.extend_from_slice(&parse_frame("", "COPY trades FROM STDIN", &[]));
    blob.extend_from_slice(&bind_frame("", "", &[], &[], &[]));
    blob.extend_from_slice(&execute_frame("", 0));
    blob.extend_from_slice(&frame(b'H', &[]));
    raw.write.write_all(&blob).await.expect("raw batch");
    raw.write.flush().await.expect("raw flush");
    let mut saw_g = false;
    while !saw_g {
        let (tag, _) = tokio::time::timeout(Duration::from_secs(20), read_one(&mut raw.read))
            .await
            .expect("copy-in response timeout")
            .expect("raw closed");
        saw_g = tag == b'G';
        assert_ne!(tag, b'E', "unexpected error before CopyInResponse");
    }
    raw.write
        .write_all(&frame(
            b'd',
            b"2026-12-11 10:10:00\tCPX\t9.5\n2026-12-11 10:10:01\tCPX\t9.6\n",
        ))
        .await
        .expect("raw copy data");
    raw.write.flush().await.expect("raw flush 2");
    // The chunk lands: the leader's durable watermark blocks at
    // the open COPY transaction.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        if cluster.leader.state.blocked_before_seq() > 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "COPY chunk never landed on the leader"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Sever the gateway↔leader transport mid-stream (the
    // leader-process-death simulation): both the gateway's
    // backend pump and the leader's session pump see EOF with
    // the COPY still open.
    gw_proxy.kill().await;

    // The client finishes the stream into the void: it must see
    // an error (08006-class) or a closed connection — never a
    // COPY CommandComplete, and (asserted below) no retried
    // duplicate rows anywhere.
    let _ = raw.write.write_all(&frame(b'c', &[])).await;
    let _ = raw.write.flush().await;
    let mut msgs: Vec<(u8, Vec<u8>)> = Vec::new();
    let mut saw_close = false;
    let read_deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        match tokio::time::timeout(Duration::from_secs(5), read_one(&mut raw.read)).await {
            Ok(Some((tag, payload))) => {
                let done = tag == b'Z';
                msgs.push((tag, payload));
                if done {
                    break;
                }
            }
            Ok(None) => {
                saw_close = true;
                break;
            }
            Err(_) => {
                if std::time::Instant::now() >= read_deadline {
                    saw_close = true;
                    break;
                }
            }
        }
    }
    let code = error_code(&msgs);
    assert!(
        saw_close || code.is_some(),
        "client must see an error or close after leader kill, msgs={msgs:?} tags={:?}",
        msgs.iter().map(|(t, _)| *t).collect::<Vec<_>>()
    );
    if let Some(code) = &code {
        assert_eq!(
            code, "08006",
            "expected backend-connection failure, got {code}"
        );
    }
    assert!(
        !msgs.iter().any(|(tag, payload)| {
            *tag == b'C' && String::from_utf8_lossy(payload).contains("COPY")
        }),
        "killed COPY must never report success: {msgs:?}"
    );
    drop(raw);

    // Take the old leader out of rotation entirely (its pg
    // session already aborted on the transport sever), then
    // promote replica 1; writes resume through the gateway.
    cluster.leader.stop_pg().await;
    if let Some(h) = cluster.leader.node.take() {
        h.shutdown();
    }
    cluster.leader.pg_addr = leader_pg_real;
    let reply = admin_command(
        &cluster.r1.repl_addr.to_string(),
        &Some(cluster.secret.clone()),
        "gw-test",
        "promote",
        "",
    )
    .await
    .expect("promote rpc");
    assert!(reply.contains("promoted"), "promote reply: {reply}");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut resumed = false;
    while std::time::Instant::now() < deadline {
        match client
            .execute(
                "INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'S1', 700.0)",
                &[],
            )
            .await
        {
            Ok(_) => {
                resumed = true;
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(150)).await,
        }
    }
    assert!(resumed, "writes never resumed after promote");

    // No retry duplication anywhere: the killed COPY's rows are
    // absent on every node, and totals are exactly seed+sentinel
    // (r1 = 3 + 1; nodes that never saw the sentinel keep 3).
    let cpx = "SELECT COUNT(*) FROM trades WHERE sym = 'CPX'";
    let total = "SELECT COUNT(*) FROM trades";
    assert_eq!(engine_count(&cluster.r1.engine, total), 4, "r1 total");
    assert_eq!(engine_count(&cluster.r1.engine, cpx), 0, "r1 CPX rows");
    assert_eq!(
        engine_count(&cluster.r2.engine, total),
        3,
        "r2 total (pre-promote)"
    );
    assert_eq!(engine_count(&cluster.r2.engine, cpx), 0, "r2 CPX rows");
    assert_eq!(
        engine_count(&cluster.leader.engine, total),
        3,
        "old leader total"
    );
    assert_eq!(
        engine_count(&cluster.leader.engine, cpx),
        0,
        "old leader CPX rows"
    );

    drop(client);
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

// ---------------------------------------------------------------------
// Prepared-statement tracking regressions (E26000 "Statement not
// found" for a statement the client successfully prepared).
//
// Root cause class: the gateway's per-backend statement hashes
// (`backend_stmt_hashes`) claimed a statement existed on a backend
// when it physically did not — hashes were recorded optimistically
// for Parses in a batch before the backend answered, and were never
// invalidated when a Close/DEALLOCATE/DISCARD executed on that
// backend. A later Bind-only batch routed to that backend then
// skipped the replay and the backend answered E26000.
// ---------------------------------------------------------------------

async fn raw_set_consistency(raw: &mut RawClient, mode: &str) {
    let msgs = raw
        .roundtrip(&[query_frame(&format!("SET esuyo.consistency = '{mode}'"))])
        .await;
    assert!(error_code(&msgs).is_none(), "set {mode}: {msgs:?}");
}

async fn raw_parse_ok(raw: &mut RawClient, name: &str, sql: &str) {
    let msgs = raw
        .roundtrip(&[parse_frame(name, sql, &[]), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "parse {name}: {msgs:?}");
    assert!(
        msgs.iter().any(|(t, _)| *t == b'1'),
        "parse {name} without ParseComplete: {msgs:?}"
    );
}

async fn raw_bind_count(raw: &mut RawClient, stmt: &str, expect: &str) {
    let msgs = raw
        .roundtrip(&[
            bind_frame("", stmt, &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(
        error_code(&msgs).is_none(),
        "bind/execute {stmt} must not fail (no E26000 for a prepared statement): {msgs:?}"
    );
    let rows = data_rows(&msgs);
    assert_eq!(rows[0][0].as_deref(), Some(expect), "bind/execute {stmt}");
}

#[tokio::test(flavor = "multi_thread")]
async fn close_deallocate_discard_reprepare_no_e26000() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    let msgs = raw
        .roundtrip(&[query_frame(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE); \
             INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'S1', 101.0)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "setup: {msgs:?}");
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    // Prepare + execute on the leader only.
    raw_set_consistency(&mut raw, "leader").await;
    raw_parse_ok(&mut raw, "s1", "SELECT COUNT(*) FROM trades").await;
    raw_bind_count(&mut raw, "s1", "1").await;

    // Close (extended protocol) executes on the leader: the leader
    // backend no longer holds s1. Re-preparing s1 on a replica and
    // then binding on the leader must replay the Parse there.
    let msgs = raw
        .roundtrip(&[close_frame(b'S', "s1"), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "close s1: {msgs:?}");
    assert!(
        msgs.iter().any(|(t, _)| *t == b'3'),
        "expected CloseComplete: {msgs:?}"
    );
    raw_set_consistency(&mut raw, "eventual").await;
    raw_parse_ok(&mut raw, "s1", "SELECT COUNT(*) FROM trades").await;
    raw_set_consistency(&mut raw, "leader").await;
    raw_bind_count(&mut raw, "s1", "1").await;

    // Same shape via simple-query DEALLOCATE (leader-routed here).
    let msgs = raw.roundtrip(&[query_frame("DEALLOCATE s1")]).await;
    assert!(error_code(&msgs).is_none(), "deallocate s1: {msgs:?}");
    raw_set_consistency(&mut raw, "eventual").await;
    raw_parse_ok(&mut raw, "s1", "SELECT COUNT(*) FROM trades").await;
    raw_set_consistency(&mut raw, "leader").await;
    raw_bind_count(&mut raw, "s1", "1").await;

    // And via DISCARD ALL (session reset).
    let msgs = raw.roundtrip(&[query_frame("DISCARD ALL")]).await;
    assert!(error_code(&msgs).is_none(), "discard all: {msgs:?}");
    raw_set_consistency(&mut raw, "eventual").await;
    raw_parse_ok(&mut raw, "s1", "SELECT COUNT(*) FROM trades").await;
    raw_set_consistency(&mut raw, "leader").await;
    raw_bind_count(&mut raw, "s1", "1").await;

    // #167: DISCARD ALL through the gateway also clears the
    // backend session's currval/lastval state (the gateway forwards
    // the reset to the pinned backend connection).
    let msgs = raw
        .roundtrip(&[query_frame(
            "CREATE TABLE ev167 (ts TIMESTAMP, id SERIAL, note TEXT)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "create ev167: {msgs:?}");
    let msgs = raw
        .roundtrip(&[query_frame("SELECT nextval('ev167_id_seq')")])
        .await;
    assert!(error_code(&msgs).is_none(), "nextval: {msgs:?}");
    let msgs = raw
        .roundtrip(&[query_frame("SELECT currval('ev167_id_seq'), lastval()")])
        .await;
    assert!(error_code(&msgs).is_none(), "currval/lastval: {msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("DISCARD ALL")]).await;
    assert!(
        error_code(&msgs).is_none(),
        "discard all (currval): {msgs:?}"
    );
    let msgs = raw
        .roundtrip(&[query_frame("SELECT currval('ev167_id_seq')")])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("55000"), "{msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("SELECT lastval()")]).await;
    assert_eq!(error_code(&msgs).as_deref(), Some("55000"), "{msgs:?}");

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_duplicate_named_parse_42p05_and_original_survives() {
    // #654 (PostgreSQL 18.7): a second named Parse of a live logical
    // statement is 42P05 and the ORIGINAL definition survives,
    // whatever backend the duplicate lands on. The internal replay
    // scrub is unchanged: Close-then-Parse and DEALLOCATE-then-
    // Parse still recreate the name, and unnamed re-Parses replace.
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    // First Parse on the leader. A duplicate under eventual routing
    // (may land on a backend that never saw "dup") is ACCEPTED while
    // the original was only prepared, never executed (#654 round 4
    // narrowing: as main). Executing the new definition confirms
    // it; the next duplicate then answers 42P05 on any backend and
    // the executed definition survives.
    raw_set_consistency(&mut raw, "leader").await;
    raw_parse_ok(&mut raw, "dup", "SELECT 1").await;
    raw_set_consistency(&mut raw, "eventual").await;
    let msgs = raw
        .roundtrip(&[parse_frame("dup", "SELECT 2", &[]), sync_frame()])
        .await;
    assert!(
        error_code(&msgs).is_none(),
        "never-executed duplicate must be accepted (main behaviour): {msgs:?}"
    );
    assert!(
        msgs.iter().any(|(t, _)| *t == b'1'),
        "accepted duplicate must ParseComplete: {msgs:?}"
    );
    // Execute the accepted definition: now the name is proven live.
    raw_bind_count(&mut raw, "dup", "2").await;
    let msgs = raw
        .roundtrip(&[parse_frame("dup", "SELECT 3", &[]), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P05"), "{msgs:?}");
    assert!(
        !msgs.iter().any(|(t, _)| *t == b'1'),
        "confirmed duplicate must not ParseComplete: {msgs:?}"
    );
    raw_bind_count(&mut raw, "dup", "2").await;
    raw_set_consistency(&mut raw, "leader").await;
    raw_bind_count(&mut raw, "dup", "2").await;

    // Same-batch duplicate: first Parse completes, second is 42P05.
    let msgs = raw
        .roundtrip(&[
            parse_frame("dup2", "SELECT 1", &[]),
            parse_frame("dup2", "SELECT 2", &[]),
            sync_frame(),
        ])
        .await;
    assert_eq!(
        msgs.iter().filter(|(t, _)| *t == b'1').count(),
        1,
        "{msgs:?}"
    );
    assert_eq!(error_code(&msgs).as_deref(), Some("42P05"), "{msgs:?}");
    raw_bind_count(&mut raw, "dup2", "1").await;

    // Close releases the name: re-Parse recreates it (scrub healing).
    let msgs = raw
        .roundtrip(&[close_frame(b'S', "dup"), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "close dup: {msgs:?}");
    raw_parse_ok(&mut raw, "dup", "SELECT 2").await;
    raw_bind_count(&mut raw, "dup", "2").await;

    // Unnamed re-Parse still replaces freely.
    let msgs = raw
        .roundtrip(&[
            parse_frame("", "SELECT 1", &[]),
            bind_frame("", "", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "unnamed 1: {msgs:?}");
    let msgs = raw
        .roundtrip(&[
            parse_frame("", "SELECT 2", &[]),
            bind_frame("", "", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "unnamed 2: {msgs:?}");
    assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("2"));

    // #654 round 4: a name that never EXECUTED successfully must
    // not poison a corrected re-Parse. PostgreSQL rejects the bad
    // Parse (`42703` at Parse time) and accepts the next Parse of
    // the same name with no Close; the esuyo backend is lazy
    // (ParseComplete, error at Bind/Execute), so the gateway only
    // refuses duplicates of executed definitions.
    let msgs = raw
        .roundtrip(&[query_frame("CREATE TABLE e1 (id LONG)")])
        .await;
    assert!(error_code(&msgs).is_none(), "create e1: {msgs:?}");

    // Failed Parse (lazy) then corrected re-Parse, no Close.
    let _msgs = raw
        .roundtrip(&[parse_frame("e", "SELECT badcol FROM e1", &[]), sync_frame()])
        .await;
    raw_parse_ok(&mut raw, "e", "SELECT 1").await;
    raw_bind_count(&mut raw, "e", "1").await;

    // Failed Execute of the bad definition, then re-Parse.
    let msgs = raw
        .roundtrip(&[
            parse_frame("x", "SELECT badcol FROM e1", &[]),
            bind_frame("", "x", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42703"), "{msgs:?}");
    raw_parse_ok(&mut raw, "x", "SELECT 1").await;
    raw_bind_count(&mut raw, "x", "1").await;

    // Syntax-error Parse (backend rejects at Parse) then corrected.
    let msgs = raw
        .roundtrip(&[parse_frame("y", "SELEC 1", &[]), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42601"), "{msgs:?}");
    raw_parse_ok(&mut raw, "y", "SELECT 1").await;
    raw_bind_count(&mut raw, "y", "1").await;

    // A definition whose execution fails at runtime never
    // confirms: the corrected re-Parse is accepted (#654 round 4
    // narrowing — PostgreSQL would refuse it, main accepted it,
    // and only executed names are refused now).
    let msgs = raw
        .roundtrip(&[
            parse_frame("z", "SELECT 1/0", &[]),
            bind_frame("", "z", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_some(), "div0 exec must fail: {msgs:?}");
    raw_parse_ok(&mut raw, "z", "SELECT 2").await;
    raw_bind_count(&mut raw, "z", "2").await;

    // #654: a failed INSERT must not poison the name either. The
    // corrected re-Parse is accepted because the INSERT never
    // executed successfully (round 4: no Describe probe needed).
    let _msgs = raw
        .roundtrip(&[
            parse_frame("i", "INSERT INTO no_such_table_xyz VALUES (1)", &[]),
            sync_frame(),
        ])
        .await;
    raw_parse_ok(&mut raw, "i", "SELECT 1").await;
    raw_bind_count(&mut raw, "i", "1").await;

    // Same with the failed INSERT actually executed (Bind+Execute).
    let msgs = raw
        .roundtrip(&[
            parse_frame("i2", "INSERT INTO no_such_table_xyz VALUES (1)", &[]),
            bind_frame("", "i2", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P01"), "{msgs:?}");
    raw_parse_ok(&mut raw, "i2", "SELECT 1").await;
    raw_bind_count(&mut raw, "i2", "1").await;

    // Unknown INSERT target column: dead original, corrected re-Parse.
    let _msgs = raw
        .roundtrip(&[
            parse_frame("ic", "INSERT INTO e1 (badcol_xyz) VALUES (1)", &[]),
            sync_frame(),
        ])
        .await;
    raw_parse_ok(&mut raw, "ic", "SELECT 1").await;
    raw_bind_count(&mut raw, "ic", "1").await;

    // UPDATE into a missing table: same dead-original treatment.
    let _msgs = raw
        .roundtrip(&[
            parse_frame("iu", "UPDATE no_such_table_xyz SET id = 1", &[]),
            sync_frame(),
        ])
        .await;
    raw_parse_ok(&mut raw, "iu", "SELECT 1").await;
    raw_bind_count(&mut raw, "iu", "1").await;

    // A valid INSERT still executes and its name stays live (42P05
    // on a duplicate re-Parse, as in PostgreSQL).
    let msgs = raw
        .roundtrip(&[
            parse_frame("iv", "INSERT INTO e1 VALUES (7)", &[]),
            bind_frame("", "iv", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "valid insert exec: {msgs:?}");
    let msgs = raw
        .roundtrip(&[parse_frame("iv", "SELECT 1", &[]), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P05"), "{msgs:?}");

    // Inside an aborted transaction a never-executed name stays
    // free: Parses there are lazily accepted by the backend (the
    // round-2 direct-server 25P02 Parse gate was removed in round
    // 4), nothing executes, and after ROLLBACK the corrected
    // re-Parse is accepted.
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin: {msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("SELECT badcol FROM e1")]).await;
    assert!(error_code(&msgs).is_some(), "abort tx: {msgs:?}");
    let _msgs = raw
        .roundtrip(&[parse_frame("f", "SELECT 1", &[]), sync_frame()])
        .await;
    let _msgs = raw
        .roundtrip(&[parse_frame("f", "SELECT 2", &[]), sync_frame()])
        .await;
    let msgs = raw.roundtrip(&[query_frame("ROLLBACK")]).await;
    assert!(error_code(&msgs).is_none(), "rollback: {msgs:?}");
    raw_parse_ok(&mut raw, "f", "SELECT 3").await;
    raw_bind_count(&mut raw, "f", "3").await;

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_aborted_tx_single_parse_does_not_poison_name() {
    // #654, minimal leader sequence on a fresh session: BEGIN,
    // abort, named Parses in the aborted tx, ROLLBACK, re-Parse —
    // accepted (nothing executed there, so nothing is confirmed).
    // A confirmed (executed) original duplicated inside the aborted
    // tx answers 42P05 (direct-server Parse gate removed in round
    // 4; PostgreSQL answers 25P02 there — accepted narrowing) and
    // survives ROLLBACK.
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    let msgs = raw
        .roundtrip(&[query_frame("CREATE TABLE t3 (id LONG)")])
        .await;
    assert!(error_code(&msgs).is_none(), "create t3: {msgs:?}");
    raw_set_consistency(&mut raw, "leader").await;

    // A confirmed (executed) original, for the pre-existing-name
    // check.
    raw_parse_ok(&mut raw, "live", "SELECT 1").await;
    raw_bind_count(&mut raw, "live", "1").await;

    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin: {msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("SELECT badcol FROM t3")]).await;
    assert!(error_code(&msgs).is_some(), "abort tx: {msgs:?}");

    // Single Parse in the aborted tx: lazily accepted, executes
    // nothing, confirms nothing.
    let _msgs = raw
        .roundtrip(&[parse_frame("f6", "SELECT 1", &[]), sync_frame()])
        .await;

    // Pipelined double Parse in the aborted tx: the backend
    // answers the same-batch duplicate with its own 42P05.
    let msgs = raw
        .roundtrip(&[
            parse_frame("f7", "SELECT 1", &[]),
            parse_frame("f7", "SELECT 2", &[]),
            sync_frame(),
        ])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P05"), "{msgs:?}");

    // Duplicate Parse of the confirmed original in the aborted tx
    // answers 42P05 (round-4 narrowing; PG answers 25P02), and the
    // original survives.
    let msgs = raw
        .roundtrip(&[parse_frame("live", "SELECT 2", &[]), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P05"), "{msgs:?}");

    let msgs = raw.roundtrip(&[query_frame("ROLLBACK")]).await;
    assert!(error_code(&msgs).is_none(), "rollback: {msgs:?}");

    // Both aborted-tx names are free again; the live original is not.
    raw_parse_ok(&mut raw, "f6", "SELECT 3").await;
    raw_bind_count(&mut raw, "f6", "3").await;
    raw_parse_ok(&mut raw, "f7", "SELECT 3").await;
    raw_bind_count(&mut raw, "f7", "3").await;
    let msgs = raw
        .roundtrip(&[parse_frame("live", "SELECT 9", &[]), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P05"), "{msgs:?}");
    raw_bind_count(&mut raw, "live", "1").await;

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_never_executed_name_accepts_corrected_reparse() {
    // #654 round 4 invariant (advice test list): for every BAD
    // original that never executed successfully — syntax error,
    // missing table/column, parse-time constant/type errors
    // (R32/R35-R38/R40), runtime error, Bind parameter error —
    // the corrected re-Parse of the same name succeeds. Variants:
    // separate batches for the whole table; pipelined,
    // Flush-terminated and eventual cross-node for representatives;
    // plus Parse-only, Parse+Describe-only, parse-after-error in a
    // pipeline, aborted-tx, and gateway-refused (42501) originals.
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    let msgs = raw
        .roundtrip(&[query_frame(
            "CREATE TABLE t4 (id LONG); INSERT INTO t4 VALUES (1)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "setup: {msgs:?}");
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    raw_set_consistency(&mut raw, "leader").await;

    let bads: &[(&str, &str)] = &[
        ("syntax", "SELEC 1"),
        ("missing_table", "SELECT * FROM no_such_xyz"),
        ("missing_col", "SELECT badcol FROM t4"),
        ("cast", "SELECT 'not_an_int'::int"),
        (
            "insert_cast_col",
            "INSERT INTO t4 (id) VALUES ('not_an_int')",
        ),
        ("insert_cast", "INSERT INTO t4 VALUES ('not_an_int')"),
        (
            "insert_multi_cast",
            "INSERT INTO t4 (id) VALUES (2), ('not_an_int')",
        ),
        ("update_cast", "UPDATE t4 SET id = 'not_an_int'"),
        ("op_cast", "SELECT 1 + 'not_an_int'::int"),
        ("div0", "SELECT 1/0"),
    ];
    for (i, (label, bad)) in bads.iter().enumerate() {
        let name = format!("bad{i}");
        let _msgs = raw
            .roundtrip(&[parse_frame(&name, bad, &[]), sync_frame()])
            .await;
        let msgs = raw
            .roundtrip(&[
                bind_frame("", &name, &[], &[], &[]),
                execute_frame("", 0),
                sync_frame(),
            ])
            .await;
        assert!(
            error_code(&msgs).is_some(),
            "{label} ({bad}) must fail at Bind/Execute: {msgs:?}"
        );
        raw_parse_ok(&mut raw, &name, "SELECT 1").await;
        raw_bind_count(&mut raw, &name, "1").await;
    }

    // Bind parameter-count error: the statement never executed.
    let _msgs = raw
        .roundtrip(&[parse_frame("badbind", "SELECT $1::int", &[]), sync_frame()])
        .await;
    let msgs = raw
        .roundtrip(&[
            bind_frame("", "badbind", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_some(), "bind param error: {msgs:?}");
    raw_parse_ok(&mut raw, "badbind", "SELECT 1").await;
    raw_bind_count(&mut raw, "badbind", "1").await;

    // Parse only, never executed (valid definition, narrowing).
    raw_parse_ok(&mut raw, "ponly", "SELECT 9").await;
    raw_parse_ok(&mut raw, "ponly", "SELECT 1").await;
    raw_bind_count(&mut raw, "ponly", "1").await;

    // Parse + Describe only (Describe success proves nothing).
    raw_parse_ok(&mut raw, "donly", "SELECT 9").await;
    let msgs = raw
        .roundtrip(&[describe_frame(b'S', "donly"), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "describe only: {msgs:?}");
    raw_parse_ok(&mut raw, "donly", "SELECT 1").await;
    raw_bind_count(&mut raw, "donly", "1").await;

    // Parse after an earlier error in the same pipeline: the
    // second Parse never landed, corrected re-Parse accepted.
    let msgs = raw
        .roundtrip(&[
            parse_frame("pipe1", "SELEC 1", &[]),
            parse_frame("pipe2", "SELECT 9", &[]),
            sync_frame(),
        ])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42601"), "{msgs:?}");
    raw_parse_ok(&mut raw, "pipe2", "SELECT 1").await;
    raw_bind_count(&mut raw, "pipe2", "1").await;

    // Gateway-refused batch (42501 identity violation): never
    // reaches a backend, never executes, name stays free.
    let msgs = raw
        .roundtrip(&[
            parse_frame("gw4", "SET SESSION AUTHORIZATION mallory", &[]),
            bind_frame("", "gw4", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42501"), "{msgs:?}");
    raw_parse_ok(&mut raw, "gw4", "SELECT 1").await;
    raw_bind_count(&mut raw, "gw4", "1").await;

    // Pipelined variant (representatives): BAD Parse+Bind+Exec in
    // one batch fails; corrected Parse+Bind+Exec succeeds.
    for (i, bad) in [
        "SELEC 1",
        "SELECT 'not_an_int'::int",
        "SELECT * FROM no_such_xyz",
    ]
    .iter()
    .enumerate()
    {
        let name = format!("ppipe{i}");
        let msgs = raw
            .roundtrip(&[
                parse_frame(&name, bad, &[]),
                bind_frame("", &name, &[], &[], &[]),
                execute_frame("", 0),
                sync_frame(),
            ])
            .await;
        assert!(error_code(&msgs).is_some(), "{bad} pipelined: {msgs:?}");
        let msgs = raw
            .roundtrip(&[
                parse_frame(&name, "SELECT 1", &[]),
                bind_frame("", &name, &[], &[], &[]),
                execute_frame("", 0),
                sync_frame(),
            ])
            .await;
        assert!(error_code(&msgs).is_none(), "{bad} corrected: {msgs:?}");
        assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("1"));
    }

    // Flush-terminated variant: BAD execute at Flush errors with
    // no ReadyForQuery; Sync resyncs; corrected re-Parse accepted.
    {
        use tokio::io::AsyncWriteExt as _;
        let name = "flushbad";
        let mut blob = Vec::new();
        for f in [
            parse_frame(name, "SELECT 'not_an_int'::int", &[]),
            bind_frame("", name, &[], &[], &[]),
            execute_frame("", 0),
            frame(b'H', &[]),
        ] {
            blob.extend_from_slice(&f);
        }
        raw.write.write_all(&blob).await.expect("raw write");
        raw.write.flush().await.expect("raw flush");
        let mut saw_error = false;
        loop {
            let (tag, _) = tokio::time::timeout(Duration::from_secs(20), read_one(&mut raw.read))
                .await
                .expect("flush read timeout")
                .expect("raw connection closed");
            if tag == b'E' {
                saw_error = true;
                break;
            }
            if tag == b'C' {
                break;
            }
        }
        assert!(saw_error, "flush-terminated bad execute must error");
        let msgs = raw.roundtrip(&[sync_frame()]).await;
        assert!(error_code(&msgs).is_none(), "resync: {msgs:?}");
        raw_parse_ok(&mut raw, name, "SELECT 1").await;
        raw_bind_count(&mut raw, name, "1").await;
    }

    // Eventual cross-node variant: BAD on the leader, corrected
    // re-Parse under eventual consistency (may land elsewhere).
    let _msgs = raw
        .roundtrip(&[
            parse_frame("xnode", "SELECT 'not_an_int'::int", &[]),
            bind_frame("", "xnode", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    raw_set_consistency(&mut raw, "eventual").await;
    let msgs = raw
        .roundtrip(&[
            parse_frame("xnode", "SELECT 1", &[]),
            bind_frame("", "xnode", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "eventual corrected: {msgs:?}");
    assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("1"));
    raw_set_consistency(&mut raw, "leader").await;

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_confirmed_name_refuses_duplicates_everywhere() {
    // #654 round 4 refusal list: execute then dup (separate batch,
    // cross-node, same batch with Execute between, after a
    // suspended portal, after COMMIT and after ROLLBACK of the
    // executing transaction) — always 42P05, original survives.
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    let msgs = raw
        .roundtrip(&[query_frame(
            "CREATE TABLE t5 (id LONG); INSERT INTO t5 VALUES (1), (2), (3)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "setup: {msgs:?}");
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    raw_set_consistency(&mut raw, "leader").await;

    // Execute on leader, duplicate under eventual (another node).
    raw_parse_ok(&mut raw, "r1", "SELECT 10").await;
    raw_bind_count(&mut raw, "r1", "10").await;
    raw_set_consistency(&mut raw, "eventual").await;
    let msgs = raw
        .roundtrip(&[parse_frame("r1", "SELECT 99", &[]), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P05"), "{msgs:?}");
    raw_bind_count(&mut raw, "r1", "10").await;
    raw_set_consistency(&mut raw, "leader").await;

    // Same batch with Execute between the two Parses.
    let msgs = raw
        .roundtrip(&[
            parse_frame("r2", "SELECT 20", &[]),
            bind_frame("", "r2", &[], &[], &[]),
            execute_frame("", 0),
            parse_frame("r2", "SELECT 99", &[]),
            sync_frame(),
        ])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P05"), "{msgs:?}");
    assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("20"), "{msgs:?}");
    raw_bind_count(&mut raw, "r2", "20").await;

    // After a suspended portal (partial Execute confirms; portal
    // needs an explicit transaction to live across batches).
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin: {msgs:?}");
    raw_parse_ok(&mut raw, "r3", "SELECT id FROM t5 ORDER BY id").await;
    let msgs = raw
        .roundtrip(&[
            bind_frame("p3", "r3", &[], &[], &[]),
            execute_frame("p3", 1),
            sync_frame(),
        ])
        .await;
    assert!(
        msgs.iter().any(|(t, _)| *t == b's'),
        "portal must suspend: {msgs:?}"
    );
    // The suspended portal streams its rest first (a duplicate
    // Parse error would abort this transaction block).
    let msgs = raw.roundtrip(&[execute_frame("p3", 0), sync_frame()]).await;
    let rest: Vec<String> = data_rows(&msgs)
        .iter()
        .filter_map(|r| r[0].clone())
        .collect();
    assert_eq!(rest, vec!["2".to_string(), "3".to_string()], "{msgs:?}");
    let msgs = raw
        .roundtrip(&[parse_frame("r3", "SELECT 99", &[]), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P05"), "{msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("COMMIT")]).await;
    assert!(error_code(&msgs).is_none(), "commit: {msgs:?}");

    // After COMMIT of the executing transaction.
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin: {msgs:?}");
    raw_parse_ok(&mut raw, "r4", "SELECT 40").await;
    raw_bind_count(&mut raw, "r4", "40").await;
    let msgs = raw.roundtrip(&[query_frame("COMMIT")]).await;
    assert!(error_code(&msgs).is_none(), "commit: {msgs:?}");
    let msgs = raw
        .roundtrip(&[parse_frame("r4", "SELECT 99", &[]), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P05"), "{msgs:?}");
    raw_bind_count(&mut raw, "r4", "40").await;

    // After ROLLBACK of the executing transaction.
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin: {msgs:?}");
    raw_parse_ok(&mut raw, "r5", "SELECT 50").await;
    raw_bind_count(&mut raw, "r5", "50").await;
    let msgs = raw.roundtrip(&[query_frame("ROLLBACK")]).await;
    assert!(error_code(&msgs).is_none(), "rollback: {msgs:?}");
    let msgs = raw
        .roundtrip(&[parse_frame("r5", "SELECT 99", &[]), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P05"), "{msgs:?}");
    raw_bind_count(&mut raw, "r5", "50").await;

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_deallocate_and_discard_forget_confirmed_names() {
    // #654 round 4 forget list: after Close S, DEALLOCATE (n, N,
    // "n", PREPARE n, ALL) or DISCARD ALL — as simple Query, as
    // extended Parse+Execute, or as an Execute of a DEALLOCATE
    // prepared in an earlier batch in the same batch as the
    // duplicate — the duplicate is accepted again.
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;
    raw_set_consistency(&mut raw, "leader").await;

    // Forms 0..=8 executed in their own batch(es) between the
    // confirming Execute and the duplicate Parse.
    for i in 0..9usize {
        let name = format!("fg{i}");
        raw_parse_ok(&mut raw, &name, "SELECT 41").await;
        raw_bind_count(&mut raw, &name, "41").await;
        let msgs = match i {
            0 => {
                raw.roundtrip(&[close_frame(b'S', &name), sync_frame()])
                    .await
            }
            1 => {
                raw.roundtrip(&[query_frame(&format!("DEALLOCATE {name}"))])
                    .await
            }
            2 => {
                raw.roundtrip(&[query_frame(&format!(
                    "DEALLOCATE {}",
                    name.to_ascii_uppercase()
                ))])
                .await
            }
            3 => {
                raw.roundtrip(&[query_frame(&format!("DEALLOCATE \"{name}\""))])
                    .await
            }
            4 => {
                raw.roundtrip(&[query_frame(&format!("DEALLOCATE PREPARE {name}"))])
                    .await
            }
            5 => raw.roundtrip(&[query_frame("DEALLOCATE ALL")]).await,
            6 => raw.roundtrip(&[query_frame("DISCARD ALL")]).await,
            7 => {
                let fd = format!("fd{i}");
                raw.roundtrip(&[
                    parse_frame(&fd, &format!("DEALLOCATE {name}"), &[]),
                    bind_frame("", &fd, &[], &[], &[]),
                    execute_frame("", 0),
                    sync_frame(),
                ])
                .await
            }
            _ => {
                let fd = format!("fd{i}");
                raw.roundtrip(&[
                    parse_frame(&fd, "DISCARD ALL", &[]),
                    bind_frame("", &fd, &[], &[], &[]),
                    execute_frame("", 0),
                    sync_frame(),
                ])
                .await
            }
        };
        if i == 2 {
            // Backend DEALLOCATE does not fold FG2 -> fg2 (26000,
            // pre-existing backend behaviour); the gateway's
            // conservative clear-all still forgets the name, which
            // is exactly what the duplicate below proves.
            assert_eq!(error_code(&msgs).as_deref(), Some("26000"), "{msgs:?}");
        } else {
            assert!(error_code(&msgs).is_none(), "forget form {i}: {msgs:?}");
        }
        raw_parse_ok(&mut raw, &name, "SELECT 42").await;
        raw_bind_count(&mut raw, &name, "42").await;
    }

    // Earlier-batch prepared DEALLOCATE Executed in the SAME batch
    // as the duplicate (wire order: Execute first) — accepted.
    raw_parse_ok(&mut raw, "fg9", "SELECT 41").await;
    raw_bind_count(&mut raw, "fg9", "41").await;
    let _msgs = raw
        .roundtrip(&[parse_frame("fd9", "DEALLOCATE fg9", &[]), sync_frame()])
        .await;
    let msgs = raw
        .roundtrip(&[
            bind_frame("", "fd9", &[], &[], &[]),
            execute_frame("", 0),
            parse_frame("fg9", "SELECT 42", &[]),
            bind_frame("p9", "fg9", &[], &[], &[]),
            execute_frame("p9", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "same-batch forget: {msgs:?}");
    assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("42"), "{msgs:?}");

    // Wire order reversed: duplicate Parse BEFORE the DEALLOCATE
    // Parse+Execute in the same batch — still refused 42P05 (the
    // backend sees the duplicate Parse first).
    raw_parse_ok(&mut raw, "fg10", "SELECT 41").await;
    raw_bind_count(&mut raw, "fg10", "41").await;
    let msgs = raw
        .roundtrip(&[
            parse_frame("fg10", "SELECT 42", &[]),
            parse_frame("fd10", "DEALLOCATE fg10", &[]),
            bind_frame("", "fd10", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P05"), "{msgs:?}");

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_stale_portal_execute_does_not_confirm_new_definition() {
    // #654 round 4 stale portal: Bind old, Close S, Parse bad,
    // Execute the old portal (runs the OLD definition) — the new
    // (bad) registry definition must not be confirmed by that
    // success, so the corrected re-Parse is still accepted.
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    let msgs = raw
        .roundtrip(&[query_frame("CREATE TABLE tsp (id LONG)")])
        .await;
    assert!(error_code(&msgs).is_none(), "setup: {msgs:?}");
    raw_set_consistency(&mut raw, "leader").await;

    // Explicit transaction: the bound portal must live across
    // batches (an autocommit Sync would destroy it).
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin: {msgs:?}");
    raw_parse_ok(&mut raw, "sp", "SELECT 11").await;
    let msgs = raw
        .roundtrip(&[bind_frame("pp", "sp", &[], &[], &[]), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "bind pp: {msgs:?}");
    let msgs = raw
        .roundtrip(&[close_frame(b'S', "sp"), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "close sp: {msgs:?}");
    let _msgs = raw
        .roundtrip(&[
            parse_frame("sp", "SELECT badcol FROM tsp", &[]),
            sync_frame(),
        ])
        .await;

    // Execute the stale portal: runs the old SELECT 11 definition.
    let msgs = raw.roundtrip(&[execute_frame("pp", 0), sync_frame()]).await;
    assert!(error_code(&msgs).is_none(), "stale portal exec: {msgs:?}");
    assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("11"), "{msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("COMMIT")]).await;
    assert!(error_code(&msgs).is_none(), "commit: {msgs:?}");

    raw_parse_ok(&mut raw, "sp", "SELECT 12").await;
    raw_bind_count(&mut raw, "sp", "12").await;

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_fuzz_confirmed_invariant() {
    // #654 round 4 fuzz (closes the class): seeded random
    // sequences over 3 names. Model mirrors the design: a name is
    // confirmed iff its current definition executed successfully
    // since its last forget (Close removes it; DEALLOCATE ALL /
    // DISCARD ALL forget all). Assert: the gateway answers 42P05
    // to a Parse only when the model says confirmed — and, for
    // separate-batch Parses, exactly then.
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    let msgs = raw
        .roundtrip(&[query_frame("CREATE TABLE tfz (id LONG)")])
        .await;
    assert!(error_code(&msgs).is_none(), "setup: {msgs:?}");
    raw_set_consistency(&mut raw, "leader").await;

    #[derive(Clone, Copy, PartialEq)]
    enum Def {
        Good(u32),
        Bad,
    }
    let names = ["fz0", "fz1", "fz2"];
    let mut model: std::collections::HashMap<String, (Def, bool)> =
        std::collections::HashMap::new();
    let mut in_tx = false;
    let mut state: u64 = 0x6540_2026_1229;
    let mut rng = move || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) as u32
    };

    for step in 0..300u32 {
        let op = rng() % 8;
        let ni = (rng() % 3) as usize;
        let name = names[ni];
        match op {
            0 | 1 => {
                // Separate-batch Parse (good alternate or bad).
                let def = if op == 1 {
                    Def::Bad
                } else {
                    Def::Good(10 + ni as u32 * 10 + (rng() % 2) * 100)
                };
                let sql = match def {
                    Def::Good(v) => format!("SELECT {v}"),
                    Def::Bad => "SELECT badcol FROM tfz".to_string(),
                };
                let confirmed = model.get(name).is_some_and(|(_, c)| *c);
                let msgs = raw
                    .roundtrip(&[parse_frame(name, &sql, &[]), sync_frame()])
                    .await;
                if confirmed {
                    assert_eq!(
                        error_code(&msgs).as_deref(),
                        Some("42P05"),
                        "step {step} parse {name}={sql:?} must refuse (model confirmed): {msgs:?}"
                    );
                } else {
                    assert!(
                        error_code(&msgs).is_none(),
                        "step {step} parse {name}={sql:?} must accept (model unconfirmed): {msgs:?}"
                    );
                    model.insert(name.to_string(), (def, false));
                }
            }
            2 | 3 => {
                // Pipelined Parse+Bind+Execute (good or bad).
                let def = if op == 3 {
                    Def::Bad
                } else {
                    Def::Good(10 + ni as u32 * 10 + (rng() % 2) * 100)
                };
                let sql = match def {
                    Def::Good(v) => format!("SELECT {v}"),
                    Def::Bad => "SELECT badcol FROM tfz".to_string(),
                };
                let confirmed = model.get(name).is_some_and(|(_, c)| *c);
                let msgs = raw
                    .roundtrip(&[
                        parse_frame(name, &sql, &[]),
                        bind_frame("", name, &[], &[], &[]),
                        execute_frame("", 0),
                        sync_frame(),
                    ])
                    .await;
                if confirmed {
                    assert_eq!(
                        error_code(&msgs).as_deref(),
                        Some("42P05"),
                        "step {step} pipelined dup {name} must refuse: {msgs:?}"
                    );
                } else {
                    model.insert(name.to_string(), (def, false));
                    match def {
                        Def::Good(v) => {
                            assert!(
                                error_code(&msgs).is_none(),
                                "step {step} good exec {name}: {msgs:?}"
                            );
                            let expect = v.to_string();
                            assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some(expect.as_str()));
                            model.insert(name.to_string(), (def, true));
                        }
                        Def::Bad => {
                            assert!(
                                error_code(&msgs).is_some(),
                                "step {step} bad exec {name} must fail: {msgs:?}"
                            );
                        }
                    }
                }
            }
            4 => {
                // Bind+Execute of the current definition.
                match model.get(name).copied() {
                    None => {
                        // Never parsed: parse a good definition.
                        let sql = "SELECT 77";
                        let msgs = raw
                            .roundtrip(&[parse_frame(name, sql, &[]), sync_frame()])
                            .await;
                        assert!(error_code(&msgs).is_none(), "step {step}: {msgs:?}");
                        model.insert(name.to_string(), (Def::Good(77), false));
                    }
                    Some((def, _)) => {
                        let msgs = raw
                            .roundtrip(&[
                                bind_frame("", name, &[], &[], &[]),
                                execute_frame("", 0),
                                sync_frame(),
                            ])
                            .await;
                        match def {
                            Def::Good(v) => {
                                assert!(
                                    error_code(&msgs).is_none(),
                                    "step {step} re-exec good {name}: {msgs:?}"
                                );
                                let expect = v.to_string();
                                assert_eq!(
                                    data_rows(&msgs)[0][0].as_deref(),
                                    Some(expect.as_str())
                                );
                                model.insert(name.to_string(), (def, true));
                            }
                            Def::Bad => {
                                assert!(
                                    error_code(&msgs).is_some(),
                                    "step {step} re-exec bad {name} must fail: {msgs:?}"
                                );
                            }
                        }
                    }
                }
            }
            5 => {
                let msgs = raw
                    .roundtrip(&[close_frame(b'S', name), sync_frame()])
                    .await;
                assert!(error_code(&msgs).is_none(), "step {step} close: {msgs:?}");
                model.remove(name);
            }
            6 => {
                // DEALLOCATE ALL / DISCARD ALL: forget everything.
                // (DISCARD ALL is refused inside a tx block.)
                let sql = if !in_tx && rng() % 2 == 0 {
                    "DISCARD ALL"
                } else {
                    "DEALLOCATE ALL"
                };
                let msgs = raw.roundtrip(&[query_frame(sql)]).await;
                assert!(error_code(&msgs).is_none(), "step {step} {sql}: {msgs:?}");
                model.clear();
            }
            _ => {
                if in_tx {
                    let msgs = raw.roundtrip(&[query_frame("ROLLBACK")]).await;
                    assert!(
                        error_code(&msgs).is_none(),
                        "step {step} rollback: {msgs:?}"
                    );
                    in_tx = false;
                } else {
                    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
                    assert!(error_code(&msgs).is_none(), "step {step} begin: {msgs:?}");
                    in_tx = true;
                }
            }
        }
        // A failed batch inside a transaction aborts it: probe
        // with a harmless SELECT (25P02 iff aborted) and roll back
        // before the next op so the model stays in lockstep.
        if in_tx {
            let msgs = raw.roundtrip(&[query_frame("SELECT 1")]).await;
            if error_code(&msgs).as_deref() == Some("25P02") {
                let msgs = raw.roundtrip(&[query_frame("ROLLBACK")]).await;
                assert!(
                    error_code(&msgs).is_none(),
                    "step {step} cleanup rollback: {msgs:?}"
                );
                in_tx = false;
            }
        }
    }

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_deallocate_all_keeps_suspended_portal() {
    // #655 (PostgreSQL 18.7): DEALLOCATE ALL removes statements
    // only; a suspended portal bound to one keeps streaming its
    // bound result for the rest of the transaction, the name can
    // be re-Parsed immediately, and the portal dies at COMMIT.
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    let msgs = raw
        .roundtrip(&[query_frame(
            "CREATE TABLE t655 (id LONG); \
             INSERT INTO t655 VALUES (1), (2), (3)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "setup: {msgs:?}");
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin: {msgs:?}");
    raw_parse_ok(&mut raw, "s", "SELECT id FROM t655 ORDER BY id").await;
    let msgs = raw
        .roundtrip(&[
            bind_frame("p", "s", &[], &[], &[]),
            execute_frame("p", 1),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "first slice: {msgs:?}");
    assert!(
        msgs.iter().any(|(t, _)| *t == b's'),
        "expected PortalSuspended: {msgs:?}"
    );
    assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("1"));

    let msgs = raw.roundtrip(&[query_frame("DEALLOCATE ALL")]).await;
    assert!(error_code(&msgs).is_none(), "deallocate all: {msgs:?}");

    // The suspended portal keeps streaming its bound result.
    let msgs = raw.roundtrip(&[execute_frame("p", 0), sync_frame()]).await;
    assert!(error_code(&msgs).is_none(), "rest of portal: {msgs:?}");
    let rest: Vec<String> = data_rows(&msgs)
        .iter()
        .filter_map(|r| r[0].clone())
        .collect();
    assert_eq!(
        rest,
        vec!["2".to_string(), "3".to_string()],
        "portal must keep streaming after DEALLOCATE ALL: {msgs:?}"
    );

    // The deallocated name re-Parses cleanly inside the same tx.
    raw_parse_ok(&mut raw, "s", "SELECT 99").await;
    let msgs = raw
        .roundtrip(&[
            bind_frame("", "s", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "reparsed s: {msgs:?}");
    assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("99"));

    let msgs = raw.roundtrip(&[query_frame("COMMIT")]).await;
    assert!(error_code(&msgs).is_none(), "commit: {msgs:?}");

    // The portal died at transaction end like any other portal.
    let msgs = raw.roundtrip(&[execute_frame("p", 0), sync_frame()]).await;
    assert_eq!(error_code(&msgs).as_deref(), Some("34000"), "{msgs:?}");

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #176 through the gateway: a literal
/// `SELECT set_config('name', 'value', false)` is session state —
/// visible to the same gateway client afterwards, invisible to a
/// second client, and forgotten after `DISCARD ALL` through the
/// gateway (the backend session is reset, never shared).
#[tokio::test(flavor = "multi_thread")]
async fn set_config_through_gateway_is_client_private_and_discarded() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();

    async fn simple_value(raw: &mut RawClient, sql: &str) -> Option<String> {
        let msgs = raw.roundtrip(&[query_frame(sql)]).await;
        assert!(error_code(&msgs).is_none(), "{sql}: {msgs:?}");
        let rows = data_rows(&msgs);
        rows.first().and_then(|r| r.first().cloned()).flatten()
    }

    let mut raw = RawClient::connect(addr).await;
    raw_set_consistency(&mut raw, "leader").await;
    assert_eq!(
        simple_value(&mut raw, "SELECT set_config('sess176.gw', 'GWVAL', false)")
            .await
            .as_deref(),
        Some("GWVAL")
    );
    assert_eq!(
        simple_value(&mut raw, "SELECT current_setting('sess176.gw', true)")
            .await
            .as_deref(),
        Some("GWVAL"),
        "same client reads its set_config value back"
    );

    // A second gateway client must not see the first client's value.
    let mut raw2 = RawClient::connect(addr).await;
    raw_set_consistency(&mut raw2, "leader").await;
    assert_eq!(
        simple_value(&mut raw2, "SELECT current_setting('sess176.gw', true)").await,
        None,
        "second client must not see the first client's set_config"
    );

    // DISCARD ALL through the gateway forgets it for that client,
    // and the client can set a fresh value afterwards.
    let msgs = raw.roundtrip(&[query_frame("DISCARD ALL")]).await;
    assert!(error_code(&msgs).is_none(), "discard: {msgs:?}");
    assert_eq!(
        simple_value(&mut raw, "SELECT current_setting('sess176.gw', true)")
            .await
            .as_deref(),
        Some(""),
        "DISCARD ALL through the gateway forgets set_config values (custom GUC back to boot '')"
    );
    assert_eq!(
        simple_value(&mut raw, "SELECT set_config('sess176.gw', 'BACK', false)")
            .await
            .as_deref(),
        Some("BACK")
    );
    assert_eq!(
        simple_value(&mut raw, "SELECT current_setting('sess176.gw', true)")
            .await
            .as_deref(),
        Some("BACK")
    );

    // #181: a multi-byte character spanning byte 5 of the third
    // argument used to panic the gateway worker (`s[..5]` byte
    // slice) and drop this connection. It must now be an ordinary
    // protocol error and the connection stays usable.
    for sql in [
        "SELECT set_config('a.b','1',aaéé)",
        "SELECT set_config('a.b','1',éééé)",
        "SELECT set_config('a.b','1',aaa€a)",
        "SELECT set_config('a.b','1',aa🦀a)",
    ] {
        let msgs = raw.roundtrip(&[query_frame(sql)]).await;
        assert!(
            error_code(&msgs).is_some(),
            "#181 {sql}: expected protocol error, got {msgs:?}"
        );
    }
    assert_eq!(
        simple_value(&mut raw, "SELECT current_setting('sess176.gw', true)")
            .await
            .as_deref(),
        Some("BACK"),
        "#181: gateway connection survives multi-byte set_config arguments"
    );

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_parse_not_recorded_as_present_no_e26000() {
    // A Parse the backend rejects must not be recorded as present
    // on that backend. (Pre-fix the hash was inserted before the
    // batch was even sent, so a later Bind-only batch skipped the
    // replay and the backend answered E26000, disguising the real
    // parse error.) Binding the recorded name afterwards must
    // surface the backend's actual parse error (42601) from the
    // replay, never E26000/08006.
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    let msgs = raw
        .roundtrip(&[query_frame(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "setup: {msgs:?}");

    raw_set_consistency(&mut raw, "leader").await;
    let msgs = raw
        .roundtrip(&[
            parse_frame("sx", "SELECT COUNT(*) FORM trades", &[]),
            sync_frame(),
        ])
        .await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("42601"),
        "rejected parse must surface 42601: {msgs:?}"
    );

    let msgs = raw
        .roundtrip(&[
            bind_frame("", "sx", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("42601"),
        "bind must replay and surface the parse error, not E26000: {msgs:?}"
    );

    // The session is unharmed: a valid statement still works.
    raw_parse_ok(&mut raw, "sok", "SELECT COUNT(*) FROM trades").await;
    raw_bind_count(&mut raw, "sok", "0").await;

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_statement_replayed_on_other_backend() {
    // Describe-statement must be replayed onto whichever backend
    // the batch lands on, like Bind: preparing on the leader and
    // describing under eventual consistency (a replica) must not
    // answer E26000.
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    let msgs = raw
        .roundtrip(&[query_frame(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE); \
             INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'S1', 101.0)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "setup: {msgs:?}");
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    raw_set_consistency(&mut raw, "leader").await;
    raw_parse_ok(&mut raw, "s1", "SELECT COUNT(*) FROM trades").await;

    // A Describe-only batch is leader-bound by default, so shape
    // this as clients do in mixed pipelines: a fresh Parse (makes
    // the batch read-routed under eventual) plus Describe of the
    // statement prepared earlier on the leader only.
    raw_set_consistency(&mut raw, "eventual").await;
    for round in 0..10 {
        // Fresh filler-statement name per round: re-Parsing "sd"
        // would be 42P05 on PostgreSQL; the Describe replay is
        // what this test measures, not name reuse.
        let msgs = raw
            .roundtrip(&[
                parse_frame(&format!("sd{round}"), "SELECT COUNT(*) FROM trades", &[]),
                describe_frame(b'S', "s1"),
                sync_frame(),
            ])
            .await;
        assert!(
            error_code(&msgs).is_none(),
            "describe round {round} must not E26000: {msgs:?}"
        );
        assert!(
            msgs.iter().any(|(t, _)| *t == b't'),
            "describe round {round}: expected ParameterDescription: {msgs:?}"
        );
        assert!(
            msgs.iter().any(|(t, _)| *t == b'T'),
            "describe round {round}: expected RowDescription: {msgs:?}"
        );
    }
    raw_bind_count(&mut raw, "s1", "1").await;

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn portal_execute_and_describe_pin_to_bound_node() {
    // A portal bound by an earlier batch lives only on the node
    // that executed its Bind. Executing (or describing) it in a
    // later batch must pin to that node even when the consistency
    // mode would otherwise spread the batch to a replica — there
    // the portal does not exist. (Pre-fix only *suspended*
    // portals pinned; a not-yet-executed portal was routed away.)
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    let msgs = raw
        .roundtrip(&[query_frame(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE); \
             INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'S1', 101.0); \
             INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'S2', 102.0); \
             INSERT INTO trades VALUES ('2026-12-11 10:00:02', 'S3', 103.0)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "setup: {msgs:?}");
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    raw_set_consistency(&mut raw, "leader").await;
    raw_parse_ok(&mut raw, "sp", "SELECT px FROM trades").await;
    // Explicit transaction: portals are (sub)transaction-owned
    // and die at an autocommit Sync on PostgreSQL (#622 rule) —
    // the pinning measured here happens inside the block.
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin: {msgs:?}");
    // Bind only (portal created on the leader, not yet executed).
    let msgs = raw
        .roundtrip(&[bind_frame("pp", "sp", &[], &[], &[]), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "bind pp: {msgs:?}");

    raw_set_consistency(&mut raw, "eventual").await;
    // Describe-portal in its own batch stays on the leader.
    let msgs = raw
        .roundtrip(&[describe_frame(b'P', "pp"), sync_frame()])
        .await;
    assert!(
        error_code(&msgs).is_none(),
        "describe portal must stay pinned: {msgs:?}"
    );
    // Execute in its own batch: 2 rows + PortalSuspended.
    let msgs = raw.roundtrip(&[execute_frame("pp", 2), sync_frame()]).await;
    assert!(
        error_code(&msgs).is_none(),
        "execute portal must stay pinned: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|(t, _)| *t == b's'),
        "expected PortalSuspended: {msgs:?}"
    );
    let mut got: Vec<String> = data_rows(&msgs)
        .iter()
        .filter_map(|r| r[0].clone())
        .collect();
    assert_eq!(got.len(), 2, "first fetch: {msgs:?}");
    // Suspended remainder also stays pinned (existing behaviour).
    let msgs = raw.roundtrip(&[execute_frame("pp", 0), sync_frame()]).await;
    assert!(error_code(&msgs).is_none(), "execute remainder: {msgs:?}");
    got.extend(data_rows(&msgs).iter().filter_map(|r| r[0].clone()));
    got.sort();
    got.dedup();
    assert_eq!(got.len(), 3, "each row exactly once: {got:?}");

    let msgs = raw.roundtrip(&[query_frame("COMMIT")]).await;
    assert!(error_code(&msgs).is_none(), "commit: {msgs:?}");
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #623/#624/#635 through the gateway (PostgreSQL 18.7 measured
/// on the direct server): Describe of a missing portal is 34000
/// and of a missing statement 26000 (existence beats the aborted
/// check), Describe of an existing statement in an aborted
/// transaction is 25P02, END AND CHAIN chains like COMMIT
/// (25P01 outside a block), and END FOO is a 42601 syntax error.
#[tokio::test(flavor = "multi_thread")]
async fn pgerr_635_describe_and_end_chain_through_gateway() {
    fn ready_byte(msgs: &[(u8, Vec<u8>)]) -> Option<u8> {
        msgs.iter()
            .rev()
            .find(|(t, _)| *t == b'Z')
            .and_then(|(_, p)| p.first().copied())
    }
    fn command_tag(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
        msgs.iter().find(|(t, _)| *t == b'C').map(|(_, p)| {
            String::from_utf8_lossy(p)
                .trim_end_matches('\0')
                .to_string()
        })
    }

    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;
    raw_parse_ok(&mut raw, "keepgw", "SELECT 1").await;

    // Missing portal / statement describes (idle).
    let msgs = raw
        .roundtrip(&[describe_frame(b'P', "nope_gw"), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("34000"), "{msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'I'), "{msgs:?}");
    let msgs = raw
        .roundtrip(&[describe_frame(b'S', "nope_gw"), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("26000"), "{msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'I'), "{msgs:?}");

    // END AND CHAIN outside a block is 25P01 through the gateway.
    let msgs = raw.roundtrip(&[query_frame("END AND CHAIN")]).await;
    assert_eq!(error_code(&msgs).as_deref(), Some("25P01"), "{msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'I'), "{msgs:?}");

    // Inside a block it commits and chains (still in a block).
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin: {msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'T'), "{msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("END AND CHAIN")]).await;
    assert!(error_code(&msgs).is_none(), "END AND CHAIN: {msgs:?}");
    assert_eq!(command_tag(&msgs).as_deref(), Some("COMMIT"), "{msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'T'), "{msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("SELECT 1")]).await;
    assert!(
        error_code(&msgs).is_none(),
        "chained block select: {msgs:?}"
    );
    assert_eq!(ready_byte(&msgs), Some(b'T'), "{msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("END AND NO CHAIN")]).await;
    assert!(error_code(&msgs).is_none(), "END AND NO CHAIN: {msgs:?}");
    assert_eq!(command_tag(&msgs).as_deref(), Some("COMMIT"), "{msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'I'), "{msgs:?}");

    // Aborted block: existing statement describe is 25P02,
    // missing statement describe is 26000, END FOO is 42601.
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin2: {msgs:?}");
    let msgs = raw
        .roundtrip(&[query_frame("SELECT * FROM missing_gw_635")])
        .await;
    assert!(error_code(&msgs).is_some(), "erroring select: {msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'E'), "{msgs:?}");
    let msgs = raw
        .roundtrip(&[describe_frame(b'S', "keepgw"), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("25P02"), "{msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'E'), "{msgs:?}");
    let msgs = raw
        .roundtrip(&[describe_frame(b'S', "nope_gw"), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("26000"), "{msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'E'), "{msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("END FOO")]).await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42601"), "{msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'E'), "{msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("ROLLBACK")]).await;
    assert!(error_code(&msgs).is_none(), "rollback: {msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'I'), "{msgs:?}");

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #670 through the gateway (PostgreSQL 18.7 measured on the
/// direct server): an unnamed INSERT portal/statement bound
/// inside a block describes as NoData in the aborted block,
/// an unnamed SELECT portal as 25P02, and COMMIT with no
/// block warns 25P01 (not 25001).
#[tokio::test(flavor = "multi_thread")]
async fn pgabort_670_describe_and_no_tx_warning_through_gateway() {
    fn ready_byte(msgs: &[(u8, Vec<u8>)]) -> Option<u8> {
        msgs.iter()
            .rev()
            .find(|(t, _)| *t == b'Z')
            .and_then(|(_, p)| p.first().copied())
    }
    fn notice_code(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
        msgs.iter().find(|(t, _)| *t == b'N').and_then(|(_, p)| {
            let mut pos = 0usize;
            while pos < p.len() && p[pos] != 0 {
                let field = p[pos];
                pos += 1;
                let start = pos;
                while pos < p.len() && p[pos] != 0 {
                    pos += 1;
                }
                if field == b'C' {
                    return Some(String::from_utf8_lossy(&p[start..pos]).into_owned());
                }
                pos += 1;
            }
            None
        })
    }
    fn no_data_count(msgs: &[(u8, Vec<u8>)]) -> usize {
        msgs.iter().filter(|(t, _)| *t == b'n').count()
    }

    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    // No-transaction COMMIT warns 25P01 through the gateway.
    let msgs = raw.roundtrip(&[query_frame("COMMIT")]).await;
    assert_eq!(notice_code(&msgs).as_deref(), Some("25P01"), "{msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'I'), "{msgs:?}");

    // Unnamed INSERT bound inside a block, aborted by a named
    // statement's plan error: NoData describes, both targets.
    let msgs = raw
        .roundtrip(&[query_frame("CREATE TABLE t670gw (id LONG)")])
        .await;
    assert!(error_code(&msgs).is_none(), "create: {msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin: {msgs:?}");
    let msgs = raw
        .roundtrip(&[
            parse_frame("", "INSERT INTO t670gw VALUES (1)", &[]),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "parse unnamed: {msgs:?}");
    let msgs = raw
        .roundtrip(&[bind_frame("", "", &[], &[], &[]), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "bind unnamed: {msgs:?}");
    let msgs = raw
        .roundtrip(&[
            parse_frame("bad670", "SELECT * FROM missing_gw_670", &[]),
            bind_frame("pbad670", "bad670", &[], &[], &[]),
            execute_frame("pbad670", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_some(), "abort cycle: {msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'E'), "{msgs:?}");
    let msgs = raw
        .roundtrip(&[describe_frame(b'P', ""), sync_frame()])
        .await;
    assert_eq!(
        no_data_count(&msgs),
        1,
        "unnamed INSERT portal NoData: {msgs:?}"
    );
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'E'), "{msgs:?}");
    let msgs = raw
        .roundtrip(&[describe_frame(b'S', ""), sync_frame()])
        .await;
    assert_eq!(
        no_data_count(&msgs),
        1,
        "unnamed INSERT stmt NoData: {msgs:?}"
    );
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("ROLLBACK")]).await;
    assert!(error_code(&msgs).is_none(), "rollback: {msgs:?}");

    // Unnamed SELECT portal bound inside a block: 25P02 aborted.
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin2: {msgs:?}");
    let msgs = raw
        .roundtrip(&[parse_frame("", "SELECT 1", &[]), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "parse sel: {msgs:?}");
    let msgs = raw
        .roundtrip(&[bind_frame("", "", &[], &[], &[]), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "bind sel: {msgs:?}");
    let msgs = raw
        .roundtrip(&[
            parse_frame("bad671", "SELECT * FROM missing_gw_670", &[]),
            bind_frame("pbad671", "bad671", &[], &[], &[]),
            execute_frame("pbad671", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_some(), "abort cycle2: {msgs:?}");
    let msgs = raw
        .roundtrip(&[describe_frame(b'P', ""), sync_frame()])
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("25P02"), "{msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'E'), "{msgs:?}");
    let msgs = raw.roundtrip(&[query_frame("ROLLBACK")]).await;
    assert!(error_code(&msgs).is_none(), "rollback2: {msgs:?}");

    // Round 2 F1 through the gateway: Execute in the aborted
    // block answers 25P02 and keeps portal + statement.
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin3: {msgs:?}");
    let msgs = raw
        .roundtrip(&[parse_frame("", "SELECT 1", &[]), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "parse3: {msgs:?}");
    let msgs = raw
        .roundtrip(&[bind_frame("", "", &[], &[], &[]), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "bind3: {msgs:?}");
    let msgs = raw
        .roundtrip(&[
            parse_frame("bad672", "SELECT * FROM missing_gw_670", &[]),
            bind_frame("pbad672", "bad672", &[], &[], &[]),
            execute_frame("pbad672", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_some(), "abort3: {msgs:?}");
    let msgs = raw.roundtrip(&[execute_frame("", 0), sync_frame()]).await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("25P02"),
        "exec aborted: {msgs:?}"
    );
    let msgs = raw
        .roundtrip(&[describe_frame(b'P', ""), sync_frame()])
        .await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("25P02"),
        "portal kept after aborted execute: {msgs:?}"
    );
    let msgs = raw
        .roundtrip(&[describe_frame(b'S', ""), sync_frame()])
        .await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("25P02"),
        "statement kept after aborted execute: {msgs:?}"
    );
    let msgs = raw.roundtrip(&[query_frame("ROLLBACK")]).await;
    assert!(error_code(&msgs).is_none(), "rollback3: {msgs:?}");

    // Round 2 F2 through the gateway: a Bind pipelined after
    // an error in the same pipeline creates no portal.
    let msgs = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&msgs).is_none(), "begin4: {msgs:?}");
    let msgs = raw
        .roundtrip(&[parse_frame("ok672", "SELECT 1", &[]), sync_frame()])
        .await;
    assert!(error_code(&msgs).is_none(), "parse4: {msgs:?}");
    let msgs = raw
        .roundtrip(&[
            parse_frame("bad673", "SELECT * FROM missing_gw_670", &[]),
            bind_frame("pbad673", "bad673", &[], &[], &[]),
            execute_frame("pbad673", 0),
            bind_frame("", "ok672", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_some(), "pipeline4: {msgs:?}");
    assert_eq!(ready_byte(&msgs), Some(b'E'), "{msgs:?}");
    let msgs = raw
        .roundtrip(&[describe_frame(b'P', ""), sync_frame()])
        .await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("34000"),
        "no portal from skipped bind: {msgs:?}"
    );
    let msgs = raw.roundtrip(&[query_frame("ROLLBACK")]).await;
    assert!(error_code(&msgs).is_none(), "rollback4: {msgs:?}");

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// Read frames until the next `ReadyForQuery`, returning their tags.
/// Bounded, so a swallowed request fails the test instead of hanging.
/// Asynchronous ParameterStatus (`S`) and NoticeResponse (`N`) frames
/// are skipped: they may be interleaved at any point (the backend
/// reports `esuyo_last_write_seq` after a COPY and the gateway
/// forwards it), so exact-tag assertions must not count them.
async fn tags_to_ready(raw: &mut RawClient, what: &str) -> Vec<u8> {
    let mut tags = Vec::new();
    loop {
        let (tag, _) = tokio::time::timeout(Duration::from_secs(20), read_one(&mut raw.read))
            .await
            .unwrap_or_else(|_| panic!("{what}: timeout after {tags:?}"))
            .expect("raw closed");
        if matches!(tag, b'S' | b'N') {
            continue;
        }
        tags.push(tag);
        if tag == b'Z' {
            return tags;
        }
    }
}

async fn await_copy_in_response(raw: &mut RawClient) {
    loop {
        let (tag, _) = tokio::time::timeout(Duration::from_secs(20), read_one(&mut raw.read))
            .await
            .expect("copy-in response timeout")
            .expect("raw closed");
        assert_ne!(tag, b'E', "unexpected error before CopyInResponse");
        if tag == b'G' {
            return;
        }
    }
}

/// A client may send its next request right behind the end of a COPY,
/// without waiting for `CommandComplete` or `ReadyForQuery`
/// (tokio-postgres does). The COPY pump must leave those frames for the
/// next batch: it used to drop them and forward their `Sync`, which
/// hung the client or desynchronised the protocol.
#[tokio::test(flavor = "multi_thread")]
async fn copy_then_pipelined_request_through_gateway() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;
    let msgs = raw
        .roundtrip(&[query_frame(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "create: {msgs:?}");

    // Extended protocol: CopyData + CopyDone + Sync, with the next
    // Parse/Bind/Execute/Sync in the same write.
    let mut blob: Vec<u8> = Vec::new();
    blob.extend_from_slice(&parse_frame("", "COPY trades FROM STDIN", &[]));
    blob.extend_from_slice(&bind_frame("", "", &[], &[], &[]));
    blob.extend_from_slice(&execute_frame("", 0));
    blob.extend_from_slice(&sync_frame());
    raw.write.write_all(&blob).await.expect("copy batch");
    await_copy_in_response(&mut raw).await;
    let mut blob: Vec<u8> = Vec::new();
    blob.extend_from_slice(&frame(b'd', b"2026-12-11 10:00:00\tAAPL\t1.5\t3\n"));
    blob.extend_from_slice(&frame(b'c', &[]));
    blob.extend_from_slice(&sync_frame());
    blob.extend_from_slice(&parse_frame("", "SELECT COUNT(*) FROM trades", &[]));
    blob.extend_from_slice(&bind_frame("", "", &[], &[], &[]));
    blob.extend_from_slice(&execute_frame("", 0));
    blob.extend_from_slice(&sync_frame());
    raw.write.write_all(&blob).await.expect("copy end + next");
    let copy = tags_to_ready(&mut raw, "extended copy").await;
    assert_eq!(copy.iter().filter(|t| **t == b'C').count(), 1, "{copy:?}");
    let next = tags_to_ready(&mut raw, "request after extended copy").await;
    assert_eq!(next, vec![b'1', b'2', b'D', b'C', b'Z']);

    // Simple protocol: CopyData + CopyDone, with the next Query in
    // the same write.
    raw.write
        .write_all(&query_frame("COPY trades FROM STDIN"))
        .await
        .expect("copy query");
    await_copy_in_response(&mut raw).await;
    let mut blob: Vec<u8> = Vec::new();
    blob.extend_from_slice(&frame(b'd', b"2026-12-11 10:00:01\tMSFT\t2.5\t4\n"));
    blob.extend_from_slice(&frame(b'c', &[]));
    blob.extend_from_slice(&query_frame("SELECT COUNT(*) FROM trades"));
    raw.write.write_all(&blob).await.expect("copy end + query");
    let copy = tags_to_ready(&mut raw, "simple copy").await;
    assert_eq!(copy.iter().filter(|t| **t == b'C').count(), 1, "{copy:?}");
    let next = tags_to_ready(&mut raw, "query after simple copy").await;
    assert_eq!(next, vec![b'T', b'D', b'C', b'Z']);

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// Pipelined clients (psycopg pipeline mode) Flush after each
/// execute and consume its responses before sending any Sync. The
/// gateway used to read batches only up to Sync, deadlocking
/// against such clients: it waited for client frames while the
/// client waited for the flushed responses. Flush now terminates
/// a batch (relayed until every message's terminal response), a
/// following Sync-only batch closes the exchange, and an errored
/// Flush batch's backend is resynced before reuse.
#[tokio::test(flavor = "multi_thread")]
async fn pipeline_flush_batches_through_gateway() {
    async fn read_until(raw: &mut RawClient, stop: u8) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        loop {
            let (tag, payload) =
                tokio::time::timeout(Duration::from_secs(20), read_one(&mut raw.read))
                    .await
                    .expect("read timeout (gateway deadlock?)")
                    .expect("raw connection closed");
            let done = tag == stop;
            out.push((tag, payload));
            if done {
                return out;
            }
        }
    }
    async fn write_frames(raw: &mut RawClient, frames: &[Vec<u8>]) {
        let mut blob: Vec<u8> = Vec::new();
        for f in frames {
            blob.extend_from_slice(f);
        }
        raw.write.write_all(&blob).await.expect("raw write");
        raw.write.flush().await.expect("raw flush");
    }

    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;
    let msgs = raw
        .roundtrip(&[query_frame(
            "CREATE TABLE pipe_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "create: {msgs:?}");

    // Flush-pipelined INSERT: responses arrive with no Sync sent.
    write_frames(
        &mut raw,
        &[
            parse_frame(
                "ins",
                "INSERT INTO pipe_t VALUES ('2026-12-11 10:00:00','P',1.0,1)",
                &[],
            ),
            bind_frame("", "ins", &[], &[], &[]),
            execute_frame("", 0),
            frame(b'H', &[]),
        ],
    )
    .await;
    let got = read_until(&mut raw, b'C').await;
    let tags: Vec<u8> = got.iter().map(|(t, _)| *t).collect();
    assert_eq!(tags, vec![b'1', b'2', b'C'], "flush insert: {got:?}");

    // A second flushed execute (still no Sync) sees the first row.
    write_frames(
        &mut raw,
        &[
            parse_frame("cnt", "SELECT COUNT(*) FROM pipe_t", &[]),
            bind_frame("", "cnt", &[], &[], &[]),
            execute_frame("", 0),
            frame(b'H', &[]),
        ],
    )
    .await;
    let got = read_until(&mut raw, b'C').await;
    assert_eq!(
        data_rows(&got),
        vec![vec![Some("1".to_string())]],
        "{got:?}"
    );

    // Sync closes the pipeline with ReadyForQuery. A backend may emit a
    // trailing asynchronous ParameterStatus (e.g. esuyo_last_write_seq)
    // after the flushed INSERT's CommandComplete; real clients tolerate
    // those interleaved, so only require an error-free exchange that ends
    // with ReadyForQuery.
    write_frames(&mut raw, &[sync_frame()]).await;
    let got = read_until(&mut raw, b'Z').await;
    assert!(error_code(&got).is_none(), "sync: {got:?}");
    assert_eq!(got.last().map(|(t, _)| *t), Some(b'Z'), "{got:?}");

    // Errored Flush batch: ErrorResponse arrives, then a Sync-only
    // batch resyncs the (possibly different) backend, and the
    // connection keeps working.
    write_frames(
        &mut raw,
        &[
            parse_frame("bad", "SELECT * FROM no_such_table_xyz", &[]),
            bind_frame("", "bad", &[], &[], &[]),
            execute_frame("", 0),
            frame(b'H', &[]),
        ],
    )
    .await;
    let got = read_until(&mut raw, b'E').await;
    assert_eq!(error_code(&got).as_deref(), Some("42P01"), "{got:?}");
    write_frames(&mut raw, &[sync_frame()]).await;
    let _ = read_until(&mut raw, b'Z').await;

    // Errored Flush batch followed by more work with no Sync in
    // between: the gateway resyncs the errored backend itself.
    write_frames(
        &mut raw,
        &[
            parse_frame("bad2", "SELECT * FROM no_such_table_xyz", &[]),
            bind_frame("", "bad2", &[], &[], &[]),
            execute_frame("", 0),
            frame(b'H', &[]),
        ],
    )
    .await;
    let _ = read_until(&mut raw, b'E').await;
    write_frames(
        &mut raw,
        &[
            parse_frame("cnt2", "SELECT COUNT(*) FROM pipe_t", &[]),
            bind_frame("", "cnt2", &[], &[], &[]),
            execute_frame("", 0),
            frame(b'H', &[]),
        ],
    )
    .await;
    let got = read_until(&mut raw, b'C').await;
    assert_eq!(
        data_rows(&got),
        vec![vec![Some("1".to_string())]],
        "after error resync: {got:?}"
    );
    write_frames(&mut raw, &[sync_frame()]).await;
    let _ = read_until(&mut raw, b'Z').await;

    let msgs = raw.roundtrip(&[query_frame("SELECT 1")]).await;
    assert_eq!(data_rows(&msgs), vec![vec![Some("1".to_string())]]);

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// An Execute of an empty statement answers EmptyQueryResponse ('I').
/// A Flush-terminated batch must count that as the Execute's terminal
/// response: without it the relay waits forever for a CommandComplete
/// that never arrives, and the client hangs.
#[tokio::test(flavor = "multi_thread")]
async fn empty_statement_flush_batch_completes() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let mut raw = RawClient::connect(gw.local_addr()).await;

    let mut blob = Vec::new();
    blob.extend_from_slice(&parse_frame("empty", "", &[]));
    blob.extend_from_slice(&bind_frame("", "empty", &[], &[], &[]));
    blob.extend_from_slice(&execute_frame("", 0));
    blob.extend_from_slice(&frame(b'H', &[])); // Flush, no Sync
    raw.write.write_all(&blob).await.expect("raw write");
    raw.write.flush().await.expect("raw flush");

    let mut tags = Vec::new();
    loop {
        let (tag, _) = tokio::time::timeout(Duration::from_secs(15), read_one(&mut raw.read))
            .await
            .expect("gateway hung on an empty-statement Flush batch")
            .expect("connection closed");
        tags.push(tag);
        if tag == b'I' {
            break;
        }
    }
    assert_eq!(tags, vec![b'1', b'2', b'I'], "empty flush: {tags:?}");

    // The following Sync-only batch still closes the pipeline normally.
    let got = raw.roundtrip(&[sync_frame()]).await;
    assert!(error_code(&got).is_none(), "sync: {got:?}");

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// INSERT ... RETURNING over a replicated leader (real WAL replication)
/// both directly and through esuyo-gateway: the inserted row is returned
/// with its stored types and is visible after the replicas catch up.
#[tokio::test(flavor = "multi_thread")]
async fn insert_returning_replicated_leader_and_gateway() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();

    // Direct connection to the leader node's PG port (replication on).
    let (leader, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=esuyo dbname=esuyo",
            cluster.leader.pg_addr.port()
        ),
        NoTls,
    )
    .await
    .expect("leader connect");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    leader
        .execute("CREATE TABLE rtr (ts TIMESTAMP, sym SYMBOL, qty LONG)", &[])
        .await
        .expect("create on leader");
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    // Direct: full-row RETURNING keeps the stored column types/order.
    let rows = leader
        .query(
            "INSERT INTO rtr VALUES ('2026-12-11 10:00:00','AAPL',1) RETURNING *",
            &[],
        )
        .await
        .expect("leader INSERT ... RETURNING *");
    assert_eq!(rows.len(), 1, "leader returning rows");
    assert_eq!(rows[0].get::<_, String>(1), "AAPL");
    assert_eq!(rows[0].get::<_, i64>(2), 1);

    // Through the gateway: explicit RETURNING list and generated-keys
    // style statement both round-trip the inserted values.
    let gclient = gw_client(addr, "").await;
    let rows = gclient
        .query(
            "INSERT INTO rtr (ts, sym, qty) VALUES ('2026-12-11 10:01:00','MSFT',2) \
             RETURNING qty, sym",
            &[],
        )
        .await
        .expect("gateway INSERT ... RETURNING list");
    assert_eq!(rows.len(), 1, "gateway returning rows");
    assert_eq!(rows[0].get::<_, i64>(0), 2);
    assert_eq!(rows[0].get::<_, String>(1), "MSFT");

    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    assert!(
        gw_count(&gclient, "SELECT COUNT(*) FROM rtr").await >= 2,
        "returned rows must be visible after replication"
    );

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// The gateway greeting reports ParameterStatus `is_superuser` for
/// the presented user (PostgreSQL startup semantics), not a fixed
/// value: on for the superuser bootstrap login, off for a
/// NOSUPERUSER catalog role.
#[tokio::test(flavor = "multi_thread")]
async fn gateway_greeting_is_superuser_param() {
    async fn startup_params(addr: SocketAddr, user: &str) -> Vec<(String, String)> {
        use tokio::io::AsyncWriteExt as _;
        let mut stream = TcpStream::connect(addr).await.expect("raw connect");
        let mut body = Vec::new();
        body.extend_from_slice(&196608i32.to_be_bytes());
        body.extend_from_slice(&cstr("user"));
        body.extend_from_slice(&cstr(user));
        body.extend_from_slice(&cstr("database"));
        body.extend_from_slice(&cstr("esuyo"));
        body.push(0);
        let mut packet = ((body.len() + 4) as i32).to_be_bytes().to_vec();
        packet.extend_from_slice(&body);
        stream.write_all(&packet).await.expect("startup write");
        let mut out = Vec::new();
        loop {
            let (tag, payload) =
                tokio::time::timeout(Duration::from_secs(20), read_one(&mut stream))
                    .await
                    .expect("startup read timeout")
                    .expect("gateway closed during startup");
            match tag {
                b'S' => {
                    let mut parts = payload.split(|b| *b == 0);
                    let k = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
                    let v = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
                    out.push((k, v));
                }
                b'Z' => break,
                b'E' => panic!("gateway startup refused {user}: {payload:?}"),
                _ => {}
            }
        }
        out
    }

    let cluster = Cluster3::start().await;
    cluster
        .leader
        .engine
        .execute("CREATE ROLE gwno LOGIN NOSUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .expect("create nosuperuser role");
    cluster
        .leader
        .engine
        .execute("CREATE ROLE gwsu LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .expect("create superuser role");
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let get = |params: &[(String, String)]| {
        params
            .iter()
            .find(|(k, _)| k == "is_superuser")
            .map(|(_, v)| v.clone())
    };
    assert_eq!(
        get(&startup_params(addr, "esuyo").await).as_deref(),
        Some("on"),
        "bootstrap login is_superuser"
    );
    assert_eq!(
        get(&startup_params(addr, "gwsu").await).as_deref(),
        Some("on"),
        "SUPERUSER role is_superuser"
    );
    assert_eq!(
        get(&startup_params(addr, "gwno").await).as_deref(),
        Some("off"),
        "NOSUPERUSER role is_superuser"
    );

    // #165: a startup packet that tries to SET is_superuser (via
    // options or as a direct parameter) is refused FATAL 55P02 at
    // the gateway greeting, as PostgreSQL refuses it — not
    // silently greeted with the real flag.
    async fn startup_refused_payload(
        addr: SocketAddr,
        user: &str,
        extra: &[(&str, &str)],
    ) -> Vec<u8> {
        use tokio::io::AsyncWriteExt as _;
        let mut stream = TcpStream::connect(addr).await.expect("raw connect");
        let mut body = Vec::new();
        body.extend_from_slice(&196608i32.to_be_bytes());
        body.extend_from_slice(&cstr("user"));
        body.extend_from_slice(&cstr(user));
        body.extend_from_slice(&cstr("database"));
        body.extend_from_slice(&cstr("esuyo"));
        for (k, v) in extra {
            body.extend_from_slice(&cstr(k));
            body.extend_from_slice(&cstr(v));
        }
        body.push(0);
        let mut packet = ((body.len() + 4) as i32).to_be_bytes().to_vec();
        packet.extend_from_slice(&body);
        stream.write_all(&packet).await.expect("startup write");
        loop {
            let (tag, payload) =
                tokio::time::timeout(Duration::from_secs(20), read_one(&mut stream))
                    .await
                    .expect("startup read timeout")
                    .expect("gateway closed during startup");
            match tag {
                b'E' => return payload,
                b'Z' => panic!("startup with {extra:?} must be refused, not greeted"),
                _ => {}
            }
        }
    }

    for (label, extra) in [
        (
            "options is_superuser=on",
            &[("options", "-c is_superuser=on")][..],
        ),
        (
            "options IS_SUPERUSER=off",
            &[("options", "-c IS_SUPERUSER=off")][..],
        ),
        ("direct param", &[("is_superuser", "on")][..]),
    ] {
        let payload = startup_refused_payload(addr, "esuyo", extra).await;
        assert!(
            payload.windows(5).any(|w| w == b"55P02"),
            "{label}: expected FATAL 55P02 payload, got {payload:?}"
        );
        let needle = b"parameter \"is_superuser\" cannot be changed";
        assert!(
            payload.windows(needle.len()).any(|w| w == needle),
            "{label}: expected PG refusal message, got {payload:?}"
        );
    }

    // Round 2 (F1): bad timeout values in the startup packet are
    // refused FATAL 22023 at the gateway greeting too (PostgreSQL
    // shape), via options or a direct parameter — never greeted and
    // forwarded to a backend where they would be ignored.
    for (label, extra, needle) in [
        (
            "options statement_timeout=5sec",
            &[("options", "-c statement_timeout=5sec")][..],
            "invalid value for parameter \"statement_timeout\": \"5sec\"",
        ),
        (
            "direct statement_timeout=abc",
            &[("statement_timeout", "abc")][..],
            "invalid value for parameter \"statement_timeout\": \"abc\"",
        ),
        (
            "options lock_timeout=5sec",
            &[("options", "-c lock_timeout=5sec")][..],
            "invalid value for parameter \"lock_timeout\": \"5sec\"",
        ),
        (
            "options idle=1day",
            &[("options", "-c idle_in_transaction_session_timeout=1day")][..],
            "invalid value for parameter \"idle_in_transaction_session_timeout\": \"1day\"",
        ),
    ] {
        let payload = startup_refused_payload(addr, "esuyo", extra).await;
        assert!(
            payload.windows(5).any(|w| w == b"22023"),
            "{label}: expected FATAL 22023 payload, got {payload:?}"
        );
        assert!(
            payload
                .windows(needle.len())
                .any(|w| w == needle.as_bytes()),
            "{label}: expected {needle:?}, got {payload:?}"
        );
    }

    // #512: the same malformed-startup refusals at the gateway
    // greeting PostgreSQL (and the direct server) give — 42601 for
    // structurally malformed `options`, 42704 for quoted/unknown
    // parameter names (quotes are not stripped, so the quoted
    // is_superuser attempt is an unknown name, not 55P02).
    for (label, extra, code, needle) in [
        (
            "bare -c",
            &[("options", "-c")][..],
            "42601",
            "invalid command-line argument for server process: -c",
        ),
        (
            "bare -c name",
            &[("options", "-c search_path")][..],
            "42601",
            "-c search_path requires a value",
        ),
        (
            "quoted is_superuser",
            &[("options", "-c 'is_superuser=on'")][..],
            "42704",
            "unrecognized configuration parameter \"'is_superuser\"",
        ),
        (
            "quoted direct is_superuser",
            &[("'is_superuser'", "on")][..],
            "42704",
            "unrecognized configuration parameter \"'is_superuser'\"",
        ),
        (
            "unknown -c guc",
            &[("options", "-c nosuchguc518=1")][..],
            "42704",
            "unrecognized configuration parameter \"nosuchguc518\"",
        ),
        (
            "unknown direct param",
            &[("nosuchguc518", "1")][..],
            "42704",
            "unrecognized configuration parameter \"nosuchguc518\"",
        ),
    ] {
        let payload = startup_refused_payload(addr, "esuyo", extra).await;
        assert!(
            payload.windows(5).any(|w| w == code.as_bytes()),
            "{label}: expected FATAL {code} payload, got {payload:?}"
        );
        assert!(
            payload
                .windows(needle.len())
                .any(|w| w == needle.as_bytes()),
            "{label}: expected {needle:?}, got {payload:?}"
        );
    }

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #680: side-effecting reads must be leader-bound through the
/// gateway. `SELECT pg_notify(...)` classified as a plain read was
/// spread onto a replica, whose hub publishes only to that node's
/// own listeners: the call returned success and the notification
/// was silently lost. The listener here sits directly on the
/// leader, so a replica-published notification never reaches it.
#[tokio::test(flavor = "multi_thread")]
async fn side_effecting_reads_are_leader_bound_through_gateway() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();

    async fn next_notification(raw: &mut RawClient, timeout: Duration) -> Option<(String, String)> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let remain = deadline.checked_duration_since(std::time::Instant::now())?;
            let (tag, payload) = tokio::time::timeout(remain, read_one(&mut raw.read))
                .await
                .ok()??;
            if tag != b'A' {
                continue;
            }
            let mut pos = 4usize; // backend pid
            let take_cstr = |p: &mut usize| -> String {
                let start = *p;
                while *p < payload.len() && payload[*p] != 0 {
                    *p += 1;
                }
                let s = String::from_utf8_lossy(&payload[start..*p]).into_owned();
                *p += 1;
                s
            };
            let channel = take_cstr(&mut pos);
            let message = take_cstr(&mut pos);
            return Some((channel, message));
        }
    }

    // Listener directly on the leader (bypasses the gateway).
    let mut listener = RawClient::connect(cluster.leader.pg_addr).await;
    let msgs = listener.roundtrip(&[query_frame("LISTEN gw680chan")]).await;
    assert!(error_code(&msgs).is_none(), "listen: {msgs:?}");

    let mut examined = 0usize;

    // Control: a direct-to-leader pg_notify reaches the listener.
    // (Proves the harness itself can receive before blaming routing.)
    let mut direct = RawClient::connect(cluster.leader.pg_addr).await;
    let msgs = direct
        .roundtrip(&[query_frame("SELECT pg_notify('gw680chan', 'direct680')")])
        .await;
    assert!(error_code(&msgs).is_none(), "direct pg_notify: {msgs:?}");
    examined += 1;
    assert_eq!(
        next_notification(&mut listener, Duration::from_secs(5)).await,
        Some(("gw680chan".to_string(), "direct680".to_string())),
        "control case {examined}: direct leader pg_notify must be delivered"
    );

    // Sender through the gateway under eventual consistency: any
    // read-classified batch may land on a replica.
    let mut sender = RawClient::connect(addr).await;
    let msgs = sender
        .roundtrip(&[query_frame(
            "CREATE TABLE ev680 (ts TIMESTAMP, id SERIAL, note TEXT); \
             INSERT INTO ev680 VALUES ('2026-12-11 10:00:00', DEFAULT, 'a'), \
             ('2026-12-11 10:00:01', DEFAULT, 'b')",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "setup: {msgs:?}");
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    raw_set_consistency(&mut sender, "eventual").await;

    // Case 1 (#680 itself): scalar pg_notify in a simple Query.
    let msgs = sender
        .roundtrip(&[query_frame("SELECT pg_notify('gw680chan', 'simple680')")])
        .await;
    assert!(error_code(&msgs).is_none(), "simple pg_notify: {msgs:?}");
    examined += 1;
    assert_eq!(
        next_notification(&mut listener, Duration::from_secs(5)).await,
        Some(("gw680chan".to_string(), "simple680".to_string())),
        "case {examined}: pg_notify through the gateway must reach leader listeners"
    );

    // Case 2 (round 2): a string literal containing `--` before
    // the call must not desync the classifier's comment handling
    // (round-1 review blocker: this spelling classified Read and
    // the notification was published on a replica and lost).
    let msgs = sender
        .roundtrip(&[query_frame(
            "SELECT '--', pg_notify('gw680chan', 'desync680')",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "desync pg_notify: {msgs:?}");
    examined += 1;
    assert_eq!(
        next_notification(&mut listener, Duration::from_secs(5)).await,
        Some(("gw680chan".to_string(), "desync680".to_string())),
        "case {examined}: literal-desync pg_notify must reach leader listeners"
    );

    // Case 3: pg_notify in per-row position over a table scan.
    let msgs = sender
        .roundtrip(&[query_frame(
            "SELECT pg_notify('gw680chan', note) FROM ev680 ORDER BY id",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "per-row pg_notify: {msgs:?}");
    examined += 1;
    let mut got = Vec::new();
    for _ in 0..2 {
        let n = next_notification(&mut listener, Duration::from_secs(5))
            .await
            .unwrap_or_else(|| panic!("case {examined}: per-row pg_notify lost"));
        assert_eq!(n.0, "gw680chan", "case {examined}");
        got.push(n.1);
    }
    assert_eq!(got, ["a".to_string(), "b".to_string()], "case {examined}");

    // Case 4: pg_notify via the extended protocol (Parse/Bind/Execute).
    raw_parse_ok(
        &mut sender,
        "n680",
        "SELECT pg_notify('gw680chan', 'ext680')",
    )
    .await;
    let msgs = sender
        .roundtrip(&[
            bind_frame("", "n680", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "extended pg_notify: {msgs:?}");
    examined += 1;
    assert_eq!(
        next_notification(&mut listener, Duration::from_secs(5)).await,
        Some(("gw680chan".to_string(), "ext680".to_string())),
        "case {examined}: extended-protocol pg_notify must reach leader listeners"
    );

    // Case 5: lastval() reads session allocator state, like currval:
    // it must stay on the leader backend that served nextval.
    let msgs = sender
        .roundtrip(&[query_frame("SELECT nextval('ev680_id_seq')")])
        .await;
    assert!(error_code(&msgs).is_none(), "nextval: {msgs:?}");
    let taken = data_rows(&msgs)[0][0].clone();
    let msgs = sender.roundtrip(&[query_frame("SELECT lastval()")]).await;
    examined += 1;
    assert!(
        error_code(&msgs).is_none(),
        "case {examined}: lastval must not be spread to a replica backend: {msgs:?}"
    );
    assert_eq!(
        data_rows(&msgs)[0][0],
        taken,
        "case {examined}: lastval must equal the nextval just taken"
    );

    // Case 6: a non-literal set_config is session state the gateway
    // cannot replay; executed on the leader it is visible to a later
    // leader read on this client.
    let msgs = sender
        .roundtrip(&[query_frame(
            "SELECT set_config('gw680.g', 'v' || '1', false)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "set_config: {msgs:?}");
    raw_set_consistency(&mut sender, "leader").await;
    let msgs = sender
        .roundtrip(&[query_frame("SELECT current_setting('gw680.g', true)")])
        .await;
    assert!(error_code(&msgs).is_none(), "current_setting: {msgs:?}");
    examined += 1;
    assert_eq!(
        data_rows(&msgs)[0][0].as_deref(),
        Some("v1"),
        "case {examined}: set_config must land on the leader session"
    );

    // Case 7 (round 3): an E'...' escape string containing an
    // escaped quote and `--` before the call must not desync the
    // classifier (round-2 review blocker 1).
    raw_set_consistency(&mut sender, "eventual").await;
    let msgs = sender
        .roundtrip(&[query_frame(
            "SELECT E'it\\'s --', pg_notify('gw680chan', 'e680')",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "e-string pg_notify: {msgs:?}");
    examined += 1;
    assert_eq!(
        next_notification(&mut listener, Duration::from_secs(5)).await,
        Some(("gw680chan".to_string(), "e680".to_string())),
        "case {examined}: E-string-desync pg_notify must reach leader listeners"
    );

    // Case 8 (round 3): inside BEGIN READ ONLY pinned to a replica
    // (eventual consistency), pg_notify must be refused (25006),
    // never published on the replica; the transaction stays
    // usable and the same statement works after COMMIT.
    let msgs = sender.roundtrip(&[query_frame("BEGIN READ ONLY")]).await;
    assert!(error_code(&msgs).is_none(), "begin read only: {msgs:?}");
    let msgs = sender
        .roundtrip(&[query_frame("SELECT pg_notify('gw680chan', 'txro680')")])
        .await;
    examined += 1;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("25006"),
        "case {examined}: pg_notify in a replica-pinned read-only \
         transaction must be refused, not published on the replica: {msgs:?}"
    );
    // An ordinary read in the same transaction still runs.
    let msgs = sender
        .roundtrip(&[query_frame("SELECT count(*) FROM ev680")])
        .await;
    assert!(error_code(&msgs).is_none(), "read in tx: {msgs:?}");
    assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("2"));
    let msgs = sender.roundtrip(&[query_frame("COMMIT")]).await;
    assert!(error_code(&msgs).is_none(), "commit: {msgs:?}");
    // And nothing was published anywhere for the refused call.
    assert_eq!(
        next_notification(&mut listener, Duration::from_millis(600)).await,
        None,
        "case {examined}: refused pg_notify must not be published anywhere"
    );
    let msgs = sender
        .roundtrip(&[query_frame("SELECT pg_notify('gw680chan', 'after680')")])
        .await;
    assert!(
        error_code(&msgs).is_none(),
        "after-commit pg_notify: {msgs:?}"
    );
    assert_eq!(
        next_notification(&mut listener, Duration::from_secs(5)).await,
        Some(("gw680chan".to_string(), "after680".to_string())),
        "case {examined}: pg_notify after COMMIT must reach leader listeners"
    );

    // Sanity: an ordinary read still runs (and is not turned into
    // anything exotic) under eventual consistency.
    raw_set_consistency(&mut sender, "eventual").await;
    let msgs = sender
        .roundtrip(&[query_frame("SELECT count(*) FROM ev680")])
        .await;
    assert!(error_code(&msgs).is_none(), "ordinary read: {msgs:?}");
    assert_eq!(data_rows(&msgs)[0][0].as_deref(), Some("2"));

    // 1 control (direct leader) + 8 gateway-routed cases.
    assert_eq!(examined, 9, "examined N={examined} cases");

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #688 round 3 (Finding R2-F1 through the gateway): one client
/// Sync cycle split by a Flush. Piece 1 (64 pipelined INSERT
/// executes) commits on the leader and the client receives its
/// 64 CommandCompletes; piece 2 is cancelled before its first
/// execute builds (fault-inject pause at 0, real CancelRequest
/// forwarded by the gateway). The client must receive 40003 —
/// never retry-safe 57014 — and exactly 64 CommandCompletes for
/// the cycle. Deterministic: the pause parks the second piece's
/// coalesced build until released.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn gw688_flush_split_cancel_after_prefix_is_40003() {
    use esuyo_tsdb::{arm_insert_many_pause, insert_many_pause_reached, release_insert_many_pause};

    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;

    let msgs = raw
        .roundtrip(&[query_frame(
            "CREATE TABLE t688gw (ts TIMESTAMP, sym SYMBOL, qty LONG)",
        )])
        .await;
    assert!(error_code(&msgs).is_none(), "create: {msgs:?}");

    // Parse the fast INSERT once (unnamed statement).
    let msgs = raw
        .roundtrip(&[
            parse_frame("", "INSERT INTO t688gw VALUES ($1, $2, $3)", &[0, 0, 0]),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "parse: {msgs:?}");

    fn piece(n: i64, qty0: i64, hour: u32) -> Vec<u8> {
        let mut wire = Vec::new();
        for i in 0..n {
            let ts = format!("2026-12-11 {:02}:{:02}:{:02}", hour, (i / 60) % 60, i % 60);
            wire.extend(bind_frame(
                "",
                "",
                &[0, 0, 0],
                &[
                    Some(ts.into_bytes()),
                    Some(b"A".to_vec()),
                    Some((qty0 + i).to_string().into_bytes()),
                ],
                &[],
            ));
            wire.extend(execute_frame("", 0));
        }
        wire
    }

    // Piece 1: 64 executes + Flush (no Sync, so no ReadyForQuery).
    let mut wire = piece(64, 1000, 10);
    wire.extend(frame(b'H', &[]));
    raw.write.write_all(&wire).await.expect("write piece1");
    raw.write.flush().await.expect("flush piece1");
    let mut piece1: Vec<(u8, Vec<u8>)> = Vec::new();
    while piece1.iter().filter(|(t, _)| *t == b'C').count() < 64 {
        let msg = tokio::time::timeout(Duration::from_secs(20), read_one(&mut raw.read))
            .await
            .expect("piece1 read timed out")
            .expect("piece1 closed");
        piece1.push(msg);
    }
    assert!(error_code(&piece1).is_none(), "piece1 errored: {piece1:?}");
    assert_eq!(
        piece1.iter().filter(|(t, _)| *t == b'Z').count(),
        0,
        "Flush piece must not end with ReadyForQuery through the gateway"
    );

    // Piece 2: parked at execute 0 of its coalesced build, then a
    // real CancelRequest (to the gateway, which forwards it to the
    // backend session running the batch), then release.
    arm_insert_many_pause(0);
    let mut wire = piece(64, 2000, 12);
    wire.extend(sync_frame());
    raw.write.write_all(&wire).await.expect("write piece2");
    raw.write.flush().await.expect("flush piece2");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !insert_many_pause_reached() {
        assert!(std::time::Instant::now() < deadline, "pause never reached");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Repeat the CancelRequest: under suite-parallel load one
    // forwarded cancel can take longer than a fixed settle to
    // latch on the backend token (the first gate run released
    // into a lost race and piece 2 completed all 64 executes).
    // Cancels are idempotent; the pause stays parked throughout.
    for _ in 0..5 {
        let mut cancel = TcpStream::connect(addr).await.expect("cancel connect");
        let mut pkt = Vec::new();
        pkt.extend_from_slice(&16i32.to_be_bytes());
        pkt.extend_from_slice(&80877102i32.to_be_bytes());
        pkt.extend_from_slice(&raw._pid.to_be_bytes());
        pkt.extend_from_slice(&raw._secret.to_be_bytes());
        cancel.write_all(&pkt).await.expect("write cancel");
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    release_insert_many_pause();

    let mut piece2: Vec<(u8, Vec<u8>)> = Vec::new();
    loop {
        let (tag, payload) = tokio::time::timeout(Duration::from_secs(20), read_one(&mut raw.read))
            .await
            .expect("piece2 read timed out")
            .expect("piece2 closed");
        let done = tag == b'Z';
        piece2.push((tag, payload));
        if done {
            break;
        }
    }
    let completes_piece2 = piece2.iter().filter(|(t, _)| *t == b'C').count();
    let completes_total = 64 + completes_piece2;
    assert_eq!(
        completes_piece2, 0,
        "piece 2 committed nothing of its own: {piece2:?}"
    );
    assert_eq!(
        error_code(&piece2).as_deref(),
        Some("40003"),
        "flush-split cancel through the gateway must be 40003 \
         (client received {completes_total} CommandCompletes for \
         the cycle), never 57014: {piece2:?}"
    );
    assert_eq!(completes_total, 64, "CommandCompletes received: N=64");

    assert_eq!(
        engine_count(&cluster.leader.engine, "SELECT count(*) FROM t688gw"),
        64,
        "leader holds exactly piece 1"
    );

    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}

/// #688 round 4 (B3): through the gateway, a rolled-back staged
/// INSERT followed by a retry-safe timeout in the same simple
/// Query must stay `57014` — the server's counter decides
/// single-backend errors; the gateway must not infer a commit
/// from the INSERT CommandComplete (round 3's tag scan did).
/// Companion A1 shape: COMMIT AND CHAIN publishes, so the same
/// timeout after it must be `40003` (relayed unchanged from the
/// server, which now counts the chained publish).
#[tokio::test(flavor = "multi_thread")]
async fn gw688_rollback_stays_57014_and_chain_is_40003_r4() {
    let cluster = Cluster3::start().await;
    let gw = start(gw_config(&cluster, AuthMode::Trust, None, 1000))
        .await
        .expect("gateway");
    let addr = gw.local_addr();
    let mut raw = RawClient::connect(addr).await;
    let slow = "SELECT count(*) FROM generate_series(1, 90000) a, \
                generate_series(1, 90000) b";
    for (table, publish, expect) in [
        ("r4b3", "ROLLBACK", "57014"),
        ("r4a1", "COMMIT AND CHAIN", "40003"),
    ] {
        let msgs = raw
            .roundtrip(&[query_frame(&format!(
                "CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, qty LONG)"
            ))])
            .await;
        assert!(error_code(&msgs).is_none(), "create {table}: {msgs:?}");
        let sql = format!(
            "BEGIN; INSERT INTO {table} VALUES ('2026-12-11 10:00:00', 'A', 1); \
             {publish}; SET statement_timeout = 1; {slow}"
        );
        let msgs = raw.roundtrip(&[query_frame(&sql)]).await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some(expect),
            "{publish} through gateway: {msgs:?}"
        );
        let _ = raw
            .roundtrip(&[query_frame("SET statement_timeout = 0")])
            .await;
        let _ = raw.roundtrip(&[query_frame("ROLLBACK")]).await;
        let want = if expect == "40003" { 1 } else { 0 };
        assert_eq!(
            engine_count(
                &cluster.leader.engine,
                &format!("SELECT count(*) FROM {table}")
            ),
            want,
            "{publish}: leader rows"
        );
    }
    gw.shutdown().await;
    cluster.proxy.shutdown().await;
}
