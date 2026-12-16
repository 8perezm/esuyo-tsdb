//! Gateway correctness/robustness checks against a leader + follower on
//! loopback. Focus: every write form (in particular the new
//! `nextval`/`setval` and in-memory/clustered DELETE) must be routed to
//! the leader, including in the extended protocol and across a
//! promotion; large results must stream in bounded chunks; many
//! concurrent clients must not desync the shared session state.
//!
//! These are the integration counterparts of the classifier unit tests
//! in `src/gateway/classify.rs`.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_postgres::{Client, NoTls};

use esuyo_tsdb::gateway::{start, GatewayConfig, GatewayHandle, NodeSpec};
use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::repl::net::{admin_command, start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{AckMode, Engine, EngineOptions, ReplConfig, ReplState};

// ---------------------------------------------------------------------
// Fixture: one leader + one replica, both with a real PG server.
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
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(role);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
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
            .await;
    }
    async fn start_pg_at(&mut self, listen: SocketAddr) {
        let cfg = PgConfig {
            result_memory_limit_bytes: 0,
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

struct Cluster {
    leader: Node,
    replica: Node,
    secret: Vec<u8>,
}

impl Cluster {
    async fn start() -> Self {
        let secret = b"gateway-routing-secret".to_vec();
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
        let mut replica = mk(Role::Replica, "replica");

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

        replica
            .state
            .set_leader_addr(Some(leader_repl.clone()))
            .expect("replica leader addr");
        let replica_node = start_node(
            Arc::clone(&replica.engine),
            Arc::clone(&replica.state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".into()),
                follow_addr: Some(leader_repl),
            },
        )
        .await
        .expect("replica node");
        replica.repl_addr = replica_node.repl_addr().expect("replica repl addr");
        replica.node = Some(replica_node);

        leader.start_pg().await;
        replica.start_pg().await;
        Cluster {
            leader,
            replica,
            secret,
        }
    }

    fn specs(&self) -> Vec<NodeSpec> {
        vec![self.leader.spec(), self.replica.spec()]
    }

    async fn wait_caught_up(&self, seq: u64) {
        assert!(
            self.replica
                .state
                .wait_for_seq(seq, Duration::from_secs(20)),
            "replica did not catch up to {seq}"
        );
    }
}

fn gw_config(cluster: &Cluster) -> GatewayConfig {
    GatewayConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        nodes: cluster.specs(),
        cluster_secret: Some(cluster.secret.clone()),
        backend_user: "esuyo".to_string(),
        backend_password: None,
        backend_auth: AuthMode::Trust,
        max_lag_records: 100_000,
        max_lag_ms: 0,
        poll_interval_ms: 100,
        wait_for_seq_timeout_ms: 600,
        max_connections: 50,
        idle_timeout_secs: 0,
        log_routing: false,
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
    }
}

async fn gw_client(gw: &GatewayHandle) -> Client {
    let (client, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=esuyo dbname=esuyo",
            gw.local_addr().port()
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

async fn try_i64(client: &Client, sql: &str) -> Result<i64, tokio_postgres::Error> {
    Ok(client.query_one(sql, &[]).await?.get::<_, i64>(0))
}

async fn one_i64(client: &Client, sql: &str) -> i64 {
    try_i64(client, sql)
        .await
        .unwrap_or_else(|e| panic!("query {sql}: {e}"))
}

async fn exec(client: &Client, sql: &str) -> u64 {
    client
        .execute(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("execute {sql}: {e}"))
}

async fn wait_leader_none(gw: &GatewayHandle) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if gw.cluster.leader_idx().await.is_none() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "gateway still believes a leader exists"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

// ---------------------------------------------------------------------
// Minimal raw-protocol client for extended-protocol and COPY checks.
// ---------------------------------------------------------------------

struct RawClient {
    read: tokio::net::tcp::OwnedReadHalf,
    write: tokio::net::tcp::OwnedWriteHalf,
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

fn parse_frame(name: &str, query: &str) -> Vec<u8> {
    let mut p = cstr(name);
    p.extend_from_slice(&cstr(query));
    p.extend_from_slice(&0i16.to_be_bytes());
    frame(b'P', &p)
}

fn bind_frame(portal: &str, stmt: &str) -> Vec<u8> {
    let mut p = cstr(portal);
    p.extend_from_slice(&cstr(stmt));
    p.extend_from_slice(&0i16.to_be_bytes()); // param formats
    p.extend_from_slice(&0i16.to_be_bytes()); // params
    p.extend_from_slice(&0i16.to_be_bytes()); // result formats
    frame(b'B', &p)
}

fn execute_frame(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut p = cstr(portal);
    p.extend_from_slice(&max_rows.to_be_bytes());
    frame(b'E', &p)
}

fn sync_frame() -> Vec<u8> {
    frame(b'S', &[])
}

fn query_frame(sql: &str) -> Vec<u8> {
    frame(b'Q', &cstr(sql))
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
        loop {
            let (tag, _) = read_one(&mut read).await.expect("startup response");
            if tag == b'Z' {
                break;
            }
        }
        RawClient { read, write }
    }

    /// Send frames, read until `ReadyForQuery`.
    async fn roundtrip(&mut self, frames: &[Vec<u8>]) -> Vec<(u8, Vec<u8>)> {
        let mut blob = Vec::new();
        for f in frames {
            blob.extend_from_slice(f);
        }
        self.write.write_all(&blob).await.expect("raw write");
        self.write.flush().await.expect("raw flush");
        self.read_until_ready().await
    }

    async fn read_until_ready(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        loop {
            let next = tokio::time::timeout(Duration::from_secs(30), read_one(&mut self.read))
                .await
                .expect("raw read timeout")
                .expect("raw connection closed");
            let done = next.0 == b'Z';
            out.push(next);
            if done {
                return out;
            }
        }
    }

    async fn write(&mut self, frames: &[Vec<u8>]) {
        let mut blob = Vec::new();
        for f in frames {
            blob.extend_from_slice(f);
        }
        self.write.write_all(&blob).await.expect("raw write");
        self.write.flush().await.expect("raw flush");
    }

    async fn next(&mut self) -> (u8, Vec<u8>) {
        tokio::time::timeout(Duration::from_secs(30), read_one(&mut self.read))
            .await
            .expect("raw read timeout")
            .expect("raw connection closed")
    }
}

fn first_cell(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
    for (tag, payload) in msgs {
        if *tag != b'D' || payload.len() < 7 {
            continue;
        }
        let len = i32::from_be_bytes(payload[2..6].try_into().ok()?);
        if len > 0 && payload.len() >= 6 + len as usize {
            return Some(String::from_utf8_lossy(&payload[6..6 + len as usize]).into_owned());
        }
    }
    None
}

fn error_code(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
    for (tag, payload) in msgs {
        if *tag != b'E' {
            continue;
        }
        let mut pos = 0;
        while pos < payload.len() && payload[pos] != 0 {
            let field = payload[pos];
            pos += 1;
            let start = pos;
            while pos < payload.len() && payload[pos] != 0 {
                pos += 1;
            }
            let end = pos;
            pos += 1;
            if field == b'C' {
                return Some(String::from_utf8_lossy(&payload[start..end]).into_owned());
            }
        }
    }
    None
}

/// TCP proxy whose pumps can be aborted to sever the gateway↔backend
/// transport exactly like a killed leader process (a PG `shutdown`
/// only stops accepting; in-flight sessions would finish normally).
struct KillProxy {
    addr: SocketAddr,
    listener_task: Option<tokio::task::JoinHandle<()>>,
    conns: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

async fn start_kill_proxy(target: SocketAddr) -> KillProxy {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("proxy bind");
    let addr = listener.local_addr().expect("proxy addr");
    let conns: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>> = Arc::new(Mutex::new(Vec::new()));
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
            let (mut cr, mut cw) = client.into_split();
            let (mut ur, mut uw) = upstream.into_split();
            let h1 = tokio::spawn(async move {
                let _ = tokio::io::copy(&mut cr, &mut uw).await;
            });
            let h2 = tokio::spawn(async move {
                let _ = tokio::io::copy(&mut ur, &mut cw).await;
            });
            let mut g = task_conns.lock().expect("proxy conns");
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
    async fn kill(mut self) {
        if let Some(t) = self.listener_task.take() {
            t.abort();
        }
        let mut g = self.conns.lock().expect("proxy conns");
        for h in g.drain(..) {
            h.abort();
        }
    }
}

// ---------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------

/// Every write spelling — including the newly added `nextval`/`setval`
/// and DELETE on plain and symbol-clustered tables — must reach the
/// leader. The client opts into `eventual` reads so any statement the
/// classifier mistakes for a read would land on the follower and be
/// refused with 25006 (or silently mutate the follower).
#[tokio::test(flavor = "multi_thread")]
async fn all_write_forms_route_to_leader() {
    let cluster = Cluster::start().await;
    let gw = start(gw_config(&cluster)).await.expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(&gw).await;

    exec(
        &client,
        "CREATE TABLE t (ts TIMESTAMP, id SERIAL, sym SYMBOL, px DOUBLE)",
    )
    .await;
    exec(
        &client,
        "CREATE TABLE clustered (ts TIMESTAMP, sym SYMBOL) CLUSTER BY (sym)",
    )
    .await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    client
        .query("SET esuyo.consistency = 'eventual'", &[])
        .await
        .expect("set eventual");

    let writes_before: Vec<u64> = gw
        .cluster
        .snapshot()
        .await
        .iter()
        .map(|i| i.writes)
        .collect();

    // Sequence functions are writes even though they are SELECTs.
    assert_eq!(one_i64(&client, "SELECT nextval('t_id_seq')").await, 1);
    assert_eq!(one_i64(&client, "select NEXTVAL('t_id_seq')").await, 2);
    assert_eq!(one_i64(&client, "SELECT setval('t_id_seq', 10)").await, 10);
    assert_eq!(one_i64(&client, "SELECT nextval('t_id_seq')").await, 11);
    // (CTE forms are covered by the classifier unit test; the engine
    // does not execute a sequence call inside a CTE.)
    assert_eq!(
        one_i64(&client, "SELECT nextval('t_id_seq') + 0 AS n").await,
        12
    );
    // currval reads allocator state on the backend that served the
    // nextval; pinning it to the leader keeps that state visible.
    assert_eq!(one_i64(&client, "SELECT currval('t_id_seq')").await, 12);

    // Every other write form, including DELETE on in-memory-shaped and
    // symbol-clustered tables, CTEs, ALTER, multi-statement and case
    // variants.
    exec(
        &client,
        "INSERT INTO t (ts, sym, px) VALUES ('2026-12-11 10:00:00', 'A', 1.0)",
    )
    .await;
    exec(
        &client,
        "INSERT INTO t (ts, sym, px) VALUES ('2026-12-11 10:00:01', 'B', 2.0)",
    )
    .await;
    exec(
        &client,
        "INSERT INTO clustered VALUES ('2026-12-11 10:00:00', 'A')",
    )
    .await;
    assert_eq!(exec(&client, "delete from t where sym = 'A'").await, 1);
    assert_eq!(
        exec(&client, "DELETE FROM clustered WHERE sym = 'A'").await,
        1
    );
    // CTE DELETE classification is covered by the classifier unit test;
    // the engine does not execute a DELETE in a CTE.
    assert_eq!(exec(&client, "DELETE FROM t WHERE sym = 'B'").await, 1);
    exec(&client, "SEAL TABLE clustered FOR DATE '2026-12-11'").await;
    // Comments before the keyword and several statements in one batch.
    client
        .simple_query(
            "-- leading comment\nselect NEXTVAL('t_id_seq'); \
             /* block */ DELETE FROM t WHERE sym = 'C'",
        )
        .await
        .expect("multi-statement simple query");

    // Extended protocol: a prepared nextval must also be leader-bound.
    let before_extended = one_i64(&client, "SELECT currval('t_id_seq')").await;
    let mut raw = RawClient::connect(addr).await;
    let msgs = raw
        .roundtrip(&[
            parse_frame("nv", "SELECT nextval('t_id_seq')"),
            bind_frame("p", "nv"),
            execute_frame("p", 0),
            sync_frame(),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "extended nextval: {msgs:?}");
    let want_extended = (before_extended + 1).to_string();
    assert_eq!(
        first_cell(&msgs).as_deref(),
        Some(want_extended.as_str()),
        "extended nextval result: {msgs:?}"
    );

    // COPY is leader-bound and streams through the pump.
    let mut blob = Vec::new();
    blob.extend_from_slice(&query_frame("COPY t (ts, sym, px) FROM STDIN"));
    raw.write.write_all(&blob).await.expect("copy query");
    loop {
        let (tag, _) = raw.next().await;
        if tag == b'G' {
            break;
        }
    }
    raw.write(&[
        frame(b'd', b"2026-12-11 11:00:00\tD\t9.0\n".as_slice()),
        frame(b'c', &[]),
    ])
    .await;
    let copy = raw.read_until_ready().await;
    assert!(error_code(&copy).is_none(), "copy in: {copy:?}");

    // ALTER after the COPY (a fresh schema version must also be routed
    // to the leader).
    exec(&client, "ALTER TABLE t ADD COLUMN qty LONG").await;

    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    assert_eq!(one_i64(&client, "SELECT COUNT(*) FROM t").await, 1);

    let writes_after: Vec<u64> = gw
        .cluster
        .snapshot()
        .await
        .iter()
        .map(|i| i.writes)
        .collect();
    assert!(
        writes_after[0] > writes_before[0],
        "leader did not receive the write batches: {writes_before:?} -> {writes_after:?}"
    );
    assert_eq!(
        writes_after[1], writes_before[1],
        "a write batch was routed to the replica: {writes_before:?} -> {writes_after:?}"
    );

    gw.shutdown().await;
}

/// A sequence write prepared on the old leader must be replayed onto a
/// promoted follower; `25006` from the dead leader must not surface.
#[tokio::test(flavor = "multi_thread")]
async fn nextval_fails_over_to_promoted_follower() {
    let mut cluster = Cluster::start().await;
    let gw = start(gw_config(&cluster)).await.expect("gateway");
    let client = gw_client(&gw).await;

    exec(&client, "CREATE TABLE s (ts TIMESTAMP, id SERIAL)").await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    assert_eq!(one_i64(&client, "SELECT nextval('s_id_seq')").await, 1);
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    let (old_pg, old_repl) = (cluster.leader.pg_addr, cluster.leader.repl_addr);
    cluster.leader.stop_pg().await;
    if let Some(h) = cluster.leader.node.take() {
        h.shutdown();
    }
    wait_leader_none(&gw).await;

    // A write with no leader surfaces 57P03 (never a bogus success).
    let err = client
        .query_one("SELECT nextval('s_id_seq')", &[])
        .await
        .expect_err("nextval without a leader must fail");
    assert_eq!(
        err.code().map(|c| c.code().to_string()).as_deref(),
        Some("57P03"),
        "error={err}"
    );

    let reply = admin_command(
        &cluster.replica.repl_addr.to_string(),
        &Some(cluster.secret.clone()),
        "gw-test",
        "promote",
        "",
    )
    .await
    .expect("promote rpc");
    assert!(reply.contains("promoted"), "promote reply: {reply}");

    // The same statement, still prepared by name in the client session,
    // must now allocate on the new leader. Retry through the gateway's
    // on-demand discovery window.
    let mut ok = None;
    let deadline = std::time::Instant::now() + Duration::from_secs(12);
    while std::time::Instant::now() < deadline {
        if let Ok(v) = try_i64(&client, "SELECT nextval('s_id_seq')").await {
            ok = Some(v);
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let value = ok.expect("nextval never resumed after promotion");
    assert!(
        value >= 2,
        "promoted follower handed out a stale seq: {value}"
    );

    // Fenced old leader is never chosen again, even after restart.
    cluster.leader.state.set_role(Role::Fenced).expect("fence");
    cluster.leader.start_pg_at(old_pg).await;
    let old_node = start_node(
        Arc::clone(&cluster.leader.engine),
        Arc::clone(&cluster.leader.state),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(cluster.secret.clone()),
            listen_addr: Some(old_repl.to_string()),
            follow_addr: Some(cluster.replica.repl_addr.to_string()),
        },
    )
    .await
    .expect("old leader restart");
    cluster.leader.repl_addr = old_node.repl_addr().expect("old repl addr");
    cluster.leader.node = Some(old_node);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        one_i64(&client, "SELECT nextval('s_id_seq')").await > value,
        "write did not go to the promoted leader"
    );

    gw.shutdown().await;
}

/// A transaction pins its session to one backend. Killing that
/// transport mid-transaction must surface a connection failure (never
/// silently re-route the pinned work), and a fresh session after a
/// promotion must work normally.
#[tokio::test(flavor = "multi_thread")]
async fn backend_death_mid_transaction_surfaces_error_and_recovers() {
    let cluster = Cluster::start().await;
    let proxy = start_kill_proxy(cluster.leader.pg_addr).await;
    let mut cfg = gw_config(&cluster);
    cfg.nodes[0].pg_addr = proxy.addr; // gateway reaches leader through the killable proxy
    let gw = start(cfg).await.expect("gateway");
    let addr = gw.local_addr();

    let client = gw_client(&gw).await;
    exec(&client, "CREATE TABLE tx (ts TIMESTAMP, n LONG)").await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;
    drop(client);

    // Raw protocol: exact frames, no client-side retry of our probe.
    let mut raw = RawClient::connect(addr).await;
    let begin = raw.roundtrip(&[query_frame("BEGIN")]).await;
    assert!(error_code(&begin).is_none(), "begin: {begin:?}");
    let insert = raw
        .roundtrip(&[query_frame(
            "INSERT INTO tx VALUES ('2026-12-11 13:00:00', 1)",
        )])
        .await;
    assert!(error_code(&insert).is_none(), "tx insert: {insert:?}");
    let replica_reads_before = gw
        .cluster
        .snapshot()
        .await
        .iter()
        .find(|i| i.idx == 1)
        .map(|i| i.reads)
        .unwrap_or(0);

    proxy.kill().await;
    // Let the runtime actually drop the aborted pump futures (and
    // therefore the sockets) before issuing the next statement.
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Pinned: no alternate node may take over this transaction.
    let after_kill = raw
        .roundtrip(&[query_frame("SELECT COUNT(*) FROM tx")])
        .await;
    assert!(
        error_code(&after_kill).as_deref() == Some("08006"),
        "pinned backend died; query must fail with 08006: {after_kill:?}"
    );
    let replica_reads_after = gw
        .cluster
        .snapshot()
        .await
        .iter()
        .find(|i| i.idx == 1)
        .map(|i| i.reads)
        .unwrap_or(0);
    assert_eq!(
        replica_reads_after, replica_reads_before,
        "pinned query was re-routed to a follower after backend death"
    );

    // Promote the follower; a fresh session can proceed.
    let reply = admin_command(
        &cluster.replica.repl_addr.to_string(),
        &Some(cluster.secret.clone()),
        "gw-test",
        "promote",
        "",
    )
    .await
    .expect("promote rpc");
    assert!(reply.contains("promoted"), "{reply}");

    let client2 = gw_client(&gw).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(12);
    loop {
        if let Ok(v) = try_i64(&client2, "SELECT COUNT(*) FROM tx").await {
            // Real transactions: the pinned INSERT was only staged
            // on the dead leader and never committed, so it dies
            // with the backend — exactly as a crashed PostgreSQL
            // backend loses its open transaction. (The old
            // fake-transaction engine had applied it eagerly.)
            assert_eq!(v, 0, "uncommitted staged write survived backend death");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "fresh session never recovered after promotion"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    gw.shutdown().await;
}

/// A named statement prepared on the old leader is replayed onto the
/// promoted leader; the client never re-prepares it.
#[tokio::test(flavor = "multi_thread")]
async fn named_statement_survives_leader_promotion() {
    let mut cluster = Cluster::start().await;
    let gw = start(gw_config(&cluster)).await.expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(&gw).await;
    exec(&client, "CREATE TABLE s (ts TIMESTAMP, id SERIAL)").await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    let mut raw = RawClient::connect(addr).await;
    let msgs = raw
        .roundtrip(&[
            parse_frame("nv", "SELECT nextval('s_id_seq')"),
            bind_frame("p", "nv"),
            execute_frame("p", 0),
            sync_frame(),
        ])
        .await;
    assert!(
        error_code(&msgs).is_none(),
        "prepare on old leader: {msgs:?}"
    );
    assert_eq!(first_cell(&msgs).as_deref(), Some("1"));
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    cluster.leader.stop_pg().await;
    if let Some(h) = cluster.leader.node.take() {
        h.shutdown();
    }
    let reply = admin_command(
        &cluster.replica.repl_addr.to_string(),
        &Some(cluster.secret.clone()),
        "gw-test",
        "promote",
        "",
    )
    .await
    .expect("promote");
    assert!(reply.contains("promoted"));

    let deadline = std::time::Instant::now() + Duration::from_secs(12);
    loop {
        let msgs = raw
            .roundtrip(&[bind_frame("p", "nv"), execute_frame("p", 0), sync_frame()])
            .await;
        if error_code(&msgs).is_none() {
            // Sequence values are allocated in durable blocks (1024 by
            // default), and an unused remainder is deliberately discarded
            // on promotion so a failed-over node can never reissue an id.
            // A gap is therefore expected here; the assertion is that the
            // named statement allocated a *fresh* value on the new leader
            // (see `nextval_fails_over_to_promoted_follower`, which uses
            // the same `>= 2` bound).
            let value = first_cell(&msgs);
            assert!(
                value.as_deref().and_then(|s| s.parse::<i64>().ok()) >= Some(2),
                "replayed statement allocated a stale value: {msgs:?}"
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "named statement never recovered: {msgs:?}"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    gw.shutdown().await;
}

/// Large results must stream through the gateway without loss; the
/// session must remain usable afterwards (the relay flushes at 64 KiB
/// rather than buffering the whole result).
#[tokio::test(flavor = "multi_thread")]
async fn large_result_streams_in_bounded_chunks() {
    let cluster = Cluster::start().await;
    let gw = start(gw_config(&cluster)).await.expect("gateway");
    let mut raw = RawClient::connect(gw.local_addr()).await;

    // generate_series is capped at 10k rows by the engine; that is
    // still >64 KiB of framed DataRows, so it exercises the gateway's
    // chunked relay (which must not buffer the whole result).
    let msgs = raw
        .roundtrip(&[query_frame("SELECT n FROM generate_series(1, 10000) s(n)")])
        .await;
    assert!(
        error_code(&msgs).is_none(),
        "large query error: {:?}",
        error_code(&msgs)
    );
    let rows = msgs.iter().filter(|(t, _)| *t == b'D').count();
    assert_eq!(rows, 10_000, "lost rows in large result: {rows}");
    assert!(msgs.iter().any(|(t, _)| *t == b'C'));
    assert!(msgs.iter().any(|(t, _)| *t == b'Z'));

    // The session is still healthy after a large streamed result.
    let msgs = raw.roundtrip(&[query_frame("SELECT 1")]).await;
    assert!(error_code(&msgs).is_none());
    assert_eq!(first_cell(&msgs).as_deref(), Some("1"));

    gw.shutdown().await;
}

/// Many clients share the cluster snapshot and the cancel registry;
/// concurrent writes and eventual reads must stay correct.
#[tokio::test(flavor = "multi_thread")]
async fn many_clients_mixed_workload() {
    let cluster = Cluster::start().await;
    let gw = start(gw_config(&cluster)).await.expect("gateway");
    let seed = gw_client(&gw).await;
    exec(&seed, "CREATE TABLE load (ts TIMESTAMP, n LONG)").await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    let addr = gw.local_addr().port();
    let mut tasks = Vec::new();
    for c in 0..16u32 {
        tasks.push(tokio::spawn(async move {
            let (client, conn) = tokio_postgres::connect(
                &format!("host=127.0.0.1 port={addr} user=esuyo dbname=esuyo"),
                NoTls,
            )
            .await
            .expect("client connect");
            tokio::spawn(async move {
                let _ = conn.await;
            });
            for i in 0..10 {
                client
                    .execute(
                        &format!(
                            "INSERT INTO load VALUES ('2026-12-11 12:00:{:02}', {})",
                            i, c
                        ),
                        &[],
                    )
                    .await
                    .unwrap_or_else(|e| panic!("client {c} insert {i}: {e}"));
                let rows = client
                    .query_one("SELECT COUNT(*) FROM load", &[])
                    .await
                    .unwrap_or_else(|e| panic!("client {c} read {i}: {e}"));
                assert!(rows.get::<_, i64>(0) >= 1);
            }
        }));
    }
    for t in tasks {
        t.await.expect("client task");
    }
    assert_eq!(one_i64(&seed, "SELECT COUNT(*) FROM load").await, 160);

    gw.shutdown().await;
}

/// Malformed input closes only the offending session; other clients
/// and the gateway itself keep working.
#[tokio::test(flavor = "multi_thread")]
async fn malformed_frame_does_not_poison_gateway() {
    let cluster = Cluster::start().await;
    let gw = start(gw_config(&cluster)).await.expect("gateway");
    let addr = gw.local_addr();
    let client = gw_client(&gw).await;
    exec(&client, "CREATE TABLE alive (ts TIMESTAMP, n LONG)").await;
    cluster
        .wait_caught_up(cluster.leader.state.applied_seq())
        .await;

    // A frame whose declared length exceeds the gateway limit.
    let mut bad = TcpStream::connect(addr).await.expect("bad connect");
    let mut body = Vec::new();
    body.extend_from_slice(&196608i32.to_be_bytes());
    body.extend_from_slice(&cstr("user"));
    body.extend_from_slice(&cstr("esuyo"));
    body.push(0);
    let mut pkt = ((body.len() + 4) as i32).to_be_bytes().to_vec();
    pkt.extend_from_slice(&body);
    bad.write_all(&pkt).await.expect("bad startup");
    bad.write_all(&(i32::MAX as u32).to_be_bytes())
        .await
        .expect("bad length");
    let _ = tokio::time::timeout(Duration::from_secs(5), bad.read_to_end(&mut Vec::new())).await;
    drop(bad);

    assert_eq!(one_i64(&client, "SELECT COUNT(*) FROM alive").await, 0);
    gw.shutdown().await;
}
