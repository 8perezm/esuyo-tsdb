//! Issue #376: an explicit transaction that runs COPY into a new
//! partition and then ROLLBACK must leave no rolled-back rows visible
//! on any node.
//!
//! The original report came from a review harness that issued BEGIN
//! and ROLLBACK on one connection but ran the COPY on a *different*
//! connection (`srv.conn`), so the COPY autocommitted legitimately
//! and the empty transaction's ROLLBACK could not undo it. These
//! tests pin the correct same-session semantics on a 3-node Raft
//! cluster and on a standalone engine, including pre-rollback
//! isolation (other sessions and followers see nothing), exact rows
//! after rollback on all nodes, a COMMIT positive control, and exact
//! rows after engine restart plus a clean verify-data walk.

#[cfg(feature = "server")]
mod pgwire {
    use std::collections::BTreeMap;
    use std::net::SocketAddr;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    use futures::SinkExt;

    use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig, ServerHandle};
    use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
    use esuyo_tsdb::repl::raft::{start_raft_node, FaultControl, RaftConfig, RaftRuntime};
    use esuyo_tsdb::{
        Engine, EngineOptions, QueryResult, ReplConfig, ReplMode, ReplState, Role, WalSync,
    };

    const CREATE: &str =
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, rid LONG) CLUSTER BY (sym)";
    const SEED: &str = "INSERT INTO t (ts,sym,px,qty,rid) VALUES \
        ('2026-03-08 10:00:00','AAPL',1.5,1,1),\
        ('2026-03-08 10:01:00','AAPL',1.5,2,2),\
        ('2026-03-09 10:00:00','AAPL',1.5,3,3),\
        ('2026-03-09 10:01:00','AAPL',1.5,4,4),\
        ('2026-03-09 10:02:00','AAPL',1.5,5,5)";
    const SEED_RIDS: &[i64] = &[1, 2, 3, 4, 5];
    const COPY_NEW: &[u8] = b"2026-03-10 10:00:00\tAAPL\t1.5\t1\t1000\n\
        2026-03-10 10:01:00\tAAPL\t1.5\t1\t1001\n\
        2026-03-10 10:02:00\tAAPL\t1.5\t1\t1002\n";

    fn ok(engine: &Engine, sql: &str) -> QueryResult {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
    }

    fn rids(engine: &Engine) -> Vec<i64> {
        match ok(engine, "SELECT rid FROM t ORDER BY rid") {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .iter()
                .map(|r| {
                    r[0].as_deref()
                        .expect("rid")
                        .parse::<i64>()
                        .expect("rid i64")
                })
                .collect(),
            other => panic!("expected rows, got {other:?}"),
        }
    }

    async fn connect(addr: SocketAddr) -> tokio_postgres::Client {
        let (client, connection) = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user=esuyo dbname=esuyo",
                addr.port()
            ),
            tokio_postgres::NoTls,
        )
        .await
        .expect("pg connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
    }

    async fn exec_ok(client: &tokio_postgres::Client, sql: &str) {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql} should succeed: {e}"));
    }

    async fn client_rids(client: &tokio_postgres::Client) -> Vec<i64> {
        let rows = client
            .query("SELECT rid FROM t ORDER BY rid", &[])
            .await
            .expect("select rids");
        rows.iter()
            .map(|r| {
                let rid: i64 = r.get(0);
                rid
            })
            .collect()
    }

    async fn copy_new(client: &mut tokio_postgres::Client) -> u64 {
        let stmt = client
            .prepare("COPY t (ts,sym,px,qty,rid) FROM STDIN")
            .await
            .expect("prepare copy");
        let sink = client.copy_in(&stmt).await.expect("copy_in");
        tokio::pin!(sink);
        sink.as_mut()
            .send(bytes::Bytes::copy_from_slice(COPY_NEW))
            .await
            .expect("send copy chunk");
        sink.as_mut().finish().await.expect("copy finish")
    }

    fn assert_verify_clean(root: &Path) {
        let reports = esuyo_tsdb::verify_data_dir(root).expect("verify walk");
        assert!(
            reports.iter().all(|(_, r)| r.is_clean()),
            "verify-data must be clean: {reports:?}"
        );
    }

    /// Standalone: same-session COPY rollback, pre-rollback isolation,
    /// exact rows after restart; COMMIT positive control after restart.
    #[tokio::test(flavor = "multi_thread")]
    async fn standalone_copy_new_partition_rollback_restart_exact() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Arc::new(Engine::open(&root).expect("open"));
        ok(&engine, CREATE);
        ok(&engine, SEED);
        assert_eq!(rids(&engine), SEED_RIDS);

        let server: ServerHandle = pg_start(
            Arc::clone(&engine),
            PgConfig {
                listen: "127.0.0.1:0".parse().expect("listen"),
                auth: AuthMode::Trust,
                ..Default::default()
            },
        )
        .await
        .expect("pg start");
        let mut client = connect(server.local_addr()).await;
        let observer = connect(server.local_addr()).await;

        exec_ok(&client, "BEGIN").await;
        assert_eq!(copy_new(&mut client).await, 3, "staged COPY rows");
        assert_eq!(
            client_rids(&client).await,
            vec![1, 2, 3, 4, 5, 1000, 1001, 1002],
            "own session sees its staged rows"
        );
        assert_eq!(
            client_rids(&observer).await,
            SEED_RIDS,
            "other session must not see staged rows before rollback"
        );
        assert_eq!(rids(&engine), SEED_RIDS, "engine must not see staged rows");
        exec_ok(&client, "ROLLBACK").await;
        assert_eq!(rids(&engine), SEED_RIDS, "rollback discards staged COPY");

        drop(client);
        drop(observer);
        server.shutdown().await;
        drop(engine);

        let engine = Engine::open(&root).expect("reopen after rollback");
        assert_eq!(
            rids(&engine),
            SEED_RIDS,
            "restart rows exact after rollback"
        );
        drop(engine);
        assert_verify_clean(&root);

        // Positive control: the same COPY with COMMIT lands exactly.
        let engine = Arc::new(Engine::open(&root).expect("reopen 2"));
        let server: ServerHandle = pg_start(
            Arc::clone(&engine),
            PgConfig {
                listen: "127.0.0.1:0".parse().expect("listen"),
                auth: AuthMode::Trust,
                ..Default::default()
            },
        )
        .await
        .expect("pg start 2");
        let mut client = connect(server.local_addr()).await;
        exec_ok(&client, "BEGIN").await;
        assert_eq!(copy_new(&mut client).await, 3);
        exec_ok(&client, "COMMIT").await;
        assert_eq!(rids(&engine), vec![1, 2, 3, 4, 5, 1000, 1001, 1002]);
        drop(client);
        server.shutdown().await;
        drop(engine);
        let engine = Engine::open(&root).expect("reopen 3");
        assert_eq!(
            rids(&engine),
            vec![1, 2, 3, 4, 5, 1000, 1001, 1002],
            "restart rows exact after commit"
        );
    }

    // --- Minimal 3-node Raft cluster (pattern from tx_late_row_358) ---

    const ELECTION_MIN_MS: u64 = 300;
    const ELECTION_MAX_MS: u64 = 600;
    const HEARTBEAT_MS: u64 = 60;
    const RAFT_SECRET: &[u8] = b"tx-rollback-376-secret";

    fn free_addr() -> String {
        use std::sync::atomic::{AtomicU32, Ordering};
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let base = 20_000 + (std::process::id() % 200) * 100;
        for _ in 0..2_000 {
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let port = (base + n % 2_000) as u16;
            if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
                return format!("127.0.0.1:{port}");
            }
        }
        panic!("no free test port from {base}");
    }

    fn raft_engine(root: &Path, id: u64) -> (Arc<Engine>, Arc<ReplState>) {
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
        let engine = Engine::open_with_options(root, opts).expect("engine open");
        (Arc::new(engine), state)
    }

    struct RNode {
        id: u64,
        _dir: tempfile::TempDir,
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
                let (engine, state) = raft_engine(&root, id);
                let raft_addr = free_addr();
                peers.push((id, raft_addr.clone()));
                nodes.push(RNode {
                    id,
                    _dir: dir,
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
            let secret = Some(RAFT_SECRET.to_vec());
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
            let handle = handle
                .unwrap_or_else(|| panic!("repl listener start addr={raft_addr}: {last_err}"));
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

        async fn wait_leader(&self, timeout: Duration) -> usize {
            let deadline = std::time::Instant::now() + timeout;
            loop {
                if let Some(i) = self.nodes.iter().position(|n| n.is_leader()) {
                    return i;
                }
                assert!(std::time::Instant::now() < deadline, "no leader elected");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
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
    }

    fn wait_seq(state: &ReplState, seq: u64, what: &str) {
        assert!(
            state.wait_for_seq(seq, Duration::from_secs(20)),
            "{what} did not reach seq {seq}: {:?}",
            state.status_rows()
        );
    }

    async fn wait_all_rids(cluster: &Cluster, want: &[i64], what: &str) {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let got: Vec<Vec<i64>> = cluster.nodes.iter().map(|n| rids(&n.eng())).collect();
            if got.iter().all(|g| g.as_slice() == want) {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{what}: got {got:?}, want all {want:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Raft3: same-session COPY into a new partition + ROLLBACK leaves
    /// exactly the seed rows on all 3 nodes; INSERT rollback likewise;
    /// COMMIT positive control converges everywhere.
    #[tokio::test(flavor = "multi_thread")]
    async fn raft3_copy_and_insert_rollback_all_nodes_exact() {
        let mut cluster = Cluster::start(3).await;
        let leader_idx = cluster.wait_leader(Duration::from_secs(20)).await;
        let leader = cluster.nodes[leader_idx].eng();

        ok(&leader, CREATE);
        ok(&leader, SEED);
        let seq = cluster.nodes[leader_idx].st().applied_seq();
        for node in &cluster.nodes {
            wait_seq(&node.st(), seq, "seed");
        }
        wait_all_rids(&cluster, SEED_RIDS, "seeded").await;

        let server = pg_start(
            Arc::clone(&leader),
            PgConfig {
                listen: "127.0.0.1:0".parse().expect("listen"),
                auth: AuthMode::Trust,
                ..Default::default()
            },
        )
        .await
        .expect("pg start");
        let mut client = connect(server.local_addr()).await;
        let observer = connect(server.local_addr()).await;

        // COPY into a NEW partition, then ROLLBACK (issue #376 shape).
        exec_ok(&client, "BEGIN").await;
        assert_eq!(copy_new(&mut client).await, 3, "staged COPY rows");
        assert_eq!(
            client_rids(&observer).await,
            SEED_RIDS,
            "other session sees no staged rows before rollback"
        );
        for node in &cluster.nodes {
            assert_eq!(
                rids(&node.eng()),
                SEED_RIDS,
                "node {} must not see staged rows before rollback",
                node.id
            );
        }
        exec_ok(&client, "ROLLBACK").await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        for node in &cluster.nodes {
            assert_eq!(
                rids(&node.eng()),
                SEED_RIDS,
                "node {} exact after COPY rollback",
                node.id
            );
        }

        // INSERT (new + existing partition), then ROLLBACK.
        exec_ok(&client, "BEGIN").await;
        exec_ok(
            &client,
            "INSERT INTO t (ts,sym,px,qty,rid) VALUES \
             ('2026-03-10 10:00:00','AAPL',1.5,1,2001),\
             ('2026-03-09 10:00:00','AAPL',1.5,1,2002)",
        )
        .await;
        assert_eq!(
            client_rids(&observer).await,
            SEED_RIDS,
            "other session sees no staged INSERTs before rollback"
        );
        exec_ok(&client, "ROLLBACK").await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        for node in &cluster.nodes {
            assert_eq!(
                rids(&node.eng()),
                SEED_RIDS,
                "node {} exact after INSERT rollback",
                node.id
            );
        }

        // Positive control: COPY + COMMIT converges on all 3 nodes.
        exec_ok(&client, "BEGIN").await;
        assert_eq!(copy_new(&mut client).await, 3);
        exec_ok(&client, "COMMIT").await;
        wait_all_rids(&cluster, &[1, 2, 3, 4, 5, 1000, 1001, 1002], "after commit").await;

        for node in &cluster.nodes {
            if let Some(rt) = &node.runtime {
                assert!(
                    !rt.is_failed(),
                    "node {} failed: {:?}",
                    node.id,
                    rt.failed_reason()
                );
            }
        }

        drop(client);
        drop(observer);
        server.shutdown().await;
        cluster.stop_all().await;
    }
}
