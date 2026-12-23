//! Issue #358: a late row into a CLOSED partition (compressed date
//! older than the newest) inside an explicit transaction must be
//! refused cleanly with SQLSTATE 55000 (PartitionClosed) on the
//! statement — never `40001 outcome unknown ... WAL record retained
//! unshipped`, never a poisoned node, never an unbootable data dir.
//! The same row in autocommit was always refused cleanly.
//!
//! Covers: explicit-tx INSERT (probe shape with a preceding UPDATE),
//! tx multi-statement / multi-date batches, tx INSERT ... SELECT,
//! tx COPY (pgwire), ROLLBACK after the refusal, retry into an open
//! date committing, exact rows after engine restart, the manual-WAL
//! apply/boot defence for a pre-fix TxDmlCommit record, and the same
//! tx INSERT + tx COPY on a 3-node Raft cluster (all nodes converge,
//! none poisons).

use std::path::Path;

use esuyo_tsdb::{Engine, Error, QueryResult};

const CREATE: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, rid LONG, tag TEXT) CLUSTER BY (sym)";
const SEED: &str = "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES \
    ('2026-03-06 10:00:00','AAPL',1.0,1,1,'old'),\
    ('2026-03-08 10:00:00','AAPL',2.0,2,2,'newest')";
const CLOSED_INSERT: &str = "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES \
    ('2026-03-06 12:00:00','AAPL',9.0,9,50,'late')";
const OPEN_INSERT: &str = "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES \
    ('2026-03-08 12:00:00','AAPL',9.0,9,50,'late')";

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

/// `(rid, px)` pairs in rid order, parsed from text rows.
fn rid_px(engine: &Engine) -> Vec<(i64, f64)> {
    text_rows(engine, "SELECT rid, px FROM t ORDER BY rid")
        .iter()
        .map(|r| {
            (
                r[0].as_deref()
                    .expect("rid")
                    .parse::<i64>()
                    .expect("rid i64"),
                r[1].as_deref().expect("px").parse::<f64>().expect("px f64"),
            )
        })
        .collect()
}

/// Open a disk engine whose 2026-03-06 partition is closed+compressed
/// (older than the newest open day 2026-03-08), exactly the probe shape.
fn open_seeded(root: &Path) -> Engine {
    let engine = Engine::open(root).expect("open");
    ok(&engine, CREATE);
    ok(&engine, SEED);
    let (_, affected) = match ok(&engine, "COMPRESS TABLE t FOR DATE '2026-03-06'") {
        QueryResult::Command { tag, rows_affected } => (tag, rows_affected),
        other => panic!("compress: {other:?}"),
    };
    assert_eq!(affected, 1, "compress must close 2026-03-06");
    assert_eq!(rid_px(&engine), vec![(1, 1.0), (2, 2.0)], "seed rows");
    engine
}

fn assert_partition_closed(err: &Error, what: &str) {
    assert!(
        matches!(err, Error::PartitionClosed(_)),
        "{what}: expected PartitionClosed (55000), got {err:?}"
    );
    assert!(
        err.to_string()
            .contains("late rows for a closed/compressed date"),
        "{what}: guidance must name the refusal, got {err}"
    );
}

// Manual-WAL defence: a pre-fix TxDmlCommit record already in the WAL
// (or applied directly) must be refused by name, never retained as a
// poison/boot-brick, and the leader must stay usable.
// ---------------------------------------------------------------------

fn forged_closed_txdml() -> esuyo_tsdb::RecordKind {
    use esuyo_tsdb::repl::record::{TxDmlCommit, TxDmlInsertPartition, TxDmlTableCommit};
    use esuyo_tsdb::{ColumnData, Date, RecordKind};
    RecordKind::TxDmlCommit(TxDmlCommit {
        txid: 358_777,
        now_ns: 0,
        tables: vec![TxDmlTableCommit {
            table: "t".to_string(),
            schema_version: 1,
            deletes: vec![],
            updates: vec![],
            inserts: vec![TxDmlInsertPartition {
                date: Date::new(2026, 3, 6).expect("date"),
                start_row: 1,
                columns: vec![
                    ColumnData::Timestamp(vec![1_772_000_000_000_000]),
                    ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
                    ColumnData::Float(vec![9.0]),
                    ColumnData::Long(vec![9]),
                    ColumnData::Long(vec![50]),
                    ColumnData::SymbolStr(vec![Some("late".to_string())]),
                ],
            }],
        }],
    })
}

#[cfg(feature = "server")]
mod manual_defence {
    use super::*;
    use std::sync::Arc;

    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{EngineOptions, LogRecord, ReplConfig, ReplState};

    fn open_manual(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                node_id: "leader358".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Engine::open_with_options(
            root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("open manual engine");
        (Arc::new(engine), state)
    }

    fn seed_compress(engine: &Engine) {
        ok(engine, CREATE);
        ok(engine, SEED);
        ok(engine, "COMPRESS TABLE t FOR DATE '2026-03-06'");
    }

    #[test]
    fn apply_forged_txdml_into_closed_partition_refused_leader_usable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state) = open_manual(&root);
        seed_compress(&engine);

        // Apply a forged pre-fix TxDmlCommit directly (seq just past
        // the applied watermark; NOT written to the WAL here — the
        // boot test below covers the retained-in-WAL shape). The
        // apply-time Phase-1 fence must refuse it whole.
        let seq = state.wal().expect("wal").last_seq() + 1;
        let record = LogRecord::new(seq, 1, forged_closed_txdml());
        let err = engine
            .apply_log_record(&record)
            .expect_err("forged closed-partition TxDmlCommit must refuse");
        assert_partition_closed(&err, "apply forged TxDmlCommit");
        assert_eq!(rid_px(&engine), vec![(1, 1.0), (2, 2.0)], "nothing landed");

        // The leader is not poisoned: an autocommit insert still works.
        ok(
            &engine,
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES \
             ('2026-03-08 13:00:00','AAPL',4.0,4,4,'after')",
        );
        assert_eq!(
            rid_px(&engine),
            vec![(1, 1.0), (2, 2.0), (4, 4.0)],
            "leader usable after apply refusal"
        );
    }

    #[test]
    fn boot_with_forged_wal_txdml_refused_named_then_truncate_tail_recovers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        std::fs::create_dir_all(&root).expect("root");
        let forged_seq;
        {
            let (engine, state) = open_manual(&root);
            seed_compress(&engine);
            let record = state
                .wal()
                .expect("wal")
                .append(forged_closed_txdml(), 1)
                .expect("append forged");
            forged_seq = record.seq;
        }

        // Boot must refuse, naming the exact record seq and partition.
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                node_id: "leader358".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state 2");
        let _ = state.set_role(Role::Leader);
        let err = match Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        ) {
            Ok(_) => panic!("boot must refuse the pre-fix WAL record"),
            Err(e) => e,
        };
        let msg = err.to_string();
        assert!(
            matches!(err, Error::CorruptLog(_)),
            "expected named CorruptLog boot refusal, got {err:?}"
        );
        assert!(msg.contains(&forged_seq.to_string()), "seq named: {msg}");
        assert!(msg.contains("TxDmlCommit"), "kind named: {msg}");
        assert!(msg.contains("2026.03.06"), "partition named: {msg}");
        drop(state);

        // Operator remedy named in the message: truncate the WAL tail
        // record, then the directory opens with exactly the seed rows.
        {
            use esuyo_tsdb::repl::log::{Wal, WalConfig, WalSync as LogWalSync};
            let wal = Wal::open(
                root.join("wal"),
                WalConfig {
                    segment_bytes: 1 << 20,
                    sync: LogWalSync::Always,
                },
            )
            .expect("open wal for remedy");
            wal.truncate_after(forged_seq - 1)
                .expect("truncate forged tail");
        }
        let (engine, _state) = open_manual(&root);
        assert_eq!(
            rid_px(&engine),
            vec![(1, 1.0), (2, 2.0)],
            "rows exact after tail truncation"
        );
    }
}

// ---------------------------------------------------------------------
// pgwire COPY inside an explicit tx (standalone engine), and the same
// INSERT/COPY shapes on a 3-node Raft cluster.
// ---------------------------------------------------------------------

#[cfg(feature = "server")]
mod pgwire {
    use super::*;
    use std::collections::BTreeMap;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use futures::SinkExt;

    use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig, ServerHandle};
    use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
    use esuyo_tsdb::repl::raft::{start_raft_node, FaultControl, RaftConfig, RaftRuntime};
    use esuyo_tsdb::{EngineOptions, ReplConfig, ReplMode, ReplState, Role, WalSync};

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

    fn code_of(e: &tokio_postgres::Error) -> String {
        e.code()
            .map(|c| c.code().to_string())
            .unwrap_or_else(|| format!("no-code: {e}"))
    }

    fn err_chain(e: &tokio_postgres::Error) -> String {
        let mut chain = format!("{e}");
        let mut src = std::error::Error::source(e);
        while let Some(s) = src {
            chain.push_str(&format!(" | {s}"));
            src = s.source();
        }
        chain
    }

    async fn copy_closed(
        client: &mut tokio_postgres::Client,
        sql: &str,
    ) -> Result<u64, tokio_postgres::Error> {
        let stmt = client.prepare(sql).await.expect("prepare copy");
        let sink = client.copy_in(&stmt).await.expect("copy_in");
        tokio::pin!(sink);
        sink.as_mut()
            .send(bytes::Bytes::from_static(
                b"2026-03-06 12:00:00\tAAPL\t9.0\t9\t50\tlate\n",
            ))
            .await
            .expect("send copy chunk");
        sink.as_mut().finish().await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tx_copy_late_row_refused_55000_rollback_retry_restart_exact() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Arc::new(open_seeded(&root));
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

        exec_ok(&client, "BEGIN").await;
        exec_ok(&client, "UPDATE t SET px = 5.0 WHERE rid = 2").await;
        let err = copy_closed(&mut client, "COPY t (ts,sym,px,qty,rid,tag) FROM STDIN").await;
        let err = err.expect_err("tx COPY into closed date must fail");
        assert_eq!(code_of(&err), "55000", "tx COPY sqlstate: {err}");
        assert_eq!(rid_px(&engine), vec![(1, 1.0), (2, 2.0)], "nothing landed");
        exec_ok(&client, "ROLLBACK").await;

        // Retry into an open date inside a fresh tx commits.
        exec_ok(&client, "BEGIN").await;
        let stmt = client
            .prepare("COPY t (ts,sym,px,qty,rid,tag) FROM STDIN")
            .await
            .expect("prepare copy");
        let sink = client.copy_in(&stmt).await.expect("copy_in");
        tokio::pin!(sink);
        sink.as_mut()
            .send(bytes::Bytes::from_static(
                b"2026-03-08 12:00:00\tAAPL\t9.0\t9\t50\tlate\n",
            ))
            .await
            .expect("send open copy chunk");
        let rows = sink.as_mut().finish().await.expect("open-date tx COPY");
        assert_eq!(rows, 1, "copied rows");
        exec_ok(&client, "COMMIT").await;
        assert_eq!(rid_px(&engine), vec![(1, 1.0), (2, 2.0), (50, 9.0)]);

        drop(client);
        server.shutdown().await;
        drop(engine);
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(
            rid_px(&engine),
            vec![(1, 1.0), (2, 2.0), (50, 9.0)],
            "restart rows exact"
        );
    }

    async fn exec_err_code(client: &tokio_postgres::Client, sql: &str) -> (String, String) {
        match client.simple_query(sql).await {
            Ok(_) => panic!("{sql} should fail"),
            Err(e) => (code_of(&e), err_chain(&e)),
        }
    }

    async fn start_standalone_pg(root: &Path) -> (Arc<Engine>, ServerHandle) {
        let engine = Arc::new(open_seeded(root));
        let server = pg_start(
            Arc::clone(&engine),
            PgConfig {
                listen: "127.0.0.1:0".parse().expect("listen"),
                auth: AuthMode::Trust,
                ..Default::default()
            },
        )
        .await
        .expect("pg start");
        (engine, server)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tx_insert_late_row_standalone_refused_55000_rollback_retry_restart_exact() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, server) = start_standalone_pg(&root).await;
        let client = connect(server.local_addr()).await;

        exec_ok(&client, "BEGIN").await;
        exec_ok(&client, "UPDATE t SET px = 5.0 WHERE rid = 2").await;
        // Refusal on the INSERT statement itself: 55000, never 40001.
        let (code, msg) = exec_err_code(&client, CLOSED_INSERT).await;
        assert_eq!(code, "55000", "tx INSERT sqlstate: {msg}");
        assert!(
            msg.contains("closed"),
            "refusal names closed partition: {msg}"
        );
        assert_eq!(
            rid_px(&engine),
            vec![(1, 1.0), (2, 2.0)],
            "nothing published"
        );
        exec_ok(&client, "ROLLBACK").await;
        assert_eq!(rid_px(&engine), vec![(1, 1.0), (2, 2.0)], "post-rollback");

        exec_ok(&client, "BEGIN").await;
        exec_ok(&client, OPEN_INSERT).await;
        exec_ok(&client, "COMMIT").await;
        assert_eq!(
            rid_px(&engine),
            vec![(1, 1.0), (2, 2.0), (50, 9.0)],
            "retry rows (rolled-back UPDATE must not leak px=5.0)"
        );

        drop(client);
        server.shutdown().await;
        drop(engine);
        let engine = Engine::open(&root).expect("reopen after refused tx");
        assert_eq!(
            rid_px(&engine),
            vec![(1, 1.0), (2, 2.0), (50, 9.0)],
            "restart rows exact"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tx_multi_date_and_insert_select_refused_atomically_standalone() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let (engine, server) = start_standalone_pg(&root).await;
        let client = connect(server.local_addr()).await;
        let seeds = vec![(1, 1.0), (2, 2.0)];

        // One statement, two dates: closed row refuses it whole.
        exec_ok(&client, "BEGIN").await;
        let (code, msg) = exec_err_code(
            &client,
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES \
             ('2026-03-08 12:00:00','AAPL',3.0,3,3,'open'),\
             ('2026-03-06 12:00:00','AAPL',9.0,9,51,'late')",
        )
        .await;
        assert_eq!(code, "55000", "multi-date tx INSERT: {msg}");
        exec_ok(&client, "ROLLBACK").await;
        assert_eq!(rid_px(&engine), seeds, "multi-date refusal landed nothing");

        // Good staged insert, then closed refusal; ROLLBACK drops both.
        exec_ok(&client, "BEGIN").await;
        exec_ok(
            &client,
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES \
             ('2026-03-08 12:00:00','AAPL',3.0,3,3,'open')",
        )
        .await;
        let (code, msg) = exec_err_code(&client, CLOSED_INSERT).await;
        assert_eq!(code, "55000", "second tx INSERT: {msg}");
        exec_ok(&client, "ROLLBACK").await;
        assert_eq!(rid_px(&engine), seeds, "rollback discards staged open row");

        // INSERT ... SELECT sourcing a closed-date row: refused whole.
        ok(
            &engine,
            "CREATE TABLE src (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, rid LONG, tag TEXT)",
        );
        ok(
            &engine,
            "INSERT INTO src VALUES ('2026-03-06 12:00:00','AAPL',9.0,9,61,'late'),\
             ('2026-03-08 12:00:00','AAPL',3.0,3,62,'open')",
        );
        exec_ok(&client, "BEGIN").await;
        let (code, msg) = exec_err_code(&client, "INSERT INTO t SELECT * FROM src").await;
        assert_eq!(code, "55000", "tx INSERT..SELECT: {msg}");
        exec_ok(&client, "ROLLBACK").await;
        assert_eq!(
            rid_px(&engine),
            seeds,
            "INSERT..SELECT refusal landed nothing"
        );

        ok(&engine, "DELETE FROM src WHERE rid = 61");
        exec_ok(&client, "BEGIN").await;
        exec_ok(&client, "INSERT INTO t SELECT * FROM src").await;
        exec_ok(&client, "COMMIT").await;
        assert_eq!(rid_px(&engine), vec![(1, 1.0), (2, 2.0), (62, 3.0)]);

        drop(client);
        server.shutdown().await;
        drop(engine);
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(rid_px(&engine), vec![(1, 1.0), (2, 2.0), (62, 3.0)]);
    }

    // --- Minimal 3-node Raft cluster (pattern from transactions_repl) ---

    const ELECTION_MIN_MS: u64 = 300;
    const ELECTION_MAX_MS: u64 = 600;
    const HEARTBEAT_MS: u64 = 60;
    const RAFT_SECRET: &[u8] = b"tx-late-row-358-secret";

    fn free_addr() -> String {
        use std::sync::atomic::{AtomicU32, Ordering};
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let base = 10_000 + (std::process::id() % 200) * 100;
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

    async fn wait_all_rid_px(cluster: &Cluster, want: &[(i64, f64)], what: &str) {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let got: Vec<Vec<(i64, f64)>> =
                cluster.nodes.iter().map(|n| rid_px(&n.eng())).collect();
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

    #[tokio::test(flavor = "multi_thread")]
    async fn raft3_tx_insert_and_copy_late_row_refused_all_converge() {
        let mut cluster = Cluster::start(3).await;
        let leader_idx = cluster.wait_leader(Duration::from_secs(20)).await;
        let leader = cluster.nodes[leader_idx].eng();

        ok(&leader, CREATE);
        ok(&leader, SEED);
        let seq = cluster.nodes[leader_idx].st().applied_seq();
        for node in &cluster.nodes {
            wait_seq(&node.st(), seq, "seed");
        }
        ok(&leader, "COMPRESS TABLE t FOR DATE '2026-03-06'");
        let seq = cluster.nodes[leader_idx].st().applied_seq();
        for node in &cluster.nodes {
            wait_seq(&node.st(), seq, "compress");
        }
        let seeds: &[(i64, f64)] = &[(1, 1.0), (2, 2.0)];
        wait_all_rid_px(&cluster, seeds, "seeded+compressed").await;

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

        // tx INSERT late row: 55000 on the statement, ROLLBACK clean.
        exec_ok(&client, "BEGIN").await;
        exec_ok(&client, "UPDATE t SET px = 5.0 WHERE rid = 2").await;
        let err = client
            .simple_query(CLOSED_INSERT)
            .await
            .expect_err("raft tx INSERT into closed date must fail");
        assert_eq!(code_of(&err), "55000", "raft tx INSERT sqlstate: {err}");
        exec_ok(&client, "ROLLBACK").await;

        // tx COPY late row: same clean refusal.
        exec_ok(&client, "BEGIN").await;
        let err = copy_closed(&mut client, "COPY t (ts,sym,px,qty,rid,tag) FROM STDIN").await;
        let err = err.expect_err("raft tx COPY into closed date must fail");
        assert_eq!(code_of(&err), "55000", "raft tx COPY sqlstate: {err}");
        exec_ok(&client, "ROLLBACK").await;
        wait_all_rid_px(&cluster, seeds, "after refusals").await;

        // Retry into an open date commits and converges everywhere.
        exec_ok(&client, "BEGIN").await;
        exec_ok(&client, OPEN_INSERT).await;
        exec_ok(&client, "COMMIT").await;
        wait_all_rid_px(&cluster, &[(1, 1.0), (2, 2.0), (50, 9.0)], "after retry").await;

        // No node poisoned/failed; autocommit writes still flow.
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
        ok(
            &leader,
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES \
             ('2026-03-08 13:00:00','AAPL',4.0,4,4,'after')",
        );
        wait_all_rid_px(
            &cluster,
            &[(1, 1.0), (2, 2.0), (4, 4.0), (50, 9.0)],
            "autocommit after refusals",
        )
        .await;

        drop(client);
        server.shutdown().await;
        cluster.stop_all().await;
    }
}
