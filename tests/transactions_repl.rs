//! Explicit transactions over replication (see the TRANSACTIONS design notes): COMMIT publishes through the COPY transaction records, so a
//! manual WAL replica and a 3-node Raft cluster converge on exactly
//! the committed rows — and see nothing (and log nothing) before the
//! commit marker or after a rollback.

#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio_postgres::{Client, Config, NoTls};

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::raft::{start_raft_node, FaultControl, RaftConfig, RaftRuntime};
use esuyo_tsdb::{
    Engine, EngineOptions, QueryResult, ReplConfig, ReplMode, ReplState, Role, WalSync,
};

const CREATE_TRADES: &str = "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)";

async fn connect(addr: SocketAddr) -> Client {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

async fn exec_ok(client: &Client, sql: &str) {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql} should succeed: {e}"));
}

fn engine_count(engine: &Engine) -> i64 {
    engine_count_table(engine, "trades")
}

fn engine_count_table(engine: &Engine, table: &str) -> i64 {
    match engine.execute(&format!("SELECT COUNT(*) FROM {table}")) {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            other => panic!("unexpected count value {other:?}"),
        },
        other => panic!("unexpected count result {other:?}"),
    }
}

fn engine_text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
        other => panic!("query {sql:?} returned {other:?}"),
    }
}

// ---------------------------------------------------------------------
// Manual WAL replication (leader + replica), pg server on the leader.
// ---------------------------------------------------------------------

fn repl_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ack_mode: esuyo_tsdb::AckMode::Local,
        wal_sync: WalSync::Always,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(role);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("engine");
    (Arc::new(engine), state)
}

async fn serve(
    engine: Arc<Engine>,
    state: Arc<ReplState>,
    secret: &[u8],
    follow: Option<String>,
) -> NodeHandle {
    start_node(
        engine,
        state,
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret.to_vec()),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: follow,
        },
    )
    .await
    .expect("node")
}

fn wait_seq(state: &ReplState, seq: u64, what: &str) {
    assert!(
        state.wait_for_seq(seq, Duration::from_secs(20)),
        "{what} did not reach seq {seq}: {:?}",
        state.status_rows()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn manual_replica_sees_block_only_at_commit() {
    let secret = b"tx-repl-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    leader.execute(CREATE_TRADES).expect("create");
    let leader_node = serve(Arc::clone(&leader), Arc::clone(&lstate), &secret, None).await;
    let laddr = leader_node.repl_addr().unwrap().to_string();

    let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert!(fstate.set_leader_addr(Some(laddr.clone())).is_ok());
    let _fnode = serve(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        &secret,
        Some(laddr.clone()),
    )
    .await;
    wait_seq(&fstate, lstate.applied_seq(), "follower (seed)");

    // pgwire server on the leader; the block is driven over pgwire.
    let pg_cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let pg = pg_start(Arc::clone(&leader), pg_cfg)
        .await
        .expect("pg start");
    let addr = pg.local_addr();
    let writer = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10)",
    )
    .await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'BBB', 2.5, 20)",
    )
    .await;

    // Nothing landed or logged yet: replica and other sessions see 0.
    assert_eq!(engine_count(&follower), 0, "replica saw staged rows");
    assert_eq!(engine_count(&leader), 0, "leader published staged rows");
    let rows = observer
        .simple_query("SELECT COUNT(*) FROM trades")
        .await
        .expect("observer count");
    let data_rows = rows
        .iter()
        .filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
        .count();
    assert_eq!(data_rows, 1, "observer count query: {rows:?}");

    let seq_before_commit = lstate.applied_seq();
    exec_ok(&writer, "COMMIT").await;
    let seq_after_commit = lstate.applied_seq();
    assert!(
        seq_after_commit > seq_before_commit,
        "COMMIT must land log records ({seq_before_commit} -> {seq_after_commit})"
    );
    wait_seq(&fstate, seq_after_commit, "follower (commit)");
    assert_eq!(engine_count(&leader), 2);
    assert_eq!(engine_count(&follower), 2, "replica did not converge");

    // A rolled-back block writes no log records at all.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'CCC', 3.5, 30)",
    )
    .await;
    let seq_before_rollback = lstate.applied_seq();
    exec_ok(&writer, "ROLLBACK").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        lstate.applied_seq(),
        seq_before_rollback,
        "ROLLBACK wrote log records"
    );
    assert_eq!(engine_count(&follower), 2);

    pg.shutdown().await;
    leader_node.shutdown();
}

/// COPY inside an explicit block on a replicated leader
/// must get the same statement-time UNIQUE verdict as INSERT: a COPY
/// row duplicating the symbol an in-block UPDATE renamed a committed
/// row TO (a detached arena id) fails the COPY with 23505, instead
/// of staging and failing only at COMMIT (PG rejects at the
/// statement). Without the statement-time check the COPY succeeds
/// and COMMIT fails, so the 23505-at-COPY assertion fails.
#[tokio::test(flavor = "multi_thread")]
async fn copy_in_tx_duplicate_of_arena_update_fails_at_copy() {
    use futures::SinkExt as _;

    async fn copy_in(
        client: &Client,
        sql: &str,
        payload: &[u8],
    ) -> Result<u64, tokio_postgres::Error> {
        let stmt = client.prepare(sql).await?;
        let sink = client.copy_in(&stmt).await?;
        tokio::pin!(sink);
        sink.as_mut()
            .send(bytes::Bytes::copy_from_slice(payload))
            .await?;
        sink.as_mut().finish().await
    }

    let ldir = tempfile::tempdir().expect("ldir");
    let (leader, _lstate) = repl_engine(ldir.path(), Role::Leader, "leader-copy");
    leader
        .execute("CREATE TABLE ct (id LONG, sym SYMBOL, ts TIMESTAMP)")
        .expect("create ct");
    leader
        .execute("CREATE UNIQUE INDEX ct_sym_uq ON ct (sym)")
        .expect("unique index ct.sym");
    leader
        .execute("INSERT INTO ct VALUES (1, 'BASEONE', '2026-12-01 10:00:00')")
        .expect("seed ct");

    let pg_cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let pg = pg_start(Arc::clone(&leader), pg_cfg)
        .await
        .expect("pg start");
    let writer = connect(pg.local_addr()).await;

    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "UPDATE ct SET sym = 'RENAMED' WHERE id = 1").await;
    let err = copy_in(
        &writer,
        "COPY ct (ts, sym, id) FROM STDIN",
        b"2026-12-01 10:00:00\tRENAMED\t2\n",
    )
    .await
    .expect_err("COPY duplicating the in-block rename must fail at COPY");
    assert_eq!(
        err.code().map(|c| c.code().to_string()).unwrap_or_default(),
        "23505",
        "COPY duplicate of arena-renamed symbol: {err}"
    );
    let _ = writer.simple_query("ROLLBACK").await;

    // Positive control: a fresh COPY of a new symbol lands at COMMIT.
    exec_ok(&writer, "BEGIN").await;
    copy_in(
        &writer,
        "COPY ct (ts, sym, id) FROM STDIN",
        b"2026-12-01 10:00:00\tCOPIED\t2\n",
    )
    .await
    .expect("good COPY staged in tx");
    exec_ok(&writer, "COMMIT").await;
    assert_eq!(
        engine_text_rows(&leader, "SELECT id, sym FROM ct ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("BASEONE".into())],
            vec![Some("2".into()), Some("COPIED".into())],
        ],
        "failed block discarded, good COPY committed (N=1 interleaving)"
    );

    pg.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn manual_replica_multi_table_block_converges_atomically() {
    // A block staging two tables commits behind one Batch decision
    // record: the follower sees both tables' rows only at the
    // commit marker, and a rollback changes nothing anywhere.
    let secret = b"tx-repl-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    leader.execute(CREATE_TRADES).expect("create trades");
    leader
        .execute("CREATE TABLE other (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create other");
    let leader_node = serve(Arc::clone(&leader), Arc::clone(&lstate), &secret, None).await;
    let laddr = leader_node.repl_addr().unwrap().to_string();

    let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert!(fstate.set_leader_addr(Some(laddr.clone())).is_ok());
    let _fnode = serve(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        &secret,
        Some(laddr.clone()),
    )
    .await;
    wait_seq(&fstate, lstate.applied_seq(), "follower (seed)");

    let pg_cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let pg = pg_start(Arc::clone(&leader), pg_cfg)
        .await
        .expect("pg start");
    let addr = pg.local_addr();
    let writer = connect(addr).await;

    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10)",
    )
    .await;
    exec_ok(
        &writer,
        "INSERT INTO other VALUES ('2026-12-11 10:00:00', 'BBB', 2.5, 20)",
    )
    .await;
    assert_eq!(
        engine_count_table(&follower, "trades"),
        0,
        "replica trades early"
    );
    assert_eq!(
        engine_count_table(&follower, "other"),
        0,
        "replica other early"
    );

    let seq_before = lstate.applied_seq();
    exec_ok(&writer, "COMMIT").await;
    let seq_after = lstate.applied_seq();
    assert!(seq_after > seq_before, "multi-table COMMIT must log");
    wait_seq(&fstate, seq_after, "follower (multi-table commit)");
    assert_eq!(engine_count_table(&leader, "trades"), 1);
    assert_eq!(engine_count_table(&leader, "other"), 1);
    assert_eq!(engine_count_table(&follower, "trades"), 1, "replica trades");
    assert_eq!(engine_count_table(&follower, "other"), 1, "replica other");

    // Rollback: no log records, no changes anywhere.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'CCC', 3.5, 30)",
    )
    .await;
    exec_ok(
        &writer,
        "INSERT INTO other VALUES ('2026-12-12 10:00:00', 'DDD', 4.5, 40)",
    )
    .await;
    let seq_before_rollback = lstate.applied_seq();
    exec_ok(&writer, "ROLLBACK").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(lstate.applied_seq(), seq_before_rollback, "rollback logged");
    assert_eq!(engine_count_table(&follower, "trades"), 1);
    assert_eq!(engine_count_table(&follower, "other"), 1);

    // Review D1 in manual-WAL mode: same-session ALTER inside the
    // block (publish-first), then staged rows against the new
    // schema must commit and converge on the follower — the TxBegin
    // now carries the post-ALTER schema version on both nodes.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-13 10:00:00', 'GGG', 7.5, 70)",
    )
    .await;
    exec_ok(
        &writer,
        "ALTER TABLE trades ADD COLUMN extra LONG DEFAULT 0",
    )
    .await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-14 10:00:00', 'HHH', 8.5, 80, 99)",
    )
    .await;
    exec_ok(&writer, "COMMIT").await;
    let alter_seq = lstate.applied_seq();
    wait_seq(&fstate, alter_seq, "follower (alter-block commit)");
    assert_eq!(
        engine_count_table(&leader, "trades"),
        3,
        "leader alter-block"
    );
    assert_eq!(
        engine_count_table(&follower, "trades"),
        3,
        "replica alter-block rows lost or diverged"
    );

    pg.shutdown().await;
    leader_node.shutdown();
}

#[tokio::test(flavor = "multi_thread")]
async fn manual_replica_applies_disk_tx_dml_atomically() {
    let secret = b"tx-repl-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    leader.execute(CREATE_TRADES).expect("create");
    leader
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAA', 1.0, 1), \
             ('2026-12-11 10:00:01', 'BBB', 2.0, 2)",
        )
        .expect("seed");
    let seed_seq = lstate.applied_seq();
    let leader_node = serve(Arc::clone(&leader), Arc::clone(&lstate), &secret, None).await;
    let laddr = leader_node.repl_addr().unwrap().to_string();

    let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert!(fstate.set_leader_addr(Some(laddr.clone())).is_ok());
    let _fnode = serve(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        &secret,
        Some(laddr.clone()),
    )
    .await;
    wait_seq(&fstate, seed_seq, "follower (disk seed)");
    let base_rows = vec![
        vec![Some("AAA".to_string()), Some("1".to_string())],
        vec![Some("BBB".to_string()), Some("2".to_string())],
    ];
    assert_eq!(
        engine_text_rows(&follower, "SELECT sym, px FROM trades ORDER BY sym"),
        base_rows
    );

    let pg_cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let pg = pg_start(Arc::clone(&leader), pg_cfg)
        .await
        .expect("pg start");
    let writer = connect(pg.local_addr()).await;

    // Stage disk UPDATE + DELETE + INSERT: no WAL record until COMMIT.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "UPDATE trades SET px = 9.0 WHERE sym = 'AAA'").await;
    exec_ok(&writer, "DELETE FROM trades WHERE sym = 'BBB'").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'CCC', 3.0, 3)",
    )
    .await;
    let seq_before_commit = lstate.applied_seq();
    assert_eq!(
        seq_before_commit, seed_seq,
        "staged disk DML must not log before COMMIT"
    );
    assert_eq!(engine_count(&follower), 2, "follower saw staged disk DML");
    assert_eq!(
        engine_text_rows(&follower, "SELECT sym, px FROM trades ORDER BY sym"),
        base_rows
    );
    assert_eq!(
        engine_text_rows(&leader, "SELECT sym, px FROM trades ORDER BY sym"),
        base_rows
    );

    exec_ok(&writer, "COMMIT").await;
    let seq_after_commit = lstate.applied_seq();
    assert!(
        seq_after_commit > seq_before_commit,
        "disk tx COMMIT must write one WAL record"
    );
    wait_seq(&fstate, seq_after_commit, "follower (disk tx commit)");
    let committed_rows = vec![
        vec![Some("AAA".to_string()), Some("9".to_string())],
        vec![Some("CCC".to_string()), Some("3".to_string())],
    ];
    assert_eq!(
        engine_text_rows(&leader, "SELECT sym, px FROM trades ORDER BY sym"),
        committed_rows
    );
    assert_eq!(
        engine_text_rows(&follower, "SELECT sym, px FROM trades ORDER BY sym"),
        committed_rows,
        "follower did not apply disk TxDmlCommit"
    );

    // Rollback writes no WAL records and leaves both nodes untouched.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "UPDATE trades SET px = 77.0 WHERE sym = 'AAA'").await;
    exec_ok(&writer, "DELETE FROM trades WHERE sym = 'CCC'").await;
    exec_ok(&writer, "ROLLBACK").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        lstate.applied_seq(),
        seq_after_commit,
        "ROLLBACK logged disk tx DML"
    );
    assert_eq!(
        engine_text_rows(&leader, "SELECT sym, px FROM trades ORDER BY sym"),
        committed_rows
    );
    assert_eq!(
        engine_text_rows(&follower, "SELECT sym, px FROM trades ORDER BY sym"),
        committed_rows
    );

    pg.shutdown().await;
    leader_node.shutdown();
}

/// slow-host regression: a disk TxDmlCommit whose ONLY effect is an
/// UPDATE to a symbol the follower has never interned. Planning the
/// apply interns the new symbol (buffered in the dictionary writer);
/// the patch files reference its code, so the dictionary line must be
/// flushed to the `sym` file before the patch/pointer writes publish.
/// Checked while the follower engine is still alive: without the
/// flush the file lacks the entry deterministically (the slow-host
/// "restart lost the update" NULL-symbol failure), regardless of
/// shutdown/drop timing. The tx deliberately contains no INSERT:
/// `apply_append` would flush the dictionary incidentally and mask
/// the missing ordering.
#[tokio::test(flavor = "multi_thread")]
async fn tx_dml_update_new_symbol_flushed_before_patch_publish() {
    let secret = b"tx-dml-sym-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    leader.execute(CREATE_TRADES).expect("create");
    leader
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
        )
        .expect("seed");
    let seed_seq = lstate.applied_seq();
    let leader_node = serve(Arc::clone(&leader), Arc::clone(&lstate), &secret, None).await;
    let laddr = leader_node.repl_addr().unwrap().to_string();

    let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert!(fstate.set_leader_addr(Some(laddr.clone())).is_ok());
    let _fnode = serve(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        &secret,
        Some(laddr),
    )
    .await;
    wait_seq(&fstate, seed_seq, "follower (seed)");

    let pg_cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let pg = pg_start(Arc::clone(&leader), pg_cfg)
        .await
        .expect("pg start");
    let writer = connect(pg.local_addr()).await;

    // Update-only tx setting a brand-new symbol on the follower.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "UPDATE trades SET sym = 'ZZNEW' WHERE sym = 'AAA'").await;
    exec_ok(&writer, "COMMIT").await;
    let committed = lstate.applied_seq();
    wait_seq(&fstate, committed, "follower (tx update)");

    assert_eq!(
        engine_text_rows(&follower, "SELECT sym FROM trades"),
        vec![vec![Some("ZZNEW".to_string())]],
        "follower did not apply the tx update"
    );
    // The regression oracle: dictionary FILE must already carry the
    // new entry while the follower engine is alive (no drop/flush yet).
    let sym_file =
        esuyo_tsdb::SymbolDictionary::open_read_only(rdir.path()).expect("follower sym file");
    assert!(
        sym_file.symbols().iter().any(|l| l == "ZZNEW"),
        "TxDmlCommit apply published a patch referencing unflushed symbol ZZNEW: {:?}",
        sym_file.symbols()
    );

    pg.shutdown().await;
    leader_node.shutdown();
}

// ---------------------------------------------------------------------
// Minimal 3-node Raft cluster (pattern from tests/raft_restart.rs).
// ---------------------------------------------------------------------

const ELECTION_MIN_MS: u64 = 300;
const ELECTION_MAX_MS: u64 = 600;
const HEARTBEAT_MS: u64 = 60;
const RAFT_SECRET: &[u8] = b"tx-raft-test-secret";

fn free_addr() -> String {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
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
        ..EngineOptions::default()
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

    fn leader_idx(&self) -> Option<usize> {
        self.nodes.iter().position(|n| n.is_leader())
    }

    async fn wait_leader(&self, timeout: Duration) -> usize {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(i) = self.leader_idx() {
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

async fn wait_all_counts(cluster: &Cluster, want: i64, what: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let counts: Vec<i64> = cluster
            .nodes
            .iter()
            .map(|n| engine_count(&n.eng()))
            .collect();
        if counts.iter().all(|&c| c == want) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{what}: counts {counts:?}, want all {want}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn raft_cluster_converges_on_committed_block_only() {
    let mut cluster = Cluster::start(3).await;
    let leader_idx = cluster.wait_leader(Duration::from_secs(20)).await;
    let leader = cluster.nodes[leader_idx].eng();

    leader.execute(CREATE_TRADES).expect("create on leader");
    let created_seq = cluster.nodes[leader_idx].st().applied_seq();
    for node in &cluster.nodes {
        wait_seq(&node.st(), created_seq, "create table");
    }
    wait_all_counts(&cluster, 0, "seed").await;

    // pgwire server on the Raft leader's engine.
    let pg_cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let pg = pg_start(Arc::clone(&leader), pg_cfg)
        .await
        .expect("pg start");
    let addr = pg.local_addr();
    let writer = connect(addr).await;

    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10)",
    )
    .await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'BBB', 2.5, 20)",
    )
    .await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'CCC', 3.5, 30)",
    )
    .await;

    // Staged only: no node sees the rows, nothing proposed yet.
    wait_all_counts(&cluster, 0, "staged (pre-commit)").await;

    exec_ok(&writer, "COMMIT").await;
    wait_all_counts(&cluster, 3, "after commit").await;

    // Rollback: still nothing anywhere.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'DDD', 4.5, 40)",
    )
    .await;
    exec_ok(&writer, "ROLLBACK").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    wait_all_counts(&cluster, 3, "after rollback").await;

    // Multi-table block: one Batch decision in a single Raft entry
    // publishes both tables on every node together.
    leader
        .execute("CREATE TABLE other (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create other on leader");
    let created_seq = cluster.nodes[leader_idx].st().applied_seq();
    for node in &cluster.nodes {
        wait_seq(&node.st(), created_seq, "create other");
    }
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 12:00:00', 'EEE', 5.5, 50)",
    )
    .await;
    exec_ok(
        &writer,
        "INSERT INTO other VALUES ('2026-12-11 12:00:00', 'FFF', 6.5, 60)",
    )
    .await;
    wait_all_counts(&cluster, 3, "multi-table staged (pre-commit)").await;
    exec_ok(&writer, "COMMIT").await;
    wait_all_counts(&cluster, 4, "multi-table after commit").await;
    let commit_seq = cluster.nodes[leader_idx].st().applied_seq();
    for node in &cluster.nodes {
        wait_seq(&node.st(), commit_seq, "multi-table commit applied");
        assert_eq!(
            engine_count_table(&node.eng(), "other"),
            1,
            "node {} other after multi-table commit",
            node.id
        );
    }

    // Review D1 in Raft mode: same-session ALTER inside the block,
    // then rows staged against the new schema commit in one entry
    // and apply identically on every follower.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 13:00:00', 'GGG', 7.5, 70)",
    )
    .await;
    exec_ok(
        &writer,
        "ALTER TABLE trades ADD COLUMN extra LONG DEFAULT 0",
    )
    .await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'HHH', 8.5, 80, 99)",
    )
    .await;
    exec_ok(&writer, "COMMIT").await;
    wait_all_counts(&cluster, 6, "alter-block after commit").await;
    let alter_seq = cluster.nodes[leader_idx].st().applied_seq();
    for node in &cluster.nodes {
        wait_seq(&node.st(), alter_seq, "alter-block applied");
        assert_eq!(
            engine_count_table(&node.eng(), "trades"),
            6,
            "node {} trades after alter-block",
            node.id
        );
    }

    pg.shutdown().await;
    cluster.stop_all().await;
}

/// Round-2 R2-H1 in Raft mode: every node applies the matview publish
/// through `apply_matview_publish`. A REFRESH that retired the promoted
/// handle made all reads on all three nodes fail 40001. After one REFRESH,
/// 20 reads on each of the 3 nodes must see the published rows.
#[tokio::test(flavor = "multi_thread")]
async fn refresh_then_twenty_reads_raft() {
    let mut cluster = Cluster::start(3).await;
    let leader_idx = cluster.wait_leader(Duration::from_secs(20)).await;
    let leader = cluster.nodes[leader_idx].eng();

    leader
        .execute("CREATE TABLE mvsrc (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        .expect("create source");
    leader
        .execute(
            "INSERT INTO mvsrc VALUES ('2026-12-11 10:05:00','AAA',5), \
             ('2026-12-11 11:05:00','BBB',7)",
        )
        .expect("insert source");
    leader
        .execute("CREATE MATERIALIZED VIEW mv AS SELECT ts, sym, SUM(qty) AS s FROM mvsrc GROUP BY ts, sym")
        .expect("create matview");
    leader
        .execute("REFRESH MATERIALIZED VIEW mv")
        .expect("refresh matview");

    let target = cluster.nodes[leader_idx].st().applied_seq();
    for node in &cluster.nodes {
        wait_seq(&node.st(), target, "raft matview REFRESH applied");
    }

    let live = match leader.execute("SELECT ts, sym, SUM(qty) AS s FROM mvsrc GROUP BY ts, sym") {
        Ok(QueryResult::Rows(rs)) => {
            let mut rows = rs.to_text_rows();
            rows.sort();
            rows
        }
        other => panic!("live query failed: {other:?}"),
    };
    assert!(!live.is_empty(), "view must have published rows");
    for node in &cluster.nodes {
        let eng = node.eng();
        for i in 0..20 {
            let got = match eng.execute("SELECT * FROM mv") {
                Ok(QueryResult::Rows(rs)) => {
                    let mut rows = rs.to_text_rows();
                    rows.sort();
                    rows
                }
                other => panic!("node {} read {i} failed: {other:?}", node.id),
            };
            assert_eq!(got, live, "node {} read {i} after REFRESH", node.id);
        }
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raft_cluster_applies_disk_tx_dml_atomically() {
    let mut cluster = Cluster::start(3).await;
    let leader_idx = cluster.wait_leader(Duration::from_secs(20)).await;
    let leader = cluster.nodes[leader_idx].eng();

    leader.execute(CREATE_TRADES).expect("create on leader");
    let created_seq = cluster.nodes[leader_idx].st().applied_seq();
    for node in &cluster.nodes {
        wait_seq(&node.st(), created_seq, "create table");
    }
    leader
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAA', 1.0, 1), \
             ('2026-12-11 10:00:01', 'BBB', 2.0, 2)",
        )
        .expect("seed on leader");
    let seed_seq = cluster.nodes[leader_idx].st().applied_seq();
    for node in &cluster.nodes {
        wait_seq(&node.st(), seed_seq, "seed rows");
    }
    wait_all_counts(&cluster, 2, "seed").await;
    let base_rows = vec![
        vec![Some("AAA".to_string()), Some("1".to_string())],
        vec![Some("BBB".to_string()), Some("2".to_string())],
    ];
    for node in &cluster.nodes {
        assert_eq!(
            engine_text_rows(&node.eng(), "SELECT sym, px FROM trades ORDER BY sym"),
            base_rows,
            "node {} seed rows",
            node.id
        );
    }

    let pg_cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let pg = pg_start(Arc::clone(&leader), pg_cfg)
        .await
        .expect("pg start");
    let writer = connect(pg.local_addr()).await;

    // One Raft decision covers disk UPDATE + DELETE + INSERT; no node
    // sees any effect before COMMIT.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "UPDATE trades SET px = 9.0 WHERE sym = 'AAA'").await;
    exec_ok(&writer, "DELETE FROM trades WHERE sym = 'BBB'").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'CCC', 3.0, 3)",
    )
    .await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-12 10:00:01', 'DDD', 4.0, 4)",
    )
    .await;
    wait_all_counts(&cluster, 2, "staged disk dml (pre-commit)").await;
    for node in &cluster.nodes {
        assert_eq!(
            engine_text_rows(&node.eng(), "SELECT sym, px FROM trades ORDER BY sym"),
            base_rows,
            "node {} saw staged disk DML before COMMIT",
            node.id
        );
    }
    assert_eq!(
        cluster.nodes[leader_idx].st().applied_seq(),
        seed_seq,
        "staged disk DML logged before COMMIT"
    );

    exec_ok(&writer, "COMMIT").await;
    wait_all_counts(&cluster, 3, "disk tx DML after commit").await;
    let commit_seq = cluster.nodes[leader_idx].st().applied_seq();
    assert!(commit_seq > seed_seq, "disk tx DML COMMIT must propose");
    let expected = vec![
        vec![Some("AAA".to_string()), Some("9".to_string())],
        vec![Some("CCC".to_string()), Some("3".to_string())],
        vec![Some("DDD".to_string()), Some("4".to_string())],
    ];
    for node in &cluster.nodes {
        wait_seq(&node.st(), commit_seq, "disk tx DML commit applied");
        assert_eq!(
            engine_text_rows(&node.eng(), "SELECT sym, px FROM trades ORDER BY sym"),
            expected,
            "node {} disk tx DML result",
            node.id
        );
    }

    // Rollback proposes nothing and leaves every node's rows intact.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "UPDATE trades SET px = 77.0 WHERE sym = 'AAA'").await;
    exec_ok(&writer, "DELETE FROM trades WHERE sym = 'CCC'").await;
    exec_ok(&writer, "ROLLBACK").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        cluster.nodes[leader_idx].st().applied_seq(),
        commit_seq,
        "ROLLBACK proposed disk tx DML"
    );
    for node in &cluster.nodes {
        assert_eq!(
            engine_text_rows(&node.eng(), "SELECT sym, px FROM trades ORDER BY sym"),
            expected,
            "node {} changed by rolled-back disk DML",
            node.id
        );
    }

    pg.shutdown().await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raft_concurrent_multitable_tx_abort_does_not_deadlock() {
    const ROUNDS: usize = 12;
    const NT: usize = 24;
    let mut cluster = Cluster::start(3).await;
    let leader_idx = cluster.wait_leader(Duration::from_secs(20)).await;
    let leader = cluster.nodes[leader_idx].eng();

    for sql in [
        "CREATE TABLE f1 (a LONG, v LONG)",
        "CREATE TABLE f2 (a LONG, v LONG)",
        "CREATE UNIQUE INDEX uq_f1 ON f1 (a)",
        "CREATE UNIQUE INDEX uq_f2 ON f2 (a)",
    ] {
        leader.execute(sql).expect("ddl on leader");
    }
    let ddl_seq = cluster.nodes[leader_idx].st().applied_seq();
    for node in &cluster.nodes {
        wait_seq(&node.st(), ddl_seq, "ddl applied");
    }

    let pg_cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let pg = pg_start(Arc::clone(&leader), pg_cfg)
        .await
        .expect("pg start");
    let addr = pg.local_addr();

    for rnd in 0..ROUNDS {
        let mut handles = Vec::with_capacity(NT);
        for k in 0..NT {
            handles.push(tokio::spawn(async move {
                let cc = connect(addr).await;
                exec_ok(&cc, "BEGIN").await;
                // k = 0 and k = 1 share a key range: exactly one of
                // the pair wins. The loser fails with 23505 — at the
                // staging STATEMENT when the winner has already
                // committed (statement-time UNIQUE validation,
                // constraints4), otherwise at COMMIT — and
                // synchronously aborts its staged CopyTxState while
                // the remaining commits run. Either failure point is
                // a correct unique violation; this test's invariant
                // is deadlock-freedom and exactly one winner.
                let base = if k < 2 {
                    rnd as i64 * 10_000
                } else {
                    rnd as i64 * 10_000 + k as i64 * 100
                };
                for i in 0..20i64 {
                    let a = base + i;
                    let sql1 = format!("INSERT INTO f1 VALUES ({a}, {})", k + 1);
                    let sql2 = format!("INSERT INTO f2 VALUES ({a}, {})", k + 1);
                    if cc.simple_query(&sql1).await.is_err()
                        || cc.simple_query(&sql2).await.is_err()
                    {
                        // Lost the race to the paired task: the
                        // winner already committed these keys, so
                        // statement-time validation rejected us
                        // (23505) and the block is in the failed
                        // state. Stop staging; the COMMIT below
                        // discards the partial block.
                        break;
                    }
                }
                // The COMMIT result is ignored: the unique loser errors
                // (23505, at staging or at COMMIT) while the winners
                // commit. A hang never returns and is caught by the
                // select deadline below.
                let _ = cc.simple_query("COMMIT").await;
            }));
        }
        let deadline = tokio::time::sleep(Duration::from_secs(45));
        tokio::pin!(deadline);
        for (k, h) in handles.into_iter().enumerate() {
            tokio::select! {
                _ = &mut deadline => panic!(
                    "deadlock: raft concurrent multi-table tx r{rnd} task {k} \
                     did not finish (commit_guard held across apply wait?)"
                ),
                r = h => { r.expect("tx task panicked"); }
            }
        }
    }

    // Every round commits NT-1 transactions (20 rows each in both f1
    // and f2); all nodes must converge with no torn table pair.
    let want = ((NT - 1) * ROUNDS * 20) as i64;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let c1: Vec<i64> = cluster
            .nodes
            .iter()
            .map(|n| engine_count_table(&n.eng(), "f1"))
            .collect();
        let c2: Vec<i64> = cluster
            .nodes
            .iter()
            .map(|n| engine_count_table(&n.eng(), "f2"))
            .collect();
        if c1.iter().all(|&c| c == want) && c2.iter().all(|&c| c == want) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "convergence after concurrent tx: f1={c1:?} f2={c2:?} want {want}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    pg.shutdown().await;
    cluster.stop_all().await;
}

/// Issue #125: a keyed upsert inside BEGIN ... ROLLBACK on a Raft
/// leader must leave NO trace on any node (the diverted path on
/// pristine main proposed an Append for the insert half at flush,
/// so followers applied the rolled-back rows too). A COMMIT control
/// then lands both halves identically on all three nodes.
#[tokio::test(flavor = "multi_thread")]
async fn raft_keyed_upsert_rollback_leaves_no_trace() {
    let mut cluster = Cluster::start(3).await;
    let leader_idx = cluster.wait_leader(Duration::from_secs(20)).await;
    let leader = cluster.nodes[leader_idx].eng();
    leader
        .execute("CREATE TABLE kt (id LONG PRIMARY KEY, v LONG)")
        .expect("create kt on leader");
    leader
        .execute("INSERT INTO kt VALUES (1, 10), (2, 20)")
        .expect("seed kt");
    let seed_seq = cluster.nodes[leader_idx].st().applied_seq();
    for node in &cluster.nodes {
        wait_seq(&node.st(), seed_seq, "kt seed");
    }
    let seed_rows = vec![
        vec![Some("1".to_string()), Some("10".to_string())],
        vec![Some("2".to_string()), Some("20".to_string())],
    ];
    for node in &cluster.nodes {
        assert_eq!(
            engine_text_rows(&node.eng(), "SELECT id, v FROM kt ORDER BY id"),
            seed_rows,
            "node {} seed",
            node.id
        );
    }

    let pg_cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let pg = pg_start(Arc::clone(&leader), pg_cfg)
        .await
        .expect("pg start");
    let addr = pg.local_addr();
    let writer = connect(addr).await;

    // Rolled-back mixed upsert: update of id 1 plus inserts 3, 4.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO kt VALUES (1, 111), (3, 30), (4, 40) \
         ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    )
    .await;
    exec_ok(&writer, "ROLLBACK").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    for node in &cluster.nodes {
        assert_eq!(
            engine_text_rows(&node.eng(), "SELECT id, v FROM kt ORDER BY id"),
            seed_rows,
            "node {} must be empty of rolled-back upsert rows (N=1 case)",
            node.id
        );
    }
    eprintln!("raft_keyed_upsert_rollback_leaves_no_trace rollback arm N=3 nodes");

    // COMMIT control: both halves land identically everywhere.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO kt VALUES (1, 111), (3, 30), (4, 40) \
         ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    )
    .await;
    exec_ok(&writer, "COMMIT").await;
    let commit_seq = cluster.nodes[leader_idx].st().applied_seq();
    let want = vec![
        vec![Some("1".to_string()), Some("111".to_string())],
        vec![Some("2".to_string()), Some("20".to_string())],
        vec![Some("3".to_string()), Some("30".to_string())],
        vec![Some("4".to_string()), Some("40".to_string())],
    ];
    for node in &cluster.nodes {
        wait_seq(&node.st(), commit_seq, "upsert commit applied");
        assert_eq!(
            engine_text_rows(&node.eng(), "SELECT id, v FROM kt ORDER BY id"),
            want,
            "node {} committed upsert (N=1 case)",
            node.id
        );
    }

    pg.shutdown().await;
    cluster.stop_all().await;
    drop(leader);
    for node in &mut cluster.nodes {
        node.engine.take();
        node.state.take();
    }

    // verify-data (offline checksum audit) must be clean on every
    // node's data dir once the engines are dropped.
    for node in &cluster.nodes {
        let root = node._dir.path().join("data");
        let report = esuyo_tsdb::verify_data_dir(&root)
            .unwrap_or_else(|e| panic!("verify-data node {}: {e}", node.id));
        eprintln!("verify-data node {} partitions={}", node.id, report.len());
    }
}
