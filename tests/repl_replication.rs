//! Phase 5a in-process leader/replica replication tests (tokio transport,
//! snapshots, ack modes, failover/divergence, auth robustness, PG 25006).

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::pg::{start, AuthMode, PgConfig};
use esuyo_tsdb::repl::net::{admin_command, start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    set_column_write_fault, set_partition_truncate_fault, AckMode, Engine, EngineOptions, Error,
    LogRecord, QueryResult, RecordKind, ReplConfig, ReplState, Value,
};

fn repl_engine(
    root: &std::path::Path,
    role: Role,
    node: &str,
    segment_bytes: u64,
    ack_mode: AckMode,
) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        wal_segment_bytes: segment_bytes,
        ack_mode,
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

fn count(engine: &Engine, table: &str) -> i64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .expect("count")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

fn seed_leader(engine: &Engine, n: usize) {
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    for i in 0..n {
        engine
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:{:02}', 'S{}', {})",
                i % 60,
                (i * 7) % 60,
                i % 5,
                100.0 + i as f64
            ))
            .expect("insert");
    }
}

fn wait_count(engine: &Engine, table: &str, want: i64, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if let Ok(QueryResult::Rows(rs)) = engine.execute(&format!("SELECT COUNT(*) FROM {table}"))
        {
            if matches!(rs.rows().first().and_then(|r| r.first()), Some(Value::Long(n)) if *n >= want)
            {
                return true;
            }
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

struct Pair {
    _ldir: tempfile::TempDir,
    _rdir: tempfile::TempDir,
    leader: Arc<Engine>,
    leader_state: Arc<ReplState>,
    replica: Arc<Engine>,
    replica_state: Arc<ReplState>,
    leader_node: NodeHandle,
    replica_node: Option<NodeHandle>,
    secret: Vec<u8>,
}

async fn start_pair(segment_bytes: u64) -> Pair {
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let secret = b"test-cluster-secret".to_vec();
    let (leader, leader_state) = repl_engine(
        ldir.path(),
        Role::Leader,
        "leader",
        segment_bytes,
        AckMode::Local,
    );
    let (replica, replica_state) = repl_engine(
        rdir.path(),
        Role::Replica,
        "replica",
        segment_bytes,
        AckMode::Local,
    );
    let leader_node = start_node(
        Arc::clone(&leader),
        Arc::clone(&leader_state),
        NodeConfig {
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: None,
        },
    )
    .await
    .expect("leader node");
    let laddr = leader_node
        .repl_addr()
        .expect("leader repl addr")
        .to_string();
    replica_state
        .set_leader_addr(Some(laddr.clone()))
        .expect("leader addr");
    let replica_node = start_node(
        Arc::clone(&replica),
        Arc::clone(&replica_state),
        NodeConfig {
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: Some(laddr),
        },
    )
    .await
    .expect("replica node");
    Pair {
        _ldir: ldir,
        _rdir: rdir,
        leader,
        leader_state,
        replica,
        replica_state,
        leader_node,
        replica_node: Some(replica_node),
        secret,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn leader_replica_in_process_equality() {
    let pair = start_pair(1 << 20).await;
    seed_leader(&pair.leader, 12);
    let seq = pair.leader_state.applied_seq();
    assert!(
        pair.replica_state
            .wait_for_seq(seq, Duration::from_secs(15)),
        "replica did not catch up to {seq}: {:?}",
        pair.replica_state.status_rows()
    );
    assert_eq!(count(&pair.leader, "trades"), 12);
    assert_eq!(count(&pair.replica, "trades"), 12);
    // Spot-check values are identical.
    let q = "SELECT COUNT(*) FROM trades WHERE sym = 'S2'";
    let get = |e: &Engine| match e.execute(q).expect("q") {
        QueryResult::Rows(rs) => rs.rows()[0][0].clone(),
        other => panic!("{other:?}"),
    };
    assert_eq!(get(&pair.leader), get(&pair.replica));
    drop(pair);
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshot_catchup_after_wal_compaction() {
    // Small segments so compaction can drop sealed segments; a fresh
    // replica then must bootstrap from a snapshot.
    let ldir = tempfile::tempdir().expect("ldir");
    let secret = b"snap-secret".to_vec();
    let (leader, leader_state) =
        repl_engine(ldir.path(), Role::Leader, "leader", 700, AckMode::Local);
    seed_leader(&leader, 25);
    // Compact sealed segments away (admin path uses same call).
    let wal = leader_state.wal().expect("wal");
    wal.compact_before(leader_state.applied_seq())
        .expect("compact");
    assert!(
        wal.first_seq() > 1,
        "wal should be compacted, first={}",
        wal.first_seq()
    );

    let rdir = tempfile::tempdir().expect("rdir");
    let (replica, replica_state) =
        repl_engine(rdir.path(), Role::Replica, "replica", 700, AckMode::Local);
    let leader_node = start_node(
        Arc::clone(&leader),
        Arc::clone(&leader_state),
        NodeConfig {
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: None,
        },
    )
    .await
    .expect("leader node");
    let laddr = leader_node.repl_addr().expect("addr").to_string();
    let replica_node = start_node(
        Arc::clone(&replica),
        Arc::clone(&replica_state),
        NodeConfig {
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: Some(laddr),
        },
    )
    .await
    .expect("replica node");
    let seq = leader_state.applied_seq();
    assert!(
        replica_state.wait_for_seq(seq, Duration::from_secs(20)),
        "snapshot catch-up failed: {:?}",
        replica_state.status_rows()
    );
    assert_eq!(count(&replica, "trades"), 25);
    drop(replica_node);
    drop(leader_node);
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshot_corruption_detected() {
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let (leader, leader_state) =
        repl_engine(ldir.path(), Role::Leader, "leader", 1 << 20, AckMode::Local);
    seed_leader(&leader, 3);
    let snap_dir = ldir.path().join("mysnap");
    let manifest = create_snapshot(&leader, &leader_state, &snap_dir).expect("create snapshot");
    assert!(!manifest.entries.is_empty());
    // Corrupt one copied file.
    let victim = snap_dir.join(&manifest.entries[0].path);
    let mut bytes = std::fs::read(&victim).expect("read victim");
    if bytes.is_empty() {
        bytes = vec![9];
    } else {
        bytes[0] ^= 0xFF;
    }
    std::fs::write(&victim, &bytes).expect("corrupt");
    let (replica, replica_state) = repl_engine(
        rdir.path(),
        Role::Replica,
        "replica",
        1 << 20,
        AckMode::Local,
    );
    let err = install_snapshot(&replica, &replica_state, &snap_dir, &manifest, false);
    assert!(
        matches!(err, Err(Error::CorruptLog(_))),
        "expected CorruptLog, got {err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_secret_and_garbage_frame_robustness() {
    let pair = start_pair(1 << 20).await;
    seed_leader(&pair.leader, 4);
    let seq = pair.leader_state.applied_seq();
    assert!(pair
        .replica_state
        .wait_for_seq(seq, Duration::from_secs(15)));
    let laddr = pair.leader_node.repl_addr().expect("addr").to_string();

    // Wrong-secret admin is rejected.
    let bad = admin_command(
        &laddr,
        &Some(b"wrong-secret".to_vec()),
        "admin-bad",
        "status",
        "",
    )
    .await;
    assert!(bad.is_err(), "wrong secret must fail, got {bad:?}");
    // Right-secret admin works.
    let ok = admin_command(&laddr, &Some(pair.secret.clone()), "admin-ok", "status", "").await;
    let text = ok.expect("admin status");
    assert!(text.contains("role=leader"), "status={text}");

    // Garbage frames must not kill the leader listener.
    {
        use tokio::io::AsyncWriteExt;
        let mut s = tokio::net::TcpStream::connect(&laddr)
            .await
            .expect("connect");
        let _ = s.write_all(&[0xFF, 0xFF, 0xFF, 0xFF, 1, 2, 3]).await;
        let _ = s.shutdown().await;
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    // Leader still serves writes + the replica still catches up.
    pair.leader
        .execute("INSERT INTO trades VALUES ('2026-12-11 12:00:00', 'S1', 1.0)")
        .expect("insert after garbage");
    let seq2 = pair.leader_state.applied_seq();
    assert!(pair
        .replica_state
        .wait_for_seq(seq2, Duration::from_secs(15)));
    assert_eq!(count(&pair.replica, "trades"), 5);
    drop(pair);
}

#[tokio::test(flavor = "multi_thread")]
async fn ack_mode_timeout_then_success_with_replica() {
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let secret = b"ack-secret".to_vec();
    let (leader, leader_state) = repl_engine(
        ldir.path(),
        Role::Leader,
        "leader",
        1 << 20,
        AckMode::Replicas(1),
    );
    // CREATE also waits for acks and times out, but the record is logged
    // and applied locally (documented ack-mode semantics).
    let create_err = leader.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)");
    assert!(
        matches!(create_err, Err(Error::Repl(ref m)) if m.contains("ack-mode")),
        "expected ack timeout on create, got {create_err:?}"
    );
    // No replica connected: ack wait times out (record still logged+applied).
    let err = leader.execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0)");
    assert!(
        matches!(err, Err(Error::Repl(ref m)) if m.contains("ack-mode")),
        "expected ack timeout, got {err:?}"
    );
    assert_eq!(
        count(&leader, "trades"),
        1,
        "record remains applied locally"
    );

    let leader_node = start_node(
        Arc::clone(&leader),
        Arc::clone(&leader_state),
        NodeConfig {
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: None,
        },
    )
    .await
    .expect("leader node");
    let laddr = leader_node.repl_addr().expect("addr").to_string();
    let (replica, replica_state) = repl_engine(
        rdir.path(),
        Role::Replica,
        "replica",
        1 << 20,
        AckMode::Local,
    );
    let _replica_node = start_node(
        Arc::clone(&replica),
        Arc::clone(&replica_state),
        NodeConfig {
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: Some(laddr),
        },
    )
    .await
    .expect("replica node");
    assert!(replica_state.wait_for_seq(leader_state.applied_seq(), Duration::from_secs(15)));
    // Now ack mode can be satisfied.
    leader
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:01:00', 'MSFT', 2.0)")
        .expect("acked insert");
    assert_eq!(count(&leader, "trades"), 2);
    assert!(replica_state.wait_for_seq(leader_state.applied_seq(), Duration::from_secs(15)));
    assert_eq!(count(&replica, "trades"), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn divergence_resnapshots_and_preserves_old() {
    let mut pair = start_pair(1 << 20).await;
    seed_leader(&pair.leader, 3);
    let seq = pair.leader_state.applied_seq();
    assert!(pair
        .replica_state
        .wait_for_seq(seq, Duration::from_secs(15)));
    // Stop following, then plant a divergent record in the replica WAL at
    // the next seq (different term) without applying it.
    if let Some(h) = pair.replica_node.take() {
        h.shutdown();
    }
    {
        let wal = pair.replica_state.wal().expect("replica wal");
        let next = wal.next_seq();
        wal.append_at(&LogRecord::new(next, 99, RecordKind::Noop))
            .expect("plant divergent");
    }
    pair.leader
        .execute("INSERT INTO trades VALUES ('2026-12-11 13:00:00', 'S9', 9.0)")
        .expect("leader insert after divergence");
    let leader_seq = pair.leader_state.applied_seq();
    // Restart following: append_at term mismatch must trigger snapshot
    // re-bootstrap, preserving the diverged root aside.
    let laddr = pair.leader_node.repl_addr().expect("addr").to_string();
    let _replica_node2 = start_node(
        Arc::clone(&pair.replica),
        Arc::clone(&pair.replica_state),
        NodeConfig {
            secret: Some(pair.secret.clone()),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: Some(laddr),
        },
    )
    .await
    .expect("replica node2");
    assert!(
        pair.replica_state
            .wait_for_seq(leader_seq, Duration::from_secs(25)),
        "diverged replica did not re-converge: {:?}",
        pair.replica_state.status_rows()
    );
    assert_eq!(
        count(&pair.replica, "trades"),
        count(&pair.leader, "trades")
    );
    // Diverged data preserved as a sibling directory next to the root
    // (i.e. in the root's parent, named `<root-name>.diverged-<ts>`).
    let root_path = pair._rdir.path();
    let parent = root_path.parent().expect("parent");
    let prefix = format!(
        "{}.diverged-",
        root_path.file_name().expect("name").to_string_lossy()
    );
    let has_diverged = std::fs::read_dir(parent)
        .map(|rd| {
            rd.flatten()
                .any(|e| e.file_name().to_string_lossy().starts_with(&prefix))
        })
        .unwrap_or(false);
    assert!(
        has_diverged,
        "expected a {prefix}* sibling under {}",
        parent.display()
    );
    drop(pair);
}

#[tokio::test(flavor = "multi_thread")]
async fn promote_demote_via_admin_and_follower_pause() {
    let pair = start_pair(1 << 20).await;
    seed_leader(&pair.leader, 2);
    let seq = pair.leader_state.applied_seq();
    assert!(pair
        .replica_state
        .wait_for_seq(seq, Duration::from_secs(15)));
    let laddr = pair.leader_node.repl_addr().expect("addr").to_string();
    let secret = Some(pair.secret.clone());
    let before_term = pair.leader_state.term();
    let reply = admin_command(&laddr, &secret, "admin", "promote", "")
        .await
        .expect("promote");
    assert!(reply.contains("promoted"), "{reply}");
    assert!(pair.leader_state.term() > before_term);
    let reply = admin_command(&laddr, &secret, "admin", "demote", "")
        .await
        .expect("demote");
    assert_eq!(reply, "demoted");
    assert_eq!(pair.leader_state.role(), Role::Replica);
    // Writes now rejected on the demoted node.
    assert!(matches!(
        pair.leader
            .execute("INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'S1', 1.0)"),
        Err(Error::ReadOnlyReplica(_))
    ));
    let reply = admin_command(&laddr, &secret, "admin", "promote", "")
        .await
        .expect("re-promote");
    assert!(reply.contains("promoted"), "{reply}");
    pair.leader
        .execute("INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'S1', 1.0)")
        .expect("insert after re-promote");
    drop(pair);
}

#[tokio::test(flavor = "multi_thread")]
async fn consistent_reads_during_apply() {
    let pair = start_pair(1 << 20).await;
    seed_leader(&pair.leader, 2);
    let seq = pair.leader_state.applied_seq();
    assert!(pair
        .replica_state
        .wait_for_seq(seq, Duration::from_secs(15)));
    let leader = Arc::clone(&pair.leader);
    let writer = tokio::task::spawn_blocking(move || {
        for i in 0..20 {
            leader
                .execute(&format!(
                    "INSERT INTO trades VALUES ('2026-12-11 15:{:02}:00', 'S{}', {})",
                    i,
                    i % 3,
                    i as f64
                ))
                .expect("writer insert");
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    let mut last_count = 2i64;
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let c = count(&pair.replica, "trades");
        assert!(c >= last_count, "count went backwards {last_count} -> {c}");
        last_count = c;
        if c >= 22 || std::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    writer.await.expect("writer task");
    assert_eq!(last_count, 22);
    assert!(wait_count(
        &pair.replica,
        "trades",
        22,
        Duration::from_secs(5)
    ));
    drop(pair);
}

#[tokio::test(flavor = "multi_thread")]
async fn pg_replica_write_returns_25006() {
    let rdir = tempfile::tempdir().expect("rdir");
    let (replica, replica_state) = repl_engine(
        rdir.path(),
        Role::Replica,
        "replica",
        1 << 20,
        AckMode::Local,
    );
    replica_state
        .set_leader_addr(Some("127.0.0.1:5999".to_string()))
        .expect("leader");
    // Seed a table through log apply so INSERT has a target.
    replica
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: vec![
                    esuyo_tsdb::ColumnDef::new("ts", esuyo_tsdb::ColumnType::Timestamp).expect("c"),
                    esuyo_tsdb::ColumnDef::new("px", esuyo_tsdb::ColumnType::Float).expect("c"),
                ],
                cluster_by: None,
                primary_key: Vec::new(),
            },
        ))
        .expect("apply create");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        max_connections: 10,
        idle_timeout_secs: 0,
        statement_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        log_queries: false,
        replication: Some(Arc::clone(&replica_state)),
        copy_chunk_rows: 100_000,
        result_memory_limit_bytes: 0,
        ..Default::default()
    };
    let server = start(replica, cfg).await.expect("pg start");
    let addr = server.local_addr();
    let (client, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=esuyo dbname=esuyo",
            addr.port()
        ),
        tokio_postgres::NoTls,
    )
    .await
    .expect("pg connect");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    // SHOW esuyo_* works on the replica.
    let rows = client
        .query("SHOW esuyo_role", &[])
        .await
        .expect("show role");
    assert_eq!(rows[0].get::<_, String>(0), "replica");
    // Write is rejected with SQLSTATE 25006.
    let err = client
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 1.0)",
            &[],
        )
        .await
        .expect_err("replica write must fail");
    let code = err.code().map(|c| c.code().to_string()).unwrap_or_default();
    assert_eq!(code, "25006", "error={err}");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn seal_replicates_byte_identical() {
    // Phase 7a: `SEAL TABLE` is a replicated SM command; leader and
    // replica must converge to byte-identical clustered column files.
    let pair = start_pair(1 << 20).await;
    pair.leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create clustered");
    pair.leader
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:03', 'BBB', 30.0), \
             ('2026-12-11 10:00:01', 'AAA', 10.0), \
             ('2026-12-11 10:00:02', 'AAA', 20.0), \
             ('2026-12-11 10:00:04', 'BBB', 40.0)",
        )
        .expect("insert");
    pair.leader.execute("SEAL TABLE trades").expect("seal");
    let seq = pair.leader_state.applied_seq();
    assert!(
        pair.replica_state
            .wait_for_seq(seq, Duration::from_secs(20)),
        "replica did not apply seal seq {seq}"
    );
    // Applying the seal record only schedules the rewrite (see
    // docs/BG_SEAL.md): wait for the replica to publish it.
    esuyo_tsdb::bg_seal::wait_all_settled(pair._rdir.path());
    assert_eq!(count(&pair.replica, "trades"), 4);
    // Seal apply schedules the background build and `applied_seq`
    // advances at schedule time; the leader's explicit SEAL waited
    // for its publish, but the replica's publish is still in flight.
    // Join it before reading CURRENT.
    assert!(
        esuyo_tsdb::bg_seal::wait_for_seal(
            &pair._rdir.path().join("2026.12.11").join("trades"),
            esuyo_tsdb::Date::new(2026, 12, 11).expect("date"),
            Duration::from_secs(10),
        ),
        "replica seal never published"
    );
    // Byte-identical clustered files on both roots.
    let read_gen_files = |root: &std::path::Path| -> Vec<u8> {
        let part_root = root.join("2026.12.11").join("trades");
        let current = std::fs::read_to_string(part_root.join("CURRENT")).expect("CURRENT marker");
        let gen = current.trim();
        let mut bytes = Vec::new();
        for f in ["ts", "sym", "px", "sym.parted"] {
            bytes.extend_from_slice(
                &std::fs::read(part_root.join(gen).join(f))
                    .unwrap_or_else(|e| panic!("read {f}: {e}")),
            );
        }
        bytes
    };
    let leader_bytes = read_gen_files(pair._ldir.path());
    let replica_bytes = read_gen_files(pair._rdir.path());
    assert_eq!(leader_bytes, replica_bytes);
    // Replica serves clustered reads identically.
    assert_eq!(count(&pair.replica, "trades"), 4);
    drop(pair);
}

/// Streamer gate: a leader WAL record that was never applied
/// locally (`seq > applied_seq` — here retained after a failed
/// apply whose rollback also failed, so the leader is poisoned)
/// must never be shipped to a replica. Without the gate the
/// streamer would ship on WAL-append alone and the replica would
/// advance past the failed statement (the original divergence:
/// rows applied on some nodes, reported failed on the leader).
#[tokio::test(flavor = "multi_thread")]
async fn streamer_never_ships_unapplied_poisoned_record() {
    let pair = start_pair(1 << 20).await;
    seed_leader(&pair.leader, 3);
    let seq = pair.leader_state.applied_seq();
    assert!(
        pair.replica_state
            .wait_for_seq(seq, Duration::from_secs(15)),
        "replica did not catch up to {seq}: {:?}",
        pair.replica_state.status_rows()
    );
    assert_eq!(count(&pair.replica, "trades"), 3);
    let replica_wal_last = pair.replica_state.wal().expect("wal").last_seq();
    let replica_applied = pair.replica_state.applied_seq();
    // Fail the next leader statement mid-apply and fail its
    // rollback truncate too: OutcomeUnknown, poisoned, record
    // retained in the leader WAL above applied_seq.
    set_column_write_fault(4);
    set_partition_truncate_fault();
    let err = pair
        .leader
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 12:00:00', 'MSFT', 2.0), \
             ('2026-12-12 12:00:00', 'NVDA', 3.0)",
        )
        .expect_err("poisoning statement must fail");
    assert!(
        matches!(err, Error::OutcomeUnknown(_)),
        "expected OutcomeUnknown, got {err:?}"
    );
    assert!(
        pair.leader_state.apply_poison().is_some(),
        "leader must be apply-poisoned"
    );
    let leader_wal_last = pair.leader_state.wal().expect("wal").last_seq();
    assert!(
        pair.leader_state.applied_seq() < leader_wal_last,
        "failed record seq {} must sit above applied_seq {}",
        leader_wal_last,
        pair.leader_state.applied_seq()
    );
    // Give the streamer ample opportunity (it wakes on WAL append):
    // the replica must never advance, in WAL or applied rows.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        pair.replica_state.wal().expect("wal").last_seq(),
        replica_wal_last,
        "unapplied record must never ship to the replica"
    );
    assert_eq!(pair.replica_state.applied_seq(), replica_applied);
    assert_eq!(count(&pair.replica, "trades"), 3);
    drop(pair);
}

// ---------------------------------------------------------------------
// A1 (atomic COPY design §10): a single-statement multi-partition
// INSERT must never be partially visible on the replica while its
// Batch applies there. Each round is one statement of
// DATES*PER_DATE rows tagged with the round number in `qty`; a
// replica reader counting that round must see only 0 or the full
// round size.
// ---------------------------------------------------------------------

fn vis_insert_sql(round: i64, dates: usize, per_date: usize) -> String {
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

fn vis_count_qty(engine: &Engine, round: i64) -> Result<i64, Error> {
    match engine.execute(&format!("SELECT COUNT(*) FROM vis WHERE qty = {round}"))? {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Ok(*n),
            other => panic!("unexpected count row {other:?}"),
        },
        other => panic!("unexpected result {other:?}"),
    }
}

fn vis_count_all(engine: &Engine) -> Result<i64, Error> {
    match engine.execute("SELECT COUNT(*) FROM vis")? {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Ok(*n),
            other => panic!("unexpected count row {other:?}"),
        },
        other => panic!("unexpected result {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn insert_statement_never_partially_visible_on_replica() {
    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
    use std::sync::Mutex as StdMutex;
    const DATES: usize = 6;
    const PER_DATE: usize = 3000;
    const ROUNDS: i64 = 10;
    let pair = start_pair(1 << 20).await;
    pair.leader
        .execute("CREATE TABLE vis (ts TIMESTAMP, qty LONG)")
        .expect("create");
    pair.leader
        .execute(&vis_insert_sql(0, DATES, PER_DATE))
        .expect("warmup insert");
    let seq = pair.leader_state.applied_seq();
    assert!(
        pair.replica_state
            .wait_for_seq(seq, Duration::from_secs(20)),
        "replica did not catch up to warmup seq {seq}"
    );

    let done = Arc::new(AtomicBool::new(false));
    let current = Arc::new(AtomicI64::new(0));
    let failure: Arc<StdMutex<Option<String>>> = Arc::new(StdMutex::new(None));
    let full = (DATES * PER_DATE) as i64;
    let mut readers = Vec::new();
    for _ in 0..3 {
        let replica = Arc::clone(&pair.replica);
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
                match vis_count_all(&replica) {
                    Ok(n) if n % full == 0 => {}
                    Ok(n) => {
                        let mut slot = failure.lock().expect("failure lock");
                        if slot.is_none() {
                            *slot = Some(format!(
                                "replica saw partial statement: round {round} total {n}, \
                                 expected a multiple of {full}"
                            ));
                        }
                        return;
                    }
                    Err(e) => {
                        let mut slot = failure.lock().expect("failure lock");
                        if slot.is_none() {
                            *slot = Some(format!(
                                "replica query failed during concurrent insert (round {round}): {e:?}"
                            ));
                        }
                        return;
                    }
                }
            }
        }));
    }

    let leader = Arc::clone(&pair.leader);
    let writer_current = Arc::clone(&current);
    let writer = tokio::task::spawn_blocking(move || {
        for round in 1..=ROUNDS {
            writer_current.store(round, Ordering::SeqCst);
            leader
                .execute(&vis_insert_sql(round, DATES, PER_DATE))
                .unwrap_or_else(|e| panic!("round {round} insert: {e:?}"));
        }
    });
    writer.await.expect("writer task");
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
    let total = (ROUNDS + 1) * full;
    assert!(wait_count(
        &pair.replica,
        "vis",
        total,
        Duration::from_secs(20)
    ));
    assert_eq!(
        vis_count_qty(&pair.replica, ROUNDS).expect("final round count"),
        full
    );
    drop(pair);
}

/// Poll until `sql` on `engine` yields exactly `want` (or the
/// deadline passes). Used for UDF propagation assertions where
/// the replica applies kinds 29/30 asynchronously.
fn wait_query_value(engine: &Engine, sql: &str, want: &[Vec<Value>], timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if let Ok(QueryResult::Rows(rs)) = engine.execute(sql) {
            if rs.rows() == want {
                return true;
            }
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// Poll until `sql` on `engine` errors (function dropped).
fn wait_query_error(engine: &Engine, sql: &str, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if engine.execute(sql).is_err() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// SQL user-defined functions replicate as WAL kinds 29/30:
/// CREATE, OR REPLACE (body change), table-function CREATE and
/// DROP all reach the replica (review F1 round-trip path).
#[tokio::test(flavor = "multi_thread")]
async fn udf_create_replace_drop_replicates() {
    let pair = start_pair(1 << 20).await;
    pair.leader
        .execute("CREATE FUNCTION repl_dbl(x BIGINT) RETURNS BIGINT AS $$ SELECT x * 2 $$")
        .expect("create scalar udf on leader");
    assert!(
        wait_query_value(
            &pair.replica,
            "SELECT repl_dbl(21)",
            &[vec![Value::Long(42)]],
            Duration::from_secs(20),
        ),
        "replica did not gain repl_dbl"
    );
    pair.leader
        .execute(
            "CREATE OR REPLACE FUNCTION repl_dbl(x BIGINT) RETURNS BIGINT AS $$ SELECT x * 3 $$",
        )
        .expect("replace scalar udf on leader");
    assert!(
        wait_query_value(
            &pair.replica,
            "SELECT repl_dbl(21)",
            &[vec![Value::Long(63)]],
            Duration::from_secs(20),
        ),
        "replica did not pick up OR REPLACE body"
    );
    pair.leader
        .execute("CREATE FUNCTION repl_tf() RETURNS TABLE(v BIGINT) AS $$ SELECT 9 $$")
        .expect("create table udf on leader");
    assert!(
        wait_query_value(
            &pair.replica,
            "SELECT * FROM repl_tf()",
            &[vec![Value::Long(9)]],
            Duration::from_secs(20),
        ),
        "replica did not gain repl_tf"
    );
    pair.leader
        .execute("DROP FUNCTION repl_dbl(BIGINT)")
        .expect("drop scalar udf on leader");
    assert!(
        wait_query_error(
            &pair.replica,
            "SELECT repl_dbl(21)",
            Duration::from_secs(20)
        ),
        "replica still has repl_dbl after DROP"
    );
    pair.leader
        .execute("DROP FUNCTION repl_tf()")
        .expect("drop table udf on leader");
    assert!(
        wait_query_error(
            &pair.replica,
            "SELECT * FROM repl_tf()",
            Duration::from_secs(20)
        ),
        "replica still has repl_tf after DROP"
    );
    drop(pair);
}
