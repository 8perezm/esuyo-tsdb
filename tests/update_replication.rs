//! UPDATE over manual WAL replication (UPDATE design §7): the leader logs
//! a single `UpdateCommit` (kind 22); the follower applies it (interning
//! new symbols locally) and converges byte-identically — across restart
//! and after catching up from behind.

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Date, Engine, EngineOptions, QueryResult, RecordKind, ReplConfig, ReplState};

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ack_mode: esuyo_tsdb::AckMode::Local,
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

fn snapshot(engine: &Engine) -> Vec<String> {
    const QUERIES: &[&str] = &[
        "SELECT * FROM trades ORDER BY ts, sym, px",
        "SELECT COUNT(*) FROM trades",
        "SELECT sym, COUNT(*), SUM(px) FROM trades GROUP BY sym ORDER BY sym",
        "SELECT px FROM trades WHERE sym = 'Z9' ORDER BY px",
    ];
    QUERIES
        .iter()
        .map(|q| match engine.execute(q) {
            Ok(QueryResult::Rows(rs)) => format!("{q}: {:?}", rs.to_text_rows()),
            Ok(other) => format!("{q}: {other:?}"),
            Err(e) => format!("{q}: error {e}"),
        })
        .collect()
}

fn wait_seq(state: &ReplState, seq: u64, what: &str) {
    assert!(
        state.wait_for_seq(seq, Duration::from_secs(20)),
        "{what} did not reach seq {seq}: {:?}",
        state.status_rows()
    );
}

fn update(engine: &Engine, sql: &str) -> u64 {
    match engine.execute(sql).expect("update") {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "UPDATE");
            rows_affected
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn follower_matches_after_update_restart_and_catchup() {
    let secret = b"update-repl-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    for i in 0..24 {
        leader
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:00', 'S{}', {})",
                i % 60,
                i % 4,
                100.0 + i as f64
            ))
            .expect("insert");
    }
    let leader_node = serve(Arc::clone(&leader), Arc::clone(&lstate), &secret, None).await;
    let laddr = leader_node.repl_addr().unwrap().to_string();

    let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert!(fstate.set_leader_addr(Some(laddr.clone())).is_ok());
    let fnode = serve(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        &secret,
        Some(laddr.clone()),
    )
    .await;
    let seeded = lstate.applied_seq();
    wait_seq(&fstate, seeded, "follower (seed)");
    assert_eq!(snapshot(&leader), snapshot(&follower));

    // Symbol retarget (new dictionary entry on the follower) + price bump.
    let n = update(
        &leader,
        "UPDATE trades SET sym = 'Z9', px = px + 1 WHERE sym = 'S2'",
    );
    assert_eq!(n, 6);
    let after = lstate.applied_seq();
    wait_seq(&fstate, after, "follower (update)");
    assert_eq!(snapshot(&leader), snapshot(&follower));
    // Durability ordering (failure seen on a slow host): the follower
    // interned 'Z9' while applying, and the patch files reference its
    // code. The dictionary line must already be in the `sym` FILE
    // before the apply publishes — checked here while the follower
    // engine is still alive, so a buffered-but-unflushed entry fails
    // deterministically instead of depending on shutdown/drop timing.
    let sym_file =
        esuyo_tsdb::SymbolDictionary::open_read_only(rdir.path()).expect("follower sym file");
    assert!(
        sym_file.symbols().iter().any(|l| l == "Z9"),
        "follower dictionary file lacks Z9 after apply (unflushed intern): {:?}",
        sym_file.symbols()
    );

    // Restart the follower from its own tree: WAL replay reproduces the
    // overlay with no help from the leader.
    fnode.shutdown();
    follower.abandon_replication();
    drop(follower);
    drop(fstate);
    let (follower2, fstate2) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert!(fstate2.set_leader_addr(Some(laddr.clone())).is_ok());
    assert_eq!(
        snapshot(&leader),
        snapshot(&follower2),
        "restart lost the update"
    );
    let fnode2 = serve(
        Arc::clone(&follower2),
        Arc::clone(&fstate2),
        &secret,
        Some(laddr.clone()),
    )
    .await;

    // Catch up from behind: follower down while the leader inserts and
    // updates again; on reconnect it must converge exactly.
    fnode2.shutdown();
    follower2.abandon_replication();
    drop(follower2);
    drop(fstate2);
    leader
        .execute("INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'S2', 999.0)")
        .expect("insert during follower downtime");
    assert_eq!(
        update(&leader, "UPDATE trades SET px = 0 WHERE px > 110.0"),
        15
    );
    let behind = lstate.applied_seq();

    let (follower3, fstate3) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert!(fstate3.set_leader_addr(Some(laddr.clone())).is_ok());
    let _fnode3 = serve(
        Arc::clone(&follower3),
        Arc::clone(&fstate3),
        &secret,
        Some(laddr),
    )
    .await;
    wait_seq(&fstate3, behind, "follower (catch up from behind)");
    assert_eq!(snapshot(&leader), snapshot(&follower3));

    leader_node.shutdown();
}

fn live_gen(root: &std::path::Path, table: &str) -> std::path::PathBuf {
    let part = root.join("2026.12.11").join(table);
    match std::fs::read_to_string(part.join("CURRENT")) {
        Ok(current) => part.join(current.trim()),
        Err(_) => part,
    }
}

fn layout_codec_crc(root: &std::path::Path, table: &str) -> Option<u32> {
    let text = std::fs::read_to_string(root.join("2026.12.11").join(table).join(".layout")).ok()?;
    let mut it = text.split_whitespace();
    if it.next()? != "v2" {
        return None;
    }
    let _epoch = it.next()?;
    let _body = it.next()?;
    let _parted = it.next()?;
    let _body_crc = it.next()?;
    u32::from_str_radix(it.next()?, 16).ok()
}

/// UPDATE + DELETE, then VACUUM (kind 21), then a second UPDATE and
/// COMPRESS (kind 20): replaying the leader WAL onto a fresh replica
/// must converge byte-identically at every stage — the follower's
/// vacuum/compress builds bake the replicated overlays and produce
/// the leader's predicted descriptors, never drop them.
#[test]
fn update_vacuum_then_compress_replay_converges() {
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    for i in 0..200 {
        leader
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:{:02}', 'S{}', {})",
                (i / 60) % 60,
                i % 60,
                i % 4,
                i
            ))
            .expect("insert");
    }
    assert_eq!(
        update(&leader, "UPDATE trades SET px = px + 1000 WHERE px >= 190"),
        10
    );
    leader
        .execute("DELETE FROM trades WHERE px < 50")
        .expect("delete");
    leader
        .execute("VACUUM TABLE trades FOR DATE '2026-12-11'")
        .expect("vacuum");
    let after_vacuum = snapshot(&leader);

    // Second overlay on the vacuumed generation, then close + compress
    // (compress bakes this overlay on leader and follower alike).
    assert_eq!(
        update(
            &leader,
            "UPDATE trades SET sym = 'Z9', px = px + 5 WHERE px < 60"
        ),
        10
    );
    leader
        .close_partition("trades", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    leader
        .execute("COMPRESS TABLE trades FOR DATE '2026-12-11'")
        .expect("compress");
    let expected = snapshot(&leader);
    assert_ne!(expected, after_vacuum, "second update must be visible");
    let leader_crc = layout_codec_crc(ldir.path(), "trades").expect("leader v2 layout");

    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 10_000).expect("read leader wal");
    for kind_name in ["UpdateCommit", "VacuumPartition", "CompressPartition"] {
        assert!(
            records.iter().any(|r| match &r.kind {
                RecordKind::UpdateCommit { .. } => kind_name == "UpdateCommit",
                RecordKind::VacuumPartition { .. } => kind_name == "VacuumPartition",
                RecordKind::CompressPartition { .. } => kind_name == "CompressPartition",
                _ => false,
            }),
            "leader WAL must carry a {kind_name} record"
        );
    }

    let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    let part = rdir.path().join("2026.12.11").join("trades");
    for rec in &records {
        replica.apply_log_record(rec).expect("replica replay");
        if matches!(rec.kind, RecordKind::VacuumPartition { .. }) {
            // Follower vacuum is background: wait for the publish
            // (both pointers GC'd), then replay the record idempotently.
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            while part.join(".deleted").exists() || part.join(".updated").exists() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "replica vacuum did not publish in time"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
            replica
                .apply_log_record(rec)
                .expect("idempotent vacuum replay");
        }
        if matches!(rec.kind, RecordKind::CompressPartition { .. }) {
            replica
                .apply_log_record(rec)
                .expect("idempotent compress replay");
        }
    }

    // Replica converged: baked generation, GC'd overlay, same image,
    // same codec_crc, byte-identical live-generation files.
    assert!(!part.join(".updated").exists(), "replica overlay GC'd");
    assert_eq!(snapshot(&replica), expected);
    assert_eq!(
        layout_codec_crc(rdir.path(), "trades"),
        Some(leader_crc),
        "follower codec_crc must converge to the leader's"
    );
    let lgen = live_gen(ldir.path(), "trades");
    let rgen = live_gen(rdir.path(), "trades");
    for entry in std::fs::read_dir(&lgen).expect("leader gen").flatten() {
        let name = entry.file_name();
        assert_eq!(
            std::fs::read(entry.path()).expect("leader file"),
            std::fs::read(rgen.join(&name))
                .unwrap_or_else(|e| panic!("replica missing {}: {e}", name.to_string_lossy())),
            "generation file {} must converge byte-identically",
            name.to_string_lossy()
        );
    }

    // Restart the replica from its own tree: baked image persists.
    replica.abandon_replication();
    drop(replica);
    let (replica2, _rstate2) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert_eq!(snapshot(&replica2), expected, "restart lost baked values");
}

/// VACUUM after an UPDATE of the cluster column publishes a generation
/// without the sorted-symbol index. The follower must predict the same
/// layout, or it fences every such vacuum and asks for a snapshot.
#[test]
fn vacuum_after_cluster_column_update_converges_on_the_follower() {
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader-cluster-patch");
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    leader
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 1.0), \
             ('2026-12-11 10:00:01', 'MSFT', 2.0), \
             ('2026-12-11 10:00:02', 'AAPL', 3.0)",
        )
        .expect("insert");
    leader
        .execute("SEAL TABLE trades FOR DATE '2026-12-11'")
        .expect("seal");
    assert_eq!(
        update(&leader, "UPDATE trades SET sym = 'ZZ' WHERE sym = 'AAPL'"),
        2
    );
    leader
        .execute("VACUUM TABLE trades FOR DATE '2026-12-11'")
        .expect("vacuum");
    let expected = snapshot(&leader);

    let records = lstate
        .wal()
        .expect("leader wal")
        .read_from(0, 10_000)
        .expect("read leader wal");
    let (replica, rstate) = repl_engine(rdir.path(), Role::Replica, "replica-cluster-patch");
    let part = rdir.path().join("2026.12.11").join("trades");
    for rec in &records {
        replica.apply_log_record(rec).expect("replica replay");
        if matches!(rec.kind, RecordKind::VacuumPartition { .. }) {
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            while part.join(".updated").exists() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "replica vacuum did not publish (fenced: {})",
                    rstate.needs_snapshot()
                );
                std::thread::sleep(Duration::from_millis(10));
            }
            replica
                .apply_log_record(rec)
                .expect("idempotent vacuum replay");
        }
    }
    assert!(!rstate.needs_snapshot(), "follower fenced the vacuum");
    assert_eq!(snapshot(&replica), expected);
}
