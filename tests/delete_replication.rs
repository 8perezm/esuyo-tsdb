//! DELETE over manual WAL replication (design §8, task 6). The leader
//! logs a single `DeleteCommit`; the follower applies the same record and
//! must end with byte-identical query results — across restart and after
//! catching up from behind. Raft is deliberately out of scope (task 7).

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::net::{admin_command, start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    repl_engine_with_segments(root, role, node, 0)
}

fn repl_engine_with_segments(
    root: &std::path::Path,
    role: Role,
    node: &str,
    wal_segment_bytes: u64,
) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ack_mode: esuyo_tsdb::AckMode::Local,
        wal_segment_bytes,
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
            secret: Some(secret.to_vec()),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: follow,
        },
    )
    .await
    .expect("node")
}

/// Deterministic rendering of every query we compare across nodes.
fn snapshot(engine: &Engine) -> Vec<String> {
    const QUERIES: &[&str] = &[
        "SELECT * FROM trades",
        "SELECT COUNT(*) FROM trades",
        "SELECT sym, COUNT(*), SUM(px) FROM trades GROUP BY sym",
        "SELECT px FROM trades WHERE sym = 'S2' ORDER BY px",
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

fn count(engine: &Engine) -> i64 {
    match engine
        .execute("SELECT COUNT(*) FROM trades")
        .expect("count")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

fn delete(engine: &Engine, sql: &str) -> u64 {
    match engine.execute(sql).expect("delete") {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            rows_affected
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn follower_matches_after_delete_restart_and_catchup() {
    let secret = b"delete-repl-secret".to_vec();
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

    // Follower joins and catches up to the seeded state.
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
    assert_eq!(count(&leader), 24);

    // DELETE on the leader; the follower bitmap-applies it via the WAL.
    let n = delete(&leader, "DELETE FROM trades WHERE sym = 'S2'");
    assert_eq!(n, 6);
    let after_delete = lstate.applied_seq();
    wait_seq(&fstate, after_delete, "follower (delete)");
    assert_eq!(count(&leader), 18);
    assert_eq!(count(&follower), 18);
    assert_eq!(snapshot(&leader), snapshot(&follower));

    // Restart the follower from its own data directory: WAL replay must
    // reproduce the delete with no help from the leader.
    fnode.shutdown();
    drop(follower);
    drop(fstate);
    let (follower2, fstate2) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert!(fstate2.set_leader_addr(Some(laddr.clone())).is_ok());
    assert_eq!(count(&follower2), 18, "follower restart resurrected rows");
    let fnode2 = serve(
        Arc::clone(&follower2),
        Arc::clone(&fstate2),
        &secret,
        Some(laddr.clone()),
    )
    .await;

    // Catch up from behind: stop the follower, write more rows and
    // another DELETE on the leader, then let it reconnect. Its live set
    // must converge to the leader's.
    fnode2.shutdown();
    drop(follower2);
    drop(fstate2);
    leader
        .execute("INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'S2', 999.0)")
        .expect("insert during follower downtime");
    let n2 = delete(&leader, "DELETE FROM trades WHERE px > 110.0");
    assert!(n2 > 0);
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
    assert_eq!(count(&leader), count(&follower3));

    leader_node.shutdown();
}

/// A DELETE followed by a seal filters the same rows on both nodes.
#[tokio::test(flavor = "multi_thread")]
async fn whole_delete_then_seal_converges() {
    let secret = b"delete-repl-secret-2".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    for i in 0..12 {
        leader
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:00', 'S{}', {})",
                i,
                i % 3,
                100.0 + i as f64
            ))
            .expect("insert");
    }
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
    let seq = lstate.applied_seq();
    wait_seq(&fstate, seq, "follower (seed)");

    delete(&leader, "DELETE FROM trades WHERE sym = 'S1'");
    leader
        .execute("SEAL TABLE trades FOR DATE '2026-12-11'")
        .expect("seal");
    let seq = lstate.applied_seq();
    wait_seq(&fstate, seq, "follower (delete+seal)");
    assert_eq!(snapshot(&leader), snapshot(&follower));
    assert_eq!(count(&leader), count(&follower));

    leader_node.shutdown();
}

/// DELETE on a CLUSTER BY table is no longer refused while replicas are
/// served: a diverged replica fences to a snapshot instead of applying
/// positions from a layout that is not its own.
#[tokio::test(flavor = "multi_thread")]
async fn delete_on_clustered_table_works_while_serving_replicas() {
    let dir = tempfile::tempdir().expect("dir");
    let (leader, state) = repl_engine(dir.path(), Role::Leader, "leader");
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    leader
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'S1', 1.0)")
        .expect("insert");
    assert_eq!(delete(&leader, "DELETE FROM trades WHERE px < 0.0"), 0);
    let node = serve(Arc::clone(&leader), state, b"delete-repl-secret-3", None).await;
    assert_eq!(delete(&leader, "DELETE FROM trades WHERE sym = 'S1'"), 1);
    assert_eq!(count(&leader), 0);
    node.shutdown();
}

/// The live-generation storage directory has a `<col>.parted` file once
/// auto-seal has permuted a clustered partition.
fn is_sealed(root: &std::path::Path, date: &str) -> bool {
    let part_root = root.join(date).join("trades");
    let storage = std::fs::read_to_string(part_root.join("CURRENT"))
        .map(|s| part_root.join(s.trim()))
        .unwrap_or_else(|_| part_root.clone());
    storage.join("sym.parted").exists()
}

/// Reproduce the load-bearing divergence (design §1.7): a replica that
/// bootstrapped from a snapshot has an empty writer cache, so its next
/// append to an already-seen date auto-seals an older day that the leader
/// (whose writer cache still holds that date) leaves unsealed. DELETE
/// ships leader-computed row positions; the replica must not apply them
/// to its different layout. It must fence, resync from a snapshot, keep
/// replicating and be able to restart.
#[tokio::test(flavor = "multi_thread")]
async fn clustered_layout_divergence_fences_resyncs_and_restarts() {
    let secret = b"delete-repl-secret-divergence".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    // One record per WAL segment so `compact` advances first_seq and
    // the joining replica really bootstraps from a snapshot.
    let (leader, lstate) = repl_engine_with_segments(ldir.path(), Role::Leader, "leader", 1);
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    // Newer date FIRST: the older day is written late and stays unsealed.
    for i in 0..8 {
        leader
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-12 10:{:02}:00', 'S{}', {})",
                i,
                i % 2,
                100.0 + i as f64
            ))
            .expect("insert newer day");
    }
    for i in 0..8 {
        leader
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:00', 'S{}', {})",
                i,
                i % 2,
                200.0 + i as f64
            ))
            .expect("insert older day");
    }
    assert!(
        !is_sealed(ldir.path(), "2026.12.11"),
        "older day must start unsealed"
    );

    let leader_node = serve(Arc::clone(&leader), Arc::clone(&lstate), &secret, None).await;
    let laddr = leader_node.repl_addr().unwrap().to_string();
    // Compact the seeded prefix so the joining follower bootstraps from
    // a leader snapshot — and therefore starts with an empty writer cache.
    let compact = admin_command(&laddr, &Some(secret.clone()), "test", "compact", "")
        .await
        .expect("compact");
    assert!(!compact.starts_with("error:"), "compact failed: {compact}");

    let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert!(fstate.set_leader_addr(Some(laddr.clone())).is_ok());
    let fnode = serve(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        &secret,
        Some(laddr.clone()),
    )
    .await;
    let bootstrapped = lstate.applied_seq();
    wait_seq(&fstate, bootstrapped, "follower (snapshot bootstrap)");
    assert_eq!(snapshot(&leader), snapshot(&follower));
    assert!(
        !is_sealed(rdir.path(), "2026.12.11"),
        "snapshot bootstrap must not pre-seal the older day"
    );

    // Append to a date still cached on the leader but absent from the
    // bootstrapped replica's writer cache: the replica's first-for-date
    // auto-seal permutes the older unsealed day, the leader's does not.
    leader
        .execute("INSERT INTO trades VALUES ('2026-12-12 11:00:00', 'S0', 300.0)")
        .expect("date-roll append on leader");
    let after_append = lstate.applied_seq();
    wait_seq(&fstate, after_append, "follower (date-roll append)");
    assert!(
        !is_sealed(ldir.path(), "2026.12.11"),
        "leader must leave the older day unsealed"
    );
    assert!(
        is_sealed(rdir.path(), "2026.12.11"),
        "replica must have auto-sealed the older day: divergence not reproduced"
    );

    // The DELETE ships positions under the leader's (unsealed) layout.
    // The replica must fence instead of touching the wrong rows.
    let n = delete(&leader, "DELETE FROM trades WHERE sym = 'S0'");
    assert!(n > 0, "DELETE should match rows");
    let after_delete = lstate.applied_seq();
    wait_seq(
        &fstate,
        after_delete,
        "follower (divergent DELETE must resync)",
    );
    assert_eq!(snapshot(&leader), snapshot(&follower));
    assert_eq!(count(&leader), count(&follower));

    // The fenced replica must restart from its own directory: replay
    // must not wedge on the record whose layout did not match.
    fnode.shutdown();
    drop(follower);
    drop(fstate);
    let (follower2, fstate2) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert_eq!(
        snapshot(&leader),
        snapshot(&follower2),
        "replica restart after fence"
    );
    let _fnode2 = serve(
        Arc::clone(&follower2),
        Arc::clone(&fstate2),
        &secret,
        Some(laddr.clone()),
    )
    .await;
    wait_seq(&fstate2, after_delete, "follower (resume after restart)");
    assert_eq!(snapshot(&leader), snapshot(&follower2));
    leader_node.shutdown();
}
