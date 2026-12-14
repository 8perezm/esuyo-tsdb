//! UPDATE over manual WAL replication (UPDATE design §7): the leader logs
//! a single `UpdateCommit` (kind 22); the follower applies it (interning
//! new symbols locally) and converges byte-identically — across restart
//! and after catching up from behind.

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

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

    // Restart the follower from its own tree: WAL replay reproduces the
    // overlay with no help from the leader.
    fnode.shutdown();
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
