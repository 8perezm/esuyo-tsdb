//! `DELETE ... RETURNING` over manual WAL replication: the leader captures
//! rows from its statement snapshot and returns them; the single
//! `DeleteCommit` applies on the follower, which converges to the same
//! live set (the returned rows are exactly the ones the follower removed).

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(role);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
}

async fn serve(engine: Arc<Engine>, state: Arc<ReplState>, follow: Option<String>) -> NodeHandle {
    start_node(
        engine,
        state,
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(b"delete-returning-secret".to_vec()),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: follow,
        },
    )
    .await
    .expect("node")
}

fn count(e: &Engine) -> usize {
    match e.execute("SELECT sym FROM trades").expect("select") {
        QueryResult::Rows(rs) => rs.rows().len(),
        other => panic!("{other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn manual_wal_returning_matches_follower_state() {
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    for i in 0..8 {
        leader
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:00', 'S{}', {})",
                i,
                i % 2,
                100.0 + i as f64
            ))
            .expect("insert");
    }

    let leader_node = serve(Arc::clone(&leader), Arc::clone(&lstate), None).await;
    let laddr = leader_node.repl_addr().unwrap().to_string();
    let (follower, fstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    assert!(fstate.set_leader_addr(Some(laddr.clone())).is_ok());
    let _fnode = serve(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        Some(laddr.clone()),
    )
    .await;
    let seeded = lstate.applied_seq();
    assert!(
        fstate.wait_for_seq(seeded, Duration::from_secs(20)),
        "follower did not seed"
    );
    assert_eq!(count(&leader), 8);
    assert_eq!(count(&follower), 8);

    // RETURNING through the WAL commit path.
    let rs = match leader
        .execute("DELETE FROM trades WHERE sym = 'S1' RETURNING sym, px * 2 AS twice")
        .expect("delete returning")
    {
        QueryResult::Rows(rs) => rs,
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(rs.column_names, vec!["sym", "twice"]);
    assert_eq!(rs.rows().len(), 4, "rows returned = rows deleted");
    let after = lstate.applied_seq();
    assert!(
        fstate.wait_for_seq(after, Duration::from_secs(20)),
        "follower did not apply the delete"
    );
    assert_eq!(count(&leader), 4);
    assert_eq!(count(&follower), 4, "follower live set diverged");

    // A second RETURNING with no matches returns an empty typed result.
    let empty = match leader
        .execute("DELETE FROM trades WHERE px > 1000 RETURNING sym, px * 2 AS twice")
        .expect("delete returning")
    {
        QueryResult::Rows(rs) => rs,
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(empty.column_names, rs.column_names);
    assert!(empty.rows().is_empty());
}
