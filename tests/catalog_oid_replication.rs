//! Catalog OIDs are identical on leader and follower, and stay
//! identical across a manual failover (leader change): the OID
//! assignment is a pure function of the replicated schema set.
//!
//! Manual WAL replication plumbing mirrors
//! `tests/keyed_replication.rs`.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn text(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

fn repl_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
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

fn oid_dump(engine: &Engine) -> Vec<Vec<Option<String>>> {
    text(
        engine,
        "SELECT relname, oid, relkind FROM pg_class \
         WHERE relnamespace = 2200 ORDER BY relkind, relname",
    )
}

fn constraint_dump(engine: &Engine) -> Vec<Vec<Option<String>>> {
    text(
        engine,
        "SELECT conname, oid FROM pg_constraint ORDER BY conname",
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn catalog_oids_identical_on_leader_follower_and_after_failover() {
    let secret = b"oid-replication-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");

    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    const TABLES: usize = 50;
    for i in 0..TABLES {
        ok(
            &leader,
            &format!(
                "CREATE TABLE oidt{i} (ts TIMESTAMP, a LONG, b LONG, c LONG, \
                 PRIMARY KEY (a), UNIQUE (b))"
            ),
        );
        ok(&leader, &format!("CREATE INDEX oidt{i}_s0 ON oidt{i} (c)"));
        ok(
            &leader,
            &format!("CREATE INDEX oidt{i}_s1 ON oidt{i} (c, a)"),
        );
    }
    for i in 0..5 {
        ok(
            &leader,
            &format!("CREATE VIEW oidv{i} AS SELECT a, b FROM oidt{i}"),
        );
    }
    // The pair whose plain hash candidates collide.
    ok(&leader, "CREATE TABLE rv121_oid (a LONG, b LONG)");
    ok(
        &leader,
        "CREATE UNIQUE INDEX rv121_oid_i_9 ON rv121_oid (a)",
    );
    ok(
        &leader,
        "CREATE UNIQUE INDEX rv121_oid_i_4612 ON rv121_oid (a)",
    );

    let leader_dump = oid_dump(&leader);
    let leader_constraints = constraint_dump(&leader);
    // 50 tables + rv121_oid + 50*2 backing + 50*2 secondary + 2 pair
    // indexes + 5 views.
    assert_eq!(leader_dump.len(), 51 + 200 + 2 + 5, "leader pg_class rows");
    let pair_oids: Vec<&str> = leader_dump
        .iter()
        .filter(|r| {
            r[0].as_deref()
                .is_some_and(|n| n.starts_with("rv121_oid_i_"))
        })
        .map(|r| r[1].as_deref().expect("oid"))
        .collect();
    assert_eq!(pair_oids.len(), 2);
    assert_ne!(
        pair_oids[0], pair_oids[1],
        "colliding pair has distinct oids"
    );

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
    assert!(
        fstate.wait_for_seq(lstate.applied_seq(), Duration::from_secs(30)),
        "follower did not converge: {:?}",
        fstate.status_rows()
    );
    assert_eq!(
        oid_dump(&follower),
        leader_dump,
        "follower pg_class oids match leader"
    );
    assert_eq!(
        constraint_dump(&follower),
        leader_constraints,
        "follower pg_constraint oids match leader"
    );

    // Fail over: the promoted follower keeps the same assignments
    // and the old leader, now its replica, converges to them.
    leader_node.shutdown();
    fnode.shutdown();
    follower.promote().expect("promote follower");
    let fnode2 = serve(Arc::clone(&follower), Arc::clone(&fstate), &secret, None).await;
    let faddr = fnode2.repl_addr().unwrap().to_string();
    leader
        .demote(Some(faddr.clone()))
        .expect("demote old leader");
    let _lnode2 = serve(
        Arc::clone(&leader),
        Arc::clone(&lstate),
        &secret,
        Some(faddr.clone()),
    )
    .await;
    assert!(
        lstate.wait_for_seq(fstate.applied_seq(), Duration::from_secs(30)),
        "old leader did not reconverge: {:?}",
        lstate.status_rows()
    );
    assert_eq!(
        oid_dump(&leader),
        leader_dump,
        "oids stable across leader change"
    );
    assert_eq!(
        constraint_dump(&leader),
        leader_constraints,
        "constraint oids stable across leader change"
    );
}
