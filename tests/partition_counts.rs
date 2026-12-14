//! User-facing partition counts must cover only partitions that hold
//! rows. CREATE materialises an empty `1970.01.01` partition so a
//! zero-row table stays discoverable; that placeholder is retained on
//! disk but must not be reported as a partition by `SEAL TABLE`, the
//! offline clustering converter, or the metrics snapshot.

use esuyo_tsdb::cluster::seal_table_dir;
use esuyo_tsdb::ops::count_partitions;
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

fn seed(engine: &Engine) {
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A'), \
                                   ('2026-12-12 10:00:00', 'B')",
        )
        .expect("insert into two dates");
}

#[test]
fn user_facing_partition_counts_exclude_empty_epoch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    {
        // SEAL TABLE reports the number of partitions sealed in the
        // command tag on every path (this engine is replicated; the
        // standalone path agrees — see tests/seal_count.rs).
        let cfg = ReplConfig {
            node_id: "leader".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        };
        let state = ReplState::new(root.clone(), cfg).expect("repl state");
        let _ = state.set_role(Role::Leader);
        let engine = Engine::open_with_options(
            &root,
            EngineOptions {
                replication: Some(state),
                ..Default::default()
            },
        )
        .expect("engine");
        seed(&engine);
        match engine.execute("SEAL TABLE t").expect("seal") {
            QueryResult::Command { tag, rows_affected } => {
                assert_eq!(tag, "SEAL TABLE");
                assert_eq!(rows_affected, 2, "epoch partition was counted");
            }
            other => panic!("expected SEAL TABLE command, got {other:?}"),
        }
    }

    // The epoch partition was not removed, and all on-disk counts see
    // the same two data partitions.
    assert!(root.join("1970.01.01/t/.schema").is_file());
    let (tables, partitions, _) = count_partitions(&root);
    assert_eq!(tables, 1);
    assert_eq!(partitions, 2);
    // The empty epoch partition must not inflate the sealed count
    // either, even if it carries a .closed marker (a clustered
    // generation-flip seal does not write one, so add it explicitly).
    std::fs::write(root.join("1970.01.01/t/.closed"), b"").expect("marker");
    let (_, _, sealed) = count_partitions(&root);
    assert_eq!(sealed, 0);
    let outcomes = seal_table_dir(&root, "t", "sym").expect("offline cluster");
    assert_eq!(outcomes.len(), 2);
}
