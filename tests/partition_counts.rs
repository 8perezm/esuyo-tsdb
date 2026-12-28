//! User-facing partition counts must cover only partitions that hold
//! rows. CREATE materialises an empty `1970.01.01` partition so a
//! zero-row table stays discoverable; that placeholder is retained on
//! disk but must not be reported as a partition by `SEAL TABLE`, the
//! offline clustering converter, or the metrics snapshot.

use esuyo_tsdb::cluster::seal_table_dir;
use esuyo_tsdb::ops::{count_partitions, drop_trash_stats, engine_snapshot, render_prometheus};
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

fn copy_tree(src: &std::path::Path, dst: &std::path::Path) {
    std::fs::create_dir_all(dst).expect("mkdir");
    for entry in std::fs::read_dir(src).expect("read_dir") {
        let entry = entry.expect("entry");
        let path = entry.path();
        let target = dst.join(entry.file_name());
        if path.is_dir() {
            copy_tree(&path, &target);
        } else {
            std::fs::copy(&path, &target).expect("copy file");
        }
    }
}

fn tree_bytes(dir: &std::path::Path) -> u64 {
    let mut total = 0u64;
    for entry in std::fs::read_dir(dir).expect("read_dir") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            total += tree_bytes(&path);
        } else {
            total += std::fs::metadata(&path).expect("metadata").len();
        }
    }
    total
}

/// #248: a deferred-delete generation under a `.drop-trash-*` name
/// must not inflate the user-facing table/partition counts, and its
/// bytes/directories are accounted in the metrics snapshot instead.
#[test]
fn drop_trash_excluded_from_counts_and_reported_in_metrics() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    let engine = Engine::open(&root).expect("engine");
    seed(&engine);

    // Simulate a DROP whose physical deletion was deferred: a full
    // copy of a live partition under a trash name in the same date dir.
    let trash = root.join("2026.12.11/.drop-trash-74657374-999-0");
    copy_tree(&root.join("2026.12.11/t"), &trash);
    let expected_bytes = tree_bytes(&trash);
    assert!(expected_bytes > 0, "trash fixture must hold bytes");

    let (tables, partitions, sealed) = count_partitions(&root);
    assert_eq!(
        (tables, partitions, sealed),
        (1, 2, 0),
        "trash must not inflate counts"
    );

    let (dirs, bytes) = drop_trash_stats(&root);
    assert_eq!(dirs, 1, "one deferred trash directory");
    assert_eq!(
        bytes, expected_bytes,
        "trash bytes are the sum of its files"
    );

    let body = render_prometheus(&engine_snapshot(&engine));
    assert!(body.contains("esuyo_tables_total 1\n"), "{body}");
    assert!(body.contains("esuyo_partitions_total 2\n"), "{body}");
    assert!(body.contains("esuyo_drop_trash_dirs 1\n"), "{body}");
    assert!(
        body.contains(&format!("esuyo_drop_trash_bytes {expected_bytes}\n")),
        "{body}"
    );
}
