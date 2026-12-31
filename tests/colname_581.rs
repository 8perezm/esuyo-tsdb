//! #581 round 2 end-to-end tests at the name bound (208 escaped
//! bytes): DROP TABLE (marker/trash derived names), restart during
//! a drop, tier move, backup/restore and replication snapshot —
//! every operation that derives file names from a table/column
//! identifier must work at the bound, and the dropped name must be
//! immediately reusable.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use esuyo_tsdb::ops::{backup_data_dir, restore_backup, verify_backup, verify_backup_deep};
use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplMode, ReplState, Role};

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
        other => panic!("query {sql:?} returned {other:?}"),
    }
}

/// Whether any directory component named `name` exists under `root`.
fn dir_named(root: &Path, name: &str) -> bool {
    fn walk(dir: &Path, name: &str) -> bool {
        let Ok(rd) = fs::read_dir(dir) else {
            return false;
        };
        for entry in rd.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if entry.file_name().to_string_lossy() == name {
                    return true;
                }
                if walk(&path, name) {
                    return true;
                }
            }
        }
        false
    }
    walk(root, name)
}

fn assert_tree_clean(root: &Path) {
    let reports = esuyo_tsdb::verify_data_dir(root).expect("verify-data");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "tree must verify clean: {reports:?}"
    );
}

/// 160 letters + 16 dots: raw 176 bytes, escaped stem exactly 208.
fn dotted_at_bound() -> String {
    let mut s = "a".repeat(144);
    for _ in 0..16 {
        s.push_str(".a");
    }
    s
}

#[test]
fn drop_and_recreate_at_bound_581() {
    // Includes 117 bytes: the first length at which the old
    // hex-encoded DROP marker/trash names exceeded NAME_MAX.
    for name in ["t".repeat(117), "t".repeat(208), dotted_at_bound()] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            &format!("CREATE TABLE \"{name}\" (ts TIMESTAMP, sym SYMBOL, v LONG) CLUSTER BY (sym)"),
        );
        ok(
            &engine,
            &format!("INSERT INTO \"{name}\" VALUES ('2026-12-10 10:00:00', 'S0', 42)"),
        );
        ok(&engine, &format!("DROP TABLE \"{name}\""));
        assert!(
            !dir_named(&root, &name),
            "dropped table directory must be gone for {name:?}"
        );
        // The dropped name is immediately reusable (the round-1 bug
        // stranded the partition dirs and CREATE then failed with
        // "table already exists").
        ok(
            &engine,
            &format!("CREATE TABLE \"{name}\" (ts TIMESTAMP, sym SYMBOL, v LONG) CLUSTER BY (sym)"),
        );
        ok(
            &engine,
            &format!("INSERT INTO \"{name}\" VALUES ('2026-12-10 10:00:00', 'S0', 7)"),
        );
        assert_eq!(
            text_rows(&engine, &format!("SELECT v FROM \"{name}\"")),
            vec![vec![Some("7".to_string())]],
            "recreated table holds only the new row"
        );
        assert_tree_clean(&root);
    }
}

#[test]
fn restart_during_drop_at_bound_581() {
    // Simulate a crash after the durable DROP marker was written
    // but before the partition dirs were detached: on reopen the
    // startup completion must finish the drop at the bound.
    let name = "t".repeat(208);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            &format!("CREATE TABLE \"{name}\" (ts TIMESTAMP, sym SYMBOL, v LONG)"),
        );
        ok(
            &engine,
            &format!("INSERT INTO \"{name}\" VALUES ('2026-12-10 10:00:00', 'S0', 42)"),
        );
    }
    assert!(
        dir_named(&root, &name),
        "partition dir exists before simulated crash"
    );
    // The marker for an undotted name is `.drop-<name>` (escaped stem).
    let marker: PathBuf = root.join(format!(".drop-{name}"));
    assert!(
        marker.file_name().unwrap().to_string_lossy().len() <= 255,
        "marker file name fits NAME_MAX"
    );
    fs::write(&marker, name.as_bytes()).expect("write simulated crash marker");

    let engine = Engine::open(&root).expect("reopen completes interrupted drop");
    assert!(!marker.exists(), "startup completion removed the marker");
    assert!(
        !dir_named(&root, &name),
        "startup completion removed the partition dirs"
    );
    ok(
        &engine,
        &format!("CREATE TABLE \"{name}\" (ts TIMESTAMP, sym SYMBOL, v LONG)"),
    );
    assert_tree_clean(&root);
}

#[test]
fn tier_move_and_drop_at_bound_581() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hot = dir.path().join("hot");
    let warm = dir.path().join("warm");
    let name = "t".repeat(208);
    let col = "a".repeat(208);
    let engine = Engine::open_with_options(
        &hot,
        EngineOptions {
            tiers: vec![("warm".to_string(), warm.clone())],
            ..Default::default()
        },
    )
    .expect("open tiered engine");
    ok(
        &engine,
        &format!(
            "CREATE TABLE \"{name}\" (ts TIMESTAMP, sym SYMBOL, \"{col}\" TEXT, v LONG) \
             CLUSTER BY (sym)"
        ),
    );
    ok(
        &engine,
        &format!(
            "INSERT INTO \"{name}\" VALUES ('2026-12-10 10:00:00', 'S0', 'hello', 7), \
             ('2026-12-11 10:00:00', 'S0', 'again', 9)"
        ),
    );
    ok(
        &engine,
        &format!("SEAL TABLE \"{name}\" FOR DATE '2026-12-10'"),
    );
    ok(&engine, "MOVE PARTITION '2026-12-10' TO TIER warm");
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT \"{col}\", v FROM \"{name}\" ORDER BY ts")
        ),
        vec![
            vec![Some("hello".to_string()), Some("7".to_string())],
            vec![Some("again".to_string()), Some("9".to_string())],
        ],
        "rows identical after tier move"
    );
    // DROP detaches from the tier root too (trash name at the bound).
    ok(&engine, &format!("DROP TABLE \"{name}\""));
    assert!(
        !dir_named(&hot, &name),
        "hot partition dirs gone after drop"
    );
    assert!(
        !dir_named(&warm, &name),
        "warm partition dirs gone after drop"
    );
    ok(
        &engine,
        &format!("CREATE TABLE \"{name}\" (ts TIMESTAMP, sym SYMBOL, v LONG)"),
    );
}

#[test]
fn backup_restore_at_bound_581() {
    let name = "t".repeat(208);
    let col = "a".repeat(208);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            &format!(
                "CREATE TABLE \"{name}\" (ts TIMESTAMP, sym SYMBOL, \"{col}\" TEXT, v LONG) \
                 CLUSTER BY (sym)"
            ),
        );
        ok(
            &engine,
            &format!("INSERT INTO \"{name}\" VALUES ('2026-12-10 10:00:00', 'S0', 'hello', 7)"),
        );
        ok(
            &engine,
            &format!("SEAL TABLE \"{name}\" FOR DATE '2026-12-10'"),
        );
    }
    let dest = dir.path().join("backup");
    backup_data_dir(&root, &dest).expect("offline backup at bound");
    verify_backup(&dest).expect("verify backup");
    verify_backup_deep(&dest).expect("deep verify backup");
    let restored = dir.path().join("restored");
    restore_backup(&dest, &restored).expect("restore backup at bound");
    let engine = Engine::open(&restored).expect("open restored");
    assert_eq!(
        text_rows(
            &engine,
            &format!("SELECT \"{col}\", v FROM \"{name}\" ORDER BY ts")
        ),
        vec![vec![Some("hello".to_string()), Some("7".to_string())]],
        "rows survive backup/restore"
    );
    ok(&engine, &format!("DROP TABLE \"{name}\""));
    ok(
        &engine,
        &format!("CREATE TABLE \"{name}\" (ts TIMESTAMP, sym SYMBOL, v LONG)"),
    );
}

fn repl_engine(
    root: &Path,
    mode: ReplMode,
    role: Role,
    node: &str,
) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        mode,
        node_id: node.to_string(),
        initial_role: Some(role),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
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

#[test]
fn replication_snapshot_at_bound_581() {
    let name = "t".repeat(208);
    let col = "a".repeat(208);
    let dir = tempfile::tempdir().expect("tempdir");
    let leader_root = dir.path().join("leader");
    let follower_root = dir.path().join("follower");
    let snap_dir = dir.path().join("snap");
    let (leader, lstate) = repl_engine(&leader_root, ReplMode::Manual, Role::Leader, "leader");
    let (follower, fstate) =
        repl_engine(&follower_root, ReplMode::Manual, Role::Replica, "follower");
    ok(
        &leader,
        &format!(
            "CREATE TABLE \"{name}\" (ts TIMESTAMP, sym SYMBOL, \"{col}\" TEXT, v LONG) \
             CLUSTER BY (sym)"
        ),
    );
    ok(
        &leader,
        &format!("INSERT INTO \"{name}\" VALUES ('2026-12-10 10:00:00', 'S0', 'hello', 7)"),
    );
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("create snapshot at bound");
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false)
        .expect("install snapshot at bound");
    assert_eq!(
        text_rows(
            &follower,
            &format!("SELECT \"{col}\", v FROM \"{name}\" ORDER BY ts")
        ),
        vec![vec![Some("hello".to_string()), Some("7".to_string())]],
        "follower rows match leader after snapshot install"
    );
    // DROP + recreate on the follower (marker/trash at the bound on
    // a replicated tree). A replica rejects writes, so promote it
    // first (the snapshot contents were already verified above).
    let _ = fstate.set_role(Role::Leader);
    ok(&follower, &format!("DROP TABLE \"{name}\""));
    ok(
        &follower,
        &format!("CREATE TABLE \"{name}\" (ts TIMESTAMP, sym SYMBOL, v LONG)"),
    );
    assert_tree_clean(&follower_root);
}
