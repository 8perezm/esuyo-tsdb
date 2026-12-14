//! Adversarial review of the variable numeric tier: the remaining paths
//! that copy, delete, back up or replay a `(offsets, ~var blob)` pair.
//! Every test here checks BOTH halves survive and decode to the exact
//! original values (NULL stays NULL, wide values keep all digits).

#![cfg(feature = "server")]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

const WIDE: &str = "1234567890123456789012345678901234567890.01";

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn var_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("select") {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn expected() -> Vec<Vec<Option<String>>> {
    vec![
        vec![Some("0.5".into())],
        vec![Some("1.5".into())],
        vec![None],
        vec![Some("3.5".into())],
        vec![Some(WIDE.into())],
        vec![Some("5.5".into())],
    ]
}

/// Seed six rows; row 2 is NULL and row 4 is a 40-digit value. `sym`
/// alternates so CLUSTER BY actually permutes rows at SEAL time.
fn seed(engine: &Engine, clustered: bool) {
    let ddl = if clustered {
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v NUMERIC, note LONG) CLUSTER BY (sym)"
    } else {
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v NUMERIC, note LONG)"
    };
    ok(engine, ddl);
    for i in 0..6 {
        let value = match i {
            2 => "NULL".to_string(),
            4 => format!("'{WIDE}'"),
            _ => format!("{i}.5"),
        };
        ok(
            engine,
            &format!(
                "INSERT INTO t VALUES ('2026-12-11 10:{i:02}:00', '{}', {value}, {i})",
                if i % 2 == 0 { 'A' } else { 'B' }
            ),
        );
    }
    assert_eq!(
        var_rows(engine, "SELECT v FROM t ORDER BY note"),
        expected()
    );
}

fn repl_engine(root: &Path, node: &str, role: Role) -> (Arc<Engine>, Arc<ReplState>) {
    std::fs::create_dir_all(root).expect("root dir");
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

/// A bitmap DELETE never rewrites column bytes, but it must not disturb
/// the offsets/blob pairing or the row count derived from the offsets
/// file. Deleting a middle row must leave every other value exact,
/// across a close/reopen (bitmap survives on disk).
#[test]
fn delete_bitmap_preserves_var_pair_after_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        seed(&engine, false);
        ok(&engine, "DELETE FROM t WHERE note = 1");
        assert_eq!(
            var_rows(&engine, "SELECT v FROM t ORDER BY note"),
            vec![
                vec![Some("0.5".into())],
                vec![None],
                vec![Some("3.5".into())],
                vec![Some(WIDE.into())],
                vec![Some("5.5".into())],
            ]
        );
    }
    let reopened = Engine::open(dir.path()).expect("reopen");
    assert_eq!(
        var_rows(&reopened, "SELECT v FROM t ORDER BY note"),
        vec![
            vec![Some("0.5".into())],
            vec![None],
            vec![Some("3.5".into())],
            vec![Some(WIDE.into())],
            vec![Some("5.5".into())],
        ]
    );
}

/// CLUSTER BY permutes columns at SEAL; a DELETE bitmap then applies on
/// top of the permuted generation. Both halves of the pair must be
/// permuted together, and the values must survive DELETE + SEAL + reopen.
#[test]
fn delete_cluster_by_seal_reopen_preserves_var_pair() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        seed(&engine, true);
        ok(&engine, "DELETE FROM t WHERE note = 2");
        ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
        assert_eq!(
            var_rows(&engine, "SELECT v FROM t ORDER BY note"),
            vec![
                vec![Some("0.5".into())],
                vec![Some("1.5".into())],
                vec![Some("3.5".into())],
                vec![Some(WIDE.into())],
                vec![Some("5.5".into())],
            ]
        );
    }
    let reopened = Engine::open(dir.path()).expect("reopen");
    assert_eq!(
        var_rows(&reopened, "SELECT v FROM t ORDER BY note"),
        vec![
            vec![Some("0.5".into())],
            vec![Some("1.5".into())],
            vec![Some("3.5".into())],
            vec![Some(WIDE.into())],
            vec![Some("5.5".into())],
        ]
    );
}

/// Offline backup is a byte copy of the whole tree. The `~var` companion
/// must be enumerated, hashed, verified and restored, and the restored
/// tree must decode to the same values.
#[test]
fn backup_verify_restore_preserves_var_pair() {
    use esuyo_tsdb::ops::{backup_data_dir, restore_backup, verify_backup};

    let base = tempfile::tempdir().expect("tempdir");
    let data = base.path().join("data");
    std::fs::create_dir_all(&data).expect("data dir");
    {
        let engine = Engine::open(&data).expect("open");
        seed(&engine, false);
        ok(&engine, "DELETE FROM t WHERE note = 4");
    }

    let backup = base.path().join("backup");
    let report = backup_data_dir(&data, &backup).expect("backup");
    assert!(report.files > 0);
    let verify = verify_backup(&backup).expect("verify");
    assert_eq!(verify.files as usize, report.files as usize);
    // The blob companion must actually be in the backup manifest.
    let manifest =
        std::fs::read_to_string(backup.join(".esuyo-backup-manifest")).expect("manifest");
    assert!(
        manifest.contains("~var"),
        "numeric-var blob missing from backup manifest: {manifest}"
    );

    let restored = base.path().join("restored");
    restore_backup(&backup, &restored).expect("restore");
    let engine = Engine::open(&restored).expect("open restored");
    assert_eq!(
        var_rows(&engine, "SELECT v FROM t ORDER BY note"),
        vec![
            vec![Some("0.5".into())],
            vec![Some("1.5".into())],
            vec![None],
            vec![Some("3.5".into())],
            vec![Some("5.5".into())],
        ]
    );
}

/// WAL records for a var append carry `TAG_NUMERIC_VAR`; replaying them
/// into a fresh engine (restart) must reconstruct the exact pair.
#[test]
fn wal_append_replay_preserves_var_pair() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), "n1", Role::Leader);
    seed(&engine, false);
    let wal = state.wal().expect("wal");
    let records = wal.read_from(0, 1000).expect("read wal");
    assert!(
        records
            .iter()
            .any(|r| matches!(r.kind, esuyo_tsdb::RecordKind::Append { .. })),
        "no Append record in WAL"
    );
    drop(records);
    drop(engine);
    drop(state);

    // Cold restart: replay WAL into a fresh engine on the same root.
    let (reopened, _) = repl_engine(dir.path(), "n1", Role::Leader);
    assert_eq!(
        var_rows(&reopened, "SELECT v FROM t ORDER BY note"),
        expected()
    );
}

/// Manual replication: replay the leader's WAL into a follower and
/// compare the on-disk pair file bytes, not just the decoded values.
#[test]
fn manual_replication_var_pair_is_byte_identical() {
    let base = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(&base.path().join("leader"), "lead", Role::Leader);
    seed(&leader, false);
    let wal = lstate.wal().expect("wal");
    let records = wal.read_from(0, 1000).expect("wal records");

    let (follower, _) = repl_engine(&base.path().join("follower"), "fol", Role::Replica);
    for rec in &records {
        follower
            .apply_log_record(rec)
            .unwrap_or_else(|e| panic!("replay seq {} failed: {e}", rec.seq));
    }
    assert_eq!(
        var_rows(&follower, "SELECT v FROM t ORDER BY note"),
        expected()
    );

    // Byte-identical pair files (filenames are node-local but the
    // offsets and blob contents must match exactly).
    let lp = base.path().join("leader");
    let fp = base.path().join("follower");
    let mut lfiles: Vec<PathBuf> = Vec::new();
    let mut ffiles: Vec<PathBuf> = Vec::new();
    for (root, out) in [(&lp, &mut lfiles), (&fp, &mut ffiles)] {
        for entry in walk(root) {
            let name = entry.file_name().and_then(|s| s.to_str()).unwrap_or("");
            if name.ends_with("v") || name.contains("~var") {
                out.push(entry);
            }
        }
    }
    assert!(!lfiles.is_empty(), "no var files on leader: {lfiles:?}");
    assert_eq!(lfiles.len(), ffiles.len(), "var file count differs");
    for (l, f) in lfiles.iter().zip(ffiles.iter()) {
        assert_eq!(
            std::fs::read(l).expect("read leader var file"),
            std::fs::read(f).expect("read follower var file"),
            "var pair bytes differ: {} vs {}",
            l.display(),
            f.display()
        );
    }
}

fn walk(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        if let Ok(rd) = std::fs::read_dir(&dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    stack.push(p);
                } else {
                    out.push(p);
                }
            }
        }
    }
    out.sort();
    out
}

/// New since review: `INSERT ... DEFAULT` and bare decimal literals must
/// type as the variable numeric tier and keep exact digits.
#[test]
fn insert_default_and_decimal_literals_into_var_column() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE d (ts TIMESTAMP, v NUMERIC, w NUMERIC)",
    );
    ok(&engine, "ALTER TABLE d ALTER COLUMN v SET DEFAULT 1.25");
    ok(&engine, "ALTER TABLE d ALTER COLUMN w SET DEFAULT 1.25");
    ok(
        &engine,
        "INSERT INTO d VALUES \
         ('2026-12-11 10:00:00', DEFAULT, 2.50), \
         ('2026-12-11 10:01:00', 3.75, DEFAULT), \
         ('2026-12-11 10:02:00', 0.0000000000000000000000000001, -0.125)",
    );
    assert_eq!(
        var_rows(&engine, "SELECT v FROM d ORDER BY ts"),
        vec![
            vec![Some("1.25".into())],
            vec![Some("3.75".into())],
            vec![Some("0.0000000000000000000000000001".into())],
        ]
    );
    assert_eq!(
        var_rows(&engine, "SELECT w FROM d ORDER BY ts"),
        vec![
            vec![Some("2.50".into())],
            vec![Some("1.25".into())],
            vec![Some("-0.125".into())],
        ]
    );
}
