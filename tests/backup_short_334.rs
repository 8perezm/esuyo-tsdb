//! Issue #334: an online backup taken after a partition was sealed,
//! compressed and moved to a warm tier restored short of acked rows
//! and failed `verify-data`, while backup / verify --deep / restore
//! all reported success.
//!
//! Root cause (snapshot capture): the live-generation set was built
//! by stripping the HOT root from the resolved storage dir, so a
//! warm-tier partition's `gen-*` files never entered the set and
//! were skipped as "superseded" — the backup shipped `CURRENT` and
//! `.layout` without their generation files. The restored tree then
//! served only the partitions that were still hot.
//!
//! These tests pin: (1) a warm-tier sealed+compressed partition is
//! captured whole and restores to the exact oracle state with
//! verify-data clean; (2) a deliberately short backup (generation
//! files removed, manifest rewritten to match — the shape the bug
//! produced) is refused by both deep verify and restore.

#![cfg(feature = "server")]

use std::fs;
use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::ops::{
    backup_online, crc32c, restore_backup, sha256_hex, verify_backup, verify_backup_deep,
    OnlineBackupOptions, BACKUP_DATA_DIR, BACKUP_MANIFEST_NAME,
};
use esuyo_tsdb::{
    verify_data_dir, Engine, EngineOptions, QueryResult, ReplConfig, ReplMode, ReplState, Role,
};

fn repl_leader_tiered(root: &Path, warm: &Path) -> Arc<Engine> {
    let cfg = ReplConfig {
        mode: ReplMode::Manual,
        node_id: "leader-334".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            tiers: vec![("warm".to_string(), warm.to_path_buf())],
            ..Default::default()
        },
    )
    .expect("engine");
    Arc::new(engine)
}

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("select") {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn insert_batch(engine: &Engine, table: &str, date: &str, start: i64, n: usize) {
    let mut rows = String::new();
    for i in 0..n {
        let id = start + i as i64;
        if !rows.is_empty() {
            rows.push_str(", ");
        }
        if table == "t" {
            rows.push_str(&format!(
                "({id}, '{date} 10:{:02}:00', 'S{}', {}.5, {})",
                i % 60,
                id % 5,
                id as f64,
                id
            ));
        } else {
            rows.push_str(&format!(
                "('{date} 11:{:02}:00', 'S{}', {}.5)",
                i % 60,
                id % 5,
                id as f64
            ));
        }
    }
    let cols = if table == "t" {
        "(id, ts, sym, px, qty)"
    } else {
        "(ts, sym, px)"
    };
    ok(engine, &format!("INSERT INTO {table} {cols} VALUES {rows}"));
}

/// Build the #334 shape: two clustered tables, an older date that is
/// sealed + compressed + moved to the warm tier, and a newer open
/// date with post-maintenance writes (including UPDATE/DELETE).
fn build_334_shape(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    ok(
        engine,
        "CREATE TABLE s (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    insert_batch(engine, "t", "2026-12-11", 1, 300);
    insert_batch(engine, "s", "2026-12-11", 1, 120);
    insert_batch(engine, "t", "2026-12-12", 1000, 80);
    insert_batch(engine, "s", "2026-12-12", 1000, 40);
    ok(engine, "SEAL TABLE t FOR DATE '2026-12-11'");
    ok(engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    ok(engine, "SEAL TABLE s FOR DATE '2026-12-11'");
    ok(engine, "COMPRESS TABLE s FOR DATE '2026-12-11'");
    ok(engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    // Post-maintenance writes on the open date + overlays.
    insert_batch(engine, "t", "2026-12-12", 2000, 25);
    ok(engine, "UPDATE t SET px = px + 1 WHERE id = 1001");
    ok(engine, "DELETE FROM t WHERE id = 1002");
}

fn oracle(engine: &Engine) -> Vec<Vec<Option<String>>> {
    let mut t = text_rows(engine, "SELECT id, ts, sym, px, qty FROM t ORDER BY id");
    let s = text_rows(engine, "SELECT ts, sym, px FROM s ORDER BY ts, sym, px");
    t.extend(s.into_iter().map(|mut r| {
        r.insert(0, Some("s".to_string()));
        r
    }));
    t
}

#[test]
fn online_backup_includes_warm_tier_sealed_compressed_generation() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let warm = tmp.path().join("warm");
    let leader = repl_leader_tiered(&data, &warm);
    build_334_shape(&leader);
    let want = oracle(&leader);
    let warm_rows = want
        .iter()
        .filter(|r| {
            r.iter()
                .any(|c| c.as_deref().is_some_and(|v| v.starts_with("2026-12-11")))
        })
        .count();
    assert!(
        warm_rows > 300,
        "fixture: warm date must carry rows ({warm_rows})"
    );

    let backup = tmp.path().join("backup");
    let report = backup_online(&leader, &backup, &OnlineBackupOptions::default())
        .expect("online backup of warm-tier compressed tree");
    assert!(report.wal_seq.is_some());
    verify_backup(&backup).expect("plain verify");
    verify_backup_deep(&backup).expect("deep verify must pass a whole backup");

    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore must succeed on a whole backup");

    // The warm date's generation files must be in the restored tree.
    let gen_dir = restored.join("2026.12.11").join("t");
    let mut gen_files = 0usize;
    fn count_files(dir: &Path, acc: &mut usize) {
        if let Ok(rd) = fs::read_dir(dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    // Only generation subdirectories count (the flat
                    // partition root files are descriptors).
                    if p.file_name()
                        .is_some_and(|n| n.to_string_lossy().starts_with("gen-"))
                    {
                        count_files(&p, acc);
                    }
                } else if p.metadata().is_ok_and(|m| m.len() > 0) {
                    *acc += 1;
                }
            }
        }
    }
    count_files(&gen_dir, &mut gen_files);
    assert!(
        gen_files > 0,
        "restored warm partition has no generation files (issue #334 regression)"
    );

    let reports = verify_data_dir(&restored).expect("verify-data on restored");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "restored tree must verify-data clean: {:?}",
        reports
            .iter()
            .filter(|(_, r)| !r.is_clean())
            .map(|(p, r)| format!(
                "{}: len={:?} wal={:?} meta={:?}",
                p.display(),
                r.length_issues,
                r.wal_issues,
                r.meta_issues
            ))
            .collect::<Vec<_>>()
    );

    let engine = Engine::open(&restored).expect("open restored");
    let got = oracle(&engine);
    assert_eq!(got.len(), want.len(), "restored row count != oracle");
    assert_eq!(got, want, "restored state != oracle (issue #334)");
    eprintln!(
        "backup-short-334 warm-tier cases examined: N=1 backup, {} oracle rows, {} warm rows, {} gen files",
        want.len(),
        warm_rows,
        gen_files
    );
}

/// Negative control for the new gates: craft the short backup the
/// bug produced — generation files removed from the backup data and
/// their manifest entries removed (end counts/CRCs fixed) so plain
/// manifest verification passes. Deep verify and restore must both
/// refuse it (decision (c)/(d): a bad backup can never verify, and
/// restore never reports success on a tree that fails verify-data).
#[test]
fn deep_verify_and_restore_refuse_short_backup_missing_generation() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let warm = tmp.path().join("warm");
    let leader = repl_leader_tiered(&data, &warm);
    build_334_shape(&leader);

    let good = tmp.path().join("backup-good");
    backup_online(&leader, &good, &OnlineBackupOptions::default()).expect("good backup");
    verify_backup_deep(&good).expect("good backup deep-verifies (control)");

    // Craft the short backup: strip every gen-* file entry + file.
    let short = tmp.path().join("backup-short");
    copy_tree(&good, &short);
    let manifest_path = short.join(BACKUP_MANIFEST_NAME);
    let text = fs::read_to_string(&manifest_path).expect("manifest");
    let mut body_lines: Vec<String> = Vec::new();
    let mut removed_files: Vec<String> = Vec::new();
    let mut kept_files = 0usize;
    let mut kept_bytes: u64 = 0;
    for line in text.lines() {
        if line.starts_with("end\t") {
            continue;
        }
        let fields: Vec<&str> = line.split('\t').collect();
        let kw = fields.first().copied().unwrap_or("");
        if (kw == "file" || kw == "reffile") && fields.len() >= 6 {
            // v4 file line: kw \t crc \t size \t mtime \t sha256 \t rel
            let rel = fields[5];
            if rel.contains("/gen-") {
                removed_files.push(rel.to_string());
                continue;
            }
            kept_files += 1;
            kept_bytes += fields[2].parse::<u64>().unwrap_or(0);
        }
        body_lines.push(line.to_string());
    }
    assert!(
        !removed_files.is_empty(),
        "fixture: backup must contain generation files to strip"
    );
    for rel in &removed_files {
        let mut p = short.join(BACKUP_DATA_DIR);
        for comp in rel.split('/') {
            p.push(comp);
        }
        let _ = fs::remove_file(&p);
    }
    let mut body = body_lines.join("\n");
    if !body.is_empty() {
        body.push('\n');
    }
    let crc = crc32c(body.as_bytes());
    let sha = sha256_hex(body.as_bytes());
    body.push_str(&format!(
        "end\t{kept_files}\t{kept_bytes}\t{crc:08x}\t{sha}\n"
    ));
    fs::write(&manifest_path, body).expect("rewrite manifest");

    // Plain manifest verification passes (the short backup is
    // internally consistent — that is exactly why the bug shipped).
    verify_backup(&short).expect("short backup is manifest-consistent (control)");

    let err = verify_backup_deep(&short).expect_err("deep verify must FAIL on the short backup");
    let msg = err.to_string();
    assert!(
        msg.contains("verify-data") || msg.contains("not clean") || msg.contains("refused"),
        "deep verify refusal must name the clean-tree gate, got: {msg}"
    );

    let target = tmp.path().join("restored-short");
    let err = restore_backup(&short, &target).expect_err("restore must REFUSE the short backup");
    let msg = err.to_string();
    assert!(
        msg.contains("verify-data"),
        "restore refusal must name verify-data, got: {msg}"
    );
    assert!(!target.exists(), "refused restore leaves no target tree");
    eprintln!(
        "backup-short-334 negative control examined: N=1 crafted short backup ({} gen files stripped), deep+restore refused",
        removed_files.len()
    );
}

/// Round 2 (#342): copy `good` to `short`, strip every manifest file
/// line (and on-disk file) matching `strip`, rewrite the manifest
/// end line consistently, and assert plain verify still passes —
/// the backup is internally consistent, only semantically short.
fn strip_backup_files(good: &Path, short: &Path, strip: &dyn Fn(&str) -> bool) -> usize {
    copy_tree(good, short);
    let manifest_path = short.join(BACKUP_MANIFEST_NAME);
    let text = fs::read_to_string(&manifest_path).expect("manifest");
    let mut body_lines: Vec<String> = Vec::new();
    let mut removed: Vec<String> = Vec::new();
    let (mut kept_files, mut kept_bytes) = (0usize, 0u64);
    for line in text.lines() {
        if line.starts_with("end\t") {
            continue;
        }
        let fields: Vec<&str> = line.split('\t').collect();
        let kw = fields.first().copied().unwrap_or("");
        if (kw == "file" || kw == "reffile") && fields.len() >= 6 {
            let rel = fields[5];
            if strip(rel) {
                removed.push(rel.to_string());
                continue;
            }
            kept_files += 1;
            kept_bytes += fields[2].parse::<u64>().unwrap_or(0);
        }
        body_lines.push(line.to_string());
    }
    for rel in &removed {
        let mut p = short.join(BACKUP_DATA_DIR);
        for comp in rel.split('/') {
            p.push(comp);
        }
        let _ = fs::remove_file(&p);
    }
    let mut body = body_lines.join("\n");
    if !body.is_empty() {
        body.push('\n');
    }
    let crc = crc32c(body.as_bytes());
    let sha = sha256_hex(body.as_bytes());
    body.push_str(&format!(
        "end\t{kept_files}\t{kept_bytes}\t{crc:08x}\t{sha}\n"
    ));
    fs::write(&manifest_path, body).expect("rewrite manifest");
    removed.len()
}

/// Issue #342 shape (a): `.schema` alone removed from a compressed,
/// sealed partition (manifest rewritten to match). Deep verify and
/// restore must both refuse; no target tree may be left.
#[test]
fn deep_verify_and_restore_refuse_backup_missing_schema() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let warm = tmp.path().join("warm");
    let leader = repl_leader_tiered(&data, &warm);
    build_334_shape(&leader);
    let good = tmp.path().join("backup-good");
    backup_online(&leader, &good, &OnlineBackupOptions::default()).expect("good backup");
    verify_backup_deep(&good).expect("good control deep-verifies");

    let short = tmp.path().join("backup-noschema");
    let n = strip_backup_files(&good, &short, &|rel: &str| rel == "2026.12.11/t/.schema");
    assert_eq!(n, 1, "fixture strips exactly the .schema");
    // Plain verify already refuses it (missing-column scan discovers
    // the partition by data evidence, not by the missing .schema).
    let err = verify_backup(&short).expect_err("plain verify must refuse missing .schema");
    assert!(
        err.to_string().contains(".schema"),
        "plain refusal must name .schema: {err}"
    );

    let err = verify_backup_deep(&short).expect_err("deep verify must refuse missing .schema");
    assert!(
        err.to_string().contains(".schema"),
        "deep refusal must name .schema: {err}"
    );
    let target = tmp.path().join("restored-noschema");
    let err = restore_backup(&short, &target).expect_err("restore must refuse missing .schema");
    assert!(
        err.to_string().contains(".schema"),
        "restore refusal must name .schema: {err}"
    );
    assert!(!target.exists(), "refused restore leaves no target tree");
    eprintln!("backup-short-334 #342a cases examined: N=1 crafted missing-.schema backup, deep+restore refused");
}

/// Issue #342 shape (b), strengthened: `.schema`, `CURRENT` and every
/// generation file removed, leaving only `.layout` (naming sealed
/// body rows) as partition evidence. Pre-#307 verify-data skipped
/// this partition entirely (no CURRENT, no top-level column files);
/// discovery by storage evidence must still refuse it everywhere.
#[test]
fn deep_verify_and_restore_refuse_backup_with_only_layout_evidence() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let warm = tmp.path().join("warm");
    let leader = repl_leader_tiered(&data, &warm);
    build_334_shape(&leader);
    let good = tmp.path().join("backup-good");
    backup_online(&leader, &good, &OnlineBackupOptions::default()).expect("good backup");
    verify_backup_deep(&good).expect("good control deep-verifies");

    let short = tmp.path().join("backup-layoutonly");
    let n = strip_backup_files(&good, &short, &|rel: &str| {
        rel == "2026.12.11/t/.schema"
            || rel == "2026.12.11/t/CURRENT"
            || rel.starts_with("2026.12.11/t/gen-")
    });
    assert!(n >= 3, "fixture strips schema+CURRENT+gen files ({n})");
    // The .layout evidence really is still in the crafted backup.
    assert!(
        short
            .join(BACKUP_DATA_DIR)
            .join("2026.12.11/t/.layout")
            .is_file(),
        "fixture keeps .layout as sole evidence"
    );
    let err = verify_backup(&short).expect_err("plain verify must refuse layout-only partition");
    assert!(
        err.to_string().contains(".schema"),
        "plain refusal must name .schema: {err}"
    );

    let err =
        verify_backup_deep(&short).expect_err("deep verify must refuse layout-only partition");
    assert!(
        err.to_string().contains(".schema"),
        "deep refusal must name .schema: {err}"
    );
    let target = tmp.path().join("restored-layoutonly");
    let err =
        restore_backup(&short, &target).expect_err("restore must refuse layout-only partition");
    assert!(
        err.to_string().contains(".schema"),
        "restore refusal must name .schema: {err}"
    );
    assert!(!target.exists(), "refused restore leaves no target tree");
    eprintln!("backup-short-334 #342b cases examined: N=1 crafted layout-only backup ({n} files stripped), deep+restore refused");
}

/// Positive control: a legitimately EMPTY placeholder partition
/// (`.schema` present, zero-length column files, no rows — the
/// #307/seal-empty shape) must still back up, deep-verify and
/// restore cleanly; evidence-based discovery must not refuse it.
#[test]
fn empty_placeholder_partition_backups_and_restores_clean() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let warm = tmp.path().join("warm");
    let leader = repl_leader_tiered(&data, &warm);
    build_334_shape(&leader);
    // Fabricate an empty placeholder partition for a third date in
    // the live tree (schema copied from a real partition).
    let schema = fs::read(data.join("2026.12.12/t/.schema")).expect("seeded .schema");
    let placeholder = data.join("2026.12.13/t");
    fs::create_dir_all(&placeholder).expect("placeholder dir");
    fs::write(placeholder.join(".schema"), schema).expect("placeholder .schema");
    for col in ["id", "ts", "sym", "px", "qty"] {
        fs::write(placeholder.join(col), b"").expect("empty column");
    }
    let want = oracle(&leader);

    let backup = tmp.path().join("backup");
    backup_online(&leader, &backup, &OnlineBackupOptions::default())
        .expect("backup with empty placeholder partition");
    verify_backup_deep(&backup).expect("deep verify passes placeholder backup");
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore passes placeholder backup");
    let reports = verify_data_dir(&restored).expect("verify-data restored");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "restored placeholder tree must verify clean"
    );
    let engine = Engine::open(&restored).expect("open restored");
    assert_eq!(oracle(&engine), want, "oracle unchanged by placeholder");
    eprintln!("backup-short-334 placeholder cases examined: N=1 empty partition round-trip clean");
}

fn copy_tree(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).expect("dst dir");
    for entry in fs::read_dir(src).expect("read src") {
        let entry = entry.expect("entry");
        let p = entry.path();
        let to = dst.join(entry.file_name());
        if p.is_dir() {
            copy_tree(&p, &to);
        } else {
            fs::copy(&p, &to).expect("copy file");
        }
    }
}
