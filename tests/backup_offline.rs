//! Offline backup/restore consistency against the statement history.
//!
//! The `ops::backup_data_dir` primitive is defined for a *stopped* data
//! directory (the data-dir lock is held for the whole run). These tests
//! pin what that means when the directory was produced by a mixed
//! concurrent load: after the writers finish, a backup is a byte copy
//! of the tree at a statement boundary, restoring it yields exactly
//! the prefix of committed statements that had landed at that point,
//! and a corrupt/interrupted backup is detected and recoverable.
//!
//! The online-consistent cut is the replication snapshot, covered in
//! `backup_snapshot.rs`; this file covers the standalone/offline path
//! and the documented limit that a live directory is refused.
//!
//! Every expected state is derived by *replaying the statement history*
//! into a fresh engine (see `replay_prefix`), not by hard-coding rows.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use esuyo_tsdb::ops::{
    backup_data_dir, restore_backup, verify_backup, BACKUP_DATA_DIR, BACKUP_MANIFEST_NAME,
};
use esuyo_tsdb::{Database, Engine, QueryResult};

const CREATE: &str =
    "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)";

/// A deterministic mixed workload: INSERT batches across two dates,
/// a DELETE (tombstones), an explicit SEAL, a tail INSERT after the
/// seal, an ALTER ADD COLUMN, and a scratch table that is renamed and
/// dropped. Each INSERT carries a unique `qty` so the rows present in
/// a restored tree identify exactly which statements have landed.
fn workload() -> Vec<String> {
    let mut v = vec![CREATE.to_string()];
    for batch in 0..3 {
        let mut rows = String::new();
        for i in 0..4 {
            let n = batch * 4 + i;
            let day = if n % 2 == 0 { "11" } else { "12" };
            if !rows.is_empty() {
                rows.push_str(", ");
            }
            rows.push_str(&format!(
                "('2026-12-{day} 10:{:02}:00', 'S{}', {}.0, {n})",
                i,
                n % 3,
                n as f64
            ));
        }
        v.push(format!("INSERT INTO t VALUES {rows}"));
    }
    // DELETE commits a tombstone; it must survive backup/restore.
    v.push("DELETE FROM t WHERE px < 3.0".to_string());
    v.push("SEAL TABLE t".to_string());
    v.push(
        "INSERT INTO t VALUES ('2026-12-11 12:00:00', 'LATE', 7.0, 100), \
         ('2026-12-12 12:00:00', 'LATE', 8.0, 101)"
            .to_string(),
    );
    v.push("ALTER TABLE t ADD COLUMN note DOUBLE DEFAULT 1.5".to_string());
    // DROP/RENAME: a scratch table is created, renamed and dropped;
    // after the prefix that drops it, no trace may resurrect.
    v.push("CREATE TABLE scratch (ts TIMESTAMP, v LONG)".to_string());
    v.push("INSERT INTO scratch VALUES ('2026-12-11 00:00:00', 1)".to_string());
    v.push("ALTER TABLE scratch RENAME TO scratch2".to_string());
    v.push("DROP TABLE scratch2".to_string());
    v
}

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn rows(engine: &Engine) -> Vec<Vec<Option<String>>> {
    match engine
        .execute("SELECT ts, sym, px, qty FROM t ORDER BY ts, sym, px, qty")
        .expect("select")
    {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

/// Ground truth: apply the first `upto` statements of the history to
/// a fresh engine. The restored state is compared to this, so the
/// oracle is the statement history itself.
fn replay_prefix(stmts: &[String], upto: usize) -> Vec<Vec<Option<String>>> {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    for sql in &stmts[..upto] {
        ok(&engine, sql);
    }
    rows(&engine)
}

/// Hold a fresh OS file-description lock on `<dir>/.lock`. `Engine`
/// shares its lock in-process (refcounted), so a separate file handle
/// is needed to model "another process holds the data dir" — exactly
/// the case the offline lock refuses.
fn hold_data_dir_lock(dir: &Path) -> fs::File {
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(".lock"))
        .expect("open lock file");
    file.try_lock().expect("take OS data-dir lock");
    file
}

fn tree_map(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        for entry in fs::read_dir(dir).expect("read_dir") {
            let p = entry.expect("entry").path();
            if p.is_dir() {
                walk(root, &p, out);
            } else {
                let rel = p
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .replace('\\', "/");
                if rel != ".lock" {
                    out.insert(rel, fs::read(&p).expect("read"));
                }
            }
        }
    }
    let mut out = BTreeMap::new();
    if root.is_dir() {
        walk(root, root, &mut out);
    }
    out
}

/// Dropping an in-process `Engine` does not always release the OS lock
/// synchronously; poll until the data dir can really be locked.
fn wait_data_dir_unlocked(dir: &Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match Database::lock_data_dir(dir) {
            Ok(guard) => {
                drop(guard);
                return;
            }
            Err(_) => {
                assert!(
                    Instant::now() < deadline,
                    "data dir {} stayed locked",
                    dir.display()
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

#[test]
fn offline_backup_restore_matches_full_committed_history() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    fs::create_dir_all(&data).expect("create data dir");
    // A separate holder (e.g. a running server process) makes offline
    // backup refuse: there is no online file-copy backup (§2/§3).
    let holder = hold_data_dir_lock(&data);
    let live_dest = tmp.path().join("live-backup");
    let err = backup_data_dir(&data, &live_dest).expect_err("locked backup must refuse");
    assert!(
        err.to_string().contains("locked"),
        "unexpected refusal: {err}"
    );
    assert!(!live_dest.exists());
    drop(holder);

    let stmts = workload();
    {
        let engine = Engine::open(&data).expect("open");
        for sql in &stmts {
            ok(&engine, sql);
        }
    }
    wait_data_dir_unlocked(&data);

    let before = tree_map(&data);
    assert!(!before.is_empty());
    let backup = tmp.path().join("backup");
    let report = backup_data_dir(&data, &backup).expect("backup");
    assert_eq!(report.files, before.len());
    assert_eq!(verify_backup(&backup).expect("verify").files, before.len());
    assert!(backup.join(BACKUP_MANIFEST_NAME).is_file());

    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore");
    assert_eq!(
        tree_map(&restored),
        before,
        "restored tree must be byte-identical to the stopped source"
    );

    let engine = Engine::open(&restored).expect("open restored");
    assert_eq!(
        rows(&engine),
        replay_prefix(&stmts, stmts.len()),
        "restored state must equal the full committed statement history"
    );
    assert!(
        engine.execute("SELECT COUNT(*) FROM scratch2").is_err(),
        "a dropped/renamed table must not resurrect after restore"
    );
    // The DELETE committed before the backup: deleted rows stay gone.
    assert!(!rows(&engine).iter().any(|r| r[3].as_deref() == Some("0")));
}

/// A backup taken at a statement boundary is an exact prefix of the
/// history; resuming from the restored tree and applying the rest of
/// the history lands on the same state as running it all in one go.
#[test]
fn offline_backup_at_prefix_resumes_to_full_history() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let stmts = workload();
    let cut = 6; // after DELETE + SEAL, before the tail INSERT / ALTER / DDL

    {
        let engine = Engine::open(&data).expect("open");
        for sql in &stmts[..cut] {
            ok(&engine, sql);
        }
    }
    wait_data_dir_unlocked(&data);
    let backup = tmp.path().join("backup");
    backup_data_dir(&data, &backup).expect("backup prefix");
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore prefix");

    let engine = Engine::open(&restored).expect("open restored");
    assert_eq!(
        rows(&engine),
        replay_prefix(&stmts, cut),
        "restored rows must equal exactly the first {cut} committed statements"
    );

    // Resume: apply the remainder to the restored tree.
    for sql in &stmts[cut..] {
        ok(&engine, sql);
    }
    assert_eq!(
        rows(&engine),
        replay_prefix(&stmts, stmts.len()),
        "resuming from the prefix must reproduce the full history"
    );
    assert!(engine.execute("SELECT COUNT(*) FROM scratch2").is_err());
    drop(engine);

    // Recoverability: a second backup of the resumed tree verifies.
    wait_data_dir_unlocked(&restored);
    let backup2 = tmp.path().join("backup2");
    backup_data_dir(&restored, &backup2).expect("second backup");
    verify_backup(&backup2).expect("second verify");
}

/// An interrupted/tampered backup is detected and recoverable: a
/// truncated manifest or a partially copied data file is refused by
/// `verify` and `restore` leaves the target untouched; retaking the
/// backup restores cleanly.
#[test]
fn offline_backup_interrupted_detected_and_recoverable() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let stmts = workload();
    {
        let engine = Engine::open(&data).expect("open");
        for sql in &stmts {
            ok(&engine, sql);
        }
    }
    wait_data_dir_unlocked(&data);
    let backup = tmp.path().join("backup");
    backup_data_dir(&data, &backup).expect("backup");
    let manifest_path = backup.join(BACKUP_MANIFEST_NAME);
    let manifest = fs::read(&manifest_path).expect("manifest bytes");

    // (1) Interrupted manifest: cut off the trailing `end` line.
    let text = String::from_utf8(manifest.clone()).expect("utf8 manifest");
    let cut = text.rfind("end\t").expect("end line");
    fs::write(&manifest_path, &text[..cut]).expect("truncate manifest");
    let err = verify_backup(&backup).expect_err("truncated manifest must fail");
    assert!(
        err.to_string().contains("manifest"),
        "unexpected error: {err}"
    );
    let target = tmp.path().join("target-truncated");
    assert!(restore_backup(&backup, &target).is_err());
    assert!(
        !target.exists(),
        "refused restore must not create the target"
    );

    // (2) Partially copied data file: truncate a column file.
    fs::write(&manifest_path, &manifest).expect("restore manifest");
    let victim = backup.join(BACKUP_DATA_DIR).join("sym");
    assert!(victim.is_file(), "fixture has a root symbol file");
    let original = fs::read(&victim).expect("victim bytes");
    fs::write(&victim, &original[..original.len().saturating_sub(1)]).expect("truncate data");
    let err = verify_backup(&backup).expect_err("truncated data must fail");
    assert!(
        err.to_string().contains("size") || err.to_string().contains("CRC"),
        "unexpected error: {err}"
    );
    let target2 = tmp.path().join("target-truncated-data");
    assert!(restore_backup(&backup, &target2).is_err());
    assert!(!target2.exists());

    // (3) Recoverable: retake the backup and restore succeeds.
    fs::remove_dir_all(&backup).expect("remove broken backup");
    backup_data_dir(&data, &backup).expect("retake backup");
    verify_backup(&backup).expect("verify retaken backup");
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore retaken backup");
    let engine = Engine::open(&restored).expect("open restored");
    assert_eq!(rows(&engine), replay_prefix(&stmts, stmts.len()));
}

/// A store with a SERIAL column backed up after concurrent inserts
/// restores the sequence high-water: continuing on the restored tree
/// never reissues an id that existed at the backup point.
#[test]
fn offline_backup_preserves_serial_high_water() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let engine = Arc::new(Engine::open(&data).expect("open"));
    ok(
        &engine,
        "CREATE TABLE s (id SERIAL, ts TIMESTAMP, px DOUBLE)",
    );
    ok(
        &engine,
        "INSERT INTO s (ts, px) VALUES ('2026-12-11 10:00:00', 1.0)",
    );

    let stop = Arc::new(AtomicBool::new(false));
    let writer = Arc::clone(&engine);
    let wstop = Arc::clone(&stop);
    let handle = std::thread::spawn(move || {
        let mut i = 0u64;
        while !wstop.load(Ordering::Relaxed) {
            let ts = format!("2026-12-11 10:{:02}:{:02}", (i / 60) % 60, i % 60);
            let _ = writer.execute(&format!(
                "INSERT INTO s (ts, px) VALUES ('{ts}', {})",
                100.0 + i as f64
            ));
            i += 1;
        }
    });
    std::thread::sleep(Duration::from_millis(20));
    stop.store(true, Ordering::Relaxed);
    handle.join().expect("writer");
    drop(engine);
    wait_data_dir_unlocked(&data);

    let backup = tmp.path().join("backup");
    backup_data_dir(&data, &backup).expect("backup serial tree");
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore serial tree");

    let ids = |e: &Engine| -> Vec<i64> {
        match e.execute("SELECT id FROM s ORDER BY ts").expect("select") {
            QueryResult::Rows(rs) => rs
                .rows()
                .iter()
                .map(|r| match &r[0] {
                    esuyo_tsdb::Value::Long(v) => *v,
                    other => panic!("serial id not a long: {other:?}"),
                })
                .collect(),
            other => panic!("expected rows, got {other:?}"),
        }
    };
    let before = ids(&Engine::open(&restored).expect("open restored"));
    assert!(!before.is_empty());
    let max_before = *before.iter().max().expect("max id");

    // Continue on the restored tree; ids must advance, not repeat.
    let restored2 = tmp.path().join("restored-continue");
    restore_backup(&backup, &restored2).expect("restore again");
    let e2 = Engine::open(&restored2).expect("open restored2");
    ok(
        &e2,
        "INSERT INTO s (ts, px) VALUES ('2026-12-11 12:00:00', 999.0)",
    );
    let after = ids(&e2);
    assert_eq!(after.len(), before.len() + 1);
    assert_eq!(
        {
            let mut sorted = after.clone();
            sorted.sort_unstable();
            sorted.dedup();
            sorted.len()
        },
        after.len(),
        "serial ids must be unique"
    );
    assert!(
        *after.iter().max().expect("max after") > max_before,
        "restored tree reissued an id (max before {max_before})"
    );
}
