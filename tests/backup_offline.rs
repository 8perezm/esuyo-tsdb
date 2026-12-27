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
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use esuyo_tsdb::ops::{
    backup_data_dir, backup_data_dir_allow_corrupt, crc32c, restore_backup,
    restore_backup_allow_corrupt, verify_backup, verify_backup_deep, BackupReport, BACKUP_DATA_DIR,
    BACKUP_MANIFEST_NAME,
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
    // Generous under FULL-suite load (#494, same raising as ops.rs
    // #398): a lingering/transient holder's release can be starved
    // well past 10 s of wall time on an oversubscribed host; the
    // poll itself is cheap.
    let deadline = Instant::now() + Duration::from_secs(60);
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

/// Back up a stopped tree, tolerating only the transient
/// locked-by-another-process refusal (#494; the ops.rs #398
/// pattern): a backup/restore/open immediately after a stopped
/// engine's lock release can still find the data-dir lock held by a
/// transient holder outside the in-process registry (captured on
/// dev-02 with the registry entry already gone and no local fd to
/// the `.lock` — e.g. a parallel test's forked child in its
/// fork-to-exec window; the differential loop without that child
/// ran 60/60 clean). Re-wait for the lock and retry the locked
/// refusal only; every substantive refusal (missing/corrupt
/// column, ...) and success is returned verbatim, so no assertion
/// is softened. The deliberate live-holder refusal test keeps the
/// direct call below and never routes through here.
fn backup_settled(data: &Path, dest: &Path, allow_corrupt: bool) -> Result<BackupReport, String> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        wait_data_dir_unlocked(data);
        let res = if allow_corrupt {
            backup_data_dir_allow_corrupt(data, dest, true)
        } else {
            backup_data_dir(data, dest)
        };
        match res {
            Ok(report) => return Ok(report),
            Err(e) if e.to_string().contains("is locked by another process") && attempt < 20 => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => return Err(e.to_string()),
        }
    }
}

/// Open a just-restored tree the same way: wait out any transient
/// lock holder left by the restore's own lock release (#494
/// captured `Engine::open` degrading read-only on the restored
/// dir, then the first resumed INSERT refusing read-only).
fn open_settled(data: &Path, what: &str) -> Engine {
    wait_data_dir_unlocked(data);
    Engine::open(data).expect(what)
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
    let report = backup_settled(&data, &backup, false).expect("backup");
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

    let engine = open_settled(&restored, "open restored");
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
    backup_settled(&data, &backup, false).expect("backup prefix");
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore prefix");

    let engine = open_settled(&restored, "open restored");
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
    backup_settled(&restored, &backup2, false).expect("second backup");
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
    backup_settled(&data, &backup, false).expect("backup");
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
    backup_settled(&data, &backup, false).expect("retake backup");
    verify_backup(&backup).expect("verify retaken backup");
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore retaken backup");
    let engine = open_settled(&restored, "open restored");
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
    backup_settled(&data, &backup, false).expect("backup serial tree");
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
    let before = ids(&open_settled(&restored, "open restored"));
    assert!(!before.is_empty());
    let max_before = *before.iter().max().expect("max id");

    // Continue on the restored tree; ids must advance, not repeat.
    let restored2 = tmp.path().join("restored-continue");
    restore_backup(&backup, &restored2).expect("restore again");
    let e2 = open_settled(&restored2, "open restored2");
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

/// Files named `name` anywhere under `root` (column files live in
/// `<date>/t/` raw or in a sealed `<date>/t/gen-N/` generation).
fn find_named_files(root: &Path, name: &str) -> Vec<std::path::PathBuf> {
    fn walk(dir: &Path, name: &str, out: &mut Vec<std::path::PathBuf>) {
        for entry in fs::read_dir(dir).expect("read_dir") {
            let p = entry.expect("entry").path();
            if p.is_dir() {
                walk(&p, name, out);
            } else if p.file_name().map(|n| n == name).unwrap_or(false) {
                out.push(p);
            }
        }
    }
    let mut out = Vec::new();
    walk(root, name, &mut out);
    out.sort();
    out
}

/// Build a stopped data dir holding one sealed partition (SEAL
/// publishes a generation + `.checksums` sidecar), return its path.
fn sealed_stopped_tree(tmp: &Path) -> std::path::PathBuf {
    let data = tmp.join("data");
    fs::create_dir_all(&data).expect("create data dir");
    {
        let engine = Engine::open(&data).expect("open");
        ok(&engine, CREATE);
        let mut rows = String::new();
        for i in 0..20 {
            if !rows.is_empty() {
                rows.push_str(", ");
            }
            rows.push_str(&format!(
                "('2026-12-11 10:{i:02}:00', 'S{}', {}.0, {i})",
                i % 3,
                i as f64
            ));
        }
        ok(&engine, &format!("INSERT INTO t VALUES {rows}"));
        ok(&engine, "SEAL TABLE t");
    }
    wait_data_dir_unlocked(&data);
    assert!(
        !find_named_files(&data, ".checksums").is_empty(),
        "SEAL must publish a .checksums sidecar"
    );
    assert!(
        !find_named_files(&data, "qty").is_empty(),
        "sealed tree must hold qty column files"
    );
    data
}

/// MED (reviewer repro): truncating a sealed `qty` column
/// file to 16 zero bytes must refuse the offline backup (naming the
/// file) instead of silently shipping damaged data as valid;
/// `--allow-corrupt` ships a manifest-marked backup that plain
/// verify reports, deep verify refuses, and restore refuses unless
/// explicitly allowed.
#[test]
fn offline_backup_refuses_truncated_column_unless_allow_corrupt() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = sealed_stopped_tree(tmp.path());
    for p in find_named_files(&data, "qty") {
        fs::write(&p, [0u8; 16]).expect("truncate qty");
    }

    let dest = tmp.path().join("backup-corrupt");
    let err = backup_settled(&data, &dest, false).expect_err("corrupt source must refuse backup");
    let msg = err.to_string();
    assert!(
        msg.contains("qty") && msg.contains(".checksums"),
        "refusal must name the file and sidecar: {msg}"
    );
    assert!(
        !dest.exists(),
        "refused backup must not create the destination"
    );

    // Allow-corrupt: backup ships, explicitly marked.
    let marked = tmp.path().join("backup-marked");
    let report = backup_settled(&data, &marked, true).expect("allow-corrupt backup");
    assert!(
        !report.source_corrupt_files.is_empty()
            && report
                .source_corrupt_files
                .iter()
                .any(|s| s.contains("qty")),
        "report must list corrupt source files: {:?}",
        report.source_corrupt_files
    );
    let manifest = fs::read_to_string(marked.join(BACKUP_MANIFEST_NAME)).expect("marked manifest");
    assert!(
        manifest.contains("source_corrupt\t") && manifest.contains("qty"),
        "manifest must record source_corrupt lines:\n{manifest}"
    );

    // Plain verify sees through the manifest self-consistency and
    // reports the marks; deep verify refuses outright.
    let v = verify_backup(&marked).expect("plain verify of marked backup");
    assert!(
        !v.source_corrupt.is_empty(),
        "verify report must carry source_corrupt marks"
    );
    let deep_err = verify_backup_deep(&marked).expect_err("deep verify must refuse marked backup");
    assert!(
        deep_err.to_string().contains("source_corrupt"),
        "{deep_err}"
    );

    // Restore refuses the marked backup (target untouched) unless allowed.
    let restored = tmp.path().join("restored-strict");
    let rerr = restore_backup(&marked, &restored).expect_err("strict restore must refuse");
    assert!(rerr.to_string().contains("source_corrupt"), "{rerr}");
    assert!(!restored.exists());
    restore_backup_allow_corrupt(&marked, &restored, true).expect("allow-corrupt restore");
}

/// Same-length bit damage (flip one byte of `qty`) is caught by the
/// sidecar prefix CRC exactly like truncation.
#[test]
fn offline_backup_refuses_bit_flipped_column() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = sealed_stopped_tree(tmp.path());
    let mut flipped = 0;
    for p in find_named_files(&data, "qty") {
        let mut bytes = fs::read(&p).expect("read qty");
        if bytes.is_empty() {
            continue; // epoch placeholder files carry no rows
        }
        bytes[0] ^= 0xFF;
        fs::write(&p, &bytes).expect("flip qty byte");
        flipped += 1;
    }
    assert!(flipped > 0, "must flip at least one non-empty qty file");
    let dest = tmp.path().join("backup-bitflip");
    let err =
        backup_settled(&data, &dest, false).expect_err("bit-flipped source must refuse backup");
    assert!(
        err.to_string().contains("qty"),
        "refusal must name the flipped file: {err}"
    );
    assert!(!dest.exists());
}

/// HIGH A (offline half): deleting a whole column file —
/// sealed, raw keyed or open — must refuse the offline backup
/// naming the file, and `--allow-corrupt` ships it only marked
/// (plain verify reports the mark + missing column, deep verify
/// and strict restore refuse). Zero-length truncation of a
/// recorded column refuses identically.
#[test]
fn offline_backup_refuses_missing_and_zero_length_columns() {
    // Sealed clustered `t.qty`: missing file.
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = sealed_stopped_tree(tmp.path());
    let qtys: Vec<_> = find_named_files(&data, "qty")
        .into_iter()
        .filter(|p| fs::metadata(p).map(|m| m.len() > 0).unwrap_or(false))
        .collect();
    assert!(!qtys.is_empty());
    for p in &qtys {
        fs::remove_file(p).expect("delete sealed qty");
    }
    let dest = tmp.path().join("backup-missing-sealed");
    let err = backup_settled(&data, &dest, false).expect_err("missing sealed column must refuse");
    assert!(
        err.to_string().contains("qty"),
        "refusal must name file: {err}"
    );
    assert!(!dest.exists(), "refused backup must not create destination");

    // allow-corrupt ships marked; verify/restore enforce it.
    let marked = tmp.path().join("backup-missing-marked");
    let report = backup_settled(&data, &marked, true).expect("allow-corrupt backup");
    assert!(
        report
            .source_corrupt_files
            .iter()
            .any(|s| s.contains("qty")),
        "marks must name qty: {:?}",
        report.source_corrupt_files
    );
    let v = verify_backup(&marked).expect("plain verify of marked backup");
    assert!(!v.source_corrupt.is_empty(), "verify must carry marks");
    assert!(
        v.missing_columns.iter().any(|s| s.contains("qty")),
        "verify must report the missing column: {:?}",
        v.missing_columns
    );
    assert!(
        verify_backup_deep(&marked).is_err(),
        "deep verify must refuse"
    );
    let restored = tmp.path().join("restored-strict");
    assert!(
        restore_backup(&marked, &restored).is_err(),
        "strict restore must refuse"
    );
    assert!(!restored.exists());
    restore_backup_allow_corrupt(&marked, &restored, true).expect("allow-corrupt restore");

    // Sealed `t.qty`: zero-length file (recorded length > 0).
    let tmp2 = tempfile::tempdir().expect("tempdir");
    let data2 = sealed_stopped_tree(tmp2.path());
    for p in find_named_files(&data2, "qty") {
        fs::write(&p, []).expect("zero qty");
    }
    let dest2 = tmp2.path().join("backup-zero-sealed");
    let err2 =
        backup_settled(&data2, &dest2, false).expect_err("zero-length sealed column must refuse");
    assert!(
        err2.to_string().contains("qty"),
        "refusal must name file: {err2}"
    );
    assert!(!dest2.exists());
}

/// Build a stopped tree with one raw (unsealed) table `create` +
/// `insert` rows, keyed or open plain. Returns the data dir.
fn raw_stopped_tree(tmp: &Path, create: &str, insert: &str) -> PathBuf {
    let data = tmp.join("data");
    fs::create_dir_all(&data).expect("create data dir");
    {
        let engine = Engine::open(&data).expect("open");
        ok(&engine, create);
        ok(&engine, insert);
    }
    wait_data_dir_unlocked(&data);
    data
}

fn nonempty_files(root: &Path, name: &str) -> Vec<PathBuf> {
    find_named_files(root, name)
        .into_iter()
        .filter(|p| fs::metadata(p).map(|m| m.len() > 0).unwrap_or(false))
        .collect()
}

/// HIGH A: raw keyed and open partitions — missing and
/// zero-length column files refuse the offline backup identically.
#[test]
fn offline_backup_refuses_missing_and_zero_columns_keyed_and_open() {
    // Keyed `k(id PK, v)`: delete `v`.
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = raw_stopped_tree(
        tmp.path(),
        "CREATE TABLE k (id LONG PRIMARY KEY, v LONG)",
        "INSERT INTO k VALUES (1, 10), (2, 20), (3, 30)",
    );
    let vs = nonempty_files(&data, "v");
    assert!(!vs.is_empty(), "keyed tree must hold v files: {data:?}");
    for p in &vs {
        fs::remove_file(p).expect("delete keyed v");
    }
    let dest = tmp.path().join("backup-keyed-missing");
    let err = backup_settled(&data, &dest, false).expect_err("missing keyed column must refuse");
    assert!(
        err.to_string().contains("k/v"),
        "refusal must name k/v: {err}"
    );
    assert!(!dest.exists());

    // Keyed: zero-length `v`.
    let tmp2 = tempfile::tempdir().expect("tempdir");
    let data2 = raw_stopped_tree(
        tmp2.path(),
        "CREATE TABLE k (id LONG PRIMARY KEY, v LONG)",
        "INSERT INTO k VALUES (1, 10), (2, 20), (3, 30)",
    );
    for p in nonempty_files(&data2, "v") {
        fs::write(&p, []).expect("zero keyed v");
    }
    let dest2 = tmp2.path().join("backup-keyed-zero");
    let err2 =
        backup_settled(&data2, &dest2, false).expect_err("zero-length keyed column must refuse");
    assert!(
        err2.to_string().contains("k/v"),
        "refusal must name k/v: {err2}"
    );
    assert!(!dest2.exists());

    // Open (unsealed, unclustered) `o(id, v)`: delete `v`.
    let tmp3 = tempfile::tempdir().expect("tempdir");
    let data3 = raw_stopped_tree(
        tmp3.path(),
        "CREATE TABLE o (id LONG, v LONG)",
        "INSERT INTO o VALUES (1, 10), (2, 20), (3, 30)",
    );
    let vs3 = nonempty_files(&data3, "v");
    assert!(!vs3.is_empty(), "open tree must hold v files");
    for p in &vs3 {
        fs::remove_file(p).expect("delete open v");
    }
    let dest3 = tmp3.path().join("backup-open-missing");
    let err3 = backup_settled(&data3, &dest3, false).expect_err("missing open column must refuse");
    assert!(
        err3.to_string().contains("o/v"),
        "refusal must name o/v: {err3}"
    );
    assert!(!dest3.exists());

    // Open: zero-length `v`.
    let tmp4 = tempfile::tempdir().expect("tempdir");
    let data4 = raw_stopped_tree(
        tmp4.path(),
        "CREATE TABLE o (id LONG, v LONG)",
        "INSERT INTO o VALUES (1, 10), (2, 20), (3, 30)",
    );
    for p in nonempty_files(&data4, "v") {
        fs::write(&p, []).expect("zero open v");
    }
    let dest4 = tmp4.path().join("backup-open-zero");
    let err4 =
        backup_settled(&data4, &dest4, false).expect_err("zero-length open column must refuse");
    assert!(
        err4.to_string().contains("o/v"),
        "refusal must name o/v: {err4}"
    );
    assert!(!dest4.exists());
}

/// MED-2: prefix-only verification must be reported
/// honestly. Extending a column past its recorded length (stale
/// sidecar tail) and dropping a sidecar entry (stale sidecar
/// missing a schema column) both ship — recorded bytes still
/// verify — but coverage fields must show partial verification
/// with verified bytes < total bytes, never full assurance.
#[test]
fn offline_backup_reports_partial_coverage_for_stale_sidecar() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = sealed_stopped_tree(tmp.path());
    // Extend a sealed qty past its recorded length.
    for p in nonempty_files(&data, "qty") {
        let mut bytes = fs::read(&p).expect("read qty");
        bytes.extend_from_slice(&[0xAB; 16]);
        fs::write(&p, &bytes).expect("extend qty");
    }
    let dest = tmp.path().join("backup-extended");
    let report = backup_settled(&data, &dest, false).expect("extended column backup ships");
    assert!(
        report.source_corrupt_files.is_empty(),
        "recorded prefix still verifies: {:?}",
        report.source_corrupt_files
    );
    assert!(
        report.source_partially_verified_files >= 1,
        "stale tail must count partially verified: {report:?}"
    );
    assert!(
        report.source_verified_bytes < report.source_total_bytes,
        "coverage must show verified < total: {report:?}"
    );

    // Drop the qty entry from the sidecar (valid trailer CRC): the
    // file is present but uncovered — partially verified, not
    // silently counted as verified, and not corrupt per se.
    for sc in find_named_files(&data, ".checksums") {
        let text = fs::read_to_string(&sc).expect("read sidecar");
        let body_end = text.rfind("#end ").expect("trailer");
        let body = &text[..body_end];
        let kept: Vec<&str> = body
            .lines()
            .filter(|ln| !ln.split_whitespace().next().is_some_and(|n| n == "qty"))
            .collect();
        let mut new_body = kept.join("\n");
        new_body.push('\n');
        fs::write(
            &sc,
            format!("{new_body}#end {:08x}\n", crc32c(new_body.as_bytes())),
        )
        .expect("rewrite sidecar without qty");
    }
    let dest2 = tmp.path().join("backup-missing-entry");
    let report2 = backup_settled(&data, &dest2, false).expect("missing-entry backup ships");
    assert!(
        report2.source_partially_verified_files >= 1,
        "uncovered qty must count partially verified: {report2:?}"
    );
    assert!(
        report2.source_verified_bytes < report2.source_total_bytes,
        "coverage must show verified < total: {report2:?}"
    );
}

/// LOW-1 (offline half, pinned): a symlinked column file
/// refuses the offline backup (the online half is covered in
/// `backup_online.rs`).
#[cfg(unix)]
#[test]
fn offline_backup_refuses_symlinked_column() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = sealed_stopped_tree(tmp.path());
    for p in nonempty_files(&data, "qty") {
        let orig = p.with_extension("orig");
        fs::rename(&p, &orig).expect("rename qty aside");
        std::os::unix::fs::symlink(&orig, &p).expect("symlink qty");
    }
    let dest = tmp.path().join("backup-symlink");
    let err = backup_settled(&data, &dest, false).expect_err("symlinked column must refuse");
    assert!(
        err.to_string().contains("symlink"),
        "refusal must say symlink: {err}"
    );
    assert!(!dest.exists());
}

/// STEP 4 (txdml3): orphan `.checksums-<pid>-<n>.tmp` staging files
/// left by a crash mid-write are (a) never shipped by the offline
/// backup and (b) swept at the next engine open when the writer pid
/// is dead — while a fresh temp of a live writer (this process)
/// survives the sweep.
#[test]
fn orphan_checksums_temps_skipped_by_offline_backup_and_swept_at_open() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    {
        let engine = Engine::open(&data).expect("open");
        ok(&engine, CREATE);
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1), \
             ('2026-12-11 10:00:01', 'BBB', 2.0, 2)",
        );
    }
    wait_data_dir_unlocked(&data);
    // A genuinely dead pid: spawn a short-lived child, reap it, and
    // plant its orphans (1000 of them, per the STEP 4 repro shape).
    let dead_pid = {
        let exe = std::env::current_exe().expect("current exe");
        let mut child = std::process::Command::new(exe)
            .args(["--exact", "no_such_test_anywhere", "--nocapture"])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn short-lived child");
        let pid = child.id();
        let _ = child.wait();
        pid
    };
    let part_dir = data.join("2026.12.11").join("t");
    assert!(
        part_dir.is_dir(),
        "partition dir missing: {}",
        part_dir.display()
    );
    let mut planted: Vec<PathBuf> = Vec::new();
    for n in 0..1000 {
        let p = part_dir.join(format!(".checksums-{dead_pid}-{n}.tmp"));
        fs::write(&p, b"orphan").expect("plant orphan");
        planted.push(p);
    }
    let own_pid = std::process::id();
    let own_fresh = part_dir.join(format!(".checksums-{own_pid}-7.tmp"));
    fs::write(&own_fresh, b"live writer").expect("plant own-pid temp");
    let legacy_fresh = part_dir.join(".checksums.tmp");
    fs::write(&legacy_fresh, b"legacy").expect("plant legacy temp");
    let keep = part_dir.join("keep.me");
    fs::write(&keep, b"keep").expect("plant keep file");

    // (a) Offline backup ships none of the staging temps.
    let dest = tmp.path().join("backup-orphans");
    backup_settled(&data, &dest, false).expect("offline backup over orphan temps");
    let shipped = tree_map(&dest.join(BACKUP_DATA_DIR));
    assert!(
        shipped.keys().all(|rel| !rel
            .rsplit('/')
            .next()
            .is_some_and(|name| { name.starts_with(".checksums") && name.ends_with(".tmp") })),
        "offline backup shipped a staging temp: {:?}",
        shipped
            .keys()
            .filter(|k| k.contains(".checksums"))
            .collect::<Vec<_>>()
    );
    assert!(
        shipped.keys().any(|rel| rel.ends_with("keep.me")),
        "keep.me lost"
    );
    let manifest = fs::read_to_string(dest.join(BACKUP_MANIFEST_NAME)).expect("manifest");
    assert!(
        !manifest.contains(".checksums-") && !manifest.contains(".checksums.tmp"),
        "manifest names a staging temp"
    );

    // (b) The next engine open sweeps the dead-pid orphans only.
    {
        let _engine = Engine::open(&data).expect("reopen");
    }
    for p in &planted {
        assert!(!p.exists(), "dead-pid orphan not swept: {}", p.display());
    }
    assert!(own_fresh.exists(), "fresh own-pid temp wrongly swept");
    assert!(
        legacy_fresh.exists(),
        "fresh legacy temp wrongly swept (age rule)"
    );
    assert!(keep.exists(), "unrelated file swept");
}

/// Issue #210: a table that was renamed (and survives to backup
/// time) must pass the offline backup pre-check, restore, verify
/// clean in the restored tree, and reopen with its rows — the
/// `#table` identity audit follows the table, not its current name.
#[test]
fn offline_backup_after_rename_restores_and_verifies() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    fs::create_dir_all(&data).expect("create data dir");
    {
        let engine = Engine::open(&data).expect("open");
        ok(&engine, CREATE);
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1.0, 1), \
             ('2026-12-11 10:01:00', 'B', 2.0, 2), \
             ('2026-12-12 10:00:00', 'A', 3.0, 3)",
        );
        ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
        ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
        ok(&engine, "ALTER TABLE t RENAME TO t2");
    }
    wait_data_dir_unlocked(&data);

    // verify-data on the renamed source tree is clean.
    let reports = esuyo_tsdb::verify_data_dir(&data).expect("verify-data");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "renamed source must verify clean: {:?}",
        reports
            .iter()
            .flat_map(|(_, r)| r.meta_issues.iter().cloned())
            .collect::<Vec<_>>()
    );

    let backup = tmp.path().join("backup");
    backup_settled(&data, &backup, false).expect("offline backup of renamed table");
    verify_backup(&backup).expect("verify backup");

    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore");
    let reports = esuyo_tsdb::verify_data_dir(&restored).expect("verify restored");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "restored renamed tree must verify clean"
    );

    let engine = open_settled(&restored, "reopen restored");
    let got = engine
        .execute("SELECT qty, sym FROM t2 ORDER BY qty")
        .expect("select renamed");
    match got {
        QueryResult::Rows(rs) => assert_eq!(
            rs.to_text_rows(),
            vec![
                vec![Some("1".into()), Some("A".into())],
                vec![Some("2".into()), Some("B".into())],
                vec![Some("3".into()), Some("A".into())],
            ]
        ),
        other => panic!("expected rows, got {other:?}"),
    }
    eprintln!("offline-backup-after-rename cases examined: N=1 backup+restore+verify");
}

/// Issue #227: when a tree carries epoch evidence (some
/// `name_epoch` line exists), a table whose own epoch line is
/// missing or `0` must not fall back to accepting its single
/// consistent partition id. A real rename into a name always
/// persists a nonzero `name_epoch` line for it, so a foreign
/// `#table` id there is damage: `verify-data` flags it and the
/// offline-backup pre-check (same shared rule) refuses the tree.
/// Crafted shapes mirror the reviewer's comparison cases 07
/// (line for `a` removed, `b`'s kept) and 12 (`a`'s line zeroed).
#[test]
fn verify_data_flags_foreign_id_when_epoch_line_missing_or_zero() {
    fn copy_dir_all(src: &Path, dst: &Path) {
        fs::create_dir_all(dst).expect("mkdir copy");
        for entry in fs::read_dir(src).expect("read copy src") {
            let entry = entry.expect("copy entry");
            let to = dst.join(entry.file_name());
            if entry.path().is_dir() {
                copy_dir_all(&entry.path(), &to);
            } else {
                fs::copy(entry.path(), &to).expect("copy file");
            }
        }
    }
    fn table_id_of(part: &Path) -> u64 {
        let text = fs::read_to_string(part.join(".schema")).expect("read .schema");
        text.lines()
            .find_map(|l| l.strip_prefix("#table "))
            .expect("#table line")
            .trim()
            .parse::<u64>()
            .expect("#table id parses")
    }
    fn set_table_id(part: &Path, id: u64) {
        let path = part.join(".schema");
        let text = fs::read_to_string(&path).expect("read .schema");
        let out: Vec<String> = text
            .lines()
            .map(|l| {
                if l.starts_with("#table ") {
                    format!("#table {id}")
                } else {
                    l.to_string()
                }
            })
            .collect();
        fs::write(&path, out.join("\n") + "\n").expect("write .schema");
    }
    fn parts_of(root: &Path, table: &str) -> Vec<PathBuf> {
        let mut found: Vec<PathBuf> = fs::read_dir(root)
            .expect("read root")
            .flatten()
            .map(|e| e.path().join(table))
            .filter(|p| p.join(".schema").exists())
            .collect();
        found.sort();
        assert!(!found.is_empty(), "expected partitions for {table}");
        found
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let tpl = tmp.path().join("tpl");
    {
        let engine = Engine::open(&tpl).expect("open");
        for tbl in ["a", "b"] {
            ok(
                &engine,
                &format!("CREATE TABLE {tbl} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)"),
            );
            ok(
                &engine,
                &format!("INSERT INTO {tbl} VALUES ('2026-12-11 10:00:00', 'A', 1.5, 1)"),
            );
        }
    }
    wait_data_dir_unlocked(&tpl);
    // Baseline: the product-made tree verifies clean.
    let reports = esuyo_tsdb::verify_data_dir(&tpl).expect("verify baseline");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "baseline tree must verify clean: {:?}",
        reports
            .iter()
            .flat_map(|(_, r)| r.meta_issues.iter().cloned())
            .collect::<Vec<_>>()
    );

    // `61`/`62` are the hex encodings of "a"/"b".
    for (case, zero_a_line) in [("07-missing-line", false), ("12-zero-line", true)] {
        let root = tmp.path().join(case);
        copy_dir_all(&tpl, &root);
        let a_parts = parts_of(&root, "a");
        let b_id = table_id_of(&parts_of(&root, "b")[0]);

        // Ensure epoch evidence for `b` exists, then shape `a`'s
        // line per the case (absent, or present-but-zero).
        let state_path = root.join(".repl_state");
        let mut text = fs::read_to_string(&state_path).unwrap_or_else(|_| {
            "mode=manual\nrole=standalone\nterm=1\nnode_id=n1\napplied_seq=0\n\
             synced_seq=0\nseal_synced_seq=0\nlast_write_seq=0\nacked_floor=0\nleader=\n\
             needs_snapshot_seq=0\nneeds_snapshot_reason=\n"
                .to_string()
        });
        let mut lines: Vec<String> = text
            .lines()
            // Hand-rewritten state: strip the stale CRC trailer
            // here; a fresh one is recomputed over the rewritten
            // body below (the loader requires a verifying trailer).
            .filter(|l| !l.starts_with("name_epoch=61\t") && !l.starts_with("crc="))
            .map(str::to_string)
            .collect();
        if !lines.iter().any(|l| l.starts_with("name_epoch=62\t")) {
            lines.push(format!("name_epoch=62\t9\t{b_id}"));
        }
        if zero_a_line {
            lines.push("name_epoch=61\t9\t0".to_string());
        }
        text = lines.join("\n") + "\n";
        let sealed = format!(
            "{text}crc={:08x}\n",
            esuyo_tsdb::repl::log::crc32c(text.as_bytes())
        );
        fs::write(&state_path, sealed).expect("write .repl_state");

        // Foreign id on every partition of `a` (uniformly flipped,
        // like case 07/12's single kept partition).
        let foreign = table_id_of(&a_parts[0]) + 99991;
        for p in &a_parts {
            set_table_id(p, foreign);
        }

        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify crafted");
        let a_issues: Vec<String> = reports
            .iter()
            .filter(|(part, _)| part.ends_with("a"))
            .flat_map(|(_, r)| r.meta_issues.iter().cloned())
            .collect();
        assert!(
            a_issues.iter().any(|i| i.contains("#table id")),
            "case {case}: foreign #table id must be flagged on a: {a_issues:?}"
        );
        // The shared rule also refuses the offline backup.
        assert!(
            backup_data_dir(&root, &tmp.path().join(format!("{case}-bak"))).is_err(),
            "case {case}: offline backup must refuse the flagged tree"
        );
        eprintln!("case {case}: foreign id {foreign} flagged, backup refused");
    }
    eprintln!("verify-data epoch-line cases examined: N=2 crafted trees (+ baseline)");
}
