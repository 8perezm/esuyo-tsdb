//! SIGKILL-residue transient temps (#588 `.repl_state.tmp.*`, #615
//! `.roles.tmp`): files left between a temp write and its atomic
//! rename must never accumulate in a data root and never ship in an
//! offline backup, an online backup or a replication snapshot.
//!
//! The safety rule under test is *provable* leftovers only:
//! - a fresh exclusive root-lock holder (writer open or offline
//!   lock) may sweep them — no live writer can exist then;
//! - a shared same-process open or a read-only foreign-held open
//!   must sweep nothing (a live writer may own the temp);
//! - live-tree walks (online backup, snapshot) only *exclude* by
//!   name: they must never delete the source file.
//!
//! The kill-9 case is a real child process: it seeds a tree, writes
//! the exact on-disk residue a SIGKILL mid-persist leaves, signals
//! readiness and parks; the parent SIGKILLs it, proves the residue
//! survived the kill, then restarts and proves the sweep.

#![cfg(feature = "server")]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::ops::{
    backup_data_dir, backup_online, restore_backup, verify_backup, OnlineBackupOptions,
    BACKUP_DATA_DIR, BACKUP_MANIFEST_NAME,
};
use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplMode, ReplState, Role};

const TMP_NAMES: [&str; 4] = [
    ".roles.tmp",
    ".roles.bak.tmp",
    ".repl_state.tmp.424242.0",
    ".repl_state.tmp.424242.1",
];

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("rows") {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

/// Seed a stopped-equivalent tree: one table with one row and one
/// role with a password (so a real `.roles` catalog exists).
fn seed(root: &Path) {
    let engine = Engine::open(root).expect("seed open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'ACME', 7)",
    );
    ok(
        &engine,
        "CREATE ROLE alice588 LOGIN PASSWORD 'Str0ng!Passw0rd'",
    );
}

/// Plant the four residue names with sentinel bytes.
fn plant(root: &Path) {
    for name in TMP_NAMES {
        fs::write(root.join(name), b"torn-residue-sentinel").expect("plant residue");
    }
}

fn present_tmps(root: &Path) -> Vec<String> {
    TMP_NAMES
        .iter()
        .filter(|name| root.join(name).exists())
        .map(|name| name.to_string())
        .collect()
}

/// Every relative path under `root` whose *root-level* name is a
/// residue temp (recursive walk; used on backup/snapshot trees).
fn shipped_tmps(root: &Path) -> Vec<String> {
    fn walk(dir: &Path, out: &mut Vec<String>) {
        let Ok(rd) = fs::read_dir(dir) else { return };
        for entry in rd.flatten() {
            let p = entry.path();
            if p.is_dir() {
                walk(&p, out);
            } else {
                let name = entry.file_name().to_string_lossy().into_owned();
                if TMP_NAMES.contains(&name.as_str()) || name.starts_with(".repl_state.tmp") {
                    out.push(p.to_string_lossy().into_owned());
                }
            }
        }
    }
    let mut out = Vec::new();
    walk(root, &mut out);
    out.sort();
    out
}

fn assert_seeded_intact(engine: &Engine, root: &Path, ctx: &str) {
    let r = rows(engine, "SELECT sym, qty FROM t");
    assert_eq!(r.len(), 1, "{ctx}: seeded row lost: {r:?}");
    assert_eq!(r[0][1].as_deref(), Some("7"), "{ctx}: row changed: {r:?}");
    assert!(
        engine.role_can_login("alice588"),
        "{ctx}: committed .roles catalog lost"
    );
    assert!(root.join(".roles").is_file(), "{ctx}: .roles file missing");
}

#[test]
fn fresh_writer_open_sweeps_root_tmps_shared_and_readonly_do_not() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().join("data");
    fs::create_dir_all(&root).expect("data dir");
    seed(&root);
    let roles_before = fs::read(root.join(".roles")).expect(".roles before");

    // Live-writer guard, same process: a second open shares the
    // first engine's lock (not fresh), so it must delete nothing —
    // the first engine may be mid-persist on `.roles.tmp` now.
    let e1 = Engine::open(&root).expect("open e1");
    plant(&root);
    let e2 = Engine::open(&root).expect("open e2 (shared)");
    assert_eq!(
        present_tmps(&root),
        TMP_NAMES.to_vec(),
        "shared same-process open swept a possibly-live temp; \
         N={} residue files must survive until a fresh lock",
        TMP_NAMES.len()
    );
    for name in TMP_NAMES {
        assert_eq!(
            fs::read(root.join(name)).expect("residue readable"),
            b"torn-residue-sentinel",
            "shared open touched {name}"
        );
    }
    drop(e2);
    drop(e1);
    eprintln!("tmpres-588 cases examined: N=4 shared-open survivors");

    // Read-only guard, foreign holder: another fd holds `.lock`, so
    // this open degrades to read-only and must clean nothing.
    let lock_file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join(".lock"))
        .expect("open .lock");
    lock_file.try_lock().expect("foreign .lock held");
    let ero = Engine::open(&root).expect("read-only open");
    assert_eq!(
        present_tmps(&root).len(),
        TMP_NAMES.len(),
        "read-only open swept residue it cannot prove leftover"
    );
    drop(ero);
    drop(lock_file);
    eprintln!("tmpres-588 cases examined: N=4 read-only survivors");

    // Fresh exclusive writer open: no live writer can exist, so
    // every planted residue file is provably leftover and swept,
    // while `.roles` and the data stay byte-identical.
    let e3 = Engine::open(&root).expect("fresh open");
    assert!(
        present_tmps(&root).is_empty(),
        "fresh open left residue behind: {:?}",
        present_tmps(&root)
    );
    assert_eq!(
        fs::read(root.join(".roles")).expect(".roles after"),
        roles_before,
        "sweep must not touch the committed .roles"
    );
    assert_seeded_intact(&e3, &root, "fresh sweep");
    eprintln!("tmpres-588 cases examined: N=4 fresh-open swept");
}

#[test]
fn offline_backup_and_restore_ship_no_root_tmps() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().join("data");
    fs::create_dir_all(&root).expect("data dir");
    seed(&root);
    plant(&root);
    assert_eq!(present_tmps(&root).len(), TMP_NAMES.len());

    let backup = tmp.path().join("backup");
    backup_data_dir(&root, &backup).expect("offline backup over residue");
    assert!(
        shipped_tmps(&backup.join(BACKUP_DATA_DIR)).is_empty(),
        "offline backup shipped residue: {:?}",
        shipped_tmps(&backup.join(BACKUP_DATA_DIR))
    );
    let manifest = fs::read_to_string(backup.join(BACKUP_MANIFEST_NAME)).expect("manifest");
    for name in TMP_NAMES {
        assert!(!manifest.contains(name), "manifest names residue {name}");
    }
    // The offline run holds the source lock fresh, so the source
    // residue is provably leftover and swept there too — repeated
    // crash loops cannot accumulate root junk.
    assert!(
        present_tmps(&root).is_empty(),
        "offline backup left source residue: {:?}",
        present_tmps(&root)
    );

    verify_backup(&backup).expect("verify offline backup");
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore offline backup");
    assert!(
        shipped_tmps(&restored).is_empty(),
        "restored tree carries residue: {:?}",
        shipped_tmps(&restored)
    );
    let engine = Engine::open(&restored).expect("open restored");
    assert_seeded_intact(&engine, &restored, "offline restore");
    eprintln!("tmpres-588 cases examined: N=4 offline backup+restore clean");
}

fn repl_engine(root: &Path, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        mode: ReplMode::Manual,
        node_id: node.to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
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
fn online_backup_and_snapshot_exclude_tmps_without_deleting_live_source() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().join("leader");
    fs::create_dir_all(&root).expect("leader dir");
    let (leader, lstate) = repl_engine(&root, "lead588");
    ok(
        &leader,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)",
    );
    ok(
        &leader,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'ACME', 7)",
    );
    ok(
        &leader,
        "CREATE ROLE alice588 LOGIN PASSWORD 'Str0ng!Passw0rd'",
    );

    // Residue present on the LIVE tree (a writer may own these
    // names): walks must exclude them by name and delete nothing.
    plant(&root);

    let snap_dir = tmp.path().join("snap");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot");
    assert!(
        manifest.entries.iter().all(|e| !tmp_name(&e.path)),
        "snapshot manifest lists residue: {:?}",
        manifest.entries.iter().map(|e| &e.path).collect::<Vec<_>>()
    );
    assert!(
        shipped_tmps(&snap_dir).is_empty(),
        "snapshot tree ships residue: {:?}",
        shipped_tmps(&snap_dir)
    );
    assert_eq!(
        present_tmps(&root).len(),
        TMP_NAMES.len(),
        "snapshot walk deleted a possibly-live source temp"
    );

    let backup = tmp.path().join("online-backup");
    backup_online(&leader, &backup, &OnlineBackupOptions::default()).expect("online backup");
    assert!(
        shipped_tmps(&backup.join(BACKUP_DATA_DIR)).is_empty(),
        "online backup ships residue: {:?}",
        shipped_tmps(&backup.join(BACKUP_DATA_DIR))
    );
    let bmanifest = fs::read_to_string(backup.join(BACKUP_MANIFEST_NAME)).expect("manifest");
    for name in TMP_NAMES {
        assert!(!bmanifest.contains(name), "online manifest names {name}");
    }
    assert_eq!(
        present_tmps(&root).len(),
        TMP_NAMES.len(),
        "online backup deleted a possibly-live source temp"
    );

    // Install the snapshot on a follower: clean tree, intact data.
    let froot = tmp.path().join("follower");
    fs::create_dir_all(&froot).expect("follower dir");
    let (follower, fstate) = repl_engine(&froot, "follower588");
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false).expect("install snapshot");
    assert!(
        shipped_tmps(&froot).is_empty(),
        "installed follower tree carries residue: {:?}",
        shipped_tmps(&froot)
    );
    assert_seeded_intact(&follower, &froot, "snapshot install");
    eprintln!("tmpres-588 cases examined: N=4 snapshot+online backup exclude-only");
}

fn tmp_name(rel: &str) -> bool {
    let name = rel.rsplit('/').next().unwrap_or(rel);
    !rel.contains('/') && (TMP_NAMES.contains(&name) || name.starts_with(".repl_state.tmp"))
}

fn kill9_child(dir: &Path, ready: &Path) {
    let engine = Engine::open(dir).expect("child open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'ACME', 7)",
    );
    ok(
        &engine,
        "CREATE ROLE alice588 LOGIN PASSWORD 'Str0ng!Passw0rd'",
    );
    // Exact on-disk state a SIGKILL between temp-create and rename
    // leaves, then park so the parent's kill lands with the residue
    // present and no cleanup can run.
    plant(dir);
    fs::write(ready, b"ready").expect("ready file");
    loop {
        std::thread::park();
    }
}

#[test]
fn sigkill_leaves_residue_restart_sweeps_and_data_intact() {
    if std::env::var("ESUYO_TMPRES588_CHILD").ok().as_deref() == Some("1") {
        let dir = PathBuf::from(std::env::var("ESUYO_TMPRES588_DIR").expect("child dir"));
        let ready = PathBuf::from(std::env::var("ESUYO_TMPRES588_READY").expect("child ready"));
        kill9_child(&dir, &ready);
        return;
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().join("data");
    fs::create_dir_all(&root).expect("data dir");
    let ready = tmp.path().join("ready");
    let mut child = Command::new(std::env::current_exe().expect("current exe"))
        .args([
            "--exact",
            "sigkill_leaves_residue_restart_sweeps_and_data_intact",
            "--nocapture",
        ])
        .env("ESUYO_TMPRES588_CHILD", "1")
        .env("ESUYO_TMPRES588_DIR", &root)
        .env("ESUYO_TMPRES588_READY", &ready)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn child");

    let deadline = Instant::now() + Duration::from_secs(15);
    while !ready.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    if !ready.exists() {
        let _ = child.kill();
        let _ = child.wait();
        panic!("kill-9 child never signalled readiness");
    }
    let roles_before = fs::read(root.join(".roles")).expect(".roles before kill");
    assert_eq!(
        present_tmps(&root).len(),
        TMP_NAMES.len(),
        "child residue missing before kill"
    );
    let _ = child.kill(); // SIGKILL on Unix: no destructors, no cleanup
    let status = child.wait().expect("wait killed child");
    eprintln!("tmpres-588 kill9 child status: {status}");
    assert_eq!(
        present_tmps(&root).len(),
        TMP_NAMES.len(),
        "residue must survive the SIGKILL (that is the bug shape)"
    );
    eprintln!("tmpres-588 cases examined: N=4 residue after SIGKILL");

    let engine = Engine::open(&root).expect("restart after SIGKILL");
    assert!(
        present_tmps(&root).is_empty(),
        "restart did not sweep SIGKILL residue: {:?}",
        present_tmps(&root)
    );
    assert_eq!(
        fs::read(root.join(".roles")).expect(".roles after restart"),
        roles_before,
        "restart sweep touched the committed .roles"
    );
    assert_seeded_intact(&engine, &root, "kill-9 restart");
    drop(engine);
    eprintln!("tmpres-588 cases examined: N=4 swept on restart after SIGKILL");
}
