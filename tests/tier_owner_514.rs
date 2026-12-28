//! #514 + #515: a tier root has one owner.
//!
//! - A writer open refuses a tier root that is shared with, nested
//!   inside, or wrapped around another live server's data/tier root
//!   (same process with a different hot root, or another process
//!   simulated with a held `<root>/.lock` flock), with a clear error,
//!   and the live owner's in-flight staging survives the attempt.
//! - The lock releases on close and a stale `.lock` file left by a
//!   crashed owner does not block the next open.
//! - #515: a second open of the SAME hot root in the same process
//!   still shares the writer lock (existing semantics), but its
//!   open-time cleanup (truncate-cow temps, `.tier-staging`,
//!   `.tmp-tier`, `.checksums` staging) must not run under the live
//!   first writer; a fresh open after both close sweeps again.
//! - Snapshot install on a repl follower must not lose the tier
//!   owner lock (and must not deadlock).

use std::fs;
use std::path::{Path, PathBuf};

use esuyo_tsdb::{Batch, ColumnData, ColumnDef, ColumnType, Database, Date, Engine, EngineOptions};

fn tiers(pairs: &[(&str, &Path)]) -> Vec<(String, PathBuf)> {
    pairs
        .iter()
        .map(|(n, p)| (n.to_string(), p.to_path_buf()))
        .collect()
}

/// Hold `<root>/.lock` exactly like a live writer-mode server in
/// another process does: an exclusive flock on the lock file. The
/// file's content is irrelevant (#514 round 4: no marker is written
/// or read any more — the directory locks below are the ownership
/// proof, and `<root>/.lock` is only the same-root lock file).
fn hold_lock(root: &Path) -> fs::File {
    fs::create_dir_all(root).expect("create root");
    let f = fs::File::create(root.join(".lock")).expect("create .lock");
    f.try_lock().expect("test holds the writer lock");
    f
}

/// Hold directory locks exactly like a live writer server in
/// another process (#514 round 4): a shared flock on every ancestor
/// directory of `root` and an exclusive flock on `root` itself.
/// Returns the open files (drop = the other process died/exited).
fn hold_server_dir_locks(root: &Path) -> Vec<fs::File> {
    fs::create_dir_all(root).expect("create root");
    let canon = fs::canonicalize(root).expect("canon root");
    let mut held = Vec::new();
    for anc in canon.ancestors().skip(1).collect::<Vec<_>>().iter().rev() {
        let anc = *anc;
        let f = fs::File::open(anc).expect("open ancestor dir");
        f.try_lock_shared().expect("hold ancestor shared");
        held.push(f);
    }
    let own = fs::File::open(&canon).expect("open root dir");
    own.try_lock().expect("hold root dir exclusive");
    held.push(own);
    held
}

/// Whether a fresh fd can take `<root>/.lock` right now.
fn lock_is_free(root: &Path) -> bool {
    let f = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(root.join(".lock"))
        .expect("open .lock");
    f.try_lock().is_ok()
}

fn plant_staging(root: &Path) -> PathBuf {
    let dir = root.join(".tier-staging").join("live-move");
    fs::create_dir_all(&dir).expect("staging dir");
    let file = dir.join("payload");
    fs::write(&file, b"in-flight").expect("staging payload");
    file
}

fn err_text(e: &esuyo_tsdb::Error) -> String {
    e.to_string()
}

#[test]
fn shared_tier_root_other_process_refused_and_staging_survives() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot_a = tmp.path().join("hot-a");
    let hot_b = tmp.path().join("hot-b");
    let warm = tmp.path().join("warm");
    // Server A is live in another process: it holds warm's lock and
    // has a move staging tree in flight.
    let _holder = hold_lock(&warm);
    let staging = plant_staging(&warm);

    let err = Database::open_with_tiers(&hot_b, &tiers(&[("warm", &warm)]))
        .expect_err("second writer on a shared tier root must be refused");
    let msg = err_text(&err);
    assert!(
        msg.contains("warm")
            && (msg.contains(".lock") || msg.contains("owner") || msg.contains("locked")),
        "refusal must name the tier root and lock: {msg}"
    );
    assert!(
        staging.exists(),
        "live staging must survive the refused open"
    );
    let _ = hot_a;
}

#[test]
fn shared_tier_root_other_hot_same_process_refused() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot_a = tmp.path().join("hot-a");
    let hot_b = tmp.path().join("hot-b");
    let warm = tmp.path().join("warm");
    let db_a = Database::open_with_tiers(&hot_a, &tiers(&[("warm", &warm)])).expect("open a");
    let staging = plant_staging(&warm);

    let err = Database::open_with_tiers(&hot_b, &tiers(&[("warm", &warm)]))
        .expect_err("a second live server (different hot root) must not share a tier root");
    let msg = err_text(&err);
    assert!(
        msg.contains("warm")
            && (msg.contains("owner") || msg.contains("locked") || msg.contains(".lock")),
        "{msg}"
    );
    assert!(staging.exists(), "staging of the live owner survives");
    drop(db_a);
    // Owner gone: the same open now succeeds (released on close).
    let _db_b =
        Database::open_with_tiers(&hot_b, &tiers(&[("warm", &warm)])).expect("open after release");
}

#[test]
fn tier_root_nested_inside_live_hot_refused() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot_a = tmp.path().join("hot-a");
    let hot_b = tmp.path().join("hot-b");
    let nested = hot_a.join("nested");

    // Same process: A live on hot_a, B wants warm = hot_a/nested.
    let db_a = Database::open(&hot_a).expect("open a");
    let err = Database::open_with_tiers(&hot_b, &tiers(&[("warm", &nested)]))
        .expect_err("tier root nested inside a live hot root must be refused");
    assert!(
        err_text(&err).contains("nested") || err_text(&err).contains("hot-a"),
        "{err}"
    );
    drop(db_a);

    // Another process: A holds hot_a's .lock and directory locks.
    let _holder = hold_lock(&hot_a);
    let _dir_holder = hold_server_dir_locks(&hot_a);
    let staging = plant_staging(&nested);
    let err = Database::open_with_tiers(&hot_b, &tiers(&[("warm", &nested)]))
        .expect_err("tier root nested inside another process's live hot root must be refused");
    assert!(
        err_text(&err).contains("nested") || err_text(&err).contains("hot-a"),
        "{err}"
    );
    assert!(staging.exists());
}

/// Round 4 (#514 advice): directory intention locks refuse BOTH
/// nesting orders. Inner live first, outer second is refused too
/// (the round-3 outer-may-open-around-a-live-inner allowance is
/// gone); the refused attempt must leave the inner tree untouched.
#[test]
fn outer_open_after_inner_live_refused_and_temps_survive() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot_a = tmp.path().join("hot-a");
    let hot_b = tmp.path().join("hot-b");
    let nested = hot_a.join("nested");

    // B live first with warm nested under the future hot_a path,
    // with in-flight temps planted in its partition.
    let db_b = Database::open_with_tiers(&hot_b, &tiers(&[("warm", &nested)])).expect("open b");
    let inner_part = nested.join("2026.12.11").join("trades");
    fs::create_dir_all(&inner_part).expect("inner partition dir");
    let cow = inner_part.join(".px.truncate-cow-424242-1");
    let checksums = inner_part.join(".checksums-424242-1.tmp");
    fs::write(&cow, b"cow").expect("plant cow");
    fs::write(&checksums, b"stage").expect("plant checksums staging");
    let staging = plant_staging(&nested);
    let tmp_tier = nested.join("orphan.tmp-tier");
    fs::write(&tmp_tier, b"tmp").expect("plant tmp-tier");

    // Same process: A opens the enclosing hot root - refused now.
    assert!(
        Engine::open(&hot_a).is_err(),
        "outer open after inner live must be refused"
    );
    assert!(cow.exists(), "inner cow temp survives refused outer open");
    assert!(
        checksums.exists(),
        "inner checksums staging survives refused outer open"
    );
    assert!(staging.exists(), "inner .tier-staging survives");
    assert!(tmp_tier.exists(), "inner .tmp-tier survives");
    drop(db_b);

    // Another process: B holds the nested root's directory locks.
    let _holder = hold_lock(&nested);
    let _dir_holder = hold_server_dir_locks(&nested);
    assert!(
        Engine::open(&hot_a).is_err(),
        "outer open after inner process (directory locks) must be refused"
    );
    assert!(cow.exists(), "inner cow temp survives (other-process)");
    assert!(
        checksums.exists(),
        "inner checksums survives (other-process)"
    );
    assert!(staging.exists(), "inner staging survives (other-process)");
}

#[test]
fn two_tiers_of_one_server_nested_refused() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let cold = warm.join("sub");
    let err = Database::open_with_tiers(&hot, &tiers(&[("warm", &warm), ("cold", &cold)]))
        .expect_err("nested tiers of one server must be refused at load");
    assert!(
        err_text(&err).contains("disjoint") || err_text(&err).contains("overlap"),
        "{err}"
    );
}

#[test]
fn stale_tier_lock_survives_crash_and_releases_on_close() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    // A crashed owner's leftover .lock file (unlocked) must not block.
    fs::create_dir_all(&warm).expect("warm");
    fs::write(warm.join(".lock"), b"").expect("stale .lock");
    let db =
        Database::open_with_tiers(&hot, &tiers(&[("warm", &warm)])).expect("open past stale lock");
    assert!(
        !lock_is_free(&warm),
        "tier lock held while the database is live"
    );
    drop(db);
    assert!(lock_is_free(&warm), "tier lock released on close");
}

#[test]
fn read_only_open_still_allowed_when_other_process_holds_locks() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let _h1 = hold_lock(&hot);
    let _h2 = hold_lock(&warm);
    let db = Database::open_with_tiers(&hot, &tiers(&[("warm", &warm)]))
        .expect("read-only open stays allowed (no recovery, no cleanup)");
    assert!(db.is_read_only());
}

fn trades_schema() -> Vec<ColumnDef> {
    vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("c"),
        ColumnDef::new("px", ColumnType::Float).expect("c"),
    ]
}

fn storage_dir(partition: &Path) -> PathBuf {
    if let Ok(cur) = fs::read_to_string(partition.join("CURRENT")) {
        let gen = partition.join(cur.trim());
        if gen.is_dir() {
            return gen;
        }
    }
    partition.to_path_buf()
}

#[test]
fn second_open_same_hot_skips_cleanup_while_first_writer_live() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let db1 = Database::open_with_tiers(&hot, &tiers(&[("warm", &warm)])).expect("db1");
    let mut table = db1.create_table("trades", trades_schema()).expect("table");
    let date = Date::new(2026, 12, 11).expect("date");
    table
        .append(
            date,
            Batch::new(vec![
                ColumnData::Timestamp(vec![1_700_000_000_000_000]),
                ColumnData::SymbolStr(vec![Some("NVDA".to_string())]),
                ColumnData::Float(vec![3.5]),
            ]),
        )
        .expect("append");

    // In-flight leftovers a live writer could still own.
    let partition = hot.join("2026.12.11").join("trades");
    let cow = storage_dir(&partition).join(".px.truncate-cow-424242-1");
    fs::write(&cow, b"cow").expect("plant cow");
    let staging = plant_staging(&warm);
    let tmp_tier = hot.join("orphan.tmp-tier");
    fs::write(&tmp_tier, b"tmp").expect("plant tmp-tier");

    // Second open of the SAME hot root in this process: shares the
    // writer lock (existing semantics) but must not clean up.
    let db2 =
        Database::open_with_tiers(&hot, &tiers(&[("warm", &warm)])).expect("db2 same process");
    assert!(
        !db2.is_read_only(),
        "same-process second open shares the writer lock"
    );
    assert!(
        cow.exists(),
        "truncate-cow temp survives second open under live writer"
    );
    assert!(
        staging.exists(),
        ".tier-staging survives second open under live writer"
    );
    assert!(
        tmp_tier.exists(),
        ".tmp-tier survives second open under live writer"
    );
    drop(db2);
    drop(table);
    drop(db1);

    // A fresh open (no live writer) sweeps them again.
    let _db3 = Database::open_with_tiers(&hot, &tiers(&[("warm", &warm)])).expect("fresh open");
    assert!(!cow.exists(), "fresh open sweeps orphan cow temp");
    assert!(!staging.exists(), "fresh open sweeps orphan staging");
    assert!(!tmp_tier.exists(), "fresh open sweeps orphan tmp-tier");
}

#[test]
fn second_engine_open_same_hot_skips_checksums_sweep() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let e1 = Engine::open_with_options(&hot, EngineOptions::default()).expect("engine1");
    e1.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    e1.execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'NVDA', 3.5)")
        .expect("insert");
    let partition = hot.join("2026.12.11").join("trades");
    // Dead-pid checksums staging temp: a fresh open would sweep it.
    let staging = partition.join(".checksums-424242-1.tmp");
    fs::write(&staging, b"stage").expect("plant checksums staging");

    let e2 =
        Engine::open_with_options(&hot, EngineOptions::default()).expect("engine2 same process");
    assert!(
        staging.exists(),
        "checksums staging survives second engine open under live writer"
    );
    drop(e2);
    drop(e1);

    let _e3 = Engine::open_with_options(&hot, EngineOptions::default()).expect("fresh engine");
    assert!(
        !staging.exists(),
        "fresh engine open sweeps dead-pid checksums staging"
    );
}

#[cfg(feature = "server")]
fn repl_engine_tiered(
    root: &Path,
    role: esuyo_tsdb::Role,
    node: &str,
    tiers: Vec<(String, PathBuf)>,
) -> (
    std::sync::Arc<Engine>,
    std::sync::Arc<esuyo_tsdb::ReplState>,
) {
    let cfg = esuyo_tsdb::ReplConfig {
        mode: esuyo_tsdb::ReplMode::Manual,
        node_id: node.to_string(),
        initial_role: Some(role),
        ..Default::default()
    };
    let state = esuyo_tsdb::ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(role);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(std::sync::Arc::clone(&state)),
            tiers,
            ..Default::default()
        },
    )
    .expect("engine");
    (std::sync::Arc::new(engine), state)
}

#[cfg(feature = "server")]
#[test]
fn snapshot_install_keeps_tier_owner_lock() {
    use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
    use esuyo_tsdb::Role;

    let tmp = tempfile::tempdir().expect("tempdir");
    let leader_hot = tmp.path().join("leader");
    let leader_warm = tmp.path().join("leader-warm");
    let follower_hot = tmp.path().join("follower");
    let follower_warm = tmp.path().join("follower-warm");
    let (leader, lstate) = repl_engine_tiered(
        &leader_hot,
        Role::Leader,
        "tierowner-leader",
        tiers(&[("warm", &leader_warm)]),
    );
    let (follower, fstate) = repl_engine_tiered(
        &follower_hot,
        Role::Replica,
        "tierowner-follower",
        tiers(&[("warm", &follower_warm)]),
    );
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    leader
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'NVDA', 3.5, 7)")
        .expect("insert");

    assert!(
        !lock_is_free(&follower_warm),
        "follower owns its warm root before install"
    );
    let snap_dir = tmp.path().join("snap");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot");
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false)
        .expect("install must not lose or deadlock on the tier owner lock");
    assert!(
        !lock_is_free(&follower_warm),
        "tier owner lock still held after snapshot install"
    );
    // Round 4: the hot root's directory EX lock must also survive
    // the swap (the incoming tree's pre-taken lock follows its
    // inode through the rename): a root nested below the follower
    // is refused, and the hot .lock file is held again.
    assert!(
        !lock_is_free(&follower_hot),
        "hot .lock held after snapshot install"
    );
    assert!(
        Database::open(follower_hot.join("nested-inside")).is_err(),
        "nested root below installed follower must be refused (dir lock survives install)"
    );
    // And the follower can still use its warm tier afterwards.
    follower
        .execute("MOVE PARTITION '2026-12-11' TO TIER warm")
        .expect("move after install");
    assert!(
        follower_warm.join("2026.12.11").is_dir(),
        "partition moved into owned warm root"
    );
}

// ---- Round 2 (review NO-GO shapes B1/B3/B4/B5) ----

/// Hold `<root>/.lock` with given content, flocked like another
/// process/application would.
fn hold_lock_with_content(root: &Path, content: &str) -> fs::File {
    use std::io::Write;
    fs::create_dir_all(root).expect("create root");
    let mut f = fs::File::create(root.join(".lock")).expect("create .lock");
    f.write_all(content.as_bytes()).expect("write lock content");
    f.try_lock().expect("test holds lock");
    f
}

#[test]
fn hot_root_equal_to_live_tier_same_process_refused() {
    // B1: B takes A's live tier root as its hot root in one process.
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot_a = tmp.path().join("hot-a");
    let warm = tmp.path().join("warm");
    let a = Database::open_with_tiers(&hot_a, &tiers(&[("warm", &warm)])).expect("A live");
    let staging = plant_staging(&warm);

    let err = Database::open(&warm)
        .expect_err("hot root equal to another live server's tier root must be refused");
    let msg = err_text(&err);
    assert!(
        msg.contains("owner") || msg.contains("locked"),
        "refusal must be clear: {msg}"
    );
    assert!(staging.exists(), "live owner's staging survives");
    drop(a);
    let _b = Database::open(&warm).expect("same open succeeds once owner is gone");
}

#[test]
fn foreign_ancestor_lock_does_not_refuse() {
    // B3: an unrelated application's held .lock in an ancestor dir.
    let tmp = tempfile::tempdir().expect("tempdir");
    let parent = tmp.path().join("parent");
    let data = parent.join("data");
    fs::create_dir_all(&data).expect("data dir");
    let _foreign = hold_lock_with_content(&parent, "other-app-library\n");
    let _db = Database::open(&data).expect("foreign ancestor .lock must not refuse a restart");
}

#[test]
fn stale_lock_content_in_ancestor_ignored() {
    // Round 4: .lock content is never read as identity any more;
    // a stale marker naming another root is just ignored bytes.
    let tmp = tempfile::tempdir().expect("tempdir");
    let parent = tmp.path().join("parent");
    let data = parent.join("data");
    fs::create_dir_all(&data).expect("data dir");
    let fake = format!(
        "esuyo-tsdb-server-root v1\nroot={}\n",
        tmp.path().join("somewhere-else").display()
    );
    let _holder = hold_lock_with_content(&parent, &fake);
    let _db = Database::open(&data).expect("marker naming another root must not refuse");
}

#[test]
fn backup_lock_on_parent_refuses_server_below_while_held() {
    // Round 4 (advice): an offline lock (`lock_data_dir`, e.g.
    // `admin backup <parent>`) takes the same directory locks as a
    // writer server, so a server starting BELOW the held parent is
    // refused while the backup lock is held - and allowed again
    // the moment it is dropped. The backup itself works.
    let tmp = tempfile::tempdir().expect("tempdir");
    let parent = tmp.path().join("parent");
    let data = parent.join("data");
    fs::create_dir_all(&data).expect("data dir");
    let backup_guard = Database::lock_data_dir(&parent).expect("backup lock on parent");
    assert!(
        Database::open(&data).is_err(),
        "server below a backup-held parent dir must be refused while held"
    );
    drop(backup_guard);
    let _db = Database::open(&data).expect("server below parent allowed after backup lock drops");
}

#[test]
fn no_marker_written_to_lock_files() {
    // Round 4: the round-2 server marker is gone. A writer open
    // creates <root>/.lock as an (empty) lock file and writes no
    // identity content into it; an offline lock does the same.
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let db = Database::open_with_tiers(&hot, &tiers(&[("warm", &warm)])).expect("writer open");
    for root in [&hot, &warm] {
        let content = fs::read_to_string(root.join(".lock")).expect("read .lock");
        assert!(
            !content.contains("esuyo-tsdb-server-root"),
            "{} must carry no server marker: {content:?}",
            root.display()
        );
    }
    drop(db);
    let tool_root = tmp.path().join("tool-root");
    let _guard = Database::lock_data_dir(&tool_root).expect("offline tool lock");
    let content = fs::read_to_string(tool_root.join(".lock")).expect("read tool .lock");
    assert!(
        !content.contains("esuyo-tsdb-server-root"),
        "offline-tool lock must not carry a server marker: {content:?}"
    );
}

#[test]
fn deep_inner_root_outer_open_refused_and_temps_survive() {
    // Round 4: a live root at depth 7 inside the opening root
    // refuses the outer open (its shared lock on every ancestor,
    // including the outer root itself, blocks the outer EX).
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let mut deep = hot.clone();
    for i in 0..7 {
        deep = deep.join(format!("d{i}"));
    }
    fs::create_dir_all(&deep).expect("deep dir");
    let _dir_holder = hold_server_dir_locks(&deep);
    let planted = deep.join(".checksums-424242-1.tmp");
    fs::write(&planted, b"stage").expect("plant deep staging temp");
    assert!(
        Engine::open(&hot).is_err(),
        "outer open with deep inner live root must be refused"
    );
    assert!(
        planted.exists(),
        "deep inner temp survives refused outer open"
    );
}

#[cfg(unix)]
#[test]
fn symlink_shapes_refused_both_directions() {
    // Round 4: literal (as-passed) ancestors are locked as well as
    // canonical ones, so a root reached through a symlink inside a
    // live root is refused in EITHER start order.
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot_a = tmp.path().join("hot-a");
    let ext = tmp.path().join("ext");
    fs::create_dir_all(&hot_a).expect("hot-a");
    fs::create_dir_all(&ext).expect("ext");
    std::os::unix::fs::symlink(&ext, hot_a.join("link")).expect("symlink link->ext");

    // Inner second: A live, B opens through the symlink inside A.
    let a = Database::open(&hot_a).expect("A live");
    let via_link = hot_a.join("link").join("b");
    assert!(
        Database::open(&via_link).is_err(),
        "root reached through a symlink inside a live root must be refused"
    );
    drop(a);

    // Inner first (through the link): B live as a HOT root at
    // ext/b reached via the link path (its literal ancestors
    // include hot_a, now shared-locked by B), then A opens the
    // enclosing real root. (A tier root via the link would be
    // canonicalized to ext/b by TierRegistry::load before any
    // lock is taken - the documented target-side symlink hole.)
    let b = Database::open(&via_link).expect("B live via link");
    assert!(
        Database::open(&hot_a).is_err(),
        "enclosing open refused when inner holds shared lock via symlink path"
    );
    drop(b);
    let _a2 = Database::open(&hot_a).expect("enclosing open allowed once inner is gone");
}

#[test]
fn backup_lock_ignores_stale_lock_content_and_refuses_below_while_held() {
    // Round 4: .lock content is ignored entirely (no marker to
    // clear, nothing to preserve for identity). A backup lock on a
    // parent with a stale marker takes the .lock fine, leaves the
    // bytes untouched, and - via the parent directory EX lock -
    // refuses a server below it while held.
    let tmp = tempfile::tempdir().expect("tempdir");
    let parent = tmp.path().join("parent");
    let data = parent.join("data");
    fs::create_dir_all(&data).expect("data dir");
    let canon = fs::canonicalize(&parent).expect("canon parent");
    let stale = format!("esuyo-tsdb-server-root v1\nroot={}\n", canon.display());
    fs::write(parent.join(".lock"), &stale).expect("plant stale marker");
    let backup = Database::lock_data_dir(&parent).expect("backup lock takes stale-content .lock");
    let content = fs::read_to_string(parent.join(".lock")).expect("read .lock after backup lock");
    assert_eq!(
        content, stale,
        ".lock content ignored (left byte-identical)"
    );
    assert!(
        Database::open(&data).is_err(),
        "server below backup-held parent refused while held"
    );
    drop(backup);
    let _db = Database::open(&data).expect("server below allowed after backup lock drops");
}

#[test]
fn non_marker_lock_content_preserved_by_backup_lock() {
    // A lone pre-existing `.lock` with unrelated content
    // (restore-target "lock state") must survive a
    // `lock_data_dir` acquire byte-identical (gate regression:
    // ops restore test). Round 4: ALL .lock content is ignored.
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().join("parent");
    fs::create_dir_all(&root).expect("parent dir");
    fs::write(root.join(".lock"), b"lock state").expect("plant lone lock");
    let _backup = Database::lock_data_dir(&root).expect("backup lock takes lone .lock");
    let content = fs::read(root.join(".lock")).expect("read .lock after backup lock");
    assert_eq!(
        content, b"lock state",
        "non-marker .lock content must be preserved"
    );
}

#[test]
fn outer_open_after_inner_at_date_dir_refused_and_temps_survive() {
    // Inner root sitting exactly on an outer date dir
    // (warm = hot_a/2026.12.11) live first: the outer open is
    // refused (the inner holds a shared lock on hot_a), and its
    // planted temps survive the refused attempt untouched.
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot_a = tmp.path().join("hot-a");
    let hot_b = tmp.path().join("hot-b");
    let inner_root = hot_a.join("2026.12.11");
    let b = Database::open_with_tiers(&hot_b, &tiers(&[("warm", &inner_root)])).expect("B live");
    let inner_part = inner_root.join("2026.12.12").join("trades");
    fs::create_dir_all(&inner_part).expect("inner partition dir");
    let cow = inner_part.join(".px.truncate-cow-424242-1");
    let checksums = inner_part.join(".checksums-424242-1.tmp");
    let seg = inner_part.join(".seg-999--px");
    fs::write(&cow, b"cow").expect("plant cow");
    fs::write(&checksums, b"stage").expect("plant checksums staging");
    fs::write(&seg, b"seg").expect("plant tx staging seg");
    assert!(
        Engine::open(&hot_a).is_err(),
        "outer open after date-dir inner live must be refused"
    );
    assert!(cow.exists(), "cow temp under date-dir inner survives");
    assert!(checksums.exists(), "checksums temp survives");
    assert!(seg.exists(), "tx staging survives");
    drop(b);
    let _a = Engine::open(&hot_a).expect("outer open allowed once inner is gone");
}

// ---- Round 4 (advice falsifying shapes) ----

#[test]
fn hot_root_inside_hot_root_refused_both_orders() {
    // Advice test 1 (hot in hot): whichever opens second refuses.
    let tmp = tempfile::tempdir().expect("tempdir");
    let outer = tmp.path().join("outer");
    let inner = outer.join("inner");
    let a = Database::open(&outer).expect("outer live first");
    assert!(
        Database::open(&inner).is_err(),
        "inner hot second must be refused"
    );
    drop(a);
    let b = Database::open(&inner).expect("inner live first");
    assert!(
        Database::open(&outer).is_err(),
        "outer hot second must be refused"
    );
    drop(b);
    let _a2 = Database::open(&outer).expect("outer allowed once inner gone");
}

#[test]
fn hot_root_inside_live_tier_refused() {
    // Advice test 1 (hot in tier): B's hot root inside A's live
    // tier root is refused in either order.
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot_a = tmp.path().join("hot-a");
    let warm = tmp.path().join("warm");
    let inside_warm = warm.join("inner");
    let a = Database::open_with_tiers(&hot_a, &tiers(&[("warm", &warm)])).expect("A live");
    assert!(
        Database::open(&inside_warm).is_err(),
        "hot root inside a live tier root must be refused"
    );
    drop(a);
    let b = Database::open(&inside_warm).expect("inner live first");
    assert!(
        Database::open_with_tiers(&hot_a, &tiers(&[("warm", &warm)])).is_err(),
        "tier root wrapping a live inner hot root must be refused"
    );
    drop(b);
}

#[test]
fn depth40_nested_refused_both_orders() {
    // Advice test 1 (depth 40): intention locks do not have the
    // old depth-6/32 walk bound.
    let tmp = tempfile::tempdir().expect("tempdir");
    let outer = tmp.path().join("outer");
    let mut deep = outer.clone();
    for _ in 0..40 {
        deep = deep.join("d");
    }
    let a = Database::open(&outer).expect("outer live");
    assert!(
        Database::open(&deep).is_err(),
        "depth-40 inner second must be refused"
    );
    drop(a);
    let b = Database::open(&deep).expect("deep live first");
    assert!(
        Database::open(&outer).is_err(),
        "outer second over depth-40 inner must be refused"
    );
    drop(b);
}

#[test]
fn siblings_work_and_drop_one_shared_handle_keeps_nesting_refused() {
    // Advice test 6: siblings under a shared parent both run; two
    // handles on ONE root in this process share; dropping one
    // handle keeps the below-root refusal (the shared state still
    // holds the directory EX lock until the last handle drops).
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot_a = tmp.path().join("a");
    let hot_b = tmp.path().join("b");
    let a1 = Database::open(&hot_a).expect("sibling A");
    let _b = Database::open(&hot_b).expect("sibling B under shared parent");
    let a2 = Database::open(&hot_a).expect("second handle on same root shares");
    assert!(!a2.is_read_only());
    let nested = hot_a.join("nested");
    assert!(
        Database::open(&nested).is_err(),
        "nested below a shared live root refused"
    );
    drop(a1);
    assert!(
        Database::open(&nested).is_err(),
        "still refused after dropping one of two handles on the root"
    );
    drop(a2);
    let _n = Database::open(&nested).expect("nested allowed after last handle drops");
}

#[cfg(unix)]
#[test]
fn symlinked_date_dir_not_enumerated() {
    // Advice: a date-named child that is a symlink is refused by
    // root enumeration (use a tier instead) - its tables are not
    // discovered/recovered through the link.
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let e = Engine::open(&hot).expect("seed engine");
    e.execute("CREATE TABLE ext_t (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    e.execute("INSERT INTO ext_t VALUES ('2026-12-11 10:00:00', 1.5)")
        .expect("insert");
    drop(e);
    // Drop the epoch partition CREATE materializes (1970.01.01),
    // so the symlinked date dir is the ONLY place ext_t exists.
    let _ = fs::remove_dir_all(hot.join("1970.01.01"));
    // Move the real date dir outside and link it back by name.
    let ext = tmp.path().join("elsewhere");
    fs::rename(hot.join("2026.12.11"), &ext).expect("move date dir out");
    std::os::unix::fs::symlink(&ext, hot.join("2026.12.11")).expect("symlink date dir back");
    let db = Database::open(&hot).expect("open with symlinked date dir");
    let tables = db.tables().expect("tables list");
    assert!(
        !tables.iter().any(|t| t == "ext_t"),
        "table under symlinked date dir must not be discovered: {tables:?}"
    );
}

#[cfg(unix)]
#[test]
fn unreadable_ancestor_is_skipped() {
    // Advice test 9: an ancestor the server cannot open (mode
    // 0711) is skipped, not fatal - the hole is across users only.
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().expect("tempdir");
    let parent = tmp.path().join("parent");
    let data = parent.join("data");
    fs::create_dir_all(&data).expect("data dir");
    fs::set_permissions(&parent, fs::Permissions::from_mode(0o711)).expect("chmod 0711");
    let db = Database::open(&data).expect("open below 0711 ancestor must skip it, not fail");
    fs::set_permissions(&parent, fs::Permissions::from_mode(0o755)).expect("chmod back");
    assert!(!db.is_read_only(), "writer below unreadable ancestor");
    drop(db);
}

#[cfg(feature = "fault-inject")]
#[test]
fn unsupported_dir_lock_fallback_opens_with_lock_file_only() {
    // Leader decision (round 4): if a filesystem cannot take the
    // directory lock (NFS), do NOT refuse to start. The open falls
    // back to same-root exclusivity via the `.lock` file (warning
    // logged by the acquire - see the unit test in database.rs for
    // the flag), and nesting is simply not detected there.
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    esuyo_tsdb::arm_dir_lock_unsupported_for(&hot);
    esuyo_tsdb::arm_dir_lock_unsupported_for(&warm);
    let db = Database::open_with_tiers(&hot, &tiers(&[("warm", &warm)]))
        .expect("fallback open must not refuse to start");
    assert!(!db.is_read_only(), "fallback open is a writer");
    assert!(
        !lock_is_free(&hot),
        ".lock file exclusivity still held (hot)"
    );
    assert!(
        !lock_is_free(&warm),
        ".lock file exclusivity still held (warm)"
    );
    // Nesting is NOT detected on the fallback filesystem: a root
    // below the live hot root opens (documented limitation).
    let nested = hot.join("nested");
    esuyo_tsdb::arm_dir_lock_unsupported_for(&nested);
    let db2 = Database::open(&nested).expect("nested opens under the fallback (undetected)");
    drop(db2);
    esuyo_tsdb::disarm_dir_lock_unsupported_for(&nested);
    drop(db);
    // Same-root exclusivity via a raw .lock holder still degrades
    // a writer open to read-only under the fallback.
    let _holder = hold_lock(&hot);
    let ro = Database::open(&hot).expect("read-only open under fallback");
    assert!(
        ro.is_read_only(),
        "equal-root .lock contention still excludes writers"
    );
    drop(ro);
    esuyo_tsdb::disarm_dir_lock_unsupported_for(&hot);
    esuyo_tsdb::disarm_dir_lock_unsupported_for(&warm);
}
