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
/// another process does: flock plus the server marker naming this
/// root (written by a real holder at acquire time, round 2 B3).
fn hold_lock(root: &Path) -> fs::File {
    use std::io::Write;
    fs::create_dir_all(root).expect("create root");
    let canon = fs::canonicalize(root).expect("canon root");
    let mut f = fs::File::create(root.join(".lock")).expect("create .lock");
    write!(f, "esuyo-tsdb-server-root v1\nroot={}\n", canon.display())
        .expect("write server marker");
    f.try_lock().expect("test holds the writer lock");
    f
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

    // Another process: A holds hot_a/.lock.
    let _holder = hold_lock(&hot_a);
    let staging = plant_staging(&nested);
    let err = Database::open_with_tiers(&hot_b, &tiers(&[("warm", &nested)]))
        .expect_err("tier root nested inside another process's live hot root must be refused");
    assert!(
        err_text(&err).contains("nested") || err_text(&err).contains("hot-a"),
        "{err}"
    );
    assert!(staging.exists());
}

/// Round 3 (leader design change): the descendant walk at open is
/// gone. The outer server opening *after* the inner one is allowed
/// to run; safety comes from cleanup never descending into or
/// removing anything under a subdirectory carrying its own `.lock`.
#[test]
fn outer_open_after_inner_live_allowed_and_temps_survive() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot_a = tmp.path().join("hot-a");
    let hot_b = tmp.path().join("hot-b");
    let nested = hot_a.join("nested");

    // B live first with warm nested under hot_a's (future) path,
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

    // Same process: A opens the enclosing hot root — allowed now,
    // and its Engine sweep + recovery must not touch B's tree.
    let engine_a = Engine::open(&hot_a).expect("outer open after inner is allowed");
    assert!(cow.exists(), "inner cow temp survives outer recovery");
    assert!(
        checksums.exists(),
        "inner checksums staging survives outer sweep"
    );
    assert!(staging.exists(), "inner .tier-staging survives outer open");
    assert!(tmp_tier.exists(), "inner .tmp-tier survives outer open");
    drop(engine_a);
    drop(db_b);

    // Another process: B holds nested/.lock only (marker-bearing).
    let _holder = hold_lock(&nested);
    let engine_a = Engine::open(&hot_a).expect("outer open after inner process is allowed");
    assert!(
        cow.exists(),
        "inner cow temp survives (other-process inner)"
    );
    assert!(
        checksums.exists(),
        "inner checksums survives (other-process inner)"
    );
    assert!(
        staging.exists(),
        "inner staging survives (other-process inner)"
    );
    drop(engine_a);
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
fn marker_with_wrong_root_does_not_refuse() {
    // B3: a copied/stale marker naming another root is not this
    // ancestor's live server identity.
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
fn backup_lock_on_parent_does_not_refuse_restart_below() {
    // B3 real trigger: `admin backup <parent>` holds <parent>/.lock
    // via lock_data_dir (not a writer server root).
    let tmp = tempfile::tempdir().expect("tempdir");
    let parent = tmp.path().join("parent");
    let data = parent.join("data");
    fs::create_dir_all(&data).expect("data dir");
    let _backup_guard = Database::lock_data_dir(&parent).expect("backup lock on parent");
    let _db = Database::open(&data).expect("parent backup lock must not stop a server below it");
}

#[test]
fn writer_marker_written_by_server_open_only() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let db = Database::open_with_tiers(&hot, &tiers(&[("warm", &warm)])).expect("writer open");
    for root in [&hot, &warm] {
        let content = fs::read_to_string(root.join(".lock")).expect("read .lock");
        let canon = fs::canonicalize(root).expect("canon");
        assert!(
            content.contains("esuyo-tsdb-server-root"),
            "{} marker missing: {content:?}",
            root.display()
        );
        assert!(
            content.contains(&format!("root={}", canon.display())),
            "{} marker root mismatch: {content:?}",
            root.display()
        );
    }
    drop(db);
    let tool_root = tmp.path().join("tool-root");
    let _guard = Database::lock_data_dir(&tool_root).expect("offline tool lock");
    let content = fs::read_to_string(tool_root.join(".lock")).expect("read tool .lock");
    assert!(
        !content.contains("esuyo-tsdb-server-root"),
        "offline-tool lock must not carry the server marker: {content:?}"
    );
}

#[test]
fn deep_inner_root_outer_open_allowed_and_temps_survive() {
    // Round 3: a live root at depth 7 inside the opening root no
    // longer refuses the outer open (descendant walk removed);
    // outer cleanup must leave the deep tree untouched.
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let mut deep = hot.clone();
    for i in 0..7 {
        deep = deep.join(format!("d{i}"));
    }
    fs::create_dir_all(&deep).expect("deep dir");
    let canon = fs::canonicalize(&deep).expect("canon deep");
    let marker = format!("esuyo-tsdb-server-root v1\nroot={}\n", canon.display());
    let _holder = hold_lock_with_content(&deep, &marker);
    let planted = deep.join(".checksums-424242-1.tmp");
    fs::write(&planted, b"stage").expect("plant deep staging temp");
    let engine = Engine::open(&hot).expect("outer open with deep inner root is allowed");
    assert!(planted.exists(), "deep inner temp survives outer sweep");
    drop(engine);
}

#[cfg(unix)]
#[test]
fn symlink_via_link_refused_enclosing_open_allowed() {
    // B4 via_link: B opens through a symlink inside A's live root
    // (inner opens second — ancestor probe still refuses).
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot_a = tmp.path().join("hot-a");
    let ext = tmp.path().join("ext");
    fs::create_dir_all(&hot_a).expect("hot-a");
    fs::create_dir_all(&ext).expect("ext");
    std::os::unix::fs::symlink(&ext, hot_a.join("link")).expect("symlink link->ext");
    let a = Database::open(&hot_a).expect("A live");
    let via_link = hot_a.join("link").join("b");
    let err = Database::open(&via_link)
        .expect_err("root reached through a symlink inside a live root must be refused");
    assert!(
        err_text(&err).contains("live") || err_text(&err).contains("owner"),
        "{err}"
    );
    drop(a);

    // Converse (round 3): B live with warm=ext; A opens hot_a whose
    // symlink reaches B's tier root. The descendant walk is gone,
    // so A is allowed — and A's sweeps do not follow symlinks, so
    // B's temps behind the link survive untouched.
    let hot_b = tmp.path().join("hot-b");
    let b = Database::open_with_tiers(&hot_b, &tiers(&[("warm", &ext)])).expect("B live");
    let inner_part = ext.join("2026.12.11").join("trades");
    fs::create_dir_all(&inner_part).expect("ext partition dir");
    let planted = inner_part.join(".checksums-424242-1.tmp");
    fs::write(&planted, b"stage").expect("plant ext staging temp");
    let engine_a = Engine::open(&hot_a).expect("enclosing open via symlink escape is allowed");
    assert!(
        planted.exists(),
        "live tree behind symlink survives enclosing open"
    );
    drop(engine_a);
    drop(b);
}

#[test]
fn stale_marker_cleared_by_backup_lock() {
    // S2: a stale server marker in <parent>/.lock, then an offline
    // backup (`lock_data_dir`) takes that .lock — it must clear
    // the marker, so <parent>/data is not refused while the
    // backup lock is held.
    let tmp = tempfile::tempdir().expect("tempdir");
    let parent = tmp.path().join("parent");
    let data = parent.join("data");
    fs::create_dir_all(&data).expect("data dir");
    let canon = fs::canonicalize(&parent).expect("canon parent");
    fs::write(
        parent.join(".lock"),
        format!("esuyo-tsdb-server-root v1\nroot={}\n", canon.display()),
    )
    .expect("plant stale marker");
    let _backup = Database::lock_data_dir(&parent).expect("backup lock takes stale-marker .lock");
    let content = fs::read_to_string(parent.join(".lock")).expect("read .lock after backup lock");
    assert!(
        !content.contains("esuyo-tsdb-server-root"),
        "non-server acquire must clear a stale server marker: {content:?}"
    );
    let _db = Database::open(&data).expect("server below a backup-held parent is allowed");
}

#[test]
fn non_marker_lock_content_preserved_by_backup_lock() {
    // S2 fix is conditional: clearing applies only to a valid
    // server marker for this root. A lone pre-existing `.lock`
    // with unrelated content (restore-target "lock state") must
    // survive a `lock_data_dir` acquire byte-identical (gate
    // regression: ops restore test).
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
fn outer_open_after_inner_at_date_dir_temps_survive() {
    // Inner root sitting exactly on an outer date dir
    // (warm = hot_a/2026.12.11): outer recovery/cleanup must skip
    // that date dir entirely (it carries its own .lock).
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
    let engine_a = Engine::open(&hot_a).expect("outer open after date-dir inner is allowed");
    assert!(
        cow.exists(),
        "cow temp under locked date dir survives outer recovery"
    );
    assert!(
        checksums.exists(),
        "checksums temp under locked date dir survives outer sweep"
    );
    assert!(
        seg.exists(),
        "tx staging under locked date dir survives outer cleanup"
    );
    drop(engine_a);
    drop(b);
}
