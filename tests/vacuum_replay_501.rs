//! #501: replaying a `VacuumPartition` whose publish was superseded
//! by a later seal/compress must be a verified no-op, not a corrupt
//! boot refusal. The skip is fail-closed: it is accepted only when
//! later WAL records explain every epoch step from the vacuum to
//! the live layout AND the live generation's bytes re-derive to the
//! live descriptor. Anything else still refuses with the pre-fix
//! error.

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Date, Engine, EngineOptions, QueryResult, RecordKind, ReplConfig, ReplState};

const DATE: &str = "2026-12-11";
const DATE_DIR: &str = "2026.12.11";

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    repl_engine_tiered(root, &[], role, node)
}

fn repl_engine_tiered(
    root: &std::path::Path,
    tiers: &[(String, std::path::PathBuf)],
    role: Role,
    node: &str,
) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ack_mode: esuyo_tsdb::AckMode::Local,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(role);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            tiers: tiers.to_vec(),
            ..Default::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
}

fn snapshot(engine: &Engine) -> Vec<String> {
    match engine
        .execute("SELECT sym, px FROM trades ORDER BY sym, px, ts")
        .expect("snapshot query")
    {
        QueryResult::Rows(rs) => rs
            .to_text_rows()
            .iter()
            .map(|r| {
                r.iter()
                    .map(|c| c.clone().unwrap_or_default())
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn layout_text(root: &std::path::Path) -> Option<String> {
    layout_text_in(root)
}

/// `.layout` text under an arbitrary tier root (hot root = the
/// engine root itself; warm/cold roots hold the moved partition).
fn layout_text_in(tier_root: &std::path::Path) -> Option<String> {
    std::fs::read_to_string(tier_root.join(DATE_DIR).join("trades").join(".layout")).ok()
}

fn layout_epoch(root: &std::path::Path) -> Option<u64> {
    layout_epoch_in(root)
}

fn layout_epoch_in(tier_root: &std::path::Path) -> Option<u64> {
    let text = layout_text_in(tier_root)?;
    let mut it = text.split_whitespace();
    let _ver = it.next()?;
    it.next()?.parse().ok()
}

fn wait_epoch(root: &std::path::Path, want: u64, what: &str) {
    wait_epoch_in(root, want, what)
}

fn wait_epoch_in(tier_root: &std::path::Path, want: u64, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if layout_epoch_in(tier_root).is_some_and(|e| e >= want) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: layout epoch did not reach {want}, text={:?}",
            layout_text_in(tier_root)
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_no_overlay(root: &std::path::Path, what: &str) {
    wait_no_overlay_in(root, what)
}

fn wait_no_overlay_in(tier_root: &std::path::Path, what: &str) {
    let part = tier_root.join(DATE_DIR).join("trades");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if !part.join(".deleted").exists() && !part.join(".updated").exists() {
            return;
        }
        assert!(Instant::now() < deadline, "{what}: overlays never settled");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn build_vacuumed(root: &std::path::Path, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let (engine, state) = repl_engine(root, Role::Leader, node);
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    let mut values = String::new();
    for i in 0..200 {
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S{}', {})",
            (i / 60) % 60,
            i % 60,
            i % 4,
            i
        ));
    }
    engine
        .execute(&format!("INSERT INTO trades VALUES {values}"))
        .expect("insert 200");
    engine
        .execute("DELETE FROM trades WHERE px < 50")
        .expect("delete 50");
    engine
        .execute(&format!("VACUUM TABLE trades FOR DATE '{DATE}'"))
        .expect("vacuum");
    wait_epoch(root, 1, "vacuum publish");
    wait_no_overlay(root, "vacuum publish");
    (engine, state)
}

fn vacuum_record(state: &ReplState) -> esuyo_tsdb::LogRecord {
    let wal = state.wal().expect("wal");
    let records = wal.read_from(0, 100_000).expect("read wal");
    records
        .into_iter()
        .find(|r| matches!(r.kind, RecordKind::VacuumPartition { .. }))
        .expect("leader WAL must carry the vacuum record")
}

fn fabricated_vacuum_at_end(state: &ReplState) -> esuyo_tsdb::LogRecord {
    let wal = state.wal().expect("wal");
    wal.append_no_wait(
        RecordKind::VacuumPartition {
            table: "trades".to_string(),
            date: Date::new(2026, 12, 11).expect("date"),
            source_desc: Default::default(),
            deleted_txid: None,
            deleted_count: 0,
            updated_txid: None,
            deleted_crc32c: 0,
            updated_crc32c: 0,
            post_body_rows: 0,
            post_parted_crc: 0,
            deleted_min_pos: None,
        },
        1,
    )
    .expect("append fabricated vacuum")
}

/// #501 main case: VACUUM (epoch 0 -> 1) then SEAL (epoch 1 -> 2),
/// then replay the vacuum record against the sealed live layout.
/// Pre-fix this refused boot with "epoch advanced past the vacuum".
#[test]
fn vacuum_superseded_by_seal_replay_is_verified_skip_501() {
    let dir = tempfile::tempdir().expect("dir");
    let (engine, state) = build_vacuumed(dir.path(), "vac-seal-501");
    let vac = vacuum_record(&state);
    eprintln!(
        "vacuum record seq={} layout-before-seal={:?}",
        vac.seq,
        layout_text(dir.path())
    );

    engine
        .execute(&format!("SEAL TABLE trades FOR DATE '{DATE}'"))
        .expect("seal");
    wait_epoch(dir.path(), 2, "seal publish");
    let expected = snapshot(&engine);
    assert_eq!(expected.len(), 150, "50 deleted of 200 remain");
    eprintln!("layout-after-seal={:?}", layout_text(dir.path()));

    engine
        .apply_log_record(&vac)
        .expect("vacuum replay superseded by seal must skip");
    assert_eq!(snapshot(&engine), expected, "skip must not change rows");
    assert_eq!(layout_epoch(dir.path()), Some(2), "skip must not republish");

    // Fail-closed negative 1: a fabricated vacuum record at the WAL
    // end (no later record explains the live epoch) still refuses.
    let fake = fabricated_vacuum_at_end(&state);
    let err = engine
        .apply_log_record(&fake)
        .expect_err("unexplained epoch advance must still refuse");
    assert!(
        err.to_string().contains("epoch advanced past the vacuum"),
        "expected pre-fix refusal text, got: {err}"
    );

    // Fail-closed negative 2: with the chain present, corrupted
    // live bytes (derived body CRC no longer matches the live
    // descriptor) still refuse.
    let part = dir.path().join(DATE_DIR).join("trades");
    let storage = {
        let gen = part.join("CURRENT");
        if gen.exists() {
            // Generation-pointer shape: read CURRENT for the live dir.
            let name = std::fs::read_to_string(&gen).expect("CURRENT");
            part.join(name.trim())
        } else {
            part.clone()
        }
    };
    let px_path = storage.join("px");
    {
        use std::io::{Read, Seek, SeekFrom, Write};
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&px_path)
            .expect("open px");
        let mut b = [0u8; 1];
        f.read_exact(&mut b).expect("read px byte");
        f.seek(SeekFrom::Start(0)).expect("seek px");
        f.write_all(&[b[0] ^ 0xFF]).expect("flip px byte");
        f.sync_all().expect("sync px");
    }
    let err = engine
        .apply_log_record(&vac)
        .expect_err("corrupt live content must refuse the skip");
    assert!(
        err.to_string().contains("epoch advanced past the vacuum"),
        "expected refusal text, got: {err}"
    );
    eprintln!("vacuum_superseded_by_seal_replay_is_verified_skip_501 cases examined: N=3 (skip + 2 refusals)");
}

/// VACUUM then CLOSE then COMPRESS: the close carries no epoch
/// pin (it re-anchors at the compress record), and the compress
/// record's expected descriptor pins the live layout exactly;
/// replaying the vacuum skips.
#[test]
fn vacuum_superseded_by_compress_replay_is_verified_skip_501() {
    let dir = tempfile::tempdir().expect("dir");
    let (engine, state) = build_vacuumed(dir.path(), "vac-compress-501");
    let vac = vacuum_record(&state);

    engine
        .close_partition("trades", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    engine
        .execute(&format!("COMPRESS TABLE trades FOR DATE '{DATE}'"))
        .expect("compress");
    wait_epoch(dir.path(), 3, "compress publish");
    let expected = snapshot(&engine);
    assert_eq!(expected.len(), 150);

    engine
        .apply_log_record(&vac)
        .expect("vacuum replay superseded by compress must skip");
    assert_eq!(snapshot(&engine), expected);
    eprintln!("vacuum_superseded_by_compress_replay_is_verified_skip_501 cases examined: N=1");
}

/// UPDATE + VACUUM + SEAL (nonzero vacuum post-state): replaying
/// the vacuum after the seal skips.
#[test]
fn update_vacuum_seal_replay_is_verified_skip_501() {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path();
    let (engine, state) = repl_engine(root, Role::Leader, "upd-vac-seal-501");
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    let mut values = String::new();
    for i in 0..120 {
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S{}', {})",
            (i / 60) % 60,
            i % 60,
            i % 4,
            i
        ));
    }
    engine
        .execute(&format!("INSERT INTO trades VALUES {values}"))
        .expect("insert 120");
    engine
        .execute(&format!("SEAL TABLE trades FOR DATE '{DATE}'"))
        .expect("seal 1");
    wait_epoch(root, 1, "first seal");
    match engine
        .execute("UPDATE trades SET px = px + 1000 WHERE px >= 100")
        .expect("update")
    {
        QueryResult::Command { rows_affected, .. } => assert_eq!(rows_affected, 20),
        other => panic!("expected command, got {other:?}"),
    }
    engine
        .execute(&format!("VACUUM TABLE trades FOR DATE '{DATE}'"))
        .expect("vacuum");
    wait_epoch(root, 2, "vacuum publish");
    wait_no_overlay(root, "vacuum publish");
    let vac = vacuum_record(&state);
    engine
        .execute(&format!("SEAL TABLE trades FOR DATE '{DATE}'"))
        .expect("seal 2");
    wait_epoch(root, 3, "second seal");
    let expected = snapshot(&engine);
    assert!(
        expected.iter().any(|r| r.contains("1100")),
        "update baked: {expected:?}"
    );

    engine
        .apply_log_record(&vac)
        .expect("vacuum replay superseded by seal must skip");
    assert_eq!(snapshot(&engine), expected);
    eprintln!("update_vacuum_seal_replay_is_verified_skip_501 cases examined: N=1");
}

/// Replicated node: the follower appends each leader record to its
/// own WAL then applies (the production shape). After the seal
/// publish, replaying the vacuum record on the follower skips
/// instead of fencing for a snapshot.
#[test]
fn replica_vacuum_superseded_by_seal_replay_is_verified_skip_501() {
    let ldir = tempfile::tempdir().expect("leader dir");
    let (leader, lstate) = build_vacuumed(ldir.path(), "vac-seal-leader-501");
    leader
        .execute(&format!("SEAL TABLE trades FOR DATE '{DATE}'"))
        .expect("leader seal");
    wait_epoch(ldir.path(), 2, "leader seal");
    let expected = snapshot(&leader);

    let records = lstate
        .wal()
        .expect("leader wal")
        .read_from(0, 100_000)
        .expect("read leader wal");

    let rdir = tempfile::tempdir().expect("replica dir");
    let (replica, rstate) = repl_engine(rdir.path(), Role::Replica, "vac-seal-replica-501");
    let rwal = rstate.wal().expect("replica wal");
    let mut replica_vac: Option<esuyo_tsdb::LogRecord> = None;
    for rec in &records {
        let local = rwal
            .append_no_wait(rec.kind.clone(), rec.term)
            .expect("append to replica wal");
        replica.apply_log_record(&local).expect("replica replay");
        if matches!(rec.kind, RecordKind::VacuumPartition { .. }) {
            replica_vac = Some(local);
            wait_epoch(rdir.path(), 1, "replica vacuum publish");
            wait_no_overlay(rdir.path(), "replica vacuum publish");
        }
    }
    wait_epoch(rdir.path(), 2, "replica seal publish");
    assert_eq!(snapshot(&replica), expected, "replica converged");

    let vac = replica_vac.expect("replica vacuum record captured");
    replica
        .apply_log_record(&vac)
        .expect("replica vacuum replay superseded by seal must skip");
    assert!(
        !rstate.needs_snapshot(),
        "replica must not fence for snapshot"
    );
    assert_eq!(snapshot(&replica), expected);
    eprintln!("replica_vacuum_superseded_by_seal_replay_is_verified_skip_501 cases examined: N=1");
}

/// Round 2 (review probe E): post-vacuum INSERT/DELETE/UPDATE
/// successors, then SEAL whose fence (`target_rows`) still contains
/// pending tombstones. The seal build publishes
/// `body_rows = target_rows - deleted_below(target_rows)`
/// (152 - 11 = 141 here), so pinning the seal step on raw
/// `target_rows == body_rows` refuses boot. Expected: skip.
fn sealed_then_vacuumed_200(root: &std::path::Path, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let (engine, state) = repl_engine(root, Role::Leader, node);
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    let mut values = String::new();
    for i in 0..200 {
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S{}', {})",
            (i / 60) % 60,
            i % 60,
            i % 4,
            i
        ));
    }
    engine
        .execute(&format!("INSERT INTO trades VALUES {values}"))
        .expect("insert 200");
    engine
        .execute(&format!("SEAL TABLE trades FOR DATE '{DATE}'"))
        .expect("seal epoch 1");
    wait_epoch(root, 1, "first seal");
    engine
        .execute("DELETE FROM trades WHERE px < 50")
        .expect("delete 50 before vacuum");
    engine
        .execute(&format!("VACUUM TABLE trades FOR DATE '{DATE}'"))
        .expect("vacuum epoch 2");
    wait_epoch(root, 2, "vacuum publish");
    wait_no_overlay(root, "vacuum publish");
    (engine, state)
}

fn count_where(engine: &Engine, pred: &str) -> u64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM trades WHERE {pred}"))
        .expect("count query")
    {
        QueryResult::Rows(rs) => rs
            .to_text_rows()
            .first()
            .and_then(|r| r.first())
            .and_then(|c| c.as_deref())
            .expect("count cell")
            .parse()
            .expect("count parse"),
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn post_vacuum_pending_delete_seal_replay_is_verified_skip_501() {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path();
    let (engine, state) = sealed_then_vacuumed_200(root, "probe-e-501");
    let vac = vacuum_record(&state);

    // Post-vacuum successors on the same partition, then SEAL with
    // 11 pending tombstones below the fence: target 152, body 141.
    engine
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'S1', 9999), \
             ('2026-12-11 11:00:01', 'S2', 9998)",
        )
        .expect("post-vacuum insert 2");
    engine
        .execute("DELETE FROM trades WHERE px = 9999")
        .expect("post-vacuum delete of appended row");
    engine
        .execute("UPDATE trades SET px = px + 500 WHERE px = 9998")
        .expect("post-vacuum update");
    engine
        .execute("DELETE FROM trades WHERE px >= 100 AND px < 110")
        .expect("post-vacuum delete 10 survivors");
    engine
        .execute(&format!("SEAL TABLE trades FOR DATE '{DATE}'"))
        .expect("seal with pending deletes");
    wait_epoch(root, 3, "seal publish");
    assert_eq!(
        count_where(&engine, "px >= 100 AND px < 110"),
        0,
        "deletes baked by seal"
    );
    assert_eq!(
        count_where(&engine, "px = 10498"),
        1,
        "post-vacuum update baked by seal"
    );
    assert_eq!(
        count_where(&engine, "px = 9999"),
        0,
        "appended-then-deleted row gone"
    );
    let expected = snapshot(&engine);
    assert_eq!(
        expected.len(),
        141,
        "150 survivors + 2 appended - 11 tombstoned below fence"
    );
    eprintln!("layout-after-pending-delete-seal={:?}", layout_text(root));

    engine
        .apply_log_record(&vac)
        .expect("vacuum replay superseded by pending-delete seal must skip");
    assert_eq!(
        snapshot(&engine),
        expected,
        "skip must not resurrect deleted rows"
    );
    eprintln!("post_vacuum_pending_delete_seal_replay_is_verified_skip_501 cases examined: N=1");
}

/// Round 2: chain VACUUM -> SEAL (pending deletes) -> DELETE ->
/// second VACUUM. Replaying the first vacuum must skip; the
/// second vacuum's source pin must match the seal's derived
/// published body_rows (141), not the seal fence (152).
#[test]
fn vacuum_seal_pending_delete_second_vacuum_replay_skips_501() {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path();
    let (engine, state) = sealed_then_vacuumed_200(root, "probe-e2-501");
    let vac = vacuum_record(&state);

    engine
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'S1', 9999), \
             ('2026-12-11 11:00:01', 'S2', 9998)",
        )
        .expect("post-vacuum insert 2");
    engine
        .execute("DELETE FROM trades WHERE px >= 100 AND px < 110")
        .expect("post-vacuum delete 10 survivors");
    engine
        .execute(&format!("SEAL TABLE trades FOR DATE '{DATE}'"))
        .expect("seal with pending deletes");
    wait_epoch(root, 3, "seal publish");
    // body now 142 (152 physical - 10 tombstoned; 9999 row survives).
    engine
        .execute("DELETE FROM trades WHERE px >= 120 AND px < 125")
        .expect("delete 5 after seal");
    engine
        .execute(&format!("VACUUM TABLE trades FOR DATE '{DATE}'"))
        .expect("second vacuum");
    wait_epoch(root, 4, "second vacuum publish");
    wait_no_overlay(root, "second vacuum publish");
    let expected = snapshot(&engine);
    assert_eq!(
        expected.len(),
        137,
        "142 sealed survivors - 5 deleted by second vacuum"
    );
    assert_eq!(count_where(&engine, "px >= 120 AND px < 125"), 0);

    engine
        .apply_log_record(&vac)
        .expect("first vacuum replay superseded by seal+vacuum chain must skip");
    assert_eq!(snapshot(&engine), expected);
    eprintln!("vacuum_seal_pending_delete_second_vacuum_replay_skips_501 cases examined: N=1");
}

/// Round 2: chain VACUUM -> SEAL (pending deletes) -> CLOSE ->
/// COMPRESS. Replaying the vacuum must skip (compress re-anchors
/// after the close; its source pin matches the seal's derived body).
#[test]
fn vacuum_seal_pending_delete_compress_replay_skips_501() {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path();
    let (engine, state) = sealed_then_vacuumed_200(root, "probe-e3-501");
    let vac = vacuum_record(&state);

    engine
        .execute("DELETE FROM trades WHERE px >= 100 AND px < 110")
        .expect("post-vacuum delete 10");
    engine
        .execute(&format!("SEAL TABLE trades FOR DATE '{DATE}'"))
        .expect("seal with pending deletes");
    wait_epoch(root, 3, "seal publish");
    engine
        .close_partition("trades", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    engine
        .execute(&format!("COMPRESS TABLE trades FOR DATE '{DATE}'"))
        .expect("compress");
    // Close on the already-sealed partition does not bump the epoch;
    // compress publishes epoch 4 (expectation corrected after the
    // first run showed `v2 4 140 …` — harness reason, not product).
    wait_epoch(root, 4, "compress publish");
    let expected = snapshot(&engine);
    assert_eq!(
        expected.len(),
        140,
        "150 survivors - 10 deleted below seal fence"
    );

    engine
        .apply_log_record(&vac)
        .expect("vacuum replay superseded by seal+close+compress chain must skip");
    assert_eq!(snapshot(&engine), expected);
    eprintln!("vacuum_seal_pending_delete_compress_replay_skips_501 cases examined: N=1");
}

// ---------------------------------------------------------------------
// Round 3 (review2 NO-GO): tiered partitions. The compress-final
// content pin resolves the symbol dictionary from the partition
// root; for a warm/cold partition that root is under the TIER
// root, not the engine (hot) root holding `sym`, so the pin saw an
// empty dictionary and the skip refused boot with the exact #501
// error (review2 probes P4 + real-server boot_lag_repro). The same
// blind spot sat in the update-patch content pin (#474). Hot-tier
// shapes are covered by the tests above; these cover warm + cold.
// ---------------------------------------------------------------------

struct TieredDirs {
    _dir: tempfile::TempDir,
    hot: std::path::PathBuf,
    warm: std::path::PathBuf,
    cold: std::path::PathBuf,
}

fn tiered_dirs() -> TieredDirs {
    let dir = tempfile::tempdir().expect("dir");
    TieredDirs {
        hot: dir.path().join("hot"),
        warm: dir.path().join("warm"),
        cold: dir.path().join("cold"),
        _dir: dir,
    }
}

fn tier_root_of<'a>(dirs: &'a TieredDirs, tier: &str) -> &'a std::path::Path {
    match tier {
        "warm" => &dirs.warm,
        "cold" => &dirs.cold,
        _ => &dirs.hot,
    }
}

/// INSERT 200 on the hot tier, MOVE the partition to `tier`, then
/// DELETE 50 + VACUUM there (review2's production shape). Returns
/// the engine, state and the vacuum record.
fn tiered_vacuumed(
    dirs: &TieredDirs,
    tier: &str,
    node: &str,
) -> (Arc<Engine>, Arc<ReplState>, esuyo_tsdb::LogRecord) {
    let troot = tier_root_of(dirs, tier).to_path_buf();
    let (engine, state) = repl_engine_tiered(
        &dirs.hot,
        &[
            ("warm".to_string(), dirs.warm.clone()),
            ("cold".to_string(), dirs.cold.clone()),
        ],
        Role::Leader,
        node,
    );
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    let mut values = String::new();
    for i in 0..200 {
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S{}', {})",
            (i / 60) % 60,
            i % 60,
            i % 4,
            i
        ));
    }
    engine
        .execute(&format!("INSERT INTO trades VALUES {values}"))
        .expect("insert 200");
    engine
        .execute(&format!("MOVE PARTITION '{DATE}' TO TIER {tier}"))
        .expect("move to tier");
    assert!(
        troot.join(DATE_DIR).join("trades").is_dir(),
        "partition must physically live under the {tier} root"
    );
    engine
        .execute("DELETE FROM trades WHERE px < 50")
        .expect("delete 50");
    engine
        .execute(&format!("VACUUM TABLE trades FOR DATE '{DATE}'"))
        .expect("vacuum on tier");
    wait_epoch_in(&troot, 1, "tier vacuum publish");
    wait_no_overlay_in(&troot, "tier vacuum publish");
    let vac = vacuum_record(&state);
    (engine, state, vac)
}

/// Round 3, review2 P4: VACUUM -> CLOSE -> COMPRESS with the
/// partition on warm/cold tier. The compress-final chain content
/// pin (`wal_seal_body_pin`) needs the engine-root symbol
/// dictionary; pre-fix it read `<tier>/sym` (missing) and refused.
fn tier_vacuum_compress_replay_skips(tier: &str, node: &str) {
    let dirs = tiered_dirs();
    let troot = tier_root_of(&dirs, tier).to_path_buf();
    let (engine, _state, vac) = tiered_vacuumed(&dirs, tier, node);

    engine
        .close_partition("trades", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    engine
        .execute(&format!("COMPRESS TABLE trades FOR DATE '{DATE}'"))
        .expect("compress on tier");
    wait_epoch_in(&troot, 3, "tier compress publish");
    eprintln!(
        "tier={tier} layout-after-compress={:?}",
        layout_text_in(&troot)
    );
    let expected = snapshot(&engine);
    assert_eq!(expected.len(), 150, "50 deleted of 200 remain on {tier}");

    engine
        .apply_log_record(&vac)
        .expect("vacuum replay superseded by close+compress on tier must skip");
    assert_eq!(snapshot(&engine), expected, "skip must not change rows");

    // Fail-closed negative on the tier shape: a tampered live
    // codec_crc (the compress-final pin recomputes it from the
    // live generation) must refuse the skip again with the
    // pre-fix error, proving the tier fix did not widen the skip.
    let layout_path = troot.join(DATE_DIR).join("trades").join(".layout");
    let text = std::fs::read_to_string(&layout_path).expect("read .layout");
    let mut fields: Vec<String> = text.split_whitespace().map(str::to_string).collect();
    assert_eq!(
        fields.len(),
        6,
        "compressed layout is v2 with codec_crc: {text:?}"
    );
    let codec: u32 =
        u32::from_str_radix(fields.last().expect("codec field"), 16).expect("codec hex");
    *fields.last_mut().expect("codec field") = format!("{:08x}", codec.wrapping_add(1));
    std::fs::write(&layout_path, format!("{}\n", fields.join(" "))).expect("tamper .layout");
    let err = engine
        .apply_log_record(&vac)
        .expect_err("tampered live codec_crc must refuse the tier skip");
    assert!(
        err.to_string().contains("epoch advanced past the vacuum"),
        "expected pre-fix refusal text, got: {err}"
    );
    eprintln!("tier_vacuum_compress_replay_skips({tier}) cases examined: N=2 (skip + refusal)");
}

#[test]
fn warm_vacuum_then_compress_replay_is_verified_skip_501() {
    tier_vacuum_compress_replay_skips("warm", "vac-tier-warm-501");
}

#[test]
fn cold_vacuum_then_compress_replay_is_verified_skip_501() {
    tier_vacuum_compress_replay_skips("cold", "vac-tier-cold-501");
}

/// Round 3: round-2 probe-E shape (pending-delete seal fence) with
/// the partition moved to the warm tier before the vacuum.
#[test]
fn warm_pending_delete_seal_replay_is_verified_skip_501() {
    let dirs = tiered_dirs();
    let troot = dirs.warm.clone();
    let (engine, _state, vac) = tiered_vacuumed(&dirs, "warm", "vac-tier-seal-501");

    engine
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'S1', 9999), \
             ('2026-12-11 11:00:01', 'S2', 9998)",
        )
        .expect("post-vacuum insert 2");
    engine
        .execute("DELETE FROM trades WHERE px >= 100 AND px < 110")
        .expect("post-vacuum delete 10 survivors");
    engine
        .execute(&format!("SEAL TABLE trades FOR DATE '{DATE}'"))
        .expect("seal with pending deletes on warm");
    wait_epoch_in(&troot, 2, "warm seal publish");
    let expected = snapshot(&engine);
    assert_eq!(
        expected.len(),
        142,
        "150 survivors + 2 appended - 10 tombstoned below fence"
    );
    assert_eq!(count_where(&engine, "px >= 100 AND px < 110"), 0);

    engine
        .apply_log_record(&vac)
        .expect("vacuum replay superseded by pending-delete seal on warm must skip");
    assert_eq!(snapshot(&engine), expected);
    eprintln!("warm_pending_delete_seal_replay_is_verified_skip_501 cases examined: N=1");
}

/// Round 3: the OTHER dictionary consumer flagged by review2
/// (`update_patches_in_live_body`, core.rs:1968): an UPDATE of a
/// non-cluster SYMBOL column on a warm-tier partition, baked by a
/// successor seal, replayed after the bake. The patch-content pin
/// maps live symbol ids through the dictionary; pre-fix on warm it
/// saw an empty dictionary and refused the replay.
#[test]
fn warm_update_superseded_by_seal_replay_is_verified_skip_501() {
    let dirs = tiered_dirs();
    let troot = dirs.warm.clone();
    let (engine, state) = repl_engine_tiered(
        &dirs.hot,
        &[
            ("warm".to_string(), dirs.warm.clone()),
            ("cold".to_string(), dirs.cold.clone()),
        ],
        Role::Leader,
        "upd-tier-warm-501",
    );
    engine
        .execute(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, venue SYMBOL, px DOUBLE) \
             CLUSTER BY (sym)",
        )
        .expect("create");
    let mut values = String::new();
    for i in 0..120 {
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S{}', 'V{}', {})",
            (i / 60) % 60,
            i % 60,
            i % 4,
            i % 7,
            i
        ));
    }
    engine
        .execute(&format!("INSERT INTO trades VALUES {values}"))
        .expect("insert 120");
    engine
        .execute(&format!("SEAL TABLE trades FOR DATE '{DATE}'"))
        .expect("seal epoch 1");
    wait_epoch_in(&dirs.hot, 1, "first seal");
    engine
        .execute(&format!("MOVE PARTITION '{DATE}' TO TIER warm"))
        .expect("move to warm");
    match engine
        .execute("UPDATE trades SET venue = 'X9' WHERE px >= 100 AND px < 110")
        .expect("update venue on warm")
    {
        QueryResult::Command { rows_affected, .. } => assert_eq!(rows_affected, 10),
        other => panic!("expected command, got {other:?}"),
    }
    let upd_rec = {
        let wal = state.wal().expect("wal");
        wal.read_from(0, 100_000)
            .expect("read wal")
            .into_iter()
            .find(|r| matches!(r.kind, RecordKind::UpdateCommit { .. }))
            .expect("leader WAL must carry the update record")
    };
    engine
        .execute(&format!("SEAL TABLE trades FOR DATE '{DATE}'"))
        .expect("seal baking the update on warm");
    wait_epoch_in(&troot, 2, "second seal publish");
    wait_no_overlay_in(&troot, "second seal publish");
    assert_eq!(
        count_where(&engine, "venue = 'X9'"),
        10,
        "update baked by successor seal"
    );
    let expected = snapshot(&engine);

    engine
        .apply_log_record(&upd_rec)
        .expect("update replay superseded by successor seal on warm must skip");
    assert_eq!(snapshot(&engine), expected, "skip must not change rows");
    eprintln!("warm_update_superseded_by_seal_replay_is_verified_skip_501 cases examined: N=1");
}
