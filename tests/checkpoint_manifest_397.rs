//! #397 Step 1b: the checkpoint writer end-to-end (WAL mode).
//!
//! A WAL-attached engine certifies a per-partition `.manifest` at
//! its synchronous checkpoints (here: DELETE-triggered), with the
//! `.checksums` sidecar maintained as the Stage-1 cache from the
//! same CRC pass. The manifest's column lengths/CRCs must match the
//! files on disk, its `lsn` must advance with later checkpoints,
//! and a flipped certified byte must refuse the next checkpoint
//! without touching the published manifest (negative control).
//! On pristine main this test fails at the first `.manifest`
//! assertion (no writer exists there) — the Step 1b negative control.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use esuyo_tsdb::repl::log::{crc32c, Wal, WalConfig, WalSync};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, PartitionManifest, ReplConfig, ReplState};

fn open(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("engine open");
    (Arc::new(engine), state)
}

/// Like [`open`], but with a WAL attached — the production server
/// shape (`--wal-sync`), where layout statements (SEAL/VACUUM/
/// COMPRESS) take the logged paths (`repl_wal_ready`) instead of
/// the standalone local ones. The #476 barrier lives on those
/// logged publishes' apply, so the regression test below needs
/// this shape to exercise it.
fn open_wal(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    state.set_role(Role::Leader).expect("leader");
    let wal = Wal::open(
        root.join("wal"),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Always,
        },
    )
    .expect("wal open");
    state.attach_wal(wal);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("engine open");
    (Arc::new(engine), state)
}

/// Poll for the detached checkpoint worker's manifest (round-2
/// deferred certification, see Case 1). Each iteration also writes
/// one scratch row: the throttled checkpoint claim needs ≥1024 seqs
/// of progress (or the 64 MiB byte bound), and a write is what
/// drives `maybe_checkpoint_applied` on the leader path.
fn wait_manifest(engine: &Engine, root: &Path, secs: u64) -> Option<PathBuf> {
    // Poll the trades partition specifically (scratch has its own
    // manifest once checkpointed).
    let trades_manifest = root.join("2026.12.11").join("trades").join(".manifest");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    loop {
        if trades_manifest.is_file() {
            return Some(trades_manifest.clone());
        }
        if std::time::Instant::now() >= deadline {
            return None;
        }
        let _ = engine.execute("INSERT INTO scratch VALUES ('2026-12-11T10:00:00', 1.0)");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

fn storage_dir(part_root: &Path) -> PathBuf {
    if let Ok(text) = std::fs::read_to_string(part_root.join("CURRENT")) {
        let name = text.trim();
        if name.starts_with("gen-") {
            return part_root.join(name);
        }
    }
    part_root.to_path_buf()
}

#[test]
fn checkpoint_writes_manifest_matching_disk_and_advances() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, _state) = open(&root);

    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, tag TEXT)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11T10:00:00','AAA',1.5,'x'), \
             ('2026-12-11T10:01:00','BBB',2.5,'yy'), \
             ('2026-12-11T10:02:00','CCC',3.5,'zzz')",
        )
        .expect("insert 3");
    engine
        .execute("CREATE TABLE scratch (ts TIMESTAMP, px DOUBLE)")
        .expect("create scratch (checkpoint-claim driver)");

    // Case 1: a DELETE-triggered checkpoint certifies.
    // (Oracle change recorded in the Step 1b report: before Step 1b
    // the checkpoint's durable record was only the `.checksums`
    // sidecar; the manifest is now the certification record.)
    // Round-2 oracle change: certification after a chunked DELETE is
    // deferred to the detached checkpoint worker (the synchronous
    // second checkpoint under `repl_write_lock` cost +51%..+73%
    // DELETE latency, review F2) — so poll instead of asserting
    // synchronously. The delete's own synchronous checkpoint still
    // syncs the files and journals the unblocked pair.
    engine
        .execute("DELETE FROM trades WHERE px = 2.5")
        .expect("delete triggers checkpoint");
    let manifest_path = wait_manifest(&engine, &root, 30);
    let manifest_path = manifest_path.expect("checkpoint must write a .manifest (Step 1b)");
    let part_root = manifest_path.parent().expect("part root").to_path_buf();
    let manifest = PartitionManifest::read_from(&part_root)
        .expect("manifest parses")
        .expect("manifest present");
    assert_eq!(
        manifest.rows, 3,
        "manifest rows after 3 inserts (1 deleted logically)"
    );
    assert!(
        manifest.lsn > 0,
        "manifest lsn certified, got {}",
        manifest.lsn
    );
    assert_eq!(manifest.table, "trades");

    // Column lengths/CRCs match the bytes on disk; var pair present.
    let storage = storage_dir(&part_root);
    let mut checked = 0usize;
    for col in &manifest.columns {
        let bytes = std::fs::read(storage.join(&col.name))
            .unwrap_or_else(|e| panic!("read column {}: {e}", col.name));
        assert_eq!(bytes.len() as u64, col.len, "len for {}", col.name);
        assert_eq!(crc32c(&bytes), col.crc, "crc for {}", col.name);
        checked += 1;
    }
    assert!(
        checked >= 5,
        "expected ts/sym/px/tag/tag~var lines, got {checked}"
    );
    let varoff = manifest
        .columns
        .iter()
        .find(|c| c.name == "tag")
        .expect("varoff line for tag");
    assert_eq!(
        varoff.len,
        8 * (manifest.rows + 1),
        "varoff len == 8*(rows+1)"
    );

    // Hot-root sym watermark is a prefix of the hot dictionary file.
    let sym_bytes = std::fs::read(root.join("sym")).unwrap_or_default();
    if manifest.sym_len > 0 {
        assert!(
            (manifest.sym_len as usize) <= sym_bytes.len(),
            "sym_len {} within hot sym file {}",
            manifest.sym_len,
            sym_bytes.len()
        );
        assert_eq!(
            crc32c(&sym_bytes[..manifest.sym_len as usize]),
            manifest.sym_crc,
            "sym_crc is the hot dictionary prefix CRC"
        );
    }

    // Sidecar cache maintained alongside (Stage-1 transitional).
    let sidecar = storage.join(".checksums");
    assert!(
        sidecar.exists(),
        "checkpoint maintains the .checksums cache"
    );
    let sidecar_text = std::fs::read_to_string(&sidecar).expect("sidecar text");
    assert!(
        sidecar_text.contains("px "),
        "sidecar names px: {sidecar_text}"
    );

    let first_lsn = manifest.lsn;

    // Case 2: more rows + another checkpoint advances the manifest.
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11T10:03:00','DDD',4.5,'wwww')")
        .expect("insert 4th");
    engine
        .execute("DELETE FROM trades WHERE px = 1.5")
        .expect("delete triggers second checkpoint");
    // Round-2: certification is deferred to the detached worker —
    // poll (driving checkpoint claims with scratch writes) for the
    // advanced manifest.
    let manifest2 = {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let m = PartitionManifest::read_from(&part_root)
                .expect("read manifest 2")
                .expect("manifest present");
            if m.lsn > first_lsn {
                break m;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "manifest lsn did not advance within 30s (stuck at {})",
                m.lsn
            );
            let _ = engine.execute("INSERT INTO scratch VALUES ('2026-12-11T10:00:00', 1.0)");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    };
    assert_eq!(manifest2.rows, 4);
    assert!(
        manifest2.lsn > first_lsn,
        "manifest lsn advanced {first_lsn} -> {}",
        manifest2.lsn
    );

    // Case 3 (negative control): flip a certified byte; the next
    // DELETE must refuse (apply-time checksum verification / strict
    // checkpoint prefix-CRC) and leave the published manifest
    // byte-identical. (Round-2 note: the refusal here is at apply,
    // before any deferred certification gets a chance to run — the
    // async worker is best-effort and would likewise skip this
    // partition rather than overwrite the manifest.)
    let manifest_bytes_before = std::fs::read(&manifest_path).expect("manifest bytes before");
    let px_path = storage.join("px");
    let mut px = std::fs::read(&px_path).expect("read px");
    px[0] ^= 0xFF;
    std::fs::write(&px_path, &px).expect("flip px byte");
    let res = engine.execute("DELETE FROM trades WHERE px = 3.5");
    assert!(
        res.is_err(),
        "delete must refuse to proceed over a flipped certified byte, got {res:?}"
    );
    // Settle: give any detached worker ample time to make (and
    // refuse) a certification attempt on this tiny tree.
    std::thread::sleep(std::time::Duration::from_secs(1));
    assert_eq!(
        std::fs::read(&manifest_path).expect("manifest bytes after"),
        manifest_bytes_before,
        "refused checkpoint leaves the old manifest untouched"
    );
    eprintln!("checkpoint_manifest_397 cases examined: N=3 (certify, advance, refuse-on-flip)");
}

/// Sorted debug rendering of every row of `table` (self-oracle for
/// reopen-exactness: captured before the restart, compared after).
fn rows_of(engine: &Engine, table: &str) -> Vec<String> {
    match engine.execute(&format!("SELECT * FROM {table}")) {
        Ok(esuyo_tsdb::QueryResult::Rows(rs)) => {
            let mut rows: Vec<String> = rs.rows().iter().map(|r| format!("{r:?}")).collect();
            rows.sort();
            rows
        }
        other => panic!("SELECT * FROM {table} unexpected: {other:?}"),
    }
}

/// #397 Step 2a remainder: positional DELETE/UPDATE commits must
/// NOT checkpoint synchronously (the O(tree) walk measured
/// 273/535/1064 ms at 1.1/2.2/4.3 GB), and the deferred state must
/// still reopen byte-exact — plain delete redo, update redo, and
/// delete-then-seal (the kept vacuum-risk synchronous checkpoint).
/// Negative control: on the pre-fix tree the delete/update DOES
/// advance `persisted_synced_seq` (and writes a manifest) before
/// returning, so the deferral assertions fail there for exactly
/// the reason this change exists.
#[test]
fn positional_commits_defer_checkpoint_and_reopen_exact_397_2a() {
    // Case 1: plain DELETE defers; reopen replays/redoes exact.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open(&root);
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11T10:00:00','AAA',1.5), \
                 ('2026-12-11T10:01:00','BBB',2.5), \
                 ('2026-12-11T10:02:00','CCC',3.5)",
            )
            .expect("insert 3");
        let synced_before = state.persisted_synced_seq();
        engine
            .execute("DELETE FROM trades WHERE px = 2.5")
            .expect("delete");
        assert_eq!(
            state.persisted_synced_seq(),
            synced_before,
            "DELETE must not synchronously checkpoint (synced advanced \
             past the delete: {} -> {})",
            synced_before,
            state.persisted_synced_seq()
        );
        assert!(
            !root.join("2026.12.11/trades/.manifest").exists(),
            "no manifest may be certified by the DELETE itself"
        );
        let want = rows_of(&engine, "trades");
        assert_eq!(want.len(), 2, "one row deleted live: {want:?}");
        drop(state);
        drop(engine);
        let (engine, _state) = open(&root);
        assert_eq!(
            rows_of(&engine, "trades"),
            want,
            "reopen after deferred DELETE must be exact"
        );
    }

    // Case 2: UPDATE defers the same way; reopen exact.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open(&root);
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11T10:00:00','AAA',1.5), \
                 ('2026-12-11T10:01:00','BBB',2.5)",
            )
            .expect("insert 2");
        let synced_before = state.persisted_synced_seq();
        engine
            .execute("UPDATE trades SET px = 9.9 WHERE px = 1.5")
            .expect("update");
        assert_eq!(
            state.persisted_synced_seq(),
            synced_before,
            "UPDATE must not synchronously checkpoint"
        );
        let want = rows_of(&engine, "trades");
        drop(state);
        drop(engine);
        let (engine, _state) = open(&root);
        assert_eq!(
            rows_of(&engine, "trades"),
            want,
            "reopen after deferred UPDATE must be exact"
        );
    }

    // Case 3: DELETE then SEAL on a clustered table. The seal is
    // the vacuum-risk point: its apply still checkpoints
    // synchronously before the publish can vacuum tombstones, so
    // the reopened (possibly vacuumed) tree is exact.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open(&root);
        engine
            .execute(
                "CREATE TABLE ct (ts TIMESTAMP, sym SYMBOL, px DOUBLE) \
                 CLUSTER BY (sym)",
            )
            .expect("create clustered");
        engine
            .execute(
                "INSERT INTO ct VALUES \
                 ('2026-12-11T10:00:00','AAA',1.5), \
                 ('2026-12-11T10:01:00','BBB',2.5), \
                 ('2026-12-11T10:02:00','AAA',3.5)",
            )
            .expect("insert 3");
        engine
            .execute("DELETE FROM ct WHERE px = 2.5")
            .expect("delete");
        engine
            .execute("SEAL TABLE ct FOR DATE '2026-12-11'")
            .expect("seal after deferred delete");
        let want = rows_of(&engine, "ct");
        assert_eq!(want.len(), 2, "sealed rows after delete: {want:?}");
        drop(state);
        drop(engine);
        let (engine, _state) = open(&root);
        assert_eq!(
            rows_of(&engine, "ct"),
            want,
            "reopen after deferred DELETE + SEAL must be exact"
        );
    }

    eprintln!(
        "positional_commits_defer_checkpoint_397_2a cases examined: \
         N=3 (delete defer+reopen, update defer+reopen, delete+seal+reopen)"
    );
}

/// #476 regression: an UPDATE (deferred certification) followed by a
/// logged VACUUM / SEAL / COMPRESS publish that materializes the
/// UPDATE overlay into a rewritten body must run its certification
/// checkpoint synchronously at the publish record's apply —
/// otherwise a kill after the publish flips (but before its
/// post-publish checkpoint) leaves the persisted applied/synced
/// floors below the pre-publish appends, and restart replay
/// re-lands them into the rewritten body and refuses boot
/// (`verify_overlapping_prefix`; preserved pre-fix state:
/// applied=1, synced=0). Deterministic form: the barrier checkpoint
/// persists the applied floor through every pre-publish record
/// before the statement returns (its synced advance is capped just
/// below the lowest pending publish, which still covers every
/// pre-publish append), and the tree must reopen exact. On the
/// pre-fix tree no checkpoint runs at the publish record's apply,
/// the persisted applied floor stays at its early value, and the
/// barrier assert fails. The engine is WAL-attached (`open_wal`)
/// so the three statements take the logged paths the production
/// server uses; the data shape keeps rollover-triggered
/// auto-seals ahead of the UPDATE, so the explicit statement is
/// the first publisher of the live overlay. Plain DELETE/UPDATE
/// deferral (previous test) is unchanged.
#[test]
fn vacuum_seal_compress_barrier_after_update_476() {
    for (label, stmt) in [
        ("vacuum", "VACUUM TABLE t FOR DATE '2026-12-11'"),
        ("seal", "SEAL TABLE t FOR DATE '2026-12-11'"),
        ("compress", "COMPRESS TABLE t FOR DATE '2026-12-11'"),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open_wal(&root);
        // Deterministic shape: no auto-seal may publish the UPDATE
        // overlay ahead of the explicit statement under test.

        engine
            .execute(
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, rid LONG) \
                 CLUSTER BY (sym)",
            )
            .expect("create clustered");
        // 400 rows over two dates in chunks (single VALUES per chunk):
        // rid < 100 on 2026-12-10, the rest on 2026-12-11 (the date
        // under test). No rollover append happens after the UPDATE
        // below: a newer-date INSERT would auto-seal 2026-12-11
        // ahead of the explicit publish (the probe's server does
        // the same, which is why the probe, not this test, covers
        // that interleaving).
        for chunk in 0..4 {
            let mut vals = String::new();
            for rid in chunk * 100..(chunk + 1) * 100 {
                let d = if rid < 100 {
                    "2026-12-10"
                } else {
                    "2026-12-11"
                };
                if !vals.is_empty() {
                    vals.push(',');
                }
                vals.push_str(&format!(
                    "('{d} 00:00:00','{}',{rid}.0,{rid},{rid})",
                    "ABCD".chars().nth(rid % 4).unwrap()
                ));
            }
            engine
                .execute(&format!("INSERT INTO t VALUES {vals}"))
                .unwrap_or_else(|e| panic!("insert chunk {chunk}: {e}"));
        }
        // COMPRESS refuses the newest partition, so its subcase
        // needs a newer date present first (this rollover auto-seals
        // 2026-12-11; the UPDATE below then lands a live overlay on
        // the sealed partition, which COMPRESS must bake — the
        // barrier predicate is the layout delta).
        if label == "compress" {
            let mut vals = String::new();
            for rid in 400..440 {
                if !vals.is_empty() {
                    vals.push(',');
                }
                vals.push_str(&format!(
                    "('2026-12-12 00:00:00','E',{}.0,{rid},{rid})",
                    9000 + rid
                ));
            }
            engine
                .execute(&format!("INSERT INTO t VALUES {vals}"))
                .expect("insert newer date (compress subcase)");
        }
        // Positional UPDATE with deferred certification (the #476 shape).
        engine
            .execute("UPDATE t SET px = px + 1000.0 WHERE rid >= 200 AND rid <= 299")
            .expect("update");
        // Precondition: the UPDATE overlay is live on 12-11 (the
        // publish below materializes it), and no publish has landed
        // yet — the statement under test is the first publisher.
        assert!(
            root.join("2026.12.11/t/.updated").exists(),
            "{label}: live UPDATE overlay expected before the publish statement"
        );
        let pre_applied = state.applied_seq();
        engine
            .execute(stmt)
            .unwrap_or_else(|e| panic!("{label} publish statement: {e}"));
        assert!(
            state.persisted_applied_seq() >= pre_applied,
            "#476 barrier: {label} must certify pre-publish records at apply \
             (persisted applied {} < pre-publish applied {}): the publish \
             materializes the UPDATE overlay, so restart replay must not \
             re-land pre-publish appends into the rewritten body",
            state.persisted_applied_seq(),
            pre_applied
        );
        let want = rows_of(&engine, "t");
        assert_eq!(
            want.len(),
            if label == "compress" { 440 } else { 400 },
            "{label}: live rows"
        );
        drop(state);
        drop(engine);
        let (engine, _state) = open_wal(&root);
        assert_eq!(
            rows_of(&engine, "t"),
            want,
            "reopen after {label} publish must be exact (no refused boot)"
        );
    }
    eprintln!(
        "vacuum_seal_compress_barrier_476 cases examined: \
         N=3 (vacuum, seal, compress after deferred UPDATE)"
    );
}

/// #474 regression: a power-loss reconstruction can keep a baked
/// successor generation (epoch+1, same rows/parted) while the
/// `.repl_state` floors revert to just before the UPDATE whose
/// patches that generation already materialized (the publish's
/// certification rename is exactly the kind of directory entry a
/// cut drops, and not every publish path runs the #476 barrier
/// checkpoint). Restart replay then reaches the UpdateCommit
/// against the successor layout and refused to boot:
/// `UpdateCommit layout mismatch ... expected epoch 1, found
/// epoch 2 (same rows, different body_crc)` — on a standalone
/// server there is no peer to resync from. The fix accepts the
/// replay only when a later WAL record explains the successor
/// layout AND every patched value is already present in the live
/// body at its recorded position; anything else still fences.
/// This test simulates the cut deterministically: after a logged
/// VACUUM/SEAL/COMPRESS bakes the UPDATE overlay, the persisted
/// floors are rewound to the seq just before the UPDATE (and the
/// pre-publish manifest restored), then the tree must reopen
/// exact. Pre-fix, the reopen fails with the layout-mismatch
/// refusal above.
#[test]
fn update_replay_after_baking_publish_and_floor_rewind_474() {
    // A plain SEAL of an unsealed partition permutes physical
    // rows, so recorded positions cannot be content-proven
    // against the sealed body and correctly keep fencing when
    // the barrier checkpoint is lost; the order-preserving
    // successor publishes (vacuum, compress) are the #474 shape
    // (epoch+1, same rows/parted, different body_crc).
    for (label, stmt, preseal) in [
        ("vacuum", "VACUUM TABLE t FOR DATE '2026-12-11'", false),
        (
            "sealed-vacuum",
            "VACUUM TABLE t FOR DATE '2026-12-11'",
            true,
        ),
        ("compress", "COMPRESS TABLE t FOR DATE '2026-12-11'", false),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = open_wal(&root);
        engine
            .execute(
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, rid LONG) \
                 CLUSTER BY (sym)",
            )
            .expect("create clustered");
        for chunk in 0..4 {
            let mut vals = String::new();
            for rid in chunk * 100..(chunk + 1) * 100 {
                let d = if rid < 100 {
                    "2026-12-10"
                } else {
                    "2026-12-11"
                };
                if !vals.is_empty() {
                    vals.push(',');
                }
                vals.push_str(&format!(
                    "('{d} 00:00:00','{}',{rid}.0,{rid},{rid})",
                    "ABCD".chars().nth(rid % 4).unwrap()
                ));
            }
            engine
                .execute(&format!("INSERT INTO t VALUES {vals}"))
                .unwrap_or_else(|e| panic!("insert chunk {chunk}: {e}"));
        }
        if label == "compress" {
            let mut vals = String::new();
            for rid in 400..440 {
                if !vals.is_empty() {
                    vals.push(',');
                }
                vals.push_str(&format!(
                    "('2026-12-12 00:00:00','E',{}.0,{rid},{rid})",
                    9000 + rid
                ));
            }
            engine
                .execute(&format!("INSERT INTO t VALUES {vals}"))
                .expect("insert newer date (compress subcase)");
        }
        if preseal {
            // The exact #474 shape: UPDATE lands on the sealed
            // epoch-1 body, VACUUM publishes epoch 2 over the
            // same rows/parted offsets with a baked body_crc.
            engine
                .execute("SEAL TABLE t FOR DATE '2026-12-11'")
                .expect("pre-seal");
        }
        // The floor a power-loss cut may revert to: everything
        // before the UPDATE is certified, the UPDATE itself is not.
        let pre_update_seq = state.applied_seq();
        engine
            .execute("UPDATE t SET px = px + 1000.0 WHERE rid >= 200 AND rid <= 299")
            .expect("update");
        // Second, disjoint UPDATE batch before the publish: the
        // vacuum fence names only the LAST update txid, so replay
        // of the FIRST batch must still be recognized (its values
        // are disjoint and provably in the baked body).
        engine
            .execute("UPDATE t SET px = px + 2000.0 WHERE rid >= 300 AND rid <= 399")
            .expect("update 2 disjoint");
        assert!(
            root.join("2026.12.11/t/.updated").exists(),
            "{label}: live UPDATE overlay expected before the publish"
        );
        // Pre-publish manifest bytes (the stale manifest a cut
        // leaves beside the successor generation), if any exists.
        let manifest_path = root.join("2026.12.11/t/.manifest");
        let pre_publish_manifest = std::fs::read(&manifest_path).ok();
        engine
            .execute(stmt)
            .unwrap_or_else(|e| panic!("{label} publish statement: {e}"));
        let want = rows_of(&engine, "t");
        assert_eq!(
            want.len(),
            if label == "compress" { 440 } else { 400 },
            "{label}: live rows"
        );
        drop(state);
        drop(engine);
        // Simulate the cut: rewind the three persisted floors to
        // just before the UPDATE (recomputing the CRC trailer the
        // loader verifies) and restore the pre-publish manifest.
        let state_path = root.join(".repl_state");
        let text = std::fs::read_to_string(&state_path).expect("repl_state");
        let crc_at = text.rfind("\ncrc=").expect("crc trailer");
        let body = &text[..=crc_at];
        let mut rewound = String::new();
        for line in body.lines() {
            if let Some(rest) = line.strip_prefix("applied_seq=") {
                let _ = rest;
                rewound.push_str(&format!("applied_seq={pre_update_seq}\n"));
            } else if line.starts_with("synced_seq=") {
                rewound.push_str(&format!("synced_seq={pre_update_seq}\n"));
            } else if line.starts_with("seal_synced_seq=") {
                rewound.push_str(&format!("seal_synced_seq={pre_update_seq}\n"));
            } else {
                rewound.push_str(line);
                rewound.push('\n');
            }
        }
        let with_crc = format!("{rewound}crc={:08x}\n", crc32c(rewound.as_bytes()));
        std::fs::write(&state_path, with_crc).expect("rewind repl_state");
        if let Some(bytes) = &pre_publish_manifest {
            std::fs::write(&manifest_path, bytes).expect("restore stale manifest");
        }
        let (engine, _state) = open_wal(&root);
        assert_eq!(
            rows_of(&engine, "t"),
            want,
            "{label}: reopen after floor rewind past baked UPDATE must be exact"
        );
        drop(engine);
    }
    eprintln!(
        "update_replay_after_baking_publish_474 cases examined: \
         N=3 (vacuum, sealed-vacuum, compress)"
    );
}
