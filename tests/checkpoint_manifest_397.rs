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

use esuyo_tsdb::repl::log::crc32c;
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
