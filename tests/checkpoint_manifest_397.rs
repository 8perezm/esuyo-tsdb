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

fn find_manifest(root: &Path) -> Option<PathBuf> {
    fn walk(dir: &Path, depth: usize) -> Option<PathBuf> {
        if depth > 4 {
            return None;
        }
        for entry in std::fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if let Some(found) = walk(&path, depth + 1) {
                    return Some(found);
                }
            } else if entry.file_name() == ".manifest" {
                return Some(path);
            }
        }
        None
    }
    walk(root, 0)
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
    let (engine, state) = open(&root);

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

    // Case 1: a DELETE-triggered synchronous checkpoint certifies.
    // (Oracle change recorded in the Step 1b report: before Step 1b
    // the checkpoint's durable record was only the `.checksums`
    // sidecar; the manifest is now the certification record.)
    engine
        .execute("DELETE FROM trades WHERE px = 2.5")
        .expect("delete triggers checkpoint");
    let manifest_path = find_manifest(&root).expect("checkpoint must write a .manifest (Step 1b)");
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
    let manifest2 = PartitionManifest::read_from(&part_root)
        .expect("read manifest 2")
        .expect("manifest present");
    assert_eq!(manifest2.rows, 4);
    assert!(
        manifest2.lsn > first_lsn,
        "manifest lsn advanced {first_lsn} -> {}",
        manifest2.lsn
    );
    let _ = state;

    // Case 3 (negative control): flip a certified byte; the next
    // checkpoint-triggering write must refuse and leave the
    // published manifest byte-identical.
    let manifest_bytes_before = std::fs::read(&manifest_path).expect("manifest bytes before");
    let px_path = storage.join("px");
    let mut px = std::fs::read(&px_path).expect("read px");
    px[0] ^= 0xFF;
    std::fs::write(&px_path, &px).expect("flip px byte");
    let res = engine.execute("DELETE FROM trades WHERE px = 3.5");
    assert!(
        res.is_err(),
        "checkpoint must refuse to re-certify a flipped certified byte, got {res:?}"
    );
    assert_eq!(
        std::fs::read(&manifest_path).expect("manifest bytes after"),
        manifest_bytes_before,
        "refused checkpoint leaves the old manifest untouched"
    );
    eprintln!("checkpoint_manifest_397 cases examined: N=3 (certify, advance, refuse-on-flip)");
}
