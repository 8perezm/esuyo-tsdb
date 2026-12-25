//! #397 Step 1c: boot cut + piece-skip acceptance tests (plan §5.2).
//!
//! * The boot cut truncates uncertified tail rows beyond the
//!   partition manifest (strict case, prefix CRCs verified) instead
//!   of seeding visibility from raw physical lengths — the #424
//!   power-loss surplus shape. Short files and flipped certified
//!   bytes refuse loudly (manifest-only: sidecar removed).
//! * ALTER certifies the table's partitions BEFORE the rewrite
//!   publishes (the ALTER-hole decision): the manifest left behind
//!   names the pre-ALTER schema with `lsn` == the pre-ALTER applied
//!   seq, so replay piece-skip skips pre-ALTER Append pieces whole
//!   against the new schema (seed 3019 shape).
//! * `.repl_state` carries a CRC trailer (§2.3): a tampered floor
//!   refuses to load instead of being silently trusted.
//!
//! On pristine main 13c2a3a every case here fails for the named
//! reason: no boot cut (the uncertified 9.9 row stays visible), no
//! manifest after ALTER, tampered `.repl_state` accepted.

use std::path::{Path, PathBuf};
use std::sync::Arc;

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

/// Poll for the trades manifest (deferred certification): drive the
/// throttled checkpoint claim with scratch inserts (Step 1b pattern).
fn wait_trades_manifest(engine: &Engine, root: &Path, secs: u64) -> PartitionManifest {
    let mpath = root.join("2026.12.11").join("trades").join(".manifest");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    loop {
        if let Ok(Some(m)) = PartitionManifest::read_from(mpath.parent().expect("part root")) {
            return m;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "trades manifest did not appear within {secs}s"
        );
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

/// Build a checkpointed trades partition: 3 physical rows, px=2.5
/// tombstoned, manifest rows=3. Returns the root (engine dropped).
fn checkpointed_tree() -> (tempfile::TempDir, PathBuf) {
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
        .expect("create scratch");
    engine
        .execute("DELETE FROM trades WHERE px = 2.5")
        .expect("delete triggers checkpoint");
    let manifest = wait_trades_manifest(&engine, &root, 30);
    assert_eq!(manifest.rows, 3, "certified physical rows");
    // One uncertified row lands after the certification.
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11T10:03:00','DDD',9.9,'wwww')")
        .expect("insert uncertified 4th row");
    drop(engine);
    drop(_state);
    (dir, root)
}

/// A boot-cut refusal may surface either as an open error or as a
/// per-partition skipped recovery that refuses on first access
/// (`Database::recover_all` skips damaged partitions by design).
/// Either way the tree must not serve rows.
fn assert_open_refuses(root: &Path, what: &str) {
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    match Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    ) {
        Err(_) => {}
        Ok(engine) => assert!(
            engine.execute("SELECT px FROM trades").is_err(),
            "{what} must refuse (open or first access), but the row served"
        ),
    }
}

/// Power-loss torn-tail shape: the WAL survives through the
/// manifest `lsn` (the boot-cut gate requires the WAL to cover the
/// persisted applied watermark — a wholly absent WAL is a
/// different, legacy-owned shape), but the tail holding the
/// uncertified INSERT is gone while column files still hold its
/// rows. Truncate every segment at the last frame with
/// `seq <= lsn`; delete segments starting past `lsn`.
fn drop_wal(root: &Path) {
    let part_root = root.join("2026.12.11").join("trades");
    let manifest = PartitionManifest::read_from(&part_root)
        .expect("read manifest")
        .expect("manifest exists");
    let lsn = manifest.lsn;
    let wal = root.join("wal");
    let mut segments: Vec<PathBuf> = std::fs::read_dir(&wal)
        .map(|rd| {
            rd.flatten()
                .map(|e| e.path())
                .filter(|p| p.extension().is_some_and(|x| x == "seg"))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    segments.sort();
    for seg in &segments {
        let bytes = std::fs::read(seg).expect("read wal segment");
        let mut off: usize = 0;
        let mut keep: usize = 0;
        let mut first_seq: Option<u64> = None;
        while bytes.len() - off >= 4 {
            let len =
                u32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]])
                    as usize;
            // v3 frames (#405): len >= 29, seq at frame offset
            // 24..32 (the v2 offset 16..24 now reads the leader).
            if !(29..=512 * 1024 * 1024).contains(&len) || bytes.len() - off - 4 < len {
                break;
            }
            let seq = u64::from_le_bytes(bytes[off + 24..off + 32].try_into().expect("seq field"));
            if first_seq.is_none() {
                first_seq = Some(seq);
            }
            if seq > lsn {
                break;
            }
            off += 4 + len;
            keep = off;
        }
        match first_seq {
            Some(s) if s > lsn => {
                std::fs::remove_file(seg).expect("delete post-lsn segment");
            }
            _ => {
                let f = std::fs::OpenOptions::new()
                    .write(true)
                    .open(seg)
                    .expect("open wal segment");
                f.set_len(keep as u64).expect("truncate wal tail");
            }
        }
    }
    // The state file tears with the crash too: persisted watermarks
    // read back at their checkpoint values (the post-checkpoint
    // insert's applied advance never persisted). A fresh CRC
    // trailer is recomputed over the rewound body (the loader
    // requires a verifying trailer; a torn-off trailer refuses).
    let state_path = root.join(".repl_state");
    if let Ok(text) = std::fs::read_to_string(&state_path) {
        let mut out = String::new();
        for line in text.lines() {
            if line.starts_with("crc=") {
                continue;
            }
            if line.starts_with("applied_seq=")
                || line.starts_with("synced_seq=")
                || line.starts_with("seal_synced_seq=")
            {
                let key = line.split('=').next().expect("key");
                out.push_str(&format!("{key}={lsn}\n"));
            } else {
                out.push_str(line);
                out.push('\n');
            }
        }
        out.push_str(&format!(
            "crc={:08x}\n",
            esuyo_tsdb::repl::log::crc32c(out.as_bytes())
        ));
        std::fs::write(&state_path, out).expect("rewind watermarks to checkpoint");
    }
}

#[test]
fn boot_cut_removes_uncertified_tail() {
    let (_dir, root) = checkpointed_tree();
    let part_root = root.join("2026.12.11").join("trades");
    // Power-loss shape: the WAL tail holding the 4th INSERT is gone,
    // but the column files (flushed by the OS) still hold its rows.
    drop_wal(&root);
    let (engine, _state) = open(&root);
    let rows = engine
        .execute("SELECT px FROM trades ORDER BY px")
        .expect("select after boot cut");
    let text = format!("{rows:?}");
    assert!(
        text.contains("1.5") && text.contains("3.5"),
        "certified rows survive the cut: {text}"
    );
    assert!(
        !text.contains("9.9"),
        "uncertified tail row must be cut at boot, got: {text}"
    );
    // Physical lengths are the certified ones now (3 rows of px).
    let px_len = std::fs::metadata(storage_dir(&part_root).join("px"))
        .expect("px len")
        .len();
    assert_eq!(px_len, 3 * 8, "px cut to the certified 3 rows");
    eprintln!("boot_cut_removes_uncertified_tail cases examined: N=1 (cut + exact rows)");
}

/// Plain `Engine::open` (no replication, no WAL replay after
/// recovery) must never run the destructive manifest boot cut —
/// backup staging stats opens showed strict restore deleting a
/// committed `.deleted` overlay (+ payload GC) from a snapshot
/// staging tree (backup_short_334 regression). The replicated
/// open, which replays the WAL right after boot recovery, cuts.
#[test]
fn plain_open_never_cuts_replicated_open_does() {
    let (_dir, root) = checkpointed_tree();
    drop_wal(&root);
    // Plain open: legacy recovery only — the uncertified tail row
    // the manifest does not certify is still physically served
    // (exactly main's behavior), nothing is truncated away.
    let engine = esuyo_tsdb::Engine::open(&root).expect("plain open");
    let rows = engine
        .execute("SELECT px FROM trades ORDER BY px")
        .expect("select after plain open");
    let text = format!("{rows:?}");
    assert!(
        text.contains("9.9"),
        "plain open must not boot-cut (no replay follows): {text}"
    );
    drop(engine);
    // Replicated open replays the WAL after boot recovery, so the
    // boot cut applies and the uncertified row is gone.
    let (engine, _state) = open(&root);
    let rows = engine
        .execute("SELECT px FROM trades ORDER BY px")
        .expect("select after replicated open");
    let text = format!("{rows:?}");
    assert!(
        text.contains("1.5") && text.contains("3.5") && !text.contains("9.9"),
        "replicated open must boot-cut the uncertified row: {text}"
    );
    eprintln!("plain_open_never_cuts cases examined: N=1 (plain keeps, replicated cuts)");
}

#[test]
fn boot_cut_refuses_short_and_flipped_without_sidecar() {
    // Short file: certified bytes lost -> loud refusal.
    let (_dir, root) = checkpointed_tree();
    let part_root = root.join("2026.12.11").join("trades");
    let storage = storage_dir(&part_root);
    drop_wal(&root);
    let _ = std::fs::remove_file(storage.join(".checksums"));
    // Truncate px to 2 of the certified 3 rows.
    let px_path = storage.join("px");
    let px = std::fs::read(&px_path).expect("px");
    std::fs::write(&px_path, &px[..16]).expect("truncate px to 2 rows");
    assert_open_refuses(&root, "short certified file");

    // Flipped certified byte (sidecar removed): manifest CRC refuses.
    let (_dir2, root2) = checkpointed_tree();
    let part_root2 = root2.join("2026.12.11").join("trades");
    let storage2 = storage_dir(&part_root2);
    drop_wal(&root2);
    let _ = std::fs::remove_file(storage2.join(".checksums"));
    let px_path2 = storage2.join("px");
    let mut px2 = std::fs::read(&px_path2).expect("px2");
    px2[0] ^= 0xFF;
    std::fs::write(&px_path2, &px2).expect("flip px byte");
    assert_open_refuses(&root2, "flipped certified byte");
    eprintln!("boot_cut_refuses_short_and_flipped cases examined: N=2 (short, flipped)");
}

#[test]
fn alter_certifies_before_publish_and_piece_skips_pre_alter_append() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = open(&root);
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, tag TEXT)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11T10:00:00','AAA',1.5,10,'x'), \
             ('2026-12-11T10:01:00','BBB',2.5,20,'yy')",
        )
        .expect("insert pre-alter");
    let pre_alter_applied = state.applied_seq();
    engine
        .execute("ALTER TABLE trades ADD COLUMN auxcol LONG DEFAULT 7")
        .expect("alter add column");
    // Certify-before-publish: synchronous manifest naming the OLD
    // schema (v1) with lsn == pre-ALTER applied seq.
    let part_root = root.join("2026.12.11").join("trades");
    let manifest = PartitionManifest::read_from(&part_root)
        .expect("read manifest")
        .expect("ALTER must certify before publish (Step 1c ALTER-hole decision)");
    assert_eq!(
        manifest.schema_version, 1,
        "manifest certifies the pre-ALTER schema"
    );
    assert_eq!(
        manifest.lsn, pre_alter_applied,
        "manifest lsn is the last pre-ALTER seq"
    );
    assert_eq!(manifest.rows, 2);

    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11T10:02:00','CCC',3.5,30,'zzz',99)",
        )
        .expect("insert post-alter");
    drop(engine);
    drop(state);

    // Rewind the persisted floors to before the pre-ALTER INSERT
    // (strip the stale CRC trailer line, recompute a fresh one
    // over the rewound body below; the loader requires it).
    let state_path = root.join(".repl_state");
    let text = std::fs::read_to_string(&state_path).expect("repl_state");
    let mut out = String::new();
    for line in text.lines() {
        if line.starts_with("crc=") {
            continue;
        }
        if let Some(rest) = line.strip_prefix("applied_seq=") {
            let _ = rest;
            out.push_str("applied_seq=1\n");
        } else if line.starts_with("synced_seq=") {
            out.push_str("synced_seq=0\n");
        } else if line.starts_with("seal_synced_seq=") {
            out.push_str("seal_synced_seq=0\n");
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    out.push_str(&format!(
        "crc={:08x}\n",
        esuyo_tsdb::repl::log::crc32c(out.as_bytes())
    ));
    std::fs::write(&state_path, out).expect("rewind floors");

    // Replay re-applies the pre-ALTER Append onto the v2 catalog:
    // piece-skip (seq <= manifest lsn) must skip it whole — no
    // discard-or-refuse — and the post-ALTER row stays exact.
    let (engine, _state) = open(&root);
    let rows = engine
        .execute("SELECT px, auxcol FROM trades ORDER BY px")
        .expect("select after piece-skip replay");
    let text = format!("{rows:?}");
    assert!(
        text.contains("1.5") && text.contains("7"),
        "pre rows + default: {text}"
    );
    assert!(
        text.contains("3.5") && text.contains("99"),
        "post row: {text}"
    );
    eprintln!("alter_certifies cases examined: N=1 (certify-before-publish + piece-skip replay)");
}

#[test]
fn repl_state_crc_refuses_tampered_floors() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg.clone()).expect("state");
    state.set_applied(41).expect("set applied");
    state.persist_state().expect("persist");
    let state_path = root.join(".repl_state");
    let text = std::fs::read_to_string(&state_path).expect("state text");
    assert!(text.contains("\ncrc="), "crc trailer written: {text}");
    // Tamper a floor without updating the trailer.
    let tampered = text.replace("applied_seq=41", "applied_seq=43");
    assert_ne!(tampered, text);
    std::fs::write(&state_path, tampered).expect("tamper");
    match ReplState::new(root.clone(), rcfg.clone()) {
        Ok(_) => panic!("tampered .repl_state must refuse to load (CRC mismatch)"),
        Err(e) => assert!(
            format!("{e}").contains("crc"),
            "refusal names the CRC trailer: {e}"
        ),
    }
    // Torn exactly at the CRC line (trailer missing entirely):
    // must refuse as a missing trailer, never load as legacy.
    let torn: String = text
        .lines()
        .filter(|l| !l.starts_with("crc="))
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&state_path, format!("{torn}\n")).expect("tear trailer");
    match ReplState::new(root.clone(), rcfg.clone()) {
        Ok(_) => panic!("trailer-less .repl_state must refuse to load"),
        Err(e) => assert!(
            format!("{e}").contains("crc"),
            "refusal names the missing trailer: {e}"
        ),
    }
    // Unparseable known field also refuses instead of defaulting.
    // The trailer is recomputed over the garbled body so the load
    // reaches field parsing and refuses on the field itself.
    let garbled_body: String = text
        .lines()
        .filter(|l| !l.starts_with("crc="))
        .map(|l| {
            if l.starts_with("synced_seq=") {
                "synced_seq=notanumber".to_string()
            } else {
                l.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    let garbled = format!(
        "{garbled_body}\ncrc={:08x}\n",
        esuyo_tsdb::repl::log::crc32c(format!("{garbled_body}\n").as_bytes())
    );
    std::fs::write(&state_path, garbled).expect("garble");
    match ReplState::new(root, rcfg) {
        Ok(_) => panic!("unparseable synced_seq must refuse to load"),
        Err(e) => assert!(
            format!("{e}").contains("synced_seq"),
            "refusal names the field: {e}"
        ),
    }
    eprintln!(
        "repl_state_crc cases examined: N=3 (tampered floor, missing trailer, garbled field)"
    );
}
