//! #382: a certified byte corrupted around the pre-lock column sync
//! must be refused by DELETE and UPDATE exactly as without it, with
//! pointer, sidecar and manifest unchanged.
//!
//! The post-presync hook runs on the statement's own thread between
//! the pre-lock sync and the log/apply step, so the flip cannot
//! miss that window.

#![cfg(feature = "server")]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{AckMode, Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

fn leader_engine(root: &std::path::Path) -> Arc<Engine> {
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ack_mode: AckMode::Local,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    Arc::new(
        Engine::open_with_options(
            root,
            EngineOptions {
                replication: Some(state),
                ..EngineOptions::default()
            },
        )
        .expect("engine"),
    )
}

fn seed(engine: &Engine, rows: usize) {
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    let mut base = 0;
    while base < rows {
        let n = (rows - base).min(500);
        let mut sql = String::from("INSERT INTO trades VALUES ");
        for i in base..base + n {
            if i > base {
                sql.push_str(", ");
            }
            sql.push_str(&format!(
                "('2026-12-11 10:00:{:02}', 'S{}', {})",
                i % 60,
                i % 4,
                i as f64
            ));
        }
        engine.execute(&sql).expect("seed batch");
        base += n;
    }
}

fn count(engine: &Engine, where_clause: &str) -> i64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM trades WHERE {where_clause}"))
        .expect("count")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

fn part_root(root: &std::path::Path) -> std::path::PathBuf {
    root.join("2026.12.11").join("trades")
}

fn storage_dir_of(part_root: &std::path::Path) -> std::path::PathBuf {
    if let Ok(text) = std::fs::read_to_string(part_root.join("CURRENT")) {
        let name = text.trim();
        if name.starts_with("gen-") {
            return part_root.join(name);
        }
    }
    part_root.to_path_buf()
}

fn wait_certified_sidecar(engine: &Engine, root: &std::path::Path) -> std::path::PathBuf {
    let storage = storage_dir_of(&part_root(root));
    let sidecar = storage.join(".checksums");
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut n = 0u64;
    while !sidecar.is_file() {
        assert!(
            Instant::now() < deadline,
            "no .checksums sidecar within 60s"
        );
        n += 1;
        engine
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'POLL', {})",
                424242.0 + n as f64
            ))
            .expect("poll insert");
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(300));
    sidecar
}

fn flip_first_byte(path: &std::path::Path) {
    let mut bytes = std::fs::read(path).expect("read column");
    assert!(!bytes.is_empty());
    bytes[0] ^= 0xFF;
    std::fs::write(path, &bytes).expect("flip byte");
}

/// Flip `px[0]` between the pre-lock sync and apply.
fn refuses_flip_between_presync_and_apply(sql: &str, pointer: &str) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader_engine(dir.path());
    seed(&engine, 200);
    let sidecar = wait_certified_sidecar(&engine, dir.path());
    let part = part_root(dir.path());
    let storage = storage_dir_of(&part);
    let sidecar_before = std::fs::read(&sidecar).expect("sidecar before");
    let pointer_before = std::fs::read(part.join(pointer)).ok();
    let manifest_before = std::fs::read(part.join(".manifest")).ok();

    // The predicate is on sym (unflipped) so rows really match and
    // the statement reaches the pre-lock sync.
    let fired = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&fired);
    let px = storage.join("px");
    esuyo_tsdb::set_post_presync_hook(move || {
        flip_first_byte(&px);
        seen.store(true, Ordering::SeqCst);
    });
    let res = engine.execute(sql);
    assert!(
        fired.load(Ordering::SeqCst),
        "probe must reach the post-presync point"
    );
    eprintln!("R382_WINDOW_CASE res={res:?}");
    assert!(
        res.is_err(),
        "must refuse a byte flipped between presync and apply (#388); got {res:?}"
    );
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        std::fs::read(&sidecar).expect("sidecar after"),
        sidecar_before,
        "refused statement leaves the sidecar unchanged"
    );
    assert_eq!(
        std::fs::read(part.join(pointer)).ok(),
        pointer_before,
        "no pointer published over the corrupted byte"
    );
    assert_eq!(
        std::fs::read(part.join(".manifest")).ok(),
        manifest_before,
        "manifest unchanged"
    );
}

#[test]
fn r382_attack_corrupt_between_presync_and_apply() {
    refuses_flip_between_presync_and_apply("DELETE FROM trades WHERE sym = 'S0'", ".deleted");
}

#[test]
fn r382_attack_update_corrupt_between_presync_and_apply() {
    refuses_flip_between_presync_and_apply(
        "UPDATE trades SET px = px + 1000 WHERE sym = 'S0'",
        ".updated",
    );
}

#[test]
fn r382_attack_clean_presync_apply_control() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader_engine(dir.path());
    seed(&engine, 200);
    let _ = wait_certified_sidecar(&engine, dir.path());
    let fired = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&fired);
    esuyo_tsdb::set_post_presync_hook(move || seen.store(true, Ordering::SeqCst));
    let res = engine.execute("DELETE FROM trades WHERE sym = 'S0'");
    assert!(res.is_ok(), "N=1 clean control: DELETE succeeds: {res:?}");
    assert!(
        fired.load(Ordering::SeqCst),
        "clean control reached presync"
    );
    assert_eq!(count(&engine, "sym = 'S0'"), 0, "tombstone published");
}

#[test]
fn r382_attack_pre_presync_refusal_no_half_state() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader_engine(dir.path());
    seed(&engine, 200);
    let sidecar = wait_certified_sidecar(&engine, dir.path());
    let part = part_root(dir.path());
    let storage = storage_dir_of(&part);
    let sidecar_before = std::fs::read(&sidecar).expect("sidecar before");
    let manifest_before = std::fs::read(part.join(".manifest")).ok();
    let deleted_before = std::fs::read(part.join(".deleted")).ok();

    flip_first_byte(&storage.join("px"));
    let res = engine.execute("DELETE FROM trades WHERE sym = 'S0'");
    assert!(
        res.is_err(),
        "N=1: DELETE over flipped certified byte must refuse"
    );
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        std::fs::read(&sidecar).expect("sidecar after"),
        sidecar_before,
        "refused presync leaves sidecar unchanged"
    );
    assert_eq!(
        std::fs::read(part.join(".manifest")).ok(),
        manifest_before,
        "manifest unchanged"
    );
    assert_eq!(
        std::fs::read(part.join(".deleted")).ok(),
        deleted_before,
        "pointer unchanged"
    );
    let leftover: Vec<_> = std::fs::read_dir(&storage)
        .expect("read storage")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with(".checksums-") && n.ends_with(".tmp"))
        .collect();
    assert!(
        leftover.is_empty(),
        "no orphan checksums temp: {leftover:?}"
    );
    // Note: the process-lifetime checksum verdict memo (keyed by sidecar
    // CRC) keeps refusing in-process after a byte restore — identical on
    // main, so the half-state check stops at sidecar/manifest/pointer +
    // orphan-temp assertions.
}
