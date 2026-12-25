//! #397 Step 2a first part: §5.2 step 4 read-only manifest exposure.
//!
//! A read-only open (another process holds the writer lock) must
//! expose the manifest-certified state — certified row count and
//! overlays reconstructed from the manifest's recorded pointer
//! bytes — and must not truncate files or trust newer on-disk
//! pointer files. On pristine main 324ae8f this fails: the
//! read-only open serves physical lengths (the uncertified 9.9
//! tail row) and the on-disk `.deleted` pointer (removed here, so
//! the certified-deleted 2.5 row resurrects).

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

fn trades_manifest(root: &Path) -> Option<PartitionManifest> {
    PartitionManifest::read_from(&root.join("2026.12.11").join("trades")).expect("read manifest")
}

/// Poll until the trades manifest certifies a tombstone overlay,
/// driving the throttled checkpoint claim with scratch inserts
/// (Step 1b pattern from bootcut_397).
fn wait_certified_delete(engine: &Engine, root: &Path, secs: u64) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    loop {
        if let Some(m) = trades_manifest(root) {
            if m.deleted.is_some() {
                assert_eq!(m.rows, 3, "certified physical rows");
                return;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "certified delete manifest did not appear within {secs}s"
        );
        let _ = engine.execute("INSERT INTO scratch VALUES ('2026-12-11T10:00:00', 1.0)");
        let _ = engine.execute("DELETE FROM scratch WHERE px = 1.0");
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
fn read_only_open_exposes_manifest_state_397() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, _state) = open(&root);
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11T10:00:00',1.5), \
             ('2026-12-11T10:01:00',2.5), \
             ('2026-12-11T10:02:00',3.5)",
        )
        .expect("insert 3");
    engine
        .execute("CREATE TABLE scratch (ts TIMESTAMP, px DOUBLE)")
        .expect("create scratch");
    engine
        .execute("DELETE FROM trades WHERE px = 2.5")
        .expect("delete 2.5");
    wait_certified_delete(&engine, &root, 30);
    // One uncertified row lands after the certification.
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11T10:03:00',9.9)")
        .expect("insert uncertified 4th row");
    drop(engine);
    drop(_state);

    let part_root = root.join("2026.12.11").join("trades");
    let storage = storage_dir(&part_root);
    // The on-disk pointer vanishes (uncertified/newer state the
    // read-only open must ignore in favour of the manifest).
    let _ = std::fs::remove_file(part_root.join(".deleted"));
    let px_len_before = std::fs::metadata(storage.join("px")).expect("px len").len();
    assert_eq!(
        px_len_before, 32,
        "physical px holds 4 rows before read-only open"
    );

    // Simulate the writer process holding the root lock.
    let lock_file = std::fs::File::create(root.join(".lock")).expect("create .lock");
    lock_file.try_lock().expect("test holds the writer lock");

    let engine = Engine::open(&root).expect("read-only open");
    assert!(engine.is_read_only(), "locked root must open read-only");
    let rows = engine
        .execute("SELECT px FROM trades ORDER BY px")
        .expect("select read-only");
    let text = format!("{rows:?}");
    assert!(
        text.contains("1.5") && text.contains("3.5"),
        "certified live rows served: {text}"
    );
    assert!(
        !text.contains("2.5"),
        "certified tombstone must apply in read-only view: {text}"
    );
    assert!(
        !text.contains("9.9"),
        "uncertified tail row must be invisible read-only: {text}"
    );
    drop(engine);
    assert_eq!(
        std::fs::metadata(storage.join("px"))
            .expect("px len after")
            .len(),
        px_len_before,
        "read-only open must not truncate files"
    );
    eprintln!(
        "read_only_manifest_397 cases examined: N=1 (certified rows+overlay served, tail invisible, files untouched)"
    );
}
