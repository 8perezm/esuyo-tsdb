//! #382 step 1 (advice-382): the leader DELETE/UPDATE column fsyncs
//! run BEFORE `repl_write_lock` under the delete guard, recorded in
//! an in-memory per-partition watermark; apply skips its own column
//! fsyncs when the watermark covers it (the #388 verify and sidecar
//! write stay at apply). The watermark is memory-only
//! on purpose: pre-sync and apply run in the same leader process,
//! and followers/replay/a restarted process find no entry and sync
//! as before (see `ColsyncWatermark` in partition.rs).
//!
//! Exit tests:
//! - a 10 s delay hook inside the column sync must not stall a
//!   concurrent INSERT (other partition: the writer guard is
//!   per-partition, `repl_write_lock` is global) — on the pre-fix
//!   tree the same hook sits inside apply under `repl_write_lock`
//!   and the INSERT waits out the delay (negative control: revert
//!   the two pre-sync calls in `src/sql/exec.rs`).
//! - a failed column fsync fails the DELETE before any marker or
//!   pointer and never advances the watermark (the watermark half
//!   is pinned at partition level in
//!   `presync_watermark_covers_and_fault_never_advances_382`).
//! - a tier MOVE landing during the pre-sync cannot lose or
//!   resurrect rows: the delete either lands at the new location
//!   or fails retryable before its marker, and a retry completes
//!   the delete at the warm tier.

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{AckMode, Engine, EngineOptions, QueryResult, ReplConfig, ReplState};

fn leader_engine(root: &std::path::Path) -> Arc<Engine> {
    leader_engine_tiered(root, Vec::new())
}

fn leader_engine_tiered(
    root: &std::path::Path,
    tiers: Vec<(String, std::path::PathBuf)>,
) -> Arc<Engine> {
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ack_mode: AckMode::Local,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(state),
        tiers,
        ..EngineOptions::default()
    };
    Arc::new(Engine::open_with_options(root, opts).expect("engine"))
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

/// The advice's exit test, DELETE form: 10 s in the column sync,
/// concurrent INSERT (different partition, same table) < 1 s.
#[test]
fn presync_delay_does_not_block_concurrent_insert_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader_engine(dir.path());
    seed(&engine, 2_000);

    let eng = Arc::clone(&engine);
    let deleter = std::thread::spawn(move || {
        esuyo_tsdb::set_sync_live_delay_ms(10_000);
        let r = eng.execute("DELETE FROM trades WHERE px < 500");
        esuyo_tsdb::set_sync_live_delay_ms(0);
        r
    });
    // Let the deleter reach the column sync (scan of 2k rows is
    // milliseconds; 700 ms is a wide margin inside the 10 s window).
    std::thread::sleep(Duration::from_millis(700));

    let t0 = Instant::now();
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'NEW', 99999.0)")
        .expect("concurrent insert");
    let elapsed = t0.elapsed();
    eprintln!(
        "stall382: concurrent INSERT during 10s column-sync delay took {:?} (N=1)",
        elapsed
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "INSERT blocked {elapsed:?} behind the DELETE column sync; \
         the column fsyncs must run before `repl_write_lock` (#382 step 1)"
    );

    let del = deleter.join().expect("deleter thread");
    del.expect("delete completes");
    assert_eq!(count(&engine, "px < 500"), 0, "tombstones published");
    assert_eq!(count(&engine, "sym = 'NEW'"), 1, "inserted row kept");
    assert!(
        !part_root(dir.path()).join(".colsync").exists(),
        "no watermark file in the replicated partition tree"
    );
}

/// Same exit test, UPDATE form (apply_update_commit twin).
#[test]
fn presync_delay_does_not_block_insert_during_update_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader_engine(dir.path());
    seed(&engine, 2_000);

    let eng = Arc::clone(&engine);
    let updater = std::thread::spawn(move || {
        esuyo_tsdb::set_sync_live_delay_ms(10_000);
        let r = eng.execute("UPDATE trades SET px = px + 1000 WHERE px < 500");
        esuyo_tsdb::set_sync_live_delay_ms(0);
        r
    });
    std::thread::sleep(Duration::from_millis(700));

    let t0 = Instant::now();
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'NEW', 99999.0)")
        .expect("concurrent insert");
    let elapsed = t0.elapsed();
    eprintln!(
        "stall382: concurrent INSERT during 10s UPDATE column-sync delay took {:?} (N=1)",
        elapsed
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "INSERT blocked {elapsed:?} behind the UPDATE column sync (#382 step 1)"
    );

    let upd = updater.join().expect("updater thread");
    upd.expect("update completes");
    assert_eq!(count(&engine, "px < 500"), 0, "patches published");
    assert_eq!(count(&engine, "sym = 'NEW'"), 1, "inserted row kept");
}

/// A failed pre-sync fsync must fail the DELETE before any marker
/// or pointer. (Watermark non-advancement is pinned at partition
/// level; here the observable contract is failure-before-publish
/// plus a clean retry.)
#[test]
fn presync_failure_never_advances_watermark_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader_engine(dir.path());
    seed(&engine, 200);
    let part = part_root(dir.path());

    esuyo_tsdb::set_deferred_sync_fault(true);
    let res = engine.execute("DELETE FROM trades WHERE px < 100");
    esuyo_tsdb::set_deferred_sync_fault(false);
    assert!(
        res.is_err(),
        "DELETE must fail when the pre-sync column fsync fails: {res:?}"
    );
    assert!(
        !part.join(".deleted").exists(),
        "no tombstone pointer published"
    );
    assert_eq!(count(&engine, "px < 100"), 100, "nothing deleted");

    // Clean retry succeeds and publishes.
    engine
        .execute("DELETE FROM trades WHERE px < 100")
        .expect("delete after disarm");
    assert_eq!(count(&engine, "px < 100"), 0);
}

/// Tier MOVE during the pre-sync window: the partition relocates
/// (hot -> warm) while the DELETE thread is parked in the column
/// sync. Acceptable outcomes: the DELETE fails retryable before
/// its marker (layout recheck at the moved path) and a retry lands
/// it at the warm tier — or it lands directly. Never acceptable:
/// lost rows, resurrected tombstones, or a delete that silently
/// targeted the old location. Verified again after a reopen.
#[test]
fn tier_move_during_presync_keeps_rows_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hot = dir.path().join("hot");
    let warm = dir.path().join("warm");
    std::fs::create_dir_all(&hot).expect("hot dir");
    std::fs::create_dir_all(&warm).expect("warm dir");
    let tiers = || vec![("warm".to_string(), warm.clone())];
    let engine = leader_engine_tiered(&hot, tiers());
    seed(&engine, 2_000);
    assert_eq!(count(&engine, "px < 500"), 500, "seed sanity");

    let eng = Arc::clone(&engine);
    let deleter = std::thread::spawn(move || {
        esuyo_tsdb::set_sync_live_delay_ms(6_000);
        let r = eng.execute("DELETE FROM trades WHERE px < 500");
        esuyo_tsdb::set_sync_live_delay_ms(0);
        r
    });
    std::thread::sleep(Duration::from_millis(700));
    engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER warm")
        .expect("tier move during pre-sync");

    let first = deleter.join().expect("deleter thread");
    let mut attempts = 1;
    if first.is_err() {
        // Retryable pre-marker failure is an acceptable outcome.
        engine
            .execute("DELETE FROM trades WHERE px < 500")
            .expect("delete retry after move");
        attempts += 1;
    }
    eprintln!(
        "stall382: tier-move delete outcome attempts={attempts} first_err={:?}",
        first.err()
    );
    assert_eq!(
        count(&engine, "px < 500"),
        0,
        "tombstones landed exactly once"
    );
    assert_eq!(count(&engine, "px >= 500"), 1_500, "survivors intact");

    drop(engine);
    let reopened = leader_engine_tiered(&hot, tiers());
    assert_eq!(
        count(&reopened, "px < 500"),
        0,
        "delete durable across reopen"
    );
    assert_eq!(
        count(&reopened, "px >= 500"),
        1_500,
        "rows durable across reopen"
    );
}

/// Storage dir of a partition root (CURRENT generation or legacy).
fn storage_dir_of(part_root: &std::path::Path) -> std::path::PathBuf {
    if let Ok(text) = std::fs::read_to_string(part_root.join("CURRENT")) {
        let name = text.trim();
        if name.starts_with("gen-") {
            return part_root.join(name);
        }
    }
    part_root.to_path_buf()
}

/// Drive detached checkpoint claims (scratch inserts advance seqs)
/// until the trades partition carries a `.checksums` sidecar, then
/// settle briefly so no certification pass is mid-flight when the
/// caller snapshots the sidecar bytes.
fn wait_certified_sidecar(engine: &Engine, root: &std::path::Path) -> std::path::PathBuf {
    let storage = storage_dir_of(&part_root(root));
    let sidecar = storage.join(".checksums");
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut n = 0u64;
    while !sidecar.is_file() {
        assert!(
            Instant::now() < deadline,
            "no .checksums sidecar within 60s (checkpoint never certified trades)"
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
    assert!(!bytes.is_empty(), "column file must be non-empty to flip");
    bytes[0] ^= 0xFF;
    std::fs::write(path, &bytes).expect("flip byte");
}

/// #382/#397 merge-check (sidecar alone; no manifest assertion):
/// a DELETE over a flipped certified byte must REFUSE (as on
/// main, where the apply-time sync's #388 verify fails) and
/// leave the sidecar — and any manifest/pointer — unchanged.
/// Pre-fix, the apply skipped that sync on the watermark and
/// the DELETE returned Ok(rows_affected: 1).
#[test]
fn presync_delete_refuses_flipped_certified_byte_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader_engine(dir.path());
    seed(&engine, 200);
    let part = part_root(dir.path());
    let sidecar = wait_certified_sidecar(&engine, dir.path());
    let storage = storage_dir_of(&part);
    let sidecar_before = std::fs::read(&sidecar).expect("sidecar before");
    let manifest_before = std::fs::read(part.join(".manifest")).ok();
    let deleted_before = std::fs::read(part.join(".deleted")).ok();

    flip_first_byte(&storage.join("px"));
    let res = engine.execute("DELETE FROM trades WHERE px = 3.5");
    assert!(
        res.is_err(),
        "delete must refuse over a flipped certified byte, got {res:?}"
    );
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(
        std::fs::read(&sidecar).expect("sidecar after"),
        sidecar_before,
        "refused delete leaves the sidecar unchanged"
    );
    assert_eq!(
        std::fs::read(part.join(".manifest")).ok(),
        manifest_before,
        "refused delete leaves the manifest unchanged"
    );
    assert_eq!(
        std::fs::read(part.join(".deleted")).ok(),
        deleted_before,
        "refused delete publishes no new tombstone pointer"
    );

    // No restore-retry assertion here: the in-process memoised
    // sidecar verdict (`partition_checksum_error`, keyed by sidecar
    // version) keeps refusing in this process even if the byte is
    // flipped back — identical on main. The clean-retry property
    // is pinned at the presync layer in partition.rs
    // (`presync_refuses_flipped_certified_byte_and_leaves_sidecar_382`).
}

/// UPDATE twin: the same flipped certified byte must refuse the
/// UPDATE pre-marker, sidecar/manifest/`.updated` unchanged.
#[test]
fn presync_update_refuses_flipped_certified_byte_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader_engine(dir.path());
    seed(&engine, 200);
    let part = part_root(dir.path());
    let sidecar = wait_certified_sidecar(&engine, dir.path());
    let storage = storage_dir_of(&part);
    let sidecar_before = std::fs::read(&sidecar).expect("sidecar before");
    let manifest_before = std::fs::read(part.join(".manifest")).ok();
    let updated_before = std::fs::read(part.join(".updated")).ok();

    flip_first_byte(&storage.join("px"));
    let res = engine.execute("UPDATE trades SET px = px + 1000 WHERE px = 3.5");
    assert!(
        res.is_err(),
        "update must refuse over a flipped certified byte, got {res:?}"
    );
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(
        std::fs::read(&sidecar).expect("sidecar after"),
        sidecar_before,
        "refused update leaves the sidecar unchanged"
    );
    assert_eq!(
        std::fs::read(part.join(".manifest")).ok(),
        manifest_before,
        "refused update leaves the manifest unchanged"
    );
    assert_eq!(
        std::fs::read(part.join(".updated")).ok(),
        updated_before,
        "refused update publishes no new patch pointer"
    );

    // (No restore-retry assertion: see the DELETE twin — the
    // process-lifetime memoised sidecar verdict refuses in-process
    // on main too; clean retry is pinned at the presync layer.)
}

/// Second partition-sharing form of the exit test: the concurrent
/// INSERT goes to the SAME partition the DELETE is syncing. Its
/// append runs under `repl_write_lock` and takes the partition
/// writer guard, so the pre-sync must not hold that guard across
/// its fsyncs.
#[test]
fn presync_delay_does_not_block_same_partition_insert_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader_engine(dir.path());
    seed(&engine, 2_000);

    let eng = Arc::clone(&engine);
    let deleter = std::thread::spawn(move || {
        esuyo_tsdb::set_sync_live_delay_ms(10_000);
        let r = eng.execute("DELETE FROM trades WHERE px < 500");
        esuyo_tsdb::set_sync_live_delay_ms(0);
        r
    });
    std::thread::sleep(Duration::from_millis(700));

    let t0 = Instant::now();
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'NEW', 99999.0)")
        .expect("concurrent insert");
    let elapsed = t0.elapsed();
    eprintln!(
        "stall382: same-partition INSERT during 10s column-sync delay took {elapsed:?} (N=1)"
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "same-partition INSERT blocked {elapsed:?} behind the DELETE column sync"
    );

    let del = deleter.join().expect("deleter thread");
    del.expect("delete completes");
    assert_eq!(count(&engine, "px < 500"), 0, "tombstones published");
    assert_eq!(count(&engine, "sym = 'NEW'"), 1, "inserted row kept");
}
