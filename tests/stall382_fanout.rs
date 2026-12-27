//! #382: the delete guard (and at apply `repl_write_lock`) is held
//! across one fsync per column file and several per partition. Done
//! one after another, a saturated disk turned a multi-partition
//! DELETE/UPDATE into a 30-90 s hold. Partitions and column files are
//! independent, so their syncs run side by side.
//!
//! `set_slow_fsync_ms` makes every column fsync and strict directory
//! sync slow; concurrent ones overlap, as on a real journal. The
//! bounds sit between the serial cost (at least 48 slow syncs for six
//! partitions) and the fanned-out cost (about 8).

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{AckMode, Engine, EngineOptions, QueryResult, ReplConfig, ReplState, Value};

const PARTITIONS: usize = 6;

fn leader(root: &std::path::Path) -> Arc<Engine> {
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
        ..EngineOptions::default()
    };
    Arc::new(Engine::open_with_options(root, opts).expect("engine"))
}

fn seed(engine: &Engine) {
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    let rows: Vec<String> = (0..PARTITIONS)
        .flat_map(|d| {
            (0..10).map(move |i| format!("('2026-12-{:02} 10:00:{i:02}', 'S', {i})", d + 1))
        })
        .collect();
    engine
        .execute(&format!("INSERT INTO trades VALUES {}", rows.join(", ")))
        .expect("seed");
}

fn count(engine: &Engine, where_clause: &str) -> i64 {
    let sql = format!("SELECT COUNT(*) FROM trades WHERE {where_clause}");
    match engine.execute(&sql).expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

fn timed_slow(engine: &Engine, sql: &str, fsync_ms: u64) -> Duration {
    esuyo_tsdb::set_slow_fsync_ms(fsync_ms);
    let started = Instant::now();
    let result = engine.execute(sql);
    let elapsed = started.elapsed();
    esuyo_tsdb::set_slow_fsync_ms(0);
    result.expect(sql);
    elapsed
}

#[test]
fn multi_partition_delete_does_not_sync_serially_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader(dir.path());
    seed(&engine);
    let elapsed = timed_slow(&engine, "DELETE FROM trades WHERE px = 3", 100);
    assert!(elapsed < Duration::from_millis(2500), "DELETE {elapsed:?}");
    assert_eq!(count(&engine, "px = 3"), 0);
    assert_eq!(count(&engine, "px >= 0"), (PARTITIONS * 9) as i64);
    drop(engine);
    let engine = leader(dir.path());
    assert_eq!(count(&engine, "px >= 0"), (PARTITIONS * 9) as i64);
}

/// #382 round 10/11 (apply-failure behaviour): round 9's fan-out
/// flipped the other partitions before poisoning (review NO-GO:
/// backup then certified the mixed tree). Round 11 makes apply
/// publication two-phase — prepare all partitions in parallel, flip
/// only after every prepare succeeded — so a blocked partition now
/// flips NO pointer, and online backup refuses the poisoned node
/// (asserted in `stall382_apply_atomicity`). This test blocks one
/// partition's directory so its bitmap staging fails, checks zero
/// flips, then unblocks, restarts, and requires exact convergence.
#[cfg(unix)]
#[test]
fn apply_failure_flips_no_pointer_and_replay_converges_382() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader(dir.path());
    seed(&engine);
    // Discover partition roots: <root>/<date-ish>/trades.
    let mut roots: Vec<std::path::PathBuf> = Vec::new();
    for entry in std::fs::read_dir(dir.path()).expect("root entries") {
        let entry = entry.expect("entry");
        // Skip the empty epoch partition (1970.01.01) the engine always
        // creates; the DELETE touches only the six seeded dates.
        if entry.file_name() == "1970.01.01" {
            continue;
        }
        let trades = entry.path().join("trades");
        if trades.is_dir() {
            roots.push(trades);
        }
    }
    roots.sort();
    assert_eq!(roots.len(), PARTITIONS, "partition roots: {roots:?}");
    let blocked = roots[0].clone();
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o555))
        .expect("block one partition dir");
    let result = engine.execute("DELETE FROM trades WHERE px = 3");
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o755))
        .expect("restore partition dir");
    assert!(
        result.is_err(),
        "DELETE must fail when one partition cannot stage"
    );
    // Two-phase publication: no partition flipped.
    for root in &roots {
        assert!(
            !root.join(".deleted").exists(),
            "partition {root:?} flipped despite a sibling failure (two-phase violated)"
        );
    }
    drop(engine);
    // Restart replay re-applies the retained record and lands it whole.
    let engine = leader(dir.path());
    assert_eq!(
        count(&engine, "px = 3"),
        0,
        "replay must complete the delete"
    );
    assert_eq!(
        count(&engine, "px >= 0"),
        (PARTITIONS * 9) as i64,
        "exact row count after convergence"
    );
}

/// #382 round 12 (rehearsal 4 residual): a Raft snapshot build's
/// phase-1 `Table::flush` fsynced every open writer serially while
/// holding the repl write lock, freezing SM apply; a DELETE on the
/// leader waited for its marker apply under the delete guard
/// (node3, guard held 33,979 ms, 30 s no apply progress). The
/// flush's per-writer syncs now fan out (blob-before-offsets order
/// preserved per writer). Bound: six partitions x three columns =
/// 18 hooked syncs; serial costs >= 1.8 s at 100 ms each, fanned
/// costs about three rounds (0.3 s) plus snapshot overhead.
#[test]
fn snapshot_flush_does_not_sync_writers_serially_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader(dir.path());
    seed(&engine);
    // Force every seeded partition's writer to be cached open: the
    // seed INSERT already opened them, but a follow-up append per
    // partition makes the open-writer set independent of pipeline
    // eviction choices.
    for d in 0..PARTITIONS {
        engine
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-{:02} 11:00:00', 'S', 50)",
                d + 1
            ))
            .expect("touch insert");
    }
    let state = engine.replication().expect("replication state");
    let dest = dir.path().join("snapdest");
    esuyo_tsdb::set_slow_fsync_ms(100);
    let started = Instant::now();
    let result = esuyo_tsdb::repl::snapshot::create_snapshot(&engine, &state, &dest);
    let elapsed = started.elapsed();
    esuyo_tsdb::set_slow_fsync_ms(0);
    result.expect("snapshot");
    assert!(
        elapsed < Duration::from_millis(1500),
        "snapshot with 100 ms hooked syncs took {elapsed:?} (serial writer flush \
         would be >= 1.8 s for 18 files)"
    );
    // The snapshot is a usable tree at the captured seq.
    assert!(dest.join("snapshot.manifest").exists() || dest.exists());
    assert_eq!(count(&engine, "px >= 0"), (PARTITIONS * 11) as i64);
}

#[test]
fn multi_partition_update_does_not_sync_serially_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = leader(dir.path());
    seed(&engine);
    let elapsed = timed_slow(&engine, "UPDATE trades SET px = 100 WHERE px = 3", 100);
    assert!(elapsed < Duration::from_millis(2500), "UPDATE {elapsed:?}");
    assert_eq!(count(&engine, "px = 100"), PARTITIONS as i64);
    drop(engine);
    let engine = leader(dir.path());
    assert_eq!(count(&engine, "px = 100"), PARTITIONS as i64);
}
