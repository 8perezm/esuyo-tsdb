//! Issue #343: tier-resolution fallbacks must never silently resolve
//! to the HOT root.
//!
//! (a) A date MOVEd to `cold`, then the `cold` tier removed from the
//! persisted `.tiers` config (but the placement still recorded in
//! `.tier-locations`): reopening the engine without the cold tier
//! configured must fail closed with `TierUnavailable` naming the
//! tier and date, and NO file may be created under the hot root for
//! that date. (On the pre-fix tree the resolvers returned the hot
//! path for such a date and the open error, where one existed, was
//! not `TierUnavailable`.)
//!
//! (b) The same data directory with `cold` configured (explicitly):
//! reads and writes work, and new writes for the moved date land in
//! the cold tree, not the hot tree.
//!
//! (c) A snapshot of a tiered (Manual-replication) leader installed
//! on a follower converges exactly (snapshot collapses tiers onto
//! the follower's hot root), exercising the tier-aware snapshot
//! file walk.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use esuyo_tsdb::{Engine, EngineOptions, QueryResult};

const CREATE: &str = "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)";
const DAY_SQL: &str = "2026-03-06";
const DAY_DIR: &str = "2026.03.06";

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn rows_of(engine: &Engine) -> Vec<Vec<Option<String>>> {
    text_rows(engine, "SELECT ts, sym, px, qty FROM trades ORDER BY qty")
}

fn count_of(engine: &Engine) -> i64 {
    let rows = text_rows(engine, "SELECT COUNT(*) FROM trades");
    rows[0][0]
        .as_deref()
        .expect("count present")
        .parse()
        .expect("count numeric")
}

/// Seed `n` rows on `DAY_SQL` with qty markers `base..base+n`.
fn seed(engine: &Engine, start: usize, n: usize, base: i64) {
    for j in 0..n {
        let i = start + j;
        ok(
            engine,
            &format!(
                "INSERT INTO trades VALUES ('{DAY_SQL} 10:{:02}:{:02}', 'S{}', {:.2}, {})",
                (i / 60) % 60,
                i % 60,
                i % 37,
                100.0 + (i % 100) as f64 * 0.01,
                base + j as i64
            ),
        );
    }
}

fn engine_with_tiers(hot: &Path, tiers: &[(String, PathBuf)]) -> Engine {
    Engine::open_with_options(
        hot,
        EngineOptions {
            tiers: tiers.to_vec(),
            ..Default::default()
        },
    )
    .expect("open engine")
}

/// Build a data dir with 25 rows on DAY moved to `cold`, then drop
/// the engine. Returns (hot, cold).
fn moved_to_cold(tmp: &Path) -> (PathBuf, PathBuf) {
    let hot = tmp.join("hot");
    let cold = tmp.join("cold");
    {
        let engine = engine_with_tiers(&hot, &[("cold".to_string(), cold.clone())]);
        ok(&engine, CREATE);
        seed(&engine, 0, 25, 0);
        ok(&engine, &format!("MOVE PARTITION '{DAY_SQL}' TO TIER cold"));
        assert_eq!(count_of(&engine), 25);
    }
    assert!(
        cold.join(DAY_DIR).join("trades").is_dir(),
        "partition must live in the cold tree after MOVE"
    );
    (hot, cold)
}

/// Remove every `cold` line from the persisted `.tiers`, leaving the
/// `.tier-locations` placement untouched (operator dropped the tier
/// from the configuration).
fn drop_cold_from_persisted_tiers(hot: &Path) {
    let tiers_file = hot.join(".tiers");
    let text = fs::read_to_string(&tiers_file).expect("read .tiers");
    assert!(text.contains("cold"), ".tiers must record cold: {text:?}");
    let kept: Vec<&str> = text
        .lines()
        .filter(|line| {
            !line
                .split('\t')
                .next()
                .is_some_and(|name| name.trim() == "cold")
        })
        .collect();
    fs::write(&tiers_file, kept.join("\n") + "\n").expect("rewrite .tiers");
    let locations = fs::read_to_string(hot.join(".tier-locations")).expect(".tier-locations");
    assert!(
        locations.contains("cold"),
        "placement must still name cold: {locations:?}"
    );
}

#[test]
fn unconfigured_tier_open_fails_closed_no_hot_write_343() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (hot, cold) = moved_to_cold(tmp.path());
    drop_cold_from_persisted_tiers(&hot);

    // The hot tree must not gain the moved date at any point.
    assert!(
        !hot.join(DAY_DIR).join("trades").exists(),
        "moved partition must not be under the hot root before reopen"
    );

    let err = match Engine::open_with_options(
        &hot,
        EngineOptions {
            tiers: vec![],
            ..Default::default()
        },
    ) {
        Ok(_) => panic!("open without the recorded cold tier must fail closed"),
        Err(e) => e,
    };
    assert!(
        matches!(err, esuyo_tsdb::Error::TierUnavailable(_)),
        "expected TierUnavailable, got {err:?}"
    );
    let msg = err.to_string();
    assert!(
        msg.contains("cold") && msg.contains(DAY_DIR),
        "error must name the tier and the date: {msg}"
    );

    // No file was created under the hot root for that date, and the
    // cold copy is untouched.
    assert!(
        !hot.join(DAY_DIR).join("trades").exists(),
        "no hot file may be created for a date placed in an unconfigured tier"
    );
    assert!(cold.join(DAY_DIR).join("trades").is_dir());

    // Restoring the tier config makes the same directory open and
    // read exactly (the refusal hid nothing permanently).
    let engine = engine_with_tiers(&hot, &[("cold".to_string(), cold.clone())]);
    assert_eq!(count_of(&engine), 25);
    drop(engine);
    assert!(!hot.join(DAY_DIR).join("trades").exists());
}

#[test]
fn configured_tier_reads_and_writes_work_343() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (hot, cold) = moved_to_cold(tmp.path());

    // Explicitly configure the cold tier again: reads/writes work.
    let engine = engine_with_tiers(&hot, &[("cold".to_string(), cold.clone())]);
    assert_eq!(count_of(&engine), 25);
    seed(&engine, 100, 5, 5000);
    assert_eq!(count_of(&engine), 30);
    let rows = text_rows(
        &engine,
        "SELECT qty FROM trades WHERE qty >= 5000 ORDER BY qty",
    );
    let qtys: Vec<i64> = rows
        .iter()
        .map(|r| r[0].as_deref().expect("qty").parse().expect("qty i64"))
        .collect();
    assert_eq!(qtys, vec![5000, 5001, 5002, 5003, 5004]);
    drop(engine);

    // New writes for the moved date landed in the cold tree only.
    assert!(cold.join(DAY_DIR).join("trades").is_dir());
    assert!(
        !hot.join(DAY_DIR).join("trades").exists(),
        "writes for a cold date must never land under the hot root"
    );
}

#[cfg(feature = "server")]
fn repl_engine_tiered(
    root: &Path,
    role: esuyo_tsdb::Role,
    node: &str,
    tiers: Vec<(String, PathBuf)>,
) -> (Arc<Engine>, Arc<esuyo_tsdb::ReplState>) {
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
            replication: Some(Arc::clone(&state)),
            tiers,
            ..Default::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
}

#[cfg(feature = "server")]
#[test]
fn snapshot_of_tiered_engine_restore_exact_343() {
    use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};

    let tmp = tempfile::tempdir().expect("tempdir");
    let leader_hot = tmp.path().join("leader");
    let leader_cold = tmp.path().join("leader-cold");
    let follower_hot = tmp.path().join("follower");
    let follower_cold = tmp.path().join("follower-cold");

    let (leader, lstate) = repl_engine_tiered(
        &leader_hot,
        esuyo_tsdb::Role::Leader,
        "leader-343",
        vec![("cold".to_string(), leader_cold.clone())],
    );
    let (follower, fstate) = repl_engine_tiered(
        &follower_hot,
        esuyo_tsdb::Role::Replica,
        "follower-343",
        vec![("cold".to_string(), follower_cold.clone())],
    );

    ok(&leader, CREATE);
    seed(&leader, 0, 25, 0);
    ok(&leader, &format!("MOVE PARTITION '{DAY_SQL}' TO TIER cold"));
    // Writes after the move still land in the tiered tree and must be
    // captured by the snapshot's tier-aware walk.
    seed(&leader, 100, 5, 5000);
    assert_eq!(count_of(&leader), 30);
    assert!(leader_cold.join(DAY_DIR).join("trades").is_dir());

    let snap_dir = tmp.path().join("snap");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("create tiered snapshot");
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false)
        .expect("install snapshot on follower");

    // Exact convergence: follower holds the leader's rows on ITS hot
    // root (placement never travels), nothing in its cold root.
    assert_eq!(rows_of(&follower), rows_of(&leader));
    assert_eq!(count_of(&follower), 30);
    assert!(follower_hot.join(DAY_DIR).join("trades").is_dir());
    assert!(!follower_cold.join(DAY_DIR).exists());
    // Leader still intact in its cold tree.
    assert_eq!(count_of(&leader), 30);
    assert!(leader_cold.join(DAY_DIR).join("trades").is_dir());
}
