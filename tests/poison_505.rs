//! #505: an apply-poisoned node must refuse writer statements that
//! bypass the planner gate (`execute_plan`'s `is_write_allowed`
//! check): tier layout statements (handled before the planner, never
//! logged) and catalog-mutating role statements (written straight to
//! the local roles file). Reads (`SHOW TIERS`, `pg_roles`) stay
//! available, a non-poisoned follower keeps its node-local MOVE, and
//! the background tier-policy mover must not move partitions while
//! poisoned.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplMode, ReplState, Role};

const CREATE: &str = "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)";

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn seed(engine: &Engine, date: &str, n: usize) {
    let mut values = String::new();
    for i in 0..n {
        if !values.is_empty() {
            values.push(',');
        }
        values.push_str(&format!(
            "('{date} 10:{:02}:{:02}', 'S{i}', {}.0, {i})",
            i / 60 % 60,
            i % 60,
            i as f64 + 1.0
        ));
    }
    ok(engine, &format!("INSERT INTO trades VALUES {values}"));
}

fn repl_tiered(
    root: &Path,
    role: Role,
    node: &str,
    tiers: Vec<(String, PathBuf)>,
    scan_secs: u64,
) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = esuyo_tsdb::ReplConfig {
        mode: ReplMode::Manual,
        node_id: node.to_string(),
        initial_role: Some(role),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    state.set_role(role).expect("role");
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            tiers,
            tier_policy_scan_secs: scan_secs,
            ..Default::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
}

fn tier_of(engine: &Engine, dir_date: &str) -> Option<String> {
    match engine.execute("SHOW TIERS") {
        Ok(QueryResult::Rows(rs)) => rs
            .to_text_rows()
            .into_iter()
            .find(|r| r[0].as_deref() == Some(dir_date))
            .map(|r| r[1].clone().expect("tier")),
        other => panic!("SHOW TIERS failed: {other:?}"),
    }
}

fn poisoned(state: &ReplState) -> String {
    state
        .apply_poison()
        .expect("node must be poisoned for this test")
}

#[test]
fn tier_layout_statements_refused_when_poisoned() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("leader");
    let warm = tmp.path().join("leader-warm");
    let (engine, state) = repl_tiered(
        &hot,
        Role::Leader,
        "poison505-leader",
        vec![("warm".to_string(), warm.clone())],
        3600,
    );
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 20);
    seed(&engine, "2026-12-10", 5);
    assert_eq!(tier_of(&engine, "2026.12.11").as_deref(), Some("hot"));

    state.poison_apply("test poison #505".to_string());
    let reason = poisoned(&state);

    for sql in [
        "MOVE PARTITION '2026-12-11' TO TIER warm",
        "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER warm",
        "SET TIER POLICY warm AFTER '30 days'",
    ] {
        let err = engine
            .execute(sql)
            .expect_err(&format!("poisoned node must refuse: {sql}"));
        let msg = err.to_string();
        assert!(
            msg.contains("poisoned"),
            "refusal for {sql} must name the poison: {msg} (reason {reason})"
        );
    }
    // Nothing moved, no policy persisted.
    assert_eq!(tier_of(&engine, "2026.12.11").as_deref(), Some("hot"));
    assert_eq!(tier_of(&engine, "2026.12.10").as_deref(), Some("hot"));
    assert!(
        !hot.join(".tier-policy").exists(),
        "refused SET TIER POLICY must not persist"
    );
    // Reads stay available on a poisoned node.
    assert!(matches!(
        engine.execute("SHOW TIERS"),
        Ok(QueryResult::Rows(_))
    ));
    assert!(matches!(
        engine.execute("SELECT COUNT(*) FROM trades"),
        Ok(QueryResult::Rows(_))
    ));
}

#[test]
fn role_ddl_refused_when_poisoned_but_reads_work() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("leader");
    let (engine, state) = repl_tiered(&hot, Role::Leader, "poison505-roles", vec![], 3600);
    ok(&engine, CREATE);
    state.poison_apply("test poison #505 roles".to_string());

    for sql in [
        "CREATE ROLE poison505_ghost LOGIN PASSWORD 'Str0ng!Passw0rd'",
        "CREATE SEQUENCE poison505_seq",
        "GRANT SELECT ON trades TO poison505_ghost",
    ] {
        let err = engine
            .execute(sql)
            .expect_err(&format!("poisoned node must refuse: {sql}"));
        assert!(
            err.to_string().contains("poisoned"),
            "refusal for {sql} must name the poison: {err}"
        );
    }
    // The refused CREATE ROLE was not persisted.
    let rows = match engine.execute("SELECT rolname FROM pg_roles") {
        Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
        other => panic!("pg_roles read failed: {other:?}"),
    };
    assert!(
        !rows
            .iter()
            .any(|r| r[0].as_deref() == Some("poison505_ghost")),
        "refused CREATE ROLE leaked into the catalog: {rows:?}"
    );
}

#[test]
fn follower_move_still_works_when_not_poisoned() {
    // Node-local moves on a healthy follower are by design (see
    // tests/tiering.rs h2): the #505 refusal is poison-only.
    let tmp = tempfile::tempdir().expect("tempdir");
    let leader_hot = tmp.path().join("leader");
    let leader_warm = tmp.path().join("leader-warm");
    let follower_hot = tmp.path().join("follower");
    let follower_warm = tmp.path().join("follower-warm");
    let (leader, lstate) = repl_tiered(
        &leader_hot,
        Role::Leader,
        "poison505-follower-leader",
        vec![("warm".to_string(), leader_warm)],
        3600,
    );
    let (follower, fstate) = repl_tiered(
        &follower_hot,
        Role::Replica,
        "poison505-follower",
        vec![("warm".to_string(), follower_warm)],
        3600,
    );
    ok(&leader, CREATE);
    seed(&leader, "2026-12-11", 10);
    let wal = lstate.wal().expect("leader wal");
    let seed_seq = lstate.applied_seq();
    for seq in wal.first_seq().max(1)..=seed_seq {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            follower
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("follower apply seq {seq}: {e}"));
        }
    }
    assert!(fstate.apply_poison().is_none());
    ok(&follower, "MOVE PARTITION '2026-12-11' TO TIER warm");
    assert_eq!(tier_of(&follower, "2026.12.11").as_deref(), Some("warm"));
}

#[test]
fn tier_policy_mover_skips_passes_when_poisoned() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("leader");
    let warm = tmp.path().join("leader-warm");
    let (engine, state) = repl_tiered(
        &hot,
        Role::Leader,
        "poison505-mover",
        vec![("warm".to_string(), warm.clone())],
        1,
    );
    ok(&engine, CREATE);
    // A date guaranteed older than 0 days of age.
    seed(&engine, "2026-12-11", 10);
    ok(&engine, "SET TIER POLICY warm AFTER '0 days'");
    // Poison before the first mover pass (scan interval is 1 s and
    // the mover sleeps a full interval before its first pass).
    state.poison_apply("test poison #505 mover".to_string());

    let deadline = Instant::now() + Duration::from_millis(3500);
    let mut saw_warm = false;
    while Instant::now() < deadline {
        if tier_of(&engine, "2026.12.11").as_deref() == Some("warm") {
            saw_warm = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        !saw_warm,
        "background tier mover moved a partition on a poisoned node"
    );
    assert_eq!(tier_of(&engine, "2026.12.11").as_deref(), Some("hot"));
}
