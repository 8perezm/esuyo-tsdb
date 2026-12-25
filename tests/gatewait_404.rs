//! #404 F2 regression tests: a replicated leader must not hold the
//! write gate / repl write lock while waiting for a background
//! VACUUM or SEAL build to publish, so INSERTs on other tables stall
//! for the whole build (which grows with partition size).
//!
//! Deterministic form: the bg build is parked at its pause hook
//! (point 1 = before build) while an INSERT into another table must
//! complete on the leader. On the pre-fix tree the INSERT blocks on
//! the gate/lock the VACUUM/SEAL statement holds across its
//! `wait_bg_*` settle, so it cannot complete until the test releases
//! the pause — the assertion fails for exactly the stall reason.
//! Each test prints its case count line (`GATEWAIT_CASES N=1 ...`).

use std::path::Path;
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Date, Engine, EngineOptions, ReplConfig, ReplState};

// The pause hooks are process-global; serialize the tests in this
// binary on one lock (same discipline as vacuum_sql's hook lock).
static HOOK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
fn hook_lock() -> std::sync::MutexGuard<'static, ()> {
    HOOK_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("query") {
        esuyo_tsdb::QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn count_cell(engine: &Engine, sql: &str) -> String {
    text_rows(engine, sql)[0][0].clone().expect("count cell")
}

fn ts_of(i: i64) -> String {
    let s = i.rem_euclid(86_400);
    format!(
        "2026-12-11 {:02}:{:02}:{:02}",
        s / 3600,
        (s % 3600) / 60,
        s % 60
    )
}

fn seed(engine: &Engine, table: &str, rows: i64) {
    let mut i: i64 = 0;
    while i < rows {
        let end = (i + 2_000).min(rows);
        let mut values = String::new();
        for n in i..end {
            if !values.is_empty() {
                values.push_str(", ");
            }
            values.push_str(&format!("('{}', 'S{}', {})", ts_of(n), n % 37, n));
        }
        ok(engine, &format!("INSERT INTO {table} VALUES {values}"));
        i = end;
    }
}

fn repl_engine(root: &Path, role: Role, node: &str) -> Arc<Engine> {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    if role == Role::Leader {
        let _ = state.set_role(Role::Leader);
    }
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    Arc::new(Engine::open_with_options(root, opts).expect("open engine"))
}

type InsertSpawn = (
    std::thread::JoinHandle<Result<(), String>>,
    mpsc::Receiver<Result<(), String>>,
);

/// Run `insert_sql` on a thread; return its result channel.
fn spawn_insert(engine: Arc<Engine>, sql: String) -> InsertSpawn {
    let (tx, rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        let r = engine.execute(&sql).map(|_| ()).map_err(|e| e.to_string());
        let _ = tx.send(r.clone());
        r
    });
    (handle, rx)
}

/// While a background build is parked, the INSERT must complete
/// within `within`; returns whether it did (before any release).
fn insert_completes_while_paused(
    engine: &Arc<Engine>,
    sql: &str,
    within: Duration,
) -> (bool, std::thread::JoinHandle<Result<(), String>>) {
    let (handle, rx) = spawn_insert(Arc::clone(engine), sql.to_string());
    let completed = matches!(rx.recv_timeout(within), Ok(Ok(())));
    (completed, handle)
}

#[test]
fn leader_insert_flows_during_paused_vacuum_build() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let leader = repl_engine(&root, Role::Leader, "leader");
    ok(&leader, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    ok(&leader, "CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&leader, "t", 30_000);
    seed(&leader, "u", 1);
    leader
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(&leader, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    ok(&leader, "DELETE FROM t WHERE n < 15000");

    esuyo_tsdb::bg_vacuum::set_pause_for_root(1, Some(&root));
    let vac_engine = Arc::clone(&leader);
    let vac = std::thread::spawn(move || {
        vac_engine
            .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
            .map(|_| ())
            .map_err(|e| e.to_string())
    });
    let parked = esuyo_tsdb::bg_vacuum::wait_pause(1, Duration::from_secs(30));
    assert!(parked, "bg vacuum build never reached pause point 1");

    let t0 = Instant::now();
    let (completed_before_release, ins) = insert_completes_while_paused(
        &leader,
        "INSERT INTO u VALUES ('2026-12-11 11:00:00', 'S1', 424242)",
        Duration::from_secs(10),
    );
    let insert_wait_ms = t0.elapsed().as_millis();
    println!(
        "GATEWAIT_CASES N=1 case=vacuum completed_before_release={completed_before_release} insert_wait_ms={insert_wait_ms}"
    );

    esuyo_tsdb::bg_vacuum::release_pause();
    let vac_r = vac.join().expect("vacuum thread");
    let ins_r = ins.join().expect("insert thread");
    assert!(vac_r.is_ok(), "VACUUM failed: {vac_r:?}");
    assert!(ins_r.is_ok(), "INSERT failed: {ins_r:?}");
    assert!(
        completed_before_release,
        "leader INSERT did not complete while the vacuum build was parked; \
         the VACUUM statement held the write gate/lock across its bg-build wait (#404 F2)"
    );
    assert_eq!(
        count_cell(&leader, "SELECT count(*) FROM t WHERE n >= 15000"),
        "15000"
    );
    assert_eq!(count_cell(&leader, "SELECT count(*) FROM u"), "2");
}

#[test]
fn leader_insert_flows_during_paused_seal_build() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let leader = repl_engine(&root, Role::Leader, "leader");
    ok(
        &leader,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
    );
    ok(&leader, "CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&leader, "t", 30_000);
    seed(&leader, "u", 1);

    esuyo_tsdb::bg_seal::set_pause_for_root(1, Some(&root));
    let seal_engine = Arc::clone(&leader);
    let seal = std::thread::spawn(move || {
        seal_engine
            .execute("SEAL TABLE t FOR DATE '2026-12-11'")
            .map(|_| ())
            .map_err(|e| e.to_string())
    });
    let parked = esuyo_tsdb::bg_seal::wait_pause(1, Duration::from_secs(30));
    assert!(parked, "bg seal build never reached pause point 1");

    let t0 = Instant::now();
    let (completed_before_release, ins) = insert_completes_while_paused(
        &leader,
        "INSERT INTO u VALUES ('2026-12-11 11:00:00', 'S1', 424242)",
        Duration::from_secs(10),
    );
    let insert_wait_ms = t0.elapsed().as_millis();
    println!(
        "GATEWAIT_CASES N=1 case=seal completed_before_release={completed_before_release} insert_wait_ms={insert_wait_ms}"
    );

    esuyo_tsdb::bg_seal::release_pause();
    let seal_r = seal.join().expect("seal thread");
    let ins_r = ins.join().expect("insert thread");
    assert!(seal_r.is_ok(), "SEAL failed: {seal_r:?}");
    assert!(ins_r.is_ok(), "INSERT failed: {ins_r:?}");
    assert!(
        completed_before_release,
        "leader INSERT did not complete while the seal build was parked; \
         the SEAL statement held the write gate/lock across its bg-build wait (#404 F2)"
    );
    assert_eq!(count_cell(&leader, "SELECT count(*) FROM t"), "30000");
    assert_eq!(count_cell(&leader, "SELECT count(*) FROM u"), "2");
}
