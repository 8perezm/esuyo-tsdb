//! Issue #348: a DELETE (and every UPDATE queued behind it on the
//! per-table delete guard) could stall indefinitely because the
//! mutation statements took the unbounded background-seal/vacuum
//! settle wait *while holding* `delete_guard`, and that wait
//! re-gathered jobs scheduled while waiting — under a continuous
//! insert stream the wait never emptied.
//!
//! The fix settles only the jobs in flight at call time, before
//! taking the guard (`bg_seal::wait_inflight_settled` /
//! `bg_vacuum::wait_inflight_settled` in `execute_delete` /
//! `execute_update`); jobs scheduled later are fenced by the
//! gen/layout commit recheck.
//!
//! The mechanism test below is event-based, not timing-based: a
//! seal job A is parked inside the bg-seal worker, a DELETE starts
//! (its settle snapshot contains only A), a second seal job B is
//! scheduled and parked *after* it, A is released, and the DELETE
//! must complete while B is still parked. On the pre-fix code the
//! DELETE re-gathers B and stays blocked behind the parked B, so
//! the assertion fails. The exactness tests pin UPDATE/DELETE
//! interleavings over an overlay, across a restart, and on a
//! replicated leader.

#![cfg(all(feature = "server", feature = "fault-inject"))]

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use esuyo_tsdb::bg_seal;
use esuyo_tsdb::{Engine, QueryResult};

// The bg-seal fault hooks are process-global; serialize hook tests.
static HOOK_LOCK: Mutex<()> = Mutex::new(());
fn hook_lock() -> std::sync::MutexGuard<'static, ()> {
    HOOK_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn open(root: &Path) -> Engine {
    Engine::open(root).expect("open")
}

fn scalar_long(engine: &Engine, sql: &str) -> i64 {
    match engine.execute(sql).expect("query") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            Some(esuyo_tsdb::Value::Float(f)) => f.round() as i64,
            Some(esuyo_tsdb::Value::Numeric(d)) => {
                d.to_display_string()
                    .trim()
                    .parse::<f64>()
                    .expect("numeric scalar parses") as i64
            }
            other => panic!("expected Long from {sql:?}, got {other:?}"),
        },
        other => panic!("expected rows from {sql:?}, got {other:?}"),
    }
}

fn qty_sum(engine: &Engine) -> i64 {
    scalar_long(engine, "SELECT SUM(qty) FROM t")
}

fn wait_seal(root: &Path, table: &str, date: &str) {
    let d = esuyo_tsdb::Date::parse(date).expect("date");
    assert!(
        bg_seal::wait_for_seal(&root.join(date).join(table), d, Duration::from_secs(20)),
        "background seal for {table} {date} never settled"
    );
}

/// A DELETE whose settle wait began before seal B was scheduled
/// must not be extended by B (#348 mechanism).
#[test]
fn delete_settle_wait_is_a_snapshot_not_a_moving_target() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(open(&root));
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-10 10:00:00','AAA',1.0), \
             ('2026-12-10 10:00:01','BBB',2.0)",
        )
        .expect("day10");

    // Park seal A (day10, scheduled by the day11 rollover) before build.
    let part10 = root.join("2026.12.10").join("t");
    bg_seal::set_pause_for_root(1, Some(&part10));
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00','CCC',3.0)")
        .expect("day11");
    assert!(
        bg_seal::wait_pause(1, Duration::from_secs(10)),
        "seal A never parked"
    );

    // Start the DELETE: its settle snapshot now contains only A.
    let started = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel::<Result<u64, String>>();
    {
        let engine = Arc::clone(&engine);
        let started = Arc::clone(&started);
        std::thread::spawn(move || {
            started.store(true, Ordering::SeqCst);
            let out = match engine
                .execute("DELETE FROM t WHERE ts >= '2026-12-10' AND ts < '2026-12-11'")
            {
                Ok(QueryResult::Command { rows_affected, .. }) => Ok(rows_affected),
                Ok(_) => Err("unexpected DELETE result".to_string()),
                Err(e) => Err(e.to_string()),
            };
            let _ = tx.send(out);
        });
    }
    // Give the DELETE thread time to take its settle snapshot.
    // The assertions below are event-based (channel completion
    // while B is parked); this only orders the scheduling events.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !started.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    std::thread::sleep(Duration::from_millis(500));

    // Schedule seal B (day11, from the day12 rollover) while A is
    // still parked, and arm B's park at publish (point 3), scoped
    // to day11's partition so A is unaffected.
    engine
        .execute("INSERT INTO t VALUES ('2026-12-12 10:00:00','DDD',4.0)")
        .expect("day12");
    let part11 = root.join("2026.12.11").join("t");
    // Arm B's park BEFORE releasing A: arming only resets the
    // release flag (A stays parked), and A's park exit no longer
    // clobbers a different point's arm (bg_seal pause hook).
    bg_seal::set_pause_for_root(3, Some(&part11));
    bg_seal::release_pause();

    // B must park at publish; A settles meanwhile.
    let b_parked = bg_seal::wait_pause(3, Duration::from_secs(15));
    // The DELETE must complete while B is still parked. Release B
    // before asserting so a failure cannot wedge the worker.
    let done = rx.recv_timeout(Duration::from_secs(5));
    bg_seal::release_pause();
    assert!(b_parked, "seal B never parked at publish");
    // Completion while B is parked is the mechanism assertion.
    // The DELETE may lose the §12 race with A's publish and
    // return a retryable SchemaChanged; that still completes
    // without waiting for B. (Pre-fix code re-gathers B and
    // stays blocked here, so the recv above times out.)
    let first = done.expect("DELETE did not complete while seal B was parked (#348)");
    if let Ok(n) = first {
        assert_eq!(n, 2, "day10 rows deleted on first attempt");
    }

    wait_seal(&root, "t", "2026.12.11");
    // Retry loop for the §12 race, as a real client would.
    for _ in 0..20 {
        match engine.execute("DELETE FROM t WHERE ts >= '2026-12-10' AND ts < '2026-12-11'") {
            Ok(QueryResult::Command { rows_affected, .. }) => {
                assert!(rows_affected <= 2);
                break;
            }
            Ok(_) => panic!("unexpected DELETE result shape"),
            Err(_) => std::thread::sleep(Duration::from_millis(50)),
        }
    }
    assert_eq!(
        scalar_long(
            &engine,
            "SELECT COUNT(*) FROM t WHERE ts >= '2026-12-10' AND ts < '2026-12-11'"
        ),
        0,
        "day10 empty after DELETE retry"
    );
    assert_eq!(scalar_long(&engine, "SELECT COUNT(*) FROM t"), 2);
    assert_eq!(
        scalar_long(&engine, "SELECT COUNT(*) FROM t WHERE sym = 'CCC'")
            + scalar_long(&engine, "SELECT COUNT(*) FROM t WHERE sym = 'DDD'"),
        2
    );
}

/// UPDATE/DELETE interleavings over a large overlay stay exact,
/// including after a restart (standalone).
#[test]
fn update_delete_interleavings_exact_across_restart() {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    {
        let engine = open(&root);
        engine
            .execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .expect("create");
        let mut vals = String::new();
        for i in 1..=1000i64 {
            if !vals.is_empty() {
                vals.push(',');
            }
            vals.push_str(&format!(
                "({i},'2026-12-01T09:30:00','AAPL',{}.0,{i})",
                i % 10
            ));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {vals}"))
            .expect("seed");
        // Overlay: bulk-update the first 400 rows' px.
        engine
            .execute("UPDATE t SET px = 10.0 WHERE id >= 1 AND id <= 400")
            .expect("bulk update");
        // Single-row updates grow the overlay one successor at a time.
        for i in 401..=700i64 {
            engine
                .execute(&format!("UPDATE t SET px = px + 100.0 WHERE id = {i}"))
                .expect("single update");
        }
        // DELETE over the overlay: drop 701..=1000, plus one updated row.
        engine
            .execute("DELETE FROM t WHERE id >= 701")
            .expect("delete tail");
        engine
            .execute("DELETE FROM t WHERE id = 1")
            .expect("delete one");
        // Insert 50 fresh rows after the deletes.
        let mut vals = String::new();
        for i in 1001..=1050i64 {
            if !vals.is_empty() {
                vals.push(',');
            }
            vals.push_str(&format!("({i},'2026-12-01T10:00:00','MSFT',20.0,{i})"));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {vals}"))
            .expect("insert fresh");
        // One more overlay update on the fresh rows.
        engine
            .execute("UPDATE t SET qty = 0 WHERE id >= 1001")
            .expect("update fresh qty");
        // Expected live set: ids 2..=700 (699 rows) minus none, plus
        // 1001..=1050 (50) = 749 rows. Recompute the check sums:
        // qty for 2..=700 is id; for 1001..=1050 qty was zeroed.
        assert_eq!(scalar_long(&engine, "SELECT COUNT(*) FROM t"), 749);
        assert_eq!(qty_sum(&engine), (2 + 700) * 699 / 2);
        assert_eq!(
            scalar_long(&engine, "SELECT COUNT(*) FROM t WHERE px = 10.0"),
            399,
            "updated px survives delete of id=1"
        );
        assert_eq!(
            scalar_long(&engine, "SELECT COUNT(*) FROM t WHERE px >= 100.0"),
            300,
            "single-row overlay updates applied"
        );
    }
    // Restart: exact same answers from the reopened tree.
    let engine = open(&root);
    assert_eq!(scalar_long(&engine, "SELECT COUNT(*) FROM t"), 749);
    assert_eq!(qty_sum(&engine), (2 + 700) * 699 / 2);
    assert_eq!(
        scalar_long(&engine, "SELECT COUNT(*) FROM t WHERE px = 10.0"),
        399
    );
    assert_eq!(
        scalar_long(&engine, "SELECT COUNT(*) FROM t WHERE px >= 100.0"),
        300
    );
    assert_eq!(
        scalar_long(&engine, "SELECT COUNT(*) FROM t WHERE id = 1"),
        0
    );
    assert_eq!(
        scalar_long(&engine, "SELECT COUNT(*) FROM t WHERE qty = 0"),
        50
    );
}

/// Same interleavings on a replicated leader stay exact.
#[test]
fn update_delete_interleavings_exact_replicated() {
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{EngineOptions, ReplConfig, ReplState};
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let state = ReplState::new(
        root.clone(),
        ReplConfig {
            node_id: "leader".into(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::open_with_options(
        &root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open");
    engine
        .execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    let mut vals = String::new();
    for i in 1..=200i64 {
        if !vals.is_empty() {
            vals.push(',');
        }
        vals.push_str(&format!("({i},'2026-12-01T09:30:00','AAPL',1.0,{i})"));
    }
    engine
        .execute(&format!("INSERT INTO t VALUES {vals}"))
        .expect("seed");
    engine
        .execute("UPDATE t SET px = 5.0 WHERE id <= 100")
        .expect("update");
    engine
        .execute("DELETE FROM t WHERE id > 150")
        .expect("delete");
    engine
        .execute("UPDATE t SET px = 7.0 WHERE id = 50")
        .expect("update after delete");
    assert_eq!(scalar_long(&engine, "SELECT COUNT(*) FROM t"), 150);
    assert_eq!(
        scalar_long(&engine, "SELECT COUNT(*) FROM t WHERE px = 5.0"),
        99
    );
    assert_eq!(
        scalar_long(&engine, "SELECT COUNT(*) FROM t WHERE px = 7.0"),
        1
    );
    assert_eq!(qty_sum(&engine), (1 + 150) * 150 / 2);
}
