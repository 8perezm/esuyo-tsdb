//! advice-382b §0 race tests (A/B/C) against the round-15 candidate.
//!
//! Choreography: a winner DELETE/UPDATE is parked at its post-journal
//! pause hook (marker durable, guards dropped round-15-style, flips
//! not yet run, writer guards + seal_pub held). The loser then runs
//! on the pre-flip state. Each test asserts the outcome equals a
//! serial order; on the round-15 tree each must FAIL for the reason
//! advice-382b §0 describes. N=1 case per race (A, B-upsert,
//! B-insert, C).

#![cfg(feature = "server")]

use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use esuyo_tsdb::{
    arm_delete_pause_after_journal_for, arm_update_pause_after_journal_for,
    delete_pause_after_journal_reached, release_delete_pause_after_journal,
    release_update_pause_after_journal, update_pause_after_journal_reached, Engine, QueryResult,
};

static PAUSE_SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    PAUSE_SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

fn run(engine: &Engine, sql: &str) -> QueryResult {
    engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn affected(res: &QueryResult) -> u64 {
    match res {
        QueryResult::Command { rows_affected, .. } => *rows_affected,
        QueryResult::Rows(rs) => rs.rows().len() as u64,
    }
}

fn rows_text(engine: &Engine, sql: &str) -> Vec<String> {
    match run(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows().iter().map(|r| format!("{r:?}")).collect(),
        other => panic!("unexpected {other:?}"),
    }
}

fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    // 60 s (was 20 s): bench-host load spikes starve winner threads
    // past the old bound (see stall15_publication.rs note).
    let deadline = Instant::now() + Duration::from_secs(60);
    while !cond() {
        if Instant::now() >= deadline {
            release_delete_pause_after_journal();
            release_update_pause_after_journal();
            panic!("timed out waiting for {what}");
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn spawn_exec(
    engine: Arc<Engine>,
    sql: &'static str,
) -> mpsc::Receiver<Result<QueryResult, esuyo_tsdb::Error>> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(engine.execute(sql));
    });
    rx
}

fn seed_t(engine: &Engine) {
    run(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    run(
        engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 10), ('2026-12-11 10:01:00', 'B', 20)",
    );
    assert_eq!(rows_text(engine, "SELECT sym FROM t").len(), 2);
}

fn seed_keyed(engine: &Engine) {
    run(engine, "CREATE TABLE tk (id LONG PRIMARY KEY, v LONG)");
    run(engine, "INSERT INTO tk VALUES (1, 10), (2, 20)");
}

/// A: DELETE snapshots before a parked UPDATE's flips, passes its
/// DeletedPointer-only recheck, and deletes rows on stale values.
/// Serial outcomes: UPDATE→DELETE leaves both rows present-updated
/// (DELETE matches 0); DELETE→UPDATE leaves both absent with UPDATE
/// RETURNING seeing 0 rows. The bug combination (UPDATE RETURNING 2
/// AND DELETE affected 2 AND rows absent) is no serial order.
#[test]
fn race_a_delete_after_parked_update_serializable_382b() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed_t(&engine);

    arm_update_pause_after_journal_for("t");
    let winner_rx = spawn_exec(
        Arc::clone(&engine),
        "UPDATE t SET px = px + 1000 WHERE px < 50 RETURNING sym, px",
    );
    wait_until(
        "winner UPDATE post-journal pause",
        update_pause_after_journal_reached,
    );

    let loser_rx = spawn_exec(Arc::clone(&engine), "DELETE FROM t WHERE px < 50");
    // Give the loser every chance to stage/scan on stale values and
    // block on the winner's writer guard inside sync_live_partition.
    std::thread::sleep(Duration::from_secs(2));

    release_update_pause_after_journal();
    let upd = winner_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("winner UPDATE hung")
        .expect("winner UPDATE failed");
    let del = loser_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("loser DELETE hung")
        .expect("loser DELETE failed");
    let upd_rows = affected(&upd);
    let del_rows = affected(&del);
    let remaining = rows_text(&engine, "SELECT sym, px FROM t ORDER BY sym");
    eprintln!("RACEA upd_returning={upd_rows} del_affected={del_rows} remaining={remaining:?}");
    assert!(
        !(upd_rows == 2 && del_rows == 2 && remaining.is_empty()),
        "non-serializable: UPDATE saw+returned both rows AND DELETE \
         deleted both on stale values; upd={upd_rows} del={del_rows} \
         remaining={remaining:?}"
    );
    // Post-fix deterministic serial order: UPDATE first (WriterUpdate
    // held by the winner), DELETE then scans updated values → 0.
    assert_eq!(upd_rows, 2, "UPDATE RETURNING must see both rows");
    assert_eq!(del_rows, 0, "DELETE after UPDATE must match 0 rows");
    assert_eq!(remaining.len(), 2, "both rows present, updated");
}

/// B (upsert): keyed upsert issued while a keyed DELETE is parked
/// post-marker. Round-15: delete_guard is free, the upsert sees the
/// row live, its inner UPDATE passes the UpdatedPointer-only
/// recheck and is acked — then the DELETE flip lands and the
/// acknowledged upsert is lost.
#[test]
fn race_b_keyed_upsert_not_lost_after_parked_delete_382b() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed_keyed(&engine);

    arm_delete_pause_after_journal_for("tk");
    let winner_rx = spawn_exec(Arc::clone(&engine), "DELETE FROM tk WHERE id = 1");
    wait_until(
        "winner DELETE post-journal pause",
        delete_pause_after_journal_reached,
    );

    let upsert_rx = spawn_exec(
        Arc::clone(&engine),
        "INSERT INTO tk VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    );
    // Let the upsert run to completion if the tree allows it.
    let upsert_res = upsert_rx.recv_timeout(Duration::from_secs(3));
    let completed_early = upsert_res.is_ok();
    eprintln!("RACEB upsert_completed_while_parked={completed_early}");

    release_delete_pause_after_journal();
    let _del = winner_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("winner DELETE hung")
        .expect("winner DELETE failed");
    let upsert = match upsert_res {
        Ok(r) => r.expect("upsert failed"),
        Err(_) => upsert_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("upsert hung")
            .expect("upsert failed"),
    };
    let _ = affected(&upsert);
    let rows = rows_text(&engine, "SELECT id, v FROM tk ORDER BY id");
    eprintln!("RACEB final rows={rows:?}");
    assert!(
        rows.iter().any(|r| r.contains("1") && r.contains("99")),
        "acknowledged keyed upsert value 99 for id=1 must be present; rows={rows:?}"
    );
}

/// B (plain INSERT): while the keyed DELETE is parked post-marker,
/// a plain INSERT of the same key must not return a false 23505 —
/// the key is durably deleted (journal committed) even though the
/// flip/PK rebuild has not run yet.
#[test]
fn race_b_keyed_insert_no_false_23505_after_parked_delete_382b() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed_keyed(&engine);

    arm_delete_pause_after_journal_for("tk");
    let winner_rx = spawn_exec(Arc::clone(&engine), "DELETE FROM tk WHERE id = 1");
    wait_until(
        "winner DELETE post-journal pause",
        delete_pause_after_journal_reached,
    );

    let insert_rx = spawn_exec(Arc::clone(&engine), "INSERT INTO tk VALUES (1, 99)");
    let insert_res = insert_rx.recv_timeout(Duration::from_secs(3));
    let completed_early = insert_res.is_ok();
    eprintln!("RACEB2 insert_completed_while_parked={completed_early}");

    release_delete_pause_after_journal();
    let _del = winner_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("winner DELETE hung")
        .expect("winner DELETE failed");
    let insert = match insert_res {
        Ok(r) => r.expect("plain keyed INSERT must not fail with false 23505"),
        Err(_) => insert_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("insert hung")
            .expect("plain keyed INSERT must not fail with false 23505"),
    };
    let _ = affected(&insert);
    let rows = rows_text(&engine, "SELECT id, v FROM tk ORDER BY id");
    eprintln!("RACEB2 final rows={rows:?}");
    assert!(
        rows.iter().any(|r| r.contains("1") && r.contains("99")),
        "inserted row (1,99) must be present; rows={rows:?}"
    );
}

// Race C (explicit COMMIT overwritten by a parked autocommit
// DELETE's flip) lives in-crate (`tests_part2.rs`): the engine
// explicit-tx API is `pub(crate)`, unreachable from integration
// tests. See `race_c_explicit_commit_not_overwritten_382b` there.
