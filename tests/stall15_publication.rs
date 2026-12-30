//! #382 round 15 + advice-382b: standalone DELETE/UPDATE take their
//! delete/commit guards only in the commit closure (try-lock,
//! recheck, journal), and the dispatch WriterUpdate lock is held
//! for the whole statement (advice-382b §3 step 2 — round 15
//! released it at the marker, which races A/B/C in
//! `tests/stall15_races382b.rs` showed unsafe).
//!
//! The post-journal pause parks the winner after its marker fsync but
//! before any flip. While parked:
//! - a concurrent loser DELETE/UPDATE must NOT stage or complete
//!   (it waits on the winner's WriterUpdate lock at dispatch); after
//!   the winner publishes and releases it, the loser runs on a fresh
//!   snapshot and converges exactly (rewritten from the round-15
//!   loser-stages semantics per advice-382b);
//! - SELECT must observe the atomic pre-statement state;
//! - BACKUP TO on a standalone engine must refuse cleanly;
//! - SEAL / VACUUM / MOVE must be fenced until publication finishes,
//!   then converge to the exact post-statement rows (also after reopen).
//!
//! N: 2 dates x 2 rows per test unless stated; exact row sets compared.

#![cfg(feature = "server")]

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use esuyo_tsdb::{
    arm_delete_pause_after_journal_for, arm_update_pause_after_journal_for,
    delete_pause_after_journal_reached, release_delete_pause_after_journal,
    release_update_pause_after_journal, update_pause_after_journal_reached, Engine, EngineOptions,
    QueryResult,
};

// The post-journal pauses are process-global one-shots.
static PAUSE_SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    PAUSE_SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

const DATES: [&str; 2] = ["2026.12.11", "2026.12.12"];

fn run(engine: &Engine, sql: &str) -> QueryResult {
    engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn exact_rows(engine: &Engine) -> Vec<String> {
    match run(engine, "SELECT ts, sym, px FROM t ORDER BY ts, sym, px") {
        QueryResult::Rows(rs) => rs.to_text_rows().iter().map(|r| format!("{r:?}")).collect(),
        other => panic!("unexpected {other:?}"),
    }
}

fn seed(engine: &Engine) {
    run(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    // Newest date first: appending the older date afterwards keeps
    // the append-triggered auto-seal from scheduling a background
    // job the loser would settle-wait on (it would queue behind
    // the winner's seal-publish fence and never stage).
    run(
        engine,
        "INSERT INTO t VALUES \
         ('2026-12-12 10:00:00', 'A', 3), ('2026-12-12 10:01:00', 'B', 4)",
    );
    run(
        engine,
        "INSERT INTO t VALUES \
         ('2026-12-11 10:00:00', 'A', 1), ('2026-12-11 10:01:00', 'B', 2)",
    );
    assert_eq!(exact_rows(engine).len(), 4);
}

fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    // 60 s (was 15 s): bench-host load spikes (loadavg 25+) starve the
    // winner thread past 15 s occasionally — observed flake in
    // alter/drop tests while every assertion passed alone.
    let deadline = Instant::now() + Duration::from_secs(60);
    while !cond() {
        if Instant::now() >= deadline {
            // Unblock any parked winner so its fences do not
            // cascade into the next serial test.
            release_delete_pause_after_journal();
            release_update_pause_after_journal();
            panic!("timed out waiting for {what}");
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Distinct staging txids visible in the partition dirs (`prefix` is
/// ".del-" for DELETE bitmaps, ".upd-" for UPDATE patches).
fn staging_txids(root: &Path, suffix: &str) -> HashSet<String> {
    let mut out = HashSet::new();
    for date in DATES {
        let part = root.join(date).join("t");
        let Ok(entries) = std::fs::read_dir(&part) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if let Some(rest) = name.strip_suffix(suffix) {
                if let Some(txid) = rest
                    .strip_prefix(".del-")
                    .or_else(|| rest.strip_prefix(".upd-"))
                {
                    out.insert(txid.to_string());
                }
            }
        }
    }
    out
}

fn spawn_exec(
    engine: Arc<Engine>,
    sql: &'static str,
) -> (
    mpsc::Receiver<Result<QueryResult, esuyo_tsdb::Error>>,
    std::thread::JoinHandle<()>,
) {
    let (tx, rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        let _ = tx.send(engine.execute(sql));
    });
    (rx, handle)
}

#[test]
fn delete_loser_waits_at_dispatch_for_winner_publication_382b() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed(&engine);
    let before = exact_rows(&engine);

    arm_delete_pause_after_journal_for("t");
    let (winner_rx, winner) = spawn_exec(Arc::clone(&engine), "DELETE FROM t WHERE sym = 'A'");
    wait_until(
        "winner post-journal pause",
        delete_pause_after_journal_reached,
    );

    let (loser_rx, loser) = spawn_exec(Arc::clone(&engine), "DELETE FROM t WHERE sym = 'B'");
    // advice-382b §3 step 2: the winner holds the dispatch
    // WriterUpdate lock for the whole statement, so the loser waits
    // at dispatch and stages NOTHING while the winner is parked
    // pre-flip (round-15 semantics staged concurrently — races
    // A/B/C showed that unsafe; rewritten per advice-382b).
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        staging_txids(dir.path(), ".bm.tmp").len(),
        1,
        "loser staged a bitmap while the winner was parked (only the winner's txid may exist)"
    );
    assert!(
        loser_rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "loser DELETE completed while the winner was parked post-marker"
    );
    // SELECT sees the atomic pre-statement state.
    assert_eq!(
        exact_rows(&engine),
        before,
        "SELECT leaked a partial publication"
    );

    release_delete_pause_after_journal();
    let winner_res = winner_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("winner hung");
    winner.join().expect("winner thread");
    let loser_res = loser_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("loser hung");
    loser.join().expect("loser thread");
    assert_eq!(
        winner_res.expect("winner DELETE"),
        QueryResult::Command {
            tag: "DELETE".to_string(),
            rows_affected: 2
        }
    );
    assert_eq!(
        loser_res.expect("loser DELETE (runs on fresh snapshot after winner)"),
        QueryResult::Command {
            tag: "DELETE".to_string(),
            rows_affected: 2
        }
    );
    assert!(
        exact_rows(&engine).is_empty(),
        "union of both deletes must be exact"
    );
    drop(engine);
    let reopened = Engine::open(dir.path()).expect("reopen");
    assert!(exact_rows(&reopened).is_empty(), "reopen resurrected rows");
}

#[test]
fn update_loser_waits_at_dispatch_for_winner_publication_382b() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed(&engine);
    let before = exact_rows(&engine);

    arm_update_pause_after_journal_for("t");
    let (winner_rx, winner) = spawn_exec(
        Arc::clone(&engine),
        "UPDATE t SET px = px + 100 WHERE sym = 'A'",
    );
    wait_until(
        "winner post-journal pause",
        update_pause_after_journal_reached,
    );

    let (loser_rx, loser) = spawn_exec(
        Arc::clone(&engine),
        "UPDATE t SET px = px + 200 WHERE sym = 'B'",
    );
    // advice-382b §3 step 2 (DELETE twin): the loser waits at
    // dispatch on the winner's WriterUpdate lock — it stages
    // nothing and completes nothing while the winner is parked,
    // then runs on a fresh snapshot and converges exactly.
    assert!(
        loser_rx.recv_timeout(Duration::from_millis(500)).is_err(),
        "loser UPDATE completed while the winner was parked post-marker"
    );
    assert_eq!(
        exact_rows(&engine),
        before,
        "SELECT leaked a partial publication"
    );

    release_update_pause_after_journal();
    let winner_res = winner_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("winner hung");
    winner.join().expect("winner thread");
    let loser_res = loser_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("loser hung");
    loser.join().expect("loser thread");
    winner_res.expect("winner UPDATE");
    loser_res.expect("loser UPDATE (runs on fresh snapshot after winner)");
    let rows = exact_rows(&engine);
    assert_eq!(rows.len(), 4);
    assert!(
        rows.iter().any(|r| r.contains("101")),
        "A rows +100 missing: {rows:?}"
    );
    assert!(
        rows.iter().any(|r| r.contains("103")),
        "A rows +100 missing: {rows:?}"
    );
    assert!(
        rows.iter().any(|r| r.contains("202")),
        "B rows +200 missing: {rows:?}"
    );
    assert!(
        rows.iter().any(|r| r.contains("204")),
        "B rows +200 missing: {rows:?}"
    );
    drop(engine);
    let reopened = Engine::open(dir.path()).expect("reopen");
    assert_eq!(exact_rows(&reopened), rows, "reopen changed updated rows");
}

/// advice-382b §Tests-4 (TRUNCATE slice): TRUNCATE racing a parked
/// DELETE publication must end in a serial state (empty either way:
/// TRUNCATE-then-DELETE-on-empty or DELETE-then-TRUNCATE), with no
/// staged bitmap leftovers, exact after reopen.
#[test]
fn truncate_races_publication_converges_exact_382b() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed(&engine);

    arm_delete_pause_after_journal_for("t");
    let (winner_rx, winner) = spawn_exec(Arc::clone(&engine), "DELETE FROM t WHERE sym = 'A'");
    wait_until(
        "winner post-journal pause",
        delete_pause_after_journal_reached,
    );

    let (trunc_rx, trunc) = spawn_exec(Arc::clone(&engine), "TRUNCATE TABLE t");
    std::thread::sleep(Duration::from_millis(500));
    release_delete_pause_after_journal();
    let del = winner_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("winner hung");
    winner.join().expect("winner thread");
    let tru = trunc_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("truncate hung");
    trunc.join().expect("truncate thread");
    eprintln!("TRUNC382B del={del:?} trunc={tru:?}");
    // Fenced serial outcome (leader follow-up): TRUNCATE's publish
    // waits behind the parked DELETE's publication, so DELETE
    // commits first (client sees Ok, not a post-marker
    // SchemaChanged) and TRUNCATE then empties the rest.
    assert!(
        matches!(
            del,
            Ok(QueryResult::Command {
                rows_affected: 2,
                ..
            })
        ),
        "parked DELETE must commit Ok: {del:?}"
    );
    assert!(
        matches!(tru, Ok(QueryResult::Command { .. })),
        "TRUNCATE must succeed after the fence: {tru:?}"
    );
    let rows = exact_rows(&engine);
    eprintln!("TRUNC382B rows={rows:?}");
    assert!(
        rows.is_empty(),
        "DELETE-then-TRUNCATE must be empty: {rows:?}"
    );
    // No staged bitmap leftovers in partition dirs.
    let leftovers = staging_txids(dir.path(), ".bm.tmp");
    assert!(leftovers.is_empty(), "staged leftovers: {leftovers:?}");
    drop(engine);
    let reopened = Engine::open(dir.path()).expect("reopen");
    assert_eq!(exact_rows(&reopened), rows, "reopen changed rows");
}

/// Leader follow-up (fence item 2, ALTER twin): ALTER's publish
/// must wait behind a parked DELETE's publication (seal_publish
/// fence), then apply cleanly on the post-DELETE state — the
/// DELETE client sees Ok and no A row resurrects in the new schema.
#[test]
fn alter_races_publication_fenced_382b() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed(&engine);

    arm_delete_pause_after_journal_for("t");
    let (winner_rx, winner) = spawn_exec(Arc::clone(&engine), "DELETE FROM t WHERE sym = 'A'");
    wait_until(
        "winner post-journal pause",
        delete_pause_after_journal_reached,
    );

    let (alter_rx, alter) = spawn_exec(
        Arc::clone(&engine),
        "ALTER TABLE t ADD COLUMN qty LONG DEFAULT 7",
    );
    assert!(
        alter_rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "ALTER published while DELETE publication was parked post-marker"
    );
    release_delete_pause_after_journal();
    let del = winner_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("winner hung");
    winner.join().expect("winner thread");
    let alt = alter_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("alter hung");
    alter.join().expect("alter thread");
    assert!(
        matches!(
            del,
            Ok(QueryResult::Command {
                rows_affected: 2,
                ..
            })
        ),
        "parked DELETE must commit Ok: {del:?}"
    );
    assert!(alt.is_ok(), "fenced ALTER must succeed: {alt:?}");
    let rows = match run(&engine, "SELECT sym, px, qty FROM t ORDER BY ts") {
        QueryResult::Rows(rs) => rs
            .to_text_rows()
            .iter()
            .map(|r| format!("{r:?}"))
            .collect::<Vec<_>>(),
        other => panic!("unexpected {other:?}"),
    };
    eprintln!("ALTER382B rows={rows:?}");
    assert_eq!(rows.len(), 2, "only B rows survive: {rows:?}");
    assert!(
        rows.iter().all(|r| r.contains("\"B\"") && r.contains("7")),
        "B rows with ALTER default 7, no resurrected A: {rows:?}"
    );
    drop(engine);
    let reopened = Engine::open(dir.path()).expect("reopen");
    let rows2 = match run(&reopened, "SELECT sym, px, qty FROM t ORDER BY ts") {
        QueryResult::Rows(rs) => rs
            .to_text_rows()
            .iter()
            .map(|r| format!("{r:?}"))
            .collect::<Vec<_>>(),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(rows2, rows, "reopen changed rows");
}

/// Leader follow-up (fence item 2, DROP twin): DROP's publish must
/// wait behind a parked DELETE's publication, then remove the
/// table cleanly — the DELETE client sees Ok.
#[test]
fn drop_races_publication_fenced_382b() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed(&engine);

    arm_delete_pause_after_journal_for("t");
    let (winner_rx, winner) = spawn_exec(Arc::clone(&engine), "DELETE FROM t WHERE sym = 'A'");
    wait_until(
        "winner post-journal pause",
        delete_pause_after_journal_reached,
    );

    let (drop_rx, drop_thread) = spawn_exec(Arc::clone(&engine), "DROP TABLE t");
    assert!(
        drop_rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "DROP published while DELETE publication was parked post-marker"
    );
    release_delete_pause_after_journal();
    let del = winner_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("winner hung");
    winner.join().expect("winner thread");
    let drp = drop_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("drop hung");
    drop_thread.join().expect("drop thread");
    assert!(
        matches!(
            del,
            Ok(QueryResult::Command {
                rows_affected: 2,
                ..
            })
        ),
        "parked DELETE must commit Ok: {del:?}"
    );
    assert!(drp.is_ok(), "fenced DROP must succeed: {drp:?}");
    assert!(
        engine.execute("SELECT ts FROM t").is_err(),
        "table must be gone after DROP"
    );
    drop(engine);
    let reopened = Engine::open(dir.path()).expect("reopen");
    assert!(
        reopened.execute("SELECT ts FROM t").is_err(),
        "table must stay gone after reopen"
    );
}

/// Leader follow-up (fence item 2, UPDATE twin): TRUNCATE racing a
/// parked UPDATE publication — TRUNCATE waits at the fence, UPDATE
/// commits Ok, TRUNCATE then empties the table.
#[test]
fn truncate_races_parked_update_fenced_382b() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed(&engine);

    arm_update_pause_after_journal_for("t");
    let (winner_rx, winner) = spawn_exec(
        Arc::clone(&engine),
        "UPDATE t SET px = px + 100 WHERE sym = 'A'",
    );
    wait_until(
        "winner update post-journal pause",
        update_pause_after_journal_reached,
    );

    let (trunc_rx, trunc) = spawn_exec(Arc::clone(&engine), "TRUNCATE TABLE t");
    assert!(
        trunc_rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "TRUNCATE published while UPDATE publication was parked post-marker"
    );
    release_update_pause_after_journal();
    let upd = winner_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("winner hung");
    winner.join().expect("winner thread");
    let tru = trunc_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("truncate hung");
    trunc.join().expect("truncate thread");
    assert!(
        matches!(
            upd,
            Ok(QueryResult::Command {
                rows_affected: 2,
                ..
            })
        ),
        "parked UPDATE must commit Ok: {upd:?}"
    );
    assert!(
        matches!(tru, Ok(QueryResult::Command { .. })),
        "TRUNCATE must succeed after the fence: {tru:?}"
    );
    assert!(
        exact_rows(&engine).is_empty(),
        "UPDATE-then-TRUNCATE must be empty"
    );
    drop(engine);
    let reopened = Engine::open(dir.path()).expect("reopen");
    assert!(exact_rows(&reopened).is_empty(), "reopen must stay empty");
}

#[test]
fn backup_to_refuses_cleanly_during_publication_382() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let backup_parent = tempfile::tempdir().expect("backup tempdir");
    let dest = backup_parent.path().join("backup");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed(&engine);
    let before = exact_rows(&engine);

    arm_delete_pause_after_journal_for("t");
    let (winner_rx, winner) = spawn_exec(Arc::clone(&engine), "DELETE FROM t WHERE sym = 'A'");
    wait_until(
        "winner post-journal pause",
        delete_pause_after_journal_reached,
    );

    // Online backup is a replication-cut feature; on a standalone
    // engine it must refuse before creating/certifying anything,
    // even mid-publication, and must not disturb the live tree.
    let res = engine.execute(&format!("BACKUP TO '{}'", dest.display()));
    let err = res.expect_err("standalone BACKUP TO must refuse");
    assert!(
        err.to_string().contains("requires replication"),
        "refusal must name the missing replication cut: {err}"
    );
    assert!(!dest.exists(), "refused backup created a destination");
    assert_eq!(exact_rows(&engine), before);

    release_delete_pause_after_journal();
    winner_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("winner hung")
        .expect("winner DELETE");
    winner.join().expect("winner thread");
    assert_eq!(exact_rows(&engine).len(), 2);
}

#[test]
fn seal_and_vacuum_race_publication_converge_exact_382() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed(&engine);

    // SEAL racing the publication window: fenced until the flips and
    // the in-memory publish land, then converges (rebuild) or reports
    // a retryable fence error - never a resurrected row.
    arm_delete_pause_after_journal_for("t");
    let (winner_rx, winner) = spawn_exec(Arc::clone(&engine), "DELETE FROM t WHERE sym = 'A'");
    wait_until(
        "winner post-journal pause",
        delete_pause_after_journal_reached,
    );
    let (seal_rx, seal) = spawn_exec(Arc::clone(&engine), "SEAL TABLE t FOR DATE '2026-12-11'");
    assert!(
        seal_rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "SEAL completed while DELETE publication was parked post-marker"
    );
    release_delete_pause_after_journal();
    winner_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("winner hung")
        .expect("winner DELETE");
    winner.join().expect("winner thread");
    let seal_res = seal_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("seal hung");
    seal.join().expect("seal thread");
    println!("SEAL race outcome: {seal_res:?}");
    let rows = exact_rows(&engine);
    assert_eq!(
        rows.len(),
        2,
        "seal race must keep exactly the B rows: {rows:?}"
    );
    assert!(
        rows.iter().all(|r| r.contains("\"B\"")),
        "seal race resurrected A rows: {rows:?}"
    );
    drop(engine);
    let reopened = Engine::open(dir.path()).expect("reopen");
    assert_eq!(
        exact_rows(&reopened),
        rows,
        "reopen after seal race changed rows"
    );
}

/// VACUUM twin of the seal race, using the UPDATE publication window.
#[test]
fn vacuum_races_update_publication_converges_exact_382() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed(&engine);
    run(&engine, "DELETE FROM t WHERE sym = 'A'");
    assert_eq!(exact_rows(&engine).len(), 2);

    arm_update_pause_after_journal_for("t");
    let (winner_rx, winner) = spawn_exec(
        Arc::clone(&engine),
        "UPDATE t SET px = px + 10 WHERE sym = 'B'",
    );
    wait_until(
        "winner post-journal pause",
        update_pause_after_journal_reached,
    );
    let (vac_rx, vac) = spawn_exec(Arc::clone(&engine), "VACUUM TABLE t FOR DATE '2026-12-12'");
    assert!(
        vac_rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "VACUUM completed while UPDATE publication was parked post-marker"
    );
    release_update_pause_after_journal();
    winner_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("winner hung")
        .expect("winner UPDATE");
    winner.join().expect("winner thread");
    let vac_res = vac_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("vacuum hung");
    vac.join().expect("vacuum thread");
    println!("VACUUM race outcome: {vac_res:?}");
    let rows = exact_rows(&engine);
    assert_eq!(rows.len(), 2, "vacuum race rows: {rows:?}");
    assert!(
        rows.iter().any(|r| r.contains("12")),
        "updated px missing: {rows:?}"
    );
    assert!(
        rows.iter().any(|r| r.contains("14")),
        "updated px missing: {rows:?}"
    );
    drop(engine);
    let reopened = Engine::open(dir.path()).expect("reopen");
    assert_eq!(
        exact_rows(&reopened),
        rows,
        "reopen changed rows after vacuum race"
    );
}

#[test]
fn move_races_publication_converges_exact_382() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let hot = dir.path().join("hot");
    let warm = dir.path().join("warm");
    std::fs::create_dir_all(&warm).expect("warm root");
    let opts = EngineOptions {
        tiers: vec![("warm".to_string(), warm.clone())],
        ..Default::default()
    };
    let engine = Arc::new(Engine::open_with_options(&hot, opts).expect("open tiered"));
    seed(&engine);

    arm_delete_pause_after_journal_for("t");
    let (winner_rx, winner) = spawn_exec(Arc::clone(&engine), "DELETE FROM t WHERE sym = 'A'");
    wait_until(
        "winner post-journal pause",
        delete_pause_after_journal_reached,
    );
    let (move_rx, mv) = spawn_exec(
        Arc::clone(&engine),
        "MOVE PARTITION '2026-12-11' TO TIER warm",
    );
    assert!(
        move_rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "MOVE completed while DELETE publication was parked post-marker"
    );
    release_delete_pause_after_journal();
    winner_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("winner hung")
        .expect("winner DELETE");
    winner.join().expect("winner thread");
    let move_res = move_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("move hung");
    mv.join().expect("move thread");
    println!("MOVE race outcome: {move_res:?}");
    move_res.expect("MOVE must succeed after publication releases the tier fence");
    let rows = exact_rows(&engine);
    assert_eq!(rows.len(), 2, "move race rows: {rows:?}");
    assert!(
        rows.iter().all(|r| r.contains("\"B\"")),
        "move race resurrected A rows: {rows:?}"
    );
    drop(engine);
    let opts = EngineOptions {
        tiers: vec![("warm".to_string(), warm.clone())],
        ..Default::default()
    };
    let reopened = Engine::open_with_options(&hot, opts).expect("reopen tiered");
    assert_eq!(
        exact_rows(&reopened),
        rows,
        "reopen after move changed rows"
    );
}

/// A flip failure mid-publication surfaces as outcome-unknown, keeps
/// the journal, and roll-forward on reopen completes the delete.
#[cfg(unix)]
#[test]
fn partial_publication_flip_failure_rolls_forward_382() {
    use std::os::unix::fs::PermissionsExt;

    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed(&engine);

    arm_delete_pause_after_journal_for("t");
    let (winner_rx, winner) = spawn_exec(Arc::clone(&engine), "DELETE FROM t WHERE sym = 'A'");
    wait_until(
        "winner post-journal pause",
        delete_pause_after_journal_reached,
    );
    // Block one partition's pointer flip (its .deleted.tmp cannot be
    // created) while the other partition flips fine.
    let blocked = dir.path().join("2026.12.11").join("t");
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o555))
        .expect("block partition");
    release_delete_pause_after_journal();
    let res = winner_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("winner hung");
    winner.join().expect("winner thread");
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o755))
        .expect("restore partition");
    let err = res.expect_err("blocked flip must surface post-marker failure");
    assert!(
        err.to_string().contains("committed"),
        "post-marker flip failure must be outcome-unknown, got: {err}"
    );
    // Journal retained for roll-forward.
    let tx_dir = dir.path().join(".tx");
    let journals: Vec<PathBuf> = std::fs::read_dir(&tx_dir)
        .expect(".tx dir")
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("delete-"))
        })
        .collect();
    assert_eq!(
        journals.len(),
        1,
        "journal must survive for roll-forward: {journals:?}"
    );
    drop(engine);
    let reopened = Engine::open(dir.path()).expect("reopen");
    let rows = exact_rows(&reopened);
    assert_eq!(
        rows.len(),
        2,
        "roll-forward must complete both partitions: {rows:?}"
    );
    assert!(
        rows.iter().all(|r| r.contains("\"B\"")),
        "roll-forward resurrected A rows: {rows:?}"
    );
}
