//! Storage tiering (hot/warm/cold directory tiers): crash-safe
//! two-phase partition moves, node-local placement, policy mover,
//! introspection, backup/snapshot collapse, and replication
//! isolation. See <https://esuyo.com/tsdb/docs/run/storage-tiers/> (tiering) and `src/tiering.rs`.
//!
//! Fault-injection crash tests arm the thread-local tier fault
//! checkpoints around a `MOVE`, drop the engine (simulating kill -9:
//! no cleanup runs), reopen, and assert recovery rolls forward or
//! back to a readable state at every phase boundary.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::ops::{backup_data_dir, restore_backup};
use esuyo_tsdb::tiering::{today_date, MoveOptions, HOT_TIER};
use esuyo_tsdb::{
    append_pause_reached, arm_append_pause_for, release_append_pause, set_tier_fault,
    set_tier_free_space_override, Batch, ColumnData, ColumnDef, ColumnType, Database, Date, Engine,
    EngineOptions, QueryResult, TIER_FAULT_AFTER_BEGIN, TIER_FAULT_AFTER_COMMIT,
    TIER_FAULT_AFTER_COPY, TIER_FAULT_AFTER_DST_RENAME, TIER_FAULT_AFTER_SRC_DELETE,
    TIER_FAULT_AFTER_SWITCH, TIER_FAULT_MID_COPY, TIER_FAULT_MID_COPY_REAL,
    TIER_FAULT_PERSIST_LOCATIONS,
};

/// Serializes tests that arm process-global tier fault / free-space
/// injection statics (`set_tier_fault`, `set_tier_free_space_override`)
/// against each other and against `h1_move_waits_for_in_flight_append`:
/// the injection statics and the append-pause hook are process-wide,
/// so parallel tests in this binary could otherwise inject faults
/// into an unrelated test's MOVE mid-flight.
static TIER_GLOBAL_INJECT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn tier_global_inject_lock() -> std::sync::MutexGuard<'static, ()> {
    TIER_GLOBAL_INJECT_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner())
}

fn journal_files(hot: &Path) -> Vec<PathBuf> {
    fs::read_dir(hot)
        .map(|rd| {
            rd.flatten()
                .filter(|e| {
                    let n = e.file_name().to_string_lossy().into_owned();
                    n.starts_with(".tier-move-") && n.ends_with(".journal")
                })
                .map(|e| e.path())
                .collect()
        })
        .unwrap_or_default()
}

fn staging_entries(root: &Path) -> usize {
    fs::read_dir(root.join(".tier-staging"))
        .map(|rd| rd.flatten().count())
        .unwrap_or(0)
}

const CREATE: &str = "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)";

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

/// Seed `n` rows on `date` (`YYYY-MM-DD`) with qty markers starting at
/// `base`. Timestamp seconds spread within the hour.
fn seed(engine: &Engine, date: &str, start: usize, n: usize, base: i64) {
    const BATCH: usize = 200;
    let mut done = 0usize;
    while done < n {
        let take = BATCH.min(n - done);
        let mut values = String::new();
        for j in 0..take {
            let i = start + done + j;
            if !values.is_empty() {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('{date} 10:{:02}:{:02}', 'S{}', {:.2}, {})",
                (i / 60) % 60,
                i % 60,
                i % 37,
                100.0 + (i % 100) as f64 * 0.01,
                base + (done + j) as i64
            ));
        }
        ok(engine, &format!("INSERT INTO trades VALUES {values}"));
        done += take;
    }
}

fn tiered_engine(hot: &Path, tiers: &[(String, PathBuf)]) -> Engine {
    Engine::open_with_options(
        hot,
        EngineOptions {
            tiers: tiers.to_vec(),
            ..Default::default()
        },
    )
    .expect("open tiered engine")
}

fn tiers_map(engine: &Engine) -> Vec<(String, String)> {
    text_rows(engine, "SHOW TIERS")
        .into_iter()
        .map(|r| {
            (
                r[0].clone().expect("partition"),
                r[1].clone().expect("tier"),
            )
        })
        .collect()
}

fn tier_of_date(engine: &Engine, date: &str) -> String {
    // SHOW TIERS reports directory spelling (YYYY.MM.DD); accept either.
    let date = &date.replace('-', ".");
    let date: &str = date;
    tiers_map(engine)
        .into_iter()
        .find(|(d, _)| d == date)
        .map(|(_, t)| t)
        .unwrap_or_else(|| panic!("no SHOW TIERS row for {date}"))
}

/// `YYYY-MM-DD` literal for the date `days` before today (UTC).
fn days_ago_literal(days: i64) -> String {
    let d = esuyo_tsdb::tiering::date_minus_days(today_date(), days);
    d.to_string().replace('.', "-")
}

/// `YYYY.MM.DD` directory name for the date `days` before today.
fn days_ago_dir(days: i64) -> String {
    esuyo_tsdb::tiering::date_minus_days(today_date(), days).to_string()
}

// ---------------------------------------------------------------------------
// SQL surface: MOVE / SHOW TIERS / pg_tier_partitions, writes after move
// ---------------------------------------------------------------------------

#[test]
fn move_partition_sql_preserves_queries_and_writes() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 300, 0);
    seed(&engine, "2026-12-12", 300, 120, 1000);
    let before = rows_of(&engine);

    let res = ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    match res {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "MOVE");
            assert_eq!(rows_affected, 1);
        }
        other => panic!("expected MOVE command, got {other:?}"),
    }

    // Placement recorded + files physically relocated.
    assert_eq!(tier_of_date(&engine, "2026-12-11"), "warm");
    assert_eq!(tier_of_date(&engine, "2026-12-12"), "hot");
    assert!(warm.join("2026.12.11").is_dir(), "warm copy must exist");
    assert!(
        !hot.join("2026.12.11").is_dir(),
        "hot source must be deleted after the switch"
    );

    // Identical answers after the move; pg_tier_partitions agrees.
    assert_eq!(rows_of(&engine), before);
    // (The 1970.01.01 schema-stamp dir is also listed; filter it out.)
    let view: Vec<_> = text_rows(
        &engine,
        "SELECT partition, tier, bytes, rows FROM pg_tier_partitions \
         WHERE partition <> '1970.01.01' ORDER BY partition",
    );
    assert_eq!(view.len(), 2);
    assert_eq!(view[0][0].as_deref(), Some("2026.12.11"));
    assert_eq!(view[0][1].as_deref(), Some("warm"));
    assert_eq!(view[0][3].as_deref(), Some("300"));
    assert!(
        view[0][2]
            .as_deref()
            .expect("bytes")
            .parse::<i64>()
            .expect("bytes numeric")
            > 0
    );
    assert_eq!(view[1][1].as_deref(), Some("hot"));

    // Writes to the tiered partition land in the tier (INSERT/DELETE/UPDATE).
    seed(&engine, "2026-12-11", 500, 10, 5000);
    ok(&engine, "DELETE FROM trades WHERE qty = 5001");
    ok(&engine, "UPDATE trades SET px = 999.5 WHERE qty = 5002");
    let tail = text_rows(
        &engine,
        "SELECT qty, px FROM trades WHERE qty >= 5000 ORDER BY qty",
    );
    assert_eq!(tail.len(), 9, "10 inserted - 1 deleted: {tail:?}");
    assert_eq!(tail[1][0].as_deref(), Some("5002"));
    assert_eq!(tail[1][1].as_deref(), Some("999.5"));
    assert!(
        warm.join("2026.12.11").join("trades").is_dir(),
        "writes stay in the warm tree"
    );

    // Move back to hot; already-there move is a no-op.
    ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER hot");
    assert_eq!(tier_of_date(&engine, "2026-12-11"), "hot");
    assert!(hot.join("2026.12.11").is_dir());
    assert!(!warm.join("2026.12.11").exists());
    let res = ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER hot");
    match res {
        QueryResult::Command { rows_affected, .. } => assert_eq!(rows_affected, 0),
        other => panic!("expected no-op MOVE, got {other:?}"),
    }

    // Unknown tier is a loud error; an unknown (nonexistent) date is
    // a no-op success moving 0 partitions (#307: maintenance on a
    // date with no partition creates nothing), still validating the
    // tier name first.
    let err = engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER nope")
        .expect_err("unknown tier must fail");
    assert!(err.to_string().contains("nope"), "{err}");
    let res = ok(&engine, "MOVE PARTITION '1999-01-01' TO TIER warm");
    match res {
        QueryResult::Command { rows_affected, .. } => assert_eq!(rows_affected, 0),
        other => panic!("expected no-op MOVE for nonexistent date, got {other:?}"),
    }
    assert!(!warm.join("1999.01.01").exists());
    assert_eq!(count_of(&engine), 420 + 9);
}

#[test]
fn move_partitions_older_than_with_table_filter() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
    ok(&engine, CREATE);
    ok(&engine, "CREATE TABLE other (ts TIMESTAMP, v LONG)");
    let d_old = days_ago_literal(10);
    let d_mid = days_ago_literal(3);
    let d_today = days_ago_literal(0);
    seed(&engine, &d_old, 0, 20, 0);
    seed(&engine, &d_mid, 100, 20, 100);
    seed(&engine, &d_today, 200, 20, 200);
    ok(
        &engine,
        &format!("INSERT INTO other VALUES ('{d_mid} 09:00:00', 7)"),
    );

    // TABLE filter: only the date containing `other` moves (whole date,
    // trades included — placement is per-date, not per-table).
    let res = ok(
        &engine,
        "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER warm TABLE other",
    );
    match res {
        QueryResult::Command { rows_affected, .. } => assert_eq!(rows_affected, 1),
        other => panic!("expected MOVE, got {other:?}"),
    }
    assert_eq!(tier_of_date(&engine, &days_ago_dir(3)), "warm");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(10)), "hot");

    // Unfiltered: everything strictly older than today moves; today stays.
    ok(
        &engine,
        "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER warm",
    );
    assert_eq!(tier_of_date(&engine, &days_ago_dir(10)), "warm");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(0)), "hot");
    assert_eq!(count_of(&engine), 60);
    assert_eq!(
        text_rows(&engine, "SELECT v FROM other")[0][0].as_deref(),
        Some("7")
    );
}

// ---------------------------------------------------------------------------
// Randomised differential: tiered engine vs all-hot engine, same workload
// ---------------------------------------------------------------------------

struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 11
    }
}

#[test]
fn randomised_differential_tiered_vs_hot() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot_only = Engine::open(tmp.path().join("plain")).expect("open plain");
    let tiered = tiered_engine(
        &tmp.path().join("tiered-hot"),
        &[("warm".to_string(), tmp.path().join("tiered-warm"))],
    );
    // CLUSTER BY so the final SEAL (below) is legal on both engines.
    const CREATE_CLUSTERED: &str =
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)";
    ok(&hot_only, CREATE_CLUSTERED);
    ok(&tiered, CREATE_CLUSTERED);

    let dates = ["2026-12-10", "2026-12-11", "2026-12-12"];
    let mut rng = Lcg(0xC0FFEE);
    let mut next_qty: i64 = 0;
    for step in 0..60 {
        match rng.next() % 5 {
            0 | 1 => {
                // INSERT batch into a random date.
                let date = dates[(rng.next() as usize) % dates.len()];
                let n = 1 + (rng.next() % 40) as usize;
                let base = next_qty;
                next_qty += n as i64;
                for e in [&hot_only, &tiered] {
                    seed(e, date, step * 7, n, base);
                }
            }
            2 => {
                // DELETE a qty range.
                if next_qty > 10 {
                    let lo = (rng.next() as i64) % next_qty;
                    let sql = format!("DELETE FROM trades WHERE qty >= {lo} AND qty < {}", lo + 17);
                    ok(&hot_only, &sql);
                    ok(&tiered, &sql);
                }
            }
            3 => {
                // UPDATE one marker if present.
                if next_qty > 0 {
                    let q = (rng.next() as i64) % next_qty;
                    let sql = format!("UPDATE trades SET px = px + 1.0 WHERE qty = {q}");
                    ok(&hot_only, &sql);
                    ok(&tiered, &sql);
                }
            }
            _ => {
                // Tiered engine only: move a random date warm/hot
                // (dates with no rows yet have nothing to move).
                let dir = dates[(rng.next() as usize) % dates.len()].replace('-', ".");
                let target = if rng.next().is_multiple_of(2) {
                    "warm"
                } else {
                    "hot"
                };
                if tiers_map(&tiered).iter().any(|(d, _)| d == &dir) {
                    ok(&tiered, &format!("MOVE PARTITION '{dir}' TO TIER {target}"));
                }
            }
        }
        assert_eq!(
            rows_of(&tiered),
            rows_of(&hot_only),
            "diverged after step {step}"
        );
    }
    // Seal + query the sealed tiered partition identically.
    ok(&hot_only, "SEAL TABLE trades");
    ok(&tiered, "SEAL TABLE trades");
    assert_eq!(rows_of(&tiered), rows_of(&hot_only));
}

// ---------------------------------------------------------------------------
// Crash recovery at every move phase (fault checkpoints)
// ---------------------------------------------------------------------------

fn crash_case(fault: &'static str, expect_tier: &str) {
    let _inject = tier_global_inject_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let tiers = [("warm".to_string(), warm.clone())];
    let before: Vec<Vec<Option<String>>>;
    {
        let engine = tiered_engine(&hot, &tiers);
        ok(&engine, CREATE);
        seed(&engine, "2026-12-11", 0, 150, 0);
        before = rows_of(&engine);
        set_tier_fault(Some(fault));
        let err = engine
            .execute("MOVE PARTITION '2026-12-11' TO TIER warm")
            .expect_err("armed fault must fail the move");
        set_tier_fault(None);
        assert!(
            err.to_string().contains("injected"),
            "fault {fault}: unexpected error: {err}"
        );
        // Engine dropped here WITHOUT cleanup == kill -9 mid-move state.
    }
    // Reopen: recovery must settle the journal (roll back before the
    // COMMIT point, roll forward after it). Dropping the first engine
    // does not synchronously release the data-dir writer lock
    // (background holders keep the guard alive; see
    // `wait_data_dir_unlocked`): an immediate reopen can come up
    // READ-ONLY under load, and a read-only open skips recovery, so
    // the journal would still be there. Wait for the lock to be free
    // first, like every other reopen in this file (issues #346/#268).
    wait_data_dir_unlocked(&hot);
    let engine = tiered_engine(&hot, &tiers);
    assert!(
        !engine.is_read_only(),
        "fault {fault}: reopened engine must hold the writer lock \
         (see wait_data_dir_unlocked above)"
    );
    assert_eq!(rows_of(&engine), before, "fault {fault}: rows changed");
    assert_eq!(
        tier_of_date(&engine, "2026.12.11"),
        expect_tier,
        "fault {fault}: wrong settled tier"
    );
    assert!(
        journal_files(&hot).is_empty(),
        "fault {fault}: journal must be settled by recovery"
    );
    assert_eq!(
        staging_entries(&warm),
        0,
        "fault {fault}: no stray staging after recovery"
    );
    assert_eq!(
        hot.join("2026.12.11").is_dir(),
        expect_tier == "hot",
        "fault {fault}: exactly one live copy (hot)"
    );
    assert_eq!(
        warm.join("2026.12.11").is_dir(),
        expect_tier == "warm",
        "fault {fault}: exactly one live copy (warm)"
    );
    // And the engine keeps working from whichever side we settled on.
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'Z', 1.0, 424242)",
    );
    assert_eq!(count_of(&engine), 151);
    let other = if expect_tier == "warm" { "hot" } else { "warm" };
    ok(
        &engine,
        &format!("MOVE PARTITION '2026-12-11' TO TIER {other}"),
    );
    assert_eq!(tier_of_date(&engine, "2026.12.11"), other);
    assert_eq!(count_of(&engine), 151);
}

#[test]
fn crash_recovery_at_every_move_phase() {
    // Before the COMMIT journal: roll back to hot, source untouched.
    // (`crash_case` itself takes TIER_GLOBAL_INJECT_LOCK per case.)
    crash_case(TIER_FAULT_AFTER_BEGIN, "hot");
    crash_case(TIER_FAULT_MID_COPY, "hot");
    crash_case(TIER_FAULT_AFTER_COPY, "hot");
    crash_case(TIER_FAULT_AFTER_DST_RENAME, "hot");
    // At/after the COMMIT point: roll forward to warm.
    crash_case(TIER_FAULT_AFTER_COMMIT, "warm");
    crash_case(TIER_FAULT_AFTER_SWITCH, "warm");
    crash_case(TIER_FAULT_AFTER_SRC_DELETE, "warm");
}

#[test]
fn recover_moves_removes_stale_atomic_temp_files() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    {
        let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
        ok(&engine, CREATE);
        seed(&engine, "2026-12-11", 0, 30, 0);
    }
    // A kill between the temp write and rename in `atomic_write_file`
    // leaves `.tmp-tier` siblings for journal/placement files.
    let strays = [
        ".tier-move-2026.12.11-1-2-3.tmp-tier",
        ".tier-locations.tmp-tier",
        ".tiers.tmp-tier",
        ".tier-policy.tmp-tier",
    ];
    for name in strays {
        fs::write(hot.join(name), b"partial").expect("write stray temp");
    }
    // The first engine was dropped above; an immediate reopen can
    // come up read-only under load (background holders keep the
    // writer lock alive a moment longer), and a read-only open
    // skips the startup sweep. Wait for the lock, like every other
    // reopen in this file (issues #340/#268).
    wait_data_dir_unlocked(&hot);
    let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
    assert!(
        !engine.is_read_only(),
        "reopened engine must hold the writer lock \
         (see wait_data_dir_unlocked above)"
    );
    for name in strays {
        assert!(
            !hot.join(name).exists(),
            "startup recovery must sweep stale temp {name}"
        );
    }
    assert_eq!(count_of(&engine), 30);
    // The live placement/journal state is untouched.
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "hot");
    assert!(journal_files(&hot).is_empty());
    ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
}

// ---------------------------------------------------------------------------
// Missing tier root / full target disk
// ---------------------------------------------------------------------------

#[test]
fn missing_tier_root_refuses_reopen() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    {
        let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
        ok(&engine, CREATE);
        seed(&engine, "2026-12-11", 0, 25, 0);
        ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    }
    // The recorded warm root vanishes (unmounted volume): a plain
    // reopen must REFUSE, never silently hide the partition.
    let gone = tmp.path().join("warm-gone");
    fs::rename(&warm, &gone).expect("hide warm root");
    let err = match Engine::open(&hot) {
        Ok(_) => panic!("missing recorded tier must refuse open"),
        Err(e) => e,
    };
    let msg = err.to_string().to_lowercase();
    assert!(msg.contains("tier") && msg.contains("warm"), "{err}");

    fs::rename(&gone, &warm).expect("restore warm root");
    let engine = Engine::open(&hot).expect("open after restore");
    assert_eq!(count_of(&engine), 25);
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
}

#[test]
fn full_target_disk_refused_before_journal() {
    let _inject = tier_global_inject_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 40, 0);

    set_tier_free_space_override(Some(1));
    let err = engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER warm")
        .expect_err("full target disk must refuse the move");
    set_tier_free_space_override(None);
    assert!(err.to_string().contains("free"), "{err}");
    assert!(
        journal_files(&hot).is_empty(),
        "free-space refusal happens before any journal"
    );
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "hot");
    assert_eq!(count_of(&engine), 40);

    // With space available again the same move succeeds.
    ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
}

// ---------------------------------------------------------------------------
// Concurrency: inserts + queries during a rate-limited move
// ---------------------------------------------------------------------------

#[test]
fn concurrent_inserts_and_queries_during_move() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = Arc::new(
        Engine::open_with_options(
            &hot,
            EngineOptions {
                tiers: vec![("warm".to_string(), warm.clone())],
                // Slow the copy so the move overlaps the insert stream.
                tier_move_rate_bytes_per_sec: 40_000,
                ..Default::default()
            },
        )
        .expect("open"),
    );
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 4000, 0);
    seed(&engine, "2026-12-12", 4000, 200, 100_000);
    let seed_count = count_of(&engine);
    assert_eq!(seed_count, 4200);

    let mover_done = Arc::new(AtomicBool::new(false));
    let mover = {
        let engine = Arc::clone(&engine);
        let done = Arc::clone(&mover_done);
        std::thread::spawn(move || {
            let r = engine.execute("MOVE PARTITION '2026-12-11' TO TIER warm");
            done.store(true, Ordering::SeqCst);
            r
        })
    };

    let inserted = AtomicUsize::new(0);
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut q = 200_000i64;
    while !mover_done.load(Ordering::SeqCst) {
        assert!(Instant::now() < deadline, "move never finished");
        // Reads keep answering (and stay consistent) throughout.
        let c = count_of(&engine);
        assert!(
            c >= seed_count && c <= seed_count + inserted.load(Ordering::SeqCst) as i64,
            "count {c} outside [seed, seed+inserted]"
        );
        // Inserts keep priority: fenced briefly, never lost, never error.
        ok(
            &engine,
            &format!(
                "INSERT INTO trades VALUES ('2026-12-11 12:{:02}:{:02}', 'LIVE', 3.5, {q})",
                (q % 3600) / 60,
                q % 60
            ),
        );
        q += 1;
        inserted.fetch_add(1, Ordering::SeqCst);
    }
    let move_result = mover.join().expect("mover thread");
    move_result.expect("move must succeed under load");
    assert!(
        inserted.load(Ordering::SeqCst) > 0,
        "insert stream must have run while the move was in flight"
    );
    assert_eq!(
        count_of(&engine),
        seed_count + inserted.load(Ordering::SeqCst) as i64,
        "every concurrent insert must land exactly once"
    );
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
    assert_eq!(tier_of_date(&engine, "2026.12.12"), "hot");
}

#[test]
fn r1_concurrent_updates_and_moves_tolerate_transient_write_files() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = Arc::new(
        Engine::open_with_options(
            &hot,
            EngineOptions {
                tiers: vec![("warm".to_string(), warm.clone())],
                tier_move_rate_bytes_per_sec: 40_000,
                ..Default::default()
            },
        )
        .expect("open"),
    );
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 1200, 0);
    let stop = Arc::new(AtomicBool::new(false));
    let writer_err = Arc::new(std::sync::Mutex::new(None::<String>));
    let writer = {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        let writer_err = Arc::clone(&writer_err);
        std::thread::spawn(move || {
            let mut i = 0i64;
            while !stop.load(Ordering::SeqCst) {
                let q = i % 1200;
                // Every standalone UPDATE stages `.upd-<txid>.bin.tmp`
                // and `.updated.tmp` before rename while MOVE's prefix
                // copy may be walking the same directory.
                let sql = format!("UPDATE trades SET px = px + 1.0 WHERE qty = {q}");
                if let Err(e) = engine.execute(&sql) {
                    let mut slot = writer_err.lock().unwrap_or_else(|p| p.into_inner());
                    if slot.is_none() {
                        *slot = Some(format!("update qty={q}: {e}"));
                    }
                    break;
                }
                i += 1;
            }
        })
    };
    for i in 0..4usize {
        let target = if i % 2 == 0 { "warm" } else { "hot" };
        let sql = format!("MOVE PARTITION '2026-12-11' TO TIER {target}");
        let res = engine.execute(&sql);
        assert!(res.is_ok(), "move {i} to {target} failed: {:?}", res.err());
    }
    stop.store(true, Ordering::SeqCst);
    writer.join().expect("writer thread");
    let err = writer_err.lock().unwrap_or_else(|p| p.into_inner()).clone();
    assert!(
        err.is_none(),
        "concurrent UPDATE errored during MOVE: {err:?}"
    );
    assert_eq!(count_of(&engine), 1200);
    assert_eq!(tier_of_date(&engine, "2026-12-11"), "hot");
    assert!(
        !warm.join("2026.12.11").exists(),
        "source copy must be deleted after the final move back to hot"
    );
}

// ---------------------------------------------------------------------------
// Reader pin: source delete defers until pins drain (Database level)
// ---------------------------------------------------------------------------

#[test]
fn reader_pin_defers_source_delete() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let db =
        Database::open_with_tiers(&hot, &[("warm".to_string(), warm.clone())]).expect("open db");
    let mut table = db
        .create_table(
            "trades",
            vec![
                ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                ColumnDef::new("px", ColumnType::Float).unwrap(),
                ColumnDef::new("qty", ColumnType::Long).unwrap(),
            ],
        )
        .expect("create table");
    let date = Date::new(2026, 12, 11).unwrap();
    let base_ns = 1_767_225_600_000_000_000i64; // 2026-01-01T00:00:00Z
    table
        .append(
            date,
            Batch::new(vec![
                ColumnData::Timestamp(vec![
                    base_ns + 86_400_000_000_000 * 344,
                    base_ns + 86_400_000_000_000 * 344 + 1_000_000_000,
                ]),
                ColumnData::symbol_strs(&["AAPL", "MSFT"]),
                ColumnData::Float(vec![191.5, 402.25]),
                ColumnData::Long(vec![10, 20]),
            ]),
        )
        .expect("append");
    table.flush().expect("flush");

    // Hold a reader pin on the hot copy, then move with a short pin wait.
    let registry = db.tiers().clone();
    let pin = registry.pin_current(date);
    assert_eq!(pin.tier(), Some(HOT_TIER));
    let outcome = db
        .move_partition(
            date,
            "warm",
            MoveOptions {
                rate_bytes_per_sec: 0,
                pin_wait: Duration::from_millis(300),
                finalize_check: None,
            },
        )
        .expect("move with pinned source");
    assert!(!outcome.already_there);
    assert!(
        outcome.source_pending_delete,
        "pinned source deletion must defer: {outcome:?}"
    );
    assert!(warm.join("2026.12.11").is_dir(), "target copy complete");
    assert!(
        hot.join("2026.12.11").is_dir(),
        "pinned source copy must survive until pins drain"
    );
    // The partition reads from the new location throughout.
    assert_eq!(
        table
            .partition(date)
            .expect("partition")
            .row_count()
            .unwrap(),
        2
    );

    // Cleanup before the pin drops is a no-op. Dropping the last pin
    // completes the deferred delete itself (journal + source), so a
    // later cleanup finds nothing left to do.
    assert!(!registry.cleanup_pending_source(date).unwrap());
    assert!(hot.join("2026.12.11").is_dir());
    drop(pin);
    assert!(
        !hot.join("2026.12.11").exists(),
        "last-pin drop must complete the pending source delete"
    );
    assert!(!registry.cleanup_pending_source(date).unwrap());
    assert_eq!(
        table
            .partition(date)
            .expect("partition")
            .row_count()
            .unwrap(),
        2
    );
}

// ---------------------------------------------------------------------------
// Policy: SET TIER POLICY + sweep + persistence across reopen
// ---------------------------------------------------------------------------

#[test]
fn tier_policy_moves_by_age_and_persists() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let cold = tmp.path().join("cold");
    let tiers = vec![
        ("warm".to_string(), warm.clone()),
        ("cold".to_string(), cold.clone()),
    ];
    let engine = tiered_engine(&hot, &tiers);
    ok(&engine, CREATE);
    // Ages are computed against today at runtime: 800d -> cold,
    // 100d -> warm, 2d -> stays hot.
    seed(&engine, &days_ago_literal(800), 0, 15, 0);
    seed(&engine, &days_ago_literal(100), 100, 15, 1000);
    seed(&engine, &days_ago_literal(2), 200, 15, 2000);

    ok(
        &engine,
        "SET TIER POLICY warm AFTER '30 days', cold AFTER '365 days'",
    );
    let registry = engine.tier_registry().expect("disk engine registry");
    assert_eq!(
        registry.policy(),
        vec![("warm".to_string(), 30), ("cold".to_string(), 365)]
    );
    let moved = registry
        .run_policy_pass(today_date(), 0)
        .expect("policy pass");
    // The 1970.01.01 schema-stamp sentinel is never listed/policy-moved.
    assert_eq!(moved, 2, "policy moves only the two aged seeded dates");
    assert!(
        !tiers_map(&engine).iter().any(|(d, _)| d == "1970.01.01"),
        "schema-stamp sentinel must not be listed"
    );
    assert_eq!(tier_of_date(&engine, &days_ago_dir(800)), "cold");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(100)), "warm");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(2)), "hot");
    assert_eq!(count_of(&engine), 45);
    drop(engine);

    // Config + policy + placements persist in <hot>/.tiers etc.: a
    // plain reopen (no tier flags) reloads everything.
    let engine = Engine::open(&hot).expect("plain reopen reloads persisted tiers");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(800)), "cold");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(100)), "warm");
    let registry = engine.tier_registry().expect("registry");
    assert_eq!(registry.policy().len(), 2);
    // A second sweep is a no-op (already at coldest applicable tier).
    assert_eq!(registry.run_policy_pass(today_date(), 0).unwrap(), 0);
    assert_eq!(count_of(&engine), 45);
}

// ---------------------------------------------------------------------------
// Backup/restore collapses tiers onto the hot layout
// ---------------------------------------------------------------------------

fn wait_data_dir_unlocked(dir: &Path) {
    // Generous bound: under full-suite load a descheduled background
    // holder can keep the previous engine's lock alive for a while;
    // this is a condition wait, not a timing assumption (#346/#340).
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match Database::lock_data_dir(dir) {
            Ok(guard) => {
                drop(guard);
                return;
            }
            Err(_) => {
                assert!(Instant::now() < deadline, "data dir stayed locked");
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

#[test]
fn backup_restore_collapses_tiers_to_hot() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    {
        let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
        ok(&engine, CREATE);
        seed(&engine, "2026-12-11", 0, 60, 0);
        seed(&engine, "2026-12-12", 100, 30, 1000);
        ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    }
    wait_data_dir_unlocked(&hot);

    let backup = tmp.path().join("backup");
    backup_data_dir(&hot, &backup).expect("backup tiered tree");
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore backup");

    // Collapsed layout: the tiered date lands under the hot root and
    // no node-local tier state travels.
    assert!(restored.join("2026.12.11").join("trades").is_dir());
    assert!(!restored.join(".tiers").exists());
    assert!(!restored.join(".tier-locations").exists());
    assert!(!restored.join(".tier-policy").exists());
    let engine = Engine::open(&restored).expect("open restored");
    assert_eq!(count_of(&engine), 90);
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "hot");
    assert_eq!(tier_of_date(&engine, "2026.12.12"), "hot");
}

#[test]
fn backup_with_missing_tier_root_refused() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    {
        let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
        ok(&engine, CREATE);
        seed(&engine, "2026-12-11", 0, 20, 0);
        ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    }
    wait_data_dir_unlocked(&hot);
    fs::remove_dir_all(&warm).expect("remove warm root");
    let backup = tmp.path().join("backup");
    let err = backup_data_dir(&hot, &backup).expect_err("backup must refuse a missing tier");
    assert!(
        err.to_string().to_lowercase().contains("tier"),
        "unexpected refusal: {err}"
    );
    assert!(!backup.exists(), "no partial backup may be left behind");
}

// ---------------------------------------------------------------------------
// Replication: moves are node-local (never logged); snapshot install
// collapses a tiered leader onto the follower's own layout
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
fn repl_engine_tiered(
    root: &Path,
    mode: esuyo_tsdb::ReplMode,
    role: esuyo_tsdb::Role,
    node: &str,
    tiers: Vec<(String, PathBuf)>,
) -> (Arc<Engine>, Arc<esuyo_tsdb::ReplState>) {
    repl_engine_tiered_with_rate(root, mode, role, node, tiers, 0)
}

#[cfg(feature = "server")]
fn repl_engine_tiered_with_rate(
    root: &Path,
    mode: esuyo_tsdb::ReplMode,
    role: esuyo_tsdb::Role,
    node: &str,
    tiers: Vec<(String, PathBuf)>,
    rate_bytes_per_sec: u64,
) -> (Arc<Engine>, Arc<esuyo_tsdb::ReplState>) {
    let cfg = esuyo_tsdb::ReplConfig {
        mode,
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
            tier_move_rate_bytes_per_sec: rate_bytes_per_sec,
            ..Default::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
}

#[cfg(feature = "server")]
#[test]
fn moves_not_logged_and_snapshot_collapses_to_follower_layout() {
    use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
    use esuyo_tsdb::{ReplMode, Role};

    let tmp = tempfile::tempdir().expect("tempdir");
    let leader_hot = tmp.path().join("leader");
    let leader_warm = tmp.path().join("leader-warm");
    let follower_hot = tmp.path().join("follower");
    let follower_warm = tmp.path().join("follower-warm");

    let (leader, lstate) = repl_engine_tiered(
        &leader_hot,
        ReplMode::Manual,
        Role::Leader,
        "leader",
        vec![("warm".to_string(), leader_warm.clone())],
    );
    let (follower, fstate) = repl_engine_tiered(
        &follower_hot,
        ReplMode::Manual,
        Role::Replica,
        "follower",
        vec![("warm".to_string(), follower_warm.clone())],
    );

    ok(&leader, CREATE);
    seed(&leader, "2026-12-11", 0, 80, 0);
    let seq_before = lstate.applied_seq();
    ok(&leader, "MOVE PARTITION '2026-12-11' TO TIER warm");
    assert_eq!(
        lstate.applied_seq(),
        seq_before,
        "tier moves are node-local and must never enter the WAL"
    );
    assert_eq!(tier_of_date(&leader, "2026.12.11"), "warm");
    // Writes after the move still replicate (they hit the tiered path).
    seed(&leader, "2026-12-11", 100, 5, 5000);

    let snap_dir = tmp.path().join("snap");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot");
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false).expect("install");

    // Follower converges to the leader's logical contents on ITS hot
    // root (placement state never travels in a snapshot).
    assert_eq!(rows_of(&follower), rows_of(&leader));
    assert!(follower_hot.join("2026.12.11").is_dir());
    assert!(!follower_warm.join("2026.12.11").exists());
    assert_eq!(tier_of_date(&follower, "2026.12.11"), "hot");
    // Each replica keeps its own layout: the follower may tier the
    // same date into its own warm root without touching the leader.
    ok(&follower, "MOVE PARTITION '2026-12-11' TO TIER warm");
    assert_eq!(tier_of_date(&follower, "2026.12.11"), "warm");
    assert!(follower_warm.join("2026.12.11").is_dir());
    assert_eq!(rows_of(&follower), rows_of(&leader));
    assert_eq!(
        tier_of_date(&leader, "2026.12.11"),
        "warm",
        "leader placement is independent of the follower's"
    );
}

#[cfg(feature = "server")]
#[test]
fn auto_seal_skips_schema_stamp_sentinel_on_replicated_insert() {
    use esuyo_tsdb::{RecordKind, ReplMode, Role};

    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("leader");
    let warm = tmp.path().join("leader-warm");
    let (leader, lstate) = repl_engine_tiered(
        &hot,
        ReplMode::Manual,
        Role::Leader,
        "leader-sentinel",
        vec![("warm".to_string(), warm)],
    );
    ok(
        &leader,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    seed(&leader, "2026-12-11", 0, 4, 0);

    // The first INSERT into the only data date triggers a leader
    // auto-seal round. The internal schema-stamp sentinel partition
    // (`1970.01.01`) is not user data and must never be auto-sealed /
    // logged as a `SealPartition` record: a spurious older-date seal
    // races the real seal jobs (and burns the single fault-injection
    // pause in repl_apply's queued-seal checkpoint test).
    let wal = lstate.wal().expect("wal");
    let last = wal.last_seq();
    let mut seals = Vec::new();
    for seq in 1..=last {
        if let Some(rec) = wal.read_at(seq).expect("read wal record") {
            if let RecordKind::SealPartition { date, .. } = rec.kind {
                seals.push(date);
            }
        }
    }
    assert!(
        seals.is_empty(),
        "auto-seal must not target the 1970.01.01 schema-stamp sentinel \
         (or auto-seal with no older data partition), logged: {seals:?}"
    );
    let stamp_part = hot.join("1970.01.01").join("trades");
    assert!(
        !stamp_part.join("gen-000001").exists(),
        "schema-stamp partition must not be sealed"
    );
}

// ---------------------------------------------------------------------------
// Server binary: --tier flag end-to-end over pgwire
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
struct ChildGuard(std::process::Child);
#[cfg(feature = "server")]
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(feature = "server")]
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread")]
async fn server_binary_tier_flag_moves_partition() {
    use std::process::{Command, Stdio};
    use tokio_postgres::{Config, NoTls};

    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let warm = tmp.path().join("warm");
    let pg_port = free_port();
    let log = tmp.path().join("server.log");
    let stderr = fs::File::create(&log).expect("log file");
    let child = Command::new(env!("CARGO_BIN_EXE_esuyo-server"))
        .args([
            "--data-dir".to_string(),
            data.to_string_lossy().into_owned(),
            "--listen".to_string(),
            format!("127.0.0.1:{pg_port}"),
            "--auth".to_string(),
            "trust".to_string(),
            "--tier".to_string(),
            format!("warm={}", warm.display()),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr))
        .spawn()
        .expect("spawn esuyo-server");
    let _child = ChildGuard(child);

    let deadline = Instant::now() + Duration::from_secs(15);
    let client = loop {
        let mut cfg = Config::new();
        cfg.host("127.0.0.1")
            .port(pg_port)
            .user("esuyo")
            .dbname("esuyo");
        match cfg.connect(NoTls).await {
            Ok((client, connection)) => {
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                break client;
            }
            Err(_) => {
                assert!(
                    Instant::now() < deadline,
                    "server never answered; log={}",
                    fs::read_to_string(&log).unwrap_or_default()
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    };
    client.batch_execute(CREATE).await.unwrap_or_else(|e| {
        panic!(
            "create over pgwire: {e}; log={}",
            fs::read_to_string(&log).unwrap_or_default()
        )
    });
    // H3: tier statements must reach the engine over pgwire (not be
    // swallowed by the SET/SHOW session classifier).
    client
        .simple_query("SET TIER POLICY warm AFTER '1 days'")
        .await
        .unwrap_or_else(|e| panic!("SET TIER POLICY over pgwire: {e}"));
    assert!(
        data.join(".tier-policy").exists(),
        "SET TIER POLICY over pgwire must persist .tier-policy"
    );
    client
        .simple_query("SHOW TIERS")
        .await
        .unwrap_or_else(|e| panic!("SHOW TIERS over pgwire: {e}"));
    client
        .simple_query("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 191.5, 10), ('2026-12-11 10:01:00', 'MSFT', 402.25, 20)")
        .await
        .expect("insert over pgwire");
    client
        .simple_query("MOVE PARTITION '2026-12-11' TO TIER warm")
        .await
        .unwrap_or_else(|e| {
            panic!(
                "MOVE over pgwire: {e}; log={}",
                fs::read_to_string(&log).unwrap_or_default()
            )
        });
    let rows = client
        .query("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count after move");
    let n: i64 = rows[0].get(0);
    assert_eq!(n, 2);
    let rows = client
        .query(
            "SELECT tier FROM pg_tier_partitions WHERE partition = '2026.12.11'",
            &[],
        )
        .await
        .expect("tier view");
    let tier: String = rows[0].get(0);
    assert_eq!(tier, "warm");
    assert!(
        warm.join("2026.12.11").is_dir(),
        "server moved files to warm tier"
    );
}

// ---------------------------------------------------------------------------
// Regression tests for the tiering review defects (H1–H4, M1–M14, L1/L2)
// ---------------------------------------------------------------------------

#[test]
fn h1_move_waits_for_in_flight_append() {
    // Hold the global-injection lock for the whole test: parallel
    // fault-arming tests in this binary must not inject into this
    // test's MOVE (the statics are process-wide).
    let _inject = tier_global_inject_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = Arc::new(tiered_engine(&hot, &[("warm".to_string(), warm.clone())]));
    // A table name unique to this test: the append-pause hook is
    // process-global and keyed by table name, so another test inserting into
    // `trades` in parallel could otherwise consume the armed pause.
    ok(
        &engine,
        "CREATE TABLE pausetbl (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    let mut vals = String::new();
    for i in 0..200 {
        if i > 0 {
            vals.push_str(", ");
        }
        vals.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S{}', 1.0, {})",
            i / 60,
            i % 60,
            i % 7,
            i
        ));
    }
    ok(&engine, &format!("INSERT INTO pausetbl VALUES {vals}"));

    struct ReleaseOnDrop;
    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            release_append_pause();
        }
    }
    let _release = ReleaseOnDrop;
    arm_append_pause_for("pausetbl");

    let inserter = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            engine.execute("INSERT INTO pausetbl VALUES ('2026-12-11 12:00:00', 'ZZ', 1.0, 99999)")
        })
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while !append_pause_reached() {
        assert!(Instant::now() < deadline, "append never reached pause hook");
        std::thread::sleep(Duration::from_millis(2));
    }

    let move_started = Arc::new(AtomicBool::new(false));
    let move_done = Arc::new(AtomicBool::new(false));
    let mover = {
        let engine = Arc::clone(&engine);
        let started = Arc::clone(&move_started);
        let done = Arc::clone(&move_done);
        std::thread::spawn(move || {
            started.store(true, Ordering::SeqCst);
            let r = engine.execute("MOVE PARTITION '2026-12-11' TO TIER warm");
            done.store(true, Ordering::SeqCst);
            r
        })
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while !move_started.load(Ordering::SeqCst) {
        assert!(Instant::now() < deadline, "mover never started");
        std::thread::sleep(Duration::from_millis(2));
    }
    // State-based sync (no fixed sleep): wait until the mover has
    // actually entered the move fence. While the inserter is paused
    // holding its TierWriteGuard the move cannot complete, so the
    // not-done assertion below is an invariant, not a timing hope.
    let registry = engine.tier_registry().expect("tier registry");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !registry.any_move_in_progress() {
        assert!(
            Instant::now() < deadline,
            "mover never entered the move fence"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(
        !move_done.load(Ordering::SeqCst),
        "MOVE must wait for the in-flight append's TierWriteGuard"
    );
    release_append_pause();
    inserter
        .join()
        .expect("inserter thread")
        .expect("paused insert must succeed");
    mover
        .join()
        .expect("mover thread")
        .expect("move must succeed after insert completes");

    let c = text_rows(&engine, "SELECT COUNT(*) FROM pausetbl");
    assert_eq!(c[0][0].as_deref(), Some("201"));
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
    // Model checksum: every acknowledged row present exactly once.
    let mut got: Vec<i64> = text_rows(&engine, "SELECT qty FROM pausetbl ORDER BY qty")
        .into_iter()
        .map(|r| r[0].as_deref().expect("qty").parse().expect("numeric"))
        .collect();
    got.sort_unstable();
    got.dedup();
    assert_eq!(got.len(), 201, "duplicate or missing rows after race");
    assert!(got.contains(&99999), "paused insert row lost");
    // All column files agree on row count (no torn append mid-move).
    let n = text_rows(
        &engine,
        "SELECT COUNT(*), COUNT(qty), COUNT(px), COUNT(sym) FROM pausetbl",
    );
    assert_eq!(n[0], vec![Some("201".to_string()); 4]);
}

#[test]
fn h1_concurrent_writers_and_move_loop_match_model() {
    use std::sync::Barrier;
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = Arc::new(tiered_engine(&hot, &[("warm".to_string(), warm.clone())]));
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 100, 0);

    const WRITERS: usize = 3;
    const PER_WRITER: i64 = 80;
    const MOVES: usize = 30;
    let barrier = Arc::new(Barrier::new(WRITERS + 1));
    let mut writers = Vec::new();
    for t in 0..WRITERS {
        let engine = Arc::clone(&engine);
        let barrier = Arc::clone(&barrier);
        writers.push(std::thread::spawn(move || -> Result<(), String> {
            barrier.wait();
            for i in 0..PER_WRITER {
                let qty = 1_000_000 + (t as i64) * 10_000 + i;
                engine
                    .execute(&format!(
                        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'W{t}', 2.5, {qty})"
                    ))
                    .map_err(|e| format!("writer {t} insert {i}: {e}"))?;
            }
            Ok(())
        }));
    }
    let mover = {
        let engine = Arc::clone(&engine);
        let barrier = Arc::clone(&barrier);
        std::thread::spawn(move || -> Result<(), String> {
            barrier.wait();
            for i in 0..MOVES {
                let target = if i.is_multiple_of(2) { "warm" } else { "hot" };
                engine
                    .execute(&format!("MOVE PARTITION '2026-12-11' TO TIER {target}"))
                    .map_err(|e| format!("move {i} to {target}: {e}"))?;
            }
            Ok(())
        })
    };
    for (i, w) in writers.into_iter().enumerate() {
        if let Err(e) = w.join().expect("writer panicked") {
            panic!("{e}");
        }
        let _ = i;
    }
    mover
        .join()
        .expect("mover panicked")
        .unwrap_or_else(|e| panic!("{e}"));

    let mut expected: Vec<i64> = (0..100).collect();
    for t in 0..WRITERS {
        for i in 0..PER_WRITER {
            expected.push(1_000_000 + (t as i64) * 10_000 + i);
        }
    }
    expected.sort_unstable();
    let mut got: Vec<i64> = text_rows(&engine, "SELECT qty FROM trades ORDER BY qty")
        .into_iter()
        .map(|r| r[0].as_deref().expect("qty").parse().expect("numeric"))
        .collect();
    got.sort_unstable();
    assert_eq!(got, expected, "row set diverged from model");
    let n = text_rows(
        &engine,
        "SELECT COUNT(*), COUNT(qty), COUNT(px), COUNT(sym) FROM trades",
    );
    let expected_len = expected.len().to_string();
    assert_eq!(n[0], vec![Some(expected_len); 4]);
}

#[test]
fn h4_missing_tier_root_fails_closed_for_reads_and_moves() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 30, 0);
    seed(&engine, "2026-12-12", 100, 30, 1000);
    ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    assert_eq!(count_of(&engine), 60);

    // Unmount/remove the live warm root while the server is running.
    let gone = tmp.path().join("warm-unmounted");
    fs::rename(&warm, &gone).expect("hide warm root");

    // Moving a hot partition to the missing root must fail and must
    // NOT recreate the directory on the underlying filesystem.
    let err = engine
        .execute("MOVE PARTITION '2026-12-12' TO TIER warm")
        .expect_err("missing tier root must refuse move");
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("tier") && (msg.contains("missing") || msg.contains("unavailable")),
        "unexpected move error: {err}"
    );
    assert!(
        !warm.exists(),
        "MOVE must never recreate a missing tier root"
    );
    let date = Date::new(2026, 12, 12).expect("date");
    assert_eq!(
        engine.tier_registry().expect("tier registry").tier_of(date),
        "hot"
    );

    // Listing/introspection over a missing tier root fails with a
    // clear tier-root error (not a bare ENOENT).
    let err = engine
        .execute("SHOW TIERS")
        .expect_err("SHOW TIERS on missing tier root must fail clearly");
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("tier") && (msg.contains("missing") || msg.contains("unavailable")),
        "unexpected SHOW TIERS error: {err}"
    );

    // Reading a partition on the missing tier gives a clear tier-root
    // error, not a misleading "corrupt column file".
    let err = engine
        .execute("SELECT COUNT(*) FROM trades")
        .expect_err("query on missing tier root must fail");
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("tier") && (msg.contains("missing") || msg.contains("unavailable")),
        "unexpected read error: {err}"
    );
    assert!(
        !msg.contains("corrupt column file"),
        "missing tier root must not be reported as column corruption: {err}"
    );

    // Restoring the root restores visibility.
    fs::rename(&gone, &warm).expect("restore warm root");
    assert_eq!(count_of(&engine), 60);
}

#[test]
fn m1_relative_tier_root_rejected() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let err = match Engine::open_with_options(
        &hot,
        EngineOptions {
            tiers: vec![("warm".to_string(), PathBuf::from("relative-warm"))],
            ..Default::default()
        },
    ) {
        Ok(_) => panic!("relative tier root must be rejected"),
        Err(e) => e,
    };
    let msg = err.to_string().to_lowercase();
    assert!(msg.contains("absolute"), "unexpected error: {err}");
}

#[cfg(unix)]
#[test]
fn m2_symlink_tier_root_escape_rejected() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    fs::create_dir_all(&hot).expect("hot dir");
    // Symlinked ancestor: <link>/warm resolves to hot/warm.
    let link = tmp.path().join("link-to-hot");
    std::os::unix::fs::symlink(&hot, &link).expect("symlink hot");
    let err = match Engine::open_with_options(
        &hot,
        EngineOptions {
            tiers: vec![("warm".to_string(), link.join("warm"))],
            ..Default::default()
        },
    ) {
        Ok(_) => panic!("symlinked tier root escape must be rejected"),
        Err(e) => e,
    };
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("overlap") || msg.contains("symlink") || msg.contains("symbolic"),
        "unexpected error: {err}"
    );
    assert!(
        !hot.join("warm").exists(),
        "must not create a tier inside hot"
    );

    // Final component itself is a symlink: also rejected.
    let real_warm = tmp.path().join("real-warm");
    fs::create_dir_all(&real_warm).expect("real warm");
    let link_root = tmp.path().join("warm-link");
    std::os::unix::fs::symlink(&real_warm, &link_root).expect("symlink warm");
    let hot2 = tmp.path().join("hot2");
    let err = match Engine::open_with_options(
        &hot2,
        EngineOptions {
            tiers: vec![("warm".to_string(), link_root)],
            ..Default::default()
        },
    ) {
        Ok(_) => panic!("symlinked root itself must be rejected"),
        Err(e) => e,
    };
    let msg = err.to_string().to_lowercase();
    assert!(msg.contains("symbolic link"), "unexpected error: {err}");
}

#[cfg(unix)]
#[test]
fn m3_move_preserves_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 25, 0);
    let date_dir = hot.join("2026.12.11");
    let table_dir = date_dir.join("trades");
    for dir in [&date_dir, &table_dir] {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).expect("chmod dir");
    }
    for e in fs::read_dir(&table_dir).expect("read table dir") {
        let p = e.expect("entry").path();
        if p.is_file() {
            fs::set_permissions(&p, fs::Permissions::from_mode(0o600)).expect("chmod file");
        }
    }
    ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    let moved_date = warm.join("2026.12.11");
    let moved_table = moved_date.join("trades");
    for dir in [&moved_date, &moved_table] {
        let mode = fs::metadata(dir).expect("meta").permissions().mode() & 0o777;
        assert_eq!(mode, 0o700, "dir {} mode {mode:o}", dir.display());
    }
    for e in fs::read_dir(&moved_table).expect("read moved table") {
        let p = e.expect("entry").path();
        if p.is_file() {
            let mode = fs::metadata(&p).expect("meta").permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "file {} mode {mode:o}", p.display());
        }
    }
}

#[test]
fn m5_failed_copy_cleans_journal_and_staging_synchronously() {
    let _inject = tier_global_inject_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 100, 0);
    set_tier_fault(Some(TIER_FAULT_MID_COPY_REAL));
    let err = engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER warm")
        .expect_err("simulated copy failure must fail the move");
    set_tier_fault(None);
    assert!(
        err.to_string().contains("File too large"),
        "unexpected error: {err}"
    );
    assert!(
        journal_files(&hot).is_empty(),
        "failed copy must remove its journal synchronously"
    );
    assert_eq!(
        staging_entries(&warm),
        0,
        "failed copy must remove its staging synchronously"
    );
    assert!(!warm.join(".tier-staging").exists());
    assert_eq!(tier_of_date(&engine, "2026-12-11"), "hot");
    assert_eq!(count_of(&engine), 100);

    // Retry without a restart succeeds cleanly.
    ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    assert_eq!(tier_of_date(&engine, "2026-12-11"), "warm");
    assert_eq!(count_of(&engine), 100);
    assert!(journal_files(&hot).is_empty());
}

#[test]
fn m6_pinned_prior_source_gives_clear_retryable_error_and_operator_copy_kept() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let cold = tmp.path().join("cold");
    let db = Database::open_with_tiers(
        &hot,
        &[
            ("warm".to_string(), warm.clone()),
            ("cold".to_string(), cold.clone()),
        ],
    )
    .expect("open db");
    let mut table = db
        .create_table(
            "trades",
            vec![
                ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                ColumnDef::new("px", ColumnType::Float).unwrap(),
                ColumnDef::new("qty", ColumnType::Long).unwrap(),
            ],
        )
        .expect("create table");
    let date = Date::new(2026, 12, 11).unwrap();
    let base_ns = 1_765_440_000_000_000_000i64;
    table
        .append(
            date,
            Batch::new(vec![
                ColumnData::Timestamp(vec![base_ns, base_ns + 1_000_000_000]),
                ColumnData::symbol_strs(&["A", "B"]),
                ColumnData::Float(vec![1.5, 2.5]),
                ColumnData::Long(vec![10, 20]),
            ]),
        )
        .expect("append");
    table.flush().expect("flush");

    let registry = db.tiers().clone();
    let pin = registry.resolve_and_pin(date).expect("resolve+pin").1;
    let opts = MoveOptions {
        rate_bytes_per_sec: 0,
        pin_wait: Duration::from_millis(20),
        finalize_check: None,
    };
    let outcome = db
        .move_partition(date, "warm", opts)
        .expect("first move with pinned source");
    assert!(outcome.source_pending_delete);
    assert!(hot.join("2026.12.11").is_dir());

    // Moving back while the old hot source is pinned must fail with a
    // clear retryable conflict, not a bare ENOENT.
    let err = db
        .move_partition(date, "hot", opts)
        .expect_err("settling pinned prior source must error");
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("pinned") || msg.contains("readers"),
        "expected clear pinned-reader conflict, got: {err}"
    );
    assert!(
        !msg.contains("os error 2"),
        "must not be bare ENOENT: {err}"
    );
    assert_eq!(registry.tier_of(date), "warm");
    assert_eq!(table.partition(date).unwrap().row_count().unwrap(), 2);

    // Operator-placed copy in another tier is never deleted by cleanup
    // (no matching COMMIT journal names it).
    let op_dir = cold.join("2026.12.11").join("trades");
    fs::create_dir_all(&op_dir).expect("operator dir");
    fs::write(op_dir.join("keep"), b"operator").expect("operator file");
    assert!(!registry.cleanup_pending_source(date).unwrap());
    assert!(op_dir.join("keep").exists(), "operator copy must survive");

    // Dropping the pin completes the deferred delete; move-back works.
    drop(pin);
    assert!(!hot.join("2026.12.11").exists());
    db.move_partition(date, "hot", opts)
        .expect("move back after pin drains");
    assert_eq!(registry.tier_of(date), "hot");
    assert!(journal_files(&hot).is_empty());
    assert_eq!(table.partition(date).unwrap().row_count().unwrap(), 2);
}

#[test]
fn m12_m13_sentinel_and_unknown_tier_validation() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 10, 0);

    // Sentinel never listed.
    assert!(
        !tiers_map(&engine).iter().any(|(d, _)| d == "1970.01.01"),
        "1970.01.01 must not be listed"
    );
    // Explicit MOVE of sentinel refused.
    let err = engine
        .execute("MOVE PARTITION '1970.01.01' TO TIER warm")
        .expect_err("sentinel move must fail");
    assert!(
        err.to_string().to_lowercase().contains("sentinel") || err.to_string().contains("1970"),
        "unexpected sentinel error: {err}"
    );
    // Policy sweep never moves sentinel.
    ok(
        &engine,
        "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER warm",
    );
    assert!(
        !tiers_map(&engine).iter().any(|(d, _)| d == "1970.01.01"),
        "policy must not expose sentinel"
    );

    // M13: unknown target tier rejected even when no dates match.
    let err = engine
        .execute("MOVE PARTITIONS OLDER THAN INTERVAL '100000 days' TO TIER nope")
        .expect_err("unknown tier must be validated before selection");
    assert!(
        err.to_string().to_lowercase().contains("unknown tier") || err.to_string().contains("nope"),
        "unexpected error: {err}"
    );
}

#[cfg(feature = "server")]
#[test]
fn h2_replicated_delete_update_on_tiered_partition() {
    use esuyo_tsdb::{ReplMode, Role};

    let tmp = tempfile::tempdir().expect("tempdir");
    let leader_hot = tmp.path().join("leader");
    let leader_warm = tmp.path().join("leader-warm");
    let follower_hot = tmp.path().join("follower");
    let follower_warm = tmp.path().join("follower-warm");
    let (leader, lstate) = repl_engine_tiered(
        &leader_hot,
        ReplMode::Manual,
        Role::Leader,
        "tier-leader",
        vec![("warm".to_string(), leader_warm.clone())],
    );
    let (follower, fstate) = repl_engine_tiered(
        &follower_hot,
        ReplMode::Manual,
        Role::Replica,
        "tier-follower",
        vec![("warm".to_string(), follower_warm.clone())],
    );

    ok(&leader, CREATE);
    seed(&leader, "2026-12-11", 0, 140, 0);
    // Catch follower up on the seed records.
    let wal = lstate.wal().expect("leader wal");
    let seed_seq = lstate.applied_seq();
    for seq in wal.first_seq().max(1)..=seed_seq {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            follower
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("follower seed apply seq {seq}: {e}"));
        }
    }
    assert_eq!(rows_of(&follower), rows_of(&leader));

    // Move the partition to warm on BOTH nodes (node-local, not logged).
    let seq_before_moves = lstate.applied_seq();
    ok(&leader, "MOVE PARTITION '2026-12-11' TO TIER warm");
    ok(&follower, "MOVE PARTITION '2026-12-11' TO TIER warm");
    assert_eq!(
        lstate.applied_seq(),
        seq_before_moves,
        "moves are node-local"
    );
    assert_eq!(tier_of_date(&leader, "2026-12-11"), "warm");
    assert_eq!(tier_of_date(&follower, "2026-12-11"), "warm");

    // Leader DELETE + UPDATE on the tiered partition.
    ok(&leader, "DELETE FROM trades WHERE qty % 7 = 0");
    ok(&leader, "UPDATE trades SET px = px + 1.0 WHERE qty % 5 = 0");
    let after_seq = lstate.applied_seq();
    for seq in seq_before_moves + 1..=after_seq {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            follower
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("follower tiered apply seq {seq}: {e}"));
        }
    }
    assert!(
        follower
            .replication()
            .and_then(|s| s.apply_poison())
            .is_none(),
        "follower must not be poisoned by tiered DELETE/UPDATE apply"
    );
    assert_eq!(rows_of(&follower), rows_of(&leader));
    assert_eq!(count_of(&follower), count_of(&leader));
    assert_eq!(tier_of_date(&follower, "2026-12-11"), "warm");
    assert!(
        follower_warm.join("2026.12.11").join("trades").is_dir(),
        "follower apply wrote to its warm tier"
    );
    assert!(
        !follower_hot.join("2026.12.11").exists(),
        "follower apply must not create a hot partition for a tiered date"
    );
    drop(fstate);
}

// ---------------------------------------------------------------------------
// Round-2 review regression tests (N1/N2/R1/R2/R3/M7/M11 and extras)
// ---------------------------------------------------------------------------

fn seed_table(engine: &Engine, table: &str, date: &str, start: usize, n: usize, base: i64) {
    const BATCH: usize = 200;
    let mut done = 0usize;
    while done < n {
        let take = BATCH.min(n - done);
        let mut values = String::new();
        for j in 0..take {
            let i = start + done + j;
            if !values.is_empty() {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('{date} 10:{:02}:{:02}', 'S{}', {:.2}, {})",
                (i / 60) % 60,
                i % 60,
                i % 37,
                100.0 + (i % 100) as f64 * 0.01,
                base + (done + j) as i64
            ));
        }
        ok(engine, &format!("INSERT INTO {table} VALUES {values}"));
        done += take;
    }
}

#[test]
fn n1_alter_add_column_updates_all_tier_partitions() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 20, 0);
    seed(&engine, "2026-12-12", 100, 15, 1000);
    ok(&engine, "MOVE PARTITION '2026-12-12' TO TIER warm");
    assert_eq!(tier_of_date(&engine, "2026.12.12"), "warm");

    ok(
        &engine,
        "ALTER TABLE trades ADD COLUMN extra LONG DEFAULT 3",
    );
    assert_eq!(count_of(&engine), 35);
    let rows = text_rows(
        &engine,
        "SELECT COUNT(*), MIN(extra), MAX(extra) FROM trades",
    );
    assert_eq!(rows[0][0].as_deref(), Some("35"));
    assert_eq!(rows[0][1].as_deref(), Some("3"));
    assert_eq!(rows[0][2].as_deref(), Some("3"));
    for (label, path) in [
        ("hot", hot.join("2026.12.11").join("trades").join(".schema")),
        (
            "warm",
            warm.join("2026.12.12").join("trades").join(".schema"),
        ),
    ] {
        let text = fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("{label} schema {}: {e}", path.display()));
        assert!(
            text.contains("extra"),
            "{label} partition schema must carry the new column: {text:?}"
        );
        assert!(
            text.contains("#version 2"),
            "{label} partition schema must be at version 2: {text:?}"
        );
    }
    // Writes keep working on both tiers after the ALTER.
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'X', 1.0, 9001, 7)",
    );
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-12-12 11:00:00', 'Y', 2.0, 9002, 8)",
    );
    assert_eq!(count_of(&engine), 37);
    assert_eq!(
        text_rows(
            &engine,
            "SELECT extra FROM trades WHERE qty IN (9001, 9002) ORDER BY qty"
        ),
        vec![vec![Some("7".to_string())], vec![Some("8".to_string())]]
    );
}

#[test]
fn n1_startup_repairs_stale_tier_schema_from_authoritative() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let tiers = [("warm".to_string(), warm.clone())];
    let saved_warm_date = tmp.path().join("stale-warm-date");
    {
        let engine = tiered_engine(&hot, &tiers);
        ok(&engine, CREATE);
        seed(&engine, "2026-12-11", 0, 20, 0);
        seed(&engine, "2026-12-12", 100, 15, 1000);
        ok(&engine, "MOVE PARTITION '2026-12-12' TO TIER warm");
        assert_eq!(tier_of_date(&engine, "2026.12.12"), "warm");
        // Simulate the pre-fix state: the warm partition keeps its old
        // v1 directory while ALTER only rebuilds the hot partition.
        fs::rename(warm.join("2026.12.12"), &saved_warm_date).expect("hide warm date");
        ok(
            &engine,
            "ALTER TABLE trades ADD COLUMN extra LONG DEFAULT 3",
        );
    }
    wait_data_dir_unlocked(&hot);
    fs::rename(&saved_warm_date, warm.join("2026.12.12")).expect("restore stale warm date");

    // The stale warm .schema is older (v1) than the hot one (v2).
    let warm_schema_path = warm.join("2026.12.12").join("trades").join(".schema");
    let stale_before = fs::read_to_string(&warm_schema_path).expect("stale schema");
    assert!(
        !stale_before.contains("extra"),
        "test setup: warm schema must be stale before recovery: {stale_before:?}"
    );

    let engine = tiered_engine(&hot, &tiers);
    assert_eq!(count_of(&engine), 35);
    assert_eq!(tier_of_date(&engine, "2026.12.12"), "warm");
    let rows = text_rows(
        &engine,
        "SELECT COUNT(*), MIN(extra), MAX(extra) FROM trades",
    );
    assert_eq!(rows[0][0].as_deref(), Some("35"));
    assert_eq!(rows[0][1].as_deref(), Some("3"));
    assert_eq!(rows[0][2].as_deref(), Some("3"));
    let repaired = fs::read_to_string(&warm_schema_path).expect("repaired schema");
    assert!(
        repaired.contains("extra") && repaired.contains("#version 2"),
        "startup repair must rewrite the stale warm schema: {repaired:?}"
    );
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-12-12 11:00:00', 'Z', 1.0, 9003, 9)",
    );
    assert_eq!(count_of(&engine), 36);
}

/// Reproduce the pre-fix stale-tier state for an arbitrary ALTER:
/// move the 2026-12-12 partition to warm, hide its date dir, run
/// `alter` (which then only rebuilds the visible hot partition),
/// drop the engine, restore the stale warm date, and reopen.
/// Returns the reopened engine plus the tier roots (and the tempdir
/// guard keeping them alive).
fn stale_tier_reopen(alter: &str) -> (Engine, PathBuf, PathBuf, tempfile::TempDir) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let tiers = [("warm".to_string(), warm.clone())];
    let saved_warm_date = tmp.path().join("stale-warm-date");
    {
        let engine = tiered_engine(&hot, &tiers);
        ok(&engine, CREATE);
        seed(&engine, "2026-12-11", 0, 20, 0);
        seed(&engine, "2026-12-12", 100, 15, 1000);
        ok(&engine, "MOVE PARTITION '2026-12-12' TO TIER warm");
        assert_eq!(tier_of_date(&engine, "2026.12.12"), "warm");
        fs::rename(warm.join("2026.12.12"), &saved_warm_date).expect("hide warm date");
        ok(&engine, alter);
    }
    wait_data_dir_unlocked(&hot);
    fs::rename(&saved_warm_date, warm.join("2026.12.12")).expect("restore stale warm date");
    let engine = tiered_engine(&hot, &tiers);
    (engine, hot, warm, tmp)
}

fn warm_schema_text(warm: &Path) -> String {
    fs::read_to_string(warm.join("2026.12.12").join("trades").join(".schema")).expect("warm schema")
}

#[test]
fn startup_repairs_stale_tier_after_drop_column() {
    let (engine, _hot, warm, _tmp) = stale_tier_reopen("ALTER TABLE trades DROP COLUMN qty");
    assert_eq!(count_of(&engine), 35);
    assert_eq!(tier_of_date(&engine, "2026.12.12"), "warm");
    let repaired = warm_schema_text(&warm);
    assert!(
        !repaired.contains("qty") && repaired.contains("#version 2"),
        "startup repair must drop the stale column from the warm schema: {repaired:?}"
    );
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-12-12 11:00:00', 'Z', 1.0)",
    );
    assert_eq!(count_of(&engine), 36);
}

#[test]
fn startup_repairs_stale_tier_after_rename_column() {
    let (engine, _hot, warm, _tmp) =
        stale_tier_reopen("ALTER TABLE trades RENAME COLUMN qty TO quantity");
    assert_eq!(count_of(&engine), 35);
    assert_eq!(tier_of_date(&engine, "2026.12.12"), "warm");
    let rows = text_rows(
        &engine,
        "SELECT MIN(quantity) FROM trades WHERE quantity >= 1000",
    );
    // The old name must no longer resolve.
    assert!(engine.execute("SELECT MIN(qty) FROM trades").is_err());
    let repaired = warm_schema_text(&warm);
    assert!(
        repaired.contains("quantity") && repaired.contains("#version 2"),
        "startup repair must rename the stale warm column: {repaired:?}"
    );
    assert_eq!(rows[0][0].as_deref(), Some("1000"));
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-12-12 11:00:00', 'Z', 1.0, 9003)",
    );
    assert_eq!(count_of(&engine), 36);
}

#[test]
fn startup_repairs_stale_tier_after_alter_type() {
    let (engine, _hot, warm, _tmp) =
        stale_tier_reopen("ALTER TABLE trades ALTER COLUMN qty SET DATA TYPE DOUBLE");
    assert_eq!(count_of(&engine), 35);
    assert_eq!(tier_of_date(&engine, "2026.12.12"), "warm");
    let repaired = warm_schema_text(&warm);
    assert!(
        repaired.contains("#version 2"),
        "startup repair must rewrite the stale warm schema: {repaired:?}"
    );
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-12-12 11:00:00', 'Z', 1.0, 9003.5)",
    );
    assert_eq!(count_of(&engine), 36);
    let rows = text_rows(&engine, "SELECT COUNT(*) FROM trades WHERE qty > 9000");
    assert_eq!(rows[0][0].as_deref(), Some("1"));
}

#[test]
fn restart_after_drop_and_add_column_replays_cleanly() {
    // Regression: DROP COLUMN then ADD COLUMN of the same type (in
    // either order) leaves a final schema whose positional
    // count/types match the pre-ALTER WAL Appends, so replay used to
    // verify old-shape rows against converted rows, diverge on the
    // replaced column, and refuse every restart. The moved variant
    // is the reported tiering shape; the unmoved variant proves the
    // poison is in replay, not in placement.
    for moved in [false, true] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let hot = tmp.path().join("hot");
        let warm = tmp.path().join("warm");
        let tiers = [("warm".to_string(), warm.clone())];
        {
            let engine = tiered_engine(&hot, &tiers);
            ok(&engine, CREATE);
            seed(&engine, "2026-12-11", 0, 20, 0);
            seed(&engine, "2026-12-12", 100, 15, 1000);
            if moved {
                ok(&engine, "MOVE PARTITION '2026-12-12' TO TIER warm");
            }
            ok(&engine, "ALTER TABLE trades DROP COLUMN qty");
            ok(
                &engine,
                "ALTER TABLE trades ADD COLUMN extra LONG DEFAULT 7",
            );
        }
        wait_data_dir_unlocked(&hot);
        let engine = tiered_engine(&hot, &tiers);
        assert_eq!(count_of(&engine), 35, "moved={moved}");
        let rows = text_rows(&engine, "SELECT MIN(extra), MAX(extra) FROM trades");
        assert_eq!(rows[0][0].as_deref(), Some("7"), "moved={moved}");
        assert_eq!(rows[0][1].as_deref(), Some("7"), "moved={moved}");
        if moved {
            assert_eq!(tier_of_date(&engine, "2026.12.12"), "warm");
        }
    }
}

#[test]
fn r1_inserts_continue_during_rate_limited_copy_without_stall() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = Arc::new(
        Engine::open_with_options(
            &hot,
            EngineOptions {
                tiers: vec![("warm".to_string(), warm.clone())],
                tier_move_rate_bytes_per_sec: 40_000,
                ..Default::default()
            },
        )
        .expect("open tiered engine"),
    );
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 3000, 0);

    let mover_engine = Arc::clone(&engine);
    let move_started = Instant::now();
    let mover = std::thread::spawn(move || {
        mover_engine.execute("MOVE PARTITION '2026-12-11' TO TIER warm")
    });
    std::thread::sleep(Duration::from_millis(120));
    let mut max_insert = Duration::ZERO;
    for i in 0..5 {
        let t0 = Instant::now();
        let sql = format!(
            "INSERT INTO trades VALUES ('2026-12-11 12:00:0{i}', 'LIVE{i}', {i}.0, {})",
            900_000 + i
        );
        ok(&engine, &sql);
        max_insert = max_insert.max(t0.elapsed());
    }
    let move_res = mover.join().expect("mover thread");
    let move_elapsed = move_started.elapsed();
    assert!(
        move_res.is_ok(),
        "move must succeed alongside inserts: {move_res:?}"
    );
    assert!(
        move_elapsed >= Duration::from_millis(800),
        "rate cap must keep the copy running long enough to prove liveness (elapsed {move_elapsed:?})"
    );
    assert!(
        max_insert < Duration::from_millis(1200),
        "INSERT during MOVE copy must not wait for the copy: max latency {max_insert:?}, move {move_elapsed:?}"
    );
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
    assert_eq!(count_of(&engine), 3005);
}

#[test]
fn r2_rate_limiter_honours_low_byte_cap() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    // Measure the exact date-tree bytes first.
    let bytes = {
        let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
        ok(&engine, CREATE);
        seed(&engine, "2026-12-11", 0, 1500, 0);
        esuyo_tsdb::tiering::dir_bytes(&hot.join("2026.12.11"))
    };
    assert!(bytes > 0, "partition bytes must be non-zero");
    // Dropping the first engine does not synchronously release the
    // data-dir writer lock: background holders keep the guard alive,
    // and the thread dropping the last guard removes the registry
    // entry before its lock fd closes, so an immediate reopen can
    // still lose the OS flock and come up read-only (the recorded
    // #268 failure under load — a descheduled drop thread widens
    // that window). Poll the lock state instead of assuming drop
    // means unlocked, like every other reopen in this file.
    wait_data_dir_unlocked(&hot);
    // Pick a cap that needs ~2 seconds to copy the partition: above the
    // old 200 ms-per-chunk floor, a slow cap used to finish far early.
    let rate = (bytes / 2).max(1);
    let engine = Engine::open_with_options(
        &hot,
        EngineOptions {
            tiers: vec![("warm".to_string(), warm.clone())],
            tier_move_rate_bytes_per_sec: rate,
            ..Default::default()
        },
    )
    .expect("reopen tiered engine");
    assert!(
        !engine.is_read_only(),
        "reopened engine must hold the writer lock (see wait_data_dir_unlocked above)"
    );
    let t0 = Instant::now();
    ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    let elapsed = t0.elapsed();
    let expected = Duration::from_secs_f64(bytes as f64 / rate as f64);
    // Lower bound only, deliberately load-safe: machine load can
    // delay sleeps and I/O but can never shorten the limiter's own
    // byte schedule, so finishing early is the only way to break
    // the cap. The old upper bound (`expected + 4s`) was the
    // load-fragile direction (a descheduled copy thread overshoots
    // it); exact pacing is pinned deterministically by the
    // `rate_limit_delay` unit tests in src/tiering.rs.
    assert!(
        elapsed >= expected.mul_f64(0.85),
        "rate cap {rate} B/s over {bytes} bytes must take ~{expected:?}, took {elapsed:?}"
    );
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
    assert_eq!(count_of(&engine), 1500);
}

#[cfg(unix)]
#[test]
fn r3_read_only_destination_reports_tier_unavailable() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 40, 0);
    fs::set_permissions(&warm, fs::Permissions::from_mode(0o555)).expect("chmod warm read-only");
    let err = engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER warm")
        .expect_err("read-only destination must refuse the move");
    fs::set_permissions(&warm, fs::Permissions::from_mode(0o755)).expect("restore warm perms");
    assert!(
        matches!(err, esuyo_tsdb::Error::TierUnavailable(_)),
        "expected TierUnavailable (58030), got {err:?}"
    );
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("tier") && (msg.contains("writable") || msg.contains("unavailable")),
        "unexpected error text: {err}"
    );
    assert!(
        journal_files(&hot).is_empty(),
        "failed move must clean its journal"
    );
    assert_eq!(staging_entries(&warm), 0, "no staging leftovers");
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "hot");
    assert_eq!(count_of(&engine), 40);
}

#[test]
fn m7_persist_locations_fault_rolls_back_placement_and_recovers_forward() {
    let _inject = tier_global_inject_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let tiers = [("warm".to_string(), warm.clone())];
    let before: Vec<Vec<Option<String>>>;
    {
        let engine = tiered_engine(&hot, &tiers);
        ok(&engine, CREATE);
        seed(&engine, "2026-12-11", 0, 50, 0);
        before = rows_of(&engine);
        set_tier_fault(Some(TIER_FAULT_PERSIST_LOCATIONS));
        let err = engine
            .execute("MOVE PARTITION '2026-12-11' TO TIER warm")
            .expect_err("persist fault must fail the move");
        set_tier_fault(None);
        assert!(err.to_string().contains("injected"), "{err}");
        // M7: failed durable switch restores the previous in-memory
        // placement; the COMMIT journal + destination remain for
        // recovery roll-forward.
        assert_eq!(
            tier_of_date(&engine, "2026.12.11"),
            "hot",
            "failed switch must restore previous placement"
        );
        assert_eq!(rows_of(&engine), before);
        assert_eq!(
            journal_files(&hot).len(),
            1,
            "COMMIT journal must stay for roll-forward"
        );
    }
    wait_data_dir_unlocked(&hot);
    let engine = tiered_engine(&hot, &tiers);
    assert_eq!(rows_of(&engine), before);
    assert_eq!(
        tier_of_date(&engine, "2026.12.11"),
        "warm",
        "restart recovery must roll the committed move forward"
    );
    assert!(
        journal_files(&hot).is_empty(),
        "recovery removes the settled journal"
    );
    assert_eq!(staging_entries(&warm), 0);
    assert!(!hot.join("2026.12.11").exists(), "source removed");
    assert!(warm.join("2026.12.11").is_dir(), "destination live");
}

#[test]
fn m11_bg_seal_during_move_waits_and_publishes_on_tiered_partition() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = Arc::new(
        Engine::open_with_options(
            &hot,
            EngineOptions {
                tiers: vec![("warm".to_string(), warm.clone())],
                tier_move_rate_bytes_per_sec: 20_000,
                ..Default::default()
            },
        )
        .expect("open tiered engine"),
    );
    ok(
        &engine,
        "CREATE TABLE m11_trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    seed_table(&engine, "m11_trades", "2026-12-11", 0, 900, 0);
    let mover_engine = Arc::clone(&engine);
    let mover = std::thread::spawn(move || {
        mover_engine.execute("MOVE PARTITION '2026-12-11' TO TIER warm")
    });
    std::thread::sleep(Duration::from_millis(120));
    // Explicit SEAL blocks on the layout guard until the MOVE settles,
    // then builds/publishes against the warm partition; wait_all(hot)
    // must still find the job (M11 slot engine_root) and publish must
    // resolve the handle on the tiered path.
    ok(&engine, "SEAL TABLE m11_trades FOR DATE '2026-12-11'");
    let move_res = mover.join().expect("mover thread");
    assert!(move_res.is_ok(), "move failed: {move_res:?}");
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
    assert!(
        esuyo_tsdb::bg_seal::wait_all(&hot, Duration::from_secs(5)),
        "M11: wait_all(hot) must find the seal slot whose partition moved to warm"
    );
    let rows = text_rows(&engine, "SELECT COUNT(*) FROM m11_trades");
    assert_eq!(rows[0][0].as_deref(), Some("900"));
    assert!(warm.join("2026.12.11").join("m11_trades").is_dir());
    assert!(!hot.join("2026.12.11").exists());
}

#[test]
fn concurrent_move_same_date_second_gets_clear_conflict() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = Arc::new(
        Engine::open_with_options(
            &hot,
            EngineOptions {
                tiers: vec![("warm".to_string(), warm.clone())],
                tier_move_rate_bytes_per_sec: 40_000,
                ..Default::default()
            },
        )
        .expect("open tiered engine"),
    );
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 2500, 0);
    let e1 = Arc::clone(&engine);
    let first = std::thread::spawn(move || e1.execute("MOVE PARTITION '2026-12-11' TO TIER warm"));
    std::thread::sleep(Duration::from_millis(100));
    let second = engine.execute("MOVE PARTITION '2026-12-11' TO TIER warm");
    let first_res = first.join().expect("first mover thread");
    assert!(first_res.is_ok(), "first move failed: {first_res:?}");
    let err = second.expect_err("concurrent move of the same date must be refused");
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("already in progress") || msg.contains("move of partition"),
        "unexpected concurrent-move error: {err}"
    );
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
    assert_eq!(count_of(&engine), 2500);
    assert!(
        journal_files(&hot).is_empty(),
        "no journal left after concurrent moves"
    );
    assert_eq!(staging_entries(&warm), 0);
    assert!(!hot.join("2026.12.11").exists());
    assert!(warm.join("2026.12.11").is_dir());
}

#[test]
fn deferred_pin_delete_completes_on_last_reader_drop() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 30, 0);
    let date = Date::new(2026, 12, 11).expect("date");
    let registry = engine.tier_registry().expect("tier registry");
    let pin = registry.resolve_and_pin(date).expect("pin").1;
    let outcome = registry
        .move_date(
            date,
            "warm",
            MoveOptions {
                rate_bytes_per_sec: 0,
                pin_wait: Duration::from_millis(20),
                finalize_check: None,
            },
        )
        .expect("move with pinned source");
    assert!(outcome.source_pending_delete);
    assert!(hot.join("2026.12.11").is_dir(), "source kept while pinned");
    assert_eq!(journal_files(&hot).len(), 1, "journal kept while pinned");
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
    drop(pin);
    assert!(
        !hot.join("2026.12.11").exists(),
        "dropping the last pin must complete the deferred source delete"
    );
    assert!(
        journal_files(&hot).is_empty(),
        "deferred delete completion removes the journal"
    );
    assert_eq!(count_of(&engine), 30);
}

#[test]
fn backup_restore_tiered_without_tier_root_is_clear() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    {
        let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);
        ok(&engine, CREATE);
        seed(&engine, "2026-12-11", 0, 25, 0);
        ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    }
    wait_data_dir_unlocked(&hot);
    // A backup taken from the tiered node collapses to hot and opens
    // on a node with no tier configuration.
    let backup = tmp.path().join("backup");
    backup_data_dir(&hot, &backup).expect("backup tiered tree");
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore backup");
    let restored_engine = Engine::open(&restored).expect("restored opens without tier root");
    assert_eq!(count_of(&restored_engine), 25);
    assert_eq!(tier_of_date(&restored_engine, "2026.12.11"), "hot");
    drop(restored_engine);

    // Restoring the raw tiered directory onto a node where the recorded
    // warm root is absent must refuse open with a clear tier error (not
    // silently hide rows or treat them as empty).
    let moved_hot = tmp.path().join("restored-raw");
    fs::rename(&hot, &moved_hot).expect("move hot tree");
    let gone_warm = tmp.path().join("warm-gone");
    fs::rename(&warm, &gone_warm).expect("hide warm root");
    let err = match Engine::open(&moved_hot) {
        Ok(_) => panic!("missing warm tier root must refuse open"),
        Err(e) => e,
    };
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("tier") && msg.contains("warm"),
        "expected clear tier-root error, got: {err}"
    );
    fs::rename(&gone_warm, &warm).expect("restore warm root");
}

#[cfg(feature = "server")]
#[test]
fn n2_follower_apply_delete_update_while_follower_moves_same_partition() {
    use esuyo_tsdb::{ReplMode, Role};

    let tmp = tempfile::tempdir().expect("tempdir");
    let leader_hot = tmp.path().join("leader");
    let leader_warm = tmp.path().join("leader-warm");
    let follower_hot = tmp.path().join("follower");
    let follower_warm = tmp.path().join("follower-warm");
    let (leader, lstate) = repl_engine_tiered(
        &leader_hot,
        ReplMode::Manual,
        Role::Leader,
        "n2-leader",
        vec![("warm".to_string(), leader_warm.clone())],
    );
    // Rate-limit the follower's MOVE so apply records have a wide window
    // to race the copy/switch.
    let (follower, fstate) = repl_engine_tiered_with_rate(
        &follower_hot,
        ReplMode::Manual,
        Role::Replica,
        "n2-follower",
        vec![("warm".to_string(), follower_warm.clone())],
        12_000,
    );

    ok(&leader, CREATE);
    seed(&leader, "2026-12-11", 0, 1200, 0);
    let wal = lstate.wal().expect("leader wal");
    let seed_seq = lstate.applied_seq();
    for seq in wal.first_seq().max(1)..=seed_seq {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            follower
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("follower seed apply seq {seq}: {e}"));
        }
    }
    assert_eq!(rows_of(&follower), rows_of(&leader));

    // Follower moves its own copy to warm while the leader runs
    // DELETE + UPDATE; the follower applies those records against the
    // moving partition.
    let mover_engine = Arc::clone(&follower);
    let mover = std::thread::spawn(move || {
        mover_engine.execute("MOVE PARTITION '2026-12-11' TO TIER warm")
    });
    std::thread::sleep(Duration::from_millis(100));
    ok(&leader, "DELETE FROM trades WHERE qty % 7 = 0");
    ok(&leader, "UPDATE trades SET px = px + 1.0 WHERE qty % 5 = 0");
    let after_seq = lstate.applied_seq();
    let mut applied = 0usize;
    for seq in seed_seq + 1..=after_seq {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            follower
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("follower apply seq {seq} during move: {e}"));
            applied += 1;
        }
    }
    assert!(
        applied >= 2,
        "expected delete/update records, applied {applied}"
    );
    let move_res = mover.join().expect("mover thread");
    assert!(move_res.is_ok(), "follower move failed: {move_res:?}");
    assert!(
        follower
            .replication()
            .and_then(|s| s.apply_poison())
            .is_none(),
        "follower must not be poisoned by apply racing MOVE"
    );
    assert_eq!(rows_of(&follower), rows_of(&leader));
    assert_eq!(count_of(&follower), count_of(&leader));
    assert_eq!(tier_of_date(&follower, "2026.12.11"), "warm");
    assert!(follower_warm.join("2026.12.11").join("trades").is_dir());
    assert!(
        !follower_hot.join("2026.12.11").exists(),
        "follower hot source must be gone after move"
    );
    drop(fstate);
}

fn soak_tiered_64_writers(
    per_writer: Option<usize>,
    duration: Duration,
    throttle_long: bool,
) -> (i64, i64, Vec<i64>) {
    use std::sync::atomic::AtomicI64;
    const WRITERS: usize = 64;
    const READERS: usize = 4;
    const SEED_ROWS: i64 = 200;
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = Arc::new(
        Engine::open_with_options(
            &hot,
            EngineOptions {
                tiers: vec![("warm".to_string(), warm.clone())],
                tier_move_rate_bytes_per_sec: 2_000_000,
                ..Default::default()
            },
        )
        .expect("open tiered engine"),
    );
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, SEED_ROWS as usize, 0);

    let stop = Arc::new(AtomicBool::new(false));
    let next_qty = Arc::new(AtomicI64::new(1_000_000));
    let mut writers = Vec::with_capacity(WRITERS);
    for t in 0..WRITERS {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        let next_qty = Arc::clone(&next_qty);
        writers.push(std::thread::spawn(move || -> Result<usize, String> {
            let mut done = 0usize;
            loop {
                if let Some(limit) = per_writer {
                    if done >= limit {
                        break;
                    }
                } else if stop.load(Ordering::Relaxed) {
                    break;
                }
                let qty = next_qty.fetch_add(1, Ordering::SeqCst);
                engine
                    .execute(&format!(
                        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'W{t}', 1.5, {qty})"
                    ))
                    .map_err(|e| format!("writer {t} insert qty {qty}: {e}"))?;
                done += 1;
                if throttle_long {
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
            Ok(done)
        }));
    }

    let mover = {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || -> Result<(), String> {
            let mut i = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let target = if i.is_multiple_of(2) { "warm" } else { "hot" };
                engine
                    .execute(&format!("MOVE PARTITION '2026-12-11' TO TIER {target}"))
                    .map_err(|e| format!("mover iter {i} -> {target}: {e}"))?;
                i += 1;
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(())
        })
    };
    let mut readers = Vec::with_capacity(READERS);
    for r in 0..READERS {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        readers.push(std::thread::spawn(move || -> Result<(), String> {
            while !stop.load(Ordering::Relaxed) {
                let rows = match engine
                    .execute("SELECT COUNT(*), COUNT(qty), COUNT(px), COUNT(sym) FROM trades")
                {
                    Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
                    Ok(other) => return Err(format!("reader {r} unexpected result {other:?}")),
                    Err(e) => return Err(format!("reader {r} query: {e}")),
                };
                let vals: Vec<i64> = rows[0]
                    .iter()
                    .map(|v| {
                        v.as_deref()
                            .unwrap_or("")
                            .parse::<i64>()
                            .map_err(|e| format!("reader {r} parse {v:?}: {e}"))
                    })
                    .collect::<Result<_, _>>()?;
                if vals.iter().any(|&n| n != vals[0]) {
                    return Err(format!("reader {r} column counts disagree: {vals:?}"));
                }
                let seed_rows = match engine.execute("SELECT COUNT(*) FROM trades WHERE qty < 200")
                {
                    Ok(QueryResult::Rows(rs)) => rs.to_text_rows()[0][0]
                        .as_deref()
                        .unwrap_or("")
                        .parse::<i64>()
                        .map_err(|e| format!("reader {r} seed parse: {e}"))?,
                    Ok(other) => return Err(format!("reader {r} seed query result {other:?}")),
                    Err(e) => return Err(format!("reader {r} seed query: {e}")),
                };
                if seed_rows != SEED_ROWS {
                    return Err(format!(
                        "reader {r} saw {seed_rows} seed rows during move, want {SEED_ROWS}"
                    ));
                }
                if vals[0] < SEED_ROWS {
                    return Err(format!("reader {r} saw dropped rows: {}", vals[0]));
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        }));
    }

    let mut total_inserted = 0i64;
    if per_writer.is_some() {
        for w in writers {
            let n = w
                .join()
                .expect("writer thread")
                .unwrap_or_else(|e| panic!("{e}"));
            total_inserted += n as i64;
        }
        stop.store(true, Ordering::Relaxed);
    } else {
        std::thread::sleep(duration);
        stop.store(true, Ordering::Relaxed);
        for w in writers {
            let n = w
                .join()
                .expect("writer thread")
                .unwrap_or_else(|e| panic!("{e}"));
            total_inserted += n as i64;
        }
    }
    mover
        .join()
        .expect("mover thread")
        .unwrap_or_else(|e| panic!("{e}"));
    for r in readers {
        r.join()
            .expect("reader thread")
            .unwrap_or_else(|e| panic!("{e}"));
    }

    let expected_total = SEED_ROWS + total_inserted;
    let counts = text_rows(
        &engine,
        "SELECT COUNT(*), COUNT(qty), COUNT(px), COUNT(sym) FROM trades",
    );
    let expected_s = expected_total.to_string();
    assert_eq!(
        counts[0],
        vec![Some(expected_s); 4],
        "final column counts must equal seed + acknowledged writer rows"
    );
    let qty_rows = text_rows(&engine, "SELECT qty FROM trades ORDER BY qty");
    let qtys: Vec<i64> = qty_rows
        .into_iter()
        .map(|r| {
            r[0].as_deref()
                .expect("qty")
                .parse::<i64>()
                .expect("numeric")
        })
        .collect();
    if per_writer.is_some() {
        let mut expected: Vec<i64> = (0..SEED_ROWS).collect();
        expected.extend(1_000_000..1_000_000 + total_inserted);
        assert_eq!(qtys, expected, "row set diverged from the model");
    } else {
        assert_eq!(qtys.len() as i64, expected_total);
        if total_inserted > 0 {
            assert_eq!(*qtys.get(SEED_ROWS as usize).unwrap(), 1_000_000);
            assert_eq!(*qtys.last().unwrap(), 999_999 + total_inserted);
        }
    }
    // Leave the partition in a known tier and verify exactly one copy.
    ok(&engine, "MOVE PARTITION '2026-12-11' TO TIER warm");
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
    assert!(warm.join("2026.12.11").join("trades").is_dir());
    assert!(!hot.join("2026.12.11").exists());
    assert!(journal_files(&hot).is_empty());
    (expected_total, total_inserted, qtys)
}

#[test]
fn soak_64_writers_moves_readers_match_model() {
    let (total, inserted, _) = soak_tiered_64_writers(Some(4), Duration::ZERO, false);
    assert_eq!(inserted, 64 * 4);
    assert_eq!(total, 200 + 64 * 4);
}

/// Regression (ABBA deadlock): a catalog writer holds the table lock
/// while `begin_write` waits on a move's finalization fence, and the
/// mover's buffer-drop hook used to take that same table lock from
/// inside the fence — both sides wedged (the soak/h1/r1 hangers).
/// The hook now drops the cached writer via the writer-cache lock
/// only. Writers run until the mover finishes its fixed move count;
/// the joins run under a timeout so a regression fails fast instead
/// of hanging the suite.
#[test]
fn fenced_writers_and_move_finalization_do_not_deadlock() {
    use std::sync::atomic::AtomicI64;
    const WRITERS: usize = 32;
    const MOVES: usize = 40;
    const SEED_ROWS: usize = 200;
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = Arc::new(
        Engine::open_with_options(
            &hot,
            EngineOptions {
                tiers: vec![("warm".to_string(), warm.clone())],
                tier_move_rate_bytes_per_sec: 2_000_000,
                ..Default::default()
            },
        )
        .expect("open tiered engine"),
    );
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, SEED_ROWS, 0);

    let stop = Arc::new(AtomicBool::new(false));
    let next_qty = Arc::new(AtomicI64::new(1_000_000));
    let inserted = Arc::new(AtomicUsize::new(0));
    // Bounded total data: writers stop claiming rows at ROW_CAP.
    // With unbounded writers the tree grows by exactly the bytes
    // inserted during each rate-limited (2 MB/s) full copy, so
    // successive copy sizes multiply (measured in release:
    // 8.6 KB -> 40 MB by move 21) and the fixed move count cannot
    // finish in any timeout — a throughput feedback loop, not a
    // fence wait (the finalization drain itself is immediate; see
    // the registry gate tests in src/tiering.rs). The cap keeps
    // total copy work deterministic while writers still race
    // every finalization until it is reached.
    const ROW_CAP: i64 = 8192;
    let mut writers = Vec::with_capacity(WRITERS);
    for t in 0..WRITERS {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        let next_qty = Arc::clone(&next_qty);
        let inserted = Arc::clone(&inserted);
        writers.push(std::thread::spawn(move || -> Result<(), String> {
            while !stop.load(Ordering::Relaxed) {
                let qty = next_qty.fetch_add(1, Ordering::SeqCst);
                if qty >= 1_000_000 + ROW_CAP {
                    break;
                }
                engine
                    .execute(&format!(
                        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'W{t}', 1.5, {qty})"
                    ))
                    .map_err(|e| format!("writer {t} insert qty {qty}: {e}"))?;
                inserted.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }));
    }
    let mover = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || -> Result<usize, String> {
            let mut i = 0usize;
            while i < MOVES {
                let target = if i.is_multiple_of(2) { "warm" } else { "hot" };
                engine
                    .execute(&format!("MOVE PARTITION '2026-12-11' TO TIER {target}"))
                    .map_err(|e| format!("mover iter {i} -> {target}: {e}"))?;
                i += 1;
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(i)
        })
    };

    // Join under a timeout: a fence/table-lock ABBA regression must
    // fail this test, not hang the whole suite. The mover leads (it
    // stops on its own after MOVES); writers stop once it lands.
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut first_err: Option<String> = None;
        let mut moves = 0usize;
        match mover.join() {
            Ok(Ok(n)) => moves = n,
            Ok(Err(e)) => first_err = Some(e),
            Err(_) => first_err = Some("mover thread panicked".to_string()),
        }
        stop.store(true, Ordering::SeqCst);
        for w in writers {
            match w.join() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
                Err(_) => {
                    if first_err.is_none() {
                        first_err = Some("writer thread panicked".to_string());
                    }
                }
            }
        }
        let _ = tx.send((moves, inserted.load(Ordering::SeqCst), first_err));
    });
    let (moves, n_inserted, first_err) = rx
        .recv_timeout(Duration::from_secs(90))
        .expect("writers + mover wedged for 90s: finalization-fence deadlock regression");
    assert!(first_err.is_none(), "concurrent run failed: {first_err:?}");
    assert_eq!(moves, MOVES);
    assert!(n_inserted > 0, "writers must insert while moves run");
    assert_eq!(
        count_of(&engine),
        (SEED_ROWS + n_inserted) as i64,
        "every fenced insert must land exactly once"
    );
}

/// Starvation bound at engine level: with writers inserting
/// continuously (unbounded until stopped), a MOVE completes well
/// within a fixed bound — writers arriving during finalization
/// queue and resume after, in-flight writers drain. The count
/// assertion proves no acknowledged write was lost or duplicated.
#[test]
fn move_completes_under_continuous_writers() {
    use std::sync::atomic::AtomicI64;
    const WRITERS: usize = 8;
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = Arc::new(tiered_engine(&hot, &[("warm".to_string(), warm.clone())]));
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 100, 0);

    let stop = Arc::new(AtomicBool::new(false));
    let next_qty = Arc::new(AtomicI64::new(2_000_000));
    let inserted = Arc::new(AtomicUsize::new(0));
    let mut writers = Vec::with_capacity(WRITERS);
    for t in 0..WRITERS {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        let next_qty = Arc::clone(&next_qty);
        let inserted = Arc::clone(&inserted);
        writers.push(std::thread::spawn(move || -> Result<(), String> {
            while !stop.load(Ordering::Relaxed) {
                let qty = next_qty.fetch_add(1, Ordering::SeqCst);
                engine
                    .execute(&format!(
                        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'S{t}', 1.5, {qty})"
                    ))
                    .map_err(|e| format!("writer {t} qty {qty}: {e}"))?;
                inserted.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }));
    }
    // Wait until writers are demonstrably running before moving.
    let deadline = Instant::now() + Duration::from_secs(10);
    while inserted.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline, "writers never inserted");
        std::thread::sleep(Duration::from_millis(1));
    }
    let (tx, rx) = std::sync::mpsc::channel();
    let mover = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            let r = engine
                .execute("MOVE PARTITION '2026-12-11' TO TIER warm")
                .map(|_| ())
                .map_err(|e| e.to_string());
            let _ = tx.send(r);
        })
    };
    let move_result = rx
        .recv_timeout(Duration::from_secs(30))
        .expect("MOVE under continuous writers exceeded its 30s bound");
    move_result.expect("MOVE under continuous writers must succeed");
    stop.store(true, Ordering::SeqCst);
    mover.join().expect("mover thread");
    let mut first_err: Option<String> = None;
    for w in writers {
        if let Err(e) = w.join().expect("writer thread") {
            if first_err.is_none() {
                first_err = Some(e);
            }
        }
    }
    assert!(first_err.is_none(), "writer failed: {first_err:?}");
    let n = inserted.load(Ordering::SeqCst);
    assert!(n > 0, "writers must have inserted during the move");
    assert_eq!(
        count_of(&engine),
        (100 + n) as i64,
        "every acknowledged insert must land exactly once"
    );
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
}

/// Deterministic finalize-check abort: a denial inside the
/// finalization fence fails the move before catch-up/switch,
/// leaving the date in its source tier with no journal/staging
/// residue and every row readable; a following unguarded move
/// succeeds. This is the mechanism that closes the gate/move
/// TOCTOU (a foreign table gaining rows on the date during the
/// copy is re-checked inside the fence, where the writer set is
/// stable).
#[test]
fn finalize_check_denial_aborts_move_cleanly() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = Arc::new(tiered_engine(&hot, &[("warm".to_string(), warm.clone())]));
    ok(&engine, CREATE);
    seed(&engine, "2026-12-11", 0, 10, 0);
    let date = Date::new(2026, 12, 11).unwrap();
    let registry = engine.tier_registry().expect("tier registry");
    let deny: &(dyn Fn(Date) -> Result<(), esuyo_tsdb::Error> + Send + Sync) = &|_| {
        Err(esuyo_tsdb::Error::PermissionDenied(
            "finalize check denied".to_string(),
        ))
    };
    let opts = MoveOptions {
        rate_bytes_per_sec: 0,
        pin_wait: Duration::from_millis(20),
        finalize_check: Some(deny),
    };
    let err = registry
        .move_date(date, "warm", opts)
        .expect_err("finalize-check denial must abort the move");
    assert!(
        err.to_string().contains("finalize check denied"),
        "denial must surface: {err}"
    );
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "hot");
    assert!(hot.join("2026.12.11").is_dir(), "source copy must remain");
    assert!(
        !warm.join("2026.12.11").exists(),
        "no target copy may appear"
    );
    assert!(
        journal_files(&hot).is_empty(),
        "journal must be cleaned: {:?}",
        journal_files(&hot)
    );
    let staging = warm.join(".tier-staging");
    assert!(
        !staging.exists()
            || fs::read_dir(&staging)
                .map(|mut d| d.next().is_none())
                .unwrap_or(true),
        "staging must be cleaned"
    );
    assert_eq!(count_of(&engine), 10);
    // Unguarded retry succeeds and lands exactly one copy.
    let outcome = registry
        .move_date(date, "warm", MoveOptions::default())
        .expect("unguarded move after denial");
    assert!(!outcome.already_there);
    assert_eq!(tier_of_date(&engine, "2026.12.11"), "warm");
    assert_eq!(count_of(&engine), 10);
}

#[test]
#[ignore = "10-minute 64-writer/reader/MOVE soak (set ESUYO_TIER_SOAK_SECS to shorten)"]
fn soak_64_writers_moves_readers_10min() {
    let secs: u64 = std::env::var("ESUYO_TIER_SOAK_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(600);
    let (total, inserted, _) = soak_tiered_64_writers(None, Duration::from_secs(secs), true);
    assert_eq!(total, 200 + inserted);
    assert!(inserted > 0, "soak must insert rows");
}

// ---------------------------------------------------------------------------
// Raft failover with a real process kill (-9) during a tier MOVE
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
struct RaftTestNode {
    id: u64,
    pg: u16,
    raft: u16,
    data: PathBuf,
    warm: PathBuf,
    log: PathBuf,
    child: Option<std::process::Child>,
}

#[cfg(feature = "server")]
impl RaftTestNode {
    fn new(id: u64, pg: u16, raft: u16, data: PathBuf, warm: PathBuf) -> Self {
        RaftTestNode {
            id,
            pg,
            raft,
            log: data.with_extension("log"),
            data,
            warm,
            child: None,
        }
    }

    fn args(&self, peers: &[(u64, u16, u16)], secret: &Path) -> Vec<String> {
        let mut args = vec![
            "--data-dir".to_string(),
            self.data.to_string_lossy().into_owned(),
            "--listen".to_string(),
            format!("127.0.0.1:{}", self.pg),
            "--auth".to_string(),
            "trust".to_string(),
            "--tier".to_string(),
            format!("warm={}", self.warm.display()),
            "--tier-move-rate-bytes-per-sec".to_string(),
            "4000".to_string(),
            "--raft-id".to_string(),
            self.id.to_string(),
            "--raft-listen".to_string(),
            format!("127.0.0.1:{}", self.raft),
            "--raft-election-timeout-ms".to_string(),
            "500-1000".to_string(),
            "--raft-read-mode".to_string(),
            "readindex".to_string(),
            "--cluster-secret-file".to_string(),
            secret.to_string_lossy().into_owned(),
            "--wal-sync".to_string(),
            "batch".to_string(),
        ];
        for &(id, pg, raft) in peers {
            args.push("--raft-peer".to_string());
            args.push(format!("{id}=127.0.0.1:{pg}@127.0.0.1:{raft}"));
        }
        args
    }

    fn start(&mut self, peers: &[(u64, u16, u16)], secret: &Path) {
        use std::process::{Command, Stdio};
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)
            .expect("node log");
        let child = Command::new(env!("CARGO_BIN_EXE_esuyo-server"))
            .args(self.args(peers, secret))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(log))
            .spawn()
            .expect("spawn esuyo-server");
        self.child = Some(child);
    }

    fn kill_hard(&mut self) {
        if let Some(mut child) = self.child.take() {
            // std Child::kill sends SIGKILL on Unix (kill -9 semantics).
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[cfg(feature = "server")]
impl Drop for RaftTestNode {
    fn drop(&mut self) {
        self.kill_hard();
    }
}

#[cfg(feature = "server")]
async fn raft_pg_connect(port: u16, deadline: Instant) -> tokio_postgres::Client {
    use tokio_postgres::{Config, NoTls};
    loop {
        let mut cfg = Config::new();
        cfg.host("127.0.0.1")
            .port(port)
            .user("esuyo")
            .dbname("esuyo");
        match tokio::time::timeout(Duration::from_millis(500), cfg.connect(NoTls)).await {
            Ok(Ok((client, connection))) => {
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                return client;
            }
            Ok(Err(e)) => {
                if Instant::now() >= deadline {
                    panic!("connect 127.0.0.1:{port} failed: {e}");
                }
            }
            Err(_) => {
                if Instant::now() >= deadline {
                    panic!("connect 127.0.0.1:{port} timed out");
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(feature = "server")]
async fn raft_query_i64(client: &tokio_postgres::Client, sql: &str) -> Result<Vec<i64>, String> {
    let rows = client.query(sql, &[]).await.map_err(|e| e.to_string())?;
    rows.iter()
        .map(|r| r.try_get::<_, i64>(0).map_err(|e| e.to_string()))
        .collect()
}

#[cfg(feature = "server")]
async fn raft_count(client: &tokio_postgres::Client, table: &str) -> Result<i64, String> {
    let sql = format!("SELECT COUNT(*) FROM {table}");
    let v = raft_query_i64(client, &sql).await?;
    v.first().copied().ok_or_else(|| "empty count".to_string())
}

#[cfg(feature = "server")]
fn raft_node_logs(nodes: &[RaftTestNode]) -> String {
    nodes
        .iter()
        .map(|n| {
            format!(
                "--- node {} ({}) ---\n{}",
                n.id,
                n.log.display(),
                fs::read_to_string(&n.log).unwrap_or_default()
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_failover_mid_move_process_kill_is_single_tier_and_converges() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let secret = tmp.path().join("raft-secret.txt");
    fs::write(&secret, b"tiering-raft-failover-secret\n").expect("secret");

    let mut ports: Vec<u16> = Vec::new();
    while ports.len() < 6 {
        let p = free_port();
        if !ports.contains(&p) {
            ports.push(p);
        }
    }
    let peers: Vec<(u64, u16, u16)> = (0..3)
        .map(|i| ((i + 1) as u64, ports[i], ports[3 + i]))
        .collect();
    let mut nodes: Vec<RaftTestNode> = (0..3)
        .map(|i| {
            RaftTestNode::new(
                (i + 1) as u64,
                ports[i],
                ports[3 + i],
                tmp.path().join(format!("node{}", i + 1)),
                tmp.path().join(format!("node{}-warm", i + 1)),
            )
        })
        .collect();
    for n in nodes.iter_mut() {
        n.start(&peers, &secret);
    }

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut clients: Vec<Option<tokio_postgres::Client>> = Vec::new();
    for n in &nodes {
        clients.push(Some(raft_pg_connect(n.pg, deadline).await));
    }

    // Find the Raft leader by asking each node to create the table; only
    // the leader accepts writes (followers fail fast, nothing changes).
    let create_sql = "CREATE TABLE trades (ts TIMESTAMP, n LONG)";
    let leader = loop {
        let mut found = None;
        for (i, c) in clients.iter().enumerate() {
            let Some(c) = c else { continue };
            match c.batch_execute(create_sql).await {
                Ok(_) => {
                    found = Some(i);
                    break;
                }
                Err(e) => {
                    if e.to_string().to_lowercase().contains("already exists") {
                        found = Some(i);
                        break;
                    }
                }
            }
        }
        if let Some(i) = found {
            break i;
        }
        if Instant::now() >= deadline {
            panic!(
                "no Raft leader accepted CREATE TABLE within 60s:\n{}",
                raft_node_logs(&nodes)
            );
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    };

    // Seed 2000 rows on the leader (batches of 200).
    for chunk in 0..10 {
        let mut values = String::new();
        for j in 0..200 {
            let n = chunk * 200 + j;
            if !values.is_empty() {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-11 10:{:02}:{:02}', {})",
                (n / 60) % 60,
                n % 60,
                n
            ));
        }
        let sql = format!("INSERT INTO trades VALUES {values}");
        let mut ok = false;
        for _ in 0..100 {
            match clients[leader].as_ref().unwrap().batch_execute(&sql).await {
                Ok(_) => {
                    ok = true;
                    break;
                }
                Err(e) if e.to_string().to_lowercase().contains("not leader") => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("seed insert failed: {e}"),
            }
        }
        assert!(ok, "leader never accepted seed chunk {chunk}");
    }
    let deadline_seed = Instant::now() + Duration::from_secs(60);
    loop {
        let mut all = true;
        for c in clients.iter() {
            match raft_count(c.as_ref().unwrap(), "trades").await {
                Ok(2000) => {}
                _ => all = false,
            }
        }
        if all {
            break;
        }
        assert!(
            Instant::now() < deadline_seed,
            "replicas never converged on 2000 seed rows:\n{}",
            raft_node_logs(&nodes)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Start a rate-limited MOVE on the leader (32 KB partition at 4 KB/s
    // -> several seconds), then kill -9 the leader process mid-copy.
    let leader_port = nodes[leader].pg;
    let move_task = tokio::spawn(async move {
        let deadline = Instant::now() + Duration::from_secs(20);
        let c = raft_pg_connect(leader_port, deadline).await;
        c.simple_query("MOVE PARTITION '2026-12-11' TO TIER warm")
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !move_task.is_finished(),
        "rate-limited MOVE finished before the kill; test could not hit mid-copy:\n{}",
        raft_node_logs(&nodes)
    );
    nodes[leader].kill_hard();
    clients[leader] = None;
    let _ = tokio::time::timeout(Duration::from_secs(10), move_task).await;

    // Elect a new leader among the two survivors and write a row there.
    let survivors: Vec<usize> = (0..3).filter(|&i| i != leader).collect();
    let failover_deadline = Instant::now() + Duration::from_secs(60);
    let new_leader = 'find: loop {
        for &i in &survivors {
            let Some(c) = &clients[i] else { continue };
            let probe_ok = c
                .batch_execute("CREATE TABLE IF NOT EXISTS leader_probe (ts TIMESTAMP)")
                .await
                .is_ok();
            if !probe_ok {
                continue;
            }
            if c.batch_execute("INSERT INTO trades VALUES ('2026-12-11 11:00:00', 9999)")
                .await
                .is_ok()
            {
                break 'find i;
            }
        }
        if Instant::now() >= failover_deadline {
            panic!(
                "no new leader elected/writable within 60s after killing node {}:\n{}",
                nodes[leader].id,
                raft_node_logs(&nodes)
            );
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    };
    assert_ne!(new_leader, leader);

    // Both survivors converge on the original rows + the new row.
    let conv_deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut counts = Vec::new();
        for &i in &survivors {
            counts.push(
                raft_count(clients[i].as_ref().unwrap(), "trades")
                    .await
                    .unwrap_or(-1),
            );
        }
        if counts == vec![2001, 2001] {
            break;
        }
        assert!(
            Instant::now() < conv_deadline,
            "survivors did not converge on 2001 rows ({counts:?}):\n{}",
            raft_node_logs(&nodes)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Restart the killed node from its on-disk state: recovery must settle
    // the interrupted MOVE to exactly one tier and Raft must catch it up.
    nodes[leader].start(&peers, &secret);
    let restarted_client =
        raft_pg_connect(nodes[leader].pg, Instant::now() + Duration::from_secs(60)).await;
    clients[leader] = Some(restarted_client);
    let expected: Vec<i64> = (0..2000).chain(std::iter::once(9999)).collect();
    let catchup_deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut done = true;
        for c in clients.iter() {
            let vals = raft_query_i64(c.as_ref().unwrap(), "SELECT n FROM trades ORDER BY n")
                .await
                .unwrap_or_default();
            if vals != expected {
                done = false;
                break;
            }
        }
        if done {
            break;
        }
        assert!(
            Instant::now() < catchup_deadline,
            "restarted node did not converge on identical contents:\n{}",
            raft_node_logs(&nodes)
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    for n in &nodes {
        let hot_date = n.data.join("2026.12.11").join("trades");
        let warm_date = n.warm.join("2026.12.11").join("trades");
        assert_ne!(
            hot_date.is_dir(),
            warm_date.is_dir(),
            "node {} partition must exist in exactly one tier (hot={}, warm={})",
            n.id,
            hot_date.is_dir(),
            warm_date.is_dir()
        );
        assert!(
            journal_files(&n.data).is_empty(),
            "node {} still has a move journal after recovery",
            n.id
        );
        assert_eq!(
            staging_entries(&n.warm),
            0,
            "node {} still has staging leftovers after recovery",
            n.id
        );
    }
    // The killed leader was mid-BEGIN (no COMMIT): recovery rolls the move
    // back to hot, so the write added by the new leader lands in hot too.
    assert!(
        nodes[leader]
            .data
            .join("2026.12.11")
            .join("trades")
            .is_dir(),
        "killed leader must roll an uncommitted MOVE back to hot"
    );
    assert!(
        !nodes[leader].warm.join("2026.12.11").exists(),
        "killed leader must not leave a destination partition in warm"
    );

    for n in nodes.iter_mut() {
        n.kill_hard();
    }
}

/// Tier statements must enforce the same owner/superuser rules as
/// planner-checked DDL (42501), even though they run ahead of the
/// planner: SHOW TIERS / SET TIER POLICY superuser-only, MOVE
/// PARTITION owner-of-every-table-in-the-date, MOVE OLDER THAN with
/// TABLE owner of that table, unfiltered MOVE OLDER THAN superuser.
/// The pg_tier_partitions view follows the SHOW TIERS rule.
#[test]
fn tier_statements_enforce_privileges() {
    use esuyo_tsdb::Error;

    let tmp = tempfile::tempdir().expect("tempdir");
    let hot = tmp.path().join("hot");
    let warm = tmp.path().join("warm");
    let engine = tiered_engine(&hot, &[("warm".to_string(), warm.clone())]);

    ok(
        &engine,
        "CREATE ROLE lowuser LOGIN PASSWORD 'Str0ng!Passw0rd'",
    );
    ok(
        &engine,
        "CREATE ROLE owner2 LOGIN PASSWORD 'Str0ng!Passw0rd'",
    );
    ok(
        &engine,
        "CREATE ROLE admin2 SUPERUSER LOGIN PASSWORD 'Str0ng!Passw0rd'",
    );
    // Since PostgreSQL 15 semantics (main), a plain role needs CREATE
    // on schema public to create tables.
    ok(&engine, "GRANT CREATE ON SCHEMA public TO owner2");

    // Bootstrap-owned table on its own date; owner2-owned table on
    // a different date (sole table of that partition).
    let d_trades = days_ago_literal(3);
    let d_t2 = days_ago_literal(5);
    ok(&engine, CREATE);
    seed(&engine, &d_trades, 0, 10, 0);
    let owner2 = 9301u64;
    engine
        .execute_as_user(
            "CREATE TABLE t2 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
            owner2,
            "owner2",
        )
        .expect("owner2 creates t2");
    engine
        .execute_as_user(
            &format!("INSERT INTO t2 VALUES ('{d_t2} 10:00:00', 'S0', 1.0, 7)"),
            owner2,
            "owner2",
        )
        .expect("owner2 seeds t2");
    ok(&engine, "GRANT SELECT ON trades TO lowuser");
    ok(&engine, "GRANT SELECT ON t2 TO lowuser");

    let denied = |sid: u64, user: &str, sql: &str| {
        let res = engine.execute_as_user(sql, sid, user);
        assert!(
            matches!(&res, Err(Error::PermissionDenied(m)) if m.contains("superuser") || m.contains("owner")),
            "{user} must be refused (42501) for {sql:?}, got {res:?}"
        );
    };

    // SELECT-only role: every tier statement refused, layout intact.
    let low = 9302u64;
    for sql in [
        "SHOW TIERS",
        "SET TIER POLICY warm AFTER '30 days'",
        &format!("MOVE PARTITION '{d_trades}' TO TIER warm"),
        &format!("MOVE PARTITION '{d_t2}' TO TIER warm"),
        "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER warm TABLE trades",
        "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER warm TABLE t2",
        "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER warm",
    ] {
        denied(low, "lowuser", sql);
    }
    // Control: ordinary DDL is refused the same way.
    denied(low, "lowuser", "ALTER TABLE trades ADD COLUMN zctrl LONG");
    // The view discloses nothing to a non-superuser.
    match engine
        .execute_as_user("SELECT partition FROM pg_tier_partitions", low, "lowuser")
        .expect("view select runs")
    {
        QueryResult::Rows(rs) => {
            assert!(
                rs.to_text_rows().is_empty(),
                "lowuser must see no tier rows"
            )
        }
        other => panic!("expected rows, got {other:?}"),
    }
    assert_eq!(tier_of_date(&engine, &days_ago_dir(3)), "hot");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(5)), "hot");

    // Non-superuser owner of t2 only: global statements and the
    // other owner's date refused; own date/table allowed.
    denied(owner2, "owner2", "SHOW TIERS");
    denied(owner2, "owner2", "SET TIER POLICY warm AFTER '30 days'");
    denied(
        owner2,
        "owner2",
        &format!("MOVE PARTITION '{d_trades}' TO TIER warm"),
    );
    denied(
        owner2,
        "owner2",
        "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER warm TABLE trades",
    );
    denied(
        owner2,
        "owner2",
        "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER warm",
    );
    engine
        .execute_as_user(
            &format!("MOVE PARTITION '{d_t2}' TO TIER warm"),
            owner2,
            "owner2",
        )
        .expect("owner2 moves its sole-table partition");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(5)), "warm");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(3)), "hot");
    engine
        .execute_as_user(
            "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER hot TABLE t2",
            owner2,
            "owner2",
        )
        .expect("owner2 moves its own table back to hot");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(5)), "hot");

    // Shared date: owner2 owns `mine` on the bootstrap-owned trades
    // date (whole-date placement moves every table on that date), so
    // the TABLE-filtered form must refuse exactly like MOVE PARTITION
    // and leave the date hot with both tables' files under the hot
    // root. Superuser keeps the escape hatch (below).
    engine
        .execute_as_user(
            "CREATE TABLE mine (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
            owner2,
            "owner2",
        )
        .expect("owner2 creates mine");
    engine
        .execute_as_user(
            &format!("INSERT INTO mine VALUES ('{d_trades} 12:00:00', 'S9', 3.0, 1)"),
            owner2,
            "owner2",
        )
        .expect("owner2 seeds the shared date");
    denied(
        owner2,
        "owner2",
        "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER warm TABLE mine",
    );
    assert_eq!(tier_of_date(&engine, &days_ago_dir(3)), "hot");
    let hot_date = hot.join(days_ago_dir(3));
    let hot_names: Vec<String> = fs::read_dir(&hot_date)
        .expect("hot date dir")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        hot_names.iter().any(|n| n == "trades") && hot_names.iter().any(|n| n == "mine"),
        "both tables' files must stay under the hot root, got {hot_names:?}"
    );
    assert!(
        !warm.join(days_ago_dir(3)).join("trades").exists()
            && !warm.join(days_ago_dir(3)).join("mine").exists(),
        "no shared-date files may appear under the warm root"
    );

    // Superuser role (and the bootstrap owner): everything allowed.
    let adm = 9303u64;
    engine
        .execute_as_user("SHOW TIERS", adm, "admin2")
        .expect("superuser SHOW TIERS");
    engine
        .execute_as_user("SET TIER POLICY warm AFTER '30 days'", adm, "admin2")
        .expect("superuser SET TIER POLICY");
    engine
        .execute_as_user(
            "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER warm TABLE mine",
            adm,
            "admin2",
        )
        .expect("superuser TABLE-filtered MOVE OLDER THAN");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(3)), "warm");
    engine
        .execute_as_user(
            &format!("MOVE PARTITION '{d_trades}' TO TIER warm"),
            adm,
            "admin2",
        )
        .expect("superuser MOVE PARTITION");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(3)), "warm");
    engine
        .execute_as_user(
            "MOVE PARTITIONS OLDER THAN INTERVAL '0 days' TO TIER warm",
            adm,
            "admin2",
        )
        .expect("superuser unfiltered MOVE OLDER THAN");
    assert_eq!(tier_of_date(&engine, &days_ago_dir(5)), "warm");
}
