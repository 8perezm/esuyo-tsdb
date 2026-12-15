//! Storage tiering (hot/warm/cold directory tiers): crash-safe
//! two-phase partition moves, node-local placement, policy mover,
//! introspection, backup/snapshot collapse, and replication
//! isolation. See `docs/USER-GUIDE.md` (tiering) and `src/tiering.rs`.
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
};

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

    // Unknown tier / unknown partition are loud errors, not silent no-ops.
    let err = engine
        .execute("MOVE PARTITION '2026-12-11' TO TIER nope")
        .expect_err("unknown tier must fail");
    assert!(err.to_string().contains("nope"), "{err}");
    assert!(engine
        .execute("MOVE PARTITION '1999-01-01' TO TIER warm")
        .is_err());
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
    // COMMIT point, roll forward after it).
    let engine = tiered_engine(&hot, &tiers);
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
    crash_case(TIER_FAULT_AFTER_BEGIN, "hot");
    crash_case(TIER_FAULT_MID_COPY, "hot");
    crash_case(TIER_FAULT_AFTER_COPY, "hot");
    crash_case(TIER_FAULT_AFTER_DST_RENAME, "hot");
    // At/after the COMMIT point: roll forward to warm.
    crash_case(TIER_FAULT_AFTER_COMMIT, "warm");
    crash_case(TIER_FAULT_AFTER_SWITCH, "warm");
    crash_case(TIER_FAULT_AFTER_SRC_DELETE, "warm");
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
    let deadline = Instant::now() + Duration::from_secs(10);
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
    std::thread::sleep(Duration::from_millis(150));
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
                let target = if i % 2 == 0 { "warm" } else { "hot" };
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
