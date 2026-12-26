//! #480: a SELECT racing a background vacuum/compress/seal publish must
//! read ONE pinned generation per partition for its whole duration —
//! never mixed rows across generations/partitions and never a
//! missing-column-file error caused by the concurrent publish.
//!
//! Deterministic arms freeze the reader right after grouped snapshot
//! acquisition (`arm_snapshot_pause_for`) while the publish flips and
//! cleans up in that window; background arms additionally park the bg
//! worker just before its publish (`bg_*::set_pause_for_root`) so the
//! flip lands entirely inside the reader's paused window. The settled
//! logical rows are generation-independent (tombstones/overlays are
//! pinned with the snapshot), so every arm must return exactly the
//! baseline rows. A parallel immediate-read loop (no hooks) covers the
//! acquisition window itself: replay a follower WAL and SELECT at once.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    arm_snapshot_pause_for, release_snapshot_pause, snapshot_pause_reached, Engine, EngineOptions,
    QueryResult, ReplConfig, ReplMode, ReplState,
};

// Pause hooks are process-global; serialize the arms in this binary.
static PAUSE_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

const SELECT_SQL: &str = "SELECT id, sym, px, qty FROM t ORDER BY id";

fn wait_snapshot_pause(what: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !snapshot_pause_reached() {
        assert!(
            Instant::now() < deadline,
            "{what}: snapshot pause not reached"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn rows_of(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("select") {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn t_rows(engine: &Engine) -> Vec<Vec<Option<String>>> {
    rows_of(engine, SELECT_SQL)
}

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn repl_engine(
    root: &Path,
    mode: ReplMode,
    role: Role,
    node: &str,
) -> (Arc<Engine>, Arc<ReplState>) {
    std::fs::create_dir_all(root).expect("root dir");
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            mode,
            node_id: node.to_string(),
            initial_role: Some(role),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(role);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
}

fn settle_engine(root: &Path) {
    esuyo_tsdb::bg_vacuum::wait_all_settled(root);
    esuyo_tsdb::bg_compress::wait_all_settled(root);
    esuyo_tsdb::bg_seal::wait_all_settled(root);
}

fn seed_t(engine: &Engine, total: u64, per_batch: u64) {
    ok(
        engine,
        "CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) \
         CLUSTER BY (sym)",
    );
    let mut start = 0u64;
    while start < total {
        let n = per_batch.min(total - start);
        let mut rows = String::new();
        for i in 0..n {
            let q = start + i;
            let day = if q.is_multiple_of(2) { "11" } else { "12" };
            if !rows.is_empty() {
                rows.push_str(", ");
            }
            rows.push_str(&format!(
                "('2026-12-{day} 10:{:02}:00', 'S{}', {}.0, {q})",
                (q / 60) % 60,
                q % 4,
                q as f64
            ));
        }
        ok(
            engine,
            &format!("INSERT INTO t (ts, sym, px, qty) VALUES {rows}"),
        );
        start += n;
    }
}

fn replay_range(engine: &Engine, leader_state: &Arc<ReplState>, from: u64, to: u64) {
    let wal = leader_state.wal().expect("leader wal");
    for seq in from.max(1)..=to {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            engine
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("apply seq {seq}: {e}"));
        }
    }
}

type LeaderSetup = (Arc<Engine>, Arc<ReplState>, u64, Vec<Vec<Option<String>>>);

/// Leader with the #480 shape: UPDATE + DELETE, then (per READRACE_OPS)
/// VACUUM and/or COMPRESS on 2026-12-11. Returns (leader, state, final
/// seq, settled rows).
fn setup_leader(base: &Path) -> LeaderSetup {
    setup_leader_ops(base, "full")
}

fn setup_leader_ops(base: &Path, ops: &str) -> LeaderSetup {
    let (leader, lstate) =
        repl_engine(&base.join("leader"), ReplMode::Manual, Role::Leader, "lead");
    seed_t(&leader, 4000, 500);
    ok(&leader, "UPDATE t SET px = px + 1000 WHERE qty < 200");
    ok(&leader, "DELETE FROM t WHERE qty < 400");
    if ops == "vacuum" || ops == "full" {
        ok(&leader, "VACUUM TABLE t FOR DATE '2026-12-11'");
    }
    if ops == "compress" || ops == "full" {
        ok(&leader, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    }
    let final_seq = lstate.applied_seq();
    let rows = t_rows(&leader);
    (leader, lstate, final_seq, rows)
}

fn frozen_reader(engine: &Arc<Engine>) -> std::thread::JoinHandle<esuyo_tsdb::Result<QueryResult>> {
    arm_snapshot_pause_for("t");
    let eng = Arc::clone(engine);
    std::thread::spawn(move || eng.execute(SELECT_SQL))
}

fn assert_reader_matches(
    handle: std::thread::JoinHandle<esuyo_tsdb::Result<QueryResult>>,
    expected: &[Vec<Option<String>>],
    what: &str,
) {
    let result = handle.join().expect("reader thread");
    let got = match result {
        Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
        Ok(other) => panic!("{what}: unexpected result {other:?}"),
        Err(e) => panic!("{what}: reader failed mid-publish: {e}"),
    };
    assert_eq!(got, expected, "{what}: reader returned wrong/mixed rows");
}

/// Standalone (leader) VACUUM publishing synchronously inside the
/// reader's paused window: the flip compacts physical rows, so any
/// column that lands from the wrong generation shows up as a
/// position-shifted (permuted/NULL) value.
#[test]
fn standalone_vacuum_race_reads_pinned_generation() {
    let _serial = PAUSE_SERIAL.lock().unwrap();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed_t(&engine, 4000, 500);
    ok(&engine, "UPDATE t SET px = px + 1000 WHERE qty < 200");
    ok(&engine, "DELETE FROM t WHERE qty < 400");
    let expected = t_rows(&engine);

    let reader = frozen_reader(&engine);
    wait_snapshot_pause("standalone vacuum");
    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    release_snapshot_pause();
    assert_reader_matches(reader, &expected, "standalone vacuum");
}

/// Standalone COMPRESS: close+seal+encode+flip+superseded-delete all
/// land inside the reader's paused window.
#[test]
fn standalone_compress_race_reads_pinned_generation() {
    let _serial = PAUSE_SERIAL.lock().unwrap();
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    seed_t(&engine, 4000, 500);
    ok(&engine, "UPDATE t SET px = px + 1000 WHERE qty < 200");
    ok(&engine, "DELETE FROM t WHERE qty < 400");
    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    let expected = t_rows(&engine);

    let reader = frozen_reader(&engine);
    wait_snapshot_pause("standalone compress");
    ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    release_snapshot_pause();
    assert_reader_matches(reader, &expected, "standalone compress");
}

/// Follower: bg vacuum parked just before publish; the reader acquires
/// its snapshot and freezes; the vacuum then flips + deletes the
/// superseded generation before the reader scans a single column.
#[test]
fn bg_vacuum_race_reads_pinned_generation() {
    let _serial = PAUSE_SERIAL.lock().unwrap();
    let base = tempfile::tempdir().expect("tempdir");
    let (_leader, lstate, final_seq, leader_rows) = setup_leader(base.path());

    let froot = base.path().join("follower-vacuum");
    let part_root = froot.join("2026.12.11").join("t");
    esuyo_tsdb::bg_vacuum::set_pause_for_root(3, Some(&froot));
    let (follower, _fstate) = repl_engine(&froot, ReplMode::Manual, Role::Replica, "fv");
    replay_range(&follower, &lstate, 1, final_seq);
    assert!(
        esuyo_tsdb::bg_vacuum::wait_pause(3, Duration::from_secs(15)),
        "bg vacuum never reached pre-publish pause"
    );

    let reader = frozen_reader(&follower);
    wait_snapshot_pause("bg vacuum");
    esuyo_tsdb::bg_vacuum::release_pause();
    esuyo_tsdb::bg_vacuum::wait_all_settled(&froot);
    release_snapshot_pause();
    assert_reader_matches(reader, &leader_rows, "bg vacuum");
    assert_eq!(t_rows(&follower), leader_rows, "settled follower rows");
    let _ = part_root;
}

/// Follower: bg compress parked before its build; vacuum settles
/// first, then the reader freezes on the raw post-vacuum generation
/// while compress builds, flips and deletes the superseded files.
#[test]
fn bg_compress_race_reads_pinned_generation() {
    let _serial = PAUSE_SERIAL.lock().unwrap();
    let base = tempfile::tempdir().expect("tempdir");
    let (_leader, lstate, final_seq, leader_rows) = setup_leader(base.path());

    let froot = base.path().join("follower-compress");
    esuyo_tsdb::bg_compress::set_pause_for_root(1, Some(&froot));
    let (follower, _fstate) = repl_engine(&froot, ReplMode::Manual, Role::Replica, "fc");
    replay_range(&follower, &lstate, 1, final_seq);
    assert!(
        esuyo_tsdb::bg_compress::wait_pause(1, Duration::from_secs(15)),
        "bg compress never reached pre-build pause"
    );
    // Vacuum (not paused) must land before compress can fence-clean.
    esuyo_tsdb::bg_vacuum::wait_all_settled(&froot);

    let reader = frozen_reader(&follower);
    wait_snapshot_pause("bg compress");
    esuyo_tsdb::bg_compress::release_pause();
    esuyo_tsdb::bg_compress::wait_all_settled(&froot);
    release_snapshot_pause();
    assert_reader_matches(reader, &leader_rows, "bg compress");
    settle_engine(&froot);
    assert_eq!(t_rows(&follower), leader_rows, "settled follower rows");
}

/// Parallel-loop arm (no hooks): fresh follower replay + immediate
/// SELECT, many times. Any mixed row or reader error fails the test;
/// the settled read after each iteration must still match the leader.
#[test]
fn replay_immediate_read_never_mixed() {
    let ops = std::env::var("READRACE_OPS").unwrap_or_else(|_| "full".to_string());
    let base = tempfile::tempdir().expect("tempdir");
    let (_leader, lstate, final_seq, leader_rows) = setup_leader_ops(base.path(), &ops);
    let n: usize = std::env::var("READRACE_N")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(40);
    let mut bad = 0usize;
    for iter in 0..n {
        let froot = base.path().join(format!("loop-{iter}"));
        let (follower, _fstate) = repl_engine(
            &froot,
            ReplMode::Manual,
            Role::Replica,
            &format!("fl{iter}"),
        );
        replay_range(&follower, &lstate, 1, final_seq);
        match follower.execute(SELECT_SQL) {
            Ok(QueryResult::Rows(rs)) => {
                let got = rs.to_text_rows();
                if got != leader_rows {
                    bad += 1;
                    eprintln!(
                        "READRACE480 iter={iter} MIXED rows={} first={:?} expected_first={:?}",
                        got.len(),
                        got.first(),
                        leader_rows.first()
                    );
                }
            }
            Ok(other) => {
                bad += 1;
                eprintln!("READRACE480 iter={iter} UNEXPECTED {other:?}");
            }
            Err(e) => {
                bad += 1;
                eprintln!("READRACE480 iter={iter} ERROR {e}");
            }
        }
        settle_engine(&froot);
        assert_eq!(t_rows(&follower), leader_rows, "settled iter={iter}");
    }
    println!("READRACE480_TOTAL N={n} bad_immediate={bad}");
    assert_eq!(bad, 0, "immediate reads raced a bg publish: {bad}/{n} bad");
}
