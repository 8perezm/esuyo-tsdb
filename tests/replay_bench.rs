//! Performance benchmarks for replay (run with `--ignored --nocapture`).
//!
//! These mirror the two hot paths called out in review: restart replay of
//! a long log, and single-row INSERT throughput under concurrent writers.
//! Both are ignored by the normal suite; they print one machine-readable
//! line each so before/after numbers can be compared directly.

use std::sync::Arc;
use std::time::Instant;

use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState, Role};

fn leader(root: &std::path::Path) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        node_id: "bench".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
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

/// Time a full restart replay of ~100k committed record. The state file's
/// applied watermark is reset to 0 before reopening so every record is
/// genuinely replayed, not skipped as already-on-disk.
#[test]
#[ignore = "bench: run with --ignored --nocapture"]
fn bench_restart_replay_100k() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let (engine, state) = leader(&root);
    engine
        .execute("CREATE TABLE bench (ts TIMESTAMP, v LONG)")
        .expect("create");

    const RECORDS: usize = 100_000;
    let setup = Instant::now();
    for i in 0..RECORDS {
        engine
            .execute(&format!(
                "INSERT INTO bench VALUES ('2026-12-11 10:00:00', {i})"
            ))
            .expect("insert");
    }
    let setup_elapsed = setup.elapsed();
    let last = state.wal().expect("wal").last_seq();
    state
        .force_set_applied_persisted(0)
        .expect("reset applied watermark");
    drop(engine);
    drop(state);

    let start = Instant::now();
    let (reopened, reopened_state) = leader(&root);
    let replay_elapsed = start.elapsed();
    let applied = reopened_state.applied_seq();
    let QueryResult::Rows(rows) = reopened
        .execute("SELECT COUNT(*) FROM bench")
        .expect("count")
    else {
        panic!("expected rows");
    };
    let count = rows.rows()[0][0].to_text().unwrap_or_default();
    println!(
        "RESTART_REPLAY_100K: setup={:?} records={} replay={:?} rate={:.0}rec/s applied={} rows={}",
        setup_elapsed,
        last,
        replay_elapsed,
        last as f64 / replay_elapsed.as_secs_f64(),
        applied,
        count
    );
    assert_eq!(count, RECORDS.to_string(), "replay must restore all rows");
}

/// Single-row INSERT throughput with four concurrent writer threads.
#[test]
#[ignore = "bench: run with --ignored --nocapture"]
fn bench_single_row_insert_throughput_concurrent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let (engine, _state) = leader(&root);
    engine
        .execute("CREATE TABLE conc (ts TIMESTAMP, v LONG)")
        .expect("create");

    const WRITERS: usize = 4;
    const PER_WRITER: usize = 5_000;
    let start = Instant::now();
    let mut handles = Vec::new();
    for w in 0..WRITERS {
        let e = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            for i in 0..PER_WRITER {
                e.execute(&format!(
                    "INSERT INTO conc VALUES ('2026-12-11 10:00:00', {})",
                    w * PER_WRITER + i
                ))
                .expect("insert");
            }
        }));
    }
    for h in handles {
        h.join().expect("writer thread");
    }
    let elapsed = start.elapsed();
    let total = WRITERS * PER_WRITER;
    println!(
        "INSERT_THROUGHPUT_4W: rows={} time={:?} rate={:.0}rows/s",
        total,
        elapsed,
        total as f64 / elapsed.as_secs_f64()
    );
}
