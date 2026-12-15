//! Snapshot creation must not stall INSERTs for the whole file copy.
//!
//! `create_snapshot` used to hold the pipeline barrier, the repl
//! write lock and the snapshot gate for the entire copy, so a
//! follower resync froze leader INSERTs for the full copy duration
//! (tens to hundreds of ms for a large tree). The copy is now split:
//! a short locked capture (seq / visible limits / file list /
//! mutable-file bytes), then INSERTs resume while append-only
//! column prefixes are copied capped at the captured limits.
//!
//! This test measures the stall directly: a writer thread inserts
//! single rows throughout `create_snapshot` over a multi-million-row
//! tree and records per-statement latency; the maximum latency
//! during the snapshot must be a small fraction of the snapshot
//! wall time, every acknowledged insert must land, and the snapshot
//! must still install a consistent tree.

#![cfg(feature = "server")]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    Batch, ColumnData, Database, Date, Engine, EngineOptions, QueryResult, ReplConfig, ReplState,
};

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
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

fn count(engine: &Engine, table: &str) -> i64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .expect("count")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

/// Append `n` rows through the low-level Table API (no WAL), like
/// the delete-p99 bench seed. The repl engine opened afterwards
/// seeds its visible maps from these files.
fn seed_bypass_wal(root: &std::path::Path, table: &str, n: usize) {
    let db = Database::open(root).expect("seed db open");
    let mut h = db.table(table).expect("seed table");
    let ids: Vec<u32> = (0..16)
        .map(|s| db.intern_symbol(&format!("S{s:04}")).expect("intern"))
        .collect();
    let date = Date::parse("2026.12.11").expect("date");
    const CHUNK: usize = 500_000;
    let mut done = 0;
    while done < n {
        let take = CHUNK.min(n - done);
        let mut ts = Vec::with_capacity(take);
        let mut sy = Vec::with_capacity(take);
        let mut px = Vec::with_capacity(take);
        for j in 0..take {
            let idx = done + j;
            ts.push(1_767_000_000_000_000_000i64 + idx as i64 * 1_000_000);
            sy.push(ids[idx % 16]);
            px.push((idx % 1000) as f64 / 10.0);
        }
        h.append(
            date,
            Batch::new(vec![
                ColumnData::Timestamp(ts),
                ColumnData::Symbol(sy),
                ColumnData::Float(px),
            ]),
        )
        .expect("seed append");
        done += take;
    }
    h.flush().expect("seed flush");
}

#[test]
fn inserts_keep_flowing_during_snapshot_copy() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().join("leader");
    std::fs::create_dir_all(&root).expect("root");
    {
        let plain = Engine::open(&root).expect("plain engine");
        plain
            .execute("CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create big");
        plain
            .execute("CREATE TABLE ins (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create ins");
    }
    const SEEDED: usize = 2_000_000;
    seed_bypass_wal(&root, "big", SEEDED);

    let (leader, lstate) = repl_engine(&root, Role::Leader, "leader");
    assert_eq!(count(&leader, "big"), SEEDED as i64, "seeded rows visible");

    // Warmup so the measured window contains only snapshot overlap.
    for i in 0..3 {
        leader
            .execute(&format!(
                "INSERT INTO ins VALUES ('2026-12-11 12:00:0{i}', 'S0001', 1.0)"
            ))
            .expect("warmup insert");
    }

    let done = Arc::new(AtomicBool::new(false));
    let latencies: Arc<Mutex<Vec<Duration>>> = Arc::new(Mutex::new(Vec::new()));
    let inserted = Arc::new(Mutex::new(0u64));
    let writer = {
        let engine = Arc::clone(&leader);
        let done = Arc::clone(&done);
        let latencies = Arc::clone(&latencies);
        let inserted = Arc::clone(&inserted);
        std::thread::spawn(move || {
            let mut i = 0u64;
            while !done.load(Ordering::Relaxed) {
                let t = Instant::now();
                engine
                    .execute(&format!(
                        "INSERT INTO ins VALUES ('2026-12-11 12:{:02}:{:02}', 'S0002', {})",
                        (i / 60) % 60,
                        i % 60,
                        i as f64
                    ))
                    .expect("insert during snapshot");
                latencies.lock().unwrap().push(t.elapsed());
                *inserted.lock().unwrap() += 1;
                i += 1;
            }
        })
    };

    let snap_dir = tmp.path().join("snapshot");
    let t0 = Instant::now();
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("create snapshot");
    let snap_wall = t0.elapsed();
    done.store(true, Ordering::Relaxed);
    writer.join().expect("writer thread");

    let lats = latencies.lock().unwrap();
    let n_inserted = *inserted.lock().unwrap();
    assert!(n_inserted >= 5, "writer made only {n_inserted} inserts");
    let max_insert = lats.iter().max().copied().unwrap_or(Duration::ZERO);
    eprintln!("snapshot wall={snap_wall:?} inserts={n_inserted} max_insert={max_insert:?}");
    assert!(
        snap_wall >= Duration::from_millis(25),
        "snapshot copy too fast ({snap_wall:?}) to judge the stall; enlarge the seed"
    );
    assert!(
        max_insert < snap_wall / 2,
        "insert stalled {max_insert:?} during a {snap_wall:?} snapshot copy: \
         INSERTs must keep flowing while the copy runs"
    );
    assert!(
        max_insert < Duration::from_millis(75),
        "insert stalled {max_insert:?} during snapshot (limit 75ms)"
    );
    drop(lats);

    // Every acknowledged insert landed.
    assert_eq!(
        count(&leader, "ins"),
        3 + n_inserted as i64,
        "acknowledged inserts during snapshot must not be lost"
    );
    assert_eq!(count(&leader, "big"), SEEDED as i64);

    // Manifest entries match the copied files exactly.
    assert!(!manifest.entries.is_empty());
    for e in &manifest.entries {
        let meta = std::fs::metadata(snap_dir.join(&e.path))
            .unwrap_or_else(|err| panic!("manifest entry {} missing in dest: {err}", e.path));
        assert_eq!(meta.len(), e.len, "entry {} length", e.path);
    }

    // The snapshot installs a consistent tree at the captured seq:
    // the pre-snapshot seed is fully present.
    let froot = tmp.path().join("follower");
    let (follower, fstate) = repl_engine(&froot, Role::Replica, "replica");
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false).expect("install snapshot");
    assert_eq!(fstate.applied_seq(), manifest.seq);
    assert_eq!(
        count(&follower, "big"),
        SEEDED as i64,
        "installed snapshot must contain the seeded tree at capture time"
    );
    let delegated = count(&follower, "ins");
    assert!(
        delegated <= count(&leader, "ins"),
        "follower cannot have inserts the leader lacks"
    );
}
