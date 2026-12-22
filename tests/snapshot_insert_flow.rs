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
//! This test proves the stall is gone from observed state, not
//! from elapsed time (#244): a progress callback parks the
//! snapshot thread inside the phase-2 copy (after the phase-1
//! locks have dropped), and a writer thread must keep landing
//! acknowledged inserts while the snapshot is provably still in
//! progress (its done-flag cannot be set — the callback has not
//! returned). Every acknowledged insert must land, and the
//! snapshot must still install a consistent tree. The old version
//! asserted `max_insert < snap_wall/2` and `< 75ms` — wall-clock
//! bounds that flake on a loaded host where one unlucky insert
//! waits on disk/CPU contention unrelated to the snapshot locks.

#![cfg(feature = "server")]

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::snapshot::{create_snapshot_opts, install_snapshot, SnapshotCopyOptions};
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
    let inserted = Arc::new(AtomicU64::new(0));
    let writer = {
        let engine = Arc::clone(&leader);
        let done = Arc::clone(&done);
        let inserted = Arc::clone(&inserted);
        std::thread::spawn(move || {
            let mut i = 0u64;
            while !done.load(Ordering::Relaxed) {
                engine
                    .execute(&format!(
                        "INSERT INTO ins VALUES ('2026-12-11 12:{:02}:{:02}', 'S0002', {})",
                        (i / 60) % 60,
                        i % 60,
                        i as f64
                    ))
                    .expect("insert during snapshot");
                inserted.fetch_add(1, Ordering::Relaxed);
                i += 1;
            }
        })
    };

    // Snapshot thread: its progress callback parks it inside the
    // phase-2 copy on the first copied file. Phase-1 locks have
    // already dropped by then (see `create_snapshot_opts`), so a
    // writer insert landing while `copy_paused` is set and
    // `snapshot_done` is still clear is direct state proof that
    // INSERTs flow during the copy — no latency measurement.
    let snap_dir = tmp.path().join("snapshot");
    let copy_paused = Arc::new(AtomicBool::new(false));
    let copy_claimed = Arc::new(AtomicBool::new(false));
    let release_copy = Arc::new(AtomicBool::new(false));
    let snapshot_done = Arc::new(AtomicBool::new(false));
    // Releases a parked snapshot thread if an assert below panics.
    struct ReleaseCopyOnDrop(Arc<AtomicBool>);
    impl Drop for ReleaseCopyOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let _release_guard = ReleaseCopyOnDrop(Arc::clone(&release_copy));
    let (mtx, mrx) = std::sync::mpsc::channel();
    {
        let leader = Arc::clone(&leader);
        let lstate = Arc::clone(&lstate);
        let snap_dir = snap_dir.clone();
        let copy_paused = Arc::clone(&copy_paused);
        let copy_claimed = Arc::clone(&copy_claimed);
        let release_copy = Arc::clone(&release_copy);
        let snapshot_done = Arc::clone(&snapshot_done);
        std::thread::spawn(move || {
            let progress: Arc<dyn Fn(u64, u64) + Send + Sync> = {
                let copy_paused = Arc::clone(&copy_paused);
                let copy_claimed = Arc::clone(&copy_claimed);
                let release_copy = Arc::clone(&release_copy);
                Arc::new(move |_copied: u64, _planned: u64| {
                    if copy_claimed.swap(true, Ordering::Relaxed) {
                        return; // only the first progress call parks
                    }
                    copy_paused.store(true, Ordering::Relaxed);
                    let deadline = Instant::now() + Duration::from_secs(120);
                    while !release_copy.load(Ordering::Relaxed) && Instant::now() < deadline {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                })
            };
            let opts = SnapshotCopyOptions {
                progress: Some(progress),
                ..Default::default()
            };
            let res = create_snapshot_opts(&leader, &lstate, &snap_dir, &opts);
            snapshot_done.store(true, Ordering::Relaxed);
            let _ = mtx.send(res);
        });
    }

    // Bounded poll on the state itself (anti-hang deadlines only):
    // wait until the snapshot thread is parked in the phase-2 copy,
    // then require >=20 more acknowledged inserts to land while
    // `snapshot_done` is still false. The snapshot thread cannot
    // set `snapshot_done` while parked in the callback, so this
    // conjunction is deterministic on any host speed/load.
    let paused_deadline = Instant::now() + Duration::from_secs(120);
    while !copy_paused.load(Ordering::Relaxed) {
        assert!(
            Instant::now() < paused_deadline,
            "snapshot copy never reached its progress callback (anti-hang 120s)"
        );
        assert!(
            !snapshot_done.load(Ordering::Relaxed),
            "snapshot finished without ever parking in the copy callback"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let baseline_inserted = inserted.load(Ordering::Relaxed);
    let flow_deadline = Instant::now() + Duration::from_secs(60);
    while inserted.load(Ordering::Relaxed) < baseline_inserted + 20 {
        assert!(
            Instant::now() < flow_deadline,
            "only {} inserts landed while the snapshot copy was parked \
             (baseline {baseline_inserted}); INSERTs stalled behind the copy",
            inserted.load(Ordering::Relaxed)
        );
        assert!(
            !snapshot_done.load(Ordering::Relaxed),
            "snapshot finished before the inserts landed (test setup broken)"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        !snapshot_done.load(Ordering::Relaxed),
        "snapshot must still be in progress (parked in copy) while inserts land"
    );
    eprintln!(
        "snapshot_insert_flow: inserts during parked copy: {} -> {} (N=20 required)",
        baseline_inserted,
        inserted.load(Ordering::Relaxed)
    );

    release_copy.store(true, Ordering::Relaxed);
    let manifest = mrx
        .recv_timeout(Duration::from_secs(120))
        .expect("snapshot thread did not finish (anti-hang 120s)")
        .expect("create snapshot");
    assert!(
        snapshot_done.load(Ordering::Relaxed),
        "snapshot_done flag must be set once the thread returns"
    );
    done.store(true, Ordering::Relaxed);
    writer.join().expect("writer thread");
    let n_inserted = inserted.load(Ordering::Relaxed);
    assert!(n_inserted >= 20, "writer made only {n_inserted} inserts");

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
