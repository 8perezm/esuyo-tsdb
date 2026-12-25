//! Probe for #404 F2 (measurement harness, not a pass/fail gate):
//! INSERT latency during VACUUM and during SEAL on a replicated
//! leader, at growing partition sizes, plus follower apply of the
//! vacuum record. Prints one PROBE line per size/mode. On the base
//! tree the leader holds the write gate/lock across its bg-build
//! wait, so INSERT-max grows with N in both leader modes; after the
//! F2 fix it stays at control level. Based on the F1 probe
//! (`jobs/storage/vacuum-stall-404-harness/vacuum_stall_404_probe.rs`).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Date, Engine, EngineOptions, RecordKind, ReplConfig, ReplState};

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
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

fn seed(engine: &Engine, rows: i64) {
    let mut i: i64 = 0;
    while i < rows {
        let end = (i + 5_000).min(rows);
        let mut values = String::new();
        for n in i..end {
            if !values.is_empty() {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('{}', 'S{}', {}, {})",
                ts_of(n),
                n % 7,
                n,
                n * 3 + 1
            ));
        }
        ok(engine, &format!("INSERT INTO t VALUES {values}"));
        i = end;
    }
}

fn setup_vacuum(engine: &Engine, rows: i64) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, x LONG)",
    );
    ok(
        engine,
        "CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, n LONG, x LONG)",
    );
    ok(
        engine,
        "INSERT INTO u VALUES ('2026-12-11 10:00:00', 'S1', 1, 1)",
    );
    seed(engine, rows);
    engine
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    ok(engine, &format!("DELETE FROM t WHERE n < {}", rows / 2));
}

fn setup_seal(engine: &Engine, rows: i64) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, x LONG) CLUSTER BY (sym)",
    );
    ok(
        engine,
        "CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, n LONG, x LONG)",
    );
    ok(
        engine,
        "INSERT INTO u VALUES ('2026-12-11 10:00:00', 'S1', 1, 1)",
    );
    seed(engine, rows);
}

fn spawn_inserter(
    engine: Arc<Engine>,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<(u64, u64)> {
    std::thread::spawn(move || {
        let mut count: u64 = 0;
        let mut max_ms: u64 = 0;
        while !stop.load(Ordering::SeqCst) {
            let t0 = Instant::now();
            let n = 9_000_000 + count as i64;
            let r = engine.execute(&format!(
                "INSERT INTO u VALUES ('2026-12-11 10:00:00', 'S1', {n}, {n})"
            ));
            std::thread::sleep(Duration::from_millis(2));
            let el = t0.elapsed().as_millis() as u64;
            if el > max_ms {
                max_ms = el;
            }
            if r.is_ok() {
                count += 1;
            }
            if el > 60_000 {
                break;
            }
        }
        (count, max_ms)
    })
}

fn repl_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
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
    let engine = Engine::open_with_options(root, opts).expect("open engine");
    (Arc::new(engine), state)
}

fn saw_predict_dir(part: &Path) -> bool {
    match std::fs::read_dir(part) {
        Ok(rd) => rd.flatten().any(|e| {
            e.file_name()
                .to_string_lossy()
                .contains("vacuum-tmp-predict")
        }),
        Err(_) => false,
    }
}

#[test]
#[ignore = "measurement probe for #404 F2 (see jobs/storage/gatewait-404-f2-harness/); run explicitly with --ignored --nocapture"]
fn gatewait_probe() {
    for rows in [50_000i64, 200_000, 800_000] {
        // ---- leader VACUUM (concurrent insert) + follower apply ----
        {
            let ldir = tempfile::tempdir().expect("leader dir");
            let rdir = tempfile::tempdir().expect("replica dir");
            let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
            setup_vacuum(&leader, rows);
            let stop = Arc::new(AtomicBool::new(false));
            let ins = spawn_inserter(Arc::clone(&leader), Arc::clone(&stop));
            std::thread::sleep(Duration::from_millis(50));
            let t0 = Instant::now();
            leader
                .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
                .expect("leader vacuum");
            let vac_ms = t0.elapsed().as_millis() as u64;
            stop.store(true, Ordering::SeqCst);
            let (inserts, max_ms) = ins.join().expect("inserter");
            println!(
                "PROBE mode=leader-vacuum N={rows} vac_ms={vac_ms} insert_max_ms={max_ms} inserts={inserts}"
            );

            let wal = lstate.wal().expect("leader wal");
            let records = wal.read_from(0, 100_000).expect("read leader wal");
            let vac_idx = records
                .iter()
                .position(|r| matches!(r.kind, RecordKind::VacuumPartition { .. }))
                .expect("vacuum record");
            let vac_rec = records[vac_idx].clone();
            let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica");
            for rec in &records[..vac_idx] {
                replica.apply_log_record(rec).expect("replica replay");
            }
            let part: PathBuf = rdir.path().join("2026.12.11").join("t");
            let stop_poll = Arc::new(AtomicBool::new(false));
            let stop_poll2 = Arc::clone(&stop_poll);
            let part2 = part.clone();
            let poll = std::thread::spawn(move || {
                let mut polls: u64 = 0;
                let mut saw = false;
                while !stop_poll2.load(Ordering::SeqCst) {
                    polls += 1;
                    if saw_predict_dir(&part2) {
                        saw = true;
                    }
                    std::thread::sleep(Duration::from_millis(1));
                }
                (polls, saw)
            });
            let t0 = Instant::now();
            replica
                .apply_log_record(&vac_rec)
                .expect("follower vacuum apply");
            let apply_ms = t0.elapsed().as_millis() as u64;
            stop_poll.store(true, Ordering::SeqCst);
            let (polls, saw) = poll.join().expect("poll");
            println!(
                "PROBE mode=follower-apply-vacuum N={rows} apply_ms={apply_ms} saw_predict={saw} polls={polls}"
            );
            let deadline = Instant::now() + Duration::from_secs(60);
            while part.join(".deleted").exists() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        // ---- leader SEAL (concurrent insert) ----
        {
            let ldir = tempfile::tempdir().expect("leader dir");
            let (leader, _lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
            setup_seal(&leader, rows);
            let stop = Arc::new(AtomicBool::new(false));
            let ins = spawn_inserter(Arc::clone(&leader), Arc::clone(&stop));
            std::thread::sleep(Duration::from_millis(50));
            let t0 = Instant::now();
            leader
                .execute("SEAL TABLE t FOR DATE '2026-12-11'")
                .expect("leader seal");
            let seal_ms = t0.elapsed().as_millis() as u64;
            stop.store(true, Ordering::SeqCst);
            let (inserts, max_ms) = ins.join().expect("inserter");
            println!(
                "PROBE mode=leader-seal N={rows} seal_ms={seal_ms} insert_max_ms={max_ms} inserts={inserts}"
            );
        }
    }
}
