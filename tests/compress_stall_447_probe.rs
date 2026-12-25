//! Measurement probe for #447 (harness only, not a pass/fail gate):
//! does `COMPRESS TABLE` stall INSERT/UPDATE/DELETE, standalone and
//! manual-replicated, in proportion to partition size?
//!
//! Design: day 2026-12-11 of table `t` holds N rows and is closed
//! BEFORE the compress cell (isolating the encode/predict/apply from
//! the auto-close step). Probe threads run during the compress
//! statement and time every call individually:
//!   - ins_u:      INSERT INTO u (other table, same date)
//!   - ins_t12:    INSERT INTO t on 2026-12-12 (other partition)
//!   - upd_u:      UPDATE u that probe's own row
//!   - del_u:      DELETE FROM u that probe's own row
//!   - cycle_t12:  INSERT/UPDATE/DELETE on t day12 (own rows)
//!
//! A no-compress control cell (2 s of probes, no compress) precedes
//! every compress cell on the same engine/data shape.
//! Manual-replicated follower: time apply(compress rec) directly and
//! the time to then apply the next 3 append records queued behind it.
//! Prints one PROBE line per cell; stats are over ops whose start
//! falls inside the cell window.

#![allow(clippy::type_complexity)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Date, Engine, EngineOptions, RecordKind, ReplConfig, ReplState};

const DAY11: &str = "2026-12-11";
const DAY12: &str = "2026-12-12";
const TXT: &str = "compress-stall-probe-text-payload-0123456789-abcdefghij-klmnopqrstuv";

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn ts_on(day: &str, secs: i64) -> String {
    let s = secs.rem_euclid(86_400);
    format!("{day} {:02}:{:02}:{:02}", s / 3600, (s % 3600) / 60, s % 60)
}

fn seed(engine: &Engine, table: &str, day: &str, rows: i64, n_base: i64) {
    let mut i: i64 = 0;
    while i < rows {
        let end = (i + 2000).min(rows);
        let mut values = String::new();
        for n in i..end {
            if !values.is_empty() {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('{}', 'S{}', {}, {}, {}, '{}')",
                ts_on(day, n),
                n % 37,
                n_base + n,
                (n_base + n) * 3 + 1,
                100.0 + (n % 100) as f64 * 0.01,
                TXT
            ));
        }
        ok(engine, &format!("INSERT INTO {table} VALUES {values}"));
        i = end;
    }
}

fn setup(engine: &Engine, rows: i64) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, x LONG, px DOUBLE, txt TEXT)",
    );
    ok(
        engine,
        "CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, n LONG, x LONG, px DOUBLE, txt TEXT)",
    );
    // Day11 n-range [10_000_000, +rows) must stay disjoint from the
    // day12 upd/del probe ranges (500_000..507_000): a WHERE n=...
    // probe would otherwise hit day11 rows at large N.
    seed(engine, "t", DAY11, rows, 10_000_000);
    seed(engine, "t", DAY12, 1, -1);
    // Pre-seeded day12 rows for pure UPDATE/DELETE probes on t
    // (no INSERT in their cycles): upd rows 500000..501999,
    // del rows 502000..506999.
    seed(engine, "t", DAY12, 7000, 500_000);
    seed(engine, "u", DAY11, 1, -2);
    engine
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close day11");
}

#[derive(Default)]
struct ProbeRes {
    ok_n: u64,
    err_n: u64,
    lat_ms: Vec<u64>,
    err_kinds: BTreeMap<String, u64>,
}

fn err_kind(e: &esuyo_tsdb::Error) -> String {
    let s = format!("{e:?}");
    let s = if s.len() > 60 { &s[..60] } else { &s[..] };
    s.chars()
        .take_while(|c| *c != '(' && *c != ' ' && *c != '"')
        .collect()
}

fn spawn_probe(
    name: &'static str,
    engine: Arc<Engine>,
    stop: Arc<AtomicBool>,
    win_start: Instant,
    mode: u8, // 0=u insert, 1=t12 insert, 2=u upd/del cycle, 3=t12 upd/del cycle
    base: i64,
) -> std::thread::JoinHandle<(String, ProbeRes, Vec<(Instant, bool)>)> {
    std::thread::spawn(move || {
        let mut res = ProbeRes::default();
        let mut starts: Vec<(Instant, bool)> = Vec::new();
        let mut counter: i64 = 0;
        let mut last_n: i64 = -1;
        loop {
            if stop.load(Ordering::SeqCst) {
                break;
            }
            counter += 1;
            let uniq = base + counter;
            let sqls: Vec<String> = match mode {
                0 => vec![format!(
                    "INSERT INTO u VALUES ('{}', 'S1', {}, {}, 1.5, '{}')",
                    DAY11.to_owned() + " 10:00:00",
                    uniq,
                    uniq,
                    TXT
                )],
                1 => vec![format!(
                    "INSERT INTO t VALUES ('{}', 'S1', {}, {}, 1.5, '{}')",
                    ts_on(DAY12, counter * 7),
                    uniq,
                    uniq,
                    TXT
                )],
                2 => {
                    if last_n < 0 {
                        vec![format!(
                            "INSERT INTO u VALUES ('{}', 'S1', {}, {}, 1.5, '{}')",
                            DAY11.to_owned() + " 10:00:00",
                            uniq,
                            uniq,
                            TXT
                        )]
                    } else {
                        vec![format!("UPDATE u SET x = x + 1 WHERE n = {last_n}")]
                    }
                }
                4 => vec![format!(
                    "UPDATE t SET px = px + 1 WHERE n = {}",
                    500_000 + (counter % 2000)
                )],
                5 => vec![format!(
                    "DELETE FROM t WHERE n = {}",
                    502_000 + (counter % 5000)
                )],
                _ => {
                    if last_n < 0 {
                        vec![format!(
                            "INSERT INTO t VALUES ('{}', 'S1', {}, {}, 1.5, '{}')",
                            ts_on(DAY12, counter * 13),
                            uniq,
                            uniq,
                            TXT
                        )]
                    } else if counter % 2 == 0 {
                        vec![format!("UPDATE t SET px = 2.5 WHERE n = {last_n}")]
                    } else {
                        vec![format!("DELETE FROM t WHERE n = {last_n}")]
                    }
                }
            };
            for sql in &sqls {
                let t0 = Instant::now();
                let r = engine.execute(sql);
                let el = t0.elapsed().as_millis() as u64;
                starts.push((t0, r.is_ok()));
                match r {
                    Ok(_) => {
                        res.ok_n += 1;
                        res.lat_ms.push(el);
                        if (mode == 2 || mode == 3) && sql.starts_with("INSERT") {
                            last_n = uniq;
                        } else if (mode == 2 || mode == 3) && sql.starts_with("DELETE") {
                            last_n = -1;
                        }
                    }
                    Err(e) => {
                        res.err_n += 1;
                        res.lat_ms.push(el);
                        *res.err_kinds.entry(err_kind(&e)).or_insert(0) += 1;
                        if mode == 2 || mode == 3 {
                            last_n = -1;
                        }
                    }
                }
                if el > 120_000 {
                    stop.store(true, Ordering::SeqCst);
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        let _ = win_start;
        (name.to_string(), res, starts)
    })
}

fn pct(mut v: Vec<u64>, p: usize) -> u64 {
    if v.is_empty() {
        return 0;
    }
    v.sort_unstable();
    let idx = ((v.len() - 1) * p) / 100;
    v[idx]
}

fn fmt_cell(label: &str, res: &ProbeRes) -> String {
    let max = res.lat_ms.iter().max().copied().unwrap_or(0);
    format!(
        "{label} ok={} err={} p50={} p95={} max={} errs={:?}",
        res.ok_n,
        res.err_n,
        pct(res.lat_ms.clone(), 50),
        pct(res.lat_ms.clone(), 95),
        max,
        res.err_kinds
    )
}

fn run_probes(
    engine: &Arc<Engine>,
) -> Vec<std::thread::JoinHandle<(String, ProbeRes, Vec<(Instant, bool)>)>> {
    let stop = Arc::new(AtomicBool::new(false));
    let now = Instant::now();
    let hs = vec![
        spawn_probe(
            "ins_u",
            Arc::clone(engine),
            Arc::clone(&stop),
            now,
            0,
            9_000_000,
        ),
        spawn_probe(
            "ins_t12",
            Arc::clone(engine),
            Arc::clone(&stop),
            now,
            1,
            19_000_000,
        ),
        spawn_probe(
            "upd_u",
            Arc::clone(engine),
            Arc::clone(&stop),
            now,
            2,
            29_000_000,
        ),
        spawn_probe(
            "cyc_t12",
            Arc::clone(engine),
            Arc::clone(&stop),
            now,
            3,
            39_000_000,
        ),
        spawn_probe("upd_t12", Arc::clone(engine), Arc::clone(&stop), now, 4, 0),
        spawn_probe("del_t12", Arc::clone(engine), Arc::clone(&stop), now, 5, 0),
    ];
    let m = PROBE_STOP.get_or_init(|| std::sync::Mutex::new(None));
    *m.lock().unwrap() = Some(Arc::clone(&stop));
    hs
}

static PROBE_STOP: std::sync::OnceLock<std::sync::Mutex<Option<Arc<AtomicBool>>>> =
    std::sync::OnceLock::new();

fn stop_probes() {
    let m = PROBE_STOP.get_or_init(|| std::sync::Mutex::new(None));
    if let Some(s) = m.lock().unwrap().as_ref() {
        s.store(true, Ordering::SeqCst);
    }
}

fn collect(
    hs: Vec<std::thread::JoinHandle<(String, ProbeRes, Vec<(Instant, bool)>)>>,
    t_start: Instant,
    t_end: Instant,
) -> Vec<(String, ProbeRes)> {
    let mut out = Vec::new();
    for h in hs {
        let (name, res, starts) = h.join().expect("probe thread");
        // Keep only ops that started inside [t_start, t_end].
        let mut lat = Vec::new();
        let mut ok_n = 0u64;
        let mut err_n = 0u64;
        for (i, &(st, is_ok)) in starts.iter().enumerate() {
            if st >= t_start && st <= t_end && i < res.lat_ms.len() {
                lat.push(res.lat_ms[i]);
                if is_ok {
                    ok_n += 1;
                } else {
                    err_n += 1;
                }
            }
        }
        let filtered = ProbeRes {
            ok_n,
            err_n,
            lat_ms: lat,
            err_kinds: res.err_kinds.clone(),
        };
        out.push((name, filtered));
    }
    out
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

const COMPRESS_SQL: &str = "COMPRESS TABLE t FOR DATE '2026-12-11'";

fn compress_cell(mode: &str, rows: i64, rep: u64, engine: &Arc<Engine>) {
    // Control cell: 2 s of probes, no compress.
    {
        let hs = run_probes(engine);
        let t_start = Instant::now();
        std::thread::sleep(Duration::from_secs(2));
        let t_end = Instant::now();
        stop_probes();
        for (name, res) in collect(hs, t_start, t_end) {
            println!(
                "PROBE mode={mode} phase=control N={rows} rep={rep} {}",
                fmt_cell(&name, &res)
            );
        }
    }
    // Compress cell: probes already warmed by a fresh spawn; the
    // window is [compress start, compress end].
    let hs = run_probes(engine);
    std::thread::sleep(Duration::from_millis(200));
    let t0 = Instant::now();
    let r = engine.execute(COMPRESS_SQL);
    let t1 = Instant::now();
    stop_probes();
    let results = collect(hs, t0, t1);
    println!(
        "PROBE mode={mode} phase=compress_stmt N={rows} rep={rep} compress_ms={} result={:?}",
        t1.duration_since(t0).as_millis(),
        r.map(|q| format!("{q:?}")).map_err(|e| format!("{e:?}"))
    );
    for (name, res) in results {
        println!(
            "PROBE mode={mode} phase=during_compress N={rows} rep={rep} {}",
            fmt_cell(&name, &res)
        );
    }
}

#[test]
#[ignore = "measurement probe for #447: run explicitly with --ignored --nocapture"]
fn compress_stall_probe() {
    let sizes: Vec<i64> = std::env::var("MEAS_SIZES")
        .map(|s| s.split(',').filter_map(|x| x.trim().parse().ok()).collect())
        .unwrap_or_else(|_| vec![50_000, 200_000, 800_000]);
    let reps: u64 = std::env::var("MEAS_REPS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2);

    // Negative-control sanity (N>0): an INSERT to the closed day11
    // partition must be captured as an error by the probe counters,
    // proving errors are not swallowed.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open(dir.path()).expect("open");
        setup(&engine, 10);
        let err = engine
            .execute(&format!(
                "INSERT INTO t VALUES ('{DAY11} 12:00:00', 'S1', 1, 1, 1.5, 'x')"
            ))
            .expect_err("closed partition must refuse late insert");
        println!(
            "PROBE mode=selftest phase=closed_insert_refused N=1 err={:?}",
            err_kind(&err)
        );
        assert!(
            !err_kind(&err).is_empty(),
            "negative control: N=1 error captured"
        );
    }

    for rep in 1..=reps {
        for &rows in &sizes {
            // ---- standalone ----
            {
                let dir = tempfile::tempdir().expect("tempdir");
                let engine = Arc::new(Engine::open(dir.path()).expect("open"));
                setup(&engine, rows);
                compress_cell("standalone", rows, rep, &engine);
            }
            // ---- manual-replicated leader + follower apply ----
            {
                let ldir = tempfile::tempdir().expect("leader dir");
                let rdir = tempfile::tempdir().expect("replica dir");
                let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
                setup(&leader, rows);
                compress_cell("leader", rows, rep, &leader);

                // Follower: replay up to the compress record, time
                // its apply, then time the next 3 appends behind it.
                for k in 0..3i64 {
                    leader
                        .execute(&format!(
                            "INSERT INTO t VALUES ('{}', 'S9', {}, {}, 3.5, '{}')",
                            ts_on(DAY12, 40_000 + k),
                            77_000 + k,
                            77_000 + k,
                            TXT
                        ))
                        .expect("post-compress leader insert");
                }
                let wal = lstate.wal().expect("leader wal");
                let records = wal.read_from(0, 100_000).expect("read leader wal");
                let idx = records
                    .iter()
                    .position(|r| matches!(r.kind, RecordKind::CompressPartition { .. }))
                    .expect("compress record in WAL");
                let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica");
                for rec in &records[..idx] {
                    replica.apply_log_record(rec).expect("replica replay");
                }
                let t0 = Instant::now();
                replica
                    .apply_log_record(&records[idx])
                    .expect("follower compress apply");
                let apply_ms = t0.elapsed().as_millis() as u64;
                let t1 = Instant::now();
                let mut behind = 0usize;
                for rec in &records[idx + 1..] {
                    replica
                        .apply_log_record(rec)
                        .expect("follower behind apply");
                    behind += 1;
                    if behind >= 3 {
                        break;
                    }
                }
                println!(
                    "PROBE mode=follower-apply N={rows} rep={rep} apply_ms={apply_ms} behind3_ms={} behind_n={behind}",
                    t1.elapsed().as_millis()
                );
            }
        }
    }
}
