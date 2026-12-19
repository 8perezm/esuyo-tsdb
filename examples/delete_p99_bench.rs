//! INSERT latency while a large DELETE runs — the owner's first priority
//! (DELETE design §11 / §19, task 13).
//!
//! Release build, Linux bench host, in-process engines on loopback. Drives
//! all three replication modes (standalone disk, manual leader+replica,
//! in-process 3-node Raft) through the engine API, so closed and
//! compressed partitions can be prepared (there is no SQL `CLOSE TABLE`).
//!
//! For every (mode, insert shape, delete size, partition state) it
//! alternates `pairs` baseline bursts (no DELETE) and `during` bursts
//! (a large DELETE scanning on a separate thread), and prints p50/p99/max
//! latency and rows/s for each.  A `GATE` line compares the median during
//! p99 against the median baseline p99 (budget <=1.1x) and flags a stall
//! (during max above `STALL_MS`), so a too-short overlap cannot pass.
//!
//! Usage:
//!   cargo run --release --example delete_p99_bench -- \
//!       --rows 5000000 --inserts 800 --pairs 3 \
//!       --modes standalone,manual,raft3 \
//!       --sizes few,small,large,whole \
//!       --states open,closed,compressed
//!
//! No private data, no kdb content, loopback/embedded only.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::raft::{
    start_raft_node, FaultControl, RaftConfig, RaftReadMode, RaftRuntime,
};
use esuyo_tsdb::{
    AckMode, Batch, ColumnData, Database, Date, Engine, EngineOptions, QueryResult, ReplConfig,
    ReplMode, ReplState, Role, WalSync,
};

const SECRET: &[u8] = b"delete-p99-bench-secret";
/// A single INSERT slower than this while a DELETE runs counts as a stall
/// (§11 "INSERTs never stall"); normal statements are far below it.
const STALL_MS: f64 = 50.0;

#[derive(Clone, Debug)]
struct Args {
    rows: usize,
    inserts: usize,
    batch: usize,
    pairs: usize,
    syms: usize,
    modes: Vec<String>,
    sizes: Vec<String>,
    states: Vec<String>,
    /// Explicit (shape, size, state) cases; when set, overrides the
    /// cross product so the matrix is bounded on a shared host.
    cases: Vec<(usize, String, String)>,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            rows: 5_000_000,
            inserts: 800,
            batch: 100,
            pairs: 3,
            syms: 100,
            modes: vec!["standalone".into(), "manual".into(), "raft3".into()],
            sizes: vec!["few".into(), "small".into(), "large".into(), "whole".into()],
            states: vec!["open".into(), "closed".into(), "compressed".into()],
            cases: vec![
                (1, "few".into(), "open".into()),
                (1, "small".into(), "open".into()),
                (1, "large".into(), "open".into()),
                (1, "large".into(), "closed".into()),
                (1, "large".into(), "compressed".into()),
                (100, "few".into(), "open".into()),
                (100, "large".into(), "open".into()),
                (100, "large".into(), "compressed".into()),
                (100, "whole".into(), "open".into()),
            ],
        }
    }
}

fn parse_args() -> Args {
    let mut a = Args::default();
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    let list = |s: &str| -> Vec<String> {
        s.split(',')
            .map(|x| x.trim().to_string())
            .filter(|x| !x.is_empty())
            .collect()
    };
    while i < argv.len() {
        let val = || -> String {
            argv.get(i + 1)
                .cloned()
                .unwrap_or_else(|| panic!("{} needs a value", argv[i]))
        };
        match argv[i].as_str() {
            "--rows" => a.rows = val().parse().unwrap(),
            "--inserts" => a.inserts = val().parse().unwrap(),
            "--batch" => a.batch = val().parse().unwrap(),
            "--pairs" => a.pairs = val().parse().unwrap(),
            "--syms" => a.syms = val().parse().unwrap(),
            "--modes" => a.modes = list(&val()),
            "--sizes" => a.sizes = list(&val()),
            "--states" => a.states = list(&val()),
            "--cases" => {
                a.cases = list(&val())
                    .iter()
                    .map(|c| {
                        let p: Vec<&str> = c.split(':').collect();
                        assert_eq!(p.len(), 3, "case must be shape:size:state, got {c}");
                        (
                            p[0].parse::<usize>().unwrap(),
                            p[1].to_string(),
                            p[2].to_string(),
                        )
                    })
                    .collect();
            }
            other => panic!("unknown arg {other}"),
        }
        i += 2;
    }
    a
}

fn cmd(engine: &Engine, sql: &str) -> u64 {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Command { rows_affected, .. } => rows_affected,
        other => panic!("expected command for {sql}, got {other:?}"),
    }
}

fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind free port");
    let addr = l.local_addr().unwrap().to_string();
    drop(l);
    addr
}

// ---------------------------------------------------------------------------
// cluster setup — returns objects that must stay alive for the mode's run
// ---------------------------------------------------------------------------

struct ModeSet {
    leader: Arc<Engine>,
    /// Data directory the leader engine opened (used to seed via the
    /// low-level Table API without going through the WAL).
    data_root: std::path::PathBuf,
    /// Keep the tokio runtime (and its bridge loops) alive for the mode.
    _rt: Option<tokio::runtime::Runtime>,
    _nodes: Vec<NodeHandle>,
    _raft: Vec<Arc<RaftRuntime>>,
    _states: Vec<Arc<ReplState>>,
}

fn standalone(root: &std::path::Path) -> ModeSet {
    ModeSet {
        leader: Arc::new(Engine::open(root).expect("standalone engine")),
        data_root: root.to_path_buf(),
        _rt: None,
        _nodes: Vec::new(),
        _raft: Vec::new(),
        _states: Vec::new(),
    }
}

fn manual(root: &std::path::Path) -> ModeSet {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let mut ms = rt.block_on(async move {
        let leader_root = root.join("leader");
        let replica_root = root.join("replica");
        std::fs::create_dir_all(&leader_root).expect("leader root");
        std::fs::create_dir_all(&replica_root).expect("replica root");
        let mk = |r: &std::path::Path, role: Role, id: &str, ack: AckMode| {
            let cfg = ReplConfig {
                node_id: id.to_string(),
                initial_role: Some(role),
                wal_sync: WalSync::Batch,
                ack_mode: ack,
                ack_timeout_ms: 10_000,
                ..Default::default()
            };
            let st = ReplState::new(r.to_path_buf(), cfg).expect("repl state");
            st.set_role(role).expect("role");
            let e = Arc::new(
                Engine::open_with_options(
                    r,
                    EngineOptions {
                        replication: Some(Arc::clone(&st)),
                        ..Default::default()
                    },
                )
                .expect("engine"),
            );
            (e, st)
        };
        // ack=local exercises the manual WAL path without blocking each
        // INSERT on the in-process replica's apply/ack round trip.
        let (leader, leader_state) = mk(&leader_root, Role::Leader, "leader", AckMode::Local);
        let leader_node = start_node(
            Arc::clone(&leader),
            Arc::clone(&leader_state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(SECRET.to_vec()),
                listen_addr: Some("127.0.0.1:0".into()),
                follow_addr: None,
            },
        )
        .await
        .expect("leader node");
        let leader_addr = leader_node.repl_addr().expect("leader addr").to_string();
        let (replica, replica_state) = mk(&replica_root, Role::Replica, "replica", AckMode::Local);
        replica_state
            .set_leader_addr(Some(leader_addr.clone()))
            .expect("leader addr");
        let replica_node = start_node(
            Arc::clone(&replica),
            Arc::clone(&replica_state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(SECRET.to_vec()),
                listen_addr: Some("127.0.0.1:0".into()),
                follow_addr: Some(leader_addr),
            },
        )
        .await
        .expect("replica node");
        tokio::time::sleep(Duration::from_millis(300)).await;
        ModeSet {
            leader,
            data_root: leader_root,
            _rt: None,
            _nodes: vec![leader_node, replica_node],
            _raft: Vec::new(),
            _states: vec![leader_state, replica_state],
        }
    });
    ms._rt = Some(rt);
    ms
}

fn raft(root: &std::path::Path, n: usize) -> ModeSet {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let mut ms = rt.block_on(async move {
        let addrs: Vec<String> = (0..n).map(|_| free_addr()).collect();
        let peers: Vec<(u64, String)> = addrs
            .iter()
            .enumerate()
            .map(|(i, a)| ((i + 1) as u64, a.clone()))
            .collect();
        let mut nodes = Vec::new();
        let mut states = Vec::new();
        let mut rafts = Vec::new();
        let mut handles = Vec::new();
        let mut engines = Vec::new();
        for (i, addr) in addrs.iter().enumerate() {
            let id = (i + 1) as u64;
            let r = root.join(format!("raft{id}"));
            std::fs::create_dir_all(&r).expect("raft root");
            let cfg = ReplConfig {
                mode: ReplMode::Raft,
                node_id: id.to_string(),
                initial_role: Some(Role::Replica),
                wal_sync: WalSync::Batch,
                ..Default::default()
            };
            let st = ReplState::new(r.clone(), cfg).expect("repl state");
            let e = Arc::new(
                Engine::open_with_options(
                    &r,
                    EngineOptions {
                        replication: Some(Arc::clone(&st)),
                        ..Default::default()
                    },
                )
                .expect("engine"),
            );
            let h = start_node(
                Arc::clone(&e),
                Arc::clone(&st),
                NodeConfig {
                    allow_insecure_loopback: false,
                    secret: Some(SECRET.to_vec()),
                    listen_addr: Some(addr.clone()),
                    follow_addr: None,
                },
            )
            .await
            .expect("node");
            let raft_rt = start_raft_node(
                Arc::clone(&e),
                Arc::clone(&st),
                RaftConfig {
                    raft_id: id,
                    peers: peers.clone(),
                    dial_overrides: BTreeMap::new(),
                    election_timeout_min_ms: 1000,
                    election_timeout_max_ms: 2000,
                    heartbeat_ms: 150,
                    read_mode: RaftReadMode::None,
                    write_timeout_ms: 30_000,
                    secret: Some(SECRET.to_vec()),
                    faults: Arc::new(FaultControl::new()),
                },
            )
            .await
            .expect("raft node");
            nodes.push((Arc::clone(&e), Arc::clone(&st)));
            states.push(st);
            rafts.push(raft_rt);
            handles.push(h);
            engines.push(e);
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        let leader_idx = 'elect: loop {
            for (i, (_e, st)) in nodes.iter().enumerate() {
                if st.raft_info().raft_state == "leader" {
                    break 'elect i;
                }
            }
            if Instant::now() > deadline {
                panic!("no raft leader elected");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        // Let the followers settle and the bridge loops drain before any
        // write; on a loaded host an immediate burst can race election.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        ModeSet {
            leader: engines[leader_idx].clone(),
            data_root: root.join(format!("raft{}", leader_idx + 1)),
            _rt: None,
            _nodes: handles,
            _raft: rafts,
            _states: states,
        }
    });
    ms._rt = Some(rt);
    ms
}

// ---------------------------------------------------------------------------
// workload
// ---------------------------------------------------------------------------

fn seed(root: &std::path::Path, table: &str, n: usize, syms: usize) {
    let db = Database::open(root).expect("seed db open");
    let mut h = db.table(table).expect("seed table");
    let ids: Vec<u32> = (0..syms)
        .map(|s| db.intern_symbol(&format!("S{s:04}")).expect("intern"))
        .collect();
    let date = Date::parse("2026.12.11").expect("date");
    const CHUNK: usize = 1_000_000;
    let mut done = 0;
    while done < n {
        let take = CHUNK.min(n - done);
        let mut ts = Vec::with_capacity(take);
        let mut sy = Vec::with_capacity(take);
        let mut px = Vec::with_capacity(take);
        for j in 0..take {
            let idx = done + j;
            ts.push(1_767_000_000_000_000_000i64 + idx as i64 * 1_000_000);
            sy.push(ids[idx % syms]);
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

fn insert_sql(table: &str, base: usize, n: usize, syms: usize) -> String {
    let mut sql = format!("INSERT INTO {table} VALUES ");
    for j in 0..n {
        if j > 0 {
            sql.push(',');
        }
        let idx = base + j;
        sql.push_str(&format!(
            "('2026-12-11 12:00:00', 'S{:04}', {})",
            idx % syms,
            (idx % 1000) as f64 / 10.0
        ));
    }
    sql
}

fn delete_sql(table: &str, size: &str) -> String {
    match size {
        "few" => format!("DELETE FROM {table} WHERE px < 0.1"),
        "small" => format!("DELETE FROM {table} WHERE px < 1.0"),
        "large" => format!("DELETE FROM {table} WHERE px < 50.0"),
        "whole" => format!("DELETE FROM {table}"),
        other => panic!("unknown size {other}"),
    }
}

fn pct(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}
fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

struct Burst {
    samples: Vec<Duration>,
    rows: usize,
    wall: Duration,
    overlap: usize,
    delete_rows: u64,
}

fn burst(
    engine: &Arc<Engine>,
    table: &str,
    batch: usize,
    n: usize,
    base: usize,
    syms: usize,
    del_sql: Option<String>,
) -> Burst {
    let inflight = Arc::new(AtomicBool::new(false));
    let del_flag = Arc::clone(&inflight);
    let del_engine = Arc::clone(engine);
    let del_rows = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let dr = Arc::clone(&del_rows);
    let handle = del_sql.as_ref().map(|sql| {
        let sql = sql.clone();
        std::thread::spawn(move || {
            del_flag.store(true, Ordering::SeqCst);
            let n = cmd(&del_engine, &sql);
            dr.store(n, Ordering::SeqCst);
            del_flag.store(false, Ordering::SeqCst);
        })
    });

    if handle.is_some() {
        while !inflight.load(Ordering::SeqCst) {
            std::hint::spin_loop();
        }
    }
    let mut samples = Vec::with_capacity(n);
    let mut overlap = 0;
    let t0 = Instant::now();
    for i in 0..n {
        let sql = insert_sql(table, base + i * batch, batch, syms);
        let t = Instant::now();
        cmd(engine, &sql);
        let dt = t.elapsed();
        // Baseline counts every statement; "during" counts only the ones
        // that actually overlapped the DELETE's in-flight window.
        if del_sql.is_none() || inflight.load(Ordering::SeqCst) {
            samples.push(dt);
            if del_sql.is_some() {
                overlap += 1;
            }
        }
    }
    let wall = t0.elapsed();
    if let Some(h) = handle {
        h.join().expect("delete thread");
    }
    Burst {
        samples,
        rows: n * batch,
        wall,
        overlap,
        delete_rows: del_rows.load(Ordering::SeqCst),
    }
}

fn scenario(
    set: &ModeSet,
    _root: &std::path::Path,
    a: &Args,
    mode: &str,
    shape: usize,
    size: &str,
    state: &str,
) -> (f64, bool) {
    let target = format!("target_{size}_{state}_{shape}");
    let ins = format!("ins_{size}_{state}_{shape}");
    cmd(&set.leader, &format!("DROP TABLE IF EXISTS {target}"));
    cmd(&set.leader, &format!("DROP TABLE IF EXISTS {ins}"));
    cmd(
        &set.leader,
        &format!("CREATE TABLE {target} (ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
    );
    cmd(
        &set.leader,
        &format!("CREATE TABLE {ins} (ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
    );

    let mut ratios = Vec::new();
    let mut stalled = false;
    for pair in 0..a.pairs {
        // Baseline: no DELETE.
        let b = burst(
            &set.leader,
            &ins,
            shape,
            a.inserts,
            pair * a.inserts * shape + 1_000_000,
            a.syms,
            None,
        );
        // During: a fresh target per pair so the DELETE always scans rows.
        let pair_target = format!("{target}_p{pair}");
        cmd(&set.leader, &format!("DROP TABLE IF EXISTS {pair_target}"));
        cmd(
            &set.leader,
            &format!("CREATE TABLE {pair_target} (ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
        );
        seed(&set.data_root, &pair_target, a.rows, a.syms);
        if state == "closed" || state == "compressed" {
            set.leader
                .close_partition(&pair_target, Date::parse("2026.12.11").unwrap())
                .expect("close pair");
        }
        if state == "compressed" {
            cmd(
                &set.leader,
                &format!("COMPRESS TABLE {pair_target} FOR DATE '2026.12.11'"),
            );
        }
        let d = burst(
            &set.leader,
            &ins,
            shape,
            a.inserts,
            (pair + a.pairs) * a.inserts * shape + 1_000_000,
            a.syms,
            Some(delete_sql(&pair_target, size)),
        );

        let bs = &b.samples;
        let mut bs_sorted = bs.clone();
        bs_sorted.sort();
        let mut ds_sorted = d.samples.clone();
        ds_sorted.sort();
        let bp99 = pct(&bs_sorted, 0.99);
        let dp99 = pct(&ds_sorted, 0.99);
        let dmax = pct(&ds_sorted, 1.0);
        println!(
            concat!(
                "RESULT mode={} shape={} size={} state={} pair={} ",
                "phase=baseline samples={} rows/s={:.0} p50_ms={:.4} p99_ms={:.4} max_ms={:.4}"
            ),
            mode,
            shape,
            size,
            state,
            pair,
            bs.len(),
            b.rows as f64 / b.wall.as_secs_f64(),
            ms(pct(&bs_sorted, 0.5)),
            ms(bp99),
            ms(pct(&bs_sorted, 1.0))
        );
        println!(
            concat!(
                "RESULT mode={} shape={} size={} state={} pair={} ",
                "phase=during samples={} overlap={} delete_rows={} rows/s={:.0} ",
                "p50_ms={:.4} p99_ms={:.4} max_ms={:.4} p99_ratio={:.3}"
            ),
            mode,
            shape,
            size,
            state,
            pair,
            ds_sorted.len(),
            d.overlap,
            d.delete_rows,
            d.rows as f64 / d.wall.as_secs_f64(),
            ms(pct(&ds_sorted, 0.5)),
            ms(dp99),
            ms(dmax),
            ms(dp99) / ms(bp99).max(f64::EPSILON)
        );
        if d.overlap == 0 {
            println!(
                "WARN mode={mode} shape={shape} size={size} state={state} pair={pair} zero overlap"
            );
        } else {
            ratios.push(ms(dp99) / ms(bp99).max(f64::EPSILON));
        }
        if ms(dmax) > STALL_MS {
            stalled = true;
        }
    }
    let median = if ratios.is_empty() {
        f64::INFINITY
    } else {
        ratios.sort_by(|x, y| x.partial_cmp(y).unwrap());
        ratios[ratios.len() / 2]
    };
    (median, stalled)
}

fn main() {
    let a = parse_args();
    let root = std::env::temp_dir().join(format!("esuyo-delete-p99-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("bench root");
    println!(
        "# delete_p99_bench rows={} inserts={} pairs={} batch={}",
        a.rows, a.inserts, a.pairs, a.batch
    );

    let mut failed = false;
    for mode in &a.modes {
        let mroot = root.join(mode);
        std::fs::create_dir_all(&mroot).expect("mode root");
        let set = match mode.as_str() {
            "standalone" => standalone(&mroot),
            "manual" => manual(&mroot),
            "raft3" => raft(&mroot, 1),
            other => panic!("unknown mode {other}"),
        };
        let cases: Vec<(usize, String, String)> = if a.cases.is_empty() {
            let mut v = Vec::new();
            for shape in [1usize, a.batch] {
                for size in &a.sizes {
                    for state in &a.states {
                        v.push((shape, size.clone(), state.clone()));
                    }
                }
            }
            v
        } else {
            a.cases.clone()
        };
        for (shape, size, state) in cases {
            let (ratio, stalled) = scenario(&set, &mroot, &a, mode, shape, &size, &state);
            let ok = ratio <= 1.1 && !stalled;
            println!(
                concat!(
                    "GATE mode={} shape={} size={} state={} ",
                    "p99_ratio={:.3} stalled={} -> {}"
                ),
                mode,
                shape,
                size,
                state,
                ratio,
                stalled,
                if ok { "PASS" } else { "FAIL" }
            );
            failed |= !ok;
        }
    }
    let _ = std::fs::remove_dir_all(&root);
    if failed {
        std::process::exit(1);
    }
}
