//! Day-rollover INSERT-latency benchmark.
//!
//! Fills one day with `rows` rows (in batches), then issues a burst of
//! small INSERTs into the *next* day, recording each statement's latency.
//! The first statement of the new day is the one that currently seals the
//! previous day inline; the rest queue behind the write lock. The reported
//! `max_ms` is therefore the longest INSERT latency observed across the
//! rollover — the number the background-seal work must drive down.
//!
//! Usage (on the Linux bench host):
//!   cargo run --release --example rollover_bench -- <rows> <mode>
//! where mode is standalone | manual | raft.

#![cfg(feature = "server")]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::raft::{start_raft_node, FaultControl, RaftConfig, RaftReadMode};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{AckMode, Engine, EngineOptions, ReplConfig, ReplMode, ReplState, WalSync};

const SECRET: &[u8] = b"rollover-bench-secret";
const BATCH: usize = 1000;
const BURST: usize = 20;

fn batch_sql(base: usize, n: usize, day: u32) -> String {
    let mut values = String::with_capacity(n * 48);
    for i in 0..n {
        let idx = base + i;
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-{day:02} 10:{:02}:{:02}', 'S{}', {})",
            idx % 60,
            (idx / 60) % 60,
            idx % 97,
            idx as f64
        ));
    }
    format!("INSERT INTO trades VALUES {values}")
}

fn open_standalone(root: &Path) -> Arc<Engine> {
    Arc::new(Engine::open(root).expect("open standalone"))
}

fn open_manual(root: &Path) -> (Arc<Engine>, Arc<ReplState>, NodeHandle) {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: "leader".into(),
            initial_role: Some(Role::Leader),
            wal_sync: WalSync::Batch,
            ack_mode: AckMode::Local,
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("open manual"),
    );
    // Keep the runtime alive until the engine is dropped by leaking it into
    // the handle's state; the listener is loopback-only and killed with the
    // process.
    let handle = rt.block_on(async {
        start_node(
            Arc::clone(&engine),
            Arc::clone(&state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(SECRET.to_vec()),
                listen_addr: Some("127.0.0.1:0".into()),
                follow_addr: None,
            },
        )
        .await
        .expect("listener")
    });
    std::mem::forget(rt);
    (engine, state, handle)
}

#[allow(clippy::type_complexity)]
fn open_raft(
    root: &Path,
) -> (
    Arc<Engine>,
    Arc<ReplState>,
    Arc<esuyo_tsdb::repl::raft::RaftRuntime>,
    NodeHandle,
) {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            mode: ReplMode::Raft,
            node_id: "1".into(),
            initial_role: Some(Role::Replica),
            wal_sync: WalSync::Batch,
            ..Default::default()
        },
    )
    .expect("repl state");
    let engine = Arc::new(
        Engine::open_with_options(
            root,
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("open raft"),
    );
    let handle = rt.block_on(async {
        start_node(
            Arc::clone(&engine),
            Arc::clone(&state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(SECRET.to_vec()),
                listen_addr: Some("127.0.0.1:0".into()),
                follow_addr: None,
            },
        )
        .await
        .expect("listener")
    });
    let runtime = rt.block_on(async {
        start_raft_node(
            Arc::clone(&engine),
            Arc::clone(&state),
            RaftConfig {
                raft_id: 1,
                peers: vec![(1, "127.0.0.1:0".into())],
                dial_overrides: Default::default(),
                election_timeout_min_ms: 300,
                election_timeout_max_ms: 600,
                heartbeat_ms: 100,
                read_mode: RaftReadMode::None,
                write_timeout_ms: 60_000,
                secret: Some(SECRET.to_vec()),
                faults: Arc::new(FaultControl::new()),
            },
        )
        .await
        .expect("raft node")
    });
    std::mem::forget(rt);
    (engine, state, runtime, handle)
}

fn fill_day(engine: &Engine, rows: usize) {
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    let stmts = rows / BATCH;
    let t0 = Instant::now();
    for s in 0..stmts {
        let sql = batch_sql(s * BATCH, BATCH, 10);
        engine.execute(&sql).expect("fill batch");
    }
    eprintln!("  fill {rows} rows in {:.2}s", t0.elapsed().as_secs_f64());
}

fn rollover_burst(engine: &Engine) -> (u128, Vec<u128>) {
    let mut latencies = Vec::with_capacity(BURST);
    for i in 0..BURST {
        let sql = batch_sql(i * BATCH, BATCH, 11);
        let t0 = Instant::now();
        engine.execute(&sql).expect("burst batch");
        latencies.push(t0.elapsed().as_millis());
    }
    (latencies.iter().copied().max().unwrap_or(0), latencies)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let rows: usize = args
        .first()
        .map(|a| a.parse().expect("rows"))
        .unwrap_or(1_000_000);
    let mode = args.get(1).cloned().unwrap_or_else(|| "standalone".into());
    let base: PathBuf = std::env::temp_dir().join(format!(
        "esuyo_rollover_{mode}_{}_{}",
        rows,
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).expect("base dir");

    let mut keep: Vec<Box<dyn std::any::Any + Send + Sync>> = Vec::new();
    let engine = match mode.as_str() {
        "standalone" => open_standalone(&base),
        "manual" => {
            let (e, _s, h) = open_manual(&base);
            keep.push(Box::new(h));
            e
        }
        "raft" => {
            let (e, _s, r, h) = open_raft(&base);
            // Wait for leadership.
            std::thread::sleep(std::time::Duration::from_millis(1500));
            keep.push(Box::new(r));
            keep.push(Box::new(h));
            e
        }
        other => panic!("unknown mode {other}"),
    };
    let _ = &keep;

    fill_day(&engine, rows);
    let (max_ms, all) = rollover_burst(&engine);
    println!("RESULT mode={mode} rows={rows} max_insert_ms={max_ms} all_ms={all:?}");

    // The rollover INSERTs never wait on the build. Confirm the build
    // really ran (and settled) AFTER the latencies were captured, so a
    // 0 ms result cannot mean "seal was skipped".
    esuyo_tsdb::bg_seal::wait_all(&base, std::time::Duration::from_secs(60));
    let s = esuyo_tsdb::bg_seal::stats();
    println!(
        "BGSEAL mode={mode} rows={rows} builds={} publishes={} rebuilds={} retries={} last_build_ms={} max_publish_ms={}",
        s.builds, s.publishes, s.rebuilds, s.retries, s.last_build_ms, s.max_publish_ms
    );

    let _ = std::fs::remove_dir_all(&base);
}
