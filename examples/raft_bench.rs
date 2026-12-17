//! Phase 6a Raft ingest spot benchmark.
//!
//! In-process loopback clusters (release build): 1-node and 3-node
//! Raft (openraft over the repl TCP transport, wal-sync batch) vs the
//! manual leader+replica `ack=replicas=1` path from Phase 5b. Shapes:
//! 1-row and 100-row statements, 1 client and 4 concurrent clients
//! (disjoint value ranges; the leader's write gate assigns positional
//! `start_row`s). Also times leader `SELECT count(*)` under ReadIndex
//! vs read-mode none for the linearizable-read overhead.
//!
//! Usage: `cargo run --release --example raft_bench`
//!
//! Single timed run per scenario after one warmup statement; treat as
//! spot numbers (machine load/power state not recorded).

#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::raft::{
    start_raft_node, FaultControl, RaftConfig, RaftReadMode, RaftRuntime,
};
use esuyo_tsdb::{
    AckMode, Engine, EngineOptions, Error, ReplConfig, ReplMode, ReplState, Role, WalSync,
};

const SECRET: &[u8] = b"raft-bench-secret";

fn batch_sql(base: i64, n: usize) -> String {
    let mut values = String::with_capacity(n * 40);
    for i in 0..n {
        let idx = base + i as i64;
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', {})",
            (idx / 60) % 60,
            idx % 60,
            idx
        ));
    }
    format!("INSERT INTO trades VALUES {values}")
}

fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind free port");
    let addr = l.local_addr().expect("local addr").to_string();
    drop(l);
    addr
}

struct RaftNode {
    engine: Arc<Engine>,
    state: Arc<ReplState>,
    runtime: Arc<RaftRuntime>,
    _handle: NodeHandle,
}

async fn start_raft_cluster(base: &Path, n: usize, read_mode: RaftReadMode) -> Vec<RaftNode> {
    let mut addrs: Vec<String> = Vec::new();
    for _ in 0..n {
        addrs.push(free_addr());
    }
    let peers: Vec<(u64, String)> = addrs
        .iter()
        .enumerate()
        .map(|(i, a)| ((i + 1) as u64, a.clone()))
        .collect();
    let mut nodes = Vec::new();
    for (i, addr) in addrs.iter().enumerate() {
        let id = (i + 1) as u64;
        let root = base.join(format!("raft{}-{read_mode:?}-{id}", n));
        std::fs::create_dir_all(&root).expect("root");
        let rcfg = ReplConfig {
            mode: ReplMode::Raft,
            node_id: id.to_string(),
            initial_role: Some(Role::Replica),
            wal_sync: WalSync::Batch,
            ..Default::default()
        };
        let state = ReplState::new(root.clone(), rcfg).expect("state");
        let engine = Arc::new(
            Engine::open_with_options(
                &root,
                EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine"),
        );
        let handle = start_node(
            Arc::clone(&engine),
            Arc::clone(&state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(SECRET.to_vec()),
                listen_addr: Some(addr.clone()),
                follow_addr: None,
            },
        )
        .await
        .expect("listener");
        let runtime = start_raft_node(
            Arc::clone(&engine),
            Arc::clone(&state),
            RaftConfig {
                raft_id: id,
                peers: peers.clone(),
                dial_overrides: BTreeMap::new(),
                election_timeout_min_ms: 1000,
                election_timeout_max_ms: 2000,
                heartbeat_ms: 150,
                read_mode,
                write_timeout_ms: 0,
                secret: Some(SECRET.to_vec()),
                faults: Arc::new(FaultControl::new()),
            },
        )
        .await
        .expect("raft node");
        nodes.push(RaftNode {
            engine,
            state,
            runtime,
            _handle: handle,
        });
    }
    nodes
}

async fn wait_leader(nodes: &[RaftNode]) -> usize {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for (i, n) in nodes.iter().enumerate() {
            if n.state.raft_info().raft_state == "leader" {
                return i;
            }
        }
        assert!(Instant::now() < deadline, "no leader elected");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn create_on_leader(nodes: &[RaftNode]) {
    // Retry across brief leader changes right after election.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for n in nodes {
            if n.state.raft_info().raft_state == "leader" {
                match n
                    .engine
                    .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
                {
                    Ok(_) => return,
                    Err(Error::TableExists(_)) => return,
                    Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                    Err(e) => panic!("create: {e:?}"),
                }
            }
        }
        assert!(Instant::now() < deadline, "create never succeeded");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Timed ingest. Returns (rows, stmts, elapsed). One warmup statement
/// (first batch) is excluded from the elapsed total for clients=1;
/// for clients>1 the wall time of all worker threads is measured.
fn run_ingest(
    engine: &Arc<Engine>,
    label: &str,
    batch_rows: usize,
    stmts_per_client: usize,
    clients: usize,
    next_base: &mut i64,
) {
    let total_stmts = stmts_per_client * clients;
    let total_rows = total_stmts * batch_rows;
    let elapsed = if clients == 1 {
        let mut acc = Duration::ZERO;
        for s in 0..stmts_per_client {
            let sql = batch_sql(*next_base + (s * batch_rows) as i64, batch_rows);
            let t0 = Instant::now();
            engine.execute(&sql).expect("insert");
            if s > 0 {
                acc += t0.elapsed();
            }
        }
        *next_base += (stmts_per_client * batch_rows) as i64;
        Duration::from_secs_f64(
            acc.as_secs_f64() * stmts_per_client as f64
                / stmts_per_client.saturating_sub(1).max(1) as f64,
        )
    } else {
        let mut handles = Vec::new();
        for c in 0..clients {
            let eng = Arc::clone(engine);
            let h = std::thread::spawn(move || {
                let base = (c * stmts_per_client * batch_rows) as i64;
                for s in 0..stmts_per_client {
                    let sql = batch_sql(base + (s * batch_rows) as i64, batch_rows);
                    eng.execute(&sql).expect("insert (client)");
                }
            });
            handles.push(h);
        }
        let t0 = Instant::now();
        for h in handles {
            h.join().expect("client thread");
        }
        *next_base += total_rows as i64;
        t0.elapsed()
    };
    let secs = elapsed.as_secs_f64();
    println!(
        "| {label} | {total_stmts} | {total_rows} | {:.1} | {:.0} | {:.2} |",
        secs * 1e3,
        total_rows as f64 / secs,
        secs * 1e3 / total_stmts as f64
    );
}

fn time_reads(engine: &Engine, runs: usize) -> f64 {
    let mut times: Vec<f64> = Vec::new();
    for _ in 0..runs {
        let t0 = Instant::now();
        engine
            .execute("SELECT count(*) FROM trades")
            .expect("count");
        times.push(t0.elapsed().as_secs_f64() * 1e3);
    }
    times.sort_by(|a, b| a.partial_cmp(b).expect("cmp"));
    times[times.len() / 2]
}

fn manual_engine(
    root: &Path,
    role: Role,
    node: &str,
    ack_mode: AckMode,
) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        wal_sync: WalSync::Batch,
        ack_mode,
        ack_timeout_ms: 10_000,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("state");
    state.set_role(role).expect("role");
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

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let mut args = std::env::args().skip(1);
    let _quick = args.any(|a| a == "--quick");
    let base = std::env::temp_dir().join(format!("esuyo_raft_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).expect("bench dir");

    println!("# esuyo-tsdb Phase 6a Raft ingest (spot numbers)");
    println!();
    println!("- in-process loopback, wal-sync batch, election 1000-2000 ms, heartbeat 150 ms");
    println!("- single timed run per scenario (first statement excluded for 1 client)");
    println!();
    println!("| scenario | statements | rows | time (ms) | rows/s | ms/stmt |");
    println!("|---|---:|---:|---:|---:|---:|");

    // 1-node Raft.
    {
        let nodes = start_raft_cluster(&base, 1, RaftReadMode::ReadIndex).await;
        let li = wait_leader(&nodes).await;
        create_on_leader(&nodes);
        let eng = &nodes[li].engine;
        let mut next: i64 = 0;
        run_ingest(
            eng,
            "raft 1-node, 1-row stmts, 1 client",
            1,
            1000,
            1,
            &mut next,
        );
        run_ingest(
            eng,
            "raft 1-node, 100-row stmts, 1 client",
            100,
            200,
            1,
            &mut next,
        );
        run_ingest(
            eng,
            "raft 1-node, 100-row stmts, 4 clients",
            100,
            50,
            4,
            &mut next,
        );
        run_ingest(
            eng,
            "raft 1-node, 100-row stmts, 8 clients",
            100,
            100,
            8,
            &mut next,
        );
        for n in &nodes {
            n.runtime.shutdown().await;
        }
    }

    // 3-node Raft (readindex) + read overhead.
    {
        let nodes = start_raft_cluster(&base, 3, RaftReadMode::ReadIndex).await;
        let li = wait_leader(&nodes).await;
        create_on_leader(&nodes);
        let eng = &nodes[li].engine;
        let mut next: i64 = 0;
        run_ingest(
            eng,
            "raft 3-node, 1-row stmts, 1 client",
            1,
            1000,
            1,
            &mut next,
        );
        run_ingest(
            eng,
            "raft 3-node, 100-row stmts, 1 client",
            100,
            200,
            1,
            &mut next,
        );
        run_ingest(
            eng,
            "raft 3-node, 100-row stmts, 4 clients",
            100,
            50,
            4,
            &mut next,
        );
        // Phase 7d item 6 target shape: 8 clients.
        run_ingest(
            eng,
            "raft 3-node, 100-row stmts, 8 clients",
            100,
            100,
            8,
            &mut next,
        );
        let med = time_reads(eng, 100);
        println!();
        println!("ReadIndex overhead (leader SELECT count(*), median of 100): {med:.3} ms");
        for n in &nodes {
            n.runtime.shutdown().await;
        }
    }

    // Manual leader+replica ack=replicas=1 (Phase 5b comparison).
    {
        let (leader, leader_state) = manual_engine(
            &base.join("manual-leader"),
            Role::Leader,
            "leader",
            AckMode::Replicas(1),
        );
        let leader_node = start_node(
            Arc::clone(&leader),
            Arc::clone(&leader_state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(SECRET.to_vec()),
                listen_addr: Some(free_addr()),
                follow_addr: None,
            },
        )
        .await
        .expect("leader listener");
        let leader_addr = leader_node.repl_addr().expect("leader addr").to_string();
        let (replica, replica_state) = manual_engine(
            &base.join("manual-replica"),
            Role::Replica,
            "replica",
            AckMode::Local,
        );
        replica_state
            .set_leader_addr(Some(leader_addr.clone()))
            .expect("leader addr");
        let _replica_node = start_node(
            Arc::clone(&replica),
            Arc::clone(&replica_state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(SECRET.to_vec()),
                listen_addr: Some(free_addr()),
                follow_addr: Some(leader_addr),
            },
        )
        .await
        .expect("replica listener");
        tokio::time::sleep(Duration::from_millis(500)).await;
        leader
            .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
            .expect("manual create");
        let mut next: i64 = 0;
        run_ingest(
            &leader,
            "manual ack=replicas=1, 1-row stmts, 1 client",
            1,
            1000,
            1,
            &mut next,
        );
        run_ingest(
            &leader,
            "manual ack=replicas=1, 100-row stmts, 1 client",
            100,
            200,
            1,
            &mut next,
        );
        run_ingest(
            &leader,
            "manual ack=replicas=1, 100-row stmts, 4 clients",
            100,
            50,
            4,
            &mut next,
        );
        leader_node.shutdown();
    }

    // Read-mode none leader read median (for ReadIndex overhead delta).
    {
        let nodes = start_raft_cluster(&base, 3, RaftReadMode::None).await;
        let li = wait_leader(&nodes).await;
        create_on_leader(&nodes);
        let eng = &nodes[li].engine;
        let mut next: i64 = 0;
        run_ingest(
            eng,
            "raft 3-node read-none (seed rows for read timing)",
            100,
            20,
            1,
            &mut next,
        );
        let med = time_reads(eng, 100);
        println!();
        println!("read-mode none leader SELECT count(*) median of 100: {med:.3} ms");
        for n in &nodes {
            n.runtime.shutdown().await;
        }
    }

    let _: PathBuf = base.clone();
    let _ = std::fs::remove_dir_all(&base);
}
