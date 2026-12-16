//! Phase 5a replication overhead spot benchmark.
//!
//! Compares multi-row INSERT throughput (batches of 100 rows per
//! statement) for: plain disk engine, leader-only (WAL on), leader +
//! replica with ack_mode=local, and leader + replica with
//! ack_mode=replicas=1 (the client waits for the replica ack).
//!
//! Usage: `cargo run --release --example repl_bench -- [total_rows]`

use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::net::{start_node, NodeConfig};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{AckMode, Engine, EngineOptions, ReplConfig, ReplState};

const BATCH: usize = 100;

fn batch_sql(base: usize, n: usize) -> String {
    let mut values = String::with_capacity(n * 40);
    for i in 0..n {
        let idx = base + i;
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S{}', {})",
            idx % 60,
            (idx * 13) % 60,
            idx % 7,
            100.0 + idx as f64
        ));
    }
    format!("INSERT INTO trades VALUES {values}")
}

fn run_workload(label: &str, engine: &Engine, total_rows: usize, create: bool) {
    if create {
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
    }
    let stmts = total_rows / BATCH;
    let mut elapsed = Duration::ZERO;
    let mut first = true;
    for s in 0..stmts {
        let sql = batch_sql(s * BATCH, BATCH);
        let t0 = Instant::now();
        engine.execute(&sql).expect("insert batch");
        let dt = t0.elapsed();
        if first {
            first = false; // warmup statement excluded below via min-tracking reset
        } else {
            elapsed += dt;
        }
    }
    let measured_stmts = stmts.saturating_sub(1).max(1);
    let measured_rows = measured_stmts * BATCH;
    let secs = elapsed.as_secs_f64();
    println!(
        "| {label} | {stmts} | {measured_rows} | {:.1} | {:.0} | {:.2} |",
        secs * 1e3,
        measured_rows as f64 / secs,
        secs * 1e3 / measured_stmts as f64
    );
}

fn repl_engine(
    root: &std::path::Path,
    role: Role,
    node: &str,
    ack_mode: AckMode,
) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        wal_sync: esuyo_tsdb::WalSync::Batch,
        ack_mode,
        ack_timeout_ms: 10_000,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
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

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let total_rows: usize = args
        .iter()
        .find(|a| !a.starts_with("--"))
        .map(|a| a.parse().expect("rows must be a number"))
        .unwrap_or(20_000);
    let base = std::env::temp_dir().join(format!("esuyo_repl_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).expect("bench dir");
    println!("# esuyo-tsdb replication overhead (spot numbers)");
    println!();
    println!("- total rows: {total_rows}, batch: {BATCH} rows/statement");
    println!("- wal-sync: batch, ack-timeout: 10000 ms");
    println!();
    println!("| scenario | statements | rows | time (ms) | rows/s | ms/stmt |");
    println!("|---|---:|---:|---:|---:|---:|");

    // 1. Plain disk engine, no replication.
    {
        let engine = Engine::open(base.join("plain")).expect("plain engine");
        run_workload("no replication (disk)", &engine, total_rows, true);
    }

    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let secret = b"repl-bench-secret".to_vec();

    // 2 + 3. Leader only (WAL), then leader + replica (ack local).
    rt.block_on(async {
        let (leader, leader_state) = repl_engine(
            &base.join("leader-local"),
            Role::Leader,
            "leader",
            AckMode::Local,
        );
        let leader_node = start_node(
            Arc::clone(&leader),
            Arc::clone(&leader_state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: None,
            },
        )
        .await
        .expect("leader node");
        run_workload("leader only, ack=local (WAL)", &leader, total_rows, true);

        let leader_addr = leader_node
            .repl_addr()
            .expect("leader repl addr")
            .to_string();
        let (replica, replica_state) = repl_engine(
            &base.join("replica-local"),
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
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: Some(leader_addr),
            },
        )
        .await
        .expect("replica node");
        // Give the follower a moment to subscribe before CREATE.
        tokio::time::sleep(Duration::from_millis(300)).await;
        // Table already created on this leader above; the replica picks
        // it up via the log/snapshot when it subscribes.
        run_workload("leader+replica, ack=local", &leader, total_rows, false);
    });

    // 4. Leader + replica, ack=replicas=1 (client waits for replica ack).
    rt.block_on(async {
        let (leader, leader_state) = repl_engine(
            &base.join("leader-ack"),
            Role::Leader,
            "leader",
            AckMode::Replicas(1),
        );
        let leader_node = start_node(
            Arc::clone(&leader),
            Arc::clone(&leader_state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: None,
            },
        )
        .await
        .expect("leader node");
        let leader_addr = leader_node
            .repl_addr()
            .expect("leader repl addr")
            .to_string();
        let (replica, replica_state) = repl_engine(
            &base.join("replica-ack"),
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
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: Some(leader_addr),
            },
        )
        .await
        .expect("replica node");
        tokio::time::sleep(Duration::from_millis(500)).await;
        run_workload("leader+replica, ack=replicas=1", &leader, total_rows, true);
    });

    println!();
    println!("note: single timed run per scenario after the first (warmup) statement, in-process on loopback.");
    let _ = std::fs::remove_dir_all(&base);
}
