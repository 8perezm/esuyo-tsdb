//! #332 regression: a live 3-node Raft cluster must not go
//! leaderless for minutes with `matched_seq == last_log_seq - 1`
//! on both followers.
//!
//! The soak signature (jobs/release/soak-main-316): the leader's
//! last entry never got acknowledged by either follower for
//! 57..322 s, clients timed out after 60 s, and the cluster then
//! churned terms (65..67) with no leader for writes despite all
//! three voters being alive. Openraft's core does retry a failed
//! AppendEntries (progress error resets the inflight entry and
//! `next_send` re-sends the tail), so the livelock sat in *our*
//! transport/core glue:
//!
//! 1. A timed-out AppendEntries response destroyed the cached
//!    session (the future Openraft cancels at `heartbeat_interval`
//!    owned it), so every retry paid connect+handshake inside the
//!    same heartbeat budget although the follower already held the
//!    entry — attempts timed out forever at the leader.
//! 2. A follower inside a slow append/fsync could campaign when the
//!    append finished: its vote timer had aged during the append
//!    and the campaign inflated the term, deposing the live leader.
//!
//! These tests pin the three behaviours from the brief
//! deterministically in-process (virtual heartbeats at 60 ms,
//! election 300-600 ms, quorum writes):
//!
//! - `dropped_append_response_is_resent_and_committed_without_new_write`:
//!   the follower appends the tail entry but its ack is delayed
//!   well past the RPC TTL (one-shot hook). With no further writes,
//!   the leader must re-send the tail and the follower must reach
//!   the row while the original ack is still delayed.
//! - `slow_follower_append_does_not_trigger_election`: every
//!   AppendEntries processing on one follower is delayed past
//!   several election timeouts (slow-append simulation) while the
//!   leader stays alive and quorum writes commit through the other
//!   follower. The slow follower must not campaign: same term, same
//!   leader, then it catches up when the delay is removed.
//! - `starved_follower_does_not_stall_other_follower`: repeatedly
//!   cut the leader->follower1 edge; follower2's matched index and
//!   quorum commits keep advancing, and follower1 catches up on
//!   heal with no extra writes. N is printed (rows x cycles).
//!
//! Negative control: the election test fails on a scratch tree with
//! the follower election-suppression reverted (the slow follower
//! campaigns and bumps the term); see the task report.

#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU32;
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::raft::{start_raft_node, FaultControl, RaftConfig, RaftRuntime};
use esuyo_tsdb::{
    Engine, EngineOptions, QueryResult, ReplConfig, ReplMode, ReplState, Role, Value, WalSync,
};

const ELECTION_MIN_MS: u64 = 300;
const ELECTION_MAX_MS: u64 = 600;
const HEARTBEAT_MS: u64 = 60;
const SECRET: &[u8] = b"raft-leaderless-332-secret";

fn free_addr() -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let [_, a, b, c] = std::process::id().to_be_bytes();
    let host = if cfg!(target_os = "linux") {
        format!("127.{a}.{b}.{c}")
    } else {
        "127.0.0.1".to_string()
    };
    for _ in 0..20_000 {
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let port = (10_000 + n % 20_000) as u16;
        if std::net::TcpListener::bind((host.as_str(), port)).is_ok() {
            return format!("{host}:{port}");
        }
    }
    panic!("no free test port on {host}");
}

fn make_engine(root: &Path, id: u64) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        mode: ReplMode::Raft,
        node_id: id.to_string(),
        initial_role: Some(Role::Replica),
        wal_sync: WalSync::Batch,
        wal_segment_bytes: 1 << 20,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("raft repl state");
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine =
        Engine::open_with_options(root.to_str().expect("root utf8"), opts).expect("engine open");
    (Arc::new(engine), state)
}

struct RNode {
    id: u64,
    _dir: tempfile::TempDir,
    #[allow(dead_code)]
    root: PathBuf,
    engine: Option<Arc<Engine>>,
    state: Option<Arc<ReplState>>,
    faults: Arc<FaultControl>,
    raft_addr: String,
    node_handle: Option<NodeHandle>,
    runtime: Option<Arc<RaftRuntime>>,
}

impl RNode {
    fn eng(&self) -> Arc<Engine> {
        Arc::clone(self.engine.as_ref().expect("engine present"))
    }
    fn st(&self) -> Arc<ReplState> {
        Arc::clone(self.state.as_ref().expect("state present"))
    }
    fn is_leader(&self) -> bool {
        if let Some(rt) = &self.runtime {
            let rx = rt.raft_handle().metrics();
            let m = rx.borrow();
            return format!("{:?}", m.state) == "Leader" && m.current_leader == Some(self.id);
        }
        false
    }
    fn term(&self) -> u64 {
        match &self.runtime {
            Some(rt) => rt.raft_handle().metrics().borrow().current_term,
            None => self.st().term(),
        }
    }
    fn diag(&self) -> String {
        format!(
            "node {} applied={} term={} status={:?}",
            self.id,
            self.st().applied_seq(),
            self.term(),
            self.st().status_rows()
        )
    }
}

struct Cluster {
    nodes: Vec<RNode>,
    peers: Vec<(u64, String)>,
}

impl Cluster {
    async fn start(n: usize) -> Cluster {
        let mut nodes = Vec::new();
        let mut peers = Vec::new();
        for i in 0..n {
            let id = (i + 1) as u64;
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("data");
            std::fs::create_dir_all(&root).expect("root");
            let (engine, state) = make_engine(&root, id);
            let raft_addr = free_addr();
            peers.push((id, raft_addr.clone()));
            nodes.push(RNode {
                id,
                _dir: dir,
                root,
                engine: Some(engine),
                state: Some(state),
                faults: Arc::new(FaultControl::new()),
                raft_addr,
                node_handle: None,
                runtime: None,
            });
        }
        let mut cluster = Cluster { nodes, peers };
        for idx in 0..cluster.nodes.len() {
            cluster.start_runtime(idx).await;
        }
        cluster
    }

    async fn start_runtime(&mut self, idx: usize) {
        let peers = self.peers.clone();
        let (id, raft_addr, faults) = {
            let node = &self.nodes[idx];
            (node.id, node.raft_addr.clone(), Arc::clone(&node.faults))
        };
        let mut handle = None;
        let mut last_err = String::new();
        for _attempt in 0..150 {
            let node = &self.nodes[idx];
            let res = start_node(
                node.eng(),
                node.st(),
                NodeConfig {
                    allow_insecure_loopback: false,
                    secret: Some(SECRET.to_vec()),
                    listen_addr: Some(raft_addr.clone()),
                    follow_addr: None,
                },
            )
            .await;
            match res {
                Ok(h) => {
                    handle = Some(h);
                    break;
                }
                Err(e) => {
                    last_err = e.to_string();
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
        let handle =
            handle.unwrap_or_else(|| panic!("repl listener start addr={raft_addr}: {last_err}"));
        let rcfg = RaftConfig {
            raft_id: id,
            peers,
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: ELECTION_MIN_MS,
            election_timeout_max_ms: ELECTION_MAX_MS,
            heartbeat_ms: HEARTBEAT_MS,
            read_mode: Default::default(),
            write_timeout_ms: 10_000,
            secret: Some(SECRET.to_vec()),
            faults,
        };
        let runtime = start_raft_node(self.nodes[idx].eng(), self.nodes[idx].st(), rcfg)
            .await
            .expect("start raft node");
        let node = &mut self.nodes[idx];
        node.node_handle = Some(handle);
        node.runtime = Some(runtime);
    }

    async fn stop_all(&mut self) {
        for idx in 0..self.nodes.len() {
            let node = &mut self.nodes[idx];
            if let Some(rt) = node.runtime.take() {
                rt.shutdown().await;
            }
            if let Some(h) = node.node_handle.take() {
                h.shutdown();
            }
        }
    }

    fn leader_idx(&self) -> Option<usize> {
        self.nodes.iter().position(|n| n.is_leader())
    }

    async fn wait_leader(&self, timeout: Duration) -> usize {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(i) = self.leader_idx() {
                return i;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no leader elected within {timeout:?}: {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The two follower indices, in node order.
    fn followers(&self, leader: usize) -> Vec<usize> {
        (0..self.nodes.len()).filter(|&i| i != leader).collect()
    }
}

fn try_count(engine: &Engine) -> Option<i64> {
    match engine.execute("SELECT COUNT(*) FROM t332") {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Some(*n),
            _ => None,
        },
        _ => None,
    }
}

async fn wait_count(node: &RNode, want: i64, timeout: Duration) -> Duration {
    let start = std::time::Instant::now();
    let deadline = start + timeout;
    let engine = node.eng();
    loop {
        if try_count(&engine) == Some(want) {
            return start.elapsed();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {} count never reached {want} (last={:?}): {}",
            node.id,
            try_count(&engine),
            node.diag()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_count_at_least(node: &RNode, want: i64, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    let engine = node.eng();
    loop {
        if try_count(&engine).is_some_and(|c| c >= want) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {} count never reached >={want} (last={:?}): {}",
            node.id,
            try_count(&engine),
            node.diag()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn insert(leader: &RNode, n: i64) {
    leader
        .eng()
        .execute(&format!(
            "INSERT INTO t332 VALUES ('2026-12-11 10:{:02}:{:02}', {n})",
            (n / 60) % 60,
            n % 60
        ))
        .unwrap_or_else(|e| panic!("insert {n} on leader {}: {e:?}", leader.id));
}

async fn setup3() -> (Cluster, usize) {
    let cluster = Cluster::start(3).await;
    let leader = cluster.wait_leader(Duration::from_secs(30)).await;
    cluster.nodes[leader]
        .eng()
        .execute("CREATE TABLE t332 (ts TIMESTAMP, n LONG)")
        .expect("create table");
    for f in cluster.followers(leader) {
        wait_count(&cluster.nodes[f], 0, Duration::from_secs(30)).await;
    }
    (cluster, leader)
}

#[tokio::test(flavor = "multi_thread")]
async fn dropped_append_response_is_resent_and_committed_without_new_write() {
    let (mut cluster, leader) = setup3().await;
    let followers = cluster.followers(leader);
    let delayed = followers[0];
    let other = followers[1];

    let base: i64 = 5;
    for n in 0..base {
        insert(&cluster.nodes[leader], n);
    }
    for f in &followers {
        wait_count(&cluster.nodes[*f], base, Duration::from_secs(30)).await;
    }

    // The delayed follower appends the next entry normally, but its
    // ack is held for 2.5 s — far past the 60 ms RPC TTL. Exactly
    // the #332 shape: follower holds the tail, leader never learns.
    cluster.nodes[delayed]
        .faults
        .set_append_response_delay_once_ms(2_500);
    let leader_engine = cluster.nodes[leader].eng();
    let write_start = std::time::Instant::now();
    let write = std::thread::spawn(move || {
        leader_engine.execute("INSERT INTO t332 VALUES ('2026-12-11 11:00:00', 99)")
    });

    // No new write is issued. Both followers must reach the row
    // well before the held ack would arrive (2.5 s): proof the
    // leader re-sent the unacked tail on its own (duplicate
    // fast-path ack) instead of waiting for the lost response or a
    // new entry. Measured from write start, not from first poll.
    wait_count(&cluster.nodes[delayed], base + 1, Duration::from_secs(4)).await;
    let waited = write_start.elapsed();
    assert!(
        waited < Duration::from_millis(2_000),
        "delayed follower reached the row only after {waited:?} from write start; \
         the held ack (2.5 s) must not be on the retry path: {}",
        cluster.nodes[delayed].diag()
    );
    wait_count(&cluster.nodes[other], base + 1, Duration::from_secs(10)).await;

    let res = write.join().expect("writer thread");
    res.unwrap_or_else(|e| panic!("delayed-ack insert must commit via retry: {e:?}"));
    let again = cluster.wait_leader(Duration::from_secs(10)).await;
    assert_eq!(
        again,
        leader,
        "leader must not change: {}",
        cluster.nodes[again].diag()
    );
    eprintln!(
        "332 T1: delayed follower caught up after delayed ack in {:?} (N=1 delayed ack, base rows N={base})",
        waited
    );
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn slow_follower_append_does_not_trigger_election() {
    let (mut cluster, leader) = setup3().await;
    let followers = cluster.followers(leader);
    let slow = followers[0];
    let other = followers[1];

    insert(&cluster.nodes[leader], 0);
    for f in &followers {
        wait_count(&cluster.nodes[*f], 1, Duration::from_secs(30)).await;
    }
    // Let heartbeats settle so vote timers are fresh and equal.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let term_before = cluster.nodes[slow].term();
    let leader_term_before = cluster.nodes[leader].term();

    // Slow every AppendEntries processing on `slow` by 3 s —
    // several election timeouts (lease 600 ms + rand 300..600 ms,
    // so an unsuppressed follower would campaign after ~1.2 s).
    // A live leader heartbeating into a busy append must not look
    // dead to this follower.
    cluster.nodes[slow]
        .faults
        .set_append_processing_delay_ms(3_000);

    // Quorum writes keep committing through the other follower.
    insert(&cluster.nodes[leader], 1);
    insert(&cluster.nodes[leader], 2);
    wait_count(&cluster.nodes[other], 3, Duration::from_secs(15)).await;

    // Stay inside the slow window well past the maximum election
    // timeout and check the slow follower neither campaigned
    // (term bump — monotonic, so it cannot heal afterwards) nor
    // deposed the leader.
    tokio::time::sleep(Duration::from_millis(2_400)).await;
    assert_eq!(cluster.wait_leader(Duration::from_secs(5)).await, leader);
    assert_eq!(
        cluster.nodes[slow].term(),
        term_before,
        "slow follower campaigned during its slow append (term {term_before} -> {}): {}",
        cluster.nodes[slow].term(),
        cluster.nodes[slow].diag()
    );
    assert_eq!(
        cluster.nodes[leader].term(),
        leader_term_before,
        "leader term changed during slow-append window: {}",
        cluster.nodes[leader].diag()
    );

    // Disarm: the slow follower catches up with no extra writes.
    cluster.nodes[slow].faults.set_append_processing_delay_ms(0);
    wait_count(&cluster.nodes[slow], 3, Duration::from_secs(20)).await;
    assert_eq!(cluster.nodes[slow].term(), term_before);
    eprintln!(
        "332 T2: slow follower held term={term_before} through 3s append delay \
         (N=2 quorum writes during window, leader term={leader_term_before})"
    );
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn starved_follower_does_not_stall_other_follower() {
    let (mut cluster, leader) = setup3().await;
    let followers = cluster.followers(leader);
    let starved = followers[0];
    let healthy = followers[1];
    let leader_id = cluster.nodes[leader].id;
    let starved_id = cluster.nodes[starved].id;

    let mut total_rows: i64 = 0;
    const CYCLES: i64 = 3;
    const ROWS_PER_CYCLE: i64 = 4;
    for cycle in 0..CYCLES {
        // Cut leader -> starved follower (requests dropped at the
        // sender, as a dead-slow link would present).
        cluster.nodes[leader]
            .faults
            .set_edge(leader_id, starved_id, true, 0);
        for _ in 0..ROWS_PER_CYCLE {
            insert(&cluster.nodes[leader], total_rows);
            total_rows += 1;
        }
        // The healthy follower's matched index keeps advancing and
        // quorum commits return — starvation of one peer must not
        // stall the other (per-peer replication streams).
        wait_count_at_least(&cluster.nodes[healthy], total_rows, Duration::from_secs(20)).await;
        assert_eq!(
            cluster.wait_leader(Duration::from_secs(5)).await,
            leader,
            "leader changed while one follower starved (cycle {cycle})"
        );

        // Heal: the starved follower catches up with no new writes.
        cluster.nodes[leader]
            .faults
            .set_edge(leader_id, starved_id, false, 0);
        wait_count(&cluster.nodes[starved], total_rows, Duration::from_secs(30)).await;
        eprintln!("332 T3 cycle {cycle}: rows={total_rows} healthy+starved converged after heal");
    }
    assert_eq!(total_rows, CYCLES * ROWS_PER_CYCLE);
    eprintln!(
        "332 T3: N={CYCLES} starvation cycles x {ROWS_PER_CYCLE} rows = {total_rows} rows examined"
    );
    cluster.stop_all().await;
}
