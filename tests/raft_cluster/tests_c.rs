use super::*;

// ---------------------------------------------------------------------
// Phase 7b Raft write-pipelining safety tests. Concurrent writers on
// the leader exercise `pipeline_reserve`/`client_write_ff`: their
// `start_row` reservations and bridge enqueues interleave freely,
// yet the SM must apply whole batches in an order consistent with
// the reservations (no lost rows, no duplicates, no partial batch,
// no `LogGap`).
// ---------------------------------------------------------------------

/// Spawn `workers` threads that allocate disjoint value ranges from a
/// shared counter starting at `alloc_start` and insert
/// `batch_rows`-row batches on `engine` until the allocation reaches
/// `alloc_max` (or `stop` is set / a write errors). Acked batch bases
/// are reported on the returned channel; each handle returns
/// `(acked_batches, failed)`.
fn start_writers(
    engine: Arc<Engine>,
    workers: usize,
    batch_rows: i64,
    alloc_start: i64,
    alloc_max: i64,
    stop: Arc<AtomicBool>,
) -> (
    Vec<std::thread::JoinHandle<(u64, bool)>>,
    std::sync::mpsc::Receiver<i64>,
) {
    let alloc = Arc::new(AtomicI64::new(alloc_start));
    let (tx, rx) = std::sync::mpsc::channel::<i64>();
    let mut handles = Vec::new();
    for _ in 0..workers {
        let eng = Arc::clone(&engine);
        let alloc = Arc::clone(&alloc);
        let tx = tx.clone();
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            let mut acked: u64 = 0;
            loop {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                let base = alloc.fetch_add(batch_rows, Ordering::SeqCst);
                if base >= alloc_max {
                    break;
                }
                match insert_batch(&eng, base, batch_rows as usize) {
                    Ok(()) => {
                        acked += 1;
                        let _ = tx.send(base);
                        if stop.load(Ordering::SeqCst) {
                            break;
                        }
                    }
                    Err(_) => return (acked, true),
                }
            }
            (acked, false)
        }));
    }
    drop(tx);
    (handles, rx)
}

fn drain_acked(rx: &std::sync::mpsc::Receiver<i64>) -> Vec<i64> {
    let mut out = Vec::new();
    while let Ok(base) = rx.try_recv() {
        out.push(base);
    }
    out
}

/// Every aligned range `[start, start+batch)` (step `batch`) is
/// either fully present or fully absent in `vals` (sorted), values
/// are unique, and every base in `acked` is fully present.
fn assert_batches_atomic(
    vals: &[i64],
    range_start: i64,
    range_end: i64,
    batch: i64,
    acked: &[i64],
) {
    for w in vals.windows(2) {
        assert!(w[0] < w[1], "duplicate rows in values: {:?}", w);
    }
    let mut start = range_start;
    while start < range_end {
        let present = (0..batch)
            .filter(|i| vals.binary_search(&(start + i)).is_ok())
            .count();
        assert!(
            present == 0 || present as i64 == batch,
            "partial batch at base {start}: {present}/{batch} rows present"
        );
        start += batch;
    }
    for &base in acked {
        for i in 0..batch {
            assert!(
                vals.binary_search(&(base + i)).is_ok(),
                "acked batch at {base} lost row {}",
                base + i
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pipelined_concurrent_writers_linearizable() {
    // 6 concurrent writers on the leader, 10-row batches, disjoint
    // value ranges allocated atomically: afterwards the table is
    // exactly the prefix 0..600 (no lost/duplicated rows despite
    // pipelined reservations interleaving), and a concurrent reader
    // only ever observes whole-batch counts, non-decreasing.
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();

    let stop = Arc::new(AtomicBool::new(false));
    let samples: Arc<std::sync::Mutex<Vec<i64>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let reader = {
        let eng = Arc::clone(&leader_engine);
        let stop = Arc::clone(&stop);
        let samples = Arc::clone(&samples);
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                if let Some(n) = try_count(&eng) {
                    samples.lock().expect("samples lock").push(n);
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        })
    };

    let (handles, rx) = start_writers(leader_engine.clone(), 6, 10, 0, 600, Arc::clone(&stop));
    let mut total_acked: u64 = 0;
    let mut any_failed = false;
    for h in handles {
        let (acked, failed) = h.join().expect("writer join");
        total_acked += acked;
        any_failed |= failed;
    }
    stop.store(true, Ordering::SeqCst);
    let _ = reader.join();
    assert!(!any_failed, "a pipelined write failed on a stable leader");
    assert_eq!(total_acked, 60, "expected 60 acked 10-row batches");

    let acked_bases = drain_acked(&rx);
    assert_eq!(acked_bases.len(), 60);
    let mut sorted = acked_bases.clone();
    sorted.sort_unstable();
    let expected: Vec<i64> = (0..600i64).step_by(10).collect();
    assert_eq!(sorted, expected, "acked ranges must tile 0..600 exactly");

    let samples = samples.lock().expect("samples lock").clone();
    for w in samples.windows(2) {
        assert!(w[1] >= w[0], "leader count went backwards: {}", w[0]);
    }
    for &s in &samples {
        assert_eq!(s % 10, 0, "observed partial batch count {s}");
        assert!(s <= 600);
    }

    assert_eq!(count(&leader_engine), 600);
    assert_prefix(&values(&leader_engine), 600);
    for node in &cluster.nodes {
        wait_count(node, 600, Duration::from_secs(25)).await;
    }
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pipelined_leader_kill_at_seeded_points() {
    // >=10 seeded kill points with a concurrent pipelined writer
    // stream in flight on the leader: batches acked before the kill
    // survive on the new leader, each in-flight batch is
    // all-or-nothing, and the restarted old leader converges.
    for seed in 0..10i64 {
        let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
        let mut leader = cluster.create_trades_on_leader().await;
        let prefix_batches = (seed % 4) as usize;
        let mut acked_rows: i64 = 0;
        for _ in 0..prefix_batches {
            leader = cluster.insert_batch_on_leader(acked_rows, 5).await;
            acked_rows += 5;
        }
        let leader_engine = cluster.nodes[leader].eng();

        let stop = Arc::new(AtomicBool::new(false));
        let stream_max = acked_rows + 300;
        let (handles, rx) = start_writers(
            leader_engine.clone(),
            3,
            5,
            acked_rows,
            stream_max,
            Arc::clone(&stop),
        );
        // Seeded kill delay: 120ms..~930ms of pipelined stream.
        tokio::time::sleep(Duration::from_millis(120 + (seed as u64) * 90)).await;
        cluster.kill(leader).await;
        stop.store(true, Ordering::SeqCst);
        for h in handles {
            let _ = h.join();
        }
        let acked_bases = drain_acked(&rx);

        let new_leader = cluster
            .wait_leader_excluding(leader, Duration::from_secs(25))
            .await;
        let new_engine = cluster.nodes[new_leader].eng();
        let vals = values(&new_engine);
        // Sequential prefix intact, stream batches atomic, acked
        // stream batches present.
        assert_prefix(
            &vals[..vals.len().min(acked_rows as usize)],
            acked_rows as usize,
        );
        assert_batches_atomic(&vals, acked_rows, stream_max, 5, &acked_bases);

        // Resume on the new leader with fresh high ranges.
        let resume_base = 900_000 + seed * 1_000;
        for i in 0..4 {
            insert_batch(&new_engine, resume_base + i * 5, 5).expect("resume insert");
        }
        let total_after = (vals.len() + 20) as i64;

        cluster.restart_warm(leader).await;
        for node in &cluster.nodes {
            wait_count(node, total_after, Duration::from_secs(25)).await;
        }
        let leader_applied = cluster.nodes[new_leader].applied();
        for node in &cluster.nodes {
            wait_applied(node, leader_applied, Duration::from_secs(20)).await;
        }
        assert_byte_identical(&cluster).await;
        cluster.stop_all().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pipelined_leader_stepdown_mid_stream() {
    // Partitioning the leader away mid-pipeline: in-flight writes
    // on the old leader must fail (never ack), acked batches survive
    // on the majority leader, and after healing the NEW leader
    // accepts a fresh pipelined stream (counters were poisoned and
    // reseeded, not stale).
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed insert");

    let stop = Arc::new(AtomicBool::new(false));
    let (handles, rx) = start_writers(leader_engine.clone(), 3, 5, 10, 410, Arc::clone(&stop));
    tokio::time::sleep(Duration::from_millis(400)).await;
    cluster.partition(leader);
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    stop.store(true, Ordering::SeqCst);
    for h in handles {
        let _ = h.join();
    }
    let acked_bases = drain_acked(&rx);

    let new_engine = cluster.nodes[new_leader].eng();
    let vals = values(&new_engine);
    assert_batches_atomic(&vals, 0, 410, 5, &acked_bases);
    let present_after_partition = vals.len() as i64;

    // Heal and run a fresh concurrent stream on the new leader:
    // every batch must ack (exercises post-poison reseeding).
    cluster.heal_all();
    let (handles2, rx2) = start_writers(
        new_engine.clone(),
        3,
        10,
        500_000,
        500_000 + 200,
        Arc::new(AtomicBool::new(false)),
    );
    let mut any_failed = false;
    for h in handles2 {
        let (_, failed) = h.join().expect("phase2 writer join");
        any_failed |= failed;
    }
    assert!(!any_failed, "post-stepdown pipelined writes failed");
    let acked2 = drain_acked(&rx2);
    assert_eq!(acked2.len(), 20, "phase2 must ack all 20 batches");

    let total = present_after_partition + 200;
    for node in &cluster.nodes {
        wait_count(node, total, Duration::from_secs(25)).await;
    }
    let leader_applied = cluster.nodes[new_leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(20)).await;
    }
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pipelined_follower_restart_mid_stream() {
    // Kill + warm-restart a follower while pipelined writes stream
    // to the leader: the stream must not stall or lose rows (the
    // remaining quorum commits), and the restarted follower catches
    // up byte-for-byte.
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    let follower = (leader + 1) % 3;

    let stop = Arc::new(AtomicBool::new(false));
    let (handles, rx) = start_writers(leader_engine.clone(), 3, 10, 0, 600, Arc::clone(&stop));
    tokio::time::sleep(Duration::from_millis(250)).await;
    cluster.kill(follower).await;
    tokio::time::sleep(Duration::from_millis(350)).await;
    cluster.restart_warm(follower).await;

    let mut any_failed = false;
    for h in handles {
        let (_, failed) = h.join().expect("writer join");
        any_failed |= failed;
    }
    assert!(!any_failed, "stream failed while a follower was down");
    let acked_bases = drain_acked(&rx);
    assert_eq!(acked_bases.len(), 60);

    assert_eq!(count(&leader_engine), 600);
    assert_prefix(&values(&leader_engine), 600);
    for node in &cluster.nodes {
        wait_count(node, 600, Duration::from_secs(25)).await;
    }
    let leader_applied = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(20)).await;
    }
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

// ---------------------------------------------------------------------
// Phase 7d item 6: failover latency + heal-disruption safety.
// ---------------------------------------------------------------------

/// Live Raft core term (not the watcher mirror): reads the openraft
/// metrics directly, like `RNode::is_leader`.
fn core_term(node: &RNode) -> u64 {
    if let Some(rt) = &node.runtime {
        return rt.raft_handle().metrics().borrow().current_term;
    }
    node.st().term()
}

#[tokio::test(flavor = "multi_thread")]
async fn failover_unavailability_breakdown() {
    // Timestamped failover budget: last ack before the kill -> leader
    // process down -> new leader visible in core metrics -> first
    // acked write on the new leader. This harness runs scaled-down
    // election timeouts (300-600ms vs production 1000-2000ms), so the
    // full last-ack->first-ack unavailability must land well inside
    // the 3s production budget (asserted at 3s here). The segment
    // timings are printed (`--nocapture`) for the manual record:
    // detection is bounded by the election-timeout max, the ack wait
    // by one commit round, and in production the gateway adds at
    // most ~2 status polls (500ms at the 250ms default poll).
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed insert");
    for node in &cluster.nodes {
        wait_count(node, 10, Duration::from_secs(20)).await;
    }
    let last_ack = std::time::Instant::now();

    let kill_start = std::time::Instant::now();
    cluster.kill(leader).await;
    let killed = std::time::Instant::now();

    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(20))
        .await;
    let new_leader_ready = std::time::Instant::now();

    // First acked write on the new leader. NotLeader retries are
    // safe (rejected before propose); an OutcomeUnknown is settled
    // against the linearizable count before any retry, exactly like
    // a real client must.
    let new_engine = cluster.nodes[new_leader].eng();
    let first_ack = loop {
        match insert_batch(&new_engine, 10, 5) {
            Ok(()) => break std::time::Instant::now(),
            Err(Error::NotLeader(_)) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(Error::OutcomeUnknown(_)) => {
                let settle = std::time::Instant::now() + Duration::from_secs(5);
                let mut settled_at = None;
                loop {
                    if try_count(&new_engine) == Some(15) {
                        settled_at = Some(std::time::Instant::now());
                        break;
                    }
                    if std::time::Instant::now() >= settle {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                if let Some(t) = settled_at {
                    break t;
                }
            }
            Err(e) => panic!("post-failover insert: {e:?}"),
        }
    };

    let kill_ms = killed.duration_since(kill_start).as_millis();
    let detection_ms = new_leader_ready.duration_since(killed).as_millis();
    let ack_wait_ms = first_ack.duration_since(new_leader_ready).as_millis();
    let unavailability_ms = first_ack.duration_since(last_ack).as_millis();
    eprintln!(
        "failover breakdown (scaled election {ELECTION_MIN_MS}-{ELECTION_MAX_MS}ms): \
         kill={kill_ms}ms detection={detection_ms}ms ack_wait={ack_wait_ms}ms \
         unavailability(last_ack->first_ack)={unavailability_ms}ms"
    );
    assert!(
        detection_ms <= 3_000,
        "detection segment {detection_ms}ms exceeds the 3s budget"
    );
    assert!(
        unavailability_ms <= 3_000,
        "total unavailability {unavailability_ms}ms exceeds the 3s budget"
    );
    assert_eq!(count(&new_engine), 15);
    assert_prefix(&values(&new_engine), 15);

    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn isolated_follower_heal_converges_no_data_loss() {
    // Phase 7d item 6 disruption safety. openraft 0.9.26 has NO
    // pre-vote (verified in its sources: no PreCandidate state), so a
    // follower cut off for >4 election rounds (2.5s here vs 600ms max
    // timeout) inflates its term campaigning alone — observed term
    // 1 -> 6. The properties that must still hold:
    //   * while partitioned, the healthy leader is undisturbed (same
    //     term, still leader) and quorum writes keep acking;
    //   * on heal, the inflated term may force at most one disruptive
    //     re-election, but safety is unaffected (election restriction:
    //     the stale-log node cannot win; log matching truncates
    //     nothing committed) — the cluster converges byte-identical
    //     with no acked write lost.
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed insert");
    for node in &cluster.nodes {
        wait_count(node, 10, Duration::from_secs(20)).await;
    }
    let follower = (0..3).find(|&i| i != leader).expect("follower");
    let leader_term0 = core_term(&cluster.nodes[leader]);

    cluster.partition(follower);
    tokio::time::sleep(Duration::from_millis(2_500)).await;

    let isolated_term = core_term(&cluster.nodes[follower]);
    let leader_term_iso = core_term(&cluster.nodes[leader]);
    eprintln!(
        "isolated follower term={isolated_term} leader term={leader_term_iso} (baseline leader term={leader_term0})"
    );
    // Documented 0.9.26 behaviour: term inflation while isolated.
    // (If a future openraft adds pre-vote this flips and <https://esuyo.com/tsdb/docs/run/automatic-failover/>
    // must be updated together with this assertion.)
    assert!(
        isolated_term > leader_term_iso,
        "expected term inflation without pre-vote: isolated={isolated_term} leader={leader_term_iso}"
    );
    assert_eq!(
        leader_term_iso, leader_term0,
        "healthy leader term changed during follower isolation"
    );
    assert!(
        cluster.nodes[leader].is_leader(),
        "healthy leader stepped down during follower isolation: {}",
        cluster.nodes[leader].diag()
    );

    // Quorum writes continue on the original leader during isolation.
    insert_batch(&leader_engine, 10, 5).expect("quorum write during isolation");

    cluster.heal_all();
    // The stale node's inflated term forces the old leader down on
    // heal (it learns the higher term from the vote RPC even while
    // denying the vote on log freshness), so a brief leaderless
    // window and one re-election at a higher term are expected. A
    // fresh-log node then wins (election restriction), the stale
    // node catches up via AppendEntries, and the term stabilises —
    // inserts retrying across leaders must ack throughout.
    cluster.insert_batch_on_leader(15, 5).await;
    for node in &cluster.nodes {
        wait_count(node, 20, Duration::from_secs(20)).await;
    }
    let healed_leader = cluster.wait_leader(Duration::from_secs(20)).await;
    let healed_engine = cluster.nodes[healed_leader].eng();
    // Term must be stable across >2 election rounds: no loop.
    let stable_term = core_term(&cluster.nodes[healed_leader]);
    tokio::time::sleep(Duration::from_millis(1_300)).await;
    assert!(
        cluster.nodes[healed_leader].is_leader(),
        "leader lost leadership after stabilising: {}",
        cluster.nodes[healed_leader].diag()
    );
    assert_eq!(
        core_term(&cluster.nodes[healed_leader]),
        stable_term,
        "term still churning after heal: {}",
        cluster.nodes[healed_leader].diag()
    );
    insert_batch(&healed_engine, 20, 5).expect("write on stabilised leader");

    // No acked write lost; every node converges to the exact prefix.
    for node in &cluster.nodes {
        wait_count(node, 25, Duration::from_secs(20)).await;
    }
    assert_prefix(&values(&healed_engine), 25);
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raft_gateway_session_sets_survive_leader_change() {
    // Phase 7e regression (Raft flavour): session SET/SHOW through
    // the gateway must agree on every backend, including across a
    // leader kill mid-loop. Pre-fix, SHOW read-routed to a
    // pre-existing backend connection returned that backend's
    // startup default ('esuyo-gateway') ~1/3 of runs.
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(20)).await;
    for idx in 0..3 {
        cluster.start_pg(idx).await;
    }
    let specs: Vec<NodeSpec> = cluster
        .nodes
        .iter()
        .map(|n| NodeSpec {
            pg_addr: n.pg_addr.expect("pg addr"),
            repl_addr: n.raft_addr.parse().expect("repl addr"),
        })
        .collect();
    let gw = gw_start(GatewayConfig {
        listen: "127.0.0.1:0".parse().expect("gw listen"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        nodes: specs,
        cluster_secret: Some(SECRET.to_vec()),
        backend_user: "esuyo".to_string(),
        backend_password: None,
        backend_auth: AuthMode::Trust,
        max_lag_records: 0,
        max_lag_ms: 0,
        poll_interval_ms: 100,
        wait_for_seq_timeout_ms: 600,
        max_connections: 50,
        idle_timeout_secs: 0,
        log_routing: false,
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
    })
    .await
    .expect("gateway start");
    let gw_port = gw.local_addr().port();

    let client = gw_connect(gw_port).await.expect("gateway connect");
    // DDL + seed through the gateway, retrying across any brief
    // leader-discovery churn (writes are leader-bound).
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match client
            .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)", &[])
            .await
        {
            Ok(_) => break,
            Err(e) if e.to_string().contains("already exists") => break,
            Err(_) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "gateway never completed create"
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match client.execute(&insert_batch_sql(0, 10), &[]).await {
            Ok(_) => break,
            Err(_) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "gateway never completed seed insert"
                );
                let _ = try_count(&cluster.nodes[leader].eng());
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    // Wait until every node has applied the seed before spreading
    // eventual reads: routing uses poll snapshots that can predate
    // the CREATE/INSERT, so a follower can be eligible-by-stale-
    // snapshot while it has not applied the table yet (E42P01) —
    // the same race Bug #20's fix canonicalised with wait_caught_up.
    // (Observed flaking under parallel-suite load: passes alone.)
    for node in &cluster.nodes {
        wait_count(node, 10, Duration::from_secs(30)).await;
    }
    client
        .query("SET esuyo.consistency = 'eventual'", &[])
        .await
        .expect("set eventual");

    // Spread eventual reads across both followers first, so backend
    // connections exist on them before any session SET is recorded.
    for _ in 0..80 {
        let rows = client
            .query("SELECT COUNT(*) FROM trades", &[])
            .await
            .expect("spread read");
        assert_eq!(rows[0].get::<_, i64>(0), 10);
    }

    // SET/SHOW loop with a leader kill in the middle. In eventual
    // mode the follower backends serve throughout the election.
    for i in 0..60i64 {
        if i == 30 {
            cluster.kill(leader).await;
        }
        let val = format!("raft-{i}");
        client
            .execute(&format!("SET application_name = '{val}'"), &[])
            .await
            .unwrap_or_else(|e| panic!("SET round {i}: {e}"));
        let rows = client
            .query("SHOW application_name", &[])
            .await
            .unwrap_or_else(|e| panic!("SHOW round {i}: {e}"));
        assert_eq!(
            rows[0].get::<_, String>(0),
            val,
            "SHOW application_name round {i}; old leader diag: {}",
            cluster.nodes[leader].diag()
        );
    }

    // New leader serves writes again through the gateway.
    cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match client.execute(&insert_batch_sql(10, 5), &[]).await {
            Ok(_) => break,
            Err(_) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "gateway never reached the new leader for writes"
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    let rows = client
        .query("SHOW application_name", &[])
        .await
        .expect("final SHOW");
    assert_eq!(rows[0].get::<_, String>(0), "raft-59");

    gw.shutdown().await;
    cluster.stop_all().await;
}
