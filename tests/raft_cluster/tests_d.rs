use super::*;

// ---------------------------------------------------------------------
// A1 (atomic COPY design §10): a single-statement multi-partition
// INSERT must never be partially visible on a follower while its
// Raft entry applies there. Each round is one statement of
// DATES*PER_DATE rows tagged with the round number in `qty`; a
// follower reader counting that round must see only 0 or the full
// round size. Transient read errors (election churn) are skipped;
// a successful count is asserted exactly.
// ---------------------------------------------------------------------

fn vis_insert_sql_raft(round: i64, dates: usize, per_date: usize) -> String {
    let mut values = String::with_capacity(dates * per_date * 40);
    for d in 0..dates {
        for i in 0..per_date {
            if !values.is_empty() {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-{:02} 10:{:02}:{:02}', {})",
                d + 1,
                (i / 60) % 60,
                i % 60,
                round
            ));
        }
    }
    format!("INSERT INTO vis VALUES {values}")
}

fn try_vis_count_qty(engine: &Engine, round: i64) -> Option<i64> {
    match engine.execute(&format!("SELECT COUNT(*) FROM vis WHERE qty = {round}")) {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Some(*n),
            _ => None,
        },
        _ => None,
    }
}

fn try_vis_count_all(engine: &Engine) -> Option<i64> {
    match engine.execute("SELECT COUNT(*) FROM vis") {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Some(*n),
            _ => None,
        },
        _ => None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn insert_statement_never_partially_visible_on_raft_follower() {
    use std::sync::atomic::AtomicBool;
    use std::sync::Mutex as StdMutex;
    const DATES: usize = 6;
    const PER_DATE: usize = 1000;
    const ROUNDS: i64 = 12;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    cluster.create_trades_on_leader().await;
    // Create + warmup insert on whoever is leader *now*, retrying
    // across leader changes (routine under parallel-suite load: the
    // observed leader can step down between election observation and
    // the propose — see `insert_batch_on_leader`). OutcomeUnknown is
    // settled against the leader's linearizable count before any
    // retry, exactly like a real client must.
    let full = (DATES * PER_DATE) as i64;
    {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            let idx = cluster.wait_leader(Duration::from_secs(20)).await;
            match cluster.nodes[idx]
                .eng()
                .execute("CREATE TABLE vis (ts TIMESTAMP, qty LONG)")
            {
                Ok(_) => break,
                Err(Error::TableExists(_)) => break,
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                Err(e) => panic!("create vis: {e:?}"),
            }
            assert!(
                std::time::Instant::now() < deadline,
                "create vis never acked"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        'warmup: loop {
            let idx = cluster.wait_leader(Duration::from_secs(20)).await;
            match cluster.nodes[idx]
                .eng()
                .execute(&vis_insert_sql_raft(0, DATES, PER_DATE))
            {
                Ok(_) => break 'warmup,
                Err(Error::NotLeader(_)) => {}
                Err(Error::OutcomeUnknown(_)) => {
                    let settle = std::time::Instant::now() + Duration::from_secs(15);
                    loop {
                        if let Some(lidx) = cluster.leader_idx() {
                            if matches!(
                                try_vis_count_qty(&cluster.nodes[lidx].eng(), 0),
                                Some(n) if n >= full
                            ) {
                                break 'warmup;
                            }
                        }
                        if std::time::Instant::now() >= settle {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
                Err(e) => panic!("warmup insert: {e:?}"),
            }
            assert!(
                std::time::Instant::now() < deadline,
                "warmup insert never acked"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let leader = cluster.wait_leader(Duration::from_secs(20)).await;
    let applied = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, applied, Duration::from_secs(20)).await;
    }

    let follower = (0..cluster.nodes.len())
        .find(|&i| i != leader)
        .expect("a follower");
    let done = Arc::new(AtomicBool::new(false));
    let current = Arc::new(std::sync::atomic::AtomicI64::new(0));
    let failure: Arc<StdMutex<Option<String>>> = Arc::new(StdMutex::new(None));
    let mut readers = Vec::new();
    for _ in 0..3 {
        let engine = cluster.nodes[follower].eng();
        let done = Arc::clone(&done);
        let current = Arc::clone(&current);
        let failure = Arc::clone(&failure);
        readers.push(std::thread::spawn(move || {
            while !done.load(Ordering::SeqCst) {
                let round = current.load(Ordering::SeqCst);
                if round == 0 {
                    continue;
                }
                // Fast total-count probe: every completed statement
                // adds exactly `full` rows (warmup included), so the
                // visible total must always be a multiple of `full`.
                if let Some(n) = try_vis_count_all(&engine) {
                    if n % full != 0 {
                        let mut slot = failure.lock().expect("failure lock");
                        if slot.is_none() {
                            *slot = Some(format!(
                                "raft follower saw partial statement: round {round} \
                                 total {n}, expected a multiple of {full}"
                            ));
                        }
                        return;
                    }
                }
                // Pace the observers: three busy-spinning readers can
                // saturate every core on a small Windows laptop and
                // starve the Raft heartbeat/RPC tasks past their
                // TTL — and, once the observed follower is itself
                // elected leader, can starve the SM apply's publish
                // lock behind back-to-back shared acquisitions.
                // Millisecond pacing still samples hundreds of times
                // across each round's apply (publish windows are
                // tens of ms) while leaving the cluster CPU and the
                // publish gate room to make progress.
                std::thread::sleep(Duration::from_millis(2));
            }
        }));
    }

    // Writer follows leadership: under parallel-suite load the leader
    // can step down mid-test (election timers are 300-600ms), and a
    // fixed-leader writer would fail with NotLeader even though the
    // cluster is healthy. NotLeader (refused pre-proposal) retries on
    // the new leader; OutcomeUnknown is settled against the current
    // leader's linearizable count before any retry (same contract as
    // `insert_batch_on_leader`).
    let writer_engines: Vec<Arc<Engine>> = cluster.nodes.iter().map(|n| n.eng()).collect();
    let writer_runtimes: Vec<Arc<RaftRuntime>> = cluster
        .nodes
        .iter()
        .map(|n| Arc::clone(n.runtime.as_ref().expect("runtime")))
        .collect();
    let writer_current = Arc::clone(&current);
    let (tx, rx) = std::sync::mpsc::channel::<std::result::Result<(), String>>();
    std::thread::spawn(move || {
        let probe_leader = |runtimes: &[Arc<RaftRuntime>]| -> Option<usize> {
            runtimes.iter().position(|rt| {
                let m = rt.raft_handle().metrics().borrow().clone();
                format!("{:?}", m.state) == "Leader" && m.current_leader == Some(rt.self_id())
            })
        };
        let res = (|| -> std::result::Result<(), String> {
            for round in 1..=ROUNDS {
                writer_current.store(round, Ordering::SeqCst);
                let sql = vis_insert_sql_raft(round, DATES, PER_DATE);
                // Generous: one attempt can legitimately burn the
                // bridge's 10s ack wait plus a freshly-elected
                // leader's applied-through-log wait (write_timeout +
                // 30s) before refusing, and under parallel-suite
                // load several attempts may be needed to land a
                // commit. The deadline bounds liveness only; the
                // visibility assertions are unaffected.
                let deadline = std::time::Instant::now() + Duration::from_secs(180);
                'round: loop {
                    if let Some(idx) = probe_leader(&writer_runtimes) {
                        // At-least-once retry hygiene: a previous
                        // attempt may have committed after its ack
                        // timed out (bridge deadline under load). The
                        // leader's linearizable count says so; never
                        // insert a second copy on top of a landed one
                        // if we can see it (>= full: a landed copy is
                        // always a whole statement by atomic publish).
                        if matches!(
                            try_vis_count_qty(&writer_engines[idx], round),
                            Some(n) if n >= full
                        ) {
                            break 'round;
                        }
                        match writer_engines[idx].execute(&sql) {
                            Ok(_) => break 'round,
                            Err(Error::NotLeader(_)) => {}
                            Err(Error::OutcomeUnknown(e))
                                if e.to_string().contains("statement not proposed") =>
                            {
                                // Refused before proposal (leader SM
                                // lagging at reservation time): nothing
                                // was logged, retry immediately.
                            }
                            Err(Error::OutcomeUnknown(_)) => {
                                // Settle against the leader's
                                // linearizable count before any retry.
                                // Under parallel-suite load the entry
                                // can commit seconds after the ack
                                // deadline; poll long enough to see it.
                                let settle = std::time::Instant::now() + Duration::from_secs(15);
                                loop {
                                    if let Some(lidx) = probe_leader(&writer_runtimes) {
                                        if matches!(
                                            try_vis_count_qty(&writer_engines[lidx], round),
                                            Some(n) if n >= full
                                        ) {
                                            break 'round;
                                        }
                                    }
                                    if std::time::Instant::now() >= settle {
                                        break;
                                    }
                                    std::thread::sleep(Duration::from_millis(100));
                                }
                            }
                            Err(e) => return Err(format!("round {round}: {e:?}")),
                        }
                    }
                    if std::time::Instant::now() >= deadline {
                        return Err(format!("round {round}: insert never acked"));
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
            Ok(())
        })();
        let _ = tx.send(res);
    });
    rx.recv_timeout(Duration::from_secs(600))
        .expect("writer thread result")
        .expect("raft inserts");
    done.store(true, Ordering::SeqCst);
    for handle in readers {
        handle.join().expect("reader panicked");
    }
    let message = {
        let mut slot = failure.lock().expect("failure lock");
        slot.take()
    };
    if let Some(message) = message {
        panic!("{message}");
    }
    let end_leader = cluster.wait_leader(Duration::from_secs(20)).await;
    let applied = cluster.nodes[end_leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, applied, Duration::from_secs(20)).await;
    }
    for node in &cluster.nodes {
        assert_eq!(
            try_vis_count_qty(&node.eng(), ROUNDS),
            Some(full),
            "node {} final round count",
            node.id
        );
    }
    cluster.stop_all().await;
}

/// Gap 2 (A3): a COPY transaction left open by a dead/divorced
/// leader (client never sends CopyDone) must be aborted by the next
/// leader — otherwise the durable watermark stays pinned below its
/// BEGIN forever and the log can never purge past it. The old
/// leader is partitioned first so its own frontend abort (on pg
/// shutdown) cannot commit and mask the watcher path.
#[tokio::test(flavor = "multi_thread")]
async fn raft_copy_orphan_aborted_by_new_leader() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;

    // pgwire on the leader with a tiny COPY chunk so two rows are
    // enough to land (and replicate) an open transaction.
    let pg_addr = {
        let node = &mut cluster.nodes[leader];
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 50,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(node.st()),
            copy_chunk_rows: 2,
            result_memory_limit_bytes: 0,
            ..Default::default()
        };
        let server = pg_start(node.eng(), cfg).await.expect("pg start");
        let addr = server.local_addr();
        cluster.nodes[leader].pg_addr = Some(addr);
        cluster.nodes[leader].pg = Some(server);
        addr
    };
    let client = gw_connect(pg_addr.port())
        .await
        .expect("connect to leader pg");
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:00:00\t1\n2026-12-11 10:00:01\t2\n",
        ))
        .await
        .expect("send copy rows");

    // The open transaction pins the watermark on the leader and,
    // once replicated, on at least one follower.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let leader_blocked = cluster.nodes[leader].st().blocked_before_seq() > 0;
        let follower_blocked = cluster
            .nodes
            .iter()
            .enumerate()
            .any(|(i, n)| i != leader && n.st().blocked_before_seq() > 0);
        if leader_blocked && follower_blocked {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "open COPY never replicated: leader_blocked={leader_blocked} follower_blocked={follower_blocked}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Divorce the old leader (its frontend abort cannot reach a
    // quorum), then kill it with the COPY still open.
    cluster.partition(leader);
    cluster.kill(leader).await;

    // The new leader's watcher must abort the orphan transaction.
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(30))
        .await;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if cluster.nodes[new_leader].st().blocked_before_seq() == 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "orphan COPY tx never aborted by new leader: {}",
            cluster.nodes[new_leader].diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let new_eng = cluster.nodes[new_leader].eng();
    assert_eq!(count(&new_eng), 0, "orphaned COPY rows must not appear");
    insert_batch(&new_eng, 0, 5).expect("insert after orphan abort");
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_count(node, 5, Duration::from_secs(25)).await;
        }
    }
    drop(client);
    cluster.stop_all().await;
}

/// Start pgwire on one node with a tiny COPY chunk (2 rows land).
pub(super) async fn start_pg_chunk2(cluster: &mut Cluster, idx: usize) -> std::net::SocketAddr {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        max_connections: 50,
        idle_timeout_secs: 0,
        statement_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        log_queries: false,
        replication: Some(cluster.nodes[idx].st()),
        copy_chunk_rows: 2,
        result_memory_limit_bytes: 0,
        ..Default::default()
    };
    let server = pg_start(cluster.nodes[idx].eng(), cfg)
        .await
        .expect("pg start");
    let addr = server.local_addr();
    cluster.nodes[idx].pg_addr = Some(addr);
    cluster.nodes[idx].pg = Some(server);
    addr
}

pub(super) fn assert_no_failed_nodes(cluster: &Cluster) {
    for node in &cluster.nodes {
        if let Some(rt) = &node.runtime {
            assert!(
                !rt.is_failed(),
                "node {} fail-stopped: {:?} ({})",
                node.id,
                rt.failed_reason(),
                node.diag()
            );
        }
    }
}

/// Review item 3: under continuous INSERT load on another date
/// (the Raft pipeline never drains, so reservation counters are
/// never cleared), INSERT d -> COPY d -> INSERT d must not reserve
/// a stale pre-COPY start_row for the second INSERT. The COPY
/// commit runs under the write gate + pipeline barrier, so the
/// next INSERT reseeds its counter from the applied log.
#[tokio::test(flavor = "multi_thread")]
async fn raft_copy_commit_under_continuous_load_no_failstop() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let leader_eng = cluster.nodes[leader].eng();

    let stop = Arc::new(AtomicBool::new(false));
    let load_ok = Arc::new(AtomicI64::new(0));
    let mut handles = Vec::new();
    for t in 0..3i64 {
        let eng = Arc::clone(&leader_eng);
        let stop = Arc::clone(&stop);
        let load_ok = Arc::clone(&load_ok);
        handles.push(std::thread::spawn(move || {
            let mut n = 1_000_000 + t * 1_000_000;
            while !stop.load(Ordering::SeqCst) {
                n += 1;
                let sql = format!(
                    "INSERT INTO trades VALUES ('2026-12-10 10:{:02}:{:02}', {})",
                    (n / 60) % 60,
                    n % 60,
                    n
                );
                if eng.execute(&sql).is_ok() {
                    load_ok.fetch_add(1, Ordering::SeqCst);
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }));
    }

    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    for d in ["2026-12-13", "2026-12-14", "2026-12-15"] {
        leader_eng
            .execute(&format!("INSERT INTO trades VALUES ('{d} 10:00:00', 100)"))
            .expect("first insert");
        let stmt = client
            .prepare("COPY trades FROM STDIN")
            .await
            .expect("prepare copy");
        let sink = client.copy_in(&stmt).await.expect("copy_in sink");
        tokio::pin!(sink);
        let payload =
            format!("{d} 10:00:10\t200\n{d} 10:00:11\t201\n{d} 10:00:12\t202\n{d} 10:00:13\t203\n");
        sink.as_mut()
            .send(bytes::Bytes::from(payload))
            .await
            .expect("send copy rows");
        let copied = sink.as_mut().finish().await.expect("copy finish");
        assert_eq!(copied, 4);
        leader_eng
            .execute(&format!("INSERT INTO trades VALUES ('{d} 10:01:00', 101)"))
            .expect("second insert after COPY must not reserve a stale start");
    }

    stop.store(true, Ordering::SeqCst);
    for h in handles {
        let _ = h.join();
    }
    assert_no_failed_nodes(&cluster);
    let want = load_ok.load(Ordering::SeqCst) + 18;
    assert_eq!(
        count(&leader_eng),
        want,
        "exact total after load + sequences"
    );
    for node in &cluster.nodes {
        wait_count(node, want, Duration::from_secs(25)).await;
    }
    let vals = values(&leader_eng);
    for sentinel in [100i64, 101, 200, 201, 202, 203] {
        assert_eq!(
            vals.iter().filter(|v| **v == sentinel).count(),
            3,
            "sentinel {sentinel} must appear once per date"
        );
    }
    drop(client);
    cluster.stop_all().await;
}

/// A replicated Segment commit runs under the write gate +
/// pipeline barrier (owner decision): its start row allocates at
/// apply against a fully applied log, so a competing COPY commit
/// or pipelined INSERT racing it lands either wholly before the
/// merge (the segment allocates after those rows) or wholly
/// after (its own allocation/start clears the merged rows) —
/// never in between, where the merge would truncate it. All
/// three COPYs here are Segment-only; B's commit races C's.
#[tokio::test(flavor = "multi_thread")]
async fn raft_segment_commit_rechecked_under_barrier() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let leader_eng = cluster.nodes[leader].eng();
    let client_a = gw_connect(pg_addr.port()).await.expect("connect A");
    let client_b = gw_connect(pg_addr.port()).await.expect("connect B");
    let client_c = gw_connect(pg_addr.port()).await.expect("connect C");

    let mut expected: Vec<i64> = Vec::new();
    for (i, d) in [
        "2026-12-13",
        "2026-12-14",
        "2026-12-15",
        "2026-12-16",
        "2026-12-17",
    ]
    .iter()
    .enumerate()
    {
        let base = 1000 * (i as i64 + 1);
        let (na, nb, nc) = (base + 10, base + 20, base + 30);
        // A lands Segment rows on d and stays open.
        let stmt = client_a
            .prepare("COPY trades FROM STDIN")
            .await
            .expect("prepare A");
        let sink_a = client_a.copy_in(&stmt).await.expect("copy_in A");
        tokio::pin!(sink_a);
        sink_a
            .as_mut()
            .send(bytes::Bytes::from(format!(
                "{d} 10:00:00\t{na}\n{d} 10:00:01\t{}\n",
                na + 1
            )))
            .await
            .expect("send A");
        tokio::time::sleep(Duration::from_millis(400)).await;
        // B lands Segment on d concurrently and stays open.
        let stmt = client_b
            .prepare("COPY trades FROM STDIN")
            .await
            .expect("prepare B");
        let sink_b = client_b.copy_in(&stmt).await.expect("copy_in B");
        // Box::pin (not tokio::pin!) so the sink can move into the
        // spawned commit task below.
        let mut sink_b = Box::pin(sink_b);
        sink_b
            .as_mut()
            .send(bytes::Bytes::from(format!(
                "{d} 10:01:00\t{nb}\n{d} 10:01:01\t{}\n",
                nb + 1
            )))
            .await
            .expect("send B");
        tokio::time::sleep(Duration::from_millis(400)).await;
        // A commits.
        assert_eq!(sink_a.as_mut().finish().await.expect("finish A"), 2);
        // B's segment commit starts racing C's COPY on d.
        let fb = tokio::spawn(async move {
            sink_b
                .as_mut()
                .finish()
                .await
                .map(|n: u64| n)
                .map_err(|e| e.to_string())
        });
        let stmt = client_c
            .prepare("COPY trades FROM STDIN")
            .await
            .expect("prepare C");
        let sink_c = client_c.copy_in(&stmt).await.expect("copy_in C");
        tokio::pin!(sink_c);
        sink_c
            .as_mut()
            .send(bytes::Bytes::from(format!(
                "{d} 10:02:00\t{nc}\n{d} 10:02:01\t{}\n",
                nc + 1
            )))
            .await
            .expect("send C");
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(sink_c.as_mut().finish().await.expect("finish C"), 2);
        let b_done = tokio::time::timeout(Duration::from_secs(30), fb)
            .await
            .expect("segment commit B hung")
            .expect("segment commit B task");
        assert_eq!(b_done.expect("finish B"), 2);
        expected.extend([na, na + 1, nb, nb + 1, nc, nc + 1]);
    }

    assert_no_failed_nodes(&cluster);
    let want = expected.len() as i64;
    assert_eq!(count(&leader_eng), want, "exact total");
    for node in &cluster.nodes {
        wait_count(node, want, Duration::from_secs(25)).await;
    }
    let mut vals = values(&leader_eng);
    vals.sort_unstable();
    let mut want_vals = expected.clone();
    want_vals.sort_unstable();
    assert_eq!(vals, want_vals, "exact row multiset");
    drop(client_a);
    drop(client_b);
    drop(client_c);
    cluster.stop_all().await;
}

/// Review item 6: the orphan-abort watcher on a re-elected leader
/// must not abort a COPY whose frontend is live on this very node.
/// Followers' applies are paused before the COPY lands so their
/// own watcher aborts stall in the barrier (they cannot abort the
/// tx either); cycling partitions until the original leader is
/// re-elected then proves the live-frontend skip.
#[tokio::test(flavor = "multi_thread")]
async fn raft_live_copy_survives_leader_reelection() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            node.faults.set_apply_paused(true);
        }
    }
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:00:00\t1\n2026-12-11 10:00:01\t2\n",
        ))
        .await
        .expect("send copy rows");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    // The transaction's begin record and its data chunk are written
    // separately. Cutting the leader off before the chunk commits would
    // rightly fail the COPY, so wait until every node has both.
    loop {
        let st = cluster.nodes[leader].st();
        let begin = st.blocked_before_seq();
        if begin > 0 && st.applied_seq() > begin {
            let rt = cluster.nodes[leader]
                .runtime
                .as_ref()
                .expect("node runtime");
            let rx = rt.raft_handle().metrics();
            let metrics = rx.borrow().clone();
            if metrics.replication.as_ref().is_some_and(|peers| {
                peers.len() == cluster.nodes.len()
                    && peers
                        .values()
                        .all(|log| log.as_ref().map(|l| l.index) == metrics.last_log_index)
            }) {
                break;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "live COPY never landed on leader: {}",
            cluster.nodes[leader].diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Move leadership away, then back to the original leader in a new
    // term. Openraft draws each node's election timeout once, so
    // cycling partitions until the original happens to win never ends
    // when it drew the longest; only the original may campaign for the
    // second election.
    // Follower-side watcher aborts hang in their barriers (apply
    // paused, chunk entries unapplied), so only the re-elected
    // leader's watcher can act on the open transaction.
    cluster.partition(leader);
    let interim = cluster
        .wait_leader_excluding(leader, Duration::from_secs(30))
        .await;
    let interim_term = cluster.nodes[interim].st().term();
    cluster.heal_all();
    // The healed original still calls itself leader of the old term
    // until it hears from the interim leader, and nobody may vote for
    // it until its log matches theirs. Equal log lengths do not show
    // that: its old uncommitted tail can be just as long. Wait for the
    // interim leader to report every node as matched.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let metrics = {
            let rt = cluster.nodes[interim]
                .runtime
                .as_ref()
                .expect("node runtime");
            let rx = rt.raft_handle().metrics();
            let metrics = rx.borrow().clone();
            metrics
        };
        let matched = metrics.replication.as_ref().is_some_and(|peers| {
            peers.len() == cluster.nodes.len()
                && peers
                    .values()
                    .all(|log| log.as_ref().map(|l| l.index) == metrics.last_log_index)
        });
        if matched
            && !cluster.nodes[leader].is_leader()
            && cluster.nodes[leader].st().term() >= interim_term
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "original leader never stepped down and caught up: {:?} {}",
            metrics.replication,
            cluster.nodes[leader].diag()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            let rt = node.runtime.as_ref().expect("node runtime");
            rt.raft_handle().runtime_config().elect(false);
        }
    }
    cluster.partition(interim);
    // Ask for the election rather than waiting for a timer: a node that
    // lost an earlier one may back off for a long time.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !cluster.nodes[leader].is_leader() {
        assert!(
            std::time::Instant::now() < deadline,
            "original leader never re-elected: {}",
            cluster
                .nodes
                .iter()
                .map(|n| n.diag())
                .collect::<Vec<_>>()
                .join("\n")
        );
        let rt = cluster.nodes[leader]
            .runtime
            .as_ref()
            .expect("node runtime");
        let _ = rt.raft_handle().trigger().elect().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    // Give the re-elected leader's watcher abort ample time to run.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        cluster.nodes[leader].st().blocked_before_seq() > 0,
        "watcher aborted the live COPY tx on its own leader: {}",
        cluster.nodes[leader].diag()
    );
    let copied = match sink.as_mut().finish().await {
        Ok(rows) => rows,
        Err(e) => panic!(
            "live COPY must commit: {e:?}; original={leader} interim={interim}: {}",
            cluster
                .nodes
                .iter()
                .map(|n| n.diag())
                .collect::<Vec<_>>()
                .join("\n")
        ),
    };
    assert_eq!(copied, 2);

    cluster.heal_all();
    for node in &cluster.nodes {
        node.faults.set_apply_paused(false);
    }
    assert_no_failed_nodes(&cluster);
    let leader_eng = cluster.nodes[leader].eng();
    assert_eq!(count(&leader_eng), 2);
    for node in &cluster.nodes {
        wait_count(node, 2, Duration::from_secs(25)).await;
    }
    drop(client);
    cluster.stop_all().await;
}
