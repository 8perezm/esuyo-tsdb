use super::*;

/// The applied-through-log wait must observe the statement's cancel
/// token: while the leader state machine is held behind its log
/// (apply paused behind a committed, unapplied entry), a DDL and an
/// INSERT into a fresh partition carrying a 2 s statement deadline
/// fail with `Cancelled("statement timeout")` at that deadline (not
/// after the internal `write_timeout + 30 s` bound with 40001), a
/// cancel request fails with `Cancelled("user request")` promptly,
/// and nothing is proposed by the cancelled statements. With no
/// token the wait keeps its old behaviour: still waiting after
/// 2.5 s, then completing once apply catches up.
#[tokio::test(flavor = "multi_thread")]
async fn statement_deadline_and_cancel_bound_applied_wait() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed");
    let applied_before = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, applied_before, Duration::from_secs(20)).await;
    }
    let leader_faults = Arc::clone(&cluster.nodes[leader].faults);
    let leader_state = cluster.nodes[leader].st();
    let wal_last = |st: &ReplState| st.wal().map(|w| w.last_seq()).unwrap_or(0);
    // Hold the leader's state machine behind one committed entry: a
    // writer thread proposes it and blocks awaiting apply.
    leader_faults.set_apply_paused(true);
    let (tx, rx) = std::sync::mpsc::channel::<std::result::Result<(), String>>();
    let writer_engine = Arc::clone(&leader_engine);
    std::thread::spawn(move || {
        let _ = tx.send(insert_batch(&writer_engine, 10, 5).map_err(|e| e.to_string()));
    });
    let lag_deadline = std::time::Instant::now() + Duration::from_secs(15);
    while wal_last(&leader_state) <= leader_state.applied_seq() {
        assert!(
            std::time::Instant::now() < lag_deadline,
            "leader log never got ahead of applied while paused"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    type SpawnedResult = std::result::Result<QueryResult, Error>;
    // Case 1: statement deadline bounds a DDL's applied-through-log
    // (pipeline barrier) wait.
    // Determinism (#244): no elapsed-window assert. The payload
    // `Cancelled("statement timeout")` + the token's own cancelled
    // state prove the 2 s deadline fired inside the applied wait
    // (an ignored deadline would surface as the internal bound's
    // error, or not return within the anti-hang receive); the
    // `[1500ms, 2500ms]` window flaked on loaded hosts.
    let (ctx, crx) = std::sync::mpsc::channel::<SpawnedResult>();
    let ddl_engine = Arc::clone(&leader_engine);
    let ddl_token = Arc::new(CancelToken::with_timeout(Duration::from_secs(2)));
    let ddl_token_observed = Arc::clone(&ddl_token);
    std::thread::spawn(move || {
        let res = ddl_engine
            .execute_with_cancel("CREATE TABLE t_deadline (ts TIMESTAMP, n LONG)", ddl_token);
        let _ = ctx.send(res);
    });
    let res = crx
        .recv_timeout(Duration::from_secs(15))
        .expect("deadline-bounded DDL did not return (anti-hang 15s; statement timeout ignored by the applied wait)");
    assert!(
        ddl_token_observed.is_cancelled(),
        "DDL deadline token must be cancelled at return"
    );
    assert!(
        matches!(res, Err(Error::Cancelled("statement timeout"))),
        "DDL deadline: expected Cancelled(statement timeout), got {res:?}"
    );

    // Case 2: an explicit cancel request ends the same wait.
    // Determinism (#244): bounded poll on the statement's started
    // flag (state) replaces the fixed 400 ms sleep, and the
    // `<1s after cancel` elapsed bound is dropped — the payload
    // plus token state under a 15 s anti-hang receive are the
    // proof (a cancel the wait ignored would not return at all
    // while apply stays paused).
    let (ctx, crx) = std::sync::mpsc::channel::<SpawnedResult>();
    let ddl_engine = Arc::clone(&leader_engine);
    let cancel_token = Arc::new(CancelToken::new());
    let cancel_clone = Arc::clone(&cancel_token);
    let ddl_started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ddl_started2 = Arc::clone(&ddl_started);
    std::thread::spawn(move || {
        ddl_started2.store(true, std::sync::atomic::Ordering::SeqCst);
        let res = ddl_engine
            .execute_with_cancel("CREATE TABLE t_cancel (ts TIMESTAMP, n LONG)", cancel_clone);
        let _ = ctx.send(res);
    });
    let started_deadline = std::time::Instant::now() + Duration::from_secs(15);
    while !ddl_started.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(
            std::time::Instant::now() < started_deadline,
            "cancel-case DDL thread never started (anti-hang 15s)"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Apply is still paused with the log ahead (state): the DDL
    // cannot complete before the cancel lands.
    assert!(
        wal_last(&leader_state) > leader_state.applied_seq(),
        "leader log must still be ahead of applied while paused"
    );
    cancel_token.cancel();
    let res = crx
        .recv_timeout(Duration::from_secs(15))
        .expect("cancel-request DDL did not return (anti-hang 15s)");
    assert!(cancel_token.is_cancelled());
    assert!(
        matches!(res, Err(Error::Cancelled("user request"))),
        "cancel request: expected Cancelled(user request), got {res:?}"
    );

    // Case 3: statement deadline bounds an INSERT's reserve-time
    // applied-through-log wait (fresh partition => counters must be
    // seeded from a fully applied log). Nothing may be proposed.
    let (ctx, crx) = std::sync::mpsc::channel::<SpawnedResult>();
    let ins_engine = Arc::clone(&leader_engine);
    let ins_token = Arc::new(CancelToken::with_timeout(Duration::from_secs(2)));
    let ins_token_observed = Arc::clone(&ins_token);
    std::thread::spawn(move || {
        let res = ins_engine.execute_with_cancel(
            "INSERT INTO trades VALUES ('2027-01-05 10:00:00', 999)",
            ins_token,
        );
        let _ = ctx.send(res);
    });
    let res = crx
        .recv_timeout(Duration::from_secs(15))
        .expect("deadline-bounded INSERT did not return (anti-hang 15s; statement timeout ignored by the applied wait)");
    assert!(
        ins_token_observed.is_cancelled(),
        "INSERT deadline token must be cancelled at return"
    );
    assert!(
        matches!(res, Err(Error::Cancelled("statement timeout"))),
        "INSERT deadline: expected Cancelled(statement timeout), got {res:?}"
    );

    // Release apply: the held writer lands exactly its 5 rows, the
    // cancelled statements left nothing behind on any node.
    leader_faults.set_apply_paused(false);
    rx.recv_timeout(Duration::from_secs(15))
        .expect("held writer thread result")
        .expect("held write eventually acks");
    for node in &cluster.nodes {
        wait_count(node, 15, Duration::from_secs(20)).await;
    }
    assert!(
        leader_engine
            .execute("SELECT COUNT(*) FROM t_deadline")
            .is_err(),
        "cancelled CREATE TABLE t_deadline was proposed anyway"
    );
    assert!(
        leader_engine
            .execute("SELECT COUNT(*) FROM t_cancel")
            .is_err(),
        "cancelled CREATE TABLE t_cancel was proposed anyway"
    );
    assert_eq!(
        leader_engine
            .execute("SELECT COUNT(*) FROM trades WHERE ts >= '2027-01-01'")
            .map(|r| match r {
                QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
                    Some(Value::Long(n)) => *n,
                    _ => -1,
                },
                _ => -1,
            })
            .unwrap_or(-1),
        0,
        "cancelled INSERT into the fresh partition landed a row"
    );

    // Case 4: no token => old behaviour. A direct applied-through-log
    // wait is still blocked after 2.5 s while apply is paused, and
    // completes once apply catches up.
    leader_faults.set_apply_paused(true);
    let applied_before = leader_state.applied_seq();
    let (tx, rx) = std::sync::mpsc::channel::<std::result::Result<(), String>>();
    let writer_engine = Arc::clone(&leader_engine);
    std::thread::spawn(move || {
        let _ = tx.send(insert_batch(&writer_engine, 15, 5).map_err(|e| e.to_string()));
    });
    let lag_deadline = std::time::Instant::now() + Duration::from_secs(15);
    while wal_last(&leader_state) <= applied_before {
        assert!(
            std::time::Instant::now() < lag_deadline,
            "leader log never got ahead of applied (case 4)"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let runtime = Arc::clone(
        cluster.nodes[leader]
            .runtime
            .as_ref()
            .expect("leader runtime present"),
    );
    let (wtx, wrx) = std::sync::mpsc::channel::<std::result::Result<(), String>>();
    let wait_state = Arc::clone(&leader_state);
    std::thread::spawn(move || {
        let _ = wtx.send(
            runtime
                .wait_applied_through_log(&wait_state)
                .map_err(|e| e.to_string()),
        );
    });
    // Retained deliberately (#244): this is the safe direction —
    // with apply paused the wait *cannot* return, so the 2.5 s
    // negative receive can only fail if the token-less wait gained
    // a spurious early return; host load makes it block longer,
    // never shorter. It proves no short internal bound exists.
    assert!(
        wrx.recv_timeout(Duration::from_millis(2500)).is_err(),
        "token-less applied wait returned early while apply was paused (old bound changed)"
    );
    leader_faults.set_apply_paused(false);
    wrx.recv_timeout(Duration::from_secs(15))
        .expect("token-less wait thread result")
        .expect("token-less applied wait completes after catch-up");
    rx.recv_timeout(Duration::from_secs(15))
        .expect("case-4 writer thread result")
        .expect("case-4 held write eventually acks");
    for node in &cluster.nodes {
        wait_count(node, 20, Duration::from_secs(20)).await;
    }
    // The connection/engine is unpoisoned: a fresh write still lands.
    insert_batch(&leader_engine, 20, 5).expect("post-cancel write");
    for node in &cluster.nodes {
        wait_count(node, 25, Duration::from_secs(20)).await;
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lagging_leader_plans_after_apply_catchup() {
    // Regression: a newly elected leader whose state machine has not
    // yet applied its committed log tail must not plan a positional
    // insert against stale row counts (the batch would apply as a
    // fully-overlapping skip: acked but silently lost).
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed batch");
    for node in &cluster.nodes {
        wait_count(node, 10, Duration::from_secs(20)).await;
    }
    // Freeze follower apply: the next acked batch commits to the log
    // but stays unapplied on both followers.
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            node.faults.set_apply_paused(true);
        }
    }
    insert_batch(&leader_engine, 10, 10).expect("batch acked while followers paused");
    cluster.kill(leader).await;
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    // Unpause apply shortly after the first post-election insert
    // attempt begins; the insert must wait for catch-up, then plan
    // start_row against the fully applied state.
    let faults: Vec<Arc<FaultControl>> = cluster
        .nodes
        .iter()
        .map(|n| Arc::clone(&n.faults))
        .collect();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(700));
        for f in &faults {
            f.set_apply_paused(false);
        }
    });
    let new_leader_engine = cluster.nodes[new_leader].eng();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        match insert_batch(&new_leader_engine, 20, 10) {
            Ok(()) => break,
            Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "post-election insert never acked"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("post-election insert: {e:?}"),
        }
    }
    cluster.restart_warm(leader).await;
    for node in &cluster.nodes {
        wait_count(node, 30, Duration::from_secs(20)).await;
    }
    assert_prefix(&values(&new_leader_engine), 30);
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn five_node_election_and_leader_kill() {
    let mut cluster = Cluster::start(5, RaftReadMode::ReadIndex, default_secret()).await;
    let mut leader = cluster.create_trades_on_leader().await;
    for batch in 0..3 {
        leader = cluster.insert_batch_on_leader(batch * 5, 5).await;
    }
    cluster.kill(leader).await;
    cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    cluster.insert_batch_on_leader(15, 5).await;
    cluster.restart_warm(leader).await;
    // Custom wait so a timeout dumps every node's diag (leader's
    // per-peer match/next included), not just the lagging node's.
    let deadline = std::time::Instant::now() + Duration::from_secs(25);
    loop {
        if cluster
            .nodes
            .iter()
            .all(|n| try_count(&n.eng()) == Some(20))
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "five-node cluster never converged to 20: {}",
            cluster_diag(&cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for node in &cluster.nodes {
        assert_prefix(&values(&node.eng()), 20);
    }
    cluster.stop_all().await;
}

pub(super) fn cluster_diag(cluster: &Cluster) -> String {
    cluster
        .nodes
        .iter()
        .map(|n| n.diag())
        .collect::<Vec<_>>()
        .join(" | ")
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "soak variant: run with `cargo test --features server --test raft_cluster -- --ignored`"]
async fn five_node_churn_soak() {
    // Repeated leader kills with automatic re-election.
    for round in 0..6 {
        let mut cluster = Cluster::start(5, RaftReadMode::ReadIndex, default_secret()).await;
        let mut leader = cluster.create_trades_on_leader().await;
        let mut next: i64 = 0;
        for _ in 0..3 {
            leader = cluster.insert_batch_on_leader(next, 5).await;
            next += 5;
        }
        for _ in 0..round {
            cluster.kill(leader).await;
            cluster
                .wait_leader_excluding(leader, Duration::from_secs(25))
                .await;
            leader = cluster.insert_batch_on_leader(next, 5).await;
            next += 5;
        }
        for node in &cluster.nodes {
            wait_count(node, next, Duration::from_secs(25)).await;
        }
        cluster.stop_all().await;
    }
}

pub(super) async fn gw_connect(port: u16) -> std::result::Result<tokio_postgres::Client, String> {
    use tokio_postgres::NoTls;
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        NoTls,
    )
    .await
    .map_err(|e| e.to_string())?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_through_automatic_election() {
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

    // Ingest through the gateway against the Raft cluster. The
    // gateway's leader discovery polls node roles, so the first write
    // may briefly land on a just-deposed leader (25006) under load:
    // poll-retry like the post-election phase below, using the
    // linearizable count to avoid duplicating an ambiguous insert.
    {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            assert!(
                std::time::Instant::now() < deadline,
                "gateway never completed initial create+insert"
            );
            let mut done = false;
            if let Ok(client) = gw_connect(gw_port).await {
                match client
                    .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)", &[])
                    .await
                {
                    Ok(_) => {}
                    Err(e) if e.to_string().contains("already exists") => {}
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
                match client.query("SELECT COUNT(*) FROM trades", &[]).await {
                    Ok(rows) if rows[0].get::<_, i64>(0) == 10 => done = true,
                    Ok(rows)
                        if rows[0].get::<_, i64>(0) == 0
                            && client.execute(&insert_batch_sql(0, 10), &[]).await.is_ok() =>
                    {
                        done = true;
                    }
                    _ => {}
                }
            }
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        // Poll: a fresh gateway session may read a lagging replica
        // until it catches up; the count must converge to exactly 10.
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let got = match gw_connect(gw_port).await {
                Ok(client) => client
                    .query("SELECT COUNT(*) FROM trades", &[])
                    .await
                    .ok()
                    .map(|rows| rows[0].get::<_, i64>(0)),
                Err(_) => None,
            };
            if got == Some(10) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "gateway initial count never reached 10 (last={got:?})"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    // Kill the leader node outright (no operator promote): the
    // gateway must rediscover the automatically elected leader.
    cluster.kill(leader).await;

    let mut successes: i64 = 0;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while successes < 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "gateway never reached the new leader (successes={successes})"
        );
        if let Ok(client) = gw_connect(gw_port).await {
            let sql = insert_batch_sql(10 + successes, 1);
            if client.execute(&sql, &[]).await.is_ok() {
                successes += 1;
            }
        }
        if successes < 3 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    {
        // Poll: this fresh session has no read-your-writes seq yet, so
        // the count may transiently come from a not-yet-caught-up
        // replica; it must converge to exactly 10 + successes.
        let want = 10 + successes;
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let got = match gw_connect(gw_port).await {
                Ok(client) => client
                    .query("SELECT COUNT(*) FROM trades", &[])
                    .await
                    .ok()
                    .map(|rows| rows[0].get::<_, i64>(0)),
                Err(_) => None,
            };
            if got == Some(want) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "gateway count never reached {want} (last={got:?})"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    gw.shutdown().await;

    // The killed leader rejoins (warm) and converges.
    cluster.restart_warm(leader).await;
    for node in &cluster.nodes {
        wait_count(node, 10 + successes, Duration::from_secs(25)).await;
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_write_across_leader_kill_no_client_retry() {
    // Phase 7f Bug #23 regression: a single unpinned leader-bound
    // execute on an EXISTING gateway connection, issued while the
    // leader is dead and its replacement is still electing, must
    // succeed with NO client retry. Pre-fix the gateway failed the
    // batch immediately (57P03 "no leader available" / 08006), so
    // clients needed their own retry loop across every election
    // (see gateway_through_automatic_election). The gateway now
    // re-discovers the leader on demand within a bounded budget
    // and retries only when nothing was forwarded to the client
    // or the backend definitively refused with 25006.
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let _leader = cluster.wait_leader(Duration::from_secs(20)).await;
    cluster.create_trades_on_leader().await;
    let leader = cluster.insert_batch_on_leader(0, 10).await;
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

    // One existing client connection; a warm write through it
    // establishes this session's pooled backend connection to the
    // leader, so the cross-kill execute below starts from the
    // realistic mid-session state (dead cached backend).
    let client = gw_connect(gw_port).await.expect("gw connect");
    {
        // Setup only: poll-retry until the warm write lands exactly
        // once (count-check before any re-execute avoids duplicates
        // if an attempt's ack is ever ambiguous).
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            assert!(
                std::time::Instant::now() < deadline,
                "warm write never landed"
            );
            match client.execute(&insert_batch_sql(10, 1), &[]).await {
                Ok(_) => break,
                Err(_) => {
                    if let Ok(rows) = client.query("SELECT COUNT(*) FROM trades", &[]).await {
                        if rows[0].get::<_, i64>(0) == 11 {
                            break;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }
    }

    // Kill the leader outright. The successor is still electing
    // (test timeouts: lease 600ms + rand 300-600ms) when the single
    // execute below is issued on the same connection.
    cluster.kill(leader).await;

    let started = std::time::Instant::now();
    let res = tokio::time::timeout(
        Duration::from_secs(20),
        client.execute(&insert_batch_sql(11, 1), &[]),
    )
    .await
    .expect("single execute across leader kill hung past 20s");
    let rows = res.unwrap_or_else(|e| {
        panic!(
            "single execute across leader kill failed with no client retry \
             (Bug #23 regression): {e}"
        )
    });
    assert_eq!(rows, 1);
    eprintln!(
        "[bug23] cross-kill execute acked after {:?} (single attempt, no client retry)",
        started.elapsed()
    );

    // Applied exactly once: 10 seeded + warm (n=10) + cross-kill
    // (n=11) = the 12-row prefix, converged on every node after
    // the old leader rejoins.
    drop(client);
    gw.shutdown().await;
    cluster.restart_warm(leader).await;
    for node in &cluster.nodes {
        wait_count(node, 12, Duration::from_secs(25)).await;
    }
    for node in &cluster.nodes {
        assert_prefix(&values(&node.eng()), 12);
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_poll_publishes_leader_without_waiting_for_silent_node() {
    // A gateway poll round must publish each node's status as it
    // arrives. With one node's repl endpoint silently accepting TCP
    // and never replying (a frozen or partitioned node), the answers
    // from the healthy nodes must become visible immediately, not
    // only after the silent node's 3 s poll timeout: the old
    // join_all-then-apply round delayed publishing a newly elected
    // leader by up to two timeouts across round boundaries.
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(20)).await;
    cluster.create_trades_on_leader().await;
    for idx in 0..3 {
        cluster.start_pg(idx).await;
    }

    // Silent repl endpoint for the (soon to be killed) leader node:
    // accepts connections and never replies; sockets are held open.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("silent bind");
    let silent_addr = silent.local_addr().expect("silent addr");
    let silent_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = silent.accept().await {
            held.push(sock);
        }
    });

    let specs: Vec<NodeSpec> = cluster
        .nodes
        .iter()
        .enumerate()
        .map(|(idx, n)| NodeSpec {
            pg_addr: n.pg_addr.expect("pg addr"),
            repl_addr: if idx == leader {
                silent_addr
            } else {
                n.raft_addr.parse().expect("repl addr")
            },
        })
        .collect();
    // Long poll interval: only the initial round and the explicit
    // round below run during the test.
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
        poll_interval_ms: 60_000,
        wait_for_seq_timeout_ms: 600,
        max_connections: 50,
        idle_timeout_secs: 0,
        log_routing: false,
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
    })
    .await
    .expect("gateway start");
    let infos = gw.cluster.snapshot().await;
    assert!(
        infos.iter().any(|i| i.healthy && i.role.is_some()),
        "healthy nodes' status not published by initial poll: {infos:?}"
    );

    // Kill the leader; the survivors (both with healthy repl views)
    // elect a new leader.
    cluster.kill(leader).await;
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(20))
        .await;

    // One explicit poll round while the silent node is still
    // pending: the new leader must be published long before the
    // round's silent-node timeout (3 s) elapses.
    let cluster_state = Arc::clone(&gw.cluster);
    let round = tokio::spawn(async move {
        cluster_state.poll_once().await;
    });
    let started = std::time::Instant::now();
    let deadline = started + Duration::from_millis(2500);
    loop {
        let infos = gw.cluster.snapshot().await;
        if infos
            .iter()
            .any(|i| i.idx == new_leader && i.role == Some(Role::Leader))
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "new leader {new_leader} not published within 2.5s of poll \
             start (silent node blocked publication): {infos:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    eprintln!("[poll] new leader published after {:?}", started.elapsed());
    round.abort();
    gw.shutdown().await;
    silent_task.abort();
    cluster.stop_all().await;
}

fn frame_bytes(ty: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 5);
    out.extend_from_slice(&((payload.len() + 1) as u32).to_le_bytes());
    out.push(ty);
    out.extend_from_slice(payload);
    out
}

async fn read_raw_frame(
    stream: &mut tokio::net::TcpStream,
    timeout: Duration,
) -> Option<(u8, Vec<u8>)> {
    let mut len_buf = [0u8; 4];
    tokio::time::timeout(timeout, stream.read_exact(&mut len_buf))
        .await
        .ok()?
        .ok()?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > 1024 * 1024 {
        return None;
    }
    let mut body = vec![0u8; len];
    tokio::time::timeout(timeout, stream.read_exact(&mut body))
        .await
        .ok()?
        .ok()?;
    Some((body[0], body[1..].to_vec()))
}

#[tokio::test(flavor = "multi_thread")]
async fn decoder_robustness_fuzz_no_panic() {
    // Single node with no cluster secret (loopback): lets the test
    // drive the framing/handshake/RPC decoders directly.
    let mut cluster = Cluster::start(1, RaftReadMode::ReadIndex, None).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    let engine = cluster.nodes[0].eng();
    create_table(&engine);
    insert_batch(&engine, 0, 5).expect("seed");
    let addr = cluster.nodes[0].raft_addr.clone();

    // Deterministic pseudo-random garbage (LCG).
    let mut state: u64 = 0x1234_5678_9abc_def0;
    let mut next_byte = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state & 0xff) as u8
    };

    // 1) Raw pre-handshake garbage: random bytes, bogus length
    // prefixes (0, huge), truncated frames.
    for _ in 0..12 {
        if let Ok(mut s) = tokio::net::TcpStream::connect(&addr).await {
            let n = 1 + (next_byte() as usize % 200);
            let junk: Vec<u8> = (0..n).map(|_| next_byte()).collect();
            let _ = s.write_all(&junk).await;
            let _ = s.shutdown().await;
        }
    }
    for hdr in [
        vec![0u8; 4],
        vec![0xff, 0xff, 0xff, 0xff],
        vec![0x00, 0x00, 0x01, 0x00], // 65536 declared, never sent
        vec![5, 0, 0, 0, 20, 1, 2],
    ] {
        if let Ok(mut s) = tokio::net::TcpStream::connect(&addr).await {
            let _ = s.write_all(&hdr).await;
            let _ = s.shutdown().await;
        }
    }

    // 2) Post-handshake garbage Raft RPC payloads: every one must
    // get an error reply or a clean close, never a panic/hang.
    let garbage_payloads: Vec<Vec<u8>> = vec![
        Vec::new(),
        b"not json".to_vec(),
        b"{\"vote\":".to_vec(),
        b"{}".to_vec(),
        b"[]".to_vec(),
        vec![0xff; 64],
        vec![0u8; 128],
        // Truncated snapshot envelope: huge vote_len.
        vec![0xff, 0xff, 0xff, 0x7f, 1, 2, 3],
        // Random blobs.
        (0..300).map(|_| next_byte()).collect(),
        (0..5000).map(|_| next_byte()).collect(),
    ];
    for ty in [20u8, 22, 24] {
        for payload in &garbage_payloads {
            let Ok(mut s) = tokio::net::TcpStream::connect(&addr).await else {
                continue;
            };
            // Challenge.
            let _ = read_raw_frame(&mut s, Duration::from_secs(2)).await;
            // Hello: proto=1, term=0, empty proof, node_id="fuzz".
            let mut hello = Vec::new();
            hello.extend_from_slice(&1u32.to_le_bytes());
            hello.extend_from_slice(&0u64.to_le_bytes());
            hello.extend_from_slice(&0u32.to_le_bytes());
            hello.extend_from_slice(&4u32.to_le_bytes());
            hello.extend_from_slice(b"fuzz");
            if s.write_all(&frame_bytes(2, &hello)).await.is_err() {
                continue;
            }
            // Welcome.
            let _ = read_raw_frame(&mut s, Duration::from_secs(2)).await;
            if s.write_all(&frame_bytes(ty, payload)).await.is_err() {
                continue;
            }
            // Any outcome is acceptable (error frame, EOF) as long as
            // it arrives/closes promptly.
            let _ = read_raw_frame(&mut s, Duration::from_millis(500)).await;
        }
    }

    // The node survived the storm: still leader, still serving.
    let status = admin_command(&addr, &None, "fuzz", "status", "")
        .await
        .expect("admin status after fuzz");
    assert!(
        status.contains("leader"),
        "status after fuzz should report raft leader: {status}"
    );
    insert_batch(&engine, 5, 5).expect("insert after fuzz");
    assert_eq!(count(&engine), 10);
    cluster.stop_all().await;
}

#[test]
fn mode_mixing_refused() {
    // Raft dir opened in manual mode: always refused.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let rcfg = ReplConfig {
            mode: ReplMode::Raft,
            node_id: "7".to_string(),
            initial_role: Some(Role::Replica),
            ..Default::default()
        };
        let _state = ReplState::new(root.clone(), rcfg).expect("raft state");
        drop(_state);
        match ReplState::new(root.clone(), ReplConfig::default()) {
            Err(Error::Repl(msg)) => {
                assert!(msg.contains("Raft"), "unexpected message: {msg}");
            }
            other => panic!("manual open of raft dir must fail, got {other:?}"),
        }
    }
    // Manual dir with data opened in Raft mode: refused.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        {
            let rcfg = ReplConfig {
                node_id: "manual1".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            };
            let state = ReplState::new(root.clone(), rcfg).expect("manual state");
            let opts = EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..EngineOptions::default()
            };
            let engine =
                Engine::open_with_options(root.to_str().expect("utf8"), opts).expect("engine");
            create_table(&engine);
            insert_batch(&engine, 0, 3).expect("manual insert");
        }
        let rcfg = ReplConfig {
            mode: ReplMode::Raft,
            node_id: "3".to_string(),
            initial_role: Some(Role::Replica),
            ..Default::default()
        };
        match ReplState::new(root.clone(), rcfg) {
            Err(Error::Repl(msg)) => {
                assert!(msg.contains("Raft"), "unexpected message: {msg}");
            }
            other => panic!("raft open of manual dir must fail, got {other:?}"),
        }
    }
}

#[cfg(feature = "fault-inject")]
async fn wait_node_failed(node: &RNode, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let runtime_failed = node
            .runtime
            .as_ref()
            .map(|rt| rt.is_failed())
            .unwrap_or(false);
        let info_failed = node.st().raft_info().failed.is_some();
        if runtime_failed || info_failed {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {} never entered failed-stop (raft_state={})",
            node.id,
            node.raft_state()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn fail_stop_on_injected_fsync_failure() {
    // Leader fail-stop: an fsync failure on the leader's WAL must
    // fail-stop the node (loud failed status, writes refused, the
    // unacked batch never applied) instead of acking unsynced data.
    {
        let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
        let leader = cluster.create_trades_on_leader().await;
        let leader_engine = cluster.nodes[leader].eng();
        insert_batch(&leader_engine, 0, 10).expect("seed");
        for node in &cluster.nodes {
            wait_count(node, 10, Duration::from_secs(20)).await;
        }
        let applied_before = cluster.nodes[leader].applied();

        cluster.nodes[leader]
            .st()
            .wal()
            .expect("leader wal")
            .set_fault_fsync(true);
        let err = insert_batch(&leader_engine, 100, 5);
        assert!(err.is_err(), "leader acked despite fsync failure: {err:?}");
        wait_node_failed(&cluster.nodes[leader], Duration::from_secs(20)).await;
        let reason = cluster.nodes[leader]
            .runtime
            .as_ref()
            .expect("runtime")
            .failed_reason()
            .or_else(|| cluster.nodes[leader].st().raft_info().failed.clone());
        assert!(
            reason.as_deref().unwrap_or("").contains("fatal")
                || reason.as_deref().unwrap_or("").contains("Fatal")
                || reason.as_deref().unwrap_or("").contains("storage")
                || reason.as_deref().unwrap_or("").contains("Storage"),
            "failed-stop reason should name the fatal storage error, got {reason:?}"
        );
        // The failed batch never applied and further writes refuse.
        assert_eq!(cluster.nodes[leader].applied(), applied_before);
        assert!(insert_batch(&leader_engine, 200, 5).is_err());

        // Disarm + restart: the uncommitted tail (n=100..) is gone
        // everywhere after the node rejoins under the new leader.
        cluster.nodes[leader]
            .st()
            .wal()
            .expect("leader wal")
            .set_fault_fsync(false);
        cluster.kill(leader).await;
        cluster.restart_warm(leader).await;
        let _new_leader = cluster.wait_leader(Duration::from_secs(25)).await;
        for node in &cluster.nodes {
            wait_count(node, 10, Duration::from_secs(20)).await;
            let vals = values(&node.eng());
            assert_prefix(&vals, 10);
        }
        // Retry across a possible leader change between observing
        // the leader and proposing (routine under full-suite load;
        // the failed node's rejoin can force one re-election).
        cluster.insert_batch_on_leader(10, 5).await;
        for node in &cluster.nodes {
            wait_count(node, 15, Duration::from_secs(25)).await;
        }
        cluster.stop_all().await;
    }

    // Follower fail-stop: the same fault on a follower fail-stops
    // only that follower (quorum writes still ack on the leader);
    // after disarm + restart it catches up.
    {
        let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
        let leader = cluster.create_trades_on_leader().await;
        let leader_engine = cluster.nodes[leader].eng();
        insert_batch(&leader_engine, 0, 10).expect("seed");

        let follower = (0..3).find(|&i| i != leader).expect("follower");
        let follower_applied_before = cluster.nodes[follower].applied();
        cluster.nodes[follower]
            .st()
            .wal()
            .expect("follower wal")
            .set_fault_fsync(true);
        // Quorum (leader + other follower) still acks.
        insert_batch(&leader_engine, 10, 5).expect("quorum write acks");
        wait_node_failed(&cluster.nodes[follower], Duration::from_secs(20)).await;
        assert!(
            cluster.nodes[follower].applied() < cluster.nodes[leader].applied(),
            "failed follower must not have applied the quorum batch"
        );
        let _ = follower_applied_before;

        cluster.nodes[follower]
            .st()
            .wal()
            .expect("follower wal")
            .set_fault_fsync(false);
        cluster.kill(follower).await;
        cluster.restart_warm(follower).await;
        wait_count(&cluster.nodes[follower], 15, Duration::from_secs(25)).await;
        assert_prefix(&values(&cluster.nodes[follower].eng()), 15);
        cluster.stop_all().await;
    }
}

/// Issue #657: a write that was already ISSUED to the raft core
/// (entry appended in the leader's log) but whose leader then loses
/// leadership before the commit reply must surface as
/// `OutcomeUnknown` ("it may or may not have committed; re-read
/// before retrying"), never as a definitive `NotLeader` refusal.
/// Pre-fix the bridge mapped OpenRaft's post-issue
/// `ForwardToLeader` to `NotLeader`/25006 ("write was refused"),
/// so any client retrying on 25006 (crashtest's leader-follow,
/// the gateway's definitive-refusal retry) re-executed the
/// statement while the first entry later committed under the new
/// leader — duplicating every row (seed 53622 WAL: term-3 Append
/// seq 4 committed via the term-7 noop seq 5, resent as seq 7).
/// Also covers the happy path after the stepdown: a fresh write
/// acks exactly once on the healed cluster.
#[tokio::test(flavor = "multi_thread")]
async fn issued_write_losing_leadership_is_outcome_unknown_657() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed");
    for node in &cluster.nodes {
        wait_count(node, 10, Duration::from_secs(20)).await;
    }
    let last_log_index = |rt: &RaftRuntime| rt.raft_handle().metrics().borrow().last_log_index;

    // Attempt loop: under light load the writer may commit+ack
    // before the partition lands (then heal and try the next
    // batch), and a writer scheduled only after the old leader
    // already stepped down is refused pre-proposal (legitimate
    // NotLeader, retry). The attempt that matters is the one
    // where the entry was observably appended (log index moved)
    // and leadership was then lost: THAT error must be
    // OutcomeUnknown.
    let mut acked_rows: i64 = 0;
    let mut attempted_bases: Vec<i64> = Vec::new();
    let mut saw_outcome_unknown = false;
    // Determinism (#657 negctl): delay follower AppendEntries
    // processing (set just before each spawn below, cleared at
    // every heal) so the writer's entry is appended in the
    // leader's log but cannot commit (no follower acks) while we
    // partition and step it down.
    for attempt in 0..4 {
        let base = 100 + attempt * 100;
        attempted_bases.push(base);
        // Re-resolve the leader per attempt: a previous attempt's
        // stepdown may have moved leadership.
        let leader = cluster.wait_leader(Duration::from_secs(25)).await;
        let leader_engine = cluster.nodes[leader].eng();
        let leader_runtime = Arc::clone(
            cluster.nodes[leader]
                .runtime
                .as_ref()
                .expect("leader runtime present"),
        );
        let before_idx = last_log_index(&leader_runtime).unwrap_or(0);
        // Hold the leader's replication RPCs for 20 s via its
        // outgoing edge faults: the entry is appended in the
        // leader's log but no AppendEntries reaches a follower
        // (and the leader's tail-retry cannot bypass a persistent
        // edge delay the way it bypasses one-shot response
        // delays — #332 shape). Followers elect a successor in
        // the window; the old leader still believes itself
        // leader until heal discovery, so the writer's
        // pre-proposal checks pass and the entry is issued.
        let leader_id = cluster.nodes[leader].id;
        for node in &cluster.nodes {
            if node.id != leader_id {
                cluster.nodes[leader]
                    .faults
                    .set_edge(leader_id, node.id, false, 20_000);
            }
        }
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel::<std::result::Result<QueryResult, Error>>();
        let writer_engine = Arc::clone(&leader_engine);
        let done_writer = Arc::clone(&done);
        std::thread::spawn(move || {
            let res = writer_engine.execute(&insert_batch_sql(base, 5));
            done_writer.store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = tx.send(res);
        });
        // Partition the leader the moment our entry is appended.
        let mut issued = false;
        let poll_deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !done.load(std::sync::atomic::Ordering::SeqCst) {
            if last_log_index(&leader_runtime).unwrap_or(0) > before_idx {
                issued = true;
                cluster.partition(leader);
                break;
            }
            assert!(
                std::time::Instant::now() < poll_deadline,
                "writer thread never issued (attempt {attempt})"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        if issued {
            // Let the followers elect a successor while the old
            // leader is partitioned, then heal: the old leader
            // discovers the higher term, steps down, and OpenRaft
            // resolves the pending write as ForwardToLeader —
            // well before the bridge write-timeout would fire.
            // (A partitioned leader alone does not step down
            // promptly, so partitioning and merely waiting would
            // exercise the timeout branch instead, #657 negctl.)
            let _new_leader = cluster
                .wait_leader_excluding(leader, Duration::from_secs(25))
                .await;
            // Heal: the successor's higher-term AppendEntries
            // reach the old leader, stepping it down and
            // resolving the pending write as ForwardToLeader.
            // The held entry never reached the followers (edge
            // delay above), so it is dropped with the old
            // leader's uncommitted tail — the outcome-unknown
            // client must re-read and find it absent.
            cluster.heal_all();
        }
        let res = rx
            .recv_timeout(Duration::from_secs(60))
            .expect("stepdown writer did not return (anti-hang 60s)");
        match res {
            Ok(_) => {
                // Committed+acked before the partition landed:
                // heal and use the next batch for the stepdown leg.
                eprintln!("[657] attempt {attempt} acked Ok (issued={issued})");
                acked_rows += 5;
                cluster.heal_all();
                wait_count(
                    &cluster.nodes[leader],
                    10 + acked_rows,
                    Duration::from_secs(20),
                )
                .await;
            }
            Err(Error::OutcomeUnknown(msg)) if msg.contains("leadership changed during write") => {
                assert!(
                    msg.contains("may or may not have committed"),
                    "outcome-unknown must tell the client to re-read, got: {msg}"
                );
                assert!(
                    !msg.to_lowercase().contains("not leader"),
                    "post-issue outcome must not masquerade as a definitive \
                     leader refusal (text-matching clients would retry and \
                     duplicate, #657): {msg}"
                );
                saw_outcome_unknown = true;
                break;
            }
            Err(Error::OutcomeUnknown(msg)) => {
                // Bridge-timeout branch (slow host: stepdown took
                // longer than the write timeout): honest outcome,
                // but not the ForwardToLeader branch under test.
                // Heal and try the next batch.
                eprintln!("[657] inconclusive timeout-branch outcome: {msg}");
                cluster.heal_all();
                cluster.wait_leader(Duration::from_secs(25)).await;
            }
            Err(Error::NotLeader(msg)) if issued => {
                panic!(
                    "issued write that lost leadership returned definitive \
                     NotLeader ({msg}): a retrying client duplicates the \
                     batch when the entry commits under the new leader (#657)"
                );
            }
            Err(Error::NotLeader(msg)) => {
                // Refused before our entry was appended (writer
                // scheduled after stepdown): legitimate, retry
                // after healing on the (new) leader.
                eprintln!("[657] attempt {attempt} pre-proposal NotLeader: {msg}");
                cluster.heal_all();
                cluster.wait_leader(Duration::from_secs(25)).await;
            }
            Err(e) => panic!("unexpected stepdown writer error: {e:?}"),
        }
    }
    assert!(
        saw_outcome_unknown,
        "never observed a post-issue stepdown in 4 attempts (attempted bases {attempted_bases:?})"
    );

    // Heal and settle: the ambiguous entry either committed
    // exactly once under the new leader or was dropped with the
    // old leader's uncommitted tail. Never twice, never partial.
    cluster.heal_all();
    cluster.wait_leader(Duration::from_secs(25)).await;
    let settle_deadline = std::time::Instant::now() + Duration::from_secs(30);
    let mut stable = 0;
    let mut prev: Option<(Vec<u64>, Vec<Option<i64>>)> = None;
    loop {
        let applied: Vec<u64> = cluster.nodes.iter().map(|n| n.applied()).collect();
        let counts: Vec<Option<i64>> = cluster.nodes.iter().map(|n| try_count(&n.eng())).collect();
        let cur = (applied.clone(), counts.clone());
        if prev.as_ref() == Some(&cur) && applied.iter().all(|a| *a == applied[0]) {
            stable += 1;
            if stable >= 3 {
                break;
            }
        } else {
            stable = 0;
        }
        prev = Some(cur);
        assert!(
            std::time::Instant::now() < settle_deadline,
            "nodes never settled after heal (applied={applied:?} counts={counts:?})"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    for node in &cluster.nodes {
        let vals = values(&node.eng());
        assert_eq!(
            &vals[..10],
            &(0..10).collect::<Vec<i64>>(),
            "seed prefix damaged"
        );
        let mut present_total = 0usize;
        for &base in &attempted_bases {
            let n_present = vals
                .iter()
                .filter(|v| **v >= base && **v < base + 5)
                .count();
            assert!(
                n_present == 0 || n_present == 5,
                "ambiguous batch @{base} landed partial/duplicated \
                 ({n_present} of 5 rows) on node {}: {vals:?}",
                node.id
            );
            present_total += n_present;
        }
        assert_eq!(
            vals.len(),
            10 + present_total,
            "stray rows on node {} (acked_rows={acked_rows}): {vals:?}",
            node.id
        );
    }

    // Happy path after heal: a fresh write acks exactly once.
    cluster.insert_batch_on_leader(500, 5).await;
    for node in &cluster.nodes {
        let vals = values(&node.eng());
        assert_eq!(
            vals.iter().filter(|v| **v >= 500 && **v < 505).count(),
            5,
            "post-heal batch not exactly once on node {}: {vals:?}",
            node.id
        );
    }
    cluster.stop_all().await;
}
