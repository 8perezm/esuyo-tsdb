use super::*;

// ---------------------------------------------------------------------
// Review fixes 1+2 in raft mode: publish fault rollback + PG retry
// ---------------------------------------------------------------------

fn raft_seed_three_dates(engine: &Engine) {
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .expect("create t");
    for d in 0..3u32 {
        for r in 0..3i64 {
            engine
                .execute(&format!(
                    "INSERT INTO t VALUES ('2026-12-{} 10:0{r}:00', 'S{d}{r}', {})",
                    11 + d,
                    d as i64 * 10 + r
                ))
                .expect("seed insert");
        }
    }
}

fn raft_expected_pairs() -> Vec<(String, i64)> {
    let mut v: Vec<(String, i64)> = Vec::new();
    for d in 0..3i64 {
        for r in 0..3i64 {
            v.push((format!("S{d}{r}"), d * 10 + r));
        }
    }
    for d in 0..3i64 {
        v.push((format!("P{d}"), 90 + d));
    }
    v.sort_by_key(|(_, n)| *n);
    v
}

fn raft_pairs(engine: &Engine) -> Option<Vec<(String, i64)>> {
    match engine.execute("SELECT sym, n FROM t ORDER BY n") {
        Ok(QueryResult::Rows(rs)) => {
            let mut out = Vec::new();
            for r in rs.rows() {
                match (&r[0], &r[1]) {
                    (Value::Text(s), Value::Long(n)) => out.push((s.clone(), *n)),
                    _ => return None,
                }
            }
            Some(out)
        }
        _ => None,
    }
}

/// Review fix 1 (raft): inject a fault at every ALTER fault point
/// on a single-node raft leader. The proposed ALTER must fail
/// without corrupting converted partitions: old-shape INSERTs
/// into every partition keep working on the leader, and after a
/// cold restart (log replay rolls the ALTER forward) every
/// acknowledged row is present and aligned.
/// Serializes the raft tests that run ALTER (the ALTER fault
/// hook is process-global; see `tests/schema_alter.rs`).
#[cfg(feature = "fault-inject")]
static RAFT_ALTER_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(feature = "fault-inject")]
pub(super) fn raft_alter_test_lock() -> std::sync::MutexGuard<'static, ()> {
    match RAFT_ALTER_TEST_LOCK.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

#[cfg(feature = "fault-inject")]
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn raft_alter_publish_fault_rolls_back() {
    let _g = raft_alter_test_lock();
    let points = [
        ALTER_FAULT_MID_BUILD,
        ALTER_FAULT_AFTER_MARKER,
        ALTER_FAULT_PRE_FLIP,
        ALTER_FAULT_AFTER_FLIP,
        ALTER_FAULT_MID_SCHEMA,
    ];
    for point in points {
        let mut cluster = Cluster::start(1, RaftReadMode::ReadIndex, default_secret()).await;
        let leader = cluster.wait_leader(Duration::from_secs(25)).await;
        let engine = cluster.nodes[leader].eng();
        raft_seed_three_dates(&engine);

        set_alter_fault(point);
        let res = engine.execute("ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
        set_alter_fault(0);
        assert!(
            res.is_err(),
            "raft fault point {point}: ALTER unexpectedly succeeded ({res:?})"
        );
        // Post-fault old-shape writes into every partition: with a
        // clean rollback the leader keeps accepting them
        // (MID_BUILD aborted pre-propose); where the raft apply
        // failure poisoned the node they are rejected (not
        // acknowledged) until restart — the review's fallback.
        // Either way, only ACKED rows may be required later.
        let mut expected = raft_expected_pairs();
        expected.retain(|(_, n)| *n < 90);
        for d in 0..3i64 {
            let sql = format!(
                "INSERT INTO t VALUES ('2026-12-{} 12:00:00', 'P{d}', {})",
                11 + d,
                90 + d
            );
            match engine.execute(&sql) {
                Ok(_) => {
                    expected.push((format!("P{d}"), 90 + d));
                    expected.sort_by_key(|(_, n)| *n);
                }
                Err(e) => {
                    eprintln!("raft point {point}: post-fault insert rejected: {e}");
                }
            }
        }
        // In-process reads only make sense while the node is alive:
        // a poisoned node (failed-stop) rejects reads too, and the
        // restart check below is the real convergence assertion.
        if let Some(pairs) = raft_pairs(&engine) {
            assert_eq!(
                pairs,
                expected.clone(),
                "raft point {point}: in-process rows missing/misaligned"
            );
        } else {
            eprintln!("raft point {point}: node in failed-stop; deferring to restart check");
        }

        // Cold restart: replay applies the logged ALTER (fault was
        // one-shot) and converts every physical row.
        cluster.restart_cold(leader).await;
        let leader = cluster.wait_leader(Duration::from_secs(25)).await;
        let engine = cluster.nodes[leader].eng();
        let expected_row_count = expected.len();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            if raft_pairs(&engine).as_ref() == Some(&expected) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "raft point {point}: rows not converged after restart: {:?}",
                raft_pairs(&engine)
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if point == ALTER_FAULT_MID_BUILD {
            // Pre-build abort: nothing was ever proposed.
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(
                engine.execute("SELECT px FROM t").is_err(),
                "raft MID_BUILD abort must leave the old schema"
            );
        } else {
            // Replay rolled the ALTER forward: px filled everywhere.
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            loop {
                let px_ok = match engine.execute("SELECT px FROM t") {
                    Ok(QueryResult::Rows(rs)) => {
                        let rows = rs.rows();
                        rows.len() == expected_row_count
                            && rows.iter().all(|r| r[0] == Value::Float(1.5))
                    }
                    _ => false,
                };
                if px_ok {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "raft point {point}: px not filled after restart replay"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        cluster.stop_all().await;
    }
}

/// Review fix 2 (raft): PG inserts during a raft ALTER publish
/// must see ZERO client errors (simple + extended protocol); the
/// server retries SchemaChanged internally.
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn raft_pg_inserts_no_errors_during_alter() {
    #[cfg(feature = "fault-inject")]
    let _g = raft_alter_test_lock();
    use std::sync::atomic::AtomicU64;
    let mut cluster = Cluster::start(1, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(25)).await;
    let engine = cluster.nodes[leader].eng();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .expect("create t");
    // 20 dates x 2000 rows: wide publish window.
    for d in 1..=20u32 {
        let mut values = String::with_capacity(2000 * 44);
        for i in 0..2000 {
            if i != 0 {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-{d:02} 10:{:02}:{:02}', 'S', {i})",
                i / 60 % 60,
                i % 60
            ));
        }
        engine
            .execute(&format!("INSERT INTO t VALUES {values}"))
            .expect("seed insert");
    }
    cluster.start_pg(leader).await;
    let pg_addr = cluster.nodes[leader].pg_addr.expect("pg addr");
    let client = gw_connect(pg_addr.port()).await.expect("pg connect");

    let stop = Arc::new(AtomicBool::new(false));
    let inserted = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));
    let first_error: Arc<std::sync::Mutex<Option<String>>> = Arc::new(std::sync::Mutex::new(None));
    let writer = {
        let stop = Arc::clone(&stop);
        let inserted = Arc::clone(&inserted);
        let errors = Arc::clone(&errors);
        let first_error = Arc::clone(&first_error);
        tokio::spawn(async move {
            let mut i: i64 = 2_000_000;
            let mut simple = true;
            while !stop.load(Ordering::Relaxed) {
                let outcome: Result<(), tokio_postgres::Error> = if simple {
                    let sql = format!(
                        "INSERT INTO t (ts, sym, n) VALUES \
                         ('2026-12-11 12:00:00', 'W', {i})"
                    );
                    client.simple_query(&sql).await.map(|_| ())
                } else {
                    // Extended protocol (Parse/Bind/Execute) with
                    // literal values (bind types stay Unknown
                    // server-side, which tokio-postgres cannot
                    // serialize Rust types against).
                    let sql = format!(
                        "INSERT INTO t (ts, sym, n) VALUES \
                         ('2026-12-11 12:00:00', 'W', {i})"
                    );
                    client.execute(sql.as_str(), &[]).await.map(|_| ())
                };
                match outcome {
                    Ok(()) => {
                        inserted.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                        let mut guard = first_error.lock().unwrap();
                        if guard.is_none() {
                            *guard = Some(format!(
                                "{e:?} sqlstate={:?}",
                                e.as_db_error().map(|d| d.code().code().to_string())
                            ));
                        }
                    }
                }
                simple = !simple;
                i += 1;
            }
        })
    };

    let alter_engine = cluster.nodes[leader].eng();
    let alter_res = tokio::task::spawn_blocking(move || {
        alter_engine.execute("ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5")
    })
    .await
    .expect("alter join");
    alter_res.unwrap_or_else(|e| panic!("raft ALTER failed: {e}"));
    tokio::time::sleep(Duration::from_millis(150)).await;
    stop.store(true, Ordering::Relaxed);
    let _ = writer.await;

    let n_err = errors.load(Ordering::Relaxed);
    let n_ins = inserted.load(Ordering::Relaxed);
    assert_eq!(
        n_err,
        0,
        "raft PG client saw {n_err} errors during ALTER (first: {:?}); \
         SchemaChanged must be retried inside the server",
        first_error.lock().unwrap()
    );
    assert!(n_ins > 0, "no raft PG INSERT completed during ALTER");
    match engine.execute("SELECT COUNT(*) FROM t") {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(
                rs.rows().first().and_then(|r| r.first()),
                Some(&Value::Long(40_000 + n_ins as i64)),
                "rows lost during raft ALTER"
            );
        }
        other => panic!("count query failed: {other:?}"),
    }
    cluster.stop_all().await;
}

// ---------------------------------------------------------------------
// Phase A4 F3 + large Raft COPY: partition/commit-durability and
// the >=400k-row Raft COPY with follower snapshot catch-up.
// ---------------------------------------------------------------------

/// Start pgwire on one node with a configurable COPY chunk size.
async fn start_pg_chunkn(
    cluster: &mut Cluster,
    idx: usize,
    copy_chunk_rows: usize,
) -> std::net::SocketAddr {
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
        copy_chunk_rows,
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

fn sum_n(engine: &Engine) -> i64 {
    match engine.execute("SELECT SUM(n) FROM trades") {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            Some(Value::Float(f)) => *f as i64,
            other => panic!("unexpected SUM row {other:?}"),
        },
        other => panic!("unexpected SUM result {other:?}"),
    }
}

/// F3: partition the leader mid-COPY (FaultControl edge cuts).
/// The client's finish must fail (never success-with-prefix);
/// after healing, the new leader's watcher aborts the orphan and
/// every node converges on zero COPY rows.
#[tokio::test(flavor = "multi_thread")]
async fn raft_copy_partitioned_leader_finish_fails_orphan_aborted() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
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

    // Chunk replicated (open tx pins leader + a follower).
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
            "open COPY never replicated: {}",
            cluster.nodes[leader].diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    cluster.partition(leader);
    // Drive finish concurrently with the majority-side election
    // (minority-partition precedent): a partitioned leader's
    // commit/abort waits are bounded by internal deadlines
    // (bridge write timeout, barrier applied-wait incl. the
    // synchronous abort's re-check against the uncommitted tail)
    // and resolve promptly once heal/step-down truncates that
    // tail. Poll finish while waiting for the new leader, heal,
    // then require an error — never a success-with-prefix.
    let finish_fut = sink.as_mut().finish();
    tokio::pin!(finish_fut);
    let mut finish_res: Option<Result<u64, tokio_postgres::Error>> = None;
    let new_leader = tokio::select! {
        res = &mut finish_fut => {
            finish_res = Some(res);
            cluster
                .wait_leader_excluding(leader, Duration::from_secs(30))
                .await
        }
        nl = cluster.wait_leader_excluding(leader, Duration::from_secs(30)) => nl,
    };
    cluster.heal_all();
    let finish_res = match finish_res {
        Some(r) => r,
        None => tokio::time::timeout(Duration::from_secs(90), &mut finish_fut)
            .await
            .expect("COPY finish against partitioned leader hung even after heal"),
    };
    assert!(
        finish_res.is_err(),
        "partitioned leader must not ack a COPY commit: {finish_res:?}"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if cluster.nodes[new_leader].st().blocked_before_seq() == 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "orphan COPY tx never aborted after heal: {}",
            cluster.nodes[new_leader].diag()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let new_eng = cluster.nodes[new_leader].eng();
    assert_eq!(count(&new_eng), 0, "partitioned COPY must land zero rows");
    insert_batch(&new_eng, 0, 5).expect("insert after orphan abort");
    for node in &cluster.nodes {
        wait_count(node, 5, Duration::from_secs(25)).await;
    }
    assert_eq!(values(&new_eng), vec![0, 1, 2, 3, 4]);
    assert_no_failed_nodes(&cluster);
    drop(client);
    cluster.stop_all().await;
}

/// F3: a COPY whose commit is quorum-durable while follower apply
/// is paused must still publish in full after the leader is
/// killed and a follower is elected (0-or-full, never prefix).
#[tokio::test(flavor = "multi_thread")]
async fn raft_copy_commit_durable_survives_leader_kill() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_eng = cluster.nodes[leader].eng();
    insert_batch(&leader_eng, 0, 5).expect("seed");
    for node in &cluster.nodes {
        wait_count(node, 5, Duration::from_secs(20)).await;
    }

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
            b"2026-12-11 10:01:00\t100\n2026-12-11 10:01:01\t101\n\
              2026-12-11 10:01:02\t102\n2026-12-11 10:01:03\t103\n",
        ))
        .await
        .expect("send copy rows");
    let copied = tokio::time::timeout(Duration::from_secs(30), sink.as_mut().finish())
        .await
        .expect("COPY finish hung")
        .expect("COPY commit must ack while followers are apply-paused");
    assert_eq!(copied, 4);
    assert_eq!(count(&leader_eng), 9, "leader applied the full COPY");

    cluster.kill(leader).await;
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(30))
        .await;
    for node in &cluster.nodes {
        node.faults.set_apply_paused(false);
    }
    wait_count(&cluster.nodes[new_leader], 9, Duration::from_secs(30)).await;

    cluster.restart_warm(leader).await;
    for node in &cluster.nodes {
        wait_count(node, 9, Duration::from_secs(30)).await;
    }
    assert_no_failed_nodes(&cluster);
    let new_eng = cluster.nodes[new_leader].eng();
    assert_eq!(
        values(&new_eng),
        vec![0, 1, 2, 3, 4, 100, 101, 102, 103],
        "survivors converge on the full committed COPY, never a prefix"
    );
    drop(client);
    cluster.stop_all().await;
}

/// A4 perf/integration gate: Raft COPY of 400,000 rows with a
/// follower killed beforehand, then snapshot catch-up of that
/// follower after the leader purges its log. Asserts the exact
/// SUM(n) (missing/duplicated rows change it) and prints timings.
///
/// Ignored: run explicitly with
///   cargo test --features server --test raft_cluster -- --ignored raft_copy_400k
#[tokio::test(flavor = "multi_thread")]
#[ignore = "long: 400k-row Raft COPY + snapshot catch-up; run with --ignored"]
async fn raft_copy_400k_rows_follower_snapshot_catchup() {
    use futures::SinkExt;
    const ROWS: i64 = 400_000;
    let mut cluster =
        Cluster::start_with_write_timeout(3, RaftReadMode::ReadIndex, default_secret(), 60_000)
            .await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_eng = cluster.nodes[leader].eng();
    // Scratch table whose inserts advance the log past the
    // snapshot keep-window later (does not pollute `trades`).
    leader_eng
        .execute("CREATE TABLE scratch (ts TIMESTAMP, n LONG)")
        .expect("create scratch");

    let follower = (0..3).find(|&i| i != leader).expect("follower");
    let survivor = (0..3)
        .find(|&i| i != leader && i != follower)
        .expect("survivor");
    cluster.kill(follower).await;

    let pg_addr = start_pg_chunkn(&mut cluster, leader, 50_000).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    let t0 = std::time::Instant::now();
    let mut i: i64 = 0;
    while i < ROWS {
        let end = (i + 8192).min(ROWS);
        let mut payload = String::with_capacity(((end - i) as usize) * 40);
        for n in i..end {
            payload.push_str(&format!(
                "2026-12-11 10:{:02}:{:02}\t{n}\n",
                (n / 60) % 60,
                n % 60
            ));
        }
        sink.as_mut()
            .send(bytes::Bytes::from(payload))
            .await
            .expect("send copy rows");
        i = end;
    }
    let copied = sink.as_mut().finish().await.expect("COPY finish");
    assert_eq!(copied, ROWS as u64);
    let copy_elapsed = t0.elapsed();
    eprintln!("[a4-400k] raft COPY of {ROWS} rows finished in {copy_elapsed:?}");
    wait_count(&cluster.nodes[survivor], ROWS, Duration::from_secs(90)).await;
    let want_sum = ROWS * (ROWS - 1) / 2;
    assert_eq!(sum_n(&leader_eng), want_sum, "leader SUM(n) exact");

    // Advance + snapshot + purge on the leader so the rejoined
    // follower cannot catch up from the log alone.
    let leader_root = cluster.nodes[leader].root.clone();
    let leader_meta_path = leader_root.parent().expect("root parent").join(format!(
        "{}.raft_meta.json",
        leader_root
            .file_name()
            .expect("root name")
            .to_string_lossy()
    ));
    let leader_purged = |path: &PathBuf| -> u64 {
        let Ok(text) = std::fs::read_to_string(path) else {
            return 0;
        };
        let Some(at) = text.find("\"purged\":{") else {
            return 0;
        };
        let tail = &text[at..];
        let Some(iat) = tail.find("\"index\":") else {
            return 0;
        };
        let num: String = tail[iat + 8..]
            .chars()
            .skip_while(|c| *c == ' ')
            .take_while(|c| c.is_ascii_digit())
            .collect();
        num.parse().unwrap_or(0)
    };
    let t1 = std::time::Instant::now();
    let mut scratch_n: i64 = 0;
    for round in 0..10 {
        for _ in 0..40 {
            leader_eng
                .execute(&format!(
                    "INSERT INTO scratch VALUES ('2026-12-11 10:00:00', {scratch_n})"
                ))
                .expect("advance log");
            scratch_n += 1;
        }
        if let Some(rt) = &cluster.nodes[leader].runtime {
            let _ = rt.trigger_snapshot().await;
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            if leader_purged(&leader_meta_path) > 20 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if leader_purged(&leader_meta_path) > 20 {
            break;
        }
        assert!(
            round < 9,
            "leader never purged log entries (purged index={})",
            leader_purged(&leader_meta_path)
        );
    }
    assert!(
        leader_purged(&leader_meta_path) > 20,
        "expected purged log on leader, purged index={}",
        leader_purged(&leader_meta_path)
    );

    cluster.restart_warm(follower).await;
    wait_count(&cluster.nodes[follower], ROWS, Duration::from_secs(90)).await;
    wait_applied(
        &cluster.nodes[follower],
        cluster.nodes[leader].applied(),
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(
        sum_n(&cluster.nodes[follower].eng()),
        want_sum,
        "snapshot-caught-up follower SUM(n) exact"
    );
    assert_no_failed_nodes(&cluster);
    eprintln!(
        "[a4-400k] snapshot catch-up of follower {} done in {:?}; total elapsed {:?}",
        cluster.nodes[follower].id,
        t1.elapsed(),
        t0.elapsed()
    );
    drop(client);
    cluster.stop_all().await;
}
