use super::*;

// ---------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn single_node_raft_and_restart() {
    let mut cluster = Cluster::start(1, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    assert_eq!(leader, 0);
    let engine = cluster.nodes[0].eng();
    create_table(&engine);
    insert_batch(&engine, 0, 10).expect("insert");
    assert_eq!(count(&engine), 10);

    // Cold restart: data + raft hard state survive, node re-elects
    // itself and keeps accepting writes.
    cluster.restart_cold(0).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    let engine = cluster.nodes[0].eng();
    assert_eq!(count(&engine), 10);
    insert_batch(&engine, 10, 5).expect("insert after restart");
    assert_eq!(count(&engine), 15);
    assert_prefix(&values(&engine), 15);
    cluster.stop_all().await;
}

/// Idle Raft nodes must not busy-loop. The watcher used to ask the
/// Raft core for its committed index through `with_raft_state()` on
/// every metrics-watch wakeup; the core's `flush_metrics()` then sent
/// on that same watch channel, re-waking the watcher before it could
/// ever park. In a 3-node cluster the leader's heartbeats kept this
/// ping-pong alive indefinitely (~24k eventfd wakeups/s, ~1.4 cores
/// per node, no network/disk bytes). Count watcher iterations over a
/// quiet second: bounded by the heartbeat cadence, not a spin.
#[tokio::test(flavor = "multi_thread")]
async fn idle_raft_watcher_does_not_spin() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let before: Vec<u64> = cluster
        .nodes
        .iter()
        .map(|n| n.runtime.as_ref().expect("runtime").watcher_iterations())
        .collect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after: Vec<u64> = cluster
        .nodes
        .iter()
        .map(|n| n.runtime.as_ref().expect("runtime").watcher_iterations())
        .collect();
    for (i, (b, a)) in before.iter().zip(after.iter()).enumerate() {
        let delta = a.saturating_sub(*b);
        assert!(
            delta < 200,
            "node {} watcher ran {delta} iterations in 1 s idle \
             (self-sustaining metrics-watch ping-pong regression)",
            i + 1
        );
    }
    cluster.stop_all().await;
}

/// Edge case: a loaded-then-idle cluster, including after a leader
/// kill/failover, must also settle down. WAL append/apply wake many
/// tasks; none may leave a self-retriggering metrics loop behind.
#[tokio::test(flavor = "multi_thread")]
async fn loaded_then_idle_and_failover_watcher_does_not_spin() {
    let mut cluster = Cluster::start(3, RaftReadMode::Lease, default_secret()).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    let leader = cluster.leader_idx().expect("leader");
    let engine = cluster.nodes[leader].eng();
    create_table(&engine);
    insert_batch(&engine, 0, 100).expect("insert");
    let applied = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, applied, Duration::from_secs(20)).await;
        }
    }
    // Fail over: kill the leader and wait for a new one, then idle.
    cluster.kill(leader).await;
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(20))
        .await;
    assert_ne!(new_leader, leader);
    tokio::time::sleep(Duration::from_millis(500)).await;

    let live: Vec<usize> = (0..cluster.nodes.len()).filter(|i| *i != leader).collect();
    let before: Vec<u64> = live
        .iter()
        .map(|i| {
            cluster.nodes[*i]
                .runtime
                .as_ref()
                .expect("runtime")
                .watcher_iterations()
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after: Vec<u64> = live
        .iter()
        .map(|i| {
            cluster.nodes[*i]
                .runtime
                .as_ref()
                .expect("runtime")
                .watcher_iterations()
        })
        .collect();
    for (idx, (b, a)) in before.iter().zip(after.iter()).enumerate() {
        let delta = a.saturating_sub(*b);
        assert!(
            delta < 200,
            "node {} watcher ran {delta} iterations in 1 s after failover \
             (self-sustaining metrics-watch ping-pong regression)",
            live[idx] + 1
        );
    }
    cluster.stop_all().await;
}

/// ALTER after DELETE on an unclustered table (DELETE §22.2). The
/// tombstones must ride through the ALTER generation flip on the
/// leader AND on every follower: no deleted row may reappear and no
/// live row may vanish, including after a cold leader restart.
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn raft_alter_after_delete_carries_tombstones() {
    // This test's ALTER must not run while another test in this
    // binary has the process-global ALTER fault armed (#410): it
    // would consume the fault and fail with "injected ALTER fault".
    #[cfg(feature = "fault-inject")]
    let _g = raft_alter_test_lock();
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    // Every write goes through execute_write_on_leader /
    // insert_batch_on_leader: under parallel-suite load the leader
    // observed by wait_leader can step down before the next
    // statement proposes, so a bare `.expect()` on a fixed leader
    // flakes with NotLeader (issue #341). The retries are
    // condition-based (current leader + settled outcome), never
    // fixed sleeps.
    cluster
        .execute_write_on_leader("CREATE TABLE trades (ts TIMESTAMP, n LONG)", |e| {
            try_count(e).is_some()
        })
        .await;
    let leader = cluster.insert_batch_on_leader(0, 6).await;
    let engine = cluster.nodes[leader].eng();
    assert_eq!(count(&engine), 6);

    // Delete every odd n. This leaves 0, 2, 4 visible.
    let leader = cluster
        .execute_write_on_leader("DELETE FROM trades WHERE n = 1 OR n = 3 OR n = 5", |e| {
            try_count(e) == Some(3)
        })
        .await;
    let engine = cluster.nodes[leader].eng();
    assert_eq!(count(&engine), 3);
    let applied_delete = cluster.nodes[leader].applied();

    let leader = cluster
        .execute_write_on_leader("ALTER TABLE trades ADD COLUMN qty LONG DEFAULT 7", |e| {
            matches!(
                e.execute("SELECT qty FROM trades"),
                Ok(QueryResult::Rows(_))
            )
        })
        .await;
    let applied_alter = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, applied_alter, Duration::from_secs(20)).await;
        }
    }
    assert!(applied_alter > applied_delete, "ALTER was not proposed");

    // Every node must agree on the exact surviving set.
    for node in &cluster.nodes {
        let eng = node.eng();
        assert_eq!(count(&eng), 3, "node {} resurrected a deleted row", node.id);
        assert_eq!(
            values(&eng),
            vec![0, 2, 4],
            "node {} row set changed across ALTER",
            node.id
        );
        // The new column is readable with its default.
        match eng.execute("SELECT qty FROM trades ORDER BY n") {
            Ok(QueryResult::Rows(rs)) => assert_eq!(rs.rows().len(), 3, "altered column lost rows"),
            other => panic!("node {}: altered column unreadable: {other:?}", node.id),
        }
    }

    // Cold-restart the leader: replay of DeleteCommit + AlterTable must
    // re-establish the carried bitmap, never resurrect the odd rows.
    cluster.restart_cold(leader).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    let leader = cluster.leader_idx().expect("a leader after restart");
    let engine = cluster.nodes[leader].eng();
    assert_eq!(count(&engine), 3, "restart resurrected a deleted row");
    assert_eq!(
        values(&engine),
        vec![0, 2, 4],
        "restart changed the row set"
    );
    cluster.stop_all().await;
}

/// UPDATE (UPDATE design §7) is proposed once as a single
/// `UpdateCommit` (WAL kind 22) and applied identically on every node:
/// same values everywhere, and still the same after a cold leader
/// restart replays the log.
#[tokio::test(flavor = "multi_thread")]
async fn raft_update_converges_and_survives_leader_restart() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let engine = cluster.nodes[leader].eng();
    create_table(&engine); // trades(ts, n)
    insert_batch(&engine, 0, 12).expect("insert");
    assert_eq!(count(&engine), 12);

    let res = engine
        .execute("UPDATE trades SET n = n + 100 WHERE n < 4")
        .expect("update");
    match res {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!((tag.as_str(), rows_affected), ("UPDATE", 4))
        }
        other => panic!("unexpected UPDATE result: {other:?}"),
    }
    let applied_update = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, applied_update, Duration::from_secs(20)).await;
        }
    }

    let mut expected: Vec<i64> = vec![100, 101, 102, 103, 4, 5, 6, 7, 8, 9, 10, 11];
    expected.sort_unstable();
    for node in &cluster.nodes {
        let eng = node.eng();
        let mut got = values(&eng);
        got.sort_unstable();
        assert_eq!(got, expected, "node {} diverged after UPDATE", node.id);
    }

    // Cold-restart the leader: replaying the UpdateCommit must reproduce
    // the same image; followers keep the converged one throughout.
    cluster.restart_cold(leader).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    for node in &cluster.nodes {
        let eng = node.eng();
        let mut got = values(&eng);
        got.sort_unstable();
        assert_eq!(got, expected, "node {} changed across restart", node.id);
    }

    // UPDATE + DELETE, then VACUUM (kind 21) through Raft: every node
    // must bake the overlay into its vacuumed generation (follower
    // builds fence on the leader's predicted descriptor) and GC both
    // pointers — values identical everywhere.
    let leader = cluster.leader_idx().expect("leader after restart");
    let engine = cluster.nodes[leader].eng();
    engine
        .execute("UPDATE trades SET n = n + 1000 WHERE n < 10")
        .expect("second update");
    engine
        .execute("DELETE FROM trades WHERE n >= 1007")
        .expect("delete over updated rows");
    engine
        .execute("VACUUM TABLE trades FOR DATE '2026-12-11'")
        .expect("vacuum");
    let applied_vacuum = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, applied_vacuum, Duration::from_secs(20)).await;
        }
    }
    let expected_vacuum: Vec<i64> = vec![10, 11, 100, 101, 102, 103, 1004, 1005, 1006];
    for node in &cluster.nodes {
        let eng = node.eng();
        let mut got = values(&eng);
        got.sort_unstable();
        assert_eq!(
            got, expected_vacuum,
            "node {} diverged after VACUUM",
            node.id
        );
    }
    // Follower vacuum builds are background: bounded wait until every
    // node's baked generation has GC'd the overlay + tombstone.
    for node in &cluster.nodes {
        let part = node.root.join("2026.12.11").join("trades");
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while part.join(".updated").exists() || part.join(".deleted").exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "node {} vacuum never published (updated/deleted still live): {}",
                node.id,
                node.diag()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    // A fresh UPDATE overlay on the vacuumed generation, a newer day
    // (so day 11 auto-closes), then COMPRESS through Raft (kind 20):
    // compress bakes the overlay identically on every node.
    let leader = cluster.leader_idx().expect("leader before compress");
    let engine = cluster.nodes[leader].eng();
    engine
        .execute("UPDATE trades SET n = n + 7 WHERE n = 10")
        .expect("third update");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-12 10:00:00', 555)")
        .expect("insert newest day");
    let res = engine
        .execute("COMPRESS TABLE trades FOR DATE '2026-12-11'")
        .expect("compress");
    match res {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!((tag.as_str(), rows_affected), ("COMPRESS TABLE", 1))
        }
        other => panic!("unexpected COMPRESS result: {other:?}"),
    }
    let applied_compress = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, applied_compress, Duration::from_secs(20)).await;
        }
    }
    // #483/#484 round 5: `applied` is the Raft apply watermark of the
    // CompressPartition record — a follower's background compress
    // publish (certify + encode + flip + overlay GC) was never ordered
    // before it (publishing never was, on main either; main's
    // apply-time checkpoint merely gave the follower job time by
    // accident). Settle every node's bg compress jobs before
    // asserting the baked `.updated` pointer is gone, exactly like
    // `assert_byte_identical` settles bg seals. No assertion changed.
    for node in &cluster.nodes {
        esuyo_tsdb::bg_compress::wait_all_settled(&node.root);
    }
    let expected_final: Vec<i64> = vec![11, 17, 100, 101, 102, 103, 555, 1004, 1005, 1006];
    for node in &cluster.nodes {
        let eng = node.eng();
        let mut got = values(&eng);
        got.sort_unstable();
        assert_eq!(
            got, expected_final,
            "node {} diverged after COMPRESS",
            node.id
        );
        assert!(
            !node
                .root
                .join("2026.12.11")
                .join("trades")
                .join(".updated")
                .exists(),
            "node {} still carries the baked overlay pointer",
            node.id
        );
    }

    // Cold-restart the (possibly new) leader: the baked, compressed
    // image must reproduce exactly from the log + tree.
    let leader = cluster.leader_idx().expect("leader before final restart");
    cluster.restart_cold(leader).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    for node in &cluster.nodes {
        let eng = node.eng();
        let mut got = values(&eng);
        got.sort_unstable();
        assert_eq!(
            got, expected_final,
            "node {} changed across final restart",
            node.id
        );
    }
    cluster.stop_all().await;
}

/// Task N7: the variable-numeric retype is proposed once by the Raft
/// leader and applied identically on every node. All nodes must read
/// the same exact decimals and materialise byte-identical offset/blob
/// pairs (the same determinism contract the manual follower test
/// checks).
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn raft_variable_numeric_retype_all_nodes_agree() {
    // See raft_alter_after_delete_carries_tombstones (#410): no
    // ALTER in this binary may run under another test's armed fault.
    #[cfg(feature = "fault-inject")]
    let _g = raft_alter_test_lock();
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let engine = cluster.nodes[leader].eng();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
        .expect("create");
    for (h, v) in [(10, 1), (11, 2), (12, 3)] {
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 {h:02}:00:00', {v})"
            ))
            .expect("insert");
    }
    engine
        .execute("ALTER TABLE t ALTER COLUMN n SET DATA TYPE NUMERIC(39,2)")
        .expect("variable retype");
    let seq = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, seq, Duration::from_secs(20)).await;
        }
    }

    let want: Vec<Vec<Value>> = [1, 2, 3]
        .iter()
        .map(|n| {
            vec![Value::Numeric(
                esuyo_tsdb::Decimal::parse(&format!("{n}.00")).expect("decimal"),
            )]
        })
        .collect();
    for node in &cluster.nodes {
        match node.eng().execute("SELECT n FROM t ORDER BY ts") {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(rs.rows(), want, "node {} read different decimals", node.id)
            }
            other => panic!("node {}: variable column unreadable: {other:?}", node.id),
        }
    }

    let pair_bytes = |root: &Path| {
        let part = root.join("2026.12.11").join("t");
        let current = fs::read_to_string(part.join("CURRENT")).unwrap_or_default();
        let name = current.trim();
        let live = if name.starts_with("gen-") {
            part.join(name)
        } else {
            part
        };
        (
            fs::read(live.join("n")).expect("offsets"),
            fs::read(live.join("n~var")).expect("blob"),
        )
    };
    let baseline = pair_bytes(&cluster.nodes[0].root);
    for node in &cluster.nodes[1..] {
        assert_eq!(
            pair_bytes(&node.root),
            baseline,
            "node {} variable pair bytes diverged",
            node.id
        );
    }
    cluster.stop_all().await;
}

/// A failed `SEAL TABLE` (unclustered table) must be validated
/// before proposing: no Raft entry is appended for it, the leader
/// keeps accepting writes, and a cold restart re-elects and serves
/// the pre-error state (previously the invalid `SealPartition`
/// entry wedged apply on every restart).
#[tokio::test(flavor = "multi_thread")]
async fn raft_failed_seal_unclustered_neither_proposed_nor_bricks() {
    let mut cluster = Cluster::start(1, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    assert_eq!(leader, 0);
    let engine = cluster.nodes[0].eng();
    create_table(&engine); // trades(ts, n): no CLUSTER BY
    insert_batch(&engine, 0, 3).expect("insert");
    let applied_before = cluster.nodes[0].applied();

    let err = engine
        .execute("SEAL TABLE trades")
        .expect_err("sealing an unclustered table must fail");
    assert!(
        matches!(err, Error::Unsupported(ref m) if m.contains("CLUSTER BY")),
        "expected Unsupported CLUSTER BY, got {err:?}"
    );
    assert_eq!(
        cluster.nodes[0].applied(),
        applied_before,
        "failed seal must not append a Raft entry"
    );

    cluster.restart_cold(0).await;
    cluster.wait_leader(Duration::from_secs(15)).await;
    let engine = cluster.nodes[0].eng();
    assert_eq!(count(&engine), 3);
    insert_batch(&engine, 3, 2).expect("insert after restart");
    assert_eq!(count(&engine), 5);
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn election_write_path_byte_identical_and_follower_reject() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let mut leader = cluster.create_trades_on_leader().await;
    for batch in 0..6 {
        leader = cluster.insert_batch_on_leader(batch * 10, 10).await;
    }
    let leader_engine = cluster.nodes[leader].eng();
    let leader_applied = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, leader_applied, Duration::from_secs(20)).await;
        }
    }
    assert_byte_identical(&cluster).await;

    // Follower writes are rejected 25006 (Error::NotLeader) naming the
    // current leader (id and raft address).
    let (follower_idx, _) = cluster
        .nodes
        .iter()
        .enumerate()
        .find(|(i, _)| *i != leader)
        .expect("a follower");
    let follower_engine = cluster.nodes[follower_idx].eng();
    let err = insert_batch(&follower_engine, 10_000, 5).expect_err("follower write must fail");
    match &err {
        Error::NotLeader(msg) => {
            let leader_id = cluster.nodes[leader].id;
            let leader_addr = &cluster.peers[leader].1;
            assert!(
                msg.contains(&leader_id.to_string()) || msg.contains(leader_addr.as_str()),
                "NotLeader message {msg:?} must name the leader ({leader_id} at {leader_addr})"
            );
        }
        other => panic!("expected NotLeader (SQLSTATE 25006), got {other:?}"),
    }
    // No data reached the follower's state machine from the rejected write.
    assert_eq!(count(&leader_engine), 60);
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rejoin_catch_up_after_follower_restart() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("insert 1");

    let follower = (0..3).find(|&i| i != leader).expect("follower");
    cluster.kill(follower).await;
    for batch in 0..4 {
        cluster.insert_batch_on_leader(10 + batch * 10, 10).await;
    }
    cluster.restart_cold(follower).await;
    wait_count(&cluster.nodes[follower], 50, Duration::from_secs(25)).await;
    let leader_applied = cluster.nodes[leader].applied();
    wait_applied(
        &cluster.nodes[follower],
        leader_applied,
        Duration::from_secs(20),
    )
    .await;
    assert_prefix(&values(&cluster.nodes[follower].eng()), 50);
    cluster.stop_all().await;
}

async fn acked_survive_leader_kill_once(kill_after_batches: usize, inflight_kill: bool) {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let mut leader = cluster.create_trades_on_leader().await;

    let mut acked_rows: i64 = 0;
    for _ in 0..kill_after_batches {
        // Acked = committed+applied (helper settles OutcomeUnknown
        // against the leader count) — the invariant counted below.
        leader = cluster.insert_batch_on_leader(acked_rows, 5).await;
        acked_rows += 5;
    }
    let leader_engine = cluster.nodes[leader].eng();

    if inflight_kill {
        // Writer thread hammering the leader while we kill it: acked
        // batches must survive; the in-flight batch is all-or-nothing.
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel::<i64>();
        let writer_engine = Arc::clone(&leader_engine);
        let writer_stop = Arc::clone(&stop);
        let writer = std::thread::spawn(move || {
            let mut next = 0i64;
            loop {
                if writer_stop.load(Ordering::SeqCst) {
                    break;
                }
                match insert_batch(&writer_engine, next, 5) {
                    Ok(()) => {
                        next += 5;
                        if tx.send(next).is_err() {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(15));
                    }
                    Err(_) => break,
                }
            }
            next
        });
        // Let it ack several batches, then kill the leader mid-stream.
        tokio::time::sleep(Duration::from_millis(600)).await;
        cluster.kill(leader).await;
        let mut final_acked = acked_rows;
        while let Ok(v) = rx.try_recv() {
            final_acked = v;
        }
        let _ = writer.join();
        acked_rows = final_acked;
    } else {
        // One refused write against the about-to-be-killed leader
        // would never be acked; kill first, then prove the dead
        // leader rejects writes instead of acking them.
        cluster.kill(leader).await;
        let err = insert_batch(&leader_engine, acked_rows, 5);
        assert!(err.is_err(), "dead leader acked a write: {err:?}");
    }

    // Automatic election among the survivors.
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    let new_leader_engine = cluster.nodes[new_leader].eng();
    // All-or-nothing: whatever the in-flight batch did, the count on
    // the new leader is a whole number of batches, at least the acked
    // prefix, with no partial batch.
    let committed = count(&new_leader_engine);
    assert_eq!(committed % 5, 0, "partial batch visible: {committed}");
    assert!(
        committed >= acked_rows,
        "acked writes lost: committed {committed} < acked {acked_rows}"
    );
    assert_prefix(&values(&new_leader_engine), committed as usize);

    // Resume on the new leader from the linearizable count.
    let mut next = committed;
    for _ in 0..5 {
        insert_batch(&new_leader_engine, next, 5).expect("resume insert");
        next += 5;
    }

    // The old leader rejoins and converges byte-for-byte.
    cluster.restart_warm(leader).await;
    for (i, node) in cluster.nodes.iter().enumerate() {
        wait_count(node, next, Duration::from_secs(25)).await;
        assert_prefix(&values(&node.eng()), next as usize);
        let _ = i;
    }
    let leader_applied = cluster.nodes[new_leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(20)).await;
    }
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn acked_writes_survive_leader_kill_loop() {
    // >=8 seeded kill points: 0..7 batches acked before the kill,
    // plus a mid-stream in-flight kill.
    for kill_after in 0..7usize {
        acked_survive_leader_kill_once(kill_after, false).await;
    }
    acked_survive_leader_kill_once(0, true).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "soak variant: run with `cargo test --features server --test raft_cluster -- --ignored`"]
async fn acked_writes_survive_leader_kill_soak() {
    for kill_after in 0..20usize {
        acked_survive_leader_kill_once(kill_after % 9, kill_after % 3 == 2).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn minority_leader_partition_never_acks_and_heal_truncates() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed insert");

    // Partition the leader away from the quorum.
    cluster.partition(leader);
    // The majority side elects a new leader on its own.
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;

    // Writes to the isolated old leader must fail (never acked).
    let err = insert_batch(&leader_engine, 10_000, 5);
    assert!(err.is_err(), "partitioned leader acked a write: {err:?}");
    match &err.unwrap_err() {
        Error::OutcomeUnknown(_) | Error::NotLeader(_) => {}
        other => panic!("partitioned write error shape changed: {other:?}"),
    }

    // Majority-side writes proceed on the new leader.
    let new_leader_engine = cluster.nodes[new_leader].eng();
    insert_batch(&new_leader_engine, 10, 5).expect("majority insert");

    // Heal: the uncommitted tail on the old leader is truncated by
    // Raft rules; its batch (n=10000..) is absent everywhere and all
    // state machines converge byte-for-byte.
    cluster.heal_all();
    let expected_applied = cluster.nodes[new_leader].applied();
    for node in &cluster.nodes {
        wait_count(node, 15, Duration::from_secs(25)).await;
        wait_applied(node, expected_applied, Duration::from_secs(20)).await;
    }
    // Give the old leader a chance to receive the truncating entries,
    // then verify convergence + absence of the partitioned batch.
    tokio::time::sleep(Duration::from_millis(500)).await;
    for node in &cluster.nodes {
        let vals = values(&node.eng());
        assert_prefix(&vals, 15);
        assert!(
            !vals.iter().any(|v| *v >= 10_000),
            "uncommitted partitioned write became visible on node {}",
            node.id
        );
    }
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stale_read_safety_readindex_vs_none() {
    // ReadIndex: a partitioned ex-leader must not serve a stale count
    // while it still believes it is leader.
    {
        let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
        let leader = cluster.create_trades_on_leader().await;
        let leader_engine = cluster.nodes[leader].eng();
        insert_batch(&leader_engine, 0, 10).expect("seed");
        cluster.partition(leader);
        let new_leader = cluster
            .wait_leader_excluding(leader, Duration::from_secs(25))
            .await;
        insert_batch(&cluster.nodes[new_leader].eng(), 10, 5).expect("majority write");
        match leader_engine.execute("SELECT COUNT(*) FROM trades") {
            Err(Error::NotLeader(_)) => {}
            Ok(QueryResult::Rows(rs)) => {
                let n = match rs.rows().first().and_then(|r| r.first()) {
                    Some(Value::Long(n)) => *n,
                    other => panic!("unexpected {other:?}"),
                };
                // Served only if it has (correctly) stepped down, or
                // the count is the fresh one.
                assert!(
                    n == 15 || !cluster.nodes[leader].is_leader(),
                    "readindex leader served stale count {n} while still leader"
                );
            }
            other => panic!("unexpected read result {other:?}"),
        }
        cluster.stop_all().await;
    }
    // None: stale reads are explicitly allowed (documented semantics).
    {
        let mut cluster = Cluster::start(3, RaftReadMode::None, default_secret()).await;
        let leader = cluster.create_trades_on_leader().await;
        let leader_engine = cluster.nodes[leader].eng();
        insert_batch(&leader_engine, 0, 10).expect("seed");
        cluster.partition(leader);
        let new_leader = cluster
            .wait_leader_excluding(leader, Duration::from_secs(25))
            .await;
        insert_batch(&cluster.nodes[new_leader].eng(), 10, 5).expect("majority write");
        // 'none' mode: the partitioned ex-leader returns its stale
        // local count without any quorum confirmation.
        match leader_engine.execute("SELECT COUNT(*) FROM trades") {
            Ok(QueryResult::Rows(rs)) => {
                let n = match rs.rows().first().and_then(|r| r.first()) {
                    Some(Value::Long(n)) => *n,
                    other => panic!("unexpected {other:?}"),
                };
                assert_eq!(n, 10, "none mode should serve the stale local count");
            }
            Err(e) => panic!("none mode read must not be gated, got {e:?}"),
            Ok(other) => panic!("unexpected result {other:?}"),
        }
        cluster.stop_all().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshot_catch_up_after_purge() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed");

    let follower = (0..3).find(|&i| i != leader).expect("follower");
    cluster.kill(follower).await;

    // Advance the log well past the snapshot keep-window so the
    // leader purges entries the rejoined follower needs: catch-up
    // then has to come from a snapshot. Purge progress is judged by
    // the persisted purged LogId in the leader's raft meta file —
    // the WAL deletes at segment granularity, so wal.first_seq()
    // alone does not move while the active segment is retained.
    let mut next: i64 = 10;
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
    for round in 0..10 {
        for _ in 0..40 {
            insert_batch(&leader_engine, next, 1).expect("advance log");
            next += 1;
        }
        if let Some(rt) = &cluster.nodes[leader].runtime {
            let _ = rt.trigger_snapshot().await;
        }
        // Purge runs asynchronously after the snapshot; poll briefly.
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
    wait_count(&cluster.nodes[follower], next, Duration::from_secs(30)).await;
    wait_applied(
        &cluster.nodes[follower],
        cluster.nodes[leader].applied(),
        Duration::from_secs(20),
    )
    .await;
    assert_prefix(&values(&cluster.nodes[follower].eng()), next as usize);
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn hard_state_vote_persistence_across_restart() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed");

    let follower = (0..3).find(|&i| i != leader).expect("follower");
    let term_before = cluster.nodes[follower].st().term();
    let applied_before = cluster.nodes[follower].applied();

    // The vote must be durable in the sibling raft meta file before
    // any election response was acknowledged.
    let root = cluster.nodes[follower].root.clone();
    let meta_path = root.parent().expect("root parent").join(format!(
        "{}.raft_meta.json",
        root.file_name().expect("root name").to_string_lossy()
    ));
    assert!(
        meta_path.exists(),
        "raft meta file missing at {meta_path:?}"
    );
    let meta_text = std::fs::read_to_string(&meta_path).expect("meta text");
    assert!(
        meta_text.contains("vote"),
        "meta file has no vote: {meta_text}"
    );

    cluster.restart_cold(follower).await;
    // Term + applied progress survive the cold restart.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let node = &cluster.nodes[follower];
        if node.st().term() >= term_before && node.applied() >= applied_before {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "term/applied not recovered after cold restart (term={} want>={term_before}, applied={} want>={applied_before})",
            node.st().term(),
            node.applied()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // And the restarted node rejoins and catches up new writes.
    insert_batch(&leader_engine, 10, 5).expect("post-restart write");
    wait_count(&cluster.nodes[follower], 15, Duration::from_secs(25)).await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn apply_pause_commit_before_apply_not_visible() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let leader_engine = cluster.nodes[leader].eng();
    insert_batch(&leader_engine, 0, 10).expect("seed");
    let applied_before = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, applied_before, Duration::from_secs(20)).await;
    }

    // Pause apply on every state machine: the next entry can be
    // logged and committed cluster-wide, but must not become visible
    // anywhere until apply resumes.
    for node in &cluster.nodes {
        node.faults.set_apply_paused(true);
    }
    let (tx, rx) = std::sync::mpsc::channel::<std::result::Result<(), String>>();
    let writer_engine = Arc::clone(&leader_engine);
    std::thread::spawn(move || {
        let res = insert_batch(&writer_engine, 10, 5).map_err(|e| e.to_string());
        let _ = tx.send(res);
    });

    for _ in 0..6 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        for (i, node) in cluster.nodes.iter().enumerate() {
            // Leader SELECTs are not asserted here: linearizable reads
            // queue behind the in-flight paused write in the bridge
            // task, so a leader SELECT may legitimately time out while
            // paused. Followers serve local reads and must not see the
            // unapplied entry; every node's applied_seq must stay put.
            if i != leader {
                assert_eq!(
                    try_count(&node.eng()),
                    Some(10),
                    "unapplied (paused) entry visible on node {}",
                    node.id
                );
            }
            assert_eq!(node.applied(), applied_before);
        }
    }

    for node in &cluster.nodes {
        node.faults.set_apply_paused(false);
    }
    rx.recv_timeout(Duration::from_secs(15))
        .expect("writer thread result")
        .expect("paused write eventually acks");
    for node in &cluster.nodes {
        wait_count(node, 15, Duration::from_secs(20)).await;
    }
    cluster.stop_all().await;
}
