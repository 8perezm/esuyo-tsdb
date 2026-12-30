use super::*;

/// Days since 1970-01-01 for a civil date (Howard Hinnant's algorithm).
fn days_from_civil_raft(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn epoch_ns_at_10am(y: i64, mo: i64, d: i64) -> i64 {
    (days_from_civil_raft(y, mo, d) * 86_400 + 10 * 3_600) * 1_000_000_000
}

/// The server fast-INSERT path (prepared template via
/// `try_fast_insert`) spanning two dates in one execute must seal the
/// older day like every other append path.
#[tokio::test(flavor = "multi_thread")]
async fn raft_multidate_fast_insert_seals_older_day_then_delete() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    let params = vec![
        Value::Timestamp(epoch_ns_at_10am(2026, 12, 11)),
        Value::Text("S1".to_string()),
        Value::Long(1),
        Value::Timestamp(epoch_ns_at_10am(2026, 12, 12)),
        Value::Text("S2".to_string()),
        Value::Long(2),
    ];
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx].eng().execute_params(
                "INSERT INTO trades VALUES ($1, $2, $3), ($4, $5, $6)",
                &params,
            ) {
                Ok(_) => break,
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                Err(e) => panic!("fast insert: {e:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "fast insert never acked: {}",
            cluster_diag(&cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    wait_all_applied(&cluster).await;
    assert_partition_sealed_everywhere(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        1
    );
    assert_delete_converged(&cluster, 1).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

// --- Minimal raw pgwire helpers (extended protocol) for the pipelined
// executemany test below; mirrors tests/pg_protocol.rs.
fn rawpg_frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 5);
    out.push(kind);
    out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn rawpg_cstr(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

async fn rawpg_read_msg(stream: &mut tokio::net::TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    match tokio::time::timeout(Duration::from_secs(30), stream.read_exact(&mut header)).await {
        Ok(Ok(_)) => {}
        _ => return None,
    }
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    if !(4..=64 * 1024 * 1024).contains(&len) {
        return None;
    }
    let mut payload = vec![0u8; (len - 4) as usize];
    match tokio::time::timeout(Duration::from_secs(30), stream.read_exact(&mut payload)).await {
        Ok(Ok(_)) => Some((header[0], payload)),
        _ => None,
    }
}

async fn rawpg_read_until_ready(stream: &mut tokio::net::TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut msgs = Vec::new();
    loop {
        match rawpg_read_msg(stream).await {
            Some((kind, payload)) => {
                let done = kind == b'Z';
                msgs.push((kind, payload));
                if done {
                    return msgs;
                }
            }
            None => panic!("connection closed before ReadyForQuery; got {msgs:?}"),
        }
    }
}

/// The extended-protocol pipelined executemany batch
/// (`try_execute_insert_many` coalescing) spanning two dates must seal
/// the older day created by the same batch.
#[tokio::test(flavor = "multi_thread")]
async fn raft_multidate_executemany_batch_seals_older_day_then_delete() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    cluster.start_pg(leader).await;
    let pg_addr = cluster.nodes[leader].pg_addr.expect("pg addr");

    let mut stream = tokio::net::TcpStream::connect(pg_addr)
        .await
        .expect("raw connect leader pg");
    let mut startup = Vec::new();
    let mut body = Vec::new();
    body.extend_from_slice(&196_608i32.to_be_bytes());
    body.extend_from_slice(&rawpg_cstr("user"));
    body.extend_from_slice(&rawpg_cstr("esuyo"));
    body.extend_from_slice(&rawpg_cstr("database"));
    body.extend_from_slice(&rawpg_cstr("esuyo"));
    body.push(0);
    startup.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    startup.extend_from_slice(&body);
    stream.write_all(&startup).await.expect("write startup");
    let _ = rawpg_read_until_ready(&mut stream).await;

    // Parse INSERT INTO trades VALUES ($1,$2,$3) with text params.
    let sql = "INSERT INTO trades VALUES ($1, $2, $3)";
    let mut payload = rawpg_cstr("insx");
    payload.extend_from_slice(&rawpg_cstr(sql));
    payload.extend_from_slice(&3i16.to_be_bytes());
    for oid in [1114u32, 1043, 20] {
        payload.extend_from_slice(&oid.to_be_bytes());
    }
    let mut wire = rawpg_frame(b'P', &payload);
    wire.extend_from_slice(&rawpg_frame(b'S', &[]));
    stream.write_all(&wire).await.expect("parse");
    let _ = rawpg_read_until_ready(&mut stream).await;

    let bind_execute = |ts: &str, sym: &str, n: &str| -> Vec<u8> {
        let params: Vec<Option<Vec<u8>>> = vec![
            Some(ts.as_bytes().to_vec()),
            Some(sym.as_bytes().to_vec()),
            Some(n.as_bytes().to_vec()),
        ];
        let mut p = rawpg_cstr("");
        p.extend_from_slice(&rawpg_cstr("insx"));
        p.extend_from_slice(&1i16.to_be_bytes());
        p.extend_from_slice(&0i16.to_be_bytes());
        p.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for param in &params {
            match param {
                None => p.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    p.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    p.extend_from_slice(bytes);
                }
            }
        }
        p.extend_from_slice(&0i16.to_be_bytes());
        let mut w = rawpg_frame(b'B', &p);
        let mut e = rawpg_cstr("");
        e.extend_from_slice(&0i32.to_be_bytes());
        w.extend_from_slice(&rawpg_frame(b'E', &e));
        w
    };

    // One pipelined batch (single Sync) spanning both dates: the
    // server coalesces it into ONE append_partitioned call.
    let mut wire = Vec::new();
    wire.extend_from_slice(&bind_execute("2026-12-11 10:00:00", "S1", "1"));
    wire.extend_from_slice(&bind_execute("2026-12-11 10:00:01", "S2", "2"));
    wire.extend_from_slice(&bind_execute("2026-12-12 10:00:00", "S1", "3"));
    wire.extend_from_slice(&bind_execute("2026-12-12 10:00:01", "S2", "4"));
    wire.extend_from_slice(&rawpg_frame(b'S', &[]));
    stream.write_all(&wire).await.expect("pipeline");
    let msgs = rawpg_read_until_ready(&mut stream).await;
    let errors = msgs.iter().filter(|(k, _)| *k == b'E').count();
    let completes = msgs.iter().filter(|(k, _)| *k == b'C').count();
    assert_eq!(errors, 0, "executemany errors: {msgs:?}");
    assert_eq!(completes, 4, "expected 4 CommandCompletes: {msgs:?}");
    drop(stream);

    wait_all_applied(&cluster).await;
    assert_partition_sealed_everywhere(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        2
    );
    assert_delete_converged(&cluster, 2).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// A replicated COPY whose rows span two NEW dates must seal the older
/// day once the transaction commits (the COPY itself created it).
#[tokio::test(flavor = "multi_thread")]
async fn raft_multidate_copy_seals_older_day_then_delete() {
    use futures::SinkExt;
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");

    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    let payload = "2026-12-11 10:00:00\tS1\t1\n\
                   2026-12-11 10:00:01\tS2\t2\n\
                   2026-12-12 10:00:00\tS1\t3\n\
                   2026-12-12 10:00:01\tS2\t4\n";
    sink.as_mut()
        .send(bytes::Bytes::from(payload))
        .await
        .expect("send copy rows");
    assert_eq!(sink.as_mut().finish().await.expect("copy finish"), 4);
    drop(client);

    wait_all_applied(&cluster).await;
    assert_partition_sealed_everywhere(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S2'").await,
        2
    );
    assert_delete_converged(&cluster, 2).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// A replicated COPY that rolls the date against a pre-existing older
/// partition seals the older day (land-time preflight, before the
/// transaction begins) exactly like an INSERT would.
#[tokio::test(flavor = "multi_thread")]
async fn raft_copy_date_roll_seals_older_day_then_delete() {
    use futures::SinkExt;
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    // Day 1 exists via INSERT (unsealed: no roll yet).
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 4).await;
    wait_all_applied(&cluster).await;

    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    let payload = "2026-12-12 10:00:00\tS1\t100\n2026-12-12 10:00:01\tS2\t101\n";
    sink.as_mut()
        .send(bytes::Bytes::from(payload))
        .await
        .expect("send copy rows");
    assert_eq!(sink.as_mut().finish().await.expect("copy finish"), 2);
    drop(client);

    wait_all_applied(&cluster).await;
    assert_partition_sealed_everywhere(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    // 'S1' rows: two from the day-1 INSERT (`insert_clustered_sql`
    // cycles symbols S0/S1), one from the day-2 COPY.
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        3
    );
    assert_delete_converged(&cluster, 3).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Core O1 proof (design §8.4.3): the leader logs the date-roll seal,
/// every node applies it at the same log position, so the two nodes'
/// layout descriptors AND physical row order are identical. DELETE on
/// that clustered table then converges, as do SEAL and DELETE again.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_layouts_identical_then_seal_then_delete() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    // D1 body is sealed by the first append to D2 (a logged event).
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    insert_clustered_on_leader(&cluster, "2026-12-12", 100, 8).await;
    wait_all_applied(&cluster).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-12");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        8
    );
    assert_delete_converged(&cluster, 8).await;
    assert_byte_identical(&cluster).await;

    sql_on_leader(&cluster, "SEAL TABLE trades").await;
    wait_all_applied(&cluster).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-12");
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n >= 0").await,
        8
    );
    assert_delete_converged(&cluster, 0).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Restart of every node at the points around a date-roll seal: after
/// the older write (before the seal is triggered) and immediately
/// after the newer write (which triggers + logs the seal). The seal is
/// a log record, so a restart between a write and the seal it triggers
/// cannot lose it; layouts stay identical and the DELETE converges.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_survives_restart_around_seal() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    wait_all_applied(&cluster).await;

    // Before the trigger: cold-restart each node in turn.
    for idx in 0..3 {
        cluster.nodes[idx].st().persist_state().expect("persist");
        cluster.restart_cold(idx).await;
        cluster.wait_leader(Duration::from_secs(25)).await;
        wait_all_applied(&cluster).await;
        assert_delete_converged(&cluster, 8).await;
    }
    // This append triggers and logs the seal of D1.
    insert_clustered_on_leader(&cluster, "2026-12-12", 100, 8).await;
    // Immediately after the trigger: kill a follower that may not have
    // applied the seal yet; replay from its WAL must re-derive it.
    cluster.nodes[1].st().persist_state().expect("persist");
    cluster.restart_cold(1).await;
    cluster.wait_leader(Duration::from_secs(25)).await;
    wait_all_applied(&cluster).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        8
    );
    assert_delete_converged(&cluster, 8).await;
    assert_byte_identical(&cluster).await;
    // Restart every node after the DELETE: tombstones are durable.
    for idx in 0..3 {
        cluster.nodes[idx].st().persist_state().expect("persist");
        cluster.restart_cold(idx).await;
        cluster.wait_leader(Duration::from_secs(25)).await;
        wait_all_applied(&cluster).await;
        assert_delete_converged(&cluster, 8).await;
    }
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// A follower that was offline while the seal was logged and the
/// DELETE committed catches up and ends with the exact same layout and
/// row set (no resync needed).
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_offline_node_catches_up() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    insert_clustered_on_leader(&cluster, "2026-12-12", 100, 8).await;
    let offline = (0..3).find(|&i| i != leader).expect("a follower");
    cluster.kill(offline).await;

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        8
    );
    cluster.restart_cold(offline).await;
    cluster.wait_leader(Duration::from_secs(25)).await;
    wait_all_applied(&cluster).await;
    assert_delete_converged(&cluster, 8).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// After a leader change the new leader must resume sealing (an older
/// partition must not stay unsorted for ever): the term change resets
/// its date-roll view, so the next insert logs a seal. The committed
/// DELETE is visible on the deposed leader when it rejoins.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_survives_leader_change_and_reseals() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    insert_clustered_on_leader(&cluster, "2026-12-12", 100, 8).await;
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        8
    );
    assert_delete_converged(&cluster, 8).await;

    cluster.kill(leader).await;
    cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    cluster.restart_warm(leader).await;
    cluster.wait_leader(Duration::from_secs(25)).await;
    wait_all_applied(&cluster).await;
    // New leader, new term: D2 was never sealed, the next date roll
    // must seal it and every node must land on the same layout.
    insert_clustered_on_leader(&cluster, "2026-12-13", 200, 4).await;
    wait_all_applied(&cluster).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-12");
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        2
    );
    assert_delete_converged(&cluster, 10).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Late rows arriving in an older day (after that day was sealed) carry
/// new symbol-dictionary entries. They append to the live tail and all
/// nodes apply them in log order, so symbol ids, row order and the
/// layout descriptor stay identical; DELETE by symbol converges.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_late_rows_and_symbol_dictionary() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    sql_on_leader(
        &cluster,
        &insert_clustered_syms_sql("2026-12-11", &[("A", 0), ("B", 1), ("A", 2), ("B", 3)]),
    )
    .await;
    sql_on_leader(
        &cluster,
        &insert_clustered_syms_sql(
            "2026-12-12",
            &[("A", 100), ("B", 101), ("A", 102), ("B", 103)],
        ),
    )
    .await; // seals D1
            // Late rows into the sealed older day, with NEW symbols C and D.
    sql_on_leader(
        &cluster,
        &insert_clustered_syms_sql("2026-12-11", &[("C", 50), ("D", 51)]),
    )
    .await;
    wait_all_applied(&cluster).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'B'").await,
        4
    );
    assert_delete_converged(&cluster, 6).await;
    sql_on_leader(&cluster, "SEAL TABLE trades").await;
    wait_all_applied(&cluster).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'C'").await,
        1
    );
    assert_delete_converged(&cluster, 5).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// #494 regression: park one follower's D11 seal build at bg_seal
/// pause point 2 (after build, before publish), land the late D11
/// rows on every node while it is parked, then release. The parked
/// follower merges the late rows as tail at publish and its
/// flip-time `.checksums` sidecar certifies body+tail (6 rows); a
/// node that published before the late rows certifies the 4-row
/// body prefix at flip and its sidecar stays a prefix record as
/// the appends extend the identical column files. Column bytes and
/// rows converge everywhere; each node's sidecar prefix-verifies
/// its own columns. The layout/byte-identity oracles must therefore
/// not demand byte-equal `.checksums` certification caches (the
/// #397 `.manifest` precedent) — on the pre-#494 oracle this test
/// failed deterministically at the stage-1 layout check with
/// node 2's `gen-000001/.checksums` differing (4-row vs 6-row
/// lengths, identical columns).
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_late_rows_follower_seal_parked() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    let follower = (0..3).find(|&i| i != leader).expect("a follower");
    let part_root = cluster.nodes[follower]
        .root
        .join("2026.12.11")
        .join("trades");
    esuyo_tsdb::bg_seal::set_pause_for_root(2, Some(&part_root));
    sql_on_leader(
        &cluster,
        &insert_clustered_syms_sql("2026-12-11", &[("A", 0), ("B", 1), ("A", 2), ("B", 3)]),
    )
    .await;
    sql_on_leader(
        &cluster,
        &insert_clustered_syms_sql(
            "2026-12-12",
            &[("A", 100), ("B", 101), ("A", 102), ("B", 103)],
        ),
    )
    .await; // seals D11 on every node (bg)
    let parked =
        tokio::task::spawn_blocking(|| esuyo_tsdb::bg_seal::wait_pause(2, Duration::from_secs(20)))
            .await
            .expect("wait_pause task");
    assert!(parked, "follower seal build must reach pause point 2");
    // Late rows into the sealed older day while the follower seal is parked.
    sql_on_leader(
        &cluster,
        &insert_clustered_syms_sql("2026-12-11", &[("C", 50), ("D", 51)]),
    )
    .await;
    // Did the follower apply the late rows while parked?
    let leader_applied = cluster.nodes[leader].applied();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut follower_applied_while_parked = false;
    while std::time::Instant::now() < deadline {
        if cluster.nodes[follower].applied() >= leader_applied {
            follower_applied_while_parked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        follower_applied_while_parked,
        "follower must apply the late rows while its seal build is parked \
         (follower_applied={} leader_applied={leader_applied})",
        cluster.nodes[follower].applied()
    );
    esuyo_tsdb::bg_seal::release_pause();
    wait_all_applied(&cluster).await;
    // Stage 1 (right after the late rows, before DELETE B): layouts
    // and rows converge on every node, and each node's flip-time
    // sidecar — whenever its publish landed relative to the late
    // appends — prefix-verifies its own identical columns.
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    // #494 round 2: the sidecar bytes may differ by publish timing,
    // but certification coverage must converge (present on all nodes,
    // every column covered on all, recorded lengths at least the
    // sealed body) — a short, missing-entry or removed follower
    // sidecar must fail here, not pass on prefix validity alone.
    super::harness::assert_sidecar_coverage(&cluster);
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'B'").await,
        4
    );
    assert_delete_converged(&cluster, 6).await;
    sql_on_leader(&cluster, "SEAL TABLE trades").await;
    wait_all_applied(&cluster).await;
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'C'").await,
        1
    );
    assert_delete_converged(&cluster, 5).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// An in-flight DELETE holds its partitions (§12): a concurrent date
/// roll must not seal that partition under the scan. The layout stays
/// unchanged, the DELETE commits the snapshot rows on every node, and
/// a following SEAL + DELETE still converge.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_in_flight_delete_holds_partition() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    insert_clustered_on_leader(&cluster, "2026-12-12", 100, 8).await;
    let leader = cluster.leader_idx().expect("a leader");
    let leader_engine = Arc::clone(&cluster.nodes[leader].eng());

    arm_delete_pause_for("trades");
    let eng = Arc::clone(&leader_engine);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = eng
            .execute("DELETE FROM trades WHERE sym = 'S1'")
            .map_err(|e| e.to_string());
        let _ = tx.send(res);
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE never reached pause"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Date roll while the DELETE holds D2: the seal is skipped, not
    // forced under the scan.
    insert_clustered_on_leader(&cluster, "2026-12-13", 200, 4).await;
    release_delete_pause();
    match rx
        .recv_timeout(Duration::from_secs(30))
        .expect("delete thread result")
        .expect("DELETE after concurrent insert")
    {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            assert_eq!(rows_affected, 8, "only snapshot rows counted");
        }
        other => panic!("unexpected DELETE result {other:?}"),
    }
    wait_all_applied(&cluster).await;
    assert_delete_converged(&cluster, 12).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-12");
    assert_byte_identical(&cluster).await;
    sql_on_leader(&cluster, "SEAL TABLE trades").await;
    wait_all_applied(&cluster).await;
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        2
    );
    assert_delete_converged(&cluster, 10).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Purged Raft log index (0 when no snapshot has purged yet), read
/// from the leader's persisted raft metadata. Mirrors the proven
/// `snapshot_catch_up_after_purge` helper.
fn raft_purged_index(root: &Path) -> u64 {
    let meta = root.parent().expect("parent").join(format!(
        "{}.raft_meta.json",
        root.file_name().expect("name").to_string_lossy()
    ));
    let Ok(text) = std::fs::read_to_string(meta) else {
        return 0;
    };
    let Some(at) = text.find("\"purged\":{") else {
        return 0;
    };
    let tail = &text[at..];
    let Some(iat) = tail.find("\"index\":") else {
        return 0;
    };
    tail[iat + 8..]
        .chars()
        .skip_while(|c| *c == ' ')
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>()
        .parse()
        .unwrap_or(0)
}

/// A follower bootstrapped from a leader snapshot (its log was purged
/// while it was down) still converges: the installed tree carries the
/// leader's exact sealed layout and published tombstones.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_snapshot_bootstrapped_follower() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    insert_clustered_on_leader(&cluster, "2026-12-12", 100, 8).await;
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'S1'").await,
        8
    );
    assert_delete_converged(&cluster, 8).await;

    let follower = (0..3).find(|&i| i != leader).expect("a follower");
    cluster.kill(follower).await;
    let leader_root = cluster.nodes[leader].root.clone();
    let leader_engine = cluster.nodes[leader].eng();
    let mut next: i64 = 1000;
    for round in 0..12 {
        for _ in 0..40 {
            let sql = format!(
                "INSERT INTO trades VALUES ('2026-12-12 11:{:02}:{:02}', 'Z', {})",
                (next / 60) % 60,
                next % 60,
                next
            );
            leader_engine.execute(&sql).expect("advance log");
            next += 1;
        }
        if let Some(rt) = &cluster.nodes[leader].runtime {
            let _ = rt.trigger_snapshot().await;
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            if raft_purged_index(&leader_root) > 40 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if raft_purged_index(&leader_root) > 40 {
            break;
        }
        assert!(round < 11, "leader never purged the log");
    }
    assert!(
        raft_purged_index(&leader_root) > 40,
        "expected a purged snapshot on the leader"
    );
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'Z'").await,
        (next - 1000) as u64
    );
    cluster.restart_warm(follower).await;
    wait_count(&cluster.nodes[follower], 8, Duration::from_secs(30)).await;
    wait_all_applied(&cluster).await;
    assert_delete_converged(&cluster, 8).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    // SEAL + DELETE again on a snapshot-bootstrapped layout.
    sql_on_leader(&cluster, "SEAL TABLE trades").await;
    wait_all_applied(&cluster).await;
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n >= 0").await,
        8
    );
    assert_delete_converged(&cluster, 0).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// A clustered-table COPY committed while a DELETE scan is paused lands
/// beyond the snapshot and survives on every node; the DELETE commits
/// the pre-COPY rows against an identical layout everywhere.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_clustered_copy_racing_scan_survives() {
    use futures::SinkExt;
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 8).await;
    let leader_eng = Arc::clone(&cluster.nodes[leader].eng());
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");

    arm_delete_pause_for("trades");
    let eng = Arc::clone(&leader_eng);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = eng
            .execute("DELETE FROM trades WHERE n >= 5")
            .map_err(|e| e.to_string());
        let _ = tx.send(res);
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE never reached pause"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    let payload = "2026-12-11 10:01:40\tS0\t100\n2026-12-11 10:01:41\tS1\t101\n";
    sink.as_mut()
        .send(bytes::Bytes::from(payload))
        .await
        .expect("send copy rows");
    assert_eq!(sink.as_mut().finish().await.expect("copy finish"), 2);
    release_delete_pause();
    match rx
        .recv_timeout(Duration::from_secs(30))
        .expect("delete thread result")
        .expect("DELETE after concurrent COPY")
    {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            // n = 5, 6, 7 of the eight pre-COPY rows.
            assert_eq!(rows_affected, 3);
        }
        other => panic!("unexpected DELETE result {other:?}"),
    }
    wait_all_applied(&cluster).await;
    // 8 - 3 = 5 pre-COPY survivors + 2 COPY rows = 7 rows, same on all.
    assert_delete_converged(&cluster, 7).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Rows inserted while a DELETE scan is paused sit beyond its
/// statement snapshot and must survive; the DELETE commits only the
/// rows it scanned, identically on all nodes.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_concurrent_insert_after_snapshot_survives() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    cluster.insert_batch_on_leader(0, 10).await;
    let leader_engine = Arc::clone(&cluster.nodes[leader].eng());

    arm_delete_pause_for("trades");
    let eng = Arc::clone(&leader_engine);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = eng
            .execute("DELETE FROM trades WHERE n >= 5")
            .map_err(|e| e.to_string());
        let _ = tx.send(res);
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE never reached pause"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Landed after the DELETE's snapshot: must survive even though it
    // matches the predicate.
    insert_batch(&leader_engine, 100, 3).expect("concurrent insert");
    release_delete_pause();

    match rx
        .recv_timeout(Duration::from_secs(30))
        .expect("delete thread result")
        .expect("DELETE after concurrent insert")
    {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            assert_eq!(rows_affected, 5, "only snapshot rows counted");
        }
        other => panic!("unexpected DELETE result {other:?}"),
    }
    let leader_applied = cluster.nodes[cluster.leader_idx().unwrap()].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(25)).await;
        assert_eq!(values(&node.eng()), vec![0, 1, 2, 3, 4, 100, 101, 102]);
    }
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// An ALTER bumping the schema version while the DELETE scan is paused
/// must abort the DELETE (retryable 40001) and delete nothing on any
/// node — the committed ALTER is applied identically everywhere.
#[cfg(feature = "fault-inject")]
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_alter_racing_scan_aborts_without_rows_deleted() {
    let _lock = raft_delete_lock().await;
    // Its ALTER must not consume a fault another ALTER test armed.
    let _alter = raft_alter_test_lock();
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    cluster.insert_batch_on_leader(0, 10).await;
    let before = values(&cluster.nodes[leader].eng());

    arm_delete_pause_for("trades");
    let eng = Arc::clone(&cluster.nodes[leader].eng());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = eng
            .execute("DELETE FROM trades WHERE n >= 5")
            .map(|_| ())
            .map_err(|e| e.to_string());
        let _ = tx.send(res);
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE never reached pause"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Schema version changes under the same Raft write gate the DELETE
    // commit recheck uses, so the staged delete must be rejected.
    cluster.nodes[leader]
        .eng()
        .execute("ALTER TABLE trades ADD COLUMN px DOUBLE DEFAULT 1.5")
        .expect("ALTER during delete scan");
    release_delete_pause();
    let err = rx
        .recv_timeout(Duration::from_secs(30))
        .expect("delete thread result")
        .expect_err("DELETE must abort when ALTER raced its scan");
    eprintln!("[raft delete concurrency] ALTER-racing DELETE error: {err}");

    let leader_applied = cluster.nodes[cluster.leader_idx().unwrap()].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(25)).await;
        assert_eq!(values(&node.eng()), before, "node {} lost rows", node.id);
    }
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// COPY rows committed while a DELETE scan is paused land beyond the
/// statement snapshot and must survive; the DELETE commits only the
/// rows it scanned, identically on all nodes.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_copy_racing_scan_survives() {
    use futures::SinkExt;
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    cluster.insert_batch_on_leader(0, 10).await;
    let leader_eng = Arc::clone(&cluster.nodes[leader].eng());
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");

    arm_delete_pause_for("trades");
    let eng = Arc::clone(&leader_eng);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = eng
            .execute("DELETE FROM trades WHERE n >= 5")
            .map_err(|e| e.to_string());
        let _ = tx.send(res);
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !delete_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE never reached pause"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // COPY commits after the DELETE's snapshot: these rows match the
    // predicate but must survive.
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in sink");
    tokio::pin!(sink);
    let payload = "2026-12-11 10:01:40\t100\n2026-12-11 10:01:41\t101\n2026-12-11 10:01:42\t102\n";
    sink.as_mut()
        .send(bytes::Bytes::from(payload))
        .await
        .expect("send copy rows");
    let copied = sink.as_mut().finish().await.expect("copy finish");
    assert_eq!(copied, 3, "COPY rows landed");
    release_delete_pause();

    match rx
        .recv_timeout(Duration::from_secs(30))
        .expect("delete thread result")
        .expect("DELETE after concurrent COPY")
    {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            assert_eq!(rows_affected, 5, "only snapshot rows counted");
        }
        other => panic!("unexpected DELETE result {other:?}"),
    }
    let leader_applied = cluster.nodes[cluster.leader_idx().unwrap()].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(25)).await;
        assert_eq!(values(&node.eng()), vec![0, 1, 2, 3, 4, 100, 101, 102]);
    }
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// Review issue 1: serial columns are refused with 0A000 on a real Raft
/// cluster, both at CREATE/CREATE OR REPLACE/ALTER and after a leader
/// change — so there is no serial state for a new leader to reissue.
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn raft_refuses_serial_ddl_before_and_after_leader_change() {
    // See raft_alter_after_delete_carries_tombstones (#410): this
    // test issues an ALTER, so it takes the same serialization.
    #[cfg(feature = "fault-inject")]
    let _g = raft_alter_test_lock();
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, None).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let engine = cluster.nodes[leader].eng();

    // Plain DDL/ingest still works (the refusal is serial-specific).
    engine
        .execute("CREATE TABLE p (ts TIMESTAMP, px DOUBLE)")
        .expect("plain create");
    engine
        .execute("INSERT INTO p VALUES ('2026-12-11 10:00:00', 1.0)")
        .expect("plain insert");

    for sql in [
        "CREATE TABLE s (ts TIMESTAMP, id SERIAL)",
        "CREATE OR REPLACE TABLE p (ts TIMESTAMP, id SERIAL, px DOUBLE)",
        "ALTER TABLE p ADD COLUMN id SERIAL",
    ] {
        let err = engine.execute(sql).expect_err("serial DDL must be refused");
        assert!(
            matches!(err, Error::Unsupported(_)),
            "expected 0A000 for {sql:?}, got {err:?}"
        );
    }

    // Leader change: the new leader refuses serial too.
    cluster.kill(leader).await;
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    let engine2 = cluster.nodes[new_leader].eng();
    let err = engine2
        .execute("CREATE TABLE s2 (ts TIMESTAMP, id SERIAL)")
        .expect_err("serial DDL must be refused by the new leader");
    assert!(
        matches!(err, Error::Unsupported(_)),
        "expected 0A000 after leader change, got {err:?}"
    );
}

/// Concurrent pipelined INSERTs racing a date roll over a tombstoned,
/// unsealed clustered partition (group commit × logged sealing in
/// Raft mode): the first newer-date insert logs the older partition's
/// seal under the pipeline barrier while older-date inserts reserve
/// positions on both sides of the vacuum. Every statement succeeds
/// exactly once, every node converges byte-identical (sealed layout
/// included), and a leader restart keeps the exact count.
#[tokio::test(flavor = "multi_thread")]
async fn raft_concurrent_date_rollover_tombstone_byte_identical() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    insert_clustered_on_leader(&cluster, "2026-12-11", 0, 3).await;
    wait_all_applied(&cluster).await;
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n = 1").await,
        1,
        "tombstone in the still-unsealed older partition"
    );

    let leader = cluster.leader_idx().expect("a leader");
    let engine = cluster.nodes[leader].eng();
    let mut handles = Vec::new();
    for id in 0..4 {
        let engine = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            for i in 0..10 {
                let older_n = 1000 + id * 100 + i;
                engine
                    .execute(&format!(
                        "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:{:02}', 'S{}', {older_n})",
                        (older_n / 60) % 60,
                        older_n % 60,
                        older_n % 3
                    ))
                    .expect("older-date racing insert must succeed");
                let newer_n = 2000 + id * 100 + i;
                engine
                    .execute(&format!(
                        "INSERT INTO trades VALUES ('2026-12-12 10:{:02}:{:02}', 'S{}', {newer_n})",
                        (newer_n / 60) % 60,
                        newer_n % 60,
                        newer_n % 3
                    ))
                    .expect("newer-date racing insert (date roll) must succeed");
            }
        }));
    }
    for h in handles {
        h.join().expect("worker panicked");
    }
    wait_all_applied(&cluster).await;

    let mut want: Vec<i64> = vec![0, 2];
    for id in 0..4 {
        for i in 0..10 {
            want.push(1000 + id * 100 + i);
            want.push(2000 + id * 100 + i);
        }
    }
    want.sort_unstable();
    for node in &cluster.nodes {
        assert_eq!(count(&node.eng()), 82, "node {} count", node.id);
        assert_eq!(values(&node.eng()), want, "node {} row set", node.id);
    }
    assert_partition_sealed_everywhere(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-12");
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);

    // Leader restart: replay must not resurrect the vacuumed tombstone
    // or re-apply pre-seal appends into the compacted tree.
    cluster.nodes[leader]
        .st()
        .persist_state()
        .expect("persist state");
    cluster.restart_cold(leader).await;
    cluster.wait_leader(Duration::from_secs(25)).await;
    wait_all_applied(&cluster).await;
    assert_eq!(
        count(&cluster.nodes[leader].eng()),
        82,
        "restart keeps exact count"
    );
    assert_eq!(values(&cluster.nodes[leader].eng()), want);
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

/// Variable numeric through Raft: the `(offsets, ~var blob)` pair must
/// replicate to every follower with byte-identical files and decode to
/// the exact values (wide digits, NULL), including after a cold leader
/// restart that replays the WAL.
#[tokio::test(flavor = "multi_thread")]
async fn raft_var_pair_byte_identical() {
    const WIDE: &str = "1234567890123456789012345678901234567890.01";
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let eng = cluster.nodes[leader].eng();
    eng.execute("CREATE TABLE v (ts TIMESTAMP, v NUMERIC, note LONG)")
        .expect("create var table");
    for (i, val) in [
        "1.5",
        "NULL",
        WIDE,
        "-0.125",
        "9999999999999999999999999999999999999999.99",
    ]
    .into_iter()
    .enumerate()
    {
        let lit = if val == "NULL" {
            "NULL".to_string()
        } else {
            format!("'{val}'")
        };
        eng.execute(&format!(
            "INSERT INTO v VALUES ('2026-12-11 10:{i:02}:00', {lit}, {i})"
        ))
        .expect("insert var");
    }
    let applied = cluster.nodes[leader].applied();
    for (i, node) in cluster.nodes.iter().enumerate() {
        if i != leader {
            wait_applied(node, applied, Duration::from_secs(20)).await;
        }
    }

    let expected = vec![
        vec![Some("1.5".into())],
        vec![None],
        vec![Some(WIDE.into())],
        vec![Some("-0.125".into())],
        vec![Some("9999999999999999999999999999999999999999.99".into())],
    ];
    for node in &cluster.nodes {
        let e = node.eng();
        let rows = match e.execute("SELECT v FROM v ORDER BY note").expect("select") {
            QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(rows, expected, "node {} var values differ", node.id);
    }
    assert_byte_identical(&cluster).await;

    cluster.restart_cold(leader).await;
    let new_leader = cluster.wait_leader(Duration::from_secs(15)).await;
    let e = cluster.nodes[new_leader].eng();
    let rows = match e
        .execute("SELECT v FROM v ORDER BY note")
        .expect("select after restart")
    {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(rows, expected, "cold restart changed var values");
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

/// #520 choreography (blocking; run via spawn_blocking): `stmt_sql`
/// on the leader parks in its commit-phase layout-settle gather
/// (snapshot = no seal job); a real SEAL then proposes its
/// SealPartition record and parks its leader bg publish at point 3.
/// Releasing the gather lets the statement reach its commit recheck
/// while the seal publish is still in flight (live layout still the
/// old epoch). Returns (stmt result, seal result,
/// commit-logged-while-parked, gather1, gather2, parked). All hooks
/// are released before returning.
#[cfg(feature = "fault-inject")]
fn raft_seal_race_520(
    eng: Arc<Engine>,
    state: Arc<ReplState>,
    root: PathBuf,
    part: PathBuf,
    stmt_sql: &str,
) -> (String, String, bool, bool, bool, bool) {
    let wal_last = |s: &Arc<ReplState>| -> u64 { s.wal().map(|w| w.last_seq()).unwrap_or(0) };
    let describe = |r: Result<QueryResult, Error>| -> String {
        match r {
            Ok(QueryResult::Command { rows_affected, .. }) => format!("ok:{rows_affected}"),
            Ok(_) => "ok:other".to_string(),
            Err(e) => format!("err:{e}"),
        }
    };
    esuyo_tsdb::bg_seal::set_gather_park_for_root(Some(&root));
    esuyo_tsdb::bg_seal::set_pause_for_root(3, Some(&part));
    let (stmt_tx, stmt_rx) = std::sync::mpsc::channel::<String>();
    let e1 = Arc::clone(&eng);
    let sql = stmt_sql.to_string();
    let stmt_thread = std::thread::spawn(move || {
        let _ = stmt_tx.send(describe(e1.execute(&sql)));
    });
    let gathered1 = esuyo_tsdb::bg_seal::wait_gather_count(1, Duration::from_secs(30));
    esuyo_tsdb::bg_seal::release_gather_park();
    let gathered2 = esuyo_tsdb::bg_seal::wait_gather_count(2, Duration::from_secs(30));
    let tip_before_seal = wal_last(&state);
    let (seal_tx, seal_rx) = std::sync::mpsc::channel::<String>();
    let e2 = Arc::clone(&eng);
    let seal_thread = std::thread::spawn(move || {
        let _ = seal_tx.send(describe(
            e2.execute("SEAL TABLE trades FOR DATE '2026-12-11'"),
        ));
    });
    let parked = esuyo_tsdb::bg_seal::wait_pause(3, Duration::from_secs(30));
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while wal_last(&state) <= tip_before_seal && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let seal_seq = wal_last(&state);
    esuyo_tsdb::bg_seal::set_gather_park_for_root(None);
    esuyo_tsdb::bg_seal::release_gather_park();
    // Release repeatedly during the poll (the #366 pattern): an
    // extra settle gather consumed before the commit-phase settle
    // would otherwise mask the race behind a later gather ticket.
    let mut logged_while_parked = false;
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline {
        if wal_last(&state) > seal_seq {
            logged_while_parked = true;
            break;
        }
        esuyo_tsdb::bg_seal::release_gather_park();
        std::thread::sleep(Duration::from_millis(25));
    }
    esuyo_tsdb::bg_seal::release_pause();
    let stmt_res = stmt_rx
        .recv_timeout(Duration::from_secs(90))
        .unwrap_or_else(|_| "timeout".to_string());
    let seal_res = seal_rx
        .recv_timeout(Duration::from_secs(60))
        .unwrap_or_else(|_| "timeout".to_string());
    let _ = stmt_thread.join();
    let _ = seal_thread.join();
    (
        stmt_res,
        seal_res,
        logged_while_parked,
        gathered1,
        gathered2,
        parked,
    )
}

/// #520 seed: D11 sealed by rollover (epoch1) + post-seal tail, D12
/// present. B rows on D11: 4 seeded + 2 tail = 6; total 13 rows.
#[cfg(feature = "fault-inject")]
async fn raft_seal_race_seed_520(cluster: &Cluster) -> usize {
    let leader = create_clustered_trades_on_leader(cluster).await;
    sql_on_leader(
        cluster,
        &insert_clustered_syms_sql(
            "2026-12-11",
            &[
                ("B", 0),
                ("A", 1),
                ("B", 2),
                ("A", 3),
                ("B", 4),
                ("A", 5),
                ("B", 6),
                ("A", 7),
            ],
        ),
    )
    .await;
    sql_on_leader(
        cluster,
        &insert_clustered_syms_sql("2026-12-12", &[("A", 100)]),
    )
    .await; // rollover seals D11
    wait_all_applied(cluster).await;
    sql_on_leader(
        cluster,
        &insert_clustered_syms_sql("2026-12-11", &[("B", 20), ("A", 21), ("B", 22), ("A", 23)]),
    )
    .await; // post-seal tail
    wait_all_applied(cluster).await;
    leader
}

#[cfg(feature = "fault-inject")]
fn raft_count_where(eng: &Engine, sql: &str) -> String {
    match eng.execute(sql) {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => n.to_string(),
            other => format!("other:{other:?}"),
        },
        Ok(other) => format!("other:{other:?}"),
        Err(e) => format!("err:{e}"),
    }
}

/// #520 (cluster, candidate-arm shape): an UPDATE whose commit-phase
/// settle snapshot predates a SEAL must never propose its
/// UpdateCommit behind the in-flight seal publish — pre-fix the
/// entry logs after SealPartition, SM apply waits the publish,
/// fences on epoch+1 and fail-stops every node. Post-fix the leader
/// drops the gate, settles gate-free, loses the layout recheck and
/// retries internally; all nodes converge. N=1 race.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_update_never_logged_behind_pending_seal_520() {
    // raft_delete_lock (tokio) serializes this binary's pause-hook
    // tests; the std serial366 guard would be held across awaits.
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let _seed_leader = raft_seal_race_seed_520(&cluster).await;
    let leader = cluster.leader_idx().expect("a leader");
    let eng = cluster.nodes[leader].eng();
    let state = cluster.nodes[leader].st();
    let root = cluster.nodes[leader].root.clone();
    let part = root.join("2026.12.11").join("trades");
    let (stmt_res, seal_res, logged, g1, g2, parked) = tokio::task::spawn_blocking(move || {
        raft_seal_race_520(
            eng,
            state,
            root,
            part,
            "UPDATE trades SET n = 900 WHERE sym = 'B'",
        )
    })
    .await
    .expect("race choreography task");
    let failed_any = cluster
        .nodes
        .iter()
        .any(|n| n.runtime.as_ref().is_some_and(|r| r.is_failed()));
    eprintln!(
        "RACE520-RAFT-UPDATE stmt={stmt_res} seal={seal_res} logged_while_parked={logged} \
         gathered=({g1},{g2}) parked={parked} failed_any={failed_any} N=1"
    );
    assert!(g1 && g2 && parked, "choreography never parked (N=1 race)");
    assert!(
        !logged,
        "UpdateCommit proposed behind an in-flight seal publish (#520)"
    );
    assert_eq!(stmt_res, "ok:6", "UPDATE must complete via internal retry");
    assert_eq!(seal_res, "ok:1", "SEAL must complete (1 partition)");
    assert!(
        !failed_any,
        "a node fail-stopped on the stale-layout commit"
    );
    wait_all_applied(&cluster).await;
    for node in &cluster.nodes {
        assert_eq!(
            raft_count_where(&node.eng(), "SELECT count(*) FROM trades WHERE n = 900"),
            "6",
            "node {} patched count",
            node.id
        );
    }
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// #520 cluster twin for DELETE (control-arm shape was a
/// DeleteCommit): the marker must never log behind the in-flight
/// seal publish. N=1 race.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_never_logged_behind_pending_seal_520() {
    // raft_delete_lock (tokio) serializes this binary's pause-hook
    // tests; the std serial366 guard would be held across awaits.
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let _seed_leader = raft_seal_race_seed_520(&cluster).await;
    let leader = cluster.leader_idx().expect("a leader");
    let eng = cluster.nodes[leader].eng();
    let state = cluster.nodes[leader].st();
    let root = cluster.nodes[leader].root.clone();
    let part = root.join("2026.12.11").join("trades");
    let (stmt_res, seal_res, logged, g1, g2, parked) = tokio::task::spawn_blocking(move || {
        raft_seal_race_520(eng, state, root, part, "DELETE FROM trades WHERE sym = 'B'")
    })
    .await
    .expect("race choreography task");
    let failed_any = cluster
        .nodes
        .iter()
        .any(|n| n.runtime.as_ref().is_some_and(|r| r.is_failed()));
    eprintln!(
        "RACE520-RAFT-DELETE stmt={stmt_res} seal={seal_res} logged_while_parked={logged} \
         gathered=({g1},{g2}) parked={parked} failed_any={failed_any} N=1"
    );
    assert!(g1 && g2 && parked, "choreography never parked (N=1 race)");
    assert!(
        !logged,
        "DeleteCommitMarker proposed behind an in-flight seal publish (#520)"
    );
    assert_eq!(stmt_res, "ok:6", "DELETE must complete via internal retry");
    assert_eq!(seal_res, "ok:1", "SEAL must complete (1 partition)");
    assert!(
        !failed_any,
        "a node fail-stopped on the stale-layout commit"
    );
    wait_all_applied(&cluster).await;
    assert_delete_converged(&cluster, 7).await;
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// #602: a Raft leader partitioned from its majority is not
/// ready, even though Openraft still reports it as `leader`
/// (it only steps down on a higher term). Readiness must flip
/// off within the lease bound after the partition, stay off
/// while partitioned, and return after heal — without flapping
/// while the cluster is intact.
#[tokio::test(flavor = "multi_thread")]
async fn raft_isolated_leader_not_ready_then_heals_602() {
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.wait_leader(Duration::from_secs(25)).await;
    cluster.create_trades_on_leader().await;
    // Installed heartbeats: wait until the leader first reports
    // ready through the real snapshot path.
    let ready_of = |idx: usize, cluster: &Cluster| {
        let snap = esuyo_tsdb::ops::engine_snapshot(&cluster.nodes[idx].eng());
        (snap.ready, snap.raft_state.clone())
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        if ready_of(leader, &cluster).0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "leader never became ready after election: {}",
            cluster_diag(&cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // No flapping while intact: ~2 s of continuous readiness.
    let mut intact_samples = 0usize;
    let until = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < until {
        assert!(
            ready_of(leader, &cluster).0,
            "intact leader flapped to not-ready: {}",
            cluster_diag(&cluster)
        );
        intact_samples += 1;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("READY602 intact leader samples N={intact_samples}");

    // Partition the leader from both followers (majority lost).
    cluster.partition(leader);
    let mut samples = 0usize;
    let mut saw_leader_state_while_unready = false;
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let (ready, state) = ready_of(leader, &cluster);
        samples += 1;
        if !ready && state.as_deref() == Some("leader") {
            saw_leader_state_while_unready = true;
        }
        if !ready {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "isolated leader stayed ready for 15s (N={samples}): {state:?} {}",
            cluster_diag(&cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!(
        "READY602 isolated leader not-ready after N={samples} samples; \
         still-state-leader-while-unready={saw_leader_state_while_unready} \
         info={:?}",
        cluster.nodes[leader].st().raft_info()
    );
    assert!(
        saw_leader_state_while_unready,
        "expected the #602 shape (state=leader but not ready) at some sample"
    );
    assert!(
        !cluster.nodes[leader].st().raft_info().leader_quorum_fresh,
        "watcher must publish stale quorum freshness for the isolated leader"
    );

    // Heal: a leader (the old leader re-acking its quorum, or
    // the majority-side new leader) must become ready again.
    // A follower alone does not count: followers report ready
    // as followers even mid-partition.
    cluster.heal_all();
    let deadline = std::time::Instant::now() + Duration::from_secs(25);
    let mut healed_samples = 0usize;
    loop {
        healed_samples += 1;
        if (0..3).any(|i| {
            let (ready, state) = ready_of(i, &cluster);
            ready && state.as_deref() == Some("leader")
        }) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no node ready within 25s of heal (N={healed_samples}): {}",
            cluster_diag(&cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("READY602 healed after N={healed_samples} samples");
    cluster.stop_all().await;
}
