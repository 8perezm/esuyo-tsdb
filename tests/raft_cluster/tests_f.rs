use super::*;

/// Every node restarts from disk after a COPY followed by more writes
/// to the same partition, and after a table name was dropped and used
/// again. Raft re-applies from the last persisted position, over data
/// that may already be newer than the records.
#[tokio::test(flavor = "multi_thread")]
async fn raft_nodes_restart_after_copy_and_recreate() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY trades FROM STDIN")
        .await
        .expect("copy_in");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from_static(
        b"2026-12-11 10:00:00\t1\n2026-12-11 10:00:01\t2\n2026-12-11 10:00:02\t3\n",
    ))
    .await
    .expect("send");
    sink.finish().await.expect("finish");
    let engine = cluster.nodes[leader].eng();
    for sql in [
        "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 4)",
        "CREATE TABLE other (ts TIMESTAMP, n LONG)",
        "INSERT INTO other VALUES ('2026-12-11 09:00:00', 1)",
        "DROP TABLE other",
        "CREATE TABLE other (ts TIMESTAMP, n LONG)",
        "INSERT INTO other VALUES ('2026-12-11 12:00:00', 2)",
    ] {
        engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    drop(engine);
    drop(client);
    cluster.nodes[leader]
        .pg
        .take()
        .expect("pg")
        .shutdown()
        .await;
    for node in &cluster.nodes {
        wait_count(node, 4, Duration::from_secs(20)).await;
    }
    for i in 0..3 {
        cluster.restart_cold(i).await;
        wait_count(&cluster.nodes[i], 4, Duration::from_secs(30)).await;
    }
    cluster.wait_leader(Duration::from_secs(30)).await;
    for node in &cluster.nodes {
        wait_count(node, 4, Duration::from_secs(20)).await;
    }
    assert_no_failed_nodes(&cluster);
    assert_byte_identical(&cluster).await;
}

/// The persisted applied position is written lazily, so after a crash a
/// node may re-apply a COPY over data that later writes already extended.
#[tokio::test(flavor = "multi_thread")]
async fn raft_node_reapplies_copy_over_newer_data() {
    use futures::SinkExt;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    let pg_addr = start_pg_chunk2(&mut cluster, leader).await;
    let client = gw_connect(pg_addr.port()).await.expect("connect leader pg");
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY trades FROM STDIN")
        .await
        .expect("copy_in");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from_static(
        b"2026-12-11 10:00:00\t1\n2026-12-11 10:00:01\t2\n2026-12-11 10:00:02\t3\n",
    ))
    .await
    .expect("send");
    sink.finish().await.expect("finish");
    cluster.nodes[leader]
        .eng()
        .execute("INSERT INTO trades VALUES ('2026-12-11 11:00:00', 4)")
        .expect("insert");
    drop(client);
    cluster.nodes[leader]
        .pg
        .take()
        .expect("pg")
        .shutdown()
        .await;
    for node in &cluster.nodes {
        wait_count(node, 4, Duration::from_secs(20)).await;
    }
    let follower = (leader + 1) % 3;
    cluster.kill(follower).await;
    let path = cluster.nodes[follower].root.join(".repl_state");
    // #617: cold-restart shape — release the writer claim before
    // the reopen below (detached tasks may still hold the engine).
    if let Some(e) = &cluster.nodes[follower].engine {
        e.abandon_replication();
    }
    cluster.nodes[follower].engine = None;
    cluster.nodes[follower].state = None;
    tokio::time::sleep(Duration::from_millis(200)).await;
    if let Ok(text) = std::fs::read_to_string(&path) {
        let rewound: Vec<&str> = text
            .lines()
            // Strip the stale CRC trailer; a fresh one is
            // recomputed over the rewound body below.
            .filter(|l| !l.starts_with("crc="))
            .map(|l| {
                if l.starts_with("applied_seq=") {
                    "applied_seq=0"
                } else if l.starts_with("synced_seq=") {
                    // As after a crash before anything was checkpointed.
                    "synced_seq=0"
                } else {
                    l
                }
            })
            .collect();
        let body = rewound.join("\n") + "\n";
        let sealed = format!(
            "{body}crc={:08x}\n",
            esuyo_tsdb::repl::log::crc32c(body.as_bytes())
        );
        std::fs::write(&path, sealed).expect("rewind");
    }
    let root = cluster.nodes[follower].root.clone();
    let id = cluster.nodes[follower].id;
    let (engine, state) = make_engine(&root, id);
    cluster.nodes[follower].engine = Some(engine);
    cluster.nodes[follower].state = Some(state);
    cluster.restart_warm(follower).await;
    wait_count(&cluster.nodes[follower], 4, Duration::from_secs(30)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_no_failed_nodes(&cluster);
    assert_byte_identical(&cluster).await;
}

// ---------------------------------------------------------------------
// Task 7: DELETE in Raft mode
// ---------------------------------------------------------------------

/// The DELETE pause hook is process-global and keyed by table name;
/// serialise these tests so one test's arm is never consumed by a
/// concurrent DELETE from another (the suite runs tests in parallel).
static RAFT_DELETE_TEST_LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> =
    std::sync::OnceLock::new();

pub(super) async fn raft_delete_lock() -> tokio::sync::MutexGuard<'static, ()> {
    RAFT_DELETE_TEST_LOCK
        .get_or_init(|| tokio::sync::Mutex::new(()))
        .lock()
        .await
}

/// Run a DELETE on whoever is leader now, retrying the routine
/// not-leader races. Returns the command-tag row count.
pub(super) async fn delete_on_leader(cluster: &Cluster, sql: &str) -> u64 {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx].eng().execute(sql) {
                Ok(QueryResult::Command { tag, rows_affected }) => {
                    assert_eq!(tag, "DELETE", "unexpected command tag {tag:?}");
                    return rows_affected;
                }
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                other => panic!("DELETE {sql:?} on leader: {other:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "DELETE {sql:?} never acked: {}",
            cluster_diag(cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// CREATE the CLUSTER BY variant of `trades` on the current leader.
pub(super) async fn create_clustered_trades_on_leader(cluster: &Cluster) -> usize {
    let deadline = std::time::Instant::now() + Duration::from_secs(25);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx]
                .eng()
                .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)")
            {
                Ok(_) => return idx,
                Err(Error::TableExists(_)) => return idx,
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                Err(e) => panic!("create clustered trades: {e:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "clustered trades never created"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn insert_clustered_sql(date: &str, start: i64, count: usize) -> String {
    let mut values = String::new();
    for i in 0..count {
        let n = start + i as i64;
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('{date} 10:{:02}:{:02}', 'S{}', {})",
            (n / 60) % 60,
            n % 60,
            n % 2,
            n
        ));
    }
    format!("INSERT INTO trades VALUES {values}")
}

pub(super) async fn insert_clustered_on_leader(
    cluster: &Cluster,
    date: &str,
    start: i64,
    count: usize,
) {
    let sql = insert_clustered_sql(date, start, count);
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx].eng().execute(&sql) {
                Ok(_) => return,
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                Err(e) => panic!("insert clustered: {e:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "clustered insert never acked: {}",
            cluster_diag(cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// On-disk bytes that define a clustered partition's physical layout:
/// live-generation column files (row ORDER), the `.parted` offsets and
/// the `.layout` descriptor. Tombstone files (`.deleted`/`.del-*`) are
/// excluded — they are node-local bookkeeping whose GC is best-effort
/// and whose effect is checked via the surviving row values. Two nodes
/// applying the same log must produce identical bytes here (design
/// §8.4.3, option O1).
fn clustered_layout_bytes(node_root: &Path, table: &str, date: &str) -> BTreeMap<String, Vec<u8>> {
    // On-disk partition dirs use the dot form (`2026.12.11`), while
    // the SQL dates in these tests use dashes.
    let prefix = format!("{}/{table}/", date.replace('-', "."));
    state_digest(node_root)
        .into_iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .filter(|(k, _)| {
            let name = k.rsplit('/').next().unwrap_or("");
            // `.manifest` excluded (#397 Step 1b): node-local
            // certification mark (lsn sampled per node), like `.attrs`.
            // `.checksums` never reaches here: `state_digest` excludes
            // it (#494, flip-time certification cache; per-node prefix
            // validity is asserted in `assert_byte_identical`).
            !name.ends_with(".attrs") && !name.starts_with(".del") && name != ".manifest"
        })
        .collect()
}

/// Assert every node's clustered partition for `date` has an identical
/// layout descriptor AND identical physical row order.
pub(super) fn assert_clustered_layout_equal(cluster: &Cluster, table: &str, date: &str) {
    let first = clustered_layout_bytes(&cluster.nodes[0].root, table, date);
    assert!(
        !first.is_empty(),
        "no clustered layout files for {date}/{table}; root={:?} all_keys={:?}",
        cluster.nodes[0].root,
        state_digest(&cluster.nodes[0].root)
            .keys()
            .collect::<Vec<_>>()
    );
    for node in &cluster.nodes[1..] {
        let other = clustered_layout_bytes(&node.root, table, date);
        assert_eq!(
            first, other,
            "node {} layout differs for {date}/{table}",
            node.id
        );
    }
}

/// Run a DDL/INSERT statement on whoever is leader, retrying the usual
/// not-leader / outcome-unknown races. Unlike `delete_on_leader` this
/// does not interpret the command tag.
pub(super) async fn sql_on_leader(cluster: &Cluster, sql: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx].eng().execute(sql) {
                Ok(_) => return,
                Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                Err(e) => panic!("{sql:?} on leader: {e:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{sql:?} never acked: {}",
            cluster_diag(cluster)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// INSERT arbitrary `(symbol, n)` rows into one clustered date, so a
/// test can vary the symbol dictionary across dates and late rows.
pub(super) fn insert_clustered_syms_sql(date: &str, rows: &[(&str, i64)]) -> String {
    let values: Vec<String> = rows
        .iter()
        .enumerate()
        .map(|(i, (sym, n))| {
            format!(
                "('{date} 10:{:02}:{:02}', '{}', {})",
                (i / 60) % 60,
                i % 60,
                sym,
                n
            )
        })
        .collect();
    format!("INSERT INTO trades VALUES {}", values.join(", "))
}

/// Wait for every node to apply at least `leader`'s current watermark.
pub(super) async fn wait_all_applied(cluster: &Cluster) {
    let leader = cluster.leader_idx().expect("a leader");
    let applied = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, applied, Duration::from_secs(25)).await;
    }
    // SealPartition records schedule a background build when applied;
    // wait for the short publish before assertions inspect generations.
    // Settled (no timeout escape): a build slower than an arbitrary
    // deadline must not leak an unsettled generation into assertions.
    for node in &cluster.nodes {
        esuyo_tsdb::bg_seal::wait_all_settled(&node.root);
    }
}

/// Wait until every node has applied at least the leader's watermark,
/// then assert the same count AND the same exact row set on all of
/// them. A DELETE may remove a non-prefix set (e.g. `n % 2 = 0`), so
/// the surviving values are compared across nodes, not to a prefix.
pub(super) async fn assert_delete_converged(cluster: &Cluster, want_count: usize) {
    let leader = cluster.leader_idx().expect("a leader");
    let leader_applied = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(25)).await;
    }
    for node in &cluster.nodes {
        wait_count(node, want_count as i64, Duration::from_secs(25)).await;
        assert_eq!(count(&node.eng()), want_count as i64, "node {}", node.id);
    }
    let expected = values(&cluster.nodes[0].eng());
    assert_eq!(expected.len(), want_count, "first node row count");
    for node in &cluster.nodes[1..] {
        assert_eq!(values(&node.eng()), expected, "node {} values", node.id);
    }
    assert_no_failed_nodes(cluster);
}

/// DELETE proposed through Raft, applied on every node, byte-identical
/// state machines afterwards (task 7 core requirement).
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_all_nodes_equal() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let _ = cluster.create_trades_on_leader().await;
    for batch in 0..4 {
        cluster.insert_batch_on_leader(batch * 10, 10).await;
    }
    let leader_applied = cluster.nodes[cluster.leader_idx().unwrap()].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(20)).await;
    }

    let deleted = delete_on_leader(&cluster, "DELETE FROM trades WHERE n >= 20").await;
    assert_eq!(deleted, 20, "DELETE n >= 20 must remove 20 rows");
    assert_delete_converged(&cluster, 20).await;
    assert_byte_identical(&cluster).await;

    // Re-application: a DELETE that matched nothing is a no-op, and a
    // second DELETE catches rows inserted after the first's snapshot.
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n >= 0").await,
        20
    );
    assert_delete_converged(&cluster, 0).await;
    // Rows inserted after the DELETE's snapshot survive (§2.2) and a
    // later DELETE catches them.
    cluster.insert_batch_on_leader(100, 3).await;
    let leader = cluster.leader_idx().unwrap();
    let leader_applied = cluster.nodes[leader].applied();
    for node in &cluster.nodes {
        wait_applied(node, leader_applied, Duration::from_secs(20)).await;
        assert_eq!(values(&node.eng()), vec![100, 101, 102], "node {}", node.id);
    }
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// `DELETE ... RETURNING` through the Raft pipeline: the leader returns
/// exactly the rows its `DeleteCommit` removes (expressions and aliases
/// included), and every follower converges to the same live set.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_returning_matches_committed_rows() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let _ = cluster.create_trades_on_leader().await;
    for batch in 0..4 {
        cluster.insert_batch_on_leader(batch * 10, 10).await;
    }
    let seeded = cluster.nodes[cluster.leader_idx().unwrap()].applied();
    for node in &cluster.nodes {
        wait_applied(node, seeded, Duration::from_secs(20)).await;
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let rs = loop {
        if let Some(idx) = cluster.leader_idx() {
            match cluster.nodes[idx]
                .eng()
                .execute("DELETE FROM trades WHERE n >= 20 RETURNING n, n * 2 AS dbl")
            {
                Ok(QueryResult::Rows(rs)) => break rs,
                Err(Error::NotLeader(_)) => {}
                other => panic!("DELETE RETURNING on leader: {other:?}"),
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no leader for DELETE RETURNING"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(rs.column_names, vec!["n", "dbl"]);
    assert_eq!(rs.rows().len(), 20, "RETURNING rows = rows committed");
    // Every returned row is one that was removed: 20..39, doubled.
    let mut got: Vec<i64> = rs
        .rows()
        .iter()
        .map(|r| match r[0] {
            Value::Long(n) => n,
            ref other => panic!("expected long, got {other:?}"),
        })
        .collect();
    got.sort_unstable();
    assert_eq!(got, (20..40).collect::<Vec<_>>());

    assert_delete_converged(&cluster, 20).await;
    cluster.stop_all().await;
}

/// The tombstone is a durable file in the partition root: cold
/// restarting every node in turn must not resurrect deleted rows.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_survives_cold_restart_of_each_node() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let _ = cluster.create_trades_on_leader().await;
    for batch in 0..4 {
        cluster.insert_batch_on_leader(batch * 10, 10).await;
    }
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n < 30").await,
        30
    );
    assert_delete_converged(&cluster, 10).await;

    for idx in 0..3 {
        // Persist the applied watermark so the restarted SM does not
        // re-apply the committed tail against a fresh reader cache.
        cluster.nodes[idx]
            .st()
            .persist_state()
            .expect("persist state");
        cluster.restart_cold(idx).await;
        cluster.wait_leader(Duration::from_secs(20)).await;
        assert_delete_converged(&cluster, 10).await;
    }
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

/// The committed DELETE must be visible on a newly elected leader and
/// on the deposed leader when it rejoins.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_survives_leader_change() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    for batch in 0..4 {
        cluster.insert_batch_on_leader(batch * 10, 10).await;
    }
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n % 2 = 0").await,
        20
    );
    assert_delete_converged(&cluster, 20).await;

    cluster.kill(leader).await;
    let new_leader = cluster
        .wait_leader_excluding(leader, Duration::from_secs(25))
        .await;
    let want: Vec<i64> = (0..40).filter(|n| n % 2 == 1).collect();
    assert_eq!(values(&cluster.nodes[new_leader].eng()), want);
    // The deposed leader rejoins before the next DELETE so the whole
    // cluster can be checked for equality after it commits.
    cluster.restart_warm(leader).await;
    cluster.wait_leader(Duration::from_secs(25)).await;
    // A fresh DELETE proposed to the (possibly re-elected) leader also
    // works: the committed DELETE survives the leadership change.
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n = 1").await,
        1
    );
    assert_delete_converged(&cluster, 19).await;

    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// A follower that was offline while the DELETE committed catches up
/// through the Raft log and ends with the exact same row set.
#[tokio::test(flavor = "multi_thread")]
async fn raft_delete_with_node_offline_during_commit() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    for batch in 0..4 {
        cluster.insert_batch_on_leader(batch * 10, 10).await;
    }
    let offline = (0..3).find(|&i| i != leader).expect("a follower");
    cluster.kill(offline).await;

    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n >= 10").await,
        30
    );
    cluster.restart_cold(offline).await;
    cluster.wait_leader(Duration::from_secs(20)).await;
    assert_delete_converged(&cluster, 10).await;
    assert_byte_identical(&cluster).await;
    cluster.stop_all().await;
}

/// Assert every node has sealed (CURRENT flip + `.layout` descriptor)
/// the partition for `date`.
pub(super) fn assert_partition_sealed_everywhere(cluster: &Cluster, table: &str, date: &str) {
    let dotted = date.replace('-', ".");
    for node in &cluster.nodes {
        let root = node.root.join(&dotted).join(table);
        assert!(
            root.join("CURRENT").is_file(),
            "node {} partition {date}/{table} has no CURRENT (not sealed); root={root:?}",
            node.id
        );
        assert!(
            root.join(".layout").is_file(),
            "node {} partition {date}/{table} has no .layout descriptor; root={root:?}",
            node.id
        );
    }
}

fn text_column_values(engine: &Engine, sql: &str) -> Vec<String> {
    match engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("query {sql:?}: {e}"))
    {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .filter_map(|r| match r.first() {
                Some(Value::Text(s)) => Some(s.clone()),
                _ => None,
            })
            .collect(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

/// Catalogue queries must NEVER intern into the node's real symbol
/// dictionary (logged-seal review, problem 1): a follower whose
/// `pg_catalog` reads interned `name`/`relname` early would assign
/// later data symbols different ids than the leader, sealing rows in
/// a different physical order and fencing the DELETE. The dictionaries
/// (and therefore the sealed layouts) must stay identical, and the
/// DELETE must converge.
#[tokio::test(flavor = "multi_thread")]
async fn raft_catalog_query_on_follower_does_not_diverge_layout_or_delete() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    wait_all_applied(&cluster).await;

    // Query the catalogs on ONE follower only. `name` (a pg_type
    // typname) and `relname` (a pg_attribute attname) are exactly the
    // strings later inserted as DATA below.
    let leader = cluster.leader_idx().expect("a leader");
    let follower = (0..cluster.nodes.len())
        .find(|&i| i != leader)
        .expect("a follower");
    let follower_eng = cluster.nodes[follower].eng();
    assert_eq!(
        text_column_values(
            &follower_eng,
            "SELECT typname FROM pg_type WHERE typname = 'name'"
        ),
        vec!["name".to_string()]
    );
    let attnames = text_column_values(
        &follower_eng,
        "SELECT attname FROM pg_attribute WHERE attname = 'relname'",
    );
    assert!(
        !attnames.is_empty() && attnames.iter().all(|v| v == "relname"),
        "unexpected pg_attribute attnames: {attnames:?}"
    );
    assert_eq!(
        text_column_values(
            &follower_eng,
            "SELECT relname FROM pg_class WHERE relname = 'trades'"
        ),
        vec!["trades".to_string()]
    );

    // Data rows whose symbols collide with catalog strings, inserted
    // AFTER the pollution attempt, on the leader. Interning order on
    // the leader is ZZZ, name, AAA, relname; a polluted follower would
    // place `name`/`relname` BEFORE ZZZ/AAA and seal in a different
    // physical order.
    sql_on_leader(
        &cluster,
        "INSERT INTO trades VALUES \
         ('2026-12-11 11:00:00', 'ZZZ', 100), \
         ('2026-12-11 11:00:01', 'name', 101), \
         ('2026-12-11 11:00:02', 'AAA', 102), \
         ('2026-12-11 11:00:03', 'relname', 103), \
         ('2026-12-11 11:00:04', 'ZZZ', 104), \
         ('2026-12-11 11:00:05', 'name', 105)",
    )
    .await;
    // Date roll: seals 2026-12-11 (by symbol id) on every node.
    sql_on_leader(
        &cluster,
        "INSERT INTO trades VALUES \
         ('2026-12-12 10:00:00', 'name', 200), \
         ('2026-12-12 10:00:01', 'AAA', 201), \
         ('2026-12-12 10:00:02', 'relname', 202)",
    )
    .await;
    wait_all_applied(&cluster).await;

    // The symbol dictionaries themselves must be byte-identical: the
    // catalog reads left no trace in the follower's dictionary.
    let syms: Vec<Vec<u8>> = cluster
        .nodes
        .iter()
        .map(|n| std::fs::read(n.root.join("sym")).expect("sym file"))
        .collect();
    assert!(
        syms.windows(2).all(|w| w[0] == w[1]),
        "node symbol dictionaries diverged after a follower-only catalog query: {syms:?}"
    );
    assert_clustered_layout_equal(&cluster, "trades", "2026-12-11");

    // 'name' rows: 2 on day 1 + 1 on day 2.
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE sym = 'name'").await,
        3
    );
    assert_delete_converged(&cluster, 6).await;
    assert_byte_identical(&cluster).await;
    assert_no_failed_nodes(&cluster);
    cluster.stop_all().await;
}

/// A single INSERT statement spanning two dates creates the older
/// partition AND rolls the date in the same batch: the older day must
/// still be sealed (via the log) before DELETE runs.
#[tokio::test(flavor = "multi_thread")]
async fn raft_multidate_single_insert_seals_older_day_then_delete() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    create_clustered_trades_on_leader(&cluster).await;
    sql_on_leader(
        &cluster,
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:00', 'S1', 1), ('2026-12-11 10:00:01', 'S2', 2), \
         ('2026-12-12 10:00:00', 'S1', 3), ('2026-12-12 10:00:01', 'S3', 4)",
    )
    .await;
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

/// #522 regression (deterministic): an INSERT that passed the
/// pre-reserve vacuum wait and then queued behind a VACUUM barrier
/// reseeds its `start_row` after the barrier. The Raft seed closure
/// must wait out the now-pending bg vacuum publish (the
/// `VacuumPartition` record has applied and scheduled its job)
/// before reading the physical count; otherwise it reserves the
/// pre-shrink count, and every node LogGap-failed-stops when the
/// Append applies after the publish.
///
/// Choreography: pause leader apply, run VACUUM on a thread (it
/// commits its record but cannot apply it, holding the pipeline
/// barrier), run INSERT on a thread (passes the pre-reserve wait,
/// then blocks on the submit lock), unpause apply (vacuum record
/// applies; its bg job parks at pause point 1, before build), and
/// while the job is parked assert the INSERT has NOT proposed its
/// Append (leader log must not advance past the vacuum record):
/// post-fix it is blocked in the seed wait. Release the park; the
/// publish lands, the seed reads the post-shrink count, and the
/// INSERT applies cleanly on all nodes.
#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_insert_reseed_waits_pending_vacuum_522() {
    let _lock = raft_delete_lock().await;
    let mut cluster = Cluster::start(3, RaftReadMode::ReadIndex, default_secret()).await;
    let leader = cluster.create_trades_on_leader().await;
    sql_on_leader(&cluster, &insert_batch_sql(0, 100)).await;
    assert_eq!(
        delete_on_leader(&cluster, "DELETE FROM trades WHERE n >= 60").await,
        40
    );
    wait_all_applied(&cluster).await;
    for node in &cluster.nodes {
        esuyo_tsdb::bg_vacuum::wait_all_settled(&node.root);
    }
    // Physical 100 rows, 40 tombstones; publish will shrink to 60.
    let part_root = cluster.nodes[leader].root.join("2026.12.11").join("trades");
    esuyo_tsdb::bg_vacuum::set_pause_for_root(1, Some(&part_root));
    let leader_faults = cluster.nodes[leader].faults.clone();
    leader_faults.set_apply_paused(true);

    let last_log = |cluster: &Cluster| -> u64 {
        let rt = cluster.nodes[leader].runtime.as_ref().expect("runtime");
        rt.raft_handle()
            .metrics()
            .borrow()
            .last_log_index
            .unwrap_or(0)
    };

    // VACUUM on the leader commits its record while apply is
    // paused, holding the write gate + pipeline barrier.
    let (vac_tx, vac_rx) = std::sync::mpsc::channel();
    let vac_engine = cluster.nodes[leader].eng();
    std::thread::spawn(move || {
        let r = vac_engine
            .execute("VACUUM TABLE trades FOR DATE '2026-12-11'")
            .map(|_| ())
            .map_err(|e| format!("{e:?}"));
        let _ = vac_tx.send(r);
    });
    let log0 = last_log(&cluster);
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let vac_reached = loop {
        if last_log(&cluster) > log0 {
            break true;
        }
        if std::time::Instant::now() >= deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let vacuum_log_idx = last_log(&cluster);

    // INSERT on the leader: passes the pre-reserve wait (no bg job
    // exists yet), then blocks on the submit lock the vacuum
    // barrier holds. The settle sleep lets it reach that wait.
    let (ins_tx, ins_rx) = std::sync::mpsc::channel();
    let mut ins_rx_opt = None;
    if vac_reached {
        let ins_engine = cluster.nodes[leader].eng();
        std::thread::spawn(move || {
            let r = ins_engine
                .execute("INSERT INTO trades VALUES ('2026-12-11 12:00:00', 1000)")
                .map(|_| ())
                .map_err(|e| format!("{e:?}"));
            let _ = ins_tx.send(r);
        });
        ins_rx_opt = Some(ins_rx);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // Unpause: the vacuum record applies and schedules its bg job,
    // which parks at pause point 1 (before build/publish). The
    // barrier drops; the INSERT reseeds — post-fix it waits the
    // pending publish in the seed closure instead of proposing a
    // pre-shrink Append.
    leader_faults.set_apply_paused(false);
    let parked = vac_reached
        && tokio::task::spawn_blocking(|| {
            esuyo_tsdb::bg_vacuum::wait_pause(1, Duration::from_secs(20))
        })
        .await
        .expect("wait_pause task");
    let mut proposed_while_parked = false;
    if parked {
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            if last_log(&cluster) > vacuum_log_idx {
                proposed_while_parked = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    esuyo_tsdb::bg_vacuum::release_pause();
    let vac_res = vac_rx.recv_timeout(Duration::from_secs(30));
    let ins_res = ins_rx_opt
        .as_ref()
        .map(|rx| rx.recv_timeout(Duration::from_secs(30)));
    let _ = cluster.nodes[leader].faults.clone();
    cluster.nodes[leader].faults.set_apply_paused(false);
    if !proposed_while_parked && parked {
        // Green path only: converge, then the asserts below judge.
        wait_all_applied(&cluster).await;
        for node in &cluster.nodes {
            esuyo_tsdb::bg_vacuum::wait_all_settled(&node.root);
            wait_count(node, 61, Duration::from_secs(25)).await;
        }
    }
    let failed = cluster
        .nodes
        .iter()
        .map(|n| n.diag())
        .collect::<Vec<_>>()
        .join(" | ");
    cluster.stop_all().await;
    assert!(vac_reached, "vacuum record never reached the leader log");
    assert!(parked, "bg vacuum job never parked at pause point 1");
    assert!(
        !proposed_while_parked,
        "#522: INSERT proposed an Append (leader log advanced past \
         vacuum index {vacuum_log_idx}) while the vacuum publish was \
         parked; its start_row names the pre-shrink physical count \
         and apply must LogGap. vac={vac_res:?} ins={ins_res:?} \
         ({failed})"
    );
    assert_eq!(vac_res, Ok(Ok(())), "VACUUM statement: {failed}");
    assert_eq!(
        ins_res,
        Some(Ok(Ok(()))),
        "#522: INSERT after VACUUM must ack cleanly ({failed})"
    );
}
