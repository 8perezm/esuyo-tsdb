//! P1 (reviewer) standalone COPY commit-failure tests: a fault
//! injected mid-merge / mid-publish during the standalone commit
//! must fail the COPY cleanly — zero COPY rows land, INSERTs keep
//! working and aligned afterwards, and a restart does not
//! resurrect the failed COPY from its journal.

#![cfg(all(feature = "server", feature = "fault-inject"))]
// The TX fault point is a process-global one-shot; these tests must be
// serialized for their whole (async) duration so one cannot disarm
// another's fault. Each test owns its own current-thread Tokio runtime,
// so holding this std MutexGuard across awaits cannot deadlock: the
// competing test is parked on a different runtime, not this one.
#![allow(clippy::await_holding_lock)]

use std::net::SocketAddr;
use std::sync::Arc;

use futures::SinkExt;
use tokio_postgres::{Client, Config, NoTls};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{
    set_tx_fault, Engine, TX_FAULT_MID_MERGE_COLUMN, TX_FAULT_MID_PUBLISH,
    TX_FAULT_MID_SEGMENT_RENAME,
};

/// Serialize tests: the TX fault point is process-global one-shot,
/// so parallel tests would disarm/steal each other's faults.
static FAULT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
fn fault_lock() -> std::sync::MutexGuard<'static, ()> {
    match FAULT_LOCK.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

async fn start_disk_server(root: &std::path::Path) -> (SocketAddr, ServerHandle, Arc<Engine>) {
    let engine = Arc::new(Engine::open(root).expect("open disk engine"));
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create trades");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        copy_chunk_rows: 100_000,
        ..Default::default()
    };
    let server = start(engine.clone(), cfg).await.expect("start");
    let addr = server.local_addr();
    (addr, server, engine)
}

async fn connect(addr: SocketAddr) -> Client {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

async fn simple_rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let msgs = client.simple_query(sql).await.expect("simple query");
    let mut out = Vec::new();
    for m in &msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
            out.push(
                (0..r.len())
                    .map(|c| r.get(c).map(|s| s.to_string()))
                    .collect(),
            );
        }
    }
    out
}

async fn copy_in_payload(
    client: &Client,
    sql: &str,
    payload: &[u8],
) -> Result<u64, tokio_postgres::Error> {
    let stmt = client.prepare(sql).await?;
    let sink = client.copy_in(&stmt).await?;
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(payload))
        .await?;
    sink.as_mut().finish().await
}

fn engine_rows(root: &std::path::Path, sql: &str) -> Vec<Vec<String>> {
    let engine = Engine::open(root).expect("reopen engine");
    match engine.execute(sql).expect("select after restart") {
        esuyo_tsdb::QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .map(|r| r.iter().map(|v| format!("{v:?}")).collect())
            .collect(),
        other => panic!("unexpected {other:?}"),
    }
}

/// Fault between COLUMNS of a merge (point 6): the first column's
/// segment bytes merged into the live file before the failure.
/// The COPY must land zero rows; a following INSERT works and is
/// aligned after the seed; restart keeps exactly seed+insert.
#[tokio::test]
async fn standalone_mid_merge_column_failure_rolls_back() {
    let _g = fault_lock();
    set_tx_fault(0);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (addr, server, engine) = start_disk_server(&root).await;
    let client = connect(addr).await;
    client
        .simple_query("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1.5, 10)")
        .await
        .expect("seed insert");

    set_tx_fault(TX_FAULT_MID_MERGE_COLUMN);
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN",
        b"2026-12-11 10:00:01\tMSFT\t2.0\t20\n2026-12-11 10:00:02\tMSFT\t3.0\t30\n",
    )
    .await;
    set_tx_fault(0);
    assert!(err.is_err(), "COPY must fail on injected mid-merge fault");

    // INSERTs continue normally after the failed COPY.
    client
        .simple_query("INSERT INTO trades VALUES ('2026-12-11 10:00:03', 'GOOG', 4.5, 40)")
        .await
        .expect("insert after failed COPY");
    let rows = simple_rows(&client, "SELECT sym, px, qty FROM trades ORDER BY ts").await;
    assert_eq!(
        rows,
        vec![
            vec![Some("AAPL".into()), Some("1.5".into()), Some("10".into())],
            vec![Some("GOOG".into()), Some("4.5".into()), Some("40".into())],
        ],
        "failed COPY landed zero rows; insert aligned after seed"
    );

    drop(client);
    server.shutdown().await;
    drop(engine);
    // Restart: journal COMMIT was deleted by the rollback path, so
    // the failed COPY is not replayed.
    let rows = engine_rows(&root, "SELECT sym, px, qty FROM trades ORDER BY ts");
    assert_eq!(rows.len(), 2, "restart keeps seed+insert only: {rows:?}");
    assert!(
        rows[0][0].contains("AAPL") && rows[1][0].contains("GOOG"),
        "{rows:?}"
    );
}

/// Fault between PARTITIONS (point 3): fails after the first
/// partition's merge, before the second. Both partitions must
/// roll back; INSERTs into both dates work; restart is clean.
#[tokio::test]
async fn standalone_mid_publish_failure_rolls_back_all_partitions() {
    let _g = fault_lock();
    set_tx_fault(0);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (addr, server, engine) = start_disk_server(&root).await;
    let client = connect(addr).await;
    client
        .simple_query("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1.5, 10)")
        .await
        .expect("seed insert");

    set_tx_fault(TX_FAULT_MID_PUBLISH);
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN",
        b"2026-12-11 10:00:01\tMSFT\t2.0\t20\n2026-12-12 10:00:00\tGOOG\t3.0\t30\n",
    )
    .await;
    set_tx_fault(0);
    assert!(err.is_err(), "COPY must fail on injected mid-publish fault");

    client
        .simple_query("INSERT INTO trades VALUES ('2026-12-11 10:00:05', 'NVDA', 5.5, 50)")
        .await
        .expect("insert d11 after failed COPY");
    client
        .simple_query("INSERT INTO trades VALUES ('2026-12-12 10:00:05', 'AMD', 6.5, 60)")
        .await
        .expect("insert d12 after failed COPY");
    let rows = simple_rows(&client, "SELECT sym, px FROM trades ORDER BY ts").await;
    assert_eq!(
        rows,
        vec![
            vec![Some("AAPL".into()), Some("1.5".into())],
            vec![Some("NVDA".into()), Some("5.5".into())],
            vec![Some("AMD".into()), Some("6.5".into())],
        ],
        "both partitions rolled back; inserts aligned"
    );

    drop(client);
    server.shutdown().await;
    drop(engine);
    let rows = engine_rows(&root, "SELECT sym, px FROM trades ORDER BY ts");
    assert_eq!(rows.len(), 3, "restart keeps seed+inserts only: {rows:?}");
}

/// Fault mid zero-copy rename (point 5) into a NEW date: renamed
/// columns roll back to segment names, the empty date stays
/// empty, an INSERT into that date works, restart stays clean.
#[tokio::test]
async fn standalone_mid_rename_failure_rolls_back() {
    let _g = fault_lock();
    set_tx_fault(0);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (addr, server, engine) = start_disk_server(&root).await;
    let client = connect(addr).await;

    set_tx_fault(TX_FAULT_MID_SEGMENT_RENAME);
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN",
        b"2026-12-13 10:00:00\tMSFT\t2.0\t20\n2026-12-13 10:00:01\tMSFT\t3.0\t30\n",
    )
    .await;
    set_tx_fault(0);
    assert!(err.is_err(), "COPY must fail on injected mid-rename fault");

    client
        .simple_query("INSERT INTO trades VALUES ('2026-12-13 10:00:09', 'GOOG', 9.5, 90)")
        .await
        .expect("insert after failed COPY");
    let rows = simple_rows(&client, "SELECT sym, px, qty FROM trades ORDER BY ts").await;
    assert_eq!(
        rows,
        vec![vec![
            Some("GOOG".into()),
            Some("9.5".into()),
            Some("90".into())
        ]],
        "failed zero-copy COPY landed zero rows"
    );

    drop(client);
    server.shutdown().await;
    drop(engine);
    let rows = engine_rows(&root, "SELECT sym, px, qty FROM trades ORDER BY ts");
    assert_eq!(rows.len(), 1, "restart keeps the insert only: {rows:?}");
}
