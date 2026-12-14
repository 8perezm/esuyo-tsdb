//! COPY ... FROM STDIN under simulated ENOSPC, over a real pgwire
//! server: the client must see SQLSTATE 53100 (`disk_full`), a failed
//! COPY must land zero rows, reads keep working, and a retry/restart
//! keeps exactly the acknowledged rows.

#![cfg(all(feature = "server", feature = "fault-inject"))]
#![allow(clippy::await_holding_lock)]

use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};

use futures::SinkExt;
use tokio_postgres::{Client, Config, NoTls};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{set_tx_fault, Engine, QueryResult, TX_FAULT_MID_MERGE_COLUMN};

static FAULT_LOCK: Mutex<()> = Mutex::new(());
fn fault_lock() -> std::sync::MutexGuard<'static, ()> {
    FAULT_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

async fn start_disk_server(root: &Path) -> (SocketAddr, ServerHandle, Arc<Engine>) {
    let engine = Arc::new(Engine::open(root).expect("open disk engine"));
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'SEED', 1.0)")
        .expect("seed");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = start(Arc::clone(&engine), cfg).await.expect("start");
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

async fn copy_in(client: &Client, sql: &str, payload: &[u8]) -> Result<u64, tokio_postgres::Error> {
    let stmt = client.prepare(sql).await?;
    let sink = client.copy_in(&stmt).await?;
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(payload))
        .await?;
    sink.as_mut().finish().await
}

async fn syms(client: &Client) -> Vec<String> {
    let rows = client
        .simple_query("SELECT sym FROM t ORDER BY ts")
        .await
        .expect("select");
    rows.iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
            _ => None,
        })
        .collect()
}

fn syms_after_restart(root: &Path) -> Vec<String> {
    let engine = Engine::open(root).expect("reopen engine");
    match engine
        .execute("SELECT sym FROM t ORDER BY ts")
        .expect("select")
    {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .map(|r| match &r[0] {
                esuyo_tsdb::Value::Text(s) => s.clone(),
                other => panic!("unexpected value {other:?}"),
            })
            .collect(),
        other => panic!("unexpected result {other:?}"),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn copy_enospc_surfaces_53100_rolls_back_and_retries() {
    let _g = fault_lock();
    set_tx_fault(0);
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (addr, server, engine) = start_disk_server(&root).await;
    let client = connect(addr).await;

    let payload = b"2026-12-11 11:00:00\tMSFT\t2.0\n2026-12-11 12:00:00\tNVDA\t3.0\n";
    set_tx_fault(TX_FAULT_MID_MERGE_COLUMN);
    let err = copy_in(&client, "COPY t FROM STDIN", payload)
        .await
        .expect_err("ENOSPC must fail COPY");
    set_tx_fault(0);
    let code = err
        .as_db_error()
        .map(|e| e.code().code())
        .expect("COPY error must be a DB error");
    assert_eq!(
        code, "53100",
        "ENOSPC must surface as disk_full, got {code}: {err}"
    );

    // Reads keep serving the acknowledged seed row; the failed COPY
    // landed nothing.
    assert_eq!(syms(&client).await, vec!["SEED".to_string()]);

    // The identical COPY succeeds once the fault clears.
    copy_in(&client, "COPY t FROM STDIN", payload)
        .await
        .expect("retry COPY after fault clears");
    assert_eq!(
        syms(&client).await,
        vec!["SEED".to_string(), "MSFT".to_string(), "NVDA".to_string()]
    );

    drop(client);
    server.shutdown().await;
    drop(engine);
    assert_eq!(
        syms_after_restart(&root),
        vec!["SEED".to_string(), "MSFT".to_string(), "NVDA".to_string()],
        "restart must not resurrect the failed COPY or lose the retry"
    );
}
