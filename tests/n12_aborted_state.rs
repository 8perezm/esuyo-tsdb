//! N12 regression in its own test binary: the pgwire backend pid counter
//! is per-server, so parallel tests in one process can hand out the same
//! pid and evict each other's row from the global `pg_stat_activity`
//! session registry. Isolating this test keeps the observation stable.
#![cfg(feature = "server")]

use std::sync::Arc;

use esuyo_tsdb::pg::{AuthMode, PgConfig};
use esuyo_tsdb::Engine;
use tokio_postgres::{Client, Config, NoTls};

async fn connect(port: u16, app: &str) -> Client {
    let mut ccfg = Config::new();
    ccfg.host("127.0.0.1")
        .port(port)
        .user("esuyo")
        .dbname("esuyo")
        .application_name(app);
    let (client, connection) = ccfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

#[tokio::test(flavor = "multi_thread")]
async fn n12_aborted_transaction_state() {
    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg).await.expect("start");
    let port = server.local_addr().port();

    let client = connect(port, "aborted_client").await;
    let observer = connect(port, "observer").await;
    client.simple_query("BEGIN").await.unwrap();
    client.simple_query("SELECT 1").await.unwrap();
    assert!(client.simple_query("SELECT 1/0").await.is_err());
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let msgs = observer
        .simple_query("SELECT application_name, state FROM pg_stat_activity")
        .await
        .expect("observer query");
    let rows: Vec<Vec<String>> = msgs
        .into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or("").to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect();
    assert!(
        rows.iter().any(|r| {
            r.first().map(String::as_str) == Some("aborted_client")
                && r.get(1).map(String::as_str) == Some("idle in transaction (aborted)")
        }),
        "expected aborted state for aborted_client, activity: {rows:?}"
    );
}
