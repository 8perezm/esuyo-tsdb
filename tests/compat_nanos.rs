//! Wire-level checks for lossless nanosecond timestamps and the
//! `esuyo_timestamp_precision` session setting.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;

use tokio_postgres::{Client, NoTls};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::Engine;

fn config(addr: SocketAddr) -> PgConfig {
    PgConfig {
        listen: addr,
        user: "esuyo".to_string(),
        auth: AuthMode::Trust,
        max_connections: 10,
        copy_chunk_rows: 100_000,
        ..Default::default()
    }
}

async fn setup() -> (Client, Arc<Engine>, ServerHandle) {
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE ticks (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute("INSERT INTO ticks VALUES ('2026-12-11 10:00:00.123456789', 1.5)")
        .expect("insert");
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start(engine.clone(), config(addr)).await.expect("start");
    let mut cfg = tokio_postgres::Config::new();
    cfg.host("127.0.0.1")
        .port(handle.local_addr().port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, engine, handle)
}

async fn text(client: &Client, sql: &str) -> Vec<String> {
    let rows = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .filter_map(|i| r.get(i).map(str::to_string))
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .flatten()
        .collect()
}

#[tokio::test]
async fn nanoseconds_are_stored_and_output_default_is_six_digits() {
    let (client, engine, _handle) = setup().await;

    // Storage keeps all nine digits: the difference to the whole second
    // is exactly 123456789 ns, not a truncated 123456000. Since the
    // TIMESTAMP-TIMESTAMP interval fix (review #19) the difference is
    // an `interval` value, as in PostgreSQL, rendered in full.
    assert_eq!(
        text(
            &client,
            "SELECT (ts - TIMESTAMP '2026-12-11 10:00:00') FROM ticks"
        )
        .await[0],
        "00:00:00.123456789"
    );

    // Default text output is PostgreSQL's six digits.
    assert_eq!(
        text(&client, "SELECT ts FROM ticks").await[0],
        "2026-12-11 10:00:00.123456"
    );

    // The setting is opt-in and round-trips through SHOW/RESET.
    assert_eq!(
        text(&client, "SHOW esuyo_timestamp_precision").await[0],
        "6"
    );
    client
        .simple_query("SET esuyo_timestamp_precision = 9")
        .await
        .expect("set");
    assert_eq!(
        text(&client, "SHOW esuyo_timestamp_precision").await[0],
        "9"
    );
    assert_eq!(
        text(&client, "SELECT ts FROM ticks").await[0],
        "2026-12-11 10:00:00.123456789"
    );

    // Every text result on this connection uses the setting.
    assert_eq!(
        text(&client, "SELECT ts FROM ticks").await[0],
        "2026-12-11 10:00:00.123456789"
    );

    client
        .simple_query("RESET esuyo_timestamp_precision")
        .await
        .expect("reset");
    assert_eq!(
        text(&client, "SHOW esuyo_timestamp_precision").await[0],
        "6"
    );
    assert_eq!(
        text(&client, "SELECT ts FROM ticks").await[0],
        "2026-12-11 10:00:00.123456"
    );

    // The engine itself is untouched by the session setting.
    match engine
        .execute("SELECT ts FROM ticks")
        .expect("engine select")
    {
        esuyo_tsdb::QueryResult::Rows(rs) => assert_eq!(
            rs.to_text_rows()[0][0].as_deref(),
            Some("2026-12-11 10:00:00.123456")
        ),
        other => panic!("{other:?}"),
    }
}
