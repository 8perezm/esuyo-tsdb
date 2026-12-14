//! `UPDATE` on the real pgwire server, over both query protocols
//! (UPDATE design §9): the extended-protocol case exercises
//! Parse/Bind/Describe with `$n` parameters in both WHERE and SET plus a
//! RETURNING projection (RowDescription must come from `prepare_typed`);
//! the simple-protocol case pins the `UPDATE n` command tag, including
//! `UPDATE 0`.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::Engine;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Config, NoTls, SimpleQueryMessage};

async fn setup(root: &Path) -> (Client, ServerHandle) {
    let engine = Arc::new(Engine::open(root).expect("open disk engine"));
    engine
        .execute("CREATE TABLE ur (ts TIMESTAMP, sym SYMBOL, n LONG, amt NUMERIC(10,2))")
        .expect("create");
    engine
        .execute(
            "INSERT INTO ur VALUES \
             ('2026-12-11 10:00:00', 'A', 1, 1.25), \
             ('2026-12-11 11:00:00', 'B', 2, 2.50), \
             ('2026-12-12 10:00:00', 'C', 3, 3.75)",
        )
        .expect("insert");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = start(engine, cfg).await.expect("start pg");
    let addr = server.local_addr();
    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, server)
}

#[tokio::test]
async fn extended_parameterized_update_returning_has_row_description() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (client, _server) = setup(dir.path()).await;

    // $1 in WHERE, $2 in SET: both must bind through the extended protocol.
    let stmt = client
        .prepare_typed(
            "UPDATE ur SET n = $2 WHERE n = $1 RETURNING ts, n, amt",
            &[Type::INT8, Type::INT8],
        )
        .await
        .expect("prepare parameterized UPDATE RETURNING");
    let cols = stmt.columns();
    assert_eq!(
        cols.iter().map(|c| c.name()).collect::<Vec<_>>(),
        vec!["ts", "n", "amt"],
        "RETURNING names in RowDescription"
    );
    assert_eq!(cols[0].type_().oid(), 1114, "ts is timestamp");
    assert_eq!(cols[1].type_().oid(), 20, "n is bigint");
    assert_eq!(cols[2].type_().oid(), 1700, "amt is numeric");

    let rows = client.query(&stmt, &[&2i64, &22i64]).await.expect("query");
    assert_eq!(rows.len(), 1, "exactly the one matched row updated");
    let n: i64 = rows[0].get(1);
    assert_eq!(n, 22, "RETURNING carries the post-update image");

    // No match: empty result, same description.
    let empty = client
        .query(&stmt, &[&999i64, &1i64])
        .await
        .expect("query no match");
    assert!(empty.is_empty());

    let left: Vec<i64> = client
        .query("SELECT n FROM ur ORDER BY n", &[])
        .await
        .expect("select")
        .into_iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(left, vec![1, 3, 22]);
}

#[tokio::test]
async fn simple_update_keeps_update_tag_and_returning_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (client, _server) = setup(dir.path()).await;

    let msgs = client
        .simple_query("UPDATE ur SET n = n * 10 WHERE n >= 2 RETURNING n")
        .await
        .expect("simple UPDATE RETURNING");
    let mut data = Vec::new();
    let mut complete = None;
    for msg in msgs {
        match msg {
            SimpleQueryMessage::Row(row) => data.push(row.get(0).unwrap_or_default().to_string()),
            SimpleQueryMessage::CommandComplete(n) => complete = Some(n),
            _ => {}
        }
    }
    assert_eq!(data, vec!["20", "30"]);
    assert_eq!(complete, Some(2), "CommandComplete renders UPDATE 2");

    // Zero matches still print the count (like INSERT/DELETE).
    let msgs = client
        .simple_query("UPDATE ur SET n = 0 WHERE n > 1000")
        .await
        .expect("simple UPDATE 0");
    let complete = msgs.into_iter().find_map(|m| match m {
        SimpleQueryMessage::CommandComplete(n) => Some(n),
        _ => None,
    });
    assert_eq!(complete, Some(0), "CommandComplete renders UPDATE 0");
}
