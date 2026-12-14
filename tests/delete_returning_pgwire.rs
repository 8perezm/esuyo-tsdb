//! `DELETE ... RETURNING` on the real pgwire server, over both query
//! protocols. The extended-protocol case is the regression for the
//! "DataRow without prior RowDescription" failure: Describe derives the
//! portal/statement RowDescription from `prepare_typed`, which must
//! report the RETURNING projection's columns and types.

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
        .execute("CREATE TABLE dr (ts TIMESTAMP, sym SYMBOL, n LONG, amt NUMERIC(10,2))")
        .expect("create");
    engine
        .execute(
            "INSERT INTO dr VALUES \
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
async fn extended_parameterized_delete_returning_has_row_description() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (client, _server) = setup(dir.path()).await;

    // `prepare` sends Parse + Describe(statement); `query` sends
    // Bind + Describe(portal) + Execute. Both descriptions must carry
    // the RETURNING projection, not NoData.
    let stmt = client
        .prepare_typed(
            "DELETE FROM dr WHERE n = $1 RETURNING ts, n, n * 2 AS dbl, amt",
            &[Type::INT8],
        )
        .await
        .expect("prepare parameterized DELETE RETURNING");
    let cols = stmt.columns();
    assert_eq!(
        cols.iter().map(|c| c.name()).collect::<Vec<_>>(),
        vec!["ts", "n", "dbl", "amt"],
        "RETURNING names/aliases in RowDescription"
    );
    assert_eq!(cols[0].type_().oid(), 1114, "ts is timestamp");
    assert_eq!(cols[1].type_().oid(), 20, "n is bigint");
    assert_eq!(cols[2].type_().oid(), 20, "n * 2 is bigint");
    assert_eq!(cols[3].type_().oid(), 1700, "amt is numeric");

    let rows = client.query(&stmt, &[&2i64]).await.expect("query");
    assert_eq!(rows.len(), 1, "exactly the one matched row deleted");
    let n: i64 = rows[0].get(1);
    let dbl: i64 = rows[0].get(2);
    assert_eq!((n, dbl), (2, 4));

    // No match still returns an empty, correctly-described result.
    let empty = client
        .query(&stmt, &[&999i64])
        .await
        .expect("query no match");
    assert!(empty.is_empty());

    // The matched row is really gone; the other two survive.
    let left: Vec<i64> = client
        .query("SELECT n FROM dr ORDER BY n", &[])
        .await
        .expect("select")
        .into_iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(left, vec![1, 3]);
}

#[tokio::test]
async fn simple_delete_returning_keeps_delete_tag_and_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (client, _server) = setup(dir.path()).await;

    let msgs = client
        .simple_query("DELETE FROM dr WHERE n >= 2 RETURNING n, n * 2 AS dbl")
        .await
        .expect("simple DELETE RETURNING");
    let mut data = Vec::new();
    let mut complete = None;
    for msg in msgs {
        match msg {
            SimpleQueryMessage::Row(row) => data.push((
                row.get(0).unwrap_or_default().to_string(),
                row.get(1).unwrap_or_default().to_string(),
            )),
            SimpleQueryMessage::CommandComplete(n) => complete = Some(n),
            _ => {}
        }
    }
    assert_eq!(
        data,
        vec![
            ("2".to_string(), "4".to_string()),
            ("3".to_string(), "6".to_string())
        ]
    );
    assert_eq!(complete, Some(2), "CommandComplete renders DELETE 2");
}
