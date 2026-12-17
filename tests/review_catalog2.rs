//! Regression tests for the real-client re-review (docs/review-catalog2.md).
//!
//! Every query is the verbatim minimal repro from N1–N16/D7. They run
//! against the in-process pgwire server with a tokio-postgres client so the
//! planned + executed statement, the catalog rows and Describe all
//! participate. These tests fail on the pre-fix build and pass after it.
#![cfg(feature = "server")]

use std::sync::Arc;

use esuyo_tsdb::pg::{AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::Engine;
use tokio_postgres::{Client, Config, NoTls};

async fn start(setup: &[&str]) -> (Client, ServerHandle) {
    let engine = Arc::new(Engine::in_memory());
    for sql in setup {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("setup {sql:?}: {e}"));
    }
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg).await.expect("start");
    let addr = server.local_addr();
    let mut ccfg = Config::new();
    ccfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo")
        .application_name("review_catalog2");
    let (client, connection) = ccfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, server)
}

async fn rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let msgs = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {e:?}\nSQL:\n{sql}"));
    msgs.into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).map(str::to_string)).collect())
            }
            _ => None,
        })
        .collect()
}

fn flat(r: &[Vec<Option<String>>]) -> Vec<String> {
    r.iter()
        .flat_map(|row| row.iter().map(|v| v.clone().unwrap_or_default()))
        .collect()
}

/// N1: psycopg/SQLAlchemy's type introspection query cannot connect without
/// to_regtype(). Exact minimal repro from the review.
#[tokio::test(flavor = "multi_thread")]
async fn n1_to_regtype_connect_query() {
    let (client, _server) = start(&[]).await;
    let r = rows(
        &client,
        "SELECT oid FROM pg_type WHERE oid=to_regtype('text')",
    )
    .await;
    assert_eq!(flat(&r), vec!["25"], "to_regtype('text'): {r:?}");
    let r = rows(
        &client,
        "SELECT oid FROM pg_type WHERE oid=to_regtype('int4')",
    )
    .await;
    assert_eq!(flat(&r), vec!["23"], "to_regtype('int4'): {r:?}");
    // Unknown names resolve to NULL, as PostgreSQL's to_regtype does.
    let r = rows(&client, "SELECT to_regtype('no_such_type_xyz') IS NULL").await;
    assert_eq!(flat(&r), vec!["t"], "unknown type must be NULL: {r:?}");
}

/// N4: PRIMARY KEY columns are NOT NULL in pg_attribute and
/// information_schema.columns (real psql \d and SQLAlchemy reflection).
#[tokio::test(flavor = "multi_thread")]
async fn n4_primary_key_is_not_null() {
    let (client, _server) = start(&["CREATE TABLE nn (ts TIMESTAMP, id LONG PRIMARY KEY)"]).await;
    let r = rows(
        &client,
        "SELECT attname,attnotnull FROM pg_attribute WHERE attrelid=(SELECT oid FROM pg_class WHERE relname='nn') AND attnum>0 ORDER BY attnum",
    )
    .await;
    assert_eq!(r.len(), 2, "{r:?}");
    assert_eq!(r[0][1].as_deref(), Some("f"), "ts nullable: {r:?}");
    assert_eq!(r[1][1].as_deref(), Some("t"), "id NOT NULL: {r:?}");
    let r = rows(
        &client,
        "SELECT column_name,is_nullable FROM information_schema.columns WHERE table_name='nn' ORDER BY ordinal_position",
    )
    .await;
    assert_eq!(r[0][1].as_deref(), Some("YES"));
    assert_eq!(r[1][1].as_deref(), Some("NO"));
}

/// N5: format_type(oid, typmod) keeps NUMERIC precision/scale.
#[tokio::test(flavor = "multi_thread")]
async fn n5_format_type_numeric_typmod() {
    let (client, _server) = start(&["CREATE TABLE ft (a NUMERIC(10,2), b NUMERIC(8))"]).await;
    let r = rows(
        &client,
        "SELECT attname,format_type(atttypid,atttypmod) FROM pg_attribute WHERE attrelid=(SELECT oid FROM pg_class WHERE relname='ft') AND attnum>0 ORDER BY attnum",
    )
    .await;
    assert_eq!(r[0][1].as_deref(), Some("numeric(10,2)"), "{r:?}");
    assert_eq!(r[1][1].as_deref(), Some("numeric(8)"), "{r:?}");
}

/// N6: a view's output columns appear in pg_attribute and
/// information_schema.columns (psql \d vw / JDBC getColumns).
#[tokio::test(flavor = "multi_thread")]
async fn n6_view_columns_reflected() {
    let (client, _server) = start(&[
        "CREATE TABLE vb2 (ts TIMESTAMP, v LONG, s SYMBOL)",
        "CREATE VIEW vw2 AS SELECT ts,v FROM vb2",
    ])
    .await;
    let r = rows(
        &client,
        "SELECT attname FROM pg_attribute WHERE attrelid=(SELECT oid FROM pg_class WHERE relname='vw2') AND attnum>0 ORDER BY attnum",
    )
    .await;
    assert_eq!(flat(&r), vec!["ts", "v"], "pg_attribute view cols: {r:?}");
    let r = rows(
        &client,
        "SELECT column_name FROM information_schema.columns WHERE table_name='vw2' ORDER BY ordinal_position",
    )
    .await;
    assert_eq!(flat(&r), vec!["ts", "v"], "info_schema view cols: {r:?}");
}

/// N7: DESC NULLS FIRST/LAST inside an ordered aggregate is not inverted.
#[tokio::test(flavor = "multi_thread")]
async fn n7_ordered_aggregate_desc_nulls() {
    let (client, _server) = start(&["CREATE TABLE n7 (v LONG)"]).await;
    client
        .simple_query("INSERT INTO n7 VALUES (1),(3),(NULL),(2)")
        .await
        .unwrap();
    let r = rows(
        &client,
        "SELECT array_agg(v ORDER BY v DESC NULLS FIRST) FROM n7",
    )
    .await;
    assert_eq!(flat(&r), vec!["{NULL,3,2,1}"], "DESC NULLS FIRST: {r:?}");
    let r = rows(
        &client,
        "SELECT array_agg(v ORDER BY v DESC NULLS LAST) FROM n7",
    )
    .await;
    assert_eq!(flat(&r), vec!["{3,2,1,NULL}"], "DESC NULLS LAST: {r:?}");
}

/// N10: unnest(...) WITH ORDINALITY emits rows in natural array order.
#[tokio::test(flavor = "multi_thread")]
async fn n10_unnest_ordinality_order() {
    let (client, _server) = start(&[]).await;
    let r = rows(
        &client,
        "SELECT x,ord FROM unnest(ARRAY['a','b','c']) WITH ORDINALITY AS t(x,ord)",
    )
    .await;
    assert_eq!(
        r.iter()
            .map(|row| (row[0].as_deref(), row[1].as_deref()))
            .collect::<Vec<_>>(),
        vec![
            (Some("a"), Some("1")),
            (Some("b"), Some("2")),
            (Some("c"), Some("3"))
        ],
        "natural order: {r:?}"
    );
}

/// N13: standard column constraints in DDL are accepted — except
/// REFERENCES / FOREIGN KEY, which this engine deliberately
/// refuses with 0A000 instead of silently accepting (documented
/// deviation; PG accepts and enforces it).
#[tokio::test(flavor = "multi_thread")]
async fn n13_column_constraints_accepted() {
    let (client, _server) = start(&[]).await;
    client
        .simple_query("CREATE TABLE px (ts TIMESTAMP NOT NULL, id LONG)")
        .await
        .expect("CREATE TABLE with NOT NULL");
    client
        .simple_query("ALTER TABLE px ALTER COLUMN ts SET NOT NULL")
        .await
        .expect("ALTER COLUMN SET NOT NULL");
    let err = client
        .simple_query("CREATE TABLE px2 (ts TIMESTAMP NOT NULL, id LONG REFERENCES px2(id))")
        .await
        .expect_err("REFERENCES must be refused with 0A000, not silently accepted");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("REFERENCES"),
        "refusal names REFERENCES: {msg}"
    );
}

/// N15: a table with a PK reports relhasindex = true (psql \d+).
#[tokio::test(flavor = "multi_thread")]
async fn n15_relhasindex() {
    let (client, _server) = start(&[
        "CREATE TABLE ix (ts TIMESTAMP, id LONG PRIMARY KEY)",
        "CREATE TABLE noix (ts TIMESTAMP, v LONG)",
    ])
    .await;
    let r = rows(
        &client,
        "SELECT relname,relhasindex FROM pg_class WHERE relname IN ('ix','noix') ORDER BY relname",
    )
    .await;
    assert_eq!(r.len(), 2, "{r:?}");
    let got: std::collections::HashMap<_, _> = r
        .iter()
        .map(|row| {
            (
                row[0].as_deref().unwrap_or(""),
                row[1].as_deref().unwrap_or(""),
            )
        })
        .collect();
    assert_eq!(got.get("ix"), Some(&"t"), "{r:?}");
    assert_eq!(got.get("noix"), Some(&"f"), "{r:?}");
}

/// D7: Describe/RowDescription OIDs of catalog columns. Uses a real
/// prepared statement so the wire type OID (not just the value) is checked.
#[tokio::test(flavor = "multi_thread")]
async fn d7_catalog_describe_oids() {
    let (client, _server) = start(&[]).await;
    let stmt = client
        .prepare("SELECT oid, relname, relhasindex FROM pg_catalog.pg_class WHERE false")
        .await
        .expect("prepare");
    let oids: Vec<u32> = stmt.columns().iter().map(|c| c.type_().oid()).collect();
    assert_eq!(oids, vec![26, 19, 16], "pg_class OIDs: {oids:?}");

    let stmt = client
        .prepare("SELECT ordinal_position, column_name, numeric_precision FROM information_schema.columns WHERE false")
        .await
        .expect("prepare");
    let oids: Vec<u32> = stmt.columns().iter().map(|c| c.type_().oid()).collect();
    assert_eq!(oids, vec![23, 19, 23], "info_schema.columns OIDs: {oids:?}");

    let stmt = client
        .prepare("SELECT relkind, relpersistence FROM pg_catalog.pg_class WHERE false")
        .await
        .expect("prepare");
    let oids: Vec<u32> = stmt.columns().iter().map(|c| c.type_().oid()).collect();
    assert_eq!(oids, vec![18, 18], "pg_class \"char\" OIDs: {oids:?}");
}

/// D7 binary results: clients like asyncpg ignore the RowDescription format
/// and request binary for any OID they have a binary codec for (oid 26). The
/// engine must emit a real 4-byte binary oid — not text "25" or an 8-byte
/// int8 — so the value decodes. `name` (19) binary is raw bytes. tokio-postgres
/// always requests binary for typed columns, so it exercises the same path.
#[tokio::test(flavor = "multi_thread")]
async fn d7_binary_catalog_decode() {
    let (client, _server) = start(&[]).await;
    let row = client
        .query_one(
            "SELECT oid, typname FROM pg_catalog.pg_type WHERE typname = 'text'",
            &[],
        )
        .await
        .expect("binary oid/name query");
    assert_eq!(row.get::<_, u32>(0), 25, "oid decodes as binary uint4");
    assert_eq!(
        row.get::<_, String>(1),
        "text",
        "name decodes from binary bytes"
    );
}

/// SQLAlchemy reflection issues `generate_subscripts(indkey, 1)` in a SELECT
/// target list beside `unnest(indkey)`. It used to fail with "unsupported
/// SQL: function generate_subscripts", blocking Inspector reflection. The
/// first-subscript stub makes single-column key reflection work.
#[tokio::test(flavor = "multi_thread")]
async fn generate_subscripts_projection_stub() {
    let (client, _server) = start(&[]).await;
    let r = rows(&client, "SELECT generate_subscripts('{5,6,7}', 1)").await;
    assert_eq!(flat(&r), vec!["1"], "first subscript: {r:?}");
    // SQLAlchemy's shape: unnest + generate_subscripts in one projection.
    let r = rows(
        &client,
        "SELECT unnest('{5,6,7}'), generate_subscripts('{5,6,7}', 1)",
    )
    .await;
    assert_eq!(r.len(), 3, "unnest expands to three rows: {r:?}");
    assert!(
        r.iter().all(|row| row[1].as_deref() == Some("1")),
        "ordinality stub is 1 for every row: {r:?}"
    );
}

/// SQLAlchemy `get_pk_constraint`/`get_indexes` join `pg_attribute.attnum`
/// (integer) against `unnest(indkey)`. The unnest stub must return integers
/// for numeric key vectors so that join type-checks and yields the key column.
#[tokio::test(flavor = "multi_thread")]
async fn sqlalchemy_key_reflection_join() {
    let (client, _server) = start(&["CREATE TABLE sa (id LONG PRIMARY KEY, v SYMBOL)"]).await;
    let r = rows(
        &client,
        "SELECT a.attname FROM pg_index i, pg_attribute a \
         WHERE a.attrelid = i.indrelid AND a.attnum = unnest(i.indkey) \
           AND i.indrelid = (SELECT oid FROM pg_class WHERE relname='sa') \
           AND i.indisprimary",
    )
    .await;
    assert_eq!(flat(&r), vec!["id"], "SQLAlchemy PK reflection join: {r:?}");
}
