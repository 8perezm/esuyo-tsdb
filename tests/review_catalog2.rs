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

/// N2: `_pg_expandarray(indkey)` as a pgjdbc-style projection SRF must
/// expand a multi-column primary key into one row per key column with the
/// correct 1-based KEY_SEQ (not NULL, and not a cross product).
#[tokio::test(flavor = "multi_thread")]
async fn n2_pgjdbc_get_primary_keys_multicolumn() {
    let (client, _server) =
        start(&["CREATE TABLE mc (ts TIMESTAMP, a LONG, b SYMBOL, PRIMARY KEY (a, b))"]).await;
    let r = rows(
        &client,
        "SELECT a.attname AS COLUMN_NAME, \
            (information_schema._pg_expandarray(i.indkey)).n AS KEY_SEQ, \
            ci.relname AS PK_NAME \
         FROM pg_catalog.pg_class ct \
         JOIN pg_catalog.pg_attribute a ON (ct.oid = a.attrelid) \
         JOIN pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid) \
         JOIN pg_catalog.pg_index i ON (a.attrelid = i.indrelid) \
         JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid) \
         WHERE n.nspname='public' AND ct.relname='mc' AND i.indisprimary \
         ORDER BY 2",
    )
    .await;
    assert_eq!(r.len(), 2, "N2 PK rows: {r:?}");
    assert_eq!(r[0][0].as_deref(), Some("a"), "N2 col 1: {r:?}");
    assert_eq!(r[0][1].as_deref(), Some("1"), "N2 KEY_SEQ 1: {r:?}");
    assert_eq!(r[1][0].as_deref(), Some("b"), "N2 col 2: {r:?}");
    assert_eq!(r[1][1].as_deref(), Some("2"), "N2 KEY_SEQ 2: {r:?}");
}

/// N3: pgjdbc getIndexInfo's ORDINAL_POSITION from `_pg_expandarray` must be
/// a real 1-based ordinal; the same SRF inside `pg_get_indexdef` resolves.
#[tokio::test(flavor = "multi_thread")]
async fn n3_pgjdbc_get_index_info_ordinal() {
    let (client, _server) = start(&[
        "CREATE TABLE mi (ts TIMESTAMP, a LONG, sym SYMBOL, PRIMARY KEY (a, sym)) CLUSTER BY (sym)",
    ])
    .await;
    let r = rows(
        &client,
        "SELECT ci.relname AS INDEX_NAME, \
            (information_schema._pg_expandarray(i.indkey)).n AS ORDINAL_POSITION \
         FROM pg_catalog.pg_class ct \
         JOIN pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid) \
         JOIN pg_catalog.pg_index i ON (ct.oid = i.indrelid) \
         JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid) \
         WHERE n.nspname='public' AND ct.relname='mi' ORDER BY 2",
    )
    .await;
    let ords: Vec<&str> = r
        .iter()
        .map(|x| x[1].as_deref().unwrap_or("NULL"))
        .collect();
    assert_eq!(ords, vec!["1", "2"], "N3 ordinals: {r:?}");
}

/// SQLAlchemy key reflection over a two-column key via
/// `unnest(indkey) WITH ORDINALITY` returns both columns in order.
#[tokio::test(flavor = "multi_thread")]
async fn sqlalchemy_multicolumn_key_reflection() {
    let (client, _server) =
        start(&["CREATE TABLE sm (ts TIMESTAMP, a LONG, b SYMBOL, PRIMARY KEY (a, b))"]).await;
    let r = rows(
        &client,
        "SELECT a.attname, u.ordinality \
         FROM pg_index i \
         JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS u(attnum, ordinality) ON true \
         JOIN pg_attribute a ON (a.attrelid = i.indrelid AND a.attnum = u.attnum) \
         WHERE i.indrelid = (SELECT oid FROM pg_class WHERE relname='sm') \
         ORDER BY u.ordinality",
    )
    .await;
    assert_eq!(r.len(), 2, "SQLAlchemy multicol key rows: {r:?}");
    assert_eq!(r[0][0].as_deref(), Some("a"), "{r:?}");
    assert_eq!(r[1][0].as_deref(), Some("b"), "{r:?}");
}

/// SQLAlchemy 2.x `get_pk_constraint` reflection uses TWO row-dependent
/// projection SRFs in one subquery — `unnest(pg_index.indkey)` and
/// `generate_subscripts(pg_index.indkey, 1)` — which PostgreSQL zips. The
/// resulting `array_agg(attname ORDER BY ord)` must list both key columns in
/// order. This is the verbatim shape (minus unused description/opts columns)
/// emitted by SQLAlchemy's `_constraint_query`.
#[tokio::test(flavor = "multi_thread")]
async fn sqlalchemy_get_pk_constraint_projection_srfs() {
    let (client, _server) =
        start(&["CREATE TABLE sa_refl (ts TIMESTAMP, a LONG, b SYMBOL, PRIMARY KEY (a, b))"]).await;
    let r = rows(
        &client,
        "SELECT attr.conrelid, \
            array_agg(CAST(attr.attname AS TEXT) ORDER BY attr.ord) AS cols, \
            attr.conname \
         FROM ( \
           SELECT con.conrelid AS conrelid, con.conname AS conname, \
                  con.ord AS ord, pg_catalog.pg_attribute.attname AS attname \
           FROM pg_catalog.pg_attribute \
           JOIN ( \
             SELECT pg_catalog.pg_constraint.conrelid AS conrelid, \
                    pg_catalog.pg_constraint.conname AS conname, \
                    unnest(pg_catalog.pg_index.indkey) AS attnum, \
                    generate_subscripts(pg_catalog.pg_index.indkey, 1) AS ord \
             FROM pg_catalog.pg_constraint \
             JOIN pg_catalog.pg_index \
               ON pg_catalog.pg_constraint.conindid = pg_catalog.pg_index.indexrelid \
             WHERE pg_catalog.pg_constraint.contype = 'p' \
               AND pg_catalog.pg_constraint.conrelid IN ( \
                 SELECT oid FROM pg_catalog.pg_class WHERE relname = 'sa_refl' \
               ) \
           ) AS con \
             ON pg_catalog.pg_attribute.attnum = con.attnum \
            AND pg_catalog.pg_attribute.attrelid = con.conrelid \
         ) AS attr \
         GROUP BY attr.conrelid, attr.conname \
         ORDER BY attr.conrelid, attr.conname",
    )
    .await;
    assert_eq!(r.len(), 1, "SQLAlchemy PK reflection rows: {r:?}");
    assert_eq!(r[0][1].as_deref(), Some("{a,b}"), "PK cols in order: {r:?}");
    assert!(r[0][2].as_deref().is_some(), "PK constraint name: {r:?}");

    // SQLAlchemy reads pg_index.indnkeyatts (PG11+) to decide which reflected
    // columns are key columns vs INCLUDE columns; without it the whole key
    // lands in postgresql_include and constrained_columns is empty.
    let r = rows(
        &client,
        "SELECT i.indnkeyatts, i.indnullsnotdistinct \
         FROM pg_index i \
         WHERE i.indrelid = (SELECT oid FROM pg_class WHERE relname = 'sa_refl')",
    )
    .await;
    assert_eq!(r[0][0].as_deref(), Some("2"), "indnkeyatts: {r:?}");
    assert!(r[0][1].as_deref().is_some(), "indnullsnotdistinct: {r:?}");

    // Edge case: a single-column key still expands to exactly one row, and
    // the zipped SRFs must not produce a NULL/empty cols value.
    client
        .simple_query("CREATE TABLE sa_refl_one (ts TIMESTAMP, id LONG PRIMARY KEY)")
        .await
        .unwrap();
    let r = rows(
        &client,
        "SELECT array_agg(CAST(attr.attname AS TEXT) ORDER BY attr.ord) AS cols \
         FROM ( \
           SELECT con.conrelid AS conrelid, con.ord AS ord, \
                  pg_catalog.pg_attribute.attname AS attname \
           FROM pg_catalog.pg_attribute \
           JOIN ( \
             SELECT pg_catalog.pg_constraint.conrelid AS conrelid, \
                    unnest(pg_catalog.pg_index.indkey) AS attnum, \
                    generate_subscripts(pg_catalog.pg_index.indkey, 1) AS ord \
             FROM pg_catalog.pg_constraint \
             JOIN pg_catalog.pg_index \
               ON pg_catalog.pg_constraint.conindid = pg_catalog.pg_index.indexrelid \
             WHERE pg_catalog.pg_constraint.contype = 'p' \
               AND pg_catalog.pg_constraint.conrelid IN ( \
                 SELECT oid FROM pg_catalog.pg_class WHERE relname = 'sa_refl_one' \
               ) \
           ) AS con \
             ON pg_catalog.pg_attribute.attnum = con.attnum \
            AND pg_catalog.pg_attribute.attrelid = con.conrelid \
         ) AS attr",
    )
    .await;
    assert_eq!(r[0][0].as_deref(), Some("{id}"), "single-col PK: {r:?}");
}

/// N8: `array_agg(...) FILTER (WHERE ...)` excludes rejected rows entirely
/// (without inserting NULL elements), including genuine NULL inputs.
#[tokio::test(flavor = "multi_thread")]
async fn n8_array_agg_filter() {
    let (client, _server) = start(&["CREATE TABLE n8 (v LONG)"]).await;
    client
        .simple_query("INSERT INTO n8 VALUES (1),(2),(3),(NULL)")
        .await
        .unwrap();
    let r = rows(&client, "SELECT array_agg(v) FILTER (WHERE v>1) FROM n8").await;
    assert_eq!(r[0][0].as_deref(), Some("{2,3}"), "N8 filter: {r:?}");
    let r = rows(&client, "SELECT array_agg(v) FILTER (WHERE v>9) FROM n8").await;
    assert!(r[0][0].is_none(), "N8 empty filter must be NULL: {r:?}");
    // Genuine NULLs are kept when the filter passes them.
    let r = rows(
        &client,
        "SELECT array_agg(v) FILTER (WHERE v IS NULL) FROM n8",
    )
    .await;
    assert_eq!(r[0][0].as_deref(), Some("{NULL}"), "N8 NULL kept: {r:?}");
}

/// N9: inline ORDER BY in json_agg/jsonb_agg and window array_agg forms.
#[tokio::test(flavor = "multi_thread")]
async fn n9_ordered_json_and_window_array_agg() {
    let (client, _server) = start(&["CREATE TABLE n9 (v LONG)"]).await;
    client
        .simple_query("INSERT INTO n9 VALUES (3),(1),(2)")
        .await
        .unwrap();
    let r = rows(&client, "SELECT json_agg(v ORDER BY v) FROM n9").await;
    assert_eq!(
        r[0][0].as_deref(),
        Some("[1, 2, 3]"),
        "json_agg ORDER: {r:?}"
    );
    let r = rows(&client, "SELECT jsonb_agg(v ORDER BY v DESC) FROM n9").await;
    assert_eq!(
        r[0][0].as_deref(),
        Some("[3, 2, 1]"),
        "jsonb_agg ORDER: {r:?}"
    );
    let r = rows(&client, "SELECT array_agg(v) OVER (ORDER BY v) FROM n9").await;
    // `simple_query` returns rows in scan order, not window order, so
    // compare the set of frame results.
    let frames: std::collections::BTreeSet<String> =
        r.iter().map(|x| x[0].clone().unwrap_or_default()).collect();
    let want: std::collections::BTreeSet<String> = ["{1}", "{1,2}", "{1,2,3}"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert_eq!(frames, want, "window array_agg cumulative: {r:?}");
    let r = rows(
        &client,
        "SELECT array_agg(v ORDER BY v DESC) OVER () FROM n9",
    )
    .await;
    for row in &r {
        assert_eq!(
            row[0].as_deref(),
            Some("{3,2,1}"),
            "array_agg ORDER OVER: {r:?}"
        );
    }
}

/// N14: renaming a keyed table preserves the generated PK constraint name.
#[tokio::test(flavor = "multi_thread")]
async fn n14_rename_keeps_pk_constraint_name() {
    let (client, _server) = start(&["CREATE TABLE kr (id LONG PRIMARY KEY)"]).await;
    client
        .simple_query("ALTER TABLE kr RENAME TO kr_renamed")
        .await
        .unwrap();
    let r = rows(
        &client,
        // contype 'p': PG 18 also catalogues a separate NOT NULL
        // constraint row for the PK column (kk_id_not_null style);
        // this checks the PK constraint name specifically.
        "SELECT conname FROM pg_constraint WHERE conrelid = \
         (SELECT oid FROM pg_class WHERE relname='kr_renamed') AND contype='p'",
    )
    .await;
    assert_eq!(flat(&r), vec!["kr_pkey"], "N14 constraint name: {r:?}");
}

/// asyncpg resolves these builtin types from pg_type at connect time.
#[tokio::test(flavor = "multi_thread")]
async fn asyncpg_pg_type_rows_present() {
    let (client, _server) = start(&[]).await;
    let cases = [
        ("char", 18, 0),
        ("int2vector", 22, 21),
        ("_int2", 1005, 21),
        ("oidvector", 30, 26),
        ("_oid", 1028, 26),
        ("inet", 869, 0),
        // OID 705 (unknown): bare `SELECT ?` results carry it; pgjdbc
        // TypeInfoCache NPEs when pg_type has no 705 row (tz9 F3).
        ("unknown", 705, 0),
        ("bytea", 17, 0),
        ("_bytea", 1001, 17),
    ];
    for (name, oid, elem) in cases {
        let r = rows(
            &client,
            &format!("SELECT oid,typelem FROM pg_type WHERE typname='{name}'"),
        )
        .await;
        let oid_s = oid.to_string();
        let elem_s = elem.to_string();
        assert_eq!(r.len(), 1, "pg_type row for {name}: {r:?}");
        assert_eq!(
            r[0][0].as_deref(),
            Some(oid_s.as_str()),
            "{name} oid: {r:?}"
        );
        assert_eq!(
            r[0][1].as_deref(),
            Some(elem_s.as_str()),
            "{name} typelem: {r:?}"
        );
    }
}

/// F1 (review-constraints4): a secondary UNIQUE index created with
/// CREATE UNIQUE INDEX must appear in pg_index/pg_class reflection
/// alongside the PK index, mirroring pgjdbc getIndexInfo's join.
#[tokio::test(flavor = "multi_thread")]
async fn f1_secondary_unique_index_reflected() {
    let (client, _server) = start(&[
        "CREATE TABLE f1t (ts TIMESTAMP, id LONG, code LONG, val LONG, PRIMARY KEY (id))",
        "CREATE UNIQUE INDEX f1t_code_key ON f1t (code)",
    ])
    .await;
    let r = rows(
        &client,
        "SELECT ic.relname FROM pg_index i \
         JOIN pg_class t ON t.oid = i.indrelid \
         JOIN pg_class ic ON ic.oid = i.indexrelid \
         WHERE t.relname = 'f1t' AND ic.relkind = 'i' ORDER BY 1",
    )
    .await;
    assert_eq!(
        flat(&r),
        vec!["f1t_code_key", "f1t_pkey"],
        "F1 indexes for f1t: {r:?}"
    );
    // The unique index must report indisunique=true, indisprimary=false.
    let r = rows(
        &client,
        "SELECT i.indisunique, i.indisprimary FROM pg_index i \
         JOIN pg_class ic ON ic.oid = i.indexrelid \
         WHERE ic.relname = 'f1t_code_key'",
    )
    .await;
    assert_eq!(r.len(), 1, "F1 unique index row: {r:?}");
    assert_eq!(r[0][0].as_deref(), Some("t"), "indisunique: {r:?}");
    assert_eq!(r[0][1].as_deref(), Some("f"), "indisprimary: {r:?}");
    // pgjdbc getIndexInfo expands indkey via _pg_expandarray for every
    // index; the secondary index must survive that expansion (its key
    // column `code` is attnum 3) and report indnkeyatts like the
    // constraint-backed rows.
    let r = rows(
        &client,
        "SELECT ic.relname, \
         (information_schema._pg_expandarray(i.indkey)).n, \
         (information_schema._pg_expandarray(i.indkey)).x, \
         i.indnkeyatts, i.indnullsnotdistinct \
         FROM pg_index i \
         JOIN pg_class t ON t.oid = i.indrelid \
         JOIN pg_class ic ON ic.oid = i.indexrelid \
         WHERE t.relname = 'f1t' ORDER BY 1",
    )
    .await;
    assert_eq!(
        r,
        vec![
            vec![
                Some("f1t_code_key".to_string()),
                Some("1".to_string()),
                Some("3".to_string()),
                Some("1".to_string()),
                Some("f".to_string())
            ],
            vec![
                Some("f1t_pkey".to_string()),
                Some("1".to_string()),
                Some("2".to_string()),
                Some("1".to_string()),
                Some("f".to_string())
            ],
        ],
        "F1 expandarray rows: {r:?}"
    );
}

/// N16: rolled-back DML keeps the cumulative counters but must not leave
/// `n_live_tup` overstating the (empty) table.
///
/// Merge note (catalog5): main's transactional staging publishes rows
/// (and their stat counters) only at COMMIT, so a rolled-back block
/// counts nothing at all — verified identical (0,0,0,0) on pristine
/// main. The merge keeps main's behaviour, so the counters are all
/// zero here; the `n_live_tup == 0` invariant is unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn n16_rollback_live_tup_zero() {
    let (client, _server) = start(&["CREATE TABLE rb (ts TIMESTAMP, v LONG)"]).await;
    for sql in [
        "BEGIN",
        "INSERT INTO rb VALUES ('2026-12-11 10:00:00',1),('2026-12-11 10:01:00',2)",
        "UPDATE rb SET v=9 WHERE v=1",
        "DELETE FROM rb WHERE v=2",
        "ROLLBACK",
    ] {
        client.simple_query(sql).await.unwrap();
    }
    let r = rows(
        &client,
        "SELECT n_tup_ins,n_tup_upd,n_tup_del,n_live_tup FROM pg_stat_user_tables WHERE relname='rb'",
    )
    .await;
    assert_eq!(
        flat(&r),
        vec!["0", "0", "0", "0"],
        "N16 rolled-back stats (main staging semantics): {r:?}"
    );
}

/// review-tz2 N8: `pg_type` must publish every common temporal / array / JSON
/// type with its real PostgreSQL oid, typlen, typcategory, typelem and
/// typarray. pgjdbc resolves type names (N10) and asyncpg array codecs from
/// exactly these rows.
#[tokio::test(flavor = "multi_thread")]
async fn tz_n8_pg_type_temporal_and_array_rows() {
    let (client, _server) = start(&[]).await;
    // oid, typname, typlen, typcategory, typelem, typarray
    let want: &[(i64, &str, &str, &str, &str, &str)] = &[
        (1082, "date", "4", "D", "0", "1182"),
        (1083, "time", "8", "D", "0", "1183"),
        (1114, "timestamp", "8", "D", "0", "1115"),
        (1184, "timestamptz", "8", "D", "0", "1185"),
        (1186, "interval", "16", "T", "0", "1187"),
        (1266, "timetz", "12", "D", "0", "1270"),
        (1182, "_date", "-1", "A", "1082", "0"),
        (1183, "_time", "-1", "A", "1083", "0"),
        (1115, "_timestamp", "-1", "A", "1114", "0"),
        (1185, "_timestamptz", "-1", "A", "1184", "0"),
        (1187, "_interval", "-1", "A", "1186", "0"),
        (1270, "_timetz", "-1", "A", "1266", "0"),
        (1009, "_text", "-1", "A", "25", "0"),
        (114, "json", "-1", "U", "0", "199"),
        (3802, "jsonb", "-1", "U", "0", "3807"),
        (199, "_json", "-1", "A", "114", "0"),
        (3807, "_jsonb", "-1", "A", "3802", "0"),
    ];
    let r = rows(
        &client,
        "SELECT oid, typname, typlen, typcategory, typelem, typarray FROM pg_type \
         WHERE oid IN (1082,1083,1114,1184,1186,1266,1182,1183,1115,1185,1187,1270,1009,114,3802,199,3807) \
         ORDER BY oid",
    )
    .await;
    assert_eq!(r.len(), want.len(), "pg_type temporal rows: {r:?}");
    let by_oid: std::collections::HashMap<i64, &Vec<Option<String>>> = r
        .iter()
        .map(|row| (row[0].as_deref().unwrap().parse::<i64>().unwrap(), row))
        .collect();
    for (oid, name, len, cat, elem, array) in want.iter().copied() {
        let row = by_oid[&oid];
        assert_eq!(row[1].as_deref(), Some(name), "typname for {oid}: {row:?}");
        assert_eq!(row[2].as_deref(), Some(len), "typlen for {oid}: {row:?}");
        assert_eq!(
            row[3].as_deref(),
            Some(cat),
            "typcategory for {oid}: {row:?}"
        );
        assert_eq!(row[4].as_deref(), Some(elem), "typelem for {oid}: {row:?}");
        assert_eq!(
            row[5].as_deref(),
            Some(array),
            "typarray for {oid}: {row:?}"
        );
    }
    // N10: pgjdbc looks up the type name by oid; these must not be NULL.
    for (oid, name) in [(1186i64, "interval"), (1114, "timestamp"), (1082, "date")] {
        let r = rows(
            &client,
            &format!("SELECT typname FROM pg_type WHERE oid = {oid}"),
        )
        .await;
        assert_eq!(
            r[0][0].as_deref(),
            Some(name),
            "pgTypeName for {oid}: {r:?}"
        );
    }
}

/// review-tz2 N9: clients that send no parameter OID hints (asyncpg) must get
/// a typed ParameterDescription rather than OID 705. Casts and comparisons
/// against typed columns are unambiguous; context-free placeholders stay
/// unknown and explicit client hints are never overwritten.
#[tokio::test(flavor = "multi_thread")]
async fn tz_n9_parameter_type_inference() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE tzp (ts TIMESTAMPTZ, d DATE, tm TIME, sym SYMBOL)")
        .expect("create");
    for (sql, want) in [
        ("SELECT $1::timestamptz", Some(1184)),
        ("SELECT $1::date", Some(1082)),
        ("SELECT $1::time", Some(1083)),
        ("SELECT $1::interval", Some(1186)),
        ("SELECT sym FROM tzp WHERE ts >= $1", Some(1184)),
    ] {
        let p = engine
            .prepare(sql)
            .unwrap_or_else(|e| panic!("prepare {sql}: {e}"));
        assert_eq!(p.param_types, vec![want], "{sql}: {p:?}");
    }
    // review-catalog3 R2: DATE/TIME column comparisons now infer their real
    // declared OIDs (1082/1083) instead of leaving the parameter unknown.
    for (sql, want) in [
        ("SELECT sym FROM tzp WHERE d = $1", Some(1082)),
        ("SELECT sym FROM tzp WHERE tm = $1", Some(1083)),
    ] {
        let p = engine
            .prepare(sql)
            .unwrap_or_else(|e| panic!("prepare {sql}: {e}"));
        assert_eq!(p.param_types, vec![want], "{sql}: {p:?}");
    }
    // Edge: no inferrable context stays unknown.
    let p = engine
        .prepare("SELECT $1")
        .unwrap_or_else(|e| panic!("prepare $1: {e}"));
    assert_eq!(p.param_types, vec![None], "SELECT $1: {p:?}");
    // Edge: an explicit client hint wins over inference.
    let p = engine
        .prepare_typed("SELECT sym FROM tzp WHERE ts >= $1", &[Some(1114)])
        .expect("prepare hinted");
    assert_eq!(p.param_types, vec![Some(1114)], "explicit hint: {p:?}");
    // catalog8 4c: OID 0 means "unspecified" in the wire protocol
    // (pgjdbc sends a 0 slot per parameter at Parse); it must not
    // block inference, or pgjdbc encodes setDate values as
    // timestamp text that DATE columns reject.
    let p = engine
        .prepare_typed("INSERT INTO tzp (d) VALUES ($1)", &[Some(0)])
        .expect("prepare zero-hint insert");
    assert_eq!(p.param_types, vec![Some(1082)], "zero hint insert: {p:?}");
    let p = engine
        .prepare_typed("SELECT sym FROM tzp WHERE d = $1", &[Some(0)])
        .expect("prepare zero-hint comparison");
    assert_eq!(
        p.param_types,
        vec![Some(1082)],
        "zero hint comparison: {p:?}"
    );
}
