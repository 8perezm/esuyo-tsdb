//! Regression tests for docs/review-catalog3.md fixes (R1-R8, M3, M6).
//!
//! These run against the in-process pgwire server with a tokio-postgres
//! client, so parsing, rewriting, planning, execution and Describe all
//! participate.
#![cfg(feature = "server")]

use std::sync::Arc;

use esuyo_tsdb::pg::{AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{Engine, Value};
use tokio_postgres::types::Type;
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
        .application_name("review_catalog4");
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

/// R1: declared SQL types (TEXT / VARCHAR(n) / INTEGER) are preserved in
/// pg_attribute + format_type, not flattened to legacy text/bigint.
#[tokio::test(flavor = "multi_thread")]
async fn r1_declared_types_in_catalog() {
    let (client, _server) = start(&["CREATE TABLE ty (a TEXT, b VARCHAR(5), c INTEGER)"]).await;
    let r = rows(
        &client,
        "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute \
         WHERE attrelid=(SELECT oid FROM pg_class WHERE relname='ty') AND attnum>0 \
         ORDER BY attnum",
    )
    .await;
    assert_eq!(
        flat(&r),
        vec!["a", "text", "b", "character varying(5)", "c", "integer"],
        "{r:?}"
    );
}

/// R2: parse-time parameter typing uses the declared column/cast type
/// (DATE column comparison and explicit `$1::int4`).
#[tokio::test(flavor = "multi_thread")]
async fn r2_parameter_type_inference() {
    let (client, _server) =
        start(&["CREATE TABLE pi (ts TIMESTAMP, d DATE, tm TIMESTAMPTZ)"]).await;
    let stmt = client
        .prepare("SELECT ts FROM pi WHERE d = $1 AND tm = $2")
        .await
        .expect("prepare");
    let params = stmt.params();
    assert_eq!(params.len(), 2);
    assert_eq!(params[0], Type::DATE, "date column param");
    assert_eq!(params[1], Type::TIMESTAMPTZ, "timestamptz column param");
    let stmt = client
        .prepare("SELECT $1::int4")
        .await
        .expect("prepare cast");
    assert_eq!(stmt.params()[0], Type::INT4, "cast param");
}

/// R3: REFERENCES / FOREIGN KEY are refused loudly (feature_not_supported),
/// never silently accepted as a no-op.
#[tokio::test(flavor = "multi_thread")]
async fn r3_references_refused() {
    let (client, _server) = start(&["CREATE TABLE p (id LONG PRIMARY KEY)"]).await;
    let err = client
        .simple_query("CREATE TABLE c (id LONG REFERENCES p(id))")
        .await
        .expect_err("column REFERENCES must be refused");
    let msg = format!("{err:?}").to_ascii_lowercase();
    assert!(
        msg.contains("not supported") || msg.contains("unsupported") || msg.contains("references"),
        "unexpected error: {msg}"
    );
    let err = client
        .simple_query("CREATE TABLE c (id LONG, FOREIGN KEY (id) REFERENCES p(id))")
        .await
        .expect_err("table FOREIGN KEY must be refused");
    let msg = format!("{err:?}").to_ascii_lowercase();
    assert!(
        msg.contains("not supported") || msg.contains("unsupported") || msg.contains("foreign"),
        "{msg}"
    );
}

/// R6: conkey is a PostgreSQL int2[] brace literal (`{2}`); confkey and the
/// extra pg_constraint columns exist with NULL for non-FK constraints.
#[tokio::test(flavor = "multi_thread")]
async fn r6_constraint_conkey_array_literal() {
    let (client, _server) = start(&["CREATE TABLE r6t (ts TIMESTAMP, id LONG PRIMARY KEY)"]).await;
    let r = rows(
        &client,
        "SELECT conkey, confkey, conpfeqop IS NULL, conbin IS NULL \
         FROM pg_constraint WHERE conname='r6t_pkey'",
    )
    .await;
    assert_eq!(r.len(), 1, "{r:?}");
    assert_eq!(r[0][0].as_deref(), Some("{2}"), "conkey: {r:?}");
    assert_eq!(r[0][1], None, "confkey NULL for PK: {r:?}");
    assert_eq!(r[0][2].as_deref(), Some("t"));
    assert_eq!(r[0][3].as_deref(), Some("t"));
}

/// R7: pg_type carries PG-correct array typnames (`_int2`, `_oid`, ...),
/// arrays match array_in through the regproc rewrite, scalar typinput is a
/// distinct nonzero OID, and regtype::text renders format_type.
#[tokio::test(flavor = "multi_thread")]
async fn r7_pg_type_rows_and_regtype_text() {
    let (client, _server) = start(&[]).await;
    let r = rows(
        &client,
        "SELECT oid::text, typname, typinput FROM pg_type WHERE oid IN (23, 1005, 1028) ORDER BY oid",
    )
    .await;
    assert_eq!(r.len(), 3, "{r:?}");
    assert_eq!(r[0][1].as_deref(), Some("int4"));
    assert_eq!(r[1][1].as_deref(), Some("_int2"));
    assert_eq!(r[2][1].as_deref(), Some("_oid"));
    let int4_input: i64 = r[0][2].as_deref().unwrap().parse().unwrap();
    assert!(int4_input > 0, "scalar typinput nonzero: {r:?}");
    assert_eq!(r[1][2].as_deref(), Some("-1"));
    assert_eq!(r[2][2].as_deref(), Some("-1"));
    // The regproc literal rewrite matches the array sentinel.
    let r = rows(
        &client,
        "SELECT typname FROM pg_type WHERE oid=1005 AND typinput='pg_catalog.array_in'::regproc",
    )
    .await;
    assert_eq!(flat(&r), vec!["_int2"], "{r:?}");
    // regtype::text -> format_type.
    let r = rows(&client, "SELECT ('int4'::regtype)::text").await;
    assert_eq!(flat(&r), vec!["integer"], "{r:?}");
    let r = rows(&client, "SELECT format_type(1041, -1)").await;
    assert_eq!(flat(&r), vec!["inet[]"], "{r:?}");
    // Newly added asyncpg types.
    for (name, oid) in [("_name", 1003), ("_char", 1002), ("_regclass", 2210)] {
        let r = rows(
            &client,
            &format!("SELECT oid FROM pg_type WHERE typname='{name}'"),
        )
        .await;
        assert_eq!(flat(&r), vec![oid.to_string()], "{name}: {r:?}");
    }
}

/// R4: catalog key vectors resolve at runtime instead of degrading to NULL;
/// conkey[1] returns the real attnum, and the bare `_pg_expandarray`
/// projection renders the (x, n) record.
#[tokio::test(flavor = "multi_thread")]
async fn r4_catalog_array_subscript_and_expandarray_record() {
    let (client, _server) = start(&["CREATE TABLE r4t (ts TIMESTAMP, id LONG PRIMARY KEY)"]).await;
    let r = rows(
        &client,
        "SELECT conkey[1] FROM pg_constraint WHERE conname='r4t_pkey'",
    )
    .await;
    assert_eq!(flat(&r), vec!["2"], "conkey[1]: {r:?}");
    let r = rows(
        &client,
        "SELECT (information_schema._pg_expandarray(i.indkey)) AS k FROM pg_index i \
         WHERE i.indrelid=(SELECT oid FROM pg_class WHERE relname='r4t')",
    )
    .await;
    assert_eq!(flat(&r), vec!["(2,1)"], "expandarray record: {r:?}");
}

/// R5: information_schema virtual relations are not visible through
/// pg_table_is_visible and are listed in information_schema.tables.
#[tokio::test(flavor = "multi_thread")]
async fn r5_information_schema_visibility() {
    let (client, _server) = start(&[]).await;
    let r = rows(
        &client,
        "SELECT pg_table_is_visible(c.oid) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace \
         WHERE n.nspname='information_schema' AND c.relname='tables'",
    )
    .await;
    assert_eq!(flat(&r), vec!["f"], "{r:?}");
    let r = rows(
        &client,
        "SELECT count(*) FROM information_schema.tables WHERE table_schema='information_schema' AND table_name='tables'",
    )
    .await;
    assert_eq!(flat(&r), vec!["1"], "{r:?}");
}

/// R8: 3-argument pg_get_indexdef returns the n-th key column.
#[tokio::test(flavor = "multi_thread")]
async fn r8_pg_get_indexdef_key_column() {
    let (client, _server) = start(&["CREATE TABLE r8t (id LONG PRIMARY KEY, ts TIMESTAMP)"]).await;
    let r = rows(
        &client,
        "SELECT pg_get_indexdef((SELECT indexrelid FROM pg_index i JOIN pg_class c \
         ON c.oid=i.indrelid WHERE c.relname='r8t'), 1, true)",
    )
    .await;
    assert_eq!(flat(&r), vec!["id"], "{r:?}");
}

/// M3: unaliased cast projections get PostgreSQL's canonical type alias
/// column labels (not the source spelling).
#[tokio::test(flavor = "multi_thread")]
async fn m3_cast_output_column_labels() {
    let (client, _server) = start(&[]).await;
    for (sql, expected) in [
        ("SELECT 1::integer", "int4"),
        ("SELECT 'x'::text", "text"),
        ("SELECT '2026-01-01'::date", "date"),
        ("SELECT 1::bigint", "int8"),
        ("SELECT true::boolean", "bool"),
    ] {
        let stmt = client
            .prepare(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(stmt.columns()[0].name(), expected, "{sql}");
    }
}

/// M6: date-only + numeric offset and trailing UTC/GMT named zones parse
/// as timestamptz instants equivalent to their explicit-offset spelling.
#[tokio::test(flavor = "multi_thread")]
async fn m6_timestamptz_offset_and_named_zone() {
    let (client, _server) = start(&[]).await;
    let r = rows(
        &client,
        "SELECT '2026-12-15 +00'::timestamptz = '2026-12-15 00:00:00+00'::timestamptz",
    )
    .await;
    assert_eq!(flat(&r), vec!["t"], "{r:?}");
    let r = rows(
        &client,
        "SELECT '2026-12-15 10:00:00 UTC'::timestamptz = '2026-12-15 10:00:00+00'::timestamptz",
    )
    .await;
    assert_eq!(flat(&r), vec!["t"], "{r:?}");
}

/// R2 follow-up: a parameter under `CAST($1 AS regclass)` is described as
/// regclass (2205), and a relation name bound as text resolves to the
/// catalog OID (SQLAlchemy reflection queries cast `%s AS REGCLASS` with
/// 'pg_catalog.pg_class' / 'pg_catalog.pg_constraint').
#[test]
fn r2_regclass_cast_parameter_resolves_relation_name() {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE r2rg (id LONG PRIMARY KEY, ts TIMESTAMP)")
        .expect("create");
    let prepared = e
        .prepare_typed("SELECT CAST($1 AS REGCLASS)", &[None])
        .expect("prepare");
    assert_eq!(prepared.param_types, vec![Some(2205)]);
    match e
        .execute_params_typed(
            "SELECT CAST($1 AS REGCLASS) = CAST('pg_catalog.pg_class' AS REGCLASS)",
            &[Value::Text("pg_catalog.pg_class".into())],
            &[Some(2205)],
        )
        .expect("execute regclass cast")
    {
        esuyo_tsdb::QueryResult::Rows(rs) => match &rs.rows()[0][0] {
            Value::Bool(true) => {}
            other => panic!("expected true, got {other:?}"),
        },
        other => panic!("expected rows, got {other:?}"),
    }
    // Unknown relation names map to 0 (like unknown table_oid), never an
    // integer-parse error.
    assert!(e
        .execute_params_typed(
            "SELECT CAST($1 AS REGCLASS)",
            &[Value::Text("no_such_rel".into())],
            &[Some(2205)],
        )
        .is_ok());
}
