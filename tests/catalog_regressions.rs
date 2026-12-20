//! Regression tests for catalog compatibility fixes.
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
        .application_name("catalog_regressions");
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

async fn r11_first_col(client: &Client, sql: &str) -> Vec<String> {
    rows(client, sql)
        .await
        .into_iter()
        .map(|r| r[0].clone().unwrap_or_default())
        .collect()
}

async fn r10_ids(client: &Client, sql: &str) -> Vec<i32> {
    client
        .query(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| r.get::<_, i32>(0))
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
    // Array types carry the real array_in/array_out OIDs (750/751).
    assert_eq!(r[1][2].as_deref(), Some("750"));
    assert_eq!(r[2][2].as_deref(), Some("750"));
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

/// R10: a nullable BOOLEAN column must accept an omitted column, an
/// explicit NULL literal and a NULL parameter, and read them back as NULL
/// (not false). This is also the root cause of catalog virtual definitions
/// with nullable bool columns (e.g. `pg_index.indnullsnotdistinct`)
/// failing to build, which broke `M2`/`M4` introspection queries.
#[tokio::test]
async fn r10_nullable_boolean_accepts_null_and_omitted() {
    let (client, _srv) =
        start(&["CREATE TABLE r10b (id INT PRIMARY KEY, flag BOOLEAN, note TEXT)"]).await;
    client
        .simple_query("INSERT INTO r10b (id, note) VALUES (1, 'a')")
        .await
        .expect("omitted flag column");
    client
        .simple_query("INSERT INTO r10b (id, flag, note) VALUES (2, NULL, 'b')")
        .await
        .expect("explicit NULL flag");
    client
        .execute(
            "INSERT INTO r10b (id, flag, note) VALUES (3, $1, 'c')",
            &[&Option::<bool>::None],
        )
        .await
        .expect("NULL flag parameter");
    client
        .simple_query("INSERT INTO r10b (id, flag, note) VALUES (4, TRUE, 'd')")
        .await
        .expect("TRUE flag");
    client
        .simple_query("INSERT INTO r10b (id, flag, note) VALUES (5, FALSE, 'e')")
        .await
        .expect("FALSE flag");

    let got = client
        .query("SELECT id, flag FROM r10b ORDER BY id", &[])
        .await
        .expect("select flags");
    let vals: Vec<(i32, Option<bool>)> = got.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(
        vals,
        vec![
            (1, None),
            (2, None),
            (3, None),
            (4, Some(true)),
            (5, Some(false)),
        ],
        "nullable bool text encoding: {vals:?}"
    );

    // NULL flags must not be mistaken for true/false by predicates.
    let null_ids: Vec<i32> = client
        .query("SELECT id FROM r10b WHERE flag IS NULL ORDER BY id", &[])
        .await
        .expect("IS NULL filter")
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(null_ids, vec![1, 2, 3], "IS NULL flags: {null_ids:?}");

    // Catalog virtual defs with nullable bool columns build again.
    let r = client
        .query("SELECT indnullsnotdistinct FROM pg_index LIMIT 1", &[])
        .await;
    assert!(r.is_ok(), "pg_index must be readable: {r:?}");
}

// ---------------------------------------------------------------------------
// R9 — pg_dump / pg_dumpall catalog compatibility.
//
// Real pg_dump 18.7 issues a fixed sequence of catalog queries. Each test
// below replays one of the exact shapes that previously failed, so a
// regression in the rewrites (tableoid naming/OID, quoted "char",
// array_remove, LOCK TABLE, acldefault, correlated unnest, pg_seclabels)
// breaks a test even though the harness itself cannot spawn pg_dump.
// ---------------------------------------------------------------------------

/// `tableoid` must keep its PostgreSQL system-column name on the wire and
/// carry the real relation OID (pg_dump hashes catalog objects by constants
/// such as NamespaceRelationId=2615 / TypeRelationId=1247), for both the
/// qualified (`n.tableoid`) and bare (`FROM pg_type`) spellings.
#[tokio::test]
async fn r9_tableoid_name_and_real_relation_oid() {
    let (client, _srv) = start(&[]).await;

    let stmt = client
        .prepare("SELECT n.tableoid, n.nspname FROM pg_namespace n WHERE n.nspname = 'public'")
        .await
        .expect("prepare qualified tableoid");
    assert_eq!(stmt.columns()[0].name(), "tableoid");
    let r = client
        .query(&stmt, &[])
        .await
        .expect("qualified tableoid rows");
    let got: Vec<i32> = r.iter().map(|row| row.get::<_, i32>(0)).collect();
    assert_eq!(got, vec![2615], "pg_namespace.tableoid: {got:?}");

    let stmt = client
        .prepare("SELECT tableoid, typname FROM pg_type")
        .await
        .expect("prepare bare tableoid");
    assert_eq!(
        stmt.columns()[0].name(),
        "tableoid",
        "bare tableoid must stay named"
    );
    let r = client.query(&stmt, &[]).await.expect("bare tableoid rows");
    assert!(!r.is_empty(), "pg_type must have rows");
    let oids: Vec<i32> = r.iter().map(|row| row.get(0)).collect();
    assert!(
        oids.iter().all(|&o| o == 1247),
        "every pg_type.tableoid must be TypeRelationId 1247: {oids:?}"
    );
}

/// pg_dump casts relkind literals to the quoted `"char"` type and uses
/// `array_remove` on reloptions (including NULL / empty inputs).
#[tokio::test]
async fn r9_quoted_char_and_array_remove_nulls() {
    let (client, _srv) = start(&[]).await;
    let r = rows(&client, "SELECT ' '::\"char\"").await;
    assert_eq!(flat(&r), vec![" "], "quoted \"char\" cast: {r:?}");
    // Edge: a multi-character literal is accepted as text (our PG-compatible
    // representation of the single-byte `"char"` type) rather than erroring.
    let r = rows(&client, "SELECT 'ab'::\"char\"").await;
    assert_eq!(flat(&r), vec!["ab"], "multi-char \"char\" cast: {r:?}");

    let r = rows(
        &client,
        "SELECT array_remove(NULL, 'x'), array_remove('{}', 'x'), \
         array_remove('{a,b,a}', 'a')",
    )
    .await;
    assert_eq!(
        flat(&r),
        vec!["", "{}", "{b}"],
        "array_remove NULL/empty/populated: {r:?}"
    );
}

/// `acldefault` is dereferenced as an aclitem[] string by pg_dump; it must
/// return a non-NULL array literal rather than crashing the client.
#[tokio::test]
async fn r9_acldefault_returns_aclitem_array() {
    let (client, _srv) = start(&[]).await;
    // pg_dump calls acldefault with several object-type chars ('n' schema,
    // 'r' relation, 'T' type). All must yield a non-NULL aclitem[] string.
    let r = rows(
        &client,
        "SELECT acldefault('T', 10::oid), acldefault('n', 10::oid), \
         acldefault('r', 10::oid)",
    )
    .await;
    // PostgreSQL acldefault_sql per-type defaults: types and
    // namespaces grant the owner UC; relations grant arwdDxt.
    assert_eq!(
        flat(&r),
        vec![
            "{esuyo=UC/esuyo}",
            "{esuyo=UC/esuyo}",
            "{esuyo=arwdDxt/esuyo}"
        ],
        "acldefault: {r:?}"
    );
}

/// `LOCK TABLE ... IN ACCESS SHARE MODE` is how pg_dump takes its snapshot
/// lock; with single-writer DML it is a safe no-op inside an explicit
/// transaction block (pg_dump wraps it in BEGIN/COMMIT), while
/// autocommit is refused `25P01` exactly as PostgreSQL refuses it.
#[tokio::test]
async fn r9_lock_table_access_share_is_noop() {
    let (client, _srv) = start(&["CREATE TABLE r9lock (id INT PRIMARY KEY)"]).await;
    let err = client
        .simple_query("LOCK TABLE public.r9lock IN ACCESS SHARE MODE")
        .await
        .unwrap_err();
    let code = err
        .as_db_error()
        .map(|d| d.code().code().to_string())
        .unwrap_or_default();
    assert_eq!(code, "25P01", "autocommit LOCK: {err}");

    // Edge case: pg_dump wraps its snapshot lock in BEGIN/COMMIT.
    for sql in [
        "BEGIN",
        "LOCK TABLE public.r9lock IN ACCESS SHARE MODE",
        "COMMIT",
    ] {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // The no-op lock must not disturb the transaction or later DML.
    client
        .simple_query("INSERT INTO r9lock VALUES (7)")
        .await
        .expect("DML after LOCK TABLE in a transaction");
    let r = rows(&client, "SELECT id FROM r9lock").await;
    assert_eq!(flat(&r), vec!["7"], "row after lock: {r:?}");
}

/// Replay the exact pg_dump catalog query shapes that previously failed in
/// sequence, asserting each describes and executes cleanly.
#[tokio::test]
async fn r9_pg_dump_catalog_queries_execute() {
    let (client, _srv) = start(&["CREATE TABLE r9dt (id BIGINT PRIMARY KEY, n INT, t TEXT)"]).await;

    // getNamespaces — qualified tableoid + acldefault.
    let r = rows(
        &client,
        "SELECT n.tableoid, n.oid, n.nspname, n.nspowner, n.nspacl, \
         acldefault('n', n.nspowner) AS acldefault FROM pg_namespace n",
    )
    .await;
    assert!(!r.is_empty(), "getNamespaces returned no rows");

    // getTypes — bare tableoid, quoted "char", relkind CASE, typname[0]
    // subscript and a correlated typarray subquery.
    let r = rows(
        &client,
        r#"SELECT tableoid, oid, typname, typnamespace, typacl,
             acldefault('T', typowner) AS acldefault, typowner, typelem,
             typrelid, typarray,
             CASE WHEN typrelid = 0 THEN ' '::"char"
                  ELSE (SELECT relkind FROM pg_class WHERE oid = typrelid)
             END AS typrelkind, typtype, typisdefined,
             typname[0] = '_' AND typelem != 0 AND
                 (SELECT typarray FROM pg_type te WHERE oid = pg_type.typelem) = oid
                 AS isarray
           FROM pg_type"#,
    )
    .await;
    assert!(!r.is_empty(), "getTypes returned no rows");

    // getAttributes — correlated unnest(a.attoptions) in both an ARRAY
    // subquery and a scalar subquery (attoptions / attversion).
    let r = rows(
        &client,
        r#"SELECT a.attrelid, a.attnum, a.attname,
             array_to_string(ARRAY(
               SELECT o FROM unnest(a.attoptions) o
               WHERE substr(o, 1, 10) <> 'pg_attver='
             ), ', ') AS attoptions,
             (SELECT substr(o, 10 + 1) FROM unnest(a.attoptions) o
               WHERE substr(o, 1, 10) = 'pg_attver=') AS attversion
           FROM pg_attribute a WHERE a.attnum > 0
           ORDER BY a.attrelid, a.attnum"#,
    )
    .await;
    assert!(!r.is_empty(), "getAttributes returned no rows");

    // getTriggers — empty oid[] unnest in FROM (TableFactor::UNNEST).
    let r = rows(
        &client,
        "SELECT t.tgrelid, t.tgname, t.tableoid, t.oid \
         FROM unnest('{}'::pg_catalog.oid[]) AS src(tbloid) \
         JOIN pg_catalog.pg_trigger t ON (src.tbloid = t.tgrelid)",
    )
    .await;
    assert!(r.is_empty(), "no triggers expected for an empty oid[] feed");

    // getSecLabels — pg_seclabels view stub.
    let r = rows(
        &client,
        "SELECT label, provider, classoid, objoid, objsubid \
         FROM pg_catalog.pg_seclabels ORDER BY classoid, objoid, objsubid",
    )
    .await;
    assert!(r.is_empty(), "no security labels expected");
}

// ---------------------------------------------------------------------------
// R10 storage-format audit — bool bytes are 0=false, 1=true, 2=NULL.
//
// Every read path must go through `bool_from_stored` so that the new NULL
// sentinel is never mistaken for `true`. Old data (bytes 0/1 only) must read
// identically. `r10_audit_*` below exercises predicates, aggregates, grouping,
// ordering, DISTINCT, joins, windows and mutation paths over a column holding
// all three stored byte values.
// ---------------------------------------------------------------------------

async fn r10_seed(client: &Client, table: &str) {
    for (id, flag) in [
        (1, "TRUE"),
        (2, "FALSE"),
        (3, "NULL"),
        (4, "TRUE"),
        (5, "NULL"),
    ] {
        client
            .simple_query(&format!(
                "INSERT INTO {table} (id, flag) VALUES ({id}, {flag})"
            ))
            .await
            .unwrap_or_else(|e| panic!("seed {table} id={id}: {e}"));
    }
}

/// WHERE / aggregates / GROUP BY / ORDER BY / DISTINCT over NULL booleans.
#[tokio::test]
async fn r10_audit_predicates_aggregates_group_order_distinct() {
    let (client, _srv) = start(&["CREATE TABLE r10a (id INT PRIMARY KEY, flag BOOLEAN)"]).await;
    r10_seed(&client, "r10a").await;

    // Truth predicates exclude NULL (3VL); IS [NOT] NULL see it.
    assert_eq!(
        r10_ids(&client, "SELECT id FROM r10a WHERE flag ORDER BY id").await,
        vec![1, 4]
    );
    assert_eq!(
        r10_ids(&client, "SELECT id FROM r10a WHERE NOT flag ORDER BY id").await,
        vec![2]
    );
    assert_eq!(
        r10_ids(
            &client,
            "SELECT id FROM r10a WHERE flag IS NULL ORDER BY id"
        )
        .await,
        vec![3, 5]
    );
    assert_eq!(
        r10_ids(
            &client,
            "SELECT id FROM r10a WHERE flag IS NOT NULL ORDER BY id"
        )
        .await,
        vec![1, 2, 4]
    );
    assert_eq!(
        r10_ids(
            &client,
            "SELECT id FROM r10a WHERE flag <> TRUE ORDER BY id"
        )
        .await,
        vec![2]
    );

    // Aggregates skip NULLs, exactly like PostgreSQL.
    let r = rows(
        &client,
        "SELECT count(*), count(flag), bool_and(flag), bool_or(flag), \
         sum(CASE WHEN flag THEN 1 ELSE 0 END) FROM r10a",
    )
    .await;
    assert_eq!(
        flat(&r),
        vec!["5", "3", "f", "t", "2"],
        "aggregate row: {r:?}"
    );

    // GROUP BY groups the NULL sentinel as its own bucket; DISTINCT dedups it.
    let mut groups: Vec<(Option<bool>, String)> = client
        .query("SELECT flag, count(*) FROM r10a GROUP BY flag", &[])
        .await
        .expect("group by flag")
        .iter()
        .map(|r| (r.get(0), r.get::<_, i64>(1).to_string()))
        .collect();
    groups.sort_by_key(|(v, _)| format!("{v:?}"));
    assert_eq!(
        groups,
        vec![
            (None, "2".into()),
            (Some(false), "1".into()),
            (Some(true), "2".into())
        ],
        "grouped flags: {groups:?}"
    );

    let mut distinct: Vec<Option<bool>> = client
        .query("SELECT DISTINCT flag FROM r10a", &[])
        .await
        .expect("distinct flag")
        .iter()
        .map(|r| r.get(0))
        .collect();
    distinct.sort_by_key(|v| format!("{v:?}"));
    assert_eq!(
        distinct,
        vec![None, Some(false), Some(true)],
        "distinct: {distinct:?}"
    );

    // ORDER BY a bool column: NULLs sort last on ASC (PostgreSQL default).
    let ordered: Vec<Option<bool>> = client
        .query("SELECT flag FROM r10a ORDER BY flag NULLS LAST, id", &[])
        .await
        .expect("order by flag")
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        ordered,
        vec![Some(false), Some(true), Some(true), None, None],
        "ordered: {ordered:?}"
    );
}

/// JOIN keys, window partitions, and UPDATE/DELETE that write/read the
/// sentinel must never treat byte 2 as true.
#[tokio::test]
async fn r10_audit_join_window_update_delete() {
    let (client, _srv) = start(&[
        "CREATE TABLE r10l (id INT PRIMARY KEY, flag BOOLEAN)",
        "CREATE TABLE r10r (id INT PRIMARY KEY, flag BOOLEAN)",
    ])
    .await;
    r10_seed(&client, "r10l").await;
    r10_seed(&client, "r10r").await;

    // Equality join excludes NULL keys on both sides (2 must not match 2).
    let pairs: Vec<(i32, i32)> = client
        .query(
            "SELECT l.id, r.id FROM r10l l JOIN r10r r ON l.flag = r.flag \
             ORDER BY l.id, r.id",
            &[],
        )
        .await
        .expect("bool join")
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    // true: {1,4} x {1,4}; false: {2} x {2} => 5 pairs, no NULL pairs.
    assert_eq!(pairs.len(), 5, "join pairs: {pairs:?}");
    assert!(pairs
        .iter()
        .all(|(a, b)| a != &3 && a != &5 && b != &3 && b != &5));

    // Window partition over the bool column keeps NULL as a distinct group.
    let win_rows = rows(
        &client,
        "SELECT id, flag, row_number() OVER (PARTITION BY flag ORDER BY id) \
         FROM r10l ORDER BY id",
    )
    .await;
    let win: Vec<(i32, Option<bool>, i64)> = win_rows
        .iter()
        .map(|r| {
            (
                r[0].as_deref().unwrap().parse().unwrap(),
                r[1].as_deref().and_then(|s| match s {
                    "t" => Some(true),
                    "f" => Some(false),
                    _ => None,
                }),
                r[2].as_deref().unwrap().parse().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        win,
        vec![
            (1, Some(true), 1),
            (2, Some(false), 1),
            (3, None, 1),
            (4, Some(true), 2),
            (5, None, 2),
        ],
        "window over bool: {win:?}"
    );

    // UPDATE writes the sentinel and DELETE removes NULL-keyed rows exactly.
    client
        .simple_query("UPDATE r10l SET flag = NULL WHERE id = 4")
        .await
        .expect("update to NULL");
    let after: Vec<Option<bool>> = client
        .query("SELECT flag FROM r10l WHERE id = 4", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(after, vec![None], "updated to NULL: {after:?}");

    client
        .simple_query("DELETE FROM r10l WHERE flag IS NULL")
        .await
        .expect("delete NULL flags");
    let remaining: Vec<i32> = client
        .query("SELECT id FROM r10l ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(remaining, vec![1, 2], "after deleting NULLs: {remaining:?}");
}

// ---------------------------------------------------------------------------
// R11 — named cursors: DECLARE / FETCH / MOVE / CLOSE.
// ---------------------------------------------------------------------------

async fn r11_seed(client: &Client) {
    client
        .simple_query("CREATE TABLE r11t (id INT PRIMARY KEY, v TEXT)")
        .await
        .expect("create r11t");
    for id in 1..=6 {
        client
            .simple_query(&format!("INSERT INTO r11t VALUES ({id}, 'v{id}')"))
            .await
            .expect("insert r11t");
    }
}

fn query_err(err: &(impl std::fmt::Debug + ?Sized)) -> String {
    format!("{err:?}").to_ascii_lowercase()
}

/// Forward-only FETCH forms must stream bounded windows, in order, and
/// CLOSE must remove the cursor (34000 on a later FETCH).
#[tokio::test]
async fn r11_declare_fetch_forward_close() {
    let (client, _srv) = start(&[]).await;
    r11_seed(&client).await;
    for sql in [
        "BEGIN",
        "DECLARE c CURSOR FOR SELECT id FROM r11t ORDER BY id",
    ] {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(
        r11_first_col(&client, "FETCH FORWARD 2 FROM c").await,
        vec!["1", "2"]
    );
    assert_eq!(r11_first_col(&client, "FETCH NEXT FROM c").await, vec!["3"]);
    assert_eq!(
        r11_first_col(&client, "FETCH FORWARD 3 FROM c").await,
        vec!["4", "5", "6"]
    );
    assert_eq!(
        r11_first_col(&client, "FETCH NEXT FROM c").await,
        Vec::<String>::new(),
        "exhausted"
    );
    client.simple_query("CLOSE c").await.expect("CLOSE");
    let err = client
        .simple_query("FETCH NEXT FROM c")
        .await
        .expect_err("closed cursor must be undefined");
    assert!(
        query_err(&err).contains("34000") || query_err(&err).contains("does not exist"),
        "{err:?}"
    );
    client.simple_query("COMMIT").await.expect("commit");
}

/// Quoted (case-sensitive) cursor identifiers must be preserved through
/// DECLARE and FETCH/MOVE/CLOSE, including the `IN` synonym. Real clients
/// (psycopg) always quote the cursor name.
#[tokio::test]
async fn r11_quoted_cursor_name() {
    let (client, _srv) = start(&[]).await;
    r11_seed(&client).await;
    for sql in [
        "BEGIN",
        r#"DECLARE "MyCur" CURSOR FOR SELECT id FROM r11t ORDER BY id"#,
    ] {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(
        r11_first_col(&client, r#"FETCH FORWARD 2 FROM "MyCur""#).await,
        vec!["1", "2"]
    );
    let moved = rows(&client, r#"MOVE FORWARD 1 IN "MyCur""#).await;
    assert!(moved.is_empty(), "MOVE must not return rows: {moved:?}");
    assert_eq!(
        r11_first_col(&client, r#"FETCH NEXT FROM "MyCur""#).await,
        vec!["4"]
    );
    client
        .simple_query(r#"CLOSE "MyCur""#)
        .await
        .expect("close");
    client.simple_query("COMMIT").await.expect("commit");
}

/// MOVE advances without returning rows; scroll forms get a clean 0A000;
/// DECLARE outside a transaction gets 25P01, like PostgreSQL 18.
#[tokio::test]
async fn r11_move_scroll_and_autocommit_errors() {
    let (client, _srv) = start(&[]).await;
    r11_seed(&client).await;

    for sql in [
        "BEGIN",
        "DECLARE c CURSOR FOR SELECT id FROM r11t ORDER BY id",
    ] {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // MOVE 2 skips rows 1-2 without emitting them; the next FETCH starts at 3.
    let move_rows = rows(&client, "MOVE FORWARD 2 FROM c").await;
    assert!(
        move_rows.is_empty(),
        "MOVE must not return rows: {move_rows:?}"
    );
    assert_eq!(
        rows(&client, "FETCH FORWARD 2 FROM c").await,
        vec![vec![Some("3".to_string())], vec![Some("4".to_string())]]
    );
    client.simple_query("CLOSE ALL").await.expect("CLOSE ALL");
    client.simple_query("COMMIT").await.expect("commit");

    // Outside a transaction block DECLARE is refused with 25P01
    // (no_active_sql_transaction) and the session stays usable.
    let err = client
        .simple_query("DECLARE c_auto CURSOR FOR SELECT id FROM r11t")
        .await
        .expect_err("DECLARE outside a transaction must be refused");
    assert!(query_err(&err).contains("25p01"), "{err:?}");
    assert_eq!(
        rows(&client, "SELECT 1").await,
        vec![vec![Some("1".to_string())]]
    );

    // An error aborts the block, so each negative case gets a fresh one.
    client.simple_query("BEGIN").await.expect("begin");
    let err = client
        .simple_query("FETCH PRIOR FROM nope")
        .await
        .expect_err("scroll direction must be refused");
    assert!(
        query_err(&err).contains("0a000") || query_err(&err).contains("not supported"),
        "{err:?}"
    );
    client.simple_query("ROLLBACK").await.expect("rollback");

    client.simple_query("BEGIN").await.expect("begin");
    let err = client
        .simple_query("FETCH NEXT FROM no_such_cursor")
        .await
        .expect_err("undefined cursor");
    assert!(
        query_err(&err).contains("34000") || query_err(&err).contains("does not exist"),
        "{err:?}"
    );
    client.simple_query("ROLLBACK").await.expect("rollback");
}

/// Non-HOLD cursors close on COMMIT; WITH HOLD survives it until CLOSE, but
/// ROLLBACK closes even WITH HOLD cursors.
#[tokio::test]
async fn r11_cursor_lifetime_and_hold() {
    let (client, _srv) = start(&[]).await;
    r11_seed(&client).await;

    // Non-HOLD dies at COMMIT.
    for sql in [
        "BEGIN",
        "DECLARE plain CURSOR FOR SELECT id FROM r11t ORDER BY id",
        "FETCH FORWARD 1 FROM plain",
        "COMMIT",
    ] {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let err = client
        .simple_query("FETCH NEXT FROM plain")
        .await
        .expect_err("non-HOLD cursor must be closed at COMMIT");
    assert!(
        query_err(&err).contains("34000") || query_err(&err).contains("does not exist"),
        "{err:?}"
    );

    // WITH HOLD survives COMMIT and still streams from its saved position.
    for sql in [
        "BEGIN",
        "DECLARE held WITH HOLD CURSOR FOR SELECT id FROM r11t ORDER BY id",
    ] {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(
        rows(&client, "FETCH FORWARD 2 FROM held").await,
        vec![vec![Some("1".to_string())], vec![Some("2".to_string())]]
    );
    client.simple_query("COMMIT").await.expect("commit");
    assert_eq!(
        rows(&client, "FETCH FORWARD 1 FROM held").await,
        vec![vec![Some("3".to_string())]]
    );
    client.simple_query("CLOSE held").await.expect("close held");

    // ROLLBACK closes even WITH HOLD cursors.
    for sql in [
        "BEGIN",
        "DECLARE dead WITH HOLD CURSOR FOR SELECT id FROM r11t ORDER BY id",
        "ROLLBACK",
    ] {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let err = client
        .simple_query("FETCH NEXT FROM dead")
        .await
        .expect_err("ROLLBACK must close WITH HOLD cursors too");
    assert!(
        query_err(&err).contains("34000") || query_err(&err).contains("does not exist"),
        "{err:?}"
    );
}

/// Extended-protocol parameters bound at DECLARE must be reused by FETCH
/// (psycopg `cursor(name=...)` binds once, then sends bare FETCH messages).
#[tokio::test]
async fn r11_declare_params_reused_by_fetch() {
    let (client, _srv) = start(&[]).await;
    r11_seed(&client).await;
    client.simple_query("BEGIN").await.expect("begin");
    let stmt = client
        .prepare("DECLARE pc CURSOR FOR SELECT id FROM r11t WHERE id > $1 ORDER BY id")
        .await
        .expect("prepare DECLARE");
    assert_eq!(
        stmt.params(),
        vec![Type::INT4],
        "param type inferred from cursor query"
    );
    client
        .execute(&stmt, &[&3i32])
        .await
        .expect("execute DECLARE with param");
    let got = rows(&client, "FETCH FORWARD 2 FROM pc").await;
    assert_eq!(
        got,
        vec![vec![Some("4".to_string())], vec![Some("5".to_string())]],
        "params reused: {got:?}"
    );
    client.simple_query("CLOSE pc").await.expect("close");
    client.simple_query("COMMIT").await.expect("commit");
}

/// R4 follow-up: `pg_typeof(indkey)` is `int2vector` in PG, not text.
#[tokio::test(flavor = "multi_thread")]
async fn r4_pg_typeof_indkey_is_int2vector() {
    let (client, _server) =
        start(&["CREATE TABLE r4pk (ts TIMESTAMPTZ, a LONG, b TEXT, PRIMARY KEY (a, b))"]).await;
    let got = r11_first_col(
        &client,
        "SELECT pg_typeof(indkey)::text FROM pg_index WHERE indrelid='r4pk'::regclass",
    )
    .await;
    assert_eq!(got, vec!["int2vector".to_string()], "{got:?}");
}

/// R7 follow-up: `pg_type.typinput`/`typoutput` carry the real PG
/// input/output function OIDs, and `'boolin'::regproc` /
/// `'pg_catalog.array_in'::regproc` literals resolve to them.
#[tokio::test(flavor = "multi_thread")]
async fn r7_typinput_real_pg_oids() {
    let (client, _server) = start(&[]).await;
    let got = rows(
        &client,
        "SELECT typinput, typoutput FROM pg_type WHERE typname='bool'",
    )
    .await;
    assert_eq!(
        flat(&got),
        vec!["1242".to_string(), "1243".to_string()],
        "{got:?}"
    );
    let got = rows(
        &client,
        "SELECT typinput, typoutput FROM pg_type WHERE typname='_text'",
    )
    .await;
    assert_eq!(
        flat(&got),
        vec!["750".to_string(), "751".to_string()],
        "{got:?}"
    );
    let got = r11_first_col(
        &client,
        "SELECT count(*) FROM pg_type WHERE typname='bool' AND typinput='boolin'::regproc",
    )
    .await;
    assert_eq!(got, vec!["1".to_string()], "bare regproc compare: {got:?}");
    let got = r11_first_col(
        &client,
        "SELECT count(*) FROM pg_type WHERE typname='_text' AND typinput='pg_catalog.array_in'::regproc",
    )
    .await;
    assert_eq!(
        got,
        vec!["1".to_string()],
        "schema-qualified regproc compare: {got:?}"
    );
    // Negative control: a wrong pairing must not match.
    let got = r11_first_col(
        &client,
        "SELECT count(*) FROM pg_type WHERE typname='bool' AND typinput='int4in'::regproc",
    )
    .await;
    assert_eq!(
        got,
        vec!["0".to_string()],
        "wrong regproc must miss: {got:?}"
    );
}

/// M4 follow-up: `information_schema.check_constraints` and `.triggers`
/// exist (empty, correct columns) and `parameters.parameter_name` is
/// selectable, instead of 42P01/42703.
#[tokio::test(flavor = "multi_thread")]
async fn m4_information_schema_stubs_exist() {
    let (client, _server) = start(&[]).await;
    for sql in [
        "SELECT constraint_catalog, constraint_schema, constraint_name, check_clause FROM information_schema.check_constraints",
        "SELECT trigger_catalog, trigger_schema, trigger_name, event_manipulation, event_object_table, action_timing FROM information_schema.triggers",
        "SELECT parameter_name, is_result FROM information_schema.parameters",
        "SELECT count(*) FROM information_schema.check_constraints",
        "SELECT count(*) FROM information_schema.triggers",
    ] {
        let got = rows(&client, sql).await;
        let _ = got;
    }
    let got = r11_first_col(
        &client,
        "SELECT count(*) FROM information_schema.check_constraints",
    )
    .await;
    assert_eq!(got, vec!["0".to_string()], "{got:?}");
    let got = r11_first_col(&client, "SELECT count(*) FROM information_schema.triggers").await;
    assert_eq!(got, vec!["0".to_string()], "{got:?}");
}

/// PostgreSQL refuses DECLARE outside a transaction block (NoActiveSqlTransaction).
#[tokio::test]
async fn r11_autocommit_declare_rejected() {
    let (client, _srv) = start(&[]).await;
    r11_seed(&client).await;
    let err = client
        .simple_query("DECLARE d CURSOR FOR SELECT id FROM r11t")
        .await
        .expect_err("DECLARE in autocommit must fail");
    assert!(
        query_err(&err).contains("25000") || query_err(&err).contains("transaction"),
        "{err:?}"
    );
}
