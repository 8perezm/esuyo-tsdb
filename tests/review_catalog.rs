//! Regression tests for the catalog review (docs/review-catalog.md).
//!
//! Every query here is a verbatim client query (SQLAlchemy 2.x / pgjdbc
//! 42.x / psql 16) or the exact minimal repro from the review. They run
//! against the in-process pgwire server with a real psycopg-equivalent
//! (tokio-postgres) client so that the planned + executed statement, the
//! catalog rows and Describe all participate.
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
    let server = esuyo_tsdb::pg::start(engine, cfg)
        .await
        .expect("start server");
    let addr = server.local_addr();
    let mut ccfg = Config::new();
    ccfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = ccfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, server)
}

/// Disk-backed replica-configured server (the WAL path). Keeps the
/// TempDir alive for the server's lifetime.
async fn start_disk(setup: &[&str]) -> (Client, ServerHandle, tempfile::TempDir) {
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{EngineOptions, ReplConfig, ReplState};

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let rcfg = ReplConfig {
        node_id: "catfix".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..Default::default()
    };
    let engine = Arc::new(Engine::open_with_options(&root, opts).expect("open disk engine"));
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
    let server = esuyo_tsdb::pg::start(engine, cfg)
        .await
        .expect("start server");
    let addr = server.local_addr();
    let mut ccfg = Config::new();
    ccfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = ccfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, server, dir)
}

async fn rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let msgs = client.simple_query(sql).await.unwrap_or_else(|e| {
        let db = e.as_db_error();
        panic!("query failed: {e} db={db:?}\nSQL:\n{sql}")
    });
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

/// D1 + D11: SQLAlchemy 2.x `get_indexes` — the reflection query that was
/// refused with `FROM item: LATERAL unnest(ix.indkey) WITH ORDINALITY` and
/// `function argument clauses`, and whose PK index was invisible in
/// `pg_class`. This exact text is from probe_focused.py.
#[tokio::test(flavor = "multi_thread")]
async fn sqlalchemy_get_indexes_lateral_unnest_ordered() {
    let (client, _server) =
        start(&["CREATE TABLE kk (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG)"]).await;
    let sql = "SELECT i.relname,ix.indisprimary,ix.indisunique,array_agg(a.attname ORDER BY u.ordinality) FROM pg_class t JOIN pg_index ix ON t.oid=ix.indrelid JOIN pg_class i ON i.oid=ix.indexrelid JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS u(attnum,ordinality) ON true JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=u.attnum WHERE t.oid=(SELECT oid FROM pg_class WHERE relname='kk') GROUP BY i.relname,ix.indisprimary,ix.indisunique";
    let r = rows(&client, sql).await;
    assert_eq!(r.len(), 1, "expected one index row, got {r:?}");
    assert_eq!(r[0][0].as_deref(), Some("kk_pkey"));
    assert_eq!(r[0][1].as_deref(), Some("t"));
    assert_eq!(r[0][2].as_deref(), Some("t"));
    assert!(
        r[0][3].as_deref().unwrap_or("").contains("id"),
        "ordered key column missing: {:?}",
        r[0][3]
    );
}

/// D1 + D11: pgjdbc 42.x `getPrimaryKeys` / `getIndexInfo` shapes — both
/// use `JOIN LATERAL unnest(conkey|indkey) WITH ORDINALITY ...`.
#[tokio::test(flavor = "multi_thread")]
async fn pgjdbc_pk_and_index_info_lateral_unnest() {
    let (client, _server) =
        start(&["CREATE TABLE kk (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG)"]).await;
    let pk = "SELECT NULL AS TABLE_CAT,n.nspname AS TABLE_SCHEM,c.relname AS TABLE_NAME,ca.attname AS COLUMN_NAME FROM pg_constraint co JOIN pg_class c ON c.oid=co.conrelid JOIN pg_namespace n ON n.oid=c.relnamespace JOIN LATERAL unnest(co.conkey) WITH ORDINALITY AS ck(attnum,ord) ON true JOIN pg_attribute ca ON ca.attrelid=c.oid AND ca.attnum=ck.attnum WHERE co.contype='p' AND n.nspname='public'";
    let r = rows(&client, pk).await;
    assert!(!r.is_empty(), "pgjdbc getPrimaryKeys returned no rows");
    assert!(flat(&r).iter().any(|v| v == "id"), "id missing: {r:?}");

    let ix = "SELECT NULL AS TABLE_CAT,n.nspname AS TABLE_SCHEM,c.relname AS TABLE_NAME,ix.indisunique AS NON_UNIQUE,i.relname AS INDEX_NAME,ca.attname AS COLUMN_NAME FROM pg_class c JOIN pg_index ix ON c.oid=ix.indrelid JOIN pg_class i ON i.oid=ix.indexrelid JOIN pg_namespace n ON n.oid=c.relnamespace JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS ck(attnum,ord) ON true JOIN pg_attribute ca ON ca.attrelid=c.oid AND ca.attnum=ck.attnum WHERE n.nspname='public'";
    let r = rows(&client, ix).await;
    assert!(!r.is_empty(), "pgjdbc getIndexInfo returned no rows");
    assert!(flat(&r).iter().any(|v| v == "id"), "id missing: {r:?}");
}

/// D11: the PRIMARY KEY backing index is a real `pg_class` row and
/// `pg_constraint.conindid` points at it.
#[tokio::test(flavor = "multi_thread")]
async fn pk_backing_index_visible_in_pg_class() {
    let (client, _server) =
        start(&["CREATE TABLE kk (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG)"]).await;
    let r = rows(
        &client,
        "SELECT indexrelid,indrelid,indkey,indisprimary FROM pg_index WHERE indrelid=(SELECT oid FROM pg_class WHERE relname='kk')",
    )
    .await;
    assert_eq!(r.len(), 1, "pg_index row: {r:?}");
    let idx_oid: i64 = r[0][0].as_deref().unwrap().parse().unwrap();
    assert!(idx_oid >= 500_000);

    let r = rows(
        &client,
        "SELECT oid,relname,relkind FROM pg_class WHERE relkind='i'",
    )
    .await;
    assert!(
        r.iter().any(|row| {
            row[0].as_deref().unwrap_or("").parse::<i64>().ok() == Some(idx_oid)
                && row[1].as_deref() == Some("kk_pkey")
                && row[2].as_deref() == Some("i")
        }),
        "no pg_class index row for kk_pkey: {r:?}"
    );

    let r = rows(
        &client,
        "SELECT conname,conindid FROM pg_constraint WHERE conrelid=(SELECT oid FROM pg_class WHERE relname='kk')",
    )
    .await;
    // PG 18 catalogues a separate NOT NULL constraint row for the
    // PK column (`kk_id_not_null`, contype 'n') alongside the PK
    // row; oracle-verified against PG 18.7.
    assert_eq!(r.len(), 2, "pg_constraint row: {r:?}");
    let pk = r
        .iter()
        .find(|row| row[0].as_deref() == Some("kk_pkey"))
        .expect("kk_pkey row");
    assert_eq!(
        pk[1].as_deref().unwrap_or("").parse::<i64>().ok(),
        Some(idx_oid),
        "conindid must equal the index oid"
    );
    assert!(
        r.iter()
            .any(|row| row[0].as_deref() == Some("kk_id_not_null")),
        "kk_id_not_null row: {r:?}"
    );
}

/// D2: CREATE VIEW is reported by information_schema.views, pg_class
/// (relkind 'v') and information_schema.tables (VIEW).
#[tokio::test(flavor = "multi_thread")]
async fn views_reported_by_catalog() {
    let (client, _server) = start(&[
        "CREATE TABLE vb (ts TIMESTAMP, v LONG)",
        "CREATE VIEW vv AS SELECT ts,v FROM vb",
    ])
    .await;
    let r = rows(&client, "SELECT table_name FROM information_schema.views").await;
    assert!(flat(&r).iter().any(|v| v == "vv"), "views: {r:?}");
    let r = rows(
        &client,
        "SELECT relname,relkind FROM pg_class WHERE relname='vv'",
    )
    .await;
    assert_eq!(r.len(), 1, "pg_class vv: {r:?}");
    assert_eq!(r[0][1].as_deref(), Some("v"));
    let r = rows(
        &client,
        "SELECT table_name,table_type FROM information_schema.tables WHERE table_name='vv'",
    )
    .await;
    assert_eq!(r.len(), 1, "information_schema.tables vv: {r:?}");
    assert_eq!(r[0][1].as_deref(), Some("VIEW"));
}

/// D8: pg_get_indexdef / pg_get_constraintdef return the real definitions.
#[tokio::test(flavor = "multi_thread")]
async fn index_and_constraint_definitions() {
    let (client, _server) = start(&["CREATE TABLE kk (ts TIMESTAMP, id LONG PRIMARY KEY)"]).await;
    let r = rows(
        &client,
        "SELECT pg_get_indexdef(indexrelid) FROM pg_index WHERE indrelid=(SELECT oid FROM pg_class WHERE relname='kk')",
    )
    .await;
    assert_eq!(r.len(), 1, "indexdef row: {r:?}");
    let def = r[0][0].as_deref().unwrap_or("");
    assert!(
        def.contains("kk_pkey") && def.contains("id"),
        "indexdef: {def}"
    );

    let r = rows(
        &client,
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid=(SELECT oid FROM pg_class WHERE relname='kk')",
    )
    .await;
    // Two rows: the PK definition and the separate NOT NULL
    // definition for the PK column (PG 18 behaviour).
    assert_eq!(r.len(), 2, "constraintdef row: {r:?}");
    let defs: Vec<&str> = r
        .iter()
        .map(|row| row[0].as_deref().unwrap_or(""))
        .collect();
    assert!(
        defs.iter()
            .any(|d| d.contains("PRIMARY KEY") && d.contains("id")),
        "constraintdefs: {defs:?}"
    );
    assert!(
        defs.iter()
            .any(|d| d.contains("NOT NULL") && d.contains("id")),
        "constraintdefs: {defs:?}"
    );
}

/// D5: a real VACUUM publishes last_vacuum / vacuum_count.
#[tokio::test(flavor = "multi_thread")]
async fn vacuum_publishes_statistics() {
    let (client, _server) = start(&[
        "CREATE TABLE vacdisk (ts TIMESTAMP, v LONG)",
        "INSERT INTO vacdisk VALUES ('2026-12-11 10:00:00',1),('2026-12-11 10:01:00',2)",
        "DELETE FROM vacdisk WHERE v=1",
    ])
    .await;
    let r = rows(
        &client,
        "SELECT last_vacuum,vacuum_count FROM pg_stat_user_tables WHERE relname='vacdisk'",
    )
    .await;
    assert_eq!(r.len(), 1);
    assert!(r[0][0].is_none(), "last_vacuum before VACUUM: {:?}", r[0]);
    let _ = client.simple_query("VACUUM TABLE vacdisk").await.unwrap();
    let r = rows(
        &client,
        "SELECT last_vacuum,vacuum_count FROM pg_stat_user_tables WHERE relname='vacdisk'",
    )
    .await;
    assert!(r[0][0].is_some(), "last_vacuum after VACUUM: {:?}", r[0]);
    let n: i64 = r[0][1].as_deref().unwrap_or("0").parse().unwrap();
    assert!(n >= 1, "vacuum_count: {n}");
}

/// D6: quoted mixed-case identifiers keep their case in the catalog.
#[tokio::test(flavor = "multi_thread")]
async fn quoted_mixed_case_identifier_preserved() {
    let (client, _server) = start(&["CREATE TABLE \"UpperTable\" (ts TIMESTAMP, c1 SYMBOL)"]).await;
    let r = rows(
        &client,
        "SELECT table_name FROM information_schema.tables WHERE table_schema='public'",
    )
    .await;
    assert!(flat(&r).iter().any(|v| v == "UpperTable"), "tables: {r:?}");
    let r = rows(
        &client,
        "SELECT relname FROM pg_class WHERE relname='UpperTable'",
    )
    .await;
    assert_eq!(flat(&r), vec!["UpperTable"], "pg_class: {r:?}");
}

/// D3: pg_backend_pid() equals the connection's pg_stat_activity.pid, so
/// the self-cancel idiom resolves to a real registry backend.
#[tokio::test(flavor = "multi_thread")]
async fn backend_pid_matches_activity() {
    let (client, _server) = start(&[]).await;
    let bp = rows(&client, "SELECT pg_backend_pid()").await;
    let pid = bp[0][0].as_deref().unwrap_or("").parse::<i64>().unwrap();
    assert!(pid >= 100_000, "expected synthetic pid, got {pid}");
    // A registry entry exists for every connection; our pid is registered.
    // (Self-cancel would signal our own backend; check the registry the
    // same way the review harness does.)
    let act = rows(&client, "SELECT pid FROM pg_stat_activity").await;
    let pids: Vec<i64> = flat(&act).iter().filter_map(|v| v.parse().ok()).collect();
    assert!(
        pids.contains(&pid),
        "pid {pid} not in pg_stat_activity: {pids:?}"
    );
}

/// D5: a disk/WAL-backed VACUUM publishes last_vacuum and vacuum_count
/// even when nothing was reclaimable. The WAL path uses repl_vacuum,
/// so this covers the branch the in-memory test cannot reach.
#[tokio::test(flavor = "multi_thread")]
async fn vacuum_publishes_stats_on_disk_wal_path() {
    let (client, _server, _dir) = start_disk(&[
        "CREATE TABLE vacdisk (ts TIMESTAMP, v LONG)",
        "INSERT INTO vacdisk VALUES ('2026-12-11 10:00:00',1),('2026-12-11 10:01:00',2)",
        "DELETE FROM vacdisk WHERE v=1",
    ])
    .await;
    let sql = "SELECT last_vacuum,vacuum_count FROM pg_stat_user_tables WHERE relname='vacdisk'";
    let r = rows(&client, sql).await;
    assert_eq!(r.len(), 1);
    assert!(r[0][0].is_none(), "last_vacuum before VACUUM: {:?}", r[0]);
    let _ = client.simple_query("VACUUM TABLE vacdisk").await.unwrap();
    let r = rows(&client, sql).await;
    assert!(
        r[0][0].is_some(),
        "last_vacuum after disk VACUUM: {:?}",
        r[0]
    );
    let n: i64 = r[0][1].as_deref().unwrap_or("0").parse().unwrap();
    assert!(n >= 1, "vacuum_count after disk VACUUM: {n}");
}

/// pg_stat_user_tables n_tup_ins must be exact after COPY FROM STDIN.
/// COPY lands through TxChunk/TxCommit records, not the per-Append
/// apply path, so the insert counter is published by the commit apply.
#[tokio::test(flavor = "multi_thread")]
async fn copy_updates_insert_counter() {
    use futures::SinkExt;

    let (client, _server, _dir) = start_disk(&[
        "CREATE TABLE cpyt (ts TIMESTAMP, v LONG)",
        "INSERT INTO cpyt VALUES ('2026-12-11 10:00:00',1)",
    ])
    .await;
    let sql = "SELECT n_tup_ins,n_live_tup FROM pg_stat_user_tables WHERE relname='cpyt'";
    let r = rows(&client, sql).await;
    assert_eq!(r[0][0].as_deref(), Some("1"), "before COPY: {r:?}");

    let stmt = client
        .prepare("COPY cpyt FROM STDIN WITH (FORMAT csv)")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:00:01,2\n2026-12-11 10:00:02,3\n",
        ))
        .await
        .expect("send copy chunk");
    let n = sink.as_mut().finish().await.expect("finish copy");
    assert_eq!(n, 2, "COPY row count");

    let r = rows(&client, sql).await;
    assert_eq!(r[0][0].as_deref(), Some("3"), "n_tup_ins after COPY: {r:?}");
    assert_eq!(
        r[0][1].as_deref(),
        Some("3"),
        "n_live_tup after COPY: {r:?}"
    );
}
