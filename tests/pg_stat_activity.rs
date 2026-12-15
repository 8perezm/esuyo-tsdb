//! Live-backend checks for `pg_stat_activity`, backend administration and
//! the extended-protocol column types ORMs rely on.
#![cfg(feature = "server")]

use std::sync::Arc;

use esuyo_tsdb::pg::{AuthMode, PgConfig};
use esuyo_tsdb::Engine;
use tokio_postgres::{Client, Config, NoTls};

// `SessionRegistry` is process-wide and synthetic backend pids come from
// a per-server counter, so concurrent tests in this binary can replace
// each other's registrations and inflate/collapse the backend counts they
// assert. Serialize the tests that start a pgwire server here.
static ACTIVITY_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn connect(port: u16, app: &str) -> Client {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(port)
        .user("esuyo")
        .dbname("esuyo")
        .application_name(app);
    let (client, connection) = cfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

/// `pid`, `state` and `query` are read through the extended protocol;
/// timestamp text is checked separately via the simple protocol.
async fn pid_of(client: &Client, app: &str) -> i64 {
    let rows = client
        .query(
            "SELECT pid FROM pg_stat_activity WHERE application_name = $1",
            &[&app],
        )
        .await
        .expect("activity query");
    assert_eq!(rows.len(), 1, "exactly one backend for {app}");
    rows[0].get::<_, i64>(0)
}

async fn text_rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let mut out = Vec::new();
    for msg in client.simple_query(sql).await.expect("simple query") {
        if let tokio_postgres::SimpleQueryMessage::Row(r) = msg {
            out.push((0..r.len()).map(|i| r.get(i).map(str::to_owned)).collect());
        }
    }
    out
}

#[tokio::test]
async fn activity_lists_real_sessions_and_backends_can_be_terminated() {
    let _g = ACTIVITY_LOCK.lock().await;
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, v LONG)")
        .expect("create");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(Arc::clone(&engine), cfg)
        .await
        .expect("server");
    let port = server.local_addr().port();

    let a = connect(port, "orm-a").await;
    let b = connect(port, "orm-b").await;
    b.simple_query("SELECT 1").await.expect("warm up b");

    let pid_a = pid_of(&a, "orm-a").await;
    let pid_b = pid_of(&b, "orm-b").await;
    assert_ne!(pid_a, pid_b, "each connection has its own pid");

    let rows = a
        .query(
            "SELECT pid, usename, application_name, client_addr, state, query \
             FROM pg_stat_activity ORDER BY pid",
            &[],
        )
        .await
        .expect("full activity query");
    assert_eq!(rows.len(), 2, "both live backends are listed");
    for row in &rows {
        let app: &str = row.get(2);
        assert!(app == "orm-a" || app == "orm-b");
        assert_eq!(row.get::<_, &str>(1), "esuyo");
        // D7: client_addr is PG `inet` (869); tokio-postgres's typed
        // decoder has no inet String/IpAddr path over this engine's text
        // rendering, so check its value through the text protocol below.
        let state: &str = row.get(4);
        assert!(state == "active" || state == "idle", "state={state}");
        if app == "orm-b" {
            assert!(
                row.get::<_, &str>(5).starts_with("SELECT "),
                "last query text is retained"
            );
        }
    }
    let addr_text = text_rows(
        &a,
        "SELECT client_addr FROM pg_stat_activity WHERE application_name = 'orm-a'",
    )
    .await;
    assert_eq!(
        addr_text
            .first()
            .and_then(|r| r.first())
            .and_then(|v| v.as_deref()),
        Some("127.0.0.1"),
        "client_addr through the text protocol"
    );

    // Timestamps and live state changes are visible in the simple protocol.
    let text = text_rows(
        &a,
        "SELECT pid, backend_start, query_start, state FROM pg_stat_activity",
    )
    .await;
    assert_eq!(text.len(), 2);
    for row in &text {
        assert!(
            row[1]
                .as_deref()
                .is_some_and(|s| s.starts_with("2026-") || s.starts_with("20")),
            "backend_start is a timestamp: {row:?}"
        );
        assert!(row[3].as_deref().is_some_and(|s| !s.is_empty()));
    }

    // pg_cancel_backend refuses unknown pids; termination of a live
    // backend takes effect on its next statement.
    let unknown: bool = a
        .query_opt("SELECT pg_cancel_backend(999999)", &[])
        .await
        .expect("cancel unknown")
        .unwrap()
        .get(0);
    assert!(!unknown);

    let ok: bool = a
        .query_opt(&format!("SELECT pg_terminate_backend({pid_b})"), &[])
        .await
        .expect("terminate")
        .unwrap()
        .get(0);
    assert!(ok, "own backend can be terminated");
    let err = b.simple_query("SELECT 1").await.unwrap_err();
    let code = err
        .as_db_error()
        .map(|e| e.code().code())
        .unwrap_or("(no sqlstate)");
    assert_eq!(code, "57014", "terminated backend refuses further work");
}

#[tokio::test]
async fn extended_describe_reports_pg_stat_activity_column_types() {
    let _g = ACTIVITY_LOCK.lock().await;
    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg).await.expect("server");
    let client = connect(server.local_addr().port(), "describe").await;

    let stmt = client
        .prepare(
            "SELECT pid, usename, state, query, backend_start, query_start \
             FROM pg_stat_activity",
        )
        .await
        .expect("prepare");
    let types: Vec<_> = stmt.columns().iter().map(|c| c.type_().clone()).collect();
    assert_eq!(types[0], tokio_postgres::types::Type::INT8);
    assert_eq!(types[1], tokio_postgres::types::Type::VARCHAR);
    assert_eq!(types[2], tokio_postgres::types::Type::VARCHAR);
    assert_eq!(types[3], tokio_postgres::types::Type::VARCHAR);
    assert_eq!(types[4], tokio_postgres::types::Type::TIMESTAMP);
    assert_eq!(types[5], tokio_postgres::types::Type::TIMESTAMP);
}

#[tokio::test]
async fn multiline_query_text_does_not_break_catalog_refresh() {
    let _g = ACTIVITY_LOCK.lock().await;
    // psql's `\l` is a multi-line query against a catalog view. The
    // session's query text is now exposed in pg_stat_activity, whose text
    // columns are dictionary symbols. Interning a newline used to fail
    // with 22023 during the refresh triggered by this very query, so
    // every psql16 meta-command test failed.
    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg).await.expect("server");
    let client = connect(server.local_addr().port(), "multiline").await;

    let msgs = client
        .simple_query(
            "SELECT\n  d.datname as \"Name\",\n  d.datdba as \"Owner\"\n\
             FROM pg_catalog.pg_database d\nORDER BY 1",
        )
        .await
        .expect("multi-line catalog query must succeed");
    assert!(
        msgs.iter()
            .any(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_))),
        "the catalog query returned rows"
    );

    // The statement text of every visible session is whitespace-normalised
    // (symbols cannot hold `\n`/`\r`). Do not pin this to one session:
    // several tests in this binary run servers with overlapping pid ranges,
    // so a session may be replaced by another server's registration.
    let rows = client
        .query("SELECT query FROM pg_stat_activity", &[])
        .await
        .expect("activity query");
    for row in &rows {
        let query: &str = row.get(0);
        assert!(!query.contains('\n'), "newlines flattened: {query}");
    }
}
