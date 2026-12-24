//! PostgreSQL wire protocol tests: an in-process `esuyo-server` on
//! port 0 driven by `tokio-postgres` (extended + simple protocol), plus
//! raw-protocol tests (portal suspension, transaction-status bytes,
//! binary parameters/results, fuzzing) via hand-built frontend messages.
//!
//! The psql-16 introspection commands (`\l`, `\dt`, `\d t`, `\dn`,
//! `\conninfo`) are reproduced as the SQL they issue (see
//! `psql_introspection_sql`) since psql itself is only available inside
//! WSL on the development machine.

#![cfg(feature = "server")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, NoTls};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{Engine, QueryResult, Value};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn base_config(addr: SocketAddr, auth: AuthMode, password: Option<&str>) -> PgConfig {
    PgConfig {
        listen: addr,
        user: "esuyo".to_string(),
        password: password.map(|p| p.to_string()),
        auth,
        max_connections: 100,
        idle_timeout_secs: 0,
        statement_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        log_queries: false,
        replication: None,
        copy_chunk_rows: 100_000,
        result_memory_limit_bytes: 0,
        ..Default::default()
    }
}

async fn start_server(
    engine: Arc<Engine>,
    auth: AuthMode,
    password: Option<&str>,
) -> (SocketAddr, ServerHandle) {
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("loopback addr");
    let handle = start(engine, base_config(listen, auth, password))
        .await
        .expect("server starts");
    let addr = handle.local_addr();
    (addr, handle)
}

/// Engine with a `trades` table (mixed types) and a `quotes` table,
/// seeded directly through the SQL engine (not the wire).
fn seeded_engine() -> Arc<Engine> {
    let engine = Engine::in_memory();
    for sql in [
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, flag BOOLEAN)",
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:00', 'AAPL', 191.5, 100, true), \
         ('2026-12-11 10:00:30', 'AAPL', 192.0, 50, true), \
         ('2026-12-11 10:01:00', 'MSFT', 402.25, 25, false), \
         ('2026-12-11 11:00:00', 'AAPL', 193.0, 10, true)",
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        "INSERT INTO quotes VALUES \
         ('2026-12-11 09:59:00', 'AAPL', 190.0), \
         ('2026-12-11 10:00:45', 'AAPL', 191.9), \
         ('2026-12-11 10:00:45', 'MSFT', 401.0)",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    Arc::new(engine)
}

async fn connect(
    addr: SocketAddr,
    user: &str,
    password: Option<&str>,
) -> Result<Client, tokio_postgres::Error> {
    let mut config = tokio_postgres::Config::new();
    config.host("127.0.0.1");
    config.port(addr.port());
    config.user(user);
    config.dbname("esuyo");
    if let Some(pw) = password {
        config.password(pw);
    }
    // Config::connect returns (Client, Connection); the connection must
    // be driven on a task for the client to make progress.
    match config.connect(NoTls).await {
        Ok((client, connection)) => {
            tokio::spawn(async move {
                let _ = connection.await;
            });
            Ok(client)
        }
        Err(e) => Err(e),
    }
}

async fn connect_ok(addr: SocketAddr, user: &str, password: Option<&str>) -> Client {
    connect(addr, user, password)
        .await
        .unwrap_or_else(|e| panic!("connect user={user} should succeed: {e}"))
}

fn db_code(err: &tokio_postgres::Error) -> Option<String> {
    err.as_db_error().map(|e| e.code().code().to_string())
}

/// Run a simple query and return rows as text (None = NULL).
async fn simple_text_rows(client: &mut Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let messages = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("simple_query {sql:?}: {e}"));
    let mut rows = Vec::new();
    for message in messages {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = message {
            let mut values = Vec::new();
            for i in 0..row.len() {
                values.push(row.get(i).map(|s| s.to_string()));
            }
            rows.push(values);
        }
    }
    rows
}

fn engine_value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match engine.execute(sql).expect("engine query") {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Raw protocol helpers
// ---------------------------------------------------------------------------

fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 5);
    out.push(kind);
    out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn cstr(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

fn startup_packet(user: &str, database: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&196_608i32.to_be_bytes()); // protocol 3.0
    body.extend_from_slice(&cstr("user"));
    body.extend_from_slice(&cstr(user));
    body.extend_from_slice(&cstr("database"));
    body.extend_from_slice(&cstr(database));
    body.push(0);
    let mut out = Vec::new();
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

async fn read_backend_msg(stream: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    match tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut header)).await {
        Ok(Ok(_)) => {}
        _ => return None,
    }
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    if !(4..=64 * 1024 * 1024).contains(&len) {
        return None;
    }
    let mut payload = vec![0u8; (len - 4) as usize];
    match tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut payload)).await {
        Ok(Ok(_)) => Some((header[0], payload)),
        _ => None,
    }
}

/// Read backend messages until ReadyForQuery ('Z'); returns them all.
async fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut msgs = Vec::new();
    loop {
        match read_backend_msg(stream).await {
            Some((kind, payload)) => {
                let done = kind == b'Z';
                msgs.push((kind, payload));
                if done {
                    return msgs;
                }
            }
            None => panic!("connection closed before ReadyForQuery; got {msgs:?}"),
        }
    }
}

async fn raw_connect(addr: SocketAddr, user: &str) -> (TcpStream, Vec<(u8, Vec<u8>)>) {
    let mut stream = TcpStream::connect(addr).await.expect("raw connect");
    stream
        .write_all(&startup_packet(user, "esuyo"))
        .await
        .expect("write startup");
    let msgs = read_until_ready(&mut stream).await;
    (stream, msgs)
}

async fn raw_simple(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
    stream
        .write_all(&frame(b'Q', &cstr(sql)))
        .await
        .expect("write query");
    read_until_ready(stream).await
}

fn parse_fields(payload: &[u8]) -> HashMap<u8, String> {
    let mut fields = HashMap::new();
    let mut i = 0usize;
    while i < payload.len() && payload[i] != 0 {
        let tag = payload[i];
        i += 1;
        let start = i;
        while i < payload.len() && payload[i] != 0 {
            i += 1;
        }
        fields.insert(
            tag,
            String::from_utf8_lossy(&payload[start..i]).into_owned(),
        );
        i += 1;
    }
    fields
}

fn error_code(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
    msgs.iter()
        .find(|(kind, _)| *kind == b'E')
        .map(|(_, payload)| {
            parse_fields(payload)
                .get(&b'C')
                .cloned()
                .unwrap_or_default()
        })
}

fn ready_status(msgs: &[(u8, Vec<u8>)]) -> Option<u8> {
    msgs.iter()
        .rev()
        .find(|(kind, _)| *kind == b'Z')
        .and_then(|(_, payload)| payload.first().copied())
}

fn count_kind(msgs: &[(u8, Vec<u8>)], kind: u8) -> usize {
    msgs.iter().filter(|(k, _)| *k == kind).count()
}

/// Decode a text-format DataRow payload into optional strings.
fn decode_text_row(payload: &[u8]) -> Vec<Option<String>> {
    let mut out = Vec::new();
    if payload.len() < 2 {
        return out;
    }
    let n = i16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut i = 2usize;
    for _ in 0..n {
        if i + 4 > payload.len() {
            break;
        }
        let len = i32::from_be_bytes([payload[i], payload[i + 1], payload[i + 2], payload[i + 3]]);
        i += 4;
        if len < 0 {
            out.push(None);
        } else {
            let end = (i + len as usize).min(payload.len());
            out.push(Some(String::from_utf8_lossy(&payload[i..end]).into_owned()));
            i = end;
        }
    }
    out
}

/// Decode a DataRow payload into raw column bytes.
fn decode_raw_row(payload: &[u8]) -> Vec<Option<Vec<u8>>> {
    let mut out = Vec::new();
    if payload.len() < 2 {
        return out;
    }
    let n = i16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut i = 2usize;
    for _ in 0..n {
        if i + 4 > payload.len() {
            break;
        }
        let len = i32::from_be_bytes([payload[i], payload[i + 1], payload[i + 2], payload[i + 3]]);
        i += 4;
        if len < 0 {
            out.push(None);
        } else {
            let end = (i + len as usize).min(payload.len());
            out.push(Some(payload[i..end].to_vec()));
            i = end;
        }
    }
    out
}

fn parse_msg(stmt: &str, sql: &str, param_oids: &[u32]) -> Vec<u8> {
    let mut payload = cstr(stmt);
    payload.extend_from_slice(&cstr(sql));
    payload.extend_from_slice(&(param_oids.len() as i16).to_be_bytes());
    for oid in param_oids {
        payload.extend_from_slice(&oid.to_be_bytes());
    }
    frame(b'P', &payload)
}

fn bind_msg(
    portal: &str,
    stmt: &str,
    param_formats: &[i16],
    params: &[Option<Vec<u8>>],
    result_formats: &[i16],
) -> Vec<u8> {
    let mut payload = cstr(portal);
    payload.extend_from_slice(&cstr(stmt));
    payload.extend_from_slice(&(param_formats.len() as i16).to_be_bytes());
    for f in param_formats {
        payload.extend_from_slice(&f.to_be_bytes());
    }
    payload.extend_from_slice(&(params.len() as i16).to_be_bytes());
    for p in params {
        match p {
            None => payload.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                payload.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                payload.extend_from_slice(bytes);
            }
        }
    }
    payload.extend_from_slice(&(result_formats.len() as i16).to_be_bytes());
    for f in result_formats {
        payload.extend_from_slice(&f.to_be_bytes());
    }
    frame(b'B', &payload)
}

fn describe_msg(target: u8, name: &str) -> Vec<u8> {
    let mut payload = vec![target];
    payload.extend_from_slice(&cstr(name));
    frame(b'D', &payload)
}

fn execute_msg(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut payload = cstr(portal);
    payload.extend_from_slice(&max_rows.to_be_bytes());
    frame(b'E', &payload)
}

fn sync_msg() -> Vec<u8> {
    frame(b'S', &[])
}

fn flush_msg() -> Vec<u8> {
    frame(b'H', &[])
}

/// Days since 1970-01-01 for a civil date (Howard Hinnant's algorithm).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Microseconds since 2000-01-01 for a UTC date-time (PG binary timestamp).
fn pg_us(y: i64, mo: i64, d: i64, h: i64, mi: i64, s: i64) -> i64 {
    let epoch_s = days_from_civil(y, mo, d) * 86_400 + h * 3_600 + mi * 60 + s;
    (epoch_s - 946_684_800) * 1_000_000
}

// ---------------------------------------------------------------------------
// Authentication
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn auth_scram_success_and_wrong_password_rejected() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Scram, Some("s3cret")).await;
    let client = connect_ok(addr, "esuyo", Some("s3cret")).await;
    let rows = client.query("SELECT 1", &[]).await.expect("scram query");
    assert_eq!(rows[0].get::<_, i32>(0), 1);
    // Wrong password and wrong user are both rejected.
    assert!(connect(addr, "esuyo", Some("wrong")).await.is_err());
    assert!(connect(addr, "mallory", Some("s3cret")).await.is_err());
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_md5_success_and_wrong_password_rejected() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Md5, Some("md5pw")).await;
    let client = connect_ok(addr, "esuyo", Some("md5pw")).await;
    let rows = client.query("SELECT 42", &[]).await.expect("md5 query");
    assert_eq!(rows[0].get::<_, i32>(0), 42);
    assert!(connect(addr, "esuyo", Some("nope")).await.is_err());
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_cleartext_success_and_wrong_password_rejected() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Cleartext, Some("plainpw")).await;
    let client = connect_ok(addr, "esuyo", Some("plainpw")).await;
    let rows = client
        .query("SELECT 7", &[])
        .await
        .expect("cleartext query");
    assert_eq!(rows[0].get::<_, i32>(0), 7);
    assert!(connect(addr, "esuyo", Some("bad")).await.is_err());
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_trust_accepts_any_password_and_rejects_non_loopback() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "whoever", None).await;
    let rows = client.query("SELECT 3", &[]).await.expect("trust query");
    assert_eq!(rows[0].get::<_, i32>(0), 3);
    handle.shutdown().await;

    // Trust on a non-loopback listener must be refused at startup.
    let engine = seeded_engine();
    let bad: SocketAddr = "0.0.0.0:0".parse().expect("addr");
    let result = start(engine, base_config(bad, AuthMode::Trust, None)).await;
    assert!(result.is_err(), "trust on 0.0.0.0 must be rejected");
}

#[tokio::test(flavor = "multi_thread")]
async fn startup_parameters_advertised() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (_stream, msgs) = raw_connect(addr, "esuyo").await;
    assert_eq!(
        count_kind(&msgs, b'R'),
        1,
        "AuthenticationOk expected: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), Some(b'I'));
    let mut params = HashMap::new();
    for (kind, payload) in &msgs {
        if *kind == b'S' {
            let mut parts = payload.split(|b| *b == 0);
            let key = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
            let value = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
            params.insert(key, value);
        }
    }
    assert!(
        params
            .get("server_version")
            .is_some_and(|v| v.starts_with("16.0")),
        "params: {params:?}"
    );
    assert_eq!(
        params.get("server_encoding").map(String::as_str),
        Some("UTF8")
    );
    assert_eq!(
        params.get("client_encoding").map(String::as_str),
        Some("UTF8")
    );
    assert_eq!(
        params.get("DateStyle").map(String::as_str),
        Some("ISO, MDY")
    );
    assert_eq!(
        params.get("integer_datetimes").map(String::as_str),
        Some("on")
    );
    assert_eq!(
        params
            .get("standard_conforming_strings")
            .map(String::as_str),
        Some("on")
    );
    assert_eq!(params.get("TimeZone").map(String::as_str), Some("UTC"));
    assert_eq!(count_kind(&msgs, b'K'), 1, "BackendKeyData expected");
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Simple protocol
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn simple_query_basics() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    let rows = simple_text_rows(&mut client, "SELECT 1, 'hello', 2.5").await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some("1"));
    assert_eq!(rows[0][1].as_deref(), Some("hello"));

    // Multiple statements in one simple query: each answered in turn.
    let rows = simple_text_rows(&mut client, "SELECT 1; SELECT 2; SELECT 3").await;
    let flat: Vec<Option<String>> = rows.into_iter().flatten().collect();
    assert_eq!(
        flat,
        vec![
            Some("1".to_string()),
            Some("2".to_string()),
            Some("3".to_string())
        ]
    );

    // Empty / separator-only queries answer EmptyQueryResponse, not an error.
    let messages = client.simple_query("").await.expect("empty query ok");
    assert!(
        matches!(
            messages.first(),
            Some(tokio_postgres::SimpleQueryMessage::CommandComplete(_))
                | Some(tokio_postgres::SimpleQueryMessage::Row(_))
                | None
        ) || messages
            .iter()
            .any(|m| matches!(m, tokio_postgres::SimpleQueryMessage::CommandComplete(_))),
        "empty query messages: {messages:?}"
    );
    let rows = simple_text_rows(&mut client, " ; ; ").await;
    assert!(rows.is_empty());

    // Semicolons inside string literals do not split statements.
    let rows = simple_text_rows(&mut client, "SELECT 'a;b'; SELECT 'c'").await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0].as_deref(), Some("a;b"));
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_query_error_codes_and_connection_recovers() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    for (sql, code) in [
        ("SELEC 1", "42601"),                                // syntax error
        ("SELECT * FROM no_such_table", "42P01"),            // undefined table
        ("SELECT nope FROM trades", "42703"),                // undefined column
        ("SELECT * FROM trades WHERE qty / 0 > 1", "22012"), // division by zero (if planned)
        // datetime range/field errors map to 22008.
        (
            "SELECT make_timestamptz(2024, 2, 30, 0, 0, 0, 'UTC')",
            "22008",
        ),
        (
            "SELECT make_timestamptz(2024, 1, 1, 0, 60, 0, 'UTC')",
            "22008",
        ),
        (
            "SELECT make_timestamptz(2024, 1, 1, 0, 0, 0, 'No/Such')",
            "22023",
        ),
        ("SELECT TIMESTAMP '0001-01-01 00:00:00'", "22008"),
        ("SELECT TIMESTAMP '0044-06-15 12:00:00 BC'", "22008"),
        ("SELECT make_timestamp(1600, 1, 1, 0, 0, 0)", "22008"),
    ] {
        match client.simple_query(sql).await {
            Err(e) => {
                let got = db_code(&e).unwrap_or_default();
                // Division by zero can surface as a type error on this
                // engine depending on constant folding; accept 22012/42804/22003.
                if sql.contains("/ 0") {
                    assert!(
                        ["22012", "42804", "22003"].contains(&got.as_str()),
                        "{sql}: expected div-zero family code, got {got} ({e})"
                    );
                } else {
                    assert_eq!(got, code, "{sql}: {e}");
                }
            }
            Ok(_) => panic!("{sql} should have failed"),
        }
        // Connection stays usable after an error.
        let rows = simple_text_rows(&mut client, "SELECT 1").await;
        assert_eq!(rows[0][0].as_deref(), Some("1"));
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_query_insert_and_create_tags() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;
    client
        .batch_execute("INSERT INTO trades VALUES ('2026-12-11 12:00:00', 'TSLA', 200.0, 5, true)")
        .await
        .expect("insert");
    let rows = client
        .query("SELECT count(*) FROM trades WHERE sym = $1", &[&"TSLA"])
        .await
        .expect("count tsla");
    assert_eq!(rows[0].get::<_, i64>(0), 1);
    // DDL through simple query.
    client
        .batch_execute("CREATE TABLE extra (ts TIMESTAMP, v LONG)")
        .await
        .expect("create");
    client
        .batch_execute("DROP TABLE extra")
        .await
        .expect("drop");
    handle.shutdown().await;
}

/// Count `trades` rows for one symbol through the raw stream.
async fn raw_sym_count(stream: &mut TcpStream, sym: &str) -> String {
    let msgs = raw_simple(
        stream,
        &format!("SELECT count(*) FROM trades WHERE sym = '{sym}'"),
    )
    .await;
    assert!(error_code(&msgs).is_none(), "count {sym}: {msgs:?}");
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("count row");
    decode_text_row(&row.1)[0].clone().expect("count value")
}

fn trade_insert(sym: &str, qty: &str) -> String {
    format!("INSERT INTO trades VALUES ('2026-12-11 12:00:00', '{sym}', 1.0, {qty}, true)")
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_multi_statement_is_atomic() {
    // Issue #378: one Query string is one implicit transaction. A
    // failure midway rolls back the statements before it (PG 18.7
    // differential, harness case C1) and the connection reports
    // idle; a single-statement Query keeps the autocommit path.
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    let sql = format!(
        "{}; {}; {}",
        trade_insert("SQ1A", "1"),
        trade_insert("SQ1B", "'BAD'"),
        trade_insert("SQ1C", "3")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(
        error_code(&msgs).is_some(),
        "bad batch must error: {msgs:?}"
    );
    assert_eq!(
        ready_status(&msgs),
        Some(b'I'),
        "implicit rollback ends idle"
    );
    assert_eq!(raw_sym_count(&mut stream, "SQ1A").await, "0");
    assert_eq!(raw_sym_count(&mut stream, "SQ1C").await, "0");

    // Read-your-own-writes inside the string: the SELECT sees the
    // staged row, then the bad INSERT still rolls the string back.
    let sql = format!(
        "{}; SELECT count(*) FROM trades WHERE sym = 'SQ1OWN'; {}",
        trade_insert("SQ1OWN", "1"),
        trade_insert("SQ1BAD", "'BAD'")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_some(), "{msgs:?}");
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("select row");
    assert_eq!(decode_text_row(&row.1)[0].as_deref(), Some("1"));
    assert_eq!(raw_sym_count(&mut stream, "SQ1OWN").await, "0");

    // All-success batch commits whole; single bad statement is
    // unchanged autocommit (error, idle, nothing staged).
    let sql = format!(
        "{}; {}",
        trade_insert("SQ1D", "1"),
        trade_insert("SQ1E", "2")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(raw_sym_count(&mut stream, "SQ1D").await, "1");
    assert_eq!(raw_sym_count(&mut stream, "SQ1E").await, "1");

    let msgs = raw_simple(&mut stream, &trade_insert("SQ1F", "'BAD'")).await;
    assert!(error_code(&msgs).is_some(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(raw_sym_count(&mut stream, "SQ1F").await, "0");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_multi_statement_tx_control_divides() {
    // BEGIN/COMMIT/ROLLBACK pieces inside the string divide it as
    // in PostgreSQL (harness C3-C8): BEGIN converts the implicit
    // block to explicit, COMMIT/ROLLBACK end the current block.
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    // Pre-BEGIN rows commit with the block at COMMIT; the bad row
    // after COMMIT is its own implicit segment and fails alone.
    let sql = format!(
        "{}; BEGIN; {}; COMMIT; {}",
        trade_insert("SQ2A", "1"),
        trade_insert("SQ2B", "2"),
        trade_insert("SQ2BAD", "'BAD'")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_some(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(raw_sym_count(&mut stream, "SQ2A").await, "1");
    assert_eq!(raw_sym_count(&mut stream, "SQ2B").await, "1");

    // Error inside the converted explicit block: the pre-BEGIN row
    // rolls back with the block, the connection stays aborted
    // ('E') until ROLLBACK (harness C4).
    let sql = format!(
        "{}; BEGIN; {}; {}",
        trade_insert("SQ2C", "1"),
        trade_insert("SQ2D", "2"),
        trade_insert("SQ2BAD2", "'BAD'")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_some(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'E'));
    let msgs = raw_simple(&mut stream, "SELECT 1").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("25P02"), "{msgs:?}");
    let msgs = raw_simple(&mut stream, "ROLLBACK").await;
    assert_eq!(ready_status(&msgs), Some(b'I'), "{msgs:?}");
    assert_eq!(raw_sym_count(&mut stream, "SQ2C").await, "0");
    assert_eq!(raw_sym_count(&mut stream, "SQ2D").await, "0");

    // COMMIT without BEGIN ends (commits) the implicit block.
    let sql = format!(
        "{}; COMMIT; {}; {}",
        trade_insert("SQ2E", "1"),
        trade_insert("SQ2F", "2"),
        trade_insert("SQ2BAD3", "'BAD'")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_some(), "{msgs:?}");
    assert_eq!(raw_sym_count(&mut stream, "SQ2E").await, "1");
    assert_eq!(raw_sym_count(&mut stream, "SQ2F").await, "0");

    // ROLLBACK without BEGIN rolls the implicit block back.
    let sql = format!(
        "{}; ROLLBACK; {}",
        trade_insert("SQ2G", "1"),
        trade_insert("SQ2H", "2")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    assert_eq!(raw_sym_count(&mut stream, "SQ2G").await, "0");
    assert_eq!(raw_sym_count(&mut stream, "SQ2H").await, "1");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_multi_statement_savepoint_and_vacuum_refused() {
    // PostgreSQL refuses SAVEPOINT (25P01) and VACUUM (25001) inside
    // an implicit block, rolling the block back (harness C10/C15).
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    let sql = format!(
        "{}; SAVEPOINT sp; {}",
        trade_insert("SQ3A", "1"),
        trade_insert("SQ3B", "2")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert_eq!(error_code(&msgs).as_deref(), Some("25P01"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(raw_sym_count(&mut stream, "SQ3A").await, "0");

    let sql = format!(
        "{}; VACUUM trades; {}",
        trade_insert("SQ3C", "1"),
        trade_insert("SQ3D", "2")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert_eq!(error_code(&msgs).as_deref(), Some("25001"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(raw_sym_count(&mut stream, "SQ3C").await, "0");
    assert_eq!(raw_sym_count(&mut stream, "SQ3D").await, "0");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_multi_statement_syntax_error_runs_nothing() {
    // PostgreSQL parses the whole Query string first (#385): a
    // syntax error anywhere runs nothing — no prefix commit, and a
    // BEGIN earlier in the same string never opens a block.
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    let sql = format!(
        "{}; SELEC 1; {}",
        trade_insert("SQ5A", "1"),
        trade_insert("SQ5B", "2")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42601"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(raw_sym_count(&mut stream, "SQ5A").await, "0");
    assert_eq!(raw_sym_count(&mut stream, "SQ5B").await, "0");

    let sql = format!("BEGIN; {}; SELEC 1", trade_insert("SQ5C", "1"));
    let msgs = raw_simple(&mut stream, &sql).await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42601"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'), "BEGIN never executed");
    assert_eq!(raw_sym_count(&mut stream, "SQ5C").await, "0");
    // No dangling transaction: a plain insert works right after.
    let msgs = raw_simple(&mut stream, &trade_insert("SQ5D", "1")).await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    assert_eq!(raw_sym_count(&mut stream, "SQ5D").await, "1");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_multi_statement_over_limit_batch_still_succeeds() {
    // Issue #386: with a small session query-memory limit, a batch
    // whose statements each fit the limit but whose cumulative
    // staged size exceeds it must still succeed (autocommit on main
    // committed it): the implicit segment flushes the staged chunk
    // and retries the overflowing statement in a fresh segment.
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE bigt (ts TIMESTAMP, k LONG, s TEXT)")
        .expect("create bigt");
    let (addr, handle) = start_server(Arc::new(engine), AuthMode::Trust, None).await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    let msgs = raw_simple(&mut stream, "SET esuyo_query_memory_limit = '400kB'").await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    let text = "x".repeat(12_000);
    let parts: Vec<String> = (1..=40)
        .map(|i| format!("INSERT INTO bigt VALUES ('2026-01-01', {i}, '{text}')"))
        .collect();
    let msgs = raw_simple(&mut stream, &parts.join("; ")).await;
    assert!(error_code(&msgs).is_none(), "batch must succeed: {msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    let msgs = raw_simple(&mut stream, "SELECT count(*) FROM bigt").await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("count row");
    assert_eq!(decode_text_row(&row.1)[0].as_deref(), Some("40"));
    let _ = raw_simple(&mut stream, "RESET esuyo_query_memory_limit").await;
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_multi_statement_ddl_boundary_is_documented() {
    // Statements the explicit transaction cannot hold are segment
    // boundaries in an implicit block (documented deviation in
    // docs/PROTOCOL.md): the preceding segment commits and the DDL
    // runs in autocommit, so a later failure does not roll it back.
    // This test pins that documented behaviour; changing it means
    // updating PROTOCOL.md in the same change.
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    let sql = format!(
        "{}; CREATE TABLE sq378u (x LONG); INSERT INTO sq378u VALUES ('BAD')",
        trade_insert("SQ4A", "1")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_some(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    // Boundary committed SQ4A; the created table exists and is empty.
    assert_eq!(raw_sym_count(&mut stream, "SQ4A").await, "1");
    let msgs = raw_simple(&mut stream, "SELECT count(*) FROM sq378u").await;
    assert!(error_code(&msgs).is_none(), "sq378u must exist: {msgs:?}");
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("count row");
    assert_eq!(decode_text_row(&row.1)[0].as_deref(), Some("0"));
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Extended protocol: parameters, results, describe, reuse
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn extended_typed_parameters() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    // int8 (binary via tokio-postgres' typed prepare)
    let stmt = client
        .prepare_typed(
            "SELECT sym, qty FROM trades WHERE qty > $1 ORDER BY qty",
            &[Type::INT8],
        )
        .await
        .expect("prepare int8");
    let rows = client.query(&stmt, &[&30i64]).await.expect("int8 query");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, String>(0), "AAPL");
    assert_eq!(rows[0].get::<_, i64>(1), 50);

    // int4
    let stmt = client
        .prepare_typed("SELECT count(*) FROM trades WHERE qty > $1", &[Type::INT4])
        .await
        .expect("prepare int4");
    let rows = client.query(&stmt, &[&60i32]).await.expect("int4 query");
    assert_eq!(rows[0].get::<_, i64>(0), 1);

    // float8
    let stmt = client
        .prepare_typed(
            "SELECT sym FROM trades WHERE px > $1 ORDER BY px",
            &[Type::FLOAT8],
        )
        .await
        .expect("prepare float8");
    let rows = client
        .query(&stmt, &[&300.0f64])
        .await
        .expect("float8 query");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "MSFT");

    // float4
    let stmt = client
        .prepare_typed("SELECT count(*) FROM trades WHERE px < $1", &[Type::FLOAT4])
        .await
        .expect("prepare float4");
    let rows = client
        .query(&stmt, &[&200.0f32])
        .await
        .expect("float4 query");
    assert_eq!(rows[0].get::<_, i64>(0), 3);

    // bool
    let stmt = client
        .prepare_typed("SELECT count(*) FROM trades WHERE flag = $1", &[Type::BOOL])
        .await
        .expect("prepare bool");
    let rows = client.query(&stmt, &[&true]).await.expect("bool query");
    assert_eq!(rows[0].get::<_, i64>(0), 3);
    let rows = client
        .query(&stmt, &[&false])
        .await
        .expect("bool query false");
    assert_eq!(rows[0].get::<_, i64>(0), 1);

    // text / varchar
    let stmt = client
        .prepare_typed(
            "SELECT count(*) FROM trades WHERE sym = $1",
            &[Type::VARCHAR],
        )
        .await
        .expect("prepare varchar");
    let rows = client
        .query(&stmt, &[&"AAPL"])
        .await
        .expect("varchar query");
    assert_eq!(rows[0].get::<_, i64>(0), 3);

    // NULL parameter (typed text)
    let rows = client
        .query(&stmt, &[&Option::<&str>::None])
        .await
        .expect("null param query");
    assert_eq!(rows[0].get::<_, i64>(0), 0, "sym = NULL matches nothing");

    // Untyped prepare with a string parameter (server infers the type).
    let stmt = client
        .prepare("SELECT px FROM trades WHERE sym = $1 ORDER BY ts LIMIT 1")
        .await
        .expect("prepare untyped");
    let rows = client
        .query(&stmt, &[&"MSFT"])
        .await
        .expect("untyped query");
    assert_eq!(rows[0].get::<_, f64>(0), 402.25);

    // Typed getters on every result kind.
    let stmt = client
        .prepare("SELECT qty, px, flag, sym FROM trades ORDER BY ts LIMIT 1")
        .await
        .expect("prepare mixed");
    let rows = client.query(&stmt, &[]).await.expect("mixed query");
    assert_eq!(rows[0].get::<_, i64>(0), 100);
    assert_eq!(rows[0].get::<_, f64>(1), 191.5);
    assert!(rows[0].get::<_, bool>(2));
    assert_eq!(rows[0].get::<_, String>(3), "AAPL");

    // Wrong parameter count is a client-facing error, connection survives.
    let stmt = client
        .prepare_typed("SELECT count(*) FROM trades WHERE qty > $1", &[Type::INT8])
        .await
        .expect("prepare again");
    assert!(client.query(&stmt, &[&1i64, &2i64]).await.is_err());
    let rows = client.query("SELECT 1", &[]).await.expect("still usable");
    assert_eq!(rows[0].get::<_, i32>(0), 1);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn extended_describe_before_bind_reports_types() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    let stmt = client
        .prepare_typed(
            "SELECT px, qty FROM trades WHERE ts > $1 AND qty < $2",
            &[Type::TIMESTAMP, Type::INT8],
        )
        .await
        .expect("prepare_typed describes");
    assert_eq!(stmt.params().len(), 2);
    assert_eq!(stmt.params()[0].oid(), Type::TIMESTAMP.oid());
    assert_eq!(stmt.params()[1].oid(), Type::INT8.oid());
    assert_eq!(stmt.columns().len(), 2);
    assert_eq!(stmt.columns()[0].type_().oid(), Type::FLOAT8.oid());
    assert_eq!(stmt.columns()[1].type_().oid(), Type::INT8.oid());

    // Describe of a non-SELECT statement reports NoData.
    let stmt = client
        .prepare("INSERT INTO trades VALUES ('2026-12-11 13:00:00', 'X', 1.0, 1, true)")
        .await
        .expect("prepare insert");
    assert!(
        stmt.columns().is_empty(),
        "INSERT describe should be NoData"
    );

    // Timestamp text parameter through extended protocol.
    // R2 now infers the timestamp column type for the bare placeholder, so
    // the text-param shape spells the text cast explicitly.
    let rows = client
        .query(
            "SELECT count(*) FROM trades WHERE ts >= ($1::text)::timestamp",
            &[&"2026-12-11 11:00:00"],
        )
        .await
        .expect("timestamp text param");
    assert_eq!(rows[0].get::<_, i64>(0), 1);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_describe_and_close() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    // Parse + Describe(statement) + Sync, without any Bind: must return
    // ParameterDescription + RowDescription and execute nothing.
    let mut wire = parse_msg(
        "s1",
        "SELECT px FROM trades WHERE qty > $1",
        &[Type::INT8.oid()],
    );
    wire.extend(describe_msg(b'S', "s1"));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(count_kind(&msgs, b'1'), 1, "ParseComplete: {msgs:?}");
    assert_eq!(count_kind(&msgs, b't'), 1, "ParameterDescription expected");
    assert_eq!(count_kind(&msgs, b'T'), 1, "RowDescription expected");
    assert_eq!(count_kind(&msgs, b'D'), 0, "Describe must not execute");
    // ParameterDescription payload: i16 count, then oids.
    let (_, payload) = msgs.iter().find(|(k, _)| *k == b't').expect("paramdesc");
    let n = i16::from_be_bytes([payload[0], payload[1]]);
    assert_eq!(n, 1);
    let oid = u32::from_be_bytes([payload[2], payload[3], payload[4], payload[5]]);
    assert_eq!(oid, Type::INT8.oid());

    // Close the named statement, then Describe it -> error; connection usable.
    let mut wire = frame(b'C', &[b'S', b's', b'1', 0]);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write close");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(
        count_kind(&msgs, b'3'),
        1,
        "CloseComplete expected: {msgs:?}"
    );
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_portal_suspension_honours_max_rows() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    // Insert 3 more rows -> trades has 7 rows total.
    let msgs = raw_simple(
        &mut stream,
        "INSERT INTO trades VALUES ('2026-12-11 12:00:00','TSLA',1.0,1,true),\
         ('2026-12-11 12:01:00','TSLA',2.0,2,true),('2026-12-11 12:02:00','TSLA',3.0,3,true)",
    )
    .await;
    assert!(error_code(&msgs).is_none(), "insert failed: {msgs:?}");

    let mut wire = parse_msg("", "SELECT qty FROM trades ORDER BY ts", &[]);
    wire.extend(bind_msg("", "", &[], &[], &[]));
    stream.write_all(&wire).await.expect("write parse/bind");
    stream.write_all(&flush_msg()).await.expect("flush");

    // Execute in slices of 3: expect PortalSuspended ('s') twice, then
    // CommandComplete on the final slice. No Sync between slices so the
    // unnamed portal stays alive.
    let mut total = 0usize;
    let mut suspended = 0usize;
    loop {
        stream
            .write_all(&execute_msg("", 3))
            .await
            .expect("execute");
        stream.write_all(&flush_msg()).await.expect("flush");
        // Read until PortalSuspended or CommandComplete.
        let mut batch = Vec::new();
        loop {
            let (kind, payload) = read_backend_msg(&mut stream).await.expect("backend msg");
            let done = kind == b's' || kind == b'C';
            if kind == b'D' {
                total += 1;
            }
            batch.push((kind, payload));
            if done {
                break;
            }
        }
        if batch.iter().any(|(k, _)| *k == b's') {
            suspended += 1;
            if suspended > 10 {
                panic!("portal never finishes; fetched {total} rows so far");
            }
        } else {
            break;
        }
    }
    assert_eq!(total, 7, "all rows fetched across suspensions");
    assert!(
        suspended >= 2,
        "expected multiple suspensions, got {suspended}"
    );

    // End the implicit transaction cleanly.
    stream.write_all(&sync_msg()).await.expect("sync");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(ready_status(&msgs), Some(b'I'));
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_binary_parameters_and_results() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    // Binary timestamp param (2026-12-11 10:00:30 UTC) + binary float8 param,
    // binary results.
    let ts_us = pg_us(2026, 12, 11, 10, 0, 30);
    let mut wire = parse_msg(
        "",
        "SELECT ts, px, qty, sym, flag FROM trades WHERE ts >= $1 AND px > $2 ORDER BY ts",
        &[Type::TIMESTAMP.oid(), Type::FLOAT8.oid()],
    );
    wire.extend(bind_msg(
        "",
        "",
        &[1, 1],
        &[
            Some(ts_us.to_be_bytes().to_vec()),
            Some(191.75f64.to_be_bytes().to_vec()),
        ],
        &[1],
    ));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "binary query failed: {msgs:?}");
    let data_rows: Vec<&Vec<u8>> = msgs
        .iter()
        .filter(|(k, _)| *k == b'D')
        .map(|(_, p)| p)
        .collect();
    // AAPL@10:00:30, MSFT@10:01:00 and AAPL@11:00 all match px > 191.75.
    assert_eq!(data_rows.len(), 3, "rows: {msgs:?}");

    let first = decode_raw_row(data_rows[0]);
    assert_eq!(first.len(), 5);
    // ts binary: i64 µs since 2000-01-01 == our parameter value.
    let ts = i64::from_be_bytes(
        first[0]
            .as_deref()
            .expect("ts")
            .try_into()
            .expect("8 bytes"),
    );
    assert_eq!(ts, ts_us);
    let px = f64::from_be_bytes(
        first[1]
            .as_deref()
            .expect("px")
            .try_into()
            .expect("8 bytes"),
    );
    assert_eq!(px, 192.0);
    let qty = i64::from_be_bytes(
        first[2]
            .as_deref()
            .expect("qty")
            .try_into()
            .expect("8 bytes"),
    );
    assert_eq!(qty, 50);
    assert_eq!(first[3].as_deref(), Some(b"AAPL".as_slice()));
    assert_eq!(first[4].as_deref(), Some(&[1u8][..]));

    let second = decode_raw_row(data_rows[1]);
    assert_eq!(second[3].as_deref(), Some(b"MSFT".as_slice()));
    assert_eq!(second[4].as_deref(), Some(&[0u8][..]));

    // Text-format result for the same row shows the formatted timestamp.
    let mut wire = parse_msg("", "SELECT ts FROM trades ORDER BY ts LIMIT 1", &[]);
    wire.extend(bind_msg("", "", &[], &[], &[0]));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write text");
    let msgs = read_until_ready(&mut stream).await;
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("data row");
    let values = decode_text_row(&row.1);
    assert_eq!(values[0].as_deref(), Some("2026-12-11 10:00:00"));
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Session statements + transactions
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn set_show_reset_and_discard() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    client
        .batch_execute("SET application_name = 'myapp'")
        .await
        .expect("set app");
    let rows = client
        .query("SHOW application_name", &[])
        .await
        .expect("show app");
    assert_eq!(rows[0].get::<_, String>(0), "myapp");

    client
        .batch_execute("SET TimeZone TO 'Europe/Berlin'")
        .await
        .expect("set tz");
    let rows = client.query("SHOW timezone", &[]).await.expect("show tz");
    assert_eq!(rows[0].get::<_, String>(0), "Europe/Berlin");

    // Defaults for known parameters.
    let rows = client
        .query("SHOW server_version", &[])
        .await
        .expect("show version");
    assert!(rows[0].get::<_, String>(0).starts_with("16.0"));

    // Unknown parameter -> 42704.
    let err = client
        .query("SHOW no_such_param", &[])
        .await
        .expect_err("unknown show");
    assert_eq!(db_code(&err).as_deref(), Some("42704"));

    // RESET restores the default; DISCARD ALL clears session state.
    client
        .batch_execute("RESET timezone")
        .await
        .expect("reset tz");
    let rows = client
        .query("SHOW timezone", &[])
        .await
        .expect("show timezone");
    assert_eq!(rows[0].get::<_, String>(0), "UTC");
    client.batch_execute("DISCARD ALL").await.expect("discard");
    // Limits-batch: application_name now has a registered default
    // (""), as in PostgreSQL, so DISCARD ALL restores the empty
    // default instead of making SHOW fail. The session value
    // ('myapp') is still forgotten.
    let rows = client
        .query("SHOW application_name", &[])
        .await
        .expect("show app after discard");
    assert_eq!(
        rows[0].get::<_, String>(0),
        "",
        "application_name forgotten after DISCARD ALL"
    );

    // SHOW ALL lists known settings.
    let rows = client.query("SHOW ALL", &[]).await.expect("show all");
    let names: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    assert!(names.contains(&"server_version".to_string()), "{names:?}");
    handle.shutdown().await;
}

/// #176: `set_config` values are per-session state. Two connections
/// interleaved see only their own values; `DISCARD ALL` / `RESET ALL`
/// / `RESET name` clear them (for that session only); the
/// transaction-local form reverts at COMMIT/ROLLBACK and at
/// savepoint rollback; a plain in-transaction set rolls back too.
#[tokio::test(flavor = "multi_thread")]
async fn set_config_is_per_session_and_cleared_by_discard_reset() {
    let engine = seeded_engine();
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;
    let mut a = connect_ok(addr, "esuyo", None).await;
    let mut b = connect_ok(addr, "esuyo", None).await;

    async fn setting(client: &mut Client, name: &str) -> Option<String> {
        let rows = client
            .query(&format!("SELECT current_setting('{name}', true)"), &[])
            .await
            .expect("current_setting probe");
        rows[0].get::<_, Option<String>>(0)
    }
    async fn show(client: &mut Client, name: &str) -> String {
        let rows = client
            .query(&format!("SHOW {name}"), &[])
            .await
            .expect("SHOW probe");
        rows[0].get::<_, String>(0)
    }

    // Isolation: interleaved writes on two connections, N=10 trials.
    // Each connection must only ever read its own value.
    for i in 0..10 {
        a.query(
            &format!("SELECT set_config('sess176.answer', 'A-{i}', false)"),
            &[],
        )
        .await
        .expect("A set_config");
        // B legitimately still holds its own previous-trial value;
        // the assertion is that it is never A's current value.
        let expected_b = if i == 0 {
            None
        } else {
            Some(format!("B-{}", i - 1))
        };
        assert_eq!(
            setting(&mut b, "sess176.answer").await,
            expected_b,
            "trial {i}: B must not see A's value before setting its own"
        );
        b.query(
            &format!("SELECT set_config('sess176.answer', 'B-{i}', false)"),
            &[],
        )
        .await
        .expect("B set_config");
        assert_eq!(
            setting(&mut a, "sess176.answer").await.as_deref(),
            Some(format!("A-{i}").as_str()),
            "trial {i}: A reads its own value"
        );
        assert_eq!(
            setting(&mut b, "sess176.answer").await.as_deref(),
            Some(format!("B-{i}").as_str()),
            "trial {i}: B reads its own value"
        );
    }
    // SHOW on the wire follows the same per-session values.
    assert_eq!(show(&mut a, "sess176.answer").await, "A-9");
    assert_eq!(show(&mut b, "sess176.answer").await, "B-9");

    // DISCARD ALL on A forgets A's values (incl. application_name via
    // set_config) and leaves B untouched.
    a.query("SELECT set_config('application_name', 'poolA', false)", &[])
        .await
        .expect("A set appname");
    a.batch_execute("DISCARD ALL").await.expect("A discard");
    // Custom dotted GUCs stay defined at "" after DISCARD ALL
    // (PostgreSQL placeholder semantics, measured on PG 18.7).
    assert_eq!(setting(&mut a, "sess176.answer").await.as_deref(), Some(""));
    assert_eq!(
        setting(&mut a, "application_name").await.as_deref(),
        Some("")
    );
    assert_eq!(
        setting(&mut b, "sess176.answer").await.as_deref(),
        Some("B-9"),
        "B survives A's DISCARD ALL"
    );

    // Negative control: A can set again after DISCARD and reads it back.
    a.query("SELECT set_config('sess176.answer', 'Aback', false)", &[])
        .await
        .expect("A set again");
    assert_eq!(
        setting(&mut a, "sess176.answer").await.as_deref(),
        Some("Aback")
    );

    // RESET name clears just that name; RESET ALL clears the rest.
    b.batch_execute("RESET sess176.answer")
        .await
        .expect("B reset name");
    assert_eq!(setting(&mut b, "sess176.answer").await.as_deref(), Some(""));
    a.batch_execute("RESET ALL").await.expect("A reset all");
    assert_eq!(setting(&mut a, "sess176.answer").await.as_deref(), Some(""));

    // Transaction-local form: visible inside the block, reverts at
    // COMMIT to the session value; savepoint rollback undoes it too.
    a.query("SELECT set_config('sess176.answer', 'SESS', false)", &[])
        .await
        .expect("A session set");
    a.batch_execute("BEGIN").await.expect("begin");
    a.query("SELECT set_config('sess176.answer', 'LOCAL', true)", &[])
        .await
        .expect("A local set");
    assert_eq!(
        setting(&mut a, "sess176.answer").await.as_deref(),
        Some("LOCAL")
    );
    a.batch_execute("SAVEPOINT sp176").await.expect("savepoint");
    a.query("SELECT set_config('sess176.answer', 'SPLOCAL', true)", &[])
        .await
        .expect("A sp local set");
    a.batch_execute("ROLLBACK TO SAVEPOINT sp176")
        .await
        .expect("rollback to savepoint");
    assert_eq!(
        setting(&mut a, "sess176.answer").await.as_deref(),
        Some("LOCAL"),
        "savepoint rollback restores the pre-savepoint local value"
    );
    a.batch_execute("COMMIT").await.expect("commit");
    assert_eq!(
        setting(&mut a, "sess176.answer").await.as_deref(),
        Some("SESS"),
        "local value reverts at COMMIT"
    );

    // A plain (session) set inside a rolled-back transaction reverts.
    a.batch_execute("BEGIN").await.expect("begin 2");
    a.query("SELECT set_config('sess176.answer', 'INTX', false)", &[])
        .await
        .expect("A in-tx set");
    a.batch_execute("ROLLBACK").await.expect("rollback");
    assert_eq!(
        setting(&mut a, "sess176.answer").await.as_deref(),
        Some("SESS"),
        "in-transaction session set reverts on ROLLBACK"
    );

    // pg_settings follows the session value too (no cross-session leak).
    let rows = b
        .query(
            "SELECT setting FROM pg_settings WHERE name = 'application_name'",
            &[],
        )
        .await
        .expect("pg_settings probe");
    assert_eq!(rows[0].get::<_, String>(0), "");
    handle.shutdown().await;
}

/// `DISCARD ALL` resets the session identity to the login user
/// (pooler reset semantics), enforcement included; `RESET ALL`
/// leaves the role alone; `SET LOCAL ROLE` applies only inside
/// its transaction; a plain `SET ROLE` inside a transaction
/// reverts on ROLLBACK.
#[tokio::test(flavor = "multi_thread")]
async fn discard_all_resets_role_identity() {
    let engine = seeded_engine();
    engine
        .execute("CREATE ROLE plain LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .expect("create plain");
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    async fn identity(client: &mut Client) -> (String, String) {
        let rows = client
            .query("SELECT current_user, session_user", &[])
            .await
            .expect("identity probe");
        (rows[0].get::<_, String>(0), rows[0].get::<_, String>(1))
    }

    // SET ROLE plain: the ungranted table is unreadable.
    client
        .batch_execute("SET ROLE plain")
        .await
        .expect("set role");
    assert_eq!(
        identity(&mut client).await,
        ("plain".to_string(), "esuyo".to_string())
    );
    let err = client
        .query("SELECT px FROM trades", &[])
        .await
        .expect_err("plain must not read trades");
    assert_eq!(db_code(&err).as_deref(), Some("42501"));
    // DISCARD ALL restores the login identity, enforcement included.
    client.batch_execute("DISCARD ALL").await.expect("discard");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    client
        .query("SELECT px FROM trades", &[])
        .await
        .expect("login user reads trades again");
    // Same for SET SESSION AUTHORIZATION.
    client
        .batch_execute("SET SESSION AUTHORIZATION plain")
        .await
        .expect("set session auth");
    assert_eq!(
        identity(&mut client).await,
        ("plain".to_string(), "plain".to_string())
    );
    client
        .batch_execute("DISCARD ALL")
        .await
        .expect("discard 2");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    // RESET ALL leaves the assumed role in place.
    client
        .batch_execute("SET ROLE plain")
        .await
        .expect("set role 2");
    client.batch_execute("RESET ALL").await.expect("reset all");
    assert_eq!(
        identity(&mut client).await,
        ("plain".to_string(), "esuyo".to_string())
    );
    client
        .batch_execute("RESET ROLE")
        .await
        .expect("reset role");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    // SET LOCAL ROLE applies inside its block only (commit).
    client.batch_execute("BEGIN").await.expect("begin");
    client
        .batch_execute("SET LOCAL ROLE plain")
        .await
        .expect("set local role");
    assert_eq!(
        identity(&mut client).await,
        ("plain".to_string(), "esuyo".to_string())
    );
    client.batch_execute("COMMIT").await.expect("commit");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    // SET LOCAL ROLE reverts on rollback too.
    client.batch_execute("BEGIN").await.expect("begin 2");
    client
        .batch_execute("SET LOCAL ROLE plain")
        .await
        .expect("set local role 2");
    client.batch_execute("ROLLBACK").await.expect("rollback");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    // Plain SET ROLE inside a block reverts on rollback.
    client.batch_execute("BEGIN").await.expect("begin 3");
    client
        .batch_execute("SET ROLE plain")
        .await
        .expect("set role 3");
    assert_eq!(
        identity(&mut client).await,
        ("plain".to_string(), "esuyo".to_string())
    );
    client.batch_execute("ROLLBACK").await.expect("rollback 2");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    // DISCARD ALL inside a block is refused (25001); the block's
    // rollback still restores the pre-block identity.
    client.batch_execute("BEGIN").await.expect("begin 4");
    client
        .batch_execute("SET ROLE plain")
        .await
        .expect("set role 4");
    let err = client
        .batch_execute("DISCARD ALL")
        .await
        .expect_err("discard in tx must fail");
    assert_eq!(db_code(&err).as_deref(), Some("25001"));
    client.batch_execute("ROLLBACK").await.expect("rollback 3");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    // SET LOCAL ROLE outside a block has no lasting effect.
    client
        .batch_execute("SET LOCAL ROLE plain")
        .await
        .expect("set local outside tx");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    handle.shutdown().await;
}

/// #167: `DISCARD ALL` deallocates every named prepared statement
/// on the connection (a later Bind fails 26000, as PostgreSQL),
/// clears the session's `currval`/`lastval` state (55000 until the
/// next `nextval`), and `DEALLOCATE ALL` / `DEALLOCATE <name>` /
/// `DISCARD SEQUENCES` do the same for their slice. Another
/// connection's statements and sequence state are untouched, and a
/// statement parsed *after* the discard works (negative controls).
/// Raw extended protocol: real clients re-prepare silently and
/// would hide a surviving statement.
#[tokio::test(flavor = "multi_thread")]
async fn discard_all_deallocates_statements_and_clears_currval() {
    let engine = seeded_engine();
    engine
        .execute("CREATE TABLE seq167 (ts TIMESTAMP, id SERIAL, note TEXT)")
        .expect("create seq167");
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;
    let (mut a, _) = raw_connect(addr, "esuyo").await;
    let (mut b, _) = raw_connect(addr, "esuyo").await;

    async fn ext(stream: &mut TcpStream, frames: Vec<Vec<u8>>) -> Vec<(u8, Vec<u8>)> {
        let mut blob = Vec::new();
        for f in &frames {
            blob.extend_from_slice(f);
        }
        stream.write_all(&blob).await.expect("write ext");
        read_until_ready(stream).await
    }
    fn first_row(msgs: &[(u8, Vec<u8>)]) -> Vec<Option<String>> {
        msgs.iter()
            .find(|(k, _)| *k == b'D')
            .map(|(_, p)| decode_text_row(p))
            .unwrap_or_default()
    }
    fn err_text(msgs: &[(u8, Vec<u8>)]) -> String {
        msgs.iter()
            .find(|(k, _)| *k == b'E')
            .map(|(_, p)| parse_fields(p).get(&b'M').cloned().unwrap_or_default())
            .unwrap_or_default()
    }
    async fn bind_exec(stream: &mut TcpStream, stmt: &str) -> Vec<(u8, Vec<u8>)> {
        ext(
            stream,
            vec![
                bind_msg("", stmt, &[], &[], &[]),
                execute_msg("", 0),
                sync_msg(),
            ],
        )
        .await
    }
    async fn parse_named(stream: &mut TcpStream, name: &str, sql: &str) -> Vec<(u8, Vec<u8>)> {
        ext(stream, vec![parse_msg(name, sql, &[]), sync_msg()]).await
    }
    async fn simple_ok(stream: &mut TcpStream, sql: &str) {
        let msgs = raw_simple(stream, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {}", err_text(&msgs));
    }
    async fn simple_row(stream: &mut TcpStream, sql: &str) -> Vec<Option<String>> {
        let msgs = raw_simple(stream, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {}", err_text(&msgs));
        first_row(&msgs)
    }
    async fn simple_err(stream: &mut TcpStream, sql: &str) -> (Option<String>, String) {
        let msgs = raw_simple(stream, sql).await;
        (error_code(&msgs), err_text(&msgs))
    }

    // Both connections prepare a named statement and advance the
    // sequence, so we can prove A's discard leaves B untouched.
    for (stream, name) in [(&mut a, "sa167"), (&mut b, "sb167")] {
        let msgs = parse_named(stream, name, "SELECT 7").await;
        assert_eq!(error_code(&msgs), None, "parse {name}");
        let msgs = bind_exec(stream, name).await;
        assert_eq!(first_row(&msgs)[0].as_deref(), Some("7"));
        assert!(simple_row(stream, "SELECT nextval('seq167_id_seq')").await[0].is_some());
    }
    let b_currval = simple_row(&mut b, "SELECT currval('seq167_id_seq')").await;
    let b_lastval = simple_row(&mut b, "SELECT lastval()").await;
    assert!(b_currval[0].is_some() && b_lastval[0].is_some());

    // DISCARD ALL on A: named statement gone (26000), currval and
    // lastval undefined (55000 with PostgreSQL's texts).
    simple_ok(&mut a, "DISCARD ALL").await;
    let msgs = bind_exec(&mut a, "sa167").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("26000"));
    assert_eq!(
        err_text(&msgs),
        "prepared statement \"sa167\" does not exist"
    );
    let (code, text) = simple_err(&mut a, "SELECT currval('seq167_id_seq')").await;
    assert_eq!(code.as_deref(), Some("55000"));
    assert_eq!(
        text,
        "currval of sequence \"seq167_id_seq\" is not yet defined in this session"
    );
    let (code, text) = simple_err(&mut a, "SELECT lastval()").await;
    assert_eq!(code.as_deref(), Some("55000"));
    assert_eq!(text, "lastval is not yet defined in this session");

    // Negative control 1: B's statement and sequence state survive.
    let msgs = bind_exec(&mut b, "sb167").await;
    assert_eq!(error_code(&msgs), None, "B statement must survive");
    assert_eq!(first_row(&msgs)[0].as_deref(), Some("7"));
    assert_eq!(
        simple_row(&mut b, "SELECT currval('seq167_id_seq')").await,
        b_currval
    );
    assert_eq!(simple_row(&mut b, "SELECT lastval()").await, b_lastval);

    // Negative control 2: A's sequence continues (not reset), a
    // statement parsed after the discard works.
    let v_after: i64 = simple_row(&mut a, "SELECT nextval('seq167_id_seq')").await[0]
        .as_deref()
        .unwrap()
        .parse()
        .expect("nextval after discard");
    let v_before: i64 = b_currval[0].as_deref().unwrap().parse().expect("b currval");
    assert!(
        v_after > v_before,
        "sequence continues: {v_after} > {v_before}"
    );
    assert_eq!(
        simple_row(&mut a, "SELECT currval('seq167_id_seq')").await[0]
            .as_deref()
            .unwrap()
            .parse::<i64>()
            .unwrap(),
        v_after
    );
    let msgs = parse_named(&mut a, "sa167", "SELECT 8").await;
    assert_eq!(error_code(&msgs), None);
    let msgs = bind_exec(&mut a, "sa167").await;
    assert_eq!(first_row(&msgs)[0].as_deref(), Some("8"));

    // DEALLOCATE ALL removes it again; DEALLOCATE <name> likewise;
    // DEALLOCATE of a missing name is 26000 (PostgreSQL), not a no-op.
    simple_ok(&mut a, "DEALLOCATE ALL").await;
    let msgs = bind_exec(&mut a, "sa167").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("26000"));
    let msgs = parse_named(&mut a, "sa167", "SELECT 9").await;
    assert_eq!(error_code(&msgs), None);
    simple_ok(&mut a, "DEALLOCATE sa167").await;
    let msgs = bind_exec(&mut a, "sa167").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("26000"));
    let (code, text) = simple_err(&mut a, "DEALLOCATE nosuch167").await;
    assert_eq!(code.as_deref(), Some("26000"));
    assert_eq!(text, "prepared statement \"nosuch167\" does not exist");

    // DISCARD SEQUENCES clears only the sequence session state.
    simple_ok(&mut a, "DISCARD SEQUENCES").await;
    let (code, _) = simple_err(&mut a, "SELECT lastval()").await;
    assert_eq!(code.as_deref(), Some("55000"));
    simple_ok(&mut a, "SELECT nextval('seq167_id_seq')").await;

    // The unnamed statement is deallocated by DISCARD ALL too.
    let msgs = parse_named(&mut a, "", "SELECT 10").await;
    assert_eq!(error_code(&msgs), None);
    let msgs = bind_exec(&mut a, "").await;
    assert_eq!(first_row(&msgs)[0].as_deref(), Some("10"));
    simple_ok(&mut a, "DISCARD ALL").await;
    let msgs = bind_exec(&mut a, "").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("26000"));

    handle.shutdown().await;
}

/// Transaction-boundary reconciliation of the frozen
/// `is_superuser` GUC: BEGIN / savepoint / SET LOCAL snapshots
/// restore users AND the GUC triple verbatim — a mid-transaction
/// `ALTER ROLE ... NOSUPERUSER` issued on a second connection
/// must not move the restored value — and `RESET ALL` leaves
/// role+GUC untouched. `current_setting` and `SHOW` must agree
/// at every step. Expectations measured against PostgreSQL 18.7.
#[tokio::test(flavor = "multi_thread")]
async fn is_superuser_guc_reconciled_on_wire() {
    let engine = seeded_engine();
    engine
        .execute("CREATE ROLE boss LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .expect("create boss");
    engine
        .execute("CREATE ROLE plain LOGIN NOSUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .expect("create plain");
    engine.execute("GRANT plain TO boss").expect("grant");
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;
    let mut admin = connect_ok(addr, "esuyo", None).await;

    async fn state(client: &mut Client) -> (String, String, String, String) {
        let rows = client
            .query(
                "SELECT current_user, session_user, current_setting('is_superuser')",
                &[],
            )
            .await
            .expect("state probe");
        let show = client
            .query("SHOW is_superuser", &[])
            .await
            .expect("show probe");
        (
            rows[0].get::<_, String>(0),
            rows[0].get::<_, String>(1),
            rows[0].get::<_, String>(2),
            show[0].get::<_, String>(0),
        )
    }
    async fn expect(client: &mut Client, cu: &str, su: &str, cs: &str, label: &str) {
        let got = state(client).await;
        assert_eq!(got.3, got.2, "{label}: SHOW agrees with current_setting");
        assert_eq!(
            (got.0.as_str(), got.1.as_str(), got.2.as_str()),
            (cu, su, cs),
            "{label}"
        );
    }
    async fn sql(client: &mut Client, stmt: &str) {
        client.batch_execute(stmt).await.expect(stmt);
    }
    async fn alter_boss(admin: &mut Client, sup: bool) {
        admin
            .batch_execute(&format!(
                "ALTER ROLE boss {}",
                if sup { "SUPERUSER" } else { "NOSUPERUSER" }
            ))
            .await
            .expect("alter boss");
    }

    // ROLLBACK restores the BEGIN capture despite a mid-tx ALTER.
    let mut c = connect_ok(addr, "boss", None).await;
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SET ROLE plain").await;
    expect(&mut c, "plain", "boss", "off", "tx set role").await;
    alter_boss(&mut admin, false).await;
    sql(&mut c, "ROLLBACK").await;
    expect(&mut c, "boss", "boss", "on", "tx rollback after alter").await;
    alter_boss(&mut admin, true).await;

    // ROLLBACK of SET SESSION AUTHORIZATION restores the BEGIN
    // session capture (RESET ROLE must not resurrect it).
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SET SESSION AUTHORIZATION plain").await;
    sql(&mut c, "ROLLBACK").await;
    expect(&mut c, "boss", "boss", "on", "tx rollback set auth").await;
    sql(&mut c, "SET ROLE plain").await;
    sql(&mut c, "RESET ROLE").await;
    expect(&mut c, "boss", "boss", "on", "reset role after rollback").await;

    // COMMIT of SET LOCAL ROLE restores the pre-LOCAL capture
    // despite a mid-tx ALTER.
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SET LOCAL ROLE plain").await;
    expect(&mut c, "plain", "boss", "off", "set local").await;
    alter_boss(&mut admin, false).await;
    sql(&mut c, "COMMIT").await;
    expect(&mut c, "boss", "boss", "on", "commit set local after alter").await;
    alter_boss(&mut admin, true).await;

    // COMMIT of SET LOCAL SESSION AUTHORIZATION restores users
    // and the session capture.
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SET LOCAL SESSION AUTHORIZATION plain").await;
    expect(&mut c, "plain", "plain", "off", "set local session auth").await;
    sql(&mut c, "COMMIT").await;
    expect(
        &mut c,
        "boss",
        "boss",
        "on",
        "commit set local session auth",
    )
    .await;
    sql(&mut c, "SET ROLE plain").await;
    sql(&mut c, "RESET ROLE").await;
    expect(
        &mut c,
        "boss",
        "boss",
        "on",
        "reset role after local commit",
    )
    .await;

    // ROLLBACK TO SAVEPOINT restores the savepoint capture
    // despite a mid-tx ALTER.
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SAVEPOINT s1").await;
    sql(&mut c, "SET ROLE plain").await;
    alter_boss(&mut admin, false).await;
    sql(&mut c, "ROLLBACK TO s1").await;
    expect(&mut c, "boss", "boss", "on", "rollback to after alter").await;
    sql(&mut c, "COMMIT").await;
    alter_boss(&mut admin, true).await;

    // ROLLBACK TO of SET SESSION AUTHORIZATION restores the
    // savepoint session capture.
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SAVEPOINT s2").await;
    sql(&mut c, "SET SESSION AUTHORIZATION plain").await;
    sql(&mut c, "ROLLBACK TO s2").await;
    sql(&mut c, "SET ROLE plain").await;
    sql(&mut c, "RESET ROLE").await;
    expect(&mut c, "boss", "boss", "on", "reset role after rollback to").await;
    sql(&mut c, "COMMIT").await;

    // SET LOCAL before the savepoint survives ROLLBACK TO it and
    // reverts at COMMIT; SET LOCAL after it reverts at ROLLBACK TO.
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SET LOCAL ROLE plain").await;
    sql(&mut c, "SAVEPOINT s3").await;
    sql(&mut c, "ROLLBACK TO s3").await;
    expect(&mut c, "plain", "boss", "off", "local survives rollback to").await;
    sql(&mut c, "COMMIT").await;
    expect(&mut c, "boss", "boss", "on", "commit after local+savepoint").await;

    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SAVEPOINT s4").await;
    sql(&mut c, "SET LOCAL ROLE plain").await;
    sql(&mut c, "ROLLBACK TO s4").await;
    expect(&mut c, "boss", "boss", "on", "local reverts at rollback to").await;
    sql(&mut c, "COMMIT").await;

    // RELEASE does not change the live GUC.
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SAVEPOINT s5").await;
    sql(&mut c, "SET ROLE plain").await;
    sql(&mut c, "RELEASE s5").await;
    expect(&mut c, "plain", "boss", "off", "release keeps set role").await;
    sql(&mut c, "ROLLBACK").await;
    expect(&mut c, "boss", "boss", "on", "rollback after release").await;

    // RESET ALL leaves role and GUC untouched.
    sql(&mut c, "SET ROLE plain").await;
    sql(&mut c, "RESET ALL").await;
    expect(&mut c, "plain", "boss", "off", "reset all leaves role").await;
    sql(&mut c, "RESET ROLE").await;
    expect(&mut c, "boss", "boss", "on", "reset role after reset all").await;

    // DISCARD ALL on the wire restores the login capture even
    // after a mid-session ALTER (SHOW included).
    alter_boss(&mut admin, false).await;
    sql(&mut c, "SET ROLE plain").await;
    sql(&mut c, "DISCARD ALL").await;
    expect(&mut c, "boss", "boss", "on", "discard after alter").await;
    alter_boss(&mut admin, true).await;

    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn session_selects_and_unsupported_statements() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    let rows = client
        .query("SELECT version()", &[])
        .await
        .expect("version");
    assert!(rows[0].get::<_, String>(0).contains("16.0"));
    let rows = client.query("SELECT current_database(), current_schema(), current_user, session_user, pg_backend_pid()", &[]).await.expect("session selects");
    assert_eq!(rows[0].get::<_, String>(0), "esuyo");
    assert_eq!(rows[0].get::<_, String>(1), "public");
    assert_eq!(rows[0].get::<_, String>(2), "esuyo");
    assert_eq!(rows[0].get::<_, String>(3), "esuyo");
    assert!(rows[0].get::<_, i64>(4) > 0);

    let rows = client.query("SELECT 1", &[]).await.expect("select 1");
    assert_eq!(rows[0].get::<_, i32>(0), 1);

    for sql in ["LISTEN chan", "NOTIFY chan, 'x'", "UNLISTEN chan"] {
        client
            .batch_execute(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql} must succeed: {e}"));
    }
    // DEALLOCATE is accepted (no-op tag).
    client
        .batch_execute("DEALLOCATE ALL")
        .await
        .expect("deallocate");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transaction_status_bytes_and_failed_transaction() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, msgs) = raw_connect(addr, "esuyo").await;
    assert_eq!(ready_status(&msgs), Some(b'I'), "idle at connect");

    // BEGIN -> 'T'
    let msgs = raw_simple(&mut stream, "BEGIN").await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'T'));

    // A write inside the transaction stages invisibly (real
    // transactions, the TRANSACTIONS design notes).
    let msgs = raw_simple(
        &mut stream,
        "INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'NVDA', 100.0, 1, true)",
    )
    .await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'T'));

    // An error inside the transaction -> 'E'
    let msgs = raw_simple(&mut stream, "SELECT * FROM no_such_table").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P01"));
    assert_eq!(ready_status(&msgs), Some(b'E'));

    // Further statements are rejected with 25P02 until ROLLBACK.
    let msgs = raw_simple(&mut stream, "SELECT 1").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("25P02"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'E'));

    // ROLLBACK ends the block -> 'I' and discards the staged INSERT
    // (real transactions, the TRANSACTIONS design notes).
    let msgs = raw_simple(&mut stream, "ROLLBACK").await;
    assert_eq!(ready_status(&msgs), Some(b'I'), "{msgs:?}");
    let msgs = raw_simple(
        &mut stream,
        "SELECT count(*) FROM trades WHERE sym = 'NVDA'",
    )
    .await;
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("count row");
    assert_eq!(decode_text_row(&row.1)[0].as_deref(), Some("0"));

    // COMMIT path returns to idle as well.
    let msgs = raw_simple(&mut stream, "BEGIN").await;
    assert_eq!(ready_status(&msgs), Some(b'T'));
    let msgs = raw_simple(&mut stream, "COMMIT").await;
    assert_eq!(ready_status(&msgs), Some(b'I'));
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transactions_via_client_commit_and_rollback() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    // Real commit path.
    let tx = client.transaction().await.expect("begin tx");
    tx.execute(
        "INSERT INTO trades VALUES ('2026-12-11 15:00:00', 'AMD', 10.0, 2, true)",
        &[],
    )
    .await
    .expect("insert in tx");
    tx.commit().await.expect("commit");
    let rows = client
        .query("SELECT count(*) FROM trades WHERE sym = $1", &[&"AMD"])
        .await
        .expect("count amd");
    assert_eq!(rows[0].get::<_, i64>(0), 1);

    // Real rollback: the staged insert is discarded.
    let tx = client.transaction().await.expect("begin tx2");
    tx.execute(
        "INSERT INTO trades VALUES ('2026-12-11 16:00:00', 'INTC', 20.0, 3, true)",
        &[],
    )
    .await
    .expect("insert in tx2");
    tx.rollback().await.expect("rollback");
    let rows = client
        .query("SELECT count(*) FROM trades WHERE sym = $1", &[&"INTC"])
        .await
        .expect("count intc");
    assert_eq!(
        rows[0].get::<_, i64>(0),
        0,
        "rollback must discard the staged insert"
    );
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Catalogs + psql introspection SQL
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn catalog_virtual_tables() {
    let engine = seeded_engine();
    let (addr, handle) = start_server(engine.clone(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    // pg_class sees the user table.
    let rows = client
        .query(
            "SELECT relname, relkind FROM pg_class WHERE relname = 'trades'",
            &[],
        )
        .await
        .expect("pg_class");
    assert_eq!(rows.len(), 1);
    // relname is `name` (19) and decodes as String; relkind is the PG
    // single-byte `"char"` type (18), which tokio-postgres has no String
    // decoder for, so read its rendering through the text protocol (D7).
    let relname: String = rows[0].get(0);
    assert_eq!(relname, "trades");
    let msgs = client
        .simple_query("SELECT relkind FROM pg_class WHERE relname = 'trades'")
        .await
        .expect("pg_class relkind");
    let relkind = msgs.into_iter().find_map(|m| match m {
        tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
        _ => None,
    });
    assert_eq!(relkind.as_deref(), Some("r"));

    // pg_catalog-qualified and bare spellings both resolve.
    let rows = client
        .query(
            "SELECT count(*) FROM pg_catalog.pg_class WHERE relname = 'trades'",
            &[],
        )
        .await
        .expect("pg_catalog.pg_class");
    assert_eq!(rows[0].get::<_, i64>(0), 1);

    // pg_attribute join finds the 5 trades columns plus the 6
    // system columns (F10, constraints4: ctid/xmin/cmin/xmax/cmax/
    // tableoid with negative attnums, as in PostgreSQL).
    let rows = client
        .query(
            "SELECT count(*) FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid WHERE c.relname = 'trades'",
            &[],
        )
        .await
        .expect("pg_attribute join");
    assert_eq!(rows[0].get::<_, i64>(0), 11);

    // information_schema views.
    let rows = client
        .query(
            "SELECT table_name FROM information_schema.tables WHERE table_name = 'trades'",
            &[],
        )
        .await
        .expect("is.tables");
    assert_eq!(rows.len(), 1);
    let rows = client
        .query(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'trades' ORDER BY ordinal_position",
            &[],
        )
        .await
        .expect("is.columns");
    let cols: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    assert_eq!(cols, vec!["ts", "sym", "px", "qty", "flag"]);
    let rows = client
        .query(
            "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name",
            &[],
        )
        .await
        .expect("is.schemata");
    let names: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    assert!(names.contains(&"public".to_string()), "{names:?}");
    assert!(
        names.contains(&"information_schema".to_string()),
        "{names:?}"
    );

    // pg_database / pg_namespace / pg_type smoke tests.
    let rows = client
        .query("SELECT datname FROM pg_database", &[])
        .await
        .expect("pg_database");
    assert!(rows.iter().any(|r| r.get::<_, String>(0) == "esuyo"));
    let rows = client
        .query("SELECT nspname FROM pg_namespace ORDER BY nspname", &[])
        .await
        .expect("pg_namespace");
    let names: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    assert!(
        names.contains(&"public".to_string()) && names.contains(&"pg_catalog".to_string()),
        "{names:?}"
    );
    let rows = client
        .query("SELECT typname FROM pg_type WHERE oid = 701", &[])
        .await
        .expect("pg_type");
    assert_eq!(rows[0].get::<_, String>(0), "float8");

    // Stub catalogs exist with the right columns (empty is fine).
    for sql in [
        "SELECT count(*) FROM pg_proc",
        "SELECT count(*) FROM pg_index",
        "SELECT count(*) FROM pg_constraint",
        "SELECT count(*) FROM pg_am",
        "SELECT count(*) FROM pg_tablespace",
        "SELECT count(*) FROM pg_roles",
        "SELECT count(*) FROM pg_settings WHERE name = 'server_version'",
    ] {
        let rows = client
            .query(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows.len(), 1, "{sql}");
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn psql_introspection_sql() {
    // The SQL psql 16 issues for \l, \dt, \d t, \dn and \conninfo
    // (simplified only where the real queries use constructs this engine
    // does not support; the catalogs/functions they touch are real).
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    // \l -> databases list
    let rows = client
        .query("SELECT datname FROM pg_database ORDER BY datname", &[])
        .await
        .expect("\\l");
    assert!(rows.iter().any(|r| r.get::<_, String>(0) == "esuyo"));

    // \dt -> relations in the current schema
    let rows = client
        .query(
            "SELECT relname FROM pg_class WHERE relkind = 'r' AND relnamespace = \
             (SELECT oid FROM pg_namespace WHERE nspname = 'public') ORDER BY relname",
            &[],
        )
        .await
        .expect("\\dt");
    let names: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    assert!(
        names.contains(&"trades".to_string()) && names.contains(&"quotes".to_string()),
        "{names:?}"
    );

    // \d trades -> columns of one table
    let rows = client
        .query(
            "SELECT a.attname FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid \
             WHERE c.relname = 'trades' ORDER BY a.attnum",
            &[],
        )
        .await
        .expect("\\d trades");
    let cols: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    // ORDER BY attnum: the 6 system columns (attnum -6..-1, F10)
    // precede the 5 user columns.
    assert_eq!(
        cols,
        vec!["tableoid", "cmax", "xmax", "cmin", "xmin", "ctid", "ts", "sym", "px", "qty", "flag"]
    );

    // \dn -> schemas
    let rows = client
        .query("SELECT nspname FROM pg_namespace ORDER BY nspname", &[])
        .await
        .expect("\\dn");
    assert!(rows.iter().any(|r| r.get::<_, String>(0) == "public"));

    // \conninfo -> connection identity pieces
    let rows = client
        .query("SELECT current_database(), current_user, version()", &[])
        .await
        .expect("\\conninfo");
    assert_eq!(rows[0].get::<_, String>(0), "esuyo");
    assert_eq!(rows[0].get::<_, String>(1), "esuyo");
    assert!(rows[0].get::<_, String>(2).contains("16.0"));
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Time-series SQL over the wire
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn timeseries_sql_over_wire() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    // SAMPLE BY through a prepared statement.
    let stmt = client
        .prepare("SELECT ts, sym, AVG(px), COUNT(*) FROM trades SAMPLE BY 1h ORDER BY ts, sym")
        .await
        .expect("prepare sample by");
    let rows = client.query(&stmt, &[]).await.expect("sample by");
    // Buckets: 10:00 AAPL x2, 10:00 MSFT x1, 11:00 AAPL x1.
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].get::<_, String>(1), "AAPL");
    assert!((rows[0].get::<_, f64>(2) - 191.75).abs() < 1e-9);
    assert_eq!(rows[0].get::<_, i64>(3), 2);

    // LATEST ON.
    let rows = client
        .query(
            "SELECT sym, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym",
            &[],
        )
        .await
        .expect("latest on");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, String>(0), "AAPL");
    assert_eq!(rows[0].get::<_, i64>(1), 10);
    assert_eq!(rows[1].get::<_, String>(0), "MSFT");
    assert_eq!(rows[1].get::<_, i64>(1), 25);

    // ASOF JOIN: latest quote at or before each trade.
    let rows = client
        .query(
            "SELECT t.sym, q.px FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym",
            &[],
        )
        .await
        .expect("asof join");
    assert_eq!(rows.len(), 4);
    let got: Vec<(String, Option<f64>)> = rows
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, Option<f64>>(1)))
        .collect();
    assert_eq!(got[0], ("AAPL".to_string(), Some(190.0)));
    assert_eq!(got[1], ("AAPL".to_string(), Some(190.0)));
    assert_eq!(got[2], ("MSFT".to_string(), Some(401.0)));
    assert_eq!(got[3], ("AAPL".to_string(), Some(191.9)));
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Grafana-style queries
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn grafana_queries() {
    let engine = seeded_engine();
    let (addr, handle) = start_server(engine.clone(), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    let epoch_1000 = (days_from_civil(2026, 12, 11) * 86_400 + 36_000) as f64;

    // The canonical Grafana shape: epoch-minute buckets as float8 "time".
    let stmt = client
        .prepare(
            "SELECT floor(extract(epoch from ts)/60)*60 AS \"time\", avg(px) AS \"avg\" \
             FROM trades \
             WHERE ts BETWEEN '2026-12-11T10:00:00Z' AND '2026-12-11T11:00:00Z' \
             GROUP BY 1 ORDER BY 1",
        )
        .await
        .expect("prepare grafana");
    // extract() is numeric (PG14+), so floor(...) * 60 is numeric too.
    assert_eq!(stmt.columns()[0].type_().oid(), Type::NUMERIC.oid());
    let rows = simple_text_rows(
        &mut client,
        "SELECT floor(extract(epoch from ts)/60)*60 AS \"time\", avg(px) AS \"avg\" \
         FROM trades \
         WHERE ts BETWEEN '2026-12-11T10:00:00Z' AND '2026-12-11T11:00:00Z' \
         GROUP BY 1 ORDER BY 1",
    )
    .await;
    assert_eq!(rows.len(), 3, "rows: {rows:?}");
    let v = |r: usize, c: usize| rows[r][c].as_deref().unwrap().parse::<f64>().unwrap();
    assert!((v(0, 0) - epoch_1000).abs() < 1e-6);
    assert!((v(0, 1) - 191.75).abs() < 1e-9);
    assert!((v(1, 0) - (epoch_1000 + 60.0)).abs() < 1e-6);
    assert!((v(2, 0) - (epoch_1000 + 3600.0)).abs() < 1e-6);

    // date_part('epoch') and to_timestamp(double).
    let rows = client
        .query(
            "SELECT date_part('epoch', ts) FROM trades ORDER BY ts LIMIT 1",
            &[],
        )
        .await
        .expect("date_part");
    assert!((rows[0].get::<_, f64>(0) - epoch_1000).abs() < 1e-6);
    let rows = simple_text_rows(&mut client, "SELECT to_timestamp(0)").await;
    // to_timestamp returns timestamptz: text timestamps
    // carry six fractional digits (microseconds) plus the session offset.
    assert_eq!(rows[0][0].as_deref(), Some("1970-01-01 00:00:00+00"));

    // date_trunc form.
    let rows = client
        .query(
            "SELECT date_trunc('minute', ts) AS \"time\", avg(px) FROM trades GROUP BY 1 ORDER BY 1",
            &[],
        )
        .await
        .expect("date_trunc");
    assert_eq!(rows.len(), 3);

    // ::timestamp / ::timestamptz casts (timestamptz is treated as UTC).
    let rows = simple_text_rows(
        &mut client,
        "SELECT count(*) FROM trades WHERE ts >= '2026-12-11 10:00:30+00:00'::timestamptz \
         AND ts < '2026-12-12'::timestamp",
    )
    .await;
    assert_eq!(rows[0][0].as_deref(), Some("3"));

    // Cross-check one Grafana result against the engine directly.
    let engine_rows = engine_value_rows(
        &engine,
        "SELECT floor(extract(epoch from ts)/60)*60, avg(px) FROM trades \
         WHERE ts BETWEEN '2026-12-11T10:00:00Z' AND '2026-12-11T11:00:00Z' GROUP BY 1 ORDER BY 1",
    );
    assert_eq!(engine_rows.len(), 3);
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Concurrency, streaming, limits, fuzz
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_clients() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Scram, Some("pw")).await;
    let mut joins = Vec::new();
    for n in 0..16 {
        joins.push(tokio::spawn(async move {
            let client = connect_ok(addr, "esuyo", Some("pw")).await;
            let stmt = client
                .prepare_typed("SELECT count(*) FROM trades WHERE qty > $1", &[Type::INT8])
                .await
                .expect("prepare");
            let rows = client.query(&stmt, &[&(n as i64)]).await.expect("query");
            rows[0].get::<_, i64>(0)
        }));
    }
    for join in joins {
        let count = join.await.expect("task");
        assert!(count >= 1);
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streamed_million_rows() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create big");
    // Seed 1024 rows, then double via INSERT... SELECT to >1M rows.
    let mut values = String::from("INSERT INTO big VALUES ");
    for i in 0..1024 {
        if i > 0 {
            values.push(',');
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S{}', {}.5, {})",
            i / 60,
            i % 60,
            i % 10,
            i,
            i
        ));
    }
    engine.execute(&values).expect("seed big");
    loop {
        let n: i64 = match engine.execute("SELECT count(*) FROM big").expect("count") {
            QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
                Some(Value::Long(v)) => *v,
                other => panic!("unexpected count value {other:?}"),
            },
            other => panic!("unexpected result {other:?}"),
        };
        if n >= 1_000_000 {
            break;
        }
        engine
            .execute("INSERT INTO big SELECT * FROM big")
            .expect("double big");
    }

    let engine = Arc::new(engine);
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;
    let stmt = client
        .prepare("SELECT ts, sym, px, qty FROM big")
        .await
        .expect("prepare big");
    let stream = client
        .query_raw(&stmt, std::iter::empty::<&str>())
        .await
        .expect("stream");
    let mut stream = Box::pin(stream);
    let mut count = 0usize;
    while let Some(row) = stream.next().await {
        let row = row.expect("stream row");
        let _qty = row.get::<_, i64>(3);
        count += 1;
    }
    assert!(count >= 1_000_000, "streamed {count} rows");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn connection_limit_returns_53300() {
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("addr");
    let mut config = base_config(listen, AuthMode::Trust, None);
    config.max_connections = 2;
    let handle = start(seeded_engine(), config).await.expect("start");
    let addr = handle.local_addr();

    // Occupy both slots with raw connections that completed startup.
    let (held1, _) = raw_connect(addr, "esuyo").await;
    let (held2, _) = raw_connect(addr, "esuyo").await;

    // The third connection gets a FATAL 53300 frame.
    let mut third = TcpStream::connect(addr).await.expect("connect third");
    third
        .write_all(&startup_packet("esuyo", "esuyo"))
        .await
        .expect("write");
    let msg = read_backend_msg(&mut third).await.expect("53300 frame");
    assert_eq!(msg.0, b'E');
    let fields = parse_fields(&msg.1);
    assert_eq!(
        fields.get(&b'C').map(String::as_str),
        Some("53300"),
        "{fields:?}"
    );

    // After one held connection goes away, new connections succeed
    // again. Poll on the state with a 30s anti-hang deadline
    // (#244b; was a fixed 40-try budget that a loaded host could
    // exhaust before the server noticed the drop).
    drop(held1);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if connect(addr, "esuyo", None).await.is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "server should accept again after a slot frees"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(held2);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_timeout_closes_connection() {
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("addr");
    let mut config = base_config(listen, AuthMode::Trust, None);
    config.idle_timeout_secs = 1;
    let handle = start(seeded_engine(), config).await.expect("start");
    let addr = handle.local_addr();

    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;
    // Poll for the effect (#244b) instead of sleeping a fixed
    // 1600ms past the 1s idle timeout: read with short timeouts
    // until the server closes the idle connection (EOF), with a
    // 30s anti-hang deadline. Any backend message before EOF means
    // the connection is still being served — a failure.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut closed = false;
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(300), read_backend_msg(&mut stream)).await
        {
            Ok(None) => {
                closed = true;
                break;
            }
            Ok(Some((kind, _))) => {
                panic!(
                    "idle connection still served (backend message kind {}) \
                     instead of being closed by the server",
                    kind as char
                );
            }
            Err(_) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    assert!(
        closed,
        "idle connection should have been closed by the server within 30s"
    );
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fuzz_garbage_connections_do_not_panic_server() {
    // 200 garbage connections are opened at once. The default
    // `max_connections` (100) rejects the overflow with 53300, and the
    // final verification connect can race the release of those permits
    // (the test is about garbage robustness, not the connection cap).
    // Raise the cap above the connection count so the server actually
    // parses every payload instead of rejecting half of them.
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("listen");
    let cfg = PgConfig {
        max_connections: 512,
        ..base_config(listen, AuthMode::Trust, None)
    };
    let handle = start(seeded_engine(), cfg).await.expect("server starts");
    let addr = handle.local_addr();

    // Deterministic pseudo-random garbage (LCG) so the test is stable.
    let mut state = 0x853c_49e6_748f_ea9bu64;
    let mut next_byte = move || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 56) as u8
    };

    let mut joins = Vec::new();
    for i in 0..200 {
        // Generate the payload before spawning (closure must be 'static).
        let garbage: Vec<u8> = match i % 5 {
            0 => (0..64).map(|_| next_byte()).collect(), // pure garbage
            1 => vec![0xFF, 0xFF, 0xFF],                 // truncated header
            2 => vec![b'Q', 0x7F, 0xFF, 0xFF, 0xFF, 1, 2, 3], // huge frame length
            3 => startup_packet("esuyo", "esuyo"),       // valid startup, then slam shut
            _ => {
                let mut v = startup_packet("esuyo", "esuyo");
                v.extend_from_slice(&frame(b'Q', &cstr("SELECT 1")));
                v
            }
        };
        joins.push(tokio::spawn(async move {
            if let Ok(mut stream) = TcpStream::connect(addr).await {
                let _ = stream.write_all(&garbage).await;
                let _ = stream.shutdown().await;
            }
        }));
    }
    for join in joins {
        let _ = join.await;
    }

    // The server is still alive and serving afterwards. The
    // alive-check is a condition wait with a deadline (slowcpu1):
    // under load the accept backlog / connection tasks may still be
    // draining the 200 slammed connections when the first reconnect
    // lands, so a single-shot connect/query can fail transiently on
    // a healthy server. Retry connect+query until the 30s deadline;
    // a dead server still fails (with the last error), and the count
    // assertion on a successful query is unchanged.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let attempt: Result<_, String> = async {
            let client = connect(addr, "esuyo", None)
                .await
                .map_err(|e| e.to_string())?;
            let rows = tokio::time::timeout(
                Duration::from_secs(5),
                client.query("SELECT count(*) FROM trades", &[]),
            )
            .await
            .map_err(|_| "query timed out after 5s".to_string())?
            .map_err(|e| e.to_string())?;
            Ok(rows)
        }
        .await;
        match attempt {
            Ok(rows) => {
                assert_eq!(rows[0].get::<_, i64>(0), 4);
                break;
            }
            Err(e) => {
                assert!(
                    Instant::now() < deadline,
                    "server not serving within 30s after fuzz: {e}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn max_message_bytes_enforced() {
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("addr");
    let mut config = base_config(listen, AuthMode::Trust, None);
    config.max_message_bytes = 1024;
    let handle = start(seeded_engine(), config).await.expect("start");
    let addr = handle.local_addr();
    let client = connect_ok(addr, "esuyo", None).await;

    let mut sql = String::from("SELECT /*");
    sql.push_str(&"x".repeat(4096));
    sql.push_str("*/ 1");
    let err = client
        .simple_query(&sql)
        .await
        .expect_err("oversized query rejected");
    assert_eq!(db_code(&err).as_deref(), Some("54000"), "{err}");
    // Oversized frames are rejected at the transport layer and the
    // connection is closed afterwards (the stream cannot resynchronize
    // past the skipped frame body).
    assert!(
        client.simple_query("SELECT 1").await.is_err(),
        "connection must be closed after a transport-level oversize rejection"
    );
    handle.shutdown().await;
}

/// Phase 7b deferred executemany coalescing: a pipelined batch of
/// Bind/Execute pairs for one INSERT must produce the exact wire
/// sequence (BindComplete, CommandComplete) x N at Sync, and a bad
/// parameter set must commit the prefix, error at the bad execute,
/// and skip the rest of the pipeline.
#[tokio::test(flavor = "multi_thread")]
async fn pipelined_executemany_coalesced_and_prefix_on_error() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let sql = "INSERT INTO trades (ts, sym, px, qty, flag) VALUES ($1,$2,$3,$4,$5)";
    let oids = [
        Type::TIMESTAMP.oid(),
        Type::VARCHAR.oid(),
        Type::FLOAT8.oid(),
        Type::INT8.oid(),
        Type::BOOL.oid(),
    ];
    let mut wire = parse_msg("ins", sql, &oids);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("parse");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(count_kind(&msgs, b'1'), 1, "ParseComplete: {msgs:?}");

    let bind_one = |qty: &str| -> Vec<u8> {
        let params: Vec<Option<Vec<u8>>> = vec![
            Some(b"2026-12-11 12:00:00".to_vec()),
            Some(b"TSLA".to_vec()),
            Some(b"1.5".to_vec()),
            Some(qty.as_bytes().to_vec()),
            Some(b"t".to_vec()),
        ];
        let mut w = bind_msg("", "ins", &[0], &params, &[]);
        w.extend(execute_msg("", 0));
        w
    };

    // 25 pipelined executes, one Sync.
    let mut wire: Vec<u8> = Vec::new();
    for _ in 0..25 {
        wire.extend(bind_one("7"));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    let mut expected: Vec<u8> = Vec::new();
    for _ in 0..25 {
        expected.push(b'2');
        expected.push(b'C');
    }
    expected.push(b'Z');
    assert_eq!(
        kinds, expected,
        "interleaved BindComplete/CommandComplete pairs"
    );
    for (kind, payload) in &msgs {
        if *kind == b'C' {
            assert_eq!(payload, b"INSERT 0 1\0");
        }
    }
    assert_eq!(count_kind(&msgs, b'E'), 0, "no error expected: {msgs:?}");

    let client = connect_ok(addr, "esuyo", None).await;
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count")
        .get(0);
    assert_eq!(n, 29, "seeded 4 + coalesced 25");

    // Error prefix: set index 2 is bad; sets 3,4 must be skipped.
    let mut wire: Vec<u8> = Vec::new();
    for i in 0..5 {
        wire.extend(bind_one(if i == 2 { "not-a-number" } else { "9" }));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline2");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'2', b'C', b'2', b'C', b'2', b'E', b'Z'],
        "prefix pairs, failing BindComplete, ErrorResponse, Ready: {msgs:?}"
    );
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count2")
        .get(0);
    assert_eq!(n, 31, "only the 2 good prefix executes committed");

    // Bind -> Describe(portal) -> Execute -> Sync (the pgjdbc shape):
    // the BindComplete suppressed at Bind time is flushed by the
    // Describe, and the deferred flush at Sync must NOT send it again.
    let mut wire = parse_msg("ins2", sql, &oids);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("parse2");
    let _ = read_until_ready(&mut stream).await;
    let params: Vec<Option<Vec<u8>>> = vec![
        Some(b"2026-12-11 12:10:00".to_vec()),
        Some(b"TSLA".to_vec()),
        Some(b"2.5".to_vec()),
        Some(b"3".to_vec()),
        Some(b"t".to_vec()),
    ];
    let mut wire = bind_msg("", "ins2", &[0], &params, &[]);
    wire.extend(describe_msg(b'P', ""));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("describe pipeline");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'2', b'n', b'C', b'Z'],
        "BindComplete once, NoData, CommandComplete, Ready: {msgs:?}"
    );
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count3")
        .get(0);
    assert_eq!(n, 32, "describe-pipeline insert committed exactly once");

    handle.shutdown().await;
}

/// Phase 7d Bug #16 regression: the psycopg/libpq pipeline shape
/// is Bind -> Describe(portal) -> Execute per row against a named
/// prepared statement and an unnamed portal, all before one Sync.
/// The Describe must not force a per-row flush: the whole
/// pipeline coalesces into one batch and the wire shows
/// (BindComplete, NoData, CommandComplete) per row. The error
/// case keeps (BindComplete, NoData, ErrorResponse) at the
/// failing execute and skips the rest.
#[tokio::test(flavor = "multi_thread")]
async fn pipelined_describe_between_bind_and_execute_coalesces() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let sql = "INSERT INTO trades (ts, sym, px, qty, flag) VALUES ($1,$2,$3,$4,$5)";
    let oids = [
        Type::TIMESTAMP.oid(),
        Type::VARCHAR.oid(),
        Type::FLOAT8.oid(),
        Type::INT8.oid(),
        Type::BOOL.oid(),
    ];
    let mut wire = parse_msg("_pg3_0", sql, &oids);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("parse");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(count_kind(&msgs, b'1'), 1, "ParseComplete: {msgs:?}");

    // libpq shape: named statement, unnamed portal, Describe
    // between Bind and Execute, one Sync for the pipeline.
    let row = |qty: &str| -> Vec<u8> {
        let params: Vec<Option<Vec<u8>>> = vec![
            Some(b"2026-12-11 12:00:00".to_vec()),
            Some(b"TSLA".to_vec()),
            Some(b"1.5".to_vec()),
            Some(qty.as_bytes().to_vec()),
            Some(b"t".to_vec()),
        ];
        let mut w = bind_msg("", "_pg3_0", &[0], &params, &[]);
        w.extend(describe_msg(b'P', ""));
        w.extend(execute_msg("", 0));
        w
    };

    let mut wire: Vec<u8> = Vec::new();
    for _ in 0..25 {
        wire.extend(row("7"));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    let mut expected: Vec<u8> = Vec::new();
    for _ in 0..25 {
        expected.extend_from_slice(b"2nC");
    }
    expected.push(b'Z');
    assert_eq!(
        kinds, expected,
        "interleaved BindComplete/NoData/CommandComplete triples"
    );
    assert_eq!(count_kind(&msgs, b'E'), 0, "no error expected: {msgs:?}");

    let client = connect_ok(addr, "esuyo", None).await;
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count")
        .get(0);
    assert_eq!(n, 29, "seeded 4 + coalesced 25");

    // Error prefix in the same shape: set 2 bad, sets 3-4 skipped.
    let mut wire: Vec<u8> = Vec::new();
    for i in 0..5 {
        wire.extend(row(if i == 2 { "not-a-number" } else { "9" }));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline2");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'2', b'n', b'C', b'2', b'n', b'C', b'2', b'n', b'E', b'Z'],
        "prefix triples, failing BindComplete/NoData/Error, Ready: {msgs:?}"
    );
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count2")
        .get(0);
    assert_eq!(n, 31, "only the 2 good prefix executes committed");

    // A following pipeline still coalesces (sequence reset at Sync).
    let mut wire: Vec<u8> = Vec::new();
    for _ in 0..3 {
        wire.extend(row("5"));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline3");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'2', b'n', b'C', b'2', b'n', b'C', b'2', b'n', b'C', b'Z'],
        "post-error pipeline coalesces again: {msgs:?}"
    );
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count3")
        .get(0);
    assert_eq!(n, 34, "post-error pipeline committed");

    handle.shutdown().await;
}

/// Bug #22 regression: the *unnamed* statement pipeline shape
/// (`Parse("")/Bind("","")/Execute("")` repeated, one Sync per N)
/// must coalesce like the named-statement pipeline instead of
/// flushing the deferred batch at every Parse (which made each
/// row its own append — one WAL group-commit fsync per row on a
/// disk store, ~1k rows/s). Wire order per row is exactly
/// ParseComplete/BindComplete/CommandComplete; an error at row
/// `s` commits the prefix, emits the failing row's preceding
/// ParseComplete/BindComplete, then the ErrorResponse, and
/// skips the rest of the pipeline.
#[tokio::test(flavor = "multi_thread")]
async fn pipelined_unnamed_parse_per_row_coalesces_and_prefix_on_error() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let sql = "INSERT INTO trades (ts, sym, px, qty, flag) VALUES ($1,$2,$3,$4,$5)";
    let oids = [
        Type::TIMESTAMP.oid(),
        Type::VARCHAR.oid(),
        Type::FLOAT8.oid(),
        Type::INT8.oid(),
        Type::BOOL.oid(),
    ];
    let row = |qty: &str| -> Vec<u8> {
        let params: Vec<Option<Vec<u8>>> = vec![
            Some(b"2026-12-11 12:00:00".to_vec()),
            Some(b"TSLA".to_vec()),
            Some(b"1.5".to_vec()),
            Some(qty.as_bytes().to_vec()),
            Some(b"t".to_vec()),
        ];
        let mut w = parse_msg("", sql, &oids);
        w.extend(bind_msg("", "", &[0], &params, &[]));
        w.extend(execute_msg("", 0));
        w
    };

    // 25 unnamed Parse/Bind/Execute triples, one Sync.
    let mut wire: Vec<u8> = Vec::new();
    for _ in 0..25 {
        wire.extend(row("7"));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    let mut expected: Vec<u8> = Vec::new();
    for _ in 0..25 {
        expected.extend_from_slice(b"12C");
    }
    expected.push(b'Z');
    assert_eq!(
        kinds, expected,
        "interleaved ParseComplete/BindComplete/CommandComplete triples: {msgs:?}"
    );
    assert_eq!(count_kind(&msgs, b'E'), 0, "no error expected: {msgs:?}");

    let client = connect_ok(addr, "esuyo", None).await;
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count")
        .get(0);
    assert_eq!(n, 29, "seeded 4 + coalesced 25");

    // Error prefix in the unnamed shape: row 2 bad, rows 3-4 skipped.
    let mut wire: Vec<u8> = Vec::new();
    for i in 0..5 {
        wire.extend(row(if i == 2 { "not-a-number" } else { "9" }));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline2");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'1', b'2', b'C', b'1', b'2', b'C', b'1', b'2', b'E', b'Z'],
        "prefix triples, failing ParseComplete/BindComplete/Error, Ready: {msgs:?}"
    );
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count2")
        .get(0);
    assert_eq!(n, 31, "only the 2 good prefix executes committed");

    // A following pipeline still coalesces (sequence reset at Sync).
    let mut wire: Vec<u8> = Vec::new();
    for _ in 0..3 {
        wire.extend(row("5"));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline3");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'1', b'2', b'C', b'1', b'2', b'C', b'1', b'2', b'C', b'Z'],
        "post-error unnamed pipeline coalesces again: {msgs:?}"
    );

    // Unnamed Parse + Bind/Describe(portal)/Execute per row: the
    // deferred NoData and ParseComplete markers interleave.
    let row_d = |qty: &str| -> Vec<u8> {
        let params: Vec<Option<Vec<u8>>> = vec![
            Some(b"2026-12-11 12:00:00".to_vec()),
            Some(b"TSLA".to_vec()),
            Some(b"1.5".to_vec()),
            Some(qty.as_bytes().to_vec()),
            Some(b"t".to_vec()),
        ];
        let mut w = parse_msg("", sql, &oids);
        w.extend(bind_msg("", "", &[0], &params, &[]));
        w.extend(describe_msg(b'P', ""));
        w.extend(execute_msg("", 0));
        w
    };
    let mut wire: Vec<u8> = Vec::new();
    for _ in 0..4 {
        wire.extend(row_d("3"));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline4");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![
            b'1', b'2', b'n', b'C', b'1', b'2', b'n', b'C', b'1', b'2', b'n', b'C', b'1', b'2',
            b'n', b'C', b'Z'
        ],
        "ParseComplete/BindComplete/NoData/CommandComplete quads: {msgs:?}"
    );
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count4")
        .get(0);
    assert_eq!(n, 38, "31 + post-error 3 + describe-pipeline 4");

    handle.shutdown().await;
}

/// Bug #22 durability: rows coalesced from an unnamed
/// Parse-per-row pipeline are durable after a server restart on
/// a disk store (the batch lands in one append whose flush
/// completes before the Syncs ReadyForQuery acknowledgement).
#[tokio::test(flavor = "multi_thread")]
async fn pipelined_unnamed_parse_durable_across_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, flag BOOLEAN)",
        )
        .expect("create");
    let (addr, handle) = start_server(engine.clone(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let sql = "INSERT INTO trades (ts, sym, px, qty, flag) VALUES ($1,$2,$3,$4,$5)";
    let oids = [
        Type::TIMESTAMP.oid(),
        Type::VARCHAR.oid(),
        Type::FLOAT8.oid(),
        Type::INT8.oid(),
        Type::BOOL.oid(),
    ];
    let mut wire: Vec<u8> = Vec::new();
    for i in 0..10 {
        let params: Vec<Option<Vec<u8>>> = vec![
            Some(b"2026-12-11 12:00:00".to_vec()),
            Some(format!("SYM{i}").into_bytes()),
            Some(b"1.5".to_vec()),
            Some(b"7".to_vec()),
            Some(b"t".to_vec()),
        ];
        wire.extend(parse_msg("", sql, &oids));
        wire.extend(bind_msg("", "", &[0], &params, &[]));
        wire.extend(execute_msg("", 0));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(count_kind(&msgs, b'1'), 10, "ParseCompletes: {msgs:?}");
    assert_eq!(count_kind(&msgs, b'C'), 10, "CommandCompletes: {msgs:?}");
    assert_eq!(count_kind(&msgs, b'E'), 0, "no error expected: {msgs:?}");

    handle.shutdown().await;
    drop(engine);

    let reopened = Engine::open(dir.path()).expect("reopen disk engine");
    let rows = engine_value_rows(&reopened, "SELECT COUNT(*) FROM trades");
    assert_eq!(
        rows[0][0],
        Value::Long(10),
        "coalesced rows survive restart"
    );
    let rows = engine_value_rows(&reopened, "SELECT sym FROM trades WHERE qty = 7");
    assert_eq!(rows.len(), 10, "distinct symbols persisted: {rows:?}");
}

// ---------------------------------------------------------------------------
// N2: smallint / integer / real on the wire (design §12, §15)
// ---------------------------------------------------------------------------

fn numeric_engine() -> Arc<Engine> {
    let engine = Engine::in_memory();
    for sql in [
        "CREATE TABLE nums (ts TIMESTAMP, s SMALLINT, i INTEGER, r REAL)",
        "INSERT INTO nums VALUES \
         ('2026-12-11 10:00:00', 7, 42, 0.1), \
         ('2026-12-11 10:01:00', NULL, NULL, NULL), \
         ('2026-12-11 10:02:00', -32767, -2147483647, 2.5)",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    Arc::new(engine)
}

/// RowDescription for narrow columns carries the PG type OIDs
/// (21 int2, 23 int4, 700 float4) and fixed widths (2/4/4).
#[tokio::test(flavor = "multi_thread")]
async fn raw_row_description_oids_for_narrow_types() {
    let (addr, handle) = start_server(numeric_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let mut wire = parse_msg("", "SELECT ts, s, i, r FROM nums", &[]);
    wire.extend(describe_msg(b'S', ""));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write describe");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "describe failed: {msgs:?}");
    let desc = msgs
        .iter()
        .find(|(k, _)| *k == b'T')
        .expect("row description");
    // Field: name\0, table oid i32, attr i16, type oid i32,
    // typlen i16, typmod i32, format i16.
    let p = &desc.1;
    let n = i16::from_be_bytes([p[0], p[1]]) as usize;
    let mut i = 2usize;
    let mut oids = Vec::new();
    let mut lens = Vec::new();
    for _ in 0..n {
        while p[i] != 0 {
            i += 1;
        }
        i += 1; // name NUL
        i += 4; // table oid
        i += 2; // attr
        oids.push(i32::from_be_bytes(p[i..i + 4].try_into().expect("oid")));
        i += 4;
        lens.push(i16::from_be_bytes(p[i..i + 2].try_into().expect("len")));
        i += 2;
        i += 4; // typmod
        i += 2; // format
    }
    assert_eq!(
        oids,
        vec![1114, 21, 23, 700],
        "timestamp, int2, int4, float4"
    );
    assert_eq!(lens, vec![8, 2, 4, 4]);

    handle.shutdown().await;
}

/// Binary parameters at PG widths (INT2 2 B, INT4 4 B, FLOAT4 4 B)
/// round-trip; binary results come back at the same widths; a
/// bad-length binary INT2 and an out-of-range text INT2 parameter
/// are rejected without killing the connection; text results for
/// `real` use the f32 shortest form.
#[tokio::test(flavor = "multi_thread")]
async fn raw_binary_narrow_types_round_trip_and_param_rejects() {
    let (addr, handle) = start_server(numeric_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    // Binary params at PG widths, binary results.
    let sql = "SELECT s, i, r FROM nums WHERE s = $1 AND i = $2 AND r > $3";
    let mut wire = parse_msg("", sql, &[21, 23, 700]);
    wire.extend(bind_msg(
        "",
        "",
        &[1, 1, 1],
        &[
            Some(7i16.to_be_bytes().to_vec()),
            Some(42i32.to_be_bytes().to_vec()),
            Some(0.05f32.to_be_bytes().to_vec()),
        ],
        &[1],
    ));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write binary");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "binary query failed: {msgs:?}");
    let rows: Vec<&Vec<u8>> = msgs
        .iter()
        .filter(|(kind, _)| *kind == b'D')
        .map(|(_, p)| p)
        .collect();
    assert_eq!(rows.len(), 1, "rows: {msgs:?}");
    let vals = decode_raw_row(rows[0]);
    assert_eq!(
        vals[0].as_deref(),
        Some(&7i16.to_be_bytes()[..]),
        "int2 width"
    );
    assert_eq!(
        vals[1].as_deref(),
        Some(&42i32.to_be_bytes()[..]),
        "int4 width"
    );
    assert_eq!(
        vals[2].as_deref(),
        Some(&0.1f32.to_be_bytes()[..]),
        "float4 value"
    );

    // Text-format real result: shortest f32 text, not the f64 expansion.
    let mut wire = parse_msg("", "SELECT r FROM nums WHERE s = 7", &[]);
    wire.extend(bind_msg("", "", &[], &[], &[0]));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write text result");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("data row");
    assert_eq!(decode_text_row(&row.1)[0].as_deref(), Some("0.1"));

    // Bad binary length for INT2 (3 bytes) -> invalid parameter value.
    let mut wire = parse_msg("", "SELECT CAST($1 AS smallint)", &[21]);
    wire.extend(bind_msg("", "", &[1], &[Some(vec![0, 7, 9])], &[]));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write bad length");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("22023"),
        "bad INT2 length must be 22023: {msgs:?}"
    );

    // Text INT2 parameter out of range -> 22003.
    let mut wire = parse_msg("", "SELECT CAST($1 AS smallint)", &[21]);
    wire.extend(bind_msg("", "", &[0], &[Some(b"40000".to_vec())], &[]));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write text range");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("22003"),
        "smallint out of range must be 22003: {msgs:?}"
    );

    // Text FLOAT4 parameter round-trips through f32 text.
    let mut wire = parse_msg("", "SELECT CAST($1 AS real)", &[700]);
    wire.extend(bind_msg("", "", &[0], &[Some(b"0.1".to_vec())], &[0]));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write float4 text");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("data row");
    assert_eq!(decode_text_row(&row.1)[0].as_deref(), Some("0.1"));

    handle.shutdown().await;
}

/// Through tokio-postgres: RowDescription OIDs are INT2/INT4/FLOAT4,
/// binary typed parameters at those widths insert and read back,
/// and an out-of-range text parameter surfaces as 22003.
#[tokio::test(flavor = "multi_thread")]
async fn wire_typed_binary_params_and_results() {
    let (addr, handle) = start_server(numeric_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    let stmt = client
        .prepare("SELECT s, i, r FROM nums")
        .await
        .expect("prepare");
    let oids: Vec<u32> = stmt.columns().iter().map(|c| c.type_().oid()).collect();
    assert_eq!(
        oids,
        vec![Type::INT2.oid(), Type::INT4.oid(), Type::FLOAT4.oid()]
    );

    // Binary INSERT with typed narrow parameters.
    let ins = client
        .prepare_typed(
            "INSERT INTO nums VALUES ('2026-12-11 12:00:00', $1, $2, $3)",
            &[Type::INT2, Type::INT4, Type::FLOAT4],
        )
        .await
        .expect("prepare insert");
    let n = client
        .execute(&ins, &[&-12345i16, &-2147483647i32, &2.5f32])
        .await
        .expect("binary insert");
    assert_eq!(n, 1);

    // Read back: binary results decode as i16/i32/f32.
    let stmt = client
        .prepare("SELECT s, i, r FROM nums WHERE s = -12345")
        .await
        .expect("prepare select");
    let row = client.query_one(&stmt, &[]).await.expect("select");
    assert_eq!(row.get::<_, i16>(0), -12345);
    assert_eq!(row.get::<_, i32>(1), -2147483647);
    assert_eq!(row.get::<_, f32>(2), 2.5f32);

    // Parameter expressions at the narrow widths.
    let stmt = client
        .prepare_typed(
            "SELECT CAST($1 AS smallint), CAST($2 AS integer), CAST($3 AS real)",
            &[Type::INT2, Type::INT4, Type::FLOAT4],
        )
        .await
        .expect("prepare casts");
    let row = client
        .query_one(&stmt, &[&7i16, &42i32, &0.1f32])
        .await
        .expect("casts");
    assert_eq!(row.get::<_, i16>(0), 7);
    assert_eq!(row.get::<_, i32>(1), 42);
    assert_eq!(row.get::<_, f32>(2), 0.1f32);

    // Text parameter out of smallint range -> 22003. R2 infers the cast's
    // target type for a bare placeholder, so spell the text input cast.
    let err = client
        .query("SELECT CAST($1::text AS smallint)", &[&"40000"])
        .await
        .expect_err("cast overflow must error");
    assert_eq!(db_code(&err).as_deref(), Some("22003"), "{err:?}");

    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Review-tz pgwire defects: #2 (extended-protocol multi-partition
// session zone), #5 (COPY FROM zone), #8 (aware binary parameter
// type), #17 (COPY TO zone), #20 (transactional SET).
// ---------------------------------------------------------------------------

/// Binary `timestamptz` parameter value (microseconds since
/// 2000-01-01) without needing tokio-postgres' chrono feature.
#[derive(Debug)]
struct PgTsBinary(i64);

impl tokio_postgres::types::ToSql for PgTsBinary {
    fn accepts(ty: &Type) -> bool {
        matches!(ty, &Type::TIMESTAMPTZ | &Type::TIMESTAMP | &Type::UNKNOWN)
    }
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Send + Sync>> {
        out.extend_from_slice(&self.0.to_be_bytes());
        Ok(tokio_postgres::types::IsNull::No)
    }
    tokio_postgres::types::to_sql_checked!();
}

/// Binary `timestamptz` result value (microseconds since
/// 2000-01-01); `&[u8]` only accepts BYTEA columns, so read the
/// raw 8 bytes through a dedicated `FromSql` wrapper.
#[derive(Debug)]
struct PgTsOut(i64);

impl<'a> tokio_postgres::types::FromSql<'a> for PgTsOut {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let arr: [u8; 8] = raw.try_into().map_err(|_| "bad timestamptz width")?;
        Ok(PgTsOut(i64::from_be_bytes(arr)))
    }
    fn accepts(ty: &Type) -> bool {
        matches!(ty, &Type::TIMESTAMPTZ | &Type::TIMESTAMP)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_tz_session_copy_and_params() {
    use futures::SinkExt as _;

    let engine = Arc::new(Engine::in_memory());
    for sql in [
        "CREATE TABLE mp (ts TIMESTAMP, tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE)",
        "INSERT INTO mp VALUES \
         ('2024-11-03 05:30:00', TIMESTAMPTZ '2024-11-03 05:30:00+00', 'A', 2), \
         ('2024-02-10 05:30:00', TIMESTAMPTZ '2024-02-10 05:30:00+00', 'A', 4)",
        "CREATE TABLE cf (ts TIMESTAMP, tz TIMESTAMPTZ, sym SYMBOL)",
        "CREATE TABLE ct (ts TIMESTAMP, tz TIMESTAMPTZ, sym SYMBOL)",
        "INSERT INTO ct VALUES ('2024-01-15 12:00:00', '2024-01-15 17:00:00+00', 'A')",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    // Defect #20: SET is transactional; interval form accepted;
    // SHOW canonicalises case.
    simple_text_rows(&mut client, "SET TIME ZONE 'America/New_York'").await;
    simple_text_rows(&mut client, "BEGIN").await;
    simple_text_rows(&mut client, "SET TIME ZONE 'UTC'").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("UTC".to_string())]]
    );
    simple_text_rows(&mut client, "ROLLBACK").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("America/New_York".to_string())]],
        "ROLLBACK must restore the BEGIN-time session zone"
    );
    simple_text_rows(&mut client, "SET TIME ZONE 'asia/kolkata'").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("Asia/Kolkata".to_string())]]
    );
    simple_text_rows(&mut client, "SET TIME ZONE INTERVAL '5 hours'").await;
    assert_eq!(
        simple_text_rows(
            &mut client,
            "SELECT (TIMESTAMPTZ '2024-01-15 12:00:00+00')::text"
        )
        .await,
        vec![vec![Some("2024-01-15 17:00:00+05".to_string())]]
    );

    // Defect #2 over the extended protocol (binary params/results):
    // multi-partition TIMESTAMPTZ text rendering uses the session
    // zone; the instant itself is unchanged.
    simple_text_rows(&mut client, "SET TIME ZONE 'America/New_York'").await;
    let stmt = client
        .prepare_typed("SELECT (tz)::text FROM mp WHERE px = $1", &[Type::FLOAT8])
        .await
        .expect("prepare tz text");
    let row = client
        .query_one(&stmt, &[&2.0f64])
        .await
        .expect("extended tz text");
    assert_eq!(row.get::<_, String>(0), "2024-11-03 01:30:00-04");
    let stmt = client
        .prepare_typed("SELECT tz FROM mp WHERE px = $1", &[Type::FLOAT8])
        .await
        .expect("prepare tz bytes");
    let row = client
        .query_one(&stmt, &[&2.0f64])
        .await
        .expect("extended tz binary");
    assert_eq!(stmt.columns()[0].type_(), &Type::TIMESTAMPTZ);
    assert_eq!(
        row.get::<_, PgTsOut>(0).0,
        (1_730_611_800i64 - 946_684_800) * 1_000_000,
        "stored instant is 2024-11-03 05:30:00Z regardless of session zone"
    );

    // Defect #8: a bare aware (binary timestamptz) parameter keeps
    // its type: Describe reports OID 1184, pg_typeof agrees, and
    // the binary result value round-trips.
    // Typed prepare mirrors a real driver (psycopg) sending the
    // timestamptz type OID hint for an aware parameter value.
    let stmt = client
        .prepare_typed("SELECT $1", &[Type::TIMESTAMPTZ])
        .await
        .expect("prepare bare param");
    // 2024-01-15 12:00:00+05:30 == 06:30:00Z == epoch 1705300200.
    let pg_us = (1_705_300_200i64 - 946_684_800) * 1_000_000;
    let row = client
        .query_one(&stmt, &[&PgTsBinary(pg_us)])
        .await
        .expect("bare aware param");
    assert_eq!(
        stmt.columns()[0].type_(),
        &Type::TIMESTAMPTZ,
        "bare aware parameter must describe as timestamptz (1184)"
    );
    assert_eq!(row.get::<_, PgTsOut>(0).0, pg_us);
    let stmt = client
        .prepare_typed("SELECT pg_typeof($1)", &[Type::TIMESTAMPTZ])
        .await
        .expect("prepare pg_typeof param");
    let row = client
        .query_one(&stmt, &[&PgTsBinary(pg_us)])
        .await
        .expect("pg_typeof aware param");
    assert_eq!(row.get::<_, String>(0), "timestamp with time zone");

    // Defect #5: COPY FROM offset-less TIMESTAMPTZ text reads in
    // the session zone (New York here), like INSERT.
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY cf FROM STDIN WITH (FORMAT csv)")
        .await
        .expect("copy in");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from_static(
        b"2024-01-15 12:00:00,2024-01-15 12:00:00,N1\n",
    ))
    .await
    .expect("copy chunk");
    sink.finish().await.expect("copy finish");
    assert_eq!(
        simple_text_rows(&mut client, "SELECT (tz)::text FROM cf").await,
        vec![vec![Some("2024-01-15 12:00:00-05".to_string())]],
        "COPY FROM must decode offset-less timestamptz in the session zone"
    );
    simple_text_rows(&mut client, "SET TIME ZONE 'UTC'").await;
    assert_eq!(
        simple_text_rows(&mut client, "SELECT (tz)::text FROM cf").await,
        vec![vec![Some("2024-01-15 17:00:00+00".to_string())]]
    );

    // Defect #17: COPY TO text renders TIMESTAMPTZ in the session
    // zone, on both the streaming (plain table) and materialised
    // (COPY (SELECT...)) paths.
    simple_text_rows(&mut client, "SET TIME ZONE 'America/New_York'").await;
    for stmt_sql in [
        "COPY ct TO STDOUT WITH (FORMAT text)",
        "COPY (SELECT tz FROM ct) TO STDOUT WITH (FORMAT text)",
    ] {
        let stream = client
            .copy_out(stmt_sql)
            .await
            .unwrap_or_else(|e| panic!("copy out {stmt_sql}: {e}"));
        tokio::pin!(stream);
        let mut data = Vec::new();
        while let Some(chunk) = stream.next().await {
            data.extend_from_slice(&chunk.expect("copy chunk"));
        }
        let text = String::from_utf8_lossy(&data);
        assert!(
            text.contains("2024-01-15 12:00:00-05"),
            "COPY TO must render in session zone ({stmt_sql}): {text:?}"
        );
    }

    handle.shutdown().await;
}

/// N21: `SET LOCAL TIME ZONE` outside a transaction block is a no-op;
/// inside one it applies for the block only and reverts at both
/// COMMIT and ROLLBACK.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_set_local_time_zone_scoping() {
    let engine = Arc::new(Engine::in_memory());
    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    simple_text_rows(&mut client, "SET TIME ZONE 'UTC'").await;
    // Outside a transaction block: no-op (PostgreSQL also emits a
    // 25001 notice, which tokio-postgres does not surface here).
    simple_text_rows(&mut client, "SET LOCAL TIME ZONE 'America/New_York'").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("UTC".to_string())]],
        "SET LOCAL outside a transaction must not change the session zone"
    );

    // Inside a block: applies, then reverts at COMMIT.
    simple_text_rows(&mut client, "BEGIN").await;
    simple_text_rows(&mut client, "SET LOCAL TIME ZONE 'America/New_York'").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("America/New_York".to_string())]]
    );
    assert_eq!(
        simple_text_rows(
            &mut client,
            "SELECT (TIMESTAMPTZ '2024-01-15 17:00:00+00')::text"
        )
        .await,
        vec![vec![Some("2024-01-15 12:00:00-05".to_string())]]
    );
    simple_text_rows(&mut client, "COMMIT").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("UTC".to_string())]],
        "SET LOCAL must revert at COMMIT"
    );

    // And at ROLLBACK.
    simple_text_rows(&mut client, "BEGIN").await;
    simple_text_rows(&mut client, "SET LOCAL TIME ZONE 'Asia/Kolkata'").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("Asia/Kolkata".to_string())]]
    );
    simple_text_rows(&mut client, "ROLLBACK").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("UTC".to_string())]],
        "SET LOCAL must revert at ROLLBACK"
    );

    handle.shutdown().await;
}

/// T11 (round 3): a plain SET inside the same transaction as a
/// SET LOCAL survives COMMIT (both orders); ROLLBACK still discards it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_set_local_then_set_survives_commit() {
    let engine = Arc::new(Engine::in_memory());
    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    simple_text_rows(&mut client, "SET TIME ZONE 'UTC'").await;
    simple_text_rows(&mut client, "BEGIN").await;
    simple_text_rows(&mut client, "SET LOCAL TIME ZONE 'Asia/Kolkata'").await;
    simple_text_rows(&mut client, "SET TIME ZONE 'America/New_York'").await;
    simple_text_rows(&mut client, "COMMIT").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("America/New_York".to_string())]],
        "plain SET after SET LOCAL must survive COMMIT"
    );

    simple_text_rows(&mut client, "BEGIN").await;
    simple_text_rows(&mut client, "SET TIME ZONE 'Asia/Kolkata'").await;
    simple_text_rows(&mut client, "SET LOCAL TIME ZONE 'Europe/London'").await;
    simple_text_rows(&mut client, "ROLLBACK").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("America/New_York".to_string())]],
        "ROLLBACK must restore the pre-transaction zone wholesale"
    );

    handle.shutdown().await;
}

/// T8 (round 3): startup `options=-c timezone=...` seeds the session
/// zone, and timezone is reported via ParameterStatus (both cases).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_startup_timezone_option() {
    let engine = Arc::new(Engine::in_memory());
    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    let mut config = tokio_postgres::Config::new();
    config.host("127.0.0.1");
    config.port(addr.port());
    config.user("esuyo");
    config.dbname("esuyo");
    config.options("-c timezone=America/New_York");
    let (mut client, connection) = config
        .connect(NoTls)
        .await
        .unwrap_or_else(|e| panic!("connect with options should succeed: {e}"));
    tokio::spawn(async move {
        let _ = connection.await;
    });
    // tokio-postgres exposes no parameter_status() accessor; the
    // ParameterStatus reporting itself is exercised by the Python
    // harness (psycopg) in the round-3 review runs.
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("America/New_York".to_string())]]
    );
    assert_eq!(
        simple_text_rows(
            &mut client,
            "SELECT (TIMESTAMPTZ '2024-01-15 17:00:00+00')::text"
        )
        .await,
        vec![vec![Some("2024-01-15 12:00:00-05".to_string())]]
    );

    handle.shutdown().await;
}

/// Binary COPY payload field extraction: `data` is a full PG binary
/// COPY stream (19-byte header, one row, -1 terminator, -1 trailer).
fn binary_copy_fields(data: &[u8]) -> Vec<Vec<u8>> {
    assert!(data.len() >= 19, "binary COPY header missing");
    assert_eq!(&data[0..11], b"PGCOPY\n\xff\r\n\0", "binary COPY signature");
    let mut pos = 19;
    let nfields = i16::from_be_bytes(data[pos..pos + 2].try_into().unwrap());
    pos += 2;
    assert!(nfields >= 0, "unexpected terminator before fields");
    let mut fields = Vec::new();
    for _ in 0..nfields {
        let len = i32::from_be_bytes(data[pos..pos + 4].try_into().unwrap());
        pos += 4;
        assert!(len >= 0, "unexpected NULL in test payload");
        fields.push(data[pos..pos + len as usize].to_vec());
        pos += len as usize;
    }
    fields
}

fn binary_copy_row(fields: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    out.extend_from_slice(&0u32.to_be_bytes()); // flags
    out.extend_from_slice(&0u32.to_be_bytes()); // header extension length
    out.extend_from_slice(&(fields.len() as i16).to_be_bytes());
    for f in fields {
        out.extend_from_slice(&(f.len() as i32).to_be_bytes());
        out.extend_from_slice(f);
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out.extend_from_slice(&(-1i32).to_be_bytes());
    out
}

/// N4 + N5: binary COPY uses the PostgreSQL wire widths — DATE is a
/// 4-byte day count since 2000-01-01 (both directions) and INTERVAL
/// is the 16-byte (time_us, days, months) triple on COPY TO.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_binary_copy_date_and_interval() {
    use futures::{SinkExt as _, StreamExt as _};

    let engine = Arc::new(Engine::in_memory());
    for sql in [
        "CREATE TABLE bd (ts TIMESTAMP, d DATE, sym SYMBOL)",
        "INSERT INTO bd VALUES ('2024-01-15 12:00:00', DATE '2024-01-15', 'A')",
        "CREATE TABLE bd2 (ts TIMESTAMP, d DATE, sym SYMBOL)",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    // N4 COPY TO: DATE field is exactly 4 bytes, 8780 days after
    // 2000-01-01 (2024-01-15), big-endian.
    //
    // tokio-postgres stops yielding a CopyOutStream at CopyDone while
    // CommandComplete/ReadyForQuery are still in flight. Drop the stream
    // (closing its response channel) before issuing the next command;
    // keeping an exhausted stream pinned makes the connection task block
    // on a full response channel if the server flushes those messages
    // separately (timing-dependent hang, wirefuzz round 6).
    let fields = {
        let stream = client
            .copy_out("COPY bd TO STDOUT WITH (FORMAT binary)")
            .await
            .expect("binary copy out date");
        tokio::pin!(stream);
        let mut data = Vec::new();
        while let Some(chunk) = stream.next().await {
            data.extend_from_slice(&chunk.expect("copy chunk"));
        }
        binary_copy_fields(&data)
    };
    assert_eq!(fields.len(), 3, "ts, date, sym expected: {fields:?}");
    assert_eq!(fields[1].len(), 4, "DATE binary field must be 4 bytes");
    assert_eq!(
        i32::from_be_bytes(fields[1].clone().try_into().unwrap()),
        8780
    );

    // N5 COPY TO: INTERVAL field is 16 bytes (time_us, days, months).
    let fields = {
        let stream = client
            .copy_out("COPY (SELECT INTERVAL '1 day 2 hours') TO STDOUT WITH (FORMAT binary)")
            .await
            .expect("binary copy out interval");
        tokio::pin!(stream);
        let mut data = Vec::new();
        while let Some(chunk) = stream.next().await {
            data.extend_from_slice(&chunk.expect("copy chunk"));
        }
        binary_copy_fields(&data)
    };
    assert_eq!(fields.len(), 1, "one interval field expected: {fields:?}");
    assert_eq!(
        fields[0].len(),
        16,
        "INTERVAL binary field must be 16 bytes"
    );
    let time_us = i64::from_be_bytes(fields[0][0..8].try_into().unwrap());
    let days = i32::from_be_bytes(fields[0][8..12].try_into().unwrap());
    let months = i32::from_be_bytes(fields[0][12..16].try_into().unwrap());
    assert_eq!((time_us, days, months), (7_200_000_000, 1, 0));

    // N4 COPY FROM: a 4-byte PG day count decodes back to the date.
    // ts = 2024-01-15 12:00:00 UTC = (1705320000 - 946684800) us.
    let ts_us: i64 = (1_705_320_000i64 - 946_684_800) * 1_000_000;
    let payload = binary_copy_row(&[&ts_us.to_be_bytes(), &8780i32.to_be_bytes(), b"A"]);
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY bd2 FROM STDIN WITH (FORMAT binary)")
        .await
        .expect("binary copy in");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from(payload))
        .await
        .expect("copy chunk");
    sink.finish().await.expect("copy finish");
    assert_eq!(
        simple_text_rows(&mut client, "SELECT d::text FROM bd2").await,
        vec![vec![Some("2024-01-15".to_string())]],
        "4-byte PG day count must decode to 2024-01-15"
    );

    handle.shutdown().await;
}

/// Startup ParameterStatus `is_superuser` reports the login user's
/// own SUPERUSER attribute (PostgreSQL), SHOW/current_setting agree,
/// and SET/RESET on the read-only GUC fail with SQLSTATE 55P02.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_is_superuser_status_show_and_rejected_writes() {
    let engine = Arc::new(Engine::in_memory());
    for sql in [
        "CREATE ROLE wsu LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'",
        "CREATE ROLE walice LOGIN NOSUPERUSER PASSWORD 'Str0ng!Passw0rd'",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    fn param_status(msgs: &[(u8, Vec<u8>)], name: &str) -> Option<String> {
        msgs.iter()
            .filter(|(kind, _)| *kind == b'S')
            .filter_map(|(_, payload)| {
                let mut parts = payload.split(|b| *b == 0);
                let k = parts.next()?;
                let v = parts.next()?;
                (String::from_utf8_lossy(k) == name)
                    .then(|| String::from_utf8_lossy(v).into_owned())
            })
            .next_back()
    }
    for (user, expect) in [("esuyo", "on"), ("wsu", "on"), ("walice", "off")] {
        let (_stream, msgs) = raw_connect(addr, user).await;
        assert_eq!(
            param_status(&msgs, "is_superuser").as_deref(),
            Some(expect),
            "{user} startup ParameterStatus is_superuser: {msgs:?}"
        );
    }
    // SHOW and current_setting agree with the login identity, and
    // writes to the read-only GUC are rejected with 55P02.
    let (mut stream, _msgs) = raw_connect(addr, "walice").await;
    let show = raw_simple(&mut stream, "SHOW is_superuser").await;
    let row: Vec<Vec<Option<String>>> = show
        .iter()
        .filter(|(kind, _)| *kind == b'D')
        .map(|(_, payload)| decode_text_row(payload))
        .collect();
    assert_eq!(row, vec![vec![Some("off".to_string())]], "SHOW: {show:?}");
    let cs = raw_simple(&mut stream, "SELECT current_setting('is_superuser')").await;
    let row: Vec<Vec<Option<String>>> = cs
        .iter()
        .filter(|(kind, _)| *kind == b'D')
        .map(|(_, payload)| decode_text_row(payload))
        .collect();
    assert_eq!(
        row,
        vec![vec![Some("off".to_string())]],
        "current_setting: {cs:?}"
    );
    for sql in ["SET is_superuser = on", "RESET is_superuser"] {
        let msgs = raw_simple(&mut stream, sql).await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("55P02"),
            "{sql}: {msgs:?}"
        );
    }

    handle.shutdown().await;
}

/// #262: `SET intervalstyle` must reach every wire row encoder:
/// small (sequential, <1024) and large (parallel, >=1024) results,
/// simple and extended protocol, text and binary formats, for all
/// four styles. Binary INTERVAL carries no style (time-us, days,
/// months) and must be identical under every style.
#[tokio::test(flavor = "multi_thread")]
async fn wire_intervalstyle_all_paths_and_styles() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE ivs (x LONG)")
        .expect("create ivs");
    let mut values = String::from("INSERT INTO ivs VALUES ");
    for i in 0..1200 {
        if i > 0 {
            values.push(',');
        }
        values.push_str(&format!("({i})"));
    }
    engine.execute(&values).expect("seed 1200 rows");
    // INTERVAL literal column (no INTERVAL column type in CREATE
    // TABLE): SELECT INTERVAL '1-2' ... FROM ivs is an Interval column.

    let (addr, handle) = start_server(Arc::new(engine), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let cases: [(&str, &str); 4] = [
        ("postgres", "1 year 2 mons"),
        ("postgres_verbose", "@ 1 year 2 mons"),
        ("sql_standard", "1-2"),
        ("iso_8601", "P1Y2M"),
    ];
    // PG binary INTERVAL for '1-2': 0 us, 0 days, 14 months.
    let mut expected_binary = Vec::new();
    expected_binary.extend_from_slice(&0i64.to_be_bytes());
    expected_binary.extend_from_slice(&0i32.to_be_bytes());
    expected_binary.extend_from_slice(&14i32.to_be_bytes());

    async fn ext_rows(
        stream: &mut TcpStream,
        sql: &str,
        result_format: i16,
    ) -> Vec<Vec<Option<Vec<u8>>>> {
        let mut wire = parse_msg("", sql, &[]);
        wire.extend(bind_msg("", "", &[], &[], &[result_format]));
        wire.extend(execute_msg("", 0));
        wire.extend(sync_msg());
        stream.write_all(&wire).await.expect("write extended");
        let msgs = read_until_ready(stream).await;
        assert!(error_code(&msgs).is_none(), "query failed: {msgs:?}");
        msgs.iter()
            .filter(|(k, _)| *k == b'D')
            .map(|(_, p)| decode_raw_row(p))
            .collect()
    }

    let mut examined = 0usize;
    for (style, want) in cases {
        let msgs = raw_simple(&mut stream, &format!("SET intervalstyle TO '{style}'")).await;
        assert!(error_code(&msgs).is_none(), "SET {style}: {msgs:?}");

        // Simple protocol, text: small (3) and large (1200, parallel).
        for (label, sql, n) in [
            ("simple-small", "SELECT INTERVAL '1-2' AS iv, TIMESTAMP '2026-01-01 10:00:00' AS ts FROM ivs LIMIT 3", 3usize),
            ("simple-large", "SELECT INTERVAL '1-2' AS iv, TIMESTAMP '2026-01-01 10:00:00' AS ts FROM ivs", 1200usize),
        ] {
            let msgs = raw_simple(&mut stream, sql).await;
            assert!(error_code(&msgs).is_none(), "{label} {style}: {msgs:?}");
            let rows: Vec<Vec<Option<Vec<u8>>>> = msgs
                .iter()
                .filter(|(k, _)| *k == b'D')
                .map(|(_, p)| decode_raw_row(p))
                .collect();
            assert_eq!(rows.len(), n, "{label} {style} row count");
            for row in &rows {
                assert_eq!(
                    row[0].as_deref().map(String::from_utf8_lossy),
                    Some(std::borrow::Cow::Borrowed(want)),
                    "{label} style={style} iv; N={examined}"
                );
                assert_eq!(
                    row[1].as_deref(),
                    Some(b"2026-01-01 10:00:00".as_slice()),
                    "{label} {style} ts"
                );
                examined += 1;
            }
        }

        // Extended protocol, text formats 0: small and large.
        for (label, sql, n) in [
            (
                "ext-text-small",
                "SELECT INTERVAL '1-2' AS iv FROM ivs LIMIT 3",
                3usize,
            ),
            (
                "ext-text-large",
                "SELECT INTERVAL '1-2' AS iv FROM ivs",
                1200usize,
            ),
        ] {
            let rows = ext_rows(&mut stream, sql, 0).await;
            assert_eq!(rows.len(), n, "{label} {style} row count");
            for row in &rows {
                assert_eq!(
                    row[0].as_deref().map(String::from_utf8_lossy),
                    Some(std::borrow::Cow::Borrowed(want)),
                    "{label} style={style} iv; N={examined}"
                );
                examined += 1;
            }
        }

        // Extended protocol, binary format 1: style-independent bytes.
        for (label, sql, n) in [
            (
                "ext-binary-small",
                "SELECT INTERVAL '1-2' AS iv FROM ivs LIMIT 3",
                3usize,
            ),
            (
                "ext-binary-large",
                "SELECT INTERVAL '1-2' AS iv FROM ivs",
                1200usize,
            ),
        ] {
            let rows = ext_rows(&mut stream, sql, 1).await;
            assert_eq!(rows.len(), n, "{label} {style} row count");
            for row in &rows {
                assert_eq!(
                    row[0].as_deref(),
                    Some(expected_binary.as_slice()),
                    "{label} style={style} binary iv; N={examined}"
                );
                examined += 1;
            }
        }
    }
    assert!(examined > 0, "examined no rows");
    eprintln!("IV262_WIRE examined={examined} styles=4 sizes=small,large protos=simple,extended formats=text,binary");
    handle.shutdown().await;
}

/// #267: streaming `COPY ... TO STDOUT` (TEXT/CSV) must render
/// INTERVAL cells in the session `intervalstyle`, byte-identical to
/// the materialised twin (`ORDER BY` makes the shape
/// non-streamable), for all four styles. BINARY COPY is style-free
/// and must be byte-identical across styles. Also pins the
/// suspended-portal semantics PostgreSQL defines: the style is
/// re-read at each Execute, so rows fetched after an intervening
/// `SET` render in the new style while already-fetched rows keep
/// the old one (reviewer probe T6 against the PG 18.7 oracle).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_copy_intervalstyle_streaming_and_suspended_portal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute("CREATE TABLE ivt (x LONG)")
        .expect("create ivt");
    let mut values = String::from("INSERT INTO ivt VALUES ");
    for i in 0..120 {
        if i > 0 {
            values.push(',');
        }
        values.push_str(&format!("({i})"));
    }
    engine.execute(&values).expect("seed 120 rows");

    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let valsql = "INTERVAL '1-2' AS va, \
        INTERVAL '-1 year -2 mons -3 days -04:05:06.789012' AS vb, \
        INTERVAL '1 year -2 mons 3 days 04:05:06' AS vc, \
        INTERVAL '0' AS vd, \
        CASE WHEN x <= 3 THEN INTERVAL '1-2' END AS vn";

    async fn copy_bytes(stream: &mut TcpStream, sql: &str) -> Vec<u8> {
        let msgs = raw_simple(stream, sql).await;
        assert!(error_code(&msgs).is_none(), "copy failed: {msgs:?}");
        let mut data = Vec::new();
        for (kind, payload) in &msgs {
            if *kind == b'd' {
                data.extend_from_slice(payload);
            }
        }
        data
    }

    let cases: [(&str, &str); 4] = [
        ("postgres", "1 year 2 mons"),
        ("postgres_verbose", "@ 1 year 2 mons"),
        ("sql_standard", "1-2"),
        ("iso_8601", "P1Y2M"),
    ];
    let mut examined = 0usize;
    let mut binary_reference: Option<Vec<u8>> = None;
    for (style, want) in cases {
        let msgs = raw_simple(&mut stream, &format!("SET intervalstyle TO '{style}'")).await;
        assert!(error_code(&msgs).is_none(), "SET {style}: {msgs:?}");
        for fmt in ["TEXT", "CSV", "BINARY"] {
            let streaming = copy_bytes(
                &mut stream,
                &format!("COPY (SELECT {valsql} FROM ivt) TO STDOUT WITH (FORMAT {fmt})"),
            )
            .await;
            let materialised = copy_bytes(
                &mut stream,
                &format!(
                    "COPY (SELECT {valsql} FROM ivt ORDER BY x) TO STDOUT WITH (FORMAT {fmt})"
                ),
            )
            .await;
            assert_eq!(
                streaming,
                materialised,
                "style={style} fmt={fmt} streaming != materialised; \
                 head_s={:.120} head_m={:.120}",
                String::from_utf8_lossy(&streaming),
                String::from_utf8_lossy(&materialised),
            );
            examined += 120;
            if fmt == "BINARY" {
                // Style-free: identical bytes under every style.
                match &binary_reference {
                    None => binary_reference = Some(streaming),
                    Some(reference) => assert_eq!(
                        &streaming, reference,
                        "binary COPY must not depend on intervalstyle {style}"
                    ),
                }
            } else {
                // First field of the first row is the style's
                // rendering of INTERVAL '1-2' (PG oracle values).
                let first_line = String::from_utf8_lossy(&streaming)
                    .lines()
                    .next()
                    .unwrap_or_default()
                    .to_string();
                let delim = if fmt == "CSV" { ',' } else { '\t' };
                let first_field = first_line.split(delim).next().unwrap_or_default();
                assert_eq!(first_field, want, "style={style} fmt={fmt} first field");
            }
        }
    }

    // Suspended portal (materialised shape, probe T6): fetch 2 of
    // 5 under `postgres`, SET sql_standard, fetch the rest. PG
    // renders the rest as `1-2`; already-fetched rows keep
    // `1 year 2 mons`.
    let msgs = raw_simple(&mut stream, "RESET intervalstyle").await;
    assert!(error_code(&msgs).is_none(), "RESET: {msgs:?}");
    let msgs = raw_simple(&mut stream, "BEGIN").await;
    assert!(error_code(&msgs).is_none(), "BEGIN: {msgs:?}");
    let mut wire = parse_msg(
        "st267",
        "SELECT INTERVAL '1-2' AS iv FROM ivt ORDER BY x LIMIT 5",
        &[],
    );
    wire.extend(bind_msg("pt267", "st267", &[], &[], &[0]));
    wire.extend(execute_msg("pt267", 2));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write portal fetch 1");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "first fetch: {msgs:?}");
    assert_eq!(
        count_kind(&msgs, b's'),
        1,
        "expected PortalSuspended: {msgs:?}"
    );
    let first: Vec<Vec<Option<String>>> = msgs
        .iter()
        .filter(|(k, _)| *k == b'D')
        .map(|(_, p)| decode_text_row(p))
        .collect();
    assert_eq!(
        first,
        vec![
            vec![Some("1 year 2 mons".to_string())],
            vec![Some("1 year 2 mons".to_string())],
        ],
        "first fetch keeps postgres style"
    );
    examined += first.len();

    let msgs = raw_simple(&mut stream, "SET intervalstyle TO 'sql_standard'").await;
    assert!(error_code(&msgs).is_none(), "SET sql_standard: {msgs:?}");

    let mut wire = execute_msg("pt267", 0);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write portal fetch 2");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "second fetch: {msgs:?}");
    let rest: Vec<Vec<Option<String>>> = msgs
        .iter()
        .filter(|(k, _)| *k == b'D')
        .map(|(_, p)| decode_text_row(p))
        .collect();
    assert_eq!(
        rest,
        vec![
            vec![Some("1-2".to_string())],
            vec![Some("1-2".to_string())],
            vec![Some("1-2".to_string())],
        ],
        "suspended portal rest must re-read intervalstyle at Execute (#267)"
    );
    examined += rest.len();
    let _ = raw_simple(&mut stream, "COMMIT").await;

    assert!(examined > 0, "examined no rows");
    eprintln!("IV267_WIRE examined={examined} styles=4 copy_formats=TEXT,CSV,BINARY suspended_portal=pg-oracle");
    handle.shutdown().await;
}
