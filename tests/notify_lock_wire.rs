//! LISTEN/NOTIFY/UNLISTEN + SELECT ... FOR UPDATE/SHARE locking
//! clauses over the PostgreSQL wire protocol (raw-socket client so
//! asynchronous `NotificationResponse` ('A') messages are visible
//! exactly as real clients — psycopg `notifies()`, asyncpg
//! `add_listener`, libpq — receive them).

#![cfg(feature = "server")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::{Client, NoTls};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::Engine;

// ---------------------------------------------------------------------------
// Server + raw client helpers (mirrors tests/pg_protocol.rs)
// ---------------------------------------------------------------------------

async fn start_server(engine: Arc<Engine>) -> (SocketAddr, ServerHandle) {
    let config = PgConfig {
        listen: "127.0.0.1:0".parse().expect("loopback"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let handle = start(engine, config).await.expect("server starts");
    let addr = handle.local_addr();
    (addr, handle)
}

fn seeded_engine() -> Arc<Engine> {
    let engine = Engine::in_memory();
    for sql in [
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        "INSERT INTO t VALUES ('2026-12-11 10:00:00','AAPL',191.5,100),('2026-12-11 10:01:00','MSFT',402.25,25)",
    ] {
        engine.execute(sql).unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    Arc::new(engine)
}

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
    body.extend_from_slice(&196_608i32.to_be_bytes());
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

async fn read_msg_timeout(stream: &mut TcpStream, wait: Duration) -> Option<(u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    match tokio::time::timeout(wait, stream.read_exact(&mut header)).await {
        Ok(Ok(_)) => {}
        _ => return None,
    }
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    if !(4..=64 * 1024 * 1024).contains(&len) {
        return None;
    }
    let mut payload = vec![0u8; (len - 4) as usize];
    match tokio::time::timeout(wait, stream.read_exact(&mut payload)).await {
        Ok(Ok(_)) => Some((header[0], payload)),
        _ => None,
    }
}

async fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut msgs = Vec::new();
    loop {
        match read_msg_timeout(stream, Duration::from_secs(15)).await {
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

async fn raw_connect(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("raw connect");
    stream
        .write_all(&startup_packet("esuyo", "esuyo"))
        .await
        .expect("write startup");
    let _ = read_until_ready(&mut stream).await;
    stream
}

async fn raw_simple(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
    stream
        .write_all(&frame(b'Q', &cstr(sql)))
        .await
        .expect("write query");
    read_until_ready(stream).await
}

fn error_fields(msgs: &[(u8, Vec<u8>)]) -> Option<HashMap<u8, String>> {
    for (kind, payload) in msgs {
        if *kind != b'E' {
            continue;
        }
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
        return Some(fields);
    }
    None
}

fn error_code(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
    error_fields(msgs).and_then(|f| f.get(&b'C').cloned())
}

fn parse_notification(payload: &[u8]) -> (i32, String, String) {
    let pid = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let rest = &payload[4..];
    let channel_end = rest.iter().position(|b| *b == 0).expect("channel cstr");
    let channel = String::from_utf8_lossy(&rest[..channel_end]).into_owned();
    let rest = &rest[channel_end + 1..];
    let payload_end = rest.iter().position(|b| *b == 0).expect("payload cstr");
    let text = String::from_utf8_lossy(&rest[..payload_end]).into_owned();
    (pid, channel, text)
}

async fn expect_notification(
    stream: &mut TcpStream,
    channel: &str,
    payload: &str,
) -> (i32, String, String) {
    let (kind, body) = read_msg_timeout(stream, Duration::from_secs(10))
        .await
        .unwrap_or_else(|| panic!("expected notification {channel}/{payload}, got nothing"));
    assert_eq!(kind, b'A', "expected NotificationResponse");
    let got = parse_notification(&body);
    assert_eq!(got.1, channel, "channel");
    assert_eq!(got.2, payload, "payload");
    got
}

async fn expect_no_notification(stream: &mut TcpStream, why: &str) {
    if let Some((kind, body)) = read_msg_timeout(stream, Duration::from_millis(400)).await {
        panic!("expected no notification ({why}), got kind={kind} {body:?}")
    }
}

fn data_rows(msgs: &[(u8, Vec<u8>)]) -> Vec<Vec<String>> {
    // 'T' row description then 'D' rows of text fields.
    let mut rows = Vec::new();
    for (kind, payload) in msgs {
        if *kind != b'D' {
            continue;
        }
        let n = i16::from_be_bytes([payload[0], payload[1]]) as usize;
        let mut i = 2usize;
        let mut row = Vec::new();
        for _ in 0..n {
            let len =
                i32::from_be_bytes([payload[i], payload[i + 1], payload[i + 2], payload[i + 3]]);
            i += 4;
            if len < 0 {
                row.push(String::new());
            } else {
                row.push(String::from_utf8_lossy(&payload[i..i + len as usize]).into_owned());
                i += len as usize;
            }
        }
        rows.push(row);
    }
    rows
}

async fn connect_client(addr: SocketAddr) -> Client {
    let mut config = tokio_postgres::Config::new();
    config.host("127.0.0.1");
    config.port(addr.port());
    config.user("esuyo");
    config.dbname("esuyo");
    match config.connect(NoTls).await {
        Ok((client, connection)) => {
            tokio::spawn(async move {
                let _ = connection.await;
            });
            client
        }
        Err(e) => panic!("connect: {e}"),
    }
}

// ---------------------------------------------------------------------------
// LISTEN / NOTIFY
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn idle_listener_receives_notification() {
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut listener = raw_connect(addr).await;
    let msgs = raw_simple(&mut listener, "LISTEN trades").await;
    assert!(error_code(&msgs).is_none(), "LISTEN: {msgs:?}");
    assert!(
        msgs.iter()
            .any(|(k, p)| *k == b'C' && String::from_utf8_lossy(p).starts_with("LISTEN")),
        "LISTEN tag: {msgs:?}"
    );

    let mut sender = raw_connect(addr).await;
    let msgs = raw_simple(&mut sender, "NOTIFY trades, 'tick1'").await;
    assert!(error_code(&msgs).is_none(), "NOTIFY: {msgs:?}");

    // Delivered while the listener sends nothing (idle pump).
    let (pid, _, _) = expect_notification(&mut listener, "trades", "tick1").await;
    assert!(pid > 0, "notifying pid should be reported, got {pid}");

    // Unlowercased unquoted identifiers fold: FOO == foo.
    raw_simple(&mut listener, "LISTEN Foo").await;
    raw_simple(&mut sender, "NOTIFY FOO, 'x'").await;
    expect_notification(&mut listener, "foo", "x").await;

    drop(listener);
    drop(sender);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn notify_in_tx_delivered_at_commit_dropped_on_rollback() {
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut listener = raw_connect(addr).await;
    raw_simple(&mut listener, "LISTEN c").await;
    let mut sender = raw_connect(addr).await;

    raw_simple(&mut sender, "BEGIN").await;
    raw_simple(&mut sender, "NOTIFY c, 'inside'").await;
    expect_no_notification(&mut listener, "must not deliver before COMMIT").await;
    raw_simple(&mut sender, "COMMIT").await;
    expect_notification(&mut listener, "c", "inside").await;

    raw_simple(&mut sender, "BEGIN").await;
    raw_simple(&mut sender, "NOTIFY c, 'doomed'").await;
    raw_simple(&mut sender, "ROLLBACK").await;
    expect_no_notification(&mut listener, "ROLLBACK drops staged NOTIFY").await;

    drop(listener);
    drop(sender);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn duplicate_notifications_collapse_within_tx() {
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut listener = raw_connect(addr).await;
    raw_simple(&mut listener, "LISTEN c").await;
    let mut sender = raw_connect(addr).await;

    raw_simple(
        &mut sender,
        "BEGIN; NOTIFY c, 'p'; NOTIFY c, 'p'; NOTIFY c, 'q'; NOTIFY c, 'p'; COMMIT",
    )
    .await;
    expect_notification(&mut listener, "c", "p").await;
    expect_notification(&mut listener, "c", "q").await;
    expect_no_notification(&mut listener, "duplicates collapse in one tx").await;

    drop(listener);
    drop(sender);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pg_notify_payload_limit_and_catalog_functions() {
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut listener = raw_connect(addr).await;
    raw_simple(&mut listener, "LISTEN c").await;
    let mut sender = raw_connect(addr).await;

    // pg_notify() as a scalar function, autocommit: immediate.
    let msgs = raw_simple(&mut sender, "SELECT pg_notify('c', 'via-fn')").await;
    assert!(error_code(&msgs).is_none(), "pg_notify: {msgs:?}");
    expect_notification(&mut listener, "c", "via-fn").await;

    // NULL payload is the empty string.
    let msgs = raw_simple(&mut sender, "SELECT pg_notify('c', NULL)").await;
    assert!(error_code(&msgs).is_none(), "pg_notify NULL: {msgs:?}");
    expect_notification(&mut listener, "c", "").await;

    // 8000-byte payload limit: exactly 8000 passes, 8001 fails 54000.
    let ok_payload = "x".repeat(8000);
    let msgs = raw_simple(&mut sender, &format!("NOTIFY c, '{ok_payload}'")).await;
    assert!(
        error_code(&msgs).is_none(),
        "8000 bytes must pass: {msgs:?}"
    );
    expect_notification(&mut listener, "c", &ok_payload).await;

    let big = "x".repeat(8001);
    let msgs = raw_simple(&mut sender, &format!("SELECT pg_notify('c', '{big}')")).await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("54000"),
        "8001 bytes: {msgs:?}"
    );

    // pg_listening_channels() in FROM and scalar position.
    let msgs = raw_simple(&mut listener, "SELECT * FROM pg_listening_channels()").await;
    assert!(
        error_code(&msgs).is_none(),
        "pg_listening_channels(): {msgs:?}"
    );
    let rows = data_rows(&msgs);
    assert_eq!(rows.len(), 1, "one listening channel: {rows:?}");
    assert_eq!(rows[0][0], "c");

    // pg_notification_queue_usage() returns a fraction in [0,1].
    let msgs = raw_simple(&mut sender, "SELECT pg_notification_queue_usage() >= 0").await;
    let rows = data_rows(&msgs);
    assert_eq!(rows, vec![vec!["t".to_string()]], "queue usage: {rows:?}");

    drop(listener);
    drop(sender);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unlisten_and_disconnect_cleanup() {
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut listener = raw_connect(addr).await;
    raw_simple(&mut listener, "LISTEN c1; LISTEN c2").await;
    let mut sender = raw_connect(addr).await;

    raw_simple(&mut sender, "NOTIFY c1, 'one'").await;
    expect_notification(&mut listener, "c1", "one").await;

    raw_simple(&mut listener, "UNLISTEN c1").await;
    raw_simple(&mut sender, "NOTIFY c1, 'two'").await;
    expect_no_notification(&mut listener, "UNLISTEN c1 stops c1").await;
    raw_simple(&mut sender, "NOTIFY c2, 'three'").await;
    expect_notification(&mut listener, "c2", "three").await;

    // Disconnect drops the subscription; a fresh listener works.
    drop(listener);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut listener2 = raw_connect(addr).await;
    raw_simple(&mut listener2, "LISTEN c2").await;
    raw_simple(&mut sender, "NOTIFY c2, 'four'").await;
    expect_notification(&mut listener2, "c2", "four").await;

    raw_simple(&mut listener2, "UNLISTEN *").await;
    raw_simple(&mut sender, "NOTIFY c2, 'five'").await;
    expect_no_notification(&mut listener2, "UNLISTEN *").await;

    drop(listener2);
    drop(sender);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn extended_protocol_pg_notify_and_listen() {
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut listener = raw_connect(addr).await;
    raw_simple(&mut listener, "LISTEN extc").await;

    // tokio-postgres drives the extended protocol.
    let client = connect_client(addr).await;
    client
        .query("SELECT pg_notify('extc', 'via-extended')", &[])
        .await
        .expect("pg_notify via extended protocol");
    expect_notification(&mut listener, "extc", "via-extended").await;

    // LISTEN itself through the extended protocol.
    client
        .query("LISTEN extc2", &[])
        .await
        .expect("LISTEN extended");
    let mut sender = raw_connect(addr).await;
    raw_simple(&mut sender, "NOTIFY extc2, 'hello'").await;
    // The tokio-postgres connection driver surfaces notifications
    // nowhere we can read here; use pg_listening_channels on the
    // same client to prove the extended LISTEN took effect.
    let rows = client
        .query("SELECT * FROM pg_listening_channels()", &[])
        .await
        .expect("channels query");
    assert!(!rows.is_empty(), "extended LISTEN registered a channel");

    drop(listener);
    drop(sender);
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// SELECT ... FOR UPDATE / FOR SHARE
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn for_update_blocks_concurrent_writer_until_commit() {
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    let msgs = raw_simple(&mut locker, "SELECT sym, px FROM t FOR UPDATE").await;
    assert!(error_code(&msgs).is_none(), "FOR UPDATE: {msgs:?}");
    assert_eq!(data_rows(&msgs).len(), 2);

    // A writer on another connection must block, not write through.
    let mut writer = raw_connect(addr).await;
    writer
        .write_all(&frame(
            b'Q',
            &cstr("UPDATE t SET px = 999 WHERE sym = 'AAPL'"),
        ))
        .await
        .expect("write update");
    assert!(
        read_msg_timeout(&mut writer, Duration::from_millis(400))
            .await
            .is_none(),
        "UPDATE must block behind FOR UPDATE"
    );

    // pg_locks shows the held lock in the meantime (third client).
    let watcher = connect_client(addr).await;
    let rows = watcher
        .query("SELECT mode, granted FROM pg_locks", &[])
        .await
        .expect("pg_locks");
    assert!(!rows.is_empty(), "pg_locks must list the held lock");
    let mode: String = rows[0].get(0);
    assert_eq!(mode, "UpdateLock", "pg_locks mode: {rows:?}");

    raw_simple(&mut locker, "COMMIT").await;
    let msgs = read_until_ready(&mut writer).await;
    assert!(error_code(&msgs).is_none(), "UPDATE after COMMIT: {msgs:?}");

    let client = connect_client(addr).await;
    let rows = client
        .query("SELECT px FROM t WHERE sym = 'AAPL'", &[])
        .await
        .expect("read back");
    let px: f64 = rows[0].get(0);
    assert_eq!(px, 999.0);

    drop(locker);
    drop(writer);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn for_update_nowait_and_skip_locked() {
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    raw_simple(&mut locker, "SELECT * FROM t FOR UPDATE").await;

    let mut other = raw_connect(addr).await;
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE NOWAIT").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("55P03"),
        "NOWAIT: {msgs:?}"
    );

    // SKIP LOCKED at table granularity: locked table yields no rows.
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE SKIP LOCKED").await;
    assert!(
        error_code(&msgs).is_none(),
        "SKIP LOCKED must succeed: {msgs:?}"
    );
    assert_eq!(data_rows(&msgs).len(), 0, "locked table skipped: {msgs:?}");

    raw_simple(&mut locker, "ROLLBACK").await;

    // After release, NOWAIT succeeds (autocommit: released at once).
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE NOWAIT").await;
    assert!(
        error_code(&msgs).is_none(),
        "NOWAIT after release: {msgs:?}"
    );
    assert_eq!(data_rows(&msgs).len(), 2);

    // Outside a transaction a locking clause is a plain read.
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR KEY SHARE").await;
    assert!(
        error_code(&msgs).is_none(),
        "FOR KEY SHARE parses: {msgs:?}"
    );
    assert_eq!(data_rows(&msgs).len(), 2);
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR NO KEY UPDATE").await;
    assert!(
        error_code(&msgs).is_none(),
        "FOR NO KEY UPDATE parses: {msgs:?}"
    );
    assert_eq!(data_rows(&msgs).len(), 2);

    drop(locker);
    drop(other);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn for_share_admits_shares_but_blocks_writer() {
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    raw_simple(&mut locker, "SELECT * FROM t FOR SHARE").await;

    let mut other = raw_connect(addr).await;
    // Second FOR SHARE is compatible.
    let msgs = raw_simple(&mut other, "BEGIN; SELECT * FROM t FOR SHARE").await;
    assert!(error_code(&msgs).is_none(), "second FOR SHARE: {msgs:?}");
    raw_simple(&mut other, "COMMIT").await;

    // OF <table> resolves the alias/table name.
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR SHARE OF t NOWAIT").await;
    assert!(error_code(&msgs).is_none(), "FOR SHARE OF t: {msgs:?}");

    // A DELETE must block until the holder commits.
    let mut writer = raw_connect(addr).await;
    writer
        .write_all(&frame(b'Q', &cstr("DELETE FROM t WHERE sym = 'MSFT'")))
        .await
        .expect("write delete");
    assert!(
        read_msg_timeout(&mut writer, Duration::from_millis(400))
            .await
            .is_none(),
        "DELETE must block behind FOR SHARE"
    );
    raw_simple(&mut locker, "COMMIT").await;
    let msgs = read_until_ready(&mut writer).await;
    assert!(error_code(&msgs).is_none(), "DELETE after COMMIT: {msgs:?}");

    drop(locker);
    drop(other);
    drop(writer);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn for_update_locks_on_disk_engine() {
    // Regression: on-disk tables take the streaming SELECT path;
    // a locking clause must decline streaming and still lock
    // (a silent no-lock read would break NOWAIT/writer blocking).
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    for sql in [
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        "INSERT INTO t VALUES ('2026-12-11 10:00:00','AAPL',191.5,100)",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    let (addr, handle) = start_server(engine).await;
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    let msgs = raw_simple(&mut locker, "SELECT * FROM t FOR UPDATE").await;
    assert!(error_code(&msgs).is_none(), "FOR UPDATE (disk): {msgs:?}");
    assert_eq!(data_rows(&msgs).len(), 1);

    let mut other = raw_connect(addr).await;
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE NOWAIT").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("55P03"),
        "NOWAIT (disk): {msgs:?}"
    );

    raw_simple(&mut locker, "ROLLBACK").await;
    drop(locker);
    drop(other);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn for_update_does_not_block_plain_reads_or_inserts() {
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    raw_simple(&mut locker, "SELECT * FROM t FOR UPDATE").await;

    let mut other = raw_connect(addr).await;
    let msgs = raw_simple(&mut other, "SELECT count(*) FROM t").await;
    assert!(
        error_code(&msgs).is_none(),
        "plain read not blocked: {msgs:?}"
    );
    let msgs = raw_simple(
        &mut other,
        "INSERT INTO t VALUES ('2026-12-11 10:02:00','NVDA',800.0,10)",
    )
    .await;
    assert!(
        error_code(&msgs).is_none(),
        "INSERT not blocked (PG row semantics): {msgs:?}"
    );

    raw_simple(&mut locker, "ROLLBACK").await;
    drop(locker);
    drop(other);
    handle.shutdown().await;
}
