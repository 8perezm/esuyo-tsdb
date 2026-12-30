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

/// #599: `pg_listening_channels()` in the SELECT list is
/// set-returning in PostgreSQL — one row per channel, agreeing
/// with the FROM form. #600: `CLUSTER BY` on a non-SYMBOL column
/// is SQLSTATE 42804, not XX000.
#[tokio::test(flavor = "multi_thread")]
async fn pg_listening_channels_select_list_and_cluster_by_code_599_600() {
    let (addr, handle) = start_server(seeded_engine()).await;

    // No LISTEN yet: the SELECT-list form yields zero rows (the
    // set is empty), not one NULL row.
    let mut nobody = raw_connect(addr).await;
    let msgs = raw_simple(&mut nobody, "SELECT pg_listening_channels()").await;
    assert!(
        error_code(&msgs).is_none(),
        "empty select-list channels: {msgs:?}"
    );
    assert_eq!(
        data_rows(&msgs).len(),
        0,
        "no channels listened must yield 0 rows: {:?}",
        data_rows(&msgs)
    );
    drop(nobody);

    let mut listener = raw_connect(addr).await;
    raw_simple(&mut listener, "LISTEN a; LISTEN b").await;

    // SELECT-list form: 2 rows (the bug returned only the first).
    let msgs = raw_simple(&mut listener, "SELECT pg_listening_channels()").await;
    assert!(
        error_code(&msgs).is_none(),
        "select-list channels: {msgs:?}"
    );
    let mut rows = data_rows(&msgs);
    rows.sort();
    assert_eq!(
        rows,
        vec![vec!["a".to_string()], vec!["b".to_string()]],
        "SELECT pg_listening_channels() must return one row per channel (#599)"
    );

    // The FROM form agrees.
    let msgs = raw_simple(&mut listener, "SELECT * FROM pg_listening_channels()").await;
    let mut from_rows = data_rows(&msgs);
    from_rows.sort();
    assert_eq!(from_rows, rows, "FROM and SELECT-list forms must agree");

    // Combined with a 2-row table: PostgreSQL cross-joins the set,
    // so 2 table rows x 2 channels = 4 rows.
    let msgs = raw_simple(&mut listener, "SELECT sym, pg_listening_channels() FROM t").await;
    assert!(error_code(&msgs).is_none(), "cross join form: {msgs:?}");
    let joined = data_rows(&msgs);
    assert_eq!(
        joined.len(),
        4,
        "2 table rows x 2 channels must give 4 rows: {joined:?}"
    );
    let mut combos: Vec<(String, String)> = joined
        .iter()
        .map(|r| (r[0].clone(), r[1].clone()))
        .collect();
    combos.sort();
    assert_eq!(
        combos,
        vec![
            ("AAPL".to_string(), "a".to_string()),
            ("AAPL".to_string(), "b".to_string()),
            ("MSFT".to_string(), "a".to_string()),
            ("MSFT".to_string(), "b".to_string()),
        ],
        "each table row repeats once per channel: {combos:?}"
    );

    // #600: CLUSTER BY on an INT column is a datatype mismatch.
    let msgs = raw_simple(
        &mut listener,
        "CREATE TABLE cb(ts TIMESTAMP, n INT, v DOUBLE) CLUSTER BY (n)",
    )
    .await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("42804"),
        "CLUSTER BY (n INT) must be 42804, not XX000 (#600): {msgs:?}"
    );
    let fields = error_fields(&msgs).expect("error fields");
    let message = fields.get(&b'M').cloned().unwrap_or_default();
    assert!(
        message.contains("\"n\"") && message.contains("symbol"),
        "error message must name the column and the required type: {message:?}"
    );

    // The refused CREATE left no table behind, and a SYMBOL
    // CLUSTER BY still works.
    let msgs = raw_simple(
        &mut listener,
        "CREATE TABLE cb(ts TIMESTAMP, sym SYMBOL, v DOUBLE) CLUSTER BY (sym)",
    )
    .await;
    assert!(
        error_code(&msgs).is_none(),
        "CLUSTER BY (sym SYMBOL) must succeed after the refused CREATE: {msgs:?}"
    );

    drop(listener);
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

// ---------------------------------------------------------------------------
// Review N1-N6 regressions + previously untested areas
// ---------------------------------------------------------------------------

fn ready_status(msgs: &[(u8, Vec<u8>)]) -> u8 {
    msgs.iter()
        .find(|(k, _)| *k == b'Z')
        .and_then(|(_, p)| p.first().copied())
        .unwrap_or(b'?')
}

fn error_message(msgs: &[(u8, Vec<u8>)]) -> String {
    error_fields(msgs)
        .and_then(|f| f.get(&b'M').cloned())
        .unwrap_or_default()
}

fn msg_kinds(msgs: &[(u8, Vec<u8>)]) -> Vec<u8> {
    msgs.iter().map(|(k, _)| *k).collect()
}

fn engine_with_tables(tables: &[&str]) -> Arc<Engine> {
    let engine = Engine::in_memory();
    for t in tables {
        engine
            .execute(&format!(
                "CREATE TABLE {t} (ts TIMESTAMP, id LONG, v DOUBLE)"
            ))
            .unwrap_or_else(|e| panic!("create {t}: {e}"));
        engine
            .execute(&format!(
                "INSERT INTO {t} VALUES ('2026-12-11 10:00:00', 1, 1.5)"
            ))
            .unwrap_or_else(|e| panic!("seed {t}: {e}"));
    }
    Arc::new(engine)
}

async fn read_until_any(stream: &mut TcpStream, kinds: &[u8], why: &str) -> Vec<(u8, Vec<u8>)> {
    let mut msgs = Vec::new();
    loop {
        match read_msg_timeout(stream, Duration::from_secs(15)).await {
            Some(m) => {
                let done = kinds.contains(&m.0);
                msgs.push(m);
                if done {
                    return msgs;
                }
            }
            None => panic!("connection closed waiting for {why}; got {msgs:?}"),
        }
    }
}

/// Spawn a query whose response is read to ReadyForQuery on the
/// given connection (for queries expected to block). Returns the
/// stream so the caller can keep using the SAME session/connection
/// afterwards — deadlock choreography requires the blocked
/// statement to run on the session that already holds the first
/// lock, otherwise no wait cycle ever forms.
type SpawnedQuery = tokio::task::JoinHandle<(TcpStream, Vec<(u8, Vec<u8>)>)>;

fn spawn_query(mut stream: TcpStream, sql: &'static str) -> SpawnedQuery {
    tokio::spawn(async move {
        stream
            .write_all(&frame(b'Q', &cstr(sql)))
            .await
            .expect("write blocked query");
        let msgs = read_until_ready(&mut stream).await;
        (stream, msgs)
    })
}

async fn assert_still_blocked<T>(handle: &tokio::task::JoinHandle<T>, why: &str) {
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!handle.is_finished(), "{why} must still be blocked");
}

async fn raw_connect_with_key(addr: SocketAddr) -> (TcpStream, i32, i32) {
    let mut stream = TcpStream::connect(addr).await.expect("raw connect");
    stream
        .write_all(&startup_packet("esuyo", "esuyo"))
        .await
        .expect("write startup");
    let mut pid = 0i32;
    let mut secret = 0i32;
    loop {
        let (kind, payload) = read_msg_timeout(&mut stream, Duration::from_secs(15))
            .await
            .expect("startup message");
        if kind == b'K' && payload.len() >= 8 {
            pid = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            secret = i32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
        }
        if kind == b'Z' {
            break;
        }
    }
    assert!(pid != 0 && secret != 0, "BackendKeyData captured");
    (stream, pid, secret)
}

fn parse_frame(stmt: &str, sql: &str) -> Vec<u8> {
    let mut body = cstr(stmt);
    body.extend_from_slice(&cstr(sql));
    body.extend_from_slice(&0i16.to_be_bytes());
    frame(b'P', &body)
}

fn bind_frame(portal: &str, stmt: &str) -> Vec<u8> {
    let mut body = cstr(portal);
    body.extend_from_slice(&cstr(stmt));
    body.extend_from_slice(&0i16.to_be_bytes()); // param formats
    body.extend_from_slice(&0i16.to_be_bytes()); // params
    body.extend_from_slice(&0i16.to_be_bytes()); // result formats
    frame(b'B', &body)
}

fn execute_frame(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut body = cstr(portal);
    body.extend_from_slice(&max_rows.to_be_bytes());
    frame(b'E', &body)
}

#[tokio::test(flavor = "multi_thread")]
async fn error_in_tx_releases_locks_and_staged_notify_at_error() {
    // N1 (no savepoint): a statement error releases the block's
    // locks and discards staged NOTIFYs IMMEDIATELY — another
    // session can lock right away, before any ROLLBACK — while
    // the wire status stays 'E' until ROLLBACK.
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut listener = raw_connect(addr).await;
    raw_simple(&mut listener, "LISTEN c").await;
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    let msgs = raw_simple(&mut locker, "SELECT * FROM t FOR UPDATE").await;
    assert!(error_code(&msgs).is_none(), "lock: {msgs:?}");
    raw_simple(&mut locker, "NOTIFY c, 'doomed'").await;

    let msgs = raw_simple(&mut locker, "SELECT * FROM no_such_table_xyz").await;
    assert!(error_code(&msgs).is_some(), "error expected: {msgs:?}");
    assert_eq!(ready_status(&msgs), b'E', "wire status aborted: {msgs:?}");

    // Released at the error itself, not at ROLLBACK.
    let mut other = raw_connect(addr).await;
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE NOWAIT").await;
    assert!(
        error_code(&msgs).is_none(),
        "locks must be released at error entry: {msgs:?}"
    );
    assert_eq!(data_rows(&msgs).len(), 2);

    // The staged NOTIFY was discarded at the error too.
    let msgs = raw_simple(&mut locker, "ROLLBACK").await;
    assert_eq!(ready_status(&msgs), b'I');
    expect_no_notification(&mut listener, "staged NOTIFY discarded at error").await;

    drop(listener);
    drop(locker);
    drop(other);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn error_with_savepoint_releases_only_post_savepoint_locks() {
    // N1+N3, PG oracle semantics: at the error, locks taken
    // after the innermost savepoint are released and its
    // strength upgrades undone, but pre-savepoint locks (at
    // their original strength) are retained; ROLLBACK TO keeps
    // exactly that state.
    let (addr, handle) = start_server(engine_with_tables(&["t", "u"])).await;
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    raw_simple(&mut locker, "SELECT * FROM t FOR SHARE").await;
    raw_simple(&mut locker, "SAVEPOINT s1").await;
    raw_simple(&mut locker, "SELECT * FROM t FOR UPDATE").await; // upgrade post-sp
    raw_simple(&mut locker, "SELECT * FROM u FOR UPDATE").await; // new post-sp

    let msgs = raw_simple(&mut locker, "SELECT * FROM no_such_table_xyz").await;
    assert!(error_code(&msgs).is_some(), "error expected: {msgs:?}");
    assert_eq!(ready_status(&msgs), b'E');

    let mut other = raw_connect(addr).await;
    // Post-savepoint lock on u: released at the error.
    let msgs = raw_simple(&mut other, "SELECT * FROM u FOR UPDATE NOWAIT").await;
    assert!(error_code(&msgs).is_none(), "u released: {msgs:?}");
    // Pre-savepoint lock on t retained AND downgraded to SHARE:
    // a compatible FOR SHARE NOWAIT gets in, FOR UPDATE doesn't.
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR SHARE NOWAIT").await;
    assert!(
        error_code(&msgs).is_none(),
        "t downgraded to the savepoint SHARE at error: {msgs:?}"
    );
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE NOWAIT").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("55P03"),
        "pre-savepoint SHARE still held: {msgs:?}"
    );

    let msgs = raw_simple(&mut locker, "ROLLBACK TO SAVEPOINT s1").await;
    assert!(error_code(&msgs).is_none(), "rollback-to: {msgs:?}");
    assert_eq!(ready_status(&msgs), b'T', "aborted cleared: {msgs:?}");
    // Still held after the rollback-to.
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE NOWAIT").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("55P03"));
    // And the session can lock u again (post-sp state was undone).
    let msgs = raw_simple(&mut locker, "SELECT * FROM u FOR UPDATE NOWAIT").await;
    assert!(error_code(&msgs).is_none(), "re-lock u: {msgs:?}");

    raw_simple(&mut locker, "ROLLBACK").await;
    drop(locker);
    drop(other);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn savepoint_rollback_restores_snapshot_notify_and_locks() {
    // N1 notify half + N3: pre-savepoint NOTIFY survives
    // error + ROLLBACK TO + COMMIT; post-savepoint is discarded.
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut listener = raw_connect(addr).await;
    raw_simple(&mut listener, "LISTEN c").await;
    let mut sender = raw_connect(addr).await;
    raw_simple(&mut sender, "BEGIN").await;
    raw_simple(&mut sender, "NOTIFY c, 'pre'").await;
    raw_simple(&mut sender, "SAVEPOINT s1").await;
    raw_simple(&mut sender, "NOTIFY c, 'post'").await;
    let msgs = raw_simple(&mut sender, "SELECT * FROM no_such_table_xyz").await;
    assert!(error_code(&msgs).is_some());
    raw_simple(&mut sender, "ROLLBACK TO SAVEPOINT s1").await;
    raw_simple(&mut sender, "COMMIT").await;
    expect_notification(&mut listener, "c", "pre").await;
    expect_no_notification(&mut listener, "post-savepoint NOTIFY discarded").await;
    drop(listener);
    drop(sender);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rollback_to_restores_lock_strength_not_just_count() {
    // N3 standalone: SHARE at savepoint, upgraded to UPDATE
    // after it; ROLLBACK TO must restore SHARE (a count-based
    // truncate would keep the UPDATE and block FOR SHARE).
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    raw_simple(&mut locker, "SELECT * FROM t FOR SHARE").await;
    raw_simple(&mut locker, "SAVEPOINT s1").await;
    raw_simple(&mut locker, "SELECT * FROM t FOR UPDATE").await;
    let mut other = raw_connect(addr).await;
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR SHARE NOWAIT").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("55P03"),
        "upgraded: {msgs:?}"
    );
    raw_simple(&mut locker, "ROLLBACK TO SAVEPOINT s1").await;
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR SHARE NOWAIT").await;
    assert!(
        error_code(&msgs).is_none(),
        "strength restored to SHARE: {msgs:?}"
    );
    raw_simple(&mut locker, "ROLLBACK").await;
    drop(locker);
    drop(other);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn deadlock_two_way_victim_aborted_other_completes() {
    // N2: the session whose request closes the cycle is the
    // victim (40P01, wire 'E', locks released at once); the
    // blocked waiter completes immediately.
    let (addr, handle) = start_server(engine_with_tables(&["a", "b"])).await;
    let mut sa = raw_connect(addr).await;
    let mut sb = raw_connect(addr).await;
    raw_simple(&mut sa, "BEGIN").await;
    raw_simple(&mut sa, "SELECT * FROM a FOR UPDATE").await;
    raw_simple(&mut sb, "BEGIN").await;
    raw_simple(&mut sb, "SELECT * FROM b FOR UPDATE").await;

    // A waits for b (held by B) ON A's OWN session (the one
    // holding a): no cycle yet.
    let waiter = spawn_query(sa, "SELECT * FROM b FOR UPDATE");
    assert_still_blocked(&waiter, "A waiting for b").await;

    // B requests a: closes the cycle -> B is the victim.
    let msgs = raw_simple(&mut sb, "SELECT * FROM a FOR UPDATE").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("40P01"),
        "victim gets deadlock_detected: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), b'E', "victim tx aborted: {msgs:?}");

    // A's blocked statement now completes without A doing anything.
    let (mut sa, msgs) = tokio::time::timeout(Duration::from_secs(10), waiter)
        .await
        .expect("A must complete after victim abort")
        .expect("waiter task");
    assert!(error_code(&msgs).is_none(), "A granted b: {msgs:?}");
    assert_eq!(data_rows(&msgs).len(), 1);

    // B's locks were released at the abort: after A commits,
    // NOWAIT succeeds everywhere.
    raw_simple(&mut sb, "ROLLBACK").await;
    raw_simple(&mut sa, "COMMIT").await;
    let mut other = raw_connect(addr).await;
    let msgs = raw_simple(&mut other, "SELECT * FROM a FOR UPDATE NOWAIT").await;
    assert!(error_code(&msgs).is_none(), "a free: {msgs:?}");
    let msgs = raw_simple(&mut other, "SELECT * FROM b FOR UPDATE NOWAIT").await;
    assert!(error_code(&msgs).is_none(), "b free: {msgs:?}");

    drop(sa);
    drop(sb);
    drop(other);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn deadlock_three_way_victim_releases_chain() {
    // N2 three-way: A->B->C->A cycle. C (the closer) is the
    // victim; B's wait completes; A still waits on B until B ends.
    let (addr, handle) = start_server(engine_with_tables(&["a", "b", "c"])).await;
    let mut sa = raw_connect(addr).await;
    let mut sb = raw_connect(addr).await;
    let mut sc = raw_connect(addr).await;
    for (conn, t) in [(&mut sa, "a"), (&mut sb, "b"), (&mut sc, "c")] {
        raw_simple(conn, "BEGIN").await;
        let msgs = raw_simple(conn, &format!("SELECT * FROM {t} FOR UPDATE")).await;
        assert!(error_code(&msgs).is_none(), "lock {t}: {msgs:?}");
    }
    // Each blocked statement runs on the SAME session that holds
    // the first lock (A holds a, B holds b), forming A->B->C.
    let wait_a = spawn_query(sa, "SELECT * FROM b FOR UPDATE");
    assert_still_blocked(&wait_a, "A waits for b").await;
    let wait_b = spawn_query(sb, "SELECT * FROM c FOR UPDATE");
    assert_still_blocked(&wait_b, "B waits for c").await;

    // C requests a: closes A->B->C->A. C is the victim.
    let msgs = raw_simple(&mut sc, "SELECT * FROM a FOR UPDATE").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("40P01"),
        "C victim: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), b'E');

    // B's wait on c completes (C released); A still blocked on B.
    let (mut sb, msgs) = tokio::time::timeout(Duration::from_secs(10), wait_b)
        .await
        .expect("B must complete after C abort")
        .expect("B waiter task");
    assert!(error_code(&msgs).is_none(), "B granted c: {msgs:?}");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!wait_a.is_finished(), "A still waits for B to end");

    raw_simple(&mut sb, "COMMIT").await;
    let (mut sa, msgs) = tokio::time::timeout(Duration::from_secs(10), wait_a)
        .await
        .expect("A must complete after B commit")
        .expect("A waiter task");
    assert!(error_code(&msgs).is_none(), "A granted b: {msgs:?}");

    raw_simple(&mut sc, "ROLLBACK").await;
    raw_simple(&mut sa, "COMMIT").await;
    drop(sa);
    drop(sb);
    drop(sc);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn statement_timeout_waiter_aborts_and_releases_locks() {
    // N1/N2 cancel path: a lock wait bounded by
    // statement_timeout fails 57014, aborts the waiter's block
    // and releases its locks at once (no savepoint here).
    let (addr, handle) = start_server(engine_with_tables(&["t", "u"])).await;
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    raw_simple(&mut locker, "SELECT * FROM t FOR UPDATE").await;

    let mut waiter = raw_connect(addr).await;
    raw_simple(&mut waiter, "SET statement_timeout = '200ms'").await;
    raw_simple(&mut waiter, "BEGIN").await;
    raw_simple(&mut waiter, "SELECT * FROM u FOR UPDATE").await;
    let msgs = raw_simple(&mut waiter, "SELECT * FROM t FOR UPDATE").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("57014"),
        "timeout waiter: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), b'E', "waiter tx aborted: {msgs:?}");

    // Waiter's u lock released at the abort; locker still holds t.
    let mut other = raw_connect(addr).await;
    let msgs = raw_simple(&mut other, "SELECT * FROM u FOR UPDATE NOWAIT").await;
    assert!(error_code(&msgs).is_none(), "u released: {msgs:?}");
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE NOWAIT").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("55P03"));

    raw_simple(&mut waiter, "ROLLBACK").await;
    raw_simple(&mut locker, "ROLLBACK").await;
    drop(locker);
    drop(waiter);
    drop(other);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_request_waiter_aborts_and_releases_locks() {
    // N1/N2: CancelRequest against a blocked lock waiter fails
    // it with 57014 and releases its locks immediately.
    let (addr, handle) = start_server(engine_with_tables(&["t", "u"])).await;
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    raw_simple(&mut locker, "SELECT * FROM t FOR UPDATE").await;

    let (waiter_stream, pid, secret) = raw_connect_with_key(addr).await;
    let mut waiter = waiter_stream;
    raw_simple(&mut waiter, "BEGIN").await;
    raw_simple(&mut waiter, "SELECT * FROM u FOR UPDATE").await;
    let blocked = spawn_query(waiter, "SELECT * FROM t FOR UPDATE");
    assert_still_blocked(&blocked, "waiter").await;

    // CancelRequest packet on a fresh connection.
    let mut cancel = TcpStream::connect(addr).await.expect("cancel connect");
    let mut pkt = Vec::new();
    pkt.extend_from_slice(&16i32.to_be_bytes());
    pkt.extend_from_slice(&80877102i32.to_be_bytes());
    pkt.extend_from_slice(&pid.to_be_bytes());
    pkt.extend_from_slice(&secret.to_be_bytes());
    cancel.write_all(&pkt).await.expect("write cancel");
    drop(cancel);

    let (_waiter_stream, msgs) = tokio::time::timeout(Duration::from_secs(10), blocked)
        .await
        .expect("cancelled waiter must finish")
        .expect("waiter task");
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("57014"),
        "cancelled waiter: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), b'E');

    // The waiter's connection is gone with the task; its u lock
    // must be gone too (released at the abort).
    let mut other = raw_connect(addr).await;
    let msgs = raw_simple(&mut other, "SELECT * FROM u FOR UPDATE NOWAIT").await;
    assert!(error_code(&msgs).is_none(), "u released: {msgs:?}");

    raw_simple(&mut locker, "ROLLBACK").await;
    drop(locker);
    drop(other);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn notifications_between_command_complete_and_ready_simple() {
    // N4 simple protocol: a notification queued for this
    // session is delivered AFTER CommandComplete and BEFORE
    // ReadyForQuery (C, A, Z) — the PostgreSQL order.
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut conn = raw_connect(addr).await;
    raw_simple(&mut conn, "LISTEN c").await;
    // Self-notification: deterministic queueing inside the cycle.
    let msgs = raw_simple(&mut conn, "NOTIFY c, 'self1'").await;
    let kinds = msg_kinds(&msgs);
    let pos = |k: u8| kinds.iter().position(|x| *x == k).expect("kind present");
    assert!(
        pos(b'C') < pos(b'A') && pos(b'A') < pos(b'Z') && kinds.last() == Some(&b'Z'),
        "order must be C, A, Z: {kinds:?} {msgs:?}"
    );
    let a = msgs[pos(b'A')].1.clone();
    assert_eq!(parse_notification(&a).2, "self1");

    // Queued for an idle listener's next sync point also lands
    // before that cycle's ReadyForQuery.
    let mut sender = raw_connect(addr).await;
    raw_simple(&mut sender, "NOTIFY c, 'queued1'").await;
    let msgs = raw_simple(&mut conn, "SELECT 1").await;
    let kinds = msg_kinds(&msgs);
    let pos_a = kinds.iter().position(|x| *x == b'A');
    let pos_z = kinds.iter().position(|x| *x == b'Z').expect("Z present");
    assert!(
        pos_a.is_some_and(|p| p < pos_z),
        "queued notification before ReadyForQuery: {kinds:?} {msgs:?}"
    );

    drop(conn);
    drop(sender);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn notifications_before_ready_for_query_extended() {
    // N4 extended protocol: Parse/Bind/Execute/Sync of a
    // self-notifying statement delivers 'A' after
    // CommandComplete and before Sync's ReadyForQuery.
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut conn = raw_connect(addr).await;
    raw_simple(&mut conn, "LISTEN c").await;
    let mut wire = parse_frame("", "SELECT pg_notify('c', 'ext-self')");
    wire.extend(bind_frame("", ""));
    wire.extend(execute_frame("", 0));
    wire.extend(frame(b'S', &[]));
    conn.write_all(&wire).await.expect("write extended");
    let msgs = read_until_ready(&mut conn).await;
    let kinds = msg_kinds(&msgs);
    let pos = |k: u8| kinds.iter().position(|x| *x == k);
    assert!(
        pos(b'C').is_some() && pos(b'A').is_some() && pos(b'Z').is_some(),
        "C/A/Z all present: {kinds:?} {msgs:?}"
    );
    assert!(
        pos(b'C').unwrap() < pos(b'A').unwrap() && pos(b'A').unwrap() < pos(b'Z').unwrap(),
        "order must be C, A, Z: {kinds:?}"
    );
    let a = msgs[pos(b'A').unwrap()].1.clone();
    assert_eq!(parse_notification(&a).2, "ext-self");
    drop(conn);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn locking_clause_shape_refusals() {
    // N5: aggregates/DISTINCT/GROUP BY/HAVING/windows/set-ops
    // with FOR UPDATE are refused 0A000 with PostgreSQL's
    // messages; FROM-less `SELECT 1 FOR UPDATE` is accepted.
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut conn = raw_connect(addr).await;
    let refused: &[(&str, &str)] = &[
        (
            "SELECT count(*) FROM t FOR UPDATE",
            "FOR UPDATE is not allowed with aggregate functions",
        ),
        (
            "SELECT DISTINCT sym FROM t FOR UPDATE",
            "FOR UPDATE is not allowed with DISTINCT clause",
        ),
        (
            "SELECT sym FROM t GROUP BY sym FOR UPDATE",
            "FOR UPDATE is not allowed with GROUP BY clause",
        ),
        (
            "SELECT sym, count(*) FROM t GROUP BY sym HAVING count(*) > 0 FOR UPDATE",
            "is not allowed with",
        ),
        (
            "SELECT row_number() OVER (ORDER BY sym) FROM t FOR UPDATE",
            "FOR UPDATE is not allowed with window functions",
        ),
        (
            "SELECT ts FROM t UNION SELECT ts FROM t FOR UPDATE",
            "FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT",
        ),
        (
            "SELECT count(*) FROM t FOR SHARE",
            "FOR SHARE is not allowed with aggregate functions",
        ),
    ];
    for (sql, expect_msg) in refused {
        let msgs = raw_simple(&mut conn, sql).await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("0A000"),
            "shape refused 0A000: {sql}: {msgs:?}"
        );
        let m = error_message(&msgs);
        assert!(
            m.contains(expect_msg),
            "PG message for {sql}: got {m:?} want {expect_msg:?}"
        );
    }
    // Accepted shapes.
    let msgs = raw_simple(&mut conn, "SELECT 1 FOR UPDATE").await;
    assert!(error_code(&msgs).is_none(), "SELECT 1 FOR UPDATE: {msgs:?}");
    assert_eq!(data_rows(&msgs).len(), 1);
    let msgs = raw_simple(&mut conn, "SELECT * FROM t FOR UPDATE").await;
    assert!(error_code(&msgs).is_none(), "plain FOR UPDATE: {msgs:?}");
    drop(conn);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn suspended_portal_holds_locks_until_resumed() {
    // Extended protocol: Execute with max_rows=1 suspends the
    // portal after one row; the FOR UPDATE locks taken on the
    // first Execute stay held while suspended (NOWAIT fails),
    // and the resumed Execute finishes the portal.
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut conn = raw_connect(addr).await;
    let msgs = raw_simple(&mut conn, "BEGIN").await;
    assert_eq!(ready_status(&msgs), b'T');

    let mut wire = parse_frame("s1", "SELECT * FROM t FOR UPDATE");
    wire.extend(bind_frame("p1", "s1"));
    wire.extend(execute_frame("p1", 1));
    wire.extend(frame(b'H', &[])); // Flush (no Sync: portal must survive)
    conn.write_all(&wire).await.expect("write execute");
    let msgs = read_until_any(&mut conn, b"sZ", "PortalSuspended").await;
    assert_eq!(
        msgs.last().map(|(k, _)| *k),
        Some(b's'),
        "portal must suspend, not complete: {msgs:?}"
    );
    assert_eq!(data_rows(&msgs).len(), 1, "one row fetched: {msgs:?}");

    // Locks held while the portal is suspended.
    let mut other = raw_connect(addr).await;
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE NOWAIT").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("55P03"),
        "suspended: {msgs:?}"
    );

    // Resume to completion.
    let mut wire = execute_frame("p1", 0);
    wire.extend(frame(b'H', &[]));
    conn.write_all(&wire).await.expect("write resume");
    let msgs = read_until_any(&mut conn, b"Cs", "resume completes").await;
    assert_eq!(
        msgs.last().map(|(k, _)| *k),
        Some(b'C'),
        "resumed: {msgs:?}"
    );
    assert_eq!(data_rows(&msgs).len(), 1, "second row: {msgs:?}");

    let conn2 = &mut conn;
    conn2
        .write_all(&frame(b'S', &[]))
        .await
        .expect("write sync");
    let msgs = read_until_ready(conn2).await;
    assert_eq!(ready_status(&msgs), b'T', "still in tx: {msgs:?}");
    raw_simple(&mut conn, "COMMIT").await;
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE NOWAIT").await;
    assert!(error_code(&msgs).is_none(), "released at COMMIT: {msgs:?}");

    drop(conn);
    drop(other);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn client_disconnect_mid_tx_releases_locks() {
    // A client that vanishes mid-transaction (socket torn
    // down, no Terminate) must release its locks promptly —
    // the kill -9 case at protocol level.
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    raw_simple(&mut locker, "SELECT * FROM t FOR UPDATE").await;
    locker.shutdown().await.expect("shutdown socket");
    drop(locker);

    let mut other = raw_connect(addr).await;
    let mut freed = false;
    for _ in 0..50 {
        let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE NOWAIT").await;
        if error_code(&msgs).is_none() {
            freed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(freed, "locks must be released after abrupt disconnect");
    drop(other);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stalled_listener_cap_drops_bounded_and_notifier_unblocked() {
    // Queue-cap path: a listener that never reads fills its
    // 8 MiB pending cap; further notifications are DROPPED
    // (counted on the engine), the notifier never blocks, a
    // healthy listener still receives, and memory stays bounded.
    let engine = seeded_engine();
    let (addr, handle) = start_server(Arc::clone(&engine)).await;
    let mut stalled = raw_connect(addr).await;
    raw_simple(&mut stalled, "LISTEN capc").await; // never reads again
    let mut healthy = raw_connect(addr).await;
    raw_simple(&mut healthy, "LISTEN capok").await;
    let mut sender = raw_connect(addr).await;

    let payload = "x".repeat(8000);
    let notify = format!("NOTIFY capc, '{payload}'");
    let mut sent = 0usize;
    while engine.notify_cap_dropped_count() == 0 && sent < 4000 {
        let msgs = raw_simple(&mut sender, &notify).await;
        assert!(
            error_code(&msgs).is_none(),
            "notifier must not fail: {msgs:?}"
        );
        sent += 1;
    }
    assert!(
        engine.notify_cap_dropped_count() > 0,
        "cap drops must be counted (sent {sent})"
    );
    // Notifier still responsive — it never blocked on the stall.
    let msgs = raw_simple(&mut sender, "SELECT 1").await;
    assert!(error_code(&msgs).is_none(), "sender alive: {msgs:?}");
    // A healthy listener on another channel is unaffected.
    raw_simple(&mut sender, "NOTIFY capok, 'after-cap'").await;
    expect_notification(&mut healthy, "capok", "after-cap").await;
    drop(stalled);
    drop(healthy);
    drop(sender);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ddl_waits_behind_for_update_and_pg_locks_oid() {
    // N6: DROP/TRUNCATE/ALTER/VACUUM FULL/DROP INDEX wait
    // behind another session's FOR UPDATE like ACCESS
    // EXCLUSIVE waits behind ROW SHARE; plain VACUUM does not
    // wait; same-session DROP clears its lock rows; pg_locks
    // relation is the table oid (never 0).
    let (addr, handle) = start_server(engine_with_tables(&[
        "dd1", "dd2", "dd3", "dd4", "dd5", "dd6", "dd7",
    ]))
    .await;
    let mut setup = raw_connect(addr).await;
    let msgs = raw_simple(&mut setup, "CREATE INDEX idx_dd5 ON dd5 (id)").await;
    assert!(error_code(&msgs).is_none(), "index: {msgs:?}");

    // Helper inline: lock `table`, spawn the DDL, prove it
    // waits, release, prove it completes.
    async fn ddl_case(addr: SocketAddr, table: &str, ddl: &'static str) {
        let mut locker = raw_connect(addr).await;
        raw_simple(&mut locker, "BEGIN").await;
        let msgs = raw_simple(&mut locker, &format!("SELECT * FROM {table} FOR UPDATE")).await;
        assert!(error_code(&msgs).is_none(), "lock {table}: {msgs:?}");
        let blocked = spawn_query(raw_connect(addr).await, ddl);
        assert_still_blocked(&blocked, ddl).await;
        raw_simple(&mut locker, "COMMIT").await;
        let (_ddl_stream, msgs) = tokio::time::timeout(Duration::from_secs(10), blocked)
            .await
            .expect("DDL must complete after holder commits")
            .expect("ddl task");
        assert!(error_code(&msgs).is_none(), "DDL {ddl}: {msgs:?}");
        drop(locker);
    }
    ddl_case(addr, "dd1", "DROP TABLE dd1").await;
    ddl_case(addr, "dd2", "TRUNCATE dd2").await;
    ddl_case(
        addr,
        "dd3",
        "ALTER TABLE dd3 ADD COLUMN extra LONG DEFAULT 7",
    )
    .await;
    ddl_case(addr, "dd4", "VACUUM FULL dd4").await;
    ddl_case(addr, "dd5", "DROP INDEX idx_dd5").await;

    // Plain VACUUM takes no ACCESS EXCLUSIVE lock: it completes
    // while the FOR UPDATE is still held.
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    raw_simple(&mut locker, "SELECT * FROM dd6 FOR UPDATE").await;
    let done = spawn_query(raw_connect(addr).await, "VACUUM dd6");
    let (_vacuum_stream, msgs) = tokio::time::timeout(Duration::from_secs(5), done)
        .await
        .expect("plain VACUUM must not wait behind FOR UPDATE")
        .expect("vacuum task");
    assert!(error_code(&msgs).is_none(), "plain VACUUM: {msgs:?}");
    raw_simple(&mut locker, "ROLLBACK").await;
    drop(locker);

    // pg_locks.relation carries the catalog oid (matches
    // pg_class), never 0, for a held lock. Read via the raw
    // socket: `relation`/`oid` are OID-typed columns that
    // tokio-postgres cannot decode into i64.
    let mut locker = raw_connect(addr).await;
    raw_simple(&mut locker, "BEGIN").await;
    raw_simple(&mut locker, "SELECT * FROM dd7 FOR UPDATE").await;
    let mut watcher = raw_connect(addr).await;
    let msgs = raw_simple(
        &mut watcher,
        "SELECT relation FROM pg_locks WHERE mode = 'UpdateLock'",
    )
    .await;
    assert!(error_code(&msgs).is_none(), "pg_locks relation: {msgs:?}");
    let rows = data_rows(&msgs);
    assert_eq!(rows.len(), 1, "one held lock: {rows:?}");
    let rel_oid = rows[0][0].clone();
    assert_ne!(rel_oid, "0", "relation oid must not be 0");
    let msgs = raw_simple(
        &mut watcher,
        "SELECT oid FROM pg_class WHERE relname = 'dd7'",
    )
    .await;
    assert!(error_code(&msgs).is_none(), "pg_class oid: {msgs:?}");
    let rows = data_rows(&msgs);
    assert_eq!(rows.len(), 1, "pg_class row: {rows:?}");
    assert_eq!(rel_oid, rows[0][0], "pg_locks.relation == pg_class.oid");

    // Same-session DROP TABLE clears its lock rows outright.
    let msgs = raw_simple(&mut locker, "DROP TABLE dd7").await;
    assert!(error_code(&msgs).is_none(), "same-session DROP: {msgs:?}");
    let msgs = raw_simple(
        &mut watcher,
        &format!("SELECT count(*) FROM pg_locks WHERE relation = {rel_oid}"),
    )
    .await;
    assert!(error_code(&msgs).is_none(), "pg_locks after drop: {msgs:?}");
    let rows = data_rows(&msgs);
    assert_eq!(
        rows[0][0], "0",
        "no orphan lock rows after same-session DROP"
    );
    raw_simple(&mut locker, "COMMIT").await;

    drop(setup);
    drop(locker);
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// LISTEN on a replica / through the gateway: defined behaviour.
// Notifications are node-local (never WAL-logged, see
// `sql::notify`): a replica listener only receives NOTIFYs issued
// on that replica, and the gateway routes LISTEN/NOTIFY to the
// leader (Write class in its classifier). Neither may crash or
// hang. Harness mirrors tests/gateway_write_routing.rs.
// ---------------------------------------------------------------------------

use esuyo_tsdb::gateway::{start as gw_start, GatewayConfig, GatewayHandle, NodeSpec};
use esuyo_tsdb::pg::start as pg_start;
use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{AckMode, EngineOptions, ReplConfig, ReplState};

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        wal_segment_bytes: 1 << 20,
        ack_mode: AckMode::Local,
        ack_timeout_ms: 400,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(role);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
}

struct ListenNode {
    _dir: tempfile::TempDir,
    engine: Arc<Engine>,
    state: Arc<ReplState>,
    node: Option<NodeHandle>,
    pg: Option<ServerHandle>,
    pg_addr: SocketAddr,
    repl_addr: SocketAddr,
}

impl ListenNode {
    fn spec(&self) -> NodeSpec {
        NodeSpec {
            pg_addr: self.pg_addr,
            repl_addr: self.repl_addr,
        }
    }
    async fn start_pg(&mut self) {
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 50,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(Arc::clone(&self.state)),
            copy_chunk_rows: 100_000,
            ..Default::default()
        };
        let server = pg_start(Arc::clone(&self.engine), cfg)
            .await
            .expect("pg start");
        self.pg_addr = server.local_addr();
        self.pg = Some(server);
    }
    async fn stop_pg(&mut self) {
        if let Some(s) = self.pg.take() {
            s.shutdown().await;
        }
    }
}

struct ListenCluster {
    leader: ListenNode,
    replica: ListenNode,
    secret: Vec<u8>,
}

impl ListenCluster {
    async fn start() -> Self {
        let secret = b"notify-listen-cluster-secret".to_vec();
        let mk = |role: Role, name: &str| {
            let dir = tempfile::tempdir().expect("tempdir");
            let (engine, state) = repl_engine(dir.path(), role, name);
            ListenNode {
                _dir: dir,
                engine,
                state,
                node: None,
                pg: None,
                pg_addr: "127.0.0.1:0".parse().expect("addr"),
                repl_addr: "127.0.0.1:0".parse().expect("addr"),
            }
        };
        let mut leader = mk(Role::Leader, "leader");
        let mut replica = mk(Role::Replica, "replica");

        let leader_node = start_node(
            Arc::clone(&leader.engine),
            Arc::clone(&leader.state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".into()),
                follow_addr: None,
            },
        )
        .await
        .expect("leader node");
        leader.repl_addr = leader_node.repl_addr().expect("leader repl addr");
        leader.node = Some(leader_node);
        let leader_repl = leader.repl_addr.to_string();

        replica
            .state
            .set_leader_addr(Some(leader_repl.clone()))
            .expect("replica leader addr");
        let replica_node = start_node(
            Arc::clone(&replica.engine),
            Arc::clone(&replica.state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".into()),
                follow_addr: Some(leader_repl),
            },
        )
        .await
        .expect("replica node");
        replica.repl_addr = replica_node.repl_addr().expect("replica repl addr");
        replica.node = Some(replica_node);

        leader.start_pg().await;
        replica.start_pg().await;
        ListenCluster {
            leader,
            replica,
            secret,
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn listen_on_replica_local_only_and_gateway_to_leader() {
    let mut cluster = ListenCluster::start().await;
    let leader_addr = cluster.leader.pg_addr;
    let replica_addr = cluster.replica.pg_addr;

    // Replication itself works (the replica is a healthy node):
    // a leader write reaches replica reads.
    let mut leader = raw_connect(leader_addr).await;
    raw_simple(&mut leader, "CREATE TABLE gt (ts TIMESTAMP, id LONG)").await;
    raw_simple(
        &mut leader,
        "INSERT INTO gt VALUES ('2026-12-11 10:00:00', 7)",
    )
    .await;
    let mut replica_reader = raw_connect(replica_addr).await;
    let mut caught_up = false;
    for _ in 0..100 {
        let msgs = raw_simple(&mut replica_reader, "SELECT count(*) FROM gt").await;
        if error_code(&msgs).is_none() && data_rows(&msgs).first().is_some_and(|r| r[0] == "1") {
            caught_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(caught_up, "replica must catch up leader writes");

    // Defined behaviour: LISTEN on the replica registers locally
    // and delivers notifications issued ON THE REPLICA...
    let mut rlistener = raw_connect(replica_addr).await;
    let msgs = raw_simple(&mut rlistener, "LISTEN rc").await;
    assert!(error_code(&msgs).is_none(), "replica LISTEN: {msgs:?}");
    let mut rsender = raw_connect(replica_addr).await;
    let msgs = raw_simple(&mut rsender, "NOTIFY rc, 'local1'").await;
    assert!(error_code(&msgs).is_none(), "replica NOTIFY: {msgs:?}");
    expect_notification(&mut rlistener, "rc", "local1").await;

    // ...but notifications issued on the leader are node-local
    // to the leader and are NOT forwarded to the replica (they
    // are never WAL-logged). This must neither arrive nor hang.
    raw_simple(&mut leader, "NOTIFY rc, 'from-leader'").await;
    expect_no_notification(&mut rlistener, "leader NOTIFY is not forwarded").await;
    // The replica connection is still healthy afterwards.
    let msgs = raw_simple(&mut rlistener, "SELECT 1").await;
    assert!(
        error_code(&msgs).is_none(),
        "replica still serving: {msgs:?}"
    );

    // Through the gateway: LISTEN/NOTIFY are Write-class and
    // route to the leader, and a LISTEN pins the gateway session
    // to that leader backend (the registration is backend-session
    // state). Defined gateway behaviour: the gateway relays
    // backend frames only while executing a client batch, so a
    // gateway listener gets no unsolicited idle push — delivery
    // happens at its next sync point on the pinned backend,
    // before that batch's ReadyForQuery.
    let gw_config = GatewayConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        nodes: vec![cluster.leader.spec(), cluster.replica.spec()],
        cluster_secret: Some(cluster.secret.clone()),
        backend_user: "esuyo".to_string(),
        backend_password: None,
        backend_auth: AuthMode::Trust,
        max_lag_records: 100_000,
        max_lag_ms: 0,
        poll_interval_ms: 100,
        wait_for_seq_timeout_ms: 600,
        max_connections: 50,
        idle_timeout_secs: 0,
        log_routing: false,
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
    };
    let gw: GatewayHandle = gw_start(gw_config).await.expect("gateway start");
    let gw_addr = gw.local_addr();
    let mut glistener = raw_connect(gw_addr).await;
    let msgs = raw_simple(&mut glistener, "LISTEN gc").await;
    assert!(error_code(&msgs).is_none(), "gateway LISTEN: {msgs:?}");
    let mut gsender = raw_connect(gw_addr).await;
    let msgs = raw_simple(&mut gsender, "NOTIFY gc, 'via-gateway'").await;
    assert!(error_code(&msgs).is_none(), "gateway NOTIFY: {msgs:?}");

    drop(leader);
    drop(replica_reader);
    drop(rlistener);
    drop(rsender);
    drop(gsender);
    // No unsolicited idle push through the gateway (see above);
    // either way the one notification must arrive before the
    // ReadyForQuery of the sync point that delivers it.
    match read_msg_timeout(&mut glistener, Duration::from_secs(2)).await {
        Some((kind, body)) => {
            assert_eq!(kind, b'A', "gateway idle delivery");
            assert_eq!(parse_notification(&body).2, "via-gateway");
        }
        None => {
            let msgs = raw_simple(&mut glistener, "SELECT 1").await;
            let kinds = msg_kinds(&msgs);
            let pos_a = kinds.iter().position(|x| *x == b'A');
            let pos_z = kinds.iter().position(|x| *x == b'Z').expect("Z present");
            assert!(
                pos_a.is_some_and(|p| p < pos_z),
                "gateway next-sync delivery before Z: {kinds:?} {msgs:?}"
            );
        }
    }
    drop(glistener);
    gw.shutdown().await;
    cluster.leader.stop_pg().await;
    cluster.replica.stop_pg().await;
}

// ---------------------------------------------------------------------------
// Review regressions (N1, N2, N4, N5, N6)
// ---------------------------------------------------------------------------

fn bind_frame_params(portal: &str, stmt: &str, params: &[Option<&str>]) -> Vec<u8> {
    let mut body = cstr(portal);
    body.extend_from_slice(&cstr(stmt));
    body.extend_from_slice(&0i16.to_be_bytes()); // all text formats
    body.extend_from_slice(&(params.len() as i16).to_be_bytes());
    for p in params {
        match p {
            Some(v) => {
                body.extend_from_slice(&(v.len() as i32).to_be_bytes());
                body.extend_from_slice(v.as_bytes());
            }
            None => body.extend_from_slice(&(-1i32).to_be_bytes()),
        }
    }
    body.extend_from_slice(&0i16.to_be_bytes()); // all text results
    frame(b'B', &body)
}

#[tokio::test(flavor = "multi_thread")]
async fn extended_errors_abort_block_and_release_locks() {
    // N1 round 2: an extended-protocol Parse error and a deferred
    // INSERT parameter decode error inside an explicit block must
    // both abort it (ready status E), use 22P02 for the decode error
    // like PG18, and release the earlier FOR UPDATE lock immediately.
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut setup = raw_connect(addr).await;
    let msgs = raw_simple(&mut setup, "CREATE TABLE ins (id LONG, v DOUBLE)").await;
    assert!(error_code(&msgs).is_none(), "create ins: {msgs:?}");

    let mut locker = raw_connect(addr).await;
    let mut other = raw_connect(addr).await;

    // Extended Parse syntax error.
    raw_simple(&mut locker, "BEGIN").await;
    let msgs = raw_simple(&mut locker, "SELECT * FROM t FOR UPDATE").await;
    assert!(error_code(&msgs).is_none(), "lock: {msgs:?}");
    let mut wire = parse_frame("", "SELECT * FROM");
    wire.extend(frame(b'S', &[]));
    locker.write_all(&wire).await.expect("write parse error");
    let msgs = read_until_ready(&mut locker).await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("42601"),
        "Parse syntax error: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), b'E', "aborted status: {msgs:?}");
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE NOWAIT").await;
    assert!(
        error_code(&msgs).is_none(),
        "locks must be released at extended Parse error: {msgs:?}"
    );
    raw_simple(&mut locker, "ROLLBACK").await;

    // Deferred fast-INSERT parameter decode error: 22P02, lock released.
    raw_simple(&mut locker, "BEGIN").await;
    let msgs = raw_simple(&mut locker, "SELECT * FROM t FOR UPDATE").await;
    assert!(error_code(&msgs).is_none(), "lock: {msgs:?}");
    let mut wire = parse_frame("", "INSERT INTO ins (id, v) VALUES ($1, $2)");
    wire.extend(bind_frame_params("", "", &[Some("abc"), Some("1.5")]));
    wire.extend(execute_frame("", 0));
    wire.extend(frame(b'S', &[]));
    locker.write_all(&wire).await.expect("write decode error");
    let msgs = read_until_ready(&mut locker).await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("22P02"),
        "deferred decode error code: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), b'E', "aborted status: {msgs:?}");
    let msgs = raw_simple(&mut other, "SELECT * FROM t FOR UPDATE NOWAIT").await;
    assert!(
        error_code(&msgs).is_none(),
        "locks must be released at deferred decode error: {msgs:?}"
    );
    raw_simple(&mut locker, "ROLLBACK").await;

    drop(locker);
    drop(other);
    drop(setup);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn explicit_writes_fail_commit_after_replacing_ddl() {
    // N2 round 2: DROP+CREATE, CREATE OR REPLACE and TRUNCATE race
    // explicit-block writes; COMMIT must return retryable 40001
    // instead of reporting success after silently losing the write.
    let (addr, handle) = start_server(engine_with_tables(&["t1", "t2", "t3"])).await;

    let mut b = raw_connect(addr).await;

    // 1. immediate UPDATE + DROP + CREATE same name.
    let mut a = raw_connect(addr).await;
    raw_simple(&mut a, "BEGIN").await;
    let msgs = raw_simple(&mut a, "UPDATE t1 SET v = 99 WHERE id = 1").await;
    assert!(error_code(&msgs).is_none(), "UPDATE t1: {msgs:?}");
    for sql in [
        "DROP TABLE t1",
        "CREATE TABLE t1 (ts TIMESTAMP, id LONG, v DOUBLE)",
        "INSERT INTO t1 VALUES ('2026-12-12 10:00:00', 2, 200)",
    ] {
        let msgs = raw_simple(&mut b, sql).await;
        assert!(error_code(&msgs).is_none(), "{sql}: {msgs:?}");
    }
    let msgs = raw_simple(&mut a, "COMMIT").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("40001"),
        "UPDATE + DROP/CREATE commit: {msgs:?}"
    );

    // 2. immediate DELETE + TRUNCATE.
    let mut a = raw_connect(addr).await;
    raw_simple(&mut a, "BEGIN").await;
    let msgs = raw_simple(&mut a, "DELETE FROM t2 WHERE id = 1").await;
    assert!(error_code(&msgs).is_none(), "DELETE t2: {msgs:?}");
    let msgs = raw_simple(&mut b, "TRUNCATE TABLE t2").await;
    assert!(error_code(&msgs).is_none(), "TRUNCATE t2: {msgs:?}");
    let msgs = raw_simple(&mut a, "COMMIT").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("40001"),
        "DELETE + TRUNCATE commit: {msgs:?}"
    );

    // 3. staged INSERT + CREATE OR REPLACE.
    let mut a = raw_connect(addr).await;
    raw_simple(&mut a, "BEGIN").await;
    let msgs = raw_simple(
        &mut a,
        "INSERT INTO t3 VALUES ('2026-12-12 10:00:00', 2, 200)",
    )
    .await;
    assert!(error_code(&msgs).is_none(), "INSERT t3: {msgs:?}");
    let msgs = raw_simple(
        &mut b,
        "CREATE OR REPLACE TABLE t3 (ts TIMESTAMP, id LONG, v DOUBLE)",
    )
    .await;
    assert!(
        error_code(&msgs).is_none(),
        "CREATE OR REPLACE t3: {msgs:?}"
    );
    let msgs = raw_simple(&mut a, "COMMIT").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("40001"),
        "staged INSERT + CREATE OR REPLACE commit: {msgs:?}"
    );

    drop(a);
    drop(b);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ddl_locks_cover_create_or_replace_seal_compress() {
    // N6 round 2: CREATE OR REPLACE TABLE and SEAL TABLE take
    // ACCESS EXCLUSIVE and wait behind an explicit FOR UPDATE lock.
    // COMPRESS TABLE is the #447 exception: it no longer takes
    // AccessExclusive (that held same-table INSERTs for the whole
    // encode), so it must NOT wait behind the holder.
    let engine = Engine::in_memory();
    for sql in [
        "CREATE TABLE cr (ts TIMESTAMP, id LONG, v DOUBLE)",
        "INSERT INTO cr VALUES ('2026-12-11 10:00:00', 1, 1.5)",
        "CREATE TABLE sc (ts TIMESTAMP, sym SYMBOL, v DOUBLE) CLUSTER BY (sym)",
        "INSERT INTO sc VALUES ('2026-12-10 10:00:00', 'A', 1.0)",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    let (addr, handle) = start_server(Arc::new(engine)).await;

    async fn blocked_then_release(
        addr: SocketAddr,
        table: &str,
        ddl: &'static str,
        expect_ok: bool,
    ) {
        let mut locker = raw_connect(addr).await;
        raw_simple(&mut locker, "BEGIN").await;
        let msgs = raw_simple(&mut locker, &format!("SELECT * FROM {table} FOR UPDATE")).await;
        assert!(error_code(&msgs).is_none(), "lock {table}: {msgs:?}");
        let pending = spawn_query(raw_connect(addr).await, ddl);
        assert_still_blocked(&pending, ddl).await;
        raw_simple(&mut locker, "COMMIT").await;
        let (_stream, msgs) = tokio::time::timeout(Duration::from_secs(10), pending)
            .await
            .unwrap_or_else(|_| panic!("{ddl} must complete after holder commits"))
            .expect("ddl task");
        if expect_ok {
            assert!(error_code(&msgs).is_none(), "{ddl}: {msgs:?}");
        }
        drop(locker);
    }

    blocked_then_release(
        addr,
        "cr",
        "CREATE OR REPLACE TABLE cr (ts TIMESTAMP, id LONG, v DOUBLE)",
        true,
    )
    .await;
    blocked_then_release(addr, "sc", "SEAL TABLE sc FOR DATE '2026-12-10'", true).await;
    // #447: COMPRESS TABLE takes no AccessExclusive lock, so it
    // proceeds immediately behind a FOR UPDATE holder instead of
    // waiting for it. (It then errors: COMPRESS requires a
    // disk-backed table and `sc` is in-memory — the no-wait is the
    // behavior under test.)
    {
        let mut locker = raw_connect(addr).await;
        raw_simple(&mut locker, "BEGIN").await;
        let msgs = raw_simple(&mut locker, "SELECT * FROM sc FOR UPDATE").await;
        assert!(error_code(&msgs).is_none(), "lock sc: {msgs:?}");
        let pending = spawn_query(
            raw_connect(addr).await,
            "COMPRESS TABLE sc FOR DATE '2026-12-10'",
        );
        let (_stream, msgs) = tokio::time::timeout(Duration::from_secs(10), pending)
            .await
            .expect("COMPRESS must not wait behind FOR UPDATE (#447)")
            .expect("ddl task");
        assert!(
            error_code(&msgs).is_some(),
            "in-memory COMPRESS errors after proceeding: {msgs:?}"
        );
        raw_simple(&mut locker, "COMMIT").await;
        drop(locker);
    }

    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fromless_shape_fixes_and_trailing_comment() {
    // N5 round 2: LIMIT placement, quoted OF relation (42P01),
    // scalar subquery locking, and comment-only trailing pieces.
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut conn = raw_connect(addr).await;
    for sql in [
        "SELECT 1 FOR UPDATE LIMIT 1",
        "SELECT 1 LIMIT 1 FOR UPDATE",
        "SELECT (SELECT 1 FOR UPDATE)",
        "SELECT 1; -- trailing comment",
    ] {
        let msgs = raw_simple(&mut conn, sql).await;
        assert!(error_code(&msgs).is_none(), "{sql}: {msgs:?}");
        assert_eq!(data_rows(&msgs).len(), 1, "{sql} rows: {msgs:?}");
    }
    for sql in ["SELECT 1 FOR UPDATE OF x", "SELECT 1 FOR UPDATE OF \"x\""] {
        let msgs = raw_simple(&mut conn, sql).await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("42P01"),
            "{sql}: {msgs:?}"
        );
    }
    drop(conn);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn copy_from_stdin_defers_pending_notification_until_done() {
    // N4 round 2: a queued notification must not be pumped while
    // COPY FROM STDIN is still in progress; it is delivered after
    // CopyDone's CommandComplete (C, A, Z).
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut listener = raw_connect(addr).await;
    raw_simple(&mut listener, "LISTEN c").await;
    let mut sender = raw_connect(addr).await;

    listener
        .write_all(&frame(b'Q', &cstr("COPY t FROM STDIN")))
        .await
        .expect("write COPY");
    let m0 = read_until_any(&mut listener, b"GE", "CopyInResponse").await;
    assert_eq!(m0.last().map(|m| m.0), Some(b'G'), "COPY start: {m0:?}");

    let msgs = raw_simple(&mut sender, "NOTIFY c, 'duringcopy'").await;
    assert!(error_code(&msgs).is_none(), "NOTIFY: {msgs:?}");
    let mid = read_msg_timeout(&mut listener, Duration::from_millis(250)).await;
    assert!(
        mid.is_none(),
        "notification must not be pushed mid-CopyIn: {mid:?}"
    );

    listener
        .write_all(&frame(b'd', b"2026-12-12 10:00:00\tAAPL\t10.0\t1\n"))
        .await
        .expect("write CopyData");
    listener
        .write_all(&frame(b'c', &[]))
        .await
        .expect("write CopyDone");
    let msgs = read_until_ready(&mut listener).await;
    assert!(error_code(&msgs).is_none(), "COPY done: {msgs:?}");
    let kinds = msg_kinds(&msgs);
    let pos = |k: u8| kinds.iter().position(|x| *x == k);
    assert!(
        pos(b'C').is_some() && pos(b'A').is_some() && pos(b'Z').is_some(),
        "C/A/Z all present: {kinds:?} {msgs:?}"
    );
    assert!(
        pos(b'C').unwrap() < pos(b'A').unwrap() && pos(b'A').unwrap() < pos(b'Z').unwrap(),
        "order must be C, A, Z after CopyDone: {kinds:?}"
    );
    let body = msgs[pos(b'A').unwrap()].1.clone();
    assert_eq!(parse_notification(&body).2, "duringcopy");

    drop(listener);
    drop(sender);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queued_notification_precedes_extended_parse_error() {
    // N4 round 2: a queued notification precedes the cycle's first
    // response (A before E/Z on an extended Parse error).
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut listener = raw_connect(addr).await;
    raw_simple(&mut listener, "LISTEN wc").await;
    let mut sender = raw_connect(addr).await;
    let msgs = raw_simple(&mut sender, "NOTIFY wc, 'p1'").await;
    assert!(error_code(&msgs).is_none(), "NOTIFY: {msgs:?}");
    let mut wire = parse_frame("", "SELECT * FROM");
    wire.extend(frame(b'S', &[]));
    listener.write_all(&wire).await.expect("write extended");
    let msgs = read_until_ready(&mut listener).await;
    let kinds = msg_kinds(&msgs);
    assert_eq!(error_code(&msgs).as_deref(), Some("42601"), "{msgs:?}");
    let pos_a = kinds.iter().position(|x| *x == b'A');
    let pos_e = kinds.iter().position(|x| *x == b'E').expect("E");
    assert!(
        pos_a.is_some_and(|p| p < pos_e),
        "A must precede E: {kinds:?} {msgs:?}"
    );
    assert_eq!(parse_notification(&msgs[pos_a.unwrap()].1).2, "p1");
    raw_simple(&mut listener, "ROLLBACK").await;
    drop(listener);
    drop(sender);
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// #247: forced writer-lane scan pool must not lose pg_notify
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn pg_notify_forced_writer_simple_and_extended() {
    // Deterministic #247 repro: forcing writer_active puts every
    // SELECT chunk (including the one-row constant form) on the
    // reserved writer scan pool, whose threads never saw the calling
    // thread's notify hub. Simple protocol, extended protocol, and
    // the per-row FROM form must all still deliver.
    esuyo_tsdb::delete_sched::set_writer_active_forced_for_test(true);
    let (addr, handle) = start_server(seeded_engine()).await;
    let mut listener = raw_connect(addr).await;
    raw_simple(&mut listener, "LISTEN c247w").await;

    // Simple protocol, constant form.
    let mut sender = raw_connect(addr).await;
    let msgs = raw_simple(&mut sender, "SELECT pg_notify('c247w', 'simple247')").await;
    assert!(error_code(&msgs).is_none(), "simple pg_notify: {msgs:?}");
    expect_notification(&mut listener, "c247w", "simple247").await;

    // Per-row form over a scan chunk.
    let msgs = raw_simple(&mut sender, "SELECT pg_notify('c247w', sym) FROM t").await;
    assert!(error_code(&msgs).is_none(), "per-row pg_notify: {msgs:?}");
    expect_notification(&mut listener, "c247w", "AAPL").await;
    expect_notification(&mut listener, "c247w", "MSFT").await;

    // Extended protocol self-notification: C, A, Z in order.
    let mut conn = raw_connect(addr).await;
    raw_simple(&mut conn, "LISTEN c247w").await;
    let mut wire = parse_frame("", "SELECT pg_notify('c247w', 'ext247')");
    wire.extend(bind_frame("", ""));
    wire.extend(execute_frame("", 0));
    wire.extend(frame(b'S', &[]));
    conn.write_all(&wire).await.expect("write extended");
    let msgs = read_until_ready(&mut conn).await;
    let kinds = msg_kinds(&msgs);
    let pos = |k: u8| kinds.iter().position(|x| *x == k);
    assert!(
        pos(b'C').is_some() && pos(b'A').is_some() && pos(b'Z').is_some(),
        "C/A/Z all present under forced writer: {kinds:?} {msgs:?}"
    );
    assert!(
        pos(b'C').unwrap() < pos(b'A').unwrap() && pos(b'A').unwrap() < pos(b'Z').unwrap(),
        "order must be C, A, Z: {kinds:?}"
    );
    assert_eq!(parse_notification(&msgs[pos(b'A').unwrap()].1).2, "ext247");

    esuyo_tsdb::delete_sched::set_writer_active_forced_for_test(false);
    drop(conn);
    drop(listener);
    drop(sender);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn parallel_notify_and_sequence_stress_forced_writer() {
    // #247 stress: 8 writer sessions inserting while 8 notifier
    // sessions run SELECT pg_notify / nextval / random() FROM t /
    // currval (plus setseed/RAISE probes, unsupported in this engine
    // and expected to error exactly as with the lane off), with the
    // writer signal forced on. Every notification must arrive
    // exactly once, to its own listener, in per-session order;
    // sequence values must be gap-free across all sessions.
    const SESSIONS: usize = 8;
    const PER_SESSION: usize = 125;
    const WRITER_INSERTS: usize = 40;

    esuyo_tsdb::delete_sched::set_writer_active_forced_for_test(true);
    let engine = seeded_engine();
    engine
        .execute("CREATE SEQUENCE stressseq247")
        .expect("create stress sequence");
    let (addr, handle) = start_server(engine).await;

    let mut writer_joins = Vec::new();
    let mut notifier_joins = Vec::new();
    // 8 writer sessions.
    for _ in 0..SESSIONS {
        writer_joins.push(tokio::spawn(async move {
            let mut stmts = 0usize;
            let mut c = raw_connect(addr).await;
            for _ in 0..WRITER_INSERTS {
                let msgs = raw_simple(
                    &mut c,
                    "INSERT INTO t VALUES ('2026-12-11 10:02:00','NVDA',800.0,10)",
                )
                .await;
                assert!(error_code(&msgs).is_none(), "writer insert: {msgs:?}");
                stmts += 1;
            }
            stmts
        }));
    }
    // 8 notifier sessions, each with its own listener connection.
    for i in 0..SESSIONS {
        notifier_joins.push(tokio::spawn(async move {
            let chan = format!("f247s{i}");
            let mut listener = raw_connect(addr).await;
            raw_simple(&mut listener, &format!("LISTEN {chan}")).await;
            let mut c = raw_connect(addr).await;
            let mut stmts = 0usize;
            let mut nextvals: Vec<i64> = Vec::new();
            let mut unsupported = 0usize;
            for j in 0..PER_SESSION {
                let msgs = raw_simple(&mut c, &format!("SELECT pg_notify('{chan}', 'm{j}')")).await;
                assert!(error_code(&msgs).is_none(), "pg_notify s{i} m{j}: {msgs:?}");
                stmts += 1;
                let msgs = raw_simple(&mut c, "SELECT nextval('stressseq247')").await;
                assert!(error_code(&msgs).is_none(), "nextval s{i}: {msgs:?}");
                let rows = data_rows(&msgs);
                nextvals.push(rows[0][0].parse::<i64>().expect("nextval digits"));
                stmts += 1;
            }
            // random() over a scan chunk: values in [0,1).
            for _ in 0..5 {
                let msgs = raw_simple(&mut c, "SELECT random() FROM t").await;
                assert!(error_code(&msgs).is_none(), "random: {msgs:?}");
                for row in data_rows(&msgs) {
                    let v: f64 = row[0].parse().expect("random digits");
                    assert!((0.0..1.0).contains(&v), "random in [0,1): {v}");
                }
                stmts += 1;
            }
            // currval must equal this session's last nextval.
            let msgs = raw_simple(&mut c, "SELECT currval('stressseq247')").await;
            assert!(error_code(&msgs).is_none(), "currval: {msgs:?}");
            let cv: i64 = data_rows(&msgs)[0][0].parse().expect("currval digits");
            assert_eq!(cv, *nextvals.last().expect("nextvals"), "session currval");
            stmts += 1;
            // Unsupported session functions error identically (lane on).
            for sql in [
                "SELECT setseed(0.5)",
                "DO $$ BEGIN RAISE NOTICE 'x'; END $$",
            ] {
                let msgs = raw_simple(&mut c, sql).await;
                assert!(error_code(&msgs).is_some(), "{sql} must error: {msgs:?}");
                unsupported += 1;
                stmts += 1;
            }
            // Collect every notification for THIS listener, in order.
            let mut payloads: Vec<String> = Vec::new();
            while payloads.len() < PER_SESSION {
                let (kind, body) = read_msg_timeout(&mut listener, Duration::from_secs(15))
                    .await
                    .unwrap_or_else(|| panic!("listener s{i} timed out after {payloads:?}"));
                if kind == b'A' {
                    let (_, ch, pl) = parse_notification(&body);
                    assert_eq!(ch, chan, "right listener channel");
                    payloads.push(pl);
                }
            }
            (stmts, nextvals, payloads, unsupported)
        }));
    }

    let mut total_stmts = 0usize;
    for j in writer_joins {
        total_stmts += j.await.expect("writer task");
    }
    let mut all_next: Vec<i64> = Vec::new();
    let mut unsupported_total = 0usize;
    for j in notifier_joins {
        let (stmts, nextvals, payloads, unsupported) = j.await.expect("notifier task");
        total_stmts += stmts;
        unsupported_total += unsupported;
        all_next.extend(nextvals);
        let expected: Vec<String> = (0..PER_SESSION).map(|k| format!("m{k}")).collect();
        assert_eq!(
            payloads, expected,
            "exactly-once, in-order delivery to the right listener"
        );
    }
    esuyo_tsdb::delete_sched::set_writer_active_forced_for_test(false);

    all_next.sort_unstable();
    let expected_next: Vec<i64> = (1..=(SESSIONS * PER_SESSION) as i64).collect();
    assert_eq!(
        all_next, expected_next,
        "sequence values gap-free and duplicate-free across sessions"
    );
    assert_eq!(
        unsupported_total,
        SESSIONS * 2,
        "setseed+RAISE probes per session"
    );
    assert!(
        total_stmts >= 2_000,
        "stress must examine N>=2000 statements, got {total_stmts}"
    );
    eprintln!(
        "FORCED247_STRESS N_stmts={total_stmts} notifications={} nextvals={} unsupported={unsupported_total}",
        SESSIONS * PER_SESSION,
        all_next.len()
    );
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// #252: parallel paths outside run_select must carry the full
// statement context (notify hub, session id, datestyle, ...)
// ---------------------------------------------------------------------------

async fn drain_notifications_252(stream: &mut TcpStream) -> Vec<String> {
    let mut out = Vec::new();
    while let Some((kind, body)) = read_msg_timeout(stream, Duration::from_millis(250)).await {
        assert_eq!(kind, b'A', "unexpected message kind {kind} in drain");
        out.push(parse_notification(&body).2);
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn pg_notify_complex_paths_carry_stmt_context() {
    // #252 permanent proof: the review probes (299,998 rows = 2
    // CHUNK_ROWS ranges, so every named path really runs parallel
    // chunk tasks) for subquery/complex, join, window, extended
    // protocol, COPY TO from a query, session datestyle, and
    // explicit-tx staging — with the writer lane forced OFF and
    // ON. Pre-fix every complex case delivered 0 notifications
    // and datestyle_complex was 299,998/299,998 wrong.
    let engine = Engine::in_memory();
    for sql in [
        "CREATE TABLE big252 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        "INSERT INTO big252 SELECT '2026-12-11 10:00:00'::timestamp, 'AAPL', 100.0, 1 FROM generate_series(1, 99999)",
        "INSERT INTO big252 SELECT '2026-12-11 10:00:00'::timestamp, 'AAPL', 100.0, 1 FROM generate_series(1, 99999)",
        "INSERT INTO big252 SELECT '2026-12-11 10:00:00'::timestamp, 'AAPL', 100.0, 1 FROM generate_series(1, 99999)",
        "INSERT INTO big252 VALUES ('2026-12-11 10:00:00','RARE',1.0,1)",
        "CREATE TABLE t252 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        "INSERT INTO t252 VALUES ('2026-12-11 10:00:00','RARE',1.0,1),('2026-12-11 10:01:00','AAPL',2.0,2)",
    ] {
        engine.execute(sql).unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    let (addr, handle) = start_server(Arc::new(engine)).await;
    let mut listener = raw_connect(addr).await;
    raw_simple(&mut listener, "LISTEN c252").await;
    let mut sender = raw_connect(addr).await;
    raw_simple(&mut sender, "SET datestyle TO 'German, DMY'").await;

    // (case name, notification count) across both lane rounds,
    // plus datestyle wrong-row counts and tx observations.
    let mut counts: Vec<(bool, String, usize)> = Vec::new();
    let mut ds_wrong: Vec<(bool, usize)> = Vec::new();
    let mut tx_ok: Vec<bool> = Vec::new();
    for force in [false, true] {
        esuyo_tsdb::delete_sched::set_writer_active_forced_for_test(force);
        let cases: Vec<(&str, &str)> = vec![
            (
                "subquery_complex",
                "SELECT CASE WHEN sym='RARE' THEN pg_notify('c252','hit') ELSE NULL END FROM (SELECT sym, px FROM big252) s",
            ),
            (
                "join",
                "SELECT CASE WHEN a.sym='RARE' THEN pg_notify('c252','hit') ELSE NULL END FROM big252 a JOIN t252 b ON a.sym = b.sym",
            ),
            (
                "window",
                "SELECT CASE WHEN sym='RARE' THEN pg_notify('c252','hit') ELSE NULL END, sum(px) OVER (ORDER BY ts) FROM big252",
            ),
        ];
        for (name, sql) in cases {
            let msgs = raw_simple(&mut sender, sql).await;
            let err = error_code(&msgs);
            assert!(err.is_none(), "{name} force={force} errored: {err:?}");
            let got = drain_notifications_252(&mut listener).await;
            counts.push((force, name.to_string(), got.len()));
        }
        // Extended protocol over the complex (derived) source.
        let mut wire = parse_frame(
            "",
            "SELECT CASE WHEN sym='RARE' THEN pg_notify('c252','ext') ELSE NULL END FROM (SELECT sym FROM big252) s",
        );
        wire.extend(bind_frame("", ""));
        wire.extend(execute_frame("", 0));
        wire.extend(frame(b'S', &[]));
        sender.write_all(&wire).await.expect("write extended");
        let msgs = read_until_ready(&mut sender).await;
        assert!(
            error_code(&msgs).is_none(),
            "extended_complex force={force}: {msgs:?}"
        );
        let got = drain_notifications_252(&mut listener).await;
        counts.push((force, "extended_complex".to_string(), got.len()));

        // COPY TO from a complex query.
        let msgs = raw_simple(
            &mut sender,
            "COPY (SELECT CASE WHEN sym='RARE' THEN pg_notify('c252','copyhit') ELSE NULL END FROM (SELECT sym FROM big252) s) TO STDOUT",
        )
        .await;
        assert!(
            error_code(&msgs).is_none(),
            "copy_to_complex force={force}: {msgs:?}"
        );
        let got = drain_notifications_252(&mut listener).await;
        counts.push((force, "copy_to_complex".to_string(), got.len()));

        // Session datestyle read on the complex path.
        let msgs = raw_simple(
            &mut sender,
            "SELECT current_setting('datestyle') FROM (SELECT sym FROM big252) s",
        )
        .await;
        assert!(error_code(&msgs).is_none(), "datestyle_complex: {msgs:?}");
        let rows = data_rows(&msgs);
        let wrong = rows.iter().filter(|r| r[0] != "German, DMY").count();
        ds_wrong.push((force, wrong));

        // Explicit tx: staged on the complex path, delivered only
        // at COMMIT, dropped on ROLLBACK.
        raw_simple(&mut sender, "BEGIN").await;
        raw_simple(
            &mut sender,
            "SELECT CASE WHEN sym='RARE' THEN pg_notify('c252','txcommit') ELSE NULL END FROM (SELECT sym FROM big252) s",
        )
        .await;
        let before = drain_notifications_252(&mut listener).await;
        let msgs = raw_simple(&mut sender, "COMMIT").await;
        assert!(error_code(&msgs).is_none(), "commit: {msgs:?}");
        let after = drain_notifications_252(&mut listener).await;
        raw_simple(&mut sender, "BEGIN").await;
        raw_simple(&mut sender, "SELECT pg_notify('c252','txrollback')").await;
        raw_simple(&mut sender, "ROLLBACK").await;
        let leaked = drain_notifications_252(&mut listener).await;
        tx_ok.push(before.is_empty() && !after.is_empty() && leaked.is_empty());
        counts.push((force, "tx_commit".to_string(), after.len()));
    }
    esuyo_tsdb::delete_sched::set_writer_active_forced_for_test(false);
    eprintln!(
        "RV252 N={} counts={counts:?} datestyle_wrong={ds_wrong:?} tx_ok={tx_ok:?}",
        counts.len()
    );
    for (force, name, n) in &counts {
        assert!(
            *n > 0,
            "case {name} force={force} delivered 0 notifications (N={})",
            counts.len()
        );
    }
    for (force, wrong) in &ds_wrong {
        assert_eq!(*wrong, 0, "datestyle_complex force={force} wrong rows");
    }
    assert!(
        tx_ok.iter().all(|v| *v),
        "tx staging/commit/rollback behaviour wrong: {tx_ok:?}"
    );
    drop(sender);
    drop(listener);
    handle.shutdown().await;
}
