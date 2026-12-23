//! `idle_in_transaction_session_timeout` / `idle_session_timeout`
//! enforcement (#318): a session idle inside a transaction block
//! (including the failed-transaction state) past
//! `idle_in_transaction_session_timeout` is terminated FATAL `25P03`
//! with its transaction rolled back (locks released, staged writes
//! discarded); a session idle outside a transaction past
//! `idle_session_timeout` is terminated FATAL `57P05`. The timers run
//! only while waiting for the next message (never during a query),
//! `0` (including via `RESET`) disables, and the server flags
//! `--idle-in-transaction-timeout-ms` / `--idle-session-timeout-ms`
//! supply the default when the session set nothing.

#![cfg(feature = "server")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::Engine;

// The fault-inject query pause is process-global; serialise this
// binary's tests so only one armed pause exists at a time.
static SERIAL: Mutex<()> = Mutex::new(());

fn serial_guard() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

fn seeded_engine() -> Arc<Engine> {
    let engine = Engine::in_memory();
    for sql in [
        "CREATE TABLE probe (ts TIMESTAMP, k BIGINT, v DOUBLE, s SYMBOL)",
        "INSERT INTO probe VALUES \
         ('2026-12-11 10:00:00', 4242, 1.0, 'A'), \
         ('2026-12-11 10:00:01', 4243, 2.0, 'B')",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    Arc::new(engine)
}

async fn start_server(
    idle_in_transaction_timeout_ms: u64,
    idle_session_timeout_ms: u64,
) -> (SocketAddr, ServerHandle) {
    let config = PgConfig {
        listen: "127.0.0.1:0".parse().expect("loopback"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        max_connections: 100,
        idle_in_transaction_timeout_ms,
        idle_session_timeout_ms,
        ..Default::default()
    };
    let handle = start(seeded_engine(), config).await.expect("server starts");
    (handle.local_addr(), handle)
}

// ---------------------------------------------------------------------------
// Raw wire helpers (same shapes as tests/cancel.rs).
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

fn startup_packet(extra: &[(&str, &str)]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&196_608i32.to_be_bytes());
    body.extend_from_slice(&cstr("user"));
    body.extend_from_slice(&cstr("esuyo"));
    body.extend_from_slice(&cstr("database"));
    body.extend_from_slice(&cstr("esuyo"));
    for (k, v) in extra {
        body.extend_from_slice(&cstr(k));
        body.extend_from_slice(&cstr(v));
    }
    body.push(0);
    let mut out = Vec::new();
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

#[derive(Debug)]
enum ReadOutcome {
    Msg(u8, Vec<u8>),
    Eof,
    Timeout,
}

async fn read_msg(stream: &mut TcpStream, dur: Duration) -> ReadOutcome {
    let mut header = [0u8; 5];
    match tokio::time::timeout(dur, stream.read_exact(&mut header)).await {
        Ok(Ok(_)) => {}
        Ok(Err(_)) => return ReadOutcome::Eof,
        Err(_) => return ReadOutcome::Timeout,
    }
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    if !(4..=64 * 1024 * 1024).contains(&len) {
        return ReadOutcome::Eof;
    }
    let mut payload = vec![0u8; (len - 4) as usize];
    match tokio::time::timeout(dur, stream.read_exact(&mut payload)).await {
        Ok(Ok(_)) => ReadOutcome::Msg(header[0], payload),
        _ => ReadOutcome::Eof,
    }
}

async fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut msgs = Vec::new();
    loop {
        match read_msg(stream, Duration::from_secs(20)).await {
            ReadOutcome::Msg(kind, payload) => {
                let done = kind == b'Z';
                msgs.push((kind, payload));
                if done {
                    return msgs;
                }
            }
            _ => panic!("connection closed before ReadyForQuery; got {msgs:?}"),
        }
    }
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

fn error_fields(msgs: &[(u8, Vec<u8>)]) -> Option<HashMap<u8, String>> {
    msgs.iter()
        .find(|(kind, _)| *kind == b'E')
        .map(|(_, payload)| parse_fields(payload))
}

fn error_code(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
    error_fields(msgs).and_then(|f| f.get(&b'C').cloned())
}

/// Text values of every DataRow, parsed properly.
fn data_rows(msgs: &[(u8, Vec<u8>)]) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for (kind, p) in msgs {
        if *kind != b'D' {
            continue;
        }
        let ncols = i16::from_be_bytes([p[0], p[1]]) as usize;
        let mut i = 2usize;
        let mut row = Vec::new();
        for _ in 0..ncols {
            let len = i32::from_be_bytes([p[i], p[i + 1], p[i + 2], p[i + 3]]);
            i += 4;
            if len < 0 {
                row.push(String::new());
            } else {
                row.push(String::from_utf8_lossy(&p[i..i + len as usize]).into_owned());
                i += len as usize;
            }
        }
        out.push(row);
    }
    out
}

fn rows_contain(msgs: &[(u8, Vec<u8>)], needle: &str) -> bool {
    msgs.iter()
        .any(|(k, p)| *k == b'D' && p.windows(needle.len()).any(|w| w == needle.as_bytes()))
}

async fn raw_connect(addr: SocketAddr) -> TcpStream {
    raw_connect_extra(addr, &[]).await
}

async fn raw_connect_extra(addr: SocketAddr, extra: &[(&str, &str)]) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("raw connect");
    stream
        .write_all(&startup_packet(extra))
        .await
        .expect("write startup");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(error_code(&msgs), None, "startup errored: {msgs:?}");
    stream
}

async fn raw_simple(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
    stream
        .write_all(&frame(b'Q', &cstr(sql)))
        .await
        .expect("write query");
    read_until_ready(stream).await
}

/// Read until the peer closes (or `dur` passes); returns everything
/// seen and whether EOF arrived.
async fn read_until_eof(stream: &mut TcpStream, dur: Duration) -> (Vec<(u8, Vec<u8>)>, bool) {
    let deadline = Instant::now() + dur;
    let mut msgs = Vec::new();
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return (msgs, false);
        }
        match read_msg(stream, remaining).await {
            ReadOutcome::Msg(kind, payload) => msgs.push((kind, payload)),
            ReadOutcome::Eof => return (msgs, true),
            ReadOutcome::Timeout => return (msgs, false),
        }
    }
}

/// Hold a conflicting lock in an explicit transaction on `a`, then
/// assert the idle timeout kills the connection with the expected
/// FATAL and closes the socket.
async fn expect_idle_kill(msgs: &[(u8, Vec<u8>)], closed: bool, code: &str, needle: &str) {
    let fields = error_fields(msgs).unwrap_or_else(|| panic!("no ErrorResponse in {msgs:?}"));
    assert_eq!(
        fields.get(&b'S').map(String::as_str),
        Some("FATAL"),
        "severity: {fields:?}"
    );
    assert_eq!(
        fields.get(&b'C').map(String::as_str),
        Some(code),
        "sqlstate: {fields:?}"
    );
    assert!(
        fields.get(&b'M').is_some_and(|m| m.contains(needle)),
        "message {:?} lacks {needle:?}",
        fields.get(&b'M')
    );
    assert!(closed, "connection must be closed after the FATAL");
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn hunt_repro_idle_in_tx_releases_lock() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut a = raw_connect(addr).await;
    for sql in [
        "SET idle_in_transaction_session_timeout = '150ms'",
        "BEGIN",
        "UPDATE probe SET v = 999.0 WHERE k = 4242",
    ] {
        let msgs = raw_simple(&mut a, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    // Idle past 150ms: FATAL 25P03, then EOF (the #318 repro).
    let (msgs, closed) = read_until_eof(&mut a, Duration::from_secs(5)).await;
    expect_idle_kill(
        &msgs,
        closed,
        "25P03",
        "terminating connection due to idle-in-transaction timeout",
    )
    .await;

    // Session B's conflicting UPDATE now succeeds despite its own
    // 700ms statement_timeout, and sees its own value landed.
    let mut b = raw_connect(addr).await;
    for sql in [
        "SET statement_timeout = '700ms'",
        "UPDATE probe SET v = 888.0 WHERE k = 4242",
    ] {
        let msgs = raw_simple(&mut b, sql).await;
        assert_eq!(error_code(&msgs), None, "B {sql}: {msgs:?}");
    }
    let msgs = raw_simple(&mut b, "SELECT v FROM probe WHERE k = 4242").await;
    assert!(rows_contain(&msgs, "888"), "B's value must land: {msgs:?}");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn staged_copy_in_tx_rolled_back_on_idle_kill() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut a = raw_connect(addr).await;
    for sql in ["SET idle_in_transaction_session_timeout = '200ms'", "BEGIN"] {
        let msgs = raw_simple(&mut a, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    a.write_all(&frame(b'Q', &cstr("COPY probe FROM STDIN")))
        .await
        .expect("write COPY");
    match read_msg(&mut a, Duration::from_secs(10)).await {
        ReadOutcome::Msg(b'G', _) => {}
        other => panic!("expected CopyInResponse, got {other:?}"),
    }
    a.write_all(&frame(b'd', b"2026-12-11 10:00:02\t9999\t1.5\tX\n"))
        .await
        .expect("write CopyData");
    a.write_all(&frame(b'c', &[]))
        .await
        .expect("write CopyDone");
    let msgs = read_until_ready(&mut a).await;
    assert_eq!(error_code(&msgs), None, "COPY: {msgs:?}");

    let (msgs, closed) = read_until_eof(&mut a, Duration::from_secs(5)).await;
    expect_idle_kill(&msgs, closed, "25P03", "idle-in-transaction").await;

    let mut b = raw_connect(addr).await;
    let msgs = raw_simple(&mut b, "SELECT COUNT(*) FROM probe WHERE k = 9999").await;
    assert_eq!(error_code(&msgs), None, "count: {msgs:?}");
    // Exact: the staged row (k=9999) must not exist; count text is "0".
    assert_eq!(
        data_rows(&msgs),
        vec![vec!["0".to_string()]],
        "staged COPY row leaked past the kill"
    );
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn failed_transaction_state_also_times_out() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut a = raw_connect(addr).await;
    let msgs = raw_simple(&mut a, "SET idle_in_transaction_session_timeout = '200ms'").await;
    assert_eq!(error_code(&msgs), None, "SET: {msgs:?}");
    let msgs = raw_simple(&mut a, "BEGIN").await;
    assert_eq!(error_code(&msgs), None, "BEGIN: {msgs:?}");
    let msgs = raw_simple(&mut a, "INSERT INTO no_such_table VALUES (1)").await;
    assert!(
        error_code(&msgs).is_some(),
        "expected the failing INSERT to error"
    );
    // ReadyForQuery byte 'E' = failed transaction; idle must still kill.
    let z = msgs
        .iter()
        .find(|(k, _)| *k == b'Z')
        .expect("ReadyForQuery");
    assert_eq!(
        z.1.last(),
        Some(&b'E'),
        "tx status must be failed: {msgs:?}"
    );

    let (msgs, closed) = read_until_eof(&mut a, Duration::from_secs(5)).await;
    expect_idle_kill(&msgs, closed, "25P03", "idle-in-transaction").await;
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn timer_does_not_run_during_long_query() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut a = raw_connect(addr).await;
    for sql in ["SET idle_in_transaction_session_timeout = '150ms'", "BEGIN"] {
        let msgs = raw_simple(&mut a, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    // Park a statement in flight at the fault-inject pause, hold it
    // well past 150ms, then release: it must complete normally.
    esuyo_tsdb::arm_query_pause_next();
    struct ReleaseOnDrop;
    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            esuyo_tsdb::release_query_pause();
        }
    }
    let _release = ReleaseOnDrop;
    a.write_all(&frame(b'Q', &cstr("SELECT COUNT(*) FROM probe")))
        .await
        .expect("write query");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !esuyo_tsdb::query_pause_reached() {
        assert!(Instant::now() < deadline, "statement never parked");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    tokio::time::sleep(Duration::from_millis(700)).await;
    esuyo_tsdb::release_query_pause();
    let msgs = read_until_ready(&mut a).await;
    assert_eq!(
        error_code(&msgs),
        None,
        "long query must not be idle-killed: {msgs:?}"
    );
    let msgs = raw_simple(&mut a, "SELECT 1").await;
    assert_eq!(error_code(&msgs), None, "connection usable: {msgs:?}");
    let msgs = raw_simple(&mut a, "ROLLBACK").await;
    assert_eq!(error_code(&msgs), None, "ROLLBACK: {msgs:?}");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn reset_and_zero_disable_the_timer() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;

    // RESET inside the block removes the session value (server
    // default 0 = off): idle past the old 150ms is harmless.
    let mut a = raw_connect(addr).await;
    for sql in [
        "SET idle_in_transaction_session_timeout = '150ms'",
        "BEGIN",
        "UPDATE probe SET v = 5.0 WHERE k = 4242",
        "RESET idle_in_transaction_session_timeout",
    ] {
        let msgs = raw_simple(&mut a, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    let msgs = raw_simple(&mut a, "SELECT 1").await;
    assert_eq!(
        error_code(&msgs),
        None,
        "RESET must disable (session alive): {msgs:?}"
    );
    let msgs = raw_simple(&mut a, "ROLLBACK").await;
    assert_eq!(error_code(&msgs), None, "ROLLBACK: {msgs:?}");

    // Explicit 0 inside the block also disables.
    let msgs = raw_simple(&mut a, "SET idle_in_transaction_session_timeout = '150ms'").await;
    assert_eq!(error_code(&msgs), None, "SET: {msgs:?}");
    for sql in [
        "BEGIN",
        "UPDATE probe SET v = 6.0 WHERE k = 4242",
        "SET idle_in_transaction_session_timeout = 0",
    ] {
        let msgs = raw_simple(&mut a, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    let msgs = raw_simple(&mut a, "SELECT 1").await;
    assert_eq!(
        error_code(&msgs),
        None,
        "0 must disable (session alive): {msgs:?}"
    );
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn server_flag_default_and_session_override() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(150, 0).await;

    // SHOW reports the server default.
    let mut a = raw_connect(addr).await;
    let msgs = raw_simple(&mut a, "SHOW idle_in_transaction_session_timeout").await;
    assert_eq!(error_code(&msgs), None, "SHOW: {msgs:?}");
    assert!(rows_contain(&msgs, "150"), "SHOW must report 150: {msgs:?}");

    // No session SET: the server flag kills the idle-in-tx session.
    for sql in ["BEGIN", "UPDATE probe SET v = 7.0 WHERE k = 4242"] {
        let msgs = raw_simple(&mut a, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    let (msgs, closed) = read_until_eof(&mut a, Duration::from_secs(5)).await;
    expect_idle_kill(&msgs, closed, "25P03", "idle-in-transaction").await;

    // A session SET of 0 overrides the server flag.
    let mut b = raw_connect(addr).await;
    for sql in [
        "SET idle_in_transaction_session_timeout = 0",
        "BEGIN",
        "UPDATE probe SET v = 8.0 WHERE k = 4243",
    ] {
        let msgs = raw_simple(&mut b, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    let msgs = raw_simple(&mut b, "SELECT 1").await;
    assert_eq!(
        error_code(&msgs),
        None,
        "session 0 must override server flag: {msgs:?}"
    );
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn idle_session_timeout_outside_transaction() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut a = raw_connect(addr).await;
    let msgs = raw_simple(&mut a, "SET idle_session_timeout = '150ms'").await;
    assert_eq!(error_code(&msgs), None, "SET: {msgs:?}");
    // Idle outside a transaction: FATAL 57P05.
    let (msgs, closed) = read_until_eof(&mut a, Duration::from_secs(5)).await;
    expect_idle_kill(&msgs, closed, "57P05", "idle session timeout").await;

    // The same setting does not fire while in a transaction block
    // (that is idle_in_transaction_session_timeout's domain, off here).
    let mut b = raw_connect(addr).await;
    for sql in ["SET idle_session_timeout = '150ms'", "BEGIN"] {
        let msgs = raw_simple(&mut b, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    let msgs = raw_simple(&mut b, "SELECT 1").await;
    assert_eq!(
        error_code(&msgs),
        None,
        "idle_session_timeout must not fire in a tx block: {msgs:?}"
    );
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn alter_role_set_applies_to_new_sessions() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut admin = raw_connect(addr).await;
    let msgs = raw_simple(
        &mut admin,
        "ALTER ROLE esuyo SET idle_in_transaction_session_timeout = '150ms'",
    )
    .await;
    assert_eq!(error_code(&msgs), None, "ALTER ROLE SET: {msgs:?}");

    // A NEW session inherits the role default.
    let mut a = raw_connect(addr).await;
    for sql in ["BEGIN", "UPDATE probe SET v = 3.0 WHERE k = 4242"] {
        let msgs = raw_simple(&mut a, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    let (msgs, closed) = read_until_eof(&mut a, Duration::from_secs(5)).await;
    expect_idle_kill(&msgs, closed, "25P03", "idle-in-transaction").await;

    // ALTER ROLE ... RESET removes it; new sessions are off again.
    let msgs = raw_simple(
        &mut admin,
        "ALTER ROLE esuyo RESET idle_in_transaction_session_timeout",
    )
    .await;
    assert_eq!(error_code(&msgs), None, "ALTER ROLE RESET: {msgs:?}");
    let mut b = raw_connect(addr).await;
    for sql in ["BEGIN", "UPDATE probe SET v = 4.0 WHERE k = 4243"] {
        let msgs = raw_simple(&mut b, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    let msgs = raw_simple(&mut b, "SELECT 1").await;
    assert_eq!(
        error_code(&msgs),
        None,
        "after ALTER ROLE RESET the session must survive: {msgs:?}"
    );
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn startup_option_sets_timeout() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut a = raw_connect_extra(
        addr,
        &[("options", "-c idle_in_transaction_session_timeout=150ms")],
    )
    .await;
    for sql in ["BEGIN", "UPDATE probe SET v = 9.0 WHERE k = 4242"] {
        let msgs = raw_simple(&mut a, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    let (msgs, closed) = read_until_eof(&mut a, Duration::from_secs(5)).await;
    expect_idle_kill(&msgs, closed, "25P03", "idle-in-transaction").await;
    handle.shutdown().await;
}
