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

/// #344: the idle timer measures idle time *between* statements.
/// Pauses between CopyData frames of a running COPY FROM STDIN
/// (longer than the limit) must not fire it; the COPY completes,
/// and only the idle wait after CopyDone is killed.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn slow_copy_completes_then_kills_after_copydone() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut a = raw_connect(addr).await;
    for sql in ["SET idle_in_transaction_session_timeout = '150ms'", "BEGIN"] {
        let msgs = raw_simple(&mut a, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    a.write_all(&frame(b'Q', &cstr("COPY probe (ts, k, v, s) FROM STDIN")))
        .await
        .expect("write COPY");
    match read_msg(&mut a, Duration::from_secs(10)).await {
        ReadOutcome::Msg(b'G', _) => {}
        other => panic!("expected CopyInResponse, got {other:?}"),
    }
    // Three CopyData frames with >limit gaps (the #344 probe shape).
    for row in [
        "2026-12-11 10:00:02\t7001\t1.5\tX\n",
        "2026-12-11 10:00:03\t7002\t2.5\tY\n",
        "2026-12-11 10:00:04\t7003\t3.5\tZ\n",
    ] {
        a.write_all(&frame(b'd', row.as_bytes()))
            .await
            .expect("write CopyData");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    a.write_all(&frame(b'c', &[]))
        .await
        .expect("write CopyDone");
    let msgs = read_until_ready(&mut a).await;
    assert_eq!(
        error_code(&msgs),
        None,
        "slow COPY must complete (COPY 3 + Ready), got {msgs:?}"
    );
    assert!(
        msgs.iter()
            .any(|(_, p)| p.windows(6).any(|w| w == b"COPY 3")),
        "COPY 3 tag: {msgs:?}"
    );

    // Now idle in the transaction: the timer is armed again.
    let (msgs, closed) = read_until_eof(&mut a, Duration::from_secs(5)).await;
    expect_idle_kill(&msgs, closed, "25P03", "idle-in-transaction").await;

    // Staged rows of the killed transaction are gone.
    let mut b = raw_connect(addr).await;
    let msgs = raw_simple(&mut b, "SELECT COUNT(*) FROM probe WHERE k >= 7001").await;
    assert_eq!(data_rows(&msgs), vec![vec!["0".to_string()]], "{msgs:?}");
    handle.shutdown().await;
}

/// #344: a pause between Bind and Execute of an extended-protocol
/// cycle (no Sync yet) longer than the limit must not kill; after
/// Sync the between-statements timer arms again.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn extended_pause_before_sync_not_killed() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut a = raw_connect(addr).await;
    for sql in ["SET idle_in_transaction_session_timeout = '150ms'", "BEGIN"] {
        let msgs = raw_simple(&mut a, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    // Parse + Bind, then pause well past the limit before Execute.
    let mut parse = Vec::new();
    parse.extend_from_slice(&cstr(""));
    parse.extend_from_slice(&cstr("SELECT 1"));
    parse.extend_from_slice(&0i16.to_be_bytes());
    a.write_all(&frame(b'P', &parse)).await.expect("Parse");
    let mut bind = Vec::new();
    bind.extend_from_slice(&cstr(""));
    bind.extend_from_slice(&cstr(""));
    bind.extend_from_slice(&0i16.to_be_bytes()); // param format codes
    bind.extend_from_slice(&0i16.to_be_bytes()); // parameters
    bind.extend_from_slice(&0i16.to_be_bytes()); // result format codes
    a.write_all(&frame(b'B', &bind)).await.expect("Bind");
    for expect in *b"12" {
        match read_msg(&mut a, Duration::from_secs(10)).await {
            ReadOutcome::Msg(k, _) if k == expect => {}
            other => panic!("expected {expect} msg, got {other:?}"),
        }
    }
    tokio::time::sleep(Duration::from_millis(450)).await;
    //Still alive: Execute + Sync completes the cycle normally.
    let mut exec = Vec::new();
    exec.extend_from_slice(&cstr(""));
    exec.extend_from_slice(&0i32.to_be_bytes());
    a.write_all(&frame(b'E', &exec)).await.expect("Execute");
    a.write_all(&frame(b'S', &[])).await.expect("Sync");
    let msgs = read_until_ready(&mut a).await;
    assert_eq!(
        error_code(&msgs),
        None,
        "extended cycle after pause must complete: {msgs:?}"
    );
    assert!(rows_contain(&msgs, "1"), "SELECT 1 row: {msgs:?}");

    // After Sync, idle in the transaction kills as usual.
    let (msgs, closed) = read_until_eof(&mut a, Duration::from_secs(5)).await;
    expect_idle_kill(&msgs, closed, "25P03", "idle-in-transaction").await;
    handle.shutdown().await;
}

/// #345: SHOW prints PostgreSQL's canonical form for both GUCs
/// (oracle values measured on PG 16.16), SET LOCAL shares the
/// store, and unparseable/out-of-range values are rejected at SET
/// time with 22023 instead of being stored.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn show_canonical_form_and_set_rejection() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut a = raw_connect(addr).await;

    async fn show_idle(a: &mut TcpStream) -> String {
        let msgs = raw_simple(a, "SHOW idle_in_transaction_session_timeout").await;
        assert_eq!(error_code(&msgs), None, "SHOW: {msgs:?}");
        data_rows(&msgs)[0][0].clone()
    }

    for (sql_value, want) in [
        ("150", "150ms"),
        ("'150ms'", "150ms"),
        ("'2s'", "2s"),
        ("'90s'", "90s"),
        ("'1min'", "1min"),
        ("'1h'", "1h"),
        ("'10us'", "0"),
        ("'1500us'", "2ms"),
        ("'2500us'", "2ms"),
        ("'1.5s'", "1500ms"),
        ("'0s'", "0"),
        ("2000", "2s"),
        ("'3661000ms'", "3661s"),
    ] {
        let msgs = raw_simple(
            &mut a,
            &format!("SET idle_in_transaction_session_timeout = {sql_value}"),
        )
        .await;
        assert_eq!(error_code(&msgs), None, "SET {sql_value}: {msgs:?}");
        assert_eq!(show_idle(&mut a).await, want, "SET {sql_value}");
    }
    // idle_session_timeout shares the canonical store.
    let msgs = raw_simple(&mut a, "SET idle_session_timeout = 150").await;
    assert_eq!(error_code(&msgs), None, "SET idle_session: {msgs:?}");
    let msgs = raw_simple(&mut a, "SHOW idle_session_timeout").await;
    assert_eq!(data_rows(&msgs)[0][0], "150ms", "idle_session SHOW");

    // Unparseable -> 22023 at SET time, value not stored.
    let msgs = raw_simple(
        &mut a,
        "SET idle_in_transaction_session_timeout = 'not-a-time'",
    )
    .await;
    let fields = error_fields(&msgs).expect("22023 expected");
    assert_eq!(
        fields.get(&b'C').map(String::as_str),
        Some("22023"),
        "{fields:?}"
    );
    assert!(
        fields.get(&b'M').is_some_and(|m| m.contains(
            "invalid value for parameter \"idle_in_transaction_session_timeout\": \"not-a-time\""
        )),
        "message: {fields:?}"
    );
    assert_eq!(show_idle(&mut a).await, "3661s", "rejected SET not stored");

    // #354: long unit names (and non-PG short forms) are rejected
    // with 22023 on PG 16/18.7 (`us`/`ms`/`s`/`min`/`h`/`d` only),
    // leaving the prior value unchanged.
    for bad in [
        "1day",
        "1 hour",
        "1000 microseconds",
        "1seconds",
        "1minutes",
        "1hr",
        "1sec",
    ] {
        let msgs = raw_simple(
            &mut a,
            &format!("SET idle_in_transaction_session_timeout = '{bad}'"),
        )
        .await;
        let fields =
            error_fields(&msgs).unwrap_or_else(|| panic!("22023 expected for {bad:?}: {msgs:?}"));
        assert_eq!(
            fields.get(&b'C').map(String::as_str),
            Some("22023"),
            "{bad:?}: {fields:?}"
        );
        assert!(
            fields.get(&b'M').is_some_and(|m| m.contains(&format!(
                "invalid value for parameter \"idle_in_transaction_session_timeout\": \"{bad}\""
            ))),
            "{bad:?} message: {fields:?}"
        );
        assert_eq!(
            show_idle(&mut a).await,
            "3661s",
            "rejected long-unit SET {bad:?} not stored"
        );
    }

    // Negative -> PG range error (22023).
    let msgs = raw_simple(&mut a, "SET idle_in_transaction_session_timeout = '-5ms'").await;
    let fields = error_fields(&msgs).expect("22023 expected");
    assert_eq!(
        fields.get(&b'C').map(String::as_str),
        Some("22023"),
        "{fields:?}"
    );
    assert!(
        fields.get(&b'M').is_some_and(|m| m.contains(
            "-5 ms is outside the valid range for parameter \"idle_in_transaction_session_timeout\" (0 .. 2147483647)"
        )),
        "message: {fields:?}"
    );

    // SET LOCAL canonicalises inside a transaction and reverts.
    for sql in [
        "BEGIN",
        "SET LOCAL idle_in_transaction_session_timeout = 150",
    ] {
        let msgs = raw_simple(&mut a, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {msgs:?}");
    }
    assert_eq!(show_idle(&mut a).await, "150ms", "SET LOCAL canonical");
    let msgs = raw_simple(&mut a, "ROLLBACK").await;
    assert_eq!(error_code(&msgs), None, "ROLLBACK: {msgs:?}");
    assert_eq!(show_idle(&mut a).await, "3661s", "SET LOCAL reverted");

    // ALTER ROLE with an invalid value is rejected the same way.
    let msgs = raw_simple(
        &mut a,
        "ALTER ROLE esuyo SET idle_in_transaction_session_timeout = 'bogus'",
    )
    .await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("22023"),
        "ALTER ROLE invalid: {msgs:?}"
    );
    handle.shutdown().await;
}

/// #527: `ALTER ROLE ... SET` of an integer-ms timeout GUC must
/// never accept-and-ignore a value: quoted long unit names refuse
/// `22023` (PostgreSQL 16), and unquoted multi-word values refuse
/// `42601` at the extra token (PostgreSQL syntax error, oracle
/// PG 18.7: `ALTER ROLE ... SET statement_timeout = 1 hour` errors
/// at "hour" and stores nothing). A previously stored good value
/// survives every refusal and still seeds a fresh login.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn alter_role_timeout_long_and_multiword_values_refused() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut a = raw_connect(addr).await;

    async fn show_on(addr: SocketAddr, name: &str) -> String {
        let mut c = raw_connect(addr).await;
        let msgs = raw_simple(&mut c, &format!("SHOW {name}")).await;
        assert_eq!(error_code(&msgs), None, "SHOW {name}: {msgs:?}");
        data_rows(&msgs)[0][0].clone()
    }

    // Seed a good stored value; a fresh login must see it.
    let msgs = raw_simple(&mut a, "ALTER ROLE esuyo SET statement_timeout = '5s'").await;
    assert_eq!(error_code(&msgs), None, "seed ALTER ROLE: {msgs:?}");
    assert_eq!(show_on(addr, "statement_timeout").await, "5s", "seeded");

    for (sql, code, needle) in [
        (
            "ALTER ROLE esuyo SET statement_timeout = 1 hour",
            "42601",
            "syntax error at or near \"hour\"",
        ),
        (
            "ALTER ROLE esuyo SET statement_timeout = 5 s",
            "42601",
            "syntax error at or near \"s\"",
        ),
        (
            "ALTER ROLE esuyo SET statement_timeout TO 1000 microseconds",
            "42601",
            "syntax error at or near \"microseconds\"",
        ),
        (
            "ALTER ROLE esuyo SET idle_in_transaction_session_timeout = 1 hour",
            "42601",
            "syntax error at or near \"hour\"",
        ),
        (
            "ALTER ROLE esuyo SET lock_timeout = 1 hour",
            "42601",
            "syntax error at or near \"hour\"",
        ),
        (
            "ALTER ROLE esuyo SET statement_timeout = '1day'",
            "22023",
            "invalid value for parameter \"statement_timeout\": \"1day\"",
        ),
        (
            "ALTER ROLE esuyo SET statement_timeout = ''",
            "22023",
            "invalid value for parameter \"statement_timeout\": \"\"",
        ),
        (
            "ALTER ROLE esuyo RESET statement_timeout extra",
            "42601",
            "syntax error at or near \"extra\"",
        ),
    ] {
        let msgs = raw_simple(&mut a, sql).await;
        let fields =
            error_fields(&msgs).unwrap_or_else(|| panic!("{code} expected for {sql:?}: {msgs:?}"));
        assert_eq!(
            fields.get(&b'C').map(String::as_str),
            Some(code),
            "{sql:?}: {fields:?}"
        );
        assert!(
            fields.get(&b'M').is_some_and(|m| m.contains(needle)),
            "{sql:?}: expected {needle:?} in {fields:?}"
        );
        assert_eq!(
            show_on(addr, "statement_timeout").await,
            "5s",
            "stored value must survive refused {sql:?}"
        );
    }

    let msgs = raw_simple(&mut a, "ALTER ROLE esuyo RESET statement_timeout").await;
    assert_eq!(error_code(&msgs), None, "cleanup RESET: {msgs:?}");
    assert_eq!(show_on(addr, "statement_timeout").await, "0", "reset");
    handle.shutdown().await;
}

/// #551 + #545 (PG 18.7 oracle, probed on dev-03): `ALTER ROLE ... SET`
/// of a start-only GUC (`port` postmaster; `max_index_keys`,
/// `server_version`, ... internal) must refuse `55P02` in the SET /
/// TO DEFAULT / RESET forms, never accept-and-ignore; a missing role
/// refuses `42704` first; `RESET ALL` still succeeds. An unquoted
/// `<number><unit>` timeout value (`= 5s`, `TO 5s`) and a doubled `=`
/// refuse `42601` (trailing junk / syntax error), as in PostgreSQL,
/// while quoted `'5s'` and bare numerics still apply. Syntax errors
/// precede the `55P02` refusal, and a stored good timeout survives
/// every refusal.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn alter_role_set_start_only_and_unquoted_timeout_refused() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut a = raw_connect(addr).await;

    async fn show_on(addr: SocketAddr, name: &str) -> String {
        let mut c = raw_connect(addr).await;
        let msgs = raw_simple(&mut c, &format!("SHOW {name}")).await;
        assert_eq!(error_code(&msgs), None, "SHOW {name}: {msgs:?}");
        data_rows(&msgs)[0][0].clone()
    }
    async fn expect_err(a: &mut TcpStream, sql: &str, code: &str, needle: &str) {
        let msgs = raw_simple(a, sql).await;
        let fields =
            error_fields(&msgs).unwrap_or_else(|| panic!("{code} expected for {sql:?}: {msgs:?}"));
        assert_eq!(
            fields.get(&b'C').map(String::as_str),
            Some(code),
            "{sql:?}: {fields:?}"
        );
        assert!(
            fields.get(&b'M').is_some_and(|m| m.contains(needle)),
            "{sql:?}: expected {needle:?} in {fields:?}"
        );
    }
    async fn expect_ok(a: &mut TcpStream, sql: &str) {
        let msgs = raw_simple(a, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql:?}: {msgs:?}");
    }

    // Seed a good stored timeout; every refusal below must keep it.
    expect_ok(&mut a, "ALTER ROLE esuyo SET statement_timeout = '5s'").await;
    assert_eq!(show_on(addr, "statement_timeout").await, "5s", "seeded");

    // #551: start-only names refuse 55P02 in every single-name form.
    let restart = "parameter \"port\" cannot be changed without restarting the server";
    for sql in [
        "ALTER ROLE esuyo SET port = '9999'",
        "ALTER ROLE esuyo SET port = 9999",
        "ALTER ROLE esuyo SET port TO '9999'",
        "ALTER ROLE esuyo SET port TO DEFAULT",
        "ALTER ROLE esuyo SET port = DEFAULT",
        "ALTER ROLE esuyo RESET port",
        "ALTER ROLE esuyo SET \"port\" = '9999'",
        "ALTER ROLE esuyo RESET \"port\"",
    ] {
        expect_err(&mut a, sql, "55P02", restart).await;
    }
    for name in [
        "max_index_keys",
        "server_version",
        "server_version_num",
        "server_encoding",
        "integer_datetimes",
        "in_hot_standby",
        "is_superuser",
    ] {
        let msg = format!("parameter \"{name}\" cannot be changed");
        for sql in [
            format!("ALTER ROLE esuyo SET {name} = '9'"),
            format!("ALTER ROLE esuyo SET {name} TO DEFAULT"),
            format!("ALTER ROLE esuyo RESET {name}"),
        ] {
            expect_err(&mut a, &sql, "55P02", &msg).await;
        }
    }
    // A missing role refuses 42704 before the 55P02 check (PG order).
    expect_err(
        &mut a,
        "ALTER ROLE nosuchrole551 SET port = '9999'",
        "42704",
        "role \"nosuchrole551\" does not exist",
    )
    .await;
    expect_err(
        &mut a,
        "ALTER ROLE nosuchrole551 RESET port",
        "42704",
        "role \"nosuchrole551\" does not exist",
    )
    .await;

    // #545: unquoted number+unit and doubled `=` refuse 42601 for
    // every stored timeout GUC.
    for name in [
        "statement_timeout",
        "lock_timeout",
        "deadlock_timeout",
        "client_connection_check_interval",
        "transaction_timeout",
        "idle_in_transaction_session_timeout",
        "idle_session_timeout",
    ] {
        expect_err(
            &mut a,
            &format!("ALTER ROLE esuyo SET {name} = 5s"),
            "42601",
            "trailing junk after numeric literal at or near \"5s\"",
        )
        .await;
        expect_err(
            &mut a,
            &format!("ALTER ROLE esuyo SET {name} TO 5s"),
            "42601",
            "trailing junk after numeric literal at or near \"5s\"",
        )
        .await;
        expect_err(
            &mut a,
            &format!("ALTER ROLE esuyo SET {name} = = '5s'"),
            "42601",
            "syntax error at or near \"=\"",
        )
        .await;
    }

    // Syntax errors precede the 55P02 refusal (PG parses first).
    expect_err(
        &mut a,
        "ALTER ROLE esuyo SET port = 5s",
        "42601",
        "trailing junk after numeric literal at or near \"5s\"",
    )
    .await;
    expect_err(
        &mut a,
        "ALTER ROLE esuyo SET port = = '9999'",
        "42601",
        "syntax error at or near \"=\"",
    )
    .await;
    expect_err(
        &mut a,
        "ALTER ROLE esuyo SET port = '9999' extra",
        "42601",
        "syntax error at or near \"extra\"",
    )
    .await;
    expect_err(
        &mut a,
        "ALTER ROLE esuyo RESET port extra",
        "42601",
        "syntax error at or near \"extra\"",
    )
    .await;
    expect_err(
        &mut a,
        "ALTER ROLE esuyo SET statement_timeout '5s'",
        "42601",
        "5s",
    )
    .await;
    expect_err(
        &mut a,
        "ALTER ROLE esuyo SET statement_timeout",
        "42601",
        "syntax error at end of input",
    )
    .await;

    // Nothing refused above stored or seeded anything.
    assert_eq!(
        show_on(addr, "statement_timeout").await,
        "5s",
        "stored timeout must survive every refusal"
    );

    // Positive controls: quoted and bare-numeric values still apply,
    // TO DEFAULT / RESET clear, and RESET ALL still succeeds.
    expect_ok(&mut a, "ALTER ROLE esuyo SET statement_timeout = 5").await;
    expect_ok(&mut a, "ALTER ROLE esuyo SET statement_timeout = .5").await;
    expect_ok(&mut a, "ALTER ROLE esuyo SET statement_timeout TO '5s'").await;
    assert_eq!(show_on(addr, "statement_timeout").await, "5s");
    expect_ok(&mut a, "ALTER ROLE esuyo SET statement_timeout TO DEFAULT").await;
    assert_eq!(show_on(addr, "statement_timeout").await, "0");
    expect_ok(&mut a, "ALTER ROLE esuyo SET statement_timeout = '5s'").await;
    expect_ok(&mut a, "ALTER ROLE esuyo RESET ALL").await;
    assert_eq!(show_on(addr, "statement_timeout").await, "0", "RESET ALL");
    handle.shutdown().await;
}

/// Round 2 (F1): `statement_timeout` (and the other honoured integer-ms
/// timeout GUCs) must never be accepted and then ignored. Bad values
/// are rejected at SET with 22023 (previous value kept, PG 16.16/18.7
/// oracle shapes), good values SHOW in PostgreSQL's canonical form,
/// and `set_config`/`ALTER ROLE ... SET` reject the same way.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn statement_and_lock_timeout_set_show_and_rejection() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;
    let mut a = raw_connect(addr).await;

    async fn show(a: &mut TcpStream, name: &str) -> String {
        let msgs = raw_simple(a, &format!("SHOW {name}")).await;
        assert_eq!(error_code(&msgs), None, "SHOW {name}: {msgs:?}");
        data_rows(&msgs)[0][0].clone()
    }
    async fn set_expect_ok(a: &mut TcpStream, stmt: &str) {
        let msgs = raw_simple(a, stmt).await;
        assert_eq!(error_code(&msgs), None, "{stmt}: {msgs:?}");
    }
    async fn set_expect_22023(a: &mut TcpStream, stmt: &str, needle: &str) {
        let msgs = raw_simple(a, stmt).await;
        let fields =
            error_fields(&msgs).unwrap_or_else(|| panic!("22023 expected for {stmt}: {msgs:?}"));
        assert_eq!(
            fields.get(&b'C').map(String::as_str),
            Some("22023"),
            "{stmt}: {fields:?}"
        );
        assert!(
            fields.get(&b'M').is_some_and(|m| m.contains(needle)),
            "{stmt}: expected {needle:?} in {fields:?}"
        );
    }

    // statement_timeout canonical SHOW forms (PG oracle).
    assert_eq!(show(&mut a, "statement_timeout").await, "0", "default");
    for (sql_value, want) in [
        ("5000", "5s"),
        ("'1500ms'", "1500ms"),
        ("'1.5s'", "1500ms"),
        ("'2500us'", "2ms"),
        ("'500us'", "0"),
        ("'1min'", "1min"),
        ("'1e3ms'", "1s"),
        ("'3661s'", "3661s"),
    ] {
        set_expect_ok(&mut a, &format!("SET statement_timeout = {sql_value}")).await;
        assert_eq!(
            show(&mut a, "statement_timeout").await,
            want,
            "SET statement_timeout = {sql_value}"
        );
    }
    // Bad values: 22023 (PG shapes), previous value kept.
    for (bad, needle) in [
        (
            "5sec",
            "invalid value for parameter \"statement_timeout\": \"5sec\"",
        ),
        (
            "1day",
            "invalid value for parameter \"statement_timeout\": \"1day\"",
        ),
        (
            "5 seconds",
            "invalid value for parameter \"statement_timeout\": \"5 seconds\"",
        ),
        (
            "-5ms",
            "-5 ms is outside the valid range for parameter \"statement_timeout\" (0 .. 2147483647)",
        ),
        (
            "2147483648ms",
            "invalid value for parameter \"statement_timeout\": \"2147483648ms\"",
        ),
        (
            "abc",
            "invalid value for parameter \"statement_timeout\": \"abc\"",
        ),
    ] {
        set_expect_22023(
            &mut a,
            &format!("SET statement_timeout = '{bad}'"),
            needle,
        )
        .await;
        assert_eq!(
            show(&mut a, "statement_timeout").await,
            "3661s",
            "rejected SET {bad:?} must keep prior value"
        );
    }

    // lock_timeout shares the integer-ms grammar and SHOW form.
    set_expect_ok(&mut a, "SET lock_timeout = '5000'").await;
    assert_eq!(show(&mut a, "lock_timeout").await, "5s", "lock SHOW");
    set_expect_22023(
        &mut a,
        "SET lock_timeout = '5sec'",
        "invalid value for parameter \"lock_timeout\": \"5sec\"",
    )
    .await;
    assert_eq!(show(&mut a, "lock_timeout").await, "5s", "lock kept");
    set_expect_22023(
        &mut a,
        "SET lock_timeout = '-5ms'",
        "-5 ms is outside the valid range for parameter \"lock_timeout\" (0 .. 2147483647)",
    )
    .await;
    assert_eq!(show(&mut a, "lock_timeout").await, "5s", "lock kept");

    // Validated stub timeout GUCs: bad rejected, good canonical.
    set_expect_22023(
        &mut a,
        "SET deadlock_timeout = '5sec'",
        "invalid value for parameter \"deadlock_timeout\": \"5sec\"",
    )
    .await;
    set_expect_ok(&mut a, "SET deadlock_timeout = '1000'").await;
    assert_eq!(
        show(&mut a, "deadlock_timeout").await,
        "1s",
        "deadlock SHOW"
    );
    set_expect_22023(
        &mut a,
        "SET client_connection_check_interval = 'abc'",
        "invalid value for parameter \"client_connection_check_interval\": \"abc\"",
    )
    .await;

    // set_config: bad rejected (22023, prior kept), good returns and
    // stores the canonical form (PG returns `3s` for input `3000`).
    set_expect_22023(
        &mut a,
        "SELECT set_config('statement_timeout', '5sec', false)",
        "invalid value for parameter \"statement_timeout\": \"5sec\"",
    )
    .await;
    assert_eq!(
        show(&mut a, "statement_timeout").await,
        "3661s",
        "set_config rejection keeps prior"
    );
    let msgs = raw_simple(
        &mut a,
        "SELECT set_config('statement_timeout', '3000', false)",
    )
    .await;
    assert_eq!(error_code(&msgs), None, "set_config good: {msgs:?}");
    assert_eq!(
        data_rows(&msgs)[0][0],
        "3s",
        "set_config returns canonical form"
    );
    assert_eq!(show(&mut a, "statement_timeout").await, "3s");
    set_expect_22023(
        &mut a,
        "SELECT set_config('idle_in_transaction_session_timeout', '1day', false)",
        "invalid value for parameter \"idle_in_transaction_session_timeout\": \"1day\"",
    )
    .await;

    // esuyo limit GUCs: unparseable values are rejected instead of
    // being silently stored and fallen back from at resolve time.
    let mem_before = show(&mut a, "esuyo_query_memory_limit").await;
    set_expect_22023(
        &mut a,
        "SET esuyo_query_memory_limit = 'bogus'",
        "invalid value for parameter \"esuyo_query_memory_limit\": \"bogus\"",
    )
    .await;
    assert_eq!(
        show(&mut a, "esuyo_query_memory_limit").await,
        mem_before,
        "rejected memory-limit SET keeps prior"
    );
    assert_eq!(
        show(&mut a, "esuyo_timestamp_precision").await,
        "6",
        "precision default"
    );
    set_expect_22023(
        &mut a,
        "SET esuyo_timestamp_precision = 7",
        "invalid value for parameter \"esuyo_timestamp_precision\": \"7\"",
    )
    .await;
    assert_eq!(
        show(&mut a, "esuyo_timestamp_precision").await,
        "6",
        "rejected precision SET keeps prior"
    );

    // ALTER ROLE ... SET statement_timeout: bad rejected (22023),
    // good stored and seeded into the next login's session.
    set_expect_22023(
        &mut a,
        "ALTER ROLE esuyo SET statement_timeout = '5sec'",
        "invalid value for parameter \"statement_timeout\": \"5sec\"",
    )
    .await;
    set_expect_ok(&mut a, "ALTER ROLE esuyo SET statement_timeout = '2500ms'").await;
    let mut b = raw_connect(addr).await;
    assert_eq!(
        show(&mut b, "statement_timeout").await,
        "2500ms",
        "ALTER ROLE-seeded statement_timeout"
    );
    set_expect_ok(&mut a, "ALTER ROLE esuyo RESET statement_timeout").await;
    handle.shutdown().await;
}

/// Round 2 (F1): bad timeout values in the startup packet (options
/// `-c` pairs and direct parameters) are refused FATAL 22023, as in
/// PostgreSQL; good values seed the session (direct parameter too);
/// the spaced bare form is refused 42601.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::await_holding_lock)]
async fn timeout_startup_packet_refused_or_seeded() {
    let _guard = serial_guard();
    let (addr, handle) = start_server(0, 0).await;

    async fn startup_msgs(addr: SocketAddr, extra: &[(&str, &str)]) -> Vec<(u8, Vec<u8>)> {
        let mut stream = TcpStream::connect(addr).await.expect("raw connect");
        stream
            .write_all(&startup_packet(extra))
            .await
            .expect("write startup");
        read_until_ready(&mut stream).await
    }

    for (label, extra, code, needle) in [
        (
            "options stmt=5sec",
            &[("options", "-c statement_timeout=5sec")][..],
            "22023",
            "invalid value for parameter \"statement_timeout\": \"5sec\"",
        ),
        (
            "direct stmt=abc",
            &[("statement_timeout", "abc")][..],
            "22023",
            "invalid value for parameter \"statement_timeout\": \"abc\"",
        ),
        (
            "options stmt=-5ms",
            &[("options", "-c statement_timeout=-5ms")][..],
            "22023",
            "-5 ms is outside the valid range for parameter \"statement_timeout\" (0 .. 2147483647)",
        ),
        (
            "options lock=5sec",
            &[("options", "-c lock_timeout=5sec")][..],
            "22023",
            "invalid value for parameter \"lock_timeout\": \"5sec\"",
        ),
        (
            "options idle=1day",
            &[(
                "options",
                "-c idle_in_transaction_session_timeout=1day",
            )][..],
            "22023",
            "invalid value for parameter \"idle_in_transaction_session_timeout\": \"1day\"",
        ),
        (
            "options deadlock=5sec",
            &[("options", "-c deadlock_timeout=5sec")][..],
            "22023",
            "invalid value for parameter \"deadlock_timeout\": \"5sec\"",
        ),
        (
            "options stmt spaced",
            &[("options", "-c statement_timeout = 5s")][..],
            "42601",
            "-c statement_timeout requires a value",
        ),
    ] {
        let msgs = startup_msgs(addr, extra).await;
        let fields =
            error_fields(&msgs).unwrap_or_else(|| panic!("{label}: refusal expected: {msgs:?}"));
        assert_eq!(
            fields.get(&b'C').map(String::as_str),
            Some(code),
            "{label}: {fields:?}"
        );
        assert!(
            fields.get(&b'M').is_some_and(|m| m.contains(needle)),
            "{label}: expected {needle:?} in {fields:?}"
        );
    }

    // Good values via options and as a direct parameter both seed.
    for extra in [
        &[("options", "-c statement_timeout=5000")][..],
        &[("statement_timeout", "5000")][..],
    ] {
        let mut stream = TcpStream::connect(addr).await.expect("raw connect");
        stream
            .write_all(&startup_packet(extra))
            .await
            .expect("write startup");
        let msgs = read_until_ready(&mut stream).await;
        assert_eq!(error_code(&msgs), None, "good startup {extra:?}: {msgs:?}");
        let msgs = raw_simple(&mut stream, "SHOW statement_timeout").await;
        assert_eq!(
            data_rows(&msgs)[0][0],
            "5s",
            "startup-seeded SHOW for {extra:?}"
        );
    }
    handle.shutdown().await;
}
