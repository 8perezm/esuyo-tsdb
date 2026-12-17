//! Adversarial PostgreSQL wire-protocol tests.
//!
//! A real `esuyo-server` is started on a loopback port (port 0) and driven
//! with hand-built frontend messages. The point of this file is *not* to
//! check happy-path SQL semantics (see `pg_protocol.rs`) but to throw bad
//! and hostile clients at the server and prove the invariants:
//!
//! * nothing panics or aborts the process;
//! * no connection hangs forever (every read here is bounded by a timeout);
//! * a hostile session cannot poison another session or leak a transaction;
//! * malformed messages get a PostgreSQL-like SQLSTATE (or a clean close)
//!   rather than an unbounded allocation or a panic.
//!
//! Every test uses `AuthMode::Trust` unless it is specifically about
//! authentication, so raw sockets do not need a SCRAM/MD5 handshake.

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
// Setup helpers
// ---------------------------------------------------------------------------

fn base_config(addr: SocketAddr, auth: AuthMode, password: Option<&str>) -> PgConfig {
    PgConfig {
        result_memory_limit_bytes: 0,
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
    (handle.local_addr(), handle)
}

async fn start_with(engine: Arc<Engine>, cfg: PgConfig) -> (SocketAddr, ServerHandle) {
    let handle = start(engine, cfg).await.expect("server starts");
    (handle.local_addr(), handle)
}

fn engine_with_table() -> Arc<Engine> {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create t");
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
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

async fn connect_ok(addr: SocketAddr, user: &str, password: Option<&str>) -> Client {
    connect(addr, user, password)
        .await
        .unwrap_or_else(|e| panic!("connect user={user}: {e}"))
}

/// A brand-new healthy session must always work after hostile input.
async fn assert_alive(addr: SocketAddr) {
    let client = tokio::time::timeout(Duration::from_secs(10), connect_ok(addr, "esuyo", None))
        .await
        .expect("connect did not time out");
    let rows = tokio::time::timeout(Duration::from_secs(10), client.query("SELECT 1", &[]))
        .await
        .expect("query did not time out")
        .expect("server still serves after hostile input");
    assert_eq!(rows[0].get::<_, i32>(0), 1);
}

// ---------------------------------------------------------------------------
// Raw protocol helpers
// ---------------------------------------------------------------------------

fn cstr(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

/// A length-prefixed, tagged frontend frame. `len` is `payload.len() + 4`.
fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 5);
    out.push(kind);
    out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn startup_packet(protocol: i32, user: &str, database: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&protocol.to_be_bytes());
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

fn v3_startup() -> Vec<u8> {
    startup_packet(196_608, "esuyo", "esuyo")
}

/// Read one backend message, bounded by the caller's overall deadline.
/// Returns `None` on EOF, timeout, or an implausible length. The deadline
/// must cover the whole frame: a heavy query (e.g. a 10k-element IN list)
/// can need longer than an arbitrary short slice to produce its first
/// message on a loaded machine, and treating that as "no message" makes
/// `collect_msgs` stop before ReadyForQuery.
async fn read_msg(stream: &mut TcpStream, timeout: Duration) -> Option<(u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    match tokio::time::timeout(timeout, stream.read_exact(&mut header)).await {
        Ok(Ok(_)) => {}
        _ => return None,
    }
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    if !(4..=64 * 1024 * 1024).contains(&len) {
        return None;
    }
    let mut payload = vec![0u8; (len - 4) as usize];
    match tokio::time::timeout(timeout, stream.read_exact(&mut payload)).await {
        Ok(Ok(_)) => Some((header[0], payload)),
        _ => None,
    }
}

/// Collect backend messages until ReadyForQuery, EOF, or the overall
/// deadline. Bounded so a hostile frame can never hang the test.
async fn collect_msgs(stream: &mut TcpStream, secs: u64) -> Vec<(u8, Vec<u8>)> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        match read_msg(stream, remaining).await {
            Some(m) => {
                let ready = m.0 == b'Z';
                out.push(m);
                if ready {
                    break;
                }
            }
            None => break,
        }
    }
    out
}

async fn raw_connect(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("raw connect");
    stream
        .write_all(&v3_startup())
        .await
        .expect("write startup");
    let msgs = collect_msgs(&mut stream, 10).await;
    assert!(
        msgs.iter().any(|m| m.0 == b'Z'),
        "startup did not reach ReadyForQuery: {msgs:?}"
    );
    stream
}

async fn send_collect(stream: &mut TcpStream, bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
    stream.write_all(bytes).await.expect("write wire bytes");
    collect_msgs(stream, 10).await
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

fn error_codes(msgs: &[(u8, Vec<u8>)]) -> Vec<String> {
    msgs.iter()
        .filter(|(kind, _)| *kind == b'E')
        .map(|(_, payload)| {
            parse_fields(payload)
                .get(&b'C')
                .cloned()
                .unwrap_or_default()
        })
        .collect()
}

/// Any SQLSTATE we emit must be well-formed and from the expected set.
fn assert_error_codes(msgs: &[(u8, Vec<u8>)], allowed: &[&str]) {
    let codes = error_codes(msgs);
    assert!(!codes.is_empty(), "expected an ErrorResponse: {msgs:?}");
    for c in &codes {
        assert!(
            c.len() == 5 && c.bytes().all(|b| b.is_ascii_alphanumeric()),
            "malformed SQLSTATE {c:?} in {msgs:?}"
        );
        assert!(
            allowed.contains(&c.as_str()),
            "unexpected SQLSTATE {c:?}, allowed {allowed:?}; msgs={msgs:?}"
        );
    }
}

fn parse_msg(stmt: &str, sql: &str, param_oids: &[u32]) -> Vec<u8> {
    let mut payload = cstr(stmt);
    payload.extend_from_slice(&cstr(sql));
    payload.extend_from_slice(&(param_oids.len() as u16).to_be_bytes());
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
    payload.extend_from_slice(&(param_formats.len() as u16).to_be_bytes());
    for f in param_formats {
        payload.extend_from_slice(&f.to_be_bytes());
    }
    payload.extend_from_slice(&(params.len() as u16).to_be_bytes());
    for p in params {
        match p {
            None => payload.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                payload.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                payload.extend_from_slice(bytes);
            }
        }
    }
    payload.extend_from_slice(&(result_formats.len() as u16).to_be_bytes());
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

fn concat<T: AsRef<[u8]>>(msgs: &[T]) -> Vec<u8> {
    let mut out = Vec::new();
    for m in msgs {
        out.extend_from_slice(m.as_ref());
    }
    out
}

// ---------------------------------------------------------------------------
// Truncated / oversized / negative frames
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn truncated_messages_never_panic_or_poison_the_server() {
    let (addr, handle) = start_server(engine_with_table(), AuthMode::Trust, None).await;
    // Each sequence is a complete startup followed by a deliberately
    // truncated frontend frame. The server must keep serving afterwards.
    let truncated: Vec<Vec<u8>> = vec![
        vec![b'Q', 0, 0],                   // partial length header
        vec![b'Q', 0, 0, 0, 9, b'S', b'E'], // declares 5 body bytes, sends 2
        vec![b'P', 0, 0, 0, 32, b's', 0],   // Parse header, almost no body
        vec![b'B', 0, 0, 0, 16, 0, 0],      // Bind header, partial body
        vec![b'D', 0, 0],                   // Describe partial header
        vec![b'H'],                         // Flush with no length at all
        vec![b'X', 0, 0, 0, 5],             // Terminate missing its byte
    ];
    for (i, bytes) in truncated.into_iter().enumerate() {
        let mut stream = raw_connect(addr).await;
        stream
            .write_all(&bytes)
            .await
            .expect("write truncated frame");
        // The server may wait for the rest of a well-framed body: that is
        // normal framing, not a hang. Closing the socket must free it.
        let _ = tokio::time::timeout(Duration::from_secs(2), collect_msgs(&mut stream, 1)).await;
        drop(stream);
        assert_alive(addr).await;
        eprintln!("truncated case {i} survived");
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn oversized_negative_and_huge_lengths_get_sqlstate_54000() {
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("addr");
    let mut cfg = base_config(listen, AuthMode::Trust, None);
    cfg.max_message_bytes = 1024;
    let (addr, handle) = start_with(engine_with_table(), cfg).await;

    let bad_headers: &[(&str, Vec<u8>)] = &[
        ("oversized query", vec![b'Q', 0, 0, 0x07, 0xd0]), // 2000 > 1024
        ("negative length", vec![b'Q', 0xff, 0xff, 0xff, 0xff]), // -1
        ("zero length", vec![b'Q', 0, 0, 0, 0]),           // len < 4
        ("huge length", vec![b'Q', 0x7f, 0xff, 0xff, 0xff]), // i32::MAX
        ("oversized small msg", vec![b'S', 0, 0, 0x27, 0x11]), // 10001 > 10000
    ];
    for (name, header) in bad_headers {
        let mut stream = raw_connect(addr).await;
        let msgs = send_collect(&mut stream, header).await;
        // Oversize headers hit the transport limiter (54000); malformed
        // lengths (negative / zero / i32::MAX) are rejected by the codec
        // and surface as a protocol violation (08P01).
        assert_error_codes(&msgs, &["54000", "08P01"]);
        // The frame stream is desynchronized by a skipped oversize body,
        // so the server closes right after ReadyForQuery.
        drop(stream);
        eprintln!("bad header {name} rejected");
    }

    // An oversized *startup* packet is refused during negotiation (no
    // SQLSTATE is possible before startup), but must close promptly.
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let mut huge_startup = (20_000i32).to_be_bytes().to_vec();
    huge_startup.extend_from_slice(&196_608i32.to_be_bytes());
    huge_startup.extend(std::iter::repeat_n(0u8, 19_990));
    stream
        .write_all(&huge_startup)
        .await
        .expect("write startup");
    let closed = tokio::time::timeout(Duration::from_secs(3), collect_msgs(&mut stream, 2)).await;
    assert!(closed.is_ok(), "oversized startup hung the connection");
    drop(stream);

    assert_alive(addr).await;
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Encoding / parameter abuse
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn invalid_utf8_is_rejected_or_lossy_but_never_panics() {
    let (addr, handle) = start_server(engine_with_table(), AuthMode::Trust, None).await;

    // Invalid UTF-8 in the SQL text: pgwire decodes cstrings lossily, so
    // this becomes a SQL parse error (42601), not a panic.
    let mut stream = raw_connect(addr).await;
    let msgs = send_collect(&mut stream, &frame(b'Q', &[0xff, 0xfe, 0u8])).await;
    assert_error_codes(&msgs, &["42601", "08P01", "XX000"]);
    drop(stream);

    // Invalid UTF-8 in a text-format parameter: our decoder rejects it
    // with SQLSTATE 22023 (invalid parameter value).
    let mut stream = raw_connect(addr).await;
    let wire = concat(&[
        &parse_msg("s", "SELECT $1", &[25]), // TEXT
        &sync_msg(),
    ]);
    let _ = send_collect(&mut stream, &wire).await;
    let wire = concat(&[
        &bind_msg("p", "s", &[0], &[Some(vec![0xff, 0xfe])], &[]),
        &execute_msg("p", 0),
        &sync_msg(),
    ]);
    let msgs = send_collect(&mut stream, &wire).await;
    assert_error_codes(&msgs, &["22023", "22P02"]);
    drop(stream);

    assert_alive(addr).await;
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_binary_parameter_widths_for_every_type_oid() {
    let (addr, handle) = start_server(engine_with_table(), AuthMode::Trust, None).await;
    // Every fixed-width OID we accept, plus numeric (variable) and the
    // two timestamp OIDs. A 3-byte value is wrong for all of them.
    let oids: &[(&str, u32)] = &[
        ("bool", 16),
        ("int2", 21),
        ("int4", 23),
        ("int8", 20),
        ("float4", 700),
        ("float8", 701),
        ("date", 1082),
        ("timestamp", 1114),
        ("timestamptz", 1184),
        ("numeric", 1700),
    ];
    for (name, oid) in oids {
        let mut stream = raw_connect(addr).await;
        let wire = concat(&[&parse_msg("s", "SELECT $1", &[*oid]), &sync_msg()]);
        let _ = send_collect(&mut stream, &wire).await;
        let wire = concat(&[
            &bind_msg("p", "s", &[1], &[Some(vec![1, 2, 3])], &[]),
            &execute_msg("p", 0),
            &sync_msg(),
        ]);
        let msgs = send_collect(&mut stream, &wire).await;
        assert_error_codes(&msgs, &["22023", "22P02"]);
        drop(stream);
        eprintln!("wrong width for {name} ({oid}) rejected");
    }
    assert_alive(addr).await;
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_bind_and_parse_counts_are_bounded() {
    let (addr, handle) = start_server(engine_with_table(), AuthMode::Trust, None).await;

    // Parse declares 65535 parameter OIDs but supplies none. pgwire's
    // element-count guard must reject it without allocating 65535 OIDs.
    let mut stream = raw_connect(addr).await;
    let mut payload = cstr("s");
    payload.extend_from_slice(&cstr("SELECT 1"));
    payload.extend_from_slice(&65535u16.to_be_bytes());
    let msgs = send_collect(&mut stream, &frame(b'P', &payload)).await;
    // A decode error closes the connection; any emitted SQLSTATE must be
    // well-formed. Either way, no panic and no OOM.
    for c in error_codes(&msgs) {
        assert_eq!(c.len(), 5, "malformed SQLSTATE {c:?}");
    }
    drop(stream);

    // Bind declares 65535 parameters with no parameter bodies.
    let mut stream = raw_connect(addr).await;
    let mut payload = cstr("p");
    payload.extend_from_slice(&cstr("s"));
    payload.extend_from_slice(&0u16.to_be_bytes());
    payload.extend_from_slice(&65535u16.to_be_bytes());
    let msgs = send_collect(&mut stream, &frame(b'B', &payload)).await;
    for c in error_codes(&msgs) {
        assert_eq!(c.len(), 5, "malformed SQLSTATE {c:?}");
    }
    drop(stream);

    assert_alive(addr).await;
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Extended-protocol ordering / unknown objects
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn out_of_order_extended_messages_get_postgresql_sqlstates() {
    let (addr, handle) = start_server(engine_with_table(), AuthMode::Trust, None).await;

    // Execute a portal that was never bound.
    let mut s = raw_connect(addr).await;
    let msgs = send_collect(&mut s, &concat(&[&execute_msg("ghost", 0), &sync_msg()])).await;
    assert_error_codes(&msgs, &["26000", "34000", "08P01"]);
    drop(s);

    // Bind a statement that was never parsed.
    let mut s = raw_connect(addr).await;
    let msgs = send_collect(
        &mut s,
        &concat(&[&bind_msg("p", "ghost", &[], &[], &[]), &sync_msg()]),
    )
    .await;
    assert_error_codes(&msgs, &["26000", "08P01"]);
    drop(s);

    // Describe an unknown statement / portal.
    for target in *b"SP" {
        let mut s = raw_connect(addr).await;
        let msgs = send_collect(
            &mut s,
            &concat(&[&describe_msg(target, "ghost"), &sync_msg()]),
        )
        .await;
        for c in error_codes(&msgs) {
            assert!(matches!(c.as_str(), "26000" | "34000" | "08P01"), "{c:?}");
        }
        assert!(
            msgs.iter().any(|m| m.0 == b'Z'),
            "no ReadyForQuery: {msgs:?}"
        );
        drop(s);
    }

    // Sync with nothing before it is harmless.
    let mut s = raw_connect(addr).await;
    let msgs = send_collect(&mut s, &sync_msg()).await;
    assert!(
        msgs.iter().any(|m| m.0 == b'Z'),
        "no ReadyForQuery: {msgs:?}"
    );
    drop(s);

    // Parse alone then Sync → ParseComplete + ReadyForQuery.
    let mut s = raw_connect(addr).await;
    let msgs = send_collect(
        &mut s,
        &concat(&[&parse_msg("s", "SELECT 1", &[]), &sync_msg()]),
    )
    .await;
    assert!(
        msgs.iter().any(|m| m.0 == b'1'),
        "no ParseComplete: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| m.0 == b'Z'),
        "no ReadyForQuery: {msgs:?}"
    );
    drop(s);

    // Flush with no work followed by Sync.
    let mut s = raw_connect(addr).await;
    let msgs = send_collect(&mut s, &concat(&[&sync_msg(), &sync_msg()])).await;
    assert!(msgs.iter().filter(|m| m.0 == b'Z').count() >= 1, "{msgs:?}");
    drop(s);

    assert_alive(addr).await;
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Huge counts, deep SQL and long text
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn huge_parameter_and_row_counts_are_capped() {
    let (addr, handle) = start_server(engine_with_table(), AuthMode::Trust, None).await;

    // A placeholder number far past MAX_PLACEHOLDER_PARAMS must be
    // rejected with 54000 instead of allocating a huge parameter vector.
    let mut s = raw_connect(addr).await;
    let msgs = send_collect(
        &mut s,
        &concat(&[
            &parse_msg("big", "SELECT $999999999", &[]),
            &describe_msg(b'S', "big"), // triggers ParameterDescription
            &sync_msg(),
        ]),
    )
    .await;
    assert_error_codes(&msgs, &["54000", "42601"]);
    drop(s);

    // Extreme Execute max_rows values (including negative → cast to a
    // huge usize) must not panic or hang; this statement has one row.
    for max_rows in [i32::MAX, -1, i32::MIN] {
        let mut s = raw_connect(addr).await;
        let wire = concat(&[&parse_msg("s", "SELECT 1", &[]), &sync_msg()]);
        let _ = send_collect(&mut s, &wire).await;
        let wire = concat(&[
            &bind_msg("p", "s", &[], &[], &[]),
            &execute_msg("p", max_rows),
            &sync_msg(),
        ]);
        let msgs = send_collect(&mut s, &wire).await;
        assert!(
            msgs.iter().any(|m| m.0 == b'C'),
            "no CommandComplete for max_rows={max_rows}: {msgs:?}"
        );
        drop(s);
    }

    assert_alive(addr).await;
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn deeply_nested_sql_is_rejected_not_crashed() {
    let (addr, handle) = start_server(engine_with_table(), AuthMode::Trust, None).await;
    // The engine checks *textual* nesting depth iteratively before the
    // parser builds an AST (whose recursive drop could abort the
    // process). Both a moderate and an extreme depth must be rejected
    // cleanly: 42601 from the parser's own recursion limit, or 54001
    // (statement_too_complex) from the shape validator's depth bound.
    for depth in [1_000usize, 20_000] {
        let sql = format!("SELECT {}1{}", "(".repeat(depth), ")".repeat(depth));
        let mut stream = raw_connect(addr).await;
        let msgs = send_collect(&mut stream, &frame(b'Q', &cstr(&sql))).await;
        assert_error_codes(&msgs, &["42601", "54001"]);
        drop(stream);
        assert_alive(addr).await;
        eprintln!("nesting depth {depth} rejected");
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn very_long_in_lists_and_identifiers_are_bounded() {
    let (addr, handle) = start_server(engine_with_table(), AuthMode::Trust, None).await;

    // A very long identifier. It should produce a normal SQL error (or
    // at worst a clean 54000 size error), never a panic or OOM.
    let ident = "c".repeat(60_000);
    let sql = format!("SELECT {ident} FROM t");
    let mut stream = raw_connect(addr).await;
    let msgs = send_collect(&mut stream, &frame(b'Q', &cstr(&sql))).await;
    for c in error_codes(&msgs) {
        assert!(
            matches!(c.as_str(), "42601" | "42703" | "54000" | "XX000"),
            "{c:?}"
        );
    }
    assert!(
        msgs.iter().any(|m| m.0 == b'Z'),
        "no ReadyForQuery: {msgs:?}"
    );
    drop(stream);

    // A very long flat IN list. It is not deep, so it may be accepted;
    // either way it must finish within the timeout.
    let values = (0..10_000)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!("SELECT 1 WHERE 1 IN ({values})");
    let mut stream = raw_connect(addr).await;
    let msgs = tokio::time::timeout(
        Duration::from_secs(30),
        send_collect(&mut stream, &frame(b'Q', &cstr(&sql))),
    )
    .await
    .expect("long IN list hung the connection");
    assert!(
        msgs.iter().any(|m| m.0 == b'Z'),
        "no ReadyForQuery: {msgs:?}"
    );
    drop(stream);

    assert_alive(addr).await;
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Disconnects mid-message / mid-result / mid-COPY
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn disconnect_mid_message_and_mid_result_does_not_leak() {
    let engine = engine_with_table();
    // Seed enough rows that reading them all would take a while.
    let mut values = String::from("INSERT INTO t VALUES ");
    for i in 0..2_000 {
        if i > 0 {
            values.push(',');
        }
        values.push_str(&format!("('2026-12-11 10:00:00', 'S{i}', {i}.5, {i})"));
    }
    engine.execute(&values).expect("seed rows");
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;

    // Disconnect after an incomplete Query frame.
    let mut s = raw_connect(addr).await;
    let _ = s.write_all(&[b'Q', 0, 0, 0, 100, b'S', b'E']).await;
    drop(s);
    assert_alive(addr).await;

    // Disconnect mid-result: read a couple of DataRows, then drop.
    let mut s = raw_connect(addr).await;
    s.write_all(&frame(b'Q', &cstr("SELECT * FROM t")))
        .await
        .expect("write query");
    let mut rows_seen = 0usize;
    for _ in 0..40 {
        match read_msg(&mut s, Duration::from_secs(2)).await {
            Some((b'D', _)) => rows_seen += 1,
            Some((b'Z', _)) => break,
            Some(_) => {}
            None => break,
        }
    }
    drop(s);
    assert!(
        rows_seen >= 1,
        "expected at least one DataRow, saw {rows_seen}"
    );
    assert_alive(addr).await;

    // A fresh session can still open/close an explicit transaction.
    let client = connect_ok(addr, "esuyo", None).await;
    client.simple_query("BEGIN").await.expect("begin");
    client.simple_query("ROLLBACK").await.expect("rollback");
    drop(client);

    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn disconnect_mid_copy_does_not_leak_a_transaction() {
    let engine = engine_with_table();
    let (addr, handle) = start_server(engine.clone(), AuthMode::Trust, None).await;

    let mut s = raw_connect(addr).await;
    s.write_all(&frame(b'Q', &cstr("COPY t FROM STDIN")))
        .await
        .expect("write COPY");
    let msgs = collect_msgs(&mut s, 5).await;
    assert!(
        msgs.iter().any(|m| m.0 == b'G'),
        "expected CopyInResponse: {msgs:?}"
    );
    // Send a partial data row and disconnect before CopyDone/CopyFail.
    let _ = s
        .write_all(&frame(b'd', b"2026-12-11 10:00:00\tAAPL\t1.0\t10\n"))
        .await;
    drop(s);

    // The aborted COPY must not hold a transaction open: a fresh session
    // can write and read normally.
    let client = connect_ok(addr, "esuyo", None).await;
    client
        .simple_query("INSERT INTO t VALUES ('2026-12-11 12:00:00', 'OK', 1.0, 1)")
        .await
        .expect("insert after aborted COPY");
    let rows = client
        .query("SELECT count(*) FROM t", &[])
        .await
        .expect("count");
    assert_eq!(rows[0].get::<_, i64>(0), 1, "partial COPY row leaked");
    drop(client);

    assert_alive(addr).await;
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Resource exhaustion
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn thousands_of_prepared_statements_per_session() {
    let (addr, handle) = start_server(engine_with_table(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;
    for i in 0..1_200 {
        let sql = format!("SELECT {i} AS n");
        client.prepare(&sql).await.expect("prepare");
    }
    // The session is still healthy after accumulating many statements.
    let rows = client.query("SELECT 4242", &[]).await.expect("query");
    assert_eq!(rows[0].get::<_, i32>(0), 4242);
    drop(client);
    assert_alive(addr).await;
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn many_idle_connections_do_not_block_new_sessions() {
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("addr");
    let mut cfg = base_config(listen, AuthMode::Trust, None);
    cfg.max_connections = 128;
    let (addr, handle) = start_with(engine_with_table(), cfg).await;

    let mut idle = Vec::new();
    for _ in 0..80 {
        idle.push(raw_connect(addr).await);
    }
    // New sessions still work while the others sit idle.
    assert_alive(addr).await;
    drop(idle);
    assert_alive(addr).await;
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Startup / authentication garbage
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn startup_garbage_closes_promptly_and_server_survives() {
    let (addr, handle) = start_server(engine_with_table(), AuthMode::Trust, None).await;
    let garbage: Vec<Vec<u8>> = vec![
        vec![],                           // nothing at all
        b"not a startup packet".to_vec(), // junk
        vec![0xff, 0xff, 0xff, 0xff],     // negative length
        vec![0, 0, 0, 9, 0, 1, 2, 3, 4],  // len 9, protocol 0x00010203
        {
            // truncated key/value list
            let mut v = v3_startup();
            v.truncate(v.len() - 6);
            v
        },
        {
            // valid length, no terminating NUL
            let mut v = v3_startup();
            let last = v.len() - 1;
            v.remove(last);
            v
        },
    ];
    for (i, bytes) in garbage.into_iter().enumerate() {
        let mut s = TcpStream::connect(addr).await.expect("connect");
        if !bytes.is_empty() {
            let _ = s.write_all(&bytes).await;
        }
        // Whatever the server does, it must not hang past this deadline.
        let _ = tokio::time::timeout(Duration::from_secs(3), collect_msgs(&mut s, 2)).await;
        drop(s);
        assert_alive(addr).await;
        eprintln!("startup garbage case {i} survived");
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_auth_response_is_rejected_cleanly() {
    let (addr, handle) = start_server(engine_with_table(), AuthMode::Scram, Some("s3cret")).await;

    // A well-formed startup followed by a junk SASL response must be
    // rejected; the server stays alive for a legitimate SCRAM client.
    let mut s = TcpStream::connect(addr).await.expect("connect");
    s.write_all(&v3_startup()).await.expect("startup");
    let _ = collect_msgs(&mut s, 5).await; // AuthenticationSASL
    let mut sasl = cstr("BOGUS-MECHANISM");
    sasl.extend_from_slice(&4i32.to_be_bytes());
    sasl.extend_from_slice(b"junk");
    let _ = send_collect(&mut s, &frame(b'p', &sasl)).await;
    drop(s);

    let client = connect_ok(addr, "esuyo", Some("s3cret")).await;
    let rows = client.query("SELECT 7", &[]).await.expect("legit client");
    assert_eq!(rows[0].get::<_, i32>(0), 7);
    drop(client);

    assert!(
        connect(addr, "esuyo", Some("wrong")).await.is_err(),
        "wrong password must still be rejected"
    );
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn hostile_session_does_not_affect_other_sessions() {
    let (addr, handle) = start_server(engine_with_table(), AuthMode::Trust, None).await;
    let good = connect_ok(addr, "esuyo", None).await;

    // One session spews garbage while another works throughout.
    let addr_bad = addr;
    let bad = tokio::spawn(async move {
        for _ in 0..20 {
            let mut s = TcpStream::connect(addr_bad).await.expect("connect");
            let payload = [v3_startup(), vec![b'Q', 0, 0, 0x7f, 0xff, 0xff, 0xff]].concat();
            let _ = s.write_all(&payload).await;
            let _ = tokio::time::timeout(Duration::from_secs(2), collect_msgs(&mut s, 1)).await;
        }
    });

    for i in 0..20 {
        let sql = format!("SELECT {i} AS n");
        let rows = good
            .query(&sql, &[])
            .await
            .expect("healthy session unaffected");
        assert_eq!(rows[0].get::<_, i32>(0), i);
    }
    bad.await.expect("bad session task");
    drop(good);
    assert_alive(addr).await;
    handle.shutdown().await;
}
