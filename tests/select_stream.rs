//! Wire tests for bounded-memory SELECT streaming.
//!
//! The streamed path (simple projection + WHERE + LIMIT/OFFSET over an
//! on-disk table) must emit exactly the same DataRow frames and command
//! tags as the original materialised path. Adding ORDER BY forces the
//! non-streamable fallback, giving a byte-for-byte reference over the
//! same socket. Both the simple and extended (portal / max_rows)
//! protocols are covered, plus the 53200 memory guard and backpressure.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Mutex as AsyncMutex;

use esuyo_tsdb::pg::{start, AuthMode, PgConfig};
use esuyo_tsdb::Engine;

// Stream producers are capped process-wide (`STREAM_MAX_PRODUCERS` in
// `src/pg/select_out.rs`). A test that deliberately stops reading holds a
// producer slot until its cancel/timeout fires. If several such tests run
// at once they exhaust the cap, so the SELECT under test takes the
// materialised fallback instead, finishes before its timeout, and never
// exercises the stalled-stream behaviour these tests exist to verify.
// Serialise only the tests that hold slots for a meaningful duration;
// the fast, fully-read tests may still run concurrently.
static STREAM_SLOTS: AsyncMutex<()> = AsyncMutex::const_new(());

fn cstr(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut f = vec![tag];
    f.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    f.extend_from_slice(body);
    f
}

fn parse_frame(name: &str, query: &str, oids: &[u32]) -> Vec<u8> {
    let mut p = cstr(name);
    p.extend_from_slice(&cstr(query));
    p.extend_from_slice(&(oids.len() as i16).to_be_bytes());
    for o in oids {
        p.extend_from_slice(&o.to_be_bytes());
    }
    frame(b'P', &p)
}

fn bind_frame(portal: &str, stmt: &str, param_texts: &[&str], result_formats: &[i16]) -> Vec<u8> {
    let mut p = cstr(portal);
    p.extend_from_slice(&cstr(stmt));
    p.extend_from_slice(&0i16.to_be_bytes()); // all text params
    p.extend_from_slice(&(param_texts.len() as i16).to_be_bytes());
    for t in param_texts {
        p.extend_from_slice(&(t.len() as i32).to_be_bytes());
        p.extend_from_slice(t.as_bytes());
    }
    p.extend_from_slice(&(result_formats.len() as i16).to_be_bytes());
    for f in result_formats {
        p.extend_from_slice(&f.to_be_bytes());
    }
    frame(b'B', &p)
}

fn execute_frame(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut p = cstr(portal);
    p.extend_from_slice(&max_rows.to_be_bytes());
    frame(b'E', &p)
}

struct RawConn {
    stream: TcpStream,
    buf: Vec<u8>,
    pid: i32,
    secret: i32,
}

impl RawConn {
    async fn connect(addr: SocketAddr) -> RawConn {
        let mut stream = TcpStream::connect(addr).await.expect("tcp");
        let mut body = 196_608i32.to_be_bytes().to_vec();
        for kv in ["user", "esuyo", "database", "esuyo"] {
            body.extend_from_slice(kv.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut f = Vec::new();
        f.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        f.extend_from_slice(&body);
        stream.write_all(&f).await.expect("startup");
        let mut conn = RawConn {
            stream,
            buf: Vec::new(),
            pid: 0,
            secret: 0,
        };
        loop {
            let (tag, payload) = conn.read_msg().await;
            if tag == b'K' {
                conn.pid = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                conn.secret = i32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
            }
            if tag == b'Z' {
                break;
            }
        }
        conn
    }

    async fn read_msg(&mut self) -> (u8, Vec<u8>) {
        loop {
            if self.buf.len() >= 5 {
                let len = i32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]);
                let total = 1 + len.max(4) as usize;
                if self.buf.len() >= total {
                    let tag = self.buf[0];
                    let payload = self.buf[5..total].to_vec();
                    self.buf.drain(..total);
                    return (tag, payload);
                }
            }
            let mut tmp = [0u8; 16384];
            let n = self.stream.read(&mut tmp).await.expect("read");
            assert!(n > 0, "connection closed mid-message");
            self.buf.extend_from_slice(&tmp[..n]);
        }
    }

    async fn send(&mut self, frames: &[Vec<u8>]) {
        let mut bytes = Vec::new();
        for f in frames {
            bytes.extend_from_slice(f);
        }
        self.stream.write_all(&bytes).await.expect("send");
    }

    /// Cap the client receive buffer well below the autotuned
    /// maximum (on a slow host). The stalled-stream tests stop reading and rely on
    /// the producer blocking in `send_chunk` once in-flight capacity
    /// (8-chunk channel + socket buffers) is exhausted. With the
    /// default autotuned receive buffer (up to 32 MB via
    /// `tcp_rmem` on some hosts) a 100k-row result fits entirely in
    /// buffers and the producer *completes* before the 200 ms
    /// statement timeout fires — observed on a bench host as a full
    /// successful SELECT where 57014 was expected. An explicit
    /// `SO_RCVBUF` also disables autotuning. Combined with the wide
    /// `seed_padded` rows, in-flight capacity (~channel 32768 rows +
    /// ~4 MB send buffer + ~1-2 MB receive buffer) is structurally
    /// far below the result size, so the producer must stall and
    /// poll the cancel token — on any machine speed. The cap is
    /// 1 MiB rather than the kernel minimum because a sub-MSS
    /// window makes the post-stall drain crawl under delayed ACKs
    /// (observed: 20 s drain timeout on a bench host at 4096).
    fn shrink_recv_buffer(&self) {
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            let size: libc::c_int = 1 << 20;
            let rc = unsafe {
                libc::setsockopt(
                    self.stream.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_RCVBUF,
                    (&size as *const libc::c_int).cast::<libc::c_void>(),
                    std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                )
            };
            assert_eq!(
                rc,
                0,
                "SO_RCVBUF shrink failed: {}",
                std::io::Error::last_os_error()
            );
        }
        #[cfg(not(unix))]
        {
            // No setsockopt here; the wide seed rows still keep the
            // result far larger than channel + default buffers.
        }
    }

    /// Read until ReadyForQuery, returning every message.
    async fn drain(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        loop {
            let m = self.read_msg().await;
            let done = m.0 == b'Z';
            out.push(m);
            if done {
                return out;
            }
        }
    }

    async fn roundtrip(&mut self, frames: &[Vec<u8>]) -> Vec<(u8, Vec<u8>)> {
        self.send(frames).await;
        self.drain().await
    }

    async fn simple_query(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> {
        self.roundtrip(&[frame(b'Q', &cstr(sql))]).await
    }
}

/// Read until the stream is provably running: RowDescription (`T`)
/// is sent only after the backend has read the Query message, armed
/// the statement's cancel/timeout token and created the stream, so
/// its receipt proves the token is registered. Returns the instant
/// `T` arrived (statement-start anchor). Tests below used fixed
/// sleeps from Query-send instead, which race statement start on a
/// loaded machine: a CancelRequest fired before the backend reads
/// the Query is dropped (no token registered, cycle not yet in
/// flight), and a 200ms statement timeout measured from send may
/// not have fired at all by drain time (observed on the server:
/// full SELECT 100000 success where 57014 was expected). Only `T`
/// is required, not a DataRow: under load the timeout may legitimately
/// fire before the first chunk, and that error must stay buffered
/// for the drain assertion.
async fn wait_stream_started(reader: &mut RawConn) -> Instant {
    assert_eq!(
        reader.read_msg().await.0,
        b'T',
        "RowDescription proves statement started"
    );
    Instant::now()
}

/// Wait until `dur` has elapsed since `anchor` (polling, so the
/// bound is a deadline on a condition — the server-side timeout
/// clock, which starts at arming, i.e. before `anchor` — never a
/// sleep measured from client-side Query send).
async fn wait_elapsed_since(anchor: Instant, dur: Duration) {
    loop {
        let remaining = dur.saturating_sub(anchor.elapsed());
        if remaining.is_zero() {
            return;
        }
        tokio::time::sleep(remaining.min(Duration::from_millis(10))).await;
    }
}

fn data_rows(msgs: &[(u8, Vec<u8>)]) -> Vec<&[u8]> {
    msgs.iter()
        .filter(|(t, _)| *t == b'D')
        .map(|(_, p)| p.as_slice())
        .collect()
}

fn command_tags(msgs: &[(u8, Vec<u8>)]) -> Vec<String> {
    msgs.iter()
        .filter(|(t, _)| *t == b'C')
        .map(|(_, p)| {
            String::from_utf8_lossy(p)
                .trim_end_matches('\0')
                .to_string()
        })
        .collect()
}

/// CancelRequest packet on a fresh connection (length, code 80877102,
/// pid, secret — no message-type byte), mirroring `tests/cancel.rs`.
async fn send_cancel_request(addr: SocketAddr, pid: i32, secret: i32) {
    let mut stream = TcpStream::connect(addr).await.expect("cancel connect");
    let mut pkt = Vec::with_capacity(16);
    pkt.extend_from_slice(&16i32.to_be_bytes());
    pkt.extend_from_slice(&80877102i32.to_be_bytes());
    pkt.extend_from_slice(&pid.to_be_bytes());
    pkt.extend_from_slice(&secret.to_be_bytes());
    stream.write_all(&pkt).await.expect("cancel write");
}

fn error_code(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
    for (tag, payload) in msgs {
        if *tag != b'E' {
            continue;
        }
        let mut i = 0usize;
        while i < payload.len() && payload[i] != 0 {
            let kind = payload[i];
            let end = payload[i + 1..]
                .iter()
                .position(|&b| b == 0)
                .map(|p| i + 1 + p)
                .unwrap_or(payload.len());
            if kind == b'C' {
                return Some(String::from_utf8_lossy(&payload[i + 1..end]).to_string());
            }
            i = end + 1;
        }
    }
    None
}

fn seed(engine: &Arc<Engine>, table: &str, rows: usize) {
    seed_padded(engine, table, rows, 0);
}

/// Like `seed`, but each row's `pad` is `pad_len` filler chars plus
/// the row index (the plain `pad-{i}` form when `pad_len == 0`).
/// The stalled-stream tests use wide rows (~175 wire bytes/row at
/// pad_len 128) so the result is structurally larger than every
/// in-flight buffer combined — see `shrink_recv_buffer`.
fn seed_padded(engine: &Arc<Engine>, table: &str, rows: usize, pad_len: usize) {
    let filler = "x".repeat(pad_len);
    engine
        .execute(&format!("CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, pad TEXT) CLUSTER BY (sym)"))
        .expect("create");
    for base in (0..rows).step_by(5000) {
        let end = (base + 5000).min(rows);
        let vals = (base..end)
            .map(|i| {
                let pad = if pad_len > 0 {
                    format!("{filler}-{i}")
                } else {
                    format!("pad-{i}")
                };
                format!(
                    "('2026-12-11 10:{:02}:{:02}', 'S{}', {}.0, {}, '{pad}')",
                    (i / 60) % 60,
                    i % 60,
                    i % 4,
                    i % 4,
                    i
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .execute(&format!("INSERT INTO {table} VALUES {vals}"))
            .expect("seed");
    }
    engine
        .execute(&format!("DELETE FROM {table} WHERE qty = 5"))
        .expect("delete");
    engine
        .execute(&format!("SEAL TABLE {table}"))
        .expect("seal");
    engine
        .execute(&format!(
            "INSERT INTO {table} VALUES ('2026-12-12 10:00:00', 'NEW', 9.0, 99999, 'new')"
        ))
        .expect("seed day 2");
}

#[tokio::test]
async fn streamed_select_matches_materialized_over_wire() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    seed(&engine, "s_stream", 10_000);
    let server = start(
        engine,
        PgConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            auth: AuthMode::Trust,
            ..Default::default()
        },
    )
    .await
    .expect("start server");
    let mut raw = RawConn::connect(server.local_addr()).await;

    // A derived-table wrapper makes the plan non-streamable and forces
    // the materialised path without adding an ORDER BY (which would
    // change the natural, unspecified row order of an unordered SELECT).
    for (stream_sql, reference_sql) in [
        (
            "SELECT ts, sym, px, qty, pad FROM s_stream WHERE qty >= 0",
            "SELECT * FROM (SELECT ts, sym, px, qty, pad FROM s_stream WHERE qty >= 0) x",
        ),
        (
            "SELECT qty FROM s_stream WHERE px >= 2.0 LIMIT 17 OFFSET 4090",
            "SELECT * FROM (SELECT qty FROM s_stream WHERE px >= 2.0 LIMIT 17 OFFSET 4090) x",
        ),
        (
            "SELECT qty FROM s_stream LIMIT 0",
            "SELECT * FROM (SELECT qty FROM s_stream LIMIT 0) x",
        ),
        (
            "SELECT qty FROM s_stream OFFSET 100000",
            "SELECT * FROM (SELECT qty FROM s_stream OFFSET 100000) x",
        ),
    ] {
        let streamed = raw.simple_query(stream_sql).await;
        let materialized = raw.simple_query(reference_sql).await;
        assert_eq!(
            data_rows(&streamed),
            data_rows(&materialized),
            "{stream_sql}"
        );
        assert_eq!(
            command_tags(&streamed),
            command_tags(&materialized),
            "{stream_sql}"
        );
        assert!(error_code(&streamed).is_none(), "{stream_sql}");
    }

    // Binary result format through the extended protocol, portalled.
    for (stream_sql, reference_sql) in [(
        "SELECT ts, sym, px, qty FROM s_stream WHERE qty >= 0",
        "SELECT * FROM (SELECT ts, sym, px, qty FROM s_stream WHERE qty >= 0) x",
    )] {
        let streamed = raw
            .roundtrip(&[
                parse_frame("s", stream_sql, &[]),
                bind_frame("", "s", &[], &[1, 1, 1, 1]),
                execute_frame("", 0),
                frame(b'S', &[]),
            ])
            .await;
        let materialized = raw
            .roundtrip(&[
                parse_frame("m", reference_sql, &[]),
                bind_frame("", "m", &[], &[1, 1, 1, 1]),
                execute_frame("", 0),
                frame(b'S', &[]),
            ])
            .await;
        assert_eq!(
            data_rows(&streamed),
            data_rows(&materialized),
            "{stream_sql}"
        );
        assert_eq!(command_tags(&streamed), command_tags(&materialized));
    }
    server.shutdown().await;
}

#[tokio::test]
async fn extended_portal_max_rows_matches_full_result() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    seed(&engine, "s_portal", 10_000);
    let server = start(
        engine,
        PgConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            auth: AuthMode::Trust,
            ..Default::default()
        },
    )
    .await
    .expect("start server");
    let mut raw = RawConn::connect(server.local_addr()).await;

    // Portals are transaction-owned and die at an autocommit
    // Sync on PostgreSQL (#622 rule, oracle-verified): the
    // batched portal fetches below run inside an explicit block.
    let _ = raw.simple_query("BEGIN").await;

    let full = raw
        .simple_query("SELECT qty, pad FROM s_portal WHERE qty >= 0")
        .await;
    let expected = data_rows(&full);

    // Bind a parameterised streamable SELECT to a named portal, then
    // drain it in small max_rows batches (with a LIMIT that spans a
    // chunk boundary). Each batch must suspend until exhausted.
    let _ = raw
        .roundtrip(&[
            parse_frame("ps", "SELECT qty, pad FROM s_portal WHERE qty >= $1", &[23]),
            frame(b'S', &[]),
        ])
        .await;
    let msgs = raw
        .roundtrip(&[
            bind_frame("pp", "ps", &["0"], &[]),
            execute_frame("pp", 3_000),
            frame(b'S', &[]),
        ])
        .await;
    assert!(error_code(&msgs).is_none(), "first batch: {msgs:?}");
    assert!(msgs.iter().any(|(t, _)| *t == b's'), "first batch suspends");
    let mut got: Vec<&[u8]> = data_rows(&msgs).into_iter().collect();
    assert_eq!(got.len(), 3_000);

    let msgs = raw
        .roundtrip(&[execute_frame("pp", 3_000), frame(b'S', &[])])
        .await;
    got.extend(data_rows(&msgs).into_iter());
    assert!(
        msgs.iter().any(|(t, _)| *t == b's'),
        "second batch suspends"
    );
    assert_eq!(got.len(), 6_000);

    let msgs = raw
        .roundtrip(&[execute_frame("pp", 0), frame(b'S', &[])])
        .await;
    got.extend(data_rows(&msgs).into_iter());
    assert!(
        !msgs.iter().any(|(t, _)| *t == b's'),
        "last batch completes"
    );
    assert_eq!(got, expected, "portal rows identical to full result");

    let _ = raw.simple_query("COMMIT").await;
    server.shutdown().await;
}

#[tokio::test]
async fn result_memory_limit_errors_with_53200_but_streams_still_work() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    seed(&engine, "s_mem", 2_000);
    let server = start(
        engine,
        PgConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            auth: AuthMode::Trust,
            ..Default::default()
        },
    )
    .await
    .expect("start server");
    let mut raw = RawConn::connect(server.local_addr()).await;

    // Default is 0 (off): the same materialised shape that would be
    // rejected below succeeds unchanged, so enabling the option is the
    // only way to turn on the 53200 guard.
    let msgs = raw
        .simple_query("SELECT ts, pad FROM s_mem ORDER BY qty")
        .await;
    assert!(error_code(&msgs).is_none(), "default guard off: {msgs:?}");
    assert_eq!(data_rows(&msgs).len(), 2_000);

    let msgs = raw
        .simple_query("SET esuyo_result_memory_limit = '1kb'")
        .await;
    assert!(error_code(&msgs).is_none(), "SET: {msgs:?}");
    let msgs = raw.simple_query("SHOW esuyo_result_memory_limit").await;
    assert!(error_code(&msgs).is_none(), "SHOW: {msgs:?}");
    assert!(!data_rows(&msgs).is_empty());

    // Materialised shape exceeds 1 KiB: clean 53200, no rows.
    let msgs = raw
        .simple_query("SELECT ts, pad FROM s_mem ORDER BY qty")
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("53200"), "{msgs:?}");
    assert!(data_rows(&msgs).is_empty());

    // The streamable shape ignores the materialisation budget and
    // still returns every row.
    let msgs = raw
        .simple_query("SELECT qty, pad FROM s_mem WHERE qty >= 0")
        .await;
    assert!(
        error_code(&msgs).is_none(),
        "streamed under small budget: {msgs:?}"
    );
    assert_eq!(data_rows(&msgs).len(), 2_000);

    server.shutdown().await;
}

#[tokio::test]
async fn stalled_select_reader_does_not_block_writer_or_change_snapshot() {
    let _slots = STREAM_SLOTS.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    seed(&engine, "s_stall", 40_000);
    let server = start(
        engine,
        PgConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            auth: AuthMode::Trust,
            ..Default::default()
        },
    )
    .await
    .expect("start server");
    let mut reader = RawConn::connect(server.local_addr()).await;
    reader
        .send(&[frame(
            b'Q',
            &cstr("SELECT ts, pad FROM s_stall WHERE qty >= 0"),
        )])
        .await;
    // The row description proves the statement holds its snapshot before
    // the insert below. Then stop reading: the bounded queue fills and
    // the producer waits.
    assert_eq!(reader.read_msg().await.0, b'T');

    let mut writer = RawConn::connect(server.local_addr()).await;
    let msgs = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        writer
            .simple_query("INSERT INTO s_stall VALUES ('2026-12-13 10:00:00', 'NEW', 1.0, 1, 'x')"),
    )
    .await
    .expect("writer must not be blocked by the stalled SELECT");
    assert!(error_code(&msgs).is_none(), "{msgs:?}");

    let msgs = tokio::time::timeout(std::time::Duration::from_secs(120), reader.drain())
        .await
        .expect("SELECT must finish after the reader resumes");
    assert_eq!(data_rows(&msgs).len(), 40_000);
    let joined = data_rows(&msgs).concat();
    assert!(
        !joined.windows(3).any(|w| w == b"NEW"),
        "new row leaked into the snapshot"
    );
    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// Review gates: the streaming arm must not bypass checks the ordinary
// execution path performs before/while a SELECT runs.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn streamed_select_respects_session_and_transaction_gates() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    seed(&engine, "s_gate", 4_000);
    let server = start(
        engine,
        PgConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            auth: AuthMode::Trust,
            ..Default::default()
        },
    )
    .await
    .expect("start server");
    let mut raw = RawConn::connect(server.local_addr()).await;

    // (1) Failed-transaction state is checked before the streaming arm
    // is ever attempted: an aborted transaction ignores every command
    // except COMMIT/ROLLBACK, including a streamable SELECT.
    let _ = raw.simple_query("BEGIN").await;
    let _ = raw
        .simple_query("SELECT * FROM table_that_does_not_exist")
        .await;
    let msgs = raw
        .simple_query("SELECT qty FROM s_gate WHERE qty >= 0")
        .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("25P02"), "{msgs:?}");
    let _ = raw.simple_query("ROLLBACK").await;

    // (2) Rows staged in the open transaction ARE readable by the
    // block's own session (read-your-own-writes,
    // the TRANSACTIONS design notes): the "streamed" arm falls back to
    // the materialised overlay path while rows are staged and
    // returns the staged row rather than silently omitting it.
    let _ = raw.simple_query("BEGIN").await;
    let ins = raw
        .simple_query(
            "INSERT INTO s_gate VALUES ('2026-12-14 10:00:00', 'TX', 7.0, 777, 'tx-marker-xyz')",
        )
        .await;
    assert!(error_code(&ins).is_none(), "{ins:?}");
    let streamed = raw
        .simple_query("SELECT qty, pad FROM s_gate WHERE pad = 'tx-marker-xyz'")
        .await;
    assert!(error_code(&streamed).is_none(), "{streamed:?}");
    let rows = data_rows(&streamed);
    assert_eq!(
        rows.len(),
        1,
        "staged row must be visible to its own session"
    );
    assert!(
        rows[0].windows(13).any(|w| w == b"tx-marker-xyz"),
        "staged row payload must carry the marker: {:?}",
        String::from_utf8_lossy(rows[0])
    );
    // ROLLBACK discards the staged row and the marker is then absent
    // in both arms.
    let _ = raw.simple_query("ROLLBACK").await;
    let streamed = raw
        .simple_query("SELECT qty, pad FROM s_gate WHERE pad = 'tx-marker-xyz'")
        .await;
    let materialized = raw
        .simple_query("SELECT * FROM (SELECT qty, pad FROM s_gate WHERE pad = 'tx-marker-xyz') x")
        .await;
    assert_eq!(data_rows(&streamed), data_rows(&materialized));
    assert_eq!(data_rows(&streamed).len(), 0, "rolled-back row visible");
    // And the row commits normally in autocommit for part (3).
    let ins = raw
        .simple_query(
            "INSERT INTO s_gate VALUES ('2026-12-14 10:00:00', 'TX', 7.0, 777, 'tx-marker-xyz')",
        )
        .await;
    assert!(error_code(&ins).is_none(), "{ins:?}");

    // (3) CommandComplete tag is byte-identical: SELECT with no row
    // count, for both arms (the stream never fabricates a count).
    let streamed = raw
        .simple_query("SELECT qty FROM s_gate WHERE qty >= 0")
        .await;
    let materialized = raw
        .simple_query("SELECT * FROM (SELECT qty FROM s_gate WHERE qty >= 0) x")
        .await;
    assert!(!command_tags(&streamed).is_empty());
    assert!(command_tags(&streamed)[0].starts_with("SELECT"));
    assert_eq!(command_tags(&streamed), command_tags(&materialized));

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stalled_stream_statement_timeout_frees_blocking_thread() {
    let _slots = STREAM_SLOTS.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    // Wide rows (~175 wire bytes each, ~26 MB total): with the
    // reader's receive buffer capped below, in-flight capacity
    // (32768-row channel + ~4 MB send buffer + ~1-2 MB receive
    // buffer ≈ 65k rows) is far below the result size, so the
    // producer must stall in `send_chunk` polling the token. The
    // stall is structural, not a race against the 200 ms timeout.
    seed_padded(&engine, "s_tmo", 150_000, 128);
    let server = start(
        engine,
        PgConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            auth: AuthMode::Trust,
            ..Default::default()
        },
    )
    .await
    .expect("start server");
    let addr = server.local_addr();

    let mut reader = RawConn::connect(addr).await;
    reader.shrink_recv_buffer();
    let set = reader.simple_query("SET statement_timeout = '200ms'").await;
    assert!(error_code(&set).is_none(), "{set:?}");
    reader
        .send(&[frame(
            b'Q',
            &cstr("SELECT ts, pad FROM s_tmo WHERE qty >= 0"),
        )])
        .await;
    // Wait until the statement is provably running (arming precedes
    // RowDescription), then deliberately stop reading: the 8-deep
    // bounded channel fills and the producer waits for the client.
    let started = wait_stream_started(&mut reader).await;
    // The 200ms statement_timeout clock started at arming (before
    // `started`); the producer polls the token every 2ms while
    // blocked on the full channel, and its exit is not observable
    // without reading (which would un-stall it). So the condition
    // waited on is elapsed-since-statement-start with a 10x margin
    // over the timeout, not a fixed sleep from Query send.
    wait_elapsed_since(started, Duration::from_secs(2)).await;

    // A fresh connection must be able to write while the timed-out
    // stream's producer has exited and released its blocking slot.
    let mut writer = RawConn::connect(addr).await;
    let started = Instant::now();
    let msgs = tokio::time::timeout(
        Duration::from_secs(10),
        writer.simple_query("INSERT INTO s_tmo VALUES ('2026-12-14 10:00:00', 'W', 1.0, 1, 'w')"),
    )
    .await
    .expect("writer blocked by a timed-out stalled stream");
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    assert!(started.elapsed() < Duration::from_secs(10));

    // A client that resumes after the timeout sees 57014, not a
    // truncated success with a SELECT tag.
    let msgs = tokio::time::timeout(Duration::from_secs(20), reader.drain())
        .await
        .expect("reader drain");
    assert_eq!(error_code(&msgs).as_deref(), Some("57014"), "{msgs:?}");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_request_aborts_stalled_stream() {
    let _slots = STREAM_SLOTS.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    // Same structural stall guarantee as the timeout test above:
    // wide rows + shrunk receive buffer mean the producer cannot
    // finish before the cancel lands, however fast the machine is.
    seed_padded(&engine, "s_cancel", 150_000, 128);
    let server = start(
        engine,
        PgConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            auth: AuthMode::Trust,
            ..Default::default()
        },
    )
    .await
    .expect("start server");
    let addr = server.local_addr();

    let mut reader = RawConn::connect(addr).await;
    reader.shrink_recv_buffer();
    let (pid, secret) = (reader.pid, reader.secret);
    reader
        .send(&[frame(
            b'Q',
            &cstr("SELECT ts, pad FROM s_cancel WHERE qty >= 0"),
        )])
        .await;
    // Cancel only once the statement is provably running (token
    // registered): a CancelRequest sent before the backend reads the
    // Query is dropped, which is exactly how this test failed under
    // load (drain returned a full successful SELECT 100000). Then
    // stop reading so the producer stalls on the full channel.
    let _started = wait_stream_started(&mut reader).await;
    send_cancel_request(addr, pid, secret).await;
    // Cancel delivery to the backend's watcher has no ack; give the
    // watcher a bounded interval anchored at the cancel send, then
    // let the writer insert and the drain (both deadline-bounded
    // conditions) gate the outcome.
    wait_elapsed_since(Instant::now(), Duration::from_secs(1)).await;

    let mut writer = RawConn::connect(addr).await;
    let msgs = tokio::time::timeout(
        Duration::from_secs(10),
        writer
            .simple_query("INSERT INTO s_cancel VALUES ('2026-12-14 10:00:00', 'W', 1.0, 1, 'w')"),
    )
    .await
    .expect("writer blocked by a cancelled stalled stream");
    assert!(error_code(&msgs).is_none(), "{msgs:?}");

    let msgs = tokio::time::timeout(Duration::from_secs(20), reader.drain())
        .await
        .expect("reader drain");
    assert_eq!(error_code(&msgs).as_deref(), Some("57014"), "{msgs:?}");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn many_stalled_streams_do_not_stall_writers() {
    let _slots = STREAM_SLOTS.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    // Wide-ish rows (~175 wire bytes each, ~26 MB total) plus a
    // shrunk receive buffer per reader: producers stall
    // structurally (~55k rows of in-flight capacity) instead of
    // racing their 300 ms timeouts against buffer space.
    seed_padded(&engine, "s_pool", 150_000, 128);
    let server = start(
        engine,
        PgConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            auth: AuthMode::Trust,
            ..Default::default()
        },
    )
    .await
    .expect("start server");
    let addr = server.local_addr();

    // Far more stalled readers than the producer cap (8). Each arms a
    // short timeout so the test can collect all of them.
    let mut readers = Vec::new();
    for _ in 0..24 {
        let mut r = RawConn::connect(addr).await;
        r.shrink_recv_buffer();
        let set = r.simple_query("SET statement_timeout = '300ms'").await;
        assert!(error_code(&set).is_none(), "{set:?}");
        r.send(&[frame(
            b'Q',
            &cstr("SELECT ts, pad FROM s_pool WHERE qty >= 0"),
        )])
        .await;
        // Prove each statement started (token armed) before the
        // anchored wait below; a fixed sleep from Query send races
        // statement start on a loaded machine.
        assert_eq!(r.read_msg().await.0, b'T', "statement started");
        readers.push(r);
    }
    // 300ms statement_timeout arms before each RowDescription; wait
    // 10x that from the last start anchor (deadline condition).
    wait_elapsed_since(Instant::now(), Duration::from_secs(3)).await;

    // A query arriving while every producer slot is held by a stalled
    // reader is still answered.
    let mut other = RawConn::connect(addr).await;
    let msgs = tokio::time::timeout(
        Duration::from_secs(5),
        other.simple_query("SELECT ts FROM s_pool LIMIT 10"),
    )
    .await
    .expect("query blocked behind stalled readers");
    assert!(error_code(&msgs).is_none(), "{msgs:?}");

    // Writes must keep flowing even though many producers are waiting.
    let mut writer = RawConn::connect(addr).await;
    let msgs = tokio::time::timeout(
        Duration::from_secs(15),
        writer.simple_query("INSERT INTO s_pool VALUES ('2026-12-14 10:00:00', 'W', 1.0, 1, 'w')"),
    )
    .await
    .expect("writes stalled by many stalled streams");
    assert!(error_code(&msgs).is_none(), "{msgs:?}");

    let mut timed_out = 0;
    for mut r in readers {
        let msgs = tokio::time::timeout(Duration::from_secs(20), r.drain())
            .await
            .expect("reader drain");
        // Readers holding a slot time out; the rest were answered by
        // the materialised path and must be complete.
        match error_code(&msgs).as_deref() {
            Some("57014") => timed_out += 1,
            None => assert!(msgs.iter().any(|(tag, _)| *tag == b'C'), "truncated result"),
            other => panic!("unexpected error {other:?}"),
        }
    }
    assert!(timed_out >= 1, "no reader was streamed and timed out");
    server.shutdown().await;
}
