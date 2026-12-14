//! Wire-level regression tests for the two streamed-path defects:
//!
//! 1. Streamed SELECT and streamed COPY TO must be counted in
//!    `esuyo_statements_total` (and the latency histogram / error
//!    counter) exactly like their materialised counterparts —
//!    including statements that fail with a cancel/timeout.
//! 2. `COPY ... TO STDOUT` on an empty table must answer `COPY 0`,
//!    not `COPY 1`, in every wire format.
//!
//! Everything below goes through a real PostgreSQL-protocol TCP
//! connection; the engine is never called directly for a statement
//! under test.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use esuyo_tsdb::ops::{engine_snapshot, render_prometheus};
use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{Engine, StatementKind};

struct RawConn {
    stream: TcpStream,
    buf: Vec<u8>,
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
        let mut frame = Vec::with_capacity(body.len() + 4);
        frame.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        frame.extend_from_slice(&body);
        stream.write_all(&frame).await.expect("startup");
        let mut conn = RawConn {
            stream,
            buf: Vec::new(),
        };
        loop {
            let (tag, _) = conn.read_msg().await;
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
            let mut tmp = [0u8; 8192];
            let n = self.stream.read(&mut tmp).await.expect("read");
            assert!(n > 0, "connection closed mid-message");
            self.buf.extend_from_slice(&tmp[..n]);
        }
    }

    /// Extended query protocol (Parse/Bind/Execute/Sync); returns each
    /// CopyData payload separately, all tags, and any error SQLSTATE.
    async fn extended_copy_query(
        &mut self,
        sql: &str,
    ) -> (Vec<Vec<u8>>, Vec<String>, Option<String>) {
        fn frame(tag: u8, payload: &[u8]) -> Vec<u8> {
            let mut out = vec![tag];
            out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
            out.extend_from_slice(payload);
            out
        }
        // Parse("", sql, 0 param types).
        let mut parse = vec![0u8];
        parse.extend_from_slice(sql.as_bytes());
        parse.push(0);
        parse.extend_from_slice(&0i16.to_be_bytes());
        // Bind("", "", 0 formats, 0 params, 0 result formats).
        let mut bind = vec![0u8, 0u8];
        bind.extend_from_slice(&0i16.to_be_bytes());
        bind.extend_from_slice(&0i16.to_be_bytes());
        bind.extend_from_slice(&0i16.to_be_bytes());
        // Execute("", 0 rows) then Sync.
        let execute = [0u8, 0, 0, 0, 0];
        let mut wire = frame(b'P', &parse);
        wire.extend(frame(b'B', &bind));
        wire.extend(frame(b'E', &execute));
        wire.extend(frame(b'S', &[]));
        self.stream.write_all(&wire).await.expect("extended query");
        let mut data = Vec::new();
        let mut tags = Vec::new();
        let mut error = None;
        loop {
            let (tag, body) = self.read_msg().await;
            match tag {
                b'd' => data.push(body),
                b'C' => tags.push(
                    String::from_utf8_lossy(&body)
                        .trim_end_matches('\0')
                        .to_string(),
                ),
                b'E' => {
                    for field in body.split(|&b| b == 0) {
                        if field.first() == Some(&b'C') && field.len() >= 2 {
                            error = Some(String::from_utf8_lossy(&field[1..]).into_owned());
                        }
                    }
                }
                b'Z' => break,
                _ => {}
            }
        }
        (data, tags, error)
    }

    /// Simple query; returns each CopyData payload *separately* (so
    /// framing chunks can be compared byte for byte), all
    /// CommandComplete tags, and any error SQLSTATE.
    async fn copy_query(&mut self, sql: &str) -> (Vec<Vec<u8>>, Vec<String>, Option<String>) {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        frame.extend_from_slice(&payload);
        self.stream.write_all(&frame).await.expect("query");
        let mut data = Vec::new();
        let mut tags = Vec::new();
        let mut error = None;
        loop {
            let (tag, body) = self.read_msg().await;
            match tag {
                b'd' => data.push(body),
                b'C' => tags.push(
                    String::from_utf8_lossy(&body)
                        .trim_end_matches('\0')
                        .to_string(),
                ),
                b'E' => {
                    for field in body.split(|&b| b == 0) {
                        if field.first() == Some(&b'C') && field.len() >= 2 {
                            error = Some(String::from_utf8_lossy(&field[1..]).into_owned());
                        }
                    }
                }
                b'Z' => break,
                _ => {}
            }
        }
        (data, tags, error)
    }

    /// Simple query; returns the CopyData/DataRow payload bytes, all
    /// CommandComplete tags, and any error SQLSTATE.
    async fn query(&mut self, sql: &str) -> (Vec<u8>, Vec<String>, Option<String>) {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        frame.extend_from_slice(&payload);
        self.stream.write_all(&frame).await.expect("query");
        let mut data = Vec::new();
        let mut tags = Vec::new();
        let mut error = None;
        loop {
            let (tag, body) = self.read_msg().await;
            match tag {
                b'd' | b'D' => data.extend_from_slice(&body),
                b'C' => tags.push(
                    String::from_utf8_lossy(&body)
                        .trim_end_matches('\0')
                        .to_string(),
                ),
                b'E' => {
                    for field in body.split(|&b| b == 0) {
                        if field.first() == Some(&b'C') && field.len() >= 2 {
                            error = Some(String::from_utf8_lossy(&field[1..]).into_owned());
                        }
                    }
                }
                b'Z' => break,
                _ => {}
            }
        }
        (data, tags, error)
    }
}

fn disk_engine_with_table(name: &str) -> (tempfile::TempDir, Arc<Engine>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute(&format!(
            "CREATE TABLE {name} (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)"
        ))
        .expect("create");
    (dir, engine)
}

async fn start_pg(engine: Arc<Engine>) -> (ServerHandle, SocketAddr) {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = start(engine, cfg).await.expect("start server");
    let addr = server.local_addr();
    (server, addr)
}

fn select_counts(engine: &Engine) -> (u64, u64) {
    engine
        .metrics_registry()
        .snapshot()
        .statement(StatementKind::Select)
}

#[tokio::test]
async fn streamed_select_and_copy_to_are_counted_and_empty_copy_tag_is_zero() {
    let (_dir, engine) = disk_engine_with_table("s");
    engine
        .execute(
            "INSERT INTO s VALUES \
             ('2026-12-11 10:00:00', 'A', 1.5), \
             ('2026-12-11 10:00:01', 'B', 2.5)",
        )
        .expect("seed");
    let (server, addr) = start_pg(Arc::clone(&engine)).await;
    let mut conn = RawConn::connect(addr).await;

    let before = select_counts(&engine);

    // A streamed SELECT: simple single-table projection over a disk
    // table. It never reaches Engine::execute*, but must be counted.
    let (data, tags, err) = conn.query("SELECT ts, sym, px FROM s").await;
    assert_eq!(err, None, "streamed SELECT errored");
    assert!(
        tags.iter().any(|t| t.starts_with("SELECT")),
        "tags: {tags:?}"
    );
    assert!(!data.is_empty(), "streamed SELECT returned no rows");
    assert_eq!(
        select_counts(&engine),
        (before.0 + 1, before.1),
        "streamed SELECT was not counted as one success"
    );

    // A streamed COPY TO (plain table COPY, projection + WHERE).
    let (_, tags, err) = conn.query("COPY s TO STDOUT").await;
    assert_eq!(err, None, "streamed COPY TO errored");
    assert_eq!(tags, vec!["COPY 2".to_string()], "tags: {tags:?}");
    assert_eq!(
        select_counts(&engine),
        (before.0 + 2, before.1),
        "streamed COPY TO was not counted like the engine-SELECT route"
    );

    // A non-streamable COPY TO is still counted by the engine (one
    // more SELECT), so both routes agree.
    let (_, tags, err) = conn
        .query("COPY (SELECT ts FROM s ORDER BY ts) TO STDOUT")
        .await;
    assert_eq!(err, None, "materialised COPY TO errored");
    assert_eq!(tags, vec!["COPY 2".to_string()], "tags: {tags:?}");
    assert_eq!(
        select_counts(&engine),
        (before.0 + 3, before.1),
        "materialised COPY TO count diverged from streamed"
    );

    // The rendered metric name is the one from OPERATIONS.md.
    let text = render_prometheus(&engine_snapshot(&engine));
    let expected = format!(
        "esuyo_statements_total{{kind=\"select\",result=\"success\"}} {}\n",
        before.0 + 3
    );
    assert!(text.contains(&expected), "missing {expected:?} in {text}");

    // Defect 2: empty COPY TO must answer COPY 0, including the
    // formats that used to emit a standalone header CopyData (which
    // pgwire counted as an extra row).
    let (_dir2, empty) = disk_engine_with_table("empty_t");
    let (empty_server, empty_addr) = start_pg(Arc::clone(&empty)).await;
    let mut empty_conn = RawConn::connect(empty_addr).await;
    for suffix in [
        "",
        " WITH (FORMAT csv, HEADER true)",
        " WITH (FORMAT binary)",
    ] {
        let sql = format!("COPY empty_t TO STDOUT{suffix}");
        let (_, tags, err) = empty_conn.query(&sql).await;
        assert_eq!(err, None, "{sql} errored");
        assert_eq!(tags, vec!["COPY 0".to_string()], "{sql}: {tags:?}");
    }
    empty_server.shutdown().await;
    server.shutdown().await;
}

#[tokio::test]
async fn cancelled_streamed_select_is_counted_as_an_error() {
    let (_dir, engine) = disk_engine_with_table("big");
    let vals = (0..40_000usize)
        .map(|i| {
            format!(
                "('2026-12-11 10:{:02}:{:02}', 'S', {}.0)",
                (i / 60) % 60,
                i % 60,
                i % 1000
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .execute(&format!("INSERT INTO big VALUES {vals}"))
        .expect("seed");

    // A 1ms deadline makes a long streamed scan time out with 57014.
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        auth: AuthMode::Trust,
        statement_timeout_ms: 1,
        ..Default::default()
    };
    let server = start(Arc::clone(&engine), cfg).await.expect("start server");
    let addr = server.local_addr();
    let mut conn = RawConn::connect(addr).await;

    let before = select_counts(&engine);
    let (_, _, err) = tokio::time::timeout(
        Duration::from_secs(30),
        conn.query("SELECT ts, sym, px FROM big"),
    )
    .await
    .expect("timed-out query never finished");
    // The deadline may fire before the streaming arm is entered (in
    // which case the engine path records the error) or mid-stream;
    // either way exactly one SELECT error must be counted.
    assert!(err.is_some(), "1ms statement unexpectedly succeeded");
    let after = select_counts(&engine);
    assert_eq!(
        after.1,
        before.1 + 1,
        "cancelled statement did not increment the SELECT error counter: {before:?} -> {after:?}"
    );
    assert_eq!(after.0, before.0, "cancelled statement counted as success");
    server.shutdown().await;
}

// Zero- and non-zero-row `COPY TO STDOUT` must put exactly PostgreSQL's
// framing bytes on the wire while reporting the right row count. The
// empty case used to either lose the header/trailer (bad for binary
// clients) or let pgwire count the header as a row (`COPY 1`).
#[tokio::test]
async fn copy_to_framing_bytes_and_tag_empty_and_nonempty() {
    const BIN_HEADER: &[u8] = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00";
    let (_dir, engine) = disk_engine_with_table("empty_t");
    engine
        .execute("CREATE TABLE full_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create full_t");
    engine
        .execute(
            "INSERT INTO full_t VALUES \
             ('2026-12-11 10:00:00', 'A', 1.5), \
             ('2026-12-11 10:00:01', 'B', 2.5), \
             ('2026-12-11 10:00:02', 'C', 3.5)",
        )
        .expect("seed full_t");
    let (server, addr) = start_pg(Arc::clone(&engine)).await;
    let mut conn = RawConn::connect(addr).await;

    // Empty table: the header must still be present, and the tag `COPY 0`.
    let (data, tags, err) = conn.copy_query("COPY empty_t TO STDOUT").await;
    assert_eq!(err, None);
    assert_eq!(tags, vec!["COPY 0"]);
    assert!(data.is_empty(), "plain text COPY of zero rows has no data");

    let (data, tags, err) = conn
        .copy_query("COPY empty_t TO STDOUT WITH (FORMAT csv, HEADER true)")
        .await;
    assert_eq!(err, None);
    assert_eq!(tags, vec!["COPY 0"]);
    assert_eq!(
        data,
        vec![b"ts,sym,px\n".to_vec()],
        "CSV HEADER line missing"
    );

    let (data, tags, err) = conn
        .copy_query("COPY empty_t TO STDOUT WITH (FORMAT binary)")
        .await;
    assert_eq!(err, None);
    assert_eq!(tags, vec!["COPY 0"]);
    assert_eq!(
        data,
        vec![BIN_HEADER.to_vec(), vec![0xFF, 0xFF]],
        "binary signature header / trailer missing"
    );

    // Non-zero table: header folded into the first data row, correct tag.
    let (data, tags, err) = conn.copy_query("COPY full_t TO STDOUT").await;
    assert_eq!(err, None);
    assert_eq!(tags, vec!["COPY 3"]);
    assert_eq!(data.len(), 3, "one CopyData per row");

    let (data, tags, err) = conn
        .copy_query("COPY full_t TO STDOUT WITH (FORMAT csv, HEADER true)")
        .await;
    assert_eq!(err, None);
    assert_eq!(tags, vec!["COPY 3"]);
    // The header is folded into the first row's CopyData so pgwire's
    // row counter does not count it as an extra row.
    assert_eq!(data.len(), 3, "one CopyData per row");
    assert!(
        data[0].starts_with(b"ts,sym,px\n"),
        "CSV HEADER line missing from first row chunk"
    );

    let (data, tags, err) = conn
        .copy_query("COPY full_t TO STDOUT WITH (FORMAT binary)")
        .await;
    assert_eq!(err, None);
    assert_eq!(tags, vec!["COPY 3"]);
    assert_eq!(data.len(), 4, "3 rows (header folded in) + trailer");
    assert!(data[0].starts_with(BIN_HEADER), "binary header missing");
    assert_eq!(data[3], vec![0xFF, 0xFF], "binary trailer missing");

    // The non-streamable (materialised) path must agree: an empty
    // COPY (SELECT ... ORDER BY ...) still sends binary framing and
    // reports `COPY 0`.
    let (data, tags, err) = conn
        .copy_query("COPY (SELECT ts FROM empty_t ORDER BY ts) TO STDOUT WITH (FORMAT binary)")
        .await;
    assert_eq!(err, None);
    assert_eq!(tags, vec!["COPY 0"]);
    assert_eq!(data, vec![BIN_HEADER.to_vec(), vec![0xFF, 0xFF]]);

    let (data, tags, err) = conn
        .copy_query(
            "COPY (SELECT ts FROM full_t ORDER BY ts) TO STDOUT WITH (FORMAT csv, HEADER true)",
        )
        .await;
    assert_eq!(err, None);
    assert_eq!(tags, vec!["COPY 3"]);
    assert!(
        data[0].starts_with(b"ts\n"),
        "materialised CSV header missing"
    );

    server.shutdown().await;
}

// The empty-COPY bypass writes CopyOutResponse/CopyData/CopyDone to the
// client sink itself and returns Response::Execution, so it must also
// work on pgwire's extended query protocol (Parse/Bind/Execute/Sync).
#[tokio::test]
async fn extended_protocol_empty_copy_sends_framing_and_copy_zero() {
    const BIN_HEADER: &[u8] = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00";
    let (_dir, engine) = disk_engine_with_table("t");
    let (server, addr) = start_pg(Arc::clone(&engine)).await;
    let mut conn = RawConn::connect(addr).await;

    for (sql, expected) in [
        ("COPY t TO STDOUT", vec![]),
        (
            "COPY t TO STDOUT WITH (FORMAT csv, HEADER true)",
            vec![b"ts,sym,px\n".to_vec()],
        ),
        (
            "COPY t TO STDOUT WITH (FORMAT binary)",
            vec![BIN_HEADER.to_vec(), vec![0xFF, 0xFF]],
        ),
    ] {
        let (data, tags, err) = conn.extended_copy_query(sql).await;
        assert_eq!(err, None, "{sql} errored");
        assert_eq!(tags, vec!["COPY 0"], "{sql}: {tags:?}");
        assert_eq!(data, expected, "{sql}: exact bytes differ");
    }
    server.shutdown().await;
}
