//! Phase 7b: PostgreSQL COPY wire-protocol integration tests
//! (COPY FROM text/CSV/binary via tokio-postgres `copy_in`, chunk
//! commit semantics on mid-stream errors, and COPY TO STDOUT read
//! back over a raw socket so payload bytes and CommandComplete tags
//! can be asserted exactly).

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;

use futures::SinkExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::{Client, Config, NoTls};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::Engine;

async fn start_server(copy_chunk_rows: usize) -> (SocketAddr, ServerHandle, Arc<Engine>) {
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create trades");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        copy_chunk_rows,
        ..Default::default()
    };
    let server = start(engine.clone(), cfg).await.expect("start");
    let addr = server.local_addr();
    (addr, server, engine)
}

async fn connect(addr: SocketAddr) -> Client {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

fn row_text(row: &tokio_postgres::SimpleQueryRow, col: usize) -> Option<String> {
    row.get(col).map(|s| s.to_string())
}

async fn simple_rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let msgs = client.simple_query(sql).await.expect("simple query");
    let mut out = Vec::new();
    for m in &msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
            out.push((0..r.len()).map(|c| row_text(r, c)).collect());
        }
    }
    out
}

async fn count(client: &Client, table: &str) -> i64 {
    let rows = simple_rows(client, &format!("SELECT COUNT(*) FROM {table}")).await;
    rows[0][0]
        .as_deref()
        .expect("count col")
        .parse::<i64>()
        .expect("count int")
}

async fn copy_in_payload(
    client: &Client,
    sql: &str,
    payload: &[u8],
    chunk: usize,
) -> Result<u64, tokio_postgres::Error> {
    let stmt = client.prepare(sql).await?;
    let sink = client.copy_in(&stmt).await?;
    tokio::pin!(sink);
    for c in payload.chunks(chunk.max(1)) {
        sink.as_mut().send(bytes::Bytes::copy_from_slice(c)).await?;
    }
    sink.as_mut().finish().await
}

fn binary_payload(rows: &[(i64, &str, f64, i64)]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    buf.extend_from_slice(&0i32.to_be_bytes());
    buf.extend_from_slice(&0i32.to_be_bytes());
    for (us, sym, px, qty) in rows {
        buf.extend_from_slice(&4i16.to_be_bytes());
        buf.extend_from_slice(&8i32.to_be_bytes());
        buf.extend_from_slice(&us.to_be_bytes());
        buf.extend_from_slice(&(sym.len() as i32).to_be_bytes());
        buf.extend_from_slice(sym.as_bytes());
        buf.extend_from_slice(&8i32.to_be_bytes());
        buf.extend_from_slice(&px.to_be_bytes());
        buf.extend_from_slice(&8i32.to_be_bytes());
        buf.extend_from_slice(&qty.to_be_bytes());
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    buf
}

#[tokio::test]
async fn copy_text_byte_at_a_time() {
    let (addr, server, _engine) = start_server(100_000).await;
    let client = connect(addr).await;
    let payload: &[u8] = b"2026-12-11 10:00:00\tAAPL\t1.5\t3\n2026-12-11 10:00:01\tMSFT\t\\N\t4\n";
    let n = copy_in_payload(&client, "COPY trades FROM STDIN", payload, 1)
        .await
        .expect("copy text");
    assert_eq!(n, 2);
    assert_eq!(count(&client, "trades").await, 2);
    let rows = simple_rows(&client, "SELECT sym, px, qty FROM trades ORDER BY ts").await;
    assert_eq!(
        rows,
        vec![
            vec![Some("AAPL".into()), Some("1.5".into()), Some("3".into())],
            vec![Some("MSFT".into()), None, Some("4".into())],
        ]
    );
    server.shutdown().await;
}

#[tokio::test]
async fn copy_csv_header_quoted_and_crlf() {
    let (addr, server, _engine) = start_server(100_000).await;
    let client = connect(addr).await;
    let payload: &[u8] =
        b"ts,sym,px,qty\r\n2026-12-11 10:00:00,\"A,B\",1.5,3\r\n2026-12-11 10:00:01,MSFT,,4\r\n";
    let n = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT csv, HEADER true)",
        payload,
        3,
    )
    .await
    .expect("copy csv");
    assert_eq!(n, 2);
    assert_eq!(count(&client, "trades").await, 2);
    server.shutdown().await;
}

#[tokio::test]
async fn copy_binary_from() {
    let (addr, server, _engine) = start_server(100_000).await;
    let client = connect(addr).await;
    let payload = binary_payload(&[
        (850_298_400_000_000, "AAPL", 1.5, 3),
        (850_298_401_000_000, "MSFT", 2.5, 4),
    ]);
    let n = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT binary)",
        &payload,
        7,
    )
    .await
    .expect("copy binary");
    assert_eq!(n, 2);
    assert_eq!(count(&client, "trades").await, 2);
    server.shutdown().await;
}

#[tokio::test]
async fn copy_mid_error_discards_all_rows() {
    // Atomic COPY: chunk_rows = 2 lands rows invisibly in chunks,
    // but row 5 is bad, so the whole load is discarded — zero rows
    // become visible (design §3; formerly chunk-commit kept 4).
    let (addr, server, _engine) = start_server(2).await;
    let client = connect(addr).await;
    let mut payload = String::new();
    for i in 0..4 {
        payload.push_str(&format!("2026-12-11 10:00:0{i}\tAAPL\t1.5\t{i}\n"));
    }
    payload.push_str("2026-12-11 10:00:09\tAAPL\t1.5\tnot-a-number\n");
    payload.push_str("2026-12-11 10:00:10\tAAPL\t1.5\t5\n");
    let err = copy_in_payload(&client, "COPY trades FROM STDIN", payload.as_bytes(), 1000)
        .await
        .expect_err("bad row must fail the COPY");
    let msg = err
        .as_db_error()
        .map(|e| e.message().to_string())
        .unwrap_or_else(|| err.to_string());
    assert!(msg.contains("not-a-number"), "{msg}");
    assert_eq!(count(&client, "trades").await, 0);
    // The aborted COPY's staging was discarded: a follow-up COPY
    // on the same partition succeeds and lands exactly its rows.
    let n = copy_in_payload(
        &client,
        "COPY trades FROM STDIN",
        b"2026-12-11 10:00:20\tAAPL\t1.5\t7\n",
        1000,
    )
    .await
    .expect("follow-up copy");
    assert_eq!(n, 1);
    assert_eq!(count(&client, "trades").await, 1);
    server.shutdown().await;
}

#[tokio::test]
async fn copy_unknown_table_and_bad_spec_error() {
    let (addr, server, _engine) = start_server(100_000).await;
    // NOTE: tokio-postgres' copy_in start-error path does not drain
    // the trailing ReadyForQuery, which desyncs ITS client state;
    // reconnect after each failed start (the wire sequence
    // BindComplete/ErrorResponse/ReadyForQuery matches PostgreSQL).
    let client = connect(addr).await;
    let err = copy_in_payload(&client, "COPY missing FROM STDIN", b"x\n", 1000)
        .await
        .expect_err("unknown table");
    let msg = err
        .as_db_error()
        .map(|e| e.message().to_string())
        .unwrap_or_else(|| err.to_string());
    assert!(
        msg.contains("missing") || msg.contains("not found"),
        "{msg}"
    );
    drop(client);

    let client = connect(addr).await;
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT xml)",
        b"x\n",
        1000,
    )
    .await
    .expect_err("bad format");
    assert!(!err.to_string().is_empty());
    drop(client);

    // Server still usable on a fresh connection.
    let client = connect(addr).await;
    assert_eq!(count(&client, "trades").await, 0);
    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// COPY TO STDOUT over a raw socket (simple query protocol).
// ---------------------------------------------------------------------------

struct RawConn {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl RawConn {
    async fn connect(addr: SocketAddr) -> RawConn {
        let mut stream = TcpStream::connect(addr).await.expect("tcp");
        let mut body: Vec<u8> = Vec::new();
        body.extend_from_slice(&196_608i32.to_be_bytes());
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
        // Drain until ReadyForQuery.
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
                // Length field counts itself + payload, excluding tag.
                let len = i32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]);
                let total = 1 + (len.max(4) as usize);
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

    async fn send_frontend(&mut self, tag: u8, payload: &[u8]) {
        let mut frame = vec![tag];
        frame.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        frame.extend_from_slice(payload);
        self.stream.write_all(&frame).await.expect("write frame");
    }

    /// Drive one COPY FROM over the raw socket: send the COPY query,
    /// feed each chunk as CopyData, finish with CopyDone, and return
    /// the backend messages seen afterwards as (tag, payload).
    async fn copy_in_chunks(&mut self, sql: &str, chunks: &[Vec<u8>]) -> Vec<(u8, Vec<u8>)> {
        let mut q = sql.as_bytes().to_vec();
        q.push(0);
        self.send_frontend(b'Q', &q).await;
        let (tag, _) = self.read_msg().await;
        assert_eq!(tag, b'G', "expected CopyInResponse");
        for c in chunks {
            self.send_frontend(b'd', c).await;
        }
        self.send_frontend(b'c', &[]).await;
        let mut out = Vec::new();
        loop {
            let (tag, payload) = self.read_msg().await;
            let done = tag == b'Z';
            out.push((tag, payload));
            if done {
                break;
            }
        }
        out
    }

    async fn simple_query(&mut self, sql: &str) -> (Vec<u8>, Vec<String>) {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        frame.extend_from_slice(&payload);
        self.stream.write_all(&frame).await.expect("query");
        let mut data: Vec<u8> = Vec::new();
        let mut tags: Vec<String> = Vec::new();
        loop {
            let (tag, body) = self.read_msg().await;
            match tag {
                b'd' => data.extend_from_slice(&body),
                b'C' => tags.push(
                    String::from_utf8_lossy(&body)
                        .trim_end_matches('\0')
                        .to_string(),
                ),
                b'E' => panic!("error response: {:?}", String::from_utf8_lossy(&body)),
                b'Z' => break,
                _ => {}
            }
        }
        (data, tags)
    }
}

fn error_fields(payload: &[u8]) -> Vec<(u8, String)> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < payload.len() && payload[i] != 0 {
        let field = payload[i];
        i += 1;
        let start = i;
        while i < payload.len() && payload[i] != 0 {
            i += 1;
        }
        out.push((
            field,
            String::from_utf8_lossy(&payload[start..i]).into_owned(),
        ));
        i += 1;
    }
    out
}

/// Bug #15 (Phase 7d): a second binary stream sent after the `-1`
/// trailer within one COPY must fail with SQLSTATE 22P04 over the
/// wire — never a silent success with the first chunk only.
#[tokio::test]
async fn copy_binary_data_after_trailer_errors_over_raw_socket() {
    let (addr, server, _engine) = start_server(100_000).await;
    let mut raw = RawConn::connect(addr).await;

    let first = binary_payload(&[(850_298_400_000_000, "AAPL", 1.5, 3)]);
    let second = binary_payload(&[(850_298_401_000_000, "MSFT", 2.5, 4)]);
    let msgs = raw
        .copy_in_chunks(
            "COPY trades FROM STDIN WITH (FORMAT binary)",
            &[first, second],
        )
        .await;
    let tags: Vec<u8> = msgs.iter().map(|(t, _)| *t).collect();
    assert!(!tags.contains(&b'C'), "no success tag expected: {tags:?}");
    let err = msgs
        .iter()
        .find(|(t, _)| *t == b'E')
        .expect("error response");
    let fields = error_fields(&err.1);
    let code = fields
        .iter()
        .find(|(f, _)| *f == b'C')
        .map(|(_, v)| v.as_str());
    assert_eq!(code, Some("22P04"), "{fields:?}");
    let message = fields
        .iter()
        .find(|(f, _)| *f == b'M')
        .map(|(_, v)| v.as_str());
    assert!(
        message.is_some_and(|m| m.contains("after EOF")),
        "{fields:?}"
    );
    // Atomic COPY: the protocol error discards the whole load —
    // not even the pre-trailer row lands. Connection stays usable.
    let client = connect(addr).await;
    assert_eq!(count(&client, "trades").await, 0);

    // Missing trailer at CopyDone is accepted (PostgreSQL behaviour):
    // strip the `0xFFFF` trailer from a one-row stream.
    let mut no_trailer = binary_payload(&[(850_298_402_000_000, "GOOG", 1.5, 3)]);
    no_trailer.truncate(no_trailer.len() - 2);
    let msgs = raw
        .copy_in_chunks("COPY trades FROM STDIN WITH (FORMAT binary)", &[no_trailer])
        .await;
    let tags: Vec<u8> = msgs.iter().map(|(t, _)| *t).collect();
    assert!(
        tags.contains(&b'C'),
        "missing-trailer COPY should succeed: {tags:?} {msgs:?}"
    );
    assert_eq!(count(&client, "trades").await, 1);

    server.shutdown().await;
}

#[tokio::test]
async fn copy_to_stdout_formats_over_raw_socket() {
    let (addr, server, engine) = start_server(100_000).await;
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 1.5, 3), \
             ('2026-12-11 10:00:01', 'M,B', 2.5, 4)",
        )
        .expect("seed");

    let mut raw = RawConn::connect(addr).await;

    // Text format (tab delimited, \N nulls).
    let (data, tags) = raw.simple_query("COPY trades TO STDOUT").await;
    let text = String::from_utf8(data).expect("utf8");
    // Timestamp text rendering carries microseconds (Value::to_text).
    assert!(
        text.starts_with("2026-12-11 10:00:00\tAAPL\t1.5\t3\n"),
        "{text:?}"
    );
    assert!(text.contains("M,B"), "{text:?}");
    assert_eq!(tags, vec!["COPY 2".to_string()]);

    // CSV with header.
    let (data, tags) = raw
        .simple_query("COPY trades TO STDOUT WITH (FORMAT csv, HEADER true)")
        .await;
    let csv = String::from_utf8(data).expect("utf8");
    assert!(csv.starts_with("ts,sym,px,qty\n"), "{csv:?}");
    assert!(csv.contains("\"M,B\""), "{csv:?}");
    assert_eq!(tags, vec!["COPY 2".to_string()]);

    // Binary: header + 2 rows + trailer, tag counts rows.
    let (data, tags) = raw
        .simple_query("COPY trades TO STDOUT WITH (FORMAT binary)")
        .await;
    assert!(data.starts_with(b"PGCOPY\n\xff\r\n\0"), "{data:?}");
    assert!(data.ends_with(&[0xff, 0xff]), "{data:?}");
    assert_eq!(tags, vec!["COPY 2".to_string()]);

    server.shutdown().await;
}

/// Issue #214: a quoted CSV field carrying an embedded CRLF / CR / LF
/// loads byte-identically, SELECTs back identical, and COPYs TO back
/// out with text-format escaping (`\r`/`\n` two-char escapes) and CSV
/// quoting. On the pre-v5 dictionary every row here failed `22023`.
#[tokio::test]
async fn copy_csv_quoted_multiline_round_trips() {
    let (addr, server, _engine) = start_server(100_000).await;
    let client = connect(addr).await;
    let payload: &[u8] = b"2026-12-11 10:00:00,\"line1\r\nline2\",1.5,3\n\
        2026-12-11 10:00:01,\"a\rb\",2.5,4\n\
        2026-12-11 10:00:02,\"x\ny\",3.5,5\n";
    let n = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT csv)",
        payload,
        7,
    )
    .await
    .expect("CSV COPY with quoted embedded newlines must load");
    assert_eq!(n, 3);

    let rows = simple_rows(&client, "SELECT sym FROM trades ORDER BY ts").await;
    let got: Vec<Option<&str>> = rows.iter().map(|r| r[0].as_deref()).collect();
    assert_eq!(
        got,
        vec![Some("line1\r\nline2"), Some("a\rb"), Some("x\ny")],
        "multi-line values must round-trip byte-identically"
    );

    let mut raw = RawConn::connect(addr).await;
    let (data, tags) = raw.simple_query("COPY trades TO STDOUT").await;
    let text = String::from_utf8(data).expect("utf8");
    assert!(
        text.contains("line1\\r\\nline2") && text.contains("a\\rb") && text.contains("x\\ny"),
        "text COPY TO must escape CR/LF: {text:?}"
    );
    assert_eq!(tags, vec!["COPY 3".to_string()]);

    let (data, tags) = raw
        .simple_query("COPY trades TO STDOUT WITH (FORMAT csv)")
        .await;
    let csv = String::from_utf8(data).expect("utf8");
    assert!(
        csv.contains("\"line1\r\nline2\"") && csv.contains("\"a\rb\"") && csv.contains("\"x\ny\""),
        "CSV COPY TO must quote embedded CR/LF verbatim: {csv:?}"
    );
    assert_eq!(tags, vec!["COPY 3".to_string()]);

    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// Regression tests for the adversarial-review COPY findings (5, 7, 9-12).
// ---------------------------------------------------------------------------

fn binary_header() -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    buf.extend_from_slice(&0i32.to_be_bytes());
    buf.extend_from_slice(&0i32.to_be_bytes());
    buf
}

fn err_message(err: &tokio_postgres::Error) -> String {
    err.as_db_error()
        .map(|e| e.message().to_string())
        .unwrap_or_else(|| err.to_string())
}

#[tokio::test]
async fn copy_csv_header_match_mismatch_errors() {
    let (addr, server, _engine) = start_server(100_000).await;
    let client = connect(addr).await;
    let payload: &[u8] = b"wrong,headers,here,nope\n2026-12-11 10:00:00,AAPL,1.5,3\n";
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT csv, HEADER match)",
        payload,
        5,
    )
    .await
    .expect_err("HEADER match with mismatched names must error");
    let msg = err_message(&err);
    assert!(
        msg.contains("header") && msg.contains("wrong"),
        "expected a header mismatch error naming the field, got: {msg}"
    );
    assert_eq!(count(&client, "trades").await, 0);
    server.shutdown().await;
}

#[tokio::test]
async fn copy_csv_header_match_on_headerless_data_errors() {
    // NOTE: the original review repro asserted count == 2 here. That
    // assertion is wrong: PostgreSQL COPY is atomic, so a failed COPY
    // inserts nothing; and under esuyo's documented chunk-commit
    // semantics the header check fails before any row is parsed, so
    // no chunk is ever committed either. Correct expectation: error
    // and zero rows (not 2, and not 1 with the first row dropped).
    let (addr, server, _engine) = start_server(100_000).await;
    let client = connect(addr).await;
    let payload: &[u8] = b"2026-12-11 10:00:00,AAPL,1.5,3\n2026-12-11 10:00:01,MSFT,2.5,4\n";
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT csv, HEADER match)",
        payload,
        7,
    )
    .await
    .expect_err("HEADER match on headerless data must error");
    assert!(err_message(&err).contains("header"), "{err:?}");
    assert_eq!(count(&client, "trades").await, 0);
    server.shutdown().await;
}

#[tokio::test]
async fn copy_header_match_correct_header_ok() {
    let (addr, server, engine) = start_server(100_000).await;
    let client = connect(addr).await;
    // Exact match, in order.
    let n = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT csv, HEADER match)",
        b"ts,sym,px,qty\n2026-12-11 10:00:00,AAPL,1.5,3\n",
        3,
    )
    .await
    .expect("matching header must be accepted");
    assert_eq!(n, 1);
    // Quoted header names are compared by value.
    let n = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT csv, HEADER match)",
        b"\"ts\",\"sym\",\"px\",\"qty\"\n2026-12-11 10:00:01,MSFT,2.5,4\n",
        4,
    )
    .await
    .expect("quoted matching header must be accepted");
    assert_eq!(n, 1);
    // Text format with a column list: the expected names are the
    // listed columns in list order (PG's attnumlist).
    engine
        .execute("CREATE TABLE t2 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create t2");
    let n = copy_in_payload(
        &client,
        "COPY t2 (qty, ts, sym, px) FROM STDIN WITH (HEADER match)",
        b"qty\tts\tsym\tpx\n3\t2026-12-11 10:00:02\tGOOG\t3.5\n",
        5,
    )
    .await
    .expect("column-list header match must be accepted");
    assert_eq!(n, 1);
    assert_eq!(count(&client, "trades").await, 2);
    assert_eq!(count(&client, "t2").await, 1);
    server.shutdown().await;
}

#[tokio::test]
async fn copy_header_match_wrong_field_count_and_text_mismatch_error() {
    let (addr, server, _engine) = start_server(100_000).await;
    let client = connect(addr).await;
    // CSV: too few header fields.
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT csv, HEADER match)",
        b"ts,sym\n2026-12-11 10:00:00,AAPL,1.5,3\n",
        6,
    )
    .await
    .expect_err("short header must error");
    assert!(err_message(&err).contains("header"), "{err:?}");
    assert_eq!(count(&client, "trades").await, 0);
    // Text format: wrong names.
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (HEADER match)",
        b"nope\tnope\tnope\tnope\n2026-12-11 10:00:00\tAAPL\t1.5\t3\n",
        6,
    )
    .await
    .expect_err("text HEADER match mismatch must error");
    assert!(err_message(&err).contains("header"), "{err:?}");
    assert_eq!(count(&client, "trades").await, 0);
    // Empty stream under HEADER match: the header line is missing.
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT csv, HEADER match)",
        b"",
        4,
    )
    .await
    .expect_err("missing header line must error");
    assert!(err_message(&err).contains("header"), "{err:?}");
    assert_eq!(count(&client, "trades").await, 0);
    server.shutdown().await;
}

#[tokio::test]
async fn copy_binary_empty_stream_errors() {
    // PostgreSQL's ReceiveCopyBinaryHeader reads the 11-byte
    // signature unconditionally, so a zero-byte stream is a
    // signature error, not a successful zero-row COPY.
    let (addr, server, _engine) = start_server(100_000).await;
    let client = connect(addr).await;
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT binary)",
        b"",
        4,
    )
    .await
    .expect_err("empty binary COPY (no header) must error");
    assert!(
        err_message(&err).contains("signature"),
        "expected signature error, got: {err:?}"
    );
    assert_eq!(count(&client, "trades").await, 0);
    server.shutdown().await;
}

#[tokio::test]
async fn copy_binary_bool_byte_2_errors() {
    let (addr, server, engine) = start_server(100_000).await;
    engine
        .execute("CREATE TABLE flags (ts TIMESTAMP, flag BOOLEAN, qty LONG)")
        .expect("create flags");
    let client = connect(addr).await;
    let us: i64 = 850_298_400_000_000;
    let mut p = binary_header();
    p.extend_from_slice(&3i16.to_be_bytes());
    p.extend_from_slice(&8i32.to_be_bytes());
    p.extend_from_slice(&us.to_be_bytes());
    p.extend_from_slice(&1i32.to_be_bytes());
    p.push(2); // invalid bool byte: PostgreSQL requires 0 or 1
    p.extend_from_slice(&8i32.to_be_bytes());
    p.extend_from_slice(&7i64.to_be_bytes());
    p.extend_from_slice(&(-1i16).to_be_bytes());
    let err = copy_in_payload(&client, "COPY flags FROM STDIN WITH (FORMAT binary)", &p, 3)
        .await
        .expect_err("binary bool byte 2 must error");
    assert!(err_message(&err).contains("boolean"), "{err:?}");
    assert_eq!(count(&client, "flags").await, 0);
    server.shutdown().await;
}

#[tokio::test]
async fn copy_csv_multibyte_delimiter_rejected() {
    // PostgreSQL: DELIMITER "must be a single one-byte character".
    // (The review repro's assertion demanded the copy succeed; the
    // task decision, matching PG, is a clear spec-time rejection.)
    let (addr, server, _engine) = start_server(100_000).await;
    let client = connect(addr).await;
    let payload = "2026-12-11 10:00:00éAAPLé1.5é3\n";
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT csv, DELIMITER 'é')",
        payload.as_bytes(),
        3,
    )
    .await
    .expect_err("multibyte CSV delimiter must be rejected");
    let msg = err_message(&err);
    assert!(
        msg.contains("single byte"),
        "expected a clear single-byte delimiter error, got: {msg}"
    );
    // Spec-error-at-start desyncs tokio-postgres (see
    // copy_unknown_table_and_bad_spec_error); reconnect to count.
    drop(client);
    let client = connect(addr).await;
    assert_eq!(count(&client, "trades").await, 0);
    server.shutdown().await;
}

#[tokio::test]
async fn copy_embedded_nul_errors() {
    let (addr, server, _engine) = start_server(100_000).await;
    let client = connect(addr).await;
    // Text format: raw NUL byte in a symbol field.
    let mut payload: Vec<u8> = Vec::new();
    payload.extend_from_slice(b"2026-12-11 10:00:00\tA");
    payload.push(0);
    payload.extend_from_slice(b"B\t1.5\t3\n");
    let err = copy_in_payload(&client, "COPY trades FROM STDIN", &payload, 4)
        .await
        .expect_err("embedded NUL in symbol must error");
    assert!(err_message(&err).contains("NUL"), "{err:?}");
    assert_eq!(count(&client, "trades").await, 0);
    // Text format: NUL produced by a \x00 escape.
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN",
        b"2026-12-11 10:00:00\tA\\x00B\t1.5\t3\n",
        4,
    )
    .await
    .expect_err("escaped NUL in symbol must error");
    assert!(err_message(&err).contains("NUL"), "{err:?}");
    assert_eq!(count(&client, "trades").await, 0);
    // CSV format: raw NUL in a field.
    let mut payload: Vec<u8> = Vec::new();
    payload.extend_from_slice(b"2026-12-11 10:00:00,A");
    payload.push(0);
    payload.extend_from_slice(b"B,1.5,3\n");
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT csv)",
        &payload,
        4,
    )
    .await
    .expect_err("embedded NUL in CSV field must error");
    assert!(err_message(&err).contains("NUL"), "{err:?}");
    assert_eq!(count(&client, "trades").await, 0);
    server.shutdown().await;
}

#[tokio::test]
async fn copy_ts_out_of_range_errors_all_formats() {
    let (addr, server, _engine) = start_server(100_000).await;
    let client = connect(addr).await;
    // Text: year 9999 saturates in i64 ns and must error.
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN",
        b"9999-01-01 00:00:00\tAAPL\t1.5\t3\n",
        1000,
    )
    .await
    .expect_err("text COPY year-9999 timestamp must error");
    assert!(err_message(&err).contains("range"), "{err:?}");
    assert_eq!(count(&client, "trades").await, 0);
    // CSV: year 1677 is before the i64-ns range (and must not become
    // a silent NULL timestamp).
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT csv)",
        b"1677-01-01 00:00:00,AAPL,1.5,3\n",
        5,
    )
    .await
    .expect_err("CSV COPY year-1677 timestamp must error");
    assert!(err_message(&err).contains("range"), "{err:?}");
    assert_eq!(count(&client, "trades").await, 0);
    // Binary: a PG-epoch microsecond count whose nanosecond
    // conversion overflows i64.
    let payload = binary_payload(&[(300_000_000_000_000_000, "AAPL", 1.5, 3)]);
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN WITH (FORMAT binary)",
        &payload,
        7,
    )
    .await
    .expect_err("binary COPY out-of-range timestamp must error");
    assert!(err_message(&err).contains("range"), "{err:?}");
    assert_eq!(count(&client, "trades").await, 0);
    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// Atomic COPY gaps (A3; owner decision: INSERT priority): an open
// COPY must not stall INSERTs — same table+date included — and a
// vanished client must abort its transaction (gap 2). These need
// a disk engine (segment files are disk state).
// ---------------------------------------------------------------------------

async fn start_disk_server(
    root: &std::path::Path,
    copy_chunk_rows: usize,
) -> (SocketAddr, ServerHandle, Arc<Engine>) {
    let engine = Arc::new(Engine::open(root).expect("open disk engine"));
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create trades");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        copy_chunk_rows,
        ..Default::default()
    };
    let server = start(engine.clone(), cfg).await.expect("start");
    let addr = server.local_addr();
    (addr, server, engine)
}

async fn wait_for_no_seg_files(root: &std::path::Path) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        if seg_file_count(root) == 0 {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "segment files never disappeared (saw {})",
            seg_file_count(root)
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

/// Spawn an INSERT on a thread (engine.execute is the same path the
/// pgwire layer runs) and report success over a channel.
fn spawn_insert(engine: Arc<Engine>, sql: &'static str) -> std::sync::mpsc::Receiver<bool> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(engine.execute(sql).is_ok());
    });
    rx
}

#[tokio::test]
async fn copy_open_does_not_block_inserts() {
    // Owner decision (INSERT priority): while a COPY is streaming
    // (Segment files only, live files untouched), INSERTs on other
    // partitions AND on the very same partition proceed
    // immediately; reads see none of the COPY rows until commit.
    // The same-partition INSERT lands first; the COPY's segment
    // allocates its start after it at commit. Regression guard:
    // under the superseded in-place-token design the
    // same-partition INSERT blocked until CopyDone and this test's
    // pre-commit receive timed out.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (addr, server, engine) = start_disk_server(&root, 2).await;
    let client = connect(addr).await;
    let mut raw = RawConn::connect(addr).await;
    raw.send_frontend(b'Q', b"COPY trades FROM STDIN\0").await;
    let (tag, _) = raw.read_msg().await;
    assert_eq!(tag, b'G', "expected CopyInResponse");
    raw.send_frontend(
        b'd',
        b"2026-12-11 10:00:00\tAAPL\t1.5\t3\n2026-12-11 10:00:01\tMSFT\t2.5\t4\n",
    )
    .await;
    // chunk_rows=2: the flush landed invisibly in segment files.
    wait_for_seg_files(&root, 4).await;
    assert_eq!(
        count(&client, "trades").await,
        0,
        "COPY rows invisible while open"
    );

    let rx_other = spawn_insert(
        engine.clone(),
        "INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'GOOG', 1.0, 1)",
    );
    assert!(
        rx_other
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("other-partition INSERT must not wait for the COPY"),
        "other-partition INSERT failed"
    );

    // The crucial case: same table+date as the open COPY, and the
    // COPY has NOT committed yet when the INSERT completes.
    let rx_same = spawn_insert(
        engine.clone(),
        "INSERT INTO trades VALUES ('2026-12-11 10:00:02', 'IBM', 1.0, 1)",
    );
    assert!(
        rx_same
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("same-partition INSERT must not wait for the open COPY"),
        "same-partition INSERT failed"
    );
    assert_eq!(
        count(&client, "trades").await,
        2,
        "both INSERTs visible while COPY still open; COPY rows still invisible"
    );

    // Commit the COPY; its rows publish after the INSERT's.
    raw.send_frontend(b'c', &[]).await;
    let mut saw_done_tag = false;
    loop {
        let (tag, _) = raw.read_msg().await;
        if tag == b'C' {
            saw_done_tag = true;
        }
        if tag == b'Z' {
            break;
        }
    }
    assert!(saw_done_tag, "COPY must succeed at CopyDone");
    assert_eq!(
        count(&client, "trades").await,
        4,
        "COPY rows publish after the interleaved INSERT rows"
    );
    server.shutdown().await;
}

#[tokio::test]
async fn copy_disconnect_without_done_discards_rows() {
    // Gap 2: the client vanishes mid-COPY (socket drop, no
    // CopyDone/CopyFail). The server must abort the transaction:
    // segment staging discarded so the next writer to the
    // partition is not stuck behind a ghost.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (addr, server, engine) = start_disk_server(&root, 2).await;
    let client = connect(addr).await;
    let mut raw = RawConn::connect(addr).await;
    raw.send_frontend(b'Q', b"COPY trades FROM STDIN\0").await;
    let (tag, _) = raw.read_msg().await;
    assert_eq!(tag, b'G', "expected CopyInResponse");
    raw.send_frontend(
        b'd',
        b"2026-12-11 10:00:00\tAAPL\t1.5\t3\n2026-12-11 10:00:01\tMSFT\t2.5\t4\n",
    )
    .await;
    wait_for_seg_files(&root, 4).await;
    drop(raw); // abrupt disconnect: no CopyDone, no CopyFail

    wait_for_no_seg_files(&root).await;
    assert_eq!(
        count(&client, "trades").await,
        0,
        "vanished COPY left no rows"
    );
    let rx = spawn_insert(
        engine.clone(),
        "INSERT INTO trades VALUES ('2026-12-11 10:00:05', 'IBM', 1.0, 1)",
    );
    assert!(
        rx.recv_timeout(std::time::Duration::from_secs(15))
            .expect("INSERT must not stall behind the vanished COPY"),
        "follow-up INSERT failed"
    );
    assert_eq!(count(&client, "trades").await, 1);
    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// Crossing COPYs: both stream Segment files on both dates and
// commit concurrently — commits serialise briefly, both succeed.
// ---------------------------------------------------------------------------

fn seg_file_count(root: &std::path::Path) -> usize {
    let mut total = 0usize;
    let Ok(dates) = std::fs::read_dir(root) else {
        return 0;
    };
    for date_dir in dates.flatten() {
        let Ok(entries) = std::fs::read_dir(date_dir.path().join("trades")) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.starts_with(".seg-") && !name.ends_with("--start") {
                total += 1;
            }
        }
    }
    total
}

async fn wait_for_seg_files(root: &std::path::Path, want: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        if seg_file_count(root) >= want {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "segment files never reached {want} (saw {})",
            seg_file_count(root)
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

async fn finish_raw_copy(raw: &mut RawConn) -> Vec<(u8, Vec<u8>)> {
    raw.send_frontend(b'c', &[]).await;
    let mut out = Vec::new();
    loop {
        let (tag, payload) = raw.read_msg().await;
        let done = tag == b'Z';
        out.push((tag, payload));
        if done {
            break;
        }
    }
    out
}

fn copy_outcome(msgs: &[(u8, Vec<u8>)]) -> &'static str {
    let mut ok = false;
    for (tag, payload) in msgs {
        if *tag == b'E'
            && error_fields(payload)
                .iter()
                .any(|(f, v)| *f == b'S' && v == "40P01")
        {
            return "deadlock";
        }
        if *tag == b'C' {
            ok = true;
        }
    }
    if ok {
        "ok"
    } else {
        "other"
    }
}

/// Two concurrent COPYs streaming Segment files on the same two
/// dates (crossing): neither holds anything the other needs while
/// streaming, commits serialise on the standalone commit lock,
/// and BOTH succeed with all 8 rows landed — no deadlock, no
/// 40P01 victim. (Supersedes the in-place-token crossing test,
/// which hung here pre-fix.)
#[tokio::test]
async fn copy_crossing_segment_commits_both_succeed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (addr, server, _engine) = start_disk_server(&root, 2).await;
    let client = connect(addr).await;

    let mut raw_a = RawConn::connect(addr).await;
    raw_a.send_frontend(b'Q', b"COPY trades FROM STDIN\0").await;
    let (tag, _) = raw_a.read_msg().await;
    assert_eq!(tag, b'G', "expected CopyInResponse");
    raw_a
        .send_frontend(
            b'd',
            b"2026-12-11 10:00:00\tAAPL\t1.5\t3\n2026-12-11 10:00:01\tMSFT\t2.5\t4\n",
        )
        .await;
    wait_for_seg_files(&root, 4).await;

    let mut raw_b = RawConn::connect(addr).await;
    raw_b.send_frontend(b'Q', b"COPY trades FROM STDIN\0").await;
    let (tag, _) = raw_b.read_msg().await;
    assert_eq!(tag, b'G', "expected CopyInResponse");
    raw_b
        .send_frontend(
            b'd',
            b"2026-12-12 10:00:00\tGOOG\t1.0\t1\n2026-12-12 10:00:01\tIBM\t1.0\t1\n",
        )
        .await;
    wait_for_seg_files(&root, 8).await;

    // Cross: A lands Segment on B's date, B lands Segment on A's.
    raw_a
        .send_frontend(
            b'd',
            b"2026-12-12 10:00:02\tGOOG\t1.0\t2\n2026-12-12 10:00:03\tIBM\t1.0\t2\n",
        )
        .await;
    raw_b
        .send_frontend(
            b'd',
            b"2026-12-11 10:00:02\tAAPL\t1.5\t5\n2026-12-11 10:00:03\tMSFT\t2.5\t6\n",
        )
        .await;
    // 4 columns x 2 partitions x 2 transactions landed.
    wait_for_seg_files(&root, 16).await;

    let fa = tokio::spawn(async move {
        let mut raw = raw_a;
        finish_raw_copy(&mut raw).await
    });
    let fb = tokio::spawn(async move {
        let mut raw = raw_b;
        finish_raw_copy(&mut raw).await
    });
    let joined = tokio::time::timeout(std::time::Duration::from_secs(30), async move {
        (
            fa.await.expect("copy A task"),
            fb.await.expect("copy B task"),
        )
    })
    .await;
    let (msgs_a, msgs_b) = match joined {
        Ok(pair) => pair,
        Err(_) => panic!("crossing COPYs hung at commit"),
    };
    let oa = copy_outcome(&msgs_a);
    let ob = copy_outcome(&msgs_b);
    let total = count(&client, "trades").await;
    assert_eq!(
        (oa, ob, total),
        ("ok", "ok", 8),
        "both crossing COPYs must succeed with every row landed"
    );
    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// N2: smallint / integer / real through COPY (design §12, §15)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn copy_narrow_types_text_csv_and_overflow_rejects() {
    let (addr, server, engine) = start_server(100_000).await;
    engine
        .execute("CREATE TABLE nums (ts TIMESTAMP, s SMALLINT, i INTEGER, r REAL)")
        .expect("create nums");
    let client = connect(addr).await;

    // Text COPY: range extremes + \N nulls.
    let payload: &[u8] =
        b"2026-12-11 10:00:00\t32767\t2147483647\t0.1\n2026-12-11 10:00:01\t\\N\t\\N\t\\N\n";
    let n = copy_in_payload(&client, "COPY nums FROM STDIN", payload, 3)
        .await
        .expect("copy text");
    assert_eq!(n, 2);
    let rows = simple_rows(&client, "SELECT s, i, r FROM nums ORDER BY ts").await;
    assert_eq!(
        rows,
        vec![
            vec![
                Some("32767".to_string()),
                Some("2147483647".to_string()),
                Some("0.1".to_string())
            ],
            vec![None, None, None],
        ]
    );

    // Out-of-range text is a 22003 and commits nothing new.
    let err = copy_in_payload(
        &client,
        "COPY nums FROM STDIN",
        b"2026-12-11 10:02:00\t40000\t1\t1.5\n",
        1000,
    )
    .await
    .expect_err("smallint overflow in COPY text");
    assert!(
        err_message(&err).contains("smallint out of range"),
        "{err:?}"
    );
    assert_eq!(
        err.as_db_error().map(|e| e.code().code()),
        Some("22003"),
        "{err:?}"
    );
    assert_eq!(count(&client, "nums").await, 2);

    // CSV round-trip, then the integer sentinel minimum is rejected.
    let n = copy_in_payload(
        &client,
        "COPY nums FROM STDIN WITH (FORMAT csv)",
        b"2026-12-11 10:03:00,-5,-6,-1.25\n",
        4,
    )
    .await
    .expect("copy csv");
    assert_eq!(n, 1);
    let err = copy_in_payload(
        &client,
        "COPY nums FROM STDIN WITH (FORMAT csv)",
        b"2026-12-11 10:04:00,1,-2147483648,1.5\n",
        1000,
    )
    .await
    .expect_err("integer minimum in COPY csv");
    assert!(
        err_message(&err).contains("integer out of range"),
        "{err:?}"
    );
    assert_eq!(count(&client, "nums").await, 3);

    server.shutdown().await;
}

#[tokio::test]
async fn copy_narrow_types_binary_widths_and_stdout() {
    let (addr, server, engine) = start_server(100_000).await;
    engine
        .execute("CREATE TABLE nums (ts TIMESTAMP, s SMALLINT, i INTEGER, r REAL)")
        .expect("create nums");
    let client = connect(addr).await;

    fn field(buf: &mut Vec<u8>, bytes: &[u8]) {
        buf.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
        buf.extend_from_slice(bytes);
    }

    // Binary COPY IN at PG widths: ts i64, s i16, i i32, r f32.
    let mut payload = binary_header();
    payload.extend_from_slice(&4i16.to_be_bytes());
    field(&mut payload, &850_298_402_000_000i64.to_be_bytes());
    field(&mut payload, &(-32767i16).to_be_bytes());
    field(&mut payload, &(-42i32).to_be_bytes());
    field(&mut payload, &0.25f32.to_be_bytes());
    payload.extend_from_slice(&(-1i16).to_be_bytes());
    let n = copy_in_payload(
        &client,
        "COPY nums FROM STDIN WITH (FORMAT binary)",
        &payload,
        5,
    )
    .await
    .expect("copy binary");
    assert_eq!(n, 1);
    let rows = simple_rows(&client, "SELECT s, i, r FROM nums").await;
    assert_eq!(
        rows,
        vec![vec![
            Some("-32767".to_string()),
            Some("-42".to_string()),
            Some("0.25".to_string())
        ]]
    );

    // A 4-byte SMALLINT field is a width error, not a silent
    // truncation, and lands nothing.
    let mut bad = binary_header();
    bad.extend_from_slice(&4i16.to_be_bytes());
    field(&mut bad, &850_298_402_000_000i64.to_be_bytes());
    bad.extend_from_slice(&4i32.to_be_bytes());
    bad.extend_from_slice(&7i32.to_be_bytes());
    field(&mut bad, &42i32.to_be_bytes());
    field(&mut bad, &1.0f32.to_be_bytes());
    bad.extend_from_slice(&(-1i16).to_be_bytes());
    let err = copy_in_payload(
        &client,
        "COPY nums FROM STDIN WITH (FORMAT binary)",
        &bad,
        1000,
    )
    .await
    .expect_err("4-byte smallint field must error");
    assert!(err_message(&err).contains("smallint"), "{err:?}");
    assert_eq!(count(&client, "nums").await, 1);

    // COPY TO text: real renders via shortest f32 text.
    let mut raw = RawConn::connect(addr).await;
    let (data, tags) = raw.simple_query("COPY nums TO STDOUT").await;
    let text = String::from_utf8(data).expect("utf8");
    assert!(text.contains("\t0.25\n"), "{text:?}");
    assert_eq!(tags, vec!["COPY 1".to_string()]);

    // COPY TO binary: field lengths are the PG widths (8, 2, 4, 4)
    // and the narrow payloads are byte-exact.
    let (data, tags) = raw
        .simple_query("COPY nums TO STDOUT WITH (FORMAT binary)")
        .await;
    assert_eq!(tags, vec!["COPY 1".to_string()]);
    assert!(data.starts_with(b"PGCOPY\n\xff\r\n\0"), "{data:?}");
    let mut i = 19usize; // signature (11) + flags (4) + header-extension length (4)
    let ncols = i16::from_be_bytes(data[i..i + 2].try_into().expect("ncols"));
    i += 2;
    assert_eq!(ncols, 4);
    let mut lens = Vec::new();
    let mut bodies: Vec<Vec<u8>> = Vec::new();
    for _ in 0..ncols {
        let len = i32::from_be_bytes(data[i..i + 4].try_into().expect("len"));
        i += 4;
        lens.push(len);
        if len >= 0 {
            bodies.push(data[i..i + len as usize].to_vec());
            i += len as usize;
        } else {
            bodies.push(Vec::new());
        }
    }
    assert_eq!(lens, vec![8, 2, 4, 4]);
    assert_eq!(bodies[1], (-32767i16).to_be_bytes().to_vec());
    assert_eq!(bodies[2], (-42i32).to_be_bytes().to_vec());
    assert_eq!(bodies[3], 0.25f32.to_be_bytes().to_vec());

    server.shutdown().await;
}
