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
async fn copy_mid_error_keeps_committed_chunks() {
    // chunk_rows = 2: rows 1-4 commit in two chunks; row 5 is bad.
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
    assert_eq!(count(&client, "trades").await, 4);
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
    // Only the pre-trailer row landed; the connection stays usable.
    let client = connect(addr).await;
    assert_eq!(count(&client, "trades").await, 1);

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
    assert_eq!(count(&client, "trades").await, 2);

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
        text.starts_with("2026-12-11 10:00:00.000000\tAAPL\t1.5\t3\n"),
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
