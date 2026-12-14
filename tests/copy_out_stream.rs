//! `COPY ... TO STDOUT` streaming wire tests.
//!
//! The streamed path (plain table COPY and simple `COPY (SELECT ...
//! WHERE ...)`) must emit exactly the same CopyData payload bytes and
//! CommandComplete tags as the original materialised path. Ordering
//! the SELECT forces the non-streamable fallback, giving a direct
//! byte-for-byte reference over the same socket.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use esuyo_tsdb::pg::{start, AuthMode, PgConfig};
use esuyo_tsdb::Engine;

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

    async fn start_query(&mut self, sql: &str) {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        frame.extend_from_slice(&payload);
        self.stream.write_all(&frame).await.expect("query");
    }

    async fn drain_copy(&mut self) -> (Vec<u8>, Vec<String>) {
        let mut data = Vec::new();
        let mut tags = Vec::new();
        loop {
            let (tag, body) = self.read_msg().await;
            match tag {
                b'd' => data.extend_from_slice(&body),
                b'C' => tags.push(
                    String::from_utf8_lossy(&body)
                        .trim_end_matches('\0')
                        .to_string(),
                ),
                b'E' => panic!("COPY error: {}", String::from_utf8_lossy(&body)),
                b'Z' => break,
                _ => {}
            }
        }
        (data, tags)
    }

    async fn simple_query(&mut self, sql: &str) -> (Vec<u8>, Vec<String>) {
        self.start_query(sql).await;
        self.drain_copy().await
    }
}

#[tokio::test]
async fn streamed_copy_out_matches_materialized_over_wire() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute(
            "CREATE TABLE s (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, amt NUMERIC(10,2)) \
             CLUSTER BY (sym)",
        )
        .expect("create");
    engine
        .execute(
            "INSERT INTO s VALUES \
             ('2026-12-11 10:00:00', 'A', 1.5, 3, 1.20), \
             ('2026-12-11 10:00:01', NULL, NULL, NULL, NULL), \
             ('2026-12-11 10:00:02', 'B', 2.5, 4, 3.40)",
        )
        .expect("seed day 1");
    engine
        .execute("INSERT INTO s VALUES ('2026-12-12 10:00:00', 'C', 3.5, 5, 5.60)")
        .expect("seed day 2");
    engine
        .execute("DELETE FROM s WHERE qty = 4")
        .expect("delete unsealed");
    engine
        .execute("SEAL TABLE s FOR DATE '2026-12-12'")
        .expect("seal day 2");
    engine
        .execute("DELETE FROM s WHERE qty = 5")
        .expect("delete sealed");

    // Tiny chunk size forces many partition/chunk boundaries.
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        auth: AuthMode::Trust,
        copy_chunk_rows: 1,
        ..Default::default()
    };
    let server = start(engine, cfg).await.expect("start server");
    let mut raw = RawConn::connect(server.local_addr()).await;

    for (stream_sql, materialized_sql) in [
        (
            "COPY s TO STDOUT",
            "COPY (SELECT ts, sym, px, qty, amt FROM s ORDER BY ts) TO STDOUT",
        ),
        (
            "COPY (SELECT ts, sym, px FROM s WHERE px > 1.0) TO STDOUT",
            "COPY (SELECT ts, sym, px FROM s WHERE px > 1.0 ORDER BY ts) TO STDOUT",
        ),
    ] {
        for suffix in [
            "",
            " WITH (FORMAT csv, HEADER true)",
            " WITH (FORMAT binary)",
        ] {
            let streamed = raw.simple_query(&format!("{stream_sql}{suffix}")).await;
            let materialized = raw
                .simple_query(&format!("{materialized_sql}{suffix}"))
                .await;
            assert_eq!(streamed, materialized, "{stream_sql}{suffix}");
        }
    }

    server.shutdown().await;
}

#[tokio::test]
async fn stalled_copy_reader_does_not_block_writer_or_change_snapshot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute("CREATE TABLE stall (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    // Enough rows to fill the bounded channel so the producer blocks
    // on backpressure while the reader is stalled.
    for base in (0..40_000usize).step_by(10_000) {
        let vals = (base..base + 10_000)
            .map(|i| {
                format!(
                    "('2026-12-11 10:{:02}:{:02}', 'S{:04}', {}.0)",
                    (i / 60) % 60,
                    i % 60,
                    i % 1000,
                    i % 1000
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .execute(&format!("INSERT INTO stall VALUES {vals}"))
            .expect("seed");
    }

    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        auth: AuthMode::Trust,
        copy_chunk_rows: 1,
        ..Default::default()
    };
    let server = start(engine, cfg).await.expect("start server");
    let mut reader = RawConn::connect(server.local_addr()).await;
    reader.start_query("COPY stall TO STDOUT").await;
    // Do not read: the bounded queue fills and the producer waits.

    // A separate connection can still publish while the COPY is stalled.
    let mut writer = RawConn::connect(server.local_addr()).await;
    let (_, tags) = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        writer.simple_query("INSERT INTO stall VALUES ('2026-12-11 11:00:00', 'NEW', 9999.0)"),
    )
    .await
    .expect("writer must not be blocked by the stalled COPY");
    assert_eq!(tags.len(), 1, "{tags:?}");

    // Draining the COPY yields only the original snapshot: no NEW row.
    let (data, tags) =
        tokio::time::timeout(std::time::Duration::from_secs(120), reader.drain_copy())
            .await
            .expect("COPY must complete after the reader resumes");
    assert!(!data.windows(3).any(|w| w == b"NEW"), "new row leaked");
    assert_eq!(tags, vec!["COPY 40000".to_string()], "{tags:?}");

    server.shutdown().await;
}

#[tokio::test]
async fn copy_query_with_group_by_still_uses_materialized_path() {
    // A query that genuinely needs the full result is accepted and
    // returns rows; it simply is not streamed.
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE g (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO g VALUES \
             ('2026-12-11 10:00:00', 'A', 1.0), \
             ('2026-12-11 10:00:01', 'A', 2.0), \
             ('2026-12-11 10:00:02', 'B', 4.0)",
        )
        .expect("seed");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = start(engine, cfg).await.expect("start server");
    let mut raw = RawConn::connect(server.local_addr()).await;
    let (data, tags) = raw
        .simple_query("COPY (SELECT sym, SUM(px) FROM g GROUP BY sym) TO STDOUT")
        .await;
    let text = String::from_utf8(data).expect("utf8");
    assert!(text.contains("A\t3"), "grouped result: {text:?}");
    assert!(text.contains("B\t4"), "grouped result: {text:?}");
    assert_eq!(tags.len(), 1);
    server.shutdown().await;
}
