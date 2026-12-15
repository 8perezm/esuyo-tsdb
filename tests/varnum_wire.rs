//! Wire-level review of the variable numeric tier: COPY in/out and
//! rollback, streamed SELECT, and transaction abort must all preserve
//! the `(offsets, ~var blob)` pair byte-for-byte.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;

use futures::SinkExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::{Client, Config, NoTls};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{set_tx_fault, Engine, TX_FAULT_MID_MERGE_COLUMN};

const WIDE: &str = "1234567890123456789012345678901234567890.01";

/// `set_tx_fault` is a process-global one-shot; the abort tests
/// must not run concurrently with each other (or with the COPY in
/// `copy_var_pair_round_trip`, which would otherwise consume the
/// armed fault) or one test steals another's fault.
static FAULT_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn start_server(
    root: &std::path::Path,
    chunk: usize,
) -> (SocketAddr, ServerHandle, Arc<Engine>) {
    let engine = Arc::new(Engine::open(root).expect("open disk engine"));
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, v NUMERIC, note LONG)")
        .expect("create");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        copy_chunk_rows: chunk,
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

async fn simple_rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let msgs = client.simple_query(sql).await.expect("simple query");
    let mut out = Vec::new();
    for m in &msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
            out.push(
                (0..r.len())
                    .map(|c| r.get(c).map(|s| s.to_string()))
                    .collect(),
            );
        }
    }
    out
}

async fn copy_in(client: &Client, sql: &str, payload: &[u8]) -> Result<u64, tokio_postgres::Error> {
    let stmt = client.prepare(sql).await?;
    let sink = client.copy_in(&stmt).await?;
    tokio::pin!(sink);
    for chunk in payload.chunks(7) {
        sink.as_mut()
            .send(bytes::Bytes::copy_from_slice(chunk))
            .await?;
    }
    sink.as_mut().finish().await
}

// --- minimal raw socket client for COPY TO STDOUT ---------------------------

struct RawConn {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl RawConn {
    async fn connect(addr: SocketAddr) -> RawConn {
        let mut stream = TcpStream::connect(addr).await.expect("tcp");
        let mut body = Vec::new();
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
        loop {
            if conn.read_msg().await.0 == b'Z' {
                break;
            }
        }
        conn
    }

    async fn read_msg(&mut self) -> (u8, Vec<u8>) {
        loop {
            if self.buf.len() >= 5 {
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

    async fn simple_query(&mut self, sql: &str) -> (Vec<u8>, Vec<String>) {
        let mut q = sql.as_bytes().to_vec();
        q.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&((q.len() + 4) as i32).to_be_bytes());
        frame.extend_from_slice(&q);
        self.stream.write_all(&frame).await.expect("query");
        let mut copy_data = Vec::new();
        let mut tags = Vec::new();
        loop {
            let (tag, payload) = self.read_msg().await;
            match tag {
                b'd' => copy_data.extend_from_slice(&payload),
                b'C' => tags.push(
                    String::from_utf8_lossy(&payload)
                        .split('\0')
                        .next()
                        .unwrap_or("")
                        .to_string(),
                ),
                b'Z' => break,
                _ => {}
            }
        }
        (copy_data, tags)
    }
}

/// COPY FROM and back out again: exact wide digits and NULLs survive
/// both directions, including chunked input.
#[tokio::test(flavor = "multi_thread")]
async fn copy_var_pair_round_trip() {
    // COPY FROM runs the same TX checkpoints the fault tests arm;
    // hold the lock so an armed one-shot fault cannot fire here.
    let _g = FAULT_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let (addr, server, _engine) = start_server(dir.path(), 16).await;
    let client = connect(addr).await;
    let payload = format!(
        "2026-12-11 10:00:00\t1.5\t0\n\
         2026-12-11 10:00:01\t\\N\t1\n\
         2026-12-11 10:00:02\t{WIDE}\t2\n"
    );
    let n = copy_in(&client, "COPY t FROM STDIN", payload.as_bytes())
        .await
        .expect("COPY FROM");
    assert_eq!(n, 3, "COPY row count");
    assert_eq!(
        simple_rows(&client, "SELECT v FROM t ORDER BY note").await,
        vec![
            vec![Some("1.5".into())],
            vec![None],
            vec![Some(WIDE.into())],
        ]
    );

    let mut raw = RawConn::connect(addr).await;
    let (data, tags) = raw.simple_query("COPY t TO STDOUT").await;
    let text = String::from_utf8(data).expect("utf8");
    assert!(text.contains(WIDE), "wide value lost on COPY OUT: {text:?}");
    assert!(text.contains("\\N"), "NULL lost on COPY OUT: {text:?}");
    assert_eq!(tags, vec!["COPY 3".to_string()]);

    drop(client);
    server.shutdown().await;
}

/// A fault mid-merge during COPY must roll back BOTH files of the pair:
/// no partial offsets/blob and no rows from the failed COPY, even after
/// a restart (the COMMIT journal is removed).
#[tokio::test]
async fn copy_var_pair_rollback() {
    let _g = FAULT_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (addr, server, engine) = start_server(&root, 100_000).await;
    let client = connect(addr).await;
    client
        .simple_query("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.5, 0)")
        .await
        .expect("seed");

    set_tx_fault(TX_FAULT_MID_MERGE_COLUMN);
    let err = copy_in(
        &client,
        "COPY t FROM STDIN",
        format!("2026-12-11 10:00:01\t{WIDE}\t1\n").as_bytes(),
    )
    .await;
    set_tx_fault(0);
    assert!(err.is_err(), "COPY must fail on injected mid-merge fault");
    assert_eq!(
        simple_rows(&client, "SELECT v FROM t ORDER BY note").await,
        vec![vec![Some("1.5".into())]],
        "failed COPY left partial var pair visible"
    );

    drop(client);
    server.shutdown().await;
    drop(engine);
    let reopened = Engine::open(&root).expect("reopen");
    match reopened
        .execute("SELECT v FROM t ORDER BY note")
        .expect("select")
    {
        esuyo_tsdb::QueryResult::Rows(rs) => {
            assert_eq!(rs.to_text_rows(), vec![vec![Some("1.5".into())]])
        }
        other => panic!("unexpected {other:?}"),
    }
}

/// Simple SELECTs stream in chunks over the wire. The streamed path
/// must emit exactly the same rows as the materialised path (forced by
/// a derived-table wrapper) for a var column, including wide/NULL.
#[tokio::test(flavor = "multi_thread")]
async fn streamed_select_var_pair_matches_materialized() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (addr, server, engine) = start_server(dir.path(), 100_000).await;
    for i in 0..64 {
        let value = match i {
            7 => "NULL".to_string(),
            31 => format!("'{WIDE}'"),
            _ => format!("{i}.25"),
        };
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 09:{:02}:{:02}', {value}, {i})",
                i / 60,
                i % 60
            ))
            .expect("insert");
    }
    let client = connect(addr).await;
    for (stream_sql, ref_sql) in [
        (
            "SELECT v FROM t WHERE note >= 0",
            "SELECT * FROM (SELECT v FROM t WHERE note >= 0) x",
        ),
        (
            "SELECT ts, v FROM t LIMIT 40 OFFSET 5",
            "SELECT * FROM (SELECT ts, v FROM t LIMIT 40 OFFSET 5) x",
        ),
        (
            "SELECT v FROM t LIMIT 0",
            "SELECT * FROM (SELECT v FROM t LIMIT 0) x",
        ),
    ] {
        assert_eq!(
            simple_rows(&client, stream_sql).await,
            simple_rows(&client, ref_sql).await,
            "{stream_sql}"
        );
    }
    drop(client);
    server.shutdown().await;
}

/// A TX abort right after a chunk lands (before COMMIT) must discard
/// both files of the pair. The segment offsets and blob are staged
/// invisibly; abort must not leave a pair recovery could resurrect.
#[tokio::test]
async fn tx_abort_after_chunk_leaves_no_var_pair() {
    let _g = FAULT_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (addr, server, engine) = start_server(&root, 100_000).await;
    let client = connect(addr).await;
    client
        .simple_query("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.5, 0)")
        .await
        .expect("seed");

    // Plain BEGIN/ROLLBACK are documented no-ops here (writes are
    // applied eagerly); the real transaction is the atomic-COPY TX.
    set_tx_fault(esuyo_tsdb::TX_FAULT_AFTER_CHUNK_LAND);
    let err = copy_in(
        &client,
        "COPY t FROM STDIN",
        format!("2026-12-11 10:00:01\t{WIDE}\t1\n").as_bytes(),
    )
    .await;
    set_tx_fault(0);
    assert!(err.is_err(), "COPY must abort on injected chunk-land fault");
    assert_eq!(
        simple_rows(&client, "SELECT v FROM t ORDER BY note").await,
        vec![vec![Some("1.5".into())]],
        "aborted TX left a var value visible"
    );
    drop(client);
    server.shutdown().await;
    drop(engine);
    let reopened = Engine::open(&root).expect("reopen");
    match reopened
        .execute("SELECT v FROM t ORDER BY note")
        .expect("select")
    {
        esuyo_tsdb::QueryResult::Rows(rs) => {
            assert_eq!(rs.to_text_rows(), vec![vec![Some("1.5".into())]])
        }
        other => panic!("unexpected {other:?}"),
    }
}
