//! Live publish/subscribe wire tests (PUBSUB design §11).
//!
//! Uses a stock `tokio-postgres` `copy_out` client and decodes the binary
//! COPY envelope `(esuyo_seq, esuyo_ordinal, esuyo_kind, esuyo_payload, …)`.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::pg::{start, AuthMode, PgConfig};
use esuyo_tsdb::{Engine, EngineOptions, ReplConfig, ReplState, Role};
use futures::StreamExt;
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls};

fn test_engine(root: &std::path::Path) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: "pubsub-wire".to_string(),
        initial_role: Some(Role::Leader),
        wal_sync: esuyo_tsdb::WalSync::Always,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open engine");
    (Arc::new(engine), state)
}

async fn server_with(
    engine: Arc<Engine>,
    mut cfg: PgConfig,
) -> (SocketAddr, esuyo_tsdb::pg::ServerHandle) {
    cfg.listen = "127.0.0.1:0".parse().expect("listen");
    cfg.auth = AuthMode::Trust;
    let server = start(engine, cfg).await.expect("start server");
    (server.local_addr(), server)
}

async fn connect(addr: SocketAddr) -> Client {
    let (client, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=esuyo dbname=esuyo",
            addr.port()
        ),
        NoTls,
    )
    .await
    .expect("connect");
    tokio::spawn(async move { conn.await.expect("conn task") });
    client
}

/// Decode concatenated binary COPY data into typed rows of byte fields.
fn decode_binary(buf: &[u8]) -> Vec<Vec<Option<Vec<u8>>>> {
    let mut out = Vec::new();
    if buf.len() < 19 {
        return out;
    }
    let mut pos = 19; // PGCOPY header (11 + 4 + 4)
    while pos + 2 <= buf.len() {
        let nf = i16::from_be_bytes([buf[pos], buf[pos + 1]]);
        pos += 2;
        if nf == -1 {
            break;
        }
        if nf <= 0 {
            break;
        }
        let mut row = Vec::with_capacity(nf as usize);
        for _ in 0..nf {
            if pos + 4 > buf.len() {
                return out;
            }
            let len = i32::from_be_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]);
            pos += 4;
            if len < 0 {
                row.push(None);
            } else {
                let len = len as usize;
                if pos + len > buf.len() {
                    return out;
                }
                row.push(Some(buf[pos..pos + len].to_vec()));
                pos += len;
            }
        }
        out.push(row);
    }
    out
}

fn i64_field(row: &[Option<Vec<u8>>], i: usize) -> i64 {
    let b = row[i].as_ref().expect("non-null envelope column");
    i64::from_be_bytes(b.as_slice().try_into().expect("i64 field"))
}

fn text_field(row: &[Option<Vec<u8>>], i: usize) -> String {
    String::from_utf8(row[i].clone().unwrap_or_default()).expect("utf8 field")
}

/// Read `want` data rows from a CopyOutStream (with an overall timeout).
async fn read_rows(
    stream: &mut std::pin::Pin<Box<tokio_postgres::CopyOutStream>>,
    want: usize,
    secs: u64,
) -> Vec<Vec<Option<Vec<u8>>>> {
    let mut buf = Vec::new();
    let fut = async {
        while decode_binary(&buf).len() < want {
            match stream.as_mut().next().await {
                Some(Ok(chunk)) => buf.extend_from_slice(&chunk),
                Some(Err(e)) => panic!("copy out stream error: {e}"),
                None => break,
            }
        }
    };
    let _ = timeout(Duration::from_secs(secs), fut).await;
    let mut rows = decode_binary(&buf);
    rows.truncate(want);
    rows
}

#[tokio::test]
async fn subscribe_delivers_rows_in_commit_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = test_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    let (addr, server) = server_with(engine, PgConfig::default()).await;
    let sub = connect(addr).await;
    let writer = connect(addr).await;

    let stmt = sub
        .prepare(
            "COPY (SELECT ts, sym, px, qty FROM trades) TO STDOUT WITH (FORMAT binary, SUBSCRIBE)",
        )
        .await
        .expect("prepare subscribe");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out subscribe"));

    for i in 0..3 {
        writer
            .execute(
                &format!("INSERT INTO trades VALUES ('2026-12-11 10:00:0{i}', 'A', {i}.5, {i})"),
                &[],
            )
            .await
            .expect("insert");
    }

    let rows = read_rows(&mut stream, 3, 15).await;
    assert_eq!(rows.len(), 3, "expected 3 committed rows");
    let mut prev = (0i64, -1i64);
    for (idx, row) in rows.iter().enumerate() {
        assert_eq!(text_field(row, 2), "I");
        assert!(row[3].is_none(), "inserted rows have NULL payload");
        let pos = (i64_field(row, 0), i64_field(row, 1));
        assert!(
            pos > prev,
            "envelope positions must strictly increase: {pos:?} <= {prev:?}"
        );
        prev = pos;
        assert_eq!(text_field(row, 5), "A", "row {idx} symbol");
    }
    drop(stream);
    drop(server);
}

#[tokio::test]
async fn subscribe_symbol_filter() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = test_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    let (addr, server) = server_with(engine, PgConfig::default()).await;
    let sub = connect(addr).await;
    let writer = connect(addr).await;

    let stmt = sub
        .prepare(
            "COPY (SELECT ts, sym, px FROM trades WHERE sym IN ('A','C')) TO STDOUT \
             WITH (FORMAT binary, SUBSCRIBE)",
        )
        .await
        .expect("prepare filtered subscribe");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));

    for (sym, px) in [("A", 1.0), ("B", 2.0), ("C", 3.0)] {
        writer
            .execute(
                &format!("INSERT INTO trades VALUES ('2026-12-11 10:00:00', '{sym}', {px}, 1)"),
                &[],
            )
            .await
            .expect("insert");
    }
    let rows = read_rows(&mut stream, 2, 15).await;
    assert_eq!(rows.len(), 2, "only A and C should be delivered");
    let syms: Vec<String> = rows.iter().map(|r| text_field(r, 5)).collect();
    assert_eq!(syms, vec!["A", "C"]);
    drop(stream);
    drop(server);
}

#[tokio::test]
async fn subscribe_binary_envelope() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = test_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    let (addr, server) = server_with(engine, PgConfig::default()).await;
    let sub = connect(addr).await;
    let writer = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare shorthand");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));
    writer
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A', 1.5, 3)",
            &[],
        )
        .await
        .expect("insert");
    let rows = read_rows(&mut stream, 1, 15).await;
    let row = &rows[0];
    assert_eq!(row.len(), 8, "4 envelope columns + 4 target columns");
    assert_eq!(text_field(row, 2), "I");
    assert!(row[3].is_none(), "NULL control payload on an insert row");
    assert!(i64_field(row, 0) > 0, "durable WAL seq");
    drop(stream);
    drop(server);
}

#[tokio::test]
async fn subscribe_disconnect_releases_permit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = test_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    let (addr, server) = server_with(engine, PgConfig::default()).await;
    let writer = connect(addr).await;
    {
        let sub = connect(addr).await;
        let stmt = sub
            .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
            .await
            .expect("prepare");
        let stream = sub.copy_out(&stmt).await.expect("copy_out");
        drop(stream); // disconnect mid-stream (no rows read)
        drop(sub);
    }
    // A second subscriber must still get the feed (permit released).
    let sub2 = connect(addr).await;
    let stmt = sub2
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare 2");
    let mut stream = Box::pin(sub2.copy_out(&stmt).await.expect("copy_out 2"));
    writer
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A')",
            &[],
        )
        .await
        .expect("insert");
    let rows = read_rows(&mut stream, 1, 15).await;
    assert_eq!(rows.len(), 1, "second subscriber received the feed");
    drop(stream);
    drop(server);
}

/// Read a CopyOutStream to its end (with an overall timeout), returning all
/// decoded data rows.
async fn read_to_end(
    stream: &mut std::pin::Pin<Box<tokio_postgres::CopyOutStream>>,
    secs: u64,
) -> Vec<Vec<Option<Vec<u8>>>> {
    let mut buf = Vec::new();
    let fut = async {
        while let Some(chunk) = stream.as_mut().next().await {
            match chunk {
                Ok(c) => buf.extend_from_slice(&c),
                Err(e) => panic!("copy out stream error: {e}"),
            }
        }
    };
    let _ = timeout(Duration::from_secs(secs), fut).await;
    decode_binary(&buf)
}

#[tokio::test]
async fn subscribe_lag_cutoff_and_notice() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = test_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    // Any non-zero seq lag trips the cut-off, so a single unread insert
    // ends the stream deterministically (the in-band `X` row is the Notice).
    let cfg = PgConfig {
        subscription_lag_seq: 0,
        ..Default::default()
    };
    let (addr, server) = server_with(Arc::clone(&engine), cfg).await;
    let sub = connect(addr).await;
    let writer = connect(addr).await;

    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));
    writer
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A', 1.5, 1)",
            &[],
        )
        .await
        .expect("insert");

    let rows = read_to_end(&mut stream, 15).await;
    assert_eq!(rows.len(), 1, "cut-off emits exactly one control row");
    assert_eq!(text_field(&rows[0], 2), "X", "cut-off is an X control row");
    let cut_seq = i64_field(&rows[0], 0) as u64;
    drop(stream);

    // Reconnect from the durable cursor on a fresh listener with default
    // (wide) lag limits: only the tail row that was never delivered before
    // the cut-off arrives, exactly once.
    drop(server);
    let (addr, server) = server_with(engine, PgConfig::default()).await;
    let sub2 = connect(addr).await;
    let stmt2 = sub2
        .prepare(&format!(
            "COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE, FROM_SEQ {cut_seq})"
        ))
        .await
        .expect("prepare reconnect");
    let mut stream2 = Box::pin(sub2.copy_out(&stmt2).await.expect("copy_out 2"));
    let tail = read_rows(&mut stream2, 1, 15).await;
    assert_eq!(tail.len(), 1, "reconnect receives the one skipped row");
    assert_eq!(text_field(&tail[0], 2), "I");
    assert_eq!(text_field(&tail[0], 5), "A");
    drop(stream2);
    drop(server);
}

#[tokio::test]
async fn listen_notify_supported() {
    // LISTEN/NOTIFY are now implemented (see tests/notify_lock_wire.rs);
    // the pub/sub feed itself still streams over COPY, unchanged.
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = test_engine(dir.path());
    let (addr, server) = server_with(engine, PgConfig::default()).await;
    let client = connect(addr).await;
    for sql in ["LISTEN chan", "NOTIFY chan, 'x'", "UNLISTEN chan"] {
        client
            .batch_execute(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql} must succeed: {e}"));
    }
    drop(server);
}
