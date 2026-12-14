//! Exactly-once replay tests for live subscriptions (PUBSUB design §11).
//!
//! A client's durable position is the `(esuyo_seq, esuyo_ordinal)` envelope
//! pair; reconnecting with `FROM_SEQ`/`FROM_ORDINAL` must resume without
//! gaps or duplicates across disconnect, server restart, deletes and
//! in-memory (live-only) modes.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{Engine, EngineOptions, ReplConfig, ReplState, Role};
use futures::StreamExt;
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls};

fn disk_engine(root: &std::path::Path) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: "pubsub-replay".to_string(),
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

async fn server_with(engine: Arc<Engine>) -> (SocketAddr, ServerHandle) {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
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

type Row = Vec<Option<Vec<u8>>>;

fn decode_binary(buf: &[u8]) -> Vec<Row> {
    let mut out = Vec::new();
    if buf.len() < 19 {
        return out;
    }
    let mut pos = 19;
    while pos + 2 <= buf.len() {
        let nf = i16::from_be_bytes([buf[pos], buf[pos + 1]]);
        pos += 2;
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

fn i64_field(row: &Row, i: usize) -> i64 {
    i64::from_be_bytes(
        row[i]
            .as_ref()
            .expect("non-null field")
            .as_slice()
            .try_into()
            .expect("i64"),
    )
}

fn text_field(row: &Row, i: usize) -> String {
    String::from_utf8(row[i].clone().unwrap_or_default()).expect("utf8")
}

async fn read_rows(
    stream: &mut std::pin::Pin<Box<tokio_postgres::CopyOutStream>>,
    want: usize,
    secs: u64,
) -> Vec<Row> {
    let mut buf = Vec::new();
    let fut = async {
        while decode_binary(&buf).len() < want {
            match stream.as_mut().next().await {
                Some(Ok(c)) => buf.extend_from_slice(&c),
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

/// Last delivered position plus one: the resume cursor after `rows`.
fn next_pos(rows: &[Row]) -> (u64, u64) {
    let last = rows.last().expect("at least one row");
    (i64_field(last, 0) as u64, i64_field(last, 1) as u64 + 1)
}

#[tokio::test]
async fn reconnect_no_loss_no_duplicate() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let writer = connect(addr).await;

    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));
    for i in 0..2 {
        writer
            .execute(
                &format!("INSERT INTO trades VALUES ('2026-12-11 10:00:0{i}', 'A', {i}.5)"),
                &[],
            )
            .await
            .expect("insert");
    }
    let first = read_rows(&mut stream, 2, 15).await;
    assert_eq!(first.len(), 2);
    let (seq, ordinal) = next_pos(&first);
    drop(stream);
    drop(sub);

    // Writes while disconnected must still reach the replaying client.
    for i in 2..4 {
        writer
            .execute(
                &format!("INSERT INTO trades VALUES ('2026-12-11 10:00:0{i}', 'B', {i}.5)"),
                &[],
            )
            .await
            .expect("insert 2");
    }
    let sub2 = connect(addr).await;
    let stmt2 = sub2
        .prepare(&format!(
            "COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE, FROM_SEQ {seq}, FROM_ORDINAL {ordinal})"
        ))
        .await
        .expect("prepare replay");
    let mut stream2 = Box::pin(sub2.copy_out(&stmt2).await.expect("copy_out 2"));
    let second = read_rows(&mut stream2, 2, 15).await;
    assert_eq!(second.len(), 2, "disconnected writes replayed");

    let all = [&first[..], &second[..]].concat();
    let mut positions = Vec::new();
    for row in &all {
        assert_eq!(text_field(row, 2), "I");
        positions.push((i64_field(row, 0), i64_field(row, 1)));
    }
    positions.sort_unstable();
    positions.dedup();
    assert_eq!(positions.len(), 4, "every row delivered exactly once");
    drop(stream2);
    drop(server);
}

#[tokio::test]
async fn restart_replay_from_wal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A')")
        .expect("insert");
    let first = read_rows(&mut stream, 1, 15).await;
    assert_eq!(first.len(), 1);
    let (seq, ordinal) = next_pos(&first);
    drop(stream);
    drop(sub);
    drop(server);

    // Restart the listener over the SAME engine/WAL; the cursor survives.
    let (addr, server) = server_with(engine).await;
    let writer = connect(addr).await;
    let sub2 = connect(addr).await;
    let stmt2 = sub2
        .prepare(&format!(
            "COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE, FROM_SEQ {seq}, FROM_ORDINAL {ordinal})"
        ))
        .await
        .expect("prepare replay");
    let mut stream2 = Box::pin(sub2.copy_out(&stmt2).await.expect("copy_out 2"));
    writer
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'B')",
            &[],
        )
        .await
        .expect("insert 2");
    let second = read_rows(&mut stream2, 1, 15).await;
    assert_eq!(second.len(), 1);
    assert_eq!(text_field(&second[0], 5), "B", "only the new row replays");
    assert!(i64_field(&second[0], 0) as u64 > seq);
    drop(stream2);
    drop(server);
}

#[tokio::test]
async fn delete_control_event() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A')")
        .expect("insert");

    engine
        .execute("DELETE FROM trades WHERE sym = 'A'")
        .expect("delete");
    // Read both in one call: only the first CopyData chunk carries the
    // PGCOPY header, so a fresh decode buffer per call would drop it.
    let rows = read_rows(&mut stream, 2, 15).await;
    assert_eq!(rows.len(), 2, "INSERT row + DELETE control row");
    assert_eq!(text_field(&rows[0], 2), "I");
    let next = &rows[1];
    assert_eq!(text_field(next, 2), "D", "DELETE is a D event");
    assert!(
        text_field(next, 3).starts_with("rebase:trades:"),
        "control payload asks the client to rebaseline"
    );
    assert!(i64_field(next, 0) > i64_field(&rows[0], 0));
    drop(stream);
    drop(server);
}

#[tokio::test]
async fn in_memory_live_only() {
    // An in-memory engine has no WAL: the hub carries decoded live rows with
    // process-local seqs. Subscriptions still stream in commit order.
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));
    for i in 0..3 {
        engine
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:00:0{i}', 'A')"
            ))
            .expect("insert");
    }
    let rows = read_rows(&mut stream, 3, 15).await;
    assert_eq!(rows.len(), 3, "live-only rows stream from the hub");
    let mut prev = 0;
    for row in &rows {
        assert_eq!(text_field(row, 2), "I");
        let seq = i64_field(row, 0) as u64;
        assert!(seq > prev, "process-local seqs strictly increase");
        prev = seq;
    }
    drop(stream);
    drop(server);
}
