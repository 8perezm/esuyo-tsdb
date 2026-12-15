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
use esuyo_tsdb::{Engine, EngineOptions, ReplConfig, ReplState, Role, WalSync};
use futures::{SinkExt, StreamExt};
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

/// The cap on live subscriptions is shared by the whole process, and
/// these tests run in parallel: the default of 16 is not enough.
const TEST_SUBSCRIBERS: usize = 256;

async fn server_with(engine: Arc<Engine>) -> (SocketAddr, ServerHandle) {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        subscription_max_producers: TEST_SUBSCRIBERS,
        ..Default::default()
    };
    let server = start(engine, cfg).await.expect("start server");
    (server.local_addr(), server)
}

/// Server with a small COPY chunk size so a mid-COPY subscriber sees real
/// `TxChunk` WAL records before the commit.
async fn server_with_chunk(engine: Arc<Engine>, chunk_rows: usize) -> (SocketAddr, ServerHandle) {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        copy_chunk_rows: chunk_rows,
        subscription_max_producers: TEST_SUBSCRIBERS,
        ..Default::default()
    };
    let server = start(engine, cfg).await.expect("start server");
    (server.local_addr(), server)
}

fn copy_payload(prefix: char, n: usize) -> Vec<u8> {
    copy_payload_range(prefix, 0, n)
}

fn copy_payload_range(prefix: char, from: usize, to: usize) -> Vec<u8> {
    let mut payload = Vec::with_capacity((to - from) * 24);
    for i in from..to {
        payload.extend_from_slice(format!("2026-12-11 10:00:00\t{prefix}{i}\n").as_bytes());
    }
    payload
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

async fn copy_in(client: &Client, sql: &str, payload: &[u8]) -> u64 {
    let stmt = client.prepare(sql).await.expect("prepare copy in");
    let sink = client.copy_in(&stmt).await.expect("copy_in");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(payload))
        .await
        .expect("send copy rows");
    sink.as_mut().finish().await.expect("copy finish")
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

/// Incremental PGCOPY binary decoder. Complete rows are emitted after each
/// frame and consumed bytes are dropped, so a multi-million-row feed stays
/// O(frame) per step instead of re-decoding the whole buffer (the simple
/// `decode_binary` helper above is quadratic and only for small feeds).
struct IncDecoder {
    buf: Vec<u8>,
    pos: usize,
    header: bool,
}

impl IncDecoder {
    fn new() -> Self {
        Self {
            buf: Vec::new(),
            pos: 0,
            header: false,
        }
    }

    fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    fn take_rows(&mut self) -> Vec<Row> {
        if !self.header {
            if self.buf.len() < 19 {
                return Vec::new();
            }
            self.pos = 19;
            self.header = true;
        }
        let mut out = Vec::new();
        loop {
            if self.pos + 2 > self.buf.len() {
                break;
            }
            let nf = i16::from_be_bytes([self.buf[self.pos], self.buf[self.pos + 1]]);
            if nf <= 0 {
                break;
            }
            let mut row = Vec::with_capacity(nf as usize);
            let mut p = self.pos + 2;
            let mut complete = true;
            for _ in 0..nf {
                if p + 4 > self.buf.len() {
                    complete = false;
                    break;
                }
                let len = i32::from_be_bytes([
                    self.buf[p],
                    self.buf[p + 1],
                    self.buf[p + 2],
                    self.buf[p + 3],
                ]);
                p += 4;
                if len < 0 {
                    row.push(None);
                } else {
                    let n = len as usize;
                    if p + n > self.buf.len() {
                        complete = false;
                        break;
                    }
                    row.push(Some(self.buf[p..p + n].to_vec()));
                    p += n;
                }
            }
            if !complete {
                break;
            }
            self.pos = p;
            out.push(row);
        }
        if self.pos > (1 << 20) {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }
        out
    }
}

type CopyStream = std::pin::Pin<Box<tokio_postgres::CopyOutStream>>;

/// Read up to `want` rows through an incremental decoder within `secs`.
async fn pump(stream: &mut CopyStream, dec: &mut IncDecoder, want: usize, secs: u64) -> Vec<Row> {
    let mut rows = Vec::with_capacity(want.min(4096));
    let fut = async {
        while rows.len() < want {
            match stream.as_mut().next().await {
                Some(Ok(c)) => {
                    dec.push(&c);
                    rows.extend(dec.take_rows());
                }
                Some(Err(e)) => panic!("copy out stream error: {e}"),
                None => break,
            }
        }
    };
    let _ = timeout(Duration::from_secs(secs), fut).await;
    rows.truncate(want);
    rows
}

/// Send a text COPY payload in bounded CopyData frames.
async fn copy_in_chunked(client: &Client, sql: &str, payload: &[u8]) {
    let stmt = client.prepare(sql).await.expect("prepare copy in");
    let sink = client.copy_in(&stmt).await.expect("copy_in");
    tokio::pin!(sink);
    for chunk in payload.chunks(64 * 1024) {
        sink.as_mut()
            .send(bytes::Bytes::copy_from_slice(chunk))
            .await
            .expect("send copy rows");
    }
    sink.as_mut().finish().await.expect("copy finish");
}

#[tokio::test]
async fn stale_cursor_fails_clearly_instead_of_skipping_rows() {
    // Design §6.3: a cursor older than WAL retention must never silently
    // skip rows. The client must get a clear, non-success error telling it
    // to rebaseline, not a clean COPY with a hole in it.
    let dir = tempfile::tempdir().expect("tempdir");
    let rcfg = ReplConfig {
        node_id: "pubsub-stale-cursor".to_string(),
        initial_role: Some(Role::Leader),
        wal_sync: WalSync::Always,
        wal_segment_bytes: 512,
        ..Default::default()
    };
    let state = ReplState::new(dir.path().to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    for i in 0..20 {
        engine
            .execute(&format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:00:{i:02}', 'A')"
            ))
            .expect("insert");
    }
    let wal = state.wal().expect("wal");
    let stale_seq = wal.first_seq();
    let last = wal.last_seq();
    wal.compact_before(last.saturating_sub(1)).expect("compact");
    let first_seq = wal.first_seq();
    drop(wal);
    assert!(
        first_seq > stale_seq + 1,
        "compaction must overtake the stale cursor: {stale_seq} -> {first_seq}"
    );

    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let stmt = sub
        .prepare(&format!(
            "COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE, FROM_SEQ {stale_seq}, FROM_ORDINAL 0)"
        ))
        .await
        .expect("prepare");
    match sub.copy_out(&stmt).await {
        Err(e) => {
            let db = e.as_db_error();
            let msg = db
                .map(|d| d.message().to_string())
                .unwrap_or_else(|| format!("{e:?}"));
            assert!(
                msg.contains("WAL retention") || msg.contains("rebaseline"),
                "error must tell the client to rebaseline: {msg}"
            );
        }
        Ok(_) => panic!("stale cursor accepted silently — rows would be skipped"),
    }
    drop(server);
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
async fn update_control_event() {
    // UPDATE design §7: updated rows are never re-emitted as ticks; the
    // subscriber gets one layout-independent control row instead.
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A', 1.0)")
        .expect("insert");

    engine
        .execute("UPDATE trades SET px = 2.0 WHERE sym = 'A'")
        .expect("update");
    let rows = read_rows(&mut stream, 2, 15).await;
    assert_eq!(
        rows.len(),
        2,
        "INSERT row + UPDATE control row, no re-emitted row"
    );
    assert_eq!(text_field(&rows[0], 2), "I");
    let next = &rows[1];
    assert_eq!(text_field(next, 2), "D", "UPDATE is a D (control) event");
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

/// Helper: assert a feed delivered exactly these positions, once each,
/// in strictly increasing `(seq, ordinal)` order.
fn assert_exactly_once(rows: &[Row], want: usize) -> Vec<(u64, u64)> {
    assert_eq!(rows.len(), want, "row count");
    let mut positions = Vec::with_capacity(rows.len());
    for row in rows {
        assert_eq!(text_field(row, 2), "I", "only data rows in a clean feed");
        positions.push((i64_field(row, 0) as u64, i64_field(row, 1) as u64));
    }
    for pair in positions.windows(2) {
        assert!(pair[0] < pair[1], "feed must be strictly ordered: {pair:?}");
    }
    let mut sorted = positions.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), want, "every row exactly once");
    positions
}

/// Try to break exactly-once with many concurrent writers racing group
/// commit: publish (under the gate) and WAL apply must agree, so the
/// feed sees every row once in commit order, never a straddled seq.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_commit_many_writers_no_dupes() {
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

    const WRITERS: usize = 8;
    const PER: usize = 40;
    let mut tasks = Vec::new();
    for w in 0..WRITERS {
        let client = connect(addr).await;
        tasks.push(tokio::spawn(async move {
            for i in 0..PER {
                client
                    .execute(
                        &format!(
                            "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:{:02}', 'W{w}')",
                            i / 60,
                            i % 60
                        ),
                        &[],
                    )
                    .await
                    .expect("concurrent insert");
            }
        }));
    }
    for task in tasks {
        task.await.expect("writer task");
    }
    let rows = read_rows(&mut stream, WRITERS * PER, 30).await;
    assert_exactly_once(&rows, WRITERS * PER);
    drop(stream);
    drop(server);
}

/// A commit that spans several date partitions must be emitted as one
/// seq-ordered unit, with one ordinal per surviving row and no dupes.
#[tokio::test]
async fn multipartition_batch_no_dupes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create clustered");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));

    let mut payload = Vec::new();
    let want = 4 * 3 * 3;
    for day in 11..=14 {
        for s in 0..3 {
            for i in 0..3 {
                payload.extend_from_slice(
                    format!("2026-12-{day:02} 10:00:{i:02}\tS{s}\t{}\n", i as f64).as_bytes(),
                );
            }
        }
    }
    copy_in(&connect(addr).await, "COPY trades FROM STDIN", &payload).await;
    let rows = read_rows(&mut stream, want, 30).await;
    assert_exactly_once(&rows, want);
    drop(stream);
    drop(server);
}

/// TxCommit (atomic COPY) rows that straddle the replay/live boundary:
/// connect, stream live COPY commits, disconnect, reconnect with the
/// durable cursor and stream more COPY commits. No loss, no dupes.
#[tokio::test]
async fn txcommit_across_replay_live_boundary() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let writer = connect(addr).await;

    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));

    let data = b"2026-12-11 10:00:00\tA\n2026-12-11 10:00:01\tB\n2026-12-11 10:00:02\tC\n";
    copy_in(&writer, "COPY trades FROM STDIN", data).await;
    let first = read_rows(&mut stream, 3, 15).await;
    assert_exactly_once(&first, 3);
    let (seq, ordinal) = next_pos(&first);
    drop(stream);
    drop(sub);

    let sub2 = connect(addr).await;
    let stmt2 = sub2
        .prepare(&format!(
            "COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE, FROM_SEQ {seq}, FROM_ORDINAL {ordinal})"
        ))
        .await
        .expect("prepare replay");
    let mut stream2 = Box::pin(sub2.copy_out(&stmt2).await.expect("copy_out 2"));
    let data2 = b"2026-12-11 10:00:03\tD\n2026-12-11 10:00:04\tE\n";
    copy_in(&writer, "COPY trades FROM STDIN", data2).await;
    let second = read_rows(&mut stream2, 2, 15).await;
    let mut all = first.clone();
    all.extend(second);
    assert_exactly_once(&all, 5);
    drop(stream2);
    drop(server);
}

/// Reconnect mid-commit with `FROM_SEQ/FROM_ORDINAL` across a server
/// restart: the already delivered prefix must not be re-emitted and the
/// remainder must arrive exactly once.
#[tokio::test]
async fn restart_mid_commit_from_ordinal() {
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

    // One multi-row INSERT = one commit seq with four ordered rows. (An
    // atomic COPY splits rows into TxChunk records at earlier seqs; a
    // subscriber resuming inside its TxCommit rebaselines instead, per
    // design §5.5 — so use a single Append record to test ordinal resume.)
    connect(addr)
        .await
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A'), \
             ('2026-12-11 10:00:01', 'B'), ('2026-12-11 10:00:02', 'C'), \
             ('2026-12-11 10:00:03', 'D')",
            &[],
        )
        .await
        .expect("multi-row insert");
    let first = read_rows(&mut stream, 1, 15).await;
    assert_eq!(first.len(), 1);
    let (seq, ordinal) = next_pos(&first);
    assert_eq!(ordinal, 1, "resume after the first row of the commit");
    assert_eq!(text_field(&first[0], 5), "A");
    drop(stream);
    drop(sub);
    drop(server);

    let (addr, server) = server_with(engine).await;
    let sub2 = connect(addr).await;
    let stmt2 = sub2
        .prepare(&format!(
            "COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE, FROM_SEQ {seq}, FROM_ORDINAL {ordinal})"
        ))
        .await
        .expect("prepare replay");
    let mut stream2 = Box::pin(sub2.copy_out(&stmt2).await.expect("copy_out 2"));
    let rest = read_rows(&mut stream2, 3, 15).await;
    assert_eq!(rest.len(), 3, "remainder of the commit replays");
    let mut all = first.clone();
    all.extend(rest);
    assert_exactly_once(&all, 4);
    assert_eq!(text_field(&all[1], 5), "B", "no re-delivery of row A");
    drop(stream2);
    drop(server);
}

/// Schema changes invalidate the feed with an in-band control row and a
/// clean end (design §6.5), never a silent layout-dependent stream.
#[tokio::test]
async fn alter_and_drop_mid_stream_end_cleanly() {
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
        .execute("ALTER TABLE trades ADD COLUMN qty LONG DEFAULT 7")
        .expect("alter");
    // One read window keeps the PGCOPY header: a fresh decoder per read
    // would drop the invalidation control row that follows the data row.
    let feed = read_rows(&mut stream, 2, 15).await;
    assert_eq!(feed.len(), 2, "INSERT row + ALTER invalidation row");
    assert_eq!(text_field(&feed[0], 2), "I");
    assert_eq!(
        text_field(&feed[1], 2),
        "X",
        "ALTER emits an invalidation control row"
    );
    assert!(
        text_field(&feed[1], 3).starts_with("invalidated:schema-change:"),
        "control payload names the invalidation: {}",
        text_field(&feed[1], 3)
    );
    drop(stream);
    drop(sub);

    let sub2 = connect(addr).await;
    let stmt2 = sub2
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare after alter");
    let mut stream2 = Box::pin(sub2.copy_out(&stmt2).await.expect("copy_out 2"));
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'B', 9)")
        .expect("insert after alter");
    engine.execute("DROP TABLE trades").expect("drop");
    let feed2 = read_rows(&mut stream2, 2, 15).await;
    assert_eq!(feed2.len(), 2, "INSERT row + DROP invalidation row");
    assert_eq!(text_field(&feed2[0], 2), "I");
    assert_eq!(
        text_field(&feed2[1], 2),
        "X",
        "DROP emits an invalidation control row"
    );
    drop(stream2);
    drop(server);
}

/// More commits than the in-memory hub ring can hold still reach a
/// disk subscription: its authoritative path is the WAL, so overflow of
/// the latency ring never loses or duplicates a row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_fallback_under_many_commits_no_dupes() {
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

    const N: usize = 600;
    let writer = connect(addr).await;
    let produce = tokio::spawn(async move {
        for i in 0..N {
            writer
                .execute(
                    &format!(
                        "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:{:02}', 'A')",
                        i / 60,
                        i % 60
                    ),
                    &[],
                )
                .await
                .expect("insert");
        }
    });
    let rows = read_rows(&mut stream, N, 60).await;
    produce.await.expect("producer");
    assert_exactly_once(&rows, N);
    drop(stream);
    drop(server);
}

/// A subscriber that attaches while a COPY is still open (its TxChunk WAL
/// records already landed, commit not yet written) must receive every row
/// once the commit arrives — no rows stranded in pre-attach chunks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribe_mid_copy_sees_all_rows_at_commit() {
    const N: usize = 1200;
    const CHUNK: usize = 500; // >2 chunks land before the subscriber attaches

    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    let (addr, server) = server_with_chunk(Arc::clone(&engine), CHUNK).await;

    // Send the first CHUNK*2 rows of the COPY, but do not commit it.
    let writer = connect(addr).await;
    let stmt_in = writer
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare in");
    let sink = writer.copy_in(&stmt_in).await.expect("copy_in");
    tokio::pin!(sink);
    let first_half = copy_payload('A', CHUNK * 2);
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(&first_half))
        .await
        .expect("send first half");

    // Attach mid-COPY.
    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare subscribe");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));

    // Finish the COPY: remaining rows + commit.
    let rest = copy_payload_range('A', CHUNK * 2, N);
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(&rest))
        .await
        .expect("send rest");
    sink.as_mut().finish().await.expect("finish");

    let mut dec = IncDecoder::new();
    let rows = pump(&mut stream, &mut dec, N, 60).await;
    assert_eq!(rows.len(), N, "mid-COPY attach still receives all rows");
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(i64_field(row, 1) as usize, i, "ordinal {i}");
        assert_eq!(text_field(row, 5), format!("A{i}"), "value {i}");
    }
    drop(stream);
    drop(sub);
    drop(server);
}

/// A committed COPY whose chunks are interleaved with ordinary INSERTs and
/// a second concurrent COPY must be streamed whole: each TxCommit re-reads
/// only its own txid's chunks while scanning backwards across other txs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_interleaved_with_inserts_and_concurrent_copy() {
    const M: usize = 800; // rows per COPY
    const INSERTS: usize = 50;
    const CHUNK: usize = 500;

    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    let (addr, server) = server_with_chunk(Arc::clone(&engine), CHUNK).await;

    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare subscribe");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));

    // COPY A: send rows (one chunk lands), keep it open.
    let writer_a = connect(addr).await;
    let stmt_a = writer_a
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare A");
    let sink_a = writer_a.copy_in(&stmt_a).await.expect("copy_in A");
    tokio::pin!(sink_a);
    let payload_a_head = copy_payload_range('A', 0, CHUNK);
    sink_a
        .as_mut()
        .send(bytes::Bytes::copy_from_slice(&payload_a_head))
        .await
        .expect("send A chunk");

    // Ordinary INSERTs interleave between the two copies.
    let writer_i = connect(addr).await;
    for i in 0..INSERTS {
        writer_i
            .execute(
                &format!("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'I{i}')"),
                &[],
            )
            .await
            .expect("insert");
    }

    // COPY B commits while A is still open.
    let writer_b = connect(addr).await;
    let payload_b = copy_payload('B', M);
    copy_in_chunked(&writer_b, "COPY trades FROM STDIN", &payload_b).await;

    // Finish COPY A last (its chunks are the earliest seqs).
    let payload_a_tail = copy_payload_range('A', CHUNK, M);
    sink_a
        .as_mut()
        .send(bytes::Bytes::copy_from_slice(&payload_a_tail))
        .await
        .expect("send A rest");
    sink_a.as_mut().finish().await.expect("finish A");

    let want = M * 2 + INSERTS;
    let mut dec = IncDecoder::new();
    let rows = pump(&mut stream, &mut dec, want, 90).await;
    assert_eq!(rows.len(), want, "interleaved rows all delivered");
    let mut syms = std::collections::HashSet::new();
    for row in &rows {
        assert_eq!(text_field(row, 2), "I", "only data rows");
        assert!(syms.insert(text_field(row, 5)), "no duplicate sym");
    }
    for i in 0..M {
        assert!(syms.contains(&format!("A{i}")), "COPY A row {i}");
        assert!(syms.contains(&format!("B{i}")), "COPY B row {i}");
    }
    for i in 0..INSERTS {
        assert!(syms.contains(&format!("I{i}")), "INSERT row {i}");
    }
    drop(stream);
    drop(sub);
    drop(server);
}

/// Reconnecting inside a committed COPY across a server restart must resume
/// at the durable ordinal with no re-delivery and no gap.
#[tokio::test]
async fn restart_inside_copy_commit_resumes_exactly() {
    const N: usize = 2000;

    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    let (addr, server) = server_with_chunk(Arc::clone(&engine), 500).await;
    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));

    let payload = copy_payload('R', N);
    copy_in_chunked(&connect(addr).await, "COPY trades FROM STDIN", &payload).await;
    let first = pump(&mut stream, &mut IncDecoder::new(), 100, 30).await;
    assert_eq!(first.len(), 100);
    let (seq, ordinal) = next_pos(&first);
    assert_eq!(ordinal, 100, "resume inside the COPY commit");
    drop(stream);
    drop(sub);
    drop(server);

    // Restart the listener over the same engine/WAL.
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub2 = connect(addr).await;
    let stmt2 = sub2
        .prepare(&format!(
            "COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE, \
             FROM_SEQ {seq}, FROM_ORDINAL {ordinal})"
        ))
        .await
        .expect("prepare resume");
    let mut stream2 = Box::pin(sub2.copy_out(&stmt2).await.expect("copy_out resume"));
    let rest = pump(&mut stream2, &mut IncDecoder::new(), N - 100, 60).await;
    assert_eq!(rest.len(), N - 100, "remainder of the COPY replays");
    for (j, row) in rest.iter().enumerate() {
        let expect = 100 + j;
        assert_eq!(i64_field(row, 1) as usize, expect, "no duplicate/gap");
        assert_eq!(text_field(row, 5), format!("R{expect}"), "correct value");
    }
    drop(stream2);
    drop(sub2);
    drop(server);
}

/// A COPY whose chunk records were compacted away while the commit marker
/// remains must fail with a clear error — never a clean, short COPY that
/// silently drops the transaction's rows.
#[tokio::test]
async fn compacted_copy_chunks_fail_clearly() {
    use esuyo_tsdb::RecordKind;

    let dir = tempfile::tempdir().expect("tempdir");
    let rcfg = ReplConfig {
        node_id: "pubsub-compacted-chunks".to_string(),
        initial_role: Some(Role::Leader),
        wal_sync: WalSync::Always,
        wal_segment_bytes: 256,
        ..Default::default()
    };
    let state = ReplState::new(dir.path().to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("engine"),
    );
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    let (addr, server) = server_with_chunk(Arc::clone(&engine), 10).await;
    let payload = copy_payload('C', 50);
    copy_in_chunked(&connect(addr).await, "COPY trades FROM STDIN", &payload).await;
    drop(server);

    // Find the TxCommit seq and compact away everything before it (the
    // chunk records), leaving the commit marker in the active segment.
    let wal = state.wal().expect("wal");
    let (first, last) = (wal.first_seq(), wal.last_seq());
    let mut commit_seq = None;
    for seq in first..=last {
        if let Some(r) = wal.read_at(seq).expect("read wal") {
            if matches!(r.kind, RecordKind::TxCommit { .. }) {
                commit_seq = Some(seq);
            }
        }
    }
    let commit_seq = commit_seq.expect("commit record in WAL");
    wal.compact_before(commit_seq).expect("compact chunks");
    assert!(wal.first_seq() >= commit_seq, "chunks are gone");
    drop(wal);

    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let stmt = sub
        .prepare(&format!(
            "COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE, \
             FROM_SEQ {}, FROM_ORDINAL 0)",
            commit_seq - 1
        ))
        .await
        .expect("prepare resume");
    match sub.copy_out(&stmt).await {
        Err(e) => {
            let msg = e
                .as_db_error()
                .map(|d| d.message().to_string())
                .unwrap_or_else(|| format!("{e:?}"));
            assert!(
                msg.contains("rebaseline") || msg.contains("retention") || msg.contains("chunk"),
                "clear missing-chunk error: {msg}"
            );
        }
        Ok(stream) => {
            // The feed must error, not end cleanly with a short commit.
            let mut stream = Box::pin(stream);
            let outcome = timeout(Duration::from_secs(15), async {
                loop {
                    match stream.as_mut().next().await {
                        Some(Err(e)) => return Err(e),
                        Some(Ok(_)) => continue,
                        None => return Ok(()),
                    }
                }
            })
            .await
            .expect("compacted-chunk stream hung");
            assert!(
                outcome.is_err(),
                "compacted chunks must error, not end cleanly"
            );
        }
    }
    drop(server);
}

/// A COPY larger than any internal stitch/batch cap must stream every row
/// with contiguous ordinals, and a reconnect at ANY ordinal inside that
/// single transaction must resume exactly — no silent truncation at 1M and
/// no re-delivery of the already-accepted prefix.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn big_copy_streams_all_rows_and_resumes_at_any_ordinal() {
    const N: u64 = 1_000_100; // strictly greater than the old 1,000,000 cap
    const RESUME_AT: [u64; 3] = [1, 500_000, 999_000];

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
        .expect("prepare subscribe");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));

    // One atomic COPY: chunked into several TxChunk WAL records (100k rows
    // each) but a single TxCommit with N ordered rows.
    let mut payload = Vec::with_capacity((N as usize) * 28);
    for i in 0..N {
        payload.extend_from_slice(format!("2026-12-11 10:00:00\tS{i}\n").as_bytes());
    }
    let writer = connect(addr).await;
    copy_in_chunked(&writer, "COPY trades FROM STDIN", &payload).await;

    // Verify every ordinal 0..N-1 exactly once with its original value.
    let mut dec = IncDecoder::new();
    let mut seen = 0u64;
    let mut commit_seq = 0u64;
    timeout(Duration::from_secs(300), async {
        while seen < N {
            match stream.as_mut().next().await {
                Some(Ok(c)) => {
                    dec.push(&c);
                    for row in dec.take_rows() {
                        assert_eq!(text_field(&row, 2), "I", "only data rows");
                        let seq = i64_field(&row, 0) as u64;
                        let ord = i64_field(&row, 1) as u64;
                        if commit_seq == 0 {
                            commit_seq = seq;
                        }
                        assert_eq!(seq, commit_seq, "one commit seq per COPY");
                        assert_eq!(ord, seen, "ordinals must be contiguous, no cap");
                        assert_eq!(text_field(&row, 5), format!("S{ord}"), "row value");
                        seen += 1;
                    }
                }
                Some(Err(e)) => panic!("copy out stream error: {e}"),
                None => break,
            }
        }
    })
    .await
    .expect("big COPY timed out");
    assert_eq!(seen, N, "every row of the >1M-row COPY was delivered");
    drop(stream);
    drop(sub);

    // Resume inside the commit at several ordinals, including a chunk
    // boundary (500,000) and the very first row (1).
    for &ord in &RESUME_AT {
        let sub2 = connect(addr).await;
        let stmt2 = sub2
            .prepare(&format!(
                "COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE, \
                 FROM_SEQ {commit_seq}, FROM_ORDINAL {ord})"
            ))
            .await
            .expect("prepare resume");
        let mut stream2 = Box::pin(sub2.copy_out(&stmt2).await.expect("copy_out resume"));
        let mut dec2 = IncDecoder::new();
        let rows = pump(&mut stream2, &mut dec2, 3, 120).await;
        assert_eq!(rows.len(), 3, "resume at ordinal {ord}");
        for (j, row) in rows.iter().enumerate() {
            let expect_ord = ord + j as u64;
            assert_eq!(i64_field(row, 0) as u64, commit_seq, "same commit");
            assert_eq!(i64_field(row, 1) as u64, expect_ord, "resume ordinal");
            assert_eq!(
                text_field(row, 5),
                format!("S{expect_ord}"),
                "no re-delivery / skip"
            );
        }
        drop(stream2);
        drop(sub2);
    }
    drop(server);
}

/// GUID columns travel through both feeds (WAL replay and in-memory
/// live rows) as 16 raw bytes, with a null GUID sent as SQL NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uuid_column_is_delivered() {
    const ID: &str = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    let dir = tempfile::tempdir().expect("tempdir");
    let (disk, _repl) = disk_engine(dir.path());
    for engine in [disk, Arc::new(Engine::in_memory())] {
        engine
            .execute("CREATE TABLE ids (ts TIMESTAMP, id UUID)")
            .expect("create");
        let (addr, server) = server_with(Arc::clone(&engine)).await;
        let sub = connect(addr).await;
        let stmt = sub
            .prepare("COPY ids TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
            .await
            .expect("prepare");
        let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));
        engine
            .execute(&format!(
                "INSERT INTO ids VALUES ('2026-12-11 10:00:00', '{ID}'), \
                 ('2026-12-11 10:00:01', NULL)"
            ))
            .expect("insert");
        let rows = read_rows(&mut stream, 2, 15).await;
        assert_eq!(rows.len(), 2);
        let want: Vec<u8> = (0..32)
            .step_by(2)
            .map(|i| u8::from_str_radix(&ID.replace('-', "")[i..i + 2], 16).expect("hex"))
            .collect();
        let last = rows[0].len() - 1;
        assert_eq!(rows[0][last], Some(want));
        assert_eq!(rows[1][last], None);
        drop(stream);
        drop(server);
    }
}

/// Regression (bg-seal × pub/sub merge): a LIVE resubscribe after an
/// ALTER must start at the new handle's publish horizon, not replay
/// the retained WAL. The pre-merge code seeded the swapped handle's
/// `publish_seq` at 0, so the producer re-delivered the pre-alter row
/// and then ended at the (already passed) alter record — the old
/// `alter_and_drop_mid_stream_end_cleanly` assertions (kinds only)
/// passed vacuously on exactly that wrong feed.
#[tokio::test]
async fn live_subscribe_after_alter_receives_only_post_alter_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A')")
        .expect("pre-alter insert");
    engine
        .execute("ALTER TABLE trades ADD COLUMN qty LONG DEFAULT 7")
        .expect("alter");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'B', 9)")
        .expect("insert B");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:02', 'C', 10)")
        .expect("insert C");
    let rows = read_rows(&mut stream, 2, 15).await;
    assert_eq!(rows.len(), 2, "only the two post-alter rows");
    assert_eq!(text_field(&rows[0], 2), "I");
    assert_eq!(
        text_field(&rows[0], 5),
        "B",
        "LIVE after ALTER must not replay pre-alter history"
    );
    assert_eq!(text_field(&rows[1], 5), "C");
    drop(stream);
    drop(server);
}

/// Regression: a LIVE subscribe after an engine restart that
/// replays nothing (checkpointed at the WAL head) must not replay
/// retained history. The fresh handles' `publish_seq` starts at 0;
/// the LIVE cursor floors at `applied_seq`.
#[tokio::test]
async fn live_subscribe_after_engine_restart_skips_history() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let (engine, repl) = disk_engine(dir.path());
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
            .expect("create");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A')")
            .expect("insert A");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'B')")
            .expect("insert B");
        // A DeleteCommit checkpoints applied_seq at the head, so the
        // reopen below replays no appends and cannot republish them.
        engine
            .execute("DELETE FROM trades WHERE sym = 'B'")
            .expect("delete");
        drop(engine);
        drop(repl);
    }
    let (engine, _repl) = disk_engine(dir.path());
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:02', 'C')")
        .expect("insert C after restart");
    let rows = read_rows(&mut stream, 1, 15).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(text_field(&rows[0], 2), "I");
    assert_eq!(
        text_field(&rows[0], 5),
        "C",
        "LIVE after restart must deliver only new rows, not retained history"
    );
    drop(stream);
    drop(server);
}

/// An explicit `FROM_SEQ s, FROM_ORDINAL 0` is the documented cursor for
/// "resume at the first row of commit s" (PUBSUB §4.2/§4.3). Internally the
/// producer writes `(s, 0)` to mean "s fully consumed", so without a separate
/// flag it starts at s+1 and silently drops the whole commit — exactly the
/// one-batch gap the soak found. The first row of `s` must be delivered.
#[tokio::test]
async fn explicit_from_ordinal_zero_delivers_the_first_row_of_the_commit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, repl) = disk_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A')")
        .expect("insert A");
    let seq_a = repl.wal().expect("wal").last_seq();
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'B')")
        .expect("insert B");

    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let stmt = sub
        .prepare(&format!(
            "COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE, \
             FROM_SEQ {seq_a}, FROM_ORDINAL 0)"
        ))
        .await
        .expect("prepare explicit ordinal-0 resume");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));
    let rows = read_rows(&mut stream, 2, 15).await;
    let syms: Vec<String> = rows.iter().map(|r| text_field(r, 5)).collect();
    assert_eq!(
        syms,
        vec!["A".to_string(), "B".to_string()],
        "FROM_ORDINAL 0 must deliver the first row of its own commit, not skip it"
    );
    drop(stream);
    drop(server);
}

/// Regression: in-memory (live-only) subscriptions have no WAL
/// records to carry an invalidation. An ALTER swaps the handle and
/// feeds into the old hub stop; the producer must notice the swap
/// itself and end the feed with an X control row instead of hanging
/// forever (no rows, no end).
#[tokio::test]
async fn in_memory_subscription_ends_on_alter() {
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
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A')")
        .expect("insert");
    engine
        .execute("ALTER TABLE trades ADD COLUMN qty LONG DEFAULT 7")
        .expect("alter");
    let rows = read_rows(&mut stream, 2, 15).await;
    assert_eq!(
        rows.len(),
        2,
        "INSERT row + invalidation control row (feed must not hang)"
    );
    assert_eq!(text_field(&rows[0], 2), "I");
    assert_eq!(text_field(&rows[1], 2), "X", "ALTER invalidates the feed");
    assert!(
        text_field(&rows[1], 3).starts_with("invalidated:schema-change:"),
        "payload: {}",
        text_field(&rows[1], 3)
    );
    let tail = timeout(Duration::from_secs(5), stream.as_mut().next()).await;
    assert!(
        matches!(tail, Ok(None)),
        "stream must end after the invalidation row, got {tail:?}"
    );
    drop(stream);

    // Phase 2: DROP takes a different code path (the handle is
    // removed, not retired) — the producer must still conclude.
    let sub2 = connect(addr).await;
    let stmt2 = sub2
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare 2");
    let mut stream2 = Box::pin(sub2.copy_out(&stmt2).await.expect("copy_out 2"));
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'B', 8)")
        .expect("insert after alter");
    engine.execute("DROP TABLE trades").expect("drop");
    let rows2 = read_rows(&mut stream2, 2, 15).await;
    assert_eq!(rows2.len(), 2, "INSERT row + DROP invalidation row");
    assert_eq!(text_field(&rows2[0], 2), "I");
    assert_eq!(text_field(&rows2[0], 5), "B");
    assert_eq!(text_field(&rows2[1], 2), "X", "DROP invalidates the feed");
    drop(stream2);
    drop(server);
}

/// Bg-seal × pub/sub: a day-rollover background seal publishing
/// mid-feed (with a late-row tail merge) and a DELETE right after
/// must neither invalidate, duplicate nor drop subscription rows:
/// the feed is WAL-seq ordered, the seal is not a data commit, and
/// the DELETE arrives as the usual layout-independent D control.
#[cfg(feature = "fault-inject")]
#[tokio::test]
async fn seal_rollover_and_delete_during_subscription() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create clustered");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));
    engine
        .execute(
            "INSERT INTO trades VALUES ('2026-12-10 10:00:00', 'AAA', 1.0), \
             ('2026-12-10 10:00:01', 'BBB', 2.0)",
        )
        .expect("seed day 10");
    // Park the worker after the day-10 build, before publish, so the
    // late-row inserts below deterministically land in the tail.
    esuyo_tsdb::bg_seal::set_pause(2);
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'CCC', 3.0)")
        .expect("rollover insert");
    assert!(
        esuyo_tsdb::bg_seal::wait_pause(2, Duration::from_secs(10)),
        "bg build must park before publish"
    );
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-10 11:00:00', 'LATE', 4.0)")
        .expect("late day-10 row during build");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'DDD', 5.0)")
        .expect("day-11 row during build");
    esuyo_tsdb::bg_seal::release_pause();
    esuyo_tsdb::bg_seal::wait_all_settled(dir.path());
    engine
        .execute("DELETE FROM trades WHERE sym = 'AAA'")
        .expect("delete after seal settle");
    let rows = read_rows(&mut stream, 6, 20).await;
    esuyo_tsdb::bg_seal::release_pause();
    assert_eq!(rows.len(), 6, "5 inserted rows + 1 DELETE control row");
    // Exactly-once positions (the shared helper rejects the trailing
    // D control row, so check ordering/duplication directly here).
    let positions: Vec<(u64, u64)> = rows
        .iter()
        .map(|r| (i64_field(r, 0) as u64, i64_field(r, 1) as u64))
        .collect();
    for pair in positions.windows(2) {
        assert!(pair[0] < pair[1], "feed must be strictly ordered: {pair:?}");
    }
    let mut sorted = positions.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), 6, "every row exactly once");
    let syms: Vec<String> = rows[..5].iter().map(|r| text_field(r, 5)).collect();
    assert_eq!(
        syms,
        vec!["AAA", "BBB", "CCC", "LATE", "DDD"],
        "seal publish must not lose, duplicate or reorder committed rows"
    );
    for r in &rows[..5] {
        assert_eq!(text_field(r, 2), "I", "seal must not invalidate the feed");
    }
    assert_eq!(text_field(&rows[5], 2), "D", "DELETE control row");
    assert!(
        text_field(&rows[5], 3).starts_with("rebase:trades:"),
        "payload: {}",
        text_field(&rows[5], 3)
    );
    drop(stream);
    drop(server);
}
