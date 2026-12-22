//! INSERT-throughput regression for live subscriptions (PUBSUB design §11).
//!
//! The feed is off the write path: a subscriber that never drains its
//! bounded channel must not block a publisher. Determinism (#244):
//! the old version compared the wall-clock durations of two timed
//! batches (`with_sub <= base*2.5+0.5s`, `base*3+500ms` / `base*4+1s`)
//! — two timing samples that are not ordered on a loaded host. The
//! replacement asserts the functional contract from state: with a
//! stalled subscriber attached (its stream held unread, so its
//! bounded channel fills and its producer parks/lags), a full
//! insert batch still *completes* (60 s anti-hang timeout — a
//! writer coupled to the feed would deadlock there, not merely
//! slow down) and every row lands in the table. Rates are still
//! printed for the manual benchmark (`--ignored` runs are the
//! place for ratio claims; see the report for #244), but no
//! elapsed-time ratio is asserted in the normal suite.

#![cfg(feature = "server")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig};
use esuyo_tsdb::{Engine, EngineOptions, ReplConfig, ReplState, Role, WalSync};
use futures::{SinkExt, StreamExt};
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls};

fn engine(root: &std::path::Path) -> Arc<Engine> {
    let rcfg = ReplConfig {
        node_id: "pubsub-throughput".to_string(),
        initial_role: Some(Role::Leader),
        wal_sync: WalSync::Always,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    Arc::new(
        Engine::open_with_options(
            root,
            EngineOptions {
                replication: Some(state),
                ..Default::default()
            },
        )
        .expect("open engine"),
    )
}

async fn server(engine: Arc<Engine>) -> (u16, esuyo_tsdb::pg::ServerHandle) {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let handle = start(engine, cfg).await.expect("start server");
    (handle.local_addr().port(), handle)
}

async fn connect(port: u16) -> Client {
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        NoTls,
    )
    .await
    .expect("connect");
    tokio::spawn(async move { conn.await.expect("conn task") });
    client
}

const ROWS: usize = 300;

async fn insert_batch(client: &Client, tag: &str, start: usize) {
    for i in start..start + ROWS {
        client
            .execute(
                &format!("INSERT INTO trades VALUES ('2026-12-11 10:00:00', '{tag}', {i}.5, {i})"),
                &[],
            )
            .await
            .expect("insert");
    }
}

#[tokio::test]
async fn stalled_subscriber_does_not_stall_writers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let eng = engine(dir.path());
    eng.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    let (port, server) = server(Arc::clone(&eng)).await;
    let writer = connect(port).await;

    // Baseline: no subscribers attached. Correctness only: the
    // batch completes and its rows land (rate printed, not asserted).
    let t0 = Instant::now();
    insert_batch(&writer, "base", 0).await;
    let base = t0.elapsed();

    // Attach a live subscriber that deliberately never reads the stream.
    // Its bounded channel fills and its producer parks on the full
    // channel (or takes the lagged cutoff); the publisher is off
    // that path and must keep committing. The 20 ms settle only
    // gives the producer a chance to attach — the assertions below
    // hold whether or not it has filled the channel yet, because
    // they never depend on elapsed time.
    let stalled = connect(port).await;
    let stmt = stalled
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let _stream = stalled.copy_out(&stmt).await.expect("copy_out");
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    let t1 = Instant::now();
    // Anti-hang timeout only: completion while the subscriber is
    // stalled is the contract (a feed-coupled writer would park
    // forever behind the full channel, not finish slowly).
    timeout(Duration::from_secs(60), insert_batch(&writer, "sub", ROWS))
        .await
        .expect("insert batch never completed behind a stalled subscriber (60s anti-hang)");
    let with_sub = t1.elapsed();

    let base_rps = ROWS as f64 / base.as_secs_f64();
    let sub_rps = ROWS as f64 / with_sub.as_secs_f64();
    eprintln!(
        "INSERT throughput (informational, not asserted): baseline {base_rps:.0} rows/s, stalled subscriber {sub_rps:.0} rows/s"
    );

    // Every acknowledged row landed, subscriber or not (N=600).
    let count_row = writer
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count trades");
    let count: i64 = count_row.get(0);
    assert_eq!(
        count,
        2 * ROWS as i64,
        "rows lost with a stalled subscriber attached"
    );
    drop(server);
}

/// Count complete PGCOPY rows in accumulated binary CopyData bytes.
fn decode_rows(buf: &[u8]) -> usize {
    if buf.len() < 19 {
        return 0;
    }
    let mut pos = 19;
    let mut rows = 0;
    while pos + 2 <= buf.len() {
        let nf = i16::from_be_bytes([buf[pos], buf[pos + 1]]);
        pos += 2;
        if nf <= 0 {
            break;
        }
        for _ in 0..nf {
            if pos + 4 > buf.len() {
                return rows;
            }
            let len = i32::from_be_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]);
            pos += 4;
            if len < 0 {
                continue;
            }
            pos += len as usize;
            if pos > buf.len() {
                return rows;
            }
        }
        rows += 1;
    }
    rows
}

/// Measure live delivery latency (commit → first CopyData) and bulk
/// delivery throughput with rows-per-CopyData batching enabled.
#[tokio::test]
async fn delivery_latency_and_throughput() {
    let dir = tempfile::tempdir().expect("tempdir");
    let eng = engine(dir.path());
    eng.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    let (port, server) = server(Arc::clone(&eng)).await;
    let writer = connect(port).await;
    let sub = connect(port).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out"));

    // Latency: a single committed row must reach the client promptly,
    // not sit buffered until a batch fills or the COPY ends.
    let t0 = Instant::now();
    writer
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A', 1.5, 1)",
            &[],
        )
        .await
        .expect("insert");
    let mut buf = Vec::new();
    timeout(Duration::from_secs(10), async {
        while decode_rows(&buf) < 1 {
            match stream.as_mut().next().await {
                Some(Ok(c)) => buf.extend_from_slice(&c),
                Some(Err(e)) => panic!("copy stream error: {e}"),
                None => break,
            }
        }
    })
    .await
    .expect("single row never delivered (latency)");
    let latency = t0.elapsed();
    eprintln!("live delivery latency (one row): {latency:?}");

    // Throughput: many rows in one commit arrive in bounded CopyData frames.
    const N: usize = 600;
    let mut payload = String::new();
    for i in 0..N {
        payload.push_str(&format!(
            "2026-12-11 10:00:{:02}\tA\t{}\t{}\n",
            i % 60,
            i as f64,
            i
        ));
    }
    let t1 = Instant::now();
    let stmt_in = writer
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = writer.copy_in(&stmt_in).await.expect("copy_in");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from(payload))
        .await
        .expect("send rows");
    sink.as_mut().finish().await.expect("finish copy");
    timeout(Duration::from_secs(60), async {
        while decode_rows(&buf) < N + 1 {
            match stream.as_mut().next().await {
                Some(Ok(c)) => buf.extend_from_slice(&c),
                Some(Err(e)) => panic!("copy stream error: {e}"),
                None => break,
            }
        }
    })
    .await
    .expect("bulk rows never delivered");
    let delivery = t1.elapsed();
    let rps = N as f64 / delivery.as_secs_f64();
    // Informational only (#244): the asserted contract is that
    // every row is delivered (state), under the anti-hang timeouts
    // above — not a rows/s floor, which is a benchmark claim.
    eprintln!(
        "live delivery throughput (informational): {rps:.0} rows/s ({N} rows in {delivery:?})"
    );
    assert_eq!(decode_rows(&buf), N + 1, "every row delivered");
    drop(stream);
    drop(server);
}

/// A subscriber that never reads must not block INSERTs, whether
/// there are zero, one or ten of them (writer path is off-feed).
/// Determinism (#244): no duration ratios — each batch must
/// *complete* (60 s anti-hang) with its stalled subscribers
/// attached and every row must land (state/count assertions).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn insert_throughput_with_0_1_10_subscribers() {
    struct Stalled {
        _client: Client,
        _stream: tokio_postgres::CopyOutStream,
    }
    async fn stalled(port: u16) -> Stalled {
        let client = connect(port).await;
        let stmt = client
            .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
            .await
            .expect("prepare");
        let stream = client.copy_out(&stmt).await.expect("copy_out");
        Stalled {
            _client: client,
            _stream: stream,
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let eng = engine(dir.path());
    eng.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create");
    let (port, server) = server(Arc::clone(&eng)).await;
    let writer = connect(port).await;

    // Each phase: batch must complete (60 s anti-hang) with the
    // stalled subscribers attached; durations are printed only.
    let timed = |tag: &'static str| {
        let writer = &writer;
        async move {
            let t = Instant::now();
            timeout(Duration::from_secs(60), insert_batch(writer, tag, 0))
                .await
                .expect("insert batch blocked behind stalled subscribers (60s anti-hang)");
            t.elapsed()
        }
    };

    let base = timed("base").await;
    let one_sub = stalled(port).await;
    let with_one = timed("one").await;
    drop(one_sub);

    let mut many = Vec::new();
    for _ in 0..10 {
        many.push(stalled(port).await);
    }
    let with_ten = timed("ten").await;
    drop(many);

    let rps = |d: std::time::Duration| ROWS as f64 / d.as_secs_f64();
    eprintln!(
        "INSERT throughput (informational, not asserted): 0 subs {:.0}/s, 1 stalled {:.0}/s, 10 stalled {:.0}/s",
        rps(base),
        rps(with_one),
        rps(with_ten)
    );

    // Every acknowledged row landed across all three phases (N=900).
    let count_row = writer
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count trades");
    let count: i64 = count_row.get(0);
    assert_eq!(
        count,
        3 * ROWS as i64,
        "rows lost with stalled subscribers attached"
    );
    drop(server);
}
