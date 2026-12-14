//! INSERT-throughput regression for live subscriptions (PUBSUB design §11).
//!
//! The feed is off the write path: a subscriber that never drains its
//! bounded channel must not slow a publisher. This test measures a baseline
//! batch and the same batch with a stalled subscriber attached, prints both
//! rates, and asserts only a loose bound so it is stable under CI noise.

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

    // Baseline: no subscribers attached.
    let t0 = Instant::now();
    insert_batch(&writer, "base", 0).await;
    let base = t0.elapsed();

    // Attach a live subscriber that deliberately never reads the stream.
    // Its channel fills; the publisher must keep committing at full speed.
    let stalled = connect(port).await;
    let stmt = stalled
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare");
    let _stream = stalled.copy_out(&stmt).await.expect("copy_out");
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    let t1 = Instant::now();
    insert_batch(&writer, "sub", ROWS).await;
    let with_sub = t1.elapsed();

    let base_rps = ROWS as f64 / base.as_secs_f64();
    let sub_rps = ROWS as f64 / with_sub.as_secs_f64();
    eprintln!(
        "INSERT throughput: baseline {base_rps:.0} rows/s, stalled subscriber {sub_rps:.0} rows/s"
    );

    // A subscriber must not impose more than ~2.5x slowdown. Debugging builds
    // and fsync noise make a tighter bound flaky; the key claim is that the
    // feed never blocks the write path at all.
    assert!(
        with_sub.as_secs_f64() <= base.as_secs_f64() * 2.5 + 0.5,
        "subscriber stalled writers: base={base:?} with_sub={with_sub:?}"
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
    eprintln!("live delivery throughput: {rps:.0} rows/s ({N} rows in {delivery:?})");
    assert_eq!(decode_rows(&buf), N + 1, "every row delivered");
    assert!(
        rps > 50.0,
        "delivery throughput unexpectedly low: {rps:.0}/s"
    );
    drop(stream);
    drop(server);
}

/// A subscriber that never reads must not change INSERT throughput,
/// whether there are zero, one or ten of them (writer path is off-feed).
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

    let timed = |tag: &'static str| {
        let writer = &writer;
        async move {
            let t = Instant::now();
            insert_batch(writer, tag, 0).await;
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
        "INSERT throughput: 0 subs {:.0}/s, 1 stalled {:.0}/s, 10 stalled {:.0}/s",
        rps(base),
        rps(with_one),
        rps(with_ten)
    );
    assert!(
        with_one <= base * 3 + Duration::from_millis(500),
        "one stalled subscriber slowed writers: base={base:?} with={with_one:?}"
    );
    assert!(
        with_ten <= base * 4 + Duration::from_secs(1),
        "ten stalled subscribers slowed writers: base={base:?} with={with_ten:?}"
    );
    drop(server);
}
