//! Pub/sub hostile-replay stress tests (contract audit):
//!
//! * every committed row delivered exactly once, in commit order, from
//!   any resume position — or a clear error, never a silent hole;
//! * bool `false` and scaled numerics decode faithfully;
//! * symbol filters are applied from the planned WHERE only;
//! * live-only (no-WAL) engines stream INSERT / COPY / DELETE / ALTER
//!   ticks, including mid-tick resumes;
//! * a resume cursor from a dropped-and-recreated generation errors;
//! * received rows are compared against the expected table contents
//!   across repeated disconnect / reconnect cycles.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{Engine, EngineOptions, ReplConfig, ReplState, Role, WalSync};
use futures::{SinkExt, StreamExt};
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls};

fn disk_wal_engine(root: &std::path::Path) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: "pubsub-stress".to_string(),
        initial_role: Some(Role::Leader),
        wal_sync: WalSync::Always,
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

type CopyStream = std::pin::Pin<Box<tokio_postgres::CopyOutStream>>;

/// Text-format COPY line accumulator: chunks may split anywhere.
#[derive(Default)]
struct Lines {
    buf: String,
    ready: std::collections::VecDeque<Vec<String>>,
}

impl Lines {
    fn push(&mut self, bytes: &[u8]) {
        self.buf.push_str(&String::from_utf8_lossy(bytes));
        while let Some(nl) = self.buf.find('\n') {
            let line: String = self.buf.drain(..=nl).collect();
            let line = line.trim_end_matches(['\n', '\r']);
            if line.is_empty() || line.starts_with("PGCOPY") {
                continue;
            }
            self.ready
                .push_back(line.split('\t').map(|s| s.to_string()).collect());
        }
    }
    fn take(&mut self, want: usize) -> Vec<Vec<String>> {
        self.ready.drain(..want.min(self.ready.len())).collect()
    }
    fn len(&self) -> usize {
        self.ready.len()
    }
}

async fn read_lines(
    stream: &mut CopyStream,
    acc: &mut Lines,
    want: usize,
    secs: u64,
) -> Vec<Vec<String>> {
    let fut = async {
        while acc.len() < want {
            match stream.as_mut().next().await {
                Some(Ok(c)) => acc.push(&c),
                Some(Err(e)) => panic!("copy out stream error: {e}"),
                None => break,
            }
        }
    };
    let _ = timeout(Duration::from_secs(secs), fut).await;
    acc.take(want)
}

/// Read until the stream errors or ends; return the error text ("" on clean end).
async fn read_error_or_end(stream: &mut CopyStream, acc: &mut Lines, secs: u64) -> String {
    let fut = async {
        loop {
            match stream.as_mut().next().await {
                Some(Ok(c)) => acc.push(&c),
                Some(Err(e)) => {
                    let db = e.as_db_error();
                    return db
                        .map(|d| d.message().to_string())
                        .unwrap_or_else(|| format!("{e:?}"));
                }
                None => return String::new(),
            }
        }
    };
    timeout(Duration::from_secs(secs), fut)
        .await
        .unwrap_or_else(|_| "TIMEOUT".to_string())
}

fn seq_of(row: &[String]) -> u64 {
    row[0].parse().expect("seq")
}
fn ord_of(row: &[String]) -> u64 {
    row[1].parse().expect("ordinal")
}
fn next_pos(rows: &[Vec<String>]) -> (u64, u64) {
    let last = rows.last().expect("at least one row");
    (seq_of(last), ord_of(last) + 1)
}

/// `copy_out` with the process-global producer-permit shortage
/// retried briefly (#417): dropped producers linger until their next
/// flush, so under parallel load a subscribe can transiently see
/// "too many concurrent subscriptions" even though the subscribe
/// itself is valid. Only that one transient message is retried;
/// every other error (e.g. a generation mismatch) returns at once,
/// so callers asserting on a specific error still see exactly it.
async fn copy_out_retry_too_many(
    client: &Client,
    stmt: &tokio_postgres::Statement,
) -> Result<CopyStream, tokio_postgres::Error> {
    let mut waited = Duration::ZERO;
    loop {
        match client.copy_out(stmt).await {
            Ok(s) => return Ok(Box::pin(s)),
            Err(e)
                if e.as_db_error()
                    .is_some_and(|d| d.message().contains("too many concurrent"))
                    && waited < Duration::from_secs(60) =>
            {
                waited += Duration::from_millis(100);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

async fn subscribe_from(client: &Client, sql: &str) -> CopyStream {
    let stmt = client.prepare(sql).await.expect("prepare subscribe");
    match copy_out_retry_too_many(client, &stmt).await {
        Ok(s) => s,
        Err(e) => panic!("copy_out: {e:?}"),
    }
}

async fn copy_in(client: &Client, sql: &str, payload: &[u8]) {
    let stmt = client.prepare(sql).await.expect("prepare copy in");
    let sink = client.copy_in(&stmt).await.expect("copy_in");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(payload))
        .await
        .expect("send copy rows");
    sink.as_mut().finish().await.expect("copy finish");
}

#[tokio::test]
async fn wal_bool_numeric_filter_and_resume_validation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_wal_engine(dir.path());
    engine
        .execute(
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, flag BOOLEAN, \
             amt NUMERIC(10,2), big NUMERIC(38,4))",
        )
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    // No spaces around '=' on purpose: filters come from the planned
    // expression, not raw text.
    let mut stream = subscribe_from(
        &sub,
        "COPY (SELECT ts, sym, flag, amt, big FROM t WHERE sym='A') TO STDOUT \
         WITH (SUBSCRIBE, FROM_SEQ 0, FROM_ORDINAL 0)",
    )
    .await;
    let mut acc = Lines::default();

    // One commit: false bool + scaled numerics must survive the WAL decode.
    engine
        .execute(
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 'A', false, 12.34, -1.5), \
             ('2026-12-11 10:00:01', 'B', true, 99.99, 2.25), \
             ('2026-12-11 10:00:02', 'A', true, 0.10, 3.14159)",
        )
        .expect("insert");
    let rows = read_lines(&mut stream, &mut acc, 2, 15).await;
    assert_eq!(rows.len(), 2, "only sym='A' rows delivered: {rows:?}");
    assert_eq!(rows[0][2], "I");
    assert_eq!(seq_of(&rows[0]), seq_of(&rows[1]));
    assert_eq!(
        (ord_of(&rows[0]), ord_of(&rows[1])),
        (0, 2),
        "filtered row keeps its ordinal"
    );
    // flag is field 6 (ts=4, sym=5, flag=6, amt=7, big=8)
    assert_eq!(
        rows[0][6], "f",
        "false bool must not decode as NULL: {rows:?}"
    );
    assert_eq!(rows[0][7], "12.34", "NUMERIC(10,2) scale preserved");
    assert_eq!(rows[1][6], "t");
    assert_eq!(rows[1][7], "0.10");
    assert!(
        rows[0][8] == "-1.5000" && rows[1][8] == "3.1416",
        "NUMERIC(38,4) tier-16 scale preserved (3.14159 rounds to scale 4): {rows:?}"
    );
    let (seq, ordinal) = next_pos(&rows);
    assert_eq!(ordinal, 3);
    drop(stream);
    drop(sub);

    // Resume ordinal beyond the commit's row count: clear error, no hole.
    let sub2 = connect(addr).await;
    let mut stream2 = subscribe_from(
        &sub2,
        &format!(
            "COPY (SELECT ts, sym, flag, amt, big FROM t WHERE sym='A') TO STDOUT \
             WITH (SUBSCRIBE, FROM_SEQ {seq}, FROM_ORDINAL 999)"
        ),
    )
    .await;
    let mut acc2 = Lines::default();
    let err = read_error_or_end(&mut stream2, &mut acc2, 15).await;
    assert!(
        err.contains("exceeds"),
        "ordinal overflow must error clearly, got: {err:?}"
    );
    drop(stream2);
    drop(sub2);

    // Unsupported WHERE shape (OR): rejected at subscribe time.
    let sub3 = connect(addr).await;
    let stmt = sub3
        .prepare(
            "COPY (SELECT ts, sym FROM t WHERE sym = 'A' OR sym = 'B') TO STDOUT \
             WITH (SUBSCRIBE, FROM_SEQ 0)",
        )
        .await
        .expect("prepare");
    match copy_out_retry_too_many(&sub3, &stmt).await {
        Err(e) => {
            let msg = e
                .as_db_error()
                .map(|d| d.message().to_string())
                .unwrap_or_else(|| format!("{e:?}"));
            assert!(msg.contains("WHERE supports only"), "got: {msg}");
        }
        Ok(_) => panic!("OR filter accepted — it cannot be applied exactly"),
    }
    drop(server);
}

#[tokio::test]
async fn standalone_disk_live_mid_tick_delete_and_alter() {
    // No replication/WAL: the disk table must still stream live ticks.
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open standalone disk engine"));
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, flag BOOLEAN, amt NUMERIC(10,2))")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let mut stream = subscribe_from(&sub, "COPY t TO STDOUT WITH (SUBSCRIBE)").await;
    let mut acc = Lines::default();

    engine
        .execute(
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 'A', false, 1.00), \
             ('2026-12-11 10:00:01', 'B', true, 2.00), \
             ('2026-12-11 10:00:02', 'C', false, 3.00)",
        )
        .expect("insert");
    let first = read_lines(&mut stream, &mut acc, 1, 15).await;
    assert_eq!(
        first.len(),
        1,
        "standalone disk INSERT must feed live ticks"
    );
    assert_eq!(first[0][6], "f", "false bool over live tick: {first:?}");
    assert_eq!(first[0][7], "1.00");
    let (seq, ordinal) = next_pos(&first);
    assert_eq!(ordinal, 1);
    drop(stream);
    drop(sub);

    // Mid-tick resume on the live ring: remainder only, no restart of tick.
    let sub2 = connect(addr).await;
    let mut stream2 = subscribe_from(
        &sub2,
        &format!("COPY t TO STDOUT WITH (SUBSCRIBE, FROM_SEQ {seq}, FROM_ORDINAL {ordinal})"),
    )
    .await;
    let mut acc2 = Lines::default();
    let rest = read_lines(&mut stream2, &mut acc2, 2, 15).await;
    assert_eq!(rest.len(), 2, "mid-tick remainder delivered: {rest:?}");
    assert_eq!((rest[0][5].as_str(), rest[1][5].as_str()), ("B", "C"));
    assert_eq!(ord_of(&rest[0]), 1);

    // DELETE emits a D control tick on the live path too.
    engine
        .execute("DELETE FROM t WHERE sym = 'A'")
        .expect("delete");
    let del = read_lines(&mut stream2, &mut acc2, 1, 15).await;
    assert_eq!(del.len(), 1, "live DELETE control row");
    assert_eq!(del[0][2], "D", "kind D: {del:?}");

    // ALTER invalidates the stream with X and ends it.
    engine
        .execute("ALTER TABLE t ADD COLUMN note LONG DEFAULT 0")
        .expect("alter");
    let inv = read_lines(&mut stream2, &mut acc2, 1, 15).await;
    assert_eq!(inv.len(), 1, "live ALTER invalidation row");
    assert_eq!(inv[0][2], "X", "kind X: {inv:?}");
    let err = read_error_or_end(&mut stream2, &mut acc2, 15).await;
    assert_eq!(err, "", "stream ends cleanly after invalidation");
    drop(server);
}

#[tokio::test]
async fn standalone_memory_copy_delete_ticks() {
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let writer = connect(addr).await;
    let sub = connect(addr).await;
    let mut stream = subscribe_from(&sub, "COPY t TO STDOUT WITH (SUBSCRIBE)").await;
    let mut acc = Lines::default();

    copy_in(
        &writer,
        "COPY t FROM STDIN",
        b"2026-12-11 10:00:00\tA\n2026-12-11 10:00:01\tB\n",
    )
    .await;
    let rows = read_lines(&mut stream, &mut acc, 2, 15).await;
    assert_eq!(
        rows.len(),
        2,
        "standalone COPY commits feed live ticks: {rows:?}"
    );
    assert_eq!((rows[0][5].as_str(), rows[1][5].as_str()), ("A", "B"));

    engine
        .execute("DELETE FROM t WHERE sym = 'A'")
        .expect("delete");
    let del = read_lines(&mut stream, &mut acc, 1, 15).await;
    assert_eq!(del.len(), 1);
    assert_eq!(del[0][2], "D", "standalone mem DELETE tick: {del:?}");
    drop(server);
}

#[tokio::test]
async fn drop_recreate_generation_guard() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_wal_engine(dir.path());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let mut stream = subscribe_from(
        &sub,
        "COPY trades TO STDOUT WITH (SUBSCRIBE, FROM_SEQ 0, FROM_ORDINAL 0)",
    )
    .await;
    let mut acc = Lines::default();
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'OLD')")
        .expect("insert old gen");
    let rows = read_lines(&mut stream, &mut acc, 1, 15).await;
    assert_eq!(rows.len(), 1);
    let (old_seq, _) = next_pos(&rows);
    drop(stream);
    drop(sub);

    engine.execute("DROP TABLE trades").expect("drop");
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL)")
        .expect("recreate");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'NEW')")
        .expect("insert new gen");

    // A cursor from the dropped generation must error, not mix generations.
    let sub2 = connect(addr).await;
    let stmt = sub2
        .prepare(&format!(
            "COPY trades TO STDOUT WITH (SUBSCRIBE, FROM_SEQ {old_seq}, FROM_ORDINAL 0)"
        ))
        .await
        .expect("prepare");
    // Retry the transient global producer-permit shortage (#417):
    // under parallel load the first answer can be "too many
    // concurrent subscriptions" from lingering producers of other
    // tests, which must not mask the generation error asserted here.
    match copy_out_retry_too_many(&sub2, &stmt).await {
        Err(e) => {
            let msg = e
                .as_db_error()
                .map(|d| d.message().to_string())
                .unwrap_or_else(|| format!("{e:?}"));
            assert!(
                msg.contains("previous generation") || msg.contains("rebaseline"),
                "generation mismatch must error clearly: {msg}"
            );
        }
        Ok(_) => panic!("stale-generation cursor accepted silently"),
    }
    drop(server);
}

#[tokio::test]
async fn disconnect_stress_received_matches_expected_table() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, _repl) = disk_wal_engine(dir.path());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let writer = connect(addr).await;

    // Deterministic pseudo-random workload: batches of INSERT (incl.
    // multi-date) and atomic COPYs, with disconnects landing at
    // arbitrary rows (incl. commit boundaries). The received sym/qty
    // sequence must equal the committed sequence exactly.
    let mut expected: Vec<(String, i64)> = Vec::new();
    let mut received: Vec<(String, i64)> = Vec::new();
    let mut received_pos: Vec<(u64, u64)> = Vec::new();
    let mut cursor: Option<(u64, u64)> = None;
    let mut rng: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut next = move || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };

    let mut stream: Option<(Client, CopyStream)> = None;
    let mut acc = Lines::default();
    let mut pending_read = 0usize;

    for round in 0..14 {
        // (Re)connect from the last durable cursor.
        if stream.is_none() {
            let sub = connect(addr).await;
            let from = cursor;
            let sql = match from {
                Some((s, o)) => {
                    format!("COPY t TO STDOUT WITH (SUBSCRIBE, FROM_SEQ {s}, FROM_ORDINAL {o})")
                }
                None => "COPY t TO STDOUT WITH (SUBSCRIBE, FROM_SEQ 0, FROM_ORDINAL 0)".to_string(),
            };
            let st = subscribe_from(&sub, &sql).await;
            stream = Some((sub, st));
            acc = Lines::default();
            pending_read = 0;
        }
        let st = &mut stream.as_mut().expect("stream").1;

        // One committed batch this round.
        let batch_rows = (next() % 5 + 1) as usize;
        let use_copy = next() % 3 == 0;
        // (day, sym, qty): delivery order is partition (date) order with
        // input order inside each date (PUBSUB §4.2), not raw input order.
        let mut batch: Vec<(i64, String, i64)> = Vec::new();
        if use_copy {
            let mut payload = Vec::new();
            for i in 0..batch_rows {
                let sym = format!("S{}", next() % 4);
                let qty = (next() % 100) as i64;
                let day = 11 + (next() % 3) as i64;
                payload.extend_from_slice(
                    format!(
                        "2026-12-{day:02} 10:{round:02}:{:02}\t{sym}\t{qty}\n",
                        i * 7
                    )
                    .as_bytes(),
                );
                batch.push((day, sym, qty));
            }
            copy_in(&writer, "COPY t FROM STDIN", &payload).await;
        } else {
            let vals = (0..batch_rows)
                .map(|i| {
                    let sym = format!("S{}", next() % 4);
                    let qty = (next() % 100) as i64;
                    let day = 11 + (next() % 3) as i64;
                    batch.push((day, sym.clone(), qty));
                    format!(
                        "('2026-12-{day:02} 10:{round:02}:{:02}', '{sym}', {qty})",
                        i * 7
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            engine
                .execute(&format!("INSERT INTO t VALUES {vals}"))
                .expect("insert batch");
        }
        // Delivery order inside a commit is apply/partition order (design
        // §4.3), which need not equal input order across dates; the
        // multiset + strictly increasing positions are the contract.
        expected.extend(batch.into_iter().map(|(_, s, q)| (s, q)));
        pending_read += batch_rows;

        // Read a random prefix (0..=all), then maybe disconnect there:
        // the durable cursor is last-row + 1, exactly as a client would.
        let take = if batch_rows > 1 && next() % 2 == 0 {
            (next() as usize % batch_rows) + 1
        } else {
            batch_rows
        };
        let rows = read_lines(st, &mut acc, take, 20).await;
        assert_eq!(rows.len(), take, "round {round}: batch rows arrive");
        for r in &rows {
            assert_eq!(r[2], "I", "data row: {r:?}");
            received_pos.push((seq_of(r), ord_of(r)));
            received.push((r[5].clone(), r[6].parse::<i64>().expect("qty")));
        }
        cursor = Some(next_pos(&rows));
        pending_read -= take;

        if next() % 2 == 0 || round == 13 {
            drop(stream.take());
        }
        if pending_read > 0 {
            // Read the remainder before the next round's bookkeeping.
            let st = &mut stream.as_mut().expect("stream after partial read").1;
            let rows = read_lines(st, &mut acc, pending_read, 20).await;
            assert_eq!(rows.len(), pending_read, "round {round}: remainder");
            for r in &rows {
                received_pos.push((seq_of(r), ord_of(r)));
                received.push((r[5].clone(), r[6].parse::<i64>().expect("qty")));
            }
            cursor = Some(next_pos(&rows));
            pending_read = 0;
        }
    }
    drop(stream);
    // Positions strictly increase across every reconnect (no dupes, no
    // rewinds), and the delivered multiset equals the committed table
    // contents exactly (no loss).
    for pair in received_pos.windows(2) {
        assert!(pair[0] < pair[1], "positions strictly increase: {pair:?}");
    }
    let mut got = received.clone();
    let mut want = expected.clone();
    got.sort();
    want.sort();
    assert_eq!(got.len(), want.len(), "row counts");
    assert_eq!(
        got, want,
        "subscriber output multiset must equal committed table contents"
    );
    drop(server);
}

/// Collect stream rows until one carries `sym` in field 5, the stream
/// errors/ends, or the deadline passes. Returns (rows, error_text);
/// error_text is "" when the marker was seen.
async fn collect_until_sym(
    stream: &mut CopyStream,
    acc: &mut Lines,
    sym: &str,
    secs: u64,
) -> (Vec<Vec<String>>, String) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    let mut err = String::new();
    loop {
        if acc
            .ready
            .iter()
            .any(|r| r.get(5).map(|s| s == sym).unwrap_or(false))
        {
            break;
        }
        if Instant::now() >= deadline {
            err = "TIMEOUT".to_string();
            break;
        }
        match timeout(Duration::from_millis(200), stream.as_mut().next()).await {
            Ok(Some(Ok(c))) => acc.push(&c),
            Ok(Some(Err(e))) => {
                err = e
                    .as_db_error()
                    .map(|d| d.message().to_string())
                    .unwrap_or_else(|| format!("{e:?}"));
                break;
            }
            Ok(None) => break,
            Err(_) => {}
        }
    }
    (acc.take(usize::MAX), err)
}

/// Fresh attach racing standalone writes, looped: the subscriber must
/// receive a suffix of the racing commits (the prefix is its baseline:
/// registration and cursor capture are atomic under the commit lock),
/// never a partial commit, a gap, or a spurious error. A sentinel
/// inserted strictly after attach must always arrive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_attach_race_loop_suffix() {
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;

    // Bounded below the global producer-permit pool (16): dropped
    // producers linger until their next flush, and 12 iterations of
    // zombies plus a parallel test's streams stay within the pool.
    for iter in 0..12i64 {
        let base = iter * 1000;
        let writer_engine = Arc::clone(&engine);
        let writer = tokio::spawn(async move {
            for i in 0..3 {
                writer_engine
                    .execute(&format!(
                        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'V{}', {i})",
                        base + i
                    ))
                    .expect("racing insert");
            }
        });
        // The sentinel is inserted from the main task once attach
        // has returned (registration complete), so it must arrive.
        let sub = connect(addr).await;
        // Producer permits are process-global and dropped producers
        // linger briefly; retry the attach instead of failing on a
        // transient slot shortage.
        let stmt = sub
            .prepare("COPY t TO STDOUT WITH (SUBSCRIBE)")
            .await
            .expect("prepare subscribe");
        let mut stream = loop {
            match sub.copy_out(&stmt).await {
                Ok(s) => break Box::pin(s),
                Err(e)
                    if e.as_db_error()
                        .is_some_and(|d| d.message().contains("too many concurrent")) =>
                {
                    // Dropped producers linger until their next flush
                    // attempt; a same-table write wakes them so their
                    // permits recycle. (Committed before the successful
                    // attach, so it lands in this attach's baseline.)
                    engine
                        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'WAKE', -1)")
                        .expect("wake insert");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("copy_out: {e:?}"),
            }
        };
        writer.await.expect("racing writer join");
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'V{}', 99)",
                base + 99
            ))
            .expect("sentinel insert");

        let mut acc = Lines::default();
        let (rows, err) =
            collect_until_sym(&mut stream, &mut acc, &format!("V{}", base + 99), 15).await;
        assert_eq!(
            err, "",
            "fresh racing attach must not error (iter {iter}); received {rows:?}"
        );
        let ids: Vec<i64> = rows
            .iter()
            .filter_map(|r| {
                assert_eq!(r[2], "I", "data row: {r:?}");
                // WAKE rows only exist to recycle permits during the
                // attach retry; they commit before the successful
                // attach and belong to the baseline, never the feed.
                r[5].strip_prefix('V')?.parse::<i64>().ok()
            })
            .collect();
        assert!(
            ids.last() == Some(&(base + 99)),
            "sentinel delivered last: iter {iter}, ids {ids:?}"
        );
        for pair in ids.windows(2) {
            assert!(pair[1] > pair[0], "strictly increasing, no dupes: {ids:?}");
            if pair[1] < base + 10 {
                assert_eq!(
                    pair[1],
                    pair[0] + 1,
                    "racing prefix is a contiguous suffix (no silent hole): {ids:?}"
                );
            }
        }
        drop(stream);
        drop(sub);
    }
    drop(server);
}

/// Attach while a standalone COPY is streaming: the subscriber gets
/// ALL of the COPY's rows (attached before its first chunk landed) or
/// a clear error (attached after) — never part of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_copy_attach_midstream_all_or_error() {
    let engine = Arc::new(Engine::in_memory());
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let writer = connect(addr).await;

    for iter in 0..3 {
        let table = format!("t{iter}");
        engine
            .execute(&format!(
                "CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, qty LONG)"
            ))
            .expect("create");
        let all: Vec<String> = (0..6).map(|i| format!("V{i}")).collect();
        let first_half = (0..3)
            .map(|i| format!("2026-12-11 10:00:00\tV{i}\t{i}\n"))
            .collect::<String>();
        let second_half = (3..6)
            .map(|i| format!("2026-12-11 10:00:00\tV{i}\t{i}\n"))
            .collect::<String>();

        let stmt = writer
            .prepare(&format!("COPY {table} FROM STDIN"))
            .await
            .expect("prepare copy");
        let sink = writer.copy_in(&stmt).await.expect("copy_in");
        tokio::pin!(sink);
        sink.as_mut()
            .send(bytes::Bytes::from(first_half))
            .await
            .expect("send first chunk");
        // Let the server land the first chunk, then attach mid-COPY.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let sub = connect(addr).await;
        let mut stream =
            subscribe_from(&sub, &format!("COPY {table} TO STDOUT WITH (SUBSCRIBE)")).await;
        sink.as_mut()
            .send(bytes::Bytes::from(second_half))
            .await
            .expect("send second chunk");
        sink.as_mut().finish().await.expect("copy finish");

        let mut acc = Lines::default();
        let (rows, err) = collect_until_sym(&mut stream, &mut acc, "V5", 15).await;
        let syms: Vec<&str> = rows
            .iter()
            .filter_map(|r| r.get(5))
            .map(String::as_str)
            .collect();
        if err.is_empty() {
            assert_eq!(
                syms,
                all.iter().map(String::as_str).collect::<Vec<_>>(),
                "attached before first chunk: all COPY rows delivered"
            );
        } else {
            assert!(
                syms.is_empty(),
                "mid-COPY attach must be all-or-error, never partial: got {syms:?} then {err:?}"
            );
            assert!(
                err.contains("not retained") || err.contains("rebaseline"),
                "clear error expected, got: {err:?}"
            );
        }
        drop(stream);
        drop(sub);
    }
    drop(server);
}

/// Over the retention cap: the subscriber gets a clear error, the COPY
/// itself succeeds unchanged (every row in the table).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_copy_over_cap_errors_subscriber_copy_succeeds() {
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let sub = connect(addr).await;
    let mut stream = subscribe_from(&sub, "COPY t TO STDOUT WITH (SUBSCRIBE)").await;

    const ROWS: usize = 70_000; // LIVE_COPY_MAX_ROWS is 65_536
    let mut payload = String::with_capacity(ROWS * 32);
    for i in 0..ROWS {
        payload.push_str(&format!("2026-12-11 10:00:00\tA\t{i}\n"));
    }
    let writer = connect(addr).await;
    copy_in(&writer, "COPY t FROM STDIN", payload.as_bytes()).await;

    let mut acc = Lines::default();
    let err = read_error_or_end(&mut stream, &mut acc, 30).await;
    assert!(
        err.contains("retention cap"),
        "over-cap subscriber must get a clear error, got: {err:?}"
    );
    assert_eq!(
        acc.len(),
        0,
        "no partial COPY rows delivered before the error"
    );
    let row = writer
        .query_one("SELECT count(*) FROM t", &[])
        .await
        .expect("count query");
    let n: i64 = row.get(0);
    assert_eq!(
        n, ROWS as i64,
        "COPY committed unchanged despite the marker"
    );
    drop(server);
}

/// Zero subscribers: standalone INSERT/COPY commit normally; a fresh
/// attach afterwards sees only later rows, and an explicit FROM_SEQ 0
/// resume across the unretained commits errors clearly (never a
/// silent hole).
#[tokio::test]
async fn standalone_zero_subscriber_writes_then_attach() {
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        .expect("create");
    let (addr, server) = server_with(Arc::clone(&engine)).await;
    let writer = connect(addr).await;

    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'V0', 0)")
        .expect("pre-attach insert");
    copy_in(
        &writer,
        "COPY t FROM STDIN",
        b"2026-12-11 10:00:01\tV1\t1\n2026-12-11 10:00:02\tV2\t2\n",
    )
    .await;

    let sub = connect(addr).await;
    let mut stream = subscribe_from(&sub, "COPY t TO STDOUT WITH (SUBSCRIBE)").await;
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:03', 'V3', 3)")
        .expect("post-attach insert");
    let mut acc = Lines::default();
    let (rows, err) = collect_until_sym(&mut stream, &mut acc, "V3", 15).await;
    assert_eq!(err, "");
    assert_eq!(rows.len(), 1, "only post-attach row delivered: {rows:?}");
    assert_eq!(rows[0][5], "V3");
    drop(stream);
    drop(sub);

    let sub2 = connect(addr).await;
    let mut stream2 = subscribe_from(
        &sub2,
        "COPY t TO STDOUT WITH (SUBSCRIBE, FROM_SEQ 0, FROM_ORDINAL 0)",
    )
    .await;
    let mut acc2 = Lines::default();
    let err = read_error_or_end(&mut stream2, &mut acc2, 15).await;
    assert!(
        err.contains("not retained"),
        "resume across unretained zero-subscriber commits must error, got: {err:?}"
    );
    drop(server);
}
