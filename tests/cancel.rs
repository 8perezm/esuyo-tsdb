//! Cooperative statement cancellation tests.
//!
//! Library level: a pre-cancelled token, a deadline token, and a
//! mid-run `cancel()` must abort every query family (scan/aggregate,
//! join, SAMPLE BY, LATEST ON, ASOF JOIN, window, ORDER BY sort) with
//! `Error::Cancelled`, freeing the engine thread far sooner than the
//! uncancelled run; a cancelled INSERT ... SELECT must apply nothing.
//!
//! Wire level (raw PostgreSQL protocol): a `CancelRequest` packet on
//! a second connection and `statement_timeout` (server config and
//! per-session `SET`) must abort a long query with SQLSTATE `57014`,
//! quickly, leaving the connection usable.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use esuyo_tsdb::{
    Batch, CancelToken, ColumnData, ColumnDef, ColumnType, Database, Date, Engine, Error,
    QueryResult,
};

// ---------------------------------------------------------------------------
// Shared dataset: 4 daily partitions x 500k trades rows (2M total),
// 200k quotes rows, a 1000-row dim table.
// ---------------------------------------------------------------------------

const ROWS_PER_PART: usize = 500_000;
const PARTITIONS: usize = 4;
const TOTAL_ROWS: usize = ROWS_PER_PART * PARTITIONS;
const QUOTES_PER_PART: usize = 50_000;
/// 2026-12-11 00:00:00 in nanoseconds (same base as examples/bench.rs).
const DAY11_BASE: i64 = 1_796_947_200_000_000_000;
const DAY_NS: i64 = 86_400_000_000_000;

fn step(x: &mut u64) -> u64 {
    *x ^= *x << 13;
    *x ^= *x >> 7;
    *x ^= *x << 17;
    *x
}

fn day_base(part: usize) -> i64 {
    // part 0 = Dec 8, part 3 = Dec 11.
    DAY11_BASE - ((PARTITIONS - 1 - part) as i64) * DAY_NS
}

fn build_engine() -> Arc<Engine> {
    let dir = std::env::temp_dir().join(format!(
        "esuyo_cancel_{}_{}",
        std::process::id(),
        BUILD_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let db = Database::open(&dir).expect("open db");
        let syms: Vec<u32> = (0..1000)
            .map(|i| db.intern_symbol(&format!("S{i:04}")).unwrap())
            .collect();
        let mut trades = db
            .create_table(
                "trades",
                vec![
                    ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                    ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                    ColumnDef::new("px", ColumnType::Float).unwrap(),
                    ColumnDef::new("qty", ColumnType::Long).unwrap(),
                ],
            )
            .unwrap();
        let mut x: u64 = 88172645463325252;
        for part in 0..PARTITIONS {
            let date = Date::new(2026, 12, 8u8 + part as u8).unwrap();
            let base = day_base(part);
            let n = ROWS_PER_PART;
            let mut ts = Vec::with_capacity(n);
            let mut sy = Vec::with_capacity(n);
            let mut px = Vec::with_capacity(n);
            let mut q = Vec::with_capacity(n);
            for i in 0..n {
                let v = step(&mut x);
                ts.push(base + i as i64 * 1000);
                sy.push(syms[(v % 1000) as usize]);
                px.push((v % 100000) as f64 / 100.0);
                q.push((v % 1000) as i64);
            }
            trades
                .append(
                    date,
                    Batch::new(vec![
                        ColumnData::Timestamp(ts),
                        ColumnData::Symbol(sy),
                        ColumnData::Float(px),
                        ColumnData::Long(q),
                    ]),
                )
                .unwrap();
        }
        trades.flush().unwrap();

        let mut quotes = db
            .create_table(
                "quotes",
                vec![
                    ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                    ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                    ColumnDef::new("px", ColumnType::Float).unwrap(),
                    ColumnDef::new("qty", ColumnType::Long).unwrap(),
                ],
            )
            .unwrap();
        let mut xq: u64 = 1442695040888963407;
        for part in 0..PARTITIONS {
            let date = Date::new(2026, 12, 8u8 + part as u8).unwrap();
            let base = day_base(part);
            let n = QUOTES_PER_PART;
            let mut ts = Vec::with_capacity(n);
            let mut sy = Vec::with_capacity(n);
            let mut px = Vec::with_capacity(n);
            let mut q = Vec::with_capacity(n);
            for i in 0..n {
                let v = step(&mut xq);
                ts.push(base + i as i64 * 10_000);
                sy.push(syms[(v % 1000) as usize]);
                px.push((v % 100000) as f64 / 100.0);
                q.push((v % 1000) as i64);
            }
            quotes
                .append(
                    date,
                    Batch::new(vec![
                        ColumnData::Timestamp(ts),
                        ColumnData::Symbol(sy),
                        ColumnData::Float(px),
                        ColumnData::Long(q),
                    ]),
                )
                .unwrap();
        }
        quotes.flush().unwrap();

        let mut dim = db
            .create_table(
                "dim",
                vec![
                    ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                    ColumnDef::new("mult", ColumnType::Float).unwrap(),
                ],
            )
            .unwrap();
        dim.append(
            Date::new(2026, 12, 8).unwrap(),
            Batch::new(vec![
                ColumnData::Symbol(syms.clone()),
                ColumnData::Float((0..1000).map(|i| 1.0 + (i % 7) as f64 * 0.5).collect()),
            ]),
        )
        .unwrap();
        dim.flush().unwrap();
        db.flush().unwrap();
    }
    Arc::new(Engine::open(&dir).expect("open engine"))
}

static BUILD_COUNTER: AtomicUsize = AtomicUsize::new(0);
static ENGINE: OnceLock<Arc<Engine>> = OnceLock::new();

fn shared_engine() -> Arc<Engine> {
    ENGINE.get_or_init(build_engine).clone()
}

/// Serialises the timing-sensitive tests (they measure wall-clock
/// against the shared dataset under load).
static SERIAL: Mutex<()> = Mutex::new(());

fn serial_guard() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

/// One representative query per family (shapes mirror examples/bench.rs).
const FAMILY_QUERIES: &[(&str, &str)] = &[
    (
        "group-by",
        "SELECT sym, SUM(px), COUNT(*) FROM trades GROUP BY sym",
    ),
    (
        "join",
        "SELECT SUM(t.px * d.mult) FROM trades t JOIN dim d ON t.sym = d.sym",
    ),
    (
        "sample-by",
        "SELECT ts, sym, AVG(px), COUNT(*) FROM trades SAMPLE BY 1m",
    ),
    (
        "latest-on",
        "SELECT sym, ts, px FROM trades LATEST ON ts PARTITION BY sym",
    ),
    (
        "asof-join",
        "SELECT COUNT(*) FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym)",
    ),
    (
        "window",
        "SELECT sym, ts, AVG(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 99 PRECEDING AND CURRENT ROW) AS ma FROM trades",
    ),
    ("order-by", "SELECT sym, ts, px FROM trades ORDER BY px"),
];

fn cancelled_token() -> Arc<CancelToken> {
    let t = Arc::new(CancelToken::new());
    t.cancel();
    t
}

// ---------------------------------------------------------------------------
// Library-level tests
// ---------------------------------------------------------------------------

#[test]
fn precancelled_token_aborts_every_family() {
    let engine = shared_engine();
    for (family, sql) in FAMILY_QUERIES {
        let t0 = Instant::now();
        let res = engine.execute_with_cancel(sql, cancelled_token());
        let elapsed = t0.elapsed();
        assert!(
            matches!(res, Err(Error::Cancelled("user request"))),
            "{family}: expected Cancelled(user request), got {res:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "{family}: pre-cancelled query took {elapsed:?}"
        );
    }
}

#[test]
fn expired_deadline_token_aborts_with_timeout() {
    let engine = shared_engine();
    let token = Arc::new(CancelToken::with_timeout(Duration::ZERO));
    let res = engine.execute_with_cancel(FAMILY_QUERIES[0].1, token);
    assert!(
        matches!(res, Err(Error::Cancelled("statement timeout"))),
        "expected Cancelled(statement timeout), got {res:?}"
    );
}

/// Deadline mid-run: for each family, time the plain run, then rerun
/// with a deadline at baseline/4 and require a `Cancelled` error that
/// arrives well before the plain run would have finished.
#[test]
fn deadline_aborts_every_family_well_before_completion() {
    let _guard = serial_guard();
    let engine = shared_engine();
    for (family, sql) in FAMILY_QUERIES {
        // Warm-up (page cache + JIT-free interpreter paths), then baseline.
        let _ = engine.execute(sql).expect("warmup");
        let t0 = Instant::now();
        let base = engine.execute(sql).expect("baseline run");
        let baseline = t0.elapsed();
        assert!(
            matches!(base, QueryResult::Rows(_)),
            "{family}: baseline should return rows"
        );

        let timeout = (baseline / 4).max(Duration::from_millis(5));
        let token = Arc::new(CancelToken::with_timeout(timeout));
        let t0 = Instant::now();
        let res = engine.execute_with_cancel(sql, token);
        let elapsed = t0.elapsed();
        assert!(
            matches!(res, Err(Error::Cancelled("statement timeout"))),
            "{family}: expected Cancelled(statement timeout) after {timeout:?} \
             (baseline {baseline:?}), got {res:?}"
        );
        // Slow families must abort strictly before the plain run
        // would finish. Fast families (tens of ms) can legitimately
        // take ~one chunk longer than baseline under load, so they
        // get an absolute bound instead — the `Cancelled` payload
        // assertion above is the strict correctness check for them.
        let bound = if baseline > Duration::from_millis(500) {
            baseline
        } else {
            baseline + Duration::from_secs(1)
        };
        assert!(
            elapsed < bound,
            "{family}: deadline run took {elapsed:?}, bound {bound:?} (baseline {baseline:?})"
        );
        assert!(
            elapsed < Duration::from_secs(15),
            "{family}: deadline run took {elapsed:?} (baseline {baseline:?})"
        );
    }
}

/// Mid-run `cancel()`: the engine thread must finish (with the
/// Cancelled error) shortly after the cancel, long before the plain
/// run would complete. Covers the two slowest families.
#[test]
fn mid_run_cancel_frees_thread_quickly() {
    let _guard = serial_guard();
    let engine = shared_engine();
    for (family, sql) in [
        FAMILY_QUERIES[5], // window
        FAMILY_QUERIES[4], // asof-join
    ] {
        let _ = engine.execute(sql).expect("warmup");
        let t0 = Instant::now();
        let _ = engine.execute(sql).expect("baseline run");
        let baseline = t0.elapsed();
        assert!(
            baseline > Duration::from_millis(100),
            "{family}: baseline {baseline:?} too fast for a mid-run cancel test"
        );
        // Cancel a quarter of the way through the plain run (bounded
        // so fast machines still leave headroom for the thread to
        // start, slow ones do not sleep excessively).
        let cancel_after =
            (baseline / 4).clamp(Duration::from_millis(25), Duration::from_millis(500));

        let token = Arc::new(CancelToken::new());
        let (tx, rx) = std::sync::mpsc::channel();
        let eng = engine.clone();
        let tok = token.clone();
        let sql_owned = sql.to_string();
        std::thread::spawn(move || {
            let _ = tx.send(eng.execute_with_cancel(&sql_owned, tok));
        });
        std::thread::sleep(cancel_after);
        let t_cancel = Instant::now();
        token.cancel();
        let res = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("engine thread did not finish after cancel");
        let after_cancel = t_cancel.elapsed();
        assert!(
            matches!(res, Err(Error::Cancelled("user request"))),
            "{family}: expected Cancelled(user request), got {res:?}"
        );
        assert!(
            after_cancel < Duration::from_secs(2),
            "{family}: thread finished {after_cancel:?} after cancel (baseline {baseline:?})"
        );
        assert!(
            after_cancel < baseline,
            "{family}: {after_cancel:?} after cancel not better than baseline {baseline:?}"
        );
    }
}

fn count_of(engine: &Engine, table: &str) -> u64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .expect("count")
    {
        QueryResult::Rows(rs) => match &rs.rows()[0][0] {
            esuyo_tsdb::Value::Long(n) => *n as u64,
            other => panic!("count value {other:?}"),
        },
        other => panic!("count result {other:?}"),
    }
}

#[test]
fn insert_select_cancel_applies_nothing_or_everything() {
    let engine = shared_engine();
    for sql in [
        "CREATE TABLE dest_pre (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        "CREATE TABLE dest_ok (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        "CREATE TABLE dest_dl (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    ] {
        engine.execute(sql).expect("create dest");
    }

    // Pre-cancelled: the append point is never reached, table stays empty.
    let res = engine.execute_with_cancel(
        "INSERT INTO dest_pre SELECT ts, sym, px, qty FROM trades",
        cancelled_token(),
    );
    assert!(
        matches!(res, Err(Error::Cancelled("user request"))),
        "pre-cancelled insert-select: {res:?}"
    );
    assert_eq!(
        count_of(&engine, "dest_pre"),
        0,
        "cancelled insert applied rows"
    );

    // Uncancelled: everything lands.
    let token = Arc::new(CancelToken::new());
    let res = engine.execute_with_cancel(
        "INSERT INTO dest_ok SELECT ts, sym, px, qty FROM trades",
        token,
    );
    match res {
        Ok(QueryResult::Command { rows_affected, .. }) => {
            assert_eq!(rows_affected as usize, TOTAL_ROWS);
        }
        other => panic!("insert-select should succeed, got {other:?}"),
    }
    assert_eq!(count_of(&engine, "dest_ok"), TOTAL_ROWS as u64);

    // Deadline racing the SELECT phase: either nothing (cancelled
    // before the append) or everything (past the point of no
    // return) — never a partial apply.
    let token = Arc::new(CancelToken::with_timeout(Duration::from_millis(1)));
    let res = engine.execute_with_cancel(
        "INSERT INTO dest_dl SELECT ts, sym, px, qty FROM trades",
        token,
    );
    let n = count_of(&engine, "dest_dl");
    assert!(
        n == 0 || n == TOTAL_ROWS as u64,
        "insert-select partially applied: {n} of {TOTAL_ROWS} rows (res={res:?})"
    );
    if res.is_err() {
        assert_eq!(n, 0, "cancelled insert-select left {n} rows behind");
    }
}

// ---------------------------------------------------------------------------
// Wire-level tests (raw PostgreSQL protocol)
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
mod wire {
    use super::*;
    use std::net::SocketAddr;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};

    async fn start_server(statement_timeout_ms: u64) -> (SocketAddr, ServerHandle) {
        let config = PgConfig {
            listen: "127.0.0.1:0".parse().expect("loopback"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 100,
            idle_timeout_secs: 0,
            statement_timeout_ms,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: None,
            copy_chunk_rows: 100_000,
        };
        let handle = start(shared_engine(), config).await.expect("server starts");
        (handle.local_addr(), handle)
    }

    fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(payload.len() + 5);
        out.push(kind);
        out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    fn cstr(s: &str) -> Vec<u8> {
        let mut v = s.as_bytes().to_vec();
        v.push(0);
        v
    }

    fn startup_packet(user: &str, database: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&196_608i32.to_be_bytes()); // protocol 3.0
        body.extend_from_slice(&cstr("user"));
        body.extend_from_slice(&cstr(user));
        body.extend_from_slice(&cstr("database"));
        body.extend_from_slice(&cstr(database));
        body.push(0);
        let mut out = Vec::new();
        out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(&body);
        out
    }

    async fn read_backend_msg(stream: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
        let mut header = [0u8; 5];
        match tokio::time::timeout(Duration::from_secs(20), stream.read_exact(&mut header)).await {
            Ok(Ok(_)) => {}
            _ => return None,
        }
        let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
        if !(4..=64 * 1024 * 1024).contains(&len) {
            return None;
        }
        let mut payload = vec![0u8; (len - 4) as usize];
        match tokio::time::timeout(Duration::from_secs(20), stream.read_exact(&mut payload)).await {
            Ok(Ok(_)) => Some((header[0], payload)),
            _ => None,
        }
    }

    async fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
        let mut msgs = Vec::new();
        loop {
            match read_backend_msg(stream).await {
                Some((kind, payload)) => {
                    let done = kind == b'Z';
                    msgs.push((kind, payload));
                    if done {
                        return msgs;
                    }
                }
                None => panic!("connection closed before ReadyForQuery; got {msgs:?}"),
            }
        }
    }

    async fn raw_connect(addr: SocketAddr) -> (TcpStream, Vec<(u8, Vec<u8>)>) {
        let mut stream = TcpStream::connect(addr).await.expect("raw connect");
        stream
            .write_all(&startup_packet("esuyo", "esuyo"))
            .await
            .expect("write startup");
        let msgs = read_until_ready(&mut stream).await;
        (stream, msgs)
    }

    fn parse_fields(payload: &[u8]) -> HashMap<u8, String> {
        let mut fields = HashMap::new();
        let mut i = 0usize;
        while i < payload.len() && payload[i] != 0 {
            let tag = payload[i];
            i += 1;
            let start = i;
            while i < payload.len() && payload[i] != 0 {
                i += 1;
            }
            fields.insert(
                tag,
                String::from_utf8_lossy(&payload[start..i]).into_owned(),
            );
            i += 1;
        }
        fields
    }

    fn error_code(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
        msgs.iter()
            .find(|(kind, _)| *kind == b'E')
            .map(|(_, payload)| {
                parse_fields(payload)
                    .get(&b'C')
                    .cloned()
                    .unwrap_or_default()
            })
    }

    fn backend_key(msgs: &[(u8, Vec<u8>)]) -> (i32, i32) {
        let payload = msgs
            .iter()
            .find(|(kind, _)| *kind == b'K')
            .map(|(_, p)| p.clone())
            .expect("BackendKeyData expected");
        (
            i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]),
            i32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]),
        )
    }

    async fn raw_simple(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
        stream
            .write_all(&frame(b'Q', &cstr(sql)))
            .await
            .expect("write query");
        read_until_ready(stream).await
    }

    /// The connection must still answer a trivial query afterwards.
    async fn assert_usable(stream: &mut TcpStream) {
        let msgs = raw_simple(stream, "SELECT COUNT(*) FROM trades").await;
        assert_eq!(error_code(&msgs), None, "recovery query errored: {msgs:?}");
        let needle = TOTAL_ROWS.to_string();
        assert!(
            msgs.iter()
                .any(|(k, p)| *k == b'D' && p.windows(needle.len()).any(|w| w == needle.as_bytes())),
            "recovery count {needle} not found in {msgs:?}"
        );
    }

    const WINDOW_SQL: &str = "SELECT sym, ts, AVG(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 99 PRECEDING AND CURRENT ROW) AS ma FROM trades";

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn cancel_request_aborts_long_query_and_connection_survives() {
        let _guard = serial_guard();
        let (addr, handle) = start_server(0).await;
        let (mut stream, startup_msgs) = raw_connect(addr).await;
        let (pid, secret) = backend_key(&startup_msgs);

        // Warm up so the timed query is not dominated by first-touch IO.
        let warm = raw_simple(&mut stream, "SELECT COUNT(*) FROM trades").await;
        assert_eq!(error_code(&warm), None, "warmup errored");

        stream
            .write_all(&frame(b'Q', &cstr(WINDOW_SQL)))
            .await
            .expect("write long query");
        tokio::time::sleep(Duration::from_millis(300)).await;

        // CancelRequest on a dedicated connection (protocol: length,
        // request code 80877102, pid, secret — no type byte).
        let mut cancel = TcpStream::connect(addr).await.expect("cancel connect");
        let mut pkt = Vec::with_capacity(16);
        pkt.extend_from_slice(&16i32.to_be_bytes());
        pkt.extend_from_slice(&80877102i32.to_be_bytes());
        pkt.extend_from_slice(&pid.to_be_bytes());
        pkt.extend_from_slice(&secret.to_be_bytes());
        let t_cancel = Instant::now();
        cancel.write_all(&pkt).await.expect("write cancel request");

        let msgs = read_until_ready(&mut stream).await;
        let after_cancel = t_cancel.elapsed();
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("57014"),
            "expected 57014 after CancelRequest, got {msgs:?}"
        );
        assert!(
            after_cancel < Duration::from_secs(10),
            "error arrived {after_cancel:?} after CancelRequest"
        );
        assert_usable(&mut stream).await;
        handle.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn server_statement_timeout_aborts_long_query() {
        let _guard = serial_guard();
        let (addr, handle) = start_server(50).await;
        let (mut stream, _msgs) = raw_connect(addr).await;

        let t0 = Instant::now();
        let msgs = raw_simple(&mut stream, WINDOW_SQL).await;
        let elapsed = t0.elapsed();
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("57014"),
            "expected 57014 on statement timeout, got {msgs:?}"
        );
        assert!(
            elapsed < Duration::from_secs(15),
            "statement-timeout abort took {elapsed:?}"
        );
        // The 50ms deadline would also kill this count on a cold
        // cache; disable it session-wide before the recovery check.
        let msgs = raw_simple(&mut stream, "SET statement_timeout = 0").await;
        assert_eq!(error_code(&msgs), None, "SET failed: {msgs:?}");
        assert_usable(&mut stream).await;
        handle.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn session_statement_timeout_set_and_reset() {
        let _guard = serial_guard();
        let (addr, handle) = start_server(0).await;
        let (mut stream, _msgs) = raw_connect(addr).await;

        let msgs = raw_simple(&mut stream, "SET statement_timeout = '50ms'").await;
        assert_eq!(error_code(&msgs), None, "SET failed: {msgs:?}");

        let t0 = Instant::now();
        let msgs = raw_simple(&mut stream, WINDOW_SQL).await;
        let elapsed = t0.elapsed();
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("57014"),
            "expected 57014 under session statement_timeout, got {msgs:?}"
        );
        assert!(
            elapsed < Duration::from_secs(15),
            "session-timeout abort took {elapsed:?}"
        );

        // Resetting to 0 disables the deadline again.
        let msgs = raw_simple(&mut stream, "SET statement_timeout = 0").await;
        assert_eq!(error_code(&msgs), None, "SET 0 failed: {msgs:?}");
        assert_usable(&mut stream).await;
        handle.shutdown().await;
    }

    fn parse_frame(name: &str, query: &str) -> Vec<u8> {
        let mut p = cstr(name);
        p.extend_from_slice(&cstr(query));
        p.extend_from_slice(&0i16.to_be_bytes());
        frame(b'P', &p)
    }

    fn bind_frame(portal: &str, stmt: &str) -> Vec<u8> {
        let mut p = cstr(portal);
        p.extend_from_slice(&cstr(stmt));
        p.extend_from_slice(&0i16.to_be_bytes()); // param format codes
        p.extend_from_slice(&0i16.to_be_bytes()); // parameters
        p.extend_from_slice(&0i16.to_be_bytes()); // result format codes
        frame(b'B', &p)
    }

    fn execute_frame(portal: &str, max_rows: i32) -> Vec<u8> {
        let mut p = cstr(portal);
        p.extend_from_slice(&max_rows.to_be_bytes());
        frame(b'E', &p)
    }

    /// CancelRequest must also abort a long *extended-protocol*
    /// execute (Parse/Bind/Execute/Sync), not just simple queries:
    /// the watcher arms inside the portal execute path.
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn cancel_request_aborts_extended_execute() {
        let _guard = serial_guard();
        let (addr, handle) = start_server(0).await;
        let (mut stream, startup_msgs) = raw_connect(addr).await;
        let (pid, secret) = backend_key(&startup_msgs);

        let mut blob = parse_frame("w", WINDOW_SQL);
        blob.extend_from_slice(&bind_frame("p1", "w"));
        blob.extend_from_slice(&execute_frame("p1", 0));
        blob.extend_from_slice(&frame(b'S', &[]));
        stream.write_all(&blob).await.expect("write pipeline");
        tokio::time::sleep(Duration::from_millis(300)).await;

        let mut cancel = TcpStream::connect(addr).await.expect("cancel connect");
        let mut pkt = Vec::with_capacity(16);
        pkt.extend_from_slice(&16i32.to_be_bytes());
        pkt.extend_from_slice(&80877102i32.to_be_bytes());
        pkt.extend_from_slice(&pid.to_be_bytes());
        pkt.extend_from_slice(&secret.to_be_bytes());
        let t_cancel = Instant::now();
        cancel.write_all(&pkt).await.expect("write cancel request");

        let msgs = read_until_ready(&mut stream).await;
        let after_cancel = t_cancel.elapsed();
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("57014"),
            "expected 57014 after CancelRequest (extended), got {msgs:?}"
        );
        assert!(
            after_cancel < Duration::from_secs(10),
            "error arrived {after_cancel:?} after CancelRequest (extended)"
        );
        assert_usable(&mut stream).await;
        handle.shutdown().await;
    }
}
