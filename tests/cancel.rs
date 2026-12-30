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

/// The shared dataset lives in a `static`, which is never dropped, and
/// a run can be killed before any exit hook. So each run removes what
/// processes that are gone left behind. Each leftover is over 100 MB.
fn remove_abandoned_datasets() {
    let Ok(entries) = std::fs::read_dir(std::env::temp_dir()) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let pid = name
            .to_str()
            .and_then(|n| n.strip_prefix("esuyo_cancel_"))
            .and_then(|rest| rest.split('_').next())
            .and_then(|pid| pid.parse::<u32>().ok());
        // Without /proc there is no telling, so leave them all.
        let abandoned = pid.is_some_and(|pid| {
            std::path::Path::new("/proc").is_dir()
                && !std::path::Path::new(&format!("/proc/{pid}")).exists()
        });
        if abandoned {
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
}

fn build_engine() -> Arc<Engine> {
    remove_abandoned_datasets();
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
    (
        "sample-by-ohlc",
        "SELECT ts, first(px), max(px), min(px), last(px), count(*) FROM trades SAMPLE BY 1s",
    ),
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
    // Serial guard (#244b): the pause-arming tests in this binary
    // rely on no other statement consuming the process-global
    // fault-inject query pause.
    let _guard = serial_guard();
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
    let _guard = serial_guard();
    let engine = shared_engine();
    let token = Arc::new(CancelToken::with_timeout(Duration::ZERO));
    let res = engine.execute_with_cancel(FAMILY_QUERIES[0].1, token);
    assert!(
        matches!(res, Err(Error::Cancelled("statement timeout"))),
        "expected Cancelled(statement timeout), got {res:?}"
    );
}

/// Deadline mid-run: for every family, a short fixed deadline must
/// expire while the statement is still executing and the statement
/// must report `Cancelled("statement timeout")` — never `Ok` rows.
///
/// Determinism (#241): the old version derived the deadline from a
/// measured baseline (`baseline/8`) and then asserted wall-clock
/// orderings against that baseline. Two independent timing samples
/// on a loaded host are not ordered (the cancelled run legitimately
/// took longer than a spiked baseline), so it flaked under FULL
/// parallel load while passing 10/10 alone. The replacement needs
/// only one inequality, held by construction: every family scans,
/// joins, sorts or windows the shared 2M-row dataset, which takes
/// tens of milliseconds warm at the very fastest (group-by measured
/// ~28 ms warm; the other families are slower), so a 1 ms deadline
/// expires mid-run on any host — load only makes the query slower,
/// never faster than the deadline. Asserting the token's own state
/// at return plus the strict `Cancelled` payload is race-free:
/// SELECT dispatch post-checks the token before returning rows, so
/// a run past its deadline is guaranteed `Cancelled` regardless of
/// internal check placement. No baseline is measured and no
/// elapsed-time bound is asserted; if a family's cancellation
/// checks were removed, it would return `Ok` rows and fail here.
#[test]
fn deadline_aborts_every_family_well_before_completion() {
    let _guard = serial_guard();
    let engine = shared_engine();
    for (family, sql) in FAMILY_QUERIES {
        let timeout = Duration::from_millis(1);
        let token = Arc::new(CancelToken::with_timeout(timeout));
        let res = engine.execute_with_cancel(sql, token.clone());
        assert!(
            token.is_cancelled(),
            "{family}: 1ms deadline did not expire during the statement"
        );
        assert!(
            matches!(res, Err(Error::Cancelled("statement timeout"))),
            "{family}: expected Cancelled(statement timeout) with a 1ms \
             deadline against the 2M-row dataset, got {res:?} \
             (token cancelled={})",
            token.is_cancelled()
        );
    }
}

/// Mid-run `cancel()`: the engine thread must finish with the
/// Cancelled error when `cancel()` lands while the statement is
/// in flight. Covers the two slowest families.
///
/// Determinism (#244): the old version measured a baseline run,
/// derived the cancel sleep from it (`baseline/4`) and asserted
/// elapsed-time bounds against that baseline — the same
/// two-samples-not-ordered flaw as #241, plus a race on fast
/// hosts where the query can finish before the sleep ends. The
/// replacement is state-based: a fault-inject pause at SELECT
/// entry (keyed by this statement's token) freezes the statement
/// after planning, so the test cancels only after observing
/// `query_pause_reached()` — the statement is provably in flight
/// and provably unfinished (the sending thread's done-flag is
/// still clear, and it cannot finish while parked). After
/// `cancel()` the thread must return `Cancelled("user request")`
/// (payload + token state, no elapsed bound beyond the 60 s
/// anti-hang receive). A control arm releases the pause without
/// cancelling and must return `Ok`, proving the pause itself does
/// not manufacture the cancellation.
#[test]
fn mid_run_cancel_frees_thread_quickly() {
    use esuyo_tsdb::{arm_query_pause_for_token, query_pause_reached, release_query_pause};
    use std::sync::atomic::AtomicBool;
    let _guard = serial_guard();
    let engine = shared_engine();
    // Releases the pause on panic so a failed assert cannot leave
    // a parked statement (and its 60 s safety timeout) behind.
    struct ReleaseOnDrop;
    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            release_query_pause();
        }
    }
    let wait_reached = |family: &str| {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !query_pause_reached() {
            assert!(
                Instant::now() < deadline,
                "{family}: statement never reached the mid-flight pause"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    for (family, sql) in [
        FAMILY_QUERIES[5], // window
        FAMILY_QUERIES[4], // asof-join
    ] {
        let _ = engine.execute(sql).expect("warmup");
        // Cancelled arm: cancel lands while provably in flight.
        {
            let token = Arc::new(CancelToken::new());
            arm_query_pause_for_token(&token);
            let _release = ReleaseOnDrop;
            let done = Arc::new(AtomicBool::new(false));
            let (tx, rx) = std::sync::mpsc::channel();
            let eng = engine.clone();
            let tok = token.clone();
            let done2 = Arc::clone(&done);
            let sql_owned = sql.to_string();
            std::thread::spawn(move || {
                let res = eng.execute_with_cancel(&sql_owned, tok);
                done2.store(true, Ordering::SeqCst);
                let _ = tx.send(res);
            });
            wait_reached(family);
            assert!(
                !done.load(Ordering::SeqCst),
                "{family}: statement finished before the cancel (not mid-run)"
            );
            token.cancel();
            assert!(token.is_cancelled(), "{family}: token lost its cancel");
            let res = rx
                .recv_timeout(Duration::from_secs(60))
                .expect("engine thread did not finish after cancel (anti-hang 60s)");
            assert!(
                matches!(res, Err(Error::Cancelled("user request"))),
                "{family}: mid-run cancel must yield Cancelled(user request), got {res:?}"
            );
        }
        // Control arm: same pause, released without cancelling —
        // the statement must complete normally.
        {
            let token = Arc::new(CancelToken::new());
            arm_query_pause_for_token(&token);
            let _release = ReleaseOnDrop;
            let (tx, rx) = std::sync::mpsc::channel();
            let eng = engine.clone();
            let tok = token.clone();
            let sql_owned = sql.to_string();
            std::thread::spawn(move || {
                let _ = tx.send(eng.execute_with_cancel(&sql_owned, tok));
            });
            wait_reached(family);
            release_query_pause();
            let res = rx
                .recv_timeout(Duration::from_secs(60))
                .expect("control statement did not finish after pause release");
            assert!(
                res.is_ok(),
                "{family}: control (pause released, no cancel) must succeed, got {res:?}"
            );
            assert!(
                !token.is_cancelled(),
                "{family}: control token must stay uncancelled"
            );
        }
        eprintln!(
            "mid_run_cancel_frees_thread_quickly: {family} cancelled+control ok (N=2 families)"
        );
    }
}

/// Finding 5 (review2): the plain-column fast path
/// (`try_plain_relation_result`) took no token and `execute_select_complex`
/// never checked after it, so a deadline expiring during the plain
/// scan still returned `Ok`. The invariant asserted here is purely
/// "never Ok with an expired token at return" — race-free by
/// construction once the fast path checks before returning.
///
/// Determinism: the old version derived the deadline from a baseline
/// run and then compared the cancelled run's elapsed time with that
/// baseline. Two independent wall-clock samples are not ordered on a
/// shared, loaded machine (a cancelled run measured 350 ms against a
/// 346 ms baseline), so that comparison flakes. Here the deadline is
/// a fixed, short duration: these queries scan/sort 2M rows, so it
/// always expires while the statement is running. Asserting the
/// token's own state at return (rather than ordering two timings)
/// makes the check race-free, and the success assertion stays strict.
#[test]
fn plain_fastpath_never_returns_success_after_deadline() {
    let _guard = serial_guard();
    let engine = shared_engine();
    for sql in [
        "SELECT sub.ts, sub.px FROM (SELECT ts, px FROM trades) AS sub ORDER BY sub.ts",
        "SELECT sub.ts, sub.px FROM (SELECT ts, px FROM trades) AS sub",
        "SELECT ts, px FROM trades ORDER BY ts",
    ] {
        let _ = engine.execute(sql).expect("warmup");
        // Fixed deadline, not derived from a second timing sample.
        // Far shorter than any of these 2M-row queries, so the token
        // is guaranteed to be expired by the time the query returns.
        let timeout = Duration::from_millis(5);
        let token = Arc::new(CancelToken::with_timeout(timeout));
        let res = engine.execute_with_cancel(sql, token.clone());
        assert!(
            token.is_cancelled(),
            "{sql}: deadline did not expire during the statement"
        );
        // The contract: a statement past its deadline never reports
        // success, regardless of where the deadline landed.
        assert!(
            !(res.is_ok() && token.is_cancelled()),
            "{sql}: returned Ok after deadline expiry"
        );
        assert!(
            matches!(res, Err(Error::Cancelled("statement timeout"))),
            "{sql}: expired deadline must report a timeout, got {res:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Deterministic cancellation of the *fast* window path (the parallel
// segment path). These do not depend on the query being slower than a
// wall-clock threshold: a pre-cancelled token must abort before any
// work, a short deadline must expire while work is in flight, and a
// cancel from a second thread a few ms in must free the engine thread
// promptly. Two shapes are covered:
//   * the Q11-style symbol partition (1000 shuffled symbols => ~1000
//     segments, crossing the `n >= 8192` parallel threshold);
//   * an unpartitioned window ordered by a shuffled Float (one
//     2M-row segment), which is the shape whose per-segment sort used
//     to be an uninterruptible `sort_unstable`.
// ---------------------------------------------------------------------------

const FAST_WINDOW_SQL: &str = "SELECT sym, ts, AVG(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 99 PRECEDING AND CURRENT ROW) AS ma FROM trades";
const GIANT_SEGMENT_WINDOW_SQL: &str =
    "SELECT AVG(px) OVER (ORDER BY px ROWS BETWEEN 99 PRECEDING AND CURRENT ROW) AS ma FROM trades";

#[test]
fn fast_window_path_precancelled_token_aborts() {
    let _guard = serial_guard();
    let engine = shared_engine();
    for sql in [FAST_WINDOW_SQL, GIANT_SEGMENT_WINDOW_SQL] {
        let t0 = Instant::now();
        let res = engine.execute_with_cancel(sql, cancelled_token());
        let elapsed = t0.elapsed();
        assert!(
            matches!(res, Err(Error::Cancelled("user request"))),
            "{sql}: expected Cancelled(user request), got {res:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "{sql}: pre-cancelled window query took {elapsed:?}"
        );
    }
}

/// A token cancelled from another thread a few ms in must abort the
/// parallel window path in well under a second. The dataset is the
/// shared 2M-row table (far above the 8192-row parallel threshold), so
/// the cancel lands while the token-observing partition/sort/kernel/
/// scatter phases are running rather than before/after the query.
#[test]
fn fast_window_path_mid_run_cancel_aborts_promptly() {
    let _guard = serial_guard();
    let engine = shared_engine();
    for sql in [FAST_WINDOW_SQL, GIANT_SEGMENT_WINDOW_SQL] {
        let _ = engine.execute(sql).expect("warmup");
        // State-based mid-run sync (#244b): park the statement at
        // execute_query entry via the token-keyed fault-inject
        // pause instead of sleeping 10ms and hoping the cancel
        // lands mid-run. The statement is provably in flight (and
        // cannot finish) before we cancel.
        use esuyo_tsdb::{arm_query_pause_for_token, query_pause_reached, release_query_pause};
        struct ReleaseOnDrop;
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                release_query_pause();
            }
        }
        let token = Arc::new(CancelToken::new());
        arm_query_pause_for_token(&token);
        let _release = ReleaseOnDrop;
        let (tx, rx) = std::sync::mpsc::channel();
        let eng = engine.clone();
        let tok = token.clone();
        let sql_owned = sql.to_string();
        std::thread::spawn(move || {
            let _ = tx.send(eng.execute_with_cancel(&sql_owned, tok));
        });
        let pause_deadline = Instant::now() + Duration::from_secs(60);
        while !query_pause_reached() {
            assert!(
                Instant::now() < pause_deadline,
                "{sql}: statement never reached the mid-flight pause"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let t_cancel = Instant::now();
        token.cancel();
        let res = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("engine thread did not finish after cancel");
        let after_cancel = t_cancel.elapsed();
        assert!(
            matches!(res, Err(Error::Cancelled("user request"))),
            "{sql}: expected Cancelled(user request), got {res:?}"
        );
        assert!(
            after_cancel < Duration::from_secs(1),
            "{sql}: thread finished {after_cancel:?} after cancel (want < 1s)"
        );
    }
}

/// The dense keyless OHLC `SAMPLE BY` kernel checks the token at the
/// start, every `CHUNK_ROWS` rows per partition during its parallel
/// scan, and every `CHUNK_ROWS` buckets while emitting rows. A
/// pre-cancelled token, an expired short deadline, and a mid-run cancel
/// from another thread must all abort with `Cancelled` promptly.
const DENSE_SAMPLE_BY_SQL: &str =
    "SELECT ts, first(px), max(px), min(px), last(px), count(*) FROM trades SAMPLE BY 1s";

#[test]
fn dense_sample_by_ohlc_cancel_aborts_promptly() {
    let _guard = serial_guard();
    let engine = shared_engine();

    // Pre-cancelled.
    let t0 = Instant::now();
    let res = engine.execute_with_cancel(DENSE_SAMPLE_BY_SQL, cancelled_token());
    assert!(
        matches!(res, Err(Error::Cancelled("user request"))),
        "dense sample-by pre-cancelled: {res:?}"
    );
    assert!(t0.elapsed() < Duration::from_secs(2));

    // Short deadline lands during the multi-million-row scan.
    let token = Arc::new(CancelToken::with_timeout(Duration::from_millis(1)));
    let t0 = Instant::now();
    let res = engine.execute_with_cancel(DENSE_SAMPLE_BY_SQL, token);
    assert!(
        matches!(res, Err(Error::Cancelled("statement timeout"))),
        "dense sample-by deadline: {res:?}"
    );
    assert!(t0.elapsed() < Duration::from_secs(2));

    // Mid-run cancel from another thread. State-based sync
    // (#244b): park at execute_query entry instead of sleeping 1ms.
    let _ = engine.execute(DENSE_SAMPLE_BY_SQL).expect("warmup");
    use esuyo_tsdb::{arm_query_pause_for_token, query_pause_reached, release_query_pause};
    struct ReleaseOnDrop;
    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            release_query_pause();
        }
    }
    let token = Arc::new(CancelToken::new());
    arm_query_pause_for_token(&token);
    let _release = ReleaseOnDrop;
    let (tx, rx) = std::sync::mpsc::channel();
    let eng = engine.clone();
    let tok = token.clone();
    std::thread::spawn(move || {
        let _ = tx.send(eng.execute_with_cancel(DENSE_SAMPLE_BY_SQL, tok));
    });
    let pause_deadline = Instant::now() + Duration::from_secs(60);
    while !query_pause_reached() {
        assert!(
            Instant::now() < pause_deadline,
            "statement never reached the mid-flight pause"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let t_cancel = Instant::now();
    token.cancel();
    let res = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("engine thread did not finish after cancel");
    let after_cancel = t_cancel.elapsed();
    assert!(
        matches!(res, Err(Error::Cancelled("user request"))),
        "dense sample-by mid-run: {res:?}"
    );
    assert!(
        after_cancel < Duration::from_secs(1),
        "dense sample-by thread finished {after_cancel:?} after cancel (want < 1s)"
    );
}

/// `statement_timeout` must also abort the fast path promptly.
#[test]
fn fast_window_path_statement_timeout_aborts_promptly() {
    let _guard = serial_guard();
    let engine = shared_engine();
    for sql in [FAST_WINDOW_SQL, GIANT_SEGMENT_WINDOW_SQL] {
        let _ = engine.execute(sql).expect("warmup");
        let token = Arc::new(CancelToken::with_timeout(Duration::from_millis(5)));
        let t0 = Instant::now();
        let res = engine.execute_with_cancel(sql, token);
        let elapsed = t0.elapsed();
        assert!(
            matches!(res, Err(Error::Cancelled("statement timeout"))),
            "{sql}: expected Cancelled(statement timeout), got {res:?}"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "{sql}: deadline abort took {elapsed:?} (want < 1s)"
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
    let _guard = serial_guard();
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
        start_server_with(AuthMode::Trust, None, statement_timeout_ms).await
    }

    async fn start_server_with(
        auth: AuthMode,
        password: Option<&str>,
        statement_timeout_ms: u64,
    ) -> (SocketAddr, ServerHandle) {
        start_server_on(shared_engine(), auth, password, statement_timeout_ms).await
    }

    async fn start_server_on(
        engine: Arc<Engine>,
        auth: AuthMode,
        password: Option<&str>,
        statement_timeout_ms: u64,
    ) -> (SocketAddr, ServerHandle) {
        let config = PgConfig {
            listen: "127.0.0.1:0".parse().expect("loopback"),
            user: "esuyo".to_string(),
            password: password.map(|p| p.to_string()),
            auth,
            max_connections: 100,
            idle_timeout_secs: 0,
            statement_timeout_ms,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: None,
            copy_chunk_rows: 100_000,
            result_memory_limit_bytes: 0,
            ..Default::default()
        };
        let handle = start(engine, config).await.expect("server starts");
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

    /// Releases the fault-inject query pause on drop, so a failed
    /// assert cannot leave a parked statement behind (#244b).
    struct QueryPauseReleaseOnDrop;
    impl Drop for QueryPauseReleaseOnDrop {
        fn drop(&mut self) {
            esuyo_tsdb::release_query_pause();
        }
    }

    /// Poll until a statement is parked at the fault-inject query
    /// pause: the statement is provably in flight and cannot finish
    /// until cancelled/released. Replaces fixed sleeps before
    /// CancelRequest (#244b). 60s is an anti-hang deadline.
    async fn wait_query_pause_reached(ctx: &str) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !esuyo_tsdb::query_pause_reached() {
            assert!(
                Instant::now() < deadline,
                "{ctx}: statement never reached the query pause"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Poll a fault-inject cancel-watcher counter until it moves
    /// past `before`: proof the watcher task processed a
    /// CancelRequest (ignored-idle / latched-in-cycle / idle-exit),
    /// instead of sleeping a fixed delay (#244b).
    async fn wait_cancel_counter<F>(ctx: &str, before: u64, get: F)
    where
        F: Fn() -> u64,
    {
        let deadline = Instant::now() + Duration::from_secs(60);
        while get() <= before {
            assert!(
                Instant::now() < deadline,
                "{ctx}: cancel watcher never processed the request (counter stuck at {before})"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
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

    /// Wire-level cancel tests need a query that is still running when
    /// the `CancelRequest`/deadline lands. The plain-column fast window
    /// path answers the 2M-row query in a few hundred ms, so a fixed
    /// cancel delay could arrive after the full result had been
    /// produced. Keep the *assertion* (57014): the in-flight tests
    /// now park the statement at execute_query entry with the
    /// fault-inject query pause and cancel only once
    /// `query_pause_reached()` proves it is running (#244b). The
    /// shape still takes seconds uncancelled (`px * 1.0` declines
    /// the typed fast path, so the generic Value-based window kernel
    /// runs), and it is fully cancellable.
    const WINDOW_SQL: &str = "SELECT sym, ts, AVG(px * 1.0) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 99 PRECEDING AND CURRENT ROW) AS ma FROM trades";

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

        // Park the statement at execute_query entry (#244b): the
        // query is provably in flight and cannot finish before the
        // CancelRequest lands, on any host speed.
        esuyo_tsdb::arm_query_pause_next();
        let _release_pause = QueryPauseReleaseOnDrop;
        stream
            .write_all(&frame(b'Q', &cstr(WINDOW_SQL)))
            .await
            .expect("write long query");
        wait_query_pause_reached("simple-query cancel").await;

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

    /// Round 2 (F1): a bad `statement_timeout` value ('5sec' — the
    /// exact reviewer example — '1day', negative, overflow) must be
    /// rejected 22023 at SET with the previous value kept, never
    /// accepted and then silently ignored (which would run the slow
    /// statement below with NO limit). The kept good value still
    /// aborts the slow statement with 57014.
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn bad_statement_timeout_rejected_prior_kept_and_slow_query_times_out() {
        let _guard = serial_guard();
        let (addr, handle) = start_server(0).await;
        let (mut stream, _msgs) = raw_connect(addr).await;

        let msgs = raw_simple(&mut stream, "SET statement_timeout = '50ms'").await;
        assert_eq!(error_code(&msgs), None, "SET 50ms failed: {msgs:?}");
        for bad in ["5sec", "1day", "-5ms", "2147483648ms", "abc"] {
            let msgs = raw_simple(&mut stream, &format!("SET statement_timeout = '{bad}'")).await;
            assert_eq!(
                error_code(&msgs).as_deref(),
                Some("22023"),
                "SET {bad:?} must be rejected, got {msgs:?}"
            );
            let msgs = raw_simple(&mut stream, "SHOW statement_timeout").await;
            assert!(
                msgs.iter()
                    .any(|(k, p)| *k == b'D' && p.windows(4).any(|w| w == b"50ms")),
                "prior 50ms must be kept after rejected {bad:?}: {msgs:?}"
            );
        }
        // set_config rejects the same way.
        let msgs = raw_simple(
            &mut stream,
            "SELECT set_config('statement_timeout', '5sec', false)",
        )
        .await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("22023"),
            "set_config 5sec must be rejected: {msgs:?}"
        );

        // The kept 50ms deadline still aborts the slow statement.
        let t0 = Instant::now();
        let msgs = raw_simple(&mut stream, WINDOW_SQL).await;
        let elapsed = t0.elapsed();
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("57014"),
            "expected 57014 under kept statement_timeout, got {msgs:?}"
        );
        assert!(
            elapsed < Duration::from_secs(15),
            "session-timeout abort took {elapsed:?}"
        );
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

        // Park at execute_query entry once Execute runs (#244b).
        esuyo_tsdb::arm_query_pause_next();
        let _release_pause = QueryPauseReleaseOnDrop;
        let mut blob = parse_frame("w", WINDOW_SQL);
        blob.extend_from_slice(&bind_frame("p1", "w"));
        blob.extend_from_slice(&execute_frame("p1", 0));
        blob.extend_from_slice(&frame(b'S', &[]));
        stream.write_all(&blob).await.expect("write pipeline");
        wait_query_pause_reached("extended-execute cancel").await;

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

    // -----------------------------------------------------------------------
    // CancelRequest scoping: idle vs in-flight, watcher restart,
    // and pgwire cancel-routing per auth mode.
    //
    // PostgreSQL ignores a CancelRequest that arrives while the
    // backend waits for the next command; only a cancel landing
    // inside a protocol cycle (first Parse/Bind/Query until
    // ReadyForQuery/Sync) may abort a statement. The idle tests
    // below fail against a latch that is not scoped to the cycle
    // (the previous server behaviour): the latched cancel aborted
    // the *next* statement with 57014.
    // -----------------------------------------------------------------------

    /// Send a `CancelRequest` for `(pid, secret)` on a fresh
    /// connection (protocol: length, request code 80877102, pid,
    /// secret — no type byte).
    async fn send_cancel_request(addr: SocketAddr, pid: i32, secret: i32) {
        let mut cancel = TcpStream::connect(addr).await.expect("cancel connect");
        let mut pkt = Vec::with_capacity(16);
        pkt.extend_from_slice(&16i32.to_be_bytes());
        pkt.extend_from_slice(&80877102i32.to_be_bytes());
        pkt.extend_from_slice(&pid.to_be_bytes());
        pkt.extend_from_slice(&secret.to_be_bytes());
        cancel.write_all(&pkt).await.expect("write cancel request");
    }

    /// Fire a cancel at an idle connection and wait until the
    /// server's watcher has provably processed (and ignored) it —
    /// polled on the fault-inject idle-ignored counter — before the
    /// next query starts a new cycle (#244b; replaces a fixed
    /// 600ms sleep that raced the watcher task under load).
    async fn idle_cancel(addr: SocketAddr, pid: i32, secret: i32) {
        let before = esuyo_tsdb::pg::cancel_idle_ignored_count();
        send_cancel_request(addr, pid, secret).await;
        wait_cancel_counter(
            "idle cancel processed",
            before,
            esuyo_tsdb::pg::cancel_idle_ignored_count,
        )
        .await;
    }

    /// One extended-protocol round trip (Parse/Bind/Execute/Sync).
    async fn raw_extended(
        stream: &mut TcpStream,
        stmt: &str,
        portal: &str,
        sql: &str,
    ) -> Vec<(u8, Vec<u8>)> {
        let mut blob = parse_frame(stmt, sql);
        blob.extend_from_slice(&bind_frame(portal, stmt));
        blob.extend_from_slice(&execute_frame(portal, 0));
        blob.extend_from_slice(&frame(b'S', &[]));
        stream.write_all(&blob).await.expect("write extended");
        read_until_ready(stream).await
    }

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn idle_cancel_then_simple_query_succeeds() {
        let _guard = serial_guard();
        let (addr, handle) = start_server(0).await;
        let (mut stream, startup_msgs) = raw_connect(addr).await;
        let (pid, secret) = backend_key(&startup_msgs);

        // A completed statement spawns the connection watcher and
        // ends its cycle at ReadyForQuery.
        let msgs = raw_simple(&mut stream, "SELECT COUNT(*) FROM trades").await;
        assert_eq!(error_code(&msgs), None, "warmup errored: {msgs:?}");

        // Idle-time cancel: PostgreSQL ignores it; it must not
        // abort the next statement however much later it arrives.
        idle_cancel(addr, pid, secret).await;

        let msgs = raw_simple(&mut stream, "SELECT COUNT(*) FROM trades").await;
        assert_eq!(
            error_code(&msgs),
            None,
            "idle cancel aborted the next simple query: {msgs:?}"
        );
        assert_usable(&mut stream).await;
        handle.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn idle_cancel_then_extended_query_succeeds() {
        let _guard = serial_guard();
        let (addr, handle) = start_server(0).await;
        let (mut stream, startup_msgs) = raw_connect(addr).await;
        let (pid, secret) = backend_key(&startup_msgs);

        // Completed extended cycle (ends at Sync/ReadyForQuery).
        let msgs = raw_extended(&mut stream, "w", "p1", "SELECT COUNT(*) FROM trades").await;
        assert_eq!(error_code(&msgs), None, "warmup errored: {msgs:?}");

        idle_cancel(addr, pid, secret).await;

        // A fresh statement name: re-Parsing "w" would be 42P05
        // on PostgreSQL (and here); the idle-cancel behaviour is
        // what this test measures, not name reuse.
        let msgs = raw_extended(&mut stream, "w2", "p1", "SELECT COUNT(*) FROM trades").await;
        assert_eq!(
            error_code(&msgs),
            None,
            "idle cancel aborted the next extended query: {msgs:?}"
        );
        assert_usable(&mut stream).await;
        handle.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn idle_cancel_after_error_does_not_abort_next() {
        let _guard = serial_guard();
        let (addr, handle) = start_server(0).await;
        let (mut stream, startup_msgs) = raw_connect(addr).await;
        let (pid, secret) = backend_key(&startup_msgs);

        // Simple protocol: a statement errors (cycle still ends at
        // ReadyForQuery), then an idle cancel, then a good query.
        let msgs = raw_simple(&mut stream, "SELECT * FROM no_such_table").await;
        assert!(
            error_code(&msgs).is_some(),
            "expected an error from the bad query: {msgs:?}"
        );
        idle_cancel(addr, pid, secret).await;
        let msgs = raw_simple(&mut stream, "SELECT COUNT(*) FROM trades").await;
        assert_eq!(
            error_code(&msgs),
            None,
            "idle cancel after simple error aborted the next query: {msgs:?}"
        );

        // Extended protocol: same shape through Parse/Bind/Execute/Sync.
        let msgs = raw_extended(&mut stream, "bad", "pb", "SELECT * FROM no_such_table").await;
        assert!(
            error_code(&msgs).is_some(),
            "expected an error from the bad extended query: {msgs:?}"
        );
        idle_cancel(addr, pid, secret).await;
        let msgs = raw_extended(&mut stream, "w", "p1", "SELECT COUNT(*) FROM trades").await;
        assert_eq!(
            error_code(&msgs),
            None,
            "idle cancel after extended error aborted the next query: {msgs:?}"
        );
        assert_usable(&mut stream).await;
        handle.shutdown().await;
    }

    /// The counterpart of the idle tests: a cancel landing after
    /// Parse but before Bind/Execute is inside the cycle, so it
    /// must still abort the statement once Bind/Execute arrive.
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn cancel_during_parse_bind_gap_still_cancels() {
        let _guard = serial_guard();
        let (addr, handle) = start_server(0).await;
        let (mut stream, startup_msgs) = raw_connect(addr).await;
        let (pid, secret) = backend_key(&startup_msgs);

        let warm = raw_simple(&mut stream, "SELECT COUNT(*) FROM trades").await;
        assert_eq!(error_code(&warm), None, "warmup errored");

        // Parse only: the cycle is in flight, no statement armed yet.
        // Sync point (#244b): Parse+Flush makes the server answer
        // ParseComplete without ending the cycle, proving the Parse
        // was processed (cycle in flight) before the cancel is sent
        // — a fixed sleep could send the cancel while still idle.
        stream
            .write_all(&parse_frame("w", WINDOW_SQL))
            .await
            .expect("write parse");
        stream
            .write_all(&frame(b'H', &[]))
            .await
            .expect("write flush");
        let parse_deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let msg = tokio::time::timeout(Duration::from_secs(5), read_backend_msg(&mut stream))
                .await
                .expect("ParseComplete must arrive (anti-hang 5s per read)")
                .expect("connection closed before ParseComplete");
            if msg.0 == b'1' {
                break;
            }
            assert!(
                Instant::now() < parse_deadline,
                "ParseComplete never arrived; got kind {}",
                msg.0 as char
            );
        }

        // Cancel inside the Parse/Bind gap; poll until the watcher
        // has provably latched it (fault-inject counter).
        let latched_before = esuyo_tsdb::pg::cancel_cycle_latched_count();
        send_cancel_request(addr, pid, secret).await;
        wait_cancel_counter(
            "gap cancel latched",
            latched_before,
            esuyo_tsdb::pg::cancel_cycle_latched_count,
        )
        .await;

        // Bind/Execute/Sync: the latched cancel must abort this
        // execute, promptly.
        let mut blob = bind_frame("p1", "w");
        blob.extend_from_slice(&execute_frame("p1", 0));
        blob.extend_from_slice(&frame(b'S', &[]));
        let t0 = Instant::now();
        stream.write_all(&blob).await.expect("write bind/execute");
        let msgs = read_until_ready(&mut stream).await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("57014"),
            "cancel in Parse/Bind gap did not abort the execute: {msgs:?}"
        );
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "gap-cancelled execute took {:?} to abort (10s anti-hang)",
            t0.elapsed()
        );
        assert_usable(&mut stream).await;
        handle.shutdown().await;
    }

    /// Restore `ESUYO_CANCEL_IDLE_SECS` on drop (see
    /// `cancel_watcher_idle` in `src/pg/mod.rs`).
    struct CancelIdleGuard(Option<String>);

    impl CancelIdleGuard {
        fn set(secs: &str) -> Self {
            let prev = std::env::var("ESUYO_CANCEL_IDLE_SECS").ok();
            std::env::set_var("ESUYO_CANCEL_IDLE_SECS", secs);
            CancelIdleGuard(prev)
        }
    }

    impl Drop for CancelIdleGuard {
        fn drop(&mut self) {
            match &self.0 {
                Some(v) => std::env::set_var("ESUYO_CANCEL_IDLE_SECS", v),
                None => std::env::remove_var("ESUYO_CANCEL_IDLE_SECS"),
            }
        }
    }

    /// After the watcher idle-exits (> idle window with no cycle in
    /// flight), a long statement on the same connection must still
    /// be cancellable: cycle start / arm respawns the watcher.
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn cancel_still_works_after_watcher_idle_exit() {
        let _guard = serial_guard();
        // Shrink the 30s watcher idle window so the test does not
        // sleep for half a minute; reads happen per watcher tick.
        let _env = CancelIdleGuard::set("1");
        let (addr, handle) = start_server(0).await;
        let (mut stream, startup_msgs) = raw_connect(addr).await;
        let (pid, secret) = backend_key(&startup_msgs);

        // Spawn the watcher, then poll until it has provably
        // idle-exited (fault-inject counter; the 1s window + 250ms
        // tick is the expiry under test, its passing is now observed
        // as state instead of a fixed 3.5s sleep — #244b).
        let warm = raw_simple(&mut stream, "SELECT COUNT(*) FROM trades").await;
        assert_eq!(error_code(&warm), None, "warmup errored");
        let exits_before = esuyo_tsdb::pg::cancel_watcher_idle_exit_count();
        wait_cancel_counter(
            "watcher idle-exit",
            exits_before,
            esuyo_tsdb::pg::cancel_watcher_idle_exit_count,
        )
        .await;

        // Park the long query, then cancel: cycle start / arm must
        // respawn the watcher even though it had exited.
        esuyo_tsdb::arm_query_pause_next();
        let _release_pause = QueryPauseReleaseOnDrop;
        stream
            .write_all(&frame(b'Q', &cstr(WINDOW_SQL)))
            .await
            .expect("write long query");
        wait_query_pause_reached("post-idle-exit cancel").await;
        let t_cancel = Instant::now();
        send_cancel_request(addr, pid, secret).await;

        let msgs = read_until_ready(&mut stream).await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("57014"),
            "cancel after watcher idle-exit did not abort: {msgs:?}"
        );
        assert!(
            t_cancel.elapsed() < Duration::from_secs(10),
            "error arrived {:?} after CancelRequest (10s anti-hang)",
            t_cancel.elapsed()
        );
        assert_usable(&mut stream).await;
        handle.shutdown().await;
    }

    // -- Hand-rolled auth handshakes (Trust / Cleartext / MD5 /
    // -- SCRAM-SHA-256) so the pgwire-routing test below can use a
    // -- raw client (and thus see BackendKeyData) on every mode.

    fn b64_encode(data: &[u8]) -> String {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
        for chunk in data.chunks(3) {
            let b = [
                chunk[0],
                *chunk.get(1).unwrap_or(&0),
                *chunk.get(2).unwrap_or(&0),
            ];
            let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
            out.push(ALPHABET[(n >> 18) as usize & 63] as char);
            out.push(ALPHABET[(n >> 12) as usize & 63] as char);
            out.push(if chunk.len() > 1 {
                ALPHABET[(n >> 6) as usize & 63] as char
            } else {
                '='
            });
            out.push(if chunk.len() > 2 {
                ALPHABET[n as usize & 63] as char
            } else {
                '='
            });
        }
        out
    }

    fn b64_decode(s: &str) -> Vec<u8> {
        fn val(c: u8) -> u32 {
            match c {
                b'A'..=b'Z' => (c - b'A') as u32,
                b'a'..=b'z' => (c - b'a' + 26) as u32,
                b'0'..=b'9' => (c - b'0' + 52) as u32,
                b'+' => 62,
                b'/' => 63,
                _ => 0,
            }
        }
        let mut out = Vec::with_capacity(s.len() * 3 / 4);
        let mut acc: u32 = 0;
        let mut nbits = 0u32;
        for c in s.bytes() {
            if c == b'=' {
                break;
            }
            acc = (acc << 6) | val(c);
            nbits += 6;
            if nbits >= 8 {
                nbits -= 8;
                out.push((acc >> nbits) as u8);
            }
        }
        out
    }

    fn sha256_of(data: &[u8]) -> Vec<u8> {
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(data);
        h.finalize().to_vec()
    }

    fn hmac_sha256(key: &[u8], msg: &[u8]) -> Vec<u8> {
        use hmac::{Hmac, KeyInit, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(key).expect("hmac key");
        mac.update(msg);
        mac.finalize().into_bytes().to_vec()
    }

    fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32, out: &mut [u8]) {
        use hmac::Hmac;
        use sha2::Sha256;
        let _ = pbkdf2::pbkdf2::<Hmac<Sha256>>(password, salt, iterations, out);
    }

    static NONCE_COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn scram_client_nonce() -> String {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let mut x = now
            ^ ((std::process::id() as u64) << 32)
            ^ (NONCE_COUNTER.fetch_add(1, Ordering::Relaxed) as u64 * 0x9E37_79B9_7F4A_7C15);
        let mut bytes = [0u8; 18];
        for b in &mut bytes {
            // xorshift64*
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            *b = (x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 56) as u8;
        }
        b64_encode(&bytes)
    }

    /// Connect and complete the startup handshake for whichever
    /// auth mode the server requests, collecting messages through
    /// ReadyForQuery (including BackendKeyData).
    async fn raw_connect_authed(
        addr: SocketAddr,
        password: Option<&str>,
    ) -> (TcpStream, Vec<(u8, Vec<u8>)>) {
        let mut stream = TcpStream::connect(addr).await.expect("raw connect");
        stream
            .write_all(&startup_packet("esuyo", "esuyo"))
            .await
            .expect("write startup");
        let mut msgs: Vec<(u8, Vec<u8>)> = Vec::new();
        let mut client_first_bare = String::new();
        let mut expected_server_sig: Option<String> = None;
        loop {
            let (kind, payload) = match read_backend_msg(&mut stream).await {
                Some(m) => m,
                None => panic!("connection closed during auth handshake; got {msgs:?}"),
            };
            match kind {
                b'R' => {
                    let code = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                    match code {
                        0 => {} // AuthenticationOk
                        3 => {
                            // CleartextPassword
                            let pw = password.expect("cleartext server requires a password");
                            stream
                                .write_all(&frame(b'p', &cstr(pw)))
                                .await
                                .expect("write password");
                        }
                        5 => {
                            // MD5Password with 4-byte salt.
                            let pw = password.expect("md5 server requires a password");
                            let resp = pgwire::api::auth::md5pass::hash_md5_password(
                                "esuyo",
                                pw,
                                &payload[4..8],
                            );
                            stream
                                .write_all(&frame(b'p', &cstr(&resp)))
                                .await
                                .expect("write md5 response");
                        }
                        10 => {
                            // SASL: mechanism list (NUL-terminated names).
                            let mechs: Vec<String> = payload[4..]
                                .split(|b| *b == 0)
                                .filter(|s| !s.is_empty())
                                .map(|s| String::from_utf8_lossy(s).into_owned())
                                .collect();
                            assert!(
                                mechs.iter().any(|m| m == "SCRAM-SHA-256"),
                                "SCRAM-SHA-256 not offered: {mechs:?}"
                            );
                            let nonce = scram_client_nonce();
                            client_first_bare = format!("n=esuyo,r={nonce}");
                            let first = format!("n,,{client_first_bare}");
                            let mut p = cstr("SCRAM-SHA-256");
                            p.extend_from_slice(&(first.len() as i32).to_be_bytes());
                            p.extend_from_slice(first.as_bytes());
                            stream
                                .write_all(&frame(b'p', &p))
                                .await
                                .expect("write SASL initial response");
                        }
                        11 => {
                            // SASLContinue: r=<nonce>,s=<salt b64>,i=<iter>
                            let pw = password.expect("scram server requires a password");
                            let server_first = String::from_utf8_lossy(&payload[4..]).into_owned();
                            let mut full_nonce = String::new();
                            let mut salt_b64 = String::new();
                            let mut iterations: u32 = 4096;
                            for part in server_first.split(',') {
                                if let Some(v) = part.strip_prefix("r=") {
                                    full_nonce = v.to_string();
                                } else if let Some(v) = part.strip_prefix("s=") {
                                    salt_b64 = v.to_string();
                                } else if let Some(v) = part.strip_prefix("i=") {
                                    iterations = v.parse().expect("scram iteration count");
                                }
                            }
                            assert!(!full_nonce.is_empty(), "server-first: {server_first}");
                            let mut salted = [0u8; 32];
                            pbkdf2_sha256(
                                pw.as_bytes(),
                                &b64_decode(&salt_b64),
                                iterations,
                                &mut salted,
                            );
                            let client_key = hmac_sha256(&salted, b"Client Key");
                            let stored_key = sha256_of(&client_key);
                            let without_proof = format!("c=biws,r={full_nonce}");
                            let auth_message =
                                format!("{client_first_bare},{server_first},{without_proof}");
                            let client_sig = hmac_sha256(&stored_key, auth_message.as_bytes());
                            let proof: Vec<u8> = client_key
                                .iter()
                                .zip(client_sig.iter())
                                .map(|(a, b)| a ^ b)
                                .collect();
                            let server_key = hmac_sha256(&salted, b"Server Key");
                            expected_server_sig = Some(b64_encode(&hmac_sha256(
                                &server_key,
                                auth_message.as_bytes(),
                            )));
                            let resp = format!("{without_proof},p={}", b64_encode(&proof));
                            stream
                                .write_all(&frame(b'p', resp.as_bytes()))
                                .await
                                .expect("write SASL response");
                        }
                        12 => {
                            // SASLFinal: v=<server signature>
                            let final_str = String::from_utf8_lossy(&payload[4..]).into_owned();
                            let verifier = final_str
                                .split(',')
                                .find_map(|part| part.strip_prefix("v="));
                            if let (Some(v), Some(expected)) = (verifier, &expected_server_sig) {
                                assert_eq!(v, expected, "SCRAM server signature mismatch");
                            }
                        }
                        other => panic!("unexpected authentication request code {other}"),
                    }
                    msgs.push((kind, payload));
                }
                b'E' => panic!("auth handshake rejected: {:?}", parse_fields(&payload)),
                b'Z' => {
                    msgs.push((kind, payload));
                    return (stream, msgs);
                }
                _ => msgs.push((kind, payload)),
            }
        }
    }

    /// `install_cancel_routing` (src/pg/mod.rs) must work on every
    /// auth mode: a plain query (simple *and* extended) succeeds —
    /// a broken swap makes pgwire's own cancel race spuriously
    /// cancel every statement — and a CancelRequest aborts a long
    /// query with 57014. Fails loudly if a pgwire upgrade changes
    /// the internals documented on `install_cancel_routing`
    /// (registration order, extension type/lookup, or the manager
    /// cancel path).
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn auth_modes_plain_query_and_cancel() {
        let _guard = serial_guard();
        for (label, auth, password) in [
            ("trust", AuthMode::Trust, None),
            ("cleartext", AuthMode::Cleartext, Some("plainpw")),
            ("md5", AuthMode::Md5, Some("md5pw")),
            ("scram", AuthMode::Scram, Some("s3cret")),
        ] {
            let (addr, handle) = start_server_with(auth, password, 0).await;
            let (mut stream, startup_msgs) = raw_connect_authed(addr, password).await;
            // BackendKeyData must be present: routing (manager
            // registration) happened during this handshake.
            let (pid, secret) = backend_key(&startup_msgs);

            // Plain queries succeed on both protocols.
            let msgs = raw_simple(&mut stream, "SELECT COUNT(*) FROM trades").await;
            assert_eq!(
                error_code(&msgs),
                None,
                "[{label}] plain simple query failed (cancel routing broken?): {msgs:?}"
            );
            let msgs = raw_extended(&mut stream, "w", "p1", "SELECT COUNT(*) FROM trades").await;
            assert_eq!(
                error_code(&msgs),
                None,
                "[{label}] plain extended query failed (cancel routing broken?): {msgs:?}"
            );

            // And a CancelRequest aborts a long query on this mode.
            let warm = raw_simple(&mut stream, "SELECT COUNT(*) FROM trades").await;
            assert_eq!(error_code(&warm), None, "[{label}] warmup errored");
            // Park before cancelling (#244b): provably in flight on
            // every auth mode, whatever the host speed.
            esuyo_tsdb::arm_query_pause_next();
            let _release_pause = QueryPauseReleaseOnDrop;
            stream
                .write_all(&frame(b'Q', &cstr(WINDOW_SQL)))
                .await
                .unwrap_or_else(|e| panic!("[{label}] write long query: {e}"));
            wait_query_pause_reached(&format!("[{label}] cancel")).await;
            let t_cancel = Instant::now();
            send_cancel_request(addr, pid, secret).await;
            let msgs = read_until_ready(&mut stream).await;
            assert_eq!(
                error_code(&msgs).as_deref(),
                Some("57014"),
                "[{label}] expected 57014 after CancelRequest, got {msgs:?}"
            );
            assert!(
                t_cancel.elapsed() < Duration::from_secs(10),
                "[{label}] error arrived {:?} after CancelRequest (10s anti-hang)",
                t_cancel.elapsed()
            );
            assert_usable(&mut stream).await;
            handle.shutdown().await;
        }
    }

    // -- Finding 8 (review2): coalesced (deferred) executemany must
    // -- record metrics like the sequential path, and its
    // -- statement deadline must include queueing time.

    /// Small dedicated engine (fresh metrics registry) with one
    /// insert target table.
    fn small_engine() -> Arc<Engine> {
        let engine = Engine::in_memory();
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .expect("create t");
        Arc::new(engine)
    }

    const INSERT_SQL: &str = "INSERT INTO t (ts, sym, px, qty) VALUES ($1,$2,$3,$4)";

    /// Bind (unnamed portal, named statement `ins`, text params) +
    /// Execute (unnamed portal) for one deferred-insert row.
    fn deferred_insert_pair(qty: &str) -> Vec<u8> {
        let params: [&[u8]; 4] = [b"2026-12-11 12:00:00", b"TSLA", b"1.5", qty.as_bytes()];
        let mut p = cstr("");
        p.extend_from_slice(&cstr("ins"));
        p.extend_from_slice(&1i16.to_be_bytes()); // one param format code: text
        p.extend_from_slice(&0i16.to_be_bytes());
        p.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for param in params {
            p.extend_from_slice(&(param.len() as i32).to_be_bytes());
            p.extend_from_slice(param);
        }
        p.extend_from_slice(&0i16.to_be_bytes()); // result formats
        let mut w = frame(b'B', &p);
        w.extend_from_slice(&execute_frame("", 0));
        w
    }

    /// Parse the shared INSERT statement (named `ins`) on an
    /// unnamed-portal connection and consume its ParseComplete.
    async fn prepare_deferred_insert(stream: &mut TcpStream) {
        let mut blob = parse_frame("ins", INSERT_SQL);
        blob.extend_from_slice(&frame(b'S', &[]));
        stream.write_all(&blob).await.expect("write parse ins");
        let msgs = read_until_ready(stream).await;
        assert_eq!(error_code(&msgs), None, "parse ins failed: {msgs:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn coalesced_executemany_records_metrics() {
        let _guard = serial_guard();
        let engine = small_engine();
        let (addr, handle) = start_server_on(engine.clone(), AuthMode::Trust, None, 0).await;
        let (mut stream, _msgs) = raw_connect(addr).await;
        prepare_deferred_insert(&mut stream).await;

        // One pipelined batch of 10 Bind/Execute pairs, one Sync:
        // this is the coalesced deferred path (unnamed portal).
        let mut blob = Vec::new();
        for _ in 0..10 {
            blob.extend_from_slice(&deferred_insert_pair("7"));
        }
        blob.extend_from_slice(&frame(b'S', &[]));
        stream.write_all(&blob).await.expect("write pipeline");
        let msgs = read_until_ready(&mut stream).await;
        assert_eq!(error_code(&msgs), None, "coalesced batch errored: {msgs:?}");
        let completes = msgs.iter().filter(|(k, _)| *k == b'C').count();
        assert_eq!(completes, 10, "expected 10 CommandCompletes: {msgs:?}");

        let snap = engine.metrics_registry().snapshot();
        let (ok, err) = snap.statement(esuyo_tsdb::StatementKind::Insert);
        assert_eq!(
            (ok, err),
            (10, 0),
            "coalesced executemany recorded no INSERT metrics (ok={ok} err={err})"
        );
        assert_eq!(snap.rows_ingested, 10, "coalesced rows_ingested missing");
        handle.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn coalesced_executemany_deadline_includes_queue_time() {
        let _guard = serial_guard();
        let engine = small_engine();
        // 400ms statement timeout, then queue the execute for
        // ~900ms before Sync: the deadline (which starts when the
        // statement entered the pipeline) has long expired by
        // flush time, so the batch must fail 57014 and apply
        // nothing instead of succeeding.
        let (addr, handle) = start_server_on(engine.clone(), AuthMode::Trust, None, 400).await;
        let (mut stream, _msgs) = raw_connect(addr).await;
        prepare_deferred_insert(&mut stream).await;

        stream
            .write_all(&deferred_insert_pair("7"))
            .await
            .expect("write deferred execute");
        // Deliberately retained fixed sleep (#244b scan): elapsed
        // queueing time is the mechanism under test (deadline must
        // exceed 400ms before Sync flushes), and sleep overshoot
        // under load only strengthens the precondition — it cannot
        // return early. The state asserts below (57014, 0 rows) are
        // what prove deadline-includes-queue-time.
        tokio::time::sleep(Duration::from_millis(900)).await;
        stream
            .write_all(&frame(b'S', &[]))
            .await
            .expect("write sync");
        let msgs = read_until_ready(&mut stream).await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("57014"),
            "deadline excluded queueing time; batch succeeded: {msgs:?}"
        );

        let snap = engine.metrics_registry().snapshot();
        let (ok, err) = snap.statement(esuyo_tsdb::StatementKind::Insert);
        assert_eq!(
            (ok, err),
            (0, 1),
            "cancelled batch should record one INSERT error (ok={ok} err={err})"
        );
        assert_eq!(snap.rows_ingested, 0, "cancelled batch ingested rows");
        let n = count_of(&engine, "t");
        assert_eq!(n, 0, "cancelled coalesced batch applied {n} rows");
        handle.shutdown().await;
    }
}
