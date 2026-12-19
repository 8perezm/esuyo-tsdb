//! Regression tests for the CSV loading rough-edge fixes:
//! #14 variable-tier NUMERIC projections in the gathered paths,
//! #15 keyed+clustered INSERT/DDL deadlocks with background seals and
//!     cancellation/lock release while waiting,
//! #16 SAMPLE BY FILL range per key over filtered rows.

use std::sync::{Arc, Mutex};

use esuyo_tsdb::{bg_seal, Decimal, Engine, QueryResult, Value};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn dec(s: &str) -> Value {
    Value::Numeric(Decimal::parse(s).expect("decimal literal"))
}

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

/// Serializes tests that schedule background seals / arm the process-wide
/// bg-seal pause hooks (the hooks have no scoping).
static SEAL_LOCK: Mutex<()> = Mutex::new(());

fn seal_lock() -> std::sync::MutexGuard<'static, ()> {
    SEAL_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    f(&engine);
    bg_seal::wait_all_settled(dir.path());
}

#[test]
fn repro_15_keyed_clustered_insert() {
    for (label, engine) in [
        ("mem", Engine::in_memory()),
        (
            "disk",
            Engine::open(tempfile::tempdir().expect("tempdir").path()).expect("open"),
        ),
    ] {
        eprintln!("{label}: create");
        ok(
            &engine,
            "CREATE TABLE kc (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, PRIMARY KEY (sym, ts)) CLUSTER BY (sym)",
        );
        eprintln!("{label}: insert");
        ok(
            &engine,
            "INSERT INTO kc VALUES ('2026-01-05 09:30:00','AAPL',100.0,10)",
        );
        eprintln!("{label}: select");
        let QueryResult::Rows(rs) = ok(&engine, "SELECT ts, sym, px, qty FROM kc") else {
            panic!("rows");
        };
        assert_eq!(rs.rows().len(), 1);
        assert_eq!(rs.rows()[0][1], Value::Text("AAPL".to_string()));
    }
}

// ---------------------------------------------------------------------------
// #14: variable-tier NUMERIC gathered/projection paths
// ---------------------------------------------------------------------------

/// `LATEST ON` over a sealed clustered table projects the winning row's
/// variable-tier NUMERIC column (candidate path `push_slice_at`), including
/// a high-precision value and a winning NULL.
#[test]
fn latest_on_projects_variable_numeric() {
    let _g = seal_lock();
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE lt (ts TIMESTAMP, sym SYMBOL, v NUMERIC, px DOUBLE) CLUSTER BY (sym)",
        );
        ok(
            engine,
            "INSERT INTO lt VALUES \
             ('2026-01-05 00:00:01', 'AAA', 1.25, 1.0), \
             ('2026-01-05 00:00:03', 'AAA', 2.50, 2.0), \
             ('2026-01-05 00:00:02', 'BBB', 1.2300, 3.0), \
             ('2026-01-05 00:00:04', 'CCC', 9.5, 4.0), \
             ('2026-01-06 00:00:01', 'AAA', 7.75, 5.0), \
             ('2026-01-06 00:00:03', 'BBB', 1234567890123456789012345678901234567890.123456, 6.0), \
             ('2026-01-06 00:00:02', 'CCC', NULL, 7.0)",
        );
        ok(engine, "SEAL TABLE lt");
        let rows = value_rows(
            engine,
            "SELECT sym, v FROM lt LATEST ON ts PARTITION BY sym ORDER BY sym",
        );
        assert_eq!(
            rows,
            vec![
                vec![Value::Text("AAA".into()), dec("7.75")],
                vec![
                    Value::Text("BBB".into()),
                    dec("1234567890123456789012345678901234567890.123456")
                ],
                vec![Value::Text("CCC".into()), Value::Null],
            ],
            "LATEST ON must project the winning variable-tier NUMERIC value"
        );
        // WHERE walk-back still projects variable NUMERIC (BBB falls back to
        // day 1's row; CCC's only matching row is the non-NULL day-1 row).
        let rows = value_rows(
            engine,
            "SELECT sym, v FROM lt LATEST ON ts PARTITION BY sym \
             WHERE px < 5.0 ORDER BY sym",
        );
        assert_eq!(
            rows,
            vec![
                vec![Value::Text("AAA".into()), dec("2.50")],
                vec![Value::Text("BBB".into()), dec("1.2300")],
                vec![Value::Text("CCC".into()), dec("9.5")],
            ]
        );
    });
}

/// Streaming aggregate over an ASOF join gathers a variable-tier NUMERIC
/// right-side column (`push_asof_right_value`), with matched NULL and
/// unmatched rows excluded appropriately.
#[test]
fn asof_stream_agg_gathers_variable_numeric() {
    let _g = seal_lock();
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE tr (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        ok(
            engine,
            "CREATE TABLE qu (ts TIMESTAMP, sym SYMBOL, bid NUMERIC) CLUSTER BY (sym)",
        );
        ok(
            engine,
            "INSERT INTO qu VALUES \
             ('2026-01-05 00:00:01', 'AAA', 10.25), \
             ('2026-01-05 00:00:05', 'AAA', 2.5), \
             ('2026-01-05 00:00:02', 'BBB', NULL), \
             ('2026-01-05 00:00:09', 'BBB', 7.750)",
        );
        ok(engine, "SEAL TABLE qu");
        ok(
            engine,
            "INSERT INTO tr VALUES \
             ('2026-01-05 00:00:00', 'AAA', 1.0), \
             ('2026-01-05 00:00:03', 'AAA', 2.0), \
             ('2026-01-05 00:00:04', 'BBB', 3.0), \
             ('2026-01-05 00:00:05', 'AAA', 4.0), \
             ('2026-01-05 00:00:06', 'CCC', 5.0), \
             ('2026-01-05 00:00:09', 'BBB', 6.0)",
        );
        let rows = value_rows(
            engine,
            "SELECT COUNT(q.bid), SUM(q.bid), MIN(q.bid), MAX(q.bid) \
             FROM tr t ASOF JOIN qu q ON (t.sym = q.sym)",
        );
        assert_eq!(
            rows,
            vec![vec![
                Value::Long(3),
                dec("20.500"),
                dec("2.5"),
                dec("10.25")
            ]],
            "ASOF streaming gather must see variable-tier NUMERIC bid values"
        );
        // Raw right-column projection through the materialised ASOF path.
        let rows = text_rows(
            engine,
            "SELECT t.sym, q.bid FROM tr t ASOF JOIN qu q ON (t.sym = q.sym) \
             ORDER BY t.ts, t.sym",
        );
        assert_eq!(
            rows,
            vec![
                vec![some("AAA"), None],
                vec![some("AAA"), some("10.25")],
                vec![some("BBB"), None],
                vec![some("AAA"), some("2.5")],
                vec![some("CCC"), None],
                vec![some("BBB"), some("7.750")],
            ]
        );
    });
}

/// Direct parted SAMPLE BY aggregate over a sealed clustered table sums and
/// counts a variable-tier NUMERIC column (including NULLs and high
/// precision), matching the specified per-bucket values.
#[test]
fn sample_by_parted_direct_aggs_variable_numeric() {
    let _g = seal_lock();
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE s (ts TIMESTAMP, sym SYMBOL, v NUMERIC) CLUSTER BY (sym)",
        );
        ok(
            engine,
            "INSERT INTO s VALUES \
             ('2026-01-05 00:10:00', 'AAA', 1.25), \
             ('2026-01-05 00:20:00', 'AAA', 2.50), \
             ('2026-01-05 00:30:00', 'AAA', NULL), \
             ('2026-01-05 01:10:00', 'AAA', 100.000001), \
             ('2026-01-05 00:05:00', 'BBB', -3.5), \
             ('2026-01-05 01:50:00', 'BBB', 0.25)",
        );
        ok(engine, "SEAL TABLE s");
        let rows = text_rows(
            engine,
            "SELECT ts, sym, SUM(v), COUNT(v), COUNT(*) FROM s SAMPLE BY 1h ORDER BY ts, sym",
        );
        assert_eq!(rows.len(), 4);
        let expect = [
            ("2026-01-05 00:00:00", "AAA", "3.75", "2", "3"),
            ("2026-01-05 00:00:00", "BBB", "-3.5", "1", "1"),
            ("2026-01-05 01:00:00", "AAA", "100.000001", "1", "1"),
            ("2026-01-05 01:00:00", "BBB", "0.25", "1", "1"),
        ];
        for (i, (ts, sym, sum, cnt_v, cnt_all)) in expect.iter().enumerate() {
            assert_eq!(rows[i][0].as_deref(), Some(*ts), "bucket ts row {i}");
            assert_eq!(rows[i][1].as_deref(), Some(*sym), "key row {i}");
            let got_sum = Decimal::parse(rows[i][2].as_deref().expect("non-null sum"))
                .expect("numeric sum text");
            let want_sum = Decimal::parse(sum).expect("expected decimal");
            assert_eq!(got_sum, want_sum, "SUM(v) row {i}");
            assert_eq!(rows[i][3].as_deref(), Some(*cnt_v), "COUNT(v) row {i}");
            assert_eq!(rows[i][4].as_deref(), Some(*cnt_all), "COUNT(*) row {i}");
        }
    });
}

/// F3: NUMERIC join keys are refused by the streaming probe path
/// (`stream_key_mode` has no numeric `KeyMode`), so the join must fall back to
/// the materialised executor and still match by exact decimal value — never
/// drop every probe row, never compare through `f64`.
#[test]
fn numeric_key_join_falls_back_and_compares_exactly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("disk engine");
    ok(
        &engine,
        "CREATE TABLE nj_l (ts TIMESTAMP, k NUMERIC, v DOUBLE)",
    );
    ok(
        &engine,
        "CREATE TABLE nj_r (ts TIMESTAMP, k NUMERIC, w DOUBLE)",
    );
    ok(
        &engine,
        "INSERT INTO nj_l VALUES \
         ('2026-01-05 00:00:01', '1.5', 10.0), \
         ('2026-01-05 00:00:02', '100000000000000000.1', 20.0), \
         ('2026-01-05 00:00:03', NULL, 30.0)",
    );
    ok(
        &engine,
        "INSERT INTO nj_r VALUES \
         ('2026-01-05 00:00:01', '1.50', 100.0), \
         ('2026-01-05 00:00:02', '100000000000000000.2', 200.0), \
         ('2026-01-05 00:00:03', NULL, 300.0)",
    );
    let rows = value_rows(
        &engine,
        "SELECT l.v, r.w FROM nj_l l JOIN nj_r r ON l.k = r.k ORDER BY l.v",
    );
    // 1.5 == 1.50 by value; 100000000000000000.1 != ...0.2 exactly (f64 would
    // round both to the same double); NULL keys never match.
    assert_eq!(
        rows,
        vec![vec![Value::Float(10.0), Value::Float(100.0)]],
        "NUMERIC-key join must fall back to the materialised executor"
    );
    bg_seal::wait_all_settled(dir.path());
}

// ---------------------------------------------------------------------------
// #15: keyed + clustered INSERT/DDL deadlock and lock release
// ---------------------------------------------------------------------------

#[cfg(feature = "fault-inject")]
mod keyed_lock {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{
        arm_delete_pause_for, arm_update_pause_for, delete_pause_reached, release_delete_pause,
        release_update_pause, update_pause_reached, AckMode, CancelToken, EngineOptions, Error,
        ReplConfig, ReplState,
    };

    fn repl_leader(root: &std::path::Path, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(Role::Leader),
            ack_mode: AckMode::Local,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        let _ = state.set_role(Role::Leader);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        };
        let engine = Engine::open_with_options(root, opts).expect("engine");
        (Arc::new(engine), state)
    }

    fn create_keyed_clustered(engine: &Engine) {
        ok(
            engine,
            "CREATE TABLE kc (ts TIMESTAMP, sym SYMBOL, px DOUBLE, \
             PRIMARY KEY (sym, ts)) CLUSTER BY (sym)",
        );
    }

    /// Seed day 1 and wait out its empty-1970 rollover seal, then park the
    /// day-1 seal at the after-build pause by inserting day 2.
    fn park_day1_seal(engine: &Engine, root: &std::path::Path) {
        create_keyed_clustered(engine);
        ok(
            engine,
            "INSERT INTO kc VALUES ('2026-01-05 09:00:00', 'AAA', 1.0)",
        );
        bg_seal::wait_all_settled(root);
        bg_seal::set_pause(2);
        ok(
            engine,
            "INSERT INTO kc VALUES ('2026-01-06 09:00:00', 'AAA', 2.0)",
        );
        let parked = bg_seal::wait_pause(2, Duration::from_secs(10));
        if !parked {
            bg_seal::release_pause();
            panic!("background seal must park at the after-build pause");
        }
    }

    fn count(engine: &Engine, table: &str) -> i64 {
        let rows = value_rows(engine, &format!("SELECT COUNT(*) FROM {table}"));
        match rows[0][0] {
            Value::Long(n) => n,
            ref other => panic!("unexpected count {other:?}"),
        }
    }

    #[test]
    fn keyed_clustered_insert_does_not_deadlock_with_bg_seal_publish() {
        let _g = seal_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (engine, _state) = repl_leader(dir.path(), "leader-keyed-insert");
        park_day1_seal(&engine, dir.path());

        // Day 3's preflight logs SealPartition(day 2), whose apply waits for
        // the parked day-1 seal to settle. The INSERT must NOT hold the
        // table commit guard across that wait: the seal worker's publish
        // needs the same guard and would deadlock after release.
        let (tx, rx) = mpsc::channel();
        let ins = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let r = engine.execute("INSERT INTO kc VALUES ('2026-01-07 09:00:00', 'AAA', 3.0)");
                let _ = tx.send(());
                r
            })
        };
        let early = rx.recv_timeout(Duration::from_millis(300)).is_ok();
        bg_seal::release_pause();
        assert!(
            !early,
            "day-3 INSERT must wait for the parked seal to settle"
        );
        rx.recv_timeout(Duration::from_secs(15)).expect(
            "day-3 INSERT hung: deadlock with bg-seal publish holding/needing commit guard",
        );
        ins.join().expect("insert thread").expect("day-3 insert");
        bg_seal::wait_all_settled(dir.path());
        assert_eq!(count(&engine, "kc"), 3);
    }

    #[test]
    fn keyed_on_conflict_insert_does_not_deadlock_with_bg_seal_publish() {
        let _g = seal_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (engine, _state) = repl_leader(dir.path(), "leader-keyed-upsert");
        park_day1_seal(&engine, dir.path());

        let (tx, rx) = mpsc::channel();
        let ins = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let r = engine.execute(
                    "INSERT INTO kc VALUES \
                     ('2026-01-06 09:00:00', 'AAA', 99.0), \
                     ('2026-01-07 09:00:00', 'AAA', 3.0) \
                     ON CONFLICT (sym, ts) DO NOTHING",
                );
                let _ = tx.send(());
                r
            })
        };
        let early = rx.recv_timeout(Duration::from_millis(300)).is_ok();
        bg_seal::release_pause();
        assert!(
            !early,
            "day-3 ON CONFLICT INSERT must wait for the parked seal to settle"
        );
        rx.recv_timeout(Duration::from_secs(15)).expect(
            "ON CONFLICT INSERT hung: deadlock with bg-seal publish holding/needing commit guard",
        );
        ins.join().expect("upsert thread").expect("upsert");
        bg_seal::wait_all_settled(dir.path());
        assert_eq!(count(&engine, "kc"), 3);
        let rows = value_rows(
            &engine,
            "SELECT px FROM kc WHERE ts = '2026-01-06 09:00:00' AND sym = 'AAA'",
        );
        assert_eq!(
            rows,
            vec![vec![Value::Float(2.0)]],
            "conflict row untouched"
        );
    }

    #[test]
    fn keyed_clustered_create_index_does_not_deadlock_with_bg_seal_publish() {
        let _g = seal_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (engine, _state) = repl_leader(dir.path(), "leader-keyed-ddl");
        park_day1_seal(&engine, dir.path());

        // CreateIndex's log apply is a non-append record: it waits for all
        // in-flight seals to settle. Holding the commit guard across the
        // log apply deadlocks against the parked seal's publish.
        let (tx, rx) = mpsc::channel();
        let ddl = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let r = engine.execute("CREATE INDEX idx_kc_px ON kc (px)");
                let _ = tx.send(());
                r
            })
        };
        let early = rx.recv_timeout(Duration::from_millis(300)).is_ok();
        bg_seal::release_pause();
        assert!(
            !early,
            "CREATE INDEX must wait for the parked seal to settle"
        );
        rx.recv_timeout(Duration::from_secs(15)).expect(
            "CREATE INDEX hung: deadlock with bg-seal publish holding/needing commit guard",
        );
        ddl.join().expect("ddl thread").expect("create index");
        bg_seal::wait_all_settled(dir.path());
        // The table remains usable after the DDL.
        ok(
            &engine,
            "INSERT INTO kc VALUES ('2026-01-08 09:00:00', 'AAA', 4.0)",
        );
        bg_seal::wait_all_settled(dir.path());
        assert_eq!(count(&engine, "kc"), 3);
    }

    #[test]
    fn keyed_insert_waiting_on_lock_honours_timeout_and_releases_locks() {
        let _g = seal_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (engine, _state) = repl_leader(dir.path(), "leader-keyed-cancel");
        park_day1_seal(&engine, dir.path());

        // First keyed INSERT holds the delete lock while waiting for the
        // parked seal settle.
        let (tx, rx) = mpsc::channel();
        let first = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let r = engine.execute("INSERT INTO kc VALUES ('2026-01-07 09:00:00', 'AAA', 3.0)");
                let _ = tx.send(());
                r
            })
        };
        assert!(
            rx.recv_timeout(Duration::from_millis(300)).is_err(),
            "first INSERT must wait for the parked seal"
        );

        // A second keyed INSERT queued behind it must honour cancellation
        // (statement timeout / disconnect) rather than hang, and must not
        // leave any lock held.
        let token = Arc::new(CancelToken::with_timeout(Duration::from_millis(150)));
        let t0 = std::time::Instant::now();
        let res = engine.execute_with_cancel(
            "INSERT INTO kc VALUES ('2026-01-07 10:00:00', 'BBB', 9.0)",
            token,
        );
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_secs(5),
            "cancellable INSERT queued on delete lock did not time out promptly: {elapsed:?}"
        );
        match res {
            Err(Error::Cancelled(_)) => {}
            other => panic!("expected Error::Cancelled under timeout, got {other:?}"),
        }

        bg_seal::release_pause();
        rx.recv_timeout(Duration::from_secs(15))
            .expect("first INSERT hung after pause release");
        first.join().expect("first thread").expect("first insert");
        bg_seal::wait_all_settled(dir.path());

        // Both locks were released: a later keyed INSERT succeeds.
        ok(
            &engine,
            "INSERT INTO kc VALUES ('2026-01-09 09:00:00', 'AAA', 4.0)",
        );
        bg_seal::wait_all_settled(dir.path());
        assert_eq!(
            count(&engine, "kc"),
            4,
            "AAA day1, AAA day2, AAA day7, AAA day9 (cancelled insert absent)"
        );
    }

    fn seed_replicated_day1(engine: &Engine, root: &std::path::Path) {
        create_keyed_clustered(engine);
        ok(
            engine,
            "INSERT INTO kc VALUES \
             ('2026-01-05 09:00:00', 'AAA', 1.0), \
             ('2026-01-05 10:00:00', 'BBB', 2.0)",
        );
        bg_seal::wait_all_settled(root);
    }

    #[test]
    fn replicated_update_waits_for_parked_seal_and_retries_without_poison() {
        let _g = seal_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (engine, state) = repl_leader(dir.path(), "leader-keyed-update-seal");
        seed_replicated_day1(&engine, dir.path());

        arm_update_pause_for("kc");
        let (upd_tx, upd_rx) = mpsc::channel();
        let upd = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let r = engine.execute("UPDATE kc SET px = 9.0 WHERE sym = 'AAA'");
                let _ = upd_tx.send(());
                r
            })
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !update_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "replicated UPDATE never reached its pause"
            );
            std::thread::sleep(Duration::from_millis(1));
        }

        // Park an explicit SEAL after its build (before its publish).
        bg_seal::set_pause(2);
        let (seal_tx, seal_rx) = mpsc::channel();
        let seal = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let r = engine.execute("SEAL TABLE kc FOR DATE '2026-01-05'");
                let _ = seal_tx.send(());
                r
            })
        };
        assert!(
            bg_seal::wait_pause(2, Duration::from_secs(10)),
            "explicit seal must park at the after-build pause"
        );

        // Resume the UPDATE: its replicated commit must wait for the parked
        // publish (holding the transport write lock must not deadlock it).
        release_update_pause();
        assert!(
            upd_rx.recv_timeout(Duration::from_millis(300)).is_err(),
            "replicated UPDATE must wait for the parked seal to settle"
        );

        bg_seal::release_pause();
        seal_rx
            .recv_timeout(Duration::from_secs(15))
            .expect("explicit SEAL hung");
        seal.join().expect("seal thread").expect("seal succeeds");
        upd_rx
            .recv_timeout(Duration::from_secs(15))
            .expect("replicated UPDATE hung waiting for seal settle");
        let res = upd.join().expect("update thread");
        assert!(
            matches!(res, Err(Error::SchemaChanged(_))),
            "UPDATE racing SEAL must abort retryably with SchemaChanged, got {res:?}"
        );
        assert!(
            state.apply_poison().is_none(),
            "layout race must not poison the leader: {:?}",
            state.apply_poison()
        );
        let rows = value_rows(&engine, "SELECT sym, px FROM kc ORDER BY sym");
        assert_eq!(
            rows,
            vec![
                vec![Value::Text("AAA".into()), Value::Float(1.0)],
                vec![Value::Text("BBB".into()), Value::Float(2.0)],
            ],
            "aborted UPDATE must not change rows"
        );

        // Retrying the UPDATE succeeds on the new layout.
        ok(&engine, "UPDATE kc SET px = 9.0 WHERE sym = 'AAA'");
        bg_seal::wait_all_settled(dir.path());
        let rows = value_rows(&engine, "SELECT sym, px FROM kc ORDER BY sym");
        assert_eq!(
            rows,
            vec![
                vec![Value::Text("AAA".into()), Value::Float(9.0)],
                vec![Value::Text("BBB".into()), Value::Float(2.0)],
            ]
        );
        assert_eq!(count(&engine, "kc"), 2);
    }

    #[test]
    fn replicated_delete_waits_for_parked_seal_and_retries_without_poison() {
        let _g = seal_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let (engine, state) = repl_leader(dir.path(), "leader-keyed-delete-seal");
        seed_replicated_day1(&engine, dir.path());

        arm_delete_pause_for("kc");
        let (del_tx, del_rx) = mpsc::channel();
        let del = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let r = engine.execute("DELETE FROM kc WHERE sym = 'AAA'");
                let _ = del_tx.send(());
                r
            })
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !delete_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "replicated DELETE never reached its pause"
            );
            std::thread::sleep(Duration::from_millis(1));
        }

        bg_seal::set_pause(2);
        let (seal_tx, seal_rx) = mpsc::channel();
        let seal = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let r = engine.execute("SEAL TABLE kc FOR DATE '2026-01-05'");
                let _ = seal_tx.send(());
                r
            })
        };
        assert!(
            bg_seal::wait_pause(2, Duration::from_secs(10)),
            "explicit seal must park at the after-build pause"
        );

        release_delete_pause();
        assert!(
            del_rx.recv_timeout(Duration::from_millis(300)).is_err(),
            "replicated DELETE must wait for the parked seal to settle"
        );

        bg_seal::release_pause();
        seal_rx
            .recv_timeout(Duration::from_secs(15))
            .expect("explicit SEAL hung");
        seal.join().expect("seal thread").expect("seal succeeds");
        del_rx
            .recv_timeout(Duration::from_secs(15))
            .expect("replicated DELETE hung waiting for seal settle");
        let res = del.join().expect("delete thread");
        assert!(
            matches!(res, Err(Error::SchemaChanged(_))),
            "DELETE racing SEAL must abort retryably with SchemaChanged, got {res:?}"
        );
        assert!(
            state.apply_poison().is_none(),
            "layout race must not poison the leader: {:?}",
            state.apply_poison()
        );
        assert_eq!(count(&engine, "kc"), 2, "aborted DELETE must keep rows");
        let rows = value_rows(&engine, "SELECT sym, px FROM kc ORDER BY sym");
        assert_eq!(
            rows,
            vec![
                vec![Value::Text("AAA".into()), Value::Float(1.0)],
                vec![Value::Text("BBB".into()), Value::Float(2.0)],
            ]
        );

        ok(&engine, "DELETE FROM kc WHERE sym = 'AAA'");
        bg_seal::wait_all_settled(dir.path());
        assert_eq!(count(&engine, "kc"), 1);
        let rows = value_rows(&engine, "SELECT sym, px FROM kc");
        assert_eq!(
            rows,
            vec![vec![Value::Text("BBB".into()), Value::Float(2.0)]],
            "retried DELETE removes the intended row only"
        );
    }
}

// ---------------------------------------------------------------------------
// #16: SAMPLE BY FILL range per key within filtered rows
// ---------------------------------------------------------------------------

/// FILL emits empty buckets only between each key's first and last observed
/// bucket *within the filtered rows*: rows rejected by WHERE (earlier or
/// later buckets) must not widen the emitted range, and a key with a single
/// observed bucket emits no neighbours.
#[test]
fn sample_by_fill_range_is_per_key_within_filtered_rows() {
    for (label, engine) in [
        ("mem", Engine::in_memory()),
        (
            "disk",
            Engine::open(tempfile::tempdir().expect("tempdir").path()).expect("open"),
        ),
    ] {
        ok(&engine, "CREATE TABLE f (ts TIMESTAMP, sym SYMBOL, v LONG)");
        ok(
            &engine,
            "INSERT INTO f VALUES \
             ('2026-01-05 06:10:00', 'A', -1), \
             ('2026-01-05 08:10:00', 'A', 2), \
             ('2026-01-05 10:10:00', 'A', 3), \
             ('2026-01-05 12:10:00', 'A', -4), \
             ('2026-01-05 09:10:00', 'B', 5), \
             ('2026-01-05 05:10:00', 'B', -6), \
             ('2026-01-05 11:10:00', 'B', -7), \
             ('2026-01-05 07:10:00', 'C', 8), \
             ('2026-01-05 09:10:00', 'C', 9), \
             ('2026-01-05 13:10:00', 'C', 10)",
        );

        let rows = text_rows(
            &engine,
            "SELECT ts, sym, COUNT(*), SUM(v) FROM f WHERE v > 0 \
             SAMPLE BY 1h FILL(NULL) ORDER BY ts, sym",
        );
        // A: filtered observed buckets 08:00 and 10:00 -> 08,09,10 only
        //    (06:00 and 12:00 rejected by WHERE must not widen the range).
        // B: single filtered observed bucket 09:00 -> just 09.
        // C: observed 07:00, 09:00, 13:00 -> 07..13 with fills between.
        let expected = vec![
            // 07:00 C observed
            (some("2026-01-05 07:00:00"), some("C"), some("1"), some("8")),
            // 08:00 A observed, C fill
            (some("2026-01-05 08:00:00"), some("A"), some("1"), some("2")),
            (some("2026-01-05 08:00:00"), some("C"), some("0"), None),
            // 09:00 A fill, B observed, C observed
            (some("2026-01-05 09:00:00"), some("A"), some("0"), None),
            (some("2026-01-05 09:00:00"), some("B"), some("1"), some("5")),
            (some("2026-01-05 09:00:00"), some("C"), some("1"), some("9")),
            // 10:00 A observed, C fill
            (some("2026-01-05 10:00:00"), some("A"), some("1"), some("3")),
            (some("2026-01-05 10:00:00"), some("C"), some("0"), None),
            // 11:00 C fill
            (some("2026-01-05 11:00:00"), some("C"), some("0"), None),
            // 12:00 C fill; A's 12:00 row was filtered out
            (some("2026-01-05 12:00:00"), some("C"), some("0"), None),
            // 13:00 C observed
            (
                some("2026-01-05 13:00:00"),
                some("C"),
                some("1"),
                some("10"),
            ),
        ];
        let got: Vec<_> = rows
            .iter()
            .map(|r| (r[0].clone(), r[1].clone(), r[2].clone(), r[3].clone()))
            .collect();
        assert_eq!(
            got, expected,
            "{label}: FILL range must be per key over filtered rows"
        );

        // The same range holds for FILL(PREV): no buckets outside A 08..10,
        // B 09..09, C 07..13.
        let rows = text_rows(
            &engine,
            "SELECT ts, sym, COUNT(*) FROM f WHERE v > 0 \
             SAMPLE BY 1h FILL(PREV) ORDER BY ts, sym",
        );
        let keys: Vec<(Option<String>, Option<String>)> =
            rows.iter().map(|r| (r[0].clone(), r[1].clone())).collect();
        assert_eq!(
            keys,
            expected
                .iter()
                .map(|t| (t.0.clone(), t.1.clone()))
                .collect::<Vec<_>>()
        );
    }
}
