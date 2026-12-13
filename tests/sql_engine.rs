//! Integration tests for the Phase 2a SQL engine (`Engine`): CRUD on both
//! backends, expressions, aggregates, pruning statistics, on-disk column
//! pruning, insert visibility, error handling, concurrency, and a
//! ≥2M-row parallel-vs-naive equivalence check.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use esuyo_tsdb::{
    Batch, ColumnData, ColumnDef, ColumnType, Database, Date, Engine, Error, QueryResult, Value,
};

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

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

/// Run `f` against a fresh in-memory engine and a fresh on-disk engine.
fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    f(&engine);
}

#[test]
fn engine_is_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Engine>();
}

/// Design §5.1 at the SQL layer: inserting the genuine `bigint`
/// minimum (`i64::MIN`, via arithmetic — the literal spelling may
/// parse as a float) is `22003`, never a silent NULL; an explicit
/// NULL and `i64::MAX` still insert.
#[test]
fn insert_long_minimum_errors_overflow_both_backends() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (ts TIMESTAMP, qty LONG)");
        let err = engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 0 - 9223372036854775807 - 1)")
            .expect_err("i64::MIN insert must error");
        assert!(
            matches!(err, Error::Overflow(ref m) if m.contains("bigint out of range")),
            "expected Overflow(bigint out of range), got {err:?}"
        );
        ok(engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', NULL)");
        ok(
            engine,
            "INSERT INTO t VALUES ('2026-12-11 10:01:00', 9223372036854775807)",
        );
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM t"),
            vec![vec![Value::Long(2)]]
        );
    });
}

#[test]
fn basic_crud_both_backends() {
    both_backends(|engine| {
        match ok(
            engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, up BOOLEAN)",
        ) {
            QueryResult::Command {
                tag,
                rows_affected: 0,
            } => assert_eq!(tag, "CREATE TABLE"),
            other => panic!("unexpected CREATE result: {other:?}"),
        }
        match ok(
            engine,
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 191.5, 100, true), \
             ('2026-12-11 10:01:00', 'MSFT', 402.25, 50, false), \
             ('2026-12-12 09:30:00', 'AAPL', 193.0, 200, true)",
        ) {
            QueryResult::Command { tag, rows_affected } => {
                assert_eq!(tag, "INSERT");
                assert_eq!(rows_affected, 3);
            }
            other => panic!("unexpected INSERT result: {other:?}"),
        }

        // Full scan in storage order.
        assert_eq!(
            text_rows(engine, "SELECT sym, px, qty, up FROM trades"),
            vec![
                vec![some("AAPL"), some("191.5"), some("100"), some("t")],
                vec![some("MSFT"), some("402.25"), some("50"), some("f")],
                vec![some("AAPL"), some("193"), some("200"), some("t")],
            ]
        );

        // Timestamp rendering is Postgres-style with microseconds.
        assert_eq!(
            text_rows(engine, "SELECT ts FROM trades WHERE qty = 100"),
            vec![vec![some("2026-12-11 10:00:00.000000")]]
        );

        // Filtering, ordering, limit/offset.
        assert_eq!(
            text_rows(
                engine,
                "SELECT qty FROM trades ORDER BY px DESC LIMIT 2 OFFSET 1"
            ),
            vec![vec![some("200")], vec![some("100")]]
        );
        assert_eq!(
            text_rows(engine, "SELECT DISTINCT sym FROM trades ORDER BY sym"),
            vec![vec![some("AAPL")], vec![some("MSFT")]]
        );
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM trades WHERE sym = 'AAPL'"),
            vec![vec![Value::Long(2)]]
        );

        // INSERT ... SELECT into a new table, then DROP.
        ok(
            engine,
            "CREATE TABLE copy (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, up BOOLEAN)",
        );
        match ok(
            engine,
            "INSERT INTO copy SELECT * FROM trades WHERE sym = 'MSFT'",
        ) {
            QueryResult::Command {
                rows_affected: 1, ..
            } => {}
            other => panic!("unexpected INSERT SELECT result: {other:?}"),
        }
        assert_eq!(
            text_rows(engine, "SELECT sym, px FROM copy"),
            vec![vec![some("MSFT"), some("402.25")]]
        );
        ok(engine, "DROP TABLE copy");
        assert!(matches!(
            engine.execute("SELECT * FROM copy"),
            Err(Error::TableNotFound(_))
        ));
    });
}

#[test]
fn expressions_and_scalar_functions() {
    let engine = Engine::in_memory();
    let cases: &[(&str, Vec<Vec<Option<String>>>)] = &[
        ("SELECT 1 + 2 * 3", vec![vec![some("7")]]),
        ("SELECT (1 + 2) * 3", vec![vec![some("9")]]),
        ("SELECT 7 / 2", vec![vec![some("3")]]),
        ("SELECT 7.0 / 2", vec![vec![some("3.5")]]),
        ("SELECT 7 % 3", vec![vec![some("1")]]),
        ("SELECT -5 + 3", vec![vec![some("-2")]]),
        ("SELECT 1 < 2", vec![vec![some("t")]]),
        ("SELECT 1 = 1 AND 2 = 3", vec![vec![some("f")]]),
        ("SELECT NOT (1 = 2)", vec![vec![some("t")]]),
        ("SELECT NULL IS NULL", vec![vec![some("t")]]),
        ("SELECT 5 IS NOT NULL", vec![vec![some("t")]]),
        ("SELECT NULL + 1", vec![vec![None]]),
        (
            "SELECT CASE WHEN 1 > 2 THEN 'a' WHEN 2 > 1 THEN 'b' ELSE 'c' END",
            vec![vec![some("b")]],
        ),
        // PG float8->int8 cast rounds (ties to even); it does not truncate.
        ("SELECT CAST(1.9 AS LONG)", vec![vec![some("2")]]),
        ("SELECT CAST('42' AS LONG)", vec![vec![some("42")]]),
        ("SELECT abs(-4)", vec![vec![some("4")]]),
        ("SELECT abs(-4.5)", vec![vec![some("4.5")]]),
        ("SELECT floor(1.9)", vec![vec![some("1")]]),
        ("SELECT ceil(1.1)", vec![vec![some("2")]]),
        ("SELECT round(2.6)", vec![vec![some("3")]]),
        ("SELECT sqrt(16.0)", vec![vec![some("4")]]),
        ("SELECT ln(1.0)", vec![vec![some("0")]]),
        ("SELECT exp(0.0)", vec![vec![some("1")]]),
        ("SELECT power(2, 10)", vec![vec![some("1024")]]),
        ("SELECT 2 ^ 10", vec![vec![some("1024")]]),
        ("SELECT coalesce(NULL, 5)", vec![vec![some("5")]]),
        ("SELECT coalesce(NULL, NULL)", vec![vec![None]]),
        ("SELECT nullif(3, 3)", vec![vec![None]]),
        ("SELECT nullif(3, 4)", vec![vec![some("3")]]),
        ("SELECT lower('AbC')", vec![vec![some("abc")]]),
        ("SELECT upper('AbC')", vec![vec![some("ABC")]]),
        ("SELECT length('hello')", vec![vec![some("5")]]),
        ("SELECT concat('a', 'b')", vec![vec![some("ab")]]),
        ("SELECT 'a' || 'b' || 'c'", vec![vec![some("abc")]]),
        (
            "SELECT extract(year FROM CAST('2026-12-11 10:00:00' AS TIMESTAMP))",
            vec![vec![some("2026")]],
        ),
        (
            "SELECT extract(month FROM CAST('2026-12-11 10:00:00' AS TIMESTAMP))",
            vec![vec![some("12")]],
        ),
        (
            "SELECT date_trunc('day', CAST('2026-12-11 10:20:30' AS TIMESTAMP))",
            vec![vec![some("2026-12-11 00:00:00.000000")]],
        ),
        ("SELECT 1 IN (1, 2, 3)", vec![vec![some("t")]]),
        ("SELECT 4 IN (1, 2, 3)", vec![vec![some("f")]]),
        ("SELECT 2 BETWEEN 1 AND 3", vec![vec![some("t")]]),
        ("SELECT 'AAPL' LIKE 'AA%'", vec![vec![some("t")]]),
        ("SELECT 'AAPL' LIKE 'aa%'", vec![vec![some("f")]]),
        ("SELECT 'aapl' ILIKE 'AA%'", vec![vec![some("t")]]),
    ];
    for (sql, expected) in cases {
        assert_eq!(&text_rows(&engine, sql), expected, "SQL: {sql}");
    }

    // Float division by zero is IEEE infinity, not an error.
    let rows = value_rows(&engine, "SELECT 1.0 / 0.0");
    assert!(matches!(rows[0][0], Value::Float(f) if f.is_infinite() && f > 0.0));

    // Integer division by zero is an error.
    assert!(matches!(
        engine.execute("SELECT 1 / 0"),
        Err(Error::DivisionByZero)
    ));
    assert!(matches!(
        engine.execute("SELECT 1 % 0"),
        Err(Error::DivisionByZero)
    ));

    // now() yields the current timestamp; just check the year is sane.
    let rows = value_rows(&engine, "SELECT extract(year FROM now())");
    match &rows[0][0] {
        Value::Long(y) => assert!((2024..=2100).contains(y), "year {y}"),
        other => panic!("expected Long year, got {other:?}"),
    }
}

#[test]
fn aggregates_group_by_having() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        );
        ok(
            engine,
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 10.0, 100), \
             ('2026-12-11 10:01:00', 'AAPL', 20.0, NULL), \
             ('2026-12-11 10:02:00', 'MSFT', 30.0, 50), \
             ('2026-12-11 10:03:00', 'MSFT', NULL, 70), \
             ('2026-12-11 10:04:00', 'TSLA', NULL, NULL)",
        );

        // Ungrouped aggregates over the whole table.
        assert_eq!(
            text_rows(
                engine,
                "SELECT COUNT(*), COUNT(px), COUNT(DISTINCT sym), SUM(px), SUM(qty), \
                 MIN(px), MAX(px), AVG(qty), FIRST(sym), LAST(sym) FROM t"
            ),
            vec![vec![
                some("5"),
                some("3"),
                some("3"),
                some("60"),
                some("220"),
                some("10"),
                some("30"),
                some("73.33333333333333"),
                some("AAPL"),
                some("TSLA"),
            ]]
        );

        // Grouped: sum over an all-NULL group is NULL; count(px) skips NULLs.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, COUNT(*), COUNT(px), SUM(px), AVG(px) FROM t \
                 GROUP BY sym ORDER BY sym"
            ),
            vec![
                vec![some("AAPL"), some("2"), some("2"), some("30"), some("15")],
                vec![some("MSFT"), some("2"), some("1"), some("30"), some("30")],
                vec![some("TSLA"), some("1"), some("0"), None, None],
            ]
        );

        // HAVING filters groups.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym FROM t GROUP BY sym HAVING COUNT(*) > 1 ORDER BY sym"
            ),
            vec![vec![some("AAPL")], vec![some("MSFT")]]
        );

        // Group-by over an expression.
        assert_eq!(
            text_rows(
                engine,
                "SELECT date_trunc('day', ts) AS d, COUNT(*) FROM t GROUP BY d ORDER BY d"
            ),
            vec![vec![some("2026-12-11 00:00:00.000000"), some("5")]]
        );

        // Aggregates over an empty table still emit one row (no GROUP BY).
        ok(engine, "CREATE TABLE empty_t (ts TIMESTAMP, px DOUBLE)");
        assert_eq!(
            text_rows(engine, "SELECT COUNT(*), SUM(px), AVG(px) FROM empty_t"),
            vec![vec![some("0"), None, None]]
        );
        // ...but a grouped query over an empty table emits no rows.
        assert_eq!(
            text_rows(engine, "SELECT px, COUNT(*) FROM empty_t GROUP BY px"),
            Vec::<Vec<Option<String>>>::new()
        );
    });
}

fn seed_five_days(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE m (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    for day in 8..=12u8 {
        ok(
            engine,
            &format!(
                "INSERT INTO m VALUES ('2026-12-{day:02} 10:00:00', 'AAPL', 10.5, 1), \
                 ('2026-12-{day:02} 11:00:00', 'MSFT', 20.5, 2)"
            ),
        );
    }
}

#[test]
fn partition_pruning_stats() {
    both_backends(|engine| {
        seed_five_days(engine);

        let query = "SELECT COUNT(*) FROM m \
                     WHERE ts >= '2026-12-09 00:00:00' AND ts < '2026-12-11 00:00:00'";
        let (result, stats) = engine.execute_with_stats(query).expect("range query");
        assert_eq!(stats.partitions_total, 5);
        assert_eq!(stats.partitions_scanned, 2, "stats: {stats:?}");
        assert_eq!(stats.rows_scanned, 4);
        match result {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.to_text_rows(), vec![vec![some("4")]]);
            }
            other => panic!("expected rows, got {other:?}"),
        }

        // A range entirely outside the data scans nothing.
        let (_, stats) = engine
            .execute_with_stats(
                "SELECT COUNT(*) FROM m WHERE ts >= '2027-01-01 00:00:00' \
                 AND ts < '2027-01-02 00:00:00'",
            )
            .expect("out of range");
        assert_eq!(stats.partitions_total, 5);
        assert_eq!(stats.partitions_scanned, 0);
        assert_eq!(stats.rows_scanned, 0);

        // No predicate: everything is scanned.
        let (_, stats) = engine
            .execute_with_stats("SELECT COUNT(*) FROM m")
            .expect("full scan");
        assert_eq!(stats.partitions_scanned, 5);
        assert_eq!(stats.rows_scanned, 10);
    });
}

#[test]
fn unknown_symbol_short_circuits_scan() {
    both_backends(|engine| {
        seed_five_days(engine);

        let (result, stats) = engine
            .execute_with_stats("SELECT * FROM m WHERE sym = 'NOPE'")
            .expect("unknown symbol");
        assert_eq!(stats.partitions_scanned, 0);
        assert_eq!(stats.rows_scanned, 0);
        match result {
            QueryResult::Rows(rs) => assert_eq!(rs.row_count(), 0),
            other => panic!("expected rows, got {other:?}"),
        }

        // GROUP BY-less aggregates still emit their single row.
        let (result, stats) = engine
            .execute_with_stats("SELECT COUNT(*) FROM m WHERE sym IN ('NOPE', 'ZZZZ')")
            .expect("unknown symbol IN");
        assert_eq!(stats.partitions_scanned, 0);
        match result {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.to_text_rows(), vec![vec![some("0")]]);
            }
            other => panic!("expected rows, got {other:?}"),
        }

        // A known symbol scans normally.
        let (_, stats) = engine
            .execute_with_stats("SELECT * FROM m WHERE sym = 'AAPL'")
            .expect("known symbol");
        assert_eq!(stats.partitions_scanned, 5);
    });
}

#[test]
fn disk_column_pruning_stats() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    ok(
        &engine,
        "CREATE TABLE m (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO m VALUES ('2026-12-11 10:00:00', 'AAPL', 10.5, 7)",
    );

    let (_, stats) = engine
        .execute_with_stats("SELECT px FROM m")
        .expect("px only");
    assert_eq!(stats.columns_opened, vec!["px".to_string()]);

    let (_, stats) = engine
        .execute_with_stats("SELECT px FROM m WHERE qty > 0")
        .expect("px + qty");
    let mut opened = stats.columns_opened.clone();
    opened.sort();
    assert_eq!(opened, vec!["px".to_string(), "qty".to_string()]);
}

#[test]
fn insert_then_select_visibility_on_disk() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
    ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.5)");

    // A query opens (mmaps) the partition...
    assert_eq!(
        text_rows(&engine, "SELECT COUNT(*) FROM t"),
        vec![vec![some("1")]]
    );
    // ...and rows inserted afterwards into the same partition are visible.
    ok(&engine, "INSERT INTO t VALUES ('2026-12-11 11:00:00', 2.5)");
    assert_eq!(
        text_rows(&engine, "SELECT COUNT(*), SUM(px) FROM t"),
        vec![vec![some("2"), some("4")]]
    );

    // Reopening the root discovers the table.
    drop(engine);
    let engine = Engine::open(dir.path()).expect("reopen");
    assert_eq!(
        text_rows(&engine, "SELECT COUNT(*) FROM t"),
        vec![vec![some("2")]]
    );
}

#[test]
fn ddl_variants_and_insert_column_lists() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE IF NOT EXISTS t (ts TIMESTAMP, sym VARCHAR, px FLOAT, qty BIGINT)",
        );
        // IF NOT EXISTS on an existing table is a no-op.
        ok(
            engine,
            "CREATE TABLE IF NOT EXISTS t (ts TIMESTAMP, sym VARCHAR, px FLOAT, qty BIGINT)",
        );

        // Subset column list: remaining columns default to NULL.
        ok(
            engine,
            "INSERT INTO t (ts, px) VALUES ('2026-12-11 10:00:00', 3.5)",
        );
        assert_eq!(
            text_rows(engine, "SELECT sym, qty FROM t"),
            vec![vec![None, None]]
        );

        // Duplicate CREATE without flags is an error.
        assert!(matches!(
            engine.execute("CREATE TABLE t (ts TIMESTAMP)"),
            Err(Error::TableExists(_))
        ));

        // OR REPLACE drops and recreates.
        ok(
            engine,
            "CREATE OR REPLACE TABLE t (ts TIMESTAMP, px DOUBLE)",
        );
        assert_eq!(
            text_rows(engine, "SELECT COUNT(*) FROM t"),
            vec![vec![some("0")]]
        );

        ok(engine, "DROP TABLE IF EXISTS t");
        ok(engine, "DROP TABLE IF EXISTS t");
        assert!(matches!(
            engine.execute("DROP TABLE t"),
            Err(Error::TableNotFound(_))
        ));
    });
}

#[test]
fn errors_are_reported_not_panicked() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 1.5, 2)",
    );

    // Parse errors.
    assert!(matches!(
        engine.execute("SELECT FROM"),
        Err(Error::Parse(_))
    ));
    assert!(matches!(
        engine.execute("SELECT 1; SELECT 2"),
        Err(Error::Parse(_))
    ));
    assert!(matches!(engine.execute(""), Err(Error::Parse(_))));

    // Unsupported constructs. (Joins, UNIONs and uncorrelated
    // subqueries are supported since Phase 2b; correlated subqueries
    // and RIGHT/FULL joins remain Unsupported.)
    for sql in [
        "SELECT * FROM t x WHERE EXISTS (SELECT 1 FROM t y WHERE y.qty = x.qty)",
        "SELECT * FROM t RIGHT JOIN t AS u ON t.qty = u.qty",
        "SELECT * FROM t WHERE ROW_NUMBER() OVER (ORDER BY ts) > 1",
        "SELECT SUM(DISTINCT qty) FROM t",
        "UPDATE t SET px = 1",
        "DELETE FROM t",
    ] {
        match engine.execute(sql) {
            Err(Error::Unsupported(_)) => {}
            other => panic!("expected Unsupported for {sql:?}, got {other:?}"),
        }
    }

    // Type errors.
    assert!(matches!(
        engine.execute("SELECT 'a' + 1"),
        Err(Error::TypeError(_))
    ));
    assert!(matches!(
        engine.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 1.5, 'not-a-number')"),
        Err(Error::TypeError(_)) | Err(Error::Parse(_))
    ));
    assert!(matches!(
        engine.execute("INSERT INTO t VALUES (NULL, 'AAPL', 1.5, 2)"),
        Err(Error::TypeError(_))
    ));
    assert!(matches!(
        engine.execute("SELECT px FROM t WHERE px"),
        Err(Error::TypeError(_))
    ));

    // Unknown names.
    assert!(matches!(
        engine.execute("SELECT nope FROM t"),
        Err(Error::UnknownColumn(_))
    ));
    assert!(matches!(
        engine.execute("INSERT INTO nope VALUES (1)"),
        Err(Error::TableNotFound(_))
    ));

    // Grouped-query validation: px is not grouped.
    assert!(matches!(
        engine.execute("SELECT px, COUNT(*) FROM t GROUP BY sym"),
        Err(Error::TypeError(_))
    ));

    // Integer sum overflow.
    ok(&engine, "CREATE TABLE big (ts TIMESTAMP, v LONG)");
    ok(
        &engine,
        "INSERT INTO big VALUES ('2026-12-11 10:00:00', 9223372036854775807), \
         ('2026-12-11 10:01:00', 9223372036854775807)",
    );
    assert!(matches!(
        engine.execute("SELECT SUM(v) FROM big"),
        Err(Error::Overflow(_))
    ));
}

#[test]
fn concurrent_readers_and_writer() {
    let engine = Arc::new(Engine::in_memory());
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)",
    );

    let mut handles = Vec::new();
    for worker in 0..4 {
        let engine = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            for i in 0..50 {
                let day = 11 + (worker % 2);
                ok(
                    &engine,
                    &format!(
                        "INSERT INTO t VALUES ('2026-12-{day:02} 10:{i:02}:00', 'AAPL', {n})",
                        n = worker * 50 + i
                    ),
                );
                let rows = value_rows(&engine, "SELECT COUNT(*) FROM t");
                assert!(matches!(rows[0][0], Value::Long(_)));
            }
        }));
    }
    for handle in handles {
        handle.join().expect("worker panicked");
    }
    assert_eq!(
        text_rows(&engine, "SELECT COUNT(*), SUM(qty) FROM t"),
        vec![vec![some("200"), some("19900")]]
    );
}

/// Days-from-civil (Howard Hinnant's algorithm), for building timestamps.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

#[test]
fn parallel_aggregates_match_naive_over_2m_rows() {
    const ROWS_PER_DAY: usize = 500_000;
    const DAYS: [(u16, u8, u8); 4] = [(2026, 12, 8), (2026, 12, 9), (2026, 12, 10), (2026, 12, 11)];
    const SYMBOLS: [&str; 8] = [
        "AAPL", "MSFT", "TSLA", "AMZN", "GOOG", "META", "NVDA", "NFLX",
    ];
    const NS_PER_DAY: i64 = 86_400_000_000_000;

    // Naive accumulators computed while generating the rows.
    let mut naive_count: i64 = 0;
    let mut naive_sum_px: f64 = 0.0;
    let mut naive_sum_qty: i128 = 0;
    let mut naive_filtered: i64 = 0;
    let mut per_sym_count: BTreeMap<String, i64> = BTreeMap::new();
    let mut per_sym_sum: BTreeMap<String, f64> = BTreeMap::new();

    let dir = tempfile::tempdir().expect("tempdir");
    {
        let db = Database::open(dir.path()).expect("open db");
        let mut table = db
            .create_table(
                "big",
                vec![
                    ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                    ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                    ColumnDef::new("px", ColumnType::Float).unwrap(),
                    ColumnDef::new("qty", ColumnType::Long).unwrap(),
                ],
            )
            .expect("create table");
        let mut rng = XorShift(0x9E37_79B9_7F4A_7C15);
        for (year, month, day) in DAYS {
            let date = Date::new(year, month, day).expect("date");
            let day_start =
                days_from_civil(i64::from(year), i64::from(month), i64::from(day)) * NS_PER_DAY;
            let mut done = 0usize;
            while done < ROWS_PER_DAY {
                let batch_len = 100_000.min(ROWS_PER_DAY - done);
                let mut ts = Vec::with_capacity(batch_len);
                let mut sym = Vec::with_capacity(batch_len);
                let mut px = Vec::with_capacity(batch_len);
                let mut qty = Vec::with_capacity(batch_len);
                for i in 0..batch_len {
                    let r = rng.next();
                    let sym_idx = (r % 8) as usize;
                    // Exact-binary fractions keep f64 sums reproducible.
                    let price = ((r >> 8) % 1000) as f64 * 0.25 + sym_idx as f64 * 0.5;
                    let q = ((r >> 20) % 97) as i64 - 48;
                    let t = day_start + (i as i64) * 1_000_000; // 1ms apart

                    naive_count += 1;
                    naive_sum_px += price;
                    naive_sum_qty += i128::from(q);
                    if q > 0 {
                        naive_filtered += 1;
                    }
                    *per_sym_count
                        .entry(SYMBOLS[sym_idx].to_string())
                        .or_default() += 1;
                    *per_sym_sum.entry(SYMBOLS[sym_idx].to_string()).or_default() += price;

                    ts.push(t);
                    sym.push(Some(SYMBOLS[sym_idx].to_string()));
                    px.push(price);
                    qty.push(q);
                }
                table
                    .append(
                        date,
                        Batch::new(vec![
                            ColumnData::Timestamp(ts),
                            ColumnData::SymbolStr(sym),
                            ColumnData::Float(px),
                            ColumnData::Long(qty),
                        ]),
                    )
                    .expect("append");
                done += batch_len;
            }
        }
        table.flush().expect("flush");
    }

    let engine = Engine::open(dir.path()).expect("open engine");
    let (result, stats) = engine
        .execute_with_stats("SELECT COUNT(*), SUM(px), SUM(qty), MIN(px), MAX(px) FROM big")
        .expect("aggregate query");
    assert_eq!(stats.partitions_scanned, 4);
    assert_eq!(stats.rows_scanned, 2_000_000);
    match result {
        QueryResult::Rows(rs) => {
            let rows = rs.rows();
            assert_eq!(rows[0][0], Value::Long(naive_count));
            match &rows[0][1] {
                Value::Float(v) => {
                    let tol = naive_sum_px.abs() * 1e-9 + 1e-9;
                    assert!(
                        (v - naive_sum_px).abs() <= tol,
                        "sum(px) {v} vs {naive_sum_px}"
                    );
                }
                other => panic!("expected Float sum, got {other:?}"),
            }
            assert_eq!(rows[0][2], Value::Long(naive_sum_qty as i64));
            assert!(matches!(rows[0][3], Value::Float(_)));
            assert!(matches!(rows[0][4], Value::Float(_)));
        }
        other => panic!("expected rows, got {other:?}"),
    }

    // Filtered count (also exercises partition pruning on the first day).
    assert_eq!(
        value_rows(&engine, "SELECT COUNT(*) FROM big WHERE qty > 0"),
        vec![vec![Value::Long(naive_filtered)]]
    );

    // Per-symbol grouped sums vs naive.
    let grouped = value_rows(
        &engine,
        "SELECT sym, COUNT(*), SUM(px) FROM big GROUP BY sym ORDER BY sym",
    );
    assert_eq!(grouped.len(), SYMBOLS.len());
    for row in &grouped {
        let (Value::Text(sym), Value::Long(count), Value::Float(sum)) = (&row[0], &row[1], &row[2])
        else {
            panic!("unexpected grouped row: {row:?}");
        };
        assert_eq!(*count, per_sym_count[sym.as_str()], "count for {sym}");
        let expected = per_sym_sum[sym.as_str()];
        let tol = expected.abs() * 1e-9 + 1e-9;
        assert!(
            (sum - expected).abs() <= tol,
            "sum for {sym}: {sum} vs {expected}"
        );
    }
}

// ---------------------------------------------------------------------------
// Differential test: typed kernels vs a naive per-row in-test evaluator
// over a seeded random 500k-row table (4 partitions, ~10% NULLs in every
// nullable column, 300 symbols). The naive side shares no code with the
// engine: it folds expected results row by row in storage order.
// ---------------------------------------------------------------------------

type ArgFn = Box<dyn Fn(&GenRow) -> Option<Value>>;
type KeyFn = Box<dyn Fn(&GenRow) -> Vec<Value>>;

struct GenRow {
    ts: Option<i64>,
    sym: Option<String>,
    px: Option<f64>,
    qty: Option<i64>,
    up: bool,
}

#[derive(Clone)]
enum NAgg {
    CountStar,
    Count(usize),
    CountDistinct(usize),
    SumF(usize),
    SumI(usize),
    AvgF(usize),
    AvgI(usize),
    Min(usize),
    Max(usize),
    First(usize),
    Last(usize),
}

enum NAcc {
    Count(u64),
    Distinct(HashSet<String>, u64),
    SumF(f64, u64),
    SumI(i128, u64),
    MinMax(Option<Value>, bool),
    First(Option<Value>),
    Last(Option<Value>),
}

fn nfresh(spec: &NAgg) -> NAcc {
    match spec {
        NAgg::CountStar | NAgg::Count(_) => NAcc::Count(0),
        NAgg::CountDistinct(_) => NAcc::Distinct(HashSet::new(), 0),
        NAgg::SumF(_) | NAgg::AvgF(_) => NAcc::SumF(0.0, 0),
        NAgg::SumI(_) | NAgg::AvgI(_) => NAcc::SumI(0, 0),
        NAgg::Min(_) => NAcc::MinMax(None, false),
        NAgg::Max(_) => NAcc::MinMax(None, true),
        NAgg::First(_) => NAcc::First(None),
        NAgg::Last(_) => NAcc::Last(None),
    }
}

fn ncmp(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Long(x), Value::Long(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
        (Value::Text(x), Value::Text(y)) => x.cmp(y),
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::Timestamp(x), Value::Timestamp(y)) => x.cmp(y),
        _ => Ordering::Equal,
    }
}

fn nupdate(spec: &NAgg, acc: &mut NAcc, args: &[ArgFn], row: &GenRow) {
    match spec {
        NAgg::CountStar => {
            if let NAcc::Count(n) = acc {
                *n += 1;
            }
        }
        NAgg::Count(i) => {
            if args[*i](row).is_some() {
                if let NAcc::Count(n) = acc {
                    *n += 1;
                }
            }
        }
        NAgg::CountDistinct(i) => {
            if let Some(v) = args[*i](row) {
                if let NAcc::Distinct(set, n) = acc {
                    if set.insert(format!("{v:?}")) {
                        *n += 1;
                    }
                }
            }
        }
        NAgg::SumF(i) | NAgg::AvgF(i) => {
            if let Some(Value::Float(f)) = args[*i](row) {
                if let NAcc::SumF(s, n) = acc {
                    *s += f;
                    *n += 1;
                }
            }
        }
        NAgg::SumI(i) | NAgg::AvgI(i) => {
            if let Some(Value::Long(x)) = args[*i](row) {
                if let NAcc::SumI(s, n) = acc {
                    *s += i128::from(x);
                    *n += 1;
                }
            }
        }
        NAgg::Min(i) | NAgg::Max(i) => {
            if let Some(v) = args[*i](row) {
                if let NAcc::MinMax(best, is_max) = acc {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            let ord = ncmp(&v, cur);
                            if *is_max {
                                ord == Ordering::Greater
                            } else {
                                ord == Ordering::Less
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
            }
        }
        NAgg::First(i) => {
            if let (Some(v), NAcc::First(slot)) = (args[*i](row), acc) {
                if slot.is_none() {
                    *slot = Some(v);
                }
            }
        }
        NAgg::Last(i) => {
            if let (Some(v), NAcc::Last(slot)) = (args[*i](row), acc) {
                *slot = Some(v);
            }
        }
    }
}

fn nfinal(spec: &NAgg, acc: &NAcc) -> Value {
    match (spec, acc) {
        (_, NAcc::Count(n)) => Value::Long(*n as i64),
        (_, NAcc::Distinct(_, n)) => Value::Long(*n as i64),
        (NAgg::SumF(_), NAcc::SumF(s, n)) => {
            if *n == 0 || s.is_nan() {
                Value::Null
            } else {
                Value::Float(*s)
            }
        }
        (NAgg::AvgF(_), NAcc::SumF(s, n)) => {
            if *n == 0 {
                Value::Null
            } else {
                Value::Float(s / *n as f64)
            }
        }
        (NAgg::SumI(_), NAcc::SumI(s, n)) => {
            if *n == 0 {
                Value::Null
            } else {
                Value::Long(i64::try_from(*s).expect("sum fits i64 in test data"))
            }
        }
        (NAgg::AvgI(_), NAcc::SumI(s, n)) => {
            if *n == 0 {
                Value::Null
            } else {
                Value::Float(*s as f64 / *n as f64)
            }
        }
        (_, NAcc::MinMax(best, _)) => best.clone().unwrap_or(Value::Null),
        (_, NAcc::First(slot)) => slot.clone().unwrap_or(Value::Null),
        (_, NAcc::Last(slot)) => slot.clone().unwrap_or(Value::Null),
        // Mismatched spec/accumulator pairs never occur (nfresh pairs
        // them); present for exhaustiveness.
        _ => Value::Null,
    }
}

/// Naive grouped/ungrouped aggregate evaluation in storage order.
fn naive_query(
    rows: &[GenRow],
    keep: &dyn Fn(&GenRow) -> bool,
    key: &dyn Fn(&GenRow) -> Vec<Value>,
    grouped: bool,
    specs: &[NAgg],
    args: &[ArgFn],
) -> Vec<Vec<Value>> {
    let mut groups: Vec<(Vec<Value>, Vec<NAcc>)> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    for row in rows {
        if !keep(row) {
            continue;
        }
        let kv = key(row);
        let ks = format!("{kv:?}");
        let gi = match index.get(&ks) {
            Some(&i) => i,
            None => {
                let i = groups.len();
                index.insert(ks, i);
                groups.push((kv, specs.iter().map(nfresh).collect()));
                i
            }
        };
        for (spec, acc) in specs.iter().zip(groups[gi].1.iter_mut()) {
            nupdate(spec, acc, args, row);
        }
    }
    if !grouped && groups.is_empty() {
        groups.push((Vec::new(), specs.iter().map(nfresh).collect()));
    }
    groups
        .into_iter()
        .map(|(kv, accs)| {
            let mut out = kv;
            out.extend(specs.iter().zip(&accs).map(|(s, a)| nfinal(s, a)));
            out
        })
        .collect()
}

fn arg_px() -> ArgFn {
    Box::new(|r| r.px.map(Value::Float))
}

fn arg_qty() -> ArgFn {
    Box::new(|r| r.qty.map(Value::Long))
}

fn arg_sym() -> ArgFn {
    Box::new(|r| r.sym.clone().map(Value::Text))
}

fn arg_ts() -> ArgFn {
    Box::new(|r| r.ts.map(Value::Timestamp))
}

fn arg_up() -> ArgFn {
    Box::new(|r| Some(Value::Bool(r.up)))
}

/// Compare engine rows with naive rows: group order normalised by
/// sorting on the key columns, floats with relative tolerance 1e-9.
fn assert_query_rows(actual: Vec<Vec<Value>>, expected: Vec<Vec<Value>>, nkeys: usize, sql: &str) {
    let mut a = actual;
    let mut e = expected;
    a.sort_by_cached_key(|row| format!("{:?}", &row[..nkeys.min(row.len())]));
    e.sort_by_cached_key(|row| format!("{:?}", &row[..nkeys.min(row.len())]));
    assert_eq!(
        a.len(),
        e.len(),
        "{sql}: row count\nactual={a:?}\nexpected={e:?}"
    );
    for (x, y) in a.iter().zip(e.iter()) {
        assert_eq!(x.len(), y.len(), "{sql}: {x:?} vs {y:?}");
        for (cx, cy) in x.iter().zip(y.iter()) {
            match (cx, cy) {
                (Value::Float(f1), Value::Float(f2)) => {
                    let tol = 1e-9 * f2.abs().max(1.0);
                    assert!(
                        (f1 - f2).abs() <= tol,
                        "{sql}: float {f1} vs {f2} in {x:?} vs {y:?}"
                    );
                }
                (Value::Null, Value::Null) => {}
                (got, want) => assert_eq!(got, want, "{sql}: {x:?} vs {y:?}"),
            }
        }
    }
}

const NS_PER_DAY_TEST: i64 = 86_400_000_000_000;

fn gen_differential_rows() -> Vec<GenRow> {
    let mut rng = XorShift(0x1234_5678_9abc_def1);
    let mut rows = Vec::with_capacity(500_000);
    for day in 0..4i64 {
        let day_start = days_from_civil(2026, 12, 8 + day) * NS_PER_DAY_TEST;
        for i in 0..125_000i64 {
            let r = rng.next();
            rows.push(GenRow {
                ts: if (r >> 61).is_multiple_of(10) {
                    None
                } else {
                    Some(day_start + i * 1000)
                },
                sym: if (r >> 5).is_multiple_of(10) {
                    None
                } else {
                    Some(format!("S{:03}", r % 300))
                },
                px: if (r >> 11).is_multiple_of(10) {
                    None
                } else {
                    Some(((r >> 17) % 100_000) as f64 / 100.0)
                },
                qty: if (r >> 23).is_multiple_of(10) {
                    None
                } else {
                    Some(((r >> 29) % 200) as i64 - 100)
                },
                up: (r >> 37).is_multiple_of(2),
            });
        }
    }
    rows
}

fn populate_differential(dir: &std::path::Path, rows: &[GenRow]) {
    let db = Database::open(dir).expect("open db");
    let mut table = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                ColumnDef::new("px", ColumnType::Float).unwrap(),
                ColumnDef::new("qty", ColumnType::Long).unwrap(),
                ColumnDef::new("up", ColumnType::Bool).unwrap(),
            ],
        )
        .expect("create table");
    for (day_idx, chunk) in rows.chunks(125_000).enumerate() {
        let date = Date::new(2026, 12, 8 + day_idx as u8).expect("date");
        for batch in chunk.chunks(25_000) {
            table
                .append(
                    date,
                    Batch::new(vec![
                        ColumnData::Timestamp(
                            batch.iter().map(|r| r.ts.unwrap_or(i64::MIN)).collect(),
                        ),
                        ColumnData::SymbolStr(batch.iter().map(|r| r.sym.clone()).collect()),
                        ColumnData::Float(batch.iter().map(|r| r.px.unwrap_or(f64::NAN)).collect()),
                        ColumnData::Long(batch.iter().map(|r| r.qty.unwrap_or(i64::MIN)).collect()),
                        ColumnData::Bool(batch.iter().map(|r| u8::from(r.up)).collect()),
                    ]),
                )
                .expect("append");
        }
    }
    table.flush().expect("flush");
}

struct DiffQuery {
    sql: &'static str,
    keep: Box<dyn Fn(&GenRow) -> bool>,
    key: KeyFn,
    grouped: bool,
    nkeys: usize,
    specs: Vec<NAgg>,
    args: Vec<ArgFn>,
}

fn v_sym(r: &GenRow) -> Value {
    r.sym.clone().map_or(Value::Null, Value::Text)
}

fn v_qty(r: &GenRow) -> Value {
    r.qty.map_or(Value::Null, Value::Long)
}

#[test]
fn differential_typed_kernels_vs_naive() {
    let rows = gen_differential_rows();
    assert_eq!(rows.len(), 500_000);
    let dir = tempfile::tempdir().expect("tempdir");
    populate_differential(dir.path(), &rows);
    let engine = Engine::open(dir.path()).expect("open engine");
    assert_eq!(
        value_rows(&engine, "SELECT COUNT(*) FROM t"),
        vec![vec![Value::Long(500_000)]]
    );

    let day9 = days_from_civil(2026, 12, 9) * NS_PER_DAY_TEST;
    let day10 = days_from_civil(2026, 12, 10) * NS_PER_DAY_TEST;

    let queries: Vec<DiffQuery> = vec![
        DiffQuery {
            sql: "SELECT COUNT(*), COUNT(px), COUNT(qty), COUNT(sym), COUNT(ts), COUNT(up) FROM t",
            keep: Box::new(|_| true),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![
                NAgg::CountStar,
                NAgg::Count(0),
                NAgg::Count(1),
                NAgg::Count(2),
                NAgg::Count(3),
                NAgg::Count(4),
            ],
            args: vec![arg_px(), arg_qty(), arg_sym(), arg_ts(), arg_up()],
        },
        DiffQuery {
            sql: "SELECT SUM(px), AVG(px) FROM t",
            keep: Box::new(|_| true),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::SumF(0), NAgg::AvgF(0)],
            args: vec![arg_px()],
        },
        DiffQuery {
            sql: "SELECT SUM(qty), AVG(qty) FROM t",
            keep: Box::new(|_| true),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::SumI(0), NAgg::AvgI(0)],
            args: vec![arg_qty()],
        },
        DiffQuery {
            sql: "SELECT MIN(px), MAX(px), MIN(qty), MAX(qty) FROM t",
            keep: Box::new(|_| true),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::Min(0), NAgg::Max(0), NAgg::Min(1), NAgg::Max(1)],
            args: vec![arg_px(), arg_qty()],
        },
        DiffQuery {
            sql: "SELECT MIN(ts), MAX(ts), MIN(sym), MAX(sym), MIN(up), MAX(up) FROM t",
            keep: Box::new(|_| true),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![
                NAgg::Min(0),
                NAgg::Max(0),
                NAgg::Min(1),
                NAgg::Max(1),
                NAgg::Min(2),
                NAgg::Max(2),
            ],
            args: vec![arg_ts(), arg_sym(), arg_up()],
        },
        DiffQuery {
            sql: "SELECT FIRST(px), LAST(px), FIRST(qty), LAST(qty), FIRST(sym), LAST(sym), FIRST(ts), LAST(ts) FROM t",
            keep: Box::new(|_| true),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![
                NAgg::First(0),
                NAgg::Last(0),
                NAgg::First(1),
                NAgg::Last(1),
                NAgg::First(2),
                NAgg::Last(2),
                NAgg::First(3),
                NAgg::Last(3),
            ],
            args: vec![arg_px(), arg_qty(), arg_sym(), arg_ts()],
        },
        DiffQuery {
            sql: "SELECT COUNT(DISTINCT sym), COUNT(DISTINCT qty), COUNT(DISTINCT px) FROM t",
            keep: Box::new(|_| true),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![
                NAgg::CountDistinct(0),
                NAgg::CountDistinct(1),
                NAgg::CountDistinct(2),
            ],
            args: vec![arg_sym(), arg_qty(), arg_px()],
        },
        DiffQuery {
            sql: "SELECT SUM(px * qty), AVG(px * qty), SUM(qty * 2), MIN(qty + 1), MAX(px - 100.0) FROM t",
            keep: Box::new(|_| true),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![
                NAgg::SumF(0),
                NAgg::AvgF(0),
                NAgg::SumI(1),
                NAgg::Min(2),
                NAgg::Max(3),
            ],
            args: vec![
                Box::new(|r: &GenRow| match (r.px, r.qty) {
                    (Some(p), Some(q)) => Some(Value::Float(p * q as f64)),
                    _ => None,
                }),
                Box::new(|r: &GenRow| r.qty.map(|q| Value::Long(q * 2))),
                Box::new(|r: &GenRow| r.qty.map(|q| Value::Long(q + 1))),
                Box::new(|r: &GenRow| r.px.map(|p| Value::Float(p - 100.0))),
            ],
        },
        DiffQuery {
            sql: "SELECT SUM(CASE WHEN up THEN px ELSE 0.0 END), COUNT(CASE WHEN up THEN px ELSE 0.0 END) FROM t",
            keep: Box::new(|_| true),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::SumF(0), NAgg::Count(0)],
            args: vec![Box::new(|r: &GenRow| {
                if r.up {
                    r.px.map(Value::Float)
                } else {
                    Some(Value::Float(0.0))
                }
            })],
        },
        DiffQuery {
            sql: "SELECT SUM(qty) FROM t WHERE qty > 0",
            keep: Box::new(|r| matches!(r.qty, Some(q) if q > 0)),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::SumI(0)],
            args: vec![arg_qty()],
        },
        DiffQuery {
            sql: "SELECT COUNT(*), SUM(px) FROM t WHERE px >= 500.0",
            keep: Box::new(|r| matches!(r.px, Some(p) if p >= 500.0)),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar, NAgg::SumF(0)],
            args: vec![arg_px()],
        },
        DiffQuery {
            sql: "SELECT COUNT(*), SUM(qty) FROM t WHERE sym = 'S042'",
            keep: Box::new(|r| r.sym.as_deref() == Some("S042")),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar, NAgg::SumI(0)],
            args: vec![arg_qty()],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE NOT (qty > 10)",
            keep: Box::new(|r| matches!(r.qty, Some(q) if q <= 10)),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT COUNT(*), SUM(qty) FROM t WHERE qty IN (1, 2, 3, NULL)",
            keep: Box::new(|r| matches!(r.qty, Some(1..=3))),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar, NAgg::SumI(0)],
            args: vec![arg_qty()],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE qty NOT IN (1, 2, 3, NULL)",
            // No match + a NULL element is NULL (dropped); a match is
            // false — so NOT IN with a NULL element keeps nothing.
            keep: Box::new(|_| false),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE qty NOT IN (1, 2, 3)",
            keep: Box::new(|r| matches!(r.qty, Some(q) if !matches!(q, 1..=3))),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE sym IN ('S001', 'S002', 'ZZZZ')",
            keep: Box::new(|r| matches!(r.sym.as_deref(), Some("S001" | "S002"))),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE px BETWEEN 100.0 AND 200.0",
            keep: Box::new(|r| matches!(r.px, Some(p) if (100.0..=200.0).contains(&p))),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE qty NOT BETWEEN -10 AND 10",
            keep: Box::new(|r| matches!(r.qty, Some(q) if !(-10..=10).contains(&q))),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE qty IS NULL",
            keep: Box::new(|r| r.qty.is_none()),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE px IS NULL",
            keep: Box::new(|r| r.px.is_none()),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT COUNT(*), SUM(px) FROM t WHERE sym IS NULL",
            keep: Box::new(|r| r.sym.is_none()),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar, NAgg::SumF(0)],
            args: vec![arg_px()],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE ts IS NULL",
            keep: Box::new(|r| r.ts.is_none()),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE px > 500.0 OR qty < 0",
            keep: Box::new(|r| {
                matches!(r.px, Some(p) if p > 500.0) || matches!(r.qty, Some(q) if q < 0)
            }),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE px > 500.0 AND qty < 0",
            keep: Box::new(|r| {
                matches!(r.px, Some(p) if p > 500.0) && matches!(r.qty, Some(q) if q < 0)
            }),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE NOT (px > 500.0 AND sym = 'S007')",
            keep: Box::new(|r: &GenRow| {
                let a = r.px.map(|p| p > 500.0);
                let b = r.sym.as_deref().map(|s| s == "S007");
                let and = match (a, b) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                };
                matches!(and, Some(false))
            }),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT COUNT(*), SUM(qty) FROM t WHERE up AND qty > 0",
            keep: Box::new(|r| r.up && matches!(r.qty, Some(q) if q > 0)),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar, NAgg::SumI(0)],
            args: vec![arg_qty()],
        },
        DiffQuery {
            sql: "SELECT COUNT(*) FROM t WHERE sym <> 'S042'",
            keep: Box::new(|r| matches!(r.sym.as_deref(), Some(s) if s != "S042")),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::CountStar],
            args: vec![],
        },
        DiffQuery {
            sql: "SELECT SUM(qty), COUNT(qty) FROM t WHERE ts >= '2026-12-09 00:00:00' AND ts < '2026-12-10 00:00:00'",
            keep: Box::new(move |r: &GenRow| matches!(r.ts, Some(t) if (day9..day10).contains(&t))),
            key: Box::new(|_| Vec::new()),
            grouped: false,
            nkeys: 0,
            specs: vec![NAgg::SumI(0), NAgg::Count(0)],
            args: vec![arg_qty()],
        },
        DiffQuery {
            sql: "SELECT sym, COUNT(*), SUM(px), SUM(qty), COUNT(px) FROM t GROUP BY sym",
            keep: Box::new(|_| true),
            key: Box::new(|r| vec![v_sym(r)]),
            grouped: true,
            nkeys: 1,
            specs: vec![
                NAgg::CountStar,
                NAgg::SumF(0),
                NAgg::SumI(1),
                NAgg::Count(0),
            ],
            args: vec![arg_px(), arg_qty()],
        },
        DiffQuery {
            sql: "SELECT qty, COUNT(*), AVG(px), MIN(px) FROM t GROUP BY qty",
            keep: Box::new(|_| true),
            key: Box::new(|r| vec![v_qty(r)]),
            grouped: true,
            nkeys: 1,
            specs: vec![NAgg::CountStar, NAgg::AvgF(0), NAgg::Min(0)],
            args: vec![arg_px()],
        },
        DiffQuery {
            sql: "SELECT up, COUNT(*), SUM(px), MIN(qty), MAX(qty) FROM t GROUP BY up",
            keep: Box::new(|_| true),
            key: Box::new(|r| vec![Value::Bool(r.up)]),
            grouped: true,
            nkeys: 1,
            specs: vec![
                NAgg::CountStar,
                NAgg::SumF(0),
                NAgg::Min(1),
                NAgg::Max(1),
            ],
            args: vec![arg_px(), arg_qty()],
        },
        DiffQuery {
            sql: "SELECT date_trunc('day', ts), COUNT(*), SUM(qty) FROM t GROUP BY date_trunc('day', ts)",
            keep: Box::new(|_| true),
            key: Box::new(|r| {
                vec![r.ts.map_or(Value::Null, |t| {
                    Value::Timestamp(t - t.rem_euclid(NS_PER_DAY_TEST))
                })]
            }),
            grouped: true,
            nkeys: 1,
            specs: vec![NAgg::CountStar, NAgg::SumI(0)],
            args: vec![arg_qty()],
        },
        DiffQuery {
            sql: "SELECT sym, up, COUNT(*), SUM(px) FROM t GROUP BY sym, up",
            keep: Box::new(|_| true),
            key: Box::new(|r| vec![v_sym(r), Value::Bool(r.up)]),
            grouped: true,
            nkeys: 2,
            specs: vec![NAgg::CountStar, NAgg::SumF(0)],
            args: vec![arg_px()],
        },
        DiffQuery {
            sql: "SELECT qty, up, COUNT(*), MAX(px) FROM t GROUP BY qty, up",
            keep: Box::new(|_| true),
            key: Box::new(|r| vec![v_qty(r), Value::Bool(r.up)]),
            grouped: true,
            nkeys: 2,
            specs: vec![NAgg::CountStar, NAgg::Max(0)],
            args: vec![arg_px()],
        },
        DiffQuery {
            sql: "SELECT sym, qty, COUNT(*), SUM(px) FROM t WHERE px > 250.0 GROUP BY sym, qty",
            keep: Box::new(|r| matches!(r.px, Some(p) if p > 250.0)),
            key: Box::new(|r| vec![v_sym(r), v_qty(r)]),
            grouped: true,
            nkeys: 2,
            specs: vec![NAgg::CountStar, NAgg::SumF(0)],
            args: vec![arg_px()],
        },
        DiffQuery {
            sql: "SELECT qty > 0, COUNT(*), SUM(px) FROM t GROUP BY qty > 0",
            keep: Box::new(|_| true),
            key: Box::new(|r| {
                vec![r.qty.map_or(Value::Null, |q| Value::Bool(q > 0))]
            }),
            grouped: true,
            nkeys: 1,
            specs: vec![NAgg::CountStar, NAgg::SumF(0)],
            args: vec![arg_px()],
        },
        DiffQuery {
            sql: "SELECT px > 500.0 AS hi, sym, COUNT(*), SUM(qty) FROM t GROUP BY hi, sym",
            keep: Box::new(|_| true),
            key: Box::new(|r| {
                vec![
                    r.px.map_or(Value::Null, |p| Value::Bool(p > 500.0)),
                    v_sym(r),
                ]
            }),
            grouped: true,
            nkeys: 2,
            specs: vec![NAgg::CountStar, NAgg::SumI(0)],
            args: vec![arg_qty()],
        },
    ];

    for q in &queries {
        let expected = naive_query(&rows, &*q.keep, &*q.key, q.grouped, &q.specs, &q.args);
        let actual = value_rows(&engine, q.sql);
        assert_query_rows(actual, expected, q.nkeys, q.sql);
    }

    // HAVING: only groups passing the predicate survive.
    {
        let sql = "SELECT sym, COUNT(*) FROM t GROUP BY sym HAVING COUNT(*) > 2000";
        let mut expected = naive_query(
            &rows,
            &|_| true,
            &|r| vec![v_sym(r)],
            true,
            &[NAgg::CountStar],
            &[],
        );
        expected.retain(|row| matches!(row.get(1), Some(Value::Long(n)) if *n > 2000));
        let actual = value_rows(&engine, sql);
        assert_query_rows(actual, expected, 1, sql);
    }

    // Constant i64::MIN via arithmetic (not a literal): must not be
    // confused with the NULL sentinel in typed kernels.
    assert_eq!(
        value_rows(
            &engine,
            "SELECT COUNT(0 - 9223372036854775807 - 1), MIN(0 - 9223372036854775807 - 1) FROM t"
        ),
        vec![vec![Value::Long(500_000), Value::Long(i64::MIN)]]
    );
    assert_eq!(
        value_rows(
            &engine,
            "SELECT 0 - 9223372036854775807 - 1, COUNT(*) FROM t GROUP BY 0 - 9223372036854775807 - 1"
        ),
        vec![vec![Value::Long(i64::MIN), Value::Long(500_000)]]
    );
}

/// Phase 7d item 5: the plain-column relation shortcut
/// (`try_plain_relation_result`) must produce byte-identical
/// results to the generic chunk pipeline for window and ASOF row
/// queries — in the already-ordered case it takes, in the
/// shuffled case it must decline and let the generic sort run,
/// and in the DESC case the ordered check must also decline.
#[test]
fn plain_relation_shortcut_window_and_asof_shapes() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        );
        ok(
            engine,
            "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE, ask DOUBLE)",
        );
        // Deliberately shuffled ts order: the materialised
        // relation is NOT ts-ordered, so the shortcut declines
        // and the generic pipeline sorts.
        ok(
            engine,
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:02:00', 'MSFT', 300.0, 30), \
             ('2026-12-11 10:00:00', 'AAPL', 100.0, 10), \
             ('2026-12-11 10:03:00', 'AAPL', 400.0, 40), \
             ('2026-12-11 10:01:00', 'AAPL', 200.0, 20), \
             ('2026-12-11 10:04:00', NULL, 500.0, 50)",
        );
        ok(
            engine,
            "INSERT INTO quotes VALUES \
             ('2026-12-11 10:00:30', 'AAPL', 99.0, 101.0), \
             ('2026-12-11 10:02:30', 'AAPL', 199.0, 201.0), \
             ('2026-12-11 10:01:30', 'MSFT', 299.0, 301.0)",
        );

        let win = "SELECT ts, sym, px, \
             lag(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lagpx, \
             avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS ma2 \
             FROM trades WHERE sym = 'AAPL' ORDER BY ts";
        assert_eq!(
            text_rows(engine, win),
            vec![
                vec![
                    some("2026-12-11 10:00:00.000000"),
                    some("AAPL"),
                    some("100"),
                    None,
                    some("100")
                ],
                vec![
                    some("2026-12-11 10:01:00.000000"),
                    some("AAPL"),
                    some("200"),
                    some("100"),
                    some("150")
                ],
                vec![
                    some("2026-12-11 10:03:00.000000"),
                    some("AAPL"),
                    some("400"),
                    some("200"),
                    some("300")
                ],
            ]
        );

        // ASOF materialised shape (Q10mat-like): plain columns,
        // left-side WHERE, ORDER BY left ts, one unmatched row.
        assert_eq!(
            text_rows(
                engine,
                "SELECT t.ts, t.sym, t.px, q.bid FROM trades t ASOF JOIN quotes q \
                 ON (t.sym = q.sym) WHERE t.sym = 'AAPL' ORDER BY t.ts"
            ),
            vec![
                vec![
                    some("2026-12-11 10:00:00.000000"),
                    some("AAPL"),
                    some("100"),
                    None
                ],
                vec![
                    some("2026-12-11 10:01:00.000000"),
                    some("AAPL"),
                    some("200"),
                    some("99")
                ],
                vec![
                    some("2026-12-11 10:03:00.000000"),
                    some("AAPL"),
                    some("400"),
                    some("199")
                ],
            ]
        );

        // NULL symbol survives a plain ordered scan.
        let rows = text_rows(engine, "SELECT ts, sym, px FROM trades ORDER BY ts");
        assert_eq!(rows.len(), 5);
        assert_eq!(
            rows[4],
            vec![some("2026-12-11 10:04:00.000000"), None, some("500")]
        );

        // Same window query over a ts-ordered table: the
        // shortcut's ordered check passes (storage order) and
        // the results must be identical.
        ok(
            engine,
            "CREATE TABLE ordered_trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        );
        ok(
            engine,
            "INSERT INTO ordered_trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 100.0, 10), \
             ('2026-12-11 10:01:00', 'MSFT', 300.0, 30), \
             ('2026-12-11 10:01:30', 'AAPL', 200.0, 20), \
             ('2026-12-11 10:03:00', 'AAPL', 400.0, 40)",
        );
        let win_ordered = "SELECT ts, sym, px, \
             lag(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lagpx, \
             avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS ma2 \
             FROM ordered_trades WHERE sym = 'AAPL' ORDER BY ts";
        assert_eq!(
            text_rows(engine, win_ordered),
            vec![
                vec![
                    some("2026-12-11 10:00:00.000000"),
                    some("AAPL"),
                    some("100"),
                    None,
                    some("100")
                ],
                vec![
                    some("2026-12-11 10:01:30.000000"),
                    some("AAPL"),
                    some("200"),
                    some("100"),
                    some("150")
                ],
                vec![
                    some("2026-12-11 10:03:00.000000"),
                    some("AAPL"),
                    some("400"),
                    some("200"),
                    some("300")
                ],
            ]
        );
        // DESC outer order over ascending storage: shortcut
        // declines, generic sort reverses; window values stay
        // attached to their rows.
        let win_desc = "SELECT ts, sym, px, \
             lag(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lagpx, \
             avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS ma2 \
             FROM ordered_trades WHERE sym = 'AAPL' ORDER BY ts DESC";
        let desc_rows = text_rows(engine, win_desc);
        assert_eq!(desc_rows.len(), 3);
        assert_eq!(
            desc_rows[0][0].as_deref(),
            Some("2026-12-11 10:03:00.000000")
        );
        assert_eq!(desc_rows[0][3].as_deref(), Some("200"));
        assert_eq!(
            desc_rows[2][0].as_deref(),
            Some("2026-12-11 10:00:00.000000")
        );
        assert_eq!(desc_rows[2][3], None);
    });
}
