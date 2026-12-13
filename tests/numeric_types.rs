//! NUMERIC fixed tiers (F8/F16) + Decimal (task N3, design
//! `docs/design/NUMERIC-TYPES.md` §15): PG parity for assignment
//! rounding/overflow, cast-created exact arithmetic and division
//! scale, aggregates, same-scale scan predicates, ALTER execution
//! is covered in `tests/schema_alter.rs` / `tests/sql_engine.rs`,
//! and the wire typmod reporting (OID 1700).

use esuyo_tsdb::{Decimal, Engine, Error, QueryResult, SqlType, Value};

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

fn dec(s: &str) -> Value {
    Value::Numeric(Decimal::parse(s).expect("decimal literal"))
}

/// CREATE/INSERT/SELECT for F8 `numeric(10,2)` and F16
/// `numeric(38,4)`: assignment rounds half away from zero, typmod
/// overflow is `22003` ("numeric field overflow"), and the
/// variable tier (p > 38, unconstrained) is rejected at DDL.
#[test]
fn numeric_create_insert_select_rounding_overflow() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE t (ts TIMESTAMP, amount NUMERIC(10,2), big NUMERIC(38,4))",
        );
        ok(
            engine,
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 1.005, '123456789012345678901234567890.1234'), \
             ('2026-12-11 10:01:00', 1.004, 1.5), \
             ('2026-12-11 10:02:00', 99999999.99, NULL), \
             ('2026-12-11 10:03:00', NULL, NULL)",
        );
        assert_eq!(
            text_rows(engine, "SELECT amount FROM t ORDER BY ts"),
            vec![
                vec![some("1.01")],
                vec![some("1.00")],
                vec![some("99999999.99")],
                vec![None],
            ],
            "half-away assignment rounding at (10,2)"
        );
        assert_eq!(
            text_rows(engine, "SELECT big FROM t ORDER BY ts"),
            vec![
                vec![some("123456789012345678901234567890.1234")],
                vec![some("1.5000")],
                vec![None],
                vec![None],
            ]
        );
        // 100000000 has 9 integer digits > p-s = 8: field overflow.
        match engine.execute("INSERT INTO t VALUES ('2026-12-11 10:04:00', 100000000, 1)") {
            Err(Error::Overflow(msg)) => {
                assert!(msg.contains("numeric field overflow"), "{msg}");
            }
            other => panic!("expected numeric field overflow, got {other:?}"),
        }
        // The failed insert stored nothing.
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM t"),
            vec![vec![Value::Long(4)]]
        );
        // Variable tier is not a column type yet (task N6): clean
        // Unsupported, never a panic or a width-0 path.
        for ddl in [
            "CREATE TABLE v1 (ts TIMESTAMP, x NUMERIC)",
            "CREATE TABLE v2 (ts TIMESTAMP, x NUMERIC(39,0))",
            "CREATE TABLE v3 (ts TIMESTAMP, x NUMERIC(100,2))",
        ] {
            match engine.execute(ddl) {
                Err(Error::Unsupported(_)) => {}
                other => panic!("expected Unsupported for {ddl:?}, got {other:?}"),
            }
        }
        // Invalid typmods are rejected outright.
        for ddl in [
            "CREATE TABLE w1 (ts TIMESTAMP, x NUMERIC(0,2))",
            "CREATE TABLE w2 (ts TIMESTAMP, x NUMERIC(10,1001))",
            "CREATE TABLE w3 (ts TIMESTAMP, x NUMERIC(1001,0))",
        ] {
            assert!(engine.execute(ddl).is_err(), "{ddl}");
        }
    });
}

/// Cast-created exact arithmetic (the §5/N5 split: literals stay
/// float in N3, so exactness is proven through CASTs): `0.1 + 0.2`
/// is exactly `0.3`, division follows PG `select_div_scale`, and
/// typmod casts round/check per §8.4.
#[test]
fn numeric_cast_arithmetic_and_div_scale() {
    both_backends(|engine| {
        assert_eq!(
            text_rows(engine, "SELECT CAST(0.1 AS NUMERIC) + CAST(0.2 AS NUMERIC)"),
            vec![vec![some("0.3")]]
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT CAST('0.1' AS NUMERIC) + CAST('0.2' AS NUMERIC) = CAST('0.3' AS NUMERIC)",
            ),
            vec![vec![some("t")]]
        );
        // PG select_div_scale vectors (at least 16 significant
        // digits, floored by operand dscales).
        for (sql, want) in [
            (
                "SELECT CAST(1 AS NUMERIC) / CAST(3 AS NUMERIC)",
                "0.3333333333333333333",
            ),
            (
                "SELECT CAST(1 AS NUMERIC) / CAST(2 AS NUMERIC)",
                "0.5000000000000000000",
            ),
            (
                "SELECT CAST(10 AS NUMERIC) / CAST(3 AS NUMERIC)",
                "3.3333333333333333",
            ),
            (
                "SELECT CAST(3 AS NUMERIC) / CAST(3 AS NUMERIC)",
                "1.0000000000000000000",
            ),
            (
                "SELECT CAST(0 AS NUMERIC) / CAST(3 AS NUMERIC)",
                "0.0000000000000000000",
            ),
        ] {
            assert_eq!(text_rows(engine, sql), vec![vec![some(want)]], "{sql}");
        }
        // Typmod casts round half away and range-check.
        assert_eq!(
            text_rows(engine, "SELECT CAST(1.005 AS NUMERIC(10,2))"),
            vec![vec![some("1.01")]]
        );
        assert_eq!(
            text_rows(engine, "SELECT CAST(1234567.891 AS NUMERIC(10,2))"),
            vec![vec![some("1234567.89")]]
        );
        match engine.execute("SELECT CAST(999999999 AS NUMERIC(10,2))") {
            Err(Error::Overflow(msg)) => {
                assert!(msg.contains("numeric field overflow"), "{msg}");
            }
            other => panic!("expected numeric field overflow, got {other:?}"),
        }
        // Arithmetic typmods (§8.3): addition keeps max scale,
        // multiplication sums the scales.
        assert_eq!(
            text_rows(
                engine,
                "SELECT CAST(1 AS NUMERIC(10,2)) + CAST(2 AS NUMERIC(10,2))",
            ),
            vec![vec![some("3.00")]]
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT CAST(1.5 AS NUMERIC(10,2)) * CAST(2 AS NUMERIC(10,2))",
            ),
            vec![vec![some("3.0000")]]
        );
        // Division by zero is `22012`-class (DivisionByZero error).
        match engine.execute("SELECT CAST(1 AS NUMERIC) / CAST(0 AS NUMERIC)") {
            Err(Error::DivisionByZero) => {}
            other => panic!("expected DivisionByZero, got {other:?}"),
        }
        // Numeric -> int casts round half away; numeric -> float
        // goes through the exact decimal value.
        assert_eq!(
            value_rows(engine, "SELECT CAST(CAST(2.5 AS NUMERIC) AS LONG)"),
            vec![vec![Value::Long(3)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT CAST(CAST(-2.5 AS NUMERIC) AS LONG)"),
            vec![vec![Value::Long(-3)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT CAST(CAST(0.1 AS NUMERIC) AS DOUBLE)"),
            vec![vec![Value::Float(0.1)]]
        );
    });
}

/// Aggregates over numeric columns (§11.4): `sum` preserves the
/// argument typmod, `avg` is an exact Decimal division,
/// sum/avg(bigint) land in numeric, and min/max keep the column
/// display scale.
#[test]
fn numeric_aggregates_sum_avg_min_max() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE t (ts TIMESTAMP, amount NUMERIC(10,2), b LONG)",
        );
        ok(
            engine,
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 1.50, 10), \
             ('2026-12-11 10:01:00', 2.25, 20), \
             ('2026-12-11 10:02:00', NULL, NULL), \
             ('2026-12-11 10:03:00', 2.25, 30)",
        );
        assert_eq!(
            text_rows(engine, "SELECT sum(amount) FROM t"),
            vec![vec![some("6.00")]],
            "sum(numeric(10,2)) keeps the (10,2) display scale"
        );
        assert_eq!(
            value_rows(engine, "SELECT avg(amount) FROM t"),
            vec![vec![dec("2")]],
            "avg over the 3 non-null amounts: 6.00 / 3"
        );
        assert_eq!(
            text_rows(engine, "SELECT min(amount), max(amount) FROM t"),
            vec![vec![some("1.50"), some("2.25")]],
            "min/max keep the column dscale"
        );
        assert_eq!(
            value_rows(engine, "SELECT sum(b), avg(b) FROM t"),
            vec![vec![dec("60"), dec("20")]],
            "sum/avg(bigint) are numeric"
        );
        assert_eq!(
            value_rows(engine, "SELECT count(amount), count(*) FROM t"),
            vec![vec![Value::Long(3), Value::Long(4)]]
        );
        // Window sum/avg over bigint are numeric too (§11.4) via
        // the generic window path (the typed fast path declines
        // Numeric results rather than NULL-filling them).
        assert_eq!(
            value_rows(
                engine,
                "SELECT sum(b) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
                 avg(b) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
                 FROM t ORDER BY ts"
            ),
            vec![
                vec![dec("10"), dec("10")],
                vec![dec("30"), dec("15")],
                vec![dec("30"), dec("15")],
                vec![dec("60"), dec("20")],
            ]
        );
        // Empty input: sum/avg are NULL, count is 0.
        ok(
            engine,
            "CREATE TABLE e (ts TIMESTAMP, amount NUMERIC(10,2))",
        );
        assert_eq!(
            value_rows(
                engine,
                "SELECT sum(amount), avg(amount), count(amount) FROM e"
            ),
            vec![vec![Value::Null, Value::Null, Value::Long(0)]]
        );
    });
}

/// Same-scale scan fast path correctness (§9.3) on both tiers:
/// equality/range predicates against same-scale constants, ORDER
/// BY, GROUP BY and IS NULL over F8 and F16 columns.
#[test]
fn numeric_scan_predicates_order_group() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE t (ts TIMESTAMP, g NUMERIC(6,2), h NUMERIC(38,2), v LONG)",
        );
        ok(
            engine,
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 1.50, '1234567890123.45', 10), \
             ('2026-12-11 10:01:00', 2.50, '999.99', 20), \
             ('2026-12-11 10:02:00', 1.50, NULL, 30), \
             ('2026-12-11 10:03:00', NULL, '1234567890123.45', 40)",
        );
        // F8 same-scale equality (coefficient compare, no Decimal
        // materialisation on the kernel path).
        assert_eq!(
            value_rows(
                engine,
                "SELECT v FROM t WHERE g = CAST(1.5 AS NUMERIC(6,2)) ORDER BY v"
            ),
            vec![vec![Value::Long(10)], vec![Value::Long(30)]]
        );
        // Cross-type float constant compares through exact decimal.
        assert_eq!(
            value_rows(engine, "SELECT v FROM t WHERE g = 1.5 ORDER BY v"),
            vec![vec![Value::Long(10)], vec![Value::Long(30)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT v FROM t WHERE g > CAST(2 AS NUMERIC(6,2))"),
            vec![vec![Value::Long(20)]]
        );
        // F16 same-scale equality at 16-byte width.
        assert_eq!(
            value_rows(
                engine,
                "SELECT v FROM t WHERE h = CAST('1234567890123.45' AS NUMERIC(38,2)) ORDER BY v",
            ),
            vec![vec![Value::Long(10)], vec![Value::Long(40)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT v FROM t WHERE g IS NULL"),
            vec![vec![Value::Long(40)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT v FROM t WHERE g IS NOT NULL ORDER BY v"),
            vec![
                vec![Value::Long(10)],
                vec![Value::Long(20)],
                vec![Value::Long(30)],
            ]
        );
        // ORDER BY with NULLs last (PG ASC default).
        assert_eq!(
            text_rows(engine, "SELECT g FROM t ORDER BY g, v"),
            vec![
                vec![some("1.50")],
                vec![some("1.50")],
                vec![some("2.50")],
                vec![None],
            ]
        );
        // GROUP BY over the numeric column.
        assert_eq!(
            value_rows(engine, "SELECT g, count(*) FROM t GROUP BY g ORDER BY g",),
            vec![
                vec![dec("1.50"), Value::Long(2)],
                vec![dec("2.50"), Value::Long(1)],
                vec![Value::Null, Value::Long(1)],
            ]
        );
    });
}

/// Wire reporting (§12.3/§14.1): simple-query result types carry
/// the declared typmod, CAST expressions report unconstrained,
/// and Describe (prepare) sees the same types. OID 1700 itself is
/// asserted in the pgwire unit tests (`src/pg/mod.rs`).
#[test]
fn numeric_wire_typmod_reporting() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE t (ts TIMESTAMP, amount NUMERIC(10,2), big NUMERIC(38,4))",
        );
        match ok(engine, "SELECT amount, big FROM t") {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.column_types.len(), 2);
                assert_eq!(rs.column_types[0].precision(), Some(10));
                assert_eq!(rs.column_types[0].scale(), 2);
                assert_eq!(rs.column_types[1].precision(), Some(38));
                assert_eq!(rs.column_types[1].scale(), 4);
            }
            other => panic!("expected rows, got {other:?}"),
        }
        match ok(
            engine,
            "SELECT CAST(1 AS NUMERIC) AS x, CAST(1 AS NUMERIC(10,2)) AS y",
        ) {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.column_types[0], SqlType::Numeric(-1));
                assert_eq!(rs.column_types[1].precision(), Some(10));
                assert_eq!(rs.column_types[1].scale(), 2);
            }
            other => panic!("expected rows, got {other:?}"),
        }
        let prepared = engine
            .prepare("SELECT amount, big FROM t WHERE amount > CAST(1 AS NUMERIC(10,2))")
            .expect("prepare");
        assert_eq!(prepared.result_columns.len(), 2);
        assert_eq!(prepared.result_columns[0].ty.precision(), Some(10));
        assert_eq!(prepared.result_columns[1].ty.precision(), Some(38));
        assert_eq!(prepared.result_columns[1].ty.scale(), 4);
    });
}
