//! Regression tests for the differential SQL fuzz campaign
//! (fuzzing clusters H1–H7, M1–M3, M8, M9, L1, L2, L4).
//! Expected values are PostgreSQL 18.7 semantics (C locale oracle).

use esuyo_tsdb::{Engine, Error, QueryResult, SqlType, Value};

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

fn one_text(engine: &Engine, sql: &str) -> Option<String> {
    text_rows(engine, sql)[0][0].clone()
}

fn one_value(engine: &Engine, sql: &str) -> Value {
    value_rows(engine, sql)[0][0].clone()
}

/// H1: a subject starting with `%` must not consume the pattern's `%`
/// wildcard literally.
#[test]
fn h1_like_percent_subject() {
    let engine = Engine::in_memory();
    assert_eq!(one_text(&engine, "SELECT '%_' LIKE '%'"), some("t"));
    assert_eq!(one_text(&engine, "SELECT '%' ILIKE '%'"), some("t"));
    assert_eq!(one_text(&engine, "SELECT '%_' ILIKE '%%'"), some("t"));
    assert_eq!(one_text(&engine, "SELECT 'abc' LIKE '%'"), some("t"));
    // Edge: escaped literal % still matches literally, and only literally.
    assert_eq!(
        one_text(&engine, r"SELECT '%x' LIKE '\%%' ESCAPE '\'"),
        some("t")
    );
    assert_eq!(
        one_text(&engine, r"SELECT 'ax' LIKE '\%%' ESCAPE '\'"),
        some("f")
    );
    assert_eq!(one_text(&engine, "SELECT 'abc' LIKE 'a_c'"), some("t"));
    assert_eq!(one_text(&engine, "SELECT 'ac' LIKE 'a_c'"), some("f"));
}

/// H2: `age()` borrows the length of the *earlier* date's month.
#[test]
fn h2_age_borrows_earlier_month() {
    let engine = Engine::in_memory();
    assert_eq!(
        one_text(
            &engine,
            "SELECT age(timestamp '2024-03-01', timestamp '2024-01-31')::text"
        ),
        some("1 mon 1 day")
    );
    assert_eq!(
        one_text(
            &engine,
            "SELECT age(timestamp '2024-01-01', timestamp '2023-06-15')::text"
        ),
        some("6 mons 16 days")
    );
    assert_eq!(
        one_text(
            &engine,
            "SELECT age(timestamp '2024-03-31', timestamp '2024-02-29')::text"
        ),
        some("1 mon 2 days")
    );
}

/// H3: variance aggregates over non-finite floats propagate NaN (PG),
/// rather than clamping to a finite garbage value.
#[test]
fn h3_stddev_over_infinity_is_nan() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, f DOUBLE)");
    ok(
        &engine,
        "INSERT INTO t VALUES \
         ('2024-01-01 00:00:00', 1e10), \
         ('2024-01-01 00:01:00', 'Infinity'::double precision), \
         ('2024-01-01 00:02:00', 0.1)",
    );
    for agg in ["stddev(f)", "var_pop(f)", "stddev_pop(f)", "var_samp(f)"] {
        let rows = value_rows(&engine, &format!("SELECT {agg} FROM t"));
        assert!(
            matches!(rows[0][0], Value::Float(x) if x.is_nan()),
            "{agg} over Inf must be NaN, got {:?}",
            rows[0][0]
        );
    }
    // Finite edge: stddev of 1,2,3 is exactly 1.
    ok(&engine, "CREATE TABLE u (ts TIMESTAMP, f DOUBLE)");
    ok(
        &engine,
        "INSERT INTO u VALUES \
         ('2024-01-01 00:00:00', 1.0), \
         ('2024-01-01 00:01:00', 2.0), \
         ('2024-01-01 00:02:00', 3.0)",
    );
    assert_eq!(
        one_value(&engine, "SELECT stddev(f) FROM u"),
        Value::Float(1.0)
    );
}

/// H4: a frame after an infinity has left must recover the finite
/// remainder instead of staying NaN-poisoned by the prefix.
#[test]
fn h4_window_suffix_after_infinity() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, f DOUBLE)");
    ok(
        &engine,
        "INSERT INTO t VALUES \
         ('2024-01-01 00:00:00', 'Infinity'::double precision), \
         ('2024-01-01 00:01:00', 0.1), \
         ('2024-01-01 00:02:00', 0.3)",
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT avg(f) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t ORDER BY ts"
        ),
        vec![vec![some("Infinity")], vec![some("0.2")], vec![some("0.3")]]
    );
    // Moving average: after an Inf/-Inf pair leaves the window, the
    // finite window (1, 3) averages to 2.
    ok(&engine, "CREATE TABLE m (ts TIMESTAMP, f DOUBLE)");
    ok(
        &engine,
        "INSERT INTO m VALUES \
         ('2024-01-01 00:00:00', 'Infinity'::double precision), \
         ('2024-01-01 00:01:00', '-Infinity'::double precision), \
         ('2024-01-01 00:02:00', 1.0), \
         ('2024-01-01 00:03:00', 3.0)",
    );
    let rows = text_rows(
        &engine,
        "SELECT mavg(f, 2) OVER (ORDER BY ts) FROM m ORDER BY ts",
    );
    assert_eq!(rows[3], vec![some("2")], "mavg rows: {rows:?}");
}

/// H7: computed float NaN stays NaN; stored NaN keeps the documented
/// NULL sentinel.
#[test]
fn h7_computed_nan_is_nan_not_null() {
    let engine = Engine::in_memory();
    assert!(matches!(
        one_value(&engine, "SELECT 'Infinity'::double precision * 0.0"),
        Value::Float(x) if x.is_nan()
    ));
    assert!(matches!(
        one_value(
            &engine,
            "SELECT 'Infinity'::double precision + '-Infinity'::double precision"
        ),
        Value::Float(x) if x.is_nan()
    ));
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, f DOUBLE)");
    ok(
        &engine,
        "INSERT INTO t VALUES \
         ('2024-01-01 00:00:00', 'Infinity'::double precision), \
         ('2024-01-01 00:01:00', '-Infinity'::double precision)",
    );
    assert!(matches!(
        one_value(&engine, "SELECT avg(f) FROM t"),
        Value::Float(x) if x.is_nan()
    ));
    // Edge (documented deviation): a NaN *stored* in a float column is
    // the NULL sentinel.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2024-01-01 00:02:00', 'NaN'::double precision)",
    );
    assert_eq!(
        one_value(&engine, "SELECT f FROM t ORDER BY ts OFFSET 2"),
        Value::Null
    );
}

/// M1: float division by zero errors 22012 (except NaN/0 = NaN), and
/// finite-input overflow to ±Inf errors 22003.
#[test]
fn m1_float_division_and_overflow_errors() {
    let engine = Engine::in_memory();
    for sql in [
        "SELECT 1.0::double precision / 0.0::double precision",
        "SELECT 0.0::double precision / 0.0::double precision",
        "SELECT 'Infinity'::double precision / 0",
        "SELECT -1.0::double precision / 0.0",
    ] {
        assert!(
            matches!(engine.execute(sql), Err(Error::DivisionByZero)),
            "{sql} must error DivisionByZero, got {:?}",
            engine.execute(sql)
        );
    }
    // PG exception: NaN/0 = NaN.
    assert!(matches!(
        one_value(&engine, "SELECT 'NaN'::double precision / 0"),
        Value::Float(x) if x.is_nan()
    ));
    // Overflow of finite inputs (22003).
    for sql in [
        "SELECT 1e308::double precision * 10.0",
        "SELECT 1e308::double precision + 1e308::double precision",
    ] {
        assert!(
            matches!(engine.execute(sql), Err(Error::Overflow(_))),
            "{sql} must error Overflow, got {:?}",
            engine.execute(sql)
        );
    }
    // Finite edge stays finite.
    assert_eq!(
        one_value(&engine, "SELECT 1e308::double precision * 1.0"),
        Value::Float(1e308)
    );
}

/// M2: domain errors for sqrt/ln/log10/power/exp.
#[test]
fn m2_float_domain_errors() {
    let engine = Engine::in_memory();
    for sql in [
        "SELECT sqrt(-1.0::double precision)",
        "SELECT ln(-1.0::double precision)",
        "SELECT ln(0.0::double precision)",
        "SELECT log10(0.0::double precision)",
        "SELECT power(0.0::double precision, -1.0::double precision)",
        "SELECT power(-2.0::double precision, 0.5::double precision)",
        "SELECT exp(1000.0::double precision)",
        "SELECT exp(-1000.0::double precision)",
    ] {
        assert!(
            engine.execute(sql).is_err(),
            "{sql} must error, got {:?}",
            engine.execute(sql)
        );
    }
    // Sane edges: sqrt(-0) = -0, power(0,0) = 1, exp(709) finite.
    assert!(matches!(
        one_value(&engine, "SELECT sqrt(-0.0::double precision)"),
        Value::Float(x) if x == 0.0 && x.is_sign_negative()
    ));
    assert_eq!(
        one_value(
            &engine,
            "SELECT power(0.0::double precision, 0.0::double precision)"
        ),
        Value::Float(1.0)
    );
    assert!(matches!(
        one_value(&engine, "SELECT exp(709.0::double precision)"),
        Value::Float(x) if x.is_finite() && x > 0.0
    ));
}

/// L4: float→integer cast of NaN/±Inf is 22003 Overflow, not 42804.
#[test]
fn l4_nonfinite_to_int_cast_is_overflow() {
    let engine = Engine::in_memory();
    for sql in [
        "SELECT 'Infinity'::double precision::bigint",
        "SELECT '-Infinity'::double precision::bigint",
        "SELECT 'NaN'::double precision::integer",
    ] {
        assert!(
            matches!(engine.execute(sql), Err(Error::Overflow(ref m)) if m.contains("bigint out of range")),
            "{sql}: got {:?}",
            engine.execute(sql)
        );
    }
    // Finite edge: 1.9 rounds to 2.
    assert_eq!(
        one_value(&engine, "SELECT 1.9::double precision::bigint"),
        Value::Long(2)
    );
}

/// PG float ordering: NaN = NaN, NaN greater than everything else.
#[test]
fn pg_float_nan_comparisons() {
    let engine = Engine::in_memory();
    assert_eq!(
        one_text(
            &engine,
            "SELECT 'NaN'::double precision = 'NaN'::double precision"
        ),
        some("t")
    );
    assert_eq!(
        one_text(
            &engine,
            "SELECT 'NaN'::double precision > 'Infinity'::double precision"
        ),
        some("t")
    );
    assert_eq!(
        one_text(
            &engine,
            "SELECT greatest('NaN'::double precision, 1.0::double precision) IS NULL"
        ),
        some("f")
    );
    assert!(matches!(
        one_value(
            &engine,
            "SELECT greatest('NaN'::double precision, 1.0::double precision)"
        ),
        Value::Float(x) if x.is_nan()
    ));
    assert_eq!(
        one_value(
            &engine,
            "SELECT least('NaN'::double precision, 'Infinity'::double precision)"
        ),
        Value::Float(f64::INFINITY)
    );
    // PG sign(NaN) = 0.
    assert_eq!(
        one_value(&engine, "SELECT sign('NaN'::double precision)"),
        Value::Float(0.0)
    );
}

/// L2: PostgreSQL shortest-round-trip float text (scientific outside
/// the DBL_DIG/FLT_DIG plain range, exponent at least two digits).
#[test]
fn l2_float_text_format() {
    let engine = Engine::in_memory();
    for (sql, expected) in [
        ("SELECT 1e15::double precision::text", "1e+15"),
        ("SELECT 1e-5::double precision::text", "1e-05"),
        ("SELECT 5e-324::double precision::text", "5e-324"),
        ("SELECT 0.1::double precision::text", "0.1"),
        ("SELECT 100.0::double precision::text", "100"),
        ("SELECT CAST(1e6 AS real)::text", "1e+06"),
        ("SELECT CAST(999999 AS real)::text", "999999"),
        ("SELECT 'Infinity'::double precision::text", "Infinity"),
        // PG preserves the sign of negative zero in float text.
        ("SELECT '-0'::double precision::text", "-0"),
        ("SELECT CAST(0 AS double precision)::text", "0"),
        ("SELECT '-0'::real::text", "-0"),
        ("SELECT CAST(0 AS real)::text", "0"),
    ] {
        assert_eq!(one_text(&engine, sql), some(expected), "SQL: {sql}");
    }
}

/// L1: floor/ceil/sign/trunc/round of int/real return float8.
#[test]
fn l1_math_functions_return_float8() {
    let engine = Engine::in_memory();
    for (sql, expected) in [
        ("SELECT floor(5::smallint)", 5.0),
        ("SELECT ceil(5::integer)", 5.0),
        ("SELECT trunc(5::bigint)", 5.0),
        ("SELECT round(5::integer)", 5.0),
        ("SELECT sign(-3::smallint)", -1.0),
        ("SELECT sign(0::integer)", 0.0),
    ] {
        assert_eq!(
            one_value(&engine, sql),
            Value::Float(expected),
            "SQL: {sql}"
        );
    }
    // abs() at the argument width: abs(int4 min) is out of range.
    assert!(
        matches!(
            engine.execute("SELECT abs((0 - 2147483647 - 1)::integer)"),
            Err(Error::Overflow(_))
        ),
        "abs(int4 min) must overflow"
    );
    assert_eq!(
        one_value(&engine, "SELECT abs(-5::integer)"),
        Value::Long(5)
    );
    // Two-argument round/trunc resolve to the numeric overloads for
    // integer arguments (ties away / toward zero, PG) ...
    assert_eq!(
        one_text(&engine, "SELECT round(1250, -2)::text"),
        some("1300")
    );
    assert_eq!(
        one_text(&engine, "SELECT trunc(1250, -2)::text"),
        some("1200")
    );
    assert_eq!(
        one_text(&engine, "SELECT round(1250::bigint, -2)::text"),
        some("1300")
    );
    assert_eq!(
        one_text(&engine, "SELECT round(2.567::numeric, 2)::text"),
        some("2.57")
    );
    // ... and do not exist for float8/real (PG 42883).
    for sql in [
        "SELECT round(2.567::double precision, 2)",
        "SELECT trunc(2.567::double precision, 2)",
        "SELECT round(2.5::real, 0)",
    ] {
        assert!(engine.execute(sql).is_err(), "{sql} must error");
    }
}

/// M3: the PostgreSQL cast matrix — casts with no PG cast error, and
/// float text/typmod range errors fire.
#[test]
fn m3_cast_matrix() {
    let engine = Engine::in_memory();
    for sql in [
        "SELECT CAST(true AS bigint)",
        "SELECT CAST(true AS smallint)",
        "SELECT CAST(true AS double precision)",
        "SELECT CAST(true AS real)",
        "SELECT CAST(true AS numeric)",
        "SELECT CAST(1.0::double precision AS boolean)",
        "SELECT CAST(2::bigint AS boolean)",
        "SELECT CAST(1::smallint AS boolean)",
        "SELECT CAST(time '12:00' AS timestamptz)",
        "SELECT CAST(date '2024-01-01' AS time)",
        "SELECT CAST('Infinity'::double precision AS numeric(5,2))",
        "SELECT CAST(1e308::double precision AS real)",
        "SELECT CAST('1e400' AS double precision)",
        "SELECT CAST('1e-400' AS double precision)",
        "SELECT CAST('1e39' AS real)",
    ] {
        assert!(
            engine.execute(sql).is_err(),
            "{sql} must error, got {:?}",
            engine.execute(sql)
        );
    }
    // Valid neighbours still work: int4→bool, time→interval,
    // NaN→numeric(typmod), subnormal float text.
    assert_eq!(one_text(&engine, "SELECT CAST(1 AS boolean)"), some("t"));
    // PG: bool -> int4 is the one bool->numeric cast; bool -> text
    // renders true/false (not the t/f output form).
    assert_eq!(one_text(&engine, "SELECT CAST(true AS integer)"), some("1"));
    assert_eq!(one_text(&engine, "SELECT CAST(false AS int)"), some("0"));
    assert_eq!(one_text(&engine, "SELECT CAST(true AS text)"), some("true"));
    assert_eq!(
        one_text(&engine, "SELECT CAST(false AS text)"),
        some("false")
    );
    // PG: coalesce over a typmodded numeric and an integer drops the
    // typmod (unconstrained numeric; the 0 keeps scale 0).
    assert_eq!(
        one_text(&engine, "SELECT coalesce(NULL::numeric(18,4), 0)::text"),
        some("0")
    );
    assert_eq!(
        one_text(&engine, "SELECT CAST(time '12:00' AS interval)::text"),
        some("12:00:00")
    );
    assert!(matches!(
        one_value(&engine, "SELECT CAST('NaN'::double precision AS numeric(5,2))"),
        Value::Numeric(ref d) if d.to_display_string() == "NaN"
    ));
    assert_eq!(
        one_text(&engine, "SELECT CAST('1e-310' AS double precision)::text"),
        some("1e-310")
    );
}

/// M8: `to_char` renders NaN/±Infinity instead of refusing the query.
#[test]
fn m8_to_char_specials() {
    let engine = Engine::in_memory();
    for (sql, expected) in [
        (
            "SELECT to_char('Infinity'::double precision, 'FM9990.00')",
            "####.##",
        ),
        (
            "SELECT to_char('-Infinity'::double precision, 'FM9990.00')",
            "-####.##",
        ),
        (
            "SELECT to_char('NaN'::double precision, 'FM9990.00')",
            "NaN",
        ),
        (
            "SELECT to_char('Infinity'::double precision, '9990.00')",
            " ####.##",
        ),
        ("SELECT to_char('NaN'::double precision, '999.99')", " NaN"),
        (
            "SELECT to_char('Infinity'::double precision, 'FM999999.99')",
            "######.##",
        ),
    ] {
        assert_eq!(one_text(&engine, sql), some(expected), "SQL: {sql}");
    }
}

/// L5: real→float8 widening is exact (f32 value widened), not via
/// the f32 shortest text.
#[test]
fn l5_real_widening_exact() {
    let engine = Engine::in_memory();
    assert_eq!(
        one_value(&engine, "SELECT 0.1::real + 0::double precision"),
        Value::Float(f64::from(0.1f32))
    );
    assert_eq!(
        one_text(&engine, "SELECT (0.1::real + 0::double precision)::text"),
        some("0.10000000149011612")
    );
}

/// Window stddev: a frame containing Inf is NaN; a later frame that
/// no longer contains it recovers (H3/H4 in the window kernels).
#[test]
fn window_stddev_nonfinite_frame() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, f DOUBLE)");
    ok(
        &engine,
        "INSERT INTO t VALUES \
         ('2024-01-01 00:00:00', 'Infinity'::double precision), \
         ('2024-01-01 00:01:00', 1.0), \
         ('2024-01-01 00:02:00', 2.0)",
    );
    let rows = value_rows(
        &engine,
        "SELECT stddev(f) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t ORDER BY ts",
    );
    assert_eq!(rows[0][0], Value::Null, "single-row sample frame: {rows:?}");
    // Frame containing Inf: PostgreSQL returns NaN (round-3 F2; the
    // escaped-NaN relation sentinel keeps it from collapsing to
    // NULL), and the finite recovery below is the H4 behaviour.
    assert!(
        matches!(rows[1][0], Value::Float(x) if x.is_nan()),
        "frame with Inf must be NaN: {rows:?}"
    );
    let expect = 1.0f64.sqrt() / 2.0f64.sqrt();
    assert!(
        matches!(rows[2][0], Value::Float(x) if (x - expect).abs() < 1e-12),
        "frame after Inf leaves must recover, got {:?}",
        rows[2][0]
    );
}

/// M9: `initcap` title-cases ASCII alphanumeric words (C locale).
#[test]
fn m9_initcap() {
    let engine = Engine::in_memory();
    for (sql, expected) in [
        ("SELECT initcap('hi THOMAS')", "Hi Thomas"),
        ("SELECT initcap('a1b')", "A1b"),
        ("SELECT initcap('hello-world')", "Hello-World"),
        ("SELECT initcap('élLo')", "éLlo"),
        ("SELECT initcap('  x')", "  X"),
    ] {
        assert_eq!(one_text(&engine, sql), some(expected), "SQL: {sql}");
    }
    assert_eq!(one_value(&engine, "SELECT initcap(NULL)"), Value::Null);
}

/// M6: a bare alias on `generate_series` renames its single output
/// column in PostgreSQL (`FROM generate_series(1,2) g` – `g` is the
/// column name), including in comma joins.
#[test]
fn m6_bare_tvf_alias() {
    let engine = Engine::in_memory();
    assert_eq!(
        text_rows(&engine, "SELECT g FROM generate_series(1, 2) g"),
        vec![vec![some("1")], vec![some("2")]]
    );
    assert!(
        engine
            .execute("SELECT generate_series FROM generate_series(1, 2) g")
            .is_err(),
        "function-name column must not survive a bare alias"
    );
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, id INTEGER)");
    ok(
        &engine,
        "INSERT INTO t VALUES ('2024-01-01 00:00:00', 1), ('2024-01-01 00:01:00', 2)",
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, g FROM t, generate_series(1, 2) g ORDER BY id, g"
        ),
        vec![
            vec![some("1"), some("1")],
            vec![some("1"), some("2")],
            vec![some("2"), some("1")],
            vec![some("2"), some("2")],
        ]
    );
    // Explicit column alias shape still works.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT v FROM generate_series(1, 2) AS g(v) ORDER BY v"
        ),
        vec![vec![some("1")], vec![some("2")]]
    );
}

/// M7: jsonb operators `?`, `?|`, `?&`, `@>`, `<@`, `#>`/`#>>`
/// (PostgreSQL semantics, C-locale oracle).
#[test]
fn m7_jsonb_operators() {
    let engine = Engine::in_memory();
    for (sql, expected) in [
        ("SELECT '{\"a\":1}'::jsonb ? 'a'", "t"),
        ("SELECT '{\"a\":1}'::jsonb ? 'b'", "f"),
        ("SELECT '[1,2]'::jsonb ? '1'", "f"),
        ("SELECT '[\"x\",\"y\"]'::jsonb ? 'x'", "t"),
        ("SELECT '\"abc\"'::jsonb ? 'a'", "f"),
        ("SELECT '{\"a\":1}'::jsonb ?| array['b','a']", "t"),
        ("SELECT '{\"a\":1}'::jsonb ?& array['a','b']", "f"),
        ("SELECT '{\"a\":1}'::jsonb ?& array['a', NULL]", "t"),
        ("SELECT '{\"a\":1}'::jsonb ?| array['b', NULL]", "f"),
        ("SELECT '{\"a\":1}'::jsonb ?| array[]::text[]", "f"),
        ("SELECT '{\"a\":1}'::jsonb ?& array[]::text[]", "t"),
        ("SELECT '{\"a\":1}'::jsonb @> '{\"a\":1}'::jsonb", "t"),
        (
            "SELECT '{\"a\":{\"b\":2}}'::jsonb @> '{\"a\":{\"b\":2}}'::jsonb",
            "t",
        ),
        ("SELECT '[1,2,3]'::jsonb @> '[3,1]'::jsonb", "t"),
        ("SELECT '[1,2,3]'::jsonb @> '2'::jsonb", "t"),
        ("SELECT '[1,2,3]'::jsonb @> '4'::jsonb", "f"),
        ("SELECT '{\"a\":1}'::jsonb @> '{\"a\":2}'::jsonb", "f"),
        ("SELECT '1.0'::jsonb @> '1'::jsonb", "t"),
        ("SELECT 'null'::jsonb @> 'null'::jsonb", "t"),
        (
            "SELECT '{\"a\":1}'::jsonb <@ '{\"a\":1,\"b\":2}'::jsonb",
            "t",
        ),
    ] {
        assert_eq!(one_text(&engine, sql), some(expected), "SQL: {sql}");
    }
    // NULL propagation.
    assert_eq!(
        one_value(&engine, "SELECT '{\"a\":1}'::jsonb ? NULL::text"),
        Value::Null
    );
    assert_eq!(one_value(&engine, "SELECT NULL::jsonb ? 'a'"), Value::Null);
    assert_eq!(
        one_value(&engine, "SELECT NULL::jsonb @> '{\"a\":1}'::jsonb"),
        Value::Null
    );
    // `#>` / `#>>`.
    assert_eq!(
        one_text(
            &engine,
            "SELECT ('{\"a\":{\"b\":2}}'::jsonb #> '{a,b}'::text[])::text"
        ),
        some("2")
    );
    assert_eq!(
        one_text(
            &engine,
            "SELECT '{\"a\":{\"b\":2}}'::jsonb #>> '{a,b}'::text[]"
        ),
        some("2")
    );
    assert_eq!(
        one_value(&engine, "SELECT '{\"a\":1}'::jsonb #> '{x}'::text[]"),
        Value::Null
    );
    assert_eq!(
        one_text(&engine, "SELECT '{\"a\":1}'::jsonb #>> '{a}'::text[]"),
        some("1")
    );
    // Plain `json` has no such operators in PostgreSQL (42883).
    assert!(engine.execute("SELECT '{\"a\":1}'::json ? 'a'").is_err());
    assert!(engine
        .execute("SELECT '{\"a\":1}'::json @> '{\"a\":1}'::json")
        .is_err());
    // `?|` with a scalar (non-array) rhs errors in PG (22P02-ish);
    // at minimum it must not silently succeed.
    assert!(
        engine.execute("SELECT '{\"a\":1}'::jsonb ?| 'a'").is_err(),
        "?| scalar rhs must error"
    );
    // Bind placeholder `?` is untouched by the textual rewrite.
    // (Covered by engine bind tests; here a plain `= ?` shape via
    // literal must still parse as placeholder, not operator.)
    assert!(engine.execute("SELECT 1 WHERE 1 = ?").is_err());
}

/// H5: `||` with an array operand is array concatenation/append/
/// prepend in PostgreSQL (typed result), not text concatenation;
/// `array_cat`/`array_append`/`array_prepend` share the semantics
/// incl. NULL-array handling and element-type unification.
#[test]
fn h5_array_concat_operator() {
    let engine = Engine::in_memory();
    let col_ty = |sql: &str| match ok(&engine, sql) {
        QueryResult::Rows(rs) => rs.column_types[0],
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    };
    for (sql, expected) in [
        ("SELECT ARRAY[1,2] || ARRAY[3]", "{1,2,3}"),
        ("SELECT ARRAY[1] || 9", "{1,9}"),
        ("SELECT 9 || ARRAY[1]", "{9,1}"),
        ("SELECT ARRAY['a'] || 'b'::text", "{a,b}"),
        ("SELECT 'b'::text || ARRAY['a']", "{b,a}"),
        ("SELECT ARRAY[true] || false", "{t,f}"),
        ("SELECT ARRAY[1.0,2.0] || ARRAY[3]", "{1.0,2.0,3}"),
        ("SELECT ARRAY[1,2] || 3.5", "{1,2,3.5}"),
        ("SELECT '{1,2}'::int[] || 3", "{1,2,3}"),
        ("SELECT '{1,2}'::int[] || '{3}'::int[]", "{1,2,3}"),
        ("SELECT ARRAY[]::int[] || ARRAY[1]", "{1}"),
        ("SELECT ARRAY[1,2] || ARRAY[]::int[]", "{1,2}"),
        ("SELECT array_append(NULL::int[], 1)", "{1}"),
        ("SELECT array_append(ARRAY[1], NULL::int)", "{1,NULL}"),
        ("SELECT array_prepend(0, ARRAY[1])", "{0,1}"),
        ("SELECT array_prepend(0, NULL::int[])", "{0}"),
        ("SELECT array_cat(NULL::int[], ARRAY[2])", "{2}"),
        ("SELECT array_cat(ARRAY[1], NULL::int[])", "{1}"),
        ("SELECT ARRAY[1,2] || NULL::int[]", "{1,2}"),
        ("SELECT NULL::int[] || ARRAY[2]", "{2}"),
        ("SELECT ARRAY[1] || NULL::int", "{1,NULL}"),
        ("SELECT NULL::int || ARRAY[1]", "{NULL,1}"),
        ("SELECT ARRAY[1] || NULL", "{1}"),
        ("SELECT NULL || ARRAY[1]", "{1}"),
        ("SELECT ARRAY[[1,2],[3,4]]", "{{1,2},{3,4}}"),
        (
            "SELECT ARRAY[[1,2],[3,4]] || ARRAY[[5,6]]",
            "{{1,2},{3,4},{5,6}}",
        ),
        (
            "SELECT ARRAY[[1,2],[3,4]] || ARRAY[5,6]",
            "{{1,2},{3,4},{5,6}}",
        ),
        (
            "SELECT ARRAY[5,6] || ARRAY[[1,2],[3,4]]",
            "{{5,6},{1,2},{3,4}}",
        ),
        ("SELECT cardinality(ARRAY[[1,2],[3,4]])", "4"),
        ("SELECT array_upper(ARRAY[[1,2],[3,4]], 2)", "2"),
        ("SELECT array_length(ARRAY[[1,2],[3,4]], 2)", "2"),
        ("SELECT array_cat('{1,2}', '{3,4}')", "{1,2,3,4}"),
        ("SELECT 'a' || 'b'", "ab"),
    ] {
        assert_eq!(one_text(&engine, sql), some(expected), "SQL: {sql}");
    }
    // Both-NULL array_cat stays NULL.
    assert_eq!(
        one_value(&engine, "SELECT array_cat(NULL::int[], NULL::int[])"),
        Value::Null
    );
    // Planned array OIDs follow the unified element type.
    assert_eq!(
        col_ty("SELECT ARRAY[1,2] || ARRAY[3]"),
        SqlType::Array(1007)
    );
    assert_eq!(col_ty("SELECT ARRAY[1] || 2::bigint"), SqlType::Array(1016));
    assert_eq!(
        col_ty("SELECT array_append(ARRAY[1::smallint], 2::smallint)"),
        SqlType::Array(1005)
    );
    assert_eq!(
        col_ty("SELECT array_cat(ARRAY[1::smallint], ARRAY[2::smallint])"),
        SqlType::Array(1005)
    );
    assert_eq!(col_ty("SELECT ARRAY[true] || false"), SqlType::Array(1000));
    assert_eq!(
        col_ty("SELECT ARRAY[1.0,2.0] || ARRAY[3]"),
        SqlType::Array(1231)
    );
    assert_eq!(
        col_ty("SELECT array_append(NULL::int[], 1)"),
        SqlType::Array(1007)
    );
    // PostgreSQL errors: malformed bare array literal, incompatible
    // element types, incompatible shapes, element into a 2-D array.
    for sql in [
        "SELECT ARRAY['a'] || 'b'",
        "SELECT 'b' || ARRAY['a']",
        "SELECT ARRAY[1,2] || ARRAY['x']",
        "SELECT ARRAY['a'] || 1",
        "SELECT ARRAY[1,2] || ARRAY[[3]]",
        "SELECT ARRAY[[1,2],[3,4]] || 5",
        "SELECT array_append(ARRAY[[1,2],[3,4]], 5)",
    ] {
        assert!(engine.execute(sql).is_err(), "{sql} must error");
    }
    // Row path: array operand built from a column element.
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, id INTEGER)");
    ok(
        &engine,
        "INSERT INTO t VALUES ('2024-01-01 00:00:00', 1), ('2024-01-01 00:01:00', 2)",
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT (ARRAY[id] || ARRAY[3])::text FROM t ORDER BY id"
        ),
        vec![vec![some("{1,3}")], vec![some("{2,3}")]]
    );
}

/// M4/M5: window `GROUPS` frames count peer groups (not rows), and
/// `EXCLUDE CURRENT ROW|GROUP|TIES` removes rows from the frame
/// before aggregation. Expected values are PostgreSQL 18.7.
#[test]
fn m4_m5_window_groups_exclude() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE w (id INT, k INT, v INT, f DOUBLE)");
    ok(
        &engine,
        "INSERT INTO w VALUES (1,10,100,1.5),(2,10,200,2.5),(3,20,300,3.5),(4,20,400,4.5),(5,30,500,5.5)",
    );
    let second = |sql: &str| -> Vec<Option<String>> {
        text_rows(&engine, sql)
            .iter()
            .map(|r| r[1].clone())
            .collect()
    };
    // GROUPS with true peers ORDER BY k: groups {1,2}, {3,4}, {5}.
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM w ORDER BY id"),
        vec![some("300"), some("300"), some("1000"), some("1000"), some("1200")]
    );
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY k GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING) FROM w ORDER BY id"),
        vec![some("1000"), some("1000"), some("1200"), some("1200"), some("500")]
    );
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY k GROUPS BETWEEN 2 PRECEDING AND 1 FOLLOWING) FROM w ORDER BY id"),
        vec![some("1000"), some("1000"), some("1500"), some("1500"), some("1500")]
    );
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY k GROUPS UNBOUNDED PRECEDING) FROM w ORDER BY id"),
        vec![
            some("300"),
            some("300"),
            some("1000"),
            some("1000"),
            some("1500")
        ]
    );
    // Unique ORDER BY keys make every row its own peer group.
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM w ORDER BY id"),
        vec![some("100"), some("300"), some("500"), some("700"), some("900")]
    );
    // EXCLUDE TIES keeps the current row, drops its peers.
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM w ORDER BY id"),
        vec![some("100"), some("200"), some("600"), some("700"), some("1200")]
    );
    assert_eq!(
        second("SELECT id, min(v) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM w ORDER BY id"),
        vec![some("100"), some("200"), some("100"), some("100"), some("300")]
    );
    // EXCLUDE GROUP drops the whole peer group.
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM w ORDER BY id"),
        vec![None, None, some("300"), some("300"), some("700")]
    );
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP) FROM w ORDER BY id"),
        vec![some("1200"), some("1200"), some("800"), some("800"), some("1000")]
    );
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM w ORDER BY id"),
        vec![None, None, some("300"), some("300"), some("1000")]
    );
    // EXCLUDE CURRENT ROW over ROWS/GROUPS frames and partitions.
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM w ORDER BY id"),
        vec![some("200"), some("400"), some("600"), some("800"), some("400")]
    );
    assert_eq!(
        second("SELECT id, count(v) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) FROM w ORDER BY id"),
        vec![some("1"), some("1"), some("3"), some("3"), some("2")]
    );
    assert_eq!(
        second("SELECT id, sum(v) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) FROM w ORDER BY id"),
        vec![None, some("100"), None, some("300"), None]
    );
    // Current row outside the frame: EXCLUDE is a no-op.
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING EXCLUDE CURRENT ROW) FROM w ORDER BY id"),
        vec![None, some("100"), some("200"), some("300"), some("400")]
    );
    // count(*) and FILTER with EXCLUDE.
    assert_eq!(
        second("SELECT id, count(*) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) FROM w ORDER BY id"),
        vec![some("4"), some("4"), some("4"), some("4"), some("4")]
    );
    assert_eq!(
        second("SELECT id, count(*) FILTER (WHERE v > 150) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) FROM w ORDER BY id"),
        vec![some("4"), some("3"), some("3"), some("3"), some("3")]
    );
    // first_value / last_value / nth_value see the excluded frame.
    assert_eq!(
        second("SELECT id, first_value(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) FROM w ORDER BY id"),
        vec![some("100"), some("200"), some("100"), some("100"), some("100")]
    );
    assert_eq!(
        second("SELECT id, last_value(v) OVER (ORDER BY k, id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP) FROM w ORDER BY id"),
        vec![some("500"), some("500"), some("500"), some("500"), some("400")]
    );
    assert_eq!(
        second("SELECT id, nth_value(v, 2) OVER (ORDER BY k, id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) FROM w ORDER BY id"),
        vec![some("300"), some("300"), some("200"), some("200"), some("200")]
    );
    // Float/numeric aggregates through the EXCLUDE path.
    assert_eq!(
        second("SELECT id, avg(f) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW)::text FROM w ORDER BY id"),
        vec![some("2.5"), some("2.5"), some("3.5"), some("4.5"), some("4.5")]
    );
    assert_eq!(
        second("SELECT id, sum(f) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW)::text FROM w ORDER BY id"),
        vec![some("2.5"), some("5"), some("7"), some("9"), some("4.5")]
    );
    assert_eq!(
        second("SELECT id, avg(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW)::text FROM w ORDER BY id"),
        vec![
            some("200.0000000000000000"),
            some("200.0000000000000000"),
            some("300.0000000000000000"),
            some("400.0000000000000000"),
            some("400.0000000000000000")
        ]
    );
    // stddev over a two-value excluded frame; singleton frames are NULL.
    let sd = value_rows(
        &engine,
        "SELECT id, stddev(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM w ORDER BY id",
    );
    assert_eq!(sd[0][1], Value::Null);
    assert_eq!(sd[4][1], Value::Null);
    for r in &sd[1..4] {
        assert!(
            matches!(r[1], Value::Float(x) if (x - 141.4213562373095).abs() < 1e-9),
            "stddev must be ~141.4213562373095, got {:?}",
            r[1]
        );
    }
    // row_number accepts (and ignores) the frame clause, EXCLUDE included.
    assert_eq!(
        second("SELECT id, row_number() OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM w ORDER BY id"),
        vec![some("1"), some("2"), some("3"), some("4"), some("5")]
    );
    // Errors: EXCLUDE requires an explicit frame in the inline
    // definition (PG: syntax error); the internal wrapper is not a
    // callable function.
    for sql in [
        "SELECT id, sum(v) OVER (ORDER BY k EXCLUDE GROUP) FROM w ORDER BY id",
        "SELECT id, sum(v) OVER (w EXCLUDE GROUP) FROM w WINDOW w AS (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) ORDER BY id",
        "SELECT __esuyo_win_exclude_ties(sum(v)) FROM w",
    ] {
        assert!(engine.execute(sql).is_err(), "{sql} must error");
    }
}

/// #21: RANGE frame offset bounds over a computed NaN ORDER BY key
/// (NaN produced by an expression, never stored). PostgreSQL sorts
/// NaN as the greatest value (NaN peers are frames of their own);
/// the frame-key sentinel must not place NaN at the NULL end.
/// Expected values are PostgreSQL 18.7 (verified with the oracle).
#[test]
fn range_offset_frame_computed_nan_key() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE tf (id INT, o DOUBLE PRECISION, v DOUBLE PRECISION)",
    );
    ok(
        &engine,
        "INSERT INTO tf VALUES (1,10.0,5.0),(2,20.0,-7.0),(3,20.0,11.0),(4,NULL,NULL),(5,30.0,4.0),(6,20.0,4.0)",
    );
    let nan_key = "CASE WHEN id IN (2,5) THEN 'Infinity'::float8 - 'Infinity'::float8 ELSE o END";
    let second = |sql: &str| -> Vec<Value> {
        value_rows(&engine, sql)
            .iter()
            .map(|r| r[1].clone())
            .collect()
    };
    // DESC NULLS LAST: NaN rows sort first (greatest value), and a
    // NaN current row's offset frame is its NaN peer group (-7+4).
    assert_eq!(
        second(&format!("SELECT id, sum(v) OVER (ORDER BY {nan_key} DESC NULLS LAST RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING) FROM tf ORDER BY id")),
        vec![
            Value::Float(5.0),
            Value::Float(-3.0),
            Value::Float(15.0),
            Value::Null,
            Value::Float(-3.0),
            Value::Float(15.0)
        ]
    );
    // ASC NULLS LAST EXCLUDE CURRENT ROW: NaN frame minus current.
    assert_eq!(
        second(&format!("SELECT id, sum(v) OVER (ORDER BY {nan_key} ASC NULLS LAST RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING EXCLUDE CURRENT ROW) FROM tf ORDER BY id")),
        vec![
            Value::Null,
            Value::Float(4.0),
            Value::Float(4.0),
            Value::Null,
            Value::Float(-7.0),
            Value::Float(11.0)
        ]
    );
    // ASC NULLS FIRST EXCLUDE GROUP: every frame is only its own
    // peer group (NULL, value-20, NaN included), so all sums empty.
    assert_eq!(
        second(&format!("SELECT id, sum(v) OVER (ORDER BY {nan_key} ASC NULLS FIRST RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING EXCLUDE GROUP) FROM tf ORDER BY id")),
        vec![Value::Null; 6]
    );
    // NULL keys keep peer-group RANGE offset frames (unchanged).
    ok(
        &engine,
        "CREATE TABLE tn (id INT, o DOUBLE PRECISION, v DOUBLE PRECISION)",
    );
    ok(
        &engine,
        "INSERT INTO tn VALUES (1,10.0,1.0),(2,NULL,2.0),(3,NULL,4.0),(4,30.0,8.0)",
    );
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY o ASC NULLS LAST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM tn ORDER BY id"),
        vec![
            Value::Float(1.0),
            Value::Float(6.0),
            Value::Float(6.0),
            Value::Float(8.0)
        ]
    );
}

/// L3: `least`/`greatest` return the winning argument converted to
/// the common type but without applying a numeric typmod — the
/// winner keeps its own scale (PostgreSQL 18.7).
#[test]
fn l3_least_greatest_winner_scale() {
    let engine = Engine::in_memory();
    let cases = [
        (
            "SELECT least(1::smallint, 0.0000::numeric(18,4))::text",
            "0.0000",
        ),
        (
            "SELECT greatest(1::smallint, 0.0000::numeric(18,4))::text",
            "1",
        ),
        (
            "SELECT least(0.0000::numeric(18,4), 1::smallint)::text",
            "0.0000",
        ),
        (
            "SELECT least(2.500::numeric(10,3), 2.5::numeric(10,1))::text",
            "2.500",
        ),
        (
            "SELECT greatest(2.500::numeric(10,3), 2.5::numeric(10,1))::text",
            "2.500",
        ),
        (
            "SELECT least(1::numeric(10,2), 1.005::numeric(10,3))::text",
            "1.00",
        ),
        ("SELECT greatest(1.5::numeric(10,1), 2::int)::text", "2"),
        ("SELECT least(1.5::numeric(10,1), 2::int)::text", "1.5"),
        ("SELECT least(1, 2.500)::text", "1"),
        ("SELECT greatest(1, 2.500)::text", "2.500"),
        (
            "SELECT least(2::smallint, 1.500::numeric(10,3))::text",
            "1.500",
        ),
        (
            "SELECT least(1.500::numeric(10,3), 2::smallint)::text",
            "1.500",
        ),
    ];
    for (sql, want) in cases {
        assert_eq!(one_text(&engine, sql), some(want), "{sql}");
    }
    // NULL arguments are ignored; all-NULL is NULL.
    assert_eq!(
        one_text(
            &engine,
            "SELECT least(NULL::numeric(10,2), 1.5::numeric(10,1))::text"
        ),
        some("1.5")
    );
    assert_eq!(
        one_text(
            &engine,
            "SELECT greatest(1.5::numeric(10,1), NULL::numeric(10,2))::text"
        ),
        some("1.5")
    );
    assert_eq!(
        one_text(
            &engine,
            "SELECT least(NULL::numeric(10,2), NULL::numeric(10,3))::text"
        ),
        None
    );
    // Non-numeric winners are unaffected.
    assert_eq!(
        one_text(
            &engine,
            "SELECT least('b'::varchar(1), 'aa'::varchar(3))::text"
        ),
        some("aa")
    );
    assert_eq!(
        one_text(
            &engine,
            "SELECT greatest('b'::varchar(1), 'aa'::varchar(3))::text"
        ),
        some("b")
    );
    // Column path: the winning row's own scale survives.
    ok(
        &engine,
        "CREATE TABLE n (ts TIMESTAMP, a NUMERIC(10,2), b NUMERIC(10,4))",
    );
    ok(
        &engine,
        "INSERT INTO n VALUES ('2024-01-01 00:00:00', 1.5, 2.5000), ('2024-01-01 00:01:00', 3.5, 0.2500)",
    );
    assert_eq!(
        text_rows(&engine, "SELECT least(a, b)::text FROM n ORDER BY ts"),
        vec![vec![some("1.50")], vec![some("0.2500")]]
    );
    assert_eq!(
        text_rows(&engine, "SELECT greatest(a, b)::text FROM n ORDER BY ts"),
        vec![vec![some("2.5000")], vec![some("3.50")]]
    );
}

/// Parallel chunk error precedence is deterministic: when several
/// segments fail with different errors, the earliest segment's
/// error wins (sequential-scan semantics), regardless of which
/// rayon task happens to finish first.
#[test]
fn parallel_chunk_error_precedence() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, l BIGINT, d DOUBLE)");
    // First inserted batch: division by zero.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2024-01-01 00:00:00', 1, -0.0), ('2024-01-01 00:01:00', 4, 2.0)",
    );
    // Second batch: finite-input overflow.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2024-01-01 00:02:00', 9223372036854775807, 1e-300), ('2024-01-01 00:03:00', 4, 2.0)",
    );
    for _ in 0..10 {
        for sql in ["SELECT MAX(l / d) FROM t", "SELECT MIN(l / d) FROM t"] {
            match engine.execute(sql) {
                Err(Error::DivisionByZero) => {}
                other => panic!("{sql}: expected DivisionByZero, got {other:?}"),
            }
        }
    }
}

/// F2: variance aggregates over a NaN input return NaN
/// (aggregate and window forms, from VALUES/subquery inputs, NULLs
/// ignored); a sliding frame recovers a finite result once the NaN
/// row leaves. PostgreSQL 18.7.
#[test]
fn f2_variance_over_nan_values_and_window() {
    let engine = Engine::in_memory();
    for agg in [
        "stddev_samp(x)",
        "stddev_pop(x)",
        "var_samp(x)",
        "var_pop(x)",
        "variance(x)",
    ] {
        let v = one_value(
            &engine,
            &format!(
                "SELECT {agg} FROM (VALUES ('NaN'::float8), (1.0::float8), (2.0::float8), (NULL::float8)) v(x)"
            ),
        );
        assert!(
            matches!(v, Value::Float(f) if f.is_nan()),
            "{agg} over NaN must be NaN, got {v:?}"
        );
    }
    // Inf likewise (never a clamped finite value).
    let v = one_value(
        &engine,
        "SELECT var_samp(x) FROM (VALUES ('Infinity'::float8), (1.0::float8)) v(x)",
    );
    assert!(matches!(v, Value::Float(f) if f.is_nan()), "got {v:?}");
    // Window: NaN in frame -> NaN; finite again after it leaves.
    let rows = value_rows(
        &engine,
        "SELECT n, stddev_pop(x) OVER (ORDER BY n ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
         FROM (VALUES (1, 'NaN'::float8), (2, 1.0::float8), (3, 2.0::float8), (4, 3.0::float8)) v(n, x) \
         ORDER BY n",
    );
    assert!(
        matches!(rows[0][1], Value::Float(f) if f.is_nan()),
        "{:?}",
        rows[0]
    );
    assert!(
        matches!(rows[1][1], Value::Float(f) if f.is_nan()),
        "{:?}",
        rows[1]
    );
    assert_eq!(rows[2][1], Value::Float(0.5), "{:?}", rows[2]);
    assert_eq!(rows[3][1], Value::Float(0.5), "{:?}", rows[3]);
    // Edge: all-NULL input stays NULL, not NaN.
    assert_eq!(
        one_value(
            &engine,
            "SELECT stddev_samp(x) FROM (VALUES (NULL::float8), (NULL::float8)) v(x)"
        ),
        Value::Null
    );
}

/// F3: variance that overflows float8 errors 22003 (not a
/// NaN result); scaled-but-finite variance succeeds.
#[test]
fn f3_variance_overflow_is_22003() {
    let engine = Engine::in_memory();
    for agg in ["stddev_samp(x)", "var_samp(x)", "var_pop(x)"] {
        let sql = format!(
            "SELECT {agg} FROM (VALUES (1e308::float8), (-1e308::float8), (0.1::float8)) v(x)"
        );
        assert!(
            matches!(engine.execute(&sql), Err(Error::Overflow(_))),
            "{sql} must error Overflow, got {:?}",
            engine.execute(&sql)
        );
    }
    // Window form overflows the same way.
    let sql = "SELECT stddev_pop(x) OVER () FROM (VALUES (1e308::float8), (-1e308::float8), (0.1::float8)) v(x)";
    assert!(
        matches!(engine.execute(sql), Err(Error::Overflow(_))),
        "window overflow must error, got {:?}",
        engine.execute(sql)
    );
    // PostgreSQL's transition overflows on intermediates even when
    // the final variance is finite (fitted against PG 18.7):
    // {1e154, -1e154} errors although var_pop would be 1e308.
    assert!(matches!(
        engine.execute("SELECT var_pop(x) FROM (VALUES (1e154::float8), (-1e154::float8)) v(x)"),
        Err(Error::Overflow(_))
    ));
    // Finite huge case PG accepts: {1e154, 0, 0} var_samp = 1e308/3.
    let var = one_value(
        &engine,
        "SELECT var_samp(x) FROM (VALUES (1e154::float8), (0.0::float8), (0.0::float8)) v(x)",
    );
    assert!(
        matches!(var, Value::Float(f) if f.is_finite() && (f / (1e308 / 3.0) - 1.0).abs() < 1e-12),
        "var_samp ~1e308/3, got {var:?}"
    );
    // Edge: identical huge values have zero variance when the
    // running sum stays finite ({5e307, 5e307} -> 0 in PG), but
    // {1e308, 1e308} errors on the sum overflow in PG too.
    assert_eq!(
        one_value(
            &engine,
            "SELECT stddev_samp(x) FROM (VALUES (5e307::float8), (5e307::float8)) v(x)"
        ),
        Value::Float(0.0)
    );
    assert!(matches!(
        engine.execute("SELECT stddev_samp(x) FROM (VALUES (1e308::float8), (1e308::float8)) v(x)"),
        Err(Error::Overflow(_))
    ));
}

/// F1: every EXCLUDE form parses and matches PG — inline
/// `EXCLUDE NO OTHERS` (ROWS/RANGE/GROUPS) and exclusions carried
/// by named windows (all modes, bare `OVER w`, chained, inline
/// additions over a named base).
#[test]
fn f1_exclude_no_others_and_named_windows() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE w (id INT, k INT, v INT, f DOUBLE)");
    ok(
        &engine,
        "INSERT INTO w VALUES (1,10,100,1.5),(2,10,200,2.5),(3,20,300,3.5),(4,20,400,4.5),(5,30,500,5.5)",
    );
    let second = |sql: &str| -> Vec<Option<String>> {
        text_rows(&engine, sql)
            .iter()
            .map(|r| r[1].clone())
            .collect()
    };
    // Inline NO OTHERS = no exclusion, for every frame unit.
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE NO OTHERS) FROM w ORDER BY id"),
        vec![some("300"), some("600"), some("900"), some("1200"), some("900")]
    );
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE NO OTHERS) FROM w ORDER BY id"),
        vec![some("300"), some("300"), some("1000"), some("1000"), some("1500")]
    );
    assert_eq!(
        second("SELECT id, sum(v) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE NO OTHERS) FROM w ORDER BY id"),
        vec![some("300"), some("300"), some("1000"), some("1000"), some("1200")]
    );
    // Named-window exclusions: bare OVER w, parenthesised, chained.
    assert_eq!(
        second("SELECT id, sum(v) OVER w FROM w WINDOW w AS (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES) ORDER BY id"),
        vec![some("100"), some("200"), some("600"), some("700"), some("1200")]
    );
    // PostgreSQL refuses to copy a framed named window: both the
    // parenthesised reference and a chained definition over it are
    // 42P20 (`cannot copy window "w" ...`), while bare `OVER w`
    // above keeps the frame and its exclusion.
    for sql in [
        "SELECT id, sum(v) OVER (w) FROM w WINDOW w AS (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) ORDER BY id",
        "SELECT id, sum(v) OVER w2 FROM w WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW), w2 AS (w) ORDER BY id",
    ] {
        match engine.execute(sql) {
            Err(Error::TypeError(msg)) if msg.contains("cannot copy window") => {}
            other => panic!("expected cannot-copy-window error for {sql}, got {other:?}"),
        }
    }
    // Copying an unframed named window and adding the frame (with
    // its exclusion) in the copy is fine.
    assert_eq!(
        second("SELECT id, sum(v) OVER w2 FROM w WINDOW w AS (ORDER BY id), w2 AS (w ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) ORDER BY id"),
        vec![some("200"), some("400"), some("600"), some("800"), some("400")]
    );
    assert_eq!(
        second("SELECT id, sum(v) OVER w FROM w WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE NO OTHERS) ORDER BY id"),
        vec![some("300"), some("600"), some("900"), some("1200"), some("900")]
    );
    // Inline frame clauses added over a named base keep working.
    assert_eq!(
        second("SELECT id, sum(v) OVER (w) FROM w WINDOW w AS (ORDER BY k) ORDER BY id"),
        vec![
            some("300"),
            some("300"),
            some("1000"),
            some("1000"),
            some("1500")
        ]
    );
    // Edge: EXCLUDE in a named definition still requires a frame.
    assert!(engine
        .execute(
            "SELECT id, sum(v) OVER w FROM w WINDOW w AS (ORDER BY k EXCLUDE GROUP) ORDER BY id"
        )
        .is_err());
}

/// F4: SAMPLE BY over a timestamptz column keeps the
/// timestamptz type (OID 1184) and renders the bucket in the
/// session zone; a plain timestamp column stays naive.
#[test]
fn f4_sample_by_timestamptz_keeps_type_and_zone() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE dst (ts TIMESTAMPTZ, v INT)");
    ok(
        &engine,
        "INSERT INTO dst VALUES ('2024-03-10 00:30:00-05'::timestamptz, 1), ('2024-03-10 12:00:00-04'::timestamptz, 2), ('2024-03-11 01:00:00-04'::timestamptz, 3)",
    );
    ok(&engine, "SET timezone = 'America/New_York'");
    let rs = match ok(
        &engine,
        "SELECT ts, sum(v) FROM dst SAMPLE BY 1d ORDER BY ts",
    ) {
        QueryResult::Rows(rs) => rs,
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(
        rs.column_types[0],
        SqlType::TimestampTz,
        "bucket must be timestamptz"
    );
    let rows = rs.to_text_rows();
    assert_eq!(rows.len(), 2, "{rows:?}");
    // Buckets are UTC-day aligned instants rendered in the session
    // zone: the Mar-10 UTC bucket starts 2024-03-09 19:00 EST.
    assert!(
        rows[0][0]
            .as_deref()
            .is_some_and(|t| t.starts_with("2024-03-09 19:00")),
        "{rows:?}"
    );
    assert!(
        rows[0][0].as_deref().is_some_and(|t| t.contains("-05")),
        "EST offset expected: {rows:?}"
    );
    assert_eq!(rows[0][1], some("3"));
    assert_eq!(rows[1][1], some("3"));
    // Edge: naive timestamp SAMPLE BY stays timestamp (1114).
    ok(&engine, "CREATE TABLE nts (ts TIMESTAMP, v INT)");
    ok(&engine, "INSERT INTO nts VALUES ('2024-01-01 10:00:00', 1)");
    let rs = match ok(&engine, "SELECT ts, sum(v) FROM nts SAMPLE BY 1d") {
        QueryResult::Rows(rs) => rs,
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(rs.column_types[0], SqlType::Timestamp);
}

/// residual 1: computed NaN survives window/subquery
/// materialisation (mavg over ±Inf, avg over a VALUES-computed NaN,
/// GROUP BY on a computed-NaN key); stored NaN still reads NULL.
#[test]
fn computed_nan_survives_window_and_subquery() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE m (ts TIMESTAMP, f DOUBLE)");
    ok(
        &engine,
        "INSERT INTO m VALUES \
         ('2024-01-01 00:00:00', 'Infinity'::double precision), \
         ('2024-01-01 00:01:00', '-Infinity'::double precision), \
         ('2024-01-01 00:02:00', 1.0), \
         ('2024-01-01 00:03:00', 3.0)",
    );
    let rows = text_rows(
        &engine,
        "SELECT mavg(f, 2) OVER (ORDER BY ts) FROM m ORDER BY ts",
    );
    assert_eq!(
        rows[1],
        vec![some("NaN")],
        "Inf + -Inf average must be NaN: {rows:?}"
    );
    assert_eq!(
        rows[2],
        vec![some("-Infinity")],
        "avg(-Inf, 1) is -Inf: {rows:?}"
    );
    assert_eq!(rows[3], vec![some("2")], "{rows:?}");
    // Window avg over a VALUES-computed NaN.
    assert!(matches!(
        one_value(
            &engine,
            "SELECT avg(x) OVER () FROM (VALUES ('Infinity'::float8 * 0.0::float8)) v(x)"
        ),
        Value::Float(f) if f.is_nan()
    ));
    // Aggregate over a subquery-computed NaN.
    assert!(matches!(
        one_value(
            &engine,
            "SELECT avg(x) FROM (VALUES ('Infinity'::float8 * 0.0::float8), (1.0::float8)) v(x)"
        ),
        Value::Float(f) if f.is_nan()
    ));
    // GROUP BY treats computed NaNs as one group (PG: NaN = NaN here).
    let rows = text_rows(
        &engine,
        "SELECT x::text, count(*) FROM (VALUES ('Infinity'::float8 * 0.0::float8), ('Infinity'::float8 * 0.0::float8), (1.0::float8)) v(x) GROUP BY x ORDER BY count(*) DESC, x::text",
    );
    assert_eq!(rows[0], vec![some("NaN"), some("2")], "{rows:?}");
    // Edge: stored NaN remains the NULL sentinel (skipped by avg).
    ok(&engine, "CREATE TABLE s (ts TIMESTAMP, f DOUBLE)");
    ok(
        &engine,
        "INSERT INTO s VALUES \
         ('2024-01-01 00:00:00', 1.0), \
         ('2024-01-01 00:01:00', 'NaN'::double precision), \
         ('2024-01-01 00:02:00', 2.0)",
    );
    assert_eq!(
        one_value(&engine, "SELECT avg(f) FROM s"),
        Value::Float(1.5)
    );
    assert_eq!(
        text_rows(&engine, "SELECT f FROM s ORDER BY ts")[1],
        vec![None]
    );
}

/// F5: signed-zero text follows PostgreSQL — a negated
/// numeric zero converts to +0 float8, while genuine float8 -0
/// (parsed text, unary minus on float8) prints `-0`.
#[test]
fn f5_signed_zero_text() {
    let engine = Engine::in_memory();
    assert_eq!(one_text(&engine, "SELECT 0.1::float8 * -0.0"), some("0"));
    assert_eq!(
        one_text(&engine, "SELECT 0.1::float8 * '-0'::float8"),
        some("-0")
    );
    assert_eq!(one_text(&engine, "SELECT '-0'::float8"), some("-0"));
    assert_eq!(one_text(&engine, "SELECT -0.0::float8"), some("-0"));
    assert_eq!(one_text(&engine, "SELECT 0.0::float8 * -1.0"), some("-0"));
    assert_eq!(one_text(&engine, "SELECT 0.0::float8"), some("0"));
}

/// F2: PostgreSQL float ordering (NaN = NaN, NaN greatest)
/// in the vector/relation comparison kernels — `CASE`, `WHERE`,
/// `IN`, fused aggregate predicates, and long-vs-NaN constants.
/// Stored NaN is still the NULL sentinel (accepted parity), so the
/// NaN values here are *computed* (window avg of +Inf and -Inf).
#[test]
fn f4_pg_nan_comparisons_in_vector_paths() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE t (id INT, f DOUBLE PRECISION)");
    ok(
        &engine,
        "INSERT INTO t VALUES \
         (1, 'Infinity'::double precision), \
         (2, '-Infinity'::double precision), \
         (3, 1.0), (4, 2.0), (5, NULL)",
    );
    // Storage-slice vs NaN constant: every non-NULL float is < NaN,
    // none is > NaN or = NaN, and the NULL row stays NULL (excluded).
    assert_eq!(
        one_value(
            &engine,
            "SELECT count(*) FROM t WHERE f < 'NaN'::double precision"
        ),
        Value::Long(4)
    );
    assert_eq!(
        one_value(
            &engine,
            "SELECT count(*) FROM t WHERE f > 'NaN'::double precision"
        ),
        Value::Long(0)
    );
    assert_eq!(
        one_value(
            &engine,
            "SELECT count(*) FROM t WHERE f = 'NaN'::double precision"
        ),
        Value::Long(0)
    );
    assert_eq!(
        one_value(
            &engine,
            "SELECT count(*) FROM t WHERE f IN ('NaN'::double precision)"
        ),
        Value::Long(0)
    );
    // Integer column vs a NaN float constant (PG: NaN is greatest).
    assert_eq!(
        one_value(
            &engine,
            "SELECT count(*) FROM t WHERE id < 'NaN'::double precision"
        ),
        Value::Long(5)
    );
    assert_eq!(
        one_value(
            &engine,
            "SELECT count(*) FROM t WHERE id >= 'NaN'::double precision"
        ),
        Value::Long(0)
    );

    // Computed NaN column from a window aggregate over (+Inf, -Inf).
    ok(
        &engine,
        "CREATE TABLE w (id INT, ts TIMESTAMP, f8 DOUBLE PRECISION)",
    );
    ok(
        &engine,
        "INSERT INTO w VALUES \
         (1, '2024-01-01 00:00:00', 'Infinity'::double precision), \
         (2, '2024-01-02 00:00:00', '-Infinity'::double precision), \
         (3, '2024-01-03 00:00:00', 1.0), \
         (4, '2024-01-04 00:00:00', 2.0)",
    );
    let subq = "SELECT id, avg(f8) OVER (ORDER BY ts, id ROWS BETWEEN CURRENT ROW \
                AND UNBOUNDED FOLLOWING) AS a FROM w";
    // CASE over the relation chunk (cmp_f64_slice_const path).
    let rows = text_rows(
        &engine,
        &format!(
            "SELECT id, CASE WHEN a IS NULL THEN 'null' WHEN a > 0 THEN 'pos' \
             WHEN a = 0 THEN 'zero' ELSE 'other' END FROM ({subq}) q ORDER BY id"
        ),
    );
    assert_eq!(
        rows,
        vec![
            vec![some("1"), some("pos")],
            vec![some("2"), some("other")],
            vec![some("3"), some("pos")],
            vec![some("4"), some("pos")],
        ],
        "{rows:?}"
    );
    // WHERE over the subquery: NaN > 0 and NaN = NaN keep row 1;
    // NaN >= +Inf keeps it too (NaN is greatest), NaN < +Inf drops it.
    let keep = |cond: &str| -> Vec<Option<String>> {
        text_rows(
            &engine,
            &format!("SELECT id::text FROM ({subq}) q WHERE {cond} ORDER BY id"),
        )
        .into_iter()
        .map(|r| r[0].clone())
        .collect()
    };
    assert_eq!(keep("a > 0"), vec![some("1"), some("3"), some("4")]);
    assert_eq!(keep("a = 'NaN'::double precision"), vec![some("1")]);
    assert_eq!(
        keep("a <> 'NaN'::double precision"),
        vec![some("2"), some("3"), some("4")]
    );
    assert_eq!(keep("a >= 'Infinity'::double precision"), vec![some("1")]);
    assert!(keep("a < 'Infinity'::double precision").contains(&some("2")));
    assert!(!keep("a < 'Infinity'::double precision").contains(&some("1")));
    // IN with a NaN element matches the NaN row; IN without it does
    // not produce NULL for that row (CASE IS NULL stays false).
    assert_eq!(keep("a IN ('NaN'::double precision)"), vec![some("1")]);
    let rows = text_rows(
        &engine,
        &format!(
            "SELECT id, CASE WHEN a IN (1.5, 2.0) IS NULL THEN 'null' ELSE 'notnull' END \
             FROM ({subq}) q ORDER BY id"
        ),
    );
    assert_eq!(rows[0], vec![some("1"), some("notnull")], "{rows:?}");
    // Fused aggregate predicates (FusedPred + compiled ArithPred).
    assert_eq!(
        one_value(
            &engine,
            &format!("SELECT count(*) FROM ({subq}) q WHERE a > 0")
        ),
        Value::Long(3)
    );
    assert_eq!(
        one_value(
            &engine,
            &format!("SELECT count(*) FROM ({subq}) q WHERE a + 0.0 > 0")
        ),
        Value::Long(3)
    );
    assert_eq!(
        one_value(
            &engine,
            &format!("SELECT count(*) FROM ({subq}) q WHERE a * 1.0 = 'NaN'::double precision")
        ),
        Value::Long(1)
    );
}

/// F1: a computed NaN window result stays NaN (never NULL)
/// on the direct chunk path — any outer sort, frame mode, EXCLUDE,
/// or PARTITION BY. NULL frame results stay NULL.
#[test]
fn f4_window_computed_nan_survives_sorts_frames_partition() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE w (id INT, b INT, ts TIMESTAMP, f8 DOUBLE PRECISION)",
    );
    ok(
        &engine,
        "INSERT INTO w VALUES \
         (4, 1, '2024-01-04 00:00:00', 2.0), \
         (3, 1, '2024-01-03 00:00:00', 1.0), \
         (2, 1, '2024-01-02 00:00:00', '-Infinity'::double precision), \
         (1, 1, '2024-01-01 00:00:00', 'Infinity'::double precision)",
    );
    enum Cell {
        Nan,
        Null,
        Num(f64),
    }
    let check = |sql: &str, want: &[(i64, Cell)], label: &str| {
        let rows = value_rows(&engine, sql);
        assert_eq!(rows.len(), want.len(), "{label}: {rows:?}");
        for (row, (wid, wcell)) in rows.iter().zip(want.iter()) {
            assert_eq!(row[0], Value::Long(*wid), "{label}: {rows:?}");
            match wcell {
                Cell::Nan => assert!(
                    matches!(row[1], Value::Float(x) if x.is_nan()),
                    "{label} id={wid}: want NaN, got {:?}",
                    row[1]
                ),
                Cell::Null => assert_eq!(
                    row[1],
                    Value::Null,
                    "{label} id={wid}: want NULL, got {:?}",
                    row[1]
                ),
                Cell::Num(v) => assert_eq!(
                    row[1],
                    Value::Float(*v),
                    "{label} id={wid}: want {v}, got {:?}",
                    row[1]
                ),
            }
        }
    };
    let part = "PARTITION BY b";
    // CURRENT ROW .. UNBOUNDED FOLLOWING, DESC outer (direct path).
    check(
        &format!(
            "SELECT id, avg(f8) OVER ({part} ORDER BY ts, id ROWS BETWEEN CURRENT ROW \
             AND UNBOUNDED FOLLOWING) FROM w ORDER BY id DESC"
        ),
        &[
            (4, Cell::Num(2.0)),
            (3, Cell::Num(1.5)),
            (2, Cell::Num(f64::NEG_INFINITY)),
            (1, Cell::Nan),
        ],
        "current..unbounded-following desc",
    );
    // UNBOUNDED PRECEDING .. CURRENT ROW: NaN from row 2 on.
    check(
        "SELECT id, avg(f8) OVER (ORDER BY ts, id ROWS BETWEEN UNBOUNDED PRECEDING \
         AND CURRENT ROW) FROM w ORDER BY id DESC",
        &[
            (4, Cell::Nan),
            (3, Cell::Nan),
            (2, Cell::Nan),
            (1, Cell::Num(f64::INFINITY)),
        ],
        "unbounded-preceding..current desc",
    );
    // ORDER BY the computed NaN column itself: NaN sorts last ASC.
    let rows = value_rows(
        &engine,
        "SELECT id, avg(f8) OVER (ORDER BY ts, id ROWS BETWEEN CURRENT ROW \
         AND UNBOUNDED FOLLOWING) AS a FROM w ORDER BY a, id",
    );
    assert_eq!(rows[0][0], Value::Long(2), "{rows:?}");
    assert_eq!(rows[3][0], Value::Long(1), "{rows:?}");
    assert!(
        matches!(rows[3][1], Value::Float(x) if x.is_nan()),
        "ORDER BY a NaN row must be NaN not NULL: {:?}",
        rows[3]
    );
    // Moving frame 1 PRECEDING .. 1 FOLLOWING.
    check(
        "SELECT id, avg(f8) OVER (ORDER BY ts, id ROWS BETWEEN 1 PRECEDING \
         AND 1 FOLLOWING) FROM w ORDER BY id DESC",
        &[
            (4, Cell::Num(1.5)),
            (3, Cell::Num(f64::NEG_INFINITY)),
            (2, Cell::Nan),
            (1, Cell::Nan),
        ],
        "1 preceding..1 following desc",
    );
    // EXCLUDE CURRENT ROW: row 4's frame is empty (NULL, not NaN);
    // row 3 frame becomes just row 4 (2.0).
    check(
        "SELECT id, avg(f8) OVER (ORDER BY ts, id ROWS BETWEEN CURRENT ROW \
         AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) FROM w ORDER BY id DESC",
        &[
            (4, Cell::Null),
            (3, Cell::Num(2.0)),
            (2, Cell::Num(1.5)),
            (1, Cell::Num(f64::NEG_INFINITY)),
        ],
        "exclude current row desc",
    );
    // Multi-key ORDER BY inside the window still yields NaN.
    check(
        "SELECT id, sum(f8) OVER (ORDER BY b, ts, id ROWS BETWEEN CURRENT ROW \
         AND UNBOUNDED FOLLOWING) FROM w ORDER BY id",
        &[
            (1, Cell::Nan),
            (2, Cell::Num(f64::NEG_INFINITY)),
            (3, Cell::Num(3.0)),
            (4, Cell::Num(2.0)),
        ],
        "multi-key order by",
    );
}

/// A computed NaN fed *into* a window function stays NaN in moving
/// (financial) windows too: `mavg`/`msum`/`mdev`/`ema`/`deltas`/
/// `ratios` over a NaN-producing expression return NaN, never NULL
/// or a silently finite count. A NaN *stored* in a table column
/// keeps the documented stored-value choice (it reads as NULL).
#[test]
fn computed_nan_input_stays_nan_in_moving_windows() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE w (id INT, b INT, f8 DOUBLE PRECISION, f4 REAL)",
    );
    ok(
        &engine,
        "INSERT INTO w VALUES \
         (1, 1, 'Infinity'::double precision, 'Infinity'::real), \
         (2, 1, '-Infinity'::double precision, '-Infinity'::real), \
         (3, 1, 1.0, 1.0), \
         (4, 2, 2.0, 2.0), \
         (5, 2, 4.0, 4.0)",
    );
    let is_nan = |v: &Value| matches!(v, Value::Float(x) if x.is_nan());
    let rows_of = |sql: &str| -> Vec<Value> {
        value_rows(&engine, sql)
            .into_iter()
            .map(|r| r[1].clone())
            .collect()
    };
    // Moving average/sum over computed NaN (`f8 * 0` is NaN for the
    // first two rows, 0 after): frames containing a NaN are NaN,
    // never NULL; finite frames recover once NaN leaves the frame.
    for sql in [
        "SELECT id, mavg(f8 * 0, 2) OVER (ORDER BY id) FROM w ORDER BY id",
        "SELECT id, msum(f8 * 0, 2) OVER (ORDER BY id) FROM w ORDER BY id",
    ] {
        let got = rows_of(sql);
        assert_eq!(got.len(), 5, "{sql}: {got:?}");
        assert!(
            got[..3].iter().all(is_nan),
            "{sql}: want NaN frames, got {got:?}"
        );
        assert_eq!(got[3], Value::Float(0.0), "{sql}: {got:?}");
        assert_eq!(got[4], Value::Float(0.0), "{sql}: {got:?}");
    }
    // EMA seeded with a computed NaN stays NaN forever.
    let got = rows_of("SELECT id, ema(f8 * 0, 2) OVER (ORDER BY id) FROM w ORDER BY id");
    assert!(got.iter().all(is_nan), "ema: want all NaN, got {got:?}");
    // Moving sample stddev: single-value frame is NULL (below 2
    // values), frames containing a computed NaN are NaN.
    let got = rows_of("SELECT id, mdev(f8 * 0, 2) OVER (ORDER BY id) FROM w ORDER BY id");
    assert_eq!(got[0], Value::Null, "mdev first row: {got:?}");
    assert!(
        is_nan(&got[1]) && is_nan(&got[2]),
        "mdev NaN frame: {got:?}"
    );
    assert_eq!(got[3], Value::Float(0.0), "mdev finite frame: {got:?}");
    assert_eq!(got[4], Value::Float(0.0), "mdev finite frame: {got:?}");
    // Plain-column moving stddev still computes finite values once
    // the infinities leave the frame.
    let got = rows_of("SELECT id, mdev(f8, 2) OVER (ORDER BY id) FROM w ORDER BY id");
    assert_eq!(got[0], Value::Null, "mdev plain: {got:?}");
    assert!(is_nan(&got[1]) && is_nan(&got[2]), "mdev plain: {got:?}");
    assert_eq!(got[3], Value::Float(0.5_f64.sqrt()), "mdev plain: {got:?}");
    assert_eq!(got[4], Value::Float(2.0_f64.sqrt()), "mdev plain: {got:?}");
    // Deltas of a computed-NaN series (`NaN, NaN, 0, 0, 0`) are NaN
    // while a NaN is involved and 0 once both neighbours are finite.
    // Ratios are NaN while a NaN is involved; 0/0 keeps the ratios
    // extension's NULL-on-zero-divisor behaviour.
    let got = rows_of("SELECT id, deltas(f8 * 0) OVER (ORDER BY id) FROM w ORDER BY id");
    assert_eq!(got[0], Value::Null, "deltas: {got:?}");
    assert!(is_nan(&got[1]) && is_nan(&got[2]), "deltas: {got:?}");
    assert_eq!(got[3], Value::Float(0.0), "deltas: {got:?}");
    assert_eq!(got[4], Value::Float(0.0), "deltas: {got:?}");
    let got = rows_of("SELECT id, ratios(f8 * 0) OVER (ORDER BY id) FROM w ORDER BY id");
    assert_eq!(got[0], Value::Null, "ratios: {got:?}");
    assert!(is_nan(&got[1]) && is_nan(&got[2]), "ratios: {got:?}");
    assert_eq!(got[3], Value::Null, "ratios: {got:?}");
    assert_eq!(got[4], Value::Null, "ratios: {got:?}");
    // Standard windows over `x / x` (NaN for the infinite rows):
    // sliding frames recover finite values once NaN leaves the frame.
    let got = rows_of(
        "SELECT id, avg(f8 / f8) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING \
         AND CURRENT ROW) FROM w ORDER BY id",
    );
    assert!(
        is_nan(&got[0]) && is_nan(&got[1]) && is_nan(&got[2]),
        "{got:?}"
    );
    assert_eq!(got[3], Value::Float(1.0), "{got:?}");
    let got = rows_of("SELECT id, lag(f8 / f8) OVER (ORDER BY id) FROM w ORDER BY id");
    assert_eq!(got[0], Value::Null, "{got:?}");
    assert!(is_nan(&got[1]) && is_nan(&got[2]), "{got:?}");
    assert_eq!(got[3], Value::Float(1.0), "{got:?}");
    // REAL (FLOAT4) windows over a computed NaN stay NaN too.
    let got = rows_of(
        "SELECT id, avg(f4 * 0) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING \
         AND CURRENT ROW) FROM w ORDER BY id",
    );
    assert!(
        got[..3].iter().all(is_nan) && got[3] == Value::Float(0.0) && got[4] == Value::Float(0.0),
        "real avg: {got:?}"
    );
    let got = rows_of("SELECT id, lag(f4 / f4) OVER (ORDER BY id) FROM w ORDER BY id");
    assert!(is_nan(&got[1]) && is_nan(&got[2]), "real lag: {got:?}");
    // Stored NaN keeps the documented stored-value choice: it reads
    // as NULL, window aggregates skip it like any NULL.
    ok(&engine, "CREATE TABLE s (id INT, v DOUBLE PRECISION)");
    ok(
        &engine,
        "INSERT INTO s VALUES (1, 'NaN'::double precision), (2, 1.0)",
    );
    assert_eq!(
        value_rows(&engine, "SELECT v IS NULL FROM s WHERE id = 1")[0][0],
        Value::Bool(true)
    );
    let got = rows_of("SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM s ORDER BY id");
    assert_eq!(got[0], Value::Null, "stored NaN sum: {got:?}");
    assert_eq!(got[1], Value::Float(1.0), "stored NaN sum: {got:?}");
    let got = rows_of("SELECT id, lag(v) OVER (ORDER BY id) FROM s ORDER BY id");
    assert_eq!(
        got,
        vec![Value::Null, Value::Null],
        "stored NaN lag: {got:?}"
    );
}

/// SPEED lane: large sliding-window segments run the
/// plain-f64 lane, but a cancellation-risk row (1, 1e300, -1e300, 3)
/// must still produce the exact compensated total (4.0), and benign
/// large trailing frames stay exact.
#[test]
fn f4_window_plain_lane_large_segment_exactness() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE big (id INT, v DOUBLE PRECISION)");
    ok(
        &engine,
        "INSERT INTO big VALUES (1, 1.0), (2, 1e300), (3, -1e300), (4, 3.0)",
    );
    ok(
        &engine,
        "INSERT INTO big SELECT g, g::double precision * 1.5 \
         FROM generate_series(5, 10000) g",
    );
    let rows = value_rows(
        &engine,
        "SELECT id, sum(v) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) FROM big ORDER BY id",
    );
    assert_eq!(
        rows[3],
        vec![Value::Long(4), Value::Float(4.0)],
        "{:?}",
        rows[3]
    );
    let mut tail = 4.0f64;
    for g in 5..=10000i64 {
        tail += g as f64 * 1.5;
    }
    assert_eq!(
        rows[9999],
        vec![Value::Long(10000), Value::Float(tail)],
        "{:?}",
        rows[9999]
    );
    // Benign trailing frame on the plain lane (no risk fallback):
    // last 11 values are (9990..=10000)*1.5, all exactly representable.
    let mut frame = 0.0f64;
    for g in 9990..=10000i64 {
        frame += g as f64 * 1.5;
    }
    let rows = value_rows(
        &engine,
        "SELECT id, avg(v) OVER (ORDER BY id ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) \
         FROM big ORDER BY id DESC LIMIT 1",
    );
    assert_eq!(
        rows[0],
        vec![Value::Long(10000), Value::Float(frame / 11.0)],
        "{rows:?}"
    );
}

/// F-5-1: float division by zero (22012) is raised only when
/// the division actually executes for a row that reaches the result.
/// Expected values are hardcoded from PostgreSQL 18.7 (C locale)
/// (`scripts/divzero6.py`, 59 shapes; the same list is run against PG
/// and both binaries there). One documented deviation: row 3's stored
/// `'NaN'::float8` reads back as NULL (the accepted storage-sentinel
/// parity), so `a/b` for `id = 3` is NULL where PG computes NaN.
#[test]
fn float_division_by_zero_only_on_executed_rows() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE p(id int, a float8, b float8)");
    ok(
        &engine,
        "INSERT INTO p VALUES (1,10.0,2.0),(2,9.0,0.0),(3,'NaN'::float8,0.0),
         (4,NULL,0.0),(5,'Infinity'::float8,3.0),(6,-8.0,0.0),(7,4.0,-2.0)",
    );
    ok(&engine, "CREATE TABLE q(id int, x float8)");
    ok(&engine, "INSERT INTO q VALUES (1,2.0),(2,0.0),(5,1.0)");
    ok(&engine, "CREATE TABLE nn(id int, a numeric, b numeric)");
    ok(&engine, "INSERT INTO nn VALUES (1,10,2),(2,9,0),(3,NULL,0)");
    ok(&engine, "CREATE TABLE sb(ts timestamp, a float8, b float8)");
    ok(
        &engine,
        "INSERT INTO sb VALUES ('2026-01-01 00:00',10.0,2.0),
         ('2026-01-01 01:00',9.0,0.0),('2026-01-01 02:00',8.0,2.0)",
    );
    ok(&engine, "CREATE TABLE dst(id int, v float8)");
    let err = |sql: &str| {
        assert!(
            matches!(engine.execute(sql), Err(Error::DivisionByZero)),
            "{sql} must error DivisionByZero, got {:?}",
            engine.execute(sql)
        );
    };
    // Direct executions error, exactly as PG (scalar spellings).
    for sql in [
        "SELECT 1.0::float8 / 0.0::float8",
        "SELECT 0.0::float8 / 0.0::float8",
        "SELECT 'Infinity'::float8 / 0.0::float8",
        "SELECT 1.0::float8 / -0.0::float8",
        "SELECT 1.0 / 0.0",
        "SELECT 1 / 0",
        "SELECT a/b FROM p WHERE id = 6",
        "SELECT id, a/b FROM p ORDER BY id",
        "SELECT count(*) FROM p WHERE a/b > 1",
        "SELECT sum(a/b) FROM p",
        "SELECT a/b AS k, count(*) FROM p GROUP BY k",
        "SELECT id FROM p ORDER BY a/b",
        "SELECT coalesce(a/b, -99.0::float8) FROM p ORDER BY id",
        "SELECT sum(a/b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM p",
        "SELECT k FROM (SELECT a/b AS k FROM p) q",
        "SELECT count(*) FROM p JOIN q ON p.id = q.id AND p.a/p.b > 1",
        "SELECT id, a/b FROM nn ORDER BY id",
        "SELECT ts, sum(a/b) FROM sb SAMPLE BY 1h ORDER BY ts",
    ] {
        err(sql);
    }
    // PG exceptions that stay values.
    assert!(matches!(
        one_value(&engine, "SELECT 'NaN'::float8 / 0.0::float8"),
        Value::Float(x) if x.is_nan()
    ));
    assert_eq!(
        one_value(&engine, "SELECT NULL::float8 / 0.0::float8"),
        Value::Null
    );
    assert_eq!(
        one_text(&engine, "SELECT 'NaN'::numeric / 0::numeric"),
        some("NaN")
    );
    // Filtered-out divisions never execute.
    assert_eq!(
        text_rows(&engine, "SELECT a/b FROM p WHERE id = 1"),
        vec![vec![some("5")]]
    );
    assert_eq!(
        text_rows(&engine, "SELECT id, a/b FROM p WHERE b <> 0 ORDER BY id"),
        vec![
            vec![some("1"), some("5")],
            vec![some("5"), some("Infinity")],
            vec![some("7"), some("-2")],
        ]
    );
    assert_eq!(
        text_rows(&engine, "SELECT a/b FROM p WHERE id = 4"),
        vec![vec![None]]
    );
    // Stored NaN reads as NULL (accepted parity deviation, see above).
    assert_eq!(
        text_rows(&engine, "SELECT a/b FROM p WHERE id = 3"),
        vec![vec![None]]
    );
    assert_eq!(
        one_text(&engine, "SELECT count(*) FROM p WHERE b <> 0 AND a/b > 1"),
        some("2")
    );
    // CASE / NULLIF / COALESCE guards.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, CASE WHEN b <> 0 THEN a/b ELSE -1.0::float8 END FROM p ORDER BY id"
        ),
        vec![
            vec![some("1"), some("5")],
            vec![some("2"), some("-1")],
            vec![some("3"), some("-1")],
            vec![some("4"), some("-1")],
            vec![some("5"), some("Infinity")],
            vec![some("6"), some("-1")],
            vec![some("7"), some("-2")],
        ]
    );
    assert_eq!(
        one_text(
            &engine,
            "SELECT CASE WHEN id = 1 THEN a/b ELSE 0.0::float8 END FROM p WHERE id = 2"
        ),
        some("0")
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, a/NULLIF(b, 0.0::float8) FROM p WHERE id IN (1, 2) ORDER BY id"
        ),
        vec![vec![some("1"), some("5")], vec![some("2"), None]]
    );
    assert_eq!(
        one_text(&engine, "SELECT coalesce(a, a/b) FROM p WHERE id = 2"),
        some("9")
    );
    assert_eq!(
        one_text(&engine, "SELECT coalesce(a, a/b) FROM p WHERE id = 4"),
        None
    );
    // Aggregates, FILTER, GROUP BY / HAVING, ORDER BY, DISTINCT, window.
    assert_eq!(
        one_text(&engine, "SELECT sum(a/b) FROM p WHERE b <> 0"),
        some("Infinity")
    );
    assert_eq!(
        one_text(&engine, "SELECT sum(a/b) FILTER (WHERE id = 1) FROM p"),
        some("5")
    );
    assert_eq!(
        one_text(&engine, "SELECT count(a/b) FROM p WHERE id = 1"),
        some("1")
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT a/b AS k, count(*) FROM p WHERE b <> 0 GROUP BY k ORDER BY k"
        ),
        vec![
            vec![some("-2"), some("1")],
            vec![some("5"), some("1")],
            vec![some("Infinity"), some("1")],
        ]
    );
    assert_eq!(
        one_text(
            &engine,
            "SELECT count(*) FROM (SELECT 1 AS x FROM p WHERE b <> 0 GROUP BY b HAVING sum(a/b) > 0) g"
        ),
        some("2")
    );
    assert_eq!(
        one_text(
            &engine,
            "SELECT id FROM p WHERE b <> 0 ORDER BY a/b DESC LIMIT 1"
        ),
        some("5")
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT DISTINCT a/b AS k FROM p WHERE b <> 0 ORDER BY k"
        ),
        vec![vec![some("-2")], vec![some("5")], vec![some("Infinity")]]
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, sum(a/b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
             FROM p WHERE b <> 0 ORDER BY id"
        ),
        vec![
            vec![some("1"), some("5")],
            vec![some("5"), some("Infinity")],
            vec![some("7"), some("Infinity")],
        ]
    );
    let sb_rows = value_rows(
        &engine,
        "SELECT ts, sum(a/b) FROM sb WHERE b <> 0 SAMPLE BY 1h ORDER BY ts",
    );
    assert_eq!(sb_rows.len(), 2, "{sb_rows:?}");
    assert_eq!(sb_rows[0][1], Value::Float(5.0), "{sb_rows:?}");
    assert_eq!(sb_rows[1][1], Value::Float(4.0), "{sb_rows:?}");
    // Subquery, CTE, JOIN ON (errors unless the ON clause is guarded
    // by the same filter that removed the zero divisors).
    assert_eq!(
        text_rows(
            &engine,
            "SELECT k FROM (SELECT a/b AS k FROM p WHERE id = 1) q"
        ),
        vec![vec![some("5")]]
    );
    assert_eq!(
        text_rows(
            &engine,
            "WITH t AS (SELECT a/b AS k FROM p WHERE b <> 0) SELECT count(*), sum(k) FROM t"
        ),
        vec![vec![some("3"), some("Infinity")]]
    );
    assert_eq!(
        one_text(
            &engine,
            "SELECT count(*) FROM (SELECT * FROM p WHERE b <> 0) p \
             JOIN q ON p.id = q.id AND p.a/p.b > 1"
        ),
        some("2")
    );
    // Exact numeric division defers identically.
    assert_eq!(
        one_text(&engine, "SELECT a/b FROM nn WHERE id = 1"),
        some("5.0000000000000000")
    );
    assert_eq!(
        text_rows(&engine, "SELECT id, a/b FROM nn WHERE b <> 0 ORDER BY id"),
        vec![vec![some("1"), some("5.0000000000000000")]]
    );
    // INSERT..SELECT: filtered inserts land, unfiltered errors atomically.
    ok(
        &engine,
        "INSERT INTO dst SELECT id, a/b FROM p WHERE id = 1",
    );
    assert_eq!(
        text_rows(&engine, "SELECT id, v FROM dst ORDER BY id"),
        vec![vec![some("1"), some("5")]]
    );
    err("INSERT INTO dst SELECT id, a/b FROM p");
    assert_eq!(
        text_rows(&engine, "SELECT count(*) FROM dst"),
        vec![vec![some("1")]]
    );
}

/// signed zero: a bare numeric `-0.0` literal stores as
/// unsigned `+0.0` in a float column (PostgreSQL's numeric-to-float8
/// cast), while a string-cast `'-0'::float8` keeps its sign; grouping
/// folds the two zeros into one group whose output is the first-seen
/// value. Expected values hardcoded from PostgreSQL 18.7.
#[test]
fn signed_zero_literal_and_grouping() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE z(id int, x float8)");
    ok(&engine, "INSERT INTO z VALUES (1,-0.0),(2,0.0),(3,1.0)");
    ok(&engine, "CREATE TABLE z2(id int, x float8)");
    ok(
        &engine,
        "INSERT INTO z2 VALUES (1,'-0'::float8),(2,'0'::float8),(3,1.0)",
    );
    assert_eq!(
        text_rows(&engine, "SELECT id, x::text FROM z ORDER BY id"),
        vec![
            vec![some("1"), some("0")],
            vec![some("2"), some("0")],
            vec![some("3"), some("1")],
        ]
    );
    assert_eq!(
        text_rows(&engine, "SELECT id, x::text FROM z2 ORDER BY id"),
        vec![
            vec![some("1"), some("-0")],
            vec![some("2"), some("0")],
            vec![some("3"), some("1")],
        ]
    );
    // One zero group; output is the first-seen value in each table.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT x::text, count(*) FROM z GROUP BY x ORDER BY x"
        ),
        vec![vec![some("0"), some("2")], vec![some("1"), some("1")]]
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT x::text, count(*) FROM z2 GROUP BY x ORDER BY x"
        ),
        vec![vec![some("-0"), some("2")], vec![some("1"), some("1")]]
    );
    assert_eq!(
        text_rows(&engine, "SELECT x::text FROM z2 GROUP BY x ORDER BY x"),
        vec![vec![some("-0")], vec![some("1")]]
    );
    // Computed -0.0 (float8 arithmetic) groups with +0.0, first-seen out.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT x::text, count(*) FROM (VALUES (-1.0::float8 * 0.0::float8), (0.0::float8)) v(x) GROUP BY x"
        ),
        vec![vec![some("-0"), some("2")]]
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT x::text FROM (VALUES (0.0::float8), (-1.0::float8 * 0.0::float8)) v(x) GROUP BY x"
        ),
        vec![vec![some("0")]]
    );
    // UNION dedups the zeros the same way, first branch first-seen.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT x::text FROM (SELECT x FROM z UNION SELECT x FROM z2) u ORDER BY 1"
        ),
        vec![vec![some("0")], vec![some("1")]]
    );
    // Window peers: -0.0 and 0.0 share a rank (stored -0 in z2).
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id, rank() OVER (ORDER BY x) FROM z2 ORDER BY id"
        ),
        vec![
            vec![some("1"), some("1")],
            vec![some("2"), some("1")],
            vec![some("3"), some("3")],
        ]
    );
    // Hash-join keys fold the zeros together.
    assert_eq!(
        one_text(&engine, "SELECT count(*) FROM z a JOIN z2 b ON a.x = b.x"),
        some("5")
    );
}

/// fuzzres-35 round 3: sin/cos/tan of ±Inf keep main's behaviour
/// (NaN, no error). PostgreSQL 18.7 raises 22003 there, but making
/// that exact for rows excluded by WHERE, correlated EXISTS and
/// LIMIT needs executed-rows evaluation on every path plus a
/// vectorised (not per-row) fallback; the per-row deferral measured
/// +72% on the fallback path and still missed three paths (review2,
/// `jobs/sql/review2-fuzzres-35.md`). Per the leader's round-3
/// decision the trig change is removed and this remaining
/// difference is documented here instead. asin/acos outside
/// [-1, 1] keep main's type error.
#[test]
fn r35_trig_infinity_keeps_main_behaviour() {
    let engine = Engine::in_memory();
    for sql in [
        "SELECT sin('Infinity'::float8)",
        "SELECT sin('-Infinity'::float8)",
        "SELECT cos('Infinity'::float8)",
        "SELECT cos('-Infinity'::float8)",
        "SELECT tan('Infinity'::float8)",
        "SELECT tan(-'Infinity'::float8)",
        "SELECT sin('NaN'::float8)",
        "SELECT cos('NaN'::float8)",
        "SELECT tan('NaN'::float8)",
    ] {
        assert!(
            matches!(one_value(&engine, sql), Value::Float(x) if x.is_nan()),
            "{sql} must be NaN (main behaviour)"
        );
    }
    for sql in [
        "SELECT asin(2.0::float8)",
        "SELECT asin('Infinity'::float8)",
        "SELECT acos(2.0::float8)",
        "SELECT acos('-Infinity'::float8)",
        "SELECT asin('NaN'::float8)",
        "SELECT acos('NaN'::float8)",
    ] {
        assert!(
            matches!(
                engine.execute(sql),
                Err(Error::TypeError(ref m)) if m.contains("input is out of range")
            ),
            "{sql} must keep main's TypeError, got {:?}",
            engine.execute(sql)
        );
    }
    assert_eq!(
        one_value(&engine, "SELECT sin(0.0::float8)"),
        Value::Float(0.0)
    );
    assert!(matches!(
        one_value(&engine, "SELECT atan('Infinity'::float8)"),
        Value::Float(x) if (x - std::f64::consts::FRAC_PI_2).abs() < 1e-15
    ));
    assert!(matches!(
        one_value(&engine, "SELECT asin(0.5::float8)"),
        Value::Float(x) if (x - 0.5f64.asin()).abs() < 1e-15
    ));
    // The reviewer's excluded-row shapes return rows on main and
    // must keep doing so (no error can fire for excluded rows when
    // the functions do not error at all).
    ok(&engine, "CREATE TABLE t_trig (id INT, f DOUBLE PRECISION)");
    ok(
        &engine,
        "INSERT INTO t_trig VALUES (1, 0.0), (2, 1.0), \
         (3, 'Infinity'::double precision), (4, '-Infinity'::double precision)",
    );
    assert_eq!(
        one_value(&engine, "SELECT sin(f) FROM t_trig WHERE id = 1"),
        Value::Float(0.0)
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT id FROM t_trig WHERE sin(f) > -1 AND id = 1"
        ),
        vec![vec![some("1")]]
    );
    assert_eq!(
        text_rows(&engine, "SELECT sin(f) FROM t_trig WHERE false"),
        Vec::<Vec<Option<String>>>::new()
    );
    assert_eq!(
        one_value(&engine, "SELECT sin(f) FROM t_trig LIMIT 1"),
        Value::Float(0.0)
    );
    assert_eq!(
        text_rows(&engine, "SELECT sin(f) FROM t_trig LIMIT 2"),
        vec![vec![some("0")], vec![some("0.8414709848078965")]]
    );
    // An infinite row that does execute yields NaN, as on main.
    assert!(matches!(
        one_value(&engine, "SELECT sin(f) FROM t_trig WHERE id = 3"),
        Value::Float(x) if x.is_nan()
    ));
}

/// fuzzres-35 residuals (PostgreSQL 18.7): jsonb `?` on a scalar
/// string document tests equality with the string; a non-text right
/// operand is 42883, not a coercion to text.
#[test]
fn r35_jsonb_exists_scalar_and_rhs_type() {
    let engine = Engine::in_memory();
    for (sql, expected) in [
        ("SELECT '\"a\"'::jsonb ? 'a'", "t"),
        ("SELECT '\"a\"'::jsonb ? 'b'", "f"),
        ("SELECT '1'::jsonb ? '1'", "f"),
        ("SELECT 'true'::jsonb ? 'true'", "f"),
        ("SELECT 'null'::jsonb ? 'null'", "f"),
        ("SELECT '{\"a\":1}'::jsonb ? 'a'", "t"),
        ("SELECT '[\"x\"]'::jsonb ? 'x'", "t"),
    ] {
        assert_eq!(one_text(&engine, sql), some(expected), "SQL: {sql}");
    }
    for sql in [
        "SELECT '{\"a\":1}'::jsonb ? 1",
        "SELECT '{\"a\":1}'::jsonb ? 1::bigint",
        "SELECT '{\"a\":1}'::jsonb ? true",
        "SELECT '{\"a\":1}'::jsonb ?| 1",
    ] {
        assert!(
            matches!(engine.execute(sql), Err(Error::UndefinedFunction(_))),
            "{sql} must error UndefinedFunction(42883), got {:?}",
            engine.execute(sql)
        );
    }
    // Column path: scalar-string jsonb column, and an integer column
    // as the right operand.
    ok(&engine, "CREATE TABLE jj (id INT, n INT, j JSONB)");
    ok(
        &engine,
        "INSERT INTO jj VALUES (1, 7, '\"a\"'), (2, 8, '{\"a\":1}')",
    );
    assert_eq!(
        text_rows(&engine, "SELECT id, j ? 'a' FROM jj ORDER BY id"),
        vec![vec![some("1"), some("t")], vec![some("2"), some("t")]]
    );
    assert!(
        matches!(
            engine.execute("SELECT j ? n FROM jj WHERE id = 2"),
            Err(Error::UndefinedFunction(_))
        ),
        "integer rhs column must error, got {:?}",
        engine.execute("SELECT j ? n FROM jj WHERE id = 2")
    );
    // The refusal is at analysis time, as in PostgreSQL: it fires
    // even when no row would execute the operator.
    assert!(matches!(
        engine.execute("SELECT j ? 1 FROM jj WHERE false"),
        Err(Error::UndefinedFunction(_))
    ));
    // NULL right operand stays NULL (untyped and text-typed nulls).
    assert_eq!(
        one_value(&engine, "SELECT '{\"a\":1}'::jsonb ? NULL::text"),
        Value::Null
    );
    assert_eq!(
        one_value(&engine, "SELECT '{\"a\":1}'::jsonb ?| NULL::text[]"),
        Value::Null
    );
}

/// fuzzres-35 residuals (PostgreSQL 18.7): div/mod have no
/// float8/real overloads (42883); integer and numeric forms work.
#[test]
fn r35_div_mod_float_overloads_error() {
    let engine = Engine::in_memory();
    for sql in [
        "SELECT div(5.0::float8, 2.0::float8)",
        "SELECT div(5, 2.0::float8)",
        "SELECT div(5.0::float8, 2)",
        "SELECT div(5::real, 2::real)",
        "SELECT mod(5.0::float8, 2.0::float8)",
        "SELECT mod(5::real, 2::real)",
    ] {
        assert!(
            matches!(engine.execute(sql), Err(Error::UndefinedFunction(_))),
            "{sql} must error UndefinedFunction(42883), got {:?}",
            engine.execute(sql)
        );
    }
    // The refusal is at analysis time, as in PostgreSQL: it fires
    // even when no row would execute the function.
    assert!(matches!(
        engine.execute("SELECT div(5.0::float8, 2.0::float8) WHERE false"),
        Err(Error::UndefinedFunction(_))
    ));
    assert!(matches!(
        engine.execute("SELECT div(f, 2) FROM (VALUES (1.0::float8)) v(f) WHERE false"),
        Err(Error::UndefinedFunction(_))
    ));
    // Valid neighbours: integer and numeric (untyped decimal
    // literals are numeric in PostgreSQL).
    assert_eq!(one_value(&engine, "SELECT div(5, 2)"), Value::Long(2));
    assert_eq!(one_value(&engine, "SELECT div(-7, 3)"), Value::Long(-2));
    assert_eq!(one_text(&engine, "SELECT div(7.5, 2.0)::text"), some("3"));
    assert_eq!(one_text(&engine, "SELECT mod(7.5, 2.0)::text"), some("1.5"));
    assert_eq!(
        one_text(&engine, "SELECT div(5::numeric, 2::numeric)::text"),
        some("2")
    );
    assert_eq!(
        one_text(&engine, "SELECT mod(5::numeric, 2::numeric)::text"),
        some("1")
    );
    assert_eq!(one_value(&engine, "SELECT div(NULL, 2)"), Value::Null);
}
