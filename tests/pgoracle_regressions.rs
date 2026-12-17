//! Regression tests for the PostgreSQL-oracle differential campaign
//! (`docs/review-pgoracle.md`): typing of integer literals and
//! aggregates, SQLSTATE-classified cast errors (message level; the
//! wire codes are asserted in `src/pg/mod.rs`), DISTINCT aggregates,
//! ANY/ALL, numeric `to_char`, EXTRACT-as-numeric, timestamp text
//! trimming, `-0.0` rendering and `date + interval` typing. Every
//! expectation below was verified against a PostgreSQL 18 oracle.

use esuyo_tsdb::{Engine, QueryResult, SqlType, Value};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn err_text(engine: &Engine, sql: &str) -> String {
    match engine.execute(sql) {
        Ok(other) => panic!("expected error for {sql:?}, got {other:?}"),
        Err(e) => e.to_string(),
    }
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn col_type(engine: &Engine, sql: &str) -> SqlType {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs
            .column_types
            .first()
            .copied()
            .unwrap_or_else(|| panic!("no columns for {sql:?}")),
        other => panic!("{other:?}"),
    }
}

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

fn one(engine: &Engine, sql: &str) -> Vec<Option<String>> {
    text_rows(engine, sql).into_iter().next().expect("one row")
}

#[test]
fn integer_literals_type_as_int4_and_overflow_like_pg() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, i INT, b BIGINT)");
    ok(&e, "INSERT INTO t VALUES ('2024-01-01', 41, 2147483647)");
    // int4 + int4 stays int4-typed and range-checked (22003).
    assert_eq!(col_type(&e, "SELECT i + 1 FROM t"), SqlType::Int);
    assert_eq!(col_type(&e, "SELECT 1 + 1"), SqlType::Int);
    assert_eq!(one(&e, "SELECT 1 + 1"), vec![some("2")]);
    // A literal past int4 is bigint, so the sum cannot overflow int4.
    assert_eq!(col_type(&e, "SELECT 2147483648"), SqlType::Long);
    // bigint column arithmetic stays bigint.
    assert_eq!(col_type(&e, "SELECT b + 1 FROM t"), SqlType::Long);
    assert_eq!(one(&e, "SELECT b + 1 FROM t"), vec![some("2147483648")]);
    // int4 arithmetic past the limit is a range error, not widening.
    ok(&e, "CREATE TABLE tmax (ts TIMESTAMP, i INT)");
    ok(&e, "INSERT INTO tmax VALUES ('2024-01-01', 2147483647)");
    let msg = err_text(&e, "SELECT i + 1 FROM tmax");
    assert!(msg.contains("out of range"), "int overflow: {msg}");
    let msg = err_text(&e, "SELECT 2147483647 + 1");
    assert!(msg.contains("out of range"), "literal overflow: {msg}");
}

#[test]
fn aggregate_result_types_match_pg() {
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, i INT, b BIGINT, x DOUBLE)",
    );
    ok(&e, "INSERT INTO t VALUES ('2024-01-01', 1, 1, 1.5)");
    assert_eq!(col_type(&e, "SELECT sum(i) FROM t"), SqlType::Long);
    assert!(matches!(
        col_type(&e, "SELECT sum(b) FROM t"),
        SqlType::Numeric(_)
    ));
    assert!(matches!(
        col_type(&e, "SELECT avg(i) FROM t"),
        SqlType::Numeric(_)
    ));
    assert!(matches!(
        col_type(&e, "SELECT avg(b) FROM t"),
        SqlType::Numeric(_)
    ));
    assert_eq!(col_type(&e, "SELECT count(*) FROM t"), SqlType::Long);
}

#[test]
fn cast_error_messages_classify_like_pg() {
    let e = Engine::in_memory();
    // 22P02 family: malformed input syntax, named by target type.
    for (sql, needle) in [
        ("SELECT 'abc'::int", "invalid input syntax for type integer"),
        (
            "SELECT 'abc'::bigint",
            "invalid input syntax for type bigint",
        ),
        (
            "SELECT 'abc'::numeric",
            "invalid input syntax for type numeric",
        ),
        (
            "SELECT 'abc'::boolean",
            "invalid input syntax for type boolean",
        ),
        (
            "SELECT 'abc'::double precision",
            "invalid input syntax for type double precision",
        ),
        ("SELECT 'abc'::date", "invalid input syntax for type date"),
        (
            "SELECT 'abc'::timestamp",
            "invalid input syntax for type timestamp",
        ),
        ("SELECT 'abc'::time", "invalid input syntax for type time"),
    ] {
        let msg = err_text(&e, sql);
        assert!(msg.contains(needle), "{sql}: {msg}");
    }
    // 22003: syntactically valid integers out of range.
    for (sql, needle) in [
        ("SELECT '3000000000'::int", "out of range for type integer"),
        (
            "SELECT '99999999999999999999'::bigint",
            "out of range for type bigint",
        ),
    ] {
        let msg = err_text(&e, sql);
        assert!(msg.contains(needle), "{sql}: {msg}");
    }
    // 22008: well-formed datetime text with impossible fields.
    for sql in [
        "SELECT '2024-13-01'::date",
        "SELECT '2024-02-30'::timestamp",
        "SELECT '25:00:00'::time",
    ] {
        let msg = err_text(&e, sql);
        assert!(
            msg.contains("date/time field value out of range"),
            "{sql}: {msg}"
        );
    }
    // 22012: division by zero.
    let msg = err_text(&e, "SELECT 1 / 0");
    assert!(msg.contains("division by zero"), "div0: {msg}");
}

#[test]
fn distinct_aggregates_compute_over_deduped_values() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, i INT)");
    for v in [1, 1, 2, 2, 3] {
        ok(
            &e,
            &format!("INSERT INTO t VALUES ('2024-01-01 00:00:0{v}', {v})"),
        );
    }
    ok(&e, "INSERT INTO t VALUES ('2024-01-01 00:00:09', NULL)");
    assert_eq!(one(&e, "SELECT sum(DISTINCT i) FROM t"), vec![some("6")]);
    assert_eq!(one(&e, "SELECT count(DISTINCT i) FROM t"), vec![some("3")]);
    assert_eq!(one(&e, "SELECT min(DISTINCT i) FROM t"), vec![some("1")]);
    assert_eq!(one(&e, "SELECT max(DISTINCT i) FROM t"), vec![some("3")]);
    // avg over {1,2,3} = 2, at the PG select_div_scale scale (16 digits).
    assert_eq!(
        one(&e, "SELECT avg(DISTINCT i) FROM t"),
        vec![some("2.0000000000000000")]
    );
    // Non-distinct sum still sees duplicates.
    assert_eq!(one(&e, "SELECT sum(i) FROM t"), vec![some("9")]);
}

#[test]
fn distinct_aggregates_dedup_across_partitions() {
    // Regression: rows on different days land in different partitions
    // (chunks); DISTINCT sums failed to dedup across the chunk merge
    // (per-chunk partial sums double-counted values present in
    // several partitions) while COUNT(DISTINCT) stayed correct.
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, bi BIGINT, i INT, d DOUBLE, n NUMERIC(18,4))",
    );
    for row in [
        "('2024-01-01', 5, 1, 1.5, 1.5)",
        "('2024-01-02', 5, 1, 1.5, 1.5)",
        "('2024-01-03', -5, -1, -1.5, -1.5)",
        "('2024-01-04', 9223372036854775807, 2147483647, 2.5, 2.5)",
        "('2024-01-05', 9223372036854775807, 2147483647, 2.5, 2.5)",
        "('2024-01-06', NULL, NULL, NULL, NULL)",
    ] {
        ok(&e, &format!("INSERT INTO t VALUES {row}"));
    }
    // Distinct sets: bi {5, -5, i64::MAX}, i {1, -1, i32::MAX},
    // d/n {1.5, -1.5, 2.5} (expectations verified against PostgreSQL).
    assert_eq!(
        one(&e, "SELECT sum(DISTINCT bi) FROM t"),
        vec![some("9223372036854775807")]
    );
    assert_eq!(
        one(&e, "SELECT count(DISTINCT bi), sum(DISTINCT bi) FROM t"),
        vec![some("3"), some("9223372036854775807")]
    );
    assert_eq!(
        one(&e, "SELECT sum(DISTINCT i) FROM t"),
        vec![some("2147483647")]
    );
    assert_eq!(one(&e, "SELECT sum(DISTINCT d) FROM t"), vec![some("2.5")]);
    assert_eq!(
        one(&e, "SELECT sum(DISTINCT n) FROM t"),
        vec![some("2.5000")]
    );
    assert_eq!(
        one(&e, "SELECT avg(DISTINCT i) FROM t"),
        vec![some("715827882.33333333")]
    );
    assert_eq!(
        one(&e, "SELECT min(DISTINCT bi), max(DISTINCT bi) FROM t"),
        vec![some("-5"), some("9223372036854775807")]
    );
    // GROUP BY merge path: the i64::MAX group holds the duplicated
    // row pair, so its distinct sum must count i32::MAX once.
    assert_eq!(
        text_rows(
            &e,
            "SELECT bi, sum(DISTINCT i) FROM t GROUP BY bi ORDER BY bi"
        ),
        vec![
            vec![some("-5"), some("-1")],
            vec![some("5"), some("1")],
            vec![some("9223372036854775807"), some("2147483647")],
            vec![None, None],
        ]
    );
}

#[test]
fn length_and_strpos_return_int() {
    let e = Engine::in_memory();
    assert_eq!(col_type(&e, "SELECT length('abcd')"), SqlType::Int);
    assert_eq!(one(&e, "SELECT length('abcd')"), vec![some("4")]);
    assert_eq!(col_type(&e, "SELECT strpos('abcd', 'c')"), SqlType::Int);
    assert_eq!(one(&e, "SELECT strpos('abcd', 'c')"), vec![some("3")]);
}

#[test]
fn extract_returns_numeric_date_part_returns_float() {
    let e = Engine::in_memory();
    let sql = "SELECT extract(year FROM timestamp '2024-05-06 07:08:09')";
    assert!(
        matches!(col_type(&e, sql), SqlType::Numeric(_)),
        "extract must type numeric"
    );
    assert_eq!(one(&e, sql), vec![some("2024")]);
    let sql = "SELECT extract(epoch FROM timestamp '2024-01-01 00:00:00')";
    assert!(matches!(col_type(&e, sql), SqlType::Numeric(_)));
    assert_eq!(one(&e, sql), vec![some("1704067200.000000")]);
    // Fractional fields carry PostgreSQL's fixed scales.
    assert_eq!(
        one(
            &e,
            "SELECT extract(epoch FROM timestamp '2024-01-01 00:00:00.5')"
        ),
        vec![some("1704067200.500000")]
    );
    assert_eq!(
        one(
            &e,
            "SELECT extract(millisecond FROM timestamp '2024-01-01 00:00:05.5')"
        ),
        vec![some("5500.000")]
    );
    let sql = "SELECT date_part('year', timestamp '2024-05-06 07:08:09')";
    assert_eq!(col_type(&e, sql), SqlType::Float);
    assert_eq!(one(&e, sql), vec![some("2024")]);
}

#[test]
fn round_near_max_numeric_does_not_overflow() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, v NUMERIC(18,4))");
    ok(
        &e,
        "INSERT INTO t VALUES ('2024-01-01', 99999999999999.9999)",
    );
    assert_eq!(
        one(&e, "SELECT round(v) FROM t"),
        vec![some("100000000000000")]
    );
    assert!(matches!(
        col_type(&e, "SELECT round(v) FROM t"),
        SqlType::Numeric(_)
    ));
}

#[test]
fn numeric_division_and_avg_use_pg_scale() {
    let e = Engine::in_memory();
    // select_div_scale(1, 3) = 20 fractional digits in PostgreSQL.
    assert_eq!(
        one(&e, "SELECT 1::numeric / 3"),
        vec![some("0.33333333333333333333")]
    );
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, b BIGINT)");
    ok(&e, "INSERT INTO t VALUES ('2024-01-01', 1)");
    ok(&e, "INSERT INTO t VALUES ('2024-01-02', 2)");
    // avg(1, 2) = 1.5 at scale 16 (sum 3, count 2 -> select_div_scale).
    assert_eq!(
        one(&e, "SELECT avg(b) FROM t"),
        vec![some("1.5000000000000000")]
    );
}

#[test]
fn to_char_numeric_patterns_match_pg() {
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT to_char(-123.45::numeric, 'FM999.99')", "-123.45"),
        ("SELECT to_char(123.45::numeric, '999.99')", " 123.45"),
        ("SELECT to_char(-123.45::numeric, '999.99')", "-123.45"),
        ("SELECT to_char(0.5::numeric, 'FM999.99')", ".5"),
        ("SELECT to_char(5::numeric, 'FM999')", "5"),
        ("SELECT to_char(5, '999')", "   5"),
        ("SELECT to_char(123456::numeric, 'FM999')", "###"),
        ("SELECT to_char(-123::numeric, 'FM999PR')", "<123>"),
        ("SELECT to_char(123::numeric, 'FM999MI')", "123"),
        ("SELECT to_char(-123::numeric, 'FM999MI')", "123-"),
        ("SELECT to_char(5::numeric, 'S999')", "  +5"),
        ("SELECT to_char(-123::numeric, 'FMS999')", "-123"),
        ("SELECT to_char(12::numeric, 'FM999TH')", "12TH"),
        ("SELECT to_char(13::numeric, 'FM999TH')", "13TH"),
        ("SELECT to_char(21::numeric, 'FM999TH')", "21ST"),
        ("SELECT to_char(111::numeric, 'FM999TH')", "111TH"),
        ("SELECT to_char(2024, 'RN')", "         MMXXIV"),
        ("SELECT to_char(12345::numeric, 'FM999V99')", "#####"),
        (
            "SELECT to_char(123.45::double precision, 'FM999.99')",
            "123.45",
        ),
        ("SELECT to_char(5::numeric, 'FM999.99')", "5."),
        ("SELECT to_char(0::numeric, '999.99')", "    .00"),
        ("SELECT to_char(0::numeric, 'FM999.99')", "0."),
        // FM trimming must stop at explicit `0` fraction placeholders:
        // they force their digit even when the value digit is zero.
        (
            "SELECT to_char(0::numeric, 'FM99999999999990.0000')",
            "0.0000",
        ),
        (
            "SELECT to_char(-0.01::numeric, 'FM99999999999990.0000')",
            "-0.0100",
        ),
        ("SELECT to_char(5.5::numeric, 'FM999.90')", "5.50"),
        ("SELECT to_char(5.5::numeric, 'FM999.99')", "5.5"),
        ("SELECT to_char(12345::numeric, '9.99EEEE')", " 1.23e+04"),
        ("SELECT to_char(1234567::numeric, '999.99')", " ###.##"),
        ("SELECT to_char(-1234567::numeric, '999.99')", "-###.##"),
        ("SELECT to_char(123.45::numeric, '999V99')", " 12345"),
        ("SELECT to_char(5::numeric, 'FM999L')", "5 "),
        ("SELECT to_char(1234.5::numeric, '9,999.99')", " 1,234.50"),
        ("SELECT to_char(5::numeric, '000')", " 005"),
    ] {
        assert_eq!(one(&e, sql), vec![some(want)], "{sql}");
    }
    // FM combined with EEEE is an error in PostgreSQL.
    let msg = err_text(&e, "SELECT to_char(1.5::numeric, 'FM9.99EEEE')");
    assert!(msg.contains("EEEE"), "EEEE/FM: {msg}");
}

#[test]
fn any_all_literal_arrays_all_operators() {
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT 5 > ANY(ARRAY[1, 2])", "t"),
        ("SELECT 5 > ALL(ARRAY[1, 2, 3])", "t"),
        ("SELECT 5 < ALL(ARRAY[1, 2])", "f"),
        ("SELECT 5 < ANY(ARRAY[1, 2])", "f"),
        ("SELECT 5 >= ANY(ARRAY[5, 6])", "t"),
        ("SELECT 5 <= ALL(ARRAY[5, 6])", "t"),
        ("SELECT 5 <> ALL(ARRAY[1, 2])", "t"),
        ("SELECT 5 = ANY(ARRAY[1, 5])", "t"),
        ("SELECT 5 = ANY(ARRAY[1, 2])", "f"),
    ] {
        assert_eq!(one(&e, sql), vec![some(want)], "{sql}");
    }
    // NULL three-valued logic.
    assert_eq!(one(&e, "SELECT 5 = ANY(ARRAY[1, NULL])"), vec![None]);
    assert_eq!(one(&e, "SELECT 5 <> ALL(ARRAY[1, NULL])"), vec![None]);
    assert_eq!(one(&e, "SELECT 5 > ANY(ARRAY[1, NULL])"), vec![some("t")]);
    assert_eq!(one(&e, "SELECT NULL > ANY(ARRAY[1])"), vec![None]);
    // Empty-set identities.
    assert_eq!(one(&e, "SELECT 1 > ANY(ARRAY[]::int[])"), vec![some("f")]);
    assert_eq!(one(&e, "SELECT 1 > ALL(ARRAY[]::int[])"), vec![some("t")]);
}

#[test]
fn any_all_over_subqueries() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE s (ts TIMESTAMP, v INT)");
    for v in [1, 2, 3] {
        ok(&e, &format!("INSERT INTO s VALUES ('2024-01-0{v}', {v})"));
    }
    ok(&e, "INSERT INTO s VALUES ('2024-01-04', NULL)");
    assert_eq!(
        one(&e, "SELECT 2 > ANY(SELECT v FROM s WHERE v IS NOT NULL)"),
        vec![some("t")]
    );
    assert_eq!(
        one(&e, "SELECT 2 > ALL(SELECT v FROM s WHERE v IS NOT NULL)"),
        vec![some("f")]
    );
    assert_eq!(
        one(&e, "SELECT 2 = ANY(SELECT v FROM s WHERE v IS NOT NULL)"),
        vec![some("t")]
    );
    // A NULL element makes a non-deciding ALL/ANY comparison NULL.
    assert_eq!(one(&e, "SELECT 5 > ALL(SELECT v FROM s)"), vec![None]);
    assert_eq!(
        one(&e, "SELECT 2 >= ALL(SELECT v FROM s WHERE v > 10)"),
        vec![some("t")]
    );
    assert_eq!(
        one(&e, "SELECT 2 = ANY(SELECT v FROM s WHERE v > 10)"),
        vec![some("f")]
    );
}

#[test]
fn timestamp_text_trims_fraction_and_negative_zero_sign() {
    let e = Engine::in_memory();
    assert_eq!(
        one(&e, "SELECT timestamp '2024-01-02 03:04:05.123400'"),
        vec![some("2024-01-02 03:04:05.1234")]
    );
    assert_eq!(
        one(&e, "SELECT timestamp '2024-01-02 03:04:05'"),
        vec![some("2024-01-02 03:04:05")]
    );
    // PG 18.7 (probed 2026-12-16): a parenthesised `-0.0` is a
    // numeric-domain constant — numeric zero has no sign — so the
    // cast yields `+0` for both float8 and real. (The `-0` forms
    // are `-0.0::float8` and `-(0.0::float8)`, where the cast binds
    // before the unary minus; round-3 F5 covers those.)
    assert_eq!(one(&e, "SELECT (-0.0)::double precision"), vec![some("0")]);
    assert_eq!(one(&e, "SELECT (-0.0)::real"), vec![some("0")]);
}

#[test]
fn date_plus_interval_is_timestamp() {
    let e = Engine::in_memory();
    let sql = "SELECT date '2024-01-01' + interval '1 day 2 hours'";
    assert_eq!(col_type(&e, sql), SqlType::Timestamp);
    assert_eq!(one(&e, sql), vec![some("2024-01-02 02:00:00")]);
    let sql = "SELECT interval '1 day 2 hours' + date '2024-01-01'";
    assert_eq!(col_type(&e, sql), SqlType::Timestamp);
    assert_eq!(one(&e, sql), vec![some("2024-01-02 02:00:00")]);
    let sql = "SELECT date '2024-01-03' - interval '1 day'";
    assert_eq!(one(&e, sql), vec![some("2024-01-02 00:00:00")]);
}

#[test]
fn scalar_subquery_null_keeps_planned_type() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, i INT)");
    ok(&e, "INSERT INTO t VALUES ('2024-01-01', NULL)");
    assert_eq!(col_type(&e, "SELECT (SELECT i FROM t)"), SqlType::Int);
    assert_eq!(one(&e, "SELECT (SELECT i FROM t)"), vec![None]);
}

#[test]
fn plain_text_results_type_as_text() {
    let e = Engine::in_memory();
    for sql in [
        "SELECT lower('ABC')",
        "SELECT upper('abc')",
        "SELECT concat('a', 'b')",
        "SELECT to_char(1.5::numeric, '999.99')",
        "SELECT 'literal'",
    ] {
        assert_eq!(col_type(&e, sql), SqlType::Text, "{sql}");
    }
    // Values themselves are unaffected by the type change.
    assert_eq!(one(&e, "SELECT lower('ABC')"), vec![some("abc")]);
}

#[test]
fn non_null_and_where_predicates_still_work_with_any_subquery() {
    // The ANY-subquery rewrite clones the left expression per row
    // value; exercise it in a WHERE clause over a column.
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, i INT)");
    ok(&e, "CREATE TABLE s (ts TIMESTAMP, v INT)");
    for v in [10, 20] {
        ok(&e, &format!("INSERT INTO s VALUES ('2024-01-01', {v})"));
    }
    for v in [5, 15, 25] {
        ok(&e, &format!("INSERT INTO t VALUES ('2024-01-0{v}', {v})"));
    }
    assert_eq!(
        text_rows(
            &e,
            "SELECT i FROM t WHERE i > ANY(SELECT v FROM s) ORDER BY i"
        ),
        vec![vec![some("15")], vec![some("25")]]
    );
    assert_eq!(
        text_rows(
            &e,
            "SELECT i FROM t WHERE i < ALL(SELECT v FROM s) ORDER BY i"
        ),
        vec![vec![some("5")]]
    );
}

#[test]
fn value_rows_keep_numeric_extract_value() {
    // EXTRACT values are genuine numerics, usable in further
    // numeric arithmetic (the chunk path produces NumericVec).
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, x INT)");
    ok(&e, "INSERT INTO t VALUES ('2024-03-04 05:06:07', 1)");
    let rows = match ok(&e, "SELECT extract(month FROM ts) + 1 FROM t") {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("{other:?}"),
    };
    assert_eq!(
        rows,
        vec![vec![Value::Numeric(esuyo_tsdb::Decimal::from_i64(4))]]
    );
}

#[test]
fn sequence_functions_return_bigint() {
    // nextval/currval/setval are bigint in PostgreSQL regardless of
    // the magnitude of the value (a bare small integer literal
    // would be int4).
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, id SERIAL)");
    assert_eq!(col_type(&e, "SELECT nextval('t_id_seq')"), SqlType::Long);
    assert_eq!(one(&e, "SELECT nextval('t_id_seq')"), vec![some("2")]);
    assert_eq!(col_type(&e, "SELECT currval('t_id_seq')"), SqlType::Long);
    assert_eq!(one(&e, "SELECT currval('t_id_seq')"), vec![some("2")]);
    assert_eq!(col_type(&e, "SELECT setval('t_id_seq', 10)"), SqlType::Long);
    assert_eq!(one(&e, "SELECT nextval('t_id_seq')"), vec![some("11")]);
    assert_eq!(
        col_type(&e, "SELECT nextval('t_id_seq') + 0"),
        SqlType::Long
    );
}

#[test]
fn interval_extract_is_numeric_date_part_is_float() {
    // EXTRACT over an interval literal is numeric (epoch/second at
    // scale 6); date_part stays double precision, as in PG14+.
    let e = Engine::in_memory();
    assert_eq!(
        one(&e, "SELECT extract(epoch FROM interval '60 seconds')"),
        vec![some("60.000000")]
    );
    assert!(matches!(
        col_type(&e, "SELECT extract(epoch FROM interval '60 seconds')"),
        SqlType::Numeric(_)
    ));
    assert_eq!(
        one(&e, "SELECT extract(second FROM interval '90.5 seconds')"),
        vec![some("30.500000")]
    );
    assert_eq!(
        one(&e, "SELECT extract(day FROM interval '2 days 3 hours')"),
        vec![some("2")]
    );
    assert_eq!(
        one(&e, "SELECT date_part('epoch', interval '1 hour')"),
        vec![some("3600")]
    );
    assert_eq!(
        col_type(&e, "SELECT date_part('epoch', interval '1 hour')"),
        SqlType::Float
    );
    assert_eq!(
        one(&e, "SELECT date_part('second', interval '90.5 seconds')"),
        vec![some("30.5")]
    );
}
