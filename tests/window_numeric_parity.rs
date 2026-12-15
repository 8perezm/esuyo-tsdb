//! Window `sum`/`avg` numeric-result parity with the engine's scalar
//! aggregates and PostgreSQL (review item 3).
//!
//! * `avg(integer) OVER (...)` must return the full-precision numeric
//!   scalar AVG does (`1.5000000000000000`, scale 16), not scale 1.
//! * `sum(bigint) OVER (...)` must return the exact numeric sum even
//!   when it exceeds i64::MAX, matching scalar `sum(bigint)`.
//! * `sum(int)` still finalizes to bigint (not numeric).

use esuyo_tsdb::{Engine, QueryResult, ResultColumn};

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn result(engine: &Engine, sql: &str) -> esuyo_tsdb::ResultSet {
    match engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("query failed: {sql}\nerror: {e}"))
    {
        QueryResult::Rows(rs) => rs,
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn first_text(engine: &Engine, sql: &str) -> String {
    result(engine, sql).to_text_rows()[0][0]
        .clone()
        .expect("non-null scalar")
}

#[test]
fn avg_integer_window_matches_scalar_full_precision() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE a (x LONG)");
    ok(&engine, "INSERT INTO a VALUES (1), (2)");

    let scalar = first_text(&engine, "SELECT avg(x) FROM a");
    let window = first_text(&engine, "SELECT avg(x) OVER () FROM a LIMIT 1");
    assert_eq!(
        scalar, "1.5000000000000000",
        "scalar AVG regressed: {scalar}"
    );
    assert_eq!(window, scalar, "window AVG must match scalar AVG exactly");
}

#[test]
fn avg_integer_window_frame_matches_full_precision() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE af (x LONG)");
    ok(&engine, "INSERT INTO af VALUES (1), (2), (4)");

    // ROWS BETWEEN 1 PRECEDING AND CURRENT ROW exercises the i128
    // prefix-sum kernel; 1,3,6 -> each divided by its frame count.
    let rows = result(
        &engine,
        "SELECT avg(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS m FROM af ORDER BY x",
    )
    .to_text_rows();
    let got: Vec<&str> = rows.iter().map(|r| r[0].as_deref().unwrap()).collect();
    assert_eq!(
        got,
        vec![
            "1.00000000000000000000",
            "1.5000000000000000",
            "3.0000000000000000",
        ],
        "full-precision frame AVG"
    );
}

#[test]
fn sum_bigint_window_is_exact_numeric_beyond_i64() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE b (x LONG)");
    ok(
        &engine,
        "INSERT INTO b VALUES (9223372036854775807), (9223372036854775807), (1)",
    );

    let scalar = first_text(&engine, "SELECT sum(x) FROM b");
    let window = first_text(&engine, "SELECT sum(x) OVER () FROM b LIMIT 1");
    assert_eq!(scalar, "18446744073709551615");
    assert_eq!(window, scalar, "window SUM must match scalar SUM exactly");
    // The result is numeric (not a clamped i64).
    assert!(matches!(
        result(&engine, "SELECT sum(x) OVER () FROM b LIMIT 1").columns[0],
        ResultColumn::Numeric(_)
    ));
}

#[test]
fn sum_int_window_stays_bigint() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE s (x INT)");
    ok(&engine, "INSERT INTO s VALUES (10), (20)");
    let rs = result(&engine, "SELECT sum(x) OVER () AS s FROM s LIMIT 1");
    assert!(
        matches!(rs.columns[0], ResultColumn::Long(_)),
        "sum(int) window result must remain bigint, got {:?}",
        rs.columns[0]
    );
    assert_eq!(rs.to_text_rows()[0][0].as_deref(), Some("30"));
}
