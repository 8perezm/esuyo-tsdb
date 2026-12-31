//! #603 follow-up (#627–#630): untyped text literals reaching
//! temporal *functions* resolve as PostgreSQL resolves them —
//! `timestamptz` (offset applied) for AT TIME ZONE / timezone(),
//! age() and date_bin(); ambiguous (error) for date_trunc() and
//! to_char(); `timestamp` (offset ignored) for date(). Expected
//! values verified against PostgreSQL 18.7 (session zone UTC).

use esuyo_tsdb::{Engine, QueryResult};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn one(engine: &Engine, sql: &str) -> String {
    rows(engine, sql)[0][0]
        .clone()
        .unwrap_or_else(|| panic!("NULL result for {sql}"))
}

fn row(cells: &[Option<&str>]) -> Vec<Option<String>> {
    cells.iter().map(|c| c.map(str::to_string)).collect()
}

const T: &str = "2024-01-15 12:00:00+05:30";
const M: &str = "2024-01-15 00:30:00+05:30";

#[test]
fn at_time_zone_and_timezone_resolve_timestamptz() {
    let e = Engine::in_memory();
    // PG: timestamptz input -> plain timestamp result, offset applied.
    assert_eq!(
        one(&e, &format!("SELECT '{T}' AT TIME ZONE 'UTC'")),
        "2024-01-15 06:30:00"
    );
    assert_eq!(
        one(&e, &format!("SELECT '{T}' AT TIME ZONE 'America/New_York'")),
        "2024-01-15 01:30:00"
    );
    assert_eq!(
        one(&e, &format!("SELECT timezone('UTC','{T}')")),
        "2024-01-15 06:30:00"
    );
    assert_eq!(
        one(&e, &format!("SELECT '{M}' AT TIME ZONE 'UTC'")),
        "2024-01-14 19:00:00"
    );
    // Typed controls: plain timestamp input -> timestamptz result
    // (offset in the literal ignored, wall read in the zone).
    assert_eq!(
        one(&e, &format!("SELECT TIMESTAMP '{T}' AT TIME ZONE 'UTC'")),
        "2024-01-15 12:00:00+00"
    );
    assert_eq!(
        one(&e, &format!("SELECT timezone('UTC', TIMESTAMP '{T}')")),
        "2024-01-15 12:00:00+00"
    );
    // Typed timestamptz input: instant -> zone wall.
    assert_eq!(
        one(&e, &format!("SELECT TIMESTAMPTZ '{T}' AT TIME ZONE 'UTC'")),
        "2024-01-15 06:30:00"
    );
}

#[test]
fn age_and_date_bin_resolve_timestamptz_for_untyped() {
    let e = Engine::in_memory();
    assert_eq!(
        one(&e, &format!("SELECT age('{T}','2024-01-15 00:00:00')")),
        "06:30:00"
    );
    assert_eq!(
        one(&e, &format!("SELECT age('{M}','2024-01-15 00:00:00')")),
        "-05:00:00"
    );
    // Typed plain timestamp side selects the plain overload.
    assert_eq!(
        one(
            &e,
            &format!("SELECT age(TIMESTAMP '{T}','2024-01-15 00:00:00')")
        ),
        "12:00:00"
    );
    assert_eq!(
        one(
            &e,
            &format!("SELECT date_bin('1 hour','{T}','2024-01-15 00:00:00')")
        ),
        "2024-01-15 06:00:00+00"
    );
    assert_eq!(
        one(
            &e,
            &format!("SELECT date_bin('1 day','{M}','2024-01-01 00:00:00')")
        ),
        "2024-01-14 00:00:00+00"
    );
    // Mixed: typed TIMESTAMP source + untyped origin -> plain overload.
    assert_eq!(
        one(
            &e,
            &format!("SELECT date_bin('1 hour', TIMESTAMP '{T}', '{T}')")
        ),
        "2024-01-15 12:00:00"
    );
    // Typed timestamptz source + untyped origin -> timestamptz.
    assert_eq!(
        one(
            &e,
            &format!("SELECT date_bin('1 hour', TIMESTAMPTZ '{T}', '2024-01-15 00:00:00')")
        ),
        "2024-01-15 06:00:00+00"
    );
}

#[test]
fn ambiguous_functions_error_like_postgresql() {
    let e = Engine::in_memory();
    // PG: date_trunc(unknown, unknown) / to_char(unknown, unknown)
    // are "not unique" errors; the 3-arg date_trunc is timestamptz.
    assert!(e
        .execute(&format!("SELECT date_trunc('day','{T}')"))
        .is_err());
    assert!(e
        .execute(&format!("SELECT date_trunc('hour','{T}')"))
        .is_err());
    assert_eq!(
        one(&e, &format!("SELECT date_trunc('day','{T}','UTC')")),
        "2024-01-15 00:00:00+00"
    );
    assert!(e
        .execute(&format!("SELECT to_char('{T}','YYYY-MM-DD HH24:MI:SS')"))
        .is_err());
    assert_eq!(
        one(
            &e,
            &format!("SELECT to_char(TIMESTAMP '{T}','YYYY-MM-DD HH24:MI:SS')")
        ),
        "2024-01-15 12:00:00"
    );
    assert_eq!(
        one(
            &e,
            &format!("SELECT to_char(TIMESTAMPTZ '{T}','YYYY-MM-DD HH24:MI:SS')")
        ),
        "2024-01-15 06:30:00"
    );
    // extract/date_part on untyped text: PG ambiguous error (existing).
    assert!(e
        .execute(&format!("SELECT extract(hour from '{T}')"))
        .is_err());
    assert!(e
        .execute(&format!("SELECT date_part('epoch','{T}')"))
        .is_err());
    // date(unknown) resolves as timestamp in PG: written day kept.
    assert_eq!(one(&e, &format!("SELECT date('{M}')")), "2024-01-15");
    // Text arithmetic: PG errors (operator not unique / resolves to
    // interval); esuyo errors too.
    assert!(e
        .execute(&format!("SELECT '{T}' + interval '1 day'"))
        .is_err());
    assert!(e
        .execute(&format!("SELECT '{T}' - '2024-01-15 00:00:00'"))
        .is_err());
}

#[test]
fn ambiguous_date_trunc_to_char_messages_match_postgresql() {
    // PostgreSQL 18.7: these raise 42725 (ambiguous_function, checked
    // in the pg wire unit test) with exactly this message — no
    // "operator does not exist:" prefix.
    let e = Engine::in_memory();
    let cases: Vec<(String, &str)> = vec![
        (
            format!("SELECT date_trunc('day','{T}')"),
            "function date_trunc(unknown, unknown) is not unique",
        ),
        (
            format!("SELECT date_trunc('hour','{T}')"),
            "function date_trunc(unknown, unknown) is not unique",
        ),
        (
            format!("SELECT to_char('{T}','YYYY-MM-DD HH24:MI:SS')"),
            "function to_char(unknown, unknown) is not unique",
        ),
    ];
    assert_eq!(cases.len(), 3);
    for (sql, want) in &cases {
        match e.execute(sql) {
            Err(err) => assert_eq!(err.to_string(), *want, "{sql}"),
            Ok(other) => panic!("expected error for {sql:?}, got {other:?}"),
        }
    }
    // Typed controls still work.
    assert!(e
        .execute("SELECT date_trunc('day', TIMESTAMP '2024-01-15 12:00:00')")
        .is_ok());
    assert!(e
        .execute("SELECT to_char(TIMESTAMP '2024-01-15 12:00:00','YYYY-MM-DD')")
        .is_ok());
}

#[test]
fn generate_series_untyped_bounds_resolve_timestamptz() {
    let e = Engine::in_memory();
    assert_eq!(
        rows(
            &e,
            &format!("SELECT x FROM generate_series('{T}','{T}',interval '1 day') AS g(x)")
        ),
        vec![row(&[Some("2024-01-15 06:30:00+00")])]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT x FROM generate_series('2024-01-15','2024-01-16',interval '1 day') AS g(x)"
        ),
        vec![
            row(&[Some("2024-01-15 00:00:00+00")]),
            row(&[Some("2024-01-16 00:00:00+00")]),
        ]
    );
    // Typed plain timestamp bounds stay plain (offset ignored).
    assert_eq!(
        rows(
            &e,
            &format!(
                "SELECT x FROM generate_series(TIMESTAMP '{T}',TIMESTAMP '{T}',interval '1 day') AS g(x)"
            )
        ),
        vec![row(&[Some("2024-01-15 12:00:00")])]
    );
}
