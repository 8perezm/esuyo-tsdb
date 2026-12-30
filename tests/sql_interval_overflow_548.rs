//! Issue #548: an interval literal with `days = i64::MIN` panicked in
//! `PgInterval::negated()` ("attempt to negate with overflow"),
//! surfacing as `XX000 internal engine error`. Every overflowing
//! interval negation/arithmetic path must instead return a clean SQL
//! error (PostgreSQL 18.7 refuses these inputs with 22015/22007 for
//! the literal forms and 22008 for arithmetic overflow; this engine
//! surfaces parse failures as invalid-input-syntax and arithmetic
//! overflow as its overflow error — both clean refusals, never a
//! panic), while in-range negation/arithmetic keeps working.

use esuyo_tsdb::{Engine, QueryResult};

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn one(engine: &Engine, sql: &str) -> Option<String> {
    let rs = rows(engine, sql);
    assert_eq!(rs.len(), 1, "{sql}: {rs:?}");
    rs[0][0].clone()
}

#[test]
fn interval_i64min_literal_forms_are_clean_errors() {
    let e = Engine::in_memory();
    // The two forms from #548 (both panicked on the pre-fix tree).
    for sql in [
        "SELECT ('-9223372036854775808 00:00:00 ago')::interval",
        "SELECT -('-9223372036854775808 00:00:00'::interval)",
        "SELECT ('9223372036854775807 00:00:00')::interval",
        "SELECT ('-9223372036854775808 days')::interval",
        "SELECT -('-9223372036854775808 days'::interval)",
    ] {
        let err = e
            .execute(sql)
            .expect_err(&format!("{sql} must be a clean error, not a panic"));
        assert!(
            !err.to_string().contains("panicked"),
            "{sql} leaked a panic: {err}"
        );
        // PG 18.7 classifies these as field-overflow (22015); the
        // engine error must at least say "out of range", never a
        // bare syntax refusal for the #548 forms.
        assert!(
            err.to_string().contains("out of range"),
            "{sql}: expected an out-of-range error, got: {err}"
        );
    }
    // The engine is unharmed and in-range forms still work.
    assert_eq!(one(&e, "SELECT ('1 day')::interval"), Some("1 day".into()));
    assert_eq!(
        one(&e, "SELECT ('1 day ago')::interval"),
        Some("-1 days".into())
    );
    assert_eq!(
        one(&e, "SELECT -('1 day'::interval)"),
        Some("-1 days".into())
    );
    assert_eq!(
        one(&e, "SELECT -('-1 day'::interval)"),
        Some("1 day".into())
    );
}

#[test]
fn interval_arithmetic_overflow_is_clean_error() {
    let e = Engine::in_memory();
    // 8e18 days parses (inside the engine's < 9e18 field bound);
    // combining two such fields overflows i64 and must error cleanly
    // on every operator path (previously `age(interval, interval)`
    // subtracted unchecked and panicked).
    let big = "8000000000000000000 days";
    for sql in [
        format!("SELECT ('{big}'::interval + '{big}'::interval)"),
        format!("SELECT ('{big}'::interval - '-{big}'::interval)"),
        format!("SELECT age('{big}'::interval, '-{big}'::interval)"),
        format!("SELECT ('2026-01-01'::timestamp - '{big}'::interval)"),
        format!("SELECT ('2026-01-01'::timestamp + '-{big}'::interval)"),
    ] {
        assert!(e.execute(&sql).is_err(), "{sql} must overflow cleanly");
    }
    // make_interval with an extreme hour count overflows cleanly.
    assert!(e
        .execute("SELECT make_interval(0, 0, 0, 0, 9223372036854775807, 0, 0)")
        .is_err());
    // In-range arithmetic is unchanged.
    assert_eq!(
        one(&e, "SELECT ('1 day'::interval + '2 days'::interval)"),
        Some("3 days".into())
    );
    assert_eq!(
        one(&e, "SELECT ('3 days'::interval - '1 day'::interval)"),
        Some("2 days".into())
    );
    assert_eq!(
        one(&e, "SELECT age('3 days'::interval, '1 day'::interval)"),
        Some("2 days".into())
    );
}
