//! Differential tests for the hoisted/typed `EXTRACT` fast path.
//!
//! `extract(hour from ts)` over a column no longer allocates a
//! lowercased field string and decomposes the full civil date for every
//! row; these tests pin the exact values (including NULL, midnight
//! boundaries and mixed-case/whitespace field spellings), the grouped
//! results, and the legacy error timing (an invalid field errors only
//! when a non-NULL row is extracted) against hand-computed expectations
//! captured from the pre-optimisation implementation.

use esuyo_tsdb::{Engine, QueryResult};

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

fn row(cells: &[Option<&str>]) -> Vec<Option<String>> {
    cells.iter().map(|c| c.map(str::to_string)).collect()
}

fn seed(engine: &Engine) {
    // `day` is the designated (non-NULL) timestamp; `ts` is a second,
    // nullable TIMESTAMP column so NULL extraction can be exercised.
    ok(
        engine,
        "CREATE TABLE t (day TIMESTAMP, id LONG, ts TIMESTAMP)",
    );
    ok(
        engine,
        "INSERT INTO t VALUES \
         ('2026-01-10 00:00:00', 1, '2026-01-10 00:00:00'), \
         ('2026-01-10 00:00:00', 2, '2026-01-10 00:59:59'), \
         ('2026-01-10 00:00:00', 3, '2026-01-10 01:00:00'), \
         ('2026-01-10 00:00:00', 4, '2026-01-10 23:30:15'), \
         ('2026-01-10 00:00:00', 5, '2026-12-31 12:45:30'), \
         ('2026-01-10 00:00:00', 6, NULL)",
    );
}

#[test]
fn extract_all_parts_match_hand_computed_values() {
    let engine = Engine::in_memory();
    seed(&engine);
    let got = text_rows(
        &engine,
        "SELECT id, \
           extract(year from ts), extract(month from ts), extract(day from ts), \
           extract(hour from ts), extract(minute from ts), extract(second from ts) \
         FROM t ORDER BY id",
    );
    assert_eq!(
        got,
        vec![
            row(&[
                Some("1"),
                Some("2026"),
                Some("1"),
                Some("10"),
                Some("0"),
                Some("0"),
                Some("0.000000")
            ]),
            row(&[
                Some("2"),
                Some("2026"),
                Some("1"),
                Some("10"),
                Some("0"),
                Some("59"),
                Some("59.000000")
            ]),
            row(&[
                Some("3"),
                Some("2026"),
                Some("1"),
                Some("10"),
                Some("1"),
                Some("0"),
                Some("0.000000")
            ]),
            row(&[
                Some("4"),
                Some("2026"),
                Some("1"),
                Some("10"),
                Some("23"),
                Some("30"),
                Some("15.000000")
            ]),
            row(&[
                Some("5"),
                Some("2026"),
                Some("12"),
                Some("31"),
                Some("12"),
                Some("45"),
                Some("30.000000")
            ]),
            row(&[Some("6"), None, None, None, None, None, None]),
        ]
    );
}

#[test]
fn extract_field_spellings_and_plural_forms_are_equivalent() {
    let engine = Engine::in_memory();
    seed(&engine);
    let baseline = text_rows(&engine, "SELECT extract(hour from ts) FROM t ORDER BY id");
    for field in ["HOURS", "  hour ", "Hour", "\thour"] {
        assert_eq!(
            text_rows(
                &engine,
                &format!("SELECT extract({field} from ts) FROM t ORDER BY id")
            ),
            baseline,
            "field spelling {field:?} must agree"
        );
    }
    let month = text_rows(&engine, "SELECT extract(month from ts) FROM t ORDER BY id");
    assert_eq!(
        text_rows(
            &engine,
            "SELECT extract( MoNtHs from ts) FROM t ORDER BY id"
        ),
        month
    );
}

#[test]
fn extract_group_by_hour_matches_hand_computed_counts() {
    let engine = Engine::in_memory();
    seed(&engine);
    let got = text_rows(
        &engine,
        "SELECT extract(hour from ts) AS hr, count(*) FROM t \
         WHERE ts IS NOT NULL GROUP BY hr ORDER BY hr",
    );
    assert_eq!(
        got,
        vec![
            row(&[Some("0"), Some("2")]),
            row(&[Some("1"), Some("1")]),
            row(&[Some("12"), Some("1")]),
            row(&[Some("23"), Some("1")]),
        ]
    );
}

/// P2 regression: exact-numeric EXTRACT keys (`dow`, `month/day`
/// pairs) group through the typed aggregate path (numeric keys no
/// longer force the generic path), with the same hand-computed
/// counts as the generic grouping produced.
#[test]
fn extract_group_by_dow_and_month_day_match_hand_computed_counts() {
    let engine = Engine::in_memory();
    seed(&engine);
    // 2026-01-10 is a Saturday (dow 6); 2026-12-31 is a Thursday (4).
    let got = text_rows(
        &engine,
        "SELECT extract(dow from ts) AS d, count(*) FROM t \
         WHERE ts IS NOT NULL GROUP BY d ORDER BY d",
    );
    assert_eq!(
        got,
        vec![row(&[Some("4"), Some("1")]), row(&[Some("6"), Some("4")]),]
    );
    let got = text_rows(
        &engine,
        "SELECT extract(month from ts) AS m, extract(day from ts) AS dy, count(*) \
         FROM t WHERE ts IS NOT NULL GROUP BY m, dy ORDER BY m, dy",
    );
    assert_eq!(
        got,
        vec![
            row(&[Some("1"), Some("10"), Some("4")]),
            row(&[Some("12"), Some("31"), Some("1")]),
        ]
    );
}

#[test]
fn extract_invalid_field_errors_only_on_non_null_rows() {
    let engine = Engine::in_memory();
    seed(&engine);
    let err = engine
        .execute("SELECT extract(fortnight from ts) FROM t")
        .expect_err("invalid field must error on non-NULL rows");
    assert!(
        err.to_string().contains("extract part \"fortnight\""),
        "unexpected error: {err}"
    );

    // Legacy timing: an all-NULL chunk never evaluated the field, so it
    // returned NULLs instead of erroring. Preserve that exactly.
    ok(&engine, "CREATE TABLE n (day TIMESTAMP, ts TIMESTAMP)");
    ok(
        &engine,
        "INSERT INTO n VALUES \
         ('2026-01-10 00:00:00', NULL), ('2026-01-10 00:00:00', NULL)",
    );
    assert_eq!(
        text_rows(&engine, "SELECT extract(fortnight from ts) FROM n"),
        vec![row(&[None]), row(&[None])]
    );
}
