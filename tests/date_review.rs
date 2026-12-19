//! Regressions for the independent review's D1–D4 date defects.
//!
//! Expected values are computed from the proleptic Gregorian calendar by
//! hand (not by calling this engine); result types are asserted as well
//! as values so a wrong wire/result type cannot pass.

use esuyo_tsdb::{Engine, QueryResult, SqlType};
use tempfile::tempdir;

fn ok(e: &Engine, sql: &str) -> QueryResult {
    e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn rows(e: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(e, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn one(e: &Engine, sql: &str) -> String {
    rows(e, sql)[0][0]
        .clone()
        .unwrap_or_else(|| panic!("NULL: {sql}"))
}

fn own(v: Vec<Vec<Option<&str>>>) -> Vec<Vec<Option<String>>> {
    v.into_iter()
        .map(|r| r.into_iter().map(|c| c.map(str::to_string)).collect())
        .collect()
}

fn find_schemas(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    for ent in std::fs::read_dir(dir).expect("read_dir") {
        let p = ent.expect("entry").path();
        if p.is_dir() {
            find_schemas(&p, out);
        } else if p.file_name().is_some_and(|n| n == ".schema") {
            out.push(p);
        }
    }
}

fn types(e: &Engine, sql: &str) -> Vec<SqlType> {
    match ok(e, sql) {
        QueryResult::Rows(rs) => rs.column_types,
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn seed_dates(e: &Engine) {
    ok(e, "CREATE TABLE dt (id LONG, d DATE, ts TIMESTAMP)");
    ok(
        e,
        "INSERT INTO dt VALUES \
         (1, '2026-01-10', '2026-01-10 06:00:00'), \
         (2, '2026-03-01', '2026-01-11 12:30:30.123456'), \
         (3, NULL, '2026-01-12 00:00:00')",
    );
}

#[test]
fn d1_cast_form_date_minus_date_is_whole_days() {
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT '2026-03-01'::DATE - '2026-01-10'::DATE", "50"),
        ("SELECT '2026-01-11'::DATE - '2026-01-10'::DATE", "1"),
        ("SELECT '2026-01-10'::DATE - '2026-03-01'::DATE", "-50"),
        ("SELECT '2026-01-10'::DATE - '2026-01-10'::DATE", "0"),
        ("SELECT '1960-01-01'::DATE - '1970-01-01'::DATE", "-3653"),
        ("SELECT '2200-01-01'::DATE - '1700-01-01'::DATE", "182,621"),
    ] {
        let want = want.replace(',', "");
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    assert_eq!(
        types(&e, "SELECT '2026-03-01'::DATE - '2026-01-10'::DATE"),
        vec![SqlType::Int]
    );
    assert_eq!(
        rows(&e, "SELECT '2026-01-10'::DATE - NULL::DATE"),
        vec![vec![None]]
    );
}

#[test]
fn d2_date_column_keeps_its_type() {
    let e = Engine::in_memory();
    seed_dates(&e);
    assert_eq!(
        types(&e, "SELECT d FROM dt ORDER BY id"),
        vec![SqlType::Date]
    );
    for (sql, want) in [
        (
            "SELECT id, d + 1 FROM dt ORDER BY id",
            vec![
                vec![Some("1"), Some("2026-01-11")],
                vec![Some("2"), Some("2026-03-02")],
                vec![Some("3"), None],
            ],
        ),
        (
            "SELECT id, d - 1 FROM dt ORDER BY id",
            vec![
                vec![Some("1"), Some("2026-01-09")],
                vec![Some("2"), Some("2026-02-28")],
                vec![Some("3"), None],
            ],
        ),
        (
            "SELECT id, d - DATE '2026-01-10' FROM dt ORDER BY id",
            vec![
                vec![Some("1"), Some("0")],
                vec![Some("2"), Some("50")],
                vec![Some("3"), None],
            ],
        ),
        (
            "SELECT id, DATE '2026-03-02' - d FROM dt ORDER BY id",
            vec![
                vec![Some("1"), Some("51")],
                vec![Some("2"), Some("1")],
                vec![Some("3"), None],
            ],
        ),
    ] {
        assert_eq!(rows(&e, sql), own(want), "{sql}");
    }
    // Filters, grouping, ordering and aggregates on the DATE column.
    assert_eq!(
        rows(
            &e,
            "SELECT id FROM dt WHERE d > DATE '2026-01-10' ORDER BY id"
        ),
        own(vec![vec![Some("2")]])
    );
    assert_eq!(one(&e, "SELECT min(d) FROM dt"), "2026-01-10");
    assert_eq!(one(&e, "SELECT max(d) FROM dt"), "2026-03-01");
    assert_eq!(
        rows(&e, "SELECT d, count(*) FROM dt GROUP BY d ORDER BY d"),
        own(vec![
            vec![Some("2026-01-10"), Some("1")],
            vec![Some("2026-03-01"), Some("1")],
            vec![None, Some("1")],
        ])
    );
}

#[test]
fn d2_date_column_persists_across_restart() {
    let dir = tempdir().expect("tempdir");
    {
        let e = Engine::open(dir.path()).expect("open");
        seed_dates(&e);
        assert_eq!(one(&e, "SELECT d + 1 FROM dt WHERE id = 1"), "2026-01-11");
    }
    let e2 = Engine::open(dir.path()).expect("reopen");
    assert_eq!(types(&e2, "SELECT d FROM dt"), vec![SqlType::Date]);
    assert_eq!(one(&e2, "SELECT d + 1 FROM dt WHERE id = 1"), "2026-01-11");
    assert_eq!(
        one(&e2, "SELECT d - DATE '2026-01-10' FROM dt WHERE id = 2"),
        "50"
    );
    // The persisted schema names the type; an older build rejects `date`.
    let mut files = Vec::new();
    find_schemas(dir.path(), &mut files);
    assert!(!files.is_empty(), "no .schema files under {:?}", dir.path());
    let has_date_token = files.iter().any(|p| {
        let s = std::fs::read_to_string(p).expect("schema file");
        s.lines().any(|l| l.trim_start().starts_with("d:date"))
    });
    assert!(
        has_date_token,
        "DATE column must be distinguishable in .schema: {:?}",
        files
    );
}

#[test]
fn d2_date_column_join_window_update_delete() {
    let e = Engine::in_memory();
    seed_dates(&e);
    // DATE column as a join key.
    ok(&e, "CREATE TABLE ja (id LONG, d DATE)");
    ok(&e, "CREATE TABLE jb (id LONG, d DATE)");
    ok(
        &e,
        "INSERT INTO ja VALUES (1, '2026-01-10'), (2, '2026-03-01')",
    );
    ok(
        &e,
        "INSERT INTO jb VALUES (10, '2026-01-10'), (20, '2026-02-01')",
    );
    assert_eq!(
        rows(
            &e,
            "SELECT ja.id, jb.id FROM ja JOIN jb ON ja.d = jb.d ORDER BY 1"
        ),
        own(vec![vec![Some("1"), Some("10")]])
    );
    // DATE column as a window ORDER BY key.
    assert_eq!(
        rows(
            &e,
            "SELECT id, row_number() OVER (ORDER BY d) FROM dt WHERE d IS NOT NULL ORDER BY id"
        ),
        own(vec![vec![Some("1"), Some("1")], vec![Some("2"), Some("2")],])
    );
    // UPDATE writes a Date value back through the TIMESTAMP storage column.
    ok(&e, "UPDATE dt SET d = d + 1 WHERE id = 1");
    assert_eq!(one(&e, "SELECT d FROM dt WHERE id = 1"), "2026-01-11");
    // Filters on DATE columns still find the row after the update.
    assert_eq!(
        rows(&e, "SELECT id FROM dt WHERE d = DATE '2026-01-11'"),
        own(vec![vec![Some("1")]])
    );
    ok(&e, "DELETE FROM dt WHERE d = DATE '2026-03-01'");
    assert_eq!(one(&e, "SELECT count(*) FROM dt"), "2");
}

#[test]
fn d4_second_fraction_through_a_column() {
    let e = Engine::in_memory();
    seed_dates(&e);
    assert_eq!(
        types(&e, "SELECT extract(second FROM ts) FROM dt"),
        vec![SqlType::Numeric(-1)]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT id, extract(second FROM ts) FROM dt WHERE id = 2"
        ),
        own(vec![vec![Some("2"), Some("30.123456")]])
    );
    assert_eq!(
        one(&e, "SELECT second(ts) FROM dt WHERE id = 2"),
        "30.123456"
    );
    assert_eq!(
        one(&e, "SELECT date_part('second', ts) FROM dt WHERE id = 2"),
        "30.123456"
    );
}

#[test]
fn d3_date_functions_return_date() {
    let e = Engine::in_memory();
    for (sql, want) in [
        ("SELECT make_date(2026, 2, 28)", "2026-02-28"),
        ("SELECT to_date('2026-02-28', 'YYYY-MM-DD')", "2026-02-28"),
        (
            "SELECT date('2026-02-28 12:30:15'::TIMESTAMP)",
            "2026-02-28",
        ),
    ] {
        assert_eq!(types(&e, sql), vec![SqlType::Date], "{sql}");
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    assert_eq!(types(&e, "SELECT current_date"), vec![SqlType::Date]);
    // make_timestamp stays TIMESTAMP; to_timestamp returns TIMESTAMPTZ.
    assert_eq!(
        types(&e, "SELECT make_timestamp(2026, 2, 28, 12, 30, 15.5)"),
        vec![SqlType::Timestamp]
    );
}

#[test]
fn d4_second_keeps_fraction_and_other_fields_unchanged() {
    let e = Engine::in_memory();
    let ts = "'2026-12-11 10:20:30.123456'::TIMESTAMP";
    for (sql, want) in [
        (&format!("SELECT extract(second FROM {ts})"), "30.123456"),
        (&format!("SELECT date_part('second', {ts})"), "30.123456"),
        (&format!("SELECT second({ts})"), "30.123456"),
        (&format!("SELECT extract(seconds FROM {ts})"), "30.123456"),
    ] {
        assert_eq!(one(&e, sql), want, "{sql}");
    }
    // Whole seconds and minute/epoch behaviour is unchanged.
    assert_eq!(
        one(
            &e,
            "SELECT extract(second FROM '2026-12-11 10:20:30'::TIMESTAMP)"
        ),
        "30.000000"
    );
    assert_eq!(one(&e, &format!("SELECT extract(minute FROM {ts})")), "20");
    assert_eq!(
        one(&e, &format!("SELECT extract(milliseconds FROM {ts})")),
        "30123.456"
    );
    // f64 cannot represent every digit of a 2026 epoch; compare numerically.
    let epoch: f64 = one(&e, &format!("SELECT extract(epoch FROM {ts})"))
        .parse()
        .expect("epoch is numeric");
    assert!(
        (epoch - 1_796_984_430.123456).abs() < 1e-6,
        "epoch = {epoch}"
    );
}
