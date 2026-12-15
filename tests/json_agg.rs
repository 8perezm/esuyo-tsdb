//! JSON aggregates, constructors, extraction and wire types.
//!
//! Expected text is PostgreSQL's text-format representation, derived from the
//! documented PostgreSQL output rules (json preserves input/key order with
//! `"key" : value`; jsonb sorts keys by (length, bytes) and uses
//! `"key": value`, comma+space separators in arrays). A separate Python model
//! in `tests/sql/json_model.py` computes the same strings independently.
//! NULLs, empty groups, FILTER, DISTINCT, GROUP BY and Describe OIDs are
//! covered, plus on-disk day partitions with sealed/deleted/updated rows.

use std::sync::Arc;

use esuyo_tsdb::{Engine, QueryResult, SqlType};

fn ok(e: &Engine, sql: &str) -> QueryResult {
    e.execute(sql)
        .unwrap_or_else(|err| panic!("statement failed: {sql}\nerror: {err}"))
}

fn rows(e: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(e, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn one(e: &Engine, sql: &str) -> Option<String> {
    rows(e, sql)
        .into_iter()
        .next()
        .and_then(|r| r.into_iter().next())
        .flatten()
}

fn err(e: &Engine, sql: &str) -> String {
    e.execute(sql)
        .err()
        .unwrap_or_else(|| panic!("expected an error for {sql}"))
        .to_string()
}

fn mem_with_data() -> Engine {
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, k SYMBOL, v LONG, s TEXT)",
    );
    ok(
        &e,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'a', 1, 'x')",
    );
    ok(
        &e,
        "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'a', 2, 'y')",
    );
    ok(
        &e,
        "INSERT INTO t VALUES ('2026-12-11 12:00:00', 'b', 2, 'z')",
    );
    ok(
        &e,
        "INSERT INTO t VALUES ('2026-12-12 10:00:00', 'b', 3, NULL)",
    );
    e
}

#[test]
fn json_agg_text_format_and_nulls() {
    let e = mem_with_data();
    // Python model: json.dumps([1,2,2,3]) -> "[1, 2, 2, 3]".
    assert_eq!(
        one(&e, "SELECT json_agg(v) FROM t").as_deref(),
        Some("[1, 2, 2, 3]")
    );
    assert_eq!(
        one(&e, "SELECT jsonb_agg(v) FROM t").as_deref(),
        Some("[1, 2, 2, 3]")
    );
    // Text inputs become JSON strings, quoted and escaped.
    assert_eq!(
        one(&e, "SELECT json_agg(s) FROM t").as_deref(),
        Some("[\"x\", \"y\", \"z\", null]")
    );
    // DISTINCT keeps one of each value.
    assert_eq!(
        one(&e, "SELECT json_agg(DISTINCT v) FROM t").as_deref(),
        Some("[1, 2, 3]")
    );
    // FILTER skips rows without inserting JSON nulls.
    assert_eq!(
        one(&e, "SELECT json_agg(v) FILTER (WHERE v > 1) FROM t").as_deref(),
        Some("[2, 2, 3]")
    );
    // Empty group -> SQL NULL.
    assert_eq!(one(&e, "SELECT json_agg(v) FROM t WHERE v > 100"), None);
    // GROUP BY: task order within a day partition is insertion order.
    let grouped = rows(&e, "SELECT k, json_agg(v) FROM t GROUP BY k ORDER BY k");
    assert_eq!(grouped.len(), 2);
    assert_eq!(grouped[0][1].as_deref(), Some("[1, 2]"));
    assert_eq!(grouped[1][1].as_deref(), Some("[2, 3]"));
}

#[test]
fn json_object_agg_and_builders() {
    let e = mem_with_data();
    assert_eq!(
        one(&e, "SELECT json_object_agg(k, v) FROM t").as_deref(),
        Some("{ \"a\" : 1, \"a\" : 2, \"b\" : 2, \"b\" : 3 }")
    );
    assert_eq!(
        one(&e, "SELECT jsonb_object_agg(k, v) FROM t").as_deref(),
        Some("{\"a\": 2, \"b\": 3}")
    );
    assert_eq!(
        one(&e, "SELECT json_object_agg(k, v) FROM t WHERE v > 100"),
        None
    );
    // Constructor spacing matches PG exactly.
    assert_eq!(
        one(&e, "SELECT json_build_object('foo', 1)").as_deref(),
        Some("{\"foo\" : 1}")
    );
    assert_eq!(
        one(&e, "SELECT jsonb_build_object('foo', 1, 'bar', 2)").as_deref(),
        Some("{\"bar\": 2, \"foo\": 1}")
    );
    // Embedded values are converted with to_json semantics.
    assert_eq!(
        one(&e, "SELECT json_build_object('q', 'a\"b\\c')").as_deref(),
        Some("{\"q\" : \"a\\\"b\\\\c\"}")
    );
    // Odd number of arguments is refused, never silently dropped.
    assert!(err(&e, "SELECT json_build_object('a')").contains("even number"));
}

#[test]
fn json_extraction_operators_and_functions() {
    let e = Engine::in_memory();
    // Operators work on TEXT containing JSON (no json column type needed).
    let doc = "'{\"b\":2,\"a\":[10,20],\"s\":\"caf\\u00e9\"}'";
    assert_eq!(
        one(&e, &format!("SELECT {doc} -> 'a'")),
        Some("[10, 20]".into())
    );
    assert_eq!(
        one(&e, &format!("SELECT {doc} -> 'a' ->> 0")),
        Some("10".into())
    );
    assert_eq!(
        one(&e, &format!("SELECT {doc} ->> 's'")),
        Some("caf\u{e9}".into())
    );
    assert_eq!(one(&e, &format!("SELECT {doc} -> 'missing'")), None);
    assert_eq!(
        one(&e, &format!("SELECT json_extract_path({doc}, 'a', '1')")),
        Some("20".into())
    );
    assert_eq!(
        one(&e, &format!("SELECT json_extract_path_text({doc}, 's')")),
        Some("caf\u{e9}".into())
    );
    assert!(err(&e, "SELECT '{bad json}' -> 'a'").contains("invalid input syntax for type json"));
}

#[test]
fn json_cast_and_jsonb_canonical() {
    let e = Engine::in_memory();
    // json preserves the input text exactly; jsonb canonicalises it.
    assert_eq!(
        one(&e, "SELECT '{ \"b\" : 2, \"a\" : 1 }'::json").as_deref(),
        Some("{ \"b\" : 2, \"a\" : 1 }")
    );
    assert_eq!(
        one(&e, "SELECT '{ \"b\" : 2, \"a\" : 1 }'::jsonb").as_deref(),
        Some("{\"a\": 1, \"b\": 2}")
    );
    assert_eq!(
        one(&e, "SELECT jsonb_agg(x) FROM (SELECT '{\"b\":2,\"a\":1}'::jsonb AS x UNION ALL SELECT '{\"c\":3}'::jsonb) q").as_deref(),
        Some("[{\"a\": 1, \"b\": 2}, {\"c\": 3}]")
    );
    assert_eq!(
        one(&e, "SELECT to_json('Fred said \"Hi.\"'::text)").as_deref(),
        Some("\"Fred said \\\"Hi.\\\"\"")
    );
    // NaN float is a NULL sentinel in this engine (so to_json yields the
    // JSON null literal); NUMERIC specials are genuine values and are
    // rendered as JSON strings, never invalid JSON numbers.
    assert_eq!(
        one(&e, "SELECT to_json('NaN'::numeric)").as_deref(),
        Some("\"NaN\"")
    );
}

#[test]
fn json_result_types_on_the_wire() {
    let e = mem_with_data();
    for (sql, expected) in [
        ("SELECT json_agg(v) FROM t", SqlType::Json),
        ("SELECT jsonb_agg(v) FROM t", SqlType::Jsonb),
        ("SELECT to_json(v) FROM t LIMIT 1", SqlType::Json),
        ("SELECT json_build_object('a', 1)", SqlType::Json),
    ] {
        match ok(&e, sql) {
            QueryResult::Rows(rs) => assert_eq!(rs.column_types[0], expected, "sql: {sql}"),
            other => panic!("expected rows for {sql}, got {other:?}"),
        }
    }
    // OIDs are exactly PostgreSQL's json (114) and jsonb (3802).
    assert_eq!(SqlType::Json.oid(), 114);
    assert_eq!(SqlType::Jsonb.oid(), 3802);
}

#[test]
fn json_agg_works_on_disk_across_partitions_and_mutations() {
    let dir = std::env::temp_dir().join(format!("esuyo-json-agg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let e = Engine::open(&dir).unwrap();
        ok(
            &e,
            "CREATE TABLE t (ts TIMESTAMP, k SYMBOL, v LONG) CLUSTER BY (k)",
        );
        ok(&e, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'a', 1)");
        ok(&e, "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'a', 2)");
        ok(&e, "INSERT INTO t VALUES ('2026-12-12 10:00:00', 'b', 3)");
        ok(&e, "SEAL TABLE t FOR DATE '2026-12-11'");
        assert_eq!(
            one(&e, "SELECT json_agg(v) FROM t").as_deref(),
            Some("[1, 2, 3]")
        );
        ok(&e, "DELETE FROM t WHERE v = 1");
        assert_eq!(
            one(&e, "SELECT json_agg(v) FROM t").as_deref(),
            Some("[2, 3]")
        );
        ok(&e, "UPDATE t SET v = 9 WHERE v = 3");
        assert_eq!(
            one(&e, "SELECT json_agg(v) FROM t").as_deref(),
            Some("[2, 9]")
        );
    }
    // Reopen (on-disk data survives) and check again.
    {
        let e = Engine::open(&dir).unwrap();
        assert_eq!(
            one(&e, "SELECT json_agg(v) FROM t").as_deref(),
            Some("[2, 9]")
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn json_agg_cancellation_token_is_honoured() {
    use esuyo_tsdb::CancelToken;
    let e = mem_with_data();
    let token = Arc::new(CancelToken::new());
    token.cancel();
    assert!(e
        .execute_with_cancel("SELECT json_agg(v) FROM t", token)
        .is_err());
}
