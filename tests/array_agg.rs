//! Array aggregates and scalar array functions over PostgreSQL array-literal
//! text. Expected strings are derived from PostgreSQL's array output rules
//! (elements quoted when empty/NULL-like/whitespace/special chars; `NULL`
//! unquoted; comma separators without spaces) independently of the engine.

use esuyo_tsdb::{Engine, QueryResult, SqlType};

fn one(e: &Engine, sql: &str) -> Option<String> {
    match e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}")) {
        QueryResult::Rows(rs) => rs
            .to_text_rows()
            .into_iter()
            .next()
            .and_then(|r| r.into_iter().next())
            .flatten(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn typed(e: &Engine, sql: &str) -> SqlType {
    match e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}")) {
        QueryResult::Rows(rs) => rs.column_types[0],
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn mem() -> Engine {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL, v LONG, s TEXT)")
        .unwrap();
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'a', 1, 'x,y')")
        .unwrap();
    e.execute("INSERT INTO t VALUES ('2026-12-11 11:00:00', 'a', 2, 'plain')")
        .unwrap();
    e.execute("INSERT INTO t VALUES ('2026-12-11 12:00:00', 'b', 2, NULL)")
        .unwrap();
    e.execute("INSERT INTO t VALUES ('2026-12-12 10:00:00', 'b', 3, 'quote\"back\\slash')")
        .unwrap();
    e
}

#[test]
fn array_agg_text_and_oids() {
    let e = mem();
    assert_eq!(
        one(&e, "SELECT array_agg(v) FROM t").as_deref(),
        Some("{1,2,2,3}")
    );
    assert_eq!(
        one(&e, "SELECT array_agg(DISTINCT v) FROM t").as_deref(),
        Some("{1,2,3}")
    );
    assert_eq!(
        one(&e, "SELECT array_agg(s) FROM t").as_deref(),
        Some("{\"x,y\",plain,NULL,\"quote\\\"back\\\\slash\"}")
    );
    assert_eq!(one(&e, "SELECT array_agg(v) FROM t WHERE v > 100"), None);
    // Correct PostgreSQL array OIDs so drivers decode to lists.
    assert_eq!(
        typed(&e, "SELECT array_agg(v) FROM t"),
        SqlType::Array(1016)
    ); // _int8
    assert_eq!(
        typed(&e, "SELECT array_agg(s) FROM t"),
        SqlType::Array(1009)
    ); // _text
    assert_eq!(SqlType::Array(1016).oid(), 1016);
}

#[test]
fn array_scalar_functions() {
    let e = Engine::in_memory();
    // Python: ', '.join(['a','b','c']) -> 'a, b, c'
    assert_eq!(
        one(&e, "SELECT array_to_string('{a,b,c}', ', ')").as_deref(),
        Some("a, b, c")
    );
    assert_eq!(
        one(&e, "SELECT array_to_string('{\"a,b\",c}', '|')").as_deref(),
        Some("a,b|c")
    );
    assert_eq!(
        one(&e, "SELECT array_to_string('{a,NULL,c}', ',', 'X')").as_deref(),
        Some("a,X,c")
    );
    assert_eq!(
        one(&e, "SELECT string_to_array('a,b,,c', ',')").as_deref(),
        Some("{a,b,\"\",c}")
    );
    assert_eq!(
        one(&e, "SELECT cardinality('{1,2,3}')").as_deref(),
        Some("3")
    );
    assert_eq!(one(&e, "SELECT cardinality('{}')").as_deref(), Some("0"));
    assert_eq!(
        one(&e, "SELECT array_length('{1,2,3}', 1)").as_deref(),
        Some("3")
    );
    assert_eq!(
        one(&e, "SELECT array_position('{a,b,c}', 'b')").as_deref(),
        Some("2")
    );
    assert_eq!(one(&e, "SELECT array_position('{a,b,c}', 'z')"), None);
    assert_eq!(
        one(&e, "SELECT array_cat('{1,2}', '{3,4}')").as_deref(),
        Some("{1,2,3,4}")
    );
    assert_eq!(
        one(&e, "SELECT array_append('{1,2}', 3)").as_deref(),
        Some("{1,2,3}")
    );
    assert_eq!(
        one(&e, "SELECT array_prepend(0, '{1,2}')").as_deref(),
        Some("{0,1,2}")
    );
    // Malformed array input is refused, not guessed.
    assert!(e
        .execute("SELECT array_to_string('not-an-array', ',')")
        .is_err());
}

#[test]
fn array_agg_null_handling_per_group() {
    let e = mem();
    let rows = match e
        .execute("SELECT k, array_agg(s) FROM t GROUP BY k ORDER BY k")
        .unwrap()
    {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("{other:?}"),
    };
    assert_eq!(rows[0][1].as_deref(), Some("{\"x,y\",plain}"));
    assert_eq!(
        rows[1][1].as_deref(),
        Some("{NULL,\"quote\\\"back\\\\slash\"}")
    );
}
