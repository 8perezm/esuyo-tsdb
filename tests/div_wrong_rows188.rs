//! Issue #188 (rescoped): when the vectorised predicate evaluation hits a
//! division by zero and the per-row fallback (`tri_eval_row`) runs, the
//! engine must never return a different row set from PostgreSQL 18.7 —
//! it must either return PostgreSQL's rows or raise 22012.
//!
//! Root cause fixed here: the fallback's `NOT` arm negated the tri-state
//! encoding (`-x` on 1=true / 0=false / -1=NULL), mapping true->NULL,
//! false->false and NULL->true. Every shape below was verified against
//! PostgreSQL 18.7 (C locale) and pristine main with the harness in
//! `jobs/sql/div-wrong-rows-188-harness/` (probe_tests.txt): main returns
//! the wrong rows on each (except the 22012 and guard shapes, which are
//! included as controls), this tree returns PostgreSQL's rows.

use esuyo_tsdb::{Engine, Error, QueryResult};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn ids(engine: &Engine, sql: &str) -> Vec<i64> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .map(|r| match &r[0] {
                esuyo_tsdb::Value::Long(v) => *v,
                other => panic!("expected integer id, got {other:?} for {sql}"),
            })
            .collect(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn fixture() -> Engine {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE p(id int, a float8, b float8)");
    ok(
        &engine,
        "INSERT INTO p VALUES (1,10,2),(2,9,0),(3,8,2),(4,6,3),(5,-7,0),(6,12,4),(7,5,5),(8,1,0)",
    );
    engine
}

/// NOT over a false operand: `-0 == 0` dropped every guarded row on main.
#[test]
fn not_over_false_operand_in_division_fallback() {
    let engine = fixture();
    assert_eq!(
        ids(
            &engine,
            "SELECT id FROM p WHERE b<>0 AND (NOT (b=0) AND a/b>1 OR false) ORDER BY id"
        ),
        vec![1, 3, 4, 6]
    );
}

/// NOT over NULL: `-(-1) == 1` kept rows on main that PostgreSQL drops.
#[test]
fn not_over_null_operand_in_division_fallback() {
    let engine = fixture();
    assert_eq!(
        ids(
            &engine,
            "SELECT id FROM p WHERE ((b=0 OR a/b IS NULL) AND NOT (NULL)) ORDER BY id"
        ),
        Vec::<i64>::new()
    );
}

/// NOT over a compound OR (De Morgan shape): main returned [] for PG's [7].
#[test]
fn not_over_compound_or_in_division_fallback() {
    let engine = fixture();
    assert_eq!(
        ids(
            &engine,
            "SELECT id FROM p WHERE b<>0 AND NOT ((a/b>1 OR b IN (2,3,4))) ORDER BY id"
        ),
        vec![7]
    );
    assert_eq!(
        ids(
            &engine,
            "SELECT id FROM p WHERE NOT ((coalesce(b,0)=0 OR a/b>1)) ORDER BY id"
        ),
        vec![7]
    );
}

/// Odd NOT parity over a division comparison: main returned [] for PG's [7].
#[test]
fn odd_not_parity_in_division_fallback() {
    let engine = fixture();
    assert_eq!(
        ids(
            &engine,
            "SELECT id FROM p WHERE b<>0 AND NOT (NOT (NOT ((a/b>1 OR false)))) ORDER BY id"
        ),
        vec![7]
    );
    assert_eq!(
        ids(
            &engine,
            "SELECT id FROM p WHERE ((b=0 OR false) OR NOT (a/b>1)) ORDER BY id"
        ),
        vec![2, 5, 7, 8]
    );
}

/// NOT over an IS [NOT] NULL test of a division.
#[test]
fn not_over_nulltest_in_division_fallback() {
    let engine = fixture();
    assert_eq!(
        ids(
            &engine,
            "SELECT id FROM p WHERE b BETWEEN 1 AND 5 AND NOT (a/b IS NULL) ORDER BY id"
        ),
        vec![1, 3, 4, 6, 7]
    );
    assert_eq!(
        ids(
            &engine,
            "SELECT id FROM p WHERE b<>0 AND NOT (a/b IS NULL) ORDER BY id"
        ),
        vec![1, 3, 4, 6, 7]
    );
}

/// NOT (guard AND division): the guarded zero-divisor rows are kept
/// (inner AND is false there, NOT false is true) exactly as PostgreSQL.
#[test]
fn not_over_guarded_and_in_division_fallback() {
    let engine = fixture();
    assert_eq!(
        ids(
            &engine,
            "SELECT id FROM p WHERE NOT (b<>0 AND a/b>1) ORDER BY id"
        ),
        vec![2, 5, 7, 8]
    );
    // Same shape through GROUP BY / HAVING-side evaluation (grouped count).
    assert_eq!(
        ids(
            &engine,
            "SELECT id FROM p WHERE (NOT (NOT (abs(b)>1))) AND (NOT (b<>0 AND a/b>1)) GROUP BY id ORDER BY id"
        ),
        vec![7]
    );
}

/// Negative control shape: an erroring operand under NOT must still raise
/// 22012 (fail closed), never return rows. PostgreSQL raises 22012 here.
#[test]
fn not_over_erroring_operand_still_raises_22012() {
    let engine = fixture();
    assert!(
        matches!(
            engine.execute("SELECT id FROM p WHERE NOT (NULL AND a/b>1) ORDER BY id"),
            Err(Error::DivisionByZero)
        ),
        "expected DivisionByZero, got {:?}",
        engine.execute("SELECT id FROM p WHERE NOT (NULL AND a/b>1) ORDER BY id")
    );
}

/// USER-GUIDE guard claim (<https://tsdb.esuyo.com/docs/reference/functions/>): `a / NULLIF(b, 0)` and
/// `CASE WHEN b <> 0 THEN ...` make the guard certain — these never raise
/// on a zero divisor and return exactly the guarded PostgreSQL rows.
#[test]
fn user_guide_nullif_and_case_guards_are_certain() {
    let engine = fixture();
    assert_eq!(
        ids(
            &engine,
            "SELECT id FROM p WHERE a / NULLIF(b, 0) > 1 ORDER BY id"
        ),
        vec![1, 3, 4, 6]
    );
    assert_eq!(
        ids(
            &engine,
            "SELECT id FROM p WHERE CASE WHEN b <> 0 THEN a / b > 1 ELSE false END ORDER BY id"
        ),
        vec![1, 3, 4, 6]
    );
}
