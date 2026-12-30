//! Table-valued functions (`generate_series` incl. timestamp spines,
//! `unnest`, `WITH ORDINALITY`), SELECT-list SRFs, correlated scalar /
//! `EXISTS` subqueries, `LATERAL`, `ANY`/`ALL` subqueries and
//! `count(DISTINCT (a, b))`.
//!
//! The randomised model tests use the dataset and expected results in
//! `sql_tvf_model_data.inc`, produced by the independent Python model
//! in `sql_tvf_model_gen.py` (seeded splitmix-style PRNG, PostgreSQL
//! three-valued-logic semantics computed outside the engine).

use esuyo_tsdb::{Engine, Error, QueryResult, SqlType, Value};

include!("sql_tvf_model_data.inc");

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn longs(rows: &[Vec<Value>]) -> Vec<i64> {
    rows.iter()
        .map(|r| match &r[0] {
            Value::Long(v) => *v,
            other => panic!("expected Long, got {other:?}"),
        })
        .collect()
}

fn ids(engine: &Engine, sql: &str) -> Vec<i64> {
    longs(&value_rows(engine, sql))
}

fn setup_model(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE trades (id LONG, ts TIMESTAMP, sym SYMBOL, qty LONG, px DOUBLE)",
    );
    ok(engine, "CREATE TABLE quotes (sym SYMBOL, bid DOUBLE)");
    ok(engine, "CREATE TABLE levels (sym SYMBOL, lvl LONG)");
    for t in TRADES {
        let sym = t
            .sym
            .map_or_else(|| "NULL".to_string(), |s| format!("'{s}'"));
        let qty = t.qty.map_or_else(|| "NULL".to_string(), |v| v.to_string());
        let px = t.px.map_or_else(|| "NULL".to_string(), |v| v.to_string());
        ok(
            engine,
            &format!(
                "INSERT INTO trades VALUES ({}, '{}', {}, {}, {})",
                t.id, t.ts, sym, qty, px
            ),
        );
    }
    for q in QUOTES {
        let sym = q
            .sym
            .map_or_else(|| "NULL".to_string(), |s| format!("'{s}'"));
        let bid = q.bid.map_or_else(|| "NULL".to_string(), |v| v.to_string());
        ok(engine, &format!("INSERT INTO quotes VALUES ({sym}, {bid})"));
    }
    for l in LEVELS {
        let sym = l
            .sym
            .map_or_else(|| "NULL".to_string(), |s| format!("'{s}'"));
        let lvl = l.lvl.map_or_else(|| "NULL".to_string(), |v| v.to_string());
        ok(engine, &format!("INSERT INTO levels VALUES ({sym}, {lvl})"));
    }
}

// ---------------------------------------------------------------------------
// generate_series / unnest basics
// ---------------------------------------------------------------------------

#[test]
fn int_series_from_select_and_steps() {
    let e = Engine::in_memory();
    assert_eq!(
        ids(&e, "SELECT r FROM generate_series(1, 5) s(r) ORDER BY r"),
        vec![1, 2, 3, 4, 5]
    );
    assert_eq!(
        ids(&e, "SELECT generate_series(1, 3) ORDER BY 1"),
        vec![1, 2, 3]
    );
    assert_eq!(
        ids(
            &e,
            "SELECT r FROM generate_series(5, 1, -2) s(r) ORDER BY r DESC"
        ),
        vec![5, 3, 1]
    );
    assert_eq!(
        ids(
            &e,
            "SELECT r FROM generate_series(1, 10, 4) s(r) ORDER BY r"
        ),
        vec![1, 5, 9]
    );
    // Wrong-direction bounds produce no rows (PostgreSQL).
    assert_eq!(
        ids(&e, "SELECT r FROM generate_series(5, 1) s(r)"),
        Vec::<i64>::new()
    );
    // Bigint overload keeps working past i32 range.
    assert_eq!(
        ids(
            &e,
            "SELECT r FROM generate_series(3000000000::bigint, 3000000002::bigint) s(r) ORDER BY r"
        ),
        vec![3_000_000_000, 3_000_000_001, 3_000_000_002]
    );
}

#[test]
fn series_refusals_are_bounded_and_typed() {
    let e = Engine::in_memory();
    // A billion-point spine is refused with the memory error, never allocated.
    let err = e
        .execute("SELECT r FROM generate_series(1, 1000000000) s(r)")
        .expect_err("billion-point spine must be refused");
    assert!(
        matches!(err, Error::ResultTooLarge(_)),
        "expected ResultTooLarge, got {err:?}"
    );
    // Extreme i64 bounds overflow-check in i128, refused the same way.
    let err = e
        .execute(
            "SELECT r FROM generate_series(-9223372036854775807 - 1, 9223372036854775807) s(r)",
        )
        .expect_err("extreme spine must be refused");
    assert!(
        matches!(err, Error::ResultTooLarge(_)),
        "expected ResultTooLarge, got {err:?}"
    );
    // Zero step is PostgreSQL's `step size must not be zero`.
    let err = e
        .execute("SELECT r FROM generate_series(1, 3, 0) s(r)")
        .expect_err("zero step must error");
    assert!(
        matches!(&err, Error::TypeError(m) if m.contains("step size must not be zero")),
        "expected step-size TypeError, got {err:?}"
    );
    let err = e
        .execute(
            "SELECT r FROM generate_series('2026-01-01'::timestamp, '2026-01-03'::timestamp, '0 seconds'::interval) s(r)",
        )
        .expect_err("zero timestamp step must error");
    assert!(
        matches!(&err, Error::TypeError(m) if m.contains("step size must not be zero")),
        "expected step-size TypeError, got {err:?}"
    );
    // NULL bound: zero rows, not an error.
    assert_eq!(
        ids(&e, "SELECT r FROM generate_series(NULL::integer, 3) s(r)"),
        Vec::<i64>::new()
    );
    assert_eq!(
        ids(
            &e,
            "SELECT r FROM generate_series('2026-01-01'::timestamp, NULL, '1 day'::interval) s(r)"
        ),
        Vec::<i64>::new()
    );
}

#[test]
fn timestamp_series_spines() {
    let e = Engine::in_memory();
    let rows = text_rows(
        &e,
        "SELECT r FROM generate_series('2026-12-10 00:00:00'::timestamp, \
         '2026-12-10 03:00:00'::timestamp, '1 hour'::interval) s(r) ORDER BY r",
    );
    let got: Vec<Option<String>> = rows.into_iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        got,
        vec![
            Some("2026-12-10 00:00:00".to_string()),
            Some("2026-12-10 01:00:00".to_string()),
            Some("2026-12-10 02:00:00".to_string()),
            Some("2026-12-10 03:00:00".to_string()),
        ]
    );
    // PostgreSQL calendar addition is iterative: Jan 31 + 1mo = Feb 29
    // (2024 is a leap year), +1mo again = Mar 29, then Apr 29.
    let rows = text_rows(
        &e,
        "SELECT r FROM generate_series('2024-01-31'::timestamp, '2024-04-30'::timestamp, \
         '1 month'::interval) s(r) ORDER BY r",
    );
    let got: Vec<String> = rows.iter().map(|r| r[0].clone().expect("ts")).collect();
    assert_eq!(
        got,
        vec![
            "2024-01-31 00:00:00",
            "2024-02-29 00:00:00",
            "2024-03-29 00:00:00",
            "2024-04-29 00:00:00",
        ]
    );
    // Date bounds resolve to the timestamptz overload in
    // PostgreSQL (date -> timestamptz preferred; PG 18.7 oracle:
    // `2024-01-15 00:00:00+05:30` under Asia/Kolkata). Was plain
    // `2026-12-10 00:00:00`: the pre-fix series treated DATE
    // bounds as plain timestamps (#638 class).
    let rows = text_rows(
        &e,
        "SELECT r FROM generate_series(DATE '2026-12-10', DATE '2026-12-12', INTERVAL '1 day') s(r) ORDER BY r",
    );
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][0].as_deref(), Some("2026-12-10 00:00:00+00"));
    // Descending timestamp spine.
    let rows = text_rows(
        &e,
        "SELECT r FROM generate_series('2026-12-10 03:00:00'::timestamp, \
         '2026-12-10 00:00:00'::timestamp, '-1 hour'::interval) s(r) ORDER BY r DESC",
    );
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0][0].as_deref(), Some("2026-12-10 03:00:00"));
}

#[test]
fn spine_left_join_finds_gaps() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE ev (ts TIMESTAMP, v LONG)");
    ok(&e, "INSERT INTO ev VALUES ('2026-12-10 00:00:00', 10)");
    ok(&e, "INSERT INTO ev VALUES ('2026-12-10 02:00:00', 20)");
    let rows = text_rows(
        &e,
        "SELECT s.ts, e.v FROM generate_series('2026-12-10 00:00:00'::timestamp, \
         '2026-12-10 03:00:00'::timestamp, '1 hour'::interval) AS s(ts) \
         LEFT JOIN ev e ON e.ts = s.ts ORDER BY s.ts",
    );
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0][1].as_deref(), Some("10"));
    assert_eq!(rows[1][1], None, "01:00 gap must be NULL");
    assert_eq!(rows[2][1].as_deref(), Some("20"));
    assert_eq!(rows[3][1], None, "03:00 gap must be NULL");
}

#[test]
fn ordinality_and_unnest() {
    let e = Engine::in_memory();
    let rows = value_rows(
        &e,
        "SELECT g, ord FROM generate_series(10, 12) WITH ORDINALITY AS t(g, ord) ORDER BY ord",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Long(10), Value::Long(1)],
            vec![Value::Long(11), Value::Long(2)],
            vec![Value::Long(12), Value::Long(3)],
        ]
    );
    assert_eq!(
        ids(
            &e,
            "SELECT u FROM unnest(ARRAY[1, 2, 3]) AS t(u) ORDER BY u"
        ),
        vec![1, 2, 3]
    );
    // Multi-array unnest pads shorter arrays with NULL (PostgreSQL).
    let rows = text_rows(
        &e,
        "SELECT a, b FROM unnest(ARRAY[1, 2, 3], ARRAY['x', 'y']) AS t(a, b) ORDER BY a",
    );
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2][0].as_deref(), Some("3"));
    assert_eq!(rows[2][1], None, "shorter array pads with NULL");
    // Empty typed array: zero rows.
    assert_eq!(
        ids(&e, "SELECT u FROM unnest(ARRAY[]::integer[]) AS t(u)"),
        Vec::<i64>::new()
    );
    // SELECT-list unnest (single SRF).
    let rows = text_rows(&e, "SELECT unnest(ARRAY['a', 'b']) ORDER BY 1");
    assert_eq!(rows.len(), 2);
}

#[test]
fn multiple_select_list_srfs_are_refused() {
    let e = Engine::in_memory();
    let err = e
        .execute("SELECT generate_series(1, 2), generate_series(1, 2)")
        .expect_err("two constant SRFs must be refused, not cross-joined");
    assert!(
        matches!(err, Error::Unsupported(_)),
        "expected Unsupported, got {err:?}"
    );
}

#[test]
fn params_and_describe_types() {
    let e = Engine::in_memory();
    // Extended-protocol style parameters fold to constants before planning.
    match e
        .execute_params_typed(
            "SELECT r FROM generate_series($1, $2) s(r) ORDER BY r",
            &[Value::Long(2), Value::Long(4)],
            &[],
        )
        .expect("param series")
    {
        QueryResult::Rows(rs) => {
            let got: Vec<i64> = rs
                .rows()
                .iter()
                .map(|r| match &r[0] {
                    Value::Long(v) => *v,
                    other => panic!("{other:?}"),
                })
                .collect();
            assert_eq!(got, vec![2, 3, 4]);
        }
        other => panic!("{other:?}"),
    }
    // Describe: integer literals type as INTEGER (OID 23 / SqlType::Int),
    // ::bigint as Long, timestamp spines as Timestamp, ordinality as Long.
    let p = e
        .prepare("SELECT r FROM generate_series(1, 3) s(r)")
        .expect("prepare int series");
    assert_eq!(p.result_columns[0].ty, SqlType::Int, "int series describe");
    let p = e
        .prepare("SELECT r FROM generate_series(1::bigint, 3::bigint) s(r)")
        .expect("prepare bigint series");
    assert_eq!(p.result_columns[0].ty, SqlType::Long, "bigint describe");
    let p = e
        .prepare(
            "SELECT r FROM generate_series('2026-01-01'::timestamp, '2026-01-02'::timestamp, '1 day'::interval) s(r)",
        )
        .expect("prepare ts series");
    assert_eq!(p.result_columns[0].ty, SqlType::Timestamp, "ts describe");
    let p = e
        .prepare("SELECT ord FROM generate_series(1, 3) WITH ORDINALITY AS t(g, ord)")
        .expect("prepare ordinality");
    assert_eq!(p.result_columns[0].ty, SqlType::Long, "ordinality describe");
    let p = e
        .prepare("SELECT u FROM unnest(ARRAY[]::text[]) AS t(u)")
        .expect("prepare empty text unnest");
    assert_eq!(
        p.result_columns[0].ty,
        SqlType::Text,
        "text unnest describe"
    );
    let p = e
        .prepare("SELECT r FROM generate_series(NULL::integer, 3) s(r)")
        .expect("prepare null-bound series");
    assert_eq!(p.result_columns[0].ty, SqlType::Int, "null-bound describe");
}

#[test]
fn lateral_constant_tvf_cross_joins() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE small (id LONG)");
    ok(&e, "INSERT INTO small VALUES (1), (2)");
    let rows = value_rows(
        &e,
        "SELECT t.id, s.r FROM small t CROSS JOIN LATERAL generate_series(1, 2) AS s(r) \
         ORDER BY t.id, s.r",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Long(1), Value::Long(1)],
            vec![Value::Long(1), Value::Long(2)],
            vec![Value::Long(2), Value::Long(1)],
            vec![Value::Long(2), Value::Long(2)],
        ]
    );
}

// ---------------------------------------------------------------------------
// Correlated subqueries / ANY-ALL against the independent model
// ---------------------------------------------------------------------------

#[test]
fn correlated_subqueries_match_model() {
    let e = Engine::in_memory();
    setup_model(&e);

    // Correlated scalar aggregate (max bid per symbol; NULL when none).
    let rows = value_rows(
        &e,
        "SELECT t.id, (SELECT max(q.bid) FROM quotes q WHERE q.sym = t.sym) \
         FROM trades t ORDER BY t.id",
    );
    assert_eq!(rows.len(), TRADES.len());
    for (row, exp) in rows.iter().zip(EXP_SCALAR_MAX.iter()) {
        let got = match &row[1] {
            Value::Null => None,
            Value::Float(v) => Some(*v),
            other => panic!("expected Float/Null, got {other:?}"),
        };
        assert_eq!(
            &got,
            exp,
            "scalar max for trade {}",
            row[0].to_text().unwrap_or_default()
        );
    }

    // Correlated count coalesces to 0 on the empty set.
    let rows = value_rows(
        &e,
        "SELECT t.id, (SELECT count(*) FROM quotes q WHERE q.sym = t.sym) \
         FROM trades t ORDER BY t.id",
    );
    assert_eq!(rows.len(), TRADES.len());
    for (row, t) in rows.iter().zip(TRADES.iter()) {
        let exp: i64 = QUOTES
            .iter()
            .filter(|q| q.sym.is_some() && t.sym.is_some() && q.sym == t.sym)
            .count() as i64;
        assert_eq!(row[1], Value::Long(exp), "count for trade {}", t.id);
    }

    // EXISTS / NOT EXISTS.
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM trades t WHERE EXISTS \
             (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.bid > 100.0) ORDER BY t.id"
        ),
        EXP_EXISTS.to_vec()
    );
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM trades t WHERE NOT EXISTS \
             (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.bid > 100.0) ORDER BY t.id"
        ),
        EXP_NOT_EXISTS.to_vec()
    );

    // Correlated IN / NOT IN (three-valued NULL semantics).
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM trades t WHERE t.qty IN \
             (SELECT l.lvl FROM levels l WHERE l.sym = t.sym) ORDER BY t.id"
        ),
        EXP_IN.to_vec()
    );
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM trades t WHERE t.qty NOT IN \
             (SELECT l.lvl FROM levels l WHERE l.sym = t.sym) ORDER BY t.id"
        ),
        EXP_NOT_IN.to_vec()
    );
    // = ANY / <> ALL in WHERE are the same membership tests.
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM trades t WHERE t.qty = ANY \
             (SELECT l.lvl FROM levels l WHERE l.sym = t.sym) ORDER BY t.id"
        ),
        EXP_IN.to_vec()
    );
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM trades t WHERE t.qty <> ALL \
             (SELECT l.lvl FROM levels l WHERE l.sym = t.sym) ORDER BY t.id"
        ),
        EXP_NOT_IN.to_vec()
    );

    // Correlated ordering ALL / ANY in WHERE.
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM trades t WHERE t.qty > ALL \
             (SELECT l.lvl FROM levels l WHERE l.sym = t.sym) ORDER BY t.id"
        ),
        EXP_GT_ALL.to_vec()
    );
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM trades t WHERE t.qty < ANY \
             (SELECT l.lvl FROM levels l WHERE l.sym = t.sym) ORDER BY t.id"
        ),
        EXP_LT_ANY.to_vec()
    );

    // Correlated ANY/ALL in the SELECT list (incl. = ALL and <> ANY,
    // which min/max summaries decide exactly).
    let rows = value_rows(
        &e,
        "SELECT t.id, t.qty > ANY (SELECT l.lvl FROM levels l WHERE l.sym = t.sym) \
         FROM trades t ORDER BY t.id",
    );
    for (row, exp) in rows.iter().zip(EXP_GT_ANY_PROJ.iter()) {
        assert_eq!(
            &row[1],
            &exp.map(Value::Bool).unwrap_or(Value::Null),
            "qty > ANY"
        );
    }
    let rows = value_rows(
        &e,
        "SELECT t.id, t.qty = ALL (SELECT l.lvl FROM levels l WHERE l.sym = t.sym) \
         FROM trades t ORDER BY t.id",
    );
    for (row, exp) in rows.iter().zip(EXP_EQ_ALL_PROJ.iter()) {
        assert_eq!(
            &row[1],
            &exp.map(Value::Bool).unwrap_or(Value::Null),
            "qty = ALL"
        );
    }
    let rows = value_rows(
        &e,
        "SELECT t.id, t.qty <> ANY (SELECT l.lvl FROM levels l WHERE l.sym = t.sym) \
         FROM trades t ORDER BY t.id",
    );
    for (row, exp) in rows.iter().zip(EXP_NE_ANY_PROJ.iter()) {
        assert_eq!(
            &row[1],
            &exp.map(Value::Bool).unwrap_or(Value::Null),
            "qty <> ANY"
        );
    }

    // Uncorrelated ANY / IN.
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM trades t WHERE t.qty > ANY (SELECT lvl FROM levels) ORDER BY t.id"
        ),
        EXP_UNCORR_GT_ANY.to_vec()
    );
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM trades t WHERE t.qty = ANY (SELECT lvl FROM levels) ORDER BY t.id"
        ),
        EXP_UNCORR_IN.to_vec()
    );
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM trades t WHERE t.qty <> ALL (SELECT lvl FROM levels) ORDER BY t.id"
        ),
        EXP_UNCORR_NOT_IN.to_vec()
    );
}

#[test]
fn count_distinct_tuple_matches_model_and_hand_cases() {
    let e = Engine::in_memory();
    setup_model(&e);
    assert_eq!(
        value_rows(&e, "SELECT count(DISTINCT (sym, qty)) FROM trades"),
        vec![vec![Value::Long(EXP_COUNT_DISTINCT_TUPLE)]]
    );
    assert_eq!(
        value_rows(
            &e,
            "SELECT count(DISTINCT (sym, px)) FROM trades WHERE qty > 5"
        ),
        vec![vec![Value::Long(EXP_COUNT_DISTINCT_TUPLE_FILTERED)]]
    );

    // Hand case: duplicates collapse, one-NULL tuples count, the
    // all-NULL tuple does not.
    let e2 = Engine::in_memory();
    ok(&e2, "CREATE TABLE p (a LONG, b TEXT)");
    ok(
        &e2,
        "INSERT INTO p VALUES (1, 'x'), (1, 'x'), (1, NULL), (NULL, 'x'), (NULL, NULL), (2, 'x')",
    );
    assert_eq!(
        value_rows(&e2, "SELECT count(DISTINCT (a, b)) FROM p"),
        vec![vec![Value::Long(4)]]
    );
    // FILTER restricts the counted rows.
    assert_eq!(
        value_rows(
            &e2,
            "SELECT count(DISTINCT (a, b)) FILTER (WHERE a > 1) FROM p"
        ),
        vec![vec![Value::Long(1)]]
    );
    // Works in HAVING too.
    assert_eq!(
        value_rows(
            &e2,
            "SELECT count(*) FROM p HAVING count(DISTINCT (a, b)) > 3"
        ),
        vec![vec![Value::Long(6)]]
    );
    // Empty input still yields one aggregate row with 0.
    ok(&e2, "CREATE TABLE empty_p (a LONG, b LONG)");
    assert_eq!(
        value_rows(&e2, "SELECT count(DISTINCT (a, b)) FROM empty_p"),
        vec![vec![Value::Long(0)]]
    );
    // Grouped tuple-distinct stays refused (never a whole-table count).
    let err = e2
        .execute("SELECT a, count(DISTINCT (a, b)) FROM p GROUP BY a")
        .expect_err("grouped count(DISTINCT tuple) must be refused");
    assert!(
        matches!(err, Error::Unsupported(_)),
        "expected Unsupported, got {err:?}"
    );
}

#[test]
fn refused_correlated_shapes_stay_errors() {
    let e = Engine::in_memory();
    setup_model(&e);
    // Non-aggregate correlated scalar subquery: PostgreSQL raises a
    // cardinality error (21000) on multiple rows; decorrelation
    // reproduces it exactly (see `plan_scalar_cardinality`).
    let err = e
        .execute("SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym) FROM trades t")
        .expect_err("non-aggregate correlated scalar must raise cardinality error");
    assert!(
        matches!(&err, Error::TypeError(m) if m.contains("more than one row returned by a subquery")),
        "expected cardinality TypeError, got {err:?}"
    );
    // Correlated = ANY in the projection is supported (exact
    // three-valued membership via per-key joins); covered by
    // `related_in_truth_table` / `correlated_in_projection_values`.
    // Row-dependent SRF arguments are not expanded.
    let err = e
        .execute("SELECT generate_series(1, qty) FROM trades t")
        .expect_err("column-dependent SRF must be refused");
    assert!(
        matches!(err, Error::Unsupported(_)),
        "expected Unsupported, got {err:?}"
    );
}

#[test]
fn srf_positions_and_empty_spines() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE small (id LONG)");
    ok(&e, "INSERT INTO small VALUES (1), (2)");
    // A single constant SRF expands per row alongside table columns.
    let rows = value_rows(
        &e,
        "SELECT id, generate_series(1, 2) AS r FROM small ORDER BY id, r",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Long(1), Value::Long(1)],
            vec![Value::Long(1), Value::Long(2)],
            vec![Value::Long(2), Value::Long(1)],
            vec![Value::Long(2), Value::Long(2)],
        ]
    );
    // SRF inside a larger expression.
    assert_eq!(
        ids(&e, "SELECT generate_series(1, 3) + 10 ORDER BY 1"),
        vec![11, 12, 13]
    );
    // Empty SRF in the SELECT list yields no rows.
    assert_eq!(ids(&e, "SELECT generate_series(5, 1)"), Vec::<i64>::new());
    // LIMIT applies after expansion.
    assert_eq!(
        ids(
            &e,
            "SELECT r FROM generate_series(1, 100) s(r) ORDER BY r DESC LIMIT 3"
        ),
        vec![100, 99, 98]
    );
    // Series inside a derived table, and in INSERT .. SELECT.
    assert_eq!(
        ids(
            &e,
            "SELECT r FROM (SELECT r FROM generate_series(1, 3) s(r)) sub ORDER BY r"
        ),
        vec![1, 2, 3]
    );
    ok(&e, "CREATE TABLE dst (n LONG)");
    ok(
        &e,
        "INSERT INTO dst SELECT r FROM generate_series(1, 3) s(r)",
    );
    assert_eq!(
        value_rows(&e, "SELECT count(*) FROM dst"),
        vec![vec![Value::Long(3)]]
    );
    assert_eq!(
        text_rows(&e, "SELECT sum(n) FROM dst"),
        vec![vec![Some("6".to_string())]]
    );
    // Two-argument timestamp form is refused (PostgreSQL requires a step).
    let err = e
        .execute(
            "SELECT r FROM generate_series('2026-01-01'::timestamp, '2026-01-03'::timestamp) s(r)",
        )
        .expect_err("2-arg timestamp series must be refused");
    assert!(
        matches!(err, Error::Unsupported(_)),
        "expected Unsupported, got {err:?}"
    );
    // Ordinality over an empty series: zero rows, no panic.
    assert_eq!(
        ids(
            &e,
            "SELECT g FROM generate_series(5, 1) WITH ORDINALITY AS t(g, ord)"
        ),
        Vec::<i64>::new()
    );
    // unnest WITH ORDINALITY.
    let rows = value_rows(
        &e,
        "SELECT u, ord FROM unnest(ARRAY['a', 'b']) WITH ORDINALITY AS t(u, ord) \
         ORDER BY ord",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Text("a".to_string()), Value::Long(1)],
            vec![Value::Text("b".to_string()), Value::Long(2)],
        ]
    );
}

#[test]
fn correlated_in_where_and_projection_positions() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (id LONG, sym SYMBOL, qty LONG)");
    ok(&e, "CREATE TABLE q (sym SYMBOL, bid DOUBLE)");
    ok(
        &e,
        "INSERT INTO t VALUES (1, 'AAPL', 5), (2, 'MSFT', 1), (3, 'GOOG', 9)",
    );
    ok(
        &e,
        "INSERT INTO q VALUES ('AAPL', 10.0), ('AAPL', 20.0), ('MSFT', 3.0)",
    );
    // Scalar aggregate subquery in WHERE.
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM t WHERE (SELECT count(*) FROM q WHERE q.sym = t.sym) > 1 \
             ORDER BY t.id"
        ),
        vec![1]
    );
    // EXISTS in the SELECT list.
    let rows = value_rows(
        &e,
        "SELECT t.id, EXISTS (SELECT 1 FROM q WHERE q.sym = t.sym) AS ex \
         FROM t ORDER BY t.id",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Long(1), Value::Bool(true)],
            vec![Value::Long(2), Value::Bool(true)],
            vec![Value::Long(3), Value::Bool(false)],
        ]
    );
    // EXISTS with an outer-only conjunct (t.qty > 1 keeps only id 1).
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM t WHERE EXISTS \
             (SELECT 1 FROM q WHERE q.sym = t.sym AND t.qty > 1) ORDER BY t.id"
        ),
        vec![1]
    );
    // Scalar max in WHERE.
    assert_eq!(
        ids(
            &e,
            "SELECT t.id FROM t WHERE (SELECT max(q.bid) FROM q WHERE q.sym = t.sym) > 15.0 \
             ORDER BY t.id"
        ),
        vec![1]
    );
}

#[test]
fn count_distinct_three_tuple() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE p (a LONG, b LONG, c LONG)");
    ok(
        &e,
        "INSERT INTO p VALUES (1, 2, 3), (1, 2, 3), (1, 2, NULL), (NULL, NULL, NULL), (NULL, NULL, 4)",
    );
    assert_eq!(
        value_rows(&e, "SELECT count(DISTINCT (a, b, c)) FROM p"),
        vec![vec![Value::Long(3)]],
        "(1,2,3), (1,2,NULL), (NULL,NULL,4); all-NULL skipped"
    );
}

#[test]
fn disk_engine_spine_correlated_and_distinct() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let e = Engine::open(dir.path()).expect("open disk engine");
        ok(&e, "CREATE TABLE ev (ts TIMESTAMP, sym SYMBOL, qty LONG)");
        ok(
            &e,
            "INSERT INTO ev VALUES ('2026-12-10 00:00:00', 'AAPL', 5)",
        );
        ok(
            &e,
            "INSERT INTO ev VALUES ('2026-12-10 01:00:00', 'AAPL', 5)",
        );
        ok(
            &e,
            "INSERT INTO ev VALUES ('2026-12-11 00:00:00', 'MSFT', NULL)",
        );
        ok(
            &e,
            "INSERT INTO ev VALUES ('2026-12-11 01:00:00', NULL, NULL)",
        );
        assert_eq!(
            value_rows(&e, "SELECT count(DISTINCT (sym, qty)) FROM ev"),
            vec![vec![Value::Long(2)]],
            "(AAPL,5), (MSFT,NULL); all-NULL tuple skipped"
        );
        let rows = value_rows(
            &e,
            "SELECT count(*) FROM generate_series('2026-12-10 00:00:00'::timestamp, \
             '2026-12-11 01:00:00'::timestamp, '1 hour'::interval) AS s(ts) \
             LEFT JOIN ev ON ev.ts = s.ts",
        );
        assert_eq!(rows, vec![vec![Value::Long(26)]], "26 hourly spine points");
        let rows = value_rows(
            &e,
            "SELECT x.qty FROM ev x WHERE EXISTS (SELECT 1 FROM ev y WHERE y.sym = x.sym AND y.qty = 5) \
             ORDER BY x.ts",
        );
        assert_eq!(
            rows,
            vec![vec![Value::Long(5)], vec![Value::Long(5)]],
            "only the two AAPL rows exist"
        );
    }
    // Reopen: results identical after restart.
    let e = Engine::open(dir.path()).expect("reopen disk engine");
    assert_eq!(
        value_rows(&e, "SELECT count(DISTINCT (sym, qty)) FROM ev"),
        vec![vec![Value::Long(2)]]
    );
    // Deleting the matching rows changes the decorrelated result.
    ok(&e, "DELETE FROM ev WHERE sym = 'AAPL'");
    assert_eq!(
        value_rows(
            &e,
            "SELECT count(*) FROM ev x WHERE EXISTS \
             (SELECT 1 FROM ev y WHERE y.sym = x.sym AND y.qty = 5)"
        ),
        vec![vec![Value::Long(0)]]
    );
}

// ---------------------------------------------------------------------------
// F1: exact three-valued truth table for IN / NOT IN / ANY / ALL
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Tri {
    T,
    F,
    N,
}

fn tri_not(t: Tri) -> Tri {
    match t {
        Tri::T => Tri::F,
        Tri::F => Tri::T,
        Tri::N => Tri::N,
    }
}

fn tri_cmp(op: &str, left: Option<i64>, elem: Option<i64>) -> Tri {
    let (Some(l), Some(r)) = (left, elem) else {
        return Tri::N;
    };
    let b = match op {
        "=" => l == r,
        "<>" => l != r,
        ">" => l > r,
        "<" => l < r,
        ">=" => l >= r,
        "<=" => l <= r,
        _ => unreachable!(),
    };
    if b {
        Tri::T
    } else {
        Tri::F
    }
}

/// PostgreSQL quantified comparison: ANY is FALSE on the empty set,
/// ALL is TRUE on the empty set, before the left operand matters.
fn tri_quantified(op: &str, any: bool, left: Option<i64>, set: &[Option<i64>]) -> Tri {
    let mut saw_null = false;
    if any {
        for e in set {
            match tri_cmp(op, left, *e) {
                Tri::T => return Tri::T,
                Tri::N => saw_null = true,
                Tri::F => {}
            }
        }
        if saw_null {
            Tri::N
        } else {
            Tri::F
        }
    } else {
        for e in set {
            match tri_cmp(op, left, *e) {
                Tri::F => return Tri::F,
                Tri::N => saw_null = true,
                Tri::T => {}
            }
        }
        if saw_null {
            Tri::N
        } else {
            Tri::T
        }
    }
}

#[derive(Clone, Copy)]
enum Form {
    In,
    NotIn,
    Any(&'static str),
    All(&'static str),
}

fn form_sql(form: Form, left_sql: &str, subquery_sql: &str) -> String {
    match form {
        Form::In => format!("{left_sql} IN ({subquery_sql})"),
        Form::NotIn => format!("{left_sql} NOT IN ({subquery_sql})"),
        Form::Any(op) => format!("{left_sql} {op} ANY ({subquery_sql})"),
        Form::All(op) => format!("{left_sql} {op} ALL ({subquery_sql})"),
    }
}

fn form_expected(form: Form, left: Option<i64>, set: &[Option<i64>]) -> Tri {
    match form {
        Form::In => tri_quantified("=", true, left, set),
        Form::NotIn => tri_not(tri_quantified("=", true, left, set)),
        Form::Any(op) => tri_quantified(op, true, left, set),
        Form::All(op) => tri_quantified(op, false, left, set),
    }
}

fn tri_value(t: Tri) -> Value {
    match t {
        Tri::T => Value::Bool(true),
        Tri::F => Value::Bool(false),
        Tri::N => Value::Null,
    }
}

fn case_code(t: Tri) -> i64 {
    match t {
        Tri::T => 1,
        Tri::F => 0,
        Tri::N => 2,
    }
}

#[test]
fn in_any_all_truth_table() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE o (id LONG, v LONG)");
    ok(&e, "INSERT INTO o VALUES (1, NULL), (2, 1), (3, 5)");
    ok(&e, "CREATE TABLE s (v LONG)");
    ok(&e, "CREATE TABLE s2 (k LONG, v LONG)");
    let lefts: [Option<i64>; 3] = [None, Some(1), Some(5)];
    let left_sqls = ["NULL", "1", "5"];
    let sets: &[&[Option<i64>]] = &[
        &[],
        &[None],
        &[Some(1)],
        &[Some(5)],
        &[Some(1), None],
        &[Some(9)],
        &[Some(1), Some(9)],
    ];
    let forms = [
        Form::In,
        Form::NotIn,
        Form::Any("="),
        Form::Any("<>"),
        Form::Any(">"),
        Form::Any("<"),
        Form::Any(">="),
        Form::Any("<="),
        Form::All("="),
        Form::All("<>"),
        Form::All(">"),
        Form::All("<"),
        Form::All(">="),
        Form::All("<="),
    ];
    for set in sets {
        ok(&e, "DELETE FROM s");
        ok(&e, "DELETE FROM s2");
        for v in *set {
            let vs = v.map_or_else(|| "NULL".to_string(), |n| n.to_string());
            ok(&e, &format!("INSERT INTO s VALUES ({vs})"));
            for k in 1..=3_i64 {
                ok(&e, &format!("INSERT INTO s2 VALUES ({k}, {vs})"));
            }
        }
        for (left, left_sql) in lefts.iter().zip(left_sqls.iter()) {
            for form in forms {
                for negated in [false, true] {
                    let raw = form_expected(form, *left, set);
                    let exp = if negated { tri_not(raw) } else { raw };
                    let wrap = |sql: String| {
                        if negated {
                            format!("NOT ({sql})")
                        } else {
                            sql
                        }
                    };
                    // Uncorrelated: SELECT list value.
                    let expr = wrap(form_sql(form, left_sql, "SELECT v FROM s"));
                    let rows = value_rows(&e, &format!("SELECT {expr}"));
                    assert_eq!(rows, vec![vec![tri_value(exp)]], "uncorr select {expr}");
                    // Uncorrelated: CASE distinguishes T/F/N.
                    let rows = value_rows(
                        &e,
                        &format!(
                            "SELECT CASE WHEN {expr} THEN 1 WHEN NOT ({expr}) THEN 0 ELSE 2 END"
                        ),
                    );
                    assert_eq!(
                        rows,
                        vec![vec![Value::Long(case_code(exp))]],
                        "uncorr case {expr}"
                    );
                    // Uncorrelated: WHERE keeps the row iff TRUE.
                    let rows = value_rows(&e, &format!("SELECT 1 WHERE {expr}"));
                    let want: Vec<Vec<Value>> = if exp == Tri::T {
                        vec![vec![Value::Long(1)]]
                    } else {
                        Vec::new()
                    };
                    assert_eq!(rows, want, "uncorr where {expr}");
                    // Uncorrelated: HAVING.
                    let rows = value_rows(&e, &format!("SELECT count(*) FROM o HAVING {expr}"));
                    let want: Vec<Vec<Value>> = if exp == Tri::T {
                        vec![vec![Value::Long(3)]]
                    } else {
                        Vec::new()
                    };
                    assert_eq!(rows, want, "uncorr having {expr}");
                }
            }
        }
        // Correlated: outer rows carry lefts [NULL, 1, 5] in id order.
        for form in forms {
            for negated in [false, true] {
                let wrap = |sql: String| {
                    if negated {
                        format!("NOT ({sql})")
                    } else {
                        sql
                    }
                };
                let expr = wrap(form_sql(form, "o.v", "SELECT v FROM s2 WHERE s2.k = o.id"));
                // SELECT list + CASE.
                let rows = value_rows(
                    &e,
                    &format!(
                        "SELECT o.id, {expr}, CASE WHEN {expr} THEN 1 WHEN NOT ({expr}) THEN 0 ELSE 2 END \
                         FROM o ORDER BY o.id"
                    ),
                );
                assert_eq!(rows.len(), 3, "corr rows {expr}");
                for (row, left) in rows.iter().zip(lefts.iter()) {
                    let raw = form_expected(form, *left, set);
                    let exp = if negated { tri_not(raw) } else { raw };
                    assert_eq!(
                        row[1],
                        tri_value(exp),
                        "corr select {expr} left={left:?} set={set:?}"
                    );
                    assert_eq!(
                        row[2],
                        Value::Long(case_code(exp)),
                        "corr case {expr} left={left:?} set={set:?}"
                    );
                }
                // WHERE.
                let got = ids(
                    &e,
                    &format!("SELECT o.id FROM o WHERE {expr} ORDER BY o.id"),
                );
                let want: Vec<i64> = lefts
                    .iter()
                    .enumerate()
                    .filter_map(|(i, l)| {
                        let raw = form_expected(form, *l, set);
                        let exp = if negated { tri_not(raw) } else { raw };
                        (exp == Tri::T).then_some(i as i64 + 1)
                    })
                    .collect();
                assert_eq!(got, want, "corr where {expr} set={set:?}");
            }
        }
    }
}

#[test]
fn correlated_in_projection_values() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (id LONG, sym SYMBOL, qty LONG)");
    ok(&e, "CREATE TABLE l (sym SYMBOL, lvl LONG)");
    ok(
        &e,
        "INSERT INTO t VALUES (1, 'A', 5), (2, 'B', NULL), (3, 'C', 1), (4, 'D', 7)",
    );
    ok(
        &e,
        "INSERT INTO l VALUES ('A', 5), ('A', NULL), ('C', 1), ('C', 9)",
    );
    // A: [5,NULL] -> eqANY= T, <>ALL = NOT IN = F (match found)
    // B: [] -> eqANY = F, <>ALL = T (empty-set identity, NULL left too)
    // C: [1,9] -> eqANY for qty=1 is T... qty is 1 -> T; use id4 D: [] -> F/T
    let rows = value_rows(
        &e,
        "SELECT t.id, t.qty = ANY (SELECT l.lvl FROM l WHERE l.sym = t.sym), \
         t.qty NOT IN (SELECT l.lvl FROM l WHERE l.sym = t.sym) FROM t ORDER BY t.id",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Long(1), Value::Bool(true), Value::Bool(false)],
            vec![Value::Long(2), Value::Bool(false), Value::Bool(true)],
            vec![Value::Long(3), Value::Bool(true), Value::Bool(false)],
            vec![Value::Long(4), Value::Bool(false), Value::Bool(true)],
        ]
    );
}

// ---------------------------------------------------------------------------
// F2-F4: parameter folding in constant-required positions
// ---------------------------------------------------------------------------

#[test]
fn params_fold_in_tvf_and_subquery_positions() {
    let e = Engine::in_memory();
    let rows_of = |r: QueryResult| match r {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("{other:?}"),
    };
    // F2: step bound as an int parameter (with and without OID hint).
    let rows = rows_of(
        e.execute_params_typed(
            "SELECT r FROM generate_series(1, 9, $1) s(r) ORDER BY r",
            &[Value::Long(2)],
            &[Some(23)],
        )
        .expect("step param"),
    );
    assert_eq!(longs(&rows), vec![1, 3, 5, 7, 9]);
    let rows = rows_of(
        e.execute_params(
            "SELECT r FROM generate_series(1, 9, $1) s(r) ORDER BY r",
            &[Value::Long(3)],
        )
        .expect("step param unhinted"),
    );
    assert_eq!(longs(&rows), vec![1, 4, 7]);
    // Describe for the step-parameter form (must not trip on dummy 0).
    let p = e
        .prepare_typed("SELECT r FROM generate_series(1, 9, $1) s(r)", &[Some(23)])
        .expect("describe step param");
    assert_eq!(p.param_count, 1);
    assert_eq!(p.result_columns[0].ty, SqlType::Int);
    let p = e
        .prepare("SELECT r FROM generate_series(1, 9, $1) s(r)")
        .expect("describe step param unhinted");
    assert_eq!(p.param_count, 1);
    // F3: parameter inside an unnest ARRAY, and a whole-array parameter.
    let rows = rows_of(
        e.execute_params_typed(
            "SELECT u FROM unnest(ARRAY[1, 2, $1]) AS t(u) ORDER BY u",
            &[Value::Long(3)],
            &[Some(23)],
        )
        .expect("unnest array param"),
    );
    assert_eq!(longs(&rows), vec![1, 2, 3]);
    let rows = rows_of(
        e.execute_params_typed(
            "SELECT u FROM unnest($1) AS t(u) ORDER BY u",
            &[Value::Text("{1,2,3}".to_string())],
            &[Some(1020)],
        )
        .expect("whole-array param"),
    );
    assert_eq!(longs(&rows), vec![1, 2, 3]);
    let p = e
        .prepare_typed("SELECT u FROM unnest($1) AS t(u)", &[Some(1020)])
        .expect("describe whole-array param");
    assert_eq!(p.param_count, 1);
    assert_eq!(p.result_columns[0].ty, SqlType::Long);
    // F4: TVF parameter inside a scalar subquery and inside a CTE.
    let rows = rows_of(
        e.execute_params_typed(
            "SELECT (SELECT max(r) FROM generate_series(1, $1) s(r))",
            &[Value::Long(5)],
            &[Some(23)],
        )
        .expect("subquery series param"),
    );
    assert_eq!(rows, vec![vec![Value::Long(5)]]);
    let rows = rows_of(
        e.execute_params_typed(
            "WITH g AS (SELECT r FROM generate_series(1, $1) s(r)) SELECT max(r) FROM g",
            &[Value::Long(4)],
            &[Some(23)],
        )
        .expect("cte series param"),
    );
    assert_eq!(rows, vec![vec![Value::Long(4)]]);
    let p = e
        .prepare_typed(
            "SELECT (SELECT max(r) FROM generate_series(1, $1) s(r))",
            &[Some(23)],
        )
        .expect("describe subquery series param");
    assert_eq!(p.param_count, 1);
}

// ---------------------------------------------------------------------------
// F6: float generate_series; F5: two-level correlation
// ---------------------------------------------------------------------------

#[test]
fn float_series_and_zero_step() {
    let e = Engine::in_memory();
    let rows = value_rows(
        &e,
        "SELECT r FROM generate_series(1.0, 2.0, 0.5) s(r) ORDER BY r",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Float(1.0)],
            vec![Value::Float(1.5)],
            vec![Value::Float(2.0)],
        ]
    );
    // Wrong direction: no rows.
    assert!(value_rows(&e, "SELECT r FROM generate_series(2.0, 1.0, 0.5) s(r)").is_empty());
    // Negative step.
    let rows = value_rows(
        &e,
        "SELECT r FROM generate_series(2.0, 1.0, -0.5) s(r) ORDER BY r DESC",
    );
    assert_eq!(rows.len(), 3);
    // Zero step refused like the integer form.
    let err = e
        .execute("SELECT r FROM generate_series(1.0, 2.0, 0.0) s(r)")
        .expect_err("zero float step must error");
    assert!(
        matches!(&err, Error::TypeError(m) if m.contains("step size must not be zero")),
        "expected step-size TypeError, got {err:?}"
    );
    // Describe types the float series as FLOAT8.
    let p = e
        .prepare("SELECT r FROM generate_series(1.0, 2.0, 0.5) s(r)")
        .expect("describe float series");
    assert_eq!(p.result_columns[0].ty, SqlType::Float);
}

#[test]
fn nested_correlation_to_outermost_alias() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE ot2 (id LONG, k LONG, k2 LONG)");
    ok(&e, "CREATE TABLE it2 (id LONG, k LONG, k2 LONG, v LONG)");
    ok(
        &e,
        "INSERT INTO ot2 VALUES (1, 1, 100), (2, 1, 200), (3, 2, 300)",
    );
    ok(
        &e,
        "INSERT INTO it2 VALUES (1, 1, 100, 50), (2, 1, 200, 70), (3, 1, 999, 10)",
    );
    // Inner (j) correlates straight to the outermost alias (ot2.k2),
    // skipping the middle level (i).
    let rows = value_rows(
        &e,
        "SELECT ot2.id, (SELECT max(i.v) FROM it2 i WHERE i.k = ot2.k \
         AND i.v > (SELECT min(j.v) FROM it2 j WHERE j.k2 = ot2.k2)) \
         FROM ot2 ORDER BY ot2.id",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Long(1), Value::Long(70)],
            vec![Value::Long(2), Value::Null],
            vec![Value::Long(3), Value::Null],
        ]
    );
    // Shape the skip-level planner cannot decorrelate exactly (the
    // innermost query also references the middle alias): a clear
    // refusal naming the outer alias, never `42703 unknown column`.
    let err = e
        .execute(
            "SELECT ot2.id, (SELECT max(i.v) FROM it2 i WHERE i.k = ot2.k \
             AND i.v > (SELECT min(j.v) FROM it2 j WHERE j.k2 = ot2.k2 AND j.k = i.k)) \
             FROM ot2",
        )
        .expect_err("mid-alias-referencing skip-level shape must be refused");
    let msg = err.to_string();
    assert!(
        msg.contains("ot2") && !msg.contains("42703"),
        "refusal must name the outer alias, got: {msg}"
    );
}
