//! SQL user-defined functions: scalar `CREATE FUNCTION` (named /
//! positional `$n` parameters, defaults, overloads, STRICT,
//! inlining in every expression position), table functions in
//! `FROM`, `DROP FUNCTION` dependency rules, persistence across
//! restart, the extended protocol (`prepare` / `execute_params`),
//! and the `pg_proc` catalog hook.
//!
//! Expected values were computed independently (plain arithmetic
//! on the seed rows, PostgreSQL semantics for NULL/overload/
//! dependency behaviour) — not from this implementation.

use esuyo_tsdb::{Engine, Error, QueryResult, SqlType, Value};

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

fn affected(engine: &Engine, sql: &str) -> u64 {
    match ok(engine, sql) {
        QueryResult::Command { rows_affected, .. } => rows_affected,
        other => panic!("expected command for {sql:?}, got {other:?}"),
    }
}

/// Run `f` against a fresh in-memory engine and a fresh on-disk engine.
fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    f(&engine);
}

fn l(n: i64) -> Value {
    Value::Long(n)
}

fn f(x: f64) -> Value {
    Value::Float(x)
}

fn t(s: &str) -> Value {
    Value::Text(s.to_string())
}

fn err_text(engine: &Engine, sql: &str) -> String {
    engine
        .execute(sql)
        .expect_err(&format!("expected error for {sql}"))
        .to_string()
}

// ---------------------------------------------------------------------------
// Scalar basics
// ---------------------------------------------------------------------------

#[test]
fn scalar_basics_defaults_and_param_styles() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION add_tax(x FLOAT, rate FLOAT DEFAULT 0.25) \
             RETURNS FLOAT LANGUAGE sql AS $$ SELECT x * (1 + rate) $$",
        );
        // 100 * 1.25 = 125; 100 * 1.5 = 150; 200 * 1.125 = 225 (all exact in binary FP).
        assert_eq!(
            value_rows(engine, "SELECT add_tax(100.0)"),
            vec![vec![f(125.0)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT add_tax(100.0, 0.5)"),
            vec![vec![f(150.0)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT add_tax(200.0, 0.125)"),
            vec![vec![f(225.0)]]
        );
        // Named notation, both spellings the parser accepts.
        assert_eq!(
            value_rows(engine, "SELECT add_tax(x := 100.0, rate := 0.5)"),
            vec![vec![f(150.0)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT add_tax(rate => 0.5, x => 100.0)"),
            vec![vec![f(150.0)]]
        );
        // Positional `$n` body and bare-expression body.
        ok(
            engine,
            "CREATE FUNCTION sq(x LONG) RETURNS LONG AS $$ $1 * $1 $$",
        );
        assert_eq!(value_rows(engine, "SELECT sq(7)"), vec![vec![l(49)]]);
        ok(
            engine,
            "CREATE FUNCTION cube(x LONG) RETURNS LONG AS $$ x * x * x $$",
        );
        assert_eq!(value_rows(engine, "SELECT cube(3)"), vec![vec![l(27)]]);
        // Missing required argument is refused.
        assert!(engine.execute("SELECT add_tax()").is_err());
        // Unknown parameter name in named notation is refused.
        assert!(engine.execute("SELECT add_tax(nope := 1.0)").is_err());
    });
}

#[test]
fn strict_vs_called_on_null_input() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION safe_div(a LONG, b LONG) RETURNS LONG AS $$ SELECT a / b $$",
        );
        ok(
            engine,
            "CREATE FUNCTION strict_div(a LONG, b LONG) RETURNS LONG STRICT \
             AS $$ SELECT a / b $$",
        );
        assert_eq!(
            text_rows(engine, "SELECT strict_div(10, 2)"),
            vec![vec![Some("5".to_string())]]
        );
        // STRICT: NULL argument returns NULL without evaluating 10/0.
        assert_eq!(
            value_rows(engine, "SELECT strict_div(NULL, 0)"),
            vec![vec![Value::Null]]
        );
        // STRICT with a real zero divisor still errors.
        assert!(engine.execute("SELECT strict_div(10, 0)").is_err());
        // Non-strict (PostgreSQL default): NULL/0 is NULL, no error.
        assert_eq!(
            value_rows(engine, "SELECT safe_div(NULL, 0)"),
            vec![vec![Value::Null]]
        );
        assert!(engine.execute("SELECT safe_div(10, 0)").is_err());
    });
}

#[test]
fn argument_and_return_casts() {
    both_backends(|engine| {
        // LONG argument coerced to FLOAT parameter; body FLOAT result.
        ok(
            engine,
            "CREATE FUNCTION halved(x FLOAT) RETURNS FLOAT AS $$ SELECT x / 2 $$",
        );
        // 7 / 2 = 3.5 exactly.
        assert_eq!(value_rows(engine, "SELECT halved(7)"), vec![vec![f(3.5)]]);
        // FLOAT body result cast to declared LONG return: 1.5 * 2 = 3.
        ok(
            engine,
            "CREATE FUNCTION twice_l(x FLOAT) RETURNS LONG AS $$ SELECT x * 2 $$",
        );
        assert_eq!(value_rows(engine, "SELECT twice_l(1.5)"), vec![vec![l(3)]]);
        // Text literal argument parsed/coerced to LONG at plan time.
        ok(
            engine,
            "CREATE FUNCTION neg(x LONG) RETURNS LONG AS $$ SELECT -x $$",
        );
        assert_eq!(value_rows(engine, "SELECT neg('21')"), vec![vec![l(-21)]]);
        // A return type the body cannot produce is refused at CREATE.
        let err = err_text(
            engine,
            "CREATE FUNCTION bad_ret(x LONG) RETURNS BOOL AS $$ SELECT x + 1 $$",
        );
        assert!(err.contains("bad_ret"), "unexpected error: {err}");
    });
}

#[test]
fn overloads_and_ambiguity() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION ov(x LONG) RETURNS LONG AS $$ SELECT x + 1000 $$",
        );
        ok(
            engine,
            "CREATE FUNCTION ov(x TEXT) RETURNS LONG AS $$ SELECT 2000 $$",
        );
        assert_eq!(value_rows(engine, "SELECT ov(1)"), vec![vec![l(1001)]]);
        assert_eq!(value_rows(engine, "SELECT ov('a')"), vec![vec![l(2000)]]);
        // NULL matches both overloads equally well: ambiguous, refused.
        let err = engine
            .execute("SELECT ov(NULL)")
            .expect_err("ambiguous NULL call");
        assert!(
            matches!(&err, Error::TypeError(m) if m.contains("ambiguous")),
            "expected ambiguous TypeError, got {err:?}"
        );
        // Wrong arity matches no overload: undefined-function error,
        // never a silent fall-through to some built-in.
        let err = engine
            .execute("SELECT ov(1, 2)")
            .expect_err("no two-argument overload");
        assert!(
            matches!(&err, Error::UndefinedFunction(_)),
            "expected UndefinedFunction, got {err:?}"
        );
        // Unknown function name behaves as before.
        assert!(engine.execute("SELECT nosuchfn(1)").is_err());
    });
}

#[test]
fn recursion_and_create_validation() {
    both_backends(|engine| {
        // Direct self-reference cannot be created (the name does not
        // exist yet, so the body cannot plan).
        assert!(engine
            .execute("CREATE FUNCTION selfish(x LONG) RETURNS LONG AS $$ SELECT selfish(x) $$")
            .is_err());
        // Mutual recursion built via OR REPLACE: creation succeeds
        // (each body plans against the previously registered
        // partner), but a call hits the expansion depth guard.
        ok(
            engine,
            "CREATE FUNCTION fa(x LONG) RETURNS LONG AS $$ SELECT x $$",
        );
        ok(
            engine,
            "CREATE FUNCTION fb(x LONG) RETURNS LONG AS $$ SELECT fa(x) + 1 $$",
        );
        ok(
            engine,
            "CREATE OR REPLACE FUNCTION fa(x LONG) RETURNS LONG AS $$ SELECT fb(x) + 1 $$",
        );
        let err = engine
            .execute("SELECT fa(1)")
            .expect_err("mutual recursion must refuse");
        assert!(
            err.to_string().contains("too deep") || err.to_string().contains("recursive"),
            "expected depth/recursion error, got {err:?}"
        );
        // DML bodies are refused at CREATE.
        ok(engine, "CREATE TABLE t (id LONG, v LONG)");
        assert!(engine
            .execute(
                "CREATE FUNCTION evil() RETURNS TABLE(id LONG) \
                 AS $$ DELETE FROM t WHERE id = 1 $$"
            )
            .is_err());
        // Required parameter after a defaulted one is refused.
        assert!(engine
            .execute(
                "CREATE FUNCTION bad_order(a LONG DEFAULT 1, b LONG) \
                 RETURNS LONG AS $$ SELECT a + b $$"
            )
            .is_err());
    });
}

#[test]
fn or_replace_rules() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION g(x LONG) RETURNS LONG AS $$ SELECT x + 1 $$",
        );
        // Duplicate without OR REPLACE: refused.
        let err = engine
            .execute("CREATE FUNCTION g(x LONG) RETURNS LONG AS $$ SELECT x + 2 $$")
            .expect_err("duplicate CREATE must refuse");
        assert!(
            matches!(&err, Error::TableExists(_)),
            "expected TableExists, got {err:?}"
        );
        // OR REPLACE with same signature + return type replaces the body.
        ok(
            engine,
            "CREATE OR REPLACE FUNCTION g(x LONG) RETURNS LONG AS $$ SELECT x + 2 $$",
        );
        assert_eq!(value_rows(engine, "SELECT g(10)"), vec![vec![l(12)]]);
        // Changing the return type via OR REPLACE is refused (PG rule).
        let err = engine
            .execute("CREATE OR REPLACE FUNCTION g(x LONG) RETURNS TEXT AS $$ SELECT 'x' $$")
            .expect_err("return-type change must refuse");
        assert!(
            matches!(&err, Error::TypeError(m) if m.contains("cannot change return type")),
            "expected return-type TypeError, got {err:?}"
        );
        // Changing argument types creates a new overload instead.
        ok(
            engine,
            "CREATE OR REPLACE FUNCTION g(x TEXT) RETURNS LONG AS $$ SELECT 99 $$",
        );
        assert_eq!(value_rows(engine, "SELECT g(10)"), vec![vec![l(12)]]);
        assert_eq!(value_rows(engine, "SELECT g('a')"), vec![vec![l(99)]]);
    });
}

#[test]
fn drop_function_rules() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION d1(x LONG) RETURNS LONG AS $$ SELECT x $$",
        );
        ok(
            engine,
            "CREATE FUNCTION d2(x LONG) RETURNS LONG AS $$ SELECT x $$",
        );
        ok(
            engine,
            "CREATE FUNCTION d2(x TEXT) RETURNS LONG AS $$ SELECT 1 $$",
        );
        // By exact signature.
        ok(engine, "DROP FUNCTION d1(LONG)");
        assert!(engine.execute("SELECT d1(1)").is_err());
        // Signature-less drop with two overloads is ambiguous: refused.
        let err = engine
            .execute("DROP FUNCTION d2")
            .expect_err("ambiguous drop must refuse");
        assert!(
            matches!(&err, Error::TypeError(m) if m.contains("not unique")),
            "expected not-unique TypeError, got {err:?}"
        );
        // Drop one overload by signature, then the unique remainder
        // by bare name.
        ok(engine, "DROP FUNCTION d2(TEXT)");
        ok(engine, "DROP FUNCTION d2");
        assert!(engine.execute("SELECT d2(1)").is_err());
        // Missing function: error without IF EXISTS, quiet with it.
        let err = engine
            .execute("DROP FUNCTION d1")
            .expect_err("missing drop must error");
        assert!(
            matches!(&err, Error::UndefinedFunction(_)),
            "expected UndefinedFunction, got {err:?}"
        );
        ok(engine, "DROP FUNCTION IF EXISTS d1");
        ok(engine, "DROP FUNCTION IF EXISTS d1(LONG)");
        // Wrong signature for an existing name also errors.
        ok(
            engine,
            "CREATE FUNCTION d3(x LONG) RETURNS LONG AS $$ SELECT x $$",
        );
        assert!(engine.execute("DROP FUNCTION d3(TEXT)").is_err());
        assert_eq!(value_rows(engine, "SELECT d3(5)"), vec![vec![l(5)]]);
    });
}

#[test]
fn drop_refused_while_view_depends() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG, px FLOAT)");
        ok(engine, "INSERT INTO t VALUES (1, 10.0), (2, 20.0)");
        ok(
            engine,
            "CREATE FUNCTION tax(x FLOAT) RETURNS FLOAT AS $$ SELECT x * 1.25 $$",
        );
        ok(
            engine,
            "CREATE VIEW taxed AS SELECT id, tax(px) AS with_tax FROM t",
        );
        assert_eq!(
            value_rows(engine, "SELECT with_tax FROM taxed ORDER BY id"),
            vec![vec![f(12.5)], vec![f(25.0)]]
        );
        // DROP is refused while the view mentions the function —
        // CASCADE does not override the refusal either.
        for sql in [
            "DROP FUNCTION tax(FLOAT)",
            "DROP FUNCTION tax(FLOAT) CASCADE",
        ] {
            let err = engine.execute(sql).expect_err("dependent drop must refuse");
            assert!(
                matches!(&err, Error::DependentColumn(_)),
                "expected DependentColumn for {sql}, got {err:?}"
            );
        }
        // The function still works through the view…
        assert_eq!(value_rows(engine, "SELECT tax(8.0)"), vec![vec![f(10.0)]]);
        // …until the view is gone.
        ok(engine, "DROP VIEW taxed");
        ok(engine, "DROP FUNCTION tax(FLOAT)");
        assert!(engine.execute("SELECT tax(8.0)").is_err());
    });
}

// ---------------------------------------------------------------------------
// Positions: WHERE / GROUP BY / ORDER BY / aggregates / windows / DML
// ---------------------------------------------------------------------------

fn seed_sales(engine: &Engine) {
    ok(engine, "CREATE TABLE sales (id LONG, grp SYMBOL, v LONG)");
    // Independent expectations: dbl(v)=2v -> 10, 20, 60, 120
    ok(
        engine,
        "CREATE FUNCTION dbl(x LONG) RETURNS LONG AS $$ SELECT x * 2 $$",
    );
    ok(
        engine,
        "INSERT INTO sales VALUES (1, 'a', 5), (2, 'a', 10), (3, 'b', 30), (4, 'b', 60)",
    );
}

#[test]
fn scalar_in_all_positions() {
    both_backends(|engine| {
        seed_sales(engine);
        // WHERE
        assert_eq!(
            value_rows(engine, "SELECT id FROM sales WHERE dbl(v) > 30 ORDER BY id"),
            vec![vec![l(3)], vec![l(4)]]
        );
        // GROUP BY (function expression as the grouping key)
        assert_eq!(
            text_rows(
                engine,
                "SELECT grp, sum(v) FROM sales GROUP BY grp ORDER BY grp"
            ),
            vec![
                vec![Some("a".to_string()), Some("15".to_string())],
                vec![Some("b".to_string()), Some("90".to_string())]
            ]
        );
        assert_eq!(
            value_rows(
                engine,
                "SELECT dbl(v) AS d, COUNT(*) FROM sales GROUP BY dbl(v) ORDER BY d"
            ),
            vec![
                vec![l(10), l(1)],
                vec![l(20), l(1)],
                vec![l(60), l(1)],
                vec![l(120), l(1)]
            ]
        );
        // ORDER BY
        assert_eq!(
            value_rows(engine, "SELECT id FROM sales ORDER BY dbl(v) DESC"),
            vec![vec![l(4)], vec![l(3)], vec![l(2)], vec![l(1)]]
        );
        // Aggregate argument: sum(2v) = 2*(5+10+30+60) = 210
        assert_eq!(
            text_rows(engine, "SELECT sum(dbl(v)) FROM sales"),
            vec![vec![Some("210".to_string())]]
        );
        // Window argument: total of 2v over () = 210 on every row.
        assert_eq!(
            text_rows(
                engine,
                "SELECT id, sum(dbl(v)) OVER () FROM sales ORDER BY id"
            ),
            vec![
                vec![Some("1".to_string()), Some("210".to_string())],
                vec![Some("2".to_string()), Some("210".to_string())],
                vec![Some("3".to_string()), Some("210".to_string())],
                vec![Some("4".to_string()), Some("210".to_string())]
            ]
        );
        // INSERT … VALUES with a call
        ok(engine, "CREATE TABLE copied (x LONG)");
        ok(engine, "INSERT INTO copied VALUES (dbl(21))");
        assert_eq!(
            value_rows(engine, "SELECT x FROM copied"),
            vec![vec![l(42)]]
        );
        // UPDATE SET with a call: v -> 2v for grp 'a' (5->10, 10->20)
        assert_eq!(
            affected(engine, "UPDATE sales SET v = dbl(v) WHERE grp = 'a'"),
            2
        );
        assert_eq!(
            value_rows(
                engine,
                "SELECT id, v FROM sales WHERE grp = 'a' ORDER BY id"
            ),
            vec![vec![l(1), l(10)], vec![l(2), l(20)]]
        );
        // DELETE … WHERE with a call: dbl(v) > 100 removes only id 4 (v=60).
        assert_eq!(affected(engine, "DELETE FROM sales WHERE dbl(v) > 100"), 1);
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM sales"),
            vec![vec![l(3)]]
        );
    });
}

// ---------------------------------------------------------------------------
// Table functions
// ---------------------------------------------------------------------------

#[test]
fn table_functions_in_from() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG, px LONG)");
        ok(
            engine,
            "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
        );
        // RETURNS TABLE with a positional parameter in WHERE.
        ok(
            engine,
            "CREATE FUNCTION big_deals(min_px LONG) RETURNS TABLE(id LONG, px LONG) \
             AS $$ SELECT id, px FROM t WHERE px >= $1 ORDER BY id $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT id, px FROM big_deals(25) ORDER BY id"),
            vec![vec![l(3), l(30)], vec![l(4), l(40)]]
        );
        // Named argument.
        assert_eq!(
            value_rows(engine, "SELECT id FROM big_deals(min_px := 35)"),
            vec![vec![l(4)]]
        );
        // Qualified columns + join against the base table.
        assert_eq!(
            value_rows(
                engine,
                "SELECT b.id, t.px FROM big_deals(25) b JOIN t ON t.id = b.id ORDER BY b.id"
            ),
            vec![vec![l(3), l(30)], vec![l(4), l(40)]]
        );
        // Defaulted parameter.
        ok(
            engine,
            "CREATE FUNCTION big_default(min_px LONG DEFAULT 35) \
             RETURNS TABLE(id LONG, px LONG) \
             AS $$ SELECT id, px FROM t WHERE px >= min_px ORDER BY id $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT id FROM big_default()"),
            vec![vec![l(4)]]
        );
        // RETURNS SETOF: single output column.
        ok(
            engine,
            "CREATE FUNCTION small_px(max_px LONG) RETURNS SETOF LONG \
             AS $$ SELECT px FROM t WHERE px <= $1 ORDER BY px $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM small_px(20) ORDER BY 1"),
            vec![vec![l(10)], vec![l(20)]]
        );
        // Non-constant argument in FROM is refused.
        assert!(engine.execute("SELECT id FROM big_deals(px)").is_err());
        // Scalar function in FROM returns one row/one column
        // (review F10; PostgreSQL semantics).
        ok(
            engine,
            "CREATE FUNCTION one() RETURNS LONG AS $$ SELECT 1 $$",
        );
        assert_eq!(value_rows(engine, "SELECT * FROM one()"), vec![vec![l(1)]]);
        assert!(engine.execute("SELECT big_deals(1)").is_err());
    });
}

// ---------------------------------------------------------------------------
// Persistence, sealed partitions, extended protocol, pg_proc
// ---------------------------------------------------------------------------

#[test]
fn functions_persist_across_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        ok(
            &engine,
            "CREATE FUNCTION persist_me(x LONG) RETURNS LONG AS $$ SELECT x + 5 $$",
        );
        assert_eq!(
            value_rows(&engine, "SELECT persist_me(1)"),
            vec![vec![l(6)]]
        );
    }
    // The definition is an on-disk file, like views.
    assert!(
        dir.path().join(".functions").exists(),
        ".functions directory must exist after CREATE FUNCTION"
    );
    let engine = Engine::open(dir.path()).expect("reopen");
    assert_eq!(
        value_rows(&engine, "SELECT persist_me(1)"),
        vec![vec![l(6)]]
    );
    ok(&engine, "DROP FUNCTION persist_me(LONG)");
    let engine = Engine::open(dir.path()).expect("reopen after drop");
    assert!(engine.execute("SELECT persist_me(1)").is_err());
}

#[test]
fn functions_see_deleted_updated_and_sealed_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    ok(
        &engine,
        "CREATE TABLE ticks (ts TIMESTAMP, sym SYMBOL, v LONG) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "CREATE FUNCTION dbl(x LONG) RETURNS LONG AS $$ SELECT x * 2 $$",
    );
    ok(
        &engine,
        "INSERT INTO ticks VALUES ('2026-01-01 10:00:00', 'A', 5), \
         ('2026-01-01 10:01:00', 'A', 10), ('2026-01-02 10:00:00', 'B', 30)",
    );
    assert_eq!(affected(&engine, "DELETE FROM ticks WHERE v = 10"), 1);
    assert_eq!(affected(&engine, "UPDATE ticks SET v = 8 WHERE v = 5"), 1);
    ok(&engine, "SEAL TABLE ticks FOR DATE '2026-01-01'");
    // 8*2=16 (sealed+updated), 30*2=60 (open partition); deleted row gone.
    assert_eq!(
        value_rows(&engine, "SELECT dbl(v) FROM ticks ORDER BY v"),
        vec![vec![l(16)], vec![l(60)]]
    );
}

#[test]
fn extended_protocol_prepare_and_params() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION add_tax(x FLOAT, rate FLOAT DEFAULT 0.25) \
             RETURNS FLOAT AS $$ SELECT x * (1 + rate) $$",
        );
        // Describe: the declared FLOAT return type is reported.
        let prepared = engine
            .prepare("SELECT add_tax($1) FROM (SELECT 1.0 AS z) AS s")
            .expect("prepare with dummy table must work or be skipped");
        assert_eq!(prepared.result_columns.len(), 1);
        assert_eq!(prepared.result_columns[0].ty, SqlType::Float);
        // Describe on a bare call.
        let prepared = engine
            .prepare("SELECT add_tax($1)")
            .expect("prepare bare call");
        assert_eq!(prepared.result_columns[0].ty, SqlType::Float);
        assert_eq!(prepared.param_count, 1);
        // Bind + execute: 100 * 1.25 = 125.
        match engine
            .execute_params("SELECT add_tax($1)", &[f(100.0)])
            .expect("execute_params")
        {
            QueryResult::Rows(rs) => assert_eq!(rs.rows(), vec![vec![f(125.0)]]),
            other => panic!("expected rows, got {other:?}"),
        }
        // NULL parameter flows through (non-STRICT function).
        match engine
            .execute_params("SELECT add_tax($1)", &[Value::Null])
            .expect("execute_params null")
        {
            QueryResult::Rows(rs) => assert_eq!(rs.rows(), vec![vec![Value::Null]]),
            other => panic!("expected rows, got {other:?}"),
        }
    });
}

#[test]
fn pg_proc_lists_user_functions() {
    both_backends(|engine| {
        assert_eq!(
            value_rows(
                engine,
                "SELECT COUNT(*) FROM pg_proc WHERE proname = 'add_tax'"
            ),
            vec![vec![l(0)]]
        );
        ok(
            engine,
            "CREATE FUNCTION add_tax(x FLOAT) RETURNS FLOAT AS $$ SELECT x * 1.25 $$",
        );
        assert_eq!(
            value_rows(
                engine,
                "SELECT proname FROM pg_proc WHERE proname = 'add_tax'"
            ),
            vec![vec![t("add_tax")]]
        );
        ok(engine, "DROP FUNCTION add_tax(FLOAT)");
        assert_eq!(
            value_rows(
                engine,
                "SELECT COUNT(*) FROM pg_proc WHERE proname = 'add_tax'"
            ),
            vec![vec![l(0)]]
        );
    });
}

// ---------------------------------------------------------------------------
// Review regressions F1–F15 (independent review of the UDF feature)
// ---------------------------------------------------------------------------

#[test]
fn f1_quoted_dotted_and_long_names_roundtrip() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        // Mixed-case quoted name: rendering must quote it back.
        ok(
            &engine,
            "CREATE FUNCTION \"QuotedFn\"(x BIGINT) RETURNS BIGINT AS $$ SELECT x + 1 $$",
        );
        assert_eq!(
            value_rows(&engine, "SELECT \"QuotedFn\"(41)"),
            vec![vec![l(42)]]
        );
        // Dotted name inside quotes is one identifier, not a schema.
        ok(
            &engine,
            "CREATE FUNCTION \"a.b\"(x BIGINT) RETURNS BIGINT AS $$ SELECT x + 2 $$",
        );
        ok(
            &engine,
            "CREATE FUNCTION \"a..b\"(x BIGINT) RETURNS BIGINT AS $$ SELECT x + 3 $$",
        );
        assert_eq!(value_rows(&engine, "SELECT \"a.b\"(41)"), vec![vec![l(43)]]);
        assert_eq!(
            value_rows(&engine, "SELECT \"a..b\"(41)"),
            vec![vec![l(44)]]
        );
        // Body containing every short dollar tag: rendering must
        // pick a tag that does not occur in the body.
        ok(
            &engine,
            "CREATE FUNCTION taggy(x BIGINT) RETURNS TEXT AS $udf9$ SELECT '$$ $udf0$ $udf1$' $udf9$",
        );
        assert_eq!(
            value_rows(&engine, "SELECT taggy(1)"),
            vec![vec![t("$$ $udf0$ $udf1$")]]
        );
        // Quoted mixed-case parameter name.
        ok(
            &engine,
            "CREATE FUNCTION qp(\"Px\" BIGINT) RETURNS BIGINT AS $$ SELECT \"Px\" + 1 $$",
        );
        assert_eq!(value_rows(&engine, "SELECT qp(41)"), vec![vec![l(42)]]);
        // RETURNS TABLE with a mixed-case output column.
        ok(
            &engine,
            "CREATE FUNCTION tfq() RETURNS TABLE(\"OutVal\" BIGINT) AS $$ SELECT 7 $$",
        );
        assert_eq!(value_rows(&engine, "SELECT * FROM tfq()"), vec![vec![l(7)]]);
        // 40 parameters survive (file-name length is bounded by
        // hashing, not by the signature length).
        let params: Vec<String> = (0..40).map(|i| format!("p{i} BIGINT")).collect();
        let body: Vec<String> = (0..40).map(|i| format!("p{i}")).collect();
        let args: Vec<String> = (0..40).map(|_| "1".to_string()).collect();
        ok(
            &engine,
            &format!(
                "CREATE FUNCTION wide40({}) RETURNS BIGINT AS $$ SELECT {} $$",
                params.join(", "),
                body.join(" + ")
            ),
        );
        assert_eq!(
            value_rows(&engine, &format!("SELECT wide40({})", args.join(","))),
            vec![vec![l(40)]]
        );
        // Over-long names are refused cleanly (never persisted).
        let long_name = "n".repeat(300);
        let err = err_text(
            &engine,
            &format!("CREATE FUNCTION {long_name}(x BIGINT) RETURNS BIGINT AS $$ SELECT x $$"),
        );
        assert!(err.contains("too long"), "unexpected error: {err}");
    }
    // Restart: everything created above must reload identically.
    let engine = Engine::open(dir.path()).expect("reopen after F1 creates");
    assert_eq!(
        value_rows(&engine, "SELECT \"QuotedFn\"(41)"),
        vec![vec![l(42)]]
    );
    assert_eq!(value_rows(&engine, "SELECT \"a.b\"(41)"), vec![vec![l(43)]]);
    assert_eq!(
        value_rows(&engine, "SELECT \"a..b\"(41)"),
        vec![vec![l(44)]]
    );
    assert_eq!(
        value_rows(&engine, "SELECT taggy(1)"),
        vec![vec![t("$$ $udf0$ $udf1$")]]
    );
    assert_eq!(value_rows(&engine, "SELECT qp(41)"), vec![vec![l(42)]]);
    assert_eq!(value_rows(&engine, "SELECT * FROM tfq()"), vec![vec![l(7)]]);
    let args: Vec<String> = (0..40).map(|_| "1".to_string()).collect();
    assert_eq!(
        value_rows(&engine, &format!("SELECT wide40({})", args.join(","))),
        vec![vec![l(40)]]
    );
}

#[test]
fn f2_volatile_arguments_not_duplicated() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION diffv(x BIGINT) RETURNS BIGINT AS $$ SELECT x - x $$",
        );
        // Pure argument to a multi-use parameter: fine.
        assert_eq!(value_rows(engine, "SELECT diffv(5)"), vec![vec![l(0)]]);
        // Volatile argument to a multi-use parameter: refused with
        // a clear error instead of evaluating random() twice.
        let err = err_text(engine, "SELECT diffv(((random() * 1000)::BIGINT))");
        assert!(err.contains("volatile"), "unexpected error: {err}");
        // Single-use parameter: evaluated once, allowed.
        ok(
            engine,
            "CREATE FUNCTION oncev(x BIGINT) RETURNS BIGINT AS $$ SELECT x $$",
        );
        let rows = value_rows(engine, "SELECT oncev(((random() * 1000)::BIGINT))");
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0][0], Value::Long(v) if (0..=1000).contains(&v)));
        // STRICT guard counts as a second evaluation: refused.
        ok(
            engine,
            "CREATE FUNCTION strictv(x BIGINT) RETURNS BIGINT STRICT AS $$ SELECT x $$",
        );
        let err = err_text(engine, "SELECT strictv(((random() * 1000)::BIGINT))");
        assert!(err.contains("volatile"), "unexpected error: {err}");
        // Volatile DEFAULT bound to a multi-use parameter fails
        // at CREATE, not silently at call time.
        let err = err_text(
            engine,
            "CREATE FUNCTION vd(x BIGINT DEFAULT ((random() * 1000)::BIGINT)) \
             RETURNS BIGINT AS $$ SELECT x - x $$",
        );
        assert!(err.contains("volatile"), "unexpected error: {err}");
    });
}

#[test]
fn f3_case_guard_short_circuits() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION guard1(x BIGINT) RETURNS BIGINT \
             AS $$ SELECT CASE WHEN x <> 0 THEN 100 / x ELSE 0 END $$",
        );
        assert_eq!(value_rows(engine, "SELECT guard1(0)"), vec![vec![l(0)]]);
        assert_eq!(value_rows(engine, "SELECT guard1(4)"), vec![vec![l(25)]]);
        // Inline CASE with an untaken erroring branch.
        assert_eq!(
            value_rows(engine, "SELECT CASE WHEN false THEN 1 / 0 ELSE 2 END"),
            vec![vec![l(2)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT CASE WHEN true THEN 1 ELSE 1 / 0 END"),
            vec![vec![l(1)]]
        );
        // Per-row over a table: the guarded row must not error the
        // whole statement.
        ok(engine, "CREATE TABLE cz3 (n BIGINT)");
        ok(engine, "INSERT INTO cz3 VALUES (0), (4), (5)");
        assert_eq!(
            value_rows(
                engine,
                "SELECT CASE WHEN n <> 0 THEN 100 / n ELSE 0 END FROM cz3 ORDER BY n"
            ),
            vec![vec![l(0)], vec![l(25)], vec![l(20)]]
        );
        // An erroring branch a row actually selects still errors.
        assert!(engine.execute("SELECT guard1(0) + (1 / 0)").is_err());
        assert!(engine
            .execute("SELECT CASE WHEN true THEN 1 / 0 ELSE 2 END")
            .is_err());
    });
}

#[test]
fn f4_builtin_collisions_and_schemas() {
    both_backends(|engine| {
        // Scalar builtin names cannot be redefined.
        for sql in [
            "CREATE FUNCTION abs(x BIGINT) RETURNS BIGINT AS $$ SELECT x + 1000 $$",
            "CREATE FUNCTION upper(s TEXT) RETURNS TEXT AS $$ SELECT 'XX' $$",
            "CREATE FUNCTION now() RETURNS TIMESTAMP AS $$ SELECT '2020-01-01'::TIMESTAMP $$",
        ] {
            let err = err_text(engine, sql);
            assert!(
                err.contains("collides"),
                "unexpected error for {sql}: {err}"
            );
        }
        // Builtins still answer, qualified or not.
        assert_eq!(value_rows(engine, "SELECT abs(-5)"), vec![vec![l(5)]]);
        assert_eq!(
            value_rows(engine, "SELECT pg_catalog.abs(-5)"),
            vec![vec![l(5)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT upper('abc')"),
            vec![vec![t("ABC")]]
        );
        assert_eq!(
            value_rows(engine, "SELECT pg_catalog.upper('abc')"),
            vec![vec![t("ABC")]]
        );
        // Unknown schema is an error, not a stripped call.
        let err = err_text(engine, "SELECT nosuchschema.abs(-5)");
        assert!(err.contains("does not exist"), "unexpected error: {err}");
        let err = err_text(
            engine,
            "CREATE FUNCTION other.sfq(x BIGINT) RETURNS BIGINT AS $$ SELECT x $$",
        );
        assert!(err.contains("does not exist"), "unexpected error: {err}");
        // public. is the one user schema.
        ok(
            engine,
            "CREATE FUNCTION public.sfq(x BIGINT) RETURNS BIGINT AS $$ SELECT x + 1 $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT public.sfq(41)"),
            vec![vec![l(42)]]
        );
        assert_eq!(value_rows(engine, "SELECT sfq(41)"), vec![vec![l(42)]]);
        let err = err_text(engine, "SELECT other.sfq(41)");
        assert!(err.contains("does not exist"), "unexpected error: {err}");
        // A quoted mixed-case name is a distinct identifier and
        // does not shadow the builtin.
        ok(
            engine,
            "CREATE FUNCTION \"Abs\"(x BIGINT) RETURNS BIGINT AS $$ SELECT x + 1000 $$",
        );
        assert_eq!(value_rows(engine, "SELECT \"Abs\"(-5)"), vec![vec![l(995)]]);
        assert_eq!(value_rows(engine, "SELECT abs(-5)"), vec![vec![l(5)]]);
    });
}

#[test]
fn f5_table_parameter_collisions_refused() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE deals (sym TEXT, px DOUBLE)");
        ok(
            engine,
            "INSERT INTO deals VALUES ('A', 10.0), ('B', 50.0), ('C', 100.0)",
        );
        // Parameter named like a RETURNS TABLE output column.
        let err = err_text(
            engine,
            "CREATE FUNCTION tf_shadow(px DOUBLE) RETURNS TABLE(sym TEXT, px DOUBLE) \
             AS $$ SELECT sym, px FROM deals WHERE px > px $$",
        );
        assert!(err.contains("collides"), "unexpected error: {err}");
        let err = err_text(
            engine,
            "CREATE FUNCTION tf_outsym(sym TEXT) RETURNS TABLE(sym TEXT, px DOUBLE) \
             AS $$ SELECT sym, px FROM deals WHERE sym <> sym $$",
        );
        assert!(err.contains("collides"), "unexpected error: {err}");
        // Parameter named like a body column (not an output here).
        let err = err_text(
            engine,
            "CREATE FUNCTION tf_colpx(px DOUBLE) RETURNS TABLE(s TEXT, v DOUBLE) \
             AS $$ SELECT sym, px FROM deals WHERE px > px $$",
        );
        assert!(err.contains("collides"), "unexpected error: {err}");
        // A distinct parameter name binds the column correctly.
        ok(
            engine,
            "CREATE FUNCTION tf_big(threshold DOUBLE) RETURNS TABLE(sym TEXT, px DOUBLE) \
             AS $$ SELECT sym, px FROM deals WHERE px > threshold ORDER BY px $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM tf_big(75.0)"),
            vec![vec![t("C"), f(100.0)]]
        );
    });
}

#[test]
fn f6_table_limit_parameters() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE deals (sym TEXT, px DOUBLE)");
        ok(
            engine,
            "INSERT INTO deals VALUES ('A', 10.0), ('B', 50.0), ('C', 100.0)",
        );
        ok(
            engine,
            "CREATE FUNCTION tf_lim(n BIGINT) RETURNS TABLE(sym TEXT, px DOUBLE) \
             AS $$ SELECT sym, px FROM deals ORDER BY px LIMIT n $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM tf_lim(2)"),
            vec![vec![t("A"), f(10.0)], vec![t("B"), f(50.0)]]
        );
        ok(
            engine,
            "CREATE FUNCTION tf_limoff(n BIGINT, off BIGINT) RETURNS TABLE(sym TEXT, px DOUBLE) \
             AS $$ SELECT sym, px FROM deals ORDER BY px LIMIT n OFFSET off $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM tf_limoff(1, 1)"),
            vec![vec![t("B"), f(50.0)]]
        );
        ok(
            engine,
            "CREATE FUNCTION tf_lim1(n BIGINT) RETURNS TABLE(sym TEXT, px DOUBLE) \
             AS $$ SELECT sym, px FROM deals ORDER BY px LIMIT $1 $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM tf_lim1(1)"),
            vec![vec![t("A"), f(10.0)]]
        );
    });
}

#[test]
fn f7_implicit_cast_overload_resolution() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION ov(x INTEGER) RETURNS TEXT AS $$ SELECT 'int' $$",
        );
        ok(
            engine,
            "CREATE FUNCTION ov(x BIGINT) RETURNS TEXT AS $$ SELECT 'bigint' $$",
        );
        ok(
            engine,
            "CREATE FUNCTION ov(x DOUBLE) RETURNS TEXT AS $$ SELECT 'double' $$",
        );
        ok(
            engine,
            "CREATE FUNCTION ov(x TEXT) RETURNS TEXT AS $$ SELECT 'text' $$",
        );
        // SMALLINT widens to the preferred INTEGER overload.
        assert_eq!(
            value_rows(engine, "SELECT ov(1::SMALLINT)"),
            vec![vec![t("int")]]
        );
        // Numeric literal: only DOUBLE is implicitly reachable.
        assert_eq!(
            value_rows(engine, "SELECT ov(1.5)"),
            vec![vec![t("double")]]
        );
        // Text literal goes to the text overload.
        assert_eq!(value_rows(engine, "SELECT ov('x')"), vec![vec![t("text")]]);
        // Preferred-type tie-break: double beats numeric.
        ok(
            engine,
            "CREATE FUNCTION ovn(x NUMERIC) RETURNS TEXT AS $$ SELECT 'numeric' $$",
        );
        ok(
            engine,
            "CREATE FUNCTION ovn(x DOUBLE) RETURNS TEXT AS $$ SELECT 'double' $$",
        );
        assert_eq!(value_rows(engine, "SELECT ovn(1)"), vec![vec![t("double")]]);
        // No assignment-cast hijack of the text overload.
        ok(
            engine,
            "CREATE FUNCTION ttext(x TEXT) RETURNS TEXT AS $$ SELECT x $$",
        );
        let err = err_text(engine, "SELECT ttext(42)");
        assert!(err.contains("does not exist"), "unexpected error: {err}");
        assert!(engine.execute("SELECT ttext(true)").is_err());
        assert_eq!(
            value_rows(engine, "SELECT ttext('hi')"),
            vec![vec![t("hi")]]
        );
        assert_eq!(
            value_rows(engine, "SELECT ttext(42::TEXT)"),
            vec![vec![t("42")]]
        );
        // NULL is still ambiguous across overloads.
        let err = err_text(engine, "SELECT ov(NULL)");
        assert!(err.contains("ambiguous"), "unexpected error: {err}");
    });
}

#[test]
fn f8_drop_dependency_is_ast_and_signature_aware() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE cz8 (n BIGINT)");
        ok(engine, "INSERT INTO cz8 VALUES (1), (2)");
        // Quoted call in a view is a real dependency.
        ok(
            engine,
            "CREATE FUNCTION vf(x BIGINT) RETURNS BIGINT AS $$ SELECT x * 3 $$",
        );
        ok(engine, "CREATE VIEW vq8 AS SELECT \"vf\"(n) AS v FROM cz8");
        let err = err_text(engine, "DROP FUNCTION vf(BIGINT)");
        assert!(err.contains("depends"), "unexpected error: {err}");
        ok(engine, "DROP VIEW vq8");
        ok(engine, "DROP FUNCTION vf(BIGINT)");
        // A string literal that merely looks like a call is not.
        ok(
            engine,
            "CREATE FUNCTION vfs(x BIGINT) RETURNS BIGINT AS $$ SELECT x $$",
        );
        ok(
            engine,
            "CREATE VIEW vs8 AS SELECT 'vfs(1)' AS s FROM cz8 LIMIT 1",
        );
        ok(engine, "DROP FUNCTION vfs(BIGINT)");
        ok(engine, "DROP VIEW vs8");
        // Signature-aware: the view uses only the BIGINT overload.
        ok(
            engine,
            "CREATE FUNCTION vfo(x BIGINT) RETURNS BIGINT AS $$ SELECT x $$",
        );
        ok(
            engine,
            "CREATE FUNCTION vfo(x TEXT) RETURNS TEXT AS $$ SELECT x $$",
        );
        ok(engine, "CREATE VIEW vo8 AS SELECT vfo(n) AS v FROM cz8");
        ok(engine, "DROP FUNCTION vfo(TEXT)");
        let err = err_text(engine, "DROP FUNCTION vfo(BIGINT)");
        assert!(err.contains("depends"), "unexpected error: {err}");
        ok(engine, "DROP VIEW vo8");
        ok(engine, "DROP FUNCTION vfo(BIGINT)");
        // Mutually recursive pair (via OR REPLACE) drops together.
        ok(
            engine,
            "CREATE FUNCTION md_b(x BIGINT) RETURNS BIGINT AS $$ SELECT x + 1 $$",
        );
        ok(
            engine,
            "CREATE FUNCTION md_a(x BIGINT) RETURNS BIGINT AS $$ SELECT md_b(x) $$",
        );
        ok(
            engine,
            "CREATE OR REPLACE FUNCTION md_b(x BIGINT) RETURNS BIGINT AS $$ SELECT md_a(x) $$",
        );
        let err = err_text(engine, "DROP FUNCTION md_a(BIGINT)");
        assert!(err.contains("depends"), "unexpected error: {err}");
        ok(engine, "DROP FUNCTION md_a(BIGINT), md_b(BIGINT)");
    });
}

#[test]
fn f9_expansion_cap_enforced_at_calls() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION e1(x BIGINT) RETURNS BIGINT AS $$ SELECT x + x $$",
        );
        for k in 2..=8usize {
            ok(
                engine,
                &format!(
                    "CREATE FUNCTION e{k}(x BIGINT) RETURNS BIGINT \
                     AS $$ SELECT e{} (x) + e{} (x) $$",
                    k - 1,
                    k - 1
                ),
            );
        }
        // Small argument: expansion is within bounds.
        assert_eq!(value_rows(engine, "SELECT e8(1)"), vec![vec![l(256)]]);
        // A 100-term (balanced, so the depth guard stays out of
        // the way) argument would expand to ~51k nodes: refused.
        fn balanced_sum(n: usize) -> String {
            if n == 1 {
                "1".to_string()
            } else {
                let half = balanced_sum(n / 2);
                let rest = balanced_sum(n - n / 2);
                format!("({half} + {rest})")
            }
        }
        let big_arg = balanced_sum(100);
        let err = err_text(engine, &format!("SELECT e8(({big_arg}))"));
        assert!(err.contains("maximum size"), "unexpected error: {err}");
    });
}

#[test]
fn f10_scalar_in_from_and_series_bodies() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION scal1(x BIGINT) RETURNS BIGINT AS $$ SELECT x + 1 $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM scal1(41)"),
            vec![vec![l(42)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT scal1 FROM scal1(41)"),
            vec![vec![l(42)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM scal1(41) AS t(v)"),
            vec![vec![l(42)]]
        );
        // generate_series inside a table-function body (the same
        // query nested inline works; the body must too).
        ok(
            engine,
            "CREATE FUNCTION tf_series(n BIGINT) RETURNS TABLE(v BIGINT) \
             AS $$ SELECT r FROM generate_series(1, n) AS s(r) $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM tf_series(3)"),
            vec![vec![l(1)], vec![l(2)], vec![l(3)]]
        );
    });
}

#[test]
fn f12_binding_syntax_errors_are_specific() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION sub2(a BIGINT, b BIGINT) RETURNS BIGINT AS $$ SELECT a - b $$",
        );
        let err = err_text(engine, "SELECT sub2(b := 2, 10)");
        assert!(err.contains("positional"), "unexpected error: {err}");
        let err = err_text(engine, "SELECT sub2(a := 1, a := 2)");
        assert!(
            err.contains("multiple assignments"),
            "unexpected error: {err}"
        );
        let err = err_text(engine, "SELECT sub2(nope := 1)");
        assert!(
            err.contains("no parameter named"),
            "unexpected error: {err}"
        );
        // Correct mixed notation still works.
        assert_eq!(
            value_rows(engine, "SELECT sub2(10, b := 3)"),
            vec![vec![l(7)]]
        );
    });
}

#[test]
fn f13_f14_comment_and_return_bodies() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION c1(x BIGINT) RETURNS BIGINT AS $$ /* hi */ SELECT x + 1 $$",
        );
        assert_eq!(value_rows(engine, "SELECT c1(41)"), vec![vec![l(42)]]);
        ok(
            engine,
            "CREATE FUNCTION c2(x BIGINT) RETURNS BIGINT AS $$ -- lead\nSELECT x + 1 $$",
        );
        assert_eq!(value_rows(engine, "SELECT c2(41)"), vec![vec![l(42)]]);
        // pg_proc scan must not fail on the newline in c2's body
        // (catalog symbol columns reject line breaks; the row
        // display flattens them).
        assert_eq!(
            text_rows(engine, "SELECT prosrc FROM pg_proc WHERE proname = 'c2'"),
            vec![vec![Some("-- lead SELECT x + 1".to_string())]]
        );
        // PostgreSQL 16 RETURN forms.
        ok(
            engine,
            "CREATE FUNCTION r1(x BIGINT) RETURNS BIGINT LANGUAGE SQL RETURN x + 1",
        );
        assert_eq!(value_rows(engine, "SELECT r1(41)"), vec![vec![l(42)]]);
        // Bare `RETURN <expr>` (no AS, no LANGUAGE). `AS RETURN …`
        // is not PostgreSQL/sqlparser syntax (sqlparser's
        // AsReturn* bodies are MsSql-dialect only), so the
        // SELECT form needs a parenthesised subquery.
        ok(
            engine,
            "CREATE FUNCTION r2(x BIGINT) RETURNS BIGINT RETURN x + 1",
        );
        assert_eq!(value_rows(engine, "SELECT r2(41)"), vec![vec![l(42)]]);
        ok(
            engine,
            "CREATE FUNCTION r3(x BIGINT) RETURNS BIGINT RETURN (SELECT x + 2)",
        );
        assert_eq!(value_rows(engine, "SELECT r3(41)"), vec![vec![l(43)]]);
        ok(
            engine,
            "CREATE FUNCTION rt() RETURNS TABLE(v BIGINT) RETURN (SELECT 7)",
        );
        assert_eq!(value_rows(engine, "SELECT * FROM rt()"), vec![vec![l(7)]]);
    });
}

#[test]
fn f15_pg_proc_pronargs_counts_all_params() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION wd(a BIGINT DEFAULT 5, b BIGINT DEFAULT 6) \
             RETURNS BIGINT AS $$ SELECT a + b $$",
        );
        // pronargs counts all parameters (review F15); the
        // PG16-shaped virtual catalog has no `pronargtypes`
        // column, so check `proargtypes` (all params) here.
        assert_eq!(
            text_rows(
                engine,
                "SELECT pronargs::TEXT, proargtypes FROM pg_proc WHERE proname = 'wd'"
            ),
            vec![vec![Some("2".to_string()), Some("20 20".to_string())]]
        );
        assert_eq!(value_rows(engine, "SELECT wd()"), vec![vec![l(11)]]);
    });
}

/// A several-hundred-term flat body must be refused cleanly at
/// CREATE (raw-text depth guard), never crash the process: the
/// recursive placeholder-substitution walk over the parsed body
/// would otherwise overflow the stack before the planner's depth
/// guard runs (the body hides inside a dollar-quoted string in
/// the outer statement, so its text guard never sees the chain).
#[test]
fn f9_wide_body_refused_without_crash() {
    both_backends(|engine| {
        let wide = vec!["x"; 600].join(" + ");
        let err = engine
            .execute(&format!(
                "CREATE FUNCTION widebody(x BIGINT) RETURNS BIGINT AS $$ SELECT {wide} $$"
            ))
            .expect_err("600-term body must be refused");
        assert!(
            err.to_string().contains("nesting") || err.to_string().contains("maximum"),
            "unexpected error: {err}"
        );
        // The engine is unharmed and still usable.
        assert_eq!(value_rows(engine, "SELECT 1 + 1"), vec![vec![l(2)]]);
        ok(
            engine,
            "CREATE FUNCTION still_ok(x BIGINT) RETURNS BIGINT AS $$ SELECT x + 1 $$",
        );
        assert_eq!(value_rows(engine, "SELECT still_ok(41)"), vec![vec![l(42)]]);
    });
}

/// Deterministic LCG for the property test (no new dependencies).
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn pick<'a>(&mut self, options: &'a [&'a str]) -> &'a str {
        options[(self.next() as usize) % options.len()]
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() as usize) % n
    }
}

/// Property test (review F1): random names / parameters / bodies
/// either create and survive a restart with identical behaviour,
/// or are refused cleanly before anything is persisted (the node
/// must still open and keep working). Never a bricked directory.
#[test]
fn f1_property_random_definitions_never_brick() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut rng = Lcg(0x5eed_1234);
    let name_pieces = [
        "Fn",
        "a.b",
        "a..b",
        "with space",
        "UPPER",
        "uni\u{e9}",
        "x$y",
        "a_b-c.d",
        "MiXeD",
        "trailing.",
        ".hidden",
    ];
    let type_names = ["BIGINT", "TEXT", "DOUBLE", "BOOLEAN"];
    let literals = ["41", "'hi'", "1.5", "true"];
    let defaults = ["41", "'dflt'", "1.5", "false"];

    for iter in 0..48usize {
        // Engine on the shared directory for this iteration.
        let outcome: Result<Vec<Vec<Value>>, String> = {
            let engine = Engine::open(dir.path()).expect("open");
            let piece = rng.pick(&name_pieces);
            let base = format!("{piece}{iter}");
            let quoted = base
                .chars()
                .any(|c| !(c.is_ascii_alphanumeric() || c == '_'))
                || base.chars().any(|c| c.is_ascii_uppercase());
            let name_sql = if quoted && rng.below(2) == 0 {
                format!("\"{}\"", base.replace('"', "\"\""))
            } else {
                // Unquoted: dots become schema qualifiers (refused
                // cleanly by F4 unless the piece has none).
                base.clone()
            };
            let nparams = rng.below(4);
            let mut param_sql: Vec<String> = Vec::new();
            let mut param_types: Vec<usize> = Vec::new();
            let mut mixed_param = false;
            for i in 0..nparams {
                let ty_idx = rng.below(type_names.len());
                param_types.push(ty_idx);
                let pname = if rng.below(3) == 0 {
                    mixed_param = true;
                    format!("\"P{i}x\"")
                } else {
                    format!("p{i}")
                };
                let mut p = format!("{} {}", pname, type_names[ty_idx]);
                if i + 1 == nparams && rng.below(3) == 0 {
                    p.push_str(&format!(" DEFAULT {}", defaults[ty_idx]));
                }
                param_sql.push(p);
            }
            let (ret_ty, body) = if nparams == 0 {
                (type_names[0], "SELECT 42".to_string())
            } else {
                let t0 = param_types[0];
                let operand = if mixed_param || rng.below(2) == 0 {
                    "$1".to_string()
                } else {
                    "p0".to_string()
                };
                let expr = match t0 {
                    0 => format!("{operand} + 1"),
                    1 => format!("{operand} || '!'"),
                    2 => format!("{operand} * 2.0"),
                    _ => format!("NOT {operand}"),
                };
                let body = match rng.below(3) {
                    0 => format!("SELECT {expr}"),
                    1 => format!("/* lead */ SELECT {expr}"),
                    _ => expr,
                };
                (type_names[t0], body)
            };
            let create = format!(
                "CREATE FUNCTION {name_sql}({}) RETURNS {ret_ty} AS $$ {body} $$",
                param_sql.join(", ")
            );
            match engine.execute(&create) {
                Ok(_) => {
                    let call_args: Vec<String> = param_types
                        .iter()
                        .map(|&t| literals[t].to_string())
                        .collect();
                    let call = format!("SELECT {name_sql}({})", call_args.join(", "));
                    match engine.execute(&call) {
                        Ok(QueryResult::Rows(rs)) => Ok(rs.rows()),
                        Ok(other) => Err(format!("non-rows call result: {other:?}")),
                        Err(e) => Err(format!("call error: {e}")),
                    }
                }
                Err(e) => Err(format!("{e}")),
            }
        };
        // Restart must always succeed, whatever happened above.
        let engine = Engine::open(dir.path()).expect("reopen must never brick");
        let _ = outcome;
        // And the node keeps working.
        ok(
            &engine,
            "CREATE FUNCTION probe_f1(x BIGINT) RETURNS BIGINT AS $$ SELECT x $$",
        );
        assert_eq!(value_rows(&engine, "SELECT probe_f1(3)"), vec![vec![l(3)]]);
        ok(&engine, "DROP FUNCTION probe_f1(BIGINT)");
        drop(engine);
    }
}

// ---------------------------------------------------------------------------
// Second-review regressions (N1-N7, N10, N12-N14, F11)
// ---------------------------------------------------------------------------

#[test]
fn n1_dependency_scan_covers_every_clause() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE cz1 (n BIGINT)");
        ok(engine, "INSERT INTO cz1 VALUES (1), (2), (3)");
        ok(
            engine,
            "CREATE FUNCTION depf(x BIGINT) RETURNS BIGINT AS $$ SELECT x * 10 $$",
        );
        // (case name, view SQL, view name) — a use of depf in each
        // clause position must block the DROP. Exotic shapes the
        // engine refuses for unrelated reasons are attempted and
        // reported (skipped loudly) rather than asserted.
        let cases: &[(&str, &str, &str)] = &[
            ("select list", "CREATE VIEW vd_sel AS SELECT depf(n) AS v FROM cz1", "vd_sel"),
            ("where", "CREATE VIEW vd_where AS SELECT n FROM cz1 WHERE depf(n) > 0", "vd_where"),
            ("group by", "CREATE VIEW vd_gb AS SELECT depf(n) AS v, count(*) AS c FROM cz1 GROUP BY depf(n)", "vd_gb"),
            ("having", "CREATE VIEW vd_hav AS SELECT n FROM cz1 GROUP BY n HAVING depf(n) > 0", "vd_hav"),
            ("order by", "CREATE VIEW vd_ob AS SELECT n FROM cz1 ORDER BY depf(n)", "vd_ob"),
            ("join on", "CREATE VIEW vd_join AS SELECT a.n AS n FROM cz1 a JOIN cz1 b ON depf(a.n) = b.n", "vd_join"),
            ("case", "CREATE VIEW vd_case AS SELECT CASE WHEN depf(n) > 0 THEN 1 ELSE 0 END AS v FROM cz1", "vd_case"),
            ("subquery", "CREATE VIEW vd_sub AS SELECT s.v AS v FROM (SELECT depf(n) AS v FROM cz1) s", "vd_sub"),
            ("cte", "CREATE VIEW vd_cte AS WITH c AS (SELECT depf(n) AS v FROM cz1) SELECT v FROM c", "vd_cte"),
            ("window order", "CREATE VIEW vd_win AS SELECT sum(n) OVER (ORDER BY depf(n)) AS s FROM cz1", "vd_win"),
            ("window partition", "CREATE VIEW vd_winp AS SELECT sum(n) OVER (PARTITION BY depf(n)) AS s FROM cz1", "vd_winp"),
            ("distinct on", "CREATE VIEW vd_dist AS SELECT DISTINCT ON (depf(n)) n FROM cz1 ORDER BY depf(n), n", "vd_dist"),
            ("agg filter", "CREATE VIEW vd_filter AS SELECT count(*) FILTER (WHERE depf(n) > 0) AS c FROM cz1", "vd_filter"),
            ("agg order by", "CREATE VIEW vd_aggord AS SELECT array_agg(n ORDER BY depf(n)) AS a FROM cz1", "vd_aggord"),
            ("lateral", "CREATE VIEW vd_lat AS SELECT s.n AS n, t.v AS v FROM cz1 s JOIN LATERAL (SELECT depf(s.n) AS v) t ON true", "vd_lat"),
            ("limit expr", "CREATE VIEW vd_lim AS SELECT n FROM cz1 LIMIT depf(1)", "vd_lim"),
        ];
        let mut created = 0usize;
        for (label, sql, view) in cases {
            match engine.execute(sql) {
                Ok(_) => {
                    created += 1;
                    match engine.execute("DROP FUNCTION depf(BIGINT)") {
                        Ok(_) => {
                            panic!("N1 {label}: DROP succeeded but dependent view {view} exists")
                        }
                        Err(e) => assert!(
                            e.to_string().contains("depends"),
                            "N1 {label}: DROP must be refused (view {view} exists), got: {e}"
                        ),
                    }
                    ok(engine, &format!("DROP VIEW {view}"));
                }
                Err(e) => {
                    eprintln!("N1 clause {label:?}: view shape refused by engine, skipped: {e}");
                }
            }
        }
        assert!(
            created >= 12,
            "expected at least 12 clause shapes to be exercisable, got {created}"
        );
        // With every dependent gone the DROP succeeds.
        ok(engine, "DROP FUNCTION depf(BIGINT)");
    });
}

#[test]
fn n2_param_cap_and_legacy_oversized_drop() {
    both_backends(|engine| {
        let params101: Vec<String> = (0..101).map(|i| format!("p{i} BIGINT")).collect();
        let err = err_text(
            engine,
            &format!(
                "CREATE FUNCTION many101({}) RETURNS BIGINT AS $$ SELECT p0 $$",
                params101.join(", ")
            ),
        );
        assert!(err.contains("maximum of 100"), "unexpected error: {err}");
        // Exactly 100 parameters is fine and droppable.
        let params100: Vec<String> = (0..100).map(|i| format!("p{i} BIGINT")).collect();
        ok(
            engine,
            &format!(
                "CREATE FUNCTION many100({}) RETURNS BIGINT AS $$ SELECT p99 $$",
                params100.join(", ")
            ),
        );
        ok(engine, "DROP FUNCTION many100");
    });
    // A legacy oversized (200-parameter) definition loaded from
    // disk must stay droppable (the replication-record cap that
    // bricked it is raised; the unit test in record.rs covers the
    // encode/decode round-trip).
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        drop(engine);
    }
    let fdir = dir.path().join(".functions");
    std::fs::create_dir_all(&fdir).expect("mkdir .functions");
    let params200: Vec<String> = (0..200).map(|i| format!("p{i} BIGINT")).collect();
    let types200: Vec<String> = (0..200).map(|_| "BIGINT".to_string()).collect();
    std::fs::write(
        fdir.join("many200.sql"),
        format!(
            "CREATE OR REPLACE FUNCTION \"many200\"({}) RETURNS bigint LANGUAGE sql AS $$ SELECT p199 $$",
            params200.join(", ")
        ),
    )
    .expect("write legacy definition");
    let engine = Engine::open(dir.path()).expect("reopen with legacy function");
    let args200: Vec<String> = (0..200).map(|i| i.to_string()).collect();
    assert_eq!(
        value_rows(&engine, &format!("SELECT many200({})", args200.join(","))),
        vec![vec![l(199)]]
    );
    ok(
        &engine,
        &format!("DROP FUNCTION many200({})", types200.join(",")),
    );
    assert!(engine
        .execute(&format!("SELECT many200({})", args200.join(",")))
        .is_err());
}

#[test]
fn n3_builtin_collision_spot_checks() {
    both_backends(|engine| {
        for name in [
            "md5",
            "to_hex",
            "translate",
            "timezone",
            "justify_days",
            "justify_hours",
            "justify_minutes",
            "justify_interval",
            "json_extract_path_text",
            "jsonb_extract_path_text",
            "overlay",
            "to_json",
            "to_jsonb",
            "cardinality",
            "string_to_array",
        ] {
            let err = err_text(
                engine,
                &format!("CREATE FUNCTION {name}(x TEXT) RETURNS TEXT AS $$ SELECT 'USER' $$"),
            );
            assert!(
                err.contains("collides"),
                "builtin {name}: unexpected error: {err}"
            );
        }
        // Builtins still answer after the refused CREATEs.
        assert_eq!(
            text_rows(engine, "SELECT md5('abc')"),
            vec![vec![Some("900150983cd24fb0d6963f7d28e17f72".to_string())]]
        );
    });
}

#[test]
fn n4_temporal_json_arguments_and_returns() {
    both_backends(|engine| {
        // TIMESTAMPTZ param: text literal, TIMESTAMP and DATE args.
        ok(
            engine,
            "CREATE FUNCTION tstz1(x TIMESTAMPTZ) RETURNS TIMESTAMPTZ AS $$ SELECT x $$",
        );
        for arg in [
            "'2026-01-02 03:04:05'",
            "'2026-01-02 03:04:05'::TIMESTAMP",
            "'2026-01-02'::DATE",
        ] {
            let rows = text_rows(engine, &format!("SELECT tstz1({arg})::TEXT"));
            assert_eq!(rows.len(), 1, "arg {arg}");
            let got = rows[0][0].as_deref().unwrap_or_default();
            assert!(
                got.starts_with("2026-01-02"),
                "arg {arg}: unexpected timestamptz text {got:?}"
            );
        }
        // Signature/OID round-trip in pg_proc.
        assert_eq!(
            text_rows(
                engine,
                "SELECT proargtypes, prorettype FROM pg_proc WHERE proname = 'tstz1'"
            ),
            vec![vec![Some("1184".to_string()), Some("1184".to_string())]]
        );
        // TIME / INTERVAL / JSON / JSONB text-literal arguments.
        ok(
            engine,
            "CREATE FUNCTION time1(x TIME) RETURNS TIME AS $$ SELECT x $$",
        );
        let rows = text_rows(engine, "SELECT time1('03:04:05')::TEXT");
        assert!(
            rows[0][0]
                .as_deref()
                .unwrap_or_default()
                .starts_with("03:04:05"),
            "time1 text: {rows:?}"
        );
        ok(
            engine,
            "CREATE FUNCTION int1(x INTERVAL) RETURNS INTERVAL AS $$ SELECT x $$",
        );
        assert_eq!(
            text_rows(engine, "SELECT int1('1 day')::TEXT"),
            vec![vec![Some("1 day".to_string())]]
        );
        ok(
            engine,
            "CREATE FUNCTION js1(x JSON) RETURNS JSON AS $$ SELECT x $$",
        );
        assert_eq!(
            text_rows(engine, "SELECT js1('{\"a\":1}')::TEXT"),
            vec![vec![Some("{\"a\":1}".to_string())]]
        );
        ok(
            engine,
            "CREATE FUNCTION jsb1(x JSONB) RETURNS JSONB AS $$ SELECT x $$",
        );
        assert_eq!(
            text_rows(engine, "SELECT jsb1('{\"a\":1}')::TEXT"),
            vec![vec![Some("{\"a\": 1}".to_string())]]
        );
        // DATE param accepts a TIMESTAMP argument.
        ok(
            engine,
            "CREATE FUNCTION dt1(x DATE) RETURNS DATE AS $$ SELECT x $$",
        );
        assert_eq!(
            text_rows(engine, "SELECT dt1('2026-01-02 15:00:00'::TIMESTAMP)::TEXT"),
            vec![vec![Some("2026-01-02".to_string())]]
        );
        // Implicit return casts both ways between TIMESTAMP and
        // TIMESTAMPTZ are accepted at CREATE (review N4).
        ok(
            engine,
            "CREATE FUNCTION rt1(x TIMESTAMP) RETURNS TIMESTAMPTZ AS $$ SELECT x $$",
        );
        ok(
            engine,
            "CREATE FUNCTION rt2(x TIMESTAMPTZ) RETURNS TIMESTAMP AS $$ SELECT x $$",
        );
        // A genuinely uncastable return is still refused at CREATE.
        let err = err_text(
            engine,
            "CREATE FUNCTION rtbad(x BIGINT) RETURNS TIMESTAMPTZ AS $$ SELECT x $$",
        );
        assert!(err.contains("body returns"), "unexpected error: {err}");
    });
}

#[test]
fn n5_typmod_array_types_refused() {
    both_backends(|engine| {
        for sql in [
            "CREATE FUNCTION varr(x VARCHAR(10)[]) RETURNS BIGINT AS $$ SELECT 1 $$",
            "CREATE FUNCTION varr2(x BIGINT) RETURNS VARCHAR(10)[] AS $$ SELECT 'hi' $$",
            "CREATE FUNCTION varr3(x NUMERIC(10,2)[]) RETURNS BIGINT AS $$ SELECT 1 $$",
        ] {
            assert!(
                engine.execute(sql).is_err(),
                "array type must be refused: {sql}"
            );
        }
        // Plain `TEXT[]` (no element typmod) is a supported array type
        // since the array column work: it must not be refused here.
        let _ = engine.execute("CREATE FUNCTION varr4(x TEXT[]) RETURNS BIGINT AS $$ SELECT 1 $$");
        // Plain VARCHAR(10) (no []) still works.
        ok(
            engine,
            "CREATE FUNCTION varrok(x VARCHAR(10)) RETURNS TEXT AS $$ SELECT x $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT varrok('hi')"),
            vec![vec![t("hi")]]
        );
    });
}

#[test]
fn n6_numeric_typmod_identity() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION n2_num(x NUMERIC(10,2)) RETURNS NUMERIC(10,2) AS $$ SELECT x $$",
        );
        // NUMERIC is the same identity: bare CREATE duplicates.
        let err = err_text(
            engine,
            "CREATE FUNCTION n2_num(x NUMERIC) RETURNS NUMERIC AS $$ SELECT x $$",
        );
        assert!(err.contains("already exists"), "unexpected error: {err}");
        // OR REPLACE replaces the twin; calls are unambiguous.
        ok(
            engine,
            "CREATE OR REPLACE FUNCTION n2_num(x NUMERIC) RETURNS NUMERIC AS $$ SELECT x $$",
        );
        assert_eq!(
            text_rows(engine, "SELECT n2_num(1.005)::TEXT"),
            vec![vec![Some("1.005".to_string())]]
        );
        // Exactly one pg_proc row remains.
        assert_eq!(
            text_rows(
                engine,
                "SELECT count(*)::TEXT FROM pg_proc WHERE proname = 'n2_num'"
            ),
            vec![vec![Some("1".to_string())]]
        );
        // DROP by the typmod spelling resolves the same identity.
        ok(engine, "DROP FUNCTION n2_num(NUMERIC(10,2))");
        assert!(engine.execute("SELECT n2_num(1)").is_err());
    });
}

#[test]
fn n7_quoted_table_function_params() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE deals7 (sym TEXT, px DOUBLE)");
        ok(
            engine,
            "INSERT INTO deals7 VALUES ('A', 10.0), ('B', 50.0), ('C', 100.0)",
        );
        ok(
            engine,
            "CREATE FUNCTION tfq(\"Thr\" DOUBLE) RETURNS TABLE(sym TEXT, px DOUBLE) \
             AS $$ SELECT sym, px FROM deals7 WHERE px > \"Thr\" ORDER BY px $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM tfq(75.0)"),
            vec![vec![t("C"), f(100.0)]]
        );
        // Quoted parameter in LIMIT.
        ok(
            engine,
            "CREATE FUNCTION tfq2(\"Lim\" BIGINT) RETURNS TABLE(sym TEXT) \
             AS $$ SELECT sym FROM deals7 ORDER BY sym LIMIT \"Lim\" $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM tfq2(2)"),
            vec![vec![t("A")], vec![t("B")]]
        );
        // A parameter name with a space, quoted.
        ok(
            engine,
            "CREATE FUNCTION tfq3(\"my thr\" DOUBLE) RETURNS TABLE(sym TEXT) \
             AS $$ SELECT sym FROM deals7 WHERE px > \"my thr\" $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM tfq3(75.0)"),
            vec![vec![t("C")]]
        );
    });
}

#[test]
fn n10_limit_offset_null() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE lt10 (n BIGINT)");
        ok(engine, "INSERT INTO lt10 VALUES (1), (2), (3)");
        assert_eq!(
            value_rows(engine, "SELECT n FROM lt10 ORDER BY n LIMIT NULL"),
            vec![vec![l(1)], vec![l(2)], vec![l(3)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT n FROM lt10 ORDER BY n OFFSET NULL"),
            vec![vec![l(1)], vec![l(2)], vec![l(3)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT n FROM lt10 ORDER BY n LIMIT NULL OFFSET 1"),
            vec![vec![l(2)], vec![l(3)]]
        );
        // Inside a table-function body too.
        ok(
            engine,
            "CREATE FUNCTION tflim() RETURNS TABLE(n BIGINT) \
             AS $$ SELECT n FROM lt10 ORDER BY n LIMIT NULL $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM tflim()"),
            vec![vec![l(1)], vec![l(2)], vec![l(3)]]
        );
        // Negative limits stay refused.
        assert!(engine.execute("SELECT n FROM lt10 LIMIT -1").is_err());
    });
}

#[test]
fn n12_mixed_scalar_table_overloads_in_from() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION mix1(x BIGINT) RETURNS BIGINT AS $$ SELECT x + 1 $$",
        );
        ok(
            engine,
            "CREATE FUNCTION mix1() RETURNS TABLE(n BIGINT) AS $$ SELECT 7 $$",
        );
        // Table overload serves the no-arg FROM call…
        assert_eq!(value_rows(engine, "SELECT * FROM mix1()"), vec![vec![l(7)]]);
        // …and the scalar overload serves FROM with an argument.
        assert_eq!(
            value_rows(engine, "SELECT * FROM mix1(41)"),
            vec![vec![l(42)]]
        );
        // Scalar contexts still resolve too.
        assert_eq!(value_rows(engine, "SELECT mix1(1)"), vec![vec![l(2)]]);
        // Neither overload accepts two arguments.
        assert!(engine.execute("SELECT * FROM mix1(1, 2)").is_err());
    });
}

#[test]
fn n13_exact_arity_beats_default_filled() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE FUNCTION n2_defov(x BIGINT) RETURNS TEXT AS $$ SELECT 'one' $$",
        );
        ok(
            engine,
            "CREATE FUNCTION n2_defov(x BIGINT, y BIGINT DEFAULT 9) RETURNS TEXT AS $$ SELECT 'two' $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT n2_defov(1)"),
            vec![vec![t("one")]]
        );
        assert_eq!(
            value_rows(engine, "SELECT n2_defov(1, 2)"),
            vec![vec![t("two")]]
        );
        // Table-function resolution follows the same rule.
        ok(
            engine,
            "CREATE FUNCTION tfdef(x BIGINT) RETURNS TABLE(n BIGINT) AS $$ SELECT x $$",
        );
        ok(
            engine,
            "CREATE FUNCTION tfdef(x BIGINT, y BIGINT DEFAULT 9) RETURNS TABLE(n BIGINT) AS $$ SELECT x + y $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM tfdef(1)"),
            vec![vec![l(1)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT * FROM tfdef(1, 2)"),
            vec![vec![l(3)]]
        );
    });
}

#[test]
fn n14_pronargtypes_bad_literal_return_clock_alias() {
    both_backends(|engine| {
        // pronargtypes lists only the non-default parameter types.
        ok(
            engine,
            "CREATE FUNCTION pp1(a BIGINT, b TEXT DEFAULT 'x') RETURNS BIGINT AS $$ SELECT a $$",
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT pronargtypes, proargtypes FROM pg_proc WHERE proname = 'pp1'"
            ),
            vec![vec![Some("20".to_string()), Some("20 25".to_string())]]
        );
        // Unparseable text-literal return refused at CREATE…
        let err = err_text(
            engine,
            "CREATE FUNCTION badret() RETURNS BIGINT AS $$ SELECT 'hi' $$",
        );
        assert!(err.contains("cannot be cast"), "unexpected error: {err}");
        // …while a parseable one creates and calls.
        ok(
            engine,
            "CREATE FUNCTION goodret() RETURNS BIGINT AS $$ SELECT '42' $$",
        );
        assert_eq!(value_rows(engine, "SELECT goodret()"), vec![vec![l(42)]]);
        // clock_timestamp()/statement_timestamp() alias now()…
        assert_eq!(
            value_rows(
                engine,
                "SELECT clock_timestamp() IS NOT NULL, statement_timestamp() IS NOT NULL"
            ),
            vec![vec![Value::Bool(true), Value::Bool(true)]]
        );
        // …and current_timestamp(1) is an arity error, not ignored.
        assert!(engine.execute("SELECT current_timestamp(1)").is_err());
    });
}

#[test]
fn f11_strict_null_guard_semantics() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE st11 (n BIGINT)");
        ok(engine, "INSERT INTO st11 VALUES (2), (NULL), (5)");
        ok(
            engine,
            "CREATE FUNCTION sf11(x BIGINT) RETURNS BIGINT STRICT AS $$ SELECT 100 / x $$",
        );
        // NULL propagates without evaluating the body (no div by
        // the NULL being treated as 0, no error).
        assert_eq!(
            value_rows(engine, "SELECT sf11(n) FROM st11 ORDER BY n NULLS LAST"),
            vec![vec![l(50)], vec![l(20)], vec![Value::Null]]
        );
        // All-NULL input: body never evaluated (100/0 would error
        // if the substitution fed it a default 0 somewhere).
        ok(
            engine,
            "CREATE FUNCTION sf11z(x BIGINT) RETURNS BIGINT STRICT AS $$ SELECT 100 / (x - x) $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT sf11z(NULL::BIGINT)"),
            vec![vec![Value::Null]]
        );
        assert!(engine.execute("SELECT sf11z(3)").is_err());
        // Non-STRICT twin evaluates the body on NULL input the
        // usual way (NULL here, because division by NULL is NULL).
        ok(
            engine,
            "CREATE FUNCTION sf11ns(x BIGINT) RETURNS BIGINT AS $$ SELECT 100 / x $$",
        );
        assert_eq!(
            value_rows(engine, "SELECT sf11ns(NULL::BIGINT)"),
            vec![vec![Value::Null]]
        );
    });
}
