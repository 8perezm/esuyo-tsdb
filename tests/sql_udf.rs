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
        // Scalar function cannot be called in FROM as a table
        // function (and vice versa below in the scalar tests).
        ok(
            engine,
            "CREATE FUNCTION one() RETURNS LONG AS $$ SELECT 1 $$",
        );
        assert!(engine.execute("SELECT * FROM one()").is_err());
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
