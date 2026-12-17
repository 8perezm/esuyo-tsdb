//! Task N5 (design `docs/design/NUMERIC-TYPES.md` §8.2, decision D4):
//! decimal literals (`.*`/`e*`) type as PostgreSQL `numeric` (OID 1700)
//! while integer literals that fit in `i64` stay `bigint`. This file proves
//! the observable behaviour: exact numeric arithmetic, PG wire display,
//! `i64`/numeric integer tiering, and that DOUBLE/REAL columns keep working
//! through INSERT, COPY and (un)typed prepared-statement parameters.
//!
//! The planning-time fold that keeps decimal literals off the slow
//! per-row `Decimal` path for float columns is asserted in
//! `src/sql/plan.rs` (`n5_decimal_literal_folds_to_float_for_float_column`).

use esuyo_tsdb::{Decimal, Engine, QueryResult, SqlType, Value};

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

fn value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

fn dec(s: &str) -> Value {
    Value::Numeric(Decimal::parse(s).expect("decimal literal"))
}

fn float_engine() -> Engine {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE, r REAL)");
    e
}

/// A bare decimal literal is `Value::Numeric`, renders with its lexical
/// scale, and reports a `SqlType::Numeric` result column (OID 1700 on the
/// wire — asserted separately in `src/pg/mod.rs`).
#[test]
fn decimal_literals_type_as_numeric() {
    let e = Engine::in_memory();
    for (sql, literal, text) in [
        ("SELECT 1.5", "1.5", "1.5"),
        ("SELECT -0.25", "-0.25", "-0.25"),
        ("SELECT 2.500", "2.500", "2.500"),
        ("SELECT 1e2", "1e2", "100"),
    ] {
        assert_eq!(
            value_rows(&e, sql),
            vec![vec![dec(literal)]],
            "{sql}: decimal literal must be Numeric"
        );
        assert_eq!(text_rows(&e, sql), vec![vec![some(text)]], "{sql}");
        match ok(&e, sql) {
            QueryResult::Rows(rs) => assert!(
                matches!(rs.column_types.first(), Some(SqlType::Numeric(_))),
                "{sql}: result type must be Numeric, got {:?}",
                rs.column_types
            ),
            other => panic!("{other:?}"),
        }
    }
}

/// Integer literals that fit in `i64` stay `Long`; those that overflow
/// promote to numeric (D4), matching PG's int8 -> numeric promotion.
#[test]
fn integer_literal_tiering() {
    let e = Engine::in_memory();
    assert_eq!(value_rows(&e, "SELECT 42"), vec![vec![Value::Long(42)]]);
    assert_eq!(
        value_rows(&e, "SELECT 9223372036854775807"),
        vec![vec![Value::Long(i64::MAX)]]
    );
    assert_eq!(
        value_rows(&e, "SELECT 9223372036854775808"),
        vec![vec![dec("9223372036854775808")]]
    );
    assert_eq!(
        text_rows(&e, "SELECT 42"),
        vec![vec![some("42")]],
        "in-range integers keep their bigint rendering"
    );
}

/// Numeric-vs-numeric arithmetic is exact (never routed through f64).
#[test]
fn numeric_literal_arithmetic_is_exact() {
    let e = Engine::in_memory();
    assert_eq!(text_rows(&e, "SELECT 0.1 + 0.2"), vec![vec![some("0.3")]]);
    assert_eq!(text_rows(&e, "SELECT 1.5 * 2"), vec![vec![some("3.0")]]);
    assert_eq!(
        text_rows(&e, "SELECT 5.0 / 2"),
        vec![vec![some("2.5000000000000000")]]
    );
    // Mixed int/numeric stays exact too.
    assert_eq!(text_rows(&e, "SELECT 1 + 0.5"), vec![vec![some("1.5")]]);
}

/// Decimal literals paired with DOUBLE/REAL columns still produce the
/// correct values and predicates (they are folded to f64 at planning time;
/// the plan-level assertions live in `src/sql/plan.rs`).
#[test]
fn float_columns_accept_decimal_literals_in_predicates_and_arithmetic() {
    let e = float_engine();
    ok(
        &e,
        "INSERT INTO t VALUES \
         ('2026-12-11 10:00:00', 10.0, 2.5), \
         ('2026-12-11 10:01:00', 20.0, 3.5)",
    );
    // Arithmetic against a folded float literal.
    assert_eq!(
        value_rows(&e, "SELECT px + 0.5 FROM t ORDER BY ts"),
        vec![vec![Value::Float(10.5)], vec![Value::Float(20.5)]]
    );
    // Comparison against a folded float literal keeps pruned/scan path.
    assert_eq!(
        value_rows(&e, "SELECT px FROM t WHERE px > 15.0 ORDER BY ts"),
        vec![vec![Value::Float(20.0)]]
    );
    // REAL column paired with a decimal literal.
    assert_eq!(
        value_rows(&e, "SELECT r * 2.0 FROM t ORDER BY ts"),
        vec![vec![Value::Float(5.0)], vec![Value::Float(7.0)]]
    );
    // A decimal literal stored into a float column rounds via f64, as before.
    ok(&e, "INSERT INTO t VALUES ('2026-12-11 10:02:00', 0.1, 0.1)");
    assert_eq!(
        text_rows(&e, "SELECT px, r FROM t WHERE ts = '2026-12-11 10:02:00'"),
        vec![vec![some("0.1"), some("0.1")]],
        "float columns keep their f64/f32 rendering after N5"
    );
}

/// N5: every decimal literal inserted into a DOUBLE column must land on
/// exactly the same f64 bits as Rust's correctly-rounded
/// `str::parse::<f64>`, including long/extreme literals — except a bare
/// numeric zero, which PostgreSQL stores unsigned (`-0.0` → `+0.0`).
#[test]
fn stored_double_bits_match_str_parse() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE tf (id LONG, px DOUBLE)");

    let mut state: u64 = 0xd1b5_4a32_d192_ed03;
    let mut rand = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    let mut literals: Vec<String> = vec![
        "-0.0".into(),
        "0.0".into(),
        "0.1".into(),
        "2.5".into(),
        "-2.5".into(),
        "9007199254740993".into(),
        "0.1000000000000000055511151231257827021181583404541015625".into(),
        "1.7976931348623157e308".into(),
        "2.2250738585072014e-308".into(),
        "5e-324".into(),
        "1e-400".into(),
        "-1e-400".into(),
        "1e400".into(),
        "3.141592653589793238462643383279502884197169399375105820974944592307816406286".into(),
    ];
    for _ in 0..600 {
        let ndigits = 1 + (rand() % 25) as usize;
        let mut digits = String::with_capacity(ndigits);
        digits.push(char::from(b'1' + (rand() % 9) as u8));
        for _ in 1..ndigits {
            digits.push(char::from(b'0' + (rand() % 10) as u8));
        }
        let point = 1 + (rand() % ndigits as u64) as usize;
        let exp = (rand() % 60) as i64 - 30;
        let sign = if rand() % 2 == 0 { "" } else { "-" };
        let mantissa = if point == ndigits {
            digits.clone()
        } else {
            format!("{}.{}", &digits[..point], &digits[point..])
        };
        literals.push(format!("{sign}{mantissa}e{exp:+}"));
    }

    // Insert in modest batches so the fast multi-row VALUES parser stays
    // well inside its depth/size bounds.
    for (batch_idx, batch) in literals.chunks(50).enumerate() {
        let values = batch
            .iter()
            .enumerate()
            .map(|(i, lit)| format!("({}, {})", batch_idx * 50 + i, lit))
            .collect::<Vec<_>>()
            .join(", ");
        ok(&e, &format!("INSERT INTO tf VALUES {values}"));
    }

    let rows = value_rows(&e, "SELECT px FROM tf ORDER BY id");
    assert_eq!(rows.len(), literals.len(), "every literal was stored");
    for (lit, row) in literals.iter().zip(rows.iter()) {
        let parsed: f64 = lit
            .parse()
            .unwrap_or_else(|_| panic!("bad literal {lit:?}"));
        // A bare numeric zero is unsigned (PostgreSQL numeric-to-float8
        // cast; verified against PG 18.7): `-0.0` stores as `+0.0` even
        // though `str::parse` keeps the sign. A nonzero literal that
        // underflows to zero (e.g. `-1e-400`) keeps its sign.
        let expected = if parsed == 0.0
            && lit
                .split(['e', 'E'])
                .next()
                .unwrap_or(lit)
                .trim_start_matches(['+', '-'])
                .bytes()
                .all(|b| b == b'0' || b == b'.' || b == b'_')
        {
            0.0
        } else {
            parsed
        };
        let got = match &row[0] {
            Value::Float(f) => *f,
            other => panic!("{lit:?}: expected Float, got {other:?}"),
        };
        assert_eq!(
            got.to_bits(),
            expected.to_bits(),
            "{lit:?}: stored {got:?} ({:016x}) vs parsed {expected:?} ({:016x})",
            got.to_bits(),
            expected.to_bits()
        );
    }

    // Explicitly pin PG parity for the bare numeric zero: `-0.0` stores
    // as unsigned `+0.0` (a string `'-0.0'::float8` cast keeps `-0.0`).
    let minus_zero = match value_rows(&e, "SELECT px FROM tf WHERE id = 0")[0][0] {
        Value::Float(f) => f.to_bits(),
        ref other => panic!("expected Float, got {other:?}"),
    };
    assert_eq!(
        minus_zero,
        (0.0f64).to_bits(),
        "bare numeric -0.0 must store as +0.0 (PG parity)"
    );
}

/// Decimal constants compared against an integer column stay on the exact
/// numeric path: they are never folded to f64, so values around 2^53 (where
/// f64 loses integer precision) still compare exactly.
#[test]
fn integer_column_decimal_constants_stay_exact() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE q (ts TIMESTAMP, qty LONG)");
    ok(
        &e,
        "INSERT INTO q VALUES \
         ('2026-12-11 10:00:00', 1), \
         ('2026-12-11 10:01:00', 2), \
         ('2026-12-11 10:02:00', 3), \
         ('2026-12-11 10:03:00', 9), \
         ('2026-12-11 10:04:00', 10), \
         ('2026-12-11 10:05:00', 9007199254740992), \
         ('2026-12-11 10:06:00', 9007199254740993)",
    );

    let qty = |sql: &str| -> Vec<i64> {
        value_rows(&e, sql)
            .into_iter()
            .map(|r| match r[0] {
                Value::Long(n) => n,
                ref other => panic!("expected Long, got {other:?}"),
            })
            .collect()
    };

    assert_eq!(
        qty("SELECT qty FROM q WHERE qty > 2.5 ORDER BY ts"),
        vec![3, 9, 10, 9007199254740992, 9007199254740993]
    );
    assert_eq!(
        qty("SELECT qty FROM q WHERE qty IN (1.5, 2) ORDER BY ts"),
        vec![2]
    );
    assert_eq!(
        qty("SELECT qty FROM q WHERE qty BETWEEN 0.5 AND 9.5 ORDER BY ts"),
        vec![1, 2, 3, 9]
    );
    // 2^53 + 1 is distinct from 2^53 as a decimal constant; an f64 fold
    // would collapse 9007199254740993.0 to 9007199254740992.0 and match
    // both rows. Exact numeric comparison must pick only the exact row.
    assert_eq!(
        qty("SELECT qty FROM q WHERE qty = 9007199254740993.0 ORDER BY ts"),
        vec![9007199254740993]
    );
    assert_eq!(
        qty("SELECT qty FROM q WHERE qty > 9007199254740992.5 ORDER BY ts"),
        vec![9007199254740993]
    );
    // Guard: an IN list of *integer* constants must be left untouched by
    // the numeric fold (it must never be emptied).
    assert_eq!(
        text_rows(&e, "SELECT 1 IN (1, 2, 3)"),
        vec![vec![some("t")]]
    );
    assert_eq!(
        qty("SELECT qty FROM q WHERE qty IN (1, 2, 3, NULL) ORDER BY ts"),
        vec![1, 2, 3]
    );
}

/// Prepared-statement parameters keep their typed decode paths: OID
/// 700/701/1700 are unaffected by N5 and INSERT into float columns works.
#[test]
fn prepared_params_into_float_columns() {
    let e = float_engine();
    // Typed float8 + float4 params.
    e.execute_params_typed(
        "INSERT INTO t VALUES ($1, $2, $3)",
        &[
            Value::Timestamp(1_765_440_000_000_000_000),
            Value::Float(30.5),
            Value::Float(4.5),
        ],
        &[Some(1114), Some(701), Some(700)],
    )
    .expect("typed float params insert");
    // Typed numeric param into a float column.
    e.execute_params_typed(
        "INSERT INTO t VALUES ($1, $2, $3)",
        &[
            Value::Timestamp(1_765_440_001_000_000_000),
            dec("40.25"),
            dec("5.25"),
        ],
        &[Some(1114), Some(1700), Some(1700)],
    )
    .expect("typed numeric params insert");
    // Untyped text params with a decimal point follow literal typing
    // (Numeric) and are then coerced by the float target column.
    e.execute_params_typed(
        "INSERT INTO t VALUES ($1, $2, $3)",
        &[
            Value::Timestamp(1_765_440_002_000_000_000),
            Value::Text("50.75".into()),
            Value::Text("6.25".into()),
        ],
        &[Some(1114), None, None],
    )
    .expect("untyped decimal text params insert");
    assert_eq!(
        value_rows(&e, "SELECT px, r FROM t ORDER BY ts"),
        vec![
            vec![Value::Float(30.5), Value::Float(4.5)],
            vec![Value::Float(40.25), Value::Float(5.25)],
            vec![Value::Float(50.75), Value::Float(6.25)],
        ]
    );
}

/// COPY FROM STDIN into DOUBLE/REAL columns parses cell text using the
/// declared column types, so N5's literal typing must not affect it.
#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread")]
async fn copy_into_float_columns() {
    use std::sync::Arc;

    use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
    use futures::SinkExt;

    let engine = Arc::new(float_engine());
    let server = pg_start(
        Arc::clone(&engine),
        PgConfig {
            result_memory_limit_bytes: 0,
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".into(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 5,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: None,
            copy_chunk_rows: 2,
            ..Default::default()
        },
    )
    .await
    .expect("pg start");
    let port = server.local_addr().port();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        tokio_postgres::NoTls,
    )
    .await
    .expect("connect");
    let connection = tokio::spawn(connection);
    let data = "2026-12-11 10:00:00\t1.5\t2.5\n2026-12-11 10:01:00\t3.5\t4.5\n";
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY t FROM STDIN")
        .await
        .expect("copy");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from_static(data.as_bytes()))
        .await
        .expect("send");
    sink.finish().await.expect("finish");
    drop(client);
    let _ = connection.await;
    server.shutdown().await;

    assert_eq!(
        value_rows(&engine, "SELECT px, r FROM t ORDER BY ts"),
        vec![
            vec![Value::Float(1.5), Value::Float(2.5)],
            vec![Value::Float(3.5), Value::Float(4.5)],
        ]
    );
}

// ---------------------------------------------------------------------------
// Fast multi-row INSERT: the N5 literal typing regression fix.
// ---------------------------------------------------------------------------

/// The value a DOUBLE column must store for a decimal literal: exactly the
/// bits of N5's numeric-to-float8 conversion. A bare numeric zero is
/// unsigned in PostgreSQL (`-0.0` stores as `+0.0`; only a string cast
/// `'-0.0'::float8` keeps the sign), and `Decimal::to_f64` already
/// converts a zero coefficient to `+0.0`.
fn n5_float(literal: &str) -> f64 {
    Decimal::parse(literal).expect("decimal literal").to_f64()
}

/// A multi-row literal INSERT (the fast `parse_fast_insert`/`push_fast_row`
/// path) into DOUBLE/REAL must round every decimal literal to exactly the
/// same bits as the numeric-to-float conversion. This covers hard rounding
/// boundaries, signed exponents, huge digit counts and signed zero.
#[test]
fn fast_insert_float_literals_are_bit_identical_to_numeric_to_float() {
    let mut cases: Vec<String> = vec![
        "0.1".into(),
        "0.2".into(),
        "0.3".into(),
        "1.5".into(),
        "2.5".into(),
        "9007199254740993".into(), // 2^53 + 1 (ties-to-even down)
        "9007199254740992".into(), // 2^53 exactly
        "0.1000000000000000055511151231257827021181583404541015625".into(),
        "1.7976931348623157e308".into(),  // near f64::MAX
        "2.2250738585072014e-308".into(), // smallest normal
        "5e-324".into(),                  // smallest subnormal
        "1e-400".into(),                  // underflows to +0.0
        "1e400".into(),                   // overflows to +inf
        "123456789012345678901234567890.123456789".into(),
        "-123456789012345678901234567890.123456789".into(),
        "3.141592653589793238462643383279502884197169399375105820974944592307816406286".into(),
        "-0.0".into(),
        "-0.000".into(),
        "-1.5e-3".into(),
        "1e2".into(),
        ".5".into(),
        "+2.75".into(),
        "1_000.5".into(), // PG16 digit separator
    ];
    // A long, deterministic sweep with varying digit counts and exponents.
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut rand = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for _ in 0..400 {
        let n = 1 + (rand() % 60) as usize;
        let mut digits = String::with_capacity(n);
        digits.push(char::from(b'1' + (rand() % 9) as u8));
        for _ in 1..n {
            digits.push(char::from(b'0' + (rand() % 10) as u8));
        }
        let point = 1 + (rand() % n as u64) as usize;
        let exp = (rand() % 700) as i64 - 350;
        let sign = if rand() % 2 == 0 { "" } else { "-" };
        let mantissa = if point == n {
            digits.clone()
        } else {
            format!("{}.{}", &digits[..point], &digits[point..])
        };
        cases.push(format!("{sign}{mantissa}e{exp:+}"));
    }

    let e = float_engine();
    let values: Vec<String> = cases
        .iter()
        .map(|s| format!("('2026-01-01', {s}, {s})"))
        .collect();
    ok(&e, &format!("INSERT INTO t VALUES {}", values.join(",")));
    let rows = value_rows(&e, "SELECT px, r FROM t");
    assert_eq!(rows.len(), cases.len(), "every row must be inserted");
    for (literal, row) in cases.iter().zip(rows) {
        let expected = n5_float(literal);
        match (&row[0], &row[1]) {
            (Value::Float(px), Value::Float(r)) => {
                assert_eq!(
                    px.to_bits(),
                    expected.to_bits(),
                    "DOUBLE literal {literal}: got {px:?}, expected {expected:?}"
                );
                assert_eq!(
                    r.to_bits(),
                    ((expected as f32) as f64).to_bits(),
                    "REAL literal {literal}: got {r:?}"
                );
            }
            other => panic!("literal {literal}: unexpected row {other:?}"),
        }
    }
}

/// Numeric columns keep the exact literal value (lexical scale included),
/// and integer targets keep PG's half-away-from-zero rounding — the fast
/// path must not route either through f64.
#[test]
fn fast_insert_decimal_literals_keep_numeric_exactness() {
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE n (ts TIMESTAMP, v NUMERIC(38,20), q LONG)",
    );
    ok(
        &e,
        "INSERT INTO n VALUES \
         ('2026-01-01', 0.1, 2.5), \
         ('2026-01-01', 1.23456789012345678901, 1.5), \
         ('2026-01-01', -0.0, -2.5)",
    );
    assert_eq!(
        text_rows(&e, "SELECT v, q FROM n ORDER BY ts"),
        vec![
            vec![some("0.10000000000000000000"), some("3")],
            vec![some("1.23456789012345678901"), some("2")],
            vec![some("0.00000000000000000000"), some("-3")],
        ]
    );
}

/// Overflow that the numeric-to-float conversion rejects must stay an
/// error through the fast multi-row INSERT path (no silent infinity).
#[test]
fn fast_insert_overflowing_decimal_literal_is_an_error() {
    let e = float_engine();
    let huge_exp = format!("INSERT INTO t VALUES ('2026-01-01', 1e{})", "9".repeat(32));
    let err = e.execute(&huge_exp).expect_err("overflow must fail");
    let msg = format!("{err}");
    assert!(
        msg.contains("overflow") || msg.contains("numeric"),
        "unexpected error: {err}"
    );
    assert_eq!(
        value_rows(&e, "SELECT COUNT(*) FROM t"),
        vec![vec![Value::Long(0)]],
        "a failed INSERT must not store rows"
    );
}
