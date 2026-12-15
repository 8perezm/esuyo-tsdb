//! Correlated subqueries beyond the equality-aggregate decorrelation in
//! `sql_tvf`: LIMIT 1 scalar subqueries (incl. the as-of
//! latest-row-per-key shape), LATERAL derived tables, correlated
//! subqueries in HAVING / ORDER BY / JOIN ON, mixed (non-equality)
//! EXISTS correlation, ANY/ALL over array right sides, and NATURAL JOIN.
//!
//! Expected values are computed by an independent brute-force model over
//! the same generated rows (plain Rust evaluation of the PostgreSQL
//! semantics), not by rephrasing the SQL.

use esuyo_tsdb::{Engine, Error, QueryResult, Value};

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

#[derive(Clone, Copy)]
struct Trade {
    id: i64,
    ts: &'static str,
    sym: Option<&'static str>,
    qty: Option<i64>,
    px: Option<f64>,
}

#[derive(Clone, Copy)]
struct Quote {
    ts: &'static str,
    sym: Option<&'static str>,
    bid: f64,
}

const TRADES: &[Trade] = &[
    Trade {
        id: 1,
        ts: "2024-01-01 09:00:00",
        sym: Some("AAPL"),
        qty: Some(5),
        px: Some(50.0),
    },
    Trade {
        id: 2,
        ts: "2024-01-01 10:00:00",
        sym: Some("AAPL"),
        qty: Some(1),
        px: Some(150.0),
    },
    Trade {
        id: 3,
        ts: "2024-01-01 11:00:00",
        sym: Some("MSFT"),
        qty: Some(9),
        px: Some(10.0),
    },
    Trade {
        id: 4,
        ts: "2024-01-01 12:00:00",
        sym: Some("GOOG"),
        qty: Some(3),
        px: Some(5.0),
    },
    Trade {
        id: 5,
        ts: "2024-01-01 13:00:00",
        sym: None,
        qty: Some(7),
        px: Some(500.0),
    },
    Trade {
        id: 6,
        ts: "2024-01-01 08:00:00",
        sym: Some("MSFT"),
        qty: None,
        px: None,
    },
];

const QUOTES: &[Quote] = &[
    Quote {
        ts: "2024-01-01 08:30:00",
        sym: Some("AAPL"),
        bid: 99.0,
    },
    Quote {
        ts: "2024-01-01 09:30:00",
        sym: Some("AAPL"),
        bid: 101.0,
    },
    Quote {
        ts: "2024-01-01 12:30:00",
        sym: Some("AAPL"),
        bid: 120.0,
    },
    Quote {
        ts: "2024-01-01 09:00:00",
        sym: Some("MSFT"),
        bid: 10.0,
    },
    Quote {
        ts: "2024-01-01 09:45:00",
        sym: Some("MSFT"),
        bid: 20.0,
    },
    Quote {
        ts: "2024-01-01 09:15:00",
        sym: None,
        bid: 999.0,
    },
];

fn setup(e: &Engine) {
    ok(
        e,
        "CREATE TABLE trades (id LONG, ts TIMESTAMP, sym SYMBOL, qty LONG, px DOUBLE)",
    );
    ok(
        e,
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)",
    );
    for t in TRADES {
        let sym = t
            .sym
            .map_or_else(|| "NULL".to_string(), |s| format!("'{s}'"));
        let qty = t.qty.map_or_else(|| "NULL".to_string(), |v| v.to_string());
        let px = t.px.map_or_else(|| "NULL".to_string(), |v| v.to_string());
        ok(
            e,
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
        ok(
            e,
            &format!("INSERT INTO quotes VALUES ('{}', {}, {})", q.ts, sym, q.bid),
        );
    }
}

fn id_of(v: &Value) -> i64 {
    match v {
        Value::Long(x) => *x,
        other => panic!("expected integer id, got {other:?}"),
    }
}

fn fval(v: &Value) -> Option<f64> {
    match v {
        Value::Null => None,
        Value::Float(x) => Some(*x),
        Value::Long(x) => Some(*x as f64),
        other => panic!("expected numeric/null, got {other:?}"),
    }
}

/// Latest quote (max ts) for sym with q.ts <= t.ts (string compare works
/// for the fixed-format timestamps used here).
fn model_asof(t: &Trade) -> Option<f64> {
    let sym = t.sym?;
    QUOTES
        .iter()
        .filter(|q| q.sym == Some(sym) && q.ts <= t.ts)
        .max_by(|a, b| a.ts.cmp(b.ts))
        .map(|q| q.bid)
}

/// Latest quote overall for sym.
fn model_latest(t: &Trade) -> Option<f64> {
    let sym = t.sym?;
    QUOTES
        .iter()
        .filter(|q| q.sym == Some(sym))
        .max_by(|a, b| a.ts.cmp(b.ts))
        .map(|q| q.bid)
}

#[test]
fn scalar_limit1_latest_and_asof_match_model() {
    let e = Engine::in_memory();
    setup(&e);

    // Latest-per-key (ORDER BY .. DESC LIMIT 1, equality correlation).
    let rows = value_rows(
        &e,
        "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym \
         ORDER BY q.ts DESC LIMIT 1) FROM trades t ORDER BY t.id",
    );
    assert_eq!(rows.len(), TRADES.len());
    for (row, t) in rows.iter().zip(TRADES.iter()) {
        assert_eq!(fval(&row[1]), model_latest(t), "latest for trade {}", t.id);
    }

    // As-of shape: latest quote at or before the trade time.
    let rows = value_rows(
        &e,
        "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.ts <= t.ts \
         ORDER BY q.ts DESC LIMIT 1) FROM trades t ORDER BY t.id",
    );
    assert_eq!(rows.len(), TRADES.len());
    for (row, t) in rows.iter().zip(TRADES.iter()) {
        assert_eq!(fval(&row[1]), model_asof(t), "as-of for trade {}", t.id);
    }

    // Strict bound (q.ts < t.ts): the quote exactly at trade time is
    // excluded (trade 3 at 11:00 MSFT: quotes 09:00/09:45 qualify).
    let rows = value_rows(
        &e,
        "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.ts < t.ts \
         ORDER BY q.ts DESC LIMIT 1) FROM trades t ORDER BY t.id",
    );
    for (row, t) in rows.iter().zip(TRADES.iter()) {
        let exp = t.sym.and_then(|sym| {
            QUOTES
                .iter()
                .filter(|q| q.sym == Some(sym) && q.ts < t.ts)
                .max_by(|a, b| a.ts.cmp(b.ts))
                .map(|q| q.bid)
        });
        assert_eq!(fval(&row[1]), exp, "as-of-strict for trade {}", t.id);
    }

    // LIMIT 1 in WHERE, and LIMIT 1 as the outer query's ORDER BY key.
    let rows = value_rows(
        &e,
        "SELECT t.id FROM trades t WHERE (SELECT q.bid FROM quotes q WHERE q.sym = t.sym \
         AND q.ts <= t.ts ORDER BY q.ts DESC LIMIT 1) > 100.0 ORDER BY t.id",
    );
    let exp: Vec<i64> = TRADES
        .iter()
        .filter(|t| model_asof(t).is_some_and(|b| b > 100.0))
        .map(|t| t.id)
        .collect();
    let got: Vec<i64> = rows.iter().map(|r| id_of(&r[0])).collect();
    assert_eq!(got, exp);

    let rows = value_rows(
        &e,
        "SELECT t.id FROM trades t ORDER BY \
         (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.ts <= t.ts \
          ORDER BY q.ts DESC LIMIT 1) DESC NULLS LAST, t.id",
    );
    let mut exp_trades: Vec<&Trade> = TRADES.iter().collect();
    exp_trades.sort_by(|a, b| {
        let (x, y) = (model_asof(a), model_asof(b));
        y.partial_cmp(&x)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.id.cmp(&b.id))
    });
    let exp: Vec<i64> = exp_trades.iter().map(|t| t.id).collect();
    let got: Vec<i64> = rows.iter().map(|r| id_of(&r[0])).collect();
    assert_eq!(got, exp, "ORDER BY correlated as-of scalar");

    // Through a derived outer table.
    let rows = value_rows(
        &e,
        "SELECT d.id, (SELECT q.bid FROM quotes q WHERE q.sym = d.sym AND q.ts <= d.ts \
         ORDER BY q.ts DESC LIMIT 1) FROM (SELECT id, ts, sym FROM trades) d ORDER BY d.id",
    );
    for (row, t) in rows.iter().zip(TRADES.iter()) {
        assert_eq!(fval(&row[1]), model_asof(t), "derived-outer as-of {}", t.id);
    }
}

#[test]
fn scalar_limit1_empty_and_no_match() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (id LONG, sym SYMBOL, ts TIMESTAMP)");
    ok(&e, "CREATE TABLE q (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)");
    ok(&e, "INSERT INTO t VALUES (1, 'AAPL', '2024-01-01 10:00:00'), (2, 'MSFT', '2024-01-01 10:00:00')");
    // Empty inner table: NULL everywhere, no error.
    let rows = value_rows(
        &e,
        "SELECT t.id, (SELECT qq.bid FROM q qq WHERE qq.sym = t.sym AND qq.ts <= t.ts \
         ORDER BY qq.ts DESC LIMIT 1) FROM t ORDER BY t.id",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Long(1), Value::Null],
            vec![Value::Long(2), Value::Null]
        ]
    );
}

#[test]
fn exists_mixed_correlation() {
    let e = Engine::in_memory();
    setup(&e);
    // EXISTS with a non-equality mixed conjunct (q.bid > t.px).
    let rows = value_rows(
        &e,
        "SELECT t.id FROM trades t WHERE EXISTS \
         (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.bid > t.px) ORDER BY t.id",
    );
    let exp: Vec<i64> = TRADES
        .iter()
        .filter(|t| {
            t.sym.is_some()
                && t.px.is_some()
                && QUOTES
                    .iter()
                    .any(|q| q.sym == t.sym && q.bid > t.px.unwrap())
        })
        .map(|t| t.id)
        .collect();
    let got: Vec<i64> = rows.iter().map(|r| id_of(&r[0])).collect();
    assert_eq!(got, exp);

    // NOT EXISTS mixed in the projection (three-valued position).
    let rows = value_rows(
        &e,
        "SELECT t.id, NOT EXISTS (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.bid > t.px) \
         FROM trades t ORDER BY t.id",
    );
    for (row, t) in rows.iter().zip(TRADES.iter()) {
        let ex = t.sym.is_some()
            && t.px.is_some()
            && QUOTES
                .iter()
                .any(|q| q.sym == t.sym && q.bid > t.px.unwrap());
        assert_eq!(row[1], Value::Bool(!ex), "not-exists-mixed {}", t.id);
    }
}

#[test]
fn lateral_derived_tables_match_model() {
    let e = Engine::in_memory();
    setup(&e);

    // Comma LATERAL: fan-out per trade to matching quotes with bid > 100.
    let rows = value_rows(
        &e,
        "SELECT t.id, s.bid FROM trades t, LATERAL \
         (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.bid > 100.0) s \
         ORDER BY t.id, s.bid",
    );
    let mut exp: Vec<(i64, f64)> = Vec::new();
    for t in TRADES {
        if let Some(sym) = t.sym {
            for q in QUOTES
                .iter()
                .filter(|q| q.sym == Some(sym) && q.bid > 100.0)
            {
                exp.push((t.id, q.bid));
            }
        }
    }
    exp.sort_by_key(|x| x.0);
    let got: Vec<(i64, f64)> = rows
        .iter()
        .map(|r| (id_of(&r[0]), fval(&r[1]).unwrap()))
        .collect();
    assert_eq!(got, exp);

    // LEFT JOIN LATERAL .. ON true with an aggregate subquery.
    let rows = value_rows(
        &e,
        "SELECT t.id, s.mb FROM trades t LEFT JOIN LATERAL \
         (SELECT max(q.bid) AS mb FROM quotes q WHERE q.sym = t.sym) s ON true ORDER BY t.id",
    );
    assert_eq!(rows.len(), TRADES.len());
    for (row, t) in rows.iter().zip(TRADES.iter()) {
        let exp = t.sym.and_then(|sym| {
            QUOTES
                .iter()
                .filter(|q| q.sym == Some(sym))
                .map(|q| q.bid)
                .reduce(f64::max)
        });
        assert_eq!(fval(&row[1]), exp, "left-lateral max {}", t.id);
    }

    // JOIN LATERAL .. ON condition over the lateral alias.
    let rows = value_rows(
        &e,
        "SELECT t.id, s.bid FROM trades t JOIN LATERAL \
         (SELECT q.bid FROM quotes q WHERE q.sym = t.sym) s ON s.bid > t.px \
         ORDER BY t.id, s.bid",
    );
    let mut exp: Vec<(i64, f64)> = Vec::new();
    for t in TRADES {
        if let (Some(sym), Some(px)) = (t.sym, t.px) {
            for q in QUOTES.iter().filter(|q| q.sym == Some(sym) && q.bid > px) {
                exp.push((t.id, q.bid));
            }
        }
    }
    exp.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.partial_cmp(&b.1).unwrap()));
    let got: Vec<(i64, f64)> = rows
        .iter()
        .map(|r| (id_of(&r[0]), fval(&r[1]).unwrap()))
        .collect();
    assert_eq!(got, exp);

    // Per-trade LIMIT inside LATERAL (latest two quotes per symbol).
    let rows = value_rows(
        &e,
        "SELECT t.id, s.bid FROM trades t, LATERAL \
         (SELECT q.bid FROM quotes q WHERE q.sym = t.sym ORDER BY q.ts DESC LIMIT 2) s \
         ORDER BY t.id, s.bid",
    );
    let mut exp: Vec<(i64, f64)> = Vec::new();
    for t in TRADES {
        if let Some(sym) = t.sym {
            let mut qs: Vec<&Quote> = QUOTES.iter().filter(|q| q.sym == Some(sym)).collect();
            qs.sort_by(|a, b| b.ts.cmp(a.ts));
            for q in qs.into_iter().take(2) {
                exp.push((t.id, q.bid));
            }
        }
    }
    exp.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.partial_cmp(&b.1).unwrap()));
    let got: Vec<(i64, f64)> = rows
        .iter()
        .map(|r| (id_of(&r[0]), fval(&r[1]).unwrap()))
        .collect();
    assert_eq!(got, exp);

    // Uncorrelated LATERAL derived table behaves as a cross join.
    let rows = value_rows(
        &e,
        "SELECT count(*) FROM trades t, LATERAL (SELECT q.bid FROM quotes q) s",
    );
    assert_eq!(
        rows,
        vec![vec![Value::Long(TRADES.len() as i64 * QUOTES.len() as i64)]]
    );
}

#[test]
fn having_and_join_on_correlated() {
    let e = Engine::in_memory();
    setup(&e);

    // HAVING correlated scalar aggregate (group key = correlation key).
    let rows = value_rows(
        &e,
        "SELECT t.sym, count(*) FROM trades t GROUP BY t.sym \
         HAVING (SELECT max(q.bid) FROM quotes q WHERE q.sym = t.sym) > 100.0 ORDER BY t.sym",
    );
    // AAPL max bid 120 > 100 (count 2); MSFT max 20; NULL sym group has none.
    assert_eq!(
        text_rows(
            &e,
            "SELECT t.sym, count(*) FROM trades t GROUP BY t.sym \
             HAVING (SELECT max(q.bid) FROM quotes q WHERE q.sym = t.sym) > 100.0 ORDER BY t.sym"
        ),
        vec![vec![Some("AAPL".to_string()), Some("2".to_string())]]
    );
    assert_eq!(rows.len(), 1);

    // JOIN ON correlated scalar: only trades whose symbol's max level
    // exceeds the joined quote bid survive... (levels table here)
    ok(&e, "CREATE TABLE levels (sym SYMBOL, lvl LONG)");
    ok(
        &e,
        "INSERT INTO levels VALUES ('AAPL', 10), ('AAPL', 30), ('MSFT', 5)",
    );
    let rows = value_rows(
        &e,
        "SELECT t.id, q.bid FROM trades t JOIN quotes q ON q.sym = t.sym \
         AND q.bid > (SELECT max(l.lvl) FROM levels l WHERE l.sym = t.sym) \
         ORDER BY t.id, q.bid",
    );
    let lvls: [(Option<&str>, i64); 3] =
        [(Some("AAPL"), 10), (Some("AAPL"), 30), (Some("MSFT"), 5)];
    let mut exp: Vec<(i64, f64)> = Vec::new();
    for t in TRADES {
        if let Some(sym) = t.sym {
            let mx = lvls
                .iter()
                .filter(|(s, _)| *s == Some(sym))
                .map(|(_, v)| *v)
                .max();
            if let Some(mx) = mx {
                for q in QUOTES
                    .iter()
                    .filter(|q| q.sym == Some(sym) && q.bid > mx as f64)
                {
                    exp.push((t.id, q.bid));
                }
            }
        }
    }
    exp.sort_by_key(|x| x.0);
    let got: Vec<(i64, f64)> = rows
        .iter()
        .map(|r| (id_of(&r[0]), fval(&r[1]).unwrap()))
        .collect();
    assert_eq!(got, exp);
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Tri {
    T,
    F,
    N,
}

fn tri_cmp(op: &str, l: Option<i64>, r: Option<i64>) -> Tri {
    let (Some(l), Some(r)) = (l, r) else {
        return Tri::N;
    };
    let t = match op {
        "=" => l == r,
        "<>" => l != r,
        ">" => l > r,
        ">=" => l >= r,
        "<" => l < r,
        "<=" => l <= r,
        _ => unreachable!(),
    };
    if t {
        Tri::T
    } else {
        Tri::F
    }
}

fn tri_any(op: &str, l: Option<i64>, elems: &[Option<i64>]) -> Tri {
    if elems.is_empty() {
        return Tri::F;
    }
    let mut saw_null = false;
    for e in elems {
        match tri_cmp(op, l, *e) {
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
}

fn tri_all(op: &str, l: Option<i64>, elems: &[Option<i64>]) -> Tri {
    if elems.is_empty() {
        return Tri::T;
    }
    let mut saw_null = false;
    for e in elems {
        match tri_cmp(op, l, *e) {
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

fn tri_value(t: Tri) -> Value {
    match t {
        Tri::T => Value::Bool(true),
        Tri::F => Value::Bool(false),
        Tri::N => Value::Null,
    }
}

#[test]
fn any_all_array_literals_all_operators() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE o (id LONG, qty LONG)");
    ok(&e, "INSERT INTO o VALUES (1, 5), (2, NULL), (3, 9)");
    let sets: [(&str, Vec<Option<i64>>); 4] = [
        ("ARRAY[3, 9]", vec![Some(3), Some(9)]),
        ("ARRAY[3, NULL]", vec![Some(3), None]),
        ("ARRAY[]::bigint[]", vec![]),
        ("ARRAY[NULL]", vec![None]),
    ];
    for (arr_sql, elems) in &sets {
        for op in ["=", "<>", ">", ">=", "<", "<="] {
            for any in [true, false] {
                let q = if any { "ANY" } else { "ALL" };
                let sql = format!("SELECT o.id, o.qty {op} {q}({arr_sql}) FROM o ORDER BY o.id");
                let rows = value_rows(&e, &sql);
                for (row, qty) in rows.iter().zip([Some(5), None, Some(9)]) {
                    let exp = if any {
                        tri_any(op, qty, elems)
                    } else {
                        tri_all(op, qty, elems)
                    };
                    assert_eq!(row[1], tri_value(exp), "{sql} qty={qty:?}");
                }
                // WHERE position keeps only TRUE rows.
                let sqlw =
                    format!("SELECT o.id FROM o WHERE o.qty {op} {q}({arr_sql}) ORDER BY o.id");
                let rows = value_rows(&e, &sqlw);
                let exp_ids: Vec<i64> = [1i64, 2, 3]
                    .into_iter()
                    .zip([Some(5), None, Some(9)])
                    .filter(|(_, qty)| {
                        (if any {
                            tri_any(op, *qty, elems)
                        } else {
                            tri_all(op, *qty, elems)
                        }) == Tri::T
                    })
                    .map(|(id, _)| id)
                    .collect();
                let got: Vec<i64> = rows.iter().map(|r| id_of(&r[0])).collect();
                assert_eq!(got, exp_ids, "{sqlw}");
            }
        }
    }
}

#[test]
fn any_all_array_column() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE a (id LONG, vals TEXT, qty LONG)");
    ok(
        &e,
        "INSERT INTO a VALUES (1, '{a,c}', 5), (2, '{}', 5), (3, '{x,NULL}', 5)",
    );
    let rows = value_rows(&e, "SELECT a.id, 'b' > ANY (a.vals) FROM a ORDER BY a.id");
    // 'b' > 'a' true; empty -> false; 'b' > 'x' false, > NULL null -> null.
    assert_eq!(rows[0][1], Value::Bool(true));
    assert_eq!(rows[1][1], Value::Bool(false));
    assert_eq!(rows[2][1], Value::Null);
    let rows = value_rows(
        &e,
        "SELECT a.id FROM a WHERE 'b' <= ALL (a.vals) ORDER BY a.id",
    );
    // row1: 'b'<='a' false; row2 empty -> true; row3: 'b'<='x' true, <='NULL' null -> null (filtered)
    let got: Vec<i64> = rows.iter().map(|r| id_of(&r[0])).collect();
    assert_eq!(got, vec![2]);
}

#[test]
fn natural_join_matches_using() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE n1 (sym SYMBOL, v LONG)");
    ok(&e, "CREATE TABLE n2 (sym SYMBOL, w LONG)");
    ok(
        &e,
        "INSERT INTO n1 VALUES ('AAPL', 1), ('MSFT', 2), (NULL, 3)",
    );
    ok(
        &e,
        "INSERT INTO n2 VALUES ('AAPL', 10), ('AAPL', 20), ('GOOG', 30), (NULL, 40)",
    );
    let natural = text_rows(&e, "SELECT sym, v, w FROM n1 NATURAL JOIN n2 ORDER BY v, w");
    let using = text_rows(
        &e,
        "SELECT sym, v, w FROM n1 JOIN n2 USING (sym) ORDER BY v, w",
    );
    assert_eq!(natural, using);
    assert_eq!(
        natural,
        vec![
            vec![
                Some("AAPL".to_string()),
                Some("1".to_string()),
                Some("10".to_string())
            ],
            vec![
                Some("AAPL".to_string()),
                Some("1".to_string()),
                Some("20".to_string())
            ],
        ]
    );
    // LEFT NATURAL JOIN keeps unmatched left rows with NULL right columns.
    let rows = text_rows(
        &e,
        "SELECT sym, v, w FROM n1 NATURAL LEFT JOIN n2 ORDER BY v, w",
    );
    assert_eq!(rows.len(), 4);
    assert_eq!(
        rows,
        vec![
            vec![
                Some("AAPL".to_string()),
                Some("1".to_string()),
                Some("10".to_string())
            ],
            vec![
                Some("AAPL".to_string()),
                Some("1".to_string()),
                Some("20".to_string())
            ],
            vec![Some("MSFT".to_string()), Some("2".to_string()), None],
            vec![None, Some("3".to_string()), None],
        ]
    );
}

#[test]
fn refused_shapes_still_error_clearly() {
    let e = Engine::in_memory();
    setup(&e);
    // Non-aggregate scalar without LIMIT: cardinality cannot be
    // reproduced by a join decorrelation; stays a clear refusal.
    let err = e
        .execute("SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym) FROM trades t")
        .expect_err("non-limit non-aggregate scalar");
    assert!(matches!(err, Error::Unsupported(_)), "got {err:?}");
}
