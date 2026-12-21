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

/// An aggregate subquery always yields exactly one row, even over an
/// empty group. A comma/CROSS LATERAL must therefore keep every outer
/// row: COUNT becomes 0 and the other aggregates NULL (review D1).
#[test]
fn lateral_aggregate_empty_group_keeps_outer_row() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE lo2 (id LONG, k LONG)");
    ok(&e, "CREATE TABLE li2 (k LONG, v LONG)");
    ok(&e, "INSERT INTO lo2 VALUES (1, 1), (2, 2), (3, 1)");
    ok(&e, "INSERT INTO li2 VALUES (1, 10), (1, 20)");

    // Comma LATERAL: the k=2 outer row has no inner group.
    let rows = value_rows(
        &e,
        "SELECT o.id, s.c, s.cv, s.m, s.s FROM lo2 o, LATERAL \
         (SELECT count(*) AS c, count(i.v) AS cv, max(i.v) AS m, sum(i.v) AS s \
          FROM li2 i WHERE i.k = o.k) s ORDER BY o.id",
    );
    assert_eq!(rows.len(), 3, "outer row dropped on empty group: {rows:?}");
    assert_eq!(id_of(&rows[0][0]), 1);
    assert_eq!(rows[0][1], Value::Long(2));
    assert_eq!(rows[0][2], Value::Long(2));
    assert_eq!(fval(&rows[0][3]), Some(20.0));
    assert!(
        !matches!(rows[0][4], Value::Null),
        "sum over a non-empty group"
    );
    assert_eq!(id_of(&rows[1][0]), 2);
    assert_eq!(rows[1][1], Value::Long(0), "count(*) on empty group");
    assert_eq!(rows[1][2], Value::Long(0), "count(v) on empty group");
    assert_eq!(fval(&rows[1][3]), None, "max on empty group");
    assert_eq!(rows[1][4], Value::Null, "sum on empty group");
    assert_eq!(id_of(&rows[2][0]), 3);
    assert_eq!(rows[2][1], Value::Long(2));

    // CROSS JOIN LATERAL and LEFT JOIN LATERAL ... ON true agree.
    for from in [
        "lo2 o CROSS JOIN LATERAL (SELECT count(*) AS c FROM li2 i WHERE i.k = o.k) s",
        "lo2 o LEFT JOIN LATERAL (SELECT count(*) AS c FROM li2 i WHERE i.k = o.k) s ON true",
    ] {
        let sql = format!("SELECT o.id, s.c FROM {from} ORDER BY o.id");
        let rows = value_rows(&e, &sql);
        assert_eq!(
            rows,
            vec![
                vec![Value::Long(1), Value::Long(2)],
                vec![Value::Long(2), Value::Long(0)],
                vec![Value::Long(3), Value::Long(2)],
            ],
            "{sql}"
        );
    }

    // Scalar aggregate subqueries in the SELECT list already match PG.
    let rows = value_rows(
        &e,
        "SELECT o.id, (SELECT count(*) FROM li2 i WHERE i.k = o.k), \
         (SELECT max(i.v) FROM li2 i WHERE i.k = o.k) FROM lo2 o ORDER BY o.id",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Long(1), Value::Long(2), Value::Long(20)],
            vec![Value::Long(2), Value::Long(0), Value::Null],
            vec![Value::Long(3), Value::Long(2), Value::Long(20)],
        ]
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
    // Non-aggregate scalar without LIMIT over a mixed (non-equality)
    // correlation: not decorrelatable exactly, stays a clear refusal.
    let err = e
        .execute("SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.bid > t.px) FROM trades t")
        .expect_err("mixed non-limit non-aggregate scalar");
    assert!(matches!(err, Error::Unsupported(_)), "got {err:?}");
    // Hand-written ASOF JOIN with a following time comparison:
    // preceding-only semantics (the following executor mode is
    // reserved for decorrelated reverse-as-of scalars).
    let err = e
        .execute(
            "SELECT t.sym, q.bid FROM trades t ASOF JOIN quotes q \
             ON (t.sym = q.sym AND t.ts <= q.ts)",
        )
        .expect_err("hand-written following ASOF JOIN");
    assert!(matches!(err, Error::Unsupported(_)), "got {err:?}");
    // Correlated subquery in an outer-join ON: stays refused.
    let err = e
        .execute(
            "SELECT t.id FROM trades t LEFT JOIN quotes q \
             ON q.sym = t.sym AND q.bid > (SELECT max(q2.bid) FROM quotes q2 WHERE q2.sym = t.sym)",
        )
        .expect_err("outer-join ON correlated scalar");
    assert!(matches!(err, Error::Unsupported(_)), "got {err:?}");
}

/// Non-aggregate correlated scalar without LIMIT: zero rows -> NULL,
/// one row -> its value, more -> PostgreSQL cardinality error 21000.
#[test]
fn scalar_no_limit_cardinality() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE o2 (id LONG, k SYMBOL)");
    ok(&e, "CREATE TABLE i2 (k SYMBOL, v DOUBLE)");
    ok(&e, "INSERT INTO o2 VALUES (1, 'A'), (2, 'B'), (3, 'C')");
    ok(
        &e,
        "INSERT INTO i2 VALUES ('A', 10), ('C', 20), ('C', 30), (NULL, 40)",
    );
    // A: one row; B: none. (Full scan would hit C's two rows.)
    let rows = value_rows(
        &e,
        "SELECT o.id, (SELECT i.v FROM i2 i WHERE i.k = o.k) FROM o2 o \
         WHERE o.k IN ('A', 'B') ORDER BY o.id",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Long(1), Value::Float(10.0)],
            vec![Value::Long(2), Value::Null],
        ]
    );
    // C matches two rows -> cardinality error.
    let err = e
        .execute("SELECT o.id, (SELECT i.v FROM i2 i WHERE i.k = o.k) FROM o2 o WHERE o.id = 3")
        .expect_err("two-row scalar must error");
    assert!(
        matches!(&err, Error::TypeError(m) if m.contains("more than one row returned by a subquery")),
        "got {err:?}"
    );
    // Same in WHERE position; inner-only filter can reduce to one row.
    let rows = value_rows(
        &e,
        "SELECT o.id FROM o2 o \
         WHERE (SELECT i.v FROM i2 i WHERE i.k = o.k AND i.v > 25) = 30 ORDER BY o.id",
    );
    assert_eq!(rows, vec![vec![Value::Long(3)]]);
}

/// EXISTS with a `<>` mixed conjunct (decided by per-key MIN/MAX),
/// with and without an equality key.
#[test]
fn exists_mixed_not_eq() {
    let e = Engine::in_memory();
    setup(&e);
    let rows = value_rows(
        &e,
        "SELECT t.id FROM trades t WHERE EXISTS \
         (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.bid <> t.px) ORDER BY t.id",
    );
    let exp: Vec<i64> = TRADES
        .iter()
        .filter(|t| {
            t.sym.is_some()
                && t.px.is_some()
                && QUOTES
                    .iter()
                    .any(|q| q.sym == t.sym && q.bid != t.px.unwrap())
        })
        .map(|t| t.id)
        .collect();
    let got: Vec<i64> = rows.iter().map(|r| id_of(&r[0])).collect();
    assert_eq!(got, exp);

    // No equality key: per-key aggregates are global min/max.
    let rows = value_rows(
        &e,
        "SELECT t.id FROM trades t WHERE EXISTS \
         (SELECT 1 FROM quotes q WHERE q.bid <> t.px) ORDER BY t.id",
    );
    let exp: Vec<i64> = TRADES
        .iter()
        .filter(|t| t.px.is_some() && QUOTES.iter().any(|q| q.bid != t.px.unwrap()))
        .map(|t| t.id)
        .collect();
    let got: Vec<i64> = rows.iter().map(|r| id_of(&r[0])).collect();
    assert_eq!(got, exp);

    // NOT EXISTS <> in the projection (three-valued position).
    let rows = value_rows(
        &e,
        "SELECT t.id, NOT EXISTS (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.bid <> t.px) \
         FROM trades t ORDER BY t.id",
    );
    for (row, t) in rows.iter().zip(TRADES.iter()) {
        let ex = t.sym.is_some()
            && t.px.is_some()
            && QUOTES
                .iter()
                .any(|q| q.sym == t.sym && q.bid != t.px.unwrap());
        assert_eq!(row[1], Value::Bool(!ex), "not-exists-ne {}", t.id);
    }
}

/// Two mixed (non-equality) EXISTS conjuncts must not be answered by
/// combining independent per-column MIN/MAX summaries: different
/// inner rows could satisfy each conjunct. Refuse with 0A000 instead
/// of returning a wrong row (review D2).
#[test]
fn exists_multiple_mixed_comparisons_refuse() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE xo (id LONG, k LONG, v LONG, d DOUBLE)");
    ok(&e, "CREATE TABLE xi (id LONG, k LONG, v LONG, d DOUBLE)");
    ok(&e, "INSERT INTO xo VALUES (1, 1, 5, 1.5)");
    ok(
        &e,
        "INSERT INTO xi VALUES (1, 1, NULL, -2.0), (2, 1, 9, NULL)",
    );

    for sql in [
        "SELECT xo.id FROM xo WHERE EXISTS (SELECT 1 FROM xi \
         WHERE xi.k = xo.k AND xi.v > xo.v AND xi.d < xo.d)",
        "SELECT xo.id FROM xo WHERE EXISTS (SELECT 1 FROM xi \
         WHERE xi.k = xo.k AND xi.v <> xo.v AND xi.d < xo.d AND xi.id < xo.id + 10)",
        "SELECT xo.id, NOT EXISTS (SELECT 1 FROM xi \
         WHERE xi.k = xo.k AND xi.v > xo.v AND xi.d <> xo.d) FROM xo",
    ] {
        let err = e.execute(sql).expect_err("two mixed conjuncts must refuse");
        assert!(
            matches!(&err, Error::Unsupported(m) if m.contains("correlated")),
            "expected a clean 0A000 refusal, got {err:?} for {sql}"
        );
    }

    // A single mixed conjunct still works and the NULL row cannot
    // satisfy it: xi.v > 5 is true only for the second inner row.
    let rows = value_rows(
        &e,
        "SELECT xo.id FROM xo WHERE EXISTS (SELECT 1 FROM xi \
         WHERE xi.k = xo.k AND xi.v > xo.v)",
    );
    assert_eq!(rows, vec![vec![Value::Long(1)]]);
}

/// Reverse as-of: earliest row at/after (or strictly after) the bound.
#[test]
fn reverse_asof_limit1() {
    let e = Engine::in_memory();
    setup(&e);
    let rows = value_rows(
        &e,
        "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.ts >= t.ts \
         ORDER BY q.ts ASC LIMIT 1) FROM trades t ORDER BY t.id",
    );
    for (row, t) in rows.iter().zip(TRADES.iter()) {
        let exp = t.sym.and_then(|sym| {
            QUOTES
                .iter()
                .filter(|q| q.sym == Some(sym) && q.ts >= t.ts)
                .min_by(|a, b| a.ts.cmp(b.ts))
                .map(|q| q.bid)
        });
        assert_eq!(fval(&row[1]), exp, "rev-asof {}", t.id);
    }
    // Strict bound excludes the quote exactly at trade time.
    let rows = value_rows(
        &e,
        "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.ts > t.ts \
         ORDER BY q.ts ASC LIMIT 1) FROM trades t ORDER BY t.id",
    );
    for (row, t) in rows.iter().zip(TRADES.iter()) {
        let exp = t.sym.and_then(|sym| {
            QUOTES
                .iter()
                .filter(|q| q.sym == Some(sym) && q.ts > t.ts)
                .min_by(|a, b| a.ts.cmp(b.ts))
                .map(|q| q.bid)
        });
        assert_eq!(fval(&row[1]), exp, "rev-asof-strict {}", t.id);
    }
}

/// `LIMIT n > 1` is not a first-row shortcut: PostgreSQL raises 21000
/// ("more than one row returned by a subquery used as an expression")
/// exactly when more than one row would come back, with or without an
/// ORDER BY (review D3). `LIMIT 1` keeps its first-row semantics.
#[test]
fn limit_n_with_order_by() {
    let e = Engine::in_memory();
    setup(&e);

    // AAPL has three quotes: LIMIT 2 still returns two rows -> 21000.
    let err = e
        .execute(
            "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym \
             ORDER BY q.ts DESC LIMIT 2) FROM trades t",
        )
        .expect_err("LIMIT 2 with >1 rows must raise 21000");
    assert!(
        matches!(&err, Error::TypeError(m) if m.contains("more than one row returned by a subquery")),
        "got {err:?}"
    );

    // Exactly one qualifying row keeps its value (no cardinality error).
    let rows = value_rows(
        &e,
        "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.bid > 110 \
         ORDER BY q.ts DESC LIMIT 2) FROM trades t WHERE t.id = 1",
    );
    assert_eq!(fval(&rows[0][1]), Some(120.0));

    // An empty group returns NULL, not an error.
    let rows = value_rows(
        &e,
        "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym \
         ORDER BY q.ts DESC LIMIT 2) FROM trades t WHERE t.id = 4",
    );
    assert_eq!(rows, vec![vec![Value::Long(4), Value::Null]]);

    // Plain LIMIT 2 without ORDER BY behaves the same way.
    let err = e
        .execute(
            "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym LIMIT 2) \
             FROM trades t WHERE t.id = 3",
        )
        .expect_err("LIMIT 2 without ORDER BY with >1 rows must raise 21000");
    assert!(
        matches!(&err, Error::TypeError(m) if m.contains("more than one row returned by a subquery")),
        "got {err:?}"
    );

    // LIMIT 1 still takes the first row of the ORDER BY.
    let rows = value_rows(
        &e,
        "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym \
         ORDER BY q.ts DESC LIMIT 1) FROM trades t WHERE t.id = 1",
    );
    assert_eq!(fval(&rows[0][1]), Some(120.0));
}

/// Interaction: DISTINCT / aggregates over subquery results, correlated
/// NOT IN three-valued logic with NULLs, UPDATE/DELETE overlay
/// visibility, keyed inner tables, TIMESTAMPTZ as-of correlation.
#[test]
fn correlated_interactions() {
    let e = Engine::in_memory();
    setup(&e);

    // DISTINCT over a correlated scalar (NULL collapses to one row).
    let rows = value_rows(
        &e,
        "SELECT DISTINCT (SELECT max(q.bid) FROM quotes q WHERE q.sym = t.sym) FROM trades t",
    );
    let mut exp: Vec<Option<f64>> = TRADES
        .iter()
        .map(|t| {
            t.sym.and_then(|sym| {
                QUOTES
                    .iter()
                    .filter(|q| q.sym == Some(sym))
                    .map(|q| q.bid)
                    .fold(None::<f64>, |a, b| Some(a.map_or(b, |x| x.max(b))))
            })
        })
        .collect();
    exp.sort_by(|a, b| a.partial_cmp(b).unwrap());
    exp.dedup();
    let mut got: Vec<Option<f64>> = rows.iter().map(|r| fval(&r[0])).collect();
    got.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(got, exp, "distinct scalar");

    // Aggregate over a derived level of correlated scalars.
    let rows = value_rows(
        &e,
        "SELECT sum(v) FROM (SELECT (SELECT q.bid FROM quotes q WHERE q.sym = t.sym \
         AND q.ts <= t.ts ORDER BY q.ts DESC LIMIT 1) AS v FROM trades t) s",
    );
    let exp_sum: f64 = TRADES.iter().filter_map(model_asof).sum();
    assert_eq!(fval(&rows[0][0]), Some(exp_sum), "sum over asof");

    // Correlated NOT IN with NULLs on both sides (three-valued model).
    ok(&e, "CREATE TABLE o3 (id LONG, k SYMBOL, x LONG)");
    ok(&e, "CREATE TABLE i3 (k SYMBOL, y LONG)");
    let outer3: [(i64, Option<&str>, Option<i64>); 5] = [
        (1, Some("A"), Some(10)),
        (2, Some("A"), Some(99)),
        (3, Some("A"), None),
        (4, Some("B"), Some(10)),
        (5, None, Some(10)),
    ];
    let inner3: [(Option<&str>, Option<i64>); 5] = [
        (Some("A"), Some(10)),
        (Some("A"), Some(20)),
        (Some("A"), None),
        (Some("B"), None),
        (Some("B"), Some(30)),
    ];
    for (id, k, x) in outer3 {
        let ks = k.map_or_else(|| "NULL".to_string(), |s| format!("'{s}'"));
        let xs = x.map_or_else(|| "NULL".to_string(), |v| v.to_string());
        ok(&e, &format!("INSERT INTO o3 VALUES ({id}, {ks}, {xs})"));
    }
    for (k, y) in inner3 {
        let ks = k.map_or_else(|| "NULL".to_string(), |s| format!("'{s}'"));
        let ys = y.map_or_else(|| "NULL".to_string(), |v| v.to_string());
        ok(&e, &format!("INSERT INTO i3 VALUES ({ks}, {ys})"));
    }
    let rows = value_rows(
        &e,
        "SELECT o.id, o.x NOT IN (SELECT i.y FROM i3 i WHERE i.k = o.k) FROM o3 o ORDER BY o.id",
    );
    for (row, (id, k, x)) in rows.iter().zip(outer3.iter()) {
        // NOT IN is TRUE only when every comparison is TRUE; NULL if
        // any comparison is NULL without a TRUE; FALSE on a match.
        let mut res = Tri::T;
        if let (Some(kk), Some(xx)) = (*k, *x) {
            for (ik, iy) in inner3.iter() {
                if *ik == Some(kk) {
                    match iy {
                        Some(y) if *y == xx => res = Tri::F,
                        Some(_) => {}
                        None => {
                            if res == Tri::T {
                                res = Tri::N;
                            }
                        }
                    }
                }
            }
        } else {
            // x NULL (or k NULL -> empty set): comparisons are all
            // NULL (x NULL) -> NULL, except empty-set NOT IN is TRUE.
            let set_empty = match k {
                None => true,
                Some(kk) => !inner3.iter().any(|(ik, _)| *ik == Some(*kk)),
            };
            res = if set_empty { Tri::T } else { Tri::N };
        }
        assert_eq!(row[1], tri_value(res), "not-in row {id}");
    }

    // UPDATE/DELETE overlays are visible to decorrelated reads.
    let q1 = "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym \
              AND q.ts <= t.ts ORDER BY q.ts DESC LIMIT 1) FROM trades t ORDER BY t.id";
    let before = value_rows(&e, q1);
    ok(&e, "UPDATE quotes SET bid = bid + 1000 WHERE sym = 'AAPL'");
    let after = value_rows(&e, q1);
    for (b, a) in before.iter().zip(after.iter()) {
        match (fval(&b[1]), fval(&a[1])) {
            (Some(x), Some(y)) => {
                let tid = id_of(&b[0]);
                let t = TRADES.iter().find(|t| t.id == tid).unwrap();
                let shifted = t.sym == Some("AAPL");
                assert_eq!(
                    y,
                    if shifted { x + 1000.0 } else { x },
                    "overlay trade {tid}"
                );
            }
            (None, None) => {}
            other => panic!("overlay shape changed: {other:?}"),
        }
    }
    ok(
        &e,
        "DELETE FROM quotes WHERE sym = 'AAPL' AND ts = '2024-01-01 09:30:00'",
    );
    let rows = value_rows(
        &e,
        "SELECT (SELECT q.bid FROM quotes q WHERE q.sym = 'AAPL' AND q.ts <= '2024-01-01 10:00:00' \
         ORDER BY q.ts DESC LIMIT 1)",
    );
    // Earliest AAPL quote (08:30, bid 99+1000) is now the latest <= 10:00.
    assert_eq!(fval(&rows[0][0]), Some(1099.0), "delete overlay");

    // Keyed inner table (PRIMARY KEY) as the decorrelated side.
    ok(
        &e,
        "CREATE TABLE kq (id LONG PRIMARY KEY, sym SYMBOL, bid DOUBLE)",
    );
    ok(&e, "INSERT INTO kq VALUES (1, 'AAPL', 42), (2, 'MSFT', 7)");
    let rows = value_rows(
        &e,
        "SELECT t.id, (SELECT k.bid FROM kq k WHERE k.sym = t.sym) FROM trades t \
         WHERE t.id IN (1, 3) ORDER BY t.id",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Long(1), Value::Float(42.0)],
            vec![Value::Long(3), Value::Float(7.0)],
        ]
    );

    // TIMESTAMPTZ correlation keys/bounds.
    ok(
        &e,
        "CREATE TABLE tzq (sym SYMBOL, at TIMESTAMPTZ, bid DOUBLE)",
    );
    ok(
        &e,
        "INSERT INTO tzq VALUES ('AAPL', TIMESTAMPTZ '2024-01-01 09:30:00+00', 11), \
           ('AAPL', TIMESTAMPTZ '2024-01-01 10:30:00+00', 22)",
    );
    let rows = value_rows(
        &e,
        "SELECT (SELECT q.bid FROM tzq q WHERE q.sym = 'AAPL' \
         AND q.at <= TIMESTAMPTZ '2024-01-01 10:00:00+00' ORDER BY q.at DESC LIMIT 1)",
    );
    assert_eq!(fval(&rows[0][0]), Some(11.0), "timestamptz asof");
}

/// A LATERAL shape outside the decorrelation set is refused naming
/// the alias and subquery (0A000), not the whole LATERAL feature:
/// equality-correlated laterals keep working (covered above).
#[test]
fn lateral_outside_decorrelation_set_refuses_naming_the_shape() {
    let e = Engine::in_memory();
    setup(&e);
    // Outer reference in the projection arithmetic (not an equality
    // key): decorrelation declines.
    let err = e
        .execute(
            "SELECT t.id, z.v FROM trades t, LATERAL \
             (SELECT t.qty*10 AS v) z ORDER BY t.id",
        )
        .expect_err("non-equality outer projection must refuse");
    assert!(
        matches!(&err, Error::Unsupported(m)
            if m.contains("LATERAL derived table z (")
                && m.contains("cannot be decorrelated")
                && m.contains("equality-correlated")),
        "got {err:?}"
    );
    // Grouped LATERAL derived table: also outside the set, named.
    let err = e
        .execute(
            "SELECT t.id, s.c FROM trades t, LATERAL \
             (SELECT q.sym AS sym, count(*) AS c FROM quotes q \
              WHERE q.sym = t.sym GROUP BY q.sym) s ORDER BY t.id",
        )
        .expect_err("grouped lateral must refuse");
    assert!(
        matches!(&err, Error::Unsupported(m)
            if m.contains("LATERAL derived table s (")
                && m.contains("GROUP BY")
                && m.contains("cannot be decorrelated")),
        "got {err:?}"
    );
}
