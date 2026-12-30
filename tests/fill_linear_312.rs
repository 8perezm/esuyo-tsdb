//! Issue #312: `SAMPLE BY ... FILL(LINEAR)` must keep the result
//! type of its aggregate. Integer aggregates (`count(*)`, and
//! `sum`/`min`/`max`/`first`/`last` over integer types) stay
//! integer in every bucket, observed and filled, and their
//! interpolated values are truncated toward zero. Float and
//! decimal aggregates interpolate exactly as before.
//!
//! Expected values are the reference engine B's answers (probed on
//! a bench host under its suite lock, harness
//! `jobs/sql/fill-linear-312-harness/probe_b.py` in the private
//! repo), stored here as literals. B shows `count(*)`/`sum(LONG)`
//! as int8; ours follows PostgreSQL result types without the fill
//! (`count` int8, `sum(LONG)` numeric, `sum(INT/SHORT)` int8), so
//! the literals compare by value and by our own result variants.
//! Two documented divergences from B are not asserted against B:
//! B fills a keyed series to the global span (ours fills per key,
//! between its first and last observed buckets), so the keyed
//! case uses equal-span keys; and B refuses LINEAR fill over
//! `sum(DECIMAL)` entirely, so the decimal control asserts our
//! exact-decimal interpolation only.

use esuyo_tsdb::{Decimal, Engine, QueryResult, Value};

fn vals(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn texts(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn dec(x: i64) -> Value {
    Value::Numeric(Decimal::from_i64(x))
}

fn engine() -> Engine {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE hs (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create hs");
    e.execute(
        "INSERT INTO hs VALUES \
         ('2026-03-06 14:30:00','AAA',100.0,10),\
         ('2026-03-06 14:33:00','AAA',103.0,20),\
         ('2026-03-06 14:30:00','BBB',200.0,7),\
         ('2026-03-06 14:33:00','BBB',203.0,9)",
    )
    .expect("insert hs");
    e.execute("CREATE TABLE hs2 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create hs2");
    e.execute(
        "INSERT INTO hs2 VALUES \
         ('2026-03-06 14:30:00','A',100.0,10),\
         ('2026-03-06 14:32:00','A',102.0,10),\
         ('2026-03-06 14:32:30','A',104.0,10)",
    )
    .expect("insert hs2");
    e.execute("CREATE TABLE ng (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create ng");
    e.execute(
        "INSERT INTO ng VALUES \
         ('2026-03-06 14:30:00','N',100.0,-10),\
         ('2026-03-06 14:33:00','N',103.0,-20),\
         ('2026-03-06 14:30:00','M',100.0,-1),\
         ('2026-03-06 14:32:00','M',102.0,0)",
    )
    .expect("insert ng");
    // B's BYTE has no distinct type here (TINYINT maps to LONG),
    // and SHORT is not a storable column type, so SHORT aggregates
    // go through CAST(... AS SMALLINT) over the LONG column.
    e.execute("CREATE TABLE wd (ts TIMESTAMP, sym SYMBOL, ql LONG, qi INT, qb TINYINT)")
        .expect("create wd");
    e.execute(
        "INSERT INTO wd VALUES \
         ('2026-03-06 14:30:00','W',10,10,10),\
         ('2026-03-06 14:33:00','W',20,20,20)",
    )
    .expect("insert wd");
    e.execute("CREATE TABLE dc (ts TIMESTAMP, sym SYMBOL, amt NUMERIC(10,2), px DOUBLE)")
        .expect("create dc");
    e.execute(
        "INSERT INTO dc VALUES \
         ('2026-03-06 14:30:00','D',10.00,100.0),\
         ('2026-03-06 14:33:00','D',20.00,103.0)",
    )
    .expect("insert dc");
    e.execute("CREATE TABLE cal (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create cal");
    e.execute(
        "INSERT INTO cal VALUES \
         ('2026-03-06 12:00:00','C',100.0,10),\
         ('2026-03-09 12:00:00','C',103.0,21)",
    )
    .expect("insert cal");
    e
}

/// Issue case 1 (B): 14:31 n=1 sq=13, 14:32 n=1 sq=16; observed
/// buckets keep their integer types too.
#[test]
fn issue_case1_sum_and_count_truncate() {
    let e = engine();
    let rows = vals(
        &e,
        "SELECT ts, sym, avg(px) AS av, count(*) AS n, sum(qty) AS sq \
         FROM hs WHERE sym='AAA' SAMPLE BY 1m FILL(LINEAR) ORDER BY ts",
    );
    assert_eq!(rows.len(), 4, "{rows:?}");
    let expect_sq = [10, 13, 16, 20];
    let expect_av = [100.0, 101.0, 102.0, 103.0];
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row[3], Value::Long(1), "count stays int8: {row:?}");
        assert_eq!(row[4], dec(expect_sq[i]), "sum(qty): {row:?}");
        match &row[2] {
            Value::Float(av) => {
                assert!((*av - expect_av[i]).abs() < 1e-9, "avg: {row:?}")
            }
            other => panic!("avg must stay float, got {other:?}"),
        }
    }
    let t = texts(
        &e,
        "SELECT ts, count(*) AS n, sum(qty) AS sq FROM hs WHERE sym='AAA' \
         SAMPLE BY 1m FILL(LINEAR) ORDER BY ts",
    );
    assert_eq!(
        t,
        vec![
            vec![
                Some("2026-03-06 14:30:00".into()),
                Some("1".into()),
                Some("10".into())
            ],
            vec![
                Some("2026-03-06 14:31:00".into()),
                Some("1".into()),
                Some("13".into())
            ],
            vec![
                Some("2026-03-06 14:32:00".into()),
                Some("1".into()),
                Some("16".into())
            ],
            vec![
                Some("2026-03-06 14:33:00".into()),
                Some("1".into()),
                Some("20".into())
            ],
        ]
    );
}

/// Issue case 2 (B): counts 1 -> 2, the 1.5 midpoint truncates to 1.
#[test]
fn issue_case2_count_midpoint_truncates() {
    let e = engine();
    let rows = vals(
        &e,
        "SELECT ts, count(*) AS n, sum(qty) AS sq FROM hs2 \
         SAMPLE BY 1m FILL(LINEAR) ORDER BY ts",
    );
    assert_eq!(
        rows.iter()
            .map(|r| (r[1].clone(), r[2].clone()))
            .collect::<Vec<_>>(),
        vec![
            (Value::Long(1), dec(10)),
            (Value::Long(1), dec(15)),
            (Value::Long(2), dec(20)),
        ],
        "{rows:?}"
    );
}

/// Negative values truncate toward zero, not toward -inf (B):
/// -10 -> -20 over thirds is -13, -16 (floor: -14, -17), and the
/// -1 -> 0 midpoint -0.5 truncates to 0 (floor/round: -1).
#[test]
fn negatives_truncate_toward_zero() {
    let e = engine();
    let rows = vals(
        &e,
        "SELECT sum(qty) AS sq, count(*) AS n FROM ng WHERE sym='N' \
         SAMPLE BY 1m FILL(LINEAR) ORDER BY ts",
    );
    assert_eq!(
        rows.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
        vec![dec(-10), dec(-13), dec(-16), dec(-20)],
        "{rows:?}"
    );
    let rows = vals(
        &e,
        "SELECT min(qty) AS mn, sum(qty) AS sq, count(*) AS n FROM ng WHERE sym='M' \
         SAMPLE BY 1m FILL(LINEAR) ORDER BY ts",
    );
    assert_eq!(
        rows.iter()
            .map(|r| (r[0].clone(), r[1].clone()))
            .collect::<Vec<_>>(),
        vec![
            (Value::Long(-1), dec(-1)),
            (Value::Long(0), dec(0)),
            (Value::Long(0), dec(0)),
        ],
        "{rows:?}"
    );
}

/// LONG/INT/SHORT/BYTE(=TINYINT here) aggregates (B): every integer
/// aggregate reads 10, 13, 16, 20 in observed and filled buckets.
#[test]
fn integer_widths_stay_integer() {
    let e = engine();
    let rows = vals(
        &e,
        "SELECT sum(ql) AS sl, sum(qi) AS si, sum(CAST(ql AS SMALLINT)) AS ss, sum(qb) AS sb, \
         min(qb) AS mnb, max(ql) AS mxl, first(qi) AS fi, last(CAST(ql AS SMALLINT)) AS ls, count(*) AS n \
         FROM wd SAMPLE BY 1m FILL(LINEAR) ORDER BY ts",
    );
    assert_eq!(rows.len(), 4, "{rows:?}");
    let expect = [10i64, 13, 16, 20];
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row[0], dec(expect[i]), "sum LONG: {row:?}");
        assert_eq!(row[1], Value::Long(expect[i]), "sum INT: {row:?}");
        assert_eq!(row[2], Value::Long(expect[i]), "sum SHORT: {row:?}");
        assert_eq!(row[3], dec(expect[i]), "sum TINYINT: {row:?}");
        assert_eq!(row[4], Value::Long(expect[i]), "min TINYINT: {row:?}");
        assert_eq!(row[5], Value::Long(expect[i]), "max LONG: {row:?}");
        assert_eq!(row[6], Value::Long(expect[i]), "first INT: {row:?}");
        assert_eq!(row[7], Value::Long(expect[i]), "last SHORT: {row:?}");
        assert_eq!(row[8], Value::Long(1), "count: {row:?}");
    }
}

/// Float and decimal aggregates interpolate exactly (B agrees for
/// float `avg`/`sum`; B refuses LINEAR over `sum(DECIMAL)`, so the
/// decimal literals are our documented exact behaviour).
#[test]
fn float_and_decimal_interpolate_exactly() {
    let e = engine();
    let rows = vals(
        &e,
        "SELECT sum(amt) AS sa, sum(px) AS sp, avg(amt) AS aa FROM dc \
         SAMPLE BY 1m FILL(LINEAR) ORDER BY ts",
    );
    assert_eq!(rows.len(), 4, "{rows:?}");
    let expect_sa = ["10.00", "13.33", "16.67", "20.00"];
    let expect_sp = [100.0, 101.0, 102.0, 103.0];
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(
            row[0],
            Value::Numeric(Decimal::parse(expect_sa[i]).unwrap()),
            "sum decimal: {row:?}"
        );
        match &row[1] {
            Value::Float(sp) => assert!((*sp - expect_sp[i]).abs() < 1e-9, "sum px: {row:?}"),
            other => panic!("sum(px) must stay float, got {other:?}"),
        }
        assert!(
            matches!(row[2], Value::Numeric(_)),
            "avg decimal type: {row:?}"
        );
    }
    // avg over the decimal column: anchors exact, no truncation.
    let rows = vals(
        &e,
        "SELECT avg(px) AS ap FROM dc SAMPLE BY 1m FILL(LINEAR) ORDER BY ts",
    );
    for (i, row) in rows.iter().enumerate() {
        match &row[0] {
            Value::Float(ap) => {
                assert!((*ap - expect_sp[i]).abs() < 1e-9, "avg px: {row:?}")
            }
            other => panic!("avg(px) must stay float, got {other:?}"),
        }
    }
}

/// Keyed series (both keys span 14:30..14:33, so B and ours agree):
/// the fill is per key.
#[test]
fn keyed_series_fill_per_key() {
    let e = engine();
    let rows = vals(
        &e,
        "SELECT sym, count(*) AS n, sum(qty) AS sq FROM hs \
         SAMPLE BY 1m FILL(LINEAR) ORDER BY ts, sym",
    );
    assert_eq!(rows.len(), 8, "{rows:?}");
    let aaa = Value::Text("AAA".into());
    let bbb = Value::Text("BBB".into());
    let got: Vec<(Value, Value, Value)> = rows
        .iter()
        .map(|r| (r[0].clone(), r[1].clone(), r[2].clone()))
        .collect();
    assert_eq!(
        got,
        vec![
            (aaa.clone(), Value::Long(1), dec(10)),
            (bbb.clone(), Value::Long(1), dec(7)),
            (aaa.clone(), Value::Long(1), dec(13)),
            (bbb.clone(), Value::Long(1), dec(7)),
            (aaa.clone(), Value::Long(1), dec(16)),
            (bbb.clone(), Value::Long(1), dec(8)),
            (aaa, Value::Long(1), dec(20)),
            (bbb, Value::Long(1), dec(9)),
        ]
    );
}

/// `FROM ... TO ...` bounds: LINEAR synthesises nothing outside
/// the observed span (B agrees); the gap inside still truncates.
#[test]
fn from_to_no_extrapolation() {
    let e = engine();
    let t = texts(
        &e,
        "SELECT ts, count(*) AS n, sum(qty) AS sq FROM hs WHERE sym='AAA' \
         SAMPLE BY 1m FROM '2026-03-06 14:29:00' TO '2026-03-06 14:34:00' \
         FILL(LINEAR) ORDER BY ts",
    );
    assert_eq!(
        t,
        vec![
            vec![
                Some("2026-03-06 14:30:00".into()),
                Some("1".into()),
                Some("10".into())
            ],
            vec![
                Some("2026-03-06 14:31:00".into()),
                Some("1".into()),
                Some("13".into())
            ],
            vec![
                Some("2026-03-06 14:32:00".into()),
                Some("1".into()),
                Some("16".into())
            ],
            vec![
                Some("2026-03-06 14:33:00".into()),
                Some("1".into()),
                Some("20".into())
            ],
        ]
    );
}

/// Calendar alignment (B): 1d buckets Mar 6..9, sums 10, 13, 17, 21
/// (thirds truncated), with and without `TIME ZONE`. The TZ form's
/// bucket labels are zone instants here vs B's date labels, so it
/// compares the value sequence B returned.
#[test]
fn calendar_alignment_and_time_zone() {
    let e = engine();
    let t = texts(
        &e,
        "SELECT ts, count(*) AS n, sum(qty) AS sq FROM cal \
         SAMPLE BY 1d FILL(LINEAR) ALIGN TO CALENDAR ORDER BY ts",
    );
    assert_eq!(
        t,
        vec![
            vec![
                Some("2026-03-06 00:00:00".into()),
                Some("1".into()),
                Some("10".into())
            ],
            vec![
                Some("2026-03-07 00:00:00".into()),
                Some("1".into()),
                Some("13".into())
            ],
            vec![
                Some("2026-03-08 00:00:00".into()),
                Some("1".into()),
                Some("17".into())
            ],
            vec![
                Some("2026-03-09 00:00:00".into()),
                Some("1".into()),
                Some("21".into())
            ],
        ]
    );
    let rows = vals(
        &e,
        "SELECT count(*) AS n, sum(qty) AS sq FROM cal \
         SAMPLE BY 1d FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE 'America/New_York' ORDER BY ts",
    );
    assert_eq!(
        rows.iter()
            .map(|r| (r[0].clone(), r[1].clone()))
            .collect::<Vec<_>>(),
        vec![
            (Value::Long(1), dec(10)),
            (Value::Long(1), dec(13)),
            (Value::Long(1), dec(17)),
            (Value::Long(1), dec(21)),
        ],
        "TZ calendar: {rows:?}"
    );
}

/// Without LINEAR the same columns keep the same types; LINEAR
/// must not change any column's result variant.
#[test]
fn linear_keeps_plain_result_types() {
    let e = engine();
    let plain = vals(
        &e,
        "SELECT count(*) AS n, sum(qty) AS sq, sum(px) AS sp FROM hs WHERE sym='AAA' \
         SAMPLE BY 1m ORDER BY ts",
    );
    let linear = vals(
        &e,
        "SELECT count(*) AS n, sum(qty) AS sq, sum(px) AS sp FROM hs WHERE sym='AAA' \
         SAMPLE BY 1m FILL(LINEAR) ORDER BY ts",
    );
    assert_eq!(plain.len(), 2);
    assert_eq!(linear.len(), 4);
    for row in linear.iter().chain(plain.iter()) {
        assert!(matches!(row[0], Value::Long(_)), "count type: {row:?}");
        match &row[1] {
            Value::Numeric(d) => assert_eq!(d.scale(), 0, "sum scale: {row:?}"),
            other => panic!("sum(qty) must be numeric-integral, got {other:?}"),
        }
        assert!(matches!(row[2], Value::Float(_)), "sum(px) type: {row:?}");
    }
}
