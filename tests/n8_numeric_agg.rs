//! N8: typed fixed-tier numeric aggregates (`SUM`/`AVG`/`MIN`/`MAX`)
//! must return exactly what the generic per-row `Decimal` path
//! returned — same value, same display scale — for ungrouped,
//! grouped, filtered, SAMPLE BY and window shapes, on both storage
//! widths, with NULLs, tombstones and extreme values. Expected
//! values are computed in-test from the inserted literals with
//! independent `Decimal` arithmetic (the generic semantics).

use esuyo_tsdb::{Decimal, Engine, QueryResult};

fn text(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

fn one(engine: &Engine, sql: &str) -> Vec<Option<String>> {
    let rows = text(engine, sql);
    assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
    rows[0].clone()
}

/// Deterministic LCG for reproducible pseudo-random coefficients.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 11
    }
}

fn fmt_coeff(coeff: i128, scale: u32) -> String {
    let neg = coeff < 0;
    let mag = coeff.unsigned_abs();
    let unit = 10u128.pow(scale);
    let whole = mag / unit;
    let frac = mag % unit;
    let sign = if neg { "-" } else { "" };
    if scale == 0 {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{frac:0width$}", width = scale as usize)
    }
}

/// Insert `rows` of (group, coeff) into `t(ts, g SYMBOL, v <ty>)` in
/// batches, with timestamps spread over two days (two partitions).
fn build(engine: &Engine, table: &str, ty: &str, rows: &[(bool, Option<i128>)], scale: u32) {
    engine
        .execute(&format!(
            "CREATE TABLE {table} (ts TIMESTAMP, g SYMBOL, v {ty})"
        ))
        .unwrap_or_else(|e| panic!("create {table}: {e}"));
    let mut sql = String::from(&format!("INSERT INTO {table} VALUES "));
    let mut first_in_batch = true;
    for (i, (ga, coeff)) in rows.iter().enumerate() {
        if !first_in_batch {
            sql.push(',');
        }
        first_in_batch = false;
        let g = if *ga { "A" } else { "B" };
        let day = if i % 97 < 48 {
            "2026-12-11"
        } else {
            "2026-12-12"
        };
        let v = match coeff {
            Some(c) => fmt_coeff(*c, scale),
            None => "NULL".to_string(),
        };
        sql.push_str(&format!(
            "('{day} 10:{:02}:{:02}', '{g}', {v})",
            (i / 60) % 60,
            i % 60
        ));
        if (i + 1) % 500 == 0 || i + 1 == rows.len() {
            engine
                .execute(&sql)
                .unwrap_or_else(|e| panic!("insert batch: {e}"));
            sql = String::from(&format!("INSERT INTO {table} VALUES "));
            first_in_batch = true;
        }
    }
}

struct Expect {
    sum: Decimal,
    n: u64,
    min: Option<Decimal>,
    max: Option<Decimal>,
}

fn expect(rows: &[(bool, Option<i128>)], scale: i32, ga: Option<bool>) -> Expect {
    let mut e = Expect {
        sum: Decimal::zero(0),
        n: 0,
        min: None,
        max: None,
    };
    for (g, coeff) in rows {
        if let Some(want) = ga {
            if *g != want {
                continue;
            }
        }
        if let Some(c) = coeff {
            let d = if scale < 0 {
                Decimal::from_coeff16(*c, scale)
                    .add(&Decimal::zero(0))
                    .expect("zero add")
            } else {
                Decimal::from_coeff16(*c, scale)
            };
            // Generic accumulation: start zero(0), add each value.
            e.sum = if e.n == 0 {
                Decimal::zero(0).add(&d).expect("add")
            } else {
                e.sum.add(&d).expect("add")
            };
            e.n += 1;
            if e.min.is_none() || d < *e.min.as_ref().unwrap() {
                e.min = Some(d.clone());
            }
            if e.max.is_none() || d > *e.max.as_ref().unwrap() {
                e.max = Some(d.clone());
            }
        }
    }
    e
}

fn check_aggs(engine: &Engine, table: &str, e: &Expect, label: &str) {
    // The in-test oracle accumulates from zero(0) exactly like the
    // generic path; for scale>=0 with at least one value the first
    // add fixes scale/dscale, so `sum` text is directly comparable.
    let sum_txt = if e.n == 0 {
        None
    } else {
        some(&e.sum.to_string())
    };
    let avg_txt = if e.n == 0 {
        None
    } else {
        some(
            &e.sum
                .div(&Decimal::from_i64(e.n as i64))
                .expect("avg div")
                .to_string(),
        )
    };
    let min_txt = e.min.as_ref().map(|d| d.to_string());
    let max_txt = e.max.as_ref().map(|d| d.to_string());
    let got = one(
        engine,
        &format!("SELECT SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM {table}"),
    );
    assert_eq!(
        got,
        vec![sum_txt, avg_txt, min_txt, max_txt, some(&e.n.to_string())],
        "{label}: ungrouped aggregates"
    );
}

/// F8 (numeric(10,2)) and F16 (numeric(38,4)) typed aggregates match
/// the generic Decimal oracle ungrouped, grouped (runs and scatter),
/// filtered, and over two disk partitions.
#[test]
fn numeric_typed_aggs_match_generic_oracle() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    let mut rng = Lcg(0x9e37_79b9_7f4a_7c15);
    // F8 coefficients at scale 2, magnitudes below the p=10 bound.
    let mut rows8: Vec<(bool, Option<i128>)> = Vec::new();
    for i in 0..1500 {
        if i % 17 == 0 {
            rows8.push((i % 3 != 0, None));
        } else {
            let c = (rng.next() % 1_999_999_999) as i128 - 999_999_999;
            rows8.push((i % 3 != 0, Some(c)));
        }
    }
    build(&engine, "t8", "NUMERIC(10,2)", &rows8, 2);
    check_aggs(&engine, "t8", &expect(&rows8, 2, None), "F8 ungrouped");

    // Grouped: rows were inserted A/B interleaved (scatter shape).
    let got = text(
        &engine,
        "SELECT g, SUM(v), COUNT(v) FROM t8 GROUP BY g ORDER BY g",
    );
    let mut want = Vec::new();
    for ga in [true, false] {
        let e = expect(&rows8, 2, Some(ga));
        want.push(vec![
            some(if ga { "A" } else { "B" }),
            if e.n == 0 {
                None
            } else {
                some(&e.sum.to_string())
            },
            some(&e.n.to_string()),
        ]);
    }
    want.sort_by(|a, b| a[0].cmp(&b[0]));
    assert_eq!(got, want, "F8 grouped scatter");

    // Filtered (fused same-scale predicate) and tri-mask shapes.
    let filtered: Vec<(bool, Option<i128>)> = rows8
        .iter()
        .map(|&(g, c)| (g, c.filter(|&x| x > 0)))
        .collect();
    let epos = expect(&filtered, 2, None);
    let got = one(&engine, "SELECT SUM(v), COUNT(v) FROM t8 WHERE v > 0.00");
    assert_eq!(
        got,
        vec![some(&epos.sum.to_string()), some(&epos.n.to_string())],
        "F8 filtered v > 0"
    );
    let got = one(&engine, "SELECT SUM(v) FROM t8 WHERE v > NULL");
    assert_eq!(got, vec![None], "F8 filtered by NULL constant");

    // Clustered insert order -> grouped runs kernel shape.
    let mut clustered: Vec<(bool, Option<i128>)> = Vec::new();
    for ga in [true, false] {
        for (g, c) in &rows8 {
            if *g == ga {
                clustered.push((*g, *c));
            }
        }
    }
    build(&engine, "tc", "NUMERIC(10,2)", &clustered, 2);
    let got = text(
        &engine,
        "SELECT g, SUM(v), MIN(v), MAX(v) FROM tc GROUP BY g ORDER BY g",
    );
    let mut want = Vec::new();
    for ga in [true, false] {
        let e = expect(&clustered, 2, Some(ga));
        want.push(vec![
            some(if ga { "A" } else { "B" }),
            some(&e.sum.to_string()),
            e.min.map(|d| d.to_string()),
            e.max.map(|d| d.to_string()),
        ]);
    }
    want.sort_by(|a, b| a[0].cmp(&b[0]));
    assert_eq!(got, want, "F8 grouped runs");

    // F16 at scale 4 with large coefficients.
    let mut rows16: Vec<(bool, Option<i128>)> = Vec::new();
    for i in 0..400 {
        if i % 13 == 0 {
            rows16.push((i % 2 == 0, None));
        } else {
            let hi = (rng.next() % 1_000_000_000_000) as i128;
            let lo = (rng.next() % 10_000) as i128;
            let c = hi * 10_000 + lo;
            let c = if i % 5 == 0 { -c } else { c };
            rows16.push((i % 2 == 0, Some(c)));
        }
    }
    build(&engine, "t16", "NUMERIC(38,4)", &rows16, 4);
    check_aggs(&engine, "t16", &expect(&rows16, 4, None), "F16 ungrouped");
    let got = text(&engine, "SELECT g, AVG(v) FROM t16 GROUP BY g ORDER BY g");
    let mut want = Vec::new();
    for ga in [true, false] {
        let e = expect(&rows16, 4, Some(ga));
        want.push(vec![
            some(if ga { "A" } else { "B" }),
            if e.n == 0 {
                None
            } else {
                some(
                    &e.sum
                        .div(&Decimal::from_i64(e.n as i64))
                        .unwrap()
                        .to_string(),
                )
            },
        ]);
    }
    want.sort_by(|a, b| a[0].cmp(&b[0]));
    assert_eq!(got, want, "F16 grouped avg");
}

/// Negative scales: the generic zero(0)-start construction ends at
/// scale 0 (`sum` of 1500, -500, 2500 at numeric(10,-2) is "3500").
#[test]
fn numeric_negative_scale_aggs_match_generic() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, v NUMERIC(10,-2))")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1500), \
             ('2026-12-11 10:01:00', -500), \
             ('2026-12-11 10:02:00', 2500), \
             ('2026-12-11 10:03:00', NULL)",
        )
        .expect("insert");
    let rows: Vec<(i128, i32)> = vec![(15, -2), (-5, -2), (25, -2)];
    let data: Vec<(bool, Option<i128>)> = rows.iter().map(|&(c, _)| (true, Some(c))).collect();
    let e = expect(&data, -2, None);
    assert_eq!(e.sum.to_string(), "3500");
    check_aggs(&engine, "t", &e, "negative scale");
}

/// F16 sums that overflow `i128` promote to exact `Decimal` sums
/// mid-kernel instead of wrapping or erroring.
#[test]
fn numeric_f16_overflow_promotes_exactly() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, v NUMERIC(38,4))")
        .expect("create");
    // 34 integer nines + .9999: coefficient just below 10^38.
    let big = "9999999999999999999999999999999999.9999";
    let mut sql = String::from("INSERT INTO t VALUES ");
    let mut oracle = Decimal::zero(0);
    let d = Decimal::parse(big).expect("big literal");
    for i in 0..20 {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&format!("('2026-12-11 10:{i:02}:00', {big})"));
        oracle = oracle.add(&d).expect("oracle add");
    }
    engine.execute(&sql).expect("insert");
    let got = one(&engine, "SELECT SUM(v) FROM t");
    assert_eq!(got, vec![some(&oracle.to_string())], "overflow sum");
    let got = one(&engine, "SELECT AVG(v) FROM t");
    assert_eq!(
        got,
        vec![some(
            &oracle.div(&Decimal::from_i64(20)).unwrap().to_string()
        )],
        "overflow avg"
    );
}

/// All-NULL and empty inputs: SUM/AVG/MIN/MAX are NULL, COUNT is 0
/// (typed path must not manufacture a zero sum).
#[test]
fn numeric_aggs_all_null_and_empty() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, v NUMERIC(10,2))")
        .expect("create");
    let got = one(
        &engine,
        "SELECT SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v), COUNT(*) FROM t",
    );
    assert_eq!(got, vec![None, None, None, None, some("0"), some("0")]);
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', NULL), \
             ('2026-12-11 10:01:00', NULL)",
        )
        .expect("insert nulls");
    let got = one(
        &engine,
        "SELECT SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v), COUNT(*) FROM t",
    );
    assert_eq!(got, vec![None, None, None, None, some("0"), some("2")]);
}

/// Tombstones: aggregates after DELETE exclude deleted rows on the
/// typed mask path, including the no-WHERE tombstone-only scan.
#[test]
fn numeric_aggs_after_delete_tombstones() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, g SYMBOL, v NUMERIC(10,2))")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 'A', 1.50), \
             ('2026-12-11 10:01:00', 'A', -2.25), \
             ('2026-12-12 10:02:00', 'B', 10.00), \
             ('2026-12-12 10:03:00', 'B', NULL), \
             ('2026-12-12 10:04:00', 'B', 0.25)",
        )
        .expect("insert");
    engine.execute("DELETE FROM t WHERE v < 0").expect("delete");
    let got = one(
        &engine,
        "SELECT SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM t",
    );
    // Remaining: 1.50 + 10.00 + 0.25 = 11.75; avg = 11.75/3.
    let avg = Decimal::parse("11.75")
        .unwrap()
        .div(&Decimal::from_i64(3))
        .unwrap()
        .to_string();
    assert_eq!(
        got,
        vec![
            some("11.75"),
            some(&avg),
            some("0.25"),
            some("10.00"),
            some("3")
        ]
    );
    let got = text(
        &engine,
        "SELECT g, SUM(v), COUNT(*) FROM t GROUP BY g ORDER BY g",
    );
    assert_eq!(
        got,
        vec![
            vec![some("A"), some("1.50"), some("1")],
            vec![some("B"), some("10.25"), some("3")],
        ]
    );
}

/// Window SUM/AVG over numeric return exact Decimals (previously
/// NULL / f64). Bigint windows deliberately keep their legacy
/// paths/rendering, pinned by `tests/q11_window.rs`.
#[test]
fn numeric_window_sum_avg_exact() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, v NUMERIC(10,2))")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 1.50), \
             ('2026-12-11 10:01:00', 2.25), \
             ('2026-12-11 10:02:00', NULL), \
             ('2026-12-11 10:03:00', 2.25)",
        )
        .expect("insert");
    let got = text(
        &engine,
        "SELECT \
         SUM(v) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
         AVG(v) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), \
         MIN(v) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
         MAX(v) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
         FROM t ORDER BY ts",
    );
    // AVG goes through PG `select_div_scale`, so even x/1 renders
    // with the computed fractional scale — use the same Decimal
    // division as the oracle instead of guessing the text.
    let avg_of = |sum: &str, n: i64| {
        Decimal::parse(sum)
            .unwrap()
            .div(&Decimal::from_i64(n))
            .unwrap()
            .to_string()
    };
    let avg2 = avg_of("3.75", 2);
    let avg4 = avg_of("2.25", 1);
    assert_eq!(
        got,
        vec![
            vec![
                some("1.50"),
                some(&avg_of("1.50", 1)),
                some("1.50"),
                some("1.50")
            ],
            vec![some("3.75"), some(&avg2), some("1.50"), some("2.25")],
            vec![some("3.75"), some(&avg4), some("1.50"), some("2.25")],
            vec![some("6.00"), some(&avg4), some("1.50"), some("2.25")],
        ],
        "numeric window aggregates"
    );
}

/// SAMPLE BY over a numeric column: the materialised/parted routes
/// must produce the generic aggregates per bucket.
#[test]
fn numeric_sample_by_aggs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v NUMERIC(10,2))")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 'A', 1.50), \
             ('2026-12-11 10:10:00', 'A', 2.50), \
             ('2026-12-11 10:20:00', 'A', NULL), \
             ('2026-12-11 11:05:00', 'A', 4.00), \
             ('2026-12-11 10:07:00', 'B', 10.00), \
             ('2026-12-11 11:15:00', 'B', -1.00)",
        )
        .expect("insert");
    let got = text(
        &engine,
        "SELECT ts, sym, SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM t \
         SAMPLE BY 1h ORDER BY ts, sym",
    );
    // AVG text goes through PG `select_div_scale` even for n=1, so
    // single-value buckets render with fractional digits — oracle it.
    let avg_of = |sum: &str, n: i64| {
        Decimal::parse(sum)
            .unwrap()
            .div(&Decimal::from_i64(n))
            .unwrap()
            .to_string()
    };
    let avg_a10 = avg_of("4.00", 2);
    let avg_b10 = avg_of("10.00", 1);
    let avg_a11 = avg_of("4.00", 1);
    let avg_b11 = avg_of("-1.00", 1);
    assert_eq!(
        got,
        vec![
            vec![
                some("2026-12-11 10:00:00.000000"),
                some("A"),
                some("4.00"),
                some(&avg_a10),
                some("1.50"),
                some("2.50"),
                some("2")
            ],
            vec![
                some("2026-12-11 10:00:00.000000"),
                some("B"),
                some("10.00"),
                some(&avg_b10),
                some("10.00"),
                some("10.00"),
                some("1")
            ],
            vec![
                some("2026-12-11 11:00:00.000000"),
                some("A"),
                some("4.00"),
                some(&avg_a11),
                some("4.00"),
                some("4.00"),
                some("1")
            ],
            vec![
                some("2026-12-11 11:00:00.000000"),
                some("B"),
                some("-1.00"),
                some(&avg_b11),
                some("-1.00"),
                some("-1.00"),
                some("1")
            ],
        ],
        "SAMPLE BY numeric aggregates"
    );
}
