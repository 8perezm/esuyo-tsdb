use super::*;

#[test]
fn sql_differential_randomised() {
    const CASES: u64 = 150;
    let layouts = [
        Layout::Mem,
        Layout::Disk,
        Layout::MemClustered,
        Layout::DiskClustered,
        Layout::MemClusteredResealed,
        Layout::DiskClusteredResealed,
        Layout::MemClusteredPartial,
        Layout::DiskClusteredPartial,
    ];
    let mut datasets: Vec<Dataset> = Vec::new();
    let mut failures: Vec<Failure> = Vec::new();
    for case in 0..CASES {
        let ds = gen_dataset(case);
        let queries = queries_for(&ds, case);
        datasets.push(ds.clone());
        for layout in layouts {
            // Single-key topk is only layout-exact with unique ts.
            let (engine, _dir) = build_engine(layout, &ds);
            for q in &queries {
                if q.name == "topk_single_ts" && !ds.unique_ts {
                    continue;
                }
                match run_query(&engine, &q.sql) {
                    Ok(mut got) => {
                        let mut want = q.expected.clone();
                        if q.unordered {
                            sort_rows_for_compare(&mut got);
                            sort_rows_for_compare(&mut want);
                        }
                        if !rows_eq(&got, &want) {
                            failures.push(Failure {
                                case,
                                msg: format!(
                                    "case={case} seed={} layout={} query={} sql={:?}\nEXPECTED:\n{}\nACTUAL:\n{}",
                                    ds.seed,
                                    layout.name(),
                                    q.name,
                                    q.sql,
                                    fmt_rows(&want),
                                    fmt_rows(&got)
                                ),
                            });
                        }
                    }
                    Err(e) => failures.push(Failure {
                        case,
                        msg: format!(
                            "case={case} seed={} layout={} query={} sql={:?}\nERROR: {e}\nEXPECTED:\n{}",
                            ds.seed,
                            layout.name(),
                            q.name,
                            q.sql,
                            fmt_rows(&q.expected)
                        ),
                    }),
                }
            }
        }
    }
    if !failures.is_empty() {
        let mut report = format!(
            "{} differential failure(s) over {CASES} cases:\n",
            failures.len()
        );
        let mut shown_cases: Vec<u64> = Vec::new();
        for f in failures.iter().take(12) {
            report.push_str(&f.msg);
            report.push_str("\n---\n");
            if !shown_cases.contains(&f.case) && shown_cases.len() < 3 {
                shown_cases.push(f.case);
            }
        }
        for &c in &shown_cases {
            report.push_str(&format!(
                "\nDATASET case={c}:\n{}",
                datasets[c as usize].dump()
            ));
        }
        panic!("{report}");
    }
}

/// Regression test: `SAMPLE BY 1w` on a fully sealed (parted) table
/// used to emit one row per day partition per symbol — all carrying
/// the same weekly bucket — instead of merging the bucket's partial
/// aggregates.  The parted kernel now declines intervals that do
/// not divide a day, leaving the merge to the generic path. Weeks
/// are ISO Monday weeks: the Saturday/Sunday rows (day offsets 0/1
/// from 2026-01-10) merge into the week starting Monday 2026-01-05,
/// and the Tuesday row starts the next week.
#[test]
fn sample_by_week_merges_across_sealed_partitions() {
    let mk = |day: i64, hour: i64, px: f64, id: i64| Row {
        ts: day_start(day) + hour * 3_600 * NS_SEC,
        sym: Some("AAA".to_string()),
        px: Px::Val(px),
        qty: Some(1),
        id,
    };
    let ds = Dataset {
        trades: vec![
            mk(0, 1, 10.0, 1),
            mk(1, 2, 20.0, 2),
            mk(1, 3, 40.0, 3),
            mk(3, 4, 80.0, 4),
        ],
        quotes: Vec::new(),
        tail_start: 0,
        qtail_start: 0,
        unique_ts: true,
        seed: 0x5A17E5,
    };
    for layout in [Layout::MemClusteredResealed, Layout::DiskClusteredResealed] {
        let (engine, _dir) = build_engine(layout, &ds);
        let rows = run_query(
            &engine,
            "SELECT ts, sym, count(*), sum(px) FROM trades SAMPLE BY 1w ORDER BY ts, sym",
        )
        .expect("1w sample query");
        let lname = layout.name();
        assert_eq!(
            rows.len(),
            2,
            "{lname}: Sat/Sun merge into one Monday-week row, Tue starts the next, got {rows:?}"
        );
        assert!(
            values_eq(&rows[0][2], &Value::Long(3)),
            "{lname}: merged count(*) must be 3, got {:?}",
            rows[0][2]
        );
        assert!(
            values_eq(&rows[0][3], &Value::Float(70.0)),
            "{lname}: merged sum(px) must be 70, got {:?}",
            rows[0][3]
        );
        assert!(
            values_eq(&rows[1][2], &Value::Long(1)),
            "{lname}: second-week count(*) must be 1, got {:?}",
            rows[1][2]
        );
        assert!(
            values_eq(&rows[1][3], &Value::Float(80.0)),
            "{lname}: second-week sum(px) must be 80, got {:?}",
            rows[1][3]
        );
    }
}

fn ts_val(year: i64, month: i64, day: i64) -> Value {
    Value::Timestamp(days_from_civil(year, month, day) * NS_DAY)
}

/// Hand-computed `date_trunc` boundaries: leap day, month/quarter
/// ends, ISO-week Sundays, pre-epoch dates, GROUP BY, and NULL.
#[test]
fn date_trunc_calendar_boundaries() {
    let engine = Engine::in_memory();
    exec_ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG)",
    );
    exec_ok(
        &engine,
        "INSERT INTO t VALUES \
         ('2024-02-29 15:00:00','AAA',1.0,1,1),\
         ('2026-01-04 12:00:00','AAA',2.0,1,2),\
         ('1969-12-31 23:59:59','BBB',3.0,1,3),\
         ('1960-02-29 00:00:00','BBB',4.0,1,4),\
         ('2026-01-31 00:00:00','CCC',5.0,1,5),\
         ('2026-06-15 08:00:00','DDD',6.0,NULL,6)",
    );
    let rows = run_query(
        &engine,
        "SELECT id, date_trunc('week', ts), date_trunc('month', ts), \
         date_trunc('quarter', ts), date_trunc('year', ts) FROM t ORDER BY id",
    )
    .expect("trunc query");
    let expected: Vec<Vec<Value>> = vec![
        // id, week(Mon), month, quarter, year
        vec![
            Value::Long(1),
            ts_val(2024, 2, 26),
            ts_val(2024, 2, 1),
            ts_val(2024, 1, 1),
            ts_val(2024, 1, 1),
        ],
        vec![
            Value::Long(2),
            ts_val(2025, 12, 29),
            ts_val(2026, 1, 1),
            ts_val(2026, 1, 1),
            ts_val(2026, 1, 1),
        ],
        vec![
            Value::Long(3),
            ts_val(1969, 12, 29),
            ts_val(1969, 12, 1),
            ts_val(1969, 10, 1),
            ts_val(1969, 1, 1),
        ],
        vec![
            Value::Long(4),
            ts_val(1960, 2, 29),
            ts_val(1960, 2, 1),
            ts_val(1960, 1, 1),
            ts_val(1960, 1, 1),
        ],
        vec![
            Value::Long(5),
            ts_val(2026, 1, 26),
            ts_val(2026, 1, 1),
            ts_val(2026, 1, 1),
            ts_val(2026, 1, 1),
        ],
        vec![
            Value::Long(6),
            ts_val(2026, 6, 15),
            ts_val(2026, 6, 1),
            ts_val(2026, 4, 1),
            ts_val(2026, 1, 1),
        ],
    ];
    assert!(
        rows_eq(&rows, &expected),
        "trunc rows mismatch:\n{rows:?}\nvs\n{expected:?}"
    );
    // GROUP BY month across the year boundary.
    let rows = run_query(
        &engine,
        "SELECT date_trunc('month', ts) AS m, count(*) FROM t GROUP BY m ORDER BY m",
    )
    .expect("groupby month");
    let expected: Vec<Vec<Value>> = vec![
        vec![ts_val(1960, 2, 1), Value::Long(1)],
        vec![ts_val(1969, 12, 1), Value::Long(1)],
        vec![ts_val(2024, 2, 1), Value::Long(1)],
        vec![ts_val(2026, 1, 1), Value::Long(2)],
        vec![ts_val(2026, 6, 1), Value::Long(1)],
    ];
    assert!(
        rows_eq(&rows, &expected),
        "groupby month mismatch:\n{rows:?}"
    );
    // NULL timestamp argument propagates NULL (PG semantics).
    let rows = run_query(
        &engine,
        "SELECT date_trunc('quarter', NULLIF(ts, ts)) FROM t WHERE id = 1",
    )
    .expect("null trunc");
    assert_eq!(rows, vec![vec![Value::Null]], "NULLIF trunc: {rows:?}");
    let rows = run_query(&engine, "SELECT date_trunc('week', NULL)").expect("literal null");
    assert_eq!(
        rows,
        vec![vec![Value::Null]],
        "literal NULL trunc: {rows:?}"
    );
}

/// Correlated subqueries on user tables that admit an
/// exactly-equivalent join decorrelation (equality-correlated
/// `EXISTS`, aggregate scalar subqueries — see `tests/sql_tvf.rs`)
/// must compute PostgreSQL's answer without multiplying rows;
/// shapes with no exact decorrelation (wildcard projection,
/// non-equality outer references) stay rejected.  Uncorrelated
/// EXISTS keeps working.
#[test]
fn correlated_subquery_user_tables_decorrelated() {
    let engine = Engine::in_memory();
    exec_ok(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG)",
    );
    exec_ok(
        &engine,
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG)",
    );
    exec_ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-01-10 01:00:00','AAA',10.0,2,1),\
         ('2026-01-10 02:00:00','BBB',20.0,3,2)",
    );
    exec_ok(
        &engine,
        "INSERT INTO quotes VALUES ('2026-01-10 01:30:00','AAA',11.0,1,101),\
         ('2026-01-10 01:45:00','AAA',12.0,1,102)",
    );
    // Equality-correlated EXISTS decorrelates exactly: only the AAA
    // trade matches, exactly once (two AAA quotes must not multiply it).
    let rows = run_query(
        &engine,
        "SELECT id FROM trades t WHERE EXISTS (SELECT 1 FROM quotes q WHERE q.sym = t.sym) ORDER BY id",
    )
    .expect("decorrelated EXISTS");
    assert_eq!(rows, vec![vec![Value::Long(1)]]);
    // EXISTS in the projection likewise.
    let rows = run_query(
        &engine,
        "SELECT id, EXISTS (SELECT 1 FROM quotes q WHERE q.sym = t.sym) FROM trades t ORDER BY id",
    )
    .expect("decorrelated EXISTS projection");
    assert_eq!(
        rows,
        vec![
            vec![Value::Long(1), Value::Bool(true)],
            vec![Value::Long(2), Value::Bool(false)],
        ]
    );
    // Wildcard projection and non-equality outer references have no
    // exact decorrelation and stay rejected.
    for sql in [
        "SELECT * FROM trades t WHERE EXISTS (SELECT 1 FROM quotes q WHERE q.sym = t.sym)",
        "SELECT id FROM trades t WHERE sym IN (SELECT q.sym FROM quotes q WHERE q.px > t.px) ORDER BY id",
    ] {
        let err = run_query(&engine, sql).expect_err(sql);
        assert!(
            err.contains("correlated"),
            "expected correlated-subquery error for {sql:?}, got: {err}"
        );
    }
    // Correlated aggregate scalar subquery in WHERE: AAA trades have
    // px 10.0 < avg(11.0, 12.0) = 11.5; BBB has no quotes (avg NULL),
    // so no row qualifies.
    let rows = run_query(
        &engine,
        "SELECT id FROM trades t WHERE px > (SELECT avg(q.px) FROM quotes q WHERE q.sym = t.sym) ORDER BY id",
    )
    .expect("decorrelated scalar avg");
    assert_eq!(rows, Vec::<Vec<Value>>::new());
    // Uncorrelated EXISTS is unaffected.
    let rows = run_query(
        &engine,
        "SELECT id FROM trades WHERE EXISTS (SELECT 1 FROM quotes) ORDER BY id",
    )
    .expect("uncorrelated exists");
    assert_eq!(rows, vec![vec![Value::Long(1)], vec![Value::Long(2)]]);
}

/// Regression: on a sealed clustered table, `sym IN (SELECT ...)`
/// used to emit each matching trade once per subquery row with the
/// same symbol (the rewritten IN list keeps duplicates and the
/// sealed-slice scan visited each listed symbol id separately).
/// A literal IN list with repeated values behaved the same way.
#[test]
fn in_subquery_clustered_no_duplicates() {
    let engine = Engine::in_memory();
    exec_ok(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG) CLUSTER BY (sym)",
    );
    exec_ok(
        &engine,
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG) CLUSTER BY (sym)",
    );
    exec_ok(
        &engine,
        "INSERT INTO trades VALUES \
         ('2026-01-10 01:00:00','AAA',10.0,2,1),\
         ('2026-01-10 02:00:00','AAA',20.0,3,2),\
         ('2026-01-10 03:00:00','BBB',30.0,4,3)",
    );
    exec_ok(
        &engine,
        "INSERT INTO quotes VALUES \
         ('2026-01-10 01:30:00','AAA',21.0,1,101),\
         ('2026-01-10 01:45:00','AAA',22.0,1,102),\
         ('2026-01-10 01:50:00','AAA',23.0,1,103),\
         ('2026-01-10 03:30:00','BBB',5.0,1,104)",
    );
    exec_ok(&engine, "SEAL TABLE trades");
    exec_ok(&engine, "SEAL TABLE quotes");
    for sql in [
        "SELECT id FROM trades WHERE sym IN (SELECT sym FROM quotes WHERE px > 15.0) ORDER BY ts, id",
        "SELECT id FROM trades WHERE sym IN ('AAA', 'AAA', 'AAA') ORDER BY ts, id",
    ] {
        let rows = run_query(&engine, sql).expect(sql);
        assert_eq!(
            rows,
            vec![vec![Value::Long(1)], vec![Value::Long(2)]],
            "duplicated rows for {sql:?}: {rows:?}"
        );
    }
}

/// `round(float8)` ties-to-even (PG `rint`), `round(numeric)` ties-away
/// (PG numeric), and numeric->integer casts round half away from zero.
/// N5 made bare decimal literals numeric, so float8 coverage below uses
/// explicit `::double` casts.
#[test]
fn round_float_ties_even() {
    let engine = Engine::in_memory();
    let rows = run_query(
        &engine,
        "SELECT round(0.5::double), round(1.5::double), round(2.5::double), \
         round(3.5::double), round(-0.5::double), round(-2.5::double)",
    )
    .expect("round floats");
    let expected = vec![vec![
        Value::Float(0.0),
        Value::Float(2.0),
        Value::Float(2.0),
        Value::Float(4.0),
        Value::Float(0.0),
        Value::Float(-2.0),
    ]];
    assert!(rows_eq(&rows, &expected), "round mismatch: {rows:?}");
    // PG has no round/trunc(float8|real, integer) overloads (42883);
    // the two-argument forms exist only for numeric.
    for sql in [
        "SELECT round(125.0::double, -1)",
        "SELECT round(2.567::double, 2)",
        "SELECT round(2.5::real, 0)",
        "SELECT trunc(2.567::double, 2)",
    ] {
        assert!(engine.execute(sql).is_err(), "{sql} must error");
    }
    // N5 (D4): bare decimals are numeric; PG round(numeric) is ties-away.
    let rows = run_query(
        &engine,
        "SELECT round(0.5), round(1.5), round(2.5), round(-2.5)",
    )
    .expect("round numeric");
    let expected = vec![vec![
        Value::Numeric(Decimal::parse("1").unwrap()),
        Value::Numeric(Decimal::parse("2").unwrap()),
        Value::Numeric(Decimal::parse("3").unwrap()),
        Value::Numeric(Decimal::parse("-3").unwrap()),
    ]];
    assert!(
        rows_eq(&rows, &expected),
        "numeric round mismatch: {rows:?}"
    );
    // N5 (D4): numeric->integer casts round half away from zero (a
    // float8-derived value would round 2.5 to 2 instead).
    let rows = run_query(
        &engine,
        "SELECT round(1250, -2), CAST(2.5 AS LONG), CAST(-2.5 AS LONG)",
    )
    .expect("round long/cast");
    // PG: two-argument round on an integer resolves to
    // round(numeric, integer) -> numeric, ties away from zero.
    let expected = vec![vec![
        Value::Numeric(Decimal::parse("1300").unwrap()),
        Value::Long(3),
        Value::Long(-3),
    ]];
    assert!(rows_eq(&rows, &expected), "long round mismatch: {rows:?}");
}

/// FILL(LINEAR) with NULL aggregate endpoints: interpolation uses
/// the nearest non-NULL anchors; observed NULL buckets stay NULL.
#[test]
fn fill_linear_null_endpoint() {
    let mk = |min: i64, sym: &str, px: Px, qty: i64, id: i64| Row {
        ts: day_start(0) + (9 * 3600 + min * 60) * NS_SEC,
        sym: Some(sym.to_string()),
        px,
        qty: Some(qty),
        id,
    };
    let ds = Dataset {
        trades: vec![
            mk(0, "AAA", Px::Val(10.0), 1, 1),
            mk(15, "AAA", Px::Null, 1, 2),
            mk(45, "AAA", Px::Val(40.0), 1, 3),
            mk(0, "BBB", Px::Null, 2, 4),
            mk(30, "BBB", Px::Val(20.0), 2, 5),
        ],
        quotes: Vec::new(),
        tail_start: 0,
        qtail_start: 0,
        unique_ts: true,
        seed: 0xF111,
    };
    for layout in [Layout::Mem, Layout::MemClusteredResealed] {
        let (engine, _dir) = build_engine(layout, &ds);
        let rows = run_query(
            &engine,
            "SELECT ts, sym, count(*), count(px), sum(qty), avg(px), min(px), max(px) \
             FROM trades SAMPLE BY 15m FILL(LINEAR) ORDER BY ts, sym",
        )
        .expect("fill linear");
        let t = |min: i64| Value::Timestamp(day_start(0) + (9 * 3600 + min * 60) * NS_SEC);
        let aaa = Value::Text("AAA".to_string());
        let bbb = Value::Text("BBB".to_string());
        let iv = |x: f64| Value::Float(x);
        let lg = |x: i64| Value::Long(x);
        let dv = |x: i64| Value::Numeric(Decimal::from_i64(x));
        // #312: count columns stay int8 and sum(qty) stays exact
        // numeric under FILL(LINEAR); interpolated integer values
        // truncate toward zero (the 0.5 count midpoints render 0).
        let expected: Vec<Vec<Value>> = vec![
            vec![
                t(0),
                aaa.clone(),
                lg(1),
                lg(1),
                dv(1),
                iv(10.0),
                iv(10.0),
                iv(10.0),
            ],
            vec![
                t(0),
                bbb.clone(),
                lg(1),
                lg(0),
                dv(2),
                Value::Null,
                Value::Null,
                Value::Null,
            ],
            vec![
                t(15),
                aaa.clone(),
                lg(1),
                lg(0),
                dv(1),
                Value::Null,
                Value::Null,
                Value::Null,
            ],
            // BBB 09:15: only a next anchor (20.0 at 09:30) -> constant.
            // count(px) interpolates 0 (09:00) -> 1 (09:30): 0.5
            // truncates toward zero to 0.
            vec![
                t(15),
                bbb.clone(),
                lg(1),
                lg(0),
                dv(2),
                iv(20.0),
                iv(20.0),
                iv(20.0),
            ],
            // AAA 09:30: avg interpolates 09:00(10) -> 09:45(40)
            // skipping the NULL 09:15 bucket: 10 + 30*2/3 = 30.
            // count(px) interpolates 09:15(0) -> 09:45(1): 0.5 -> 0.
            vec![
                t(30),
                aaa.clone(),
                lg(1),
                lg(0),
                dv(1),
                iv(30.0),
                iv(30.0),
                iv(30.0),
            ],
            vec![
                t(30),
                bbb.clone(),
                lg(1),
                lg(1),
                dv(2),
                iv(20.0),
                iv(20.0),
                iv(20.0),
            ],
            vec![
                t(45),
                aaa,
                lg(1),
                lg(1),
                dv(1),
                iv(40.0),
                iv(40.0),
                iv(40.0),
            ],
        ];
        assert!(
            rows_eq(&rows, &expected),
            "{}: FILL(LINEAR) mismatch:\n{rows:?}\nvs\n{expected:?}",
            layout.name()
        );
    }
}

/// #312 regression: LINEAR interpolation of integral aggregates
/// truncates toward zero (the 1 -> 2 count midpoint 1.5 renders 1,
/// in both mirror directions) and the columns keep their plain
/// result types, observed rows included.
#[test]
fn fill_linear_count_truncates_toward_zero() {
    let mk = |min: i64, sym: &str, qty: i64, id: i64| Row {
        ts: day_start(0) + (9 * 3600 + min * 60) * NS_SEC,
        sym: Some(sym.to_string()),
        px: Px::Val(10.0),
        qty: Some(qty),
        id,
    };
    let ds = Dataset {
        trades: vec![
            mk(0, "AAA", 1, 1),
            mk(30, "AAA", 1, 2),
            mk(31, "AAA", 3, 3),
            mk(0, "BBB", 2, 4),
            mk(1, "BBB", 2, 5),
            mk(30, "BBB", 2, 6),
        ],
        quotes: Vec::new(),
        tail_start: 0,
        qtail_start: 0,
        unique_ts: true,
        seed: 0xF112,
    };
    let (engine, _dir) = build_engine(Layout::Mem, &ds);
    let rows = run_query(
        &engine,
        "SELECT ts, sym, count(*), sum(qty) FROM trades \
         SAMPLE BY 15m FILL(LINEAR) ORDER BY ts, sym",
    )
    .expect("fill linear fractional");
    let t = |min: i64| Value::Timestamp(day_start(0) + (9 * 3600 + min * 60) * NS_SEC);
    let aaa = Value::Text("AAA".to_string());
    let bbb = Value::Text("BBB".to_string());
    let lg = |x: i64| Value::Long(x);
    let dv = |x: i64| Value::Numeric(Decimal::from_i64(x));
    let expected: Vec<Vec<Value>> = vec![
        // AAA: count 1 -> 2, sum 1 -> 4; midpoints 1.5 / 2.5
        // truncate toward zero to 1 / 2.
        vec![t(0), aaa.clone(), lg(1), dv(1)],
        vec![t(0), bbb.clone(), lg(2), dv(4)],
        // BBB mirror gap: count 2 -> 1 midpoint 1.5 also renders 1;
        // sum 4 -> 2 midpoint is exactly 3.
        vec![t(15), aaa.clone(), lg(1), dv(2)],
        vec![t(15), bbb.clone(), lg(1), dv(3)],
        vec![t(30), aaa, lg(2), dv(4)],
        vec![t(30), bbb, lg(1), dv(2)],
    ];
    assert!(
        rows_eq(&rows, &expected),
        "#312 truncated LINEAR mismatch:\n{rows:?}\nvs\n{expected:?}"
    );
    // Without LINEAR the same columns stay integral.
    let plain = run_query(
        &engine,
        "SELECT ts, sym, count(*), sum(qty) FROM trades SAMPLE BY 15m ORDER BY ts, sym",
    )
    .expect("sample plain");
    assert!(
        plain
            .iter()
            .all(|r| matches!(r[2], Value::Long(_)) && matches!(r[3], Value::Numeric(_))),
        "plain SAMPLE BY columns must stay integral: {plain:?}"
    );
}

/// Integer overflow and division by zero are errors (PG); float
/// division by zero yields infinity.
#[test]
fn arithmetic_overflow_divzero_errors() {
    let engine = Engine::in_memory();
    exec_ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG)",
    );
    exec_ok(
        &engine,
        "INSERT INTO t VALUES ('2026-01-10 01:00:00','AAA',10.0,9223372036854775807,1),\
         ('2026-01-10 02:00:00','AAA',20.0,9223372036854775807,2),\
         ('2026-01-10 03:00:00','BBB',30.0,0,3)",
    );
    let err_cases = [
        "SELECT 1/0",
        "SELECT qty/0 FROM t WHERE id = 3",
        "SELECT 9223372036854775807 + 1",
        "SELECT 9223372036854775807 * 2",
        "SELECT qty + qty FROM t WHERE id = 1",
        "SELECT qty * 2 FROM t WHERE id = 1",
        "SELECT qty % 0 FROM t WHERE id = 3",
    ];
    for sql in err_cases {
        let err = run_query(&engine, sql).expect_err(sql);
        assert!(
            err.contains("division by zero") || err.contains("overflow"),
            "expected div0/overflow error for {sql:?}, got: {err}"
        );
    }
    // sum(bigint) no longer overflows: it is exact numeric
    // (design §11.4) — 2 * i64::MAX exactly.
    let rows = run_query(&engine, "SELECT sum(qty) FROM t WHERE id IN (1, 2)").expect("sum qty");
    assert!(
        rows_eq(
            &rows,
            &[vec![Value::Numeric(
                Decimal::parse("18446744073709551614").unwrap()
            )]]
        ),
        "sum(bigint) mismatch: {rows:?}"
    );
    // Float8 division by zero errors 22012 in PostgreSQL; NaN/0 is NaN.
    for sql in [
        "SELECT 1.0::double/0.0::double",
        "SELECT -1.0::double/0.0::double",
    ] {
        let err = run_query(&engine, sql).expect_err(sql);
        assert!(
            err.contains("division by zero"),
            "expected div0 error for {sql:?}, got: {err}"
        );
    }
    let rows = run_query(
        &engine,
        "SELECT 'NaN'::double/0.0::double, 7/2, -7/2, 7%3, -7%3",
    )
    .expect("nan/div0");
    assert_eq!(rows.len(), 1, "div0 rows: {rows:?}");
    assert!(
        matches!(rows[0][0], Value::Float(f) if f.is_nan()),
        "{rows:?}"
    );
    let tail: Vec<Vec<Value>> = rows[0][1..].iter().map(|v| vec![v.clone()]).collect();
    let expected_tail: Vec<Vec<Value>> = [
        [Value::Long(3)],
        [Value::Long(-3)],
        [Value::Long(1)],
        [Value::Long(-1)],
    ]
    .iter()
    .map(|r| r.to_vec())
    .collect();
    assert!(
        rows_eq(&tail, &expected_tail),
        "div results mismatch: {rows:?}"
    );
    // N5 (D4): numeric division by zero is an error, as in PostgreSQL.
    for sql in ["SELECT 1.0 / 0.0", "SELECT 1.0::numeric / 0.0::numeric"] {
        let err = run_query(&engine, sql).expect_err(sql);
        assert!(err.contains("division by zero"), "{sql:?}: {err}");
    }
}

/// INSERT INTO ... SELECT round-trips filtered rows (NULLs kept).
#[test]
fn insert_select_roundtrip() {
    for layout in [Layout::Mem, Layout::Disk] {
        let dir;
        let engine = if layout.disk() {
            dir = tempfile::tempdir().expect("tempdir");
            Engine::open(dir.path()).expect("open disk")
        } else {
            dir = tempfile::tempdir().expect("tempdir");
            Engine::in_memory()
        };
        let _ = &dir;
        exec_ok(
            &engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG)",
        );
        exec_ok(
            &engine,
            "CREATE TABLE log (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG)",
        );
        exec_ok(
            &engine,
            "INSERT INTO trades VALUES \
             ('2026-01-10 01:00:00','AAA',10.0,2,1),\
             ('2026-01-10 02:00:00',NULL,20.0,NULL,2),\
             ('2026-01-10 03:00:00','BBB',NULL,0,3),\
             ('2026-01-10 04:00:00','CCC',40.0,5,4)",
        );
        match engine
            .execute("INSERT INTO log SELECT ts, sym, px, qty, id FROM trades WHERE px > 15.0")
            .expect("insert select")
        {
            QueryResult::Command { rows_affected, .. } => {
                assert_eq!(rows_affected, 2, "{}: affected", layout.name());
            }
            _ => panic!("expected Command result"),
        }
        let rows = run_query(&engine, "SELECT id, sym, px, qty FROM log ORDER BY ts, id")
            .expect("select back");
        let expected: Vec<Vec<Value>> = vec![
            vec![Value::Long(2), Value::Null, Value::Float(20.0), Value::Null],
            vec![
                Value::Long(4),
                Value::Text("CCC".to_string()),
                Value::Float(40.0),
                Value::Long(5),
            ],
        ];
        assert!(
            rows_eq(&rows, &expected),
            "{}: insert-select mismatch: {rows:?}",
            layout.name()
        );
    }
}
