//! Differential tests for the extension aggregates (bool_and/bool_or/every,
//! count_if, product/prd, bit_and/bit_or, max_by/min_by, mode, twap, the
//! regr_* family, skewness/kurtosis).
//!
//! Every expected value is computed by the independent reference helpers
//! in this file from the generated dataset — never by calling the engine.
//! Both backends, NULLs, tombstones, several daily partitions, GROUP BY,
//! SAMPLE BY with FILL, HAVING and two rayon thread counts are covered.

use esuyo_tsdb::{Engine, QueryResult};
use std::collections::BTreeMap;
use std::process::Command;

#[derive(Clone)]
struct Row {
    day: i64,
    hour: i64,
    sym: &'static str,
    v: Option<i64>,
    k: Option<i64>,
    px: Option<f64>,
    np_units: Option<i64>, // NUMERIC(12,4) value = units / 10000
    deleted: bool,
}

fn dataset() -> Vec<Row> {
    (0..12)
        .map(|i| Row {
            day: i / 3,
            hour: 9 + i % 3,
            sym: if i % 2 == 0 { "AAA" } else { "BBB" },
            v: if i % 7 == 0 { None } else { Some(i * 10 + 1) },
            k: if i % 6 == 0 { None } else { Some((i * 7) % 5) },
            px: if i % 4 == 0 {
                None
            } else {
                Some(100.0 + i as f64)
            },
            np_units: if i % 4 == 0 {
                None
            } else {
                Some(100_0000 + i * 1250)
            },
            deleted: i % 5 == 2,
        })
        .collect()
}

impl Row {
    /// Three-valued boolean condition: NULL when v is NULL. Booleans have
    /// no NULL sentinel in storage, so a comparison over a nullable LONG
    /// is the way to exercise NULL conditions.
    fn cond(&self) -> Option<bool> {
        self.v.map(|v| v > 100)
    }
}

fn ts_text(day: i64, hour: i64) -> String {
    format!("2026-01-{:02} {:02}:00:00", day + 1, hour)
}

fn live(rows: &[Row]) -> Vec<&Row> {
    rows.iter().filter(|r| !r.deleted).collect()
}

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

/// number string independent of the engine's float formatting
fn num(v: Option<f64>) -> Option<String> {
    // The engine renders NaN/infinite float aggregates as NULL; mirror
    // that so the reference never expects a "NaN" text cell.
    v.filter(|x| x.is_finite()).map(|x| format!("{x:.10}"))
}

fn int(v: Option<i64>) -> Option<String> {
    v.map(|x| x.to_string())
}

fn boolean(v: Option<bool>) -> Option<String> {
    v.map(|b| if b { "t" } else { "f" }.to_string())
}

fn close(actual: Option<&str>, expected: Option<&str>, ctx: &str) {
    match (actual, expected) {
        (None, None) => {}
        (Some(a), Some(e)) => match (a.parse::<f64>(), e.parse::<f64>()) {
            (Ok(a), Ok(e)) => {
                let tol = 1e-7 * (1.0 + a.abs().max(e.abs()));
                assert!((a - e).abs() <= tol, "{ctx}: got {a}, expected {e}");
            }
            _ => assert_eq!(a, e, "{ctx}"),
        },
        (a, e) => panic!("{ctx}: got {a:?}, expected {e:?}"),
    }
}

fn close_rows(actual: &[Vec<Option<String>>], expected: &[Vec<Option<String>>], ctx: &str) {
    assert_eq!(actual.len(), expected.len(), "{ctx}: row count");
    for (i, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(a.len(), e.len(), "{ctx}: column count at row {i}");
        for (j, (av, ev)) in a.iter().zip(e.iter()).enumerate() {
            close(
                av.as_deref(),
                ev.as_deref(),
                &format!("{ctx} row {i} col {j}"),
            );
        }
    }
}

fn build(engine: &Engine, rows: &[Row], interleave: bool) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG, \
         k LONG, px DOUBLE, np NUMERIC(12,4))",
    );
    let mut order: Vec<usize> = (0..rows.len()).collect();
    if interleave {
        order.reverse();
    }
    for chunk in order.chunks(5) {
        let values: Vec<String> = chunk
            .iter()
            .map(|&i| {
                let r = &rows[i];
                let val = |x: Option<String>| x.unwrap_or_else(|| "NULL".into());
                format!(
                    "('{}', '{}', {}, {}, {}, {})",
                    ts_text(r.day, r.hour),
                    r.sym,
                    val(int(r.v)),
                    val(int(r.k)),
                    val(r.px.map(|x| x.to_string())),
                    val(r
                        .np_units
                        .map(|u| format!("{}.{:04}", u / 10000, u % 10000))),
                )
            })
            .collect();
        ok(
            engine,
            &format!("INSERT INTO t VALUES {}", values.join(", ")),
        );
    }
    for r in rows.iter().filter(|r| r.deleted) {
        ok(
            engine,
            &format!("DELETE FROM t WHERE ts = '{}'", ts_text(r.day, r.hour)),
        );
    }
}

fn both_backends(f: impl Fn(&Engine, &str)) {
    let mem = Engine::in_memory();
    build(&mem, &dataset(), false);
    f(&mem, "mem/ordered");
    let mem = Engine::in_memory();
    build(&mem, &dataset(), true);
    f(&mem, "mem/reversed");

    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Engine::open(dir.path()).expect("open disk engine");
    build(&disk, &dataset(), false);
    f(&disk, "disk/ordered");
    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Engine::open(dir.path()).expect("open disk engine");
    build(&disk, &dataset(), true);
    f(&disk, "disk/reversed");
}

#[test]
fn ext_disk_sealed_updated_and_reopened() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open disk engine");
        // SEAL needs a configured CLUSTER BY column; use a dedicated
        // clustered table for this case.
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG, k LONG, \
             px DOUBLE) CLUSTER BY (sym)",
        );
        for chunk in dataset().chunks(5) {
            let values: Vec<String> = chunk
                .iter()
                .map(|r| {
                    let val = |x: Option<String>| x.unwrap_or_else(|| "NULL".into());
                    format!(
                        "('{}', '{}', {}, {}, {})",
                        ts_text(r.day, r.hour),
                        r.sym,
                        val(int(r.v)),
                        val(int(r.k)),
                        val(r.px.map(|x| x.to_string())),
                    )
                })
                .collect();
            ok(
                &engine,
                &format!("INSERT INTO t VALUES {}", values.join(", ")),
            );
        }
        for r in dataset().iter().filter(|r| r.deleted) {
            ok(
                &engine,
                &format!("DELETE FROM t WHERE ts = '{}'", ts_text(r.day, r.hour)),
            );
        }
        engine
            .execute("SEAL TABLE t FOR DATE '2026-01-01'")
            .expect("seal first day");
        engine
            .execute("UPDATE t SET v = 999 WHERE ts = '2026-01-02 09:00:00'")
            .expect("update a row");
    }
    let engine = Engine::open(dir.path()).expect("reopen disk engine");
    let mut rows = dataset();
    rows[3].v = Some(999);
    let lr = live(&rows);
    let by = by_key(&lr, true);
    let min = by_key(&lr, false);
    let r = regr(&lr);
    let m = moments(&lr);
    let expected = vec![vec![
        int(Some(count_if(&lr))),
        int(bit_and(&lr)),
        int(bit_or(&lr)),
        int(by.and_then(|b| b.v)),
        int(min.and_then(|b| b.v)),
        int(mode(&lr)),
        num(twap(&lr)),
        num(r.map(|r| r.0)),
        num(skew(m)),
        num(kurt(m)),
    ]];
    let got = text_rows(
        &engine,
        "SELECT count_if(v > 100), bit_and(v), bit_or(v), \
         max_by(v, k), min_by(v, k), mode(v), twap(ts, px), regr_slope(px, v), \
         skewness(px), kurtosis(px) FROM t",
    );
    close_rows(&got, &expected, "sealed + updated + reopened disk");
}

// ---------------------------------------------------------------------------
// Independent reference aggregates
// ---------------------------------------------------------------------------

fn bool_and(rows: &[&Row]) -> Option<bool> {
    let mut seen = false;
    let mut all = true;
    for r in rows {
        if let Some(b) = r.cond() {
            seen = true;
            all &= b;
        }
    }
    seen.then_some(all)
}

fn bool_or(rows: &[&Row]) -> Option<bool> {
    let mut seen = false;
    let mut any = false;
    for r in rows {
        if let Some(b) = r.cond() {
            seen = true;
            any |= b;
        }
    }
    seen.then_some(any)
}

fn count_if(rows: &[&Row]) -> i64 {
    rows.iter().filter(|r| r.cond() == Some(true)).count() as i64
}

fn product(rows: &[&Row]) -> Option<f64> {
    let mut p: Option<f64> = None;
    for r in rows {
        if let Some(v) = r.v {
            p = Some(p.map_or(v as f64, |x| x * v as f64));
        }
    }
    p
}

fn bit_and(rows: &[&Row]) -> Option<i64> {
    let mut p: Option<i64> = None;
    for r in rows {
        if let Some(v) = r.v {
            p = Some(p.map_or(v, |x| x & v));
        }
    }
    p
}

fn bit_or(rows: &[&Row]) -> Option<i64> {
    let mut p: Option<i64> = None;
    for r in rows {
        if let Some(v) = r.v {
            p = Some(p.map_or(v, |x| x | v));
        }
    }
    p
}

/// keyed extreme: prefer greater/lesser key; rows are walked in
/// storage order and equal keys keep the first-stored row (issue
/// #293: a NULL value at the extremal key also wins).
fn by_key<'a>(rows: &[&'a Row], max: bool) -> Option<&'a Row> {
    let mut best: Option<&Row> = None;
    for r in rows {
        let Some(k) = r.k else {
            continue;
        };
        let replace = match best {
            None => true,
            Some(b) => {
                let bk = b.k.unwrap();
                if max {
                    k > bk
                } else {
                    k < bk
                }
            }
        };
        if replace {
            best = Some(r);
        }
    }
    best
}

fn mode(rows: &[&Row]) -> Option<i64> {
    let mut counts: BTreeMap<i64, (usize, i64)> = BTreeMap::new();
    for r in rows {
        if let Some(v) = r.v {
            let e = counts.entry(v).or_insert((0, v));
            e.0 += 1;
        }
    }
    counts
        .values()
        .max_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)))
        .map(|e| e.1)
}

fn twap(rows: &[&Row]) -> Option<f64> {
    let mut pairs: Vec<(f64, f64)> = rows
        .iter()
        .filter_map(|r| match (r.day, r.hour, r.px) {
            (d, h, Some(p)) => Some(((d * 86400 + h * 3600) as f64, p)),
            _ => None,
        })
        .collect();
    pairs.sort_by(|a, b| a.0.total_cmp(&b.0));
    let mut weighted = 0.0;
    let mut total = 0.0;
    for w in pairs.windows(2) {
        let dt = w[1].0 - w[0].0;
        if dt > 0.0 {
            weighted += w[0].1 * dt;
            total += dt;
        }
    }
    if total == 0.0 {
        pairs.last().map(|p| p.1)
    } else {
        Some(weighted / total)
    }
}

fn moments(rows: &[&Row]) -> (f64, f64, f64, f64, usize) {
    // (mean, m2, m3, m4, n) about the mean, population denominators.
    let xs: Vec<f64> = rows.iter().filter_map(|r| r.px).collect();
    if xs.is_empty() {
        return (0.0, 0.0, 0.0, 0.0, 0);
    }
    let n = xs.len() as f64;
    let mean = xs.iter().sum::<f64>() / n;
    let d: Vec<f64> = xs.iter().map(|x| x - mean).collect();
    let m2 = d.iter().map(|x| x * x).sum::<f64>() / n;
    let m3 = d.iter().map(|x| x * x * x).sum::<f64>() / n;
    let m4 = d.iter().map(|x| x * x * x * x).sum::<f64>() / n;
    (mean, m2, m3, m4, xs.len())
}

/// Bias-corrected sample skewness (PostgreSQL/pandas/Excel). `m` holds the
/// population central moments (divided by n) and the count.
fn skew(m: (f64, f64, f64, f64, usize)) -> Option<f64> {
    if m.4 < 3 || m.1 <= 0.0 {
        return None;
    }
    let n = m.4 as f64;
    let s = (m.1 * n / (n - 1.0)).sqrt();
    Some(n / ((n - 1.0) * (n - 2.0)) * (n * m.2) / (s * s * s))
}

/// Bias-corrected sample excess kurtosis (PostgreSQL/pandas/Excel).
fn kurt(m: (f64, f64, f64, f64, usize)) -> Option<f64> {
    if m.4 < 4 || m.1 <= 0.0 {
        return None;
    }
    let n = m.4 as f64;
    let s = (m.1 * n / (n - 1.0)).sqrt();
    let s4 = (s * s) * (s * s);
    Some(
        n * (n + 1.0) / ((n - 1.0) * (n - 2.0) * (n - 3.0)) * (n * m.3) / s4
            - 3.0 * (n - 1.0) * (n - 1.0) / ((n - 2.0) * (n - 3.0)),
    )
}

/// (slope, intercept, count, avgx, avgy, sxx, syy, sxy, r2)
type RegrStat = (f64, f64, i64, f64, f64, f64, f64, f64, f64);

fn regr(rows: &[&Row]) -> Option<RegrStat> {
    // PostgreSQL's regr_*(Y, X): here Y = px, X = v.
    let pairs: Vec<(f64, f64)> = rows
        .iter()
        .filter_map(|r| match (r.px, r.v) {
            (Some(y), Some(x)) => Some((y, x as f64)),
            _ => None,
        })
        .collect();
    if pairs.is_empty() {
        return None;
    }
    let n = pairs.len() as f64;
    let mx = pairs.iter().map(|p| p.1).sum::<f64>() / n;
    let my = pairs.iter().map(|p| p.0).sum::<f64>() / n;
    let sxx: f64 = pairs.iter().map(|p| (p.1 - mx).powi(2)).sum();
    let syy: f64 = pairs.iter().map(|p| (p.0 - my).powi(2)).sum();
    let sxy: f64 = pairs.iter().map(|p| (p.1 - mx) * (p.0 - my)).sum();
    let slope = if sxx == 0.0 { f64::NAN } else { sxy / sxx };
    let intercept = my - slope * mx;
    let r2 = if sxx == 0.0 {
        f64::NAN
    } else if syy == 0.0 {
        1.0
    } else {
        (sxy / (sxx * syy).sqrt()).powi(2)
    };
    Some((
        slope,
        intercept,
        pairs.len() as i64,
        mx,
        my,
        sxx,
        syy,
        sxy,
        r2,
    ))
}

fn groups<'a>(rows: &'a [&'a Row]) -> BTreeMap<&'static str, Vec<&'a Row>> {
    let mut g = BTreeMap::new();
    for r in rows {
        g.entry(r.sym).or_insert_with(Vec::new).push(*r);
    }
    g
}

// ---------------------------------------------------------------------------
// Plain / GROUP BY / HAVING / SAMPLE BY
// ---------------------------------------------------------------------------

fn check_plain_and_grouped(engine: &Engine, label: &str) {
    let rows = dataset();
    let lr = live(&rows);

    let by = by_key(&lr, true);
    let min = by_key(&lr, false);
    let r = regr(&lr).unwrap();
    let m = moments(&lr);
    let expected = vec![vec![
        boolean(bool_and(&lr)),
        boolean(bool_or(&lr)),
        int(Some(count_if(&lr))),
        num(product(&lr)),
        int(bit_and(&lr)),
        int(bit_or(&lr)),
        int(by.and_then(|b| b.v)),
        int(min.and_then(|b| b.v)),
        int(mode(&lr)),
        num(twap(&lr)),
        num(Some(r.0)),
        num(Some(r.1)),
        int(Some(r.2)),
        num(skew(m)),
        num(kurt(m)),
    ]];
    let sql = "SELECT bool_and(v > 100), bool_or(v > 100), count_if(v > 100), product(v), \
               bit_and(v), bit_or(v), max_by(v, k), min_by(v, k), mode(v), \
               twap(ts, px), regr_slope(px, v), regr_intercept(px, v), \
               regr_count(px, v), skewness(px), kurtosis(px) FROM t";
    let got = text_rows(engine, sql);
    close_rows(&got, &expected, &format!("{label}: plain"));

    // GROUP BY with HAVING: include every function so each is exercised
    // through the grouped-plus-HAVING path.
    let mut expected = Vec::new();
    for (sym, g) in groups(&lr) {
        if bool_or(&g) != Some(true) {
            continue;
        }
        let by = by_key(&g, true);
        let m = moments(&g);
        let rg = regr(&g).unwrap();
        expected.push(vec![
            Some(sym.to_string()),
            boolean(bool_or(&g)),
            int(Some(count_if(&g))),
            int(mode(&g)),
            num(Some(rg.0)),
            num(skew(m)),
            int(by.and_then(|b| b.v)),
        ]);
    }
    let got = text_rows(
        engine,
        "SELECT sym, bool_or(v > 100), count_if(v > 100), mode(v), regr_slope(px, v), \
         skewness(px), max_by(v, k) FROM t GROUP BY sym \
         HAVING bool_or(v > 100) ORDER BY sym",
    );
    close_rows(&got, &expected, &format!("{label}: GROUP BY + HAVING"));

    // SAMPLE BY 1h with FILL(NULL): each bucket computed independently.
    let all_rows = dataset();
    let mut buckets: BTreeMap<i64, Vec<&Row>> = BTreeMap::new();
    for row in &all_rows {
        // A bucket with only tombstoned rows still exists: FILL does not
        // replace it, and count_if over it is 0.
        buckets
            .entry(row.day * 86400 + row.hour * 3600)
            .or_default()
            .push(row);
    }
    // FILL(NULL) materialises every 1h bucket in the range, including
    // empty ones, with NULLs in every aggregate column.
    let first_bucket = buckets.keys().min().copied().unwrap_or(0);
    let last_bucket = buckets.keys().max().copied().unwrap_or(0);
    let mut expected = Vec::new();
    for bucket in (first_bucket..=last_bucket).step_by(3600) {
        let ts = Some(ts_text(bucket / 86400, (bucket % 86400) / 3600));
        match buckets.get(&bucket) {
            // count_if is a COUNT under the hood: an empty bucket still
            // reports 0 even though FILL(NULL) nulls the other columns.
            None => expected.push(vec![ts, None, Some("0".into()), None, None, None]),
            Some(all) => {
                let g: Vec<&Row> = all.iter().copied().filter(|r| !r.deleted).collect();
                let r = regr(&g);
                expected.push(vec![
                    ts,
                    boolean(bool_and(&g)),
                    int(Some(count_if(&g))),
                    num(r.map(|r| r.0)),
                    int(mode(&g)),
                    num(twap(&g)),
                ]);
            }
        }
    }
    let got = text_rows(
        engine,
        "SELECT ts, bool_and(v > 100), count_if(v > 100), regr_slope(px, v), mode(v), \
         twap(ts, px) FROM t SAMPLE BY 1h FILL(NULL) ORDER BY ts",
    );
    close_rows(&got, &expected, &format!("{label}: SAMPLE BY FILL"));
}

#[test]
fn ext_plain_grouped_sample_by_differential() {
    both_backends(check_plain_and_grouped);
}

#[test]
fn ext_aliases_and_numeric_exactness() {
    let engine = Engine::in_memory();
    build(&engine, &dataset(), false);
    let sql_alias = "SELECT every(v > 100), prd(v), arg_max(v, k), arg_min(v, k), \
                     weighted_avg(k, v) FROM t";
    let sql_canon = "SELECT bool_and(v > 100), product(v), max_by(v, k), min_by(v, k), \
                     wavg(k, v) FROM t";
    assert_eq!(text_rows(&engine, sql_alias), text_rows(&engine, sql_canon));

    // Exact numeric product: 1.5 * 2.0 * 4.0 = 12 exactly. The engine
    // must return an exact decimal (no float rounding), whatever display
    // scale its Decimal accumulator chooses.
    ok(&engine, "CREATE TABLE pn (np NUMERIC(12,4))");
    ok(
        &engine,
        "INSERT INTO pn VALUES (1.5000), (2.0000), (4.0000)",
    );
    let got = text_rows(&engine, "SELECT product(np) FROM pn");
    let s = got[0][0].as_deref().expect("numeric product");
    let (whole, frac) = s.split_once('.').expect("decimal rendering");
    assert_eq!(whole, "12", "exact numeric product integer part");
    assert!(
        frac.chars().all(|c| c == '0'),
        "exact numeric product fraction: {s}"
    );
}

#[test]
fn ext_empty_and_null_inputs() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE e (ts TIMESTAMP, v LONG, px DOUBLE, np NUMERIC(12,4))",
    );
    let row = text_rows(
        &engine,
        "SELECT bool_and(v > 100), bool_or(v > 100), count_if(v > 100), product(v), bit_and(v), \
         bit_or(v), max_by(v, v), mode(v), twap(ts, px), regr_slope(px, v), \
         regr_count(px, v), skewness(px), kurtosis(px) FROM e",
    );
    assert_eq!(
        row[0],
        vec![
            None,
            None,
            Some("0".into()),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some("0".into()),
            None,
            None
        ],
        "empty table"
    );

    ok(
        &engine,
        "INSERT INTO e VALUES ('2026-01-01 00:00:00', NULL, NULL, NULL)",
    );
    let row = text_rows(
        &engine,
        "SELECT bool_and(v > 100), bool_or(v > 100), count_if(v > 100), product(v), mode(v), \
         max_by(v, v), twap(ts, px) FROM e",
    );
    assert_eq!(row[0][0], None, "all-NULL bool_and");
    assert_eq!(row[0][1], None, "all-NULL bool_or");
    assert_eq!(row[0][2], Some("0".into()), "count_if ignores NULL");
    assert_eq!(row[0][6], None, "twap all-NULL");
}

#[test]
fn ext_twap_convention_is_precise() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE w (ts TIMESTAMP, px DOUBLE, np NUMERIC(12,4))",
    );
    // prices 100, 200, 400 at t=0,1h,2h:
    // previous-observation weights: 100*1h + 200*1h, total 2h => 150.
    ok(
        &engine,
        "INSERT INTO w VALUES \
         ('2026-01-01 00:00:00', 100, 100.0000), \
         ('2026-01-01 01:00:00', 200, 200.0000), \
         ('2026-01-01 02:00:00', 400, 400.0000)",
    );
    let got = text_rows(&engine, "SELECT twap(ts, px), twap(ts, np) FROM w");
    close(got[0][0].as_deref(), Some("150"), "twap f64 convention");
    // Exact decimal: the value must be precisely 150, whatever display
    // scale the Decimal accumulator chooses.
    let s = got[0][1].as_deref().expect("twap numeric");
    let (whole, frac) = s.split_once('.').expect("decimal rendering");
    assert_eq!(whole, "150", "twap exact numeric integer part");
    assert!(
        frac.chars().all(|c| c == '0'),
        "twap exact numeric fraction: {s}"
    );

    // A NULL price is skipped; the surviving prices keep their original
    // intervals (no forward-fill across the NULL row).
    ok(
        &engine,
        "INSERT INTO w VALUES ('2026-01-01 03:00:00', NULL, NULL)",
    );
    let got = text_rows(&engine, "SELECT twap(ts, px) FROM w");
    close(got[0][0].as_deref(), Some("150"), "twap skips NULL prices");

    // All timestamps equal: deterministic price at that timestamp.
    ok(&engine, "CREATE TABLE u (ts TIMESTAMP, px DOUBLE)");
    ok(
        &engine,
        "INSERT INTO u VALUES ('2026-01-01 00:00:00', 7), ('2026-01-01 00:00:00', 3)",
    );
    let got = text_rows(&engine, "SELECT twap(ts, px) FROM u");
    close(got[0][0].as_deref(), Some("3"), "twap equal-timestamp tie");
}

#[test]
fn ext_invalid_arguments_are_refused() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE e (ts TIMESTAMP, v LONG, px DOUBLE)");
    for sql in [
        "SELECT bool_and(v) FROM e",         // needs boolean
        "SELECT count_if(v) FROM e",         // needs boolean
        "SELECT bit_and(px) FROM e",         // needs integer
        "SELECT twap(px, px) FROM e",        // needs timestamp first
        "SELECT product(ts) FROM e",         // needs numeric
        "SELECT max_by(v) FROM e",           // needs two args
        "SELECT regr_slope(px) FROM e",      // needs two args
        "SELECT mode(DISTINCT v) FROM e",    // DISTINCT unsupported
        "SELECT bool_and(v) OVER () FROM e", // window unsupported
    ] {
        assert!(engine.execute(sql).is_err(), "expected an error for {sql}");
    }
}

/// Child mode of the thread-count check: prints a digest of the same
/// queries the parent runs so 1 vs 4 rayon threads can be compared.
#[test]
fn ext_parallel_safety_digest() {
    if std::env::var_os("EXT_AGG_CHILD").is_some() {
        let engine = Engine::in_memory();
        build(&engine, &dataset(), true);
        let mut digest = String::from("DIGEST:");
        for sql in [
            "SELECT bool_and(v > 100), count_if(v > 100), product(v), bit_and(v), bit_or(v), \
             mode(v), twap(ts, px), regr_slope(px, v), skewness(px), kurtosis(px) FROM t",
            "SELECT sym, max_by(v, k), min_by(v, k), product(v), mode(v), \
             regr_sxy(px, v) FROM t GROUP BY sym ORDER BY sym",
            "SELECT ts, bool_and(v > 100), count_if(v > 100), mode(v), twap(ts, px) \
             FROM t SAMPLE BY 1h FILL(NULL) ORDER BY ts",
            // FILTER on extension aggregates (including the two-argument
            // ones) must give the same answer at 1 and 4 rayon threads.
            "SELECT count_if(v > 100) FILTER (WHERE v > 100), \
             product(v) FILTER (WHERE v > 100), \
             max_by(v, k) FILTER (WHERE v > 100), \
             twap(ts, px) FILTER (WHERE v > 100), \
             regr_slope(px, v) FILTER (WHERE v > 100), \
             skewness(px) FILTER (WHERE v > 100) FROM t",
        ] {
            for row in text_rows(&engine, sql) {
                for c in row {
                    digest.push_str(c.as_deref().unwrap_or("NULL"));
                    digest.push('|');
                }
                digest.push('\n');
            }
        }
        println!("{digest}");
        return;
    }
    let exe = std::env::current_exe().expect("current exe");
    let mut digests = Vec::new();
    for threads in ["1", "4"] {
        let out = Command::new(&exe)
            .arg("--exact")
            .arg("ext_parallel_safety_digest")
            .arg("--nocapture")
            .env("EXT_AGG_CHILD", "1")
            .env("RAYON_NUM_THREADS", threads)
            .output()
            .expect("spawn child");
        assert!(
            out.status.success(),
            "child failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8(out.stdout).expect("utf8");
        let digest = stdout
            .lines()
            .find(|l| l.starts_with("DIGEST:"))
            .unwrap_or("")
            .to_string();
        assert!(digest.len() > 10, "empty digest at {threads} threads");
        digests.push(digest);
    }
    assert_eq!(
        digests[0], digests[1],
        "results differ with rayon thread count"
    );
}

#[test]
fn sample_moments_on_asymmetric_data() {
    // Independent Python calculation for [1, 2, 3, 4, 10]:
    //   sample skewness       = 1.697056274847714
    //   sample excess kurtosis = 3.1519999999999992
    // The population forms (1.1384..., -0.212) must NOT be returned.
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE sk (v DOUBLE)");
    ok(&engine, "INSERT INTO sk VALUES (1),(2),(3),(4),(10)");
    let got = text_rows(&engine, "SELECT SKEWNESS(v), KURTOSIS(v) FROM sk");
    assert_eq!(got.len(), 1);
    close(
        got[0][0].as_deref(),
        Some("1.697056274847714"),
        "sample skewness",
    );
    close(
        got[0][1].as_deref(),
        Some("3.1519999999999992"),
        "sample excess kurtosis",
    );

    // NULL below the required sample count and on zero variance.
    ok(&engine, "CREATE TABLE tiny (v DOUBLE)");
    ok(&engine, "INSERT INTO tiny VALUES (1),(2)");
    assert_eq!(
        text_rows(&engine, "SELECT SKEWNESS(v), KURTOSIS(v) FROM tiny"),
        vec![vec![None, None]],
        "n=2 -> NULL for both"
    );
    ok(&engine, "CREATE TABLE flat (v DOUBLE)");
    ok(&engine, "INSERT INTO flat VALUES (7),(7),(7),(7),(7)");
    assert_eq!(
        text_rows(&engine, "SELECT SKEWNESS(v), KURTOSIS(v) FROM flat"),
        vec![vec![None, None]],
        "zero variance -> NULL for both"
    );
}

/// Builds the FILTER dataset used by the next test. Rows with `v` outside
/// (1, 100) or with NULL `v` must be skipped entirely by `FILTER (v>1 AND v<100)`.
fn build_filter_data(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE f (ts TIMESTAMP, g SYMBOL, v LONG, k LONG, px DOUBLE)",
    );
    ok(
        engine,
        "INSERT INTO f VALUES \
         ('2026-01-01 00:00:00', 'A', 1, 5, 10.0), \
         ('2026-01-01 01:00:00', 'A', 2, 3, 20.0), \
         ('2026-01-01 02:00:00', 'B', 3, 1, 30.0), \
         ('2026-01-01 03:00:00', 'B', 4, 7, 100.0), \
         ('2026-01-01 04:00:00', 'B', NULL, 9, 1000.0), \
         ('2026-01-01 05:00:00', 'B', 1000, 2, 500.0)",
    );
}

const FILTER_AGGS: &[&str] = &[
    "count_if(v > 2)",
    "bool_and(v > 2)",
    "bool_or(v > 2)",
    "product(v)",
    "bit_and(v)",
    "bit_or(v)",
    "mode(v)",
    "max_by(v, k)",
    "min_by(v, k)",
    "twap(ts, px)",
    "regr_slope(px, v)",
    "regr_count(px, v)",
    "skewness(px)",
];

fn filtered_select() -> String {
    let cols = FILTER_AGGS
        .iter()
        .map(|a| format!("{a} FILTER (WHERE v > 1 AND v < 100)"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("SELECT {cols} FROM f")
}

fn assert_filter_row(got: &[Option<String>], ctx: &str) {
    // Filtered rows are v=2 (k=3,px=20), v=3 (k=1,px=30), v=4 (k=7,px=100).
    assert_eq!(got.len(), 13, "{ctx}: column count");
    close(got[0].as_deref(), Some("2"), &format!("{ctx} count_if"));
    close(got[1].as_deref(), Some("f"), &format!("{ctx} bool_and"));
    close(got[2].as_deref(), Some("t"), &format!("{ctx} bool_or"));
    close(got[3].as_deref(), Some("24"), &format!("{ctx} product"));
    close(got[4].as_deref(), Some("0"), &format!("{ctx} bit_and"));
    close(got[5].as_deref(), Some("7"), &format!("{ctx} bit_or"));
    close(got[6].as_deref(), Some("2"), &format!("{ctx} mode"));
    close(got[7].as_deref(), Some("4"), &format!("{ctx} max_by"));
    close(got[8].as_deref(), Some("3"), &format!("{ctx} min_by"));
    close(got[9].as_deref(), Some("25"), &format!("{ctx} twap"));
    close(got[10].as_deref(), Some("40"), &format!("{ctx} regr_slope"));
    close(got[11].as_deref(), Some("3"), &format!("{ctx} regr_count"));
    close(
        got[12].as_deref(),
        Some("1.6300591617118858"),
        &format!("{ctx} skewness"),
    );
}

#[test]
fn filter_on_ext_aggregates_plain_grouped_sample_by() {
    let engine = Engine::in_memory();
    build_filter_data(&engine);

    // Plain: the filter must exclude v=1, v=1000 and the NULL-v row.
    let got = text_rows(&engine, &filtered_select());
    assert_eq!(got.len(), 1, "plain row count");
    assert_filter_row(&got[0], "plain");

    // Grouped: group A has only v=1/2 -> filtered v=2 only; group B has
    // v=3/4/NULL/1000 -> filtered v=3/4 only. Check a few representative
    // columns with independently computed values.
    let grouped = text_rows(
        &engine,
        "SELECT g, count_if(v > 2) FILTER (WHERE v > 1 AND v < 100) AS ci, \
         product(v) FILTER (WHERE v > 1 AND v < 100) AS p, \
         max_by(v, k) FILTER (WHERE v > 1 AND v < 100) AS mb, \
         regr_count(px, v) FILTER (WHERE v > 1 AND v < 100) AS rc \
         FROM f GROUP BY g ORDER BY g",
    );
    assert_eq!(grouped.len(), 2);
    assert_eq!(grouped[0][0].as_deref(), Some("A"));
    close(grouped[0][1].as_deref(), Some("0"), "A count_if");
    close(grouped[0][2].as_deref(), Some("2"), "A product");
    close(grouped[0][3].as_deref(), Some("2"), "A max_by");
    close(grouped[0][4].as_deref(), Some("1"), "A regr_count");
    assert_eq!(grouped[1][0].as_deref(), Some("B"));
    close(grouped[1][1].as_deref(), Some("2"), "B count_if");
    close(grouped[1][2].as_deref(), Some("12"), "B product");
    close(grouped[1][3].as_deref(), Some("4"), "B max_by");
    close(grouped[1][4].as_deref(), Some("2"), "B regr_count");

    // SAMPLE BY: hourly buckets; only 01:00/02:00/03:00 pass the filter.
    let sampled = text_rows(
        &engine,
        "SELECT ts, count_if(v > 2) FILTER (WHERE v > 1 AND v < 100) AS ci, \
         product(v) FILTER (WHERE v > 1 AND v < 100) AS p \
         FROM f SAMPLE BY 1h FILL(NULL) ORDER BY ts",
    );
    assert_eq!(sampled.len(), 6, "sample-by bucket count");
    for (i, ci, p) in [
        (1, "0", Some("2")),
        (2, "1", Some("3")),
        (3, "1", Some("4")),
    ] {
        close(
            sampled[i][1].as_deref(),
            Some(ci),
            &format!("sample ci row {i}"),
        );
        close(
            sampled[i][2].as_deref(),
            p,
            &format!("sample product row {i}"),
        );
    }
    // Buckets 00:00 (v=1 fails the filter), 04:00 (NULL v) and 05:00
    // (v=1000 fails the filter) have no qualifying rows.
    for i in [0, 4, 5] {
        assert_eq!(sampled[i][1].as_deref(), Some("0"), "sample ci row {i}");
        assert_eq!(sampled[i][2], None, "sample product row {i}");
    }
}

/// The collecting aggregates that retain one entry per input charge the
/// per-query memory budget and fail with `ResultTooLarge` like the other
/// materialising queries; cheap aggregates over the same rows do not.
#[test]
fn ext_high_cardinality_respects_query_memory_limit() {
    use esuyo_tsdb::{EngineOptions, Error};

    let engine = Engine::in_memory_with_options(EngineOptions {
        query_memory_limit_bytes: 100_000,
        total_memory_limit_bytes: 0,
        ..EngineOptions::default()
    });
    ok(&engine, "CREATE TABLE ml (k LONG, px DOUBLE)");
    const N: i64 = 5_000;
    let mut loaded = 0i64;
    while loaded < N {
        let n = (N - loaded).min(1_000);
        let values: Vec<String> = (loaded..loaded + n)
            .map(|i| format!("({i},{})", i as f64 + 1.0))
            .collect();
        ok(
            &engine,
            &format!("INSERT INTO ml VALUES {}", values.join(", ")),
        );
        loaded += n;
    }

    // mode charges 96 bytes per distinct key and twap 32 per retained pair:
    // 5,000 of either blows a 100 KB per-query budget.
    for sql in ["SELECT mode(k) FROM ml", "SELECT twap(k, px) FROM ml"] {
        let err = engine
            .execute(sql)
            .expect_err("high-cardinality aggregate must hit the query memory limit");
        assert!(matches!(err, Error::ResultTooLarge(_)), "{sql}: {err:?}");
    }

    // Cheap aggregates do not charge, and the budget is released after each
    // rejection so a second oversized query is still refused independently.
    let rows = text_rows(&engine, "SELECT count(*), count_if(k >= 0) FROM ml");
    assert_eq!(rows[0][0].as_deref(), Some("5000"));
    assert_eq!(rows[0][1].as_deref(), Some("5000"));
    assert!(engine.execute("SELECT mode(k) FROM ml").is_err());
}

#[test]
fn extension_aggregates_accept_dates() {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE d (ts TIMESTAMP, v LONG)").unwrap();
    e.execute(
        "INSERT INTO d VALUES ('2024-01-01 09:00:00', 1), ('2024-01-01 10:00:00', 2), \
         ('2024-01-03 09:00:00', 3)",
    )
    .unwrap();
    let got = e
        .execute("SELECT mode(ts::date), max_by(ts::date, v), min_by(v, ts::date) FROM d")
        .unwrap();
    let shown = format!("{got:?}");
    assert!(
        shown.contains("Date"),
        "results keep the DATE type: {shown}"
    );
}
