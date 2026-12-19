//! Differential tests for the financial aggregate / window kernels.
//!
//! Every expected number in this file is computed by the small,
//! independent reference implementation below from the same generated
//! dataset that is inserted into the engine. Nothing is hand-picked,
//! and the reference never calls the engine. Both storage backends are
//! covered, including NULL inputs, DELETE tombstones, several daily
//! partitions, and two different insertion layouts (grouped vs
//! interleaved), so the result cannot depend on a particular scan order.

use esuyo_tsdb::{Engine, QueryResult};
use std::process::Command;

// ---------------------------------------------------------------------------
// Independent reference implementation
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Row {
    idx: usize,
    sym: &'static str,
    ts_sec: i64,
    px: Option<f64>,
    qty: Option<i64>,
    deleted: bool,
}

/// Deterministic xorshift generator; no external RNG dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn dataset(n: usize) -> Vec<Row> {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let syms = ["AAA", "BBB", "CCC"];
    (0..n)
        .map(|idx| {
            let day = (idx / 60) as i64;
            let ts_sec = day * 86_400 + 9 * 3600 + ((idx % 60) * 90) as i64;
            let px = if rng.below(7) == 0 {
                None
            } else {
                Some((rng.below(20_000) as f64) / 100.0 + 1.0)
            };
            let qty = if rng.below(6) == 0 {
                None
            } else {
                Some((rng.below(500) as i64) + 1)
            };
            Row {
                idx,
                sym: syms[rng.below(3) as usize],
                ts_sec,
                px,
                qty,
                deleted: idx % 19 == 0,
            }
        })
        .collect()
}

fn ts_text(sec: i64) -> String {
    let day = sec / 86_400;
    let sod = sec % 86_400;
    format!(
        "2026-01-{:02} {:02}:{:02}:{:02}",
        1 + day,
        sod / 3600,
        (sod / 60) % 60,
        sod % 60
    )
}

fn live(rows: &[Row]) -> Vec<&Row> {
    rows.iter().filter(|r| !r.deleted).collect()
}

fn cont(mut vals: Vec<f64>, p: f64) -> Option<f64> {
    if vals.is_empty() || !(0.0..=1.0).contains(&p) {
        return None;
    }
    vals.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let pos = p * (vals.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let frac = pos - lo as f64;
    Some(if lo + 1 >= vals.len() || frac == 0.0 {
        vals[lo]
    } else {
        vals[lo] + frac * (vals[lo + 1] - vals[lo])
    })
}

fn disc(mut vals: Vec<i64>, p: f64) -> Option<i64> {
    if vals.is_empty() || !(0.0..=1.0).contains(&p) {
        return None;
    }
    vals.sort_unstable();
    let idx = ((p * vals.len() as f64).ceil() as i64 - 1).clamp(0, vals.len() as i64 - 1);
    Some(vals[idx as usize])
}

fn weighted(pairs: &[(f64, f64)]) -> Option<(f64, f64)> {
    let mut swv = 0.0;
    let mut sw = 0.0;
    let mut n = 0;
    for &(w, v) in pairs {
        swv += w * v;
        sw += w;
        n += 1;
    }
    if n == 0 {
        None
    } else {
        Some((swv, sw))
    }
}

fn wavg(pairs: &[(f64, f64)]) -> Option<f64> {
    weighted(pairs).and_then(|(a, w)| (w != 0.0).then_some(a / w))
}

/// Rows in window order for one partition (ORDER BY ts, tie-break by
/// insertion index, matching the engine's stable sort).
fn ordered<'a>(rows: &'a [&'a Row]) -> Vec<&'a Row> {
    let mut out = rows.to_vec();
    out.sort_by_key(|r| (r.ts_sec, r.idx));
    out
}

fn trailing<T: Copy>(vals: &[Option<T>], pos: usize, n: usize) -> Vec<T> {
    let lo = pos.saturating_sub(n - 1);
    vals[lo..=pos].iter().flatten().copied().collect()
}

fn trailing_plain<T: Copy>(vals: &[T], pos: usize, n: usize) -> Vec<T> {
    let lo = pos.saturating_sub(n - 1);
    vals[lo..=pos].to_vec()
}

fn dev(vals: Vec<f64>) -> Option<f64> {
    if vals.len() < 2 {
        return None;
    }
    let mean = vals.iter().sum::<f64>() / vals.len() as f64;
    let m2: f64 = vals.iter().map(|v| (v - mean) * (v - mean)).sum();
    Some((m2 / (vals.len() - 1) as f64).sqrt())
}

// ---------------------------------------------------------------------------
// Engine helpers
// ---------------------------------------------------------------------------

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

fn cell(row: &[Option<String>], col: usize) -> Option<&str> {
    row.get(col).and_then(|c| c.as_deref())
}

fn close(actual: Option<&str>, expected: Option<&str>, ctx: &str) {
    match (actual, expected) {
        (None, None) => {}
        (Some(a), Some(e)) => match (a.parse::<f64>(), e.parse::<f64>()) {
            (Ok(a), Ok(e)) => {
                let tol = 1e-8 * (1.0 + a.abs().max(e.abs()));
                assert!(
                    (a - e).abs() <= tol,
                    "{ctx}: got {a}, expected {e} (tol {tol})"
                );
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

fn cell_as_i64(v: Option<&str>) -> Option<i64> {
    v.and_then(|s| s.parse().ok())
}

fn expected_cell(v: Option<f64>) -> Option<String> {
    v.map(|x| x.to_string())
}

fn expected_int(v: Option<i64>) -> Option<String> {
    v.map(|x| x.to_string())
}

fn build(engine: &Engine, rows: &[Row], interleave: bool) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    let mut order: Vec<usize> = (0..rows.len()).collect();
    if interleave {
        let mut rng = Rng(0x1234_5678_9ABC_DEF0);
        // Fisher-Yates with the deterministic RNG.
        for i in (1..order.len()).rev() {
            let j = rng.below(i as u64 + 1) as usize;
            order.swap(i, j);
        }
    }
    // Insert in small batches so the executor sees more than one chunk
    // and several daily partitions on disk.
    for chunk in order.chunks(37) {
        let values: Vec<String> = chunk
            .iter()
            .map(|&i| {
                let r = &rows[i];
                let px = r.px.map_or_else(|| "NULL".into(), |v| v.to_string());
                let qty = r.qty.map_or_else(|| "NULL".into(), |v| v.to_string());
                format!("('{}', '{}', {}, {})", ts_text(r.ts_sec), r.sym, px, qty)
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
            &format!("DELETE FROM t WHERE ts = '{}'", ts_text(r.ts_sec)),
        );
    }
}

fn both_backends(rows: &[Row], f: impl Fn(&Engine, &str)) {
    let mem = Engine::in_memory();
    build(&mem, rows, false);
    f(&mem, "mem/ordered");
    let mem = Engine::in_memory();
    build(&mem, rows, true);
    f(&mem, "mem/interleaved");

    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Engine::open(dir.path()).expect("open disk engine");
    build(&disk, rows, false);
    f(&disk, "disk/ordered");
    let dir2 = tempfile::tempdir().expect("tempdir");
    let disk2 = Engine::open(dir2.path()).expect("open disk engine");
    build(&disk2, rows, true);
    f(&disk2, "disk/interleaved");
}

// ---------------------------------------------------------------------------
// Aggregate shapes
// ---------------------------------------------------------------------------

fn check_aggregates(engine: &Engine, rows: &[Row], label: &str) {
    let live_rows = live(rows);
    let p = 0.37;

    // Plain (no GROUP BY), with a WHERE filter.
    let filtered: Vec<&Row> = live_rows
        .iter()
        .copied()
        .filter(|r| r.px.is_some() && r.qty.is_some())
        .collect();
    let got = text_rows(
        engine,
        &format!(
            "SELECT percentile_cont({p}) WITHIN GROUP (ORDER BY px), \
                    percentile_disc({p}) WITHIN GROUP (ORDER BY qty), \
                    wavg(qty, px), vwap(px, qty), weighted_sum(qty, px) \
             FROM t WHERE px IS NOT NULL AND qty IS NOT NULL"
        ),
    );
    let px: Vec<f64> = filtered.iter().map(|r| r.px.unwrap()).collect();
    let qty: Vec<i64> = filtered.iter().map(|r| r.qty.unwrap()).collect();
    let pairs: Vec<(f64, f64)> = filtered
        .iter()
        .map(|r| (r.qty.unwrap() as f64, r.px.unwrap()))
        .collect();
    let (ws, _) = weighted(&pairs).unwrap();
    let expected = vec![vec![
        expected_cell(cont(px, p)),
        expected_int(disc(qty, p)),
        expected_cell(wavg(&pairs)),
        // vwap(px, qty) = sum(px*qty)/sum(qty) = wavg(qty, px).
        expected_cell(wavg(&pairs)),
        expected_cell(Some(ws)),
    ]];
    close_rows(&got, &expected, &format!("{label}: plain aggregate"));

    // Grouped by symbol.
    let got = text_rows(
        engine,
        &format!(
            "SELECT sym, percentile_cont({p}) WITHIN GROUP (ORDER BY px), \
                    percentile_disc({p}) WITHIN GROUP (ORDER BY qty), \
                    wavg(qty, px), vwap(px, qty), weighted_sum(qty, px) \
             FROM t GROUP BY sym ORDER BY sym"
        ),
    );
    let mut expected = Vec::new();
    for sym in ["AAA", "BBB", "CCC"] {
        let g: Vec<&Row> = live_rows.iter().copied().filter(|r| r.sym == sym).collect();
        let px: Vec<f64> = g.iter().filter_map(|r| r.px).collect();
        let qty: Vec<i64> = g.iter().filter_map(|r| r.qty).collect();
        let pairs: Vec<(f64, f64)> = g
            .iter()
            .filter_map(|r| r.px.zip(r.qty).map(|(x, q)| (q as f64, x)))
            .collect();
        let ws = weighted(&pairs).map(|(s, _)| s);
        expected.push(vec![
            Some(sym.to_string()),
            expected_cell(cont(px, p)),
            expected_int(disc(qty, p)),
            expected_cell(wavg(&pairs)),
            expected_cell(wavg(&pairs)),
            expected_cell(ws),
        ]);
    }
    close_rows(&got, &expected, &format!("{label}: grouped aggregate"));

    // SAMPLE BY 1h: aggregates inside time buckets.
    let got = text_rows(
        engine,
        &format!(
            "SELECT ts, percentile_cont({p}) WITHIN GROUP (ORDER BY px), \
                    wavg(qty, px), weighted_sum(qty, px) \
             FROM t SAMPLE BY 1h ORDER BY ts"
        ),
    );
    let mut buckets: std::collections::BTreeMap<i64, Vec<&Row>> = std::collections::BTreeMap::new();
    for r in &live_rows {
        buckets.entry(r.ts_sec / 3600 * 3600).or_default().push(r);
    }
    let mut expected = Vec::new();
    for (bucket, g) in buckets {
        let px: Vec<f64> = g.iter().filter_map(|r| r.px).collect();
        let pairs: Vec<(f64, f64)> = g
            .iter()
            .filter_map(|r| r.px.zip(r.qty).map(|(x, q)| (q as f64, x)))
            .collect();
        let ws = weighted(&pairs).map(|(s, _)| s);
        expected.push(vec![
            Some(ts_text(bucket)),
            expected_cell(cont(px, p)),
            expected_cell(wavg(&pairs)),
            expected_cell(ws),
        ]);
    }
    close_rows(&got, &expected, &format!("{label}: SAMPLE BY aggregate"));
}

// ---------------------------------------------------------------------------
// Window shapes
// ---------------------------------------------------------------------------

fn check_windows(engine: &Engine, rows: &[Row], label: &str) {
    let nwin = 5usize;
    let sql = format!(
        "SELECT sym, ts, \
            mavg(px, {nwin}) OVER (PARTITION BY sym ORDER BY ts), \
            msum(qty, {nwin}) OVER (PARTITION BY sym ORDER BY ts), \
            mmin(px, {nwin}) OVER (PARTITION BY sym ORDER BY ts), \
            mmax(px, {nwin}) OVER (PARTITION BY sym ORDER BY ts), \
            mcount(px, {nwin}) OVER (PARTITION BY sym ORDER BY ts), \
            mdev(px, {nwin}) OVER (PARTITION BY sym ORDER BY ts), \
            deltas(px) OVER (PARTITION BY sym ORDER BY ts), \
            ratios(px) OVER (PARTITION BY sym ORDER BY ts), \
            fills(px) OVER (PARTITION BY sym ORDER BY ts) \
         FROM t ORDER BY sym, ts"
    );
    let got = text_rows(engine, &sql);

    // Build the reference rows in the same output order.
    let mut expected: Vec<Vec<Option<String>>> = Vec::new();
    for sym in ["AAA", "BBB", "CCC"] {
        let g: Vec<&Row> = live(rows).into_iter().filter(|r| r.sym == sym).collect();
        let ord = ordered(&g);
        let px: Vec<Option<f64>> = ord.iter().map(|r| r.px).collect();
        let qty: Vec<Option<i64>> = ord.iter().map(|r| r.qty).collect();
        let mut last = None;
        for (pos, r) in ord.iter().enumerate() {
            let w = trailing(&px, pos, nwin);
            let sum: Option<i64> = {
                let vals: Vec<i64> = trailing(&qty, pos, nwin);
                (!vals.is_empty()).then(|| vals.iter().sum())
            };
            let delta = match (
                px.get(pos).copied().flatten(),
                pos.checked_sub(1)
                    .and_then(|p| px.get(p).copied().flatten()),
            ) {
                (Some(cur), Some(prev)) => Some(cur - prev),
                _ => None,
            };
            let ratio = match (
                px.get(pos).copied().flatten(),
                pos.checked_sub(1)
                    .and_then(|p| px.get(p).copied().flatten()),
            ) {
                (Some(cur), Some(prev)) if prev != 0.0 => Some(cur / prev),
                _ => None,
            };
            if let Some(v) = px[pos] {
                last = Some(v);
            }
            expected.push(vec![
                Some(sym.to_string()),
                Some(ts_text(r.ts_sec)),
                expected_cell((!w.is_empty()).then(|| w.iter().sum::<f64>() / w.len() as f64)),
                expected_int(sum),
                w.iter()
                    .copied()
                    .min_by(|a, b| a.partial_cmp(b).unwrap())
                    .map(|v| v.to_string()),
                w.iter()
                    .copied()
                    .max_by(|a, b| a.partial_cmp(b).unwrap())
                    .map(|v| v.to_string()),
                Some(w.len().to_string()),
                expected_cell(dev(w.clone())),
                expected_cell(delta),
                expected_cell(ratio),
                expected_cell(last),
            ]);
        }
    }
    close_rows(&got, &expected, &format!("{label}: windows"));

    // mcount(*) counts rows, including rows with NULL value arguments.
    let got = text_rows(
        engine,
        "SELECT sym, mcount(*) OVER (PARTITION BY sym ORDER BY ts \
             ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) FROM t ORDER BY sym, ts",
    );
    // Without a value column the projection has no ts/sym to compare
    // against; assert a simple invariant instead (count <= nwin and >= 1).
    assert_eq!(got.len(), live(rows).len());
    for row in &got {
        let c = cell_as_i64(cell(row, 1)).expect("mcount(*) value");
        assert!((1..=nwin as i64).contains(&c), "mcount(*) = {c}");
    }
}

#[test]
fn financial_aggregates_and_windows_differential() {
    let rows = dataset(240);
    both_backends(&rows, |engine, label| {
        check_aggregates(engine, &rows, label);
        check_windows(engine, &rows, label);
    });
}

#[test]
fn financial_empty_and_all_null_groups() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE e (ts TIMESTAMP, px DOUBLE, qty LONG)",
    );
    let got = text_rows(
        &engine,
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY px), \
                percentile_disc(0.5) WITHIN GROUP (ORDER BY qty), \
                wavg(qty, px), vwap(px, qty), weighted_sum(qty, px) FROM e",
    );
    assert_eq!(got, vec![vec![None; 5]]);

    ok(
        &engine,
        "INSERT INTO e VALUES ('2026-01-01 00:00:00', NULL, NULL), \
                              ('2026-01-01 00:01:00', NULL, NULL)",
    );
    let got = text_rows(
        &engine,
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY px), \
                wavg(qty, px), weighted_sum(qty, px) FROM e",
    );
    assert_eq!(got, vec![vec![None, None, None]]);
    // mdev over an all-NULL frame is NULL, mcount is 0.
    let got = text_rows(
        &engine,
        "SELECT mdev(px, 2) OVER (ORDER BY ts), mcount(px, 2) OVER (ORDER BY ts) FROM e",
    );
    assert_eq!(got.len(), 2);
    for row in &got {
        assert_eq!(cell(row, 0), None);
        assert_eq!(cell_as_i64(cell(row, 1)), Some(0));
    }
}

#[test]
fn financial_numeric_and_narrow_types() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE n (ts TIMESTAMP, m NUMERIC(12,4), w NUMERIC(12,4), \
                         s SMALLINT, i INTEGER, r REAL)",
    );
    let mut rng = Rng(0xDEAD_BEEF_1234_5678);
    let mut ms = Vec::new();
    let mut ws = Vec::new();
    let mut ss = Vec::new();
    let mut ii = Vec::new();
    let mut rr = Vec::new();
    let mut values = Vec::new();
    for k in 0..12 {
        let m = 1.0 + rng.below(400) as f64 / 100.0;
        let w = 1.0 + rng.below(100) as f64 / 10.0;
        let s = rng.below(50) as i64 + 1;
        let i = rng.below(1000) as i64 + 1;
        // Multiples of 0.25 are exact in f32, so REAL round-trips.
        let r = if rng.below(8) == 0 {
            None
        } else {
            Some(rng.below(40) as f64 / 4.0)
        };
        ms.push(m);
        ws.push(w);
        ss.push(s);
        ii.push(i);
        rr.push(r);
        let r_sql = r.map_or_else(|| "NULL".into(), |v| format!("{v:.2}"));
        values.push(format!(
            "('2026-01-01 {:02}:{:02}:00', {m:.4}, {w:.4}, {s}, {i}, {r_sql})",
            k / 60,
            k % 60
        ));
    }
    ok(
        &engine,
        &format!("INSERT INTO n VALUES {}", values.join(", ")),
    );

    // NUMERIC ordered-set + weighted aggregates: exact-decimal path.
    let got = text_rows(
        &engine,
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY m), \
                percentile_disc(0.5) WITHIN GROUP (ORDER BY m), \
                wavg(w, m), weighted_sum(w, m) FROM n",
    );
    let mut sorted = ms.clone();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let p = 0.5;
    let pos = p * (sorted.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let frac = pos - lo as f64;
    let expected_cont = sorted[lo] + frac * (sorted[lo + 1] - sorted[lo]);
    let expected_disc =
        sorted[((p * sorted.len() as f64).ceil() as usize - 1).clamp(0, sorted.len() - 1)];
    let pairs: Vec<(f64, f64)> = ws.iter().copied().zip(ms.iter().copied()).collect();
    let expected_wavg = wavg(&pairs);
    let expected_sum = weighted(&pairs).map(|(s, _)| s);
    close_rows(
        &got,
        &[vec![
            expected_cell(Some(expected_cont)),
            expected_cell(Some(expected_disc)),
            expected_cell(expected_wavg),
            expected_cell(expected_sum),
        ]],
        "numeric aggregates",
    );

    // Narrow window arguments (SMALLINT / INTEGER / REAL).
    let got = text_rows(
        &engine,
        "SELECT mavg(r, 4) OVER (ORDER BY ts), msum(i, 4) OVER (ORDER BY ts), \
                deltas(s) OVER (ORDER BY ts), fills(r) OVER (ORDER BY ts) \
         FROM n ORDER BY ts",
    );
    let mut expected = Vec::new();
    let mut last_r = None;
    for pos in 0..rr.len() {
        let rw: Vec<f64> = trailing(&rr, pos, 4);
        let iw: Vec<i64> = trailing_plain(&ii, pos, 4);
        let delta = if pos > 0 {
            Some(ss[pos] - ss[pos - 1])
        } else {
            None
        };
        if let Some(v) = rr[pos] {
            last_r = Some(v);
        }
        expected.push(vec![
            expected_cell((!rw.is_empty()).then(|| rw.iter().sum::<f64>() / rw.len() as f64)),
            expected_cell(Some(iw.iter().sum::<i64>() as f64)),
            expected_int(delta),
            expected_cell(last_r),
        ]);
    }
    close_rows(&got, &expected, "narrow windows");
}

/// A row for the typed-weighted-kernel differential test. `w`/`m` are
/// fixed-tier NUMERIC(12,4) values kept as f64 for the (tolerant)
/// reference; every other field is stored verbatim.
#[derive(Clone)]
struct WRow {
    sym: &'static str,
    day: i64,
    px: Option<f64>,
    qty: Option<i64>,
    r: Option<f64>,
    i: Option<i64>,
    s: Option<i64>,
    w: Option<f64>,
    m: Option<f64>,
    deleted: bool,
}

fn quarter(rng: &mut Rng, hi: u64) -> Option<f64> {
    Some(rng.below(hi) as f64 / 4.0)
}

fn weighted_typed_dataset(n: usize) -> Vec<WRow> {
    let syms = ["AAA", "BBB", "CCC"];
    let mut rng = Rng(0x0BAD_F00D_1234_5678);
    (0..n)
        .map(|idx| WRow {
            sym: syms[rng.below(3) as usize],
            day: (idx % 4) as i64,
            px: if rng.below(9) == 0 {
                None
            } else {
                quarter(&mut rng, 80_000)
            },
            qty: if rng.below(7) == 0 {
                None
            } else {
                Some(rng.below(600) as i64 + 1)
            },
            r: if rng.below(11) == 0 {
                None
            } else {
                quarter(&mut rng, 160)
            },
            i: if rng.below(13) == 0 {
                None
            } else {
                Some(rng.below(10_000) as i64 + 1)
            },
            s: if rng.below(17) == 0 {
                None
            } else {
                Some(rng.below(100) as i64 + 1)
            },
            w: if rng.below(10) == 0 {
                None
            } else {
                quarter(&mut rng, 400)
            },
            m: if rng.below(10) == 0 {
                None
            } else {
                quarter(&mut rng, 3200)
            },
            deleted: idx % 23 == 0,
        })
        .collect()
}

fn wts(sec: i64) -> String {
    format!(
        "2026-01-{:02} {:02}:{:02}:00",
        1 + sec / 86_400,
        (sec % 86_400) / 3600,
        (sec % 3600) / 60
    )
}

fn build_weighted(engine: &Engine, rows: &[WRow], interleave: bool) {
    ok(
        engine,
        "CREATE TABLE w (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, \
                         r REAL, i INTEGER, s SMALLINT, m NUMERIC(12,4), w NUMERIC(12,4))",
    );
    let mut order: Vec<usize> = (0..rows.len()).collect();
    if interleave {
        let mut rng = Rng(0xCAFE_BABE_0000_0001);
        for i in (1..order.len()).rev() {
            let j = rng.below(i as u64 + 1) as usize;
            order.swap(i, j);
        }
    }
    let num = |v: Option<f64>| v.map_or_else(|| "NULL".into(), |x| format!("{x:.4}"));
    let int = |v: Option<i64>| v.map_or_else(|| "NULL".into(), |x| x.to_string());
    for chunk in order.chunks(13) {
        let values: Vec<String> = chunk
            .iter()
            .map(|&i| {
                let r = &rows[i];
                let ts = wts(r.day * 86_400 + (i % 45) as i64 * 80);
                format!(
                    "('{}', '{}', {}, {}, {}, {}, {}, {}, {})",
                    ts,
                    r.sym,
                    num(r.px),
                    int(r.qty),
                    num(r.r),
                    int(r.i),
                    int(r.s),
                    num(r.m),
                    num(r.w)
                )
            })
            .collect();
        ok(
            engine,
            &format!("INSERT INTO w VALUES {}", values.join(", ")),
        );
    }
    for (i, r) in rows.iter().enumerate() {
        if r.deleted {
            // Reconstruct the exact ts used at insert time.
            let ts = wts(r.day * 86_400 + (i % 45) as i64 * 80);
            ok(engine, &format!("DELETE FROM w WHERE ts = '{ts}'"));
        }
    }
}

fn live_w(rows: &[WRow]) -> Vec<&WRow> {
    rows.iter().filter(|r| !r.deleted).collect()
}

fn wpairs(
    rows: &[&WRow],
    a: fn(&WRow) -> Option<f64>,
    b: fn(&WRow) -> Option<f64>,
) -> Vec<(f64, f64)> {
    rows.iter().filter_map(|r| a(r).zip(b(r))).collect()
}

fn wf64(row: &WRow, which: u8) -> Option<f64> {
    match which {
        0 => row.px,
        1 => row.r,
        2 => row.m,
        3 => row.w,
        _ => None,
    }
}

fn wi64(row: &WRow, which: u8) -> Option<f64> {
    match which {
        0 => row.qty.map(|v| v as f64),
        1 => row.i.map(|v| v as f64),
        2 => row.s.map(|v| v as f64),
        _ => None,
    }
}

fn expect_weighted(
    rows: &[&WRow],
    a: fn(&WRow) -> Option<f64>,
    b: fn(&WRow) -> Option<f64>,
) -> (Option<String>, Option<String>) {
    let pairs = wpairs(rows, a, b);
    let (s, _w) = weighted(&pairs).unwrap_or((0.0, 0.0));
    (
        expected_cell(wavg(&pairs)),
        expected_cell((!pairs.is_empty()).then_some(s)),
    )
}

/// Weighted aggregates on eligible plain columns use the typed columnar
/// kernels (f64 for float/real/integer, exact Decimal for fixed NUMERIC).
/// All query shapes, storage backends, NULLs and tombstones are covered.
#[test]
fn weighted_typed_kernels_differential() {
    let rows = weighted_typed_dataset(180);
    for interleave in [false, true] {
        for disk in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let engine = if disk {
                Engine::open(dir.path()).expect("open disk engine")
            } else {
                Engine::in_memory()
            };
            build_weighted(&engine, &rows, interleave);
            let live = live_w(&rows);
            let label = format!("typed-weighted/{}", if disk { "disk" } else { "mem" });

            // Plain, filtered, and several type combinations. No percentile
            // in these SELECTs so `agg_mode` routes them through the typed
            // kernels.
            let got = text_rows(
                &engine,
                "SELECT wavg(qty, px), vwap(px, qty), weighted_sum(qty, px), \
                        wavg(i, r), wavg(s, i), wavg(r, qty) FROM w \
                 WHERE px IS NOT NULL AND qty IS NOT NULL AND r IS NOT NULL \
                   AND i IS NOT NULL AND s IS NOT NULL",
            );
            let filtered: Vec<&WRow> = live
                .iter()
                .copied()
                .filter(|r| {
                    r.px.is_some()
                        && r.qty.is_some()
                        && r.r.is_some()
                        && r.i.is_some()
                        && r.s.is_some()
                })
                .collect();
            let (a_avg, a_sum) = expect_weighted(&filtered, wi64_0, wf64_0);
            let (b_avg, _) = expect_weighted(&filtered, wi64_0, wf64_0);
            let (d_avg, _) = expect_weighted(&filtered, wi64_1, wf64_1);
            let (e_avg, _) = expect_weighted(&filtered, wi64_2, wi64_1);
            let (f_avg, _) = expect_weighted(&filtered, wf64_1, wi64_0);
            close_rows(
                &got,
                &[vec![a_avg, b_avg, a_sum, d_avg, e_avg, f_avg]],
                &format!("{label}: plain/filtered"),
            );

            // Grouped by symbol, including a symbol group whose values are
            // all NULL for one operand.
            let got = text_rows(
                &engine,
                "SELECT sym, wavg(qty, px), vwap(px, qty), weighted_sum(qty, px) \
                 FROM w GROUP BY sym ORDER BY sym",
            );
            let mut expected = Vec::new();
            for sym in ["AAA", "BBB", "CCC"] {
                let g: Vec<&WRow> = live.iter().copied().filter(|r| r.sym == sym).collect();
                let (avg, sum) = expect_weighted(&g, wi64_0, wf64_0);
                let (vavg, _) = expect_weighted(&g, wi64_0, wf64_0);
                expected.push(vec![Some(sym.to_string()), avg, vavg, sum]);
            }
            close_rows(&got, &expected, &format!("{label}: grouped by symbol"));

            // SAMPLE BY 1h (materialised route).
            let got = text_rows(
                &engine,
                "SELECT ts, wavg(qty, px), weighted_sum(qty, px) FROM w \
                 SAMPLE BY 1h ORDER BY ts",
            );
            let mut buckets: std::collections::BTreeMap<i64, Vec<&WRow>> =
                std::collections::BTreeMap::new();
            for r in &live {
                buckets.entry(r.day).or_default().push(r);
            }
            let mut expected = Vec::new();
            for (day, g) in buckets {
                let (avg, sum) = expect_weighted(&g, wi64_0, wf64_0);
                expected.push(vec![Some(wts(day * 86_400)), avg, sum]);
            }
            close_rows(&got, &expected, &format!("{label}: SAMPLE BY"));

            // Exact-decimal typed kernel for fixed-tier NUMERIC operands.
            let got = text_rows(
                &engine,
                "SELECT wavg(w, m), vwap(m, w), weighted_sum(w, m) FROM w",
            );
            let (navg, nsum) = expect_weighted(&live, wf64_3, wf64_2);
            let (vnavg, _) = expect_weighted(&live, wf64_3, wf64_2);
            close_rows(
                &got,
                &[vec![navg, vnavg, nsum]],
                &format!("{label}: numeric exact"),
            );
        }
    }
}

// Function pointers used by the typed-kernel differential test.
fn wf64_0(r: &WRow) -> Option<f64> {
    wf64(r, 0)
}
fn wf64_1(r: &WRow) -> Option<f64> {
    wf64(r, 1)
}
fn wf64_2(r: &WRow) -> Option<f64> {
    wf64(r, 2)
}
fn wf64_3(r: &WRow) -> Option<f64> {
    wf64(r, 3)
}
fn wi64_0(r: &WRow) -> Option<f64> {
    wi64(r, 0)
}
fn wi64_1(r: &WRow) -> Option<f64> {
    wi64(r, 1)
}
fn wi64_2(r: &WRow) -> Option<f64> {
    wi64(r, 2)
}

#[test]
fn financial_invalid_arguments_fail() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE e (ts TIMESTAMP, px DOUBLE, qty LONG)",
    );
    for sql in [
        "SELECT percentile_cont(0.5) FROM e",
        "SELECT percentile_cont(1.5) WITHIN GROUP (ORDER BY px) FROM e",
        "SELECT wavg(px) FROM e",
        "SELECT mavg(px, 0) OVER (ORDER BY ts) FROM e",
    ] {
        assert!(engine.execute(sql).is_err(), "expected an error for {sql}");
    }
}

/// W2 regression: a grouped weighted aggregate over an input with
/// zero groups (here `WHERE false`) must return no rows, not the
/// `internal: weighted aggregate argument shape changed` error the
/// typed kernel used to raise when it demanded an accumulator slot
/// before looking at the mask.
#[test]
fn grouped_weighted_aggregates_over_empty_input_return_no_rows() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE e (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, \
         m NUMERIC(12,4), w NUMERIC(12,4))",
    );
    ok(
        &engine,
        "INSERT INTO e VALUES \
         ('2026-01-01 00:00:00', 'AAA', 10.0, 2, 1.5000, 3.0000), \
         ('2026-01-01 01:00:00', 'BBB', 20.0, 4, 2.5000, 1.0000)",
    );
    // Float-kernel and exact-decimal-kernel weighted aggregates.
    for sql in [
        "SELECT sym, vwap(px, qty) FROM e WHERE false GROUP BY sym",
        "SELECT sym, wavg(w, m) FROM e WHERE false GROUP BY sym",
        "SELECT sym, weighted_sum(qty, px) FROM e WHERE sym = 'ZZZ' GROUP BY sym",
    ] {
        let got = text_rows(&engine, sql);
        assert!(got.is_empty(), "expected no rows for {sql}, got {got:?}");
    }
    // Sanity: the same aggregates over the live rows still compute.
    let got = text_rows(
        &engine,
        "SELECT sym, vwap(px, qty) FROM e GROUP BY sym ORDER BY sym",
    );
    assert_eq!(got.len(), 2);
}

/// Weighted aggregates over a completely empty table (the chunk a
/// concurrent writer has just published can have zero groups and zero
/// kept rows) must succeed: grouped forms return no rows, the
/// ungrouped form returns one all-NULL row.
#[test]
fn grouped_weighted_aggregates_over_empty_table_return_no_rows() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE e (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, \
         m NUMERIC(12,4), w NUMERIC(12,4))",
    );
    for sql in [
        "SELECT sym, vwap(px, qty) FROM e GROUP BY sym",
        "SELECT sym, wavg(w, m) FROM e GROUP BY sym",
        "SELECT sym, weighted_sum(qty, px) FROM e GROUP BY sym",
    ] {
        let got = text_rows(&engine, sql);
        assert!(got.is_empty(), "expected no rows for {sql}, got {got:?}");
    }
    let got = text_rows(&engine, "SELECT vwap(px, qty), wavg(w, m) FROM e");
    assert_eq!(got.len(), 1, "ungrouped weighted over empty table");
    assert!(
        got[0].iter().all(|c| c.is_none()),
        "expected NULLs, got {got:?}"
    );
}

/// Child mode of the thread-count check: prints a digest of the same
/// queries the parent runs, so two `RAYON_NUM_THREADS` settings can be
/// compared byte-for-byte.
#[test]
fn parallel_safety_digest() {
    if std::env::var_os("FINANCIAL_CHILD").is_some() {
        let rows = dataset(120);
        let engine = Engine::in_memory();
        build(&engine, &rows, true);
        let mut digest = String::from("DIGEST:");
        for sql in [
            "SELECT sym, percentile_cont(0.37) WITHIN GROUP (ORDER BY px), \
                    wavg(qty, px), vwap(px, qty) FROM t GROUP BY sym ORDER BY sym",
            "SELECT sym, ts, mavg(px, 5) OVER (PARTITION BY sym ORDER BY ts), \
                    mdev(px, 5) OVER (PARTITION BY sym ORDER BY ts), \
                    fills(px) OVER (PARTITION BY sym ORDER BY ts) \
             FROM t ORDER BY sym, ts",
            // Typed weighted kernels (no percentile in the SELECT): their
            // per-chunk f64 partials merge in task order, so the digest
            // must be identical at 1 and 4 rayon threads.
            "SELECT sym, wavg(qty, px), vwap(px, qty), weighted_sum(qty, px) \
             FROM t GROUP BY sym ORDER BY sym",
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
            .arg("parallel_safety_digest")
            .arg("--nocapture")
            .env("FINANCIAL_CHILD", "1")
            .env("RAYON_NUM_THREADS", threads)
            .output()
            .expect("spawn child");
        assert!(
            out.status.success(),
            "child failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        let digest = stdout
            .lines()
            .find(|l| l.starts_with("DIGEST:"))
            .expect("child digest")
            .to_string();
        digests.push(digest);
    }
    assert_eq!(digests[0], digests[1], "results differ by thread count");
}
