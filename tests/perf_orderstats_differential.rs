//! Differential tests for the order-statistics speedups:
//! * direct `SELECT DISTINCT <symbol column>` presence-bitmap scan,
//! * typed direct `median` / `percentile_cont` / `percentile_disc`
//!   over plain columns (ungrouped and grouped by one symbol column),
//! * `LATEST ON` candidate seeks over tombstoned partitions and
//!   unsealed parted tails, declining cleanly when an UPDATE overlay
//!   patches the key/timestamp columns.
//!
//! Every expectation is an independent brute-force computation from
//! the generated rows. Cases run on plain/clustered-sealed layouts,
//! in-memory and on disk, across two day partitions, with NULL
//! symbols/values, all-NULL groups, empty tables, deletes and
//! updates applied in lockstep to the brute-force row list.

use std::collections::BTreeMap;

use esuyo_tsdb::{Engine, QueryResult, ResultColumn, ResultSet};

fn ok(engine: &Engine, sql: &str) -> ResultSet {
    match engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}\nerror: {e}"))
    {
        QueryResult::Rows(rs) => rs,
        QueryResult::Command { .. } => ResultSet {
            column_names: Vec::new(),
            columns: Vec::new(),
            column_types: Vec::new(),
            column_oids: Vec::new(),
        },
    }
}

fn f64_col(rs: &ResultSet, idx: usize) -> Vec<Option<f64>> {
    match &rs.columns[idx] {
        ResultColumn::Float(v) => v.clone(),
        ResultColumn::Long(v) => v.iter().map(|o| o.map(|x| x as f64)).collect(),
        ResultColumn::Int(v) => v.iter().map(|o| o.map(f64::from)).collect(),
        ResultColumn::Short(v) => v.iter().map(|o| o.map(f64::from)).collect(),
        ResultColumn::Real(v) => v.iter().map(|o| o.map(f64::from)).collect(),
        other => panic!("column {idx} is not numeric-float: {other:?}"),
    }
}

fn long_col(rs: &ResultSet, idx: usize) -> Vec<Option<i64>> {
    match &rs.columns[idx] {
        ResultColumn::Long(v) => v.clone(),
        ResultColumn::Int(v) => v.iter().map(|o| o.map(i64::from)).collect(),
        ResultColumn::Short(v) => v.iter().map(|o| o.map(i64::from)).collect(),
        other => panic!("column {idx} is not Long: {other:?}"),
    }
}

fn ts_col(rs: &ResultSet, idx: usize) -> Vec<Option<i64>> {
    match &rs.columns[idx] {
        ResultColumn::Timestamp(v) => v.clone(),
        ResultColumn::Date(v) => v.clone(),
        other => panic!("column {idx} is not Timestamp: {other:?}"),
    }
}

fn text_col(rs: &ResultSet, idx: usize) -> Vec<Option<String>> {
    match &rs.columns[idx] {
        ResultColumn::Text(v) => v.clone(),
        ResultColumn::Symbol { .. } => (0..rs.columns[idx].len())
            .map(|i| rs.columns[idx].text_at(i).map(str::to_string))
            .collect(),
        other => panic!("column {idx} is not Text: {other:?}"),
    }
}

const SYMBOLS: [&str; 5] = ["AAA", "BBB", "CCC", "DDD", "EEE"];

#[derive(Clone, Copy, Debug)]
struct Row {
    day: u32,
    secs: i64,
    sym: Option<usize>,
    px_half: Option<i64>,
    qty: Option<i64>,
}

impl Row {
    fn px(&self) -> Option<f64> {
        self.px_half.map(|h| h as f64 / 2.0)
    }
    fn sym_text(&self) -> Option<String> {
        self.sym.map(|s| SYMBOLS[s].to_string())
    }
    fn sql(&self) -> String {
        let sym = match self.sym {
            Some(s) => format!("'{}'", SYMBOLS[s]),
            None => "NULL".to_string(),
        };
        let px = match self.px_half {
            Some(h) => format!("{:.1}", h as f64 / 2.0),
            None => "NULL".to_string(),
        };
        let qty = match self.qty {
            Some(q) => q.to_string(),
            None => "NULL".to_string(),
        };
        format!(
            "('2026-01-{:02} {:02}:{:02}:{:02}', {sym}, {px}, {qty})",
            self.day,
            self.secs / 3600,
            (self.secs % 3600) / 60,
            self.secs % 60
        )
    }
}

/// Days from civil date (Howard Hinnant's algorithm), for expected
/// timestamp-nanosecond values.
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = ((m + 9) % 12) as i64;
    let doy = (153 * mp + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

impl Row {
    fn ts_ns(&self) -> i64 {
        (days_from_civil(2026, 1, self.day) * 86_400 + self.secs) * 1_000_000_000
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Layout {
    MemPlain,
    MemClustered,
    DiskPlain,
    DiskClustered,
}

impl Layout {
    fn clustered(self) -> bool {
        matches!(self, Layout::MemClustered | Layout::DiskClustered)
    }
    fn disk(self) -> bool {
        matches!(self, Layout::DiskPlain | Layout::DiskClustered)
    }
}

const ALL_LAYOUTS: [Layout; 4] = [
    Layout::MemPlain,
    Layout::MemClustered,
    Layout::DiskPlain,
    Layout::DiskClustered,
];

struct TestEngine {
    engine: Engine,
    _dir: Option<tempfile::TempDir>,
}

fn make_engine(layout: Layout) -> TestEngine {
    if layout.disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        TestEngine {
            engine: Engine::open(dir.path()).expect("open"),
            _dir: Some(dir),
        }
    } else {
        TestEngine {
            engine: Engine::in_memory(),
            _dir: None,
        }
    }
}

fn setup(layout: Layout, rows: &[Row]) -> TestEngine {
    let te = make_engine(layout);
    let clustered = if layout.clustered() {
        " CLUSTER BY (sym)"
    } else {
        ""
    };
    ok(
        &te.engine,
        &format!("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG){clustered}"),
    );
    insert_rows(&te.engine, rows);
    if layout.clustered() && !rows.is_empty() {
        ok(&te.engine, "SEAL TABLE trades");
    }
    te
}

fn insert_rows(engine: &Engine, rows: &[Row]) {
    if rows.is_empty() {
        return;
    }
    ok(
        engine,
        &format!(
            "INSERT INTO trades VALUES {}",
            rows.iter().map(|r| r.sql()).collect::<Vec<_>>().join(", ")
        ),
    );
}

/// Deterministic dataset over two day partitions. DDD's px is
/// always NULL (the all-NULL group case); NULL syms, negative and
/// zero values and NULL qty are sprinkled throughout.
fn dataset() -> Vec<Row> {
    let mut rows = Vec::new();
    for day in [1u32, 2] {
        for i in 0..40i64 {
            let sym = match i % 5 {
                0 => Some(0),
                1 => Some(1),
                2 => Some(2),
                3 => Some(3),
                _ => None,
            };
            let mut px_half = match i % 7 {
                0 => None,
                1 => Some(-3),
                2 => Some(0),
                3 => Some(5),
                4 => Some(21),
                5 => Some(-40),
                _ => Some(9),
            };
            if sym == Some(3) {
                px_half = None;
            }
            let qty = match i % 6 {
                0 => None,
                1 => Some(0),
                2 => Some(-4),
                3 => Some(7),
                _ => Some(13),
            };
            let secs = (i * 37) % 3600;
            rows.push(Row {
                day,
                secs,
                sym,
                px_half,
                qty,
            });
        }
    }
    rows
}

// ----- brute-force order statistics -----

fn sorted_f64(vals: &[f64]) -> Vec<f64> {
    let mut v = vals.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    v
}

fn brute_median_f64(vals: &[f64]) -> Option<f64> {
    if vals.is_empty() {
        return None;
    }
    let s = sorted_f64(vals);
    let n = s.len();
    if n % 2 == 1 {
        Some(s[n / 2])
    } else {
        Some(s[n / 2 - 1] / 2.0 + s[n / 2] / 2.0)
    }
}

fn brute_cont_f64(vals: &[f64], p: f64) -> Option<f64> {
    if vals.is_empty() {
        return None;
    }
    let s = sorted_f64(vals);
    let n = s.len();
    if n == 1 {
        return Some(s[0]);
    }
    let pos = p * (n - 1) as f64;
    let lo = pos.floor() as usize;
    let frac = pos - lo as f64;
    if lo + 1 >= n || frac == 0.0 {
        Some(s[lo])
    } else {
        Some(s[lo] + frac * (s[lo + 1] - s[lo]))
    }
}

fn brute_disc_idx(n: usize, p: f64) -> usize {
    ((p * n as f64).ceil() as i64 - 1).clamp(0, n as i64 - 1) as usize
}

fn brute_median_ts(rows: &[Row]) -> Option<i64> {
    if rows.is_empty() {
        return None;
    }
    let mut ns: Vec<i64> = rows.iter().map(|r| r.ts_ns()).collect();
    ns.sort_unstable();
    let n = ns.len();
    if n % 2 == 1 {
        Some(ns[n / 2])
    } else {
        let (a, b) = (i128::from(ns[n / 2 - 1]), i128::from(ns[n / 2]));
        Some((a + (b - a) / 2) as i64)
    }
}

fn px_of(rows: &[Row]) -> Vec<f64> {
    rows.iter().filter_map(|r| r.px()).collect()
}

fn qty_f64_of(rows: &[Row]) -> Vec<f64> {
    rows.iter()
        .filter_map(|r| r.qty)
        .map(|q| q as f64)
        .collect()
}

fn qty_i64_of(rows: &[Row]) -> Vec<i64> {
    rows.iter().filter_map(|r| r.qty).collect()
}

/// Expected `DISTINCT sym` set (as sorted texts, None last).
fn expected_distinct_sorted(rows: &[Row]) -> Vec<Option<String>> {
    let mut set: Vec<Option<String>> = Vec::new();
    for r in rows {
        let s = r.sym_text();
        if !set.contains(&s) {
            set.push(s);
        }
    }
    set.sort_by(|a, b| match (a, b) {
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (Some(_), None) => std::cmp::Ordering::Less,
        (Some(x), Some(y)) => x.cmp(y),
    });
    set
}

fn assert_one_f64(engine: &Engine, sql: &str, expected: Option<f64>, ctx: &str) {
    let rs = ok(engine, sql);
    assert_eq!(rs.columns[0].len(), 1, "one row {ctx}");
    assert_eq!(f64_col(&rs, 0)[0], expected, "{ctx}");
}

#[test]
fn distinct_symbol_all_layouts() {
    let base = dataset();
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &base);
        let ctx = format!("{layout:?}");

        // Unordered: set equality (first-seen order is storage
        // dependent on clustered layouts).
        let rs = ok(&te.engine, "SELECT DISTINCT sym FROM trades");
        let mut got = text_col(&rs, 0);
        got.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        let mut exp = expected_distinct_sorted(&base);
        exp.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        assert_eq!(got, exp, "distinct set {ctx}");

        // ORDER BY sym ASC: NULLS LAST; DESC: NULLS FIRST.
        let rs = ok(&te.engine, "SELECT DISTINCT sym FROM trades ORDER BY sym");
        assert_eq!(
            text_col(&rs, 0),
            expected_distinct_sorted(&base),
            "asc {ctx}"
        );
        let mut desc_exp = expected_distinct_sorted(&base);
        desc_exp.reverse();
        let rs = ok(
            &te.engine,
            "SELECT DISTINCT sym FROM trades ORDER BY sym DESC",
        );
        assert_eq!(text_col(&rs, 0), desc_exp, "desc {ctx}");

        // LIMIT/OFFSET over the ordered distinct set.
        let full = expected_distinct_sorted(&base);
        let rs = ok(
            &te.engine,
            "SELECT DISTINCT sym FROM trades ORDER BY sym LIMIT 2 OFFSET 1",
        );
        assert_eq!(text_col(&rs, 0), full[1..3].to_vec(), "limit/offset {ctx}");

        // WHERE-filtered distinct.
        let filtered: Vec<Row> = base
            .iter()
            .copied()
            .filter(|r| r.px().is_some_and(|p| p > 0.0))
            .collect();
        let rs = ok(&te.engine, "SELECT DISTINCT sym FROM trades WHERE px > 0.0");
        let mut got = text_col(&rs, 0);
        got.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        let mut exp = expected_distinct_sorted(&filtered);
        exp.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        assert_eq!(got, exp, "where distinct {ctx}");

        // Single-symbol filter (index-selection path).
        let rs = ok(
            &te.engine,
            "SELECT DISTINCT sym FROM trades WHERE sym = 'BBB'",
        );
        assert_eq!(
            text_col(&rs, 0),
            vec![Some("BBB".to_string())],
            "sym filter {ctx}"
        );
    }
}

#[test]
fn distinct_empty_and_null_only() {
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &[]);
        let rs = ok(&te.engine, "SELECT DISTINCT sym FROM trades");
        assert_eq!(rs.columns[0].len(), 0, "empty {layout:?}");
    }
    let nulls: Vec<Row> = (0..5)
        .map(|i| Row {
            day: 1,
            secs: i * 10,
            sym: None,
            px_half: Some(2),
            qty: Some(1),
        })
        .collect();
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &nulls);
        let rs = ok(&te.engine, "SELECT DISTINCT sym FROM trades");
        assert_eq!(text_col(&rs, 0), vec![None], "null only {layout:?}");
    }
}

#[test]
fn order_stats_ungrouped_all_layouts() {
    let base = dataset();
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &base);
        let e = &te.engine;
        let ctx = format!("{layout:?}");

        assert_one_f64(
            e,
            "SELECT median(px) FROM trades",
            brute_median_f64(&px_of(&base)),
            &ctx,
        );
        assert_one_f64(
            e,
            "SELECT median(qty) FROM trades",
            brute_median_f64(&qty_f64_of(&base)),
            &ctx,
        );
        // median(Long) even-count averaging rounds through f64 the
        // same way in brute force (values are small integers).

        let rs = ok(e, "SELECT median(ts) FROM trades");
        assert_eq!(
            ts_col(&rs, 0)[0],
            brute_median_ts(&base),
            "median(ts) {ctx}"
        );

        for p in [0.0, 0.25, 0.5, 0.99, 1.0] {
            assert_one_f64(
                e,
                &format!("SELECT percentile_cont({p}) WITHIN GROUP (ORDER BY px) FROM trades"),
                brute_cont_f64(&px_of(&base), p),
                &format!("cont px p={p} {ctx}"),
            );
            assert_one_f64(
                e,
                &format!("SELECT percentile_cont({p}) WITHIN GROUP (ORDER BY qty) FROM trades"),
                brute_cont_f64(&qty_f64_of(&base), p),
                &format!("cont qty p={p} {ctx}"),
            );
        }
        for p in [0.0, 0.5, 0.99, 1.0] {
            let exp_idx = brute_disc_idx(px_of(&base).len(), p);
            let exp = sorted_f64(&px_of(&base))[exp_idx];
            assert_one_f64(
                e,
                &format!("SELECT percentile_disc({p}) WITHIN GROUP (ORDER BY px) FROM trades"),
                Some(exp),
                &format!("disc px p={p} {ctx}"),
            );
            let qsorted = {
                let mut q = qty_i64_of(&base);
                q.sort_unstable();
                q
            };
            let exp_idx = brute_disc_idx(qsorted.len(), p);
            let rs = ok(
                e,
                &format!("SELECT percentile_disc({p}) WITHIN GROUP (ORDER BY qty) FROM trades"),
            );
            assert_eq!(
                long_col(&rs, 0)[0],
                Some(qsorted[exp_idx]),
                "disc qty p={p} {ctx}"
            );
        }

        // Filtered variants.
        let filt: Vec<Row> = base
            .iter()
            .copied()
            .filter(|r| r.qty.is_some_and(|q| q >= 0))
            .collect();
        assert_one_f64(
            e,
            "SELECT median(px) FROM trades WHERE qty >= 0",
            brute_median_f64(&px_of(&filt)),
            &format!("filtered median {ctx}"),
        );

        // Empty selection: one NULL row ungrouped.
        assert_one_f64(
            e,
            "SELECT median(px) FROM trades WHERE px > 1000000.0",
            None,
            &format!("empty median {ctx}"),
        );
        assert_one_f64(
            e,
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY px) FROM trades WHERE px > 1000000.0",
            None,
            &format!("empty cont {ctx}"),
        );
    }
}

#[test]
fn order_stats_grouped_by_sym_all_layouts() {
    let base = dataset();
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &base);
        let e = &te.engine;
        let ctx = format!("{layout:?}");

        // Expected per-symbol medians (incl. the all-NULL-px DDD
        // group and the NULL-sym group).
        let mut by_sym: BTreeMap<Option<String>, Vec<f64>> = BTreeMap::new();
        for r in &base {
            by_sym.entry(r.sym_text()).or_default();
            if let Some(p) = r.px() {
                by_sym.get_mut(&r.sym_text()).expect("group").push(p);
            }
        }
        let mut exp_syms: Vec<Option<String>> = by_sym.keys().cloned().collect();
        exp_syms.sort_by(|a, b| match (a, b) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (Some(_), None) => std::cmp::Ordering::Less,
            (Some(x), Some(y)) => x.cmp(y),
        });

        let rs = ok(
            e,
            "SELECT sym, median(px) FROM trades GROUP BY sym ORDER BY sym",
        );
        assert_eq!(text_col(&rs, 0), exp_syms, "group keys {ctx}");
        let meds = f64_col(&rs, 1);
        for (i, s) in exp_syms.iter().enumerate() {
            let exp = brute_median_f64(&by_sym[s]);
            assert_eq!(meds[i], exp, "grouped median {s:?} {ctx}");
        }

        let rs = ok(
            e,
            "SELECT sym, percentile_cont(0.9) WITHIN GROUP (ORDER BY px) FROM trades \
             GROUP BY sym ORDER BY sym",
        );
        assert_eq!(text_col(&rs, 0), exp_syms, "cont group keys {ctx}");
        let vals = f64_col(&rs, 1);
        for (i, s) in exp_syms.iter().enumerate() {
            assert_eq!(
                vals[i],
                brute_cont_f64(&by_sym[s], 0.9),
                "grouped cont {s:?} {ctx}"
            );
        }

        // HAVING over the direct-path aggregate.
        let kept: Vec<&Option<String>> = exp_syms
            .iter()
            .filter(|s| brute_median_f64(&by_sym[*s]).is_some_and(|m| m > 0.0))
            .collect();
        let rs = ok(
            e,
            "SELECT sym, median(px) FROM trades GROUP BY sym HAVING median(px) > 0.0 ORDER BY sym",
        );
        let got: Vec<Option<String>> = text_col(&rs, 0);
        assert_eq!(got.len(), kept.len(), "having count {ctx}");
        for (g, k) in got.iter().zip(kept.iter()) {
            assert_eq!(g, *k, "having keys {ctx}");
        }
    }
}

#[test]
fn order_stats_after_delete_and_update() {
    let base = dataset();
    for layout in [Layout::DiskPlain, Layout::DiskClustered, Layout::MemPlain] {
        let te = setup(layout, &base);
        let e = &te.engine;
        let ctx = format!("{layout:?}");

        // DELETE negative px (NULL px rows survive).
        ok(e, "DELETE FROM trades WHERE px < 0.0");
        let rows: Vec<Row> = base
            .iter()
            .copied()
            .filter(|r| !r.px().is_some_and(|p| p < 0.0))
            .collect();
        assert_one_f64(
            e,
            "SELECT median(px) FROM trades",
            brute_median_f64(&px_of(&rows)),
            &format!("after delete {ctx}"),
        );
        let rs = ok(e, "SELECT DISTINCT sym FROM trades ORDER BY sym");
        assert_eq!(
            text_col(&rs, 0),
            expected_distinct_sorted(&rows),
            "distinct after delete {ctx}"
        );

        // UPDATE a symbol's px to a large constant (overlay on disk
        // layouts; in-place on mem).
        let updated: Vec<Row> = rows
            .iter()
            .map(|r| {
                let mut r = *r;
                if r.sym == Some(0) && r.qty.is_some_and(|q| q < 0) {
                    r.px_half = Some(2000);
                }
                r
            })
            .collect();
        ok(
            e,
            "UPDATE trades SET px = 1000.0 WHERE sym = 'AAA' AND qty < 0",
        );
        assert_one_f64(
            e,
            "SELECT median(px) FROM trades",
            brute_median_f64(&px_of(&updated)),
            &format!("after px update {ctx}"),
        );

        // UPDATE the symbol column itself: DISTINCT must follow the
        // overlay, and grouped medians must regroup.
        let regrouped: Vec<Row> = updated
            .iter()
            .map(|r| {
                let mut r = *r;
                if r.sym == Some(3) {
                    r.sym = Some(4);
                }
                r
            })
            .collect();
        ok(e, "UPDATE trades SET sym = 'EEE' WHERE sym = 'DDD'");
        let rs = ok(e, "SELECT DISTINCT sym FROM trades ORDER BY sym");
        assert_eq!(
            text_col(&rs, 0),
            expected_distinct_sorted(&regrouped),
            "distinct after sym update {ctx}"
        );
        assert_one_f64(
            e,
            "SELECT median(px) FROM trades WHERE sym = 'DDD'",
            None,
            &format!("no DDD rows {ctx}"),
        );
    }
}

#[test]
fn percentile_fraction_range_declines_to_generic() {
    let base = dataset();
    let te = setup(Layout::MemPlain, &base);
    let e = &te.engine;
    assert!(
        e.execute("SELECT percentile_cont(1.5) WITHIN GROUP (ORDER BY px) FROM trades")
            .is_err(),
        "out-of-range fraction errors"
    );
    assert!(
        e.execute("SELECT percentile_disc(-0.1) WITHIN GROUP (ORDER BY px) FROM trades")
            .is_err(),
        "negative fraction errors"
    );

    // Grouped over an empty table still finalises the empty group
    // in the generic path, so the range error fires there too.
    let empty = setup(Layout::MemPlain, &[]);
    assert!(
        empty
            .engine
            .execute(
                "SELECT sym, percentile_cont(1.5) WITHIN GROUP (ORDER BY px) FROM trades GROUP BY sym"
            )
            .is_err(),
        "empty grouped out-of-range errors"
    );
}

#[test]
fn negative_zero_float_declines() {
    // -0.0 and 0.0 compare equal; the generic stable-sort result
    // for [-0.0, 0.0, 2.0] is the +0.0 element. The direct path
    // declines -0.0 inputs so this stays exact.
    let te = make_engine(Layout::MemPlain);
    ok(
        &te.engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    insert_rows(
        &te.engine,
        &[
            Row {
                day: 1,
                secs: 0,
                sym: Some(0),
                px_half: Some(0),
                qty: Some(1),
            },
            Row {
                day: 1,
                secs: 10,
                sym: Some(0),
                px_half: Some(0),
                qty: Some(2),
            },
            Row {
                day: 1,
                secs: 20,
                sym: Some(0),
                px_half: Some(4),
                qty: Some(3),
            },
        ],
    );
    ok(&te.engine, "UPDATE trades SET px = -0.0 WHERE qty = 1");
    let rs = ok(&te.engine, "SELECT median(px) FROM trades");
    let v = f64_col(&rs, 0)[0].expect("median present");
    assert_eq!(v, 0.0, "median is zero");
    assert!(!v.is_sign_negative(), "median is +0.0, got {v:?}");
    let rs = ok(
        &te.engine,
        "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY px) FROM trades",
    );
    let v = f64_col(&rs, 0)[0].expect("disc present");
    assert!(!v.is_sign_negative(), "disc is +0.0, got {v:?}");
}

fn latest_rows() -> Vec<Row> {
    vec![
        Row {
            day: 1,
            secs: 100,
            sym: Some(0),
            px_half: Some(20),
            qty: Some(1),
        },
        Row {
            day: 1,
            secs: 200,
            sym: Some(0),
            px_half: Some(30),
            qty: Some(2),
        },
        Row {
            day: 1,
            secs: 150,
            sym: Some(1),
            px_half: Some(40),
            qty: Some(3),
        },
        Row {
            day: 2,
            secs: 50,
            sym: Some(0),
            px_half: Some(50),
            qty: Some(4),
        },
        Row {
            day: 2,
            secs: 300,
            sym: Some(1),
            px_half: Some(60),
            qty: Some(5),
        },
        Row {
            day: 2,
            secs: 300,
            sym: Some(1),
            px_half: Some(70),
            qty: Some(6),
        },
        Row {
            day: 2,
            secs: 10,
            sym: None,
            px_half: Some(80),
            qty: Some(7),
        },
    ]
}

fn latest_winners(rows: &[Row]) -> BTreeMap<Option<String>, Row> {
    // Generic semantics: scan in (day, insertion) order, replace on
    // ts >= best. Valid for plain layouts; clustered layouts are
    // asserted by ts + membership instead where ties matter.
    let mut best: BTreeMap<Option<String>, Row> = BTreeMap::new();
    for r in rows {
        let key = r.sym_text();
        match best.get(&key) {
            Some(cur) if cur.ts_ns() > r.ts_ns() => {}
            _ => {
                best.insert(key, *r);
            }
        }
    }
    best
}

fn check_latest(engine: &Engine, rows: &[Row], layout: Layout, ctx: &str) {
    let rs = ok(
        engine,
        "SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym",
    );
    let syms = text_col(&rs, 0);
    let tss = ts_col(&rs, 1);
    let pxs = f64_col(&rs, 2);
    let qtys = long_col(&rs, 3);
    let winners = latest_winners(rows);
    assert_eq!(syms.len(), winners.len(), "winner count {ctx} {layout:?}");
    for (i, s) in syms.iter().enumerate() {
        let w = winners[s];
        assert_eq!(tss[i], Some(w.ts_ns()), "winner ts {s:?} {ctx} {layout:?}");
        if layout.clustered() {
            // Within-slice order for equal ts is the seal's sort;
            // the winner must be one of the tied max-ts rows.
            let tied: Vec<i64> = rows
                .iter()
                .filter(|r| r.sym_text() == *s && r.ts_ns() == w.ts_ns())
                .filter_map(|r| r.qty)
                .collect();
            assert!(
                tied.contains(&qtys[i].expect("qty")),
                "winner qty {s:?} {ctx} {layout:?}: {:?} not in {tied:?}",
                qtys[i]
            );
        } else {
            assert_eq!(qtys[i], w.qty, "winner qty {s:?} {ctx} {layout:?}");
            assert_eq!(pxs[i], w.px(), "winner px {s:?} {ctx} {layout:?}");
        }
    }
}

#[test]
fn latest_on_deleted_tail_and_ties() {
    let base = latest_rows();
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &base);
        check_latest(&te.engine, &base, layout, "base");

        // Delete AAA's current winner (day2 secs50): the earlier
        // day1 row must win instead (tombstone-aware seek).
        ok(
            &te.engine,
            "DELETE FROM trades WHERE sym = 'AAA' AND qty = 4",
        );
        let rows: Vec<Row> = base.iter().copied().filter(|r| r.qty != Some(4)).collect();
        check_latest(&te.engine, &rows, layout, "deleted winner");

        // Unsealed tail: append after sealing (clustered layouts) —
        // a new max-ts BBB row and a brand-new symbol EEE.
        let tail = vec![
            Row {
                day: 2,
                secs: 400,
                sym: Some(1),
                px_half: Some(90),
                qty: Some(8),
            },
            Row {
                day: 2,
                secs: 20,
                sym: Some(4),
                px_half: Some(100),
                qty: Some(9),
            },
        ];
        insert_rows(&te.engine, &tail);
        let mut rows2 = rows.clone();
        rows2.extend_from_slice(&tail);
        check_latest(&te.engine, &rows2, layout, "unsealed tail");
    }
}

#[test]
fn latest_on_sym_update_disk() {
    // An UPDATE patching the key column must not let index-based
    // seeks crown a stale winner: the fast paths decline and the
    // generic scan (through the patched column) decides. (The
    // designated ts column itself is not updatable, so the key
    // patch is the reachable stale-index shape.)
    let base = latest_rows();
    for layout in [Layout::DiskPlain, Layout::DiskClustered] {
        let te = setup(layout, &base);
        // Move AAA's earliest row (qty=1) to BBB.
        ok(&te.engine, "UPDATE trades SET sym = 'BBB' WHERE qty = 1");
        let mut rows = base.clone();
        for r in rows.iter_mut() {
            if r.qty == Some(1) {
                r.sym = Some(1);
            }
        }
        check_latest(&te.engine, &rows, layout, "sym update");
    }
}

#[test]
fn latest_on_unsealed_unsorted_partition() {
    // Regression shape from the perf dataset: sealed clustered
    // partitions plus a later unsealed, ts-unsorted flat partition
    // (new day, rows inserted out of ts order, no parted index).
    // The candidate seek must scan that partition generically
    // (tombstone/mask aware, same winner rule) instead of declining
    // wholesale, and crown the same winners as the generic scan.
    let base = latest_rows();
    for layout in [Layout::DiskClustered, Layout::MemPlain] {
        let te = setup(layout, &base);
        check_latest(&te.engine, &base, layout, "sealed base");

        // Day 3 out of ts order: the AAA winner (secs 500) is
        // followed by an older AAA row, so a naive last-row scan
        // would crown wrongly. Plus a brand-new symbol and a NULL.
        let tail = vec![
            Row {
                day: 3,
                secs: 500,
                sym: Some(0),
                px_half: Some(110),
                qty: Some(10),
            },
            Row {
                day: 3,
                secs: 100,
                sym: Some(0),
                px_half: Some(120),
                qty: Some(11),
            },
            Row {
                day: 3,
                secs: 700,
                sym: Some(2),
                px_half: Some(130),
                qty: Some(12),
            },
            Row {
                day: 3,
                secs: 50,
                sym: None,
                px_half: Some(140),
                qty: Some(13),
            },
        ];
        insert_rows(&te.engine, &tail);
        let mut rows = base.clone();
        rows.extend_from_slice(&tail);
        check_latest(&te.engine, &rows, layout, "unsealed unsorted day");

        // Tombstone the day-3 AAA winner: the sealed day-1 AAA row
        // (secs 200) must still beat the day-3 runner-up (secs 100).
        ok(&te.engine, "DELETE FROM trades WHERE qty = 10");
        let rows: Vec<Row> = rows.iter().copied().filter(|r| r.qty != Some(10)).collect();
        check_latest(&te.engine, &rows, layout, "unsealed winner deleted");

        // WHERE variant over the same mixed layout (mask-aware
        // generic scan of the unsealed partition).
        let filtered: Vec<Row> = rows
            .iter()
            .copied()
            .filter(|r| r.qty.is_some_and(|q| q >= 12))
            .collect();
        let winners = latest_winners(&filtered);
        let rs = ok(
            &te.engine,
            "SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym \
             WHERE qty >= 12 ORDER BY sym",
        );
        let syms = text_col(&rs, 0);
        let tss = ts_col(&rs, 1);
        let qtys = long_col(&rs, 3);
        assert_eq!(syms.len(), winners.len(), "where winner count {layout:?}");
        for (i, s) in syms.iter().enumerate() {
            let w = winners[s];
            assert_eq!(tss[i], Some(w.ts_ns()), "where winner ts {s:?} {layout:?}");
            assert_eq!(qtys[i], w.qty, "where winner qty {s:?} {layout:?}");
        }
    }
}
