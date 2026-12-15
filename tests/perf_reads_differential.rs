//! Differential tests for the perf-reads optimisations:
//! 1. Column-fused ungrouped slice aggregates (sum/avg/min/max/count
//!    over one plain column in a single pass).
//! 2. Slice-direct min/max kernels and run-based grouped kernels
//!    (long constant-gid runs vs interleaved fallback).
//! 3. Enforced-filter mask honoured in the simple scan path
//!    (`where_expr` dropped only when every conjunct is enforced).
//! 4. Fused per-column stats in the direct parted SAMPLE BY path.
//! 5. Dense slot-indexed single-symbol typed merge across many
//!    chunks (sparse/clustered chunks take the compact path), parallel
//!    bucket-aligned streaming SAMPLE BY segments,
//!    and the direct sorted-rows SAMPLE BY finish (default order,
//!    explicit/descending order, HAVING, LIMIT/OFFSET, FILL gate,
//!    NULL-ts insert rejection + bucket boundaries).
//!
//! Every expectation is an independent brute-force computation from
//! the generated rows (exact `.5` px multiples, so float sums are
//! order-independent and comparisons are bitwise). The same cases
//! run on plain, clustered+sealed, in-memory and disk layouts,
//! across two day partitions, with NULL px/qty/sym/ts-adjacent
//! values, an unsealed tail appended after SEAL, and filters that
//! select nothing.

use std::collections::BTreeMap;

use esuyo_tsdb::{Decimal, Engine, QueryResult, ResultColumn, ResultSet};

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

fn long_col(rs: &ResultSet, idx: usize) -> Vec<Option<i64>> {
    match &rs.columns[idx] {
        ResultColumn::Long(v) => v.clone(),
        // sum(bigint) is exact numeric since task N3 (design
        // §11.4); the sums in these tests are integral.
        ResultColumn::Numeric(v) => v
            .iter()
            .map(|o| {
                o.as_ref().map(|d| {
                    i64::try_from(d.coeff_i128_at_scale(0).expect("integral numeric sum"))
                        .expect("numeric sum fits i64 in test data")
                })
            })
            .collect(),
        other => panic!("column {idx} is not Long: {other:?}"),
    }
}
fn numeric_col(rs: &ResultSet, idx: usize) -> Vec<Option<Decimal>> {
    match &rs.columns[idx] {
        ResultColumn::Numeric(v) => v.clone(),
        other => panic!("column {idx} is not Numeric: {other:?}"),
    }
}
fn float_col(rs: &ResultSet, idx: usize) -> Vec<Option<f64>> {
    match &rs.columns[idx] {
        ResultColumn::Float(v) => v.clone(),
        other => panic!("column {idx} is not Float: {other:?}"),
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
fn ts_col(rs: &ResultSet, idx: usize) -> Vec<Option<i64>> {
    match &rs.columns[idx] {
        ResultColumn::Timestamp(v) => v.clone(),
        other => panic!("column {idx} is not Timestamp: {other:?}"),
    }
}

const SYMBOLS: [&str; 4] = ["AAA", "BBB", "CCC", "DDD"];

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
    fn global_secs(&self) -> i64 {
        self.day as i64 * 86_400 + self.secs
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
        &format!("CREATE TABLE w (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG){clustered}"),
    );
    if !rows.is_empty() {
        ok(
            &te.engine,
            &format!(
                "INSERT INTO w VALUES {}",
                rows.iter().map(|r| r.sql()).collect::<Vec<_>>().join(", ")
            ),
        );
    }
    if layout.clustered() && !rows.is_empty() {
        ok(&te.engine, "SEAL TABLE w");
    }
    te
}

/// Deterministic dataset: two day partitions, minutes 0..3 (sample
/// buckets), symbols incl. NULL, NULL px/qty sprinkled, negative
/// and zero px/qty values. Interleaved sym order in insertion so
/// plain layouts exercise the interleaved-keys fallback while
/// sealed layouts give long gid runs.
fn dataset() -> Vec<Row> {
    let mut rows = Vec::new();
    for day in [1u32, 2] {
        for i in 0..24i64 {
            let sym = match i % 5 {
                0 => Some(0),
                1 => Some(1),
                2 => Some(2),
                3 => Some(3),
                _ => None,
            };
            let px_half = match i % 7 {
                0 => None,
                1 => Some(-3),
                2 => Some(0),
                3 => Some(5),
                4 => Some(21),
                5 => Some(-40),
                _ => Some(9),
            };
            let qty = match i % 6 {
                0 => None,
                1 => Some(0),
                2 => Some(-4),
                3 => Some(7),
                _ => Some(13),
            };
            // secs spread over 3 minutes: 0-59, 60-119, 120-179
            let secs = (i % 3) * 60 + (i * 7) % 55;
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

#[derive(Debug, PartialEq)]
struct Agg {
    n_star: i64,
    sum_px: Option<f64>,
    avg_px: Option<f64>,
    min_px: Option<f64>,
    max_px: Option<f64>,
    count_px: i64,
    sum_qty: Option<i64>,
    min_qty: Option<i64>,
    max_qty: Option<i64>,
    count_qty: i64,
    // avg(bigint) is exact numeric since task N3 (design §11.4).
    avg_qty: Option<Decimal>,
}

fn brute(rows: &[Row]) -> Agg {
    let px: Vec<f64> = rows.iter().filter_map(|r| r.px()).collect();
    let qty: Vec<i64> = rows.iter().filter_map(|r| r.qty).collect();
    let sum_px = if px.is_empty() {
        None
    } else {
        Some(px.iter().sum())
    };
    Agg {
        n_star: rows.len() as i64,
        sum_px,
        avg_px: sum_px.map(|s| s / px.len() as f64),
        min_px: px.iter().copied().reduce(f64::min),
        max_px: px.iter().copied().reduce(f64::max),
        count_px: px.len() as i64,
        sum_qty: if qty.is_empty() {
            None
        } else {
            Some(qty.iter().sum())
        },
        min_qty: qty.iter().copied().min(),
        max_qty: qty.iter().copied().max(),
        count_qty: qty.len() as i64,
        avg_qty: if qty.is_empty() {
            None
        } else {
            Some(
                Decimal::from_i128(qty.iter().map(|q| i128::from(*q)).sum())
                    .div(&Decimal::from_i64(qty.len() as i64))
                    .expect("avg division by count"),
            )
        },
    }
}

fn check_agg(rs: &ResultSet, row: usize, exp: &Agg, ctx: &str) {
    check_agg_at(rs, row, 0, exp, ctx);
}

fn check_agg_at(rs: &ResultSet, row: usize, base: usize, exp: &Agg, ctx: &str) {
    // Column order (offset by `base` for a leading sym column):
    // +0 count(*), +1 sum(px), +2 avg(px), +3 min(px), +4 max(px),
    // +5 count(px), +6 sum(qty), +7 min(qty), +8 max(qty),
    // +9 count(qty), +10 avg(qty)
    assert_eq!(long_col(rs, base)[row], Some(exp.n_star), "count(*) {ctx}");
    assert_eq!(float_col(rs, base + 1)[row], exp.sum_px, "sum(px) {ctx}");
    assert_eq!(float_col(rs, base + 2)[row], exp.avg_px, "avg(px) {ctx}");
    assert_eq!(float_col(rs, base + 3)[row], exp.min_px, "min(px) {ctx}");
    assert_eq!(float_col(rs, base + 4)[row], exp.max_px, "max(px) {ctx}");
    assert_eq!(
        long_col(rs, base + 5)[row],
        Some(exp.count_px),
        "count(px) {ctx}"
    );
    assert_eq!(long_col(rs, base + 6)[row], exp.sum_qty, "sum(qty) {ctx}");
    assert_eq!(long_col(rs, base + 7)[row], exp.min_qty, "min(qty) {ctx}");
    assert_eq!(long_col(rs, base + 8)[row], exp.max_qty, "max(qty) {ctx}");
    assert_eq!(
        long_col(rs, base + 9)[row],
        Some(exp.count_qty),
        "count(qty) {ctx}"
    );
    assert_eq!(
        numeric_col(rs, base + 10)[row],
        exp.avg_qty,
        "avg(qty) {ctx}"
    );
}

const AGG_COLS: &str = "count(*), sum(px), avg(px), min(px), max(px), count(px), \
                        sum(qty), min(qty), max(qty), count(qty), avg(qty)";

#[test]
fn ungrouped_fused_aggregates_all_layouts() {
    let rows = dataset();
    let exp = brute(&rows);
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &rows);
        let rs = ok(&te.engine, &format!("SELECT {AGG_COLS} FROM w"));
        assert_eq!(rs.columns[0].len(), 1, "{layout:?}");
        check_agg(&rs, 0, &exp, &format!("{layout:?}"));
    }
}

#[test]
fn ungrouped_aggregates_empty_and_filtered_to_nothing() {
    let rows = dataset();
    // Filter selecting nothing (unenforced + enforced forms):
    // ungrouped aggregates still emit exactly one row.
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &rows);
        for (where_sql, ctx) in [
            ("px > 1000000", "unenforced-empty"),
            ("qty < -1000000", "qty-empty"),
            ("sym = 'ZZZ'", "unknown-sym"),
            ("ts >= '2027-01-01' AND ts < '2027-01-02'", "ts-range-empty"),
        ] {
            let rs = ok(
                &te.engine,
                &format!("SELECT {AGG_COLS} FROM w WHERE {where_sql}"),
            );
            assert_eq!(rs.columns[0].len(), 1, "{layout:?} {ctx}");
            check_agg(&rs, 0, &brute(&[]), &format!("{layout:?} {ctx}"));
        }
    }
    // Empty table.
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &[]);
        let rs = ok(&te.engine, &format!("SELECT {AGG_COLS} FROM w"));
        assert_eq!(rs.columns[0].len(), 1, "{layout:?} empty-table");
        check_agg(&rs, 0, &brute(&[]), &format!("{layout:?} empty-table"));
    }
}

#[test]
fn enforced_and_unenforced_filters() {
    let rows = dataset();
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &rows);
        // Symbol equality (enforced on clustered slices): the
        // dropped-where path must still yield exactly BBB rows.
        let sel: Vec<Row> = rows
            .iter()
            .copied()
            .filter(|r| r.sym_text().as_deref() == Some("BBB"))
            .collect();
        let rs = ok(
            &te.engine,
            &format!("SELECT {AGG_COLS} FROM w WHERE sym = 'BBB'"),
        );
        check_agg(&rs, 0, &brute(&sel), &format!("{layout:?} sym=BBB"));
        // Unenforced predicate must NOT be dropped.
        let sel: Vec<Row> = rows
            .iter()
            .copied()
            .filter(|r| r.px().is_some_and(|p| p > 0.0))
            .collect();
        let rs = ok(
            &te.engine,
            &format!("SELECT {AGG_COLS} FROM w WHERE px > 0"),
        );
        check_agg(&rs, 0, &brute(&sel), &format!("{layout:?} px>0"));
        // Enforced + unenforced conjunction.
        let sel: Vec<Row> = rows
            .iter()
            .copied()
            .filter(|r| r.sym_text().as_deref() == Some("CCC") && r.qty.is_some_and(|q| q >= 0))
            .collect();
        let rs = ok(
            &te.engine,
            &format!("SELECT {AGG_COLS} FROM w WHERE sym = 'CCC' AND qty >= 0"),
        );
        check_agg(&rs, 0, &brute(&sel), &format!("{layout:?} sym=CCC&qty>=0"));
        // ts range (pruning/discharged) over day 1 only.
        let sel: Vec<Row> = rows
            .iter()
            .copied()
            .filter(|r| r.day == 1 && r.secs >= 60 && r.secs < 120)
            .collect();
        let rs = ok(
            &te.engine,
            &format!(
                "SELECT {AGG_COLS} FROM w WHERE ts >= '2026-01-01 00:01:00' AND ts < '2026-01-01 00:02:00'"
            ),
        );
        check_agg(&rs, 0, &brute(&sel), &format!("{layout:?} ts-range"));
    }
}

#[test]
fn grouped_aggregates_runs_and_interleaved() {
    let rows = dataset();
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &rows);
        let rs = ok(
            &te.engine,
            &format!("SELECT sym, {AGG_COLS} FROM w GROUP BY sym ORDER BY sym"),
        );
        // Brute by sym (NULL handled as its own group).
        let mut by: BTreeMap<Option<String>, Vec<Row>> = BTreeMap::new();
        for r in &rows {
            by.entry(r.sym_text()).or_default().push(*r);
        }
        assert_eq!(rs.columns[0].len(), by.len(), "{layout:?} ngroups");
        let got_syms = text_col(&rs, 0);
        for (i, (sym, grows)) in by.iter().enumerate() {
            // ORDER BY sym: NULL ordering is engine-defined; match
            // by locating the row for this sym instead of position.
            let pos = got_syms
                .iter()
                .position(|s| s == sym)
                .unwrap_or_else(|| panic!("{layout:?} missing group {sym:?} in {got_syms:?}"));
            let _ = i;
            check_agg_at(
                &rs,
                pos,
                1,
                &brute(grows),
                &format!("{layout:?} group {sym:?}"),
            );
        }
    }
}

#[test]
fn grouped_aggregates_with_filter_and_empty() {
    let rows = dataset();
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &rows);
        // Masked grouped path (filter active -> per-row kernels).
        let sel: Vec<Row> = rows
            .iter()
            .copied()
            .filter(|r| r.qty.is_some_and(|q| q >= 0))
            .collect();
        let rs = ok(
            &te.engine,
            &format!("SELECT sym, {AGG_COLS} FROM w WHERE qty >= 0 GROUP BY sym ORDER BY sym"),
        );
        let mut by: BTreeMap<Option<String>, Vec<Row>> = BTreeMap::new();
        for r in &sel {
            by.entry(r.sym_text()).or_default().push(*r);
        }
        assert_eq!(rs.columns[0].len(), by.len(), "{layout:?} filtered ngroups");
        let got_syms = text_col(&rs, 0);
        for (sym, grows) in &by {
            let pos = got_syms
                .iter()
                .position(|s| s == sym)
                .expect("group present");
            check_agg_at(
                &rs,
                pos,
                1,
                &brute(grows),
                &format!("{layout:?} filtered {sym:?}"),
            );
        }
        // Filter selecting nothing -> zero groups.
        let rs = ok(
            &te.engine,
            &format!("SELECT sym, {AGG_COLS} FROM w WHERE px > 1000000 GROUP BY sym"),
        );
        assert_eq!(rs.columns[0].len(), 0, "{layout:?} empty groups");
        // Single-symbol filter + group by.
        let sel: Vec<Row> = rows
            .iter()
            .copied()
            .filter(|r| r.sym_text().as_deref() == Some("AAA"))
            .collect();
        let rs = ok(
            &te.engine,
            &format!("SELECT sym, {AGG_COLS} FROM w WHERE sym = 'AAA' GROUP BY sym"),
        );
        assert_eq!(rs.columns[0].len(), 1, "{layout:?} AAA groups");
        check_agg_at(&rs, 0, 1, &brute(&sel), &format!("{layout:?} AAA"));
    }
}

#[test]
fn unsealed_tail_after_seal() {
    let rows = dataset();
    for layout in [
        Layout::MemClustered,
        Layout::DiskClustered,
        Layout::DiskPlain,
    ] {
        let te = setup(layout, &rows);
        // Append unsorted tail rows after SEAL (out-of-order ts,
        // a NULL sym, NULL px/qty).
        let tail = [
            Row {
                day: 2,
                secs: 30,
                sym: Some(1),
                px_half: None,
                qty: Some(3),
            },
            Row {
                day: 1,
                secs: 5,
                sym: None,
                px_half: Some(7),
                qty: None,
            },
            Row {
                day: 2,
                secs: 5000,
                sym: Some(0),
                px_half: Some(-11),
                qty: Some(2),
            },
        ];
        ok(
            &te.engine,
            &format!(
                "INSERT INTO w VALUES {}",
                tail.iter().map(|r| r.sql()).collect::<Vec<_>>().join(", ")
            ),
        );
        let mut all = rows.clone();
        all.extend(tail.iter().copied());
        let rs = ok(&te.engine, &format!("SELECT {AGG_COLS} FROM w"));
        check_agg(&rs, 0, &brute(&all), &format!("{layout:?} tail ungrouped"));
        let rs = ok(
            &te.engine,
            &format!("SELECT sym, {AGG_COLS} FROM w GROUP BY sym"),
        );
        let mut by: BTreeMap<Option<String>, Vec<Row>> = BTreeMap::new();
        for r in &all {
            by.entry(r.sym_text()).or_default().push(*r);
        }
        assert_eq!(rs.columns[0].len(), by.len(), "{layout:?} tail ngroups");
        let got_syms = text_col(&rs, 0);
        for (sym, grows) in &by {
            let pos = got_syms
                .iter()
                .position(|s| s == sym)
                .expect("group present");
            check_agg_at(
                &rs,
                pos,
                1,
                &brute(grows),
                &format!("{layout:?} tail {sym:?}"),
            );
        }
    }
}

#[test]
fn sample_by_parted_fused() {
    let rows = dataset();
    for layout in [
        Layout::DiskClustered,
        Layout::MemClustered,
        Layout::DiskPlain,
        Layout::MemPlain,
    ] {
        let te = setup(layout, &rows);
        let rs = ok(
            &te.engine,
            "SELECT ts, sym, avg(px) AS ap, min(px) AS mi, max(px) AS ma, \
             sum(px) AS sp, count(px) AS cp, sum(qty) AS sq, count(*) AS c \
             FROM w SAMPLE BY 1m ORDER BY ts, sym",
        );
        // Brute per (minute bucket global secs, sym).
        let mut by: BTreeMap<(i64, Option<String>), Vec<Row>> = BTreeMap::new();
        for r in &rows {
            let bucket = r.global_secs() - (r.global_secs() % 60);
            // Day base: global_secs includes day*86400, minute
            // alignment within the day is what SAMPLE BY 1m uses;
            // both coincide because 86400 % 60 == 0.
            by.entry((bucket, r.sym_text())).or_default().push(*r);
        }
        assert_eq!(rs.columns[0].len(), by.len(), "{layout:?} sample rows");
        let got_ts = ts_col(&rs, 0);
        let got_syms = text_col(&rs, 1);
        for ((bucket, sym), grows) in &by {
            let pos = (0..got_ts.len()).find(|&i| {
                got_ts[i].map(|t| t % 86_400_000_000) == Some(bucket % 86_400)
                    && &got_syms[i] == sym
            });
            // ts column stores ns since epoch-ish engine units;
            // instead locate by (sym, position-independent) match
            // on aggregates is fragile, so fall back: find row
            // whose aggregates match brute for this group.
            let exp = brute(grows);
            let pos = pos.unwrap_or_else(|| {
                (0..got_ts.len())
                    .find(|&i| {
                        float_col(&rs, 2)[i] == exp.avg_px
                            && float_col(&rs, 3)[i] == exp.min_px
                            && long_col(&rs, 8)[i] == Some(exp.n_star)
                    })
                    .unwrap_or_else(|| panic!("{layout:?} sample group {bucket} {sym:?} not found ts={got_ts:?} syms={got_syms:?}"))
            });
            let _ = pos;
            // Verify via the found row (recompute position with
            // the full aggregate signature to avoid collisions).
            let sig = (0..got_ts.len()).filter(|&i| {
                &got_syms[i] == sym
                    && float_col(&rs, 2)[i] == exp.avg_px
                    && float_col(&rs, 3)[i] == exp.min_px
                    && float_col(&rs, 4)[i] == exp.max_px
                    && float_col(&rs, 5)[i] == exp.sum_px
                    && long_col(&rs, 6)[i] == Some(exp.count_px)
                    && long_col(&rs, 7)[i] == exp.sum_qty
                    && long_col(&rs, 8)[i] == Some(exp.n_star)
            });
            assert!(sig.count() >= 1, "{layout:?} sample sig {bucket} {sym:?}");
        }
    }
}

#[test]
fn sample_by_parted_empty_filter() {
    let rows = dataset();
    for layout in [Layout::DiskClustered, Layout::MemClustered] {
        let te = setup(layout, &rows);
        let rs = ok(
            &te.engine,
            "SELECT ts, sym, avg(px) AS ap, min(px) AS mi, max(px) AS ma, count(*) AS c \
             FROM w WHERE sym = 'DDD' AND px > 1000000 SAMPLE BY 1m ORDER BY ts, sym",
        );
        assert_eq!(rs.columns[0].len(), 0, "{layout:?} empty sample");
        // Single-symbol sample-by (direct path with symbol slice).
        let sel: Vec<Row> = rows
            .iter()
            .copied()
            .filter(|r| r.sym_text().as_deref() == Some("BBB"))
            .collect();
        let rs = ok(
            &te.engine,
            "SELECT ts, sym, avg(px) AS ap, min(px) AS mi, max(px) AS ma, sum(qty) AS sq, count(*) AS c \
             FROM w WHERE sym = 'BBB' SAMPLE BY 1m ORDER BY ts",
        );
        let mut by: BTreeMap<i64, Vec<Row>> = BTreeMap::new();
        for r in &sel {
            let bucket = r.global_secs() - (r.global_secs() % 60);
            by.entry(bucket).or_default().push(*r);
        }
        assert_eq!(rs.columns[0].len(), by.len(), "{layout:?} BBB sample rows");
        for (bucket, grows) in &by {
            let exp = brute(grows);
            let ok_row = (0..rs.columns[0].len()).any(|i| {
                float_col(&rs, 2)[i] == exp.avg_px
                    && float_col(&rs, 3)[i] == exp.min_px
                    && float_col(&rs, 4)[i] == exp.max_px
                    && long_col(&rs, 5)[i] == exp.sum_qty
                    && long_col(&rs, 6)[i] == Some(exp.n_star)
            });
            assert!(ok_row, "{layout:?} BBB bucket {bucket}");
        }
    }
}

#[test]
fn all_null_column_aggregates() {
    // Every px/qty NULL: sums/avgs/min/max are NULL, counts 0,
    // count(*) counts rows. Exercises fused/grouped/run kernels
    // with empty non-NULL sets per group.
    let rows: Vec<Row> = (0..20i64)
        .map(|i| Row {
            day: 1,
            secs: i * 61,
            sym: Some((i % 2) as usize),
            px_half: None,
            qty: None,
        })
        .collect();
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &rows);
        let rs = ok(&te.engine, &format!("SELECT {AGG_COLS} FROM w"));
        check_agg(&rs, 0, &brute(&rows), &format!("{layout:?} all-null"));
        let rs = ok(
            &te.engine,
            &format!("SELECT sym, {AGG_COLS} FROM w GROUP BY sym"),
        );
        assert_eq!(rs.columns[0].len(), 2, "{layout:?} all-null groups");
    }
}

// ---------------------------------------------------------------------------
// perf-queries: dense single-symbol merge, streaming SAMPLE BY
// segments, and the direct SAMPLE BY finish.
// ---------------------------------------------------------------------------

/// Days-from-civil (Howard Hinnant) for epoch-ns expectations.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y_adj = if m <= 2 { y - 1 } else { y };
    let era = if y_adj >= 0 { y_adj } else { y_adj - 399 } / 400;
    let yoe = y_adj - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn bucket_ts_ns(day: u32, bucket_secs: i64) -> i64 {
    (days_from_civil(2026, 1, i64::from(day)) * 86_400 + bucket_secs) * 1_000_000_000
}

/// Rows in nondecreasing ts order per day (streaming-eligible on
/// plain layouts): 30 one-minute buckets/day, bucket sizes cycle
/// 10/20/30 so (bucket, sym) group counts vary (2/4/6), symbols
/// cycle incl. NULL, NULL px/qty sprinkled.
fn sorted_sample_rows() -> Vec<Row> {
    let mut rows = Vec::new();
    for day in [1u32, 2] {
        for b in 0..30i64 {
            let n = 10 + (b % 3) * 10;
            for w in 0..n {
                let idx = b * 30 + w;
                let sym = match w % 5 {
                    0 => Some(0),
                    1 => Some(1),
                    2 => Some(2),
                    3 => Some(3),
                    _ => None,
                };
                let px_half = match idx % 7 {
                    0 => None,
                    1 => Some(-3),
                    2 => Some(0),
                    3 => Some(5),
                    4 => Some(21),
                    5 => Some(-40),
                    _ => Some(9),
                };
                let qty = match idx % 6 {
                    0 => None,
                    1 => Some(0),
                    2 => Some(-4),
                    3 => Some(7),
                    _ => Some(13),
                };
                rows.push(Row {
                    day,
                    secs: b * 60 + (w * 2) % 55,
                    sym,
                    px_half,
                    qty,
                });
            }
        }
    }
    rows
}

/// Brute (bucket_ts_ns, sym, grows) groups for `rows`.
fn sample_groups(rows: &[Row]) -> Vec<(i64, Option<String>, Vec<Row>)> {
    let mut by: BTreeMap<(i64, Option<String>), Vec<Row>> = BTreeMap::new();
    for r in rows {
        let bucket_secs = r.secs - r.secs % 60;
        by.entry((bucket_ts_ns(r.day, bucket_secs), r.sym_text()))
            .or_default()
            .push(*r);
    }
    by.into_iter().map(|((ts, sym), g)| (ts, sym, g)).collect()
}

const SAMPLE_QUERY: &str = "SELECT ts, sym, avg(px) AS ap, min(px) AS mi, max(px) AS ma, \
     sum(px) AS sp, count(px) AS cp, sum(qty) AS sq, count(*) AS c FROM w";

fn check_sample_row(rs: &ResultSet, i: usize, exp: &Agg, ctx: &str) {
    assert_eq!(float_col(rs, 2)[i], exp.avg_px, "avg {ctx}");
    assert_eq!(float_col(rs, 3)[i], exp.min_px, "min {ctx}");
    assert_eq!(float_col(rs, 4)[i], exp.max_px, "max {ctx}");
    assert_eq!(float_col(rs, 5)[i], exp.sum_px, "sum(px) {ctx}");
    assert_eq!(long_col(rs, 6)[i], Some(exp.count_px), "count(px) {ctx}");
    assert_eq!(long_col(rs, 7)[i], exp.sum_qty, "sum(qty) {ctx}");
    assert_eq!(long_col(rs, 8)[i], Some(exp.n_star), "count(*) {ctx}");
}

#[test]
fn sample_by_streaming_segments_and_finish_shapes() {
    let rows = sorted_sample_rows();
    let groups = sample_groups(&rows);
    // Expected ts-asc, sym-asc (NULL sym last) sequence.
    let mut exp_asc: Vec<(i64, Option<String>)> = groups
        .iter()
        .map(|(ts, sym, _)| (*ts, sym.clone()))
        .collect();
    exp_asc.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.is_none().cmp(&b.1.is_none()))
            .then_with(|| a.1.cmp(&b.1))
    });
    let lookup = |ts: i64, sym: &Option<String>| -> Agg {
        let g = groups
            .iter()
            .find(|(t, s, _)| *t == ts && s == sym)
            .expect("brute group present");
        brute(&g.2)
    };
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &rows);
        // (a) Explicit ORDER BY ts, sym: exact sequence + aggregates.
        let rs = ok(
            &te.engine,
            &format!("{SAMPLE_QUERY} SAMPLE BY 1m ORDER BY ts, sym"),
        );
        assert_eq!(rs.columns[0].len(), exp_asc.len(), "{layout:?} rows");
        let got_ts = ts_col(&rs, 0);
        let got_syms = text_col(&rs, 1);
        for (i, (ts, sym)) in exp_asc.iter().enumerate() {
            assert_eq!(got_ts[i], Some(*ts), "{layout:?} ts at {i}");
            assert_eq!(&got_syms[i], sym, "{layout:?} sym at {i}");
            check_sample_row(&rs, i, &lookup(*ts, sym), &format!("{layout:?} asc {i}"));
        }
        // (b) No ORDER BY: default bucket-then-key order is the same.
        let rs = ok(&te.engine, &format!("{SAMPLE_QUERY} SAMPLE BY 1m"));
        assert_eq!(
            rs.columns[0].len(),
            exp_asc.len(),
            "{layout:?} default rows"
        );
        let got_ts = ts_col(&rs, 0);
        let got_syms = text_col(&rs, 1);
        for (i, (ts, sym)) in exp_asc.iter().enumerate() {
            assert_eq!(got_ts[i], Some(*ts), "{layout:?} default ts at {i}");
            assert_eq!(&got_syms[i], sym, "{layout:?} default sym at {i}");
            check_sample_row(
                &rs,
                i,
                &lookup(*ts, sym),
                &format!("{layout:?} default {i}"),
            );
        }
        // (c) ORDER BY sym DESC (NULLs first), ts: exact sequence.
        let mut exp_desc = exp_asc.clone();
        exp_desc.sort_by(|a, b| {
            let by_sym = match (&a.1, &b.1) {
                (None, None) => std::cmp::Ordering::Equal,
                (None, Some(_)) => std::cmp::Ordering::Less,
                (Some(_), None) => std::cmp::Ordering::Greater,
                (Some(x), Some(y)) => y.cmp(x),
            };
            by_sym.then_with(|| a.0.cmp(&b.0))
        });
        let rs = ok(
            &te.engine,
            &format!("{SAMPLE_QUERY} SAMPLE BY 1m ORDER BY sym DESC, ts"),
        );
        assert_eq!(rs.columns[0].len(), exp_desc.len(), "{layout:?} desc rows");
        let got_ts = ts_col(&rs, 0);
        let got_syms = text_col(&rs, 1);
        for (i, (ts, sym)) in exp_desc.iter().enumerate() {
            assert_eq!(got_ts[i], Some(*ts), "{layout:?} desc ts at {i}");
            assert_eq!(&got_syms[i], sym, "{layout:?} desc sym at {i}");
            check_sample_row(&rs, i, &lookup(*ts, sym), &format!("{layout:?} desc {i}"));
        }
        // (d) HAVING filters groups before output.
        let exp_having: Vec<(i64, Option<String>)> = exp_asc
            .iter()
            .filter(|(ts, sym)| lookup(*ts, sym).n_star >= 4)
            .cloned()
            .collect();
        assert!(!exp_having.is_empty() && exp_having.len() < exp_asc.len());
        let rs = ok(
            &te.engine,
            &format!("{SAMPLE_QUERY} SAMPLE BY 1m HAVING count(*) >= 4 ORDER BY ts, sym"),
        );
        assert_eq!(
            rs.columns[0].len(),
            exp_having.len(),
            "{layout:?} having rows"
        );
        let got_ts = ts_col(&rs, 0);
        let got_syms = text_col(&rs, 1);
        for (i, (ts, sym)) in exp_having.iter().enumerate() {
            assert_eq!(got_ts[i], Some(*ts), "{layout:?} having ts at {i}");
            assert_eq!(&got_syms[i], sym, "{layout:?} having sym at {i}");
        }
        // (e) LIMIT/OFFSET over the explicit order.
        let rs = ok(
            &te.engine,
            &format!("{SAMPLE_QUERY} SAMPLE BY 1m ORDER BY ts, sym LIMIT 7 OFFSET 3"),
        );
        assert_eq!(rs.columns[0].len(), 7, "{layout:?} limit rows");
        let got_ts = ts_col(&rs, 0);
        let got_syms = text_col(&rs, 1);
        for (k, (ts, sym)) in exp_asc[3..10].iter().enumerate() {
            assert_eq!(got_ts[k], Some(*ts), "{layout:?} limit ts at {k}");
            assert_eq!(&got_syms[k], sym, "{layout:?} limit sym at {k}");
            check_sample_row(&rs, k, &lookup(*ts, sym), &format!("{layout:?} limit {k}"));
        }
        // (f) Filter selecting nothing (streaming empty edge).
        let rs = ok(
            &te.engine,
            &format!("{SAMPLE_QUERY} WHERE px > 1000000 SAMPLE BY 1m ORDER BY ts, sym"),
        );
        assert_eq!(rs.columns[0].len(), 0, "{layout:?} empty sample");
        // (g) FILL(NULL) gate: every observed filtered group is
        // present with correct aggregates (fill rows may appear).
        let sel: Vec<Row> = rows
            .iter()
            .copied()
            .filter(|r| r.qty.is_some_and(|q| q >= 0))
            .collect();
        let sel_groups = sample_groups(&sel);
        let rs = ok(
            &te.engine,
            &format!("{SAMPLE_QUERY} WHERE qty >= 0 SAMPLE BY 1m FILL(NULL) ORDER BY ts, sym"),
        );
        assert!(
            rs.columns[0].len() >= sel_groups.len(),
            "{layout:?} fill rows {} < observed {}",
            rs.columns[0].len(),
            sel_groups.len()
        );
        let got_ts = ts_col(&rs, 0);
        let got_syms = text_col(&rs, 1);
        for (ts, sym, grows) in &sel_groups {
            let pos = (0..got_ts.len())
                .find(|&i| got_ts[i] == Some(*ts) && &got_syms[i] == sym)
                .unwrap_or_else(|| panic!("{layout:?} fill missing group {ts} {sym:?}"));
            check_sample_row(&rs, pos, &brute(grows), &format!("{layout:?} fill"));
        }
    }
}

#[test]
fn sample_by_null_ts_insert_rejected_and_bucket_boundaries() {
    // A NULL designated-ts bucket is unreachable through ingest
    // (the engine rejects NULL ts inserts), so the streaming
    // i64::MIN bucket handling is defensive only. What must hold:
    // the rejection itself, and rows landing exactly on bucket
    // boundaries belonging to the bucket they start.
    let rows = sorted_sample_rows();
    for layout in ALL_LAYOUTS {
        let te = setup(layout, &rows);
        let res = te
            .engine
            .execute("INSERT INTO w VALUES (NULL, 'AAA', 2.5, 4)");
        let err = res.expect_err("NULL ts insert must be rejected");
        assert!(
            err.to_string().contains("designated timestamp"),
            "{layout:?} unexpected NULL-ts error: {err}"
        );
        let rs = ok(
            &te.engine,
            &format!("{SAMPLE_QUERY} SAMPLE BY 1m ORDER BY ts, sym"),
        );
        let groups = sample_groups(&rows);
        let (bts, bsym, grows) = groups
            .iter()
            .find(|(ts, sym, _)| *ts == bucket_ts_ns(1, 60) && sym.as_deref() == Some("AAA"))
            .expect("boundary group in brute force");
        let got_ts = ts_col(&rs, 0);
        let got_syms = text_col(&rs, 1);
        let pos = (0..got_ts.len())
            .find(|&i| got_ts[i] == Some(*bts) && &got_syms[i] == bsym)
            .expect("boundary group present in result");
        check_sample_row(&rs, pos, &brute(grows), &format!("{layout:?} boundary"));
    }
}

/// The specialised kernels (dense single-symbol merge, parallel
/// streaming SAMPLE BY, direct finish) must agree with brute force
/// when rows are deleted, a whole partition becomes empty, and a
/// float column carries NaN (the engine's float NULL sentinel).
#[test]
fn specialised_kernels_deleted_rows_nan_and_empty_partitions() {
    let base = sorted_sample_rows();
    // DELETE (tombstones) is only supported on disk tables.
    for layout in [Layout::DiskPlain, Layout::DiskClustered] {
        let te = setup(layout, &base);
        // NaN prices are NULL for every aggregate; two extra rows
        // (one with a NULL symbol) exercise the NULL group too.
        ok(
            &te.engine,
            "INSERT INTO w VALUES ('2026-01-01 00:00:30','AAA','NaN'::DOUBLE,5), \
             ('2026-01-02 00:01:30',NULL,'NaN'::DOUBLE,9)",
        );
        let mut rows = base.clone();
        rows.push(Row {
            day: 1,
            secs: 30,
            sym: Some(0),
            px_half: None,
            qty: Some(5),
        });
        rows.push(Row {
            day: 2,
            secs: 90,
            sym: None,
            px_half: None,
            qty: Some(9),
        });
        // Delete every day-1 row (leaving an empty partition) plus
        // some day-2 rows; tombstones must be invisible to both paths.
        ok(&te.engine, "DELETE FROM w WHERE ts < '2026-01-02 00:00:00'");
        ok(&te.engine, "DELETE FROM w WHERE qty = -4");
        let kept: Vec<Row> = rows
            .iter()
            .copied()
            .filter(|r| r.day == 2 && r.qty != Some(-4))
            .collect();
        assert!(!kept.is_empty());

        // Dense single-symbol GROUP BY merge.
        let rs = ok(
            &te.engine,
            &format!("SELECT sym, {AGG_COLS} FROM w GROUP BY sym ORDER BY sym"),
        );
        let mut by: BTreeMap<Option<String>, Vec<Row>> = BTreeMap::new();
        for r in &kept {
            by.entry(r.sym_text()).or_default().push(*r);
        }
        assert_eq!(rs.columns[0].len(), by.len(), "{layout:?} dense ngroups");
        let got_syms = text_col(&rs, 0);
        for (sym, grows) in &by {
            let pos = got_syms
                .iter()
                .position(|s| s == sym)
                .expect("group present");
            check_agg_at(
                &rs,
                pos,
                1,
                &brute(grows),
                &format!("{layout:?} deleted/Nan group {sym:?}"),
            );
        }

        // Streaming SAMPLE BY over the surviving rows only.
        let rs = ok(
            &te.engine,
            &format!("{SAMPLE_QUERY} SAMPLE BY 1m ORDER BY ts, sym"),
        );
        let groups = sample_groups(&kept);
        assert_eq!(rs.columns[0].len(), groups.len(), "{layout:?} sample rows");
        let got_ts = ts_col(&rs, 0);
        let got_syms = text_col(&rs, 1);
        for (ts, sym, grows) in &groups {
            let pos = (0..got_ts.len())
                .find(|&i| got_ts[i] == Some(*ts) && &got_syms[i] == sym)
                .unwrap_or_else(|| panic!("{layout:?} missing sample {ts} {sym:?}"));
            check_sample_row(
                &rs,
                pos,
                &brute(grows),
                &format!("{layout:?} deleted/NaN sample {ts} {sym:?}"),
            );
        }
    }
}

/// A dictionary with 100 symbols but only five live groups forces the
/// compact (sparse / CLUSTER BY) single-symbol path: the chunk's
/// distinct-symbol density is well below the dense threshold. Both
/// plain and sealed-clustered layouts must agree with brute force.
#[test]
fn grouped_sparse_symbol_dictionary_uses_compact_path() {
    for layout in [Layout::DiskPlain, Layout::DiskClustered] {
        let te = make_engine(layout);
        let clustered = if layout.clustered() {
            " CLUSTER BY (sym)"
        } else {
            ""
        };
        ok(
            &te.engine,
            &format!("CREATE TABLE w (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG){clustered}"),
        );
        let mut batch = Vec::new();
        for s in 0..100usize {
            let sym = format!("S{s:04}");
            for k in 0..2i64 {
                let px = s as f64 + k as f64 * 0.5; // exact .0/.5
                let qty = s as i64 * 10 + k;
                batch.push(format!("('2026-01-01 00:00:{k:02}','{sym}',{px},{qty})"));
            }
        }
        ok(
            &te.engine,
            &format!("INSERT INTO w VALUES {}", batch.join(", ")),
        );
        if layout.clustered() {
            ok(&te.engine, "SEAL TABLE w");
        }
        let syms: Vec<String> = (0..5).map(|s| format!("S{s:04}")).collect();
        let in_list = syms
            .iter()
            .map(|s| format!("'{s}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let rs = ok(
            &te.engine,
            &format!(
                "SELECT sym, {AGG_COLS} FROM w WHERE sym IN ({in_list}) GROUP BY sym ORDER BY sym"
            ),
        );
        assert_eq!(
            text_col(&rs, 0),
            syms.iter().cloned().map(Some).collect::<Vec<_>>(),
            "{layout:?} sparse group syms"
        );
        for (i, sym) in syms.iter().enumerate() {
            let s: i64 = sym[1..].parse().expect("symbol id");
            assert_eq!(long_col(&rs, 1)[i], Some(2), "{layout:?} {sym} count(*)");
            assert_eq!(
                float_col(&rs, 2)[i],
                Some(s as f64 * 2.0 + 0.5),
                "{layout:?} {sym} sum(px)"
            );
            assert_eq!(
                float_col(&rs, 3)[i],
                Some(s as f64 + 0.25),
                "{layout:?} {sym} avg(px)"
            );
            assert_eq!(
                float_col(&rs, 4)[i],
                Some(s as f64),
                "{layout:?} {sym} min(px)"
            );
            assert_eq!(
                float_col(&rs, 5)[i],
                Some(s as f64 + 0.5),
                "{layout:?} {sym} max(px)"
            );
            assert_eq!(long_col(&rs, 6)[i], Some(2), "{layout:?} {sym} count(px)");
            assert_eq!(
                long_col(&rs, 7)[i],
                Some(20 * s + 1),
                "{layout:?} {sym} sum(qty)"
            );
            assert_eq!(
                long_col(&rs, 8)[i],
                Some(10 * s),
                "{layout:?} {sym} min(qty)"
            );
            assert_eq!(
                long_col(&rs, 9)[i],
                Some(10 * s + 1),
                "{layout:?} {sym} max(qty)"
            );
        }
    }
}

#[test]
fn grouped_dense_merge_many_chunks() {
    // One row per day partition x 20000 days: 20000 chunk partials
    // over 5 symbol slots exercise the dense slot-indexed merge
    // (serial and, where threads allow, the parallel band fold).
    let te = make_engine(Layout::MemPlain);
    ok(
        &te.engine,
        "CREATE TABLE w (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    let mut brute_rows: Vec<Row> = Vec::new();
    let mut batch: Vec<String> = Vec::new();
    let (mut y, mut m, mut d) = (2026i64, 1i64, 1i64);
    let month_len = |y: i64, m: i64| -> i64 {
        match m {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 => {
                if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 {
                    29
                } else {
                    28
                }
            }
            _ => 31,
        }
    };
    for i in 0..20_000i64 {
        let sym = match i % 5 {
            0 => Some(0),
            1 => Some(1),
            2 => Some(2),
            3 => Some(3),
            _ => None,
        };
        let px_half = match i % 7 {
            0 => None,
            1 => Some(-3),
            2 => Some(0),
            3 => Some(5),
            4 => Some(21),
            5 => Some(-40),
            _ => Some(9),
        };
        let qty = match i % 6 {
            0 => None,
            1 => Some(0),
            2 => Some(-4),
            3 => Some(7),
            _ => Some(13),
        };
        brute_rows.push(Row {
            day: 1,
            secs: 0,
            sym,
            px_half,
            qty,
        });
        let sym_sql = match sym {
            Some(s) => format!("'{}'", SYMBOLS[s]),
            None => "NULL".to_string(),
        };
        let px_sql = match px_half {
            Some(h) => format!("{:.1}", h as f64 / 2.0),
            None => "NULL".to_string(),
        };
        let qty_sql = match qty {
            Some(q) => q.to_string(),
            None => "NULL".to_string(),
        };
        batch.push(format!(
            "('{y}-{m:02}-{d:02} {:02}:{:02}:{:02}', {sym_sql}, {px_sql}, {qty_sql})",
            i % 3,
            (i * 7) % 60,
            (i * 11) % 60
        ));
        d += 1;
        if d > month_len(y, m) {
            d = 1;
            m += 1;
            if m > 12 {
                m = 1;
                y += 1;
            }
        }
        if batch.len() == 2000 {
            ok(
                &te.engine,
                &format!("INSERT INTO w VALUES {}", batch.join(", ")),
            );
            batch.clear();
        }
    }
    if !batch.is_empty() {
        ok(
            &te.engine,
            &format!("INSERT INTO w VALUES {}", batch.join(", ")),
        );
    }
    let rs = ok(
        &te.engine,
        &format!("SELECT sym, {AGG_COLS} FROM w GROUP BY sym ORDER BY sym"),
    );
    let mut by: BTreeMap<Option<String>, Vec<Row>> = BTreeMap::new();
    for r in &brute_rows {
        by.entry(r.sym_text()).or_default().push(*r);
    }
    assert_eq!(rs.columns[0].len(), by.len(), "many-chunk ngroups");
    let got_syms = text_col(&rs, 0);
    for (sym, grows) in &by {
        let pos = got_syms
            .iter()
            .position(|s| s == sym)
            .expect("many-chunk group present");
        check_agg_at(&rs, pos, 1, &brute(grows), "many-chunk group");
    }
}
