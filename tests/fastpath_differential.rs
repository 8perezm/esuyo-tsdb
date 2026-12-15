//! Differential tests for the five read fast paths added in
//! `e783056` ("perf(sql): borrow ASOF right ts, convert only the
//! LIMIT prefix, parallel symbol materialise and partition
//! selection, identity-order window fast path"):
//!
//! 1. Borrowed ASOF right-side timestamps on disk
//!    (`try_asof_direct`, `TsData::Borrowed`).
//! 2. LIMIT/OFFSET prefix conversion in `try_plain_relation_result`
//!    (`relcol_to_result_column(..., take)`).
//! 3. Symbol result columns (now dictionary-encoded ids; this file
//!    resolves them to text via `text_col`).
//! 4. Parallel partition snapshot + attribute selection
//!    (`execute_select` disk branch, `par_iter` over scanned dates).
//! 5. Identity-order window fast path for float LAG/LEAD and
//!    ROWS-frame AVG/SUM (`compute_window_column_fast` early return).
//!
//! Every test compares the engine against an independent
//! brute-force reference computed in this file from the generated
//! rows (no engine output is fed back into the expectation, except
//! where a *set of possible snapshots* is the expectation for the
//! concurrent-append cases, documented there).
//!
//! Reachability: the identity window path, the LIMIT prefix, the
//! parallel symbol branch and the parallel partition pass have no
//! public counter, so sensitivity is proven by mutation on the
//! server build (break the path in a scratch copy, watch the
//! relevant test fail, restore, watch it pass) — see the commit /
//! PR description for the recorded mutation runs. The ASOF tests
//! additionally assert `ExecStats::materialised_join_rows == 0`
//! (the direct path taken) vs `> 0` (materialising fallback) and
//! the partition test asserts `partitions_scanned`.
//!
//! Storage-order modelling (needed for window tie-breaking, which
//! is storage order inside a partition):
//! - plain layouts: relation order == insertion order (single
//!   date partition unless stated otherwise);
//! - clustered+sealed layouts: sealed order is `(sym_id, ts,
//!   old_pos)` with NULL symbols last, where `sym_id` is the
//!   dictionary id assigned in first-appearance order of the
//!   *insertion* sequence. This mirrors the documented seal
//!   permutation (`cluster::compute_perm` / streaming seal).
//!
//! Floats: `px` values are multiples of 0.5 with small magnitude,
//! so every sum/difference the engine computes is exact in f64
//! regardless of summation order, and `avg` is one correctly
//! rounded division of identical operands in engine and brute
//! force. Comparisons are therefore bitwise (`assert_eq!`).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::Arc;

use esuyo_tsdb::{Engine, QueryResult, ResultColumn, ResultSet};

// ---------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------

fn ok(engine: &Engine, sql: &str) -> ResultSet {
    match engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
    {
        QueryResult::Rows(rs) => rs,
        // DDL/DML statements (CREATE/INSERT/SEAL) land here; callers
        // that expect rows assert on column lengths afterwards.
        QueryResult::Command { .. } => ResultSet {
            column_names: Vec::new(),
            columns: Vec::new(),
            column_types: Vec::new(),
            column_oids: Vec::new(),
        },
    }
}

fn ok_stats(engine: &Engine, sql: &str) -> (ResultSet, esuyo_tsdb::ExecStats) {
    match engine
        .execute_with_stats(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
    {
        (QueryResult::Rows(rs), stats) => (rs, stats),
        (other, _) => panic!("expected rows for {sql:?}, got {other:?}"),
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

fn float_col(rs: &ResultSet, idx: usize) -> Vec<Option<f64>> {
    match &rs.columns[idx] {
        ResultColumn::Float(v) => v.clone(),
        other => panic!("column {idx} is not Float: {other:?}"),
    }
}

fn text_col(rs: &ResultSet, idx: usize) -> Vec<Option<String>> {
    match &rs.columns[idx] {
        ResultColumn::Text(v) => v.clone(),
        // Symbol columns carry ids + dictionary; resolve to text for
        // comparison (observable output is identical either way).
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

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next() % n
        }
    }
    fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
    fn shuffle<T>(&mut self, v: &mut [T]) {
        for i in (1..v.len()).rev() {
            let j = self.below(i as u64 + 1) as usize;
            v.swap(i, j);
        }
    }
}

const SYMBOLS: [&str; 4] = ["AAA", "BBB", "CCC", "DDD"];

fn fmt_ts(day: u32, secs: i64) -> String {
    format!(
        "2026-01-{:02} {:02}:{:02}:{:02}",
        day,
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    )
}

/// Seconds -> a comparable global instant across the January days
/// used by the ASOF tests (day is 1-based within January).
fn global_secs(day: u32, secs: i64) -> i64 {
    day as i64 * 86_400 + secs
}

// ---------------------------------------------------------------------
// Window tests
// ---------------------------------------------------------------------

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

struct TestEngine {
    engine: Engine,
    _dir: Option<tempfile::TempDir>,
}

fn make_engine(layout: Layout) -> TestEngine {
    if layout.disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open(dir.path()).expect("open disk engine");
        TestEngine {
            engine,
            _dir: Some(dir),
        }
    } else {
        TestEngine {
            engine: Engine::in_memory(),
            _dir: None,
        }
    }
}

#[derive(Clone, Debug)]
struct WRow {
    id: i64,
    /// Index into `SYMBOLS`, `None` = NULL symbol.
    sym: Option<usize>,
    secs: i64,
    /// px * 2 (exact in f64 for our ranges); `None` = NULL (the
    /// storage NaN sentinel, observably identical to NULL here).
    px_half: Option<i64>,
    qty: Option<i64>,
}

impl WRow {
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
            "('{}', {sym}, {px}, {qty}, {})",
            fmt_ts(1, self.secs),
            self.id
        )
    }
}

/// Modelled relation (storage) order as a sequence of indices
/// into the insertion-ordered `rows` slice.
fn modelled_storage(rows: &[WRow], layout: Layout) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..rows.len()).collect();
    if layout.clustered() {
        // Dictionary ids are assigned in first-appearance order
        // over the insertion sequence; NULL has no id and seals
        // last. Within a slice: (ts, old_pos).
        let mut first_app: HashMap<Option<usize>, usize> = HashMap::new();
        let mut next_id = 0usize;
        for r in rows {
            if r.sym.is_some() && !first_app.contains_key(&r.sym) {
                first_app.insert(r.sym, next_id);
                next_id += 1;
            }
        }
        let key = |&i: &usize| -> (usize, i64, usize) {
            let r = &rows[i];
            let slot = r.sym.map_or(usize::MAX, |_| first_app[&r.sym]);
            (slot, r.secs, i)
        };
        idx.sort_by_key(key);
    }
    idx
}

type RowPred = Box<dyn Fn(&WRow) -> bool>;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum OrdCol {
    Ts,
    Qty,
    Px,
}

impl OrdCol {
    fn sql(self) -> &'static str {
        match self {
            OrdCol::Ts => "ts",
            OrdCol::Qty => "qty",
            OrdCol::Px => "px",
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct OrderSpec {
    col: OrdCol,
    desc: bool,
    nulls_first: Option<bool>,
}

impl OrderSpec {
    fn nulls_first_eff(self) -> bool {
        self.nulls_first.unwrap_or(self.desc)
    }
    fn sql_suffix(self) -> String {
        let dir = if self.desc { "DESC" } else { "ASC" };
        let nf = match self.nulls_first {
            Some(true) => " NULLS FIRST",
            Some(false) => " NULLS LAST",
            None => "",
        };
        format!("{} {dir}{nf}", self.col.sql())
    }
    fn key(&self, r: &WRow) -> Option<Key> {
        match self.col {
            OrdCol::Ts => Some(Key::I(r.secs as i128)),
            OrdCol::Qty => r.qty.map(|q| Key::I(q as i128)),
            OrdCol::Px => r.px_half.map(|h| Key::F(h as f64)),
        }
    }
}

#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Key {
    I(i128),
    F(f64),
}

fn key_cmp(a: Option<Key>, b: Option<Key>, spec: &OrderSpec) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => {
            if spec.nulls_first_eff() {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if spec.nulls_first_eff() {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(x), Some(y)) => {
            let ord = x.partial_cmp(&y).unwrap_or(Ordering::Equal);
            if spec.desc {
                ord.reverse()
            } else {
                ord
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum FB {
    UnboundedPreceding,
    Preceding(u64),
    CurrentRow,
    Following(u64),
    UnboundedFollowing,
}

impl FB {
    fn sql(self) -> String {
        match self {
            FB::UnboundedPreceding => "UNBOUNDED PRECEDING".to_string(),
            FB::Preceding(k) => format!("{k} PRECEDING"),
            FB::CurrentRow => "CURRENT ROW".to_string(),
            FB::Following(k) => format!("{k} FOLLOWING"),
            FB::UnboundedFollowing => "UNBOUNDED FOLLOWING".to_string(),
        }
    }
    fn raw_start(self, i: i128, m: i128) -> i128 {
        match self {
            FB::UnboundedPreceding => 0,
            FB::Preceding(k) => i - k as i128,
            FB::CurrentRow => i,
            FB::Following(k) => i + k as i128,
            FB::UnboundedFollowing => m,
        }
    }
    fn raw_end(self, i: i128, m: i128) -> i128 {
        match self {
            FB::UnboundedPreceding => -1,
            FB::Preceding(k) => i - k as i128,
            FB::CurrentRow => i,
            FB::Following(k) => i + k as i128,
            FB::UnboundedFollowing => m - 1,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Arg {
    Px,
    Qty,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum WinVal {
    F(Option<f64>),
    L(Option<i64>),
}

impl WinVal {
    fn null_like(arg: Arg) -> WinVal {
        match arg {
            Arg::Px => WinVal::F(None),
            Arg::Qty => WinVal::L(None),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum AggKind {
    AvgPx,
    SumPx,
    SumQty,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum WinSpec {
    Lag {
        arg: Arg,
        offset: u64,
        default: Option<WinVal>,
    },
    Lead {
        arg: Arg,
        offset: u64,
        default: Option<WinVal>,
    },
    RowsAgg {
        kind: AggKind,
        start: FB,
        end: FB,
    },
    /// No explicit frame: UNBOUNDED PRECEDING .. peer-group end
    /// (or whole partition when there is no window ORDER BY).
    DefaultAgg {
        kind: AggKind,
    },
}

impl WinSpec {
    fn arg(&self) -> Arg {
        match self {
            WinSpec::Lag { arg, .. } | WinSpec::Lead { arg, .. } => *arg,
            WinSpec::RowsAgg { kind, .. } | WinSpec::DefaultAgg { kind } => match kind {
                AggKind::SumQty => Arg::Qty,
                _ => Arg::Px,
            },
        }
    }
    fn is_float(&self) -> bool {
        matches!(self.arg(), Arg::Px)
    }
    fn sql(&self) -> String {
        match self {
            WinSpec::Lag {
                arg,
                offset,
                default,
            } => {
                let a = if *arg == Arg::Px { "px" } else { "qty" };
                match default {
                    None => format!("lag({a}, {offset})"),
                    Some(WinVal::F(Some(d))) => format!("lag({a}, {offset}, {d})"),
                    Some(WinVal::L(Some(d))) => format!("lag({a}, {offset}, {d})"),
                    Some(_) => format!("lag({a}, {offset})"),
                }
            }
            WinSpec::Lead {
                arg,
                offset,
                default,
            } => {
                let a = if *arg == Arg::Px { "px" } else { "qty" };
                match default {
                    None => format!("lead({a}, {offset})"),
                    Some(WinVal::F(Some(d))) => format!("lead({a}, {offset}, {d})"),
                    Some(WinVal::L(Some(d))) => format!("lead({a}, {offset}, {d})"),
                    Some(_) => format!("lead({a}, {offset})"),
                }
            }
            WinSpec::RowsAgg { kind, start, end } => {
                let agg = match kind {
                    AggKind::AvgPx => "avg(px)",
                    AggKind::SumPx => "sum(px)",
                    AggKind::SumQty => "sum(qty)",
                };
                format!("{agg} ROWS BETWEEN {} AND {}", start.sql(), end.sql())
            }
            WinSpec::DefaultAgg { kind } => match kind {
                AggKind::AvgPx => "avg(px)".to_string(),
                AggKind::SumPx => "sum(px)".to_string(),
                AggKind::SumQty => "sum(qty)".to_string(),
            },
        }
    }
}

#[derive(Clone, Copy)]
struct WinCase {
    partition: bool,
    order: Option<OrderSpec>,
    spec: WinSpec,
}

/// Independent brute-force window computation. `storage` is the
/// modelled relation order (indices into `rows`, which is the
/// insertion-ordered slice) *after* any WHERE filter.
fn brute_window(
    rows: &[WRow],
    storage: &[usize],
    case: &WinCase,
) -> Vec<(i64, Option<String>, Option<f64>, WinVal)> {
    // storage position per row index (tie-break).
    let mut pos_of: HashMap<usize, usize> = HashMap::new();
    for (p, &ri) in storage.iter().enumerate() {
        pos_of.insert(ri, p);
    }
    // Groups, in first-seen storage order.
    let mut group_order: Vec<Option<usize>> = Vec::new();
    let mut groups: HashMap<Option<usize>, Vec<usize>> = HashMap::new();
    for &ri in storage {
        let key = if case.partition { rows[ri].sym } else { None };
        match groups.get_mut(&key) {
            Some(g) => g.push(ri),
            None => {
                group_order.push(key);
                groups.insert(key, vec![ri]);
            }
        }
    }

    let arg_val = |r: &WRow| -> WinVal {
        match case.spec.arg() {
            Arg::Px => WinVal::F(r.px()),
            Arg::Qty => WinVal::L(r.qty),
        }
    };

    let mut out: HashMap<usize, WinVal> = HashMap::new();
    for key in &group_order {
        let mut sorted: Vec<usize> = groups[key].clone();
        if let Some(spec) = &case.order {
            sorted.sort_by(|&a, &b| {
                let ord = key_cmp(spec.key(&rows[a]), spec.key(&rows[b]), spec);
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
                pos_of[&a].cmp(&pos_of[&b])
            });
        }
        let m = sorted.len() as i128;
        // Peer-group ends over the order key (equal keys, with
        // NULLs peered together).
        let peer_end = |i: usize| -> usize {
            match &case.order {
                None => sorted.len() - 1,
                Some(spec) => {
                    let k = spec.key(&rows[sorted[i]]);
                    let mut e = i;
                    while e + 1 < sorted.len() && spec.key(&rows[sorted[e + 1]]) == k {
                        e += 1;
                    }
                    e
                }
            }
        };
        let frame_range = |i: usize| -> Option<(usize, usize)> {
            let (l, r) = match &case.spec {
                WinSpec::DefaultAgg { .. } => (0i128, peer_end(i) as i128),
                WinSpec::RowsAgg { start, end, .. } => {
                    (start.raw_start(i as i128, m), end.raw_end(i as i128, m))
                }
                _ => unreachable!(),
            };
            if l > r || r < 0 || l >= m {
                return None;
            }
            Some((l.max(0) as usize, r.min(m - 1) as usize))
        };

        match &case.spec {
            WinSpec::Lag {
                offset, default, ..
            }
            | WinSpec::Lead {
                offset, default, ..
            } => {
                let is_lag = matches!(case.spec, WinSpec::Lag { .. });
                for (i, &ri) in sorted.iter().enumerate() {
                    let target: i128 = if is_lag {
                        i as i128 - *offset as i128
                    } else {
                        i as i128 + *offset as i128
                    };
                    let v = if target >= 0 && target < m {
                        arg_val(&rows[sorted[target as usize]])
                    } else if let Some(d) = default {
                        *d
                    } else {
                        WinVal::null_like(case.spec.arg())
                    };
                    out.insert(ri, v);
                }
            }
            WinSpec::RowsAgg { kind, .. } | WinSpec::DefaultAgg { kind } => {
                for i in 0..sorted.len() {
                    let v = match (kind, frame_range(i)) {
                        (_, None) => WinVal::null_like(case.spec.arg()),
                        (AggKind::AvgPx, Some((l, r))) => {
                            let mut sum = 0f64;
                            let mut cnt = 0u64;
                            for &ri in &sorted[l..=r] {
                                if let Some(x) = rows[ri].px() {
                                    sum += x;
                                    cnt += 1;
                                }
                            }
                            WinVal::F(if cnt > 0 {
                                Some(sum / cnt as f64)
                            } else {
                                None
                            })
                        }
                        (AggKind::SumPx, Some((l, r))) => {
                            let mut sum = 0f64;
                            let mut cnt = 0u64;
                            for &ri in &sorted[l..=r] {
                                if let Some(x) = rows[ri].px() {
                                    sum += x;
                                    cnt += 1;
                                }
                            }
                            WinVal::F(if cnt > 0 { Some(sum) } else { None })
                        }
                        (AggKind::SumQty, Some((l, r))) => {
                            let mut sum: i128 = 0;
                            let mut cnt = 0u64;
                            for &ri in &sorted[l..=r] {
                                if let Some(q) = rows[ri].qty {
                                    sum += q as i128;
                                    cnt += 1;
                                }
                            }
                            WinVal::L(if cnt > 0 { Some(sum as i64) } else { None })
                        }
                    };
                    out.insert(sorted[i], v);
                }
            }
        }
    }

    let mut expected: Vec<(i64, Option<String>, Option<f64>, WinVal)> = storage
        .iter()
        .map(|&ri| (rows[ri].id, rows[ri].sym_text(), rows[ri].px(), out[&ri]))
        .collect();
    expected.sort_by_key(|t| t.0);
    expected
}

fn create_w(engine: &Engine, layout: Layout) {
    let clustered = if layout.clustered() {
        " CLUSTER BY (sym)"
    } else {
        ""
    };
    ok(
        engine,
        &format!(
            "CREATE TABLE w (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG){clustered}"
        ),
    );
}

fn insert_w(engine: &Engine, rows: &[WRow]) {
    if rows.is_empty() {
        return;
    }
    let vals: Vec<String> = rows.iter().map(|r| r.sql()).collect();
    ok(engine, &format!("INSERT INTO w VALUES {}", vals.join(", ")));
}

/// Run one window case: `rows` is in insertion order, `where_sql`
/// / `where_pred` describe the optional filter (pred must mirror
/// the SQL three-valued semantics exactly).
fn run_window_case(
    rows: &[WRow],
    layout: Layout,
    case: &WinCase,
    where_sql: Option<&str>,
    where_pred: &dyn Fn(&WRow) -> bool,
    ctx: &str,
) {
    let storage_all = modelled_storage(rows, layout);
    let storage: Vec<usize> = storage_all
        .iter()
        .copied()
        .filter(|&ri| where_pred(&rows[ri]))
        .collect();
    let expected = brute_window(rows, &storage, case);

    let te = make_engine(layout);
    create_w(&te.engine, layout);
    insert_w(&te.engine, rows);
    if layout.clustered() && !rows.is_empty() {
        ok(&te.engine, "SEAL TABLE w");
    }

    let part = if case.partition {
        "PARTITION BY sym"
    } else {
        ""
    };
    let order_sql = match &case.order {
        Some(o) => format!(" ORDER BY {}", o.sql_suffix()),
        None => String::new(),
    };
    let win_sql = window_sql(case, part, &order_sql);
    let where_clause = match where_sql {
        Some(w) => format!(" WHERE {w}"),
        None => String::new(),
    };
    let sql = format!("SELECT id, sym, px, {win_sql} AS w FROM w{where_clause} ORDER BY id");
    let rs = ok(&te.engine, &sql);
    let got_id = long_col(&rs, 0);
    let got_sym = text_col(&rs, 1);
    let got_px = float_col(&rs, 2);
    let got_w_f = if case.spec.is_float() {
        Some(float_col(&rs, 3))
    } else {
        None
    };
    let got_w_l = if case.spec.is_float() {
        None
    } else {
        Some(long_col(&rs, 3))
    };
    assert_eq!(
        got_id.len(),
        expected.len(),
        "row count mismatch ctx={ctx} sql={sql}"
    );
    for (i, exp) in expected.iter().enumerate() {
        assert_eq!(
            got_id[i],
            Some(exp.0),
            "id mismatch ctx={ctx} sql={sql} row {i}"
        );
        assert_eq!(
            got_sym[i], exp.1,
            "sym mismatch ctx={ctx} sql={sql} row {i} rows={rows:?}"
        );
        assert_eq!(
            got_px[i], exp.2,
            "px mismatch ctx={ctx} sql={sql} row {i} rows={rows:?}"
        );
        let exp_w = exp.3;
        match (got_w_f.as_ref(), got_w_l.as_ref(), exp_w) {
            (Some(g), _, WinVal::F(e)) => assert_eq!(
                g[i], e,
                "window value mismatch ctx={ctx} sql={sql} row {i} exp={exp_w:?} rows={rows:?}"
            ),
            (_, Some(g), WinVal::L(e)) => assert_eq!(
                g[i], e,
                "window value mismatch ctx={ctx} sql={sql} row {i} exp={exp_w:?} rows={rows:?}"
            ),
            other => panic!("window column kind mismatch ctx={ctx} sql={sql}: {other:?}"),
        }
    }
}

fn window_sql(case: &WinCase, part: &str, order_sql: &str) -> String {
    let sep = if part.is_empty() { "" } else { " " };
    match &case.spec {
        WinSpec::RowsAgg { kind, start, end } => {
            let agg = match kind {
                AggKind::AvgPx => "avg(px)",
                AggKind::SumPx => "sum(px)",
                AggKind::SumQty => "sum(qty)",
            };
            format!(
                "{agg} OVER ({part}{sep}{} ROWS BETWEEN {} AND {})",
                order_sql.trim(),
                start.sql(),
                end.sql()
            )
            .replace("  ", " ")
            .replace("( ", "(")
        }
        WinSpec::DefaultAgg { kind } => {
            let agg = match kind {
                AggKind::AvgPx => "avg(px)",
                AggKind::SumPx => "sum(px)",
                AggKind::SumQty => "sum(qty)",
            };
            format!("{agg} OVER ({part}{sep}{})", order_sql.trim()).replace("  ", " ")
        }
        spec => format!("{} OVER ({part}{sep}{})", spec.sql(), order_sql.trim())
            .replace("  ", " ")
            .replace("( ", "("),
    }
}

/// Insertion permutation that puts plain-layout storage in the
/// identity-order window shape: symbol groups contiguous (NULL
/// group last, ids therefore non-decreasing), rows within a group
/// sorted by the window order key in the window direction.
fn identity_insertion(rows: &[WRow], case: &WinCase) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..rows.len()).collect();
    if case.partition {
        idx.sort_by(|&a, &b| {
            let ga = rows[a].sym.unwrap_or(usize::MAX);
            let gb = rows[b].sym.unwrap_or(usize::MAX);
            if ga != gb {
                return ga.cmp(&gb);
            }
            match &case.order {
                Some(spec) => {
                    let ord = key_cmp(spec.key(&rows[a]), spec.key(&rows[b]), spec);
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                None => {
                    let ord = rows[a].secs.cmp(&rows[b].secs);
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
            }
            a.cmp(&b)
        });
    } else if let Some(spec) = &case.order {
        idx.sort_by(|&a, &b| {
            let ord = key_cmp(spec.key(&rows[a]), spec.key(&rows[b]), spec);
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
            a.cmp(&b)
        });
    }
    idx
}

fn gen_window_rows(rng: &mut Rng, n: usize, nsyms: usize) -> Vec<WRow> {
    (0..n)
        .map(|i| {
            let sym = if nsyms == 0 || rng.chance(12) {
                None
            } else {
                Some(rng.below(nsyms as u64) as usize)
            };
            let secs = rng.below(24) as i64 * 137 + rng.below(4) as i64 * 15;
            let px_half = if rng.chance(18) {
                None
            } else {
                Some(rng.below(401) as i64 - 100)
            };
            let qty = if rng.chance(18) {
                None
            } else {
                Some(rng.below(60) as i64 - 10)
            };
            WRow {
                id: i as i64,
                sym,
                secs,
                px_half,
                qty,
            }
        })
        .collect()
}

fn window_spec_cycle() -> Vec<WinSpec> {
    use FB::*;
    vec![
        WinSpec::Lag {
            arg: Arg::Px,
            offset: 0,
            default: None,
        },
        WinSpec::Lag {
            arg: Arg::Px,
            offset: 1,
            default: None,
        },
        WinSpec::Lead {
            arg: Arg::Px,
            offset: 1,
            default: None,
        },
        WinSpec::Lag {
            arg: Arg::Px,
            offset: 3,
            default: None,
        },
        WinSpec::Lead {
            arg: Arg::Px,
            offset: 7,
            default: None,
        },
        WinSpec::Lag {
            arg: Arg::Px,
            offset: 100,
            default: None,
        },
        WinSpec::Lead {
            arg: Arg::Qty,
            offset: 2,
            default: None,
        },
        WinSpec::Lag {
            arg: Arg::Qty,
            offset: 2,
            default: Some(WinVal::L(Some(0))),
        },
        WinSpec::Lead {
            arg: Arg::Px,
            offset: 1,
            default: Some(WinVal::F(Some(-1.0))),
        },
        WinSpec::RowsAgg {
            kind: AggKind::AvgPx,
            start: Preceding(2),
            end: CurrentRow,
        },
        WinSpec::RowsAgg {
            kind: AggKind::SumPx,
            start: Preceding(1),
            end: Following(1),
        },
        WinSpec::RowsAgg {
            kind: AggKind::AvgPx,
            start: CurrentRow,
            end: UnboundedFollowing,
        },
        WinSpec::RowsAgg {
            kind: AggKind::SumPx,
            start: UnboundedPreceding,
            end: UnboundedFollowing,
        },
        WinSpec::RowsAgg {
            kind: AggKind::AvgPx,
            start: Following(2),
            end: Following(4),
        },
        WinSpec::RowsAgg {
            kind: AggKind::SumPx,
            start: Preceding(3),
            end: Preceding(1),
        },
        // A PRECEDING..PRECEDING frame whose end is before its start is
        // legal in PostgreSQL (it produces an empty frame) and must stay
        // accepted; the impossible FOLLOWING..PRECEDING form is now refused
        // by the planner and is covered in tests/sql_window_ext.rs.
        WinSpec::RowsAgg {
            kind: AggKind::AvgPx,
            start: Preceding(1),
            end: Preceding(3),
        },
        WinSpec::RowsAgg {
            kind: AggKind::SumQty,
            start: UnboundedPreceding,
            end: CurrentRow,
        },
        WinSpec::DefaultAgg {
            kind: AggKind::AvgPx,
        },
        WinSpec::DefaultAgg {
            kind: AggKind::SumPx,
        },
    ]
}

fn order_spec_cycle() -> Vec<Option<OrderSpec>> {
    vec![
        Some(OrderSpec {
            col: OrdCol::Ts,
            desc: false,
            nulls_first: None,
        }),
        Some(OrderSpec {
            col: OrdCol::Ts,
            desc: true,
            nulls_first: None,
        }),
        Some(OrderSpec {
            col: OrdCol::Qty,
            desc: false,
            nulls_first: Some(true),
        }),
        Some(OrderSpec {
            col: OrdCol::Qty,
            desc: true,
            nulls_first: Some(false),
        }),
        Some(OrderSpec {
            col: OrdCol::Px,
            desc: false,
            nulls_first: Some(false),
        }),
        Some(OrderSpec {
            col: OrdCol::Px,
            desc: true,
            nulls_first: Some(true),
        }),
        Some(OrderSpec {
            col: OrdCol::Qty,
            desc: false,
            nulls_first: None,
        }),
        None,
    ]
}

#[test]
fn window_identity_randomized_differential() {
    let specs = window_spec_cycle();
    let orders = order_spec_cycle();
    let layouts = [
        Layout::MemPlain,
        Layout::MemClustered,
        Layout::DiskPlain,
        Layout::DiskClustered,
    ];
    let sizes = [0usize, 1, 2, 3, 5, 9, 17, 40, 80];
    const CASES: usize = 192;
    for case in 0..CASES {
        let mut rng = Rng(0x51AB_3F19_7C2D_9E01 ^ (case as u64).wrapping_mul(0x9E37_79B9));
        let layout = layouts[case % 4];
        let n = sizes[rng.below(sizes.len() as u64) as usize];
        let nsyms = 1 + rng.below(4) as usize;
        let logical = gen_window_rows(&mut rng, n, nsyms);
        let win_case = WinCase {
            partition: case % 5 != 4,
            order: orders[case % orders.len()],
            spec: specs[case % specs.len()],
        };
        // Insertion shape: identity (grouped + ordered) on plain
        // layouts every other case; scrambled otherwise. Clustered
        // layouts reorder at seal either way (modelled storage).
        let mut insertion: Vec<usize> = if case % 2 == 0 {
            identity_insertion(&logical, &win_case)
        } else {
            (0..n).collect()
        };
        if case % 3 == 1 {
            rng.shuffle(&mut insertion);
        }
        let rows: Vec<WRow> = insertion.iter().map(|&i| logical[i].clone()).collect();

        let (where_sql, pred): (Option<&str>, RowPred) = match case % 7 {
            3 => (
                Some("qty >= 0"),
                Box::new(|r: &WRow| r.qty.is_some_and(|q| q >= 0)),
            ),
            5 => (
                Some("sym <> 'BBB'"),
                Box::new(|r: &WRow| r.sym.is_some_and(|s| s != 1)),
            ),
            _ => (None, Box::new(|_: &WRow| true)),
        };
        let ctx = format!(
            "case={case} layout={layout:?} n={n} partition={} order={:?} spec={:?} insert={insertion:?}",
            win_case.partition, win_case.order, win_case.spec
        );
        run_window_case(&rows, layout, &win_case, where_sql, &pred, &ctx);
    }
}

#[test]
fn window_identity_crafted_ties_nulls_and_direction() {
    // Hand-crafted rows with duplicate order keys, NULL order
    // keys, NULL symbols and singleton groups. Two insertion
    // shapes: identity (AAA group, BBB group, NULL group last;
    // ties in storage order) and fully scrambled.
    let mk =
        |id: i64, sym: Option<usize>, secs: i64, px_half: Option<i64>, qty: Option<i64>| WRow {
            id,
            sym,
            secs,
            px_half,
            qty,
        };
    // Logical rows; `id` is the stable identity used by ORDER BY id.
    let logical = vec![
        mk(0, Some(0), 100, Some(20), None),
        mk(1, Some(0), 100, Some(40), Some(5)),
        mk(2, Some(0), 200, None, Some(5)),
        mk(3, Some(0), 200, Some(10), Some(9)),
        mk(4, Some(0), 300, Some(30), None),
        mk(5, Some(1), 150, Some(200), Some(1)),
        mk(6, Some(1), 150, None, Some(1)),
        mk(7, Some(2), 50, Some(8), Some(3)), // singleton CCC
        mk(8, None, 120, Some(16), Some(7)),
        mk(9, None, 120, None, None),
        mk(10, None, 400, Some(24), Some(7)),
    ];
    let orders = order_spec_cycle();
    let specs = window_spec_cycle();
    for (oi, order) in orders.iter().enumerate() {
        for (si, spec) in specs.iter().enumerate() {
            if (oi + si) % 3 != 0 {
                continue; // keep runtime bounded; cycle covers all specs
            }
            let case = WinCase {
                partition: true,
                order: *order,
                spec: *spec,
            };
            // Identity insertion (AAA, BBB, CCC, NULL groups).
            let ident = identity_insertion(&logical, &case);
            let rows_ident: Vec<WRow> = ident.iter().map(|&i| logical[i].clone()).collect();
            run_window_case(
                &rows_ident,
                Layout::MemPlain,
                &case,
                None,
                &|_| true,
                &format!("crafted-ident oi={oi} si={si} order={order:?} spec={spec:?} rows={rows_ident:?}"),
            );
            // Same logical rows, scrambled insertion (fallback).
            let mut scr = vec![10usize, 3, 8, 0, 6, 1, 9, 4, 2, 7, 5];
            let mut rng = Rng(0xC0FFEE ^ ((oi * 31 + si) as u64));
            rng.shuffle(&mut scr);
            let rows_scr: Vec<WRow> = scr.iter().map(|&i| logical[i].clone()).collect();
            run_window_case(
                &rows_scr,
                Layout::MemPlain,
                &case,
                None,
                &|_| true,
                &format!(
                    "crafted-scr oi={oi} si={si} order={order:?} spec={spec:?} rows={rows_scr:?}"
                ),
            );
            // Clustered sealed (disk) over the scrambled insertion:
            // sealed storage is modelled explicitly.
            if si % 5 == 0 {
                run_window_case(
                    &rows_scr,
                    Layout::DiskClustered,
                    &case,
                    None,
                    &|_| true,
                    &format!("crafted-disk-clustered oi={oi} si={si} order={order:?} spec={spec:?} rows={rows_scr:?}"),
                );
            }
        }
    }
}

#[test]
fn window_empty_singleton_and_multi_window() {
    // Empty table in every layout flavour that can be created
    // empty (clustered unsealed / sealed-empty mem).
    for layout in [Layout::MemPlain, Layout::MemClustered, Layout::DiskPlain] {
        let case = WinCase {
            partition: true,
            order: Some(OrderSpec {
                col: OrdCol::Ts,
                desc: false,
                nulls_first: None,
            }),
            spec: WinSpec::Lag {
                arg: Arg::Px,
                offset: 1,
                default: None,
            },
        };
        run_window_case(
            &[],
            layout,
            &case,
            None,
            &|_| true,
            &format!("empty {layout:?}"),
        );
    }

    // Singleton groups: one row per symbol incl. NULL, plus a
    // two-row group. Lag/lead must be NULL (or default), frame
    // aggregates see only the single row.
    let rows = vec![
        WRow {
            id: 0,
            sym: Some(0),
            secs: 10,
            px_half: Some(4),
            qty: Some(1),
        },
        WRow {
            id: 1,
            sym: Some(1),
            secs: 20,
            px_half: None,
            qty: Some(2),
        },
        WRow {
            id: 2,
            sym: Some(2),
            secs: 30,
            px_half: Some(8),
            qty: None,
        },
        WRow {
            id: 3,
            sym: None,
            secs: 40,
            px_half: Some(12),
            qty: Some(4),
        },
        WRow {
            id: 4,
            sym: Some(0),
            secs: 50,
            px_half: Some(20),
            qty: Some(5),
        },
    ];
    for spec in [
        WinSpec::Lag {
            arg: Arg::Px,
            offset: 0,
            default: None,
        },
        WinSpec::Lag {
            arg: Arg::Px,
            offset: 1,
            default: None,
        },
        WinSpec::Lead {
            arg: Arg::Px,
            offset: 5,
            default: Some(WinVal::F(Some(0.0))),
        },
        WinSpec::RowsAgg {
            kind: AggKind::AvgPx,
            start: FB::Preceding(2),
            end: FB::Following(2),
        },
        WinSpec::RowsAgg {
            kind: AggKind::SumPx,
            start: FB::Following(1),
            end: FB::Following(3),
        },
    ] {
        let case = WinCase {
            partition: true,
            order: Some(OrderSpec {
                col: OrdCol::Ts,
                desc: false,
                nulls_first: None,
            }),
            spec,
        };
        let ident = identity_insertion(&rows, &case);
        let ins: Vec<WRow> = ident.iter().map(|&i| rows[i].clone()).collect();
        run_window_case(
            &ins,
            Layout::MemPlain,
            &case,
            None,
            &|_| true,
            "singleton mem",
        );
        run_window_case(
            &ins,
            Layout::DiskClustered,
            &case,
            None,
            &|_| true,
            "singleton disk-clustered",
        );
        // Whole-table (no partition) variants.
        let case_np = WinCase {
            partition: false,
            ..case
        };
        let ident_np = identity_insertion(&rows, &case_np);
        let ins_np: Vec<WRow> = ident_np.iter().map(|&i| rows[i].clone()).collect();
        run_window_case(
            &ins_np,
            Layout::MemPlain,
            &case_np,
            None,
            &|_| true,
            "singleton nopart",
        );
    }

    // Multiple window functions in one query (Q11 shape: lag + a
    // ROWS-frame avg over the same partition/order).
    let mut rng = Rng(0xBEEF);
    let logical = gen_window_rows(&mut rng, 30, 3);
    let case = WinCase {
        partition: true,
        order: Some(OrderSpec {
            col: OrdCol::Ts,
            desc: false,
            nulls_first: None,
        }),
        spec: WinSpec::Lag {
            arg: Arg::Px,
            offset: 1,
            default: None,
        },
    };
    let ident = identity_insertion(&logical, &case);
    let rows: Vec<WRow> = ident.iter().map(|&i| logical[i].clone()).collect();
    let storage = modelled_storage(&rows, Layout::MemPlain);
    let exp_lag = brute_window(&rows, &storage, &case);
    let case2 = WinCase {
        spec: WinSpec::RowsAgg {
            kind: AggKind::AvgPx,
            start: FB::Preceding(2),
            end: FB::CurrentRow,
        },
        ..case
    };
    let exp_avg = brute_window(&rows, &storage, &case2);
    let case3 = WinCase {
        spec: WinSpec::Lead {
            arg: Arg::Px,
            offset: 2,
            default: None,
        },
        ..case
    };
    let exp_lead = brute_window(&rows, &storage, &case3);

    let te = make_engine(Layout::MemPlain);
    create_w(&te.engine, Layout::MemPlain);
    insert_w(&te.engine, &rows);
    let rs = ok(
        &te.engine,
        "SELECT id, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS a, \
         avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS b, \
         lead(px, 2) OVER (PARTITION BY sym ORDER BY ts) AS c \
         FROM w ORDER BY id",
    );
    let ids = long_col(&rs, 0);
    let a = float_col(&rs, 1);
    let b = float_col(&rs, 2);
    let c = float_col(&rs, 3);
    assert_eq!(ids.len(), exp_lag.len());
    for i in 0..ids.len() {
        assert_eq!(ids[i], Some(exp_lag[i].0));
        assert_eq!(
            a[i],
            match exp_lag[i].3 {
                WinVal::F(v) => v,
                _ => unreachable!(),
            },
            "lag row {i}"
        );
        assert_eq!(
            b[i],
            match exp_avg[i].3 {
                WinVal::F(v) => v,
                _ => unreachable!(),
            },
            "avg row {i}"
        );
        assert_eq!(
            c[i],
            match exp_lead[i].3 {
                WinVal::F(v) => v,
                _ => unreachable!(),
            },
            "lead row {i}"
        );
    }
}

#[test]
fn window_huge_offsets_do_not_wrap() {
    // Offsets at/above i64::MAX must behave as "always out of
    // range" (NULL / default), for lag, lead and frame bounds —
    // never wrap to a negative offset or overflow.
    let rows = vec![
        WRow {
            id: 0,
            sym: Some(0),
            secs: 10,
            px_half: Some(4),
            qty: Some(1),
        },
        WRow {
            id: 1,
            sym: Some(0),
            secs: 20,
            px_half: Some(6),
            qty: Some(2),
        },
        WRow {
            id: 2,
            sym: Some(0),
            secs: 30,
            px_half: Some(8),
            qty: Some(3),
        },
    ];
    let huge = 1u64 << 63;
    for spec in [
        WinSpec::Lag {
            arg: Arg::Px,
            offset: huge,
            default: None,
        },
        WinSpec::Lag {
            arg: Arg::Px,
            offset: u64::MAX,
            default: Some(WinVal::F(Some(-9.0))),
        },
        WinSpec::Lead {
            arg: Arg::Px,
            offset: huge,
            default: None,
        },
        WinSpec::Lead {
            arg: Arg::Px,
            offset: u64::MAX,
            default: None,
        },
        WinSpec::RowsAgg {
            kind: AggKind::AvgPx,
            start: FB::Preceding(huge),
            end: FB::CurrentRow,
        },
        WinSpec::RowsAgg {
            kind: AggKind::SumPx,
            start: FB::CurrentRow,
            end: FB::Following(huge),
        },
        WinSpec::RowsAgg {
            kind: AggKind::AvgPx,
            start: FB::Following(huge),
            end: FB::UnboundedFollowing,
        },
    ] {
        let case = WinCase {
            partition: true,
            order: Some(OrderSpec {
                col: OrdCol::Ts,
                desc: false,
                nulls_first: None,
            }),
            spec,
        };
        // Unpartitioned + partitioned, identity-shaped storage so
        // the identity fast path is the code under test; the
        // scrambled shape covers the generic typed path.
        run_window_case(
            &rows,
            Layout::MemPlain,
            &case,
            None,
            &|_| true,
            "huge ident",
        );
        let case_np = WinCase {
            partition: false,
            ..case
        };
        run_window_case(
            &rows,
            Layout::MemPlain,
            &case_np,
            None,
            &|_| true,
            "huge ident nopart",
        );
        let mut scr = rows.clone();
        scr.reverse();
        run_window_case(
            &scr,
            Layout::MemPlain,
            &case,
            None,
            &|_| true,
            "huge scrambled",
        );
    }
}

// ---------------------------------------------------------------------
// LIMIT / OFFSET prefix conversion
// ---------------------------------------------------------------------

#[test]
fn limit_offset_prefix_differential() {
    // Build a window query whose output goes through
    // run_plan_over_relation -> try_plain_relation_result with
    // rows already in ORDER BY id order: the LIMIT prefix
    // conversion is the code under test. Brute force: full
    // expected window result, then the OFFSET/LIMIT slice.
    let mut rng = Rng(0x1177);
    let logical = gen_window_rows(&mut rng, 48, 3);
    let case = WinCase {
        partition: true,
        order: Some(OrderSpec {
            col: OrdCol::Ts,
            desc: false,
            nulls_first: None,
        }),
        spec: WinSpec::Lag {
            arg: Arg::Px,
            offset: 1,
            default: None,
        },
    };
    let ident = identity_insertion(&logical, &case);
    let mut rows: Vec<WRow> = ident.iter().map(|&i| logical[i].clone()).collect();
    // id := storage position so ORDER BY id is the identity order.
    for (pos, r) in rows.iter_mut().enumerate() {
        r.id = pos as i64;
    }
    let storage = modelled_storage(&rows, Layout::MemPlain);
    let full = brute_window(&rows, &storage, &case);

    let te = make_engine(Layout::MemPlain);
    create_w(&te.engine, Layout::MemPlain);
    insert_w(&te.engine, &rows);

    let combos: Vec<(Option<usize>, usize)> = vec![
        (Some(0), 0),
        (Some(0), 5),
        (Some(0), 48),
        (Some(0), 1000),
        (Some(1), 0),
        (Some(3), 2),
        (Some(10), 0),
        (Some(5), 47),
        (Some(5), 48),
        (Some(5), 1000),
        (Some(1000), 0),
        (Some(1000), 40),
        (Some(usize::MAX), 0),
        (Some(usize::MAX), 10),
        (Some(5), usize::MAX),
        (Some(usize::MAX), usize::MAX),
        (None, 0),
        (None, 7),
        (None, 48),
        (None, usize::MAX),
    ];
    for (limit, offset) in combos {
        let limit_sql = match limit {
            Some(l) => format!("LIMIT {l} "),
            None => String::new(),
        };
        let sql = format!(
            "SELECT id, sym, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS w \
             FROM w ORDER BY id {limit_sql}OFFSET {offset}"
        );
        let rs = match te.engine.execute(&sql) {
            Ok(QueryResult::Rows(rs)) => rs,
            Ok(other) => panic!("expected rows for {sql}, got {other:?}"),
            Err(e) => panic!("limit/offset query failed: {sql}\nerror: {e}"),
        };
        let skip = offset.min(full.len());
        let take_n = match limit {
            Some(l) => l.min(full.len() - skip),
            None => full.len() - skip,
        };
        let expected = &full[skip..skip + take_n];
        let got_id = long_col(&rs, 0);
        let got_sym = text_col(&rs, 1);
        let got_px = float_col(&rs, 2);
        let got_w = float_col(&rs, 3);
        assert_eq!(
            got_id.len(),
            expected.len(),
            "len mismatch limit={limit:?} offset={offset} sql={sql}"
        );
        for (i, exp) in expected.iter().enumerate() {
            assert_eq!(
                got_id[i],
                Some(exp.0),
                "limit={limit:?} offset={offset} row {i}"
            );
            assert_eq!(got_sym[i], exp.1, "limit={limit:?} offset={offset} row {i}");
            assert_eq!(got_px[i], exp.2, "limit={limit:?} offset={offset} row {i}");
            assert_eq!(
                got_w[i],
                match exp.3 {
                    WinVal::F(v) => v,
                    _ => unreachable!(),
                },
                "limit={limit:?} offset={offset} row {i}"
            );
        }
    }

    // Control: ORDER BY id DESC (declines the identity check in
    // try_plain_relation_result) with the same slice grid.
    let mut desc_full = full.clone();
    desc_full.reverse();
    for (limit, offset) in [
        (Some(3usize), 2usize),
        (Some(0), 4),
        (Some(100), 45),
        (Some(5), 1000),
    ] {
        let sql = format!(
            "SELECT id, sym, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS w \
             FROM w ORDER BY id DESC LIMIT {} OFFSET {}",
            limit.unwrap(),
            offset
        );
        let rs = ok(&te.engine, &sql);
        let skip = offset.min(desc_full.len());
        let take_n = limit.unwrap().min(desc_full.len() - skip);
        let expected = &desc_full[skip..skip + take_n];
        assert_eq!(
            long_col(&rs, 0).len(),
            expected.len(),
            "desc len limit={limit:?} offset={offset}"
        );
        for (i, exp) in expected.iter().enumerate() {
            assert_eq!(
                long_col(&rs, 0)[i],
                Some(exp.0),
                "desc limit={limit:?} offset={offset} row {i}"
            );
            assert_eq!(
                float_col(&rs, 3)[i],
                match exp.3 {
                    WinVal::F(v) => v,
                    _ => unreachable!(),
                },
                "desc limit={limit:?} offset={offset} row {i}"
            );
        }
    }

    // Plain (non-window) LIMIT/OFFSET over disk clustered + plain
    // layouts, ordered by the unique id (brute slice of id order).
    for layout in [
        Layout::DiskPlain,
        Layout::DiskClustered,
        Layout::MemClustered,
    ] {
        let te2 = make_engine(layout);
        create_w(&te2.engine, layout);
        insert_w(&te2.engine, &rows);
        if layout.clustered() {
            ok(&te2.engine, "SEAL TABLE w");
        }
        let mut by_id: Vec<&WRow> = rows.iter().collect();
        by_id.sort_by_key(|r| r.id);
        for (limit, offset) in [
            (0usize, 0usize),
            (3, 2),
            (10, 0),
            (5, 48),
            (usize::MAX, 3),
            (7, usize::MAX),
        ] {
            let sql =
                format!("SELECT id, sym, px FROM w ORDER BY id LIMIT {limit} OFFSET {offset}");
            let rs = ok(&te2.engine, &sql);
            let skip = offset.min(by_id.len());
            let take_n = limit.min(by_id.len() - skip);
            assert_eq!(
                long_col(&rs, 0).len(),
                take_n,
                "{layout:?} limit={limit} offset={offset}"
            );
            for (i, r) in by_id[skip..skip + take_n].iter().enumerate() {
                assert_eq!(
                    long_col(&rs, 0)[i],
                    Some(r.id),
                    "{layout:?} limit={limit} offset={offset} row {i}"
                );
                assert_eq!(text_col(&rs, 1)[i], r.sym_text(), "{layout:?} row {i}");
                assert_eq!(float_col(&rs, 2)[i], r.px(), "{layout:?} row {i}");
            }
        }
    }
}

// ---------------------------------------------------------------------
// Parallel symbol materialisation (>= 32_768 rows)
// ---------------------------------------------------------------------

fn big_sym_pattern(i: usize) -> Option<usize> {
    // Blocks of 613 over 7 slots; explicit overrides around the
    // parallel chunk boundaries for len=32768 (chunk_len 4096)
    // and len=40000 (chunk_len 5000): a run crossing a boundary
    // and a change exactly at a boundary.
    let mut s = match (i / 613) % 7 {
        0 => Some(0),
        1 => Some(1),
        2 => None,
        3 => Some(2),
        4 => Some(1),
        5 => Some(3),
        _ => None,
    };
    if i % 4096 == 4095 || i % 4096 == 4096 {
        s = Some(2);
    }
    if i % 5000 == 4999 {
        s = None;
    }
    if i.is_multiple_of(5000) && i >= 5000 {
        s = Some(3);
    }
    if i % 8192 >= 8190 && i % 8192 <= 8193 {
        s = Some(0);
    }
    s
}

#[test]
fn parallel_symbol_materialisation_threshold() {
    for &n in &[32_767usize, 32_768, 32_769, 40_000] {
        let te = make_engine(Layout::MemPlain);
        ok(
            &te.engine,
            "CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG)",
        );
        let mut expected_syms: Vec<Option<String>> = Vec::with_capacity(n);
        let mut batch: Vec<String> = Vec::new();
        for i in 0..n {
            let sym = big_sym_pattern(i);
            expected_syms.push(sym.map(|s| SYMBOLS[s].to_string()));
            let sym_sql = match sym {
                Some(s) => format!("'{}'", SYMBOLS[s]),
                None => "NULL".to_string(),
            };
            let px = (i % 89) as f64 / 2.0;
            batch.push(format!(
                "('{}', {sym_sql}, {px:.1}, {}, {i})",
                fmt_ts(1, (i % 86_400) as i64),
                i % 7
            ));
            if batch.len() == 2_000 || i + 1 == n {
                ok(
                    &te.engine,
                    &format!("INSERT INTO big VALUES {}", batch.join(", ")),
                );
                batch.clear();
            }
        }
        // Full materialisation (parallel branch for n >= 32_768
        // in a single 262_144-row chunk).
        let rs = ok(&te.engine, "SELECT id, sym FROM big ORDER BY id");
        let ids = long_col(&rs, 0);
        let syms = text_col(&rs, 1);
        assert_eq!(ids.len(), n, "n={n}");
        assert_eq!(syms, expected_syms, "full sym column mismatch n={n}");
        for (i, id) in ids.iter().enumerate().take(5) {
            assert_eq!(*id, Some(i as i64), "n={n} row {i}");
        }
        assert_eq!(ids[n - 1], Some((n - 1) as i64), "n={n} last id");

        // Repeat: parallel collect must be order-stable.
        let rs2 = ok(&te.engine, "SELECT id, sym FROM big ORDER BY id");
        assert_eq!(text_col(&rs2, 1), expected_syms, "repeat mismatch n={n}");

        if n == 40_000 {
            // Window route + LIMIT prefix > threshold: converts
            // the symbol prefix through try_plain_relation_result.
            // Insertion is grouped by the pattern blocks, not by
            // symbol, so identity window declines, but the result
            // conversion of the prefix still runs in parallel.
            let sql = "SELECT id, sym, lag(px) OVER (ORDER BY id) AS w FROM big \
                       ORDER BY id LIMIT 35100 OFFSET 100";
            let rs3 = ok(&te.engine, sql);
            let syms3 = text_col(&rs3, 1);
            assert_eq!(syms3.len(), 35_100, "prefix len");
            assert_eq!(
                syms3.as_slice(),
                &expected_syms[100..100 + 35_100],
                "prefix syms mismatch"
            );
            let w = float_col(&rs3, 2);
            // lag over ORDER BY id (unique, known): row at
            // position p (id=p) has w = px of id p-1.
            for p in [100usize, 101, 5000, 35_099] {
                let idx = p - 100;
                let exp = if p == 0 {
                    None
                } else {
                    Some(((p - 1) % 89) as f64 / 2.0)
                };
                assert_eq!(w[idx], exp, "window prefix lag at id {p}");
            }
            assert_eq!(
                w[0],
                Some(((99 % 89) as f64) / 2.0),
                "first kept lag is px of id 99"
            );
        }
    }
}

// ---------------------------------------------------------------------
// ASOF (borrowed right timestamps, disk esp.)
// ---------------------------------------------------------------------

#[derive(Clone, Debug)]
struct ARow {
    sym: Option<usize>,
    day: u32,
    secs: i64,
    bid_half: Option<i64>,
}

impl ARow {
    fn bid(&self) -> Option<f64> {
        self.bid_half.map(|h| h as f64 / 2.0)
    }
    fn global(&self) -> i64 {
        global_secs(self.day, self.secs)
    }
    fn sql_r(&self) -> String {
        let sym = match self.sym {
            Some(s) => format!("'{}'", SYMBOLS[s]),
            None => "NULL".to_string(),
        };
        let bid = match self.bid_half {
            Some(h) => format!("{:.1}", h as f64 / 2.0),
            None => "NULL".to_string(),
        };
        format!("('{}', {sym}, {bid})", fmt_ts(self.day, self.secs))
    }
}

#[derive(Clone, Debug)]
struct LRow {
    id: i64,
    sym: Option<usize>,
    day: u32,
    secs: i64,
}

impl LRow {
    fn global(&self) -> i64 {
        global_secs(self.day, self.secs)
    }
    fn sql(&self) -> String {
        let sym = match self.sym {
            Some(s) => format!("'{}'", SYMBOLS[s]),
            None => "NULL".to_string(),
        };
        format!(
            "('{}', {sym}, {}, {})",
            fmt_ts(self.day, self.secs),
            self.id,
            self.id
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum AsofLayout {
    MemPlainSorted,
    MemPlainScrambled,
    MemClustered,
    DiskPlainSorted,
    DiskPlainScrambled,
    DiskClustered,
}

impl AsofLayout {
    fn disk(self) -> bool {
        matches!(
            self,
            AsofLayout::DiskPlainSorted
                | AsofLayout::DiskPlainScrambled
                | AsofLayout::DiskClustered
        )
    }
    fn clustered(self) -> bool {
        matches!(self, AsofLayout::MemClustered | AsofLayout::DiskClustered)
    }
    /// Whether try_asof_direct is expected to accept the shape
    /// (sorted whole partitions, or sealed parted slices).
    fn direct_expected(self) -> bool {
        !matches!(
            self,
            AsofLayout::MemPlainScrambled | AsofLayout::DiskPlainScrambled
        )
    }
}

/// (left id, left sym, matched right global secs, matched bid)
type AsofExp = (i64, Option<String>, Option<i64>, Option<f64>);
/// Hashable encoding of an `AsofExp` (bid by bit pattern).
type AsofEnc = (i64, Option<String>, Option<i64>, Option<u64>);

fn brute_asof(
    left: &[LRow],
    right: &[ARow],
    strict: bool,
    tolerance_secs: Option<i64>,
) -> Vec<AsofExp> {
    // (left id, left sym, matched right global secs, matched bid)
    let mut out = Vec::new();
    for l in left {
        let mut best: Option<&ARow> = None;
        if let Some(ls) = l.sym {
            for r in right {
                if r.sym != Some(ls) {
                    continue;
                }
                let rg = r.global();
                let lg = l.global();
                let ok_bound = if strict { rg < lg } else { rg <= lg };
                if !ok_bound {
                    continue;
                }
                if let Some(tol) = tolerance_secs {
                    if lg - rg > tol {
                        continue;
                    }
                }
                match best {
                    None => best = Some(r),
                    Some(b) if rg > b.global() => best = Some(r),
                    _ => {}
                }
            }
        }
        out.push((
            l.id,
            l.sym.map(|s| SYMBOLS[s].to_string()),
            best.map(|r| r.global()),
            best.and_then(|r| r.bid()),
        ));
    }
    out.sort_by_key(|t| t.0);
    out
}

fn asof_sql(strict: bool, tolerance_secs: Option<i64>) -> String {
    let on = if strict {
        "(t.sym = q.sym AND q.ts < t.ts)"
    } else {
        "(t.sym = q.sym)"
    };
    let tol = match tolerance_secs {
        Some(t) => format!(" TOLERANCE {t}s"),
        None => String::new(),
    };
    format!("SELECT t.id, t.sym, q.ts, q.bid FROM l t ASOF JOIN r q ON {on}{tol} ORDER BY t.id")
}

fn run_asof_case(
    left: &[LRow],
    right_insertion: &[ARow],
    layout: AsofLayout,
    strict: bool,
    tolerance_secs: Option<i64>,
    ctx: &str,
) {
    let te = if layout.disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open(dir.path()).expect("open");
        TestEngine {
            engine,
            _dir: Some(dir),
        }
    } else {
        make_engine(Layout::MemPlain)
    };
    let eng = &te.engine;
    ok(
        eng,
        "CREATE TABLE l (ts TIMESTAMP, sym SYMBOL, px DOUBLE, id LONG)",
    );
    let rcluster = if layout.clustered() {
        " CLUSTER BY (sym)"
    } else {
        ""
    };
    ok(
        eng,
        &format!("CREATE TABLE r (ts TIMESTAMP, sym SYMBOL, bid DOUBLE){rcluster}"),
    );
    if !left.is_empty() {
        let vals: Vec<String> = left.iter().map(|r| r.sql()).collect();
        ok(eng, &format!("INSERT INTO l VALUES {}", vals.join(", ")));
    }
    if !right_insertion.is_empty() {
        let vals: Vec<String> = right_insertion.iter().map(|r| r.sql_r()).collect();
        // chunk inserts to bound statement size
        for chunk in vals.chunks(500) {
            ok(eng, &format!("INSERT INTO r VALUES {}", chunk.join(", ")));
        }
    }
    if layout.clustered() && !right_insertion.is_empty() {
        ok(eng, "SEAL TABLE r");
    }

    let expected = brute_asof(left, right_insertion, strict, tolerance_secs);
    let sql = asof_sql(strict, tolerance_secs);
    let (rs, stats) = ok_stats(eng, &sql);
    if !left.is_empty() {
        if layout.direct_expected() {
            assert_eq!(
                stats.materialised_join_rows, 0,
                "expected ASOF direct path ctx={ctx} layout={layout:?} sql={sql}"
            );
        } else {
            assert!(
                stats.materialised_join_rows > 0,
                "expected ASOF materialising fallback ctx={ctx} layout={layout:?} sql={sql} stats={stats:?}"
            );
        }
    }
    // q.ts is a Timestamp result column holding ns; convert the
    // expected global seconds to ns via day arithmetic: compare
    // by formatting back through global_secs of the ns value is
    // awkward, so compare ns directly using days-from-civil for
    // 2026-01-{day}: epoch ns = (days_from_civil(2026,1,day))*86400e9 + secs*1e9.
    // Simpler: check bid + presence, and reconstruct (day,secs)
    // from ns with civil_from_days semantics replicated here.
    let got_id = long_col(&rs, 0);
    let got_sym = text_col(&rs, 1);
    let got_rts = ts_col(&rs, 2);
    let got_bid = float_col(&rs, 3);
    assert_eq!(got_id.len(), expected.len(), "asof len ctx={ctx} sql={sql}");
    for (i, exp) in expected.iter().enumerate() {
        assert_eq!(
            got_id[i],
            Some(exp.0),
            "asof id ctx={ctx} row {i} sql={sql}"
        );
        assert_eq!(got_sym[i], exp.1, "asof sym ctx={ctx} row {i} sql={sql}");
        match exp.2 {
            None => assert_eq!(
                got_rts[i], None,
                "asof no-match ts ctx={ctx} row {i} sql={sql}"
            ),
            Some(gsecs) => {
                let ns =
                    got_rts[i].unwrap_or_else(|| panic!("asof matched ts NULL ctx={ctx} row {i}"));
                assert_eq!(
                    ns_to_global_secs(ns),
                    gsecs,
                    "asof matched ts ctx={ctx} row {i} sql={sql}"
                );
            }
        }
        assert_eq!(got_bid[i], exp.3, "asof bid ctx={ctx} row {i} sql={sql}");
    }

    // Aggregate ASOF variant over the same data (streaming agg
    // path is a different kernel; still must agree with brute).
    let agg_sql = format!(
        "SELECT count(*), count(q.bid), sum(q.bid) FROM l t ASOF JOIN r q ON {}{tol}",
        if strict {
            "(t.sym = q.sym AND q.ts < t.ts)"
        } else {
            "(t.sym = q.sym)"
        },
        tol = match tolerance_secs {
            Some(t) => format!(" TOLERANCE {t}s"),
            None => String::new(),
        }
    );
    let rs2 = ok(eng, &agg_sql);
    let exp_count = expected.len() as i64;
    let exp_bid_count = expected.iter().filter(|e| e.3.is_some()).count() as i64;
    let exp_sum: Option<f64> = if exp_bid_count == 0 {
        None
    } else {
        Some(expected.iter().filter_map(|e| e.3).sum())
    };
    assert_eq!(
        long_col(&rs2, 0),
        vec![Some(exp_count)],
        "asof agg count ctx={ctx} sql={agg_sql}"
    );
    assert_eq!(
        long_col(&rs2, 1),
        vec![Some(exp_bid_count)],
        "asof agg count(bid) ctx={ctx}"
    );
    assert_eq!(float_col(&rs2, 2), vec![exp_sum], "asof agg sum ctx={ctx}");
}

/// Convert epoch ns (civil UTC) back to `day*86400+secs` for
/// January 2026 days, using Howard Hinnant's algorithm.
fn ns_to_global_secs(ns: i64) -> i64 {
    let days = ns.div_euclid(86_400_000_000_000);
    let secs_of_day = ns.rem_euclid(86_400_000_000_000) / 1_000_000_000;
    // days_from_civil(2026,1,1)
    let z = days - days_from_civil(2026, 1, 1);
    (z + 1) * 86_400 + secs_of_day
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn gen_asof_data(
    rng: &mut Rng,
    n_left: usize,
    n_right: usize,
    nsyms: usize,
) -> (Vec<LRow>, Vec<ARow>) {
    // Right timestamps globally unique (hence unique per symbol),
    // spread over two January days.
    let mut right: Vec<ARow> = Vec::new();
    let mut used: HashSet<i64> = HashSet::new();
    for i in 0..n_right {
        let mut day = 1u32;
        let mut secs = (i as i64 * 7919 + 13) % 80_000;
        while used.contains(&global_secs(day, secs)) {
            secs += 1;
            if secs >= 86_400 {
                secs = 0;
                day += 1;
            }
        }
        used.insert(global_secs(day, secs));
        let sym = if rng.chance(10) {
            None
        } else {
            Some(rng.below(nsyms as u64) as usize)
        };
        let bid_half = if rng.chance(15) {
            None
        } else {
            Some(rng.below(300) as i64)
        };
        right.push(ARow {
            sym,
            day,
            secs,
            bid_half,
        });
    }
    let mut left: Vec<LRow> = Vec::new();
    for i in 0..n_left {
        let sym = if rng.chance(12) {
            None
        } else {
            Some(rng.below(nsyms as u64) as usize)
        };
        // Half the time, land exactly on a right timestamp
        // (strict vs non-strict boundary), else random.
        let (day, secs) = if !right.is_empty() && rng.chance(50) {
            let r = &right[rng.below(right.len() as u64) as usize];
            (r.day, r.secs)
        } else {
            (1 + rng.below(2) as u32, rng.below(80_000) as i64)
        };
        left.push(LRow {
            id: i as i64,
            sym,
            day,
            secs,
        });
    }
    (left, right)
}

#[test]
fn asof_differential_layouts() {
    let layouts = [
        AsofLayout::MemPlainSorted,
        AsofLayout::MemPlainScrambled,
        AsofLayout::MemClustered,
        AsofLayout::DiskPlainSorted,
        AsofLayout::DiskPlainScrambled,
        AsofLayout::DiskClustered,
    ];
    for case in 0..36usize {
        let mut rng = Rng(0xA50F_1234 ^ (case as u64).wrapping_mul(0xBF58_476D));
        let layout = layouts[case % layouts.len()];
        let nsyms = 1 + rng.below(4) as usize;
        let n_left = [0usize, 1, 5, 30][rng.below(4) as usize];
        let n_right = [0usize, 1, 7, 40][rng.below(4) as usize];
        let (left, right_logical) = gen_asof_data(&mut rng, n_left, n_right, nsyms);
        // Insertion shape for the right side.
        let mut insertion: Vec<usize> = (0..right_logical.len()).collect();
        match layout {
            AsofLayout::MemPlainSorted | AsofLayout::DiskPlainSorted => {
                insertion.sort_by_key(|&i| right_logical[i].global());
            }
            AsofLayout::MemPlainScrambled | AsofLayout::DiskPlainScrambled => {
                rng.shuffle(&mut insertion);
            }
            _ => {
                rng.shuffle(&mut insertion);
            }
        }
        let right: Vec<ARow> = insertion
            .iter()
            .map(|&i| right_logical[i].clone())
            .collect();
        let strict = case % 3 == 1;
        let tolerance = match case % 4 {
            0 => None,
            1 => Some(30),
            2 => Some(3_600),
            _ => Some(90_000),
        };
        // Scrambled-shape assertions about the direct path need
        // at least one right row to decline on (empty right
        // partitions are trivially direct); n_right==0 cases run
        // the result comparison only in that layout. The run
        // helper asserts materialised>0 for scrambled layouts, so
        // substitute a sorted insertion when n_right == 0.
        let layout_eff = if n_right <= 2 {
            match layout {
                AsofLayout::MemPlainScrambled => AsofLayout::MemPlainSorted,
                AsofLayout::DiskPlainScrambled => AsofLayout::DiskPlainSorted,
                other => other,
            }
        } else {
            layout
        };
        run_asof_case(
            &left,
            &right,
            layout_eff,
            strict,
            tolerance,
            &format!("case={case} layout={layout_eff:?} strict={strict} tol={tolerance:?} left={left:?} right={right:?}"),
        );
    }

    // Empty-left and empty-right corners on the disk direct path.
    let (left, right) = gen_asof_data(&mut Rng(7), 5, 0, 2);
    run_asof_case(
        &left,
        &right,
        AsofLayout::DiskPlainSorted,
        false,
        None,
        "empty right",
    );
    let (left0, right0) = gen_asof_data(&mut Rng(8), 0, 5, 2);
    let mut sorted_r = right0.clone();
    sorted_r.sort_by_key(|r| r.global());
    run_asof_case(
        &left0,
        &sorted_r,
        AsofLayout::DiskPlainSorted,
        false,
        None,
        "empty left",
    );
}

#[test]
fn asof_disk_concurrent_appends_snapshot_consistent() {
    // Right table on disk, plain layout, appends one row at a
    // time with strictly increasing timestamps from a writer
    // thread while the main thread runs ASOF row queries. Each
    // result must equal the brute-force ASOF over *some* prefix
    // of the append sequence (the snapshot the query took) —
    // a torn snapshot (ts column ahead of the group index, or
    // vice versa) matches no prefix and fails. After the writer
    // finishes, the result must equal the full-data brute force
    // and must have taken the direct (borrowed-ts) path.
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    ok(
        &engine,
        "CREATE TABLE l (ts TIMESTAMP, sym SYMBOL, px DOUBLE, id LONG)",
    );
    ok(
        &engine,
        "CREATE TABLE r (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)",
    );

    let mut right_all: Vec<ARow> = Vec::new();
    // Initial right rows, ascending.
    for i in 0..16i64 {
        right_all.push(ARow {
            sym: Some((i % 3) as usize),
            day: 1,
            secs: 100 + i * 500,
            bid_half: Some(i * 2),
        });
    }
    // Appended rows, ascending, continuing the same seconds ladder.
    let mut appended: Vec<ARow> = Vec::new();
    for i in 0..60i64 {
        appended.push(ARow {
            sym: Some(((i + 1) % 3) as usize),
            day: 1,
            secs: 100 + (16 + i) * 500,
            bid_half: if i % 11 == 0 { None } else { Some(100 + i) },
        });
    }
    right_all.extend(appended.iter().cloned());

    // Left rows spread over the whole ladder, some exactly on
    // right timestamps, some NULL-symbol.
    let mut left: Vec<LRow> = Vec::new();
    for i in 0..48i64 {
        let sym = if i % 7 == 0 {
            None
        } else {
            Some((i % 3) as usize)
        };
        left.push(LRow {
            id: i,
            sym,
            day: 1,
            secs: 90 + (i * 613) % 38_000,
        });
    }
    {
        let vals: Vec<String> = left.iter().map(|r| r.sql()).collect();
        ok(
            &engine,
            &format!("INSERT INTO l VALUES {}", vals.join(", ")),
        );
        let init: Vec<String> = right_all[..16].iter().map(|r| r.sql_r()).collect();
        ok(
            &engine,
            &format!("INSERT INTO r VALUES {}", init.join(", ")),
        );
    }

    // Precompute the expected result for every append prefix.
    let encode = |expected: &[AsofExp]| {
        expected
            .iter()
            .map(|(id, sym, gsecs, bid)| (*id, sym.clone(), *gsecs, bid.map(|b| b.to_bits())))
            .collect::<Vec<_>>()
    };
    let mut prefix_set: HashSet<Vec<AsofEnc>> = HashSet::new();
    for k in 16..=right_all.len() {
        let exp = brute_asof(&left, &right_all[..k], false, None);
        prefix_set.insert(encode(&exp));
    }

    let done = Arc::new(AtomicBool::new(false));
    let writer = {
        let engine = Arc::clone(&engine);
        let done = Arc::clone(&done);
        let appended = appended.clone();
        std::thread::spawn(move || {
            for r in &appended {
                engine
                    .execute(&format!("INSERT INTO r VALUES {}", r.sql_r()))
                    .expect("concurrent append");
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            done.store(true, AtomicOrdering::SeqCst);
        })
    };

    let sql = asof_sql(false, None);
    let mut iterations = 0usize;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        // Tolerate a transient snapshot error under concurrent
        // flush by retrying the same query a few times; a wrong
        // (non-prefix) result is never tolerated.
        let mut rs_opt = None;
        for _ in 0..5 {
            match engine.execute(&sql) {
                Ok(QueryResult::Rows(rs)) => {
                    rs_opt = Some(rs);
                    break;
                }
                Ok(other) => panic!("unexpected ASOF result {other:?}"),
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(2)),
            }
        }
        let rs =
            rs_opt.unwrap_or_else(|| panic!("ASOF query kept failing under concurrent appends"));
        let got_id = long_col(&rs, 0);
        let got_sym = text_col(&rs, 1);
        let got_rts = ts_col(&rs, 2);
        let got_bid = float_col(&rs, 3);
        let encoded: Vec<AsofEnc> = (0..got_id.len())
            .map(|i| {
                (
                    got_id[i].unwrap(),
                    got_sym[i].clone(),
                    got_rts[i].map(ns_to_global_secs),
                    got_bid[i].map(|b| b.to_bits()),
                )
            })
            .collect();
        assert!(
            prefix_set.contains(&encoded),
            "ASOF result matches no append-prefix snapshot (torn read?): \
             first rows={:?} iterations={iterations}",
            &encoded[..encoded.len().min(4)]
        );
        iterations += 1;
        if done.load(AtomicOrdering::SeqCst) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "concurrent ASOF loop did not observe writer completion"
        );
    }
    writer.join().expect("writer thread");
    assert!(iterations >= 1);

    // Final state: exact full brute force, direct path.
    let expected_full = brute_asof(&left, &right_all, false, None);
    let (rs, stats) = ok_stats(&engine, &sql);
    assert_eq!(
        stats.materialised_join_rows, 0,
        "final ASOF must take the direct borrowed-ts path"
    );
    let got_bid = float_col(&rs, 3);
    assert_eq!(got_bid.len(), expected_full.len());
    for (i, exp) in expected_full.iter().enumerate() {
        assert_eq!(got_bid[i], exp.3, "final asof bid row {i}");
        assert_eq!(long_col(&rs, 0)[i], Some(exp.0), "final asof id row {i}");
    }
}

/// Deterministic (thread-free) version of the torn-read hazard: a
/// physical-but-unpublished tail on the ASOF right table, created
/// the way a failed replicated Batch leaves one — the first Append
/// lands physically, a later entry fails, and the record's publish
/// is dropped. The direct ASOF path must still answer from the
/// visible prefix only: the snapshot's grouped index must not hand
/// it positions beyond the snapshot watermark (the template cache
/// is refreshed/extended over the physical tail by the snapshot
/// acquisition itself, so a cache hit keyed on the template would
/// leak the tail into the match).
#[test]
fn asof_disk_unpublished_tail_invisible_to_direct_path() {
    use esuyo_tsdb::{ColumnData, Date, LogRecord, RecordKind};

    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    ok(
        &engine,
        "CREATE TABLE l (ts TIMESTAMP, sym SYMBOL, px DOUBLE, id LONG)",
    );
    ok(
        &engine,
        "CREATE TABLE r (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)",
    );

    let left: Vec<LRow> = vec![
        LRow {
            id: 0,
            sym: Some(0),
            day: 1,
            secs: 10_000,
        },
        LRow {
            id: 1,
            sym: Some(1),
            day: 1,
            secs: 10_000,
        },
        LRow {
            id: 2,
            sym: Some(0),
            day: 1,
            secs: 550,
        },
        LRow {
            id: 3,
            sym: Some(2),
            day: 1,
            secs: 10_000,
        },
    ];
    ok(
        &engine,
        &format!(
            "INSERT INTO l VALUES {}",
            left.iter().map(|r| r.sql()).collect::<Vec<_>>().join(", ")
        ),
    );
    // Visible right rows, ascending ts (direct path taken).
    let initial: Vec<ARow> = vec![
        ARow {
            sym: Some(0),
            day: 1,
            secs: 100,
            bid_half: Some(2),
        },
        ARow {
            sym: Some(1),
            day: 1,
            secs: 300,
            bid_half: Some(6),
        },
        ARow {
            sym: Some(0),
            day: 1,
            secs: 600,
            bid_half: Some(4),
        },
        ARow {
            sym: Some(2),
            day: 1,
            secs: 700,
            bid_half: Some(8),
        },
    ];
    ok(
        &engine,
        &format!(
            "INSERT INTO r VALUES {}",
            initial
                .iter()
                .map(|r| r.sql_r())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    );

    let sql = asof_sql(false, None);
    type AsofEncoded = (i64, Option<String>, Option<i64>, Option<u64>);
    let run_asof = |engine: &Engine| -> Vec<AsofEncoded> {
        let (rs, stats) = ok_stats(engine, &sql);
        assert_eq!(
            stats.materialised_join_rows, 0,
            "ASOF must take the direct borrowed-ts path"
        );
        let got_id = long_col(&rs, 0);
        let got_sym = text_col(&rs, 1);
        let got_rts = ts_col(&rs, 2);
        let got_bid = float_col(&rs, 3);
        (0..got_id.len())
            .map(|i| {
                (
                    got_id[i].unwrap(),
                    got_sym[i].clone(),
                    got_rts[i].map(ns_to_global_secs),
                    got_bid[i].map(|b| b.to_bits()),
                )
            })
            .collect()
    };
    let encode = |expected: &[AsofExp]| -> Vec<AsofEncoded> {
        expected
            .iter()
            .map(|(id, sym, gsecs, bid)| (*id, sym.clone(), *gsecs, bid.map(|b| b.to_bits())))
            .collect()
    };

    // Baseline: ASOF over the visible rows (this also warms the
    // partition template's grouped-index cache at the visible count).
    assert_eq!(
        run_asof(&engine),
        encode(&brute_asof(&left, &initial, false, None)),
        "baseline ASOF"
    );

    // Tail rows that must stay invisible until published: later ts
    // for sym 0/1 with bids that would win the ASOF match if leaked.
    let tail: Vec<ARow> = vec![
        ARow {
            sym: Some(0),
            day: 1,
            secs: 5_000,
            bid_half: Some(1_554),
        },
        ARow {
            sym: Some(1),
            day: 1,
            secs: 6_000,
            bid_half: Some(1_776),
        },
    ];
    // ns base for 2026-01-01 00:00:00 = probe row secs=100 minus 100s.
    let probe = ok(&engine, "SELECT ts FROM r WHERE bid = 1.0");
    let base_ns = ts_col(&probe, 0)[0].expect("probe ts") - 100 * 1_000_000_000;
    let tail_cols = vec![
        ColumnData::Timestamp(
            tail.iter()
                .map(|r| base_ns + r.secs * 1_000_000_000)
                .collect(),
        ),
        ColumnData::SymbolStr(
            tail.iter()
                .map(|r| Some(SYMBOLS[r.sym.expect("tail sym")].to_string()))
                .collect(),
        ),
        ColumnData::Float(tail.iter().map(|r| r.bid().expect("tail bid")).collect()),
    ];
    let date = Date::new(2026, 1, 1).expect("date");
    let visible = initial.len() as u64;

    // Failed Batch replay: first Append lands physically, second
    // entry (unknown table) fails -> publish dropped.
    let failed = LogRecord::new(
        9001,
        1,
        RecordKind::Batch {
            entries: vec![
                RecordKind::Append {
                    table: "r".to_string(),
                    date,
                    start_row: visible,
                    columns: tail_cols.clone(),
                },
                RecordKind::Append {
                    table: "nope".to_string(),
                    date,
                    start_row: 0,
                    columns: tail_cols.clone(),
                },
            ],
        },
    );
    assert!(
        engine.apply_log_record(&failed).is_err(),
        "batch with unknown-table entry must fail apply"
    );

    // Readers see only the visible prefix...
    let cnt = ok(&engine, "SELECT COUNT(*) FROM r");
    assert_eq!(
        long_col(&cnt, 0),
        vec![Some(visible as i64)],
        "visible count"
    );
    // ...including through the direct ASOF path (grouped index).
    assert_eq!(
        run_asof(&engine),
        encode(&brute_asof(&left, &initial, false, None)),
        "ASOF must not see the unpublished tail"
    );

    // Healing replay of the same Append publishes the tail
    // (idempotent overlap verified, watermark advances).
    let heal = LogRecord::new(
        9002,
        1,
        RecordKind::Append {
            table: "r".to_string(),
            date,
            start_row: visible,
            columns: tail_cols,
        },
    );
    engine.apply_log_record(&heal).expect("healing replay");
    let cnt = ok(&engine, "SELECT COUNT(*) FROM r");
    assert_eq!(
        long_col(&cnt, 0),
        vec![Some((visible + tail.len() as u64) as i64)]
    );
    let mut all = initial.clone();
    all.extend(tail.iter().cloned());
    assert_eq!(
        run_asof(&engine),
        encode(&brute_asof(&left, &all, false, None)),
        "ASOF after heal must see the published tail"
    );
}

// ---------------------------------------------------------------------
// Parallel partition snapshot + selection (disk, many dates)
// ---------------------------------------------------------------------

#[derive(Clone, Debug)]
struct PRow {
    id: i64,
    date_idx: usize, // 0..36 -> Jan 1..28, Feb 1..8
    secs: i64,
    sym: Option<usize>,
    px_half: Option<i64>,
    qty: Option<i64>,
}

impl PRow {
    fn day_month(&self) -> (u32, u32) {
        if self.date_idx < 28 {
            (1, self.date_idx as u32 + 1)
        } else {
            (2, (self.date_idx - 27) as u32)
        }
    }
    fn ts_sql(&self) -> String {
        let (m, d) = self.day_month();
        format!(
            "2026-{:02}-{:02} {:02}:{:02}:{:02}",
            m,
            d,
            self.secs / 3600,
            (self.secs % 3600) / 60,
            self.secs % 60
        )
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
        format!("('{}', {sym}, {px}, {qty}, {})", self.ts_sql(), self.id)
    }
    fn px(&self) -> Option<f64> {
        self.px_half.map(|h| h as f64 / 2.0)
    }
}

#[test]
fn parallel_partition_snapshot_selection_differential() {
    const NDATES: usize = 36;
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk");
    ok(
        &engine,
        "CREATE TABLE p (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG)",
    );
    let mut rng = Rng(0x9A17_5EED);
    let mut rows: Vec<PRow> = Vec::new();
    let mut id = 0i64;
    for date_idx in 0..NDATES {
        let n = 5 + rng.below(12) as usize;
        let mut batch: Vec<String> = Vec::new();
        for j in 0..n {
            let r = PRow {
                id,
                date_idx,
                // Distinct within the date (7919 is coprime with
                // 80000), so global timestamps are unique and the
                // top-k expectation has no tie ambiguity.
                secs: (j as i64 * 7919 + date_idx as i64 * 131) % 80_000,
                sym: if rng.chance(10) {
                    None
                } else {
                    Some(rng.below(4) as usize)
                },
                px_half: if rng.chance(15) {
                    None
                } else {
                    Some(rng.below(400) as i64 - 50)
                },
                qty: if rng.chance(15) {
                    None
                } else {
                    Some(rng.below(80) as i64)
                },
            };
            id += 1;
            batch.push(r.sql());
            rows.push(r);
        }
        ok(
            &engine,
            &format!("INSERT INTO p VALUES {}", batch.join(", ")),
        );
    }

    // (a) Point-range filtered scan ordered by unique id.
    let (rs, stats) = ok_stats(
        &engine,
        "SELECT id, sym, px FROM p WHERE sym IN ('AAA', 'CCC') \
         AND ts >= '2026-01-10 00:00:00' AND ts < '2026-02-03 00:00:00' ORDER BY id",
    );
    // NDATES data dates + the empty epoch partition materialised at
    // CREATE (zero-row durability) on this disk engine.
    assert_eq!(
        stats.partitions_total,
        NDATES + 1,
        "all dates exist for the parallel snapshot pass"
    );
    assert!(
        stats.partitions_scanned >= 20 && stats.partitions_scanned <= NDATES,
        "date pruning should keep most partitions, got {}",
        stats.partitions_scanned
    );
    let mut expected: Vec<&PRow> = rows
        .iter()
        .filter(|r| {
            matches!(r.sym, Some(0) | Some(2))
                && (r.day_month() > (1, 9))
                && (r.day_month() < (2, 3))
        })
        .collect();
    expected.sort_by_key(|r| r.id);
    assert_eq!(long_col(&rs, 0).len(), expected.len(), "(a) len");
    for (i, r) in expected.iter().enumerate() {
        assert_eq!(long_col(&rs, 0)[i], Some(r.id), "(a) id row {i}");
        assert_eq!(
            text_col(&rs, 1)[i],
            r.sym.map(|s| SYMBOLS[s].to_string()),
            "(a) sym row {i}"
        );
        assert_eq!(float_col(&rs, 2)[i], r.px(), "(a) px row {i}");
    }

    // (b) GROUP BY over all partitions.
    let rs = ok(
        &engine,
        "SELECT sym, count(*), count(px), sum(qty), avg(px) FROM p GROUP BY sym ORDER BY sym",
    );
    // brute by sym text (NULL group sorts last under ORDER BY sym ASC)
    type SymAgg = (Option<String>, i64, i64, Option<i64>, Option<f64>);
    let mut by_sym: Vec<SymAgg> = Vec::new();
    for key in [Some(0usize), Some(1), Some(2), Some(3), None] {
        let grp: Vec<&PRow> = rows.iter().filter(|r| r.sym == key).collect();
        if grp.is_empty() {
            continue;
        }
        let cnt_px = grp.iter().filter(|r| r.px_half.is_some()).count() as i64;
        let sum_qty: Option<i64> = {
            let vals: Vec<i64> = grp.iter().filter_map(|r| r.qty).collect();
            if vals.is_empty() {
                None
            } else {
                Some(vals.iter().sum())
            }
        };
        let avg_px: Option<f64> = {
            let vals: Vec<f64> = grp.iter().filter_map(|r| r.px()).collect();
            if vals.is_empty() {
                None
            } else {
                Some(vals.iter().sum::<f64>() / vals.len() as f64)
            }
        };
        by_sym.push((
            key.map(|s| SYMBOLS[s].to_string()),
            grp.len() as i64,
            cnt_px,
            sum_qty,
            avg_px,
        ));
    }
    assert_eq!(
        text_col(&rs, 0),
        by_sym.iter().map(|t| t.0.clone()).collect::<Vec<_>>(),
        "(b) syms"
    );
    assert_eq!(
        long_col(&rs, 1),
        by_sym.iter().map(|t| Some(t.1)).collect::<Vec<_>>(),
        "(b) count"
    );
    assert_eq!(
        long_col(&rs, 2),
        by_sym.iter().map(|t| Some(t.2)).collect::<Vec<_>>(),
        "(b) count px"
    );
    assert_eq!(
        long_col(&rs, 3),
        by_sym.iter().map(|t| t.3).collect::<Vec<_>>(),
        "(b) sum qty"
    );
    assert_eq!(
        float_col(&rs, 4),
        by_sym.iter().map(|t| t.4).collect::<Vec<_>>(),
        "(b) avg px"
    );

    // (c) No ORDER BY: sources are date-ordered; repeated runs
    // must be byte-identical AND grouped by date ascending AND
    // contain exactly the inserted rows. This is the assertion a
    // scrambled parallel collect would break.
    let no_order_sql = "SELECT id FROM p";
    let first = ok(&engine, no_order_sql);
    let first_ids = long_col(&first, 0);
    let mut expect_ids: Vec<i64> = Vec::new();
    for date_idx in 0..NDATES {
        for r in rows.iter().filter(|r| r.date_idx == date_idx) {
            expect_ids.push(r.id);
        }
    }
    assert_eq!(first_ids.len(), expect_ids.len(), "(c) len");
    assert!(
        first_ids.iter().all(|v| v.is_some()),
        "(c) ids must be non-null"
    );
    let first_ids: Vec<i64> = first_ids.iter().map(|v| v.unwrap()).collect();
    assert_eq!(
        first_ids, expect_ids,
        "(c) no-order output must be date-partition order (parallel collect preserves source order)"
    );
    for _ in 0..30 {
        let rs = ok(&engine, no_order_sql);
        assert_eq!(
            long_col(&rs, 0)
                .iter()
                .map(|v| v.unwrap())
                .collect::<Vec<_>>(),
            expect_ids,
            "(c) repeated no-order run diverged"
        );
    }

    // (d) Top-k by ts DESC with unique global timestamps:
    // construct uniqueness by checking the generated set; if the
    // random draw produced a duplicate ts, the tie-break is
    // storage order which is also modelled (date, insertion), so
    // sort expected by (global ts desc, storage position).
    let mut storage_pos: HashMap<i64, usize> = HashMap::new();
    for (p, &eid) in expect_ids.iter().enumerate() {
        storage_pos.insert(eid, p);
    }
    let global_of = |r: &PRow| -> i64 {
        let (m, d) = r.day_month();
        let dayofyear = if m == 1 { d as i64 } else { 31 + d as i64 };
        dayofyear * 86_400 + r.secs
    };
    let mut by_ts: Vec<&PRow> = rows.iter().collect();
    by_ts.sort_by(|a, b| {
        global_of(b)
            .cmp(&global_of(a))
            .then(storage_pos[&a.id].cmp(&storage_pos[&b.id]))
    });
    let rs = ok(&engine, "SELECT id, ts FROM p ORDER BY ts DESC LIMIT 5");
    for (i, r) in by_ts.iter().enumerate().take(5) {
        assert_eq!(long_col(&rs, 0)[i], Some(r.id), "(d) topk row {i}");
    }
}

#[test]
fn parallel_partition_concurrent_appends_prefix_consistent() {
    // Writer appends single rows round-robin across dates while
    // the reader runs filtered scans that snapshot+select every
    // partition in parallel. Per date, the visible rows must
    // always be a prefix of that date's append sequence (never a
    // torn partition, never a duplicate, never going backwards).
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    ok(
        &engine,
        "CREATE TABLE p (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG)",
    );
    const NDATES: usize = 12;
    // id encoding: date_idx * 1000 + seq_within_date. The symbol
    // of a row is a pure function of its seq (seq % 3), which the
    // filtered-prefix check below relies on.
    let mk_row = |date_idx: usize, seq: i64| -> PRow {
        PRow {
            id: date_idx as i64 * 1000 + seq,
            date_idx,
            secs: 1000 + seq * 977,
            sym: Some((seq % 3) as usize),
            px_half: Some(seq),
            qty: Some(seq),
        }
    };
    for date_idx in 0..NDATES {
        let mut batch = Vec::new();
        for s in 0..5i64 {
            batch.push(mk_row(date_idx, s).sql());
        }
        ok(
            &engine,
            &format!("INSERT INTO p VALUES {}", batch.join(", ")),
        );
    }

    let appended: Vec<PRow> = (0..48usize)
        .map(|k| {
            let date_idx = k % NDATES;
            let seq = 5 + (k / NDATES) as i64;
            mk_row(date_idx, seq)
        })
        .collect();

    let done = Arc::new(AtomicBool::new(false));
    let writer = {
        let engine = Arc::clone(&engine);
        let done = Arc::clone(&done);
        let appended = appended.clone();
        std::thread::spawn(move || {
            for r in &appended {
                engine
                    .execute(&format!("INSERT INTO p VALUES {}", r.sql()))
                    .expect("concurrent partition append");
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            done.store(true, AtomicOrdering::SeqCst);
        })
    };

    // Visible seqs for a date must be exactly
    // {seq < K : seq % 3 in `syms`} for some K (the snapshot
    // watermark for that partition), with no duplicates.
    let check_prefix = |ids: &[i64], syms: &[i64]| {
        let mut per_date: HashMap<i64, Vec<i64>> = HashMap::new();
        for &id in ids {
            per_date.entry(id / 1000).or_default().push(id % 1000);
        }
        for (date, seqs) in &per_date {
            let mut sorted = seqs.clone();
            sorted.sort_unstable();
            assert_eq!(
                sorted.len(),
                seqs.len(),
                "date {date} has duplicate seqs: {seqs:?}"
            );
            assert!(
                sorted.iter().all(|s| syms.contains(&(s % 3))),
                "date {date} visible seqs violate the symbol filter {syms:?}: {seqs:?}"
            );
            if let Some(&max_seq) = sorted.last() {
                let expected: Vec<i64> =
                    (0..=max_seq).filter(|s| syms.contains(&(s % 3))).collect();
                assert_eq!(
                    sorted, expected,
                    "date {date} visible seqs are not a filtered prefix: {seqs:?}"
                );
            }
        }
    };

    let mut iterations = 0usize;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        for (sql, syms) in [
            ("SELECT id FROM p", vec![0i64, 1, 2]),
            ("SELECT id FROM p WHERE sym = 'BBB'", vec![1i64]),
            (
                "SELECT id FROM p WHERE sym IN ('AAA', 'CCC')",
                vec![0i64, 2],
            ),
        ] {
            let mut rs_opt = None;
            for _ in 0..5 {
                match engine.execute(sql) {
                    Ok(QueryResult::Rows(rs)) => {
                        rs_opt = Some(rs);
                        break;
                    }
                    Ok(other) => panic!("unexpected result {other:?}"),
                    Err(_) => std::thread::sleep(std::time::Duration::from_millis(2)),
                }
            }
            let rs = rs_opt.unwrap_or_else(|| panic!("query kept failing: {sql}"));
            let ids: Vec<i64> = long_col(&rs, 0).iter().map(|v| v.unwrap()).collect();
            check_prefix(&ids, &syms);
        }
        iterations += 1;
        if done.load(AtomicOrdering::SeqCst) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "writer did not finish"
        );
    }
    writer.join().expect("writer thread");
    assert!(iterations >= 1);

    // Final: every date shows its full prefix.
    let rs = ok(
        &engine,
        "SELECT id FROM p WHERE sym IN ('AAA', 'BBB', 'CCC')",
    );
    let ids: Vec<i64> = long_col(&rs, 0).iter().map(|v| v.unwrap()).collect();
    check_prefix(&ids, &[0, 1, 2]);
    let mut per_date_count: HashMap<i64, usize> = HashMap::new();
    for &id in &ids {
        *per_date_count.entry(id / 1000).or_insert(0) += 1;
    }
    for date_idx in 0..NDATES {
        assert_eq!(
            per_date_count[&(date_idx as i64)],
            9,
            "final row count for date {date_idx}"
        );
    }
}
