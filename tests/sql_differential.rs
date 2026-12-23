//! Randomised differential SQL correctness harness.
//!
//! For each deterministic seed this file generates small random
//! `trades`/`quotes` tables (multiple day partitions with a gap day,
//! symbols missing from some partitions, NULL symbols/prices/quantities,
//! NaN prices, duplicate timestamps, an unsealed tail after sealing on
//! the clustered layouts) and runs randomised queries on four layouts:
//! in-memory plain, on-disk plain, in-memory clustered+sealed+tail and
//! on-disk clustered+sealed+tail.  Every answer is compared against a
//! small independent reference implementation below (written from
//! PostgreSQL semantics / the documented time-series extensions, not
//! by calling the engine).
//!
//! Tie-breaking rule used by the reference where SQL leaves it open:
//! rows carry a unique `id` assigned in insertion order.  Within one
//! day partition the sealed (parted) storage order is
//! `(sym, ts, old_pos)` and the tail keeps insertion order, so among
//! rows tied on `(ts)` inside one symbol the last-stored row is the
//! last-inserted row of that partition -- i.e. the largest `id`.
//! Queries whose result would depend on cross-symbol storage order
//! under a tie (e.g. an unpartitioned `ORDER BY ts` window) are given
//! a total order (an explicit `id` tiebreak, or `PARTITION BY sym`
//! which confines ties to one symbol slice) so the expected answer is
//! layout independent.
//!
//! Float comparison: generated prices are exact halves and counts are
//! small, so sums are exact; averages are compared with a tight
//! tolerance.  Long/Float cross-comparison is numeric only.
//!
//! On failure the panic prints the seed, case, layout, query, expected
//! and actual rows, and a dump of the first failing datasets.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use esuyo_tsdb::{Decimal, Engine, QueryResult, Value};

// ---------------------------------------------------------------------
// Deterministic RNG (xorshift64*)
// ---------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        })
    }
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
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

// ---------------------------------------------------------------------
// Timestamps (UTC, ns since epoch)
// ---------------------------------------------------------------------

const NS_SEC: i64 = 1_000_000_000;
const NS_DAY: i64 = 86_400 * NS_SEC;

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z_in: i64) -> (i64, u32, u32) {
    let z = z_in + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// 2026-01-10 00:00:00 UTC.
fn base_ns() -> i64 {
    days_from_civil(2026, 1, 10) * NS_DAY
}

fn day_start(offset: i64) -> i64 {
    base_ns() + offset * NS_DAY
}

fn fmt_date_str(offset: i64) -> String {
    fmt_ts(day_start(offset))[..10].to_string()
}

fn fmt_ts(ns: i64) -> String {
    let days = ns.div_euclid(NS_DAY);
    let mut rem = ns.rem_euclid(NS_DAY);
    let hour = rem / (3600 * NS_SEC);
    rem -= hour * 3600 * NS_SEC;
    let minute = rem / (60 * NS_SEC);
    rem -= minute * 60 * NS_SEC;
    let sec = rem / NS_SEC;
    let micros = (rem % NS_SEC) / 1_000;
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02} {hour:02}:{minute:02}:{sec:02}.{micros:06}")
}

// ---------------------------------------------------------------------
// Generated data
// ---------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
enum Px {
    Null,
    Nan,
    Val(f64),
}

impl Px {
    /// SQL value: NaN is the float NULL sentinel in this engine.
    fn opt(&self) -> Option<f64> {
        match self {
            Px::Val(v) => Some(*v),
            _ => None,
        }
    }
    fn sql(&self) -> String {
        match self {
            Px::Null => "NULL".to_string(),
            Px::Nan => "'NaN'::DOUBLE".to_string(),
            Px::Val(v) => format!("{v:.1}"),
        }
    }
}

#[derive(Clone, Debug)]
struct Row {
    ts: i64,
    sym: Option<String>,
    px: Px,
    qty: Option<i64>,
    id: i64,
}

impl Row {
    fn sql(&self) -> String {
        let sym = sql_sym(&self.sym);
        let qty = match self.qty {
            Some(q) => q.to_string(),
            None => "NULL".to_string(),
        };
        format!(
            "('{}', {sym}, {}, {qty}, {})",
            fmt_ts(self.ts),
            self.px.sql(),
            self.id
        )
    }
    fn dump(&self) -> String {
        format!(
            "Row(ts={}, sym={:?}, px={:?}, qty={:?}, id={})",
            fmt_ts(self.ts),
            self.sym,
            self.px,
            self.qty,
            self.id
        )
    }
}

fn sql_sym(sym: &Option<String>) -> String {
    match sym {
        Some(s) => format!("'{s}'"),
        None => "NULL".to_string(),
    }
}

#[derive(Clone, Debug)]
struct Dataset {
    trades: Vec<Row>,
    quotes: Vec<Row>,
    /// trades[tail_start..] / quotes[qtail_start..] are inserted after
    /// the clustered layouts seal.
    tail_start: usize,
    qtail_start: usize,
    unique_ts: bool,
    seed: u64,
}

impl Dataset {
    fn dump(&self) -> String {
        let mut s = format!(
            "seed={} unique_ts={} trades_tail_from={} quotes_tail_from={}\nTRADES:\n",
            self.seed, self.unique_ts, self.tail_start, self.qtail_start
        );
        for r in &self.trades {
            s.push_str("  ");
            s.push_str(&r.dump());
            s.push('\n');
        }
        s.push_str("QUOTES:\n");
        for r in &self.quotes {
            s.push_str("  ");
            s.push_str(&r.dump());
            s.push('\n');
        }
        s
    }
}

const SYMS: [&str; 4] = ["AAA", "BBB", "CCC", "DDD"];
const PX_CHOICES: [f64; 8] = [10.0, 10.5, 20.0, 25.5, 40.0, 100.0, 101.5, 200.0];

fn gen_px(rng: &mut Rng) -> Px {
    if rng.chance(12) {
        Px::Null
    } else if rng.chance(7) {
        Px::Nan
    } else {
        Px::Val(*rng.pick(&PX_CHOICES))
    }
}

fn gen_rows(
    rng: &mut Rng,
    day_offsets: &[i64],
    max_per_day: u64,
    unique_ts: bool,
    mode: u64,
) -> Vec<Row> {
    let mut rows: Vec<Row> = Vec::new();
    for &off in day_offsets {
        // Per-day symbol subset: a symbol may be missing from a partition.
        let mut day_syms: Vec<String> = Vec::new();
        for s in SYMS {
            if rng.chance(70) {
                day_syms.push(s.to_string());
            }
        }
        if day_syms.is_empty() {
            day_syms.push(SYMS[rng.below(4) as usize].to_string());
        }
        let n = rng.below(max_per_day + 1);
        for i in 0..n {
            let secs: i64 = if unique_ts {
                // Distinct slots inside the day (step >> jitter).
                (i as i64) * 613 + (rng.below(100) as i64)
            } else if rng.chance(45) {
                // Quantised to 5 minutes: duplicate timestamps abound.
                (rng.below(121) as i64) * 300
            } else {
                rng.below(36_000) as i64
            };
            let sym = if rng.chance(10) {
                None
            } else {
                Some(day_syms[rng.below(day_syms.len() as u64) as usize].clone())
            };
            let qty = if rng.chance(15) {
                None
            } else {
                Some(rng.below(10) as i64)
            };
            rows.push(Row {
                ts: day_start(off) + secs * NS_SEC,
                sym,
                px: gen_px(rng),
                qty,
                id: 0,
            });
        }
    }
    // Insertion order depends on `mode`: shuffled (storage unsorted,
    // most fast paths decline), ts-sorted (sorted-storage kernels
    // engage), or symbol/ts-sorted within each day (identity window
    // kernels engage on plain layouts too). id records the order.
    match mode {
        1 => rows.sort_by_key(|a| a.ts),
        2 => rows.sort_by(|a, b| {
            cmp_opt(&a.sym, &b.sym, false)
                .then(a.ts.cmp(&b.ts))
                .then_with(|| a.ts.div_euclid(NS_DAY).cmp(&b.ts.div_euclid(NS_DAY)))
        }),
        _ => {
            for i in (1..rows.len()).rev() {
                let j = rng.below(i as u64 + 1) as usize;
                rows.swap(i, j);
            }
        }
    }
    for (idx, r) in rows.iter_mut().enumerate() {
        r.id = idx as i64 + 1;
    }
    rows
}

fn gen_dataset(case: u64) -> Dataset {
    let seed = 0x51AB_CDEF_1234_5678u64.wrapping_add(case.wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let mut rng = Rng::new(seed);
    let unique_ts = case % 5 == 4;
    // Day offsets 0,1,3 (day 2 is a gap: an empty partition slot).
    let mut offsets: Vec<i64> = vec![0, 1, 3];
    if rng.chance(30) {
        offsets.push(2);
    }
    let mode = case % 4; // 2 = ts-sorted, 3 = sym/ts-sorted, else shuffled
                         // Every 50th case is large (engages ASOF gallop / top-k paths).
    let (tmax, qmax) = if case.is_multiple_of(50) {
        (96, 48)
    } else {
        (16, 9)
    };
    let mut trades = gen_rows(&mut rng, &offsets, tmax, unique_ts, mode);
    let mut quotes = gen_rows(&mut rng, &offsets, qmax, unique_ts, mode);
    if case % 9 == 4 {
        trades.clear();
    }
    if case % 9 == 7 {
        quotes.clear();
    }
    let tail_start = if trades.is_empty() {
        0
    } else {
        trades.len() - (rng.below((trades.len() / 3 + 1) as u64) as usize)
    };
    let qtail_start = if quotes.is_empty() {
        0
    } else {
        quotes.len() - (rng.below((quotes.len() / 3 + 1) as u64) as usize)
    };
    Dataset {
        trades,
        quotes,
        tail_start,
        qtail_start,
        unique_ts,
        seed,
    }
}

// ---------------------------------------------------------------------
// Engine layouts
// ---------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Layout {
    Mem,
    Disk,
    MemClustered,
    DiskClustered,
    MemClusteredResealed,
    DiskClusteredResealed,
    MemClusteredPartial,
    DiskClusteredPartial,
}

impl Layout {
    fn name(self) -> &'static str {
        match self {
            Layout::Mem => "mem",
            Layout::Disk => "disk",
            Layout::MemClustered => "mem-clustered-sealed-tail",
            Layout::DiskClustered => "disk-clustered-sealed-tail",
            Layout::MemClusteredResealed => "mem-clustered-resealed",
            Layout::DiskClusteredResealed => "disk-clustered-resealed",
            Layout::MemClusteredPartial => "mem-clustered-partial-seal",
            Layout::DiskClusteredPartial => "disk-clustered-partial-seal",
        }
    }
    fn clustered(self) -> bool {
        !matches!(self, Layout::Mem | Layout::Disk)
    }
    fn disk(self) -> bool {
        matches!(
            self,
            Layout::Disk
                | Layout::DiskClustered
                | Layout::DiskClusteredResealed
                | Layout::DiskClusteredPartial
        )
    }
    fn resealed(self) -> bool {
        matches!(
            self,
            Layout::MemClusteredResealed | Layout::DiskClusteredResealed
        )
    }
    fn partial(self) -> bool {
        matches!(
            self,
            Layout::MemClusteredPartial | Layout::DiskClusteredPartial
        )
    }
}

fn exec_ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn insert_rows(engine: &Engine, table: &str, rows: &[Row]) {
    if rows.is_empty() {
        return;
    }
    // Chunk inserts to keep statements modest.
    for chunk in rows.chunks(40) {
        let vals: Vec<String> = chunk.iter().map(Row::sql).collect();
        exec_ok(
            engine,
            &format!("INSERT INTO {table} VALUES {}", vals.join(", ")),
        );
    }
}

fn build_engine(layout: Layout, ds: &Dataset) -> (Engine, Option<tempfile::TempDir>) {
    let (engine, dir) = if layout.disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        (
            Engine::open(dir.path()).expect("open disk engine"),
            Some(dir),
        )
    } else {
        (Engine::in_memory(), None)
    };
    let clustered_sql = if layout.clustered() {
        " CLUSTER BY (sym)"
    } else {
        ""
    };
    exec_ok(
        &engine,
        &format!(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG){clustered_sql}"
        ),
    );
    exec_ok(
        &engine,
        &format!(
            "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id LONG){clustered_sql}"
        ),
    );
    insert_rows(&engine, "trades", &ds.trades[..ds.tail_start]);
    insert_rows(&engine, "quotes", &ds.quotes[..ds.qtail_start]);
    if layout.clustered() && !ds.trades[..ds.tail_start].is_empty() {
        if layout.partial() {
            // Seal only the first two day partitions; later day
            // partitions stay unsealed in the same table.
            for off in [0i64, 1] {
                if ds.trades[..ds.tail_start]
                    .iter()
                    .any(|r| r.ts >= day_start(off) && r.ts < day_start(off + 1))
                {
                    exec_ok(
                        &engine,
                        &format!("SEAL TABLE trades FOR DATE '{}'", fmt_date_str(off)),
                    );
                }
            }
        } else {
            exec_ok(&engine, "SEAL TABLE trades");
        }
    }
    if layout.clustered() && !ds.quotes[..ds.qtail_start].is_empty() {
        if layout.partial() {
            for off in [0i64, 1] {
                if ds.quotes[..ds.qtail_start]
                    .iter()
                    .any(|r| r.ts >= day_start(off) && r.ts < day_start(off + 1))
                {
                    exec_ok(
                        &engine,
                        &format!("SEAL TABLE quotes FOR DATE '{}'", fmt_date_str(off)),
                    );
                }
            }
        } else {
            exec_ok(&engine, "SEAL TABLE quotes");
        }
    }
    insert_rows(&engine, "trades", &ds.trades[ds.tail_start..]);
    insert_rows(&engine, "quotes", &ds.quotes[ds.qtail_start..]);
    if layout.resealed() {
        if !ds.trades.is_empty() {
            exec_ok(&engine, "SEAL TABLE trades");
        }
        if !ds.quotes.is_empty() {
            exec_ok(&engine, "SEAL TABLE quotes");
        }
    }
    (engine, dir)
}

fn run_query(engine: &Engine, sql: &str) -> Result<Vec<Vec<Value>>, String> {
    match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => Ok(rs.rows()),
        Ok(other) => Err(format!("expected rows, got {other:?}")),
        Err(e) => Err(format!("{e}")),
    }
}

// ---------------------------------------------------------------------
// Reference helpers
// ---------------------------------------------------------------------

fn cmp_opt<T: Ord>(a: &Option<T>, b: &Option<T>, desc: bool) -> Ordering {
    // PostgreSQL: ASC -> NULLS LAST, DESC -> NULLS FIRST.
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => {
            if desc {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if desc {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(x), Some(y)) => {
            if desc {
                y.cmp(x)
            } else {
                x.cmp(y)
            }
        }
    }
}

fn cmp_px(a: &Option<f64>, b: &Option<f64>, desc: bool) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => {
            if desc {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if desc {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(x), Some(y)) => {
            if desc {
                y.partial_cmp(x).unwrap_or(Ordering::Equal)
            } else {
                x.partial_cmp(y).unwrap_or(Ordering::Equal)
            }
        }
    }
}

fn v_opt_long(x: Option<i64>) -> Value {
    match x {
        Some(v) => Value::Long(v),
        None => Value::Null,
    }
}
fn v_opt_f64(x: Option<f64>) -> Value {
    match x {
        Some(v) => Value::Float(v),
        None => Value::Null,
    }
}
fn v_sym(s: &Option<String>) -> Value {
    match s {
        Some(t) => Value::Text(t.clone()),
        None => Value::Null,
    }
}

struct Aggs {
    n: usize,
    px_vals: Vec<f64>,
    qty_vals: Vec<i64>,
}

impl Aggs {
    fn of(rows: &[&Row]) -> Self {
        let mut a = Aggs {
            n: rows.len(),
            px_vals: Vec::new(),
            qty_vals: Vec::new(),
        };
        for r in rows {
            if let Some(v) = r.px.opt() {
                a.px_vals.push(v);
            }
            if let Some(q) = r.qty {
                a.qty_vals.push(q);
            }
        }
        a
    }
    fn count_star(&self) -> Value {
        Value::Long(self.n as i64)
    }
    fn count_px(&self) -> Value {
        Value::Long(self.px_vals.len() as i64)
    }
    fn count_qty(&self) -> Value {
        Value::Long(self.qty_vals.len() as i64)
    }
    fn sum_px(&self) -> Value {
        v_opt_f64(self.px_vals.iter().copied().reduce(|a, b| a + b))
    }
    fn avg_px(&self) -> Value {
        if self.px_vals.is_empty() {
            Value::Null
        } else {
            Value::Float(self.px_vals.iter().sum::<f64>() / self.px_vals.len() as f64)
        }
    }
    fn sum_qty(&self) -> Value {
        // sum(bigint) is exact numeric (design §11.4).
        if self.qty_vals.is_empty() {
            Value::Null
        } else {
            Value::Numeric(Decimal::from_i128(
                self.qty_vals.iter().map(|q| i128::from(*q)).sum(),
            ))
        }
    }
    fn avg_qty(&self) -> Value {
        // avg(bigint) is exact numeric division (design §11.4).
        if self.qty_vals.is_empty() {
            Value::Null
        } else {
            Value::Numeric(
                Decimal::from_i128(self.qty_vals.iter().map(|q| i128::from(*q)).sum())
                    .div(&Decimal::from_i64(self.qty_vals.len() as i64))
                    .expect("avg division by count"),
            )
        }
    }
    fn min_px(&self) -> Value {
        v_opt_f64(self.px_vals.iter().copied().reduce(f64::min))
    }
    fn max_px(&self) -> Value {
        v_opt_f64(self.px_vals.iter().copied().reduce(f64::max))
    }
    fn min_qty(&self) -> Value {
        v_opt_long(self.qty_vals.iter().copied().min())
    }
    fn max_qty(&self) -> Value {
        v_opt_long(self.qty_vals.iter().copied().max())
    }
}

// /// Three-valued predicate over a row (None = UNKNOWN).
#[derive(Clone, Debug)]
enum Pred {
    SymEq(String),
    SymIn(Vec<String>),
    SymIsNull,
    SymIsNotNull,
    PxGt(f64),
    PxIsNull,
    PxIsNotNull,
    QtyIsNull,
    QtyGe(i64),
    TsGe(i64),
    TsLt(i64),
    TsBetween(i64, i64),
    SymNe(String),
    SymNotIn(Vec<String>),
    TsNe(i64),
    PxBetween(f64, f64),
    QtyIn(Vec<i64>),
    And(Vec<Pred>),
    Or(Vec<Pred>),
    Not(Box<Pred>),
}

impl Pred {
    fn eval(&self, r: &Row) -> Option<bool> {
        match self {
            Pred::SymEq(s) => r.sym.as_ref().map(|x| x == s),
            Pred::SymIn(list) => r.sym.as_ref().map(|x| list.iter().any(|s| s == x)),
            Pred::SymIsNull => Some(r.sym.is_none()),
            Pred::SymIsNotNull => Some(r.sym.is_some()),
            Pred::PxGt(t) => r.px.opt().map(|v| v > *t),
            Pred::PxIsNull => Some(r.px.opt().is_none()),
            Pred::PxIsNotNull => Some(r.px.opt().is_some()),
            Pred::QtyIsNull => Some(r.qty.is_none()),
            Pred::QtyGe(t) => r.qty.map(|q| q >= *t),
            Pred::TsGe(t) => Some(r.ts >= *t),
            Pred::TsLt(t) => Some(r.ts < *t),
            Pred::TsBetween(lo, hi) => Some(r.ts >= *lo && r.ts <= *hi),
            Pred::SymNe(s) => r.sym.as_ref().map(|x| x != s),
            Pred::SymNotIn(list) => r.sym.as_ref().map(|x| !list.iter().any(|s| s == x)),
            Pred::TsNe(t) => Some(r.ts != *t),
            Pred::PxBetween(lo, hi) => r.px.opt().map(|v| v >= *lo && v <= *hi),
            Pred::QtyIn(list) => r.qty.map(|q| list.contains(&q)),
            Pred::And(ps) => {
                let mut saw_unknown = false;
                for p in ps {
                    match p.eval(r) {
                        Some(false) => return Some(false),
                        Some(true) => {}
                        None => saw_unknown = true,
                    }
                }
                if saw_unknown {
                    None
                } else {
                    Some(true)
                }
            }
            Pred::Or(ps) => {
                let mut saw_unknown = false;
                for p in ps {
                    match p.eval(r) {
                        Some(true) => return Some(true),
                        Some(false) => {}
                        None => saw_unknown = true,
                    }
                }
                if saw_unknown {
                    None
                } else {
                    Some(false)
                }
            }
            Pred::Not(p) => p.eval(r).map(|b| !b),
        }
    }
    fn keeps(&self, r: &Row) -> bool {
        self.eval(r) == Some(true)
    }
    fn sql(&self) -> String {
        match self {
            Pred::SymEq(s) => format!("sym = '{s}'"),
            Pred::SymIn(list) => {
                let items: Vec<String> = list.iter().map(|s| format!("'{s}'")).collect();
                format!("sym IN ({})", items.join(", "))
            }
            Pred::SymIsNull => "sym IS NULL".to_string(),
            Pred::SymIsNotNull => "sym IS NOT NULL".to_string(),
            Pred::PxGt(t) => format!("px > {t:.1}"),
            Pred::PxIsNull => "px IS NULL".to_string(),
            Pred::PxIsNotNull => "px IS NOT NULL".to_string(),
            Pred::QtyIsNull => "qty IS NULL".to_string(),
            Pred::QtyGe(t) => format!("qty >= {t}"),
            Pred::TsGe(t) => format!("ts >= '{}'", fmt_ts(*t)),
            Pred::TsLt(t) => format!("ts < '{}'", fmt_ts(*t)),
            Pred::TsBetween(lo, hi) => {
                format!("ts BETWEEN '{}' AND '{}'", fmt_ts(*lo), fmt_ts(*hi))
            }
            Pred::SymNe(s) => format!("sym <> '{s}'"),
            Pred::SymNotIn(list) => {
                let items: Vec<String> = list.iter().map(|s| format!("'{s}'")).collect();
                format!("sym NOT IN ({})", items.join(", "))
            }
            Pred::TsNe(t) => format!("ts <> '{}'", fmt_ts(*t)),
            Pred::PxBetween(lo, hi) => format!("px BETWEEN {lo:.1} AND {hi:.1}"),
            Pred::QtyIn(list) => {
                let items: Vec<String> = list.iter().map(i64::to_string).collect();
                format!("qty IN ({})", items.join(", "))
            }
            Pred::And(ps) => ps.iter().map(Pred::sql).collect::<Vec<_>>().join(" AND "),
            Pred::Or(ps) => format!(
                "({})",
                ps.iter().map(Pred::sql).collect::<Vec<_>>().join(" OR ")
            ),
            Pred::Not(p) => format!("NOT ({})", p.sql()),
        }
    }
}

fn filter_rows<'a>(rows: &'a [Row], pred: &Option<Pred>) -> Vec<&'a Row> {
    match pred {
        None => rows.iter().collect(),
        Some(p) => rows.iter().filter(|r| p.keeps(r)).collect(),
    }
}

fn where_sql(pred: &Option<Pred>) -> String {
    match pred {
        None => String::new(),
        Some(p) => format!(" WHERE {}", p.sql()),
    }
}

// ---------------------------------------------------------------------
// Query templates
// ---------------------------------------------------------------------

struct Query {
    name: String,
    sql: String,
    expected: Vec<Vec<Value>>,
    /// Compare as a multiset (unordered SQL).
    unordered: bool,
}

fn row_trade(r: &Row) -> Vec<Value> {
    vec![
        Value::Timestamp(r.ts),
        v_sym(&r.sym),
        v_opt_f64(r.px.opt()),
        v_opt_long(r.qty),
        Value::Long(r.id),
    ]
}

fn sort_by_ts_sym_id(rows: &mut [Vec<Value>]) {
    rows.sort_by(|a, b| {
        let ord = a[0].cmp_value(&b[0]);
        if ord != Ordering::Equal {
            return ord;
        }
        let ord = cmp_opt(&text_of(&a[1]), &text_of(&b[1]), false);
        if ord != Ordering::Equal {
            return ord;
        }
        a[4].cmp_value(&b[4])
    });
}

fn text_of(v: &Value) -> Option<String> {
    match v {
        Value::Text(s) => Some(s.clone()),
        _ => None,
    }
}

trait CmpVal {
    fn cmp_value(&self, other: &Value) -> Ordering;
}

impl CmpVal for Value {
    fn cmp_value(&self, other: &Value) -> Ordering {
        match (self, other) {
            (Value::Timestamp(a), Value::Timestamp(b)) => a.cmp(b),
            (Value::Long(a), Value::Long(b)) => a.cmp(b),
            (Value::Float(a), Value::Float(b)) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
            (Value::Long(a), Value::Float(b)) => {
                (*a as f64).partial_cmp(b).unwrap_or(Ordering::Equal)
            }
            (Value::Float(a), Value::Long(b)) => {
                a.partial_cmp(&(*b as f64)).unwrap_or(Ordering::Equal)
            }
            (Value::Text(a), Value::Text(b)) => a.cmp(b),
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Null, _) => Ordering::Greater,
            (_, Value::Null) => Ordering::Less,
            _ => Ordering::Equal,
        }
    }
}

fn group_agg_rows(groups: &BTreeMap<Option<String>, Vec<&Row>>) -> Vec<(Option<String>, Aggs)> {
    let mut keys: Vec<Option<String>> = groups.keys().cloned().collect();
    keys.sort_by(|a, b| cmp_opt(a, b, false));
    keys.iter()
        .map(|k| (k.clone(), Aggs::of(&groups[k].to_vec())))
        .collect()
}

fn template_groupby(ds: &Dataset, rng: &mut Rng) -> Query {
    let pred: Option<Pred> = match rng.below(5) {
        0 => None,
        1 => Some(Pred::SymEq("AAA".to_string())),
        2 => Some(Pred::PxGt(*rng.pick(&[15.0, 50.0, 100.0]))),
        3 => Some(Pred::TsBetween(day_start(0), day_start(2))),
        _ => Some(Pred::SymIn(vec!["AAA".to_string(), "CCC".to_string()])),
    };
    let having = rng.chance(30);
    let filtered = filter_rows(&ds.trades, &pred);
    let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
    for r in &filtered {
        groups.entry(r.sym.clone()).or_default().push(r);
    }
    let mut expected: Vec<Vec<Value>> = Vec::new();
    for (sym, aggs) in group_agg_rows(&groups) {
        if having && aggs.n <= 2 {
            continue;
        }
        expected.push(vec![
            v_sym(&sym),
            aggs.count_star(),
            aggs.count_px(),
            aggs.count_qty(),
            aggs.sum_qty(),
            aggs.sum_px(),
            aggs.avg_px(),
            aggs.avg_qty(),
            aggs.min_px(),
            aggs.max_px(),
            aggs.min_qty(),
            aggs.max_qty(),
        ]);
    }
    let sql = format!(
        "SELECT sym, count(*), count(px), count(qty), sum(qty), sum(px), \
         avg(px), avg(qty), min(px), max(px), min(qty), max(qty) \
         FROM trades{} GROUP BY sym{}{} ORDER BY sym",
        where_sql(&pred),
        if having { " HAVING count(*) > 2" } else { "" },
        ""
    );
    // ORDER BY sym is total over groups.
    Query {
        name: "groupby".to_string(),
        sql,
        expected,
        unordered: false,
    }
}

fn template_global_agg(ds: &Dataset, rng: &mut Rng) -> Query {
    let pred = match rng.below(4) {
        0 => Pred::SymEq("ZZZ".to_string()),
        1 => Pred::PxGt(9999.0),
        // The gap day (offset 2) has no trades partition in most cases.
        2 => Pred::TsBetween(day_start(2), day_start(3) - NS_SEC),
        _ => Pred::And(vec![Pred::TsGe(day_start(0)), Pred::TsLt(day_start(4))]),
    };
    let filtered = filter_rows(&ds.trades, &Some(pred.clone()));
    let aggs = Aggs::of(&filtered);
    let expected = vec![vec![
        aggs.count_star(),
        aggs.count_px(),
        aggs.count_qty(),
        aggs.sum_px(),
        aggs.avg_px(),
        aggs.min_px(),
        aggs.max_px(),
        aggs.sum_qty(),
        aggs.avg_qty(),
        aggs.min_qty(),
        aggs.max_qty(),
    ]];
    let sql = format!(
        "SELECT count(*), count(px), count(qty), sum(px), avg(px), min(px), \
         max(px), sum(qty), avg(qty), min(qty), max(qty) FROM trades WHERE {}",
        pred.sql()
    );
    Query {
        name: "global_agg_empty".to_string(),
        sql,
        expected,
        unordered: false,
    }
}

fn template_where_order(ds: &Dataset, rng: &mut Rng) -> Query {
    let pred = match rng.below(11) {
        0 => Pred::And(vec![
            Pred::SymIn(vec![
                "AAA".to_string(),
                "DDD".to_string(),
                "ZZZ".to_string(),
            ]),
            Pred::TsBetween(day_start(0) + 3600 * NS_SEC, day_start(2) - NS_SEC),
        ]),
        1 => Pred::Or(vec![Pred::SymEq("BBB".to_string()), Pred::PxGt(100.0)]),
        2 => Pred::And(vec![Pred::PxIsNull, Pred::TsGe(day_start(1))]),
        3 => Pred::And(vec![Pred::SymIsNotNull, Pred::QtyGe(5)]),
        4 => Pred::Not(Box::new(Pred::PxGt(20.0))),
        5 => Pred::And(vec![Pred::SymIsNull, Pred::QtyIsNull]),
        6 => Pred::And(vec![Pred::PxIsNotNull, Pred::QtyGe(2)]),
        7 => Pred::And(vec![
            Pred::SymNe("AAA".to_string()),
            Pred::PxBetween(15.0, 120.0),
        ]),
        8 => Pred::And(vec![
            Pred::SymNotIn(vec!["AAA".to_string(), "BBB".to_string()]),
            Pred::QtyIn(vec![1, 3, 7]),
        ]),
        9 => Pred::Or(vec![
            Pred::TsLt(day_start(0) + 3600 * NS_SEC),
            Pred::TsGe(day_start(2)),
        ]),
        _ => Pred::And(vec![
            Pred::TsNe(day_start(0)),
            Pred::SymEq("CCC".to_string()),
        ]),
    };
    let mut expected: Vec<Vec<Value>> = filter_rows(&ds.trades, &Some(pred.clone()))
        .iter()
        .map(|r| row_trade(r))
        .collect();
    sort_by_ts_sym_id(&mut expected);
    let sql = format!(
        "SELECT ts, sym, px, qty, id FROM trades WHERE {} ORDER BY ts, sym, id",
        pred.sql()
    );
    Query {
        name: "where_order".to_string(),
        sql,
        expected,
        unordered: false,
    }
}

#[derive(Clone, Copy)]
struct SampleCfg {
    label: &'static str,
    ns: i64,
}

const INTERVALS: [SampleCfg; 7] = [
    SampleCfg {
        label: "5m",
        ns: 300 * NS_SEC,
    },
    SampleCfg {
        label: "15m",
        ns: 900 * NS_SEC,
    },
    SampleCfg {
        label: "30m",
        ns: 1800 * NS_SEC,
    },
    SampleCfg {
        label: "1h",
        ns: 3600 * NS_SEC,
    },
    SampleCfg {
        label: "2h",
        ns: 7200 * NS_SEC,
    },
    SampleCfg {
        label: "1d",
        ns: NS_DAY,
    },
    SampleCfg {
        label: "1w",
        ns: 7 * NS_DAY,
    },
];

/// (key values, [(bucket, aggregate values)]) per SAMPLE BY key.
type PerKeyGroups = Vec<(Vec<Value>, Vec<(i64, Vec<Value>)>)>;
/// (sym, qty) groups for the GROUP BY sym, qty template.
type SymQtyGroups<'a> = Vec<((Option<String>, Option<i64>), Vec<&'a Row>)>;
/// (left ts, left id, right ts, right id, output row) sort keys for
/// the JOIN templates (right parts are None on LEFT JOIN misses).
type JoinKeyedRow = (i64, i64, Option<i64>, Option<i64>, Vec<Value>);

#[derive(Clone, Copy, PartialEq, Eq)]
enum SampleKey {
    NoneK,
    Sym,
    Qty,
    SymQty,
}

impl SampleKey {
    fn of(self, r: &Row) -> Vec<Value> {
        match self {
            SampleKey::NoneK => Vec::new(),
            SampleKey::Sym => vec![v_sym(&r.sym)],
            SampleKey::Qty => vec![v_opt_long(r.qty)],
            SampleKey::SymQty => vec![v_sym(&r.sym), v_opt_long(r.qty)],
        }
    }
    fn sql_cols(self) -> &'static str {
        match self {
            SampleKey::NoneK => "",
            SampleKey::Sym => "sym, ",
            SampleKey::Qty => "qty, ",
            SampleKey::SymQty => "sym, qty, ",
        }
    }
    fn order_sql(self) -> &'static str {
        match self {
            SampleKey::NoneK => "",
            SampleKey::Sym => ", sym",
            SampleKey::Qty => ", qty",
            SampleKey::SymQty => ", sym, qty",
        }
    }
}

fn cmp_value_vec(a: &[Value], b: &[Value]) -> Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        let o = x.cmp_value(y);
        if o != Ordering::Equal {
            return o;
        }
    }
    Ordering::Equal
}

fn keys_eq(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| values_eq(x, y))
}

fn sample_groups(
    filtered: &[&Row],
    interval: i64,
    align_first: bool,
    key_mode: SampleKey,
) -> Vec<(i64, Vec<Value>, Aggs)> {
    // Anchors per key group for ALIGN TO FIRST OBSERVATION.
    let mut anchors: Vec<(Vec<Value>, i64)> = Vec::new();
    if align_first {
        for r in filtered {
            let key = key_mode.of(r);
            match anchors.iter_mut().find(|(k, _)| keys_eq(k, &key)) {
                Some((_, a)) => *a = (*a).min(r.ts),
                None => anchors.push((key, r.ts)),
            }
        }
    }
    let mut groups: Vec<(i64, Vec<Value>, Vec<&Row>)> = Vec::new();
    for r in filtered {
        let key = key_mode.of(r);
        let anchor = if align_first {
            anchors
                .iter()
                .find(|(k, _)| keys_eq(k, &key))
                .map(|(_, a)| *a)
                .unwrap_or(r.ts)
        } else if interval % (7 * NS_DAY) == 0 {
            // Calendar weeks are ISO Monday weeks anchored at
            // 1969-12-29 (epoch day -3), not epoch-Thursday grids.
            -3 * NS_DAY
        } else {
            0
        };
        let bucket = anchor + (r.ts - anchor).div_euclid(interval) * interval;
        match groups
            .iter_mut()
            .find(|(b, k, _)| *b == bucket && keys_eq(k, &key))
        {
            Some((_, _, rows)) => rows.push(r),
            None => groups.push((bucket, key, vec![r])),
        }
    }
    let mut out: Vec<(i64, Vec<Value>, Aggs)> = groups
        .into_iter()
        .map(|(b, k, rows)| (b, k, Aggs::of(&rows)))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| cmp_value_vec(&a.1, &b.1)));
    out
}

fn sample_agg_values(aggs: &Aggs) -> Vec<Value> {
    vec![
        aggs.count_star(),
        aggs.count_px(),
        aggs.sum_qty(),
        aggs.avg_px(),
        aggs.min_px(),
        aggs.max_px(),
    ]
}

const SAMPLE_AGG_SQL: &str = "count(*), count(px), sum(qty), avg(px), min(px), max(px)";

fn template_sample(ds: &Dataset, rng: &mut Rng) -> Query {
    let cfg = *rng.pick(&INTERVALS);
    let key_mode = match rng.below(10) {
        0..=5 => SampleKey::Sym,
        6..=7 => SampleKey::NoneK,
        8 => SampleKey::Qty,
        _ => SampleKey::SymQty,
    };
    let pred: Option<Pred> = match rng.below(5) {
        0 => None,
        1 => Some(Pred::TsBetween(day_start(0), day_start(2))),
        2 => Some(Pred::SymIn(vec!["AAA".to_string(), "CCC".to_string()])),
        3 => Some(Pred::PxGt(15.0)),
        _ => Some(Pred::SymEq("ZZZ".to_string())),
    };
    // Occasionally: no ORDER BY (documented default bucket,key order)
    // or a descending bucket order.
    let order_variant = rng.below(4);
    let align_first = rng.chance(25) && matches!(key_mode, SampleKey::Sym | SampleKey::NoneK);
    let filtered = filter_rows(&ds.trades, &pred);
    let groups = sample_groups(&filtered, cfg.ns, align_first, key_mode);
    let mut expected: Vec<Vec<Value>> = Vec::new();
    for (bucket, keys, aggs) in &groups {
        let mut row = vec![Value::Timestamp(*bucket)];
        row.extend(keys.iter().cloned());
        row.extend(sample_agg_values(aggs));
        expected.push(row);
    }
    if order_variant == 2 {
        // ORDER BY ts DESC, keys ASC: sort by bucket desc, keys asc.
        let nkeys = key_mode
            .of(&Row {
                ts: 0,
                sym: None,
                px: Px::Null,
                qty: None,
                id: 0,
            })
            .len();
        expected.sort_by(|a, b| {
            b[0].cmp_value(&a[0])
                .then_with(|| cmp_value_vec(&a[1..1 + nkeys], &b[1..1 + nkeys]))
        });
    }
    let order_sql = match order_variant {
        2 => " ORDER BY ts DESC".to_string() + key_mode.order_sql(),
        1 => String::new(), // default order: bucket, then keys
        _ => " ORDER BY ts".to_string() + key_mode.order_sql(),
    };
    let limit_sql = if order_variant == 1 && rng.chance(50) {
        // LIMIT applies after the default-order sort.  Trim expected
        // to the first 3 rows to match.
        expected.truncate(3);
        " LIMIT 3"
    } else {
        ""
    };
    let align_sql = if align_first {
        " ALIGN TO FIRST OBSERVATION"
    } else {
        ""
    };
    let sql = format!(
        "SELECT ts, {}{SAMPLE_AGG_SQL} FROM trades{} SAMPLE BY {}{}{}{}",
        key_mode.sql_cols(),
        where_sql(&pred),
        cfg.label,
        align_sql,
        order_sql,
        limit_sql
    );
    Query {
        name: format!("sample_{}", cfg.label),
        sql,
        expected,
        unordered: false,
    }
}

fn div_round_half_away(num: i128, den: i128) -> i128 {
    if num >= 0 {
        (num + den / 2) / den
    } else {
        -((-num + den / 2) / den)
    }
}

/// Mirror of the engine's `interp_decimal_fill` (exec.rs): exact
/// i128 coefficient arithmetic at the common anchor scale when it
/// fits, else exact `Decimal` arithmetic rounded to that scale.
fn interp_decimal_oracle(a: &Decimal, b: &Decimal, step: i128, total: i128) -> Option<Decimal> {
    let s = a.scale().max(b.scale());
    if let (Some(ai), Some(bi)) = (a.coeff_i128_at_scale(s), b.coeff_i128_at_scale(s)) {
        let adj = div_round_half_away(bi.checked_sub(ai)?.checked_mul(step)?, total);
        return Some(Decimal::from_coeff16(ai.checked_add(adj)?, s));
    }
    let delta = b
        .sub(a)
        .ok()?
        .mul(&Decimal::from_i128(step))
        .ok()?
        .div(&Decimal::from_i128(total))
        .ok()?;
    Some(a.add(&delta).ok()?.round(s))
}

/// #312 oracle form: integer `Numeric` anchors interpolate
/// truncated toward zero to scale 0 (mirrors the engine helper).
fn interp_decimal_trunc_oracle(
    a: &Decimal,
    b: &Decimal,
    step: i128,
    total: i128,
) -> Option<Decimal> {
    let s = a.scale().max(b.scale());
    if let (Some(ai), Some(bi)) = (a.coeff_i128_at_scale(s), b.coeff_i128_at_scale(s)) {
        if total <= 0 {
            return Some(a.trunc(0));
        }
        let num = ai
            .checked_mul(total - step)?
            .checked_add(bi.checked_mul(step)?)?;
        return Some(Decimal::from_coeff16(num / total, s).trunc(0));
    }
    let delta = b
        .sub(a)
        .ok()?
        .mul(&Decimal::from_i128(step))
        .ok()?
        .div(&Decimal::from_i128(total))
        .ok()?;
    Some(a.add(&delta).ok()?.trunc(0))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FillKind {
    Null,
    Prev,
    Linear,
    Const0,
}

impl FillKind {
    fn sql(self) -> &'static str {
        match self {
            FillKind::Null => "FILL(NULL)",
            FillKind::Prev => "FILL(PREV)",
            FillKind::Linear => "FILL(LINEAR)",
            FillKind::Const0 => "FILL(0)",
        }
    }
}

/// LINEAR fill at `bucket`: interpolate each column between its
/// nearest numeric non-NULL anchors either side of the bucket
/// (constant-extend when only one side exists; fall back to the
/// previous observed value when a column has no anchors at all).
fn linear_fill_values(
    anchors: &[Vec<(i64, Value)>],
    prev: &[Value],
    bucket: i64,
    interval: i64,
) -> Vec<Value> {
    prev.iter()
        .enumerate()
        .map(|(j, pv)| {
            let col = &anchors[j];
            let pa = col.iter().rev().find(|(b, _)| *b < bucket);
            let na = col.iter().find(|(b, _)| *b > bucket);
            match (pa, na) {
                (Some((pb, pvv)), Some((nb, nvv))) => {
                    let step = (i128::from(bucket) - i128::from(*pb)) / i128::from(interval);
                    let total = (i128::from(*nb) - i128::from(*pb)) / i128::from(interval);
                    match (pvv, nvv) {
                        // #312: sum(qty) is the only Numeric column
                        // here and it is an integer aggregate:
                        // truncate toward zero to scale 0.
                        (Value::Numeric(a), Value::Numeric(b)) => {
                            interp_decimal_trunc_oracle(a, b, step, total)
                                .map(Value::Numeric)
                                .unwrap_or_else(|| pvv.clone())
                        }
                        (Value::Long(a), Value::Numeric(b)) => {
                            interp_decimal_oracle(&Decimal::from_i64(*a), b, step, total)
                                .map(Value::Numeric)
                                .unwrap_or_else(|| pvv.clone())
                        }
                        (Value::Numeric(a), Value::Long(b)) => {
                            interp_decimal_oracle(a, &Decimal::from_i64(*b), step, total)
                                .map(Value::Numeric)
                                .unwrap_or_else(|| pvv.clone())
                        }
                        (Value::Float(a), Value::Numeric(b)) => {
                            Value::Float(a + (b.to_f64() - a) * step as f64 / total as f64)
                        }
                        (Value::Numeric(a), Value::Float(b)) => {
                            Value::Float(a.to_f64() + (b - a.to_f64()) * step as f64 / total as f64)
                        }
                        // #312: integral columns (counts) stay
                        // integer; interpolate truncated toward zero.
                        (Value::Long(a), Value::Long(b)) => Value::Long(
                            ((*a as i128 * (total - step) + *b as i128 * step) / total) as i64,
                        ),
                        (Value::Float(a), Value::Float(b)) => {
                            Value::Float(a + (b - a) * step as f64 / total as f64)
                        }
                        (Value::Long(a), Value::Float(b)) => {
                            Value::Float(*a as f64 + (b - *a as f64) * step as f64 / total as f64)
                        }
                        (Value::Float(a), Value::Long(b)) => {
                            Value::Float(a + (*b as f64 - a) * step as f64 / total as f64)
                        }
                        _ => pvv.clone(),
                    }
                }
                (Some((_, pvv)), None) => pvv.clone(),
                (None, Some((_, nvv))) => nvv.clone(),
                (None, None) => pv.clone(),
            }
        })
        .collect()
}

fn fill_values(
    kind: FillKind,
    prev: &[Value],
    next: &[Value],
    step: i128,
    total: i128,
) -> Vec<Value> {
    const COUNT_IDX: [usize; 2] = [0, 1];
    match kind {
        FillKind::Null => prev
            .iter()
            .enumerate()
            .map(|(i, _)| {
                if COUNT_IDX.contains(&i) {
                    Value::Long(0)
                } else {
                    Value::Null
                }
            })
            .collect(),
        FillKind::Const0 => prev
            .iter()
            .map(|pv| match pv {
                // Engine fills with a zero of the column's result
                // type (sum(qty) is numeric since task N3).
                Value::Float(_) => Value::Float(0.0),
                Value::Numeric(_) => Value::Numeric(Decimal::from_i64(0)),
                _ => Value::Long(0),
            })
            .collect(),
        FillKind::Prev => prev.to_vec(),
        FillKind::Linear => prev
            .iter()
            .enumerate()
            .map(|(i, pv)| {
                let nv = next.get(i).cloned().unwrap_or(Value::Null);
                match (pv, &nv) {
                    // #312: counts truncate toward zero.
                    (Value::Long(a), Value::Long(b)) => Value::Long(
                        ((*a as i128 * (total - step) + *b as i128 * step) / total) as i64,
                    ),
                    (Value::Float(a), Value::Float(b)) => {
                        Value::Float(a + (b - a) * step as f64 / total as f64)
                    }
                    (Value::Long(a), Value::Float(b)) => {
                        Value::Float(*a as f64 + (b - *a as f64) * step as f64 / total as f64)
                    }
                    (Value::Float(a), Value::Long(b)) => {
                        Value::Float(a + (*b as f64 - a) * step as f64 / total as f64)
                    }
                    // Endpoint NULL (bucket with no usable values):
                    // the engine carries the previous value; keep the
                    // same convention here (see the report's
                    // convention notes).
                    _ => pv.clone(),
                }
            })
            .collect(),
    }
}

fn template_sample_fill(ds: &Dataset, rng: &mut Rng) -> Query {
    let cfg = *rng.pick(&INTERVALS[1..]);
    let kind = *rng.pick(&[
        FillKind::Null,
        FillKind::Prev,
        FillKind::Linear,
        FillKind::Const0,
    ]);
    let with_sym = rng.chance(75);
    let align_first = rng.chance(40);
    let pred: Option<Pred> = match rng.below(3) {
        0 => Some(Pred::TsBetween(day_start(0), day_start(2))),
        1 => Some(Pred::TsGe(day_start(0))),
        _ => None,
    };
    let filtered = filter_rows(&ds.trades, &pred);
    let key_mode = if with_sym {
        SampleKey::Sym
    } else {
        SampleKey::NoneK
    };
    let groups = sample_groups(&filtered, cfg.ns, align_first, key_mode);
    // Per key group, fill gaps between first and last observed bucket.
    let mut expected: Vec<Vec<Value>> = Vec::new();
    let mut per_key: PerKeyGroups = Vec::new();
    for (bucket, keys, aggs) in &groups {
        match per_key.iter_mut().find(|(k, _)| keys_eq(k, keys)) {
            Some((_, grows)) => grows.push((*bucket, sample_agg_values(aggs))),
            None => per_key.push((keys.clone(), vec![(*bucket, sample_agg_values(aggs))])),
        }
    }
    for (sym_keys, mut grows) in per_key {
        let sym = text_of(sym_keys.first().unwrap_or(&Value::Null));
        grows.sort_by_key(|(b, _)| *b);
        // #312: under LINEAR the count / integer-sum columns keep
        // their integer types, observed rows included; only the
        // interpolated values truncate toward zero (in
        // `linear_fill_values`).
        // LINEAR anchors (engine semantics, see README): per
        // aggregate column, observed numeric non-NULL values; a
        // NULL aggregate is "no measurement" and is skipped as an
        // interpolation endpoint.
        let nagg = grows.first().map_or(0, |(_, v)| v.len());
        let anchors: Vec<Vec<(i64, Value)>> = (0..nagg)
            .map(|j| {
                grows
                    .iter()
                    .filter_map(|(b, vals)| {
                        let v = vals.get(j)?.clone();
                        let numeric = match &v {
                            Value::Long(_) | Value::Float(_) => true,
                            Value::Numeric(d) => !d.is_special(),
                            _ => false,
                        };
                        numeric.then_some((*b, v))
                    })
                    .collect()
            })
            .collect();
        for seg in 0..grows.len() {
            if seg > 0 {
                let (pb, prev_agg) = &grows[seg - 1];
                let (nb, next_agg) = &grows[seg];
                let total = (nb - pb) / cfg.ns;
                let mut s: i64 = 1;
                while s < total {
                    let bucket = pb + s * cfg.ns;
                    let mut row = vec![Value::Timestamp(bucket)];
                    if with_sym {
                        row.push(v_sym(&sym));
                    }
                    if kind == FillKind::Linear {
                        row.extend(linear_fill_values(&anchors, prev_agg, bucket, cfg.ns));
                    } else {
                        row.extend(fill_values(
                            kind,
                            prev_agg,
                            next_agg,
                            i128::from(s),
                            i128::from(total),
                        ));
                    }
                    expected.push(row);
                    s += 1;
                }
            }
            let mut row = vec![Value::Timestamp(grows[seg].0)];
            if with_sym {
                row.push(v_sym(&sym));
            }
            row.extend(grows[seg].1.iter().cloned());
            expected.push(row);
        }
    }
    expected.sort_by(|a, b| {
        let o = a[0].cmp_value(&b[0]);
        if o != Ordering::Equal {
            return o;
        }
        if with_sym {
            cmp_opt(&text_of(&a[1]), &text_of(&b[1]), false)
        } else {
            Ordering::Equal
        }
    });
    let sym_sql = if with_sym { "sym, " } else { "" };
    let align_sql = if align_first {
        " ALIGN TO FIRST OBSERVATION"
    } else {
        ""
    };
    let sql = format!(
        "SELECT ts, {sym_sql}{SAMPLE_AGG_SQL} FROM trades{} SAMPLE BY {} {}{} ORDER BY ts{}",
        where_sql(&pred),
        cfg.label,
        kind.sql(),
        align_sql,
        if with_sym { ", sym" } else { "" }
    );
    Query {
        name: format!("sample_fill_{}_{}", cfg.label, kind.sql()),
        sql,
        expected,
        unordered: false,
    }
}

fn template_latest(ds: &Dataset, rng: &mut Rng) -> Query {
    let by_qty = rng.chance(35);
    let pred: Option<Pred> = match rng.below(4) {
        0 => None,
        1 => Some(Pred::QtyGe(3)),
        2 => Some(Pred::TsLt(day_start(2))),
        _ => Some(Pred::PxGt(20.0)),
    };
    let filtered = filter_rows(&ds.trades, &pred);
    // Winner per partition key: max ts, tie -> largest id (last stored).
    let mut best: BTreeMap<(Option<String>, Option<i64>), &Row> = BTreeMap::new();
    for r in &filtered {
        let key = (r.sym.clone(), if by_qty { r.qty } else { None });
        match best.get(&key) {
            Some(cur) if (cur.ts, cur.id) >= (r.ts, r.id) => {}
            _ => {
                best.insert(key, r);
            }
        }
    }
    let mut winners: Vec<&Row> = best.into_values().collect();
    winners.sort_by(|a, b| {
        let o = cmp_opt(&a.sym, &b.sym, false);
        if o != Ordering::Equal {
            return o;
        }
        if by_qty {
            cmp_opt(&a.qty, &b.qty, false)
        } else {
            Ordering::Equal
        }
    });
    // LATEST queries select (sym, ts, px, qty, id).
    let expected: Vec<Vec<Value>> = winners
        .iter()
        .map(|r| {
            vec![
                v_sym(&r.sym),
                Value::Timestamp(r.ts),
                v_opt_f64(r.px.opt()),
                v_opt_long(r.qty),
                Value::Long(r.id),
            ]
        })
        .collect();
    let part_sql = if by_qty {
        "PARTITION BY sym, qty"
    } else {
        "PARTITION BY sym"
    };
    let order_sql = if by_qty { "sym, qty" } else { "sym" };
    // WHERE placement for LATEST ON is after the clause (see .test files).
    let where_after = match &pred {
        None => String::new(),
        Some(p) => format!(" WHERE {}", p.sql()),
    };
    let sql = format!(
        "SELECT sym, ts, px, qty, id FROM trades LATEST ON ts {part_sql}{where_after} ORDER BY {order_sql}"
    );
    Query {
        name: "latest_on".to_string(),
        sql,
        expected,
        unordered: false,
    }
}

fn asof_match<'a>(
    left: &Row,
    quotes: &'a [Row],
    strict: bool,
    tol_ns: Option<i64>,
) -> Option<&'a Row> {
    let mut best: Option<&Row> = None;
    for q in quotes {
        let sym_eq = match (&left.sym, &q.sym) {
            (Some(a), Some(b)) => a == b,
            _ => false,
        };
        if !sym_eq {
            continue;
        }
        let ok = if strict {
            q.ts < left.ts
        } else {
            q.ts <= left.ts
        };
        if !ok {
            continue;
        }
        if let Some(tol) = tol_ns {
            if left.ts - q.ts > tol {
                continue;
            }
        }
        match best {
            Some(cur) if (cur.ts, cur.id) >= (q.ts, q.id) => {}
            _ => best = Some(q),
        }
    }
    best
}

fn template_asof(ds: &Dataset, rng: &mut Rng) -> Query {
    let variant = rng.below(5);
    let (strict, tol): (bool, Option<i64>) = match variant {
        0 => (false, None),
        1 => (
            false,
            Some(*rng.pick(&[60 * NS_SEC, 300 * NS_SEC, 3600 * NS_SEC])),
        ),
        2 => (true, None),
        3 => (false, Some(0)),
        _ => (false, Some(900 * NS_SEC)),
    };
    let agg_only = rng.chance(25);
    // Joined pairs (left row, maybe right row) in reference form.
    let mut pairs: Vec<(&Row, Option<&Row>)> = Vec::new();
    for l in &ds.trades {
        pairs.push((l, asof_match(l, &ds.quotes, strict, tol)));
    }
    if agg_only {
        let mut cnt_star: i64 = 0;
        let mut cnt_bid: i64 = 0;
        let mut sum_bid: Option<f64> = None;
        let mut diffs: Vec<f64> = Vec::new();
        for (l, m) in &pairs {
            cnt_star += 1;
            if let Some(q) = m {
                if let Some(b) = q.px.opt() {
                    cnt_bid += 1;
                    sum_bid = Some(sum_bid.map_or(b, |s| s + b));
                }
                if let (Some(lp), Some(bp)) = (l.px.opt(), q.px.opt()) {
                    diffs.push(lp - bp);
                }
            }
        }
        let expected = vec![vec![
            Value::Long(cnt_star),
            Value::Long(cnt_bid),
            v_opt_f64(sum_bid),
            if diffs.is_empty() {
                Value::Null
            } else {
                Value::Float(diffs.iter().sum::<f64>() / diffs.len() as f64)
            },
        ]];
        let join_sql = if strict {
            "LT JOIN quotes q ON (t.sym = q.sym)"
        } else {
            "ASOF JOIN quotes q ON (t.sym = q.sym)"
        };
        let tol_sql = match tol {
            Some(0) => " TOLERANCE 0s",
            Some(t) if t == 60 * NS_SEC => " TOLERANCE 1m",
            Some(t) if t == 300 * NS_SEC => " TOLERANCE 5m",
            Some(t) if t == 900 * NS_SEC => " TOLERANCE 15m",
            Some(_) => " TOLERANCE 1h",
            None => "",
        };
        let sql = format!(
            "SELECT count(*), count(q.px), sum(q.px), avg(t.px - q.px) \
             FROM trades t {join_sql}{tol_sql}"
        );
        // LT JOIN ignores tol in our variants (tol None when strict).
        return Query {
            name: "asof_agg".to_string(),
            sql,
            expected,
            unordered: false,
        };
    }
    let mut joined: Vec<Vec<Value>> = Vec::new();
    for (l, m) in &pairs {
        let mut row = vec![
            Value::Long(l.id),
            v_sym(&l.sym),
            Value::Timestamp(l.ts),
            v_opt_f64(l.px.opt()),
        ];
        match m {
            Some(q) => row.extend([v_opt_f64(q.px.opt()), Value::Long(q.id), v_opt_long(q.qty)]),
            None => row.extend([Value::Null, Value::Null, Value::Null]),
        }
        joined.push(row);
    }
    joined.sort_by(|a, b| {
        let o = a[2].cmp_value(&b[2]);
        if o != Ordering::Equal {
            return o;
        }
        let o = cmp_opt(&text_of(&a[1]), &text_of(&b[1]), false);
        if o != Ordering::Equal {
            return o;
        }
        a[0].cmp_value(&b[0])
    });
    let join_sql = if strict {
        "LT JOIN quotes q ON (t.sym = q.sym)"
    } else if variant == 2 {
        "ASOF JOIN quotes q ON (t.sym = q.sym AND q.ts < t.ts)"
    } else {
        "ASOF JOIN quotes q ON (t.sym = q.sym)"
    };
    let tol_sql = match tol {
        Some(0) => " TOLERANCE 0s",
        Some(t) if t == 60 * NS_SEC => " TOLERANCE 1m",
        Some(t) if t == 300 * NS_SEC => " TOLERANCE 5m",
        Some(t) if t == 900 * NS_SEC => " TOLERANCE 15m",
        Some(_) => " TOLERANCE 1h",
        None => "",
    };
    let sql = format!(
        "SELECT t.id, t.sym, t.ts, t.px, q.px, q.id, q.qty FROM trades t {join_sql}{tol_sql} \
         ORDER BY t.ts, t.sym, t.id"
    );
    Query {
        name: if strict {
            "lt_join".to_string()
        } else {
            "asof_join".to_string()
        },
        sql,
        expected: joined,
        unordered: false,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Bound {
    UnbPrec,
    Prec(i64),
    Curr,
    Foll(i64),
    UnbFoll,
}

impl Bound {
    fn sql(self) -> String {
        match self {
            Bound::UnbPrec => "UNBOUNDED PRECEDING".to_string(),
            Bound::Prec(n) => format!("{n} PRECEDING"),
            Bound::Curr => "CURRENT ROW".to_string(),
            Bound::Foll(n) => format!("{n} FOLLOWING"),
            Bound::UnbFoll => "UNBOUNDED FOLLOWING".to_string(),
        }
    }
    fn start(self, i: i64, n: i64) -> i64 {
        match self {
            Bound::UnbPrec => 0,
            Bound::Prec(k) => i - k,
            Bound::Curr => i,
            Bound::Foll(k) => i + k,
            Bound::UnbFoll => n,
        }
    }
    fn end(self, i: i64, n: i64) -> i64 {
        // Inclusive end index.
        match self {
            Bound::UnbPrec => -1,
            Bound::Prec(k) => i - k,
            Bound::Curr => i,
            Bound::Foll(k) => i + k,
            Bound::UnbFoll => n - 1,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WinOrder {
    TsAscIdAsc,
    TsDescIdDesc,
    TsDescIdAsc,
    PxAscIdAsc,
    PxDescIdAsc,
}

impl WinOrder {
    fn sql(self) -> &'static str {
        match self {
            WinOrder::TsAscIdAsc => "ts, id",
            WinOrder::TsDescIdDesc => "ts DESC, id DESC",
            WinOrder::TsDescIdAsc => "ts DESC, id",
            WinOrder::PxAscIdAsc => "px, id",
            WinOrder::PxDescIdAsc => "px DESC, id",
        }
    }
    fn cmp(self, a: &Row, b: &Row) -> Ordering {
        match self {
            WinOrder::TsAscIdAsc => a.ts.cmp(&b.ts).then(a.id.cmp(&b.id)),
            WinOrder::TsDescIdDesc => b.ts.cmp(&a.ts).then(b.id.cmp(&a.id)),
            WinOrder::TsDescIdAsc => b.ts.cmp(&a.ts).then(a.id.cmp(&b.id)),
            WinOrder::PxAscIdAsc => cmp_px(&a.px.opt(), &b.px.opt(), false).then(a.id.cmp(&b.id)),
            WinOrder::PxDescIdAsc => cmp_px(&a.px.opt(), &b.px.opt(), true).then(a.id.cmp(&b.id)),
        }
    }
}

fn win_agg(kind: &str, frame: &[&Row]) -> Value {
    let aggs = Aggs::of(frame);
    match kind {
        "sum(px)" => aggs.sum_px(),
        "avg(px)" => aggs.avg_px(),
        "count(px)" => aggs.count_px(),
        "count(*)" => aggs.count_star(),
        "min(px)" => aggs.min_px(),
        "max(px)" => aggs.max_px(),
        "sum(qty)" => aggs.sum_qty(),
        "first_value(px)" => match frame.first() {
            Some(r) => v_opt_f64(r.px.opt()),
            None => Value::Null,
        },
        "last_value(px)" => match frame.last() {
            Some(r) => v_opt_f64(r.px.opt()),
            None => Value::Null,
        },
        _ => unreachable!(),
    }
}

fn part_key(mode: u64, r: &Row) -> Vec<Value> {
    match mode {
        0 => vec![v_sym(&r.sym)],
        1 => vec![v_opt_long(r.qty)],
        3 => vec![v_sym(&r.sym), v_opt_long(r.qty)],
        _ => Vec::new(),
    }
}

fn part_sql(mode: u64) -> &'static str {
    match mode {
        0 => "PARTITION BY sym ",
        1 => "PARTITION BY qty ",
        3 => "PARTITION BY sym, qty ",
        _ => "",
    }
}

fn window_compute(
    filtered: &[&Row],
    part_mode: u64,
    order: WinOrder,
    lo: Bound,
    hi: Bound,
    func: &str,
) -> BTreeMap<i64, Value> {
    let mut parts: Vec<(Vec<Value>, Vec<&Row>)> = Vec::new();
    for r in filtered {
        let key = part_key(part_mode, r);
        match parts.iter_mut().find(|(k, _)| keys_eq(k, &key)) {
            Some((_, rows)) => rows.push(r),
            None => parts.push((key, vec![r])),
        }
    }
    let mut out: BTreeMap<i64, Value> = BTreeMap::new();
    for (_k, mut rows) in parts {
        rows.sort_by(|a, b| order.cmp(a, b));
        let n = rows.len() as i64;
        for (i, r) in rows.iter().enumerate() {
            let ii = i as i64;
            let s = lo.start(ii, n).max(0);
            let e = hi.end(ii, n).min(n - 1);
            let frame: Vec<&Row> = if s <= e && e >= 0 && s < n {
                rows[s as usize..=(e as usize)].to_vec()
            } else {
                Vec::new()
            };
            out.insert(r.id, win_agg(func, &frame));
        }
    }
    out
}

fn template_window_rows(ds: &Dataset, rng: &mut Rng) -> Query {
    let frames: [(Bound, Bound); 7] = [
        (Bound::UnbPrec, Bound::Curr),
        (Bound::Prec(2), Bound::Prec(1)),
        (Bound::Prec(1), Bound::Foll(1)),
        (Bound::Curr, Bound::UnbFoll),
        (Bound::UnbPrec, Bound::UnbFoll),
        (Bound::Prec(3), Bound::Foll(2)),
        (Bound::Curr, Bound::Foll(1)),
    ];
    let (lo, hi) = *rng.pick(&frames);
    let funcs_all = [
        "sum(px)",
        "avg(px)",
        "count(px)",
        "count(*)",
        "min(px)",
        "max(px)",
        "sum(qty)",
        "first_value(px)",
        "last_value(px)",
    ];
    let f1 = *rng.pick(&funcs_all);
    let mut f2 = *rng.pick(&funcs_all);
    while f2 == f1 {
        f2 = *rng.pick(&funcs_all);
    }
    let order = *rng.pick(&[
        WinOrder::TsAscIdAsc,
        WinOrder::TsDescIdDesc,
        WinOrder::TsDescIdAsc,
        WinOrder::PxAscIdAsc,
        WinOrder::PxDescIdAsc,
    ]);
    let pred: Option<Pred> = match rng.below(3) {
        0 => None,
        1 => Some(Pred::SymIn(vec!["AAA".to_string(), "BBB".to_string()])),
        _ => Some(Pred::PxGt(15.0)),
    };
    let filtered = filter_rows(&ds.trades, &pred);
    let part_mode = *rng.pick(&[0u64, 0, 1, 2, 3]);
    let multi_partition = rng.chance(45);
    let part2_mode = if multi_partition {
        *rng.pick(&[0u64, 1, 2, 3])
    } else {
        part_mode
    };
    let w1_by_id = window_compute(&filtered, part_mode, order, lo, hi, f1);
    let w2_by_id = window_compute(&filtered, part2_mode, order, lo, hi, f2);
    let mut expected: Vec<Vec<Value>> = Vec::new();
    for r in &filtered {
        let w1 = w1_by_id[&r.id].clone();
        let w2 = w2_by_id[&r.id].clone();
        expected.push(vec![
            v_sym(&r.sym),
            Value::Long(r.id),
            Value::Timestamp(r.ts),
            v_opt_f64(r.px.opt()),
            w1,
            w2,
        ]);
    }
    expected.sort_by(|a, b| {
        let o = cmp_opt(&text_of(&a[0]), &text_of(&b[0]), false);
        if o != Ordering::Equal {
            return o;
        }
        let o = a[2].cmp_value(&b[2]);
        if o != Ordering::Equal {
            return o;
        }
        a[1].cmp_value(&b[1])
    });
    let sql = format!(
        "SELECT sym, id, ts, px, {f1} OVER ({}ORDER BY {} ROWS BETWEEN {} AND {}) AS w1, \
         {f2} OVER ({}ORDER BY {} ROWS BETWEEN {} AND {}) AS w2 \
         FROM trades{} ORDER BY sym, ts, id",
        part_sql(part_mode),
        order.sql(),
        lo.sql(),
        hi.sql(),
        part_sql(part2_mode),
        order.sql(),
        lo.sql(),
        hi.sql(),
        where_sql(&pred)
    );
    Query {
        name: "window_rows".to_string(),
        sql,
        expected,
        unordered: false,
    }
}

fn template_window_rank_lag(ds: &Dataset, rng: &mut Rng) -> Query {
    let variant = rng.below(4);
    let desc = rng.chance(35);
    let order_sql = if desc { "ts DESC" } else { "ts" };
    let mut parts: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
    for r in &ds.trades {
        parts.entry(r.sym.clone()).or_default().push(r);
    }
    let mut computed: BTreeMap<i64, (Value, Value)> = BTreeMap::new();
    for (_s, mut rows) in parts {
        // Stable sort by ts only: ties keep id (insertion) order.
        if desc {
            rows.sort_by(|a, b| b.ts.cmp(&a.ts).then(a.id.cmp(&b.id)));
        } else {
            rows.sort_by(|a, b| a.ts.cmp(&b.ts).then(a.id.cmp(&b.id)));
        }
        match variant {
            0 => {
                // row_number / rank / dense_rank over ts (desc inverts ts ranks below).
                let mut prev_ts: Option<i64> = None;
                let mut rank: i64 = 0;
                let mut dense: i64 = 0;
                for (i, r) in rows.iter().enumerate() {
                    if prev_ts != Some(r.ts) {
                        dense += 1;
                        rank = i as i64 + 1;
                        prev_ts = Some(r.ts);
                    }
                    let _ = &rows;
                    computed.insert(r.id, (Value::Long(i as i64 + 1), Value::Long(rank)));
                    // dense stored in a side map below via second pass.
                    let _ = dense;
                }
                // dense_rank separate pass
                let mut prev_ts: Option<i64> = None;
                let mut dense: i64 = 0;
                for r in &rows {
                    if prev_ts != Some(r.ts) {
                        dense += 1;
                        prev_ts = Some(r.ts);
                    }
                    let e = computed.get_mut(&r.id).expect("ranked");
                    // Overwrite second value with dense for this variant?
                    // We keep (rn, rank) above; variant 0 selects rn+dense.
                    e.1 = Value::Long(dense);
                }
            }
            1 => {
                // Default frame: cumulative sum/avg over peers (same ts).
                let mut i = 0;
                while i < rows.len() {
                    let mut j = i;
                    while j + 1 < rows.len() && rows[j + 1].ts == rows[i].ts {
                        j += 1;
                    }
                    let frame: Vec<&Row> = rows[..=j].to_vec();
                    let sv = win_agg("sum(px)", &frame);
                    let av = win_agg("avg(px)", &frame);
                    for r in &rows[i..=j] {
                        computed.insert(r.id, (sv.clone(), av.clone()));
                    }
                    i = j + 1;
                }
            }
            3 => {
                // lag/lead with offset 0: the row itself.
                for r in &rows {
                    let own = v_opt_f64(r.px.opt());
                    computed.insert(r.id, (own.clone(), own));
                }
            }
            _ => {
                for (i, r) in rows.iter().enumerate() {
                    let lag = if i == 0 {
                        Value::Null
                    } else {
                        v_opt_f64(rows[i - 1].px.opt())
                    };
                    let lead = rows
                        .get(i + 2)
                        .map_or(Value::Float(-1.0), |x| v_opt_f64(x.px.opt()));
                    computed.insert(r.id, (lag, lead));
                }
            }
        }
    }
    let mut expected: Vec<Vec<Value>> = Vec::new();
    for r in &ds.trades {
        let (a, b) = computed[&r.id].clone();
        expected.push(vec![v_sym(&r.sym), Value::Long(r.id), a, b]);
    }
    expected.sort_by(|x, y| {
        let o = cmp_opt(&text_of(&x[0]), &text_of(&y[0]), false);
        if o != Ordering::Equal {
            return o;
        }
        x[1].cmp_value(&y[1])
    });
    let (name, sql) = match variant {
        0 => (
            "window_rank",
            format!(
                "SELECT sym, id, row_number() OVER (PARTITION BY sym ORDER BY {order_sql}) AS rn, \
                 dense_rank() OVER (PARTITION BY sym ORDER BY {order_sql}) AS dr \
                 FROM trades ORDER BY sym, id"
            ),
        ),
        1 => (
            "window_default_frame",
            format!(
                "SELECT sym, id, sum(px) OVER (PARTITION BY sym ORDER BY {order_sql}) AS s, \
                 avg(px) OVER (PARTITION BY sym ORDER BY {order_sql}) AS a \
                 FROM trades ORDER BY sym, id"
            ),
        ),
        3 => (
            "window_lag_lead_zero",
            format!(
                "SELECT sym, id, lag(px, 0) OVER (PARTITION BY sym ORDER BY {order_sql}) AS lg, \
                 lead(px, 0) OVER (PARTITION BY sym ORDER BY {order_sql}) AS ld \
                 FROM trades ORDER BY sym, id"
            ),
        ),
        _ => (
            "window_lag_lead",
            format!(
                "SELECT sym, id, lag(px) OVER (PARTITION BY sym ORDER BY {order_sql}) AS lg, \
                 lead(px, 2, -1.0) OVER (PARTITION BY sym ORDER BY {order_sql}) AS ld \
                 FROM trades ORDER BY sym, id"
            ),
        ),
    };
    Query {
        name: name.to_string(),
        sql,
        expected,
        unordered: false,
    }
}

fn template_order_limit(ds: &Dataset, rng: &mut Rng) -> Query {
    let variant = rng.below(4);
    let k = rng.below(9) as i64;
    let off = rng.below(4) as i64;
    let mut rows: Vec<&Row> = ds.trades.iter().collect();
    let (order_sql, name) = match variant {
        0 => {
            rows.sort_by(|a, b| b.ts.cmp(&a.ts).then(b.id.cmp(&a.id)));
            ("ts DESC, id DESC", "order_limit_ts_desc")
        }
        1 => {
            rows.sort_by(|a, b| cmp_px(&a.px.opt(), &b.px.opt(), true).then(a.id.cmp(&b.id)));
            ("px DESC, id", "order_limit_px_desc")
        }
        2 => {
            rows.sort_by(|a, b| {
                cmp_opt(&a.sym, &b.sym, true)
                    .then(a.ts.cmp(&b.ts))
                    .then(a.id.cmp(&b.id))
            });
            ("sym DESC, ts, id", "order_limit_sym_desc")
        }
        _ => {
            rows.sort_by(|a, b| cmp_px(&a.px.opt(), &b.px.opt(), false).then(a.id.cmp(&b.id)));
            ("px, id", "order_limit_px_asc")
        }
    };
    let expected: Vec<Vec<Value>> = rows
        .iter()
        .skip(off as usize)
        .take(k as usize)
        .map(|r| row_trade(r))
        .collect();
    let sql = format!(
        "SELECT ts, sym, px, qty, id FROM trades ORDER BY {order_sql} LIMIT {k} OFFSET {off}"
    );
    Query {
        name: name.to_string(),
        sql,
        expected,
        unordered: false,
    }
}

fn template_topk_single(ds: &Dataset, rng: &mut Rng) -> Query {
    // Single-key ORDER BY ts: exact across layouts only with unique ts.
    let desc = rng.chance(50);
    let k = 1 + rng.below(6) as i64;
    let off = if rng.chance(30) {
        rng.below(3) as i64
    } else {
        0
    };
    let mut rows: Vec<&Row> = ds.trades.iter().collect();
    if desc {
        rows.sort_by(|a, b| b.ts.cmp(&a.ts).then(a.id.cmp(&b.id)));
    } else {
        rows.sort_by(|a, b| a.ts.cmp(&b.ts).then(a.id.cmp(&b.id)));
    }
    let expected: Vec<Vec<Value>> = rows
        .iter()
        .skip(off as usize)
        .take(k as usize)
        .map(|r| row_trade(r))
        .collect();
    let sql = format!(
        "SELECT ts, sym, px, qty, id FROM trades ORDER BY ts {} LIMIT {k} OFFSET {off}",
        if desc { "DESC" } else { "ASC" }
    );
    Query {
        name: "topk_single_ts".to_string(),
        sql,
        expected,
        unordered: false,
    }
}

fn median_of(vals: &[f64]) -> Option<f64> {
    if vals.is_empty() {
        return None;
    }
    let mut v = vals.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
    let n = v.len();
    if n % 2 == 1 {
        Some(v[n / 2])
    } else {
        Some((v[n / 2 - 1] + v[n / 2]) / 2.0)
    }
}

fn template_groupby_ext(ds: &Dataset, rng: &mut Rng) -> Query {
    let variant = rng.below(5);
    match variant {
        0 => {
            // GROUP BY sym, qty (both nullable keys).
            let mut groups: SymQtyGroups<'_> = Vec::new();
            for r in &ds.trades {
                let key = (r.sym.clone(), r.qty);
                match groups.iter_mut().find(|(k, _)| *k == key) {
                    Some((_, rows)) => rows.push(r),
                    None => groups.push((key, vec![r])),
                }
            }
            groups.sort_by(|a, b| {
                cmp_opt(&a.0 .0, &b.0 .0, false).then_with(|| cmp_opt(&a.0 .1, &b.0 .1, false))
            });
            let expected: Vec<Vec<Value>> = groups
                .iter()
                .map(|(k, rows)| {
                    let a = Aggs::of(rows);
                    vec![
                        v_sym(&k.0),
                        v_opt_long(k.1),
                        a.count_star(),
                        a.sum_px(),
                        a.avg_px(),
                    ]
                })
                .collect();
            Query {
                name: "groupby_sym_qty".to_string(),
                sql: "SELECT sym, qty, count(*), sum(px), avg(px) FROM trades \
                      GROUP BY sym, qty ORDER BY sym, qty"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
        1 => {
            // GROUP BY date_trunc('hour', ts).
            let hour_ns = 3600 * NS_SEC;
            let mut groups: BTreeMap<i64, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                let h = r.ts - r.ts.rem_euclid(hour_ns);
                groups.entry(h).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = groups
                .iter()
                .map(|(h, rows)| {
                    let a = Aggs::of(rows);
                    vec![
                        Value::Timestamp(*h),
                        a.count_star(),
                        a.sum_px(),
                        a.avg_px(),
                        a.count_px(),
                    ]
                })
                .collect();
            Query {
                name: "groupby_trunc_hour".to_string(),
                sql: "SELECT date_trunc('hour', ts) AS h, count(*), sum(px), avg(px), count(px) \
                      FROM trades GROUP BY h ORDER BY h"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
        2 => {
            // Distinct counts, population stddev/variance, median by sym.
            let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                groups.entry(r.sym.clone()).or_default().push(r);
            }
            let mut expected: Vec<Vec<Value>> = Vec::new();
            for (sym, aggs) in group_agg_rows(&groups) {
                let distinct_qty = {
                    let mut seen: Vec<i64> = Vec::new();
                    for r in &groups[&sym] {
                        if let (Some(_), Some(q)) = (r.px.opt(), r.qty) {
                            if !seen.contains(&q) {
                                seen.push(q);
                            }
                        }
                    }
                    // count(distinct qty): null qty rows skipped; the
                    // qty above is paired with non-null px only in this
                    // loop guard -- recompute properly below.
                    let _ = seen;
                    let mut s: Vec<i64> = Vec::new();
                    for r in &groups[&sym] {
                        if let Some(q) = r.qty {
                            if !s.contains(&q) {
                                s.push(q);
                            }
                        }
                    }
                    s.len() as i64
                };
                let distinct_px = {
                    let mut s: Vec<f64> = Vec::new();
                    for r in &groups[&sym] {
                        if let Some(p) = r.px.opt() {
                            if !s.contains(&p) {
                                s.push(p);
                            }
                        }
                    }
                    s.len() as i64
                };
                let (var_pop, std_pop) = if aggs.px_vals.is_empty() {
                    (Value::Null, Value::Null)
                } else {
                    let mean = aggs.px_vals.iter().sum::<f64>() / aggs.px_vals.len() as f64;
                    let var = aggs
                        .px_vals
                        .iter()
                        .map(|x| (x - mean) * (x - mean))
                        .sum::<f64>()
                        / aggs.px_vals.len() as f64;
                    (Value::Float(var), Value::Float(var.sqrt()))
                };
                expected.push(vec![
                    v_sym(&sym),
                    Value::Long(distinct_px),
                    Value::Long(distinct_qty),
                    var_pop,
                    std_pop,
                    v_opt_f64(median_of(&aggs.px_vals)),
                ]);
            }
            Query {
                name: "groupby_distinct_stats".to_string(),
                sql: "SELECT sym, count(DISTINCT px), count(DISTINCT qty), var_pop(px), \
                      stddev_pop(px), median(px) FROM trades GROUP BY sym ORDER BY sym"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
        4 => {
            // GROUP BY date_trunc(unit, ts), PostgreSQL semantics
            // (week = ISO Monday).  Hand-computed boundary cases
            // live in `date_trunc_calendar_boundaries`.
            let unit = *rng.pick(&["day", "week", "month", "quarter", "year"]);
            let trunc_ref = |ts: i64| -> i64 {
                let days = ts.div_euclid(NS_DAY);
                match unit {
                    "week" => {
                        let dow = (days + 3).rem_euclid(7);
                        (days - dow) * NS_DAY
                    }
                    "month" | "quarter" | "year" => {
                        let (y, m, _) = civil_from_days(days);
                        let tm = match unit {
                            "year" => 1,
                            "quarter" => (i64::from(m) - 1) / 3 * 3 + 1,
                            _ => i64::from(m),
                        };
                        days_from_civil(y, tm, 1) * NS_DAY
                    }
                    _ => ts - ts.rem_euclid(NS_DAY),
                }
            };
            let mut groups: BTreeMap<i64, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                let d = trunc_ref(r.ts);
                groups.entry(d).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = groups
                .iter()
                .map(|(d, rows)| {
                    let a = Aggs::of(rows);
                    vec![
                        Value::Timestamp(*d),
                        a.count_star(),
                        a.sum_px(),
                        a.count_px(),
                    ]
                })
                .collect();
            Query {
                name: format!("groupby_trunc_{unit}"),
                sql: format!(
                    "SELECT date_trunc('{unit}', ts) AS d, count(*), sum(px), count(px) \
                     FROM trades GROUP BY d ORDER BY d"
                ),
                expected,
                unordered: false,
            }
        }
        _ => {
            // GROUP BY qty only.
            let mut groups: Vec<(Option<i64>, Vec<&Row>)> = Vec::new();
            for r in &ds.trades {
                match groups.iter_mut().find(|(k, _)| *k == r.qty) {
                    Some((_, rows)) => rows.push(r),
                    None => groups.push((r.qty, vec![r])),
                }
            }
            groups.sort_by(|a, b| cmp_opt(&a.0, &b.0, false));
            let expected: Vec<Vec<Value>> = groups
                .iter()
                .map(|(k, rows)| {
                    let a = Aggs::of(rows);
                    vec![v_opt_long(*k), a.count_star(), a.sum_qty(), a.avg_px()]
                })
                .collect();
            Query {
                name: "groupby_qty".to_string(),
                sql: "SELECT qty, count(*), sum(qty), avg(px) FROM trades \
                      GROUP BY qty ORDER BY qty"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
    }
}

fn asof_match_filtered<'a>(
    left: &Row,
    quotes: &'a [Row],
    strict: bool,
    tol_ns: Option<i64>,
    residual: &dyn Fn(&Row, &Row) -> bool,
    with_sym_key: bool,
) -> Option<&'a Row> {
    let mut best: Option<&Row> = None;
    for q in quotes {
        if with_sym_key {
            let sym_eq = match (&left.sym, &q.sym) {
                (Some(a), Some(b)) => a == b,
                _ => false,
            };
            if !sym_eq {
                continue;
            }
        }
        let ok = if strict {
            q.ts < left.ts
        } else {
            q.ts <= left.ts
        };
        if !ok {
            continue;
        }
        if let Some(tol) = tol_ns {
            if left.ts - q.ts > tol {
                continue;
            }
        }
        if !residual(left, q) {
            continue;
        }
        match best {
            Some(cur) if (cur.ts, cur.id) >= (q.ts, q.id) => {}
            _ => best = Some(q),
        }
    }
    best
}

fn template_asof_extra(ds: &Dataset, rng: &mut Rng) -> Query {
    let variant = rng.below(4);
    match variant {
        0 => {
            // Residual right-side predicate.
            let strict = rng.chance(30);
            let pairs: Vec<(&Row, Option<&Row>)> = ds
                .trades
                .iter()
                .map(|l| {
                    (
                        l,
                        asof_match_filtered(
                            l,
                            &ds.quotes,
                            strict,
                            None,
                            &|_, q| q.qty.is_some_and(|x| x >= 3),
                            true,
                        ),
                    )
                })
                .collect();
            let mut joined: Vec<Vec<Value>> = pairs
                .iter()
                .map(|(l, m)| {
                    let mut row = vec![
                        Value::Long(l.id),
                        Value::Timestamp(l.ts),
                        v_opt_f64(l.px.opt()),
                    ];
                    match m {
                        Some(q) => row.extend([v_opt_f64(q.px.opt()), Value::Long(q.id)]),
                        None => row.extend([Value::Null, Value::Null]),
                    }
                    row
                })
                .collect();
            joined.sort_by(|a, b| a[1].cmp_value(&b[1]).then(a[0].cmp_value(&b[0])));
            let join = if strict {
                "LT JOIN quotes q ON (t.sym = q.sym AND q.qty >= 3)"
            } else {
                "ASOF JOIN quotes q ON (t.sym = q.sym AND q.qty >= 3)"
            };
            Query {
                name: "asof_residual".to_string(),
                sql: format!(
                    "SELECT t.id, t.ts, t.px, q.px, q.id FROM trades t {join} ORDER BY t.ts, t.id"
                ),
                expected: joined,
                unordered: false,
            }
        }
        1 => {
            // Extra equality key on qty.
            let pairs: Vec<(&Row, Option<&Row>)> = ds
                .trades
                .iter()
                .map(|l| {
                    (
                        l,
                        asof_match_filtered(
                            l,
                            &ds.quotes,
                            false,
                            None,
                            &|l, q| matches!((l.qty, q.qty), (Some(a), Some(b)) if a == b),
                            true,
                        ),
                    )
                })
                .collect();
            let mut joined: Vec<Vec<Value>> = pairs
                .iter()
                .map(|(l, m)| {
                    let mut row = vec![Value::Long(l.id), v_sym(&l.sym), Value::Timestamp(l.ts)];
                    match m {
                        Some(q) => row.extend([v_opt_f64(q.px.opt()), Value::Long(q.id)]),
                        None => row.extend([Value::Null, Value::Null]),
                    }
                    row
                })
                .collect();
            joined.sort_by(|a, b| {
                a[2].cmp_value(&b[2])
                    .then_with(|| cmp_opt(&text_of(&a[1]), &text_of(&b[1]), false))
                    .then(a[0].cmp_value(&b[0]))
            });
            Query {
                name: "asof_qty_key".to_string(),
                sql: "SELECT t.id, t.sym, t.ts, q.px, q.id FROM trades t \
                      ASOF JOIN quotes q ON (t.sym = q.sym AND t.qty = q.qty) \
                      ORDER BY t.ts, t.sym, t.id"
                    .to_string(),
                expected: joined,
                unordered: false,
            }
        }
        2 => {
            // ASOF aggregate grouped by left sym.
            let mut groups: BTreeMap<Option<String>, Vec<(f64, Option<f64>)>> = BTreeMap::new();
            for l in &ds.trades {
                let m = asof_match_filtered(
                    l,
                    &ds.quotes,
                    false,
                    Some(3600 * NS_SEC),
                    &|_, _| true,
                    true,
                );
                let bid = m.and_then(|q| q.px.opt());
                groups
                    .entry(l.sym.clone())
                    .or_default()
                    .push((l.px.opt().unwrap_or(0.0), bid));
            }
            let mut keys: Vec<Option<String>> = groups.keys().cloned().collect();
            keys.sort_by(|a, b| cmp_opt(a, b, false));
            let expected: Vec<Vec<Value>> = keys
                .iter()
                .map(|k| {
                    let rows = &groups[k];
                    let cnt_bid = rows.iter().filter(|(_, b)| b.is_some()).count() as i64;
                    let sum_bid: Option<f64> =
                        rows.iter().filter_map(|(_, b)| *b).reduce(|a, b| a + b);
                    vec![
                        v_sym(k),
                        Value::Long(rows.len() as i64),
                        Value::Long(cnt_bid),
                        v_opt_f64(sum_bid),
                    ]
                })
                .collect();
            Query {
                name: "asof_groupby_sym".to_string(),
                sql: "SELECT t.sym, count(*), count(q.px), sum(q.px) FROM trades t \
                      ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 1h \
                      GROUP BY t.sym ORDER BY t.sym"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
        _ => {
            // Latest-on with an unknown-symbol filter: empty result.
            Query {
                name: "latest_empty".to_string(),
                sql: "SELECT sym, ts, px, qty, id FROM trades LATEST ON ts \
                      PARTITION BY sym WHERE sym = 'ZZZ' ORDER BY sym"
                    .to_string(),
                expected: Vec::new(),
                unordered: false,
            }
        }
    }
}

fn template_empty_shapes(_ds: &Dataset, rng: &mut Rng) -> Query {
    // Impossible filter ('ZZZ' never inserted): SAMPLE BY (with or
    // without FILL) and GROUP BY must return zero rows.  The
    // ungrouped-aggregate-on-empty case is covered by
    // template_global_agg.
    match rng.below(3) {
        0 => Query {
            name: "sample_empty".to_string(),
            sql: "SELECT ts, sym, count(*), sum(px) FROM trades WHERE sym = 'ZZZ' \
                  SAMPLE BY 15m ORDER BY ts, sym"
                .to_string(),
            expected: Vec::new(),
            unordered: false,
        },
        1 => Query {
            name: "sample_fill_empty".to_string(),
            sql: "SELECT ts, sym, count(*), sum(px) FROM trades WHERE sym = 'ZZZ' \
                  SAMPLE BY 15m FILL(NULL) ORDER BY ts, sym"
                .to_string(),
            expected: Vec::new(),
            unordered: false,
        },
        _ => Query {
            name: "groupby_empty".to_string(),
            sql: "SELECT sym, count(*), sum(px) FROM trades WHERE sym = 'ZZZ' \
                  GROUP BY sym ORDER BY sym"
                .to_string(),
            expected: Vec::new(),
            unordered: false,
        },
    }
}

/// Round-half-to-even for the CAST(float AS LONG) reference
/// (PostgreSQL `rint` semantics, matching the engine).
fn rint_i64(x: f64) -> i64 {
    x.round_ties_even() as i64
}

fn template_join(ds: &Dataset, rng: &mut Rng) -> Query {
    let variant = rng.below(4);
    let left = variant >= 2;
    let residual: Option<f64> = match variant {
        1 => Some(*rng.pick(&[15.0, 40.0, 100.0])),
        3 => Some(*rng.pick(&[15.0, 40.0])),
        _ => None,
    };
    // (t.ts, t.id, q.ts, q.id, row) — q parts None for LEFT misses.
    let mut keyed: Vec<JoinKeyedRow> = Vec::new();
    for t in &ds.trades {
        let mut matched = false;
        for q in &ds.quotes {
            let sym_eq = matches!((&t.sym, &q.sym), (Some(a), Some(b)) if a == b);
            if !sym_eq {
                continue;
            }
            if let Some(thr) = residual {
                if !q.px.opt().is_some_and(|p| p > thr) {
                    continue;
                }
            }
            matched = true;
            keyed.push((
                t.ts,
                t.id,
                Some(q.ts),
                Some(q.id),
                vec![
                    Value::Long(t.id),
                    v_sym(&t.sym),
                    Value::Timestamp(t.ts),
                    v_opt_f64(t.px.opt()),
                    Value::Long(q.id),
                    v_sym(&q.sym),
                    Value::Timestamp(q.ts),
                    v_opt_f64(q.px.opt()),
                ],
            ));
        }
        if left && !matched {
            keyed.push((
                t.ts,
                t.id,
                None,
                None,
                vec![
                    Value::Long(t.id),
                    v_sym(&t.sym),
                    Value::Timestamp(t.ts),
                    v_opt_f64(t.px.opt()),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ],
            ));
        }
    }
    keyed.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then(a.1.cmp(&b.1))
            .then_with(|| cmp_opt(&a.2, &b.2, false))
            .then_with(|| cmp_opt(&a.3, &b.3, false))
    });
    let expected: Vec<Vec<Value>> = keyed.into_iter().map(|(_, _, _, _, r)| r).collect();
    let join_kw = if left { "LEFT JOIN" } else { "JOIN" };
    let res_sql = match residual {
        Some(thr) => format!(" AND q.px > {thr}"),
        None => String::new(),
    };
    Query {
        name: format!("join_{}", if left { "left" } else { "inner" }),
        sql: format!(
            "SELECT t.id, t.sym, t.ts, t.px, q.id, q.sym, q.ts, q.px \
             FROM trades t {join_kw} quotes q ON t.sym = q.sym{res_sql} \
             ORDER BY t.ts, t.id, q.ts, q.id"
        ),
        expected,
        unordered: false,
    }
}

fn template_subquery(ds: &Dataset, rng: &mut Rng) -> Query {
    match rng.below(4) {
        0 => {
            // Scalar subquery in WHERE (avg over one symbol).
            let sym = *rng.pick(&["AAA", "BBB", "CCC", "ZZZ"]);
            let vals: Vec<f64> = ds
                .trades
                .iter()
                .filter(|r| r.sym.as_deref() == Some(sym))
                .filter_map(|r| r.px.opt())
                .collect();
            let avg: Option<f64> = if vals.is_empty() {
                None
            } else {
                Some(vals.iter().sum::<f64>() / vals.len() as f64)
            };
            let mut keyed: Vec<(i64, i64, Vec<Value>)> = Vec::new();
            for r in &ds.trades {
                if let (Some(px), Some(a)) = (r.px.opt(), avg) {
                    if px > a {
                        keyed.push((r.ts, r.id, vec![Value::Long(r.id), Value::Float(px)]));
                    }
                }
            }
            keyed.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
            Query {
                name: "subq_scalar_where".to_string(),
                sql: format!(
                    "SELECT id, px FROM trades WHERE px > \
                     (SELECT avg(px) FROM trades WHERE sym = '{sym}') ORDER BY ts, id"
                ),
                expected: keyed.into_iter().map(|(_, _, r)| r).collect(),
                unordered: false,
            }
        }
        1 => {
            // IN / NOT IN subquery with full 3VL (quotes may hold a
            // NULL sym, which makes NOT IN never-true).
            let negated = rng.chance(50);
            let thr = *rng.pick(&[15.0, 25.0, 40.0, 100.0]);
            let set_syms: Vec<Option<String>> = ds
                .quotes
                .iter()
                .filter(|q| q.px.opt().is_some_and(|p| p > thr))
                .map(|q| q.sym.clone())
                .collect();
            let has_null = set_syms.iter().any(Option::is_none);
            let mut keyed: Vec<(i64, i64, Vec<Value>)> = Vec::new();
            for r in &ds.trades {
                let keep = match &r.sym {
                    Some(s) => {
                        let eq = set_syms.iter().any(|x| x.as_ref() == Some(s));
                        if negated {
                            !eq && !has_null
                        } else {
                            eq
                        }
                    }
                    None => false,
                };
                if keep {
                    keyed.push((r.ts, r.id, vec![Value::Long(r.id)]));
                }
            }
            keyed.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
            Query {
                name: if negated {
                    "subq_not_in".to_string()
                } else {
                    "subq_in".to_string()
                },
                sql: format!(
                    "SELECT id FROM trades WHERE sym {}IN \
                     (SELECT sym FROM quotes WHERE px > {thr}) ORDER BY ts, id",
                    if negated { "NOT " } else { "" }
                ),
                expected: keyed.into_iter().map(|(_, _, r)| r).collect(),
                unordered: false,
            }
        }
        2 => {
            // FROM-subquery (grouped) with an outer filter.
            let k = rng.below(4) as i64;
            let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                groups.entry(r.sym.clone()).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = group_agg_rows(&groups)
                .into_iter()
                .filter(|(_, a)| matches!(a.count_star(), Value::Long(c) if c >= k))
                .map(|(sym, a)| vec![v_sym(&sym), a.count_star(), a.sum_px()])
                .collect();
            Query {
                name: "subq_from".to_string(),
                sql: format!(
                    "SELECT sym, c, s FROM (SELECT sym, count(*) AS c, sum(px) AS s \
                     FROM trades GROUP BY sym) d WHERE c >= {k} ORDER BY sym"
                ),
                expected,
                unordered: false,
            }
        }
        _ => {
            // Scalar subquery in the SELECT list.
            let mx = ds.quotes.iter().filter_map(|q| q.px.opt()).reduce(f64::max);
            let mut rows_sorted: Vec<&Row> = ds.trades.iter().collect();
            rows_sorted.sort_by_key(|r| r.id);
            let expected: Vec<Vec<Value>> = rows_sorted
                .iter()
                .map(|r| vec![Value::Long(r.id), v_opt_f64(mx)])
                .collect();
            Query {
                name: "subq_scalar_select".to_string(),
                sql: "SELECT id, (SELECT max(px) FROM quotes) AS mx FROM trades ORDER BY id"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
    }
}

fn template_cte(ds: &Dataset, rng: &mut Rng) -> Query {
    match rng.below(2) {
        0 => {
            let k = 1 + rng.below(3) as i64;
            let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                groups.entry(r.sym.clone()).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = group_agg_rows(&groups)
                .into_iter()
                .filter(|(_, a)| matches!(a.count_star(), Value::Long(c) if c >= k))
                .map(|(sym, a)| vec![v_sym(&sym), a.count_star()])
                .collect();
            Query {
                name: "cte_groupby".to_string(),
                sql: format!(
                    "WITH a AS (SELECT sym, count(*) AS c FROM trades GROUP BY sym) \
                     SELECT sym, c FROM a WHERE c >= {k} ORDER BY sym"
                ),
                expected,
                unordered: false,
            }
        }
        _ => {
            let thr = *rng.pick(&[15.0, 30.0, 40.0, 100.0]);
            let mut keyed: Vec<(i64, i64, Vec<Value>)> = Vec::new();
            for r in &ds.trades {
                if r.px.opt().is_some_and(|p| p >= thr) {
                    keyed.push((r.ts, r.id, vec![Value::Long(r.id)]));
                }
            }
            keyed.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
            Query {
                name: "cte_filter".to_string(),
                sql: format!(
                    "WITH big AS (SELECT sym, px, ts, id FROM trades WHERE px >= {thr}) \
                     SELECT id FROM big ORDER BY ts, id"
                ),
                expected: keyed.into_iter().map(|(_, _, r)| r).collect(),
                unordered: false,
            }
        }
    }
}

fn template_distinct(ds: &Dataset, rng: &mut Rng) -> Query {
    match rng.below(3) {
        0 => {
            let mut vals: Vec<Option<String>> = ds.trades.iter().map(|r| r.sym.clone()).collect();
            vals.sort_by(|a, b| cmp_opt(a, b, false));
            vals.dedup();
            Query {
                name: "distinct_sym".to_string(),
                sql: "SELECT DISTINCT sym FROM trades ORDER BY sym".to_string(),
                expected: vals.iter().map(|s| vec![v_sym(s)]).collect(),
                unordered: false,
            }
        }
        1 => {
            let mut vals: Vec<(Option<String>, Option<i64>)> =
                ds.trades.iter().map(|r| (r.sym.clone(), r.qty)).collect();
            vals.sort_by(|a, b| {
                cmp_opt(&a.0, &b.0, false).then_with(|| cmp_opt(&a.1, &b.1, false))
            });
            vals.dedup();
            Query {
                name: "distinct_sym_qty".to_string(),
                sql: "SELECT DISTINCT sym, qty FROM trades ORDER BY sym, qty".to_string(),
                expected: vals
                    .iter()
                    .map(|(s, q)| vec![v_sym(s), v_opt_long(*q)])
                    .collect(),
                unordered: false,
            }
        }
        _ => {
            let mut vals: Vec<Option<f64>> = ds.trades.iter().map(|r| r.px.opt()).collect();
            vals.sort_by(|a, b| match (a, b) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (Some(x), Some(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
            });
            vals.dedup_by(|a, b| match (a, b) {
                (Some(x), Some(y)) => x == y,
                (None, None) => true,
                _ => false,
            });
            Query {
                name: "distinct_px".to_string(),
                sql: "SELECT DISTINCT px FROM trades ORDER BY px".to_string(),
                expected: vals.iter().map(|p| vec![v_opt_f64(*p)]).collect(),
                unordered: false,
            }
        }
    }
}

fn template_having(ds: &Dataset, rng: &mut Rng) -> Query {
    match rng.below(4) {
        0 => {
            let k = 1 + rng.below(5) as i64;
            let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                groups.entry(r.sym.clone()).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = group_agg_rows(&groups)
                .into_iter()
                .filter(|(_, a)| matches!(a.count_star(), Value::Long(c) if c >= k))
                .map(|(sym, a)| vec![v_sym(&sym), a.count_star()])
                .collect();
            Query {
                name: "having_count".to_string(),
                sql: format!(
                    "SELECT sym, count(*) FROM trades GROUP BY sym \
                     HAVING count(*) >= {k} ORDER BY sym"
                ),
                expected,
                unordered: false,
            }
        }
        1 => {
            let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                groups.entry(r.sym.clone()).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = group_agg_rows(&groups)
                .into_iter()
                .filter(|(_, a)| a.sum_px() != Value::Null)
                .map(|(sym, a)| vec![v_sym(&sym), a.sum_px()])
                .collect();
            Query {
                name: "having_sum_not_null".to_string(),
                sql: "SELECT sym, sum(px) FROM trades GROUP BY sym \
                      HAVING sum(px) IS NOT NULL ORDER BY sym"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
        2 => {
            let k = rng.below((ds.trades.len() + 3) as u64) as i64;
            let expected: Vec<Vec<Value>> = if (ds.trades.len() as i64) > k {
                vec![vec![Value::Long(ds.trades.len() as i64)]]
            } else {
                Vec::new()
            };
            Query {
                name: "having_ungrouped".to_string(),
                sql: format!("SELECT count(*) FROM trades HAVING count(*) > {k}"),
                expected,
                unordered: false,
            }
        }
        _ => {
            let thr = *rng.pick(&[10.0, 25.0, 40.0, 75.0]);
            let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                groups.entry(r.sym.clone()).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = group_agg_rows(&groups)
                .into_iter()
                .filter(|(_, a)| matches!(a.avg_px(), Value::Float(x) if x >= thr))
                .map(|(sym, a)| vec![v_sym(&sym), a.avg_px()])
                .collect();
            Query {
                name: "having_avg".to_string(),
                sql: format!(
                    "SELECT sym, avg(px) FROM trades GROUP BY sym \
                     HAVING avg(px) >= {thr} ORDER BY sym"
                ),
                expected,
                unordered: false,
            }
        }
    }
}

fn template_expr(ds: &Dataset, _rng: &mut Rng) -> Query {
    let mut rows_sorted: Vec<&Row> = ds.trades.iter().collect();
    rows_sorted.sort_by_key(|r| r.id);
    let expected: Vec<Vec<Value>> = rows_sorted
        .iter()
        .map(|r| {
            let px = r.px.opt();
            let px_qty: Value = match (px, r.qty) {
                (Some(p), Some(q)) => Value::Float(p + q as f64),
                _ => Value::Null,
            };
            let qty_half: Value = r.qty.map_or(Value::Null, |q| Value::Long(q / 2));
            let coalesce_px = px.map_or(Value::Float(-1.0), Value::Float);
            let coalesce_qty = Value::Long(r.qty.unwrap_or(-1));
            let upper: Value = match &r.sym {
                Some(s) => Value::Text(s.to_uppercase()),
                None => Value::Null,
            };
            let len: Value = r
                .sym
                .as_ref()
                .map_or(Value::Null, |s| Value::Long(s.chars().count() as i64));
            let cast_d: Value = r.qty.map_or(Value::Null, |q| Value::Float(q as f64));
            let cast_l: Value = px.map_or(Value::Null, |p| Value::Long(rint_i64(p)));
            let concat: Value = match &r.sym {
                Some(s) => Value::Text(format!("{s}!")),
                None => Value::Null,
            };
            let (greatest, least): (Value, Value) = {
                let mut vs: Vec<f64> = Vec::new();
                if let Some(p) = px {
                    vs.push(p);
                }
                if let Some(q) = r.qty {
                    vs.push(q as f64);
                }
                match vs.iter().copied().reduce(f64::max) {
                    Some(mx) => {
                        let mn = vs.iter().copied().reduce(f64::min).unwrap_or(mx);
                        (Value::Float(mx), Value::Float(mn))
                    }
                    None => (Value::Null, Value::Null),
                }
            };
            let case_v: Value = Value::Text(if r.qty.is_none() {
                "none".to_string()
            } else {
                "some".to_string()
            });
            vec![
                Value::Long(r.id),
                px_qty,
                qty_half,
                coalesce_px,
                coalesce_qty,
                upper,
                len,
                cast_d,
                cast_l,
                concat,
                greatest,
                least,
                case_v,
            ]
        })
        .collect();
    Query {
        name: "expr_mixed".to_string(),
        sql: "SELECT id, px + qty, qty / 2, coalesce(px, -1.0), coalesce(qty, -1), \
              upper(sym), length(sym), CAST(qty AS DOUBLE), CAST(px AS LONG), \
              sym || '!', greatest(px, qty), least(px, qty), \
              CASE WHEN qty IS NULL THEN 'none' ELSE 'some' END \
              FROM trades ORDER BY id"
            .to_string(),
        expected,
        unordered: false,
    }
}

fn template_null_order(ds: &Dataset, rng: &mut Rng) -> Query {
    // Explicit NULLS FIRST/LAST + LIMIT/OFFSET over a nullable key.
    let col = *rng.pick(&["px", "qty", "sym"]);
    let desc = rng.chance(50);
    let nulls_first: Option<bool> = match rng.below(3) {
        0 => None,
        1 => Some(true),
        _ => Some(false),
    };
    let limit = rng.below(14) as i64;
    let offset = rng.below(7) as i64;
    let nulls_is_first = match nulls_first {
        Some(v) => v,
        None => desc, // PG default: DESC -> NULLS FIRST
    };
    let mut rows: Vec<&Row> = ds.trades.iter().collect();
    let key_of = |r: &Row| -> Value {
        match col {
            "px" => v_opt_f64(r.px.opt()),
            "qty" => v_opt_long(r.qty),
            _ => v_sym(&r.sym),
        }
    };
    rows.sort_by(|a, b| {
        let (ka, kb) = (key_of(a), key_of(b));
        let o = match (&ka, &kb) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Null, _) => {
                if nulls_is_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (_, Value::Null) => {
                if nulls_is_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            _ => {
                let c = ka.cmp_value(&kb);
                if desc {
                    c.reverse()
                } else {
                    c
                }
            }
        };
        o.then(a.id.cmp(&b.id))
    });
    let total = rows.len() as i64;
    let lo = (offset.min(total)) as usize;
    let hi = ((offset + limit).min(total)) as usize;
    let expected: Vec<Vec<Value>> = rows[lo..hi]
        .iter()
        .map(|r| vec![Value::Long(r.id), key_of(r)])
        .collect();
    let dir_sql = if desc { " DESC" } else { "" };
    let nulls_sql = match nulls_first {
        Some(true) => " NULLS FIRST",
        Some(false) => " NULLS LAST",
        None => "",
    };
    Query {
        name: format!("null_order_{col}"),
        sql: format!(
            "SELECT id, {col} FROM trades ORDER BY {col}{dir_sql}{nulls_sql}, id \
             LIMIT {limit} OFFSET {offset}"
        ),
        expected,
        unordered: false,
    }
}

fn queries_for(ds: &Dataset, case: u64) -> Vec<Query> {
    let mut rng = Rng::new(ds.seed ^ 0xABCD_EF01_2345_6789);
    let mut out = Vec::new();
    // Rotating core templates: every case runs 4-5 distinct shapes.
    let slot = case % 12;
    match slot {
        0 => out.push(template_groupby(ds, &mut rng)),
        1 => out.push(template_sample(ds, &mut rng)),
        2 => out.push(template_sample_fill(ds, &mut rng)),
        3 => out.push(template_asof(ds, &mut rng)),
        4 => out.push(template_latest(ds, &mut rng)),
        5 => out.push(template_window_rows(ds, &mut rng)),
        6 => out.push(template_window_rank_lag(ds, &mut rng)),
        7 => out.push(template_order_limit(ds, &mut rng)),
        8 => out.push(template_where_order(ds, &mut rng)),
        9 => out.push(template_global_agg(ds, &mut rng)),
        10 => out.push(template_sample_fill(ds, &mut rng)),
        _ => out.push(template_window_rows(ds, &mut rng)),
    }
    // A second, case-dependent shape.
    match (case / 12) % 8 {
        0 => out.push(template_sample(ds, &mut rng)),
        1 => out.push(template_asof(ds, &mut rng)),
        2 => out.push(template_groupby(ds, &mut rng)),
        3 => out.push(template_latest(ds, &mut rng)),
        4 => out.push(template_window_rank_lag(ds, &mut rng)),
        5 => out.push(template_groupby_ext(ds, &mut rng)),
        6 => out.push(template_asof_extra(ds, &mut rng)),
        _ => out.push(template_where_order(ds, &mut rng)),
    }
    if case.is_multiple_of(11) {
        out.push(template_groupby_ext(ds, &mut rng));
    }
    if case.is_multiple_of(13) {
        out.push(template_asof_extra(ds, &mut rng));
    }
    if case.is_multiple_of(17) {
        out.push(template_empty_shapes(ds, &mut rng));
    }
    if case.is_multiple_of(50) {
        // Large case: ASOF at gallop scale + a SAMPLE BY.
        out.push(template_asof(ds, &mut rng));
        out.push(template_sample_fill(ds, &mut rng));
    }
    if ds.unique_ts {
        out.push(template_topk_single(ds, &mut rng));
    } else if case.is_multiple_of(3) {
        out.push(template_order_limit(ds, &mut rng));
    }
    if case.is_multiple_of(7) {
        out.push(template_global_agg(ds, &mut rng));
    }
    // surface: joins, subqueries, CTEs, DISTINCT, HAVING,
    // mixed-type expressions and explicit NULL ordering.
    if case % 5 == 2 {
        out.push(template_join(ds, &mut rng));
    }
    if case % 6 == 3 {
        out.push(template_subquery(ds, &mut rng));
    }
    if case % 7 == 4 {
        out.push(template_distinct(ds, &mut rng));
    }
    if case % 9 == 5 {
        out.push(template_having(ds, &mut rng));
    }
    if case % 10 == 6 {
        out.push(template_expr(ds, &mut rng));
    }
    if case % 11 == 7 {
        out.push(template_null_order(ds, &mut rng));
    }
    if case % 12 == 8 {
        out.push(template_cte(ds, &mut rng));
    }
    out
}

// ---------------------------------------------------------------------
// Comparison
// ---------------------------------------------------------------------

fn fmt_val(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Long(x) => x.to_string(),
        Value::Float(x) => {
            if x.is_nan() {
                "NaN".to_string()
            } else {
                format!("{x}")
            }
        }
        Value::Text(s) => s.clone(),
        Value::Timestamp(ns) => fmt_ts(*ns),
        Value::Date(_) | Value::Time(_) | Value::TimestampTz(_) | Value::Interval(_) => {
            v.to_text().unwrap_or_else(|| "NULL".to_string())
        }
        Value::Numeric(d) => d.to_display_string(),
        Value::Uuid(u) => u.to_string(),
    }
}

fn fmt_rows(rows: &[Vec<Value>]) -> String {
    rows.iter()
        .map(|r| r.iter().map(fmt_val).collect::<Vec<_>>().join("\t"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn values_eq(a: &Value, b: &Value) -> bool {
    fn close(x: f64, y: f64) -> bool {
        if x.is_nan() && y.is_nan() {
            return true;
        }
        (x - y).abs() <= 1e-9 * (1.0 + x.abs().max(y.abs()))
    }
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Long(x), Value::Long(y)) => x == y,
        (Value::Float(x), Value::Float(y)) => close(*x, *y),
        (Value::Long(x), Value::Float(y)) => close(*x as f64, *y),
        (Value::Float(x), Value::Long(y)) => close(*x, *y as f64),
        (Value::Text(x), Value::Text(y)) => x == y,
        (Value::Timestamp(x), Value::Timestamp(y)) => x == y,
        (Value::Time(x), Value::Time(y)) => x == y,
        (Value::TimestampTz(x), Value::TimestampTz(y)) => x == y,
        (Value::Interval(x), Value::Interval(y)) => x == y,
        (Value::Numeric(x), Value::Numeric(y)) => x == y,
        (Value::Long(x), Value::Numeric(y)) => *y == Decimal::from_i64(*x),
        (Value::Numeric(x), Value::Long(y)) => *x == Decimal::from_i64(*y),
        _ => false,
    }
}

fn rows_eq(a: &[Vec<Value>], b: &[Vec<Value>]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(x, y)| {
            x.len() == y.len() && x.iter().zip(y.iter()).all(|(u, v)| values_eq(u, v))
        })
}

fn sort_rows_for_compare(rows: &mut [Vec<Value>]) {
    rows.sort_by(|a, b| {
        for (x, y) in a.iter().zip(b.iter()) {
            let o = match (x, y) {
                (Value::Null, Value::Null) => Ordering::Equal,
                (Value::Null, _) => Ordering::Greater,
                (_, Value::Null) => Ordering::Less,
                (Value::Timestamp(p), Value::Timestamp(q)) => p.cmp(q),
                (Value::Text(p), Value::Text(q)) => p.cmp(q),
                (Value::Long(p), Value::Long(q)) => p.cmp(q),
                (Value::Float(p), Value::Float(q)) => p.partial_cmp(q).unwrap_or(Ordering::Equal),
                (Value::Long(p), Value::Float(q)) => {
                    (*p as f64).partial_cmp(q).unwrap_or(Ordering::Equal)
                }
                (Value::Float(p), Value::Long(q)) => {
                    p.partial_cmp(&(*q as f64)).unwrap_or(Ordering::Equal)
                }
                (Value::Bool(p), Value::Bool(q)) => p.cmp(q),
                (Value::Numeric(p), Value::Numeric(q)) => p.cmp(q),
                _ => Ordering::Equal,
            };
            if o != Ordering::Equal {
                return o;
            }
        }
        Ordering::Equal
    });
}

struct Failure {
    case: u64,
    msg: String,
}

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
