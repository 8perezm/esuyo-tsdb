use super::*;

// ---------------------------------------------------------------------
// Deterministic RNG (xorshift64*)
// ---------------------------------------------------------------------

pub(super) struct Rng(pub(super) u64);

impl Rng {
    pub(super) fn new(seed: u64) -> Self {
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
    pub(super) fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next() % n
        }
    }
    pub(super) fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
    pub(super) fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

// ---------------------------------------------------------------------
// Timestamps (UTC, ns since epoch)
// ---------------------------------------------------------------------

pub(super) const NS_SEC: i64 = 1_000_000_000;
pub(super) const NS_DAY: i64 = 86_400 * NS_SEC;

pub(super) fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

pub(super) fn civil_from_days(z_in: i64) -> (i64, u32, u32) {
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

pub(super) fn day_start(offset: i64) -> i64 {
    base_ns() + offset * NS_DAY
}

fn fmt_date_str(offset: i64) -> String {
    fmt_ts(day_start(offset))[..10].to_string()
}

pub(super) fn fmt_ts(ns: i64) -> String {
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
pub(super) enum Px {
    Null,
    Nan,
    Val(f64),
}

impl Px {
    /// SQL value: NaN is the float NULL sentinel in this engine.
    pub(super) fn opt(&self) -> Option<f64> {
        match self {
            Px::Val(v) => Some(*v),
            _ => None,
        }
    }
    pub(super) fn sql(&self) -> String {
        match self {
            Px::Null => "NULL".to_string(),
            Px::Nan => "'NaN'::DOUBLE".to_string(),
            Px::Val(v) => format!("{v:.1}"),
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct Row {
    pub(super) ts: i64,
    pub(super) sym: Option<String>,
    pub(super) px: Px,
    pub(super) qty: Option<i64>,
    pub(super) id: i64,
}

impl Row {
    pub(super) fn sql(&self) -> String {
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
    pub(super) fn dump(&self) -> String {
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
pub(super) struct Dataset {
    pub(super) trades: Vec<Row>,
    pub(super) quotes: Vec<Row>,
    /// trades[tail_start..] / quotes[qtail_start..] are inserted after
    /// the clustered layouts seal.
    pub(super) tail_start: usize,
    pub(super) qtail_start: usize,
    pub(super) unique_ts: bool,
    pub(super) seed: u64,
}

impl Dataset {
    pub(super) fn dump(&self) -> String {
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

pub(super) fn gen_dataset(case: u64) -> Dataset {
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
pub(super) enum Layout {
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
    pub(super) fn name(self) -> &'static str {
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
    pub(super) fn disk(self) -> bool {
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

pub(super) fn exec_ok(engine: &Engine, sql: &str) {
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

pub(super) fn build_engine(layout: Layout, ds: &Dataset) -> (Engine, Option<tempfile::TempDir>) {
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

pub(super) fn run_query(engine: &Engine, sql: &str) -> Result<Vec<Vec<Value>>, String> {
    match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => Ok(rs.rows()),
        Ok(other) => Err(format!("expected rows, got {other:?}")),
        Err(e) => Err(format!("{e}")),
    }
}

// ---------------------------------------------------------------------
// Reference helpers
// ---------------------------------------------------------------------

pub(super) fn cmp_opt<T: Ord>(a: &Option<T>, b: &Option<T>, desc: bool) -> Ordering {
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

pub(super) fn cmp_px(a: &Option<f64>, b: &Option<f64>, desc: bool) -> Ordering {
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

pub(super) fn v_opt_long(x: Option<i64>) -> Value {
    match x {
        Some(v) => Value::Long(v),
        None => Value::Null,
    }
}
pub(super) fn v_opt_f64(x: Option<f64>) -> Value {
    match x {
        Some(v) => Value::Float(v),
        None => Value::Null,
    }
}
pub(super) fn v_sym(s: &Option<String>) -> Value {
    match s {
        Some(t) => Value::Text(t.clone()),
        None => Value::Null,
    }
}
