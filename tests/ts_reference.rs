#![allow(dead_code)]

//! Time-series extension differential test against an in-test naive reference.
//!
//! Done criterion (project plan, item 3): SAMPLE BY, ASOF JOIN, LATEST ON
//! and window functions must match a reference implementation on sample
//! tick data.  The references below are deliberately simple plain loops
//! over `Vec<Tick>`; they follow the documented semantics in
//! `docs/USER-GUIDE.md` (epoch-aligned buckets, ties resolved by the
//! later-stored row, SQL NULL equality, documented FILL modes and ROWS
//! frames).  Every query is run on in-memory, on-disk partitioned and
//! CLUSTER BY tables, and again after DELETE and ALTER TABLE ADD COLUMN.
//!
//! The generated data exercises duplicate timestamps, NULL prices and
//! symbols, symbols present on only one side of the ASOF join, an empty
//! day partition, day boundaries, lookups before/after the partner's
//! range, every SAMPLE BY unit, every FILL mode, ASOF TOLERANCE and
//! several window frames.  All randomness is a local seeded xorshift.

mod common;

use std::collections::HashMap;

use esuyo_tsdb::{Engine, QueryResult, Value};

use common::ticks::{fmt_ts, NS_PER_DAY, NS_PER_SEC};

// ---------------------------------------------------------------------------
// Seeded generator
// ---------------------------------------------------------------------------

const BASE: i64 = 1_796_947_200_000_000_000; // 2026-12-11 00:00:00 UTC
const DAY_OFFSETS: &[i64] = &[0, 1, 2, 4]; // day 3 is an empty partition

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
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn chance(&mut self, p: f64) -> bool {
        self.unit() < p
    }
}

#[derive(Clone, Debug)]
struct Tick {
    id: i64,
    ts: i64, // ns since epoch, always whole microseconds
    sym: Option<String>,
    px: Option<f64>,
    qty: i64,
}

#[derive(Clone, Copy, PartialEq)]
enum Side {
    Left,
    Right,
}

/// Generate `per_day` rows for each day in DAY_OFFSETS.  The left side's
/// symbols are A/B/C/NULL; the right side's are A/B/D/NULL, so C is
/// missing on the right and D on the left.  Timestamps are minute-
/// quantised most of the time (many exact duplicates), with forced
/// day-boundary rows.  The right side starts later than the left on the
/// first day and stops earlier on the last day: out-of-range ASOF
/// lookups.
fn gen(seed: u64, side: Side, per_day: usize) -> Vec<Tick> {
    let mut rng = Rng::new(seed);
    let mut out = Vec::new();
    for (di, &day) in DAY_OFFSETS.iter().enumerate() {
        let day_start = BASE + day * NS_PER_DAY;
        for i in 0..per_day {
            // 55% minute-quantised (duplicates), 30% second-quantised,
            // 15% arbitrary microsecond within the first 12 hours.
            let ts = if rng.chance(0.55) {
                day_start + (rng.below(12 * 60) as i64) * 60 * NS_PER_SEC
            } else if rng.chance(0.30) {
                day_start + (rng.below(12 * 3600) as i64) * NS_PER_SEC
            } else {
                day_start
                    + rng.below(12 * 3600) as i64 * NS_PER_SEC
                    + rng.below(1_000_000) as i64 * 1_000
            };
            // Force exact day boundaries on both sides.
            let ts = if i == 0 && di == 0 {
                day_start
            } else if i == 1 && di == DAY_OFFSETS.len() - 1 {
                day_start + NS_PER_DAY - 1_000
            } else if side == Side::Right && di == 0 && ts < day_start + 3600 * NS_PER_SEC {
                day_start + 3600 * NS_PER_SEC + rng.below(60) as i64 * NS_PER_SEC
            } else if side == Side::Right
                && di == DAY_OFFSETS.len() - 1
                && ts > day_start + 6 * 3600 * NS_PER_SEC
            {
                day_start + rng.below(6 * 3600) as i64 * NS_PER_SEC
            } else {
                ts
            };
            let sym = if rng.chance(0.08) {
                None
            } else {
                let names: &[&str] = match side {
                    Side::Left => &["A", "B", "C"],
                    Side::Right => &["A", "B", "D"],
                };
                Some(names[rng.below(names.len() as u64) as usize].to_string())
            };
            let px = if rng.chance(0.15) {
                None
            } else {
                Some(100.0 + rng.unit() * 20.0)
            };
            let qty = (rng.below(100) + 1) as i64;
            out.push(Tick {
                id: out.len() as i64 + 1,
                ts,
                sym,
                px,
                qty,
            });
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Value helpers
// ---------------------------------------------------------------------------

fn px_val(px: Option<f64>) -> Value {
    px.map_or(Value::Null, Value::Float)
}

fn sym_val(sym: &Option<String>) -> Value {
    sym.as_ref().map_or(Value::Null, |s| Value::Text(s.clone()))
}

fn norm(v: &Value) -> Value {
    if let Value::Numeric(d) = v {
        if let Ok(n) = d.to_string().parse::<i64>() {
            return Value::Long(n);
        }
    }
    v.clone()
}

fn as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Float(f) => Some(*f),
        Value::Long(n) => Some(*n as f64),
        Value::Numeric(d) => Some(d.to_f64()),
        _ => None,
    }
}

fn close(e: &Value, a: &Value) -> bool {
    match (e, a) {
        (Value::Null, Value::Null) => true,
        (Value::Long(x), Value::Long(y)) => x == y,
        (Value::Timestamp(x), Value::Timestamp(y)) => x == y,
        (Value::Text(x), Value::Text(y)) => x == y,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        _ => match (as_f64(e), as_f64(a)) {
            (Some(x), Some(y)) => (x - y).abs() <= 1e-9 * x.abs().max(y.abs()).max(1.0),
            _ => false,
        },
    }
}

fn compare(
    label: &str,
    sql: &str,
    expected: &[Vec<Value>],
    actual: &[Vec<Value>],
    failures: &mut Vec<String>,
) {
    let mut e: Vec<Vec<Value>> = expected
        .iter()
        .map(|r| r.iter().map(norm).collect())
        .collect();
    let mut a: Vec<Vec<Value>> = actual
        .iter()
        .map(|r| r.iter().map(norm).collect())
        .collect();
    e.sort_by_key(|r| format!("{r:?}"));
    a.sort_by_key(|r| format!("{r:?}"));
    if e.len() != a.len() {
        failures.push(format!(
            "[{label}] {sql}\n  row count: reference={} engine={}\n  reference first 6: {:?}\n  engine first 6:    {:?}",
            e.len(),
            a.len(),
            &e[..e.len().min(6)],
            &a[..a.len().min(6)]
        ));
        return;
    }
    for (i, (er, ar)) in e.iter().zip(a.iter()).enumerate() {
        if er.len() != ar.len() {
            failures.push(format!(
                "[{label}] {sql}\n  row {i} width: reference={} engine={}\n  reference: {er:?}\n  engine:    {ar:?}",
                er.len(),
                ar.len()
            ));
            continue;
        }
        for (j, (ev, av)) in er.iter().zip(ar.iter()).enumerate() {
            if !close(ev, av) {
                failures.push(format!(
                    "[{label}] {sql}\n  row {i} col {j}: reference={ev:?} engine={av:?}\n  reference row: {er:?}\n  engine row:    {ar:?}"
                ));
                break;
            }
        }
    }
}

/// [id, left.ts, right.ts, right.px] projection for ASOF batteries.
fn asof_projection(left: &[Tick], right: &[Tick], matched: &[Option<usize>]) -> Vec<Vec<Value>> {
    left.iter()
        .zip(matched)
        .map(|(l, m)| match m {
            Some(j) => vec![
                Value::Long(l.id),
                Value::Timestamp(l.ts),
                Value::Timestamp(right[*j].ts),
                px_val(right[*j].px),
            ],
            None => vec![
                Value::Long(l.id),
                Value::Timestamp(l.ts),
                Value::Null,
                Value::Null,
            ],
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Naive references (plain loops over Vecs)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum Fill {
    None,
    Null,
    Prev,
    Linear,
    Const(f64),
}

/// SAMPLE BY <interval> with AVG(px), COUNT(*), SUM(qty), grouped by
/// (bucket, sym).  Returns rows [ts, sym, avg, count, sum].
fn ref_sample(
    rows: &[Tick],
    interval: i64,
    fill: Fill,
    align_first: bool,
    min_qty: Option<i64>,
) -> Vec<Vec<Value>> {
    let filtered: Vec<&Tick> = rows
        .iter()
        .filter(|t| min_qty.is_none_or(|q| t.qty > q))
        .collect();
    // Epoch alignment unless ALIGN TO FIRST OBSERVATION: the anchor is
    // that key's first (minimum) timestamp, per docs/USER-GUIDE.md.
    let anchor = |sym: &Option<String>| -> i64 {
        if align_first {
            filtered
                .iter()
                .filter(|t| &t.sym == sym)
                .map(|t| t.ts)
                .min()
                .unwrap_or(0)
        } else {
            0
        }
    };
    let bucket = |t: &Tick| -> i64 {
        // Calendar weeks are ISO Monday weeks anchored at
        // 1969-12-29 (epoch day -3), not epoch-Thursday grids.
        let a = if align_first {
            anchor(&t.sym)
        } else if interval % (7 * NS_PER_DAY) == 0 {
            -3 * NS_PER_DAY
        } else {
            0
        };
        a + (t.ts - a).div_euclid(interval) * interval
    };
    let mut groups: HashMap<(i64, Option<String>), Vec<&Tick>> = HashMap::new();
    for t in &filtered {
        groups
            .entry((bucket(t), t.sym.clone()))
            .or_default()
            .push(t);
    }
    // Aggregates: [avg(px), count(*), sum(qty)].
    let agg = |members: &[&Tick]| -> Vec<Value> {
        let pxs: Vec<f64> = members.iter().filter_map(|t| t.px).collect();
        let avg = if pxs.is_empty() {
            Value::Null
        } else {
            Value::Float(pxs.iter().sum::<f64>() / pxs.len() as f64)
        };
        vec![
            avg,
            Value::Long(members.len() as i64),
            Value::Long(members.iter().map(|t| t.qty).sum()),
        ]
    };
    // Per-key observed buckets in ascending order.
    let mut keys: Vec<Option<String>> = groups
        .keys()
        .map(|(_, s)| s.clone())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    keys.sort_by(|a, b| match (a, b) {
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (Some(_), None) => std::cmp::Ordering::Less,
        (Some(x), Some(y)) => x.cmp(y),
    });
    let mut out: Vec<Vec<Value>> = Vec::new();
    for sym in keys {
        let mut buckets: Vec<i64> = groups
            .keys()
            .filter(|(_, s)| s == &sym)
            .map(|(b, _)| *b)
            .collect();
        buckets.sort_unstable();
        // LINEAR endpoints: numeric non-NULL observed values only; a
        // NULL aggregate (e.g. AVG over all-NULL prices) is skipped.
        let anchors: Vec<Vec<(i64, Value)>> = (0..3)
            .map(|j| {
                buckets
                    .iter()
                    .filter_map(|&b| {
                        let v = agg(&groups[&(b, sym.clone())])[j].clone();
                        // W1: integral columns are float8 under LINEAR.
                        let v = match v {
                            Value::Long(x) if fill == Fill::Linear => Value::Float(x as f64),
                            v => v,
                        };
                        let numeric = matches!(v, Value::Long(_))
                            || matches!(v, Value::Float(f) if !f.is_nan());
                        numeric.then_some((b, v))
                    })
                    .collect()
            })
            .collect();
        let interp = |j: usize, bucket: i64, prev: &Value| -> Value {
            let before = anchors[j].iter().rev().find(|(b, _)| *b < bucket);
            let after = anchors[j].iter().find(|(b, _)| *b > bucket);
            match (before, after) {
                (Some((pb, pv)), Some((nb, nv))) => {
                    let step = (bucket - pb) / interval;
                    let total = (nb - pb) / interval;
                    match (pv, nv) {
                        (Value::Long(a), Value::Long(b)) => Value::Float(
                            *a as f64 + (*b as f64 - *a as f64) * step as f64 / total as f64,
                        ),
                        _ => match (as_f64(pv), as_f64(nv)) {
                            (Some(x), Some(y)) => {
                                Value::Float(x + (y - x) * step as f64 / total as f64)
                            }
                            _ => pv.clone(),
                        },
                    }
                }
                (Some((_, pv)), None) => pv.clone(),
                (None, Some((_, nv))) => nv.clone(),
                (None, None) => prev.clone(),
            }
        };
        let make = |b: i64, av: Vec<Value>| -> Vec<Value> {
            let mut r = vec![Value::Timestamp(b), sym_val(&sym)];
            r.extend(av);
            r
        };
        for (k, &b) in buckets.iter().enumerate() {
            if k > 0 && fill != Fill::None {
                let pb = buckets[k - 1];
                let steps = (b - pb) / interval;
                let prev_agg = agg(&groups[&(pb, sym.clone())]);
                let prev_agg: Vec<Value> = prev_agg
                    .into_iter()
                    .map(|v| match v {
                        Value::Long(x) if fill == Fill::Linear => Value::Float(x as f64),
                        v => v,
                    })
                    .collect();
                for s in 1..steps {
                    let fb = pb + s * interval;
                    let av: Vec<Value> = match fill {
                        Fill::None => unreachable!(),
                        Fill::Null => vec![
                            Value::Null,
                            Value::Long(0),
                            Value::Null, // SUM is an aggregate, not a COUNT
                        ],
                        Fill::Prev => prev_agg.clone(),
                        Fill::Const(c) => vec![Value::Float(c), Value::Long(0), Value::Float(c)],
                        Fill::Linear => (0..3).map(|j| interp(j, fb, &prev_agg[j])).collect(),
                    };
                    out.push(make(fb, av));
                }
            }
            let observed = agg(&groups[&(b, sym.clone())]);
            let observed: Vec<Value> = observed
                .into_iter()
                .map(|v| match v {
                    Value::Long(x) if fill == Fill::Linear => Value::Float(x as f64),
                    v => v,
                })
                .collect();
            out.push(make(b, observed));
        }
    }
    out
}

/// Naive ASOF/LT: for each left row (storage order), scan every right row
/// and keep the eligible one with the greatest ts; ties go to the
/// later-stored right row.  NULL keys never match (SQL equality).
fn ref_asof(
    left: &[Tick],
    right: &[Tick],
    keyed: bool,
    strict: bool,
    tolerance: Option<i64>,
    qty_key: bool,
) -> Vec<Option<usize>> {
    let mut out = Vec::with_capacity(left.len());
    for l in left {
        let mut best: Option<usize> = None;
        for (j, r) in right.iter().enumerate() {
            if keyed && (l.sym.is_none() || r.sym.is_none() || l.sym != r.sym) {
                continue;
            }
            if qty_key && l.qty != r.qty {
                continue;
            }
            if strict {
                if r.ts >= l.ts {
                    continue;
                }
            } else if r.ts > l.ts {
                continue;
            }
            if tolerance.is_some_and(|tol| l.ts - r.ts > tol) {
                continue;
            }
            if best.is_none_or(|b| r.ts >= right[b].ts) {
                best = Some(j);
            }
        }
        out.push(best);
    }
    out
}

/// Naive LATEST ON: per key, pick the row with the greatest (ts, storage
/// index) after the WHERE filter.  `nkeys` 0 = no PARTITION BY, 1 = sym.
fn ref_latest(rows: &[Tick], nkeys: usize, min_qty: Option<i64>) -> Vec<Vec<Value>> {
    let mut best: HashMap<(Option<String>, i64), (i64, usize)> = HashMap::new();
    for (i, t) in rows.iter().enumerate() {
        if min_qty.is_some_and(|q| t.qty <= q) {
            continue;
        }
        let key: (Option<String>, i64) = (
            if nkeys == 0 { None } else { t.sym.clone() },
            if nkeys == 2 { t.qty } else { 0 },
        );
        let better = match best.get(&key) {
            Some(&(bts, bi)) => t.ts > bts || (t.ts == bts && i > bi),
            None => true,
        };
        if better {
            best.insert(key, (t.ts, i));
        }
    }
    let mut picked: Vec<usize> = best.values().map(|&(_, i)| i).collect();
    picked.sort_unstable();
    picked
        .iter()
        .map(|&i| {
            let t = &rows[i];
            if nkeys == 2 {
                vec![
                    Value::Long(t.id),
                    sym_val(&t.sym),
                    Value::Long(t.qty),
                    Value::Timestamp(t.ts),
                    px_val(t.px),
                ]
            } else {
                vec![
                    Value::Long(t.id),
                    sym_val(&t.sym),
                    Value::Timestamp(t.ts),
                    px_val(t.px),
                    Value::Long(t.qty),
                ]
            }
        })
        .collect()
}

/// Return each row's window values, indexed by storage position:
/// [rn, lag, lead, running_sum(2 preceding), avg_ma(1..1), rk, dr, mx, cnt].
fn ref_windows(rows: &[Tick]) -> Vec<Vec<Value>> {
    let mut by_sym: HashMap<Option<String>, Vec<usize>> = HashMap::new();
    for (i, t) in rows.iter().enumerate() {
        by_sym.entry(t.sym.clone()).or_default().push(i);
    }
    let mut result: Vec<Option<Vec<Value>>> = vec![None; rows.len()];
    for idxs in by_sym.values_mut() {
        // Window ORDER BY ts, id: stable on storage order for ties.
        idxs.sort_by_key(|&i| (rows[i].ts, rows[i].id));
        let n = idxs.len();
        for (pos, &i) in idxs.iter().enumerate() {
            let lag = if pos > 0 {
                px_val(rows[idxs[pos - 1]].px)
            } else {
                Value::Float(-1.0)
            };
            let lead = if pos + 1 < n {
                px_val(rows[idxs[pos + 1]].px)
            } else {
                Value::Float(-1.0)
            };
            let lo = pos.saturating_sub(2);
            let run: i64 = idxs[lo..=pos].iter().map(|&j| rows[j].qty).sum();
            // AVG over ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING:
            // NULL prices are skipped; no non-NULL -> NULL.
            let a = pos.saturating_sub(1);
            let b = (pos + 1).min(n - 1);
            let ma_px: Vec<f64> = idxs[a..=b].iter().filter_map(|&j| rows[j].px).collect();
            let ma = if ma_px.is_empty() {
                Value::Null
            } else {
                Value::Float(ma_px.iter().sum::<f64>() / ma_px.len() as f64)
            };
            // RANK/DENSE_RANK ORDER BY ts only (peers share rank).
            let rank = 1 + idxs[..pos]
                .iter()
                .filter(|&&j| rows[j].ts < rows[i].ts)
                .count();
            let dense = 1 + idxs[..pos]
                .iter()
                .filter(|&&j| rows[j].ts < rows[i].ts)
                .map(|&j| rows[j].ts)
                .collect::<std::collections::BTreeSet<_>>()
                .len();
            // MAX(px) over the whole partition (UNBOUNDED frame);
            // COUNT(px) over the whole partition (no frame).
            let mx = idxs
                .iter()
                .filter_map(|&j| rows[j].px)
                .reduce(f64::max)
                .map_or(Value::Null, Value::Float);
            let cnt = idxs.iter().filter(|&&j| rows[j].px.is_some()).count();
            // ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING.
            let hi = (pos + 2).min(n - 1);
            let suf: i64 = idxs[pos..=hi].iter().map(|&j| rows[j].qty).sum();
            // ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW.
            let cum_px: Vec<f64> = idxs[..=pos].iter().filter_map(|&j| rows[j].px).collect();
            let cumavg = if cum_px.is_empty() {
                Value::Null
            } else {
                Value::Float(cum_px.iter().sum::<f64>() / cum_px.len() as f64)
            };
            result[i] = Some(vec![
                Value::Long(pos as i64 + 1),
                lag,
                lead,
                Value::Long(run),
                ma,
                Value::Long(rank as i64),
                Value::Long(dense as i64),
                mx,
                Value::Long(cnt as i64),
                Value::Long(suf),
                cumavg,
            ]);
        }
    }
    result
        .into_iter()
        .map(|r| r.expect("every row assigned"))
        .collect()
}

// ---------------------------------------------------------------------------
// Query battery
// ---------------------------------------------------------------------------

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn create(engine: &Engine, table: &str, cluster: bool) {
    let suffix = if cluster { " CLUSTER BY (sym)" } else { "" };
    ok(
        engine,
        &format!(
            "CREATE TABLE {table} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG){suffix}"
        ),
    );
}

fn insert(engine: &Engine, table: &str, ticks: &[Tick]) {
    for chunk in ticks.chunks(150) {
        let vals: Vec<String> = chunk
            .iter()
            .map(|t| {
                let sym = match &t.sym {
                    Some(s) => format!("'{s}'"),
                    None => "NULL".to_string(),
                };
                let px = t.px.map_or("NULL".to_string(), |p| format!("{p}"));
                format!("({}, '{}', {}, {}, {})", t.id, fmt_ts(t.ts), sym, px, t.qty)
            })
            .collect();
        ok(
            engine,
            &format!("INSERT INTO {table} VALUES {}", vals.join(", ")),
        );
    }
}

fn run_battery(
    label: &str,
    engine: &Engine,
    trades: &[Tick],
    quotes: &[Tick],
    failures: &mut Vec<String>,
) {
    // ---- SAMPLE BY: every unit ----
    for (unit, interval) in [
        ("1us", 1_000i64),
        ("1ms", 1_000_000),
        ("1s", NS_PER_SEC),
        ("1m", 60 * NS_PER_SEC),
        ("5m", 300 * NS_PER_SEC),
        ("1h", 3600 * NS_PER_SEC),
        ("1d", NS_PER_DAY),
        ("1w", 7 * NS_PER_DAY),
        ("1m30s", 90 * NS_PER_SEC),
    ] {
        let sql = format!(
            "SELECT ts, sym, AVG(px), COUNT(*), SUM(qty) FROM trades SAMPLE BY {unit} ORDER BY ts, sym"
        );
        let exp = ref_sample(trades, interval, Fill::None, false, None);
        compare(label, &sql, &exp, &rows(engine, &sql), failures);
    }

    // ---- SAMPLE BY: every FILL mode (1h, gaps are bounded) ----
    let hour = 3600 * NS_PER_SEC;
    for (name, fill) in [
        ("NONE", Fill::None),
        ("NULL", Fill::Null),
        ("PREV", Fill::Prev),
        ("LINEAR", Fill::Linear),
        ("7", Fill::Const(7.0)),
    ] {
        let sql = format!(
            "SELECT ts, sym, AVG(px), COUNT(*), SUM(qty) FROM trades SAMPLE BY 1h FILL({name}) ORDER BY ts, sym"
        );
        let exp = ref_sample(trades, hour, fill, false, None);
        compare(label, &sql, &exp, &rows(engine, &sql), failures);
    }
    // Finer buckets: more empty gaps and buckets whose prices are all
    // NULL (LINEAR must skip NULL aggregates as interpolation anchors).
    let quarter = 900 * NS_PER_SEC;
    for (name, fill) in [
        ("NONE", Fill::None),
        ("NULL", Fill::Null),
        ("PREV", Fill::Prev),
        ("LINEAR", Fill::Linear),
        ("3", Fill::Const(3.0)),
    ] {
        let sql = format!(
            "SELECT ts, sym, AVG(px), COUNT(*), SUM(qty) FROM trades SAMPLE BY 15m FILL({name}) ORDER BY ts, sym"
        );
        let exp = ref_sample(trades, quarter, fill, false, None);
        compare(label, &sql, &exp, &rows(engine, &sql), failures);
    }
    // ALIGN and FILL interactions, explicit ALIGN TO CALENDAR, WHERE.
    for (suffix, align, fill, minq) in [
        ("ALIGN TO FIRST OBSERVATION", true, Fill::None, None),
        ("ALIGN TO CALENDAR", false, Fill::None, None),
        (
            "ALIGN TO FIRST OBSERVATION FILL(PREV)",
            true,
            Fill::Prev,
            None,
        ),
        (
            "ALIGN TO FIRST OBSERVATION FILL(LINEAR)",
            true,
            Fill::Linear,
            None,
        ),
        ("FILL(NULL)", false, Fill::Null, Some(50)),
    ] {
        let sql = format!(
            "SELECT ts, sym, AVG(px), COUNT(*), SUM(qty) FROM trades {} SAMPLE BY 1h {suffix} ORDER BY ts, sym",
            minq.map_or(String::new(), |q| format!("WHERE qty > {q}"))
        );
        let exp = ref_sample(trades, hour, fill, align, minq);
        compare(label, &sql, &exp, &rows(engine, &sql), failures);
    }

    // ---- ASOF / LT JOIN (with and without key, with TOLERANCE) ----
    let keyed_sql = "SELECT l.id, l.ts, r.ts, r.sym, r.px FROM trades l ASOF JOIN quotes r ON (l.sym = r.sym) ORDER BY l.id";
    for (suffix, strict, tol) in [
        ("", false, None),
        (" TOLERANCE 1h", false, Some(hour)),
        (" TOLERANCE 1m", false, Some(60 * NS_PER_SEC)),
    ] {
        let sql = keyed_sql.replace(" ORDER BY", &format!("{suffix} ORDER BY"));
        let matched = ref_asof(trades, quotes, true, strict, tol, false);
        let exp: Vec<Vec<Value>> = trades
            .iter()
            .zip(matched)
            .map(|(l, m)| match m {
                Some(j) => vec![
                    Value::Long(l.id),
                    Value::Timestamp(l.ts),
                    Value::Timestamp(quotes[j].ts),
                    sym_val(&quotes[j].sym),
                    px_val(quotes[j].px),
                ],
                None => vec![
                    Value::Long(l.id),
                    Value::Timestamp(l.ts),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ],
            })
            .collect();
        compare(label, &sql, &exp, &rows(engine, &sql), failures);
    }
    let sql = "SELECT l.id, l.ts, r.ts, r.px FROM trades l LT JOIN quotes r ON (l.sym = r.sym) ORDER BY l.id";
    let matched = ref_asof(trades, quotes, true, true, None, false);
    let exp: Vec<Vec<Value>> = trades
        .iter()
        .zip(matched)
        .map(|(l, m)| match m {
            Some(j) => vec![
                Value::Long(l.id),
                Value::Timestamp(l.ts),
                Value::Timestamp(quotes[j].ts),
                px_val(quotes[j].px),
            ],
            None => vec![
                Value::Long(l.id),
                Value::Timestamp(l.ts),
                Value::Null,
                Value::Null,
            ],
        })
        .collect();
    compare(label, sql, &exp, &rows(engine, sql), failures);

    // Two equality keys: NULL symbols and unequal quantities never match.
    let sql = "SELECT l.id, l.ts, r.ts, r.px FROM trades l ASOF JOIN quotes r \
               ON (l.sym = r.sym AND l.qty = r.qty) ORDER BY l.id";
    let matched = ref_asof(trades, quotes, true, false, None, true);
    let exp = asof_projection(trades, quotes, &matched);
    compare(label, sql, &exp, &rows(engine, sql), failures);

    // LT JOIN with TOLERANCE: strict match, at most one hour old.
    let sql = "SELECT l.id, l.ts, r.ts, r.px FROM trades l LT JOIN quotes r \
               ON (l.sym = r.sym) TOLERANCE 1h ORDER BY l.id";
    let matched = ref_asof(trades, quotes, true, true, Some(hour), false);
    let exp = asof_projection(trades, quotes, &matched);
    compare(label, sql, &exp, &rows(engine, sql), failures);

    // Time-only ASOF (no key): the whole right side participates.
    let sql = "SELECT l.id, l.ts, r.ts, r.px FROM trades l ASOF JOIN quotes r ON (r.ts <= l.ts) ORDER BY l.id";
    let matched = ref_asof(trades, quotes, false, false, None, false);
    let exp: Vec<Vec<Value>> = trades
        .iter()
        .zip(matched)
        .map(|(l, m)| match m {
            Some(j) => vec![
                Value::Long(l.id),
                Value::Timestamp(l.ts),
                Value::Timestamp(quotes[j].ts),
                px_val(quotes[j].px),
            ],
            None => vec![
                Value::Long(l.id),
                Value::Timestamp(l.ts),
                Value::Null,
                Value::Null,
            ],
        })
        .collect();
    compare(label, sql, &exp, &rows(engine, sql), failures);

    // Time-only ASOF with tolerance: only matches within one hour.
    let sql = "SELECT l.id, l.ts, r.ts, r.px FROM trades l ASOF JOIN quotes r \
               ON (r.ts <= l.ts) TOLERANCE 1h ORDER BY l.id";
    let matched = ref_asof(trades, quotes, false, false, Some(hour), false);
    let exp = asof_projection(trades, quotes, &matched);
    compare(label, sql, &exp, &rows(engine, sql), failures);

    // A WHERE after the ASOF join that only mentions left columns.
    let sql = "SELECT l.id, l.ts, r.ts, r.px FROM trades l ASOF JOIN quotes r \
               ON (l.sym = r.sym) WHERE l.qty > 50 ORDER BY l.id";
    let left: Vec<Tick> = trades.iter().filter(|t| t.qty > 50).cloned().collect();
    let matched = ref_asof(&left, quotes, true, false, None, false);
    let exp = asof_projection(&left, quotes, &matched);
    compare(label, sql, &exp, &rows(engine, sql), failures);

    // ---- LATEST ON ----
    for (sql, nkeys, minq) in [
        (
            "SELECT id, sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY id",
            1usize,
            None,
        ),
        (
            "SELECT id, sym, ts, px, qty FROM trades LATEST ON ts ORDER BY id",
            0,
            None,
        ),
        (
            "SELECT id, sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym WHERE qty > 50 ORDER BY id",
            1,
            Some(50),
        ),
        (
            "SELECT id, sym, qty, ts, px FROM trades LATEST ON ts PARTITION BY sym, qty ORDER BY id",
            2,
            None,
        ),
    ] {
        let exp = ref_latest(trades, nkeys, minq);
        compare(label, sql, &exp, &rows(engine, sql), failures);
    }

    // ---- Window functions ----
    let sql = "SELECT id, \
        ROW_NUMBER() OVER (PARTITION BY sym ORDER BY ts, id) AS rn, \
        LAG(px, 1, -1.0) OVER (PARTITION BY sym ORDER BY ts, id) AS lg, \
        LEAD(px, 1, -1.0) OVER (PARTITION BY sym ORDER BY ts, id) AS ld, \
        SUM(qty) OVER (PARTITION BY sym ORDER BY ts, id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS rs, \
        AVG(px) OVER (PARTITION BY sym ORDER BY ts, id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS ma \
        FROM trades ORDER BY id";
    let w = ref_windows(trades);
    let exp: Vec<Vec<Value>> = trades
        .iter()
        .zip(&w)
        .map(|(t, v)| {
            let mut r = vec![Value::Long(t.id)];
            r.extend_from_slice(&v[..5]);
            r
        })
        .collect();
    compare(label, sql, &exp, &rows(engine, sql), failures);

    let sql2 = "SELECT id, \
        RANK() OVER (PARTITION BY sym ORDER BY ts) AS rk, \
        DENSE_RANK() OVER (PARTITION BY sym ORDER BY ts) AS dr, \
        MAX(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS mx, \
        COUNT(px) OVER (PARTITION BY sym) AS cnt \
        FROM trades ORDER BY id";
    let exp2: Vec<Vec<Value>> = trades
        .iter()
        .zip(&w)
        .map(|(t, v)| {
            vec![
                Value::Long(t.id),
                v[5].clone(),
                v[6].clone(),
                v[7].clone(),
                v[8].clone(),
            ]
        })
        .collect();
    compare(label, sql2, &exp2, &rows(engine, sql2), failures);

    let sql3 = "SELECT id, \
        SUM(qty) OVER (PARTITION BY sym ORDER BY ts, id ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING) AS sf, \
        AVG(px) OVER (PARTITION BY sym ORDER BY ts, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS ca \
        FROM trades ORDER BY id";
    let exp3: Vec<Vec<Value>> = trades
        .iter()
        .zip(&w)
        .map(|(t, v)| vec![Value::Long(t.id), v[9].clone(), v[10].clone()])
        .collect();
    compare(label, sql3, &exp3, &rows(engine, sql3), failures);

    // WHERE applies before window numbering.
    let sql4 = "SELECT id, \
        ROW_NUMBER() OVER (PARTITION BY sym ORDER BY ts, id) AS rn, \
        LAG(px, 1, -1.0) OVER (PARTITION BY sym ORDER BY ts, id) AS lg \
        FROM trades WHERE qty > 50 ORDER BY id";
    let kept: Vec<Tick> = trades.iter().filter(|t| t.qty > 50).cloned().collect();
    let w4 = ref_windows(&kept);
    let exp4: Vec<Vec<Value>> = kept
        .iter()
        .zip(&w4)
        .map(|(t, v)| vec![Value::Long(t.id), v[0].clone(), v[1].clone()])
        .collect();
    compare(label, sql4, &exp4, &rows(engine, sql4), failures);
}

fn seal_all(engine: &Engine, table: &str) {
    for d in DAY_OFFSETS {
        let sql = format!(
            "SEAL TABLE {table} FOR DATE '{}'",
            fmt_ts(BASE + d * NS_PER_DAY).split(' ').next().unwrap()
        );
        ok(engine, &sql); // SEAL is legal because these tables are CLUSTER BY
    }
}

fn delete_subset(engine: &Engine, table: &str, ticks: &mut Vec<Tick>, sql_where: &str) {
    let before = ticks.len();
    ok(engine, &format!("DELETE FROM {table}{sql_where}"));
    let cut = sql_where;
    // The generated battery only uses these two predicates.
    if cut.contains("qty >= 60") {
        ticks.retain(|t| t.qty < 60);
    } else if cut.contains("ts <") {
        let bound = BASE + NS_PER_DAY;
        ticks.retain(|t| t.ts >= bound);
    } else {
        panic!("unknown delete predicate: {cut}");
    }
    assert!(ticks.len() < before, "delete removed no rows: {sql_where}");
}

#[test]
fn ts_extensions_match_naive_reference() {
    let mut failures = Vec::new();

    // ---------------- In-memory ----------------
    let trades = gen(11, Side::Left, 90);
    let quotes = gen(29, Side::Right, 70);
    let mem = Engine::in_memory();
    create(&mem, "trades", false);
    create(&mem, "quotes", false);
    insert(&mem, "trades", &trades);
    insert(&mem, "quotes", &quotes);
    run_battery("mem", &mem, &trades, &quotes, &mut failures);

    // DELETE is disk-only ("DELETE ... not available on in-memory
    // tables"), so the mem layout covers the plain + ALTER stages; the
    // DELETE stages below run on the on-disk and CLUSTER BY layouts.

    // After ALTER TABLE ADD COLUMN.
    ok(&mem, "ALTER TABLE trades ADD COLUMN note LONG DEFAULT 9");
    ok(&mem, "ALTER TABLE quotes ADD COLUMN note LONG DEFAULT 9");
    run_battery("mem-alter", &mem, &trades, &quotes, &mut failures);

    // A second seed exercises different duplicate/tie patterns.
    let trades2 = gen(77, Side::Left, 90);
    let quotes2 = gen(53, Side::Right, 70);
    let mem2 = Engine::in_memory();
    create(&mem2, "trades", false);
    create(&mem2, "quotes", false);
    insert(&mem2, "trades", &trades2);
    insert(&mem2, "quotes", &quotes2);
    run_battery("mem-seed77", &mem2, &trades2, &quotes2, &mut failures);

    // ---------------- On-disk partitioned ----------------
    let mut trades = gen(11, Side::Left, 90);
    let mut quotes = gen(29, Side::Right, 70);
    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Engine::open(dir.path()).expect("open disk");
    create(&disk, "trades", false);
    create(&disk, "quotes", false);
    insert(&disk, "trades", &trades);
    insert(&disk, "quotes", &quotes);
    run_battery("disk", &disk, &trades, &quotes, &mut failures);
    // ALTER after ADD COLUMN: on an unclustered disk table this must be
    // done before DELETE.  After DELETE it is permanently refused
    // (SEAL needs CLUSTER BY, there is no VACUUM) — USER-GUIDE §DELETE
    // documents this as a known engine limitation, not a query bug.
    ok(&disk, "ALTER TABLE trades ADD COLUMN note LONG DEFAULT 9");
    ok(&disk, "ALTER TABLE quotes ADD COLUMN note LONG DEFAULT 9");
    run_battery("disk-alter", &disk, &trades, &quotes, &mut failures);
    delete_subset(&disk, "trades", &mut trades, " WHERE qty >= 60");
    delete_subset(&disk, "quotes", &mut quotes, " WHERE qty >= 60");
    run_battery("disk-delete", &disk, &trades, &quotes, &mut failures);
    delete_subset(
        &disk,
        "trades",
        &mut trades,
        " WHERE ts < '2026-12-12 00:00:00'",
    );
    delete_subset(
        &disk,
        "quotes",
        &mut quotes,
        " WHERE ts < '2026-12-12 00:00:00'",
    );
    run_battery("disk-delete-day", &disk, &trades, &quotes, &mut failures);

    // ---------------- CLUSTER BY (sealed) ----------------
    let mut trades = gen(11, Side::Left, 90);
    let mut quotes = gen(29, Side::Right, 70);
    let cdir = tempfile::tempdir().expect("tempdir");
    let cluster = Engine::open(cdir.path()).expect("open clustered disk");
    create(&cluster, "trades", true);
    create(&cluster, "quotes", true);
    insert(&cluster, "trades", &trades);
    insert(&cluster, "quotes", &quotes);
    run_battery("cluster", &cluster, &trades, &quotes, &mut failures);
    seal_all(&cluster, "trades");
    seal_all(&cluster, "quotes");
    run_battery("cluster-sealed", &cluster, &trades, &quotes, &mut failures);
    delete_subset(&cluster, "trades", &mut trades, " WHERE qty >= 60");
    delete_subset(&cluster, "quotes", &mut quotes, " WHERE qty >= 60");
    run_battery("cluster-delete", &cluster, &trades, &quotes, &mut failures);
    seal_all(&cluster, "trades");
    seal_all(&cluster, "quotes");
    ok(
        &cluster,
        "ALTER TABLE trades ADD COLUMN note LONG DEFAULT 9",
    );
    ok(
        &cluster,
        "ALTER TABLE quotes ADD COLUMN note LONG DEFAULT 9",
    );
    run_battery("cluster-alter", &cluster, &trades, &quotes, &mut failures);

    assert!(
        failures.is_empty(),
        "{} time-series reference mismatches (seed 11/29, {} left/{} right rows per day):\n{}\nDATA: left={} rows, right={} rows, all timestamps whole microseconds, NULL symbols/prices present",
        failures.len(),
        90,
        70,
        failures.iter().take(200).cloned().collect::<Vec<_>>().join("\n\n"),
        trades.len(),
        quotes.len()
    );
}

#[test]
fn asof_tolerance_boundary_is_inclusive() {
    let tick = |id, ts, px| Tick {
        id,
        ts,
        sym: Some("A".to_string()),
        px,
        qty: 1,
    };
    // Three lookups: exactly at the 1m boundary, 1us past it, and
    // before the partner's first row (a different day partition).
    let trades = vec![
        tick(1, BASE - NS_PER_SEC, Some(1.0)),
        tick(2, BASE + 60 * NS_PER_SEC, Some(2.0)),
        tick(3, BASE + 60 * NS_PER_SEC + 1_000, Some(3.0)),
    ];
    let quotes = vec![tick(1, BASE, Some(9.0))];
    let engine = Engine::in_memory();
    create(&engine, "trades", false);
    create(&engine, "quotes", false);
    insert(&engine, "trades", &trades);
    insert(&engine, "quotes", &quotes);

    let mut failures = Vec::new();
    for (suffix, tol) in [("", None), (" TOLERANCE 1m", Some(60 * NS_PER_SEC))] {
        let sql = format!(
            "SELECT l.id, l.ts, r.ts, r.px FROM trades l ASOF JOIN quotes r \
             ON (l.sym = r.sym){suffix} ORDER BY l.id"
        );
        let matched = ref_asof(&trades, &quotes, true, false, tol, false);
        let exp = asof_projection(&trades, &quotes, &matched);
        compare("boundary", &sql, &exp, &rows(&engine, &sql), &mut failures);
    }
    assert!(
        failures.is_empty(),
        "ASOF tolerance boundary mismatch:\n{}",
        failures.join("\n\n")
    );
}

#[test]
fn empty_tick_tables_match_reference() {
    let engine = Engine::in_memory();
    create(&engine, "trades", false);
    create(&engine, "quotes", false);
    let empty: Vec<Tick> = Vec::new();
    let mut failures = Vec::new();
    run_battery("empty", &engine, &empty, &empty, &mut failures);
    assert!(
        failures.is_empty(),
        "empty-table time-series mismatch:\n{}",
        failures.join("\n\n")
    );
}
