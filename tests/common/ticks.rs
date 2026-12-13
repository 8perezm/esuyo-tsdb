//! Seeded tick generator for Phase 3 reference-comparison tests.
//!
//! Deterministic xorshift randomness; no external crates. The
//! generator produces skewed symbol distributions (a few hot symbols,
//! the last two symbols silent), bursts of near-identical timestamps,
//! equal timestamps (minute-quantised rows), NULL prices, and
//! optionally out-of-order rows (local swaps) to exercise unsorted
//! behaviour.

/// 2026-12-11 00:00:00 UTC in nanoseconds since the Unix epoch.
pub const BASE_NS: i64 = 1_796_947_200_000_000_000;
pub const NS_PER_SEC: i64 = 1_000_000_000;
pub const NS_PER_DAY: i64 = 86_400 * NS_PER_SEC;

/// SplitMix-style xorshift64 PRNG (deterministic across platforms).
pub struct XorShift64 {
    state: u64,
}

impl XorShift64 {
    pub fn new(seed: u64) -> Self {
        XorShift64 {
            state: if seed == 0 {
                0x9E37_79B9_7F4A_7C15
            } else {
                seed
            },
        }
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x
    }

    /// Uniform value in `0..n` (n > 0).
    pub fn below(&mut self, n: u64) -> u64 {
        debug_assert!(n > 0);
        self.next_u64() % n
    }

    /// Uniform f64 in `[0, 1)`.
    pub fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    pub fn chance(&mut self, p: f64) -> bool {
        self.unit() < p
    }
}

/// One generated row (trade or quote).
#[derive(Debug, Clone, PartialEq)]
pub struct Tick {
    pub ts_ns: i64,
    pub sym: String,
    pub px: Option<f64>,
    pub qty: i64,
}

/// Symbol name for index `i`: `S0000`, `S0001`, ...
pub fn symbol_name(i: usize) -> String {
    format!("S{i:04}")
}

/// Generate `per_day * days` ticks over `days` consecutive days starting
/// at 2026-12-11, over `n_syms` symbols (the last two stay silent).
/// Symbol choice is skewed (`u^3`), timestamps burst and sometimes
/// quantise to whole minutes (equal timestamps), ~3% prices are NULL.
/// With `out_of_order`, adjacent rows within each day are locally
/// shuffled so storage order is not ts-sorted.
pub fn gen_ticks(
    seed: u64,
    days: usize,
    n_syms: usize,
    per_day: usize,
    out_of_order: bool,
) -> Vec<Tick> {
    let mut rng = XorShift64::new(seed);
    let active = n_syms.saturating_sub(2).max(1);
    let mut out: Vec<Tick> = Vec::with_capacity(days * per_day);
    for day in 0..days {
        let day_start = BASE_NS + (day as i64) * NS_PER_DAY;
        let day_rows_start = out.len();
        let mut burst_left = 0usize;
        let mut last_ts = day_start;
        for _ in 0..per_day {
            let u = rng.unit();
            // Skewed pick: most mass on low indexes.
            let sym_idx = ((u * u * u) * active as f64) as usize;
            let sym_idx = sym_idx.min(active - 1);
            let ts_ns = if burst_left > 0 {
                burst_left -= 1;
                last_ts + (rng.below(5) as i64) * 1_000_000
            } else if rng.chance(0.10) {
                // Start a burst: several rows within a few ms.
                burst_left = (rng.below(6) + 1) as usize;
                day_start + (rng.below(12 * 3600) as i64) * NS_PER_SEC
            } else if rng.chance(0.20) {
                // Quantised to the minute: equal timestamps abound.
                day_start + (rng.below(12 * 60) as i64) * 60 * NS_PER_SEC
            } else {
                day_start
                    + (rng.below(12 * 3600) as i64) * NS_PER_SEC
                    + (rng.below(1_000_000) as i64) * 1_000
            };
            last_ts = ts_ns;
            let px = if rng.chance(0.03) {
                None
            } else {
                Some(100.0 + sym_idx as f64 * 0.37 + rng.unit() * 5.0)
            };
            let qty = (rng.below(1000) + 1) as i64;
            out.push(Tick {
                ts_ns,
                sym: symbol_name(sym_idx),
                px,
                qty,
            });
        }
        if out_of_order {
            // Local swaps: exchange each row with one up to 8 ahead.
            for i in day_rows_start..out.len() {
                let span = (out.len() - i).min(8);
                if span > 1 {
                    let j = i + (rng.below(span as u64) as usize);
                    out.swap(i, j);
                }
            }
        }
    }
    out
}

/// Format nanoseconds-since-epoch as `YYYY-MM-DD HH:MM:SS.ffffff` (UTC),
/// suitable for INSERT literals.
pub fn fmt_ts(ns: i64) -> String {
    let days = ns.div_euclid(NS_PER_DAY);
    let mut rem = ns.rem_euclid(NS_PER_DAY);
    let hour = rem / (3600 * NS_PER_SEC);
    rem -= hour * 3600 * NS_PER_SEC;
    let minute = rem / (60 * NS_PER_SEC);
    rem -= minute * 60 * NS_PER_SEC;
    let sec = rem / NS_PER_SEC;
    let micros = (rem % NS_PER_SEC) / 1_000;
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02} {hour:02}:{minute:02}:{sec:02}.{micros:06}")
}

/// Days since 1970-01-01 -> (year, month, day), proleptic Gregorian
/// (Howard Hinnant's algorithm).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}
