//! Phase 7a correctness net:
//! - Layout matrix: fixed query battery over
//!   {memory, disk} x {ts-ordered, clustered+sealed}, all results
//!   must match the {memory, ts-ordered} reference exactly.
//! - Randomized differential: >= 5_000 cases comparing a plain
//!   engine against a clustered+sealed engine (both in-memory)
//!   over identical generated data (NULL syms/prices, duplicate
//!   timestamps, empty/single-row tables, tail inserts after seal).

use esuyo_tsdb::{Engine, QueryResult};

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

const TRADES_SQL: &str = "\
('2026-01-01 00:00:01', 'AAA', 10.0, 1), \
('2026-01-01 00:00:03', 'BBB', 30.0, 3), \
('2026-01-01 00:00:02', 'AAA', 20.0, 2), \
('2026-01-01 00:00:04', 'BBB', NULL, 4), \
('2026-01-01 00:00:05', NULL, 50.0, 5), \
('2026-01-02 00:00:01', 'AAA', 11.0, 6), \
('2026-01-02 00:00:02', 'BBB', 22.0, 7)";

const QUOTES_SQL: &str = "\
('2026-01-01 00:00:02', 'AAA', 9.0), \
('2026-01-01 00:00:01', 'BBB', 19.0), \
('2026-01-02 00:00:00', 'AAA', 12.0), \
('2026-01-01 00:00:06', 'BBB', 21.0)";

fn run_battery(engine: &Engine, clustered: bool) -> Vec<(String, Vec<Vec<Option<String>>>)> {
    if clustered {
        ok(
            engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
        );
        ok(
            engine,
            "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) CLUSTER BY (sym)",
        );
    } else {
        ok(
            engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        );
        ok(
            engine,
            "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)",
        );
    }
    ok(engine, &format!("INSERT INTO trades VALUES {TRADES_SQL}"));
    ok(engine, &format!("INSERT INTO quotes VALUES {QUOTES_SQL}"));
    if clustered {
        ok(engine, "SEAL TABLE trades");
        ok(engine, "SEAL TABLE quotes");
    }
    let queries: Vec<(&str, &str)> = vec![
        (
            "probe",
            "SELECT ts, px, qty FROM trades WHERE sym = 'AAA' ORDER BY ts, px",
        ),
        (
            "in_range",
            "SELECT ts, sym, px FROM trades \
             WHERE sym IN ('AAA', 'BBB') AND ts >= '2026-01-01 00:00:02' \
             AND ts < '2026-01-02 00:00:00' ORDER BY ts, sym, px",
        ),
        (
            "groupby",
            "SELECT sym, count(*), count(px), sum(qty), avg(px), min(px), max(px) \
             FROM trades GROUP BY sym ORDER BY sym",
        ),
        (
            "sample",
            "SELECT ts, sym, count(*), sum(qty), avg(px) FROM trades \
             SAMPLE BY 1h ORDER BY ts, sym",
        ),
        // Phase 7c: direct-kernel SAMPLE BY with a symbol filter
        // (discharged by slice selection) and the fused fallback
        // with an extra predicate (must mask per-row).
        (
            "sample_sym_in",
            "SELECT ts, sym, count(*), sum(qty), avg(px), min(px), max(px) \
             FROM trades WHERE sym IN ('AAA', 'BBB') \
             AND ts >= '2026-01-01 00:00:00' AND ts < '2026-01-02 00:00:00' \
             SAMPLE BY 1h ORDER BY ts, sym",
        ),
        (
            "sample_extra_pred",
            "SELECT ts, sym, count(*), sum(qty), avg(px) FROM trades \
             WHERE px > 15.0 SAMPLE BY 1h ORDER BY ts, sym",
        ),
        (
            "latest",
            "SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym",
        ),
        (
            "topk_desc",
            "SELECT ts, sym, px FROM trades ORDER BY ts DESC LIMIT 3",
        ),
        (
            "topk_asc",
            "SELECT ts, sym, px FROM trades ORDER BY ts ASC LIMIT 2",
        ),
        (
            "window",
            "SELECT sym, ts, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS lagpx \
             FROM trades ORDER BY sym, ts, px",
        ),
        (
            "asof_agg",
            "SELECT count(*), count(q.bid), sum(q.bid) FROM trades t \
             ASOF JOIN quotes q ON (t.sym = q.sym)",
        ),
        (
            "asof_rows",
            "SELECT t.sym, t.ts, q.bid FROM trades t ASOF JOIN quotes q \
             ON (t.sym = q.sym) ORDER BY t.ts, t.sym",
        ),
        // Phase 7c: tolerance + strict bound exercise the chunked
        // gallop matcher and the parted range skip in
        // `try_asof_direct` / the streaming-agg matcher (multi-day
        // left crosses right partitions; clustered left is
        // symbol-grouped, so per-symbol monotonicity is what makes
        // gallop eligible there).
        (
            "asof_rows_tol",
            "SELECT t.sym, t.ts, q.bid FROM trades t ASOF JOIN quotes q \
             ON (t.sym = q.sym) TOLERANCE 2s ORDER BY t.ts, t.sym",
        ),
        (
            "asof_rows_strict",
            "SELECT t.sym, t.ts, q.bid FROM trades t ASOF JOIN quotes q \
             ON (t.sym = q.sym AND q.ts < t.ts) ORDER BY t.ts, t.sym",
        ),
        (
            "asof_agg_tol",
            "SELECT count(*), count(q.bid), avg(t.px - q.bid) FROM trades t \
             ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 90m",
        ),
    ];
    queries
        .iter()
        .map(|(name, sql)| (name.to_string(), text_rows(engine, sql)))
        .collect()
}

#[test]
fn layout_matrix_matches_reference() {
    let reference = run_battery(&Engine::in_memory(), false);

    // {memory, clustered}
    let mem_clustered = run_battery(&Engine::in_memory(), true);
    assert_eq!(mem_clustered, reference, "memory x clustered");

    // {disk, ts-ordered}
    let d1 = tempfile::tempdir().expect("tempdir");
    let disk_plain = Engine::open(d1.path()).expect("open disk plain");
    assert_eq!(run_battery(&disk_plain, false), reference, "disk x plain");
    drop(disk_plain);

    // {disk, clustered}
    let d2 = tempfile::tempdir().expect("tempdir");
    let disk_clustered = Engine::open(d2.path()).expect("open disk clustered");
    assert_eq!(
        run_battery(&disk_clustered, true),
        reference,
        "disk x clustered"
    );
    drop(disk_clustered);
}

// ---------------------------------------------------------------------
// Randomized differential (plain vs clustered+sealed, in-memory).
// ---------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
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
}

#[derive(Clone, Debug)]
struct Row {
    day: u64, // 1 or 2 (2026-01-0day)
    secs: u64,
    sym: Option<u64>,
    px_half: Option<i64>, // px * 2 (exact in f64 for our ranges)
    qty: Option<i64>,
}

impl Row {
    fn sql(&self, float_col: &str) -> String {
        let _ = float_col;
        let sym = match self.sym {
            Some(s) => format!("'S{s}'"),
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
        let hh = self.secs / 3600;
        let mm = (self.secs % 3600) / 60;
        let ss = self.secs % 60;
        format!(
            "('2026-01-{:02} {:02}:{:02}:{:02}', {sym}, {px}, {qty})",
            self.day, hh, mm, ss
        )
    }
    fn sql_quote(&self) -> String {
        let sym = match self.sym {
            Some(s) => format!("'S{s}'"),
            None => "NULL".to_string(),
        };
        let bid = match self.px_half {
            Some(h) => format!("{:.1}", h as f64 / 2.0),
            None => "NULL".to_string(),
        };
        let hh = self.secs / 3600;
        let mm = (self.secs % 3600) / 60;
        let ss = self.secs % 60;
        format!(
            "('2026-01-{:02} {:02}:{:02}:{:02}', {sym}, {bid})",
            self.day, hh, mm, ss
        )
    }
}

fn gen_rows(rng: &mut Rng, max_rows: u64, nsyms: u64, unique_ts: bool) -> Vec<Row> {
    let choices = [0u64, 1, 2, 3, 5, 9, 20, 45, 80];
    let n = if max_rows == 0 {
        choices[rng.below(choices.len() as u64) as usize]
    } else {
        rng.below(max_rows + 1)
    };
    let mut rows: Vec<Row> = Vec::new();
    // Unique-ts mode: distinct slots permuted over insertion order.
    let mut slots: Vec<u64> = (0..n).map(|i| i * 61 + 7).collect();
    if unique_ts {
        for i in (1..slots.len()).rev() {
            let j = rng.below(i as u64 + 1) as usize;
            slots.swap(i, j);
        }
    }
    for &slot in &slots {
        let secs = if unique_ts {
            slot
        } else {
            // Small pool -> duplicate timestamps are common.
            rng.below(12) * 300 + rng.below(3) * 10
        };
        rows.push(Row {
            day: 1 + rng.below(2),
            secs,
            sym: if nsyms == 0 || rng.chance(10) {
                None
            } else {
                Some(rng.below(nsyms))
            },
            px_half: if rng.chance(10) {
                None
            } else {
                Some(rng.below(400) as i64)
            },
            qty: if rng.chance(10) {
                None
            } else {
                Some(rng.below(50) as i64)
            },
        });
    }
    rows
}

fn insert_sql(table: &str, rows: &[Row], quote: bool) -> Option<String> {
    if rows.is_empty() {
        return None;
    }
    let vals: Vec<String> = rows
        .iter()
        .map(|r| if quote { r.sql_quote() } else { r.sql("") })
        .collect();
    Some(format!("INSERT INTO {table} VALUES {}", vals.join(", ")))
}

#[test]
fn randomized_differential_plain_vs_clustered() {
    const CASES: u64 = 5_000;
    for case in 0..CASES {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ case.wrapping_mul(0xBF58_476D_1CE4_E5B9));
        let template = case % 8;
        let unique_ts = template == 5;
        let nsyms = 1 + rng.below(6);
        let trades = gen_rows(&mut rng, 0, nsyms, unique_ts);
        let quotes = gen_rows(&mut rng, 20, nsyms, false);

        // Optional tail inserts (applied after sealing on the
        // clustered side; identical data on the plain side).
        let with_tail = template != 5 && case % 5 == 0;
        let tail = if with_tail {
            gen_rows(&mut rng, 5, nsyms, false)
        } else {
            Vec::new()
        };

        let plain = Engine::in_memory();
        let clustered = Engine::in_memory();
        for (engine, is_clustered) in [(&plain, false), (&clustered, true)] {
            if is_clustered {
                ok(
                    engine,
                    "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
                );
                ok(
                    engine,
                    "CREATE TABLE q (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) CLUSTER BY (sym)",
                );
            } else {
                ok(
                    engine,
                    "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
                );
                ok(
                    engine,
                    "CREATE TABLE q (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)",
                );
            }
            if let Some(sql) = insert_sql("t", &trades, false) {
                ok(engine, &sql);
            }
            if let Some(sql) = insert_sql("q", &quotes, true) {
                ok(engine, &sql);
            }
            if is_clustered {
                ok(engine, "SEAL TABLE t");
                ok(engine, "SEAL TABLE q");
            }
            if let Some(sql) = insert_sql("t", &tail, false) {
                ok(engine, &sql);
            }
        }

        let queries: Vec<String> = match template {
            0 => vec![
                "SELECT sym, count(*), count(px), count(qty), sum(qty), avg(px), min(px), max(px) \
                 FROM t GROUP BY sym ORDER BY sym"
                    .to_string(),
            ],
            1 => {
                let s = rng.below(nsyms + 1);
                vec![format!(
                    "SELECT ts, px, qty FROM t WHERE sym = 'S{s}' ORDER BY ts, px, qty"
                )]
            }
            2 => vec!["SELECT ts, sym, px, qty FROM t \
                 WHERE sym IN ('S0', 'S2') AND ts >= '2026-01-01 00:15:00' \
                 AND ts < '2026-01-02 00:00:00' ORDER BY ts, sym, px, qty"
                .to_string()],
            3 => vec![
                "SELECT ts, sym, count(*), sum(qty), avg(px), min(px), max(px) FROM t \
                 SAMPLE BY 1h ORDER BY ts, sym"
                    .to_string(),
            ],
            4 => vec![
                "SELECT sym, ts, px, qty FROM t LATEST ON ts PARTITION BY sym ORDER BY sym"
                    .to_string(),
            ],
            5 => vec![
                "SELECT ts, sym, px, qty FROM t ORDER BY ts DESC LIMIT 5".to_string(),
                "SELECT ts, sym, px, qty FROM t ORDER BY ts ASC LIMIT 3".to_string(),
            ],
            6 => vec![
                "SELECT sym, ts, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l \
                 FROM t ORDER BY sym, ts, px"
                    .to_string(),
            ],
            _ => {
                if case % 16 == 7 {
                    vec!["SELECT count(*), count(q.bid), sum(q.bid) FROM t \
                         ASOF JOIN q ON (t.sym = q.sym) TOLERANCE 30m"
                        .to_string()]
                } else if case % 32 == 15 {
                    // Row-producing ASOF (materialising matcher)
                    // with tolerance, ordered for determinism.
                    vec!["SELECT t.sym, t.ts, t.px, q.bid FROM t \
                         ASOF JOIN q ON (t.sym = q.sym) TOLERANCE 30m \
                         ORDER BY t.ts, t.sym, t.px"
                        .to_string()]
                } else {
                    vec!["SELECT count(*), count(q.bid), sum(q.bid) FROM t \
                         ASOF JOIN q ON (t.sym = q.sym)"
                        .to_string()]
                }
            }
        };

        for q in &queries {
            let expected = text_rows(&plain, q);
            let actual = text_rows(&clustered, q);
            assert_eq!(
                actual, expected,
                "case {case} template {template} query {q:?}\n\
                 trades={trades:?}\nquotes={quotes:?}\ntail={tail:?}"
            );
        }
    }
}
