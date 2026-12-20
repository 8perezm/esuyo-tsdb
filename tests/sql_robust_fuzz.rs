//! Adversarial SQL robustness: every statement goes through
//! `Engine::execute`, which must return an error or a result — never
//! panic, abort, overflow the stack, loop forever or allocate without
//! bound. A fixed-seed PRNG makes every failure reproducible; the SQL
//! text is printed on failure so it can be added as a regression case.
//!
//! Tables cover every column type, both backends, sealed and unsealed
//! on-disk partitions, NULLs, empty partitions and deleted rows.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::{Duration, Instant};

use esuyo_tsdb::{Engine, QueryResult};

// ---------------------------------------------------------------------------
// Deterministic PRNG (xorshift64*), no external crate needed.
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn slice<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.below(xs.len())]
    }
    fn range(&mut self, lo: usize, hi: usize) -> usize {
        lo + self.below(hi - lo + 1)
    }
}

// ---------------------------------------------------------------------------
// Table setup
// ---------------------------------------------------------------------------

const CREATE_T: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, \
                        flag BOOLEAN, s SMALLINT, i INTEGER, r REAL, d NUMERIC(12,3), note TEXT) \
                        CLUSTER BY (sym)";

fn setup(engine: &Engine, seal: bool) {
    engine.execute(CREATE_T).expect("create t");
    engine
        .execute("CREATE TABLE q (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) CLUSTER BY (sym)")
        .expect("create q");
    load_rows(engine);
    if seal {
        engine.execute("SEAL TABLE t").expect("seal t");
        engine.execute("SEAL TABLE q").expect("seal q");
    }
}

/// Insert the fixture rows (and delete the first date, leaving an empty
/// partition behind). Split out of `setup` so the seeded fuzzer can
/// restore the exact fixture state between iterations.
fn load_rows(engine: &Engine) {
    // Three dates; empty partitions are created by INSERTs of other dates
    // and by the DELETE of every row on one date below.
    for (date, n) in [("2026-12-09", 3usize), ("2026-12-10", 4), ("2026-12-11", 3)] {
        for k in 0..n {
            let sym = if k % 3 == 0 { "NULL" } else { "'AAPL'" };
            let px = if k % 2 == 0 {
                "NULL".to_string()
            } else {
                format!("{}.5", k + 1)
            };
            let qty = if k == 1 {
                "NULL".to_string()
            } else {
                (k as i64 - 1).to_string()
            };
            let flag = if k % 2 == 0 { "true" } else { "false" };
            let note = if k % 4 == 0 { "NULL" } else { "'memo'" };
            let sql = format!(
                "INSERT INTO t VALUES ('{date} 10:{k:02}:00', {sym}, {px}, {qty}, \
                 {flag}, {}, {}, {}.25, {}.125, {note})",
                k as i16 - 1,
                k as i32 - 2,
                k + 1,
                k + 1,
            );
            engine.execute(&sql).expect("insert t");
        }
    }
    for k in 0..4 {
        let sql = format!(
            "INSERT INTO q VALUES ('2026-12-10 10:0{k}:00', 'AAPL', {})",
            k + 1
        );
        engine.execute(&sql).expect("insert q");
    }
    engine
        .execute("DELETE FROM t WHERE ts >= '2026-12-09 00:00:00' AND ts < '2026-12-10 00:00:00'")
        .expect("delete whole date");
}

/// Restore the fixture state exactly: drop every row the fuzzed
/// statements inserted into `t`/`q`, then reload the fixture rows.
///
/// The seeded fuzzer runs 1000 iterations against three long-lived
/// engines. Statements executed inside one iteration may legitimately
/// INSERT rows (e.g. the generated
/// `INSERT INTO t (ts, sym, qty) VALUES (..., 'AAPL', ...)`), and
/// BOOLEAN columns now accept NULL (catalog R10), so inserts that omit
/// the `flag` column succeed. Without a reset those rows accumulate
/// across iterations: by iteration 561 `t` held 9 'AAPL' rows instead
/// of the fixture's 4, and the 8-way self-join probe therefore
/// produced 9^7 * 4 = 19.1M result rows instead of 65k — tripping the
/// 10s hang detector even though the same query on the same data
/// takes the same time on pristine main (which rejects the inserts).
/// Resetting per iteration keeps every iteration's starting state
/// identical to the fixture the probes were validated on, while
/// statements within one iteration still see each other's effects.
fn reset_rows(engine: &Engine) {
    engine.execute("DELETE FROM t").expect("reset t");
    engine.execute("DELETE FROM q").expect("reset q");
    load_rows(engine);
}

fn run_one(engine: &Engine, sql: &str, ctx: &str) {
    let start = Instant::now();
    let res = catch_unwind(AssertUnwindSafe(|| {
        let _ = engine.execute(sql);
    }));
    let elapsed = start.elapsed();
    if res.is_err() {
        panic!("PANIC in Engine::execute [{ctx}] for SQL:\n{sql}");
    }
    // Hang bound, not a performance assertion: 60s leaves ample
    // headroom for the same statement to be scheduled slowly when
    // the whole suite runs in parallel under machine load (a 10s
    // wall-clock bound flaked there — the statement was merely
    // descheduled, not hung), while a genuinely hung statement
    // still trips it.
    assert!(
        elapsed < Duration::from_secs(60),
        "HANG/slow [{ctx}] {elapsed:?} for SQL:\n{sql}"
    );
}

// ---------------------------------------------------------------------------
// Probe: one statement per construction category. Each is also mutated
// in the seeded fuzzer below; keeping them here makes a failure obvious.
// ---------------------------------------------------------------------------

fn probes() -> Vec<String> {
    let mut v = Vec::new();
    let mut push = |s: &str| v.push(s.to_string());

    // Deep nesting / long chains.
    push("SELECT (((((((((1))))))))))");
    push(&format!(
        "SELECT {} FROM t",
        std::iter::repeat_n("1+", 300).collect::<String>() + "1"
    ));
    push(&format!(
        "SELECT * FROM t WHERE {}",
        std::iter::repeat_n("ts >= '2020-01-01' AND ", 300).collect::<String>()
            + "ts >= '2020-01-01'"
    ));
    push(&format!(
        "SELECT {}",
        "COALESCE(".repeat(100) + "1" + &",0)".repeat(100)
    ));
    push(&format!(
        "SELECT {}",
        "CASE WHEN 1=1 THEN ".repeat(50) + "1" + &" ELSE 0 END".repeat(50)
    ));
    push("SELECT * FROM t WHERE ts IN (SELECT ts FROM q WHERE sym IN (SELECT sym FROM t))");

    // Huge literals / identifiers.
    push(&format!("SELECT '{}'", "x".repeat(100_000)));
    push(&format!("SELECT {}", "9".repeat(4000)));
    push(&format!("SELECT \"{}\" FROM t", "a".repeat(50_000)));
    push(&format!(
        "SELECT * FROM t WHERE sym = '{}'",
        "y".repeat(100_000)
    ));

    // Extreme integers / numerics.
    push("SELECT 9223372036854775807 + 1");
    push("SELECT -9223372036854775807 - 1");
    push("SELECT 9223372036854775807 * 9223372036854775807");
    push("SELECT 170141183460469231731687303715884105727");
    push("SELECT 999999999999999999999999999999999999999999999999::numeric");
    push("SELECT CAST('999999999999999999999999999999999999' AS NUMERIC(5,2))");
    push("SELECT -(-9223372036854775807 - 1)");
    push("SELECT abs(-9223372036854775807 - 1)");

    // Timestamps / intervals (overflow).
    push("SELECT TIMESTAMP '9999-12-31 23:59:59.999999'");
    push("SELECT CAST('10000-01-01' AS TIMESTAMP)");
    push("SELECT TIMESTAMP '2026-12-11' + INTERVAL '9999999999999 seconds'");
    push("SELECT INTERVAL '9223372036854775807 weeks'");
    push("SELECT extract(epoch from TIMESTAMP '9999-12-31')");
    push("SELECT date_trunc('year', TIMESTAMP '0001-01-01')");
    push("SELECT TIMESTAMP '2026-12-11' - TIMESTAMP '0001-01-01'");

    // Division by zero / modulo.
    push("SELECT 1 / 0");
    push("SELECT 1 % 0");
    push("SELECT 1.0 / 0.0");
    push("SELECT qty / 0 FROM t");
    push("SELECT sum(qty) / 0 FROM t");

    // Huge LIMIT / OFFSET / generate_series.
    push("SELECT * FROM t LIMIT 9223372036854775807");
    push("SELECT * FROM t OFFSET 9223372036854775807");
    push("SELECT * FROM t LIMIT 9223372036854775807 OFFSET 9223372036854775807");
    push("SELECT r FROM generate_series(1, 1000000000) s(r) LIMIT 10");
    push("SELECT r FROM generate_series(-9223372036854775808, 9223372036854775807) s(r) LIMIT 10");
    push("SELECT r FROM generate_series(9223372036854775807, -9223372036854775808, -1) s(r) LIMIT 10");
    push("SELECT r FROM generate_series(1, 10, 0) s(r)");
    push("SELECT r FROM generate_series(1, 3, -1) s(r)");

    // Window frames.
    push("SELECT SUM(qty) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t");
    push("SELECT SUM(qty) OVER (ORDER BY ts ROWS BETWEEN 18446744073709551615 PRECEDING AND CURRENT ROW) FROM t");
    push("SELECT AVG(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 999999999 FOLLOWING AND UNBOUNDED FOLLOWING) FROM t");
    push("SELECT ROW_NUMBER() OVER (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t");

    // SAMPLE BY tiny / zero buckets.
    push("SELECT COUNT(*) FROM t SAMPLE BY 0ns");
    push("SELECT COUNT(*) FROM t SAMPLE BY 1ns FILL(NULL)");
    push("SELECT sym, COUNT(*) FROM t SAMPLE BY 1us FILL(LINEAR)");
    push("SELECT COUNT(*) FROM t SAMPLE BY 9223372036854775807ns");
    push("SELECT COUNT(*) FROM t SAMPLE BY 999999999w FILL(NULL)");

    // ASOF / many-way joins / type mismatches.
    push("SELECT t.sym, q.bid FROM t ASOF JOIN q ON (t.sym = q.sym)");
    push("SELECT t.sym, q.bid FROM t LT JOIN q ON (t.sym = q.sym) TOLERANCE 9223372036854775807ns");
    push("SELECT * FROM t a JOIN t b ON a.sym = b.sym JOIN t c ON b.sym = c.sym JOIN q d ON c.sym = d.sym");
    push("SELECT * FROM t a CROSS JOIN t b CROSS JOIN q c");
    push("SELECT * FROM t WHERE sym = 1");
    push("SELECT * FROM t WHERE ts = 'not a timestamp'");
    push("SELECT * FROM t WHERE d > 'abc'");
    push("SELECT CAST(sym AS LONG) FROM t");
    push("SELECT * FROM t ORDER BY CAST(ts AS SYMBOL)");
    push("INSERT INTO t VALUES ('2026-12-11', 'A', 'not-a-double', 'x', 'maybe', 99999, 9999999999, 1e400, 'abc', 'n')");
    push("INSERT INTO t (ts, qty) VALUES ('2026-12-11', DEFAULT)");

    // Nested derived tables / many-way joins / long IN / UNION chains.
    push("SELECT * FROM (SELECT * FROM (SELECT * FROM (SELECT * FROM t) a) b) c");
    push(
        "SELECT a.sym FROM t a JOIN t b ON a.sym=b.sym JOIN t c ON b.sym=c.sym \
          JOIN t d ON c.sym=d.sym JOIN t e ON d.sym=e.sym JOIN q f ON e.sym=f.sym \
          JOIN t g ON f.sym=g.sym JOIN t h ON g.sym=h.sym",
    );
    push(&format!(
        "SELECT * FROM t WHERE qty IN ({})",
        std::iter::repeat_n("1,", 5000).collect::<String>() + "1"
    ));
    push(&format!(
        "SELECT 1 {}",
        std::iter::repeat_n("UNION ALL SELECT 1 ", 500).collect::<String>()
    ));
    push("SELECT COUNT(*) FROM t SAMPLE BY 1m FILL(LINEAR)");
    push("SELECT to_timestamp(1e300)");
    push("SELECT to_timestamp(-1e300)");
    push("SELECT extract(epoch from to_timestamp(9223372036854775807))");
    push("SELECT 1::numeric(1000,500)");
    push("SELECT CAST('1e1000000' AS DOUBLE)");
    push("SELECT * FROM t ORDER BY 1000000000000000000000");
    push("SELECT * FROM t LIMIT -1 OFFSET -9223372036854775807");
    push("SELECT * FROM t ASOF JOIN q ON (t.sym = q.sym) TOLERANCE -1ns");

    v
}

/// These used to panic with "attempt to subtract with overflow" in
/// `generate_series_values_from_nums`: `hi - lo` overflowed i64 before
/// the 10k-row expansion cap could reject the statement.
#[test]
fn extreme_generate_series_bounds_do_not_panic() {
    let engine = Engine::in_memory();
    setup(&engine, false);
    for sql in [
        "SELECT r FROM generate_series(-9223372036854775807 - 1, 9223372036854775807) s(r)",
        "SELECT r FROM generate_series(9223372036854775807, -9223372036854775807 - 1, -1) s(r)",
        "SELECT r FROM generate_series(-9223372036854775807, 9223372036854775807, 2) s(r)",
        "SELECT r FROM generate_series(-9223372036854775807 - 1, 9223372036854775807, 1) s(r) LIMIT 1",
    ] {
        run_one(&engine, sql, "mem/generate-series-regression");
    }
}

/// A 500-leg UNION chain used to build a 500-deep left-deep AST whose
/// planner recursion overflowed the thread stack (SIGABRT). The shape
/// validator now rejects chains past `MAX_SET_LEGS` with a parse error.
#[test]
fn long_union_chains_rejected_without_stack_overflow() {
    let engine = Engine::in_memory();
    setup(&engine, false);
    for legs in [129usize, 200, 500, 2000] {
        let sql = format!("SELECT 1 {}", "UNION ALL SELECT 1 ".repeat(legs));
        let res = catch_unwind(AssertUnwindSafe(|| engine.execute(&sql)));
        assert!(res.is_ok(), "PANIC on UNION chain with {legs} legs");
        assert!(
            res.unwrap().is_err(),
            "expected error for {legs} UNION legs"
        );
    }
    // Just under the bound still plans.
    let sql = format!("SELECT 1 {}", "UNION ALL SELECT 1 ".repeat(60));
    assert!(engine.execute(&sql).is_ok(), "61 UNION legs should work");
}

/// A flat `1+1+...` chain is left-deep in the AST. The planner and
/// evaluator recurse once per link with large frames: 96 links used to
/// overflow the thread stack (SIGABRT) because the depth limit only
/// flattened AND/OR spines. The bound is now low enough to reject
/// such chains with a parse error before they are planned.
#[test]
fn long_non_shortcircuit_chains_rejected_without_stack_overflow() {
    let engine = Engine::in_memory();
    for links in [96usize, 200, 1000] {
        let sql = format!("SELECT {}1", "1+".repeat(links));
        let res = catch_unwind(AssertUnwindSafe(|| engine.execute(&sql)));
        assert!(res.is_ok(), "PANIC on {links}-link arithmetic chain");
        assert!(
            res.unwrap().is_err(),
            "expected a clean error for {links}-link chain"
        );
    }
    let sql = format!("SELECT {}1", "1+".repeat(32));
    assert!(engine.execute(&sql).is_ok(), "32-link chain should work");
}

/// DDL / DML mutation shapes: a bad default, an over-wide numeric,
/// column reordering, deletion of a whole partition and re-insertion
/// after the schema changed. None may abort the process.
#[test]
fn ddl_and_dml_mutations_are_clean() {
    let check = |engine: &Engine, label: &str| {
        setup(engine, false);
        for sql in [
            "ALTER TABLE t ALTER COLUMN qty SET DEFAULT 9223372036854775807",
            "ALTER TABLE t ALTER COLUMN qty SET DEFAULT 1e400",
            "ALTER TABLE t ALTER COLUMN note SET DEFAULT 'x'",
            "ALTER TABLE t ADD COLUMN wide NUMERIC(1000, 500)",
            "ALTER TABLE t ADD COLUMN wide NUMERIC(1000, 500) DEFAULT 1e300",
            "ALTER TABLE t REORDER COLUMNS (ts, sym, px, qty, flag, s, i, r, d, note)",
            "ALTER TABLE t DROP COLUMN note",
            "DELETE FROM t",
            "INSERT INTO t DEFAULT VALUES",
            "INSERT INTO t (ts) VALUES ('2026-12-12 00:00:00')",
            "UPDATE t SET qty = 1 / 0",
            "CREATE TABLE t (ts TIMESTAMP)",
            "DROP TABLE q",
            "SELECT * FROM t",
            "SELECT COUNT(*) FROM t SAMPLE BY 1ns FILL(NULL)",
        ] {
            run_one(engine, sql, label);
        }
    };
    check(&Engine::in_memory(), "mem/ddl");
    let dir = tempfile::tempdir().expect("tempdir");
    check(&Engine::open(dir.path()).expect("open"), "disk/ddl");
}

/// Huge row-count requests must not expand into unbounded results:
/// the table has 10 live rows, and generate_series expansion is capped
/// by the engine's rewrite regardless of the requested bounds.
#[test]
fn huge_row_count_requests_stay_bounded() {
    let engine = Engine::in_memory();
    setup(&engine, false);
    for sql in [
        "SELECT * FROM t LIMIT 9223372036854775807",
        "SELECT * FROM t OFFSET 9223372036854775807",
        "SELECT * FROM t LIMIT 9223372036854775807 OFFSET 9223372036854775807",
        "SELECT r FROM generate_series(1, 1000000000) s(r) LIMIT 1000000000",
        "SELECT r FROM generate_series(1, 1000000) s(r)",
    ] {
        let res = match engine.execute(sql) {
            Ok(r) => r,
            // A clean rejection is an acceptable outcome for an
            // over-sized request; only unbounded success is a bug.
            Err(_) => continue,
        };
        let n = match res {
            QueryResult::Rows(rs) => rs.row_count(),
            QueryResult::Command { .. } => 0,
        };
        assert!(n <= 10_000, "{sql}: produced {n} rows (unbounded)");
    }
}

#[test]
fn probe_all_categories_in_memory() {
    let engine = Engine::in_memory();
    setup(&engine, false);
    for sql in probes() {
        run_one(&engine, &sql, "mem/probe");
    }
}

#[test]
fn probe_all_categories_disk_open() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    setup(&engine, false);
    for sql in probes() {
        run_one(&engine, &sql, "disk-open/probe");
    }
}

#[test]
fn probe_all_categories_disk_sealed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    setup(&engine, true);
    for sql in probes() {
        run_one(&engine, &sql, "disk-sealed/probe");
    }
}

// ---------------------------------------------------------------------------
// Seeded generation + mutation
// ---------------------------------------------------------------------------

const SEED: u64 = 0x5A17_51DE_C0DE;

const EXTREMES: &[&str] = &[
    "0",
    "-1",
    "9223372036854775807",
    "-9223372036854775807 - 1",
    "18446744073709551615",
    "1e400",
    "999999999999999999999999999999999999999999",
    "'9999-12-31 23:59:59.999999'",
    "'0001-01-01'",
    "'not-a-number'",
    "NULL",
    "DEFAULT",
];

const TAILS: &[&str] = &[
    "",
    " LIMIT 9223372036854775807",
    " OFFSET 18446744073709551615",
    " LIMIT 10 OFFSET 9223372036854775807",
    " ORDER BY ts",
    " ORDER BY qty DESC",
    " SAMPLE BY 1ns",
    " SAMPLE BY 1ns FILL(NULL)",
    " SAMPLE BY 0s",
    " SAMPLE BY 9223372036854775807ns FILL(LINEAR)",
    " WHERE qty / 0 > 1",
    " WHERE sym IN ('AAPL', NULL)",
];

fn gen_expr(rng: &mut Rng, depth: usize) -> String {
    if depth == 0 {
        return (*rng.slice(EXTREMES)).to_string();
    }
    let a = gen_expr(rng, depth - 1);
    let b = gen_expr(rng, depth - 1);
    let k = rng.below(14);
    match k {
        0 => format!("({a} + {b})"),
        1 => format!("({a} - {b})"),
        2 => format!("({a} * {b})"),
        3 => format!("({a} / {b})"),
        4 => format!("({a} % {b})"),
        5 => format!("COALESCE({a}, {b})"),
        6 => format!("CASE WHEN {a} THEN {b} ELSE {a} END"),
        7 => format!(
            "CAST({a} AS {})",
            *rng.slice(&["LONG", "DOUBLE", "TEXT", "TIMESTAMP", "NUMERIC(6,2)"])
        ),
        8 => format!("abs({a})"),
        9 => format!("extract(epoch from TIMESTAMP '2026-12-11') + {a}"),
        10 => format!(
            "date_trunc({}, TIMESTAMP '2026-12-11')",
            *rng.slice(&["'ns'", "'us'", "'second'", "'day'", "'year'"])
        ),
        11 => format!("{a} AND {b}"),
        12 => format!("{a} = {b}"),
        _ => format!("(((({a}))))"),
    }
}

fn generated(rng: &mut Rng) -> String {
    let depth = rng.range(0, 3);
    let expr = gen_expr(rng, depth);
    let tail = *rng.slice(TAILS);
    let bucket = *rng.slice(&["1ns", "1us", "1m", "1h", "1d"]);
    let fill = *rng.slice(&["NULL", "PREV", "LINEAR"]);
    let sym_cell = *rng.slice(&["'AAPL'", "DEFAULT", "NULL", "123"]);
    let qty_cell = *rng.slice(EXTREMES);
    match rng.below(9) {
        0 => format!("SELECT {expr} FROM t{tail}"),
        1 => format!("SELECT sym, SUM(qty) OVER (ORDER BY ts ROWS BETWEEN {} PRECEDING AND {} FOLLOWING) FROM t{tail}",
                     rng.below(4), rng.below(4)),
        2 => format!("SELECT t.sym, q.bid FROM t ASOF JOIN q ON (t.sym = q.sym) WHERE {expr}"),
        3 => format!("SELECT COUNT(*) FROM t GROUP BY sym HAVING {expr}"),
        4 => format!("SELECT sym, ts, {expr} FROM t LATEST ON ts PARTITION BY sym"),
        5 => format!("SELECT sym, COUNT(*) FROM t SAMPLE BY {bucket} FILL({fill}) ORDER BY ts, sym"),
        6 => format!("SELECT * FROM t WHERE {expr} ORDER BY ts LIMIT {}", rng.range(0, 20)),
        7 => format!("INSERT INTO t (ts, sym, qty) VALUES ('2026-12-11 12:00:00', {sym_cell}, {qty_cell})"),
        _ => format!("SELECT {expr}{tail}"),
    }
}

fn mutate(rng: &mut Rng, seed: &str) -> String {
    // Keep mutations bounded: the dedicated probes already cover huge
    // literals, and a 100k string multiplied per mutation would be slow.
    let mut s = if seed.len() > 4000 {
        seed[..4000].to_string()
    } else {
        seed.to_string()
    };
    if s.is_empty() {
        return s;
    }
    match rng.below(8) {
        0 => {
            let p = rng.below(s.len() + 1);
            let c = b"09()' /*"[rng.below(8)];
            s.insert(p, c as char);
        }
        1 => {
            let p = rng.below(s.len());
            s.remove(p);
        }
        2 => {
            let p = rng.below(s.len());
            s.replace_range(
                p..p + 1,
                &((b'A' + rng.below(26) as u8) as char).to_string(),
            );
        }
        3 => {
            let p = rng.below(s.len() + 1);
            let q = rng.below(s.len() + 1);
            let lo = p.min(q);
            let hi = p.max(q);
            let part = s[lo..hi].to_string();
            s.push_str(&part);
        }
        4 => {
            s.truncate(rng.below(s.len() + 1));
        }
        5 => {
            s.insert_str(0, "(((");
            s.push_str(")))");
        }
        6 => {
            s.push_str(rng.slice(TAILS));
        }
        _ => {
            // Replace a random token with an extreme value.
            let toks: Vec<String> = s.split_whitespace().map(str::to_string).collect();
            if !toks.is_empty() {
                let i = rng.below(toks.len());
                let start = s.find(&toks[i]).unwrap_or(0);
                s.replace_range(start..start + toks[i].len(), rng.slice(EXTREMES));
            }
        }
    }
    s
}

/// Each iteration generates one statement and mutates three seed
/// statements against all three table layouts. The seed is fixed so a
/// failure can be reproduced by rerunning this test unchanged.
#[test]
fn seeded_generated_and_mutated_statements() {
    // Defaults are fixed for reproducibility; env overrides let a
    // developer run a longer/deeper exploration without editing the
    // committed test.
    let seed = std::env::var("SQL_FUZZ_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(SEED);
    let iterations: usize = std::env::var("SQL_FUZZ_ITERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);
    let mut rng = Rng::new(seed);
    let mem = Engine::in_memory();
    setup(&mem, false);
    let d_open = tempfile::tempdir().expect("tempdir");
    let disk_open = Engine::open(d_open.path()).expect("open");
    setup(&disk_open, false);
    let d_sealed = tempfile::tempdir().expect("tempdir");
    let disk_sealed = Engine::open(d_sealed.path()).expect("open");
    setup(&disk_sealed, true);

    let seeds = probes();
    let engines: [(&Engine, &str); 3] = [
        (&mem, "mem/fuzz"),
        (&disk_open, "disk-open/fuzz"),
        (&disk_sealed, "disk-sealed/fuzz"),
    ];

    for iter in 0..iterations {
        // Every iteration starts from the fixture state; see
        // `reset_rows`. Without this, successful fuzz INSERTs
        // accumulate and legitimately huge join results trip the
        // hang detector (19.1M rows).
        for (engine, _) in &engines {
            reset_rows(engine);
        }
        let mut statements = vec![generated(&mut rng)];
        for _ in 0..3 {
            let seed = rng.slice(&seeds);
            statements.push(mutate(&mut rng, seed));
        }
        for sql in statements {
            if sql.len() > 200_000 {
                continue;
            }
            for (engine, label) in engines {
                run_one(engine, &sql, &format!("{label}/iter{iter}"));
            }
        }
    }
}

/// Regression: the exact statement that tripped the hang
/// detector at seeded-fuzz iteration 561 (note the space in
/// `c .sym`, preserved from the mutation) must stay fast on the
/// fixture tables, where the 8-way self-join yields
/// 4^7 * 4 = 65,536 rows. A planner/executor regression that turned
/// the hash join into a nested loop over a cross product would blow
/// past this bound by orders of magnitude; the bound is set with
/// ~50x margin over the observed debug time (~0.1s) so it only trips
/// on a genuine blowup, never on host noise. The complementary
/// failure mode — the fixture state itself growing until the join
/// legitimately returns 19.1M rows — is covered by the per-iteration
/// `reset_rows` in the seeded fuzzer above (negative control: with
/// 9 'AAPL' rows in `t` this same statement takes ~9s in a debug
/// build and produces 19,131,876 rows).
#[test]
fn eight_way_self_join_on_fixture_is_fast() {
    let engine = Engine::in_memory();
    setup(&engine, false);
    let sql = "SELECT a.sym FROM t a JOIN t b ON a.sym=b.sym JOIN t c ON b.sym=c .sym \
               JOIN t d ON c.sym=d.sym JOIN t e ON d.sym=e.sym JOIN q f ON e.sym=f.sym \
               JOIN t g ON f.sym=g.sym JOIN t h ON g.sym=h.sym";
    let start = Instant::now();
    let res = engine.execute(sql).expect("8-way self-join");
    let elapsed = start.elapsed();
    match res {
        QueryResult::Rows(rs) => assert_eq!(rs.row_count(), 65_536, "8-way self-join row count"),
        QueryResult::Command { .. } => panic!("8-way self-join returned a command result"),
    }
    assert!(
        elapsed < Duration::from_secs(5),
        "8-way self-join on the small fixture took {elapsed:?} (bound 5s)"
    );
}
