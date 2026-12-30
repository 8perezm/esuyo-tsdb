#![allow(dead_code)]

//! #436 / #316 C3 residual drift: the two soak queries must read only
//! what the answer needs at any table size.
//!
//! ASOF: `SELECT t.sym, q.px FROM trades t ASOF JOIN quotes q
//! ON (t.sym = q.sym) ORDER BY t.ts, t.sym LIMIT 20` (the exact soak
//! query) trimmed the join match work to the top-20 left rows in the
//! first #436 fix, but the left scan still materialised EVERY trades
//! row. `ExecStats::rows_scanned` must stay bounded by the LIMIT
//! (per-partition/slice candidates), not by the table size.
//!
//! SAMPLE BY: `SELECT ts, sym, AVG(px) FROM trades SAMPLE BY 1d
//! ORDER BY ts, sym LIMIT 50` (the exact soak query) aggregated every
//! partition even though groups past the first 50 in (bucket, key)
//! order cannot appear in the answer. Partitions past the first 50
//! groups must not be scanned.
//!
//! Correctness oracles: every limited query is compared cell-for-cell
//! against the same query without LIMIT (which never trims), sliced
//! in the test. Data lives on disk in a CLUSTER BY (sym) table sealed
//! per day, the soak shape (parted slices ts-sorted per symbol).

mod common;

use common::ticks::{fmt_ts, BASE_NS, NS_PER_SEC};
use esuyo_tsdb::{Engine, QueryResult, Value};

fn ok(engine: &Engine, sql: &str) {
    engine.execute(sql).unwrap_or_else(|e| {
        panic!(
            "statement failed: {}...\nerror: {e}",
            &sql[..sql.len().min(200)]
        )
    });
}

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn rows_with_stats(engine: &Engine, sql: &str) -> (Vec<Vec<Value>>, esuyo_tsdb::ExecStats) {
    let (result, stats) = engine
        .execute_with_stats(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql:?}\nerror: {e}"));
    match result {
        QueryResult::Rows(rs) => (rs.rows(), stats),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

const SYMS: [&str; 5] = ["AAPL", "MSFT", "GOOG", "AMZN", "NVDA"];
const DAYS: usize = 20;
const PER_DAY: usize = 3000;

/// Disk engine, soak-shaped: trades/quotes CLUSTER BY (sym), PER_DAY
/// trades on each of DAYS consecutive days (ts within the day from the
/// soak's `(seq*37)%86400` pattern), 100 quotes/day with shuffled ts.
/// Every date is sealed, as soak maintenance does.
fn seeded_engine() -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    ok(
        &engine,
        "CREATE TABLE trades (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    let mut seq: i64 = 0;
    for day in 0..DAYS {
        let base = BASE_NS + (day as i64) * 86_400 * NS_PER_SEC;
        for _chunk_start in (0..PER_DAY).step_by(500) {
            let mut sql = String::from("INSERT INTO trades (id, ts, sym, px, qty) VALUES ");
            for j in 0..500 {
                seq += 1;
                if j > 0 {
                    sql.push_str(", ");
                }
                let secs = (seq * 37) % 86_400;
                let sym = SYMS[(seq as usize) % SYMS.len()];
                let px = 100.0 + ((seq % 997) as f64) * 0.5;
                sql.push_str(&format!(
                    "({seq}, '{}', '{sym}', {px}, {})",
                    fmt_ts(base + secs * NS_PER_SEC),
                    (seq % 1000) + 1
                ));
            }
            ok(&engine, &sql);
        }
        let mut sql = String::from("INSERT INTO quotes (ts, sym, px) VALUES ");
        for i in 0..100usize {
            if i > 0 {
                sql.push_str(", ");
            }
            let secs = ((i * 7919 + day * 104_729) % 86_400) as i64;
            sql.push_str(&format!(
                "('{}', '{}', {})",
                fmt_ts(base + secs * NS_PER_SEC),
                SYMS[i % SYMS.len()],
                50.0 + (i as f64)
            ));
        }
        ok(&engine, &sql);
    }
    for day in 0..DAYS {
        let d = fmt_ts(BASE_NS + (day as i64) * 86_400 * NS_PER_SEC);
        let date = &d[..10];
        ok(&engine, &format!("SEAL TABLE trades FOR DATE '{date}'"));
        ok(&engine, &format!("SEAL TABLE quotes FOR DATE '{date}'"));
    }
    (dir, engine)
}

const ASOF_Q: &str = "SELECT t.sym, q.px FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym)";
const SAMPLE_Q: &str = "SELECT ts, sym, AVG(px) FROM trades SAMPLE BY 1d";

fn slice(rows: &[Vec<Value>], start: usize, len: usize) -> Vec<Vec<Value>> {
    rows.iter().skip(start).take(len).cloned().collect()
}

#[test]
fn asof_soak_query_left_scan_bounded_by_limit() {
    let (_dir, engine) = seeded_engine();
    let total = DAYS * PER_DAY;
    let full = rows(&engine, &format!("{ASOF_Q} ORDER BY t.ts, t.sym"));
    assert_eq!(full.len(), total);

    let (got, stats) = rows_with_stats(&engine, &format!("{ASOF_Q} ORDER BY t.ts, t.sym LIMIT 20"));
    assert_eq!(got, slice(&full, 0, 20), "LIMIT 20 must equal full[..20]");
    // Pre-fix the left scan materialised all `total` trades rows
    // (rows_scanned == total + quotes); trimmed to per-slice top-20
    // candidates it must be a small fraction of the table.
    assert!(
        stats.rows_scanned < (total / 4) as u64,
        "ASOF left scan read {} rows of {} despite LIMIT 20",
        stats.rows_scanned,
        total
    );
    assert!(
        stats.asof_right_rows_examined < 2_000,
        "ASOF examined {} right rows for LIMIT 20",
        stats.asof_right_rows_examined
    );
}

#[test]
fn asof_trim_desc_and_offset_match_unlimited() {
    let (_dir, engine) = seeded_engine();
    let (got, stats) = rows_with_stats(
        &engine,
        &format!("{ASOF_Q} ORDER BY t.ts DESC, t.sym DESC LIMIT 20"),
    );
    let full_desc = rows(&engine, &format!("{ASOF_Q} ORDER BY t.ts DESC, t.sym DESC"));
    assert_eq!(got, slice(&full_desc, 0, 20));
    assert!(
        stats.rows_scanned < ((DAYS * PER_DAY) / 4) as u64,
        "DESC ASOF left scan read {} rows despite LIMIT 20",
        stats.rows_scanned
    );

    let got_off = rows(
        &engine,
        &format!("{ASOF_Q} ORDER BY t.ts, t.sym LIMIT 20 OFFSET 5"),
    );
    let full = rows(&engine, &format!("{ASOF_Q} ORDER BY t.ts, t.sym"));
    assert_eq!(got_off, slice(&full, 5, 20));
}

#[test]
fn sampleby_soak_query_stops_after_first_50_groups() {
    let (_dir, engine) = seeded_engine();
    let full = rows(&engine, &format!("{SAMPLE_Q} ORDER BY ts, sym"));
    assert_eq!(full.len(), DAYS * SYMS.len());

    let (got, stats) = rows_with_stats(&engine, &format!("{SAMPLE_Q} ORDER BY ts, sym LIMIT 50"));
    assert_eq!(got, slice(&full, 0, 50), "LIMIT 50 must equal full[..50]");
    // 50 groups = the first 10 days (5 syms/day). Pre-fix every one of
    // the 20 partitions was scanned (rows_scanned == 60000,
    // partitions_scanned == 21). Bounds allow the wave overshoot:
    // partitions run in waves sized to saturate the thread pool
    // (4x threads slice tasks, capped at 64), so the stop can pass
    // the 10th day by less than one wave; `list_dates` also yields
    // empty partitions (epoch) walked at zero rows. The capped
    // first wave is ~13 data days + empties; the bounds below
    // (16 / 48000) still fail the pre-fix full scan (21 / 60000)
    // on both counters.
    assert!(
        stats.partitions_scanned <= 16,
        "SAMPLE BY scanned {} partitions for LIMIT 50 (table has {})",
        stats.partitions_scanned,
        DAYS
    );
    assert!(
        stats.rows_scanned <= (16 * PER_DAY) as u64,
        "SAMPLE BY scanned {} rows for LIMIT 50 (table has {})",
        stats.rows_scanned,
        DAYS * PER_DAY
    );
}

#[test]
fn sampleby_early_stop_with_tail_partitions() {
    let (_dir, engine) = seeded_engine();
    // Tail (unsealed) rows inside a needed partition (day index 2) and
    // inside a partition beyond the answer range (day index 18). The
    // day-2 averages change; the answer must still equal the
    // unlimited oracle, and the day-18 tail must not be needed.
    let day2 = &fmt_ts(BASE_NS + 2 * 86_400 * NS_PER_SEC)[..10];
    let day18 = &fmt_ts(BASE_NS + 18 * 86_400 * NS_PER_SEC)[..10];
    for (date, base_off) in [
        (day2, 2 * 86_400 * NS_PER_SEC),
        (day18, 18 * 86_400 * NS_PER_SEC),
    ] {
        let mut sql = String::from("INSERT INTO trades (id, ts, sym, px, qty) VALUES ");
        for i in 0..500i64 {
            if i > 0 {
                sql.push_str(", ");
            }
            let secs = (i * 53) % 86_400;
            sql.push_str(&format!(
                "({}, '{}', '{}', {}, 3)",
                900_000 + base_off / NS_PER_SEC + i,
                fmt_ts(BASE_NS + base_off + secs * NS_PER_SEC),
                SYMS[(i as usize) % SYMS.len()],
                999.0
            ));
        }
        let _ = date;
        ok(&engine, &sql);
    }

    let full = rows(&engine, &format!("{SAMPLE_Q} ORDER BY ts, sym"));
    let (got, stats) = rows_with_stats(&engine, &format!("{SAMPLE_Q} ORDER BY ts, sym LIMIT 50"));
    assert_eq!(
        got,
        slice(&full, 0, 50),
        "LIMIT 50 with tails must equal full[..50]"
    );
    assert!(
        stats.rows_scanned < (DAYS * PER_DAY) as u64,
        "SAMPLE BY with tails scanned {} rows (>= whole table) for LIMIT 50",
        stats.rows_scanned
    );
}

#[test]
fn asof_unsealed_tail_left_scan_bounded() {
    // Same soak shape but nothing sealed: every partition is an
    // unsorted tail. The scan must still bound the gathered rows by
    // the LIMIT (heap top-k over the ts column only), not read the
    // whole table into the left relation.
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    ok(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    let mut seq: i64 = 0;
    for day in 0..4i64 {
        let base = BASE_NS + day * 86_400 * NS_PER_SEC;
        for chunk in 0..10 {
            let mut sql = String::from("INSERT INTO trades (ts, sym, px) VALUES ");
            for j in 0..500 {
                seq += 1;
                if j > 0 {
                    sql.push_str(", ");
                }
                let secs = (seq * 37) % 86_400;
                sql.push_str(&format!(
                    "('{}', '{}', {})",
                    fmt_ts(base + secs * NS_PER_SEC),
                    SYMS[(seq as usize) % SYMS.len()],
                    100.0 + (seq % 997) as f64
                ));
            }
            let _ = chunk;
            ok(&engine, &sql);
        }
    }
    let mut sql = String::from("INSERT INTO quotes (ts, sym, px) VALUES ");
    for i in 0..2000usize {
        if i > 0 {
            sql.push_str(", ");
        }
        let secs = ((i * 104_729) % 86_400) as i64;
        sql.push_str(&format!(
            "('{}', '{}', {})",
            fmt_ts(BASE_NS + secs * NS_PER_SEC),
            SYMS[i % SYMS.len()],
            50.0 + i as f64
        ));
    }
    ok(&engine, &sql);

    let full = rows(&engine, &format!("{ASOF_Q} ORDER BY t.ts, t.sym"));
    assert_eq!(full.len(), 20_000);
    let (got, stats) = rows_with_stats(&engine, &format!("{ASOF_Q} ORDER BY t.ts, t.sym LIMIT 20"));
    assert_eq!(got, slice(&full, 0, 20));
    // Bound <1000 (not just <5000) also proves the right side took
    // the direct path: materialising the 2000 quotes rows would add
    // them to rows_scanned on top of the trades candidates.
    assert!(
        stats.rows_scanned < 1_000,
        "unsealed ASOF left scan gathered {} rows of 20000 despite LIMIT 20",
        stats.rows_scanned
    );
}

#[test]
fn asof_direct_with_unsealed_tails() {
    // Sealed bodies + unsealed tails on both sides (the soak's steady
    // state between maintenances): the direct ASOF path must search
    // the parted body slices AND scan the tails, merging by
    // (ts, storage position) — not decline to materialising the
    // whole quotes table.
    let (_dir, engine) = seeded_engine();
    let day0 = BASE_NS;
    let mut sql = String::from("INSERT INTO quotes (ts, sym, px) VALUES ");
    for i in 0..5000i64 {
        if i > 0 {
            sql.push_str(", ");
        }
        let secs = (i * 37) % 86_400;
        sql.push_str(&format!(
            "('{}', '{}', {})",
            fmt_ts(day0 + secs * NS_PER_SEC),
            SYMS[(i as usize) % SYMS.len()],
            9000.0 + i as f64
        ));
    }
    ok(&engine, &sql);
    let mut sql = String::from("INSERT INTO trades (id, ts, sym, px, qty) VALUES ");
    for i in 0..300i64 {
        if i > 0 {
            sql.push_str(", ");
        }
        let secs = (i * 91) % 86_400;
        sql.push_str(&format!(
            "({}, '{}', '{}', {}, 1)",
            800_000 + i,
            fmt_ts(day0 + secs * NS_PER_SEC),
            SYMS[(i as usize) % SYMS.len()],
            1.0
        ));
    }
    ok(&engine, &sql);

    let full = rows(&engine, &format!("{ASOF_Q} ORDER BY t.ts, t.sym"));
    let (got, stats) = rows_with_stats(&engine, &format!("{ASOF_Q} ORDER BY t.ts, t.sym LIMIT 20"));
    assert_eq!(
        got,
        slice(&full, 0, 20),
        "tail-merged ASOF must equal unlimited[..20]"
    );
    assert!(
        stats.rows_scanned < 4_000,
        "ASOF with tails scanned {} rows (direct path should bound it near the trades candidates)",
        stats.rows_scanned
    );
}

#[test]
fn asof_scan_trim_declines_with_post_join_predicate() {
    // A predicate on the right side applies after the join, so the
    // left scan must NOT trim to the top-20: the answer rows can
    // come from left rows ranked past 20. (Regression: the scan trim
    // originally applied here and returned only 6 of 20 rows on the
    // in-memory shape.)
    let (_dir, engine) = seeded_engine();
    let full = rows(
        &engine,
        &format!("{ASOF_Q} WHERE q.px > 140.0 ORDER BY t.ts, t.sym"),
    );
    let got = rows(
        &engine,
        &format!("{ASOF_Q} WHERE q.px > 140.0 ORDER BY t.ts, t.sym LIMIT 20"),
    );
    assert_eq!(got, slice(&full, 0, 20));
    assert_eq!(got.len(), 20);
}

#[test]
fn plain_order_ts_sym_limit_scan_bounded() {
    // `ORDER BY ts, sym LIMIT 20` (two keys, first = designated ts):
    // per-partition ts-prefix candidates bound the scan the same way.
    let (_dir, engine) = seeded_engine();
    let full = rows(&engine, "SELECT ts, sym, px FROM trades ORDER BY ts, sym");
    let (got, stats) = rows_with_stats(
        &engine,
        "SELECT ts, sym, px FROM trades ORDER BY ts, sym LIMIT 20",
    );
    assert_eq!(got, slice(&full, 0, 20));
    assert!(
        stats.rows_scanned < ((DAYS * PER_DAY) / 4) as u64,
        "plain ORDER BY ts,sym LIMIT 20 scanned {} rows of {}",
        stats.rows_scanned,
        DAYS * PER_DAY
    );
}

#[test]
fn sampleby_desc_and_having_still_exact() {
    let (_dir, engine) = seeded_engine();
    // DESC cannot early-stop on a prefix (the answer is the LAST
    // groups); it must still be exact against the unlimited oracle.
    let full_desc = rows(&engine, &format!("{SAMPLE_Q} ORDER BY ts DESC, sym DESC"));
    let got_desc = rows(
        &engine,
        &format!("{SAMPLE_Q} ORDER BY ts DESC, sym DESC LIMIT 50"),
    );
    assert_eq!(got_desc, slice(&full_desc, 0, 50));

    // HAVING filters after aggregation: groups failing HAVING cannot
    // be skipped by counting emitted groups. Every (day, sym) group
    // has exactly PER_DAY/5 rows, so COUNT >= 600 keeps all groups.
    let full_h = rows(&engine, &format!("{SAMPLE_Q} ORDER BY ts, sym"));
    let _ = &full_h;
    let got_h = rows(
        &engine,
        &format!("{SAMPLE_Q} HAVING COUNT(*) >= 600 ORDER BY ts, sym LIMIT 50"),
    );
    assert_eq!(got_h, slice(&full_h, 0, 50));
}

#[test]
fn asof_tail_big_postwhere_examined_bounded() {
    // Review NO-GO shape (round 2): sealed bodies PLUS large late
    // tails on the right side, with a post-join predicate. The
    // predicate declines the left top-k trim, so every left row
    // reaches the direct path; previously each left row linearly
    // scanned the whole tail of every visited partition (including
    // partitions newer than the left row, where no tail row can be
    // in bound), giving `asof_right_rows_examined` ~1e8+ here
    // (reviewer measured 1,302,586,510 vs main's 929,990 at
    // 62k left x 2,000 tail rows/day, +392.8% wall time). The tail
    // must be indexed (per-symbol sorted positions) or otherwise
    // bounded so examined work stays near left x partitions x log.
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    ok(
        &engine,
        "CREATE TABLE trades (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    const TDAYS: usize = 10;
    const TPER_DAY: usize = 2000;
    let mut seq: i64 = 0;
    for day in 0..TDAYS {
        let base = BASE_NS + (day as i64) * 86_400 * NS_PER_SEC;
        for _chunk in (0..TPER_DAY).step_by(500) {
            let mut sql = String::from("INSERT INTO trades (id, ts, sym, px, qty) VALUES ");
            for j in 0..500 {
                seq += 1;
                if j > 0 {
                    sql.push_str(", ");
                }
                let secs = (seq * 37) % 86_400;
                sql.push_str(&format!(
                    "({seq}, '{}', '{}', {}, 1)",
                    fmt_ts(base + secs * NS_PER_SEC),
                    SYMS[(seq as usize) % SYMS.len()],
                    100.0 + (seq % 997) as f64
                ));
            }
            ok(&engine, &sql);
        }
        let mut sql = String::from("INSERT INTO quotes (ts, sym, px) VALUES ");
        for i in 0..100usize {
            if i > 0 {
                sql.push_str(", ");
            }
            let secs = ((i * 7919 + day * 104_729) % 86_400) as i64;
            sql.push_str(&format!(
                "('{}', '{}', {})",
                fmt_ts(base + secs * NS_PER_SEC),
                SYMS[i % SYMS.len()],
                50.0 + i as f64
            ));
        }
        ok(&engine, &sql);
        let d = fmt_ts(base);
        let date = &d[..10];
        ok(&engine, &format!("SEAL TABLE trades FOR DATE '{date}'"));
        ok(&engine, &format!("SEAL TABLE quotes FOR DATE '{date}'"));
    }
    // Late tails after sealing: 100 trades/day, 1000 quotes/day.
    for day in 0..TDAYS {
        let base = BASE_NS + (day as i64) * 86_400 * NS_PER_SEC;
        let mut sql = String::from("INSERT INTO trades (id, ts, sym, px, qty) VALUES ");
        for j in 0..100i64 {
            if j > 0 {
                sql.push_str(", ");
            }
            let secs = (j * 104_729 + 12345) % 86_400;
            sql.push_str(&format!(
                "({}, '{}', '{}', 999.0, 1)",
                10_000_000 + (day as i64) * 100_000 + j,
                fmt_ts(base + secs * NS_PER_SEC),
                SYMS[(j as usize) % SYMS.len()]
            ));
        }
        ok(&engine, &sql);
        let mut sql = String::from("INSERT INTO quotes (ts, sym, px) VALUES ");
        for j in 0..1000i64 {
            if j > 0 {
                sql.push_str(", ");
            }
            let secs = (j * 7919 + (day as i64) * 104_729) % 86_400;
            sql.push_str(&format!(
                "('{}', '{}', {})",
                fmt_ts(base + secs * NS_PER_SEC),
                SYMS[(j as usize) % SYMS.len()],
                2000.0 + j as f64
            ));
        }
        ok(&engine, &sql);
    }

    let full = rows(
        &engine,
        &format!("{ASOF_Q} WHERE q.px > 140.0 ORDER BY t.ts, t.sym"),
    );
    // Nearly every left row matches (dense quotes); a few earliest
    // rows have no in-bound quote with px > 140 yet.
    assert!(full.len() > (TDAYS * (TPER_DAY + 100)) - 100);
    let (got, stats) = rows_with_stats(
        &engine,
        &format!("{ASOF_Q} WHERE q.px > 140.0 ORDER BY t.ts, t.sym LIMIT 20"),
    );
    assert_eq!(got, slice(&full, 0, 20), "LIMIT 20 must equal full[..20]");
    assert!(
        stats.asof_right_rows_examined < 5_000_000,
        "ASOF examined {} right rows (linear tail scan per left row; indexed tail should be ~left x partitions x log)",
        stats.asof_right_rows_examined
    );
}

#[test]
fn asof_unsealed_postwhere_late_decline_exact_fallback() {
    // Round 3 (`unsealed_post`, reviewer NO-GO +4.151% on a bench host):
    // NOTHING is sealed, so appends auto-seal the early quotes
    // partitions (parted body + 2000-row tail each) while the final
    // partition stays unsealed and over the direct path's
    // left x rows cap. The direct path therefore declines — but
    // only at that last partition. Pre-fix, the loop paid full
    // per-partition setup (ts/symbol reads, indexed-tail builds)
    // for every earlier partition before declining (~2.2 ms of a
    // 62 ms query at identical work counters). The round-3
    // eligibility pre-pass must decline from metadata alone,
    // before any column reads or tail builds, and the answers
    // must stay exact against the unlimited oracle.
    //
    // Path assertion: the materialised fallback ran over the whole
    // left side (`materialised_join_rows == left rows`); the direct
    // path leaves that counter at zero. (Timing proof is the
    // bench-host ABBA block in the round-3 report; this test pins the
    // exact-answers + fallback-selection contract.)
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    ok(
        &engine,
        "CREATE TABLE trades (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    let mut seq: i64 = 0;
    for day in 0..DAYS {
        let base = BASE_NS + (day as i64) * 86_400 * NS_PER_SEC;
        for _chunk_start in (0..PER_DAY).step_by(500) {
            let mut sql = String::from("INSERT INTO trades (id, ts, sym, px, qty) VALUES ");
            for j in 0..500 {
                seq += 1;
                if j > 0 {
                    sql.push_str(", ");
                }
                let secs = (seq * 37) % 86_400;
                let sym = SYMS[(seq as usize) % SYMS.len()];
                let px = 100.0 + ((seq % 997) as f64) * 0.5;
                sql.push_str(&format!(
                    "({seq}, '{}', '{sym}', {px}, {})",
                    fmt_ts(base + secs * NS_PER_SEC),
                    (seq % 1000) + 1
                ));
            }
            ok(&engine, &sql);
        }
        let mut sql = String::from("INSERT INTO quotes (ts, sym, px) VALUES ");
        for i in 0..100usize {
            if i > 0 {
                sql.push_str(", ");
            }
            let secs = ((i * 7919 + day * 104_729) % 86_400) as i64;
            sql.push_str(&format!(
                "('{}', '{}', {})",
                fmt_ts(base + secs * NS_PER_SEC),
                SYMS[i % SYMS.len()],
                50.0 + i as f64
            ));
        }
        ok(&engine, &sql);
        // No SEAL: appends to later dates auto-seal earlier ones.
    }
    // Late quotes tails on every date (2,000/day, px all pass the
    // post-join predicate below).
    for day in 0..DAYS {
        let base = BASE_NS + (day as i64) * 86_400 * NS_PER_SEC;
        let mut sql = String::from("INSERT INTO quotes (ts, sym, px) VALUES ");
        for j in 0..2000i64 {
            if j > 0 {
                sql.push_str(", ");
            }
            let secs = (j * 7919 + (day as i64) * 104_729) % 86_400;
            sql.push_str(&format!(
                "('{}', '{}', {})",
                fmt_ts(base + secs * NS_PER_SEC),
                SYMS[(j as usize) % SYMS.len()],
                2000.0 + j as f64
            ));
        }
        ok(&engine, &sql);
    }

    let full = rows(
        &engine,
        &format!("{ASOF_Q} WHERE q.px > 140.0 ORDER BY t.ts, t.sym"),
    );
    assert!(full.len() > 40, "oracle too small: {} rows", full.len());
    let (got, stats) = rows_with_stats(
        &engine,
        &format!("{ASOF_Q} WHERE q.px > 140.0 ORDER BY t.ts, t.sym LIMIT 20"),
    );
    assert_eq!(got, slice(&full, 0, 20), "LIMIT 20 must equal full[..20]");
    assert_eq!(
        stats.materialised_join_rows,
        (DAYS * PER_DAY) as u64,
        "unsealed shape must take the materialised fallback (pre-pass decline)"
    );
    let (got_off, stats_off) = rows_with_stats(
        &engine,
        &format!("{ASOF_Q} WHERE q.px > 140.0 ORDER BY t.ts, t.sym LIMIT 20 OFFSET 20"),
    );
    assert_eq!(
        got_off,
        slice(&full, 20, 20),
        "LIMIT 20 OFFSET 20 must equal full[20..40]"
    );
    assert_eq!(
        stats_off.materialised_join_rows,
        stats.materialised_join_rows
    );
}
