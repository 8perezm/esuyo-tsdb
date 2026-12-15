//! Differential tests for the bounded top-N partial-selection path and
//! the sorted-key GROUP BY ... ORDER BY ... LIMIT trim.
//!
//! The new path must be bit-for-bit identical to the pre-existing generic
//! full-sort path, including tie order (stable by physical row order),
//! NULL placement, OFFSET, multi-key ORDER BY, WHERE, DISTINCT, both
//! in-memory and sealed on-disk layouts and multiple day partitions.
//!
//! Every expectation comes from running the *same* SQL without LIMIT and
//! truncating in the test — i.e. it is compared directly against the
//! generic path in this build, not against a hand-written oracle.

use esuyo_tsdb::{Engine, QueryResult, ResultSet, Value};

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

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    ok(engine, sql).rows()
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Layout {
    Mem,
    Disk,
}

struct TestEngine {
    engine: Engine,
    _dir: Option<tempfile::TempDir>,
}

fn setup(layout: Layout, data: &[Row]) -> TestEngine {
    let (engine, dir) = match layout {
        Layout::Mem => (Engine::in_memory(), None),
        Layout::Disk => {
            let dir = tempfile::tempdir().expect("tempdir");
            (Engine::open(dir.path()).expect("open"), Some(dir))
        }
    };
    // Standalone SEAL requires CLUSTER BY on a SYMBOL column. The
    // dataset assigns symbols in monotonic time order, so clustering by
    // sym keeps the ts column globally ascending on disk too.
    let clustered = if layout == Layout::Disk {
        " CLUSTER BY (sym)"
    } else {
        ""
    };
    ok(
        &engine,
        &format!("CREATE TABLE w (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG){clustered}"),
    );
    for chunk in data.chunks(256) {
        let vals = chunk.iter().map(|r| r.sql()).collect::<Vec<_>>().join(", ");
        ok(&engine, &format!("INSERT INTO w VALUES {vals}"));
    }
    if layout == Layout::Disk {
        ok(&engine, "SEAL TABLE w");
    }
    TestEngine { engine, _dir: dir }
}

#[derive(Clone, Copy, Debug)]
struct Row {
    day: u32,
    ts_sec: i64,
    sym: usize,
    px_half: Option<i64>,
    qty: Option<i64>,
}

impl Row {
    fn sql(&self) -> String {
        let sym = format!("S{}", self.sym);
        let px = self
            .px_half
            .map(|h| format!("{:.1}", h as f64 / 2.0))
            .unwrap_or_else(|| "NULL".to_string());
        let qty = self
            .qty
            .map(|q| q.to_string())
            .unwrap_or_else(|| "NULL".to_string());
        let tod = 9 * 3600 + self.ts_sec;
        format!(
            "('2026-01-{:02} {:02}:{:02}:{:02}', '{sym}', {px}, {qty})",
            self.day,
            tod / 3600,
            (tod % 3600) / 60,
            tod % 60
        )
    }
}

/// Deterministic LCG dataset with only a handful of distinct px/qty/sym
/// values (so every ORDER BY has many ties) and two day partitions.
/// `sorted_ts` controls whether the designated ts column is ascending
/// (exercises the sorted-storage GROUP BY trim) or shuffled (falls
/// back to the full hash-aggregate path).
fn dataset(sorted_ts: bool) -> Vec<Row> {
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) as usize
    };
    let n = 420usize;
    let mut out = Vec::with_capacity(n * 2);
    for day in [5u32, 6] {
        for i in 0..n {
            let r1 = next();
            let r2 = next();
            let r3 = next();
            // Monotonic in time when sorted_ts: CLUSTER BY (sym) then
            // preserves the ascending ts order on disk.
            let sym = if sorted_ts { (i * 4) / n } else { r1 % 4 };
            // exact .0/.5 values -> stable float comparison
            let px_half = if r2 % 11 == 0 {
                None
            } else {
                Some((r2 % 7) as i64)
            };
            let qty = if r3 % 13 == 0 {
                None
            } else {
                Some(((r3 % 5) as i64) - 2)
            };
            // Pairs of rows share a ts -> GROUP BY has boundary ties.
            let ts_sec = if sorted_ts {
                (i / 2) as i64
            } else {
                (next() % 180) as i64
            };
            out.push(Row {
                day,
                ts_sec,
                sym,
                px_half,
                qty,
            });
        }
    }
    out
}

fn check_limited(
    engine: &Engine,
    full: &str,
    limited: &str,
    offset: usize,
    limit: usize,
    ctx: &str,
) {
    let expected: Vec<Vec<Value>> = rows(engine, full)
        .into_iter()
        .skip(offset)
        .take(limit)
        .collect();
    let got = rows(engine, limited);
    assert_eq!(got, expected, "{ctx}: full={full} limited={limited}");
}

fn check_row_cases(layout: Layout) {
    let te = setup(layout, &dataset(true));
    let e = &te.engine;
    let cols = "ts, sym, px, qty";
    let cases: &[(&str, usize, usize)] = &[
        ("px DESC", 0, 7),
        ("px ASC", 3, 5),
        ("px DESC NULLS FIRST", 1, 9),
        ("px ASC NULLS LAST", 2, 6),
        ("qty ASC NULLS FIRST", 0, 11),
        ("qty DESC NULLS LAST", 4, 4),
        ("px DESC, sym ASC, qty DESC", 1, 8),
        ("px ASC NULLS FIRST, qty DESC NULLS LAST, sym ASC", 0, 13),
        ("ts DESC", 2, 5),
        ("ts ASC", 0, 9),
    ];
    for (order, offset, limit) in cases {
        check_limited(
            e,
            &format!("SELECT {cols} FROM w ORDER BY {order}"),
            &format!("SELECT {cols} FROM w ORDER BY {order} LIMIT {limit} OFFSET {offset}"),
            *offset,
            *limit,
            &format!("{layout:?} {order}"),
        );
    }
    // WHERE + multiple partitions.
    check_limited(
        e,
        "SELECT ts, sym, px FROM w WHERE sym = 'S1' ORDER BY px DESC",
        "SELECT ts, sym, px FROM w WHERE sym = 'S1' ORDER BY px DESC LIMIT 6 OFFSET 2",
        2,
        6,
        &format!("{layout:?} where"),
    );
    // DISTINCT stays on the generic path and must be unchanged.
    check_limited(
        e,
        "SELECT DISTINCT sym, px FROM w ORDER BY px DESC, sym ASC",
        "SELECT DISTINCT sym, px FROM w ORDER BY px DESC, sym ASC LIMIT 5 OFFSET 1",
        1,
        5,
        &format!("{layout:?} distinct"),
    );
    // A large OFFSET + LIMIT stays bounded (still below the cap).
    check_limited(
        e,
        "SELECT ts, px FROM w ORDER BY px ASC, ts DESC",
        "SELECT ts, px FROM w ORDER BY px ASC, ts DESC LIMIT 20 OFFSET 40",
        40,
        20,
        &format!("{layout:?} offset40"),
    );
}

fn check_group_cases(layout: Layout, sorted_ts: bool) {
    let te = setup(layout, &dataset(sorted_ts));
    let e = &te.engine;
    let ctx = format!("{layout:?} sorted_ts={sorted_ts}");
    check_limited(
        e,
        "SELECT ts, count(*) FROM w GROUP BY ts ORDER BY ts ASC",
        "SELECT ts, count(*) FROM w GROUP BY ts ORDER BY ts ASC LIMIT 3 OFFSET 1",
        1,
        3,
        &format!("{ctx} asc"),
    );
    check_limited(
        e,
        "SELECT ts, count(*) FROM w GROUP BY ts ORDER BY ts DESC",
        "SELECT ts, count(*) FROM w GROUP BY ts ORDER BY ts DESC LIMIT 4",
        0,
        4,
        &format!("{ctx} desc"),
    );
    check_limited(
        e,
        "SELECT ts, count(*), sum(qty) FROM w GROUP BY ts ORDER BY ts ASC NULLS LAST",
        "SELECT ts, count(*), sum(qty) FROM w GROUP BY ts ORDER BY ts ASC NULLS LAST LIMIT 5 OFFSET 2",
        2,
        5,
        &format!("{ctx} agg-cols"),
    );
    // A single key value repeated across the whole first partition:
    // the trim must extend over the boundary key's full run.
    let te2 = setup(
        layout,
        &[
            Row {
                day: 5,
                ts_sec: 0,
                sym: 0,
                px_half: Some(2),
                qty: Some(1),
            },
            Row {
                day: 5,
                ts_sec: 0,
                sym: 1,
                px_half: Some(4),
                qty: Some(2),
            },
            Row {
                day: 5,
                ts_sec: 0,
                sym: 2,
                px_half: Some(6),
                qty: Some(3),
            },
            Row {
                day: 5,
                ts_sec: 1,
                sym: 3,
                px_half: Some(8),
                qty: Some(4),
            },
            Row {
                day: 6,
                ts_sec: 0,
                sym: 0,
                px_half: Some(2),
                qty: Some(5),
            },
            Row {
                day: 6,
                ts_sec: 0,
                sym: 1,
                px_half: Some(4),
                qty: Some(6),
            },
            Row {
                day: 6,
                ts_sec: 2,
                sym: 2,
                px_half: Some(6),
                qty: Some(7),
            },
        ],
    );
    check_limited(
        te2.engine_ref(),
        "SELECT ts, count(*) FROM w GROUP BY ts ORDER BY ts ASC",
        "SELECT ts, count(*) FROM w GROUP BY ts ORDER BY ts ASC LIMIT 3",
        0,
        3,
        &format!("{ctx} duplicate-boundary"),
    );
}

impl TestEngine {
    fn engine_ref(&self) -> &Engine {
        &self.engine
    }
}

#[test]
fn topn_mem_matches_generic_full_sort() {
    check_row_cases(Layout::Mem);
}

#[test]
fn topn_disk_matches_generic_full_sort() {
    check_row_cases(Layout::Disk);
}

#[test]
fn group_topk_sorted_mem_matches_generic() {
    check_group_cases(Layout::Mem, true);
}

#[test]
fn group_topk_sorted_disk_matches_generic() {
    check_group_cases(Layout::Disk, true);
}

#[test]
fn group_topk_unsorted_falls_back_matches_generic() {
    check_group_cases(Layout::Mem, false);
}

#[test]
fn group_topk_trims_scan_rows() {
    let te = setup(Layout::Mem, &dataset(true));
    let (_, stats) = te
        .engine
        .execute_with_stats("SELECT ts, count(*) FROM w GROUP BY ts ORDER BY ts LIMIT 3")
        .expect("group top-k query");
    // The sorted-storage trim must reduce the scan to a handful of rows
    // (first 3 distinct timestamps with their boundary runs), not all
    // 840 rows of the two partitions.
    assert!(
        stats.rows_scanned <= 40,
        "GROUP BY trim did not fire: rows_scanned={}",
        stats.rows_scanned
    );
}

#[test]
fn topn_unsorted_mem_matches_generic_full_sort() {
    let te = setup(Layout::Mem, &dataset(false));
    let e = &te.engine;
    check_limited(
        e,
        "SELECT ts, sym, px, qty FROM w ORDER BY px DESC, sym ASC",
        "SELECT ts, sym, px, qty FROM w ORDER BY px DESC, sym ASC LIMIT 9 OFFSET 3",
        3,
        9,
        "unsorted mem",
    );
}
