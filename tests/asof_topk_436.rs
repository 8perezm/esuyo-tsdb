#![allow(dead_code)]

//! #436: `ASOF JOIN ... ORDER BY <left keys> LIMIT k` must not do
//! ASOF-matching (or entry materialisation + sort) work for every
//! left row. The executor trims the left side to the top-k rows by
//! the ORDER BY keys before matching; rows are 1:1 with the left
//! side, so the trimmed result is identical to the full join
//! sorted and sliced.
//!
//! The work assertion uses `ExecStats::asof_right_rows_examined`,
//! which grows with the number of left rows matched (about
//! log2(right-group) per left row) on both the direct and the
//! materialised ASOF paths: with 20k left rows and LIMIT 20 the
//! pre-fix executor examines ~1e5 right rows; the trimmed executor
//! examines a few hundred. Correctness cases compare against the
//! same query without LIMIT (which never trims) sliced in the test.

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

/// Deterministic tick row (ts as text, sym, px).
struct Row {
    ts: String,
    sym: &'static str,
    px: Option<f64>,
}

fn load(engine: &Engine, table: &str, data: &[Row]) {
    const BATCH: usize = 500;
    for chunk in data.chunks(BATCH) {
        let mut sql = format!("INSERT INTO {table} (ts, sym, px) VALUES ");
        for (i, r) in chunk.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            let px = match r.px {
                Some(v) => v.to_string(),
                None => "NULL".to_string(),
            };
            sql.push_str(&format!("('{}', '{}', {px})", r.ts, r.sym));
        }
        ok(engine, &sql);
    }
}

fn seeded_engine() -> Engine {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
    );
    // (quotes has 3 cols like the soak; trades keeps a qty column
    // the queries do not use, inserted via an explicit column list.)
    const SYMS: [&str; 5] = ["AAA", "BBB", "CCC", "DDD", "EEE"];
    // Quotes: 2000 rows over one day, deliberately NOT ts-sorted in
    // storage order, so the materialised ASOF path runs (its
    // examined-counter scales with matched left rows).
    let mut quotes = Vec::with_capacity(2000);
    for i in 0..2000usize {
        let secs = ((i * 104_729) % 86_400) as i64;
        quotes.push(Row {
            ts: fmt_ts(BASE_NS + secs * NS_PER_SEC),
            sym: SYMS[i % SYMS.len()],
            px: Some(100.0 + i as f64 * 0.01),
        });
    }
    load(&engine, "quotes", &quotes);
    // Trades: 20000 rows, ts shuffled within the day, with exact
    // (ts, sym) duplicates (physical-order tie-break) and a few
    // NULL prices (ORDER BY null placement; the designated ts
    // column itself rejects NULLs at insert).
    let mut trades = Vec::with_capacity(20_005);
    for i in 0..20_000usize {
        let secs = ((i * 37) % 86_400) as i64;
        trades.push(Row {
            ts: fmt_ts(BASE_NS + secs * NS_PER_SEC),
            sym: SYMS[i % SYMS.len()],
            px: Some(500.0 + (i % 997) as f64),
        });
    }
    for _ in 0..3 {
        trades.push(Row {
            ts: fmt_ts(BASE_NS),
            sym: "AAA",
            px: None,
        });
    }
    // Exact duplicate keys of trades[0] and trades[1] (different px
    // marks the physical-order tie-break).
    let dup0 = Row {
        ts: trades[0].ts.clone(),
        sym: trades[0].sym,
        px: Some(777.0),
    };
    let dup1 = Row {
        ts: trades[1].ts.clone(),
        sym: trades[1].sym,
        px: Some(778.0),
    };
    trades.push(dup0);
    trades.push(dup1);
    load(&engine, "trades", &trades);
    engine
}

const BASE_Q: &str =
    "SELECT t.sym, t.ts, t.px, q.px FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym)";

fn slice(rows: &[Vec<Value>], start: usize, len: usize) -> Vec<Vec<Value>> {
    rows.iter().skip(start).take(len).cloned().collect()
}

#[test]
fn asof_order_limit_trims_left_work() {
    let engine = seeded_engine();
    let full = rows(&engine, &format!("{BASE_Q} ORDER BY t.ts, t.sym"));
    assert_eq!(full.len(), 20_005);

    let (result, stats) = engine
        .execute_with_stats(&format!("{BASE_Q} ORDER BY t.ts, t.sym LIMIT 20"))
        .expect("limited asof query");
    let got = match result {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(got, slice(&full, 0, 20), "LIMIT 20 must equal full[..20]");
    // Pre-fix the executor matched all 20k left rows (~1e5 right
    // rows examined); trimmed it matches 20.
    assert!(
        stats.asof_right_rows_examined < 2_000,
        "ASOF examined right rows for {} left rows despite LIMIT 20: {}",
        full.len(),
        stats.asof_right_rows_examined
    );
    assert!(
        stats.materialised_join_rows < 2_000,
        "materialised join rows {} despite LIMIT 20 (full left = {})",
        stats.materialised_join_rows,
        full.len()
    );
}

#[test]
fn asof_order_limit_offset_and_desc_match_full() {
    let engine = seeded_engine();

    let full = rows(&engine, &format!("{BASE_Q} ORDER BY t.ts, t.sym"));
    let got = rows(
        &engine,
        &format!("{BASE_Q} ORDER BY t.ts, t.sym LIMIT 20 OFFSET 5"),
    );
    assert_eq!(
        got,
        slice(&full, 5, 20),
        "LIMIT..OFFSET must equal full[5..25]"
    );

    // DESC puts NULL keys first by default (the NULL-price trades).
    let full_desc = rows(&engine, &format!("{BASE_Q} ORDER BY t.px DESC, t.ts DESC"));
    let (result, stats) = engine
        .execute_with_stats(&format!("{BASE_Q} ORDER BY t.px DESC, t.ts DESC LIMIT 20"))
        .expect("desc limited query");
    let got_desc = match result {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(
        got_desc,
        slice(&full_desc, 0, 20),
        "DESC LIMIT must equal full[..20]"
    );
    assert!(
        stats.asof_right_rows_examined < 2_000,
        "DESC ASOF examined {} right rows despite LIMIT 20",
        stats.asof_right_rows_examined
    );

    // No ORDER BY: LIMIT keeps the first left rows in scan order.
    let full_scan = rows(&engine, BASE_Q);
    let got_scan = rows(&engine, &format!("{BASE_Q} LIMIT 20"));
    assert_eq!(got_scan, slice(&full_scan, 0, 20));
}

#[test]
fn asof_limit_declines_when_filter_needs_right_side() {
    let engine = seeded_engine();

    // Right-side predicate: filtering happens after the join, so
    // trimming to 20 left rows first would be wrong. The result
    // must still equal the full filtered query sliced.
    let full = rows(
        &engine,
        &format!("{BASE_Q} WHERE q.px > 115.0 ORDER BY t.ts, t.sym"),
    );
    let got = rows(
        &engine,
        &format!("{BASE_Q} WHERE q.px > 115.0 ORDER BY t.ts, t.sym LIMIT 20"),
    );
    assert_eq!(got, slice(&full, 0, 20));

    // ORDER BY a right-side column: never trim by it.
    let full_r = rows(&engine, &format!("{BASE_Q} ORDER BY q.px, t.ts"));
    let got_r = rows(&engine, &format!("{BASE_Q} ORDER BY q.px, t.ts LIMIT 20"));
    assert_eq!(got_r, slice(&full_r, 0, 20));

    // Left-side predicate: applied in the left scan, then trim.
    let full_l = rows(
        &engine,
        &format!("{BASE_Q} WHERE t.sym = 'CCC' ORDER BY t.ts"),
    );
    let (result, stats) = engine
        .execute_with_stats(&format!(
            "{BASE_Q} WHERE t.sym = 'CCC' ORDER BY t.ts LIMIT 20"
        ))
        .expect("left-filtered query");
    let got_l = match result {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(got_l, slice(&full_l, 0, 20));
    assert!(
        stats.asof_right_rows_examined < 2_000,
        "left-filtered ASOF examined {} right rows despite LIMIT 20",
        stats.asof_right_rows_examined
    );
}
