//! Differential tests for dictionary-encoded symbol result columns
//! (`ResultColumn::Symbol`): results must render, sort, group, join
//! and union exactly as the previous owned-text representation did,
//! including NULL symbols, sealed/unsealed partitions, symbols
//! interned after a result was produced, and ORDER BY over symbols
//! whose dictionary ids are *not* in lexicographic order.
//!
//! Expectations are written out literally (or brute-forced below)
//! from the inserted rows, never derived from engine output.

use esuyo_tsdb::{Engine, QueryResult, ResultColumn, ResultSet};

fn exec_cmd(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn ok(engine: &Engine, sql: &str) -> ResultSet {
    match engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
    {
        QueryResult::Rows(rs) => rs,
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    ok(engine, sql).to_text_rows()
}

fn rowsym(sym: Option<&str>, rest: &[&str]) -> Vec<Option<String>> {
    let mut v = vec![sym.map(str::to_string)];
    v.extend(rest.iter().map(|s| Some(s.to_string())));
    v
}

fn rowpath_none(rest: &[&str]) -> Vec<Option<String>> {
    let mut v = vec![None];
    v.extend(rest.iter().map(|s| Some(s.to_string())));
    v
}

/// Standard dataset. Dictionary ids are assigned in first-appearance
/// order (ZZZ=0, AAA=1, MMM=2; NULL has no id), i.e. deliberately
/// NOT lexicographic: id order would sort ZZZ before AAA.
fn standard_engine() -> Engine {
    let engine = Engine::in_memory();
    exec_cmd(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    exec_cmd(
        &engine,
        "INSERT INTO trades VALUES \
         ('2026-01-01 00:00:01', 'ZZZ', 10.5, 1), \
         ('2026-01-01 00:00:02', 'AAA', 20.5, 2), \
         ('2026-01-01 00:00:03', NULL, 30.5, 3), \
         ('2026-01-01 00:00:04', 'MMM', 40.5, 4), \
         ('2026-01-01 00:00:05', 'AAA', 50.5, 5), \
         ('2026-01-01 00:00:06', 'ZZZ', 60.5, 6), \
         ('2026-01-01 00:00:07', NULL, 70.5, 7)",
    );
    engine
}

#[test]
fn plain_projection_null_symbols() {
    let engine = standard_engine();
    let rs = ok(&engine, "SELECT sym, qty FROM trades ORDER BY ts");
    // Plain base-table scans carry ids, not owned text.
    assert!(
        matches!(rs.columns[0], ResultColumn::Symbol { .. }),
        "plain sym projection should be a Symbol column, got {:?}",
        rs.columns[0]
    );
    assert_eq!(
        rs.to_text_rows(),
        vec![
            rowsym(Some("ZZZ"), &["1"]),
            rowsym(Some("AAA"), &["2"]),
            rowsym(None, &["3"]),
            rowsym(Some("MMM"), &["4"]),
            rowsym(Some("AAA"), &["5"]),
            rowsym(Some("ZZZ"), &["6"]),
            rowsym(None, &["7"]),
        ]
    );
    assert_eq!(rs.columns[0].text_at(0), Some("ZZZ"));
    assert_eq!(rs.columns[0].text_at(2), None);

    // Empty table: still zero rows, no panic on the empty column.
    let empty = Engine::in_memory();
    exec_cmd(
        &empty,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    let rs = ok(&empty, "SELECT sym FROM trades ORDER BY sym");
    assert_eq!(rs.to_text_rows(), Vec::<Vec<Option<String>>>::new());
}

trait WithSym {
    fn with_sym(self, s: &str) -> Vec<Option<String>>;
}
impl WithSym for Vec<Option<String>> {
    fn with_sym(mut self, s: &str) -> Self {
        self[0] = Some(s.to_string());
        self
    }
}

#[test]
fn order_by_sym_directions_nulls_and_slices() {
    let engine = standard_engine();
    let asc = vec![
        rowpath_none(&["2"]).with_sym("AAA"),
        rowpath_none(&["5"]).with_sym("AAA"),
        rowpath_none(&["4"]).with_sym("MMM"),
        rowpath_none(&["1"]).with_sym("ZZZ"),
        rowpath_none(&["6"]).with_sym("ZZZ"),
        rowpath_none(&["3"]),
        rowpath_none(&["7"]),
    ];
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades ORDER BY sym ASC, qty ASC"
        ),
        asc,
        "ASC default NULLS LAST, lexicographic not id order"
    );
    // DESC defaults to NULLS FIRST in this engine.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades ORDER BY sym DESC, qty ASC"
        ),
        vec![
            rowpath_none(&["3"]),
            rowpath_none(&["7"]),
            rowpath_none(&["1"]).with_sym("ZZZ"),
            rowpath_none(&["6"]).with_sym("ZZZ"),
            rowpath_none(&["4"]).with_sym("MMM"),
            rowpath_none(&["2"]).with_sym("AAA"),
            rowpath_none(&["5"]).with_sym("AAA"),
        ]
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades ORDER BY sym ASC NULLS FIRST, qty ASC"
        ),
        vec![
            rowpath_none(&["3"]),
            rowpath_none(&["7"]),
            rowpath_none(&["2"]).with_sym("AAA"),
            rowpath_none(&["5"]).with_sym("AAA"),
            rowpath_none(&["4"]).with_sym("MMM"),
            rowpath_none(&["1"]).with_sym("ZZZ"),
            rowpath_none(&["6"]).with_sym("ZZZ"),
        ]
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades ORDER BY sym DESC NULLS LAST, qty ASC"
        ),
        vec![
            rowpath_none(&["1"]).with_sym("ZZZ"),
            rowpath_none(&["6"]).with_sym("ZZZ"),
            rowpath_none(&["4"]).with_sym("MMM"),
            rowpath_none(&["2"]).with_sym("AAA"),
            rowpath_none(&["5"]).with_sym("AAA"),
            rowpath_none(&["3"]),
            rowpath_none(&["7"]),
        ]
    );
    // LIMIT/OFFSET slices over the sorted order.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades ORDER BY sym ASC, qty ASC LIMIT 2 OFFSET 1"
        ),
        asc[1..3].to_vec()
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades ORDER BY sym ASC, qty ASC LIMIT 0"
        ),
        Vec::<Vec<Option<String>>>::new()
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades ORDER BY sym DESC, qty ASC LIMIT 3 OFFSET 6"
        ),
        vec![rowsym(Some("AAA"), &["5"])]
    );
}

#[test]
fn where_mask_compaction_keeps_ids_aligned() {
    let engine = standard_engine();
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades WHERE qty >= 4 ORDER BY ts"
        ),
        vec![
            rowsym(Some("MMM"), &["4"]),
            rowsym(Some("AAA"), &["5"]),
            rowsym(Some("ZZZ"), &["6"]),
            rowsym(None, &["7"]),
        ]
    );
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades WHERE sym = 'AAA' ORDER BY ts"
        ),
        vec![rowsym(Some("AAA"), &["2"]), rowsym(Some("AAA"), &["5"])]
    );
    // NULL sym makes `sym <> 'ZZZ'` UNKNOWN, so NULL rows drop out.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades WHERE sym <> 'ZZZ' AND qty >= 3 ORDER BY ts"
        ),
        vec![rowsym(Some("MMM"), &["4"]), rowsym(Some("AAA"), &["5"])]
    );
}

#[test]
fn group_by_sym_including_null_group() {
    let engine = standard_engine();
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym"
        ),
        vec![
            rowsym(Some("AAA"), &["2", "7"]),
            rowsym(Some("MMM"), &["1", "4"]),
            rowsym(Some("ZZZ"), &["2", "7"]),
            rowsym(None, &["2", "10"]),
        ]
    );
}

#[test]
fn join_on_sym_inner_and_left() {
    let engine = standard_engine();
    exec_cmd(
        &engine,
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)",
    );
    exec_cmd(
        &engine,
        "INSERT INTO quotes VALUES \
         ('2026-01-01 00:00:01', 'AAA', 2.5), \
         ('2026-01-01 00:00:02', 'MMM', 4.5), \
         ('2026-01-01 00:00:03', 'ZZZ', 1.5), \
         ('2026-01-01 00:00:04', NULL, 9.5), \
         ('2026-01-01 00:00:05', 'BBB', 5.5)",
    );
    // NULL never matches NULL in a join condition.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT t.sym, t.qty, q.bid FROM trades t JOIN quotes q ON t.sym = q.sym ORDER BY t.sym ASC, t.qty ASC"
        ),
        vec![
            rowsym(Some("AAA"), &["2", "2.5"]),
            rowsym(Some("AAA"), &["5", "2.5"]),
            rowsym(Some("MMM"), &["4", "4.5"]),
            rowsym(Some("ZZZ"), &["1", "1.5"]),
            rowsym(Some("ZZZ"), &["6", "1.5"]),
        ]
    );
    let left = text_rows(
        &engine,
        "SELECT t.sym, t.qty, q.bid FROM trades t LEFT JOIN quotes q ON t.sym = q.sym ORDER BY t.sym ASC, t.qty ASC",
    );
    assert_eq!(
        left,
        vec![
            rowsym(Some("AAA"), &["2", "2.5"]),
            rowsym(Some("AAA"), &["5", "2.5"]),
            rowsym(Some("MMM"), &["4", "4.5"]),
            rowsym(Some("ZZZ"), &["1", "1.5"]),
            rowsym(Some("ZZZ"), &["6", "1.5"]),
            vec![None, Some("3".into()), None],
            vec![None, Some("7".into()), None],
        ]
    );
}

#[test]
fn window_q11_shape() {
    let engine = Engine::in_memory();
    exec_cmd(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    exec_cmd(
        &engine,
        "INSERT INTO trades VALUES \
         ('2026-01-01 00:00:01', 'ZZZ', 10, 1), \
         ('2026-01-01 00:00:02', 'AAA', 100, 2), \
         ('2026-01-01 00:00:03', 'ZZZ', 20, 3), \
         ('2026-01-01 00:00:04', 'AAA', 200, 4), \
         ('2026-01-01 00:00:05', 'ZZZ', 30, 5), \
         ('2026-01-01 00:00:06', NULL, 7, 6)",
    );
    // Single-symbol filter + lag/avg windows (the Q11 shape).
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, px, lag(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lagpx, \
             avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS ma2 \
             FROM trades WHERE sym = 'ZZZ' ORDER BY ts"
        ),
        vec![
            vec![Some("ZZZ".into()), Some("10".into()), None, Some("10".into())],
            vec![
                Some("ZZZ".into()),
                Some("20".into()),
                Some("10".into()),
                Some("15".into())
            ],
            vec![
                Some("ZZZ".into()),
                Some("30".into()),
                Some("20".into()),
                Some("25".into())
            ],
        ]
    );
    // Partitioned over all symbols, outer ORDER BY sym.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS lagpx \
             FROM trades ORDER BY sym ASC, ts ASC"
        ),
        vec![
            vec![Some("AAA".into()), Some("2".into()), None],
            vec![Some("AAA".into()), Some("4".into()), Some("100".into())],
            vec![Some("ZZZ".into()), Some("1".into()), None],
            vec![Some("ZZZ".into()), Some("3".into()), Some("10".into())],
            vec![Some("ZZZ".into()), Some("5".into()), Some("20".into())],
            vec![None, Some("6".into()), None],
        ]
    );
}

#[test]
fn union_all_and_union_distinct_across_tables() {
    let engine = Engine::in_memory();
    exec_cmd(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    exec_cmd(
        &engine,
        "CREATE TABLE other (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    exec_cmd(
        &engine,
        "INSERT INTO trades VALUES \
         ('2026-01-01 00:00:01', 'ZZZ', 1, 1), \
         ('2026-01-01 00:00:02', 'AAA', 1, 2), \
         ('2026-01-01 00:00:03', NULL, 1, 3), \
         ('2026-01-01 00:00:04', 'MMM', 1, 4)",
    );
    exec_cmd(
        &engine,
        "INSERT INTO other VALUES \
         ('2026-01-01 00:00:01', 'AAA', 1, 2), \
         ('2026-01-01 00:00:02', 'BBB', 1, 5), \
         ('2026-01-01 00:00:03', NULL, 1, 3), \
         ('2026-01-01 00:00:04', 'ZZZ', 1, 6)",
    );
    // UNION ALL with LIMIT exercises the column-concat fast path
    // plus slicing (no ORDER BY): left rows first, in scan order.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades UNION ALL SELECT sym, qty FROM other LIMIT 3"
        ),
        vec![
            rowsym(Some("ZZZ"), &["1"]),
            rowsym(Some("AAA"), &["2"]),
            rowsym(None, &["3"]),
        ]
    );
    // Full UNION ALL content (order-unspecified, compare sorted).
    let mut all = text_rows(
        &engine,
        "SELECT sym, qty FROM trades UNION ALL SELECT sym, qty FROM other",
    );
    let mut expected_all = vec![
        rowsym(Some("ZZZ"), &["1"]),
        rowsym(Some("AAA"), &["2"]),
        rowsym(None, &["3"]),
        rowsym(Some("MMM"), &["4"]),
        rowsym(Some("AAA"), &["2"]),
        rowsym(Some("BBB"), &["5"]),
        rowsym(None, &["3"]),
        rowsym(Some("ZZZ"), &["6"]),
    ];
    all.sort();
    expected_all.sort();
    assert_eq!(all, expected_all);

    // UNION (distinct) with whole-result ORDER BY.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades UNION SELECT sym, qty FROM other ORDER BY sym ASC, qty ASC"
        ),
        vec![
            rowsym(Some("AAA"), &["2"]),
            rowsym(Some("BBB"), &["5"]),
            rowsym(Some("MMM"), &["4"]),
            rowsym(Some("ZZZ"), &["1"]),
            rowsym(Some("ZZZ"), &["6"]),
            rowsym(None, &["3"]),
        ]
    );
    // UNION ALL with ORDER BY keeps duplicates, sorted by text.
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades UNION ALL SELECT sym, qty FROM other ORDER BY sym ASC, qty ASC"
        ),
        vec![
            rowsym(Some("AAA"), &["2"]),
            rowsym(Some("AAA"), &["2"]),
            rowsym(Some("BBB"), &["5"]),
            rowsym(Some("MMM"), &["4"]),
            rowsym(Some("ZZZ"), &["1"]),
            rowsym(Some("ZZZ"), &["6"]),
            rowsym(None, &["3"]),
            rowsym(None, &["3"]),
        ]
    );
}

#[test]
fn sealed_and_unsealed_disk_agree() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    exec_cmd(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    exec_cmd(
        &engine,
        "INSERT INTO trades VALUES \
         ('2026-01-01 00:00:01', 'ZZZ', 10.5, 1), \
         ('2026-01-01 00:00:02', 'AAA', 20.5, 2), \
         ('2026-01-01 00:00:03', NULL, 30.5, 3), \
         ('2026-01-01 00:00:04', 'MMM', 40.5, 4), \
         ('2026-01-01 00:00:05', 'AAA', 50.5, 5), \
         ('2026-01-01 00:00:06', 'ZZZ', 60.5, 6), \
         ('2026-01-01 00:00:07', NULL, 70.5, 7)",
    );
    let queries = [
        "SELECT sym, qty FROM trades ORDER BY sym ASC, qty ASC",
        "SELECT sym, qty FROM trades ORDER BY sym DESC, qty ASC",
        "SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym",
        "SELECT sym, qty FROM trades WHERE qty >= 3 ORDER BY ts ASC",
        "SELECT sym, qty FROM trades ORDER BY sym ASC, qty ASC LIMIT 3 OFFSET 2",
    ];
    let before: Vec<_> = queries.iter().map(|q| text_rows(&engine, q)).collect();
    exec_cmd(&engine, "SEAL TABLE trades FOR DATE '2026-01-01'");
    let after: Vec<_> = queries.iter().map(|q| text_rows(&engine, q)).collect();
    assert_eq!(before, after, "sealed (clustered) rows must match unsealed");
}

#[test]
fn held_result_unchanged_after_new_symbol_inserted() {
    let engine = standard_engine();
    let rs = ok(
        &engine,
        "SELECT sym, qty FROM trades ORDER BY sym ASC, qty ASC",
    );
    let before = rs.to_text_rows();
    assert!(matches!(rs.columns[0], ResultColumn::Symbol { .. }));
    // Intern a brand-new symbol (and a row using an existing one)
    // after `rs` was produced: its snapshot watermark must keep the
    // held result byte-identical.
    exec_cmd(
        &engine,
        "INSERT INTO trades VALUES ('2026-01-01 00:00:08', 'QQQ', 80.5, 8)",
    );
    exec_cmd(
        &engine,
        "INSERT INTO trades VALUES ('2026-01-01 00:00:09', 'AAA', 90.5, 9)",
    );
    assert_eq!(rs.to_text_rows(), before);
    assert_eq!(rs.rows().len(), 7);
    // Fresh queries see the new symbol in text order.
    let fresh = text_rows(
        &engine,
        "SELECT sym, qty FROM trades ORDER BY sym ASC, qty ASC",
    );
    assert_eq!(fresh.len(), 9);
    assert_eq!(fresh[4], rowsym(Some("QQQ"), &["8"]));
}

// ---------------------------------------------------------------------
// Large result: exercises the lexicographic-rank sort path
// (>= 4096 keys) as well as WHERE compaction before sorting.
// ---------------------------------------------------------------------

fn fmt_hms(secs: i64) -> String {
    format!(
        "2026-01-01 {:02}:{:02}:{:02}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    )
}

#[test]
fn order_by_sym_large_rank_path() {
    const N: i64 = 6000;
    // Cycle in first-appearance order ZZZ, AAA, NULL, MMM, BBB so
    // ids are deliberately not lexicographic (ZZZ id 0 sorts last).
    let cyc: [Option<&str>; 5] = [Some("ZZZ"), Some("AAA"), None, Some("MMM"), Some("BBB")];
    let rows: Vec<(i64, Option<&str>)> = (0..N).map(|q| (q, cyc[(q % 5) as usize])).collect();

    let engine = Engine::in_memory();
    exec_cmd(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    for batch in rows.chunks(500) {
        let vals: Vec<String> = batch
            .iter()
            .map(|(q, sym)| {
                let s = sym.map_or_else(|| "NULL".to_string(), |s| format!("'{s}'"));
                format!("('{}', {s}, 1.5, {q})", fmt_hms(*q))
            })
            .collect();
        exec_cmd(
            &engine,
            &format!("INSERT INTO trades VALUES {}", vals.join(", ")),
        );
    }

    let expected_order = |desc: bool,
                          nulls_first: Option<bool>,
                          filtered: &[(i64, Option<&str>)]|
     -> Vec<Vec<Option<String>>> {
        let nf = nulls_first.unwrap_or(desc);
        let mut v: Vec<&(i64, Option<&str>)> = filtered.iter().collect();
        v.sort_by(|a, b| {
            use std::cmp::Ordering;
            let ord = match (a.1, b.1) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) => {
                    if nf {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (Some(_), None) => {
                    if nf {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                (Some(x), Some(y)) => {
                    let o = x.cmp(y);
                    if desc {
                        o.reverse()
                    } else {
                        o
                    }
                }
            };
            if ord != Ordering::Equal {
                return ord;
            }
            a.0.cmp(&b.0)
        });
        v.iter()
            .map(|(q, s)| vec![s.map(str::to_string), Some(q.to_string())])
            .collect()
    };

    for (desc, nf, sql_order) in [
        (false, None, "sym ASC, qty ASC"),
        (true, None, "sym DESC, qty ASC"),
        (false, Some(true), "sym ASC NULLS FIRST, qty ASC"),
        (true, Some(false), "sym DESC NULLS LAST, qty ASC"),
    ] {
        let got = text_rows(
            &engine,
            &format!("SELECT sym, qty FROM trades ORDER BY {sql_order}"),
        );
        assert_eq!(got, expected_order(desc, nf, &rows), "order={sql_order}");
    }

    // Slices of the ASC order.
    let asc = expected_order(false, None, &rows);
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades ORDER BY sym ASC, qty ASC LIMIT 25 OFFSET 5990"
        ),
        asc[5990..6000].to_vec()
    );

    // WHERE mask then sort by sym (compaction + rank combined).
    let filtered: Vec<(i64, Option<&str>)> =
        rows.iter().copied().filter(|(q, _)| *q >= 3000).collect();
    assert_eq!(
        text_rows(
            &engine,
            "SELECT sym, qty FROM trades WHERE qty >= 3000 ORDER BY sym ASC, qty ASC"
        ),
        expected_order(false, None, &filtered)
    );
}
