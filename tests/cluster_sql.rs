//! Phase 7a SQL surface: `CREATE TABLE … CLUSTER BY (sym)`,
//! `SEAL TABLE`, clustered reads on both backends, determinism.
use esuyo_tsdb::{Engine, QueryResult, Value};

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

fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    f(&engine);
}

const CREATE_CLUSTERED: &str =
    "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)";

#[test]
fn create_cluster_by_validation() {
    let engine = Engine::in_memory();
    // Non-symbol cluster column.
    assert!(engine
        .execute("CREATE TABLE t1 (ts TIMESTAMP, px DOUBLE) CLUSTER BY (px)")
        .is_err());
    // Missing cluster column.
    assert!(engine
        .execute("CREATE TABLE t2 (ts TIMESTAMP, sym SYMBOL) CLUSTER BY (nope)")
        .is_err());
    // Multiple cluster columns unsupported.
    assert!(engine
        .execute("CREATE TABLE t3 (ts TIMESTAMP, sym SYMBOL, sym2 SYMBOL) CLUSTER BY (sym, sym2)")
        .is_err());
    // Misplaced CLUSTER BY outside CREATE.
    assert!(engine.execute("SELECT 1 CLUSTER BY (sym)").is_err());
    ok(&engine, CREATE_CLUSTERED);
}

#[test]
fn clustered_create_insert_seal_query_both_backends() {
    both_backends(|engine| {
        ok(engine, CREATE_CLUSTERED);
        ok(
            engine,
            "INSERT INTO trades VALUES \
             ('2026-01-01 00:00:03', 'BBB', 30.0, 3), \
             ('2026-01-01 00:00:01', 'AAA', 10.0, 1), \
             ('2026-01-01 00:00:02', 'AAA', 20.0, 2), \
             ('2026-01-01 00:00:04', 'BBB', 40.0, 4)",
        );
        // Seal the one partition.
        match ok(engine, "SEAL TABLE trades FOR DATE '2026-01-01'") {
            QueryResult::Command { tag, .. } => assert_eq!(tag, "SEAL TABLE"),
            other => panic!("unexpected SEAL result: {other:?}"),
        }
        // Per-symbol probe.
        let rows = text_rows(
            engine,
            "SELECT ts, px, qty FROM trades WHERE sym = 'AAA' ORDER BY ts",
        );
        assert_eq!(rows.len(), 2);
        // Group-by over all symbols.
        let counts = text_rows(
            engine,
            "SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym",
        );
        assert_eq!(
            counts,
            vec![
                vec![Some("AAA".into()), Some("2".into()), Some("3".into())],
                vec![Some("BBB".into()), Some("2".into()), Some("7".into())],
            ]
        );
        // Late data after sealing lands in the tail: still correct.
        ok(
            engine,
            "INSERT INTO trades VALUES ('2026-01-01 00:00:00', 'AAA', 5.0, 5)",
        );
        let rows = text_rows(engine, "SELECT count(*) FROM trades WHERE sym = 'AAA'");
        assert_eq!(rows, vec![vec![Some("3".into())]]);
        // Seal everything (merges tail) and re-check.
        ok(engine, "SEAL TABLE trades");
        let rows = text_rows(
            engine,
            "SELECT qty FROM trades WHERE sym = 'AAA' ORDER BY ts",
        );
        assert_eq!(
            rows,
            vec![
                vec![Some("5".into())],
                vec![Some("1".into())],
                vec![Some("2".into())]
            ]
        );
        let _ = Value::Null; // keep Value import meaningful across cfgs
    });
}

#[test]
fn disk_cluster_config_survives_reopen_and_files_are_deterministic() {
    let mut digests = Vec::new();
    for _ in 0..2 {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let engine = Engine::open(dir.path()).expect("open");
            ok(&engine, CREATE_CLUSTERED);
            ok(
                &engine,
                "INSERT INTO trades VALUES \
                 ('2026-01-01 00:00:02', 'BBB', 20.0, 2), \
                 ('2026-01-01 00:00:01', 'AAA', 10.0, 1), \
                 ('2026-01-02 00:00:01', 'AAA', 11.0, 3)",
            );
            ok(&engine, "SEAL TABLE trades");
        }
        // Reopen: CLUSTER BY restored from <root>/trades.cluster.
        let engine = Engine::open(dir.path()).expect("reopen");
        let rows = text_rows(&engine, "SELECT count(*) FROM trades WHERE sym = 'AAA'");
        assert_eq!(rows, vec![vec![Some("2".into())]]);
        // Sealing again after reopen works (config restored) and is
        // an idempotent no-op at the file level.
        ok(&engine, "SEAL TABLE trades FOR DATE '2026-01-01'");
        drop(engine);
        let part_root = dir.path().join("2026.01.01").join("trades");
        let current = std::fs::read_to_string(part_root.join("CURRENT")).expect("CURRENT");
        let gen = current.trim();
        let mut bytes = Vec::new();
        for f in ["ts", "sym", "px", "qty", "sym.parted"] {
            let mut data = std::fs::read(part_root.join(gen).join(f)).expect("read");
            if f == "sym.parted" {
                // Why (expectation changed, issue #560 round 3):
                // the .parted header stamp (bytes 32..48) binds the
                // random per-database identity and differs across
                // roots BY DESIGN (review NO-GO). Mask it; all other
                // file bytes must still be deterministic.
                for b in &mut data[32..48] {
                    *b = 0;
                }
            }
            bytes.extend_from_slice(&data);
        }
        digests.push(bytes);
    }
    assert_eq!(digests[0], digests[1]);
}

#[test]
fn clustered_sample_by_both_backends() {
    both_backends(|engine| {
        ok(engine, CREATE_CLUSTERED);
        // Interleaved, unsorted inserts across two hourly buckets.
        ok(
            engine,
            "INSERT INTO trades VALUES \
             ('2026-01-01 01:00:10', 'AAA', 110.0, 10), \
             ('2026-01-01 00:00:20', 'BBB', 22.0, 2), \
             ('2026-01-01 00:00:10', 'AAA', 10.0, 1), \
             ('2026-01-01 01:00:20', 'BBB', 210.0, 20), \
             ('2026-01-01 00:30:00', 'AAA', 30.0, 3), \
             ('2026-01-01 01:00:05', 'AAA', 100.0, 9)",
        );
        ok(engine, "SEAL TABLE trades");
        // Parted SAMPLE BY (empty tail): per-slice bucketing must
        // match the ts-ordered result exactly.
        let rows = text_rows(
            engine,
            "SELECT ts, sym, AVG(px), COUNT(*), SUM(qty), MIN(px), MAX(px) \
             FROM trades SAMPLE BY 1h ORDER BY ts, sym",
        );
        assert_eq!(
            rows,
            vec![
                vec![
                    Some("2026-01-01 00:00:00".into()),
                    Some("AAA".into()),
                    Some("20".into()),
                    Some("2".into()),
                    Some("4".into()),
                    Some("10".into()),
                    Some("30".into()),
                ],
                vec![
                    Some("2026-01-01 00:00:00".into()),
                    Some("BBB".into()),
                    Some("22".into()),
                    Some("1".into()),
                    Some("2".into()),
                    Some("22".into()),
                    Some("22".into()),
                ],
                vec![
                    Some("2026-01-01 01:00:00".into()),
                    Some("AAA".into()),
                    Some("105".into()),
                    Some("2".into()),
                    Some("19".into()),
                    Some("100".into()),
                    Some("110".into()),
                ],
                vec![
                    Some("2026-01-01 01:00:00".into()),
                    Some("BBB".into()),
                    Some("210".into()),
                    Some("1".into()),
                    Some("20".into()),
                    Some("210".into()),
                    Some("210".into()),
                ],
            ]
        );
        // WHERE filter passes through the parted path mask.
        let rows = text_rows(
            engine,
            "SELECT ts, sym, SUM(qty) FROM trades WHERE qty > 5 SAMPLE BY 1h ORDER BY ts, sym",
        );
        assert_eq!(rows.len(), 2, "rows: {rows:?}");
        // FILL fallback (parted path declines): still correct.
        let rows = text_rows(
            engine,
            "SELECT ts, sym, COUNT(*) FROM trades SAMPLE BY 1h FILL(NULL) ORDER BY ts, sym",
        );
        assert_eq!(rows.len(), 4, "fill rows: {rows:?}");
        // Late tail insert: parted path declines (non-empty tail),
        // generic/streaming fallback must stay correct.
        ok(
            engine,
            "INSERT INTO trades VALUES ('2026-01-01 00:00:15', 'AAA', 15.0, 100)",
        );
        let rows = text_rows(
            engine,
            "SELECT ts, sym, COUNT(*), SUM(qty) FROM trades SAMPLE BY 1h ORDER BY ts, sym",
        );
        assert_eq!(
            rows[0],
            vec![
                Some("2026-01-01 00:00:00".into()),
                Some("AAA".into()),
                Some("3".into()),
                Some("104".into()),
            ]
        );
        assert_eq!(rows.len(), 4);
    });
}

#[test]
fn clustered_latest_on_and_topk_both_backends() {
    both_backends(|engine| {
        ok(engine, CREATE_CLUSTERED);
        ok(
            engine,
            "INSERT INTO trades VALUES \
             ('2026-01-01 00:00:01', 'AAA', 10.0, 1), \
             ('2026-01-01 00:00:03', 'BBB', 30.0, 3), \
             ('2026-01-01 00:00:02', 'AAA', 20.0, 2), \
             ('2026-01-01 00:00:04', 'BBB', 40.0, 4), \
             ('2026-01-02 00:00:01', 'AAA', 99.0, 9)",
        );
        ok(engine, "SEAL TABLE trades");
        // LATEST ON via per-symbol slice-tail candidates.
        let rows = text_rows(
            engine,
            "SELECT sym, ts, px FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym",
        );
        assert_eq!(
            rows,
            vec![
                vec![
                    Some("AAA".into()),
                    Some("2026-01-02 00:00:01".into()),
                    Some("99".into()),
                ],
                vec![
                    Some("BBB".into()),
                    Some("2026-01-01 00:00:04".into()),
                    Some("40".into()),
                ],
            ]
        );
        // WHERE rejects slice tails: walk back within each slice.
        let rows = text_rows(
            engine,
            "SELECT sym, px FROM trades LATEST ON ts PARTITION BY sym \
             WHERE px < 35 ORDER BY sym",
        );
        assert_eq!(
            rows,
            vec![
                vec![Some("AAA".into()), Some("20".into())],
                vec![Some("BBB".into()), Some("30".into())],
            ]
        );
        // Symbol-restricted LATEST ON.
        let rows = text_rows(
            engine,
            "SELECT sym, px FROM trades LATEST ON ts PARTITION BY sym \
             WHERE sym = 'BBB' ORDER BY sym",
        );
        assert_eq!(rows, vec![vec![Some("BBB".into()), Some("40".into())]]);
        // ORDER BY ts DESC/ASC LIMIT (Top-K trim over slices).
        let rows = text_rows(
            engine,
            "SELECT sym, px FROM trades ORDER BY ts DESC LIMIT 2",
        );
        assert_eq!(
            rows,
            vec![
                vec![Some("AAA".into()), Some("99".into())],
                vec![Some("BBB".into()), Some("40".into())],
            ]
        );
        let rows = text_rows(engine, "SELECT sym, px FROM trades ORDER BY ts ASC LIMIT 1");
        assert_eq!(rows, vec![vec![Some("AAA".into()), Some("10".into())]]);
        // Late tail row wins LATEST ON (candidate path declines on
        // the tailed partition; generic fallback stays correct).
        ok(
            engine,
            "INSERT INTO trades VALUES ('2026-01-02 00:00:02', 'BBB', 55.0, 5)",
        );
        let rows = text_rows(
            engine,
            "SELECT sym, px FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym",
        );
        assert_eq!(
            rows,
            vec![
                vec![Some("AAA".into()), Some("99".into())],
                vec![Some("BBB".into()), Some("55".into())],
            ]
        );
    });
}

#[test]
fn unclustered_latest_on_gidx_seek_both_backends() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE plain (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        );
        // Ts-ascending inserts per partition (sorted storage).
        ok(
            engine,
            "INSERT INTO plain VALUES \
             ('2026-01-01 00:00:01', 'AAA', 10.0, 1), \
             ('2026-01-01 00:00:02', 'BBB', 20.0, 2), \
             ('2026-01-01 00:00:03', 'AAA', 30.0, 3), \
             ('2026-01-02 00:00:01', 'BBB', 44.0, 4)",
        );
        let rows = text_rows(
            engine,
            "SELECT sym, px FROM plain LATEST ON ts PARTITION BY sym ORDER BY sym",
        );
        assert_eq!(
            rows,
            vec![
                vec![Some("AAA".into()), Some("30".into())],
                vec![Some("BBB".into()), Some("44".into())],
            ]
        );
        // WHERE walk-back through grouped positions.
        let rows = text_rows(
            engine,
            "SELECT sym, px FROM plain LATEST ON ts PARTITION BY sym \
             WHERE px < 40 ORDER BY sym",
        );
        assert_eq!(
            rows,
            vec![
                vec![Some("AAA".into()), Some("30".into())],
                vec![Some("BBB".into()), Some("20".into())],
            ]
        );
        // ORDER BY ts DESC LIMIT over sorted storage.
        let rows = text_rows(engine, "SELECT sym, px FROM plain ORDER BY ts DESC LIMIT 2");
        assert_eq!(
            rows,
            vec![
                vec![Some("BBB".into()), Some("44".into())],
                vec![Some("AAA".into()), Some("30".into())],
            ]
        );
    });
}

fn asof_assertions(engine: &Engine) {
    // Non-aggregate ASOF (direct matcher).
    let rows = text_rows(
        engine,
        "SELECT t.sym, q.bid FROM trades t ASOF JOIN quotes q \
         ON (t.sym = q.sym) ORDER BY t.ts, t.sym",
    );
    let bids: Vec<Option<String>> = rows.iter().map(|r| r[1].clone()).collect();
    assert_eq!(
        bids,
        vec![
            None,
            Some("10".into()),
            Some("20".into()),
            Some("11".into()),
            Some("11".into()),
            Some("21".into()),
            Some("12".into()),
        ]
    );
    // Aggregate ASOF (streaming matcher; gallop when eligible).
    let rows = text_rows(
        engine,
        "SELECT count(*), count(q.bid), sum(q.bid) FROM trades t \
         ASOF JOIN quotes q ON (t.sym = q.sym)",
    );
    assert_eq!(
        rows,
        vec![vec![Some("7".into()), Some("6".into()), Some("85".into()),]]
    );
    // Tolerance 2s: the Jan-2 BBB trade has no fresh quote.
    let rows = text_rows(
        engine,
        "SELECT count(q.bid), sum(q.bid) FROM trades t \
         ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 2s",
    );
    assert_eq!(rows, vec![vec![Some("5".into()), Some("64".into())]]);
    // LT JOIN (strict): the exact-timestamp trade falls back to the
    // previous quote.
    let rows = text_rows(
        engine,
        "SELECT t.sym, q.bid FROM trades t LT JOIN quotes q \
         ON (t.sym = q.sym) ORDER BY t.ts, t.sym",
    );
    let bids: Vec<Option<String>> = rows.iter().map(|r| r[1].clone()).collect();
    assert_eq!(
        bids,
        vec![
            None,
            Some("10".into()),
            Some("20".into()),
            Some("10".into()),
            Some("11".into()),
            Some("21".into()),
            Some("12".into()),
        ]
    );
    // Late right-side row at the same ts as an existing quote wins
    // (later storage position), whichever path serves the query.
    ok(
        engine,
        "INSERT INTO quotes VALUES ('2026-01-02 00:00:03', 'AAA', 13.0)",
    );
    let rows = text_rows(
        engine,
        "SELECT count(q.bid), sum(q.bid) FROM trades t \
         ASOF JOIN quotes q ON (t.sym = q.sym)",
    );
    assert_eq!(rows, vec![vec![Some("6".into()), Some("86".into())]]);
}

#[test]
fn asof_clustered_right_both_backends() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        ok(
            engine,
            "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) CLUSTER BY (sym)",
        );
        // Quotes inserted interleaved/unsorted, then sealed parted.
        ok(
            engine,
            "INSERT INTO quotes VALUES \
             ('2026-01-01 00:00:05', 'AAA', 11.0), \
             ('2026-01-01 00:00:01', 'AAA', 10.0), \
             ('2026-01-02 00:00:03', 'AAA', 12.0), \
             ('2026-01-01 00:00:09', 'BBB', 21.0), \
             ('2026-01-01 00:00:02', 'BBB', 20.0)",
        );
        ok(engine, "SEAL TABLE quotes");
        // Trades inserted ts-ascending (per-symbol times ascend too).
        ok(
            engine,
            "INSERT INTO trades VALUES \
             ('2026-01-01 00:00:00', 'AAA', 100.0), \
             ('2026-01-01 00:00:03', 'AAA', 101.0), \
             ('2026-01-01 00:00:04', 'BBB', 102.0), \
             ('2026-01-01 00:00:05', 'AAA', 103.0), \
             ('2026-01-01 00:00:06', 'AAA', 104.0), \
             ('2026-01-02 00:00:02', 'BBB', 105.0), \
             ('2026-01-02 00:00:04', 'AAA', 106.0)",
        );
        asof_assertions(engine);
    });
}

#[test]
fn asof_unclustered_sorted_both_backends() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        ok(
            engine,
            "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)",
        );
        ok(
            engine,
            "INSERT INTO quotes VALUES \
             ('2026-01-01 00:00:01', 'AAA', 10.0), \
             ('2026-01-01 00:00:02', 'BBB', 20.0), \
             ('2026-01-01 00:00:05', 'AAA', 11.0), \
             ('2026-01-01 00:00:09', 'BBB', 21.0), \
             ('2026-01-02 00:00:03', 'AAA', 12.0)",
        );
        ok(
            engine,
            "INSERT INTO trades VALUES \
             ('2026-01-01 00:00:00', 'AAA', 100.0), \
             ('2026-01-01 00:00:03', 'AAA', 101.0), \
             ('2026-01-01 00:00:04', 'BBB', 102.0), \
             ('2026-01-01 00:00:05', 'AAA', 103.0), \
             ('2026-01-01 00:00:06', 'AAA', 104.0), \
             ('2026-01-02 00:00:02', 'BBB', 105.0), \
             ('2026-01-02 00:00:04', 'AAA', 106.0)",
        );
        asof_assertions(engine);
    });
}

#[test]
fn seal_unknown_table_errors() {
    let engine = Engine::in_memory();
    assert!(engine.execute("SEAL TABLE nope").is_err());
    assert!(engine
        .execute("SEAL TABLE nope FOR DATE '2026-01-01'")
        .is_err());
    // Unclustered table cannot be sealed via SQL.
    ok(
        &engine,
        "CREATE TABLE plain (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    assert!(engine.execute("SEAL TABLE plain").is_err());
}

/// Regression: top-k trimming must not run over a full-range
/// selection when a symbol conjunct does the filtering. On a small
/// partition the grouped-index selectivity gate (≤10%) fails, so
/// `sym = 'MSFT'` falls back to a full scan; trimming that range to
/// the first/last k storage rows before the WHERE filter would lose
/// the answer (this broke `pg_protocol::extended_typed_parameters`:
/// `... WHERE sym = $1 ORDER BY ts LIMIT 1` returned 0 rows).
#[test]
fn topk_limit_with_symbol_filter_small_table_both_backends() {
    both_backends(|engine| {
        // Deliberately unclustered: the bug is layout-independent.
        ok(
            engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        ok(
            engine,
            "INSERT INTO trades VALUES \
             ('2026-01-01 10:00:00', 'AAPL', 191.5), \
             ('2026-01-01 10:00:30', 'AAPL', 192.0), \
             ('2026-01-01 10:01:00', 'MSFT', 402.25), \
             ('2026-01-01 11:00:00', 'AAPL', 193.0), \
             ('2026-01-01 11:01:00', 'MSFT', 403.5)",
        );
        // ASC LIMIT 1 / DESC LIMIT 1 for the rare symbol (answer is
        // not in the first/last storage row positionally overall).
        let asc = text_rows(
            engine,
            "SELECT px FROM trades WHERE sym = 'MSFT' ORDER BY ts LIMIT 1",
        );
        assert_eq!(asc, vec![vec![Some("402.25".into())]]);
        let desc = text_rows(
            engine,
            "SELECT px FROM trades WHERE sym = 'MSFT' ORDER BY ts DESC LIMIT 1",
        );
        assert_eq!(desc, vec![vec![Some("403.5".into())]]);
        // LIMIT 2 both directions with the dominant symbol.
        let asc2 = text_rows(
            engine,
            "SELECT px FROM trades WHERE sym = 'AAPL' ORDER BY ts LIMIT 2",
        );
        assert_eq!(
            asc2,
            vec![vec![Some("191.5".into())], vec![Some("192".into())]]
        );
        let desc2 = text_rows(
            engine,
            "SELECT px FROM trades WHERE sym = 'AAPL' ORDER BY ts DESC LIMIT 2",
        );
        assert_eq!(
            desc2,
            vec![vec![Some("193".into())], vec![Some("192".into())]]
        );
        // Symbol IN + ts window + LIMIT, answer beyond row k.
        let win = text_rows(
            engine,
            "SELECT px FROM trades WHERE sym IN ('MSFT', 'ZZZZ') \
             AND ts >= '2026-01-01 11:00:00' ORDER BY ts LIMIT 1",
        );
        assert_eq!(win, vec![vec![Some("403.5".into())]]);
        // Non-const ts conjunct must decline the trim entirely
        // (correctness over speed): ts >= ts is always true.
        let self_cmp = text_rows(
            engine,
            "SELECT px FROM trades WHERE ts >= ts AND sym = 'MSFT' ORDER BY ts LIMIT 1",
        );
        assert_eq!(self_cmp, vec![vec![Some("402.25".into())]]);
    });
}

/// Phase 7c Q12: the cached partition-date listing and the
/// closed-partition snapshot fast path must never hide writes —
/// appends after a query are visible, new partition dates appear,
/// and a closed partition still answers from the cache.
#[test]
fn disk_dates_cache_sees_appends_new_partitions_and_closed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    ok(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-01-01 00:00:01', 'AAA', 10.0, 1)",
    );
    // Populate the dates cache + snapshot cache with a query.
    let rows = text_rows(&engine, "SELECT count(*) FROM trades");
    assert_eq!(rows, vec![vec![Some("1".into())]]);
    // Append to the same (still open) partition: must be visible.
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-01-01 00:00:02', 'AAA', 20.0, 2)",
    );
    let rows = text_rows(
        &engine,
        "SELECT px FROM trades WHERE sym = 'AAA' ORDER BY ts",
    );
    assert_eq!(rows, vec![vec![Some("10".into())], vec![Some("20".into())]]);
    // A brand-new partition date must appear in scans.
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-01-02 00:00:01', 'BBB', 30.0, 3)",
    );
    let rows = text_rows(&engine, "SELECT count(*) FROM trades WHERE sym = 'BBB'");
    assert_eq!(rows, vec![vec![Some("1".into())]]);
    // Close the first partition (`.closed` marker, as
    // `Table::close_partition` writes), then query it repeatedly
    // (closed fast path skips snapshot revalidation) and confirm
    // the row is intact; appends to the closed date must be refused.
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-01-02 00:00:02', 'BBB', 40.0, 4)",
    );
    let closed_marker = dir.path().join("2026.01.01").join("trades").join(".closed");
    std::fs::write(&closed_marker, b"").expect("write .closed marker");
    let rows = text_rows(
        &engine,
        "SELECT px FROM trades WHERE sym = 'AAA' AND ts = '2026-01-01 00:00:02'",
    );
    assert_eq!(rows, vec![vec![Some("20".into())]]);
    let rows = text_rows(&engine, "SELECT count(*) FROM trades");
    assert_eq!(rows, vec![vec![Some("4".into())]]);
    assert!(
        engine
            .execute("INSERT INTO trades VALUES ('2026-01-01 00:00:03', 'AAA', 99.0, 9)")
            .is_err(),
        "closed partition rejects appends"
    );
    let rows = text_rows(&engine, "SELECT count(*) FROM trades");
    assert_eq!(rows, vec![vec![Some("4".into())]]);
}

/// Phase 7c Q3cold/Q1: a parted (clustered) scan with no ts bound
/// must not open the `ts` column file — cold page faults on a
/// never-referenced column cost real time at scale. Symbol-only
/// and unfiltered aggregates on a sealed partition open only the
/// columns they actually read.
#[test]
fn clustered_scan_without_ts_bound_does_not_open_ts() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    ok(&engine, CREATE_CLUSTERED);
    ok(
        &engine,
        "INSERT INTO trades VALUES \
         ('2026-01-01 00:00:03', 'BBB', 30.0, 3), \
         ('2026-01-01 00:00:01', 'AAA', 10.0, 1), \
         ('2026-01-01 00:00:02', 'AAA', 20.0, 2)",
    );
    ok(&engine, "SEAL TABLE trades");
    let (_, stats) = engine
        .execute_with_stats("SELECT avg(px) FROM trades WHERE sym = 'AAA'")
        .expect("sym-only agg");
    assert!(
        !stats.columns_opened.contains(&"ts".to_string()),
        "ts opened for sym-only query: {:?}",
        stats.columns_opened
    );
    let (_, stats) = engine
        .execute_with_stats("SELECT sum(px), count(*) FROM trades")
        .expect("unfiltered agg");
    assert!(
        !stats.columns_opened.contains(&"ts".to_string()),
        "ts opened for unfiltered query: {:?}",
        stats.columns_opened
    );
}
