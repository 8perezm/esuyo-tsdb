//! Regression tests from the adversarial review of the two speed
//! changes (writer-cached physical row count + lazy pipeline seeding
//! + borrowed replica append; index-driven UPDATE/DELETE scans with
//!   parallel partition scans and per-snapshot overlay caches).
//!
//! 1. `update_sequence_allocation_is_sequential_across_partitions`:
//!    a `SET seq = DEFAULT` UPDATE must allocate serial values in
//!    the original sequential evaluation order (partitions in date
//!    order, rows in physical order) even though partitions scan in
//!    parallel.
//! 2. `newpartition_commit_rejects_unpublished_inplace_tail`: a
//!    NewPartition commit must not flip CURRENT over a partition
//!    that already carries physical (but unpublished) rows from
//!    another open tx — the flip would silently discard that tx's
//!    only copy.
//! 3. `indexed_mutations_match_full_scan_across_rewrites`: the fast
//!    engine (`use_attributes = true`) and the index-off engine
//!    must stay byte-identical across seal/vacuum/compress/restart
//!    and overlay-patching mutations.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    ColumnData, ColumnDef, ColumnType, Date, Engine, EngineOptions, Error, LogRecord, QueryResult,
    RecordKind, ReplConfig, ReplState, Value,
};

fn open(dir: &Path, use_attributes: bool) -> Engine {
    Engine::open_with_options(
        dir,
        EngineOptions {
            use_attributes,
            ..EngineOptions::default()
        },
    )
    .expect("open")
}

fn ok(e: &Engine, sql: &str) -> QueryResult {
    e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn text(e: &Engine, sql: &str) -> Vec<Vec<String>> {
    match ok(e, sql) {
        QueryResult::Rows(rs) => rs
            .to_text_rows()
            .into_iter()
            .map(|r| {
                r.into_iter()
                    .map(|v| v.unwrap_or_else(|| "NULL".to_string()))
                    .collect()
            })
            .collect(),
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

// ---------------------------------------------------------------------
// 1. Sequence allocation order across parallel UPDATE partitions
// ---------------------------------------------------------------------

#[test]
fn update_sequence_allocation_is_sequential_across_partitions() {
    // Several attempts: the pre-fix parallel scan allocates
    // nondeterministically, so one attempt might pass by luck.
    for attempt in 0..3 {
        let dir = tempfile::tempdir().expect("tempdir");
        let e = open(dir.path(), true);
        ok(&e, "CREATE TABLE t (ts TIMESTAMP, seq SERIAL, n LONG)");
        // 4 partitions (dates), 800 rows each, inserted date-major so
        // `n` is the global sequential-order index. Explicit seq
        // values (900_000 + n) keep the sequence itself untouched.
        let mut global = 0i64;
        for day in 11..=14 {
            let mut vals = String::new();
            for i in 0..800i64 {
                if !vals.is_empty() {
                    vals.push_str(", ");
                }
                vals.push_str(&format!(
                    "('2026-12-{day:02} {:02}:{:02}:{:02}', {}, {})",
                    i / 3600,
                    (i / 60) % 60,
                    i % 60,
                    900_000 + global,
                    global
                ));
                global += 1;
            }
            ok(&e, &format!("INSERT INTO t VALUES {vals}"));
        }
        // DEFAULT on the serial column allocates nextval per matched
        // row. Documented contract (scan_update_partition): identical
        // to the pre-parallel executor — date order, then physical
        // order — so seq must come out as n + 1.
        ok(&e, "UPDATE t SET seq = DEFAULT");
        let rows = text(&e, "SELECT n, seq FROM t ORDER BY n");
        assert_eq!(rows.len(), 3200, "attempt {attempt}: row count");
        for (idx, r) in rows.iter().enumerate() {
            let n: i64 = r[0].parse().expect("n");
            let seq: i64 = r[1].parse().expect("seq");
            assert_eq!(n, idx as i64, "attempt {attempt}: n order");
            assert_eq!(
                seq,
                n + 1,
                "attempt {attempt}: seq allocation must be sequential \
                 in (date, physical) order; n={n} got seq={seq}"
            );
        }
    }
}

// ---------------------------------------------------------------------
// 2. NewPartition commit over an unpublished InPlace tail
// ---------------------------------------------------------------------

fn d11() -> Date {
    Date::new(2026, 12, 11).expect("date")
}

fn ts(ns: i64) -> i64 {
    // 2026-12-11 10:00:00-ish base, same shape as repl_apply tests.
    1_765_440_000_000_000_000 + ns
}

fn px_part(placement: TxPlacement, start_row: u64, pxs: &[f64]) -> TxPartitionChunk {
    TxPartitionChunk {
        date: d11(),
        placement,
        start_row,
        columns: vec![
            ColumnData::Timestamp(pxs.iter().enumerate().map(|(i, _)| ts(i as i64)).collect()),
            ColumnData::SymbolStr(pxs.iter().map(|_| Some("AAPL".to_string())).collect()),
            ColumnData::Float(pxs.to_vec()),
        ],
    }
}

fn rec(seq: u64, kind: RecordKind) -> LogRecord {
    LogRecord::new(seq, 1, kind)
}

fn begin(seq: u64, txid: u64) -> LogRecord {
    rec(
        seq,
        RecordKind::TxBegin {
            txid,
            table: "trades".to_string(),
            schema_version: 1,
            purpose: TxPurpose::Copy,
        },
    )
}

fn sorted_px(e: &Engine) -> Vec<f64> {
    match ok(e, "SELECT px FROM trades") {
        QueryResult::Rows(rs) => {
            let mut out: Vec<f64> = rs
                .rows()
                .iter()
                .map(|r| match r.first() {
                    Some(Value::Float(v)) => *v,
                    other => panic!("unexpected px value {other:?}"),
                })
                .collect();
            out.sort_by(|a, b| a.partial_cmp(b).expect("px order"));
            out
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn newpartition_commit_rejects_unpublished_inplace_tail() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let rcfg = ReplConfig {
        node_id: "np-tail".to_string(),
        initial_role: Some(Role::Replica),
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg).expect("repl state");
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Arc::new(Engine::open_with_options(&root, opts).expect("open"));
    let create = rec(
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: vec![
                ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
                ColumnDef::new("sym", ColumnType::Symbol).expect("c"),
                ColumnDef::new("px", ColumnType::Float).expect("c"),
            ],
            cluster_by: None,
            primary_key: Vec::new(),
        },
    );
    engine.apply_log_record(&create).expect("create");

    // tx 101 lands an InPlace tail: physical rows exist and a cached
    // writer tracks them, but nothing is visible yet.
    engine.apply_log_record(&begin(2, 101)).expect("begin 101");
    engine
        .apply_log_record(&rec(
            3,
            RecordKind::TxChunk {
                txid: 101,
                chunk_seq: 0,
                partitions: vec![px_part(TxPlacement::InPlace, 0, &[111.0, 112.0])],
            },
        ))
        .expect("chunk 101");
    assert_eq!(sorted_px(&engine), Vec::<f64>::new(), "tail invisible");

    // tx 102 stages a NewPartition generation for the same date and
    // tries to commit. The flip must be REFUSED (LogGap): publishing
    // it would replace the live generation and silently discard
    // tx 101's tail rows.
    engine.apply_log_record(&begin(4, 102)).expect("begin 102");
    engine
        .apply_log_record(&rec(
            5,
            RecordKind::TxChunk {
                txid: 102,
                chunk_seq: 0,
                partitions: vec![px_part(
                    TxPlacement::NewPartition,
                    0,
                    &[201.0, 202.0, 203.0],
                )],
            },
        ))
        .expect("chunk 102");
    let err = engine.apply_log_record(&rec(
        6,
        RecordKind::TxCommit {
            txid: 102,
            table: "trades".to_string(),
            schema_version: 1,
            partitions: vec![TxPartitionCommit {
                date: d11(),
                placement: TxPlacement::NewPartition,
                start_row: 0,
                row_count: 3,
            }],
        },
    ));
    assert!(
        matches!(err, Err(Error::LogGap(_))),
        "NewPartition flip over an unpublished physical tail must be \
         refused with LogGap, got {err:?}"
    );
    assert_eq!(
        sorted_px(&engine),
        Vec::<f64>::new(),
        "refused flip must not publish anything"
    );

    // Clean up tx 102, then tx 101 commits exactly its own rows: the
    // tail survived the refused flip untouched.
    engine
        .apply_log_record(&rec(7, RecordKind::TxAbort { txid: 102 }))
        .expect("abort 102");
    engine
        .apply_log_record(&rec(
            8,
            RecordKind::TxCommit {
                txid: 101,
                table: "trades".to_string(),
                schema_version: 1,
                partitions: vec![TxPartitionCommit {
                    date: d11(),
                    placement: TxPlacement::InPlace,
                    start_row: 0,
                    row_count: 2,
                }],
            },
        ))
        .expect("commit 101");
    assert_eq!(sorted_px(&engine), vec![111.0, 112.0]);
}

// ---------------------------------------------------------------------
// 3. Indexed mutations vs full scan across file-rewriting paths
// ---------------------------------------------------------------------

fn dump_all(e: &Engine) -> Vec<Vec<String>> {
    let mut out = text(e, "SELECT ts, ts2, sym, px, n FROM t ORDER BY ts, sym, n");
    out.extend(text(
        e,
        "SELECT sym, COUNT(*), SUM(px), SUM(n) FROM t GROUP BY sym ORDER BY sym",
    ));
    out
}

#[test]
fn indexed_mutations_match_full_scan_across_rewrites() {
    let fast_dir = tempfile::tempdir().expect("tempdir");
    let slow_dir = tempfile::tempdir().expect("tempdir");
    let mut fast = open(fast_dir.path(), true);
    let mut slow = open(slow_dir.path(), false);

    let seed = |e: &Engine| {
        ok(
            e,
            "CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) \
             CLUSTER BY (sym)",
        );
        for day in 11..=13 {
            let mut vals = String::new();
            for i in 0..320i64 {
                if !vals.is_empty() {
                    vals.push_str(", ");
                }
                let sym = format!("S{}", i % 16);
                vals.push_str(&format!(
                    "('2026-12-{day:02} {:02}:{:02}:00', '2027-01-01 00:{:02}:00', '{sym}', {}, {})",
                    i / 60,
                    i % 60,
                    i % 60,
                    i as f64,
                    i
                ));
            }
            ok(e, &format!("INSERT INTO t VALUES {vals}"));
        }
        ok(e, "SEAL TABLE t FOR DATE '2026-12-11'");
    };
    seed(&fast);
    seed(&slow);
    assert_eq!(dump_all(&fast), dump_all(&slow), "seed mismatch");

    // (sql, reopen_after?) — reopen drops every in-memory cache
    // (writer, snapshot overlay caches, group/parted indexes) and
    // re-reads the durable files, so each step also proves the
    // published bytes, not just the live handles.
    let steps: Vec<(&str, bool)> = vec![
        // Patch the parted (cluster) symbol column on the sealed
        // partition: parted/group indexes must see the overlay.
        ("UPDATE t SET sym = 'S15' WHERE sym = 'S0'", false),
        ("DELETE FROM t WHERE sym = 'S15'", false),
        // Patch the second timestamp column, then filter on it.
        ("UPDATE t SET ts2 = '2028-06-15 12:00:00' WHERE n = 7", true),
        (
            "DELETE FROM t WHERE ts2 >= '2028-01-01 00:00:00' AND ts2 < '2028-12-31 00:00:00'",
            false,
        ),
        // Rewrites that flip generations under cached handles.
        ("DELETE FROM t WHERE sym = 'S3'", false),
        ("VACUUM TABLE t FOR DATE '2026-12-11'", false),
        ("UPDATE t SET px = px + 5 WHERE sym = 'S4'", true),
        ("COMPRESS TABLE t FOR DATE '2026-12-12'", false),
        ("UPDATE t SET n = n + 1 WHERE ts >= '2026-12-12 00:00:00' AND ts < '2026-12-12 01:00:00'", true),
        ("DELETE FROM t WHERE n = 9", false),
        // Appends after overlay + tombstones (tail union paths).
        (
            "INSERT INTO t VALUES ('2026-12-11 23:59:00', '2027-01-01 00:00:00', 'S4', 1.5, 424242)",
            false,
        ),
        ("UPDATE t SET px = 99.5 WHERE n = 424242 RETURNING n, px", false),
        (
            "INSERT INTO t VALUES ('2026-12-13 00:00:01', '2027-01-01 00:00:01', 'S9', 2.5, 515151)",
            true,
        ),
        ("DELETE FROM t WHERE sym IN ('S9', 'S10') AND n > 100", false),
        ("UPDATE t SET sym = 'NEW' WHERE n = 515151 OR n = 424242", false),
        ("DELETE FROM t WHERE NOT (sym = 'S5') AND n = 424242", false),
    ];

    for (i, (sql, reopen)) in steps.iter().enumerate() {
        let rf = ok(&fast, sql);
        let rs = ok(&slow, sql);
        match (&rf, &rs) {
            (QueryResult::Rows(a), QueryResult::Rows(b)) => {
                assert_eq!(
                    a.to_text_rows(),
                    b.to_text_rows(),
                    "RETURNING at step {i}: {sql}"
                );
            }
            (
                QueryResult::Command {
                    tag: t1,
                    rows_affected: n1,
                },
                QueryResult::Command {
                    tag: t2,
                    rows_affected: n2,
                },
            ) => {
                assert_eq!((t1, n1), (t2, n2), "tag at step {i}: {sql}");
            }
            _ => panic!("result kind mismatch at step {i}: {sql}"),
        }
        assert_eq!(
            dump_all(&fast),
            dump_all(&slow),
            "state mismatch at step {i}: {sql}"
        );
        if *reopen {
            drop(fast);
            drop(slow);
            fast = open(fast_dir.path(), true);
            slow = open(slow_dir.path(), false);
            assert_eq!(
                dump_all(&fast),
                dump_all(&slow),
                "post-reopen mismatch at step {i}: {sql}"
            );
        }
    }
}
