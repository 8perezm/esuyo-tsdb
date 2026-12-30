//! Replica-consistency audit: leader and followers must return the
//! same logical contents and the same results for order-sensitive
//! queries, even though physical row layout (sealed clustered body
//! vs append tail) is node-local.
//!
//! Coverage:
//! - Manual replication (leader + 2 followers over the TCP streamer)
//!   and 3-node Raft: concurrent INSERTs, PG COPY, late data into
//!   older partitions, explicit SEAL, CLOSE, cold restarts mid-stream,
//!   snapshot catch-up (compacted WAL / purged Raft log), and failover
//!   (manual promote / Raft election). Every node is compared on full
//!   logical contents (sorted multiset) and a deterministic battery
//!   (aggregates, SAMPLE BY, LATEST ON with ties, ASOF JOIN, window).
//! - Direct positional-apply scenarios the network tests cannot
//!   reach today (atomic-COPY Tx records are applied, not yet
//!   produced by the COPY frontend): auto-seal firing mid-COPY-tx on
//!   a restarted follower, snapshot taken with an open in-place tx,
//!   deferred seal across a crash, and sealed-overlap replay.
//! - Standalone statement rollback interacting with auto-seal.
//! - Documented order-only divergences: queries whose result is
//!   defined by physical scan order (ties in ORDER BY ... LIMIT,
//!   window lag over tied timestamps across symbols, first()/last())
//!   can differ between a sealed and an unsealed node. These tests
//!   pin the current divergence so a future deterministic-tiebreak
//!   fix updates them deliberately; they are NOT fixed here (see the
//!   report: a fix needs a replicated insertion sequence, a redesign).

#![cfg(feature = "server")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};
use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    ColumnData, ColumnDef, ColumnType, Date, Engine, EngineOptions, Error, LogRecord, QueryResult,
    RecordKind, ReplConfig, ReplMode, ReplState,
};

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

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

/// Text rows with retries (Raft followers can transiently fail reads
/// while an election settles).
fn text_rows_retry(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        match engine.execute(sql) {
            Ok(QueryResult::Rows(rs)) => return rs.to_text_rows(),
            Ok(other) => panic!("expected rows for {sql:?}, got {other:?}"),
            Err(e) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "query never succeeded: {sql}\nerror: {e}"
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

/// Full logical contents of `trades` as a sorted multiset (total order
/// in the ORDER BY; identical duplicate rows are interchangeable).
fn trades_multiset(engine: &Engine) -> Vec<Vec<Option<String>>> {
    let mut rows = text_rows_retry(
        engine,
        "SELECT ts, sym, px, qty FROM trades ORDER BY ts, sym, px, qty",
    );
    rows.sort();
    rows
}

fn quotes_multiset(engine: &Engine) -> Vec<Vec<Option<String>>> {
    let mut rows = text_rows_retry(
        engine,
        "SELECT ts, sym, bid FROM quotes ORDER BY ts, sym, bid",
    );
    rows.sort();
    rows
}

/// The deterministic battery: every query here has a total order or a
/// layout-insensitive definition (ties broken by stable per-symbol
/// insertion order, which seals preserve), so all converged nodes
/// must agree exactly.
const BATTERY: &[&str] = &[
    "SELECT sym, count(*), count(px), sum(qty), avg(px), min(px), max(px) \
     FROM trades GROUP BY sym ORDER BY sym",
    "SELECT ts, sym, count(*), sum(qty), avg(px) FROM trades \
     SAMPLE BY 1h ORDER BY ts, sym",
    "SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym",
    "SELECT count(*), count(q.bid), sum(q.bid), avg(t.px - q.bid) \
     FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 90m",
    "SELECT t.sym, t.ts, q.bid FROM trades t ASOF JOIN quotes q \
     ON (t.sym = q.sym) TOLERANCE 90m ORDER BY t.ts, t.sym, t.px, q.bid",
    "SELECT sym, ts, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l, \
     lead(px) OVER (PARTITION BY sym ORDER BY ts) AS n \
     FROM trades ORDER BY sym, ts, px",
    "SELECT ts, sym, px, qty FROM trades \
     WHERE sym IN ('AAA', 'BBB') AND ts >= '2026-01-01 00:00:00' \
     AND ts < '2026-01-03 00:00:00' ORDER BY ts, sym, px, qty",
];

fn assert_all_engines_agree(engines: &[Arc<Engine>], context: &str) {
    let first_trades = trades_multiset(&engines[0]);
    let first_quotes = quotes_multiset(&engines[0]);
    for (i, engine) in engines.iter().enumerate().skip(1) {
        assert_eq!(
            trades_multiset(engine),
            first_trades,
            "{context}: trades multiset diverged at engine {i}"
        );
        assert_eq!(
            quotes_multiset(engine),
            first_quotes,
            "{context}: quotes multiset diverged at engine {i}"
        );
    }
    for q in BATTERY {
        let expected = text_rows_retry(&engines[0], q);
        for (i, engine) in engines.iter().enumerate().skip(1) {
            assert_eq!(
                text_rows_retry(engine, q),
                expected,
                "{context}: battery query {q:?} diverged at engine {i}"
            );
        }
    }
}

fn wait_converged(engines: &[Arc<Engine>], timeout: Duration, context: &str) {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let first = trades_multiset(&engines[0]);
        let first_q = quotes_multiset(&engines[0]);
        let all = engines[1..]
            .iter()
            .all(|e| trades_multiset(e) == first && quotes_multiset(e) == first_q);
        if all {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{context}: nodes never converged within {timeout:?}"
        );
        std::thread::sleep(Duration::from_millis(150));
    }
}

const CREATE_TRADES_CLUSTERED: &str =
    "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)";
const CREATE_QUOTES_CLUSTERED: &str =
    "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) CLUSTER BY (sym)";

/// Seed data: three days, tied timestamps (same ts across syms and
/// same sym+ts with different px), out-of-order ts inside a day, and a
/// NULL symbol/px. LATEST ON therefore has a genuine tie at the max
/// timestamp for AAA and BBB.
const SEED_TRADES: &str = "\
('2026-01-01 00:00:30', 'BBB', 201.0, 1), \
('2026-01-01 00:00:30', 'AAA', 301.0, 2), \
('2026-01-01 00:00:10', 'AAA', 101.0, 3), \
('2026-01-01 00:00:30', 'BBB', 202.0, 4), \
('2026-01-01 00:00:20', 'AAA', 102.0, 5), \
('2026-01-01 00:00:10', 'AAA', 103.0, 6), \
('2026-01-02 00:00:05', 'BBB', 210.0, 7), \
('2026-01-02 00:00:05', 'AAA', 310.0, 8), \
('2026-01-03 00:00:07', NULL, NULL, 9)";

const SEED_QUOTES: &str = "\
('2026-01-01 00:00:30', 'AAA', 1000.0), \
('2026-01-01 00:00:30', 'AAA', 2000.0), \
('2026-01-01 00:00:00', 'BBB', 500.0), \
('2026-01-02 00:01:00', 'BBB', 600.0)";

fn seed_clustered(engine: &Engine) {
    ok(engine, CREATE_TRADES_CLUSTERED);
    ok(engine, CREATE_QUOTES_CLUSTERED);
    ok(engine, &format!("INSERT INTO trades VALUES {SEED_TRADES}"));
    ok(engine, &format!("INSERT INTO quotes VALUES {SEED_QUOTES}"));
}

fn d(y: u16, m: u8, day: u8) -> Date {
    Date::new(y, m, day).expect("date")
}

// ---------------------------------------------------------------------------
// Direct positional-apply scenarios (atomic-COPY Tx substrate)
// ---------------------------------------------------------------------------

fn repl_engine(
    root: &Path,
    role: Role,
    node: &str,
    segment_bytes: u64,
) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        wal_segment_bytes: segment_bytes,
        ack_mode: esuyo_tsdb::AckMode::Local,
        ack_timeout_ms: 400,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(role);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..Default::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("engine");
    (Arc::new(engine), state)
}

fn trades3_schema() -> Vec<ColumnDef> {
    vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("sym"),
        ColumnDef::new("px", ColumnType::Float).expect("px"),
    ]
}

/// Nanosecond timestamps on 2026-12-11 (day_offset 0) / 12 (1):
/// `base(day_offset) + secs`.
fn ts_at(day_offset: i64, secs: i64) -> i64 {
    1_765_440_000_000_000_000 + day_offset * 86_400_000_000_000 + secs * 1_000_000_000
}

fn cols3(rows: &[(i64, &str, f64)]) -> Vec<ColumnData> {
    vec![
        ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
        ColumnData::SymbolStr(rows.iter().map(|r| Some(r.1.to_string())).collect()),
        ColumnData::Float(rows.iter().map(|r| r.2).collect()),
    ]
}

fn append_rec(
    seq: u64,
    table: &str,
    date: Date,
    start_row: u64,
    rows: &[(i64, &str, f64)],
) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::Append {
            table: table.to_string(),
            date,
            start_row,
            columns: cols3(rows),
        },
    )
}

fn create_rec(seq: u64, cluster_by: Option<&str>) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: trades3_schema(),
            cluster_by: cluster_by.map(str::to_string),
            primary_key: Vec::new(),
        },
    )
}

fn tx_begin(seq: u64, txid: u64) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::TxBegin {
            txid,
            table: "trades".to_string(),
            schema_version: 1,
            purpose: TxPurpose::Copy,
        },
    )
}

fn tx_chunk(
    seq: u64,
    txid: u64,
    chunk_seq: u64,
    date: Date,
    start_row: u64,
    rows: &[(i64, &str, f64)],
) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::TxChunk {
            txid,
            chunk_seq,
            partitions: vec![TxPartitionChunk {
                date,
                placement: TxPlacement::InPlace,
                start_row,
                columns: cols3(rows),
            }],
        },
    )
}

fn tx_abort(seq: u64, txid: u64) -> LogRecord {
    LogRecord::new(seq, 1, RecordKind::TxAbort { txid })
}

fn multiset3(engine: &Engine) -> Vec<Vec<Option<String>>> {
    let mut rows = text_rows(
        engine,
        "SELECT ts, sym, px FROM trades ORDER BY ts, sym, px",
    );
    rows.sort();
    rows
}

/// Candidate A (auto-seal mid-tx): a follower that restarted (empty
/// writer cache) auto-seals the older partition when the next newer
/// partition is first appended to — including the invisible in-place
/// COPY tail. The later TxAbort truncates to the recorded start_row,
/// which after the seal permutation cuts the wrong physical rows:
/// visible rows are lost and aborted rows become visible. The
/// long-running node (newer writer cached) never seals and stays
/// correct. Fix: auto-seal must defer partitions with an open
/// in-place tx (the Table-level hold), exactly like explicit
/// SealPartition records already defer in `apply_kind_locked`.
#[test]
fn auto_seal_mid_inplace_tx_abort_preserves_visible_rows() {
    let d1 = d(2026, 12, 11);
    let d2 = d(2026, 12, 12);
    let seed1: [(i64, &str, f64); 4] = [
        (ts_at(0, 0), "BBB", 10.0),
        (ts_at(0, 1), "AAA", 20.0),
        (ts_at(0, 2), "BBB", 30.0),
        (ts_at(0, 3), "AAA", 40.0),
    ];
    let tail: [(i64, &str, f64); 2] = [(ts_at(0, 4), "AAA", 99.0), (ts_at(0, 5), "BBB", 98.0)];

    let apply_prefix = |engine: &Engine| {
        engine
            .apply_log_record(&create_rec(1, Some("sym")))
            .expect("create");
        // Newer partition first (writer cached on a long-running node;
        // the older partition stays unsealed).
        engine
            .apply_log_record(&append_rec(
                2,
                "trades",
                d2,
                0,
                &[(ts_at(1, 0), "AAA", 1.0)],
            ))
            .expect("day2 seed");
        engine
            .apply_log_record(&append_rec(3, "trades", d1, 0, &seed1))
            .expect("day1 seed");
    };
    let apply_tx_and_abort_tail = |engine: &Engine| {
        engine.apply_log_record(&tx_begin(4, 500)).expect("begin");
        engine
            .apply_log_record(&tx_chunk(5, 500, 0, d1, 4, &tail))
            .expect("chunk");
        // First append to the newer partition since (on the restarted
        // node) restart: this is the auto-seal trigger.
        engine
            .apply_log_record(&append_rec(
                6,
                "trades",
                d2,
                1,
                &[(ts_at(1, 1), "CCC", 2.0)],
            ))
            .expect("day2 append");
        engine.apply_log_record(&tx_abort(7, 500)).expect("abort");
    };

    // Node A: never restarted; day2 writer stays cached.
    let dir_a = tempfile::tempdir().expect("dir a");
    let (engine_a, _state_a) = repl_engine(dir_a.path(), Role::Replica, "a", 1 << 20);
    apply_prefix(&engine_a);
    apply_tx_and_abort_tail(&engine_a);

    // Node B: cold-restarted after the prefix (writer cache empty),
    // then fed the identical record sequence.
    let dir_b = tempfile::tempdir().expect("dir b");
    let root_b = dir_b.path().to_path_buf();
    {
        let (engine_b0, _state_b0) = repl_engine(&root_b, Role::Replica, "b", 1 << 20);
        apply_prefix(&engine_b0);
    }
    let (engine_b, _state_b) = repl_engine(&root_b, Role::Replica, "b", 1 << 20);
    apply_tx_and_abort_tail(&engine_b);

    let expected_day1: Vec<Vec<Option<String>>> = {
        // Seed day1 rows + the two day2 rows (AAA 1, CCC 2): the
        // aborted tail (99/98) must appear nowhere.
        let mut v: Vec<Vec<Option<String>>> = seed1
            .iter()
            .map(|r| vec![Some(r.1.to_string()), Some(format!("{}", r.2))])
            .collect();
        v.push(vec![Some("AAA".to_string()), Some("1".to_string())]);
        v.push(vec![Some("CCC".to_string()), Some("2".to_string())]);
        v.sort();
        v
    };
    let day1_of = |engine: &Engine| -> Vec<Vec<Option<String>>> {
        let mut rows = text_rows(engine, "SELECT sym, px FROM trades ORDER BY sym, px");
        rows.sort();
        rows
    };
    assert_eq!(
        day1_of(&engine_a),
        expected_day1,
        "long-running node lost/kept wrong day1 rows"
    );
    assert_eq!(
        day1_of(&engine_b),
        expected_day1,
        "restarted node: auto-seal permuted day1 mid-tx, abort truncate \
         cut the wrong rows (visible rows lost, aborted rows kept)"
    );
    assert_eq!(
        multiset3(&engine_b),
        multiset3(&engine_a),
        "restarted follower diverged from long-running node"
    );
    // The auto-seal must have deferred day1 while the tx was open:
    // day1 has no sealed generation on either node yet.
    let current_b = root_b.join("2026.12.11").join("trades").join("CURRENT");
    assert!(
        !current_b.exists(),
        "day1 must not be auto-sealed while its in-place tx is open"
    );
}

/// Candidate B (standalone rollback): a multi-date INSERT whose later
/// partition fails rolls back by truncating each touched partition to
/// its pre-statement count. The newer-date append auto-sealed the
/// older partition (permuting the statement's own rows), so the
/// truncation keeps a permuted prefix — losing visible rows and
/// keeping failed-statement rows. Fix: hold auto-seal for the whole
/// standalone statement (manual-replication leaders are already
/// protected by preflight opening the writers).
#[test]
fn standalone_rollback_after_auto_seal_preserves_rows() {
    let dir = tempfile::tempdir().expect("dir");
    let engine = Engine::open(dir.path()).expect("open");
    ok(&engine, CREATE_TRADES_CLUSTERED);
    ok(
        &engine,
        "INSERT INTO trades VALUES \
         ('2026-01-01 00:00:00', 'BBB', 10.0, 1), \
         ('2026-01-01 00:00:01', 'AAA', 20.0, 2), \
         ('2026-01-01 00:00:02', 'BBB', 30.0, 3), \
         ('2026-01-01 00:00:03', 'AAA', 40.0, 4)",
    );
    let expected = trades_multiset(&engine);

    // Fail the first column write of the day-3 batch: day1 batch (4
    // column writes) + day2 batch (4) succeed; the day2 append
    // auto-seals day1 (permute writes do not count). 3-column batches
    // here: schema has 4 columns, so 8 successful writes precede day3.
    esuyo_tsdb::set_column_write_fault(8);
    let err = engine.execute(
        "INSERT INTO trades VALUES \
         ('2026-01-01 00:01:00', 'AAA', 99.0, 91), \
         ('2026-01-01 00:01:01', 'BBB', 98.0, 92), \
         ('2026-01-02 00:00:00', 'AAA', 97.0, 93), \
         ('2026-01-03 00:00:00', 'BBB', 96.0, 94)",
    );
    esuyo_tsdb::set_column_write_fault(-1);
    assert!(
        err.is_err(),
        "injected write fault must fail the INSERT, got {err:?}"
    );
    assert_eq!(
        trades_multiset(&engine),
        expected,
        "rollback after auto-seal truncated the permuted partition to \
         the wrong rows"
    );
}

/// The rollback guard must not cost auto-sealing: a successful
/// statement spanning a date roll still seals the older partition.
#[test]
fn standalone_multi_date_insert_still_auto_seals() {
    fn has_parted(dir: &Path) -> bool {
        std::fs::read_dir(dir).is_ok_and(|entries| {
            entries.flatten().any(|e| {
                let path = e.path();
                path.extension().is_some_and(|x| x == "parted") || has_parted(&path)
            })
        })
    }
    let dir = tempfile::tempdir().expect("dir");
    let engine = Engine::open(dir.path()).expect("open");
    ok(&engine, CREATE_TRADES_CLUSTERED);
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-01-01 00:00:00', 'BBB', 10.0, 1)",
    );
    let day1 = dir.path().join("2026.01.01");
    assert!(!has_parted(&day1), "nothing newer yet");
    ok(
        &engine,
        "INSERT INTO trades VALUES \
         ('2026-01-01 23:59:59', 'AAA', 20.0, 2), \
         ('2026-01-02 00:00:00', 'AAA', 30.0, 3)",
    );
    // Auto-seal runs in the background; join before asserting, and
    // assert the join happened (a lost trigger must fail here).
    assert!(
        esuyo_tsdb::bg_seal::wait_for_seal(
            &dir.path().join("2026.01.01").join("trades"),
            d(2026, 1, 1),
            std::time::Duration::from_secs(10),
        ),
        "background auto-seal never settled"
    );
    assert!(has_parted(&day1), "older partition must be auto-sealed");
}

/// Candidate C (snapshot with open in-place tx): `create_snapshot`
/// reported the uncapped applied seq and copied whole column files,
/// including the invisible in-place tail. A follower installing that
/// snapshot sees the uncommitted rows as visible, its WAL base jumps
/// past the TxBegin/TxChunk records, and a later TxAbort cannot
/// truncate (the follower never learned the start row) — permanent
/// phantom rows. Fix: manifest seq = durable applied seq (blocked
/// watermark) and copy column files truncated to the visible
/// watermark, skipping tx staging files, so the follower replays the
/// tx from the log like any other record.
#[test]
fn snapshot_with_open_inplace_tx_does_not_leak_or_phantom() {
    let d1 = d(2026, 12, 11);
    let seed: [(i64, &str, f64); 2] = [(ts_at(0, 0), "AAA", 1.0), (ts_at(0, 1), "BBB", 2.0)];
    let tail: [(i64, &str, f64); 2] = [(ts_at(0, 2), "CCC", 3.0), (ts_at(0, 3), "CCC", 4.0)];

    let dir_l = tempfile::tempdir().expect("leader dir");
    let (leader, leader_state) = repl_engine(dir_l.path(), Role::Replica, "snap-leader", 1 << 20);
    leader
        .apply_log_record(&create_rec(1, None))
        .expect("create");
    leader
        .apply_log_record(&append_rec(2, "trades", d1, 0, &seed))
        .expect("seed");
    leader.apply_log_record(&tx_begin(3, 600)).expect("begin");
    leader
        .apply_log_record(&tx_chunk(4, 600, 0, d1, 2, &tail))
        .expect("chunk");
    assert_eq!(leader_state.durable_applied_seq(), 2, "blocked at BEGIN-1");

    let snap_dir = dir_l.path().join("snap");
    let manifest = create_snapshot(&leader, &leader_state, &snap_dir).expect("snapshot");
    assert_eq!(
        manifest.seq, 2,
        "snapshot seq must be the durable (blocked) applied seq, not the \
         uncapped applied seq that includes the open tx's chunks"
    );

    let dir_f = tempfile::tempdir().expect("follower dir");
    let (follower, follower_state) =
        repl_engine(dir_f.path(), Role::Replica, "snap-follower", 1 << 20);
    install_snapshot(&follower, &follower_state, &snap_dir, &manifest, false)
        .expect("install snapshot");
    assert_eq!(
        multiset3(&follower).len(),
        2,
        "snapshot install must not expose the uncommitted in-place tail"
    );

    // The follower now replays the tx from the log and aborts it, like
    // the leader does: both must converge on the seed rows only.
    for rec in [
        tx_begin(3, 600),
        tx_chunk(4, 600, 0, d1, 2, &tail),
        tx_abort(5, 600),
    ] {
        leader.apply_log_record(&rec).expect("leader tx record");
        follower.apply_log_record(&rec).expect("follower tx record");
    }
    assert_eq!(multiset3(&leader), multiset3(&follower));
    assert_eq!(
        multiset3(&follower).len(),
        2,
        "aborted tail must not survive"
    );
}

/// Deferred seals and crashes: a SealPartition record that arrives
/// while an in-place tx is open defers; a crash loses the in-memory
/// deferral, but WAL replay rebuilds it (chunk re-lands, seal
/// re-defers) and the abort at replay end drains it. The logical
/// state must be the seed rows, sealed, with no tail resurrection.
#[test]
fn deferred_seal_survives_crash_via_wal_replay() {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().to_path_buf();
    let d1 = d(2026, 12, 11);
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "crashy", 1 << 20);
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00', 'BBB', 10.0), \
                 ('2026-12-11 10:00:01', 'AAA', 20.0)",
            )
            .expect("seed");
        let wal = state.wal().expect("wal");
        let term = state.term();
        let begin = wal
            .append(
                RecordKind::TxBegin {
                    txid: 700,
                    table: "trades".to_string(),
                    schema_version: 1,
                    purpose: TxPurpose::Copy,
                },
                term,
            )
            .expect("wal begin");
        let chunk = wal
            .append(
                RecordKind::TxChunk {
                    txid: 700,
                    chunk_seq: 0,
                    partitions: vec![TxPartitionChunk {
                        date: d1,
                        placement: TxPlacement::InPlace,
                        start_row: 2,
                        columns: cols3(&[(ts_at(0, 9), "AAA", 99.0)]),
                    }],
                },
                term,
            )
            .expect("wal chunk");
        let seal = wal
            .append(
                RecordKind::SealPartition {
                    table: "trades".to_string(),
                    date: d1,
                    target_rows: None,
                    expected_epoch: None,
                },
                term,
            )
            .expect("wal seal");
        for rec in [&begin, &chunk, &seal] {
            engine.apply_log_record(rec).expect("apply tx/seal");
        }
        let current = root.join("2026.12.11").join("trades").join("CURRENT");
        assert!(!current.exists(), "seal deferred while tx open (pre-crash)");
    }
    // Crash + restart as leader: replay abandons the open tx and
    // drains the deferred seal.
    let (engine2, state2) = repl_engine(&root, Role::Leader, "crashy", 1 << 20);
    assert_eq!(multiset3(&engine2).len(), 2, "tail must not leak on replay");
    // The replay-abort drain schedules the seal through the
    // background-seal pipeline (like a non-deferred seal), so its
    // publish lands asynchronously — join it before asserting.
    assert!(
        esuyo_tsdb::bg_seal::wait_for_seal(
            &root.join("2026.12.11").join("trades"),
            d1,
            std::time::Duration::from_secs(10),
        ),
        "deferred seal never published after replay abort"
    );
    let current = root.join("2026.12.11").join("trades").join("CURRENT");
    assert!(current.exists(), "deferred seal drained after replay abort");
    assert_eq!(state2.blocked_before_seq(), 0);
    let rows = text_rows(&engine2, "SELECT sym, px FROM trades ORDER BY sym, px");
    assert_eq!(
        rows,
        vec![
            vec![Some("AAA".to_string()), Some("20".to_string())],
            vec![Some("BBB".to_string()), Some("10".to_string())],
        ]
    );
}

/// Replay overlap verification vs sealed layout: re-applying pre-seal
/// Append records after a seal (and after tail appends) must verify
/// as sealed-body multisets / positional tail and apply cleanly;
/// a genuinely divergent overlapping record must still be rejected.
/// (Characterizes the existing `verify_overlapping_prefix` contract:
/// it does NOT assume identical physical positions for body rows —
/// the split at `body_rows` handles node-local seal timing — but it
/// does assume the body/tail *split point* recorded in this node's
/// parted index, which is consistent because appends after the seal
/// are positional tail rows on every node.)
#[test]
fn sealed_overlap_replay_verifies_and_divergence_rejected() {
    let dir = tempfile::tempdir().expect("dir");
    let (engine, _state) = repl_engine(dir.path(), Role::Replica, "overlap", 1 << 20);
    let d1 = d(2026, 12, 11);
    let a: [(i64, &str, f64); 4] = [
        (ts_at(0, 0), "BBB", 10.0),
        (ts_at(0, 1), "AAA", 20.0),
        (ts_at(0, 2), "BBB", 30.0),
        (ts_at(0, 3), "AAA", 40.0),
    ];
    let b: [(i64, &str, f64); 2] = [(ts_at(0, 4), "AAA", 50.0), (ts_at(0, 5), "BBB", 60.0)];

    engine
        .apply_log_record(&create_rec(1, Some("sym")))
        .expect("create");
    engine
        .apply_log_record(&append_rec(2, "trades", d1, 0, &a))
        .expect("append A");
    engine
        .apply_log_record(&LogRecord::new(
            3,
            1,
            RecordKind::SealPartition {
                table: "trades".to_string(),
                date: d1,
                target_rows: None,
                expected_epoch: None,
            },
        ))
        .expect("seal");
    // Seal builds in the background; join before replaying over it,
    // and assert the join happened (replaying over an unpublished
    // seal would silently change what this test exercises).
    assert!(
        esuyo_tsdb::bg_seal::wait_for_seal(
            &dir.path().join("2026.12.11").join("trades"),
            d1,
            std::time::Duration::from_secs(10),
        ),
        "background seal never settled"
    );
    engine
        .apply_log_record(&append_rec(4, "trades", d1, 4, &b))
        .expect("append B (tail)");

    // Replay both pre-seal and tail records verbatim (crash replay
    // after a lazy applied_seq): body rows verify by multiset
    // membership, tail rows positionally.
    engine
        .apply_log_record(&append_rec(5, "trades", d1, 0, &a))
        .expect("replay A over sealed body");
    engine
        .apply_log_record(&append_rec(6, "trades", d1, 4, &b))
        .expect("replay B over tail");
    // Partial overlap crossing into one new row.
    engine
        .apply_log_record(&append_rec(
            7,
            "trades",
            d1,
            5,
            &[(ts_at(0, 5), "BBB", 60.0), (ts_at(0, 6), "CCC", 70.0)],
        ))
        .expect("partial overlap appends only the new row");
    assert_eq!(multiset3(&engine).len(), 7);

    // A divergent record claiming body positions must be rejected
    // loudly, not silently skipped.
    let divergent = append_rec(8, "trades", d1, 0, &[(ts_at(0, 0), "BBB", 11.0)]);
    let err = engine.apply_log_record(&divergent);
    assert!(
        matches!(err, Err(Error::CorruptLog(_))),
        "divergent sealed-body overlap must fail with CorruptLog, got {err:?}"
    );
    assert_eq!(
        multiset3(&engine).len(),
        7,
        "rejected record changed nothing"
    );
}

/// TxAbort truncation position assumption (characterization): the
/// abort path truncates to the leader-recorded `start_row`, which is
/// only correct while physical order matches append order beyond the
/// watermark. Explicit seals defer (covered above); the auto-seal
/// hole is Candidate A. Here we pin the Segment placement, whose
/// commit allocation (`allocated_start` = visible count at commit
/// apply) is position-independent: aborting a segment tx after the
/// live partition was sealed must still leave exactly the visible
/// rows (segment bytes never entered the live files).
#[test]
fn segment_abort_after_seal_keeps_visible_rows() {
    let dir = tempfile::tempdir().expect("dir");
    let (engine, _state) = repl_engine(dir.path(), Role::Replica, "segabort", 1 << 20);
    let d1 = d(2026, 12, 11);
    engine
        .apply_log_record(&create_rec(1, Some("sym")))
        .expect("create");
    engine
        .apply_log_record(&append_rec(
            2,
            "trades",
            d1,
            0,
            &[(ts_at(0, 0), "BBB", 10.0), (ts_at(0, 1), "AAA", 20.0)],
        ))
        .expect("seed");

    engine.apply_log_record(&tx_begin(3, 800)).expect("begin");
    let chunk = LogRecord::new(
        4,
        1,
        RecordKind::TxChunk {
            txid: 800,
            chunk_seq: 0,
            partitions: vec![TxPartitionChunk {
                date: d1,
                placement: TxPlacement::Segment,
                start_row: 2,
                columns: cols3(&[(ts_at(0, 2), "AAA", 99.0)]),
            }],
        },
    );
    engine.apply_log_record(&chunk).expect("segment chunk");

    // Seal the live partition while the segment tx is open (segment
    // placement does not defer seals: live rows permute, segment
    // files are separate).
    engine
        .apply_log_record(&LogRecord::new(
            5,
            1,
            RecordKind::SealPartition {
                table: "trades".to_string(),
                date: d1,
                target_rows: None,
                expected_epoch: None,
            },
        ))
        .expect("seal live");
    engine.apply_log_record(&tx_abort(6, 800)).expect("abort");

    let rows = text_rows(&engine, "SELECT sym, px FROM trades ORDER BY sym, px");
    assert_eq!(
        rows,
        vec![
            vec![Some("AAA".to_string()), Some("20".to_string())],
            vec![Some("BBB".to_string()), Some("10".to_string())],
        ],
        "segment abort after seal must keep exactly the visible rows"
    );
    let _ = TxPartitionCommit {
        date: d1,
        placement: TxPlacement::Segment,
        start_row: 2,
        row_count: 1,
    };
}

// ---------------------------------------------------------------------------
// Order-only divergences (documented, deliberately not fixed here)
// ---------------------------------------------------------------------------

/// Order-only tie divergences between a sealed clustered layout and
/// the plain append layout. Logical contents (multiset) agree;
/// LATEST ON, ASOF JOIN and the probed ORDER BY ... LIMIT shapes
/// agree (stable per-symbol order is preserved by seals); but
/// queries defined by raw scan order over ties diverge:
/// `lag(px) OVER (ORDER BY ts)` with tied ts across symbols (the
/// tiebreak is physical position in the materialized relation,
/// which sealing permutes), and `first(px)` grouped by symbol
/// (scan-order aggregate: first inserted row unsealed vs ts-sorted
/// slice head sealed).
/// Proposed fix (redesign, out of scope here): replicate a stable
/// insertion sequence per row (log seq + offset within record) and
/// use it as the universal tiebreak, or define/document these
/// queries as layout-dependent. Until then, clients must add
/// explicit tiebreakers (e.g. `ORDER BY ts, <unique column>` in the
/// window, or avoid first()/last() over sealed tables).
#[test]
fn tie_queries_diverge_by_layout_documented() {
    let plain_dir = tempfile::tempdir().expect("plain dir");
    let sealed_dir = tempfile::tempdir().expect("sealed dir");
    let plain = Engine::open(plain_dir.path()).expect("plain");
    let sealed = Engine::open(sealed_dir.path()).expect("sealed");
    for (engine, clustered) in [(&plain, false), (&sealed, true)] {
        if clustered {
            ok(engine, CREATE_TRADES_CLUSTERED);
            ok(engine, CREATE_QUOTES_CLUSTERED);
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
        ok(engine, &format!("INSERT INTO trades VALUES {SEED_TRADES}"));
        ok(engine, &format!("INSERT INTO quotes VALUES {SEED_QUOTES}"));
        if clustered {
            ok(engine, "SEAL TABLE trades");
            ok(engine, "SEAL TABLE quotes");
        }
    }

    // Logical contents agree exactly.
    assert_eq!(trades_multiset(&plain), trades_multiset(&sealed));
    assert_eq!(quotes_multiset(&plain), quotes_multiset(&sealed));

    // LATEST ON agrees (tie at max ts per symbol resolves to the last
    // inserted row on both layouts).
    for q in [
        "SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym",
        "SELECT t.sym, t.ts, q.bid FROM trades t ASOF JOIN quotes q \
         ON (t.sym = q.sym) ORDER BY t.ts, t.sym, t.px, q.bid",
    ] {
        assert_eq!(
            text_rows(&sealed, q),
            text_rows(&plain, q),
            "layout-insensitive query diverged: {q:?}"
        );
    }

    // ORDER BY ... LIMIT cutting tie groups agreed on both layouts
    // for these shapes (the executor's ordering over ties is not raw
    // physical scan order here) — pinned as a characterization.
    for q in [
        "SELECT ts, sym, px FROM trades ORDER BY ts DESC LIMIT 2",
        "SELECT ts, sym, px FROM trades ORDER BY ts DESC LIMIT 3",
        "SELECT ts, sym, px FROM trades ORDER BY ts DESC LIMIT 4",
        "SELECT ts, sym, px FROM trades ORDER BY ts ASC LIMIT 3",
        "SELECT first(px), last(px) FROM trades",
    ] {
        assert_eq!(
            text_rows(&sealed, q),
            text_rows(&plain, q),
            "ORDER BY/LIMIT characterization changed: {q:?}"
        );
    }

    // Window lag over tied ts across symbols diverges: the window
    // order tiebreak is the row's position in the materialized
    // relation (physical scan order), which sealing permutes.
    let q_window =
        "SELECT sym, ts, px, lag(px) OVER (ORDER BY ts) AS l FROM trades ORDER BY sym, ts, px";
    let plain_w = text_rows(&plain, q_window);
    let sealed_w = text_rows(&sealed, q_window);
    assert_ne!(
        sealed_w, plain_w,
        "documented divergence gone? update this test when tie-breaking is fixed"
    );
    // Pin the exact rows that move (AAA 301's lag and BBB 202's lag
    // swap predecessors between layouts).
    let lag_of = |rows: &[Vec<Option<String>>], px: &str| -> Option<String> {
        rows.iter()
            .find(|r| r[2].as_deref() == Some(px))
            .and_then(|r| r[3].clone())
    };
    assert_eq!(lag_of(&plain_w, "301"), Some("201".to_string()));
    assert_eq!(lag_of(&sealed_w, "301"), Some("202".to_string()));
    assert_eq!(lag_of(&plain_w, "202"), Some("301".to_string()));
    assert_eq!(lag_of(&sealed_w, "202"), Some("201".to_string()));

    // Since #313, first()/last() follow (ts, storage order), so the
    // layouts converge: per-symbol first(px) is the ts-earliest AAA
    // row (101) on both the unsealed and sealed layouts.
    let q_fl = "SELECT sym, first(px), last(px) FROM trades GROUP BY sym ORDER BY sym";
    let plain_fl = text_rows(&plain, q_fl);
    let sealed_fl = text_rows(&sealed, q_fl);
    assert_eq!(
        sealed_fl, plain_fl,
        "first/last diverged by layout; #313 semantics should converge"
    );
    assert_eq!(plain_fl[0][1].as_deref(), Some("101"));
    assert_eq!(sealed_fl[0][1].as_deref(), Some("101"));
}

// ---------------------------------------------------------------------------
// Manual replication: leader + 2 followers, COPY, restarts, snapshot
// catch-up, manual failover
// ---------------------------------------------------------------------------

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
use futures::SinkExt;

async fn copy_in_text(
    engine: &Arc<Engine>,
    rows_tsv: &str,
    chunk_rows: usize,
) -> (std::net::SocketAddr, esuyo_tsdb::pg::ServerHandle) {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        copy_chunk_rows: chunk_rows,
        ..Default::default()
    };
    let server = pg_start(Arc::clone(engine), cfg).await.expect("pg start");
    let addr = server.local_addr();
    let mut cfgc = tokio_postgres::Config::new();
    cfgc.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfgc
        .connect(tokio_postgres::NoTls)
        .await
        .expect("pg connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("copy prepare");
    let sink = client.copy_in(&stmt).await.expect("copy_in");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(rows_tsv.as_bytes()))
        .await
        .expect("copy send");
    sink.as_mut().finish().await.expect("copy finish");
    (addr, server)
}

struct ManualNode {
    _dir: tempfile::TempDir,
    root: PathBuf,
    engine: Option<Arc<Engine>>,
    state: Option<Arc<ReplState>>,
    handle: Option<NodeHandle>,
    secret: Vec<u8>,
}

impl ManualNode {
    fn open(dir: tempfile::TempDir, role: Role, node: &str, secret: Vec<u8>) -> ManualNode {
        let root = dir.path().to_path_buf();
        let (engine, state) = repl_engine(&root, role, node, 700);
        ManualNode {
            _dir: dir,
            root,
            engine: Some(engine),
            state: Some(state),
            handle: None,
            secret,
        }
    }
    fn eng(&self) -> Arc<Engine> {
        Arc::clone(self.engine.as_ref().expect("engine present"))
    }
    fn st(&self) -> Arc<ReplState> {
        Arc::clone(self.state.as_ref().expect("state present"))
    }
    async fn start(&mut self, listen: bool, follow: Option<String>) {
        let handle = start_node(
            self.eng(),
            self.st(),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: Some(self.secret.clone()),
                listen_addr: if listen {
                    Some("127.0.0.1:0".into())
                } else {
                    None
                },
                follow_addr: follow,
            },
        )
        .await
        .expect("start_node");
        self.handle = Some(handle);
    }
    fn addr(&self) -> String {
        self.handle
            .as_ref()
            .expect("node running")
            .repl_addr()
            .expect("repl addr")
            .to_string()
    }
    async fn stop(&mut self) {
        if let Some(h) = self.handle.take() {
            h.shutdown();
        }
    }
    /// Cold restart: drop engine/state entirely (writer caches lost),
    /// reopen from the same root, restart the node task.
    async fn cold_restart(&mut self, role: Role, node: &str, listen: bool, follow: Option<String>) {
        self.stop().await;
        // #617: release the writer claim before drop/reopen
        // (detached node tasks may still hold Arc<Engine>).
        if let Some(e) = &self.engine {
            e.abandon_replication();
        }
        drop(self.engine.take());
        drop(self.state.take());
        // Let node tasks holding Arc clones actually retire before
        // reopening the same root (writer lock).
        tokio::time::sleep(Duration::from_millis(300)).await;
        let (engine, state) = repl_engine(&self.root, role, node, 700);
        self.engine = Some(engine);
        self.state = Some(state);
        self.start(listen, follow).await;
    }
    async fn shutdown_all(&mut self) {
        self.stop().await;
        // #617: release the writer claim before drop/reopen
        // (detached node tasks may still hold Arc<Engine>).
        if let Some(e) = &self.engine {
            e.abandon_replication();
        }
        drop(self.engine.take());
        drop(self.state.take());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn manual_replication_convergence_through_failover() {
    let secret = b"replica-consistency-manual".to_vec();
    let mut leader = ManualNode::open(
        tempfile::tempdir().expect("leader dir"),
        Role::Leader,
        "leader",
        secret.clone(),
    );
    let mut follower1 = ManualNode::open(
        tempfile::tempdir().expect("follower1 dir"),
        Role::Replica,
        "follower1",
        secret.clone(),
    );
    let mut follower2 = ManualNode::open(
        tempfile::tempdir().expect("follower2 dir"),
        Role::Replica,
        "follower2",
        secret.clone(),
    );
    leader.start(true, None).await;
    let leader_addr = leader.addr();
    follower1.start(true, Some(leader_addr.clone())).await;
    follower2.start(true, Some(leader_addr.clone())).await;

    let leader_eng = leader.eng();
    seed_clustered(&leader_eng);

    // Concurrent INSERTs from several threads on the leader.
    {
        let mut threads = Vec::new();
        for t in 0..4 {
            let eng = Arc::clone(&leader_eng);
            threads.push(std::thread::spawn(move || {
                for i in 0..12 {
                    let qty = 1000 + t * 100 + i;
                    eng.execute(&format!(
                        "INSERT INTO trades VALUES \
                         ('2026-01-02 01:{:02}:{:02}', 'S{}', {}.5, {})",
                        i,
                        t * 7 + i,
                        t,
                        500.0 + (t * 12 + i) as f64,
                        qty
                    ))
                    .expect("concurrent insert");
                }
            }));
        }
        for th in threads {
            th.join().expect("insert thread");
        }
    }

    // COPY through PG on the leader (chunked appends in the log).
    let mut copy_tsv = String::new();
    for i in 0..18 {
        copy_tsv.push_str(&format!(
            "2026-01-03 02:00:{:02}\tCP{}\t{}.25\t{}\n",
            i,
            i % 3,
            700.0 + i as f64,
            2000 + i
        ));
    }
    let (_pg_addr, pg_server) = copy_in_text(&leader_eng, &copy_tsv, 5).await;

    // Late data into the oldest partition after newer ones exist.
    ok(
        &leader_eng,
        "INSERT INTO trades VALUES \
         ('2026-01-01 23:59:59', 'AAA', 399.0, 3001), \
         ('2026-01-01 00:00:15', 'BBB', 211.0, 3002)",
    );
    ok(&leader_eng, "SEAL TABLE trades");
    ok(&leader_eng, "SEAL TABLE quotes");
    // Tail inserts after the seal.
    ok(
        &leader_eng,
        "INSERT INTO trades VALUES ('2026-01-02 03:00:00', 'AAA', 320.0, 3003)",
    );

    let seq = leader.st().applied_seq();
    for f in [&follower1, &follower2] {
        assert!(
            f.st().wait_for_seq(seq, Duration::from_secs(20)),
            "follower did not catch up: {:?}",
            f.st().status_rows()
        );
    }
    assert_all_engines_agree(
        &[leader_eng.clone(), follower1.eng(), follower2.eng()],
        "manual phase 1 (concurrent insert + copy + seal)",
    );

    // Cold-restart follower1 mid-stream (writer caches dropped).
    follower1
        .cold_restart(Role::Replica, "follower1", true, Some(leader_addr.clone()))
        .await;
    ok(
        &leader_eng,
        "INSERT INTO trades VALUES \
         ('2026-01-03 04:00:00', 'BBB', 220.0, 3004), \
         ('2026-01-01 00:00:40', 'AAA', 302.0, 3005)",
    );
    let seq = leader.st().applied_seq();
    assert!(follower1.st().wait_for_seq(seq, Duration::from_secs(20)));
    assert_all_engines_agree(
        &[leader_eng.clone(), follower1.eng(), follower2.eng()],
        "manual phase 2 (follower cold restart)",
    );

    // Snapshot catch-up: compact the leader WAL, then a fresh empty
    // follower3 must bootstrap from a snapshot.
    let wal = leader.st().wal().expect("leader wal");
    wal.compact_before(leader.st().durable_applied_seq())
        .expect("compact");
    let mut follower3 = ManualNode::open(
        tempfile::tempdir().expect("follower3 dir"),
        Role::Replica,
        "follower3",
        secret.clone(),
    );
    follower3.start(true, Some(leader_addr.clone())).await;
    let seq = leader.st().applied_seq();
    assert!(
        follower3.st().wait_for_seq(seq, Duration::from_secs(25)),
        "snapshot catch-up failed: {:?}",
        follower3.st().status_rows()
    );
    assert_all_engines_agree(
        &[leader_eng.clone(), follower3.eng()],
        "manual phase 3 (snapshot catch-up)",
    );

    // CLOSE the oldest partition on the leader; appends to it must be
    // rejected on the leader and (post-failover) on the new leader.
    leader_eng
        .close_partition("trades", d(2026, 1, 1))
        .expect("close day1");
    let err =
        leader_eng.execute("INSERT INTO trades VALUES ('2026-01-01 05:00:00', 'AAA', 1.0, 4001)");
    assert!(
        matches!(err, Err(Error::PartitionClosed(_))),
        "append to closed partition must fail on leader, got {err:?}"
    );
    ok(
        &leader_eng,
        "INSERT INTO trades VALUES ('2026-01-03 05:00:00', 'CCC', 330.0, 4002)",
    );
    let seq = leader.st().applied_seq();
    for f in [&follower1, &follower2, &follower3] {
        assert!(f.st().wait_for_seq(seq, Duration::from_secs(20)));
    }

    // Manual failover: stop the leader's node + PG, promote follower1,
    // point follower2/follower3 and the old leader at it.
    pg_server.shutdown().await;
    leader.stop().await;
    follower1.stop().await;
    follower2.stop().await;
    follower3.stop().await;
    let f1_eng = follower1.eng();
    f1_eng.promote().expect("promote follower1");
    drop(f1_eng);
    // follower1's node task now serves as leader; restart its listener
    // so it accepts followers under the leader role (the running task
    // follows its persisted role; a fresh node task is deterministic).
    follower1.start(true, None).await;
    let new_leader_addr = follower1.addr();
    follower2.start(true, Some(new_leader_addr.clone())).await;
    follower3.start(true, Some(new_leader_addr.clone())).await;
    // Old leader rejoins as a replica of the new leader.
    leader_eng
        .demote(Some(new_leader_addr.clone()))
        .expect("demote old leader");
    leader.start(true, Some(new_leader_addr.clone())).await;

    let new_leader_eng = follower1.eng();
    // Closed partition stays closed on the new leader.
    let err = new_leader_eng
        .execute("INSERT INTO trades VALUES ('2026-01-01 06:00:00', 'AAA', 1.0, 4003)");
    assert!(
        matches!(err, Err(Error::PartitionClosed(_))),
        "append to closed partition must fail on new leader, got {err:?}"
    );
    ok(
        &new_leader_eng,
        "INSERT INTO trades VALUES \
         ('2026-01-03 06:00:00', 'AAA', 340.0, 4004), \
         ('2026-01-02 06:00:00', 'BBB', 230.0, 4005)",
    );
    let seq = new_leader_eng
        .execute("SELECT count(*) FROM trades")
        .map(|_| follower1.st().applied_seq())
        .expect("new leader seq");
    for n in [&leader, &follower2, &follower3] {
        assert!(
            n.st().wait_for_seq(seq, Duration::from_secs(25)),
            "node did not converge after failover: {:?}",
            n.st().status_rows()
        );
    }
    wait_converged(
        &[
            new_leader_eng.clone(),
            leader.eng(),
            follower2.eng(),
            follower3.eng(),
        ],
        Duration::from_secs(10),
        "manual phase 4 (failover)",
    );
    assert_all_engines_agree(
        &[
            new_leader_eng.clone(),
            leader.eng(),
            follower2.eng(),
            follower3.eng(),
        ],
        "manual phase 4 (failover)",
    );

    follower3.shutdown_all().await;
    follower2.shutdown_all().await;
    follower1.shutdown_all().await;
    leader.shutdown_all().await;
}

// ---------------------------------------------------------------------------
// Raft: 3-node cluster, clustered tables, failover, snapshot catch-up
// ---------------------------------------------------------------------------

use esuyo_tsdb::repl::raft::{
    start_raft_node, FaultControl, RaftConfig, RaftReadMode, RaftRuntime,
};
use esuyo_tsdb::WalSync;

const ELECTION_MIN_MS: u64 = 300;
const ELECTION_MAX_MS: u64 = 600;
const HEARTBEAT_MS: u64 = 60;
const RAFT_SECRET: &[u8] = b"replica-consistency-raft";

fn free_addr() -> String {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let base = 11_000 + (std::process::id() % 200) * 100;
    for _ in 0..2_000 {
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let port = (base + n % 2_000) as u16;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return format!("127.0.0.1:{port}");
        }
    }
    panic!("no free test port from {base}");
}

fn raft_engine(root: &Path, id: u64) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        mode: ReplMode::Raft,
        node_id: id.to_string(),
        initial_role: Some(Role::Replica),
        wal_sync: WalSync::Batch,
        wal_segment_bytes: 1 << 20,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("raft repl state");
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..Default::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("raft engine");
    (Arc::new(engine), state)
}

struct RNode {
    id: u64,
    _dir: tempfile::TempDir,
    root: PathBuf,
    engine: Option<Arc<Engine>>,
    state: Option<Arc<ReplState>>,
    faults: Arc<FaultControl>,
    raft_addr: String,
    node_handle: Option<NodeHandle>,
    runtime: Option<Arc<RaftRuntime>>,
}

impl RNode {
    fn eng(&self) -> Arc<Engine> {
        Arc::clone(self.engine.as_ref().expect("engine present"))
    }
    fn st(&self) -> Arc<ReplState> {
        Arc::clone(self.state.as_ref().expect("state present"))
    }
    fn applied(&self) -> u64 {
        self.st().applied_seq()
    }
    fn is_leader(&self) -> bool {
        if let Some(rt) = &self.runtime {
            let rx = rt.raft_handle().metrics();
            let m = rx.borrow();
            return format!("{:?}", m.state) == "Leader" && m.current_leader == Some(self.id);
        }
        false
    }
    fn diag(&self) -> String {
        format!(
            "node {} applied={} status={:?}",
            self.id,
            self.applied(),
            self.st().status_rows()
        )
    }
}

struct RCluster {
    nodes: Vec<RNode>,
    peers: Vec<(u64, String)>,
}

impl RCluster {
    async fn start(n: usize) -> RCluster {
        let mut nodes = Vec::new();
        let mut peers = Vec::new();
        for i in 0..n {
            let id = (i + 1) as u64;
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("data");
            std::fs::create_dir_all(&root).expect("root");
            let (engine, state) = raft_engine(&root, id);
            let raft_addr = free_addr();
            peers.push((id, raft_addr.clone()));
            nodes.push(RNode {
                id,
                _dir: dir,
                root,
                engine: Some(engine),
                state: Some(state),
                faults: Arc::new(FaultControl::new()),
                raft_addr,
                node_handle: None,
                runtime: None,
            });
        }
        let mut cluster = RCluster { nodes, peers };
        for idx in 0..cluster.nodes.len() {
            cluster.start_runtime(idx).await;
        }
        cluster
    }

    async fn start_runtime(&mut self, idx: usize) {
        let peers = self.peers.clone();
        let (id, raft_addr, faults) = {
            let node = &self.nodes[idx];
            (node.id, node.raft_addr.clone(), Arc::clone(&node.faults))
        };
        let mut handle = None;
        let mut last_err = String::new();
        for _attempt in 0..150 {
            let node = &self.nodes[idx];
            match start_node(
                node.eng(),
                node.st(),
                NodeConfig {
                    allow_insecure_loopback: false,
                    secret: Some(RAFT_SECRET.to_vec()),
                    listen_addr: Some(raft_addr.clone()),
                    follow_addr: None,
                },
            )
            .await
            {
                Ok(h) => {
                    handle = Some(h);
                    break;
                }
                Err(e) => {
                    last_err = e.to_string();
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
        let handle =
            handle.unwrap_or_else(|| panic!("repl listener start addr={raft_addr}: {last_err}"));
        let node = &self.nodes[idx];
        let rcfg = RaftConfig {
            raft_id: id,
            peers,
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: ELECTION_MIN_MS,
            election_timeout_max_ms: ELECTION_MAX_MS,
            heartbeat_ms: HEARTBEAT_MS,
            read_mode: RaftReadMode::ReadIndex,
            write_timeout_ms: 10_000,
            secret: Some(RAFT_SECRET.to_vec()),
            faults,
        };
        let runtime = start_raft_node(node.eng(), node.st(), rcfg)
            .await
            .expect("start raft node");
        let node = &mut self.nodes[idx];
        node.node_handle = Some(handle);
        node.runtime = Some(runtime);
    }

    async fn kill(&mut self, idx: usize) {
        let node = &mut self.nodes[idx];
        if let Some(rt) = node.runtime.take() {
            rt.shutdown().await;
        }
        if let Some(h) = node.node_handle.take() {
            h.shutdown();
        }
    }

    async fn restart_cold(&mut self, idx: usize) {
        self.kill(idx).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        let (root, id) = {
            let node = &self.nodes[idx];
            (node.root.clone(), node.id)
        };
        {
            let node = &mut self.nodes[idx];
            let old_engine = node.engine.take();
            if let Some(e) = &old_engine {
                e.abandon_replication();
            }
            drop(old_engine);
            drop(node.state.take());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        let (engine, state) = raft_engine(&root, id);
        let node = &mut self.nodes[idx];
        node.engine = Some(engine);
        node.state = Some(state);
        self.start_runtime(idx).await;
    }

    async fn stop_all(&mut self) {
        for idx in 0..self.nodes.len() {
            self.kill(idx).await;
        }
    }

    fn leader_idx(&self) -> Option<usize> {
        self.nodes.iter().position(|n| n.is_leader())
    }

    async fn wait_leader(&self, timeout: Duration) -> usize {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(i) = self.leader_idx() {
                return i;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no raft leader within {timeout:?}: {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn wait_leader_excluding(&self, exclude: usize, timeout: Duration) -> usize {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            for (i, n) in self.nodes.iter().enumerate() {
                if i != exclude && n.is_leader() {
                    return i;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no new leader elected"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Execute a write on whoever is leader, retrying across leader
    /// changes. Returns the acking leader index.
    async fn write_on_leader(&self, sql: &str) -> usize {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(idx) = self.leader_idx() {
                match self.nodes[idx].eng().execute(sql) {
                    Ok(_) => return idx,
                    // A CREATE whose ack was lost to a leader change
                    // committed all the same; the retry reports exists.
                    Err(Error::TableExists(_)) if sql.starts_with("CREATE") => return idx,
                    Err(Error::NotLeader(_)) | Err(Error::OutcomeUnknown(_)) => {}
                    Err(e) => panic!("write on leader failed ({sql}): {e:?}"),
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "write never acked: {sql}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn wait_applied_all(&self, want: u64, timeout: Duration) {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if self.nodes.iter().all(|n| n.applied() >= want) {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "applied never reached {want}: {}",
                self.nodes
                    .iter()
                    .map(|n| n.diag())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn raft_three_node_convergence_through_failover() {
    let mut cluster = RCluster::start(3).await;
    cluster.wait_leader(Duration::from_secs(20)).await;

    cluster.write_on_leader(CREATE_TRADES_CLUSTERED).await;
    cluster.write_on_leader(CREATE_QUOTES_CLUSTERED).await;
    cluster
        .write_on_leader(&format!("INSERT INTO trades VALUES {SEED_TRADES}"))
        .await;
    cluster
        .write_on_leader(&format!("INSERT INTO quotes VALUES {SEED_QUOTES}"))
        .await;

    // More writes incl. late data into the oldest partition, then an
    // explicit seal and tail inserts. COPY goes through PG on the
    // leader (raft-append path).
    cluster
        .write_on_leader(
            "INSERT INTO trades VALUES \
             ('2026-01-01 23:00:00', 'AAA', 399.0, 501), \
             ('2026-01-02 09:00:00', 'BBB', 211.0, 502)",
        )
        .await;
    let leader_idx = cluster.wait_leader(Duration::from_secs(10)).await;
    let leader_eng = cluster.nodes[leader_idx].eng();
    let mut copy_tsv = String::new();
    for i in 0..12 {
        copy_tsv.push_str(&format!(
            "2026-01-03 03:00:{:02}\tCP\t{}.5\t{}\n",
            i,
            800.0 + i as f64,
            600 + i
        ));
    }
    let (_addr, pg_server) = copy_in_text(&leader_eng, &copy_tsv, 4).await;
    pg_server.shutdown().await;

    cluster.write_on_leader("SEAL TABLE trades").await;
    cluster
        .write_on_leader("INSERT INTO trades VALUES ('2026-01-02 10:00:00', 'AAA', 320.0, 503)")
        .await;

    let want = cluster.nodes[leader_idx].applied();
    cluster
        .wait_applied_all(want, Duration::from_secs(20))
        .await;
    {
        let engines: Vec<Arc<Engine>> = cluster.nodes.iter().map(|n| n.eng()).collect();
        wait_converged(&engines, Duration::from_secs(10), "raft phase 1");
        assert_all_engines_agree(&engines, "raft phase 1 (seed + copy + seal)");
    }

    // Cold-restart a follower, keep writing.
    let follower = (0..3).find(|&i| i != leader_idx).expect("follower");
    cluster.restart_cold(follower).await;
    let leader_idx = cluster.wait_leader(Duration::from_secs(20)).await;
    cluster
        .write_on_leader("INSERT INTO trades VALUES ('2026-01-03 07:00:00', 'BBB', 220.0, 504)")
        .await;
    let want = cluster.nodes[leader_idx].applied();
    cluster
        .wait_applied_all(want, Duration::from_secs(25))
        .await;

    // Failover: kill the leader, write on the new leader, rejoin the
    // old leader cold.
    cluster.kill(leader_idx).await;
    let new_leader = cluster
        .wait_leader_excluding(leader_idx, Duration::from_secs(20))
        .await;
    cluster
        .write_on_leader(
            "INSERT INTO trades VALUES \
             ('2026-01-01 00:00:45', 'AAA', 302.0, 505), \
             ('2026-01-03 08:00:00', 'CCC', 330.0, 506)",
        )
        .await;
    cluster.write_on_leader("SEAL TABLE quotes").await;
    cluster.restart_cold(leader_idx).await;
    cluster.wait_leader(Duration::from_secs(20)).await;
    let want = cluster.nodes[new_leader].applied();
    cluster
        .wait_applied_all(want, Duration::from_secs(30))
        .await;
    {
        let engines: Vec<Arc<Engine>> = cluster.nodes.iter().map(|n| n.eng()).collect();
        wait_converged(
            &engines,
            Duration::from_secs(15),
            "raft phase 2 (failover + rejoin)",
        );
        assert_all_engines_agree(&engines, "raft phase 2 (failover + rejoin)");
    }

    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raft_snapshot_catchup_clustered_convergence() {
    let mut cluster = RCluster::start(3).await;
    let leader_idx = cluster.wait_leader(Duration::from_secs(20)).await;
    cluster.write_on_leader(CREATE_TRADES_CLUSTERED).await;
    cluster.write_on_leader(CREATE_QUOTES_CLUSTERED).await;
    cluster
        .write_on_leader(&format!("INSERT INTO trades VALUES {SEED_TRADES}"))
        .await;
    cluster
        .write_on_leader(&format!("INSERT INTO quotes VALUES {SEED_QUOTES}"))
        .await;
    cluster.write_on_leader("SEAL TABLE trades").await;

    let follower = (0..3).find(|&i| i != leader_idx).expect("follower");
    cluster.kill(follower).await;

    // Advance the log with many single-row statements until the
    // leader purges entries the dead follower needs (snapshot
    // catch-up on rejoin). Purge progress is read from the leader's
    // raft meta file (WAL segments are deleted at segment
    // granularity, so first_seq alone does not move promptly).
    let leader_root = cluster.nodes[leader_idx].root.clone();
    let leader_meta_path = leader_root.parent().expect("root parent").join(format!(
        "{}.raft_meta.json",
        leader_root
            .file_name()
            .expect("root name")
            .to_string_lossy()
    ));
    let leader_purged = |path: &Path| -> u64 {
        let Ok(text) = std::fs::read_to_string(path) else {
            return 0;
        };
        let Some(at) = text.find("\"purged\":{") else {
            return 0;
        };
        let tail = &text[at..];
        let Some(iat) = tail.find("\"index\":") else {
            return 0;
        };
        let num: String = tail[iat + 8..]
            .chars()
            .skip_while(|c| *c == ' ')
            .take_while(|c| c.is_ascii_digit())
            .collect();
        num.parse().unwrap_or(0)
    };
    let mut n: i64 = 1000;
    let mut purged = 0u64;
    for _round in 0..8 {
        for _ in 0..40 {
            cluster
                .write_on_leader(&format!(
                    "INSERT INTO trades VALUES ('2026-01-02 12:{:02}:{:02}', 'SNAP', {}, {})",
                    (n % 60),
                    ((n * 7) % 60),
                    900.0 + n as f64,
                    n
                ))
                .await;
            n += 1;
        }
        if let Some(rt) = &cluster.nodes[leader_idx].runtime {
            let _ = rt.trigger_snapshot().await;
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            purged = leader_purged(&leader_meta_path);
            if purged > 20 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if purged > 20 {
            break;
        }
    }
    assert!(
        purged > 20,
        "leader never purged log entries (purged index={purged})"
    );

    // Warm-restart the follower: it must catch up from the snapshot.
    cluster.start_runtime(follower).await;
    cluster.wait_leader(Duration::from_secs(20)).await;
    let want = cluster.nodes[leader_idx].applied();
    cluster
        .wait_applied_all(want, Duration::from_secs(30))
        .await;
    {
        let engines: Vec<Arc<Engine>> = cluster.nodes.iter().map(|n| n.eng()).collect();
        wait_converged(&engines, Duration::from_secs(15), "raft snapshot catch-up");
        assert_all_engines_agree(&engines, "raft snapshot catch-up");
    }

    cluster.stop_all().await;
}
