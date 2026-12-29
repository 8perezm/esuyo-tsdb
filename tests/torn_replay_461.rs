//! #461: pre-existing InPlace/NewPartition torn replay still refuses
//! boot. The #454 fix reconciled the TxCommit Segment surplus arm;
//! the InPlace verify (`visible/physical` vs the commit window) and
//! the NewPartition staging check still refused the whole boot when
//! a crash-torn live column tail met the replayed commit — even
//! though the WAL TxChunks replayed just before the commit are the
//! authority that re-lands the exact acked rows.
//!
//! Shape: crafted WAL (Begin/Chunk/Commit, wal-appended and applied),
//! clean drop, shorten ONE live column file (the torn tail), rewind
//! the persisted applied floor to the TxBegin-1 point (the blocked
//! watermark a real crash leaves behind), reopen replicated so
//! startup replay re-lands the chunks and re-applies the commit.
//! Expectation: exact acked rows — no refusal, no loss, no dup.
//!
//! Negative controls (must still refuse): a commit replayed WITHOUT
//! its chunks (no redo source for the torn tail) and the live-stream
//! NewPartition concurrent-writer guard (staging present beside live
//! rows, off replay).
//!
//! On the pre-fix tree the torn InPlace/NewPartition cases refuse
//! with `LogGap` at the commit verify (red), for the #461 reason.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use esuyo_tsdb::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    ColumnData, Date, Decimal, Engine, EngineOptions, Error, LogRecord, RecordKind, ReplConfig,
    ReplState, Value,
};

fn ts(ns: i64) -> i64 {
    1_765_440_000_000_000_000 + ns
}

fn d11() -> Date {
    Date::new(2026, 12, 11).expect("date")
}
fn d12() -> Date {
    Date::new(2026, 12, 12).expect("date")
}

/// (ts, sym, px, rid) rows.
fn cols(rows: &[(i64, &str, f64, i64)]) -> Vec<ColumnData> {
    vec![
        ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
        ColumnData::SymbolStr(rows.iter().map(|r| Some(r.1.to_string())).collect()),
        ColumnData::Float(rows.iter().map(|r| r.2).collect()),
        ColumnData::Long(rows.iter().map(|r| r.3).collect()),
    ]
}

fn rows(rids: std::ops::Range<i64>) -> Vec<(i64, &'static str, f64, i64)> {
    // Leak-free owned rows are awkward with &str; use a fixed cycle by
    // returning rows with static syms via match on rid % 3.
    rids.map(|i| {
        let sym = match i % 3 {
            0 => "AAPL",
            1 => "MSFT",
            _ => "NVDA",
        };
        (ts(i), sym, 1.0 + i as f64, i)
    })
    .collect()
}

fn schema() -> Vec<esuyo_tsdb::ColumnDef> {
    vec![
        esuyo_tsdb::ColumnDef::new("ts", esuyo_tsdb::ColumnType::Timestamp).expect("c"),
        esuyo_tsdb::ColumnDef::new("sym", esuyo_tsdb::ColumnType::Symbol).expect("c"),
        esuyo_tsdb::ColumnDef::new("px", esuyo_tsdb::ColumnType::Float).expect("c"),
        esuyo_tsdb::ColumnDef::new("rid", esuyo_tsdb::ColumnType::Long).expect("c"),
    ]
}

fn create(seq: u64) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::CreateTable {
            name: "trades".to_string(),
            schema: schema(),
            cluster_by: None,
            primary_key: Vec::new(),
        },
    )
}

fn append(seq: u64, date: Date, start: u64, r: &[(i64, &str, f64, i64)]) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row: start,
            columns: cols(r),
        },
    )
}

fn begin(seq: u64, txid: u64) -> LogRecord {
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

fn chunk(
    seq: u64,
    txid: u64,
    date: Date,
    pl: TxPlacement,
    start: u64,
    r: &[(i64, &str, f64, i64)],
) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::TxChunk {
            txid,
            chunk_seq: 0,
            partitions: vec![TxPartitionChunk {
                date,
                placement: pl,
                start_row: start,
                columns: cols(r),
            }],
        },
    )
}

fn commit(seq: u64, txid: u64, date: Date, pl: TxPlacement, start: u64, n: u64) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::TxCommit {
            txid,
            table: "trades".to_string(),
            schema_version: 1,
            partitions: vec![TxPartitionCommit {
                date,
                placement: pl,
                start_row: start,
                row_count: n,
            }],
        },
    )
}

fn repl_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    if role == Role::Leader {
        let _ = state.set_role(Role::Leader);
    }
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open engine");
    (Arc::new(engine), state)
}

/// WAL-append then apply (the follower path), so the record survives
/// in the retained log exactly as a leader-written one would.
fn log_and_apply(engine: &Engine, state: &ReplState, rec: &LogRecord) {
    let wal = state.wal().expect("wal");
    wal.append_at(rec).expect("wal append");
    engine.apply_log_record(rec).expect("apply");
}

fn long(engine: &Engine, sql: &str) -> i64 {
    let res = engine.execute(sql).expect("query");
    let rs = res
        .as_rows()
        .unwrap_or_else(|| panic!("row result expected for {sql}"));
    match rs.rows().first().and_then(|r| r.first()) {
        Some(Value::Long(n)) => *n,
        Some(Value::Numeric(Decimal::Small { coeff, scale, .. })) => {
            (*coeff as i128 / 10i128.pow(scale.unsigned_abs()))
                .clamp(i64::MIN as i128, i64::MAX as i128) as i64
        }
        other => panic!("unexpected first cell {other:?} for {sql}"),
    }
}

/// #531: the exact-set oracle. Compares the full ordered row set
/// (`ts`, `sym`, `px`, `rid` for every row), not COUNT/SUM/MIN/MAX —
/// the aggregate form passes the compensating multiset
/// `[0,2,2,2,4]` for want `[0,1,2,3,4]` (same count 5, sum 10,
/// min 0, max 4) while losing rids 1 and 3 and triplicating rid 2.
/// Returns the first mismatch instead of panicking so the planted
/// case below can assert on it (N = rows examined).
fn check_exact_rows(
    got: &[(i64, String, f64, i64)],
    want: &[(i64, String, f64, i64)],
    case: &str,
) -> Result<(), String> {
    if got.len() != want.len() {
        return Err(format!(
            "{case}: row count {} != want {} (exact set, N={} rows examined)",
            got.len(),
            want.len(),
            got.len().min(want.len())
        ));
    }
    for (idx, (g, w)) in got.iter().zip(want.iter()).enumerate() {
        if g != w {
            return Err(format!(
                "{case}: row {idx} mismatch: got (ts={}, sym={}, px={}, rid={}), \
                 want (ts={}, sym={}, px={}, rid={}) (exact set, N={} rows examined)",
                g.0,
                g.1,
                g.2,
                g.3,
                w.0,
                w.1,
                w.2,
                w.3,
                want.len()
            ));
        }
    }
    Ok(())
}

fn expected_rows(n: i64) -> Vec<(i64, String, f64, i64)> {
    rows(0..n)
        .into_iter()
        .map(|(t, s, p, r)| (t, s.to_string(), p, r))
        .collect()
}

fn queried_rows(engine: &Engine, case: &str) -> Vec<(i64, String, f64, i64)> {
    let res = engine
        .execute("SELECT ts, sym, px, rid FROM trades ORDER BY rid ASC")
        .unwrap_or_else(|e| panic!("{case}: exact-set query failed: {e}"));
    let rs = res
        .as_rows()
        .unwrap_or_else(|| panic!("{case}: row result expected for exact-set query"));
    rs.rows()
        .iter()
        .map(|r| {
            let cell_ts = match &r[0] {
                Value::Timestamp(v) => *v,
                other => panic!("{case}: ts cell must be Timestamp, got {other:?}"),
            };
            let cell_sym = match &r[1] {
                Value::Text(s) => s.clone(),
                other => panic!("{case}: sym cell must be Text, got {other:?}"),
            };
            let cell_px = match &r[2] {
                Value::Float(v) => *v,
                Value::Long(v) => *v as f64,
                other => panic!("{case}: px cell must be Float, got {other:?}"),
            };
            let cell_rid = match &r[3] {
                Value::Long(v) => *v,
                other => panic!("{case}: rid cell must be Long, got {other:?}"),
            };
            (cell_ts, cell_sym, cell_px, cell_rid)
        })
        .collect()
}

fn assert_exact(engine: &Engine, want_count: i64, case: &str) {
    let got = queried_rows(engine, case);
    let want = expected_rows(want_count);
    if let Err(msg) = check_exact_rows(&got, &want, case) {
        panic!("{msg}");
    }
    // Distinct-rid guard, stated explicitly (#531): the full-row
    // compare above already implies it, but naming it keeps the
    // duplicate+loss failure mode readable in a failure message.
    let distinct = long(engine, "SELECT COUNT(DISTINCT rid) FROM trades");
    assert_eq!(
        distinct, want_count,
        "{case}: COUNT(DISTINCT rid) must equal COUNT(*) (exact set)"
    );
}

/// Rewind the persisted floors to `to` (CRC trailer recomputed), so
/// startup replay re-applies every record above `to` — the shape a
/// crash leaves when the durable applied watermark was clamped
/// below the open tx's BEGIN.
fn rewind_floors(root: &Path, to: u64) {
    let state_path = root.join(".repl_state");
    let text = std::fs::read_to_string(&state_path).expect("repl_state");
    let mut out = String::new();
    for line in text.lines() {
        if line.starts_with("crc=") {
            continue;
        }
        if line.starts_with("applied_seq=")
            || line.starts_with("synced_seq=")
            || line.starts_with("seal_synced_seq=")
        {
            let key = line.split('=').next().expect("key");
            out.push_str(&format!("{key}={to}\n"));
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    out.push_str(&format!(
        "crc={:08x}\n",
        esuyo_tsdb::repl::log::crc32c(out.as_bytes())
    ));
    std::fs::write(&state_path, out).expect("rewind floors");
}

fn storage_dir(part_root: &Path) -> PathBuf {
    if let Ok(text) = std::fs::read_to_string(part_root.join("CURRENT")) {
        let name = text.trim();
        if name.starts_with("gen-") {
            return part_root.join(name);
        }
    }
    part_root.to_path_buf()
}

/// Shorten the live `px` file of (date, trades) by `drop_bytes`.
fn tear_px(root: &Path, date: Date, drop_bytes: u64) {
    let part_root = root.join(date.to_string()).join("trades");
    let path = storage_dir(&part_root).join("px");
    let len = std::fs::metadata(&path).expect("px file").len();
    assert!(len > drop_bytes, "px too small to tear: {len}");
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("open px");
    f.set_len(len - drop_bytes).expect("tear px");
}

fn open_leader(root: &Path, case: &str) -> Arc<Engine> {
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    match Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    ) {
        Ok(e) => Arc::new(e),
        Err(e) => panic!("{case}: reopen/replay must not refuse a torn tail (#461): {e}"),
    }
}

fn assert_open_refuses(root: &Path, case: &str) {
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    match Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    ) {
        Err(_) => {}
        Ok(engine) => assert!(
            engine.execute("SELECT COUNT(*) FROM trades").is_err(),
            "{case}: must refuse (open or first access), but rows served"
        ),
    }
}

/// Build a tree by applying `recs` through the WAL, drop the engine,
/// tear px, rewind floors to `floor`, reopen as leader (boot replay).
fn build_torn_reopen(
    case: &str,
    recs: &[LogRecord],
    date: Date,
    tear_bytes: u64,
    floor: u64,
) -> Arc<Engine> {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, state) = repl_engine(&root, Role::Replica, case);
        for rec in recs {
            log_and_apply(&engine, &state, rec);
        }
        drop(state);
        drop(engine);
    }
    tear_px(&root, date, tear_bytes);
    rewind_floors(&root, floor);
    let engine = open_leader(&root, case);
    // Keep the tempdir alive for the caller's queries (test-only,
    // tiny tree): forget the handle instead of deleting under the
    // returned engine.
    std::mem::forget(dir);
    engine
}

#[test]
fn torn_inplace_and_newpartition_replay_recovers_exactly_acked_rows() {
    // A: InPlace start=0, tear last row of px.
    let e = build_torn_reopen(
        "inplace-start0",
        &[
            create(1),
            begin(2, 100),
            chunk(3, 100, d11(), TxPlacement::InPlace, 0, &rows(0..3)),
            commit(4, 100, d11(), TxPlacement::InPlace, 0, 3),
        ],
        d11(),
        8,
        1,
    );
    assert_exact(&e, 3, "inplace-start0 px-1row");
    drop(e);

    // B: InPlace start=2 (seed append), tear 2 rows into the tx window
    // (visible seeded between start and end).
    let e = build_torn_reopen(
        "inplace-seeded",
        &[
            create(1),
            append(2, d11(), 0, &rows(0..2)),
            begin(3, 101),
            chunk(4, 101, d11(), TxPlacement::InPlace, 2, &rows(2..5)),
            commit(5, 101, d11(), TxPlacement::InPlace, 2, 3),
        ],
        d11(),
        16,
        2,
    );
    assert_exact(&e, 5, "inplace-seeded px-2rows");
    drop(e);

    // C: NewPartition on a fresh date, tear last row of the flipped
    // live generation.
    let e = build_torn_reopen(
        "newpart",
        &[
            create(1),
            begin(2, 102),
            chunk(3, 102, d12(), TxPlacement::NewPartition, 0, &rows(0..3)),
            commit(4, 102, d12(), TxPlacement::NewPartition, 0, 3),
        ],
        d12(),
        8,
        1,
    );
    assert_exact(&e, 3, "newpart px-1row");
    drop(e);

    // D: NewPartition + later WAL append into the same date; tear
    // below the NewPartition end (later row must also survive via
    // its own replay, after the flip).
    let e = build_torn_reopen(
        "newpart-later-append",
        &[
            create(1),
            begin(2, 103),
            chunk(3, 103, d12(), TxPlacement::NewPartition, 0, &rows(0..3)),
            commit(4, 103, d12(), TxPlacement::NewPartition, 0, 3),
            append(5, d12(), 3, &rows(3..4)),
        ],
        d12(),
        16,
        1,
    );
    assert_exact(&e, 4, "newpart-later-append px-2rows");

    eprintln!("torn replay cases examined: N=4 (InPlace x2, NewPartition x2, exact acked rows)");
}

#[test]
fn torn_replay_without_chunk_source_still_refuses() {
    // E: InPlace commit in the WAL but its chunk is not (no redo
    // source for the torn tail): replay must refuse, not publish
    // the torn prefix as the committed rows.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = repl_engine(&root, Role::Replica, "inplace-nochunk");
        log_and_apply(&engine, &state, &create(1));
        log_and_apply(&engine, &state, &append(2, d11(), 0, &rows(0..2)));
        log_and_apply(&engine, &state, &begin(3, 104));
        // Chunk applied in-memory only (never WAL-appended).
        engine
            .apply_log_record(&chunk(4, 104, d11(), TxPlacement::InPlace, 2, &rows(2..5)))
            .expect("in-memory chunk");
        engine
            .apply_log_record(&commit(5, 104, d11(), TxPlacement::InPlace, 2, 3))
            .expect("in-memory commit");
        assert_exact(&engine, 5, "pre-tear inplace");
        // WAL holds create/seed/begin/commit(seq 4) — no chunk frame.
        log_and_apply(
            &engine,
            &state,
            &commit(4, 104, d11(), TxPlacement::InPlace, 2, 3),
        );
        drop(state);
        drop(engine);
        tear_px(&root, d11(), 8);
        rewind_floors(&root, 2);
        assert_open_refuses(&root, "inplace commit without chunk");
    }

    // F: NewPartition commit in the WAL but no chunk frame, live
    // generation torn: publish must refuse (staging gone, live short).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let (engine, state) = repl_engine(&root, Role::Replica, "newpart-nochunk");
        log_and_apply(&engine, &state, &create(1));
        log_and_apply(&engine, &state, &begin(2, 105));
        engine
            .apply_log_record(&chunk(
                3,
                105,
                d12(),
                TxPlacement::NewPartition,
                0,
                &rows(0..3),
            ))
            .expect("in-memory chunk");
        engine
            .apply_log_record(&commit(4, 105, d12(), TxPlacement::NewPartition, 0, 3))
            .expect("in-memory commit");
        assert_exact(&engine, 3, "pre-tear newpart");
        log_and_apply(
            &engine,
            &state,
            &commit(3, 105, d12(), TxPlacement::NewPartition, 0, 3),
        );
        drop(state);
        drop(engine);
        tear_px(&root, d12(), 8);
        rewind_floors(&root, 1);
        assert_open_refuses(&root, "newpart commit without chunk");
    }
    eprintln!("torn replay negative cases examined: N=2 (commit-without-chunk refusals)");
}

#[test]
fn newpartition_live_stream_concurrent_writer_still_refuses() {
    // Off replay the guard is unchanged: staging present beside live
    // rows on the same date is a concurrent writer — the commit must
    // refuse LogGap and the live rows must survive untouched.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = repl_engine(&root, Role::Replica, "newpart-live-guard");
    log_and_apply(&engine, &state, &create(1));
    log_and_apply(&engine, &state, &begin(2, 106));
    log_and_apply(
        &engine,
        &state,
        &chunk(3, 106, d12(), TxPlacement::NewPartition, 0, &rows(0..2)),
    );
    // A live append lands rows on the very date the NewPartition tx
    // is staging (the concurrent-writer shape the guard protects).
    log_and_apply(&engine, &state, &append(4, d12(), 0, &rows(9..10)));
    assert_eq!(
        long(&engine, "SELECT COUNT(*) FROM trades"),
        1,
        "live row only"
    );
    let err = engine.apply_log_record(&commit(5, 106, d12(), TxPlacement::NewPartition, 0, 2));
    assert!(
        matches!(err, Err(Error::LogGap(_))),
        "live NewPartition commit over concurrent live rows must LogGap, got {err:?}"
    );
    assert_eq!(
        long(&engine, "SELECT COUNT(*) FROM trades"),
        1,
        "refusal must not flip away the live row"
    );
    assert_eq!(
        long(&engine, "SELECT SUM(rid) FROM trades"),
        9,
        "live row intact"
    );
    eprintln!("live-stream guard cases examined: N=1 (NewPartition concurrent-writer refusal)");
}

/// #531 negative control: the planted compensating multiset
/// `[0,2,2,2,4]` must FAIL the exact-set oracle. The old
/// COUNT/SUM/MIN/MAX oracle passed it (count 5, sum 10, min 0,
/// max 4 — identical to want `[0,1,2,3,4]`), which is exactly the
/// duplicate+loss hole #531 names. This test first asserts the
/// four old aggregates really do match on the planted rows (so
/// the control is honest: N=1 planted multiset, distinct rids
/// 3 of 5), then asserts the new full-row checker rejects them,
/// and that it accepts the true want set.
#[test]
fn exact_oracle_rejects_planted_compensating_duplicate_and_loss_531() {
    let want = expected_rows(5);
    let base = expected_rows(5);
    // Planted: rid 2 triplicated, rids 1 and 3 lost, order by rid.
    let planted: Vec<(i64, String, f64, i64)> = vec![
        base[0].clone(),
        base[2].clone(),
        base[2].clone(),
        base[2].clone(),
        base[4].clone(),
    ];
    let rids: Vec<i64> = planted.iter().map(|r| r.3).collect();
    assert_eq!(
        rids,
        vec![0, 2, 2, 2, 4],
        "planted multiset shape (N=1 case)"
    );
    // Old oracle aggregates: all four match the want set.
    let count = planted.len() as i64;
    let sum: i64 = planted.iter().map(|r| r.3).sum();
    let min = planted.iter().map(|r| r.3).min().expect("min");
    let max = planted.iter().map(|r| r.3).max().expect("max");
    assert_eq!(
        (count, sum, min, max),
        (5, 10, 0, 4),
        "old aggregates pass the plant"
    );
    let distinct: std::collections::BTreeSet<i64> = planted.iter().map(|r| r.3).collect();
    assert_eq!(distinct.len(), 3, "planted distinct rids are 3 of 5");
    // New oracle: must reject, naming the first mismatching row.
    let err = check_exact_rows(&planted, &want, "planted-531")
        .expect_err("exact-set oracle must reject [0,2,2,2,4] for want [0,1,2,3,4]");
    assert!(
        err.contains("row 1 mismatch"),
        "rejection must name the first bad row, got: {err}"
    );
    // And it must accept the true set (no vacuous always-fail check).
    check_exact_rows(&want.clone(), &want, "planted-531-control")
        .expect("exact-set oracle must accept the true want set");
    eprintln!(
        "531 planted case examined: N=1 multiset [0,2,2,2,4], distinct=3 of 5, \
         old aggregates (5,10,0,4) all pass, exact oracle rejects: {err}"
    );
}
