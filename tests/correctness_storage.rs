//! Storage-correctness regression tests (converted from the adversarial
//! review repros): standalone torn-column recovery on open, healthy
//! stores never truncated by reopen, symbol-dictionary tail loss healed
//! by WAL replay, divergent overlapping Append rejection (including
//! across seal reordering), the missing-ts-key `.attrs` sorted-flag
//! default, WAL group-commit fsync failure propagation, and snapshot
//! flush-error propagation.

use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    Batch, ColumnData, ColumnDef, ColumnType, Database, Date, Engine, EngineOptions, Error,
    LogRecord, QueryResult, RecordKind, ReplConfig, ReplState, Value, Wal, WalConfig, WalSync,
};

fn ts(ns: i64) -> i64 {
    1_765_440_000_000_000_000 + ns
}

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    if role == Role::Leader {
        let _ = state.set_role(Role::Leader);
    }
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("open engine");
    (Arc::new(engine), state)
}

fn count(engine: &Engine, table: &str) -> i64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .expect("count")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count row {other:?}"),
        },
        other => panic!("unexpected result {other:?}"),
    }
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("query") {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}: {other:?}"),
    }
}

fn trades_schema() -> Vec<ColumnDef> {
    vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("c"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("c"),
        ColumnDef::new("px", ColumnType::Float).expect("c"),
    ]
}

fn append_record(seq: u64, start_row: u64, rows: &[(i64, &str, f64)]) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::Append {
            table: "trades".to_string(),
            date: Date::new(2026, 12, 11).expect("date"),
            start_row,
            columns: vec![
                ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
                ColumnData::SymbolStr(rows.iter().map(|r| Some(r.1.to_string())).collect()),
                ColumnData::Float(rows.iter().map(|r| r.2).collect()),
            ],
        },
    )
}

/// All files under `root` as (relative path, bytes), sorted.
fn snapshot_tree(root: &std::path::Path) -> Vec<(String, Vec<u8>)> {
    fn walk(dir: &std::path::Path, root: &std::path::Path, out: &mut Vec<(String, Vec<u8>)>) {
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .expect("read dir")
            .map(|e| e.expect("entry").path())
            .collect();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                walk(&path, root, out);
            } else {
                let rel = path
                    .strip_prefix(root)
                    .expect("strip")
                    .to_string_lossy()
                    .into_owned();
                out.push((rel, std::fs::read(&path).expect("read file")));
            }
        }
    }
    let mut out = Vec::new();
    walk(root, root, &mut out);
    out
}

// ---------------------------------------------------------------------
// T2: standalone (non-replicated) reopen must recover torn columns.
// ---------------------------------------------------------------------
#[test]
fn standalone_reopen_recovers_torn_columns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00','AAPL',1.5),('2026-12-11 10:00:01','MSFT',2.5)",
            )
            .expect("insert");
    }
    // Torn append: extra element in ts only + partial bytes in px.
    let part = root.join("2026.12.11").join("trades");
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(part.join("ts"))
            .expect("ts file");
        f.write_all(&123i64.to_le_bytes()).expect("w");
        let mut g = std::fs::OpenOptions::new()
            .append(true)
            .open(part.join("px"))
            .expect("px file");
        g.write_all(&[0xAA, 0xBB, 0xCC]).expect("w2");
    }
    let engine = Engine::open(&root).expect("standalone reopen must recover");
    assert_eq!(
        count(&engine, "trades"),
        2,
        "torn tail truncated to common prefix"
    );
    let rows = text_rows(&engine, "SELECT sym, px FROM trades ORDER BY ts");
    assert_eq!(
        rows,
        vec![
            vec![Some("AAPL".to_string()), Some("1.5".to_string())],
            vec![Some("MSFT".to_string()), Some("2.5".to_string())],
        ]
    );
    // Appends after recovery work.
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:02','NVDA',3.5)")
        .expect("insert after recovery");
    assert_eq!(count(&engine, "trades"), 3);
}

/// Recovery on open must never truncate (or otherwise rewrite) a
/// healthy store: repeated standalone reopens leave every file
/// byte-identical.
#[test]
fn healthy_store_repeated_reopens_leave_files_byte_identical() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00','AAPL',1.5),('2026-12-11 10:00:01','MSFT',2.5),\
                 ('2026-12-12 09:00:00','AAPL',3.5)",
            )
            .expect("insert");
    }
    let baseline = snapshot_tree(&root);
    assert!(!baseline.is_empty());
    for round in 1..=2 {
        {
            let engine = Engine::open(&root).expect("reopen");
            assert_eq!(count(&engine, "trades"), 3, "round {round}");
            let rows = text_rows(&engine, "SELECT sym FROM trades ORDER BY ts");
            assert_eq!(rows.len(), 3, "round {round}: {rows:?}");
        }
        let after = snapshot_tree(&root);
        assert_eq!(
            after, baseline,
            "round {round}: healthy reopen must not modify any file"
        );
    }
}

// ---------------------------------------------------------------------
// Continuation 1: a missing column file beside nonempty columns must
// fail loudly and modify NOTHING (recovery must never be the thing
// that destroys data).
// ---------------------------------------------------------------------
#[test]
fn missing_column_file_open_errors_and_modifies_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00','AAPL',1.5),('2026-12-11 10:00:01','MSFT',2.5)",
            )
            .expect("insert");
    }
    let part = root.join("2026.12.11").join("trades");
    std::fs::remove_file(part.join("px")).expect("delete px column file");
    let before = snapshot_tree(&root);
    match Engine::open(&root) {
        Err(Error::CorruptColumnFile(_)) => {}
        Err(e) => panic!("missing column file must be CorruptColumnFile, got {e:?}"),
        Ok(_) => panic!("missing column file beside nonempty columns must fail to open"),
    }
    let after = snapshot_tree(&root);
    assert_eq!(
        after, before,
        "refused recovery must leave every remaining file byte-identical"
    );
}

/// Continuation 1 (quarantine branch): truncating implausibly many
/// rows (>1M, far beyond one torn batch) still recovers to a readable
/// common row count, but the cut suffix is copied to a
/// `<col>.quarantine-*` file first instead of being deleted.
#[test]
fn implausible_truncation_quarantines_cut_bytes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00','AAPL',1.5)")
            .expect("insert");
    }
    let part = root.join("2026.12.11").join("trades");
    // Append 1_000_001 extra ts elements (dropped rows = 1_000_001 > threshold).
    let extra: Vec<i64> = (0..1_000_001i64).map(|i| 9_000_000 + i).collect();
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(part.join("ts"))
            .expect("ts file");
        for v in &extra {
            f.write_all(&v.to_le_bytes()).expect("write extra ts");
        }
    }
    let engine = Engine::open(&root).expect("reopen recovers with quarantine");
    assert_eq!(count(&engine, "trades"), 1, "truncated to common row count");
    // Quarantine file holds exactly the cut suffix bytes.
    let mut quarantined: Vec<_> = std::fs::read_dir(&part)
        .expect("read part")
        .map(|e| e.expect("entry").path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("ts.quarantine-"))
        })
        .collect();
    assert_eq!(
        quarantined.len(),
        1,
        "exactly one quarantine file expected, dir: {:?}",
        std::fs::read_dir(&part).expect("readdir").count()
    );
    let qpath = quarantined.pop().expect("quarantine path");
    let qbytes = std::fs::read(&qpath).expect("read quarantine");
    assert_eq!(
        qbytes.len(),
        extra.len() * 8,
        "quarantine holds the full suffix"
    );
    assert_eq!(
        i64::from_le_bytes(qbytes[0..8].try_into().expect("first q ts")),
        extra[0],
        "quarantine suffix starts at the cut point"
    );
    assert_eq!(
        i64::from_le_bytes(qbytes[qbytes.len() - 8..].try_into().expect("last q ts")),
        extra[extra.len() - 1],
        "quarantine suffix ends at the old EOF"
    );
    // The live column was truncated to the single common row.
    assert_eq!(
        std::fs::metadata(part.join("ts")).expect("ts meta").len(),
        8,
        "ts truncated to 1 row after quarantine"
    );
}

// ---------------------------------------------------------------------
// Continuation 2: inter-process writer lock. A second *process*
// holding `<root>/.lock` makes this open read-only: recovery skipped,
// writes refused with `Error::ReadOnly`, reads fine. A second open in
// the *same* process shares the writer lock instead.
// ---------------------------------------------------------------------
#[test]
fn held_lock_second_open_is_read_only_and_skips_recovery() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00','AAPL',1.5),('2026-12-11 10:00:01','MSFT',2.5)",
            )
            .expect("insert");
    }
    let part = root.join("2026.12.11").join("trades");
    let date = Date::new(2026, 12, 11).expect("date");

    // Simulate the other process: hold the OS writer lock ourselves.
    let lock_file = std::fs::File::create(root.join(".lock")).expect("create .lock");
    lock_file.try_lock().expect("test holds the writer lock");

    let db = Database::open(&root).expect("read-only open");
    assert!(db.is_read_only(), "locked root must open read-only");
    // Reads work.
    let table = db.table("trades").expect("table handle");
    assert_eq!(
        table.row_count(date).expect("row count"),
        2,
        "read-only open still reads"
    );
    // Writes are refused clearly (append, seal, close, recover).
    let mut wtable = db
        .create_table("trades", trades_schema())
        .expect("table handle");
    let err = wtable.append(
        date,
        Batch::new(vec![
            ColumnData::Timestamp(vec![ts(9)]),
            ColumnData::SymbolStr(vec![Some("NVDA".to_string())]),
            ColumnData::Float(vec![3.5]),
        ]),
    );
    assert!(
        matches!(err, Err(Error::ReadOnly(_))),
        "read-only append must fail with ReadOnly, got {err:?}"
    );
    let err = db.recover_partition("trades", date);
    assert!(
        matches!(err, Err(Error::ReadOnly(_))),
        "read-only recovery must fail with ReadOnly, got {err:?}"
    );
    drop(wtable);
    drop(table);
    drop(db);

    // Tear the ts column while still locked: the read-only open must
    // NOT truncate it (recovery skipped).
    let ts_len_before;
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(part.join("ts"))
            .expect("ts file");
        f.write_all(&123i64.to_le_bytes()).expect("tear ts");
        ts_len_before = std::fs::metadata(part.join("ts")).expect("meta").len();
    }
    let db2 = Database::open(&root).expect("second read-only open");
    assert!(db2.is_read_only());
    assert_eq!(
        std::fs::metadata(part.join("ts")).expect("meta2").len(),
        ts_len_before,
        "read-only open must skip recovery (torn tail untouched)"
    );
    drop(db2);

    // Release the lock: the next open is a writer and recovers.
    drop(lock_file);
    let db3 = Database::open(&root).expect("writer open after unlock");
    assert!(!db3.is_read_only(), "unlocked root must open as writer");
    let table3 = db3.table("trades").expect("table3");
    assert_eq!(
        table3.row_count(date).expect("row count after recovery"),
        2,
        "writer open recovered the torn tail"
    );
}

#[test]
fn second_open_same_process_shares_writer_lock() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let db1 = Database::open(&root).expect("db1");
    assert!(!db1.is_read_only());
    let db2 = Database::open(&root).expect("db2 same process");
    assert!(
        !db2.is_read_only(),
        "same-process second open shares the writer lock (not read-only)"
    );
    // Both drop cleanly; a fresh open after both are gone is a writer.
    drop(db2);
    drop(db1);
    let db3 = Database::open(&root).expect("db3 after drops");
    assert!(!db3.is_read_only());
}

/// Continuation 4 correctness at moderate scale: identical sealed
/// replay over a 200k-row clustered body is accepted (via per-symbol
/// slice + ts binary search), an exact-duplicate-count divergence and
/// a body/tail boundary divergence are rejected.
#[test]
fn sealed_overlap_large_body_replay_and_divergence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Replica, "r-sealed-big");
    let date = Date::new(2026, 12, 11).expect("date");
    engine
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: trades_schema(),
                cluster_by: Some("sym".to_string()),
            },
        ))
        .expect("create clustered");
    const N: usize = 200_000;
    let mut ts_col = Vec::with_capacity(N);
    let mut sym_col = Vec::with_capacity(N);
    let mut px_col = Vec::with_capacity(N);
    for i in 0..N {
        ts_col.push(ts(i as i64));
        sym_col.push(Some(format!("SYM{:04}", i % 500)));
        px_col.push(i as f64);
    }
    let body_record = LogRecord::new(
        2,
        1,
        RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row: 0,
            columns: vec![
                ColumnData::Timestamp(ts_col.clone()),
                ColumnData::SymbolStr(sym_col.clone()),
                ColumnData::Float(px_col.clone()),
            ],
        },
    );
    engine.apply_log_record(&body_record).expect("append body");
    engine
        .apply_log_record(&LogRecord::new(
            3,
            1,
            RecordKind::SealPartition {
                table: "trades".to_string(),
                date,
            },
        ))
        .expect("seal");
    assert_eq!(count(&engine, "trades"), N as i64);

    // Identical full replay of the pre-seal Append: accepted, no dup rows.
    let replay = LogRecord::new(4, 1, body_record.kind.clone());
    engine
        .apply_log_record(&replay)
        .expect("sealed identical replay");
    assert_eq!(count(&engine, "trades"), N as i64);
    assert_eq!(state.applied_seq(), 4);

    // One px value changed deep in the body: rejected (ts-run multiset).
    let mut bad_px = px_col.clone();
    bad_px[N / 2] += 1.0;
    let divergent = LogRecord::new(
        5,
        1,
        RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row: 0,
            columns: vec![
                ColumnData::Timestamp(ts_col.clone()),
                ColumnData::SymbolStr(sym_col.clone()),
                ColumnData::Float(bad_px),
            ],
        },
    );
    let err = engine.apply_log_record(&divergent);
    assert!(
        matches!(err, Err(Error::CorruptLog(_))),
        "sealed divergent replay must be CorruptLog, got {err:?}"
    );
    assert_eq!(state.applied_seq(), 4);
    assert_eq!(count(&engine, "trades"), N as i64);

    // Duplicate-count divergence: repeat one stored row twice in the
    // record where its twin appears once... construct a 2-row overlap
    // at start_row 0 claiming the same first row twice.
    let dup = LogRecord::new(
        6,
        1,
        RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row: 0,
            columns: vec![
                ColumnData::Timestamp(vec![ts_col[0], ts_col[0]]),
                ColumnData::SymbolStr(vec![sym_col[0].clone(), sym_col[0].clone()]),
                ColumnData::Float(vec![px_col[0], px_col[0]]),
            ],
        },
    );
    let err = engine.apply_log_record(&dup);
    assert!(
        matches!(err, Err(Error::CorruptLog(_))),
        "duplicate-count divergence must be CorruptLog, got {err:?}"
    );
    assert_eq!(state.applied_seq(), 4);

    // Post-seal tail append, then a boundary-spanning overlap
    // (last body row + tail row): identical accepted, divergent tail
    // rejected.
    engine
        .apply_log_record(&LogRecord::new(
            7,
            1,
            RecordKind::Append {
                table: "trades".to_string(),
                date,
                start_row: N as u64,
                columns: vec![
                    ColumnData::Timestamp(vec![ts(N as i64)]),
                    ColumnData::SymbolStr(vec![Some("SYM0000".to_string())]),
                    ColumnData::Float(vec![N as f64]),
                ],
            },
        ))
        .expect("tail append");
    let spanning_ok = LogRecord::new(
        8,
        1,
        RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row: (N - 1) as u64,
            columns: vec![
                ColumnData::Timestamp(vec![ts_col[N - 1], ts(N as i64)]),
                ColumnData::SymbolStr(vec![sym_col[N - 1].clone(), Some("SYM0000".to_string())]),
                ColumnData::Float(vec![px_col[N - 1], N as f64]),
            ],
        },
    );
    engine
        .apply_log_record(&spanning_ok)
        .expect("boundary-spanning identical overlap");
    assert_eq!(state.applied_seq(), 8);

    let spanning_bad = LogRecord::new(
        9,
        1,
        RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row: (N - 1) as u64,
            columns: vec![
                ColumnData::Timestamp(vec![ts_col[N - 1], ts(N as i64)]),
                ColumnData::SymbolStr(vec![sym_col[N - 1].clone(), Some("SYM0000".to_string())]),
                ColumnData::Float(vec![px_col[N - 1], -1.0]),
            ],
        },
    );
    let err = engine.apply_log_record(&spanning_bad);
    assert!(
        matches!(err, Err(Error::CorruptLog(_))),
        "boundary-spanning divergent tail must be CorruptLog, got {err:?}"
    );
    assert_eq!(state.applied_seq(), 8);
    assert_eq!(count(&engine, "trades"), N as i64 + 1);
}

// ---------------------------------------------------------------------
// T3: symbol-dictionary tail loss must be healed by WAL replay.
// ---------------------------------------------------------------------
#[test]
fn repl_dict_tail_loss_healed_by_replay() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, _state) = repl_engine(&root, Role::Leader, "leader-dict");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00','AAPL',1.0)")
            .expect("insert1");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:01','NVDA',2.0)")
            .expect("insert2");
        let rows = text_rows(&engine, "SELECT sym FROM trades ORDER BY ts");
        assert_eq!(
            rows[1][0].as_deref(),
            Some("NVDA"),
            "pre-crash sanity: {rows:?}"
        );
    }
    // Power-loss window: dictionary tail (NVDA) never persisted.
    let sym_path = root.join("sym");
    let content = std::fs::read_to_string(&sym_path).expect("read sym");
    let keep = content.find("NVDA").expect("NVDA line");
    std::fs::write(&sym_path, &content[..keep]).expect("truncate sym");

    let (engine2, _s2) = repl_engine(&root, Role::Leader, "leader-dict");
    let rows = text_rows(&engine2, "SELECT sym, px FROM trades ORDER BY ts");
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[1][0].as_deref(),
        Some("NVDA"),
        "WAL replay must re-intern symbols whose dictionary tail was lost: {rows:?}"
    );
    // The healed dictionary is durable on disk again.
    let healed = std::fs::read_to_string(&sym_path).expect("read healed sym");
    assert!(
        healed.contains("NVDA"),
        "healed sym file must contain NVDA: {healed:?}"
    );
}

/// Multi-symbol tail loss: several dictionary entries lost after the
/// column files were durable must all be re-interned at their original
/// indexes by in-order replay.
#[test]
fn repl_dict_multi_symbol_tail_loss_healed_in_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let syms = ["AAPL", "MSFT", "NVDA", "GOOG"];
    {
        let (engine, _state) = repl_engine(&root, Role::Leader, "leader-dict-multi");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        for (i, s) in syms.iter().enumerate() {
            engine
                .execute(&format!(
                    "INSERT INTO trades VALUES ('2026-12-11 10:00:0{i}','{s}',{}.0)",
                    i + 1
                ))
                .expect("insert");
        }
    }
    // Keep only the first dictionary entry (AAPL); MSFT/NVDA/GOOG lost.
    let sym_path = root.join("sym");
    let content = std::fs::read_to_string(&sym_path).expect("read sym");
    let keep = content.find("MSFT").expect("MSFT line");
    std::fs::write(&sym_path, &content[..keep]).expect("truncate sym");

    let (engine2, _s2) = repl_engine(&root, Role::Leader, "leader-dict-multi");
    let rows = text_rows(&engine2, "SELECT sym FROM trades ORDER BY ts");
    let got: Vec<Option<&str>> = rows.iter().map(|r| r[0].as_deref()).collect();
    assert_eq!(
        got,
        syms.iter().map(|&s| Some(s)).collect::<Vec<_>>(),
        "all lost symbols must be healed at their original positions"
    );
    let healed = std::fs::read_to_string(&sym_path).expect("read healed sym");
    for s in syms {
        assert!(
            healed.contains(s),
            "healed sym file must contain {s}: {healed:?}"
        );
    }
}

// ---------------------------------------------------------------------
// T3b: overlapping Append verification.
// ---------------------------------------------------------------------
#[test]
fn divergent_overlap_rejected_identical_overlap_ok() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Replica, "r-div");
    engine
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: trades_schema(),
                cluster_by: None,
            },
        ))
        .expect("create");
    engine
        .apply_log_record(&append_record(
            2,
            0,
            &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)],
        ))
        .expect("append A");
    assert_eq!(state.applied_seq(), 2);

    // Identical full overlap: idempotent skip, seq advances.
    engine
        .apply_log_record(&append_record(
            3,
            0,
            &[(ts(0), "AAPL", 1.0), (ts(1), "MSFT", 2.0)],
        ))
        .expect("identical overlap");
    assert_eq!(count(&engine, "trades"), 2);
    assert_eq!(state.applied_seq(), 3);

    // Divergent overlap (symbol + px): must fail loudly, seq frozen,
    // stored rows unchanged, divergent tail row NOT appended.
    let before = text_rows(&engine, "SELECT sym, px FROM trades ORDER BY ts");
    let err = engine.apply_log_record(&append_record(
        4,
        0,
        &[
            (ts(0), "GOOG", 9.0),
            (ts(1), "MSFT", 2.0),
            (ts(2), "AAPL", 3.0),
        ],
    ));
    assert!(
        matches!(err, Err(Error::CorruptLog(_))),
        "divergent overlap must be CorruptLog, got {err:?}"
    );
    assert_eq!(
        state.applied_seq(),
        3,
        "applied_seq must not advance on divergence"
    );
    assert_eq!(
        text_rows(&engine, "SELECT sym, px FROM trades ORDER BY ts"),
        before
    );
    assert_eq!(
        count(&engine, "trades"),
        2,
        "divergent tail must not be appended"
    );

    // Divergent px only (same symbol/ts): still rejected.
    let err = engine.apply_log_record(&append_record(5, 0, &[(ts(0), "AAPL", 7.0)]));
    assert!(
        matches!(err, Err(Error::CorruptLog(_))),
        "px-only divergence must be CorruptLog, got {err:?}"
    );
    assert_eq!(state.applied_seq(), 3);

    // Partial overlap, identical prefix + genuine tail: tail appended.
    engine
        .apply_log_record(&append_record(
            6,
            1,
            &[(ts(1), "MSFT", 2.0), (ts(2), "AAPL", 3.0)],
        ))
        .expect("partial identical overlap");
    assert_eq!(count(&engine, "trades"), 3);
    assert_eq!(state.applied_seq(), 6);

    // Partial overlap, divergent prefix: rejected, tail not appended.
    let err = engine.apply_log_record(&append_record(
        7,
        2,
        &[(ts(2), "AAPL", 99.0), (ts(3), "MSFT", 4.0)],
    ));
    assert!(
        matches!(err, Err(Error::CorruptLog(_))),
        "partial divergent overlap must be CorruptLog, got {err:?}"
    );
    assert_eq!(state.applied_seq(), 6);
    assert_eq!(
        count(&engine, "trades"),
        3,
        "divergent partial tail must not append"
    );
}

/// After a seal has physically reordered the body, legitimate replay
/// of the pre-seal Append must still succeed (multiset containment),
/// a sealed divergent record must fail, and post-seal tail records
/// keep positional verification.
#[test]
fn sealed_overlap_verification_across_reordering() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Replica, "r-sealed");
    let date = Date::new(2026, 12, 11).expect("date");
    engine
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: trades_schema(),
                cluster_by: Some("sym".to_string()),
            },
        ))
        .expect("create clustered");
    let body = [
        (ts(2), "BBBB", 2.0),
        (ts(1), "AAPL", 1.0),
        (ts(4), "BBBB", 4.0),
        (ts(3), "AAPL", 3.0),
    ];
    engine
        .apply_log_record(&append_record(2, 0, &body))
        .expect("append body");
    engine
        .apply_log_record(&LogRecord::new(
            3,
            1,
            RecordKind::SealPartition {
                table: "trades".to_string(),
                date,
            },
        ))
        .expect("seal");
    assert_eq!(count(&engine, "trades"), 4);

    // Legitimate replay of the pre-seal Append (rows now reordered
    // by the seal): positional comparison would false-positive, the
    // multiset check must accept it.
    engine
        .apply_log_record(&append_record(4, 0, &body))
        .expect("legitimate sealed replay");
    assert_eq!(count(&engine, "trades"), 4);
    assert_eq!(state.applied_seq(), 4);

    // Divergent record into the sealed body: a row that is not in the
    // stored multiset must fail.
    let err = engine.apply_log_record(&append_record(5, 0, &[(ts(1), "AAPL", 99.0)]));
    assert!(
        matches!(err, Err(Error::CorruptLog(_))),
        "sealed divergent overlap must be CorruptLog, got {err:?}"
    );
    assert_eq!(state.applied_seq(), 4);
    assert_eq!(count(&engine, "trades"), 4);

    // Post-seal tail append at body_rows, then a divergent tail
    // overlap (positional again past the body): rejected.
    engine
        .apply_log_record(&append_record(6, 4, &[(ts(5), "AAPL", 5.0)]))
        .expect("post-seal tail append");
    assert_eq!(count(&engine, "trades"), 5);
    let err = engine.apply_log_record(&append_record(
        7,
        4,
        &[(ts(5), "AAPL", 55.0), (ts(6), "MSFT", 6.0)],
    ));
    assert!(
        matches!(err, Err(Error::CorruptLog(_))),
        "post-seal tail divergence must be CorruptLog, got {err:?}"
    );
    assert_eq!(state.applied_seq(), 6);
    assert_eq!(
        count(&engine, "trades"),
        5,
        "divergent tail row must not append"
    );
}

// ---------------------------------------------------------------------
// Suspected: `.attrs` without the ts key must not default to sorted.
// ---------------------------------------------------------------------
#[test]
fn attrs_missing_ts_key_does_not_persist_sorted_true() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let date = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("sym"),
        ColumnDef::new("px", ColumnType::Float).expect("px"),
        ColumnDef::new("n", ColumnType::Long).expect("n"),
    ];
    let db = Database::open(&root).expect("db");
    let mut table = db.create_table("trades", schema).expect("table");
    table
        .append(
            date,
            Batch::new(vec![
                ColumnData::Timestamp(vec![300, 100, 200]),
                ColumnData::SymbolStr(vec![
                    Some("AAPL".into()),
                    Some("MSFT".into()),
                    Some("AAPL".into()),
                ]),
                ColumnData::Float(vec![3.0, 1.0, 2.0]),
                ColumnData::Long(vec![3, 1, 2]),
            ]),
        )
        .expect("append unsorted");
    table.flush().expect("flush");
    // Drop the writer (without closing) so the next append re-inits
    // sorted state from disk, then craft an `.attrs` lacking the ts key.
    table.recover_partition(date).expect("recover drops writer");
    let part_dir = root.join(date.to_string()).join("trades");
    std::fs::write(part_dir.join(".attrs"), "sorted px 1\n").expect("craft attrs");
    // Append a row past the stored last ts: a wrong `sorted=true`
    // default would survive this append untouched.
    table
        .append(
            date,
            Batch::new(vec![
                ColumnData::Timestamp(vec![250]),
                ColumnData::SymbolStr(vec![Some("MSFT".into())]),
                ColumnData::Float(vec![2.5]),
                ColumnData::Long(vec![4]),
            ]),
        )
        .expect("append after crafted attrs");
    table.flush().expect("flush2");
    table.close_partition(date).expect("close");
    let attrs = std::fs::read_to_string(part_dir.join(".attrs")).expect("read attrs");
    assert!(
        attrs.contains("sorted ts 0"),
        "close must persist sorted=false for the unsorted column, got {attrs:?}"
    );
    drop(table);
    drop(db);

    // End-to-end: reopen and find every row (range pruning must not
    // binary-search this unsorted column).
    let engine = Engine::open(&root).expect("reopen");
    let rows = text_rows(&engine, "SELECT n FROM trades ORDER BY n");
    assert_eq!(
        rows,
        vec![
            vec![Some("1".to_string())],
            vec![Some("2".to_string())],
            vec![Some("3".to_string())],
            vec![Some("4".to_string())],
        ]
    );
    let ranged = text_rows(
        &engine,
        "SELECT n FROM trades WHERE ts >= '1970-01-01 00:00:00' ORDER BY n",
    );
    assert_eq!(ranged.len(), 4, "range query must see all rows: {ranged:?}");
}

// ---------------------------------------------------------------------
// Suspected: WAL group-commit flusher must fail committers loudly.
// ---------------------------------------------------------------------
#[cfg(feature = "fault-inject")]
#[test]
fn wal_append_fails_loudly_under_fsync_fault() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Wal::open(
        dir.path().join("wal"),
        WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        },
    )
    .expect("wal open");
    wal.set_fault_fsync(true);
    let err = wal.append(RecordKind::Noop, 1);
    assert!(
        err.is_err(),
        "append under fsync fault must fail, got {err:?}"
    );
    assert_eq!(
        wal.synced_seq(),
        0,
        "synced_seq must not advance past a failed fsync"
    );
    wal.set_fault_fsync(false);
    let rec = wal
        .append(RecordKind::Noop, 1)
        .expect("append after disarm");
    assert!(
        wal.synced_seq() >= rec.seq,
        "synced_seq must catch up after disarm (synced={}, seq={})",
        wal.synced_seq(),
        rec.seq
    );
}

// ---------------------------------------------------------------------
// Suspected: create_snapshot must propagate flush/sync errors.
// ---------------------------------------------------------------------
#[cfg(feature = "fault-inject")]
#[test]
fn create_snapshot_propagates_wal_sync_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("node");
    let (engine, state) = repl_engine(&root, Role::Leader, "snap-fault");
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    engine
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00','AAPL',1.0)")
        .expect("insert");
    let wal = state.wal().expect("wal");
    wal.set_fault_fsync(true);
    let snap_dir = dir.path().join("snap");
    let err = esuyo_tsdb::repl::snapshot::create_snapshot(&engine, &state, &snap_dir);
    assert!(
        err.is_err(),
        "snapshot under WAL fsync fault must fail loudly, got {err:?}"
    );
    wal.set_fault_fsync(false);
    esuyo_tsdb::repl::snapshot::create_snapshot(&engine, &state, &snap_dir)
        .expect("snapshot after disarm");
}
