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

/// Serialize this file's tests. `server_refuses_...` forks child
/// processes (lock-holder test binary, `esuyo-server`); between
/// fork and exec the child briefly shares this process's open file
/// descriptions, so a concurrently running test that drops and
/// re-opens a database on the same root can see its `<root>/.lock`
/// `try_lock` fail (`WouldBlock`) against the still-shared locked
/// description and open read-only. Serializing the file removes
/// that fork-window race deterministically.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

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
            } else if path.file_name().is_some_and(|n| n != ".lock") {
                // `.lock` is excluded: it holds no data, and reading a
                // locked file fails on Windows (mandatory locks).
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
    let _serial = serial();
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
    let _serial = serial();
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
// Continuation 1: a missing column file beside nonempty columns
// makes recovery SKIP that partition and modify NOTHING (recovery
// must never be the thing that destroys data), while the rest of
// the database opens normally.
// ---------------------------------------------------------------------
#[test]
fn missing_column_file_partition_skipped_others_open() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let good_date = Date::new(2026, 12, 11).expect("date");
    let bad_date = Date::new(2026, 12, 12).expect("date");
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
            .expect("insert good");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12 09:00:00','NVDA',3.5)")
            .expect("insert bad");
    }
    let bad_part = root.join("2026.12.12").join("trades");
    std::fs::remove_file(bad_part.join("px")).expect("delete px column file");
    let before = snapshot_tree(&root);

    // The whole database still opens.
    let db = Database::open(&root).expect("open must skip the damaged partition");
    let after = snapshot_tree(&root);
    assert_eq!(
        after, before,
        "skipped recovery must leave every remaining file byte-identical"
    );
    // The report names the skipped partition with its error.
    let reports = db.recover_all().expect("recover_all must not fail overall");
    assert!(
        reports
            .iter()
            .any(|r| r.path == bad_part && r.skipped_error.is_some()),
        "skipped partition must be reported: {reports:?}"
    );
    assert!(
        reports
            .iter()
            .all(|r| r.path == bad_part || r.skipped_error.is_none()),
        "healthy partition must not be skipped: {reports:?}"
    );
    // Access to the damaged partition surfaces the error...
    let table = db.table("trades").expect("table handle");
    let bad = table.partition(bad_date).expect("partition handle");
    assert!(
        matches!(bad.row_count(), Err(Error::CorruptColumnFile(_))),
        "damaged partition access must surface CorruptColumnFile"
    );
    drop(bad);
    // ...while the healthy partition reads normally.
    let good = table.partition(good_date).expect("good partition");
    assert_eq!(good.row_count().expect("good rows"), 2);
}

/// Continuation 1 (quarantine branch): truncating implausibly many
/// rows (>1M, far beyond one torn batch) still recovers to a readable
/// common row count, but the cut suffix is copied to a
/// `<col>.quarantine-*` file first instead of being deleted.
#[test]
fn implausible_truncation_quarantines_cut_bytes() {
    let _serial = serial();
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
    let _serial = serial();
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
    let _serial = serial();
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
    let _serial = serial();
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
                primary_key: Vec::new(),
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
                target_rows: None,
                expected_epoch: None,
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
    let _serial = serial();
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
    let content = std::fs::read(&sym_path).expect("read sym");
    let keep = content
        .windows(b"NVDA".len())
        .position(|w| w == b"NVDA")
        .expect("NVDA entry");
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
    let healed = std::fs::read(&sym_path).expect("read healed sym");
    assert!(
        healed.windows(4).any(|w| w == b"NVDA"),
        "healed sym file must contain NVDA"
    );
}

/// Multi-symbol tail loss: several dictionary entries lost after the
/// column files were durable must all be re-interned at their original
/// indexes by in-order replay.
#[test]
fn repl_dict_multi_symbol_tail_loss_healed_in_order() {
    let _serial = serial();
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
    let content = std::fs::read(&sym_path).expect("read sym");
    let keep = content
        .windows(b"MSFT".len())
        .position(|w| w == b"MSFT")
        .expect("MSFT entry");
    std::fs::write(&sym_path, &content[..keep]).expect("truncate sym");

    let (engine2, _s2) = repl_engine(&root, Role::Leader, "leader-dict-multi");
    let rows = text_rows(&engine2, "SELECT sym FROM trades ORDER BY ts");
    let got: Vec<Option<&str>> = rows.iter().map(|r| r[0].as_deref()).collect();
    assert_eq!(
        got,
        syms.iter().map(|&s| Some(s)).collect::<Vec<_>>(),
        "all lost symbols must be healed at their original positions"
    );
    let healed = std::fs::read(&sym_path).expect("read healed sym");
    for s in syms {
        assert!(
            healed.windows(s.len()).any(|w| w == s.as_bytes()),
            "healed sym file must contain {s}"
        );
    }
}

// ---------------------------------------------------------------------
// T3b: overlapping Append verification.
// ---------------------------------------------------------------------
#[test]
fn divergent_overlap_rejected_identical_overlap_ok() {
    let _serial = serial();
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
                primary_key: Vec::new(),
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
    let _serial = serial();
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
                primary_key: Vec::new(),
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
                target_rows: None,
                expected_epoch: None,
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

/// Regression (#224): a background seal publish landing BETWEEN
/// the sealed probe and the stored-row reads of an overlapping
/// replay must not false-diverge it. Deterministic, no sleeps for
/// correctness: the bg seal is parked at fault point 3 (just
/// before publish), the replay thread parks mid-verification
/// after its probe (fault hook), the publish is then released and
/// settles while the replay is parked, and only then does the
/// replay resume. The two-snapshot verification this replaces
/// fails here deterministically (pre-seal probe `None` against
/// post-seal reordered rows -> CorruptLog); the single pinned
/// snapshot verifies against the generation it probed, and a
/// genuinely divergent record is still rejected after the publish.
#[test]
fn sealed_overlap_verify_publish_between_probe_and_read() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = repl_engine(&root, Role::Replica, "r-sealed-pause");
    let date = Date::new(2026, 12, 11).expect("date");
    engine
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: trades_schema(),
                cluster_by: Some("sym".to_string()),
                primary_key: Vec::new(),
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
    // Park the background seal just before its publish, then apply
    // the SealPartition record that schedules it. The worker must
    // reach the park before the replay thread starts, so the
    // publish cannot land early by timing.
    esuyo_tsdb::bg_seal::set_pause_for_root(3, Some(&root));
    engine
        .apply_log_record(&LogRecord::new(
            3,
            1,
            RecordKind::SealPartition {
                table: "trades".to_string(),
                date,
                target_rows: None,
                expected_epoch: None,
            },
        ))
        .expect("seal");
    assert!(
        esuyo_tsdb::bg_seal::wait_pause(3, std::time::Duration::from_secs(30)),
        "bg seal never reached the pre-publish pause"
    );
    // Replay the pre-seal Append on a second thread; park it right
    // after its sealed probe (fault hook), with the publish still
    // parked. Its snapshot/probe therefore see the unsealed order.
    esuyo_tsdb::repl::apply::arm_overlap_verify_pause();
    let engine2 = Arc::clone(&engine);
    let replay = std::thread::spawn(move || engine2.apply_log_record(&append_record(4, 0, &body)));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !esuyo_tsdb::repl::apply::overlap_verify_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "replay never reached the mid-verify pause"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    // Land the publish while verification is parked mid-flight.
    esuyo_tsdb::bg_seal::release_pause();
    let part_root = root.join(date.to_string()).join("trades");
    assert!(
        esuyo_tsdb::bg_seal::wait_for_seal(&part_root, date, std::time::Duration::from_secs(30)),
        "seal publish never settled"
    );
    esuyo_tsdb::repl::apply::release_overlap_verify_pause();
    replay
        .join()
        .expect("replay thread")
        .expect("legitimate replay across a mid-verify seal publish");
    assert_eq!(count(&engine, "trades"), 4);
    assert_eq!(state.applied_seq(), 4);

    // The publish really landed and divergence is still loud: a
    // row outside the sealed body multiset is rejected.
    let err = engine.apply_log_record(&append_record(5, 0, &[(ts(1), "AAPL", 99.0)]));
    assert!(
        matches!(err, Err(Error::CorruptLog(_))),
        "sealed divergent overlap must be CorruptLog, got {err:?}"
    );
    assert_eq!(state.applied_seq(), 4);
    assert_eq!(count(&engine, "trades"), 4);
}

// ---------------------------------------------------------------------
// Suspected: `.attrs` without the ts key must not default to sorted.
// ---------------------------------------------------------------------
#[test]
fn attrs_missing_ts_key_does_not_persist_sorted_true() {
    let _serial = serial();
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
    let _serial = serial();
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
    let _serial = serial();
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

// ---------------------------------------------------------------------
// Skip-on-open per damage kind: bad `.schema`, unreadable schema
// file. (Missing column file: `missing_column_file_partition_
// skipped_others_open` above.)
// ---------------------------------------------------------------------
#[test]
fn bad_schema_partition_skipped_others_open() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let good_date = Date::new(2026, 12, 11).expect("date");
    let bad_date = Date::new(2026, 12, 10).expect("earlier bad date");
    {
        let engine = Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00','AAPL',1.5)")
            .expect("insert good");
    }
    // Bad partition sorts BEFORE the good one; discovery must skip
    // its garbage schema and still find the table.
    let bad_part = root.join("2026.12.10").join("trades");
    std::fs::create_dir_all(&bad_part).expect("bad part dir");
    std::fs::write(bad_part.join(".schema"), "not-a-schema-line\n").expect("bad schema");
    std::fs::write(bad_part.join("ts"), [0u8; 8]).expect("bad ts");
    let before = snapshot_tree(&bad_part);

    let db = Database::open(&root).expect("open must skip the bad-schema partition");
    assert_eq!(
        snapshot_tree(&bad_part),
        before,
        "skipped partition must be left byte-for-byte untouched"
    );
    let reports = db.recover_all().expect("recover_all must not fail overall");
    assert!(
        reports
            .iter()
            .any(|r| r.path == bad_part && r.skipped_error.is_some()),
        "bad-schema partition must be reported skipped: {reports:?}"
    );
    // Table discovery skips the bad (earlier) partition and finds the good one.
    let table = db.table("trades").expect("table via good partition");
    assert_eq!(table.schema().len(), 3);
    // Access to the damaged partition surfaces the schema error...
    match table.partition(bad_date) {
        Err(Error::InvalidSchemaFile(_)) => {}
        other => panic!(
            "bad-schema partition access must be InvalidSchemaFile, got {:?}",
            other.map(|_| "Ok(partition)")
        ),
    }
    // ...while the healthy partition reads normally.
    assert_eq!(
        table
            .partition(good_date)
            .expect("good")
            .row_count()
            .expect("rows"),
        1
    );
    // An engine also opens (discovery does not fail the whole database).
    drop(table);
    drop(db);
    let engine = Engine::open(&root).expect("engine open skips bad partition");
    assert!(engine.is_on_disk());
}

#[cfg(unix)]
#[test]
fn unreadable_schema_partition_skipped_others_open() {
    let _serial = serial();
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let good_date = Date::new(2026, 12, 11).expect("date");
    let bad_date = Date::new(2026, 12, 12).expect("date");
    {
        let engine = Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00','AAPL',1.5)")
            .expect("insert good");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-12 09:00:00','NVDA',2.5)")
            .expect("insert bad");
    }
    let bad_part = root.join("2026.12.12").join("trades");
    let schema_path = bad_part.join(".schema");
    std::fs::set_permissions(&schema_path, std::fs::Permissions::from_mode(0o000))
        .expect("chmod 000 schema");

    let db = Database::open(&root).expect("open must skip the unreadable partition");
    let reports = db.recover_all().expect("recover_all must not fail overall");
    assert!(
        reports
            .iter()
            .any(|r| r.path == bad_part && r.skipped_error.is_some()),
        "unreadable-schema partition must be reported skipped: {reports:?}"
    );
    let table = db.table("trades").expect("table via good partition");
    assert!(
        table.partition(bad_date).is_err(),
        "unreadable partition access must surface an error"
    );
    assert_eq!(
        table
            .partition(good_date)
            .expect("good")
            .row_count()
            .expect("rows"),
        1,
        "healthy partition still reads"
    );
    drop(table);
    drop(db);
    std::fs::set_permissions(&schema_path, std::fs::Permissions::from_mode(0o644))
        .expect("restore schema perms");
}

/// Replicated startup decision (#472, superseding the earlier
/// refuse-the-open policy): WAL replay crossing a skipped (damaged)
/// partition skips that partition's records loudly and advances
/// `applied_seq` past them, so the engine OPENS deterministically;
/// the damaged partition refuses every read/write and healthy
/// tables work. (Before #472 this test asserted the open itself
/// failed with `CorruptColumnFile`.)
#[test]
fn repl_replay_into_skipped_partition_opens_and_refuses() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("node");
    {
        let (engine, _state) = repl_engine(&root, Role::Leader, "r-skip-replay");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00','AAPL',1.5)")
            .expect("insert (WAL-logged)");
        // applied_seq is persisted lazily, so reopening replays the
        // WAL records into the (now damaged) partition.
    }
    let part = root.join("2026.12.11").join("trades");
    std::fs::remove_file(part.join("px")).expect("damage: remove px column");

    let rcfg = ReplConfig {
        node_id: "r-skip-replay".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.clone(), rcfg).expect("repl state");
    let opts = EngineOptions {
        replication: Some(state),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(&root, opts)
        .expect("replicated open must succeed despite replay into the damaged partition");
    // The damaged partition refuses reads and writes loudly.
    assert!(
        engine.execute("SELECT COUNT(*) FROM trades").is_err(),
        "damaged partition read must refuse, not serve partial rows"
    );
    assert!(
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 11:00:00','MSFT',2.5)")
            .is_err(),
        "damaged partition write must refuse"
    );
    // Healthy tables in the same engine work.
    engine
        .execute("CREATE TABLE good (ts TIMESTAMP, px DOUBLE)")
        .expect("healthy create");
    engine
        .execute("INSERT INTO good VALUES ('2026-12-11 11:00:00', 2.5)")
        .expect("healthy insert");
    let cnt = engine
        .execute("SELECT COUNT(*) FROM good")
        .expect("healthy read");
    assert!(format!("{cnt:?}").contains('1'), "healthy count: {cnt:?}");
}

// ---------------------------------------------------------------------
// Server startup: refuse (non-zero exit, clear message) when a real
// second process holds the data-directory writer lock. The holder
// is this test binary re-exec'd as a child that opens the database
// (taking the OS lock) and sleeps; the parent then launches the
// real `esuyo-server` binary at the same data dir.
// ---------------------------------------------------------------------
#[test]
fn lock_holder_child_process() {
    let _serial = serial();
    let Some(dir) = std::env::var_os("ESUYO_LOCK_HOLDER_DIR") else {
        return; // not the child invocation: nothing to do
    };
    let root = std::path::PathBuf::from(dir);
    let db = Database::open(&root).expect("holder child open");
    assert!(
        !db.is_read_only(),
        "holder child must hold the writer lock (not read-only)"
    );
    std::fs::write(root.join("holder.ready"), "ready").expect("ready marker");
    loop {
        std::thread::sleep(std::time::Duration::from_secs(60));
    }
}

#[test]
fn server_refuses_start_when_data_dir_locked_by_other_process() {
    let _serial = serial();
    use std::process::{Command, Stdio};
    if std::env::var_os("ESUYO_LOCK_HOLDER_DIR").is_some() {
        return; // child invocation of the holder test, not the parent
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("store");
    std::fs::create_dir_all(&root).expect("store dir");

    // Real second process holding the writer lock.
    let mut holder = Command::new(std::env::current_exe().expect("current exe"))
        .args(["lock_holder_child_process", "--exact", "--nocapture"])
        .env("ESUYO_LOCK_HOLDER_DIR", &root)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn lock holder child");
    let ready = root.join("holder.ready");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !ready.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "lock holder child did not become ready"
        );
        assert!(
            holder.try_wait().expect("holder poll").is_none(),
            "lock holder child exited early"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    // Launch the real server at the locked data dir.
    let mut server = Command::new(env!("CARGO_BIN_EXE_esuyo-server"))
        .args(["--data-dir", root.to_str().expect("root path")])
        .args(["--listen", "127.0.0.1:0"])
        .args(["--auth", "trust"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn esuyo-server");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        if server.try_wait().expect("server poll").is_some() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "esuyo-server did not refuse the locked data dir (still running)"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let output = server.wait_with_output().expect("server output");
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    let _ = holder.kill();
    let _ = holder.wait();

    assert!(
        !output.status.success(),
        "server must exit non-zero on a locked data dir; stderr: {stderr}"
    );
    assert!(
        stderr.contains("refusing to start") && stderr.contains("locked by another process"),
        "server refusal must be clear; stderr: {stderr}"
    );
    // With the holder gone the lock is free again: a writer open works.
    let db = Database::open(&root).expect("open after holder exit");
    assert!(!db.is_read_only(), "lock released with the holder process");
}

// ---------------------------------------------------------------------
// Independent-review regressions (findings 1, 3, 6, 10) + differential.
// ---------------------------------------------------------------------

/// Format an offset in seconds from 2026-01-01 00:00:00 as a timestamp
/// literal for the single-day partition used below.
fn fmt_ts(offset_secs: i64) -> String {
    format!(
        "2026-01-01 {:02}:{:02}:{:02}",
        (offset_secs / 3600) % 24,
        (offset_secs / 60) % 60,
        offset_secs % 60
    )
}

/// Finding 1: recovery flipped a sealed partition's `sorted` flag back
/// to true despite an out-of-order tail appended after the seal, so
/// ts-range queries silently missed the tail row after restart.
#[test]
fn sealed_tail_recovery_sorted_flip() {
    let _serial = serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Engine::open(&root).expect("open");
        engine
            .execute(
                "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) \
                 CLUSTER BY (sym)",
            )
            .expect("create clustered");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-01-01 00:00:01', 'AAA', 10.0, 1), \
                 ('2026-01-01 00:00:02', 'AAA', 20.0, 2), \
                 ('2026-01-01 00:00:03', 'AAA', 30.0, 3)",
            )
            .expect("insert body");
        engine
            .execute("SEAL TABLE trades FOR DATE '2026-01-01'")
            .expect("seal");
        // Out-of-order tail row (earlier than the sealed body).
        engine
            .execute("INSERT INTO trades VALUES ('2026-01-01 00:00:00', 'AAA', 5.0, 0)")
            .expect("insert tail");
        let rows = text_rows(
            &engine,
            "SELECT qty FROM trades WHERE ts < '2026-01-01 00:00:01'",
        );
        assert_eq!(
            rows,
            vec![vec![Some("0".to_string())]],
            "tail row visible before reopen"
        );
    }
    // Reopen: recovery runs and must not resurrect `sorted ts 1`.
    let engine = Engine::open(&root).expect("reopen");
    let part = root.join("2026.01.01").join("trades");
    let attrs = std::fs::read_to_string(part.join(".attrs")).expect(".attrs");
    let rows = text_rows(
        &engine,
        "SELECT qty FROM trades WHERE ts < '2026-01-01 00:00:01'",
    );
    assert_eq!(
        rows,
        vec![vec![Some("0".to_string())]],
        "early tail row missed after reopen (attrs={attrs:?})"
    );
    assert!(
        attrs.contains("sorted ts 0") || attrs.contains("ts 0"),
        "expected sorted ts 0 after reopen, attrs={attrs:?}"
    );
}

/// Child-process plumbing for the snapshot/lock regressions below:
/// the parent re-execs this test binary filtered to the same test
/// with `ESUYO_REVIEW_CHILD` set; the child branch runs instead.
#[cfg(feature = "server")]
fn review_child_role() -> Option<String> {
    std::env::var("ESUYO_REVIEW_CHILD")
        .ok()
        .filter(|s| !s.is_empty())
}

#[cfg(feature = "server")]
fn spawn_review_child(
    test_name: &str,
    role: &str,
    dir: &std::path::Path,
    out: &std::path::Path,
) -> std::process::Child {
    std::process::Command::new(std::env::current_exe().expect("current exe"))
        .args(["--exact", test_name, "--nocapture"])
        .env("ESUYO_REVIEW_CHILD", role)
        .env("ESUYO_REVIEW_DIR", dir)
        .env("ESUYO_REVIEW_OUT", out)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn review child")
}

#[cfg(feature = "server")]
fn wait_ready_file(path: &std::path::Path, secs: u64) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    while std::time::Instant::now() < deadline {
        if path.exists() {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    path.exists()
}

#[cfg(feature = "server")]
fn review_seed(engine: &Engine, rows: &[(&str, &str, f64)]) {
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    for (ts, sym, px) in rows {
        engine
            .execute(&format!(
                "INSERT INTO trades VALUES ('{ts}', '{sym}', {px})"
            ))
            .expect("insert");
    }
}

/// Finding 3: snapshot install with an extra same-process lock guard
/// held across the install left the NEW root unlocked (the reacquire
/// aliased the renamed-aside lock by registry path), so a second
/// process could open the installed root as writer.
#[cfg(feature = "server")]
#[test]
fn snapshot_install_extra_guard_lock() {
    let _serial = serial();
    if review_child_role().as_deref() == Some("probe_lock") {
        let dir = std::path::PathBuf::from(std::env::var("ESUYO_REVIEW_DIR").expect("dir"));
        let out = std::path::PathBuf::from(std::env::var("ESUYO_REVIEW_OUT").expect("out"));
        let db = Database::open(&dir).expect("probe open");
        std::fs::write(&out, db.is_read_only().to_string()).expect("write result");
        return;
    }
    use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let (leader, leader_state) = repl_engine(ldir.path(), Role::Leader, "leader");
    review_seed(
        &leader,
        &[
            ("2026-12-11 10:00:01", "S0", 100.0),
            ("2026-12-11 10:00:02", "S1", 101.0),
            ("2026-12-11 10:00:03", "S2", 102.0),
        ],
    );
    let snap_dir = ldir.path().join("mysnap");
    let manifest = create_snapshot(&leader, &leader_state, &snap_dir).expect("create snapshot");
    let (replica, replica_state) = repl_engine(rdir.path(), Role::Replica, "replica");
    // Extra same-process guard held across the install (refcount > 1
    // at release time, so the registry entry survives the swap).
    let _extra = Database::lock_data_dir(rdir.path()).expect("extra guard");
    let installed = install_snapshot(&replica, &replica_state, &snap_dir, &manifest, false);
    if cfg!(windows) {
        // Windows cannot rename a directory holding an open file, so
        // the extra guard makes the install fail; the old root must
        // stay in place and locked.
        assert!(
            installed.is_err(),
            "install with a held lock: {installed:?}"
        );
    } else {
        installed.expect("install snapshot");
    }
    let lock_path = rdir.path().join(".lock");
    assert!(
        lock_path.exists(),
        "root must have a .lock file held by this process"
    );
    // A second PROCESS must now be read-only.
    let out = rdir.path().join("probe_result.txt");
    let mut child = spawn_review_child(
        "snapshot_install_extra_guard_lock",
        "probe_lock",
        rdir.path(),
        &out,
    );
    assert!(wait_ready_file(&out, 30), "probe child never reported");
    let _ = child.wait();
    let reported = std::fs::read_to_string(&out).unwrap_or_default();
    assert_eq!(
        reported.trim(),
        "true",
        "second process opened installed root as WRITER while replica alive"
    );
}

/// Finding 6: a read-only (second-process) replicated open failed
/// instead of serving reads — and it had already opened/truncated
/// the live writer's WAL. A read-only open must not write anywhere.
#[cfg(feature = "server")]
#[test]
fn readonly_replicated_open_with_unapplied_wal() {
    let _serial = serial();
    if review_child_role().as_deref() == Some("writer_repl") {
        let dir = std::path::PathBuf::from(std::env::var("ESUYO_REVIEW_DIR").expect("dir"));
        let out = std::path::PathBuf::from(std::env::var("ESUYO_REVIEW_OUT").expect("out"));
        let (engine, state) = repl_engine(&dir, Role::Leader, "writer-node");
        review_seed(
            &engine,
            &[
                ("2026-12-11 10:00:01", "S0", 100.0),
                ("2026-12-11 10:00:02", "S1", 101.0),
            ],
        );
        // One more WAL record that is deliberately NOT applied
        // (follower-lag window): replaying it would fail read-only.
        let wal = state.wal().expect("wal");
        wal.append(
            RecordKind::Append {
                table: "trades".to_string(),
                date: Date::new(2026, 12, 11).expect("date"),
                start_row: 2,
                columns: vec![
                    ColumnData::Timestamp(vec![1_765_475_000_000_000_000]),
                    ColumnData::SymbolStr(vec![Some("S9".to_string())]),
                    ColumnData::Float(vec![999.0]),
                ],
            },
            1,
        )
        .expect("append unapplied record");
        std::fs::write(&out, "ready").expect("ready marker");
        std::thread::sleep(std::time::Duration::from_secs(60));
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).expect("mkdir data");
    let ready = dir.path().join("ready.txt");
    let mut child = spawn_review_child(
        "readonly_replicated_open_with_unapplied_wal",
        "writer_repl",
        &data,
        &ready,
    );
    assert!(wait_ready_file(&ready, 30), "writer child never ready");

    let wal_tree = |root: &std::path::Path| -> Vec<(String, Vec<u8>)> {
        let wal_dir = root.join("wal");
        let mut files: Vec<(String, Vec<u8>)> = Vec::new();
        if let Ok(rd) = std::fs::read_dir(&wal_dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_file() {
                    files.push((
                        e.file_name().to_string_lossy().into_owned(),
                        std::fs::read(&p).expect("read wal file"),
                    ));
                }
            }
        }
        files.sort();
        files
    };
    let wal_before = wal_tree(&data);

    // Probe: a read-only second-process replicated open.
    let rcfg = ReplConfig {
        node_id: "probe-node".to_string(),
        initial_role: Some(Role::Replica),
        ..Default::default()
    };
    let state = ReplState::new(data.clone(), rcfg).expect("probe state");
    let _ = state.set_role(Role::Replica);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(&data, opts)
        .expect("read-only replicated open must degrade to reads");
    assert!(engine.is_read_only(), "probe must be read-only");
    assert_eq!(
        count(&engine, "trades"),
        2,
        "read-only open serves applied rows (unapplied record excluded)"
    );
    drop(engine);
    drop(state);

    // The probe must not have written anything into the live WAL.
    let wal_after = wal_tree(&data);
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(
        wal_after, wal_before,
        "read-only open must not modify the writer's WAL"
    );
}

/// Finding 10 (suspected): `install_snapshot` failure paths after the
/// engine was closed left it closed/empty. Proven here by making the
/// post-swap `Wal::open` fail deterministically (the incoming tree's
/// `wal` entry is a plain file, so `create_dir_all` fails): after the
/// error the engine must be reopened on the old root and keep
/// serving its previous data with the WAL reattached.
#[cfg(feature = "server")]
#[test]
fn snapshot_install_failure_reopens_engine() {
    let _serial = serial();
    use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let (leader, leader_state) = repl_engine(ldir.path(), Role::Leader, "leader");
    review_seed(
        &leader,
        &[
            ("2026-12-12 10:00:01", "L0", 200.0),
            ("2026-12-12 10:00:02", "L1", 201.0),
            ("2026-12-12 10:00:03", "L2", 202.0),
        ],
    );
    let snap_dir = ldir.path().join("mysnap");
    let manifest = create_snapshot(&leader, &leader_state, &snap_dir).expect("create snapshot");
    drop(leader);
    drop(leader_state);

    // Replica with its own pre-existing data, applied directly.
    let (replica, replica_state) = repl_engine(rdir.path(), Role::Replica, "replica");
    replica
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: trades_schema(),
                cluster_by: None,
                primary_key: Vec::new(),
            },
        ))
        .expect("replica create");
    replica
        .apply_log_record(&LogRecord::new(
            2,
            1,
            RecordKind::Append {
                table: "trades".to_string(),
                date: Date::new(2026, 12, 11).expect("date"),
                start_row: 0,
                columns: vec![
                    ColumnData::Timestamp(vec![ts(1), ts(2)]),
                    ColumnData::SymbolStr(vec![Some("OLD".to_string()); 2]),
                    ColumnData::Float(vec![1.0, 2.0]),
                ],
            },
        ))
        .expect("replica append");
    assert_eq!(count(&replica, "trades"), 2);

    // Corrupt the incoming tree so the post-swap WAL open fails.
    std::fs::write(snap_dir.join("wal"), b"not a directory").expect("plant blocker");

    let err = install_snapshot(&replica, &replica_state, &snap_dir, &manifest, false);
    assert!(
        err.is_err(),
        "install must fail when WAL open fails, got {err:?}"
    );

    // The engine must NOT be left closed/empty: it serves the old
    // root's data again, with the lock held and a WAL attached.
    assert_eq!(
        count(&replica, "trades"),
        2,
        "engine must be reopened on the old root after failed install"
    );
    assert!(
        rdir.path().join(".lock").exists(),
        "reopened engine holds the root lock"
    );
    assert!(
        replica_state.wal().is_some(),
        "WAL must be reattached after failed install"
    );
}

/// F-03: a parent-directory sync failure after the snapshot root
/// swap renames must abort the install and roll back to the old
/// root, instead of leaving the swap unjournaled.
#[cfg(feature = "server")]
#[test]
fn snapshot_install_dir_sync_failure_rolls_back() {
    let _serial = serial();
    use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let (leader, leader_state) = repl_engine(ldir.path(), Role::Leader, "leader");
    review_seed(
        &leader,
        &[
            ("2026-12-11 10:00:01", "S0", 100.0),
            ("2026-12-11 10:00:02", "S1", 101.0),
            ("2026-12-11 10:00:03", "S2", 102.0),
        ],
    );
    let snap_dir = ldir.path().join("mysnap");
    let manifest = create_snapshot(&leader, &leader_state, &snap_dir).expect("create snapshot");
    drop(leader);
    drop(leader_state);

    let (replica, replica_state) = repl_engine(rdir.path(), Role::Replica, "replica");
    replica
        .apply_log_record(&LogRecord::new(
            1,
            1,
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: trades_schema(),
                cluster_by: None,
                primary_key: Vec::new(),
            },
        ))
        .expect("replica create");
    replica
        .apply_log_record(&LogRecord::new(
            2,
            1,
            RecordKind::Append {
                table: "trades".to_string(),
                date: Date::new(2026, 12, 11).expect("date"),
                start_row: 0,
                columns: vec![
                    ColumnData::Timestamp(vec![ts(1), ts(2)]),
                    ColumnData::SymbolStr(vec![Some("OLD".to_string()); 2]),
                    ColumnData::Float(vec![1.0, 2.0]),
                ],
            },
        ))
        .expect("replica append");
    assert_eq!(count(&replica, "trades"), 2);

    // Fail the parent sync *after* the second swap rename (the first
    // call journals `<root> -> .old-*`, the second journals
    // `<incoming> -> <root>`), so the rollback path is actually
    // exercised rather than tripping on the earlier incoming-tree
    // sync.
    esuyo_tsdb::repl::snapshot::set_snapshot_parent_sync_fault(1);
    let res = install_snapshot(&replica, &replica_state, &snap_dir, &manifest, false);
    esuyo_tsdb::repl::snapshot::set_snapshot_parent_sync_fault(-1);
    assert!(
        res.is_err(),
        "install must fail when the post-rename parent dir sync fails"
    );
    assert_eq!(
        count(&replica, "trades"),
        2,
        "engine must be rolled back on the old root after a dir-sync failure"
    );
}

/// Differential: random sequences of appends (in-order and
/// out-of-order), seals, and reopens on a clustered table; ts-range
/// queries must always match a brute-force model. This is the class
/// of bug in Finding 1 (stale `sorted` metadata pruning rows) — the
/// model knows nothing about attrs/seals/recovery.
#[test]
fn random_append_seal_reopen_range_differential() {
    let _serial = serial();
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 33
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    // Model rows: (ts_offset_secs, qty).
    let mut model: Vec<(i64, i64)> = Vec::new();
    let syms = ["AAA", "BBB", "CCC"];
    let mut rng = Rng(0x5eed_1234_5678_9abc);
    let mut engine = Engine::open(&root).expect("open");
    engine
        .execute(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) \
             CLUSTER BY (sym)",
        )
        .expect("create clustered");

    let check = |engine: &Engine, model: &[(i64, i64)], rng: &mut Rng, round: u32, op: u64| {
        for _ in 0..3 {
            let a = rng.below(86_400) as i64;
            let b = rng.below(86_400) as i64;
            let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
            let queries: Vec<(String, Vec<i64>)> = vec![
                (
                    format!(
                        "SELECT qty FROM trades WHERE ts < '{}' ORDER BY qty",
                        fmt_ts(lo)
                    ),
                    model
                        .iter()
                        .filter(|(t, _)| *t < lo)
                        .map(|(_, q)| *q)
                        .collect(),
                ),
                (
                    format!(
                        "SELECT qty FROM trades WHERE ts >= '{}' ORDER BY qty",
                        fmt_ts(hi)
                    ),
                    model
                        .iter()
                        .filter(|(t, _)| *t >= hi)
                        .map(|(_, q)| *q)
                        .collect(),
                ),
                (
                    format!(
                        "SELECT qty FROM trades WHERE ts >= '{}' AND ts < '{}' ORDER BY qty",
                        fmt_ts(lo),
                        fmt_ts(hi)
                    ),
                    model
                        .iter()
                        .filter(|(t, _)| *t >= lo && *t < hi)
                        .map(|(_, q)| *q)
                        .collect(),
                ),
            ];
            for (sql, mut expected) in queries {
                expected.sort_unstable();
                let got: Vec<i64> = text_rows(engine, &sql)
                    .iter()
                    .map(|r| r[0].as_deref().expect("qty").parse().expect("qty i64"))
                    .collect();
                assert_eq!(
                    got,
                    expected,
                    "range mismatch round={round} op={op} sql={sql} model_rows={}",
                    model.len()
                );
            }
        }
        assert_eq!(
            count(engine, "trades"),
            model.len() as i64,
            "count mismatch round={round} op={op}"
        );
    };

    for round in 0..8u32 {
        for op in 0..12u64 {
            match rng.below(10) {
                // Append a small batch (sometimes internally sorted,
                // sometimes shuffled/out-of-order vs storage).
                0..=6 => {
                    let n = 1 + rng.below(4) as usize;
                    let mut batch: Vec<(i64, &str, i64)> = Vec::new();
                    for _ in 0..n {
                        let off = rng.below(86_400) as i64;
                        let sym = syms[rng.below(3) as usize];
                        let qty = model.len() as i64 + batch.len() as i64;
                        batch.push((off, sym, qty));
                        model.push((off, qty));
                    }
                    if rng.below(2) == 0 {
                        batch.sort_by_key(|(off, _, _)| *off);
                    }
                    let values: Vec<String> = batch
                        .iter()
                        .map(|(off, sym, qty)| format!("('{}', '{sym}', 1.5, {qty})", fmt_ts(*off)))
                        .collect();
                    engine
                        .execute(&format!("INSERT INTO trades VALUES {}", values.join(",")))
                        .expect("batch insert");
                }
                // Seal the day (idempotent; later appends become tail).
                7..=8 => {
                    engine
                        .execute("SEAL TABLE trades FOR DATE '2026-01-01'")
                        .expect("seal");
                }
                // Reopen: recovery runs over whatever metadata exists.
                _ => {
                    drop(engine);
                    engine = Engine::open(&root).expect("reopen");
                }
            }
            check(&engine, &model, &mut rng, round, op);
        }
    }
    // Final reopen + full check.
    drop(engine);
    let engine = Engine::open(&root).expect("final reopen");
    check(&engine, &model, &mut rng, 99, 0);
}
