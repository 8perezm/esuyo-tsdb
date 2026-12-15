//! Adversarial regression tests for VACUUM (review of commit
//! "VACUUM: reclaim the space of deleted rows"):
//!
//! * kill/crash windows in the publish protocol (fault checkpoints
//!   4 = after the CURRENT flip before `.layout`, 5 = before
//!   tombstone GC, 6 = after the generation rename before the flip)
//!   must reopen cleanly with the healed descriptor and exact rows —
//!   in particular a compressed vacuum must never leave a stale v2
//!   `.layout` that recovery rejects as corruption;
//! * replicated compressed vacuum converges byte-identically;
//! * a logged VACUUM defers while an in-place COPY tx is open and
//!   drains exactly after commit/abort (no positional scramble);
//! * a DELETE racing a background vacuum must not fail with a
//!   spurious layout-change error;
//! * whole-partition and variable-numeric vacuums keep exact rows;
//! * the auto-vacuum sweep is off by default (opt-in only).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    ColumnData, Date, Engine, EngineOptions, LogRecord, QueryResult, RecordKind, ReplConfig,
    ReplState,
};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn live_gen(root: &Path, date: &str, table: &str) -> PathBuf {
    let part = root.join(date).join(table);
    match std::fs::read_to_string(part.join("CURRENT")) {
        Ok(current) => part.join(current.trim()),
        Err(_) => part,
    }
}

/// `(epoch, body_rows)` from `.layout`.
fn layout_fields(root: &Path, date: &str, table: &str) -> (u64, u64) {
    let text = std::fs::read_to_string(root.join(date).join(table).join(".layout"))
        .expect(".layout must exist");
    let mut it = text.split_whitespace();
    let _version = it.next().expect("version");
    let epoch: u64 = it.next().expect("epoch").parse().expect("epoch u64");
    let body: u64 = it.next().expect("body").parse().expect("body u64");
    (epoch, body)
}

// Process-global fault/pause hooks: any concurrent VACUUM build in
// this process can consume an armed fault, so every test serializes.
static HOOK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
fn hook_lock() -> std::sync::MutexGuard<'static, ()> {
    HOOK_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn seed(engine: &Engine, day: u32, rows: i64) {
    let mut values = String::new();
    for i in 0..rows {
        if !values.is_empty() {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-{day:02} 10:00:{:02}', 'S{}', {})",
            i % 60,
            i % 7,
            i
        ));
    }
    ok(engine, &format!("INSERT INTO t VALUES {values}"));
}

const SURVIVORS: &str = "SELECT n FROM t WHERE n >= 50 ORDER BY n";

fn open_engine(root: &Path) -> Engine {
    Engine::open(root).expect("open engine")
}

/// Fault 4 (after CURRENT flip, before `.layout`) on a COMPRESSED
/// partition: the pre-vacuum `.layout` is v2 naming the SOURCE
/// codec_crc. Recovery must heal (the flipped generation's payload
/// CRCs validate), never hard-error — a kill -9 here must not make
/// the database unopenable.
#[test]
fn vacuum_fault4_compressed_reopen_heals_layout() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = open_engine(&root);
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&engine, 11, 2000);
    engine
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    ok(&engine, "DELETE FROM t WHERE n < 1000");
    let before = text_rows(&engine, "SELECT n FROM t WHERE n >= 1000 ORDER BY n");
    assert_eq!(before.len(), 1000);
    let (epoch_before, _) = layout_fields(&root, "2026.12.11", "t");

    esuyo_tsdb::set_vacuum_fault(4);
    let err = engine
        .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
        .expect_err("injected fault 4 must surface");
    assert!(
        format!("{err}").contains("injected vacuum fault"),
        "unexpected error {err:?}"
    );
    drop(engine);

    let engine = open_engine(&root);
    let (epoch_after, _) = layout_fields(&root, "2026.12.11", "t");
    assert_eq!(
        epoch_after,
        epoch_before + 1,
        "recovery must heal the descriptor to epoch+1"
    );
    assert_eq!(
        text_rows(&engine, "SELECT n FROM t WHERE n >= 1000 ORDER BY n"),
        before,
        "survivors exact after reopen"
    );
    // A follow-up VACUUM is a clean no-op (pointer inert/GC'd).
    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    assert_eq!(layout_fields(&root, "2026.12.11", "t").0, epoch_after);
}

/// Fault 4 on a SEALED partition: recovery must heal epoch AND the
/// body the stale descriptor names (old body_rows/parted_crc must
/// not survive against the vacuumed generation, or later fences
/// diverge from every peer that completed the publish).
#[test]
fn vacuum_fault4_sealed_reopen_heals_epoch_and_body() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = open_engine(&root);
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
    );
    seed(&engine, 11, 100);
    ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
    let (epoch_sealed, body_sealed) = layout_fields(&root, "2026.12.11", "t");
    assert_eq!(body_sealed, 100);
    ok(&engine, "DELETE FROM t WHERE n < 50");
    let before = text_rows(&engine, "SELECT sym, n FROM t ORDER BY sym, ts, n");
    assert_eq!(before.len(), 50);

    esuyo_tsdb::set_vacuum_fault(4);
    let _ = engine
        .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
        .expect_err("injected fault 4 must surface");
    drop(engine);

    let engine = open_engine(&root);
    let (epoch_after, body_after) = layout_fields(&root, "2026.12.11", "t");
    assert_eq!(epoch_after, epoch_sealed + 1, "epoch healed to +1");
    assert_eq!(body_after, 50, "body_rows healed to survivors");
    assert_eq!(
        text_rows(&engine, "SELECT sym, n FROM t ORDER BY sym, ts, n"),
        before
    );
}

/// Fault 4 on a plain OPEN partition with no prior `.layout`:
/// recovery must persist the intended epoch+1 descriptor (deriving
/// epoch 0 from the new generation would diverge from peers and
/// from the next layout event on this node).
#[test]
fn vacuum_fault4_plain_open_reopen_persists_epoch() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = open_engine(&root);
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&engine, 11, 100);
    ok(&engine, "DELETE FROM t WHERE n < 50");
    let part = root.join("2026.12.11").join("t");
    assert!(!part.join(".layout").exists(), "no layout pre-vacuum");

    esuyo_tsdb::set_vacuum_fault(4);
    let _ = engine
        .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
        .expect_err("injected fault 4 must surface");
    drop(engine);

    let engine = open_engine(&root);
    assert_eq!(
        layout_fields(&root, "2026.12.11", "t").0,
        1,
        "intended epoch+1 persisted by recovery"
    );
    assert_eq!(text_rows(&engine, SURVIVORS).len(), 50);
}

/// Fault 5 (after `.layout`, before tombstone GC): reopening must
/// converge to the vacuumed state with no live pointer.
#[test]
fn vacuum_fault5_reopen_converges() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = open_engine(&root);
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&engine, 11, 100);
    ok(&engine, "DELETE FROM t WHERE n < 50");
    let before = text_rows(&engine, SURVIVORS);

    esuyo_tsdb::set_vacuum_fault(5);
    let _ = engine
        .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
        .expect_err("injected fault 5 must surface");
    drop(engine);

    let engine = open_engine(&root);
    assert_eq!(text_rows(&engine, SURVIVORS), before);
    let part = root.join("2026.12.11").join("t");
    assert!(
        !part.join(".deleted").exists(),
        "inert pointer GC'd at recovery"
    );
    assert_eq!(layout_fields(&root, "2026.12.11", "t").0, 1);
    // No orphan generation dirs survive a reopen + sweep.
    drop(engine);
    let _engine = open_engine(&root);
    let gens: Vec<_> = std::fs::read_dir(&part)
        .expect("read_dir")
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("gen-"))
        .collect();
    assert_eq!(
        gens.len(),
        1,
        "exactly the live generation remains: {gens:?}"
    );
}

/// Fault 6 (after the generation rename, before the CURRENT flip):
/// reopening keeps the OLD generation live (tombstones still
/// applied logically), a rerun publishes cleanly, and the orphaned
/// renamed generation does not leak forever.
#[test]
fn vacuum_fault6_after_rename_before_flip() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = open_engine(&root);
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&engine, 11, 100);
    ok(&engine, "DELETE FROM t WHERE n < 50");
    let before = text_rows(&engine, SURVIVORS);

    esuyo_tsdb::set_vacuum_fault(6);
    let _ = engine
        .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
        .expect_err("injected fault 6 must surface");
    drop(engine);

    let engine = open_engine(&root);
    assert_eq!(
        text_rows(&engine, SURVIVORS),
        before,
        "pre-flip crash keeps old generation + tombstones"
    );
    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    assert_eq!(text_rows(&engine, SURVIVORS), before);
    let part = root.join("2026.12.11").join("t");
    let gens: Vec<_> = std::fs::read_dir(&part)
        .expect("read_dir")
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("gen-"))
        .collect();
    assert_eq!(
        gens.len(),
        1,
        "orphaned pre-flip generation must not leak: {gens:?}"
    );
}

/// Whole-partition DELETE (whole-mode tombstone) then VACUUM:
/// zero survivors, pointer GC'd, table still writable afterwards.
#[test]
fn vacuum_whole_partition_delete_then_insert() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = open_engine(&root);
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&engine, 11, 100);
    ok(&engine, "DELETE FROM t");
    assert_eq!(
        text_rows(&engine, "SELECT count(*) FROM t")[0][0].as_deref(),
        Some("0")
    );
    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    let part = root.join("2026.12.11").join("t");
    assert!(!part.join(".deleted").exists());
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 12:00:00', 'S1', 7)",
    );
    assert_eq!(
        text_rows(&engine, "SELECT n FROM t")[0][0].as_deref(),
        Some("7")
    );
}

/// Variable-numeric columns survive vacuum filtering exactly
/// (offsets+blob pairs must be rebased per survivor).
#[test]
fn vacuum_variable_numeric_column_exact() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = open_engine(&root);
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v NUMERIC(38,4), n LONG)",
    );
    let mut values = String::new();
    for i in 0..50i64 {
        if !values.is_empty() {
            values.push(',');
        }
        if i % 5 == 0 {
            values.push_str(&format!(
                "('2026-12-11 10:00:{:02}', 'S{}', NULL, {i})",
                i % 60,
                i % 3
            ));
        } else {
            values.push_str(&format!(
                "('2026-12-11 10:00:{:02}', 'S{}', {}.25, {i})",
                i % 60,
                i % 3,
                i * 1000
            ));
        }
    }
    ok(&engine, &format!("INSERT INTO t VALUES {values}"));
    let before_all = text_rows(&engine, "SELECT v, n FROM t WHERE n >= 25 ORDER BY n");
    assert_eq!(before_all.len(), 25);
    ok(&engine, "DELETE FROM t WHERE n < 25");
    assert_eq!(
        text_rows(&engine, "SELECT v, n FROM t WHERE n >= 25 ORDER BY n"),
        before_all
    );
    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    assert_eq!(
        text_rows(&engine, "SELECT v, n FROM t WHERE n >= 25 ORDER BY n"),
        before_all,
        "variable values exact after vacuum"
    );
    drop(engine);
    let engine = open_engine(&root);
    assert_eq!(
        text_rows(&engine, "SELECT v, n FROM t WHERE n >= 25 ORDER BY n"),
        before_all,
        "exact after reopen"
    );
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
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("open engine");
    (Arc::new(engine), state)
}

/// Replicated COMPRESSED vacuum (untested by the author): leader
/// prediction and follower rebuild must produce byte-identical
/// containers/manifest and the same descriptor epoch.
#[test]
fn vacuum_replicated_compressed_converges() {
    let _g = hook_lock();
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    ok(&leader, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&leader, 11, 2000);
    leader
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(&leader, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    ok(&leader, "DELETE FROM t WHERE n < 1000");
    ok(&leader, "VACUUM TABLE t FOR DATE '2026-12-11'");
    let leader_epoch = layout_fields(ldir.path(), "2026.12.11", "t").0;
    let expected = text_rows(&leader, "SELECT n FROM t ORDER BY n");
    assert_eq!(expected.len(), 1000);

    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 10_000).expect("read leader wal");
    assert!(
        records
            .iter()
            .any(|r| matches!(r.kind, RecordKind::VacuumPartition { .. })),
        "leader WAL must carry VacuumPartition"
    );
    let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    for rec in &records {
        replica.apply_log_record(rec).expect("replica replay");
    }
    let part = rdir.path().join("2026.12.11").join("t");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let done = !part.join(".deleted").exists()
            && part.join(".layout").exists()
            && layout_fields(rdir.path(), "2026.12.11", "t").0 == leader_epoch;
        if done {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "replica compressed vacuum did not converge in time"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(text_rows(&replica, "SELECT n FROM t ORDER BY n"), expected);
    // Byte-identical generation contents (containers + manifest).
    let lgen = live_gen(ldir.path(), "2026.12.11", "t");
    let rgen = live_gen(rdir.path(), "2026.12.11", "t");
    let mut names: Vec<String> = std::fs::read_dir(&lgen)
        .expect("leader gen")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    for name in &names {
        assert_eq!(
            std::fs::read(lgen.join(name)).expect("leader file"),
            std::fs::read(rgen.join(name))
                .unwrap_or_else(|e| panic!("replica missing {name}: {e}")),
            "file {name} must converge byte-identically"
        );
    }
}

// ---------------------------------------------------------------------
// In-place COPY deferral (leader-injected tx records, replicated log)
// ---------------------------------------------------------------------

use esuyo_tsdb::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};

fn d11() -> Date {
    Date::new(2026, 12, 11).expect("date")
}

fn tx_ts(sec: i64) -> i64 {
    1_765_440_000_000_000_000 + sec
}

fn copy_setup() -> (tempfile::TempDir, Arc<Engine>, Arc<ReplState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = repl_engine(dir.path(), Role::Leader, "leader-copy");
    ok(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    ok(
        &engine,
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:00', 'AAPL', 1.0), \
         ('2026-12-11 10:00:01', 'MSFT', 2.0), \
         ('2026-12-11 10:00:02', 'AAPL', 3.0), \
         ('2026-12-11 10:00:03', 'MSFT', 4.0)",
    );
    ok(&engine, "DELETE FROM trades WHERE px < 3.0");
    assert_eq!(
        text_rows(&engine, "SELECT px FROM trades ORDER BY px").len(),
        2
    );
    (dir, engine, state)
}

fn next_seq_term(state: &ReplState) -> (u64, u64) {
    let wal = state.wal().expect("wal");
    let last = wal.last_seq();
    let term = wal
        .read_at(last)
        .expect("read last")
        .map(|r| r.term)
        .unwrap_or(1);
    (last + 1, term)
}

fn open_inplace_tail(engine: &Engine, state: &ReplState, txid: u64) {
    let (seq, term) = next_seq_term(state);
    engine
        .apply_log_record(&LogRecord::new(
            seq,
            term,
            RecordKind::TxBegin {
                txid,
                table: "trades".to_string(),
                schema_version: 1,
                purpose: TxPurpose::Copy,
            },
        ))
        .expect("tx begin");
    let (seq, term) = next_seq_term(state);
    engine
        .apply_log_record(&LogRecord::new(
            seq,
            term,
            RecordKind::TxChunk {
                txid,
                chunk_seq: 0,
                partitions: vec![TxPartitionChunk {
                    date: d11(),
                    placement: TxPlacement::InPlace,
                    start_row: 4,
                    columns: vec![
                        ColumnData::Timestamp(vec![tx_ts(4), tx_ts(5)]),
                        ColumnData::SymbolStr(vec![Some("NVDA".into()), Some("NVDA".into())]),
                        ColumnData::Float(vec![5.0, 6.0]),
                    ],
                }],
            },
        ))
        .expect("tx chunk in-place");
    // Invisible until commit.
    assert_eq!(
        text_rows(engine, "SELECT count(*) FROM trades")[0][0].as_deref(),
        Some("2")
    );
}

fn wait_converged(root: &Path) {
    let part = root.join("2026.12.11").join("trades");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if !part.join(".deleted").exists() && part.join(".layout").exists() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "deferred vacuum did not drain"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn vacuum_deferred_during_inplace_copy_commit_exact() {
    let _g = hook_lock();
    let (dir, engine, state) = copy_setup();
    open_inplace_tail(&engine, &state, 500);

    // VACUUM while the in-place tail is open: must defer, not flip.
    ok(&engine, "VACUUM TABLE trades FOR DATE '2026-12-11'");
    let part = dir.path().join("2026.12.11").join("trades");
    assert!(
        part.join(".deleted").exists(),
        "vacuum must defer while in-place COPY open"
    );

    let (seq, term) = next_seq_term(&state);
    engine
        .apply_log_record(&LogRecord::new(
            seq,
            term,
            RecordKind::TxCommit {
                txid: 500,
                table: "trades".to_string(),
                schema_version: 1,
                partitions: vec![TxPartitionCommit {
                    date: d11(),
                    placement: TxPlacement::InPlace,
                    start_row: 4,
                    row_count: 2,
                }],
            },
        ))
        .expect("tx commit");
    wait_converged(dir.path());
    let rows = text_rows(&engine, "SELECT px FROM trades ORDER BY px");
    let vals: Vec<f64> = rows
        .iter()
        .map(|r| r[0].as_deref().unwrap().parse().expect("px f64"))
        .collect();
    assert_eq!(
        vals,
        vec![3.0, 4.0, 5.0, 6.0],
        "survivors + committed tail exact"
    );
}

#[test]
fn vacuum_deferred_during_inplace_copy_abort_exact() {
    let _g = hook_lock();
    let (dir, engine, state) = copy_setup();
    open_inplace_tail(&engine, &state, 501);

    ok(&engine, "VACUUM TABLE trades FOR DATE '2026-12-11'");
    let part = dir.path().join("2026.12.11").join("trades");
    assert!(
        part.join(".deleted").exists(),
        "vacuum must defer while in-place COPY open"
    );

    let (seq, term) = next_seq_term(&state);
    engine
        .apply_log_record(&LogRecord::new(
            seq,
            term,
            RecordKind::TxAbort { txid: 501 },
        ))
        .expect("tx abort");
    wait_converged(dir.path());
    let rows = text_rows(&engine, "SELECT px FROM trades ORDER BY px");
    let vals: Vec<f64> = rows
        .iter()
        .map(|r| r[0].as_deref().unwrap().parse().expect("px f64"))
        .collect();
    assert_eq!(vals, vec![3.0, 4.0], "tail truncated, survivors exact");
    // Physical rows are exactly the survivors, and a later INSERT
    // must not resurrect tail bytes or a phantom zero row.
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'AAPL', 7.0)",
    );
    let rows = text_rows(&engine, "SELECT px FROM trades ORDER BY px");
    let vals: Vec<f64> = rows
        .iter()
        .map(|r| r[0].as_deref().unwrap().parse().expect("px f64"))
        .collect();
    assert_eq!(vals, vec![3.0, 4.0, 7.0]);
}

/// A DELETE issued while a background vacuum build is parked must
/// settle against the vacuumed generation, not fail with a
/// spurious layout-change (SchemaChanged) error.
#[cfg(feature = "fault-inject")]
#[test]
fn vacuum_delete_racing_build_settles() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(open_engine(&root));
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&engine, 11, 100);
    ok(&engine, "DELETE FROM t WHERE n < 50");

    esuyo_tsdb::bg_vacuum::set_pause(2);
    let vac = {
        let e = Arc::clone(&engine);
        std::thread::spawn(move || {
            e.execute("VACUUM TABLE t FOR DATE '2026-12-11'")
                .expect("vacuum")
        })
    };
    assert!(
        esuyo_tsdb::bg_vacuum::wait_pause(2, Duration::from_secs(10)),
        "vacuum build must park after build"
    );
    let del_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let del = {
        let e = Arc::clone(&engine);
        let flag = Arc::clone(&del_done);
        std::thread::spawn(move || {
            let r = e.execute("DELETE FROM t WHERE n >= 90");
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
            r
        })
    };
    // Give DELETE a chance to (incorrectly) snapshot the pre-flip layout.
    // It must instead be blocked on the layout barrier: the vacuum
    // build is parked pre-publish, so the DELETE cannot have settled
    // against the not-yet-flipped generation yet.
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !del_done.load(std::sync::atomic::Ordering::SeqCst),
        "DELETE must wait for the in-flight vacuum to settle before \
         snapshotting (it ran against the pre-flip layout)"
    );
    esuyo_tsdb::bg_vacuum::release_pause();
    let vac_res = vac.join().expect("vac thread");
    let _ = vac_res;
    let del_res = del.join().expect("delete thread");
    del_res.unwrap_or_else(|e| panic!("concurrent DELETE must not fail: {e:?}"));
    let rows = text_rows(&engine, "SELECT n FROM t ORDER BY n");
    assert_eq!(rows.len(), 40, "50..89 survive");
    assert_eq!(rows.first().expect("first")[0].as_deref(), Some("50"));
}

/// Auto-vacuum is OFF by default: a >20% / >10MiB waste partition is
/// NOT rewritten behind the user's back after a DELETE. (Opt in via
/// EngineOptions thresholds / ESUYO_VACUUM_MIN_RATIO.)
#[test]
fn vacuum_auto_sweep_off_by_default() {
    let _g = hook_lock();
    use esuyo_tsdb::{Batch, ColumnData, Database};
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    // Seed 1.2M rows (~29 MB physical) through the fast append path.
    {
        let setup = open_engine(&root);
        ok(
            &setup,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        drop(setup);
        let db = Database::open(&root).expect("db");
        let mut handle = db.table("t").expect("table");
        let ids: Vec<u32> = (0..10u32)
            .map(|s| db.intern_symbol(&format!("S{s}")).expect("intern"))
            .collect();
        let date = Date::parse("2026.12.11").expect("date");
        let total = 1_200_000usize;
        let mut done = 0;
        while done < total {
            let take = 100_000usize.min(total - done);
            let mut ts = Vec::with_capacity(take);
            let mut sy = Vec::with_capacity(take);
            let mut px = Vec::with_capacity(take);
            for j in 0..take {
                let idx = done + j;
                ts.push(1_767_000_000_000_000_000i64 + idx as i64 * 1_000_000);
                sy.push(ids[idx % 10]);
                px.push((idx % 1000) as f64 / 10.0);
            }
            handle
                .append(
                    date,
                    Batch::new(vec![
                        ColumnData::Timestamp(ts),
                        ColumnData::Symbol(sy),
                        ColumnData::Float(px),
                    ]),
                )
                .expect("append");
            done += take;
        }
        handle.flush().expect("flush");
    }
    let engine = open_engine(&root);
    ok(&engine, "DELETE FROM t WHERE px < 50.0");
    let part = root.join("2026.12.11").join("t");
    assert!(part.join(".deleted").exists(), "tombstones live");
    // The old default (>20% and >10MiB) would reclaim this in the
    // background almost immediately. Default must now be hands-off:
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        part.join(".deleted").exists(),
        "auto-vacuum swept by default (surprise rewrite)"
    );
    // Explicit VACUUM still works.
    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    assert!(!part.join(".deleted").exists());
}
