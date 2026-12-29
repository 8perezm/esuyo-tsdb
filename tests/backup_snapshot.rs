//! Replication-snapshot consistency against the statement history.
//!
//! `repl::snapshot::create_snapshot` is the online-consistent cut: it
//! takes the snapshot gate + repl write lock, so a snapshot is taken
//! at a statement boundary while INSERT/DELETE/ALTER/SEAL/DROP/RENAME
//! and serial inserts run. These tests use the leader WAL as the
//! statement history: for a snapshot at blocked seq `S`, the expected
//! state is exactly the state obtained by applying WAL records
//! `1..=S` to an empty engine. They verify:
//!
//! - the snapshot tree (and a follower bootstrapped from it) matches
//!   that prefix exactly — never torn, no resurrected rows, no
//!   duplicate serial ids;
//! - a follower installed at `S` and replayed to the leader's tail
//!   converges exactly, and after promotion continues the sequence;
//! - an interrupted install (parent-sync fault) or a corrupt incoming
//!   tree is detected, leaves the previous root usable, and a retry
//!   succeeds;
//! - an open COPY at snapshot time publishes nothing until commit and
//!   never resurrects an aborted staging tail.
//!
//! Physical layout (seal timing / row order) is node-local; the
//! comparisons here are on total-ordered logical contents.

#![cfg(feature = "server")]

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use esuyo_tsdb::repl::record::{TxPartitionChunk, TxPlacement, TxPurpose};
use esuyo_tsdb::repl::snapshot::{
    create_snapshot, install_snapshot, set_snapshot_parent_sync_fault, SnapshotManifest,
};
use esuyo_tsdb::{
    ColumnData, ColumnDef, ColumnType, Date, Engine, EngineOptions, LogRecord, QueryResult,
    RecordKind, ReplConfig, ReplMode, ReplState, Role, Value,
};

fn repl_engine(
    root: &Path,
    mode: ReplMode,
    role: Role,
    node: &str,
) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        mode,
        node_id: node.to_string(),
        initial_role: Some(role),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(role);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
}

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

/// Total-ordered logical contents used for all comparisons.
fn snapshot_rows(engine: &Engine) -> Vec<Vec<Option<String>>> {
    match engine
        .execute("SELECT id, ts, sym, px, qty FROM t ORDER BY id")
        .expect("select t")
    {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn table_exists(engine: &Engine, table: &str) -> bool {
    engine
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .is_ok()
}

/// Whether the post-ALTER `note` column is present (schema signature).
fn has_note(engine: &Engine) -> bool {
    engine.execute("SELECT note FROM t LIMIT 1").is_ok()
}

fn assert_same(a: &Engine, b: &Engine, ctx: &str) {
    assert_eq!(snapshot_rows(a), snapshot_rows(b), "{ctx}: rows diverged");
    assert_eq!(has_note(a), has_note(b), "{ctx}: schema diverged");
    assert_eq!(
        table_exists(a, "scratch2"),
        table_exists(b, "scratch2"),
        "{ctx}: DROP/RENAME diverged"
    );
    // Serial ids must be unique and strictly increasing in id order.
    let ids: Vec<i64> = snapshot_rows(a)
        .iter()
        .map(|r| r[0].as_deref().unwrap().parse::<i64>().unwrap())
        .collect();
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), ids.len(), "{ctx}: duplicate serial ids");
}

/// Ground truth: apply WAL records `1..=upto` to a fresh engine. The
/// WAL is the leader's committed statement history, so this is the
/// oracle the snapshot is checked against.
fn wal_prefix_engine(state: &Arc<ReplState>, upto: u64, dir: &Path) -> Arc<Engine> {
    let (engine, _oracle_state) = repl_engine(dir, ReplMode::Manual, Role::Replica, "oracle");
    let wal = state.wal().expect("leader wal");
    for seq in wal.first_seq().max(1)..=upto {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            engine
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("oracle apply seq {seq}: {e}"));
        }
    }
    engine
}

/// Mixed serial workload. Each INSERT uses a unique `qty` marker, so
/// the rows present in a snapshot identify the committed prefix.
fn mixed_workload() -> Vec<String> {
    let mut v = vec![
        "CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) \
         CLUSTER BY (sym)"
            .to_string(),
    ];
    for batch in 0..8 {
        let mut rows = String::new();
        for i in 0..3 {
            let n = batch * 3 + i;
            let day = if n % 2 == 0 { "11" } else { "12" };
            if !rows.is_empty() {
                rows.push_str(", ");
            }
            rows.push_str(&format!(
                "('2026-12-{day} 10:{:02}:00', 'S{}', {}.0, {n})",
                i,
                n % 4,
                n as f64
            ));
        }
        v.push(format!("INSERT INTO t (ts, sym, px, qty) VALUES {rows}"));
        if batch == 3 {
            // Tombstones must survive the snapshot cut.
            v.push("DELETE FROM t WHERE px < 2.0".to_string());
        }
        if batch == 5 {
            v.push("SEAL TABLE t".to_string());
        }
    }
    v.push("ALTER TABLE t ADD COLUMN note DOUBLE DEFAULT 2.5".to_string());
    v.push("CREATE TABLE scratch (ts TIMESTAMP, v LONG)".to_string());
    v.push("INSERT INTO scratch VALUES ('2026-12-11 00:00:00', 1)".to_string());
    v.push("ALTER TABLE scratch RENAME TO scratch2".to_string());
    v.push("DROP TABLE scratch2".to_string());
    v
}

/// Result of a load run: the committed statement history, all
/// snapshots taken concurrently, the leader's final seq, and its
/// still-live engine/state (kept alive so WAL readers work).
struct LoadResult {
    history: Vec<(u64, String)>,
    snaps: Vec<(SnapshotManifest, PathBuf)>,
    final_seq: u64,
    _leader: Arc<Engine>,
    state: Arc<ReplState>,
}

/// Run the workload with a writer thread while a snapshot thread takes
/// snapshots concurrently.
fn run_under_snapshots(base: &Path) -> LoadResult {
    let (leader, state) = repl_engine(&base.join("leader"), ReplMode::Manual, Role::Leader, "lead");
    let stmts = mixed_workload();
    let history = Arc::new(Mutex::new(Vec::<(u64, String)>::new()));
    let snaps = Arc::new(Mutex::new(Vec::<(SnapshotManifest, PathBuf)>::new()));
    let done = Arc::new(AtomicBool::new(false));
    let counter = Arc::new(AtomicU64::new(0));

    let writer = {
        let eng = Arc::clone(&leader);
        let st = Arc::clone(&state);
        let history = Arc::clone(&history);
        let done = Arc::clone(&done);
        thread::Builder::new()
            .name("writer".to_string())
            .spawn(move || {
                for sql in &stmts {
                    ok(&eng, sql);
                    let seq = st.applied_seq();
                    history.lock().expect("history").push((seq, sql.clone()));
                    thread::sleep(Duration::from_millis(2));
                }
                done.store(true, Ordering::Release);
            })
            .expect("spawn writer")
    };

    let snapshotter = {
        let eng = Arc::clone(&leader);
        let st = Arc::clone(&state);
        let snaps = Arc::clone(&snaps);
        let done = Arc::clone(&done);
        let counter = Arc::clone(&counter);
        let base = base.to_path_buf();
        thread::Builder::new()
            .name("snapshotter".to_string())
            .spawn(move || loop {
                let n = counter.fetch_add(1, Ordering::Relaxed);
                let dir = base.join(format!("snap-{n}"));
                let manifest = create_snapshot(&eng, &st, &dir).expect("create snapshot");
                snaps.lock().expect("snaps").push((manifest, dir));
                if done.load(Ordering::Acquire) {
                    break;
                }
                thread::sleep(Duration::from_millis(1));
            })
            .expect("spawn snapshotter")
    };

    writer.join().expect("writer thread");
    snapshotter.join().expect("snapshot thread");
    let history = Arc::try_unwrap(history)
        .expect("history arc")
        .into_inner()
        .unwrap();
    let snaps = Arc::try_unwrap(snaps)
        .expect("snaps arc")
        .into_inner()
        .unwrap();
    let final_seq = state.applied_seq();
    LoadResult {
        history,
        snaps,
        final_seq,
        _leader: leader,
        state,
    }
}

#[test]
fn leader_snapshot_under_mixed_load_matches_wal_prefix() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let base = tmp.path().to_path_buf();
    let LoadResult {
        history,
        snaps,
        final_seq: _,
        _leader,
        state,
    } = run_under_snapshots(&base);

    let boundaries: BTreeSet<u64> = history.iter().map(|(s, _)| *s).collect();
    // Every on-boundary snapshot is checked against the oracle, even
    // when several share a seq: two snapshots at the same seq taken at
    // different times can diverge from each other (a racing file walk
    // copying a half-published generation) while either one alone
    // matches the oracle — deduping by seq would hide exactly that.
    // File descriptors stay bounded because each iteration's engines
    // are dropped before the next opens (explicit drops below).
    let on_boundary: Vec<(SnapshotManifest, PathBuf)> = snaps
        .into_iter()
        .filter(|(m, _)| boundaries.contains(&m.seq))
        .collect();
    assert!(
        on_boundary.len() >= 3,
        "expected several snapshots at statement boundaries, got {}",
        on_boundary.len()
    );

    for (i, (manifest, dir)) in on_boundary.iter().enumerate() {
        let oracle_dir = base.join(format!("oracle-{i}"));
        let oracle = wal_prefix_engine(&state, manifest.seq, &oracle_dir);
        let snap = Engine::open(dir).expect("open snapshot tree");
        assert_same(
            &snap,
            &oracle,
            &format!("snapshot seq {} (boundary {i})", manifest.seq),
        );
        // The prefix identified by the seq must be the statement whose
        // applied_seq equals it (the gate cuts at statement boundaries).
        let prefix_len = history
            .iter()
            .position(|(s, _)| *s == manifest.seq)
            .unwrap()
            + 1;
        assert!(
            prefix_len >= 1 && prefix_len <= history.len(),
            "prefix {prefix_len} outside history"
        );
        // Bound open files/mmaps per iteration (see the dedup note
        // above): close this snapshot + oracle before opening the next.
        drop(snap);
        drop(oracle);
    }
}

#[test]
fn follower_bootstrapped_under_load_converges_and_keeps_sequence() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let base = tmp.path().to_path_buf();
    let LoadResult {
        history,
        snaps,
        final_seq,
        _leader,
        state,
    } = run_under_snapshots(&base);

    // Pick a boundary snapshot after the DELETE and SEAL have landed
    // (so the cut exercises tombstones and a sealed layout) but before
    // the leader's tail.
    let delete_seq = history
        .iter()
        .find(|(_, sql)| sql.starts_with("DELETE"))
        .map(|(s, _)| *s)
        .expect("delete in history");
    let mut chosen: Option<(&SnapshotManifest, &PathBuf)> = None;
    for (m, dir) in &snaps {
        if m.seq >= delete_seq && m.seq < final_seq {
            chosen = Some((m, dir));
        }
    }
    let (manifest, snap_dir) = chosen.expect("a mid-load snapshot after the DELETE");

    let bootstrap_oracle = wal_prefix_engine(&state, manifest.seq, &base.join("boot-oracle"));
    let final_oracle = wal_prefix_engine(&state, final_seq, &base.join("final-oracle"));

    let (follower, fstate) = repl_engine(
        &base.join("follower"),
        ReplMode::Manual,
        Role::Replica,
        "follower",
    );
    install_snapshot(&follower, &fstate, snap_dir, manifest, false).expect("install snapshot");
    assert_same(
        &follower,
        &bootstrap_oracle,
        "bootstrapped follower at snapshot seq",
    );
    // Bootstrapped rows must be exactly the committed prefix: the
    // deleted rows (px < 2.0) are gone, the DELETE's own rows never
    // resurrect, and the serial ids are unique.
    assert!(
        !snapshot_rows(&follower)
            .iter()
            .any(|r| r[3].as_deref().unwrap().parse::<f64>().unwrap() < 2.0),
        "deleted rows resurrected in the bootstrapped follower"
    );

    // Replay the tail from the snapshot base; the follower must
    // converge to the same state as the leader's full WAL replay.
    let wal = state.wal().expect("wal");
    for seq in manifest.seq + 1..=final_seq {
        if let Some(rec) = wal.read_at(seq).expect("read tail") {
            follower
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("follower tail seq {seq}: {e}"));
        }
    }
    assert_same(&follower, &final_oracle, "follower after WAL catch-up");

    // Promotion keeps the serial high-water: no duplicate id.
    fstate.set_role(Role::Leader).expect("promote follower");
    ok(
        &follower,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-13 10:00:00', 'NEW', 1.0, 9999)",
    );
    let ids: Vec<i64> = snapshot_rows(&follower)
        .iter()
        .map(|r| r[0].as_deref().unwrap().parse::<i64>().unwrap())
        .collect();
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(
        sorted.len(),
        ids.len(),
        "promoted follower reused a serial id"
    );
    assert!(
        snapshot_rows(&follower)
            .iter()
            .any(|r| r[4].as_deref() == Some("9999")),
        "new row (qty 9999) missing after promotion"
    );
}

/// A snapshot cut *before* a DELETE commit installs the pre-delete
/// state; replaying the WAL tail (which contains that DeleteCommit)
/// lands the tombstones and converges to the leader's post-delete
/// state. This is the "seq < DeleteCommit" half of design §14.1/§14.4
/// and task 10's first proving test. The complement (snapshot ≥ commit
/// carries pointer+bitmap) is covered by
/// `follower_bootstrapped_under_load_converges_and_keeps_sequence`
/// and by `delete_snapshot_carries_tombstones_excludes_staging`.
#[test]
fn snapshot_before_delete_commit_replays_to_post_delete() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let base = tmp.path().to_path_buf();
    let LoadResult {
        history,
        snaps,
        final_seq,
        _leader,
        state,
    } = run_under_snapshots(&base);

    let delete_seq = history
        .iter()
        .find(|(_, sql)| sql.starts_with("DELETE"))
        .map(|(s, _)| *s)
        .expect("DELETE in history");
    let first_insert_seq = history
        .iter()
        .find(|(_, sql)| sql.starts_with("INSERT"))
        .map(|(s, _)| *s)
        .expect("INSERT in history");
    // Pre-delete but after the table has rows, so both the pre- and
    // post-delete states are observable.
    let chosen = snaps
        .iter()
        .find(|(m, _)| m.seq >= first_insert_seq && m.seq < delete_seq)
        .expect("a snapshot between the first INSERT and the DELETE");
    let (manifest, snap_dir) = chosen;

    let final_oracle = wal_prefix_engine(&state, final_seq, &base.join("final-oracle"));
    let (follower, fstate) = repl_engine(
        &base.join("pre-delete-follower"),
        ReplMode::Manual,
        Role::Replica,
        "pre-delete-follower",
    );
    install_snapshot(&follower, &fstate, snap_dir, manifest, false).expect("install pre-delete");
    assert_eq!(
        fstate.applied_seq(),
        manifest.seq,
        "install must rest the WAL at the snapshot base"
    );

    // Pre-delete state: the two px < 2.0 rows are still live, and the
    // follower's prefix matches an oracle at exactly the snapshot seq.
    assert!(
        scalar_count(&follower, "SELECT COUNT(*) FROM t WHERE px < 2.0") > 0,
        "pre-delete snapshot already carries the tombstones"
    );
    let prefix_oracle = wal_prefix_engine(&state, manifest.seq, &base.join("prefix-oracle"));
    assert_same(&follower, &prefix_oracle, "pre-delete snapshot");
    assert_ne!(
        snapshot_rows(&follower),
        snapshot_rows(&final_oracle),
        "pre-delete snapshot must differ from the post-delete state"
    );

    // Replay the tail, including the DeleteCommit, and converge.
    let wal = state.wal().expect("leader wal");
    for seq in manifest.seq + 1..=final_seq {
        if let Some(rec) = wal.read_at(seq).expect("read tail") {
            follower
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("tail seq {seq}: {e}"));
        }
    }
    assert_same(&follower, &final_oracle, "after replaying the DeleteCommit");
    assert_eq!(
        scalar_count(&follower, "SELECT COUNT(*) FROM t WHERE px < 2.0"),
        0,
        "replayed DeleteCommit must remove the px<2 rows"
    );
}

fn scalar_count(engine: &Engine, sql: &str) -> i64 {
    match engine.execute(sql).expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count {other:?}"),
        },
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

/// Interrupted bootstrap: inject a parent-directory sync failure at
/// each stage of the root swap. The install must fail, leave the old
/// root serving its data with a WAL attached, and succeed on retry.
#[test]
fn interrupted_snapshot_bootstrap_rolls_back_and_recovers() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(
        &tmp.path().join("leader"),
        ReplMode::Manual,
        Role::Leader,
        "lead",
    );
    ok(&leader, CREATE_COPY);
    ok(
        &leader,
        "INSERT INTO c (ts, sym, px) VALUES ('2026-12-11 10:00:00', 'A', 1.0), \
         ('2026-12-11 10:00:01', 'B', 2.0)",
    );
    let (follower, fstate) = repl_engine(
        &tmp.path().join("follower"),
        ReplMode::Manual,
        Role::Replica,
        "follower",
    );
    seed_old_table(&follower);
    assert_eq!(copy_count(&follower), 2, "follower seed rows");

    for (i, fail_after) in [0i64, 1i64].into_iter().enumerate() {
        // A post-rename failure consumes the incoming tree (it is
        // moved aside and deleted), so each fault needs a fresh copy.
        let snap_dir = tmp.path().join(format!("snap-{i}"));
        let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot");
        set_snapshot_parent_sync_fault(fail_after);
        let err = install_snapshot(&follower, &fstate, &snap_dir, &manifest, false);
        set_snapshot_parent_sync_fault(-1);
        assert!(
            err.is_err(),
            "install must fail with parent-sync fault at {fail_after}"
        );
        assert_eq!(
            copy_count(&follower),
            2,
            "failed install must roll back to the old root (fault {fail_after})"
        );
        assert!(
            fstate.wal().is_some(),
            "WAL must stay attached after rollback"
        );
        assert!(
            tmp.path().join("follower").join(".lock").exists(),
            "engine must hold the old root lock after rollback"
        );
    }

    // Retry succeeds and installs the leader's data.
    let snap_dir = tmp.path().join("snap-retry");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot for retry");
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false).expect("retry install");
    assert_eq!(copy_count(&follower), 2);
    assert!(table_exists(&follower, "c"), "leader table installed");
}

const CREATE_COPY: &str = "CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, px DOUBLE)";

fn copy_count(engine: &Engine) -> i64 {
    match engine.execute("SELECT COUNT(*) FROM c").expect("count c") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count: {other:?}"),
        },
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seed_old_table(engine: &Engine) {
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("px", ColumnType::Float).expect("px"),
    ];
    let d = Date::new(2026, 12, 11).expect("date");
    let base = 1_765_440_000_000_000_000i64;
    engine
        .apply_log_record(&LogRecord::new(
            1,
            1,
            esuyo_tsdb::RecordKind::CreateTable {
                name: "c".to_string(),
                schema,
                cluster_by: None,
                primary_key: Vec::new(),
            },
        ))
        .expect("old create");
    engine
        .apply_log_record(&LogRecord::new(
            2,
            1,
            esuyo_tsdb::RecordKind::Append {
                table: "c".to_string(),
                date: d,
                start_row: 0,
                columns: vec![
                    ColumnData::Timestamp(vec![base, base + 1]),
                    ColumnData::Float(vec![10.0, 20.0]),
                ],
            },
        ))
        .expect("old append");
}

/// A corrupt incoming tree is detected by the manifest CRC check
/// before any root rename: the old root is untouched and a repaired
/// copy installs cleanly.
#[test]
fn corrupt_snapshot_detected_before_swap_and_recoverable() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(
        &tmp.path().join("leader"),
        ReplMode::Manual,
        Role::Leader,
        "lead",
    );
    ok(&leader, CREATE_COPY);
    ok(
        &leader,
        "INSERT INTO c (ts, sym, px) VALUES ('2026-12-11 10:00:00', 'A', 1.0)",
    );
    let snap_dir = tmp.path().join("snap");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot");

    let (follower, fstate) = repl_engine(
        &tmp.path().join("follower"),
        ReplMode::Manual,
        Role::Replica,
        "follower",
    );
    seed_old_table(&follower);

    // Flip a byte in a file listed by the manifest.
    let victim = manifest
        .entries
        .iter()
        .find(|e| (e.path.ends_with("/px") || e.path == "px") && e.len > 0)
        .expect("a non-empty px column file")
        .path
        .clone();
    let path = snap_dir.join(&victim);
    let mut bytes = fs::read(&path).expect("read victim");
    bytes[0] ^= 0xFF;
    fs::write(&path, &bytes).expect("corrupt victim");

    let err = install_snapshot(&follower, &fstate, &snap_dir, &manifest, false);
    assert!(err.is_err(), "corrupt snapshot must be refused");
    assert_eq!(
        copy_count(&follower),
        2,
        "old root untouched on corrupt data"
    );
    assert!(table_exists(&follower, "c"));

    // Repair and retry (undo the single flipped byte).
    bytes[0] ^= 0xFF;
    fs::write(&path, &bytes).expect("repair");
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false).expect("retry install");
    assert_eq!(
        copy_count(&follower),
        1,
        "leader row installed after repair"
    );
}

/// An open COPY at snapshot time: staging rows are invisible in the
/// snapshot, and replaying the commit/abort publishes exactly the
/// committed rows and discards the aborted tail — no resurrection.
#[test]
fn snapshot_during_open_copy_no_resurrection() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(
        &tmp.path().join("leader"),
        ReplMode::Manual,
        Role::Leader,
        "lead",
    );
    ok(
        &leader,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    ok(
        &leader,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'A', 1.0, 1), \
         ('2026-12-11 10:00:01', 'B', 2.0, 2)",
    );

    let begin = leader
        .log_and_apply(RecordKind::TxBegin {
            txid: 900,
            table: "trades".to_string(),
            schema_version: 1,
            purpose: TxPurpose::Copy,
        })
        .expect("begin");
    let cols = |rows: &[(i64, &str, f64, i64)]| {
        vec![
            ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
            ColumnData::SymbolStr(rows.iter().map(|r| Some(r.1.to_string())).collect()),
            ColumnData::Float(rows.iter().map(|r| r.2).collect()),
            ColumnData::Long(rows.iter().map(|r| r.3).collect()),
        ]
    };
    let chunk = leader
        .log_and_apply(RecordKind::TxChunk {
            txid: 900,
            chunk_seq: 0,
            partitions: vec![TxPartitionChunk {
                date: Date::new(2026, 12, 11).expect("date"),
                placement: TxPlacement::Segment,
                start_row: 0,
                columns: cols(&[(1_765_440_000_000_000_100, "S", 3.0, 3)]),
            }],
        })
        .expect("chunk");
    assert_eq!(lstate.blocked_before_seq(), begin.seq, "blocked at BEGIN");

    let snap_dir = tmp.path().join("snap");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot");
    assert_eq!(
        manifest.seq,
        begin.seq - 1,
        "manifest seq is blocked-durable"
    );
    assert_eq!(manifest.open_tx.len(), 1);

    let (follower, fstate) = repl_engine(
        &tmp.path().join("follower"),
        ReplMode::Manual,
        Role::Replica,
        "follower",
    );
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false).expect("install");
    let count = |e: &Engine| -> i64 {
        match e.execute("SELECT COUNT(*) FROM trades").expect("count") {
            QueryResult::Rows(rs) => match rs.rows()[0][0] {
                Value::Long(n) => n,
                ref other => panic!("unexpected {other:?}"),
            },
            other => panic!("expected rows, got {other:?}"),
        }
    };
    assert_eq!(count(&follower), 2, "staged COPY row must stay invisible");

    // Leader aborts; the follower replays BEGIN/CHUNK/ABORT and must
    // keep exactly the two committed rows.
    let abort = leader
        .log_and_apply(RecordKind::TxAbort { txid: 900 })
        .expect("abort");
    for rec in [&begin, &chunk, &abort] {
        follower.apply_log_record(rec).expect("replay tx record");
    }
    assert_eq!(count(&follower), 2, "aborted COPY must not resurrect");
    assert_eq!(count(&leader), 2);
}

/// A committed COPY at snapshot time: the snapshot carries the
/// committed rows and the sequence high-water; replaying the WAL into
/// a fresh engine reproduces the same state.
#[tokio::test(flavor = "multi_thread")]
async fn committed_copy_snapshot_matches_wal_history() {
    use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
    use futures::SinkExt;

    let tmp = tempfile::tempdir().expect("tempdir");
    let (leader, state) = repl_engine(
        &tmp.path().join("leader"),
        ReplMode::Manual,
        Role::Leader,
        "lead",
    );
    ok(
        &leader,
        "CREATE TABLE cp (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    let pg = pg_start(
        Arc::clone(&leader),
        PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            copy_chunk_rows: 3,
            ..Default::default()
        },
    )
    .await
    .expect("pg start");
    let addr = pg.local_addr();
    let mut cfg = tokio_postgres::Config::new();
    cfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let stmt = client.prepare("COPY cp FROM STDIN").await.expect("prepare");
    let sink = client.copy_in(&stmt).await.expect("copy_in");
    tokio::pin!(sink);
    let mut payload = String::new();
    for i in 0..7 {
        payload.push_str(&format!(
            "2026-12-11 10:00:{:02}\tS{}\t{}.0\n",
            i,
            i % 3,
            i as f64
        ));
    }
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(payload.as_bytes()))
        .await
        .expect("send copy");
    assert_eq!(sink.as_mut().finish().await.expect("finish copy"), 7);
    drop(client);

    let seq = state.applied_seq();
    let snap_dir = tmp.path().join("snap");
    let manifest = create_snapshot(&leader, &state, &snap_dir).expect("snapshot");
    assert_eq!(manifest.seq, seq, "committed COPY cuts at its commit seq");

    let oracle = wal_prefix_engine(&state, seq, &tmp.path().join("oracle"));
    let snap = Engine::open(&snap_dir).expect("open snapshot tree");
    let rows = |e: &Engine| match e
        .execute("SELECT ts, sym, px FROM cp ORDER BY ts")
        .expect("sel")
    {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(
        rows(&snap),
        rows(&oracle),
        "COPY snapshot matches WAL history"
    );
    assert_eq!(rows(&snap).len(), 7);
    // Round 4 (#514): snapshot install takes an exclusive directory
    // lock on the incoming tree before renaming it, so the oracle
    // engine holding this tree as its hot root must be dropped
    // first (a live owner of the incoming inode refuses the install).
    drop(snap);

    // Bootstrap a follower from the snapshot and replay the tail (none
    // beyond the copy here) — it must be identical.
    let (follower, fstate) = repl_engine(
        &tmp.path().join("follower"),
        ReplMode::Manual,
        Role::Replica,
        "follower",
    );
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false).expect("install");
    assert_eq!(rows(&follower), rows(&oracle));
    pg.shutdown().await;
}

/// Issue #601: a snapshot installed on a fresh follower must carry
/// the leader's role catalog (roles, memberships, grants), the
/// standalone-sequence definitions in it, and the sibling root
/// catalogs (views, functions). The snapshot ships no WAL, and the
/// install resets the follower WAL to the snapshot seq, so anything
/// the leader only ever had in memory (or only in compacted-away
/// WAL records) would be silently lost.
#[test]
fn snapshot_install_carries_roles_grants_sequence_view_function_601() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(
        &tmp.path().join("leader"),
        ReplMode::Manual,
        Role::Leader,
        "lead601",
    );
    ok(&leader, "CREATE TABLE rt (ts TIMESTAMP, a INT)");
    ok(
        &leader,
        "INSERT INTO rt VALUES ('2026-12-11 10:00:00', 1), \
         ('2026-12-11 11:00:00', 2)",
    );
    ok(&leader, "CREATE ROLE analyst601 NOLOGIN");
    ok(
        &leader,
        "CREATE ROLE alice601 LOGIN PASSWORD 'Str0ng!Passw0rd'",
    );
    ok(&leader, "GRANT analyst601 TO alice601");
    ok(&leader, "GRANT SELECT ON rt TO analyst601");
    ok(&leader, "ALTER ROLE alice601 SET statement_timeout = '5s'");
    ok(&leader, "CREATE SEQUENCE seq601 START WITH 10");
    ok(&leader, "SELECT nextval('seq601')");
    ok(&leader, "CREATE VIEW v601 AS SELECT a FROM rt");
    ok(
        &leader,
        "CREATE FUNCTION f601(x LONG) RETURNS LONG AS $$ x * 2 $$",
    );

    let (follower, fstate) = repl_engine(
        &tmp.path().join("follower"),
        ReplMode::Manual,
        Role::Replica,
        "follower601",
    );
    let snap_dir = tmp.path().join("snap601");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot");
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false).expect("install");

    let names: Vec<String> = match follower
        .execute("SELECT rolname FROM pg_roles ORDER BY rolname")
        .expect("pg_roles on follower")
    {
        QueryResult::Rows(rs) => rs
            .to_text_rows()
            .iter()
            .filter_map(|r| r.first().cloned().flatten())
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    };
    for want in ["alice601", "analyst601"] {
        assert!(
            names.iter().any(|n| n == want),
            "follower pg_roles missing {want} after snapshot install: {names:?}"
        );
    }
    let r = follower
        .execute_as_user(
            "SELECT has_table_privilege('rt', 'SELECT')",
            9601,
            "alice601",
        )
        .expect("has_table_privilege as alice601 on follower");
    match r {
        QueryResult::Rows(rs) => assert_eq!(
            rs.to_text_rows()[0][0].as_deref(),
            Some("t"),
            "alice601 must hold SELECT on rt via analyst601 on the follower"
        ),
        other => panic!("expected rows, got {other:?}"),
    }
    let follower_root = follower.root().expect("disk engine root");
    let roles_text = fs::read_to_string(follower_root.join(".roles"))
        .expect(".roles readable at follower root after install");
    assert!(
        roles_text.contains("ROLEGUC\talice601\tstatement_timeout\t5s"),
        "per-role GUC missing from installed .roles:\n{roles_text}"
    );
    assert_eq!(
        match follower
            .execute("SELECT COUNT(*) FROM v601")
            .expect("view on follower")
        {
            QueryResult::Rows(rs) => rs.to_text_rows()[0][0].clone(),
            other => panic!("expected rows, got {other:?}"),
        }
        .as_deref(),
        Some("2"),
        "view v601 must survive snapshot install"
    );
    assert_eq!(
        match follower
            .execute("SELECT f601(21)")
            .expect("function on follower")
        {
            QueryResult::Rows(rs) => rs.to_text_rows()[0][0].clone(),
            other => panic!("expected rows, got {other:?}"),
        }
        .as_deref(),
        Some("42"),
        "function f601 must survive snapshot install"
    );
    // The sequence definition + high-water survived too: after
    // promotion the follower can hand out the next value (never a
    // restart at the leader's first value, 10). (nextval before
    // promotion is a write and the replica rightly rejects it.)
    let _ = fstate.set_role(Role::Leader);
    let next = match follower
        .execute("SELECT nextval('seq601')")
        .expect("nextval on promoted follower")
    {
        QueryResult::Rows(rs) => rs.to_text_rows()[0][0].clone().expect("value"),
        other => panic!("expected rows, got {other:?}"),
    };
    assert!(
        next.parse::<i64>().expect("numeric") > 10,
        "seq601 restarted on follower (nextval={next})"
    );
    eprintln!("snapshot-install-601 cases examined: N=1 create+install+carry-oracle");
}
