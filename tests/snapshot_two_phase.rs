//! Adversarial two-phase snapshot tests (snapshot-e2e review).
//!
//! `create_snapshot` captures a consistent cut under lock (phase 1),
//! drops the barrier/write lock, and copies append-only prefixes
//! while append-class applies keep flowing (phase 2). These tests
//! race every record class that can land during that copy — same-
//! table appends with brand-new symbols and variable-numeric pairs,
//! Segment/InPlace COPY chunks (commit and abort), chunked
//! DELETE/UPDATE, VACUUM/COMPRESS, ALTER/SEAL/CREATE/RENAME/DROP —
//! and check the invariant a follower depends on: the installed
//! snapshot equals the WAL prefix at `manifest.seq` exactly (rows,
//! schema, serial uniqueness), and replaying the leader WAL tail
//! converges byte-for-byte at the logical level to the leader (no
//! torn, lost, or doubled records).
//!
//! Install-side regressions covered here: installing a snapshot
//! OLDER than the follower's applied seq must rewind the persisted
//! watermark to the snapshot base (a monotonic advance wedges the
//! follower at the snapshot count after restart), and a live
//! trunc-capped generation file vanishing mid-copy must fail the
//! snapshot while a superseded generation vanishing is tolerated.

#![cfg(feature = "server")]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;

use esuyo_tsdb::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};
use esuyo_tsdb::repl::snapshot::{
    create_snapshot, install_snapshot, set_snapshot_phase2_vanish_fault, SnapshotManifest,
};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    ColumnData, Engine, EngineOptions, QueryResult, RecordKind, ReplConfig, ReplMode, ReplState,
    Value,
};

fn repl_engine(
    root: &Path,
    mode: ReplMode,
    role: Role,
    node: &str,
) -> (Arc<Engine>, Arc<ReplState>) {
    std::fs::create_dir_all(root).expect("root dir");
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            mode,
            node_id: node.to_string(),
            initial_role: Some(role),
            ..Default::default()
        },
    )
    .expect("repl state");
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

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("select") {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

/// Wait for all bg seal/vacuum/compress publishes under `root` to
/// land, so a comparison reads settled durable state (#477).
fn settle_engine(root: &Path) {
    esuyo_tsdb::bg_vacuum::wait_all_settled(root);
    esuyo_tsdb::bg_compress::wait_all_settled(root);
    esuyo_tsdb::bg_seal::wait_all_settled(root);
}

fn count(engine: &Engine, table: &str) -> i64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .expect("count")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count {other:?}"),
        },
        other => panic!("unexpected result {other:?}"),
    }
}

fn table_exists(engine: &Engine, table: &str) -> bool {
    engine
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .is_ok()
}

fn has_note(engine: &Engine) -> bool {
    engine.execute("SELECT note FROM t LIMIT 1").is_ok()
}

/// Logical contents of table `t` (schema-stable across ADD COLUMN).
fn t_rows(engine: &Engine) -> Vec<Vec<Option<String>>> {
    text_rows(engine, "SELECT id, sym, px, qty FROM t ORDER BY id")
}

fn assert_t_same(a: &Engine, b: &Engine, ctx: &str) {
    assert_eq!(t_rows(a), t_rows(b), "{ctx}: t rows diverged");
    assert_eq!(has_note(a), has_note(b), "{ctx}: t schema diverged");
    assert_eq!(
        table_exists(a, "scratch2"),
        table_exists(b, "scratch2"),
        "{ctx}: scratch2 existence diverged"
    );
    let ids: Vec<i64> = t_rows(a)
        .iter()
        .map(|r| r[0].as_deref().unwrap().parse::<i64>().unwrap())
        .collect();
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), ids.len(), "{ctx}: duplicate serial ids");
}

fn copy_tree(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("copy dest");
    for entry in std::fs::read_dir(src).expect("copy src") {
        let entry = entry.expect("copy entry");
        let to = dst.join(entry.file_name());
        if entry.path().is_dir() {
            copy_tree(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).expect("copy file");
        }
    }
}

/// Ground truth: apply leader WAL records `1..=upto` to a fresh engine.
fn wal_prefix_engine(state: &Arc<ReplState>, upto: u64, dir: &Path) -> Arc<Engine> {
    let (engine, _st) = repl_engine(dir, ReplMode::Manual, Role::Replica, "oracle");
    replay_range(&engine, state, 1, upto);
    engine
}

fn replay_range(engine: &Engine, leader_state: &Arc<ReplState>, from: u64, to: u64) {
    let wal = leader_state.wal().expect("leader wal");
    for seq in from.max(1)..=to {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            engine
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("apply seq {seq}: {e}"));
        }
    }
}

/// Install a copy of `snap_dir` on a fresh follower; assert it equals
/// the WAL prefix at `manifest.seq`, then replay the leader tail to
/// `final_seq` and assert exact convergence with the leader.
fn assert_install_prefix_then_tail(
    base: &Path,
    label: &str,
    leader: &Engine,
    leader_state: &Arc<ReplState>,
    manifest: &SnapshotManifest,
    snap_dir: &Path,
    final_seq: u64,
) {
    let install_dir = base.join(format!("{label}-install"));
    copy_tree(snap_dir, &install_dir);
    let (follower, fstate) = repl_engine(
        &base.join(format!("{label}-follower")),
        ReplMode::Manual,
        Role::Replica,
        &format!("{label}-follower"),
    );
    install_snapshot(&follower, &fstate, &install_dir, manifest, false).expect("install snapshot");
    assert_eq!(
        fstate.applied_seq(),
        manifest.seq,
        "{label}: installed watermark must rest at the snapshot base"
    );
    let oracle = wal_prefix_engine(
        leader_state,
        manifest.seq,
        &base.join(format!("{label}-oracle")),
    );
    // Durable-state comparison (#477): settle bg seal/vacuum/compress
    // publishes on both engines before reading. A record's apply only
    // SCHEDULES its bg publish; reading while that publish flips the
    // generation can observe a transient mix (wrong rows or a missing
    // column file) even though the settled durable state converges —
    // leader statements wait their own publishes, replay applies do
    // not. The invariant under test is settled-state equality.
    settle_engine(&base.join(format!("{label}-oracle")));
    settle_engine(&base.join(format!("{label}-follower")));
    assert_t_same(&follower, &oracle, &format!("{label} at snapshot seq"));
    drop(oracle);
    replay_range(&follower, leader_state, manifest.seq + 1, final_seq);
    settle_engine(&base.join(format!("{label}-follower")));
    if t_rows(&follower) != t_rows(leader) {
        // Divergence dump (#477): the cut point plus the tail record
        // kinds identify which replayed record garbles the tree.
        let wal = leader_state.wal().expect("leader wal");
        let mut kinds = Vec::new();
        for seq in 1..=final_seq {
            match wal.read_at(seq) {
                Ok(Some(rec)) => kinds.push(
                    format!("{seq}:{:?}", rec.kind)
                        .chars()
                        .take(60)
                        .collect::<String>(),
                ),
                Ok(None) => kinds.push(format!("{seq}:<none>")),
                Err(e) => kinds.push(format!("{seq}:<err {e}>")),
            }
        }
        let mut qty_files = Vec::new();
        for (who, root) in [
            ("follower", base.join(format!("{label}-follower"))),
            (
                "leader",
                leader.root().unwrap_or(Path::new("?")).to_path_buf(),
            ),
        ] {
            fn visit(dir: &Path, who: &str, out: &mut Vec<String>) {
                if let Ok(rd) = std::fs::read_dir(dir) {
                    for e in rd.flatten() {
                        let p = e.path();
                        if p.is_dir() {
                            visit(&p, who, out);
                        } else if p
                            .file_name()
                            .map(|n| n.to_string_lossy().starts_with("qty"))
                            .unwrap_or(false)
                        {
                            out.push(format!(
                                "{who}:{} len={}",
                                p.display(),
                                std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0)
                            ));
                        }
                    }
                }
            }
            visit(&root, who, &mut qty_files);
        }
        panic!(
            "DIVERGE477 label={label} manifest_seq={} term={} visible={:?} open_tx={:?} final_seq={} follower_applied={} leader_applied={}\nWAL:\n{}\nQTYFILES:\n{}",
            manifest.seq, manifest.term, manifest.visible, manifest.open_tx, final_seq,
            fstate.applied_seq(), leader_state.applied_seq(), kinds.join("\n"), qty_files.join("\n")
        );
    }
    assert_t_same(&follower, leader, &format!("{label} after WAL catch-up"));
}

/// `t` seed: CREATE + batches of `per_batch` rows until `total`.
fn seed_t(engine: &Engine, total: u64, per_batch: u64) {
    ok(
        engine,
        "CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) \
         CLUSTER BY (sym)",
    );
    let mut start = 0u64;
    while start < total {
        let n = per_batch.min(total - start);
        let mut rows = String::new();
        for i in 0..n {
            let q = start + i;
            let day = if q.is_multiple_of(2) { "11" } else { "12" };
            if !rows.is_empty() {
                rows.push_str(", ");
            }
            rows.push_str(&format!(
                "('2026-12-{day} 10:{:02}:00', 'S{}', {}.0, {q})",
                (q / 60) % 60,
                q % 4,
                q as f64
            ));
        }
        ok(
            engine,
            &format!("INSERT INTO t (ts, sym, px, qty) VALUES {rows}"),
        );
        start += n;
    }
}

// ---------------------------------------------------------------------
// Install older snapshot: watermark must rewind, gap must replay.
// ---------------------------------------------------------------------

struct OlderInstall {
    _base: tempfile::TempDir,
    leader: Arc<Engine>,
    lstate: Arc<ReplState>,
    snap_seq: u64,
    final_seq: u64,
    snap_copy: PathBuf,
    manifest: SnapshotManifest,
    rows_at_snap: Vec<Vec<Option<String>>>,
}

fn older_install_scenario() -> OlderInstall {
    let base = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(
        &base.path().join("leader"),
        ReplMode::Manual,
        Role::Leader,
        "lead",
    );
    seed_t(&leader, 6, 3); // CREATE + 2 batches
    let snap_dir = base.path().join("snap-old");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot A");
    let rows_at_snap = t_rows(&leader);
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES \
         ('2026-12-11 11:00:00', 'B1', 100.0, 100), ('2026-12-11 11:01:00', 'B2', 101.0, 101)",
    );
    let snap_seq = manifest.seq;
    let final_seq = lstate.applied_seq();
    assert!(final_seq > snap_seq, "tail must exist past the snapshot");
    let snap_copy = base.path().join("snap-old-copy");
    copy_tree(&snap_dir, &snap_copy);
    OlderInstall {
        _base: base,
        leader,
        lstate,
        snap_seq,
        final_seq,
        snap_copy,
        manifest,
        rows_at_snap,
    }
}

fn persisted_applied_seq(repl_root: &Path) -> u64 {
    let text = std::fs::read_to_string(repl_root.join(".repl_state")).expect("read repl_state");
    for line in text.lines() {
        if let Some(v) = line.trim().strip_prefix("applied_seq=") {
            return v.trim().parse().expect("applied_seq value");
        }
    }
    panic!("applied_seq missing from .repl_state:\n{text}");
}

#[test]
fn install_older_snapshot_rewinds_applied_watermark() {
    let fx = older_install_scenario();
    let froot = fx._base.path().join("follower");
    let (follower, fstate) = repl_engine(&froot, ReplMode::Manual, Role::Replica, "follower");
    // Follower already applied the whole leader history...
    replay_range(&follower, &fx.lstate, 1, fx.final_seq);
    assert_eq!(fstate.applied_seq(), fx.final_seq);
    assert_eq!(t_rows(&follower), t_rows(&fx.leader));

    // ...then a duplicate/cached OLDER snapshot is installed.
    install_snapshot(&follower, &fstate, &fx.snap_copy, &fx.manifest, false)
        .expect("install older snapshot");
    // The watermark must rest at exactly the snapshot base, in memory
    // and on disk; keeping the old higher value claims the gap
    // records are applied when the installed tree lacks them.
    assert_eq!(
        fstate.applied_seq(),
        fx.snap_seq,
        "applied_seq must rewind to the installed snapshot seq"
    );
    assert_eq!(
        persisted_applied_seq(&froot),
        fx.snap_seq,
        "persisted applied_seq must rewind with the installed tree"
    );
    assert_eq!(
        t_rows(&follower),
        fx.rows_at_snap,
        "installed tree must be exactly the snapshot-time rows"
    );

    // Replaying the gap converges exactly: nothing lost, nothing doubled.
    replay_range(&follower, &fx.lstate, fx.snap_seq + 1, fx.final_seq);
    assert_eq!(t_rows(&follower), t_rows(&fx.leader));
}

#[test]
fn install_then_restart_mid_catchup_replays_from_snapshot_base() {
    let fx = older_install_scenario();
    let froot = fx._base.path().join("follower");
    let (follower, fstate) = repl_engine(&froot, ReplMode::Manual, Role::Replica, "follower");
    replay_range(&follower, &fx.lstate, 1, fx.final_seq);
    install_snapshot(&follower, &fstate, &fx.snap_copy, &fx.manifest, false)
        .expect("install older snapshot");
    assert_eq!(fstate.applied_seq(), fx.snap_seq);

    // Apply only the first tail record, persist, and restart.
    replay_range(&follower, &fx.lstate, fx.snap_seq + 1, fx.snap_seq + 1);
    fstate.persist_state().expect("persist mid-catchup");
    follower.abandon_replication();
    drop(follower);
    drop(fstate);

    let (reopened, rstate) = repl_engine(&froot, ReplMode::Manual, Role::Replica, "follower");
    assert_eq!(
        rstate.applied_seq(),
        fx.snap_seq + 1,
        "restart must resume from the persisted mid-catchup watermark"
    );
    // Finish catch-up from the snapshot base: redo is positional, so
    // replaying the full tail (including the pre-restart record)
    // must still converge without doubles.
    replay_range(&reopened, &fx.lstate, fx.snap_seq + 1, fx.final_seq);
    assert_eq!(t_rows(&reopened), t_rows(&fx.leader));
    assert_eq!(count(&reopened, "t"), 8);
}

// ---------------------------------------------------------------------
// Concurrent same-table appends: new symbols + variable numerics.
// ---------------------------------------------------------------------

fn vt_rows(engine: &Engine) -> Vec<Vec<Option<String>>> {
    text_rows(engine, "SELECT sym, v, qty FROM vt ORDER BY qty")
}

#[test]
fn concurrent_appends_new_symbols_and_varnum_match_wal_prefix() {
    let base = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(
        &base.path().join("leader"),
        ReplMode::Manual,
        Role::Leader,
        "lead",
    );
    ok(
        &leader,
        "CREATE TABLE vt (ts TIMESTAMP, sym SYMBOL, v NUMERIC, qty LONG)",
    );
    // Seed with old symbols and a mix of small/wide variable values.
    for batch in 0..6u64 {
        let mut rows = String::new();
        for i in 0..500u64 {
            let q = batch * 500 + i;
            if !rows.is_empty() {
                rows.push_str(", ");
            }
            let v = if q % 97 == 0 {
                "1234567890123456789012345678901234567890.01".to_string()
            } else {
                format!("{}.5", q as f64)
            };
            rows.push_str(&format!(
                "('2026-12-11 10:{:02}:{:02}', 'OLD{}', '{v}', {q})",
                (q / 60) % 60,
                q % 60,
                q % 3
            ));
        }
        ok(&leader, &format!("INSERT INTO vt VALUES {rows}"));
    }
    let seeded = count(&leader, "vt");

    let done = Arc::new(AtomicBool::new(false));
    let writer_count = Arc::new(AtomicU64::new(0));
    let writer = {
        let eng = Arc::clone(&leader);
        let done = Arc::clone(&done);
        let wc = Arc::clone(&writer_count);
        thread::spawn(move || {
            let mut i = 0u64;
            while !done.load(Ordering::Relaxed) {
                // Brand-new symbol on every row (dictionary growth
                // during the copy) and alternating wide var values.
                let v = if i.is_multiple_of(2) {
                    "98765432109876543210987654321.25".to_string()
                } else {
                    format!("{}.25", i as f64)
                };
                eng.execute(&format!(
                    "INSERT INTO vt VALUES ('2026-12-12 12:{:02}:{:02}', 'NEW{i}', '{v}', {})",
                    (i / 60) % 60,
                    i % 60,
                    100_000 + i
                ))
                .expect("writer insert during snapshot");
                wc.fetch_add(1, Ordering::Relaxed);
                i += 1;
            }
        })
    };

    // Warm-up: snapshot repeatedly (discarding the copies) until the
    // writer has provably landed appends, so the stored snapshots
    // below are taken with the writer streaming into the SAME table
    // regardless of thread scheduling on a loaded machine.
    let warm_dir = base.path().join("snap-warm");
    while writer_count.load(Ordering::Relaxed) < 30 {
        create_snapshot(&leader, &lstate, &warm_dir).expect("warmup snapshot");
    }

    // Three snapshots back-to-back while the writer streams into the
    // SAME table through the phase-2 copy window.
    let mut snaps: Vec<(SnapshotManifest, PathBuf)> = Vec::new();
    for n in 0..3 {
        let dir = base.path().join(format!("snap-{n}"));
        let m = create_snapshot(&leader, &lstate, &dir).expect("concurrent snapshot");
        snaps.push((m, dir));
    }
    done.store(true, Ordering::Relaxed);
    writer.join().expect("writer thread");

    assert!(
        writer_count.load(Ordering::Relaxed) >= 5,
        "writer must land appends during the snapshot windows, got {}",
        writer_count.load(Ordering::Relaxed)
    );
    let final_seq = lstate.applied_seq();
    let leader_rows = vt_rows(&leader);
    assert_eq!(
        leader_rows.len() as i64,
        seeded + writer_count.load(Ordering::Relaxed) as i64
    );

    for (idx, (manifest, dir)) in snaps.iter().enumerate() {
        // The snapshot tree itself equals the WAL-prefix oracle…
        let tree = Engine::open(dir).expect("open snapshot tree");
        let oracle = {
            let (o, _st) = repl_engine(
                &base.path().join(format!("oracle-{idx}")),
                ReplMode::Manual,
                Role::Replica,
                "oracle",
            );
            replay_range(&o, &lstate, 1, manifest.seq);
            o
        };
        assert_eq!(
            vt_rows(&tree),
            vt_rows(&oracle),
            "snapshot {idx} (seq {}) tree != WAL prefix",
            manifest.seq
        );
        drop(tree);
        drop(oracle);

        // …and installs + replays the tail to the exact leader state.
        let install_dir = base.path().join(format!("install-{idx}"));
        copy_tree(dir, &install_dir);
        let (follower, fstate) = repl_engine(
            &base.path().join(format!("follower-{idx}")),
            ReplMode::Manual,
            Role::Replica,
            &format!("f{idx}"),
        );
        install_snapshot(&follower, &fstate, &install_dir, manifest, false)
            .expect("install concurrent snapshot");
        replay_range(&follower, &lstate, manifest.seq + 1, final_seq);
        assert_eq!(
            vt_rows(&follower),
            leader_rows,
            "snapshot {idx} follower diverged after catch-up (torn/lost/doubled)"
        );
    }
}

// ---------------------------------------------------------------------
// COPY chunks landing during the snapshot copy (Segment/InPlace).
// ---------------------------------------------------------------------

fn ts(ns: i64) -> i64 {
    1_765_440_000_000_000_000 + ns
}

fn d11() -> esuyo_tsdb::Date {
    esuyo_tsdb::Date::new(2026, 12, 11).expect("date")
}

fn tx_cols5(rows: &[(i64, &str, f64, bool, i64)]) -> Vec<ColumnData> {
    vec![
        ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
        ColumnData::SymbolStr(rows.iter().map(|r| Some(r.1.to_string())).collect()),
        ColumnData::Float(rows.iter().map(|r| r.2).collect()),
        ColumnData::Bool(rows.iter().map(|r| r.3 as u8).collect()),
        ColumnData::Long(rows.iter().map(|r| r.4).collect()),
    ]
}

fn chunk_kind(
    txid: u64,
    chunk_seq: u64,
    placement: TxPlacement,
    start_row: u64,
    rows: &[(i64, &str, f64, bool, i64)],
) -> RecordKind {
    RecordKind::TxChunk {
        txid,
        chunk_seq,
        partitions: vec![TxPartitionChunk {
            date: d11(),
            placement,
            start_row,
            columns: tx_cols5(rows),
        }],
    }
}

fn sorted_n(engine: &Engine) -> Vec<i64> {
    let mut out: Vec<i64> = text_rows(engine, "SELECT n FROM trades")
        .iter()
        .map(|r| r[0].as_deref().unwrap().parse::<i64>().unwrap())
        .collect();
    out.sort_unstable();
    out
}

/// Open a COPY tx on the leader (BEGIN + chunk0 applied), race the
/// snapshot copy against a thread landing chunk1 + commit/abort,
/// then install + replay the WAL tail and require exact convergence.
fn copy_race(placement: TxPlacement, commit: bool) -> Vec<i64> {
    let base = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(
        &base.path().join("leader"),
        ReplMode::Manual,
        Role::Leader,
        "lead",
    );
    ok(
        &leader,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, ok BOOLEAN, n LONG)",
    );
    ok(
        &leader,
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:00', 'AAPL', 191.5, true, 7), \
         ('2026-12-11 10:00:01', 'MSFT', 402.25, false, 8), \
         ('2026-12-12 09:00:00', 'AAPL', 192.0, true, 9)",
    );
    assert_eq!(lstate.applied_seq(), 2, "seed = create + insert");
    let txid = 950;
    let start0 = match placement {
        TxPlacement::Segment => 0,
        _ => 2,
    };
    leader
        .log_and_apply(RecordKind::TxBegin {
            txid,
            table: "trades".to_string(),
            schema_version: 1,
            purpose: TxPurpose::Copy,
        })
        .expect("begin");
    leader
        .log_and_apply(chunk_kind(
            txid,
            0,
            placement,
            start0,
            &[
                (ts(9), "NVDA", 9.0, true, 9),
                (ts(10), "NVDA", 10.0, true, 10),
            ],
        ))
        .expect("chunk0");
    assert_eq!(sorted_n(&leader), vec![7, 8, 9], "staged rows invisible");

    // Thread: chunk1 lands (append-class, exempt from the gate) and
    // then commit/abort (gated: queues behind the snapshot copy).
    let racer = {
        let eng = Arc::clone(&leader);
        thread::spawn(move || {
            let start1 = match placement {
                TxPlacement::Segment => 0,
                _ => 4,
            };
            eng.log_and_apply(chunk_kind(
                txid,
                1,
                placement,
                start1,
                &[(ts(11), "NVDA", 11.0, true, 11)],
            ))
            .expect("chunk1 during snapshot");
            if commit {
                eng.log_and_apply(RecordKind::TxCommit {
                    txid,
                    table: "trades".to_string(),
                    schema_version: 1,
                    partitions: vec![TxPartitionCommit {
                        date: d11(),
                        placement,
                        start_row: 2,
                        row_count: 3,
                    }],
                })
                .expect("commit");
            } else {
                eng.log_and_apply(RecordKind::TxAbort { txid })
                    .expect("abort");
            }
        })
    };

    let snap_dir = base.path().join("snap");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot during COPY");
    racer.join().expect("racer thread");

    let final_seq = lstate.applied_seq();
    // Interleaving-proof: the snapshot gate/barrier cuts at a
    // statement boundary, so the manifest either rests at the
    // blocked-durable seq (2, below BEGIN — the racer's chunk1 may
    // have landed but commit/abort queued behind the copy) or, if
    // the racer somehow completed before capture, at the final seq
    // with no open tx. Never in between, never mid-tx.
    assert!(
        manifest.seq == 2 || manifest.seq == final_seq,
        "manifest seq {} must be the blocked-durable seq or the final seq {final_seq}",
        manifest.seq
    );
    let leader_n = sorted_n(&leader);

    let (replica, rstate) = repl_engine(
        &base.path().join("replica"),
        ReplMode::Manual,
        Role::Replica,
        "replica",
    );
    install_snapshot(&replica, &rstate, &snap_dir, &manifest, false).expect("install");
    if manifest.seq == 2 {
        assert_eq!(sorted_n(&replica), vec![7, 8, 9], "no staged rows leak");
    }
    replay_range(&replica, &lstate, manifest.seq + 1, final_seq);
    assert_eq!(
        sorted_n(&replica),
        leader_n,
        "follower must converge exactly after COPY tail replay"
    );
    leader_n
}

#[test]
fn segment_copy_commit_landing_during_snapshot_copy() {
    assert_eq!(
        copy_race(TxPlacement::Segment, true),
        vec![7, 8, 9, 9, 10, 11]
    );
}

#[test]
fn segment_copy_abort_landing_during_snapshot_copy() {
    assert_eq!(copy_race(TxPlacement::Segment, false), vec![7, 8, 9]);
}

#[test]
fn inplace_copy_commit_landing_during_snapshot_copy() {
    assert_eq!(
        copy_race(TxPlacement::InPlace, true),
        vec![7, 8, 9, 9, 10, 11]
    );
}

#[test]
fn inplace_copy_abort_landing_during_snapshot_copy() {
    assert_eq!(copy_race(TxPlacement::InPlace, false), vec![7, 8, 9]);
}

// ---------------------------------------------------------------------
// Gated ops racing the copy: DELETE/UPDATE/VACUUM/COMPRESS, then
// ALTER/SEAL/CREATE/RENAME/DROP. Outcome invariant holds for every
// interleaving: snapshot == WAL prefix, tail replay == leader.
// ---------------------------------------------------------------------

fn snapshot_raced_with<F: FnOnce() + Send + 'static>(
    leader: &Arc<Engine>,
    lstate: &Arc<ReplState>,
    snap_dir: &Path,
    ops: F,
) -> SnapshotManifest {
    let eng = Arc::clone(leader);
    let st = Arc::clone(lstate);
    let dir = snap_dir.to_path_buf();
    let snapper = thread::spawn(move || create_snapshot(&eng, &st, &dir).expect("raced snapshot"));
    ops();
    snapper.join().expect("snapshot thread")
}

#[test]
fn plain_wal_replay_converges_after_settle() {
    // #477 regression: same leader ops, NO snapshot. Fresh follower
    // replays the whole WAL; settled durable state must equal the
    // leader exactly. (An immediate pre-settle read can observe a
    // transient mix while the follower's bg vacuum/compress publish
    // flips the generation — tracked separately from this test.)
    let base = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(
        &base.path().join("leader"),
        ReplMode::Manual,
        Role::Leader,
        "lead",
    );
    seed_t(&leader, 4000, 500);
    ok(&leader, "UPDATE t SET px = px + 1000 WHERE qty < 200");
    ok(&leader, "DELETE FROM t WHERE qty < 400");
    ok(&leader, "VACUUM TABLE t FOR DATE '2026-12-11'");
    ok(&leader, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    let final_seq = lstate.applied_seq();
    let leader_rows = t_rows(&leader);
    for iter in 0..10 {
        let froot = base.path().join(format!("follower-{iter}"));
        let (follower, _fs) =
            repl_engine(&froot, ReplMode::Manual, Role::Replica, &format!("f{iter}"));
        replay_range(&follower, &lstate, 1, final_seq);
        settle_engine(&froot);
        let settled = t_rows(&follower);
        assert_eq!(
            settled, leader_rows,
            "replay iter {iter}: settled mismatch final_seq={final_seq}"
        );
    }
}

#[test]
fn gated_ops_racing_snapshot_copy_converge_via_wal_replay() {
    let base = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(
        &base.path().join("leader"),
        ReplMode::Manual,
        Role::Leader,
        "lead",
    );
    seed_t(&leader, 4000, 500);

    // Race 1: UPDATE + DELETE (chunked ships) + VACUUM + COMPRESS.
    let eng = Arc::clone(&leader);
    let m1 = snapshot_raced_with(&leader, &lstate, &base.path().join("snap1"), move || {
        ok(&eng, "UPDATE t SET px = px + 1000 WHERE qty < 200");
        ok(&eng, "DELETE FROM t WHERE qty < 400");
        ok(&eng, "VACUUM TABLE t FOR DATE '2026-12-11'");
        // COMPRESS refuses the newest open partition; d11 is older
        // than the still-open d12, so it is eligible.
        ok(&eng, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    });
    assert_install_prefix_then_tail(
        base.path(),
        "race1",
        &leader,
        &lstate,
        &m1,
        &base.path().join("snap1"),
        lstate.applied_seq(),
    );

    // Race 2: ALTER + CREATE/INSERT/RENAME scratch + SEAL + DROP.
    let eng = Arc::clone(&leader);
    let m2 = snapshot_raced_with(&leader, &lstate, &base.path().join("snap2"), move || {
        ok(&eng, "ALTER TABLE t ADD COLUMN note DOUBLE DEFAULT 2.5");
        ok(&eng, "CREATE TABLE scratch (ts TIMESTAMP, v LONG)");
        ok(
            &eng,
            "INSERT INTO scratch VALUES ('2026-12-11 00:00:00', 1)",
        );
        ok(&eng, "ALTER TABLE scratch RENAME TO scratch2");
        ok(&eng, "SEAL TABLE t");
        ok(&eng, "DROP TABLE scratch2");
    });
    assert_install_prefix_then_tail(
        base.path(),
        "race2",
        &leader,
        &lstate,
        &m2,
        &base.path().join("snap2"),
        lstate.applied_seq(),
    );
}

// ---------------------------------------------------------------------
// Vanished generation files: live must fail, superseded tolerated.
// ---------------------------------------------------------------------

fn walk_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    fn visit(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                visit(&p, out);
            } else {
                out.push(p);
            }
        }
    }
    visit(root, &mut out);
    out.sort();
    out
}

/// Relative path (snapshot form) of a file under a `gen-*` dir in the
/// partition for the date, or panic: sealed partitions are the
/// trunc-capped live generation case.
fn gen_file_rel(root: &Path, filename: &str, live: bool) -> String {
    let current = std::fs::read_to_string(root.join("2026.12.11/t/CURRENT"))
        .expect("CURRENT marker after seal")
        .trim()
        .to_string();
    for f in walk_files(root) {
        let rel = f
            .strip_prefix(root)
            .expect("under root")
            .to_string_lossy()
            .replace('\\', "/");
        let is_gen = rel.split('/').any(|c| c.starts_with("gen-"));
        if is_gen && rel.ends_with(&format!("/{filename}")) {
            let gen = rel
                .split('/')
                .find(|c| c.starts_with("gen-"))
                .expect("gen component")
                .to_string();
            if (gen == current) == live {
                return rel;
            }
        }
    }
    panic!(
        "no {}gen file {filename} under {root:?} (CURRENT={current})",
        if live { "live " } else { "superseded " }
    );
}

fn sealed_leader(base: &Path) -> (Arc<Engine>, Arc<ReplState>, PathBuf) {
    let root = base.join("leader");
    let (leader, lstate) = repl_engine(&root, ReplMode::Manual, Role::Leader, "lead");
    seed_t(&leader, 20, 20);
    ok(&leader, "SEAL TABLE t");
    (leader, lstate, root)
}

#[test]
fn live_gen_file_vanishing_mid_copy_fails_snapshot() {
    let base = tempfile::tempdir().expect("tempdir");
    let (leader, lstate, root) = sealed_leader(base.path());
    let rel = gen_file_rel(&root, "qty", true);
    let snap_dir = base.path().join("snap");

    set_snapshot_phase2_vanish_fault(Some(&rel));
    let res = create_snapshot(&leader, &lstate, &snap_dir);
    set_snapshot_phase2_vanish_fault(None);
    assert!(
        res.is_err(),
        "a live trunc-capped gen file vanishing mid-copy must fail \
         the snapshot, not be silently omitted (rel={rel})"
    );
    // No manifest may be published for the failed snapshot.
    assert!(
        !snap_dir.join("snapshot.manifest").exists(),
        "failed snapshot must not publish a manifest"
    );
}

#[test]
fn superseded_gen_file_vanishing_mid_copy_is_tolerated() {
    let base = tempfile::tempdir().expect("tempdir");
    let (leader, lstate, root) = sealed_leader(base.path());
    // Fixture for a leftover superseded generation awaiting the
    // deferred cleanup sweep: an unreferenced `gen-*` dir next to
    // the live generation (CURRENT), holding a copy of the live
    // `qty` file. Real supersede paths unlink synchronously after
    // publish, so the only way the sweep-vs-snapshot race exists in
    // production is exactly this on-disk shape at walk time: the
    // snapshot walks it, and the sweep unlinks it before phase 2.
    let live_rel = gen_file_rel(&root, "qty", true);
    let current = std::fs::read_to_string(root.join("2026.12.11/t/CURRENT"))
        .expect("CURRENT marker")
        .trim()
        .to_string();
    let stale_gen = if current == "gen-000099" {
        "gen-000098"
    } else {
        "gen-000099"
    };
    let stale_dir = root.join("2026.12.11/t").join(stale_gen);
    std::fs::create_dir_all(&stale_dir).expect("stale gen dir");
    std::fs::copy(root.join(&live_rel), stale_dir.join("qty")).expect("stale qty copy");
    let rel = format!("2026.12.11/t/{stale_gen}/qty");
    let expected_rows = t_rows(&leader);
    let snap_dir = base.path().join("snap");

    set_snapshot_phase2_vanish_fault(Some(&rel));
    let manifest =
        create_snapshot(&leader, &lstate, &snap_dir).expect("superseded vanish tolerated");
    set_snapshot_phase2_vanish_fault(None);
    assert!(
        !manifest.entries.iter().any(|e| e.path == rel),
        "vanished superseded file must be omitted, not half-copied"
    );

    let (follower, fstate) = repl_engine(
        &base.path().join("follower"),
        ReplMode::Manual,
        Role::Replica,
        "follower",
    );
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false)
        .expect("install after tolerated vanish");
    assert_eq!(t_rows(&follower), expected_rows);
}

// ---------------------------------------------------------------------
// Failed snapshot: leader stays usable, retry succeeds.
// ---------------------------------------------------------------------

#[test]
fn failed_snapshot_leaves_leader_usable_and_retry_succeeds() {
    let base = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(
        &base.path().join("leader"),
        ReplMode::Manual,
        Role::Leader,
        "lead",
    );
    seed_t(&leader, 30, 30);

    // Destination under a regular file: create_dir_all must fail.
    let blocker = base.path().join("blocker");
    std::fs::write(&blocker, b"not a dir").expect("blocker file");
    let snap_dir = blocker.join("snap");
    assert!(
        create_snapshot(&leader, &lstate, &snap_dir).is_err(),
        "snapshot into a blocked destination must fail"
    );

    // Leader is unharmed: writes still land.
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 12:00:00', 'AFTER', 1.0, 999)",
    );
    assert_eq!(count(&leader, "t"), 31);

    // Retry with a reachable destination succeeds and installs cleanly.
    std::fs::remove_file(&blocker).expect("remove blocker");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("retry snapshot");
    let (follower, fstate) = repl_engine(
        &base.path().join("follower"),
        ReplMode::Manual,
        Role::Replica,
        "follower",
    );
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false).expect("install retry");
    assert_eq!(t_rows(&follower), t_rows(&leader));
}

#[test]
fn failed_phase2_vanish_snapshot_leaves_leader_usable() {
    // A phase-2 failure must not poison the leader (no wedged gate
    // or pipeline accounting): statements on other tables keep
    // landing after the failed snapshot. (The vanish fault deletes
    // the source file, so this leader's `t` tree is done — the
    // retry-succeeds path is covered on an intact leader by
    // `failed_snapshot_leaves_leader_usable_and_retry_succeeds`.)
    let base = tempfile::tempdir().expect("tempdir");
    let (leader, lstate, root) = sealed_leader(base.path());
    let rel = gen_file_rel(&root, "qty", true);
    set_snapshot_phase2_vanish_fault(Some(&rel));
    assert!(create_snapshot(&leader, &lstate, &base.path().join("snap1")).is_err());
    set_snapshot_phase2_vanish_fault(None);

    // Leader statements on a different table still work after the
    // failed snapshot (the failure is loud, not a wedge).
    ok(&leader, "CREATE TABLE other (ts TIMESTAMP, v LONG)");
    ok(
        &leader,
        "INSERT INTO other VALUES ('2026-12-11 00:00:00', 1)",
    );
    assert_eq!(count(&leader, "other"), 1);
    let _ = root;
}

// ---------------------------------------------------------------------
// Regression (fix-raft-fatal): transient index-sidecar staging files
// (`<index>.sidx.tmp` / `<col>.gidx.tmp` / `<col>.parted.tmp`) are
// written by lazy/background index builders via tmp+rename OUTSIDE
// the snapshot locks. A snapshot that listed one and then tried to
// capture-read it after the rename hit ENOENT inside
// `create_snapshot`, which OpenRaft surfaces as a fatal core error
// (`raft fatal on write (channel closed)`, permanent failed-stop
// until restart). Staging files must be excluded from the plan, and
// the snapshot must succeed and install exactly.
// ---------------------------------------------------------------------

#[test]
fn snapshot_excludes_transient_sidecar_staging_files() {
    let base = tempfile::tempdir().expect("tempdir");
    let (leader, lstate) = repl_engine(
        &base.path().join("leader"),
        ReplMode::Manual,
        Role::Leader,
        "lead",
    );
    seed_t(&leader, 20, 20);
    let root = base.path().join("leader");

    // Simulate lazy index builders mid-publish in a live partition
    // dir: unpublished staging bytes that a racing snapshot must
    // neither capture nor choke on.
    let part_dir = root.join("2026.12.11/t");
    std::fs::create_dir_all(&part_dir).expect("partition dir");
    let staging = ["ix_7_401.sidx.tmp", "sym.gidx.tmp", "qty.parted.tmp"];
    for name in staging {
        std::fs::write(part_dir.join(name), b"half-published staging junk").expect("staging file");
    }
    let expected_rows = t_rows(&leader);
    let snap_dir = base.path().join("snap");

    let manifest =
        create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot with staging files");
    for name in staging {
        let rel = format!("2026.12.11/t/{name}");
        assert!(
            !manifest.entries.iter().any(|e| e.path == rel),
            "transient staging file {rel} must not enter the snapshot"
        );
    }

    let (follower, fstate) = repl_engine(
        &base.path().join("follower"),
        ReplMode::Manual,
        Role::Replica,
        "follower",
    );
    install_snapshot(&follower, &fstate, &snap_dir, &manifest, false)
        .expect("install after staging-file snapshot");
    assert_eq!(t_rows(&follower), expected_rows);
}
