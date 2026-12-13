//! Phase A4 (Atomic COPY §10) integration tests: snapshot
//! manifest/staging/install recovery (§5.4), backup of a crashed
//! directory (§5.4/F10), and COPY-vs-SEAL / concurrent-COPY races
//! (F5) on a standalone pgwire server.
//!
//! The process-kill (F1/F2), Raft (F3 + 400k-row) and gateway (F11)
//! variants live in `tests/repl_process.rs`, `tests/raft_cluster.rs`
//! and `tests/gateway.rs` next to their existing harnesses.

#![cfg(feature = "server")]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::SinkExt;
use tokio_postgres::{Client, Config, NoTls};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::repl::record::{TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose};
use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    ColumnData, Engine, EngineOptions, LogRecord, QueryResult, RecordKind, ReplConfig, ReplState,
    Value,
};

fn ts(ns: i64) -> i64 {
    // 2026-12-11 10:00:00 UTC-ish base + offset seconds.
    1_765_440_000_000_000_000 + ns
}

fn d11() -> esuyo_tsdb::Date {
    esuyo_tsdb::Date::new(2026, 12, 11).expect("date")
}

fn repl_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    std::fs::create_dir_all(root).expect("root dir");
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

fn count(engine: &Engine) -> i64 {
    count_where(engine, "")
}

fn count_where(engine: &Engine, where_clause: &str) -> i64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM trades {where_clause}"))
        .expect("count")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count row {other:?}"),
        },
        other => panic!("unexpected result {other:?}"),
    }
}

/// Sorted `n` values of the 5-column `trades` table.
fn sorted_n(engine: &Engine) -> Vec<i64> {
    match engine.execute("SELECT n FROM trades").expect("select n") {
        QueryResult::Rows(rs) => {
            let mut out: Vec<i64> = rs
                .rows()
                .iter()
                .map(|r| match r.first() {
                    Some(Value::Long(n)) => *n,
                    other => panic!("unexpected n value {other:?}"),
                })
                .collect();
            out.sort_unstable();
            out
        }
        other => panic!("unexpected result {other:?}"),
    }
}

/// The 5-column seed used by the library tests: CREATE (seq 1) +
/// one INSERT batch (seq 2; 2 rows on 2026-12-11, 1 on 2026-12-12).
fn seed5(engine: &Engine) {
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, ok BOOLEAN, n LONG)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 191.5, true, 7), \
             ('2026-12-11 10:00:01', 'MSFT', 402.25, false, 8), \
             ('2026-12-12 09:00:00', 'AAPL', 192.0, true, 9)",
        )
        .expect("insert");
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

fn seg_chunk(txid: u64, chunk_seq: u64, rows: &[(i64, &str, f64, bool, i64)]) -> RecordKind {
    RecordKind::TxChunk {
        txid,
        chunk_seq,
        partitions: vec![TxPartitionChunk {
            date: d11(),
            placement: TxPlacement::Segment,
            // Frontend segment chunks carry a chunk-local offset;
            // the live start is allocated at commit.
            start_row: 0,
            columns: tx_cols5(rows),
        }],
    }
}

fn begin_kind(txid: u64) -> RecordKind {
    RecordKind::TxBegin {
        txid,
        table: "trades".to_string(),
        schema_version: 1,
        purpose: TxPurpose::Copy,
    }
}

fn commit_kind(txid: u64, start_row: u64, row_count: u64) -> RecordKind {
    RecordKind::TxCommit {
        txid,
        table: "trades".to_string(),
        schema_version: 1,
        partitions: vec![TxPartitionCommit {
            date: d11(),
            placement: TxPlacement::Segment,
            start_row,
            row_count,
        }],
    }
}

fn tree_file_names(root: &Path) -> Vec<String> {
    fn visit(dir: &Path, out: &mut Vec<String>) {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in rd.flatten() {
            let path = entry.path();
            if path.is_dir() {
                visit(&path, out);
            } else {
                out.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
    }
    let mut out = Vec::new();
    visit(root, &mut out);
    out
}

fn has_alter_tmp(root: &Path) -> bool {
    fn visit(dir: &Path) -> bool {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return false;
        };
        for entry in rd.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(".alter-tmp-") || name.contains(".alter-tmp") {
                return true;
            }
            if entry.path().is_dir() && visit(&entry.path()) {
                return true;
            }
        }
        false
    }
    visit(root)
}

// ---------------------------------------------------------------------
// F9: snapshot during an open Segment COPY (§5.4 manifest v2)
// ---------------------------------------------------------------------

/// Leader with the 5-column seed and one open Segment COPY tx
/// (TX_BEGIN + chunk 0 logged/applied, 2 rows staged on 2026-12-11).
struct OpenSeg {
    _base: tempfile::TempDir,
    leader_root: PathBuf,
    leader: Arc<Engine>,
    lstate: Arc<ReplState>,
    snap_dir: PathBuf,
    begin: LogRecord,
    chunk0: LogRecord,
}

fn open_segment_leader(txid: u64, node: &str) -> OpenSeg {
    let base = tempfile::tempdir().expect("tempdir");
    let leader_root = base.path().join("leader-data");
    let (leader, lstate) = repl_engine(&leader_root, Role::Leader, node);
    seed5(&leader);
    assert_eq!(lstate.applied_seq(), 2, "seed = create + insert batch");
    let begin = leader.log_and_apply(begin_kind(txid)).expect("begin");
    let chunk0 = leader
        .log_and_apply(seg_chunk(
            txid,
            0,
            &[
                (ts(9), "NVDA", 9.0, true, 9),
                (ts(10), "NVDA", 10.0, true, 10),
            ],
        ))
        .expect("chunk0");
    assert_eq!(count(&leader), 3, "staged segment rows invisible");
    OpenSeg {
        snap_dir: base.path().join("snap"),
        leader_root,
        leader,
        lstate,
        begin,
        chunk0,
        _base: base,
    }
}

#[test]
fn snapshot_during_open_segment_copy_manifest_and_install_replay() {
    let fx = open_segment_leader(900, "f9-leader");
    let manifest = create_snapshot(&fx.leader, &fx.lstate, &fx.snap_dir).expect("create snapshot");

    // §5.4: manifest seq is the blocked-durable seq (below BEGIN),
    // `visible` carries the published counts, and `open_tx`
    // describes the in-flight Segment tx; its staging files are
    // included in the snapshot entries.
    assert_eq!(manifest.seq, 2, "blocked-durable seq, not applied");
    assert!(
        manifest
            .visible
            .iter()
            .any(|v| { v.table == "trades" && v.date == "2026.12.11" && v.rows == 2 }),
        "visible section must carry d11=2: {:?}",
        manifest.visible
    );
    assert!(
        manifest
            .visible
            .iter()
            .any(|v| { v.table == "trades" && v.date == "2026.12.12" && v.rows == 1 }),
        "visible section must carry d12=1: {:?}",
        manifest.visible
    );
    assert_eq!(
        manifest.open_tx.len(),
        1,
        "one open tx: {:?}",
        manifest.open_tx
    );
    let otx = &manifest.open_tx[0];
    assert_eq!(otx.txid, 900);
    assert_eq!(otx.table, "trades");
    assert_eq!(otx.schema_version, 1);
    assert_eq!(otx.first_seq, fx.begin.seq);
    assert_eq!(otx.next_chunk_seq, 1, "one chunk landed so far");
    assert_eq!(otx.partitions.len(), 1);
    assert_eq!(otx.partitions[0].date, "2026.12.11");
    assert_eq!(otx.partitions[0].placement, 2, "Segment placement tag");
    assert_eq!(otx.partitions[0].start_row, 0);
    assert_eq!(otx.partitions[0].rows_so_far, 2);
    assert!(
        manifest
            .entries
            .iter()
            .any(|e| e.path.contains(".seg-900--")),
        "open tx staging must be included: {:?}",
        manifest
            .entries
            .iter()
            .map(|e| e.path.as_str())
            .collect::<Vec<_>>()
    );

    // Leader streams one more chunk and commits.
    let chunk1 = fx
        .leader
        .log_and_apply(seg_chunk(900, 1, &[(ts(11), "NVDA", 11.0, true, 11)]))
        .expect("chunk1");
    let commit = fx
        .leader
        .log_and_apply(commit_kind(900, 2, 3))
        .expect("commit");
    assert_eq!(sorted_n(&fx.leader), vec![7, 8, 9, 9, 10, 11]);

    // Install on a fresh replica: only seed rows visible...
    let replica_root = fx._base.path().join("replica-data");
    let (replica, rstate) = repl_engine(&replica_root, Role::Replica, "f9-replica");
    install_snapshot(&replica, &rstate, &fx.snap_dir, &manifest, false).expect("install snapshot");
    assert_eq!(sorted_n(&replica), vec![7, 8, 9], "no staged rows leak");
    // ...and log replay from manifest.seq + 1 redoes the chunks
    // and publishes exactly at the commit record.
    for rec in [fx.begin.clone(), fx.chunk0.clone(), chunk1, commit] {
        replica.apply_log_record(&rec).expect("replay record");
    }
    assert_eq!(
        sorted_n(&replica),
        vec![7, 8, 9, 9, 10, 11],
        "replayed commit publishes the exact COPY rows"
    );
    assert!(fx.leader_root.exists(), "leader tree fixture intact");
}

#[test]
fn snapshot_during_open_segment_copy_then_abort_discards_staging() {
    let fx = open_segment_leader(910, "f9-abort-leader");
    let manifest = create_snapshot(&fx.leader, &fx.lstate, &fx.snap_dir).expect("create snapshot");
    assert_eq!(manifest.open_tx.len(), 1);
    assert_eq!(manifest.open_tx[0].txid, 910);

    // The leader aborts instead of committing.
    let abort = fx
        .leader
        .log_and_apply(RecordKind::TxAbort { txid: 910 })
        .expect("leader abort");
    assert_eq!(sorted_n(&fx.leader), vec![7, 8, 9]);

    let replica_root = fx._base.path().join("replica-data");
    let (replica, rstate) = repl_engine(&replica_root, Role::Replica, "f9-abort-replica");
    install_snapshot(&replica, &rstate, &fx.snap_dir, &manifest, false).expect("install snapshot");
    assert_eq!(count(&replica), 3);
    // The installed tree carried the open tx's staging files...
    let part_root = replica_root.join("2026.12.11").join("trades");
    assert!(
        std::fs::read_dir(&part_root)
            .expect("part dir")
            .flatten()
            .any(|e| e.file_name().to_string_lossy().starts_with(".seg-910--")),
        "snapshot must include the open tx's segment staging"
    );
    // ...and replaying BEGIN/CHUNK/ABORT discards them.
    for rec in [fx.begin.clone(), fx.chunk0.clone(), abort] {
        replica.apply_log_record(&rec).expect("replay record");
    }
    assert_eq!(
        sorted_n(&replica),
        vec![7, 8, 9],
        "aborted COPY lands nothing"
    );
    assert!(
        !tree_file_names(&replica_root)
            .iter()
            .any(|n| n.starts_with(".seg-910--")),
        "follower staging must be deleted by the abort"
    );
}

// ---------------------------------------------------------------------
// F9: snapshot during ALTER build (§5.4: .alter-tmp always skipped)
// ---------------------------------------------------------------------

#[test]
fn snapshot_skips_alter_tmp_and_unlisted_staging_then_alter_replays() {
    let base = tempfile::tempdir().expect("tempdir");
    let leader_root = base.path().join("leader-data");
    let (leader, lstate) = repl_engine(&leader_root, Role::Leader, "f9-alter-leader");
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    leader
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', 1.5), \
             ('2026-12-11 10:00:01', 'MSFT', 2.5), \
             ('2026-12-12 09:00:00', 'AAPL', 3.5)",
        )
        .expect("insert");

    // Plant a (simulated in-flight) ALTER build generation and an
    // unlisted crashed tx's segment file in the live tree.
    let part_root = leader_root.join("2026.12.11").join("trades");
    let tmp_dir = part_root.join(".alter-tmp-424242");
    std::fs::create_dir_all(&tmp_dir).expect("alter tmp dir");
    std::fs::write(tmp_dir.join("px"), [0xAAu8; 64]).expect("junk alter px");
    std::fs::write(part_root.join(".seg-9494--px"), [0xBBu8; 64]).expect("junk seg");
    std::fs::write(leader_root.join("trades.cluster.alter-tmp"), b"junk").expect("cluster tmp");

    let snap_dir = base.path().join("snap");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("create snapshot");
    assert!(
        manifest
            .entries
            .iter()
            .all(|e| !e.path.contains(".alter-tmp") && !e.path.contains(".seg-9494--")),
        "ALTER builds and unlisted staging must be skipped: {:?}",
        manifest.entries
    );
    assert!(
        manifest.open_tx.is_empty(),
        "planted staging is not an open tx"
    );
    assert!(manifest
        .visible
        .iter()
        .any(|v| { v.table == "trades" && v.date == "2026.12.11" && v.rows == 2 }));

    // The real ALTER runs after the snapshot (it logs seq 3).
    leader
        .execute("ALTER TABLE trades ADD COLUMN score DOUBLE DEFAULT 1.5")
        .expect("alter");
    let alter_seq = lstate.applied_seq();
    let alter_rec = lstate
        .wal()
        .expect("wal")
        .read_at(alter_seq)
        .expect("read alter")
        .expect("alter record present");
    assert!(manifest.seq < alter_seq, "snapshot predates the ALTER");

    let replica_root = base.path().join("replica-data");
    let (replica, rstate) = repl_engine(&replica_root, Role::Replica, "f9-alter-replica");
    install_snapshot(&replica, &rstate, &snap_dir, &manifest, false).expect("install snapshot");
    assert!(
        !has_alter_tmp(&replica_root),
        "installed tree is pre-ALTER, tmp-free"
    );
    assert_eq!(count(&replica), 3, "pre-ALTER schema rows intact");
    assert!(
        replica.execute("SELECT score FROM trades").is_err(),
        "installed snapshot must carry the pre-ALTER schema"
    );

    // Replay the ALTER record: the follower builds/publishes the
    // new generation itself, exactly like the leader did.
    replica.apply_log_record(&alter_rec).expect("apply alter");
    match replica
        .execute("SELECT score FROM trades")
        .expect("select score")
    {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.rows().len(), 3);
            for row in rs.rows() {
                assert!(
                    matches!(row.first(), Some(Value::Float(f)) if *f == 1.5),
                    "default-filled score expected, got {:?}",
                    row.first()
                );
            }
        }
        other => panic!("unexpected result {other:?}"),
    }
    assert_eq!(count(&replica), 3);
}

#[test]
fn snapshot_concurrent_with_real_alter_build_is_never_torn() {
    let base = tempfile::tempdir().expect("tempdir");
    let leader_root = base.path().join("leader-data");
    let (leader, lstate) = repl_engine(&leader_root, Role::Leader, "f9-race-leader");
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .expect("create");
    // 200k rows so the retype pre-build has a real window.
    const TOTAL: i64 = 200_000;
    for chunk_start in (0..TOTAL).step_by(5_000) {
        let mut values = String::with_capacity(5_000 * 40);
        for i in chunk_start..(chunk_start + 5_000).min(TOTAL) {
            if i > chunk_start {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-11 10:{:02}:{:02}', 'S{}', {})",
                (i / 60) % 60,
                i % 60,
                i % 97,
                i
            ));
        }
        leader
            .execute(&format!("INSERT INTO trades VALUES {values}"))
            .expect("seed batch");
    }
    assert_eq!(count(&leader), TOTAL);

    // Run a retype ALTER (streams a conversion build per
    // partition, unlocked) on a side thread; snapshot as soon as
    // the build generation appears. Either interleaving is legal
    // (pre-ALTER snapshot + replay, or post-publish snapshot);
    // a torn/mixed install is not.
    let alter_engine = Arc::clone(&leader);
    let holder = std::thread::spawn(move || {
        alter_engine.execute("ALTER TABLE trades ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10")
    });
    let part_root = leader_root.join("2026.12.11").join("trades");
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let mut saw_tmp = false;
    loop {
        if std::fs::read_dir(&part_root)
            .map(|rd| {
                rd.flatten()
                    .any(|e| e.file_name().to_string_lossy().starts_with(".alter-tmp-"))
            })
            .unwrap_or(false)
        {
            saw_tmp = true;
            break;
        }
        if holder.is_finished() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "ALTER thread never produced a build nor finished"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let snap_dir = base.path().join("snap");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot during ALTER");
    assert!(
        manifest
            .entries
            .iter()
            .all(|e| !e.path.contains(".alter-tmp")),
        "snapshot must never copy an ALTER build generation"
    );
    holder.join().expect("alter thread").expect("alter ok");
    let leader_seq = lstate.applied_seq();
    assert!(manifest.seq <= leader_seq);

    let replica_root = base.path().join("replica-data");
    let (replica, rstate) = repl_engine(&replica_root, Role::Replica, "f9-race-replica");
    install_snapshot(&replica, &rstate, &snap_dir, &manifest, false).expect("install");
    assert!(
        !has_alter_tmp(&replica_root),
        "installed tree has no build junk"
    );
    assert_eq!(
        count(&replica),
        TOTAL,
        "installed rows exact (saw_tmp={saw_tmp})"
    );

    // Replay whatever the snapshot did not include (empty when the
    // snapshot landed after the ALTER publish).
    if manifest.seq < leader_seq {
        let wal = lstate.wal().expect("wal");
        for seq in (manifest.seq + 1)..=leader_seq {
            let rec = wal
                .read_at(seq)
                .expect("read wal record")
                .unwrap_or_else(|| panic!("missing WAL record {seq}"));
            replica.apply_log_record(&rec).expect("replay alter window");
        }
    }

    // Final state on the follower: new schema, n = i*10 as floats,
    // exact multiset.
    match replica.execute("SELECT n FROM trades").expect("select n") {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.rows().len(), TOTAL as usize);
            let mut vals: Vec<f64> = rs
                .rows()
                .iter()
                .map(|r| match r.first() {
                    Some(Value::Float(f)) => *f,
                    other => panic!("expected converted DOUBLE n, got {other:?}"),
                })
                .collect();
            vals.sort_by(|a, b| a.partial_cmp(b).expect("float cmp"));
            for (idx, v) in vals.iter().enumerate() {
                assert_eq!(*v, idx as f64 * 10.0, "converted multiset at {idx}");
            }
        }
        other => panic!("unexpected result {other:?}"),
    }
}

// ---------------------------------------------------------------------
// F10: backup of a crashed dir (TX_COMMIT logged, segments present)
// ---------------------------------------------------------------------

#[test]
fn backup_of_crashed_dir_restores_and_recovers_full_copy() {
    let base = tempfile::tempdir().expect("tempdir");
    let root = base.path().join("data");
    let commit_seq;
    {
        let (leader, lstate) = repl_engine(&root, Role::Leader, "f10-leader");
        seed5(&leader);
        leader.log_and_apply(begin_kind(5150)).expect("begin");
        leader
            .log_and_apply(seg_chunk(
                5150,
                0,
                &[
                    (ts(9), "NVDA", 9.0, true, 9),
                    (ts(10), "NVDA", 10.0, true, 10),
                ],
            ))
            .expect("chunk");
        // Crash point: the TX_COMMIT marker is durable in the WAL
        // but the publish never ran (segments still on disk).
        let commit = lstate
            .wal()
            .expect("wal")
            .append(commit_kind(5150, 2, 2), lstate.term())
            .expect("append commit marker");
        commit_seq = commit.seq;
        assert_eq!(count(&leader), 3, "unpublished before the crash");
        assert!(
            tree_file_names(&root)
                .iter()
                .any(|n| n.starts_with(".seg-5150--")),
            "segment staging must be present in the crashed dir"
        );
        // Scope drop = crash: no abort, no flush games, files as-is.
    }

    // Offline backup of the untouched crashed tree, then restore.
    let backup_dir = base.path().join("backup");
    let report = esuyo_tsdb::ops::backup_data_dir(&root, &backup_dir).expect("backup crashed dir");
    assert!(report.files > 0);
    let restore_dir = base.path().join("restored");
    esuyo_tsdb::ops::restore_backup(&backup_dir, &restore_dir).expect("restore backup");
    assert!(
        tree_file_names(&restore_dir)
            .iter()
            .any(|n| n.starts_with(".seg-5150--")),
        "backup must carry the crashed dir's staging verbatim"
    );

    // First open of the restore replays the WAL: the logged commit
    // publishes the full COPY and recovery cleans the staging.
    {
        let (engine, state) = repl_engine(&restore_dir, Role::Leader, "f10-restore");
        assert_eq!(
            state.applied_seq(),
            commit_seq,
            "replay reaches the commit marker"
        );
        assert_eq!(
            sorted_n(&engine),
            vec![7, 8, 9, 9, 10],
            "full COPY recovered"
        );
        assert!(
            !tree_file_names(&restore_dir)
                .iter()
                .any(|n| n.starts_with(".seg-5150--")),
            "no orphan segment staging after recovery"
        );
    }
    // Reopen is idempotent.
    let (engine2, _s2) = repl_engine(&restore_dir, Role::Leader, "f10-restore");
    assert_eq!(sorted_n(&engine2), vec![7, 8, 9, 9, 10]);
    assert_eq!(count(&engine2), 5);
}

// ---------------------------------------------------------------------
// F5: COPY vs SEAL race + two concurrent COPYs (standalone pgwire)
// ---------------------------------------------------------------------

async fn start_pg_server(
    root: &Path,
    ddl: &str,
    copy_chunk_rows: usize,
) -> (std::net::SocketAddr, ServerHandle, Arc<Engine>) {
    let engine = Arc::new(Engine::open(root).expect("open disk engine"));
    engine.execute(ddl).expect("create table");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        copy_chunk_rows,
        ..Default::default()
    };
    let server = start(engine.clone(), cfg).await.expect("start pg");
    let addr = server.local_addr();
    (addr, server, engine)
}

async fn pg_connect(addr: std::net::SocketAddr) -> Client {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

/// F5: a COPY streaming into a date that gets sealed+closed
/// mid-stream (`Engine::close_partition`, the `.closed` path —
/// plain `SEAL TABLE` keeps the partition open for tail appends)
/// must fail (55000 PartitionClosed) with zero COPY rows on any
/// date; the pre-close seed rows stay intact.
#[tokio::test]
async fn copy_vs_seal_race_fails_closed_zero_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (addr, server, engine) = start_pg_server(
        &root,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
        2,
    )
    .await;
    let client = pg_connect(addr).await;
    client
        .simple_query("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'SEED', 1.5)")
        .await
        .expect("seed");

    let stmt = client
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in");
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:00:01\tCPY\t2.5\n2026-12-11 10:00:02\tCPY\t3.5\n",
        ))
        .await
        .expect("send first chunk");
    // Wait until the first chunk has landed as segment staging.
    let part_root = root.join("2026.12.11").join("trades");
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let landed = std::fs::read_dir(&part_root)
            .map(|rd| {
                rd.flatten()
                    .any(|e| e.file_name().to_string_lossy().starts_with(".seg-"))
            })
            .unwrap_or(false);
        if landed {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "COPY chunk never landed as segment staging"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Seal+close the COPY's date through the engine API (the
    // path that writes the `.closed` marker and rejects later
    // commits with PartitionClosed).
    engine
        .close_partition("trades", d11())
        .expect("close partition mid-COPY");

    // The COPY must now fail — on the next send or at finish —
    // with SQLSTATE 55000 (PartitionClosed), never succeed.
    let mut saw_55000 = false;
    let mut check_err = |e: &tokio_postgres::Error| match e.code() {
        Some(code) => {
            assert_eq!(code.code(), "55000", "COPY vs SEAL error: {e}");
            saw_55000 = true;
        }
        None => panic!("COPY vs SEAL error without SQLSTATE: {e}"),
    };
    let send_res = tokio::time::timeout(
        Duration::from_secs(15),
        sink.as_mut().send(bytes::Bytes::from_static(
            b"2026-12-12 10:00:00\tCPY\t4.5\n2026-12-12 10:00:01\tCPY\t5.5\n",
        )),
    )
    .await
    .expect("send after close hung");
    match send_res {
        Ok(()) => {
            let finish_res = tokio::time::timeout(Duration::from_secs(15), sink.as_mut().finish())
                .await
                .expect("finish after close hung");
            if let Err(e) = &finish_res {
                check_err(e);
            }
            assert!(finish_res.is_err(), "COPY into sealed partition must fail");
        }
        Err(e) => check_err(&e),
    }
    assert!(saw_55000, "COPY into a closed partition must fail 55000");

    assert_eq!(count(&engine), 1, "only the pre-close seed row remains");
    assert_eq!(
        count_where(&engine, "WHERE sym = 'CPY'"),
        0,
        "zero COPY rows on the closed date (or the later date)"
    );
    assert_eq!(
        count_where(&engine, "WHERE sym = 'SEED'"),
        1,
        "seed row intact after close"
    );
    drop(client);
    server.shutdown().await;
}

/// F5: two COPYs streaming concurrently into the same date both
/// commit exactly once (segment starts allocate at commit).
#[tokio::test]
async fn two_concurrent_copies_same_date_both_land_exactly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (addr, server, engine) = start_pg_server(
        &root,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        2,
    )
    .await;
    let client_a = pg_connect(addr).await;
    let client_b = pg_connect(addr).await;
    client_a
        .simple_query("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'SEED', 1.5)")
        .await
        .expect("seed");

    let stmt_a = client_a
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare A");
    let sink_a = client_a.copy_in(&stmt_a).await.expect("copy_in A");
    tokio::pin!(sink_a);
    let stmt_b = client_b
        .prepare("COPY trades FROM STDIN")
        .await
        .expect("prepare B");
    let sink_b = client_b.copy_in(&stmt_b).await.expect("copy_in B");
    tokio::pin!(sink_b);

    // Interleave chunks so both txs are open simultaneously.
    sink_a
        .as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:01:00\tCA\t10.0\n2026-12-11 10:01:01\tCA\t11.0\n",
        ))
        .await
        .expect("A chunk 1");
    sink_b
        .as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:02:00\tCB\t20.0\n2026-12-11 10:02:01\tCB\t21.0\n",
        ))
        .await
        .expect("B chunk 1");
    sink_a
        .as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:01:02\tCA\t12.0\n2026-12-11 10:01:03\tCA\t13.0\n",
        ))
        .await
        .expect("A chunk 2");
    sink_b
        .as_mut()
        .send(bytes::Bytes::from_static(
            b"2026-12-11 10:02:02\tCB\t22.0\n2026-12-11 10:02:03\tCB\t23.0\n",
        ))
        .await
        .expect("B chunk 2");

    assert_eq!(sink_a.as_mut().finish().await.expect("finish A"), 4);
    assert_eq!(sink_b.as_mut().finish().await.expect("finish B"), 4);

    assert_eq!(count(&engine), 9, "seed + 4 + 4 exactly once");
    assert_eq!(count_where(&engine, "WHERE sym = 'CA'"), 4);
    assert_eq!(count_where(&engine, "WHERE sym = 'CB'"), 4);
    assert_eq!(count_where(&engine, "WHERE sym = 'SEED'"), 1);
    drop(client_a);
    drop(client_b);
    server.shutdown().await;
}
