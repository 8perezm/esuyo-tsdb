//! `COMPRESS TABLE` SQL + manual-replication convergence
//! (COMPRESSION design §6/§8, steps 2 and 4): a closed partition
//! compresses into an encoded generation, queries answer identically
//! before/after (and after reopen), older open partitions auto-close
//! as part of the statement while the newest open partition is
//! refused, late rows for a compressed day are refused, and a
//! follower replaying the leader WAL (ClosePartition + kind 20)
//! converges to the same codec_crc descriptor.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    Date, Engine, EngineOptions, LogRecord, QueryResult, RecordKind, ReplConfig, ReplState,
};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn tag_of(result: &QueryResult) -> (String, u64) {
    match result {
        QueryResult::Command { tag, rows_affected } => (tag.clone(), *rows_affected),
        other => panic!("expected command result, got {other:?}"),
    }
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn seed_day(engine: &Engine, day: u32, rows: usize) {
    // Two batches of deterministic rows (delta-like timestamps,
    // repeated symbols, a NULL every 997 rows).
    for start in (0..rows).step_by(500) {
        let end = (start + 500).min(rows);
        let mut values = String::new();
        for i in start..end {
            let sec = i % 60;
            let min = (i / 60) % 60;
            let px = if i % 997 == 0 {
                "NULL".to_string()
            } else {
                format!("{:.2}", 100.0 + (i % 100) as f64 * 0.01)
            };
            if !values.is_empty() {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-{day:02} 10:{min:02}:{sec:02}', 'S{}', {}, {})",
                i % 37,
                px,
                (i % 1000) as i64 - 500
            ));
        }
        ok(engine, &format!("INSERT INTO t VALUES {values}"));
    }
}

fn live_gen(root: &Path, date: &str, table: &str) -> PathBuf {
    let part = root.join(date).join(table);
    let current = std::fs::read_to_string(part.join("CURRENT"))
        .expect("CURRENT marker")
        .trim()
        .to_string();
    part.join(current)
}

fn has_manifest(root: &Path, date: &str) -> bool {
    let part = root.join(date).join("t");
    if !part.join("CURRENT").is_file() {
        return false; // never flipped to a generation dir (uncompressed)
    }
    live_gen(root, date, "t").join(".compression").is_file()
}

fn layout_codec_crc(root: &Path, date: &str) -> Option<u32> {
    let part = root.join(date).join("t");
    let text = std::fs::read_to_string(part.join(".layout")).ok()?;
    let mut it = text.split_whitespace();
    if it.next()? != "v2" {
        return None;
    }
    let _epoch = it.next()?;
    let _body = it.next()?;
    let _parted = it.next()?;
    let _body_crc = it.next()?;
    u32::from_str_radix(it.next()?, 16).ok()
}

fn is_closed_marker(root: &Path, date: &str) -> bool {
    root.join(date).join("t").join(".closed").is_file()
}

const SELECT_ALL: &str = "SELECT ts, sym, px, n FROM t ORDER BY ts, sym, n";

#[test]
fn compress_table_sql_round_trip_and_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (before, after, reopened) = {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
        );
        seed_day(&engine, 11, 3000);
        let date = Date::new(2026, 12, 11).expect("date");
        engine.close_partition("t", date).expect("close");

        let before = text_rows(&engine, SELECT_ALL);
        assert_eq!(before.len(), 3000);

        let (tag, affected) = tag_of(&ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'"));
        assert_eq!(tag, "COMPRESS TABLE");
        assert_eq!(affected, 1);
        assert!(has_manifest(&root, "2026.12.11"), "manifest must exist");
        assert!(layout_codec_crc(&root, "2026.12.11").is_some_and(|crc| crc != 0));

        let after = text_rows(&engine, SELECT_ALL);
        assert_eq!(before, after, "compressed reads must match raw twin");

        // Idempotent repeated statement.
        let (tag2, _) = tag_of(&ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'"));
        assert_eq!(tag2, "COMPRESS TABLE");

        // DELETE tombstone over the compressed generation.
        ok(&engine, "DELETE FROM t WHERE n < -490");
        let after_delete = text_rows(&engine, SELECT_ALL);
        assert!(after_delete.len() < before.len(), "delete must hide rows");
        assert!(
            after_delete.iter().all(|r| {
                r[3].as_ref()
                    .is_none_or(|v| v.parse::<i64>().expect("n") >= -490)
            }),
            "deleted rows must stay deleted over compressed storage"
        );
        (before, after_delete, ())
    };
    let _ = (after, reopened);
    // Reopen: manifest path + tombstone survive restart.
    let engine = Engine::open(&root).expect("reopen");
    let reopened_rows = text_rows(&engine, SELECT_ALL);
    assert_eq!(reopened_rows.len(), before.len() - 30);
}

#[test]
fn compress_older_open_autocloses_newest_open_refuses_unqualified_covers_rest() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_day(&engine, 11, 600);
    seed_day(&engine, 12, 600);
    let expected = text_rows(&engine, SELECT_ALL);

    // An explicit older-than-newest open date auto-closes as part of
    // the statement, then compresses.
    let (tag, affected) = tag_of(&ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'"));
    assert_eq!(tag, "COMPRESS TABLE");
    assert_eq!(affected, 1);
    assert!(
        is_closed_marker(&root, "2026.12.11"),
        "11 must be auto-closed"
    );
    assert!(has_manifest(&root, "2026.12.11"));
    assert_eq!(text_rows(&engine, SELECT_ALL), expected);

    // The newest open date is refused clearly and left untouched.
    let err = engine
        .execute("COMPRESS TABLE t FOR DATE '2026-12-12'")
        .expect_err("newest open partition must refuse");
    assert!(
        matches!(err, esuyo_tsdb::Error::Unsupported(ref m) if m.contains("newest")),
        "expected newest-open refusal, got {err:?}"
    );
    assert!(!has_manifest(&root, "2026.12.12"));
    assert!(!is_closed_marker(&root, "2026.12.12"));

    // Unqualified skips the open newest day; 11 is already compressed.
    let (_, affected) = tag_of(&ok(&engine, "COMPRESS TABLE t"));
    assert_eq!(affected, 0, "nothing newly eligible remains");

    // Once the newest day is closed (library close), the unqualified
    // form covers it; already-compressed 11 stays an idempotent no-op.
    engine
        .close_partition("t", Date::new(2026, 12, 12).expect("date"))
        .expect("close 12");
    let (_, affected) = tag_of(&ok(&engine, "COMPRESS TABLE t"));
    assert_eq!(affected, 1, "only the newly compressed day counts");
    assert!(has_manifest(&root, "2026.12.12"));
    assert_eq!(text_rows(&engine, SELECT_ALL), expected);
}

#[test]
fn compress_autoclose_late_rows_refused_newest_inserts_flow() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_day(&engine, 11, 500);
    seed_day(&engine, 12, 500);
    seed_day(&engine, 13, 500);
    let expected = text_rows(&engine, SELECT_ALL);

    let (_, affected) = tag_of(&ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'"));
    assert_eq!(affected, 1);
    assert!(has_manifest(&root, "2026.12.11"));

    // Late rows for the compressed day are refused with guidance.
    let err = engine
        .execute("INSERT INTO t VALUES ('2026-12-11 12:00:00', 'S1', 1.5, 42)")
        .expect_err("late row for compressed day must refuse");
    assert!(
        matches!(err, esuyo_tsdb::Error::PartitionClosed(_)),
        "expected PartitionClosed, got {err:?}"
    );
    assert!(
        err.to_string()
            .contains("late rows for a closed/compressed date"),
        "guidance must explain the refusal, got {err}"
    );

    // INSERTs to the open newest day keep flowing.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-13 12:00:00', 'S1', 1.5, 42)",
    );
    let with_late_newest = text_rows(&engine, SELECT_ALL);
    assert_eq!(with_late_newest.len(), expected.len() + 1);

    // Unqualified compresses the remaining older day (12) only.
    let (_, affected) = tag_of(&ok(&engine, "COMPRESS TABLE t"));
    assert_eq!(affected, 1);
    assert!(has_manifest(&root, "2026.12.12"));
    assert!(!has_manifest(&root, "2026.12.13"), "newest stays open/raw");

    // Idempotent re-runs report 0 newly compressed.
    let (_, affected) = tag_of(&ok(&engine, "COMPRESS TABLE t"));
    assert_eq!(affected, 0);
    let (_, affected) = tag_of(&ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-12'"));
    assert_eq!(affected, 0);
    assert_eq!(text_rows(&engine, SELECT_ALL), with_late_newest);
}

#[test]
fn compress_autoclose_clustered_seal_vacuums_tombstone() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
    );
    seed_day(&engine, 11, 600);
    seed_day(&engine, 12, 600);
    // Live tombstone on the older, clustered day: the auto-close
    // seals first, vacuum-filtering it, so compression proceeds.
    ok(&engine, "DELETE FROM t WHERE n < -480");
    let expected = text_rows(&engine, SELECT_ALL);
    assert!(expected.len() < 1200, "delete must hide rows");

    let (_, affected) = tag_of(&ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'"));
    assert_eq!(affected, 1);
    assert!(is_closed_marker(&root, "2026.12.11"));
    assert!(has_manifest(&root, "2026.12.11"));
    assert_eq!(text_rows(&engine, SELECT_ALL), expected);
}

#[test]
fn compress_autoclose_unclustered_tombstone_refuses_before_close() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_day(&engine, 11, 600);
    seed_day(&engine, 12, 600);
    ok(&engine, "DELETE FROM t WHERE n < -480");

    let err = engine
        .execute("COMPRESS TABLE t FOR DATE '2026-12-11'")
        .expect_err("unclustered tombstone must refuse");
    assert!(
        matches!(err, esuyo_tsdb::Error::Unsupported(ref m) if m.contains("live tombstone")),
        "expected live-tombstone refusal, got {err:?}"
    );
    // Atomic preflight: nothing was closed or compressed.
    assert!(!is_closed_marker(&root, "2026.12.11"));
    assert!(!has_manifest(&root, "2026.12.11"));
    // The partition is still open for appends.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 12:30:00', 'S2', 2.5, 7)",
    );
}

#[test]
fn compress_in_memory_table_refuses() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_day(&engine, 11, 10);
    let err = engine
        .execute("COMPRESS TABLE t FOR DATE '2026-12-11'")
        .expect_err("in-memory table must refuse");
    assert!(
        matches!(err, esuyo_tsdb::Error::Unsupported(_)),
        "got {err:?}"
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

#[test]
fn compress_replicates_kind20_and_follower_converges() {
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    ok(
        &leader,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_day(&leader, 11, 2000);
    leader
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("leader close");
    let expected = text_rows(&leader, SELECT_ALL);

    let (tag, affected) = tag_of(&ok(&leader, "COMPRESS TABLE t FOR DATE '2026-12-11'"));
    assert_eq!(tag, "COMPRESS TABLE");
    assert_eq!(affected, 1);
    assert_eq!(text_rows(&leader, SELECT_ALL), expected);
    let leader_crc = layout_codec_crc(ldir.path(), "2026.12.11").expect("leader v2 layout");

    // Replay the whole leader WAL (incl. kind-20 CompressPartition)
    // onto a fresh replica, in order.
    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 10_000).expect("read leader wal");
    assert!(
        records
            .iter()
            .any(|r| matches!(r.kind, RecordKind::CompressPartition { .. })),
        "leader WAL must carry a CompressPartition record"
    );
    let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    for rec in &records {
        replica.apply_log_record(rec).expect("replica replay");
    }
    // #447: follower compress publishes from the background worker;
    // settle it before asserting the published generation.
    esuyo_tsdb::bg_compress::wait_all_settled(rdir.path());
    assert!(
        has_manifest(rdir.path(), "2026.12.11"),
        "replica must compress"
    );
    assert_eq!(
        layout_codec_crc(rdir.path(), "2026.12.11"),
        Some(leader_crc),
        "follower codec_crc must converge to the leader's"
    );
    assert_eq!(text_rows(&replica, SELECT_ALL), expected);

    // Idempotent replay of the compress record.
    let compress_rec = records
        .iter()
        .find(|r| matches!(r.kind, RecordKind::CompressPartition { .. }))
        .expect("compress record")
        .clone();
    replica
        .apply_log_record(&compress_rec)
        .expect("idempotent replay");

    // Fence: a forged expected codec_crc must be rejected loudly.
    let forged_kind = match &compress_rec.kind {
        RecordKind::CompressPartition {
            table,
            date,
            source_desc,
            expected_desc,
            suite,
            plan_id,
        } => {
            let mut forged_desc = *expected_desc;
            forged_desc.codec_crc ^= 0x5a5a_5a5a;
            RecordKind::CompressPartition {
                table: table.clone(),
                date: *date,
                source_desc: *source_desc,
                expected_desc: forged_desc,
                suite: *suite,
                plan_id: *plan_id,
            }
        }
        other => panic!("unexpected record {other:?}"),
    };
    let forged = LogRecord::new(compress_rec.seq + 1000, compress_rec.term, forged_kind);
    let err = replica
        .apply_log_record(&forged)
        .expect_err("forged codec_crc must fence");
    assert!(
        matches!(err, esuyo_tsdb::Error::CorruptLog(_)),
        "expected layout fence CorruptLog, got {err:?}"
    );
}

#[test]
fn compress_replicated_autoclose_logs_close_then_compress_and_converges() {
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    ok(
        &leader,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_day(&leader, 11, 1500);
    seed_day(&leader, 12, 1500);
    let expected = text_rows(&leader, SELECT_ALL);

    // Explicit older open date: the statement logs ClosePartition
    // then CompressPartition; no library close involved.
    let (_, affected) = tag_of(&ok(&leader, "COMPRESS TABLE t FOR DATE '2026-12-11'"));
    assert_eq!(affected, 1);
    assert!(is_closed_marker(ldir.path(), "2026.12.11"));
    assert!(has_manifest(ldir.path(), "2026.12.11"));
    assert_eq!(text_rows(&leader, SELECT_ALL), expected);
    let leader_crc = layout_codec_crc(ldir.path(), "2026.12.11").expect("leader v2 layout");

    // Late rows are refused on the leader; the newest day still flows.
    let err = leader
        .execute("INSERT INTO t VALUES ('2026-12-11 12:00:00', 'S1', 1.5, 42)")
        .expect_err("late row must refuse on leader");
    assert!(
        matches!(err, esuyo_tsdb::Error::PartitionClosed(_)),
        "got {err:?}"
    );

    // WAL order: ClosePartition(11) precedes CompressPartition(11).
    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 10_000).expect("read leader wal");
    let close_idx = records.iter().position(|r| {
        matches!(r.kind, RecordKind::ClosePartition { date, .. } if date.to_string() == "2026.12.11")
    });
    let compress_idx = records.iter().position(|r| {
        matches!(r.kind, RecordKind::CompressPartition { date, .. } if date.to_string() == "2026.12.11")
    });
    assert!(close_idx.is_some(), "WAL must carry ClosePartition for 11");
    assert!(
        compress_idx.is_some(),
        "WAL must carry CompressPartition for 11"
    );
    assert!(
        close_idx.unwrap() < compress_idx.unwrap(),
        "ClosePartition must precede CompressPartition"
    );

    // Full replay converges: replica closes, compresses, same crc/rows.
    let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    for rec in &records {
        replica.apply_log_record(rec).expect("replica replay");
    }
    // #447: settle the follower's background compress publish.
    esuyo_tsdb::bg_compress::wait_all_settled(rdir.path());
    assert!(is_closed_marker(rdir.path(), "2026.12.11"));
    assert!(has_manifest(rdir.path(), "2026.12.11"));
    assert_eq!(
        layout_codec_crc(rdir.path(), "2026.12.11"),
        Some(leader_crc),
        "follower codec_crc must converge to the leader's"
    );
    assert_eq!(text_rows(&replica, SELECT_ALL), expected);

    // The newest open day is refused on the leader too.
    let err = leader
        .execute("COMPRESS TABLE t FOR DATE '2026-12-12'")
        .expect_err("newest open must refuse on leader");
    assert!(
        matches!(err, esuyo_tsdb::Error::Unsupported(ref m) if m.contains("newest")),
        "got {err:?}"
    );
}

#[test]
fn alter_over_compressed_partition_preserves_data() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_day(&engine, 11, 1500);
    engine
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    assert!(has_manifest(&root, "2026.12.11"));
    let before = text_rows(&engine, "SELECT sym, px, n FROM t ORDER BY n, sym");

    // ADD COLUMN over a compressed source (decoded mirror path).
    ok(&engine, "ALTER TABLE t ADD COLUMN qty LONG DEFAULT 7");
    let after_add = text_rows(&engine, "SELECT sym, px, n, qty FROM t ORDER BY n, sym");
    assert_eq!(after_add.len(), before.len());
    for (b, a) in before.iter().zip(after_add.iter()) {
        assert_eq!(
            &a[..3],
            &b[..3],
            "row data must survive ALTER over compressed source"
        );
        assert_eq!(a[3].as_deref(), Some("7"), "added column default must fill");
    }
    // ALTER output generation is raw (re-compression is a later sweep).
    assert!(
        !live_gen(&root, "2026.12.11", "t")
            .join(".compression")
            .exists(),
        "ALTER output must be a raw generation"
    );

    // DROP COLUMN over the (now raw) generation also works.
    ok(&engine, "ALTER TABLE t DROP COLUMN px");
    let after_drop = text_rows(&engine, "SELECT sym, n, qty FROM t ORDER BY n, sym");
    assert_eq!(after_drop.len(), before.len());
}

#[test]
fn seal_over_compressed_partition_is_idempotent_and_readable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
    );
    seed_day(&engine, 11, 1500);
    // Clustered close seals first; compress the sealed+closed gen.
    engine
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    assert!(has_manifest(&root, "2026.12.11"));
    let before = text_rows(&engine, SELECT_ALL);

    // SEAL over the compressed generation: idempotent fast path
    // (rows from the manifest, .parted carried into the cz gen).
    let (tag, _) = tag_of(&ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'"));
    assert_eq!(tag, "SEAL TABLE");
    assert_eq!(text_rows(&engine, SELECT_ALL), before);
    // Grouped query over the sealed compressed partition.
    let grouped = text_rows(
        &engine,
        "SELECT sym, COUNT(*) FROM t GROUP BY sym ORDER BY sym",
    );
    assert!(!grouped.is_empty());
    let total: usize = grouped
        .iter()
        .map(|r| {
            r[1].as_ref()
                .expect("count")
                .parse::<usize>()
                .expect("count")
        })
        .sum();
    assert_eq!(total, 1500);
}

#[test]
fn repair_partitions_skips_compressed_generation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_day(&engine, 11, 800);
    engine
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    let before = text_rows(&engine, SELECT_ALL);
    let gen = live_gen(&root, "2026.12.11", "t");
    let files_before: Vec<String> = std::fs::read_dir(&gen)
        .expect("gen dir")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();

    // REPAIR must not write raw column files into the compressed gen.
    ok(&engine, "ALTER TABLE t REPAIR PARTITIONS");
    let after = text_rows(&engine, SELECT_ALL);
    assert_eq!(before, after);
    let files_after: Vec<String> = std::fs::read_dir(&gen)
        .expect("gen dir")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        files_before, files_after,
        "repair must not touch a compressed generation"
    );
}

#[test]
#[cfg(feature = "server")]
fn snapshot_of_compressed_partition_installs_and_converges() {
    use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let sdir = tempfile::tempdir().expect("snap dir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    ok(
        &leader,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_day(&leader, 11, 2000);
    leader
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(&leader, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    // Tombstone over the compressed generation: visible < physical.
    ok(&leader, "DELETE FROM t WHERE n < -480");
    let expected = text_rows(&leader, SELECT_ALL);
    assert!(expected.len() < 2000);

    let manifest = create_snapshot(&leader, &lstate, sdir.path()).expect("create snapshot");
    let (replica, rstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    install_snapshot(&replica, &rstate, sdir.path(), &manifest, false).expect("install snapshot");
    assert!(
        has_manifest(rdir.path(), "2026.12.11"),
        "snapshot must carry the compressed gen"
    );
    assert_eq!(
        text_rows(&replica, SELECT_ALL),
        expected,
        "installed snapshot must match the leader exactly (no truncated raw siblings)"
    );
}

fn sorted_text_rows(mut rows: Vec<Vec<Option<String>>>) -> Vec<Vec<Option<String>>> {
    rows.sort();
    rows
}

/// The live generation of `date` after an ALTER must not carry the
/// dropped column's file, and a surviving `.compression` manifest
/// (if the rebuild re-compressed) must list exactly the new
/// schema's columns (#192). Before the fix the DROP was
/// metadata-only: the manifest kept the dropped column, queries
/// failed with "compression manifest has 4 columns but schema has
/// 3", and reopening the engine failed outright.
fn assert_live_gen_consistent_after_drop(root: &Path, date: &str, dropped: &str, ncols: usize) {
    let gen = live_gen(root, date, "t");
    assert!(
        !gen.join(dropped).exists(),
        "dropped column file {dropped} must not remain in live gen {}",
        gen.display()
    );
    assert!(
        !gen.join(format!("{dropped}.cz")).exists(),
        "dropped column container {dropped}.cz must not remain in live gen {}",
        gen.display()
    );
    let manifest = gen.join(".compression");
    if manifest.is_file() {
        let text = std::fs::read_to_string(&manifest).expect("manifest readable");
        let lines = text
            .lines()
            .filter(|l| l.starts_with("C ") || l.starts_with("C\t"))
            .count();
        assert_eq!(
            lines, ncols,
            "surviving manifest must list exactly the new schema's {ncols} columns"
        );
    }
}

#[test]
fn drop_column_on_compressed_generation_rebuilds_consistently() {
    // Middle (px, DOUBLE), last (n, LONG) and symbol (sym) drops.
    for (dropped, dropped_idx, select_sql) in [
        ("px", 2usize, "SELECT ts, sym, n FROM t"),
        ("n", 3usize, "SELECT ts, sym, px FROM t"),
        ("sym", 1usize, "SELECT ts, px, n FROM t"),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let expected: Vec<Vec<Option<String>>> = {
            let engine = Engine::open(&root).expect("open");
            ok(
                &engine,
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
            );
            seed_day(&engine, 11, 800);
            engine
                .close_partition("t", Date::new(2026, 12, 11).expect("date"))
                .expect("close");
            ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
            assert!(
                has_manifest(&root, "2026.12.11"),
                "setup: day 11 must be compressed before DROP {dropped}"
            );
            let before = text_rows(&engine, SELECT_ALL);
            let expected: Vec<Vec<Option<String>>> = before
                .iter()
                .map(|row| {
                    row.iter()
                        .enumerate()
                        .filter(|(i, _)| *i != dropped_idx)
                        .map(|(_, v)| v.clone())
                        .collect()
                })
                .collect();
            ok(&engine, &format!("ALTER TABLE t DROP COLUMN {dropped}"));
            let after = text_rows(&engine, select_sql);
            assert_eq!(
                sorted_text_rows(after),
                sorted_text_rows(expected.clone()),
                "DROP {dropped} on compressed gen: live rows must be the pre-DROP rows minus {dropped}"
            );
            assert_live_gen_consistent_after_drop(&root, "2026.12.11", dropped, 3);
            expected
        };
        // Restart returns the same data (before the fix, reopen
        // failed on the stale manifest).
        let engine = Engine::open(&root).expect("reopen after DROP on compressed gen");
        assert_eq!(
            sorted_text_rows(text_rows(&engine, select_sql)),
            sorted_text_rows(expected),
            "DROP {dropped}: rows after restart"
        );
        drop(engine);
        // Offline checksum/LENGTH audit accepts the tree.
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify_data_dir");
        for (_, report) in &reports {
            assert!(
                report.length_issues.is_empty() && report.wal_issues.is_empty(),
                "verify-data findings after DROP {dropped}: length={:?} wal={:?}",
                report.length_issues,
                report.wal_issues
            );
        }
    }
}

#[test]
fn drop_column_on_compressed_with_delete_overlay() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let expected: Vec<Vec<Option<String>>> = {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
        );
        seed_day(&engine, 11, 800);
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close");
        ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
        ok(&engine, "DELETE FROM t WHERE n < -490");
        let expected = text_rows(&engine, "SELECT ts, sym, n FROM t");
        assert!(
            !expected.is_empty() && expected.len() < 800,
            "delete overlay live"
        );
        ok(&engine, "ALTER TABLE t DROP COLUMN px");
        assert_eq!(
            sorted_text_rows(text_rows(&engine, "SELECT ts, sym, n FROM t")),
            sorted_text_rows(expected.clone()),
            "delete overlay must survive DROP px on a compressed gen"
        );
        assert_live_gen_consistent_after_drop(&root, "2026.12.11", "px", 3);
        expected
    };
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        sorted_text_rows(text_rows(&engine, "SELECT ts, sym, n FROM t")),
        sorted_text_rows(expected),
        "delete overlay after restart"
    );
}

#[test]
fn drop_column_after_two_compressed_generations() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let expected: Vec<Vec<Option<String>>> = {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
        );
        seed_day(&engine, 11, 600);
        seed_day(&engine, 12, 600);
        for day in [11u8, 12u8] {
            engine
                .close_partition("t", Date::new(2026, 12, day).expect("date"))
                .expect("close");
            ok(
                &engine,
                &format!("COMPRESS TABLE t FOR DATE '2026-12-{day:02}'"),
            );
        }
        assert!(has_manifest(&root, "2026.12.11") && has_manifest(&root, "2026.12.12"));
        let expected = text_rows(&engine, "SELECT ts, sym, n FROM t");
        assert_eq!(expected.len(), 1200);
        ok(&engine, "ALTER TABLE t DROP COLUMN px");
        assert_eq!(
            sorted_text_rows(text_rows(&engine, "SELECT ts, sym, n FROM t")),
            sorted_text_rows(expected.clone())
        );
        for date in ["2026.12.11", "2026.12.12"] {
            assert_live_gen_consistent_after_drop(&root, date, "px", 3);
        }
        expected
    };
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        sorted_text_rows(text_rows(&engine, "SELECT ts, sym, n FROM t")),
        sorted_text_rows(expected)
    );
}

#[test]
fn drop_then_add_same_name_on_compressed_generation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    seed_day(&engine, 11, 800);
    engine
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    ok(&engine, "ALTER TABLE t DROP COLUMN px");
    ok(&engine, "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 9.5");
    let rows = text_rows(&engine, "SELECT px FROM t");
    assert_eq!(rows.len(), 800);
    for row in &rows {
        let v: f64 = row[0]
            .as_deref()
            .expect("px present")
            .parse()
            .expect("px numeric");
        assert!(
            (v - 9.5).abs() < 1e-9,
            "re-added px must carry the default, got {v}"
        );
    }
}

#[test]
fn drop_timestamp_column_on_compressed_generation_is_refused_intact() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let before: Vec<Vec<Option<String>>> = {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
        );
        seed_day(&engine, 11, 400);
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close");
        ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
        let before = text_rows(&engine, SELECT_ALL);
        assert!(
            engine.execute("ALTER TABLE t DROP COLUMN ts").is_err(),
            "DROP of the designated timestamp column must be refused"
        );
        assert_eq!(text_rows(&engine, SELECT_ALL), before);
        assert!(
            has_manifest(&root, "2026.12.11"),
            "refused DROP must leave the compressed generation intact"
        );
        before
    };
    let engine = Engine::open(&root).expect("reopen after refused DROP");
    assert_eq!(text_rows(&engine, SELECT_ALL), before);
}

/// #197: COMPRESS, then an ALTER (or DELETE/UPDATE/SEAL), then
/// COMPRESS again on a replicated (WAL-logged) engine must leave a
/// tree the next open accepts. Before the fix the lagged-checkpoint
/// replay of the first CompressPartition fenced on the final
/// descriptor (`live layout epoch N != expected epoch N-1 /
/// codec_crc differs`) even though live reads and verify-data were
/// clean. Each variant reopens the same root through a fresh
/// replicated engine (full WAL replay against the final disk state)
/// and requires identical rows plus a clean offline audit.
#[test]
fn alter_then_recompress_reopens_cleanly_replicated() {
    const COMPRESS11: &str = "COMPRESS TABLE t FOR DATE '2026-12-11'";
    let variants: &[(&str, &[&str], &str)] = &[
        (
            "drop+recompress",
            &["ALTER TABLE t DROP COLUMN px", COMPRESS11],
            "SELECT ts, sym, n FROM t ORDER BY ts, sym, n",
        ),
        (
            "add+recompress",
            &[
                "ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 7.5",
                COMPRESS11,
            ],
            "SELECT ts, sym, px, n, extra FROM t ORDER BY ts, sym, n",
        ),
        (
            "rename+recompress",
            &["ALTER TABLE t RENAME COLUMN px TO price", COMPRESS11],
            "SELECT ts, sym, price, n FROM t ORDER BY ts, sym, n",
        ),
        (
            "retype+recompress",
            &[
                "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE",
                COMPRESS11,
            ],
            "SELECT ts, sym, px, n FROM t ORDER BY ts, sym, n",
        ),
        (
            "drop+seal+recompress",
            &[
                "ALTER TABLE t DROP COLUMN px",
                "SEAL TABLE t FOR DATE '2026-12-11'",
                COMPRESS11,
            ],
            "SELECT ts, sym, n FROM t ORDER BY ts, sym, n",
        ),
        (
            "drop+recompress+add",
            &[
                "ALTER TABLE t DROP COLUMN px",
                COMPRESS11,
                "ALTER TABLE t ADD COLUMN zz DOUBLE DEFAULT 1.5",
            ],
            "SELECT ts, sym, n, zz FROM t ORDER BY ts, sym, n",
        ),
        (
            "update+seal+recompress",
            &[
                "UPDATE t SET px = 1.25 WHERE n < -490",
                "SEAL TABLE t FOR DATE '2026-12-11'",
                COMPRESS11,
            ],
            "SELECT ts, sym, px, n FROM t ORDER BY ts, sym, n",
        ),
        (
            "delete+seal+recompress",
            &[
                "DELETE FROM t WHERE n < -490",
                "SEAL TABLE t FOR DATE '2026-12-11'",
                COMPRESS11,
            ],
            "SELECT ts, sym, px, n FROM t ORDER BY ts, sym, n",
        ),
    ];
    for (label, steps, select) in variants {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let expected: Vec<Vec<Option<String>>> = {
            let (engine, _state) = repl_engine(&root, Role::Leader, "leader197");
            ok(
                &engine,
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
            );
            seed_day(&engine, 11, 300);
            engine
                .close_partition("t", Date::new(2026, 12, 11).expect("date"))
                .expect("close");
            ok(&engine, COMPRESS11);
            assert!(
                has_manifest(&root, "2026.12.11"),
                "{label}: setup compressed"
            );
            for step in *steps {
                ok(&engine, step);
            }
            text_rows(&engine, select)
        };
        // Reopen through a fresh replicated engine: startup replays
        // the WAL (incl. both CompressPartition records) against the
        // final disk state. This is the #197 brick point.
        let (engine, _state) = repl_engine(&root, Role::Leader, "leader197");
        assert_eq!(
            text_rows(&engine, select),
            expected,
            "{label}: rows after replicated reopen"
        );
        drop(engine);
        let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify_data_dir");
        for (_, report) in &reports {
            assert!(
                report.length_issues.is_empty() && report.wal_issues.is_empty(),
                "{label}: verify-data findings: length={:?} wal={:?}",
                report.length_issues,
                report.wal_issues
            );
        }
    }
}

/// #197 companion: DELETE (live tombstone) then COMPRESS on the
/// already-compressed partition is an idempotent no-op (no second
/// CompressPartition logged) and the tree must still reopen with
/// the delete overlay intact.
#[test]
fn delete_then_compress_refused_and_reopens_replicated() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let expected: Vec<Vec<Option<String>>> = {
        let (engine, _state) = repl_engine(&root, Role::Leader, "leader197d");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
        );
        seed_day(&engine, 11, 300);
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close");
        ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
        ok(&engine, "DELETE FROM t WHERE n < -490");
        let expected = text_rows(&engine, SELECT_ALL);
        // Already compressed: COMPRESS is an idempotent no-op (0
        // newly compressed) — it must not error, must not log a
        // second CompressPartition, and must leave the delete
        // overlay intact.
        let (tag, affected) = tag_of(&ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'"));
        assert_eq!(tag, "COMPRESS TABLE");
        assert_eq!(affected, 0, "already-compressed partition is a no-op");
        assert_eq!(text_rows(&engine, SELECT_ALL), expected);
        expected
    };
    let (engine, _state) = repl_engine(&root, Role::Leader, "leader197d");
    assert_eq!(text_rows(&engine, SELECT_ALL), expected);
}

// ---------------------------------------------------------------------------
// #200: DROP COLUMN path selection is per partition and observable
// without timing: a metadata-only DROP flips no generation
// (`CURRENT` unchanged), a rebuild flips to a fresh raw generation.
// ---------------------------------------------------------------------------

fn current_gen_name(root: &Path, date: &str) -> Option<String> {
    std::fs::read_to_string(root.join(date).join("t").join("CURRENT"))
        .ok()
        .map(|s| s.trim().to_string())
}

fn assert_verify_clean(root: &Path, ctx: &str) {
    let reports = esuyo_tsdb::verify_data_dir(root).expect("verify_data_dir");
    for (_, report) in &reports {
        assert!(
            report.length_issues.is_empty() && report.wal_issues.is_empty(),
            "{ctx}: verify-data findings: length={:?} wal={:?}",
            report.length_issues,
            report.wal_issues
        );
    }
}

#[test]
fn drop_on_uncompressed_stays_metadata_only() {
    // Negative control for #200: on the round-1 code (every DROP
    // rebuilds) the CURRENT generation changes here and this test
    // fails.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let expected: Vec<Vec<Option<String>>> = {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
        );
        seed_day(&engine, 11, 800);
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close");
        assert!(
            !has_manifest(&root, "2026.12.11"),
            "setup: day 11 must be uncompressed"
        );
        let gen_before = current_gen_name(&root, "2026.12.11");
        let expected = text_rows(&engine, "SELECT ts, sym, n FROM t");
        ok(&engine, "ALTER TABLE t DROP COLUMN px");
        assert_eq!(
            current_gen_name(&root, "2026.12.11"),
            gen_before,
            "uncompressed DROP must stay metadata-only (no generation flip)"
        );
        assert!(
            !has_manifest(&root, "2026.12.11"),
            "metadata-only DROP must not invent a manifest"
        );
        assert_eq!(
            sorted_text_rows(text_rows(&engine, "SELECT ts, sym, n FROM t")),
            sorted_text_rows(expected.clone())
        );
        expected
    };
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        sorted_text_rows(text_rows(&engine, "SELECT ts, sym, n FROM t")),
        sorted_text_rows(expected)
    );
    drop(engine);
    assert_verify_clean(&root, "uncompressed metadata-only DROP");
}

#[test]
fn drop_on_clustered_uncompressed_stays_metadata_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let expected: Vec<Vec<Option<String>>> = {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
        );
        seed_day(&engine, 11, 800);
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close");
        assert!(
            !has_manifest(&root, "2026.12.11"),
            "setup: clustered day 11 must be uncompressed"
        );
        assert!(
            live_gen(&root, "2026.12.11", "t")
                .join("sym.parted")
                .is_file(),
            "setup: sealed clustered generation carries sym.parted"
        );
        let gen_before = current_gen_name(&root, "2026.12.11");
        let expected = text_rows(&engine, "SELECT ts, sym, n FROM t");
        ok(&engine, "ALTER TABLE t DROP COLUMN px");
        assert_eq!(
            current_gen_name(&root, "2026.12.11"),
            gen_before,
            "clustered uncompressed DROP must stay metadata-only"
        );
        assert_eq!(
            sorted_text_rows(text_rows(&engine, "SELECT ts, sym, n FROM t")),
            sorted_text_rows(expected.clone())
        );
        expected
    };
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        sorted_text_rows(text_rows(&engine, "SELECT ts, sym, n FROM t")),
        sorted_text_rows(expected)
    );
    drop(engine);
    assert_verify_clean(&root, "clustered uncompressed metadata-only DROP");
}

#[test]
fn drop_on_compressed_rebuilds_generation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let expected: Vec<Vec<Option<String>>> = {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
        );
        seed_day(&engine, 11, 800);
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close");
        ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
        assert!(
            has_manifest(&root, "2026.12.11"),
            "setup: day 11 must be compressed"
        );
        let gen_before = current_gen_name(&root, "2026.12.11");
        let expected = text_rows(&engine, "SELECT ts, sym, n FROM t");
        ok(&engine, "ALTER TABLE t DROP COLUMN px");
        assert_ne!(
            current_gen_name(&root, "2026.12.11"),
            gen_before,
            "compressed DROP must rebuild (flip to a fresh generation)"
        );
        assert!(
            !has_manifest(&root, "2026.12.11"),
            "rebuilt generation is raw (no stale manifest)"
        );
        assert_eq!(
            sorted_text_rows(text_rows(&engine, "SELECT ts, sym, n FROM t")),
            sorted_text_rows(expected.clone())
        );
        expected
    };
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        sorted_text_rows(text_rows(&engine, "SELECT ts, sym, n FROM t")),
        sorted_text_rows(expected)
    );
    drop(engine);
    assert_verify_clean(&root, "compressed rebuild DROP");
}

#[test]
fn drop_rebuilds_only_the_compressed_partition() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let expected: Vec<Vec<Option<String>>> = {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
        );
        seed_day(&engine, 11, 600);
        seed_day(&engine, 12, 600);
        for day in [11u8, 12u8] {
            engine
                .close_partition("t", Date::new(2026, 12, day).expect("date"))
                .expect("close");
        }
        ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
        assert!(
            has_manifest(&root, "2026.12.11") && !has_manifest(&root, "2026.12.12"),
            "setup: day 11 compressed, day 12 raw"
        );
        let gen11_before = current_gen_name(&root, "2026.12.11");
        let gen12_before = current_gen_name(&root, "2026.12.12");
        let expected = text_rows(&engine, "SELECT ts, sym, n FROM t");
        assert_eq!(expected.len(), 1200);
        ok(&engine, "ALTER TABLE t DROP COLUMN px");
        assert_ne!(
            current_gen_name(&root, "2026.12.11"),
            gen11_before,
            "the compressed partition must rebuild"
        );
        assert!(
            !has_manifest(&root, "2026.12.11"),
            "rebuilt compressed partition is raw again"
        );
        assert_eq!(
            current_gen_name(&root, "2026.12.12"),
            gen12_before,
            "the raw partition must stay metadata-only (same generation)"
        );
        assert_eq!(
            sorted_text_rows(text_rows(&engine, "SELECT ts, sym, n FROM t")),
            sorted_text_rows(expected.clone())
        );
        expected
    };
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        sorted_text_rows(text_rows(&engine, "SELECT ts, sym, n FROM t")),
        sorted_text_rows(expected)
    );
    drop(engine);
    assert_verify_clean(&root, "mixed-partition DROP");
}
