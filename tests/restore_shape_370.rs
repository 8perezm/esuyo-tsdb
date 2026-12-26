//! Regression test for #370, in plain words: when a table's shape
//! changes (a column is added, dropped, renamed or retyped) or its
//! rows are rewritten (COMPRESS/VACUUM), the database must first
//! durably mark how far it has got. Then, after a crash, a backup
//! restore or a point-in-time restore, it must never wake up,
//! replay an older-shape insert against the new shape, and silently
//! lose, duplicate or misread rows. If such an older-shape insert
//! still turns up out of order, it must refuse loudly instead of
//! guessing. The tests below pin exactly that: reachable histories
//! restore byte-for-byte, the checkpoint-before-rewrite mark is
//! persisted, and the unreachable/out-of-order cases refuse.
//!
//! Issue #370 round 4: the durable watermark is checkpointed BEFORE
//! any rewrite record (ALTER/VACUUM/COMPRESS/seal/close/drop)
//! dispatches in `apply_log_record_inner`, so after a real crash the
//! persisted watermark never lags a published rewrite and boot
//! replay never reaches a pre-rewrite Append against post-rewrite
//! files. That removes the need for replay-time conversion/guessing
//! (rounds 1-3 deleted): an older-shape Append that still arrives
//! out of order (live divergence or a hand-lagged state no real
//! crash can produce) keeps main's loud refusal.
//!
//! Reachable-shape coverage here is by live execution + offline
//! backup/restore + boot (no hand-edited `.repl_state` lag), plus
//! direct assertions that the checkpoint-before-rewrite persisted
//! the frontier seq. Server-level kill-9 histories are in
//! `repro370.py`/hunt356 evidence, not this file.

#![cfg(feature = "server")]

use std::fs;
use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::ops::{
    archive_wal_segments, backup_data_dir, backup_online, restore_backup, restore_backup_until,
    OnlineBackupOptions,
};
use esuyo_tsdb::{
    ColumnData, Date, Engine, EngineOptions, LogRecord, QueryResult, RecordKind, ReplConfig,
    ReplMode, ReplState, Role,
};

const CREATE6: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, \
                       rid LONG, tag TEXT) CLUSTER BY (sym)";
const CREATE7: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, \
                       rid LONG, tag TEXT, auxcol LONG) CLUSTER BY (sym)";
const D: &str = "2026-03-07";

/// 2026-03-07 10:00:00 UTC in nanoseconds.
const TS0_NS: i64 = 1_772_877_600_000_000_000;

fn repl_leader(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        mode: ReplMode::Manual,
        node_id: "leader-370".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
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

fn open_replicated(root: &Path, node: &str) -> Result<Engine, esuyo_tsdb::Error> {
    let cfg = ReplConfig {
        mode: ReplMode::Manual,
        node_id: node.to_string(),
        initial_role: Some(Role::Standalone),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(state),
            ..Default::default()
        },
    )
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

/// Persisted `applied_seq` in `.repl_state` (the durable watermark
/// boot replay starts from).
fn persisted_applied(data: &Path) -> u64 {
    let text = fs::read_to_string(data.join(".repl_state")).expect("repl_state");
    for line in text.lines() {
        if let Some(v) = line.strip_prefix("applied_seq=") {
            return v.trim().parse().expect("applied_seq value");
        }
    }
    panic!("no applied_seq in .repl_state:\n{text}");
}

fn insert_sql(rids: std::ops::RangeInclusive<i64>, with_auxcol: bool) -> String {
    let vals: Vec<String> = rids
        .map(|i| {
            let base = format!(
                "('{D} 10:{i:02}:00', 'S{}', {}.5, {}, {i}, 'tag{i}'",
                i % 3,
                i,
                i * 10
            );
            if with_auxcol {
                format!("{base}, {})", 100 + i)
            } else {
                format!("{base})")
            }
        })
        .collect();
    if with_auxcol {
        format!(
            "INSERT INTO t (ts,sym,px,qty,rid,tag,auxcol) VALUES {}",
            vals.join(", ")
        )
    } else {
        format!(
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES {}",
            vals.join(", ")
        )
    }
}

/// One older-shape (CREATE6) Append record carrying `rids` at `start_row`.
fn old_append(seq: u64, start_row: u64, rids: &[i64]) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::Append {
            table: "t".to_string(),
            date: Date::parse("2026.03.07").expect("date"),
            start_row,
            columns: vec![
                ColumnData::Timestamp(rids.iter().map(|i| 1_700_000_000_000_000_000 + i).collect()),
                ColumnData::SymbolStr(rids.iter().map(|i| Some(format!("S{}", i % 3))).collect()),
                ColumnData::Float(rids.iter().map(|i| *i as f64 + 0.5).collect()),
                ColumnData::Long(rids.iter().map(|i| i * 10).collect()),
                ColumnData::Long(rids.to_vec()),
                ColumnData::SymbolStr(rids.iter().map(|i| Some(format!("tag{i}"))).collect()),
            ],
        },
    )
}

/// Six-column CREATE6-shaped Append with explicit timestamps.
fn old_append_at(seq: u64, ts0: i64, start_row: u64, rids: &[i64]) -> LogRecord {
    let step = 60_000_000_000i64;
    LogRecord::new(
        seq,
        1,
        RecordKind::Append {
            table: "t".to_string(),
            date: Date::parse("2026.03.07").expect("date"),
            start_row,
            columns: vec![
                ColumnData::Timestamp(
                    rids.iter()
                        .enumerate()
                        .map(|(k, _)| ts0 + step * k as i64)
                        .collect(),
                ),
                ColumnData::SymbolStr(rids.iter().map(|i| Some(format!("S{i}"))).collect()),
                ColumnData::Float(rids.iter().map(|i| *i as f64 + 0.5).collect()),
                ColumnData::Long(rids.iter().map(|i| i * 10).collect()),
                ColumnData::Long(rids.to_vec()),
                ColumnData::SymbolStr(rids.iter().map(|i| Some(format!("tag{i}"))).collect()),
            ],
        },
    )
}

/// Write `rec` durably into the leader WAL without applying it, and lag
/// the persisted applied watermark to just before it. NOTE: post
/// round-4 this state is not crash-reachable (rewrites checkpoint
/// first); retained only to prove the loud-refusal guard still fires.
fn inject_frame(state: &ReplState, rec: &LogRecord) {
    let wal = state.wal().expect("leader wal");
    wal.append_at(rec).expect("append_at");
    state
        .force_set_applied_persisted(rec.seq - 1)
        .expect("lag watermark");
}

fn insert16(with_auxcol: bool) -> String {
    if with_auxcol {
        format!(
            "INSERT INTO t (ts,sym,px,qty,rid,tag,auxcol) VALUES \
             ('{D} 10:16:00','S1',16.5,160,16,'tag16',116)"
        )
    } else {
        format!(
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES \
             ('{D} 10:16:00','S1',16.5,160,16,'tag16')"
        )
    }
}

/// Live-execute the seed-1183 shape (inserts, DELETE, frontier insert,
/// COMPRESS, final ALTER), drop the engine with NO hand lag, offline
/// backup+restore, boot, and byte-compare against the live oracle.
fn boot_case(
    create: &str,
    pre: &[String],
    frontier_insert: &str,
    compress: bool,
    final_alter: &str,
    cols_after: &str,
) -> Vec<Vec<Option<String>>> {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let expected;
    {
        let (leader, _state) = repl_leader(&data);
        ok(&leader, create);
        for sql in pre {
            ok(&leader, sql);
        }
        ok(&leader, frontier_insert);
        if compress {
            ok(&leader, &format!("COMPRESS TABLE t FOR DATE '{D}'"));
            esuyo_tsdb::bg_seal::wait_all_settled(&data);
        }
        ok(&leader, final_alter);
        esuyo_tsdb::bg_seal::wait_all_settled(&data);
        esuyo_tsdb::bg_vacuum::wait_all_settled(&data);
        expected = text_rows(&leader, &format!("SELECT {cols_after} FROM t ORDER BY rid"));
    }
    let bak = tmp.path().join("bak");
    let restored = tmp.path().join("restored");
    backup_data_dir(&data, &bak).expect("offline backup");
    restore_backup(&bak, &restored).expect("offline restore");
    let engine = open_replicated(&restored, "restored-370").expect("restored tree must boot");
    let got = text_rows(&engine, &format!("SELECT {cols_after} FROM t ORDER BY rid"));
    assert_eq!(got, expected, "restored rows must be byte-exact vs live");
    got
}

#[test]
fn boot_after_pre_add_column_append_and_compress() {
    let got = boot_case(
        CREATE6,
        &[
            insert_sql(1..=15, false),
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('2026-03-08 10:00:00','S1',100.5,1000,100,'tag100')".to_string(),
            "DELETE FROM t WHERE rid <= 5".to_string(),
        ],
        &insert16(false),
        true,
        "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7",
        "rid, ts, sym, px, qty, tag, auxcol",
    );
    assert_eq!(got.len(), 12);
    assert!(got.iter().all(|r| r[6].as_deref() == Some("7")));
}

#[test]
fn boot_after_pre_drop_column_append_and_compress() {
    let got = boot_case(
        CREATE7,
        &[
            insert_sql(1..=15, true),
            "INSERT INTO t (ts,sym,px,qty,rid,tag,auxcol) VALUES ('2026-03-08 10:00:00','S1',100.5,1000,100,'tag100',200)".to_string(),
            "DELETE FROM t WHERE rid <= 5".to_string(),
        ],
        &insert16(true),
        true,
        "ALTER TABLE t DROP COLUMN auxcol",
        "rid, ts, sym, px, qty, tag",
    );
    assert_eq!(got.len(), 12);
    assert_eq!(got[10][0].as_deref(), Some("16"));
}

#[test]
fn boot_after_pre_rename_column_append_and_vacuum() {
    let got = boot_case(
        CREATE6,
        &[
            insert_sql(1..=15, false),
            "DELETE FROM t WHERE rid <= 5".to_string(),
            format!("VACUUM TABLE t FOR DATE '{D}'"),
        ],
        &insert16(false),
        false,
        "ALTER TABLE t RENAME COLUMN tag TO label",
        "rid, ts, sym, px, qty, label",
    );
    assert_eq!(got.len(), 11);
}

#[test]
fn boot_after_pre_retype_append_and_compress() {
    let got = boot_case(
        CREATE6,
        &[
            insert_sql(1..=15, false),
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('2026-03-08 10:00:00','S1',100.5,1000,100,'tag100')".to_string(),
            "DELETE FROM t WHERE rid <= 5".to_string(),
        ],
        &insert16(false),
        true,
        "ALTER TABLE t ALTER COLUMN qty SET DATA TYPE DOUBLE USING qty * 1.0",
        "rid, ts, sym, px, qty, tag",
    );
    assert_eq!(got.len(), 12);
    assert_eq!(got[10][4].as_deref(), Some("160"));
}

#[test]
fn checkpoint_before_alter_persists_frontier_seq() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE6);
    ok(&leader, &insert_sql(1..=10, false));
    let frontier = state.applied_seq();
    ok(&leader, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
    let persisted = persisted_applied(&data);
    assert!(
        persisted >= frontier,
        "checkpoint before ALTER must persist >= frontier {frontier}, got {persisted}"
    );
}

#[test]
fn checkpoint_before_compress_persists_frontier_seq() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE6);
    ok(&leader, &insert_sql(1..=10, false));
    ok(
        &leader,
        "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('2026-03-08 10:00:00','S1',100.5,1000,100,'tag100')",
    );
    let frontier = state.applied_seq();
    ok(&leader, &format!("COMPRESS TABLE t FOR DATE '{D}'"));
    esuyo_tsdb::bg_seal::wait_all_settled(&data);
    let persisted = persisted_applied(&data);
    assert!(
        persisted >= frontier,
        "checkpoint before COMPRESS must persist >= frontier {frontier}, got {persisted}"
    );
}

#[test]
fn checkpoint_before_vacuum_persists_frontier_seq() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE6);
    ok(&leader, &insert_sql(1..=10, false));
    ok(&leader, "DELETE FROM t WHERE rid <= 3");
    let frontier = state.applied_seq();
    ok(&leader, &format!("VACUUM TABLE t FOR DATE '{D}'"));
    esuyo_tsdb::bg_vacuum::wait_all_settled(&data);
    let persisted = persisted_applied(&data);
    assert!(
        persisted >= frontier,
        "checkpoint before VACUUM must persist >= frontier {frontier}, got {persisted}"
    );
}

#[test]
fn older_shape_append_after_alter_refuses_loudly() {
    // Direct out-of-order apply (append after the ALTER already
    // applied): no conversion exists in round 4; main's guard
    // refuses instead of guessing.
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE6);
    ok(&leader, &insert_sql(1..=10, false));
    ok(&leader, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
    let rec = old_append(state.applied_seq() + 1, 10, &[11]);
    let err = leader
        .apply_log_record(&rec)
        .expect_err("out-of-order older-shape append must refuse");
    assert!(
        err.to_string().contains("refusing to drop rows silently")
            || err.to_string().contains("ahead of current"),
        "unexpected error: {err}"
    );
}

#[test]
fn probe_a_retype_unlanded_append_refuses_at_boot() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    {
        let (leader, state) = repl_leader(&data);
        ok(
            &leader,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
        );
        ok(
            &leader,
            "INSERT INTO t VALUES ('2026-03-07 10:00:00','A',1)",
        );
        ok(
            &leader,
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10",
        );
        let seq = state.applied_seq() + 1;
        let rec = LogRecord::new(
            seq,
            1,
            RecordKind::Append {
                table: "t".to_string(),
                date: Date::parse("2026.03.07").expect("date"),
                start_row: 1,
                columns: vec![
                    ColumnData::Timestamp(vec![TS0_NS + 3_600_000_000_000]),
                    ColumnData::SymbolStr(vec![Some("A".to_string())]),
                    ColumnData::Long(vec![777]),
                ],
            },
        );
        inject_frame(&state, &rec);
    }
    let err = match open_replicated(&data, "probe-a") {
        Ok(_) => panic!("boot must refuse unlanded retyped row"),
        Err(e) => e,
    };
    assert!(
        err.to_string().contains("refusing to drop rows silently")
            || err.to_string().contains("ahead of current")
            || err.to_string().contains("closed"),
        "unexpected error: {err}"
    );
}

#[test]
fn probe_c_ambiguous_drop_add_refuses_instead_of_wrong_values() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(
        &leader,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, a LONG, b LONG, c SYMBOL) CLUSTER BY (sym)",
    );
    ok(&leader, "ALTER TABLE t DROP COLUMN c");
    ok(&leader, "ALTER TABLE t ADD COLUMN c SYMBOL DEFAULT 'NEW_C'");
    ok(&leader, "ALTER TABLE t ADD COLUMN extra LONG DEFAULT 55");
    let rec = LogRecord::new(
        state.applied_seq() + 1,
        1,
        RecordKind::Append {
            table: "t".to_string(),
            date: Date::parse("2026.03.07").expect("date"),
            start_row: 0,
            columns: vec![
                ColumnData::Timestamp(vec![TS0_NS, TS0_NS + 60_000_000_000]),
                ColumnData::SymbolStr(vec![Some("S0".to_string()), Some("S1".to_string())]),
                ColumnData::Long(vec![1, 3]),
                ColumnData::Long(vec![2, 4]),
                ColumnData::SymbolStr(vec![Some("OLD_C".to_string()), Some("OLD_C2".to_string())]),
            ],
        },
    );
    let res = leader.apply_log_record(&rec);
    assert!(
        matches!(res, Err(esuyo_tsdb::Error::CorruptLog(_)))
            || matches!(res, Err(esuyo_tsdb::Error::LogGap(_))),
        "ambiguous older-shape append must refuse loudly, got {res:?}"
    );
    assert_eq!(text_rows(&leader, "SELECT a FROM t").len(), 0);
}

#[test]
fn pitr_replays_pre_alter_inserts_in_order() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE6);
    ok(&leader, &insert_sql(1..=10, false));
    let backup = tmp.path().join("backup");
    let report =
        backup_online(&leader, &backup, &OnlineBackupOptions::default()).expect("base backup");
    let _base_seq = report.wal_seq.expect("base wal_seq");
    ok(&leader, &insert_sql(11..=15, false));
    ok(&leader, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
    ok(
        &leader,
        "INSERT INTO t (ts,sym,px,qty,rid,tag,auxcol) VALUES \
         ('2026-03-07 12:00:00','S0',16.5,160,16,'tag16',9)",
    );
    let until = state.applied_seq();
    let expected = text_rows(
        &leader,
        "SELECT rid, ts, sym, px, qty, tag, auxcol FROM t ORDER BY rid",
    );
    let archive = tmp.path().join("wal-archive");
    let r = archive_wal_segments(&data.join("wal"), &archive).expect("archive wal");
    assert!(r.copied > 0, "archive copied nothing");
    let pitr = tmp.path().join("pitr");
    restore_backup_until(&backup, &pitr, &archive, until).expect("pitr restore");
    let engine = Engine::open(&pitr).expect("open pitr");
    let got = text_rows(
        &engine,
        "SELECT rid, ts, sym, px, qty, tag, auxcol FROM t ORDER BY rid",
    );
    assert_eq!(
        got, expected,
        "PITR rows must match the live oracle byte-exactly"
    );
}

// ---------------------------------------------------------------------------
// ATTACK1 (#384) reconstruction: delete+insert of equal numbers, a
// durable-but-unlanded older-shape Append at start_row=13, then
// COMPRESS + ADD COLUMN. The fault state itself (disk apply lost while
// later records applied) is not crash-reachable under round-4
// checkpoint-before-rewrite; retained as a guard test: boot must
// refuse loudly or boot with the exact oracle rows, never missing or
// duplicated rows.
// ---------------------------------------------------------------------------

fn attack1_case(shrink_sql: &str, node: &str) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    {
        let (leader, state) = repl_leader(&data);
        ok(&leader, CREATE6);
        ok(&leader, &insert_sql(1..=10, false));
        ok(
            &leader,
            "INSERT INTO t (ts,sym,px,qty,rid,tag) VALUES ('2026-03-08 10:00:00','S1',100.5,1000,100,'tag100')",
        );
        ok(&leader, "DELETE FROM t WHERE rid <= 3");
        ok(&leader, &insert_sql(20..=22, false));
        let seq = state.applied_seq() + 1;
        let rec = old_append_at(seq, TS0_NS, 13, &[11, 12]);
        inject_frame(&state, &rec);
        ok(&leader, shrink_sql);
        esuyo_tsdb::bg_seal::wait_all_settled(&data);
        esuyo_tsdb::bg_vacuum::wait_all_settled(&data);
        ok(&leader, "ALTER TABLE t ADD COLUMN auxcol LONG DEFAULT 7");
        esuyo_tsdb::bg_seal::wait_all_settled(&data);
        esuyo_tsdb::bg_vacuum::wait_all_settled(&data);
        state
            .force_set_applied_persisted(seq - 1)
            .expect("lag watermark before the unlanded append");
    }
    match open_replicated(&data, node) {
        Ok(engine) => {
            let rows = text_rows(&engine, "SELECT rid FROM t ORDER BY rid");
            let rids: Vec<&str> = rows.iter().filter_map(|r| r[0].as_deref()).collect();
            assert_eq!(
                rids,
                vec!["4", "5", "6", "7", "8", "9", "10", "11", "12", "20", "21", "22", "100"],
                "booted rows must equal the oracle exactly: {rows:?}"
            );
        }
        Err(e) => {
            let msg = e.to_string();
            assert!(
                msg.contains("refusing to drop rows silently")
                    || msg.contains("ahead of current")
                    || msg.contains("replication log gap")
                    || msg.contains("closed"),
                "unexpected error: {msg}"
            );
        }
    }
}

#[test]
fn attack1_compress_unlanded_append_never_silently_lost() {
    attack1_case("COMPRESS TABLE t FOR DATE '2026-03-07'", "attack1-compress");
}

#[test]
fn v1_shape_mismatch_still_refused() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE6);
    ok(&leader, &insert_sql(1..=10, false));
    let mut bad = old_append(state.applied_seq() + 1, 10, &[11]);
    if let RecordKind::Append { columns, .. } = &mut bad.kind {
        columns.pop();
    }
    let err = leader
        .apply_log_record(&bad)
        .expect_err("v1 shape mismatch must refuse");
    assert!(
        err.to_string().contains("column"),
        "unexpected error: {err}"
    );
    let gap = old_append(state.applied_seq() + 1, 99, &[11]);
    assert!(
        leader.apply_log_record(&gap).is_err(),
        "append ahead of the physical tail must refuse"
    );
}
