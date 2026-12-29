//! #537 (from #394 round 5): a point-in-time restore whose replay
//! schedules a background seal that FAILS must refuse the restore
//! instead of certifying the tree at `until_seq`.
//!
//! `restore_backup_until_allow_corrupt` (src/ops/backup.rs) settles
//! every replay-scheduled bg job (`wait_all_settled`) and then
//! refuses on `settled_error`. The wait half is guarded by
//! `pitr_restore_waits_for_replay_seal_publish_before_reporting`
//! (text_var_360.rs, parked publish), but the refusal half had no
//! test: deleting the settle block left every targeted restore
//! test green (regress-guard item 9, issue #537). This test makes
//! the replay-scheduled seal fail permanently (the #404/#490
//! `fail_next_builds` fault, armed indefinitely so the record job
//! passes its 5 s ceiling and settles FAILED) and asserts the
//! restore refuses with the settle error and leaves no tree.
//!
//! Control (same test, run first, unfaulted): the identical
//! PITR range restores successfully and serves the exact rows, so
//! the refusal below is caused by the failed settle, not by a
//! broken fixture. N=2 PITR restores examined (1 control +
//! 1 faulted), in one test so the process-global fail hook is
//! never armed while a sibling test in this binary could run.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;

use esuyo_tsdb::ops::{archive_wal_segments, backup_online, restore_backup_until};
use esuyo_tsdb::{
    Engine, EngineOptions, QueryResult, RecordKind, ReplConfig, ReplMode, ReplState, Role,
};

fn repl_leader(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        mode: ReplMode::Manual,
        node_id: "leader-restore-settle-537".to_string(),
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

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

// Serialize the two tests in this binary: both arm a process-global
// bg fail hook (seal resp. vacuum), so they must never overlap.
static HOOK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
fn hook_lock() -> std::sync::MutexGuard<'static, ()> {
    HOOK_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("select") {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

const CREATE_T: &str =
    "CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)";

#[test]
fn pitr_refuses_when_replay_scheduled_seal_fails_537() {
    // Hold the bg-seal hook serialization lock for the whole test:
    // the fail hook is process-global (#453 discipline).
    let _serial = esuyo_tsdb::bg_seal::serial366_lock();
    let _hook = hook_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let backup = tmp.path().join("backup");
    let archive = tmp.path().join("wal-archive");
    let after_seq;
    let expected;
    {
        let (leader, state) = repl_leader(&data);
        ok(&leader, CREATE_T);
        ok(
            &leader,
            "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00', 'A', 1.0, 1), \
             ('2026-12-11 11:00:00', 'B', 2.0, 2)",
        );
        let report = backup_online(&leader, &backup, &Default::default()).expect("base backup");
        let base_seq = report.wal_seq.expect("base wal_seq");
        // Post-backup writes + an explicit SEAL: its SealPartition
        // record is in the PITR replay range (base_seq, after_seq],
        // and replaying it schedules the bg seal this test faults.
        ok(
            &leader,
            "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-12 10:00:00', 'C', 3.0, 3), \
             ('2026-12-12 11:00:00', 'D', 4.0, 4)",
        );
        ok(&leader, "SEAL TABLE t FOR DATE '2026-12-12'");
        esuyo_tsdb::bg_seal::wait_all_settled(&data);
        esuyo_tsdb::bg_vacuum::wait_all_settled(&data);
        assert!(
            esuyo_tsdb::bg_seal::settled_error(&data).is_none(),
            "leader seal must settle clean before the fixture is archived"
        );
        after_seq = state.applied_seq();
        assert!(
            after_seq > base_seq,
            "post-backup writes must advance the WAL"
        );
        // The replay range must really carry a SealPartition for
        // the faulted restore to schedule (N=1 seal record or the
        // test proves nothing).
        let wal = state.wal().expect("leader wal");
        let mut seal_records = 0u64;
        for seq in (base_seq + 1)..=after_seq {
            if let Some(rec) = wal.read_at(seq).expect("read wal") {
                if matches!(rec.kind, RecordKind::SealPartition { .. }) {
                    seal_records += 1;
                }
            }
        }
        assert!(
            seal_records >= 1,
            "PITR replay range must carry at least one SealPartition record, counted {seal_records} (N>=1)"
        );
        expected = text_rows(&leader, "SELECT id, ts, sym, px, qty FROM t ORDER BY id");
        let r = archive_wal_segments(&data.join("wal"), &archive).expect("archive wal");
        assert!(r.copied > 0, "archive copied nothing");
    }

    // Control: the same PITR range with the seal fault NOT armed
    // restores successfully and serves the exact leader rows.
    let dest_ok = tmp.path().join("pitr-ok");
    restore_backup_until(&backup, &dest_ok, &archive, after_seq)
        .expect("control PITR restore (seal unfaulted) must succeed");
    {
        let engine = Engine::open(&dest_ok).expect("open control pitr");
        assert_eq!(
            text_rows(&engine, "SELECT id, ts, sym, px, qty FROM t ORDER BY id"),
            expected,
            "control PITR rows must equal the leader rows exactly"
        );
    }

    // Faulted: every bg-seal build fails for the whole restore, so
    // the replay-scheduled record job settles FAILED (past the
    // #490 ceiling). The restore must refuse on settled_error —
    // deleting the settle/refusal block in
    // `restore_backup_until_allow_corrupt` makes this restore
    // report success instead, which is the #537 hole.
    esuyo_tsdb::bg_seal::fail_next_builds(1_000_000);
    let dest_bad = tmp.path().join("pitr-seal-failed");
    let result = restore_backup_until(&backup, &dest_bad, &archive, after_seq);
    esuyo_tsdb::bg_seal::fail_next_builds(0);
    let err = result.expect_err(
        "PITR whose replay-scheduled seal failed must refuse, not certify the tree (#537)",
    );
    let msg = err.to_string();
    assert!(
        msg.contains("background seal failed during replay"),
        "refusal must name the failed bg seal settle, got: {msg}"
    );
    assert!(
        !dest_bad.exists(),
        "refused PITR must leave no restored tree behind"
    );
    eprintln!(
        "537 restore-settle cases examined: N=2 PITR restores \
         (1 unfaulted control ok, 1 seal-faulted refused: {msg})"
    );
}

/// Vacuum arm of the same #394 settle block (`bg_vacuum` was added
/// by the original #394 commit alongside seal): a PITR whose replay
/// schedules a bg vacuum that fails permanently must refuse with
/// the vacuum settle error. Deleting only the vacuum `if let` in
/// `restore_backup_until_allow_corrupt` makes the faulted restore
/// report success, failing this test. Control-first, like the
/// seal case: N=2 PITR restores examined.
#[test]
fn pitr_refuses_when_replay_scheduled_vacuum_fails_537() {
    let _hook = hook_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let backup = tmp.path().join("backup");
    let archive = tmp.path().join("wal-archive");
    let after_seq;
    let expected;
    {
        let (leader, state) = repl_leader(&data);
        ok(&leader, CREATE_T);
        ok(
            &leader,
            "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00', 'A', 1.0, 1)",
        );
        let report = backup_online(&leader, &backup, &Default::default()).expect("base backup");
        let base_seq = report.wal_seq.expect("base wal_seq");
        // Post-backup: 4000 rows on 2026-12-12, delete half, then an
        // explicit VACUUM logging a VacuumPartition record into the
        // PITR replay range; replaying it schedules the bg vacuum.
        for chunk_start in (0..4000).step_by(1000) {
            let mut bulk = String::from("INSERT INTO t (ts, sym, px, qty) VALUES ");
            for i in chunk_start..(chunk_start + 1000) {
                if i > chunk_start {
                    bulk.push_str(", ");
                }
                bulk.push_str(&format!(
                    "('2026-12-12 10:{:02}:{:02}', 'S{}', {}, {})",
                    (i % 60),
                    (i / 60) % 60,
                    i % 37,
                    1.0 + (i % 100) as f64,
                    i
                ));
            }
            ok(&leader, &bulk);
        }
        ok(&leader, "DELETE FROM t WHERE (qty % 2) = 0");
        ok(&leader, "VACUUM TABLE t FOR DATE '2026-12-12'");
        esuyo_tsdb::bg_vacuum::wait_all_settled(&data);
        esuyo_tsdb::bg_seal::wait_all_settled(&data);
        assert!(
            esuyo_tsdb::bg_vacuum::settled_error(&data).is_none(),
            "leader vacuum must settle clean before the fixture is archived"
        );
        after_seq = state.applied_seq();
        assert!(
            after_seq > base_seq,
            "post-backup writes must advance the WAL"
        );
        let wal = state.wal().expect("leader wal");
        let mut vacuum_records = 0u64;
        for seq in (base_seq + 1)..=after_seq {
            if let Some(rec) = wal.read_at(seq).expect("read wal") {
                if matches!(rec.kind, RecordKind::VacuumPartition { .. }) {
                    vacuum_records += 1;
                }
            }
        }
        assert!(
            vacuum_records >= 1,
            "PITR replay range must carry at least one VacuumPartition record, counted {vacuum_records} (N>=1)"
        );
        expected = text_rows(&leader, "SELECT COUNT(*) FROM t");
        let r = archive_wal_segments(&data.join("wal"), &archive).expect("archive wal");
        assert!(r.copied > 0, "archive copied nothing");
    }

    // Control: unfaulted, the same PITR range restores and the row
    // count matches the leader exactly.
    let dest_ok = tmp.path().join("pitr-vac-ok");
    restore_backup_until(&backup, &dest_ok, &archive, after_seq)
        .expect("control PITR restore (vacuum unfaulted) must succeed");
    {
        let engine = Engine::open(&dest_ok).expect("open control pitr");
        assert_eq!(
            text_rows(&engine, "SELECT COUNT(*) FROM t"),
            expected,
            "control PITR row count must equal the leader's"
        );
    }

    // Faulted: the replay-scheduled vacuum settles FAILED; the
    // restore must refuse on the vacuum settled_error arm.
    esuyo_tsdb::bg_vacuum::fail_next_builds(1_000_000);
    let dest_bad = tmp.path().join("pitr-vacuum-failed");
    let result = restore_backup_until(&backup, &dest_bad, &archive, after_seq);
    esuyo_tsdb::bg_vacuum::fail_next_builds(0);
    let err = result.expect_err(
        "PITR whose replay-scheduled vacuum failed must refuse, not certify the tree (#537)",
    );
    let msg = err.to_string();
    assert!(
        msg.contains("background vacuum failed during replay"),
        "refusal must name the failed bg vacuum settle, got: {msg}"
    );
    assert!(
        !dest_bad.exists(),
        "refused PITR must leave no restored tree behind"
    );
    eprintln!(
        "537 restore-vacuum cases examined: N=2 PITR restores \
         (1 unfaulted control ok, 1 vacuum-faulted refused: {msg})"
    );
}
