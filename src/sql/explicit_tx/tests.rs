use super::*;
use crate::types::ColumnType;

fn test_engine() -> Arc<crate::Engine> {
    let engine = crate::Engine::in_memory();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create t");
    engine
        .execute("CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create u");
    Arc::new(engine)
}

fn two_rows(date_a: &str) -> Vec<(Date, Vec<ColumnData>)> {
    vec![(
        Date::parse(date_a).expect("date"),
        vec![
            ColumnData::Timestamp(vec![1, 2]),
            ColumnData::SymbolStr(vec![Some("AAPL".into()), Some("MSFT".into())]),
            ColumnData::Float(vec![10.0, 20.0]),
            ColumnData::Long(vec![100, 200]),
        ],
    )]
}

fn count(engine: &crate::Engine, table: &str) -> i64 {
    match engine
        .execute(&format!("SELECT count(*) FROM {table}"))
        .expect("count")
    {
        crate::QueryResult::Rows(rs) => match &rs.rows()[0][0] {
            crate::Value::Long(n) => *n,
            other => panic!("count has unexpected value {other:?}"),
        },
        other => panic!("count returned {other:?}"),
    }
}

#[test]
fn staged_rows_invisible_until_commit_then_atomic() {
    let engine = test_engine();
    let sid = 77;
    engine.explicit_tx_begin(sid);
    let staged = engine
        .explicit_tx_stage(sid, "t", two_rows("2026.12.11"))
        .expect("stage");
    assert_eq!(staged, 2);
    // Other sessions (session 0 here) see nothing yet.
    assert_eq!(count(&engine, "t"), 0);
    let committed = engine.explicit_tx_commit(sid, None).expect("commit");
    assert_eq!(committed, 2);
    assert_eq!(count(&engine, "t"), 2);
}

#[test]
fn rollback_and_savepoints_discard_exactly() {
    let engine = test_engine();
    let sid = 78;
    engine.explicit_tx_begin(sid);
    engine
        .explicit_tx_stage(sid, "t", two_rows("2026.12.11"))
        .expect("stage 1");
    engine.explicit_tx_savepoint(sid, "s1").expect("savepoint");
    // Stage a second partition after the savepoint.
    engine
        .explicit_tx_stage(sid, "t", two_rows("2026.12.12"))
        .expect("stage 2");
    engine
        .explicit_tx_rollback_to_savepoint(sid, "S1")
        .expect("rollback to s1 (case-folded)");
    // Only the first partition's rows remain staged.
    assert_eq!(engine.explicit_tx_commit(sid, None).expect("commit"), 2);
    assert_eq!(count(&engine, "t"), 2);

    // Full rollback discards everything.
    engine.explicit_tx_begin(sid);
    engine
        .explicit_tx_stage(sid, "t", two_rows("2026.12.11"))
        .expect("stage again");
    engine.explicit_tx_rollback(sid);
    assert_eq!(count(&engine, "t"), 2, "rollback must not add rows");
}

#[test]
fn release_unknown_savepoint_and_second_table_stages_atomically() {
    let engine = test_engine();
    let sid = 79;
    engine.explicit_tx_begin(sid);
    assert!(matches!(
        engine.explicit_tx_release_savepoint(sid, "nope"),
        Err(Error::InvalidSavepoint(_))
    ));
    engine
        .explicit_tx_stage(sid, "t", two_rows("2026.12.11"))
        .expect("stage t");
    // A second table stages into the same block and commits
    // together with the first.
    engine
        .explicit_tx_stage(sid, "u", two_rows("2026.12.11"))
        .expect("stage u");
    assert_eq!(engine.explicit_tx_commit(sid, None).expect("commit"), 4);
    assert_eq!(count(&engine, "t"), 2);
    assert_eq!(count(&engine, "u"), 2);

    // Rollback returns the recorded non-transactional effects.
    engine.explicit_tx_begin(sid);
    let effects = engine.explicit_tx_rollback(sid);
    assert!(effects.is_empty(), "no effects expected: {effects:?}");
}

#[test]
fn non_tx_statement_records_effect_and_notice() {
    let engine = test_engine();
    let sid = 81;
    engine.explicit_tx_begin(sid);
    engine
        .explicit_tx_stage(sid, "t", two_rows("2026.12.11"))
        .expect("stage t");
    // The staged rows publish first (order preserved), the
    // effect is recorded and a WARNING queued for the wire.
    engine
        .explicit_tx_non_tx_statement(sid, "DELETE", None)
        .expect("non-tx statement prep");
    assert_eq!(count(&engine, "t"), 2, "staged rows publish first");
    let notices = engine.explicit_tx_drain_notices(sid);
    assert_eq!(notices.len(), 1, "one warning queued: {notices:?}");
    assert!(notices[0].contains("DELETE"), "notice: {notices:?}");
    assert!(
        notices[0].contains("published first"),
        "notice: {notices:?}"
    );
    let effects = engine.explicit_tx_rollback(sid);
    assert_eq!(
        effects.len(),
        1,
        "effect recorded for rollback: {effects:?}"
    );
    assert!(effects[0].contains("DELETE"), "effect: {effects:?}");
}

#[test]
fn staged_bytes_bounded_by_query_memory_limit() {
    let engine = test_engine();
    let sid = 80;
    engine.explicit_tx_begin(sid);
    let _limit = mem_budget::LimitOverride::new(16);
    let err = engine
        .explicit_tx_stage(sid, "t", two_rows("2026.12.11"))
        .expect_err("two rows exceed a 16-byte staging bound");
    assert!(matches!(err, Error::ResultTooLarge(_)), "got {err:?}");
    // Nothing was staged by the refused statement.
    assert!(!engine.explicit_tx_buffer_nonempty(sid));
    engine.explicit_tx_rollback(sid);
    let _ = ColumnType::Long;
}

#[test]
fn mark_aborted_releases_only_post_savepoint_locks() {
    // Review N1/N3 (engine level): a statement error inside a
    // savepoint immediately releases locks taken after it and
    // restores pre-savepoint strengths; without a savepoint
    // everything goes at once. ROLLBACK TO then clears the
    // aborted flag and keeps the pre-savepoint lock.
    use crate::sql::locks::{LockMode, LockWait};
    let engine = test_engine();
    let sid = 91;
    engine.explicit_tx_begin(sid);
    engine
        .row_locks
        .acquire(sid, 91, "t", LockMode::Share, LockWait::Wait, None)
        .expect("pre-savepoint share");
    engine.explicit_tx_savepoint(sid, "s1").expect("savepoint");
    engine
        .row_locks
        .acquire(sid, 91, "t", LockMode::Update, LockWait::Wait, None)
        .expect("post-savepoint upgrade");
    engine
        .row_locks
        .acquire(sid, 91, "u", LockMode::Update, LockWait::Wait, None)
        .expect("post-savepoint u");
    engine.explicit_tx_mark_aborted(sid);
    assert!(engine.explicit_tx_is_aborted(sid));
    assert_eq!(
        engine.row_locks.locks_snapshot(sid),
        vec![("t".to_string(), LockMode::Share)],
        "only the pre-savepoint lock at its original strength survives"
    );
    engine
        .explicit_tx_rollback_to_savepoint(sid, "s1")
        .expect("rollback to");
    assert!(!engine.explicit_tx_is_aborted(sid), "aborted clears");
    assert_eq!(engine.row_locks.locks_snapshot(sid).len(), 1);
    engine.explicit_tx_rollback(sid);

    // No savepoint: everything released at the error.
    engine.explicit_tx_begin(sid);
    engine
        .row_locks
        .acquire(sid, 91, "t", LockMode::Update, LockWait::Wait, None)
        .expect("lock");
    engine.explicit_tx_mark_aborted(sid);
    assert!(
        engine.row_locks.locks_snapshot(sid).is_empty(),
        "no-savepoint abort releases all locks immediately"
    );
    engine.explicit_tx_rollback(sid);
}

#[test]
fn savepoint_name_normalisation() {
    assert_eq!(normalize_savepoint_name("S1"), "s1");
    assert_eq!(normalize_savepoint_name("\"MySp\""), "MySp");
    assert_eq!(normalize_savepoint_name("sp2;"), "sp2");
}

/// Wait until no holder keeps `root`'s writer lock (#355; the
/// #346/#340 remedy from tests/tiering.rs): dropping an Engine
/// does not synchronously release the lock — background holders
/// (auto-seal/vacuum keeping `Arc<Database>` alive) can keep it
/// past the drop, and an immediate reopen then comes up
/// READ-ONLY, in which mode both `Database::open_with_tiers`
/// recovery and `recover_txdml_journals` are skipped
/// (src/database.rs, `recover_txdml_journals`). Condition wait
/// on the lock itself with a generous bound, not a sleep-based
/// timing assumption.
fn wait_root_unlocked(root: &std::path::Path) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        match crate::Database::lock_data_dir(root) {
            Ok(guard) => {
                drop(guard);
                return;
            }
            Err(_) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "data dir stayed locked: {}",
                    root.display()
                );
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
    }
}

fn txdml_rows(engine: &crate::Engine) -> Vec<Vec<Option<String>>> {
    match engine
        .execute("SELECT id, v FROM t ORDER BY id")
        .expect("select rows")
    {
        crate::QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn standalone_txdml_journal_recovers_torn_and_replays_idempotently() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let sid = 91;
    let engine = crate::Engine::open(&root).expect("open disk engine");
    engine
        .execute("CREATE TABLE t (id LONG PRIMARY KEY, v LONG)")
        .expect("create t");
    engine
        .execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
        .expect("seed");
    engine.explicit_tx_begin(sid);
    engine
        .execute_in_session("UPDATE t SET v = 99 WHERE id = 1", sid)
        .expect("stage update");
    engine
        .execute_in_session("DELETE FROM t WHERE id = 2", sid)
        .expect("stage delete");
    engine
        .execute_in_session("INSERT INTO t VALUES (4, 40)", sid)
        .expect("stage insert");
    // Force write_txdml_journal's directory sync to fail after the
    // framed journal is fsynced but before apply: the journal is
    // durable on disk, the transaction is not yet visible.
    // Pre-create `.tx` (issue #418): journal creation now syncs
    // the data root when `.tx` is first created, and that sync
    // must not be the one the fault trips — the premise here is
    // a failure at the journal's own directory sync.
    std::fs::create_dir_all(root.join(".tx")).expect("pre-create .tx");
    crate::set_sync_dir_fault(true);
    let res = engine.explicit_tx_commit(sid, None);
    crate::set_sync_dir_fault(false);
    assert!(
        res.is_err(),
        "commit must fail at the injected journal dir-sync: {res:?}"
    );
    assert_eq!(
        txdml_rows(&engine),
        vec![
            vec![Some("1".into()), Some("10".into())],
            vec![Some("2".into()), Some("20".into())],
            vec![Some("3".into()), Some("30".into())],
        ],
        "journal write failure must not apply anything"
    );
    let tx_dir = root.join(".tx");
    let mut journals: Vec<std::path::PathBuf> = std::fs::read_dir(&tx_dir)
        .expect("read .tx")
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("txdml-"))
        })
        .collect();
    assert_eq!(journals.len(), 1, "journal files: {journals:?}");
    let journal = journals.remove(0);
    let journal_bytes = std::fs::read(&journal).expect("journal bytes");
    drop(engine);
    wait_root_unlocked(&root);

    // Reopen: recovery replays the journal, applies delete +
    // update + insert together, rebuilds the PK index, removes it.
    let engine = crate::Engine::open(&root).expect("reopen recovers txdml");
    assert!(!engine.is_read_only(), "reopen must be the writer");
    let expected = vec![
        vec![Some("1".into()), Some("99".into())],
        vec![Some("3".into()), Some("30".into())],
        vec![Some("4".into()), Some("40".into())],
    ];
    assert_eq!(txdml_rows(&engine), expected, "recovered rows");
    assert!(!journal.exists(), "recovered journal must be removed");
    drop(engine);

    // Re-write the exact same journal and reopen again: apply is
    // idempotent (duplicate pointer txid skips; overlapping insert
    // verifies and skips), leaving rows unchanged.
    wait_root_unlocked(&root);
    std::fs::write(&journal, &journal_bytes).expect("rewrite journal");
    let engine = crate::Engine::open(&root).expect("reopen replay");
    assert!(!engine.is_read_only(), "replay reopen must be the writer");
    assert_eq!(txdml_rows(&engine), expected, "replayed rows unchanged");
    assert!(!journal.exists(), "replayed journal must be removed");

    // A torn journal (no complete CRC-checked frame) is discarded
    // without applying or failing open.
    let torn = tx_dir.join("txdml-999999");
    std::fs::write(&torn, [0x10u8, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 1, 2])
        .expect("write torn journal");
    drop(engine);
    wait_root_unlocked(&root);
    let engine = crate::Engine::open(&root).expect("reopen with torn journal");
    assert!(
        !engine.is_read_only(),
        "torn-journal reopen must be the writer"
    );
    assert_eq!(txdml_rows(&engine), expected, "torn journal must not apply");
    assert!(!torn.exists(), "torn journal must be removed");
}

#[test]
fn standalone_journal_insert_into_closed_partition_refuses_open_named() {
    // Defence in depth (#358): a journal written by a pre-fix build
    // whose insert targets a closed partition must refuse the open
    // naming the txid (never a silent skip, never the bare io
    // error), and removing that one journal rolls it back whole.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = crate::Engine::open(&root).expect("open disk engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, rid LONG)")
        .expect("create t");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-03-06 10:00:00','AAPL',1.0,1), \
                 ('2026-03-08 10:00:00','AAPL',2.0,2)",
        )
        .expect("seed");
    let closed = Date::new(2026, 3, 6).expect("date");
    engine.close_partition("t", closed).expect("close old day");
    let version = engine.lookup_table("t").expect("handle").schema_version();
    let commit = crate::repl::record::TxDmlCommit {
        txid: 358_001,
        now_ns: 0,
        tables: vec![crate::repl::record::TxDmlTableCommit {
            table: "t".to_string(),
            schema_version: version,
            deletes: vec![],
            updates: vec![],
            inserts: vec![crate::repl::record::TxDmlInsertPartition {
                date: closed,
                start_row: 1,
                columns: vec![
                    ColumnData::Timestamp(vec![1_772_000_000_000_000]),
                    ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
                    ColumnData::Float(vec![9.0]),
                    ColumnData::Long(vec![50]),
                ],
            }],
        }],
    };
    let journal = write_txdml_journal(&root, &commit).expect("write journal");
    drop(engine);

    let err = match crate::Engine::open(&root) {
        Ok(_) => panic!("closed-partition journal must refuse the open"),
        Err(e) => e,
    };
    let msg = err.to_string();
    assert!(
        matches!(err, Error::CorruptLog(_)),
        "expected named CorruptLog refusal, got {err:?}"
    );
    assert!(msg.contains("358001"), "txid named: {msg}");
    assert!(msg.contains("2026.03.06"), "partition named: {msg}");
    assert!(journal.exists(), "journal retained for the operator");

    std::fs::remove_file(&journal).expect("remove journal");
    let engine = crate::Engine::open(&root).expect("reopen after rollback");
    match engine
        .execute("SELECT rid FROM t ORDER BY rid")
        .expect("rows")
    {
        crate::QueryResult::Rows(rs) => {
            let rows = rs.to_text_rows();
            assert_eq!(
                rows,
                vec![vec![Some("1".to_string())], vec![Some("2".to_string())]],
                "only the seed rows survive"
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn stage_into_closed_partition_refused_at_statement_time() {
    // #358 statement-time fence: staging a late row into a closed
    // partition fails the INSERT itself with PartitionClosed
    // (55000); nothing is staged, ROLLBACK stays usable, and a
    // retry into an open date commits.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let sid = 358;
    let engine = crate::Engine::open(&root).expect("open disk engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, rid LONG)")
        .expect("create t");
    engine
        .execute(
            "INSERT INTO t VALUES ('2026-03-06 10:00:00','AAPL',1.0,1), \
                 ('2026-03-08 10:00:00','AAPL',2.0,2)",
        )
        .expect("seed");
    engine
        .close_partition("t", Date::new(2026, 3, 6).expect("date"))
        .expect("close old day");

    engine.explicit_tx_begin(sid);
    let err = engine
        .execute_in_session(
            "INSERT INTO t VALUES ('2026-03-06 12:00:00','AAPL',9.0,50)",
            sid,
        )
        .expect_err("late staged INSERT must refuse on the statement");
    assert!(
        matches!(err, Error::PartitionClosed(_)),
        "expected PartitionClosed, got {err:?}"
    );
    assert!(
        !engine.explicit_tx_buffer_nonempty(sid),
        "refused statement must stage nothing"
    );
    let effects = engine.explicit_tx_rollback(sid);
    assert!(effects.is_empty(), "rollback effects: {effects:?}");

    engine.explicit_tx_begin(sid);
    engine
        .execute_in_session(
            "INSERT INTO t VALUES ('2026-03-08 12:00:00','AAPL',9.0,50)",
            sid,
        )
        .expect("open-date staged INSERT");
    assert_eq!(engine.explicit_tx_commit(sid, None).expect("commit"), 1);
    match engine
        .execute("SELECT rid FROM t ORDER BY rid")
        .expect("rows")
    {
        crate::QueryResult::Rows(rs) => {
            assert_eq!(
                rs.to_text_rows(),
                vec![
                    vec![Some("1".to_string())],
                    vec![Some("2".to_string())],
                    vec![Some("50".to_string())],
                ]
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

/// #249 regression: a resurrected standalone journal must never
/// clobber later acked commits. The fault injector defers the
/// journal unlink of commits A1..A4 (as a lost directory entry
/// would); commits B1..B5 then touch the same rows; a simulated
/// crash + reopen replays whatever journal files survived. With
/// the post-unlink dir sync restored, every deferred unlink is
/// finished durably at its commit, no journal survives, and the
/// reopened rows equal the acked model exactly. On the round-1
/// tree (sync removed) the A1..A4 files survive and their replay
/// overwrites B3's value and resurrects A4's deleted insert —
/// this test fails there. 50 seeded trials (seeds 230..280), the
/// review's A/B interleaving per trial.
#[cfg(any(test, feature = "fault-inject"))]
#[test]
fn standalone_journal_unlink_resurrection_never_clobbers_later_commits() {
    fn explicit_one(engine: &crate::Engine, sid: u64, sql: &str, defer_unlink: bool) {
        if defer_unlink {
            arm_txdml_unlink_deferral();
        }
        engine.explicit_tx_begin(sid);
        engine
            .execute_in_session(sql, sid)
            .unwrap_or_else(|e| panic!("stage {sql}: {e:?}"));
        engine
            .explicit_tx_commit(sid, None)
            .unwrap_or_else(|e| panic!("commit {sql}: {e:?}"));
    }

    for seed in 230..280u64 {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let sid = 249;
        let b = seed * 1000;
        let (x, y, z, w) = (b + 10, b + 2, b + 3, b + 20);
        let engine = crate::Engine::open(&root).expect("open disk engine");
        engine
            .execute("CREATE TABLE t (id LONG PRIMARY KEY, v LONG)")
            .expect("create t");
        // Y and Z pre-exist; two filler rows make duplicates visible.
        engine
            .execute(&format!(
                "INSERT INTO t VALUES ({y}, 20), ({z}, 0), ({}, 100), ({}, 101)",
                b + 100,
                b + 101
            ))
            .expect("seed");
        // A1..A4 keep their journals under the fault; B* touch the
        // same rows afterwards.
        explicit_one(
            &engine,
            sid,
            &format!("INSERT INTO t VALUES ({x}, 10)"),
            true,
        );
        explicit_one(
            &engine,
            sid,
            &format!("UPDATE t SET v = 11 WHERE id = {x}"),
            false,
        );
        explicit_one(&engine, sid, &format!("DELETE FROM t WHERE id = {y}"), true);
        explicit_one(
            &engine,
            sid,
            &format!("INSERT INTO t VALUES ({y}, 22)"),
            false,
        );
        explicit_one(
            &engine,
            sid,
            &format!("UPDATE t SET v = 30 WHERE id = {z}"),
            true,
        );
        explicit_one(
            &engine,
            sid,
            &format!("UPDATE t SET v = 31 WHERE id = {z}"),
            false,
        );
        explicit_one(
            &engine,
            sid,
            &format!("INSERT INTO t VALUES ({w}, 40)"),
            true,
        );
        explicit_one(
            &engine,
            sid,
            &format!("DELETE FROM t WHERE id = {w}"),
            false,
        );
        explicit_one(
            &engine,
            sid,
            &format!("INSERT INTO t VALUES ({w}, 42)"),
            false,
        );

        let expected = vec![
            vec![Some(y.to_string()), Some("22".into())],
            vec![Some(z.to_string()), Some("31".into())],
            vec![Some(x.to_string()), Some("11".into())],
            vec![Some(w.to_string()), Some("42".into())],
            vec![Some((b + 100).to_string()), Some("100".into())],
            vec![Some((b + 101).to_string()), Some("101".into())],
        ];
        assert_eq!(
            txdml_rows(&engine),
            expected,
            "seed {seed}: acked rows before crash"
        );

        // Crash: pending unlink markers are lost; deferred files
        // (if any survived their commit) stay on disk.
        clear_txdml_deferred_unlinks();
        drop(engine);

        // Reopen twice: recovery replays any surviving journal,
        // then a second open proves idempotence. Each reopen
        // first waits for the previous holder to release the
        // writer lock (#355): a read-only reopen would skip
        // journal recovery entirely and could observe the tree
        // while the dropped engine's background holders are
        // still settling it.
        for reopen in 1..=2 {
            wait_root_unlocked(&root);
            let engine = crate::Engine::open(&root).expect("reopen");
            assert!(
                !engine.is_read_only(),
                "seed {seed} reopen {reopen}: reopen must be the writer, \
                     not a read-only bystander that skips recovery"
            );
            assert_eq!(
                txdml_rows(&engine),
                expected,
                "seed {seed} reopen {reopen}: rows must equal the acked model \
                     (no stale replay overwriting newer commits, no duplicates)"
            );
            let tx_dir = root.join(".tx");
            let mut leftovers = 0usize;
            if let Ok(entries) = std::fs::read_dir(&tx_dir) {
                leftovers = entries
                    .flatten()
                    .filter(|e| {
                        e.file_name()
                            .to_str()
                            .is_some_and(|n| n.starts_with("txdml-"))
                    })
                    .count();
            }
            assert_eq!(
                leftovers, 0,
                "seed {seed} reopen {reopen}: no txdml journal may survive recovery"
            );
            drop(engine);
        }
    }
}

/// #249 follow-up: `live_row_count_fast` must stay exact across
/// ALTER handle swaps. Before the fix the replacement handle was
/// seeded with visible watermarks only, so a deleted row was
/// counted live (fast=3 vs exact=2). Fast is asserted FIRST,
/// before any exact-count snapshot can lazy-seed the new handle.
#[test]
fn fast_live_count_exact_after_alter_swap_and_rename() {
    let dir = tempfile::tempdir().expect("tx dir");
    let engine = crate::Engine::open(dir.path()).expect("open");
    engine
        .execute("CREATE TABLE tb (ts TIMESTAMP, n LONG)")
        .expect("create");
    engine
            .execute("INSERT INTO tb VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 11:00:00', 2), ('2026-12-11 12:00:00', 3)")
            .expect("insert");
    engine
        .execute("DELETE FROM tb WHERE n = 2")
        .expect("delete");
    let handle = engine.lookup_table("tb").expect("lookup");
    assert_eq!(handle.live_row_count_fast(), 2, "fast count after delete");

    engine
        .execute("ALTER TABLE tb ADD COLUMN c LONG")
        .expect("alter add column");
    let handle = engine.lookup_table("tb").expect("lookup after alter");
    assert_eq!(
        handle.live_row_count_fast(),
        2,
        "fast count must stay exact after ALTER swap (tombstones carried over)"
    );
    assert_eq!(handle.row_count_total(), 2, "exact count after alter");

    engine
        .execute("ALTER TABLE tb RENAME TO tb2")
        .expect("rename");
    let handle = engine.lookup_table("tb2").expect("lookup after rename");
    assert_eq!(
        handle.live_row_count_fast(),
        2,
        "fast count must stay exact after RENAME swap"
    );
    assert_eq!(handle.row_count_total(), 2, "exact count after rename");
}

/// COMPRESS layout-CRC fail-stop regression: a
/// replicated leader must never intern symbols into its live
/// dictionary at statement-execution time. Two execution-time
/// interning sites existed inside explicit transaction blocks:
/// `explicit_tx_preintern_staged` (staged INSERT symbols) and
/// the tx UPDATE staging path's successor interning. Either
/// makes the leader dictionary diverge from followers' (which
/// intern at apply in log order) when another session's
/// new-symbol INSERT logs in between; the next SEAL permutes
/// rows by different ids per node and the CompressPartition
/// fence fail-stops followers (observed live: leader dict
/// `[AAPL, COPYNEW, NVDA, MSFT, ...]` vs follower
/// `[COPYNEW, NVDA, MSFT, AAPL, ...]`).
///
/// Deterministic manual leader/replica pair, no sleeps: session
/// A stages brand-new symbols, session B's autocommit INSERTs
/// log before A commits, then SEAL+VACUUM+COMPRESS must apply
/// cleanly on the replica. Syncs are deadline-bounded (60s) so
/// the test can never hang the suite.
#[test]
fn compress_after_explicit_tx_new_symbols_applies_on_replica() {
    use crate::repl::state::Role;
    use std::sync::Arc as StdArc;

    fn repl_engine(
        root: &std::path::Path,
        role: Role,
        node: &str,
    ) -> (StdArc<crate::Engine>, StdArc<crate::repl::ReplState>) {
        let rcfg = crate::repl::ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            ..Default::default()
        };
        let state = crate::repl::ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        if role == Role::Leader {
            let _ = state.set_role(Role::Leader);
        }
        let opts = crate::EngineOptions {
            replication: Some(StdArc::clone(&state)),
            ..Default::default()
        };
        let engine = crate::Engine::open_with_options(root, opts).expect("open repl engine");
        (StdArc::new(engine), state)
    }

    fn sync(
        lstate: &crate::repl::ReplState,
        rstate: &crate::repl::ReplState,
        replica: &crate::Engine,
        cursor: &mut u64,
        ctx: &str,
    ) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            // The real condition is "the replica has applied
            // every record the leader has written". The leader's
            // write seq and the WAL tail can briefly disagree
            // (a write is numbered before its record lands in
            // the WAL), so take the max of both and retry empty
            // reads until the deadline instead of failing on a
            // transiently empty read under load.
            let wal_last = lstate.wal().map(|w| w.last_seq()).unwrap_or(0);
            let target = lstate.last_write_seq().max(wal_last);
            if *cursor >= target {
                assert!(
                    rstate.applied_seq() >= *cursor,
                    "replica applied_seq {} behind sync cursor {cursor} at {ctx} \
                         (target={target}, wal_last={wal_last})",
                    rstate.applied_seq()
                );
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "sync deadline exceeded at {ctx} (cursor={cursor}, target={target}, \
                     wal_last={wal_last}, replica_applied={})",
                rstate.applied_seq()
            );
            let wal = lstate.wal().expect("leader wal");
            let records = wal.read_from(*cursor, 10_000).expect("read leader wal");
            if records.is_empty() {
                // Record not yet visible in the WAL: bounded
                // retry on the same condition, never a bare sleep.
                std::thread::sleep(std::time::Duration::from_millis(10));
                continue;
            }
            for rec in &records {
                replica
                    .apply_log_record(rec)
                    .unwrap_or_else(|e| panic!("replica apply at {ctx} seq {}: {e}", rec.seq));
                *cursor = rec.seq;
            }
        }
    }

    fn sym_counts(engine: &crate::Engine, table: &str) -> Vec<(String, i64)> {
        let rs = match engine
            .execute(&format!(
                "SELECT sym, COUNT(*) FROM {table} GROUP BY sym ORDER BY sym"
            ))
            .expect("sym counts")
        {
            crate::QueryResult::Rows(rs) => rs,
            other => panic!("unexpected result {other:?}"),
        };
        rs.rows()
            .iter()
            .map(|r| match (&r[0], &r[1]) {
                (crate::Value::Text(s), crate::Value::Long(n)) => (s.clone(), *n),
                other => panic!("unexpected count row {other:?}"),
            })
            .collect()
    }

    const A: u64 = 9101;
    const B: u64 = 9102;
    // 30 rounds: doubles as the manual-leader proof run (30
    // SEAL+VACUUM+COMPRESS rounds under raced explicit-tx
    // writes, replica converges every round).
    let cases = 30usize;
    for case in 0..cases {
        let ldir = tempfile::tempdir().expect("leader dir");
        let rdir = tempfile::tempdir().expect("replica dir");
        let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader-txcompress");
        let (replica, rstate) = repl_engine(rdir.path(), Role::Replica, "replica-txcompress");
        let mut cursor: u64 = 0;
        let ctx = format!("case {case}");

        leader
            .execute("CREATE TABLE maint (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create maint");
        leader
            .execute("INSERT INTO maint VALUES ('2026-12-11 10:00:00', 'MSFT', 400.0)")
            .expect("seed MSFT");
        sync(&lstate, &rstate, &replica, &mut cursor, &ctx);

        // Phase 1: staged-INSERT preintern site.
        let staged_sym = format!("AAPL{case}");
        let raced_sym = format!("ZZRACE{case}");
        leader.explicit_tx_begin(A);
        leader
            .execute_in_session(
                &format!("INSERT INTO maint VALUES ('2026-12-11 10:01:00', '{staged_sym}', 191.0)"),
                A,
            )
            .expect("A staged insert");
        leader
            .execute_in_session("SELECT COUNT(*) FROM maint", A)
            .expect("A read-your-own-writes");
        leader
            .execute_in_session(
                &format!("INSERT INTO maint VALUES ('2026-12-11 10:02:00', '{raced_sym}', 55.0)"),
                B,
            )
            .expect("B racing insert");
        leader.explicit_tx_commit(A, None).expect("commit A");
        sync(&lstate, &rstate, &replica, &mut cursor, &ctx);

        // Phase 2: explicit-tx UPDATE staging site.
        let upd_sym = format!("TXUPD{case}");
        let raced2_sym = format!("ZZUPD{case}");
        leader.explicit_tx_begin(A);
        leader
            .execute_in_session(
                &format!("UPDATE maint SET sym = '{upd_sym}' WHERE px = 191.0"),
                A,
            )
            .expect("A tx update");
        leader
            .execute_in_session(
                &format!("INSERT INTO maint VALUES ('2026-12-11 10:03:00', '{raced2_sym}', 66.0)"),
                B,
            )
            .expect("B racing insert 2");
        leader.explicit_tx_commit(A, None).expect("commit A2");
        sync(&lstate, &rstate, &replica, &mut cursor, &ctx);

        // Phase 3: SEAL + VACUUM + COMPRESS over every raced
        // symbol; a diverged dictionary fences the replica here.
        leader
            .execute("INSERT INTO maint VALUES ('2026-12-11 10:04:00', 'MSFT', 401.0)")
            .expect("tail insert");
        // A newer-dated row makes 2026-12-11 an older partition
        // (COMPRESS never auto-closes the newest open one).
        leader
            .execute("INSERT INTO maint VALUES ('2026-12-12 10:04:00', 'MSFT', 402.0)")
            .expect("newer-date insert");
        leader
            .execute("SEAL TABLE maint FOR DATE '2026-12-11'")
            .expect("seal");
        leader
            .execute("VACUUM TABLE maint FOR DATE '2026-12-11'")
            .expect("vacuum");
        leader
            .execute("COMPRESS TABLE maint FOR DATE '2026-12-11'")
            .expect("compress");
        sync(&lstate, &rstate, &replica, &mut cursor, &ctx);

        // Bounded wait on the real condition (replica contents
        // equal leader contents): applied rows become visible
        // through the replica's publish path, which can lag the
        // apply under suite load. The final assert_eq below is
        // unchanged in strength — still exact equality — and its
        // message dumps both sides plus seq state so a genuine
        // divergence is diagnosable from the failure alone.
        let converge_deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            if sym_counts(&leader, "maint") == sym_counts(&replica, "maint") {
                break;
            }
            if std::time::Instant::now() >= converge_deadline {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(250));
        }
        assert_eq!(
            sym_counts(&leader, "maint"),
            sym_counts(&replica, "maint"),
            "leader/replica contents must converge in case {case} \
                 (cursor={cursor}, target={}, wal_last={}, replica_applied={})",
            lstate.last_write_seq(),
            lstate.wal().map(|w| w.last_seq()).unwrap_or(0),
            rstate.applied_seq()
        );
        assert_eq!(
            count(&leader, "maint"),
            count(&replica, "maint"),
            "row counts must converge in case {case}"
        );
    }
    eprintln!(
        "compress_after_explicit_tx_new_symbols: {cases} cases examined, all applied cleanly"
    );
}

/// Regression: a background-seal publish landing inside the
/// stable-count window of `reconcile_auto_sealed_visible` must
/// not reset the older partition's visible watermark. The
/// publish flips `CURRENT` and deletes the superseded
/// generation's files without holding the table lock; a count
/// that resolved the old generation and stats it after the
/// delete reads 0 for a healthy partition, and reconciling to
/// that 0 hides its rows permanently while `applied_seq`
/// matches the leader. The seal job parks before publish
/// (bg-seal pause 3, replica root) and the counting thread
/// parks inside the count window (catalog live-count pause),
/// so the interleaving is exact, not load-dependent.
#[test]
fn reconcile_visible_survives_seal_publish_inside_count_window() {
    use crate::repl::state::Role;
    use std::sync::Arc as StdArc;
    use std::time::{Duration, Instant};

    // #453: this test arms the process-global bg-seal pause hook,
    // which parks the single bg-seal worker for up to 30 s. It must
    // hold the same serial lock as every other pause/hold/gather
    // hook test — without it, this park starves unrelated tests
    // waiting on the worker (their shorter waits expire first).
    let _ser = crate::bg_seal::serial366_lock();

    struct PauseGuard;
    impl Drop for PauseGuard {
        fn drop(&mut self) {
            crate::bg_seal::release_pause();
            crate::sql::catalog::release_live_count_pause();
        }
    }

    fn repl_engine(
        root: &std::path::Path,
        role: Role,
        node: &str,
    ) -> (StdArc<crate::Engine>, StdArc<crate::repl::ReplState>) {
        let rcfg = crate::repl::ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            ..Default::default()
        };
        let state = crate::repl::ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        if role == Role::Leader {
            let _ = state.set_role(Role::Leader);
        }
        let opts = crate::EngineOptions {
            replication: Some(StdArc::clone(&state)),
            ..Default::default()
        };
        let engine = crate::Engine::open_with_options(root, opts).expect("open repl engine");
        (StdArc::new(engine), state)
    }

    fn sync_to(
        lstate: &crate::repl::ReplState,
        replica: &crate::Engine,
        cursor: &mut u64,
        target: u64,
    ) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while *cursor < target {
            assert!(
                Instant::now() < deadline,
                "sync deadline exceeded (cursor={cursor}, target={target})"
            );
            let wal = lstate.wal().expect("leader wal");
            let records = wal.read_from(*cursor, 10_000).expect("read leader wal");
            if records.is_empty() {
                std::thread::sleep(Duration::from_millis(2));
                continue;
            }
            for rec in &records {
                replica
                    .apply_log_record(rec)
                    .unwrap_or_else(|e| panic!("replica apply seq {}: {e}", rec.seq));
                *cursor = rec.seq;
            }
        }
    }

    fn sym_counts(engine: &crate::Engine, table: &str) -> Vec<(String, i64)> {
        let rs = match engine
            .execute(&format!(
                "SELECT sym, COUNT(*) FROM {table} GROUP BY sym ORDER BY sym"
            ))
            .expect("sym counts")
        {
            crate::QueryResult::Rows(rs) => rs,
            other => panic!("unexpected result {other:?}"),
        };
        rs.rows()
            .iter()
            .map(|r| match (&r[0], &r[1]) {
                (crate::Value::Text(s), crate::Value::Long(n)) => (s.clone(), *n),
                other => panic!("unexpected count row {other:?}"),
            })
            .collect()
    }

    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader-countwindow");
    let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica-countwindow");
    let mut cursor: u64 = 0;

    leader
        .execute("CREATE TABLE maint (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create maint");
    // Five rows on 2026-12-11; the visible watermark there is 5.
    for (minute, sym) in [
        ("10:00:00", "MSFT"),
        ("10:01:00", "MSFT"),
        ("10:02:00", "ZZNEW1"),
        ("10:03:00", "ZZNEW2"),
        ("10:04:00", "MSFT"),
    ] {
        leader
            .execute(&format!(
                "INSERT INTO maint VALUES ('2026-12-11 {minute}', '{sym}', 100.0)"
            ))
            .expect("seed row");
    }
    sync_to(&lstate, &replica, &mut cursor, lstate.last_write_seq());

    // The newer-dated insert logs an auto-seal of 2026-12-11
    // ahead of its own Append; applying that Seal schedules the
    // replica's background seal, and applying the Append runs
    // the reconcile sweep over 2026-12-11.
    leader
        .execute("INSERT INTO maint VALUES ('2026-12-12 10:00:00', 'MSFT', 101.0)")
        .expect("newer-date insert");
    let target = lstate.last_write_seq();

    let part_root = rdir.path().join("2026.12.11").join("maint");
    let _guard = PauseGuard;
    crate::bg_seal::set_pause_for_root(3, Some(&part_root));
    crate::sql::catalog::arm_live_count_pause(&part_root);

    let replica_applier = StdArc::clone(&replica);
    let lstate_applier = StdArc::clone(&lstate);
    let seed_cursor = cursor;
    let applier = std::thread::spawn(move || {
        let mut cur = seed_cursor;
        let deadline = Instant::now() + Duration::from_secs(60);
        while cur < target {
            assert!(
                Instant::now() < deadline,
                "applier deadline exceeded (cursor={cur}, target={target})"
            );
            let wal = lstate_applier.wal().expect("leader wal");
            let records = wal.read_from(cur, 10_000).expect("read leader wal");
            if records.is_empty() {
                std::thread::sleep(Duration::from_millis(2));
                continue;
            }
            for rec in &records {
                if rec.seq > target {
                    break;
                }
                replica_applier
                    .apply_log_record(rec)
                    .unwrap_or_else(|e| panic!("replica apply seq {}: {e}", rec.seq));
                cur = rec.seq;
            }
        }
        cur
    });

    assert!(
        crate::sql::catalog::wait_live_count_pause(Duration::from_secs(20)),
        "reconcile never parked inside the stable-count window"
    );
    assert!(
        crate::bg_seal::wait_pause(3, Duration::from_secs(20)),
        "replica seal job never parked before publish"
    );

    // Publish while the counter holds its pre-flip resolution:
    // CURRENT flips and the old generation's files are deleted.
    crate::bg_seal::release_pause();
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut flipped = false;
    while Instant::now() < deadline {
        let resolved = crate::partition::resolve_storage_dir(&part_root);
        let old_gone = !part_root.join("sym").exists();
        if resolved != part_root && old_gone {
            flipped = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(
        flipped,
        "seal publish never flipped the generation and removed the old files"
    );

    crate::sql::catalog::release_live_count_pause();
    let applied = applier.join().expect("applier thread panicked");
    assert_eq!(applied, target, "applier must land every record");
    cursor = applied;

    // The watermark the publish raced must not reset to 0.
    let handle = replica.lookup_table("maint").expect("replica maint");
    let vis = handle.visible_map_snapshot();
    let d11 = crate::types::Date::parse("2026.12.11").expect("date");
    assert_eq!(
        vis.get(&d11),
        Some(&5),
        "visible watermark for 2026-12-11 must survive a seal publish inside the count window"
    );

    // Convergence under the follow-on maintenance records.
    leader
        .execute("SEAL TABLE maint FOR DATE '2026-12-11'")
        .expect("seal");
    leader
        .execute("VACUUM TABLE maint FOR DATE '2026-12-11'")
        .expect("vacuum");
    leader
        .execute("COMPRESS TABLE maint FOR DATE '2026-12-11'")
        .expect("compress");
    sync_to(&lstate, &replica, &mut cursor, lstate.last_write_seq());
    assert_eq!(
        sym_counts(&leader, "maint"),
        sym_counts(&replica, "maint"),
        "leader/replica contents must converge"
    );
    assert_eq!(
        count(&leader, "maint"),
        count(&replica, "maint"),
        "row counts must converge"
    );
}

/// Regression: UPDATE of a row inserted
/// earlier in the same explicit block must be visible to
/// in-block reads on a replicated (disk/WAL) engine. The
/// replacement strings produced by the staged-row rewrite were
/// never interned into the block's detached arena, so in-block
/// SELECTs resolved them through a snapshot that did not carry
/// them and showed the pre-update symbol (standalone-disk,
/// manual and Raft all returned the old value in-block while
/// the post-commit value was correct). Deadline-bounded syncs only —
/// this test can never hang the suite.
#[test]
fn update_of_staged_row_visible_in_block_on_replicated_engine() {
    use crate::repl::state::Role;
    use std::sync::Arc as StdArc;

    fn repl_engine(
        root: &std::path::Path,
        role: Role,
        node: &str,
    ) -> (StdArc<crate::Engine>, StdArc<crate::repl::ReplState>) {
        let rcfg = crate::repl::ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            ..Default::default()
        };
        let state = crate::repl::ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        if role == Role::Leader {
            let _ = state.set_role(Role::Leader);
        }
        let opts = crate::EngineOptions {
            replication: Some(StdArc::clone(&state)),
            ..Default::default()
        };
        let engine = crate::Engine::open_with_options(root, opts).expect("open repl engine");
        (StdArc::new(engine), state)
    }

    fn sync(lstate: &crate::repl::ReplState, replica: &crate::Engine, cursor: &mut u64) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let target = lstate.last_write_seq();
            if *cursor >= target {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "sync deadline exceeded (cursor={cursor}, target={target})"
            );
            let wal = lstate.wal().expect("leader wal");
            let records = wal.read_from(*cursor, 10_000).expect("read leader wal");
            assert!(
                !records.is_empty() || *cursor >= target,
                "no records at cursor {cursor} but target {target}"
            );
            for rec in &records {
                replica
                    .apply_log_record(rec)
                    .expect("replica apply must succeed");
                *cursor = rec.seq;
            }
        }
    }

    fn sym_where_qty(engine: &crate::Engine, sid: u64, qty: i64) -> Option<String> {
        match engine
            .execute_in_session(&format!("SELECT sym FROM t WHERE qty = {qty}"), sid)
            .expect("select by qty")
        {
            crate::QueryResult::Rows(rs) => match rs.rows().first() {
                Some(r) => match &r[0] {
                    crate::Value::Text(s) => Some(s.clone()),
                    other => panic!("unexpected sym value {other:?}"),
                },
                None => None,
            },
            other => panic!("unexpected result {other:?}"),
        }
    }

    fn count_where_sym(engine: &crate::Engine, sid: u64, sym: &str) -> i64 {
        match engine
            .execute_in_session(&format!("SELECT count(*) FROM t WHERE sym = '{sym}'"), sid)
            .expect("count by sym")
        {
            crate::QueryResult::Rows(rs) => match &rs.rows()[0][0] {
                crate::Value::Long(n) => *n,
                other => panic!("unexpected count value {other:?}"),
            },
            other => panic!("unexpected result {other:?}"),
        }
    }

    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader-txupd");
    let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica-txupd");
    let mut cursor: u64 = 0;
    leader
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
        .expect("create t");
    sync(&lstate, &replica, &mut cursor);

    const A: u64 = 9201;
    const B: u64 = 9202;
    // Happy path: insert + update in one block, read-your-writes.
    leader.explicit_tx_begin(A);
    leader
        .execute_in_session(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'UPD0', 1.0, 3)",
            A,
        )
        .expect("staged insert");
    assert_eq!(sym_where_qty(&leader, A, 3).as_deref(), Some("UPD0"));
    leader
        .execute_in_session("UPDATE t SET sym = 'UPDNEW' WHERE qty = 3", A)
        .expect("update of staged row");
    assert_eq!(
        sym_where_qty(&leader, A, 3).as_deref(),
        Some("UPDNEW"),
        "in-block read must see the UPDATE of the staged row"
    );
    assert_eq!(count_where_sym(&leader, A, "UPDNEW"), 1);
    assert_eq!(count_where_sym(&leader, A, "UPD0"), 0);
    // Neither staged string may enter the live dictionary
    // before COMMIT applies (execution-time interning diverges
    // node dictionaries on replicated engines).
    let live_before_commit = leader.symbol_snapshot().list();
    assert!(
        !live_before_commit
            .iter()
            .any(|s| s == "UPDNEW" || s == "UPD0"),
        "staged symbols leaked into live dict before commit: {live_before_commit:?}"
    );
    // Savepoint: a second update, rolled back to the savepoint,
    // restores the first update's value for in-block reads.
    leader.explicit_tx_savepoint(A, "sp1").expect("savepoint");
    leader
        .execute_in_session("UPDATE t SET sym = 'UPDSP' WHERE qty = 3", A)
        .expect("second update of staged row");
    assert_eq!(sym_where_qty(&leader, A, 3).as_deref(), Some("UPDSP"));
    leader
        .explicit_tx_rollback_to_savepoint(A, "sp1")
        .expect("rollback to savepoint");
    assert_eq!(
        sym_where_qty(&leader, A, 3).as_deref(),
        Some("UPDNEW"),
        "ROLLBACK TO SAVEPOINT must restore the pre-savepoint staged value"
    );
    leader.explicit_tx_commit(A, None).expect("commit A");
    sync(&lstate, &replica, &mut cursor);
    assert_eq!(sym_where_qty(&replica, 0, 3).as_deref(), Some("UPDNEW"));
    assert_eq!(count(&replica, "t"), 1);

    // Failure/rollback path: update of a staged row inside a
    // block that rolls back leaves no row and no live-dict
    // entries (the detached arena dies with the block state).
    leader.explicit_tx_begin(B);
    leader
        .execute_in_session(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'ROL0', 1.0, 4)",
            B,
        )
        .expect("staged insert B");
    leader
        .execute_in_session("UPDATE t SET sym = 'ROLNEW' WHERE qty = 4", B)
        .expect("update of staged row B");
    assert_eq!(sym_where_qty(&leader, B, 4).as_deref(), Some("ROLNEW"));
    leader.explicit_tx_rollback(B);
    assert_eq!(sym_where_qty(&leader, 0, 4), None);
    let live_after_rollback = leader.symbol_snapshot().list();
    assert!(
        !live_after_rollback
            .iter()
            .any(|s| s == "ROLNEW" || s == "ROL0"),
        "rolled-back staged symbols leaked into live dict: {live_after_rollback:?}"
    );
    assert_eq!(count(&leader, "t"), 1, "only the committed row remains");
}

// --- Statement-time UNIQUE/PK vs detached arena ids ---
//
// On replicated engines a block's staged UPDATE patch cells carry
// DETACHED arena ids (`ARENA_TAG | arena_index`) while concurrently
// committed rows carry LIVE ids continuing from the frozen
// `base_len`. The tagged ids live in a separate numeric space, so
// they cannot alias live ids. Resolving both spaces through ONE
// snapshot still goes wrong: through the live snapshot a tagged
// arena id either misses (a real duplicate is only caught at
// COMMIT) or, decoded untagged, aliases a different live symbol
// (a false 23505); through the merged snapshot a post-BEGIN
// committed live id can alias an arena string (a real duplicate
// vs that committed row is missed). The validator must resolve
// patched cells through the block snapshot and committed cells
// through the live dictionary (compare by string).

fn tx_repl_leader(root: &std::path::Path, node: &str) -> Arc<crate::Engine> {
    use crate::repl::state::Role;
    let rcfg = crate::repl::ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = crate::repl::ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let opts = crate::EngineOptions {
        replication: Some(state),
        ..Default::default()
    };
    Arc::new(crate::Engine::open_with_options(root, opts).expect("open repl leader"))
}

fn select_text(engine: &crate::Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("select") {
        crate::QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("unexpected result {other:?}"),
    }
}

fn wd_engine() -> (tempfile::TempDir, Arc<crate::Engine>) {
    let dir = tempfile::tempdir().expect("leader dir");
    let engine = tx_repl_leader(dir.path(), "leader-a");
    engine
        .execute(
            "CREATE TABLE wd (id LONG PRIMARY KEY, sym SYMBOL, \
                 ts TIMESTAMP)",
        )
        .expect("create wd");
    engine
        .execute("CREATE UNIQUE INDEX wd_sym_uq ON wd (sym)")
        .expect("unique index wd.sym");
    engine
        .execute("CREATE TABLE other (sym SYMBOL, ts TIMESTAMP)")
        .expect("create other");
    engine
        .execute("INSERT INTO wd VALUES (1, 'BASE', '2026-12-01 10:00:00')")
        .expect("seed wd");
    (dir, engine)
}

/// Session A renames row1 to a brand-new symbol (a tagged arena
/// id). Session B then interns a DIFFERENT symbol into the live
/// dictionary, at the next live id after the frozen base
/// (autocommit insert into another table, so no wd row
/// duplicates). A's INSERT of B's symbol into wd is valid and
/// must NOT be rejected: the tagged arena id and the live id
/// are in separate numeric spaces and compare by string.
#[test]
fn tx_unique_no_false_23505_when_live_id_collides_with_arena() {
    let (_dir, engine) = wd_engine();
    const A: u64 = 9301;
    const B: u64 = 9302;
    engine.explicit_tx_begin(A);
    engine
        .execute_in_session("UPDATE wd SET sym = 'ARENAONE' WHERE id = 1", A)
        .expect("A renames row1 (arena id)");
    engine
        .execute_in_session(
            "INSERT INTO other VALUES ('LIVEONE', '2026-12-01 10:00:00')",
            B,
        )
        .expect("B interns LIVEONE at the arena id numerically");
    engine
        .execute_in_session(
            "INSERT INTO wd VALUES (2, 'LIVEONE', '2026-12-01 10:00:00')",
            A,
        )
        .expect("A insert of LIVEONE must not false-23505 against the arena rename");
    engine.explicit_tx_commit(A, None).expect("commit A");
    assert_eq!(
        select_text(&engine, "SELECT id, sym FROM wd ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("ARENAONE".into())],
            vec![Some("2".into()), Some("LIVEONE".into())],
        ],
        "final contents (single interleaving)"
    );
}

/// With no concurrent writer, inserting the symbol a row was
/// renamed TO inside the same block is a duplicate detected at
/// the INSERT statement (23505), not deferred to COMMIT.
#[test]
fn tx_unique_catches_duplicate_of_arena_update_at_statement() {
    let (_dir, engine) = wd_engine();
    engine
        .execute("INSERT INTO wd VALUES (2, 'OTHER', '2026-12-01 10:00:00')")
        .expect("seed row2");
    const A: u64 = 9311;
    engine.explicit_tx_begin(A);
    engine
        .execute_in_session("UPDATE wd SET sym = 'UNIQUEONE' WHERE id = 1", A)
        .expect("A renames row1");
    let err = engine
        .execute_in_session(
            "INSERT INTO wd VALUES (3, 'UNIQUEONE', '2026-12-01 10:00:00')",
            A,
        )
        .expect_err("duplicate of the in-block rename must fail at the statement");
    assert!(
        matches!(err, Error::UniqueViolation(_)),
        "expected UniqueViolation (23505) at statement, got {err:?}"
    );
    engine.explicit_tx_rollback(A);
    assert_eq!(
        select_text(&engine, "SELECT id, sym FROM wd ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("BASE".into())],
            vec![Some("2".into()), Some("OTHER".into())],
        ],
        "rollback leaves committed rows untouched (N=1 interleaving)"
    );
}

/// Dual-space guard: a duplicate against a row B COMMITTED after
/// A began (live id in the collision range) must also be caught
/// at the statement. Resolving committed rows through the merged
/// snapshot (the naive one-line fix) aliases that live id to A's
/// arena string and misses it.
#[test]
fn tx_unique_catches_duplicate_of_post_begin_committed_row() {
    let (_dir, engine) = wd_engine();
    const A: u64 = 9321;
    const B: u64 = 9322;
    engine.explicit_tx_begin(A);
    engine
        .execute_in_session("UPDATE wd SET sym = 'RENAMEDONE' WHERE id = 1", A)
        .expect("A renames row1 (arena id)");
    engine
        .execute_in_session(
            "INSERT INTO wd VALUES (9, 'POSTCOMMITTED', '2026-12-01 10:00:00')",
            B,
        )
        .expect("B commits POSTCOMMITTED after A began");
    let err = engine
        .execute_in_session(
            "INSERT INTO wd VALUES (3, 'POSTCOMMITTED', '2026-12-01 10:00:00')",
            A,
        )
        .expect_err("duplicate of B's post-BEGIN committed row must fail at statement");
    assert!(
        matches!(err, Error::UniqueViolation(_)),
        "expected UniqueViolation (23505) at statement, got {err:?}"
    );
    engine.explicit_tx_rollback(A);
    assert_eq!(
        select_text(&engine, "SELECT id, sym FROM wd ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("BASE".into())],
            vec![Some("9".into()), Some("POSTCOMMITTED".into())],
        ],
        "only B's committed row survives A's rollback (N=1 interleaving)"
    );
}

/// Composite SYMBOL keys: (a) a composite UNIQUE index — an
/// in-block rename frees the old composite key for re-insert and
/// occupies the new one, both judged at statement time through
/// the arena-id patch; (b) a composite PRIMARY KEY (key columns
/// are immutable, so the rename is DELETE + re-INSERT) — the
/// deleted key is freed and its duplicate caught at statement.
#[test]
fn tx_composite_symbol_pk_update_frees_old_key() {
    let dir = tempfile::tempdir().expect("leader dir");
    let engine = tx_repl_leader(dir.path(), "leader-pk");
    engine
        .execute("CREATE TABLE cu (id LONG, sym SYMBOL, sub LONG, v LONG)")
        .expect("create cu");
    engine
        .execute("CREATE UNIQUE INDEX cu_key ON cu (sym, sub)")
        .expect("composite unique index");
    engine
        .execute("INSERT INTO cu VALUES (1, 'K1', 1, 10), (2, 'K1', 2, 20), (3, 'K2', 1, 30)")
        .expect("seed cu");
    engine
        .execute(
            "CREATE TABLE cpk (sym SYMBOL, sub LONG, v LONG, \
                 PRIMARY KEY (sym, sub))",
        )
        .expect("create cpk");
    engine
        .execute("INSERT INTO cpk VALUES ('K1', 1, 10), ('K1', 2, 20), ('K2', 1, 30)")
        .expect("seed cpk");
    const A: u64 = 9331;
    // (a) composite UNIQUE via arena-id UPDATE patch.
    engine.explicit_tx_begin(A);
    engine
        .execute_in_session("UPDATE cu SET sym = 'K3' WHERE id = 1", A)
        .expect("A renames (K1,1) -> (K3,1)");
    engine
        .execute_in_session("INSERT INTO cu VALUES (4, 'K1', 1, 11)", A)
        .expect("old composite key is freed by the rename");
    let err = engine
        .execute_in_session("INSERT INTO cu VALUES (5, 'K3', 1, 12)", A)
        .expect_err("new composite key is taken by the rename");
    assert!(
        matches!(err, Error::UniqueViolation(_)),
        "expected UniqueViolation (23505) at statement, got {err:?}"
    );
    engine.explicit_tx_rollback(A);
    // (b) composite PK via DELETE + re-INSERT in one block.
    engine.explicit_tx_begin(A);
    engine
        .execute_in_session("DELETE FROM cpk WHERE sym = 'K1' AND sub = 1", A)
        .expect("A deletes (K1,1)");
    engine
        .execute_in_session("INSERT INTO cpk VALUES ('K1', 1, 11)", A)
        .expect("deleted composite PK is freed");
    let err = engine
        .execute_in_session("INSERT INTO cpk VALUES ('K1', 1, 12)", A)
        .expect_err("re-inserted composite PK duplicate must fail");
    assert!(
        matches!(err, Error::UniqueViolation(_)),
        "expected UniqueViolation (23505) at statement, got {err:?}"
    );
    engine.explicit_tx_rollback(A);
    assert_eq!(
        select_text(&engine, "SELECT sym, sub FROM cpk ORDER BY sym, sub"),
        vec![
            vec![Some("K1".into()), Some("1".into())],
            vec![Some("K1".into()), Some("2".into())],
            vec![Some("K2".into()), Some("1".into())],
        ],
        "rollback restores the seed (N=1 interleaving)"
    );
}

/// ROLLBACK TO SAVEPOINT restores the overlay the statement-time
/// validator sees: after rolling back a rename, its symbol is
/// free again and the pre-savepoint rename is enforced again.
#[test]
fn tx_unique_statement_time_after_rollback_to_savepoint() {
    let (_dir, engine) = wd_engine();
    const A: u64 = 9341;
    engine.explicit_tx_begin(A);
    engine
        .execute_in_session("UPDATE wd SET sym = 'KEPTNAME' WHERE id = 1", A)
        .expect("A renames row1 -> KEPTNAME");
    engine.explicit_tx_savepoint(A, "s1").expect("savepoint");
    engine
        .execute_in_session("UPDATE wd SET sym = 'ROLLEDBACK' WHERE id = 1", A)
        .expect("A renames row1 -> ROLLEDBACK inside savepoint");
    engine
        .explicit_tx_rollback_to_savepoint(A, "s1")
        .expect("rollback to savepoint");
    // ROLLEDBACK was rolled back: inserting it succeeds.
    engine
        .execute_in_session(
            "INSERT INTO wd VALUES (2, 'ROLLEDBACK', '2026-12-01 10:00:00')",
            A,
        )
        .expect("rolled-back rename frees ROLLEDBACK");
    // KEPTNAME (pre-savepoint rename) is still taken: 23505 now.
    let err = engine
        .execute_in_session(
            "INSERT INTO wd VALUES (3, 'KEPTNAME', '2026-12-01 10:00:00')",
            A,
        )
        .expect_err("pre-savepoint rename still enforced after rollback-to");
    assert!(
        matches!(err, Error::UniqueViolation(_)),
        "expected UniqueViolation (23505) at statement, got {err:?}"
    );
    engine.explicit_tx_rollback(A);
    assert_eq!(
        select_text(&engine, "SELECT id, sym FROM wd ORDER BY id"),
        vec![vec![Some("1".into()), Some("BASE".into())]],
        "full rollback leaves only the seed (N=1 interleaving)"
    );
}

// --- In-block read paths vs post-BEGIN committed symbols
// (tagged dual snapshot) ---
//
// Deterministic aliasing shape: session A
// BEGINs and stages 'ARENAS' (first arena id); session B autocommits
// 'LATES', whose LIVE id is numerically the same first detached id.
// Every in-block read path must render/filter/group the committed
// row as LATES and the staged row as ARENAS. Pre-fix (merged
// snapshot) the committed row rendered as ARENAS and vanished from
// `WHERE sym='LATES'` (10/11 paths wrong).

fn rows_text_in(engine: &crate::Engine, sid: u64, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine
        .execute_in_session(sql, sid)
        .expect("in-session query")
    {
        crate::QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("unexpected result for {sql}: {other:?}"),
    }
}

const SESA: u64 = 9501;
const SESB: u64 = 9502;

fn dual_snapshot_setup() -> (tempfile::TempDir, Arc<crate::Engine>) {
    let dir = tempfile::tempdir().expect("leader dir");
    let engine = tx_repl_leader(dir.path(), "leader-dual");
    engine
        .execute("CREATE TABLE t (sym SYMBOL, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)")
        .expect("create t");
    engine
        .execute("CREATE TABLE committed (sym SYMBOL, qty LONG) CLUSTER BY (sym)")
        .expect("create committed");
    engine
        .execute("INSERT INTO t VALUES ('SEEDA', '2026-12-01 10:00:00', 1)")
        .expect("seed A");
    engine
        .execute("INSERT INTO t VALUES ('SEEDB', '2026-12-01 10:00:00', 2)")
        .expect("seed B");
    engine
        .execute("INSERT INTO committed VALUES ('JOINME', 7)")
        .expect("seed committed");
    engine.explicit_tx_begin(SESA);
    engine
        .execute_in_session(
            "INSERT INTO t VALUES ('ARENAS', '2026-12-01 10:00:00', 3)",
            SESA,
        )
        .expect("A stages ARENAS (first arena id)");
    engine
        .execute_in_session(
            "INSERT INTO t VALUES ('LATES', '2026-12-01 10:00:00', 4)",
            SESB,
        )
        .expect("B autocommits LATES (live id == first arena id numerically)");
    (dir, engine)
}

fn sorted_texts(rows: &[Vec<Option<String>>]) -> Vec<String> {
    let mut v: Vec<String> = rows
        .iter()
        .filter_map(|r| r.first().and_then(|c| c.clone()))
        .collect();
    v.sort();
    v
}

#[test]
fn where_literal_finds_post_begin_committed_row() {
    let (_d, e) = dual_snapshot_setup();
    assert_eq!(
        rows_text_in(&e, SESA, "SELECT qty FROM t WHERE sym = 'LATES'"),
        vec![vec![Some("4".to_string())]]
    );
}

#[test]
fn where_count_finds_post_begin_committed_row() {
    let (_d, e) = dual_snapshot_setup();
    assert_eq!(
        rows_text_in(&e, SESA, "SELECT count(*) FROM t WHERE sym = 'LATES'"),
        vec![vec![Some("1".to_string())]]
    );
}

#[test]
fn distinct_renders_staged_and_committed_symbols() {
    let (_d, e) = dual_snapshot_setup();
    let rows = rows_text_in(&e, SESA, "SELECT DISTINCT sym FROM t ORDER BY 1");
    assert_eq!(
        sorted_texts(&rows),
        vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
    );
}

#[test]
fn group_by_separates_staged_and_committed_symbols() {
    let (_d, e) = dual_snapshot_setup();
    let rows = rows_text_in(
        &e,
        SESA,
        "SELECT sym, count(*) FROM t GROUP BY sym ORDER BY 1",
    );
    assert_eq!(rows.len(), 4, "one group per symbol: {rows:?}");
    for r in &rows {
        assert_eq!(r.get(1).and_then(|c| c.as_deref()), Some("1"), "{rows:?}");
    }
    assert_eq!(
        sorted_texts(&rows),
        vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
    );
}

#[test]
fn order_by_renders_text_with_qty() {
    let (_d, e) = dual_snapshot_setup();
    let rows = rows_text_in(&e, SESA, "SELECT sym, qty FROM t ORDER BY sym");
    let mut pairs: Vec<(String, String)> = rows
        .iter()
        .map(|r| (r[0].clone().expect("sym"), r[1].clone().expect("qty")))
        .collect();
    pairs.sort();
    assert_eq!(
        pairs,
        vec![
            ("ARENAS".into(), "3".into()),
            ("LATES".into(), "4".into()),
            ("SEEDA".into(), "1".into()),
            ("SEEDB".into(), "2".into()),
        ]
    );
}

#[test]
fn join_in_block_reads_staged_and_committed() {
    let (_d, e) = dual_snapshot_setup();
    let rows = rows_text_in(
        &e,
        SESA,
        "SELECT t.qty, committed.qty FROM t JOIN committed ON t.sym = committed.sym ORDER BY 1",
    );
    assert_eq!(rows.len(), 0, "JOINME is not a t.sym value: {rows:?}");
}

#[test]
fn for_update_finds_post_begin_committed_row() {
    let (_d, e) = dual_snapshot_setup();
    assert_eq!(
        rows_text_in(&e, SESA, "SELECT qty FROM t WHERE sym = 'LATES' FOR UPDATE"),
        vec![vec![Some("4".to_string())]]
    );
}

#[test]
fn window_over_post_begin_rows() {
    let (_d, e) = dual_snapshot_setup();
    let rows = rows_text_in(
        &e,
        SESA,
        "SELECT sym, row_number() OVER (ORDER BY sym) FROM t",
    );
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_eq!(
        sorted_texts(&rows),
        vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
    );
    let mut rns: Vec<String> = rows.iter().filter_map(|r| r[1].clone()).collect();
    rns.sort();
    assert_eq!(rns, vec!["1", "2", "3", "4"]);
}

#[test]
fn sample_by_in_block_reads_both_symbols() {
    let (_d, e) = dual_snapshot_setup();
    let rows = rows_text_in(
        &e,
        SESA,
        "SELECT sym, count(*) FROM t SAMPLE BY 1d ORDER BY 1",
    );
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_eq!(
        sorted_texts(&rows),
        vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
    );
}

#[test]
fn latest_on_in_block_reads_both_symbols() {
    let (_d, e) = dual_snapshot_setup();
    let rows = rows_text_in(&e, SESA, "SELECT sym FROM t LATEST ON ts PARTITION BY sym");
    assert_eq!(
        sorted_texts(&rows),
        vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
    );
}

#[test]
fn window_partition_by_sym_in_block() {
    // PARTITION BY sym exercises the window counting-sort fast
    // path, which sizes its slot array by max raw id: a tagged
    // arena id (~2^31) must decline to the generic path instead
    // of attempting a ~2^31-slot allocation.
    let (_d, e) = dual_snapshot_setup();
    let rows = rows_text_in(
        &e,
        SESA,
        "SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM t",
    );
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_eq!(
        sorted_texts(&rows),
        vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
    );
    for r in &rows {
        assert_eq!(
            r.get(1).and_then(|c| c.as_deref()),
            Some("1"),
            "one row per partition: {rows:?}"
        );
    }
}

/// A sparse *plain* id range (one freshly interned symbol whose
/// id dwarfs the row count, e.g. after interning many symbols
/// into other tables) must stay on the typed window path via
/// the sort perm — declining it would slow in-block windows
/// about twofold, since the generic path counting-sorts the
/// full range. Results must match generic-path semantics
/// exactly, including per-partition ordering and the NULL group.
#[test]
fn window_partition_sparse_plain_ids() {
    let dir = tempfile::tempdir().expect("dir");
    let e = tx_repl_leader(dir.path(), "leader-window");
    e.execute("CREATE TABLE t (sym SYMBOL, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)")
        .expect("create t");
    e.execute("CREATE TABLE u (sym SYMBOL, qty LONG)")
        .expect("create u");
    // Push the shared dict past the counting-sort decline
    // threshold (n*4 + 8192) for the small `t` below without
    // adding rows to `t` itself.
    for chunk in 0..9 {
        let mut vals = String::new();
        for i in 0..1000 {
            if i > 0 {
                vals.push(',');
            }
            vals.push_str(&format!("('PAD{:05}', {})", chunk * 1000 + i, i));
        }
        e.execute(&format!("INSERT INTO u VALUES {vals}"))
            .expect("pad dict");
    }
    e.execute("INSERT INTO t VALUES ('A', '2026-12-01 10:00:00', 2)")
        .expect("seed A2");
    e.execute("INSERT INTO t VALUES ('A', '2026-12-01 10:00:00', 1)")
        .expect("seed A1");
    e.execute("INSERT INTO t VALUES ('B', '2026-12-01 10:00:00', 5)")
        .expect("seed B");
    e.execute("INSERT INTO t VALUES (NULL, '2026-12-01 10:00:00', 9)")
        .expect("seed NULL");
    e.explicit_tx_begin(SESA);
    e.execute_in_session(
        "INSERT INTO t VALUES ('COMMITSYM', '2026-12-01 10:00:00', 0)",
        SESB,
    )
    .expect("B autocommits COMMITSYM after A BEGIN");
    let rows = rows_text_in(
        &e,
        SESA,
        "SELECT sym, qty, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM t",
    );
    let mut got: Vec<Vec<Option<String>>> = rows
        .into_iter()
        .map(|r| {
            vec![
                r[0].clone().or_else(|| Some("NULL".to_string())),
                r[1].clone(),
                r[2].clone(),
            ]
        })
        .collect();
    got.sort();
    assert_eq!(
        got,
        vec![
            vec![
                Some("A".to_string()),
                Some("1".to_string()),
                Some("1".to_string())
            ],
            vec![
                Some("A".to_string()),
                Some("2".to_string()),
                Some("2".to_string())
            ],
            vec![
                Some("B".to_string()),
                Some("5".to_string()),
                Some("1".to_string())
            ],
            vec![
                Some("COMMITSYM".to_string()),
                Some("0".to_string()),
                Some("1".to_string())
            ],
            vec![
                Some("NULL".to_string()),
                Some("9".to_string()),
                Some("1".to_string())
            ],
        ],
        "sparse-plain window partitions/order wrong"
    );
}

#[test]
fn where_staged_literal_matches_only_staged_row() {
    let (_d, e) = dual_snapshot_setup();
    assert_eq!(
        rows_text_in(&e, SESA, "SELECT qty FROM t WHERE sym = 'ARENAS'"),
        vec![vec![Some("3".to_string())]],
        "arena literal must not alias the post-BEGIN committed row"
    );
}

/// A block that staged no symbols of its own takes the PLAIN
/// committed snapshot (fresh live watermark, so post-BEGIN
/// commits resolve), and its WHERE/GROUP BY/window reads render
/// them correctly. With a dual+overlay snapshot instead,
/// in-block reads take the slower dual path unnecessarily.
#[test]
fn no_staged_symbols_uses_plain_snapshot() {
    let dir = tempfile::tempdir().expect("dir");
    let e = tx_repl_leader(dir.path(), "leader-plain");
    e.execute("CREATE TABLE t (sym SYMBOL, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)")
        .expect("create");
    e.execute("INSERT INTO t VALUES ('SEEDA', '2026-12-01 10:00:00', 1)")
        .expect("seed");
    e.explicit_tx_begin(SESA);
    e.execute_in_session(
        "INSERT INTO t VALUES ('LATEX', '2026-12-01 10:00:00', 4)",
        SESB,
    )
    .expect("B autocommits LATEX after A BEGIN");
    let snap = e
        .explicit_tx_staged_snapshot(SESA)
        .expect("in-block snapshot");
    assert!(!snap.is_dual(), "no staged symbols -> plain snapshot");
    assert!(!snap.has_overlay(), "no staged symbols -> no overlay");
    assert_eq!(
        rows_text_in(&e, SESA, "SELECT qty FROM t WHERE sym = 'LATEX'"),
        vec![vec![Some("4".to_string())]]
    );
    let rows = rows_text_in(
        &e,
        SESA,
        "SELECT sym, count(*) FROM t GROUP BY sym ORDER BY 1",
    );
    assert_eq!(sorted_texts(&rows), vec!["LATEX", "SEEDA"], "{rows:?}");
    let rows = rows_text_in(
        &e,
        SESA,
        "SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM t",
    );
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(sorted_texts(&rows), vec!["LATEX", "SEEDA"], "{rows:?}");
}

/// Once the block stages a NEW symbol its snapshot is the
/// tagged dual snapshot, and staged vs post-BEGIN-committed
/// symbols stay separated on every read path (through the O(1)
/// `resolves_id` canonicalisation).
#[test]
fn staged_new_symbol_uses_dual_snapshot() {
    let (_d, e) = dual_snapshot_setup();
    let snap = e
        .explicit_tx_staged_snapshot(SESA)
        .expect("in-block snapshot");
    assert!(snap.is_dual(), "staged ARENAS -> dual snapshot");
    assert!(snap.has_overlay());
    let rows = rows_text_in(
        &e,
        SESA,
        "SELECT sym, count(*) FROM t GROUP BY sym ORDER BY 1",
    );
    assert_eq!(rows.len(), 4, "one group per symbol: {rows:?}");
    assert_eq!(
        sorted_texts(&rows),
        vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
    );
    let rows = rows_text_in(
        &e,
        SESA,
        "SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY qty) FROM t",
    );
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_eq!(
        sorted_texts(&rows),
        vec!["ARENAS", "LATES", "SEEDA", "SEEDB"]
    );
    assert_eq!(
        rows_text_in(&e, SESA, "SELECT qty FROM t WHERE sym = 'ARENAS'"),
        vec![vec![Some("3".to_string())]]
    );
    assert_eq!(
        rows_text_in(&e, SESA, "SELECT qty FROM t WHERE sym = 'LATES'"),
        vec![vec![Some("4".to_string())]]
    );
}

// --- Merge-condition hunks for detached-symbol resolution
// (each test fails if its hunk is reverted) ---

fn upsert_engine() -> (tempfile::TempDir, Arc<crate::Engine>) {
    let dir = tempfile::tempdir().expect("leader dir");
    let engine = tx_repl_leader(dir.path(), "leader-upsert");
    engine
        .execute(
            "CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, qty LONG, \
                 PRIMARY KEY (qty)) CLUSTER BY (sym)",
        )
        .expect("create kt");
    for q in 0..3 {
        engine
            .execute(&format!(
                "INSERT INTO kt VALUES ('2026-12-08 10:00:00', 'BASE', {q})"
            ))
            .expect("seed kt");
    }
    (dir, engine)
}

/// Multi-row ON CONFLICT DO UPDATE in an explicit-tx block,
/// assigning brand-new symbols per row. Inner updates must
/// decode predecessor patches through the block's stable tagged
/// snapshot — a live refresh would miss tagged ids (XX001) or
/// resolve them to unrelated live symbols.
#[test]
fn explicit_tx_new_symbols_detached_arena() {
    let (_d, e) = upsert_engine();
    const A: u64 = 9601;
    e.explicit_tx_begin(A);
    e.execute_in_session(
        "INSERT INTO kt VALUES \
             ('2026-12-08 11:00:00','UPN0',0),\
             ('2026-12-08 11:00:00','UPN1',1),\
             ('2026-12-08 11:00:00','UPN2',2),\
             ('2026-12-08 11:00:00','INSN9',9) \
             ON CONFLICT (qty) DO UPDATE SET sym = EXCLUDED.sym",
        A,
    )
    .expect("in-block multirow upsert with new symbols");
    assert_eq!(
        rows_text_in(&e, A, "SELECT qty, sym FROM kt ORDER BY qty"),
        vec![
            vec![Some("0".into()), Some("UPN0".into())],
            vec![Some("1".into()), Some("UPN1".into())],
            vec![Some("2".into()), Some("UPN2".into())],
            vec![Some("9".into()), Some("INSN9".into())],
        ],
        "in-block upsert results (mis-decoded predecessor = wrong text)"
    );
    e.explicit_tx_commit(A, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT qty, sym FROM kt ORDER BY qty"),
        vec![
            vec![Some("0".into()), Some("UPN0".into())],
            vec![Some("1".into()), Some("UPN1".into())],
            vec![Some("2".into()), Some("UPN2".into())],
            vec![Some("9".into()), Some("INSN9".into())],
        ],
    );
}

/// Live-count semantics under a racing ALTER swap: BEGIN clones
/// the handles, drops the catalog guard, then counts from the
/// in-memory watermarks (`live_row_count_fast`, #230). If the
/// ALTER publish (paused at its gate via the schema_alter hook)
/// swaps and retires the cloned handle while BEGIN counts, the
/// recorded count must still be the table's live count — the
/// retired clone's seeded watermarks carry it, and the
/// re-resolve path covers a handle retired before counting
/// (`live_at_begin` feeds ROLLBACK's `n_live_tup` correction).
/// N/A deadlock-wise: catalog stays free throughout (asserted
/// by the schema_alter BEGIN race test); this test pins the
/// count value.
#[test]
fn begin_live_count_survives_concurrent_alter_swap() {
    use std::sync::Arc;

    let _serialize = crate::lock(&crate::schema_alter::ALTER_PUBLISH_PAUSE_TEST_LOCK);
    let dir = tempfile::tempdir().expect("tx dir");
    let engine = Arc::new(crate::Engine::open(dir.path()).expect("open"));
    engine
        .execute("CREATE TABLE tb (ts TIMESTAMP, n LONG)")
        .expect("create");
    engine
        .execute("INSERT INTO tb VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 11:00:00', 2)")
        .expect("insert");

    crate::schema_alter::arm_alter_publish_pause_for("tb");
    let alter_engine = Arc::clone(&engine);
    let (alter_tx, alter_rx) = std::sync::mpsc::channel();
    let alter_thread = std::thread::spawn(move || {
        let r = alter_engine.execute("ALTER TABLE tb ADD COLUMN c LONG");
        let _ = alter_tx.send(r.map(|_| ()));
    });
    let waited = std::time::Instant::now();
    while !crate::schema_alter::alter_publish_pause_reached() {
        assert!(
            waited.elapsed() < std::time::Duration::from_secs(20),
            "ALTER publish pause never reached"
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
    }

    const S: u64 = 424_243;
    let begin_engine = Arc::clone(&engine);
    let (begin_tx, begin_rx) = std::sync::mpsc::channel();
    let begin_thread = std::thread::spawn(move || {
        begin_engine.explicit_tx_begin(S);
        let _ = begin_tx.send(());
    });
    // Let BEGIN clone + reach the publish-gate wait in its count.
    std::thread::sleep(std::time::Duration::from_millis(500));
    crate::schema_alter::release_alter_publish_pause();
    alter_rx
        .recv_timeout(std::time::Duration::from_secs(20))
        .expect("ALTER deadlocked against BEGIN")
        .expect("alter ok");
    begin_rx
        .recv_timeout(std::time::Duration::from_secs(20))
        .expect("BEGIN deadlocked against ALTER");
    let _ = alter_thread.join();
    let _ = begin_thread.join();

    let recorded = {
        let map = engine.explicit_txs_lock();
        map.get(&S)
            .and_then(|st| st.live_at_begin.get("tb").copied())
    };
    eprintln!("begin_live_count: live_at_begin[tb]={recorded:?} (expect Some(2))");
    assert_eq!(
            recorded,
            Some(2),
            "BEGIN live count must come from the live handle after the swap, not 0 off the retired clone"
        );
    engine.explicit_tx_rollback(S);
}

/// #230: BEGIN counts from the in-memory watermarks
/// (`live_row_count_fast`) instead of snapshotting every
/// partition. The fast count must agree with the exact count
/// after inserts AND after a delete (seeded tombstone applied),
/// and BEGIN must record it for the ROLLBACK correction.
#[test]
fn begin_fast_live_count_matches_exact_after_delete() {
    let dir = tempfile::tempdir().expect("tx dir");
    let engine = crate::Engine::open(dir.path()).expect("open");
    engine
        .execute("CREATE TABLE tb (ts TIMESTAMP, n LONG)")
        .expect("create");
    engine
            .execute("INSERT INTO tb VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 11:00:00', 2), ('2026-12-11 12:00:00', 3)")
            .expect("insert");
    engine
        .execute("DELETE FROM tb WHERE n = 2")
        .expect("delete");
    let handle = engine.lookup_table("tb").expect("lookup");
    assert_eq!(handle.row_count_total(), 2, "exact count after delete");
    assert_eq!(
        handle.live_row_count_fast(),
        2,
        "fast count must apply the seeded tombstone"
    );
    const S: u64 = 424_244;
    engine.explicit_tx_begin(S);
    let recorded = {
        let map = engine.explicit_txs_lock();
        map.get(&S)
            .and_then(|st| st.live_at_begin.get("tb").copied())
    };
    assert_eq!(recorded, Some(2), "BEGIN must record the fast count");
    engine.explicit_tx_rollback(S);
}

/// Batched ON CONFLICT DO UPDATE (more conflicts than the
/// batch threshold) inside an explicit-tx block on a standalone
/// engine: the staged patches are visible in-block and vanish
/// on rollback, leaving the pre-block rows untouched.
#[test]
fn large_batched_upsert_rolls_back_in_explicit_tx() {
    let dir = tempfile::tempdir().expect("tx dir");
    let e = crate::Engine::open(dir.path()).expect("open standalone");
    e.execute("CREATE TABLE bt (id LONG PRIMARY KEY, v LONG)")
        .expect("create bt");
    let preload: Vec<String> = (0..50).map(|i| format!("({i},{i})")).collect();
    e.execute(&format!("INSERT INTO bt VALUES {}", preload.join(",")))
        .expect("preload bt");
    const A: u64 = 9701;
    e.explicit_tx_begin(A);
    // 30 conflicts (> batch threshold), no inserts: the staged
    // patches must be visible in-block and vanish on rollback.
    let rows: Vec<String> = (20..50).map(|i| format!("({i},{})", 900 + i)).collect();
    e.execute_in_session(
        &format!(
            "INSERT INTO bt VALUES {} ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            rows.join(",")
        ),
        A,
    )
    .expect("in-block large batched upsert");
    assert_eq!(
        rows_text_in(&e, A, "SELECT v FROM bt WHERE id = 25"),
        vec![vec![Some("925".to_string())]],
        "staged upsert must be visible inside the block"
    );
    e.explicit_tx_rollback(A);
    let expected: Vec<Vec<Option<String>>> = (0..50)
        .map(|i| vec![Some(i.to_string()), Some(i.to_string())])
        .collect();
    assert_eq!(
        rows_text_in(&e, 0, "SELECT id, v FROM bt ORDER BY id"),
        expected,
        "rolled-back batched upsert must leave the table untouched"
    );
}

/// Disk UPDATE RETURNING on a replicated engine: the
/// explicit-tx branch resolves the new symbol through the
/// detached arena WITHOUT live-interning before commit;
/// replicated autocommit resolves through an overlay. A live
/// intern loop would leak the string into the live dict
/// pre-commit (first assertion); resolving only through a
/// HEAD-only snapshot would render NULL (RETURNING assertion).
#[test]
fn disk_update_returning_resolves_detached_symbol() {
    let (_d, e) = wd_engine();
    const A: u64 = 9602;
    e.explicit_tx_begin(A);
    let rows = rows_text_in(
        &e,
        A,
        "UPDATE wd SET sym = 'RETNEW' WHERE id = 1 RETURNING sym",
    );
    assert_eq!(rows, vec![vec![Some("RETNEW".to_string())]]);
    assert!(
        !e.symbol_snapshot().list().iter().any(|s| s == "RETNEW"),
        "replicated explicit-tx RETURNING must not live-intern pre-commit"
    );
    e.explicit_tx_commit(A, None).expect("commit");
    // Autocommit replicated arm (fresh block-less engine state):
    let rows = rows_text_in(
        &e,
        0,
        "UPDATE wd SET sym = 'RETAUTO' WHERE id = 1 RETURNING sym",
    );
    assert_eq!(rows, vec![vec![Some("RETAUTO".to_string())]]);
}

/// Upsert inserted-row RETURNING: in an explicit-tx
/// upsert, the INSERTED row's brand-new symbol must resolve in
/// RETURNING through the detached path (the in-block upsert
/// stages its inserted rows in the tx arena, issue #125, so
/// the staged snapshot resolves them). Success arm: NEITHER
/// symbol is live after the statement — both halves stay
/// detached until block commit. Failure arm (the revert-sensitive
/// observable): a RETURNING expression error aborts the
/// statement after resolution but before flush; main's live
/// intern loop would leave the inserted symbol stray-interned
/// in the live dictionary (followers never see it — dictionary
/// divergence), the detached path must not.
#[test]
fn upsert_insert_returning_no_live_intern() {
    let (_d, e) = upsert_engine();
    const A: u64 = 9603;
    e.explicit_tx_begin(A);
    let rows = rows_text_in(
        &e,
        A,
        "INSERT INTO kt VALUES \
             ('2026-12-08 11:00:00','UPR0',0),\
             ('2026-12-08 11:00:00','INR9',9) \
             ON CONFLICT (qty) DO UPDATE SET sym = EXCLUDED.sym RETURNING qty, sym",
    );
    let texts: Vec<String> = rows
        .iter()
        .filter_map(|r| r.get(1).and_then(|c| c.clone()))
        .collect();
    assert!(
        texts.iter().any(|t| t == "UPR0") && texts.iter().any(|t| t == "INR9"),
        "RETURNING must resolve both new symbols: {rows:?}"
    );
    let live = e.symbol_snapshot().list();
    assert!(
        !live.iter().any(|s| s == "INR9"),
        "inserted-row symbol must stay detached (staged) until commit: {live:?}"
    );
    assert!(
        !live.iter().any(|s| s == "UPR0"),
        "updated-row successor must stay detached until commit: {live:?}"
    );
    e.explicit_tx_commit(A, None).expect("commit");
    assert_eq!(
        select_text(
            &e,
            "SELECT qty, sym FROM kt WHERE qty IN (0, 9) ORDER BY qty"
        ),
        vec![
            vec![Some("0".into()), Some("UPR0".into())],
            vec![Some("9".into()), Some("INR9".into())],
        ],
        "both symbols resolve from the live dictionary after commit"
    );

    // Failure arm: RETURNING eval error after resolution, before
    // flush — no stray live interning may survive the abort.
    let (_d2, e2) = upsert_engine();
    const B: u64 = 9604;
    e2.explicit_tx_begin(B);
    let failed = e2.execute_in_session(
        "INSERT INTO kt VALUES \
             ('2026-12-08 11:00:00','UPR0B',0),\
             ('2026-12-08 11:00:00','INR9B',9) \
             ON CONFLICT (qty) DO UPDATE SET sym = EXCLUDED.sym \
             RETURNING qty, CAST(sym AS LONG)",
        B,
    );
    assert!(
        failed.is_err(),
        "CAST of a symbol to LONG must fail: {failed:?}"
    );
    let live = e2.symbol_snapshot().list();
    assert!(
        !live.iter().any(|s| s == "INR9B" || s == "UPR0B"),
        "aborted upsert live-interned RETURNING symbols: {live:?}"
    );
    e2.explicit_tx_rollback(B);
    assert_eq!(
        select_text(&e2, "SELECT qty, sym FROM kt ORDER BY qty"),
        vec![
            vec![Some("0".into()), Some("BASE".into())],
            vec![Some("1".into()), Some("BASE".into())],
            vec![Some("2".into()), Some("BASE".into())],
        ],
        "aborted upsert left no rows behind"
    );

    // Log-order arm (autocommit): the capture flush applies
    // records in log order — the inner UPDATE's successor
    // (UPR0A) must enter the live dictionary BEFORE the inserted
    // row's symbol (INR9A). Main's live RETURNING loop interns
    // the inserted strings at resolution time, ahead of the
    // flush, flipping that order and diverging leader/follower
    // dictionary ids (followers intern strictly in log order).
    let (_d3, e3) = upsert_engine();
    let rows = match e3
        .execute(
            "INSERT INTO kt VALUES \
                 ('2026-12-08 11:00:00','UPR0A',0),\
                 ('2026-12-08 11:00:00','INR9A',9) \
                 ON CONFLICT (qty) DO UPDATE SET sym = EXCLUDED.sym RETURNING qty, sym",
        )
        .expect("autocommit upsert")
    {
        crate::QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("unexpected {other:?}"),
    };
    let texts: Vec<String> = rows
        .iter()
        .filter_map(|r| r.get(1).and_then(|c| c.clone()))
        .collect();
    assert!(
        texts.iter().any(|t| t == "UPR0A") && texts.iter().any(|t| t == "INR9A"),
        "autocommit RETURNING must resolve both new symbols: {rows:?}"
    );
    let live = e3.symbol_snapshot().list();
    let pos = |s: &str| live.iter().position(|x| x == s);
    assert!(
        pos("UPR0A") < pos("INR9A"),
        "live interning must follow log order (update successor before insert): {live:?}"
    );
}

/// Mem-engine UPDATE RETURNING resolves a brand-new symbol
/// through the detached path; resolving only through the
/// pre-update snapshot would render NULL here.
#[test]
fn mem_update_returning_detached_symbol() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE mt (sym SYMBOL, qty LONG)")
        .expect("create mt");
    e.execute("INSERT INTO mt VALUES ('OLDSYM', 1)")
        .expect("seed mt");
    let rows = match e
        .execute("UPDATE mt SET sym = 'NEWMEM' WHERE qty = 1 RETURNING sym")
        .expect("mem update returning")
    {
        crate::QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(rows, vec![vec![Some("NEWMEM".to_string())]]);
}

// --- In-memory shadow PK index vs savepoint rollback ---
//
// Rolling back to a savepoint restores the shadow partitions and
// rebuilds the shadow's PK index. The rebuild scan must read the
// restored SHADOW rows; rebuilding from the live table instead
// resurrects staged deletes in the index and drops staged
// inserts from it, so a later plain INSERT / ON CONFLICT in the
// same block wrongly refuses a freed key, or accepts/wrongly
// inserts a duplicate of a staged key (N>=4 interleavings).

fn mem_pk_engine() -> crate::Engine {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (id LONG PRIMARY KEY, v LONG)")
        .expect("create t");
    e.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
        .expect("seed t");
    e
}

fn mem_rows(e: &crate::Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    select_text(e, sql)
}

/// DELETE, savepoint, rolled-back insert, then plain INSERT of
/// the deleted key must succeed (the rollback-to rebuild must
/// not resurrect the staged delete in the PK index).
#[test]
fn mem_pk_delete_reinsert_after_savepoint_rollback() {
    let e = mem_pk_engine();
    const A: u64 = 9401;
    e.explicit_tx_begin(A);
    e.explicit_tx_savepoint(A, "sp0").expect("sp0");
    e.execute_in_session("DELETE FROM t WHERE id = 1", A)
        .expect("delete 1");
    e.explicit_tx_savepoint(A, "sp1").expect("sp1");
    e.execute_in_session("INSERT INTO t VALUES (50, 500)", A)
        .expect("insert 50");
    e.explicit_tx_rollback_to_savepoint(A, "sp1")
        .expect("rollback to sp1");
    e.execute_in_session("INSERT INTO t VALUES (1, 999)", A)
        .expect("re-insert of staged-deleted key after rollback-to");
    e.explicit_tx_commit(A, None).expect("commit");
    assert_eq!(
        mem_rows(&e, "SELECT id, v FROM t ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("999".into())],
            vec![Some("2".into()), Some("20".into())],
            vec![Some("3".into()), Some("30".into())],
        ],
        "committed contents (N=1 interleaving)"
    );
    assert_eq!(
        mem_rows(&e, "SELECT id FROM t GROUP BY id HAVING count(*) > 1"),
        Vec::<Vec<Option<String>>>::new(),
        "no duplicate PK after commit"
    );
}

/// INSERT, savepoint, DELETE, rollback-to: the restored staged
/// insert must be enforced again by a later plain INSERT and
/// skipped by DO NOTHING (the rollback-to rebuild must not drop
/// the staged insert from the PK index).
#[test]
fn mem_pk_staged_insert_enforced_after_savepoint_rollback() {
    let e = mem_pk_engine();
    const A: u64 = 9402;
    e.explicit_tx_begin(A);
    e.execute_in_session("INSERT INTO t VALUES (9, 90)", A)
        .expect("insert 9");
    e.explicit_tx_savepoint(A, "sp1").expect("sp1");
    e.execute_in_session("DELETE FROM t WHERE id = 9", A)
        .expect("delete 9");
    e.explicit_tx_rollback_to_savepoint(A, "sp1")
        .expect("rollback to sp1");
    let err = e
        .execute_in_session("INSERT INTO t VALUES (9, 91)", A)
        .expect_err("duplicate of restored staged insert must fail");
    assert!(
        matches!(err, Error::UniqueViolation(_)),
        "expected UniqueViolation (23505) at statement, got {err:?}"
    );
    e.explicit_tx_rollback_to_savepoint(A, "sp1")
        .expect("rollback to sp1 clears the aborted statement");
    let r = e
        .execute_in_session(
            "INSERT INTO t VALUES (9, 92) ON CONFLICT (id) DO NOTHING",
            A,
        )
        .expect("DO NOTHING on restored staged insert");
    match r {
        crate::QueryResult::Command { rows_affected, .. } => {
            assert_eq!(rows_affected, 0, "DO NOTHING must skip the staged key")
        }
        other => panic!("unexpected result {other:?}"),
    }
    e.explicit_tx_commit(A, None).expect("commit");
    assert_eq!(
        mem_rows(&e, "SELECT id, v FROM t ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("10".into())],
            vec![Some("2".into()), Some("20".into())],
            vec![Some("3".into()), Some("30".into())],
            vec![Some("9".into()), Some("90".into())],
        ],
        "one staged row survives, no duplicate (N=1 interleaving)"
    );
}

/// Composite PK: a key inserted by an earlier upsert in the block
/// must be seen by a later DO NOTHING after a savepoint rollback.
#[test]
fn mem_composite_pk_upsert_seen_after_savepoint_rollback() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (a LONG, b LONG, v LONG, PRIMARY KEY (a, b))")
        .expect("create t");
    e.execute("INSERT INTO t VALUES (1, 1, 10), (2, 2, 20)")
        .expect("seed t");
    const A: u64 = 9403;
    e.explicit_tx_begin(A);
    e.execute_in_session(
        "INSERT INTO t VALUES (9, 9, 90) ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
        A,
    )
    .expect("upsert inserts (9,9)");
    e.explicit_tx_savepoint(A, "sp1").expect("sp1");
    e.execute_in_session("INSERT INTO t VALUES (10, 10, 100)", A)
        .expect("insert (10,10)");
    e.explicit_tx_rollback_to_savepoint(A, "sp1")
        .expect("rollback to sp1");
    let r = e
        .execute_in_session(
            "INSERT INTO t VALUES (9, 9, 91) ON CONFLICT (a, b) DO NOTHING",
            A,
        )
        .expect("DO NOTHING on staged upsert key");
    match r {
        crate::QueryResult::Command { rows_affected, .. } => {
            assert_eq!(rows_affected, 0, "DO NOTHING must skip (9,9)")
        }
        other => panic!("unexpected {other:?}"),
    }
    let r = e
        .execute_in_session(
            "INSERT INTO t VALUES (9, 9, 92) ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
            A,
        )
        .expect("DO UPDATE on staged upsert key");
    match r {
        crate::QueryResult::Command { rows_affected, .. } => {
            assert_eq!(rows_affected, 1, "DO UPDATE must update (9,9)")
        }
        other => panic!("unexpected {other:?}"),
    }
    e.explicit_tx_commit(A, None).expect("commit");
    assert_eq!(
        mem_rows(&e, "SELECT a, b, v FROM t ORDER BY a, b"),
        vec![
            vec![Some("1".into()), Some("1".into()), Some("10".into())],
            vec![Some("2".into()), Some("2".into()), Some("20".into())],
            vec![Some("9".into()), Some("9".into()), Some("92".into())],
        ],
        "no duplicate composite PK, (10,10) rolled back (N=1 interleaving)"
    );
}

/// A failed statement restores the shadow snapshot (statement
/// abort) and rebuilds its PK index; the restored staged insert
/// must stay enforced after a following rollback-to.
#[test]
fn mem_pk_abort_restore_keeps_staged_insert_enforced() {
    let e = mem_pk_engine();
    const A: u64 = 9404;
    e.explicit_tx_begin(A);
    e.execute_in_session("INSERT INTO t VALUES (9, 90)", A)
        .expect("insert 9");
    e.explicit_tx_savepoint(A, "sp0").expect("sp0");
    let err = e
        .execute_in_session("INSERT INTO t VALUES (9, 91)", A)
        .expect_err("duplicate staged insert must fail");
    assert!(
        matches!(err, Error::UniqueViolation(_)),
        "expected UniqueViolation (23505), got {err:?}"
    );
    e.explicit_tx_rollback_to_savepoint(A, "sp0")
        .expect("rollback to sp0");
    let r = e
        .execute_in_session(
            "INSERT INTO t VALUES (9, 92) ON CONFLICT (id) DO NOTHING",
            A,
        )
        .expect("DO NOTHING after abort-restore + rollback-to");
    match r {
        crate::QueryResult::Command { rows_affected, .. } => {
            assert_eq!(rows_affected, 0, "staged key 9 must still be taken")
        }
        other => panic!("unexpected {other:?}"),
    }
    e.explicit_tx_commit(A, None).expect("commit");
    assert_eq!(
        mem_rows(&e, "SELECT id FROM t GROUP BY id HAVING count(*) > 1"),
        Vec::<Vec<Option<String>>>::new(),
        "no duplicate PK after commit (N=1 interleaving)"
    );
}

/// Secondary UNIQUE on a shadow table: delete-then-reinsert of
/// the unique code inside a block, across a savepoint rollback.
#[test]
fn mem_secondary_unique_after_savepoint_rollback() {
    let e = crate::Engine::in_memory();
    e.execute("CREATE TABLE t (id LONG PRIMARY KEY, code LONG, v LONG)")
        .expect("create t");
    e.execute("CREATE UNIQUE INDEX t_code_uq ON t (code)")
        .expect("unique index");
    e.execute("INSERT INTO t VALUES (1, 10, 100), (2, 20, 200)")
        .expect("seed t");
    const A: u64 = 9405;
    e.explicit_tx_begin(A);
    e.execute_in_session("DELETE FROM t WHERE code = 10", A)
        .expect("delete code 10");
    e.explicit_tx_savepoint(A, "sp1").expect("sp1");
    e.execute_in_session("INSERT INTO t VALUES (9, 99, 900)", A)
        .expect("insert code 99");
    e.explicit_tx_rollback_to_savepoint(A, "sp1")
        .expect("rollback to sp1");
    e.execute_in_session("INSERT INTO t VALUES (9, 10, 999)", A)
        .expect("re-insert of staged-deleted code after rollback-to");
    e.explicit_tx_commit(A, None).expect("commit");
    assert_eq!(
        mem_rows(&e, "SELECT id, code, v FROM t ORDER BY id"),
        vec![
            vec![Some("2".into()), Some("20".into()), Some("200".into())],
            vec![Some("9".into()), Some("10".into()), Some("999".into())],
        ],
        "committed contents (N=1 interleaving)"
    );
}

// --- Issue #125: the INSERT half of an in-block keyed upsert
// must roll back with the transaction (disk tables). On
// pristine main these fail: the upsert was diverted to the
// publish-first non-tx path, so accepted inserts applied
// immediately and survived ROLLBACK (N cases asserted below).

fn disk_keyed_engine() -> (tempfile::TempDir, Arc<crate::Engine>) {
    let dir = tempfile::tempdir().expect("dir");
    let engine = Arc::new(crate::Engine::open(dir.path()).expect("disk engine"));
    (dir, engine)
}

#[test]
fn keyed_upsert_insert_half_rolls_back_disk() {
    let (_d, e) = disk_keyed_engine();
    let mut cases = 0usize;
    for (idx, n_ins) in [1usize, 5, 16, 17, 1000].into_iter().enumerate() {
        for do_update in [true, false] {
            let a = 9700 + idx as u64 * 2 + u64::from(!do_update);
            e.execute("DROP TABLE IF EXISTS t").expect("drop");
            e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
                .expect("create");
            e.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
                .expect("seed");
            let mut vals = String::from("(1, 101), (2, 102), (3, 103)");
            for i in 0..n_ins {
                vals.push_str(&format!(", ({}, {})", 100 + i, i));
            }
            let action = if do_update {
                "DO UPDATE SET v = EXCLUDED.v"
            } else {
                "DO NOTHING"
            };
            e.explicit_tx_begin(a);
            e.execute_in_session(
                &format!("INSERT INTO t VALUES {vals} ON CONFLICT (id) {action}"),
                a,
            )
            .expect("in-block upsert");
            // Read-your-own-writes inside the block.
            let inside = rows_text_in(&e, a, "SELECT id, v FROM t ORDER BY id");
            assert_eq!(inside.len(), 3 + n_ins, "in-block view (N={n_ins})");
            let effects = e.explicit_tx_rollback(a);
            assert!(
                effects.is_empty(),
                "upsert must be fully transactional, no non-tx effects: {effects:?}"
            );
            assert_eq!(
                    select_text(&e, "SELECT id, v FROM t ORDER BY id"),
                    vec![
                        vec![Some("1".into()), Some("10".into())],
                        vec![Some("2".into()), Some("20".into())],
                        vec![Some("3".into()), Some("30".into())],
                    ],
                    "rolled-back upsert must leave only seed rows (n_ins={n_ins}, do_update={do_update}, N=1 case)"
                );
            cases += 1;
        }
    }
    assert_eq!(cases, 10, "N=10 rollback cases examined");
    eprintln!("keyed_upsert_insert_half_rolls_back_disk N={cases}");
}

#[test]
fn keyed_upsert_savepoint_and_error_roll_back_disk() {
    let (_d, e) = disk_keyed_engine();
    e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
        .expect("create");
    e.execute("INSERT INTO t VALUES (1, 10)").expect("seed");
    // Savepoint: the post-savepoint upsert (update + insert)
    // must vanish at ROLLBACK TO SAVEPOINT; the pre-savepoint
    // upsert's insert must survive to COMMIT.
    const A: u64 = 9750;
    e.explicit_tx_begin(A);
    e.execute_in_session(
        "INSERT INTO t VALUES (2, 20) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        A,
    )
    .expect("pre-savepoint upsert");
    e.explicit_tx_savepoint(A, "s1").expect("savepoint");
    e.execute_in_session(
        "INSERT INTO t VALUES (1, 111), (3, 30) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        A,
    )
    .expect("post-savepoint upsert");
    e.explicit_tx_rollback_to_savepoint(A, "s1")
        .expect("rollback to savepoint");
    e.explicit_tx_commit(A, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("10".into())],
            vec![Some("2".into()), Some("20".into())],
        ],
        "savepoint rollback must undo the later upsert entirely (N=1 case)"
    );

    // Statement error mid-transaction, then full rollback.
    const B: u64 = 9751;
    e.explicit_tx_begin(B);
    e.execute_in_session(
        "INSERT INTO t VALUES (1, 111), (4, 40) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        B,
    )
    .expect("upsert before error");
    let dup = e.execute_in_session("INSERT INTO t VALUES (1, 999)", B);
    assert!(dup.is_err(), "duplicate plain insert must fail: {dup:?}");
    e.explicit_tx_rollback(B);
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("10".into())],
            vec![Some("2".into()), Some("20".into())],
        ],
        "error-then-rollback must leave only committed rows (N=1 case)"
    );
    eprintln!("keyed_upsert_savepoint_and_error_roll_back_disk N=2");
}

#[test]
fn keyed_upsert_commit_control_and_staged_then_upsert_disk() {
    let (_d, e) = disk_keyed_engine();
    e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
        .expect("create");
    e.execute("INSERT INTO t VALUES (1, 10)").expect("seed");
    // COMMIT control: mixed upsert lands both halves.
    const A: u64 = 9760;
    e.explicit_tx_begin(A);
    e.execute_in_session(
        "INSERT INTO t VALUES (1, 111), (2, 20) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        A,
    )
    .expect("upsert");
    e.explicit_tx_commit(A, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("111".into())],
            vec![Some("2".into()), Some("20".into())],
        ],
        "commit control (N=1 case)"
    );
    // A row staged by a plain INSERT earlier in the same block
    // is a conflict for a later upsert: DO UPDATE rewrites it.
    const B: u64 = 9761;
    e.explicit_tx_begin(B);
    e.execute_in_session("INSERT INTO t VALUES (5, 50)", B)
        .expect("stage 5");
    e.execute_in_session(
        "INSERT INTO t VALUES (5, 55), (6, 60) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        B,
    )
    .expect("upsert of staged row");
    e.explicit_tx_commit(B, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("111".into())],
            vec![Some("2".into()), Some("20".into())],
            vec![Some("5".into()), Some("55".into())],
            vec![Some("6".into()), Some("60".into())],
        ],
        "staged-then-upsert commit (N=1 case)"
    );
    // Same shape rolled back: neither staged row survives.
    const C: u64 = 9762;
    e.explicit_tx_begin(C);
    e.execute_in_session("INSERT INTO t VALUES (7, 70)", C)
        .expect("stage 7");
    e.execute_in_session(
        "INSERT INTO t VALUES (7, 77), (8, 80) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        C,
    )
    .expect("upsert of staged row");
    e.explicit_tx_rollback(C);
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("111".into())],
            vec![Some("2".into()), Some("20".into())],
            vec![Some("5".into()), Some("55".into())],
            vec![Some("6".into()), Some("60".into())],
        ],
        "staged-then-upsert rollback (N=1 case)"
    );
    eprintln!("keyed_upsert_commit_control_and_staged_then_upsert_disk N=3");
}

#[test]
fn keyed_upsert_in_tx_single_key_avoids_full_scan_disk() {
    let (_d, e) = disk_keyed_engine();
    e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
        .expect("create");
    const N: u64 = 200_000;
    let mut start = 1u64;
    while start <= N {
        let end = (start + 9_999).min(N);
        let mut vals = String::new();
        for i in start..=end {
            if i > start {
                vals.push_str(", ");
            }
            vals.push_str(&format!("({i}, {i})"));
        }
        e.execute(&format!("INSERT INTO t VALUES {vals}"))
            .expect("seed batch");
        start = end + 1;
    }
    // Warm-up: one in-block upsert commits, proving the shape.
    const A: u64 = 9780;
    e.explicit_tx_begin(A);
    e.execute_in_session(
        "INSERT INTO t VALUES (100000, 999) ON CONFLICT (id) \
             DO UPDATE SET v = EXCLUDED.v",
        A,
    )
    .expect("warm upsert");
    e.explicit_tx_commit(A, None).expect("warm commit");
    assert_eq!(
        select_text(&e, "SELECT v FROM t WHERE id = 100000"),
        vec![vec![Some("999".into())]],
        "warm-up upsert landed (N=1 case)"
    );
    // Deterministic path proof (same pattern as #242): count
    // scan classifications on this thread instead of asserting
    // a wall-clock bound, which a loaded host breaks (observed
    // in-block bests of 100-636 ms under 6-way parallel load
    // while the classification path was still the fast one).
    let mut reps = 0usize;
    for rep in 0..5u64 {
        let s = 9781 + rep;
        e.explicit_tx_begin(s);
        let scans_before = crate::sql::exec::upsert_scan_path_count_for_test();
        e.execute_in_session(
            "INSERT INTO t VALUES (100000, 1000) ON CONFLICT (id) \
                 DO UPDATE SET v = EXCLUDED.v",
            s,
        )
        .expect("in-block upsert");
        let scans_after = crate::sql::exec::upsert_scan_path_count_for_test();
        e.explicit_tx_rollback(s);
        assert_eq!(
            scans_after,
            scans_before,
            "in-block single-key upsert rep {rep} on a {N}-row keyed table \
                 took the scan-classification path; it must keep the pk-index \
                 path (delta={})",
            scans_after - scans_before
        );
        reps += 1;
    }
    assert_eq!(reps, 5, "N=5 in-block reps examined");
    // Control proving the counter discriminates: deleting the
    // proposed key itself in-block forces exactly one scan.
    let c = 9786u64;
    e.explicit_tx_begin(c);
    e.execute_in_session("DELETE FROM t WHERE id = 100000", c)
        .expect("control delete-same");
    let scans_before = crate::sql::exec::upsert_scan_path_count_for_test();
    e.execute_in_session(
        "INSERT INTO t VALUES (100000, 3000) ON CONFLICT (id) \
             DO UPDATE SET v = EXCLUDED.v",
        c,
    )
    .expect("control upsert after delete-same");
    let scans_after = crate::sql::exec::upsert_scan_path_count_for_test();
    e.explicit_tx_rollback(c);
    assert_eq!(
        scans_after,
        scans_before + 1,
        "same-key control must scan exactly once (delta={})",
        scans_after - scans_before
    );
    // Autocommit single-key upserts on the same table: also
    // zero scans, and they land.
    let scans_before = crate::sql::exec::upsert_scan_path_count_for_test();
    for _ in 0..3 {
        e.execute(
            "INSERT INTO t VALUES (100000, 1001) ON CONFLICT (id) \
                 DO UPDATE SET v = EXCLUDED.v",
        )
        .expect("autocommit upsert");
    }
    let scans_after = crate::sql::exec::upsert_scan_path_count_for_test();
    assert_eq!(
        scans_after,
        scans_before,
        "autocommit single-key upserts took the scan path (delta={})",
        scans_after - scans_before
    );
    assert_eq!(
        select_text(&e, "SELECT v FROM t WHERE id = 100000"),
        vec![vec![Some("1001".into())]],
        "autocommit upserts landed; rolled-back reps left no trace (N=1 case)"
    );
    eprintln!("keyed_upsert_in_tx_single_key_avoids_full_scan_disk N={N} reps={reps} cases=2");
}

#[test]
fn keyed_upsert_after_delete_update_other_and_same_key_disk() {
    fn exp(rows: &[(i64, i64)]) -> Vec<Vec<Option<String>>> {
        rows.iter()
            .map(|(a, b)| vec![Some(a.to_string()), Some(b.to_string())])
            .collect()
    }
    let (_d, e) = disk_keyed_engine();
    let mut cases = 0usize;
    let seed = |e: &crate::Engine| {
        e.execute("DROP TABLE IF EXISTS t").expect("drop");
        e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
            .expect("create");
        e.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40)")
            .expect("seed");
    };
    // DELETE of another key, then DO UPDATE upsert of a live key.
    seed(&e);
    e.explicit_tx_begin(9790);
    e.execute_in_session("DELETE FROM t WHERE id = 2", 9790)
        .expect("delete other");
    e.execute_in_session(
        "INSERT INTO t VALUES (1, 111) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        9790,
    )
    .expect("upsert after delete-other");
    e.explicit_tx_commit(9790, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        exp(&[(1, 111), (3, 30), (4, 40)]),
        "delete-other then upsert (N=1 case)"
    );
    cases += 1;
    // DELETE of the SAME key, then DO UPDATE: the row is a fresh
    // insert, not an update of the tombstoned row.
    seed(&e);
    e.explicit_tx_begin(9791);
    e.execute_in_session("DELETE FROM t WHERE id = 3", 9791)
        .expect("delete same");
    e.execute_in_session(
        "INSERT INTO t VALUES (3, 333) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        9791,
    )
    .expect("upsert after delete-same");
    assert_eq!(
        rows_text_in(&e, 9791, "SELECT id, v FROM t ORDER BY id"),
        exp(&[(1, 10), (2, 20), (3, 333), (4, 40)]),
        "delete-same then upsert inside view (N=1 case)"
    );
    e.explicit_tx_rollback(9791);
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        exp(&[(1, 10), (2, 20), (3, 30), (4, 40)]),
        "delete-same then upsert rolled back (N=1 case)"
    );
    cases += 1;
    // DELETE of the same key, then DO NOTHING: must INSERT, not skip.
    seed(&e);
    e.explicit_tx_begin(9792);
    e.execute_in_session("DELETE FROM t WHERE id = 3", 9792)
        .expect("delete same");
    e.execute_in_session(
        "INSERT INTO t VALUES (3, 333) ON CONFLICT (id) DO NOTHING",
        9792,
    )
    .expect("do-nothing upsert after delete-same");
    e.explicit_tx_commit(9792, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        exp(&[(1, 10), (2, 20), (3, 333), (4, 40)]),
        "delete-same then DO NOTHING must insert (N=1 case)"
    );
    cases += 1;
    // UPDATE of another key, then upsert: the other row's patched
    // value stays visible, the upserted row updates normally.
    seed(&e);
    e.explicit_tx_begin(9793);
    e.execute_in_session("UPDATE t SET v = 2000 WHERE id = 2", 9793)
        .expect("update other");
    e.execute_in_session(
        "INSERT INTO t VALUES (1, 111) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        9793,
    )
    .expect("upsert after update-other");
    e.explicit_tx_commit(9793, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        exp(&[(1, 111), (2, 2000), (3, 30), (4, 40)]),
        "update-other then upsert (N=1 case)"
    );
    cases += 1;
    // UPDATE of the SAME key, then DO UPDATE upsert.
    seed(&e);
    e.explicit_tx_begin(9794);
    e.execute_in_session("UPDATE t SET v = 555 WHERE id = 1", 9794)
        .expect("update same");
    e.execute_in_session(
        "INSERT INTO t VALUES (1, 999) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        9794,
    )
    .expect("upsert after update-same");
    e.explicit_tx_commit(9794, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        exp(&[(1, 999), (2, 20), (3, 30), (4, 40)]),
        "update-same then upsert (N=1 case)"
    );
    cases += 1;
    // UPDATE of the same key, then DO NOTHING: row exists, skip.
    seed(&e);
    e.explicit_tx_begin(9795);
    e.execute_in_session("UPDATE t SET v = 555 WHERE id = 1", 9795)
        .expect("update same");
    e.execute_in_session(
        "INSERT INTO t VALUES (1, 999) ON CONFLICT (id) DO NOTHING",
        9795,
    )
    .expect("do-nothing after update-same");
    e.explicit_tx_commit(9795, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        exp(&[(1, 555), (2, 20), (3, 30), (4, 40)]),
        "update-same then DO NOTHING must skip (N=1 case)"
    );
    cases += 1;
    // ROLLBACK TO SAVEPOINT of the DELETE, then DO NOTHING upsert
    // of that key: the row is back, so the upsert must skip.
    seed(&e);
    e.explicit_tx_begin(9796);
    e.explicit_tx_savepoint(9796, "s1").expect("savepoint");
    e.execute_in_session("DELETE FROM t WHERE id = 1", 9796)
        .expect("delete");
    e.explicit_tx_rollback_to_savepoint(9796, "s1")
        .expect("rollback to savepoint");
    e.execute_in_session(
        "INSERT INTO t VALUES (1, 999) ON CONFLICT (id) DO NOTHING",
        9796,
    )
    .expect("upsert after rollback-to");
    e.explicit_tx_commit(9796, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        exp(&[(1, 10), (2, 20), (3, 30), (4, 40)]),
        "rollback-to-savepoint of delete then DO NOTHING (N=1 case)"
    );
    cases += 1;
    // Nested savepoints: inner rollback restores id=3 only; id=2
    // stays deleted.
    seed(&e);
    e.explicit_tx_begin(9797);
    e.explicit_tx_savepoint(9797, "a").expect("sp a");
    e.execute_in_session("DELETE FROM t WHERE id = 2", 9797)
        .expect("delete 2");
    e.explicit_tx_savepoint(9797, "b").expect("sp b");
    e.execute_in_session("DELETE FROM t WHERE id = 3", 9797)
        .expect("delete 3");
    e.explicit_tx_rollback_to_savepoint(9797, "b")
        .expect("rollback to b");
    e.execute_in_session(
        "INSERT INTO t VALUES (3, 999) ON CONFLICT (id) DO NOTHING",
        9797,
    )
    .expect("do-nothing on restored key");
    e.execute_in_session(
        "INSERT INTO t VALUES (2, 222) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        9797,
    )
    .expect("upsert on still-deleted key");
    e.explicit_tx_commit(9797, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        exp(&[(1, 10), (2, 222), (3, 30), (4, 40)]),
        "nested savepoints then upserts (N=1 case)"
    );
    cases += 1;
    // Batched upsert above the conflict threshold, with an
    // earlier DELETE of another key in the same block.
    e.execute("DROP TABLE IF EXISTS t").expect("drop");
    e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
        .expect("create");
    let mut vals = String::new();
    for i in 1..=40 {
        if i > 1 {
            vals.push_str(", ");
        }
        vals.push_str(&format!("({i}, {})", i * 10));
    }
    e.execute(&format!("INSERT INTO t VALUES {vals}"))
        .expect("seed 40");
    e.explicit_tx_begin(9798);
    e.execute_in_session("DELETE FROM t WHERE id = 40", 9798)
        .expect("delete other");
    let mut up = String::new();
    for i in 1..=17 {
        if i > 1 {
            up.push_str(", ");
        }
        up.push_str(&format!("({i}, {})", 100 + i));
    }
    up.push_str(", (41, 410)");
    e.execute_in_session(
        &format!("INSERT INTO t VALUES {up} ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v"),
        9798,
    )
    .expect("batched upsert after delete-other");
    e.explicit_tx_commit(9798, None).expect("commit");
    let mut want: Vec<(i64, i64)> = (1..=17).map(|i| (i, 100 + i)).collect();
    want.extend((18..=39).map(|i| (i, i * 10)));
    want.push((41, 410));
    assert_eq!(
        select_text(&e, "SELECT id, v FROM t ORDER BY id"),
        exp(&want),
        "batched (>16 conflicts) upsert after delete-other (N=1 case, 40 rows)"
    );
    cases += 1;
    // Composite PK: DELETE of another composite key, then upsert.
    e.execute("CREATE TABLE ct(a LONG, b LONG, v LONG, PRIMARY KEY (a, b))")
        .expect("create ct");
    e.execute("INSERT INTO ct VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)")
        .expect("seed ct");
    e.explicit_tx_begin(9799);
    e.execute_in_session("DELETE FROM ct WHERE a = 2 AND b = 2", 9799)
        .expect("delete other composite");
    e.execute_in_session(
        "INSERT INTO ct VALUES (1, 1, 111), (4, 4, 444) \
             ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
        9799,
    )
    .expect("composite upsert after delete-other");
    e.explicit_tx_commit(9799, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT a, b, v FROM ct ORDER BY a, b"),
        vec![
            vec![Some("1".into()), Some("1".into()), Some("111".into())],
            vec![Some("3".into()), Some("3".into()), Some("30".into())],
            vec![Some("4".into()), Some("4".into()), Some("444".into())],
        ],
        "composite delete-other then upsert (N=1 case)"
    );
    cases += 1;
    // SYMBOL primary key: dirty-key derivation must resolve the
    // stored symbol at the deleted position.
    e.execute("CREATE TABLE symt(k SYMBOL PRIMARY KEY, v LONG)")
        .expect("create symt");
    e.execute("INSERT INTO symt VALUES ('a', 10), ('b', 20), ('c', 30)")
        .expect("seed symt");
    e.explicit_tx_begin(9800);
    e.execute_in_session("DELETE FROM symt WHERE k = 'b'", 9800)
        .expect("delete other symbol");
    e.execute_in_session(
        "INSERT INTO symt VALUES ('a', 111), ('d', 444) \
             ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v",
        9800,
    )
    .expect("symbol upsert after delete-other");
    e.explicit_tx_commit(9800, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT k, v FROM symt ORDER BY k"),
        vec![
            vec![Some("a".into()), Some("111".into())],
            vec![Some("c".into()), Some("30".into())],
            vec![Some("d".into()), Some("444".into())],
        ],
        "symbol-pk delete-other then upsert (N=1 case)"
    );
    cases += 1;
    // TIMESTAMPTZ primary key: the stored dirty key is re-tagged
    // by slice decoding, the proposed key is a plain timestamp;
    // the gate must still recognise a same-key DELETE (else the
    // fast path tries to update the tombstoned row).
    e.execute("CREATE TABLE tzt(ts TIMESTAMPTZ PRIMARY KEY, v LONG)")
        .expect("create tzt");
    e.execute(
        "INSERT INTO tzt VALUES (TIMESTAMPTZ '2024-01-01 00:00:00+00', 10), \
             (TIMESTAMPTZ '2024-02-02 01:02:03+00', 20)",
    )
    .expect("seed tzt");
    e.explicit_tx_begin(9805);
    e.execute_in_session("DELETE FROM tzt WHERE v = 10", 9805)
        .expect("delete same-key tz row");
    e.execute_in_session(
        "INSERT INTO tzt VALUES (TIMESTAMPTZ '2024-01-01 00:00:00+00', 777) \
             ON CONFLICT (ts) DO UPDATE SET v = EXCLUDED.v RETURNING v",
        9805,
    )
    .expect("tzpk upsert after delete-same");
    e.explicit_tx_commit(9805, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT v FROM tzt ORDER BY v"),
        vec![vec![Some("20".into())], vec![Some("777".into())],],
        "timestamptz-pk delete-same then upsert must insert (N=1 case)"
    );
    cases += 1;
    // DATE primary key: same re-tagging hazard.
    e.execute("CREATE TABLE dt(d DATE PRIMARY KEY, v LONG)")
        .expect("create dt");
    e.execute("INSERT INTO dt VALUES (DATE '2024-01-01', 10), (DATE '2024-02-02', 20)")
        .expect("seed dt");
    e.explicit_tx_begin(9806);
    e.execute_in_session("DELETE FROM dt WHERE v = 10", 9806)
        .expect("delete same-key date row");
    e.execute_in_session(
        "INSERT INTO dt VALUES (DATE '2024-01-01', 777) \
             ON CONFLICT (d) DO UPDATE SET v = EXCLUDED.v",
        9806,
    )
    .expect("date-pk upsert after delete-same");
    e.explicit_tx_commit(9806, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT v FROM dt ORDER BY v"),
        vec![vec![Some("20".into())], vec![Some("777".into())],],
        "date-pk delete-same then upsert must insert (N=1 case)"
    );
    cases += 1;
    // Secondary UNIQUE arbiter: scan shape regardless of the
    // overlay, result must stay correct after a DELETE.
    e.execute("CREATE TABLE st(id LONG PRIMARY KEY, code LONG, v LONG)")
        .expect("create st");
    e.execute("CREATE UNIQUE INDEX st_code_uq ON st (code)")
        .expect("unique index");
    e.execute("INSERT INTO st VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)")
        .expect("seed st");
    e.explicit_tx_begin(9801);
    e.execute_in_session("DELETE FROM st WHERE code = 20", 9801)
        .expect("delete other secondary");
    e.execute_in_session(
        "INSERT INTO st VALUES (9, 10, 999) \
             ON CONFLICT (code) DO UPDATE SET v = EXCLUDED.v",
        9801,
    )
    .expect("secondary upsert after delete");
    e.explicit_tx_commit(9801, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT id, code, v FROM st ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("10".into()), Some("999".into())],
            vec![Some("3".into()), Some("30".into()), Some("300".into())],
        ],
        "secondary-arbiter delete then upsert (N=1 case)"
    );
    cases += 1;
    // Dirty-set overflow: more deleted positions than the bound
    // must fall back to scan classification and stay correct;
    // a small delete under the bound stays on the fast path.
    e.execute("CREATE TABLE big(id LONG PRIMARY KEY, v LONG)")
        .expect("create big");
    let mut start = 1i64;
    while start <= 9000 {
        let end = (start + 999).min(9000);
        let mut v = String::new();
        for i in start..=end {
            if i > start {
                v.push_str(", ");
            }
            v.push_str(&format!("({i}, {i})"));
        }
        e.execute(&format!("INSERT INTO big VALUES {v}"))
            .expect("seed big");
        start = end + 1;
    }
    e.explicit_tx_begin(9802);
    e.execute_in_session("DELETE FROM big WHERE id < 9000", 9802)
        .expect("mass delete overflows the dirty bound");
    e.execute_in_session(
        "INSERT INTO big VALUES (9000, 9999) \
             ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        9802,
    )
    .expect("upsert after overflowing delete");
    e.explicit_tx_commit(9802, None).expect("commit");
    assert_eq!(
        select_text(&e, "SELECT id, v FROM big"),
        vec![vec![Some("9000".into()), Some("9999".into())]],
        "dirty-overflow fallback then upsert (N=1 case, 8999 deleted)"
    );
    cases += 1;
    assert_eq!(cases, 15, "N=15 dirty-overlay upsert cases examined");
    eprintln!("keyed_upsert_after_delete_update_other_and_same_key_disk N={cases}");
}

#[test]
fn keyed_upsert_after_other_key_delete_avoids_full_scan_disk() {
    let (_d, e) = disk_keyed_engine();
    e.execute("CREATE TABLE t(id LONG PRIMARY KEY, v LONG)")
        .expect("create");
    const N: u64 = 200_000;
    let mut start = 1u64;
    while start <= N {
        let end = (start + 9_999).min(N);
        let mut vals = String::new();
        for i in start..=end {
            if i > start {
                vals.push_str(", ");
            }
            vals.push_str(&format!("({i}, {i})"));
        }
        e.execute(&format!("INSERT INTO t VALUES {vals}"))
            .expect("seed batch");
        start = end + 1;
    }
    // Warm-up in-block upsert commits, proving the shape.
    const W: u64 = 9810;
    e.explicit_tx_begin(W);
    e.execute_in_session(
        "INSERT INTO t VALUES (100000, 999) ON CONFLICT (id) \
             DO UPDATE SET v = EXCLUDED.v",
        W,
    )
    .expect("warm upsert");
    e.explicit_tx_commit(W, None).expect("warm commit");
    assert_eq!(
        select_text(&e, "SELECT v FROM t WHERE id = 100000"),
        vec![vec![Some("999".into())]],
        "warm-up upsert landed (N=1 case)"
    );
    // Deterministic path proof (#242): the old version asserted
    // a wall-clock bound (best of 5 blocks < 100 ms), which a
    // loaded host breaks regardless of the path taken. Instead,
    // count scan classifications on this thread
    // (`upsert_scan_path_count_for_test`): DELETE of another key
    // must add ZERO scans (pk-index path kept), and the same-key
    // DELETE control must add exactly one (scan path) — the
    // control proves the counter discriminates and the gate
    // still scans when the dirty key is the proposed key.
    let mut cases = 0usize;
    // Case A: deleted key differs from the proposed key.
    let a = 9811u64;
    e.explicit_tx_begin(a);
    e.execute_in_session("DELETE FROM t WHERE id = 7", a)
        .expect("delete-other");
    let scans_before = crate::sql::exec::upsert_scan_path_count_for_test();
    e.execute_in_session(
        "INSERT INTO t VALUES (100000, 1000) ON CONFLICT (id) \
             DO UPDATE SET v = EXCLUDED.v",
        a,
    )
    .expect("upsert after delete-other");
    let scans_after = crate::sql::exec::upsert_scan_path_count_for_test();
    assert_eq!(
        select_text(&e, "SELECT v FROM t WHERE id = 100000"),
        vec![vec![Some("999".into())]],
        "other session must not see the staged upsert (N=1 case)"
    );
    assert_eq!(
        scans_after,
        scans_before,
        "DELETE(other key) + single-key upsert on a {N}-row keyed table \
             took the scan-classification path ({} scan(s)); the dirty-key \
             gate must keep the pk-index path when the deleted key differs",
        scans_after - scans_before
    );
    cases += 1;
    e.explicit_tx_rollback(a);
    assert_eq!(
        select_text(&e, "SELECT v FROM t WHERE id = 100000"),
        vec![vec![Some("999".into())]],
        "rollback restored the pre-block value (N=1 case)"
    );
    assert_eq!(
        select_text(&e, "SELECT v FROM t WHERE id = 7"),
        vec![vec![Some("7".into())]],
        "rollback restored the deleted other key (N=1 case)"
    );
    // Case B (control): deleted key IS the proposed key.
    let b = 9812u64;
    e.explicit_tx_begin(b);
    e.execute_in_session("DELETE FROM t WHERE id = 100000", b)
        .expect("delete-same");
    let scans_before = crate::sql::exec::upsert_scan_path_count_for_test();
    e.execute_in_session(
        "INSERT INTO t VALUES (100000, 2000) ON CONFLICT (id) \
             DO UPDATE SET v = EXCLUDED.v",
        b,
    )
    .expect("upsert after delete-same");
    e.explicit_tx_rollback(b);
    let scans_after = crate::sql::exec::upsert_scan_path_count_for_test();
    assert_eq!(
        scans_after,
        scans_before + 1,
        "DELETE(same key) + upsert must take the scan path exactly once \
             (control proving the counter discriminates); delta={}",
        scans_after - scans_before
    );
    cases += 1;
    assert_eq!(
        select_text(&e, "SELECT v FROM t WHERE id = 100000"),
        vec![vec![Some("999".into())]],
        "same-key control rolled back (N=1 case)"
    );
    eprintln!("keyed_upsert_after_other_key_delete_avoids_full_scan_disk N={N} cases={cases}");
}

#[test]
fn composite_and_secondary_upsert_rollback_disk() {
    let (_d, e) = disk_keyed_engine();
    // Composite PRIMARY KEY.
    e.execute("CREATE TABLE ct(a LONG, b LONG, v LONG, PRIMARY KEY (a, b))")
        .expect("create ct");
    e.execute("INSERT INTO ct VALUES (1, 1, 10), (2, 2, 20)")
        .expect("seed ct");
    const A: u64 = 9770;
    e.explicit_tx_begin(A);
    e.execute_in_session(
        "INSERT INTO ct VALUES (1, 1, 111), (3, 3, 33) \
             ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
        A,
    )
    .expect("composite upsert");
    e.explicit_tx_rollback(A);
    assert_eq!(
        select_text(&e, "SELECT a, b, v FROM ct ORDER BY a, b"),
        vec![
            vec![Some("1".into()), Some("1".into()), Some("10".into())],
            vec![Some("2".into()), Some("2".into()), Some("20".into())],
        ],
        "composite-pk rollback (N=1 case)"
    );
    // Secondary UNIQUE arbiter on a keyed table.
    e.execute("CREATE TABLE st(id LONG PRIMARY KEY, code LONG, v LONG)")
        .expect("create st");
    e.execute("CREATE UNIQUE INDEX st_code_uq ON st (code)")
        .expect("unique index");
    e.execute("INSERT INTO st VALUES (1, 10, 100), (2, 20, 200)")
        .expect("seed st");
    const B: u64 = 9771;
    e.explicit_tx_begin(B);
    e.execute_in_session(
        "INSERT INTO st VALUES (9, 10, 999), (3, 30, 300) \
             ON CONFLICT (code) DO UPDATE SET v = EXCLUDED.v",
        B,
    )
    .expect("secondary-arbiter upsert");
    e.explicit_tx_rollback(B);
    assert_eq!(
        select_text(&e, "SELECT id, code, v FROM st ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("10".into()), Some("100".into())],
            vec![Some("2".into()), Some("20".into()), Some("200".into())],
        ],
        "secondary-arbiter rollback (N=1 case)"
    );
    eprintln!("composite_and_secondary_upsert_rollback_disk N=2");
}

/// #382: COMMIT publishes through its own apply arm, under
/// `repl_write_lock`, with two directory syncs per partition. Serially
/// that is 24 slow syncs here; side by side it is about 2.
#[cfg(feature = "server")]
#[test]
fn multi_partition_commit_does_not_sync_serially_382() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config = crate::ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(crate::repl::state::Role::Leader),
        ack_mode: crate::AckMode::Local,
        ..Default::default()
    };
    let state = crate::ReplState::new(dir.path().to_path_buf(), config).expect("state");
    let options = crate::EngineOptions {
        replication: Some(state),
        ..Default::default()
    };
    let engine = crate::Engine::open_with_options(dir.path(), options).expect("engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, px LONG)")
        .expect("create");
    let rows: Vec<String> = (1..=6)
        .flat_map(|d| (0..10).map(move |i| format!("('2026-12-0{d} 10:00:0{i}', {i})")))
        .collect();
    engine
        .execute(&format!("INSERT INTO t VALUES {}", rows.join(", ")))
        .expect("seed");
    let sid = 382;
    engine.explicit_tx_begin(sid);
    engine
        .execute_in_session("DELETE FROM t WHERE px = 3", sid)
        .expect("delete");
    engine
        .execute_in_session("UPDATE t SET px = 100 WHERE px = 4", sid)
        .expect("update");
    // #564: overlap evidence instead of a wall-clock bound. Why-
    // line: before = commit elapsed < 2500 ms; after = max
    // concurrent sync-entry intervals >= 3, because on a loaded
    // host real fsyncs stretch a perfectly parallel commit past
    // any fixed bound (recorded 10.516 s failures on both trees),
    // while serial syncs can never overlap.
    crate::set_slow_fsync_ms(300);
    crate::set_sync_interval_recording(true);
    let _ = crate::take_sync_intervals();
    let committed = engine.explicit_tx_commit(sid, None);
    let commit_intervals = crate::take_sync_intervals();
    crate::set_sync_interval_recording(false);
    crate::set_slow_fsync_ms(0);
    committed.expect("commit");
    let commit_overlap = crate::max_concurrent_sync_intervals(&commit_intervals);
    eprintln!(
        "multi_partition_commit_does_not_sync_serially_382 N={} \
         commit_overlap={} (serial syncs overlap=1)",
        commit_intervals.len(),
        commit_overlap
    );
    assert!(
        commit_overlap >= 3,
        "COMMIT over 6 partitions never synced side by side: max \
         concurrent sync entries {commit_overlap} from {} intervals \
         (serial would be 1)",
        commit_intervals.len()
    );
    assert_eq!(count(&engine, "t"), 54);
}
