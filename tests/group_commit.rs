//! Group-commit (pipelined manual/standalone INSERT) tests —
//! the group-commit design notes
//!
//! Concurrent small INSERTs share fsync waves instead of
//! serialising on `repl_write_lock`: reservation order equals WAL
//! order (submit lock), apply is WAL-ordered (turn wait), and every
//! non-INSERT writer takes the pipeline barrier before its serial
//! section. Failure semantics are the decided PostgreSQL-style
//! ones: preflight/clean-append failures rewind and stay retryable;
//! any failure after logging poisons the node and reports
//! `OutcomeUnknown` for the whole wave, with the records retained
//! for restart replay.

use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, Error, QueryResult, ReplConfig, ReplState, Value};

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
        ..Default::default()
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

fn is_outcome_unknown(e: &Error) -> bool {
    matches!(e, Error::OutcomeUnknown(_))
}

fn is_poisoned_refusal(e: &Error) -> bool {
    match e {
        Error::OutcomeUnknown(m) | Error::ReadOnlyReplica(m) => m.contains("poisoned"),
        _ => false,
    }
}

/// Many concurrent 1-row INSERTs: every statement succeeds, the
/// final count is exact, `applied_seq` reaches the WAL tail, and a
/// restart sees exactly the same rows (nothing lost, nothing
/// duplicated by replay).
#[test]
fn concurrent_inserts_exact_count_and_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let threads = 8;
    let per_thread = 25;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-conc");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        let mut handles = Vec::new();
        for id in 0..threads {
            let engine = Arc::clone(&engine);
            handles.push(std::thread::spawn(move || {
                for i in 0..per_thread {
                    let px = (id * 1000 + i) as f64;
                    engine
                        .execute(&format!(
                            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'S{id}', {px})"
                        ))
                        .expect("concurrent insert must succeed");
                }
            }));
        }
        for h in handles {
            h.join().expect("worker panicked");
        }
        assert_eq!(
            count(&engine, "t"),
            (threads * per_thread) as i64,
            "every concurrent insert must land exactly once"
        );
        assert_eq!(
            state.applied_seq(),
            state.wal().expect("wal").last_seq(),
            "all pipelined records applied"
        );
        assert!(state.apply_poison().is_none(), "happy path must not poison");
    }
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-conc");
    assert_eq!(count(&engine2, "t"), (threads * per_thread) as i64);
    assert_eq!(
        state2.applied_seq(),
        state2.wal().expect("wal").last_seq(),
        "replay is a no-op over fully applied pipelined records"
    );
}

/// Leader/follower byte identity with two symbol columns: records
/// carry symbol strings, dictionary ids are assigned by apply, so
/// WAL-ordered pipelined apply must produce identical symbol
/// column bytes on a follower that applies the same records.
#[test]
fn concurrent_inserts_match_follower_apply_order_two_symbol_columns() {
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader-fol");
    leader
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, sym2 SYMBOL, px DOUBLE)")
        .expect("create");
    let mut handles = Vec::new();
    for id in 0..6 {
        let leader = Arc::clone(&leader);
        handles.push(std::thread::spawn(move || {
            for i in 0..15 {
                let px = (id * 100 + i) as f64;
                // New symbols in BOTH symbol columns, raced across threads.
                let sym2 = format!("B{}", i % 5);
                leader
                    .execute(&format!(
                        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A{id}_{i}', '{sym2}', {px})"
                    ))
                    .expect("concurrent insert");
            }
        }));
    }
    for h in handles {
        h.join().expect("worker panicked");
    }
    let last = lstate.wal().expect("wal").last_seq();
    assert_eq!(count(&leader, "t"), 90);

    let (follower, _fstate) = repl_engine(rdir.path(), Role::Replica, "replica-fol");
    let wal = lstate.wal().expect("wal");
    for seq in 1..=last {
        let rec = wal
            .read_at(seq)
            .expect("read record")
            .expect("record present");
        follower.apply_log_record(&rec).expect("follower apply");
    }
    assert_eq!(count(&follower, "t"), 90);

    // Identical query results ordered by the unique px.
    let rows = |e: &Engine| match e.execute("SELECT sym, sym2 FROM t ORDER BY px") {
        Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(rows(&leader), rows(&follower));

    // Byte-identical column files (the symbol columns store the
    // dictionary ids, so byte equality pins first-seen order).
    let col = |root: &std::path::Path, name: &str| {
        let path = root.join("2026.12.11").join("t").join(name);
        std::fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
    };
    for name in ["ts", "sym", "sym2", "px"] {
        assert_eq!(
            col(ldir.path(), name),
            col(rdir.path(), name),
            "column file {name} must be byte-identical leader/follower"
        );
    }
}

/// Concurrent fsync fault: the whole wave reports OutcomeUnknown
/// (statements that had not submitted yet are cleanly refused as
/// poisoned — they were never logged), nothing succeeds, the node
/// is poisoned, and after a restart exactly the retained records
/// (one per logged statement) appear — the reconciliation the
/// OutcomeUnknown contract promises.
#[test]
fn concurrent_fsync_fault_group_outcome_unknown_and_restart_reconciles() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let wal_before;
    let wal_after;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-fsync-wave");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'SEED', 0.0)")
            .expect("seed");
        let wal = state.wal().expect("wal");
        wal_before = wal.last_seq();
        wal.set_fault_fsync(true);
        let mut handles = Vec::new();
        for id in 0..8 {
            let engine = Arc::clone(&engine);
            handles.push(std::thread::spawn(move || {
                let mut unknown = 0;
                let mut refused = 0;
                for i in 0..3 {
                    let px = (id * 10 + i) as f64;
                    let res = engine.execute(&format!(
                        "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'X{id}', {px})"
                    ));
                    match res {
                        Ok(_) => panic!("no insert may succeed under a dead fsync"),
                        Err(ref e) if is_outcome_unknown(e) => unknown += 1,
                        Err(ref e) if is_poisoned_refusal(e) => refused += 1,
                        Err(e) => panic!("unexpected error class: {e:?}"),
                    }
                }
                (unknown, refused)
            }));
        }
        let mut unknowns = 0;
        for h in handles {
            let (u, _) = h.join().expect("worker panicked");
            unknowns += u;
        }
        assert!(
            unknowns >= 1,
            "at least one statement must report OutcomeUnknown"
        );
        assert!(
            state.apply_poison().is_some(),
            "fsync wave failure must poison"
        );
        wal_after = wal.last_seq();
        assert!(wal_after > wal_before, "failed wave records are retained");
        assert_eq!(count(&engine, "t"), 1, "nothing from the wave is visible");
        wal.set_fault_fsync(false);
    }
    // Restart: replay applies exactly the retained records.
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-fsync-wave");
    assert_eq!(state2.applied_seq(), wal_after);
    assert_eq!(
        count(&engine2, "t"),
        1 + (wal_after - wal_before) as i64,
        "seed + one row per retained (logged but unacked) record"
    );
}

/// Concurrent mid-apply fault (thread-local hook armed per worker):
/// the earliest applier fails, poisons the node, and every other
/// in-flight statement reports OutcomeUnknown at its turn wait.
/// Restart reconciles exactly the retained records.
#[test]
fn concurrent_apply_fault_group_outcome_unknown_and_restart_reconciles() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let wal_before;
    let wal_after;
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-apply-wave");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'SEED', 0.0)")
            .expect("seed");
        wal_before = state.wal().expect("wal").last_seq();
        let mut handles = Vec::new();
        for id in 0..6 {
            let engine = Arc::clone(&engine);
            handles.push(std::thread::spawn(move || {
                let mut unknown = 0;
                for i in 0..2 {
                    // Fail this thread's first column write (its apply).
                    esuyo_tsdb::set_column_write_fault(0);
                    let px = (id * 10 + i) as f64;
                    let res = engine.execute(&format!(
                        "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'Y{id}', {px})"
                    ));
                    esuyo_tsdb::set_column_write_fault(-1);
                    match res {
                        Ok(_) => panic!("no insert may succeed while its apply fails"),
                        Err(ref e) if is_outcome_unknown(e) => unknown += 1,
                        Err(ref e) if is_poisoned_refusal(e) => {}
                        Err(e) => panic!("unexpected error class: {e:?}"),
                    }
                }
                unknown
            }));
        }
        let mut unknowns = 0;
        for h in handles {
            unknowns += h.join().expect("worker panicked");
        }
        assert!(
            unknowns >= 1,
            "at least one statement must report OutcomeUnknown"
        );
        assert!(
            state.apply_poison().is_some(),
            "apply wave failure must poison"
        );
        wal_after = state.wal().expect("wal").last_seq();
        assert!(wal_after > wal_before, "failed wave records are retained");
        assert_eq!(count(&engine, "t"), 1, "nothing from the wave is visible");
    }
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-apply-wave");
    assert_eq!(state2.applied_seq(), wal_after);
    assert_eq!(
        count(&engine2, "t"),
        1 + (wal_after - wal_before) as i64,
        "seed + one row per retained record after replay"
    );
}

/// Preflight failure (unopenable new partition) is deterministic and
/// caught before logging: the reservation rewinds, the WAL does not
/// advance, the node is NOT poisoned, and both a retry on the
/// original partition and the fixed two-partition statement land
/// whole (a missing rewind would leave a positional gap -> LogGap).
#[cfg(unix)]
#[test]
fn preflight_failure_rewinds_reservation_then_retry_succeeds() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-rewind");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'SEED', 0.0)")
            .expect("seed");
        let wal_last = state.wal().expect("wal").last_seq();

        let part = root.join("2026.12.12").join("t");
        std::fs::create_dir_all(&part).expect("mkdir partition");
        std::fs::write(part.join(".schema"), "ts:timestamp\nsym:symbol\npx:float\n")
            .expect("write schema");
        std::fs::set_permissions(&part, std::fs::Permissions::from_mode(0o555))
            .expect("chmod read-only");
        let res = engine.execute(
            "INSERT INTO t VALUES \
             ('2026-12-11 12:00:00', 'MSFT', 2.0), \
             ('2026-12-12 12:00:00', 'NVDA', 3.0)",
        );
        let _ = std::fs::set_permissions(&part, std::fs::Permissions::from_mode(0o755));
        let err = res.expect_err("statement touching an unopenable partition must fail");
        assert!(
            !is_outcome_unknown(&err),
            "preflight failures stay clean/retryable, got {err:?}"
        );
        assert_eq!(
            state.wal().expect("wal").last_seq(),
            wal_last,
            "must not log"
        );
        assert!(
            state.apply_poison().is_none(),
            "preflight failure must not poison"
        );
        assert_eq!(count(&engine, "t"), 1);

        // Reservation rewound: inserting on the original partition
        // reuses start_row 1 instead of leaving a gap at 1.
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 13:00:00', 'MSFT', 2.0)")
            .expect("insert after rewind must succeed");
        assert_eq!(count(&engine, "t"), 2);

        // And the original two-partition statement now lands whole.
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 12:00:00', 'MSFT', 2.0), \
                 ('2026-12-12 12:00:00', 'NVDA', 3.0)",
            )
            .expect("retry after partition fixed");
        assert_eq!(count(&engine, "t"), 4);
    }
    let (engine2, _state2) = repl_engine(&root, Role::Leader, "leader-rewind");
    assert_eq!(count(&engine2, "t"), 4);
}

/// Barrier vs SEAL: inserts (to another date) racing a SEAL all
/// succeed exactly once; the seal applies after the drained
/// in-flight appends, never in between their reserve and apply.
#[test]
fn insert_vs_seal_barrier_completes_exactly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = repl_engine(&root, Role::Leader, "leader-sealbar");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'SEED', 0.0)")
        .expect("seed");
    let mut handles = Vec::new();
    for id in 0..4 {
        let engine = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            for i in 0..10 {
                let px = (id * 100 + i) as f64;
                engine
                    .execute(&format!(
                        "INSERT INTO t VALUES ('2026-12-12 10:00:00', 'S{id}', {px})"
                    ))
                    .expect("insert racing seal must succeed");
            }
        }));
    }
    let sealed = engine
        .execute("SEAL TABLE t FOR DATE '2026-12-11'")
        .expect("seal racing inserts");
    match sealed {
        QueryResult::Command { rows_affected, .. } => assert_eq!(rows_affected, 1),
        other => panic!("unexpected seal result {other:?}"),
    }
    for h in handles {
        h.join().expect("worker panicked");
    }
    assert_eq!(count(&engine, "t"), 41, "seed + 40 inserts, seal lost none");
    assert!(state.apply_poison().is_none());
}

/// Barrier vs ALTER: statements built against the old schema either
/// land before the ALTER (drained by the barrier) or fail the
/// fresh-handle recheck with SchemaChanged and retry cleanly. No
/// poison, no deadlock, and successes == rows present.
#[test]
fn insert_vs_alter_barrier_no_poison_exact_success_count() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = repl_engine(&root, Role::Leader, "leader-alterbar");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    let mut handles = Vec::new();
    for id in 0..4 {
        let engine = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            let mut ok = 0u64;
            for i in 0..20 {
                let px = (id * 100 + i) as f64;
                let sql = format!(
                    "INSERT INTO t (ts, sym, px) VALUES ('2026-12-11 10:00:00', 'S{id}', {px})"
                );
                match engine.execute(&sql) {
                    Ok(_) => ok += 1,
                    Err(Error::SchemaChanged(_)) => {
                        // Built against the pre-ALTER handle: retry
                        // the statement against the fresh schema.
                        engine.execute(&sql).expect("retry after SchemaChanged");
                        ok += 1;
                    }
                    Err(e) => panic!("unexpected error racing ALTER: {e:?}"),
                }
            }
            ok
        }));
    }
    std::thread::sleep(std::time::Duration::from_millis(50));
    engine
        .execute("ALTER TABLE t ADD COLUMN score DOUBLE DEFAULT 1.5")
        .expect("alter racing inserts");
    let mut total_ok = 0u64;
    for h in handles {
        total_ok += h.join().expect("worker panicked");
    }
    assert_eq!(total_ok, 80);
    assert_eq!(
        count(&engine, "t"),
        total_ok as i64,
        "rows present == statements that reported success"
    );
    assert!(state.apply_poison().is_none(), "ALTER race must not poison");
}

/// Barrier vs DELETE: inserts with px >= 0 racing a DELETE of the
/// px < 0 seeds land exactly once; the delete commits after the
/// drained appends with positions computed against the applied
/// catalog.
#[test]
fn insert_vs_delete_barrier_exact_count() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = repl_engine(&root, Role::Leader, "leader-delbar");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    let seeds: Vec<String> = (1..=10)
        .map(|i| format!("('2026-12-11 10:00:00', 'SEED', -{i}.0)"))
        .collect();
    engine
        .execute(&format!("INSERT INTO t VALUES {}", seeds.join(",")))
        .expect("seed negatives");
    let mut handles = Vec::new();
    for id in 0..4 {
        let engine = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            for i in 0..15 {
                let px = 1000.0 + (id * 100 + i) as f64;
                engine
                    .execute(&format!(
                        "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'S{id}', {px})"
                    ))
                    .expect("insert racing delete must succeed");
            }
        }));
    }
    engine
        .execute("DELETE FROM t WHERE px < 0")
        .expect("delete racing inserts");
    for h in handles {
        h.join().expect("worker panicked");
    }
    assert_eq!(
        count(&engine, "t"),
        60,
        "all positive inserts survive; all negative seeds deleted"
    );
    assert!(state.apply_poison().is_none());
}

/// Barrier vs COPY commit (the group-commit design notes):
/// inserts racing a streaming COPY on the same date/partition all
/// land exactly once alongside the COPY rows — streaming touches
/// only segment files, and the commit takes the barrier before
/// allocating segment starts.
#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_commit_barrier_vs_concurrent_inserts() {
    use futures::SinkExt;
    use tokio_postgres::{Client, Config, NoTls};

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = repl_engine(&root, Role::Leader, "leader-copybar");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 09:00:00', 'SEED', 0.0)")
        .expect("seed");

    let cfg = esuyo_tsdb::pg::PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: esuyo_tsdb::pg::AuthMode::Trust,
        copy_chunk_rows: 4,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(Arc::clone(&engine), cfg)
        .await
        .expect("start pg");
    let addr = server.local_addr();
    let mut pcfg = Config::new();
    pcfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = pcfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });

    // Concurrent engine-level INSERTs on the same date.
    let mut handles = Vec::new();
    for id in 0..4 {
        let engine = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            for i in 0..10 {
                let px = 500.0 + (id * 100 + i) as f64;
                engine
                    .execute(&format!(
                        "INSERT INTO t VALUES ('2026-12-11 12:00:00', 'I{id}', {px})"
                    ))
                    .expect("insert racing COPY must succeed");
            }
        }));
    }

    // Streaming COPY (40 rows, same date) via the wire protocol.
    let client: Client = client;
    let stmt = client
        .prepare("COPY t FROM STDIN")
        .await
        .expect("prepare copy");
    let sink = client.copy_in(&stmt).await.expect("copy_in");
    tokio::pin!(sink);
    let mut payload = String::new();
    for i in 0..40 {
        payload.push_str(&format!(
            "2026-12-11 13:00:{:02}\tCPY\t{}\n",
            i % 60,
            900.0 + i as f64
        ));
    }
    sink.as_mut()
        .send(bytes::Bytes::from(payload))
        .await
        .expect("copy send");
    sink.as_mut().finish().await.expect("copy finish");

    for h in handles {
        h.join().expect("worker panicked");
    }
    assert_eq!(
        count(&engine, "t"),
        1 + 40 + 40,
        "seed + COPY rows + racing inserts, exactly once each"
    );
    assert!(state.apply_poison().is_none(), "COPY race must not poison");
    drop(server);
}

/// SERIAL defaults materialise `nextval` on the leader before the
/// statement is pipelined; the pending SeqAlloc marks ride in the
/// same WAL record as the rows that consume them. Concurrent
/// pipelined inserts must not duplicate/lose ids or reorder the
/// marks past the rows, across restart as well.
#[test]
fn serial_defaults_mixed_with_pipelined_inserts_unique_after_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let ids = {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-serial");
        engine
            .execute("CREATE TABLE s (ts TIMESTAMP, id SERIAL, sym SYMBOL)")
            .expect("create");
        let mut handles = Vec::new();
        for thread in 0..6 {
            let engine = Arc::clone(&engine);
            handles.push(std::thread::spawn(move || {
                for i in 0..20 {
                    engine
                        .execute(&format!(
                            "INSERT INTO s (ts, sym) VALUES \
                             ('2026-12-11 10:{:02}:00', 'T{thread}')",
                            i % 60
                        ))
                        .expect("serial insert");
                }
            }));
        }
        for h in handles {
            h.join().expect("worker panicked");
        }
        assert_eq!(count(&engine, "s"), 120);
        assert_eq!(state.applied_seq(), state.wal().expect("wal").last_seq());
        assert!(state.apply_poison().is_none());
        match engine.execute("SELECT id FROM s").expect("select ids") {
            QueryResult::Rows(rs) => {
                let mut ids: Vec<i64> = rs
                    .to_text_rows()
                    .into_iter()
                    .map(|row| {
                        row.first()
                            .and_then(|s| s.as_deref())
                            .and_then(|s| s.parse::<i64>().ok())
                            .expect("numeric id")
                    })
                    .collect();
                ids.sort_unstable();
                assert_eq!(ids.len(), 120);
                assert!(ids.windows(2).all(|w| w[0] != w[1]), "ids must be unique");
                ids
            }
            other => panic!("unexpected {other:?}"),
        }
    };
    let (engine2, state2) = repl_engine(&root, Role::Leader, "leader-serial");
    assert_eq!(count(&engine2, "s"), 120);
    assert_eq!(state2.applied_seq(), state2.wal().expect("wal").last_seq());
    match engine2.execute("SELECT id FROM s").expect("select ids") {
        QueryResult::Rows(rs) => {
            let mut after: Vec<i64> = rs
                .to_text_rows()
                .into_iter()
                .map(|row| {
                    row.first()
                        .and_then(|s| s.as_deref())
                        .and_then(|s| s.parse::<i64>().ok())
                        .expect("numeric id")
                })
                .collect();
            after.sort_unstable();
            assert_eq!(after, ids, "restart replay must preserve every id");
        }
        other => panic!("unexpected {other:?}"),
    }
}

fn mem_repl_engine(root: &std::path::Path, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(Role::Leader),
            wal_dir: Some(root.join("wal")),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::in_memory_with_options(EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..Default::default()
    });
    engine.init_replication().expect("init replication");
    (Arc::new(engine), state)
}

/// Mem-table DELETE on the manual WAL must take the pipeline barrier
/// like every other serial writer: it physically shrinks the mem
/// columns on apply (unlike disk DELETE tombstones), so a pipelined
/// INSERT that reserved its `start_row` before the DELETE would
/// otherwise hand out a stale position after it — a spurious
/// LogGap/poison on the next same-date INSERT, and a leader/follower
/// divergence if it lands before an earlier pipelined INSERT applies.
#[test]
fn mem_delete_then_insert_same_date_no_gap() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let (engine, state) = mem_repl_engine(dir.path(), "leader-memdel");
        engine
            .execute("CREATE TABLE m (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO m VALUES \
                 ('2026-12-11 10:00:00', 1), ('2026-12-11 10:00:01', 2), \
                 ('2026-12-11 10:00:02', 3)",
            )
            .expect("seed");
        engine
            .execute("DELETE FROM m WHERE n = 2")
            .expect("mem delete");
        assert_eq!(count(&engine, "m"), 2);
        engine
            .execute("INSERT INTO m VALUES ('2026-12-11 10:00:03', 4)")
            .expect("insert after mem DELETE must not reuse the pre-delete position");
        assert_eq!(count(&engine, "m"), 3);
        assert!(
            state.apply_poison().is_none(),
            "mem DELETE/insert sequence must not poison"
        );
    }
    let (engine2, _state2) = mem_repl_engine(dir.path(), "leader-memdel");
    assert_eq!(count(&engine2, "m"), 3, "restart replays to the same rows");
}

/// Concurrent pipelined INSERTs racing a mem DELETE: every insert
/// succeeds exactly once and only the seeded rows are deleted.
#[test]
fn inserts_vs_mem_delete_barrier_exact_count() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = mem_repl_engine(dir.path(), "leader-memdelrace");
    engine
        .execute("CREATE TABLE m (ts TIMESTAMP, n LONG)")
        .expect("create");
    // Repeat the race: the failure window (an INSERT reserving its
    // start_row after the DELETE marker appended but before the
    // marker's off-lock finish applied the shrink) is timing
    // dependent, so one round occasionally passed with stale
    // pre-shrink reservations. Twelve rounds make a regression
    // practically certain to surface while the fixed code passes
    // deterministically.
    const ROUNDS: i64 = 12;
    for round in 0..ROUNDS {
        engine
            .execute(
                "INSERT INTO m VALUES \
                 ('2026-12-11 10:00:00', -1), ('2026-12-11 10:00:01', -2), \
                 ('2026-12-11 10:00:02', -3)",
            )
            .expect("seed negatives");
        let mut handles = Vec::new();
        for id in 0..4 {
            let engine = Arc::clone(&engine);
            handles.push(std::thread::spawn(move || {
                for i in 0..15 {
                    let n = 1000 + round * 1000 + id * 100 + i;
                    engine
                        .execute(&format!(
                            "INSERT INTO m VALUES ('2026-12-11 11:00:00', {n})"
                        ))
                        .expect("insert racing mem DELETE must succeed");
                }
            }));
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        engine
            .execute("DELETE FROM m WHERE n < 0")
            .expect("mem delete racing inserts");
        for h in handles {
            h.join().expect("worker panicked");
        }
        assert_eq!(
            count(&engine, "m"),
            (round + 1) * 60,
            "round {round}: worker inserts survive, negatives deleted"
        );
        assert!(
            state.apply_poison().is_none(),
            "round {round}: mem DELETE race must not poison"
        );
    }
}

/// Auto-seal vacuum vs persistent pipeline entries (clustered disk
/// table): a newer-date INSERT's apply auto-seals (vacuums) the older
/// tombstoned partition, shrinking its physical count. The next
/// older-date INSERT must reseed from the post-vacuum count, not the
/// stale pre-vacuum pipeline entry — otherwise its reserved
/// `start_row` is a LogGap and the node poisons.
#[test]
fn auto_seal_vacuum_then_older_insert_no_gap() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-autoseal");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'A', 2.0), \
                 ('2026-12-11 10:00:02', 'A', 3.0)",
            )
            .expect("seed");
        engine
            .execute("DELETE FROM t WHERE px = 2.0")
            .expect("delete");
        assert_eq!(count(&engine, "t"), 2);
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:03', 'A', 4.0)")
            .expect("older insert creates the pipeline entry");
        assert_eq!(count(&engine, "t"), 3);
        // Newer date: apply auto-seals (vacuums) 2026-12-11.
        engine
            .execute("INSERT INTO t VALUES ('2026-12-12 10:00:00', 'A', 5.0)")
            .expect("newer insert triggers auto-seal");
        assert_eq!(count(&engine, "t"), 4);
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:04', 'A', 6.0)")
            .expect("older insert after auto-seal vacuum must seed post-vacuum");
        assert_eq!(count(&engine, "t"), 5);
        assert!(
            state.apply_poison().is_none(),
            "auto-seal sequence must not poison"
        );
    }
    let (engine2, _state2) = repl_engine(&root, Role::Leader, "leader-autoseal");
    assert_eq!(count(&engine2, "t"), 5);
}

/// W3 regression: the auto-sealed watermark reconcile is gated on
/// first-for-date appends (a repeat append to an open date cannot
/// trigger a seal, so sweeping every older partition per INSERT was
/// pure overhead). Behaviour must be unchanged: repeated single-row
/// inserts to the already-open newer date keep live counts exact,
/// a later older-date insert still reseeds post-vacuum, and rolling
/// to a third date reconciles again.
#[test]
fn repeated_newer_day_single_row_inserts_after_auto_seal_stay_exact() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-autoseal-w3");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'A', 2.0), \
                 ('2026-12-11 10:00:02', 'A', 3.0)",
            )
            .expect("seed");
        engine
            .execute("DELETE FROM t WHERE px = 2.0")
            .expect("delete");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:03', 'A', 4.0)")
            .expect("older append before seal");
        // Newer date: auto-seals (vacuums) 2026-12-11; reconcile runs.
        engine
            .execute("INSERT INTO t VALUES ('2026-12-12 10:00:00', 'A', 5.0)")
            .expect("newer insert triggers auto-seal");
        assert_eq!(count(&engine, "t"), 4);
        // Repeated single-row inserts to the already-open newer date:
        // no seal can trigger, counts must stay exact.
        for i in 0..10 {
            engine
                .execute(&format!(
                    "INSERT INTO t VALUES ('2026-12-12 10:01:{:02}', 'A', {})",
                    i,
                    10.0 + i as f64
                ))
                .expect("repeat newer-day single-row insert");
        }
        assert_eq!(count(&engine, "t"), 14);
        // Older-date insert after the vacuum still reseeds correctly.
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:04', 'A', 99.0)")
            .expect("older insert after auto-seal vacuum");
        assert_eq!(count(&engine, "t"), 15);
        // Rolling to a third date is first-for-date again: reconcile
        // runs and later appends to that date stay exact.
        engine
            .execute("INSERT INTO t VALUES ('2026-12-13 10:00:00', 'A', 100.0)")
            .expect("third-day insert");
        for i in 0..5 {
            engine
                .execute(&format!(
                    "INSERT INTO t VALUES ('2026-12-13 10:01:{:02}', 'A', {})",
                    i,
                    110.0 + i as f64
                ))
                .expect("repeat third-day single-row insert");
        }
        assert_eq!(count(&engine, "t"), 21);
        assert!(
            state.apply_poison().is_none(),
            "auto-seal repeat-insert sequence must not poison"
        );
    }
    let (engine2, _state2) = repl_engine(&root, Role::Leader, "leader-autoseal-w3");
    assert_eq!(count(&engine2, "t"), 21);
}

/// A logged SEAL that filters tombstones removes physical rows. The
/// un-sealed appends that precede it must not be replayed into the
/// compacted tree on restart: the seal's apply checkpoints
/// `applied_seq` past them. Without the checkpoint, replay false-
/// diverges on the first pre-seal Append.
#[test]
fn seal_after_delete_then_restart_no_divergence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-sealcheckpoint");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'A', 2.0), \
                 ('2026-12-11 10:00:02', 'A', 3.0)",
            )
            .expect("seed");
        engine
            .execute("DELETE FROM t WHERE px = 2.0")
            .expect("delete");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:03', 'A', 4.0)")
            .expect("append before seal");
        engine
            .execute("SEAL TABLE t FOR DATE '2026-12-11'")
            .expect("logged seal filters the tombstone");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:04', 'A', 5.0)")
            .expect("append after seal");
        assert_eq!(count(&engine, "t"), 4);
        assert!(state.apply_poison().is_none());
    }
    let (engine2, _state2) = repl_engine(&root, Role::Leader, "leader-sealcheckpoint");
    assert_eq!(count(&engine2, "t"), 4, "restart replay must not diverge");
}

/// A single multi-date pipelined statement over a tombstoned older
/// partition: the date-roll preflight logs the older partition's seal
/// (under the pipeline barrier, before this statement reserves
/// anything), so the vacuum can never shrink the partition under the
/// statement's reserved positions or publish target.
#[test]
fn auto_seal_multi_date_statement_with_tombstone_no_gap() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let (engine, state) = repl_engine(&root, Role::Leader, "leader-autoseal2");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'A', 2.0), \
                 ('2026-12-11 10:00:02', 'A', 3.0)",
            )
            .expect("seed");
        engine
            .execute("DELETE FROM t WHERE px = 2.0")
            .expect("delete");
        engine
            .execute(
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:03', 'A', 7.0), ('2026-12-12 10:00:00', 'A', 8.0)",
            )
            .expect("multi-date insert over tombstoned older partition");
        assert_eq!(count(&engine, "t"), 4);
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:04', 'A', 9.0)")
            .expect("older insert after multi-date statement must succeed");
        assert_eq!(count(&engine, "t"), 5);
        assert!(state.apply_poison().is_none());
    }
    let (engine2, _state2) = repl_engine(&root, Role::Leader, "leader-autoseal2");
    assert_eq!(count(&engine2, "t"), 5);
}

/// Older- and newer-date pipelined INSERTs racing over a tombstoned,
/// unsealed clustered partition: an older-date reservation must never
/// be handed a pre-vacuum position that a concurrent newer-date apply
/// then vacuums away. Every statement succeeds exactly once.
#[test]
fn concurrent_older_newer_inserts_over_tombstone_exact_count() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = repl_engine(&root, Role::Leader, "leader-autoseal3");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'A', 2.0), \
             ('2026-12-11 10:00:02', 'A', 3.0)",
        )
        .expect("seed");
    engine
        .execute("DELETE FROM t WHERE px = 2.0")
        .expect("delete");
    let mut handles = Vec::new();
    for id in 0..4 {
        let engine = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            for i in 0..10 {
                let older = 100.0 + (id * 100 + i) as f64;
                engine
                    .execute(&format!(
                        "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'B', {older})"
                    ))
                    .expect("older insert racing auto-seal must succeed");
                let newer = 1000.0 + (id * 100 + i) as f64;
                engine
                    .execute(&format!(
                        "INSERT INTO t VALUES ('2026-12-12 11:00:00', 'B', {newer})"
                    ))
                    .expect("newer insert racing auto-seal must succeed");
            }
        }));
    }
    for h in handles {
        h.join().expect("worker panicked");
    }
    assert_eq!(
        count(&engine, "t"),
        2 + 80,
        "every racing insert lands exactly once"
    );
    assert!(
        state.apply_poison().is_none(),
        "auto-seal race must not poison"
    );
    drop(engine);
    drop(state);
    let (engine2, _state2) = repl_engine(&root, Role::Leader, "leader-autoseal3");
    assert_eq!(count(&engine2, "t"), 82);
}

/// Partition files that define the physical layout (live generation
/// columns, CURRENT, `.layout`/`.parted`): everything under the date
/// dir except node-local `.attrs` caches, tombstone bookkeeping and
/// the `#397 Step 1b` `.manifest` certification mark (its lsn is the
/// certifying checkpoint's sample, not layout).
/// `#397 round-2 oracle change:` `.checksums` is likewise excluded —
/// it records each node's publish/checkpoint-time column lengths
/// (prefix semantics), so its bytes legitimately differ with
/// checkpoint timing per node (same precedent as `repl_process`'s
/// `tree_files`). Round-2 deferred delete certification to the
/// detached worker, widening that timing gap; the sidecar is a
/// Stage-1 cache (deleted in Step 3) whose CRCs duplicate the
/// manifest's. Layout bytes are still compared exactly.
fn partition_files(
    root: &std::path::Path,
    date: &str,
) -> std::collections::BTreeMap<String, Vec<u8>> {
    fn walk(
        dir: &std::path::Path,
        base: &std::path::Path,
        out: &mut std::collections::BTreeMap<String, Vec<u8>>,
    ) {
        for entry in std::fs::read_dir(dir).expect("read partition dir") {
            let entry = entry.expect("dir entry");
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().to_string();
            if path.is_dir() {
                walk(&path, base, out);
            } else if name != ".attrs"
                && !name.starts_with(".del")
                && name != ".manifest"
                && name != ".checksums"
            {
                let rel = path
                    .strip_prefix(base)
                    .expect("rel")
                    .to_string_lossy()
                    .replace('\\', "/");
                out.insert(rel, std::fs::read(&path).expect("read partition file"));
            }
        }
    }
    let mut out = std::collections::BTreeMap::new();
    walk(
        &root.join(date).join("t"),
        &root.join(date).join("t"),
        &mut out,
    );
    out
}

/// Group commit × logged sealing, manual mode: concurrent older- and
/// newer-date pipelined INSERTs race a date roll that vacuums a
/// tombstoned older partition. The seal is logged under the pipeline
/// barrier (never between a reservation and its apply), every
/// statement succeeds exactly once, a follower applying the same WAL
/// records ends byte-identical (sealed layout included), and a
/// leader restart keeps the exact count.
#[test]
fn concurrent_date_rollover_tombstone_matches_follower_bytes_and_restart() {
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader-rollover");
    leader
        .execute(
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, sym2 SYMBOL, px DOUBLE) CLUSTER BY (sym)",
        )
        .expect("create");
    leader
        .execute(
            "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 'A', 'X', 1.0), ('2026-12-11 10:00:01', 'A', 'Y', 2.0), \
             ('2026-12-11 10:00:02', 'B', 'X', 3.0)",
        )
        .expect("seed");
    leader
        .execute("DELETE FROM t WHERE px = 2.0")
        .expect("tombstone in the older partition");

    let mut handles = Vec::new();
    for id in 0..4 {
        let leader = Arc::clone(&leader);
        handles.push(std::thread::spawn(move || {
            for i in 0..10 {
                let older = 100.0 + (id * 100 + i) as f64;
                leader
                    .execute(&format!(
                        "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'B{id}', 'C{i}', {older})"
                    ))
                    .expect("older-date racing insert");
                let newer = 1000.0 + (id * 100 + i) as f64;
                leader
                    .execute(&format!(
                        "INSERT INTO t VALUES ('2026-12-12 11:00:00', 'D{id}', 'E{i}', {newer})"
                    ))
                    .expect("newer-date racing insert (triggers the logged seal)");
            }
        }));
    }
    for h in handles {
        h.join().expect("worker panicked");
    }
    assert_eq!(
        count(&leader, "t"),
        82,
        "seed survivors + 80 racing inserts"
    );
    assert!(
        lstate.apply_poison().is_none(),
        "date-roll seal race must not poison"
    );
    assert!(
        ldir.path()
            .join("2026.12.11")
            .join("t")
            .join("CURRENT")
            .is_file(),
        "the date roll must have sealed the older partition via the log"
    );
    let last = lstate.wal().expect("wal").last_seq();

    // Follower applies the identical record stream in WAL order.
    let (follower, _fstate) = repl_engine(rdir.path(), Role::Replica, "replica-rollover");
    let wal = lstate.wal().expect("wal");
    for seq in 1..=last {
        let rec = wal
            .read_at(seq)
            .expect("read record")
            .expect("record present");
        follower.apply_log_record(&rec).expect("follower apply");
    }
    assert_eq!(count(&follower, "t"), 82);
    let rows = |e: &Engine| match e.execute("SELECT sym, sym2, px FROM t ORDER BY px") {
        Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(rows(&leader), rows(&follower), "identical query results");
    for date in ["2026.12.11", "2026.12.12"] {
        let mine = partition_files(ldir.path(), date);
        assert!(!mine.is_empty(), "no layout files for {date}");
        assert_eq!(
            mine,
            partition_files(rdir.path(), date),
            "partition {date} must be byte-identical leader/follower"
        );
    }
    drop(follower);
    // #617: cold-restart shape -- release the writer claim before
    // drop/reopen (detached tasks may still hold Arc<Engine>).
    leader.abandon_replication();
    drop(leader);
    drop(lstate);

    let (leader2, state2) = repl_engine(ldir.path(), Role::Leader, "leader-rollover");
    assert_eq!(count(&leader2, "t"), 82, "restart keeps the exact count");
    assert!(state2.apply_poison().is_none());
    assert_eq!(
        state2.applied_seq(),
        state2.wal().expect("wal").last_seq(),
        "restart replay is a no-op over the fully applied log"
    );
}

/// Group commit × BACKGROUND vacuum seal, manual replication: a
/// pending seal that will vacuum a tombstone must never publish
/// between a same-partition INSERT's `start_row` reservation and its
/// apply. Deterministic interleaving via the bg-seal pause hook: the
/// build is parked after building; a late INSERT into the sealed day
/// must block at the reserve barrier (not reserve pre-vacuum
/// positions and LogGap at apply), an INSERT into the new day must
/// still complete immediately (the rollover goal), and after release
/// the follower applying the same WAL must land byte-identical
/// partitions. Follower apply of the late Append likewise waits out
/// its own vacuum publish (canonical post-vacuum `start_row`).
#[cfg(feature = "fault-inject")]
#[test]
fn bg_vacuum_publish_never_splits_reservation_and_apply() {
    use std::time::Duration;

    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader-bgvac");
    leader
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        .expect("create");
    leader
        .execute(
            "INSERT INTO t VALUES ('2026-12-10 10:00:00', 'AAA', 1.0), \
             ('2026-12-10 10:00:01', 'BBB', 2.0), \
             ('2026-12-10 10:00:02', 'CCC', 3.0)",
        )
        .expect("seed day 10");
    leader
        .execute("DELETE FROM t WHERE sym = 'BBB'")
        .expect("delete BBB (live tombstone)");

    // Park the worker after the build, before the publish.
    esuyo_tsdb::bg_seal::set_pause(2);
    // Rollover: logs SealPartition(day10) under the pipeline barrier
    // (vacuum pending: BBB), applies it as a background schedule, and
    // the day-11 append itself must NOT wait for the build.
    leader
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'DDD', 4.0)")
        .expect("rollover insert must not wait for the build");
    assert!(
        esuyo_tsdb::bg_seal::wait_pause(2, Duration::from_secs(10)),
        "worker must reach the after-build pause"
    );

    // Late same-partition INSERT: must block at the reserve barrier
    // while the vacuum publish is parked — reserving now would seed
    // pre-vacuum positions (3) that the post-vacuum partition (2
    // survivors) would LogGap on apply.
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let late = {
        let leader = Arc::clone(&leader);
        std::thread::spawn(move || {
            leader
                .execute("INSERT INTO t VALUES ('2026-12-10 12:00:00', 'ZZZ', 5.0)")
                .expect("late insert after publish");
            let _ = tx.send(());
        })
    };
    assert!(
        rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "late same-partition INSERT must wait out the vacuum publish"
    );
    // The rollover goal: inserts into the NEW day keep flowing while
    // the old day's build is parked.
    let t0 = std::time::Instant::now();
    leader
        .execute("INSERT INTO t VALUES ('2026-12-11 11:00:00', 'EEE', 6.0)")
        .expect("new-day insert during parked build");
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "new-day INSERT stalled behind the old day's build: {:?}",
        t0.elapsed()
    );

    esuyo_tsdb::bg_seal::release_pause();
    rx.recv_timeout(Duration::from_secs(15))
        .expect("late insert must complete after the publish");
    late.join().expect("late thread");
    esuyo_tsdb::bg_seal::wait_all_settled(ldir.path());
    assert_eq!(count(&leader, "t"), 5, "AAA, CCC, ZZZ, DDD, EEE");
    assert!(
        lstate.apply_poison().is_none(),
        "vacuum publish split a reservation (poisoned apply)"
    );
    let last = lstate.wal().expect("wal").last_seq();

    // Follower applies the identical WAL: its own background vacuum
    // publish may land at a different wall-clock moment, but the
    // apply barrier makes the late Append land post-publish with the
    // canonical start_row — byte-identical partitions.
    let (follower, _fstate) = repl_engine(rdir.path(), Role::Replica, "replica-bgvac");
    let wal = lstate.wal().expect("wal");
    for seq in 1..=last {
        let rec = wal
            .read_at(seq)
            .expect("read record")
            .expect("record present");
        follower.apply_log_record(&rec).expect("follower apply");
    }
    esuyo_tsdb::bg_seal::wait_all_settled(rdir.path());
    assert_eq!(count(&follower, "t"), 5);
    // Round-2 (#397): delete certification is deferred to the
    // detached checkpoint worker (off the apply lock), so poll
    // until the follower tree settles byte-identical instead of
    // comparing immediately. The final assertion is unchanged.
    {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let settled = ["2026.12.10", "2026.12.11"].iter().all(|date| {
                partition_files(ldir.path(), date) == partition_files(rdir.path(), date)
            });
            if settled {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "leader/follower trees never converged within 30s"
            );
            std::thread::sleep(Duration::from_millis(25));
        }
    }
    for date in ["2026.12.10", "2026.12.11"] {
        let mine = partition_files(ldir.path(), date);
        assert!(!mine.is_empty(), "no files for {date}");
        assert_eq!(
            mine,
            partition_files(rdir.path(), date),
            "partition {date} must be byte-identical leader/follower"
        );
    }
    drop(follower);
    // #617: cold-restart shape -- release the writer claim before
    // drop/reopen (detached tasks may still hold Arc<Engine>).
    leader.abandon_replication();
    drop(leader);
    drop(lstate);

    // Restart replay on the leader is a no-op over the applied log.
    let (leader2, state2) = repl_engine(ldir.path(), Role::Leader, "leader-bgvac2");
    assert_eq!(count(&leader2, "t"), 5, "restart keeps the exact count");
    assert!(state2.apply_poison().is_none());
}
