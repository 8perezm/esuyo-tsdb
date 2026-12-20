//! A1 (see the ATOMIC-COPY-AND-SCHEMA-CHANGES design notes): a
//! single-statement multi-partition INSERT must never be partially
//! visible to a concurrent reader — in standalone mode here, and in
//! manual-replication / Raft modes in `tests/repl_replication.rs` /
//! `tests/raft_cluster.rs` respectively.
//!
//! Each round inserts `DATES * PER_DATE` rows in ONE statement, tagged
//! with the round number in `qty`. A reader counting one round's rows
//! must therefore observe only 0 (statement not yet published) or the
//! full round size — never a prefix spanning some partitions.
//!
//! The file also carries the "no loss of visibility" guards for the
//! paths that change physical row counts outside the publish path
//! (recovery on reopen, seal, read-only open).

use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use esuyo_tsdb::{Engine, Error, QueryResult, Value};

/// Serializes every test in this file: the P2 fsync counter is
/// process-global, so no other insert/seal may run during a
/// measurement window.
static SERIAL: Mutex<()> = Mutex::new(());

const DATES: usize = 6;
const PER_DATE: usize = 3000;
const ROUNDS: i64 = 14;

fn insert_sql(round: i64) -> String {
    let mut values = String::with_capacity(DATES * PER_DATE * 40);
    for d in 0..DATES {
        for i in 0..PER_DATE {
            if !values.is_empty() {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-{:02} 10:{:02}:{:02}', {})",
                d + 1,
                (i / 60) % 60,
                i % 60,
                round
            ));
        }
    }
    format!("INSERT INTO vis VALUES {values}")
}

fn count_qty(engine: &Engine, round: i64) -> Result<i64, Error> {
    match engine.execute(&format!("SELECT COUNT(*) FROM vis WHERE qty = {round}"))? {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => Ok(*n),
            other => panic!("unexpected count row {other:?}"),
        },
        other => panic!("unexpected result {other:?}"),
    }
}

fn count_all(engine: &Engine) -> i64 {
    match engine.execute("SELECT COUNT(*) FROM vis").expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count row {other:?}"),
        },
        other => panic!("unexpected result {other:?}"),
    }
}

/// Shared shape: reader threads hammer `count_qty` for the writer's
/// current round until `done` is set; `write_rounds` drives the writer
/// side with the same current-round counter.
fn run_visibility_rounds<F>(engine: Arc<Engine>, write_rounds: F)
where
    F: FnOnce(Arc<AtomicI64>),
{
    let done = Arc::new(AtomicBool::new(false));
    let failure: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let current = Arc::new(AtomicI64::new(0));
    let full = (DATES * PER_DATE) as i64;
    let mut handles = Vec::new();
    for _ in 0..3 {
        let engine = Arc::clone(&engine);
        let done = Arc::clone(&done);
        let failure = Arc::clone(&failure);
        let current = Arc::clone(&current);
        handles.push(std::thread::spawn(move || {
            while !done.load(Ordering::SeqCst) {
                let round = current.load(Ordering::SeqCst);
                if round == 0 {
                    continue;
                }
                match count_qty(&engine, round) {
                    Ok(n) if n == 0 || n == full => {}
                    Ok(n) => {
                        let mut slot = failure.lock().expect("failure lock");
                        if slot.is_none() {
                            *slot = Some(format!(
                                "reader saw partial statement: round {round} count {n}, \
                                 expected 0 or {full}"
                            ));
                        }
                        return;
                    }
                    Err(e) => {
                        let mut slot = failure.lock().expect("failure lock");
                        if slot.is_none() {
                            *slot = Some(format!(
                                "reader query failed during concurrent insert (round {round}): {e:?}"
                            ));
                        }
                        return;
                    }
                }
            }
        }));
    }
    write_rounds(current);
    done.store(true, Ordering::SeqCst);
    for handle in handles {
        handle.join().expect("reader panicked");
    }
    let message = {
        let mut slot = failure.lock().expect("failure lock");
        slot.take()
    };
    if let Some(message) = message {
        panic!("{message}");
    }
}

#[test]
fn standalone_insert_statement_never_partially_visible() {
    let _serial = SERIAL.lock().expect("serial");
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    engine
        .execute("CREATE TABLE vis (ts TIMESTAMP, qty LONG)")
        .expect("create");
    // Warm the partition writers/cache so the timed rounds measure the
    // append/publish window, not one-off opens.
    engine.execute(&insert_sql(0)).expect("warmup insert");
    let writer = Arc::clone(&engine);
    run_visibility_rounds(Arc::clone(&engine), move |current| {
        for round in 1..=ROUNDS {
            current.store(round, Ordering::SeqCst);
            writer
                .execute(&insert_sql(round))
                .unwrap_or_else(|e| panic!("round {round} insert: {e:?}"));
        }
    });
    assert_eq!(count_all(&engine), (ROUNDS + 1) * (DATES * PER_DATE) as i64);
}

/// No-loss guard: rows published by a standalone engine are all still
/// visible (at the right positions) after a reopen that runs
/// recovery, and appends continue from the visible end.
#[test]
fn reopen_after_standalone_inserts_keeps_every_row_visible() {
    let _serial = SERIAL.lock().expect("serial");
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        engine
            .execute("CREATE TABLE vis (ts TIMESTAMP, qty LONG)")
            .expect("create");
        engine.execute(&insert_sql(7)).expect("insert");
    }
    let engine = Engine::open(dir.path()).expect("reopen");
    assert_eq!(
        count_qty(&engine, 7).expect("count 7"),
        (DATES * PER_DATE) as i64
    );
    engine.execute(&insert_sql(8)).expect("insert after reopen");
    assert_eq!(
        count_qty(&engine, 8).expect("count 8"),
        (DATES * PER_DATE) as i64
    );
    assert_eq!(count_all(&engine), 2 * (DATES * PER_DATE) as i64);
}

/// No-loss guard: torn-append recovery on open truncates to the common
/// row count; the visible map must follow the truncated physical
/// state (not resurrect the torn tail, not lose the surviving rows),
/// and later appends land contiguously.
#[test]
fn torn_tail_recovery_on_open_keeps_map_consistent() {
    let _serial = SERIAL.lock().expect("serial");
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE vis (ts TIMESTAMP, qty LONG)")
            .expect("create");
        for i in 0..5 {
            engine
                .execute(&format!(
                    "INSERT INTO vis VALUES ('2026-12-01 10:00:0{i}', {i})"
                ))
                .expect("seed");
        }
    }
    // Tear the ts column of the first partition (one stray byte), as a
    // crash mid-flush would.
    let ts_file = root.join("2026.12.01").join("vis").join("ts");
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&ts_file)
        .expect("open ts");
    f.write_all(&[0xAB]).expect("tear");
    drop(f);

    let engine = Engine::open(&root).expect("reopen recovers");
    assert_eq!(count_all(&engine), 5, "recovery keeps surviving rows");
    engine
        .execute("INSERT INTO vis VALUES ('2026-12-01 10:00:09', 99)")
        .expect("append after recovery");
    assert_eq!(count_all(&engine), 6);
    assert_eq!(count_qty(&engine, 99).expect("count 99"), 1);
}

/// No-loss guard: sealing a clustered partition (CURRENT flip to a new
/// generation, same row count) must not change visibility, and rows
/// appended after the seal are visible.
#[test]
fn seal_keeps_visible_rows_and_post_seal_appends_visible() {
    let _serial = SERIAL.lock().expect("serial");
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    engine
        .execute("CREATE TABLE vis (ts TIMESTAMP, sym SYMBOL, qty LONG) CLUSTER BY (sym)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO vis VALUES \
             ('2026-12-01 10:00:02', 'BBB', 2), \
             ('2026-12-01 10:00:01', 'AAA', 1), \
             ('2026-12-01 10:00:03', 'AAA', 3)",
        )
        .expect("insert");
    engine.execute("SEAL TABLE vis").expect("seal");
    assert_eq!(count_all(&engine), 3);
    engine
        .execute("INSERT INTO vis VALUES ('2026-12-01 10:00:04', 'BBB', 4)")
        .expect("post-seal insert");
    assert_eq!(count_all(&engine), 4);
    assert_eq!(count_qty(&engine, 4).expect("count 4"), 1);
}

/// No-loss guard: a read-only open (another process holds the root
/// lock) serves exactly the published rows and writes nothing.
#[test]
fn read_only_open_serves_published_rows() {
    let _serial = SERIAL.lock().expect("serial");
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE vis (ts TIMESTAMP, qty LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO vis VALUES ('2026-12-01 10:00:00', 1), ('2026-12-01 10:00:01', 2)",
            )
            .expect("insert");
    }
    // Simulate the other process: hold the OS writer lock ourselves.
    let lock_file = std::fs::File::create(root.join(".lock")).expect("create .lock");
    lock_file.try_lock().expect("test holds the writer lock");

    let engine = Engine::open(&root).expect("read-only open");
    assert!(engine.is_read_only(), "locked root must open read-only");
    assert_eq!(count_all(&engine), 2);
    assert!(
        engine
            .execute("INSERT INTO vis VALUES ('2026-12-01 10:00:02', 3)")
            .is_err(),
        "read-only open must refuse writes"
    );
    drop(engine);
    drop(lock_file);

    let engine = Engine::open(&root).expect("writer reopen");
    assert_eq!(count_all(&engine), 2);
}

/// P2 (design §9/§2.7): the A1 publish path adds NO fsync to INSERT.
/// Standalone column appends flush buffers only (0 column fsyncs);
/// the only possible sync is the pre-existing dictionary flush when
/// the statement interns a new symbol (exactly 1, however many
/// partitions/rows the statement touches). This engine opts out of
/// the default sync-on-commit (`sync_on_commit: false`, batched
/// durability via `Engine::sync()`); the default-synced behaviour
/// is covered by the engine unit tests.
#[test]
fn insert_adds_no_fsyncs_standalone() {
    let _serial = SERIAL.lock().expect("serial");
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open_with_options(
        dir.path(),
        esuyo_tsdb::EngineOptions {
            sync_on_commit: false,
            ..Default::default()
        },
    )
    .expect("open");
    engine
        .execute("CREATE TABLE fsym (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .expect("create");

    let base = esuyo_tsdb::insert_fsync_count();
    engine
        .execute("INSERT INTO fsym VALUES ('2026-12-01 10:00:00', 'AAA', 1)")
        .expect("insert new symbol");
    assert_eq!(
        esuyo_tsdb::insert_fsync_count() - base,
        1,
        "new symbol: exactly the pre-existing dict flush"
    );

    let base = esuyo_tsdb::insert_fsync_count();
    engine
        .execute("INSERT INTO fsym VALUES ('2026-12-01 10:00:01', 'AAA', 2)")
        .expect("insert existing symbol");
    assert_eq!(
        esuyo_tsdb::insert_fsync_count() - base,
        0,
        "existing symbol: no fsync at all on the standalone INSERT path"
    );

    let base = esuyo_tsdb::insert_fsync_count();
    engine
        .execute(
            "INSERT INTO fsym VALUES \
             ('2026-12-01 10:00:02', 'BBB', 3), ('2026-12-02 10:00:02', 'BBB', 4)",
        )
        .expect("insert new symbol across two partitions");
    assert_eq!(
        esuyo_tsdb::insert_fsync_count() - base,
        1,
        "multi-partition publish adds no fsync; dict flush still once per statement"
    );
}

/// P2 manual-mode part: a leader INSERT pays exactly the pre-A1
/// syncs — one WAL group-commit fsync for the solo statement, plus
/// one dictionary fsync iff it interns a new symbol. The publish
/// path (watermark map + locks) contributes zero.
#[test]
fn insert_adds_no_fsyncs_manual_leader() {
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{AckMode, EngineOptions, ReplConfig, ReplState};

    let _serial = SERIAL.lock().expect("serial");
    let dir = tempfile::tempdir().expect("ldir");
    let rcfg = ReplConfig {
        node_id: "p2-leader".to_string(),
        initial_role: Some(Role::Leader),
        ack_mode: AckMode::Local,
        ack_timeout_ms: 400,
        ..Default::default()
    };
    let state = ReplState::new(dir.path().to_path_buf(), rcfg).expect("state");
    state.set_role(Role::Leader).expect("role");
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..Default::default()
    };
    let engine = Engine::open_with_options(dir.path(), opts).expect("engine");
    engine
        .execute("CREATE TABLE fsym (ts TIMESTAMP, sym SYMBOL, n LONG)")
        .expect("create");

    // Wait until the WAL flusher has synced everything logged so
    // far (synced == last), making the counter baseline exact.
    let wait_drained = |state: &ReplState| {
        let wal = state.wal().expect("wal");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            if wal.synced_seq() >= wal.last_seq() && wal.last_seq() > 0 {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "wal never drained");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    };

    engine
        .execute("INSERT INTO fsym VALUES ('2026-12-01 10:00:00', 'AAA', 1)")
        .expect("warmup insert (new symbol)");
    wait_drained(&state);

    let base = esuyo_tsdb::insert_fsync_count();
    engine
        .execute("INSERT INTO fsym VALUES ('2026-12-01 10:00:01', 'AAA', 2)")
        .expect("insert existing symbol");
    wait_drained(&state);
    assert_eq!(
        esuyo_tsdb::insert_fsync_count() - base,
        1,
        "existing symbol: exactly one WAL group-commit fsync, publish adds none"
    );

    let base = esuyo_tsdb::insert_fsync_count();
    engine
        .execute("INSERT INTO fsym VALUES ('2026-12-01 10:00:02', 'BBB', 3)")
        .expect("insert new symbol");
    wait_drained(&state);
    assert_eq!(
        esuyo_tsdb::insert_fsync_count() - base,
        2,
        "new symbol: WAL fsync + the pre-existing dict fsync, nothing more"
    );
}
