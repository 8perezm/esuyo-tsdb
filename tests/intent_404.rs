//! #404 F3 regression tests: the apply barrier must wait only for the
//! partitions a record names.
//!
//! A `SealPartition` record for partition A only *schedules* a
//! background build on the applying node. While that build is parked
//! (pause hook, point 1 = before build), applying records that touch
//! only partition B (a DELETE, its chunked-delete staging records, a
//! SEAL of B) must complete: their positions/layouts are fenced
//! against B alone. On the pre-fix tree every non-INSERT, non-TxDml
//! record waits for *all* in-flight layout jobs root-wide
//! (`wait_inflight_settled`), so the follower stalls behind A's build
//! — the assertion fails for exactly that reason.
//!
//! The converse case pins the safety side: a DELETE whose marker
//! names the parked partition A must still wait for A's publish
//! before it applies (its tombstone positions are defined under the
//! post-seal layout), and must converge byte-identically once the
//! build is released.
//!
//! Each case prints an `INTENT_CASES N=...` tally line.

use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Date, Engine, EngineOptions, LogRecord, RecordKind, ReplConfig, ReplState};

// The bg_seal pause hook is process-global; serialize the tests in
// this binary on one lock (same discipline as gatewait_404).
static HOOK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
fn hook_lock() -> std::sync::MutexGuard<'static, ()> {
    HOOK_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("query") {
        esuyo_tsdb::QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn count_cell(engine: &Engine, sql: &str) -> String {
    text_rows(engine, sql)[0][0].clone().expect("count cell")
}

fn ts_of(i: i64) -> String {
    let s = i.rem_euclid(86_400);
    format!(
        "2026-12-11 {:02}:{:02}:{:02}",
        s / 3600,
        (s % 3600) / 60,
        s % 60
    )
}

fn seed(engine: &Engine, table: &str, rows: i64) {
    let mut i: i64 = 0;
    while i < rows {
        let end = (i + 2_000).min(rows);
        let mut values = String::new();
        for n in i..end {
            if !values.is_empty() {
                values.push_str(", ");
            }
            values.push_str(&format!("('{}', 'S{}', {})", ts_of(n), n % 37, n));
        }
        ok(engine, &format!("INSERT INTO {table} VALUES {values}"));
        i = end;
    }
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

fn kind_name(kind: &RecordKind) -> &'static str {
    match kind {
        RecordKind::Noop => "Noop",
        RecordKind::Append { .. } => "Append",
        RecordKind::SealPartition { .. } => "SealPartition",
        RecordKind::ClosePartition { .. } => "ClosePartition",
        RecordKind::CompressPartition { .. } => "CompressPartition",
        RecordKind::VacuumPartition { .. } => "VacuumPartition",
        RecordKind::DeleteBegin { .. } => "DeleteBegin",
        RecordKind::DeleteChunk { .. } => "DeleteChunk",
        RecordKind::DeleteCommit { .. } => "DeleteCommit",
        RecordKind::DeleteCommitMarker { .. } => "DeleteCommitMarker",
        RecordKind::DeleteAbort { .. } => "DeleteAbort",
        RecordKind::UpdateCommit { .. } => "UpdateCommit",
        RecordKind::TxCommit { .. } => "TxCommit",
        _ => "other",
    }
}

fn live_gen(root: &Path, date: &str, table: &str) -> PathBuf {
    let part = root.join(date).join(table);
    match std::fs::read_to_string(part.join("CURRENT")) {
        Ok(current) => part.join(current.trim()),
        Err(_) => part,
    }
}

fn layout_epoch_opt(root: &Path, date: &str, table: &str) -> Option<u64> {
    let text = std::fs::read_to_string(root.join(date).join(table).join(".layout")).ok()?;
    let mut it = text.split_whitespace();
    it.next()?;
    it.next().expect("epoch").parse().ok()
}

fn assert_bytes_converge(lroot: &Path, rroot: &Path, table: &str) {
    let lgen = live_gen(lroot, "2026.12.11", table);
    let rgen = live_gen(rroot, "2026.12.11", table);
    for col in ["ts", "sym", "n"] {
        assert_eq!(
            std::fs::read(lgen.join(col)).expect("leader col"),
            std::fs::read(rgen.join(col)).expect("replica col"),
            "column {col} of {table} must converge byte-identically"
        );
    }
}

fn find_seal(records: &[LogRecord], table: &str) -> usize {
    records
        .iter()
        .position(|r| matches!(&r.kind, RecordKind::SealPartition { table: t, .. } if t == table))
        .expect("seal record in leader WAL")
}

/// Apply `records` on a thread; the channel reports completion
/// (Ok or Err string) when the whole slice applied.
fn spawn_apply(
    engine: Arc<Engine>,
    records: Vec<LogRecord>,
) -> (
    mpsc::Receiver<Result<(), String>>,
    std::thread::JoinHandle<()>,
) {
    let (tx, rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        let mut result = Ok(());
        for rec in &records {
            if let Err(e) = engine.apply_log_record(rec) {
                result = Err(format!("seq {}: {e}", rec.seq));
                break;
            }
        }
        let _ = tx.send(result);
    });
    (rx, handle)
}

/// #404 F3 core case: with partition A's seal build parked on the
/// follower, applying B's DELETE records (and B's own SEAL record)
/// must not wait for A. On the pre-fix tree the DELETE records block
/// in the root-wide apply barrier until the pause is released.
#[test]
fn follower_applies_other_partition_records_while_seal_parked() {
    let _g = hook_lock();
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let lroot = ldir.path().to_path_buf();
    let rroot = rdir.path().to_path_buf();
    let (leader, lstate) = repl_engine(&lroot, Role::Leader, "leader");
    ok(
        &leader,
        "CREATE TABLE a (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
    );
    ok(
        &leader,
        "CREATE TABLE b (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
    );
    seed(&leader, "a", 20_000);
    seed(&leader, "b", 20_000);
    ok(&leader, "SEAL TABLE a FOR DATE '2026-12-11'");
    ok(&leader, "DELETE FROM b WHERE (n % 2) = 0");
    ok(&leader, "SEAL TABLE b FOR DATE '2026-12-11'");
    assert!(
        esuyo_tsdb::bg_seal::wait_all(&lroot, Duration::from_secs(60)),
        "leader seals did not settle"
    );
    assert!(
        esuyo_tsdb::bg_vacuum::wait_all_settled_bounded(&lroot, Duration::from_secs(60)),
        "leader vacuums did not settle"
    );

    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 100_000).expect("read leader wal");
    for rec in &records {
        eprintln!("WAL seq={} kind={}", rec.seq, kind_name(&rec.kind));
    }
    let seal_a = find_seal(&records, "a");
    let seal_b = find_seal(&records, "b");
    assert!(seal_a < seal_b, "seal A must precede seal B in the WAL");
    let middle: Vec<LogRecord> = records[seal_a + 1..seal_b].to_vec();
    assert!(
        !middle.is_empty(),
        "expected DELETE records for b between the two SEAL records"
    );
    let middle_kinds: Vec<&str> = middle.iter().map(|r| kind_name(&r.kind)).collect();

    let (replica, _rstate) = repl_engine(&rroot, Role::Replica, "replica");
    // Park ONLY the follower's seal builds, before its Seal A apply.
    esuyo_tsdb::bg_seal::set_pause_for_root(1, Some(&rroot));
    for rec in &records[..=seal_a] {
        replica.apply_log_record(rec).expect("prefix replay");
    }
    let parked = esuyo_tsdb::bg_seal::wait_pause(1, Duration::from_secs(30));
    assert!(parked, "follower seal build for a never parked");

    let t0 = Instant::now();
    let (rx, apply_thread) = spawn_apply(Arc::clone(&replica), middle.clone());
    let first = rx.recv_timeout(Duration::from_secs(15));
    let completed_before_release = matches!(first, Ok(Ok(())));
    let apply_wait_ms = t0.elapsed().as_millis();
    println!(
        "INTENT_CASES N={} case=delete_other_while_seal_parked completed_before_release={completed_before_release} apply_wait_ms={apply_wait_ms} kinds={}",
        middle.len(),
        middle_kinds.join(",")
    );

    esuyo_tsdb::bg_seal::release_pause();
    apply_thread.join().expect("apply thread");
    // Join result: either the channel already delivered, or recv now.
    let apply_result = match &first {
        Ok(r) => r.clone(),
        Err(_) => rx
            .recv_timeout(Duration::from_secs(30))
            .expect("apply thread result"),
    };
    assert!(
        apply_result.is_ok(),
        "applying B's DELETE records failed: {apply_result:?}"
    );
    // B's own SEAL record now applies (its build queues behind A's).
    replica
        .apply_log_record(&records[seal_b])
        .expect("seal B replay");
    assert!(
        esuyo_tsdb::bg_seal::wait_all(&rroot, Duration::from_secs(60)),
        "follower seals did not settle after release"
    );

    assert!(
        completed_before_release,
        "follower apply of B's DELETE records blocked behind A's parked \
         seal build; the apply barrier waited root-wide instead of only \
         for the partitions the records name (#404 F3)"
    );
    assert_eq!(count_cell(&replica, "SELECT count(*) FROM a"), "20000");
    assert_eq!(count_cell(&replica, "SELECT count(*) FROM b"), "10000");
    assert_eq!(
        count_cell(&leader, "SELECT count(*) FROM b"),
        "10000",
        "leader kept-set sanity"
    );
    assert_eq!(
        layout_epoch_opt(&rroot, "2026.12.11", "a"),
        layout_epoch_opt(&lroot, "2026.12.11", "a"),
        "seal epoch for a must converge"
    );
    assert_eq!(
        layout_epoch_opt(&rroot, "2026.12.11", "b"),
        layout_epoch_opt(&lroot, "2026.12.11", "b"),
        "seal epoch for b must converge"
    );
    assert_bytes_converge(&lroot, &rroot, "a");
    assert_bytes_converge(&lroot, &rroot, "b");
}

/// #404 F3 safety counterpart: a DELETE whose marker names the parked
/// partition itself must still wait for that partition's publish —
/// relaxing the barrier to "wait for nothing" would apply tombstone
/// positions under the pre-seal layout and diverge.
#[test]
fn follower_delete_on_parked_partition_still_waits() {
    let _g = hook_lock();
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let lroot = ldir.path().to_path_buf();
    let rroot = rdir.path().to_path_buf();
    let (leader, lstate) = repl_engine(&lroot, Role::Leader, "leader");
    ok(
        &leader,
        "CREATE TABLE a (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
    );
    seed(&leader, "a", 20_000);
    ok(&leader, "SEAL TABLE a FOR DATE '2026-12-11'");
    ok(&leader, "DELETE FROM a WHERE (n % 2) = 0");
    assert!(
        esuyo_tsdb::bg_seal::wait_all(&lroot, Duration::from_secs(60)),
        "leader seal did not settle"
    );
    assert!(
        esuyo_tsdb::bg_vacuum::wait_all_settled_bounded(&lroot, Duration::from_secs(60)),
        "leader vacuum did not settle"
    );

    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 100_000).expect("read leader wal");
    let seal_a = find_seal(&records, "a");
    let rest: Vec<LogRecord> = records[seal_a + 1..].to_vec();
    assert!(
        !rest.is_empty(),
        "expected DELETE records for a after its SEAL record"
    );
    eprintln!(
        "rest kinds: {}",
        rest.iter()
            .map(|r| kind_name(&r.kind))
            .collect::<Vec<_>>()
            .join(",")
    );

    let (replica, _rstate) = repl_engine(&rroot, Role::Replica, "replica");
    esuyo_tsdb::bg_seal::set_pause_for_root(1, Some(&rroot));
    for rec in &records[..=seal_a] {
        replica.apply_log_record(rec).expect("prefix replay");
    }
    let parked = esuyo_tsdb::bg_seal::wait_pause(1, Duration::from_secs(30));
    assert!(parked, "follower seal build for a never parked");

    let (rx, apply_thread) = spawn_apply(Arc::clone(&replica), rest.clone());
    let first = rx.recv_timeout(Duration::from_secs(3));
    let completed_before_release = matches!(first, Ok(Ok(())));
    println!(
        "INTENT_CASES N={} case=delete_same_while_seal_parked completed_before_release={completed_before_release} (must be false)",
        rest.len()
    );

    esuyo_tsdb::bg_seal::release_pause();
    apply_thread.join().expect("apply thread");
    let apply_result = match &first {
        Ok(r) => r.clone(),
        Err(_) => rx
            .recv_timeout(Duration::from_secs(30))
            .expect("apply thread result"),
    };
    assert!(
        apply_result.is_ok(),
        "applying A's DELETE records failed after release: {apply_result:?}"
    );
    assert!(
        esuyo_tsdb::bg_seal::wait_all(&rroot, Duration::from_secs(60)),
        "follower seal did not settle after release"
    );
    assert!(
        !completed_before_release,
        "DELETE marker for the parked partition applied before its seal \
         published; the targeted barrier must still wait for named \
         partitions (#404 F3 safety side)"
    );
    assert_eq!(count_cell(&replica, "SELECT count(*) FROM a"), "10000");
    assert_eq!(
        layout_epoch_opt(&rroot, "2026.12.11", "a"),
        layout_epoch_opt(&lroot, "2026.12.11", "a"),
        "seal epoch for a must converge"
    );
    assert_bytes_converge(&lroot, &rroot, "a");
}

/// Poll `cond` until it holds or `within` elapses; returns the
/// final value.
fn wait_until(within: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + within;
    loop {
        if cond() {
            return true;
        }
        if Instant::now() >= deadline {
            return cond();
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// #404 F4: a record-driven seal job must not park as failed after
/// its inline retry budget (5 attempts) is exhausted by repeated
/// build failures. With 6 injected failures armed on the follower,
/// the job requeues with backoff and publishes once the fault
/// clears — no restart — and the seal-watermark clamp releases
/// (persisted seal-synced advances past the seal record, so WAL
/// retention is no longer frozen at it). On the pre-fix tree the
/// job settles failed at attempt 5: the epoch never lands and the
/// clamp never releases, which is exactly what the timed poll
/// below observes.
#[test]
fn record_seal_requeues_after_repeated_build_failures() {
    let _g = hook_lock();
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let lroot = ldir.path().to_path_buf();
    let rroot = rdir.path().to_path_buf();
    let (leader, lstate) = repl_engine(&lroot, Role::Leader, "leader");
    ok(
        &leader,
        "CREATE TABLE a (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
    );
    seed(&leader, "a", 20_000);
    // Tombstones make the seal publish vacuum them, which is what
    // checkpoints (and so makes the clamp release observable).
    ok(&leader, "DELETE FROM a WHERE (n % 2) = 0");
    ok(&leader, "SEAL TABLE a FOR DATE '2026-12-11'");
    assert!(
        esuyo_tsdb::bg_seal::wait_all(&lroot, Duration::from_secs(60)),
        "leader seal did not settle"
    );
    assert!(
        esuyo_tsdb::bg_vacuum::wait_all_settled_bounded(&lroot, Duration::from_secs(60)),
        "leader vacuum did not settle"
    );
    let leader_epoch = layout_epoch_opt(&lroot, "2026.12.11", "a").expect("leader seal epoch");

    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 100_000).expect("read leader wal");
    let seal_idx = find_seal(&records, "a");
    let seal_seq = records[seal_idx].seq;

    let (replica, rstate) = repl_engine(&rroot, Role::Replica, "replica");
    // Six failures: five exhaust the inline budget, the sixth
    // fails the first requeued attempt; the seventh build runs
    // clean and must publish without any restart.
    esuyo_tsdb::bg_seal::fail_next_builds(6);
    for rec in &records[..=seal_idx] {
        replica.apply_log_record(rec).expect("prefix replay");
    }
    let published = wait_until(Duration::from_secs(45), || {
        layout_epoch_opt(&rroot, "2026.12.11", "a") == Some(leader_epoch)
            && rstate.persisted_seal_synced_seq() >= seal_seq
    });
    let seal_synced = rstate.persisted_seal_synced_seq();
    // Disarm before asserting so a failure cannot leak into other
    // tests (the hook is process-global).
    esuyo_tsdb::bg_seal::fail_next_builds(0);
    println!(
        "INTENT_CASES N=6 case=seal_requeue published={published} seal_synced={seal_synced} seal_seq={seal_seq}"
    );
    assert!(
        published,
        "record seal job parked as failed after 6 injected build \
         failures (epoch/synced clamp at seal seq {seal_seq}): it must \
         requeue and publish without a restart (#404 F4)"
    );
    assert_eq!(count_cell(&replica, "SELECT count(*) FROM a"), "10000");
    assert_bytes_converge(&lroot, &rroot, "a");
}

/// #404 F4, vacuum arm: same shape as the seal case — a
/// record-driven vacuum job failing 6 builds requeues and
/// publishes without a restart, releasing the retention clamp.
#[test]
fn record_vacuum_requeues_after_repeated_build_failures() {
    let _g = hook_lock();
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let lroot = ldir.path().to_path_buf();
    let rroot = rdir.path().to_path_buf();
    let (leader, lstate) = repl_engine(&lroot, Role::Leader, "leader");
    ok(&leader, "CREATE TABLE a (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&leader, "a", 20_000);
    ok(&leader, "DELETE FROM a WHERE (n % 2) = 0");
    ok(&leader, "VACUUM TABLE a FOR DATE '2026-12-11'");
    assert!(
        esuyo_tsdb::bg_seal::wait_all(&lroot, Duration::from_secs(60)),
        "leader seal did not settle"
    );
    assert!(
        esuyo_tsdb::bg_vacuum::wait_all_settled_bounded(&lroot, Duration::from_secs(60)),
        "leader vacuum did not settle"
    );
    let leader_epoch = layout_epoch_opt(&lroot, "2026.12.11", "a").expect("leader vacuum epoch");

    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 100_000).expect("read leader wal");
    let vac_idx = records
        .iter()
        .position(|r| matches!(r.kind, RecordKind::VacuumPartition { .. }))
        .expect("vacuum record in leader WAL");
    let vac_seq = records[vac_idx].seq;

    let (replica, rstate) = repl_engine(&rroot, Role::Replica, "replica");
    esuyo_tsdb::bg_vacuum::fail_next_builds(6);
    for rec in &records[..=vac_idx] {
        replica.apply_log_record(rec).expect("prefix replay");
    }
    let published = wait_until(Duration::from_secs(45), || {
        layout_epoch_opt(&rroot, "2026.12.11", "a") == Some(leader_epoch)
            && rstate.persisted_seal_synced_seq() >= vac_seq
    });
    let seal_synced = rstate.persisted_seal_synced_seq();
    esuyo_tsdb::bg_vacuum::fail_next_builds(0);
    println!(
        "INTENT_CASES N=6 case=vacuum_requeue published={published} seal_synced={seal_synced} vac_seq={vac_seq}"
    );
    assert!(
        published,
        "record vacuum job parked as failed after 6 injected build \
         failures (epoch/synced clamp at vacuum seq {vac_seq}): it must \
         requeue and publish without a restart (#404 F4)"
    );
    assert_eq!(count_cell(&replica, "SELECT count(*) FROM a"), "10000");
    assert_bytes_converge(&lroot, &rroot, "a");
}

/// #404 round 5 (#490): a PERMANENTLY failing record seal job must
/// settle failed after a bounded time so the error surfaces
/// (`settled_error`, bounded settle returns, PITR can refuse),
/// with the retention clamp still held (restart redoes the
/// record). Clearing the fault afterwards still heals the job
/// in place. On the round-4 tree the job requeues forever:
/// `settled_error` stays `None` and the bounded settle never
/// returns — exactly what the surfacing poll observes.
#[test]
fn record_seal_permanent_failure_is_terminal() {
    let _g = hook_lock();
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let lroot = ldir.path().to_path_buf();
    let rroot = rdir.path().to_path_buf();
    let (leader, lstate) = repl_engine(&lroot, Role::Leader, "leader");
    ok(
        &leader,
        "CREATE TABLE a (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
    );
    seed(&leader, "a", 20_000);
    ok(&leader, "DELETE FROM a WHERE (n % 2) = 0");
    ok(&leader, "SEAL TABLE a FOR DATE '2026-12-11'");
    assert!(
        esuyo_tsdb::bg_seal::wait_all(&lroot, Duration::from_secs(60)),
        "leader seal did not settle"
    );
    assert!(
        esuyo_tsdb::bg_vacuum::wait_all_settled_bounded(&lroot, Duration::from_secs(60)),
        "leader vacuum did not settle"
    );
    let leader_epoch = layout_epoch_opt(&lroot, "2026.12.11", "a").expect("leader seal epoch");

    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 100_000).expect("read leader wal");
    let seal_idx = find_seal(&records, "a");
    let seal_seq = records[seal_idx].seq;

    let (replica, rstate) = repl_engine(&rroot, Role::Replica, "replica");
    // Effectively permanent fault: far more failures than any
    // ceiling may consume while this test polls.
    esuyo_tsdb::bg_seal::fail_next_builds(1_000_000);
    for rec in &records[..=seal_idx] {
        replica.apply_log_record(rec).expect("prefix replay");
    }
    let surfaced = wait_until(Duration::from_secs(20), || {
        esuyo_tsdb::bg_seal::settled_error(&rroot).is_some()
    });
    let err = esuyo_tsdb::bg_seal::settled_error(&rroot);
    let bounded_ok = esuyo_tsdb::bg_seal::wait_all_settled_bounded(&rroot, Duration::from_secs(2));
    let cap = rstate.retention_floor_cap();
    let seal_synced = rstate.persisted_seal_synced_seq();
    println!(
        "INTENT_CASES N=1 case=seal_perm_surfaced surfaced={surfaced} bounded={bounded_ok} settled_error={err:?} retention_floor_cap={cap} seal_seq={seal_seq} seal_synced={seal_synced}"
    );
    // Leader decision (correctness before self-healing): the failure
    // is terminal, so clearing the fault must change nothing.
    esuyo_tsdb::bg_seal::fail_next_builds(0);
    std::thread::sleep(Duration::from_secs(8));
    assert!(
        surfaced,
        "permanently failing record job never surfaced an error within 20 s (#490)"
    );
    assert!(
        bounded_ok,
        "bounded settle must return once the failure settled"
    );
    assert!(
        cap <= seal_seq && seal_synced < seal_seq,
        "retention clamp released (cap={cap} seq={seal_seq} synced={seal_synced})"
    );
    assert!(esuyo_tsdb::bg_seal::settled_error(&rroot).is_some());
    assert!(rstate.persisted_seal_synced_seq() < seal_seq);
    assert_ne!(
        layout_epoch_opt(&rroot, "2026.12.11", "a"),
        Some(leader_epoch),
        "a surfaced record job published without a restart"
    );
}

/// #404 round 5 (#490), vacuum arm: same permanent-fault ceiling
/// and surfacing contract as the seal case.
#[test]
fn record_vacuum_permanent_failure_is_terminal() {
    let _g = hook_lock();
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let lroot = ldir.path().to_path_buf();
    let rroot = rdir.path().to_path_buf();
    let (leader, lstate) = repl_engine(&lroot, Role::Leader, "leader");
    ok(&leader, "CREATE TABLE a (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&leader, "a", 20_000);
    ok(&leader, "DELETE FROM a WHERE (n % 2) = 0");
    ok(&leader, "VACUUM TABLE a FOR DATE '2026-12-11'");
    assert!(
        esuyo_tsdb::bg_seal::wait_all(&lroot, Duration::from_secs(60)),
        "leader seal did not settle"
    );
    assert!(
        esuyo_tsdb::bg_vacuum::wait_all_settled_bounded(&lroot, Duration::from_secs(60)),
        "leader vacuum did not settle"
    );
    let leader_epoch = layout_epoch_opt(&lroot, "2026.12.11", "a").expect("leader vacuum epoch");

    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 100_000).expect("read leader wal");
    let vac_idx = records
        .iter()
        .position(|r| matches!(r.kind, RecordKind::VacuumPartition { .. }))
        .expect("vacuum record in leader WAL");
    let vac_seq = records[vac_idx].seq;

    let (replica, rstate) = repl_engine(&rroot, Role::Replica, "replica");
    esuyo_tsdb::bg_vacuum::fail_next_builds(1_000_000);
    for rec in &records[..=vac_idx] {
        replica.apply_log_record(rec).expect("prefix replay");
    }
    let surfaced = wait_until(Duration::from_secs(20), || {
        esuyo_tsdb::bg_vacuum::settled_error(&rroot).is_some()
    });
    let err = esuyo_tsdb::bg_vacuum::settled_error(&rroot);
    let bounded_ok =
        esuyo_tsdb::bg_vacuum::wait_all_settled_bounded(&rroot, Duration::from_secs(2));
    let cap = rstate.retention_floor_cap();
    let seal_synced = rstate.persisted_seal_synced_seq();
    println!(
        "INTENT_CASES N=1 case=vacuum_perm_surfaced surfaced={surfaced} bounded={bounded_ok} settled_error={err:?} retention_floor_cap={cap} vac_seq={vac_seq} seal_synced={seal_synced}"
    );
    // Leader decision (correctness before self-healing): the failure
    // is terminal, so clearing the fault must change nothing.
    esuyo_tsdb::bg_vacuum::fail_next_builds(0);
    std::thread::sleep(Duration::from_secs(8));
    assert!(
        surfaced,
        "permanently failing record job never surfaced an error within 20 s (#490)"
    );
    assert!(
        bounded_ok,
        "bounded settle must return once the failure settled"
    );
    assert!(
        cap <= vac_seq && seal_synced < vac_seq,
        "retention clamp released (cap={cap} seq={vac_seq} synced={seal_synced})"
    );
    assert!(esuyo_tsdb::bg_vacuum::settled_error(&rroot).is_some());
    assert!(rstate.persisted_seal_synced_seq() < vac_seq);
    assert_ne!(
        layout_epoch_opt(&rroot, "2026.12.11", "a"),
        Some(leader_epoch),
        "a surfaced record job published without a restart"
    );
}

/// Apply one leader record the way a follower session does: append
/// it to the follower's own WAL, then apply (so a restart replays
/// it from that WAL).
fn follow(engine: &Engine, state: &ReplState, rec: &LogRecord) -> Result<(), String> {
    state
        .wal()
        .expect("replica wal")
        .append_at(rec)
        .map_err(|e| format!("append seq {}: {e}", rec.seq))?;
    engine
        .apply_log_record(rec)
        .map_err(|e| format!("seq {}: {e}", rec.seq))
}

/// #404 F4 (round 2 review, `f4mask2`): a record job that surfaced
/// a permanent failure is terminal. A later record for the same
/// partition must be refused (not applied over the unpublished
/// one), the error and the retention clamp must stay even after the
/// fault clears, and only a restart replays the record.
#[test]
fn surfaced_record_failure_latches_until_restart() {
    let _g = hook_lock();
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let lroot = ldir.path().to_path_buf();
    let rroot = rdir.path().to_path_buf();
    let (leader, lstate) = repl_engine(&lroot, Role::Leader, "leader");
    for t in ["a", "b"] {
        ok(
            &leader,
            &format!("CREATE TABLE {t} (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)"),
        );
        seed(&leader, t, 10_000);
    }
    ok(&leader, "SEAL TABLE a FOR DATE '2026-12-11'");
    seed(&leader, "b", 2_000);
    ok(&leader, "SEAL TABLE a FOR DATE '2026-12-11'");
    assert!(
        esuyo_tsdb::bg_seal::wait_all(&lroot, Duration::from_secs(60)),
        "leader seals did not settle"
    );
    let leader_epoch = layout_epoch_opt(&lroot, "2026.12.11", "a").expect("leader epoch");

    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 100_000).expect("read leader wal");
    let seal_idx = find_seal(&records, "a");
    let seal_seq = records[seal_idx].seq;

    let (replica, rstate) = repl_engine(&rroot, Role::Replica, "replica");
    esuyo_tsdb::bg_seal::fail_next_builds(1_000_000);
    for rec in &records[..=seal_idx] {
        follow(&replica, &rstate, rec).expect("prefix replay");
    }
    let surfaced = wait_until(Duration::from_secs(20), || {
        esuyo_tsdb::bg_seal::settled_error(&rroot).is_some()
    });
    // The fault clears. Nothing may heal in place any more.
    esuyo_tsdb::bg_seal::fail_next_builds(0);
    let mut applied_other = 0usize;
    let mut refused: Option<String> = None;
    for rec in &records[seal_idx + 1..] {
        match follow(&replica, &rstate, rec) {
            Ok(()) => applied_other += 1,
            Err(e) => {
                refused = Some(e);
                break;
            }
        }
    }
    // Longer than the old silent-retry backoff (5 s).
    std::thread::sleep(Duration::from_secs(8));
    let err = esuyo_tsdb::bg_seal::settled_error(&rroot);
    let cap = rstate.retention_floor_cap();
    let synced = rstate.persisted_seal_synced_seq();
    let applied = rstate.applied_seq();
    let epoch = layout_epoch_opt(&rroot, "2026.12.11", "a");
    println!(
        "INTENT_CASES N=1 case=latched surfaced={surfaced} applied_other={applied_other} refused={refused:?} err={err:?} cap={cap} seal_seq={seal_seq} seal_synced={synced} applied={applied} replica_epoch={epoch:?} leader_epoch={leader_epoch}"
    );
    assert!(surfaced, "permanent failure never surfaced");
    assert!(
        applied_other > 0,
        "records for another partition must still apply"
    );
    let refused = refused.expect("the later same-partition SEAL applied over the failed record");
    assert!(
        refused.contains("unpublished"),
        "refusal must name the unpublished record: {refused}"
    );
    assert!(err.is_some(), "surfaced error was cleared");
    assert!(
        cap <= seal_seq && synced < seal_seq,
        "retention clamp released (cap={cap} synced={synced} seq={seal_seq})"
    );
    assert_eq!(epoch, None, "the failed record published without a restart");
    let bdir = tempfile::tempdir().expect("backup dir");
    let backup = esuyo_tsdb::ops::backup_online(
        &replica,
        &bdir.path().join("b"),
        &esuyo_tsdb::ops::OnlineBackupOptions::default(),
    );
    let backup = backup.map(|_| ()).map_err(|e| e.to_string());
    println!("INTENT_CASES N=1 case=latched_backup result={backup:?}");
    assert!(
        backup.is_err_and(|e| e.contains("unpublished record")),
        "online backup must refuse while a record is unpublished"
    );

    // Restart: replay redoes the record, then the later ones apply.
    drop(replica);
    drop(rstate);
    let (replica, rstate) = repl_engine(&rroot, Role::Replica, "replica");
    let applied_after = rstate.applied_seq();
    for rec in records.iter().filter(|r| r.seq > applied_after) {
        follow(&replica, &rstate, rec).expect("apply after restart");
    }
    assert!(
        esuyo_tsdb::bg_seal::wait_all(&rroot, Duration::from_secs(60)),
        "replica seals did not settle after restart"
    );
    let err = esuyo_tsdb::bg_seal::settled_error(&rroot);
    let epoch = layout_epoch_opt(&rroot, "2026.12.11", "a");
    println!("INTENT_CASES N=1 case=latched_restart err={err:?} replica_epoch={epoch:?}");
    assert_eq!(err, None);
    assert_eq!(epoch, Some(leader_epoch));
    assert_eq!(count_cell(&replica, "SELECT count(*) FROM a"), "10000");
    assert_bytes_converge(&lroot, &rroot, "a");
    assert_bytes_converge(&lroot, &rroot, "b");
}

/// Same contract for a record COMPRESS, through a real IO fault
/// (the partition directory is read-only): surfaces, stays latched
/// after the fault clears, refuses a later same-partition record.
#[cfg(unix)]
#[test]
fn record_compress_permanent_failure_is_terminal() {
    use std::os::unix::fs::PermissionsExt;
    let _g = hook_lock();
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let lroot = ldir.path().to_path_buf();
    let rroot = rdir.path().to_path_buf();
    let (leader, lstate) = repl_engine(&lroot, Role::Leader, "leader");
    ok(&leader, "CREATE TABLE a (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&leader, "a", 20_000);
    leader
        .close_partition("a", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(&leader, "COMPRESS TABLE a FOR DATE '2026-12-11'");
    ok(&leader, "DELETE FROM a WHERE (n % 2) = 0");

    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 100_000).expect("read leader wal");
    let idx = records
        .iter()
        .position(|r| matches!(r.kind, RecordKind::CompressPartition { .. }))
        .expect("compress record");
    let seq = records[idx].seq;

    let (replica, rstate) = repl_engine(&rroot, Role::Replica, "replica");
    for rec in &records[..idx] {
        follow(&replica, &rstate, rec).expect("prefix replay");
    }
    let part = rroot.join("2026.12.11").join("a");
    let perms = |mode| {
        std::fs::set_permissions(&part, std::fs::Permissions::from_mode(mode)).expect("chmod")
    };
    perms(0o555);
    let applied = follow(&replica, &rstate, &records[idx]);
    let surfaced = wait_until(Duration::from_secs(20), || {
        esuyo_tsdb::bg_compress::settled_error(&rroot).is_some()
    });
    perms(0o755);
    applied.expect("compress record apply only schedules");
    let mut refused = None;
    for rec in &records[idx + 1..] {
        if let Err(e) = follow(&replica, &rstate, rec) {
            refused = Some(e);
            break;
        }
    }
    std::thread::sleep(Duration::from_secs(8));
    let err = esuyo_tsdb::bg_compress::settled_error(&rroot);
    let cap = rstate.retention_floor_cap();
    let synced = rstate.persisted_seal_synced_seq();
    println!(
        "INTENT_CASES N=1 case=compress_latched surfaced={surfaced} refused={refused:?} err={err:?} cap={cap} seq={seq} synced={synced}"
    );
    assert!(surfaced, "permanent compress failure never surfaced");
    assert!(err.is_some(), "surfaced error was cleared");
    assert!(cap <= seq && synced < seq, "retention clamp released");
    let refused = refused.expect("later same-partition record applied over the failed one");
    assert!(refused.contains("unpublished"), "{refused}");
}
