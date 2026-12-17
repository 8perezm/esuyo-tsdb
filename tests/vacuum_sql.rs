//! `VACUUM` SQL + manual-replication convergence (DELETE design §9):
//! tombstoned rows are physically reclaimed in every partition kind
//! (plain open/closed, sealed clustered, compressed), in-memory is a
//! no-op, a logged `VacuumPartition` (kind 21) converges followers
//! byte-identically (descriptor fence), explicit VACUUM is idempotent,
//! INSERTs after vacuum keep working, and an injected build fault
//! leaves the old generation intact (disk-full safety).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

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

/// L2-6 (review-wirefuzz2, limits-batch): `VACUUM` followed by `(`
/// with no closing paren panicked the parser (`slice index starts
/// at 2 but ends at 1` in `skip_balanced` handling) — found by
/// coverage-guided fuzzing. The wire contained it per-connection
/// (`XX000`), but the build aborts on panic, so it had to be a clean
/// parse error. All unterminated shapes must error with `42601`
/// and the engine must keep serving afterwards.
#[test]
fn unterminated_vacuum_options_error_cleanly() {
    let engine = Engine::in_memory();
    for sql in ["VACUUM\n(", "VACUUM (", "VACUUM (FULL", "\nVACUUM("] {
        let err = engine.execute(sql).expect_err(&format!(
            "{sql:?} must be a parse error, not a panic/success"
        ));
        assert!(
            matches!(err, esuyo_tsdb::Error::Parse(_)),
            "{sql:?}: expected Parse error, got {err:?}"
        );
    }
    // Engine still alive and well-formed VACUUM works.
    assert_eq!(text_rows(&engine, "SELECT 1 AS one").len(), 1);
    let _ = ok(&engine, "VACUUM");
}

fn live_gen(root: &Path, date: &str, table: &str) -> PathBuf {
    let part = root.join(date).join(table);
    // Open (never sealed/vacuumed) partitions have no generation
    // marker: their files live directly in the partition root.
    match std::fs::read_to_string(part.join("CURRENT")) {
        Ok(current) => part.join(current.trim()),
        Err(_) => part,
    }
}

fn layout_epoch(root: &Path, date: &str, table: &str) -> u64 {
    let text = std::fs::read_to_string(root.join(date).join(table).join(".layout"))
        .expect(".layout must exist after vacuum");
    let mut it = text.split_whitespace();
    it.next().expect("version");
    it.next().expect("epoch").parse().expect("epoch u64")
}

// The fault/pause hooks are process-global, and ANY concurrent
// VACUUM build in this process can consume an armed fault — so
// every test here serializes on this lock, not just the ones that
// arm hooks (locked-out tests previously flaked with injected
// faults surfacing in unrelated VACUUMs).
static HOOK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
fn hook_lock() -> std::sync::MutexGuard<'static, ()> {
    HOOK_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn seed(engine: &Engine, day: u32, rows: i64) {
    let mut values = String::new();
    for i in 0..rows {
        if !values.is_empty() {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-{day:02} 10:00:{:02}', 'S{}', {})",
            i % 60,
            i % 7,
            i
        ));
    }
    ok(engine, &format!("INSERT INTO t VALUES {values}"));
}

const SURVIVORS: &str = "SELECT n FROM t WHERE n >= 50 ORDER BY n";

#[test]
fn vacuum_plain_open_partition_reclaims_and_keeps_survivors() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&engine, 11, 100);

    let (tag, affected) = tag_of(&ok(&engine, "DELETE FROM t WHERE n < 50"));
    assert_eq!((tag.as_str(), affected), ("DELETE", 50));
    let part = root.join("2026.12.11").join("t");
    assert!(
        part.join(".deleted").is_file(),
        "tombstone pointer live pre-vacuum"
    );
    let phys_before = std::fs::metadata(live_gen(&root, "2026.12.11", "t").join("n"))
        .map(|m| m.len())
        .unwrap_or_else(|_| std::fs::metadata(part.join("n")).expect("n file").len());
    assert!(
        phys_before >= 800,
        "pre-vacuum physical bytes {phys_before}"
    );

    let before = text_rows(&engine, SURVIVORS);
    assert_eq!(before.len(), 50);

    let (tag, affected) = tag_of(&ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'"));
    assert_eq!(
        (tag.as_str(), affected),
        ("VACUUM", 0),
        "PG bare VACUUM tag"
    );

    assert!(!part.join(".deleted").exists(), "pointer GC'd after vacuum");
    assert_eq!(
        layout_epoch(&root, "2026.12.11", "t"),
        1,
        "epoch+1 at publish"
    );
    let gen = live_gen(&root, "2026.12.11", "t");
    assert_eq!(
        std::fs::metadata(gen.join("n")).expect("n file").len(),
        400,
        "physical column shrank to survivors only"
    );
    assert_eq!(text_rows(&engine, SURVIVORS), before, "survivors unchanged");

    // Idempotent: second VACUUM is a no-op success, epoch unchanged.
    let (tag, _) = tag_of(&ok(&engine, "VACUUM t"));
    assert_eq!(tag, "VACUUM");
    assert_eq!(layout_epoch(&root, "2026.12.11", "t"), 1);

    // INSERT after vacuum lands on the new generation.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'S1', 1000)",
    );
    let rows = text_rows(&engine, "SELECT n FROM t ORDER BY n");
    assert_eq!(rows.len(), 51);
    assert_eq!(rows.last().expect("last")[0].as_deref(), Some("1000"));
}

#[test]
fn vacuum_bare_all_tables_and_mem_noop() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    ok(&engine, "CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&engine, 11, 40);
    ok(&engine, "INSERT INTO u VALUES ('2026-12-11 10:00:00', 'S1', 1), ('2026-12-11 10:00:01', 'S2', 2), ('2026-12-11 10:00:02', 'S3', 3)");
    ok(&engine, "DELETE FROM t WHERE n < 20");
    ok(&engine, "DELETE FROM u WHERE n < 2");

    // Bare VACUUM = all tables; parenthesised options accepted.
    let (tag, affected) = tag_of(&ok(&engine, "VACUUM (ANALYZE)"));
    assert_eq!((tag.as_str(), affected), ("VACUUM", 0));
    assert!(!root.join("2026.12.11").join("t").join(".deleted").exists());
    assert!(!root.join("2026.12.11").join("u").join(".deleted").exists());
    assert_eq!(text_rows(&engine, "SELECT count(*) FROM t").len(), 1);

    // In-memory: successful no-op (DELETE already reclaim­ed there).
    let mem = Engine::in_memory();
    ok(&mem, "CREATE TABLE m (ts TIMESTAMP, sym SYMBOL, n LONG)");
    ok(
        &mem,
        "INSERT INTO m VALUES ('2026-12-11 10:00:00', 'S1', 1), ('2026-12-11 10:00:01', 'S2', 2)",
    );
    ok(&mem, "DELETE FROM m WHERE n = 1");
    let (tag, affected) = tag_of(&ok(&mem, "VACUUM TABLE m"));
    assert_eq!((tag.as_str(), affected), ("VACUUM", 0));
    assert_eq!(text_rows(&mem, "SELECT n FROM m").len(), 1);
}

#[test]
fn vacuum_sealed_clustered_preserves_order_and_parted() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
    );
    seed(&engine, 11, 100);
    ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
    let gen_before = live_gen(&root, "2026.12.11", "t");
    assert!(
        gen_before.join("sym.parted").is_file(),
        "sealed body has .parted"
    );

    ok(&engine, "DELETE FROM t WHERE n < 50");
    let before = text_rows(&engine, "SELECT sym, n FROM t ORDER BY sym, ts, n");
    assert_eq!(before.len(), 50);

    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    let gen = live_gen(&root, "2026.12.11", "t");
    assert_ne!(gen, gen_before, "vacuum flips to a fresh generation");
    assert!(
        gen.join("sym.parted").is_file(),
        ".parted recomputed on survivors"
    );
    assert!(
        !gen.join("sym.gidx").exists(),
        ".gidx not copied (rebuilt lazily)"
    );

    // Cluster order preserved: same logical answer, reopen durable.
    assert_eq!(
        text_rows(&engine, "SELECT sym, n FROM t ORDER BY sym, ts, n"),
        before
    );
    drop(engine);
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        text_rows(&engine, "SELECT sym, n FROM t ORDER BY sym, ts, n"),
        before,
        "reopened sealed+vacuumed reads match"
    );
    // Grouped reads still work over the rebuilt index.
    let grouped = text_rows(
        &engine,
        "SELECT sym, count(*) FROM t GROUP BY sym ORDER BY sym",
    );
    assert!(!grouped.is_empty());
}

#[test]
fn vacuum_compressed_recompresses_with_manifest() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&engine, 11, 2000);
    engine
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close");
    ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    let gen = live_gen(&root, "2026.12.11", "t");
    assert!(gen.join(".compression").is_file(), "compressed pre-vacuum");

    // DELETE over compressed storage is allowed; vacuum must
    // materialise decoded, filter, and re-compress.
    ok(&engine, "DELETE FROM t WHERE n < 1000");
    let before = text_rows(&engine, "SELECT n FROM t ORDER BY n");
    assert_eq!(before.len(), 1000);

    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    let gen = live_gen(&root, "2026.12.11", "t");
    assert!(
        gen.join(".compression").is_file(),
        "re-compressed with manifest"
    );
    assert!(!root.join("2026.12.11").join("t").join(".deleted").exists());
    assert_eq!(text_rows(&engine, "SELECT n FROM t ORDER BY n"), before);

    drop(engine);
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(text_rows(&engine, "SELECT n FROM t ORDER BY n"), before);
}

#[test]
fn vacuum_fault_in_build_leaves_old_data_intact() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Engine::open(&root).expect("open");
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&engine, 11, 100);
    ok(&engine, "DELETE FROM t WHERE n < 50");
    let part = root.join("2026.12.11").join("t");

    // Checkpoints 1..=3 are pre-flip: each must surface an error and
    // leave the tombstoned generation fully intact.
    for point in [1u32, 2, 3] {
        esuyo_tsdb::set_vacuum_fault(point);
        let err = engine
            .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
            .expect_err("injected vacuum fault must surface");
        assert!(
            format!("{err}").contains("injected vacuum fault"),
            "point {point}: unexpected error {err:?}"
        );
        assert!(
            part.join(".deleted").is_file(),
            "point {point}: pointer intact"
        );
        assert_eq!(
            text_rows(&engine, SURVIVORS).len(),
            50,
            "point {point}: reads intact"
        );
    }
    // Unfaulted retry succeeds.
    ok(&engine, "VACUUM TABLE t FOR DATE '2026-12-11'");
    assert!(!part.join(".deleted").exists());
}

#[test]
fn vacuum_sweep_threshold_trigger() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    // Tiny thresholds: any waste qualifies.
    let opts = EngineOptions {
        vacuum_min_waste_ratio: 0.0,
        vacuum_min_waste_bytes: 0,
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(&root, opts).expect("open");
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&engine, 11, 100);
    // Post-DELETE sweep hook fires inside DELETE execution.
    ok(&engine, "DELETE FROM t WHERE n < 80");
    let part = root.join("2026.12.11").join("t");
    // The sweep is background: give the worker a bounded window.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while part.join(".deleted").exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "auto-vacuum sweep did not reclaim in time"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(text_rows(&engine, "SELECT n FROM t").len(), 20);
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
fn vacuum_replicates_kind21_and_follower_converges() {
    let _g = hook_lock();
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    ok(&leader, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&leader, 11, 100);
    ok(&leader, "DELETE FROM t WHERE n < 50");

    let (tag, affected) = tag_of(&ok(&leader, "VACUUM TABLE t FOR DATE '2026-12-11'"));
    assert_eq!((tag.as_str(), affected), ("VACUUM", 0));
    let leader_epoch = layout_epoch(ldir.path(), "2026.12.11", "t");
    assert_eq!(leader_epoch, 1);
    let expected = text_rows(&leader, SURVIVORS);

    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 10_000).expect("read leader wal");
    assert!(
        records
            .iter()
            .any(|r| matches!(r.kind, RecordKind::VacuumPartition { .. })),
        "leader WAL must carry a VacuumPartition record"
    );
    let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    for rec in &records {
        replica.apply_log_record(rec).expect("replica replay");
    }
    // Follower vacuum is background: wait (bounded) for the flip.
    let part = rdir.path().join("2026.12.11").join("t");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while part.join(".deleted").exists() || !part.join(".layout").exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "replica vacuum did not publish in time"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(layout_epoch(rdir.path(), "2026.12.11", "t"), leader_epoch);
    assert_eq!(text_rows(&replica, SURVIVORS), expected);
    // Byte-identical survivor files (same rows, same order).
    let lgen = live_gen(ldir.path(), "2026.12.11", "t");
    let rgen = live_gen(rdir.path(), "2026.12.11", "t");
    for col in ["ts", "sym", "n"] {
        assert_eq!(
            std::fs::read(lgen.join(col)).expect("leader col"),
            std::fs::read(rgen.join(col)).expect("replica col"),
            "column {col} must converge byte-identically"
        );
    }

    // Idempotent replay of the vacuum record.
    let vac_rec = records
        .iter()
        .find(|r| matches!(r.kind, RecordKind::VacuumPartition { .. }))
        .expect("vacuum record")
        .clone();
    replica
        .apply_log_record(&vac_rec)
        .expect("idempotent replay");

    // Fence: a forged expected descriptor must be rejected loudly.
    let forged_kind = match &vac_rec.kind {
        RecordKind::VacuumPartition {
            table,
            date,
            source_desc,
            expected_desc,
        } => {
            let mut forged_desc = *expected_desc;
            forged_desc.epoch ^= 0x5a5a;
            RecordKind::VacuumPartition {
                table: table.clone(),
                date: *date,
                source_desc: *source_desc,
                expected_desc: forged_desc,
            }
        }
        other => panic!("unexpected record {other:?}"),
    };
    let forged = LogRecord::new(vac_rec.seq + 1000, vac_rec.term, forged_kind);
    let err = replica
        .apply_log_record(&forged)
        .expect_err("forged expected desc must fence");
    assert!(
        matches!(err, esuyo_tsdb::Error::CorruptLog(_)),
        "expected layout fence CorruptLog, got {err:?}"
    );
}

/// INSERTs keep flowing while the background build runs (pause point
/// 2 = after build, before publish): a row appended to the same open
/// partition after the fence must survive as a tail-merge, not be
/// lost or block behind the build (bg_seal pattern, DELETE §9.4).
#[cfg(feature = "fault-inject")]
#[test]
fn vacuum_insert_during_build_tail_merges() {
    let _g = hook_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(Engine::open(&root).expect("open"));
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    seed(&engine, 11, 100);
    ok(&engine, "DELETE FROM t WHERE n < 50");

    esuyo_tsdb::bg_vacuum::set_pause(2);
    let vac = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            engine
                .execute("VACUUM TABLE t FOR DATE '2026-12-11'")
                .expect("vacuum statement")
        })
    };
    assert!(
        esuyo_tsdb::bg_vacuum::wait_pause(2, Duration::from_secs(10)),
        "worker must reach the after-build pause"
    );
    // While the build is parked pre-publish, INSERT into the SAME
    // partition must complete promptly (not wait out the build).
    let t0 = std::time::Instant::now();
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 12:00:00', 'S9', 1000)",
    );
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "INSERT stalled behind the background vacuum build: {:?}",
        t0.elapsed()
    );
    esuyo_tsdb::bg_vacuum::release_pause();
    let _ = vac.join().expect("vacuum thread");

    // Survivors + tail row all present; tombstones physically gone.
    let rows = text_rows(&engine, "SELECT n FROM t ORDER BY n");
    assert_eq!(rows.len(), 51, "50 survivors + tail-merged insert");
    assert_eq!(rows.last().expect("last")[0].as_deref(), Some("1000"));
    assert!(!root.join("2026.12.11").join("t").join(".deleted").exists());
}

/// L2-6: malformed `VACUUM (` must be a clean parse error, not the
/// `slice index starts at 2 but ends at 1` panic the sql_parser fuzz
/// target found (which aborts the process under panic=abort). The
/// balanced forms stay accepted.
#[test]
fn vacuum_unterminated_options_error_cleanly() {
    let _g = hook_lock();
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
    for sql in ["VACUUM\n(", "VACUUM (", "VACUUM (FULL", "\nVACUUM("] {
        let err = engine
            .execute(sql)
            .expect_err(&format!("{sql:?} must error, not panic/succeed"));
        assert!(
            format!("{err}")
                .to_lowercase()
                .contains("unterminated vacuum"),
            "{sql:?}: got {err:?}"
        );
    }
    // Balanced option groups still parse (in-memory vacuum is a no-op).
    ok(&engine, "VACUUM (FULL) t");
    ok(&engine, "VACUUM (ANALYZE) t");
    ok(&engine, "VACUUM t");
}

#[test]
fn vacuum_unknown_table_errors() {
    let _g = hook_lock();
    let engine = Engine::in_memory();
    let err = engine
        .execute("VACUUM TABLE nosuch")
        .expect_err("unknown table must error");
    assert!(
        format!("{err}").to_lowercase().contains("nosuch")
            || matches!(err, esuyo_tsdb::Error::TableNotFound(_)),
        "got {err:?}"
    );
}
