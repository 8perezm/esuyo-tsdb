//! Materialized views (`CREATE MATERIALIZED VIEW` / `REFRESH` /
//! `DROP` / `ALTER … RENAME TO`): differential correctness against
//! the live defining query (random appends, deletes, updates —
//! including the incremental append-only path), `WITH NO DATA`
//! semantics, write refusal (42809), DROP TABLE dependency refusal
//! (2BP01 + CASCADE), ALTER-induced staleness, rename, catalog
//! visibility (`pg_matviews`, `pg_class` relkind 'm'), restart
//! persistence, offline backup/restore, manual-WAL replication
//! (leader refresh replicates as data; the follower never
//! recomputes), and a performance sanity check. Crash-during-
//! refresh atomicity lives in `matview_crash.rs` (its own binary
//! because the batch fault point is process-global).

use std::time::{Duration, Instant};

use esuyo_tsdb::{Engine, Error, QueryResult, Value};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => {
            let mut rows = rs.to_text_rows();
            rows.sort();
            rows
        }
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

/// Deterministic PRNG (no external rand dependency in tests).
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

const SYMS: [&str; 3] = ["AAA", "BBB", "CCC"];

/// One random source row: timestamps spread over 2026-12-11/12 in
/// the first hours (so SAMPLE BY 1h buckets repeat across rows).
fn random_row(rng: &mut Lcg) -> (String, &'static str, i64, i64) {
    let day = 11 + rng.below(2);
    let hour = rng.below(6);
    let min = rng.below(60);
    let sec = rng.below(60);
    let ts = format!("2026-12-{day:02} {hour:02}:{min:02}:{sec:02}");
    let sym = SYMS[rng.below(3) as usize];
    let px = 90 + rng.below(20) as i64; // integer-valued doubles
    let qty = rng.below(100) as i64;
    (ts, sym, px, qty)
}

fn insert_row(engine: &Engine, ts: &str, sym: &str, px: i64, qty: i64) {
    ok(
        engine,
        &format!("INSERT INTO t VALUES ('{ts}', '{sym}', {px}.0, {qty})"),
    );
}

fn seed_random(engine: &Engine, rng: &mut Lcg, n: usize) {
    // Batch inserts (10 rows per statement) to keep the test fast.
    let mut batch = String::new();
    for i in 0..n {
        let (ts, sym, px, qty) = random_row(rng);
        if !batch.is_empty() {
            batch.push_str(", ");
        }
        batch.push_str(&format!("('{ts}', '{sym}', {px}.0, {qty})"));
        if (i + 1) % 10 == 0 || i + 1 == n {
            ok(engine, &format!("INSERT INTO t VALUES {batch}"));
            batch.clear();
        }
    }
}

/// The defining query used by the differential test. Integer
/// aggregates only (`SUM(qty)`, `COUNT`, `MIN`/`MAX(px)`), so the
/// incremental path's bucket recompute is bit-exact regardless of
/// scan order (float SUM/AVG order would not be).
const SAMPLE_QUERY: &str =
    "SELECT ts, sym, SUM(qty), COUNT(*), MIN(px), MAX(px) FROM t SAMPLE BY 1h";

fn assert_mv_matches_live(engine: &Engine, mv: &str, live_query: &str) {
    let from_mv = text_rows(engine, &format!("SELECT * FROM {mv}"));
    let live = text_rows(engine, live_query);
    assert_eq!(
        from_mv, live,
        "materialized view {mv} diverged from live query"
    );
}

fn mv_matches_live(engine: &Engine, mv: &str, live_query: &str) -> bool {
    text_rows(engine, &format!("SELECT * FROM {mv}")) == text_rows(engine, live_query)
}

/// Poll for an AUTO_REFRESH effect (#244b): run `trigger` (the
/// statement-entry path under test) and re-check the view contents
/// until they match the live query, instead of sleeping a fixed
/// 1200ms past the 1s interval. The interval expiry itself is the
/// mechanism under test; its *effect* (contents updated after a
/// triggering statement) is what we poll for. 60s anti-hang.
fn wait_mv_matches_live(engine: &Engine, mv: &str, live_query: &str, mut trigger: impl FnMut()) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if mv_matches_live(engine, mv, live_query) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "materialized view {mv} never auto-refreshed to live contents"
        );
        trigger();
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn setup_source(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
}

/// Regression for round-2 R2-H1: publishing a refreshed generation swaps
/// the staging handle in under the logical name and then used to retire
/// that very `Arc` when removing the staging key, so every read failed
/// `40001 schema changed (stale handle)`. One REFRESH followed by 20 reads
/// on the same engine and 20 more on a brand-new engine handle over the
/// same data dir ("fresh connection") must all see the published rows.
#[test]
fn refresh_then_twenty_reads_standalone() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        setup_source(&engine);
        insert_row(&engine, "2026-12-11 10:05:00", "AAA", 100, 5);
        insert_row(&engine, "2026-12-11 11:05:00", "BBB", 90, 7);
        ok(
            &engine,
            &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
        );
        ok(&engine, "REFRESH MATERIALIZED VIEW mv");
        let expected = text_rows(&engine, SAMPLE_QUERY);
        assert!(!expected.is_empty(), "view must have published rows");
        for i in 0..20 {
            assert_eq!(
                text_rows(&engine, "SELECT * FROM mv"),
                expected,
                "standalone read {i} after REFRESH"
            );
        }
    }
    // Brand-new connection: a fresh Engine handle over the same directory.
    let engine = Engine::open(dir.path()).expect("reopen");
    let expected = text_rows(&engine, SAMPLE_QUERY);
    for i in 0..20 {
        assert_eq!(
            text_rows(&engine, "SELECT * FROM mv"),
            expected,
            "standalone fresh-connection read {i} after REFRESH"
        );
    }
}

#[test]
fn differential_random_appends_deletes_updates_sample_by() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    let mut rng = Lcg(0xC0FFEE);
    seed_random(&engine, &mut rng, 400);

    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
    );
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

    // Random appends, including late rows landing in buckets that
    // already exist in the view (incremental path must pick them
    // up) and rows on a brand-new date (new partition).
    seed_random(&engine, &mut rng, 150);
    for i in 0..10 {
        let sym = SYMS[i % 3];
        insert_row(&engine, "2026-12-13 01:05:00", sym, 100, 7);
    }
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

    // Refresh with no intervening writes: contents unchanged.
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

    // Deletes force the full path (generation fingerprint moves);
    // the result must still equal the live query.
    ok(&engine, "DELETE FROM t WHERE qty < 20");
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

    // Updates likewise.
    ok(&engine, "UPDATE t SET qty = qty + 1000 WHERE sym = 'BBB'");
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

    // Appends after the rewrite still take the incremental path.
    seed_random(&engine, &mut rng, 60);
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);
}

#[test]
fn differential_date_trunc_group_by_incremental() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    let mut rng = Lcg(42);
    seed_random(&engine, &mut rng, 300);

    const Q: &str = "SELECT date_trunc('hour', ts) AS bucket, sym, SUM(qty), COUNT(*) \
                     FROM t GROUP BY bucket, sym";
    // `GROUP BY bucket` by alias may not be supported; use the
    // expression form the incremental detector understands.
    const Q2: &str = "SELECT date_trunc('hour', ts) AS bucket, sym, SUM(qty), COUNT(*) \
                      FROM t GROUP BY date_trunc('hour', ts), sym";
    let _ = Q;
    ok(&engine, &format!("CREATE MATERIALIZED VIEW mv2 AS {Q2}"));
    assert_mv_matches_live(&engine, "mv2", Q2);

    seed_random(&engine, &mut rng, 120);
    insert_row(&engine, "2026-12-11 00:30:00", "AAA", 100, 3);
    ok(&engine, "REFRESH MATERIALIZED VIEW mv2");
    assert_mv_matches_live(&engine, "mv2", Q2);

    ok(&engine, "DELETE FROM t WHERE qty >= 95");
    ok(&engine, "REFRESH MATERIALIZED VIEW mv2");
    assert_mv_matches_live(&engine, "mv2", Q2);
}

#[test]
fn with_no_data_then_refresh_and_explicit_unpopulate() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);

    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY} WITH NO DATA"),
    );
    let err = engine
        .execute("SELECT * FROM mv")
        .expect_err("unpopulated matview read must error");
    assert!(
        matches!(err, Error::MatViewNotPopulated(ref m) if m == "mv"),
        "expected MatViewNotPopulated(\"mv\"), got {err:?}"
    );
    assert_eq!(
        err.to_string(),
        "materialized view \"mv\" has not been populated"
    );

    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

    // REFRESH … WITH NO DATA unpopulates again.
    ok(&engine, "REFRESH MATERIALIZED VIEW mv WITH NO DATA");
    let err = engine
        .execute("SELECT COUNT(*) FROM mv")
        .expect_err("unpopulated after WITH NO DATA must error");
    assert!(matches!(err, Error::MatViewNotPopulated(_)), "got {err:?}");

    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);
}

#[test]
fn if_not_exists_create_is_a_noop() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
    );
    let before = text_rows(&engine, "SELECT * FROM mv");

    // Different query, IF NOT EXISTS: no error, view untouched.
    ok(
        &engine,
        "CREATE MATERIALIZED VIEW IF NOT EXISTS mv AS SELECT ts, COUNT(*) FROM t SAMPLE BY 1d",
    );
    assert_eq!(text_rows(&engine, "SELECT * FROM mv"), before);

    // Without IF NOT EXISTS the duplicate create errors.
    let err = engine
        .execute(&format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"))
        .expect_err("duplicate CREATE MATERIALIZED VIEW must error");
    assert!(matches!(err, Error::TableExists(_)), "got {err:?}");
}

#[test]
fn writes_into_matview_are_refused_42809() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
    );
    let before = text_rows(&engine, "SELECT * FROM mv");

    for sql in [
        "INSERT INTO mv VALUES ('2026-12-11 11:00:00', 'AAA', 1, 1, 1.0, 1.0)",
        "UPDATE mv SET sym = 'ZZZ'",
        "DELETE FROM mv",
        "TRUNCATE mv",
    ] {
        let err = engine
            .execute(sql)
            .expect_err("write to matview must refuse");
        assert!(
            matches!(err, Error::WrongObjectType(ref m) if m.contains("materialized view")),
            "{sql}: expected WrongObjectType(42809), got {err:?}"
        );
    }
    // Contents untouched by the refused writes.
    assert_eq!(text_rows(&engine, "SELECT * FROM mv"), before);

    // DROP TABLE on a matview: wrong-object-type with a pointer to
    // DROP MATERIALIZED VIEW (not a silent drop).
    let err = engine
        .execute("DROP TABLE mv")
        .expect_err("DROP TABLE on a matview must refuse");
    assert!(
        matches!(err, Error::WrongObjectType(ref m) if m.contains("DROP MATERIALIZED VIEW")),
        "got {err:?}"
    );
}

#[test]
fn drop_table_dependency_refusal_and_cascade() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
    );

    let err = engine
        .execute("DROP TABLE t")
        .expect_err("dropping a depended-on source must refuse");
    assert!(
        matches!(err, Error::DependentObjects(ref m) if m.contains("mv")),
        "expected DependentObjects(2BP01) naming mv, got {err:?}"
    );
    // Source and view both survive the refused drop.
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

    ok(&engine, "DROP TABLE t CASCADE");
    // Cascade took the dependent matview with it.
    let err = engine
        .execute("SELECT * FROM mv")
        .expect_err("cascaded matview must be gone");
    assert!(!matches!(err, Error::MatViewNotPopulated(_)), "got {err:?}");
    let rows = value_rows(
        &engine,
        "SELECT matviewname FROM pg_matviews WHERE matviewname = 'mv'",
    );
    assert!(
        rows.is_empty(),
        "cascaded matview still in pg_matviews: {rows:?}"
    );
}

#[test]
fn rename_matview_and_rename_via_alter_table() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
    );

    ok(&engine, "ALTER MATERIALIZED VIEW mv RENAME TO mv_new");
    assert_mv_matches_live(&engine, "mv_new", SAMPLE_QUERY);
    assert!(engine.execute("SELECT * FROM mv").is_err());

    // Plain ALTER TABLE … RENAME on a matview follows the matview.
    ok(&engine, "ALTER TABLE mv_new RENAME TO mv_final");
    insert_row(&engine, "2026-12-11 10:45:00", "BBB", 101, 9);
    ok(&engine, "REFRESH MATERIALIZED VIEW mv_final");
    assert_mv_matches_live(&engine, "mv_final", SAMPLE_QUERY);

    // DROP MATERIALIZED VIEW removes it; IF EXISTS tolerates repeats.
    ok(&engine, "DROP MATERIALIZED VIEW mv_final");
    assert!(engine.execute("SELECT * FROM mv_final").is_err());
    ok(&engine, "DROP MATERIALIZED VIEW IF EXISTS mv_final");
}

#[test]
fn alter_breaking_source_marks_stale_but_reads_serve_old() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    insert_row(&engine, "2026-12-11 10:45:00", "AAA", 110, 7);
    ok(
        &engine,
        "CREATE MATERIALIZED VIEW mv AS SELECT ts, SUM(qty) FROM t SAMPLE BY 1h",
    );
    let before = text_rows(&engine, "SELECT * FROM mv");
    assert!(!before.is_empty());

    // Dropping the aggregated column breaks the defining query.
    ok(&engine, "ALTER TABLE t DROP COLUMN qty");

    // Reads keep serving the last good contents…
    assert_eq!(text_rows(&engine, "SELECT * FROM mv"), before);
    // …but REFRESH reports the stale/invalid definition clearly.
    let err = engine
        .execute("REFRESH MATERIALIZED VIEW mv")
        .expect_err("refresh of a broken definition must error");
    let msg = err.to_string();
    assert!(
        msg.contains("stale/invalid"),
        "expected a stale/invalid refresh error, got {err:?}"
    );
}

#[test]
fn disk_alter_drop_column_completes_and_marks_matview_stale() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = std::sync::Arc::new(Engine::open(dir.path()).expect("open"));
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    ok(
        &engine,
        "CREATE MATERIALIZED VIEW mv AS SELECT ts, SUM(qty) FROM t SAMPLE BY 1h",
    );
    let before = text_rows(&engine, "SELECT * FROM mv");
    assert!(!before.is_empty());

    // Disk ALTER publish holds the old handle's publish write gate
    // across the catalog swap. Run under a join timeout so a
    // regression of the gate re-acquisition deadlock fails this test
    // instead of hanging the whole suite.
    let run_alter = |sql: &'static str| {
        let engine = std::sync::Arc::clone(&engine);
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let res = engine.execute(sql).map(|_| ()).map_err(|e| e.to_string());
            let _ = tx.send(res);
        });
        match rx.recv_timeout(Duration::from_secs(15)) {
            Ok(Ok(())) => handle.join().expect("alter thread"),
            Ok(Err(e)) => panic!("ALTER failed: {sql}\nerror: {e}"),
            Err(_) => panic!("ALTER hung (publish-gate self-deadlock?): {sql}"),
        }
    };

    run_alter("ALTER TABLE t DROP COLUMN qty");
    // Reads keep serving the last good contents, and REFRESH reports
    // the broken defining query as stale/invalid.
    assert_eq!(text_rows(&engine, "SELECT * FROM mv"), before);
    let err = engine
        .execute("REFRESH MATERIALIZED VIEW mv")
        .expect_err("refresh of a broken definition must error");
    assert!(
        err.to_string().contains("stale/invalid"),
        "expected a stale/invalid refresh error, got {err:?}"
    );

    // Plain disk tables (no matview involved) take the same publish
    // path and must complete as well.
    ok(&engine, "DROP MATERIALIZED VIEW mv");
    run_alter("ALTER TABLE t DROP COLUMN px");
    assert!(
        engine.execute("SELECT px FROM t").is_err(),
        "dropped column must be gone from the disk table"
    );
}

#[test]
fn catalogs_pg_matviews_pg_class_and_information_schema() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
    );
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv_empty AS {SAMPLE_QUERY} WITH NO DATA"),
    );

    let rows = value_rows(
        &engine,
        "SELECT matviewname, ispopulated FROM pg_matviews ORDER BY matviewname",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Text("mv".into()), Value::Bool(true)],
            vec![Value::Text("mv_empty".into()), Value::Bool(false)],
        ],
        "pg_matviews rows"
    );

    let rows = value_rows(
        &engine,
        "SELECT relname, relkind FROM pg_class WHERE relname IN ('mv', 'mv_empty', 't') ORDER BY relname",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Text("mv".into()), Value::Text("m".into())],
            vec![Value::Text("mv_empty".into()), Value::Text("m".into())],
            vec![Value::Text("t".into()), Value::Text("r".into())],
        ],
        "pg_class relkind rows"
    );

    // information_schema.tables lists the matview (esuyo extension:
    // table_type MATERIALIZED VIEW, not insertable).
    let rows = text_rows(
        &engine,
        "SELECT table_name, table_type, is_insertable_into FROM information_schema.tables \
         WHERE table_name = 'mv'",
    );
    assert_eq!(
        rows,
        vec![vec![
            Some("mv".to_string()),
            Some("MATERIALIZED VIEW".to_string()),
            Some("NO".to_string()),
        ]]
    );
}

#[test]
fn restart_persistence_on_disk_engine() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        setup_source(&engine);
        insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
        insert_row(&engine, "2026-12-11 10:45:00", "BBB", 110, 7);
        ok(
            &engine,
            &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
        );
    }
    {
        let engine = Engine::open(dir.path()).expect("reopen");
        assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);
        // The definition survived: refresh after new appends works
        // and takes the incremental path against the reopened view.
        insert_row(&engine, "2026-12-11 10:05:00", "CCC", 90, 11);
        ok(&engine, "REFRESH MATERIALIZED VIEW mv");
        assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);
        let rows = value_rows(
            &engine,
            "SELECT matviewname FROM pg_matviews WHERE matviewname = 'mv'",
        );
        assert_eq!(rows, vec![vec![Value::Text("mv".into())]]);
    }
}

#[test]
fn backup_restore_carries_definition_and_data() {
    use esuyo_tsdb::ops::{backup_data_dir, restore_backup};

    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().join("data");
    {
        let engine = Engine::open(&data).expect("open");
        setup_source(&engine);
        insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
        insert_row(&engine, "2026-12-11 10:45:00", "BBB", 110, 7);
        ok(
            &engine,
            &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
        );
    }
    let backup = dir.path().join("backup");
    backup_data_dir(&data, &backup).expect("backup");
    let restored = dir.path().join("restored");
    restore_backup(&backup, &restored).expect("restore");

    let engine = Engine::open(&restored).expect("open restored");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);
    insert_row(&engine, "2026-12-11 11:15:00", "CCC", 95, 3);
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);
}

#[test]
fn auto_refresh_fires_at_statement_entry() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv WITH (AUTO_REFRESH = '1s') AS {SAMPLE_QUERY}"),
    );
    let before = text_rows(&engine, "SELECT * FROM mv");

    // Append + wait out the interval: the NEXT statement on this
    // engine opportunistically refreshes due views first.
    insert_row(&engine, "2026-12-11 10:45:00", "BBB", 110, 7);
    assert_eq!(
        text_rows(&engine, "SELECT * FROM mv"),
        before,
        "interval not yet elapsed: contents must still be the old generation"
    );
    // Poll for the refresh effect (#244b) instead of sleeping a
    // fixed 1200ms past the 1s interval: each SELECT 1 is a
    // statement-entry trigger, and we stop as soon as the view
    // contents match the live query.
    wait_mv_matches_live(&engine, "mv", SAMPLE_QUERY, || {
        let _ = engine.execute("SELECT 1");
    });

    // REFRESH … CONCURRENTLY is accepted (atomic swap either way).
    insert_row(&engine, "2026-12-11 11:15:00", "CCC", 90, 3);
    ok(&engine, "REFRESH MATERIALIZED VIEW CONCURRENTLY mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);
}

#[test]
fn refresh_wrong_object_type_errors() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    let err = engine
        .execute("REFRESH MATERIALIZED VIEW t")
        .expect_err("refreshing a plain table must error");
    assert!(matches!(err, Error::WrongObjectType(_)), "got {err:?}");
    let err = engine
        .execute("REFRESH MATERIALIZED VIEW nope")
        .expect_err("refreshing a missing matview must error");
    assert!(matches!(err, Error::TableNotFound(_)), "got {err:?}");
    let err = engine
        .execute("DROP MATERIALIZED VIEW t")
        .expect_err("DROP MATERIALIZED VIEW on a table must error");
    assert!(matches!(err, Error::WrongObjectType(_)), "got {err:?}");
}

#[test]
fn incremental_refresh_perf_sanity() {
    // 60k source rows; after the initial build, 100-row appends +
    // refresh must stay cheap (incremental) and correct. The bound
    // is deliberately generous — this pins "not accidentally O(n)
    // per append with a huge constant" rather than a precise ratio.
    let engine = Engine::in_memory();
    setup_source(&engine);
    let mut rng = Lcg(7);
    seed_random(&engine, &mut rng, 60_000);
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
    );

    let started = Instant::now();
    for _ in 0..20 {
        seed_random(&engine, &mut rng, 100);
        ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    }
    let elapsed = started.elapsed();
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);
    assert!(
        elapsed < Duration::from_secs(60),
        "20 incremental refreshes over a 60k-row source took {elapsed:?}"
    );
}

#[test]
fn incremental_refresh_sees_repeated_updates_deletes_and_truncate() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    insert_row(&engine, "2026-12-11 10:45:00", "BBB", 110, 7);
    insert_row(&engine, "2026-12-12 01:15:00", "CCC", 90, 9);
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
    );
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

    ok(&engine, "UPDATE t SET qty = qty + 10 WHERE sym = 'AAA'");
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

    // Second in-place UPDATE over the same partition: the overlay's
    // identity/content must move the generation fingerprint too (an
    // incremental refresh must not append only the new tail while
    // serving stale rows for the rewritten bucket).
    ok(&engine, "UPDATE t SET qty = qty + 20 WHERE sym = 'AAA'");
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

    ok(&engine, "DELETE FROM t WHERE sym = 'BBB'");
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

    // Repeated DELETE over an already-overlaid partition.
    ok(&engine, "DELETE FROM t WHERE qty < 40");
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

    // TRUNCATE after a DELETE must also invalidate the incremental
    // append-only proof.
    ok(&engine, "TRUNCATE t");
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);
    assert!(
        text_rows(&engine, "SELECT * FROM mv").is_empty(),
        "TRUNCATE followed by REFRESH must empty the materialized view"
    );
}

#[test]
fn incremental_refresh_after_in_memory_alter_same_row_count() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    insert_row(&engine, "2026-12-11 10:45:00", "BBB", 110, 7);
    const Q: &str = "SELECT ts, sym, SUM(qty) AS total FROM t SAMPLE BY 1h";
    ok(&engine, &format!("CREATE MATERIALIZED VIEW mv AS {Q}"));
    assert_mv_matches_live(&engine, "mv", Q);

    // In-memory ALTER swaps in a fresh MemTable whose rewrite
    // generation resets. DROP + ADD COLUMN DEFAULT 5 rewrites every
    // existing row's `qty` while preserving the partition row count,
    // so the watermark fingerprint must still move; otherwise the
    // explicit REFRESH takes the incremental path, sees no tail,
    // and returns stale contents (BBB total 7 instead of 5).
    ok(&engine, "ALTER TABLE t DROP COLUMN qty");
    ok(&engine, "ALTER TABLE t ADD COLUMN qty LONG DEFAULT 5");
    assert_eq!(text_rows(&engine, "SELECT * FROM t").len(), 2);
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_eq!(
        text_rows(&engine, "SELECT total FROM mv WHERE sym = 'BBB'"),
        vec![vec![Some("5".to_string())]],
        "explicit REFRESH after in-memory ALTER must not reuse stale rows"
    );
    assert_mv_matches_live(&engine, "mv", Q);
}

#[test]
fn incremental_group_by_bucket_order_is_normalized() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    let mut rng = Lcg(0x1234);
    seed_random(&engine, &mut rng, 200);
    const Q: &str = "SELECT sym, date_trunc('hour', ts) AS b, SUM(qty) AS s, COUNT(*) AS c \
                     FROM t GROUP BY sym, date_trunc('hour', ts)";
    ok(&engine, &format!("CREATE MATERIALIZED VIEW mv AS {Q}"));
    assert_mv_matches_live(&engine, "mv", Q);

    seed_random(&engine, &mut rng, 120);
    insert_row(&engine, "2026-12-11 10:20:00", "AAA", 100, 11);
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", Q);

    ok(&engine, "DELETE FROM t WHERE sym = 'BBB'");
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", Q);
}

#[test]
fn incremental_refresh_over_matview_sees_inplace_republish() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    const P: &str = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h";
    const C: &str = "SELECT date_trunc('day', ts) AS d, SUM(s) AS tot, COUNT(*) AS n \
                     FROM m1 GROUP BY date_trunc('day', ts)";
    ok(&engine, &format!("CREATE MATERIALIZED VIEW m1 AS {P}"));
    ok(&engine, &format!("CREATE MATERIALIZED VIEW m2 AS {C}"));
    assert_mv_matches_live(&engine, "m2", C);

    insert_row(&engine, "2026-12-11 10:45:00", "BBB", 110, 13);
    ok(&engine, "REFRESH MATERIALIZED VIEW m1");
    ok(&engine, "REFRESH MATERIALIZED VIEW m2");
    assert_mv_matches_live(&engine, "m2", C);

    // Same row count, different contents in the parent generation.
    ok(&engine, "UPDATE t SET qty = qty + 100 WHERE sym = 'AAA'");
    ok(&engine, "REFRESH MATERIALIZED VIEW m1");
    ok(&engine, "REFRESH MATERIALIZED VIEW m2");
    assert_mv_matches_live(&engine, "m2", C);

    // Repeated in-place rewrite.
    ok(&engine, "UPDATE t SET qty = qty + 1 WHERE sym = 'BBB'");
    ok(&engine, "REFRESH MATERIALIZED VIEW m1");
    ok(&engine, "REFRESH MATERIALIZED VIEW m2");
    assert_mv_matches_live(&engine, "m2", C);
}

#[test]
fn matview_and_ctas_preserve_date_time_timestamptz_types() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE tm (ts TIMESTAMP, d DATE, t TIME, tz TIMESTAMPTZ, sym SYMBOL, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO tm VALUES ('2024-01-15 06:30:15', '2024-01-15', '06:30:15', \
         '2024-01-15 17:00:00+00', 'AAA', 5)",
    );
    ok(
        &engine,
        "CREATE MATERIALIZED VIEW mv AS SELECT d, t, tz, sym, qty FROM tm",
    );
    assert_eq!(
        text_rows(&engine, "SELECT * FROM mv"),
        text_rows(&engine, "SELECT d, t, tz, sym, qty FROM tm"),
        "matview must preserve DATE/TIME/TIMESTAMPTZ formatting"
    );
    let mv_types = text_rows(
        &engine,
        "SELECT a.attname, ty.typname FROM pg_attribute a \
         JOIN pg_class c ON a.attrelid = c.oid \
         JOIN pg_type ty ON a.atttypid = ty.oid \
         WHERE c.relname = 'mv' AND a.attname IN ('d', 't', 'tz') \
         ORDER BY a.attname",
    );
    assert_eq!(
        mv_types,
        vec![
            vec![Some("d".into()), Some("date".into())],
            vec![Some("t".into()), Some("time".into())],
            vec![Some("tz".into()), Some("timestamptz".into())],
        ],
        "matview pg_attribute types"
    );
    let mv_info_types = text_rows(
        &engine,
        "SELECT column_name, data_type FROM information_schema.columns \
         WHERE table_name = 'mv' AND column_name IN ('d', 't', 'tz') \
         ORDER BY column_name",
    );
    assert_eq!(
        mv_info_types,
        vec![
            vec![Some("d".into()), Some("date".into())],
            vec![Some("t".into()), Some("time without time zone".into())],
            vec![Some("tz".into()), Some("timestamp with time zone".into())],
        ],
        "matview information_schema column types"
    );

    ok(&engine, "CREATE TABLE ctas AS SELECT d, t, tz FROM tm");
    let ctas_types = text_rows(
        &engine,
        "SELECT a.attname, ty.typname FROM pg_attribute a \
         JOIN pg_class c ON a.attrelid = c.oid \
         JOIN pg_type ty ON a.atttypid = ty.oid \
         WHERE c.relname = 'ctas' AND a.attname IN ('d', 't', 'tz') \
         ORDER BY a.attname",
    );
    assert_eq!(ctas_types, mv_types, "CTAS pg_attribute types");
}

#[test]
fn incremental_date_trunc_timestamptz_uses_session_zone() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE tzsrc (ts TIMESTAMPTZ, sym SYMBOL, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO tzsrc VALUES \
         ('2026-03-08 06:30:00+00', 'AAA', 5), \
         ('2026-03-08 07:30:00+00', 'AAA', 7)",
    );
    const Q: &str = "SELECT date_trunc('hour', ts) AS b, SUM(qty) AS s FROM tzsrc \
         GROUP BY date_trunc('hour', ts)";
    ok(&engine, "SET TIME ZONE 'Asia/Kolkata'");
    ok(&engine, &format!("CREATE MATERIALIZED VIEW mv AS {Q}"));
    assert_mv_matches_live(&engine, "mv", Q);

    ok(
        &engine,
        "INSERT INTO tzsrc VALUES ('2026-03-08 06:45:00+00', 'BBB', 11)",
    );
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", Q);

    // A DST-observing session zone and a full recompute under that zone.
    ok(&engine, "SET TIME ZONE 'America/New_York'");
    ok(
        &engine,
        "INSERT INTO tzsrc VALUES ('2026-03-08 08:15:00+00', 'CCC', 13)",
    );
    ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    assert_mv_matches_live(&engine, "mv", Q);
    ok(&engine, "RESET TIME ZONE");
}

#[test]
fn quoted_matview_names_roundtrip_catalog_persistence_and_refresh() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        setup_source(&engine);
        insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
        ok(
            &engine,
            &format!("CREATE MATERIALIZED VIEW \"MyMV\" AS {SAMPLE_QUERY}"),
        );
        insert_row(&engine, "2026-12-11 10:45:00", "BBB", 110, 7);
        ok(&engine, "REFRESH MATERIALIZED VIEW \"MyMV\"");
        assert_mv_matches_live(&engine, "\"MyMV\"", SAMPLE_QUERY);
        assert_eq!(
            value_rows(
                &engine,
                "SELECT matviewname, ispopulated FROM pg_matviews ORDER BY matviewname"
            ),
            vec![vec![Value::Text("MyMV".into()), Value::Bool(true)]]
        );
        assert_eq!(
            value_rows(
                &engine,
                "SELECT relname, relkind, relispopulated FROM pg_class WHERE relname = 'MyMV'"
            ),
            vec![vec![
                Value::Text("MyMV".into()),
                Value::Text("m".into()),
                Value::Bool(true)
            ]]
        );
        assert_eq!(
            text_rows(
                &engine,
                "SELECT table_name, table_type FROM information_schema.tables \
                 WHERE table_name = 'MyMV'"
            ),
            vec![vec![Some("MyMV".into()), Some("MATERIALIZED VIEW".into())]]
        );
    }
    {
        let engine = Engine::open(dir.path()).expect("reopen");
        assert_mv_matches_live(&engine, "\"MyMV\"", SAMPLE_QUERY);
        insert_row(&engine, "2026-12-11 11:15:00", "CCC", 90, 3);
        ok(&engine, "REFRESH MATERIALIZED VIEW \"MyMV\"");
        assert_mv_matches_live(&engine, "\"MyMV\"", SAMPLE_QUERY);
        ok(&engine, "DROP MATERIALIZED VIEW \"MyMV\"");
        assert!(engine.execute("SELECT * FROM \"MyMV\"").is_err());
        assert!(value_rows(&engine, "SELECT matviewname FROM pg_matviews").is_empty());
    }
}

#[test]
fn drop_matview_and_table_cascade_transitively_through_views() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    const P: &str = "SELECT ts, sym, SUM(qty) AS s FROM t SAMPLE BY 1h";
    ok(&engine, &format!("CREATE MATERIALIZED VIEW parent AS {P}"));
    ok(
        &engine,
        "CREATE MATERIALIZED VIEW child AS SELECT SUM(s) AS tot FROM parent",
    );
    ok(&engine, "CREATE VIEW vchild AS SELECT * FROM child");

    let err = engine
        .execute("DROP MATERIALIZED VIEW parent")
        .expect_err("drop of a depended-on matview must refuse");
    assert!(
        matches!(err, Error::DependentObjects(ref m) if m.contains("child") && m.contains("vchild")),
        "expected DependentObjects naming child/vchild, got {err:?}"
    );
    // Nothing was removed by the refused drop.
    ok(&engine, "SELECT * FROM parent");
    ok(&engine, "SELECT COUNT(*) FROM child");
    ok(&engine, "SELECT COUNT(*) FROM vchild");

    ok(&engine, "DROP MATERIALIZED VIEW parent CASCADE");
    assert!(engine.execute("SELECT * FROM parent").is_err());
    assert!(engine.execute("SELECT * FROM child").is_err());
    assert!(engine.execute("SELECT * FROM vchild").is_err());
    assert!(value_rows(&engine, "SELECT matviewname FROM pg_matviews").is_empty());

    // DROP TABLE ... CASCADE follows the same transitive graph.
    ok(&engine, &format!("CREATE MATERIALIZED VIEW m1 AS {P}"));
    ok(
        &engine,
        "CREATE MATERIALIZED VIEW m2 AS SELECT SUM(s) AS tot FROM m1",
    );
    ok(&engine, "CREATE VIEW v2 AS SELECT * FROM m2");
    let err = engine
        .execute("DROP TABLE t")
        .expect_err("drop of source with transitive dependents must refuse");
    assert!(
        matches!(err, Error::DependentObjects(ref m) if m.contains("m1")),
        "expected DependentObjects naming m1, got {err:?}"
    );
    ok(&engine, "DROP TABLE t CASCADE");
    for rel in ["t", "m1", "m2", "v2"] {
        assert!(
            engine.execute(&format!("SELECT * FROM {rel}")).is_err(),
            "CASCADE left {rel} behind"
        );
    }
    assert!(value_rows(&engine, "SELECT matviewname FROM pg_matviews").is_empty());
}

#[cfg(feature = "server")]
mod explicit_tx_wire {
    use super::*;
    use std::sync::Arc;

    use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};

    async fn start_server(engine: Arc<Engine>) -> (std::net::SocketAddr, ServerHandle) {
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            ..Default::default()
        };
        let server = start(engine, cfg).await.expect("start server");
        (server.local_addr(), server)
    }

    async fn connect(addr: std::net::SocketAddr) -> tokio_postgres::Client {
        let mut cfg = tokio_postgres::Config::new();
        cfg.host("127.0.0.1")
            .port(addr.port())
            .user("esuyo")
            .dbname("esuyo");
        let (client, connection) = cfg.connect(tokio_postgres::NoTls).await.expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn matview_ddl_and_refresh_refuse_inside_explicit_transaction() {
        let engine = Arc::new(Engine::in_memory());
        setup_source(&engine);
        insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
        ok(
            &engine,
            &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
        );
        let t_before = text_rows(&engine, "SELECT * FROM t");
        let mv_before = text_rows(&engine, "SELECT * FROM mv");

        let (addr, server) = start_server(Arc::clone(&engine)).await;
        let client = connect(addr).await;

        client.simple_query("BEGIN").await.expect("begin");
        client
            .simple_query("INSERT INTO t VALUES ('2026-12-11 10:45:00', 'BBB', 110.0, 7)")
            .await
            .expect("insert in block");
        let err = client
            .simple_query("REFRESH MATERIALIZED VIEW mv")
            .await
            .expect_err("REFRESH inside BEGIN must be refused");
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("25001"),
            "REFRESH inside BEGIN must be SQLSTATE 25001, got {err:?}"
        );
        client.simple_query("ROLLBACK").await.expect("rollback");
        assert_eq!(text_rows(&engine, "SELECT * FROM t"), t_before);
        assert_eq!(text_rows(&engine, "SELECT * FROM mv"), mv_before);

        client.simple_query("BEGIN").await.expect("begin");
        let err = client
            .simple_query(&format!("CREATE MATERIALIZED VIEW txmv AS {SAMPLE_QUERY}"))
            .await
            .expect_err("CREATE MATERIALIZED VIEW inside BEGIN must be refused");
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("25001"),
            "CREATE MATERIALIZED VIEW inside BEGIN must be SQLSTATE 25001, got {err:?}"
        );
        client.simple_query("ROLLBACK").await.expect("rollback");
        assert!(engine.execute("SELECT * FROM txmv").is_err());
        assert_eq!(
            value_rows(
                &engine,
                "SELECT matviewname FROM pg_matviews ORDER BY matviewname"
            ),
            vec![vec![Value::Text("mv".into())]]
        );

        client.simple_query("BEGIN").await.expect("begin");
        let err = client
            .simple_query("DROP MATERIALIZED VIEW mv")
            .await
            .expect_err("DROP MATERIALIZED VIEW inside BEGIN must be refused");
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("25001"),
            "DROP MATERIALIZED VIEW inside BEGIN must be SQLSTATE 25001, got {err:?}"
        );
        client.simple_query("ROLLBACK").await.expect("rollback");

        client.simple_query("BEGIN").await.expect("begin");
        let err = client
            .simple_query("ALTER MATERIALIZED VIEW mv RENAME TO mv2")
            .await
            .expect_err("ALTER MATERIALIZED VIEW inside BEGIN must be refused");
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("25001"),
            "ALTER MATERIALIZED VIEW inside BEGIN must be SQLSTATE 25001, got {err:?}"
        );
        client.simple_query("ROLLBACK").await.expect("rollback");
        assert_eq!(text_rows(&engine, "SELECT * FROM mv"), mv_before);

        server.shutdown().await;
    }
}

#[test]
fn disk_discovery_removes_torn_orphan_staging_and_hides_staging_names() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        setup_source(&engine);
        insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
        ok(
            &engine,
            &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
        );
        insert_row(&engine, "2026-12-11 10:45:00", "BBB", 110, 7);
        ok(&engine, "REFRESH MATERIALIZED VIEW mv");
        assert!(
            value_rows(
                &engine,
                "SELECT relname FROM pg_class WHERE relname LIKE '__mvstage_%'"
            )
            .is_empty(),
            "staging physical name leaked into pg_class"
        );
    }
    // Simulate a kill during staging partition creation: torn/empty
    // `.schema` (invisible to Database::tables()) plus column bytes and
    // root metadata files.
    let orphan = "__mvstage_orphan_999_0";
    let date_dir = dir.path().join("2026.12.11");
    std::fs::create_dir_all(&date_dir).expect("date dir");
    let orphan_dir = date_dir.join(orphan);
    std::fs::create_dir_all(&orphan_dir).expect("orphan dir");
    std::fs::write(orphan_dir.join(".schema"), b"").expect("empty schema");
    std::fs::write(orphan_dir.join("ts"), vec![0u8; 16]).expect("column bytes");
    let cluster_file = dir.path().join(format!("{orphan}.cluster"));
    let pk_file = dir.path().join(format!("{orphan}.primarykey"));
    std::fs::write(&cluster_file, b"junk").expect("cluster file");
    std::fs::write(&pk_file, b"junk").expect("pk file");

    {
        let engine = Engine::open(dir.path()).expect("reopen");
        assert!(!orphan_dir.exists(), "orphan staging dir must be removed");
        assert!(!cluster_file.exists(), "orphan .cluster must be removed");
        assert!(!pk_file.exists(), "orphan .primarykey must be removed");
        assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);
        assert!(value_rows(
            &engine,
            "SELECT relname FROM pg_class WHERE relname LIKE '__mvstage_%'"
        )
        .is_empty());
        insert_row(&engine, "2026-12-11 11:15:00", "CCC", 90, 3);
        ok(&engine, "REFRESH MATERIALIZED VIEW mv");
        assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);
    }
}

#[test]
fn unpopulated_matview_error_message_is_not_doubled() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY} WITH NO DATA"),
    );
    let err = engine
        .execute("SELECT * FROM mv")
        .expect_err("unpopulated read must error");
    assert!(
        matches!(&err, Error::MatViewNotPopulated(name) if name == "mv"),
        "expected payload \"mv\", got {err:?}"
    );
    assert_eq!(
        err.to_string(),
        "materialized view \"mv\" has not been populated"
    );
}

#[test]
fn rename_source_with_same_named_column_rewrites_only_table_factors() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE tt (tt TIMESTAMP, sym SYMBOL, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO tt VALUES ('2026-12-11 10:15:00', 'AAA', 5)",
    );
    ok(
        &engine,
        "CREATE MATERIALIZED VIEW mvt AS SELECT tt, sym, SUM(qty) FROM tt SAMPLE BY 1h",
    );
    ok(&engine, "ALTER TABLE tt RENAME TO tt2");
    assert!(
        engine.execute("SELECT * FROM tt").is_err(),
        "old table name still resolvable after rename"
    );
    ok(
        &engine,
        "INSERT INTO tt2 VALUES ('2026-12-11 10:20:00', 'AAA', 9)",
    );
    ok(&engine, "REFRESH MATERIALIZED VIEW mvt");
    let live = "SELECT tt, sym, SUM(qty) FROM tt2 SAMPLE BY 1h";
    assert_mv_matches_live(&engine, "mvt", live);
    let defs = text_rows(
        &engine,
        "SELECT definition FROM pg_matviews WHERE matviewname = 'mvt'",
    );
    let def = defs[0][0].as_deref().expect("definition text");
    assert!(
        def.contains("FROM tt2"),
        "table factor was not retargeted: {def}"
    );
    assert!(
        def.contains("SELECT tt"),
        "same-named output column was rewritten: {def}"
    );

    // The standalone disk RENAME path fires the same hook.
    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Engine::open(dir.path()).expect("open");
    ok(&disk, "CREATE TABLE dt (dt TIMESTAMP, qty LONG)");
    ok(&disk, "INSERT INTO dt VALUES ('2026-12-11 10:15:00', 5)");
    ok(
        &disk,
        "CREATE MATERIALIZED VIEW dmv AS SELECT dt, SUM(qty) FROM dt SAMPLE BY 1h",
    );
    ok(&disk, "ALTER TABLE dt RENAME TO dt2");
    ok(&disk, "INSERT INTO dt2 VALUES ('2026-12-11 10:20:00', 9)");
    ok(&disk, "REFRESH MATERIALIZED VIEW dmv");
    assert_mv_matches_live(&disk, "dmv", "SELECT dt, SUM(qty) FROM dt2 SAMPLE BY 1h");
}

#[test]
fn catalog_populated_flag_dependencies_and_viewdefs() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW cat_mv AS {SAMPLE_QUERY}"),
    );
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW cat_unpop AS {SAMPLE_QUERY} WITH NO DATA"),
    );
    ok(&engine, "CREATE VIEW cat_v AS SELECT * FROM cat_mv");
    ok(&engine, "CREATE INDEX cat_idx ON cat_mv (sym)");

    assert_eq!(
        value_rows(
            &engine,
            "SELECT relname, relispopulated FROM pg_class \
             WHERE relname IN ('cat_mv', 'cat_unpop', 't') ORDER BY relname"
        ),
        vec![
            vec![Value::Text("cat_mv".into()), Value::Bool(true)],
            vec![Value::Text("cat_unpop".into()), Value::Bool(false)],
            vec![Value::Text("t".into()), Value::Bool(true)],
        ],
        "pg_class.relispopulated"
    );

    let deps = value_rows(
        &engine,
        "SELECT c.relname, r.relname, d.deptype FROM pg_depend d \
         JOIN pg_class c ON d.objid = c.oid \
         JOIN pg_class r ON d.refobjid = r.oid \
         WHERE d.classid = 1259 AND d.refclassid = 1259 \
           AND c.relname IN ('cat_mv', 'cat_idx', 'cat_v') \
         ORDER BY c.relname, r.relname, d.deptype",
    );
    assert_eq!(
        deps,
        vec![
            vec![
                Value::Text("cat_idx".into()),
                Value::Text("cat_mv".into()),
                Value::Text("a".into())
            ],
            vec![
                Value::Text("cat_mv".into()),
                Value::Text("t".into()),
                Value::Text("n".into())
            ],
            vec![
                Value::Text("cat_v".into()),
                Value::Text("cat_mv".into()),
                Value::Text("n".into())
            ],
        ],
        "pg_depend relation-level rows"
    );
    // The relation cast used by client reflection queries parses.
    ok(&engine, "SELECT classid::regclass FROM pg_depend LIMIT 1");

    assert_eq!(
        text_rows(
            &engine,
            "SELECT pg_get_viewdef(c.oid) FROM pg_class c WHERE c.relname = 'cat_mv'"
        ),
        vec![vec![Some(SAMPLE_QUERY.to_string())]],
        "pg_get_viewdef for a materialized view"
    );
    let vdef = text_rows(
        &engine,
        "SELECT pg_get_viewdef(c.oid) FROM pg_class c WHERE c.relname = 'cat_v'",
    );
    assert!(
        vdef[0][0]
            .as_deref()
            .is_some_and(|def| def.to_ascii_lowercase().contains("from cat_mv")),
        "pg_get_viewdef for a view: {vdef:?}"
    );
}

#[test]
fn auto_refresh_params_coalesced_paths_backoff_and_clear() {
    let engine = Engine::in_memory();
    setup_source(&engine);
    insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW amv WITH (AUTO_REFRESH = '1s') AS {SAMPLE_QUERY}"),
    );
    let initial = text_rows(&engine, "SELECT * FROM amv");

    // Parameterized execution path (prepared/bound parameters) must
    // run the statement-entry auto-refresh hook.
    insert_row(&engine, "2026-12-11 10:45:00", "BBB", 110, 7);
    // Poll via the parameterized path itself (#244b): every poll
    // iteration is an execute_params statement-entry trigger.
    wait_mv_matches_live(&engine, "amv", SAMPLE_QUERY, || {
        engine
            .execute_params("SELECT $1", &[Value::Long(1)])
            .expect("parameterized select");
    });

    // Break the definition, let the next statement fail auto-refresh
    // and install the per-view backoff, then restore the schema.
    // Poll on the fault-inject failure counter (#244b): a SELECT 1
    // trigger attempt only counts once the interval is due and the
    // refresh actually failed + installed backoff.
    ok(&engine, "ALTER TABLE t DROP COLUMN qty");
    let failures_before = esuyo_tsdb::matview_auto_refresh_failure_count();
    let fail_deadline = Instant::now() + Duration::from_secs(60);
    loop {
        ok(&engine, "SELECT 1");
        if esuyo_tsdb::matview_auto_refresh_failure_count() > failures_before {
            break;
        }
        assert!(
            Instant::now() < fail_deadline,
            "auto-refresh failure/backoff never installed"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    ok(&engine, "ALTER TABLE t ADD COLUMN qty LONG DEFAULT 5");
    insert_row(&engine, "2026-12-11 11:15:00", "CCC", 90, 3);
    // Inside the 5s failure backoff the hook must not retry/refresh.
    ok(&engine, "SELECT 1");
    let after_backoff = text_rows(&engine, "SELECT * FROM amv");
    assert_ne!(
        after_backoff, initial,
        "view should still hold pre-break contents"
    );
    assert!(
        after_backoff
            .iter()
            .all(|r| r.iter().flatten().all(|c| !c.contains("CCC"))),
        "auto-refresh retried during backoff window: {after_backoff:?}"
    );

    // Explicit REFRESH clears the backoff and repairs the view.
    ok(&engine, "REFRESH MATERIALIZED VIEW amv");
    assert_mv_matches_live(&engine, "amv", SAMPLE_QUERY);
    insert_row(&engine, "2026-12-11 12:15:00", "CCC", 120, 9);
    // Poll for the post-backoff-clear refresh effect (#244b).
    wait_mv_matches_live(&engine, "amv", SAMPLE_QUERY, || {
        let _ = engine.execute("SELECT 1");
    });
}

#[test]
fn readers_during_refresh_never_see_unlinked_generation_errors() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = std::sync::Arc::new(Engine::open(dir.path()).expect("open"));
    setup_source(&engine);
    let mut rng = Lcg(0x5EED);
    seed_random(&engine, &mut rng, 300);
    ok(
        &engine,
        &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
    );

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let start = std::sync::Arc::new(std::sync::Barrier::new(4));
    let mut readers = Vec::new();
    for _ in 0..3 {
        let eng = std::sync::Arc::clone(&engine);
        let stop = std::sync::Arc::clone(&stop);
        let start = std::sync::Arc::clone(&start);
        readers.push(std::thread::spawn(move || -> Result<usize, String> {
            start.wait();
            let mut reads = 0usize;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                match eng.execute("SELECT * FROM mv") {
                    Ok(QueryResult::Rows(_)) => reads += 1,
                    Ok(other) => return Err(format!("unexpected result: {other:?}")),
                    Err(e) => return Err(e.to_string()),
                }
            }
            Ok(reads)
        }));
    }
    start.wait();
    for _ in 0..6 {
        seed_random(&engine, &mut rng, 80);
        ok(&engine, "REFRESH MATERIALIZED VIEW mv");
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for h in readers {
        match h.join().expect("reader thread") {
            Ok(reads) => assert!(reads > 0, "reader thread performed no reads"),
            Err(e) => panic!("reader observed an error during refresh: {e}"),
        }
    }
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);
}

// ---------------------------------------------------------------------------
// Replication (manual WAL leader -> follower over the TCP streamer):
// the leader's CREATE/REFRESH replicate as staging-table data plus
// publish records; the follower serves identical contents without
// ever recomputing the defining query.
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
mod replication {
    use super::*;
    use std::sync::Arc;

    use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{AckMode, EngineOptions, ReplConfig, ReplState};

    fn repl_engine(
        root: &std::path::Path,
        role: Role,
        node: &str,
    ) -> (Arc<Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            wal_segment_bytes: 1 << 20,
            ack_mode: AckMode::Local,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("state");
        let _ = state.set_role(role);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        };
        let engine = Engine::open_with_options(root, opts).expect("engine");
        (Arc::new(engine), state)
    }

    struct Pair {
        _ldir: tempfile::TempDir,
        _rdir: tempfile::TempDir,
        leader: Arc<Engine>,
        leader_state: Arc<ReplState>,
        replica: Arc<Engine>,
        replica_state: Arc<ReplState>,
        _leader_node: NodeHandle,
        _replica_node: NodeHandle,
    }

    async fn start_pair() -> Pair {
        let ldir = tempfile::tempdir().expect("ldir");
        let rdir = tempfile::tempdir().expect("rdir");
        let secret = b"matview-test-secret".to_vec();
        let (leader, leader_state) = repl_engine(ldir.path(), Role::Leader, "leader");
        let (replica, replica_state) = repl_engine(rdir.path(), Role::Replica, "replica");
        let leader_node = start_node(
            Arc::clone(&leader),
            Arc::clone(&leader_state),
            NodeConfig {
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: None,
                allow_insecure_loopback: false,
            },
        )
        .await
        .expect("leader node");
        let laddr = leader_node
            .repl_addr()
            .expect("leader repl addr")
            .to_string();
        replica_state
            .set_leader_addr(Some(laddr.clone()))
            .expect("leader addr");
        let replica_node = start_node(
            Arc::clone(&replica),
            Arc::clone(&replica_state),
            NodeConfig {
                secret: Some(secret.clone()),
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: Some(laddr),
                allow_insecure_loopback: false,
            },
        )
        .await
        .expect("replica node");
        Pair {
            _ldir: ldir,
            _rdir: rdir,
            leader,
            leader_state,
            replica,
            replica_state,
            _leader_node: leader_node,
            _replica_node: replica_node,
        }
    }

    fn wait_mv_rows(engine: &Engine, mv: &str, timeout: Duration) -> Vec<Vec<Option<String>>> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Ok(QueryResult::Rows(rs)) = engine.execute(&format!("SELECT * FROM {mv}")) {
                let mut rows = rs.to_text_rows();
                rows.sort();
                return rows;
            }
            assert!(
                Instant::now() < deadline,
                "matview {mv} never appeared on follower"
            );
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    /// Round-2 R2-H1 in replica mode: the WAL apply path calls the same
    /// publish swap, so a REFRESH that retires the promoted handle breaks
    /// reads on both leader and follower. 20 reads each after REFRESH.
    #[tokio::test(flavor = "multi_thread")]
    async fn refresh_then_twenty_reads_replica() {
        let pair = start_pair().await;
        let leader: &Engine = &pair.leader;
        setup_source(leader);
        insert_row(leader, "2026-12-11 10:05:00", "AAA", 100, 5);
        insert_row(leader, "2026-12-11 11:05:00", "BBB", 90, 7);
        ok(
            leader,
            &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
        );
        ok(leader, "REFRESH MATERIALIZED VIEW mv");
        assert!(
            pair.replica_state
                .wait_for_seq(pair.leader_state.applied_seq(), Duration::from_secs(15)),
            "follower never caught up after REFRESH"
        );
        let expected = text_rows(leader, SAMPLE_QUERY);
        assert!(!expected.is_empty(), "view must have published rows");
        for i in 0..20 {
            assert_eq!(
                text_rows(leader, "SELECT * FROM mv"),
                expected,
                "leader read {i} after replicated REFRESH"
            );
            assert_eq!(
                wait_mv_rows(&pair.replica, "mv", Duration::from_secs(15)),
                expected,
                "replica read {i} after replicated REFRESH"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn leader_refresh_replicates_to_follower() {
        let pair = start_pair().await;
        let leader: &Engine = &pair.leader;
        setup_source(leader);
        let mut rng = Lcg(99);
        seed_random(leader, &mut rng, 120);
        ok(
            leader,
            &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
        );

        assert!(
            pair.replica_state
                .wait_for_seq(pair.leader_state.applied_seq(), Duration::from_secs(15)),
            "follower never caught up after CREATE MATERIALIZED VIEW"
        );
        let on_leader = text_rows(leader, "SELECT * FROM mv");
        let on_replica = wait_mv_rows(&pair.replica, "mv", Duration::from_secs(15));
        assert_eq!(on_replica, on_leader, "follower CREATE contents diverged");

        // Append + refresh on the leader only; the follower must
        // converge on the new contents from replicated data.
        seed_random(leader, &mut rng, 60);
        ok(leader, "REFRESH MATERIALIZED VIEW mv");
        assert!(
            pair.replica_state
                .wait_for_seq(pair.leader_state.applied_seq(), Duration::from_secs(15)),
            "follower never caught up after REFRESH"
        );
        let on_leader = text_rows(leader, "SELECT * FROM mv");
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let on_replica = wait_mv_rows(&pair.replica, "mv", Duration::from_secs(15));
            if on_replica == on_leader {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "follower REFRESH contents diverged"
            );
            std::thread::sleep(Duration::from_millis(50));
        }

        // Drop replicates too.
        ok(leader, "DROP MATERIALIZED VIEW mv");
        assert!(
            pair.replica_state
                .wait_for_seq(pair.leader_state.applied_seq(), Duration::from_secs(15)),
            "follower never caught up after DROP MATERIALIZED VIEW"
        );
        assert!(
            pair.replica.execute("SELECT * FROM mv").is_err(),
            "dropped matview still readable on follower"
        );
    }

    #[test]
    fn wal_replay_cleans_uncommitted_staging_table() {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let (engine, state) = repl_engine(dir.path(), Role::Leader, "replay-leader");
            setup_source(&engine);
            insert_row(&engine, "2026-12-11 10:15:00", "AAA", 100, 5);
            ok(
                &engine,
                &format!("CREATE MATERIALIZED VIEW mv AS {SAMPLE_QUERY}"),
            );
            // WAL records of an interrupted staging build: CreateTable +
            // Append for a staging physical table with no publish record.
            ok(
                &engine,
                "CREATE TABLE __mvstage_src_424242_0 (ts TIMESTAMP, qty LONG)",
            );
            ok(
                &engine,
                "INSERT INTO __mvstage_src_424242_0 VALUES ('2026-12-11 10:00:00', 7)",
            );
            // A crash leaves the persisted applied watermark behind the
            // WAL, so reopen replays every record including the orphan.
            // Rewind while the engine still owns the writer claim
            // (#617: after drop(engine) the state is retired).
            state
                .force_set_applied_persisted(0)
                .expect("rewind applied");
            drop(engine);
            drop(state);
        }
        let (engine, _state) = repl_engine(dir.path(), Role::Leader, "replay-leader");
        // The committed matview survived replay.
        assert!(
            !text_rows(&engine, "SELECT * FROM mv").is_empty(),
            "live matview lost after WAL replay cleanup"
        );
        // The uncommitted staging table was removed from catalog + disk.
        assert!(
            engine
                .execute("SELECT * FROM __mvstage_src_424242_0")
                .is_err(),
            "orphaned staging table still queryable after replay"
        );
        fn find_name(root: &std::path::Path, needle: &str, out: &mut Vec<std::path::PathBuf>) {
            let Ok(rd) = std::fs::read_dir(root) else {
                return;
            };
            for e in rd.flatten() {
                if e.file_name().to_string_lossy() == needle {
                    out.push(e.path());
                }
                if e.path().is_dir() {
                    find_name(&e.path(), needle, out);
                }
            }
        }
        fn any_staging_path(root: &std::path::Path) -> bool {
            let Ok(rd) = std::fs::read_dir(root) else {
                return false;
            };
            for e in rd.flatten() {
                let path = e.path();
                if e.file_name()
                    .to_string_lossy()
                    .starts_with("__mvstage_src_")
                {
                    return true;
                }
                if path.is_dir() && any_staging_path(&path) {
                    return true;
                }
            }
            false
        }
        let mut found = Vec::new();
        find_name(dir.path(), "__mvstage_src_424242_0", &mut found);
        assert!(
            found.is_empty(),
            "orphaned staging directory survived WAL replay: {found:?}"
        );
        // The live matview's staging-named physical directory is kept.
        assert!(
            any_staging_path(dir.path()),
            "live matview physical directory was wrongly deleted"
        );
    }
}
