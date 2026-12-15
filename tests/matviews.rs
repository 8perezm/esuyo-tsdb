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

fn setup_source(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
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
        matches!(err, Error::MatViewNotPopulated(ref m) if m.contains("has not been populated")),
        "expected MatViewNotPopulated(55000), got {err:?}"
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
    std::thread::sleep(Duration::from_millis(1200));
    ok(&engine, "SELECT 1");
    assert_mv_matches_live(&engine, "mv", SAMPLE_QUERY);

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
}
