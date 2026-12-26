//! Issue #360: TEXT var-column corruption after a committed explicit
//! transaction with a multi-date INSERT followed by plain INSERTs into
//! the same dates (the auto-seal tail merge copied dictionary-reference
//! records verbatim into a differently laid-out blob), and PITR
//! restores returning wrong tag values. The deterministic unit proof
//! for the tail merge itself is `merge_tail_expands_text_var_references`
//! in `src/cluster.rs`; these tests drive the shrunk seed-69 plan and
//! a PITR restore through a real pgwire session (the same surface the
//! hunt harness used) plus the public ops surface.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::ops::{archive_wal_segments, backup_online, restore_backup_until};
use esuyo_tsdb::pg::{AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplMode, ReplState, Role};
use tokio_postgres::{Client, Config, NoTls};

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

fn all_rows(engine: &Engine) -> Vec<Vec<Option<String>>> {
    text_rows(
        engine,
        "SELECT ts, sym, px, qty, rid, tag FROM t ORDER BY rid",
    )
}

async fn start_pg(engine: Arc<Engine>) -> (Client, ServerHandle) {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg).await.expect("start");
    let addr = server.local_addr();
    let mut ccfg = Config::new();
    ccfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo")
        .application_name("text_var_360");
    let (client, connection) = ccfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, server)
}

async fn sql(client: &Client, text: &str) {
    client
        .simple_query(text)
        .await
        .unwrap_or_else(|e| panic!("statement failed: {text}\nerror: {e}"));
}

async fn rid_tags(client: &Client) -> Vec<(String, String)> {
    let msgs = client
        .simple_query("SELECT rid, tag FROM t ORDER BY rid")
        .await
        .expect("select rid/tag");
    msgs.into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some((
                r.get(0).expect("rid").to_string(),
                r.get(1).expect("tag").to_string(),
            )),
            _ => None,
        })
        .collect()
}

const CREATE_T: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, \
    qty LONG, rid LONG, tag TEXT) CLUSTER BY (sym)";

const EXPECTED_TAGS: &[(&str, &str)] = &[
    ("9", "t9"),
    ("10", "t10"),
    ("11", "t11"),
    ("12", "t12"),
    ("22", "t9"),
    ("23", "t10"),
    ("24", "t11"),
    ("25", "t12"),
    ("26", "t0"),
    ("27", "t1"),
    ("28", "t2"),
];

/// The shrunk seed-69 plan (`hunt356.py replay --plan evidence/shrunk69.json`):
/// one explicit transaction (UPDATE, multi-date INSERT, UPDATE), then two
/// plain multi-date INSERTs reusing tag values across dates. Returns the
/// WAL seq observed mid-transaction (staged, pre-commit).
async fn run_seed69(client: &Client) {
    sql(client, "BEGIN").await;
    sql(client, "UPDATE t SET qty = qty + 1 WHERE rid % 3 = 2").await;
    sql(
        client,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-08 14:03:57', 'MSFT', 2.25, 9, 9, 't9'), \
         ('2026-03-07 10:10:10', 'GOOG', 2.5, 10, 10, 't10'), \
         ('2026-03-09 11:17:23', 'X', 2.75, 11, 11, 't11'), \
         ('2026-03-09 12:24:36', 'AAPL', 3.0, 12, 12, 't12')",
    )
    .await;
    sql(client, "UPDATE t SET qty = qty + 1 WHERE rid % 5 = 2").await;
    sql(client, "COMMIT").await;
    sql(
        client,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-09 12:34:46', 'GOOG', 5.5, 22, 22, 't9'), \
         ('2026-03-06 13:41:59', 'X', 5.75, 23, 23, 't10')",
    )
    .await;
    sql(
        client,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-09 14:48:12', 'AAPL', 6.0, 24, 24, 't11'), \
         ('2026-03-10 10:55:25', 'MSFT', 6.25, 25, 25, 't12'), \
         ('2026-03-09 11:02:38', 'GOOG', 6.5, 26, 26, 't0'), \
         ('2026-03-10 12:09:51', 'X', 6.75, 27, 27, 't1'), \
         ('2026-03-10 13:16:04', 'AAPL', 7.0, 28, 28, 't2')",
    )
    .await;
}

#[tokio::test]
async fn seed69_plan_reads_exact_after_auto_seal_and_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Arc::new(Engine::open(&root).expect("open"));
        ok(&engine, CREATE_T);
        let (client, _srv) = start_pg(Arc::clone(&engine)).await;
        run_seed69(&client).await;
        // The 2026-03-10 rows trigger the background auto-seal of the
        // older partitions; the 2026-03-09 seal is the one whose tail
        // merge corrupted the tag pair on the unfixed code.
        let part = root.join("2026.03.09").join("t");
        let _ = esuyo_tsdb::bg_seal::wait_for_seal(
            &part,
            esuyo_tsdb::Date::parse("2026.03.09").expect("date"),
            Duration::from_secs(15),
        );
        let _ = esuyo_tsdb::bg_seal::wait_all_settled_bounded(&root, Duration::from_secs(15));
        let got = rid_tags(&client).await;
        let want: Vec<(String, String)> = EXPECTED_TAGS
            .iter()
            .map(|(r, t)| (r.to_string(), t.to_string()))
            .collect();
        assert_eq!(
            got, want,
            "seed-69 rows must read byte-exact after the auto-seal (N=11)"
        );
        drop(client);
    }
    // Restart exact: reopening the same tree re-validates every pair.
    let engine = Engine::open(&root).expect("reopen");
    let rows = text_rows(&engine, "SELECT rid, tag FROM t ORDER BY rid");
    let got: Vec<(String, String)> = rows
        .iter()
        .map(|r| (r[0].clone().expect("rid"), r[1].clone().expect("tag")))
        .collect();
    let want: Vec<(String, String)> = EXPECTED_TAGS
        .iter()
        .map(|(r, t)| (r.to_string(), t.to_string()))
        .collect();
    assert_eq!(got, want, "seed-69 rows must read byte-exact after restart");
}

fn repl_leader(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        mode: ReplMode::Manual,
        node_id: "leader-text-var-360".to_string(),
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

#[tokio::test]
async fn pitr_restores_text_var_byte_exact_inside_and_after_tx() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let data = root.join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-06 10:00:00', 'AAPL', 1.0, 1, 1, 'base1'), \
         ('2026-03-07 10:00:00', 'MSFT', 2.0, 2, 2, 'base2')",
    );

    let backup = root.join("backup");
    let report = backup_online(&leader, &backup, &Default::default()).expect("base backup");
    let base_seq = report.wal_seq.expect("base wal_seq");
    let base_rows = all_rows(&leader);

    let (client, _srv) = start_pg(Arc::clone(&leader)).await;
    sql(&client, "BEGIN").await;
    let inside_tx_seq = state.applied_seq();
    sql(&client, "UPDATE t SET qty = qty + 1 WHERE rid % 3 = 2").await;
    sql(
        &client,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-08 14:03:57', 'MSFT', 2.25, 9, 9, 't9'), \
         ('2026-03-07 10:10:10', 'GOOG', 2.5, 10, 10, 't10'), \
         ('2026-03-09 11:17:23', 'X', 2.75, 11, 11, 't11'), \
         ('2026-03-09 12:24:36', 'AAPL', 3.0, 12, 12, 't12')",
    )
    .await;
    sql(&client, "UPDATE t SET qty = qty + 1 WHERE rid % 5 = 2").await;
    sql(&client, "COMMIT").await;
    let after_tx_seq = state.applied_seq();
    assert!(
        after_tx_seq > inside_tx_seq && inside_tx_seq >= base_seq,
        "tx must advance the WAL past the base seq"
    );
    let after_tx_rows = all_rows(&leader);

    // Plain inserts reusing tag values, crossing into a newer date.
    sql(
        &client,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-09 12:34:46', 'GOOG', 5.5, 22, 22, 't9'), \
         ('2026-03-09 14:48:12', 'AAPL', 6.0, 24, 24, 't11'), \
         ('2026-03-10 10:55:25', 'MSFT', 6.25, 25, 25, 't12')",
    )
    .await;
    let after_seq = state.applied_seq();
    let expected_all = all_rows(&leader);
    drop(client);

    let archive = root.join("wal-archive");
    let copied = archive_wal_segments(&data.join("wal"), &archive).expect("archive wal");
    assert!(copied.copied > 0, "archive copied nothing");

    // Inside the transaction: staged rows stay invisible.
    let pitr_in = root.join("pitr-inside");
    restore_backup_until(&backup, &pitr_in, &archive, inside_tx_seq)
        .expect("pitr to inside-tx seq");
    let engine = Engine::open(&pitr_in).expect("open pitr-inside");
    assert_eq!(
        all_rows(&engine),
        base_rows,
        "PITR inside the tx must show exactly the base state"
    );
    drop(engine);

    // After the transaction commits: every column byte-exact.
    let pitr_tx = root.join("pitr-after-tx");
    restore_backup_until(&backup, &pitr_tx, &archive, after_tx_seq).expect("pitr to after-tx seq");
    let engine = Engine::open(&pitr_tx).expect("open pitr-after-tx");
    assert_eq!(
        all_rows(&engine),
        after_tx_rows,
        "PITR after the tx must restore every column byte-exact"
    );
    drop(engine);

    // After the follow-up plain inserts: still byte-exact.
    let pitr_all = root.join("pitr-all");
    restore_backup_until(&backup, &pitr_all, &archive, after_seq).expect("pitr to final seq");
    let engine = Engine::open(&pitr_all).expect("open pitr-all");
    assert_eq!(
        all_rows(&engine),
        expected_all,
        "PITR to the final seq must restore every column byte-exact"
    );
}

/// Issue #403: PITR replay schedules the sealed partitions'
/// background builds as it applies `SealPartition` records; the
/// LAST such publish can still be in flight when the replay loop
/// ends. `restore_backup_until` must settle those publishes before
/// it removes the scaffolding WAL and runs verify-data, or verify
/// races the publish flip (root `.layout` of the new generation
/// read against the superseded generation, which the publish then
/// deletes mid-scan) and refuses a restored tree whose rows are
/// already exact — the ~1-in-10 FULL-suite flake.
///
/// Deterministic form: park the LAST 2026.03.09 seal job at its
/// pre-publish pause (point 3, scoped to the 2026.03.09 partition
/// root, first matching job skipped) and assert the restore thread
/// does not report success while that publish is unsettled. On the
/// pre-fix code the restore completes during the park (verify sees
/// the consistent pre-publish generation and returns Ok) — this
/// test fails. After release, the fixed restore settles the publish
/// and the restored rows are exact. The bulk rows land in the
/// transaction, so the leader's first 03-09 seal build (150k
/// rows) is still running when the tiny follow-up INSERT
/// appends and its post-append round logs a second
/// SealPartition for 03-09 (the partition has no parted index
/// yet): the WAL carries two 03-09 seal records and replay
/// schedules two publishes. The pause is armed BEFORE the restore
/// starts and the hook itself skips the first matching publish
/// (#488): parking depends only on job order at the checkpoint,
/// never on a poller observing the first publish (`.layout`
/// body_rows=150000) and arming before the second build finishes —
/// the race that lost the park under FULL-suite load.
#[tokio::test]
async fn pitr_restore_waits_for_replay_seal_publish_before_reporting() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let data = root.join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-06 10:00:00', 'AAPL', 1.0, 1, 1, 'base1'), \
         ('2026-03-07 10:00:00', 'MSFT', 2.0, 2, 2, 'base2')",
    );
    let backup = root.join("backup");
    let report = backup_online(&leader, &backup, &Default::default()).expect("base backup");
    let _base_seq = report.wal_seq.expect("base wal_seq");

    let (client, _srv) = start_pg(Arc::clone(&leader)).await;
    sql(&client, "BEGIN").await;
    // Transaction: two older-date rows plus 150k rows on
    // 2026.03.09 (rid 1000..=150999, tag bulk{i%7}).
    let syms = ["AAPL", "MSFT", "GOOG", "X"];
    let mut bulk = String::from(
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-08 14:03:57', 'MSFT', 2.25, 9, 9, 't9'), \
         ('2026-03-07 10:10:10', 'GOOG', 2.5, 10, 10, 't10')",
    );
    for i in 0..150_000u64 {
        bulk.push_str(&format!(
            ", ('2026-03-09 11:17:23', '{}', 1.5, {}, {}, 'bulk{}')",
            syms[(i % 4) as usize],
            1000 + i,
            1000 + i,
            i % 7
        ));
    }
    sql(&client, &bulk).await;
    sql(&client, "COMMIT").await;
    // Tiny multi-date plain INSERT: its pre-append round logs
    // the first 2026.03.09 SealPartition (fence 150_000 rows);
    // that build is still running when the append lands, so
    // the post-append round finds 03-09 still without a parted
    // index and logs a second one (fence 150_002). The WAL
    // therefore carries two SealPartition records for
    // 2026.03.09 and replay schedules two publishes for it —
    // the same pair that races verify in the #403 flake (the
    // original test's two flips to gen-000001/gen-000002).
    sql(
        &client,
        "INSERT INTO t (ts, sym, px, qty, rid, tag) VALUES \
         ('2026-03-09 12:34:46', 'GOOG', 5.5, 22, 22, 't9'), \
         ('2026-03-10 10:55:25', 'MSFT', 6.25, 25, 999999, 't12')",
    )
    .await;
    let after_seq = state.applied_seq();
    drop(client);

    let archive = root.join("wal-archive");
    let copied = archive_wal_segments(&data.join("wal"), &archive).expect("archive wal");
    assert!(copied.copied > 0, "archive copied nothing");

    let dest = root.join("pitr-all");
    let dest09 = dest.join("2026.03.09").join("t");
    // #488: arm BEFORE the restore starts, scoped to the 2026.03.09
    // partition root with the first matching publish skipped, so the
    // LAST 03-09 job parks at its pre-publish pause regardless of
    // scheduling. Hold the #453 serialization lock for the whole
    // park: the hook state is process-global and the park occupies
    // the single bg-seal worker.
    let _serial = esuyo_tsdb::bg_seal::serial366_lock();
    esuyo_tsdb::bg_seal::set_pause_for_root_skipping(3, Some(&dest09), 1);
    let (tx, rx) = std::sync::mpsc::channel();
    let (b2, d2, a2) = (backup.clone(), dest.clone(), archive.clone());
    let restore_thread = std::thread::spawn(move || {
        let r = restore_backup_until(&b2, &d2, &a2, after_seq);
        let _ = tx.send(r);
    });

    assert!(
        esuyo_tsdb::bg_seal::wait_pause(3, Duration::from_secs(60)),
        "last 2026.03.09 replay seal never reached the pre-publish park"
    );
    // The parked job must be the LAST one: the first 03-09 publish
    // (body_rows=150000) has landed, the second has not.
    let layout09 = dest09.join(".layout");
    let parked_body_rows: Option<u64> = std::fs::read_to_string(&layout09)
        .ok()
        .and_then(|text| text.split_whitespace().nth(2).and_then(|s| s.parse().ok()));
    assert_eq!(
        parked_body_rows,
        Some(150_000),
        "parked seal must be the last 2026.03.09 job (first publish landed, N=1)"
    );
    // While the publish is parked unsettled, a correct restore
    // must still be waiting (its settle barrier), not done.
    let first = rx.recv_timeout(Duration::from_millis(500));
    esuyo_tsdb::bg_seal::release_pause();
    let (finished_while_parked, restored) = match first {
        Ok(r) => (true, r),
        Err(_) => (
            false,
            rx.recv_timeout(Duration::from_secs(60))
                .expect("restore thread never reported after pause release"),
        ),
    };
    let _ = restore_thread.join();
    assert!(
        !finished_while_parked,
        "PITR restore reported success while a replay-scheduled seal publish \
         was still unsettled (issue #403 verify/publish race)"
    );
    restored.expect("pitr restore after settle");

    let engine = Engine::open(&dest).expect("open pitr-all");
    let counts = text_rows(&engine, "SELECT count(*) FROM t");
    assert_eq!(
        counts,
        vec![vec![Some("150006".to_string())]],
        "restored row count must be exact (N=150006)"
    );
    let spot = text_rows(
        &engine,
        "SELECT rid, tag FROM t WHERE rid IN (22, 1000, 150999, 999999) ORDER BY rid",
    );
    let got: Vec<(String, String)> = spot
        .iter()
        .map(|r| (r[0].clone().expect("rid"), r[1].clone().expect("tag")))
        .collect();
    assert_eq!(
        got,
        vec![
            ("22".to_string(), "t9".to_string()),
            ("1000".to_string(), "bulk0".to_string()),
            ("150999".to_string(), format!("bulk{}", 149999 % 7)),
            ("999999".to_string(), "t12".to_string()),
        ],
        "restored spot rows must be byte-exact (N=4)"
    );
}
