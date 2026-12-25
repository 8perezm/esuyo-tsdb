//! #447 regression tests: `COMPRESS TABLE` must not stall writes
//! for the whole encode.
//!
//! - Follower `apply()` of a CompressPartition record returns after
//!   scheduling the background compress (it used to encode
//!   synchronously inside apply); the publish lands shortly after
//!   and replays skip on the exact expected descriptor.
//! - On the replicated leader, writes flow while COMPRESS predicts
//!   and while its background publish runs (gate released).
//! - Standalone, same-table INSERTs to other partitions flow during
//!   the encode (no AccessExclusive hold).
//! - Divergence fence: a replica whose source bytes differ from the
//!   leader's (same descriptor, forged Append value) — or a record
//!   with a forged codec expectation — never publishes a compressed
//!   generation.
//!
//! Negative control: on the pre-fix tree the follower-apply timing
//! assertion and both write-flow assertions fail for the stall
//! reason (the measurement harness `compress_stall_447_probe`
//! recorded follower apply 348 ms at 200k rows and leader writes
//! blocked 0.7-4.7 s at 200k-800k).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Date, Engine, EngineOptions, RecordKind, ReplConfig, ReplState};

const DAY11: &str = "2026-12-11";
const DAY12: &str = "2026-12-12";
const TXT: &str = "compress-stall-447-text-payload-0123456789-abcdefghij-klmnop";
const COMPRESS_SQL: &str = "COMPRESS TABLE t FOR DATE '2026-12-11'";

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

fn count_t(engine: &Engine) -> String {
    text_rows(engine, "SELECT count(*) FROM t")[0][0]
        .clone()
        .expect("count cell")
}

fn ts_on(day: &str, secs: i64) -> String {
    let s = secs.rem_euclid(86_400);
    format!("{day} {:02}:{:02}:{:02}", s / 3600, (s % 3600) / 60, s % 60)
}

fn seed(engine: &Engine, table: &str, day: &str, rows: i64, n_base: i64) {
    let mut i: i64 = 0;
    while i < rows {
        let end = (i + 2000).min(rows);
        let mut values = String::new();
        for n in i..end {
            if !values.is_empty() {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('{}', 'S{}', {}, {}, {}, '{}')",
                ts_on(day, n),
                n % 37,
                n_base + n,
                (n_base + n) * 3 + 1,
                100.0 + (n % 100) as f64 * 0.01,
                TXT
            ));
        }
        ok(engine, &format!("INSERT INTO {table} VALUES {values}"));
        i = end;
    }
}

fn setup(engine: &Engine, rows: i64) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, x LONG, px DOUBLE, txt TEXT)",
    );
    ok(
        engine,
        "CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, n LONG, x LONG, px DOUBLE, txt TEXT)",
    );
    seed(engine, "t", DAY11, rows, 10_000_000);
    seed(engine, "t", DAY12, 7, -1);
    seed(engine, "u", DAY11, 1, -2);
    engine
        .close_partition("t", Date::new(2026, 12, 11).expect("date"))
        .expect("close day11");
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
        ..Default::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("open engine");
    (Arc::new(engine), state)
}

fn live_gen(root: &Path, date: &str, table: &str) -> PathBuf {
    // On-disk date dirs use dots (`2026.12.11`), SQL dates dashes.
    let part = root.join(date.replace('-', ".")).join(table);
    let current = std::fs::read_to_string(part.join("CURRENT"))
        .expect("CURRENT marker")
        .trim()
        .to_string();
    part.join(current)
}

fn has_manifest(root: &Path, date: &str) -> bool {
    let part = root.join(date.replace('-', ".")).join("t");
    if !part.join("CURRENT").is_file() {
        return false;
    }
    live_gen(root, date, "t").join(".compression").is_file()
}

fn wait_manifest(root: &Path, date: &str, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if has_manifest(root, date) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    has_manifest(root, date)
}

/// Follower apply must not encode synchronously: at 300k rows the
/// pre-fix apply took ~0.5 s (debug); the scheduled apply returns
/// in milliseconds, the publish lands right after, behind-records
/// apply, and a replay of the same record skips on the exact
/// expected descriptor.
#[test]
fn follower_compress_apply_returns_without_encoding() {
    let rows: i64 = 300_000;
    let ldir = tempfile::tempdir().expect("leader dir");
    let rdir = tempfile::tempdir().expect("replica dir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    setup(&leader, rows);
    ok(&leader, COMPRESS_SQL);
    assert!(
        wait_manifest(ldir.path(), DAY11, Duration::from_secs(60)),
        "leader must publish the compressed generation"
    );
    ok(
        &leader,
        &format!(
            "INSERT INTO t VALUES ('{}', 'S9', 77000, 77000, 3.5, '{TXT}')",
            ts_on(DAY12, 40_000)
        ),
    );
    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 100_000).expect("read leader wal");
    let idx = records
        .iter()
        .position(|r| matches!(r.kind, RecordKind::CompressPartition { .. }))
        .expect("compress record in WAL");

    let (replica, _rstate) = repl_engine(rdir.path(), Role::Replica, "replica");
    for rec in &records[..idx] {
        replica.apply_log_record(rec).expect("replica replay");
    }
    let t0 = Instant::now();
    replica
        .apply_log_record(&records[idx])
        .expect("follower compress apply");
    let apply_ms = t0.elapsed().as_millis() as u64;
    assert!(
        apply_ms < 250,
        "follower compress apply took {apply_ms} ms at {rows} rows; \
         apply must schedule the background build, not encode (pre-fix ~500 ms)"
    );
    assert!(
        wait_manifest(rdir.path(), DAY11, Duration::from_secs(60)),
        "background compress must publish on the follower"
    );
    // Records queued behind the compress record apply normally.
    for rec in &records[idx + 1..] {
        replica.apply_log_record(rec).expect("behind-record apply");
    }
    assert_eq!(count_t(&replica), count_t(&leader), "row counts converge");
    // Replay of the same record after publish: exact-post skip, Ok.
    replica
        .apply_log_record(&records[idx])
        .expect("replay of published compress record must skip Ok");
    assert_eq!(count_t(&replica), count_t(&leader));
}

/// Leader writes flow while COMPRESS TABLE runs: an INSERT issued
/// mid-statement completes long before the statement finishes
/// (pre-fix it waited the predict+apply encodes under the gate).
#[test]
fn leader_writes_flow_during_compress() {
    let rows: i64 = 300_000;
    let dir = tempfile::tempdir().expect("leader dir");
    let (leader, _lstate) = repl_engine(dir.path(), Role::Leader, "leader");
    setup(&leader, rows);

    let done = Arc::new(AtomicBool::new(false));
    let engine2 = Arc::clone(&leader);
    let done2 = Arc::clone(&done);
    let handle = std::thread::spawn(move || {
        let r = engine2.execute(COMPRESS_SQL);
        done2.store(true, Ordering::SeqCst);
        r
    });
    std::thread::sleep(Duration::from_millis(200));
    let t0 = Instant::now();
    ok(
        &leader,
        &format!("INSERT INTO u VALUES ('{DAY11} 10:00:00', 'S1', 424242, 424242, 1.5, '{TXT}')"),
    );
    let insert_ms = t0.elapsed().as_millis() as u64;
    let compress_still_running = !done.load(Ordering::SeqCst);
    assert!(
        insert_ms < 1000,
        "leader INSERT during COMPRESS took {insert_ms} ms (pre-fix: blocked for the encodes)"
    );
    assert!(
        compress_still_running,
        "leader INSERT returned only after COMPRESS finished (pre-fix gate hold)"
    );
    let stmt = handle.join().expect("compress thread");
    stmt.unwrap_or_else(|e| panic!("leader COMPRESS failed: {e}"));
    assert!(
        wait_manifest(dir.path(), DAY11, Duration::from_secs(60)),
        "leader publish must land"
    );
}

/// Standalone: same-table INSERT to another partition flows during
/// the encode (pre-fix: AccessExclusive held for the statement).
#[test]
fn standalone_inserts_flow_during_compress() {
    let rows: i64 = 300_000;
    let dir = tempfile::tempdir().expect("standalone dir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    setup(&engine, rows);

    let done = Arc::new(AtomicBool::new(false));
    let engine2 = Arc::clone(&engine);
    let done2 = Arc::clone(&done);
    let handle = std::thread::spawn(move || {
        let r = engine2.execute(COMPRESS_SQL);
        done2.store(true, Ordering::SeqCst);
        r
    });
    std::thread::sleep(Duration::from_millis(200));
    let t0 = Instant::now();
    ok(
        &engine,
        &format!(
            "INSERT INTO t VALUES ('{}', 'S1', 434343, 434343, 1.5, '{TXT}')",
            ts_on(DAY12, 50_000)
        ),
    );
    let insert_ms = t0.elapsed().as_millis() as u64;
    let compress_still_running = !done.load(Ordering::SeqCst);
    assert!(
        insert_ms < 1000,
        "standalone same-table INSERT during COMPRESS took {insert_ms} ms (pre-fix: AccessExclusive wait)"
    );
    assert!(
        compress_still_running,
        "standalone INSERT returned only after COMPRESS finished (pre-fix lock hold)"
    );
    let stmt = handle.join().expect("compress thread");
    stmt.unwrap_or_else(|e| panic!("standalone COMPRESS failed: {e}"));
    assert!(
        wait_manifest(dir.path(), DAY11, Duration::from_secs(60)),
        "standalone publish must land"
    );
}

/// Forge the first day11 Append's first `n` value (+999_999) in
/// place; returns whether a value was forged. Handles a bare Append
/// and a Batch wrapping one. Schema order is (ts, sym, n, x, px, txt).
fn forge_first_day11_n_value(kind: &mut RecordKind) -> bool {
    use esuyo_tsdb::ColumnData;
    fn forge_append(table: &str, date: &Date, columns: &mut [ColumnData]) -> bool {
        if table != "t" || date.to_string() != "2026.12.11" {
            return false;
        }
        match columns.get_mut(2) {
            Some(ColumnData::Long(values)) if !values.is_empty() => {
                values[0] += 999_999;
                true
            }
            _ => false,
        }
    }
    match kind {
        RecordKind::Append {
            table,
            date,
            columns,
            ..
        } => forge_append(table, date, columns),
        RecordKind::Batch { entries } => entries.iter_mut().any(|entry| match entry {
            RecordKind::Append {
                table,
                date,
                columns,
                ..
            } => forge_append(table, date, columns),
            _ => false,
        }),
        _ => false,
    }
}

/// Divergence fence: forge one column value in the replica's WAL
/// prefix (same rows, same zero descriptor for a plain-raw
/// partition) and apply the leader's honest compress record. The
/// replica must never publish a compressed generation built from
/// the divergent bytes. Also: a forged codec expectation on an
/// honest replica never publishes. (On the pre-fix tree both cases
/// fence synchronously inside apply with CorruptLog; the bg path
/// fences by refusing to publish, so this test accepts either
/// refusal shape but requires no manifest in both.)
#[test]
fn divergent_compress_never_publishes() {
    // 200k rows: the `n` column (1.6 MB) is above the suite's 1 MiB
    // encode threshold, so its container is covered by codec_crc.
    // (Below the threshold every column falls back to Raw and the
    // codec covers no column bytes — a pre-existing blind spot main
    // shares, documented at the #207 supersession pins.)
    let rows: i64 = 200_000;
    let ldir = tempfile::tempdir().expect("leader dir");
    let (leader, lstate) = repl_engine(ldir.path(), Role::Leader, "leader");
    setup(&leader, rows);
    ok(&leader, COMPRESS_SQL);
    assert!(wait_manifest(ldir.path(), DAY11, Duration::from_secs(60)));
    let wal = lstate.wal().expect("leader wal");
    let records = wal.read_from(0, 100_000).expect("read leader wal");
    let idx = records
        .iter()
        .position(|r| matches!(r.kind, RecordKind::CompressPartition { .. }))
        .expect("compress record in WAL");

    // Case 1: divergent source bytes, honest record. Divergence is
    // injected through the WAL prefix (one forged `n` value in an
    // early day11 Append): on-disk flips would be overwritten by
    // the replica writer's flush, which is exactly why the attack
    // must go through the log. Rows and the all-zero plain-raw
    // source descriptor are unchanged; only content differs.
    {
        let rdir = tempfile::tempdir().expect("replica dir");
        let (replica, _rs) = repl_engine(rdir.path(), Role::Replica, "replica");
        let mut forged_any = false;
        for rec in &records[..idx] {
            let mut rec = rec.clone();
            if !forged_any {
                forged_any = forge_first_day11_n_value(&mut rec.kind);
            }
            replica.apply_log_record(&rec).expect("replica replay");
        }
        assert!(forged_any, "case 1 must forge one day11 Append value (N=1)");

        let applied = replica.apply_log_record(&records[idx]);
        match &applied {
            Ok(()) => {
                // Bg path: the job must refuse to publish and record
                // its fence failure as a settled error.
                let deadline = Instant::now() + Duration::from_secs(15);
                while esuyo_tsdb::bg_compress::settled_error(rdir.path()).is_none()
                    && Instant::now() < deadline
                    && !has_manifest(rdir.path(), DAY11)
                {
                    std::thread::sleep(Duration::from_millis(50));
                }
                assert!(
                    !has_manifest(rdir.path(), DAY11),
                    "divergent source must never publish a compressed generation"
                );
                let settled = esuyo_tsdb::bg_compress::settled_error(rdir.path())
                    .expect("bg compress must record the codec fence failure");
                assert!(
                    settled.contains("codec_crc"),
                    "settled error must name the codec fence, got: {settled}"
                );
                // Replay must also never publish (no silent skip-as-
                // published): schedule again, still no manifest.
                let _ = replica.apply_log_record(&records[idx]);
                std::thread::sleep(Duration::from_secs(3));
                assert!(
                    !has_manifest(rdir.path(), DAY11),
                    "divergent source must never publish on replay either"
                );
            }
            Err(e) => {
                // Synchronous fence (pre-fix shape): still refused.
                assert!(
                    format!("{e}").contains("CompressPartition"),
                    "fence must name CompressPartition, got: {e}"
                );
                assert!(!has_manifest(rdir.path(), DAY11));
            }
        }
    }

    // Case 2: honest source, forged codec expectation.
    {
        let rdir = tempfile::tempdir().expect("replica dir");
        let (replica, _rs) = repl_engine(rdir.path(), Role::Replica, "replica");
        for rec in &records[..idx] {
            replica.apply_log_record(rec).expect("replica replay");
        }
        let mut forged = records[idx].clone();
        match &mut forged.kind {
            RecordKind::CompressPartition {
                expected_desc,
                plan_id,
                ..
            } => {
                expected_desc.codec_crc ^= 0x5A5A_5A5A;
                *plan_id = expected_desc.codec_crc;
            }
            other => panic!("expected compress record, got {other:?}"),
        }
        let applied = replica.apply_log_record(&forged);
        match &applied {
            Ok(()) => {
                let deadline = Instant::now() + Duration::from_secs(15);
                while esuyo_tsdb::bg_compress::settled_error(rdir.path()).is_none()
                    && Instant::now() < deadline
                    && !has_manifest(rdir.path(), DAY11)
                {
                    std::thread::sleep(Duration::from_millis(50));
                }
                assert!(
                    !has_manifest(rdir.path(), DAY11),
                    "forged codec expectation must never publish"
                );
                let settled = esuyo_tsdb::bg_compress::settled_error(rdir.path())
                    .expect("bg compress must record the codec fence failure");
                assert!(
                    settled.contains("codec_crc"),
                    "settled error must name the codec fence, got: {settled}"
                );
            }
            Err(e) => {
                assert!(
                    format!("{e}").contains("CompressPartition"),
                    "fence must name CompressPartition, got: {e}"
                );
                assert!(!has_manifest(rdir.path(), DAY11));
            }
        }
    }
}
