//! Online backup/restore: consistent point-in-time copies of a
//! **running** engine, incremental chains, deep verify, WAL-archive
//! point-in-time recovery, and the SQL `BACKUP TO` surface.
//!
//! The consistency oracle is the same one as `backup_snapshot.rs`:
//! for a backup cut at WAL seq `S`, the restored state must equal
//! exactly the state obtained by applying WAL records `1..=S` (or,
//! for the quiesced tests, by replaying the statement prefix). A
//! backup must never show a state that never existed (torn/tail
//! rows past the visible cut), and writers keep running through it.

#![cfg(feature = "server")]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::ops::{
    archive_wal_segments, backup_online, restore_backup, restore_backup_until, verify_backup,
    verify_backup_deep, OnlineBackupOptions, BACKUP_DATA_DIR, BACKUP_MANIFEST_NAME,
};
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplMode, ReplState, Role};

fn repl_leader(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        mode: ReplMode::Manual,
        node_id: "leader-online-backup".to_string(),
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

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("select") {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn t_rows(engine: &Engine) -> Vec<Vec<Option<String>>> {
    text_rows(engine, "SELECT id, ts, sym, px, qty FROM t ORDER BY id")
}

const CREATE_T: &str =
    "CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)";

/// WAL-prefix oracle: apply leader WAL records `1..=upto` to a
/// fresh replica engine and return it.
fn wal_prefix_engine(state: &Arc<ReplState>, upto: u64, dir: &Path) -> Arc<Engine> {
    let cfg = ReplConfig {
        mode: ReplMode::Manual,
        node_id: "oracle".to_string(),
        initial_role: Some(Role::Replica),
        ..Default::default()
    };
    let ostate = ReplState::new(dir.to_path_buf(), cfg).expect("oracle state");
    let _ = ostate.set_role(Role::Replica);
    let engine = Engine::open_with_options(
        dir,
        EngineOptions {
            replication: Some(Arc::clone(&ostate)),
            ..Default::default()
        },
    )
    .expect("oracle engine");
    let wal = state.wal().expect("leader wal");
    for seq in wal.first_seq().max(1)..=upto {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            engine
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("oracle apply seq {seq}: {e}"));
        }
    }
    Arc::new(engine)
}

fn opts_default() -> OnlineBackupOptions {
    OnlineBackupOptions::default()
}

#[test]
fn online_backup_quiesced_matches_statement_prefix_and_ignores_later_writes() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    let stmts: Vec<String> = vec![
        CREATE_T.to_string(),
        "INSERT INTO t (ts, sym, px, qty) VALUES \
         ('2026-12-11 10:00:00', 'A', 1.0, 10), ('2026-12-11 10:01:00', 'B', 2.0, 11), \
         ('2026-12-12 10:00:00', 'A', 3.0, 12)"
            .to_string(),
        "DELETE FROM t WHERE px < 2.0".to_string(),
        "SEAL TABLE t".to_string(),
        "UPDATE t SET px = 9.5 WHERE qty = 12".to_string(),
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-13 10:00:00', 'C', 4.0, 13)".to_string(),
    ];
    for sql in &stmts {
        ok(&leader, sql);
    }

    let backup = tmp.path().join("backup");
    let report = backup_online(&leader, &backup, &opts_default()).expect("online backup");
    let base_seq = report.wal_seq.expect("online backup records wal_seq");
    assert!(report.term.is_some());
    let v = verify_backup(&backup).expect("verify online backup");
    assert_eq!(v.wal_seq, Some(base_seq));
    assert_eq!(v.kind, "online");

    // Writers keep running after the cut; the backup must not move.
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-14 10:00:00', 'D', 5.0, 14)",
    );
    ok(&leader, "DELETE FROM t WHERE qty = 11");
    drop(state);

    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore online backup");
    let engine = Engine::open(&restored).expect("open restored");
    let got = t_rows(&engine);

    // Oracle: replay the statement prefix on a plain engine.
    let oracle_dir = tmp.path().join("oracle");
    let oracle = Engine::open(&oracle_dir).expect("open oracle");
    for sql in &stmts {
        ok(&oracle, sql);
    }
    assert_eq!(got, t_rows(&oracle), "restored state != statement prefix");
    assert!(
        !got.iter().any(|r| r[4].as_deref() == Some("14")),
        "a write committed after the backup cut leaked into the backup"
    );
}

#[test]
fn online_backup_under_load_matches_wal_prefix() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE_T);

    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    for tid in 0..4u64 {
        let engine = Arc::clone(&leader);
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let mut rows = String::new();
                for k in 0..3 {
                    let n = i * 3 + k;
                    if !rows.is_empty() {
                        rows.push_str(", ");
                    }
                    rows.push_str(&format!(
                        "('2026-12-11 10:{:02}:{:02}', 'S{}', {}.0, {})",
                        (n / 60) % 60,
                        n % 60,
                        tid % 4,
                        n as f64,
                        tid * 1_000_000 + n
                    ));
                }
                let _ = engine.execute(&format!("INSERT INTO t (ts, sym, px, qty) VALUES {rows}"));
                i += 1;
            }
        }));
    }
    std::thread::sleep(Duration::from_millis(40));

    let backup = tmp.path().join("backup-under-load");
    let report = backup_online(&leader, &backup, &opts_default()).expect("backup under load");
    let cut = report.wal_seq.expect("wal_seq recorded");
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().expect("writer");
    }
    verify_backup(&backup).expect("verify backup under load");

    let restored = tmp.path().join("restored-under-load");
    restore_backup(&backup, &restored).expect("restore under-load backup");
    let engine = Engine::open(&restored).expect("open restored");
    let got = t_rows(&engine);

    let oracle_dir = tmp.path().join("oracle");
    let oracle = wal_prefix_engine(&state, cut, &oracle_dir);
    assert_eq!(
        got,
        t_rows(&oracle),
        "online backup at seq {cut} is not exactly the WAL prefix state"
    );
    // Serial ids unique in the restored state.
    let mut ids: Vec<i64> = got
        .iter()
        .map(|r| r[0].as_deref().unwrap().parse().unwrap())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), got.len(), "duplicate serial ids after restore");
}

#[test]
fn incremental_chain_restores_and_broken_chain_is_refused() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00', 'A', 1.0, 1)",
    );
    ok(&leader, "SEAL TABLE t");

    let parent = tmp.path().join("backup-parent");
    backup_online(&leader, &parent, &opts_default()).expect("parent backup");

    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-12 10:00:00', 'B', 2.0, 2)",
    );
    let child = tmp.path().join("backup-child");
    let child_opts = OnlineBackupOptions {
        incremental_from: Some(parent.clone()),
        ..Default::default()
    };
    let report = backup_online(&leader, &child, &child_opts).expect("incremental backup");
    assert!(report.wal_seq.is_some());

    // The child manifest must reference (not copy) unchanged files.
    let manifest = fs::read_to_string(child.join(BACKUP_MANIFEST_NAME)).expect("child manifest");
    assert!(
        manifest.contains("reffile\t") && manifest.contains("incr_from\t"),
        "child manifest does not record references:\n{manifest}"
    );
    let v = verify_backup(&child).expect("verify incremental chain");
    assert_eq!(v.kind, "incremental");

    let restored = tmp.path().join("restored-child");
    restore_backup(&child, &restored).expect("restore incremental chain");
    let engine = Engine::open(&restored).expect("open restored child");
    assert_eq!(t_rows(&engine), t_rows(&leader));

    // Break the chain: the parent disappears. Verify and restore
    // must refuse loudly and leave no target behind.
    let moved = tmp.path().join("backup-parent-moved");
    fs::rename(&parent, &moved).expect("move parent away");
    let err = verify_backup(&child).expect_err("broken chain must fail verify");
    assert!(
        err.to_string().contains("broken"),
        "unexpected error: {err}"
    );
    let target = tmp.path().join("restored-broken");
    let err = restore_backup(&child, &target).expect_err("broken chain must fail restore");
    assert!(
        err.to_string().contains("broken"),
        "unexpected error: {err}"
    );
    assert!(
        !target.exists(),
        "refused restore must not create the target"
    );
}

#[test]
fn incomplete_backup_without_manifest_is_refused() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00', 'A', 1.0, 1)",
    );
    let backup = tmp.path().join("backup");
    backup_online(&leader, &backup, &opts_default()).expect("online backup");

    // Simulate a backup killed mid-run: manifest never landed.
    fs::remove_file(backup.join(BACKUP_MANIFEST_NAME)).expect("remove manifest");
    let err = verify_backup(&backup).expect_err("manifest-less backup must fail verify");
    assert!(err.to_string().contains("manifest"), "unexpected: {err}");
    let target = tmp.path().join("restored-incomplete");
    assert!(restore_backup(&backup, &target).is_err());
    assert!(!target.exists());

    // A partial tree with no manifest at all is likewise refused.
    let partial = tmp.path().join("partial");
    fs::create_dir_all(partial.join(BACKUP_DATA_DIR)).expect("partial dirs");
    fs::write(partial.join(BACKUP_DATA_DIR).join("junk"), b"x").expect("junk file");
    assert!(verify_backup(&partial).is_err());
}

#[test]
fn deep_verify_catches_tampered_data_and_passes_clean_backup() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    ok(&leader, "CREATE TABLE empty_t (ts TIMESTAMP, v LONG)");
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00', 'A', 1.0, 1), \
         ('2026-12-11 11:00:00', 'B', 2.0, 2)",
    );
    let backup = tmp.path().join("backup");
    backup_online(&leader, &backup, &opts_default()).expect("online backup");
    let ok_report = verify_backup_deep(&backup).expect("deep verify clean backup");
    assert_eq!(ok_report.kind, "online");

    // Tamper one byte of a shipped data file (same size): deep
    // verify must refuse.
    fn first_data_file(dir: &Path) -> PathBuf {
        for entry in fs::read_dir(dir).expect("read_dir") {
            let p = entry.expect("entry").path();
            if p.is_dir() {
                let found = first_data_file(&p);
                if found.is_file() {
                    return found;
                }
            } else if fs::metadata(&p).map(|m| m.len() > 0).unwrap_or(false) {
                return p;
            }
        }
        PathBuf::new()
    }
    let victim = first_data_file(&backup.join(BACKUP_DATA_DIR));
    assert!(victim.is_file(), "fixture has a non-empty data file");
    let mut bytes = fs::read(&victim).expect("victim bytes");
    bytes[0] ^= 0xFF;
    fs::write(&victim, &bytes).expect("tamper victim");
    assert!(
        verify_backup_deep(&backup).is_err(),
        "deep verify must catch a tampered data file"
    );
}

#[test]
fn pitr_replays_archived_wal_to_until_seq() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let base_seq;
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
        let backup = tmp.path().join("backup");
        let report = backup_online(&leader, &backup, &opts_default()).expect("base backup");
        base_seq = report.wal_seq.expect("base wal_seq");
        // Post-backup writes: INSERT + UPDATE + DELETE + DDL-ish insert.
        ok(
            &leader,
            "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-12 10:00:00', 'C', 3.0, 3)",
        );
        ok(&leader, "UPDATE t SET px = 7.5 WHERE qty = 1");
        ok(&leader, "DELETE FROM t WHERE qty = 2");
        after_seq = state.applied_seq();
        assert!(
            after_seq > base_seq,
            "post-backup writes must advance the WAL"
        );
        expected = t_rows(&leader);
        // Archive the WAL after the leader has flushed (drop below).
        let archive = tmp.path().join("wal-archive");
        let r = archive_wal_segments(&data.join("wal"), &archive).expect("archive wal");
        assert!(r.copied > 0, "archive copied nothing");
        // Stash paths for the checks after the block via thread-locals
        // is overkill; recompute from tmp below.
        let pitr = tmp.path().join("pitr");
        let restored = restore_backup_until(&backup, &pitr, &archive, after_seq)
            .expect("pitr restore to after_seq");
        assert!(restored.files > 0);
        let engine = Engine::open(&pitr).expect("open pitr");
        assert_eq!(
            t_rows(&engine),
            expected,
            "PITR state != leader state at until"
        );
        // Until the base seq: exactly the base state, no replay.
        let pitr_base = tmp.path().join("pitr-base");
        restore_backup_until(&backup, &pitr_base, &archive, base_seq).expect("pitr to base");
        let engine = Engine::open(&pitr_base).expect("open pitr base");
        let rows = t_rows(&engine);
        assert_eq!(rows.len(), 2, "base PITR must hold the two base rows");
        assert!(
            !rows.iter().any(|r| r[4].as_deref() == Some("3")),
            "post-base row leaked into base PITR"
        );
        // Until past the archive: refused, no half-restored tree.
        let pitr_gap = tmp.path().join("pitr-gap");
        let err = restore_backup_until(&backup, &pitr_gap, &archive, after_seq + 100)
            .expect_err("PITR past the archive must refuse");
        assert!(
            err.to_string().contains("missing") || err.to_string().contains("gap"),
            "unexpected error: {err}"
        );
        assert!(!pitr_gap.exists(), "failed PITR left a partial tree");
        // Until before the base: refused before touching the target.
        let pitr_early = tmp.path().join("pitr-early");
        assert!(restore_backup_until(&backup, &pitr_early, &archive, base_seq - 1).is_err());
        assert!(!pitr_early.exists());
    }
}

#[test]
fn restored_backup_followed_by_wal_tail_replay_converges() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00', 'A', 1.0, 1)",
    );
    let backup = tmp.path().join("backup");
    let report = backup_online(&leader, &backup, &opts_default()).expect("backup");
    let base_seq = report.wal_seq.expect("base seq");
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-12 10:00:00', 'B', 2.0, 2)",
    );
    ok(&leader, "UPDATE t SET px = 8.0 WHERE qty = 1");
    let final_seq = state.applied_seq();

    // Bootstrap a follower-shaped node from the restored backup and
    // replay the WAL tail; it must converge to the leader exactly.
    let follower_dir = tmp.path().join("follower");
    restore_backup(&backup, &follower_dir).expect("restore for follower");
    let cfg = ReplConfig {
        mode: ReplMode::Manual,
        node_id: "follower-from-backup".to_string(),
        initial_role: Some(Role::Replica),
        ..Default::default()
    };
    let fstate = Arc::new(ReplState::new(follower_dir.clone(), cfg).expect("follower state"));
    let _ = fstate.set_role(Role::Replica);
    let follower = Engine::open_with_options(
        &follower_dir,
        EngineOptions {
            replication: Some(Arc::clone(&fstate)),
            ..Default::default()
        },
    )
    .expect("follower engine");
    fstate
        .force_set_applied_persisted(base_seq)
        .expect("set follower base seq");
    let wal = state.wal().expect("leader wal");
    for seq in (base_seq + 1)..=final_seq {
        let rec = wal
            .read_at(seq)
            .expect("read leader wal")
            .unwrap_or_else(|| panic!("leader wal gap at {seq}"));
        follower
            .apply_log_record(&rec)
            .expect("follower apply tail");
    }
    assert_eq!(
        t_rows(&follower),
        t_rows(&leader),
        "follower bootstrapped from backup did not converge after WAL tail replay"
    );
}

#[test]
fn sql_backup_to_statement_and_refusals() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00', 'A', 1.0, 1)",
    );
    let dest = tmp.path().join("sql-backup");
    let dest_sql = dest
        .to_string_lossy()
        .replace('\\', "/")
        .replace('\'', "''");
    match leader.execute(&format!("BACKUP TO '{dest_sql}'")) {
        Ok(QueryResult::Rows(rs)) => {
            let rows = rs.to_text_rows();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].len(), 5, "dest/wal_seq/term/files/bytes");
            assert!(rows[0][1].is_some(), "wal_seq reported");
        }
        other => panic!("BACKUP TO failed: {other:?}"),
    }
    verify_backup(&dest).expect("verify SQL backup");
    let restored = tmp.path().join("sql-restored");
    restore_backup(&dest, &restored).expect("restore SQL backup");
    let engine = Engine::open(&restored).expect("open restored");
    assert_eq!(t_rows(&engine), t_rows(&leader));

    // Syntax is refused loudly, never silently ignored.
    assert!(leader.execute("BACKUP").is_err());
    assert!(leader.execute("BACKUP TO").is_err());
    assert!(leader.execute("BACKUP TO 42").is_err());

    // An engine without replication state (in-memory) refuses clearly.
    let mem = Engine::in_memory();
    ok(&mem, CREATE_T);
    let err = mem
        .execute(&format!("BACKUP TO '{dest_sql}-mem'"))
        .expect_err("in-memory engine must refuse online backup");
    // The refusal checked first depends on the engine: in-memory
    // engines have no root ("requires an on-disk engine"); disk
    // engines without replication state get the replication refusal.
    // Either way it must be the clear online-backup refusal.
    assert!(
        err.to_string().contains("online backup requires"),
        "unexpected refusal: {err}"
    );
}

#[test]
fn online_backup_rate_limited_still_verifies() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    let mut rows = String::new();
    for i in 0..200 {
        if !rows.is_empty() {
            rows.push_str(", ");
        }
        rows.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S{}', {}.0, {i})",
            (i / 60) % 60,
            i % 60,
            i % 7,
            i as f64
        ));
    }
    ok(
        &leader,
        &format!("INSERT INTO t (ts, sym, px, qty) VALUES {rows}"),
    );
    let backup = tmp.path().join("backup-slow");
    let opts = OnlineBackupOptions {
        rate_limit_mb_s: 1,
        ..Default::default()
    };
    let started = std::time::Instant::now();
    let report = backup_online(&leader, &backup, &opts).expect("rate-limited backup");
    assert!(report.bytes > 0);
    let _ = started;
    verify_backup(&backup).expect("verify rate-limited backup");
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_to_over_wire_extended_protocol() {
    use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};

    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00', 'A', 1.0, 1)",
    );
    let pg = pg_start(
        Arc::clone(&leader),
        PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            ..Default::default()
        },
    )
    .await
    .expect("pg start");
    let addr = pg.local_addr();
    let mut cfg = tokio_postgres::Config::new();
    cfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let dest = tmp.path().join("wire-backup");
    let dest_sql = dest
        .to_string_lossy()
        .replace('\\', "/")
        .replace('\'', "''");
    // query() = Parse/Bind/Describe/Execute (extended protocol):
    // exercises prepare_typed result columns for BACKUP.
    let rows = client
        .query(&format!("BACKUP TO '{dest_sql}'"), &[])
        .await
        .expect("BACKUP TO over the wire");
    assert_eq!(rows.len(), 1);
    let wal_seq: i64 = rows[0].get(1);
    assert!(wal_seq >= 0);
    drop(client);
    verify_backup(&dest).expect("verify wire backup");
}
