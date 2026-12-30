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
    archive_wal_segments, archive_wal_segments_with_lineage, backup_online,
    cleanup_orphan_backup_staging, crc32c, restore_backup, restore_backup_until, verify_backup,
    verify_backup_deep, OnlineBackupOptions, BACKUP_DATA_DIR, BACKUP_MANIFEST_NAME,
    BACKUP_STAGING_MARKER_NAME,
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

/// Review-backup5 F1: an online backup refused because a
/// variable-numeric offsets file is missing must NAME the file.
/// (Pre-fix the bare ENOENT from `var_blob_len_at` escaped the
/// snapshot plan before the required-files check could name it.)
#[test]
fn online_backup_refusal_names_missing_variable_numeric_offsets_file() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, "CREATE TABLE vn (id LONG, n NUMERIC)");
    for i in 0..3 {
        ok(&leader, &format!("INSERT INTO vn VALUES ({i}, {i})"));
    }
    // Find and delete the live offsets file for column `n` of `vn`.
    fn find_file(dir: &Path, pred: &dyn Fn(&Path) -> bool) -> Option<PathBuf> {
        // Collect every match instead of returning the first the
        // directory lists (#679): on disk that is often the empty
        // 1970.01.01 schema-stamp partition. The predicate already
        // requires a non-empty file; among matches prefer a real
        // partition over the stamp, then the greatest path.
        fn walk(dir: &Path, pred: &dyn Fn(&Path) -> bool, out: &mut Vec<PathBuf>) {
            let Ok(rd) = fs::read_dir(dir) else {
                return;
            };
            for entry in rd.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    walk(&p, pred, out);
                } else if pred(&p) {
                    out.push(p);
                }
            }
        }
        let mut matches = Vec::new();
        walk(dir, pred, &mut matches);
        matches.sort();
        let stamp = std::ffi::OsStr::new("1970.01.01");
        let non_stamp: Vec<PathBuf> = matches
            .iter()
            .filter(|p| !p.components().any(|c| c.as_os_str() == stamp))
            .cloned()
            .collect();
        let pool = if non_stamp.is_empty() {
            matches
        } else {
            non_stamp
        };
        pool.into_iter().last()
    }
    let offsets = find_file(&data, &|p: &Path| {
        p.file_name().is_some_and(|n| n == "n")
            && p.parent()
                .is_some_and(|par| par.file_name().is_some_and(|n| n == "vn"))
            && p.metadata().is_ok_and(|m| m.len() > 0)
    })
    .expect("vn offsets file exists before deletion");
    fs::remove_file(&offsets).expect("delete offsets file");

    let dest = tmp.path().join("bk");
    let err = backup_online(&leader, &dest, &opts_default())
        .expect_err("backup must refuse a missing offsets file");
    let msg = err.to_string();
    assert!(
        msg.contains("vn/n"),
        "refusal must name the missing offsets file, got: {msg}"
    );
    assert!(!dest.exists(), "refused backup leaves no destination");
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

/// Issue #210: an online (snapshot) backup taken after a clean
/// rename must restore the renamed table with its rows, verify
/// clean offline, and reopen — the snapshot manifest carries the
/// table identity across the name change.
#[test]
fn online_backup_after_rename_restores_renamed_table() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES \
         ('2026-12-11 10:00:00', 'A', 1.0, 10), ('2026-12-12 10:00:00', 'B', 2.0, 11)",
    );
    ok(&leader, "ALTER TABLE t RENAME TO t2");

    let backup = tmp.path().join("backup");
    backup_online(&leader, &backup, &opts_default()).expect("online backup after rename");
    verify_backup(&backup).expect("verify online backup");
    drop(state);
    drop(leader);

    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore online backup");
    let reports = esuyo_tsdb::verify_data_dir(&restored).expect("verify restored");
    assert!(
        reports.iter().all(|(_, r)| r.is_clean()),
        "restored renamed tree must verify clean: {:?}",
        reports
            .iter()
            .flat_map(|(_, r)| r.meta_issues.iter().cloned())
            .collect::<Vec<_>>()
    );
    let engine = Engine::open(&restored).expect("open restored");
    let got = text_rows(&engine, "SELECT qty, sym FROM t2 ORDER BY qty");
    assert_eq!(
        got,
        vec![
            vec![Some("10".into()), Some("A".into())],
            vec![Some("11".into()), Some("B".into())],
        ]
    );
    eprintln!("online-backup-after-rename cases examined: N=1 backup+restore+verify");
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

/// #405 step 405-3: a plain restore writes the live `wal/BASE`
/// header with the exact base LogId from the backup manifest
/// (no startup floor repair exists any more — the manual open
/// below appends at `base_seq + 1` from the header alone), PITR
/// to a replayed seq writes the exact identity of the last
/// replayed frame, and PITR to the base seq writes the base
/// identity.
#[test]
fn restore_and_pitr_write_exact_wal_base_405_3() {
    use esuyo_tsdb::repl::log::{Wal, WalConfig, WalSync};

    fn wal_base_of(dest: &Path) -> (u64, u64, u64) {
        let wal = Wal::open(
            dest.join("wal"),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Always,
            },
        )
        .expect("open restored wal");
        let base = wal.wal_base();
        let next = wal.next_seq();
        wal.close().expect("close restored wal");
        assert_eq!(next, base.0 + 1, "restored WAL rests at base + 1");
        base
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00', 'A', 1.0, 1)",
    );
    let backup = tmp.path().join("backup");
    let report = backup_online(&leader, &backup, &opts_default()).expect("base backup");
    let base_seq = report.wal_seq.expect("base wal_seq");
    // The exact base identity, read from the source frame itself.
    let base_rec = state
        .wal()
        .expect("leader wal")
        .read_at(base_seq)
        .expect("read base record")
        .expect("base record present");
    let expected_base = (base_seq, base_rec.term, base_rec.leader);
    // The backup manifest carries that leader to the restore
    // (`base_leader` line, #405-3).
    let manifest_text =
        fs::read_to_string(backup.join(BACKUP_MANIFEST_NAME)).expect("backup manifest");
    assert!(
        manifest_text.contains(&format!("base_leader\t{}\n", base_rec.leader)),
        "manifest must carry the exact base leader:\n{manifest_text}"
    );

    // Plain restore: BASE on disk is exact, and a manual-mode
    // open (whose floor repair 405-3 deleted) appends at
    // `base_seq + 1` from the header alone.
    let restored = tmp.path().join("restored-base");
    restore_backup(&backup, &restored).expect("plain restore");
    let base_text = fs::read_to_string(restored.join("wal").join("BASE")).expect("restored BASE");
    assert!(
        base_text.contains(&format!("base_seq={base_seq}\n"))
            && base_text.contains(&format!("base_term={}\n", base_rec.term))
            && base_text.contains(&format!("base_leader={}\n", base_rec.leader)),
        "restored BASE must be the exact base LogId: {base_text}"
    );
    assert_eq!(wal_base_of(&restored), expected_base, "plain restore BASE");
    {
        let (engine, rstate) = repl_leader(&restored);
        ok(
            &engine,
            "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-12 10:00:00', 'B', 2.0, 2)",
        );
        // The first post-restore record lands at `base_seq + 1`
        // from the header alone (a manual INSERT then logs its
        // commit record too, so `applied_seq` ends higher).
        assert!(
            rstate
                .wal()
                .expect("wal")
                .read_at(base_seq + 1)
                .expect("read base+1")
                .is_some(),
            "manual append after restore must land at base + 1"
        );
        assert!(
            rstate.applied_seq() > base_seq,
            "applied advances past the base"
        );
    }

    // Post-backup writes, archived for PITR.
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-13 10:00:00', 'C', 3.0, 3)",
    );
    ok(&leader, "UPDATE t SET px = 7.5 WHERE qty = 1");
    let after_seq = state.applied_seq();
    assert!(after_seq > base_seq, "post-backup writes advance the WAL");
    let after_rec = state
        .wal()
        .expect("leader wal")
        .read_at(after_seq)
        .expect("read after record")
        .expect("after record present");
    let expected_after = (after_seq, after_rec.term, after_rec.leader);
    let archive = tmp.path().join("wal-archive");
    let r = archive_wal_segments(&data.join("wal"), &archive).expect("archive wal");
    assert!(r.copied > 0, "archive copied nothing");
    drop(leader);
    drop(state);

    // PITR replaying to `after_seq`: BASE is the last replayed
    // frame's exact identity.
    let pitr = tmp.path().join("pitr-exact-base");
    restore_backup_until(&backup, &pitr, &archive, after_seq).expect("pitr to after_seq");
    assert_eq!(wal_base_of(&pitr), expected_after, "PITR replayed BASE");

    // PITR to the base seq (no replay): BASE is the base identity.
    let pitr_base = tmp.path().join("pitr-base-exact-base");
    restore_backup_until(&backup, &pitr_base, &archive, base_seq).expect("pitr to base_seq");
    assert_eq!(wal_base_of(&pitr_base), expected_base, "PITR base BASE");
    println!("405-3 restore/PITR BASE cases N=3 (plain+manual-append, pitr-replay, pitr-base)");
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
            // Pin the full column-name list, in order: the
            // count-only assertion went stale at 6 when the
            // trailing manifest_sha256 column was added.
            assert_eq!(
                rs.column_names(),
                [
                    "dest",
                    "wal_seq",
                    "term",
                    "files",
                    "bytes",
                    "source_corrupt",
                    "manifest_sha256"
                ]
                .map(str::to_string)
                .as_slice(),
                "BACKUP TO column names"
            );
            let rows = rs.to_text_rows();
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0].len(),
                7,
                "dest/wal_seq/term/files/bytes/source_corrupt/manifest_sha256"
            );
            assert_eq!(
                rows[0][6].as_deref().map(str::len),
                Some(64),
                "manifest_sha256 column carries the 64-hex digest"
            );
            assert!(
                rows[0][5].as_deref() == Some(""),
                "clean backup carries an empty corrupt marker: {:?}",
                rows[0][5]
            );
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
    // LOW-3: `ALLOW` without `CORRUPT` is a syntax error,
    // not a query alias — and creates no destination.
    let allow_dest = tmp.path().join("allow-alone");
    assert!(
        leader
            .execute(&format!("BACKUP TO '{}' ALLOW", allow_dest.display()))
            .is_err(),
        "BACKUP ... ALLOW alone must be a syntax error"
    );
    assert!(
        !allow_dest.exists(),
        "syntax error must create no destination"
    );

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
fn online_backup_refuses_destination_holding_only_lock_file() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:00:00', 'A', 1.0, 1)",
    );
    fn dest_sql(dest: &Path) -> String {
        dest.to_string_lossy()
            .replace('\\', "/")
            .replace('\'', "''")
    }
    fn backup_to(leader: &Engine, dest: &Path) -> Result<QueryResult, String> {
        leader
            .execute(&format!("BACKUP TO '{}'", dest_sql(dest)))
            .map_err(|e| e.to_string())
    }

    // Lone regular `.lock` file at the destination: refused
    // byte-identical (an online backup never creates `<dest>/.lock`).
    let lone = tmp.path().join("bk-lone-lock");
    fs::create_dir_all(&lone).expect("dest dir");
    fs::write(lone.join(".lock"), b"my precious lock").expect("lock file");
    let err = backup_to(&leader, &lone).expect_err("lone .lock destination must refuse");
    assert!(err.contains("non-empty"), "{err}");
    assert!(err.contains("remove it yourself"), "{err}");
    assert_eq!(
        fs::read(lone.join(".lock")).expect("lock file survives"),
        b"my precious lock"
    );
    assert!(!lone.join(BACKUP_MANIFEST_NAME).exists());

    // `.lock` as a directory: refused, intact.
    let lockdir = tmp.path().join("bk-lock-dir");
    fs::create_dir_all(lockdir.join(".lock")).expect("dest dir");
    fs::write(lockdir.join(".lock").join("keep.txt"), b"keep").expect("keep file");
    let err = backup_to(&leader, &lockdir).expect_err(".lock directory must refuse");
    assert!(err.contains("non-empty"), "{err}");
    assert_eq!(
        fs::read(lockdir.join(".lock").join("keep.txt")).expect("keep file survives"),
        b"keep"
    );

    // `.lock` as a symlink: refused; link and target intact.
    #[cfg(unix)]
    {
        let linkdest = tmp.path().join("bk-lock-symlink");
        fs::create_dir_all(&linkdest).expect("dest dir");
        let target = tmp.path().join("lock-target");
        fs::write(&target, b"target bytes").expect("target file");
        std::os::unix::fs::symlink(&target, linkdest.join(".lock")).expect("symlink");
        let err = backup_to(&leader, &linkdest).expect_err(".lock symlink must refuse");
        assert!(err.contains("non-empty"), "{err}");
        assert!(linkdest
            .join(".lock")
            .symlink_metadata()
            .expect("link metadata")
            .file_type()
            .is_symlink());
        assert_eq!(fs::read(&target).expect("target survives"), b"target bytes");
    }

    // `.lock` plus another entry: refused, both intact.
    let plus = tmp.path().join("bk-lock-plus");
    fs::create_dir_all(&plus).expect("dest dir");
    fs::write(plus.join(".lock"), b"lock bytes").expect("lock file");
    fs::write(plus.join("keep.txt"), b"user data").expect("keep file");
    let err = backup_to(&leader, &plus).expect_err(".lock plus entry must refuse");
    assert!(err.contains("non-empty"), "{err}");
    assert_eq!(
        fs::read(plus.join(".lock")).expect("lock survives"),
        b"lock bytes"
    );
    assert_eq!(
        fs::read(plus.join("keep.txt")).expect("keep file survives"),
        b"user data"
    );

    // Positive controls: an absent destination and a pre-created
    // empty directory still succeed and verify.
    let absent = tmp.path().join("bk-absent");
    backup_to(&leader, &absent).expect("backup to an absent destination");
    verify_backup(&absent).expect("verify absent-destination backup");
    let empty = tmp.path().join("bk-empty");
    fs::create_dir_all(&empty).expect("empty dest dir");
    backup_to(&leader, &empty).expect("backup into an empty directory");
    verify_backup(&empty).expect("verify empty-directory backup");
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
    // Seventh column: the manifest SHA-256 to pin outside the backup.
    let manifest_sha256: String = rows[0].get(6);
    assert_eq!(
        manifest_sha256.len(),
        64,
        "manifest_sha256: {manifest_sha256}"
    );
    assert!(
        manifest_sha256.chars().all(|c| c.is_ascii_hexdigit()),
        "manifest_sha256 must be hex: {manifest_sha256}"
    );
    drop(client);
    verify_backup(&dest).expect("verify wire backup");
}

fn dest_sql(dest: &Path) -> String {
    dest.to_string_lossy()
        .replace('\\', "/")
        .replace('\'', "''")
}

fn insert_rows(engine: &Engine, qty_start: i64, count: usize) {
    let mut rows = String::new();
    for i in 0..count {
        if !rows.is_empty() {
            rows.push_str(", ");
        }
        let q = qty_start + i as i64;
        rows.push_str(&format!(
            "('2026-12-11 10:{:02}:00', 'S{}', {}.0, {q})",
            i % 60,
            i % 3,
            q as f64
        ));
    }
    ok(
        engine,
        &format!("INSERT INTO t (ts, sym, px, qty) VALUES {rows}"),
    );
}

/// HIGH-2: backup after ALTER TABLE on a clustered table always
/// failed ("snapshot file .../gen-000001/.layout missing from
/// staging tree") until server restart.
#[test]
fn high2_backup_after_clustered_alter_succeeds() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 1);
    ok(&leader, "ALTER TABLE t ADD COLUMN extra LONG DEFAULT 77");
    let backup = tmp.path().join("backup");
    backup_online(&leader, &backup, &opts_default())
        .expect("backup after clustered ALTER must succeed");
    assert!(verify_backup(&backup).is_ok());
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore");
    let engine = Engine::open(&restored).expect("open restored");
    let got = text_rows(&engine, "SELECT qty, extra FROM t ORDER BY id");
    assert_eq!(got.len(), 1);
    assert_eq!(
        got[0][1].as_deref(),
        Some("77"),
        "altered column lost: {got:?}"
    );
}

/// HIGH-3: incremental restore resurrected files deleted between
/// parent and child (DROP+CREATE) — the union overlay copied the
/// parent's CURRENT/gen-* files over the child's flat layout.
#[test]
fn high3_incremental_drop_create_no_resurrection() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 5);
    ok(&leader, "SEAL TABLE t");
    let parent = tmp.path().join("parent");
    backup_online(&leader, &parent, &opts_default()).expect("parent backup");

    ok(&leader, "DROP TABLE t");
    ok(&leader, CREATE_T);
    insert_rows(&leader, 100, 2);
    let child = tmp.path().join("child");
    let child_opts = OnlineBackupOptions {
        incremental_from: Some(parent.clone()),
        ..Default::default()
    };
    backup_online(&leader, &child, &child_opts).expect("child incremental backup");
    verify_backup(&child).expect("verify child");
    verify_backup_deep(&child).expect("deep verify child");

    let restored = tmp.path().join("restored-child");
    restore_backup(&child, &restored).expect("restore child");
    let engine = Engine::open(&restored).expect("open restored");
    let got = t_rows(&engine);
    assert_eq!(got.len(), 2, "dropped rows resurrected: {got:?}");
    assert_eq!(got, t_rows(&leader));
}

/// HIGH-4: BACKUP inside an explicit transaction shipped staged,
/// later-aborted rows. It must be refused (SQLSTATE 25001 over
/// pgwire) in both commit and rollback variants, leaving no
/// destination. Explicit transactions are a pgwire-session
/// concept, so this drives a real client connection.
#[tokio::test(flavor = "multi_thread")]
async fn high4_backup_inside_explicit_tx_refused() {
    use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};

    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 1);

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

    // Rollback variant.
    client.simple_query("BEGIN").await.expect("begin");
    client
        .simple_query(
            "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 11:00:00', 'X', 990.0, 990)",
        )
        .await
        .expect("staged insert");
    let dest = tmp.path().join("tx-backup-rollback");
    let err = client
        .simple_query(&format!("BACKUP TO '{}'", dest_sql(&dest)))
        .await
        .expect_err("BACKUP inside BEGIN must be refused");
    let code = err
        .as_db_error()
        .map(|e| e.code().code().to_string())
        .unwrap_or_default();
    assert_eq!(code, "25001", "expected SQLSTATE 25001, got error: {err}");
    let db_msg = err
        .as_db_error()
        .map(|e| e.message().to_string())
        .unwrap_or_default();
    assert!(
        db_msg.contains("transaction block"),
        "unexpected refusal message: {db_msg} (full error: {err})"
    );
    assert!(!dest.exists(), "refused backup left a destination");
    client.simple_query("ROLLBACK").await.expect("rollback");

    // Commit variant: still refused inside the block; allowed after.
    client.simple_query("BEGIN").await.expect("begin 2");
    client
        .simple_query(
            "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 12:00:00', 'Y', 991.0, 991)",
        )
        .await
        .expect("staged insert 2");
    let dest2 = tmp.path().join("tx-backup-commit");
    let err = client
        .simple_query(&format!("BACKUP TO '{}'", dest_sql(&dest2)))
        .await
        .expect_err("BACKUP inside BEGIN must be refused (commit variant)");
    assert_eq!(
        err.as_db_error().map(|e| e.code().code()),
        Some("25001"),
        "expected SQLSTATE 25001, got: {err}"
    );
    assert!(!dest2.exists());
    // The refusal error aborts the block (25P02 semantics), so a
    // COMMIT here would discard the staged row — exactly as in
    // PostgreSQL. Roll back, then stage and commit cleanly.
    client.simple_query("ROLLBACK").await.expect("rollback 2");
    client.simple_query("BEGIN").await.expect("begin 3");
    client
        .simple_query(
            "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 12:00:00', 'Y', 991.0, 991)",
        )
        .await
        .expect("staged insert 3");
    client.simple_query("COMMIT").await.expect("commit");
    drop(client);

    // COMMIT publishes staged segments asynchronously; wait until
    // the row is visible on the leader before taking the backup.
    let committed_visible = (0..100).any(|_| {
        if t_rows(&leader)
            .iter()
            .any(|r| r[4].as_deref() == Some("991"))
        {
            true
        } else {
            std::thread::sleep(Duration::from_millis(50));
            false
        }
    });
    assert!(
        committed_visible,
        "committed row never became visible on leader: {:?}",
        t_rows(&leader)
    );

    backup_online(&leader, &dest2, &opts_default()).expect("backup after COMMIT");
    let restored = tmp.path().join("restored-commit");
    restore_backup(&dest2, &restored).expect("restore");
    let engine = Engine::open(&restored).expect("open restored");
    let got = t_rows(&engine);
    assert!(
        got.iter().any(|r| r[4].as_deref() == Some("991")),
        "committed row missing after COMMIT backup: {got:?}"
    );
    assert!(
        !got.iter().any(|r| r[4].as_deref() == Some("990")),
        "rolled-back staged row leaked into a backup: {got:?}"
    );
}

/// HIGH-1: repeated backups under mixed load (autocommit writers +
/// explicit transactions) must not fail with "snapshot file ...
/// missing from staging tree".
#[test]
fn high1_mixed_load_backup_loop_succeeds() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 3);

    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    for tid in 0..3u64 {
        let engine = Arc::clone(&leader);
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let qty = 10_000 + tid * 100_000 + i;
                let _ = engine.execute(&format!(
                    "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:{:02}:{:02}', 'W{tid}', {qty}.0, {qty})",
                    (i / 60) % 60,
                    i % 60,
                ));
                i += 1;
                std::thread::sleep(Duration::from_millis(1));
            }
        }));
    }
    // Explicit-transaction churn held open briefly.
    {
        let engine = Arc::clone(&leader);
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let qty = 500_000 + i;
                let _ = engine.execute("BEGIN");
                let _ = engine.execute(&format!(
                    "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 11:00:00', 'TX', {qty}.0, {qty})"
                ));
                std::thread::sleep(Duration::from_millis(2));
                if i.is_multiple_of(2) {
                    let _ = engine.execute("COMMIT");
                } else {
                    let _ = engine.execute("ROLLBACK");
                }
                i += 1;
            }
        }));
    }
    std::thread::sleep(Duration::from_millis(30));
    for round in 0..12 {
        let dest = tmp.path().join(format!("mixed-backup-{round}"));
        backup_online(&leader, &dest, &opts_default())
            .unwrap_or_else(|e| panic!("mixed-load backup round {round} failed: {e}"));
        verify_backup(&dest).expect("verify mixed-load backup");
    }
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().expect("writer");
    }
}

/// HIGH-5: the archiver froze the active (preallocated) segment at
/// its first snapshot because skipping was length-based. The
/// archived valid prefix must grow between cycles, and PITR must
/// reach every seq through the final one.
#[test]
fn high5_archiver_active_prefix_grows_and_pitr_reaches_final() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 2);
    let backup = tmp.path().join("backup");
    let report = backup_online(&leader, &backup, &opts_default()).expect("base backup");
    let base_seq = report.wal_seq.expect("base seq");

    let archive = tmp.path().join("archive");
    let wal_dir = data.join("wal");
    let r1 = archive_wal_segments(&wal_dir, &archive).expect("archive cycle 1");
    assert!(r1.copied > 0);
    let archived_bytes = |dir: &Path| -> u64 {
        let mut total = 0u64;
        for e in fs::read_dir(dir).expect("archive dir") {
            let p = e.expect("entry").path();
            if p.extension().map(|x| x == "seg").unwrap_or(false) {
                total += fs::metadata(&p).expect("seg meta").len();
            }
        }
        total
    };
    let size1 = archived_bytes(&archive);

    insert_rows(&leader, 50, 3);
    ok(&leader, "UPDATE t SET px = 3.5 WHERE qty = 1");
    let final_seq = state.applied_seq();
    assert!(final_seq > base_seq);
    let r2 = archive_wal_segments(&wal_dir, &archive).expect("archive cycle 2");
    let size2 = archived_bytes(&archive);
    assert!(
        r2.copied >= 1 && size2 > size1,
        "archiver froze the active segment: cycle2={r2:?} size {size1} -> {size2}"
    );

    // PITR at every seq from base to final matches the WAL oracle.
    for until in base_seq..=final_seq {
        let pitr = tmp.path().join(format!("pitr-{until}"));
        restore_backup_until(&backup, &pitr, &archive, until)
            .unwrap_or_else(|e| panic!("PITR to {until} failed: {e}"));
        let engine = Engine::open(&pitr).expect("open pitr");
        let oracle_dir = tmp.path().join(format!("oracle-{until}"));
        let oracle = wal_prefix_engine(&state, until, &oracle_dir);
        assert_eq!(
            t_rows(&engine),
            t_rows(&oracle),
            "PITR state at seq {until} != WAL prefix"
        );
    }
}

/// HIGH-6: PITR must refuse a foreign timeline's WAL archive
/// (lineage mismatch), leaving no partial tree.
#[test]
fn high6_pitr_refuses_foreign_timeline_archive() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data_a = tmp.path().join("data-a");
    let (leader_a, _state_a) = repl_leader(&data_a);
    ok(&leader_a, CREATE_T);
    insert_rows(&leader_a, 1, 2);
    let backup_a = tmp.path().join("backup-a");
    let report = backup_online(&leader_a, &backup_a, &opts_default()).expect("backup A");
    let base_seq = report.wal_seq.expect("base seq A");
    insert_rows(&leader_a, 50, 2);

    // A completely separate cluster B with matching schema.
    let data_b = tmp.path().join("data-b");
    let (leader_b, state_b) = repl_leader(&data_b);
    ok(&leader_b, CREATE_T);
    insert_rows(&leader_b, 777, 3);
    let archive_b = tmp.path().join("archive-b");
    archive_wal_segments_with_lineage(&data_b.join("wal"), &archive_b, Some(&state_b.lineage_id()))
        .expect("archive B");

    let target = tmp.path().join("pitr-foreign");
    let err = restore_backup_until(&backup_a, &target, &archive_b, base_seq + 1)
        .expect_err("foreign timeline archive must be refused");
    assert!(
        err.to_string().contains("foreign timeline"),
        "unexpected refusal: {err}"
    );
    assert!(!target.exists(), "refused PITR left a partial tree");
}

/// MED-1: concurrent backups to the same destination are
/// serialised; exactly one succeeds and the destination is a valid
/// backup (a failing sibling must not delete a completed backup).
#[test]
fn med1_concurrent_same_dest_backups_serialised() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 5);
    ok(&leader, "SEAL TABLE t");

    let dest = tmp.path().join("shared-dest");
    let mut handles = Vec::new();
    for _ in 0..3 {
        let engine = Arc::clone(&leader);
        let dest = dest.clone();
        handles.push(std::thread::spawn(move || {
            backup_online(&engine, &dest, &opts_default()).map(|_| ())
        }));
    }
    let mut successes = 0usize;
    for h in handles {
        if h.join().expect("backup thread").is_ok() {
            successes += 1;
        }
    }
    assert_eq!(successes, 1, "exactly one same-dest backup may succeed");
    verify_backup(&dest).expect("surviving destination must be a valid backup");
    verify_backup_deep(&dest).expect("surviving destination must deep-verify");
}

/// MED-2: a same-size, same-CRC32C, same-mtime content patch (the
/// reviewer's probe11 attack) must be caught by plain verify via
/// the v3 SHA-256 recorded per file.
#[test]
fn med2_crc_collision_tamper_caught_by_plain_verify() {
    fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
        for e in fs::read_dir(dir).expect("read_dir") {
            let p = e.expect("entry").path();
            if p.is_dir() {
                collect_files(&p, out);
            } else {
                out.push(p);
            }
        }
    }
    fn crc_patch_last4(data: &mut [u8], target: u32) {
        let n = data.len();
        assert!(n >= 8);
        let mut base = data.to_vec();
        for b in &mut base[n - 4..] {
            *b = 0;
        }
        let base_crc = crc32c(&base);
        // Column i = CRC delta from flipping bit i of the last 4 bytes.
        let mut cols = [0u32; 32];
        for i in 0..32usize {
            let mut d = base.clone();
            d[n - 4 + i / 8] ^= 1u8 << (i % 8);
            cols[i] = crc32c(&d) ^ base_crc;
        }
        let rhs = target ^ base_crc;
        // Solve cols * x = rhs over GF(2): one equation per output bit.
        let mut masks = [0u64; 32];
        let mut rhsv = [false; 32];
        for j in 0..32usize {
            let mut m = 0u64;
            for (i, &c) in cols.iter().enumerate() {
                if (c >> j) & 1 == 1 {
                    m |= 1u64 << i;
                }
            }
            masks[j] = m;
            rhsv[j] = (rhs >> j) & 1 == 1;
        }
        let mut where_col = [usize::MAX; 32];
        let mut row = 0usize;
        for (col, slot) in where_col.iter_mut().enumerate() {
            let Some(piv) = (row..32).find(|&r| (masks[r] >> col) & 1 == 1) else {
                continue;
            };
            masks.swap(row, piv);
            rhsv.swap(row, piv);
            *slot = row;
            for r in 0..32usize {
                if r != row && (masks[r] >> col) & 1 == 1 {
                    masks[r] ^= masks[row];
                    rhsv[r] ^= rhsv[row];
                }
            }
            row += 1;
        }
        // The solved pattern is the absolute last-4-bytes value
        // (the basis was computed against a zeroed tail), so zero
        // the tail first, then apply the solution bits.
        for b in &mut data[n - 4..] {
            *b = 0;
        }
        for i in 0..32usize {
            if where_col[i] != usize::MAX && rhsv[where_col[i]] {
                data[n - 4 + i / 8] ^= 1u8 << (i % 8);
            }
        }
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 4);
    ok(&leader, "SEAL TABLE t");
    let backup = tmp.path().join("backup");
    backup_online(&leader, &backup, &opts_default()).expect("backup");
    verify_backup(&backup).expect("clean backup verifies");

    let data_root = backup.join(BACKUP_DATA_DIR);
    let mut files = Vec::new();
    collect_files(&data_root, &mut files);
    files.retain(|p| fs::metadata(p).map(|m| m.len() >= 64).unwrap_or(false));
    files.sort_by_key(|p| std::cmp::Reverse(fs::metadata(p).map(|m| m.len()).unwrap_or(0)));
    let victim = files.into_iter().next().expect("a data file >= 64 bytes");
    let rel = victim
        .strip_prefix(&data_root)
        .expect("victim under data")
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/");

    let mut bytes = fs::read(&victim).expect("victim bytes");
    let orig_crc = crc32c(&bytes);
    bytes[0] ^= 0xFF;
    crc_patch_last4(&mut bytes, orig_crc);
    assert_eq!(crc32c(&bytes), orig_crc, "patch must restore the CRC");
    fs::write(&victim, &bytes).expect("write tampered victim");

    // Keep the recorded mtime honest too (probe11 preserved it): the
    // manifest is attacker-writable alongside the data, so update
    // its mtime field and end-line CRC.
    let new_mtime_ms = fs::metadata(&victim)
        .expect("victim meta")
        .modified()
        .expect("victim mtime")
        .duration_since(std::time::UNIX_EPOCH)
        .expect("mtime after epoch")
        .as_millis() as u64;
    let manifest_path = backup.join(BACKUP_MANIFEST_NAME);
    let text = fs::read_to_string(&manifest_path).expect("manifest");
    let mut lines: Vec<String> = text.lines().map(|l| l.to_string()).collect();
    let mut end_idx = usize::MAX;
    for (idx, line) in lines.iter_mut().enumerate() {
        if line.starts_with("end\t") {
            end_idx = idx;
        } else if line.starts_with("file\t") && line.ends_with(&format!("\t{rel}")) {
            let mut fields: Vec<&str> = line.split('\t').collect();
            assert_eq!(fields.len(), 6, "v3 manifest file line: {line}");
            fields[3] = Box::leak(new_mtime_ms.to_string().into_boxed_str());
            *line = fields.join("\t");
        }
    }
    assert!(end_idx != usize::MAX, "manifest end line present");
    let body: String = lines[..end_idx].iter().map(|l| format!("{l}\n")).collect();
    let new_crc = crc32c(body.as_bytes());
    let end_fields: Vec<String> = lines[end_idx].split('\t').map(|s| s.to_string()).collect();
    lines[end_idx] = format!("end\t{}\t{}\t{new_crc:08x}", end_fields[1], end_fields[2]);
    fs::write(&manifest_path, lines.join("\n") + "\n").expect("rewrite manifest");

    let err = verify_backup(&backup)
        .expect_err("CRC-collision tamper must be caught by plain verify (SHA-256)");
    assert!(
        err.to_string().contains("SHA-256"),
        "expected SHA-256 refusal, got: {err}"
    );
    let target = tmp.path().join("restored-tampered");
    assert!(restore_backup(&backup, &target).is_err());
    assert!(!target.exists());
}

/// MED-3: a plain restore of a v3 online backup carries a seeded
/// `.repl_state` whose applied/synced seq is the backup `wal_seq`
/// (not 0), with the source lineage.
#[test]
fn med3_restored_backup_seeded_applied_seq() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 3);
    let backup = tmp.path().join("backup");
    let report = backup_online(&leader, &backup, &opts_default()).expect("backup");
    let base_seq = report.wal_seq.expect("base seq");

    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore");
    let text = fs::read_to_string(restored.join(".repl_state")).expect("seeded .repl_state");
    let get = |key: &str| -> Option<String> {
        text.lines()
            .find_map(|l| l.strip_prefix(&format!("{key}=")))
            .map(|v| v.trim().to_string())
    };
    assert_eq!(
        get("applied_seq").as_deref(),
        Some(base_seq.to_string().as_str()),
        "seeded applied_seq wrong; .repl_state:\n{text}"
    );
    assert_eq!(get("synced_seq").as_deref(), get("applied_seq").as_deref());
    assert_eq!(
        get("last_write_seq").as_deref(),
        get("applied_seq").as_deref()
    );
    assert_eq!(
        get("snap_base_seq").as_deref(),
        Some(base_seq.to_string().as_str())
    );
    assert_eq!(
        get("lineage_id").as_deref(),
        Some(state.lineage_id().as_str()),
        "seeded lineage must match the source timeline"
    );
    // A manual-mode seed must not pin copied mode/node lines.
    assert!(get("mode").is_none(), "seed must not carry mode: {text}");
    assert!(
        get("node_id").is_none(),
        "seed must not carry node_id: {text}"
    );
    // Restore report surfaces the same position.
    let restored2 = tmp.path().join("restored-report");
    let report2 = restore_backup(&backup, &restored2).expect("restore for report");
    assert_eq!(report2.wal_seq, Some(base_seq));
    assert_eq!(report2.manifest_sha256.len(), 64);
    // A standalone open of the restored tree reports the seeded
    // applied seq (not 0) via SHOW.
    let plain = Engine::open(&restored).expect("plain open restored tree");
    let rows = text_rows(&plain, "SHOW esuyo_applied_seq");
    assert_eq!(
        rows[0][0].as_deref(),
        Some(base_seq.to_string().as_str()),
        "standalone SHOW must report the restored applied_seq"
    );
}

/// A v4 online backup verifies at integrity level `sha256` with a
/// pinnable manifest digest; the same backup downgraded to the
/// legacy v2 manifest shape (no per-file SHA-256, no manifest
/// digest) still verifies and restores, reported as
/// `legacy_crc_only`.
#[test]
fn online_backup_verify_integrity_and_legacy_downgrade() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 3);
    let backup = tmp.path().join("backup");
    let report = backup_online(&leader, &backup, &opts_default()).expect("backup");
    let verify = verify_backup(&backup).expect("verify clean backup");
    assert_eq!(verify.integrity, "sha256");
    assert_eq!(verify.manifest_sha256.len(), 64);
    assert_eq!(report.manifest_sha256, verify.manifest_sha256);
    assert_eq!(verify.wal_seq, report.wal_seq);

    // Downgrade to the legacy v2 manifest shape.
    let manifest_path = backup.join(BACKUP_MANIFEST_NAME);
    let text = fs::read_to_string(&manifest_path).expect("manifest");
    let mut lines: Vec<String> = Vec::new();
    for line in text.lines() {
        if line.starts_with("lineage\t")
            || line.starts_with("base_crc\t")
            || line.starts_with("base_leader\t")
            || line.starts_with("mode\t")
            || line.starts_with("node\t")
            || line.starts_with("source_corrupt\t")
        {
            continue; // v3-only lines
        }
        if let Some(rest) = line.strip_prefix("esuyo-backup\t4") {
            lines.push(format!("esuyo-backup\t2{rest}"));
        } else if line.starts_with("file\t") || line.starts_with("reffile\t") {
            let fields: Vec<&str> = line.split('\t').collect();
            assert_eq!(fields.len(), 6, "v4 file line: {line}");
            lines.push([fields[0], fields[1], fields[2], fields[3], fields[5]].join("\t"));
        } else if line.starts_with("end\t") {
            let fields: Vec<&str> = line.split('\t').collect();
            lines.push(fields[..4].join("\t"));
        } else {
            lines.push(line.to_string());
        }
    }
    let end_idx = lines
        .iter()
        .position(|l| l.starts_with("end\t"))
        .expect("end line");
    let body: String = lines[..end_idx].iter().map(|l| format!("{l}\n")).collect();
    let new_crc = crc32c(body.as_bytes());
    let mut end_fields: Vec<String> = lines[end_idx].split('\t').map(|s| s.to_string()).collect();
    end_fields[3] = format!("{new_crc:08x}");
    lines[end_idx] = end_fields.join("\t");
    fs::write(&manifest_path, lines.join("\n") + "\n").expect("rewrite legacy manifest");

    let legacy = verify_backup(&backup).expect("legacy backup still verifies");
    assert_eq!(legacy.integrity, "legacy_crc_only");
    assert_eq!(legacy.manifest_sha256.len(), 64);
    let restored = tmp.path().join("restored-legacy");
    let rreport = restore_backup(&backup, &restored).expect("legacy backup still restores");
    assert_eq!(rreport.wal_seq, legacy.wal_seq);
    let engine = Engine::open(&restored).expect("open legacy restored");
    assert_eq!(t_rows(&engine).len(), 3);
}

/// LOW-2: orphan staging trees from a dead pid are swept only
/// when they carry this build's provenance marker for the exact
/// destination; a live pid's staging and an unmarked staging-
/// shaped directory are untouched.
#[cfg(unix)]
#[test]
fn low2_orphan_staging_sweep_removes_dead_keeps_live() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let parent = tmp.path().to_path_buf();
    let dest = parent.join("bk");
    let dead = parent.join(".bk.staging-999999999-1712345678");
    fs::create_dir_all(&dead).expect("dead staging");
    fs::write(dead.join("junk"), b"x").expect("junk");
    fs::write(
        dead.join(BACKUP_STAGING_MARKER_NAME),
        format!(
            "esuyo-backup-in-progress\t1\npid=999999999\ndest={}\n",
            dest.display()
        ),
    )
    .expect("dead staging marker");
    let live = parent.join(format!(".bk.staging-{}-1712345678", std::process::id()));
    fs::create_dir_all(&live).expect("live staging");
    fs::write(live.join("junk"), b"x").expect("junk");
    // Same dead-pid shape, no marker: not provenanced, never swept.
    let unmarked = parent.join(".bk.staging-999999998-1712345678");
    fs::create_dir_all(&unmarked).expect("unmarked staging lookalike");
    fs::write(unmarked.join("precious.txt"), b"do not delete").expect("precious");

    cleanup_orphan_backup_staging(&parent, &dest);

    assert!(!dead.exists(), "marked dead-pid staging must be swept");
    assert!(live.exists(), "live-pid staging must be untouched");
    assert_eq!(
        fs::read(unmarked.join("precious.txt")).expect("unmarked staging intact"),
        b"do not delete",
        "an unmarked staging-shaped directory must never be swept"
    );
}

/// LOW-3: backup trees are tightened to 0700 dirs / 0600 files
/// regardless of process umask.
#[cfg(unix)]
#[test]
fn low3_backup_tree_modes_tightened() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 2);
    let backup = tmp.path().join("backup");
    backup_online(&leader, &backup, &opts_default()).expect("backup");

    let dir_mode = fs::metadata(&backup)
        .expect("backup meta")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(dir_mode, 0o700, "backup dir mode must be 0700");
    let manifest_mode = fs::metadata(backup.join(BACKUP_MANIFEST_NAME))
        .expect("manifest meta")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(manifest_mode, 0o600, "manifest mode must be 0600");
    // At least one data file must be 0600.
    fn any_file_mode(dir: &Path) -> Option<u32> {
        for e in fs::read_dir(dir).ok()? {
            let p = e.ok()?.path();
            if p.is_dir() {
                if let Some(m) = any_file_mode(&p) {
                    return Some(m);
                }
            } else {
                return Some(fs::metadata(&p).ok()?.permissions().mode() & 0o777);
            }
        }
        None
    }
    assert_eq!(
        any_file_mode(&backup.join(BACKUP_DATA_DIR)),
        Some(0o600),
        "data files must be 0600"
    );
}

/// Column files named `name` under `root` (raw or sealed `gen-N/`).
fn find_named_files_online(root: &Path, name: &str) -> Vec<PathBuf> {
    fn walk(dir: &Path, name: &str, out: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(dir).expect("read_dir") {
            let p = entry.expect("entry").path();
            if p.is_dir() {
                walk(&p, name, out);
            } else if p.file_name().map(|n| n == name).unwrap_or(false) {
                out.push(p);
            }
        }
    }
    let mut out = Vec::new();
    walk(root, name, &mut out);
    out.sort();
    out
}

/// MED (online half): same-length zeroing of a sealed
/// partition's live `qty` bytes must refuse the online backup
/// (naming `qty`); SQL `BACKUP ... ALLOW CORRUPT` ships a marked
/// backup whose verify reports the marks and whose strict restore
/// refuses.
#[test]
fn online_backup_refuses_corrupt_sealed_column_unless_allow_corrupt() {
    use std::io::{Seek, SeekFrom, Write};
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 10);
    ok(&leader, "SEAL TABLE t");
    assert!(
        !find_named_files_online(&data, ".checksums").is_empty(),
        "SEAL must publish a .checksums sidecar"
    );
    // Zero the first qty value in every sealed qty file (same
    // length: no truncation, engine keeps running).
    let qtys = find_named_files_online(&data, "qty");
    assert!(!qtys.is_empty(), "sealed tree must hold qty files");
    for p in &qtys {
        let mut f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(p)
            .expect("open qty");
        f.seek(SeekFrom::Start(0)).expect("seek");
        f.write_all(&[0u8; 8]).expect("zero qty");
    }

    let dest = tmp.path().join("backup-corrupt");
    let err = backup_online(&leader, &dest, &opts_default())
        .expect_err("corrupt sealed source must refuse online backup");
    let msg = err.to_string();
    assert!(
        msg.contains("qty") && msg.contains(".checksums"),
        "refusal must name the file and sidecar: {msg}"
    );
    assert!(!dest.exists(), "refused backup must leave no destination");

    // SQL ALLOW CORRUPT ships the marked backup.
    let marked = tmp.path().join("backup-marked");
    ok(
        &leader,
        &format!("BACKUP TO '{}' ALLOW CORRUPT", marked.display()),
    );
    let manifest = fs::read_to_string(marked.join(BACKUP_MANIFEST_NAME)).expect("marked manifest");
    assert!(
        manifest.contains("source_corrupt\t") && manifest.contains("qty"),
        "manifest must record source_corrupt lines:\n{manifest}"
    );
    let v = verify_backup(&marked).expect("plain verify of marked backup");
    assert!(
        !v.source_corrupt.is_empty(),
        "verify report must carry source_corrupt marks"
    );
    let restored = tmp.path().join("restored-strict");
    assert!(
        restore_backup(&marked, &restored).is_err(),
        "strict restore must refuse a source-corrupt marked backup"
    );
    assert!(!restored.exists());
}

/// Healthy open (unsealed, never-checkpointed) partitions carry no
/// sidecar evidence and must never false-refuse an online backup:
/// they ship unverified with an empty corrupt list.
#[test]
fn online_backup_open_partition_without_sidecar_ships_unverified() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 5);
    let backup = tmp.path().join("backup-open");
    let report = backup_online(&leader, &backup, &opts_default()).expect("healthy backup");
    assert!(
        report.source_corrupt_files.is_empty(),
        "open partition must not be flagged corrupt: {:?}",
        report.source_corrupt_files
    );
    let v = verify_backup(&backup).expect("verify open backup");
    assert!(v.source_corrupt.is_empty());
}

/// Flip the first occurrence of `needle` in `path` to a different
/// same-length byte (external bit-rot shape).
fn flip_byte_in_file(path: &Path, needle: &[u8], replacement: u8) {
    let mut bytes = fs::read(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let at = bytes
        .windows(needle.len())
        .position(|w| w == needle)
        .unwrap_or_else(|| panic!("{needle:?} not found in {}", path.display()));
    bytes[at] = replacement;
    fs::write(path, &bytes).unwrap_or_else(|e| panic!("write {}: {e}", path.display()));
}

/// Issues #390/#395: online backup must apply the same metadata gate
/// as `admin verify-data` / offline backup. A same-length flip in
/// `.attrs` (stale `#end` trailer), a compressed generation's
/// `.compression` manifest (header CRC), or the root symbol dictionary
/// (per-entry CRC) must refuse the backup naming the file — on the
/// base tree all three backups succeeded and shipped the damage.
/// `ALLOW CORRUPT` (SQL) ships the scan-detected cases marked.
#[test]
fn online_backup_refuses_corrupt_metadata_unless_allow_corrupt() {
    // --- .attrs ---
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let data = tmp.path().join("data");
        let (leader, _state) = repl_leader(&data);
        ok(&leader, CREATE_T);
        insert_rows(&leader, 1, 10);
        ok(&leader, "SEAL TABLE t");
        let attrs = find_named_files_online(&data, ".attrs")
            .into_iter()
            .find(|p| {
                p.to_string_lossy()
                    .replace('\\', "/")
                    .contains("/2026.12.11/t/")
            })
            .expect(".attrs files");
        // Flip the sorted flag digit: the `#end` trailer no longer matches.
        flip_byte_in_file(&attrs, b"sorted ts ", b'X');
        let dest = tmp.path().join("backup-attrs");
        let err = backup_online(&leader, &dest, &opts_default())
            .expect_err("corrupt .attrs must refuse online backup");
        let msg = err.to_string();
        assert!(msg.contains(".attrs"), "refusal must name .attrs: {msg}");
        assert!(!dest.exists(), "refused backup must leave no destination");
        let marked = tmp.path().join("backup-attrs-marked");
        ok(
            &leader,
            &format!("BACKUP TO '{}' ALLOW CORRUPT", marked.display()),
        );
        let manifest =
            fs::read_to_string(marked.join(BACKUP_MANIFEST_NAME)).expect("marked manifest");
        assert!(
            manifest.contains("source_corrupt\t") && manifest.contains(".attrs"),
            "manifest must record the .attrs corrupt mark:\n{manifest}"
        );
    }
    // --- .compression manifest ---
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let data = tmp.path().join("data");
        let (leader, _state) = repl_leader(&data);
        ok(&leader, CREATE_T);
        insert_rows(&leader, 1, 10);
        ok(
            &leader,
            "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-12 10:00:00', 'S9', 9.0, 9)",
        );
        ok(&leader, "COMPRESS TABLE t FOR DATE '2026-12-11'");
        let manifests = find_named_files_online(&data, ".compression");
        assert!(!manifests.is_empty(), "COMPRESS must publish a manifest");
        flip_byte_in_file(&manifests[0], b"C1 ", b'X');
        let dest = tmp.path().join("backup-compression");
        let err = backup_online(&leader, &dest, &opts_default())
            .expect_err("corrupt .compression must refuse online backup");
        let msg = err.to_string();
        assert!(
            msg.contains(".compression") || msg.contains("manifest"),
            "refusal must name .compression / the manifest: {msg}"
        );
        assert!(!dest.exists(), "refused backup must leave no destination");
    }
    // --- root symbol dictionary ---
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let data = tmp.path().join("data");
        let (leader, _state) = repl_leader(&data);
        ok(&leader, CREATE_T);
        insert_rows(&leader, 1, 10);
        flip_byte_in_file(&data.join("sym"), b"S0", b'@');
        let dest = tmp.path().join("backup-sym");
        let err = backup_online(&leader, &dest, &opts_default())
            .expect_err("corrupt symbol dictionary must refuse online backup");
        let msg = err.to_string();
        assert!(
            msg.contains("sym") && msg.contains("CRC"),
            "refusal must name the dictionary CRC: {msg}"
        );
        assert!(!dest.exists(), "refused backup must leave no destination");
        let marked = tmp.path().join("backup-sym-marked");
        ok(
            &leader,
            &format!("BACKUP TO '{}' ALLOW CORRUPT", marked.display()),
        );
        let manifest =
            fs::read_to_string(marked.join(BACKUP_MANIFEST_NAME)).expect("marked manifest");
        assert!(
            manifest.contains("source_corrupt\t") && manifest.contains("sym"),
            "manifest must record the sym corrupt mark:\n{manifest}"
        );
    }
}

/// Live column files of `table` under `root` (raw or in a sealed
/// generation), filtered to paths containing `/<table>/`.
fn table_column_files(root: &Path, table: &str, name: &str) -> Vec<PathBuf> {
    let needle = format!("/{table}/");
    find_named_files_online(root, name)
        .into_iter()
        .filter(|p| p.to_string_lossy().replace('\\', "/").contains(&needle))
        .collect()
}

/// HIGH A (online half): deleting a whole column file from
/// the LIVE tree — sealed clustered, raw keyed, or open — must
/// refuse the online backup naming the file (never rc=0 with the
/// column silently absent), leaving no destination. Zero-length
/// truncation refuses identically. `ALLOW CORRUPT` (SQL) ships the
/// backup marked, with the corrupt marker in the SQL result row.
#[test]
fn online_backup_refuses_missing_and_zero_length_live_columns() {
    // Sealed clustered t.qty: deleted live.
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 10);
    ok(&leader, "SEAL TABLE t");
    let qtys: Vec<_> = table_column_files(&data, "t", "qty")
        .into_iter()
        .filter(|p| fs::metadata(p).map(|m| m.len() > 0).unwrap_or(false))
        .collect();
    assert!(!qtys.is_empty(), "sealed tree must hold qty files");
    for p in &qtys {
        fs::remove_file(p).expect("delete live sealed qty");
    }
    let dest = tmp.path().join("backup-missing-sealed");
    let err = backup_online(&leader, &dest, &opts_default())
        .expect_err("missing live sealed column must refuse online backup");
    assert!(
        err.to_string().contains("qty"),
        "refusal must name qty: {err}"
    );
    assert!(!dest.exists(), "refused backup must leave no destination");

    // SQL ALLOW CORRUPT ships it marked, marker in the result row.
    let marked = tmp.path().join("backup-missing-marked");
    let rows = match leader.execute(&format!("BACKUP TO '{}' ALLOW CORRUPT", marked.display())) {
        Ok(QueryResult::Rows(rs)) => {
            assert_eq!(
                rs.column_names(),
                [
                    "dest",
                    "wal_seq",
                    "term",
                    "files",
                    "bytes",
                    "source_corrupt",
                    "manifest_sha256"
                ]
                .map(str::to_string)
                .as_slice(),
                "BACKUP TO column names"
            );
            rs.to_text_rows()
        }
        other => panic!("ALLOW CORRUPT backup of missing column failed: {other:?}"),
    };
    assert_eq!(
        rows[0].len(),
        7,
        "dest/wal_seq/term/files/bytes/source_corrupt/manifest_sha256"
    );
    let marker = rows[0][5].clone().unwrap_or_default();
    assert!(
        marker.contains("source_corrupt") && marker.contains("qty"),
        "SQL result must carry the corrupt marker: {marker:?}"
    );
    let manifest = fs::read_to_string(marked.join(BACKUP_MANIFEST_NAME)).expect("marked manifest");
    assert!(
        manifest.contains("source_corrupt\t") && manifest.contains("qty"),
        "manifest must mark the missing column:\n{manifest}"
    );
    let v = verify_backup(&marked).expect("plain verify of marked backup");
    assert!(!v.source_corrupt.is_empty(), "verify must carry marks");
    assert!(
        verify_backup_deep(&marked).is_err(),
        "deep verify must refuse the marked backup"
    );
    let restored = tmp.path().join("restored-strict");
    assert!(
        restore_backup(&marked, &restored).is_err(),
        "strict restore must refuse"
    );
    assert!(!restored.exists());

    // Raw keyed k.v: deleted live.
    let tmp2 = tempfile::tempdir().expect("tempdir");
    let data2 = tmp2.path().join("data");
    let (leader2, _s2) = repl_leader(&data2);
    ok(&leader2, "CREATE TABLE k (id LONG PRIMARY KEY, v LONG)");
    ok(&leader2, "INSERT INTO k VALUES (1, 10), (2, 20), (3, 30)");
    let vs = table_column_files(&data2, "k", "v")
        .into_iter()
        .filter(|p| fs::metadata(p).map(|m| m.len() > 0).unwrap_or(false))
        .collect::<Vec<_>>();
    assert!(!vs.is_empty(), "keyed tree must hold v files");
    for p in &vs {
        fs::remove_file(p).expect("delete live keyed v");
    }
    let dest2 = tmp2.path().join("backup-missing-keyed");
    let err2 = backup_online(&leader2, &dest2, &opts_default())
        .expect_err("missing live keyed column must refuse online backup");
    assert!(
        err2.to_string().contains("k/v"),
        "refusal must name k/v: {err2}"
    );
    assert!(!dest2.exists());

    // Open o.v: deleted live.
    let tmp3 = tempfile::tempdir().expect("tempdir");
    let data3 = tmp3.path().join("data");
    let (leader3, _s3) = repl_leader(&data3);
    ok(&leader3, "CREATE TABLE o (id LONG, v LONG)");
    ok(&leader3, "INSERT INTO o VALUES (1, 10), (2, 20), (3, 30)");
    let vs3 = table_column_files(&data3, "o", "v")
        .into_iter()
        .filter(|p| fs::metadata(p).map(|m| m.len() > 0).unwrap_or(false))
        .collect::<Vec<_>>();
    assert!(!vs3.is_empty(), "open tree must hold v files");
    for p in &vs3 {
        fs::remove_file(p).expect("delete live open v");
    }
    let dest3 = tmp3.path().join("backup-missing-open");
    let err3 = backup_online(&leader3, &dest3, &opts_default())
        .expect_err("missing live open column must refuse online backup");
    assert!(
        err3.to_string().contains("o/v"),
        "refusal must name o/v: {err3}"
    );
    assert!(!dest3.exists());

    // Sealed t.qty: zero-length live.
    let tmp4 = tempfile::tempdir().expect("tempdir");
    let data4 = tmp4.path().join("data");
    let (leader4, _s4) = repl_leader(&data4);
    ok(&leader4, CREATE_T);
    insert_rows(&leader4, 1, 10);
    ok(&leader4, "SEAL TABLE t");
    for p in table_column_files(&data4, "t", "qty") {
        fs::write(&p, []).expect("zero live sealed qty");
    }
    let dest4 = tmp4.path().join("backup-zero-sealed");
    let err4 = backup_online(&leader4, &dest4, &opts_default())
        .expect_err("zero-length live sealed column must refuse");
    assert!(
        err4.to_string().contains("qty"),
        "refusal must name qty: {err4}"
    );
    assert!(!dest4.exists());

    // Keyed k.v: zero-length live.
    let tmp5 = tempfile::tempdir().expect("tempdir");
    let data5 = tmp5.path().join("data");
    let (leader5, _s5) = repl_leader(&data5);
    ok(&leader5, "CREATE TABLE k (id LONG PRIMARY KEY, v LONG)");
    ok(&leader5, "INSERT INTO k VALUES (1, 10), (2, 20), (3, 30)");
    for p in table_column_files(&data5, "k", "v") {
        fs::write(&p, []).expect("zero live keyed v");
    }
    let dest5 = tmp5.path().join("backup-zero-keyed");
    let err5 = backup_online(&leader5, &dest5, &opts_default())
        .expect_err("zero-length live keyed column must refuse");
    assert!(
        err5.to_string().contains("k/v"),
        "refusal must name k/v: {err5}"
    );
    assert!(!dest5.exists());
}

/// LOW-1 (online half): a symlinked live column file must
/// refuse the online backup, agreeing with offline.
#[cfg(unix)]
#[test]
fn online_backup_refuses_symlinked_live_column() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 10);
    ok(&leader, "SEAL TABLE t");
    let qtys: Vec<_> = table_column_files(&data, "t", "qty")
        .into_iter()
        .filter(|p| fs::metadata(p).map(|m| m.len() > 0).unwrap_or(false))
        .collect();
    assert!(!qtys.is_empty());
    for p in &qtys {
        let orig = p.with_extension("orig");
        fs::rename(p, &orig).expect("rename qty aside");
        std::os::unix::fs::symlink(&orig, p).expect("symlink qty");
    }
    let dest = tmp.path().join("backup-symlink");
    let err = backup_online(&leader, &dest, &opts_default())
        .expect_err("symlinked live column must refuse online backup");
    assert!(
        err.to_string().contains("symlink"),
        "refusal must say symlink: {err}"
    );
    assert!(!dest.exists());
}

/// HIGH A guard: the missing-column refusal must NOT
/// false-refuse healthy backups while other tables churn through
/// DELETE + UPDATE + SEAL + DROP/CREATE. The snapshot cut holds
/// the seal-publish and catalog guards, and generation flips or
/// DROPs queued behind a copy must never leak into its verdicts.
#[test]
fn online_backups_under_delete_update_seal_drop_churn_succeed() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 20);
    ok(&leader, "SEAL TABLE t");
    ok(&leader, "CREATE TABLE u (id LONG, v LONG)");
    ok(
        &leader,
        "CREATE TABLE w (id LONG, sym SYMBOL, v LONG) CLUSTER BY (sym)",
    );
    for i in 0..20 {
        ok(
            &leader,
            &format!("INSERT INTO w VALUES ({i}, 'S{}', {i})", i % 3),
        );
    }

    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    // Writer churn on t/u/w: inserts, updates, deletes.
    for tid in 0..2u64 {
        let engine = Arc::clone(&leader);
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let n = 100_000 + tid * 1_000_000 + i;
                let _ = engine.execute(&format!(
                    "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 10:{:02}:{:02}', 'C{tid}', {n}.0, {n})",
                    (i / 60) % 60,
                    i % 60,
                ));
                let _ = engine.execute("UPDATE t SET qty = qty + 1 WHERE sym = 'C0'");
                let _ = engine.execute(&format!("DELETE FROM t WHERE qty = {n}"));
                let _ = engine.execute(&format!("INSERT INTO u VALUES ({n}, {n})"));
                let _ = engine.execute(&format!("DELETE FROM u WHERE id = {n}"));
                let _ = engine.execute(&format!(
                    "INSERT INTO w VALUES ({n}, 'S{}', {n})",
                    n % 3
                ));
                let _ = engine.execute(&format!("DELETE FROM w WHERE id = {}", n.wrapping_sub(5)));
                i += 1;
                std::thread::sleep(Duration::from_millis(1));
            }
        }));
    }
    // Seal churn on w + scratch-table CREATE/DROP churn.
    {
        let engine = Arc::clone(&leader);
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let _ = engine.execute("SEAL TABLE w");
                let _ = engine.execute("CREATE TABLE scratch (id LONG, v LONG)");
                let _ = engine.execute(&format!("INSERT INTO scratch VALUES ({i}, {i})"));
                let _ = engine.execute("DROP TABLE scratch");
                i += 1;
                std::thread::sleep(Duration::from_millis(3));
            }
        }));
    }
    std::thread::sleep(Duration::from_millis(30));
    // #382 round 11: online backup now refuses a poisoned node
    // (intended guard). Under this churn the leader's pipelined
    // apply can poison on a DeleteCommit layout mismatch — a seal
    // flips the layout epoch between delete-plan capture and apply
    // (pre-existing race in apply planning, untouched by round 11;
    // poison clears only on restart). A poison refusal is therefore
    // accepted here, but it is the ONLY accepted refusal: the
    // missing-column false-refuse this test patrols still panics,
    // every healthy round must verify, and no round may succeed
    // again after a poison refusal (poison never clears in-process).
    let mut successes = 0u32;
    let mut seen_poison = false;
    for round in 0..20 {
        let dest = tmp.path().join(format!("churn-backup-{round}"));
        match backup_online(&leader, &dest, &opts_default()) {
            Ok(_) => {
                assert!(
                    !seen_poison,
                    "churn backup round {round} succeeded after a poison refusal"
                );
                verify_backup(&dest)
                    .unwrap_or_else(|e| panic!("churn backup round {round} failed verify: {e}"));
                fs::remove_dir_all(&dest).expect("remove churn backup");
                successes += 1;
            }
            Err(e) if e.to_string().contains("apply state poisoned") => {
                seen_poison = true;
            }
            Err(e) => panic!("churn backup round {round} false-refused: {e}"),
        }
    }
    assert!(
        successes > 0 || seen_poison,
        "churn produced neither a verified backup nor a poison refusal"
    );
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().expect("churn writer");
    }
}

/// #523 deadlock regression: the snapshot capture held a catalog
/// READ guard for the whole capture and then re-acquired the same
/// std RwLock read guard on the same thread to walk the catalog.
/// std RwLock is writer-preferring for new readers: with a DDL writer
/// (CREATE/DROP/ALTER) queued for the catalog write lock between the
/// two acquisitions, the second read parks forever — the thread
/// waits for its own first read guard, itself waits for the queued
/// writer, and every apply/publish behind the capture's other locks
/// (repl write lock, pipeline barrier, seal-publish guard, snapshot
/// gate) freezes with it (the mg509 whole-file hang: all threads in
/// futex waits, no log progress).
///
/// Choreography: the fault hook parks the backup's capture thread
/// after its first catalog read is held; a pg_catalog query on a
/// second thread queues for the catalog write lock (its virtual-
/// catalog refresh takes the write lock without the repl locks the
/// capture holds, unlike DDL which parks on those first); the park
/// is released and the backup must finish (and verify) well within
/// the deadline — pre-fix it hangs at the second catalog read forever.
#[cfg(feature = "fault-inject")]
#[test]
fn online_backup_with_catalog_writer_queued_during_capture_completes() {
    use esuyo_tsdb::repl::snapshot::{
        release_snapshot_pause, set_snapshot_pause_for_root, wait_snapshot_pause,
    };
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, _state) = repl_leader(&data);
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 10);
    ok(&leader, "SEAL TABLE t");

    set_snapshot_pause_for_root(1, Some(&data));
    let dest = tmp.path().join("backup-523");
    let (tx, rx) = std::sync::mpsc::channel();
    let backup_engine = Arc::clone(&leader);
    let backup_dest = dest.clone();
    let backup_handle = std::thread::spawn(move || {
        let r = backup_online(&backup_engine, &backup_dest, &opts_default());
        let _ = tx.send(r);
    });
    assert!(
        wait_snapshot_pause(1, Duration::from_secs(30)),
        "snapshot capture never parked at the fault point"
    );

    // Queue a catalog writer behind the capture's held read guard.
    // A pg_catalog query is the writer that can queue here: execute()
    // refreshes the virtual catalogs (taking the catalog WRITE lock
    // to register them) before planning, without taking the repl
    // write lock or pipeline barrier the capture holds — ordinary
    // DDL would park on those first and never reach the catalog.
    let (wtx, wrx) = std::sync::mpsc::channel();
    let writer_engine = Arc::clone(&leader);
    let writer_handle = std::thread::spawn(move || {
        let _ = wtx.send(());
        let _ = writer_engine.execute("SELECT relname FROM pg_catalog.pg_class");
    });
    wrx.recv_timeout(Duration::from_secs(10))
        .expect("writer thread never started");
    // Let the writer reach and queue on the catalog write lock. It
    // signals before executing; the park holds no deadline pressure
    // (the hook self-releases after 30 s), so 2 s is ample for the
    // in-process statement to park in the write acquisition.
    std::thread::sleep(Duration::from_secs(2));

    release_snapshot_pause();
    let backup_result = rx
        .recv_timeout(Duration::from_secs(60))
        .unwrap_or_else(|_| {
            panic!(
                "online backup deadlocked with a catalog writer queued \
             during capture (#523 recursive catalog read)"
            )
        });
    backup_result.expect("online backup must succeed once released");
    verify_backup(&dest).expect("backup taken under queued writer must verify");
    backup_handle.join().expect("backup thread");

    // The queued pg_catalog query now proceeds (capture guards dropped).
    timeout_join(writer_handle, Duration::from_secs(60))
        .expect("queued pg_catalog query never completed after the backup");
    let _ = fs::remove_dir_all(&dest);
}

#[cfg(feature = "fault-inject")]
fn timeout_join<T: Send + 'static>(
    handle: std::thread::JoinHandle<T>,
    timeout: Duration,
) -> Option<T> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(handle.join());
    });
    rx.recv_timeout(timeout).ok().and_then(|r| r.ok())
}

/// txdml3 deadlock regression: an explicit-transaction COMMIT (and
/// the statement kinds that can run inside the block) must not wedge
/// against a background seal publish that is parked just before
/// publishing. The publish needs the table commit guard; the old
/// manual-repl commit held that guard across the inline apply's
/// root-wide settle wait, so commit and publish deadlocked whenever
/// a seal was pending at COMMIT time (the merge hang in
/// `high4_backup_inside_explicit_tx_refused`).
///
/// Setup per kind: a date-roll INSERT schedules a bg seal of the
/// 2026-12-11 partition on the leader; the fault hook parks its
/// worker at pause point 3 (before publish). The scenario then runs
/// BEGIN / staged INSERT / KIND / COMMIT on a pgwire session. The
/// pause is released ~1 s in; the scenario must finish well within
/// the 60 s deadline (pre-fix it hangs forever).
#[cfg(feature = "fault-inject")]
async fn txdml3_scenario(
    client: tokio_postgres::Client,
    kind: String,
    dest: PathBuf,
) -> Result<(), String> {
    let kind = kind.as_str();
    client
        .simple_query("BEGIN")
        .await
        .map_err(|e| format!("BEGIN: {e}"))?;
    client
        .simple_query(
            "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 12:00:00', 'Y', 991.0, 991)",
        )
        .await
        .map_err(|e| format!("staged INSERT: {e}"))?;
    // KIND runs inside the block; its own result is deliberately not
    // asserted here (several kinds are refused in a block, like
    // BACKUP) — the regression is that nothing may hang.
    match kind {
        "commit-only" | "wait-marker" => {}
        "backup" => {
            let _ = client
                .simple_query(&format!("BACKUP TO '{}'", dest_sql(&dest)))
                .await;
        }
        "copy" => {
            let payload: &[u8] = b"2026-12-11 12:30:00\tZ\t1.5\t992\n";
            if let Ok(stmt) = client.prepare("COPY t FROM STDIN").await {
                if let Ok(sink) = client.copy_in(&stmt).await {
                    use futures::SinkExt as _;
                    tokio::pin!(sink);
                    let _ = sink
                        .as_mut()
                        .send(bytes::Bytes::copy_from_slice(payload))
                        .await;
                    let _ = sink.as_mut().finish().await;
                }
            }
        }
        "truncate" => {
            let _ = client.simple_query("TRUNCATE TABLE t").await;
            let _ = client.simple_query(
                "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-11 12:45:00', 'W', 993.0, 993)",
            ).await;
        }
        "seal" => {
            let _ = client
                .simple_query("SEAL TABLE t FOR DATE '2026-12-11'")
                .await;
        }
        "compress" => {
            let _ = client
                .simple_query("COMPRESS TABLE t FOR DATE '2026-12-11'")
                .await;
        }
        "vacuum" => {
            let _ = client
                .simple_query("VACUUM TABLE t FOR DATE '2026-12-11'")
                .await;
        }
        "alter" => {
            let _ = client
                .simple_query("ALTER TABLE t ADD COLUMN extra LONG DEFAULT 0")
                .await;
        }
        "create-index" => {
            let _ = client.simple_query("CREATE INDEX idx_kind ON t (px)").await;
        }
        "drop-index" => {
            let _ = client.simple_query("DROP INDEX idx_pre").await;
        }
        "checkpoint" => {
            let _ = client.simple_query("CHECKPOINT").await;
        }
        "wait-for-seq" => {
            let _ = client
                .simple_query("SELECT esuyo_wait_for_seq(1, 1000)")
                .await;
        }
        other => return Err(format!("unknown kind {other}")),
    }
    // A refused KIND (e.g. BACKUP, SQLSTATE 25001) aborts the block:
    // COMMIT then succeeds while discarding the staged row
    // (25P02 semantics, as in high4). Verify the marker landed; if
    // not, fall through to the clean re-stage + commit below.
    let marker_qty: i64 = if kind == "truncate" { 993 } else { 991 };
    let landed = client.simple_query("COMMIT").await.is_ok()
        && client
            .query("SELECT qty FROM t WHERE qty = $1", &[&marker_qty])
            .await
            .is_ok_and(|rows| !rows.is_empty());
    if landed {
        return Ok(());
    }
    {
        // The block was aborted (e.g. refused KIND): roll back
        // and commit a clean staged insert so the completion
        // assertion below can check visibility.
        let _ = client.simple_query("ROLLBACK").await;
        client
            .simple_query("BEGIN")
            .await
            .map_err(|e| format!("re-BEGIN: {e}"))?;
        // Fresh partition date for the clean re-stage: the KIND
        // may have legitimately changed the layout of the
        // 2026-12-11 partition (e.g. COMPRESS), which rightly
        // fences a re-audited insert into it — irrelevant to the
        // no-hang regression this test pins.
        client
            .simple_query(
                "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-13 12:00:00', 'Y', 991.0, 991)",
            )
            .await
            .map_err(|e| format!("re-staged INSERT: {e}"))?;
        if kind == "truncate" {
            let _ = client.simple_query("TRUNCATE TABLE t").await;
            let _ = client.simple_query(
                    "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-13 12:45:00', 'W', 993.0, 993)",
                ).await;
        }
        client
            .simple_query("COMMIT")
            .await
            .map_err(|e| match e.as_db_error() {
                Some(db) => format!("clean COMMIT: {} {}", db.code().code(), db.message()),
                None => format!("clean COMMIT: {e}"),
            })?;
        Ok(())
    }
}

/// Serializes the txdml3 kinds: the bg-seal pause hooks are
/// process-global one-shots, so two txdml3 tests running
/// concurrently in this binary could steal each other's parked
/// publish (one test's `wait_pause` observes the other's park,
/// its `release_pause` releases the wrong publish) and turn the
/// deterministic interleaving into a race under suite load.
#[cfg(feature = "fault-inject")]
static TXDML3_PAUSE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(feature = "fault-inject")]
async fn txdml3_one_kind(replicated: bool, kind: &str) {
    let _pause_guard = TXDML3_PAUSE_LOCK.lock().await;
    use esuyo_tsdb::bg_seal;
    use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};

    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let leader: Arc<Engine> = if replicated {
        repl_leader(&data).0
    } else {
        Arc::new(Engine::open(&data).expect("standalone engine"))
    };
    ok(&leader, CREATE_T);
    insert_rows(&leader, 1, 2);
    if kind == "drop-index" {
        ok(&leader, "CREATE INDEX idx_pre ON t (qty)");
    }
    // Warm-up date roll BEFORE arming the pause: settles every
    // auto-seal job the setup inserts scheduled (including the
    // epoch partition), so the trigger roll below is the only job
    // in flight when the hook arms.
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-12 10:00:00', 'N', 9.0, 900)",
    );
    bg_seal::wait_all_settled(&data);
    esuyo_tsdb::bg_vacuum::wait_all_settled(&data);
    // Park the next bg-seal publish (point 3) for this data root.
    bg_seal::set_pause_for_root(3, Some(&data));
    // Trigger date roll: schedules the bg seal of the 2026-12-12
    // partition (leader auto-seal preflight in manual repl mode,
    // standalone auto-seal otherwise) and returns without waiting
    // for publish — the worker parks at publish holding no locks.
    ok(
        &leader,
        "INSERT INTO t (ts, sym, px, qty) VALUES ('2026-12-13 10:00:00', 'M', 9.5, 901)",
    );
    // Bounded wait on the real condition (worker parked at the
    // publish point). The deadline must stay generous: under
    // suite load the parked worker's thread can take far longer
    // than its quiet-machine build time to reach the checkpoint.
    let parked = tokio::task::spawn_blocking(|| bg_seal::wait_pause(3, Duration::from_secs(120)))
        .await
        .expect("wait_pause task");
    assert!(parked, "bg seal never parked at publish for kind {kind}");
    let _pg = pg_start(
        Arc::clone(&leader),
        PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            ..Default::default()
        },
    )
    .await
    .expect("pg start");
    let addr = _pg.local_addr();
    let mut cfg = tokio_postgres::Config::new();
    cfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let dest = tmp.path().join(format!("txdml3-backup-{kind}"));
    let scenario = tokio::spawn(txdml3_scenario(client, kind.to_string(), dest));
    // Let the scenario reach its blocking point, then release the
    // parked publish. Pre-fix the commit thread held the commit
    // guard the publish needs: releasing changed nothing and the
    // scenario hung past the deadline. Release timing is not
    // load-bearing post-fix in either direction (publish first:
    // the COMMIT's settle finds it done; COMMIT first: the
    // release unblocks the settle) — the bounded poll below only
    // avoids releasing under a scenario that already finished
    // (refused kinds take the clean second commit, which does
    // not touch the parked partition). The 60 s outcome timeout
    // below is the bound that judges a genuine hang.
    let release_deadline = std::time::Instant::now() + Duration::from_secs(1);
    while !scenario.is_finished() && std::time::Instant::now() < release_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    bg_seal::release_pause();
    let outcome = tokio::time::timeout(Duration::from_secs(60), scenario).await;
    let outcome = outcome
        .unwrap_or_else(|_| panic!("kind {kind} scenario hung >60s (txdml3 deadlock)"))
        .expect("scenario task panicked");
    outcome.unwrap_or_else(|e| panic!("kind {kind} scenario failed: {e}"));
    // The staged row (or the truncate replacement) must be visible.
    let marker = if kind == "truncate" { "993" } else { "991" };
    let visible = (0..100).any(|_| {
        let rows = t_rows(&leader);
        let found = rows.iter().any(|r| r[4].as_deref() == Some(marker));
        if !found {
            std::thread::sleep(Duration::from_millis(50));
        }
        found
    });
    assert!(
        visible,
        "kind {kind}: committed marker row {marker} not visible"
    );
    if kind == "truncate" {
        let rows = t_rows(&leader);
        assert!(
            rows.iter().all(|r| r[4].as_deref() == Some("993")),
            "kind truncate: table not replaced atomically: {rows:?}"
        );
    }
}

#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn txdml3_commit_with_pending_seal_manual_leader_all_kinds() {
    for kind in [
        "commit-only",
        "backup",
        "seal",
        "compress",
        "vacuum",
        "alter",
        "create-index",
        "drop-index",
        "truncate",
        "copy",
        "checkpoint",
        "wait-for-seq",
    ] {
        txdml3_one_kind(true, kind).await;
    }
}

#[cfg(feature = "fault-inject")]
#[tokio::test(flavor = "multi_thread")]
async fn txdml3_commit_with_pending_seal_standalone() {
    for kind in ["commit-only", "backup", "truncate"] {
        txdml3_one_kind(false, kind).await;
    }
}

// ---------------------------------------------------------------------------
// Issue #601: roles/grants (and the other root-level catalogs that ride
// the role catalog: sequence definitions, per-role GUCs, object
// owners/default privileges) must survive every path that drops the
// WAL records that created them: online backup + restore, PITR from
// an online base, snapshot install, and admin compact + restart.
// ---------------------------------------------------------------------------

fn repl_leader_sized(root: &Path, wal_segment_bytes: u64) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        mode: ReplMode::Manual,
        node_id: "leader-601".to_string(),
        initial_role: Some(Role::Leader),
        wal_segment_bytes,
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

/// Build the #601 fixture on a manual leader: table + row, two roles
/// with a membership and a table grant, a standalone sequence
/// advanced once, a view and a function. Returns nothing; assertions
/// about the carried state live in [`assert_601_state_carried`].
fn build_601_fixture(leader: &Engine) {
    ok(leader, "CREATE TABLE rt (ts TIMESTAMP, a INT)");
    ok(
        leader,
        "INSERT INTO rt VALUES ('2026-12-11 10:00:00', 1), \
         ('2026-12-11 11:00:00', 2)",
    );
    ok(leader, "CREATE ROLE analyst601 NOLOGIN");
    ok(
        leader,
        "CREATE ROLE alice601 LOGIN PASSWORD 'Str0ng!Passw0rd'",
    );
    ok(leader, "GRANT analyst601 TO alice601");
    ok(leader, "GRANT SELECT ON rt TO analyst601");
    ok(leader, "ALTER ROLE alice601 SET statement_timeout = '5s'");
    ok(leader, "CREATE SEQUENCE seq601 START WITH 10");
    let first = text_rows(leader, "SELECT nextval('seq601')");
    assert_eq!(first[0][0].as_deref(), Some("10"), "seq601 first value");
    ok(leader, "CREATE VIEW v601 AS SELECT a FROM rt");
    ok(
        leader,
        "CREATE FUNCTION f601(x LONG) RETURNS LONG AS $$ x * 2 $$",
    );
}

/// The carried-state oracle: roles, membership-derived grant, the
/// standalone sequence (definition + advanced high-water), the view
/// and the function all answer on `engine`.
fn assert_601_state_carried(engine: &Engine, ctx: &str) {
    let names: Vec<String> = text_rows(engine, "SELECT rolname FROM pg_roles ORDER BY rolname")
        .iter()
        .filter_map(|r| r.first().cloned().flatten())
        .collect();
    for want in ["alice601", "analyst601"] {
        assert!(
            names.iter().any(|n| n == want),
            "{ctx}: pg_roles missing {want}: {names:?}"
        );
    }
    // Membership + grant chain: alice601 inherits analyst601's SELECT.
    let r = engine
        .execute_as_user(
            "SELECT has_table_privilege('rt', 'SELECT')",
            9601,
            "alice601",
        )
        .unwrap_or_else(|e| panic!("{ctx}: has_table_privilege as alice601: {e}"));
    let rows = match r {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("{ctx}: expected rows, got {other:?}"),
    };
    assert_eq!(
        rows[0][0].as_deref(),
        Some("t"),
        "{ctx}: alice601 must hold SELECT on rt via analyst601 membership: {rows:?}"
    );
    // Per-role GUC defaults live in the same durable catalog file.
    let root = engine.root().expect("disk engine root");
    let roles_text = fs::read_to_string(root.join(".roles"))
        .unwrap_or_else(|e| panic!("{ctx}: .roles readable at restored root: {e}"));
    assert!(
        roles_text.contains("ROLEGUC\talice601\tstatement_timeout\t5s"),
        "{ctx}: per-role GUC missing from carried .roles:\n{roles_text}"
    );
    // Standalone sequence definition survived and did not restart:
    // the leader handed out 10, so the next value is past the
    // reserved block, never 10 again.
    let next = text_rows(engine, "SELECT nextval('seq601')")[0][0]
        .clone()
        .expect("nextval value");
    let next_val: i64 = next.parse().expect("nextval is numeric");
    assert!(
        next_val > 10,
        "{ctx}: seq601 restarted after restore (nextval={next_val})"
    );
    // View and function definitions survived. (Row count varies by
    // path: the compact/PITR fixtures insert past the base rows.)
    let vrows = text_rows(engine, "SELECT a FROM v601 ORDER BY a");
    assert!(
        vrows.len() >= 2,
        "{ctx}: view v601 must return the base rows: {vrows:?}"
    );
    let frows = text_rows(engine, "SELECT f601(21)");
    assert_eq!(
        frows[0][0].as_deref(),
        Some("42"),
        "{ctx}: function f601: {frows:?}"
    );
}

#[test]
fn online_backup_restore_carries_roles_grants_sequence_view_function_601() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    build_601_fixture(&leader);

    let backup = tmp.path().join("backup");
    backup_online(&leader, &backup, &opts_default()).expect("online backup");
    verify_backup(&backup).expect("verify online backup");
    drop(state);
    drop(leader);

    // The backup's data tree must physically carry the durable
    // catalog file (online backups ship no WAL to replay it from).
    let roles_in_backup = backup.join(BACKUP_DATA_DIR).join(".roles");
    assert!(
        roles_in_backup.is_file(),
        ".roles missing from online backup tree at {}",
        roles_in_backup.display()
    );

    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore online backup");
    let engine = Engine::open(&restored).expect("open restored");
    assert_601_state_carried(&engine, "online restore");
    eprintln!("online-backup-601 cases examined: N=1 backup+restore+carry-oracle");
}

#[test]
fn pitr_from_online_base_carries_roles_601() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader(&data);
    build_601_fixture(&leader);

    let backup = tmp.path().join("backup");
    let report = backup_online(&leader, &backup, &opts_default()).expect("base backup");
    let base_seq = report.wal_seq.expect("base wal_seq");
    // Post-base writes only; the role records are <= base_seq, so
    // PITR replay (base_seq+1..) cannot recreate them — they must
    // come from the base backup's files.
    for i in 0..5 {
        ok(
            &leader,
            &format!("INSERT INTO rt VALUES ('2026-12-12 10:0{i}:00', {i})"),
        );
    }
    let after_seq = state.applied_seq();
    assert!(after_seq > base_seq);
    let archive = tmp.path().join("wal-archive");
    archive_wal_segments(&data.join("wal"), &archive).expect("archive wal");
    drop(state);
    drop(leader);

    let pitr = tmp.path().join("pitr");
    restore_backup_until(&backup, &pitr, &archive, after_seq).expect("pitr restore");
    let engine = Engine::open(&pitr).expect("open pitr");
    assert_601_state_carried(&engine, "pitr");
    assert_eq!(
        text_rows(&engine, "SELECT COUNT(*) FROM rt")[0][0].as_deref(),
        Some("7"),
        "pitr rows at until_seq"
    );
    eprintln!("pitr-601 cases examined: N=1 base+archive+replay+carry-oracle");
}

#[test]
fn compact_then_restart_keeps_roles_601() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    let (leader, state) = repl_leader_sized(&data, 4096);
    build_601_fixture(&leader);
    // The leader's durable catalog file must already hold the
    // fixture (pre-fix it stayed empty/absent: the optimistic
    // install's WAL apply was an equal-version no-op that never
    // persisted).
    let roles_file = data.join(".roles");
    assert!(
        roles_file.is_file(),
        ".roles must be persisted on the leader after CREATE ROLE \
         (missing at {})",
        roles_file.display()
    );
    // Rotate many small WAL segments past the role records, then
    // compact exactly like `admin compact` (persist the applied
    // floor, then compact_before(applied+1) via the WAL primitive).
    for batch in 0..200 {
        let mut values = String::new();
        for i in 0..20 {
            if i > 0 {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-13 10:{:02}:{:02}', {})",
                batch % 60,
                i,
                batch * 20 + i
            ));
        }
        ok(&leader, &format!("INSERT INTO rt VALUES {values}"));
    }
    let _ = state.persist_state();
    let before = state.applied_seq() + 1;
    let wal = state.wal().expect("leader wal");
    wal.compact_before(before).expect("compact");
    let first = wal.first_seq();
    assert!(
        first > 20,
        "compact must delete the segments holding the early role \
         records (first_seq={first})"
    );
    drop(wal);
    drop(state);
    drop(leader);

    // Restart on the compacted tree: WAL replay starts past the
    // role records, so the catalog must come from `.roles`.
    let (reopened, _state2) = repl_leader_sized(&data, 4096);
    assert_601_state_carried(&reopened, "compact+restart");
    eprintln!("compact-601 cases examined: N=1 compact+restart+carry-oracle");
}
