//! #468: a certified partition whose column bytes were lost after
//! certification must refuse every read loudly instead of serving the
//! torn prefix (20 of 120 acked rows on the pre-fix tree).
//!
//! #459: the manifest-certified heal cut restores certified overlay
//! pointers (§5.2 step 3), and a read-only open refuses when a
//! certified overlay payload is missing (§5.2 step 4) instead of
//! falling back to uncertified on-disk pointers.
//!
//! On pristine main 552ec421 the read-path cases fail: queries return
//! the torn prefix, legacy recovery truncates healthy columns down to
//! the torn minimum, the heal cut leaves a rogue whole-partition
//! `.deleted` pointer in place, and the read-only view degrades to
//! the rogue on-disk pointer.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Database, Engine, EngineOptions, PartitionManifest, ReplConfig, ReplState};

/// One-case harness self-test (worker-rules v4.26/v4.27): runs the
/// same test binary through the same compile path as the real cases.
#[test]
fn partial_read_468_selftest() {
    assert_eq!(120 * 8 - 100 * 8, 160, "torn ts file keeps 20 of 120 rows");
    eprintln!("PARTIAL468_SELFTEST cases=1 N=1");
}

fn open_repl(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("engine open");
    (Arc::new(engine), state)
}

fn storage_dir(part_root: &Path) -> PathBuf {
    if let Ok(text) = std::fs::read_to_string(part_root.join("CURRENT")) {
        let name = text.trim();
        if name.starts_with("gen-") {
            return part_root.join(name);
        }
    }
    part_root.to_path_buf()
}

fn copy_tree(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("mkdir dst");
    for entry in std::fs::read_dir(src).expect("read_dir") {
        let entry = entry.expect("entry");
        let to = dst.join(entry.file_name());
        if entry.path().is_dir() {
            copy_tree(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).expect("copy file");
        }
    }
}

/// Poll until the partition manifest satisfies `pred`, driving the
/// throttled checkpoint with scratch inserts (bootcut_397 pattern).
fn wait_manifest(
    engine: &Engine,
    part: &Path,
    secs: u64,
    what: &str,
    pred: impl Fn(&PartitionManifest) -> bool,
) -> PartitionManifest {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    loop {
        if let Ok(Some(m)) = PartitionManifest::read_from(part) {
            if pred(&m) {
                return m;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "manifest predicate not met within {secs}s: {what}"
        );
        let _ = engine.execute("INSERT INTO scratch VALUES ('2026-12-11T10:00:00', 1.0)");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

/// Build a checkpointed tree: table `t` with 120 acked rows on
/// 2026.12.12 (`rid` 0..120), one row on 2026.12.11, a `quotes`
/// table, a certified manifest (rows=120, sidecar present) for the
/// 12.12 partition. Returns the tempdir (tree root inside).
fn certified_tree() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = open_repl(&root);
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, rid LONG, px DOUBLE)")
        .expect("create t");
    engine
        .execute("CREATE TABLE quotes (ts TIMESTAMP, rid LONG, bid DOUBLE)")
        .expect("create quotes");
    engine
        .execute("CREATE TABLE scratch (ts TIMESTAMP, px DOUBLE)")
        .expect("create scratch");
    let mut values = String::new();
    for i in 0..120i64 {
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-12 00:{:02}:{:02}', 'S{}', {}, {})",
            (i / 60) % 60,
            i % 60,
            i % 10,
            i,
            1.0 + i as f64
        ));
    }
    engine
        .execute(&format!("INSERT INTO t VALUES {values}"))
        .expect("insert 120");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 09:00:00', 'S0', 1000, 9.5)")
        .expect("insert other partition row");
    engine
        .execute("INSERT INTO quotes VALUES ('2026-12-12 00:00:30', 30, 3.5)")
        .expect("insert quote");
    // No-op DELETE triggers certification of t at the watermark.
    engine
        .execute("DELETE FROM t WHERE rid = 999999")
        .expect("delete triggers checkpoint");
    let part = root.join("2026.12.12").join("t");
    let m = wait_manifest(&engine, &part, 30, "t certified rows=120", |m| {
        m.rows == 120
    });
    assert_eq!(m.rows, 120, "certified physical rows");
    let storage = storage_dir(&part);
    assert!(
        storage.join(".checksums").exists(),
        "sidecar present (the #468 shape: manifest verdict must not be masked by it)"
    );
    assert_eq!(
        std::fs::metadata(storage.join("rid"))
            .expect("rid len")
            .len(),
        120 * 8,
        "certified rid bytes"
    );
    drop(state);
    drop(engine);
    (dir, root)
}

fn tear_column(root: &Path, table: &str, date: &str, file: &str, drop_bytes: u64) -> PathBuf {
    let part_root = root.join(date).join(table);
    let path = storage_dir(&part_root).join(file);
    let len = std::fs::metadata(&path).expect("column file").len();
    assert!(len > drop_bytes, "{file} too small to tear: {len}");
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("open column");
    f.set_len(len - drop_bytes).expect("tear");
    path
}

/// Persisted `(applied_seq, synced_seq)` from `.repl_state`.
fn repl_watermarks(root: &Path) -> (u64, u64) {
    let text = std::fs::read_to_string(root.join(".repl_state")).expect("repl_state");
    let get = |key: &str| -> u64 {
        text.lines()
            .find_map(|l| l.strip_prefix(key))
            .expect("watermark line")
            .trim()
            .parse()
            .expect("watermark value")
    };
    (get("applied_seq="), get("synced_seq="))
}

/// The durable #472 fence seq from `.damaged-skip-fence`.
fn read_skip_fence(root: &Path) -> u64 {
    std::fs::read_to_string(root.join(".damaged-skip-fence"))
        .expect("fence marker")
        .trim()
        .parse()
        .expect("fence seq")
}

/// Rewind persisted applied/synced/seal floors (fresh CRC trailer),
/// the bootcut_397 pattern.
fn rewind_repl_floors(root: &Path, applied: u64, synced: u64, seal: u64) {
    let state_path = root.join(".repl_state");
    let text = std::fs::read_to_string(&state_path).expect("repl_state");
    let mut out = String::new();
    for line in text.lines() {
        if line.starts_with("crc=") {
            continue;
        }
        if line.starts_with("applied_seq=") {
            out.push_str(&format!("applied_seq={applied}\n"));
        } else if line.starts_with("synced_seq=") {
            out.push_str(&format!("synced_seq={synced}\n"));
        } else if line.starts_with("seal_synced_seq=") {
            out.push_str(&format!("seal_synced_seq={seal}\n"));
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    out.push_str(&format!(
        "crc={:08x}\n",
        esuyo_tsdb::repl::log::crc32c(out.as_bytes())
    ));
    std::fs::write(&state_path, out).expect("rewind floors");
}

/// #468 core: torn certified column + covering manifest + sidecar.
/// Every read path over the damaged partition refuses; other
/// partitions/tables stay usable; files stay byte-for-byte intact
/// (plain legacy open must not truncate healthy columns down).
#[test]
fn certified_torn_partition_refuses_every_read_path() {
    let (_dir, root) = certified_tree();
    let torn_dir = tempfile::tempdir().expect("torn copy");
    let troot = torn_dir.path().to_path_buf();
    copy_tree(&root, &troot);
    // Lose the last 100 rows of `ts` (800 bytes): 20 of 120 rows left.
    tear_column(&troot, "t", "2026.12.12", "ts", 100 * 8);

    let (engine, _state) = open_repl(&troot);
    let mut n = 0usize;
    for sql in [
        "SELECT COUNT(*) FROM t WHERE rid >= 0 AND rid < 120",
        "SELECT SUM(rid) FROM t WHERE rid >= 0 AND rid < 120",
        "SELECT rid, px FROM t WHERE rid >= 0 AND rid < 120 ORDER BY rid LIMIT 5",
        "SELECT sym, COUNT(*) FROM t WHERE rid >= 0 AND rid < 120 GROUP BY sym",
        "SELECT COUNT(*) FROM t ASOF JOIN quotes q ON (t.rid = q.rid)",
    ] {
        n += 1;
        let res = engine.execute(sql);
        assert!(res.is_err(), "case {n}: {sql:?} must refuse, got {res:?}");
    }
    // Other tables stay usable in the same engine (a full-table scan
    // of `t` necessarily touches the damaged partition and refuses).
    engine
        .execute("SELECT COUNT(*) FROM quotes")
        .expect("quotes table must stay usable");
    engine
        .execute("SELECT COUNT(*) FROM scratch")
        .expect("scratch table must stay usable");
    drop(engine);
    drop(_state);

    // Library path: plain Database::open (legacy recovery) must leave
    // the certified bytes untouched and refuse partition access.
    let part_root = troot.join("2026.12.12").join("t");
    let storage = storage_dir(&part_root);
    let rid_before = std::fs::metadata(storage.join("rid")).expect("rid").len();
    assert_eq!(rid_before, 120 * 8, "boot recovery left bytes untouched");
    let db = Database::open(&troot).expect("plain db open");
    let rid_after = std::fs::metadata(storage.join("rid")).expect("rid").len();
    assert_eq!(
        rid_after, rid_before,
        "legacy recovery must not truncate healthy columns to the torn minimum"
    );
    let table = db.table("t").expect("table t");
    // The healthy 2026.12.11 partition of the same table stays usable.
    let healthy = table
        .partition(esuyo_tsdb::Date::parse("2026.12.11").expect("date"))
        .expect("healthy partition must stay usable");
    assert_eq!(healthy.row_count().expect("healthy rows"), 1);
    drop(healthy);
    let day = esuyo_tsdb::Date::parse("2026.12.12").expect("date");
    match table.partition(day) {
        Err(_) => {}
        Ok(p) => {
            assert!(
                p.timestamp_column("ts").is_err() || p.long_column("rid").is_err(),
                "direct column reads on the damaged partition must refuse"
            );
        }
    }
    n += 1;
    // Way out: restore the certified bytes from the pristine copy,
    // reopen, and the partition serves all 120 acked rows again.
    let pristine_ts = storage_dir(&root.join("2026.12.12").join("t")).join("ts");
    assert_eq!(
        std::fs::metadata(&pristine_ts).expect("pristine ts").len(),
        120 * 8,
        "pristine ts holds all certified rows"
    );
    let copied =
        std::fs::copy(&pristine_ts, storage.join("ts")).expect("restore ts from pristine copy");
    assert_eq!(copied, 120 * 8, "restore copy length");
    assert_eq!(
        std::fs::metadata(storage.join("ts"))
            .expect("restored ts")
            .len(),
        120 * 8,
        "restored ts length on disk"
    );
    drop(table);
    drop(db);
    let (engine, _state) = open_repl(&troot);
    let cnt = engine
        .execute("SELECT COUNT(*) FROM t WHERE rid >= 0 AND rid < 120")
        .expect("restored partition serves again");
    assert!(
        format!("{cnt:?}").contains("120"),
        "restored count: {cnt:?}"
    );
    n += 1;
    eprintln!("certified_torn_partition_refuses_every_read_path cases examined: N={n}");
}

/// #472: the same torn certified partition, but with the persisted
/// WAL watermarks rewound (bootcut_397 pattern) so startup replay
/// MUST re-apply the Append for the damaged partition (on the
/// pre-fix tree `Engine::open_with_options` fails there with
/// `CorruptColumnFile` from `replay_physical_count` — the ~1-in-30
/// flake this test makes deterministic). Intended behaviour: the
/// database opens, the damaged partition refuses every read and
/// write, healthy tables/partitions work, and a second open behaves
/// identically.
#[test]
fn damaged_partition_replay_still_opens_472() {
    let (_dir, root) = certified_tree();
    let torn_dir = tempfile::tempdir().expect("torn copy");
    let troot = torn_dir.path().to_path_buf();
    copy_tree(&root, &troot);
    tear_column(&troot, "t", "2026.12.12", "ts", 100 * 8);

    // Rewind the persisted floors so replay starts before the
    // INSERT-120 record (the loader requires a verifying CRC
    // trailer; recompute it over the rewound body).
    let state_path = troot.join(".repl_state");
    let text = std::fs::read_to_string(&state_path).expect("repl_state");
    let mut out = String::new();
    for line in text.lines() {
        if line.starts_with("crc=") {
            continue;
        }
        if line.starts_with("applied_seq=") {
            out.push_str("applied_seq=1\n");
        } else if line.starts_with("synced_seq=") {
            out.push_str("synced_seq=0\n");
        } else if line.starts_with("seal_synced_seq=") {
            out.push_str("seal_synced_seq=0\n");
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    out.push_str(&format!(
        "crc={:08x}\n",
        esuyo_tsdb::repl::log::crc32c(out.as_bytes())
    ));
    std::fs::write(&state_path, out).expect("rewind floors");

    let mut n = 0usize;
    // The open itself must succeed despite replay having to cross
    // the damaged partition.
    let (engine, state) = open_repl(&troot);
    n += 1;
    // Reads of the damaged partition still refuse loudly (#468).
    let res = engine.execute("SELECT COUNT(*) FROM t WHERE rid >= 0 AND rid < 120");
    assert!(
        res.is_err(),
        "damaged partition read must refuse, got {res:?}"
    );
    n += 1;
    // Writes into the damaged partition refuse too.
    let res = engine.execute("INSERT INTO t VALUES ('2026-12-12 01:00:00', 'S0', 5000, 1.0)");
    assert!(
        res.is_err(),
        "damaged partition write must refuse, got {res:?}"
    );
    n += 1;
    // Healthy tables and the healthy partition of the same table work.
    engine
        .execute("INSERT INTO quotes VALUES ('2026-12-12 00:01:00', 31, 3.6)")
        .expect("healthy table write must work");
    engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'S0', 1001, 9.6)")
        .expect("healthy partition of t must accept writes");
    let cnt = engine
        .execute("SELECT COUNT(*) FROM quotes")
        .expect("healthy table read must work");
    assert!(
        format!("{cnt:?}").contains('2'),
        "quotes count after insert: {cnt:?}"
    );
    n += 3;
    drop(engine);
    drop(state);

    // #478: the durable watermarks must NOT have advanced to/past
    // the skipped record (healthy live writes included) — it stays
    // replayable after a restore.
    let fence = read_skip_fence(&troot);
    let (durable_applied, durable_synced) = repl_watermarks(&troot);
    assert!(
        durable_applied < fence && durable_synced < fence,
        "durable watermarks must stay below the fenced seq {fence}: applied={durable_applied} synced={durable_synced}"
    );
    n += 1;

    // Deterministic: a second open (fence still in place, skipped
    // record re-skipped) opens the same way and serves the healthy
    // writes.
    let (engine, _state) = open_repl(&troot);
    let cnt = engine
        .execute("SELECT COUNT(*) FROM quotes")
        .expect("second open: healthy read");
    assert!(
        format!("{cnt:?}").contains('2'),
        "second open quotes count: {cnt:?}"
    );
    assert!(
        engine
            .execute("SELECT COUNT(*) FROM t WHERE rid >= 0 AND rid < 120")
            .is_err(),
        "second open: damaged partition still refuses"
    );
    n += 2;
    eprintln!("damaged_partition_replay_still_opens_472 cases examined: N={n}");
}

/// #478 refutation (review attack B): acked rows appended AFTER
/// certification (seq S) are skipped at a damaged open; restoring
/// the torn bytes and reopening must land them (COUNT=130,
/// SUM(rid)=8385), restart-twice while damaged must stay refused
/// with counts stable, and a healthy live write made while damaged
/// must survive both restarts and the heal without duplication.
#[test]
fn skipped_rows_land_after_restore_472() {
    let (_dir, root) = certified_tree();
    let (engine, state) = open_repl(&root);
    let mut values = String::new();
    for i in 120..130i64 {
        if !values.is_empty() {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-12 01:00:{:02}', 'S{}', {}, {})",
            i - 120,
            i % 10,
            i,
            1.0 + i as f64
        ));
    }
    engine
        .execute(&format!("INSERT INTO t VALUES {values}"))
        .expect("post-cert insert 10 rows");
    let s_t = state.applied_seq();
    engine
        .execute("INSERT INTO quotes VALUES ('2026-12-12 00:02:00', 32, 3.7)")
        .expect("post-cert quotes insert");
    drop(engine);
    drop(state);

    let torn_dir = tempfile::tempdir().expect("torn copy");
    let troot = torn_dir.path().to_path_buf();
    copy_tree(&root, &troot);
    let part_root = troot.join("2026.12.12").join("t");
    let storage = storage_dir(&part_root);
    let pristine_ts = std::fs::read(storage.join("ts")).expect("pristine ts (130 rows)");
    assert_eq!(pristine_ts.len(), 130 * 8, "post-cert ts holds 130 rows");
    tear_column(&troot, "t", "2026.12.12", "ts", 100 * 8);
    rewind_repl_floors(&troot, s_t - 1, s_t - 1, s_t - 1);

    let mut n = 0usize;
    // Damaged open #1: opens, refuses, healthy reads work, durable
    // watermarks stay below the skipped seq.
    let (engine, state) = open_repl(&troot);
    assert!(
        engine
            .execute("SELECT COUNT(*) FROM t WHERE rid >= 0 AND rid < 130")
            .is_err(),
        "damaged read must refuse"
    );
    let cnt = engine
        .execute("SELECT COUNT(*) FROM quotes")
        .expect("healthy quotes read");
    assert!(format!("{cnt:?}").contains('2'), "quotes=2: {cnt:?}");
    n += 2;
    assert_eq!(read_skip_fence(&troot), s_t, "fence at the skipped seq");
    let (da, ds) = repl_watermarks(&troot);
    assert!(
        da < s_t && ds < s_t,
        "durable watermarks below fence: applied={da} synced={ds} fence={s_t}"
    );
    n += 2;
    // Healthy live write while damaged.
    engine
        .execute("INSERT INTO quotes VALUES ('2026-12-12 00:03:00', 33, 3.8)")
        .expect("healthy live write while damaged");
    drop(engine);
    drop(state);
    let (da, ds) = repl_watermarks(&troot);
    assert!(
        da < s_t && ds < s_t,
        "live write must not persist watermarks past fence: applied={da} synced={ds}"
    );
    n += 1;

    // Restart #2, still damaged: same refusals, counts stable.
    let (engine, state) = open_repl(&troot);
    assert!(
        engine
            .execute("SELECT COUNT(*) FROM t WHERE rid >= 0 AND rid < 130")
            .is_err(),
        "damaged read must still refuse after restart"
    );
    let cnt = engine
        .execute("SELECT COUNT(*) FROM quotes")
        .expect("quotes after restart");
    assert!(
        format!("{cnt:?}").contains('3'),
        "quotes=3 (no dup/loss): {cnt:?}"
    );
    n += 2;

    // Tx-settlement window (#478 round 3): settling transactions
    // overwrite the tx blocked watermark with 0; the durable fence
    // must survive that at the persist/purge choke points anyway.
    // Simulate the overwrite directly, then force a DDL persist and
    // a retention sweep: the skipped record stays in the WAL and
    // the durable watermarks stay below it.
    state.set_blocked_before(0);
    engine
        .execute("CREATE TABLE settle_probe (ts TIMESTAMP, px DOUBLE)")
        .expect("healthy DDL (persists watermarks)");
    state.apply_retention().expect("retention sweep");
    assert_eq!(
        state.damaged_skip_floor(),
        s_t,
        "state fence survives blocked-watermark overwrite"
    );
    let wal = state.wal().expect("wal attached");
    assert!(
        wal.read_at(s_t).expect("wal read").is_some(),
        "skipped record seq {s_t} retained in WAL after retention sweep"
    );
    n += 2;
    drop(engine);
    drop(state);
    let (da, ds) = repl_watermarks(&troot);
    assert!(
        da < s_t && ds < s_t,
        "DDL persist + retention must not cross fence: applied={da} synced={ds}"
    );
    n += 1;

    // Restore the torn bytes; the skipped acked rows must land.
    std::fs::write(storage.join("ts"), &pristine_ts).expect("restore ts bytes");
    let (engine, _state) = open_repl(&troot);
    let cnt = engine
        .execute("SELECT COUNT(*) FROM t WHERE rid >= 0 AND rid < 130")
        .expect("healed count");
    assert!(
        format!("{cnt:?}").contains("130"),
        "healed COUNT=130: {cnt:?}"
    );
    let sum = engine
        .execute("SELECT SUM(rid) FROM t WHERE rid >= 0 AND rid < 130")
        .expect("healed sum");
    assert!(
        format!("{sum:?}").contains("8385"),
        "healed SUM=8385: {sum:?}"
    );
    let cnt = engine
        .execute("SELECT COUNT(*) FROM quotes")
        .expect("quotes after heal");
    assert!(format!("{cnt:?}").contains('3'), "quotes still 3: {cnt:?}");
    n += 3;
    drop(engine);
    drop(_state);
    let (da, _ds) = repl_watermarks(&troot);
    assert!(da >= s_t, "healed boot certifies past fence: applied={da}");
    n += 1;
    eprintln!("skipped_rows_land_after_restore_472 cases examined: N={n}");
}

/// Uncertified damage: a missing column file beside nonempty columns
/// (recovery skips the partition). Reads must refuse, not serve the
/// minimum (0) rows; other tables stay usable.
#[test]
fn uncertified_missing_column_partition_refuses() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let db = Database::open(&root).expect("db");
        let mut t = db
            .create_table(
                "t",
                vec![
                    esuyo_tsdb::ColumnDef::new("ts", esuyo_tsdb::ColumnType::Timestamp)
                        .expect("ts"),
                    esuyo_tsdb::ColumnDef::new("px", esuyo_tsdb::ColumnType::Float).expect("px"),
                ],
            )
            .expect("create t");
        let mut good = db
            .create_table(
                "good",
                vec![
                    esuyo_tsdb::ColumnDef::new("ts", esuyo_tsdb::ColumnType::Timestamp)
                        .expect("ts"),
                    esuyo_tsdb::ColumnDef::new("px", esuyo_tsdb::ColumnType::Float).expect("px"),
                ],
            )
            .expect("create good");
        let day = esuyo_tsdb::Date::parse("2026.12.11").expect("date");
        for table in [&mut t, &mut good] {
            table
                .append_columns(
                    day,
                    vec![
                        esuyo_tsdb::ColumnData::Timestamp(vec![100, 200, 300]),
                        esuyo_tsdb::ColumnData::Float(vec![1.5, 2.5, 3.5]),
                    ],
                )
                .expect("append");
            table.flush().expect("flush");
        }
    }
    let part = root.join("2026.12.11").join("t");
    std::fs::remove_file(part.join("px")).expect("remove px column file");

    let db = Database::open(&root).expect("db open tolerates damaged partition");
    let reports = db.recover_all().expect("recover_all reports skip");
    assert!(
        reports
            .iter()
            .any(|r| r.path == part && r.skipped_error.is_some()),
        "recovery must report the skipped damaged partition: {reports:?}"
    );
    let table = db.table("t").expect("table t handle");
    let day = esuyo_tsdb::Date::parse("2026.12.11").expect("date");
    // The handle still opens (pre-existing contract), but every
    // count/read on it refuses loudly.
    let damaged = table
        .partition(day)
        .expect("partition handle opens (skipped partition contract)");
    assert!(
        matches!(
            damaged.row_count(),
            Err(esuyo_tsdb::Error::CorruptColumnFile(_))
        ),
        "damaged partition row_count must refuse"
    );
    assert!(
        damaged.timestamp_column("ts").is_err(),
        "damaged partition column reads must refuse"
    );
    drop(damaged);
    drop(table);
    drop(db);

    let engine = Engine::open(&root).expect("engine open");
    assert!(
        engine.execute("SELECT COUNT(*) FROM t").is_err(),
        "SQL over the damaged partition must refuse, not serve 0 rows"
    );
    engine
        .execute("SELECT COUNT(*) FROM good")
        .expect("other table stays usable");
    eprintln!("uncertified_missing_column_partition_refuses cases examined: N=3");
}

// #459 step 3 (manifest-certified heal cut restores overlay
// pointers) is covered by the in-crate unit test
// `heal_manifest_cut_restores_certified_deleted_pointer_468` in
// `src/repl/apply.rs`: it needs crate-internal writer dropping,
// which integration tests cannot reach (a cached writer masks
// externally forged surplus rows from the heal's physical count).

/// #459 step 4: with a strict manifest, a read-only open refuses
/// loudly when the certified `.updated` payload is missing, instead
/// of falling back to a rogue on-disk pointer. With the payload
/// present, the certified overlay wins over the rogue pointer.
#[test]
fn read_only_missing_certified_updated_payload_refuses() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, _state) = open_repl(&root);
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, px DOUBLE)")
        .expect("create");
    engine
        .execute("CREATE TABLE scratch (ts TIMESTAMP, px DOUBLE)")
        .expect("create scratch");
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11T10:00:00', 1.5), ('2026-12-11T10:01:00', 2.5), \
             ('2026-12-11T10:02:00', 3.5)",
        )
        .expect("insert 3");
    engine
        .execute("UPDATE trades SET px = 42.0 WHERE px = 1.5")
        .expect("certified update");
    let part = root.join("2026.12.11").join("trades");
    let m = wait_manifest(&engine, &part, 30, "certified updated overlay", |m| {
        m.updated.is_some()
    });
    let cert_txid = m.updated.expect("certified overlay").txid;
    let cert_patch = part.join(format!(".upd-{cert_txid}.bin"));
    let cert_bytes = std::fs::read(&cert_patch).expect("certified patch payload");
    drop(engine);
    drop(_state);
    // Rogue newer pointer (txid 99) over a copy of the patch bytes.
    std::fs::write(part.join(".upd-99.bin"), &cert_bytes).expect("rogue patch copy");
    let cert_line = std::fs::read_to_string(part.join(".updated")).expect("certified pointer");
    let mut toks: Vec<&str> = cert_line.split_whitespace().collect();
    assert!(
        toks.len() >= 2 && toks[0] == "v1",
        "pointer line: {cert_line:?}"
    );
    toks[1] = "99";
    std::fs::write(part.join(".updated"), format!("{}\n", toks.join(" ")))
        .expect("write rogue pointer");

    // Simulate the writer process holding the root lock (heal_397
    // pattern): the next open is genuinely read-only.
    let lock_file = std::fs::File::create(root.join(".lock")).expect("create .lock");
    lock_file.try_lock().expect("test holds the writer lock");

    // Payload present: a read-only open serves the certified value
    // (42.0), never the rogue pointer.
    {
        let reader = Engine::open(&root).expect("read-only engine open");
        assert!(reader.is_read_only(), "locked root must open read-only");
        let rows = reader
            .execute("SELECT px FROM trades WHERE px > 40")
            .expect("read-only select with payload present");
        assert!(
            format!("{rows:?}").contains("42"),
            "certified updated value served read-only: {rows:?}"
        );
    }
    // Payload missing: refuse loudly (the rogue pointer must not be
    // served as a fallback).
    std::fs::remove_file(&cert_patch).expect("remove certified payload");
    match Engine::open(&root) {
        Err(_) => {}
        Ok(reader) => {
            let res = reader.execute("SELECT px FROM trades ORDER BY px");
            assert!(
                res.is_err(),
                "read-only open with missing certified payload must refuse, got {res:?}"
            );
        }
    }
    eprintln!("read_only_missing_certified_updated_payload_refuses cases examined: N=2");
}

/// Backup and replication snapshot must refuse to ship a torn
/// certified partition as valid data.
#[test]
fn backup_and_snapshot_refuse_torn_certified_partition() {
    let (_dir, root) = certified_tree();
    let torn_dir = tempfile::tempdir().expect("torn copy");
    let troot = torn_dir.path().to_path_buf();
    copy_tree(&root, &troot);
    tear_column(&troot, "t", "2026.12.12", "ts", 100 * 8);
    // Manifest-only shape (no sidecar to fall back on): the offline
    // backup must still refuse via the certified manifest.
    let storage = storage_dir(&troot.join("2026.12.12").join("t"));
    let _ = std::fs::remove_file(storage.join(".checksums"));

    let dest = tempfile::tempdir().expect("backup dest");
    let bdest = dest.path().join("backup");
    let res = esuyo_tsdb::ops::backup_data_dir(&troot, &bdest);
    assert!(
        res.is_err(),
        "offline backup of a torn certified partition must refuse, got {res:?}"
    );

    let (engine, state) = open_repl(&troot);
    let snap_dir = tempfile::tempdir().expect("snap dest");
    let sdest = snap_dir.path().join("snap");
    let res = esuyo_tsdb::repl::snapshot::create_snapshot(&engine, &state, &sdest);
    assert!(
        res.is_err(),
        "replication snapshot of a torn certified partition must refuse, got {res:?}"
    );
    eprintln!("backup_and_snapshot_refuse_torn_certified_partition cases examined: N=2");
}

/// COPY OUT over the wire must refuse on the damaged partition
/// instead of streaming the torn prefix.
#[cfg(feature = "server")]
mod copy_wire_468 {
    use super::*;
    use std::net::SocketAddr;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};

    struct RawConn {
        stream: TcpStream,
        buf: Vec<u8>,
    }

    impl RawConn {
        async fn connect(addr: SocketAddr) -> RawConn {
            let mut stream = TcpStream::connect(addr).await.expect("tcp");
            let mut body = 196_608i32.to_be_bytes().to_vec();
            for kv in ["user", "esuyo", "database", "esuyo"] {
                body.extend_from_slice(kv.as_bytes());
                body.push(0);
            }
            body.push(0);
            let mut frame = Vec::with_capacity(body.len() + 4);
            frame.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
            frame.extend_from_slice(&body);
            stream.write_all(&frame).await.expect("startup");
            let mut conn = RawConn {
                stream,
                buf: Vec::new(),
            };
            loop {
                let (tag, _) = conn.read_msg().await.expect("startup handshake");
                if tag == b'Z' {
                    break;
                }
            }
            conn
        }

        /// `None` on EOF (server closed the connection — a fatal
        /// mid-copy refusal surfaces exactly that way).
        async fn read_msg(&mut self) -> Option<(u8, Vec<u8>)> {
            loop {
                if self.buf.len() >= 5 {
                    let len =
                        i32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]);
                    let total = 1 + len.max(4) as usize;
                    if self.buf.len() >= total {
                        let tag = self.buf[0];
                        let payload = self.buf[5..total].to_vec();
                        self.buf.drain(..total);
                        return Some((tag, payload));
                    }
                }
                let mut tmp = [0u8; 8192];
                let n = self.stream.read(&mut tmp).await.expect("read");
                if n == 0 {
                    return None;
                }
                self.buf.extend_from_slice(&tmp[..n]);
            }
        }

        /// Run one simple query; Ok(data) on clean completion,
        /// Err(server message) when the server refuses.
        async fn query(&mut self, sql: &str) -> Result<Vec<u8>, String> {
            let mut payload = sql.as_bytes().to_vec();
            payload.push(0);
            let mut frame = Vec::with_capacity(payload.len() + 1);
            frame.push(b'Q');
            frame.extend_from_slice(&payload);
            self.stream.write_all(&frame).await.expect("query write");
            let mut data = Vec::new();
            let mut error: Option<String> = None;
            loop {
                let Some((tag, body)) = self.read_msg().await else {
                    // EOF mid-response: the server aborted the copy
                    // (fatal refusal). Never a clean completion.
                    return Err(format!(
                        "connection closed after {} copy bytes: {error:?}",
                        data.len()
                    ));
                };
                match tag {
                    b'd' => data.extend_from_slice(&body),
                    b'E' => {
                        error = Some(
                            String::from_utf8_lossy(&body)
                                .trim_end_matches('\0')
                                .to_string(),
                        )
                    }
                    b'Z' => break,
                    _ => {}
                }
            }
            match error {
                Some(e) => Err(e),
                None => Ok(data),
            }
        }
    }

    #[tokio::test]
    async fn copy_out_refuses_damaged_partition() {
        let (_dir, root) = certified_tree();
        let torn_dir = tempfile::tempdir().expect("torn copy");
        let troot = torn_dir.path().to_path_buf();
        copy_tree(&root, &troot);
        tear_column(&troot, "t", "2026.12.12", "ts", 100 * 8);
        let (engine, state) = open_repl(&troot);
        let server = pg_start(
            Arc::clone(&engine),
            PgConfig {
                listen: "127.0.0.1:0".parse().expect("listen"),
                user: "esuyo".to_string(),
                password: None,
                auth: AuthMode::Trust,
                max_connections: 2,
                idle_timeout_secs: 0,
                statement_timeout_ms: 0,
                max_message_bytes: 16 * 1024 * 1024,
                log_queries: false,
                replication: Some(Arc::clone(&state)),
                copy_chunk_rows: 1000,
                result_memory_limit_bytes: 0,
                ..Default::default()
            },
        )
        .await
        .expect("pg start");
        let mut conn = RawConn::connect(server.local_addr()).await;
        let res = conn.query("COPY t TO STDOUT").await;
        assert!(
            res.is_err(),
            "COPY OUT over the damaged partition must refuse, got {} bytes",
            res.map(|d| d.len()).unwrap_or(0)
        );
        server.shutdown().await;
        eprintln!("copy_out_refuses_damaged_partition cases examined: N=1");
    }
}
