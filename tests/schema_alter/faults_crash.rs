use super::*;

#[cfg(feature = "fault-inject")]
pub(super) const PUBLISH_FAULT_POINTS: [u32; 5] = [
    ALTER_FAULT_MID_BUILD,
    ALTER_FAULT_AFTER_MARKER,
    ALTER_FAULT_PRE_FLIP,
    ALTER_FAULT_AFTER_FLIP,
    ALTER_FAULT_MID_SCHEMA,
];

/// Review fix 1 (standalone): inject a fault at EVERY ALTER fault
/// point during publish with >1 partition. The ALTER must fail
/// without corrupting converted partitions: afterwards INSERTs
/// (old shape) into every partition keep working and stay
/// aligned, and after a restart the ALTER, which reported failure,
/// must still not have taken effect.
#[cfg(feature = "fault-inject")]
#[test]
fn alter_publish_fault_rolls_back_standalone() {
    let _g = alter_test_lock();
    for point in PUBLISH_FAULT_POINTS {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = Engine::open(&root).expect("open");
            seed_three_dates(&engine);
            set_alter_fault(point);
            let res = engine.execute("ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
            set_alter_fault(0);
            assert!(
                res.is_err(),
                "fault point {point}: ALTER unexpectedly succeeded"
            );
            // Old shape still writable in every partition (rollback
            // left the catalog handle on the old generation).
            insert_post_fault_rows(&engine);
            assert_pairs(&engine, &format!("standalone point {point} in-process"));
        }
        let engine = Engine::open(&root).expect("reopen");
        assert_pairs(&engine, &format!("standalone point {point} after restart"));
        assert!(
            engine.execute("SELECT px FROM t").is_err(),
            "fault point {point}: a failed ALTER took effect at restart"
        );
    }
}

/// Review fix 1 (manual WAL mode): same fault matrix through the
/// replicated apply path. The ALTER record is logged before apply,
/// so after a restart replay rolls it forward; every acknowledged
/// row (seeded + post-fault old-shape inserts) must be present
/// and aligned.
#[cfg(feature = "fault-inject")]
#[test]
fn alter_publish_fault_rolls_back_manual() {
    let _g = alter_test_lock();
    for point in PUBLISH_FAULT_POINTS {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let (engine, _state) = replicated_engine(&root);
            seed_three_dates(&engine);
            set_alter_fault(point);
            let res = engine.execute("ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
            set_alter_fault(0);
            assert!(
                res.is_err(),
                "fault point {point}: ALTER unexpectedly succeeded"
            );
            insert_post_fault_rows(&engine);
            assert_pairs(&engine, &format!("manual point {point} in-process"));
        }
        let (engine, _state) = replicated_engine(&root);
        assert_pairs(&engine, &format!("manual point {point} after restart"));
        // Clean rollback + WAL truncation: the ALTER applied
        // nowhere (leader or otherwise), so even after restart the
        // old schema stands and every acknowledged row is intact.
        assert!(
            engine.execute("SELECT px FROM t").is_err(),
            "manual point {point}: rolled-back ALTER must leave the old schema"
        );
    }
}

/// #192 kill-point matrix for DROP COLUMN on a COMPRESSED
/// generation: a fault at EVERY ALTER publish checkpoint must fail
/// the DROP cleanly (standalone rollback, like ADD COLUMN) leaving
/// the old compressed schema readable in-process and after a
/// restart — never a manifest/schema mismatch. Before the fix the
/// DROP was metadata-only and left exactly that mismatch.
#[cfg(feature = "fault-inject")]
#[test]
fn drop_column_on_compressed_publish_fault_rolls_back_standalone() {
    let _g = alter_test_lock();
    for point in PUBLISH_FAULT_POINTS {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let mut expected_count: usize;
        {
            let engine = Engine::open(&root).expect("open");
            ok(
                &engine,
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)",
            );
            for start in (0..400).step_by(200) {
                let values: Vec<String> = (start..start + 200)
                    .map(|i| {
                        format!(
                            "('2026-12-11 10:{:02}:{:02}', 'S{}', {}, {:.2})",
                            (i / 60) % 60,
                            i % 60,
                            i % 37,
                            i as i64 - 200,
                            100.0 + (i % 100) as f64 * 0.01
                        )
                    })
                    .collect();
                ok(
                    &engine,
                    &format!("INSERT INTO t VALUES {}", values.join(", ")),
                );
            }
            engine
                .close_partition("t", Date::new(2026, 12, 11).expect("date"))
                .expect("close");
            ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
            let part = root.join("2026.12.11").join("t");
            let gen = fs::read_to_string(part.join("CURRENT")).expect("CURRENT");
            assert!(
                part.join(gen.trim()).join(".compression").is_file(),
                "setup: partition must be compressed before DROP"
            );
            let before = value_rows(&engine, "SELECT ts, sym, n, px FROM t ORDER BY ts, sym, n");
            expected_count = before.len();
            set_alter_fault(point);
            let res = engine.execute("ALTER TABLE t DROP COLUMN px");
            set_alter_fault(0);
            assert!(
                res.is_err(),
                "fault point {point}: DROP unexpectedly succeeded"
            );
            // Old compressed shape still readable in-process.
            let after = value_rows(&engine, "SELECT ts, sym, n, px FROM t ORDER BY ts, sym, n");
            assert_eq!(after, before, "fault point {point}: old rows changed");
            // Old shape still writable (fresh date).
            ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-12 10:00:00', 'NEW', 1, 1.5)",
            );
            expected_count += 1;
        }
        let engine = Engine::open(&root).expect("reopen");
        let rows = value_rows(&engine, "SELECT px FROM t");
        assert_eq!(
            rows.len(),
            expected_count,
            "fault point {point}: failed DROP changed the schema at restart"
        );
    }
}

// ---------------------------------------------------------------------------
// #205: kill mid-ALTER publish must never brick reopen (replicated WAL)
// ---------------------------------------------------------------------------

fn copy_dir_recursive(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).expect("mkdir copy dst");
    for entry in fs::read_dir(src).expect("read copy src") {
        let entry = entry.expect("copy entry");
        let from = entry.path();
        let to = dst.join(entry.file_name());
        if from.is_dir() {
            copy_dir_recursive(&from, &to);
        } else {
            fs::copy(&from, &to).expect("copy file");
        }
    }
}

/// Seed `t(ts, sym, n, px)` with 2 rows on each of 3 dates; optionally
/// seal+compress the oldest date (the reviewer #205 shape).
pub(super) fn seed_drop_shape(engine: &Engine, compress_oldest: bool) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)",
    );
    for (d, day) in ["2026-12-11", "2026-12-12", "2026-12-13"]
        .iter()
        .enumerate()
    {
        for r in 0..2i64 {
            ok(
                engine,
                &format!(
                    "INSERT INTO t VALUES ('{day} 10:0{r}:00', 'S{d}{r}', {}, {:.1})",
                    d as i64 * 10 + r,
                    100.0 + d as f64
                ),
            );
        }
    }
    if compress_oldest {
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close oldest");
        ok(engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    }
}

pub(super) fn seed_syms(engine: &Engine, table: &str) -> Vec<String> {
    value_rows(engine, &format!("SELECT sym FROM {table} ORDER BY sym"))
        .iter()
        .filter_map(|r| match &r[0] {
            Value::Text(s) => Some(s.clone()),
            _ => None,
        })
        .collect()
}

/// #205 deterministic kill-state: run an ALTER to completion, then put
/// ONE partition back to its exact pre-ALTER directory (the state a
/// kill leaves when it lands after earlier partitions published but
/// before this one). The WAL still holds the ALTER record, so reopen
/// must converge to the NEW schema with all rows — never a schema
/// mismatch brick. Before the fix reopen failed replaying the
/// pre-ALTER Append records against the discovered (new) catalog.
#[test]
fn alter_crash_lagging_partition_reopens_replicated() {
    let _g = alter_test_lock();
    // (case, alter SQL, lagging date dir, compress oldest)
    let cases: &[(&str, &str, &str, bool)] = &[
        (
            "drop_open_lagging",
            "ALTER TABLE t DROP COLUMN px",
            "2026.12.13",
            true,
        ),
        (
            "drop_compressed_lagging",
            "ALTER TABLE t DROP COLUMN px",
            "2026.12.11",
            true,
        ),
        (
            "drop_middle_lagging",
            "ALTER TABLE t DROP COLUMN px",
            "2026.12.12",
            false,
        ),
        (
            "add_open_lagging",
            "ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 1.5",
            "2026.12.13",
            false,
        ),
        (
            "add_compressed_lagging",
            "ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 1.5",
            "2026.12.11",
            true,
        ),
        (
            "rename_col_lagging",
            "ALTER TABLE t RENAME COLUMN n TO qty",
            "2026.12.13",
            false,
        ),
        (
            "retype_using_lagging",
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10",
            "2026.12.12",
            false,
        ),
        (
            "set_default_lagging",
            "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7",
            "2026.12.13",
            false,
        ),
        (
            "reorder_lagging",
            "ALTER TABLE t REORDER COLUMNS (ts, n, px, sym)",
            "2026.12.13",
            false,
        ),
    ];
    for (name, alter, lag_date, compress_oldest) in cases {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let saved = dir.path().join("saved-partition");
        {
            let (engine, _state) = replicated_engine(&root);
            seed_drop_shape(&engine, *compress_oldest);
            copy_dir_recursive(&root.join(lag_date).join("t"), &saved);
            ok(&engine, alter);
        } // crash: drop without checkpoint persist; WAL replay restarts at CREATE
          // Recreate the kill state: lagging partition exactly pre-ALTER.
        let victim = root.join(lag_date).join("t");
        fs::remove_dir_all(&victim).expect("remove published partition");
        copy_dir_recursive(&saved, &victim);
        let (engine, _state) = replicated_engine(&root);
        assert_eq!(
            count_rows(&engine, "t"),
            6,
            "{name}: rows lost/divergent after lagging-partition reopen"
        );
        assert_eq!(
            seed_syms(&engine, "t"),
            ["S00", "S01", "S10", "S11", "S20", "S21"],
            "{name}: symbols changed after reopen"
        );
        // The NEW schema must be live on every partition.
        match *name {
            "drop_open_lagging" | "drop_compressed_lagging" | "drop_middle_lagging" => {
                assert!(
                    engine.execute("SELECT px FROM t").is_err(),
                    "{name}: dropped column still readable"
                );
                assert_eq!(value_rows(&engine, "SELECT n FROM t ORDER BY n").len(), 6);
            }
            "add_open_lagging" | "add_compressed_lagging" => {
                let vals = value_rows(&engine, "SELECT DISTINCT extra FROM t");
                assert_eq!(
                    vals,
                    vec![vec![Value::Float(1.5)]],
                    "{name}: added column fill wrong after heal"
                );
            }
            "rename_col_lagging" => {
                assert!(engine.execute("SELECT n FROM t").is_err());
                assert_eq!(
                    value_rows(&engine, "SELECT qty FROM t ORDER BY qty").len(),
                    6
                );
            }
            "retype_using_lagging" => {
                let vals = value_rows(&engine, "SELECT n FROM t ORDER BY n");
                assert_eq!(vals.len(), 6, "{name}: retyped rows missing");
            }
            _ => {}
        }
        // Post-heal inserts work against the new schema.
        ok(
            &engine,
            "INSERT INTO t (ts, sym) VALUES ('2026-12-14 10:00:00', 'POST')",
        );
        assert_eq!(count_rows(&engine, "t"), 7, "{name}: post-heal insert lost");
    }
}

/// #205 flipped-but-schema-pending state for EVERY partition: ALTER
/// completed its generation flips but a kill landed before any
/// `.schema` rewrite (all partitions still carry the old `.schema`
/// beside the new generation + `.alter-complete` marker). Reopen must
/// roll forward to the new schema.
#[test]
fn alter_crash_flipped_schema_pending_reopens_replicated() {
    let _g = alter_test_lock();
    for (name, alter) in [
        ("drop", "ALTER TABLE t DROP COLUMN px"),
        ("add", "ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 1.5"),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let mut saved_schemas: Vec<(PathBuf, Vec<u8>)> = Vec::new();
        {
            let (engine, _state) = replicated_engine(&root);
            seed_drop_shape(&engine, true);
            // Every partition `.schema` the tree carries (including any
            // epoch partition CREATE made), so reverting them all
            // leaves catalog-at-old with new generations live.
            for entry in fs::read_dir(&root).expect("read root") {
                let entry = entry.expect("root entry");
                let p = entry.path().join("t").join(".schema");
                if p.is_file() {
                    saved_schemas.push((p.clone(), fs::read(&p).expect("read .schema")));
                }
            }
            ok(&engine, alter);
        }
        // Kill state: new generations live, every `.schema` still old.
        for (p, bytes) in &saved_schemas {
            fs::write(p, bytes).expect("restore old .schema");
        }
        let (engine, _state) = replicated_engine(&root);
        assert_eq!(
            count_rows(&engine, "t"),
            6,
            "{name}: rows lost after flipped-pending reopen"
        );
        assert_eq!(seed_syms(&engine, "t").len(), 6);
        if name == "drop" {
            assert!(engine.execute("SELECT px FROM t").is_err());
        } else {
            assert_eq!(
                value_rows(&engine, "SELECT DISTINCT extra FROM t"),
                vec![vec![Value::Float(1.5)]]
            );
        }
    }
}

/// #205 rename-table twin: a kill mid directory-rename leaves some
/// partition dirs under the old name and some under the new. Reopen
/// must finish the rename (no partition deleted, no rows lost).
#[test]
fn rename_table_partial_dirs_reopen_replicated() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let (engine, _state) = replicated_engine(&root);
        seed_drop_shape(&engine, false);
        ok(&engine, "ALTER TABLE t RENAME TO t2");
    }
    // Kill state: the newest partition dir is still under the old name.
    let newest_new = root.join("2026.12.13").join("t2");
    let newest_old = root.join("2026.12.13").join("t");
    assert!(newest_new.is_dir(), "setup: renamed partition missing");
    fs::rename(&newest_new, &newest_old).expect("move partition back to old name");
    let (engine, _state) = replicated_engine(&root);
    assert_eq!(
        count_rows(&engine, "t2"),
        6,
        "partial rename lost rows after reopen"
    );
    assert_eq!(seed_syms(&engine, "t2").len(), 6);
    assert!(
        engine.execute("SELECT sym FROM t").is_err(),
        "old name still registered after rename heal"
    );
}

// ---------------------------------------------------------------------------
// #211: mixed schema versions with no usable WAL record must fail open
// loudly (CorruptLog), never open half-broken
// ---------------------------------------------------------------------------

/// Like `replicated_engine`, but returns the open error instead of
/// panicking, so a refusal can be asserted.
fn try_replicated_engine(root: &Path) -> Result<(Engine, Arc<ReplState>), Error> {
    let cfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    match Engine::open_with_options(root, opts) {
        Ok(engine) => Ok((engine, state)),
        Err(e) => Err(e),
    }
}

pub(super) fn clear_wal_files(root: &Path) {
    let wal = root.join("wal");
    if let Ok(rd) = fs::read_dir(&wal) {
        for entry in rd.flatten() {
            let p = entry.path();
            if p.is_dir() {
                let _ = fs::remove_dir_all(&p);
            } else {
                let _ = fs::remove_file(&p);
            }
        }
    }
}

/// Seed 3 dates, ALTER to completion, then put the newest partition
/// back to its exact pre-ALTER directory (the #205 kill state).
fn craft_mixed_tree(dir: &Path, alter: &str, compress_oldest: bool) -> PathBuf {
    let root = dir.join("db");
    let saved = dir.join("saved-partition");
    {
        let (engine, _state) = replicated_engine(&root);
        seed_drop_shape(&engine, compress_oldest);
        copy_dir_recursive(&root.join("2026.12.13").join("t"), &saved);
        ok(&engine, alter);
    }
    let victim = root.join("2026.12.13").join("t");
    fs::remove_dir_all(&victim).expect("remove published partition");
    copy_dir_recursive(&saved, &victim);
    root
}

fn assert_mixed_refused(err: &Error, case: &str) {
    let Error::CorruptLog(msg) = err else {
        panic!("{case}: expected CorruptLog refusal, got {err}");
    };
    for needle in [
        "\"t\"",
        "mixed schema versions",
        "[1, 2]",
        "2026.12.13",
        "WAL",
        "restore",
        "offline backup",
    ] {
        assert!(
            msg.contains(needle),
            "{case}: refusal message lacks {needle:?}: {msg}"
        );
    }
}

#[test]
fn mixed_versions_empty_wal_refuses_loudly_replicated() {
    let _g = alter_test_lock();
    for (case, alter, compress) in [
        ("drop_open", "ALTER TABLE t DROP COLUMN px", false),
        ("drop_compressed", "ALTER TABLE t DROP COLUMN px", true),
        (
            "add",
            "ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 1.5",
            false,
        ),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = craft_mixed_tree(dir.path(), alter, compress);
        clear_wal_files(&root);
        match try_replicated_engine(&root) {
            Ok((engine, _state)) => panic!(
                "{case}: mixed tree with empty WAL opened half-broken \
                 (count={:?}); startup must refuse with CorruptLog (#211)",
                engine.execute("SELECT COUNT(*) FROM t")
            ),
            Err(e) => assert_mixed_refused(&e, case),
        }
    }
}

#[test]
fn mixed_versions_empty_wal_refuses_loudly_standalone() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = craft_mixed_tree(dir.path(), "ALTER TABLE t DROP COLUMN px", false);
    clear_wal_files(&root);
    match Engine::open(&root) {
        Ok(engine) => panic!(
            "standalone: mixed tree with empty WAL opened half-broken \
             (count={:?}); startup must refuse with CorruptLog (#211)",
            engine.execute("SELECT COUNT(*) FROM t")
        ),
        Err(e) => assert_mixed_refused(&e, "standalone"),
    }
}

/// #229: a completed ALTER (every partition at the final version) with
/// the WAL cleared afterwards must open standalone — the captured
/// version sets recovery took during `Database::open` are uniform, so
/// the #211 refusal must not false-trip, and rows/inserts keep working.
#[test]
fn uniform_completed_alter_opens_standalone_after_wal_cleared() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let (engine, _state) = replicated_engine(&root);
        seed_drop_shape(&engine, false);
        ok(&engine, "ALTER TABLE t DROP COLUMN px");
    }
    clear_wal_files(&root);
    let engine = Engine::open(&root).expect("uniform tree must open standalone (#229)");
    assert_eq!(count_rows(&engine, "t"), 6, "rows after completed ALTER");
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-14 10:00:00', 'POST', 99)",
    );
    assert_eq!(count_rows(&engine, "t"), 7, "post-open insert landed");
    drop(engine);
    let engine = Engine::open(&root).expect("uniform tree reopens standalone");
    assert_eq!(count_rows(&engine, "t"), 7, "rows survive the reopen");
}

/// #229: a live `.alter-complete` marker on the lagging partition
/// must not suppress the standalone refusal — the gate now decides
/// from the captured version sets, and mixed is mixed.
#[test]
fn mixed_versions_with_marker_refuses_loudly_standalone() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = craft_mixed_tree(dir.path(), "ALTER TABLE t DROP COLUMN px", false);
    clear_wal_files(&root);
    let marker = root.join("2026.12.13").join("t").join(".alter-complete");
    fs::write(&marker, "txid=999\n").expect("write marker");
    match Engine::open(&root) {
        Ok(engine) => panic!(
            "standalone+marker: mixed tree opened half-broken \
             (count={:?}); startup must refuse with CorruptLog (#211/#229)",
            engine.execute("SELECT COUNT(*) FROM t")
        ),
        Err(e) => assert_mixed_refused(&e, "standalone+marker"),
    }
}

/// A replicated engine with one WAL record per segment, so
/// `compact_before` can drop the ALTER record's segment exactly.
pub(super) fn replicated_engine_one_record_segments(root: &Path) -> (Engine, Arc<ReplState>) {
    let cfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        wal_segment_bytes: 1,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("replicated engine");
    (engine, state)
}

#[test]
fn mixed_versions_wal_truncated_before_alter_refuses_loudly() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let saved = dir.path().join("saved-partition");
    {
        let (engine, state) = replicated_engine_one_record_segments(&root);
        seed_drop_shape(&engine, false);
        copy_dir_recursive(&root.join("2026.12.13").join("t"), &saved);
        ok(&engine, "ALTER TABLE t DROP COLUMN px");
        ok(
            &engine,
            "INSERT INTO t (ts, sym, n) VALUES ('2026-12-14 10:00:00', 'POST', 99)",
        );
        // Checkpoint-compact everything before the post-ALTER insert:
        // the retained WAL no longer carries the ALTER record.
        let last = state.wal().expect("wal").last_seq();
        assert!(last > 1, "setup: wal too short to truncate");
        state
            .wal()
            .expect("wal")
            .compact_before(last)
            .expect("compact wal before alter record");
        assert_eq!(
            state.wal().expect("wal").first_seq(),
            last,
            "setup: ALTER record must be compacted away"
        );
    }
    // Recreate the kill state: lagging partition exactly pre-ALTER.
    let victim = root.join("2026.12.13").join("t");
    fs::remove_dir_all(&victim).expect("remove published partition");
    copy_dir_recursive(&saved, &victim);
    match try_replicated_engine(&root) {
        Ok((engine, _state)) => panic!(
            "truncated-wal: mixed tree opened half-broken (count={:?}); \
             startup must refuse with CorruptLog (#211)",
            engine.execute("SELECT COUNT(*) FROM t")
        ),
        Err(e) => assert_mixed_refused(&e, "truncated-wal"),
    }
}

#[test]
fn mixed_versions_other_data_dir_wal_refuses_loudly() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = craft_mixed_tree(dir.path(), "ALTER TABLE t DROP COLUMN px", false);
    // A different data directory's WAL (different table, own seqs).
    let other_dir = tempfile::tempdir().expect("tempdir");
    let other_root = other_dir.path().join("db");
    {
        let (engine, _state) = replicated_engine(&other_root);
        ok(&engine, "CREATE TABLE other (ts TIMESTAMP, v LONG)");
        ok(
            &engine,
            "INSERT INTO other VALUES ('2026-12-11 10:00:00', 1)",
        );
    }
    clear_wal_files(&root);
    copy_dir_recursive(&other_root.join("wal"), &root.join("wal"));
    match try_replicated_engine(&root) {
        Ok((engine, _state)) => panic!(
            "other-wal: mixed tree opened half-broken (count={:?}); \
             startup must refuse with CorruptLog (#211)",
            engine.execute("SELECT COUNT(*) FROM t")
        ),
        Err(e) => assert_mixed_refused(&e, "other-wal"),
    }
}
