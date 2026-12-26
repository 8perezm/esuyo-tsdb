use super::*;

// ---------------------------------------------------------------------------
// IF EXISTS / IF NOT EXISTS forms: skip a missing object, keep the error
// without the guard, in memory and on disk (including WAL replay).
// ---------------------------------------------------------------------------

fn column_names(engine: &Engine, table: &str) -> Vec<String> {
    match ok(engine, &format!("SELECT * FROM {table} LIMIT 0")) {
        QueryResult::Rows(rs) => rs.column_names,
        other => panic!("expected rows for {table}: {other:?}"),
    }
}

/// Every IF EXISTS / IF NOT EXISTS form ALTER accepts must skip a
/// missing object (with a successful command), while the unguarded
/// form still errors with 42703 (`Error::UnknownColumn`). The guard
/// must also work inside a multi-action ALTER, where the later
/// actions have to see the schema after the skipped one.
#[test]
fn alter_if_exists_forms_skip_missing_in_memory_and_disk() {
    // The disk sections execute real ALTER publishes, which pass
    // the same fault checkpoints the fault tests arm one-shot:
    // keep the whole test under the lock so it cannot consume (or
    // be failed by) another test's armed fault.
    let _g = alter_test_lock();
    let setup = [
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, q LONG)",
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1, 2)",
    ];

    // ---- in memory -------------------------------------------------------
    {
        let engine = Engine::in_memory();
        for sql in setup {
            ok(&engine, sql);
        }
        assert!(matches!(
            engine.execute("ALTER TABLE t DROP COLUMN nosuch"),
            Err(Error::UnknownColumn(_))
        ));
        match ok(&engine, "ALTER TABLE t DROP COLUMN IF EXISTS nosuch") {
            QueryResult::Command { tag, .. } => assert_eq!(tag, "ALTER TABLE"),
            other => panic!("expected ALTER command, got {other:?}"),
        }
        assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n", "q"]);
        // Multi-action: skip the missing column, drop a present one,
        // then add a new column (fresh id, correct final schema).
        ok(
            &engine,
            "ALTER TABLE t DROP COLUMN IF EXISTS nosuch, DROP COLUMN q, ADD COLUMN p LONG",
        );
        assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n", "p"]);
        // The other guarded forms keep their established skip semantics.
        ok(
            &engine,
            "ALTER TABLE t ADD COLUMN IF NOT EXISTS n LONG, ADD COLUMN IF NOT EXISTS r LONG",
        );
        assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n", "p", "r"]);
        ok(&engine, "ALTER TABLE IF EXISTS nosuch DROP COLUMN n");
        assert_eq!(count_rows(&engine, "t"), 1);
    }

    // ---- on disk (plain, then reopen) -----------------------------------
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = Engine::open(&root).expect("open");
            for sql in setup {
                ok(&engine, sql);
            }
            assert!(matches!(
                engine.execute("ALTER TABLE t DROP COLUMN nosuch"),
                Err(Error::UnknownColumn(_))
            ));
            ok(&engine, "ALTER TABLE t DROP COLUMN IF EXISTS nosuch");
            ok(
                &engine,
                "ALTER TABLE t DROP COLUMN IF EXISTS nosuch, DROP COLUMN q",
            );
            ok(&engine, "ALTER TABLE t ADD COLUMN IF NOT EXISTS n LONG");
            assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n"]);
        }
        let engine = Engine::open(&root).expect("reopen after alter");
        assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n"]);
        assert_eq!(count_rows(&engine, "t"), 1);
        // The unguarded error stays an error after reopen too.
        assert!(matches!(
            engine.execute("ALTER TABLE t DROP COLUMN nosuch"),
            Err(Error::UnknownColumn(_))
        ));
    }

    // ---- on disk with WAL: replay must produce the same schema -----------
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let (engine, _state) = replicated_engine(&root);
            for sql in setup {
                ok(&engine, sql);
            }
            ok(
                &engine,
                "ALTER TABLE t DROP COLUMN IF EXISTS nosuch, DROP COLUMN q",
            );
            assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n"]);
        }
        // Reopen with a fresh WAL engine: every record is replayed.
        let (engine, _state) = replicated_engine(&root);
        assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n"]);
        assert_eq!(count_rows(&engine, "t"), 1);
    }
}

// ---------------------------------------------------------------------------
// N7: ALTER retype across the whole numeric family (§8.4) — including the
// variable offset-pair tier (§5.4) — on disk and in memory, with tombstones,
// typmod preservation, atomic overflow failure, publish faults and a manual
// follower byte comparison.
// ---------------------------------------------------------------------------

fn n7_seed_long(engine: &Engine, vals: &[i64]) {
    ok(engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
    for (i, v) in vals.iter().enumerate() {
        ok(
            engine,
            &format!(
                "INSERT INTO t VALUES ('2026-12-11 {:02}:00:00', {v})",
                10 + i
            ),
        );
    }
}

pub(super) fn n7_num(s: &str) -> Value {
    Value::Numeric(Decimal::parse(s).expect("decimal literal"))
}

/// Mirror of `partition::resolve_storage_dir` (that module is private to
/// the library): `CURRENT` names a `gen-*` directory once the ALTER has
/// flipped a partition; before that the column files sit at the root.
fn n7_storage_dir(part: &Path) -> PathBuf {
    if let Ok(text) = fs::read_to_string(part.join("CURRENT")) {
        let name = text.trim();
        if name
            .strip_prefix("gen-")
            .is_some_and(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))
        {
            return part.join(name);
        }
    }
    part.to_path_buf()
}

fn n7_long_rows(engine: &Engine) -> Vec<Vec<Value>> {
    value_rows(engine, "SELECT n FROM t ORDER BY ts")
}

/// LONG -> variable numeric -> LONG -> fixed F8 -> fixed F16 -> variable
/// (unconstrained). Every tier change must round-trip the exact values,
/// on disk and in memory. The F8 -> F16 step is the design's generation
/// flip with a tier change.
#[test]
fn n7_variable_retype_roundtrip_disk_and_mem() {
    let _g = alter_test_lock();
    let steps: &[(&str, Vec<Vec<Value>>)] = &[
        (
            "NUMERIC(39,2)",
            vec![vec![n7_num("1.00")], vec![n7_num("2.00")]],
        ),
        ("LONG", vec![vec![Value::Long(1)], vec![Value::Long(2)]]),
        (
            "NUMERIC(10,2)",
            vec![vec![n7_num("1.00")], vec![n7_num("2.00")]],
        ),
        // Generation flip F8 -> F16 (precision 19 changes the tier).
        (
            "NUMERIC(20,2)",
            vec![vec![n7_num("1.00")], vec![n7_num("2.00")]],
        ),
        ("NUMERIC", vec![vec![n7_num("1.00")], vec![n7_num("2.00")]]),
    ];
    // Disk.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        n7_seed_long(&engine, &[1, 2]);
        for (ty, want) in steps {
            ok(
                &engine,
                &format!("ALTER TABLE t ALTER COLUMN n SET DATA TYPE {ty}"),
            );
            assert_eq!(n7_long_rows(&engine), *want, "disk retype to {ty}");
        }
    }
    // Disk, sealed: the build reads a sealed `gen-*` generation and
    // flips to a fresh one; the variable pair must survive the seal.
    // A seal needs a CLUSTER BY column, so seed a clustered table and
    // retype the non-cluster column `n`.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
        );
        for (i, v) in [1, 2].iter().enumerate() {
            ok(
                &engine,
                &format!(
                    "INSERT INTO t (ts, sym, n) VALUES ('2026-12-11 {:02}:00:00', 'A', {v})",
                    10 + i
                ),
            );
        }
        ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
        for (ty, want) in steps {
            ok(
                &engine,
                &format!("ALTER TABLE t ALTER COLUMN n SET DATA TYPE {ty}"),
            );
            assert_eq!(n7_long_rows(&engine), *want, "sealed disk retype to {ty}");
        }
    }
    // Memory: same matrix through the mem transform / pair path.
    {
        let engine = Engine::in_memory();
        n7_seed_long(&engine, &[1, 2]);
        for (ty, want) in steps {
            ok(
                &engine,
                &format!("ALTER TABLE t ALTER COLUMN n SET DATA TYPE {ty}"),
            );
            assert_eq!(n7_long_rows(&engine), *want, "mem retype to {ty}");
        }
    }
}

/// USING into a variable column, and PostgreSQL rounding on the way in.
/// `n / 4` on 1, 2, 3 rounds half away from zero to 0.25, 0.50, 0.75.
#[test]
fn n7_variable_retype_using_rounds_pg_style() {
    let _g = alter_test_lock();
    let engine = Engine::in_memory();
    n7_seed_long(&engine, &[1, 2, 3]);
    ok(
        &engine,
        "ALTER TABLE t ALTER COLUMN n SET DATA TYPE NUMERIC(39,2) USING n::numeric / 4",
    );
    assert_eq!(
        n7_long_rows(&engine),
        vec![
            vec![n7_num("0.25")],
            vec![n7_num("0.50")],
            vec![n7_num("0.75")]
        ]
    );
}

/// A retype that overflows any row fails the WHOLE ALTER: the record is
/// not published, the old schema and all old values remain, and a later
/// valid ALTER still works (no half-built generation leaked).
#[test]
fn n7_retype_overflow_fails_whole_alter() {
    let _g = alter_test_lock();
    // integer -> smallint (seed via the storage API: SQL has no SMALLINT
    // literal type yet, but the WAL matrix is the same one SQL drives).
    {
        let (_dir, engine) = fresh_numeric_engine(
            vec![0, 0],
            vec![1, 40_000],
            vec![0.0, 0.0],
            vec![0, 0],
            vec![0.0, 0.0],
        );
        let mut schema = numeric_final_schema(&[("i", ColumnType::Short)]);
        // id 4 = `i` in the seed schema (ts=1 sym=2 s=3 i=4).
        let res =
            engine.apply_log_record(&alter_record(1, schema.clone(), vec![retype_op(4, None)]));
        assert!(
            res.is_err(),
            "integer -> smallint overflow must fail: {res:?}"
        );
        assert_eq!(
            value_rows(&engine, "SELECT i FROM t ORDER BY ts"),
            vec![vec![Value::Long(1)], vec![Value::Long(40_000)]]
        );
        // A valid retype on the same table still applies.
        schema = numeric_final_schema(&[("i", ColumnType::Long)]);
        engine
            .apply_log_record(&alter_record(1, schema, vec![retype_op(4, None)]))
            .expect("identity retype after failed ALTER");
    }
    // numeric(10,2) -> numeric(5,2) overflow (variable-free fixed tiers).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n NUMERIC(10,2))");
        // 1234.56 needs 6 digits; numeric(5,2) holds at most 5 (3
        // integer + 2 fractional), so the assignment must overflow.
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1234.56)",
        );
        let res = engine.execute("ALTER TABLE t ALTER COLUMN n SET DATA TYPE NUMERIC(5,2)");
        assert!(
            res.is_err(),
            "numeric(10,2) -> numeric(5,2) overflow: {res:?}"
        );
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![n7_num("1234.56")]]
        );
    }
}

/// A DELETE tombstone is carried into the rewritten generation: the
/// retired row never reappears and every survivor keeps its exact value
/// after a retype into the variable tier.
#[test]
fn n7_variable_retype_preserves_delete_tombstones() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    n7_seed_long(&engine, &[1, 2, 3]);
    ok(&engine, "DELETE FROM t WHERE n = 2");
    ok(
        &engine,
        "ALTER TABLE t ALTER COLUMN n SET DATA TYPE NUMERIC(39,2)",
    );
    assert_eq!(
        value_rows(&engine, "SELECT n FROM t ORDER BY n"),
        vec![vec![n7_num("1.00")], vec![n7_num("3.00")]]
    );
    // The tombstone survives a reopen (the pointer is rebound to the
    // flipped generation, not resurrected).
    drop(engine);
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        value_rows(&engine, "SELECT n FROM t ORDER BY n"),
        vec![vec![n7_num("1.00")], vec![n7_num("3.00")]]
    );
}

/// Typmod survives a rename + add + drop in one ALTER: the renamed
/// column still reads as numeric(39,2), the added variable column fills
/// default values, and the dropped column is gone.
#[test]
fn n7_typmod_preserved_across_rename_add_drop() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, n NUMERIC(39,2), x LONG)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 12.34, 7)",
    );
    // ids: ts=1, n=2, x=3; add id=4.
    let mut renamed = col_numeric("m", "numeric(39,2)");
    renamed.id = 2;
    let ts = col_with("ts", ColumnType::Timestamp, None);
    let mut amount = col_numeric("amount", "numeric(100,4)");
    amount.id = 4;
    amount.default = Some(ColumnDefault::Numeric(Decimal::parse("9.99").unwrap()));
    engine
        .apply_log_record(&alter_record(
            1,
            vec![ts, renamed, amount],
            vec![AlterOp::DropColumn { id: 3 }, AlterOp::AddColumn { id: 4 }],
        ))
        .expect("rename+add+drop");
    assert_eq!(
        value_rows(&engine, "SELECT m, amount FROM t"),
        vec![vec![n7_num("12.34"), n7_num("9.99")]]
    );
    assert_eq!(column_names(&engine, "t"), vec!["ts", "m", "amount"]);
    // Both typmods are persisted verbatim in the on-disk schema.
    let schema_text = fs::read_to_string(
        dir.path()
            .join("db")
            .join("2026.12.11")
            .join("t")
            .join(".schema"),
    )
    .expect(".schema");
    assert!(schema_text.contains("numeric(39,2)"), "{schema_text}");
    assert!(schema_text.contains("numeric(100,4)"), "{schema_text}");
}

#[cfg(feature = "fault-inject")]
#[test]
fn n7_variable_retype_fault_at_each_publish_step() {
    let _g = alter_test_lock();
    for point in PUBLISH_FAULT_POINTS {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = Engine::open(&root).expect("open");
            n7_seed_long(&engine, &[1, 2]);
            set_alter_fault(point);
            let res = engine.execute("ALTER TABLE t ALTER COLUMN n SET DATA TYPE NUMERIC(39,2)");
            set_alter_fault(0);
            assert!(
                res.is_err(),
                "fault point {point}: ALTER unexpectedly succeeded"
            );
            assert_eq!(
                n7_long_rows(&engine),
                vec![vec![Value::Long(1)], vec![Value::Long(2)]],
                "fault point {point}: values changed in-process"
            );
        }
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(
            n7_long_rows(&engine),
            vec![vec![Value::Long(1)], vec![Value::Long(2)]],
            "fault point {point}: values changed after restart"
        );
    }
}

/// An ALTER fault stays armed until it is explicitly disarmed. A one-shot
/// fault could be consumed by a background ALTER of a concurrent test
/// before the test that armed it reached its own checkpoint, making that
/// ALTER unexpectedly succeed (the n7 flake). Sticky faults prevent the
/// steal: every matching checkpoint fails until `set_alter_fault(0)`.
#[cfg(feature = "fault-inject")]
#[test]
fn alter_fault_stays_armed_until_disarmed() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    ok(&engine, "CREATE TABLE t (n LONG)");
    ok(&engine, "INSERT INTO t VALUES (1), (2)");

    set_alter_fault(ALTER_FAULT_MID_BUILD);
    assert!(
        engine
            .execute("ALTER TABLE t ADD COLUMN a DOUBLE DEFAULT 1")
            .is_err(),
        "first ALTER must fail at the armed fault"
    );
    assert!(
        engine
            .execute("ALTER TABLE t ADD COLUMN b DOUBLE DEFAULT 2")
            .is_err(),
        "fault must stay armed until explicitly disarmed"
    );
    set_alter_fault(0);
    ok(&engine, "ALTER TABLE t ADD COLUMN c DOUBLE DEFAULT 3");
}

/// Compare the variable pair bytes the leader and a manual-mode follower
/// materialise for the same ALTER: offsets, blob and `.schema` must be
/// byte-identical (the determinism contract for replicated builds).
#[cfg(feature = "server")]
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn n7_manual_follower_byte_comparison_variable_retype() {
    use esuyo_tsdb::repl::net::{start_node, NodeConfig};
    use esuyo_tsdb::AckMode;
    use std::time::Duration;

    let secret = b"n7-byte-compare-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let mk = |root: &Path, role: Role, id: &str| {
        let cfg = ReplConfig {
            node_id: id.to_string(),
            initial_role: Some(role),
            ack_mode: AckMode::Local,
            ..Default::default()
        };
        let state = Arc::new(ReplState::new(root.to_path_buf(), cfg).expect("repl state"));
        let _ = state.set_role(role);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        };
        (
            Arc::new(Engine::open_with_options(root, opts).expect("engine")),
            state,
        )
    };
    // Hold the process-global ALTER lock for the whole test: the
    // follower node applies the retype on its own thread until
    // shutdown, and that apply passes the same fault checkpoints
    // the fault tests arm one-shot — releasing the lock after the
    // leader write lets the follower consume another test's fault.
    let _g = alter_test_lock();
    let (leader, lstate) = {
        let (leader, lstate) = mk(ldir.path(), Role::Leader, "n7-leader");
        n7_seed_long(&leader, &[1, 2, 3]);
        ok(
            &leader,
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE NUMERIC(39,2)",
        );
        (leader, lstate)
    };

    let lnode = start_node(
        Arc::clone(&leader),
        Arc::clone(&lstate),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: None,
        },
    )
    .await
    .expect("leader node");
    let addr = lnode.repl_addr().expect("repl addr").to_string();

    let (follower, fstate) = mk(rdir.path(), Role::Replica, "n7-replica");
    fstate
        .set_leader_addr(Some(addr.clone()))
        .expect("leader addr");
    let fnode = start_node(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: Some(addr),
        },
    )
    .await
    .expect("follower node");
    let seq = lstate.applied_seq();
    assert!(
        fstate.wait_for_seq(seq, Duration::from_secs(20)),
        "follower did not replay the retype: {:?}",
        fstate.status_rows()
    );
    assert_eq!(
        value_rows(&follower, "SELECT n FROM t ORDER BY ts"),
        vec![
            vec![n7_num("1.00")],
            vec![n7_num("2.00")],
            vec![n7_num("3.00")]
        ]
    );

    let pair_bytes = |root: &Path| {
        let part = root.join("2026.12.11").join("t");
        let live = n7_storage_dir(&part);
        (
            fs::read(live.join("n")).expect("offsets"),
            fs::read(live.join("n~var")).expect("blob"),
            // `.schema` is rewritten at the partition root, not in the
            // flipped generation directory.
            fs::read(part.join(".schema")).expect(".schema"),
        )
    };
    assert_eq!(
        pair_bytes(ldir.path()),
        pair_bytes(rdir.path()),
        "leader/follower variable pair bytes diverged"
    );
    fnode.shutdown();
    lnode.shutdown();
}

/// Issue #210: a cleanly renamed table keeps its genesis `#table`
/// identity, so offline `verify-data` must accept it — through
/// rename chains (t -> t2 -> t3), a rename back, and name reuse
/// (a fresh table created under the original genesis name while
/// the renamed table lives on under its new name). Covers a
/// clustered, multi-partition table with a compressed partition.
#[test]
fn rename_table_verifies_clean_chains_and_recreate() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
    );
    for (day, base) in [("2026-12-11", 0i64), ("2026-12-12", 1000)] {
        let vals: Vec<String> = (0..12)
            .map(|i| {
                format!(
                    "('{day} 10:{:02}:{:02}', 'S{}', {}.5, {})",
                    i / 60,
                    i % 60,
                    i % 3,
                    i as f64,
                    base + i
                )
            })
            .collect();
        ok(
            &engine,
            &format!("INSERT INTO t VALUES {}", vals.join(", ")),
        );
    }
    ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
    ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    // Chain t -> t2 -> t3, then back t3 -> t2, then on t2 -> t4.
    ok(&engine, "ALTER TABLE t RENAME TO t2");
    ok(&engine, "ALTER TABLE t2 RENAME TO t3");
    assert_eq!(value_rows(&engine, "SELECT n FROM t3 ORDER BY n").len(), 24);
    ok(&engine, "ALTER TABLE t3 RENAME TO t2");
    ok(&engine, "ALTER TABLE t2 RENAME TO t4");
    // Name reuse: the genesis name `t` is free again; a fresh table
    // there carries the same genesis id as t4's identity.
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-13 10:00:00', 'NEW', 1.5, 7777)",
    );
    assert_eq!(value_rows(&engine, "SELECT n FROM t").len(), 1);
    assert_eq!(value_rows(&engine, "SELECT n FROM t4").len(), 24);
    drop(engine);

    // Offline audit: every partition of both tables clean, and no
    // `#table` mismatch anywhere (the #210 failure mode).
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
    assert!(!reports.is_empty(), "expected partition reports");
    for (part, report) in &reports {
        assert!(
            report.is_clean(),
            "partition {part:?} must verify clean after rename chain + recreate: {:?}",
            report.meta_issues
        );
        assert!(
            !report.meta_issues.iter().any(|i| i.contains("#table id")),
            "no #table issue may remain on {part:?}: {:?}",
            report.meta_issues
        );
    }
    eprintln!(
        "rename-verify cases examined: N={} partitions",
        reports.len()
    );
    assert!(
        reports.len() >= 3,
        "expected >= 3 partitions, got {}",
        reports.len()
    );

    // Both tables reopen with their own rows (no conflation).
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        value_rows(&engine, "SELECT n FROM t ORDER BY n"),
        vec![vec![Value::Long(7777)]]
    );
    let t4_rows = value_rows(&engine, "SELECT n FROM t4 ORDER BY n");
    assert_eq!(t4_rows.len(), 24);
    assert_eq!(t4_rows[0], vec![Value::Long(0)]);
    assert_eq!(t4_rows[23], vec![Value::Long(1011)]);
}
