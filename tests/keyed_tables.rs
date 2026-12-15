//! Keyed tables (PRIMARY KEY + ON CONFLICT), TRUNCATE, CREATE TABLE
//! AS, UPDATE … FROM, DELETE … USING and CREATE/DROP VIEW — on both
//! backends, plus disk-restart persistence. Expected values follow
//! PostgreSQL semantics (23505 / 23502 / 42P10 shapes), verified
//! against PG-documented behaviour, not against this implementation.

use esuyo_tsdb::{Engine, Error, QueryResult, Value};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn affected(engine: &Engine, sql: &str) -> u64 {
    match ok(engine, sql) {
        QueryResult::Command { rows_affected, .. } => rows_affected,
        other => panic!("expected command for {sql:?}, got {other:?}"),
    }
}

/// Run `f` against a fresh in-memory engine and a fresh on-disk engine.
fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    f(&engine);
}

fn l(n: i64) -> Value {
    Value::Long(n)
}

fn t(s: &str) -> Value {
    Value::Text(s.to_string())
}

#[test]
fn primary_key_duplicate_is_unique_violation_both_backends() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v SYMBOL)");
        ok(engine, "INSERT INTO t VALUES (1, 'a')");
        let err = engine
            .execute("INSERT INTO t VALUES (1, 'b')")
            .expect_err("duplicate PK must error");
        assert!(
            matches!(err, Error::UniqueViolation(ref m) if m.contains("t_pkey")),
            "expected UniqueViolation(t_pkey), got {err:?}"
        );
        // The failed insert changed nothing.
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM t"),
            vec![vec![l(1), t("a")]]
        );
    });
}

#[test]
fn primary_key_composite_and_table_level_constraint() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE c (a LONG, b LONG, v LONG, PRIMARY KEY (a, b))",
        );
        ok(engine, "INSERT INTO c VALUES (1, 2, 10)");
        ok(engine, "INSERT INTO c VALUES (1, 3, 20)");
        ok(engine, "INSERT INTO c VALUES (2, 2, 30)");
        let err = engine
            .execute("INSERT INTO c VALUES (1, 2, 99)")
            .expect_err("composite duplicate must error");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation, got {err:?}"
        );
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM c"),
            vec![vec![l(3)]]
        );
    });
}

#[test]
fn primary_key_null_and_within_batch_duplicate() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v SYMBOL)");
        let err = engine
            .execute("INSERT INTO t VALUES (NULL, 'x')")
            .expect_err("NULL PK must error");
        assert!(
            matches!(err, Error::NotNull(_)),
            "expected NotNull, got {err:?}"
        );
        // A batch whose second row duplicates the first is rejected
        // as a whole (nothing appended).
        let err = engine
            .execute("INSERT INTO t VALUES (1, 'a'), (1, 'b')")
            .expect_err("within-batch duplicate must error");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation, got {err:?}"
        );
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM t"),
            vec![vec![l(0)]]
        );
    });
}

#[test]
fn primary_key_enforced_across_partitions() {
    both_backends(|engine| {
        // Designated-timestamp table: the same key on two different
        // dates is still one key.
        ok(
            engine,
            "CREATE TABLE t (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG)",
        );
        ok(engine, "INSERT INTO t VALUES ('2026-01-01 10:00:00', 7, 1)");
        let err = engine
            .execute("INSERT INTO t VALUES ('2026-01-02 10:00:00', 7, 2)")
            .expect_err("cross-partition duplicate must error");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation, got {err:?}"
        );
        ok(engine, "INSERT INTO t VALUES ('2026-01-02 10:00:00', 8, 2)");
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM t"),
            vec![vec![l(2)]]
        );
    });
}

#[test]
fn on_conflict_do_nothing_skips_and_counts() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v SYMBOL)");
        ok(engine, "INSERT INTO t VALUES (1, 'a')");
        let n = affected(
            engine,
            "INSERT INTO t VALUES (1, 'b'), (2, 'c') ON CONFLICT DO NOTHING",
        );
        assert_eq!(n, 1);
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM t ORDER BY id"),
            vec![vec![l(1), t("a")], vec![l(2), t("c")]]
        );
        // Within-batch duplicate under DO NOTHING: first wins.
        let n = affected(
            engine,
            "INSERT INTO t VALUES (3, 'x'), (3, 'y') ON CONFLICT DO NOTHING",
        );
        assert_eq!(n, 1);
        assert_eq!(
            value_rows(engine, "SELECT v FROM t WHERE id = 3"),
            vec![vec![t("x")]]
        );
    });
}

#[test]
fn on_conflict_do_update_excluded_and_where() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE t (id LONG PRIMARY KEY, v LONG, n LONG)",
        );
        ok(engine, "INSERT INTO t VALUES (1, 10, 1)");
        // EXCLUDED refs + bare target refs (v unqualified = target row).
        let n = affected(
            engine,
            "INSERT INTO t VALUES (1, 20, 2) \
             ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v, n = v + EXCLUDED.n + 100",
        );
        assert_eq!(n, 1);
        assert_eq!(
            value_rows(engine, "SELECT id, v, n FROM t"),
            vec![vec![l(1), l(20), l(112)]]
        );
        // DO UPDATE WHERE=false against the target row: no update.
        let n = affected(
            engine,
            "INSERT INTO t VALUES (1, 99, 9) \
             ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v WHERE EXCLUDED.v > t.v + 1000",
        );
        assert_eq!(n, 0);
        assert_eq!(
            value_rows(engine, "SELECT v FROM t WHERE id = 1"),
            vec![vec![l(20)]]
        );
        // A non-conflicting row inserts normally under DO UPDATE.
        let n = affected(
            engine,
            "INSERT INTO t VALUES (2, 5, 5) \
             ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        );
        assert_eq!(n, 1);
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM t"),
            vec![vec![l(2)]]
        );
    });
}

#[test]
fn on_conflict_returning_merges_in_input_order() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "INSERT INTO t VALUES (1, 10)");
        let rows = value_rows(
            engine,
            "INSERT INTO t VALUES (2, 20), (1, 11), (3, 30) \
             ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v",
        );
        assert_eq!(
            rows,
            vec![vec![l(2), l(20)], vec![l(1), l(11)], vec![l(3), l(30)]]
        );
    });
}

#[test]
fn on_conflict_wrong_target_and_within_batch_do_update() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        let err = engine
            .execute(
                "INSERT INTO t VALUES (1, 1) \
                 ON CONFLICT (v) DO UPDATE SET v = EXCLUDED.v",
            )
            .expect_err("wrong conflict target must error");
        assert!(
            matches!(err, Error::ConflictTargetMismatch(_)),
            "expected ConflictTargetMismatch (42P10), got {err:?}"
        );
        ok(engine, "INSERT INTO t VALUES (1, 1)");
        let err = engine
            .execute(
                "INSERT INTO t VALUES (1, 2), (1, 3) \
                 ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            )
            .expect_err("within-batch DO UPDATE duplicate must error");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation, got {err:?}"
        );
    });
}

#[test]
fn update_of_primary_key_column_refused_and_delete_reinsert() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v SYMBOL)");
        ok(engine, "INSERT INTO t VALUES (1, 'a')");
        let err = engine
            .execute("UPDATE t SET id = 9 WHERE id = 1")
            .expect_err("updating a PK column must be refused");
        assert!(
            matches!(err, Error::TypeError(ref m) if m.contains("PRIMARY KEY")),
            "expected TypeError mentioning PRIMARY KEY, got {err:?}"
        );
        // Delete then re-insert the same key works.
        assert_eq!(affected(engine, "DELETE FROM t WHERE id = 1"), 1);
        ok(engine, "INSERT INTO t VALUES (1, 'z')");
        assert_eq!(
            value_rows(engine, "SELECT v FROM t WHERE id = 1"),
            vec![vec![t("z")]]
        );
    });
}

#[test]
fn primary_key_persists_across_restart_on_disk() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        ok(&engine, "CREATE TABLE t (id LONG PRIMARY KEY, v SYMBOL)");
        ok(&engine, "INSERT INTO t VALUES (1, 'a')");
    }
    {
        let engine = Engine::open(dir.path()).expect("reopen");
        let err = engine
            .execute("INSERT INTO t VALUES (1, 'b')")
            .expect_err("duplicate after restart must error");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation after restart, got {err:?}"
        );
        assert_eq!(
            value_rows(&engine, "SELECT id, v FROM t"),
            vec![vec![l(1), t("a")]]
        );
    }
}

#[test]
fn alter_on_keyed_table_guards_key_columns() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v SYMBOL)");
        ok(engine, "INSERT INTO t VALUES (1, 'a')");
        for sql in [
            "ALTER TABLE t DROP COLUMN id",
            "ALTER TABLE t RENAME COLUMN id TO id2",
        ] {
            let err = engine
                .execute(sql)
                .expect_err("key-column ALTER must be refused");
            assert!(
                matches!(err, Error::DependentColumn(_)),
                "expected DependentColumn for {sql:?}, got {err:?}"
            );
        }
        // ADD COLUMN is fine and enforcement survives.
        ok(engine, "ALTER TABLE t ADD COLUMN extra LONG");
        let err = engine
            .execute("INSERT INTO t (id, v, extra) VALUES (1, 'b', 5)")
            .expect_err("duplicate after ALTER must error");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation after ALTER, got {err:?}"
        );
    });
}

#[test]
fn float_primary_key_refused() {
    both_backends(|engine| {
        let err = engine
            .execute("CREATE TABLE f (x DOUBLE PRIMARY KEY)")
            .expect_err("FLOAT PK must be refused");
        assert!(
            matches!(err, Error::Unsupported(_)),
            "expected Unsupported, got {err:?}"
        );
    });
}

#[test]
fn truncate_table_and_restart_identity() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "INSERT INTO t VALUES (1, 10), (2, 20)");
        let n = affected(engine, "TRUNCATE TABLE t");
        assert_eq!(n, 2);
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM t"),
            vec![vec![l(0)]]
        );
        // Keys are free again after TRUNCATE.
        ok(engine, "INSERT INTO t VALUES (1, 99)");

        ok(engine, "CREATE TABLE s (id SERIAL PRIMARY KEY, v LONG)");
        ok(engine, "INSERT INTO s (v) VALUES (10)");
        assert_eq!(value_rows(engine, "SELECT id FROM s"), vec![vec![l(1)]]);
        ok(engine, "TRUNCATE TABLE s RESTART IDENTITY");
        ok(engine, "INSERT INTO s (v) VALUES (20)");
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM s"),
            vec![vec![l(1), l(20)]]
        );
    });
}

#[test]
fn create_table_as_derives_schema_and_rows() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE src (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "INSERT INTO src VALUES (1, 10), (2, 20)");
        let n = affected(
            engine,
            "CREATE TABLE dst AS SELECT id, v * 2 AS v2 FROM src",
        );
        assert_eq!(n, 2);
        assert_eq!(
            value_rows(engine, "SELECT id, v2 FROM dst ORDER BY id"),
            vec![vec![l(1), l(20)], vec![l(2), l(40)]]
        );
        // The CTAS table is a plain (unkeyed) table.
        ok(engine, "INSERT INTO dst VALUES (1, 99)");
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM dst WHERE id = 1"),
            vec![vec![l(2)]]
        );
    });
}

#[test]
fn update_from_matches_and_multiple_match_errors() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "CREATE TABLE s (id LONG, nv LONG)");
        ok(engine, "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");
        ok(engine, "INSERT INTO s VALUES (1, 100), (3, 300)");
        let n = affected(engine, "UPDATE t SET v = s.nv FROM s WHERE s.id = t.id");
        assert_eq!(n, 2);
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM t ORDER BY id"),
            vec![vec![l(1), l(100)], vec![l(2), l(20)], vec![l(3), l(300)]]
        );
        // Two source rows matching one target row is an error (PG).
        ok(engine, "INSERT INTO s VALUES (2, 200), (2, 201)");
        let err = engine
            .execute("UPDATE t SET v = s.nv FROM s WHERE s.id = t.id")
            .expect_err("multiple FROM matches must error");
        assert!(
            matches!(err, Error::TypeError(ref m) if m.contains("multiple")),
            "expected multiple-match TypeError, got {err:?}"
        );
    });
}

#[test]
fn delete_using_matches() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "CREATE TABLE s (id LONG)");
        ok(engine, "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");
        ok(engine, "INSERT INTO s VALUES (1), (3)");
        let n = affected(engine, "DELETE FROM t USING s WHERE s.id = t.id");
        assert_eq!(n, 2);
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM t"),
            vec![vec![l(2), l(20)]]
        );
    });
}

#[test]
fn create_and_drop_view() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");
        ok(
            engine,
            "CREATE VIEW vv AS SELECT id, v FROM t WHERE v >= 20",
        );
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM vv ORDER BY id"),
            vec![vec![l(2), l(20)], vec![l(3), l(30)]]
        );
        // Views are live: later inserts show through.
        ok(engine, "INSERT INTO t VALUES (4, 40)");
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM vv"),
            vec![vec![l(3)]]
        );
        ok(
            engine,
            "CREATE OR REPLACE VIEW vv AS SELECT id FROM t WHERE id = 1",
        );
        assert_eq!(value_rows(engine, "SELECT id FROM vv"), vec![vec![l(1)]]);
        ok(engine, "DROP VIEW vv");
        assert!(engine.execute("SELECT id FROM vv").is_err());
    });
}

#[test]
fn unkeyed_tables_still_allow_duplicates() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE u (id LONG, v SYMBOL)");
        ok(engine, "INSERT INTO u VALUES (1, 'a')");
        ok(engine, "INSERT INTO u VALUES (1, 'a')");
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM u"),
            vec![vec![l(2)]]
        );
    });
}

/// The in-memory index must stay exact across the physical
/// reorganisations: VACUUM (tombstone reclaim), sealed-cluster
/// partition rewrites, and the date roll into a fresh partition.
#[test]
fn pk_index_exact_through_vacuum_seal_and_date_roll() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, id LONG PRIMARY KEY, v LONG) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-01-01 10:00:00', 'A', 1, 10), ('2026-01-01 10:01:00', 'A', 2, 20), ('2026-01-01 10:02:00', 'B', 3, 30)",
    );
    assert_eq!(affected(&engine, "DELETE FROM t WHERE id = 2"), 1);
    ok(&engine, "VACUUM TABLE t FOR DATE '2026-01-01'");
    ok(&engine, "SEAL TABLE t FOR DATE '2026-01-01'");
    // Live keys still collide after vacuum+seal.
    for dup in [1_i64, 3] {
        let err = engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-01-01 11:00:00', 'A', {dup}, 99)"
            ))
            .expect_err("live key must still collide after vacuum/seal");
        assert!(
            matches!(err, Error::UniqueViolation(_)),
            "expected UniqueViolation for {dup}, got {err:?}"
        );
    }
    // The vacuumed-away key is free again, also on the next date.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-01-02 09:00:00', 'A', 2, 21)",
    );
    // ON CONFLICT still resolves through the reorganised partitions.
    let n = affected(
        &engine,
        "INSERT INTO t VALUES ('2026-01-02 09:05:00', 'B', 3, 31) \
         ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    );
    assert_eq!(n, 1);
    assert_eq!(
        value_rows(&engine, "SELECT id, v FROM t ORDER BY id"),
        vec![vec![l(1), l(10)], vec![l(2), l(21)], vec![l(3), l(31)]]
    );
}

/// Index transfer through ALTER … ADD COLUMN and RENAME, and a
/// DROP + re-CREATE under the same name (unkeyed, then keyed again):
/// at every step the duplicate verdict must match the CURRENT
/// table definition.
#[test]
fn pk_index_exact_through_alter_rename_drop_recreate() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "INSERT INTO t VALUES (1, 10)");
        ok(engine, "ALTER TABLE t ADD COLUMN extra LONG");
        assert!(
            matches!(
                engine.execute("INSERT INTO t (id, v, extra) VALUES (1, 11, 0)"),
                Err(Error::UniqueViolation(_))
            ),
            "duplicate must collide after ADD COLUMN"
        );
        ok(engine, "ALTER TABLE t RENAME TO t2");
        assert!(
            matches!(
                engine.execute("INSERT INTO t2 (id, v, extra) VALUES (1, 11, 0)"),
                Err(Error::UniqueViolation(_))
            ),
            "duplicate must collide after RENAME"
        );
        ok(engine, "INSERT INTO t2 (id, v, extra) VALUES (2, 20, 0)");
        ok(engine, "DROP TABLE t2");
        // Recreated UNKEYED under the same name: duplicates allowed.
        ok(engine, "CREATE TABLE t2 (id LONG, v LONG)");
        ok(engine, "INSERT INTO t2 VALUES (1, 10), (1, 11)");
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM t2 WHERE id = 1"),
            vec![vec![l(2)]]
        );
        ok(engine, "DROP TABLE t2");
        // Recreated KEYED: enforcement is back.
        ok(engine, "CREATE TABLE t2 (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "INSERT INTO t2 VALUES (1, 10)");
        assert!(
            matches!(
                engine.execute("INSERT INTO t2 VALUES (1, 11)"),
                Err(Error::UniqueViolation(_))
            ),
            "duplicate must collide on the re-keyed table"
        );
    });
}

/// A backup is a plain tree copy: the `.primarykey` config travels
/// with it, so a restored keyed table reopens keyed (documented
/// answer to "what does a backup-restored PK table do?").
#[test]
fn backup_restored_keyed_table_stays_keyed() {
    use esuyo_tsdb::ops::{backup_data_dir, restore_backup};
    let src = tempfile::tempdir().expect("src");
    let backup_dir = tempfile::tempdir().expect("backup parent");
    let backup = backup_dir.path().join("backup");
    let restored = tempfile::tempdir().expect("restored");
    {
        let engine = Engine::open(src.path()).expect("open src");
        ok(&engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(&engine, "INSERT INTO t VALUES (1, 10), (2, 20)");
        assert_eq!(affected(&engine, "DELETE FROM t WHERE id = 2"), 1);
    }
    backup_data_dir(src.path(), &backup).expect("backup stopped dir");
    restore_backup(&backup, restored.path()).expect("restore");
    let engine = Engine::open(restored.path()).expect("open restored");
    assert_eq!(
        value_rows(&engine, "SELECT id, v FROM t"),
        vec![vec![l(1), l(10)]]
    );
    // The live key still collides on the restored tree…
    assert!(
        matches!(
            engine.execute("INSERT INTO t VALUES (1, 99)"),
            Err(Error::UniqueViolation(_))
        ),
        "restored PK table must stay keyed"
    );
    // …and the key deleted before backup is free (index rebuilt
    // from the restored live rows, tombstones applied).
    ok(&engine, "INSERT INTO t VALUES (2, 21)");
    assert_eq!(
        value_rows(&engine, "SELECT id, v FROM t ORDER BY id"),
        vec![vec![l(1), l(10)], vec![l(2), l(21)]]
    );
}

/// A `__ctas_`-prefixed table visible at open can only be a crash
/// orphan of CREATE TABLE AS (the rename is the commit point);
/// discovery removes it instead of registering it.
#[test]
fn ctas_staging_orphan_removed_at_open() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        ok(&engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(&engine, "INSERT INTO t VALUES (1, 10)");
        // Simulate a CTAS crash after the staging load, before publish.
        ok(&engine, "CREATE TABLE __ctas_999_0 (id LONG, v LONG)");
        ok(&engine, "INSERT INTO __ctas_999_0 VALUES (7, 70)");
    }
    let engine = Engine::open(dir.path()).expect("reopen");
    assert!(
        engine.execute("SELECT * FROM __ctas_999_0").is_err(),
        "staging orphan must not be registered after reopen"
    );
    // The real table is untouched and still keyed.
    assert_eq!(
        value_rows(&engine, "SELECT id, v FROM t"),
        vec![vec![l(1), l(10)]]
    );
    assert!(
        matches!(
            engine.execute("INSERT INTO t VALUES (1, 99)"),
            Err(Error::UniqueViolation(_))
        ),
        "keyed enforcement must survive orphan cleanup"
    );
    // The staging name is reusable immediately.
    ok(&engine, "CREATE TABLE __ctas_999_0 (id LONG)");
}

// CTAS crash-boundary fault tests live in tests/keyed_ctas_crash.rs
// (their own binary: the batch fault point is process-global).
