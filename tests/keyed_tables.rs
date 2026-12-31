//! Keyed tables (PRIMARY KEY + ON CONFLICT), TRUNCATE, CREATE TABLE
//! AS, UPDATE … FROM, DELETE … USING and CREATE/DROP VIEW — on both
//! backends, plus disk-restart persistence. Expected values follow
//! PostgreSQL semantics (23505 / 23502 / 42P10 shapes), verified
//! against PG-documented behaviour, not against this implementation.

use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::{CancelToken, Engine, Error, QueryResult, Value};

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
        // Both occurrences update the same row: PostgreSQL raises
        // 21000 "cannot affect row a second time" and applies nothing.
        let err = engine
            .execute(
                "INSERT INTO t VALUES (1, 2), (1, 3) \
                 ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            )
            .expect_err("within-batch DO UPDATE duplicate must error");
        assert!(
            matches!(err, Error::TypeError(ref m) if m.contains("cannot affect row a second time")),
            "expected TypeError (21000), got {err:?}"
        );
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM t ORDER BY id"),
            vec![vec![l(1), l(1)]]
        );
    });
}

/// Within-statement duplicate arbiter keys follow the DO UPDATE
/// WHERE (PostgreSQL 18.7 verified): an occurrence whose WHERE does
/// not hold leaves the row untouched, so a later occurrence of the
/// same key may still update it; once an occurrence HAS updated the
/// row (or the row was inserted by this statement), any later
/// occurrence errors 21000 whatever its own WHERE says.
#[test]
fn on_conflict_do_update_duplicate_where_semantics() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "INSERT INTO t VALUES (1, 10)");
        // false, false (WHERE on the existing row): succeeds, no-op.
        let n = affected(
            engine,
            "INSERT INTO t VALUES (1, 20), (1, 30) \
             ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v WHERE t.v < 5",
        );
        assert_eq!(n, 0);
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM t ORDER BY id"),
            vec![vec![l(1), l(10)]]
        );
        // false, true (WHERE on EXCLUDED): second occurrence updates.
        let n = affected(
            engine,
            "INSERT INTO t VALUES (1, 20), (1, 30) \
             ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v WHERE EXCLUDED.v > 25",
        );
        assert_eq!(n, 1);
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM t ORDER BY id"),
            vec![vec![l(1), l(30)]]
        );
        // true, false: first updates, second still errors 21000.
        let err = engine
            .execute(
                "INSERT INTO t VALUES (1, 20), (1, 30) \
                 ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v WHERE EXCLUDED.v < 25",
            )
            .expect_err("second occurrence after an update must error");
        assert!(
            matches!(err, Error::TypeError(ref m) if m.contains("cannot affect row a second time")),
            "expected TypeError (21000), got {err:?}"
        );
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM t ORDER BY id"),
            vec![vec![l(1), l(30)]],
            "failed statement must apply nothing"
        );
        // Row inserted by this statement: any second occurrence errors.
        let err = engine
            .execute(
                "INSERT INTO t VALUES (7, 20), (7, 30) \
                 ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v WHERE EXCLUDED.v > 100",
            )
            .expect_err("duplicate of statement-inserted row must error");
        assert!(
            matches!(err, Error::TypeError(ref m) if m.contains("cannot affect row a second time")),
            "expected TypeError (21000), got {err:?}"
        );
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM t ORDER BY id"),
            vec![vec![l(1), l(30)]]
        );
        // SET is not evaluated for a WHERE-false occurrence.
        let n = affected(
            engine,
            "INSERT INTO t VALUES (1, 20) \
             ON CONFLICT (id) DO UPDATE SET v = 1 / (t.v - 30) WHERE t.v < 5",
        );
        assert_eq!(n, 0);
    });
}

/// The same duplicate-WHERE rule on the scan path: secondary UNIQUE
/// index arbiter and table-level UNIQUE constraint arbiter.
#[test]
fn on_conflict_do_update_duplicate_where_secondary_arbiters() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE ti (id LONG PRIMARY KEY, code LONG, v LONG)",
        );
        ok(engine, "CREATE UNIQUE INDEX ti_code_uq ON ti (code)");
        ok(engine, "INSERT INTO ti VALUES (1, 100, 10)");
        let n = affected(
            engine,
            "INSERT INTO ti VALUES (2, 100, 20), (3, 100, 30) \
             ON CONFLICT (code) DO UPDATE SET v = EXCLUDED.v WHERE ti.v < 5",
        );
        assert_eq!(n, 0);
        let n = affected(
            engine,
            "INSERT INTO ti VALUES (2, 100, 20), (3, 100, 30) \
             ON CONFLICT (code) DO UPDATE SET v = EXCLUDED.v WHERE EXCLUDED.v > 25",
        );
        assert_eq!(n, 1);
        assert_eq!(
            value_rows(engine, "SELECT id, code, v FROM ti ORDER BY id"),
            vec![vec![l(1), l(100), l(30)]]
        );
        // A standalone unique INDEX name is not a constraint:
        // ON CONFLICT ON CONSTRAINT <index> raises 42704 (PG 18.7).
        let err = engine
            .execute(
                "INSERT INTO ti VALUES (5, 500, 50) \
                 ON CONFLICT ON CONSTRAINT ti_code_uq DO NOTHING",
            )
            .expect_err("index name must not resolve as a constraint");
        assert!(
            matches!(err, Error::UndefinedObject(_)),
            "expected UndefinedObject (42704), got {err:?}"
        );

        ok(
            engine,
            "CREATE TABLE tt (id LONG PRIMARY KEY, code LONG, v LONG, UNIQUE (code))",
        );
        ok(engine, "INSERT INTO tt VALUES (1, 100, 10)");
        let n = affected(
            engine,
            "INSERT INTO tt VALUES (2, 100, 20), (3, 100, 30) \
             ON CONFLICT DO NOTHING",
        );
        assert_eq!(n, 0, "no-target DO NOTHING catches the UNIQUE constraint");
        let n = affected(
            engine,
            "INSERT INTO tt VALUES (2, 100, 20), (3, 100, 30) \
             ON CONFLICT (code) DO UPDATE SET v = EXCLUDED.v WHERE EXCLUDED.v > 25",
        );
        assert_eq!(n, 1);
        assert_eq!(
            value_rows(engine, "SELECT id, code, v FROM tt ORDER BY id"),
            vec![vec![l(1), l(100), l(30)]]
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
fn update_from_multiple_match_leaves_prior_rows_applied_382() {
    // Atomicity contract of UPDATE ... FROM / DELETE ... USING
    // (#382 round 15 follow-up): per-row commits, NOT
    // all-or-nothing. Rows matched and applied before a later row
    // errors stay committed. The round-15 guard fix (outer
    // delete_guard dropped around inner calls, mirroring the
    // commit guard) must preserve exactly this contract.
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "CREATE TABLE s (id LONG, nv LONG)");
        ok(engine, "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");
        // id=1 matches once (applied), id=2 matches twice (error).
        ok(engine, "INSERT INTO s VALUES (1, 100), (2, 200), (2, 201)");
        let err = engine
            .execute("UPDATE t SET v = s.nv FROM s WHERE s.id = t.id")
            .expect_err("multiple FROM matches must error");
        assert!(
            matches!(err, Error::TypeError(ref m) if m.contains("multiple")),
            "expected multiple-match TypeError, got {err:?}"
        );
        // Row 1 was applied by its own inner commit before the error.
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM t ORDER BY id"),
            vec![vec![l(1), l(100)], vec![l(2), l(20)], vec![l(3), l(30)]],
            "per-row contract: prior rows stay committed on error"
        );
    });
}

/// #688 F5: UPDATE … FROM / DELETE … USING commit per row. When a
/// cancel lands after some rows applied, the error must be
/// OutcomeUnknown (40003 on the wire), never Cancelled (57014) —
/// a retryable code would duplicate the applied rows on retry.
/// Deterministic (#689 round 2): the fault-inject per-row pause
/// parks the statement after exactly 5 applied rows, the test
/// cancels its token, then releases it. The original version swept
/// 2/10/40ms deadlines and required at least one partial-apply hit
/// in 5 attempts; on a fast or loaded host every attempt either
/// finished or applied nothing, so the sweep itself flaked
/// (observed in gate runs: "sweep (N=5 attempts) never hit").
/// Pause at 5 also keeps this test's park from being stolen by
/// the other FROM/USING tests in this binary (all ≤4 rows).
#[test]
fn from_clause_cancel_after_applied_rows_is_outcome_unknown_688() {
    use esuyo_tsdb::{
        arm_delete_using_pause_after, arm_update_from_pause_after, delete_using_pause_reached,
        release_delete_using_pause, release_update_from_pause, update_from_pause_reached,
    };
    fn seed(engine: &Engine, n: i64) {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "CREATE TABLE s (id LONG, nv LONG)");
        let mut tv = String::new();
        let mut sv = String::new();
        for i in 1..=n {
            if i > 1 {
                tv.push(',');
                sv.push(',');
            }
            tv.push_str(&format!("({i},0)"));
            sv.push_str(&format!("({i},{})", i * 100));
        }
        ok(engine, &format!("INSERT INTO t VALUES {tv}"));
        ok(engine, &format!("INSERT INTO s VALUES {sv}"));
    }
    fn paused_cancel(
        engine: Arc<Engine>,
        sql: &str,
        at: u64,
        arm: fn(u64),
        reached: fn() -> bool,
        release: fn(),
    ) -> Error {
        let token = Arc::new(CancelToken::new());
        let thread_token = Arc::clone(&token);
        let sql_owned = sql.to_string();
        arm(at);
        let handle =
            std::thread::spawn(move || engine.execute_with_cancel(&sql_owned, thread_token));
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !reached() {
            if std::time::Instant::now() >= deadline {
                release();
                let _ = handle.join();
                panic!("per-row pause at {at} never reached for: {sql}");
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        token.cancel();
        std::thread::sleep(Duration::from_millis(20));
        release();
        match handle.join().expect("statement thread panicked") {
            Err(e) => e,
            Ok(r) => panic!("paused-cancelled statement must fail, got {r:?}"),
        }
    }

    // UPDATE … FROM: cancel after exactly 5 applied rows.
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    seed(&engine, 10);
    let err = paused_cancel(
        Arc::clone(&engine),
        "UPDATE t SET v = s.nv FROM s WHERE s.id = t.id",
        5,
        arm_update_from_pause_after,
        update_from_pause_reached,
        release_update_from_pause,
    );
    assert!(
        matches!(err, Error::OutcomeUnknown(_)),
        "UPDATE…FROM cancelled after applied rows must be OutcomeUnknown, got {err:?}"
    );
    let applied = value_rows(&engine, "SELECT count(*) FROM t WHERE v = id * 100").remove(0);
    assert_eq!(
        applied,
        vec![l(5)],
        "exactly the 5 pre-cancel rows may be applied"
    );

    // DELETE … USING: cancel after exactly 5 deletions.
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    seed(&engine, 10);
    let err = paused_cancel(
        Arc::clone(&engine),
        "DELETE FROM t USING s WHERE s.id = t.id",
        5,
        arm_delete_using_pause_after,
        delete_using_pause_reached,
        release_delete_using_pause,
    );
    assert!(
        matches!(err, Error::OutcomeUnknown(_)),
        "DELETE…USING cancelled after applied rows must be OutcomeUnknown, got {err:?}"
    );
    let remaining = value_rows(&engine, "SELECT count(*) FROM t").remove(0);
    assert_eq!(
        remaining,
        vec![l(5)],
        "exactly the 5 pre-cancel deletions may stand"
    );

    // Uncancelled statements still complete in full.
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    seed(&engine, 10);
    ok(&engine, "UPDATE t SET v = s.nv FROM s WHERE s.id = t.id");
    let applied = value_rows(&engine, "SELECT count(*) FROM t WHERE v = id * 100").remove(0);
    assert_eq!(applied, vec![l(10)], "full UPDATE…FROM applies all rows");
    ok(&engine, "DELETE FROM t USING s WHERE s.id = t.id");
    let remaining = value_rows(&engine, "SELECT count(*) FROM t").remove(0);
    assert_eq!(remaining, vec![l(0)], "full DELETE…USING deletes all rows");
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

/// K1 regression: a multi-row ON CONFLICT DO UPDATE
/// must persist EVERY conflicting row, not only the last one per
/// daily partition. RETURNING reported all rows while earlier
/// same-partition updates were silently lost (disk backend). The
/// earlier suite missed this because its upsert tests used
/// single-row batches or asserted RETURNING only.
#[test]
fn multirow_upsert_persists_every_conflict() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "INSERT INTO t VALUES (1,50),(2,60),(3,70)");
        let ret = value_rows(
            engine,
            "INSERT INTO t VALUES (1,7),(2,8),(3,9) \
             ON CONFLICT (id) DO UPDATE SET v=EXCLUDED.v RETURNING id,v",
        );
        assert_eq!(
            ret,
            vec![vec![l(1), l(7)], vec![l(2), l(8)], vec![l(3), l(9)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT id,v FROM t ORDER BY id"),
            vec![vec![l(1), l(7)], vec![l(2), l(8)], vec![l(3), l(9)]],
            "stored table must match RETURNING for every conflicting row"
        );
        // Assignments reading the old row, mixed with a new insert.
        let ret = value_rows(
            engine,
            "INSERT INTO t VALUES (1,1),(2,2),(4,40) \
             ON CONFLICT (id) DO UPDATE SET v=t.v+EXCLUDED.v RETURNING id,v",
        );
        assert_eq!(
            ret,
            vec![vec![l(1), l(8)], vec![l(2), l(10)], vec![l(4), l(40)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT id,v FROM t ORDER BY id"),
            vec![
                vec![l(1), l(8)],
                vec![l(2), l(10)],
                vec![l(3), l(9)],
                vec![l(4), l(40)]
            ]
        );
        // WHERE true for only some rows of the batch.
        let ret = value_rows(
            engine,
            "INSERT INTO t VALUES (1,100),(2,200),(3,300) \
             ON CONFLICT (id) DO UPDATE SET v=EXCLUDED.v WHERE t.v < 10 RETURNING id,v",
        );
        // Only rows 1 (v=8<10) and 3 (v=9<10) update; row 2 (v=10)
        // is skipped by WHERE and absent from RETURNING.
        assert_eq!(ret, vec![vec![l(1), l(100)], vec![l(3), l(300)]]);
        assert_eq!(
            value_rows(engine, "SELECT id,v FROM t ORDER BY id"),
            vec![
                vec![l(1), l(100)],
                vec![l(2), l(10)],
                vec![l(3), l(300)],
                vec![l(4), l(40)]
            ]
        );
    });
}

/// K1 across daily partitions + restart (disk): conflicts on two
/// days in one batch — each partition's updates must all persist,
/// and the result must survive reopen.
#[test]
fn multirow_upsert_cross_partition_survives_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (id LONG PRIMARY KEY, v LONG, ts TIMESTAMP)",
        );
        ok(
            &engine,
            "INSERT INTO t VALUES (1,10,'2026-12-11'),(2,20,'2026-12-11'),\
             (3,30,'2026-12-12'),(4,40,'2026-12-12')",
        );
        let ret = value_rows(
            &engine,
            "INSERT INTO t VALUES (1,1,'2026-12-11'),(2,2,'2026-12-11'),\
             (3,3,'2026-12-12'),(4,4,'2026-12-12') \
             ON CONFLICT (id) DO UPDATE SET v=EXCLUDED.v RETURNING id,v",
        );
        assert_eq!(ret.len(), 4);
        assert_eq!(
            value_rows(&engine, "SELECT id,v FROM t ORDER BY id"),
            vec![
                vec![l(1), l(1)],
                vec![l(2), l(2)],
                vec![l(3), l(3)],
                vec![l(4), l(4)]
            ],
            "every same-partition conflict must persist, not only each partition's last"
        );
    }
    let engine = Engine::open(dir.path()).expect("reopen");
    assert_eq!(
        value_rows(&engine, "SELECT id,v FROM t ORDER BY id"),
        vec![
            vec![l(1), l(1)],
            vec![l(2), l(2)],
            vec![l(3), l(3)],
            vec![l(4), l(4)]
        ],
        "multirow upsert result must be durable across restart"
    );
}

/// Batched-path regression: an upsert with more conflicts than the
/// batch threshold applies every update (and skip/insert) exactly
/// once, with RETURNING in input order — the one-scan apply must
/// not drop same-partition conflicts the way the old K1 bug did.
#[test]
fn large_batched_upsert_mixed_outcomes_both_backends() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE t (id LONG PRIMARY KEY, v LONG, n LONG, s SYMBOL)",
        );
        let preload: Vec<String> = (0..40)
            .map(|i| format!("({i},{i},{},'old{i}')", 100 + i))
            .collect();
        ok(
            engine,
            &format!("INSERT INTO t VALUES {}", preload.join(",")),
        );
        let rows: Vec<String> = (10..50)
            .map(|i| format!("({i},{},{},'new{i}')", 1000 + i, 1))
            .collect();
        let ret = value_rows(
            engine,
            &format!(
                "INSERT INTO t VALUES {} ON CONFLICT (id) DO UPDATE \
                 SET v = EXCLUDED.v, n = t.n + EXCLUDED.n, s = EXCLUDED.s \
                 WHERE t.v < 35 RETURNING id, v, n, s",
                rows.join(",")
            ),
        );
        let mut expected_ret: Vec<Vec<Value>> = Vec::new();
        for i in 10..35 {
            expected_ret.push(vec![l(i), l(1000 + i), l(101 + i), t(&format!("new{i}"))]);
        }
        for i in 40..50 {
            expected_ret.push(vec![l(i), l(1000 + i), l(1), t(&format!("new{i}"))]);
        }
        assert_eq!(ret, expected_ret, "RETURNING must merge in input order");
        let stored = value_rows(engine, "SELECT id, v, n, s FROM t ORDER BY id");
        let mut expected: Vec<Vec<Value>> = Vec::new();
        for i in 0..50 {
            if i < 10 || (35..40).contains(&i) {
                expected.push(vec![l(i), l(i), l(100 + i), t(&format!("old{i}"))]);
            } else if i < 35 {
                expected.push(vec![l(i), l(1000 + i), l(101 + i), t(&format!("new{i}"))]);
            } else {
                expected.push(vec![l(i), l(1000 + i), l(1), t(&format!("new{i}"))]);
            }
        }
        assert_eq!(stored, expected);
    });
}

/// A duplicate arbiter key inside one large DO UPDATE statement
/// errors the whole statement and applies nothing.
#[test]
fn large_batched_upsert_duplicate_in_statement_is_atomic() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)");
        let preload: Vec<String> = (0..30).map(|i| format!("({i},{i})")).collect();
        ok(
            engine,
            &format!("INSERT INTO t VALUES {}", preload.join(",")),
        );
        let mut rows: Vec<String> = (0..25).map(|i| format!("({i},{})", 100 + i)).collect();
        rows.push("(3,999)".to_string());
        let err = engine
            .execute(&format!(
                "INSERT INTO t VALUES {} ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
                rows.join(",")
            ))
            .expect_err("within-batch duplicate must error");
        assert!(
            matches!(err, Error::TypeError(ref m) if m.contains("cannot affect row a second time")),
            "expected TypeError (21000), got {err:?}"
        );
        assert_eq!(
            value_rows(engine, "SELECT id, v FROM t ORDER BY id"),
            (0..30).map(|i| vec![l(i), l(i)]).collect::<Vec<_>>(),
            "failed statement must apply nothing"
        );
    });
}

/// Batched apply under a composite PRIMARY KEY and under a
/// secondary UNIQUE arbiter (the scan path).
#[test]
fn large_batched_upsert_composite_pk_and_secondary_arbiter() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE c (a LONG, b LONG, v LONG, PRIMARY KEY (a, b))",
        );
        let preload: Vec<String> = (0..30).map(|i| format!("({i},{}, {i})", 2 * i)).collect();
        ok(
            engine,
            &format!("INSERT INTO c VALUES {}", preload.join(",")),
        );
        let rows: Vec<String> = (0..30)
            .map(|i| format!("({i},{},{})", 2 * i, 500 + i))
            .collect();
        let n = affected(
            engine,
            &format!(
                "INSERT INTO c VALUES {} ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
                rows.join(",")
            ),
        );
        assert_eq!(n, 30);
        assert_eq!(
            value_rows(engine, "SELECT a, b, v FROM c ORDER BY a"),
            (0..30)
                .map(|i| vec![l(i), l(2 * i), l(500 + i)])
                .collect::<Vec<_>>()
        );

        ok(
            engine,
            "CREATE TABLE u (id LONG PRIMARY KEY, code LONG, v LONG)",
        );
        ok(engine, "CREATE UNIQUE INDEX uq_u_code ON u (code)");
        let preload: Vec<String> = (0..30)
            .map(|i| format!("({},{},{i})", 1000 + i, i))
            .collect();
        ok(
            engine,
            &format!("INSERT INTO u VALUES {}", preload.join(",")),
        );
        let rows: Vec<String> = (0..30)
            .map(|i| format!("({},{},{})", 2000 + i, i, 700 + i))
            .collect();
        let ret = value_rows(
            engine,
            &format!(
                "INSERT INTO u VALUES {} ON CONFLICT (code) DO UPDATE \
                 SET v = EXCLUDED.v RETURNING id, code, v",
                rows.join(",")
            ),
        );
        assert_eq!(
            ret,
            (0..30)
                .map(|i| vec![l(1000 + i), l(i), l(700 + i)])
                .collect::<Vec<_>>(),
            "secondary-arbiter updates keep the stored row's PK"
        );
        assert_eq!(
            value_rows(engine, "SELECT id, code, v FROM u ORDER BY code"),
            (0..30)
                .map(|i| vec![l(1000 + i), l(i), l(700 + i)])
                .collect::<Vec<_>>()
        );
    });
}

/// Tiny deterministic PRNG (xorshift64*) for the property test.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn range(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn small_val(&mut self) -> i64 {
        self.range(41) as i64 - 20
    }
}

/// K1 property test (the test that would have caught the defect):
/// randomised batches across plain INSERT / DO NOTHING / DO UPDATE
/// (EXCLUDED, old-row arithmetic, per-row WHERE) / UPDATE / DELETE,
/// compared against an independent BTreeMap model after EVERY
/// statement (whole-table SELECT + RETURNING), on both backends.
/// Rows carry a ts day derived from the id so batches span several
/// daily partitions.
fn property_batches_match_dict_model(engine: &Engine, seed: u64, steps: usize) {
    use std::collections::BTreeMap;
    ok(
        engine,
        "CREATE TABLE t (id LONG PRIMARY KEY, v LONG, ts TIMESTAMP)",
    );
    let day = |id: i64| match id % 3 {
        0 => "2026-12-11",
        1 => "2026-12-12",
        _ => "2026-12-13",
    };
    let mut model: BTreeMap<i64, i64> = BTreeMap::new();
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1));
    let check_table = |engine: &Engine, model: &BTreeMap<i64, i64>, step: usize| {
        let got = value_rows(engine, "SELECT id,v FROM t ORDER BY id");
        let want: Vec<Vec<Value>> = model.iter().map(|(id, v)| vec![l(*id), l(*v)]).collect();
        assert_eq!(got, want, "table diverged from model at step {step}");
    };
    for step in 0..steps {
        // Batch of distinct ids from a small pool (forces conflicts).
        let k = 1 + rng.range(6) as usize;
        let mut ids: Vec<i64> = Vec::new();
        while ids.len() < k {
            let id = 1 + rng.range(14) as i64;
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
        let vals: Vec<i64> = ids.iter().map(|_| rng.small_val()).collect();
        let rows_sql: Vec<String> = ids
            .iter()
            .zip(&vals)
            .map(|(id, v)| format!("({id},{v},'{}')", day(*id)))
            .collect();
        let batch = rows_sql.join(",");
        match rng.range(7) {
            0 => {
                // Plain INSERT: all-or-nothing.
                let sql = format!("INSERT INTO t VALUES {batch}");
                let any_conflict = ids.iter().any(|id| model.contains_key(id));
                match engine.execute(&sql) {
                    Ok(_) => {
                        assert!(
                            !any_conflict,
                            "plain insert over existing key succeeded at step {step}"
                        );
                        for (id, v) in ids.iter().zip(&vals) {
                            model.insert(*id, *v);
                        }
                    }
                    Err(Error::UniqueViolation(_)) => {
                        assert!(
                            any_conflict,
                            "plain insert rejected without conflict at step {step}"
                        );
                    }
                    Err(e) => panic!("plain insert step {step}: unexpected error {e}"),
                }
            }
            1..=3 => {
                // DO UPDATE variants.
                let (set_sql, mode) = match rng.range(3) {
                    0 => ("v=EXCLUDED.v", 0),
                    1 => ("v=t.v+EXCLUDED.v", 1),
                    _ => ("v=EXCLUDED.v", 2),
                };
                let where_sql = if mode == 2 {
                    " WHERE EXCLUDED.v >= 0"
                } else {
                    ""
                };
                let sql = format!(
                    "INSERT INTO t VALUES {batch} ON CONFLICT (id) DO UPDATE SET {set_sql}{where_sql} RETURNING id,v"
                );
                let mut want_ret: Vec<Vec<Value>> = Vec::new();
                for (id, v) in ids.iter().zip(&vals) {
                    match model.get(id) {
                        None => {
                            model.insert(*id, *v);
                            want_ret.push(vec![l(*id), l(*v)]);
                        }
                        Some(old) => {
                            let apply = mode != 2 || *v >= 0;
                            if apply {
                                let new = if mode == 1 { old + v } else { *v };
                                model.insert(*id, new);
                                want_ret.push(vec![l(*id), l(new)]);
                            }
                        }
                    }
                }
                let got = value_rows(engine, &sql);
                assert_eq!(got, want_ret, "RETURNING diverged at step {step} ({sql})");
            }
            4 => {
                let sql = format!(
                    "INSERT INTO t VALUES {batch} ON CONFLICT (id) DO NOTHING RETURNING id,v"
                );
                let mut want_ret: Vec<Vec<Value>> = Vec::new();
                for (id, v) in ids.iter().zip(&vals) {
                    if !model.contains_key(id) {
                        model.insert(*id, *v);
                        want_ret.push(vec![l(*id), l(*v)]);
                    }
                }
                let got = value_rows(engine, &sql);
                assert_eq!(
                    got, want_ret,
                    "DO NOTHING RETURNING diverged at step {step}"
                );
            }
            5 => {
                let id = ids[0];
                if model.contains_key(&id) {
                    let n = rng.small_val();
                    ok(engine, &format!("UPDATE t SET v={n} WHERE id={id}"));
                    model.insert(id, n);
                }
            }
            _ => {
                let id = ids[0];
                ok(engine, &format!("DELETE FROM t WHERE id={id}"));
                model.remove(&id);
            }
        }
        check_table(engine, &model, step);
    }
}

#[test]
fn randomised_batches_match_dict_model_both_backends() {
    for seed in 1..=40u64 {
        property_batches_match_dict_model(&Engine::in_memory(), seed, 80);
    }
    for seed in 101..=112u64 {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open(dir.path()).expect("open disk engine");
        property_batches_match_dict_model(&engine, seed, 40);
    }
}

/// K2 regression: insert alias `INSERT INTO t AS x …` and the bare
/// form `INSERT INTO t x …`, plain and upsert; the alias qualifies
/// the existing row in DO UPDATE assignments, its WHERE, and
/// RETURNING.
#[test]
fn insert_alias_qualifies_target() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (id LONG PRIMARY KEY, bal LONG)");
        ok(engine, "INSERT INTO t VALUES (1,100)");
        let ret = value_rows(
            engine,
            "INSERT INTO t AS x VALUES (1,25) \
             ON CONFLICT (id) DO UPDATE SET bal=x.bal+EXCLUDED.bal RETURNING id,bal",
        );
        assert_eq!(ret, vec![vec![l(1), l(125)]]);
        let ret = value_rows(
            engine,
            "INSERT INTO t x (id,bal) VALUES (1,1) \
             ON CONFLICT (id) DO UPDATE SET bal=x.bal+EXCLUDED.bal \
             WHERE x.bal > 1000 RETURNING x.id,x.bal",
        );
        assert_eq!(
            ret,
            Vec::<Vec<Value>>::new(),
            "WHERE x.bal>1000 is false: no update"
        );
        assert_eq!(
            value_rows(engine, "SELECT id,bal FROM t"),
            vec![vec![l(1), l(125)]]
        );
        // Plain inserts with alias (inert without ON CONFLICT).
        let ret = value_rows(
            engine,
            "INSERT INTO t AS x VALUES (2,5) RETURNING x.id,x.bal",
        );
        assert_eq!(ret, vec![vec![l(2), l(5)]]);
        ok(engine, "INSERT INTO t x (id,bal) VALUES (3,6)");
        assert_eq!(
            value_rows(engine, "SELECT id,bal FROM t ORDER BY id"),
            vec![vec![l(1), l(125)], vec![l(2), l(5)], vec![l(3), l(6)]]
        );
    });
}

/// K3 regression: TRUNCATE accepts IF EXISTS in both placements
/// (leading PG-style and trailing guide-style), including after
/// RESTART/CONTINUE IDENTITY; missing tables are skipped only
/// when IF EXISTS is present.
#[test]
fn truncate_if_exists_both_placements() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t1 (id LONG PRIMARY KEY, v LONG)");
        ok(engine, "CREATE TABLE t2 (id LONG PRIMARY KEY, v LONG)");
        let seed = |engine: &Engine| {
            ok(engine, "INSERT INTO t1 VALUES (1,1)");
            ok(engine, "INSERT INTO t2 VALUES (1,1)");
        };
        let counts = |engine: &Engine| {
            value_rows(
                engine,
                "SELECT (SELECT count(*) FROM t1), (SELECT count(*) FROM t2)",
            )
        };
        seed(engine);
        ok(engine, "TRUNCATE TABLE t1, t2 IF EXISTS");
        assert_eq!(counts(engine), vec![vec![l(0), l(0)]]);
        seed(engine);
        ok(engine, "TRUNCATE TABLE IF EXISTS t1, t2");
        assert_eq!(counts(engine), vec![vec![l(0), l(0)]]);
        seed(engine);
        ok(engine, "TRUNCATE TABLE t1, t2 RESTART IDENTITY IF EXISTS");
        assert_eq!(counts(engine), vec![vec![l(0), l(0)]]);
        seed(engine);
        ok(engine, "TRUNCATE t1, t2 CONTINUE IDENTITY IF EXISTS");
        assert_eq!(counts(engine), vec![vec![l(0), l(0)]]);
        // Missing table: IF EXISTS (either placement) is a no-op,
        // without it the statement errors.
        ok(engine, "TRUNCATE TABLE nope_missing IF EXISTS");
        ok(engine, "TRUNCATE TABLE IF EXISTS nope_missing");
        assert!(
            engine.execute("TRUNCATE TABLE nope_missing").is_err(),
            "TRUNCATE of a missing table without IF EXISTS must error"
        );
    });
}

// CTAS crash-boundary fault tests live in tests/keyed_ctas_crash.rs
// (their own binary: the batch fault point is process-global).
