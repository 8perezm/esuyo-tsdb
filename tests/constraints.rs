//! Table constraints and column defaults (NOT NULL, DEFAULT, CHECK,
//! GENERATED ALWAYS AS (…) STORED, FK refusal), engine + wire.
//!
//! Each test builds its expectation independently of the enforcement
//! machinery: violations are asserted as the PostgreSQL SQLSTATE's
//! engine error, and successful values are read back through SELECT.

use esuyo_tsdb::{Engine, Error, QueryResult};

fn run(e: &Engine, sql: &str) -> QueryResult {
    e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn rows(e: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match run(e, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

fn first(e: &Engine, sql: &str) -> String {
    rows(e, sql)[0][0].clone().unwrap_or_default()
}

// ---------------------------------------------------------------------------
// NOT NULL
// ---------------------------------------------------------------------------

#[test]
fn not_null_on_insert_update_and_alter() {
    let e = Engine::in_memory();
    run(&e, "CREATE TABLE nn (id LONG NOT NULL, v LONG)");

    // INSERT with an explicit NULL, an omitted column, and DEFAULT.
    assert!(matches!(
        e.execute("INSERT INTO nn VALUES (NULL, 1)"),
        Err(Error::NotNull(_))
    ));
    assert!(matches!(
        e.execute("INSERT INTO nn (v) VALUES (1)"),
        Err(Error::NotNull(_))
    ));
    assert!(matches!(
        e.execute("INSERT INTO nn VALUES (DEFAULT, 1)"),
        Err(Error::NotNull(_))
    ));
    run(&e, "INSERT INTO nn VALUES (1, 10)");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM nn"), "1");

    // UPDATE to NULL is rejected, the row is unchanged.
    assert!(matches!(
        e.execute("UPDATE nn SET id = NULL"),
        Err(Error::NotNull(_))
    ));
    assert_eq!(first(&e, "SELECT id FROM nn"), "1");

    // SET NOT NULL validates existing data: a NULL v blocks it.
    run(&e, "INSERT INTO nn VALUES (2, NULL)");
    assert!(matches!(
        e.execute("ALTER TABLE nn ALTER COLUMN v SET NOT NULL"),
        Err(Error::NotNull(_))
    ));
    run(&e, "UPDATE nn SET v = 20 WHERE id = 2");
    run(&e, "ALTER TABLE nn ALTER COLUMN v SET NOT NULL");
    run(&e, "ALTER TABLE nn ALTER COLUMN v DROP NOT NULL");
    run(&e, "INSERT INTO nn VALUES (3, NULL)");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM nn"), "3");
}

#[test]
fn not_null_insert_select_and_add_column() {
    let e = Engine::in_memory();
    run(&e, "CREATE TABLE src (v LONG)");
    run(&e, "CREATE TABLE dst (v LONG NOT NULL)");
    run(&e, "INSERT INTO src VALUES (1), (NULL)");
    assert!(matches!(
        e.execute("INSERT INTO dst SELECT v FROM src"),
        Err(Error::NotNull(_))
    ));

    run(&e, "CREATE TABLE addc (v LONG)");
    run(&e, "INSERT INTO addc VALUES (1)");
    // No default on a non-empty table: 23502 at plan time.
    assert!(matches!(
        e.execute("ALTER TABLE addc ADD COLUMN c LONG NOT NULL"),
        Err(Error::NotNull(_))
    ));
    run(&e, "ALTER TABLE addc ADD COLUMN c LONG NOT NULL DEFAULT 7");
    assert_eq!(first(&e, "SELECT c FROM addc"), "7");
}

// ---------------------------------------------------------------------------
// DEFAULT expressions
// ---------------------------------------------------------------------------

#[test]
fn default_expressions_are_evaluated_per_row() {
    let e = Engine::in_memory();
    run(
        &e,
        "CREATE TABLE defs (n LONG DEFAULT 1 + 2, t TIMESTAMP DEFAULT now())",
    );
    run(&e, "INSERT INTO defs (n) VALUES (DEFAULT)");
    run(&e, "INSERT INTO defs DEFAULT VALUES");
    let n = rows(&e, "SELECT n FROM defs ORDER BY n");
    assert_eq!(n, vec![vec![Some("3".into())], vec![Some("3".into())]]);
    // now() is per-row: a non-NULL, timestamp-looking value.
    let t = first(&e, "SELECT t FROM defs LIMIT 1");
    assert!(t.contains('-') && t.contains(':'), "unexpected now(): {t}");

    run(&e, "ALTER TABLE defs ALTER COLUMN n SET DEFAULT 9");
    run(&e, "INSERT INTO defs (n) VALUES (DEFAULT)");
    assert_eq!(first(&e, "SELECT MAX(n) FROM defs"), "9");
    run(&e, "ALTER TABLE defs ALTER COLUMN n DROP DEFAULT");
    run(&e, "INSERT INTO defs (n) VALUES (DEFAULT)");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM defs WHERE n IS NULL"), "1");
}

// ---------------------------------------------------------------------------
// CHECK constraints
// ---------------------------------------------------------------------------

#[test]
fn check_constraints_enforced_on_insert_copy_update() {
    let e = Engine::in_memory();
    run(
        &e,
        "CREATE TABLE chk (n LONG CHECK (n > 0), CONSTRAINT even CHECK (n % 2 = 0))",
    );
    assert!(matches!(
        e.execute("INSERT INTO chk VALUES (-1)"),
        Err(Error::CheckViolation(_))
    ));
    assert!(matches!(
        e.execute("INSERT INTO chk VALUES (3)"),
        Err(Error::CheckViolation(_))
    ));
    run(&e, "INSERT INTO chk VALUES (2)");
    // NULL passes a CHECK (PostgreSQL semantics).
    run(&e, "INSERT INTO chk VALUES (NULL)");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM chk"), "2");

    // ALTER ADD CONSTRAINT validates existing rows: n=2 violates n>100.
    assert!(matches!(
        e.execute("ALTER TABLE chk ADD CONSTRAINT big CHECK (n > 100)"),
        Err(Error::CheckViolation(_))
    ));
    // UPDATE to a violating value is rejected; the row is unchanged.
    assert!(matches!(
        e.execute("UPDATE chk SET n = 5"),
        Err(Error::CheckViolation(_))
    ));
    run(&e, "UPDATE chk SET n = NULL WHERE n = 2");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM chk"), "2");

    // A valid ADD/DROP round-trip (NULL passes the new check).
    run(&e, "ALTER TABLE chk ADD CONSTRAINT nn_check CHECK (n >= 0)");
    run(&e, "ALTER TABLE chk DROP CONSTRAINT nn_check");
}

#[test]
fn check_constraints_visible_in_catalog_views() {
    let e = Engine::in_memory();
    run(
        &e,
        "CREATE TABLE cv (n LONG, CONSTRAINT positive CHECK (n > 0))",
    );
    let tc = rows(
        &e,
        "SELECT constraint_name FROM information_schema.table_constraints \
         WHERE table_name = 'cv' AND constraint_type = 'CHECK'",
    );
    assert_eq!(tc, vec![vec![Some("positive".into())]]);
    let cc = rows(
        &e,
        "SELECT constraint_name, check_clause FROM information_schema.check_constraints",
    );
    assert_eq!(cc.len(), 1);
    assert_eq!(cc[0][0], Some("positive".into()));
    assert!(cc[0][1].as_deref().unwrap_or("").contains("n > 0"));
}

// ---------------------------------------------------------------------------
// GENERATED ALWAYS AS (…) STORED
// ---------------------------------------------------------------------------

#[test]
fn generated_stored_columns_compute_and_reject_explicit_values() {
    let e = Engine::in_memory();
    run(
        &e,
        "CREATE TABLE gen (a LONG, b LONG GENERATED ALWAYS AS (a * 2) STORED)",
    );
    run(&e, "INSERT INTO gen (a) VALUES (3)");
    assert_eq!(first(&e, "SELECT b FROM gen"), "6");
    // An explicit non-DEFAULT value is 428C9; DEFAULT recomputes.
    assert!(matches!(
        e.execute("INSERT INTO gen (a, b) VALUES (4, 99)"),
        Err(Error::GeneratedColumn(_))
    ));
    run(&e, "INSERT INTO gen (a, b) VALUES (4, DEFAULT)");
    assert_eq!(first(&e, "SELECT b FROM gen WHERE a = 4"), "8");
    // UPDATE recomputes the generated column.
    run(&e, "UPDATE gen SET a = 5 WHERE a = 3");
    assert_eq!(first(&e, "SELECT b FROM gen WHERE a = 5"), "10");
    assert!(matches!(
        e.execute("UPDATE gen SET b = 1"),
        Err(Error::GeneratedColumn(_))
    ));
}

// ---------------------------------------------------------------------------
// FOREIGN KEY refusal (never silently accepted)
// ---------------------------------------------------------------------------

#[test]
fn foreign_keys_are_refused_not_ignored() {
    let e = Engine::in_memory();
    run(&e, "CREATE TABLE parent (id LONG PRIMARY KEY)");
    assert!(matches!(
        e.execute("CREATE TABLE child_col (id LONG REFERENCES parent(id))"),
        Err(Error::Unsupported(_))
    ));
    assert!(matches!(
        e.execute("CREATE TABLE child_tbl (id LONG, FOREIGN KEY (id) REFERENCES parent(id))"),
        Err(Error::Unsupported(_))
    ));
    run(&e, "CREATE TABLE child_ok (id LONG)");
    assert!(matches!(
        e.execute("ALTER TABLE child_ok ADD CONSTRAINT fk FOREIGN KEY (id) REFERENCES parent(id)"),
        Err(Error::Unsupported(_))
    ));
    assert!(matches!(
        e.execute("ALTER TABLE child_ok ADD COLUMN parent_id LONG REFERENCES parent(id)"),
        Err(Error::Unsupported(_))
    ));
    // No half-created tables left behind.
    assert!(e.execute("SELECT * FROM child_col").is_err());
    assert!(e.execute("SELECT * FROM child_tbl").is_err());
}

// ---------------------------------------------------------------------------
// Persistence (sidecar survives reopen)
// ---------------------------------------------------------------------------

#[test]
fn constraints_survive_reopen() {
    let dir = std::env::temp_dir().join(format!("esuyo-constraints-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    {
        let e = Engine::open(&dir).expect("open");
        run(
            &e,
            "CREATE TABLE persisted (id LONG NOT NULL, v LONG CHECK (v > 0))",
        );
        assert!(matches!(
            e.execute("INSERT INTO persisted VALUES (NULL, 1)"),
            Err(Error::NotNull(_))
        ));
    }
    {
        let e = Engine::open(&dir).expect("reopen");
        assert!(matches!(
            e.execute("INSERT INTO persisted VALUES (1, -1)"),
            Err(Error::CheckViolation(_))
        ));
        run(&e, "INSERT INTO persisted VALUES (1, 2)");
        assert_eq!(first(&e, "SELECT v FROM persisted"), "2");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// constraints4 (F6): `set_config(name, value, is_local)` installs the
/// setting (pg_dump calls it before dumping) and returns the value;
/// `current_setting(name)` then reads it back, per PostgreSQL.
#[test]
fn set_config_roundtrip_through_current_setting() {
    let e = Engine::in_memory();
    assert_eq!(
        first(&e, "SELECT set_config('probe.answer', '42', false)"),
        "42"
    );
    assert_eq!(first(&e, "SELECT current_setting('probe.answer')"), "42");
    assert_eq!(
        first(&e, "SELECT set_config('probe.answer', '7', false)"),
        "7"
    );
    assert_eq!(first(&e, "SELECT current_setting('probe.answer')"), "7");
}

/// constraints4: constraints are enforced for granted roles exactly
/// as for the bootstrap user, and an unprivileged role is refused
/// with 42501 *before* any constraint check (PostgreSQL checks
/// privileges first), even for a row that would also violate CHECK.
#[test]
fn constraints_enforced_for_roles_and_privilege_checked_first() {
    let e = Engine::in_memory();
    run(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, id LONG PRIMARY KEY, nn LONG NOT NULL, \
         v LONG CHECK (v > 0))",
    );
    run(&e, "CREATE ROLE writer LOGIN PASSWORD 'Str0ng!Passw0rd'");
    run(&e, "CREATE ROLE reader LOGIN PASSWORD 'Str0ng!Passw0rd'");
    run(&e, "GRANT INSERT, SELECT, UPDATE ON t TO writer");
    run(&e, "GRANT SELECT ON t TO reader");
    let (w, r) = (9101u64, 9102u64);
    // Granted role: valid row lands; violations are constraint errors.
    e.execute_as_user(
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1, 1, 1)",
        w,
        "writer",
    )
    .unwrap();
    assert!(
        matches!(
            e.execute_as_user(
                "INSERT INTO t VALUES ('2026-12-11 10:00:01', 1, 1, 1)",
                w,
                "writer"
            ),
            Err(Error::UniqueViolation(_))
        ),
        "duplicate PK for granted role"
    );
    assert!(
        matches!(
            e.execute_as_user(
                "INSERT INTO t VALUES ('2026-12-11 10:00:01', 2, NULL, 1)",
                w,
                "writer"
            ),
            Err(Error::NotNull(_))
        ),
        "NULL into NOT NULL for granted role"
    );
    assert!(
        matches!(
            e.execute_as_user(
                "INSERT INTO t VALUES ('2026-12-11 10:00:01', 2, 1, -1)",
                w,
                "writer"
            ),
            Err(Error::CheckViolation(_))
        ),
        "CHECK violation for granted role"
    );
    // Unprivileged role: permission refused first (42501), even for a
    // row that would also violate CHECK.
    assert!(
        matches!(
            e.execute_as_user(
                "INSERT INTO t VALUES ('2026-12-11 10:00:01', 2, 1, 1)",
                r,
                "reader"
            ),
            Err(Error::PermissionDenied(_))
        ),
        "valid row refused for unprivileged role"
    );
    assert!(
        matches!(
            e.execute_as_user(
                "INSERT INTO t VALUES ('2026-12-11 10:00:01', 2, 1, -1)",
                r,
                "reader"
            ),
            Err(Error::PermissionDenied(_))
        ),
        "violating row still refused with 42501 first"
    );
    assert_eq!(first(&e, "SELECT COUNT(*) FROM t"), "1");
}

/// constraints4: a backup taken with `backup_data_dir` and restored
/// with `restore_backup` carries the table's enforcement with it —
/// PK, NOT NULL and CHECK all reject on the restored engine.
#[test]
fn constraints_survive_backup_restore() {
    use esuyo_tsdb::ops::{backup_data_dir, restore_backup};
    let tmp = tempfile::tempdir().expect("tempdir");
    let src = tmp.path().join("src");
    {
        let e = Engine::open(&src).expect("open src");
        run(
            &e,
            "CREATE TABLE bc (id LONG PRIMARY KEY, nn LONG NOT NULL, v LONG CHECK (v > 0))",
        );
        run(&e, "INSERT INTO bc VALUES (1, 1, 1)");
        assert!(matches!(
            e.execute("INSERT INTO bc VALUES (1, 2, 2)"),
            Err(Error::UniqueViolation(_))
        ));
    }
    let backup = tmp.path().join("backup");
    backup_data_dir(&src, &backup).expect("backup");
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore");
    let e = Engine::open(&restored).expect("open restored");
    assert!(
        matches!(
            e.execute("INSERT INTO bc VALUES (1, 2, 2)"),
            Err(Error::UniqueViolation(_))
        ),
        "PK enforced after restore"
    );
    assert!(
        matches!(
            e.execute("INSERT INTO bc VALUES (2, NULL, 2)"),
            Err(Error::NotNull(_))
        ),
        "NOT NULL enforced after restore"
    );
    assert!(
        matches!(
            e.execute("INSERT INTO bc VALUES (2, 2, -1)"),
            Err(Error::CheckViolation(_))
        ),
        "CHECK enforced after restore"
    );
    run(&e, "INSERT INTO bc VALUES (2, 2, 2)");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM bc"), "2");
}

// ---------------------------------------------------------------------------
// Review regression tests (H2/H3/H4/H5/H6/H7/H8/H9/H10/H11)
// ---------------------------------------------------------------------------

/// H2: `UPDATE <table> SET <generated col> = DEFAULT` recomputes the
/// generated value instead of writing a bogus NULL/default assignment.
#[test]
fn generated_column_default_in_update_recomputes() {
    let e = Engine::in_memory();
    run(
        &e,
        "CREATE TABLE ug (a LONG, g LONG GENERATED ALWAYS AS (a * 2) STORED)",
    );
    run(&e, "INSERT INTO ug (a) VALUES (3)");
    run(&e, "UPDATE ug SET g = DEFAULT");
    assert_eq!(first(&e, "SELECT g FROM ug"), "6");
    run(&e, "UPDATE ug SET a = 7, g = DEFAULT WHERE a = 3");
    assert_eq!(first(&e, "SELECT g FROM ug WHERE a = 7"), "14");
    assert!(matches!(
        e.execute("UPDATE ug SET g = 1"),
        Err(Error::GeneratedColumn(_))
    ));
}

/// H3: RENAME TABLE carries the table's enforcement state (NOT NULL,
/// CHECK, GENERATED) to the new name, live and after reopen.
#[test]
fn rename_table_preserves_enforcement() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let e = Engine::open(&root).expect("open");
        run(
            &e,
            "CREATE TABLE rt (ts TIMESTAMP, id LONG NOT NULL, \
             a LONG CHECK (a > 0), g LONG GENERATED ALWAYS AS (a * 2) STORED)",
        );
        run(
            &e,
            "INSERT INTO rt (ts, id, a) VALUES ('2026-12-11 10:00:00', 1, 3)",
        );
        run(&e, "ALTER TABLE rt RENAME TO rt2");
        assert!(matches!(
            e.execute("INSERT INTO rt2 (ts, id, a) VALUES ('2026-12-11 11:00:00', NULL, 3)"),
            Err(Error::NotNull(_))
        ));
        assert!(matches!(
            e.execute("INSERT INTO rt2 (ts, id, a) VALUES ('2026-12-11 11:00:00', 2, -1)"),
            Err(Error::CheckViolation(_))
        ));
        run(
            &e,
            "INSERT INTO rt2 (ts, id, a) VALUES ('2026-12-11 11:00:00', 2, 5)",
        );
        assert_eq!(first(&e, "SELECT g FROM rt2 WHERE id = 2"), "10");
    }
    {
        let e = Engine::open(&root).expect("reopen");
        assert!(matches!(
            e.execute("INSERT INTO rt2 (ts, id, a) VALUES ('2026-12-11 12:00:00', NULL, 3)"),
            Err(Error::NotNull(_))
        ));
        assert!(matches!(
            e.execute("INSERT INTO rt2 (ts, id, a) VALUES ('2026-12-11 12:00:00', 3, -1)"),
            Err(Error::CheckViolation(_))
        ));
        run(
            &e,
            "INSERT INTO rt2 (ts, id, a) VALUES ('2026-12-11 12:00:00', 3, 4)",
        );
        assert_eq!(first(&e, "SELECT g FROM rt2 WHERE id = 3"), "8");
    }
}

/// H4: ADD COLUMN with a volatile/expression DEFAULT fills existing
/// rows per-row and evaluates the default on later inserts.
#[test]
fn add_column_expr_default_fills_existing_rows() {
    let e = Engine::in_memory();
    run(&e, "CREATE TABLE av (ts TIMESTAMP, id LONG)");
    run(
        &e,
        "INSERT INTO av VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 10:00:01', 2)",
    );
    run(
        &e,
        "ALTER TABLE av ADD COLUMN c TIMESTAMP NOT NULL DEFAULT now()",
    );
    assert_eq!(first(&e, "SELECT COUNT(*) FROM av WHERE c IS NULL"), "0");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM av"), "2");
    run(&e, "ALTER TABLE av ADD COLUMN r DOUBLE DEFAULT random()");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM av WHERE r IS NULL"), "0");
    run(
        &e,
        "INSERT INTO av (ts, id) VALUES ('2026-12-11 10:00:02', 3)",
    );
    assert_eq!(
        first(
            &e,
            "SELECT COUNT(*) FROM av WHERE id = 3 AND c IS NOT NULL AND r IS NOT NULL"
        ),
        "1"
    );
}

/// H5: ADD COLUMN with a DEFAULT is validated against CHECK/NOT NULL
/// on existing rows, and ADD COLUMN GENERATED fills existing rows.
#[test]
fn add_column_default_check_and_generated_validate_existing() {
    let e = Engine::in_memory();
    run(&e, "CREATE TABLE ac (ts TIMESTAMP, id LONG)");
    run(
        &e,
        "INSERT INTO ac VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 10:00:01', 2)",
    );
    run(
        &e,
        "ALTER TABLE ac ADD COLUMN c LONG DEFAULT 5 CHECK (c > 0)",
    );
    assert_eq!(
        rows(&e, "SELECT c FROM ac ORDER BY id"),
        vec![vec![Some("5".into())], vec![Some("5".into())]]
    );
    assert!(matches!(
        e.execute("ALTER TABLE ac ADD COLUMN bad LONG DEFAULT -1 CHECK (bad > 0)"),
        Err(Error::CheckViolation(_))
    ));
    assert!(e.execute("SELECT bad FROM ac").is_err(), "column absent");
    run(
        &e,
        "ALTER TABLE ac ADD COLUMN g LONG GENERATED ALWAYS AS (id * 2) STORED",
    );
    assert_eq!(
        rows(&e, "SELECT g FROM ac ORDER BY id"),
        vec![vec![Some("2".into())], vec![Some("4".into())]]
    );
    run(
        &e,
        "INSERT INTO ac (ts, id) VALUES ('2026-12-11 10:00:02', 3)",
    );
    assert_eq!(first(&e, "SELECT g FROM ac WHERE id = 3"), "6");
    assert_eq!(first(&e, "SELECT c FROM ac WHERE id = 3"), "5");
}

/// H5 (disk): ADD COLUMN GENERATED / volatile DEFAULT survive reopen
/// and keep computing on later inserts.
#[test]
fn add_column_generated_and_expr_default_survive_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let e = Engine::open(&root).expect("open");
        run(&e, "CREATE TABLE dg (ts TIMESTAMP, id LONG)");
        run(&e, "INSERT INTO dg VALUES ('2026-12-11 10:00:00', 2)");
        run(
            &e,
            "ALTER TABLE dg ADD COLUMN g LONG GENERATED ALWAYS AS (id * 2) STORED",
        );
        assert_eq!(first(&e, "SELECT g FROM dg"), "4");
        run(
            &e,
            "ALTER TABLE dg ADD COLUMN c TIMESTAMP NOT NULL DEFAULT now()",
        );
        assert_eq!(first(&e, "SELECT COUNT(*) FROM dg WHERE c IS NULL"), "0");
    }
    {
        let e = Engine::open(&root).expect("reopen");
        assert_eq!(first(&e, "SELECT g FROM dg"), "4");
        run(
            &e,
            "INSERT INTO dg (ts, id) VALUES ('2026-12-11 11:00:00', 3)",
        );
        assert_eq!(first(&e, "SELECT g FROM dg WHERE id = 3"), "6");
        assert_eq!(
            first(&e, "SELECT COUNT(*) FROM dg WHERE id = 3 AND c IS NOT NULL"),
            "1"
        );
    }
}

/// H6: NOT NULL rejects the NaN NULL sentinel for REAL/DOUBLE; nullable
/// columns keep storing NaN as NULL; CHECK treats NaN as NULL (passes);
/// Infinity is preserved.
#[test]
fn not_null_rejects_nan_float_sentinels() {
    let e = Engine::in_memory();
    run(&e, "CREATE TABLE nnf (x DOUBLE NOT NULL, y REAL NOT NULL)");
    assert!(matches!(
        e.execute("INSERT INTO nnf VALUES (CAST('NaN' AS DOUBLE), 1.0)"),
        Err(Error::NotNull(_))
    ));
    assert!(matches!(
        e.execute("INSERT INTO nnf VALUES (1.0, CAST('NaN' AS REAL))"),
        Err(Error::NotNull(_))
    ));
    run(&e, "INSERT INTO nnf VALUES (1.0, 2.0)");

    run(&e, "CREATE TABLE nf (x DOUBLE, y REAL)");
    run(
        &e,
        "INSERT INTO nf VALUES (CAST('NaN' AS DOUBLE), CAST('NaN' AS REAL))",
    );
    assert_eq!(
        first(&e, "SELECT COUNT(*) FROM nf WHERE x IS NULL AND y IS NULL"),
        "1"
    );

    run(&e, "CREATE TABLE nfc (x DOUBLE CHECK (x > 0))");
    run(&e, "INSERT INTO nfc VALUES (CAST('NaN' AS DOUBLE))");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM nfc"), "1");

    run(&e, "CREATE TABLE inf (x DOUBLE)");
    run(&e, "INSERT INTO inf VALUES (CAST('inf' AS DOUBLE))");
    let v = first(&e, "SELECT x FROM inf");
    assert_eq!(v, "Infinity");
}

/// H7: upsert targeting a keyed table with a generated column computes
/// the generated value for both fresh inserts and the DO UPDATE path.
#[test]
fn upsert_recomputes_generated_columns() {
    let e = Engine::in_memory();
    run(
        &e,
        "CREATE TABLE up_g (k LONG PRIMARY KEY, a LONG, \
         b LONG GENERATED ALWAYS AS (a * 2) STORED)",
    );
    run(&e, "INSERT INTO up_g (k, a) VALUES (1, 3)");
    assert_eq!(first(&e, "SELECT b FROM up_g WHERE k = 1"), "6");
    run(
        &e,
        "INSERT INTO up_g (k, a) VALUES (1, 10) \
         ON CONFLICT (k) DO UPDATE SET a = EXCLUDED.a",
    );
    assert_eq!(first(&e, "SELECT b FROM up_g WHERE k = 1"), "20");
    run(&e, "UPDATE up_g SET a = 4 WHERE k = 1");
    assert_eq!(first(&e, "SELECT b FROM up_g WHERE k = 1"), "8");
}

/// H8: DROP COLUMN CASCADE drops generated columns and CHECKs that
/// depend on the dropped column.
#[test]
fn drop_column_cascade_drops_dependent_generated_and_checks() {
    let e = Engine::in_memory();
    run(
        &e,
        "CREATE TABLE dgc (ts TIMESTAMP, a LONG, \
         b LONG GENERATED ALWAYS AS (a + 1) STORED, \
         CONSTRAINT apos CHECK (a > 0))",
    );
    run(
        &e,
        "INSERT INTO dgc (ts, a) VALUES ('2026-12-11 10:00:00', 2)",
    );
    assert!(matches!(
        e.execute("ALTER TABLE dgc DROP COLUMN a"),
        Err(Error::DependentColumn(_))
    ));
    run(&e, "ALTER TABLE dgc DROP COLUMN a CASCADE");
    assert!(e.execute("SELECT a FROM dgc").is_err());
    assert!(e.execute("SELECT b FROM dgc").is_err());
    assert_eq!(first(&e, "SELECT COUNT(*) FROM dgc"), "1");
    run(&e, "INSERT INTO dgc (ts) VALUES ('2026-12-11 11:00:00')");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM dgc"), "2");
    assert_eq!(
        first(
            &e,
            "SELECT relchecks FROM pg_catalog.pg_class WHERE relname = 'dgc'"
        ),
        "0"
    );
}

// ---------------------------------------------------------------------------
// Round-3 reviewer findings F2–F5 (fail before, pass after)
// ---------------------------------------------------------------------------

/// F2 (MED): `INSERT` with no column list on a table with a GENERATED
/// column must feed the value tuple to the non-generated columns in
/// declaration order and compute the generated column (PostgreSQL).
#[test]
fn insert_without_column_list_skips_generated_columns() {
    let e = Engine::in_memory();
    run(
        &e,
        "CREATE TABLE nc (id LONG, v LONG, \
         g LONG GENERATED ALWAYS AS (v * 2) STORED)",
    );
    // Fast literal path.
    run(&e, "INSERT INTO nc VALUES (1, 3)");
    assert_eq!(first(&e, "SELECT g FROM nc WHERE id = 1"), "6");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM nc"), "1");
    // Planned INSERT..SELECT path.
    run(&e, "CREATE TABLE nc_src (id LONG, v LONG)");
    run(&e, "INSERT INTO nc_src VALUES (2, 5)");
    run(&e, "INSERT INTO nc SELECT id, v FROM nc_src");
    assert_eq!(first(&e, "SELECT g FROM nc WHERE id = 2"), "10");
    // A value tuple covering every column is still accepted when the
    // generated column's cell is DEFAULT (it is recomputed). This is
    // the shape the existing wire SQLSTATE test relies on.
    run(&e, "INSERT INTO nc VALUES (3, 7, DEFAULT)");
    assert_eq!(first(&e, "SELECT g FROM nc WHERE id = 3"), "14");
    // Explicit column list is unaffected.
    run(&e, "INSERT INTO nc (id, v) VALUES (4, 9)");
    assert_eq!(first(&e, "SELECT g FROM nc WHERE id = 4"), "18");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM nc"), "4");

    // The relaxation is scoped to GENERATED tables: an ordinary table
    // keeps the exact-count rule (regression for suite_ddl / ddl.test).
    run(&e, "CREATE TABLE plain2 (ts TIMESTAMP, px DOUBLE)");
    assert!(e
        .execute("INSERT INTO plain2 VALUES ('2026-12-11 10:00:00')")
        .is_err());
    assert_eq!(first(&e, "SELECT COUNT(*) FROM plain2"), "0");
}

/// F3 (MED): ALTER COLUMN TYPE of a column referenced by a GENERATED
/// expression is refused with 0A000 (`Error::Unsupported`); the table
/// and its generated data stay intact.
#[test]
fn alter_type_of_column_used_by_generated_is_refused() {
    let e = Engine::in_memory();
    run(
        &e,
        "CREATE TABLE rtg (id LONG, a LONG, g LONG GENERATED ALWAYS AS (a * 2) STORED)",
    );
    run(&e, "INSERT INTO rtg (id, a) VALUES (1, 3)");
    assert_eq!(first(&e, "SELECT g FROM rtg"), "6");
    assert!(matches!(
        e.execute("ALTER TABLE rtg ALTER COLUMN a SET DATA TYPE DOUBLE"),
        Err(Error::Unsupported(_))
    ));
    // No catalog corruption: column + generated value still readable.
    assert_eq!(first(&e, "SELECT a FROM rtg"), "3");
    assert_eq!(first(&e, "SELECT g FROM rtg"), "6");
    // A column not used by a generated expression can still be retyped.
    run(&e, "ALTER TABLE rtg ALTER COLUMN id SET DATA TYPE DOUBLE");
}

/// F4 (MED): DROP COLUMN ... CASCADE that would remove every column is
/// refused cleanly (0A000) rather than leaving a zero-column/XX000
/// catalog. The table, all columns and all data remain intact.
#[test]
fn drop_all_columns_is_refused_cleanly() {
    let e = Engine::in_memory();
    run(
        &e,
        "CREATE TABLE da (a LONG, b LONG GENERATED ALWAYS AS (a * 2) STORED)",
    );
    run(&e, "INSERT INTO da (a) VALUES (3)");
    assert!(matches!(
        e.execute("ALTER TABLE da DROP COLUMN a CASCADE"),
        Err(Error::Unsupported(_))
    ));
    // Both columns and the row survive; the schema is not corrupted.
    assert_eq!(first(&e, "SELECT a FROM da"), "3");
    assert_eq!(first(&e, "SELECT b FROM da"), "6");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM da"), "1");
    // A later INSERT still works (no "empty schema" on next use).
    run(&e, "INSERT INTO da (a) VALUES (4)");
    assert_eq!(first(&e, "SELECT COUNT(*) FROM da"), "2");
}

/// H9: catalog views reflect NOT NULL as named constraints, generated
/// columns, defaults and expression defaults.
#[test]
fn catalog_reports_constraints_defaults_and_generated_columns() {
    let e = Engine::in_memory();
    run(
        &e,
        "CREATE TABLE cat (id LONG PRIMARY KEY, a LONG NOT NULL, \
         b LONG DEFAULT 5, c TIMESTAMP DEFAULT now(), \
         d LONG GENERATED ALWAYS AS (a * 2) STORED, \
         CONSTRAINT pos CHECK (a > 0))",
    );
    let cols = rows(
        &e,
        "SELECT column_name, column_default, is_nullable, is_generated, generation_expression \
         FROM information_schema.columns WHERE table_name = 'cat' ORDER BY ordinal_position",
    );
    assert_eq!(
        cols,
        vec![
            vec![
                Some("id".into()),
                None,
                Some("NO".into()),
                Some("NEVER".into()),
                None
            ],
            vec![
                Some("a".into()),
                None,
                Some("NO".into()),
                Some("NEVER".into()),
                None
            ],
            vec![
                Some("b".into()),
                Some("5".into()),
                Some("YES".into()),
                Some("NEVER".into()),
                None
            ],
            vec![
                Some("c".into()),
                Some("now()".into()),
                Some("YES".into()),
                Some("NEVER".into()),
                None
            ],
            vec![
                Some("d".into()),
                None,
                Some("YES".into()),
                Some("ALWAYS".into()),
                Some("(a * 2)".into())
            ],
        ]
    );

    let tc = rows(
        &e,
        "SELECT constraint_name, constraint_type FROM information_schema.table_constraints \
         WHERE table_name = 'cat' ORDER BY constraint_name",
    );
    assert_eq!(
        tc,
        vec![
            vec![Some("cat_a_not_null".into()), Some("CHECK".into())],
            vec![Some("cat_id_not_null".into()), Some("CHECK".into())],
            vec![Some("cat_pkey".into()), Some("PRIMARY KEY".into())],
            vec![Some("pos".into()), Some("CHECK".into())],
        ]
    );

    let cc = rows(
        &e,
        "SELECT constraint_name, check_clause FROM information_schema.check_constraints \
         ORDER BY constraint_name",
    );
    assert_eq!(
        cc,
        vec![
            vec![Some("cat_a_not_null".into()), Some("a IS NOT NULL".into())],
            vec![
                Some("cat_id_not_null".into()),
                Some("id IS NOT NULL".into())
            ],
            vec![Some("pos".into()), Some("(a > 0)".into())],
        ]
    );

    let kcu = rows(
        &e,
        "SELECT constraint_name, column_name, ordinal_position \
         FROM information_schema.key_column_usage ORDER BY constraint_name, ordinal_position",
    );
    assert_eq!(
        kcu,
        vec![vec![
            Some("cat_pkey".into()),
            Some("id".into()),
            Some("1".into())
        ]]
    );

    let pc = rows(
        &e,
        "SELECT conname, contype, connoinherit, conkey FROM pg_catalog.pg_constraint \
         ORDER BY conname",
    );
    assert_eq!(
        pc,
        vec![
            vec![
                Some("cat_a_not_null".into()),
                Some("n".into()),
                Some("f".into()),
                Some("{2}".into())
            ],
            vec![
                Some("cat_id_not_null".into()),
                Some("n".into()),
                Some("f".into()),
                Some("{1}".into())
            ],
            vec![
                Some("cat_pkey".into()),
                Some("p".into()),
                Some("t".into()),
                Some("{1}".into())
            ],
            vec![
                Some("pos".into()),
                Some("c".into()),
                Some("f".into()),
                Some("{2}".into())
            ],
        ]
    );

    let defs = rows(
        &e,
        "SELECT conname, pg_catalog.pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint \
         ORDER BY conname",
    );
    assert_eq!(
        defs,
        vec![
            vec![Some("cat_a_not_null".into()), Some("NOT NULL a".into())],
            vec![Some("cat_id_not_null".into()), Some("NOT NULL id".into())],
            vec![Some("cat_pkey".into()), Some("PRIMARY KEY (id)".into())],
            vec![Some("pos".into()), Some("CHECK ((a > 0))".into())],
        ]
    );

    let attrdefs = rows(
        &e,
        "SELECT ad.adnum, pg_catalog.pg_get_expr(ad.adbin, ad.adrelid) \
         FROM pg_catalog.pg_attrdef ad WHERE ad.adrelid = 'cat'::regclass ORDER BY ad.adnum",
    );
    assert_eq!(
        attrdefs,
        vec![
            vec![Some("3".into()), Some("5".into())],
            vec![Some("4".into()), Some("now()".into())],
            vec![Some("5".into()), Some("(a * 2)".into())],
        ]
    );

    let attr = rows(
        &e,
        "SELECT attgenerated, atthasdef, attmissingval FROM pg_catalog.pg_attribute \
         WHERE attrelid = 'cat'::regclass AND attname = 'd'",
    );
    assert_eq!(attr, vec![vec![Some("s".into()), Some("t".into()), None]]);
    assert_eq!(
        first(
            &e,
            "SELECT relchecks FROM pg_catalog.pg_class WHERE relname = 'cat'"
        ),
        "1"
    );
}

/// H10: CHECK / GENERATED expression rules, unnamed constraint naming,
/// duplicate-name refusal, NOT VALID/VALIDATE limitation and strict
/// default type checking.
#[test]
fn check_and_generated_expression_validation() {
    let e = Engine::in_memory();
    // Volatile functions are allowed in CHECK.
    run(&e, "CREATE TABLE volc (n LONG CHECK (random() >= 0.0))");
    run(&e, "INSERT INTO volc VALUES (1)");

    // Aggregates/windows are grouping errors in CHECK and GENERATED.
    assert!(matches!(
        e.execute("CREATE TABLE agg (n LONG CHECK (SUM(n) > 0))"),
        Err(Error::GroupingError(_))
    ));
    assert!(matches!(
        e.execute("CREATE TABLE win (n LONG CHECK (SUM(n) OVER () > 0))"),
        Err(Error::GroupingError(_))
    ));
    assert!(matches!(
        e.execute("CREATE TABLE aggen (n LONG GENERATED ALWAYS AS (SUM(n)) STORED)"),
        Err(Error::GroupingError(_))
    ));

    // Volatile / self / generated-column refs are 42P17.
    assert!(matches!(
        e.execute("CREATE TABLE volg (n LONG GENERATED ALWAYS AS (random()) STORED)"),
        Err(Error::InvalidObjectDefinition(_))
    ));
    assert!(matches!(
        e.execute("CREATE TABLE sr (a LONG, sr LONG GENERATED ALWAYS AS (sr * 2) STORED)"),
        Err(Error::InvalidObjectDefinition(_))
    ));
    assert!(matches!(
        e.execute(
            "CREATE TABLE gr (a LONG, b LONG GENERATED ALWAYS AS (a * 2) STORED, \
             c LONG GENERATED ALWAYS AS (b + 1) STORED)"
        ),
        Err(Error::InvalidObjectDefinition(_))
    ));

    // PostgreSQL default names for unnamed CHECKs.
    run(&e, "CREATE TABLE tn (a LONG)");
    run(&e, "ALTER TABLE tn ADD CHECK (a > 0)");
    run(&e, "ALTER TABLE tn ADD CHECK (a < 100)");
    run(&e, "ALTER TABLE tn ADD CHECK (a % 2 = 0)");
    assert_eq!(
        rows(
            &e,
            "SELECT constraint_name FROM information_schema.table_constraints \
             WHERE table_name = 'tn' ORDER BY constraint_name"
        ),
        vec![
            vec![Some("tn_a_check".into())],
            vec![Some("tn_a_check1".into())],
            vec![Some("tn_a_check2".into())],
        ]
    );
    run(&e, "CREATE TABLE tm (a LONG, b LONG)");
    run(&e, "ALTER TABLE tm ADD CHECK (a > b)");
    assert_eq!(
        rows(
            &e,
            "SELECT constraint_name FROM information_schema.table_constraints \
             WHERE table_name = 'tm'"
        ),
        vec![vec![Some("tm_check".into())]]
    );

    // Explicit collision with an existing constraint name.
    run(&e, "CREATE TABLE tp (id LONG PRIMARY KEY)");
    assert!(matches!(
        e.execute("ALTER TABLE tp ADD CONSTRAINT tp_pkey CHECK (id > 0)"),
        Err(Error::DuplicateObject(_))
    ));

    // NOT VALID / VALIDATE CONSTRAINT stay unsupported (0A000).
    run(&e, "CREATE TABLE nv (n LONG)");
    assert!(matches!(
        e.execute("ALTER TABLE nv ADD CONSTRAINT ck CHECK (n > 0) NOT VALID"),
        Err(Error::Unsupported(_))
    ));
    assert!(matches!(
        e.execute("ALTER TABLE nv VALIDATE CONSTRAINT ck"),
        Err(Error::Unsupported(_))
    ));

    // Default expressions must be assignable to the column type.
    assert!(matches!(
        e.execute("ALTER TABLE nv ADD COLUMN c LONG DEFAULT now()"),
        Err(Error::TypeError(_))
    ));
}

/// H11: DROP CONSTRAINT missing name, IF EXISTS no-op, and invalid
/// timestamp literal default.
#[test]
fn alter_constraint_and_default_error_variants() {
    let e = Engine::in_memory();
    run(&e, "CREATE TABLE err (ts TIMESTAMP, n LONG)");
    assert!(matches!(
        e.execute("ALTER TABLE err DROP CONSTRAINT nope"),
        Err(Error::UndefinedObject(_))
    ));
    run(&e, "ALTER TABLE err DROP CONSTRAINT IF EXISTS nope");
    assert!(matches!(
        e.execute("ALTER TABLE err ALTER COLUMN ts SET DEFAULT 'zz'"),
        Err(Error::TypeError(_))
    ));
    run(
        &e,
        "ALTER TABLE err ALTER COLUMN ts SET DEFAULT '2026-12-11 10:00:00'",
    );
    run(&e, "INSERT INTO err (n) VALUES (1)");
    assert_eq!(
        first(&e, "SELECT COUNT(*) FROM err WHERE ts IS NOT NULL"),
        "1"
    );
}

// ---------------------------------------------------------------------------
// Snapshot install restores table constraints (manifest tables)
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
mod snapshot_constraints {
    use super::*;
    use std::path::Path;
    use std::sync::Arc;

    use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{EngineOptions, ReplConfig, ReplState};

    fn repl_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
        let state = ReplState::new(
            root.to_path_buf(),
            ReplConfig {
                node_id: node.to_string(),
                initial_role: Some(role),
                ..Default::default()
            },
        )
        .expect("repl state");
        let _ = state.set_role(role);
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

    #[test]
    fn snapshot_install_restores_table_constraints() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let lroot = tmp.path().join("leader");
        let froot = tmp.path().join("follower");
        std::fs::create_dir_all(&lroot).expect("lroot");
        std::fs::create_dir_all(&froot).expect("froot");
        let (leader, lstate) = repl_engine(&lroot, Role::Leader, "leader");
        leader
            .execute("CREATE TABLE rt (ts TIMESTAMP, id LONG NOT NULL, v LONG CHECK (v > 0))")
            .expect("create");
        let snap_dir = tmp.path().join("snapshot");
        let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("create snapshot");
        assert!(
            manifest.tables.iter().any(|t| t.name == "rt"),
            "constrained table listed in manifest: {:?}",
            manifest.tables
        );
        let (follower, fstate) = repl_engine(&froot, Role::Replica, "replica");
        install_snapshot(&follower, &fstate, &snap_dir, &manifest, false)
            .expect("install snapshot");
        // The replica refuses SQL writes, so first prove the installed
        // handle carries both constraints through the catalog views.
        assert_eq!(
            rows(
                &follower,
                "SELECT constraint_name FROM information_schema.table_constraints \
                 WHERE table_name = 'rt' ORDER BY constraint_name"
            ),
            vec![
                vec![Some("rt_id_not_null".into())],
                vec![Some("rt_v_check".into())],
            ],
            "installed replica handle exposes NOT NULL and CHECK"
        );
        assert_eq!(
            rows(
                &follower,
                "SELECT column_name, is_nullable FROM information_schema.columns \
                 WHERE table_name = 'rt' ORDER BY ordinal_position"
            ),
            vec![
                vec![Some("ts".into()), Some("YES".into())],
                vec![Some("id".into()), Some("NO".into())],
                vec![Some("v".into()), Some("YES".into())],
            ],
            "NOT NULL enforcement reflected in information_schema.columns"
        );
        // Promote the replica: the snapshot-installed enforcement must be
        // live for writes and the inserted row must be immediately visible.
        follower.promote().expect("promote replica");
        assert!(matches!(
            follower.execute("INSERT INTO rt (ts, id, v) VALUES ('2026-12-11 10:00:00', NULL, 1)"),
            Err(Error::NotNull(_))
        ));
        assert!(matches!(
            follower.execute("INSERT INTO rt (ts, id, v) VALUES ('2026-12-11 10:00:00', 1, -1)"),
            Err(Error::CheckViolation(_))
        ));
        follower
            .execute("INSERT INTO rt (ts, id, v) VALUES ('2026-12-11 10:00:00', 1, 2)")
            .expect("valid insert");
        assert_eq!(
            rows(&follower, "SELECT id, v FROM rt ORDER BY id"),
            vec![vec![Some("1".into()), Some("2".into())]],
            "promoted replica sees its own insert"
        );
    }

    #[test]
    fn snapshot_install_restores_constraints_for_renamed_manifest_table() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let lroot = tmp.path().join("leader");
        let froot = tmp.path().join("follower");
        std::fs::create_dir_all(&lroot).expect("lroot");
        std::fs::create_dir_all(&froot).expect("froot");
        let (leader, lstate) = repl_engine(&lroot, Role::Leader, "leader");
        leader
            .execute("CREATE TABLE rc (ts TIMESTAMP, id LONG NOT NULL, v LONG CHECK (v > 0))")
            .expect("create");
        leader
            .execute("ALTER TABLE rc RENAME TO rc2")
            .expect("rename");
        let snap_dir = tmp.path().join("snapshot");
        let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("create snapshot");
        assert!(
            manifest.tables.iter().any(|t| t.name == "rc2"),
            "renamed constrained table listed in manifest: {:?}",
            manifest.tables
        );
        let (follower, fstate) = repl_engine(&froot, Role::Replica, "replica");
        install_snapshot(&follower, &fstate, &snap_dir, &manifest, false)
            .expect("install snapshot");
        assert_eq!(
            rows(
                &follower,
                "SELECT constraint_name FROM information_schema.table_constraints \
                 WHERE table_name = 'rc2' ORDER BY constraint_name"
            ),
            vec![
                vec![Some("rc2_id_not_null".into())],
                vec![Some("rc_v_check".into())],
            ],
            "manifest-registered renamed table exposes constraints"
        );
        follower.promote().expect("promote replica");
        assert!(matches!(
            follower.execute("INSERT INTO rc2 (ts, id, v) VALUES ('2026-12-11 10:00:00', NULL, 1)"),
            Err(Error::NotNull(_))
        ));
        assert!(matches!(
            follower.execute("INSERT INTO rc2 (ts, id, v) VALUES ('2026-12-11 10:00:00', 1, -1)"),
            Err(Error::CheckViolation(_))
        ));
        follower
            .execute("INSERT INTO rc2 (ts, id, v) VALUES ('2026-12-11 10:00:00', 1, 2)")
            .expect("valid insert");
        assert_eq!(
            rows(&follower, "SELECT id, v FROM rc2 ORDER BY id"),
            vec![vec![Some("1".into()), Some("2".into())]],
            "promoted replica sees its own insert on renamed table"
        );
    }
}

// ---------------------------------------------------------------------------
// Wire SQLSTATEs
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
mod wire {
    use super::*;
    use std::sync::Arc;

    use esuyo_tsdb::pg::{AuthMode, PgConfig, ServerHandle};
    use futures::SinkExt;
    use tokio_postgres::{Client, Config, NoTls};

    async fn start_engine(engine: Arc<Engine>) -> ServerHandle {
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            ..Default::default()
        };
        esuyo_tsdb::pg::start(engine, cfg).await.expect("start")
    }

    async fn connect_client(port: u16) -> Client {
        let mut ccfg = Config::new();
        ccfg.host("127.0.0.1")
            .port(port)
            .user("esuyo")
            .dbname("esuyo");
        let (client, connection) = ccfg.connect(NoTls).await.expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
    }

    async fn start(setup: &[&str]) -> (Client, ServerHandle) {
        let engine = Arc::new(Engine::in_memory());
        for sql in setup {
            engine
                .execute(sql)
                .unwrap_or_else(|e| panic!("setup {sql:?}: {e}"));
        }
        let server = start_engine(engine).await;
        let client = connect_client(server.local_addr().port()).await;
        (client, server)
    }

    async fn code(client: &Client, sql: &str) -> String {
        let err = client
            .simple_query(sql)
            .await
            .expect_err("expected a wire error");
        err.code()
            .map(|c| c.code().to_string())
            .unwrap_or_else(|| format!("{err:?}"))
    }

    async fn ok(client: &Client, sql: &str) {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sqlstates_match_postgresql() {
        let (client, _server) =
            start(&["CREATE TABLE t (id LONG NOT NULL, v LONG CHECK (v > 0), \
             g LONG GENERATED ALWAYS AS (v * 2) STORED)"])
            .await;
        assert!(code(&client, "INSERT INTO t VALUES (NULL, 1, DEFAULT)")
            .await
            .contains("23502"));
        assert!(code(&client, "INSERT INTO t VALUES (1, -1, DEFAULT)")
            .await
            .contains("23514"));
        assert!(code(&client, "INSERT INTO t (v, g) VALUES (1, 7)")
            .await
            .contains("428C9"));
        assert!(code(&client, "CREATE TABLE f (id LONG REFERENCES t(id))")
            .await
            .contains("0A000"));
    }

    /// constraints4: inside an explicit transaction, PRIMARY KEY /
    /// UNIQUE / NOT NULL / CHECK violations are detected at the
    /// STATEMENT (23505/23502/23514, like PostgreSQL), the block
    /// enters the failed state (25P02 for further commands), and
    /// COMMIT discards it. A DELETE frees its key for re-insert in
    /// the same block. Negative control: the in-block duplicate in
    /// case (f) proves detection moved from COMMIT to the statement.
    #[tokio::test(flavor = "multi_thread")]
    async fn explicit_tx_constraint_errors_at_statement() {
        let (client, server) = start(&[
            "CREATE TABLE t (ts TIMESTAMP, id LONG PRIMARY KEY, nn LONG NOT NULL, \
             v LONG CHECK (v > 0), email SYMBOL)",
            "CREATE UNIQUE INDEX uq_t_email ON t (email)",
        ])
        .await;
        let observer = connect_client(server.local_addr().port()).await;
        ok(
            &client,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1, 1, 1, 'a@x')",
        )
        .await;
        async fn count(c: &Client) -> Option<String> {
            simple_rows(c, "SELECT COUNT(*) FROM t").await[0][0].clone()
        }
        assert_eq!(count(&observer).await.as_deref(), Some("1"));

        // (a) Duplicate PRIMARY KEY vs a committed row: 23505 at the
        // INSERT statement, block failed (25P02), COMMIT discards.
        ok(&client, "BEGIN").await;
        assert_eq!(
            code(
                &client,
                "INSERT INTO t VALUES ('2026-12-11 10:00:01', 1, 1, 1, 'b@x')"
            )
            .await,
            "23505",
            "duplicate committed PK at statement"
        );
        assert_eq!(
            code(
                &client,
                "INSERT INTO t VALUES ('2026-12-11 10:00:01', 5, 1, 1, 'b@x')"
            )
            .await,
            "25P02",
            "failed block refuses further commands"
        );
        ok(&client, "COMMIT").await;
        assert_eq!(count(&observer).await.as_deref(), Some("1"));

        // (b) Duplicate UNIQUE index key vs a committed row: 23505.
        ok(&client, "BEGIN").await;
        assert_eq!(
            code(
                &client,
                "INSERT INTO t VALUES ('2026-12-11 10:00:01', 2, 1, 1, 'a@x')"
            )
            .await,
            "23505",
            "duplicate UNIQUE key at statement"
        );
        ok(&client, "COMMIT").await;

        // (c) CHECK violation: 23514 at the statement.
        ok(&client, "BEGIN").await;
        assert_eq!(
            code(
                &client,
                "INSERT INTO t VALUES ('2026-12-11 10:00:01', 2, 1, -1, 'b@x')"
            )
            .await,
            "23514",
            "CHECK violation at statement"
        );
        ok(&client, "COMMIT").await;

        // (d) NULL into NOT NULL: 23502 at the statement.
        ok(&client, "BEGIN").await;
        assert_eq!(
            code(
                &client,
                "INSERT INTO t VALUES ('2026-12-11 10:00:01', 2, NULL, 1, 'b@x')"
            )
            .await,
            "23502",
            "NULL into NOT NULL at statement"
        );
        ok(&client, "COMMIT").await;

        // (e) NULL primary key: 23502 at the statement.
        ok(&client, "BEGIN").await;
        assert_eq!(
            code(
                &client,
                "INSERT INTO t VALUES ('2026-12-11 10:00:01', NULL, 1, 1, 'b@x')"
            )
            .await,
            "23502",
            "NULL PK at statement"
        );
        ok(&client, "COMMIT").await;
        assert_eq!(count(&observer).await.as_deref(), Some("1"));

        // (f) Duplicate PRIMARY KEY introduced inside the same
        // block: the SECOND insert fails at its statement, and
        // COMMIT discards the first (valid) insert too.
        ok(&client, "BEGIN").await;
        ok(
            &client,
            "INSERT INTO t VALUES ('2026-12-11 10:00:01', 9, 1, 1, 'n@x')",
        )
        .await;
        assert_eq!(
            code(
                &client,
                "INSERT INTO t VALUES ('2026-12-11 10:00:02', 9, 1, 1, 'n2@x')"
            )
            .await,
            "23505",
            "duplicate in-block PK at statement"
        );
        ok(&client, "COMMIT").await;
        assert_eq!(count(&observer).await.as_deref(), Some("1"));

        // (g) DELETE frees the key (and the UNIQUE value) for
        // re-insert inside the same block; the block commits.
        ok(&client, "BEGIN").await;
        ok(&client, "DELETE FROM t WHERE id = 1").await;
        ok(
            &client,
            "INSERT INTO t VALUES ('2026-12-11 10:00:03', 1, 1, 7, 'a@x')",
        )
        .await;
        ok(&client, "COMMIT").await;
        assert_eq!(
            simple_rows(&observer, "SELECT v FROM t WHERE id = 1").await,
            vec![vec![Some("7".into())]],
            "same-block DELETE + re-INSERT committed"
        );
    }

    /// constraints4: COPY inside an explicit transaction is
    /// all-or-nothing with the block: a violating COPY row rejects
    /// the COPY (23514), and COMMIT of the failed block discards
    /// the rows staged by an earlier good COPY in the same block.
    /// Positive control: a good COPY + COMMIT lands atomically.
    /// COPY into a PRIMARY KEY (keyed) table is refused outright
    /// (0A000, pre-existing main contract) so zero rows can land
    /// unenforced there either.
    #[tokio::test(flavor = "multi_thread")]
    async fn copy_in_explicit_tx_is_all_or_nothing() {
        let (client, server) = start(&[
            "CREATE TABLE t (ts TIMESTAMP, nn LONG NOT NULL, v LONG CHECK (v > 0))",
            "CREATE TABLE kt (id LONG PRIMARY KEY, ts TIMESTAMP)",
        ])
        .await;
        let observer = connect_client(server.local_addr().port()).await;
        async fn count(c: &Client, table: &str) -> Option<String> {
            simple_rows(c, &format!("SELECT COUNT(*) FROM {table}")).await[0][0].clone()
        }
        let good = b"2026-12-11 10:00:00\t1\t5\n2026-12-11 10:00:01\t2\t6\n";

        ok(&client, "BEGIN").await;
        copy_in(&client, "COPY t (ts, nn, v) FROM STDIN", good)
            .await
            .expect("good COPY staged in tx");
        let err = copy_in(
            &client,
            "COPY t (ts, nn, v) FROM STDIN",
            b"2026-12-11 10:00:02\t3\t-1\n",
        )
        .await
        .expect_err("violating COPY row must reject the COPY");
        assert_eq!(
            err.code().map(|c| c.code().to_string()).unwrap_or_default(),
            "23514",
            "{err}"
        );
        // COMMIT of the failed block discards everything staged.
        let _ = client.simple_query("COMMIT").await;
        assert_eq!(
            count(&observer, "t").await.as_deref(),
            Some("0"),
            "failed block discarded the earlier good COPY too"
        );

        // Positive control.
        ok(&client, "BEGIN").await;
        copy_in(&client, "COPY t (ts, nn, v) FROM STDIN", good)
            .await
            .expect("good COPY staged in tx");
        ok(&client, "COMMIT").await;
        assert_eq!(count(&observer, "t").await.as_deref(), Some("2"));

        // Keyed-table COPY is refused (0A000) and lands nothing.
        let err = copy_in(
            &client,
            "COPY kt (id, ts) FROM STDIN",
            b"1\t2026-12-11 10:00:00\n",
        )
        .await
        .expect_err("COPY into keyed table must be refused");
        assert_eq!(
            err.code().map(|c| c.code().to_string()).unwrap_or_default(),
            "0A000",
            "{err}"
        );
        assert_eq!(count(&observer, "kt").await.as_deref(), Some("0"));
    }

    async fn copy_in(
        client: &Client,
        sql: &str,
        payload: &[u8],
    ) -> Result<u64, tokio_postgres::Error> {
        let stmt = client.prepare(sql).await?;
        let sink = client.copy_in(&stmt).await?;
        tokio::pin!(sink);
        sink.as_mut()
            .send(bytes::Bytes::copy_from_slice(payload))
            .await?;
        sink.as_mut().finish().await
    }

    async fn simple_rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
        let msgs = client.simple_query(sql).await.expect("simple query");
        let mut out = Vec::new();
        for m in &msgs {
            if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
                out.push(
                    (0..r.len())
                        .map(|c| r.get(c).map(|s| s.to_string()))
                        .collect(),
                );
            }
        }
        out
    }

    /// H10/H11 wire SQLSTATEs: invalid timestamp default (22007),
    /// missing DROP CONSTRAINT (42704), expression rules (42803/42P17)
    /// and COPY targeting a generated column (42P10).
    #[tokio::test(flavor = "multi_thread")]
    async fn sqlstates_for_alter_errors_copy_targets_and_expression_rules() {
        let (client, server) = start(&[
            "CREATE TABLE err (ts TIMESTAMP, n LONG, g LONG GENERATED ALWAYS AS (n * 2) STORED)",
        ])
        .await;
        assert!(
            code(&client, "ALTER TABLE err ALTER COLUMN ts SET DEFAULT 'zz'")
                .await
                .contains("22007")
        );
        assert!(code(&client, "ALTER TABLE err DROP CONSTRAINT nope")
            .await
            .contains("42704"));
        assert!(
            code(&client, "CREATE TABLE aggw (n LONG CHECK (SUM(n) > 0))")
                .await
                .contains("42803")
        );
        assert!(code(
            &client,
            "CREATE TABLE volg (n LONG GENERATED ALWAYS AS (random()) STORED)"
        )
        .await
        .contains("42P17"));

        let err = copy_in(
            &client,
            "COPY err (ts, n, g) FROM STDIN",
            b"2026-12-11 10:00:00\t1\t2\n",
        )
        .await
        .expect_err("generated COPY target must fail");
        let sqlstate = err.code().map(|c| c.code().to_string()).unwrap_or_default();
        assert!(
            sqlstate.contains("42P10"),
            "unexpected code {sqlstate}: {err}"
        );

        // COPY omitting the generated column succeeds and computes it.
        // Use a fresh connection: the failed COPY left the first one in
        // an error-recovery state.
        let ok_client = connect_client(server.local_addr().port()).await;
        copy_in(
            &ok_client,
            "COPY err (ts, n) FROM STDIN",
            b"2026-12-11 10:00:00\t5\n",
        )
        .await
        .expect("copy omitting generated column");
        assert_eq!(
            simple_rows(&ok_client, "SELECT g FROM err").await,
            vec![vec![Some("10".into())]]
        );
    }

    /// H1: an ALTER SET NOT NULL validating existing rows must not
    /// publish while a concurrent violating insert can still land.
    #[tokio::test(flavor = "multi_thread")]
    async fn alter_not_null_race_invariant() {
        let engine = Arc::new(Engine::in_memory());
        engine
            .execute("CREATE TABLE big (ts TIMESTAMP, id LONG, v LONG)")
            .expect("create");
        for chunk in 0..8i64 {
            let lo = chunk * 10_000 + 1;
            let hi = lo + 9_999;
            engine
                .execute(&format!(
                    "INSERT INTO big (ts, id, v) SELECT '2026-12-11 00:00:00', n, 1 \
                     FROM generate_series({lo}, {hi}) s(n)"
                ))
                .unwrap_or_else(|e| panic!("seed chunk {chunk}: {e}"));
        }
        assert_eq!(
            match engine.execute("SELECT COUNT(*) FROM big").expect("count") {
                QueryResult::Rows(rs) => rs.to_text_rows()[0][0].clone().unwrap_or_default(),
                other => panic!("unexpected {other:?}"),
            },
            "80000"
        );

        let server = start_engine(Arc::clone(&engine)).await;
        let port = server.local_addr().port();
        let c1 = connect_client(port).await;
        let c2 = connect_client(port).await;
        let alter = tokio::spawn(async move {
            c1.simple_query("ALTER TABLE big ALTER COLUMN v SET NOT NULL")
                .await
        });
        let insert = tokio::spawn(async move {
            c2.simple_query(
                "INSERT INTO big (ts, id, v) VALUES ('2026-12-11 00:00:01', 999999, NULL)",
            )
            .await
        });
        tokio::task::yield_now().await;
        let alter_res = alter.await.expect("alter task");
        let insert_res = insert.await.expect("insert task");
        let nulls = match engine
            .execute("SELECT COUNT(*) FROM big WHERE v IS NULL")
            .expect("null count")
        {
            QueryResult::Rows(rs) => rs.to_text_rows()[0][0].clone().unwrap_or_default(),
            other => panic!("unexpected {other:?}"),
        };

        match (alter_res, insert_res, nulls.as_str()) {
            (Ok(_), _, "0") => {
                assert!(matches!(
                    engine.execute(
                        "INSERT INTO big (ts, id, v) \
                         VALUES ('2026-12-11 00:00:02', 1_000_000, NULL)"
                    ),
                    Err(Error::NotNull(_))
                ));
            }
            (Ok(_), _, n) => panic!("ALTER succeeded with {n} NULL row(s) visible"),
            (Err(_), Ok(_), "1") => {}
            (Err(_), Err(_), "0") => {}
            (Err(e), r, n) => panic!(
                "unexpected race outcome: alter_err={e} insert_ok={} nulls={n}",
                r.is_ok()
            ),
        }
    }
}
