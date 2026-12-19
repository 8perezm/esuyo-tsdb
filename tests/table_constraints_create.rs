//! Table-level constraints in CREATE TABLE: PRIMARY KEY, UNIQUE and
//! CHECK in their table-level spellings (named and unnamed), mixed
//! with column-level declarations, enforced on INSERT/UPDATE, visible
//! in the client-introspection catalog views, usable as ON CONFLICT
//! arbiters, and durable across a standalone restart.

use esuyo_tsdb::{Engine, Error, QueryResult};

fn ok(e: &Engine, sql: &str) {
    e.execute(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

fn err(e: &Engine, sql: &str) -> Error {
    match e.execute(sql) {
        Err(err) => err,
        Ok(r) => panic!("{sql}: expected error, got {r:?}"),
    }
}

fn text_rows(e: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match e
        .execute(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
    {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

fn count(e: &Engine, table: &str) -> String {
    let rows = text_rows(e, &format!("SELECT COUNT(*) FROM {table}"));
    rows[0][0].clone().expect("count")
}

#[test]
fn table_level_composite_pk_enforced() {
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE t (a INT, b INT, c INT, PRIMARY KEY (a, b))",
    );
    ok(&e, "INSERT INTO t VALUES (1, 2, 10)");
    ok(&e, "INSERT INTO t VALUES (1, 3, 10)");
    let dup = err(&e, "INSERT INTO t VALUES (1, 2, 99)");
    assert!(
        matches!(dup, Error::UniqueViolation(_)),
        "duplicate composite key must be 23505, got {dup:?}"
    );
    assert!(
        dup.to_string().contains("t_pkey"),
        "default PK constraint name in message: {dup}"
    );
    let null = err(&e, "INSERT INTO t VALUES (NULL, 2, 99)");
    assert!(
        matches!(null, Error::NotNull(_)),
        "NULL primary key part must be 23502, got {null:?}"
    );
    assert_eq!(count(&e, "t"), "2");
}

#[test]
fn table_level_unique_single_and_multi() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (a INT, b INT, c INT, UNIQUE (c))");
    ok(&e, "INSERT INTO t VALUES (1, 1, 10)");
    let dup = err(&e, "INSERT INTO t VALUES (2, 2, 10)");
    assert!(
        matches!(dup, Error::UniqueViolation(_)),
        "duplicate UNIQUE(c) must be 23505, got {dup:?}"
    );
    assert!(
        dup.to_string().contains("t_c_key"),
        "default UNIQUE constraint name in message: {dup}"
    );
    // NULLs are distinct: two NULL unique values coexist.
    ok(&e, "INSERT INTO t VALUES (3, 3, NULL)");
    ok(&e, "INSERT INTO t VALUES (4, 4, NULL)");
    assert_eq!(count(&e, "t"), "3");

    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (a INT, b INT, c INT, UNIQUE (a, b))");
    ok(&e, "INSERT INTO t VALUES (1, 2, 10)");
    ok(&e, "INSERT INTO t VALUES (1, 3, 10)");
    let dup = err(&e, "INSERT INTO t VALUES (1, 2, 99)");
    assert!(
        matches!(dup, Error::UniqueViolation(_)),
        "duplicate UNIQUE(a,b) must be 23505, got {dup:?}"
    );
    // A NULL component exempts the row (NULLS DISTINCT).
    ok(&e, "INSERT INTO t VALUES (NULL, 2, 10)");
    ok(&e, "INSERT INTO t VALUES (NULL, 2, 10)");
    assert_eq!(count(&e, "t"), "4");
}

#[test]
fn column_level_unique_enforced() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (a INT, b INT UNIQUE, c INT)");
    ok(&e, "INSERT INTO t VALUES (1, 10, 0)");
    let dup = err(&e, "INSERT INTO t VALUES (2, 10, 0)");
    assert!(
        matches!(dup, Error::UniqueViolation(_)),
        "duplicate column UNIQUE must be 23505, got {dup:?}"
    );
}

#[test]
fn named_table_constraints_keep_their_names() {
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE t (a INT, b INT, c INT, \
         CONSTRAINT my_pk PRIMARY KEY (a, b), \
         CONSTRAINT my_uq UNIQUE (c), \
         CONSTRAINT my_ck CHECK (c > 0))",
    );
    ok(&e, "INSERT INTO t VALUES (1, 2, 10)");
    let dup_pk = err(&e, "INSERT INTO t VALUES (1, 2, 11)");
    assert!(
        dup_pk.to_string().contains("my_pk"),
        "named PK in duplicate message: {dup_pk}"
    );
    let dup_uq = err(&e, "INSERT INTO t VALUES (3, 3, 10)");
    assert!(
        dup_uq.to_string().contains("my_uq"),
        "named UNIQUE in duplicate message: {dup_uq}"
    );
    let bad_ck = err(&e, "INSERT INTO t VALUES (4, 4, -1)");
    assert!(
        bad_ck.to_string().contains("my_ck"),
        "named CHECK in violation message: {bad_ck}"
    );

    // Catalog views report the declared names.
    let rows = text_rows(
        &e,
        "SELECT constraint_name, constraint_type FROM information_schema.table_constraints \
         WHERE table_name = 't' ORDER BY constraint_name",
    );
    let got: Vec<(String, String)> = rows
        .iter()
        .map(|r| {
            (
                r[0].clone().unwrap_or_default(),
                r[1].clone().unwrap_or_default(),
            )
        })
        .collect();
    assert!(
        got.contains(&("my_pk".to_string(), "PRIMARY KEY".to_string())),
        "information_schema PK row: {got:?}"
    );
    assert!(
        got.contains(&("my_uq".to_string(), "UNIQUE".to_string())),
        "information_schema UNIQUE row: {got:?}"
    );
    assert!(
        got.contains(&("my_ck".to_string(), "CHECK".to_string())),
        "information_schema CHECK row: {got:?}"
    );
    let pg = text_rows(
        &e,
        "SELECT conname, contype FROM pg_catalog.pg_constraint \
         WHERE conname IN ('my_pk', 'my_uq', 'my_ck') ORDER BY conname",
    );
    assert_eq!(pg.len(), 3, "pg_constraint rows: {pg:?}");
}

#[test]
fn mixed_column_and_table_level_constraints() {
    let e = Engine::in_memory();
    // Column-level PK on a, table-level UNIQUE + CHECK.
    ok(
        &e,
        "CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, UNIQUE (b), CHECK (c >= 0))",
    );
    ok(&e, "INSERT INTO t VALUES (1, 10, 0)");
    assert!(matches!(
        err(&e, "INSERT INTO t VALUES (1, 11, 0)"),
        Error::UniqueViolation(_)
    ));
    assert!(matches!(
        err(&e, "INSERT INTO t VALUES (2, 10, 0)"),
        Error::UniqueViolation(_)
    ));
    assert!(matches!(
        err(&e, "INSERT INTO t VALUES (2, 12, -5)"),
        Error::CheckViolation(_)
    ));
    assert_eq!(count(&e, "t"), "1");
}

#[test]
fn unique_constraint_update_and_on_conflict() {
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE t (a INT, b INT, v INT, PRIMARY KEY (a, b), UNIQUE (v))",
    );
    ok(&e, "INSERT INTO t VALUES (1, 2, 10)");
    // UPDATE that collides on the UNIQUE column is refused.
    ok(&e, "INSERT INTO t VALUES (3, 4, 20)");
    let dup = err(&e, "UPDATE t SET v = 10 WHERE a = 3");
    assert!(
        matches!(dup, Error::UniqueViolation(_)),
        "UPDATE into duplicate UNIQUE must be 23505, got {dup:?}"
    );
    // ON CONFLICT on the composite PK arbiter.
    ok(
        &e,
        "INSERT INTO t VALUES (1, 2, 30) ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
    );
    let rows = text_rows(&e, "SELECT v FROM t WHERE a = 1 AND b = 2");
    assert_eq!(rows[0][0].as_deref(), Some("30"));
    // ON CONFLICT on the UNIQUE arbiter, by column list and by name.
    ok(
        &e,
        "INSERT INTO t VALUES (9, 9, 30) ON CONFLICT (v) DO NOTHING",
    );
    assert_eq!(count(&e, "t"), "2");
    ok(
        &e,
        "INSERT INTO t VALUES (9, 9, 30) ON CONFLICT ON CONSTRAINT t_v_key DO NOTHING",
    );
    assert_eq!(count(&e, "t"), "2");
    // ON CONFLICT ON CONSTRAINT with the named PK.
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE t (a INT, b INT, v INT, CONSTRAINT my_pk PRIMARY KEY (a, b))",
    );
    ok(&e, "INSERT INTO t VALUES (1, 2, 10)");
    ok(
        &e,
        "INSERT INTO t VALUES (1, 2, 99) ON CONFLICT ON CONSTRAINT my_pk DO UPDATE SET v = EXCLUDED.v",
    );
    let rows = text_rows(&e, "SELECT v FROM t WHERE a = 1");
    assert_eq!(rows[0][0].as_deref(), Some("99"));
}

#[test]
fn unsupported_table_constraint_forms_refused_clearly() {
    let e = Engine::in_memory();
    // FOREIGN KEY: refused with 0A000, never silently accepted.
    let fk = err(
        &e,
        "CREATE TABLE t (a INT, b INT, FOREIGN KEY (b) REFERENCES t (a))",
    );
    assert!(
        matches!(fk, Error::Unsupported(_)),
        "FOREIGN KEY must be Unsupported (0A000), got {fk:?}"
    );
    // NULLS NOT DISTINCT cannot be honoured by the NULLS DISTINCT
    // unique machinery: clear refusal, no half-created table.
    let nnd = err(&e, "CREATE TABLE t (a INT, UNIQUE NULLS NOT DISTINCT (a))");
    assert!(
        matches!(nnd, Error::Unsupported(_)),
        "NULLS NOT DISTINCT must be Unsupported, got {nnd:?}"
    );
    assert_eq!(
        text_rows(
            &e,
            "SELECT table_name FROM information_schema.tables WHERE table_name = 't'"
        )
        .len(),
        0,
        "refused CREATE must leave no table"
    );
    // Unknown column in a table-level UNIQUE.
    let bad = err(&e, "CREATE TABLE t (a INT, UNIQUE (nope))");
    assert!(
        bad.to_string().contains("nope"),
        "unknown column named in error: {bad}"
    );
    assert_eq!(
        text_rows(
            &e,
            "SELECT table_name FROM information_schema.tables WHERE table_name = 't'"
        )
        .len(),
        0
    );
}

#[test]
fn pk_on_time_and_symbol_columns() {
    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v DOUBLE, PRIMARY KEY (ts))",
    );
    ok(
        &e,
        "INSERT INTO t VALUES ('2026-12-01 10:00:00', 'AAPL', 1.5)",
    );
    assert!(matches!(
        err(
            &e,
            "INSERT INTO t VALUES ('2026-12-01 10:00:00', 'MSFT', 2.5)"
        ),
        Error::UniqueViolation(_)
    ));

    let e = Engine::in_memory();
    ok(
        &e,
        "CREATE TABLE t (sym SYMBOL, sub SYMBOL, v LONG, PRIMARY KEY (sym, sub), UNIQUE (v))",
    );
    ok(&e, "INSERT INTO t VALUES ('AAPL', 'US', 1)");
    assert!(matches!(
        err(&e, "INSERT INTO t VALUES ('AAPL', 'US', 2)"),
        Error::UniqueViolation(_)
    ));
    assert!(matches!(
        err(&e, "INSERT INTO t VALUES ('MSFT', 'US', 1)"),
        Error::UniqueViolation(_)
    ));
}

#[test]
fn table_constraints_survive_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let e = Engine::open(&root).expect("open");
        ok(
            &e,
            "CREATE TABLE t (a INT, b INT, c INT, \
             CONSTRAINT my_pk PRIMARY KEY (a, b), CONSTRAINT my_uq UNIQUE (c))",
        );
        ok(&e, "INSERT INTO t VALUES (1, 2, 10)");
    }
    let e = Engine::open(&root).expect("reopen");
    assert!(matches!(
        err(&e, "INSERT INTO t VALUES (1, 2, 11)"),
        Error::UniqueViolation(_)
    ));
    let dup_uq = err(&e, "INSERT INTO t VALUES (5, 5, 10)");
    assert!(
        matches!(dup_uq, Error::UniqueViolation(_)) && dup_uq.to_string().contains("my_uq"),
        "named UNIQUE still enforced after restart: {dup_uq:?}"
    );
    let names = text_rows(
        &e,
        "SELECT constraint_name FROM information_schema.table_constraints \
         WHERE table_name = 't' AND constraint_name = 'my_pk'",
    );
    assert_eq!(names.len(), 1, "named PK still in catalog after restart");
}
