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

// ---------------------------------------------------------------------------
// Wire SQLSTATEs
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
mod wire {
    use super::*;
    use std::sync::Arc;

    use esuyo_tsdb::pg::{AuthMode, PgConfig, ServerHandle};
    use tokio_postgres::{Client, Config, NoTls};

    async fn start(setup: &[&str]) -> (Client, ServerHandle) {
        let engine = Arc::new(Engine::in_memory());
        for sql in setup {
            engine
                .execute(sql)
                .unwrap_or_else(|e| panic!("setup {sql:?}: {e}"));
        }
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            ..Default::default()
        };
        let server = esuyo_tsdb::pg::start(engine, cfg).await.expect("start");
        let addr = server.local_addr();
        let mut ccfg = Config::new();
        ccfg.host("127.0.0.1")
            .port(addr.port())
            .user("esuyo")
            .dbname("esuyo");
        let (client, connection) = ccfg.connect(NoTls).await.expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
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
}
