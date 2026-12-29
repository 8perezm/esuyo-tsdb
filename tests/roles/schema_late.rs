use super::*;

/// Owner decision 2026-12-16: role passwords need >=12 characters
/// with a letter, a digit and a symbol (22023 stating the rule);
/// NULL means no password login; a pre-supplied SCRAM verifier is
/// accepted unchanged.
#[test]
fn role_password_policy_boundaries() {
    let e = seeded();
    let weak_cases: &[(&str, &str, &str)] = &[
        // (role, password, missing fragment named in the message)
        ("w11", "Abcdefgh1!x", "12 characters"), // 11 chars
        ("wnodigit", "Abcdefghijk!", "digit"),
        ("wnosymbol", "Abcdefghijk1", "symbol"),
        ("wnoletter", "12345678901!", "letter"),
        ("wempty", "", "12 characters"),
    ];
    for (role, pw, fragment) in weak_cases {
        let err = e
            .execute(&format!("CREATE ROLE {role} LOGIN PASSWORD '{pw}'"))
            .unwrap_err();
        assert_eq!(sqlstate(&err), "22023", "{role}: {err}");
        assert!(
            err.to_string().contains(fragment),
            "{role}: message must state the rule ({fragment}): {err}"
        );
        assert!(!e.role_can_login(role), "{role} must not be created");
    }
    // Exactly 12 compliant chars: accepted.
    e.execute("CREATE ROLE ok12 LOGIN PASSWORD 'Abcdefgh1!xy'")
        .unwrap();
    assert!(e.verify_role_cleartext("ok12", b"Abcdefgh1!xy"));
    // Unicode letters count as letters (10 x ä + digit + symbol = 12).
    e.execute("CREATE ROLE uni12 LOGIN PASSWORD 'ääääääääää1!'")
        .unwrap();
    assert!(e.verify_role_cleartext("uni12", "ääääääääää1!".as_bytes()));
    // NULL password: allowed, and password login stays impossible.
    e.execute("CREATE ROLE nopw LOGIN PASSWORD NULL").unwrap();
    assert!(e.role_scram_parts("nopw").is_none());
    assert!(!e.verify_role_cleartext("nopw", b"anything1!AA"));
    // ALTER ROLE enforces the same rule and keeps the old verifier.
    let err = e.execute("ALTER ROLE ok12 PASSWORD 'short1!'").unwrap_err();
    assert_eq!(sqlstate(&err), "22023", "{err}");
    assert!(e.verify_role_cleartext("ok12", b"Abcdefgh1!xy"));
    e.execute("ALTER ROLE ok12 PASSWORD 'Newpass!Passw0rd1'")
        .unwrap();
    assert!(e.verify_role_cleartext("ok12", b"Newpass!Passw0rd1"));
    // Pre-supplied SCRAM verifier: accepted unchanged, plaintext
    // (known only to the verifier's creator) still verifies.
    let (verifier, _) =
        esuyo_tsdb::sql::roles::make_verifiers("Str0ng!Passw0rd", "supplied").unwrap();
    e.execute(&format!("CREATE ROLE supplied LOGIN PASSWORD '{verifier}'"))
        .unwrap();
    let def = e.role_def("supplied").unwrap();
    assert_eq!(def.verifier.as_deref(), Some(verifier.as_str()));
    assert!(e.verify_role_cleartext("supplied", b"Str0ng!Passw0rd"));
    assert!(e.role_scram_parts("supplied").is_some());
    // A malformed verifier-shaped literal is refused, not hashed.
    let err = e
        .execute("CREATE ROLE badver LOGIN PASSWORD 'SCRAM-SHA-256$junk'")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "22023", "{err}");
}

/// R8-1 (CRITICAL): a CREATEROLE role must not administer the
/// bootstrap superuser. The bootstrap role had no catalog row until
/// materialized, and the target-superuser check read the raw
/// catalog, so CREATEROLE could ALTER its password, DROP/RENAME it
/// and grant itself membership in it — full takeover. Every target
/// decision must use the effective role definition.
#[test]
fn r8_createrole_cannot_admin_bootstrap_superuser() {
    let e = seeded();
    e.execute("CREATE ROLE cr8 LOGIN CREATEROLE PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE plain8 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let sid_cr = 14101;
    let sid_plain = 14102;
    // Virtual bootstrap (no catalog row yet): all refused 42501.
    for sql in [
        "ALTER ROLE esuyo PASSWORD 'Hacked!Passw0rd1'",
        "ALTER ROLE esuyo RENAME TO hackedboot",
        "ALTER ROLE esuyo SET statement_timeout = '1s'",
        "DROP ROLE esuyo",
        "GRANT esuyo TO plain8",
        "GRANT esuyo TO cr8 WITH ADMIN OPTION",
        "CREATE ROLE sneaky LOGIN IN ROLE esuyo PASSWORD 'Str0ng!Passw0rd'",
    ] {
        let err = e.execute_as_user(sql, sid_cr, "cr8").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{sql}: {err}");
    }
    // A plain role cannot grant itself the bootstrap role either.
    let err = e
        .execute_as_user("GRANT esuyo TO plain8", sid_plain, "plain8")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // Bootstrap identity unchanged, no sneaky membership created.
    assert!(e.role_def("esuyo").is_some_and(|d| d.superuser));
    assert!(!e.role_can_login("sneaky"));
    // SET ROLE to the bootstrap role is refused (not a member).
    assert!(e.execute_as_user("SET ROLE esuyo", sid_cr, "cr8").is_err());
    // Legitimate CREATEROLE administration of non-superusers works.
    e.execute_as_user(
        "CREATE ROLE madebycr LOGIN PASSWORD 'Str0ng!Passw0rd'",
        sid_cr,
        "cr8",
    )
    .unwrap();
    e.execute_as_user(
        "ALTER ROLE plain8 PASSWORD 'Newpass!Passw0rd1'",
        sid_cr,
        "cr8",
    )
    .unwrap();
    e.execute_as_user("GRANT plain8 TO madebycr", sid_cr, "cr8")
        .unwrap();
    // Materialized bootstrap row (superuser ALTER creates it): the
    // same refusals hold, and the superuser itself can still ALTER.
    e.execute("ALTER ROLE esuyo PASSWORD 'Boot!Passw0rd12'")
        .unwrap();
    assert!(e.verify_role_cleartext("esuyo", b"Boot!Passw0rd12"));
    for sql in [
        "ALTER ROLE esuyo PASSWORD 'Hacked!Passw0rd1'",
        "DROP ROLE esuyo",
        "GRANT esuyo TO plain8",
    ] {
        let err = e.execute_as_user(sql, sid_cr, "cr8").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "materialized {sql}: {err}");
    }
    assert!(e.verify_role_cleartext("esuyo", b"Boot!Passw0rd12"));
}

/// R8-1 renamed-bootstrap case: after a legitimate superuser rename
/// of the bootstrap role, the renamed (materialized) superuser is
/// still protected from CREATEROLE administration.
#[test]
fn r8_createrole_cannot_admin_renamed_bootstrap() {
    let e = seeded();
    e.execute("ALTER ROLE esuyo RENAME TO rootboot").unwrap();
    e.execute("CREATE ROLE cr9 LOGIN CREATEROLE PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    for sql in [
        "ALTER ROLE rootboot PASSWORD 'Hacked!Passw0rd1'",
        "DROP ROLE rootboot",
        "GRANT rootboot TO cr9",
    ] {
        let err = e.execute_as_user(sql, 14111, "cr9").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{sql}: {err}");
    }
    // The old virtual name must not become usable for takeover
    // either (it resurrects as a virtual superuser; any refusal —
    // permission or undefined — is safe here).
    assert!(e
        .execute_as_user("ALTER ROLE esuyo PASSWORD 'Hacked!Passw0rd1'", 14111, "cr9")
        .is_err());
}

/// R8-2: ARRAY(subquery) over a CTE (or derived/shadowing/nested
/// shapes) over an unauthorized table must reach the privilege
/// collector and be refused — not be erased to NULL by the
/// catalog-degrade gate in pg_compat rewrite. The direct and plain
/// CTE shapes are refused 42501 (PostgreSQL parity); the remaining
/// shapes must at minimum not succeed.
#[test]
fn r8_array_subquery_over_cte_refused_for_unprivileged() {
    let e = seeded();
    e.execute("CREATE ROLE nosel8 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE col8 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    // col8 may read column a only; b is unauthorized.
    e.execute("GRANT SELECT (a) ON t TO col8").unwrap();
    let sid = 14121;
    for sql in [
        "SELECT ARRAY(SELECT b FROM t)",
        "WITH q AS (SELECT b FROM t) SELECT ARRAY(SELECT b FROM q)",
        "WITH q AS (SELECT b FROM t), r AS (SELECT b FROM q) SELECT ARRAY(SELECT b FROM r)",
        "SELECT ARRAY(SELECT q2.b FROM (SELECT a, b, c FROM t) q2)",
        "WITH pg_class AS (SELECT b FROM t) SELECT ARRAY(SELECT b FROM pg_class)",
        "SELECT (SELECT b FROM t)",
    ] {
        let err = e.execute_as_user(sql, sid, "col8").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{sql}: {err}");
    }
    // No-privilege role: every shape refused (42501 where the
    // collector decides; an Unsupported refusal is safe for the
    // exotic shapes, silent success is not).
    for sql in [
        "SELECT ARRAY(SELECT b FROM t)",
        "WITH q AS (SELECT b FROM t) SELECT ARRAY(SELECT b FROM q)",
        "WITH q AS (SELECT b FROM t), r AS (SELECT b FROM q) SELECT ARRAY(SELECT b FROM r)",
        "SELECT ARRAY(SELECT s.b FROM t, LATERAL (SELECT t.b) s)",
        "WITH RECURSIVE q(n) AS (SELECT b FROM t UNION ALL SELECT n + 1 FROM q LIMIT 1) SELECT ARRAY(SELECT n FROM q)",
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM t t2 WHERE t2.b = 'x')",
        "SELECT (SELECT b FROM t)",
    ] {
        let err = e.execute_as_user(sql, sid, "nosel8").unwrap_err();
        assert!(
            sqlstate(&err) == "42501" || sqlstate(&err) == "0A000" || sqlstate(&err) == "other",
            "{sql}: {err}"
        );
    }
    // The catalog-only degrade still works for the superuser.
    e.execute("SELECT array_to_string(ARRAY(SELECT relname FROM pg_class), ',')")
        .unwrap();
    // And an authorized plain SELECT is unaffected.
    e.execute_as_user("SELECT a FROM t", sid, "col8").unwrap();
}

/// Schema CREATE privilege on `public` (the only user schema): a
/// plain LOGIN role owns nothing and holds no schema CREATE, so
/// every creation form is refused 42501 (PostgreSQL 18 leaves
/// `public` CREATE with the schema owner; PUBLIC receives only
/// USAGE). GRANT CREATE (direct, to PUBLIC, or through an inherited
/// membership) enables creation; USAGE alone does not. A role that
/// loses CREATE keeps the objects it already owns and can still use
/// them; only new creations are refused.
#[test]
fn schema_create_denied_by_default_and_grant_enables() {
    let e = seeded();
    for sql in [
        "CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'",
        "CREATE ROLE bob LOGIN PASSWORD 'Str0ng!Passw0rd'",
        "CREATE ROLE carol LOGIN PASSWORD 'Str0ng!Passw0rd'",
        "CREATE ROLE dave LOGIN PASSWORD 'Str0ng!Passw0rd'",
        "CREATE ROLE root2 LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'",
        "CREATE ROLE creators NOLOGIN",
        "CREATE ROLE dave2 LOGIN NOINHERIT PASSWORD 'Str0ng!Passw0rd'",
        "GRANT creators TO carol",
        "GRANT creators TO dave2",
    ] {
        e.execute(sql).unwrap();
    }
    let sid_a = 14201;
    for sql in [
        "CREATE TABLE no1 (x LONG)",
        "CREATE TABLE no2 AS SELECT a FROM t",
        "CREATE VIEW no3 AS SELECT a FROM t",
        "CREATE MATERIALIZED VIEW no4 AS SELECT a FROM t",
        "CREATE SEQUENCE no5",
        "CREATE FUNCTION no6(x LONG) RETURNS LONG AS $$ SELECT x + 1 $$",
    ] {
        let err = e.execute_as_user(sql, sid_a, "alice").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{sql}: {err}");
    }
    // USAGE alone never enables CREATE.
    e.execute("GRANT USAGE ON SCHEMA public TO alice").unwrap();
    let err = e
        .execute_as_user("CREATE TABLE no7 (x LONG)", sid_a, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // Direct CREATE grant enables every form; the creator owns them.
    e.execute("GRANT CREATE ON SCHEMA public TO alice").unwrap();
    e.execute_as_user("CREATE TABLE mine (x LONG)", sid_a, "alice")
        .unwrap();
    e.execute_as_user("INSERT INTO mine VALUES (1)", sid_a, "alice")
        .unwrap();
    e.execute_as_user("CREATE VIEW mv1 AS SELECT x FROM mine", sid_a, "alice")
        .unwrap();
    e.execute_as_user("CREATE SEQUENCE mq1", sid_a, "alice")
        .unwrap();
    // Revoking CREATE: existing owned objects stay usable, new
    // creations are refused again.
    e.execute("REVOKE CREATE ON SCHEMA public FROM alice")
        .unwrap();
    e.execute_as_user("SELECT x FROM mine", sid_a, "alice")
        .unwrap();
    e.execute_as_user("INSERT INTO mine VALUES (2)", sid_a, "alice")
        .unwrap();
    let err = e
        .execute_as_user("CREATE TABLE no8 (x LONG)", sid_a, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // CREATE to PUBLIC covers every role until revoked.
    e.execute("GRANT CREATE ON SCHEMA public TO PUBLIC")
        .unwrap();
    e.execute_as_user("CREATE TABLE pub1 (x LONG)", 14202, "bob")
        .unwrap();
    e.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
        .unwrap();
    let err = e
        .execute_as_user("CREATE TABLE no9 (x LONG)", 14202, "bob")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // Inherited membership carries CREATE; NOINHERIT does not
    // (until the role is assumed with SET ROLE).
    e.execute("GRANT CREATE ON SCHEMA public TO creators")
        .unwrap();
    e.execute_as_user("CREATE TABLE inh1 (x LONG)", 14203, "carol")
        .unwrap();
    let err = e
        .execute_as_user("CREATE TABLE no10 (x LONG)", 14204, "dave2")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    e.execute_as_user("SET ROLE creators", 14204, "dave2")
        .unwrap();
    e.execute_as_user("CREATE TABLE via_set (x LONG)", 14204, "dave2")
        .unwrap();
    e.execute_as_user("RESET ROLE", 14204, "dave2").unwrap();
    // A superuser needs no schema grant.
    e.execute_as_user("CREATE TABLE sup1 (x LONG)", 14205, "root2")
        .unwrap();
}

/// CREATE INDEX needs both table ownership and schema CREATE
/// (owner alone is not enough, PostgreSQL 18). OR REPLACE and
/// IF NOT EXISTS forms are checked too, while REFRESH of an owned
/// materialized view needs only ownership.
#[test]
fn schema_create_index_replace_and_refresh() {
    let e = seeded();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT CREATE ON SCHEMA public TO alice").unwrap();
    let sid = 14211;
    e.execute_as_user("CREATE TABLE ownt (x LONG)", sid, "alice")
        .unwrap();
    e.execute_as_user("CREATE INDEX oi1 ON ownt (x)", sid, "alice")
        .unwrap();
    e.execute_as_user("CREATE VIEW ov AS SELECT x FROM ownt", sid, "alice")
        .unwrap();
    e.execute_as_user(
        "CREATE MATERIALIZED VIEW om AS SELECT x FROM ownt",
        sid,
        "alice",
    )
    .unwrap();
    e.execute("REVOKE CREATE ON SCHEMA public FROM alice")
        .unwrap();
    for sql in [
        "CREATE INDEX oi2 ON ownt (x)",
        "CREATE INDEX IF NOT EXISTS oi1 ON ownt (x)",
        "CREATE TABLE IF NOT EXISTS ownt (x LONG)",
        "CREATE OR REPLACE VIEW ov AS SELECT x FROM ownt",
    ] {
        let err = e.execute_as_user(sql, sid, "alice").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{sql}: {err}");
    }
    // REFRESH by the owner does not need schema CREATE.
    e.execute_as_user("REFRESH MATERIALIZED VIEW om", sid, "alice")
        .unwrap();
    // Granting CREATE again re-enables the index form.
    e.execute("GRANT CREATE ON SCHEMA public TO alice").unwrap();
    e.execute_as_user("CREATE INDEX oi2 ON ownt (x)", sid, "alice")
        .unwrap();
}

/// GRANT/REVOKE ON SCHEMA authorization: only the schema owner, a
/// superuser, or a holder of the privilege WITH GRANT OPTION may
/// grant; REVOKE follows the dependency model (RESTRICT refuses
/// while a downstream grant depends on it, CASCADE removes it),
/// and REVOKE GRANT OPTION FOR leaves the privilege itself intact.
#[test]
fn schema_grant_authorization_and_cascade() {
    let e = seeded();
    for sql in [
        "CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'",
        "CREATE ROLE bob LOGIN PASSWORD 'Str0ng!Passw0rd'",
        "CREATE ROLE carol LOGIN PASSWORD 'Str0ng!Passw0rd'",
    ] {
        e.execute(sql).unwrap();
    }
    // No privilege at all: bob may not grant.
    let err = e
        .execute_as_user("GRANT CREATE ON SCHEMA public TO alice", 14221, "bob")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // WITH GRANT OPTION lets alice grant onward to bob.
    e.execute("GRANT CREATE ON SCHEMA public TO alice WITH GRANT OPTION")
        .unwrap();
    e.execute_as_user("GRANT CREATE ON SCHEMA public TO bob", 14222, "alice")
        .unwrap();
    e.execute_as_user("CREATE TABLE b1 (x LONG)", 14221, "bob")
        .unwrap();
    // RESTRICT refuses while bob's grant depends on alice's;
    // CASCADE removes bob's grant with alice's.
    let err = e
        .execute("REVOKE CREATE ON SCHEMA public FROM alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "2BP01", "{err}");
    e.execute("REVOKE CREATE ON SCHEMA public FROM alice CASCADE")
        .unwrap();
    let err = e
        .execute_as_user("CREATE TABLE b2 (x LONG)", 14221, "bob")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // REVOKE GRANT OPTION FOR: privilege stays, granting stops.
    e.execute("GRANT CREATE ON SCHEMA public TO alice WITH GRANT OPTION")
        .unwrap();
    e.execute("REVOKE GRANT OPTION FOR CREATE ON SCHEMA public FROM alice")
        .unwrap();
    e.execute_as_user("CREATE TABLE a1 (x LONG)", 14222, "alice")
        .unwrap();
    let err = e
        .execute_as_user("GRANT CREATE ON SCHEMA public TO carol", 14222, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // Unsupported schema names are refused at parse time.
    let err = e
        .execute("GRANT CREATE ON SCHEMA nosuch TO alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42601", "{err}");
}

/// Schema grants are part of the durable role catalog: they
/// survive a restart, and a role dropped afterwards loses them.
#[test]
fn schema_grants_persist_and_follow_role_drop() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = Engine::open(dir.path()).unwrap();
        e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
            .unwrap();
        e.execute("GRANT CREATE ON SCHEMA public TO alice").unwrap();
    }
    let e = Engine::open(dir.path()).unwrap();
    e.execute_as_user("CREATE TABLE kept (x LONG)", 14231, "alice")
        .unwrap();
    e.execute("DROP TABLE kept").unwrap();
    e.execute("REVOKE CREATE ON SCHEMA public FROM alice")
        .unwrap();
    e.execute("DROP ROLE alice").unwrap();
    let err = e
        .execute("GRANT CREATE ON SCHEMA public TO alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42704", "{err}");
}

/// Schema USAGE is enforced on object access: revoking the implicit
/// PUBLIC usage (with no explicit replacement) denies every statement
/// class that touches an object in `public` with 42501
/// `permission denied for schema public`, even for holders of the
/// table privilege and even for the table owner (only the schema
/// owner and superusers bypass). An explicit USAGE grant to the role
/// or to PUBLIC restores access. The default state keeps `public`
/// usable by everyone, exactly as PostgreSQL 18.
#[test]
fn schema_usage_revoked_blocks_object_access() {
    let e = seeded();
    for sql in [
        "CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'",
        "CREATE ROLE carol LOGIN PASSWORD 'Str0ng!Passw0rd'",
        "CREATE ROLE root2 LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'",
        "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON t TO alice",
        "CREATE VIEW v1 AS SELECT a FROM t",
        "GRANT SELECT ON v1 TO alice",
        "CREATE SEQUENCE s1",
        "GRANT USAGE ON SEQUENCE s1 TO alice",
        "CREATE FUNCTION f1(x LONG) RETURNS LONG AS $$ SELECT x + 1 $$",
        "GRANT CREATE ON SCHEMA public TO alice",
    ] {
        e.execute(sql).unwrap();
    }
    let sid = 14301;
    e.execute_as_user("CREATE TABLE ownt (x LONG)", sid, "alice")
        .unwrap();
    e.execute_as_user(
        "CREATE MATERIALIZED VIEW om AS SELECT x FROM ownt",
        sid,
        "alice",
    )
    .unwrap();
    // Default state: PUBLIC holds implicit USAGE, everything works.
    e.execute_as_user("SELECT a FROM t", sid, "alice").unwrap();
    e.execute("REVOKE USAGE ON SCHEMA public FROM PUBLIC")
        .unwrap();
    let denied = [
        "SELECT a FROM t",
        "SELECT a FROM public.t",
        "INSERT INTO t VALUES (9, 'z', 9.5)",
        "SELECT nextval('s1')",
        "SELECT f1(1)",
        "UPDATE t SET a = 9 WHERE a = 1",
        "DELETE FROM t WHERE a = 1",
        "TRUNCATE t",
        "SELECT a FROM v1",
        "SELECT x FROM ownt",
        "INSERT INTO ownt VALUES (1)",
        "CREATE INDEX oi1 ON ownt (x)",
        "ALTER TABLE ownt ADD COLUMN y LONG",
        "DROP TABLE ownt",
        "REFRESH MATERIALIZED VIEW om",
        "GRANT SELECT ON t TO carol",
    ];
    for sql in denied {
        let err = e.execute_as_user(sql, sid, "alice").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{sql}: {err}");
        assert!(
            err.to_string()
                .contains("permission denied for schema public"),
            "{sql}: {err}"
        );
    }
    // COPY probe rides the same table gate as COPY TO.
    let err = e.check_copy_privilege(sid, "t", None, false).unwrap_err();
    assert!(
        err.to_string()
            .contains("permission denied for schema public"),
        "{err}"
    );
    // Catalog views stay readable without schema USAGE.
    e.execute_as_user("SELECT count(*) FROM pg_class", sid, "alice")
        .unwrap();
    // Superusers and the bootstrap/schema owner bypass.
    e.execute_as_user("SELECT a FROM t", 14302, "root2")
        .unwrap();
    e.execute("SELECT a FROM t").unwrap();
    // An explicit USAGE grant restores the role's access only.
    e.execute("GRANT USAGE ON SCHEMA public TO alice").unwrap();
    e.execute_as_user("SELECT a FROM t", sid, "alice").unwrap();
    e.execute_as_user("SELECT nextval('s1')", sid, "alice")
        .unwrap();
    let err = e
        .execute_as_user("SELECT a FROM t", 14303, "carol")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // GRANT USAGE TO PUBLIC restores access for everyone.
    e.execute("GRANT SELECT ON t TO carol").unwrap();
    e.execute("GRANT USAGE ON SCHEMA public TO PUBLIC").unwrap();
    e.execute_as_user("SELECT a FROM t", 14303, "carol")
        .unwrap();
}

/// A data directory whose catalog carries no schema-USAGE record
/// (written before schema grants existed, or simply never revoked)
/// opens with the PostgreSQL default: PUBLIC may use `public`. A
/// recorded revocation persists across reopen.
#[test]
fn schema_usage_default_and_revocation_persist() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = Engine::open(dir.path()).unwrap();
        e.execute("CREATE TABLE t (x LONG)").unwrap();
        e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
            .unwrap();
        e.execute("GRANT SELECT ON t TO alice").unwrap();
    }
    {
        let e = Engine::open(dir.path()).unwrap();
        // No SCHEMAUSAGEREVOKED record on disk: default PUBLIC USAGE.
        e.execute_as_user("SELECT x FROM t", 14311, "alice")
            .unwrap();
        e.execute("REVOKE USAGE ON SCHEMA public FROM PUBLIC")
            .unwrap();
    }
    {
        let e = Engine::open(dir.path()).unwrap();
        let err = e
            .execute_as_user("SELECT x FROM t", 14311, "alice")
            .unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{err}");
        assert!(
            err.to_string()
                .contains("permission denied for schema public"),
            "{err}"
        );
    }
}

/// LOCK TABLE needs an explicit transaction block (25P01) and the
/// per-mode table privilege, over both wire protocols; cursor
/// DECLARE and prepared execution honour schema USAGE at the point
/// PostgreSQL checks them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lock_table_txn_and_mode_privileges_wire() {
    let engine = Arc::new(seeded());
    for sql in [
        "CREATE ROLE selonly LOGIN PASSWORD 'Selonly!Passw0rd'",
        "CREATE ROLE insl LOGIN PASSWORD 'Insl!Passw0rd9'",
        "CREATE ROLE nonel LOGIN PASSWORD 'Nonel!Passw0rd9'",
        "GRANT SELECT ON t TO selonly",
        "GRANT INSERT ON t TO insl",
    ] {
        engine.execute(sql).unwrap();
    }
    let cfg = pg_config(AuthMode::Cleartext);
    let server: ServerHandle = pg_start(engine.clone(), cfg).await.expect("pg start");
    let addr = server.local_addr();
    let code = |e: &tokio_postgres::Error| {
        e.as_db_error()
            .map(|d| d.code().code().to_string())
            .unwrap_or_default()
    };
    let sel = connect_as(addr, "selonly", "Selonly!Passw0rd")
        .await
        .unwrap();
    // Autocommit: 25P01 regardless of mode or privilege.
    let e1 = sel
        .simple_query("LOCK TABLE t IN ACCESS SHARE MODE")
        .await
        .unwrap_err();
    assert_eq!(code(&e1), "25P01", "{e1}");
    let e2 = sel
        .query("LOCK TABLE t IN ACCESS EXCLUSIVE MODE", &[])
        .await
        .unwrap_err();
    assert_eq!(code(&e2), "25P01", "extended: {e2}");
    // In a transaction: ACCESS SHARE is covered by SELECT,
    // ACCESS EXCLUSIVE is not.
    sel.simple_query("BEGIN").await.unwrap();
    sel.simple_query("LOCK TABLE t IN ACCESS SHARE MODE")
        .await
        .unwrap();
    let e3 = sel
        .simple_query("LOCK TABLE t IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap_err();
    assert_eq!(code(&e3), "42501", "{e3}");
    let _ = sel.simple_query("ROLLBACK").await;
    // INSERT covers ROW EXCLUSIVE but not SHARE UPDATE EXCLUSIVE.
    let ins = connect_as(addr, "insl", "Insl!Passw0rd9").await.unwrap();
    ins.simple_query("BEGIN").await.unwrap();
    ins.simple_query("LOCK TABLE t IN ROW EXCLUSIVE MODE")
        .await
        .unwrap();
    let e4 = ins
        .simple_query("LOCK TABLE t IN SHARE UPDATE EXCLUSIVE MODE")
        .await
        .unwrap_err();
    assert_eq!(code(&e4), "42501", "{e4}");
    let _ = ins.simple_query("ROLLBACK").await;
    // No privilege at all: even ACCESS SHARE is refused in a block.
    let none = connect_as(addr, "nonel", "Nonel!Passw0rd9").await.unwrap();
    none.simple_query("BEGIN").await.unwrap();
    let e5 = none
        .simple_query("LOCK TABLE t IN ACCESS SHARE MODE")
        .await
        .unwrap_err();
    assert_eq!(code(&e5), "42501", "{e5}");
    let _ = none.simple_query("ROLLBACK").await;
    // Schema USAGE revoked: DECLARE CURSOR and prepared SELECT fail
    // with the schema error for a SELECT holder.
    engine
        .execute("REVOKE USAGE ON SCHEMA public FROM PUBLIC")
        .unwrap();
    sel.simple_query("BEGIN").await.unwrap();
    let e6 = sel
        .simple_query("DECLARE c1 CURSOR FOR SELECT a FROM t")
        .await
        .unwrap_err();
    assert_eq!(code(&e6), "42501", "{e6}");
    let _ = sel.simple_query("ROLLBACK").await;
    let stmt = sel.prepare("SELECT a FROM t").await.unwrap();
    let e7 = sel.query(&stmt, &[]).await.unwrap_err();
    assert_eq!(code(&e7), "42501", "{e7}");
    drop(sel);
    drop(ins);
    drop(none);
    drop(server);
}

/// A weak *configured* server password only warns at startup: the
/// server still starts and authenticates with it (never refuses).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn weak_configured_password_warns_but_starts() {
    let engine = Arc::new(seeded());
    let mut cfg = pg_config(AuthMode::Cleartext);
    cfg.password = Some("weak".to_string());
    let server: ServerHandle = pg_start(engine, cfg).await.expect("pg start");
    let addr = server.local_addr();
    let client = connect_as(addr, "esuyo", "weak")
        .await
        .expect("weak configured password still authenticates");
    drop(client);
    drop(server);
}

/// `is_superuser` is a read-only GUC PostgreSQL maintains from the
/// session's current user: on for superusers, off otherwise,
/// flipping on SET ROLE / SET SESSION AUTHORIZATION, frozen across
/// ALTER ROLE ... SUPERUSER for live sessions, with no pg_settings
/// row, and rejecting SET/RESET/set_config assignments.
#[test]
fn is_superuser_guc_tracks_current_user_and_freezes_on_alter() {
    let e = seeded();
    e.execute("CREATE ROLE su1 LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE alice LOGIN NOSUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE carol LOGIN NOSUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT su1 TO alice").unwrap();
    e.execute("GRANT carol TO su1").unwrap();
    let setting = |sid: u64, user: &str| -> String {
        rows_text(
            &e.execute_as_user("SELECT current_setting('is_superuser')", sid, user)
                .unwrap(),
        )[0][0]
            .clone()
            .unwrap()
    };
    // Fresh logins: bootstrap and the SUPERUSER role report on;
    // NOSUPERUSER roles report off even when a member of a superuser.
    assert_eq!(setting(14301, "alice"), "off");
    assert_eq!(setting(14302, "su1"), "on");
    assert_eq!(setting(14303, "carol"), "off");
    assert_eq!(
        rows_text(&e.execute("SELECT current_setting('is_superuser')").unwrap())[0][0].as_deref(),
        Some("on"),
        "bootstrap session reports on"
    );
    // SET ROLE to a superuser member flips it on; RESET flips back.
    e.execute_as_user("SET ROLE su1", 14301, "alice").unwrap();
    assert_eq!(setting(14301, "alice"), "on");
    e.execute_as_user("RESET ROLE", 14301, "alice").unwrap();
    assert_eq!(setting(14301, "alice"), "off");
    // SET ROLE to a NOSUPERUSER role flips a superuser session off.
    e.execute_as_user("SET ROLE carol", 14311, "esuyo").unwrap();
    assert_eq!(setting(14311, "esuyo"), "off");
    e.execute_as_user("RESET ROLE", 14311, "esuyo").unwrap();
    assert_eq!(setting(14311, "esuyo"), "on");
    // SET SESSION AUTHORIZATION recomputes it too.
    e.execute_as_user("SET SESSION AUTHORIZATION carol", 14312, "esuyo")
        .unwrap();
    // (Queried as carol: execute_as_user re-registers a session whose
    // session user differs from the named user.)
    assert_eq!(setting(14312, "carol"), "off");
    e.execute_as_user("SET SESSION AUTHORIZATION DEFAULT", 14312, "esuyo")
        .unwrap();
    assert_eq!(setting(14312, "esuyo"), "on");
    // ALTER ROLE ... SUPERUSER does not move a live session's GUC
    // (PostgreSQL freeze); a fresh session picks the new value up.
    assert_eq!(setting(14303, "carol"), "off");
    e.execute("ALTER ROLE carol SUPERUSER").unwrap();
    assert_eq!(setting(14303, "carol"), "off", "live session stays frozen");
    assert_eq!(
        setting(14304, "carol"),
        "on",
        "fresh session sees SUPERUSER"
    );
    e.execute("ALTER ROLE carol NOSUPERUSER").unwrap();
    assert_eq!(setting(14305, "carol"), "off");
    // SET ROLE recomputes even to the same user; RESET ROLE restores
    // the value captured for the session user at login, not a fresh
    // catalog computation (PostgreSQL's is_superuser stack rule).
    e.execute("ALTER ROLE carol SUPERUSER").unwrap();
    assert_eq!(setting(14303, "carol"), "off", "live session frozen");
    e.execute_as_user("RESET ROLE", 14303, "carol").unwrap();
    assert_eq!(
        setting(14303, "carol"),
        "off",
        "RESET ROLE with no role switch changes nothing"
    );
    e.execute_as_user("SET ROLE carol", 14303, "carol").unwrap();
    assert_eq!(setting(14303, "carol"), "on", "SET ROLE self recomputes");
    e.execute("ALTER ROLE carol NOSUPERUSER").unwrap();
    assert_eq!(setting(14303, "carol"), "on", "live session stays frozen");
    e.execute_as_user("RESET ROLE", 14303, "carol").unwrap();
    assert_eq!(
        setting(14303, "carol"),
        "off",
        "RESET ROLE restores the login capture, even after ALTER"
    );
    // Same rule from the superuser side: RESET ROLE pops back to the
    // captured login value after a switch and a catalog change.
    assert_eq!(setting(14302, "su1"), "on");
    e.execute("ALTER ROLE su1 NOSUPERUSER").unwrap();
    assert_eq!(setting(14302, "su1"), "on", "live session frozen");
    e.execute_as_user("SET ROLE carol", 14302, "su1").unwrap();
    assert_eq!(setting(14302, "su1"), "off");
    e.execute_as_user("RESET ROLE", 14302, "su1").unwrap();
    assert_eq!(
        setting(14302, "su1"),
        "on",
        "RESET ROLE restores the captured login value"
    );
    e.execute("ALTER ROLE su1 SUPERUSER").unwrap();
    // The GUC cannot be assigned: SET, RESET and set_config all fail.
    // #559: quoted and mixed-case spellings of start-only names
    // (embedded path) refuse the same way.
    for sql in [
        "SET is_superuser = off",
        "RESET is_superuser",
        "SELECT set_config('is_superuser', 'off', false)",
        "SET \"port\" = '9999'",
        "SET \"PORT\" = '9999'",
        "RESET \"port\"",
        "RESET \"MAX_INDEX_KEYS\"",
        "SET \"max_index_keys\" = '9'",
        "SELECT set_config('PORT', '9999', false)",
    ] {
        let err = e.execute(sql).unwrap_err();
        assert!(
            matches!(err, Error::ParameterCannotBeChanged(_)),
            "{sql}: {err:?}"
        );
    }
    // #582 (embedded): comment-separated start-only spellings
    // refuse the same way.
    for sql in [
        "SET /* c */ port = '9999'",
        "SET -- c\n \"PORT\" = '9999'",
        "RESET /* c */ port",
        "SET SESSION /* c */ max_index_keys = '9'",
    ] {
        let err = e.execute(sql).unwrap_err();
        assert!(
            matches!(err, Error::ParameterCannotBeChanged(_)),
            "{sql}: {err:?}"
        );
    }
    // #584 (embedded set_config): a padded lookalike is an
    // unknown parameter (42704), not a start-only refusal.
    let err = e
        .execute("SELECT set_config(' port ', '9999', false)")
        .unwrap_err();
    assert!(
        matches!(err, Error::UndefinedObject(_)),
        "padded set_config port: {err:?}"
    );
    // No pg_settings row, matching PostgreSQL.
    assert!(rows_text(
        &e.execute("SELECT setting FROM pg_settings WHERE name = 'is_superuser'")
            .unwrap()
    )
    .is_empty());
}
