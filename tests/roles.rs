//! Multi-user roles & privileges: engine-level enforcement (via
//! `execute_as_user`), durable `.roles` persistence across restart,
//! two-node manual replication of the catalog (WAL kind 33), wire
//! auth per role (SCRAM / MD5 / cleartext) and a gateway smoke test.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio_postgres::{Client, NoTls};

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{Engine, Error, QueryResult};

fn sqlstate(e: &Error) -> &'static str {
    match e {
        Error::PermissionDenied(_) => "42501",
        Error::UndefinedRole(_) => "42704",
        Error::DuplicateObject(_) => "42710",
        Error::DependentColumn(_) => "2BP01",
        Error::InvalidGrantOperation(_) => "0LP01",
        Error::InvalidParameterValue(_) => "22023",
        Error::Unsupported(_) => "0A000",
        Error::UndefinedFunction(_) => "42883",
        Error::Parse(_) => "42601",
        _ => "other",
    }
}

fn rows_text(r: &QueryResult) -> Vec<Vec<Option<String>>> {
    match r {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

/// Fresh in-memory engine with one table owned by the bootstrap user.
fn seeded() -> Engine {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE t (a LONG, b TEXT, c DOUBLE)")
        .unwrap();
    e.execute("INSERT INTO t VALUES (1, 'x', 1.5), (2, 'y', 2.5)")
        .unwrap();
    e
}

#[test]
fn role_crud_and_login_gates() {
    let e = seeded();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Alice!Passw0rd1'")
        .unwrap();
    e.execute("CREATE ROLE bob NOLOGIN").unwrap();
    // duplicate creation is 42710
    let err = e
        .execute("CREATE ROLE alice LOGIN PASSWORD 'x'")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42710", "{err}");
    assert!(e.role_can_login("alice"));
    assert!(!e.role_can_login("bob"), "NOLOGIN role must not log in");
    assert!(!e.role_can_login("nosuch"), "unknown role must not log in");
    assert!(e.verify_role_cleartext("alice", b"Alice!Passw0rd1"));
    assert!(!e.verify_role_cleartext("alice", b"wrong"));
    assert!(e.role_scram_parts("alice").is_some());
    assert!(e.role_md5_hex("alice").is_some());
    // only verifiers are stored: the SCRAM verifier must not contain
    // the plaintext password.
    let def = e.role_def("alice").unwrap();
    let verifier = def.pg_verifier().unwrap();
    assert!(verifier.starts_with("SCRAM-SHA-256$"), "{verifier}");
    assert!(!verifier.contains("Alice!Passw0rd1"));
    // password change takes effect immediately
    e.execute("ALTER ROLE alice PASSWORD 'Newpass!Passw0rd1'")
        .unwrap();
    assert!(!e.verify_role_cleartext("alice", b"Alice!Passw0rd1"));
    assert!(e.verify_role_cleartext("alice", b"Newpass!Passw0rd1"));
    // PASSWORD NULL clears the verifier (passwordless role)
    e.execute("ALTER ROLE alice PASSWORD NULL").unwrap();
    assert!(!e.verify_role_cleartext("alice", b"Newpass!Passw0rd1"));
    assert!(e.role_scram_parts("alice").is_none());
    // valid-until in the past blocks login
    e.execute(
        "CREATE ROLE carol LOGIN PASSWORD 'Str0ng!Passw0rd' VALID UNTIL '2000-01-01 00:00:00'",
    )
    .unwrap();
    assert!(!e.role_can_login("carol"));
    // a non-superuser cannot create roles
    let err = e
        .execute_as_user("CREATE ROLE mallory LOGIN PASSWORD 'x'", 77, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
}

#[test]
fn privilege_matrix() {
    let e = seeded();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE bob LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE root2 LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO alice").unwrap();

    let sid_a = 9101;
    let sid_b = 9102;
    let sid_r = 9103;
    // alice: SELECT yes, writes no
    e.execute_as_user("SELECT a FROM t", sid_a, "alice")
        .unwrap();
    for sql in [
        "INSERT INTO t VALUES (3, 'z', 3.5)",
        "UPDATE t SET a = 9 WHERE a = 1",
        "DELETE FROM t WHERE a = 1",
        "TRUNCATE t",
        "DROP TABLE t",
        "ALTER TABLE t ADD COLUMN d LONG",
    ] {
        let err = e.execute_as_user(sql, sid_a, "alice").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{sql}: {err}");
    }
    // bob: nothing
    let err = e
        .execute_as_user("SELECT a FROM t", sid_b, "bob")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // superuser bypasses everything
    e.execute_as_user("SELECT a FROM t", sid_r, "root2")
        .unwrap();
    e.execute_as_user("INSERT INTO t VALUES (7, 's', 0.5)", sid_r, "root2")
        .unwrap();

    // grant INSERT+UPDATE to alice; DELETE still denied
    e.execute("GRANT INSERT, UPDATE ON t TO alice").unwrap();
    e.execute_as_user("INSERT INTO t VALUES (3, 'z', 3.5)", sid_a, "alice")
        .unwrap();
    e.execute_as_user("UPDATE t SET a = 9 WHERE a = 1", sid_a, "alice")
        .unwrap();
    let err = e
        .execute_as_user("DELETE FROM t WHERE a = 9", sid_a, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // REVOKE takes effect on the very next statement (no reconnect)
    e.execute("REVOKE INSERT ON t FROM alice").unwrap();
    let err = e
        .execute_as_user("INSERT INTO t VALUES (4, 'q', 4.5)", sid_a, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // INSERT .. SELECT needs both INSERT (target) and SELECT (source)
    e.execute("GRANT INSERT ON t TO bob").unwrap();
    let err = e
        .execute_as_user("INSERT INTO t SELECT a, b, c FROM t", sid_b, "bob")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // joins need SELECT on both sides
    e.execute("CREATE TABLE u (a LONG)").unwrap();
    e.execute("GRANT SELECT ON u TO alice").unwrap();
    e.execute_as_user("SELECT t.a FROM t JOIN u ON t.a = u.a", sid_a, "alice")
        .unwrap();
    let err = e
        .execute_as_user("SELECT t.a FROM t JOIN u ON t.a = u.a", sid_b, "bob")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // subquery in WHERE needs SELECT on the subquery table
    let err = e
        .execute_as_user("SELECT a FROM t WHERE a IN (SELECT a FROM u)", sid_b, "bob")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
}

#[test]
fn column_grants() {
    let e = seeded();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (a, b) ON t TO alice").unwrap();
    e.execute_as_user("SELECT a, b FROM t", 9201, "alice")
        .unwrap();
    let err = e
        .execute_as_user("SELECT c FROM t", 9201, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // UPDATE (a) needs UPDATE on a plus SELECT on read columns
    e.execute("GRANT SELECT ON t TO alice").unwrap();
    e.execute("GRANT UPDATE (a) ON t TO alice").unwrap();
    e.execute_as_user("UPDATE t SET a = 5 WHERE a = 1", 9201, "alice")
        .unwrap();
    let err = e
        .execute_as_user("UPDATE t SET c = 9.5 WHERE a = 1", 9201, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
}

#[test]
fn ownership_and_ddl() {
    let e = seeded();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE bob LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    // alice creates her own table and owns it
    e.execute("GRANT CREATE ON SCHEMA public TO alice").unwrap();
    e.execute_as_user("CREATE TABLE mine (x LONG)", 9301, "alice")
        .unwrap();
    e.execute_as_user("INSERT INTO mine VALUES (1)", 9301, "alice")
        .unwrap();
    // bob cannot touch it
    let err = e
        .execute_as_user("SELECT x FROM mine", 9302, "bob")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    let err = e
        .execute_as_user("DROP TABLE mine", 9302, "bob")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // owner transfers to bob via ALTER TABLE ... OWNER TO (superuser)
    e.execute("ALTER TABLE mine OWNER TO bob").unwrap();
    e.execute_as_user("SELECT x FROM mine", 9302, "bob")
        .unwrap();
    let err = e
        .execute_as_user("SELECT x FROM mine", 9301, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // dropping a role that owns objects is refused (2BP01)
    let err = e.execute("DROP ROLE bob").unwrap_err();
    assert_eq!(sqlstate(&err), "2BP01", "{err}");
    // cannot revoke/drop the last superuser
    e.execute("CREATE ROLE onlysuper LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    // bootstrap 'esuyo' also exists as superuser; drop onlysuper freely
    e.execute("DROP ROLE onlysuper").unwrap();
}

#[test]
fn membership_set_role_and_identity() {
    let e = seeded();
    e.execute("CREATE ROLE analyst NOLOGIN").unwrap();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO analyst").unwrap();
    e.execute("GRANT analyst TO alice").unwrap();
    // membership grants the privileges (INHERIT default)
    e.execute_as_user("SELECT a FROM t", 9401, "alice").unwrap();
    // identity functions report session vs current user
    let r = e
        .execute_as_user(
            "SELECT current_user, session_user, current_role",
            9401,
            "alice",
        )
        .unwrap();
    let rows = rows_text(&r);
    assert_eq!(
        rows[0][0].as_deref(),
        Some("alice"),
        "current_user: {rows:?}"
    );
    assert_eq!(
        rows[0][1].as_deref(),
        Some("alice"),
        "session_user: {rows:?}"
    );
    // SET ROLE analyst switches the effective identity; RESET restores
    e.execute_as_user("SET ROLE analyst", 9401, "alice")
        .unwrap();
    let r = e
        .execute_as_user("SELECT current_user, session_user", 9401, "alice")
        .unwrap();
    let rows = rows_text(&r);
    assert_eq!(rows[0][0].as_deref(), Some("analyst"), "{rows:?}");
    assert_eq!(rows[0][1].as_deref(), Some("alice"), "{rows:?}");
    e.execute_as_user("SELECT a FROM t", 9401, "alice").unwrap();
    e.execute_as_user("RESET ROLE", 9401, "alice").unwrap();
    let r = e
        .execute_as_user("SELECT current_user", 9401, "alice")
        .unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("alice"));
    // SET ROLE to a non-member role is refused
    e.execute("CREATE ROLE other NOLOGIN").unwrap();
    let err = e
        .execute_as_user("SET ROLE other", 9401, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // SET SESSION AUTHORIZATION to another (existing) role is
    // superuser-only; to self is allowed for any role (A2).
    e.execute("CREATE ROLE bob LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let err = e
        .execute_as_user("SET SESSION AUTHORIZATION bob", 9401, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    e.execute_as_user("SET SESSION AUTHORIZATION alice", 9401, "alice")
        .unwrap();
    e.execute_as_user("SET SESSION AUTHORIZATION other", 9402, "esuyo")
        .unwrap();
}

/// `DISCARD ALL` restores the authenticated login identity (both
/// session and current user, and therefore the privileges
/// enforced), for `SET ROLE` and `SET SESSION AUTHORIZATION`
/// alike; `DISCARD TEMP` leaves identity untouched; `SET SESSION
/// ROLE` is a synonym for `SET ROLE`.
#[test]
fn discard_all_restores_login_identity() {
    let e = seeded();
    e.execute("CREATE ROLE plain LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE member LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT plain TO member").unwrap();
    e.execute("GRANT SELECT ON t TO member").unwrap();
    let sid = 9410;
    let ids = |e: &Engine| {
        let r = e
            .execute_as_user("SELECT current_user, session_user", sid, "member")
            .unwrap();
        let rows = rows_text(&r);
        (rows[0][0].clone().unwrap(), rows[0][1].clone().unwrap())
    };
    // SET ROLE plain: identity switches and enforcement follows.
    e.execute_as_user("SET ROLE plain", sid, "member").unwrap();
    assert_eq!(ids(&e), ("plain".into(), "member".into()));
    let err = e
        .execute_as_user("SELECT a FROM t", sid, "member")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // DISCARD TEMP does not touch identity.
    e.execute_as_user("DISCARD TEMP", sid, "member").unwrap();
    assert_eq!(ids(&e), ("plain".into(), "member".into()));
    // DISCARD ALL restores the login identity, enforcement included.
    e.execute_as_user("DISCARD ALL", sid, "member").unwrap();
    assert_eq!(ids(&e), ("member".into(), "member".into()));
    e.execute_as_user("SELECT a FROM t", sid, "member").unwrap();
    // SET SESSION ROLE is a synonym for SET ROLE.
    e.execute_as_user("SET SESSION ROLE plain", sid, "member")
        .unwrap();
    assert_eq!(ids(&e), ("plain".into(), "member".into()));
    e.execute_as_user("DISCARD ALL", sid, "member").unwrap();
    assert_eq!(ids(&e), ("member".into(), "member".into()));
    // SET SESSION AUTHORIZATION then DISCARD ALL also restores login
    // (the DISCARD runs as the current session user so the test
    // helper does not re-register the session itself).
    let sid2 = 9411;
    e.execute_as_user("SET SESSION AUTHORIZATION plain", sid2, "esuyo")
        .unwrap();
    assert_eq!(e.role_session_user(sid2).as_deref(), Some("plain"));
    e.execute_as_user("DISCARD ALL", sid2, "plain").unwrap();
    assert_eq!(e.role_session_user(sid2).as_deref(), Some("esuyo"));
    let r = e
        .execute_as_user("SELECT current_user, session_user", sid2, "esuyo")
        .unwrap();
    let rows = rows_text(&r);
    assert_eq!(rows[0][0].as_deref(), Some("esuyo"), "{rows:?}");
    assert_eq!(rows[0][1].as_deref(), Some("esuyo"), "{rows:?}");
}

/// #176 (embedded path): `set_config` values are keyed by session
/// id. Two embedded sessions interleaved on one engine/thread see
/// only their own values; `DISCARD ALL` (embedded `stmt_discard`)
/// and generic `RESET` clear them; the transaction-local form
/// reverts on ROLLBACK.
#[test]
fn set_config_per_session_embedded() {
    let e = seeded();
    let (sa, sb) = (176_410u64, 176_411u64);
    let cur = |e: &Engine, sid: u64| -> Option<String> {
        let r = e
            .execute_in_session("SELECT current_setting('sess176.emb', true)", sid)
            .unwrap();
        rows_text(&r)[0][0].clone()
    };
    e.execute_in_session("SELECT set_config('sess176.emb', 'AAA', false)", sa)
        .unwrap();
    assert_eq!(cur(&e, sb), None, "session B must not see A's set_config");
    e.execute_in_session("SELECT set_config('sess176.emb', 'BBB', false)", sb)
        .unwrap();
    assert_eq!(cur(&e, sa).as_deref(), Some("AAA"));
    assert_eq!(cur(&e, sb).as_deref(), Some("BBB"));

    // Embedded DISCARD ALL clears only that session's values
    // (custom dotted GUCs stay defined at "", as in PostgreSQL).
    e.execute_in_session("DISCARD ALL", sa).unwrap();
    assert_eq!(cur(&e, sa).as_deref(), Some(""));
    assert_eq!(cur(&e, sb).as_deref(), Some("BBB"));

    // Generic embedded RESET name / RESET ALL.
    e.execute_in_session("SELECT set_config('sess176.emb', 'AAA2', false)", sa)
        .unwrap();
    e.execute_in_session("RESET sess176.emb", sa).unwrap();
    assert_eq!(cur(&e, sa).as_deref(), Some(""));
    e.execute_in_session("RESET ALL", sb).unwrap();
    assert_eq!(cur(&e, sb).as_deref(), Some(""));

    // Negative control: a value set by the session stays visible to
    // that session's later statements. (Embedded SQL BEGIN does not
    // open an explicit transaction — only the wire layer drives
    // `explicit_tx_begin` — so tx-local rollback is covered by the
    // wire test in `pg_protocol`.)
    e.execute_in_session("SELECT set_config('sess176.emb', 'SESS', false)", sa)
        .unwrap();
    assert_eq!(cur(&e, sa).as_deref(), Some("SESS"));

    // SHOW (embedded) sees the session value.
    let r = e.execute_in_session("SHOW sess176.emb", sa).unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("SESS"));
}

/// #167 (embedded path): `DISCARD ALL` and `DISCARD SEQUENCES`
/// clear the session's `currval`/`lastval` state — both error
/// (55000-class variants) until the next `nextval`, in this session
/// only; the sequence itself continues.
#[test]
fn discard_clears_currval_and_lastval_embedded() {
    let e = seeded();
    e.execute("CREATE TABLE ev (ts TIMESTAMP, id SERIAL, note TEXT)")
        .unwrap();
    let sid = 9420;
    let run = |sql: &str| e.execute_as_user(sql, sid, "esuyo");
    // Before any nextval: both undefined.
    assert!(matches!(
        run("SELECT currval('ev_id_seq')").unwrap_err(),
        Error::SeqUndefined(_)
    ));
    assert!(matches!(
        run("SELECT lastval()").unwrap_err(),
        Error::LastvalUndefined
    ));
    let r = run("SELECT nextval('ev_id_seq')").unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("1"));
    assert_eq!(
        rows_text(&run("SELECT currval('ev_id_seq')").unwrap())[0][0].as_deref(),
        Some("1")
    );
    assert_eq!(
        rows_text(&run("SELECT lastval()").unwrap())[0][0].as_deref(),
        Some("1")
    );
    // DISCARD SEQUENCES clears the session state; values continue.
    run("DISCARD SEQUENCES").unwrap();
    assert!(matches!(
        run("SELECT currval('ev_id_seq')").unwrap_err(),
        Error::SeqUndefined(_)
    ));
    assert!(matches!(
        run("SELECT lastval()").unwrap_err(),
        Error::LastvalUndefined
    ));
    assert_eq!(
        rows_text(&run("SELECT nextval('ev_id_seq')").unwrap())[0][0].as_deref(),
        Some("2")
    );
    // DISCARD ALL clears it again.
    run("DISCARD ALL").unwrap();
    assert!(matches!(
        run("SELECT lastval()").unwrap_err(),
        Error::LastvalUndefined
    ));
    assert_eq!(
        rows_text(&run("SELECT nextval('ev_id_seq')").unwrap())[0][0].as_deref(),
        Some("3")
    );
}

/// Reconciliation of the frozen `is_superuser` GUC with the
/// identity reset paths: `DISCARD ALL` /
/// `SET SESSION AUTHORIZATION DEFAULT` /
/// `RESET SESSION AUTHORIZATION` restore the login user's frozen
/// capture (a mid-session `ALTER ROLE ... NOSUPERUSER` on another
/// connection must not move it), while explicitly naming the
/// login user recomputes. Transaction-boundary paths are covered
/// on the wire in pg_protocol. All expectations measured against
/// PostgreSQL 18.7.
#[test]
fn is_superuser_guc_reconciled_tx_and_resets() {
    let e = seeded();
    e.execute("CREATE ROLE boss LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE plain LOGIN NOSUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT plain TO boss").unwrap();
    let state = |sid: u64, user: &str| -> (String, String, String) {
        let r = e
            .execute_as_user(
                "SELECT current_user, session_user, current_setting('is_superuser')",
                sid,
                user,
            )
            .unwrap();
        let rows = rows_text(&r);
        (
            rows[0][0].clone().unwrap(),
            rows[0][1].clone().unwrap(),
            rows[0][2].clone().unwrap(),
        )
    };
    let alter_boss = |sup: bool| {
        e.execute(&format!(
            "ALTER ROLE boss {}",
            if sup { "SUPERUSER" } else { "NOSUPERUSER" }
        ))
        .unwrap();
    };
    let run = |sid: u64, user: &str, sql: &str| {
        e.execute_as_user(sql, sid, user).unwrap();
    };

    // DISCARD ALL restores the login capture after SET ROLE, even
    // when the login user was ALTERed to NOSUPERUSER meanwhile;
    // a later RESET ROLE restores that same capture.
    run(9412, "boss", "SET ROLE plain");
    alter_boss(false);
    assert_eq!(
        state(9412, "boss"),
        ("plain".into(), "boss".into(), "off".into())
    );
    run(9412, "boss", "DISCARD ALL");
    assert_eq!(
        state(9412, "boss"),
        ("boss".into(), "boss".into(), "on".into())
    );
    run(9412, "boss", "SET ROLE plain");
    run(9412, "boss", "RESET ROLE");
    assert_eq!(
        state(9412, "boss"),
        ("boss".into(), "boss".into(), "on".into())
    );
    alter_boss(true);

    // DISCARD ALL after SET SESSION AUTHORIZATION likewise.
    run(9413, "boss", "SET SESSION AUTHORIZATION plain");
    alter_boss(false);
    run(9413, "plain", "DISCARD ALL");
    assert_eq!(
        state(9413, "boss"),
        ("boss".into(), "boss".into(), "on".into())
    );
    alter_boss(true);
    run(9413, "boss", "SET ROLE plain");
    run(9413, "boss", "RESET ROLE");
    assert_eq!(
        state(9413, "boss"),
        ("boss".into(), "boss".into(), "on".into())
    );

    // SET SESSION AUTHORIZATION DEFAULT restores the frozen login
    // capture (no recomputation), as does RESET SESSION
    // AUTHORIZATION.
    run(9414, "boss", "SET SESSION AUTHORIZATION plain");
    alter_boss(false);
    run(9414, "plain", "SET SESSION AUTHORIZATION DEFAULT");
    assert_eq!(
        state(9414, "boss"),
        ("boss".into(), "boss".into(), "on".into())
    );
    alter_boss(true);
    run(9415, "boss", "SET SESSION AUTHORIZATION plain");
    alter_boss(false);
    run(9415, "plain", "RESET SESSION AUTHORIZATION");
    assert_eq!(
        state(9415, "boss"),
        ("boss".into(), "boss".into(), "on".into())
    );
    alter_boss(true);

    // Explicitly naming the login user DOES recompute.
    run(9416, "boss", "SET SESSION AUTHORIZATION plain");
    alter_boss(false);
    run(9416, "plain", "SET SESSION AUTHORIZATION boss");
    assert_eq!(
        state(9416, "boss"),
        ("boss".into(), "boss".into(), "off".into())
    );
    alter_boss(true);

    // RESET ALL leaves role and GUC alone on the wire (covered
    // in pg_protocol); here SET ROLE NONE after an ALTER restores
    // the session capture like RESET ROLE does.
    run(9425, "boss", "SET ROLE plain");
    alter_boss(false);
    run(9425, "boss", "SET ROLE NONE");
    assert_eq!(
        state(9425, "boss"),
        ("boss".into(), "boss".into(), "on".into())
    );
    alter_boss(true);
}

#[test]
fn catalog_views_have_real_rows() {
    let e = seeded();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO alice").unwrap();
    let r = e
        .execute("SELECT rolname, rolsuper, rolcanlogin FROM pg_roles ORDER BY rolname")
        .unwrap();
    let rows = rows_text(&r);
    let names: Vec<&str> = rows.iter().filter_map(|r| r[0].as_deref()).collect();
    assert!(names.contains(&"alice"), "pg_roles: {rows:?}");
    assert!(names.contains(&"esuyo"), "pg_roles bootstrap row: {rows:?}");
    // S5: pg_authid (verifier material) is superuser-only - a plain
    // role gets 42501, PostgreSQL-style. pg_roles stays readable with
    // the verifier masked to "********" (PostgreSQL parity, N6).
    let err = e
        .execute_as_user(
            "SELECT count(*) FROM pg_authid WHERE rolpassword IS NOT NULL",
            9501,
            "alice",
        )
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    let r = e
        .execute_as_user(
            "SELECT rolpassword FROM pg_roles WHERE rolname = 'alice'",
            9501,
            "alice",
        )
        .unwrap();
    let rows = rows_text(&r);
    assert_eq!(
        rows[0][0].as_deref(),
        Some("********"),
        "pg_roles masked: {rows:?}"
    );
    // superusers can read pg_authid
    let r = e
        .execute("SELECT count(*) FROM pg_authid WHERE rolpassword IS NOT NULL")
        .unwrap();
    let rows = rows_text(&r);
    assert_eq!(
        rows[0][0].as_deref(),
        Some("1"),
        "superuser pg_authid: {rows:?}"
    );
    // privilege introspection functions agree with the catalog
    let r = e
        .execute_as_user("SELECT has_table_privilege('t', 'SELECT')", 9501, "alice")
        .unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("t"));
    let r = e
        .execute_as_user("SELECT has_table_privilege('t', 'DELETE')", 9501, "alice")
        .unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("f"));
    let r = e
        .execute_as_user("SELECT pg_has_role('alice')", 9501, "alice")
        .unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("t"));
    // grant views list the grant
    let r = e
        .execute("SELECT grantee, privilege_type FROM information_schema.table_privileges WHERE table_name = 't' AND grantee = 'alice'")
        .unwrap();
    let rows = rows_text(&r);
    assert!(
        rows.iter().any(|r| r[1].as_deref() == Some("SELECT")),
        "table_privileges: {rows:?}"
    );
    // t was created before roles existed: its implicit bootstrap
    // owner still gets owner rows in the grant views.
    let r = e
        .execute("SELECT privilege_type FROM information_schema.table_privileges WHERE table_name = 't' AND grantee = 'esuyo'")
        .unwrap();
    let rows = rows_text(&r);
    assert!(
        rows.iter().any(|r| r[0].as_deref() == Some("SELECT")),
        "owner rows: {rows:?}"
    );
    // pg_class.relacl carries aclitem text (psql \dp / \z): owner
    // element first, then explicit grants.
    let r = e
        .execute("SELECT relacl FROM pg_class WHERE relname = 't'")
        .unwrap();
    let acl = rows_text(&r)[0][0].clone().unwrap_or_default();
    assert!(acl.contains("esuyo=arwdDxt/esuyo"), "relacl: {acl}");
    assert!(acl.contains("alice=r/esuyo"), "relacl: {acl}");
    // pg_attribute.attacl carries column grants (psql \dp column
    // privileges).
    e.execute("CREATE ROLE colr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (a) ON t TO colr").unwrap();
    let r = e
        .execute("SELECT a.attacl FROM pg_attribute a, pg_class c WHERE a.attrelid = c.oid AND c.relname = 't' AND a.attname = 'a'")
        .unwrap();
    let attacl = rows_text(&r)[0][0].clone().unwrap_or_default();
    assert!(attacl.contains("colr=r/esuyo"), "attacl: {attacl}");
}

/// A restricted role must see only
/// its granted tables in `information_schema.tables` /
/// `information_schema.columns`, matching PG, while `pg_class` /
/// `pg_attribute` stay world-readable there too. Before the fix the
/// restricted role saw the ungranted table `secret_t` (and its
/// `secret_col` column) in both information_schema views.
#[test]
fn information_schema_filtered_for_restricted_role() {
    let e = seeded();
    e.execute("CREATE TABLE secret_t (id LONG, secret_col TEXT)")
        .unwrap();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO alice").unwrap();

    // restricted role: granted table visible, ungranted hidden
    let r = e
        .execute_as_user(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name",
            9701,
            "alice",
        )
        .unwrap();
    let names: Vec<Option<String>> = rows_text(&r)
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    assert!(
        names.iter().any(|n| n.as_deref() == Some("t")),
        "granted table t visible: {names:?}"
    );
    assert!(
        !names.iter().any(|n| n.as_deref() == Some("secret_t")),
        "ungranted table secret_t must be hidden: {names:?}"
    );

    let r = e
        .execute_as_user(
            "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'public' ORDER BY table_name, ordinal_position",
            9701,
            "alice",
        )
        .unwrap();
    let rows = rows_text(&r);
    assert!(
        rows.iter().any(|row| row[0].as_deref() == Some("t")),
        "granted columns visible: {rows:?}"
    );
    assert!(
        !rows.iter().any(|row| row[0].as_deref() == Some("secret_t")),
        "ungranted columns must be hidden: {rows:?}"
    );

    // pg_class / pg_attribute remain world-readable, as in PostgreSQL
    let r = e
        .execute_as_user(
            "SELECT relname FROM pg_class WHERE relname = 'secret_t'",
            9701,
            "alice",
        )
        .unwrap();
    let rows = rows_text(&r);
    assert_eq!(
        rows[0][0].as_deref(),
        Some("secret_t"),
        "pg_class stays readable: {rows:?}"
    );

    // the bootstrap superuser still sees everything
    let r = e
        .execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name")
        .unwrap();
    let names: Vec<Option<String>> = rows_text(&r)
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    assert!(
        names.iter().any(|n| n.as_deref() == Some("secret_t")),
        "superuser sees secret_t: {names:?}"
    );
}

#[test]
fn persistence_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = Engine::open(dir.path()).unwrap();
        e.execute("CREATE TABLE t (a LONG)").unwrap();
        e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
            .unwrap();
        e.execute("GRANT SELECT ON t TO alice").unwrap();
    }
    let e = Engine::open(dir.path()).unwrap();
    assert!(e.role_can_login("alice"), "role survived restart");
    e.execute_as_user("SELECT a FROM t", 9601, "alice").unwrap();
    let err = e
        .execute_as_user("INSERT INTO t VALUES (1)", 9601, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // the .roles file exists (snapshot/backup trees carry it too)
    assert!(dir.path().join(".roles").exists());
}

#[test]
fn connection_limit() {
    let e = seeded();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd' CONNECTION LIMIT 1")
        .unwrap();
    e.register_role_session(9701, "alice");
    assert!(e.role_connection_limit_reached("alice"));
    e.clear_role_session(9701);
    assert!(!e.role_connection_limit_reached("alice"));
}

// ---------------------------------------------------------------------
// Wire auth per role
// ---------------------------------------------------------------------

fn pg_config(auth: AuthMode) -> PgConfig {
    PgConfig {
        listen: "127.0.0.1:0".parse().expect("loopback"),
        user: "esuyo".to_string(),
        password: Some("bootpw".to_string()),
        auth,
        max_connections: 50,
        idle_timeout_secs: 0,
        statement_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        log_queries: false,
        replication: None,
        copy_chunk_rows: 100_000,
        result_memory_limit_bytes: 0,
        ..PgConfig::default()
    }
}

async fn connect_as(
    addr: SocketAddr,
    user: &str,
    password: &str,
) -> Result<Client, tokio_postgres::Error> {
    let (client, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user={user} password={password} dbname=esuyo",
            addr.port()
        ),
        NoTls,
    )
    .await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_auth_per_role() {
    for auth in [AuthMode::Scram, AuthMode::Md5, AuthMode::Cleartext] {
        let engine = Arc::new(seeded());
        engine
            .execute("CREATE ROLE alice LOGIN PASSWORD 'Alice!Passw0rd1'")
            .unwrap();
        engine.execute("GRANT SELECT ON t TO alice").unwrap();
        let server: ServerHandle = pg_start(engine.clone(), pg_config(auth))
            .await
            .expect("pg start");
        let addr = server.local_addr();

        // alice logs in with her own password and is enforced
        let alice = connect_as(addr, "alice", "Alice!Passw0rd1")
            .await
            .unwrap_or_else(|e| panic!("{auth:?} alice login: {e}"));
        let rows = alice
            .query("SELECT a FROM t ORDER BY a", &[])
            .await
            .expect("alice select");
        assert_eq!(rows.len(), 2, "{auth:?}");
        let err = alice
            .simple_query("INSERT INTO t VALUES (9, 'z', 9.5)")
            .await
            .unwrap_err();
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("42501"),
            "{auth:?} insert must be denied: {err}"
        );
        drop(alice);

        // wrong password for an existing role
        let err = connect_as(addr, "alice", "wrongpw").await.unwrap_err();
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("28P01"),
            "{auth:?}: {err}"
        );
        // unknown role: identical failure (no existence leak)
        let err2 = connect_as(addr, "nosuchrole", "wrongpw").await.unwrap_err();
        assert_eq!(
            err2.code().map(|c| c.code()),
            Some("28P01"),
            "{auth:?}: {err2}"
        );
        // bootstrap superuser still works exactly as before roles
        let boot = connect_as(addr, "esuyo", "bootpw")
            .await
            .unwrap_or_else(|e| panic!("{auth:?} bootstrap login: {e}"));
        boot.simple_query("INSERT INTO t VALUES (9, 'z', 9.5)")
            .await
            .expect("bootstrap insert");
        drop(boot);
        drop(server);
    }
}

/// R9-1: a non-password ALTER ROLE on the virtual bootstrap
/// superuser materialises its catalog row; the row must carry the
/// configured bootstrap credential so the configured password keeps
/// working (PostgreSQL parity), in every password auth mode. The
/// configured password here is deliberately weak (`bootpw`): the
/// password policy must NOT be applied to it at materialisation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_alter_bootstrap_keeps_configured_password() {
    for auth in [AuthMode::Scram, AuthMode::Md5, AuthMode::Cleartext] {
        let engine = Arc::new(seeded());
        let server: ServerHandle = pg_start(engine.clone(), pg_config(auth))
            .await
            .expect("pg start");
        let addr = server.local_addr();

        // login with the configured password BEFORE any ALTER
        let boot = connect_as(addr, "esuyo", "bootpw")
            .await
            .unwrap_or_else(|e| panic!("{auth:?} bootstrap login before ALTER: {e}"));
        boot.simple_query("SELECT 1")
            .await
            .expect("bootstrap select");
        // materialising ALTERs, each done by the bootstrap itself
        for sql in [
            "ALTER ROLE esuyo CONNECTION LIMIT 7",
            "ALTER ROLE esuyo VALID UNTIL 'infinity'",
            "ALTER ROLE esuyo SET statement_timeout = '1s'",
        ] {
            boot.simple_query(sql)
                .await
                .unwrap_or_else(|e| panic!("{auth:?} {sql}: {e}"));
        }
        drop(boot);

        // AFTER materialisation the configured password must still
        // work (pre-fix this failed with 28P01: empty verifier).
        let boot = connect_as(addr, "esuyo", "bootpw")
            .await
            .unwrap_or_else(|e| panic!("{auth:?} bootstrap login after ALTERs: {e}"));
        boot.simple_query("SELECT 1")
            .await
            .expect("bootstrap select after ALTERs");
        boot.simple_query("INSERT INTO t VALUES (9, 'z', 9.5)")
            .await
            .expect("bootstrap still superuser/writer after ALTERs");
        drop(boot);

        // edge: a wrong password is still refused after materialisation
        let err = connect_as(addr, "esuyo", "wrongpw").await.unwrap_err();
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("28P01"),
            "{auth:?}: {err}"
        );
        drop(server);
    }
}

/// R9-1 engine level: once the wire server has recorded the
/// configured bootstrap verifiers, the synthesized virtual row and
/// the row materialised by a non-password ALTER both carry them.
#[test]
fn r9_materialized_bootstrap_carries_configured_verifier() {
    let e = seeded();
    let (verifier, md5_hex) = esuyo_tsdb::sql::roles::make_verifiers("bootpw", "esuyo").unwrap();
    e.set_bootstrap_verifier(verifier, md5_hex);
    // virtual row already carries the configured credential
    assert!(
        e.verify_role_cleartext("esuyo", b"bootpw"),
        "virtual bootstrap row must verify the configured password"
    );
    e.execute("ALTER ROLE esuyo CONNECTION LIMIT 7").unwrap();
    assert!(
        e.verify_role_cleartext("esuyo", b"bootpw"),
        "materialised bootstrap row must keep the configured password"
    );
    assert!(!e.verify_role_cleartext("esuyo", b"wrongpw"));
    let def = e.role_def("esuyo").unwrap();
    assert!(def.verifier.is_some() && def.md5_hex.is_some(), "{def:?}");
    assert_eq!(def.connlimit, 7);
    // an explicit PASSWORD change still replaces the credential
    e.execute("ALTER ROLE esuyo PASSWORD 'Newboot!Passw0rd1'")
        .unwrap();
    assert!(!e.verify_role_cleartext("esuyo", b"bootpw"));
    assert!(e.verify_role_cleartext("esuyo", b"Newboot!Passw0rd1"));
}

/// R9 speed fix regression: the role-statement classifier now scans
/// only the first two words (no full lex), so comment-prefixed role
/// DDL must still dispatch, and a long literal VALUES statement must
/// still insert (and not be mistaken for role DDL).
#[test]
fn r9_role_prefix_scan_handles_comments_and_long_values() {
    let e = seeded();
    e.execute("-- leading comment\nCREATE ROLE r9c LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("/* block */ ALTER ROLE r9c CONNECTION LIMIT 3")
        .unwrap();
    assert_eq!(e.role_def("r9c").unwrap().connlimit, 3);
    // long multi-row VALUES (thousands of literal tokens) inserts fine
    let mut vals = String::from("INSERT INTO t VALUES ");
    for i in 0..2000 {
        if i > 0 {
            vals.push(',');
        }
        vals.push_str(&format!("({i}, 'x', 1.5)"));
    }
    e.execute(&vals).unwrap();
    // comment-prefixed non-role statement still executes normally
    e.execute("-- hi\nSELECT a FROM t").unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_trust_requires_login_role() {
    let engine = Arc::new(seeded());
    engine
        .execute("CREATE ROLE reader LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    engine.execute("CREATE ROLE group1 NOLOGIN").unwrap();
    engine.execute("GRANT SELECT ON t TO reader").unwrap();
    let server: ServerHandle = pg_start(engine.clone(), pg_config(AuthMode::Trust))
        .await
        .expect("pg start");
    let addr = server.local_addr();
    // trust still requires an existing LOGIN role once roles exist
    let reader = connect_as(addr, "reader", "anything")
        .await
        .expect("reader trust login");
    reader
        .query("SELECT a FROM t ORDER BY a", &[])
        .await
        .expect("reader select");
    drop(reader);
    for user in ["group1", "nosuchrole"] {
        let err = connect_as(addr, user, "anything").await.unwrap_err();
        assert_eq!(err.code().map(|c| c.code()), Some("28000"), "{user}: {err}");
    }
    drop(server);
}

// ---------------------------------------------------------------------
// Replication: role catalog follows WAL kind 33 to a replica
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replication_carries_role_catalog() {
    use esuyo_tsdb::repl::net::{start_node, NodeConfig};
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{AckMode, EngineOptions, ReplConfig, ReplState};

    let secret = b"roles-test-secret".to_vec();
    let mk_engine = |role: Role, name: &str| {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let rcfg = ReplConfig {
            node_id: name.to_string(),
            initial_role: Some(role),
            wal_segment_bytes: 1 << 20,
            ack_mode: AckMode::Local,
            ack_timeout_ms: 400,
            ..Default::default()
        };
        let state = ReplState::new(root.clone(), rcfg).expect("state");
        let _ = state.set_role(role);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        };
        let engine = Engine::open_with_options(&root, opts).expect("engine");
        (dir, Arc::new(engine), state)
    };

    let (_d1, leader, lstate) = mk_engine(Role::Leader, "leader");
    let (_d2, replica, rstate) = mk_engine(Role::Replica, "replica");

    let leader_node = start_node(
        Arc::clone(&leader),
        Arc::clone(&lstate),
        NodeConfig {
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: None,
            allow_insecure_loopback: false,
        },
    )
    .await
    .expect("leader node");
    let leader_repl = leader_node
        .repl_addr()
        .expect("leader repl addr")
        .to_string();
    rstate
        .set_leader_addr(Some(leader_repl.clone()))
        .expect("replica leader addr");
    let _replica_node = start_node(
        Arc::clone(&replica),
        Arc::clone(&rstate),
        NodeConfig {
            secret: Some(secret),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: Some(leader_repl),
            allow_insecure_loopback: false,
        },
    )
    .await
    .expect("replica node");

    leader.execute("CREATE TABLE t (a LONG)").unwrap();
    leader
        .execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    leader.execute("GRANT SELECT ON t TO alice").unwrap();
    let seq = lstate.last_write_seq();
    assert!(
        rstate.wait_for_seq(seq, Duration::from_secs(20)),
        "replica did not apply role catalog records"
    );
    assert!(
        replica.role_can_login("alice"),
        "role catalog replicated to replica"
    );
    replica
        .execute_as_user("SELECT a FROM t", 9801, "alice")
        .unwrap();
    let err = replica
        .execute_as_user("INSERT INTO t VALUES (1)", 9801, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");

    // Objects created by alice after roles exist carry their owner
    // to the replica in the same atomic batch (kind 33 piggyback).
    leader
        .execute("GRANT CREATE ON SCHEMA public TO alice")
        .unwrap();
    leader
        .execute_as_user("CREATE VIEW v1 AS SELECT a FROM t", 9802, "alice")
        .unwrap();
    leader
        .execute_as_user(
            "CREATE FUNCTION f1(x LONG) RETURNS LONG AS $$ SELECT x + 1 $$",
            9802,
            "alice",
        )
        .unwrap();
    let seq2 = lstate.last_write_seq();
    assert!(
        rstate.wait_for_seq(seq2, Duration::from_secs(20)),
        "replica did not apply view/function owner records"
    );
    assert_eq!(replica.object_owner("v1"), "alice");
    assert_eq!(replica.object_owner("func:f1"), "alice");
    replica
        .execute_as_user("SELECT f1(1)", 9801, "alice")
        .unwrap();
}

// ---------------------------------------------------------------------
// Gateway smoke: role auth terminated at the gateway, identity
// applied via SET SESSION AUTHORIZATION, read-only refused locally.
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gateway_role_smoke() {
    use esuyo_tsdb::gateway::{start as gw_start, GatewayConfig, NodeSpec};
    use esuyo_tsdb::repl::net::{start_node, NodeConfig};
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{AckMode, EngineOptions, ReplConfig, ReplState};

    let secret = b"roles-gw-secret".to_vec();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        wal_segment_bytes: 1 << 20,
        ack_mode: AckMode::Local,
        ack_timeout_ms: 400,
        ..Default::default()
    };
    let state = Arc::new(ReplState::new(root.clone(), rcfg).expect("state"));
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Arc::new(Engine::open_with_options(&root, opts).expect("engine"));
    engine.execute("CREATE TABLE t (a LONG)").unwrap();
    engine.execute("INSERT INTO t VALUES (1)").unwrap();
    engine
        .execute("CREATE ROLE reader LOGIN PASSWORD 'Reader!Passw0rd1'")
        .unwrap();
    engine.execute("GRANT SELECT ON t TO reader").unwrap();
    engine
        .execute("CREATE ROLE writer LOGIN PASSWORD 'Writer!Passw0rd1'")
        .unwrap();
    engine
        .execute("GRANT SELECT, INSERT ON t TO writer")
        .unwrap();

    let node = start_node(
        Arc::clone(&engine),
        Arc::clone(&state),
        NodeConfig {
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: None,
            allow_insecure_loopback: false,
        },
    )
    .await
    .expect("leader node");
    let repl_addr = node.repl_addr().expect("repl addr");

    // Backend PG: trust (gateway connects as backend_user esuyo).
    let pg_cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("loopback"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        max_connections: 50,
        idle_timeout_secs: 0,
        statement_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        log_queries: false,
        replication: Some(Arc::clone(&state)),
        copy_chunk_rows: 100_000,
        result_memory_limit_bytes: 0,
        ..Default::default()
    };
    let pg = pg_start(Arc::clone(&engine), pg_cfg)
        .await
        .expect("pg start");
    let pg_addr = pg.local_addr();

    let gw_cfg = GatewayConfig {
        listen: "127.0.0.1:0".parse().expect("loopback"),
        user: "esuyo".to_string(),
        password: Some("gwbootpw".to_string()),
        auth: AuthMode::Cleartext,
        nodes: vec![NodeSpec { pg_addr, repl_addr }],
        cluster_secret: Some(secret),
        backend_user: "esuyo".to_string(),
        backend_password: None,
        backend_auth: AuthMode::Trust,
        max_lag_records: 1000,
        max_lag_ms: 0,
        poll_interval_ms: 100,
        wait_for_seq_timeout_ms: 600,
        max_connections: 50,
        idle_timeout_secs: 0,
        log_routing: false,
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
    };
    let gw = gw_start(gw_cfg).await.expect("gateway start");
    let gw_addr = gw.local_addr();

    // read-only role: SELECT works, INSERT refused (42501) at gateway
    let reader = connect_as(gw_addr, "reader", "Reader!Passw0rd1")
        .await
        .expect("reader login");
    let rows = reader
        .query("SELECT a FROM t", &[])
        .await
        .expect("reader select");
    assert_eq!(rows.len(), 1);
    let err = reader
        .simple_query("INSERT INTO t VALUES (2)")
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("42501"), "{err}");
    // R8-3: a read-only role may COPY ... TO STDOUT through the
    // gateway (export is a read), while COPY ... FROM stays refused.
    {
        use futures::StreamExt;
        let mut stream = Box::pin(
            reader
                .copy_out("COPY t TO STDOUT")
                .await
                .expect("reader COPY TO via gateway"),
        );
        let mut out = String::new();
        while let Some(item) = stream.next().await {
            out.push_str(&String::from_utf8_lossy(&item.expect("copy chunk")));
        }
        assert!(out.contains('1'), "{out}");
    }
    drop(reader);
    {
        let denied = connect_as(gw_addr, "reader", "Reader!Passw0rd1")
            .await
            .expect("reader login");
        // The gateway refuses COPY FROM for a read-only role as soon
        // as the statement is parsed (42501, read-only at gateway).
        let err = denied
            .prepare("COPY t FROM STDIN")
            .await
            .expect_err("read-only COPY FROM refused at the gateway");
        assert_eq!(err.code().map(|c| c.code()), Some("42501"), "{err}");
        drop(denied);
    }

    // writer role: INSERT works through the gateway
    let writer = connect_as(gw_addr, "writer", "Writer!Passw0rd1")
        .await
        .expect("writer login");
    writer
        .simple_query("INSERT INTO t VALUES (3)")
        .await
        .expect("writer insert");
    let rows = writer
        .query("SELECT a FROM t ORDER BY a", &[])
        .await
        .expect("writer select");
    assert_eq!(rows.len(), 2);
    drop(writer);

    // wrong password for a catalog role fails like an unknown role
    let err = connect_as(gw_addr, "reader", "badpw").await.unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("28P01"), "{err}");
    let err = connect_as(gw_addr, "ghosty", "badpw").await.unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("28P01"), "{err}");

    // Forged identity changes from the client must not escalate:
    // SET SESSION AUTHORIZATION to a writer (or the bootstrap
    // superuser) is refused and the session stays `reader`.
    let reader = connect_as(gw_addr, "reader", "Reader!Passw0rd1")
        .await
        .expect("reader login again");
    for forged in [
        "SET SESSION AUTHORIZATION writer",
        "SET SESSION AUTHORIZATION esuyo",
    ] {
        let err = reader.simple_query(forged).await.unwrap_err();
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("42501"),
            "{forged}: {err}"
        );
    }
    let err = reader
        .simple_query("INSERT INTO t VALUES (9)")
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("42501"), "{err}");
    drop(reader);

    // Username injection attempts (quotes / unicode / very long /
    // embedded NUL) must all fail closed at login, never matching a
    // real role or corrupting the verifier lookup query.
    for evil in [
        "reader' OR '1'='1".to_string(),
        "reader\"x".to_string(),
        "réader".to_string(),
        "a".repeat(300),
        "reader\u{0}evil".to_string(),
    ] {
        let mut cfg = tokio_postgres::Config::new();
        cfg.host("127.0.0.1")
            .port(gw_addr.port())
            .user(&evil)
            .password("Reader!Passw0rd1")
            .dbname("esuyo");
        let res = cfg.connect(NoTls).await;
        assert!(res.is_err(), "injected username {evil:?} must not log in");
        if evil.starts_with("reader'") {
            let err = res.err().unwrap();
            assert_eq!(err.code().map(|c| c.code()), Some("28P01"), "{err}");
        }
    }

    // R9-1 via the gateway: a non-password ALTER ROLE on the
    // bootstrap must not strand the configured gateway password.
    // (The backend here is Trust, so ServerInner did not record the
    // verifier; record the gateway-configured one explicitly, as a
    // SCRAM PG start does for its configured password.)
    let (boot_verifier, boot_md5) =
        esuyo_tsdb::sql::roles::make_verifiers("gwbootpw", "esuyo").unwrap();
    engine.set_bootstrap_verifier(boot_verifier, boot_md5);
    let boot = connect_as(gw_addr, "esuyo", "gwbootpw")
        .await
        .expect("gateway bootstrap login before ALTER");
    for sql in [
        "ALTER ROLE esuyo CONNECTION LIMIT 7",
        "ALTER ROLE esuyo VALID UNTIL 'infinity'",
        "ALTER ROLE esuyo SET statement_timeout = '1s'",
    ] {
        boot.simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("gateway {sql}: {e}"));
    }
    drop(boot);
    assert!(
        engine.verify_role_cleartext("esuyo", b"gwbootpw"),
        "materialised bootstrap row must keep the configured password"
    );
    let boot = connect_as(gw_addr, "esuyo", "gwbootpw")
        .await
        .expect("gateway bootstrap login after ALTERs");
    boot.simple_query("SELECT 1")
        .await
        .expect("gateway bootstrap select after ALTERs");
    drop(boot);

    drop(gw);
    drop(pg);
}

/// Roles7 merge (gateway, security-critical): catalog-role failures
/// at the gateway go through main's login throttle exactly like
/// configured-user failures, and unknown/NOLOGIN/wrong-password/
/// SCRAM-name-mismatch failures are indistinguishable (same 28P01
/// template, full exchange, no early refusal). No early return may
/// skip the throttle for catalog roles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gateway_catalog_failures_throttled_and_indistinguishable() {
    use std::time::{Duration, Instant};

    use esuyo_tsdb::gateway::{start as gw_start, GatewayConfig, NodeSpec};
    use esuyo_tsdb::repl::net::{start_node, NodeConfig};
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{AckMode, EngineOptions, ReplConfig, ReplState};

    let secret = b"roles-gw7-secret".to_vec();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        wal_segment_bytes: 1 << 20,
        ack_mode: AckMode::Local,
        ack_timeout_ms: 400,
        ..Default::default()
    };
    let state = Arc::new(ReplState::new(root.clone(), rcfg).expect("state"));
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Arc::new(Engine::open_with_options(&root, opts).expect("engine"));
    engine.execute("CREATE TABLE t (a LONG)").unwrap();
    engine.execute("INSERT INTO t VALUES (1)").unwrap();
    engine
        .execute("CREATE ROLE reader LOGIN PASSWORD 'Reader!Passw0rd1'")
        .unwrap();
    engine.execute("GRANT SELECT ON t TO reader").unwrap();
    engine.execute("CREATE ROLE nologr NOLOGIN").unwrap();

    let node = start_node(
        Arc::clone(&engine),
        Arc::clone(&state),
        NodeConfig {
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: None,
            allow_insecure_loopback: false,
        },
    )
    .await
    .expect("leader node");
    let repl_addr = node.repl_addr().expect("repl addr");
    let pg_cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("loopback"),
        user: "esuyo".to_string(),
        password: None,
        auth: AuthMode::Trust,
        max_connections: 50,
        idle_timeout_secs: 0,
        statement_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        log_queries: false,
        replication: Some(Arc::clone(&state)),
        copy_chunk_rows: 100_000,
        result_memory_limit_bytes: 0,
        ..Default::default()
    };
    let pg = pg_start(Arc::clone(&engine), pg_cfg)
        .await
        .expect("pg start");
    let pg_addr = pg.local_addr();
    let mk_gw = |auth: AuthMode| GatewayConfig {
        listen: "127.0.0.1:0".parse().expect("loopback"),
        user: "esuyo".to_string(),
        password: Some("gwbootpw".to_string()),
        auth,
        nodes: vec![NodeSpec { pg_addr, repl_addr }],
        cluster_secret: Some(secret.clone()),
        backend_user: "esuyo".to_string(),
        backend_password: None,
        backend_auth: AuthMode::Trust,
        max_lag_records: 1000,
        max_lag_ms: 0,
        poll_interval_ms: 100,
        wait_for_seq_timeout_ms: 600,
        max_connections: 50,
        idle_timeout_secs: 0,
        log_routing: false,
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
    };
    let gw = gw_start(mk_gw(AuthMode::Cleartext))
        .await
        .expect("gateway start");
    let gw_addr = gw.local_addr();

    let fail_msg = |err: &tokio_postgres::Error| {
        let db = err.as_db_error().expect("db error");
        assert_eq!(db.code().code(), "28P01", "{db:?}");
        db.message().to_string()
    };
    // Five wrong-password failures for the catalog role. Their
    // absolute times are NOT asserted: under suite load a login that
    // carries no throttle delay can still take arbitrarily long
    // wall-clock (descheduling), so a fixed millisecond bound here
    // flakes without proving anything about the throttle. The
    // contract is relative instead: the throttled sixth attempt must
    // exceed the pre-throttle median by half the throttle base delay
    // (1 s; see auth_throttle defaults), and the pre-throttle
    // attempts are recorded only to form that baseline.
    let mut reader_msg = String::new();
    let mut pre_throttle: Vec<Duration> = Vec::new();
    for _i in 0..5 {
        let t0 = Instant::now();
        let err = connect_as(gw_addr, "reader", "wrongpw").await.unwrap_err();
        reader_msg = fail_msg(&err);
        pre_throttle.push(t0.elapsed());
    }
    let mut sorted = pre_throttle.clone();
    sorted.sort();
    let median_pre = sorted[sorted.len() / 2];
    // ...and the sixth is throttled: catalog failures are counted.
    let t0 = Instant::now();
    let err = connect_as(gw_addr, "reader", "wrongpw").await.unwrap_err();
    assert_eq!(fail_msg(&err), reader_msg);
    let throttled_elapsed = t0.elapsed();
    assert!(
        throttled_elapsed >= Duration::from_millis(500),
        "6th catalog-role failure must be throttled, took {:?} (pre-throttle runs {pre_throttle:?})",
        throttled_elapsed
    );
    assert!(
        throttled_elapsed >= median_pre + Duration::from_millis(500),
        "6th failure must be delayed past the pre-throttle baseline: \
         throttled {:?}, pre-throttle median {:?}, runs {pre_throttle:?}",
        throttled_elapsed,
        median_pre
    );
    // Unknown and NOLOGIN roles: identical 28P01 template (only the
    // username substitution differs) — no existence leak, no 28000.
    for user in ["ghosty", "nologr"] {
        let err = connect_as(gw_addr, user, "wrongpw").await.unwrap_err();
        let msg = fail_msg(&err);
        assert_eq!(
            msg.replace(user, "reader"),
            reader_msg,
            "{user} must be indistinguishable from a wrong password"
        );
    }
    // A correct catalog login is never delayed by the failures: it
    // must stay faster than the throttled failure above (which
    // carries the throttle sleep). Same relative form as the
    // throttle contract — an absolute millisecond bound would flake
    // under load; the generous hang sanity bound (median + 5 s)
    // keeps a genuinely stuck login failing.
    let t0 = Instant::now();
    let client = connect_as(gw_addr, "reader", "Reader!Passw0rd1")
        .await
        .expect("correct reader login after failures");
    let correct_elapsed = t0.elapsed();
    assert!(
        correct_elapsed < throttled_elapsed,
        "correct login must not pay the throttle delay: correct {:?} vs throttled {:?} (pre-throttle median {:?})",
        correct_elapsed,
        throttled_elapsed,
        median_pre
    );
    assert!(
        correct_elapsed < median_pre + Duration::from_secs(5),
        "correct login appears stuck: {:?} (pre-throttle median {:?})",
        correct_elapsed,
        median_pre
    );
    drop(client);
    gw.shutdown().await;

    // SCRAM gateway: catalog wrong password, unknown role and a
    // mismatched SCRAM client-first username all end in throttled
    // 28P01 after the full exchange — never an early 28000.
    let gw2 = gw_start(mk_gw(AuthMode::Scram))
        .await
        .expect("scram gateway start");
    let gw2_addr = gw2.local_addr();
    let err = connect_as(gw2_addr, "reader", "wrongpw").await.unwrap_err();
    assert_eq!(fail_msg(&err), reader_msg);
    let err = connect_as(gw2_addr, "ghosty", "wrongpw").await.unwrap_err();
    assert_eq!(fail_msg(&err).replace("ghosty", "reader"), reader_msg);
    // Raw mismatch: startup user=reader, SCRAM username=attacker.
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = tokio::net::TcpStream::connect(gw2_addr)
            .await
            .expect("connect");
        let mut payload = Vec::new();
        payload.extend_from_slice(&196608i32.to_be_bytes());
        payload.extend_from_slice(b"reader\0");
        payload.extend_from_slice(b"database\0esuyo\0\0");
        let mut pkt = Vec::new();
        pkt.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        pkt.extend_from_slice(&payload);
        stream.write_all(&pkt).await.expect("startup");
        async fn read_msg(stream: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
            let mut head = [0u8; 5];
            tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut head))
                .await
                .expect("read timeout")
                .expect("read head");
            let len = i32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            stream.read_exact(&mut body).await.expect("read body");
            (head[0], body)
        }
        let (ty, body) = read_msg(&mut stream).await;
        assert_eq!(ty, b'R');
        assert_eq!(i32::from_be_bytes(body[0..4].try_into().unwrap()), 10);
        let client_first = "n,,n=attacker,r=rawnonce123456";
        let mut msg = vec![b'p'];
        let mut inner = Vec::new();
        inner.extend_from_slice(b"SCRAM-SHA-256\0");
        inner.extend_from_slice(&(client_first.len() as i32).to_be_bytes());
        inner.extend_from_slice(client_first.as_bytes());
        msg.extend_from_slice(&((inner.len() + 4) as i32).to_be_bytes());
        msg.extend_from_slice(&inner);
        stream.write_all(&msg).await.expect("sasl initial");
        let (ty, body) = read_msg(&mut stream).await;
        assert_eq!(ty, b'R', "mismatch must still get SASLContinue");
        assert_eq!(i32::from_be_bytes(body[0..4].try_into().unwrap()), 11);
        let server_first = String::from_utf8_lossy(&body[4..]).to_string();
        let full_nonce = server_first
            .split(",s=")
            .next()
            .and_then(|h| h.strip_prefix("r="))
            .unwrap_or("rawnonce123456")
            .to_string();
        let client_final = format!("c=biws,r={full_nonce},p={}", "A".repeat(44));
        let mut msg = vec![b'p'];
        msg.extend_from_slice(&((client_final.len() + 4) as i32).to_be_bytes());
        msg.extend_from_slice(client_final.as_bytes());
        stream.write_all(&msg).await.expect("sasl final");
        let (ty, body) = read_msg(&mut stream).await;
        assert_eq!(ty, b'E', "mismatch must fail as a wrong password");
        let text = String::from_utf8_lossy(&body).to_string();
        assert!(text.contains("28P01"), "mismatch must be 28P01: {text:?}");
        assert!(!text.contains("does not exist"), "{text:?}");
    }
    gw2.shutdown().await;
    drop(pg);
}

// ---------------------------------------------------------------------
// Regression tests for the roles security defects
// and Part 2 hardening checks.
// ---------------------------------------------------------------------

/// S1 sweep (engine side): an unprivileged role is refused 42501 on
/// every statement shape, not just plain SELECT/INSERT.
#[test]
fn unprivileged_statement_shapes_denied() {
    let e = seeded();
    e.execute("CREATE TABLE u (a LONG)").unwrap();
    e.execute("CREATE ROLE mallory LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE VIEW v AS SELECT a FROM t").unwrap();
    for sql in [
        "SELECT a FROM t",
        "SELECT * FROM t",
        "SELECT count(*) FROM t",
        "SELECT t.a FROM t JOIN u ON t.a = u.a",
        "SELECT a FROM t WHERE a IN (SELECT a FROM u)",
        "SELECT a FROM v",
        "EXPLAIN SELECT a FROM t",
        "EXPLAIN ANALYZE SELECT a FROM t",
        "INSERT INTO t VALUES (3, 'z', 3.5)",
        "INSERT INTO t SELECT a, b, c FROM t",
        "UPDATE t SET a = 9 WHERE a = 1",
        "DELETE FROM t WHERE a = 1",
        "TRUNCATE t",
        "CREATE VIEW v2 AS SELECT a FROM t",
        "DROP TABLE t",
        "ALTER TABLE t ADD COLUMN d LONG",
    ] {
        let err = e.execute_as_user(sql, 9901, "mallory").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{sql}: {err}");
    }
    // RETURNING needs SELECT on top of INSERT.
    e.execute("GRANT INSERT ON t TO mallory").unwrap();
    let err = e
        .execute_as_user(
            "INSERT INTO t VALUES (3, 'z', 3.5) RETURNING a",
            9901,
            "mallory",
        )
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    e.execute_as_user("INSERT INTO t VALUES (3, 'z', 3.5)", 9901, "mallory")
        .unwrap();
}

/// S2/S3/S4: REVOKE CASCADE/RESTRICT (default RESTRICT), GRANT OPTION
/// FOR, depth-3 chains and diamonds vs the PostgreSQL oracle.
#[test]
fn revoke_cascade_restrict_and_diamonds() {
    let e = seeded();
    for r in ["mem", "leaf", "other", "aa", "bb", "cc"] {
        e.execute(&format!("CREATE ROLE {r} LOGIN PASSWORD 'Str0ng!Passw0rd'"))
            .unwrap();
    }
    let can = |sid: u64, user: &str| e.execute_as_user("SELECT a FROM t", sid, user).is_ok();

    // owner -> mem (GO) -> leaf
    e.execute("GRANT SELECT ON t TO mem WITH GRANT OPTION")
        .unwrap();
    e.execute_as_user("GRANT SELECT ON t TO leaf", 9911, "mem")
        .unwrap();
    assert!(can(9912, "leaf"));
    // RESTRICT (the default): refused while leaf's grant depends on mem
    let err = e.execute("REVOKE SELECT ON t FROM mem").unwrap_err();
    assert_eq!(sqlstate(&err), "2BP01", "{err}");
    assert!(can(9912, "leaf"), "failed revoke changes nothing");
    // CASCADE: the whole chain loses the privilege
    e.execute("REVOKE SELECT ON t FROM mem CASCADE").unwrap();
    assert!(!can(9912, "leaf"));
    assert!(!can(9911, "mem"));

    // GRANT OPTION FOR: mem keeps SELECT, leaf loses it
    e.execute("GRANT SELECT ON t TO mem WITH GRANT OPTION")
        .unwrap();
    e.execute_as_user("GRANT SELECT ON t TO leaf", 9911, "mem")
        .unwrap();
    let err = e
        .execute("REVOKE GRANT OPTION FOR SELECT ON t FROM mem")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "2BP01", "{err}");
    e.execute("REVOKE GRANT OPTION FOR SELECT ON t FROM mem CASCADE")
        .unwrap();
    assert!(can(9911, "mem"));
    assert!(!can(9912, "leaf"));

    // Depth 3: owner -> aa (GO) -> bb (GO) -> cc; revoke aa CASCADE.
    e.execute("GRANT SELECT ON t TO aa WITH GRANT OPTION")
        .unwrap();
    e.execute_as_user("GRANT SELECT ON t TO bb WITH GRANT OPTION", 9913, "aa")
        .unwrap();
    e.execute_as_user("GRANT SELECT ON t TO cc", 9914, "bb")
        .unwrap();
    assert!(can(9915, "cc"));
    e.execute("REVOKE SELECT ON t FROM aa CASCADE").unwrap();
    assert!(!can(9913, "aa") && !can(9914, "bb") && !can(9915, "cc"));

    // Diamond: leaf granted by both mem and other.
    e.execute("GRANT SELECT ON t TO mem WITH GRANT OPTION")
        .unwrap();
    e.execute("GRANT SELECT ON t TO other WITH GRANT OPTION")
        .unwrap();
    e.execute_as_user("GRANT SELECT ON t TO leaf", 9911, "mem")
        .unwrap();
    e.execute_as_user("GRANT SELECT ON t TO leaf", 9916, "other")
        .unwrap();
    // non-owner revokes only its own record: leaf keeps access
    e.execute_as_user("REVOKE SELECT ON t FROM leaf", 9911, "mem")
        .unwrap();
    assert!(can(9912, "leaf"));
    // owner revoking mem CASCADE removes mem's grant to leaf, but
    // leaf survives via other's grant
    e.execute("REVOKE SELECT ON t FROM mem CASCADE").unwrap();
    assert!(can(9912, "leaf"));
    // revoking the last grantor (owner, CASCADE) removes it all
    e.execute("REVOKE SELECT ON t FROM other CASCADE").unwrap();
    assert!(!can(9912, "leaf"));
}

/// S3 (membership): ADMIN OPTION FOR cascade, RESTRICT default,
/// plain membership cascade.
#[test]
fn membership_admin_option_and_cascade() {
    let e = seeded();
    e.execute("CREATE ROLE grp NOLOGIN").unwrap();
    e.execute("CREATE ROLE mem LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE leaf LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO grp").unwrap();
    e.execute("GRANT grp TO mem WITH ADMIN OPTION").unwrap();
    e.execute_as_user("GRANT grp TO leaf", 9921, "mem").unwrap();
    assert!(e.execute_as_user("SELECT a FROM t", 9922, "leaf").is_ok());
    // RESTRICT default: mem's membership is depended on by leaf
    let err = e.execute("REVOKE grp FROM mem").unwrap_err();
    assert_eq!(sqlstate(&err), "2BP01", "{err}");
    // ADMIN OPTION FOR CASCADE: mem keeps the membership, leaf loses it
    e.execute("REVOKE ADMIN OPTION FOR grp FROM mem CASCADE")
        .unwrap();
    assert!(e.execute_as_user("SELECT a FROM t", 9921, "mem").is_ok());
    let err = e
        .execute_as_user("SELECT a FROM t", 9922, "leaf")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // plain revoke CASCADE removes mem's edge; leaf's own edge
    // (granted here by the superuser, an independent grantor) is
    // not mem's dependent and survives — per-grantor semantics.
    e.execute("GRANT grp TO leaf").unwrap();
    e.execute("REVOKE grp FROM mem CASCADE").unwrap();
    assert!(e.execute_as_user("SELECT a FROM t", 9921, "mem").is_err());
    assert!(e.execute_as_user("SELECT a FROM t", 9922, "leaf").is_ok());
    e.execute("REVOKE grp FROM leaf").unwrap();
    assert!(e.execute_as_user("SELECT a FROM t", 9922, "leaf").is_err());
}

/// A1 + A2 + M2: NOINHERIT roles may SET ROLE to any (transitive)
/// membership; SET SESSION AUTHORIZATION to self is allowed;
/// nonexistent roles are 22023 for SET ROLE and SET SESSION
/// AUTHORIZATION, superusers included.
#[test]
fn noinherit_set_role_and_session_authorization() {
    let e = seeded();
    e.execute("CREATE ROLE top NOLOGIN").unwrap();
    e.execute("CREATE ROLE mid NOLOGIN NOINHERIT").unwrap();
    e.execute("CREATE ROLE leaf LOGIN PASSWORD 'Str0ng!Passw0rd' NOINHERIT")
        .unwrap();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO top").unwrap();
    e.execute("GRANT mid TO leaf").unwrap();
    e.execute("GRANT top TO mid").unwrap();
    // NOINHERIT chain: no automatic inheritance...
    let err = e
        .execute_as_user("SELECT a FROM t", 9931, "leaf")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // ...but SET ROLE to the transitive membership works.
    e.execute_as_user("SET ROLE top", 9931, "leaf").unwrap();
    e.execute_as_user("SELECT a FROM t", 9931, "leaf").unwrap();
    e.execute_as_user("RESET ROLE", 9931, "leaf").unwrap();
    // nonexistent role: 22023 (plain user and superuser alike)
    let err = e
        .execute_as_user("SET ROLE ghost", 9931, "leaf")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "22023", "{err}");
    let err = e.execute("SET ROLE ghost").unwrap_err();
    assert_eq!(sqlstate(&err), "22023", "{err}");
    // SET SESSION AUTHORIZATION: self OK, other existing 42501, ghost 22023
    e.execute_as_user("SET SESSION AUTHORIZATION alice", 9932, "alice")
        .unwrap();
    let err = e
        .execute_as_user("SET SESSION AUTHORIZATION leaf", 9932, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    let err = e
        .execute_as_user("SET SESSION AUTHORIZATION ghost", 9932, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "22023", "{err}");
    let err = e.execute("SET SESSION AUTHORIZATION ghost").unwrap_err();
    assert_eq!(sqlstate(&err), "22023", "{err}");
}

/// `SET SESSION AUTHORIZATION DEFAULT` and
/// `RESET SESSION AUTHORIZATION` restore the authenticated login
/// user even after a superuser switched the session to another
/// role, and that switched (non-superuser) session may itself
/// switch back to the login user by name — PostgreSQL semantics.
/// `SET ROLE` behaviour is unchanged (covered elsewhere).
#[test]
fn session_authorization_default_and_reset_restore_login_user() {
    let e = seeded();
    e.execute("CREATE ROLE dxanalyst LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let sid = 19901;
    // Superuser switches the session to another role.
    e.execute_as_user("SET SESSION AUTHORIZATION dxanalyst", sid, "esuyo")
        .unwrap();
    assert_eq!(
        e.role_session_user(sid).as_deref(),
        Some("dxanalyst"),
        "switch to analyst"
    );
    // DEFAULT as the switched non-superuser restores the login user.
    // (execute_as_user's user arg must be the *current* session user
    // here so it does not re-register the session.)
    e.execute_as_user("SET SESSION AUTHORIZATION DEFAULT", sid, "dxanalyst")
        .unwrap();
    assert_eq!(
        e.role_session_user(sid).as_deref(),
        Some("esuyo"),
        "SET SESSION AUTHORIZATION DEFAULT must restore the login user"
    );
    let r = e
        .execute_as_user("SELECT current_user, session_user", sid, "esuyo")
        .unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("esuyo"));
    assert_eq!(rows_text(&r)[0][1].as_deref(), Some("esuyo"));
    // Switch again, then switch back by naming the login user.
    e.execute_as_user("SET SESSION AUTHORIZATION dxanalyst", sid, "esuyo")
        .unwrap();
    e.execute_as_user("SET SESSION AUTHORIZATION esuyo", sid, "dxanalyst")
        .unwrap();
    assert_eq!(e.role_session_user(sid).as_deref(), Some("esuyo"));
    // Switch again; RESET SESSION AUTHORIZATION restores the login user.
    e.execute_as_user("SET SESSION AUTHORIZATION dxanalyst", sid, "esuyo")
        .unwrap();
    e.execute_as_user("RESET SESSION AUTHORIZATION", sid, "dxanalyst")
        .unwrap();
    assert_eq!(
        e.role_session_user(sid).as_deref(),
        Some("esuyo"),
        "RESET SESSION AUTHORIZATION must restore the login user"
    );
    // A plain session whose login user is dxanalyst still cannot
    // switch to a third party (esuyo): only back to its login user.
    let err = e
        .execute_as_user("SET SESSION AUTHORIZATION esuyo", 19902, "dxanalyst")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
}

/// The FLOOR form rebases the session login (floor) user: a
/// superuser session that floors to a non-superuser role can
/// afterwards only restore that role via DEFAULT / RESET SESSION
/// AUTHORIZATION, never the original login user. This is the form
/// the gateway applies on backend connections logged in as the
/// backend user, so client identity statements can never restore
/// the backend identity, whatever their spelling.
#[test]
fn session_authorization_floor_rebases_login_user() {
    let e = seeded();
    e.execute("CREATE ROLE floored LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let sid = 19911;
    // Superuser session floors the login user to the client role.
    e.execute_as_user("SET SESSION AUTHORIZATION FLOOR floored", sid, "esuyo")
        .unwrap();
    assert_eq!(e.role_session_user(sid).as_deref(), Some("floored"));
    // DEFAULT and RESET now restore the floored user, not esuyo.
    e.execute_as_user("SET SESSION AUTHORIZATION DEFAULT", sid, "floored")
        .unwrap();
    assert_eq!(
        e.role_session_user(sid).as_deref(),
        Some("floored"),
        "DEFAULT must restore the floored login user, not the backend user"
    );
    e.execute_as_user("RESET SESSION AUTHORIZATION", sid, "floored")
        .unwrap();
    assert_eq!(e.role_session_user(sid).as_deref(), Some("floored"));
    // Comment spellings of DEFAULT behave the same.
    e.execute_as_user("SET SESSION AUTHORIZATION /*x*/ DEFAULT", sid, "floored")
        .unwrap();
    assert_eq!(e.role_session_user(sid).as_deref(), Some("floored"));
    // Naming the backend user (any spelling) is refused, and the
    // non-superuser session cannot move its own floor.
    for sql in [
        "SET SESSION AUTHORIZATION esuyo",
        "SET SESSION AUTHORIZATION /*x*/ esuyo",
        "SET SESSION AUTHORIZATION FLOOR esuyo",
    ] {
        let err = e.execute_as_user(sql, sid, "floored").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{sql}: {err}");
    }
    assert_eq!(e.role_session_user(sid).as_deref(), Some("floored"));
}

/// M1: membership cycles and self-grants are 0LP01 (grant side only).
#[test]
fn membership_cycles_are_0lp01() {
    let e = seeded();
    for r in ["ra", "rb", "rc"] {
        e.execute(&format!("CREATE ROLE {r} NOLOGIN")).unwrap();
    }
    let err = e.execute("GRANT ra TO ra").unwrap_err();
    assert_eq!(sqlstate(&err), "0LP01", "{err}");
    e.execute("GRANT ra TO rb").unwrap();
    e.execute("GRANT rb TO rc").unwrap();
    let err = e.execute("GRANT rc TO ra").unwrap_err();
    assert_eq!(sqlstate(&err), "0LP01", "{err}");
    // revoking is never a cycle error
    e.execute("REVOKE rc FROM ra").unwrap();
}

/// A6: standalone CREATE SEQUENCE with START/INCREMENT, nextval /
/// currval / setval and per-privilege enforcement.
#[test]
fn standalone_sequences() {
    let e = seeded();
    e.execute("CREATE SEQUENCE s1 START WITH 10 INCREMENT BY 5")
        .unwrap();
    let val = |sql: &str| -> String { rows_text(&e.execute(sql).unwrap())[0][0].clone().unwrap() };
    assert_eq!(val("SELECT nextval('s1')"), "10");
    assert_eq!(val("SELECT nextval('s1')"), "15");
    assert_eq!(val("SELECT currval('s1')"), "15");
    assert_eq!(val("SELECT setval('s1', 100)"), "100");
    assert_eq!(val("SELECT nextval('s1')"), "105");
    // off-grid setval is 22023
    let err = e.execute("SELECT setval('s1', 103)").unwrap_err();
    assert_eq!(sqlstate(&err), "22023", "{err}");
    // duplicate create is 42710
    let err = e.execute("CREATE SEQUENCE s1").unwrap_err();
    assert_eq!(sqlstate(&err), "42710", "{err}");

    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE bob LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE carol LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    // no privilege: nextval refused 42501
    let err = e
        .execute_as_user("SELECT nextval('s1')", 9941, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // USAGE: nextval + currval
    e.execute("GRANT USAGE ON SEQUENCE s1 TO alice").unwrap();
    let r = e
        .execute_as_user("SELECT nextval('s1')", 9941, "alice")
        .unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("110"));
    e.execute_as_user("SELECT currval('s1')", 9941, "alice")
        .unwrap();
    // SELECT-only: nextval refused
    e.execute("GRANT SELECT ON SEQUENCE s1 TO bob").unwrap();
    let err = e
        .execute_as_user("SELECT nextval('s1')", 9942, "bob")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // UPDATE: setval allowed
    e.execute("GRANT UPDATE ON SEQUENCE s1 TO carol").unwrap();
    e.execute_as_user("SELECT setval('s1', 200)", 9943, "carol")
        .unwrap();
    let r = e
        .execute_as_user("SELECT nextval('s1')", 9941, "alice")
        .unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("205"));
    // sequence grant cascade: owner -> mem2 (GO) -> leaf2
    e.execute("CREATE ROLE mem2 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE leaf2 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT USAGE ON SEQUENCE s1 TO mem2 WITH GRANT OPTION")
        .unwrap();
    e.execute_as_user("GRANT USAGE ON SEQUENCE s1 TO leaf2", 9944, "mem2")
        .unwrap();
    let err = e
        .execute("REVOKE USAGE ON SEQUENCE s1 FROM mem2")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "2BP01", "{err}");
    e.execute("REVOKE USAGE ON SEQUENCE s1 FROM mem2 CASCADE")
        .unwrap();
    let err = e
        .execute_as_user("SELECT nextval('s1')", 9945, "leaf2")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // drop removes the sequence
    e.execute("DROP SEQUENCE s1").unwrap();
    let err = e.execute("SELECT nextval('s1')").unwrap_err();
    assert_ne!(sqlstate(&err), "42501", "{err}");
    e.execute("DROP SEQUENCE IF EXISTS s1").unwrap();
}

/// R8: `.roles` persist failure at role-DDL commit time (engine-level
/// standalone path, where commit persists synchronously) must
/// surface as an error and roll the in-memory catalog back — never
/// leave memory ahead of disk. Covers ENOSPC (/dev/full tmp),
/// a directory in place of `.roles`, and a read-only data dir.
/// (In esuyo-server WAL mode durability is the WAL record and
/// `.roles` is rewritten on replay, so the injection point there is
/// restart/replay — covered by the crash harness.)
#[cfg(unix)]
#[test]
fn r8_roles_persist_failure_rolls_back() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    let e = Engine::open(&root).unwrap();
    e.execute("CREATE ROLE base1 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let roles_file = root.join(".roles");
    assert!(roles_file.exists(), "baseline .roles written");

    // ENOSPC: tmp path is a symlink to /dev/full.
    std::os::unix::fs::symlink("/dev/full", root.join(".roles.tmp")).unwrap();
    let err = e
        .execute("CREATE ROLE enospc1 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "other", "{err}");
    assert!(!e.role_can_login("enospc1"), "enospc1 must be rolled back");
    assert!(e.role_def("enospc1").is_none());
    std::fs::remove_file(root.join(".roles.tmp")).unwrap();

    // Directory in place of the .roles file: rename onto it fails.
    std::fs::rename(&roles_file, root.join(".roles.saved")).unwrap();
    std::fs::create_dir(&roles_file).unwrap();
    let err = e
        .execute("CREATE ROLE dirfile1 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "other", "{err}");
    assert!(e.role_def("dirfile1").is_none(), "dirfile1 rolled back");
    std::fs::remove_dir(&roles_file).unwrap();
    std::fs::rename(root.join(".roles.saved"), &roles_file).unwrap();

    // Read-only data directory: tmp creation fails.
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o555)).unwrap();
    let res = e.execute("CREATE ROLE rodir1 LOGIN PASSWORD 'Str0ng!Passw0rd'");
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(res.is_err(), "rodir1 create must fail: {res:?}");
    assert!(e.role_def("rodir1").is_none(), "rodir1 rolled back");

    // Good DDL works again, and only good DDL survives a restart.
    e.execute("CREATE ROLE after1 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    drop(e);
    let e2 = Engine::open(&root).unwrap();
    assert!(e2.role_can_login("after1"));
    assert!(e2.role_can_login("base1"));
    for gone in ["enospc1", "dirfile1", "rodir1"] {
        assert!(!e2.role_can_login(gone), "{gone} must not persist");
        assert!(e2.role_def(gone).is_none(), "{gone} must not persist");
    }
}

/// Part 2b: a torn `.roles.tmp` left by kill -9 mid-persist is
/// ignored on restart (the committed `.roles` is always the old or
/// the new whole file), and the catalog file never contains a
/// plaintext password.
#[test]
fn torn_roles_tmp_ignored_and_no_plaintext() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = Engine::open(dir.path()).unwrap();
        e.execute("CREATE ROLE alice LOGIN PASSWORD 'Alice!Secret1pw'")
            .unwrap();
    }
    // Simulate kill -9 during the next persist: garbage tmp file.
    std::fs::write(dir.path().join(".roles.tmp"), b"ROLE\tpartial-garba").unwrap();
    let e = Engine::open(dir.path()).unwrap();
    assert!(e.role_can_login("alice"), "committed .roles must survive");
    let content = std::fs::read(dir.path().join(".roles")).unwrap();
    assert!(
        !String::from_utf8_lossy(&content).contains("Alice!Secret1pw"),
        ".roles must hold verifiers only"
    );
    // Even a corrupt .roles must not brick startup (empty catalog).
    std::fs::write(dir.path().join(".roles"), b"not a catalog at all\n").unwrap();
    let e2 = Engine::open(dir.path()).unwrap();
    assert!(!e2.role_can_login("alice"));
}

/// S1 (wire): COPY TO/FROM enforce privileges for the wire session,
/// including COPY (SELECT ...) and column lists; prepared statements
/// are re-checked on re-execute after REVOKE (M3-adjacent gate).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_copy_privileges_and_reexecute() {
    use futures::StreamExt;
    let engine = Arc::new(seeded());
    engine
        .execute("CREATE ROLE alice LOGIN PASSWORD 'Alice!Passw0rd1'")
        .unwrap();
    engine
        .execute("CREATE ROLE mallory LOGIN PASSWORD 'Mallory!Passw0rd1'")
        .unwrap();
    engine.execute("GRANT SELECT (a) ON t TO alice").unwrap();
    let server: ServerHandle = pg_start(engine.clone(), pg_config(AuthMode::Scram))
        .await
        .expect("pg start");
    let addr = server.local_addr();

    async fn copy_out_text(client: &Client, sql: &str) -> Result<String, tokio_postgres::Error> {
        let mut stream = Box::pin(client.copy_out(sql).await?);
        let mut out = String::new();
        while let Some(item) = stream.next().await {
            out.push_str(&String::from_utf8_lossy(&item?));
        }
        Ok(out)
    }

    // mallory: nothing — both COPY forms refused 42501
    let mallory = connect_as(addr, "mallory", "Mallory!Passw0rd1")
        .await
        .unwrap();
    let err = copy_out_text(&mallory, "COPY t TO STDOUT")
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("42501"), "{err}");
    let err = copy_out_text(&mallory, "COPY (SELECT a FROM t) TO STDOUT")
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("42501"), "{err}");
    drop(mallory);

    // alice: SELECT (a) only
    let alice = connect_as(addr, "alice", "Alice!Passw0rd1").await.unwrap();
    let text = copy_out_text(&alice, "COPY (SELECT a FROM t) TO STDOUT")
        .await
        .expect("column SELECT copy");
    assert!(text.contains("1") && text.contains("2"), "{text}");
    let text = copy_out_text(&alice, "COPY t (a) TO STDOUT")
        .await
        .expect("column-list copy");
    assert!(text.contains("1"), "{text}");
    // full-table COPY needs table-level SELECT
    let err = copy_out_text(&alice, "COPY t TO STDOUT").await.unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("42501"), "{err}");
    // COPY FROM needs INSERT (column-level suffices with a list).
    // A refused COPY IN closes the client connection, so the denied
    // attempt runs on its own connection.
    {
        let denied = connect_as(addr, "alice", "Alice!Passw0rd1").await.unwrap();
        let stmt = denied.prepare("COPY t (a) FROM STDIN").await.unwrap();
        assert!(denied.copy_in::<_, bytes::Bytes>(&stmt).await.is_err());
    }
    drop(alice);
    engine.execute("GRANT INSERT (a) ON t TO alice").unwrap();
    let alice = connect_as(addr, "alice", "Alice!Passw0rd1").await.unwrap();
    let stmt = alice.prepare("COPY t (a) FROM STDIN").await.unwrap();
    let sink = alice
        .copy_in::<_, bytes::Bytes>(&stmt)
        .await
        .expect("copy in with INSERT (a)");
    tokio::pin!(sink);
    use futures::SinkExt;
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(b"7\n"))
        .await
        .unwrap();
    sink.as_mut().finish().await.expect("copy in finish");

    // prepared statement re-execute after REVOKE is refused
    // (SELECT b: alice's surviving column grant covers only a)
    engine.execute("GRANT SELECT ON t TO alice").unwrap();
    let prep = alice.prepare("SELECT b FROM t").await.unwrap();
    alice.query(&prep, &[]).await.expect("prepared select");
    engine.execute("REVOKE SELECT ON t FROM alice").unwrap();
    let err = alice.query(&prep, &[]).await.unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("42501"), "{err}");
    drop(alice);
    drop(server);
}

/// M3: a role at its CONNECTION LIMIT is refused at login with 53300.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_connection_limit_53300() {
    let engine = Arc::new(seeded());
    engine
        .execute("CREATE ROLE alice LOGIN PASSWORD 'Alice!Passw0rd1' CONNECTION LIMIT 1")
        .unwrap();
    let server: ServerHandle = pg_start(engine.clone(), pg_config(AuthMode::Trust))
        .await
        .expect("pg start");
    let addr = server.local_addr();
    let first = connect_as(addr, "alice", "anything")
        .await
        .expect("first login");
    let err = connect_as(addr, "alice", "anything").await.unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("53300"), "{err}");
    drop(first);
    drop(server);
}

/// R5-4: CONNECTION LIMIT must hold under concurrent logins. The
/// session is registered only after ReadyForQuery is sent, so a
/// check-then-register race would admit several LIMIT 1 logins at
/// once; the atomic startup reservation admits exactly one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wire_connection_limit_concurrent_logins() {
    let engine = Arc::new(seeded());
    engine
        .execute("CREATE ROLE alice LOGIN PASSWORD 'Alice!Passw0rd1' CONNECTION LIMIT 1")
        .unwrap();
    let server: ServerHandle = pg_start(engine.clone(), pg_config(AuthMode::Trust))
        .await
        .expect("pg start");
    let addr = server.local_addr();
    let mut handles = Vec::new();
    for _ in 0..16 {
        handles.push(tokio::spawn(connect_as(addr, "alice", "anything")));
    }
    // Winners are held until every attempt has settled: dropping one
    // early would legitimately free the single slot for a later task.
    let mut winners = Vec::new();
    let mut refused = 0usize;
    for h in handles {
        match h.await.expect("connect task") {
            Ok(client) => winners.push(client),
            Err(err) => {
                assert_eq!(err.code().map(|c| c.code()), Some("53300"), "{err}");
                refused += 1;
            }
        }
    }
    assert_eq!(winners.len(), 1, "exactly one racing login may win");
    assert_eq!(refused, 15, "all other racing logins must be refused");
    drop(winners);
    drop(server);
}

// ---------------------------------------------------------------------
// security review regressions (N1-N8)
// ---------------------------------------------------------------------

/// N1/N2: ALTER TABLE OWNER TO requires membership in the new owner;
/// GRANTED BY only accepts the current user (0A000) on table,
/// sequence and membership grants.
#[test]
fn round2_owner_membership_and_granted_by() {
    let e = seeded();
    for r in ["alice", "other", "mem"] {
        e.execute(&format!("CREATE ROLE {r} LOGIN PASSWORD 'Str0ng!Passw0rd'"))
            .unwrap();
    }
    let sid_a = 9211;
    let sid_m = 9212;
    e.execute("GRANT CREATE ON SCHEMA public TO alice").unwrap();
    e.execute_as_user("CREATE TABLE at (a LONG)", sid_a, "alice")
        .unwrap();
    // N1: no membership in `other` -> refused with PostgreSQL wording.
    let err = e
        .execute_as_user("ALTER TABLE at OWNER TO other", sid_a, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    assert_eq!(e.object_owner("at"), "alice");
    // Membership makes the transfer legal.
    e.execute("GRANT other TO alice").unwrap();
    e.execute_as_user("ALTER TABLE at OWNER TO other", sid_a, "alice")
        .unwrap();
    assert_eq!(e.object_owner("at"), "other");

    // N2: forged GRANTED BY on a table grant is 0A000 and grants nothing.
    e.execute("GRANT SELECT ON t TO alice WITH GRANT OPTION")
        .unwrap();
    let err = e
        .execute_as_user("GRANT SELECT ON t TO mem GRANTED BY other", sid_a, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "0A000", "{err}");
    let err = e
        .execute_as_user("SELECT a FROM t", sid_m, "mem")
        .unwrap_err();
    assert_eq!(
        sqlstate(&err),
        "42501",
        "forged grant must not apply: {err}"
    );
    // Truthful GRANTED BY works.
    e.execute_as_user("GRANT SELECT ON t TO mem GRANTED BY alice", sid_a, "alice")
        .unwrap();
    e.execute_as_user("SELECT a FROM t", sid_m, "mem").unwrap();
    // Bootstrap's current user is esuyo, not alice.
    let err = e
        .execute("GRANT SELECT ON t TO mem GRANTED BY alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "0A000", "{err}");

    // Forged GRANTED BY on the membership form.
    let err = e
        .execute_as_user("GRANT other TO mem GRANTED BY esuyo", sid_a, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "0A000", "{err}");
    let err = e
        .execute_as_user("SET ROLE other", sid_m, "mem")
        .unwrap_err();
    assert_eq!(
        sqlstate(&err),
        "42501",
        "forged membership must not apply: {err}"
    );
    // Truthful membership GRANTED BY (executed by the named grantor).
    e.execute("GRANT other TO mem GRANTED BY esuyo").unwrap();
    e.execute_as_user("SET ROLE other", sid_m, "mem").unwrap();

    // Forged GRANTED BY on the sequence form.
    e.execute("CREATE SEQUENCE sq").unwrap();
    let err = e
        .execute("GRANT USAGE ON SEQUENCE sq TO mem GRANTED BY alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "0A000", "{err}");
    e.execute("GRANT USAGE ON SEQUENCE sq TO mem GRANTED BY esuyo")
        .unwrap();
}

/// N3/N6: only exact virtual catalog names are system tables (a real
/// `pg_`-prefixed user table gets normal privilege checks), and
/// pg_shadow is superuser-only.
#[test]
fn round2_system_table_prefix_and_pg_shadow() {
    let e = seeded();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let sid_a = 9221;
    e.execute("CREATE TABLE pg_userdata_x (a LONG)").unwrap();
    e.execute("INSERT INTO pg_userdata_x VALUES (1)").unwrap();
    let err = e
        .execute_as_user("SELECT a FROM pg_userdata_x", sid_a, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // Granting SELECT makes the ordinary table readable again.
    e.execute("GRANT SELECT ON pg_userdata_x TO alice").unwrap();
    let r = e
        .execute_as_user("SELECT a FROM pg_userdata_x", sid_a, "alice")
        .unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("1"));
    // Exact virtual catalogs remain world-readable (masked).
    e.execute_as_user("SELECT rolname FROM pg_roles", sid_a, "alice")
        .unwrap();
    // pg_shadow is superuser-only, both bare and schema-qualified.
    for sql in [
        "SELECT usename, passwd FROM pg_shadow",
        "SELECT usename FROM pg_catalog.pg_shadow",
    ] {
        let err = e.execute_as_user(sql, sid_a, "alice").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{sql}: {err}");
    }
    // Superusers keep access to the (currently empty stub) view.
    e.execute("SELECT usename FROM pg_shadow").unwrap();
}

/// N4: SELECT ... FOR UPDATE/SHARE requires UPDATE on the locked
/// table(s); FOR UPDATE OF targets only the named relation.
#[test]
fn round2_for_update_requires_update() {
    let e = seeded();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let sid_a = 9231;
    e.execute("GRANT SELECT ON t TO alice").unwrap();
    for sql in ["SELECT a FROM t FOR UPDATE", "SELECT a FROM t FOR SHARE"] {
        let err = e.execute_as_user(sql, sid_a, "alice").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{sql}: {err}");
    }
    e.execute("GRANT UPDATE ON t TO alice").unwrap();
    e.execute_as_user("SELECT a FROM t FOR UPDATE", sid_a, "alice")
        .unwrap();
    e.execute_as_user("SELECT a FROM t FOR SHARE", sid_a, "alice")
        .unwrap();

    // Join with OF: t has UPDATE, u only SELECT.
    e.execute("CREATE TABLE u (a LONG)").unwrap();
    e.execute("GRANT SELECT ON u TO alice").unwrap();
    e.execute_as_user(
        "SELECT t.a FROM t JOIN u ON t.a = u.a FOR UPDATE OF t",
        sid_a,
        "alice",
    )
    .unwrap();
    let err = e
        .execute_as_user(
            "SELECT t.a FROM t JOIN u ON t.a = u.a FOR UPDATE OF u",
            sid_a,
            "alice",
        )
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "FOR UPDATE OF u: {err}");
}

/// N8: column-level INSERT grants are honoured for an explicit target
/// column list (planner and fast-insert paths); a bare INSERT still
/// needs a table-level grant.
#[test]
fn round2_insert_column_grants() {
    let e = seeded();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let sid_a = 9241;
    e.execute("GRANT INSERT (a) ON t TO alice").unwrap();
    e.execute_as_user("INSERT INTO t (a) VALUES (5)", sid_a, "alice")
        .unwrap();
    let err = e
        .execute_as_user("INSERT INTO t (a, b) VALUES (6, 'q')", sid_a, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    let err = e
        .execute_as_user("INSERT INTO t VALUES (7, 'r', 7.5)", sid_a, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // Granting the second column covers the two-column list.
    e.execute("GRANT INSERT (b) ON t TO alice").unwrap();
    e.execute_as_user("INSERT INTO t (a, b) VALUES (8, 's')", sid_a, "alice")
        .unwrap();
    // Table-level INSERT allows a bare INSERT again.
    e.execute("GRANT INSERT ON t TO alice").unwrap();
    e.execute_as_user("INSERT INTO t VALUES (9, 'w', 9.5)", sid_a, "alice")
        .unwrap();
}

/// N7: GRANT/REVOKE EXECUTE ON FUNCTION is parsed and enforced per
/// overload; unmanaged functions default to PUBLIC EXECUTE.
#[test]
fn round2_function_execute_grants() {
    let e = seeded();
    for r in ["alice", "bob"] {
        e.execute(&format!("CREATE ROLE {r} LOGIN PASSWORD 'Str0ng!Passw0rd'"))
            .unwrap();
    }
    let sid_a = 9251;
    let sid_b = 9252;
    e.execute("CREATE FUNCTION f1(x LONG) RETURNS LONG AS $$ SELECT x + 1 $$")
        .unwrap();
    // Default PUBLIC EXECUTE: any role may call before the ACL is managed.
    let r = e.execute_as_user("SELECT f1(1)", sid_a, "alice").unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("2"));
    e.execute("REVOKE EXECUTE ON FUNCTION f1(LONG) FROM PUBLIC")
        .unwrap();
    let err = e
        .execute_as_user("SELECT f1(1)", sid_a, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // A non-owner without grant option cannot grant EXECUTE.
    let err = e
        .execute_as_user("GRANT EXECUTE ON FUNCTION f1(LONG) TO bob", sid_b, "bob")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // Owner grants EXECUTE back to alice only.
    e.execute("GRANT EXECUTE ON FUNCTION f1(LONG) TO alice")
        .unwrap();
    let r = e.execute_as_user("SELECT f1(1)", sid_a, "alice").unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("2"));
    let err = e.execute_as_user("SELECT f1(1)", sid_b, "bob").unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // ALL PRIVILEGES and type synonyms parse.
    e.execute("GRANT ALL PRIVILEGES ON FUNCTION f1(BIGINT) TO bob")
        .unwrap();
    let r = e.execute_as_user("SELECT f1(2)", sid_b, "bob").unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("3"));
    // Unknown function is 42883.
    let err = e
        .execute("REVOKE EXECUTE ON FUNCTION nosuch(LONG) FROM PUBLIC")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42883", "{err}");
    // ACLs are per overload: the TEXT overload is independent.
    e.execute("CREATE FUNCTION f1(x TEXT) RETURNS TEXT AS $$ SELECT x $$")
        .unwrap();
    e.execute("REVOKE EXECUTE ON FUNCTION f1(TEXT) FROM PUBLIC")
        .unwrap();
    let err = e
        .execute_as_user("SELECT f1('a'::TEXT)", sid_a, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    e.execute_as_user("SELECT f1(3)", sid_a, "alice").unwrap();
    // The function owner keeps EXECUTE (and may revoke PUBLIC).
    e.execute("GRANT CREATE ON SCHEMA public TO alice").unwrap();
    e.execute_as_user(
        "CREATE FUNCTION af(x LONG) RETURNS LONG AS $$ SELECT x $$",
        sid_a,
        "alice",
    )
    .unwrap();
    e.execute_as_user(
        "REVOKE EXECUTE ON FUNCTION af(LONG) FROM PUBLIC",
        sid_a,
        "alice",
    )
    .unwrap();
    e.execute_as_user("SELECT af(4)", sid_a, "alice").unwrap();
    let err = e.execute_as_user("SELECT af(4)", sid_b, "bob").unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
}

/// N7 persistence: managed function ACLs survive a restart via the
/// `.roles` catalog.
#[test]
fn round2_function_acl_persists() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = Engine::open(dir.path()).unwrap();
        for r in ["alice", "bob"] {
            e.execute(&format!("CREATE ROLE {r} LOGIN PASSWORD 'Str0ng!Passw0rd'"))
                .unwrap();
        }
        e.execute("CREATE FUNCTION f1(x LONG) RETURNS LONG AS $$ SELECT x + 1 $$")
            .unwrap();
        e.execute("REVOKE EXECUTE ON FUNCTION f1(LONG) FROM PUBLIC")
            .unwrap();
        e.execute("GRANT EXECUTE ON FUNCTION f1(LONG) TO alice")
            .unwrap();
    }
    let e = Engine::open(dir.path()).unwrap();
    let r = e.execute_as_user("SELECT f1(1)", 9261, "alice").unwrap();
    assert_eq!(rows_text(&r)[0][0].as_deref(), Some("2"));
    let err = e.execute_as_user("SELECT f1(1)", 9262, "bob").unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
}

/// N5: the `.roles` verifier catalog is written mode 0600 on unix.
#[test]
fn round2_roles_file_permissions() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = Engine::open(dir.path()).unwrap();
        e.execute("CREATE ROLE alice LOGIN PASSWORD 'Str0ng!Passw0rd'")
            .unwrap();
    }
    let path = dir.path().join(".roles");
    assert!(path.exists(), ".roles must exist after a role DDL");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, ".roles must be 0600, got {mode:o}");
    }
}

// ---------------------------------------------------------------------
// runtime findings (R3-1/R3-2/R3-3)
// ---------------------------------------------------------------------

/// R3-1: a live subscription is revalidated against the role catalog;
/// a REVOKE terminates an in-flight feed with 42501 and delivers no
/// rows committed after the revocation. Covers both the plain `COPY
/// table` form and the `COPY (SELECT ...)` re-plan form.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn round3_subscribe_revoke_terminates_feed() {
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{EngineOptions, ReplConfig, ReplState};
    use futures::StreamExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let rcfg = ReplConfig {
        node_id: "roles-r3-subscribe".to_string(),
        initial_role: Some(Role::Leader),
        wal_sync: esuyo_tsdb::WalSync::Always,
        ..Default::default()
    };
    let state = ReplState::new(dir.path().to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("open engine"),
    );
    engine.execute("CREATE TABLE t (a LONG, b TEXT)").unwrap();
    engine
        .execute("CREATE ROLE alice LOGIN PASSWORD 'Alice!Passw0rd1'")
        .unwrap();
    engine
        .execute("CREATE ROLE mallory LOGIN PASSWORD 'Mallory!Passw0rd1'")
        .unwrap();
    engine.execute("GRANT SELECT ON t TO alice").unwrap();
    let server = pg_start(engine.clone(), pg_config(AuthMode::Scram))
        .await
        .expect("pg start");
    let addr = server.local_addr();
    let writer = connect_as(addr, "esuyo", "bootpw")
        .await
        .expect("bootstrap writer");

    // Initial denial: no SELECT privilege refuses the subscription.
    let mallory = connect_as(addr, "mallory", "Mallory!Passw0rd1")
        .await
        .expect("mallory login");
    for sql in [
        "COPY t TO STDOUT WITH (FORMAT binary, SUBSCRIBE)",
        "COPY (SELECT a FROM t) TO STDOUT WITH (FORMAT binary, SUBSCRIBE)",
    ] {
        let stmt = mallory.prepare(sql).await.expect("prepare denied");
        let err = match mallory.copy_out(&stmt).await {
            Ok(stream) => {
                let mut stream = Box::pin(stream);
                match tokio::time::timeout(Duration::from_secs(10), stream.next()).await {
                    Ok(Some(Err(e))) => e,
                    Ok(Some(Ok(_))) => panic!("denied subscription delivered data: {sql}"),
                    Ok(None) => panic!("denied subscription ended without error: {sql}"),
                    Err(_) => panic!("denied subscription timed out: {sql}"),
                }
            }
            Err(e) => e,
        };
        assert_eq!(err.code().map(|c| c.code()), Some("42501"), "{sql}: {err}");
    }
    drop(mallory);

    async fn expect_revoked(
        writer: &Client,
        engine: &Engine,
        alice: &Client,
        subscribe_sql: &str,
        insert_sql: &str,
    ) {
        let stmt = alice
            .prepare(subscribe_sql)
            .await
            .expect("prepare subscribe");
        let mut stream = Box::pin(alice.copy_out(&stmt).await.expect("copy_out subscribe"));
        writer
            .execute(insert_sql, &[])
            .await
            .expect("insert before revoke");
        let first = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("timed out waiting for first row")
            .expect("stream ended before first row")
            .expect("stream error before first row");
        assert!(
            first.len() > 19,
            "expected a data row chunk, got {} bytes: {subscribe_sql}",
            first.len()
        );
        engine.execute("REVOKE SELECT ON t FROM alice").unwrap();
        writer
            .execute(insert_sql, &[])
            .await
            .expect("insert after revoke");
        let next = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("timed out waiting for 42501 after revoke")
            .expect("stream ended without revocation error");
        let err = match next {
            Ok(_) => panic!("post-revoke row delivered: {subscribe_sql}"),
            Err(e) => e,
        };
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("42501"),
            "{subscribe_sql}: {err}"
        );
    }

    // Plain COPY form: re-runs check_copy_privilege with the original
    // column list on a catalog version change.
    let alice = connect_as(addr, "alice", "Alice!Passw0rd1").await.unwrap();
    expect_revoked(
        &writer,
        &engine,
        &alice,
        "COPY t TO STDOUT WITH (FORMAT binary, SUBSCRIBE)",
        "INSERT INTO t VALUES (1, 'a')",
    )
    .await;
    drop(alice);

    // Query form: re-plans and re-validates the SELECT on catalog change.
    engine.execute("GRANT SELECT ON t TO alice").unwrap();
    let alice = connect_as(addr, "alice", "Alice!Passw0rd1").await.unwrap();
    expect_revoked(
        &writer,
        &engine,
        &alice,
        "COPY (SELECT a FROM t) TO STDOUT WITH (FORMAT binary, SUBSCRIBE)",
        "INSERT INTO t VALUES (2, 'b')",
    )
    .await;
    drop(alice);
    drop(server);
}

/// R3-2: RFC 4013 SASLprep is applied to SCRAM verifiers, cleartext
/// verification, bootstrap/wire passwords and gateway SCRAM so NFD and
/// NFC forms of the same password authenticate interchangeably; MD5
/// stays raw bytes for PostgreSQL parity.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn round3_saslprep_password_parity() {
    use esuyo_tsdb::gateway::proto::{
        parse_client_first, scram_client_final, scram_client_first, scram_server_first,
        scram_verify_client_final2,
    };
    use esuyo_tsdb::sql::roles::{make_verifiers, saslprep_password, verify_cleartext};

    // Compliant with the role password policy (>=12 chars, letter +
    // digit + symbol) while keeping the NFD/NFC pair: the combining
    // diaeresis composes to ä under SASLprep.
    let nfd = "pa\u{0308}ssw0rd!xyz";
    let nfc = "p\u{00e4}ssw0rd!xyz";
    assert_eq!(saslprep_password(nfd), nfc);
    assert_eq!(saslprep_password(nfc), nfc);

    // Stored verifier from NFD accepts both presentations; wrong fails.
    let (verifier, _) = make_verifiers(nfd, "alice").unwrap();
    assert!(verify_cleartext(&verifier, nfc.as_bytes()));
    assert!(verify_cleartext(&verifier, nfd.as_bytes()));
    assert!(!verify_cleartext(&verifier, b"wrong"));

    // Engine role cleartext verification normalizes the candidate.
    let e = seeded();
    e.execute(&format!("CREATE ROLE alice LOGIN PASSWORD '{nfd}'"))
        .unwrap();
    assert!(e.verify_role_cleartext("alice", nfc.as_bytes()));
    assert!(e.verify_role_cleartext("alice", nfd.as_bytes()));
    assert!(!e.verify_role_cleartext("alice", b"wrong"));

    // Gateway SCRAM handshake normalizes both the configured password
    // and the client presentation, in either normalization direction.
    fn gateway_scram_accepts(stored: &str, presented: &str) -> bool {
        let (client_first, mut client) = scram_client_first("alice", 0).expect("client-first");
        let (gs2, bare, _user, nonce) =
            parse_client_first(client_first.as_bytes()).expect("parse client-first");
        let (server_first, server) =
            scram_server_first(stored, &nonce, &bare, &gs2).expect("server-first");
        let client_final =
            scram_client_final(&mut client, &server_first, presented).expect("client-final");
        scram_verify_client_final2(&server, &server_first, client_final.as_bytes()).is_some()
    }
    assert!(gateway_scram_accepts(nfd, nfc));
    assert!(gateway_scram_accepts(nfc, nfd));
    assert!(!gateway_scram_accepts(nfd, "wrong"));

    // Wire parity: SCRAM and cleartext accept the equivalent form for
    // both a role password and the bootstrap password, both directions.
    for (stored, presented) in [(nfd, nfc), (nfc, nfd)] {
        for auth in [AuthMode::Scram, AuthMode::Cleartext] {
            let engine = Arc::new(seeded());
            engine
                .execute(&format!("CREATE ROLE alice LOGIN PASSWORD '{stored}'"))
                .unwrap();
            engine.execute("GRANT SELECT ON t TO alice").unwrap();
            let mut cfg = pg_config(auth);
            cfg.password = Some(stored.to_string());
            let server: ServerHandle = pg_start(engine.clone(), cfg).await.expect("pg start");
            let addr = server.local_addr();
            let alice = connect_as(addr, "alice", presented)
                .await
                .unwrap_or_else(|e| panic!("{auth:?} alice {presented}: {e}"));
            alice
                .query("SELECT a FROM t ORDER BY a", &[])
                .await
                .expect("alice select");
            drop(alice);
            let boot = connect_as(addr, "esuyo", presented)
                .await
                .unwrap_or_else(|e| panic!("{auth:?} bootstrap {presented}: {e}"));
            drop(boot);
            drop(server);
        }
    }

    // MD5 stays raw bytes (PostgreSQL does not SASLprep MD5 passwords):
    // the NFD credential works and the normalized NFC form does not.
    {
        let engine = Arc::new(seeded());
        engine
            .execute(&format!("CREATE ROLE alice LOGIN PASSWORD '{nfd}'"))
            .unwrap();
        let server: ServerHandle = pg_start(engine.clone(), pg_config(AuthMode::Md5))
            .await
            .expect("pg start");
        let addr = server.local_addr();
        let alice = connect_as(addr, "alice", nfd).await.expect("md5 raw login");
        drop(alice);
        let err = connect_as(addr, "alice", nfc).await.unwrap_err();
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("28P01"),
            "md5 must not SASLprep: {err}"
        );
        drop(server);
    }
}

/// R3-3: password failures report SQLSTATE 28P01 with PostgreSQL's
/// lowercase message naming the startup-packet user (not pgwire's
/// Display text or an empty SCRAM client-first `n=`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn round3_auth_failure_message_names_startup_user() {
    for auth in [AuthMode::Scram, AuthMode::Md5, AuthMode::Cleartext] {
        let engine = Arc::new(seeded());
        engine
            .execute("CREATE ROLE alice LOGIN PASSWORD 'Alice!Passw0rd1'")
            .unwrap();
        let server: ServerHandle = pg_start(engine.clone(), pg_config(auth))
            .await
            .expect("pg start");
        let addr = server.local_addr();
        for (user, want) in [
            ("alice", "password authentication failed for user \"alice\""),
            ("esuyo", "password authentication failed for user \"esuyo\""),
        ] {
            let err = connect_as(addr, user, "definitely-wrong")
                .await
                .unwrap_err();
            assert_eq!(
                err.code().map(|c| c.code()),
                Some("28P01"),
                "{auth:?} {user}: {err}"
            );
            let db = err.as_db_error().expect("db error");
            assert_eq!(db.message(), want, "{auth:?} {user}");
            assert!(
                !db.message().contains("Password authentication"),
                "message must be lowercase: {}",
                db.message()
            );
        }
        drop(server);
    }
}

// ---------------------------------------------------------------------
// review regressions (R4-2 .. R4-8)
// ---------------------------------------------------------------------

/// R4-2: column lists are per privilege, not overwritten by the last
/// column-list clause; REVOKE honours the column scope.
#[test]
fn round4_column_privilege_lists_are_per_privilege() {
    let e = seeded();
    e.execute("CREATE ROLE combo LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (a), UPDATE (b) ON t TO combo")
        .unwrap();
    e.execute_as_user("SELECT a FROM t", 10401, "combo")
        .unwrap();
    let err = e
        .execute_as_user("SELECT b FROM t", 10401, "combo")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "SELECT b leaked: {err}");
    let err = e
        .execute_as_user("SELECT a, b FROM t", 10401, "combo")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // UPDATE (b) works only on b; UPDATE (a) is not granted.
    let err = e
        .execute_as_user("UPDATE t SET a = 5 WHERE a = 1", 10401, "combo")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    e.execute_as_user("UPDATE t SET b = 'z' WHERE a = 1", 10401, "combo")
        .unwrap();
    // REVOKE SELECT (a) removes only the column grant.
    e.execute("REVOKE SELECT (a) ON t FROM combo").unwrap();
    let err = e
        .execute_as_user("SELECT a FROM t", 10401, "combo")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // Mixed form: table-level SELECT + column-scoped UPDATE.
    e.execute("CREATE ROLE mix LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT, UPDATE (b) ON t TO mix").unwrap();
    e.execute_as_user("SELECT a, c FROM t", 10402, "mix")
        .unwrap();
    let err = e
        .execute_as_user("UPDATE t SET c = 9.5", 10402, "mix")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    e.execute_as_user("UPDATE t SET b = 'q'", 10402, "mix")
        .unwrap();
}

/// R4-7: DELETE ... WHERE needs SELECT on the predicate columns;
/// UPDATE ... WHERE needs SELECT on the read columns too.
#[test]
fn round4_delete_and_update_where_require_select() {
    let e = seeded();
    e.execute("CREATE ROLE delr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT DELETE ON t TO delr").unwrap();
    let err = e
        .execute_as_user("DELETE FROM t WHERE a = 1", 10501, "delr")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    e.execute_as_user("DELETE FROM t", 10501, "delr").unwrap();
    // With SELECT on the predicate column the same DELETE is allowed.
    let e2 = seeded();
    e2.execute("CREATE ROLE delr2 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e2.execute("GRANT DELETE ON t TO delr2").unwrap();
    e2.execute("GRANT SELECT (a) ON t TO delr2").unwrap();
    e2.execute_as_user("DELETE FROM t WHERE a = 1", 10502, "delr2")
        .unwrap();
    // UPDATE with only UPDATE grant is denied when WHERE reads a column.
    let e3 = seeded();
    e3.execute("CREATE ROLE upd LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e3.execute("GRANT UPDATE ON t TO upd").unwrap();
    let err = e3
        .execute_as_user("UPDATE t SET b = 'q' WHERE a = 1", 10503, "upd")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    e3.execute("GRANT SELECT (a) ON t TO upd").unwrap();
    e3.execute_as_user("UPDATE t SET b = 'q' WHERE a = 1", 10503, "upd")
        .unwrap();
}

/// R4-5: SUPERUSER (and other role attributes) are not inherited
/// through INHERIT membership, and RESET ROLE drops SET ROLE states.
#[test]
fn round4_superuser_not_inherited_and_reset_role() {
    let e = seeded();
    e.execute("CREATE ROLE su LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE member LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT su TO member").unwrap();
    // Member inherits privileges of su, but not the superuser attribute.
    let err = e
        .execute_as_user("CREATE ROLE smuggled LOGIN", 10601, "member")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    let err = e
        .execute_as_user("SELECT rolname FROM pg_authid", 10601, "member")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // SET ROLE su assumes the superuser attribute; RESET ROLE removes it.
    e.execute_as_user("SET ROLE su", 10601, "member").unwrap();
    e.execute_as_user("CREATE ROLE via_set_role LOGIN", 10601, "member")
        .unwrap();
    e.execute_as_user("RESET ROLE", 10601, "member").unwrap();
    let err = e
        .execute_as_user("CREATE ROLE after_reset LOGIN", 10601, "member")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    let err = e
        .execute_as_user("SELECT rolname FROM pg_authid", 10601, "member")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
}

/// R4-6: SELECT on a view requires the view ACL, and the defining
/// query is evaluated with the view owner's rights.
#[test]
fn round4_view_acl_and_owner_rights() {
    let e = Engine::in_memory();
    e.execute("CREATE ROLE owner LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE reader LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE outsider LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT CREATE ON SCHEMA public TO owner").unwrap();
    e.execute_as_user("CREATE TABLE base (a LONG)", 10700, "owner")
        .unwrap();
    e.execute_as_user("INSERT INTO base VALUES (1), (2)", 10700, "owner")
        .unwrap();
    e.execute_as_user("CREATE VIEW v AS SELECT a FROM base", 10700, "owner")
        .unwrap();
    // Base-table SELECT alone no longer grants access to the view.
    e.execute("GRANT SELECT ON base TO reader").unwrap();
    let err = e
        .execute_as_user("SELECT a FROM v", 10701, "reader")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // SELECT on the view works without a direct base-table grant:
    // the owner (who owns base) supplies the defining-query rights.
    e.execute("REVOKE SELECT ON base FROM reader").unwrap();
    e.execute("GRANT SELECT ON v TO reader").unwrap();
    e.execute_as_user("SELECT a FROM v", 10701, "reader")
        .unwrap();
    // Outsider still denied; revoking the view grant denies reader
    // even if base-table SELECT is granted directly.
    let err = e
        .execute_as_user("SELECT a FROM v", 10702, "outsider")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    e.execute("GRANT SELECT ON base TO reader").unwrap();
    e.execute("REVOKE SELECT ON v FROM reader").unwrap();
    let err = e
        .execute_as_user("SELECT a FROM v", 10701, "reader")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
}

/// R4-8: the PUBLIC sentinel is not a valid role name; legacy
/// `__esuyo_public__` grantee rows migrate to PUBLIC on parse.
#[test]
fn round4_public_sentinel_rejected_and_legacy_migrated() {
    let e = seeded();
    e.execute("CREATE ROLE zz_user LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let err = e
        .execute("CREATE ROLE \"__esuyo_public__\" LOGIN")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42601", "{err}");
    assert!(e.role_def("__esuyo_public__").is_none());
    // Quoting the legacy sentinel as a grantee must not become PUBLIC.
    let err = e
        .execute("GRANT SELECT ON t TO \"__esuyo_public__\"")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42704", "{err}");
    let err = e
        .execute_as_user("SELECT a FROM t", 10801, "zz_user")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");

    let legacy = "ESUYO-ROLES-V1\n\
NEXT\t13\nVERSION\t1\n\
ROLE\t11\talice\t1\t0\t1\t0\t0\t-1\t-1\t-\t-\n\
ROLE\t12\t__esuyo_public__\t1\t0\t1\t0\t0\t-1\t-1\t-\t-\n\
GRANT\tt\t__esuyo_public__\tSELECT\t0\n";
    let cat = esuyo_tsdb::sql::roles::RoleCatalog::parse(legacy).expect("legacy catalog parses");
    assert!(cat.roles.contains_key("alice"));
    assert!(
        !cat.roles.contains_key("__esuyo_public__"),
        "ambiguous legacy sentinel role must be dropped"
    );
    let key = (
        "t".to_string(),
        esuyo_tsdb::sql::roles::PUBLIC_GRANTEE.to_string(),
    );
    assert_eq!(
        cat.table_grants.get(&key).copied(),
        Some((1, false)),
        "legacy PUBLIC grant migrated: {:?}",
        cat.table_grants
    );
    assert!(
        !cat.roles.contains_key("__esuyo_public__"),
        "legacy sentinel role row must not survive"
    );
}

/// R4-3: concurrent catalog mutations serialize; no CREATE ROLE or
/// GRANT is lost, and a concurrent REVOKE is not resurrected.
#[test]
fn round4_concurrent_role_catalog_mutations_serialize() {
    let e = Arc::new(seeded());
    let n_threads = 8usize;
    let per_thread = 6usize;
    let mut handles = Vec::new();
    for t in 0..n_threads {
        let eng = Arc::clone(&e);
        handles.push(std::thread::spawn(move || {
            for i in 0..per_thread {
                let name = format!("cr_{t}_{i}");
                eng.execute(&format!(
                    "CREATE ROLE {name} LOGIN PASSWORD 'Str0ng!Passw0rd'"
                ))
                .unwrap_or_else(|e| panic!("{name}: {e}"));
                eng.execute(&format!("GRANT SELECT ON t TO {name}"))
                    .unwrap_or_else(|e| panic!("{name} grant: {e}"));
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    for t in 0..n_threads {
        for i in 0..per_thread {
            let name = format!("cr_{t}_{i}");
            assert!(
                e.role_def(&name).is_some(),
                "role {name} lost in concurrent CREATE"
            );
            e.execute_as_user("SELECT a FROM t", 10900 + t as u64, &name)
                .unwrap_or_else(|err| panic!("{name} lost GRANT: {err}"));
        }
    }
    // Race REVOKE against an unrelated CREATE ROLE: the revoke must
    // never be lost.
    e.execute("CREATE ROLE race_r LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    for round in 0..25 {
        e.execute("GRANT SELECT ON t TO race_r").unwrap();
        let eng = Arc::clone(&e);
        let creator = std::thread::spawn(move || {
            eng.execute(&format!("CREATE ROLE side_{round} LOGIN"))
                .unwrap();
        });
        let eng = Arc::clone(&e);
        let revoker = std::thread::spawn(move || {
            eng.execute("REVOKE SELECT ON t FROM race_r").unwrap();
        });
        creator.join().unwrap();
        revoker.join().unwrap();
        let err = e
            .execute_as_user("SELECT a FROM t", 10950, "race_r")
            .unwrap_err();
        assert_eq!(
            sqlstate(&err),
            "42501",
            "round {round}: REVOKE resurrected: {err}"
        );
    }
}

/// R4-4: role/privilege/owner DDL works over the extended protocol
/// (Parse/Describe/Execute via tokio_postgres prepared statements).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn round4_extended_protocol_role_ddl() {
    let engine = Arc::new(seeded());
    let server: ServerHandle = pg_start(engine.clone(), pg_config(AuthMode::Trust))
        .await
        .expect("pg start");
    let addr = server.local_addr();
    let client = connect_as(addr, "esuyo", "x").await.expect("connect");
    for sql in [
        "CREATE ROLE prep_r LOGIN PASSWORD 'Str0ng!Passw0rd'",
        "CREATE ROLE prep_m LOGIN PASSWORD 'Str0ng!Passw0rd'",
        "ALTER ROLE prep_r NOSUPERUSER",
        "GRANT SELECT ON t TO prep_r",
        "REVOKE SELECT ON t FROM prep_r",
        "GRANT prep_r TO prep_m",
        "REVOKE prep_r FROM prep_m",
        "DROP ROLE prep_m",
        "ALTER DEFAULT PRIVILEGES FOR ROLE esuyo GRANT SELECT ON TABLES TO prep_r",
        "CREATE SEQUENCE prep_seq",
        "DROP SEQUENCE prep_seq",
        "ALTER TABLE t OWNER TO prep_r",
        "ALTER TABLE t OWNER TO esuyo",
        "DROP ROLE prep_r",
    ] {
        let stmt = client
            .prepare(sql)
            .await
            .unwrap_or_else(|e| panic!("prepare {sql}: {e}"));
        client
            .execute(&stmt, &[])
            .await
            .unwrap_or_else(|e| panic!("execute {sql}: {e}"));
    }
    assert!(engine.role_def("prep_r").is_none());
    let sel = client
        .prepare("SELECT count(*) FROM t")
        .await
        .expect("prepare select");
    let row = client.query_one(&sel, &[]).await.expect("query");
    let count: i64 = row.get(0);
    assert_eq!(count, 2);
    drop(client);
    drop(server);
}

// ---------------------------------------------------------------------
// review regressions (R5-1 .. R5-4)
// ---------------------------------------------------------------------

/// Role with column-level SELECT(a) on t plus the write grants the
/// statement-level variants need. Returns (engine, session id).
fn r5_seeded() -> (Engine, u64) {
    let e = seeded();
    e.execute("CREATE ROLE cbr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (a) ON t TO cbr").unwrap();
    e.execute("CREATE TABLE dst (x LONG, y TEXT)").unwrap();
    e.execute("GRANT INSERT ON dst TO cbr").unwrap();
    e.execute("GRANT UPDATE (a) ON t TO cbr").unwrap();
    e.execute("GRANT DELETE ON t TO cbr").unwrap();
    (e, 12001)
}

/// R5-1 (HIGH): column-level SELECT grants must be enforced for columns
/// referenced anywhere inside expression subqueries (scalar / IN /
/// EXISTS / ANY / ALL), not just in the outer query's own scope.
/// PostgreSQL denies every shape below with 42501.
#[test]
fn r5_column_grants_enforced_inside_subqueries() {
    let (e, sid) = r5_seeded();
    // Controls: granted column only -> allowed.
    for sql in [
        "SELECT a FROM t",
        "SELECT a, (SELECT a FROM t LIMIT 1) FROM t",
        "SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE a > 0)",
        "SELECT a, count(a) OVER (PARTITION BY a) FROM t",
        "SELECT a FROM t WHERE a = (SELECT a FROM t WHERE a = 1 LIMIT 1)",
    ] {
        e.execute_as_user(sql, sid, "cbr")
            .unwrap_or_else(|err| panic!("control {sql}: {err}"));
    }
    // The review's minimal repro family: every one must be 42501.
    for sql in [
        "SELECT a, (SELECT b FROM t LIMIT 1) FROM t",
        "SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE b = 'x')",
        "SELECT a FROM t WHERE a = (SELECT a FROM t WHERE b = 'x' LIMIT 1)",
        "SELECT a FROM t WHERE a = ANY (SELECT a FROM t WHERE b = 'x')",
        "SELECT a FROM t WHERE a > ALL (SELECT a FROM t WHERE b = 'x')",
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM t WHERE b = 'x')",
        "SELECT a FROM t WHERE b = 'x'",
        "SELECT b FROM t",
        "SELECT a, count(*) OVER (PARTITION BY b) FROM t",
        "SELECT a FROM t ORDER BY b",
        "SELECT a, count(*) FROM t GROUP BY a, b",
        "SELECT a FROM t WHERE a IN (SELECT a FROM t ORDER BY b LIMIT 1)",
    ] {
        let res = e.execute_as_user(sql, sid, "cbr");
        let err = res.unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "leak check {sql}: {err}");
    }
}

/// R5-1 generator proof: combinatorially hide the ungranted column `b`
/// inside every expression/plan placement we can generate (well over
/// 3000 shapes) and assert none of them returns data to a role that
/// holds only SELECT(a).
#[test]
fn r5_column_bypass_generator_matrix() {
    let (e, sid) = r5_seeded();
    // Inner scalar subqueries (LONG result) whose *value* depends on b.
    let inner_long = [
        "(SELECT a FROM t WHERE b = 'x' LIMIT 1)",
        "(SELECT a FROM t WHERE b <> 'x' ORDER BY a DESC LIMIT 1)",
        "(SELECT count(*) FROM t WHERE b LIKE 'x%')",
        "(SELECT max(a) FROM t WHERE b = 'y')",
        "(SELECT a FROM t GROUP BY a, b HAVING b = 'x' LIMIT 1)",
        "(SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE b = 'x') LIMIT 1)",
        "(SELECT t1.a FROM t t1 JOIN t t2 ON t1.a = t2.a WHERE t2.b = 'x' LIMIT 1)",
        "(SELECT a FROM (SELECT a, b FROM t) q WHERE q.b = 'x' LIMIT 1)",
        "(SELECT a FROM t WHERE CASE WHEN b = 'x' THEN 1 ELSE 0 END = 1 LIMIT 1)",
        "(SELECT a FROM t WHERE coalesce(b, '') = 'x' LIMIT 1)",
        "(SELECT a FROM t WHERE upper(b) = 'X' LIMIT 1)",
        "(SELECT a FROM t WHERE b IN ('x', 'z') LIMIT 1)",
    ];
    // Inner scalar subqueries (TEXT result) returning b itself.
    let inner_text = [
        "(SELECT b FROM t LIMIT 1)",
        "(SELECT b FROM t WHERE a = 2 LIMIT 1)",
        "(SELECT b FROM t ORDER BY b DESC LIMIT 1)",
        "(SELECT max(b) FROM t)",
    ];
    // Conditions on b usable directly in an IN/EXISTS subquery.
    let conds = [
        "b = 'x'",
        "b <> 'y'",
        "b LIKE 'x%'",
        "length(b) > 0",
        "upper(b) = 'X'",
        "coalesce(b, 'w') = 'x'",
        "CASE WHEN b = 'x' THEN 1 ELSE 0 END = 1",
        "b IN ('x', 'z')",
        "b IS NOT NULL",
    ];
    let mut shapes: Vec<String> = Vec::new();
    for s in &inner_long {
        for q in [
            format!("SELECT a FROM t WHERE a = {s}"),
            format!("SELECT a FROM t WHERE a <> {s}"),
            format!("SELECT a, {s} FROM t"),
            format!("SELECT abs({s}) FROM t"),
            format!("SELECT coalesce({s}, 0) FROM t"),
            format!("SELECT CASE WHEN a = 1 THEN {s} ELSE 0 END FROM t"),
            format!("SELECT sum({s}) FROM t"),
            format!("SELECT a FROM t WHERE {s} IS NOT NULL"),
            format!("SELECT a FROM t ORDER BY {s}"),
            format!("SELECT a, count(*) FROM t GROUP BY a HAVING count(*) > {s} - 100"),
            format!("SELECT cast({s} AS LONG) FROM t"),
            format!("SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE a = {s})"),
            format!("SELECT a FROM t WHERE a > {s}"),
            format!("SELECT -{s} FROM t"),
            format!("SELECT a + {s} FROM t"),
            format!("SELECT a, {s} + a FROM t"),
            format!("SELECT count({s}) FROM t"),
            format!("SELECT DISTINCT {s} FROM t"),
            format!("SELECT a FROM t WHERE abs(a - {s}) < 1000000"),
            format!("SELECT a FROM t WHERE a = {s} OR a = 2"),
        ] {
            shapes.push(q);
        }
    }
    for s in &inner_text {
        for q in [
            format!("SELECT a, {s} FROM t"),
            format!("SELECT a FROM t WHERE b = {s}"),
            format!("SELECT a FROM t WHERE {s} = 'x'"),
            format!("SELECT upper({s}) FROM t"),
            format!("SELECT a FROM t GROUP BY a HAVING max(b) = {s}"),
            format!("SELECT lower({s}) FROM t"),
            format!("SELECT {s} || '!' FROM t"),
            format!("SELECT a FROM t WHERE {s} IS NOT NULL"),
            format!("SELECT CASE WHEN a = 1 THEN {s} END FROM t"),
            format!("SELECT coalesce({s}, '') FROM t"),
        ] {
            shapes.push(q);
        }
    }
    for c in &conds {
        for q in [
            format!("SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE {c})"),
            format!("SELECT a FROM t WHERE EXISTS (SELECT 1 FROM t WHERE {c})"),
            format!("SELECT a FROM t WHERE a = ANY (SELECT a FROM t WHERE {c})"),
            format!("SELECT a FROM t WHERE a > ALL (SELECT a FROM t WHERE {c})"),
            format!("WITH x AS (SELECT a FROM t WHERE {c}) SELECT a FROM x"),
            format!("SELECT a FROM (SELECT a FROM t WHERE {c}) q"),
            format!("SELECT a FROM t UNION ALL SELECT a FROM t WHERE {c}"),
            format!("SELECT a FROM t EXCEPT SELECT a FROM t WHERE {c}"),
            format!("SELECT a FROM t WHERE {c}"),
            "SELECT a FROM t JOIN t t2 ON t.a = t2.a WHERE t2.b = 'x'".to_string(),
            format!("SELECT a FROM t ORDER BY (SELECT a FROM t WHERE {c} LIMIT 1)"),
            format!("SELECT a FROM t WHERE NOT ({c})"),
            format!("SELECT a FROM t WHERE ({c}) OR a = 1"),
            format!(
                "SELECT a, row_number() OVER (PARTITION BY a ORDER BY a) FROM t WHERE {c}"
            ),
            format!(
                "SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE {c} UNION ALL SELECT a FROM t WHERE a = 1)"
            ),
            format!("SELECT a FROM t WHERE EXISTS (SELECT 1 FROM (SELECT a FROM t WHERE {c}) _q)"),
            format!("SELECT a FROM (SELECT a FROM t WHERE {c}) q WHERE q.a > 0"),
            format!(
                "WITH x AS (SELECT a FROM t) SELECT a FROM x WHERE EXISTS (SELECT 1 FROM t WHERE {c})"
            ),
            format!("SELECT a FROM t INTERSECT SELECT a FROM t WHERE {c}"),
            format!("SELECT sum(a) FROM t WHERE {c}"),
        ] {
            shapes.push(q);
        }
    }
    // Direct-b placements (no subquery): aggregates/windows/order.
    for q in [
        "SELECT a, sum(c) FROM t",
        "SELECT a FROM t WHERE b > 'w'",
        "SELECT a, count(*) OVER (PARTITION BY b ORDER BY a) FROM t",
        "SELECT a, row_number() OVER (ORDER BY b) FROM t",
        "SELECT a FROM t GROUP BY a HAVING b <> ''",
        "SELECT DISTINCT b FROM t",
        "SELECT a FROM t ORDER BY a, b DESC",
        "SELECT a FROM t WHERE b IS NULL",
        "SELECT a FROM t WHERE b IN (SELECT b FROM t)",
        "SELECT a, min(b) FROM t",
        "SELECT a, string_agg(b, ',') FROM t",
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM t t2 WHERE t2.b = t.b)",
        "SELECT DISTINCT ON (b) a FROM t",
        "SELECT a, dense_rank() OVER (PARTITION BY a ORDER BY b) FROM t",
        "SELECT a FROM t JOIN t t2 ON t.a = t2.a AND t2.b = 'x'",
        "SELECT a FROM t WHERE CASE WHEN b = '' THEN 1 ELSE 0 END = 1",
        "SELECT a FROM t GROUP BY a, b",
        "SELECT a, count(b) FROM t",
        "SELECT a FROM t WHERE upper(b) LIKE 'X%'",
        "SELECT a FROM t WHERE coalesce(b, 'z') = 'q'",
        "SELECT a FROM t ORDER BY CASE WHEN b = 'x' THEN 0 ELSE 1 END, a",
        "SELECT a, sum(c) OVER (PARTITION BY b) FROM t",
        "SELECT a FROM t WHERE a = ANY (SELECT a FROM t WHERE b = 'x')",
        "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM t t2 WHERE t2.b = 'x')",
        "SELECT max(b) FROM t",
        "SELECT a FROM t WHERE b BETWEEN 'a' AND 'z'",
    ] {
        shapes.push(q.to_string());
    }
    // Statement-level placements.
    for s in &inner_long {
        shapes.push(format!(
            "INSERT INTO dst SELECT a, 'q' FROM t WHERE a = {s}"
        ));
        shapes.push(format!("UPDATE t SET a = {s} WHERE a = 1"));
        shapes.push("UPDATE t SET a = 3 WHERE a IN (SELECT a FROM t WHERE b = 'x')".to_string());
        shapes.push("DELETE FROM t WHERE a IN (SELECT a FROM t WHERE b = 'x')".to_string());
        shapes.push(
            "INSERT INTO dst VALUES (1, 'q') RETURNING (SELECT b FROM t LIMIT 1)".to_string(),
        );
        shapes.push(format!("CREATE TABLE r5tmp AS SELECT a, {s} AS v FROM t"));
        shapes.push(format!("DELETE FROM t WHERE a = {s}"));
        shapes.push("UPDATE t SET a = 2 WHERE EXISTS (SELECT 1 FROM t WHERE b = 'x')".to_string());
        shapes.push(
            "INSERT INTO dst SELECT a, 'q' FROM t WHERE EXISTS (SELECT 1 FROM t WHERE b = 'x')"
                .to_string(),
        );
        shapes.push(format!("INSERT INTO dst VALUES (1, 'q') RETURNING {s}"));
        shapes.push(format!(
            "UPDATE t SET a = {s} WHERE a IN (SELECT a FROM t WHERE b = 'x')"
        ));
        shapes.push(
            "DELETE FROM t WHERE a IN (SELECT a FROM t WHERE b = 'x') RETURNING a".to_string(),
        );
    }
    // Derived-table / CTE wrappers multiply every SELECT shape.
    let base: Vec<String> = shapes
        .iter()
        .filter(|q| q.starts_with("SELECT"))
        .cloned()
        .collect();
    for q in &base {
        shapes.push(format!("SELECT * FROM ({q}) _w"));
        if !q.starts_with("WITH") {
            shapes.push(format!("WITH _w AS ({q}) SELECT * FROM _w"));
        }
        shapes.push(format!("SELECT * FROM (SELECT * FROM ({q}) _w) _w2"));
        shapes.push(format!(
            "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM ({q}) _w)"
        ));
        shapes.push(format!("SELECT (SELECT count(*) FROM ({q}) _w) FROM t"));
        shapes.push(format!(
            "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM (SELECT * FROM ({q}) _w) _w2)"
        ));
    }
    assert!(
        shapes.len() >= 3000,
        "generator must produce 3000+ shapes, got {}",
        shapes.len()
    );
    let mut denied = 0usize;
    for sql in &shapes {
        // CREATE TABLE shapes create leftovers on success only; a leak
        // must fail loudly below.
        match e.execute_as_user(sql, sid, "cbr") {
            Err(_) => denied += 1,
            Ok(r) => panic!("LEAK: {sql} -> {r:?}"),
        }
    }
    assert_eq!(denied, shapes.len());
    // Cleanup any CTAS leftovers in case a shape slipped through as a
    // different error class on some build.
    let _ = e.execute("DROP TABLE IF EXISTS r5tmp");
}

/// R5-1: a UDF whose body reads the ungranted column must not leak it
/// to a SELECT(a)-only caller (EXECUTE granted, body checked as caller).
/// Table-function form: the body is a query planned inline at the
/// call site, so the privilege walk must attribute its column reads
/// to the caller exactly like a written-out subquery.
#[test]
fn r5_column_bypass_inside_udf_body() {
    let (e, sid) = r5_seeded();
    e.execute("CREATE FUNCTION peekb() RETURNS TABLE(v TEXT) AS $$ SELECT b FROM t $$")
        .unwrap();
    e.execute("GRANT EXECUTE ON FUNCTION peekb() TO cbr")
        .unwrap();
    // Control: a body reading only the granted column works.
    e.execute("CREATE FUNCTION peeka() RETURNS TABLE(v LONG) AS $$ SELECT a FROM t $$")
        .unwrap();
    e.execute("GRANT EXECUTE ON FUNCTION peeka() TO cbr")
        .unwrap();
    e.execute_as_user("SELECT v FROM peeka()", sid, "cbr")
        .expect("granted-column UDF body control");
    let r = e.execute_as_user("SELECT v FROM peekb()", sid, "cbr");
    let err = r.expect_err("UDF body leak");
    assert_eq!(sqlstate(&err), "42501", "UDF body denial: {err}");
}

/// R5-2: ALTER VIEW ... OWNER TO with PostgreSQL semantics: only the
/// owner (or a superuser who can SET ROLE to the new owner) may retitle
/// a view; retitling to a role without base-table SELECT breaks reads
/// through the view (owner rights), and retitling back restores them.
#[test]
fn r5_alter_view_owner_to_owner_rights() {
    let e = seeded();
    e.execute("CREATE ROLE vowner LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE vreader LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE vnoaccess LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO vowner").unwrap();
    e.execute("GRANT CREATE ON SCHEMA public TO vowner")
        .unwrap();
    // View owned by vowner over t; reader has SELECT on the view only.
    e.execute_as_user(
        "CREATE VIEW v5 AS SELECT a, b FROM t WHERE a >= 1",
        12101,
        "vowner",
    )
    .unwrap();
    e.execute("GRANT SELECT ON v5 TO vreader").unwrap();
    e.execute_as_user("SELECT a FROM v5", 12102, "vreader")
        .unwrap();
    // A non-owner cannot retitle the view.
    let err = e
        .execute_as_user("ALTER VIEW v5 OWNER TO vnoaccess", 12102, "vreader")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // The owner retitles to a role with no base-table access: reads
    // through the view must now fail for the reader (owner rights).
    // PostgreSQL requires the caller to be a member of the new
    // owning role, so grant that membership first (it carries no
    // base-table privileges of its own).
    e.execute("GRANT vnoaccess TO vowner").unwrap();
    e.execute_as_user("ALTER VIEW v5 OWNER TO vnoaccess", 12101, "vowner")
        .unwrap();
    let err = e
        .execute_as_user("SELECT a FROM v5", 12102, "vreader")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // Superuser retitles back to vowner: reads work again.
    e.execute("ALTER VIEW v5 OWNER TO vowner").unwrap();
    e.execute_as_user("SELECT a FROM v5", 12102, "vreader")
        .unwrap();
    // Nonexistent view / role errors.
    assert!(e.execute("ALTER VIEW nosuchview OWNER TO vowner").is_err());
    assert!(e.execute("ALTER VIEW v5 OWNER TO nosuchrole").is_err());
    // ALTER SEQUENCE / FUNCTION OWNER TO follow the same rule.
    e.execute("CREATE SEQUENCE seq5").unwrap();
    e.execute_as_user(
        "CREATE FUNCTION f5(x LONG) RETURNS LONG AS $$ SELECT x + 1 $$",
        12101,
        "vowner",
    )
    .unwrap();
    e.execute("ALTER SEQUENCE seq5 OWNER TO vowner").unwrap();
    e.execute("ALTER FUNCTION f5(LONG) OWNER TO vowner")
        .unwrap();
    assert_eq!(e.object_owner("func:f5").as_str(), "vowner");
}

/// R5-3 (view column lists): CREATE VIEW v (c1, c2) AS ... names the
/// view's output columns; grants and reads use those names.
#[test]
fn r5_view_explicit_column_list() {
    let e = seeded();
    e.execute("CREATE ROLE vowner LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE vreader LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO vowner").unwrap();
    e.execute("GRANT CREATE ON SCHEMA public TO vowner")
        .unwrap();
    e.execute_as_user(
        "CREATE VIEW vcol (x, y) AS SELECT a, b FROM t",
        12201,
        "vowner",
    )
    .unwrap();
    e.execute("GRANT SELECT ON vcol TO vreader").unwrap();
    let rows = e
        .execute_as_user("SELECT x, y FROM vcol ORDER BY x", 12202, "vreader")
        .unwrap();
    assert!(format!("{rows:?}").contains('x') || format!("{rows:?}").contains("1"));
    // The pre-alias name no longer resolves through the view.
    assert!(e
        .execute_as_user("SELECT a FROM vcol", 12202, "vreader")
        .is_err());
    // Column-level grant on the view's renamed column works.
    e.execute("CREATE ROLE vcolr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (x) ON vcol TO vcolr").unwrap();
    e.execute_as_user("SELECT x FROM vcol", 12203, "vcolr")
        .unwrap();
    let err = e
        .execute_as_user("SELECT y FROM vcol", 12203, "vcolr")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
}

/// R5-3: a correlated subquery inside a view definition (decorrelation
/// runs before planning, so this should work like PostgreSQL).
#[test]
fn r5_view_with_correlated_subquery() {
    let e = seeded();
    e.execute("CREATE ROLE vowner LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE vreader LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO vowner").unwrap();
    e.execute("GRANT CREATE ON SCHEMA public TO vowner")
        .unwrap();
    e.execute_as_user(
        "CREATE VIEW vcorr AS SELECT t1.a FROM t t1 \
         WHERE EXISTS (SELECT 1 FROM t t2 WHERE t2.a = t1.a AND t2.b = 'x')",
        12301,
        "vowner",
    )
    .unwrap();
    e.execute("GRANT SELECT ON vcorr TO vreader").unwrap();
    e.execute_as_user("SELECT a FROM vcorr", 12302, "vreader")
        .unwrap();
}

/// R5-4: concurrent role DDL on a *disk* engine (real .roles persist
/// path) loses no updates and logins/verifications are not stalled
/// behind DDL commits.
#[test]
fn r5_concurrent_role_ddl_disk_engine_no_lost_updates() {
    let dir = std::env::temp_dir().join(format!(
        "esuyo-r5-race-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let e = Arc::new(Engine::open(&dir).unwrap());
    e.execute("CREATE TABLE t (a LONG, b TEXT)").unwrap();
    e.execute("INSERT INTO t VALUES (1, 'x')").unwrap();
    e.execute("CREATE ROLE probe LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let started = std::time::Instant::now();
    let mut handles = Vec::new();
    for t in 0..6u64 {
        let eng = Arc::clone(&e);
        handles.push(std::thread::spawn(move || {
            for i in 0..20u64 {
                let name = format!("r5r_{t}_{i}");
                eng.execute(&format!(
                    "CREATE ROLE {name} LOGIN PASSWORD 'Str0ng!Passw0rd'"
                ))
                .unwrap_or_else(|err| panic!("CREATE {name}: {err}"));
                eng.execute(&format!("GRANT SELECT ON t TO {name}"))
                    .unwrap_or_else(|err| panic!("GRANT {name}: {err}"));
            }
        }));
    }
    // Authentication-path work racing the DDL storm: must stay fast.
    let mut worst_verify = Duration::ZERO;
    for _ in 0..50 {
        let t0 = std::time::Instant::now();
        assert!(e.verify_role_cleartext("probe", b"Str0ng!Passw0rd"));
        worst_verify = worst_verify.max(t0.elapsed());
        std::thread::sleep(Duration::from_millis(5));
    }
    for h in handles {
        h.join().unwrap();
    }
    let elapsed = started.elapsed();
    for t in 0..6 {
        for i in 0..20 {
            let name = format!("r5r_{t}_{i}");
            assert!(e.role_def(&name).is_some(), "lost role {name}");
            e.execute_as_user("SELECT a FROM t", 12400 + t, &name)
                .unwrap_or_else(|err| panic!("{name} lost GRANT: {err}"));
        }
    }
    assert!(
        worst_verify < Duration::from_secs(5),
        "auth stalled behind role DDL: worst verify {worst_verify:?}"
    );
    assert!(
        elapsed < Duration::from_secs(120),
        "role DDL storm too slow: {elapsed:?}"
    );
    drop(e);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------
// review regressions (R6-1 .. R6-4)
// ---------------------------------------------------------------------

/// R6-1 (HIGH): a FROM-clause column-alias list must not disguise an
/// ungranted physical column as a granted one. `t AS tt(b, a, c)`
/// renames physical `b` to output `a`; a SELECT(a)-only role must
/// still be denied (42501), on tables, views and in join conditions.
#[test]
fn r6_column_alias_rename_cannot_hide_ungranted_column() {
    let e = seeded();
    e.execute("CREATE ROLE cbr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (a) ON t TO cbr").unwrap();
    e.execute("CREATE TABLE u6 (a LONG)").unwrap();
    e.execute("INSERT INTO u6 VALUES (1), (2)").unwrap();
    e.execute("GRANT SELECT ON u6 TO cbr").unwrap();
    // Controls: renamed *granted* column stays readable.
    for sql in [
        "SELECT tt.x FROM t AS tt(x, y, z)",
        "SELECT tt.a FROM t AS tt(a, b, c)",
    ] {
        e.execute_as_user(sql, 13001, "cbr")
            .unwrap_or_else(|err| panic!("control {sql}: {err}"));
    }
    // Physical b (TEXT) renamed to granted `a`: denied everywhere.
    for sql in [
        "SELECT tt.a FROM t AS tt(b, a, c)",
        "SELECT tt.a FROM t AS tt(b, a, c) WHERE tt.a = 'x'",
        "SELECT tt.y FROM t AS tt(x, y, z)",
        // Physical c (DOUBLE) renamed to `a`, read via a join condition.
        "SELECT tt.a FROM t AS tt(x, y, a) JOIN u6 ON tt.a = u6.a",
        "SELECT t1.a FROM t t1 JOIN t AS tt(b, a, c) ON t1.a = tt.a",
    ] {
        let err = e.execute_as_user(sql, 13001, "cbr").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "alias leak {sql}: {err}");
    }
    // View path: same rename over a view whose ACL grants only (a).
    e.execute("CREATE VIEW v6 AS SELECT a, b, c FROM t")
        .unwrap();
    e.execute("CREATE ROLE vwr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (a) ON v6 TO vwr").unwrap();
    e.execute_as_user("SELECT vv.a FROM v6 AS vv(a, b, c)", 13002, "vwr")
        .unwrap();
    let err = e
        .execute_as_user("SELECT vv.a FROM v6 AS vv(b, a, c)", 13002, "vwr")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "view alias leak: {err}");
}

/// R6-2: `ARRAY(SELECT …)` over user tables must not be erased to
/// NULL by the pg_compat rewrite before the privilege check; a role
/// without SELECT gets an error (42501 or unsupported), never rows.
#[test]
fn r6_array_subquery_over_user_tables_not_erased() {
    let e = seeded();
    e.execute("CREATE ROLE cbr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT (a) ON t TO cbr").unwrap();
    for sql in [
        "SELECT ARRAY(SELECT b FROM t)",
        "SELECT unnest(ARRAY(SELECT b FROM t))",
        "SELECT a FROM t WHERE a = ANY (ARRAY(SELECT a FROM t WHERE b = 'x'))",
    ] {
        let err = e.execute_as_user(sql, 13101, "cbr").unwrap_err();
        assert!(
            matches!(sqlstate(&err), "42501" | "0A000"),
            "ARRAY subquery must not execute unchecked {sql}: {err}"
        );
    }
    // Catalog-only ARRAY subqueries keep the psql-describe degrade.
    e.execute("SELECT array_to_string(ARRAY(SELECT relname FROM pg_class), ',')")
        .unwrap();
}

/// R6-3: pg_stat_statements (cross-user statement statistics) is
/// superuser-only, like pg_authid/pg_shadow.
#[test]
fn r6_pg_stat_statements_superuser_only() {
    let e = seeded();
    e.execute("CREATE ROLE cbr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let err = e
        .execute_as_user("SELECT * FROM pg_stat_statements", 13201, "cbr")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    e.execute("SELECT * FROM pg_stat_statements").unwrap();
}

/// R6-4: ALTER ROLE … SET/RESET (a no-op here) still requires
/// self/superuser/role-admin — not any login role.
#[test]
fn r6_alter_role_set_requires_self_or_admin() {
    let e = seeded();
    e.execute("CREATE ROLE cbr LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE other LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    let err = e
        .execute_as_user(
            "ALTER ROLE cbr SET statement_timeout = '1s'",
            13301,
            "other",
        )
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    // Self and superuser forms stay accepted.
    e.execute_as_user("ALTER ROLE cbr SET statement_timeout = '1s'", 13302, "cbr")
        .unwrap();
    e.execute("ALTER ROLE cbr SET statement_timeout = '2s'")
        .unwrap();
}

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
    for sql in [
        "SET is_superuser = off",
        "RESET is_superuser",
        "SELECT set_config('is_superuser', 'off', false)",
    ] {
        let err = e.execute(sql).unwrap_err();
        assert!(
            matches!(err, Error::ParameterCannotBeChanged(_)),
            "{sql}: {err:?}"
        );
    }
    // No pg_settings row, matching PostgreSQL.
    assert!(rows_text(
        &e.execute("SELECT setting FROM pg_settings WHERE name = 'is_superuser'")
            .unwrap()
    )
    .is_empty());
}
