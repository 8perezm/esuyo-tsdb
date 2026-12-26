use super::*;

pub(super) fn sqlstate(e: &Error) -> &'static str {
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

pub(super) fn rows_text(r: &QueryResult) -> Vec<Vec<Option<String>>> {
    match r {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

/// Fresh in-memory engine with one table owned by the bootstrap user.
pub(super) fn seeded() -> Engine {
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

pub(super) fn pg_config(auth: AuthMode) -> PgConfig {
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
