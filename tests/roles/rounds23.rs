use super::*;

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
