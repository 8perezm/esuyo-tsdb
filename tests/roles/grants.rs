use super::*;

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
    // #616 (supersedes the old "corrupt .roles must not brick
    // startup (empty catalog)" expectation, which was the bug): a
    // corrupt `.roles` recovers from the verified `.roles.bak`
    // copy, so alice survives; with no verified source left, open
    // refuses instead of starting with an empty catalog.
    std::fs::write(dir.path().join(".roles"), b"not a catalog at all\n").unwrap();
    let e2 = Engine::open(dir.path()).unwrap();
    assert!(
        e2.role_can_login("alice"),
        "#616: corrupt .roles must recover from verified .roles.bak, not start empty"
    );
    drop(e2);
    let _ = std::fs::remove_file(dir.path().join(".roles.bak"));
    std::fs::write(dir.path().join(".roles"), b"not a catalog at all\n").unwrap();
    match Engine::open(dir.path()) {
        Ok(_) => panic!("#616: open must refuse with no verified .roles source"),
        Err(e) => assert!(e.to_string().contains(".roles"), "{e}"),
    }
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
