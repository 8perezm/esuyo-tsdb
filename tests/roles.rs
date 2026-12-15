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
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'alicepw'")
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
    assert!(e.verify_role_cleartext("alice", b"alicepw"));
    assert!(!e.verify_role_cleartext("alice", b"wrong"));
    assert!(e.role_scram_parts("alice").is_some());
    assert!(e.role_md5_hex("alice").is_some());
    // only verifiers are stored: the SCRAM verifier must not contain
    // the plaintext password.
    let def = e.role_def("alice").unwrap();
    let verifier = def.pg_verifier().unwrap();
    assert!(verifier.starts_with("SCRAM-SHA-256$"), "{verifier}");
    assert!(!verifier.contains("alicepw"));
    // password change takes effect immediately
    e.execute("ALTER ROLE alice PASSWORD 'newpw'").unwrap();
    assert!(!e.verify_role_cleartext("alice", b"alicepw"));
    assert!(e.verify_role_cleartext("alice", b"newpw"));
    // PASSWORD NULL clears the verifier (passwordless role)
    e.execute("ALTER ROLE alice PASSWORD NULL").unwrap();
    assert!(!e.verify_role_cleartext("alice", b"newpw"));
    assert!(e.role_scram_parts("alice").is_none());
    // valid-until in the past blocks login
    e.execute("CREATE ROLE carol LOGIN PASSWORD 'pw' VALID UNTIL '2000-01-01 00:00:00'")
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
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'pw'").unwrap();
    e.execute("CREATE ROLE bob LOGIN PASSWORD 'pw'").unwrap();
    e.execute("CREATE ROLE root2 LOGIN SUPERUSER PASSWORD 'pw'")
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
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'pw'").unwrap();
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
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'pw'").unwrap();
    e.execute("CREATE ROLE bob LOGIN PASSWORD 'pw'").unwrap();
    // alice creates her own table and owns it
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
    e.execute("CREATE ROLE onlysuper LOGIN SUPERUSER PASSWORD 'pw'")
        .unwrap();
    // bootstrap 'esuyo' also exists as superuser; drop onlysuper freely
    e.execute("DROP ROLE onlysuper").unwrap();
}

#[test]
fn membership_set_role_and_identity() {
    let e = seeded();
    e.execute("CREATE ROLE analyst NOLOGIN").unwrap();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'pw'").unwrap();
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
    // SET SESSION AUTHORIZATION is superuser-only
    let err = e
        .execute_as_user("SET SESSION AUTHORIZATION bob", 9401, "alice")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "{err}");
    e.execute_as_user("SET SESSION AUTHORIZATION other", 9402, "esuyo")
        .unwrap();
}

#[test]
fn catalog_views_have_real_rows() {
    let e = seeded();
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'pw'").unwrap();
    e.execute("GRANT SELECT ON t TO alice").unwrap();
    let r = e
        .execute("SELECT rolname, rolsuper, rolcanlogin FROM pg_roles ORDER BY rolname")
        .unwrap();
    let rows = rows_text(&r);
    let names: Vec<&str> = rows.iter().filter_map(|r| r[0].as_deref()).collect();
    assert!(names.contains(&"alice"), "pg_roles: {rows:?}");
    assert!(names.contains(&"esuyo"), "pg_roles bootstrap row: {rows:?}");
    // alice (non-superuser session) never sees verifier material
    let r = e
        .execute_as_user(
            "SELECT count(*) FROM pg_authid WHERE rolpassword IS NOT NULL",
            9501,
            "alice",
        )
        .unwrap();
    let rows = rows_text(&r);
    assert_eq!(rows[0][0].as_deref(), Some("0"), "masked: {rows:?}");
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
    e.execute("CREATE ROLE colr LOGIN PASSWORD 'pw'").unwrap();
    e.execute("GRANT SELECT (a) ON t TO colr").unwrap();
    let r = e
        .execute("SELECT a.attacl FROM pg_attribute a, pg_class c WHERE a.attrelid = c.oid AND c.relname = 't' AND a.attname = 'a'")
        .unwrap();
    let attacl = rows_text(&r)[0][0].clone().unwrap_or_default();
    assert!(attacl.contains("colr=r/esuyo"), "attacl: {attacl}");
}

#[test]
fn persistence_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = Engine::open(dir.path()).unwrap();
        e.execute("CREATE TABLE t (a LONG)").unwrap();
        e.execute("CREATE ROLE alice LOGIN PASSWORD 'pw'").unwrap();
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
    e.execute("CREATE ROLE alice LOGIN PASSWORD 'pw' CONNECTION LIMIT 1")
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
            .execute("CREATE ROLE alice LOGIN PASSWORD 'alicepw'")
            .unwrap();
        engine.execute("GRANT SELECT ON t TO alice").unwrap();
        let server: ServerHandle = pg_start(engine.clone(), pg_config(auth))
            .await
            .expect("pg start");
        let addr = server.local_addr();

        // alice logs in with her own password and is enforced
        let alice = connect_as(addr, "alice", "alicepw")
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_trust_requires_login_role() {
    let engine = Arc::new(seeded());
    engine
        .execute("CREATE ROLE reader LOGIN PASSWORD 'pw'")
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
        },
    )
    .await
    .expect("replica node");

    leader.execute("CREATE TABLE t (a LONG)").unwrap();
    leader
        .execute("CREATE ROLE alice LOGIN PASSWORD 'pw'")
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
        .execute("CREATE ROLE reader LOGIN PASSWORD 'readerpw'")
        .unwrap();
    engine.execute("GRANT SELECT ON t TO reader").unwrap();
    engine
        .execute("CREATE ROLE writer LOGIN PASSWORD 'writerpw'")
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
    let reader = connect_as(gw_addr, "reader", "readerpw")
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
    drop(reader);

    // writer role: INSERT works through the gateway
    let writer = connect_as(gw_addr, "writer", "writerpw")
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

    drop(gw);
    drop(pg);
}
