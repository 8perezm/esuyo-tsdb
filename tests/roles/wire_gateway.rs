use super::*;

pub(super) async fn connect_as(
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
        payload.extend_from_slice(b"user\0reader\0");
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

// ---------------------------------------------------------------------
// #620: every server-path operation keys on the executing session's
// real client identity, on every route. BACKUP TO (the #620 bypass:
// engine dispatch skipped its privilege check and the pg layer
// compared the startup login, which through the gateway is the
// bootstrap backend user) and the tier statements (operator tier
// roots; owner-or-superuser rule) are locked here at engine level;
// the gateway route is locked by `gateway_backup_requires_superuser_client`.
// ---------------------------------------------------------------------

#[test]
fn server_path_ops_follow_real_client_identity() {
    use esuyo_tsdb::EngineOptions;

    let dir = tempfile::tempdir().expect("tempdir");
    let hot = dir.path().join("hot");
    let warm = dir.path().join("warm");
    std::fs::create_dir_all(&warm).expect("warm dir");
    // Replication state attached so online BACKUP TO can run
    // (a plain library engine refuses it with E42804).
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{ReplConfig, ReplState};
    let rcfg = ReplConfig {
        node_id: "path-ops-test".to_string(),
        initial_role: Some(Role::Leader),
        ack_mode: esuyo_tsdb::AckMode::Local,
        ..Default::default()
    };
    let rstate = ReplState::new(hot.clone(), rcfg).expect("repl state");
    let _ = rstate.set_role(Role::Leader);
    let e = Engine::open_with_options(
        &hot,
        EngineOptions {
            tiers: vec![("warm".to_string(), warm)],
            replication: Some(Arc::clone(&rstate)),
            ..Default::default()
        },
    )
    .expect("tiered engine");
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .unwrap();
    e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1.5)")
        .unwrap();
    e.execute("CREATE ROLE analyst LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("CREATE ROLE boss LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT, INSERT ON t TO analyst").unwrap();

    let parent = dir.path().join("backups");
    std::fs::create_dir_all(&parent).expect("backup parent");
    let lit = |p: &std::path::Path| format!("'{}'", p.display());

    // BACKUP TO as analyst (embedded as-user): refused 42501 at the
    // engine, destination never created. Pre-#620 the dispatch
    // branch skipped check_plan_privileges and this succeeded.
    let dest = parent.join("analyst-dest");
    let err = e
        .execute_as_user(&format!("BACKUP TO {}", lit(&dest)), 9911, "analyst")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "analyst BACKUP: {err}");
    assert!(!dest.exists(), "analyst BACKUP created its destination");

    // #631: an absent identity (registered as "") is unprivileged —
    // never the bootstrap superuser — at the engine too.
    let anon_dest = parent.join("anon-dest");
    let err = e
        .execute_as_user(&format!("BACKUP TO {}", lit(&anon_dest)), 9913, "")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "absent-identity BACKUP: {err}");
    assert!(
        !anon_dest.exists(),
        "absent-identity BACKUP created its destination"
    );

    // Bootstrap (embedded, owns the process) and a SUPERUSER catalog
    // role both still back up: identity, not the login name.
    let boot_dest = parent.join("boot-dest");
    e.execute(&format!("BACKUP TO {}", lit(&boot_dest)))
        .unwrap();
    assert!(boot_dest.join(".esuyo-backup-manifest").exists());
    let boss_dest = parent.join("boss-dest");
    e.execute_as_user(&format!("BACKUP TO {}", lit(&boss_dest)), 9912, "boss")
        .unwrap();
    assert!(boss_dest.join(".esuyo-backup-manifest").exists());

    // Tier roots: MOVE PARTITION writes under the operator's tier
    // root. The owner of every table on the date may move it;
    // a non-owner (even with table privileges) may not, and the
    // global tier statements are superuser-only.
    e.execute("ALTER TABLE t OWNER TO analyst").unwrap();
    e.execute_as_user("MOVE PARTITION '2026-12-11' TO TIER warm", 9911, "analyst")
        .unwrap();
    e.execute("CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .unwrap();
    e.execute("INSERT INTO u VALUES ('2026-12-11 11:00:00', 'B', 2.5)")
        .unwrap();
    let err = e
        .execute_as_user("MOVE PARTITION '2026-12-11' TO TIER warm", 9911, "analyst")
        .unwrap_err();
    assert_eq!(sqlstate(&err), "42501", "non-owner move: {err}");
    for sql in ["SHOW TIERS", "SET TIER POLICY warm AFTER '30 days'"] {
        let err = e.execute_as_user(sql, 9911, "analyst").unwrap_err();
        assert_eq!(sqlstate(&err), "42501", "{sql}: {err}");
    }
    // Superuser still sees tiers.
    e.execute_as_user("SHOW TIERS", 9912, "boss").unwrap();
}

/// #620 gateway route: a non-superuser catalog client authenticated
/// through esuyo-gateway (backend login = bootstrap superuser,
/// client identity via FLOOR rebase) must not BACKUP TO a server
/// path, while the bootstrap superuser through the same gateway
/// still can.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gateway_backup_requires_superuser_client() {
    use esuyo_tsdb::gateway::{start as gw_start, GatewayConfig, NodeSpec};
    use esuyo_tsdb::repl::net::{start_node, NodeConfig};
    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{AckMode, EngineOptions, ReplConfig, ReplState};

    let secret = b"roles-gw620-secret".to_vec();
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
        .execute("CREATE ROLE writer LOGIN PASSWORD 'Writer!Passw0rd1'")
        .unwrap();
    engine
        .execute("GRANT SELECT, INSERT ON t TO writer")
        .unwrap();
    engine
        .execute("CREATE ROLE reader LOGIN PASSWORD 'Reader!Passw0rd1'")
        .unwrap();
    engine.execute("GRANT SELECT ON t TO reader").unwrap();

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

    let bdir = tempfile::tempdir().expect("backup parent");
    let lit = |p: &std::path::Path| format!("'{}'", p.display());
    let mut cases = 0u32;

    // Writer (has write privilege, so the gateway forwards):
    // BACKUP TO and COPY TO a file both refused 42501 at the
    // executing node, no destination created.
    let writer = connect_as(gw_addr, "writer", "Writer!Passw0rd1")
        .await
        .expect("writer login");
    for (label, sql, dest) in [
        (
            "writer BACKUP",
            format!("BACKUP TO {}", lit(&bdir.path().join("w-bkp"))),
            bdir.path().join("w-bkp"),
        ),
        (
            "writer COPY TO file",
            format!("COPY t TO {}", lit(&bdir.path().join("w-copy.csv"))),
            bdir.path().join("w-copy.csv"),
        ),
    ] {
        cases += 1;
        let err = writer.simple_query(&sql).await.unwrap_err();
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("42501"),
            "{label}: {err}"
        );
        assert!(!dest.exists(), "{label} created {dest:?}");
    }
    drop(writer);

    // Reader (no write privilege): BACKUP refused 42501 as well
    // (gateway read-only refusal or backend superuser check).
    let reader = connect_as(gw_addr, "reader", "Reader!Passw0rd1")
        .await
        .expect("reader login");
    cases += 1;
    let rdest = bdir.path().join("r-bkp");
    let err = reader
        .simple_query(&format!("BACKUP TO {}", lit(&rdest)))
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("42501"), "{err}");
    assert!(!rdest.exists(), "reader BACKUP created its destination");
    drop(reader);

    // Bootstrap superuser through the same gateway: BACKUP works.
    cases += 1;
    let boot_dest = bdir.path().join("boot-bkp");
    let boot = connect_as(gw_addr, "esuyo", "gwbootpw")
        .await
        .expect("gateway bootstrap login");
    boot.simple_query(&format!("BACKUP TO {}", lit(&boot_dest)))
        .await
        .expect("bootstrap BACKUP via gateway");
    assert!(
        boot_dest.join(".esuyo-backup-manifest").exists(),
        "bootstrap BACKUP manifest missing"
    );
    drop(boot);

    // #631: a startup packet with no `user` is refused at the
    // gateway too (28000), never defaulted to a superuser.
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        cases += 1;
        let mut stream = tokio::net::TcpStream::connect(gw_addr)
            .await
            .expect("raw connect");
        let mut body = Vec::new();
        body.extend_from_slice(&196608i32.to_be_bytes());
        body.extend_from_slice(b"database\0esuyo\0\0");
        let mut pkt = Vec::new();
        pkt.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        pkt.extend_from_slice(&body);
        stream.write_all(&pkt).await.expect("raw startup write");
        // Cleartext gateway: first an AuthenticationCleartextPassword
        // request ('R'), then the gateway refuses the empty role
        // (28000) after the password round — never a default user.
        let mut head = [0u8; 5];
        tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut head))
            .await
            .expect("raw reply timeout")
            .expect("raw reply read");
        assert_eq!(head[0], b'R', "expected cleartext auth request");
        let alen = i32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
        let mut abody = vec![0u8; alen.saturating_sub(4)];
        if !abody.is_empty() {
            stream.read_exact(&mut abody).await.expect("auth body read");
        }
        let mut pw = Vec::new();
        pw.extend_from_slice(b"anything\0");
        let mut ppkt = vec![b'p'];
        ppkt.extend_from_slice(&((pw.len() + 4) as i32).to_be_bytes());
        ppkt.extend_from_slice(&pw);
        stream.write_all(&ppkt).await.expect("password write");
        tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut head))
            .await
            .expect("raw reply timeout")
            .expect("raw reply read");
        assert_eq!(head[0], b'E', "gateway no-user startup must be refused");
        let len = i32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
        let mut rest = vec![0u8; len.saturating_sub(4)];
        if !rest.is_empty() {
            stream.read_exact(&mut rest).await.expect("raw body read");
        }
        // The gateway's cleartext auth-failure template is 28P01
        // (indistinguishable from a wrong password); the refusal
        // itself — never a default identity — is the contract.
        let text = String::from_utf8_lossy(&rest);
        assert!(
            text.contains("28P01") || text.contains("28000"),
            "gateway no-user refusal must be an auth failure: {text:?}"
        );
        assert!(
            text.contains("user \"\""),
            "refusal must name no user: {text:?}"
        );
    }

    eprintln!("620 gateway cases examined: N={cases}");
    assert_eq!(cases, 5);
    gw.shutdown().await;
    drop(pg);
}
