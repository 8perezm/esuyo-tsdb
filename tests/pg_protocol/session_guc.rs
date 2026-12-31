use super::*;

// ---------------------------------------------------------------------------
// Session statements + transactions
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn set_show_reset_and_discard() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    client
        .batch_execute("SET application_name = 'myapp'")
        .await
        .expect("set app");
    let rows = client
        .query("SHOW application_name", &[])
        .await
        .expect("show app");
    assert_eq!(rows[0].get::<_, String>(0), "myapp");

    client
        .batch_execute("SET TimeZone TO 'Europe/Berlin'")
        .await
        .expect("set tz");
    let rows = client.query("SHOW timezone", &[]).await.expect("show tz");
    assert_eq!(rows[0].get::<_, String>(0), "Europe/Berlin");

    // Defaults for known parameters.
    let rows = client
        .query("SHOW server_version", &[])
        .await
        .expect("show version");
    assert!(rows[0].get::<_, String>(0).starts_with("16.0"));

    // Unknown parameter -> 42704.
    let err = client
        .query("SHOW no_such_param", &[])
        .await
        .expect_err("unknown show");
    assert_eq!(db_code(&err).as_deref(), Some("42704"));

    // RESET restores the default; DISCARD ALL clears session state.
    client
        .batch_execute("RESET timezone")
        .await
        .expect("reset tz");
    let rows = client
        .query("SHOW timezone", &[])
        .await
        .expect("show timezone");
    assert_eq!(rows[0].get::<_, String>(0), "UTC");
    client.batch_execute("DISCARD ALL").await.expect("discard");
    // Limits-batch: application_name now has a registered default
    // (""), as in PostgreSQL, so DISCARD ALL restores the empty
    // default instead of making SHOW fail. The session value
    // ('myapp') is still forgotten.
    let rows = client
        .query("SHOW application_name", &[])
        .await
        .expect("show app after discard");
    assert_eq!(
        rows[0].get::<_, String>(0),
        "",
        "application_name forgotten after DISCARD ALL"
    );

    // SHOW ALL lists known settings.
    let rows = client.query("SHOW ALL", &[]).await.expect("show all");
    let names: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    assert!(names.contains(&"server_version".to_string()), "{names:?}");
    handle.shutdown().await;
}

/// #176: `set_config` values are per-session state. Two connections
/// interleaved see only their own values; `DISCARD ALL` / `RESET ALL`
/// / `RESET name` clear them (for that session only); the
/// transaction-local form reverts at COMMIT/ROLLBACK and at
/// savepoint rollback; a plain in-transaction set rolls back too.
#[tokio::test(flavor = "multi_thread")]
async fn set_config_is_per_session_and_cleared_by_discard_reset() {
    let engine = seeded_engine();
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;
    let mut a = connect_ok(addr, "esuyo", None).await;
    let mut b = connect_ok(addr, "esuyo", None).await;

    async fn setting(client: &mut Client, name: &str) -> Option<String> {
        let rows = client
            .query(&format!("SELECT current_setting('{name}', true)"), &[])
            .await
            .expect("current_setting probe");
        rows[0].get::<_, Option<String>>(0)
    }
    async fn show(client: &mut Client, name: &str) -> String {
        let rows = client
            .query(&format!("SHOW {name}"), &[])
            .await
            .expect("SHOW probe");
        rows[0].get::<_, String>(0)
    }

    // Isolation: interleaved writes on two connections, N=10 trials.
    // Each connection must only ever read its own value.
    for i in 0..10 {
        a.query(
            &format!("SELECT set_config('sess176.answer', 'A-{i}', false)"),
            &[],
        )
        .await
        .expect("A set_config");
        // B legitimately still holds its own previous-trial value;
        // the assertion is that it is never A's current value.
        let expected_b = if i == 0 {
            None
        } else {
            Some(format!("B-{}", i - 1))
        };
        assert_eq!(
            setting(&mut b, "sess176.answer").await,
            expected_b,
            "trial {i}: B must not see A's value before setting its own"
        );
        b.query(
            &format!("SELECT set_config('sess176.answer', 'B-{i}', false)"),
            &[],
        )
        .await
        .expect("B set_config");
        assert_eq!(
            setting(&mut a, "sess176.answer").await.as_deref(),
            Some(format!("A-{i}").as_str()),
            "trial {i}: A reads its own value"
        );
        assert_eq!(
            setting(&mut b, "sess176.answer").await.as_deref(),
            Some(format!("B-{i}").as_str()),
            "trial {i}: B reads its own value"
        );
    }
    // SHOW on the wire follows the same per-session values.
    assert_eq!(show(&mut a, "sess176.answer").await, "A-9");
    assert_eq!(show(&mut b, "sess176.answer").await, "B-9");

    // DISCARD ALL on A forgets A's values (incl. application_name via
    // set_config) and leaves B untouched.
    a.query("SELECT set_config('application_name', 'poolA', false)", &[])
        .await
        .expect("A set appname");
    a.batch_execute("DISCARD ALL").await.expect("A discard");
    // Custom dotted GUCs stay defined at "" after DISCARD ALL
    // (PostgreSQL placeholder semantics, measured on PG 18.7).
    assert_eq!(setting(&mut a, "sess176.answer").await.as_deref(), Some(""));
    assert_eq!(
        setting(&mut a, "application_name").await.as_deref(),
        Some("")
    );
    assert_eq!(
        setting(&mut b, "sess176.answer").await.as_deref(),
        Some("B-9"),
        "B survives A's DISCARD ALL"
    );

    // Negative control: A can set again after DISCARD and reads it back.
    a.query("SELECT set_config('sess176.answer', 'Aback', false)", &[])
        .await
        .expect("A set again");
    assert_eq!(
        setting(&mut a, "sess176.answer").await.as_deref(),
        Some("Aback")
    );

    // RESET name clears just that name; RESET ALL clears the rest.
    b.batch_execute("RESET sess176.answer")
        .await
        .expect("B reset name");
    assert_eq!(setting(&mut b, "sess176.answer").await.as_deref(), Some(""));
    a.batch_execute("RESET ALL").await.expect("A reset all");
    assert_eq!(setting(&mut a, "sess176.answer").await.as_deref(), Some(""));

    // Transaction-local form: visible inside the block, reverts at
    // COMMIT to the session value; savepoint rollback undoes it too.
    a.query("SELECT set_config('sess176.answer', 'SESS', false)", &[])
        .await
        .expect("A session set");
    a.batch_execute("BEGIN").await.expect("begin");
    a.query("SELECT set_config('sess176.answer', 'LOCAL', true)", &[])
        .await
        .expect("A local set");
    assert_eq!(
        setting(&mut a, "sess176.answer").await.as_deref(),
        Some("LOCAL")
    );
    a.batch_execute("SAVEPOINT sp176").await.expect("savepoint");
    a.query("SELECT set_config('sess176.answer', 'SPLOCAL', true)", &[])
        .await
        .expect("A sp local set");
    a.batch_execute("ROLLBACK TO SAVEPOINT sp176")
        .await
        .expect("rollback to savepoint");
    assert_eq!(
        setting(&mut a, "sess176.answer").await.as_deref(),
        Some("LOCAL"),
        "savepoint rollback restores the pre-savepoint local value"
    );
    a.batch_execute("COMMIT").await.expect("commit");
    assert_eq!(
        setting(&mut a, "sess176.answer").await.as_deref(),
        Some("SESS"),
        "local value reverts at COMMIT"
    );

    // A plain (session) set inside a rolled-back transaction reverts.
    a.batch_execute("BEGIN").await.expect("begin 2");
    a.query("SELECT set_config('sess176.answer', 'INTX', false)", &[])
        .await
        .expect("A in-tx set");
    a.batch_execute("ROLLBACK").await.expect("rollback");
    assert_eq!(
        setting(&mut a, "sess176.answer").await.as_deref(),
        Some("SESS"),
        "in-transaction session set reverts on ROLLBACK"
    );

    // pg_settings follows the session value too (no cross-session leak).
    let rows = b
        .query(
            "SELECT setting FROM pg_settings WHERE name = 'application_name'",
            &[],
        )
        .await
        .expect("pg_settings probe");
    assert_eq!(rows[0].get::<_, String>(0), "");
    handle.shutdown().await;
}

/// #182: a wire `SET LOCAL <custom>` outside a transaction block is
/// a no-op for the value (25P01 warning, #670: PostgreSQL 18.7
/// measured 25P01 here, not 25001), but the custom (dotted)
/// placeholder becomes DEFINED at its boot value `""`, so
/// `current_setting(x, true)` reads `''`, not NULL — matching
/// PostgreSQL 18.7. A truly unknown name still reads NULL, and an
/// in-transaction `SET LOCAL` still reverts to `''` at COMMIT.
#[tokio::test(flavor = "multi_thread")]
async fn wire_set_local_outside_tx_defines_custom_placeholder() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    async fn setting(client: &Client, name: &str) -> Option<String> {
        let rows = client
            .query(&format!("SELECT current_setting('{name}', true)"), &[])
            .await
            .expect("current_setting probe");
        rows[0].get::<_, Option<String>>(0)
    }

    // Outside a transaction: defined at "", value does not apply.
    client
        .batch_execute("SET LOCAL rev182.out = 'X'")
        .await
        .expect("set local outside tx");
    assert_eq!(
        setting(&client, "rev182.out").await.as_deref(),
        Some(""),
        "SET LOCAL outside a transaction defines the placeholder at its boot value"
    );

    // Inside a transaction: applies, then reverts to the boot value.
    client.batch_execute("BEGIN").await.expect("begin");
    client
        .batch_execute("SET LOCAL rev182.in = 'V'")
        .await
        .expect("set local in tx");
    assert_eq!(setting(&client, "rev182.in").await.as_deref(), Some("V"));
    client.batch_execute("COMMIT").await.expect("commit");
    assert_eq!(
        setting(&client, "rev182.in").await.as_deref(),
        Some(""),
        "in-transaction SET LOCAL reverts at COMMIT to the boot value, not NULL"
    );

    // A name never defined still yields NULL with missing_ok.
    assert_eq!(setting(&client, "rev182.never").await, None);
    handle.shutdown().await;
}

/// `DISCARD ALL` resets the session identity to the login user
/// (pooler reset semantics), enforcement included; `RESET ALL`
/// leaves the role alone; `SET LOCAL ROLE` applies only inside
/// its transaction; a plain `SET ROLE` inside a transaction
/// reverts on ROLLBACK.
#[tokio::test(flavor = "multi_thread")]
async fn discard_all_resets_role_identity() {
    let engine = seeded_engine();
    engine
        .execute("CREATE ROLE plain LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .expect("create plain");
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    async fn identity(client: &mut Client) -> (String, String) {
        let rows = client
            .query("SELECT current_user, session_user", &[])
            .await
            .expect("identity probe");
        (rows[0].get::<_, String>(0), rows[0].get::<_, String>(1))
    }

    // SET ROLE plain: the ungranted table is unreadable.
    client
        .batch_execute("SET ROLE plain")
        .await
        .expect("set role");
    assert_eq!(
        identity(&mut client).await,
        ("plain".to_string(), "esuyo".to_string())
    );
    let err = client
        .query("SELECT px FROM trades", &[])
        .await
        .expect_err("plain must not read trades");
    assert_eq!(db_code(&err).as_deref(), Some("42501"));
    // DISCARD ALL restores the login identity, enforcement included.
    client.batch_execute("DISCARD ALL").await.expect("discard");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    client
        .query("SELECT px FROM trades", &[])
        .await
        .expect("login user reads trades again");
    // Same for SET SESSION AUTHORIZATION.
    client
        .batch_execute("SET SESSION AUTHORIZATION plain")
        .await
        .expect("set session auth");
    assert_eq!(
        identity(&mut client).await,
        ("plain".to_string(), "plain".to_string())
    );
    client
        .batch_execute("DISCARD ALL")
        .await
        .expect("discard 2");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    // RESET ALL leaves the assumed role in place.
    client
        .batch_execute("SET ROLE plain")
        .await
        .expect("set role 2");
    client.batch_execute("RESET ALL").await.expect("reset all");
    assert_eq!(
        identity(&mut client).await,
        ("plain".to_string(), "esuyo".to_string())
    );
    client
        .batch_execute("RESET ROLE")
        .await
        .expect("reset role");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    // SET LOCAL ROLE applies inside its block only (commit).
    client.batch_execute("BEGIN").await.expect("begin");
    client
        .batch_execute("SET LOCAL ROLE plain")
        .await
        .expect("set local role");
    assert_eq!(
        identity(&mut client).await,
        ("plain".to_string(), "esuyo".to_string())
    );
    client.batch_execute("COMMIT").await.expect("commit");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    // SET LOCAL ROLE reverts on rollback too.
    client.batch_execute("BEGIN").await.expect("begin 2");
    client
        .batch_execute("SET LOCAL ROLE plain")
        .await
        .expect("set local role 2");
    client.batch_execute("ROLLBACK").await.expect("rollback");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    // Plain SET ROLE inside a block reverts on rollback.
    client.batch_execute("BEGIN").await.expect("begin 3");
    client
        .batch_execute("SET ROLE plain")
        .await
        .expect("set role 3");
    assert_eq!(
        identity(&mut client).await,
        ("plain".to_string(), "esuyo".to_string())
    );
    client.batch_execute("ROLLBACK").await.expect("rollback 2");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    // DISCARD ALL inside a block is refused (25001); the block's
    // rollback still restores the pre-block identity.
    client.batch_execute("BEGIN").await.expect("begin 4");
    client
        .batch_execute("SET ROLE plain")
        .await
        .expect("set role 4");
    let err = client
        .batch_execute("DISCARD ALL")
        .await
        .expect_err("discard in tx must fail");
    assert_eq!(db_code(&err).as_deref(), Some("25001"));
    client.batch_execute("ROLLBACK").await.expect("rollback 3");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    // SET LOCAL ROLE outside a block has no lasting effect.
    client
        .batch_execute("SET LOCAL ROLE plain")
        .await
        .expect("set local outside tx");
    assert_eq!(
        identity(&mut client).await,
        ("esuyo".to_string(), "esuyo".to_string())
    );
    handle.shutdown().await;
}

/// #167: `DISCARD ALL` deallocates every named prepared statement
/// on the connection (a later Bind fails 26000, as PostgreSQL),
/// clears the session's `currval`/`lastval` state (55000 until the
/// next `nextval`), and `DEALLOCATE ALL` / `DEALLOCATE <name>` /
/// `DISCARD SEQUENCES` do the same for their slice. Another
/// connection's statements and sequence state are untouched, and a
/// statement parsed *after* the discard works (negative controls).
/// Raw extended protocol: real clients re-prepare silently and
/// would hide a surviving statement.
#[tokio::test(flavor = "multi_thread")]
async fn discard_all_deallocates_statements_and_clears_currval() {
    let engine = seeded_engine();
    engine
        .execute("CREATE TABLE seq167 (ts TIMESTAMP, id SERIAL, note TEXT)")
        .expect("create seq167");
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;
    let (mut a, _) = raw_connect(addr, "esuyo").await;
    let (mut b, _) = raw_connect(addr, "esuyo").await;

    async fn ext(stream: &mut TcpStream, frames: Vec<Vec<u8>>) -> Vec<(u8, Vec<u8>)> {
        let mut blob = Vec::new();
        for f in &frames {
            blob.extend_from_slice(f);
        }
        stream.write_all(&blob).await.expect("write ext");
        read_until_ready(stream).await
    }
    fn first_row(msgs: &[(u8, Vec<u8>)]) -> Vec<Option<String>> {
        msgs.iter()
            .find(|(k, _)| *k == b'D')
            .map(|(_, p)| decode_text_row(p))
            .unwrap_or_default()
    }
    fn err_text(msgs: &[(u8, Vec<u8>)]) -> String {
        msgs.iter()
            .find(|(k, _)| *k == b'E')
            .map(|(_, p)| parse_fields(p).get(&b'M').cloned().unwrap_or_default())
            .unwrap_or_default()
    }
    async fn bind_exec(stream: &mut TcpStream, stmt: &str) -> Vec<(u8, Vec<u8>)> {
        ext(
            stream,
            vec![
                bind_msg("", stmt, &[], &[], &[]),
                execute_msg("", 0),
                sync_msg(),
            ],
        )
        .await
    }
    async fn parse_named(stream: &mut TcpStream, name: &str, sql: &str) -> Vec<(u8, Vec<u8>)> {
        ext(stream, vec![parse_msg(name, sql, &[]), sync_msg()]).await
    }
    async fn simple_ok(stream: &mut TcpStream, sql: &str) {
        let msgs = raw_simple(stream, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {}", err_text(&msgs));
    }
    async fn simple_row(stream: &mut TcpStream, sql: &str) -> Vec<Option<String>> {
        let msgs = raw_simple(stream, sql).await;
        assert_eq!(error_code(&msgs), None, "{sql}: {}", err_text(&msgs));
        first_row(&msgs)
    }
    async fn simple_err(stream: &mut TcpStream, sql: &str) -> (Option<String>, String) {
        let msgs = raw_simple(stream, sql).await;
        (error_code(&msgs), err_text(&msgs))
    }

    // Both connections prepare a named statement and advance the
    // sequence, so we can prove A's discard leaves B untouched.
    for (stream, name) in [(&mut a, "sa167"), (&mut b, "sb167")] {
        let msgs = parse_named(stream, name, "SELECT 7").await;
        assert_eq!(error_code(&msgs), None, "parse {name}");
        let msgs = bind_exec(stream, name).await;
        assert_eq!(first_row(&msgs)[0].as_deref(), Some("7"));
        assert!(simple_row(stream, "SELECT nextval('seq167_id_seq')").await[0].is_some());
    }
    let b_currval = simple_row(&mut b, "SELECT currval('seq167_id_seq')").await;
    let b_lastval = simple_row(&mut b, "SELECT lastval()").await;
    assert!(b_currval[0].is_some() && b_lastval[0].is_some());

    // DISCARD ALL on A: named statement gone (26000), currval and
    // lastval undefined (55000 with PostgreSQL's texts).
    simple_ok(&mut a, "DISCARD ALL").await;
    let msgs = bind_exec(&mut a, "sa167").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("26000"));
    assert_eq!(
        err_text(&msgs),
        "prepared statement \"sa167\" does not exist"
    );
    let (code, text) = simple_err(&mut a, "SELECT currval('seq167_id_seq')").await;
    assert_eq!(code.as_deref(), Some("55000"));
    assert_eq!(
        text,
        "currval of sequence \"seq167_id_seq\" is not yet defined in this session"
    );
    let (code, text) = simple_err(&mut a, "SELECT lastval()").await;
    assert_eq!(code.as_deref(), Some("55000"));
    assert_eq!(text, "lastval is not yet defined in this session");

    // Negative control 1: B's statement and sequence state survive.
    let msgs = bind_exec(&mut b, "sb167").await;
    assert_eq!(error_code(&msgs), None, "B statement must survive");
    assert_eq!(first_row(&msgs)[0].as_deref(), Some("7"));
    assert_eq!(
        simple_row(&mut b, "SELECT currval('seq167_id_seq')").await,
        b_currval
    );
    assert_eq!(simple_row(&mut b, "SELECT lastval()").await, b_lastval);

    // Negative control 2: A's sequence continues (not reset), a
    // statement parsed after the discard works.
    let v_after: i64 = simple_row(&mut a, "SELECT nextval('seq167_id_seq')").await[0]
        .as_deref()
        .unwrap()
        .parse()
        .expect("nextval after discard");
    let v_before: i64 = b_currval[0].as_deref().unwrap().parse().expect("b currval");
    assert!(
        v_after > v_before,
        "sequence continues: {v_after} > {v_before}"
    );
    assert_eq!(
        simple_row(&mut a, "SELECT currval('seq167_id_seq')").await[0]
            .as_deref()
            .unwrap()
            .parse::<i64>()
            .unwrap(),
        v_after
    );
    let msgs = parse_named(&mut a, "sa167", "SELECT 8").await;
    assert_eq!(error_code(&msgs), None);
    let msgs = bind_exec(&mut a, "sa167").await;
    assert_eq!(first_row(&msgs)[0].as_deref(), Some("8"));

    // DEALLOCATE ALL removes it again; DEALLOCATE <name> likewise;
    // DEALLOCATE of a missing name is 26000 (PostgreSQL), not a no-op.
    simple_ok(&mut a, "DEALLOCATE ALL").await;
    let msgs = bind_exec(&mut a, "sa167").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("26000"));
    let msgs = parse_named(&mut a, "sa167", "SELECT 9").await;
    assert_eq!(error_code(&msgs), None);
    simple_ok(&mut a, "DEALLOCATE sa167").await;
    let msgs = bind_exec(&mut a, "sa167").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("26000"));
    let (code, text) = simple_err(&mut a, "DEALLOCATE nosuch167").await;
    assert_eq!(code.as_deref(), Some("26000"));
    assert_eq!(text, "prepared statement \"nosuch167\" does not exist");

    // DISCARD SEQUENCES clears only the sequence session state.
    simple_ok(&mut a, "DISCARD SEQUENCES").await;
    let (code, _) = simple_err(&mut a, "SELECT lastval()").await;
    assert_eq!(code.as_deref(), Some("55000"));
    simple_ok(&mut a, "SELECT nextval('seq167_id_seq')").await;

    // The unnamed statement is deallocated by DISCARD ALL too.
    let msgs = parse_named(&mut a, "", "SELECT 10").await;
    assert_eq!(error_code(&msgs), None);
    let msgs = bind_exec(&mut a, "").await;
    assert_eq!(first_row(&msgs)[0].as_deref(), Some("10"));
    simple_ok(&mut a, "DISCARD ALL").await;
    let msgs = bind_exec(&mut a, "").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("26000"));

    handle.shutdown().await;
}

/// Transaction-boundary reconciliation of the frozen
/// `is_superuser` GUC: BEGIN / savepoint / SET LOCAL snapshots
/// restore users AND the GUC triple verbatim — a mid-transaction
/// `ALTER ROLE ... NOSUPERUSER` issued on a second connection
/// must not move the restored value — and `RESET ALL` leaves
/// role+GUC untouched. `current_setting` and `SHOW` must agree
/// at every step. Expectations measured against PostgreSQL 18.7.
#[tokio::test(flavor = "multi_thread")]
async fn is_superuser_guc_reconciled_on_wire() {
    let engine = seeded_engine();
    engine
        .execute("CREATE ROLE boss LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .expect("create boss");
    engine
        .execute("CREATE ROLE plain LOGIN NOSUPERUSER PASSWORD 'Str0ng!Passw0rd'")
        .expect("create plain");
    engine.execute("GRANT plain TO boss").expect("grant");
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;
    let mut admin = connect_ok(addr, "esuyo", None).await;

    async fn state(client: &mut Client) -> (String, String, String, String) {
        let rows = client
            .query(
                "SELECT current_user, session_user, current_setting('is_superuser')",
                &[],
            )
            .await
            .expect("state probe");
        let show = client
            .query("SHOW is_superuser", &[])
            .await
            .expect("show probe");
        (
            rows[0].get::<_, String>(0),
            rows[0].get::<_, String>(1),
            rows[0].get::<_, String>(2),
            show[0].get::<_, String>(0),
        )
    }
    async fn expect(client: &mut Client, cu: &str, su: &str, cs: &str, label: &str) {
        let got = state(client).await;
        assert_eq!(got.3, got.2, "{label}: SHOW agrees with current_setting");
        assert_eq!(
            (got.0.as_str(), got.1.as_str(), got.2.as_str()),
            (cu, su, cs),
            "{label}"
        );
    }
    async fn sql(client: &mut Client, stmt: &str) {
        client.batch_execute(stmt).await.expect(stmt);
    }
    async fn alter_boss(admin: &mut Client, sup: bool) {
        admin
            .batch_execute(&format!(
                "ALTER ROLE boss {}",
                if sup { "SUPERUSER" } else { "NOSUPERUSER" }
            ))
            .await
            .expect("alter boss");
    }

    // ROLLBACK restores the BEGIN capture despite a mid-tx ALTER.
    let mut c = connect_ok(addr, "boss", None).await;
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SET ROLE plain").await;
    expect(&mut c, "plain", "boss", "off", "tx set role").await;
    alter_boss(&mut admin, false).await;
    sql(&mut c, "ROLLBACK").await;
    expect(&mut c, "boss", "boss", "on", "tx rollback after alter").await;
    alter_boss(&mut admin, true).await;

    // ROLLBACK of SET SESSION AUTHORIZATION restores the BEGIN
    // session capture (RESET ROLE must not resurrect it).
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SET SESSION AUTHORIZATION plain").await;
    sql(&mut c, "ROLLBACK").await;
    expect(&mut c, "boss", "boss", "on", "tx rollback set auth").await;
    sql(&mut c, "SET ROLE plain").await;
    sql(&mut c, "RESET ROLE").await;
    expect(&mut c, "boss", "boss", "on", "reset role after rollback").await;

    // COMMIT of SET LOCAL ROLE restores the pre-LOCAL capture
    // despite a mid-tx ALTER.
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SET LOCAL ROLE plain").await;
    expect(&mut c, "plain", "boss", "off", "set local").await;
    alter_boss(&mut admin, false).await;
    sql(&mut c, "COMMIT").await;
    expect(&mut c, "boss", "boss", "on", "commit set local after alter").await;
    alter_boss(&mut admin, true).await;

    // COMMIT of SET LOCAL SESSION AUTHORIZATION restores users
    // and the session capture.
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SET LOCAL SESSION AUTHORIZATION plain").await;
    expect(&mut c, "plain", "plain", "off", "set local session auth").await;
    sql(&mut c, "COMMIT").await;
    expect(
        &mut c,
        "boss",
        "boss",
        "on",
        "commit set local session auth",
    )
    .await;
    sql(&mut c, "SET ROLE plain").await;
    sql(&mut c, "RESET ROLE").await;
    expect(
        &mut c,
        "boss",
        "boss",
        "on",
        "reset role after local commit",
    )
    .await;

    // ROLLBACK TO SAVEPOINT restores the savepoint capture
    // despite a mid-tx ALTER.
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SAVEPOINT s1").await;
    sql(&mut c, "SET ROLE plain").await;
    alter_boss(&mut admin, false).await;
    sql(&mut c, "ROLLBACK TO s1").await;
    expect(&mut c, "boss", "boss", "on", "rollback to after alter").await;
    sql(&mut c, "COMMIT").await;
    alter_boss(&mut admin, true).await;

    // ROLLBACK TO of SET SESSION AUTHORIZATION restores the
    // savepoint session capture.
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SAVEPOINT s2").await;
    sql(&mut c, "SET SESSION AUTHORIZATION plain").await;
    sql(&mut c, "ROLLBACK TO s2").await;
    sql(&mut c, "SET ROLE plain").await;
    sql(&mut c, "RESET ROLE").await;
    expect(&mut c, "boss", "boss", "on", "reset role after rollback to").await;
    sql(&mut c, "COMMIT").await;

    // SET LOCAL before the savepoint survives ROLLBACK TO it and
    // reverts at COMMIT; SET LOCAL after it reverts at ROLLBACK TO.
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SET LOCAL ROLE plain").await;
    sql(&mut c, "SAVEPOINT s3").await;
    sql(&mut c, "ROLLBACK TO s3").await;
    expect(&mut c, "plain", "boss", "off", "local survives rollback to").await;
    sql(&mut c, "COMMIT").await;
    expect(&mut c, "boss", "boss", "on", "commit after local+savepoint").await;

    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SAVEPOINT s4").await;
    sql(&mut c, "SET LOCAL ROLE plain").await;
    sql(&mut c, "ROLLBACK TO s4").await;
    expect(&mut c, "boss", "boss", "on", "local reverts at rollback to").await;
    sql(&mut c, "COMMIT").await;

    // RELEASE does not change the live GUC.
    sql(&mut c, "BEGIN").await;
    sql(&mut c, "SAVEPOINT s5").await;
    sql(&mut c, "SET ROLE plain").await;
    sql(&mut c, "RELEASE s5").await;
    expect(&mut c, "plain", "boss", "off", "release keeps set role").await;
    sql(&mut c, "ROLLBACK").await;
    expect(&mut c, "boss", "boss", "on", "rollback after release").await;

    // RESET ALL leaves role and GUC untouched.
    sql(&mut c, "SET ROLE plain").await;
    sql(&mut c, "RESET ALL").await;
    expect(&mut c, "plain", "boss", "off", "reset all leaves role").await;
    sql(&mut c, "RESET ROLE").await;
    expect(&mut c, "boss", "boss", "on", "reset role after reset all").await;

    // DISCARD ALL on the wire restores the login capture even
    // after a mid-session ALTER (SHOW included).
    alter_boss(&mut admin, false).await;
    sql(&mut c, "SET ROLE plain").await;
    sql(&mut c, "DISCARD ALL").await;
    expect(&mut c, "boss", "boss", "on", "discard after alter").await;
    alter_boss(&mut admin, true).await;

    handle.shutdown().await;
}
