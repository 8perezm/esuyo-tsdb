//! Regressions for the round-6 independent review findings (F2–F8, F10).
//!
//! Oracle: a private PostgreSQL 18.7 instance (review-tz6). Every expected
//! value below was confirmed against it. Field/type and cast matrices come
//! from PG's `pg_cast` / `extract` behaviour, not from this engine.

use esuyo_tsdb::{Engine, QueryResult};

fn ok(e: &Engine, sql: &str) -> QueryResult {
    e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn one(e: &Engine, sql: &str) -> String {
    match ok(e, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows()[0][0]
            .clone()
            .unwrap_or_else(|| panic!("NULL: {sql}")),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

/// Strip PostgreSQL's trailing all-zero fractional part so integer-valued
/// numerics can be compared regardless of the display scale.
fn norm(s: &str) -> String {
    let t = s.trim();
    if let Some((a, b)) = t.split_once('.') {
        if b.chars().all(|c| c == '0') {
            return a.to_string();
        }
    }
    t.to_string()
}

fn err(e: &Engine, sql: &str) -> String {
    e.execute(sql)
        .err()
        .unwrap_or_else(|| panic!("expected an error for {sql}"))
        .to_string()
}

#[test]
fn f2_interval_epoch_uses_365_25_day_year() {
    let e = Engine::in_memory();
    assert_eq!(
        norm(&one(
            &e,
            "SELECT extract(epoch FROM interval '1 year')::text"
        )),
        "31557600"
    );
    assert_eq!(
        norm(&one(
            &e,
            "SELECT extract(epoch FROM interval '1 year 2 mons')::text"
        )),
        "36741600"
    );
    assert_eq!(
        norm(&one(
            &e,
            "SELECT extract(epoch FROM interval '12 mons')::text"
        )),
        "31557600"
    );
    assert_eq!(
        norm(&one(
            &e,
            "SELECT extract(epoch FROM interval '1 mon')::text"
        )),
        "2592000"
    );
    assert_eq!(
        norm(&one(
            &e,
            "SELECT extract(epoch FROM interval '1 day')::text"
        )),
        "86400"
    );
    assert_eq!(
        norm(&one(
            &e,
            "SELECT extract(epoch FROM interval '1 year 2 mons 3 days 04:05:06')::text"
        )),
        "37015506"
    );
}

#[test]
fn f3_extract_field_type_matrix_matches_pg() {
    let e = Engine::in_memory();
    e.execute("SET TIME ZONE 'America/New_York'").unwrap();
    // PG rejects these field x type combinations with 0A000; esuyo must
    // reject too (previously returned 0/1970/-14400 or a 42804 error).
    for sql in [
        "SELECT extract(year FROM TIME '12:34:56')",
        "SELECT date_part('year', TIME '12:34:56')",
        "SELECT extract(julian FROM TIME '12:34:56')",
        "SELECT extract(hour FROM DATE '2024-06-15')",
        "SELECT date_part('timezone', TIMESTAMP '2024-06-15 12:00:00')",
        "SELECT date_part('timezone', DATE '2024-06-15')",
        "SELECT extract(microsecond FROM DATE '2024-06-15')",
    ] {
        assert!(
            e.execute(sql).is_err(),
            "PG 0A000 but esuyo accepted: {sql}"
        );
    }
    // PG accepts week from an interval and defines it as 0.
    assert_eq!(
        norm(&one(
            &e,
            "SELECT extract(week FROM interval '1 year')::text"
        )),
        "0"
    );
    assert_eq!(
        norm(&one(
            &e,
            "SELECT date_part('week', interval '1 year')::text"
        )),
        "0"
    );
    // Supported combinations remain supported.
    assert_eq!(
        norm(&one(&e, "SELECT extract(epoch FROM TIME '12:34:56')::text")),
        "45296"
    );
    assert_eq!(
        norm(&one(
            &e,
            "SELECT extract(timezone FROM TIMESTAMPTZ '2024-06-15 12:00:00+00')::text"
        )),
        "-14400"
    );
}

#[test]
fn f4_temporal_cast_matrix_matches_pg_cast() {
    let e = Engine::in_memory();
    // pg_cast forbids these (42846); esuyo used to silently allow them.
    for sql in [
        "SELECT (TIME '12:34:56')::date",
        "SELECT (TIME '12:34:56')::timestamp",
        "SELECT (TIME '12:34:56')::timestamptz",
        "SELECT (DATE '2024-06-15')::time",
        "SELECT (DATE '2024-06-15')::interval",
        "SELECT (interval '1 day')::date",
        "SELECT (interval '1 day')::timestamp",
        "SELECT (TIMESTAMP '2024-06-15 12:00:00')::interval",
        "SELECT (TIMESTAMPTZ '2024-06-15 12:00:00+00')::interval",
    ] {
        assert!(e.execute(sql).is_err(), "pg_cast forbids: {sql}");
    }
    // pg_cast allows interval -> time (assignment) and time -> interval
    // (implicit); esuyo used to reject both.
    assert_eq!(one(&e, "SELECT (interval '1 day')::time::text"), "00:00:00");
    assert!(one(&e, "SELECT (TIME '12:34:56')::interval::text").contains("12:34:56"));
}

#[test]
fn f6_make_time_and_make_interval_named_args() {
    let e = Engine::in_memory();
    let mt = one(&e, "SELECT make_time(13,45,30.5)::text");
    assert!(mt.starts_with("13:45:30"), "make_time: {mt}");
    // A bogus parameter name must not leak a Rust Ident/Span, and is a
    // clean undefined-function error (PG 42883), not a 42804 type error.
    let m = err(&e, "SELECT make_interval(years=>1,mons=>2)");
    assert!(!m.contains("Span"), "internal AST leaked: {m}");
    assert!(!m.contains("quote_style"), "internal AST leaked: {m}");
    // Correct PG parameter names still work.
    assert!(one(&e, "SELECT make_interval(years=>1, months=>2)::text").contains("1 year 2 mons"));
}

#[test]
fn f7_unsupported_unit_sqlstate_conditions() {
    let e = Engine::in_memory();
    // date_trunc('epoch'|'julian'|'isoyear', …) is 22023 in PG (not 0A000).
    for f in ["epoch", "julian", "isoyear"] {
        let m = err(
            &e,
            &format!("SELECT date_trunc('{f}', TIMESTAMPTZ '2024-06-15 12:00:00+00')"),
        );
        assert!(m.contains("date_trunc unit"), "{f}: {m}");
    }
    // age(interval) does not exist (42883 in PG).
    let m = err(&e, "SELECT age(interval '1 year')");
    assert!(m.contains("does not exist"), "{m}");
}

#[test]
fn f8_justify_canonical_form() {
    let e = Engine::in_memory();
    assert_eq!(
        one(
            &e,
            "SELECT justify_days(interval '1 year -6 mons -22 days 84:28:56')::text"
        ),
        "5 mons 8 days 84:28:56"
    );
    assert_eq!(
        one(
            &e,
            "SELECT justify_hours(interval '1 year -6 mons -22 days 84:28:56')::text"
        ),
        "6 mons -18 days -11:31:04"
    );
}

#[test]
fn epoch_extract_keeps_microsecond_for_pre_epoch_instants() {
    // PG18: -157668954.000001. `ns as f64 / 1e9` gave -157668954.00000098
    // (tz7 differential, 1 of 824 expressions).
    let e = Engine::in_memory();
    assert_eq!(
        one(
            &e,
            "SELECT extract(epoch FROM TIMESTAMP '1965-01-02 03:04:05.999999')::text"
        ),
        "-157668954.000001"
    );
    assert_eq!(
        one(
            &e,
            "SELECT date_part('epoch', TIMESTAMPTZ '1965-01-02 03:04:05.999999+00')::text"
        ),
        "-157668954.000001"
    );
}

#[test]
fn f11_out_of_range_message_states_exact_bounds() {
    let e = Engine::in_memory();
    // The old message claimed support from 1677-09-21 00:00:00, a value
    // the i64-nanosecond representation rejects (22008). The message
    // must state the exact representable bounds instead.
    let m = err(&e, "SELECT TIMESTAMP '1677-09-21 00:00:00'");
    assert!(
        m.contains("1677-09-21 00:12:43.145224193"),
        "lower bound not precise: {m}"
    );
    assert!(
        m.contains("2262-04-11 23:47:16.854775807"),
        "upper bound not precise: {m}"
    );
    // And those stated bounds are exactly the accepted ones.
    let _ = one(
        &e,
        "SELECT (TIMESTAMP '1677-09-21 00:12:43.145224193')::text",
    );
    let _ = one(
        &e,
        "SELECT (TIMESTAMP '2262-04-11 23:47:16.854775807')::text",
    );
    assert!(e
        .execute("SELECT TIMESTAMP '1677-09-21 00:12:43.145224192'")
        .is_err());
}

#[test]
fn f12_pg_type_catalog_has_interval_date_time_rows() {
    // pgjdbc `getObject()` on an interval column throws
    // `Cannot invoke "String.endsWith(String)" because "pgTypeName"
    // is null`: it resolves the column OID (1186) through pg_type,
    // and the virtual catalog had no interval (or date/time) row.
    let e = Engine::in_memory();
    for (oid, name) in [(1186, "interval"), (1082, "date"), (1083, "time")] {
        assert_eq!(
            one(
                &e,
                &format!("SELECT typname FROM pg_type WHERE oid = {oid}")
            ),
            name,
            "pg_type row for oid {oid}"
        );
    }
}

#[cfg(feature = "server")]
#[tokio::test]
async fn f10_backend_pid_is_the_registry_and_cancel_pid() {
    // SCRAM (the production default) assigns the wire pid only after the
    // SASL exchange; the registry must use that same pid, not 0.
    use esuyo_tsdb::pg::{AuthMode, PgConfig};
    use std::sync::Arc;
    use tokio_postgres::{Client, Config, NoTls};

    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        user: "esuyo".into(),
        password: Some("s3cret".into()),
        auth: AuthMode::Scram,
        max_connections: 10,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(engine, cfg).await.expect("server");
    let port = server.local_addr().port();
    async fn connect(port: u16, app: &str) -> Client {
        let mut c = Config::new();
        c.host("127.0.0.1")
            .port(port)
            .user("esuyo")
            .password("s3cret")
            .dbname("esuyo")
            .application_name(app);
        let (client, conn) = c.connect(NoTls).await.expect("connect");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        client
    }
    let a = connect(port, "tz6-a").await;
    let b = connect(port, "tz6-b").await;
    // Force registration (it is lazy on the first statement).
    a.simple_query("SELECT 1").await.unwrap();
    b.simple_query("SELECT 1").await.unwrap();
    let pid_a: i64 = a
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let reg_a: i64 = a
        .query_one(
            "SELECT pid FROM pg_stat_activity WHERE application_name='tz6-a'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_ne!(pid_a, 0, "wire pid must be assigned");
    assert_eq!(
        pid_a, reg_a,
        "pg_backend_pid must equal the pg_stat_activity pid"
    );
    // A sibling must be able to cancel the registered pid; the old
    // pid-0 registry row made this always false (F10).
    let sibling_cancel: bool = b
        .query_one(&format!("SELECT pg_cancel_backend({pid_a})"), &[])
        .await
        .unwrap()
        .get(0);
    assert!(sibling_cancel, "pg_cancel_backend(peer pid) must be true");
}
