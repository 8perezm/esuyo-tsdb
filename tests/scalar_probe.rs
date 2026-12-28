//! Scalar functions: maths, strings, time (PostgreSQL/kdb+ semantics).
//!
//! Expected values were checked independently with Python's `math` and
//! `datetime` modules, not against this engine.  The suite covers simple
//! and grouped expressions, NULL/empty input, on-disk day partitions with
//! sealed/updated/deleted rows, error cases and wire-level Describe types.

use std::sync::Arc;

use esuyo_tsdb::{Engine, QueryResult};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn one(engine: &Engine, sql: &str) -> String {
    text_rows(engine, sql)
        .into_iter()
        .next()
        .and_then(|r| r.into_iter().next())
        .flatten()
        .unwrap_or_default()
}

fn row(cells: &[Option<&str>]) -> Vec<Option<String>> {
    cells.iter().map(|c| c.map(str::to_string)).collect()
}

fn err(engine: &Engine, sql: &str) -> String {
    engine
        .execute(sql)
        .err()
        .unwrap_or_else(|| panic!("expected an error for {sql}"))
        .to_string()
}

#[test]
fn maths_matches_python_reference() {
    let e = Engine::in_memory();
    // Python: math.log10(100)=2, math.log(8,2)=3, 27**(1/3)=3,
    // math.atan2(0,1)=0, math.pi, floor((5-0)/10*2)+1=2, (12//5)*5=10.
    assert_eq!(one(&e, "SELECT log(100)"), "2");
    assert_eq!(one(&e, "SELECT log(2, 8)"), "3");
    assert_eq!(one(&e, "SELECT cbrt(27)"), "3");
    assert_eq!(one(&e, "SELECT signum(-3)"), "-1");
    assert_eq!(one(&e, "SELECT mod(7, 3)"), "1");
    assert_eq!(one(&e, "SELECT div(7, 3)"), "2");
    assert_eq!(one(&e, "SELECT div(-7, 3)"), "-2");
    assert_eq!(one(&e, "SELECT ceiling(1.2::DOUBLE)"), "2");
    assert_eq!(one(&e, "SELECT sin(0)"), "0");
    assert_eq!(one(&e, "SELECT cos(0)"), "1");
    assert_eq!(one(&e, "SELECT tan(0)"), "0");
    assert_eq!(one(&e, "SELECT asin(0)"), "0");
    assert_eq!(one(&e, "SELECT acos(1)"), "0");
    assert_eq!(one(&e, "SELECT atan(0)"), "0");
    assert_eq!(one(&e, "SELECT atan2(0, 1)"), "0");
    assert_eq!(one(&e, "SELECT pi()"), "3.141592653589793");
    assert_eq!(one(&e, "SELECT width_bucket(5, 0, 10, 2)"), "2");
    // Boundary buckets are 0 and count+1.
    assert_eq!(one(&e, "SELECT width_bucket(-1, 0, 10, 2)"), "0");
    assert_eq!(one(&e, "SELECT width_bucket(10, 0, 10, 2)"), "3");
    assert_eq!(one(&e, "SELECT xbar(5, 12)"), "10");
    assert_eq!(one(&e, "SELECT bar(5, -12)"), "-15");

    let r: f64 = one(&e, "SELECT random()").parse().expect("float");
    assert!((0.0..1.0).contains(&r), "random() outside [0,1): {r}");
    assert_ne!(
        one(&e, "SELECT random()"),
        one(&e, "SELECT random()"),
        "random() repeated the same value"
    );

    // Numeric arguments keep exact results through the Decimal tier.
    assert_eq!(one(&e, "SELECT mod(7.5, 2.0)"), "1.5");
    assert_eq!(one(&e, "SELECT div(7.5, 2.0)"), "3");
}

#[test]
fn maths_errors_are_explicit() {
    let e = Engine::in_memory();
    assert!(err(&e, "SELECT log(0)").contains("logarithm of zero"));
    assert!(err(&e, "SELECT log(-1)").contains("negative"));
    assert!(err(&e, "SELECT log(1, 8)").contains("division by zero"));
    assert!(err(&e, "SELECT asin(2)").contains("out of range"));
    assert!(err(&e, "SELECT acos(-2)").contains("out of range"));
    assert!(err(&e, "SELECT mod(7, 0)").contains("division by zero"));
    assert!(err(&e, "SELECT div(7, 0)").contains("division by zero"));
    assert!(err(&e, "SELECT width_bucket(5, 0, 10, 0)").contains("buckets"));
    assert!(err(&e, "SELECT width_bucket(5, 10, 0, 2)").contains("boundary"));
    assert!(err(&e, "SELECT xbar(0, 5)").contains("positive"));
    // The connection/engine remains usable after each error.
    assert_eq!(one(&e, "SELECT 1"), "1");
}

#[test]
fn null_and_conditional_functions() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (n LONG)");
    ok(&e, "INSERT INTO t VALUES (1), (NULL), (3)");
    assert_eq!(
        text_rows(&e, "SELECT ifnull(n, 99) FROM t ORDER BY n NULLS LAST"),
        vec![row(&[Some("1")]), row(&[Some("3")]), row(&[Some("99")])]
    );
    assert_eq!(one(&e, "SELECT iif(true, 1, 2)"), "1");
    assert_eq!(one(&e, "SELECT iif(false, 1, 2)"), "2");
    assert_eq!(one(&e, "SELECT iif(NULL, 1, 2)"), "2");
    assert_eq!(one(&e, "SELECT iif(true, NULL, 2)"), "");
    assert_eq!(one(&e, "SELECT iif(NULL, NULL, 2)"), "2");
    assert_eq!(one(&e, "SELECT cbrt(NULL)"), "");
    assert_eq!(one(&e, "SELECT reverse(NULL)"), "");
    assert!(err(&e, "SELECT iif(1, 2, 3)").contains("boolean"));
}

#[test]
fn strings_follow_postgres_semantics() {
    let e = Engine::in_memory();
    assert_eq!(one(&e, "SELECT split_part('a,b,c', ',', 2)"), "b");
    assert_eq!(one(&e, "SELECT split_part('a,b,c', ',', -1)"), "c");
    assert_eq!(one(&e, "SELECT split_part('a,b,c', ',', 9)"), "");
    assert!(err(&e, "SELECT split_part('abc', '', 2)").contains("delimiter"));
    assert!(err(&e, "SELECT split_part('a,b', ',', 0)").contains("position 0"));
    assert_eq!(one(&e, "SELECT lpad('hi', 5, 'xy')"), "xyxhi");
    assert_eq!(one(&e, "SELECT rpad('hi', 5, 'xy')"), "hixyx");
    assert_eq!(one(&e, "SELECT lpad('abcdef', 3)"), "abc");
    assert_eq!(one(&e, "SELECT reverse('héllo')"), "olléh");
    assert_eq!(one(&e, "SELECT repeat('ab', 3)"), "ababab");
    assert_eq!(one(&e, "SELECT repeat('ab', -1)"), "");
    assert_eq!(one(&e, "SELECT starts_with('abcdef', 'abc')"), "t");
    assert_eq!(one(&e, "SELECT starts_with('abc', 'abcd')"), "f");
    assert_eq!(
        one(
            &e,
            "SELECT regexp_replace('abc-123', '([a-z]+)-([0-9]+)', '\\2-\\1')"
        ),
        "123-abc"
    );
    assert_eq!(
        one(&e, "SELECT regexp_replace('a1b2', '[0-9]', 'X', 'g')"),
        "aXbX"
    );
    assert_eq!(
        one(&e, "SELECT regexp_replace('A1b2', '[0-9]', 'X', 'gi')"),
        "AXbX"
    );
    // No array type: regexp_match returns a PG array literal in text.
    assert_eq!(
        one(&e, "SELECT regexp_match('abc123', '([a-z]+)([0-9]+)')"),
        "{\"abc\",\"123\"}"
    );
    assert_eq!(one(&e, "SELECT regexp_match('abc', '[0-9]+')"), "");
    assert!(err(&e, "SELECT lpad('x', 100000)").contains("guard"));
    assert!(err(&e, "SELECT regexp_replace('a', 'a', 'b', 'z')").contains("flag"));
    assert!(err(&e, "SELECT regexp_match('a', '(')").contains("regular expression"));
}

#[test]
fn regexp_output_is_guarded() {
    let e = Engine::in_memory();
    let err_text = err(
        &e,
        "SELECT regexp_replace(repeat('x', 1000), 'x', repeat('y', 100), 'g')",
    );
    assert!(err_text.contains("guard"), "unexpected error: {err_text}");
}

#[test]
fn time_fields_match_python_reference() {
    let e = Engine::in_memory();
    let ts = "'2026-12-11 10:20:30.123456'::TIMESTAMP";
    // Python datetime(2026,12,11,10,20,30,123456):
    // weekday 4 -> PG dow 5, isodow 5, doy 345, ISO 2026-W50, Q4,
    // ms 30123.456, us 30123456 (PostgreSQL includes the seconds), epoch 1796984430.123456.
    let got = text_rows(
        &e,
        &format!(
            "SELECT extract(dow from {ts}), extract(isodow from {ts}), \
                    extract(doy from {ts}), extract(week from {ts}), \
                    extract(isoyear from {ts}), extract(quarter from {ts}), \
                    extract(milliseconds from {ts}), extract(microseconds from {ts}), \
                    extract(epoch from {ts})"
        ),
    );
    assert_eq!(
        got,
        vec![row(&[
            Some("5"),
            Some("5"),
            Some("345"),
            Some("50"),
            Some("2026"),
            Some("4"),
            Some("30123.456"),
            Some("30123456"),
            Some("1796984430.123456"),
        ])]
    );
    // date_part always returns float8 (integral values render without.0).
    assert_eq!(one(&e, &format!("SELECT date_part('dow', {ts})")), "5");
    assert_eq!(
        one(&e, &format!("SELECT date_part('milliseconds', {ts})")),
        "30123.456"
    );
    assert_eq!(one(&e, &format!("SELECT year({ts})")), "2026");
    assert_eq!(one(&e, &format!("SELECT month({ts})")), "12");
    assert_eq!(one(&e, &format!("SELECT day({ts})")), "11");
    assert_eq!(one(&e, &format!("SELECT hour({ts})")), "10");
    assert_eq!(one(&e, &format!("SELECT minute({ts})")), "20");
    // PostgreSQL keeps the fractional part for SECOND too.
    assert_eq!(one(&e, &format!("SELECT second({ts})")), "30.123456");
}

#[test]
fn time_construction_and_formatting() {
    let e = Engine::in_memory();
    let ts = "'2026-12-11 10:20:30.123456'::TIMESTAMP";
    // Date-returning helpers produce a DATE (no time-of-day suffix).
    assert_eq!(one(&e, &format!("SELECT date({ts})")), "2026-12-11");
    assert_eq!(one(&e, "SELECT make_date(2026, 12, 11)"), "2026-12-11");
    assert_eq!(
        one(&e, "SELECT make_timestamp(2026, 12, 11, 10, 20, 30.123456)"),
        "2026-12-11 10:20:30.123456"
    );
    assert_eq!(
        one(&e, "SELECT to_date('2026-12-11', 'YYYY-MM-DD')"),
        "2026-12-11"
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_timestamp('2026-12-11 10:20:30', 'YYYY-MM-DD HH24:MI:SS')"
        ),
        "2026-12-11 10:20:30+00"
    );
    assert_eq!(
        one(
            &e,
            &format!("SELECT to_char({ts}, 'YYYY-MM-DD HH24:MI:SS.US')")
        ),
        "2026-12-11 10:20:30.123456"
    );
    assert_eq!(
        one(&e, &format!("SELECT to_char({ts}, '\"day=\"DD/MM/YYYY')")),
        "day=11/12/2026"
    );
    // Fractional seconds carry into the next day/year.
    assert_eq!(
        one(
            &e,
            "SELECT make_timestamp(2026, 12, 31, 23, 59, 59.9999999996)"
        ),
        "2027-01-01 00:00:00"
    );
    // Both to_timestamp overloads return timestamptz.
    assert_eq!(
        one(&e, "SELECT to_timestamp(1796984430.123456)"),
        "2026-12-11 10:20:30.123456+00"
    );
    let today = one(&e, "SELECT current_date");
    assert_eq!(today.len(), 10, "current_date must be a DATE: {today}");
    assert!(today.contains('-'), "current_date must be a DATE: {today}");
    // make_time: 24:00:00 is the maximum TIME, and a 60-second field
    // carries into the next minute (PostgreSQL behaviour).
    assert_eq!(one(&e, "SELECT make_time(24, 0, 0)"), "24:00:00");
    assert_eq!(one(&e, "SELECT make_time(12, 0, 60)"), "12:01:00");
    assert_eq!(one(&e, "SELECT make_time(23, 59, 60)"), "24:00:00");
    assert_eq!(one(&e, "SELECT make_time(12, 30, 15.5)"), "12:30:15.5");
    assert!(err(&e, "SELECT make_time(24, 0, 1)").contains("out of range"));
    assert!(err(&e, "SELECT make_time(25, 0, 0)").contains("out of range"));
    assert!(err(&e, "SELECT make_time(12, 60, 0)").contains("out of range"));
    assert!(err(&e, "SELECT make_time(12, 0, 61)").contains("out of range"));
    // make_timestamp: hour 24 and second 60 carry the same way.
    assert_eq!(
        one(&e, "SELECT make_timestamp(2026, 1, 1, 24, 0, 0)"),
        "2026-01-02 00:00:00"
    );
    assert_eq!(
        one(&e, "SELECT make_timestamp(2026, 1, 1, 12, 0, 60)"),
        "2026-01-01 12:01:00"
    );
    // Lowercase ISO separators read exactly like uppercase ones.
    assert_eq!(
        one(&e, "SELECT '2024-03-10t12:00:00z'::TIMESTAMPTZ"),
        one(&e, "SELECT '2024-03-10T12:00:00Z'::TIMESTAMPTZ")
    );
    assert_eq!(
        one(&e, "SELECT '2024-03-10t12:00:00'::TIMESTAMP"),
        "2024-03-10 12:00:00"
    );
    assert!(err(&e, "SELECT '2024-03-10t12:00:00++05:30'::TIMESTAMPTZ").contains("invalid"));
    // date_trunc below the representable range is an error, never
    // NULL; in-range truncations are unchanged.
    assert!(err(
        &e,
        "SELECT date_trunc('millennium', TIMESTAMP '1999-06-15 12:00')"
    )
    .contains("timestamp out of range"));
    assert_eq!(
        one(
            &e,
            "SELECT date_trunc('century', TIMESTAMP '1999-06-15 12:00')"
        ),
        "1901-01-01 00:00:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT date_trunc('millennium', TIMESTAMP '2024-06-15 12:00')"
        ),
        "2001-01-01 00:00:00"
    );
}

#[test]
fn bucketing_and_datediff() {
    let e = Engine::in_memory();
    let ts = "'2026-12-11 10:23:00'::TIMESTAMP";
    assert_eq!(
        one(&e, &format!("SELECT time_bucket('5 minutes', {ts})")),
        "2026-12-11 10:20:00"
    );
    assert_eq!(
        one(&e, &format!("SELECT xbar('5 minutes', {ts})")),
        "2026-12-11 10:20:00"
    );
    // 10:23 is 21 minutes after 10:02 -> 4 whole 5-minute buckets.
    assert_eq!(
        one(
            &e,
            &format!("SELECT date_bin('5 minutes', {ts}, '2026-12-11 10:02:00'::TIMESTAMP)")
        ),
        "2026-12-11 10:22:00"
    );
    assert_eq!(
        one(
            &e,
            "SELECT datediff('day', '2026-12-10'::TIMESTAMP, '2026-12-11'::TIMESTAMP)"
        ),
        "1"
    );
    assert_eq!(
        one(
            &e,
            "SELECT datediff('month', '2026-01-15'::TIMESTAMP, '2026-03-20'::TIMESTAMP)"
        ),
        "2"
    );
    assert_eq!(
        one(
            &e,
            "SELECT datediff('hour', '2026-12-11 09:00:00'::TIMESTAMP, '2026-12-11 11:30:00'::TIMESTAMP)"
        ),
        "2"
    );
}

#[test]
fn bad_units_and_format_codes_are_refused() {
    let e = Engine::in_memory();
    let ts = "'2026-12-11 10:20:30'::TIMESTAMP";
    assert!(err(&e, &format!("SELECT time_bucket('5 fortnights', {ts})")).contains("unit"));
    assert!(err(&e, &format!("SELECT date_bin('', {ts}, {ts})")).contains("interval"));
    // `Q` (quarter) is a valid to_char code since time zones round 3.
    // Unknown to_char words render literally, as in PG.
    assert_eq!(
        one(&e, &format!("SELECT to_char({ts}, 'YYYY-ZZZZ')")),
        "2026-ZZZZ"
    );
    assert!(err(&e, "SELECT to_date('2026-12-11', 'YYYY-MM-Q')").contains("format code"));
    let bad_fmt = err(&e, "SELECT to_timestamp('2026-12-11', 'YYYY-QY-MM-DD')");
    assert!(
        bad_fmt.contains("format code"),
        "unexpected error: {bad_fmt}"
    );
    assert!(err(&e, "SELECT make_date(2026, 2, 30)").contains("out of range"));
    assert!(err(&e, "SELECT make_timestamp(2026, 1, 1, 25, 0, 0)").contains("out of range"));
    assert!(err(&e, &format!("SELECT datediff('fortnight', {ts}, {ts})")).contains("unit"));
}

#[test]
fn disk_partitions_seal_delete_update_and_nulls() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = Engine::open(dir.path()).expect("open");
    ok(
        &e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, d DOUBLE) CLUSTER BY (sym)",
    );
    ok(
        &e,
        "INSERT INTO t VALUES \
         ('2026-12-10 10:00:00', 'A', 7, 1.5), \
         ('2026-12-10 11:00:00', 'A', NULL, NULL), \
         ('2026-12-11 10:23:00', 'B', 12, 2.5), \
         ('2026-12-11 10:24:00', 'B', NULL, 3.5)",
    );
    ok(&e, "SEAL TABLE t FOR DATE '2026-12-10'");
    ok(&e, "DELETE FROM t WHERE n IS NULL");
    ok(&e, "UPDATE t SET n = 20 WHERE sym = 'B'");

    // Surviving rows: 12-10 A/7/1.5, 12-11 B/20/2.5.
    assert_eq!(
        text_rows(
            &e,
            "SELECT sym, log(n), mod(n, 5), xbar(10, n), \
                    year(ts), month(ts), day(ts), hour(ts), \
                    time_bucket('1 hour', ts), to_char(ts, 'YYYY-MM-DD HH24:MI'), \
                    split_part(sym || '-x', '-', 1), reverse(sym) \
             FROM t ORDER BY ts"
        ),
        vec![
            row(&[
                Some("A"),
                Some("0.8450980400142568"),
                Some("2"),
                Some("0"),
                Some("2026"),
                Some("12"),
                Some("10"),
                Some("10"),
                Some("2026-12-10 10:00:00"),
                Some("2026-12-10 10:00"),
                Some("A"),
                Some("A"),
            ]),
            row(&[
                Some("B"),
                Some("1.3010299956639813"),
                Some("0"),
                Some("20"),
                Some("2026"),
                Some("12"),
                Some("11"),
                Some("10"),
                Some("2026-12-11 10:00:00"),
                Some("2026-12-11 10:23"),
                Some("B"),
                Some("B"),
            ]),
        ]
    );

    // NULL inputs stay NULL through every function.
    ok(
        &e,
        "INSERT INTO t VALUES ('2026-12-12 10:00:00', 'C', NULL, NULL)",
    );
    assert_eq!(
        text_rows(
            &e,
            "SELECT log(n), cbrt(d), reverse(sym), year(ts), time_bucket('1 hour', ts) \
             FROM t WHERE sym = 'C'"
        ),
        vec![row(&[
            None,
            None,
            Some("C"),
            Some("2026"),
            Some("2026-12-12 10:00:00")
        ])]
    );

    // Empty input: no rows, but Describe/planning still succeed.
    ok(&e, "CREATE TABLE empty (ts TIMESTAMP, n LONG)");
    assert!(text_rows(&e, "SELECT log(n), year(ts), reverse(n::TEXT) FROM empty").is_empty());
    // Aggregate without GROUP BY still returns one (all-NULL) row.
    assert_eq!(
        text_rows(&e, "SELECT count(*), sum(log(n)), max(year(ts)) FROM empty"),
        vec![row(&[Some("0"), None, None])]
    );

    drop(e);
    // Reopen: results must be identical on the stored partitions.
    let e2 = Engine::open(dir.path()).expect("reopen");
    assert_eq!(
        text_rows(&e2, "SELECT sym, n, mod(n, 5) FROM t ORDER BY ts"),
        vec![
            row(&[Some("A"), Some("7"), Some("2")]),
            row(&[Some("B"), Some("20"), Some("0")]),
            row(&[Some("C"), None, None]),
        ]
    );
}

#[test]
fn functions_work_in_grouped_expressions() {
    let e = Engine::in_memory();
    ok(&e, "CREATE TABLE t (n LONG)");
    ok(&e, "INSERT INTO t VALUES (7), (12), (NULL)");
    assert_eq!(
        text_rows(
            &e,
            "SELECT xbar(10, n) AS bucket, count(*) FROM t WHERE n IS NOT NULL \
             GROUP BY xbar(10, n) ORDER BY bucket"
        ),
        vec![row(&[Some("0"), Some("1")]), row(&[Some("10"), Some("1")])]
    );
    assert_eq!(
        text_rows(&e, "SELECT max(log(n)), min(repeat('x', n)) FROM t"),
        vec![row(&[Some("1.0791812460476249"), Some("xxxxxxx")])]
    );
}

#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread")]
async fn simple_and_extended_protocol_describe_types() {
    use esuyo_tsdb::pg::{start, AuthMode, PgConfig};
    use tokio_postgres::types::Type;
    use tokio_postgres::NoTls;

    let e = Arc::new(Engine::in_memory());
    ok(
        &e,
        "CREATE TABLE trades (ts TIMESTAMP, n LONG, sym SYMBOL, px DOUBLE)",
    );
    ok(
        &e,
        "INSERT INTO trades VALUES ('2026-12-11 10:20:30', 7, 'abc', 1.5)",
    );
    assert_eq!(one(&e, "SELECT px FROM trades"), "1.5");
    let listen: std::net::SocketAddr = "127.0.0.1:0".parse().expect("addr");
    let cfg = PgConfig {
        listen,
        user: "esuyo".into(),
        auth: AuthMode::Trust,
        max_connections: 4,
        result_memory_limit_bytes: 0,
        ..Default::default()
    };
    let handle = start(Arc::clone(&e), cfg).await.expect("server");
    let addr = handle.local_addr();
    let (client, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=esuyo dbname=esuyo",
            addr.port()
        ),
        NoTls,
    )
    .await
    .expect("connect");
    let task = tokio::spawn(async move { conn.await.expect("connection task") });

    // Extended protocol: Describe must report the planned types.
    let stmt = client
        .prepare(
            "SELECT log(px), mod(n, 5), reverse(sym), year(ts), starts_with(sym, 'a'), \
                    date_part('dow', ts), to_char(ts, 'YYYY-MM-DD') FROM trades",
        )
        .await
        .expect("prepare");
    let oids: Vec<u32> = stmt.columns().iter().map(|c| c.type_().oid()).collect();
    assert_eq!(
        oids,
        vec![
            Type::FLOAT8.oid(),
            Type::INT8.oid(),
            Type::TEXT.oid(),
            Type::INT8.oid(),
            Type::BOOL.oid(),
            Type::FLOAT8.oid(),
            Type::TEXT.oid(),
        ]
    );
    let rows = client.query(&stmt, &[]).await.expect("query");
    let r = &rows[0];
    assert_eq!(r.get::<_, f64>(0), 0.17609125905568124); // log10(1.5)
    assert_eq!(r.get::<_, i64>(1), 2);
    assert_eq!(r.get::<_, String>(2), "cba");
    assert_eq!(r.get::<_, i64>(3), 2026);
    assert!(r.get::<_, bool>(4));
    assert_eq!(r.get::<_, f64>(5), 5.0); // 2026-12-11 is Friday

    // Simple protocol: same values as text.
    let simple = client
        .simple_query("SELECT log(px), reverse(sym) FROM trades")
        .await
        .expect("simple");
    let row_msg = simple
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(r),
            _ => None,
        })
        .expect("one DataRow in simple query");
    assert_eq!(row_msg.get(0), Some("0.17609125905568124"));
    assert_eq!(row_msg.get(1), Some("cba"));

    drop(client);
    task.abort();
    handle.shutdown().await;
}

#[test]
fn to_char_fx_and_milliseconds() {
    // trailing FX is the empty string (no internal error); FXYYYY works.
    let e = Engine::in_memory();
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMPTZ '2024-06-15 17:30:45+00', 'FX')"
        ),
        ""
    );
    assert_eq!(
        one(&e, "SELECT to_char(TIMESTAMP '2024-06-15 17:30:45', 'FX')"),
        ""
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMP '2024-06-15 17:30:45', 'FXYYYY')"
        ),
        "2024"
    );
    assert_eq!(one(&e, "SELECT to_char(DATE '2024-06-15', 'FX')"), "");
    // `MILLISECONDS` is not a PG token; greedy tokenization gives
    // MI (minute 30) + literal "LL" + SS (second 45) +... exactly as PG18.
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMP '2024-06-15 13:30:45.123456', 'MILLISECONDS')"
        ),
        "30LL4SECON7S"
    );
    assert_eq!(
        one(
            &e,
            "SELECT to_char(TIMESTAMP '2024-06-15 13:30:45.123456', 'MS')"
        ),
        "123"
    );
}

/// #295: `quote_ident` follows PostgreSQL — quote only when the
/// identifier is not a plain lower-case name or is a keyword that
/// cannot stand bare (PG categories R/C/T; unreserved U stays
/// bare). Expected values probed against PostgreSQL 18.7
/// (`pg_get_keywords` catcodes + `quote_ident` output).
#[test]
fn quote_ident_follows_postgresql_295() {
    let e = Engine::in_memory();
    let cases: &[(&str, &str)] = &[
        // Plain lower-case identifiers: bare.
        ("hello", "hello"),
        ("hello_world", "hello_world"),
        ("_x", "_x"),
        ("_", "_"),
        ("x1", "x1"),
        ("a__b9", "a__b9"),
        // Unreserved keywords (U) stay bare.
        ("over", "over"),
        ("partition", "partition"),
        ("by", "by"),
        ("of", "of"),
        ("recursive", "recursive"),
        // Needs quoting: case, leading digit, empty, punctuation,
        // spaces, dollar, embedded quote (doubled).
        ("Hello", "\"Hello\""),
        ("HELLO", "\"HELLO\""),
        ("1x", "\"1x\""),
        ("9", "\"9\""),
        ("", "\"\""),
        ("foo bar", "\"foo bar\""),
        ("foo\"bar", "\"foo\"\"bar\""),
        ("a.b", "\"a.b\""),
        ("a-b", "\"a-b\""),
        ("x$", "\"x$\""),
        ("$x", "\"$x\""),
        ("o'clock", "\"o'clock\""),
        // Reserved / column-name / type-func keywords (R/C/T).
        ("select", "\"select\""),
        ("from", "\"from\""),
        ("table", "\"table\""),
        ("user", "\"user\""),
        ("check", "\"check\""),
        ("between", "\"between\""),
        ("current_date", "\"current_date\""),
        ("values", "\"values\""),
        ("is", "\"is\""),
        ("like", "\"like\""),
        ("verbose", "\"verbose\""),
        ("greatest", "\"greatest\""),
        ("timestamp", "\"timestamp\""),
    ];
    for (input, want) in cases {
        let sql_in = input.replace('\'', "''");
        let got = one(&e, &format!("SELECT quote_ident('{sql_in}')"));
        assert_eq!(got, *want, "quote_ident({input:?})");
    }
    // format()'s %I specifier is quote_ident in PostgreSQL.
    assert_eq!(one(&e, "SELECT format('%I', 'hello')"), "hello");
    assert_eq!(one(&e, "SELECT format('%I', 'select')"), "\"select\"");
    assert_eq!(one(&e, "SELECT format('%I', 'Col')"), "\"Col\"");
    // Round 2 (#295): PG rejects NULL for %I with this error,
    // while quote_ident(NULL) legitimately returns NULL (below).
    let fnull = err(&e, "SELECT format('%I', NULL)");
    assert!(
        fnull.contains("null values cannot be formatted as an SQL identifier"),
        "format('%I', NULL) error mismatch: {fnull}"
    );
    // NULL propagates, like PG.
    let rows = text_rows(&e, "SELECT quote_ident(NULL)");
    assert_eq!(rows, vec![vec![None]]);
    eprintln!("quote_ident cases examined: N={}", cases.len() + 1);
}
