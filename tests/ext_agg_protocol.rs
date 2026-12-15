//! Simple- and extended-protocol result-type checks for the extension
//! aggregates. The declared column types are what PostgreSQL drivers see
//! in RowDescription (both `simple Query` and `Parse`/`Describe`), so a
//! wrong type here breaks typed getters even when the value is correct.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{Engine, QueryResult, SqlType};
use tokio_postgres::types::Type;
use tokio_postgres::{Client, NoTls};

fn engine() -> Arc<Engine> {
    let e = Engine::in_memory();
    for sql in [
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG, k LONG, px DOUBLE, np NUMERIC(12,4))",
        "INSERT INTO t VALUES ('2026-01-01 00:00:00', 'A', 1, 3, 1.5, 1.5000), \
                              ('2026-01-01 01:00:00', 'B', 2, 2, 2.5, 2.5000)",
    ] {
        e.execute(sql).unwrap_or_else(|x| panic!("seed {sql}: {x}"));
    }
    Arc::new(e)
}

fn simple_types(e: &Engine, sql: &str) -> Vec<SqlType> {
    match e.execute(sql).expect(sql) {
        QueryResult::Rows(rs) => rs.column_types,
        other => panic!("expected rows: {other:?}"),
    }
}

#[test]
fn simple_query_declares_extension_types() {
    let e = engine();
    let cases: &[(&str, Vec<SqlType>)] = &[
        (
            "SELECT bool_and(v > 0), bool_or(v > 0), every(v > 0) FROM t",
            vec![SqlType::Bool, SqlType::Bool, SqlType::Bool],
        ),
        (
            "SELECT count_if(v > 0), regr_count(px, v), bit_and(v), bit_or(v) FROM t",
            vec![SqlType::Long, SqlType::Long, SqlType::Long, SqlType::Long],
        ),
        (
            "SELECT product(v), product(px), product(np) FROM t",
            vec![
                // product(bigint) widens to numeric like sum(bigint);
                // product(numeric(p,s)) keeps the argument typmod.
                SqlType::Numeric(-1),
                SqlType::Float,
                SqlType::Numeric(786440), // NUMERIC(12,4)
            ],
        ),
        (
            "SELECT max_by(sym, k), min_by(px, k), mode(sym) FROM t",
            vec![SqlType::Symbol, SqlType::Float, SqlType::Symbol],
        ),
        (
            "SELECT twap(ts, px), twap(ts, np) FROM t",
            vec![SqlType::Float, SqlType::Numeric(-1)],
        ),
        (
            "SELECT regr_slope(px, v), regr_intercept(px, v), regr_avgx(px, v), \
             regr_avgy(px, v), regr_sxx(px, v), regr_syy(px, v), regr_sxy(px, v), \
             regr_r2(px, v), skewness(px), kurtosis(px) FROM t",
            vec![SqlType::Float; 10],
        ),
    ];
    for (sql, want) in cases {
        assert_eq!(simple_types(&e, sql), *want, "simple protocol: {sql}");
    }
}

async fn start_server(e: Arc<Engine>) -> (SocketAddr, ServerHandle) {
    let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let cfg = PgConfig {
        listen,
        user: "esuyo".to_string(),
        auth: AuthMode::Trust,
        max_connections: 10,
        ..Default::default()
    };
    let handle = start(e, cfg).await.expect("server starts");
    let addr = handle.local_addr();
    (addr, handle)
}

async fn connect(addr: SocketAddr) -> Client {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

#[tokio::test(flavor = "multi_thread")]
async fn extended_describe_declares_extension_types() {
    let (addr, handle) = start_server(engine()).await;
    let client = connect(addr).await;

    // Parse + Describe before Bind: tokio-postgres' prepare() performs
    // exactly that and exposes the RowDescription field types.
    let cases: &[(&str, &[Type])] = &[
        (
            "SELECT bool_and(v > 0), every(v > 0), bool_or(v > 0) FROM t",
            &[Type::BOOL, Type::BOOL, Type::BOOL],
        ),
        (
            "SELECT count_if(v > 0), regr_count(px, v), bit_and(v), bit_or(v) FROM t",
            &[Type::INT8, Type::INT8, Type::INT8, Type::INT8],
        ),
        (
            "SELECT product(v), product(px), product(np) FROM t",
            &[Type::NUMERIC, Type::FLOAT8, Type::NUMERIC],
        ),
        (
            "SELECT max_by(sym, k), min_by(px, k), mode(v) FROM t",
            &[Type::VARCHAR, Type::FLOAT8, Type::INT8],
        ),
        (
            "SELECT twap(ts, px), twap(ts, np) FROM t",
            &[Type::FLOAT8, Type::NUMERIC],
        ),
        (
            "SELECT regr_slope(px, v), regr_intercept(px, v), regr_avgx(px, v), \
             regr_avgy(px, v), regr_sxx(px, v), regr_syy(px, v), regr_sxy(px, v), \
             regr_r2(px, v), skewness(px), kurtosis(px) FROM t",
            &[Type::FLOAT8; 10],
        ),
    ];
    for (sql, want) in cases {
        let stmt = client
            .prepare(sql)
            .await
            .unwrap_or_else(|e| panic!("prepare {sql}: {e}"));
        let got: Vec<Type> = stmt.columns().iter().map(|c| c.type_().clone()).collect();
        assert_eq!(got, *want, "extended Describe: {sql}");
    }

    // Extended-protocol execution returns the same values as the engine's
    // simple path (typed getters must not see a wrong NULL/width).
    let rows = client
        .query(
            "SELECT bool_and(v > 0), count_if(v > 0), product(px), twap(ts, px) FROM t",
            &[],
        )
        .await
        .expect("extended query");
    assert_eq!(rows.len(), 1);
    assert!(rows[0].get::<_, bool>(0));
    assert_eq!(rows[0].get::<_, i64>(1), 2);
    let prod: f64 = rows[0].get(2);
    assert!(
        (prod - 3.75).abs() < 1e-9,
        "product via extended protocol: {prod}"
    );
    let twap: f64 = rows[0].get(3);
    assert!(
        (twap - 1.5).abs() < 1e-9,
        "twap via extended protocol: {twap}"
    );

    handle.shutdown().await;
}
