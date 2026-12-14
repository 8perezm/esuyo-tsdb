//! Adversarial regression tests for the UUID/GUID column type.
//!
//! These probe the corner cases called out in the adversarial review of
//! commit 13c9f66: typed/kernels that assume a fixed width or a catch-all
//! arm, NULL/all-zero handling on every ingest path, binary wire format,
//! ORDER BY / window / LATEST ON / ASOF, aggregates that must be rejected,
//! replication byte identity and upgrade compatibility.
//!
//! Each test must either produce the correct result or a clear error —
//! never a wrong value and never a panic.

use esuyo_tsdb::{Engine, Error, QueryResult};

const A: &str = "3f2504e0-4f89-11d3-9a0c-0305e82c3301";
const B: &str = "00000000-0000-0000-0000-000000000002";
const C: &str = "ffffffff-ffff-ffff-ffff-ffffffffffff";
const ZERO: &str = "00000000-0000-0000-0000-000000000000";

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

fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    f(&Engine::open(dir.path()).expect("disk engine"));
}

/// The direct parted SAMPLE BY kernel must not silently treat UUID as an
/// unsupported `RunView::None`: COUNT(id) must ignore all-zero NULLs and
/// MIN/MAX(id) must return the actual extreme, not NULL.
#[test]
fn sample_by_uuid_aggregates_do_not_use_the_none_runview() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, id UUID) CLUSTER BY (sym)",
        );
        ok(
            engine,
            &format!(
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 's', '{A}'), \
                 ('2026-12-11 10:10:00', 's', NULL), \
                 ('2026-12-11 10:20:00', 's', '{B}'), \
                 ('2026-12-11 11:00:00', 't', '{C}')"
            ),
        );
        ok(engine, "SEAL TABLE t");
        let rows = text_rows(
            engine,
            "SELECT sym, count(id), min(id), max(id) FROM t SAMPLE BY 1h",
        );
        assert_eq!(
            rows,
            vec![
                vec![
                    Some("s".into()),
                    Some("2".into()),
                    Some(B.into()),
                    Some(A.into())
                ],
                vec![
                    Some("t".into()),
                    Some("1".into()),
                    Some(C.into()),
                    Some(C.into())
                ],
            ],
            "SAMPLE BY count/min/max over UUID must ignore NULLs and compare bytes"
        );
    });
}

/// Numeric aggregates over UUID must be rejected with a clear type error,
/// not silently computed as zero.
#[test]
fn numeric_aggregates_over_uuid_are_rejected() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (ts TIMESTAMP, id UUID)");
        ok(
            engine,
            &format!("INSERT INTO t VALUES ('2026-12-11 10:00:00', '{A}')"),
        );
        for bad in [
            "SELECT sum(id) FROM t",
            "SELECT avg(id) FROM t",
            "SELECT stddev_samp(id) FROM t",
            "SELECT var_pop(id) FROM t",
        ] {
            match engine.execute(bad) {
                Err(Error::TypeError(_) | Error::Unsupported(_)) => {}
                other => panic!("{bad} must be rejected, got {other:?}"),
            }
        }
    });
}

/// Window functions partition/order by a UUID key, and first/last_value
/// carry UUID bytes through the generic window path.
#[test]
fn window_over_uuid_key_and_value() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (ts TIMESTAMP, id UUID, v LONG)");
        ok(
            engine,
            &format!(
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', '{A}', 1), \
                 ('2026-12-11 10:01:00', '{A}', 2), \
                 ('2026-12-11 10:02:00', '{B}', 3)"
            ),
        );
        let rows = text_rows(
            engine,
            "SELECT ts, id, row_number() OVER (PARTITION BY id ORDER BY ts) AS rn \
             FROM t ORDER BY ts",
        );
        assert_eq!(
            rows,
            vec![
                vec![
                    Some("2026-12-11 10:00:00.000000".into()),
                    Some(A.into()),
                    Some("1".into())
                ],
                vec![
                    Some("2026-12-11 10:01:00.000000".into()),
                    Some(A.into()),
                    Some("2".into())
                ],
                vec![
                    Some("2026-12-11 10:02:00.000000".into()),
                    Some(B.into()),
                    Some("1".into())
                ],
            ]
        );
        let rows = text_rows(
            engine,
            "SELECT first_value(id) OVER (ORDER BY ts) FROM t ORDER BY ts",
        );
        assert_eq!(
            rows,
            vec![
                vec![Some(A.into())],
                vec![Some(A.into())],
                vec![Some(A.into())]
            ]
        );
    });
}

/// LATEST ON partitioned by a UUID key picks the newest row per UUID.
#[test]
fn latest_on_uuid_partition_key() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (ts TIMESTAMP, id UUID, v LONG)");
        ok(
            engine,
            &format!(
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', '{A}', 1), \
                 ('2026-12-11 10:05:00', '{A}', 2), \
                 ('2026-12-11 10:01:00', '{B}', 3)"
            ),
        );
        let rows = text_rows(
            engine,
            "SELECT id, v FROM t LATEST ON ts PARTITION BY id ORDER BY id",
        );
        assert_eq!(
            rows,
            vec![
                vec![Some(B.into()), Some("3".into())],
                vec![Some(A.into()), Some("2".into())],
            ]
        );
    });
}

/// ASOF JOIN keyed on a UUID column matches on the raw 16 bytes.
#[test]
fn asof_join_uuid_key() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE trades (ts TIMESTAMP, id UUID, px LONG)",
        );
        ok(
            engine,
            "CREATE TABLE quotes (ts TIMESTAMP, id UUID, bid LONG)",
        );
        ok(
            engine,
            &format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:00:00', '{A}', 10), \
                 ('2026-12-11 10:00:00', '{B}', 20)"
            ),
        );
        ok(
            engine,
            &format!(
                "INSERT INTO quotes VALUES ('2026-12-11 09:59:00', '{A}', 5), \
                 ('2026-12-11 09:59:00', '{B}', 15)"
            ),
        );
        let rows = text_rows(
            engine,
            "SELECT t.id, q.bid FROM trades t ASOF JOIN quotes q \
             ON (t.id = q.id AND q.ts <= t.ts) ORDER BY t.id",
        );
        assert_eq!(
            rows,
            vec![
                vec![Some(B.into()), Some("15".into())],
                vec![Some(A.into()), Some("5".into())],
            ]
        );
    });
}

/// Every value-bearing ingest path rejects the all-zero sentinel with a
/// 22003 error and never stores it as a real value.
#[test]
fn all_zero_rejected_on_all_value_bearing_paths() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (ts TIMESTAMP, id UUID)");
        // Fast INSERT literal path.
        assert!(matches!(
            engine.execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', '{ZERO}')"
            )),
            Err(Error::Overflow(_))
        ));
        // Fast INSERT with an explicit ::uuid cast (AST fallback).
        assert!(engine
            .execute(&format!(
                "INSERT INTO t VALUES ('2026-12-11 10:00:01', '{ZERO}'::uuid)"
            ))
            .is_err());
        // INSERT ... SELECT from text (cast path).
        assert!(engine
            .execute(&format!(
                "INSERT INTO t SELECT '2026-12-11 10:00:02', '{ZERO}'"
            ))
            .is_err());
        // ALTER ADD COLUMN with an all-zero UUID default is rejected at
        // schema validation time.
        assert!(engine
            .execute(&format!(
                "ALTER TABLE t ADD COLUMN bad UUID DEFAULT '{ZERO}'"
            ))
            .is_err());
        assert_eq!(
            text_rows(engine, "SELECT count(*) FROM t"),
            vec![vec![Some("0".into())]],
            "no rejected write stored a row"
        );
    });
}

/// Upgrade: a data directory and WAL written without any UUID column can
/// be reopened by the new version, and a UUID column can be added after
/// the upgrade without disturbing the existing rows.
#[test]
fn upgrade_old_data_dir_and_add_uuid_column() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = Engine::open(dir.path()).expect("open old-style dir");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, v LONG)");
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 10:01:00', 2)",
        );
    }
    let engine = Engine::open(dir.path()).expect("reopen after upgrade");
    ok(&engine, "ALTER TABLE t ADD COLUMN id UUID");
    // Pre-upgrade rows get the UUID NULL sentinel.
    assert_eq!(
        text_rows(&engine, "SELECT v, id FROM t ORDER BY ts"),
        vec![vec![Some("1".into()), None], vec![Some("2".into()), None]]
    );
    // New UUID rows still work after the upgrade.
    ok(
        &engine,
        &format!("INSERT INTO t VALUES ('2026-12-11 10:02:00', 3, '{A}')"),
    );
    assert_eq!(
        text_rows(&engine, "SELECT id FROM t ORDER BY ts DESC LIMIT 1"),
        vec![vec![Some(A.into())]]
    );
}

// --- PostgreSQL wire (the protocol psycopg speaks) --------------------------

#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_binary_null_and_all_zero_parameters() {
    use bytes::BytesMut;
    use std::error::Error as StdError;
    use tokio_postgres::types::{FromSql, IsNull, ToSql, Type};
    use tokio_postgres::{Client, Config, NoTls};

    // A local ToSql/FromSql wrapper so the test can send/read the raw
    // 16-byte UUID field with OID 2950 (esuyo's Uuid has no tokio-postgres
    // impl; psycopg speaks exactly these bytes).
    #[derive(Debug, Clone, Copy)]
    struct WUuid(esuyo_tsdb::Uuid);
    impl ToSql for WUuid {
        fn to_sql(
            &self,
            ty: &Type,
            out: &mut BytesMut,
        ) -> Result<IsNull, Box<dyn StdError + Sync + Send>> {
            if *ty == Type::UUID {
                out.extend_from_slice(self.0.as_bytes());
            } else if *ty == Type::UNKNOWN {
                out.extend_from_slice(self.0.to_string().as_bytes());
            } else {
                return Err("expected uuid type".into());
            }
            Ok(IsNull::No)
        }
        tokio_postgres::types::to_sql_checked!();
        fn accepts(ty: &Type) -> bool {
            *ty == Type::UUID || *ty == Type::UNKNOWN
        }
    }
    impl<'a> FromSql<'a> for WUuid {
        fn from_sql(_ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn StdError + Sync + Send>> {
            let arr: [u8; 16] = raw.try_into().map_err(|_| "bad uuid width")?;
            Ok(WUuid(esuyo_tsdb::Uuid::from_bytes(arr)))
        }
        fn accepts(ty: &Type) -> bool {
            *ty == Type::UUID
        }
    }

    async fn connect(addr: std::net::SocketAddr) -> Client {
        let mut cfg = Config::new();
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

    let dir = tempfile::tempdir().expect("dir");
    let engine = std::sync::Arc::new(Engine::open(dir.path()).expect("open"));
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, id UUID)")
        .expect("create");
    let cfg = esuyo_tsdb::pg::PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: esuyo_tsdb::pg::AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(std::sync::Arc::clone(&engine), cfg)
        .await
        .expect("start");
    let client = connect(server.local_addr()).await;

    // A NULL UUID returned through a prepared statement (binary result
    // format) must be SQL NULL, never the all-zero sentinel value.
    let ins = client
        .prepare_typed(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', NULL), ('2026-12-11 10:01:00', $1::uuid)",
            &[Type::UUID],
        )
        .await
        .expect("prepare insert");
    client
        .execute(&ins, &[&WUuid(esuyo_tsdb::Uuid::parse(A).expect("uuid"))])
        .await
        .expect("inserts");
    let stmt = client
        .prepare("SELECT id FROM t ORDER BY ts")
        .await
        .expect("prepare");
    let rows = client.query(&stmt, &[]).await.expect("query");
    let values: Vec<Option<WUuid>> = rows.iter().map(|r| r.get::<_, Option<WUuid>>(0)).collect();
    assert_eq!(values.len(), 2);
    assert!(values[0].is_none(), "NULL UUID must round-trip as NULL");
    assert_eq!(values[1].map(|u| u.0.to_string()).as_deref(), Some(A));

    // A typed (OID 2950) all-zero binary parameter is rejected with 22003.
    let zero = WUuid(esuyo_tsdb::Uuid::parse(ZERO).expect("zero uuid"));
    let ins_zero = client
        .prepare_typed(
            "INSERT INTO t VALUES ('2026-12-11 10:02:00', $1::uuid)",
            &[Type::UUID],
        )
        .await
        .expect("prepare zero insert");
    let err = client
        .execute(&ins_zero, &[&zero])
        .await
        .expect_err("all-zero parameter must be rejected");
    assert_eq!(
        err.code().map(|c| c.code()),
        Some("22003"),
        "all-zero parameter SQLSTATE: {err}"
    );
    let rows = client.query(&stmt, &[]).await.expect("query after");
    assert_eq!(rows.len(), 2, "rejected parameter stored nothing");
}
