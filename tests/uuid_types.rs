//! First-class UUID/GUID column type (docs/KDB-PARITY.md item 5,
//! design `docs/design/UUID.md`).
//!
//! Covers the full integration surface: SQL literals/casts, the
//! all-zero NULL sentinel (including rejection of genuine all-zero
//! writes), comparisons/ordering/GROUP BY/DISTINCT/joins,
//! `gen_random_uuid()`, INSERT, both binary COPY directions, ALTER
//! ADD/DROP COLUMN, CLUSTER BY + DELETE, WAL record encoding and
//! replica apply, protocol-version fail-closed, offline backup/restore,
//! and the PostgreSQL wire round trip (the protocol psycopg speaks).

use std::sync::Arc;

use esuyo_tsdb::repl::log::{Wal, WalConfig, WalSync};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    ops, ColumnData, ColumnDef, ColumnType, Date, Engine, EngineOptions, Error, LogRecord,
    QueryResult, RecordKind, ReplConfig, ReplState, Value,
};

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

fn value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    f(&Engine::open(dir.path()).expect("open disk engine"));
}

/// Canonical text literals, `CAST`/`::` forms, the `GUID` parse alias,
/// and the all-zero NULL sentinel (genuine all-zero writes are
/// rejected on every value-bearing path).
#[test]
fn uuid_literals_casts_and_null_sentinel() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (ts TIMESTAMP, id UUID)");
        ok(
            engine,
            &format!(
                "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', '{A}'), \
             ('2026-12-11 10:01:00', CAST('{B}' AS UUID)), \
             ('2026-12-11 10:02:00', '{C}'::uuid), \
             ('2026-12-11 10:03:00', NULL)"
            ),
        );
        assert_eq!(
            text_rows(engine, "SELECT id FROM t ORDER BY ts"),
            vec![vec![some(A)], vec![some(B)], vec![some(C)], vec![None]],
            "canonical lowercase text form and NULL round trip"
        );
        // A stored NULL is the all-zero GUID on disk / in memory.
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM t WHERE id IS NULL"),
            vec![vec![Value::Long(1)]]
        );
        // Genuine all-zero is reserved for NULL: refuse with 22003.
        match engine.execute(&format!(
            "INSERT INTO t VALUES ('2026-12-11 10:04:00', '{ZERO}')"
        )) {
            Err(Error::Overflow(m)) => {
                assert!(m.contains("reserved for NULL"), "{m}");
            }
            other => panic!("expected all-zero overflow, got {other:?}"),
        }
        assert_eq!(
            value_rows(engine, "SELECT COUNT(*) FROM t"),
            vec![vec![Value::Long(4)]],
            "the rejected insert stored nothing"
        );
        // Malformed text is a parse error, never a silent NULL.
        assert!(engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:05:00', 'not-a-uuid')")
            .is_err());
        // `GUID` is accepted as a parse alias and normalised to uuid.
        ok(engine, "CREATE TABLE g (ts TIMESTAMP, id GUID)");
        ok(
            engine,
            &format!("INSERT INTO g VALUES ('2026-12-11 10:00:00', '{A}')"),
        );
        assert_eq!(text_rows(engine, "SELECT id FROM g"), vec![vec![some(A)]]);
    });
}

/// Equality, ordering, `GROUP BY`, `DISTINCT` and hash joins over the
/// raw 16-byte key.
#[test]
fn uuid_comparisons_grouping_distinct_and_joins() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE a (ts TIMESTAMP, k UUID, v LONG)");
        ok(engine, "CREATE TABLE b (ts TIMESTAMP, k UUID, label TEXT)");
        ok(
            engine,
            &format!(
                "INSERT INTO a VALUES \
             ('2026-12-11 10:00:00', '{B}', 1), \
             ('2026-12-11 10:01:00', '{A}', 2), \
             ('2026-12-11 10:02:00', '{B}', 3), \
             ('2026-12-11 10:03:00', '{C}', 4)"
            ),
        );
        ok(
            engine,
            &format!(
                "INSERT INTO b VALUES \
             ('2026-12-11 10:00:00', '{A}', 'alpha'), \
             ('2026-12-11 10:01:00', '{B}', 'bravo')"
            ),
        );

        // Comparisons coerce unknown text literals to UUID.
        assert_eq!(
            value_rows(engine, &format!("SELECT COUNT(*) FROM a WHERE k = '{B}'")),
            vec![vec![Value::Long(2)]]
        );
        assert_eq!(
            text_rows(engine, "SELECT k FROM a ORDER BY k"),
            vec![vec![some(B)], vec![some(B)], vec![some(A)], vec![some(C)]],
            "bytewise ordering: all-zero-prefixed B first, then A, then C"
        );
        assert_eq!(
            text_rows(
                engine,
                &format!("SELECT k FROM a WHERE k > '{B}' ORDER BY k")
            ),
            vec![vec![some(A)], vec![some(C)]]
        );

        // GROUP BY / DISTINCT / COUNT(DISTINCT).
        assert_eq!(
            text_rows(engine, "SELECT k, COUNT(*) FROM a GROUP BY k ORDER BY k"),
            vec![
                vec![some(B), some("2")],
                vec![some(A), some("1")],
                vec![some(C), some("1")],
            ]
        );
        assert_eq!(
            text_rows(engine, "SELECT DISTINCT k FROM a ORDER BY k"),
            vec![vec![some(B)], vec![some(A)], vec![some(C)]]
        );
        assert_eq!(
            value_rows(engine, "SELECT COUNT(DISTINCT k) FROM a"),
            vec![vec![Value::Long(3)]]
        );

        // Hash join keyed on the 16 raw bytes.
        assert_eq!(
            text_rows(
                engine,
                "SELECT a.k, b.label FROM a JOIN b ON a.k = b.k ORDER BY a.k"
            ),
            vec![
                vec![some(B), some("bravo")],
                vec![some(B), some("bravo")],
                vec![some(A), some("alpha")],
            ]
        );
    });
}

/// `gen_random_uuid()` / `gen_random_guid()` produce version-4,
/// non-sentinel, distinct values (and are usable in INSERT).
#[test]
fn gen_random_uuid_values() {
    let engine = Engine::in_memory();
    match value_rows(&engine, "SELECT gen_random_uuid(), gen_random_guid()") {
        rows if rows.len() == 1 => {
            let (u, g) = match (&rows[0][0], &rows[0][1]) {
                (Value::Uuid(u), Value::Uuid(g)) => (*u, *g),
                other => panic!("expected uuid values, got {other:?}"),
            };
            assert!(!u.is_null() && !g.is_null());
            assert_ne!(u, g);
            assert_eq!(u.as_bytes()[6] >> 4, 4, "version nibble");
            assert_eq!(g.as_bytes()[8] >> 6, 2, "variant bits");
        }
        other => panic!("expected one row, got {other:?}"),
    }
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, id UUID)");
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', gen_random_uuid())",
    );
    assert_eq!(
        value_rows(&engine, "SELECT COUNT(*) FROM t WHERE id IS NOT NULL"),
        vec![vec![Value::Long(1)]]
    );
}

/// ALTER ADD COLUMN (with a UUID default) and DROP COLUMN on both
/// backends.
#[test]
fn alter_add_drop_uuid_column() {
    both_backends(|engine| {
        ok(engine, "CREATE TABLE t (ts TIMESTAMP, v LONG)");
        ok(
            engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1), \
             ('2026-12-11 10:01:00', 2)",
        );
        ok(
            engine,
            &format!("ALTER TABLE t ADD COLUMN id UUID DEFAULT '{A}'::uuid"),
        );
        assert_eq!(
            text_rows(engine, "SELECT id FROM t ORDER BY ts"),
            vec![vec![some(A)], vec![some(A)]]
        );
        ok(engine, "ALTER TABLE t DROP COLUMN id");
        assert_eq!(
            text_rows(engine, "SELECT * FROM t ORDER BY ts"),
            vec![
                vec![some("2026-12-11 10:00:00.000000"), some("1")],
                vec![some("2026-12-11 10:01:00.000000"), some("2")],
            ]
        );
    });
}

/// A UUID column may coexist with a symbol cluster key; DELETE
/// tombstones and sealed slices keep the UUID bytes intact.
#[test]
fn cluster_by_delete_with_uuid_column() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, id UUID) CLUSTER BY (sym)",
        );
        ok(
            engine,
            &format!(
                "INSERT INTO t VALUES \
             ('2026-12-11 10:00:00', 'A', '{A}'), \
             ('2026-12-11 10:01:00', 'A', '{B}'), \
             ('2026-12-11 10:02:00', 'B', '{C}')"
            ),
        );
        ok(engine, "DELETE FROM t WHERE sym = 'A'");
        assert_eq!(
            text_rows(engine, "SELECT sym, id FROM t ORDER BY ts"),
            vec![vec![some("B"), some(C)]]
        );
        ok(
            engine,
            &format!("INSERT INTO t VALUES ('2026-12-11 10:03:00', 'B', '{A}')"),
        );
        assert_eq!(
            text_rows(engine, "SELECT id FROM t ORDER BY ts"),
            vec![vec![some(C)], vec![some(A)]]
        );
    });
}

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let cfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(role);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("engine");
    (Arc::new(engine), state)
}

/// WAL records carrying UUID columns encode/decode byte-exactly and
/// replay positionally on a replica. The protocol is bumped (now v5) so
/// an older follower refuses the handshake instead of skipping the
/// UUID records and diverging.
#[test]
fn wal_uuid_roundtrip_replica_apply_and_protocol_version() {
    const {
        assert!(
            esuyo_tsdb::repl::net::PROTO_VERSION >= 4,
            "old followers must refuse UUID WAL records"
        );
    }

    // 1. WAL encode/decode round trip.
    let dir = tempfile::tempdir().expect("tempdir");
    let wal_dir = dir.path().join("wal");
    let rec = RecordKind::Append {
        table: "t".to_string(),
        date: Date::new(2026, 12, 11).expect("date"),
        start_row: 0,
        columns: vec![
            ColumnData::Timestamp(vec![100, 200]),
            ColumnData::Uuid(vec![
                esuyo_tsdb::Uuid::parse(A).expect("uuid A"),
                esuyo_tsdb::Uuid::parse(B).expect("uuid B"),
            ]),
        ],
    };
    {
        let wal = Wal::open(
            &wal_dir,
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::None,
            },
        )
        .expect("wal");
        wal.append(rec.clone(), 1).expect("append");
        let got = wal.read_at(1).expect("read").expect("record");
        match got.kind {
            RecordKind::Append { columns, .. } => match &columns[1] {
                ColumnData::Uuid(v) => {
                    assert_eq!(v.len(), 2);
                    assert_eq!(v[0].to_string(), A);
                    assert_eq!(v[1].to_string(), B);
                }
                other => panic!("expected UUID column, got {other:?}"),
            },
            other => panic!("expected Append, got {other:?}"),
        }
    }

    // 2. Positional apply on a replica (no network needed).
    let rdir = tempfile::tempdir().expect("rdir");
    let (replica, _state) = repl_engine(rdir.path(), Role::Replica, "uuid-replica");
    let create = LogRecord::new(
        1,
        1,
        RecordKind::CreateTable {
            name: "t".to_string(),
            schema: vec![
                ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
                ColumnDef::new("id", ColumnType::Uuid).expect("id"),
            ],
            cluster_by: None,
            primary_key: Vec::new(),
        },
    );
    replica.apply_log_record(&create).expect("create");
    replica
        .apply_log_record(&LogRecord::new(2, 1, rec))
        .expect("append");
    assert_eq!(
        text_rows(&replica, "SELECT id FROM t ORDER BY ts"),
        vec![vec![some(A)], vec![some(B)]]
    );
}

/// Offline backup/restore preserves UUID column bytes.
#[test]
fn backup_restore_uuid() {
    let dir = tempfile::tempdir().expect("dir");
    let data = dir.path().join("data");
    {
        let engine = Engine::open(&data).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, id UUID)");
        ok(
            &engine,
            &format!("INSERT INTO t VALUES ('2026-12-11 10:00:00', '{A}')"),
        );
    } // release the data-dir lock
    let backup = dir.path().join("backup");
    let restored = dir.path().join("restored");
    ops::backup_data_dir(&data, &backup).expect("backup");
    ops::verify_backup(&backup).expect("verify");
    ops::restore_backup(&backup, &restored).expect("restore");
    let engine = Engine::open(&restored).expect("reopen");
    assert_eq!(text_rows(&engine, "SELECT id FROM t"), vec![vec![some(A)]]);
}

// --- PostgreSQL wire (the protocol psycopg speaks) --------------------------

#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uuid_wire_roundtrip_and_binary_copy() {
    use futures::{SinkExt, StreamExt};
    use tokio_postgres::{Client, Config, NoTls};

    fn binary_header() -> Vec<u8> {
        let mut b = b"PGCOPY\n\xff\r\n\0".to_vec();
        b.extend_from_slice(&0i32.to_be_bytes());
        b.extend_from_slice(&0i32.to_be_bytes());
        b
    }
    fn field(buf: &mut Vec<u8>, bytes: &[u8]) {
        buf.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
        buf.extend_from_slice(bytes);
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
    async fn text(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
        let msgs = client.simple_query(sql).await.expect("simple query");
        let mut out = Vec::new();
        for m in &msgs {
            if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
                out.push(
                    (0..r.len())
                        .map(|c| r.get(c).map(|s| s.to_string()))
                        .collect(),
                );
            }
        }
        out
    }

    let dir = tempfile::tempdir().expect("dir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open"));
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, id UUID, note TEXT)")
        .expect("create");
    let cfg = esuyo_tsdb::pg::PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: esuyo_tsdb::pg::AuthMode::Trust,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(Arc::clone(&engine), cfg)
        .await
        .expect("start");
    let addr = server.local_addr();
    let client = connect(addr).await;

    // Text-protocol INSERT + SELECT (what a psycopg text round trip does).
    client
        .simple_query(&format!(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', '{A}', 'first')"
        ))
        .await
        .expect("insert text");
    assert_eq!(
        text(&client, "SELECT id, note FROM t").await,
        vec![vec![some(A), some("first")]]
    );

    // Text parameter cast to uuid: review-catalog3 R2 infers the cast
    // target for bare placeholders, so spell the text input cast.
    client
        .execute(
            "INSERT INTO t VALUES ('2026-12-11 10:01:00', CAST($1::text AS uuid), 'param')",
            &[&B],
        )
        .await
        .expect("insert typed param");
    let stmt = client
        .prepare("SELECT id FROM t ORDER BY ts")
        .await
        .expect("prepare");
    assert_eq!(
        stmt.columns()[0].type_().oid(),
        2950,
        "uuid OID in RowDescription"
    );
    assert_eq!(
        text(&client, "SELECT id FROM t ORDER BY ts").await,
        vec![vec![some(A)], vec![some(B)]]
    );

    // Binary COPY IN: one row (timestamp i64, uuid 16 bytes, text).
    let mut payload = binary_header();
    payload.extend_from_slice(&3i16.to_be_bytes());
    field(&mut payload, &850_298_402_000_000i64.to_be_bytes());
    field(
        &mut payload,
        esuyo_tsdb::Uuid::parse(C).expect("uuid").as_bytes(),
    );
    field(&mut payload, b"copied");
    payload.extend_from_slice(&(-1i16).to_be_bytes());
    let sink = client
        .copy_in("COPY t FROM STDIN WITH (FORMAT binary)")
        .await
        .expect("copy in");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::copy_from_slice(&payload))
        .await
        .expect("send copy");
    sink.finish().await.expect("finish copy");
    assert_eq!(
        text(&client, "SELECT id FROM t ORDER BY id").await,
        vec![vec![some(B)], vec![some(A)], vec![some(C)]]
    );

    // A wrong-width UUID field is a data error, not a silent truncation.
    let mut bad = binary_header();
    bad.extend_from_slice(&3i16.to_be_bytes());
    field(&mut bad, &850_298_402_001_000i64.to_be_bytes());
    field(&mut bad, b"short");
    field(&mut bad, b"x");
    bad.extend_from_slice(&(-1i16).to_be_bytes());
    let sink = client
        .copy_in("COPY t FROM STDIN WITH (FORMAT binary)")
        .await
        .expect("copy in bad");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::copy_from_slice(&bad))
        .await
        .expect("send bad copy");
    assert!(sink.finish().await.is_err(), "5-byte UUID must be refused");

    // Binary COPY OUT: UUID field length is exactly 16 and bytes match.
    let stream = client
        .copy_out("COPY t TO STDOUT WITH (FORMAT binary)")
        .await
        .expect("copy out");
    tokio::pin!(stream);
    let mut data = Vec::new();
    while let Some(chunk) = stream.next().await {
        data.extend_from_slice(&chunk.expect("copy chunk"));
    }
    assert!(data.starts_with(b"PGCOPY\n\xff\r\n\0"));
    let mut i = 19usize;
    let ncols = i16::from_be_bytes(data[i..i + 2].try_into().expect("ncols"));
    i += 2;
    assert_eq!(ncols, 3);
    let mut lens = Vec::new();
    let mut bodies = Vec::new();
    for _ in 0..ncols {
        let len = i32::from_be_bytes(data[i..i + 4].try_into().expect("len"));
        i += 4;
        lens.push(len);
        if len >= 0 {
            bodies.push(data[i..i + len as usize].to_vec());
            i += len as usize;
        }
    }
    assert_eq!(lens[1], 16, "binary UUID field is 16 bytes");
    assert_eq!(
        esuyo_tsdb::Uuid::from_bytes(bodies[1][..].try_into().expect("16 bytes")).to_string(),
        A
    );
}
