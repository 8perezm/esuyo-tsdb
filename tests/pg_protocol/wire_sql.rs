use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn session_selects_and_unsupported_statements() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    let rows = client
        .query("SELECT version()", &[])
        .await
        .expect("version");
    assert!(rows[0].get::<_, String>(0).contains("16.0"));
    let rows = client.query("SELECT current_database(), current_schema(), current_user, session_user, pg_backend_pid()", &[]).await.expect("session selects");
    assert_eq!(rows[0].get::<_, String>(0), "esuyo");
    assert_eq!(rows[0].get::<_, String>(1), "public");
    assert_eq!(rows[0].get::<_, String>(2), "esuyo");
    assert_eq!(rows[0].get::<_, String>(3), "esuyo");
    assert!(rows[0].get::<_, i64>(4) > 0);

    let rows = client.query("SELECT 1", &[]).await.expect("select 1");
    assert_eq!(rows[0].get::<_, i32>(0), 1);

    for sql in ["LISTEN chan", "NOTIFY chan, 'x'", "UNLISTEN chan"] {
        client
            .batch_execute(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql} must succeed: {e}"));
    }
    // DEALLOCATE is accepted (no-op tag).
    client
        .batch_execute("DEALLOCATE ALL")
        .await
        .expect("deallocate");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transaction_status_bytes_and_failed_transaction() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, msgs) = raw_connect(addr, "esuyo").await;
    assert_eq!(ready_status(&msgs), Some(b'I'), "idle at connect");

    // BEGIN -> 'T'
    let msgs = raw_simple(&mut stream, "BEGIN").await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'T'));

    // A write inside the transaction stages invisibly (real
    // transactions, the TRANSACTIONS design notes).
    let msgs = raw_simple(
        &mut stream,
        "INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'NVDA', 100.0, 1, true)",
    )
    .await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'T'));

    // An error inside the transaction -> 'E'
    let msgs = raw_simple(&mut stream, "SELECT * FROM no_such_table").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42P01"));
    assert_eq!(ready_status(&msgs), Some(b'E'));

    // Further statements are rejected with 25P02 until ROLLBACK.
    let msgs = raw_simple(&mut stream, "SELECT 1").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("25P02"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'E'));

    // ROLLBACK ends the block -> 'I' and discards the staged INSERT
    // (real transactions, the TRANSACTIONS design notes).
    let msgs = raw_simple(&mut stream, "ROLLBACK").await;
    assert_eq!(ready_status(&msgs), Some(b'I'), "{msgs:?}");
    let msgs = raw_simple(
        &mut stream,
        "SELECT count(*) FROM trades WHERE sym = 'NVDA'",
    )
    .await;
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("count row");
    assert_eq!(decode_text_row(&row.1)[0].as_deref(), Some("0"));

    // COMMIT path returns to idle as well.
    let msgs = raw_simple(&mut stream, "BEGIN").await;
    assert_eq!(ready_status(&msgs), Some(b'T'));
    let msgs = raw_simple(&mut stream, "COMMIT").await;
    assert_eq!(ready_status(&msgs), Some(b'I'));
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transactions_via_client_commit_and_rollback() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    // Real commit path.
    let tx = client.transaction().await.expect("begin tx");
    tx.execute(
        "INSERT INTO trades VALUES ('2026-12-11 15:00:00', 'AMD', 10.0, 2, true)",
        &[],
    )
    .await
    .expect("insert in tx");
    tx.commit().await.expect("commit");
    let rows = client
        .query("SELECT count(*) FROM trades WHERE sym = $1", &[&"AMD"])
        .await
        .expect("count amd");
    assert_eq!(rows[0].get::<_, i64>(0), 1);

    // Real rollback: the staged insert is discarded.
    let tx = client.transaction().await.expect("begin tx2");
    tx.execute(
        "INSERT INTO trades VALUES ('2026-12-11 16:00:00', 'INTC', 20.0, 3, true)",
        &[],
    )
    .await
    .expect("insert in tx2");
    tx.rollback().await.expect("rollback");
    let rows = client
        .query("SELECT count(*) FROM trades WHERE sym = $1", &[&"INTC"])
        .await
        .expect("count intc");
    assert_eq!(
        rows[0].get::<_, i64>(0),
        0,
        "rollback must discard the staged insert"
    );
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Catalogs + psql introspection SQL
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn catalog_virtual_tables() {
    let engine = seeded_engine();
    let (addr, handle) = start_server(engine.clone(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    // pg_class sees the user table.
    let rows = client
        .query(
            "SELECT relname, relkind FROM pg_class WHERE relname = 'trades'",
            &[],
        )
        .await
        .expect("pg_class");
    assert_eq!(rows.len(), 1);
    // relname is `name` (19) and decodes as String; relkind is the PG
    // single-byte `"char"` type (18), which tokio-postgres has no String
    // decoder for, so read its rendering through the text protocol (D7).
    let relname: String = rows[0].get(0);
    assert_eq!(relname, "trades");
    let msgs = client
        .simple_query("SELECT relkind FROM pg_class WHERE relname = 'trades'")
        .await
        .expect("pg_class relkind");
    let relkind = msgs.into_iter().find_map(|m| match m {
        tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
        _ => None,
    });
    assert_eq!(relkind.as_deref(), Some("r"));

    // pg_catalog-qualified and bare spellings both resolve.
    let rows = client
        .query(
            "SELECT count(*) FROM pg_catalog.pg_class WHERE relname = 'trades'",
            &[],
        )
        .await
        .expect("pg_catalog.pg_class");
    assert_eq!(rows[0].get::<_, i64>(0), 1);

    // pg_attribute join finds the 5 trades columns plus the 6
    // system columns (F10, constraints4: ctid/xmin/cmin/xmax/cmax/
    // tableoid with negative attnums, as in PostgreSQL).
    let rows = client
        .query(
            "SELECT count(*) FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid WHERE c.relname = 'trades'",
            &[],
        )
        .await
        .expect("pg_attribute join");
    assert_eq!(rows[0].get::<_, i64>(0), 11);

    // information_schema views.
    let rows = client
        .query(
            "SELECT table_name FROM information_schema.tables WHERE table_name = 'trades'",
            &[],
        )
        .await
        .expect("is.tables");
    assert_eq!(rows.len(), 1);
    let rows = client
        .query(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'trades' ORDER BY ordinal_position",
            &[],
        )
        .await
        .expect("is.columns");
    let cols: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    assert_eq!(cols, vec!["ts", "sym", "px", "qty", "flag"]);
    let rows = client
        .query(
            "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name",
            &[],
        )
        .await
        .expect("is.schemata");
    let names: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    assert!(names.contains(&"public".to_string()), "{names:?}");
    assert!(
        names.contains(&"information_schema".to_string()),
        "{names:?}"
    );

    // pg_database / pg_namespace / pg_type smoke tests.
    let rows = client
        .query("SELECT datname FROM pg_database", &[])
        .await
        .expect("pg_database");
    assert!(rows.iter().any(|r| r.get::<_, String>(0) == "esuyo"));
    let rows = client
        .query("SELECT nspname FROM pg_namespace ORDER BY nspname", &[])
        .await
        .expect("pg_namespace");
    let names: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    assert!(
        names.contains(&"public".to_string()) && names.contains(&"pg_catalog".to_string()),
        "{names:?}"
    );
    let rows = client
        .query("SELECT typname FROM pg_type WHERE oid = 701", &[])
        .await
        .expect("pg_type");
    assert_eq!(rows[0].get::<_, String>(0), "float8");

    // Stub catalogs exist with the right columns (empty is fine).
    for sql in [
        "SELECT count(*) FROM pg_proc",
        "SELECT count(*) FROM pg_index",
        "SELECT count(*) FROM pg_constraint",
        "SELECT count(*) FROM pg_am",
        "SELECT count(*) FROM pg_tablespace",
        "SELECT count(*) FROM pg_roles",
        "SELECT count(*) FROM pg_settings WHERE name = 'server_version'",
    ] {
        let rows = client
            .query(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows.len(), 1, "{sql}");
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn psql_introspection_sql() {
    // The SQL psql 16 issues for \l, \dt, \d t, \dn and \conninfo
    // (simplified only where the real queries use constructs this engine
    // does not support; the catalogs/functions they touch are real).
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    // \l -> databases list
    let rows = client
        .query("SELECT datname FROM pg_database ORDER BY datname", &[])
        .await
        .expect("\\l");
    assert!(rows.iter().any(|r| r.get::<_, String>(0) == "esuyo"));

    // \dt -> relations in the current schema
    let rows = client
        .query(
            "SELECT relname FROM pg_class WHERE relkind = 'r' AND relnamespace = \
             (SELECT oid FROM pg_namespace WHERE nspname = 'public') ORDER BY relname",
            &[],
        )
        .await
        .expect("\\dt");
    let names: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    assert!(
        names.contains(&"trades".to_string()) && names.contains(&"quotes".to_string()),
        "{names:?}"
    );

    // \d trades -> columns of one table
    let rows = client
        .query(
            "SELECT a.attname FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid \
             WHERE c.relname = 'trades' ORDER BY a.attnum",
            &[],
        )
        .await
        .expect("\\d trades");
    let cols: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    // ORDER BY attnum: the 6 system columns (attnum -6..-1, F10)
    // precede the 5 user columns.
    assert_eq!(
        cols,
        vec!["tableoid", "cmax", "xmax", "cmin", "xmin", "ctid", "ts", "sym", "px", "qty", "flag"]
    );

    // \dn -> schemas
    let rows = client
        .query("SELECT nspname FROM pg_namespace ORDER BY nspname", &[])
        .await
        .expect("\\dn");
    assert!(rows.iter().any(|r| r.get::<_, String>(0) == "public"));

    // \conninfo -> connection identity pieces
    let rows = client
        .query("SELECT current_database(), current_user, version()", &[])
        .await
        .expect("\\conninfo");
    assert_eq!(rows[0].get::<_, String>(0), "esuyo");
    assert_eq!(rows[0].get::<_, String>(1), "esuyo");
    assert!(rows[0].get::<_, String>(2).contains("16.0"));
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Time-series SQL over the wire
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn timeseries_sql_over_wire() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    // SAMPLE BY through a prepared statement.
    let stmt = client
        .prepare("SELECT ts, sym, AVG(px), COUNT(*) FROM trades SAMPLE BY 1h ORDER BY ts, sym")
        .await
        .expect("prepare sample by");
    let rows = client.query(&stmt, &[]).await.expect("sample by");
    // Buckets: 10:00 AAPL x2, 10:00 MSFT x1, 11:00 AAPL x1.
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].get::<_, String>(1), "AAPL");
    assert!((rows[0].get::<_, f64>(2) - 191.75).abs() < 1e-9);
    assert_eq!(rows[0].get::<_, i64>(3), 2);

    // LATEST ON.
    let rows = client
        .query(
            "SELECT sym, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym",
            &[],
        )
        .await
        .expect("latest on");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, String>(0), "AAPL");
    assert_eq!(rows[0].get::<_, i64>(1), 10);
    assert_eq!(rows[1].get::<_, String>(0), "MSFT");
    assert_eq!(rows[1].get::<_, i64>(1), 25);

    // ASOF JOIN: latest quote at or before each trade.
    let rows = client
        .query(
            "SELECT t.sym, q.px FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym",
            &[],
        )
        .await
        .expect("asof join");
    assert_eq!(rows.len(), 4);
    let got: Vec<(String, Option<f64>)> = rows
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, Option<f64>>(1)))
        .collect();
    assert_eq!(got[0], ("AAPL".to_string(), Some(190.0)));
    assert_eq!(got[1], ("AAPL".to_string(), Some(190.0)));
    assert_eq!(got[2], ("MSFT".to_string(), Some(401.0)));
    assert_eq!(got[3], ("AAPL".to_string(), Some(191.9)));
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Grafana-style queries
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn grafana_queries() {
    let engine = seeded_engine();
    let (addr, handle) = start_server(engine.clone(), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    let epoch_1000 = (days_from_civil(2026, 12, 11) * 86_400 + 36_000) as f64;

    // The canonical Grafana shape: epoch-minute buckets as float8 "time".
    let stmt = client
        .prepare(
            "SELECT floor(extract(epoch from ts)/60)*60 AS \"time\", avg(px) AS \"avg\" \
             FROM trades \
             WHERE ts BETWEEN '2026-12-11T10:00:00Z' AND '2026-12-11T11:00:00Z' \
             GROUP BY 1 ORDER BY 1",
        )
        .await
        .expect("prepare grafana");
    // extract() is numeric (PG14+), so floor(...) * 60 is numeric too.
    assert_eq!(stmt.columns()[0].type_().oid(), Type::NUMERIC.oid());
    let rows = simple_text_rows(
        &mut client,
        "SELECT floor(extract(epoch from ts)/60)*60 AS \"time\", avg(px) AS \"avg\" \
         FROM trades \
         WHERE ts BETWEEN '2026-12-11T10:00:00Z' AND '2026-12-11T11:00:00Z' \
         GROUP BY 1 ORDER BY 1",
    )
    .await;
    assert_eq!(rows.len(), 3, "rows: {rows:?}");
    let v = |r: usize, c: usize| rows[r][c].as_deref().unwrap().parse::<f64>().unwrap();
    assert!((v(0, 0) - epoch_1000).abs() < 1e-6);
    assert!((v(0, 1) - 191.75).abs() < 1e-9);
    assert!((v(1, 0) - (epoch_1000 + 60.0)).abs() < 1e-6);
    assert!((v(2, 0) - (epoch_1000 + 3600.0)).abs() < 1e-6);

    // date_part('epoch') and to_timestamp(double).
    let rows = client
        .query(
            "SELECT date_part('epoch', ts) FROM trades ORDER BY ts LIMIT 1",
            &[],
        )
        .await
        .expect("date_part");
    assert!((rows[0].get::<_, f64>(0) - epoch_1000).abs() < 1e-6);
    let rows = simple_text_rows(&mut client, "SELECT to_timestamp(0)").await;
    // to_timestamp returns timestamptz: text timestamps
    // carry six fractional digits (microseconds) plus the session offset.
    assert_eq!(rows[0][0].as_deref(), Some("1970-01-01 00:00:00+00"));

    // date_trunc form.
    let rows = client
        .query(
            "SELECT date_trunc('minute', ts) AS \"time\", avg(px) FROM trades GROUP BY 1 ORDER BY 1",
            &[],
        )
        .await
        .expect("date_trunc");
    assert_eq!(rows.len(), 3);

    // ::timestamp / ::timestamptz casts (timestamptz is treated as UTC).
    let rows = simple_text_rows(
        &mut client,
        "SELECT count(*) FROM trades WHERE ts >= '2026-12-11 10:00:30+00:00'::timestamptz \
         AND ts < '2026-12-12'::timestamp",
    )
    .await;
    assert_eq!(rows[0][0].as_deref(), Some("3"));

    // Cross-check one Grafana result against the engine directly.
    let engine_rows = engine_value_rows(
        &engine,
        "SELECT floor(extract(epoch from ts)/60)*60, avg(px) FROM trades \
         WHERE ts BETWEEN '2026-12-11T10:00:00Z' AND '2026-12-11T11:00:00Z' GROUP BY 1 ORDER BY 1",
    );
    assert_eq!(engine_rows.len(), 3);
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Concurrency, streaming, limits, fuzz
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_clients() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Scram, Some("pw")).await;
    let mut joins = Vec::new();
    for n in 0..16 {
        joins.push(tokio::spawn(async move {
            let client = connect_ok(addr, "esuyo", Some("pw")).await;
            let stmt = client
                .prepare_typed("SELECT count(*) FROM trades WHERE qty > $1", &[Type::INT8])
                .await
                .expect("prepare");
            let rows = client.query(&stmt, &[&(n as i64)]).await.expect("query");
            rows[0].get::<_, i64>(0)
        }));
    }
    for join in joins {
        let count = join.await.expect("task");
        assert!(count >= 1);
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streamed_million_rows() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create big");
    // Seed 1024 rows, then double via INSERT... SELECT to >1M rows.
    let mut values = String::from("INSERT INTO big VALUES ");
    for i in 0..1024 {
        if i > 0 {
            values.push(',');
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S{}', {}.5, {})",
            i / 60,
            i % 60,
            i % 10,
            i,
            i
        ));
    }
    engine.execute(&values).expect("seed big");
    loop {
        let n: i64 = match engine.execute("SELECT count(*) FROM big").expect("count") {
            QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
                Some(Value::Long(v)) => *v,
                other => panic!("unexpected count value {other:?}"),
            },
            other => panic!("unexpected result {other:?}"),
        };
        if n >= 1_000_000 {
            break;
        }
        engine
            .execute("INSERT INTO big SELECT * FROM big")
            .expect("double big");
    }

    let engine = Arc::new(engine);
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;
    let stmt = client
        .prepare("SELECT ts, sym, px, qty FROM big")
        .await
        .expect("prepare big");
    let stream = client
        .query_raw(&stmt, std::iter::empty::<&str>())
        .await
        .expect("stream");
    let mut stream = Box::pin(stream);
    let mut count = 0usize;
    while let Some(row) = stream.next().await {
        let row = row.expect("stream row");
        let _qty = row.get::<_, i64>(3);
        count += 1;
    }
    assert!(count >= 1_000_000, "streamed {count} rows");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn connection_limit_returns_53300() {
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("addr");
    let mut config = base_config(listen, AuthMode::Trust, None);
    config.max_connections = 2;
    let handle = start(seeded_engine(), config).await.expect("start");
    let addr = handle.local_addr();

    // Occupy both slots with raw connections that completed startup.
    let (held1, _) = raw_connect(addr, "esuyo").await;
    let (held2, _) = raw_connect(addr, "esuyo").await;

    // The third connection gets a FATAL 53300 frame.
    let mut third = TcpStream::connect(addr).await.expect("connect third");
    third
        .write_all(&startup_packet("esuyo", "esuyo"))
        .await
        .expect("write");
    let msg = read_backend_msg(&mut third).await.expect("53300 frame");
    assert_eq!(msg.0, b'E');
    let fields = parse_fields(&msg.1);
    assert_eq!(
        fields.get(&b'C').map(String::as_str),
        Some("53300"),
        "{fields:?}"
    );

    // After one held connection goes away, new connections succeed
    // again. Poll on the state with a 30s anti-hang deadline
    // (#244b; was a fixed 40-try budget that a loaded host could
    // exhaust before the server noticed the drop).
    drop(held1);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if connect(addr, "esuyo", None).await.is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "server should accept again after a slot frees"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(held2);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_timeout_closes_connection() {
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("addr");
    let mut config = base_config(listen, AuthMode::Trust, None);
    config.idle_timeout_secs = 1;
    let handle = start(seeded_engine(), config).await.expect("start");
    let addr = handle.local_addr();

    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;
    // Poll for the effect (#244b) instead of sleeping a fixed
    // 1600ms past the 1s idle timeout: read with short timeouts
    // until the server closes the idle connection (EOF), with a
    // 30s anti-hang deadline. Any backend message before EOF means
    // the connection is still being served — a failure.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut closed = false;
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(300), read_backend_msg(&mut stream)).await
        {
            Ok(None) => {
                closed = true;
                break;
            }
            Ok(Some((kind, _))) => {
                panic!(
                    "idle connection still served (backend message kind {}) \
                     instead of being closed by the server",
                    kind as char
                );
            }
            Err(_) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    assert!(
        closed,
        "idle connection should have been closed by the server within 30s"
    );
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fuzz_garbage_connections_do_not_panic_server() {
    // 200 garbage connections are opened at once. The default
    // `max_connections` (100) rejects the overflow with 53300, and the
    // final verification connect can race the release of those permits
    // (the test is about garbage robustness, not the connection cap).
    // Raise the cap above the connection count so the server actually
    // parses every payload instead of rejecting half of them.
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("listen");
    let cfg = PgConfig {
        max_connections: 512,
        ..base_config(listen, AuthMode::Trust, None)
    };
    let handle = start(seeded_engine(), cfg).await.expect("server starts");
    let addr = handle.local_addr();

    // Deterministic pseudo-random garbage (LCG) so the test is stable.
    let mut state = 0x853c_49e6_748f_ea9bu64;
    let mut next_byte = move || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 56) as u8
    };

    let mut joins = Vec::new();
    for i in 0..200 {
        // Generate the payload before spawning (closure must be 'static).
        let garbage: Vec<u8> = match i % 5 {
            0 => (0..64).map(|_| next_byte()).collect(), // pure garbage
            1 => vec![0xFF, 0xFF, 0xFF],                 // truncated header
            2 => vec![b'Q', 0x7F, 0xFF, 0xFF, 0xFF, 1, 2, 3], // huge frame length
            3 => startup_packet("esuyo", "esuyo"),       // valid startup, then slam shut
            _ => {
                let mut v = startup_packet("esuyo", "esuyo");
                v.extend_from_slice(&frame(b'Q', &cstr("SELECT 1")));
                v
            }
        };
        joins.push(tokio::spawn(async move {
            if let Ok(mut stream) = TcpStream::connect(addr).await {
                let _ = stream.write_all(&garbage).await;
                let _ = stream.shutdown().await;
            }
        }));
    }
    for join in joins {
        let _ = join.await;
    }

    // The server is still alive and serving afterwards. The
    // alive-check is a condition wait with a deadline (slow host):
    // under load the accept backlog / connection tasks may still be
    // draining the 200 slammed connections when the first reconnect
    // lands, so a single-shot connect/query can fail transiently on
    // a healthy server. Retry connect+query until the 30s deadline;
    // a dead server still fails (with the last error), and the count
    // assertion on a successful query is unchanged.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let attempt: Result<_, String> = async {
            let client = connect(addr, "esuyo", None)
                .await
                .map_err(|e| e.to_string())?;
            let rows = tokio::time::timeout(
                Duration::from_secs(5),
                client.query("SELECT count(*) FROM trades", &[]),
            )
            .await
            .map_err(|_| "query timed out after 5s".to_string())?
            .map_err(|e| e.to_string())?;
            Ok(rows)
        }
        .await;
        match attempt {
            Ok(rows) => {
                assert_eq!(rows[0].get::<_, i64>(0), 4);
                break;
            }
            Err(e) => {
                assert!(
                    Instant::now() < deadline,
                    "server not serving within 30s after fuzz: {e}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn max_message_bytes_enforced() {
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("addr");
    let mut config = base_config(listen, AuthMode::Trust, None);
    config.max_message_bytes = 1024;
    let handle = start(seeded_engine(), config).await.expect("start");
    let addr = handle.local_addr();
    let client = connect_ok(addr, "esuyo", None).await;

    let mut sql = String::from("SELECT /*");
    sql.push_str(&"x".repeat(4096));
    sql.push_str("*/ 1");
    let err = client
        .simple_query(&sql)
        .await
        .expect_err("oversized query rejected");
    assert_eq!(db_code(&err).as_deref(), Some("54000"), "{err}");
    // Oversized frames are rejected at the transport layer and the
    // connection is closed afterwards (the stream cannot resynchronize
    // past the skipped frame body).
    assert!(
        client.simple_query("SELECT 1").await.is_err(),
        "connection must be closed after a transport-level oversize rejection"
    );
    handle.shutdown().await;
}
