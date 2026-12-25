//! #454: a torn column tail with the WAL present must not refuse the
//! whole boot. The TxCommit Segment surplus arm truncated to the
//! allocated start through the strict live cut, which the #414 guard
//! refuses below the published watermark seeded from the torn files
//! ("live cut to 0 rows goes below the published row count 599000").
//!
//! Shape: replicated-leader engine (the `esuyo-server` standalone and
//! raft modes both replay this WAL), COPY N acked rows, clean close,
//! shorten ONE live column file (the crash-torn tail), reopen. The
//! WAL TxCommit replay must re-merge the durable segment and recover
//! EXACTLY the acked rows — no refusal, no lost row, no duplicate —
//! for every column type and several tear sizes.
//!
//! On the pre-fix tree every case refuses to open with the #414
//! live-cut error above (negative control, N>0 cases printed).

#![cfg(feature = "server")]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::SinkExt;

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Decimal, Engine, EngineOptions, QueryResult, ReplConfig, ReplState, Value};

const N: i64 = 120;
const SUM_RID: i64 = N * (N - 1) / 2;

fn open(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .unwrap_or_else(|e| panic!("reopen must not refuse a torn tail (#454): {e}"));
    (Arc::new(engine), state)
}

fn payload() -> String {
    let mut s = String::new();
    for i in 0..N {
        s.push_str(&format!(
            "2026-12-12 00:00:00\ts{}\t{}\t2.5\t{}\t{}\t{}\t{}\t{:08x}-0000-4000-8000-{:012x}\t{}\trow{i}\n",
            i % 40,
            1.0 + (i % 100) as f64 * 0.01,
            i,
            i,
            i % 30000,
            if i % 2 == 0 { "f" } else { "t" },
            i,
            i,
            i
        ));
    }
    s
}

async fn copy_rows(engine: &Arc<Engine>, state: &Arc<ReplState>) {
    let server = pg_start(
        Arc::clone(engine),
        PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 2,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(Arc::clone(state)),
            copy_chunk_rows: 1000,
            result_memory_limit_bytes: 0,
            ..Default::default()
        },
    )
    .await
    .expect("pg start");
    let port = server.local_addr().port();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        tokio_postgres::NoTls,
    )
    .await
    .expect("connect");
    let connection = tokio::spawn(connection);
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY t FROM STDIN")
        .await
        .expect("copy");
    tokio::pin!(sink);
    let data = payload();
    sink.send(bytes::Bytes::copy_from_slice(data.as_bytes()))
        .await
        .expect("send");
    sink.finish().await.expect("finish");
    drop(client);
    let _ = connection.await;
    server.shutdown().await;
}

fn long(engine: &Engine, sql: &str) -> i64 {
    match engine.execute(sql).expect("query") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            // SUM over a LONG column comes back as a fixed-tier Decimal.
            Some(Value::Numeric(Decimal::Small { coeff, scale, .. })) => {
                (*coeff as i128 / 10i128.pow(scale.unsigned_abs()))
                    .clamp(i64::MIN as i128, i64::MAX as i128) as i64
            }
            other => panic!("unexpected first cell {other:?} for {sql}"),
        },
        other => panic!("unexpected result {other:?}"),
    }
}

fn storage_dir(part_root: &Path) -> PathBuf {
    if let Ok(text) = std::fs::read_to_string(part_root.join("CURRENT")) {
        let name = text.trim();
        if name.starts_with("gen-") {
            return part_root.join(name);
        }
    }
    part_root.to_path_buf()
}

fn copy_tree(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("mkdir dst");
    for entry in std::fs::read_dir(src).expect("read_dir") {
        let entry = entry.expect("entry");
        let to = dst.join(entry.file_name());
        if entry.path().is_dir() {
            copy_tree(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).expect("copy file");
        }
    }
}

/// Shorten one live column file by `drop_bytes` (the torn tail).
fn tear(root: &Path, file: &str, drop_bytes: u64) {
    let part_root = root.join("2026.12.12").join("t");
    let path = storage_dir(&part_root).join(file);
    let len = std::fs::metadata(&path).expect("column file").len();
    assert!(len > drop_bytes, "{file} too small to tear: {len}");
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("open column");
    f.set_len(len - drop_bytes).expect("tear");
}

#[tokio::test(flavor = "multi_thread")]
async fn torn_column_tail_with_wal_recovers_exactly_acked_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let (engine, state) = open(&root);
    engine
        .execute(
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, r4 REAL, \
             qty LONG, i4 INT, s2 SMALLINT, ok BOOLEAN, uid UUID, rid LONG, tag TEXT)",
        )
        .expect("create");
    copy_rows(&engine, &state).await;
    assert_eq!(long(&engine, "SELECT COUNT(*) FROM t"), N, "acked rows");
    drop(state);
    drop(engine);

    // (live file, bytes dropped) — widths: ts/px/qty/rid 8, sym/i4/r4 4,
    // s2 2, ok 1, uid 16, tag offsets 8/row, tag~var blob bytes.
    let cases: &[(&str, u64)] = &[
        ("ts", 8),
        ("ts", 100 * 8),
        ("sym", 10 * 4),
        ("px", 8),
        ("px", 100 * 8),
        ("px", 10 * 8 + 3), // partial-row tear
        ("r4", 10 * 4),
        ("qty", 10 * 8),
        ("i4", 10 * 4),
        ("s2", 10 * 2),
        ("ok", 10),
        ("uid", 10 * 16),
        ("rid", 10 * 8),
        ("tag", 10 * 8),
        ("tag~var", 100),
    ];
    for (file, drop_bytes) in cases {
        let case_dir = tempfile::tempdir().expect("case tempdir");
        let case_root = case_dir.path().to_path_buf();
        copy_tree(&root, &case_root);
        tear(&case_root, file, *drop_bytes);
        let (engine, _state) = open(&case_root);
        assert_eq!(
            long(&engine, "SELECT COUNT(*) FROM t"),
            N,
            "case {file} -{drop_bytes}B: no acked row lost"
        );
        assert_eq!(
            long(&engine, "SELECT SUM(rid) FROM t"),
            SUM_RID,
            "case {file} -{drop_bytes}B: exact acked rid set (no loss/dup)"
        );
        assert_eq!(long(&engine, "SELECT MIN(rid) FROM t"), 0, "case {file}");
        assert_eq!(
            long(&engine, "SELECT MAX(rid) FROM t"),
            N - 1,
            "case {file} -{drop_bytes}B: torn tail row recovered"
        );
        let last = engine
            .execute("SELECT tag FROM t ORDER BY rid DESC LIMIT 1")
            .expect("last row");
        assert!(
            format!("{last:?}").contains("row119"),
            "case {file} -{drop_bytes}B: last acked row's tag recovered: {last:?}"
        );
        drop(engine);
    }
    eprintln!(
        "torn tail cases examined: N={} (15 column/tear shapes, exact acked rows)",
        cases.len()
    );
}
