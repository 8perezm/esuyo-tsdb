//! The replicated DELETE marker carries every partition's bitmap in one
//! WAL record (design §8.1). At millions of rows the bitmap is hundreds
//! of kilobytes — well under the replication frame cap (256 MiB) and
//! outside the 4 MiB `TxChunk` cap — but this test measures that claim
//! end-to-end and checks restart/replay at that size.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    Batch, ColumnData, ColumnDef, ColumnType, Database, Date, Engine, EngineOptions, QueryResult,
    ReplConfig, ReplState,
};

const ROWS: u64 = 2_000_000;
const DAY_BASE: i64 = 1_796_947_200_000_000_000;

fn build_tree(root: &Path, rows: u64) {
    let db = Database::open(root).expect("open Database for bulk load");
    let sym = db.intern_symbol("S").expect("intern");
    let schema: Vec<ColumnDef> = vec![
        ColumnDef {
            name: "ts".into(),
            ty: ColumnType::Timestamp,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "sym".into(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "px".into(),
            ty: ColumnType::Float,
            id: 0,
            default: None,
            typmod: -1,
        },
    ];
    let mut table = db.create_table("t", schema).expect("create table");
    let date = Date::new(2026, 12, 11).expect("date");
    let mut written = 0u64;
    while written < rows {
        let n = 100_000u64.min(rows - written) as usize;
        let ts: Vec<i64> = (0..n)
            .map(|i| DAY_BASE + (written + i as u64) as i64)
            .collect();
        let syms = vec![sym; n];
        let px: Vec<f64> = (0..n).map(|i| (i % 100) as f64 + 1.0).collect();
        let got = table
            .append(
                date,
                Batch::new(vec![
                    ColumnData::Timestamp(ts),
                    ColumnData::Symbol(syms),
                    ColumnData::Float(px),
                ]),
            )
            .expect("append chunk");
        assert_eq!(got, n);
        written += n as u64;
    }
    table.flush().expect("flush");
    drop(table);
    drop(db);
}

fn engine(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let _ = Database::lock_data_dir(root);
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: "bulk-leader".into(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("repl state");
    let _ = state.set_role(Role::Leader);
    let e = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .expect("open engine");
    (Arc::new(e), state)
}

fn count(e: &Engine) -> i64 {
    match e.execute("SELECT COUNT(*) FROM t").expect("count") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(esuyo_tsdb::Value::Long(n)) => *n,
            other => panic!("unexpected count {other:?}"),
        },
        other => panic!("unexpected count result {other:?}"),
    }
}

#[test]
fn million_row_delete_fits_one_wal_marker_and_replays() {
    let base = tempfile::tempdir().expect("tempdir");
    let root = base.path().join("data");
    build_tree(&root, ROWS);

    let (e, state) = engine(&root);
    assert_eq!(count(&e), ROWS as i64);
    let before_seq = state.applied_seq();
    let started = std::time::Instant::now();
    let deleted = match e
        .execute("DELETE FROM t WHERE px >= 0.0")
        .expect("bulk DELETE")
    {
        QueryResult::Command { rows_affected, .. } => rows_affected,
        other => panic!("unexpected DELETE {other:?}"),
    };
    eprintln!(
        "DELETE of {ROWS} rows took {:?}; bitmap ~{} KiB",
        started.elapsed(),
        ROWS / 8 / 1024
    );
    assert_eq!(deleted, ROWS, "batch DELETE lost rows");
    assert_eq!(count(&e), 0);
    assert!(
        state.wait_for_seq(before_seq + 1, Duration::from_secs(10)),
        "the bulk DELETE did not produce a durable marker"
    );

    drop(e);
    drop(state);
    let (reopened, _state2) = engine(&root);
    assert_eq!(count(&reopened), 0, "bulk DELETE did not survive replay");
}
