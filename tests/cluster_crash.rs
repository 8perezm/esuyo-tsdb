//! Phase 7a seal crash-safety: an injected fault at every seal
//! checkpoint must leave the partition readable (old or new layout,
//! never torn), and a retry after recovery must seal correctly.
//! Separate test binary: the seal fault hook is process-global.
use std::sync::Arc;

use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    Batch, ColumnData, ColumnDef, ColumnType, Database, Date, Engine, EngineOptions, QueryResult,
    ReplConfig, ReplState,
};

fn schema() -> Vec<ColumnDef> {
    vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("col"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("col"),
        ColumnDef::new("px", ColumnType::Float).expect("col"),
        ColumnDef::new("qty", ColumnType::Long).expect("col"),
    ]
}

/// Brute-force point-range check: the persisted `sorted` flag must
/// agree with the live column, and (when the flag claims sorted) a
/// binary-search point lookup for every stored ts must return exactly
/// the brute-force matches. This is the query path a stale `.attrs`
/// flag corrupts after a mid-seal crash.
fn assert_point_ranges_match(
    table: &esuyo_tsdb::Table,
    date: Date,
    expected: &[(i64, String, i64)],
    point: u32,
) {
    let part = table.partition(date).expect("partition");
    let flag = part.sorted_attr("ts").expect("sorted attr");
    let computed = part.is_sorted("ts").expect("is_sorted");
    assert_eq!(
        flag, computed,
        "point {point}: persisted sorted flag {flag} disagrees with live column (computed {computed})"
    );
    let ts_col = part.timestamp_column("ts").expect("ts");
    let mut distinct: Vec<i64> = expected.iter().map(|r| r.0).collect();
    distinct.sort_unstable();
    distinct.dedup();
    for v in distinct {
        let brute: Vec<&(i64, String, i64)> = expected.iter().filter(|r| r.0 == v).collect();
        if flag {
            let range = part
                .binary_search_range("ts", v, v)
                .expect("binary_search_range");
            assert_eq!(
                range.len(),
                brute.len(),
                "point {point}: binary point range for ts={v} must match brute force"
            );
            for idx in range {
                assert_eq!(ts_col[idx], v, "point {point}: range row ts");
            }
        } else {
            // Unsorted: range pruning must fall back to a full scan,
            // which the snapshot comparison already covers.
            let scanned = ts_col.iter().filter(|&&t| t == v).count();
            assert_eq!(scanned, brute.len(), "point {point}: scan ts={v}");
        }
    }
}

/// SQL full-scan rows (sym, qty as text) sorted, for Engine-level
/// comparison against the brute-force reference.
fn engine_rows_sorted(engine: &Engine) -> Vec<Vec<Option<String>>> {
    match engine
        .execute("SELECT sym, qty FROM trades ORDER BY ts")
        .expect("engine query")
    {
        QueryResult::Rows(rs) => {
            let mut rows = rs.to_text_rows();
            rows.sort();
            rows
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

fn rows_snapshot(table: &esuyo_tsdb::Table, db: &Database, date: Date) -> Vec<(i64, String, i64)> {
    let part = table.partition(date).expect("partition");
    let ts = part.timestamp_column("ts").expect("ts");
    let syms = part.symbol_column("sym").expect("sym");
    let qty = part.long_column("qty").expect("qty");
    let mut rows: Vec<(i64, String, i64)> = ts
        .iter()
        .zip(syms)
        .zip(qty)
        .map(|((&t, &s), &q)| (t, db.symbol(s).unwrap_or_default(), q))
        .collect();
    rows.sort();
    rows
}

#[test]
fn seal_crash_at_every_checkpoint_recovers() {
    for point in 1..=5u32 {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open db");
        let mut table = db
            .create_table_with_options("trades", schema(), Some("sym".to_string()))
            .expect("create");
        let date = Date::new(2026, 1, 1).expect("date");
        table
            .append(
                date,
                Batch::new(vec![
                    ColumnData::Timestamp(vec![300, 100, 200, 150]),
                    ColumnData::SymbolStr(vec![
                        Some("BBB".into()),
                        Some("AAA".into()),
                        Some("AAA".into()),
                        Some("BBB".into()),
                    ]),
                    ColumnData::Float(vec![3.0, 1.0, 2.0, 1.5]),
                    ColumnData::Long(vec![3, 1, 2, 4]),
                ]),
            )
            .expect("append");
        table.flush().expect("flush");
        let before = rows_snapshot(&table, &db, date);
        assert_eq!(before.len(), 4);

        esuyo_tsdb::cluster::set_seal_fault(point);
        let err = table
            .seal_partition(date)
            .expect_err("injected fault must abort the seal");
        assert!(
            err.to_string().contains("injected seal fault"),
            "point {point}: {err}"
        );
        assert!(!esuyo_tsdb::cluster::seal_fault_armed());

        // Recovery (what a restart does) must leave a readable,
        // untorn partition with exactly the original rows.
        let report = db.recover_partition("trades", date).expect("recover");
        assert_eq!(report.row_count, 4, "point {point}");
        let after = rows_snapshot(&table, &db, date);
        assert_eq!(after, before, "point {point}: rows must survive");
        // Persisted sorted flag must describe the live generation,
        // and point ranges must match brute force (the failure mode
        // of the stale-attrs crash window).
        assert_point_ranges_match(&table, date, &before, point);

        let root = dir.path().to_path_buf();
        let mut expected_engine_rows: Vec<Vec<Option<String>>> = before
            .iter()
            .map(|(_, sym, qty)| vec![Some(sym.clone()), Some(qty.to_string())])
            .collect();
        expected_engine_rows.sort();
        // Close the low-level handles before reopening through the
        // Engine layers, as a restart would.
        drop(table);
        drop(db);

        // Standalone reopen (no replication): open-time recovery must
        // leave the partition queryable with no pruned rows.
        {
            let engine = Engine::open(&root).expect("standalone reopen");
            assert_eq!(
                engine_rows_sorted(&engine),
                expected_engine_rows,
                "point {point}: standalone reopen rows"
            );
        }
        // Standalone Database reopen: point ranges still match.
        {
            let db = Database::open(&root).expect("db reopen");
            let table = db.table("trades").expect("table reopen");
            assert_eq!(
                rows_snapshot(&table, &db, date),
                before,
                "point {point}: db reopen rows"
            );
            assert_point_ranges_match(&table, date, &before, point);
        }
        // Replicated reopen: recovery + WAL replay must likewise see
        // every row.
        {
            let rcfg = ReplConfig {
                node_id: "seal-crash-repl".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            };
            let state = ReplState::new(root.clone(), rcfg).expect("repl state");
            let _ = state.set_role(Role::Leader);
            let opts = EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..EngineOptions::default()
            };
            let engine = Engine::open_with_options(&root, opts).expect("replicated reopen");
            assert_eq!(
                engine_rows_sorted(&engine),
                expected_engine_rows,
                "point {point}: replicated reopen rows"
            );
        }

        // Retry seals cleanly and clusters, with healed `.attrs`.
        let db = Database::open(&root).expect("open for retry");
        let table = db.table("trades").expect("table for retry");
        let outcome = table.seal_partition(date).expect("retry seal");
        assert!(outcome.rows == 4);
        let part = table.partition(date).expect("partition");
        let pi = part
            .parted_index("sym")
            .expect("load")
            .expect("sealed after retry");
        assert_eq!(pi.body_rows(), 4, "point {point}");
        // Clustered order (BBB id 0 interned first): BBB slice, then AAA.
        assert_eq!(
            part.timestamp_column("ts").expect("ts"),
            &[150, 300, 100, 200]
        );
        assert_eq!(rows_snapshot(&table, &db, date), before);
        assert_point_ranges_match(&table, date, &before, point);
        let attrs =
            std::fs::read_to_string(root.join(date.to_string()).join("trades").join(".attrs"))
                .expect(".attrs after retry seal");
        assert!(
            attrs.contains("cluster sym"),
            "point {point}: .attrs must carry the cluster line after retry seal, got {attrs:?}"
        );
    }
}
