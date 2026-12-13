//! Phase 7a seal crash-safety: an injected fault at every seal
//! checkpoint must leave the partition readable (old or new layout,
//! never torn), and a retry after recovery must seal correctly.
//! Separate test binary: the seal fault hook is process-global.
use esuyo_tsdb::{Batch, ColumnData, ColumnDef, ColumnType, Database, Date};

fn schema() -> Vec<ColumnDef> {
    vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("col"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("col"),
        ColumnDef::new("px", ColumnType::Float).expect("col"),
        ColumnDef::new("qty", ColumnType::Long).expect("col"),
    ]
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

        // Retry seals cleanly and clusters.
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
    }
}
