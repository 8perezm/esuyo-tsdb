//! Phase 7a storage-level tests: clustered sealing, tail appends,
//! idempotence/determinism, auto-seal triggers, offline conversion.
use esuyo_tsdb::{Batch, ColumnData, ColumnDef, ColumnType, Database, Date};

fn schema() -> Vec<ColumnDef> {
    vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("col"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("col"),
        ColumnDef::new("px", ColumnType::Float).expect("col"),
        ColumnDef::new("qty", ColumnType::Long).expect("col"),
    ]
}

/// Append `(ts, sym, px, qty)` rows to `table` at `date`.
fn append_rows(table: &mut esuyo_tsdb::Table, date: Date, rows: &[(i64, &str, f64, i64)]) {
    let mut syms = Vec::with_capacity(rows.len());
    for (_, s, _, _) in rows {
        syms.push(if s.is_empty() {
            // NULL symbol marker: use SymbolStr None path below instead.
            0
        } else {
            table.intern_symbol(s).expect("intern")
        });
    }
    let _ = syms;
    let batch = Batch::new(vec![
        ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
        ColumnData::SymbolStr(
            rows.iter()
                .map(|r| {
                    if r.1.is_empty() {
                        None
                    } else {
                        Some(r.1.to_string())
                    }
                })
                .collect(),
        ),
        ColumnData::Float(rows.iter().map(|r| r.2).collect()),
        ColumnData::Long(rows.iter().map(|r| r.3).collect()),
    ]);
    table.append(date, batch).expect("append");
}

fn clustered_table(root: &std::path::Path) -> (Database, esuyo_tsdb::Table) {
    let db = Database::open(root).expect("open db");
    let table = db
        .create_table_with_options("trades", schema(), Some("sym".to_string()))
        .expect("create clustered");
    (db, table)
}

#[test]
fn seal_sorts_by_sym_then_ts() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (db, mut table) = clustered_table(dir.path());
    assert_eq!(table.cluster_by(), Some("sym"));
    let date = Date::new(2026, 1, 1).expect("date");
    append_rows(
        &mut table,
        date,
        &[
            (300, "BBB", 30.0, 3),
            (100, "AAA", 10.0, 1),
            (200, "AAA", 20.0, 2),
            (150, "BBB", 15.0, 4),
            (50, "", f64::NAN, 9), // NULL sym
            (120, "AAA", 12.0, 5),
        ],
    );
    let outcome = table.seal_partition(date).expect("seal");
    assert_eq!(outcome.rows, 6);
    assert!(!outcome.already_sealed);

    let part = table.partition(date).expect("partition");
    let syms: Vec<String> = part
        .symbol_column("sym")
        .expect("sym col")
        .iter()
        .map(|&id| db.symbol(id).unwrap_or_else(|| "<null>".into()))
        .collect();
    // BBB was interned first (id 0), AAA second (id 1): slices in id order.
    assert_eq!(syms, ["BBB", "BBB", "AAA", "AAA", "AAA", "<null>"]);
    assert_eq!(
        part.timestamp_column("ts").expect("ts col"),
        &[150, 300, 100, 120, 200, 50]
    );
    assert_eq!(
        part.long_column("qty").expect("qty col"),
        &[4, 3, 1, 5, 2, 9]
    );

    let pi = part
        .parted_index("sym")
        .expect("parted load")
        .expect("parted present");
    assert_eq!(pi.body_rows(), 6);
    let aaa = table.intern_symbol("AAA").expect("intern AAA");
    let bbb = table.intern_symbol("BBB").expect("intern BBB");
    assert_eq!(pi.slice(bbb), 0..2);
    assert_eq!(pi.slice(aaa), 2..5);
    assert_eq!(pi.null_slice(), 5..6);

    // `.attrs` carries the cluster line.
    assert_eq!(part.cluster_column().as_deref(), Some("sym"));

    // Idempotent re-seal.
    let again = table.seal_partition(date).expect("reseal");
    assert!(again.already_sealed);
}

#[test]
fn tail_appends_after_seal_then_reseal_merges() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (db, mut table) = clustered_table(dir.path());
    let date = Date::new(2026, 1, 1).expect("date");
    append_rows(
        &mut table,
        date,
        &[(200, "AAA", 2.0, 2), (100, "BBB", 1.0, 1)],
    );
    table.seal_partition(date).expect("seal");

    // Late data (even with older timestamps) lands in the tail.
    append_rows(
        &mut table,
        date,
        &[(50, "AAA", 0.5, 5), (400, "BBB", 4.0, 4)],
    );
    let part = table.partition(date).expect("partition");
    assert_eq!(part.row_count().expect("rows"), 4);
    let pi = part.parted_index("sym").expect("parted").expect("present");
    assert_eq!(pi.body_rows(), 2, "tail rows are outside the body");
    let syms: Vec<String> = part
        .symbol_column("sym")
        .expect("sym")
        .iter()
        .map(|&id| db.symbol(id).unwrap_or_default())
        .collect();
    assert_eq!(syms, ["AAA", "BBB", "AAA", "BBB"]); // body + tail

    // Re-seal merges body + tail.
    let outcome = table.seal_partition(date).expect("reseal merges");
    assert_eq!(outcome.rows, 4);
    let part = table.partition(date).expect("partition");
    let pi = part.parted_index("sym").expect("parted").expect("present");
    assert_eq!(pi.body_rows(), 4);
    assert_eq!(
        part.timestamp_column("ts").expect("ts"),
        &[50, 200, 100, 400]
    );
}

#[test]
fn auto_seal_when_newer_partition_starts() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_db, mut table) = clustered_table(dir.path());
    let d1 = Date::new(2026, 1, 1).expect("date");
    let d2 = Date::new(2026, 1, 2).expect("date");
    append_rows(&mut table, d1, &[(100, "AAA", 1.0, 1)]);
    assert!(
        table
            .partition(d1)
            .expect("p1")
            .parted_index("sym")
            .expect("load")
            .is_none(),
        "not sealed before newer data arrives"
    );
    append_rows(&mut table, d2, &[(100, "AAA", 1.0, 1)]);
    // Auto-seal builds in the background; join before asserting, and
    // assert the join happened (a lost trigger must fail here).
    assert!(
        esuyo_tsdb::bg_seal::wait_for_seal(
            &dir.path().join(d1.to_string()).join(table.name()),
            d1,
            std::time::Duration::from_secs(10),
        ),
        "background auto-seal never settled"
    );
    assert!(
        table
            .partition(d1)
            .expect("p1")
            .parted_index("sym")
            .expect("load")
            .is_some(),
        "older partition auto-sealed clustered"
    );
}

#[test]
fn close_partition_seals_then_rejects_appends() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_db, mut table) = clustered_table(dir.path());
    let date = Date::new(2026, 1, 1).expect("date");
    append_rows(&mut table, date, &[(100, "AAA", 1.0, 1)]);
    table.close_partition(date).expect("close");
    let part = table.partition(date).expect("partition");
    assert!(part.is_closed());
    assert!(
        part.parted_index("sym").expect("load").is_some(),
        "CLOSE seals clustered first"
    );
    let err = table
        .append(
            date,
            Batch::new(vec![
                ColumnData::Timestamp(vec![1]),
                ColumnData::SymbolStr(vec![Some("AAA".into())]),
                ColumnData::Float(vec![1.0]),
                ColumnData::Long(vec![1]),
            ]),
        )
        .expect_err("closed rejects appends");
    assert!(matches!(err, esuyo_tsdb::Error::PartitionClosed(_)));
}

#[test]
fn seals_are_byte_identical_across_roots() {
    let rows: &[(i64, &str, f64, i64)] = &[
        (300, "BBB", 30.0, 3),
        (100, "AAA", 10.0, 1),
        (200, "BBB", 20.0, 2),
        (100, "AAA", 11.0, 4), // ts tie: stable by storage order
        (50, "", f64::NAN, 9),
    ];
    let mut digests = Vec::new();
    for _ in 0..2 {
        let dir = tempfile::tempdir().expect("tempdir");
        let (_db, mut table) = clustered_table(dir.path());
        let date = Date::new(2026, 1, 1).expect("date");
        append_rows(&mut table, date, rows);
        table.seal_partition(date).expect("seal");
        let part = table.partition(date).expect("partition");
        let storage = part.storage_dir().to_path_buf();
        let mut bytes = Vec::new();
        for f in ["ts", "sym", "px", "qty", "sym.parted"] {
            let mut data = std::fs::read(storage.join(f)).expect("read file");
            if f == "sym.parted" {
                // Why (expectation changed, issue #560 round 3):
                // the .parted header stamp (bytes 32..48) now binds
                // the random per-database identity, so it differs
                // across roots BY DESIGN (review NO-GO). Mask it;
                // every other byte — columns, .parted header fields
                // and offsets payload — must still be identical.
                for b in &mut data[32..48] {
                    *b = 0;
                }
            }
            bytes.extend_from_slice(&data);
            bytes.extend_from_slice(b"|");
        }
        digests.push(bytes);
    }
    assert_eq!(
        digests[0], digests[1],
        "column + .parted bytes identical (identity stamp masked)"
    );
}

#[test]
fn offline_converter_seals_existing_table() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path()).expect("open db");
    let mut table = db.create_table("trades", schema()).expect("create plain");
    let d1 = Date::new(2026, 1, 1).expect("date");
    let d2 = Date::new(2026, 1, 2).expect("date");
    append_rows(
        &mut table,
        d1,
        &[(200, "AAA", 2.0, 2), (100, "AAA", 1.0, 1)],
    );
    append_rows(&mut table, d2, &[(100, "BBB", 1.0, 1)]);
    drop(table);
    drop(db);

    let outcomes =
        esuyo_tsdb::cluster::seal_table_dir(dir.path(), "trades", "sym").expect("convert");
    assert_eq!(outcomes.len(), 2);
    assert_eq!(outcomes[0].date, Some(d1));
    assert_eq!(outcomes[0].rows, 2);

    let db = Database::open(dir.path()).expect("reopen");
    let table = db.table("trades").expect("table");
    let part = table.partition(d1).expect("partition");
    assert_eq!(part.timestamp_column("ts").expect("ts"), &[100, 200]);
    assert_eq!(part.cluster_column().as_deref(), Some("sym"));
}

#[test]
fn corrupt_parted_is_ignored_not_error_or_panic() {
    // Issue #560 contract change (was: corrupt `.parted` must error):
    // a damaged derived index is ignored (scan fallback) so a healthy
    // partition stays readable; offline verify-data still flags the
    // file. Before: `Err(CorruptColumnFile)`. After: `Ok(None)`.
    let dir = tempfile::tempdir().expect("tempdir");
    let (_db, mut table) = clustered_table(dir.path());
    let date = Date::new(2026, 1, 1).expect("date");
    append_rows(&mut table, date, &[(100, "AAA", 1.0, 1)]);
    table.seal_partition(date).expect("seal");
    let part = table.partition(date).expect("partition");
    let parted_path = part.storage_dir().join("sym.parted");
    let mut bytes = std::fs::read(&parted_path).expect("read");
    bytes.truncate(bytes.len() - 3);
    std::fs::write(&parted_path, &bytes).expect("corrupt");

    let fresh = table.partition(date).expect("partition");
    let served = fresh
        .parted_index("sym")
        .expect("corrupt .parted must be ignored, not error");
    assert!(served.is_none(), "damaged .parted must not be served");
    // Data remains readable through the partition.
    assert_eq!(
        fresh.timestamp_column("ts").expect("ts col"),
        &[100],
        "healthy data must stay readable with a damaged .parted"
    );
}
