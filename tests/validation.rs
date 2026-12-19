#![allow(dead_code)]

mod common;

use std::fs;
use std::io::Write;

use common::{col, date, trades_schema};
use esuyo_tsdb::{
    binary_search_range, check_sorted, is_sorted, Batch, ColumnData, ColumnType, Database, Error,
    Result,
};

fn good_batch() -> Batch {
    Batch::new(vec![
        ColumnData::Timestamp(vec![100, 200, 300]),
        ColumnData::symbol_strs(&["AAPL", "MSFT", "AAPL"]),
        ColumnData::Float(vec![1.0, 2.0, 3.0]),
        ColumnData::Long(vec![10, 20, 30]),
    ])
}

/// 4. Reject mismatched batches and appends to a closed partition; nothing is
///    written by rejected batches.
///
/// Also: invalid names/schemas, unknown columns.
#[test]
fn rejects_mismatched_batches_and_closed_partition() -> Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = date();
    let db = Database::open(&root)?;

    // Invalid table names / schemas are refused up front.
    assert!(matches!(
        db.create_table("../evil", trades_schema()),
        Err(Error::InvalidName(_))
    ));
    assert!(matches!(
        db.create_table("x", vec![]),
        Err(Error::EmptySchema)
    ));
    assert!(matches!(
        db.create_table(
            "x",
            vec![col("a", ColumnType::Long), col("a", ColumnType::Float)]
        ),
        Err(Error::DuplicateColumn(_))
    ));
    assert!(db
        .table("nope")
        .map_err(|e| e.to_string())
        .unwrap_err()
        .contains("nope"));

    let mut table = db.create_table("trades", trades_schema())?;
    assert_eq!(table.append(day, good_batch())?, 3);

    // Wrong column count.
    let missing = Batch::new(vec![
        ColumnData::Timestamp(vec![400]),
        ColumnData::Float(vec![4.0]),
        ColumnData::Long(vec![40]),
    ]);
    let err = table.append(day, missing).expect_err("missing column");
    assert!(
        matches!(
            err,
            Error::BatchColumnCountMismatch {
                expected: 4,
                found: 3
            }
        ),
        "{err:?}"
    );

    // Wrong length in one column.
    let short = Batch::new(vec![
        ColumnData::Timestamp(vec![400, 500]),
        ColumnData::symbol_strs(&["AAPL", "MSFT"]),
        ColumnData::Float(vec![4.0]),
        ColumnData::Long(vec![40, 50]),
    ]);
    let err = table.append(day, short).expect_err("short column");
    assert!(
        matches!(err, Error::BatchLengthMismatch { ref column, expected: 2, found: 1 } if column == "px"),
        "{err:?}"
    );

    // Wrong type for a column (Float where Long belongs).
    let wrong_type = Batch::new(vec![
        ColumnData::Timestamp(vec![400]),
        ColumnData::symbol_strs(&["AAPL"]),
        ColumnData::Float(vec![4.0]),
        ColumnData::Float(vec![40.0]),
    ]);
    let err = table.append(day, wrong_type).expect_err("wrong type");
    assert!(
        matches!(err, Error::ColumnTypeMismatch { ref column, expected: ColumnType::Long, found: ColumnType::Float } if column == "qty"),
        "{err:?}"
    );

    // Raw symbol index that was never interned.
    let bad_symbol = Batch::new(vec![
        ColumnData::Timestamp(vec![400]),
        ColumnData::Symbol(vec![999]),
        ColumnData::Float(vec![4.0]),
        ColumnData::Long(vec![40]),
    ]);
    let err = table.append(day, bad_symbol).expect_err("bad symbol index");
    assert!(matches!(err, Error::SymbolIndexOutOfRange(999)), "{err:?}");

    // None of the rejected batches wrote anything.
    table.flush()?;
    assert_eq!(table.row_count(day)?, 3);

    // Seal via Partition::close(); appends (incl. the same valid batch) then fail.
    let mut partition = table.partition(day)?;
    partition.close()?;
    assert!(partition.is_closed());
    let err = table
        .append(day, good_batch())
        .expect_err("closed partition");
    assert!(
        matches!(err, Error::PartitionClosed(d) if d == day),
        "{err:?}"
    );
    drop(partition);
    drop(table);
    drop(db);

    // The seal persists across reopen.
    let db = Database::open(&root)?;
    let mut table = db.table("trades")?;
    assert!(table.is_closed(day));
    let err = table
        .append(day, good_batch())
        .expect_err("closed after reopen");
    assert!(matches!(err, Error::PartitionClosed(_)), "{err:?}");
    assert_eq!(table.row_count(day)?, 3);
    Ok(())
}

/// Invalid bool values (above the NULL sentinel) are rejected;
/// unknown/wrong-typed column access errors.
#[test]
fn rejects_invalid_bool_and_bad_accessors() -> Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = date();
    let db = Database::open(&root)?;
    let mut table = db.create_table(
        "flags",
        vec![col("b", ColumnType::Bool), col("n", ColumnType::Long)],
    )?;
    // R10: byte 2 is the valid NULL sentinel; only values above it are bad.
    let err = table
        .append(
            day,
            Batch::new(vec![
                ColumnData::Bool(vec![1, 3]),
                ColumnData::Long(vec![1, 3]),
            ]),
        )
        .expect_err("bool value 3");
    assert!(matches!(err, Error::InvalidBoolValue(3)), "{err:?}");
    assert_eq!(
        table.append(
            day,
            Batch::new(vec![
                ColumnData::Bool(vec![0, 1]),
                ColumnData::Long(vec![5, 6])
            ])
        )?,
        2
    );
    table.flush()?;

    let partition = table.partition(day)?;
    assert!(matches!(
        partition.long_column("nope"),
        Err(Error::UnknownColumn(_))
    ));
    let err = partition.bool_column("n").expect_err("wrong accessor type");
    assert!(
        matches!(
            err,
            Error::ColumnTypeMismatch {
                expected: ColumnType::Bool,
                found: ColumnType::Long,
                ..
            }
        ),
        "{err:?}"
    );
    assert_eq!(partition.bool_column("b")?, &[0, 1]);
    Ok(())
}

/// 5. Lazy column opening: only requested columns are opened (and cached).
#[test]
fn lazy_column_opening_only_requested_columns() -> Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = date();
    let db = Database::open(&root)?;
    let mut table = db.create_table("trades", trades_schema())?;
    table.append(day, good_batch())?;
    table.flush()?;

    let partition = table.partition(day)?;
    assert!(partition.opened_columns().is_empty(), "nothing opened yet");
    assert_eq!(partition.row_count()?, 3);
    assert!(
        partition.opened_columns().is_empty(),
        "row_count uses metadata only"
    );

    assert_eq!(partition.float_column("px")?, &[1.0, 2.0, 3.0]);
    assert_eq!(partition.opened_columns(), ["px"]);

    // Re-requesting does not re-open or duplicate the entry.
    assert_eq!(partition.float_column("px")?, &[1.0, 2.0, 3.0]);
    assert_eq!(partition.opened_columns(), ["px"]);

    assert_eq!(partition.timestamp_column("ts")?, &[100, 200, 300]);
    assert_eq!(partition.opened_columns(), ["px", "ts"]);
    assert_eq!(partition.opened_column_count(), 2);

    // Failed lookups do not count as openings.
    assert!(
        partition.long_column("sym").is_err(),
        "sym is not a long column"
    );
    assert!(partition.long_column("missing").is_err());
    assert_eq!(partition.opened_columns(), ["px", "ts"]);

    // The generic accessor opens exactly the named column.
    match partition.column("qty")? {
        esuyo_tsdb::ColumnSlice::Long(values) => assert_eq!(values, &[10, 20, 30]),
        other => panic!("expected Long slice, got {:?}", other.column_type()),
    }
    assert_eq!(partition.opened_columns(), ["px", "ts", "qty"]);
    Ok(())
}

/// 6. Binary search range on sorted timestamps, incl. empty and out-of-range.
///
/// Also the free-function helpers and Partition wrappers.
#[test]
fn binary_search_range_on_sorted_timestamps() -> Result<()> {
    let ts = [10i64, 20, 20, 30, 40];
    assert!(is_sorted(&ts) && check_sorted(&ts));
    assert!(!is_sorted(&[10, 30, 20]));
    assert_eq!(binary_search_range(&ts, 20, 30), 1..4);
    assert_eq!(binary_search_range(&ts, 20, 20), 1..3);
    assert_eq!(binary_search_range(&ts, 21, 29), 3..3, "empty interior");
    assert_eq!(binary_search_range(&ts, 0, 5), 0..0, "before first");
    assert_eq!(binary_search_range(&ts, 50, 60), 5..5, "after last");
    assert_eq!(binary_search_range(&ts, 0, 100), 0..5, "covers all");
    assert_eq!(binary_search_range(&ts, 30, 20), 3..3, "inverted");
    assert_eq!(binary_search_range(&[], 0, 100), 0..0, "empty column");

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = date();
    let db = Database::open(&root)?;
    let mut table = db.create_table("trades", trades_schema())?;
    let sorted = Batch::new(vec![
        ColumnData::Timestamp(vec![10, 20, 20, 30, 40]),
        ColumnData::symbol_strs(&["A", "A", "B", "B", "C"]),
        ColumnData::Float(vec![1.0, 1.0, 1.0, 1.0, 1.0]),
        ColumnData::Long(vec![1, 1, 1, 1, 1]),
    ]);
    table.append(day, sorted)?;
    table.flush()?;
    let partition = table.partition(day)?;
    assert!(partition.is_sorted("ts")?);
    assert!(partition.check_sorted("ts")?);
    assert_eq!(partition.binary_search_range("ts", 20, 30)?, 1..4);
    assert_eq!(partition.binary_search_range("ts", 21, 29)?, 3..3);
    assert_eq!(partition.binary_search_range("ts", 0, 5)?, 0..0);
    assert_eq!(partition.binary_search_range("ts", 50, 60)?, 5..5);
    // Not a timestamp column -> error, not a silent search.
    assert!(partition.is_sorted("qty").is_err());

    // Unsorted data is reported by the check helper.
    let day2 = esuyo_tsdb::Date::new(2026, 12, 12)?;
    let unsorted = Batch::new(vec![
        ColumnData::Timestamp(vec![30, 10, 20]),
        ColumnData::symbol_strs(&["A", "A", "A"]),
        ColumnData::Float(vec![1.0, 1.0, 1.0]),
        ColumnData::Long(vec![1, 1, 1]),
    ]);
    table.append(day2, unsorted)?;
    table.flush()?;
    assert!(!table.partition(day2)?.is_sorted("ts")?);
    Ok(())
}

/// Edge cases: a partition date with no data reads as empty; a column file whose
/// length is not a multiple of its width is reported as corrupt, not panicked on.
#[test]
fn empty_partition_and_corrupt_column_file() -> Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = date();
    {
        let db = Database::open(&root)?;
        let mut table = db.create_table("trades", trades_schema())?;
        table.append(day, good_batch())?;
        table.flush()?;
        drop(table);
        drop(db);
    }
    // Never-written date: empty slices, zero rows.
    {
        let db = Database::open(&root)?;
        let table = db.table("trades")?;
        let partition = table.partition(esuyo_tsdb::Date::new(1999, 1, 1)?)?;
        assert_eq!(partition.row_count()?, 0);
        assert!(partition.float_column("px")?.is_empty());
        assert_eq!(partition.binary_search_range("ts", 0, i64::MAX)?, 0..0);
        drop(partition);
        drop(table);
        drop(db);
    }
    // Corrupt the px file with a stray byte, then reopen: recovery
    // on open repairs the partial trailing element (truncates it),
    // so the partition reads back cleanly.
    let px_path = root.join("2026.12.11").join("trades").join("px");
    {
        let mut file = fs::OpenOptions::new().append(true).open(&px_path)?;
        file.write_all(&[0xFF])?;
        drop(file);
    }
    {
        let db = Database::open(&root)?;
        let table = db.table("trades")?;
        let partition = table.partition(day)?;
        assert_eq!(
            partition.row_count()?,
            3,
            "reopen must repair the stray byte"
        );
        assert_eq!(partition.float_column("px")?, &[1.0, 2.0, 3.0]);
        drop(partition);
        drop(table);
        drop(db);
    }
    // Corrupting the column file AFTER open surfaces
    // `CorruptColumnFile` on access (no panic, no silent wrong data).
    {
        let db = Database::open(&root)?;
        let table = db.table("trades")?;
        let partition = table.partition(day)?;
        let mut file = fs::OpenOptions::new().append(true).open(&px_path)?;
        file.write_all(&[0xFF])?;
        drop(file);
        assert!(matches!(
            partition.row_count(),
            Err(Error::CorruptColumnFile(_))
        ));
        assert!(matches!(
            partition.float_column("px"),
            Err(Error::CorruptColumnFile(_))
        ));
        drop(partition);
        drop(table);
        drop(db);
    }
    // Reopening once more repairs the partial trailing element again.
    {
        let db = Database::open(&root)?;
        let table = db.table("trades")?;
        let partition = table.partition(day)?;
        assert_eq!(partition.row_count()?, 3);
        assert_eq!(partition.float_column("px")?, &[1.0, 2.0, 3.0]);
    }
    Ok(())
}
