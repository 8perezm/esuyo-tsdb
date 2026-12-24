#![allow(dead_code)]

mod common;

use std::fs;

use common::{col, date, trades_schema};
use esuyo_tsdb::{
    Batch, ColumnData, ColumnType, Database, Error, Result, FLOAT_NULL, INT_NULL, LONG_NULL,
    REAL_NULL, SHORT_NULL, SYMBOL_NULL, TIMESTAMP_NULL,
};

/// 1. Round trip every type incl. nulls, across reopen of the database.
#[test]
fn round_trip_every_type_including_nulls_across_reopen() -> Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = date();
    let (aapl, msft);
    {
        let db = Database::open(&root)?;
        aapl = db.intern_symbol("AAPL")?;
        msft = db.intern_symbol("MSFT")?;
        let mut table = db.create_table(
            "alltypes",
            vec![
                col("b", ColumnType::Bool),
                col("n", ColumnType::Long),
                col("x", ColumnType::Float),
                col("sym", ColumnType::Symbol),
                col("ts", ColumnType::Timestamp),
            ],
        )?;
        let rows = table.append(
            day,
            Batch::new(vec![
                ColumnData::Bool(vec![1, 0, 1]),
                ColumnData::Long(vec![42, LONG_NULL, -7]),
                ColumnData::Float(vec![1.5, FLOAT_NULL, -0.25]),
                ColumnData::Symbol(vec![aapl, SYMBOL_NULL, msft]),
                ColumnData::Timestamp(vec![
                    1_700_000_000_000_000_000,
                    TIMESTAMP_NULL,
                    1_700_000_002_000_000_000,
                ]),
            ]),
        )?;
        assert_eq!(rows, 3);
        table.flush()?;
        drop(table);
        drop(db);
    }
    // On-disk layout: <root>/<date>/<table>/<column> + .schema. The
    // first line is the format marker (see DISK_FORMAT_VERSION).
    let tdir = root.join("2026.12.11").join("alltypes");
    assert_eq!(
        fs::read_to_string(tdir.join(".schema"))?,
        format!(
            "{}\n#table 6289731393552879725\n#version 1\nb:bool#1\nn:long#2\nx:float#3\nsym:symbol#4\nts:timestamp#5\n",
            esuyo_tsdb::disk_format_marker_line()
        )
    );
    assert_eq!(fs::metadata(tdir.join("b"))?.len(), 3);
    assert_eq!(fs::metadata(tdir.join("n"))?.len(), 3 * 8);
    assert_eq!(fs::metadata(tdir.join("x"))?.len(), 3 * 8);
    assert_eq!(fs::metadata(tdir.join("sym"))?.len(), 3 * 4);
    assert_eq!(fs::metadata(tdir.join("ts"))?.len(), 3 * 8);

    let db = Database::open(&root)?;
    assert_eq!(db.tables()?, ["alltypes"]);
    let table = db.table("alltypes")?;
    let partition = table.partition(day)?;
    assert_eq!(partition.row_count()?, 3);
    assert_eq!(partition.bool_column("b")?, &[1, 0, 1]);
    assert_eq!(partition.long_column("n")?, &[42, LONG_NULL, -7]);
    let floats = partition.float_column("x")?;
    assert_eq!(floats[0], 1.5);
    assert!(floats[1].is_nan(), "float null is NaN");
    assert_eq!(floats[2], -0.25);
    assert_eq!(partition.symbol_column("sym")?, &[aapl, SYMBOL_NULL, msft]);
    assert_eq!(
        partition.timestamp_column("ts")?,
        &[
            1_700_000_000_000_000_000,
            TIMESTAMP_NULL,
            1_700_000_002_000_000_000
        ]
    );
    assert_eq!(db.symbol(aapl), Some("AAPL".to_string()));
    assert_eq!(db.symbol(msft), Some("MSFT".to_string()));
    assert_eq!(db.symbol(SYMBOL_NULL), None);
    Ok(())
}

/// 2. Symbol dictionary persists and dedups across reopen.
#[test]
fn symbol_dictionary_persists_and_dedups_across_reopen() -> Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let db = Database::open(&root)?;
        assert_eq!(db.intern_symbol("AAPL")?, 0);
        assert_eq!(db.intern_symbol("MSFT")?, 1);
        assert_eq!(db.intern_symbol("AAPL")?, 0, "dedup within one session");
        assert_eq!(db.symbol_count(), 2);
        // Since disk format v5 (issue #214), newline/CR symbols are
        // ordinary values; only NUL is rejected.
        assert_eq!(db.intern_symbol("BAD\nSYM")?, 2);
        assert_eq!(db.intern_symbol("BAD\rSYM")?, 3);
        let nul = db.intern_symbol("BAD\0SYM");
        assert!(matches!(nul, Err(Error::InvalidSymbol(_))), "{nul:?}");
        db.flush()?;
        drop(db);
    }
    // On disk the dictionary is the v3 length-prefixed CRC format
    // (disk format v8, issue #390); read it back semantically through
    // the public read-only opener.
    assert!(fs::read(root.join("sym"))?.starts_with(b"\xffESUYO-SYM\x03\x00"));
    {
        let dict = esuyo_tsdb::SymbolDictionary::open_read_only(&root)?;
        assert_eq!(dict.symbols(), ["AAPL", "MSFT", "BAD\nSYM", "BAD\rSYM"]);
    }
    {
        let db = Database::open(&root)?;
        assert_eq!(db.symbols(), ["AAPL", "MSFT", "BAD\nSYM", "BAD\rSYM"]);
        assert_eq!(db.resolve_symbol("AAPL"), Some(0));
        assert_eq!(db.intern_symbol("AAPL")?, 0, "dedup across reopen");
        assert_eq!(
            db.intern_symbol("GOOG")?,
            4,
            "new symbol appends after reopen"
        );
        assert_eq!(db.symbol_count(), 5);
        db.flush()?;
    }
    let db = Database::open(&root)?;
    assert_eq!(
        db.symbols(),
        ["AAPL", "MSFT", "BAD\nSYM", "BAD\rSYM", "GOOG"]
    );
    Ok(())
}

/// 3. Append in several batches, flush, reopen, row counts correct.
///
/// Also covers: empty batch is a no-op, and appending again after reopen works.
#[test]
fn append_several_batches_flush_and_reopen() -> Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = date();
    let batch = |ts: Vec<i64>, px: Vec<f64>, qty: Vec<i64>| {
        Batch::new(vec![
            ColumnData::Timestamp(ts),
            ColumnData::symbol_strs(
                &["AAPL", "AAPL", "MSFT", "AAPL", "MSFT", "GOOG", "AAPL"][..qty.len()],
            ),
            ColumnData::Float(px),
            ColumnData::Long(qty),
        ])
    };
    {
        let db = Database::open(&root)?;
        let mut table = db.create_table("trades", trades_schema())?;
        assert_eq!(
            table.append(
                day,
                batch(vec![100, 200, 300], vec![1.0, 2.0, 3.0], vec![10, 20, 30])
            )?,
            3
        );
        // Empty batch: valid, appends nothing.
        assert_eq!(table.append(day, batch(vec![], vec![], vec![]))?, 0);
        assert_eq!(
            table.append(day, batch(vec![400, 500], vec![4.0, 5.0], vec![40, 50]))?,
            2
        );
        table.flush()?;
        assert_eq!(table.partitions()?, [day]);
        assert_eq!(table.row_count(day)?, 5);
        drop(table);
        drop(db);
    }
    {
        let db = Database::open(&root)?;
        let mut table = db.table("trades")?;
        let partition = table.partition(day)?;
        assert_eq!(partition.row_count()?, 5);
        assert_eq!(
            partition.timestamp_column("ts")?,
            &[100, 200, 300, 400, 500]
        );
        assert_eq!(partition.float_column("px")?, &[1.0, 2.0, 3.0, 4.0, 5.0]);
        assert_eq!(partition.long_column("qty")?, &[10, 20, 30, 40, 50]);
        drop(partition);
        // SymbolStr interning deduplicated while it was appended (AAPL, MSFT).
        assert_eq!(db.symbol_count(), 2);
        // Append more after reopen into the same partition.
        assert_eq!(
            table.append(day, batch(vec![600, 700], vec![6.0, 7.0], vec![60, 70]))?,
            2
        );
        table.flush()?;
        drop(table);
        drop(db);
    }
    let db = Database::open(&root)?;
    let table = db.table("trades")?;
    let partition = table.partition(day)?;
    assert_eq!(partition.row_count()?, 7);
    assert_eq!(
        partition.timestamp_column("ts")?,
        &[100, 200, 300, 400, 500, 600, 700]
    );
    assert_eq!(partition.long_column("qty")?, &[10, 20, 30, 40, 50, 60, 70]);
    Ok(())
}

/// A hard kill landing between `.schema` file creation and its write
/// leaves a 0-byte `.schema` (found by the Phase 5b chaos harness: the
/// old leader then refused to reopen with "empty schema"). Opening,
/// discovery and `recover_all` must tolerate it as an absent partition,
/// and appending through a handle must rewrite it — while a non-empty
/// corrupt `.schema` remains a hard error.
#[test]
fn torn_empty_schema_file_is_tolerated_and_rewritten() -> Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = date(); // 2026.12.11 via common::date
    let torn_day = "2029.01.01";
    {
        let db = Database::open(&root)?;
        let mut table = db.create_table("trades", trades_schema())?;
        table.append_columns(
            day,
            vec![
                ColumnData::Timestamp(vec![100]),
                ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
                ColumnData::Float(vec![1.5]),
                ColumnData::Long(vec![10]),
            ],
        )?;
        table.flush()?;
        drop(table);
        drop(db);
    }
    // Simulate the torn create: partition dir + 0-byte `.schema`.
    let torn_dir = root.join(torn_day).join("trades");
    fs::create_dir_all(&torn_dir)?;
    fs::write(torn_dir.join(".schema"), "")?;

    {
        let db = Database::open(&root)?;
        assert_eq!(db.tables()?, ["trades"], "discovery must skip torn dir");
        let reports = db.recover_all()?;
        assert!(
            reports.iter().all(|r| r.rows_dropped == 0),
            "recover_all must tolerate the torn partition: {reports:?}"
        );
        let mut table = db.table("trades")?;
        // Read view of the torn partition falls back to the handle schema.
        let p0 = table.partition(esuyo_tsdb::Date::parse(torn_day)?)?;
        assert_eq!(p0.row_count()?, 0);
        drop(p0);
        // Append rewrites the torn `.schema` and stores the row.
        table.append_columns(
            esuyo_tsdb::Date::parse(torn_day)?,
            vec![
                ColumnData::Timestamp(vec![200]),
                ColumnData::SymbolStr(vec![Some("MSFT".to_string())]),
                ColumnData::Float(vec![2.5]),
                ColumnData::Long(vec![20]),
            ],
        )?;
        table.flush()?;
        drop(table);
        drop(db);
    }
    {
        let db = Database::open(&root)?;
        let table = db.table("trades")?;
        let p = table.partition(esuyo_tsdb::Date::parse(torn_day)?)?;
        assert_eq!(p.row_count()?, 1);
        assert_eq!(p.long_column("qty")?, &[20]);
        // The good partition is untouched.
        let p_day = table.partition(day)?;
        assert_eq!(p_day.row_count()?, 1);
    }

    // Failure case: a NON-empty corrupt `.schema` still surfaces its
    // error ON ACCESS (tolerance is scoped to the 0-byte torn-create
    // remnant only) — but it must NOT fail the whole database open:
    // recovery-on-open skips the damaged partition untouched and
    // reports it, while other partitions open normally.
    {
        let bad_root = dir.path().join("bad-db");
        let bad_dir = bad_root.join(torn_day).join("trades");
        fs::create_dir_all(&bad_dir)?;
        fs::write(bad_dir.join(".schema"), "not-a-schema-line\n")?;
        let db = Database::open(&bad_root)?;
        assert!(
            db.table("trades").is_err(),
            "corrupt non-empty .schema must error on access, got Ok"
        );
        let reports = db.recover_all()?;
        assert!(
            reports
                .iter()
                .any(|r| r.path == bad_dir && r.skipped_error.is_some()),
            "recover_all must report the skipped damaged partition: {reports:?}"
        );
        assert_eq!(
            fs::read_to_string(bad_dir.join(".schema"))?,
            "not-a-schema-line\n",
            "skipped partition must be left untouched"
        );
    }
    Ok(())
}

/// Storage round-trip for the new fixed-width types (design §15
/// task N1): `smallint` 2 B, `integer`/`real` 4 B, NULL sentinels
/// in-band, across reopen; then recovery after torn trailing
/// partial bytes drops only the partial tail.
#[test]
fn round_trip_short_int_real_and_torn_tail_recovery() -> Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = date();
    {
        let db = Database::open(&root)?;
        let mut table = db.create_table(
            "nums",
            vec![
                col("s", ColumnType::Short),
                col("i", ColumnType::Int),
                col("r", ColumnType::Real),
                col("ts", ColumnType::Timestamp),
            ],
        )?;
        let rows = table.append(
            day,
            Batch::new(vec![
                ColumnData::Short(vec![7, SHORT_NULL, -32767, 32767]),
                ColumnData::Int(vec![42, INT_NULL, -2147483647, 2147483647]),
                ColumnData::Real(vec![1.5, REAL_NULL, -0.25, 123.5]),
                ColumnData::Timestamp(vec![100, 200, 300, 400]),
            ]),
        )?;
        assert_eq!(rows, 4);
        table.flush()?;
        drop(table);
        drop(db);
    }
    let tdir = root.join("2026.12.11").join("nums");
    assert_eq!(
        fs::metadata(tdir.join("s"))?.len(),
        4 * 2,
        "smallint is 2 B/row"
    );
    assert_eq!(
        fs::metadata(tdir.join("i"))?.len(),
        4 * 4,
        "integer is 4 B/row"
    );
    assert_eq!(
        fs::metadata(tdir.join("r"))?.len(),
        4 * 4,
        "real is 4 B/row"
    );
    assert_eq!(fs::metadata(tdir.join("ts"))?.len(), 4 * 8);

    {
        let db = Database::open(&root)?;
        let table = db.table("nums")?;
        let partition = table.partition(day)?;
        assert_eq!(partition.row_count()?, 4);
        assert_eq!(
            partition.short_column("s")?,
            &[7, SHORT_NULL, -32767, 32767]
        );
        assert_eq!(
            partition.int_column("i")?,
            &[42, INT_NULL, -2147483647, 2147483647]
        );
        let reals = partition.real_column("r")?;
        assert_eq!(reals[0], 1.5);
        assert!(reals[1].is_nan(), "real null is NaN sentinel");
        assert_eq!(reals[2], -0.25);
        assert_eq!(reals[3], 123.5);
        drop(partition);
        drop(table);
        // Torn append: partial trailing bytes on two columns (a
        // crash mid-flush), torn while the database is open but no
        // partition/writer handle is alive, so the explicit
        // recovery pass below is the one that must drop only the
        // partial tails and keep all 4 whole rows intact.
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(tdir.join("s"))?;
            f.write_all(&[0xAB])?;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(tdir.join("i"))?;
            f.write_all(&[1, 2, 3])?;
        }
        let report = db.recover_partition("nums", day)?;
        assert_eq!(report.row_count, 4, "whole rows survive: {report:?}");
        assert!(
            report.partial_bytes_dropped > 0,
            "partial tail bytes reported dropped: {report:?}"
        );
        assert_eq!(fs::metadata(tdir.join("s"))?.len(), 4 * 2);
        assert_eq!(fs::metadata(tdir.join("i"))?.len(), 4 * 4);
        let table = db.table("nums")?;
        let partition = table.partition(day)?;
        assert_eq!(partition.row_count()?, 4);
        assert_eq!(
            partition.short_column("s")?,
            &[7, SHORT_NULL, -32767, 32767]
        );
        assert_eq!(
            partition.int_column("i")?,
            &[42, INT_NULL, -2147483647, 2147483647]
        );
    }
    Ok(())
}
