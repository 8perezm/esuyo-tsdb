#![allow(dead_code)]

mod common;

use common::{date, trades_schema};
use esuyo_tsdb::{Batch, ColumnData, Database, Result};

/// Deterministic row generator: row `i` has
/// ts = BASE + i, sym = AAA, px = (i % 1024) + 0.5, qty = i % 97.
/// px values are multiples of 0.5 well below 2^53, so sequential f64 sums are exact.
fn row_values(i: u64) -> (i64, f64, i64) {
    (
        1_700_000_000_000_000_000 + i as i64,
        (i % 1024) as f64 + 0.5,
        (i % 97) as i64,
    )
}

fn run_scale(rows: u64, chunk: usize) -> Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = date();
    let mut expected_px: f64 = 0.0;
    let mut expected_qty: i64 = 0;

    // Write phase: flush, drop everything, then reopen from disk alone.
    {
        let db = Database::open(&root)?;
        let sym = db.intern_symbol("AAA")?;
        let mut table = db.create_table("trades", trades_schema())?;
        let mut written: u64 = 0;
        while written < rows {
            let n = chunk.min((rows - written) as usize);
            let mut ts = Vec::with_capacity(n);
            let mut syms = Vec::with_capacity(n);
            let mut px = Vec::with_capacity(n);
            let mut qty = Vec::with_capacity(n);
            for offset in 0..n as u64 {
                let (t, p, q) = row_values(written + offset);
                ts.push(t);
                syms.push(sym);
                px.push(p);
                qty.push(q);
                expected_px += p;
                expected_qty += q;
            }
            let appended = table.append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(ts),
                    ColumnData::Symbol(syms),
                    ColumnData::Float(px),
                    ColumnData::Long(qty),
                ]),
            )?;
            assert_eq!(appended, n);
            written += n as u64;
        }
        table.flush()?;
        drop(table);
        drop(db);
    }

    // Read phase: scan px/qty straight from the mmap and checksum them.
    {
        let db = Database::open(&root)?;
        assert_eq!(db.resolve_symbol("AAA"), Some(0));
        let table = db.table("trades")?;
        let partition = table.partition(day)?;
        assert_eq!(partition.row_count()? as u64, rows);
        let px = partition.float_column("px")?;
        let qty = partition.long_column("qty")?;
        let ts = partition.timestamp_column("ts")?;
        let syms = partition.symbol_column("sym")?;
        assert_eq!(px.len() as u64, rows);
        assert_eq!(qty.len() as u64, rows);
        assert_eq!(ts.len() as u64, rows);
        assert_eq!(syms.len() as u64, rows);
        if rows > 0 {
            assert_eq!(ts[0], row_values(0).0);
            assert_eq!(ts[(rows - 1) as usize], row_values(rows - 1).0);
            assert!(partition.is_sorted("ts")?);
            assert!(syms.iter().all(|&s| s == 0), "every symbol resolves to AAA");
        }
        let sum_px: f64 = px.iter().sum();
        let sum_qty: i64 = qty.iter().sum();
        assert_eq!(sum_px, expected_px, "px checksum");
        assert_eq!(sum_qty, expected_qty, "qty checksum");
    }
    // TempDir (declared first) drops last, after every handle/mmap above.
    Ok(())
}

/// Smaller, always-run variant of the phase done-check (1M rows).
#[test]
fn million_rows_write_reopen_scan() -> Result<()> {
    run_scale(1_000_000, 100_000)
}

/// Phase 1 done-check: write 100M rows in 1M chunks, reopen, scan + checksum
/// px/qty from mmap. Run explicitly with:
/// `cargo test --release --test scale hundred_million_rows -- --ignored --exact`
/// (~2.8 GB on disk: 800 MB ts + 400 MB sym + 800 MB px + 800 MB qty.)
#[test]
#[ignore = "100M-row scale test (~2.8 GB); run in release mode explicitly"]
fn hundred_million_rows() -> Result<()> {
    run_scale(100_000_000, 1_000_000)
}
