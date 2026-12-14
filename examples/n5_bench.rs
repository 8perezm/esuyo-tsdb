//! N5 predicate-form benchmark (50M rows, release build).
//!
//! Times every decimal-constant predicate form from
//! `n5_float_predicates_hold_no_numeric_literal` against DOUBLE/REAL
//! columns, plus integer-column decimal-constant variants. The same
//! driver is compiled in the pre-N5 ("before") and N5 ("after") trees so
//! the numbers are directly comparable.
//!
//! Usage: `cargo run --release --example n5_bench -- [rows]`
//!   no argument -> 50,000,000 rows.
//!
//! Set `TMPDIR` to a disk-backed scratch directory (not tmpfs).

use std::time::Instant;

use esuyo_tsdb::*;

fn step(x: &mut u64) -> u64 {
    *x ^= *x << 13;
    *x ^= *x >> 7;
    *x ^= *x << 17;
    *x
}

fn main() {
    let rows: usize = std::env::args()
        .skip(1)
        .find(|a| !a.starts_with('-'))
        .and_then(|a| a.parse().ok())
        .unwrap_or(50_000_000);
    println!("# n5 predicate-form benchmark");
    println!("- rows: {rows}");
    println!(
        "- CPU: {}",
        std::env::var("PROCESSOR_IDENTIFIER").unwrap_or_default()
    );

    let dir = std::env::temp_dir().join(format!("esuyo_n5_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(&dir).unwrap();
    let mut t = db
        .create_table(
            "bench",
            vec![
                ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                ColumnDef::new("px", ColumnType::Float).unwrap(),
                ColumnDef::new("r", ColumnType::Real).unwrap(),
                ColumnDef::new("qty", ColumnType::Long).unwrap(),
            ],
        )
        .unwrap();
    let day = Date::new(2026, 12, 11).unwrap();
    let base: i64 = 1_796_947_200_000_000_000;
    let mut x: u64 = 88172645463325252;
    let mut done = 0usize;
    while done < rows {
        let n = 1_000_000usize.min(rows - done);
        let (mut ts, mut px, mut r, mut q) = (
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
        );
        for i in 0..n {
            let v = step(&mut x);
            ts.push(base + (done + i) as i64 * 1000);
            px.push((v % 100000) as f64 / 100.0);
            r.push(((v >> 17) % 100000) as f32 / 100.0);
            q.push((v % 1000) as i64);
        }
        t.append(
            day,
            Batch::new(vec![
                ColumnData::Timestamp(ts),
                ColumnData::Float(px),
                ColumnData::Real(r),
                ColumnData::Long(q),
            ]),
        )
        .unwrap();
        done += n;
    }
    t.flush().unwrap();
    db.flush().unwrap();
    let engine = Engine::open(&dir).unwrap();

    // (label, WHERE predicate). All predicates are selective enough that
    // the measured time is dominated by the predicate kernel, not output.
    let filters: [(&str, &str); 16] = [
        ("px > 1.5", "px > 1.5"),
        ("px > -1.5", "px > -1.5"),
        ("1.5 < px", "1.5 < px"),
        ("r = 1.5", "r = 1.5"),
        ("px BETWEEN -1.0 AND 2.0", "px BETWEEN -1.0 AND 2.0"),
        ("px IN (1.5, 2.5)", "px IN (1.5, 2.5)"),
        ("px IN (-1.5, 2)", "px IN (-1.5, 2)"),
        ("px > 1.5 + 1.0", "px > 1.5 + 1.0"),
        ("px * 1.1 > 2", "px * 1.1 > 2"),
        ("px > 1.5 AND r < -0.5", "px > 1.5 AND r < -0.5"),
        ("abs(px - 1.0) < 0.5", "abs(px - 1.0) < 0.5"),
        ("coalesce(px, 0.0) > 1.0", "coalesce(px, 0.0) > 1.0"),
        (
            "CASE WHEN px > 1.0 THEN px ELSE 0.0 END > 2.0",
            "CASE WHEN px > 1.0 THEN px ELSE 0.0 END > 2.0",
        ),
        ("int qty > 2.5", "qty > 2.5"),
        ("int qty IN (1.5, 2)", "qty IN (1.5, 2)"),
        ("int qty BETWEEN 0.5 AND 9.5", "qty BETWEEN 0.5 AND 9.5"),
    ];

    println!();
    println!("| predicate | time (ms) | Mrows/s | result rows |");
    println!("|---|---:|---:|---:|");
    for (label, filter) in filters {
        let sql = format!("SELECT COUNT(*) FROM bench WHERE {filter}");
        let _ = engine.execute(&sql).unwrap(); // warmup
        let t0 = Instant::now();
        let cols = match engine.execute(&sql).unwrap() {
            QueryResult::Rows(rs) => rs,
            other => panic!("{sql}: unexpected {other:?}"),
        };
        let secs = t0.elapsed().as_secs_f64();
        let nres = cols.row_count();
        println!(
            "| {label} | {:.1} | {:.1} | {nres} |",
            secs * 1e3,
            rows as f64 / secs / 1e6
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}
