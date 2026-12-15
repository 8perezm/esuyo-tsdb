//! Harness helper for `scripts/combo_chaos.py`.
//!
//! SQL `COMPRESS TABLE` auto-closes older-than-newest open partitions
//! but refuses/skips the newest open one (it may still receive rows).
//! This example builds a small deterministic, already-closed data
//! directory — every date library-closed via `Table::close_partition`,
//! including the newest — for the compression leg of the combined
//! chaos/soak harness, whose compressor picks dates at random.  It is
//! run with the server stopped (or on a fresh dir before the server
//! starts), never concurrently with a live engine on the same dir.
//!
//! Usage:
//!   combo_seed <data-dir> <table> <date,date,...> <rows-per-date>
//!
//! Schema: (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG).
//! Rows for date D are `('D HH:MM:SS', 'S<nr>', <px>, <n>)` with
//! deterministic values; the harness recomputes the same rows to
//! compare raw vs compressed answers.

use std::path::PathBuf;

use esuyo_tsdb::{Date, Engine};

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 5 {
        eprintln!(
            "usage: {} <data-dir> <table> <date,date,...> <rows-per-date>",
            args[0]
        );
        std::process::exit(2);
    }
    let root = PathBuf::from(&args[1]);
    let table = &args[2];
    let rows: usize = args[4].parse().expect("rows-per-date must be a number");
    let engine = Engine::open(&root).expect("open data dir");
    engine
        .execute(&format!(
            "CREATE TABLE IF NOT EXISTS {table} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)"
        ))
        .expect("create table");
    for date_s in args[3].split(',') {
        let dir_name = date_s.replace('-', ".");
        let date = Date::parse(&dir_name).unwrap_or_else(|_| panic!("bad date {date_s}"));
        for start in (0..rows).step_by(250) {
            let end = (start + 250).min(rows);
            let mut values = String::new();
            for i in start..end {
                let hh = (i / 3600) % 24;
                let mm = (i / 60) % 60;
                let ss = i % 60;
                let px = if i % 997 == 0 {
                    "NULL".to_string()
                } else {
                    format!("{}.{:02}", 100 + (i % 90), i % 100)
                };
                if !values.is_empty() {
                    values.push_str(", ");
                }
                values.push_str(&format!(
                    "('{date_s} {hh:02}:{mm:02}:{ss:02}', 'S{:02}', {}, {})",
                    i % 13,
                    px,
                    i as i64 - 500
                ));
            }
            engine
                .execute(&format!("INSERT INTO {table} VALUES {values}"))
                .expect("insert seed rows");
        }
        engine
            .close_partition(table, date)
            .expect("close partition");
    }
    println!("COMBO_SEED rows={rows} dates={}", args[3]);
}
