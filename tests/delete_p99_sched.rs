//! Durable tests for the adaptive DELETE scan scheduler (design §11/§19).
//!
//! The scan uses a gentle (few threads, lowest priority) pool only while a
//! *stream* of small INSERTs is flowing, so INSERT p99 is protected without
//! slowing the scan when no INSERTs are active (the §19 scan gate).  Bulk
//! seeding uses `Table::append` directly and must not look like a stream.

use esuyo_tsdb::delete_sched::inserts_active;
use esuyo_tsdb::{Batch, ColumnData, Database, Date, Engine};

fn insert_sql(base: usize) -> String {
    format!(
        "INSERT INTO ins VALUES ('2026-12-11 12:00:00', 'S{:04}', {})",
        base % 100,
        (base % 1000) as f64 / 10.0
    )
}

#[test]
fn insert_stream_selects_gentle_scan_and_idle_restores_fast_scan() {
    let root = std::env::temp_dir().join(format!(
        "esuyo-delete-p99-sched-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("mkdir");

    // Bulk seed through the low-level Table API (as the scan-gate harness
    // does). That path deliberately does not mark an INSERT stream. Use a
    // symbol-free schema: raw ColumnData::Symbol indices must be interned
    // first, whereas a timestamp+float table can be appended directly.
    {
        let db = Database::open(&root).expect("db");
        let mut t = db
            .create_table(
                "seed",
                vec![
                    esuyo_tsdb::ColumnDef::new("ts", esuyo_tsdb::ColumnType::Timestamp).unwrap(),
                    esuyo_tsdb::ColumnDef::new("px", esuyo_tsdb::ColumnType::Float).unwrap(),
                ],
            )
            .expect("table");
        let n = 2000;
        let ts = vec![1_767_000_000_000_000_000i64; n];
        let px = vec![0.0f64; n];
        t.append(
            Date::parse("2026.12.11").unwrap(),
            Batch::new(vec![ColumnData::Timestamp(ts), ColumnData::Float(px)]),
        )
        .expect("bulk append");
        t.flush().expect("flush");
    }
    assert!(
        !inserts_active(),
        "a one-shot bulk seed must not look like a live INSERT stream"
    );

    // A stream of small SQL INSERTs goes through append_columns_data and
    // must flip the signal to gentle mode.
    let engine = Engine::open(&root).expect("engine");
    engine
        .execute("CREATE TABLE ins (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create ins");
    for i in 0..80 {
        engine.execute(&insert_sql(i)).expect("insert");
    }
    assert!(
        inserts_active(),
        "a steady small-INSERT stream must select the gentle scan pool"
    );

    // Once INSERTs stop, the signal must expire so a later standalone
    // scan (e.g. the §19 scan benchmark) keeps full parallelism.
    // Drive expiry through the scheduler's virtual clock (#244b)
    // instead of a fixed 1700ms sleep: advancing past the 1500ms
    // staleness window must expire the signal deterministically.
    esuyo_tsdb::advance_delete_sched_clock_ms(2000);
    assert!(
        !inserts_active(),
        "an idle engine must restore the fast scan pool"
    );

    let _ = std::fs::remove_dir_all(&root);
}
