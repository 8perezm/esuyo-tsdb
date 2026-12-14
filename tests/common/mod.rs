//! Shared helpers for the integration tests.

pub mod ticks;

use esuyo_tsdb::{ColumnDef, ColumnType, Date};

pub fn col(name: &str, ty: ColumnType) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default: None,
        typmod: -1,
    }
}

pub fn date() -> Date {
    Date::new(2026, 12, 11).expect("valid test date")
}

/// Wait for a background auto-seal to publish. Auto-seal is asynchronous
/// (INSERTs never wait for the build); tests that assert sealed state must
/// join the worker explicitly.
pub fn wait_seal(root: &std::path::Path, table: &str, date: &str) -> bool {
    let d = Date::parse(date).expect("test date");
    let part = root.join(date).join(table);
    esuyo_tsdb::bg_seal::wait_for_seal(&part, d, std::time::Duration::from_secs(10))
}

/// ts / sym / px / qty — the schema used by the scale test.
pub fn trades_schema() -> Vec<ColumnDef> {
    vec![
        col("ts", ColumnType::Timestamp),
        col("sym", ColumnType::Symbol),
        col("px", ColumnType::Float),
        col("qty", ColumnType::Long),
    ]
}
