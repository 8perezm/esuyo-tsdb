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

/// ts / sym / px / qty — the schema used by the scale test.
pub fn trades_schema() -> Vec<ColumnDef> {
    vec![
        col("ts", ColumnType::Timestamp),
        col("sym", ColumnType::Symbol),
        col("px", ColumnType::Float),
        col("qty", ColumnType::Long),
    ]
}
