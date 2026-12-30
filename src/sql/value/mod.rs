//! Result types for the SQL engine: [`Value`], [`ResultSet`],
//! [`QueryResult`] and [`ExecStats`], plus the shared [`SqlType`] and the
//! UTC timestamp helpers (parse/format/truncate/extract) used by the
//! planner, expression evaluator and executor.
//!
//! Timestamps are nanoseconds since the Unix epoch (UTC), exactly as stored
//! by Phase 1. Text rendering follows PostgreSQL conventions: booleans as
//! `t`/`f`, timestamps as `YYYY-MM-DD HH:MM:SS.ffffff`, and SQL NULL as
//! `None` from [`ResultSet::to_text_rows`].

use std::sync::Arc;

use crate::decimal::Decimal;

use crate::error::{Error, Result};

use crate::sql::cancel::{check_token, CancelToken};

use crate::sql::catalog::SymSnapshot;

use crate::symbol::SharedSymbols;

use crate::types::{checked_int, checked_short, ColumnDef, ColumnType, Date};

use crate::uuid::Uuid;

thread_local! {
    /// (packed y/m/d, days since epoch) of the last validated date.
    static DAYS_FROM_CIVIL_CACHE: std::cell::Cell<(u64, i64)> =
        const { std::cell::Cell::new((0, 0)) };
    /// (day count, packed y/m/d) of the last in-range conversion.
    static CIVIL_FROM_DAYS_CACHE: std::cell::Cell<(i64, u64)> =
        const { std::cell::Cell::new((i64::MAX, 0)) };
}
mod civil;
mod extract;
mod results;
mod scalar;
mod temporal;
#[cfg(test)]
mod tests;
mod types;
pub(crate) use self::civil::civil_from_days;
pub(crate) use self::civil::date_add_days;
pub(crate) use self::civil::date_diff_days;
pub(crate) use self::civil::date_of_timestamp_ns;
pub(crate) use self::civil::date_to_pg_days;
pub(crate) use self::civil::day_start_ns;
pub(crate) use self::civil::days_from_civil;
use self::civil::days_from_civil_validated;
pub(crate) use self::civil::iso_week_bucket_start_i128;
pub(crate) use self::civil::pg_days_to_date_ns;
use self::civil::split_ns;
pub(crate) use self::civil::start_of_day_ns;
use self::civil::timestamp_ns_from_parts;
pub(crate) use self::civil::NS_PER_DAY;
use self::civil::NS_PER_SECOND;
pub(crate) use self::extract::century_of;
pub(crate) use self::extract::display_year_of;
pub(crate) use self::extract::extract_part_ns;
pub(crate) use self::extract::now_ns;
pub(crate) use self::extract::pg_julian;
pub(crate) use self::extract::pg_julian_numeric;
pub(crate) use self::extract::pg_temporal_type_name;
pub(crate) use self::extract::validate_extract_unit;
pub(crate) use self::extract::validate_temporal_cast;
pub(crate) use self::extract::ExtractPart;
pub(crate) use self::results::column_value;
pub(crate) use self::results::decimal_to_i64_round;
pub(crate) use self::results::float_to_i64_round;
pub(crate) use self::results::float_to_i64_trunc;
pub(crate) use self::results::symbol_text_at;
pub use self::results::ExecStats;
pub use self::results::QueryResult;
pub use self::results::ResultColumn;
pub use self::results::ResultSet;
pub(crate) use self::scalar::format_float;
pub(crate) use self::scalar::format_real;
pub(crate) use self::scalar::write_float;
pub(crate) use self::scalar::write_real;
pub use self::scalar::Value;
pub(crate) use self::temporal::date_trunc_i128;
pub(crate) use self::temporal::date_trunc_ns;
pub(crate) use self::temporal::format_date_ns;
pub(crate) use self::temporal::format_time_iso;
pub(crate) use self::temporal::format_time_ns;
pub(crate) use self::temporal::format_time_ns_precision;
pub(crate) use self::temporal::format_timestamp_iso;
pub(crate) use self::temporal::format_timestamp_ns;
pub(crate) use self::temporal::format_timestamp_ns_precision;
pub(crate) use self::temporal::format_timestamptz_iso;
pub(crate) use self::temporal::format_timestamptz_ns;
pub(crate) use self::temporal::format_timestamptz_ns_precision;
#[cfg(test)]
use self::temporal::parse_date_attached_offset_ns;
pub(crate) use self::temporal::parse_date_ns;
#[cfg(test)]
use self::temporal::parse_iso_offset_token_ns;
pub(crate) use self::temporal::parse_time_ns;
#[cfg(test)]
use self::temporal::parse_timestamp_fast;
pub(crate) use self::temporal::parse_timestamp_ns;
#[cfg(test)]
pub(crate) use self::temporal::parse_timestamp_ns_applying_offset;
#[cfg(test)]
use self::temporal::parse_timestamptz_fast;
pub(crate) use self::temporal::parse_timestamptz_ns;
pub(crate) use self::temporal::split_ns_pub;
#[cfg(test)]
pub(crate) use self::temporal::text_has_zone_offset;
pub(crate) use self::temporal::write_timestamp_ns_precision;
pub use self::types::SqlType;
