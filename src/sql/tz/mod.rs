//! IANA time-zone conversions with PostgreSQL semantics.
//!
//! The IANA database is compiled into the binary via the pure-Rust
//! `chrono-tz` crate (MIT OR Apache-2.0; `chrono` itself is MIT /
//! Apache-2.0) — there is no operating-system tzdata dependency.
//!
//! Storage stays nanoseconds since the Unix epoch (UTC). A "wall"
//! time is represented as a *naive* nanosecond count: the same
//! numeric value the wall clock reading would have if it were UTC.
//! Converting instant <-> wall goes through this module.
//!
//! PostgreSQL's resolution rules for wall times are implemented
//! exactly (verified against a live PostgreSQL 18 oracle,
//!; this is Python `zoneinfo` with `fold=1` for overlaps):
//! * Ambiguous wall time (fall back, the wall hour repeats): the
//!   *second* instant wins — i.e. the offset in effect *after* the
//!   transition (usually the standard offset). Example: `01:30` on
//!   the US fall-back day in `America/New_York` is EST (`-05:00`),
//!   so `06:30` UTC, not `05:30` UTC.
//! * Nonexistent wall time (spring forward): interpreted with the
//!   offset in effect *before* the transition, which lands the
//!   result after the gap. Example: `02:30` on the US spring-forward
//!   day in `America/New_York` is read as EST (`-05:00`), so `07:30`
//!   UTC — the wall clock then reads `03:30` EDT.
//!
//! Zone *names* follow PostgreSQL too: POSIX-signed strings
//! (`UTC+3`, `+05:30` as a zone name, `ABC-3`) use the POSIX sign
//! convention — the written offset is inverted vs UTC (`UTC+3` is
//! UTC−03, abbreviation `UTC`). Bare hour-only names (`+05`, `3`)
//! are the exception PG constructs as `<+05>-05` (east). Numeric
//! offsets inside timestamptz *literals* (`'2024-01-01 00:00+05:30'`)
//! are ISO offsets as written, east — a different rule that applies
//! only to literals, not to zone names. Legacy permissiveness kept:
//! IANA link names PG 18 rejects (`CET`/`EST`/`Europe/Kiev` as zone
//! files) are still accepted here.
//!
//! The session zone (`SET TIME ZONE`) lives in a thread-local,
//! mirroring the engine's other session state (`currval`): the
//! embedded API sets it with a `SET TIME ZONE` statement on the
//! calling thread; the pgwire server enters the connection's zone
//! around each blocking engine call (see [`enter_zone`]).

use std::cell::RefCell;

use std::str::FromStr;

use chrono::{DateTime, Offset, Utc};

use crate::error::{Error, Result};

use crate::sql::value::{date_trunc_ns, ExtractPart, NS_PER_DAY};

thread_local! {
    /// One-entry thread-local cache of the last blob zone used
    /// per-row zone work repeatedly resolves the
    /// same zone; this avoids the global cache mutex, the
    /// `tz.to_string()` allocation, and the Arc clone churn on
    /// every offset lookup.
    static BLOB_LOCAL: std::cell::RefCell<Option<(chrono_tz::Tz, std::sync::Arc<BlobZone>)>> =
        const { std::cell::RefCell::new(None) };
}

thread_local! {
    /// One-entry thread-local `parse_zone` cache: the
    /// per-row `AT TIME ZONE` path used to uppercase, scan every
    /// chrono-tz variant and rebuild strings for every row.
    static PARSE_ZONE_CACHE: std::cell::RefCell<Option<(String, Zone)>> =
        const { std::cell::RefCell::new(None) };
    /// One-entry cache for explicit-zone lookups (`AT TIME ZONE`,
    /// `timezone()`, `date_trunc(..., zone)`, named literals), which
    /// try the fixed-offset abbreviation table before zone files.
    static PARSE_ZONE_EXPLICIT_CACHE: std::cell::RefCell<Option<(String, Zone)>> =
        const { std::cell::RefCell::new(None) };
}

// ---------------------------------------------------------------------------
// Session zone (thread-local)
// ---------------------------------------------------------------------------

thread_local! {
    static SESSION_ZONE_NAME: RefCell<String> = RefCell::new("UTC".to_string());
    static SESSION_ZONE_CACHE: RefCell<Option<(Zone, u64)>> = const { RefCell::new(None) };
    /// Parsed zone mirroring `SESSION_ZONE_NAME` (kept in sync by
    /// every mutation site). Lets parallel-task entry compare
    /// without allocating, and `current_zone` skip the name parse.
    static SESSION_ZONE_VALUE: RefCell<Option<Zone>> = const { RefCell::new(None) };
}

thread_local! {
    static SESSION_INTERVAL_STYLE: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

thread_local! {
    static SESSION_DATESTYLE: RefCell<String> = RefCell::new("ISO, MDY".to_string());
}
mod blob;
mod interval;
mod interval_parse;
mod parse_zone;
mod posix;
mod session;
#[cfg(test)]
mod tests;
mod wall;
mod zone;
use self::blob::blob_wall_fast;
use self::blob::blob_zone_for;
use self::blob::footer_abbrev;
use self::blob::footer_offset;
use self::blob::is_leap_year;
use self::blob::mapped_instant_ns;
use self::blob::sampled_wall_candidates;
use self::blob::sampled_wall_to_utc;
use self::blob::tz_offset_at;
use self::blob::BlobZone;
use self::blob::DAY_NS;
use self::blob::WALL_PROBES;
pub use self::interval::add_interval_to_instant;
pub use self::interval::add_interval_to_time;
pub use self::interval::add_interval_to_wall;
pub use self::interval::age_interval;
pub use self::interval::apply_interval_typmod;
pub use self::interval::canonical_datestyle;
pub use self::interval::canonical_intervalstyle;
pub use self::interval::current_datestyle;
pub use self::interval::current_interval_style;
pub use self::interval::date_trunc_interval;
pub use self::interval::enter_datestyle;
pub use self::interval::enter_interval_style;
pub use self::interval::extract_interval_float;
pub use self::interval::extract_interval_int;
#[cfg(test)]
use self::interval::format_interval_iso8601;
pub use self::interval::format_interval_pg;
pub use self::interval::format_interval_pg_with;
pub use self::interval::format_interval_postgres;
#[cfg(test)]
use self::interval::format_interval_sql_standard;
#[cfg(test)]
use self::interval::format_interval_verbose;
pub use self::interval::format_offset;
pub use self::interval::interval_field_index;
pub use self::interval::justify_days;
pub use self::interval::justify_hours;
pub use self::interval::justify_interval;
pub use self::interval::justify_minutes;
pub use self::interval::set_current_datestyle;
pub use self::interval::set_current_interval_style;
pub use self::interval::zone_name_from_interval_text;
pub use self::interval::DatestyleGuard;
pub use self::interval::IntervalStyle;
pub use self::interval::IntervalStyleGuard;
pub use self::interval_parse::parse_interval_full;
pub use self::interval_parse::PgInterval;
pub use self::interval_parse::{interval_text_error, interval_text_overflows};
pub use self::parse_zone::canonical_zone_name;
pub use self::parse_zone::parse_zone;
pub use self::parse_zone::parse_zone_explicit;
pub use self::parse_zone::zone_error;
pub use self::posix::format_offset_abbrev;
use self::posix::parse_posix_abbrev;
use self::posix::parse_posix_offset;
use self::posix::parse_tz_rule;
use self::posix::tz_rule_epoch;
pub use self::session::current_zone;
pub use self::session::current_zone_name;
pub use self::session::enter_zone;
pub use self::session::enter_zone_value;
pub use self::session::set_current_zone;
pub use self::session::ZoneGuard;
pub use self::wall::add_months_days_wall;
pub use self::wall::date_trunc_in_zone;
use self::wall::days_in_month;
pub use self::wall::extract_from_instant;
use self::wall::named_wall_candidates;
use self::wall::named_wall_to_utc;
pub use self::wall::week_bucket_in_zone;
use self::zone::make_posix;
use self::zone::posix_display;
pub(crate) use self::zone::PosixSpec;
pub use self::zone::Zone;
