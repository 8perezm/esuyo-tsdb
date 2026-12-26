use super::*;

// ---------------------------------------------------------------------------
// Extracted clause data
// ---------------------------------------------------------------------------

/// `FILL(...)` mode of a `SAMPLE BY` clause.
#[derive(Debug, Clone, PartialEq)]
pub enum FillSpec {
    /// Empty buckets omitted (the default).
    None,
    /// Empty buckets emitted with NULL aggregates (counts are 0).
    Null,
    /// Empty buckets carry the previous bucket's aggregate values.
    Prev,
    /// Empty buckets linearly interpolate numeric aggregate values.
    Linear,
    /// Empty buckets carry this constant for non-count aggregates
    /// (counts are 0).
    Const(Value),
}

/// Calendar (variable-width) `SAMPLE BY` unit: `M` months, `y`
/// years, `w` ISO weeks. The count is the interval multiplier
/// (`2M`, `3y`, bare `M` = 1, ...).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SampleCalendar {
    Months(i64),
    Years(i64),
    Weeks(i64),
}

impl SampleCalendar {
    /// Months spanned by one bucket (weeks are not month-based).
    pub fn months(self) -> Option<i64> {
        match self {
            SampleCalendar::Months(n) => Some(n),
            SampleCalendar::Years(n) => n.checked_mul(12),
            SampleCalendar::Weeks(_) => None,
        }
    }
}

/// One extracted `SAMPLE BY` clause.
#[derive(Debug, Clone, PartialEq)]
pub struct SampleSpec {
    /// Bucket width in nanoseconds for fixed-width units; `0` when
    /// `calendar` is set (variable-width buckets have none).
    pub interval_ns: i64,
    /// Calendar unit (`1M`/`1y`/`1w`/bare forms), if any.
    pub calendar: Option<SampleCalendar>,
    /// Fill mode.
    pub fill: FillSpec,
    /// `true` for `ALIGN TO FIRST OBSERVATION`,
    /// `false` (default) for `ALIGN TO CALENDAR`.
    pub align_first: bool,
    /// IANA zone from `TIME ZONE '…'`: buckets align to that zone's
    /// local calendar (23/25-hour DST days are real buckets).
    pub zone: Option<String>,
    /// `ALIGN TO CALENDAR WITH OFFSET 'hh:mm'` shift in ns (0 = none).
    pub offset_ns: i64,
    /// `FROM '…'` wall timestamp in ns (naive reading; converted in
    /// the sample zone at plan/exec time). Anchors the bucket grid.
    pub from_wall_ns: Option<i64>,
    /// `TO '…'` wall timestamp in ns (exclusive grid end).
    pub to_wall_ns: Option<i64>,
}

/// One extracted `LATEST ON ... [PARTITION BY ...]` clause.
#[derive(Debug, Clone, PartialEq)]
pub struct LatestSpec {
    /// Timestamp column name (normalized like an unquoted identifier;
    /// quoted spellings preserved).
    pub ts_col: String,
    /// Partition (key) column names, possibly empty.
    pub partition_cols: Vec<String>,
}

/// One extracted `ASOF JOIN` / `LT JOIN` / `SPLICE JOIN` occurrence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AsofSpec {
    /// Tolerance in nanoseconds, when a `TOLERANCE` clause was given.
    pub tolerance_ns: Option<i64>,
    /// `true` for `LT JOIN` (strictly earlier match; `q.ts < t.ts`),
    /// `false` for `ASOF JOIN` (`q.ts <= t.ts`).
    pub strict: bool,
    /// Bare-column `ON (col[, col ...])` key list (issue #259): each
    /// name means the same-named left/right equality. Empty for the
    /// qualified-expression form. The planner expands these against
    /// the combined left/right schemas it resolves (one code path
    /// for ASOF, LT and SPLICE joins).
    pub bare_cols: Vec<String>,
    /// `true` for `SPLICE JOIN` (the full as-of join: rows from both
    /// sides, each paired with the latest preceding row of the other
    /// side).
    pub splice: bool,
}

/// One extracted `WINDOW JOIN` occurrence (design the window-join design notes).
#[derive(Debug, Clone, PartialEq)]
pub struct WindowJoinSpec {
    /// Window-start offset from the left time in ns (`None` = −∞).
    pub lo_offset_ns: Option<i64>,
    /// Window-end offset from the left time in ns (`None` = +∞).
    pub hi_offset_ns: Option<i64>,
    /// `true` = `WJ` (prevailing row included, the default);
    /// `false` = `WJ1` (window rows only).
    pub prevailing: bool,
    /// `TIME (<left>, <right>)` expression texts, when given.
    pub left_time_text: Option<String>,
    pub right_time_text: Option<String>,
}

/// The spec carried by one ASOF-shaped join after pre-parsing: either a
/// plain ASOF/LT tolerance spec or a WINDOW JOIN spec. Both share one
/// ordinal space per SELECT scope (textual order), because the planner
/// meets them interleaved as `JoinOperator::AsOf` nodes.
#[derive(Debug, Clone, PartialEq)]
pub enum AsOfOrWindowSpec {
    Asof(AsofSpec),
    Window(WindowJoinSpec),
}

/// One extracted `SEAL TABLE <t> [FOR DATE '<date>']` clause
/// (Phase 7a): seal partition(s) clustered by the table's
/// `CLUSTER BY` column.
#[derive(Debug, Clone, PartialEq)]
pub struct SealSpec {
    pub table: String,
    pub date: Option<crate::types::Date>,
}

/// One extracted `COMPRESS TABLE <t> [FOR DATE '<date>']` clause
/// (COMPRESSION design §6): compress closed partition(s) into
/// column-encoded generations. Mirrors [`SealSpec`].
#[derive(Debug, Clone, PartialEq)]
pub struct CompressSpec {
    pub table: String,
    pub date: Option<crate::types::Date>,
}

/// One extracted whole-statement `VACUUM` (DELETE design §9):
/// `VACUUM [FULL] [ANALYZE|(ANALYZE|VERBOSE|FULL)] [TABLE] t[, ...]
/// [FOR DATE '…']`. Empty `tables` = every table. Parsed only at
/// statement start. `full` selects PostgreSQL's `VACUUM FULL`
/// shape (ACCESS EXCLUSIVE relation lock, review N6); plain
/// `VACUUM` takes no such lock.
#[derive(Debug, Clone, PartialEq)]
pub struct VacuumSpec {
    pub tables: Vec<String>,
    pub date: Option<crate::types::Date>,
    pub full: bool,
}

/// `CREATE MATERIALIZED VIEW` details the sqlparser AST cannot
/// carry: the trailing `WITH [NO] DATA` clause (stripped before
/// parsing), the `AUTO_REFRESH` storage parameter, and the
/// defining query's ORIGINAL SQL text (the pre-parser strips
/// `SAMPLE BY` from the text handed to sqlparser, so the AST
/// rendering would lose the bucket clause every refresh needs).
#[derive(Debug, Clone, PartialEq)]
pub struct MatViewCreateSpec {
    /// Defining query, original SQL text (without the trailing
    /// `WITH [NO] DATA` / `WITH (AUTO_REFRESH…)` clauses).
    pub query_sql: String,
    /// `false` for `WITH NO DATA` (create unpopulated).
    pub with_data: bool,
    /// `WITH (AUTO_REFRESH = '<interval>')` in seconds.
    pub auto_refresh_secs: Option<u64>,
}

/// One extracted whole-statement `BACKUP TO '<dir>'` (online backup):
/// `BACKUP TO '<dest>' [INCREMENTAL FROM '<parent>'] [RATE LIMIT <mb/s>]`.
/// Parsed only at statement start; the statement text is replaced by
/// a dummy `SELECT 1` for the sqlparser pass, exactly like VACUUM.
#[derive(Debug, Clone, PartialEq)]
pub struct BackupSpec {
    /// Server-side destination directory.
    pub dest: String,
    /// Previous backup directory for an incremental backup.
    pub incremental_from: Option<String>,
    /// Copy-rate ceiling in MiB/s (0 = unlimited).
    pub rate_limit_mb_s: u64,
    /// Ship a backup of a corrupt source, marked `source_corrupt`,
    /// instead of refusing it (`ALLOW CORRUPT`).
    pub allow_corrupt: bool,
}

/// One whole-statement custom `ALTER TABLE` extension form
/// (design §4.2, task B3), extracted by [`preparse`] exactly like
/// `SEAL TABLE`: the statement text is replaced by a dummy
/// `SELECT 1` for the sqlparser pass and dispatch happens in
/// `plan_parsed`/`execute_parsed` via `TsExtras::alter`.
///
/// Recognised shapes (table name may be schema-qualified; the last
/// part wins, as everywhere else):
/// * `ALTER TABLE t COPY COLUMN <src> TO <dst>`
/// * `ALTER TABLE t REORDER COLUMNS (<col>[, <col>]*)`
/// * `ALTER TABLE t REPAIR PARTITIONS`
/// * `ALTER TABLE t SET|DROP SORTED|GROUPED|CLUSTERED <col>`
#[derive(Debug, Clone, PartialEq)]
pub struct AlterSpec {
    pub table: String,
    pub action: AlterSpecAction,
}

/// The action of an extracted custom ALTER form.
#[derive(Debug, Clone, PartialEq)]
pub enum AlterSpecAction {
    CopyColumn { src: String, dst: String },
    ReorderColumns { cols: Vec<String> },
    RepairPartitions,
    SetSorted { column: String, on: bool },
    SetGrouped { column: String, on: bool },
    SetClustered { column: String, on: bool },
}

/// All clauses extracted from one statement, keyed by SELECT scope
/// id (assigned in textual `SELECT`-token order, starting at 0).
/// ASOF specs are keyed by `(scope id, join ordinal within that
/// scope's FROM clause, textual order)`.
#[derive(Debug, Default, Clone)]
pub struct TsExtras {
    pub samples: HashMap<usize, SampleSpec>,
    pub latests: HashMap<usize, LatestSpec>,
    pub asofs: HashMap<(usize, usize), AsofSpec>,
    /// `WINDOW JOIN` specs, keyed like `asofs` in the same ordinal space.
    pub window_joins: HashMap<(usize, usize), WindowJoinSpec>,
    /// `CLUSTER BY (<col>)` from a `CREATE TABLE` (Phase 7a).
    pub cluster_by: Option<String>,
    /// `SEAL TABLE …` statement (Phase 7a); the statement text is
    /// replaced by a dummy `SELECT 1` for the sqlparser pass.
    pub seal: Option<SealSpec>,
    /// `COMPRESS TABLE …` statement (COMPRESSION §6); likewise
    /// replaced by a dummy `SELECT 1`.
    pub compress: Option<CompressSpec>,
    /// `VACUUM …` whole statement (DELETE design §9); likewise
    /// replaced by a dummy `SELECT 1`. Statement-start only.
    pub vacuum: Option<VacuumSpec>,
    /// `BACKUP TO '<dir>' …` whole statement (online backup); likewise
    /// replaced by a dummy `SELECT 1`. Statement-start only.
    pub backup: Option<BackupSpec>,
    /// Whole-statement custom `ALTER TABLE …` extension (design
    /// §4.2, task B3); likewise replaced by a dummy `SELECT 1`.
    pub alter: Option<AlterSpec>,
    /// `USING <expr>` texts stripped from
    /// `ALTER TABLE ... ALTER COLUMN ... TYPE <t> USING <expr>`
    /// (design §4.4), in textual order: sqlparser's `GenericDialect`
    /// does not parse that clause, so the pre-parser removes it and
    /// the planner re-parses each expression (task B3).
    pub alter_usings: Vec<String>,
    /// `INSERT INTO t [[AS] alias] …` target alias, stripped from
    /// the text by the pre-parser (GenericDialect does not parse
    /// insert table aliases) and consumed by INSERT planning as the
    /// qualifier for target references (DO UPDATE / RETURNING).
    pub insert_alias: Option<String>,
    /// `CREATE MATERIALIZED VIEW` spec (see [`MatViewCreateSpec`]);
    /// consumed by CREATE VIEW planning.
    pub matview_create: Option<MatViewCreateSpec>,
}

/// Result of [`preparse`]: rewritten SQL plus extracted clauses.
pub struct Preparsed {
    pub sql: String,
    pub extras: TsExtras,
}
