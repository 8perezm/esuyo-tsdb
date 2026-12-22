//! Pre-parser for time-series SQL extensions (SAMPLE BY, LATEST ON, ASOF-style joins) that
//! `sqlparser` cannot parse:
//!
//! * `SAMPLE BY <interval> [FILL(...)] [ALIGN TO CALENDAR|FIRST OBSERVATION]`
//! * `LATEST ON <ts> [PARTITION BY <col>[, ...]]`
//! * `ASOF JOIN` / `LT JOIN` / `SPLICE JOIN ... [ON (...)]
//!   [TOLERANCE <interval>]`
//! * `WINDOW JOIN ... [ON (...)] [TIME (l, r)] RANGE BETWEEN <bound>
//!   AND <bound> [WJ | WJ1]` (see the WINDOW-JOIN design notes)
//!
//! The SQL text is lexed respectfully — string literals (`''` escapes),
//! quoted identifiers (`""` escapes), `--` line comments and `/* */`
//! block comments are never mistaken for keywords, and parentheses
//! depth plus `SELECT` scopes are tracked so clauses are found per
//! SELECT scope (including inside subqueries, CTE bodies and derived
//! tables). Extracted clauses are removed from the text handed to
//! `sqlparser` (ASOF/LT joins are rewritten to the
//! `ASOF JOIN ... MATCH_CONDITION (...)` form sqlparser understands)
//! and carried to the planner in a [`TsCursor`], keyed by SELECT
//! scope (scope ids assigned in textual `SELECT`-token order; the
//! planner maps AST `Select` nodes to the same ids by preorder
//! traversal), so clause consumption does not depend on the order in
//! which the planner happens to visit subqueries. Unknown or
//! misplaced uses yield a clear
//! [`crate::Error::Unsupported`]/parse error — never a panic (the lexer
//! is total over arbitrary byte strings, including truncations).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::error::{Error, Result};

use super::value::{days_from_civil, parse_timestamp_ns, split_ns_pub, Value, NS_PER_DAY};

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

/// Cursor over extracted clauses shared with the planner (via
/// `PlanCtx`). Clauses are consumed by SELECT scope: the planner maps
/// each AST `Select` node to its pre-parser scope id (preorder
/// traversal assigns the same ids) and enters that scope while
/// planning it. Anything left over after planning means a clause
/// appeared where the planner never looks (misplaced) and is reported
/// as an error by [`Self::finish`].
pub struct TsCursor {
    samples: HashMap<usize, SampleSpec>,
    latests: HashMap<usize, LatestSpec>,
    asofs: HashMap<(usize, usize), AsofSpec>,
    window_joins: HashMap<(usize, usize), WindowJoinSpec>,
    cluster_by: Option<String>,
    alter_usings: Vec<String>,
    insert_alias: Option<String>,
    matview_create: Option<MatViewCreateSpec>,
    scope_map: HashMap<usize, usize>,
    current_scope: Option<usize>,
    asof_next: HashMap<usize, usize>,
}

impl TsCursor {
    pub fn new(extras: TsExtras) -> Self {
        TsCursor {
            samples: extras.samples,
            latests: extras.latests,
            asofs: extras.asofs,
            window_joins: extras.window_joins,
            cluster_by: extras.cluster_by,
            alter_usings: extras.alter_usings,
            insert_alias: extras.insert_alias,
            matview_create: extras.matview_create,
            scope_map: HashMap::new(),
            current_scope: None,
            asof_next: HashMap::new(),
        }
    }

    pub fn empty() -> Self {
        Self::new(TsExtras::default())
    }

    /// Install the AST-pointer -> scope-id map (built by the planner
    /// via preorder traversal of the parsed statement).
    pub fn set_scope_map(&mut self, map: HashMap<usize, usize>) {
        self.scope_map = map;
    }

    /// Scope id for an AST `Select` node address, if mapped.
    pub fn scope_for_select(&self, ptr: usize) -> Option<usize> {
        self.scope_map.get(&ptr).copied()
    }

    /// Enter `scope`, returning the previous current scope.
    pub fn enter_scope(&mut self, scope: Option<usize>) -> Option<usize> {
        std::mem::replace(&mut self.current_scope, scope)
    }

    /// Restore the scope saved by [`Self::enter_scope`].
    pub fn exit_scope(&mut self, prev: Option<usize>) {
        self.current_scope = prev;
    }

    pub fn pop_sample(&mut self) -> Option<SampleSpec> {
        let scope = self.current_scope?;
        self.samples.remove(&scope)
    }

    pub fn pop_latest(&mut self) -> Option<LatestSpec> {
        let scope = self.current_scope?;
        self.latests.remove(&scope)
    }

    /// Take the `CLUSTER BY (<col>)` clause, if any (consumed by
    /// `CREATE TABLE` planning).
    pub fn pop_cluster_by(&mut self) -> Option<String> {
        self.cluster_by.take()
    }

    /// Take the `INSERT INTO t [[AS] alias]` target alias (consumed
    /// by INSERT planning; `None` for statements without one).
    pub fn pop_insert_alias(&mut self) -> Option<String> {
        self.insert_alias.take()
    }

    /// Take the `CREATE MATERIALIZED VIEW` spec (consumed by
    /// CREATE VIEW planning when the view is materialized).
    pub fn pop_matview_create(&mut self) -> Option<MatViewCreateSpec> {
        self.matview_create.take()
    }

    /// Drop leftover per-SELECT specs (SAMPLE BY / LATEST ON /
    /// ASOF / WINDOW JOIN) extracted from a defining query that
    /// the planner re-plans from its original text with a fresh
    /// cursor instead of consuming this statement's specs
    /// (`CREATE MATERIALIZED VIEW … AS <query>`). The fresh
    /// re-plan validates/consumes them; leftovers here would
    /// otherwise trip [`Self::finish`] as "misplaced".
    pub fn discard_query_specs(&mut self) {
        self.samples.clear();
        self.latests.clear();
        self.asofs.clear();
        self.window_joins.clear();
    }

    /// Take the next stripped `ALTER ... TYPE ... USING` expression
    /// text, in textual order (consumed by ALTER planning).
    pub fn pop_alter_using(&mut self) -> Option<String> {
        if self.alter_usings.is_empty() {
            None
        } else {
            Some(self.alter_usings.remove(0))
        }
    }

    /// Take the spec for the next ASOF-shaped join in this scope, in
    /// textual order. ASOF/LT and WINDOW JOIN specs share the ordinal
    /// space (both reach the planner as `JoinOperator::AsOf`), so the
    /// planner calls this once per such join and learns which kind it
    /// is. `None` = a natively written `ASOF JOIN … MATCH_CONDITION`
    /// with no pre-parser spec.
    pub fn pop_asof_or_window(&mut self) -> Option<AsOfOrWindowSpec> {
        let scope = self.current_scope?;
        let ord_entry = self.asof_next.entry(scope).or_insert(0);
        let ord = *ord_entry;
        *ord_entry = ord + 1;
        if let Some(w) = self.window_joins.remove(&(scope, ord)) {
            Some(AsOfOrWindowSpec::Window(w))
        } else {
            self.asofs.remove(&(scope, ord)).map(AsOfOrWindowSpec::Asof)
        }
    }

    /// Error if any extracted clause was never consumed by the planner.
    pub fn finish(&self) -> Result<()> {
        if let Some(s) = self.samples.values().next() {
            let what = match s.calendar {
                Some(c) => format!("calendar {c:?}"),
                None => format!("interval {} ns", s.interval_ns),
            };
            return Err(Error::Unsupported(format!(
                "misplaced SAMPLE BY clause ({what}) with no enclosing SELECT to apply it to"
            )));
        }
        if let Some(l) = self.latests.values().next() {
            return Err(Error::Unsupported(format!(
                "misplaced LATEST ON clause (timestamp column {:?}) with no enclosing SELECT to apply it to",
                l.ts_col
            )));
        }
        if !self.asofs.is_empty() {
            return Err(Error::Unsupported(
                "misplaced ASOF JOIN clause with no enclosing FROM to apply it to".to_string(),
            ));
        }
        if !self.window_joins.is_empty() {
            return Err(Error::Unsupported(
                "misplaced WINDOW JOIN clause with no enclosing FROM to apply it to".to_string(),
            ));
        }
        if let Some(col) = &self.cluster_by {
            return Err(Error::Unsupported(format!(
                "misplaced CLUSTER BY ({col}) clause with no CREATE TABLE to apply it to"
            )));
        }
        if !self.alter_usings.is_empty() {
            return Err(Error::Unsupported(
                "misplaced ALTER ... TYPE ... USING expression with no ALTER COLUMN to apply it to"
                    .to_string(),
            ));
        }
        if self.matview_create.is_some() {
            return Err(Error::Unsupported(
                "misplaced CREATE MATERIALIZED VIEW options with no CREATE MATERIALIZED VIEW to apply them to"
                    .to_string(),
            ));
        }
        Ok(())
    }
}

/// Shared cursor handle threaded through `PlanCtx`.
pub type SharedTsCursor = Arc<Mutex<TsCursor>>;

pub fn lock_cursor(cursor: &SharedTsCursor) -> std::sync::MutexGuard<'_, TsCursor> {
    match cursor.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

// ---------------------------------------------------------------------------
// Lexer (total: never panics, never fails)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokKind {
    Word,
    /// Integer/decimal literal with no following letters.
    Number,
    /// Digits immediately followed by letters, e.g. `500ms`, `1m`.
    Interval,
    Str,
    QIdent,
    Sym(u8),
    Other,
}

#[derive(Debug, Clone, Copy)]
struct Tok {
    kind: TokKind,
    start: usize,
    end: usize,
}

fn is_word_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

fn is_word_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

fn lex(input: &str) -> Vec<Tok> {
    let bytes = input.as_bytes();
    let mut toks = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        // Whitespace.
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment.
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment.
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i < bytes.len() && !(bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/')) {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        // String literal ('...' with '' escape).
        if b == b'\'' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            toks.push(Tok {
                kind: TokKind::Str,
                start,
                end: i,
            });
            continue;
        }
        // Dollar-quoted string ($tag$...$tag$): one opaque Str token,
        // so its body is never mistaken for SQL keywords/operators
        // (issue #275). A tag is empty or starts with a letter/`_`
        // (so `$1` parameters are not mistaken for dollar quotes).
        if b == b'$' {
            let mut j = i + 1;
            let tag_ok_start = bytes
                .get(j)
                .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_');
            if bytes.get(j) != Some(&b'$') && tag_ok_start {
                while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                    j += 1;
                }
            }
            if bytes.get(j) == Some(&b'$') {
                let tag = &input[i..=j];
                let body_start = j + 1;
                let mut end = bytes.len();
                let mut k = body_start;
                while k + tag.len() <= bytes.len() {
                    if &bytes[k..k + tag.len()] == tag.as_bytes() {
                        end = k + tag.len();
                        break;
                    }
                    k += 1;
                }
                toks.push(Tok {
                    kind: TokKind::Str,
                    start: i,
                    end,
                });
                i = end;
                continue;
            }
        }
        // Quoted identifiers ("..." / `...` with doubled-quote escape).
        if b == b'"' || b == b'`' {
            let quote = b;
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if bytes.get(i + 1) == Some(&quote) {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            toks.push(Tok {
                kind: TokKind::QIdent,
                start,
                end: i,
            });
            continue;
        }
        // Word / keyword.
        if is_word_start(b) {
            let start = i;
            while i < bytes.len() && is_word_char(bytes[i]) {
                i += 1;
            }
            toks.push(Tok {
                kind: TokKind::Word,
                start,
                end: i,
            });
            continue;
        }
        // Number (possibly an interval like `500ms`).
        if b.is_ascii_digit() {
            let start = i;
            let mut saw_dot = false;
            let mut saw_exp = false;
            while i < bytes.len() {
                let c = bytes[i];
                if c.is_ascii_digit() {
                    i += 1;
                } else if c == b'.'
                    && !saw_dot
                    && !saw_exp
                    && bytes.get(i + 1).is_some_and(|n| n.is_ascii_digit())
                {
                    saw_dot = true;
                    i += 1;
                } else if (c == b'e' || c == b'E')
                    && !saw_exp
                    && bytes
                        .get(i + 1)
                        .is_some_and(|n| n.is_ascii_digit() || *n == b'+' || *n == b'-')
                {
                    saw_exp = true;
                    i += 1;
                    if bytes.get(i) == Some(&b'+') || bytes.get(i) == Some(&b'-') {
                        i += 1;
                    }
                } else {
                    break;
                }
            }
            if !saw_dot && !saw_exp && i < bytes.len() && is_word_start(bytes[i]) {
                while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
                    i += 1;
                }
                toks.push(Tok {
                    kind: TokKind::Interval,
                    start,
                    end: i,
                });
            } else {
                toks.push(Tok {
                    kind: TokKind::Number,
                    start,
                    end: i,
                });
            }
            continue;
        }
        // Punctuation / anything else: single-byte symbol token.
        let kind = if b.is_ascii_punctuation() {
            TokKind::Sym(b)
        } else {
            TokKind::Other
        };
        toks.push(Tok {
            kind,
            start: i,
            end: i + 1,
        });
        i += 1;
    }
    toks
}

fn tok_text<'a>(input: &'a str, tok: &Tok) -> &'a str {
    input.get(tok.start..tok.end).unwrap_or("")
}

fn is_word(input: &str, tok: Option<&Tok>, kw: &str) -> bool {
    match tok {
        Some(t) if t.kind == TokKind::Word => tok_text(input, t).eq_ignore_ascii_case(kw),
        _ => false,
    }
}

fn is_sym(tok: Option<&Tok>, c: u8) -> bool {
    matches!(tok, Some(t) if t.kind == TokKind::Sym(c))
}

/// Unquoted identifier text (lowercased) or quoted identifier inner
/// text (with doubled quotes unescaped), for clause column names.
fn ident_name(input: &str, tok: &Tok) -> Option<String> {
    match tok.kind {
        TokKind::Word => Some(tok_text(input, tok).to_ascii_lowercase()),
        TokKind::QIdent => {
            let text = tok_text(input, tok);
            let inner = text
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .or_else(|| text.strip_prefix('`').and_then(|s| s.strip_suffix('`')))
                .unwrap_or(text);
            let quote = if text.starts_with('`') { '`' } else { '"' };
            let mut out = String::with_capacity(inner.len());
            let mut chars = inner.chars().peekable();
            while let Some(ch) = chars.next() {
                if ch == quote && chars.peek() == Some(&quote) {
                    chars.next();
                }
                out.push(ch);
            }
            Some(out)
        }
        _ => None,
    }
}

/// Nanoseconds for a unit suffix, if supported.
fn unit_ns(unit: &str) -> Option<i64> {
    // A bare uppercase `M` is a MONTH in the reference dialect
    // (`SAMPLE BY 1M`), not a minute: calendar months have no fixed
    // nanosecond width, so refuse it instead of silently bucketing by
    // minute (sql-gap-219). Lowercase `m` stays minute.
    if unit == "M" {
        return None;
    }
    let u = unit.to_ascii_lowercase();
    Some(match u.as_str() {
        "us" => 1_000i64,
        "ms" => 1_000_000i64,
        "s" => 1_000_000_000i64,
        "m" => 60 * 1_000_000_000i64,
        "h" => 3_600 * 1_000_000_000i64,
        "d" => 86_400 * 1_000_000_000i64,
        "w" => 604_800 * 1_000_000_000i64,
        _ => return None,
    })
}

/// Parse one interval token's text (`<digits><unit>`).
fn parse_interval_token(text: &str) -> std::result::Result<i64, String> {
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (digits, unit) = text.split_at(split);
    if digits.is_empty() || unit.is_empty() {
        return Err(format!("invalid interval {text:?} (expected <n><unit>)"));
    }
    let n: i64 = digits
        .parse()
        .map_err(|_| format!("invalid interval {text:?} (expected <n><unit>)"))?;
    let mult = unit_ns(unit).ok_or_else(|| {
        format!("unsupported interval unit in {text:?} (supported: us, ms, s, m, h, d, w)")
    })?;
    n.checked_mul(mult)
        .ok_or_else(|| format!("interval {text:?} is too large"))
}

/// Parse an interval starting at token `i` (one or more compound parts
/// like `1m`, `500ms`, `1 m`, or `1m30s`). Returns `(ns, next_index)`.
fn parse_interval(
    input: &str,
    toks: &[Tok],
    mut i: usize,
) -> std::result::Result<(i64, usize), Error> {
    let mut total: i64 = 0;
    let mut parts = 0usize;
    loop {
        let tok = toks.get(i).copied();
        match tok {
            Some(t) if t.kind == TokKind::Interval => {
                let text = tok_text(input, &t);
                let ns = parse_interval_token(text).map_err(Error::Parse)?;
                total = total
                    .checked_add(ns)
                    .ok_or_else(|| Error::Parse("interval is too large".to_string()))?;
                parts += 1;
                i += 1;
            }
            Some(t) if t.kind == TokKind::Number => {
                // Spaced form `<n> <unit>`.
                let unit_tok = toks.get(i + 1).copied();
                let is_unit = matches!(unit_tok, Some(u) if u.kind == TokKind::Word)
                    && unit_tok.is_some_and(|u| unit_ns(tok_text(input, &u)).is_some());
                if !is_unit {
                    break;
                }
                let text = tok_text(input, &t);
                let n: i64 = text
                    .parse()
                    .map_err(|_| Error::Parse(format!("invalid interval count {text:?}")))?;
                let unit = tok_text(input, &unit_tok.expect("unit token"));
                let mult = unit_ns(unit)
                    .ok_or_else(|| Error::Parse(format!("unsupported interval unit {unit:?}")))?;
                total = total
                    .checked_add(
                        n.checked_mul(mult)
                            .ok_or_else(|| Error::Parse("interval is too large".to_string()))?,
                    )
                    .ok_or_else(|| Error::Parse("interval is too large".to_string()))?;
                parts += 1;
                i += 2;
            }
            _ => break,
        }
    }
    if parts == 0 {
        return Err(Error::Parse(
            "expected a time interval like 1m, 500ms, 10s (supported units: us, ms, s, m, h, d, w)"
                .to_string(),
        ));
    }
    Ok((total, i))
}

/// Parse an `ALIGN TO CALENDAR WITH OFFSET` string: `[+-]HH:MM[:SS]`
/// with exactly two digits per field and hour at most 23 (the
/// reference dialect's `invalid offset` shape).
fn parse_offset_ns(text: &str) -> std::result::Result<i64, Error> {
    let err = || Error::Parse(format!("invalid offset: {text:?} (expected 'hh:mm')"));
    let (sign, rest) = match text.strip_prefix('-') {
        Some(r) => (-1i64, r),
        None => (1i64, text.strip_prefix('+').unwrap_or(text)),
    };
    let parts: Vec<&str> = rest.split(':').collect();
    if parts.len() != 2 && parts.len() != 3 {
        return Err(err());
    }
    let mut fields = [0i64; 3];
    for (k, p) in parts.iter().enumerate() {
        if p.len() != 2 || !p.bytes().all(|b| b.is_ascii_digit()) {
            return Err(err());
        }
        fields[k] = p.parse().map_err(|_| err())?;
    }
    if fields[0] > 23 || fields[1] > 59 || fields[2] > 59 {
        return Err(err());
    }
    Ok(sign * (fields[0] * 3600 + fields[1] * 60 + fields[2]) * 1_000_000_000)
}

/// Parse the `SAMPLE BY` interval starting at token `i`: a bare
/// one-letter unit (`h`, `d`, `M`, `y`, `w`, ...), a single calendar
/// unit (`2M`, `3y`, `2w`), or the general fixed-width interval
/// (`30m`, `1m30s`, spaced `1 h`). Returns
/// `(interval_ns, calendar, next_index)`; `interval_ns` is 0 for
/// calendar units. Spaced calendar units (`1 M`) are refused, as in
/// the reference dialect.
fn parse_sample_interval(
    input: &str,
    toks: &[Tok],
    i: usize,
) -> std::result::Result<(i64, Option<SampleCalendar>, usize), Error> {
    let tok = toks.get(i).copied();
    // Bare one-letter unit: `SAMPLE BY h` / `SAMPLE BY M` / ...
    if let Some(t) = tok {
        if t.kind == TokKind::Word {
            let text = tok_text(input, &t);
            let cal = match text {
                "M" => Some(SampleCalendar::Months(1)),
                "y" => Some(SampleCalendar::Years(1)),
                "w" => Some(SampleCalendar::Weeks(1)),
                _ => None,
            };
            let fixed = match text {
                "s" => Some(1_000_000_000i64),
                "m" => Some(60 * 1_000_000_000),
                "h" => Some(3_600 * 1_000_000_000),
                "d" => Some(86_400 * 1_000_000_000),
                _ => None,
            };
            if cal.is_some() || fixed.is_some() {
                return Ok((fixed.unwrap_or(0), cal, i + 1));
            }
            // Other words (incl. bare `ms`/`us`/`H`) fall through to
            // the fixed parser, which refuses them.
        }
    }
    // Single calendar-unit interval token: `2M`, `3y`, `2w`.
    if let Some(t) = tok {
        if t.kind == TokKind::Interval {
            let text = tok_text(input, &t);
            let split = text
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(text.len());
            let (digits, unit) = text.split_at(split);
            let cal = match unit {
                "M" => digits.parse::<i64>().ok().map(SampleCalendar::Months),
                "y" => digits.parse::<i64>().ok().map(SampleCalendar::Years),
                "w" => digits.parse::<i64>().ok().map(SampleCalendar::Weeks),
                _ => None,
            };
            if let Some(c) = cal {
                // A calendar unit cannot be compounded.
                let next = toks.get(i + 1).copied();
                let compounded = match next {
                    Some(nt) if nt.kind == TokKind::Interval => true,
                    Some(nt) if nt.kind == TokKind::Number => {
                        matches!(toks.get(i + 2).map(|u| u.kind), Some(TokKind::Word))
                    }
                    _ => false,
                };
                if compounded {
                    return Err(Error::Parse(
                        "calendar SAMPLE BY interval must be a single unit (e.g. 1M, 2y, 1w)"
                            .to_string(),
                    ));
                }
                return Ok((0, Some(c), i + 1));
            }
            if unit.bytes().any(|b| b.is_ascii_uppercase()) {
                return Err(Error::Parse(format!(
                    "unsupported interval unit in {text:?} (supported: us, ms, s, m, h, d, w, M, y)"
                )));
            }
        }
        // Spaced calendar unit (`1 M`): refused like the reference.
        if t.kind == TokKind::Number {
            if let Some(u) = toks.get(i + 1).copied() {
                if u.kind == TokKind::Word {
                    let unit = tok_text(input, &u);
                    if matches!(unit, "M" | "y" | "w") {
                        let text = tok_text(input, &t);
                        return Err(Error::Parse(format!(
                            "unsupported SAMPLE BY interval {text:?} {unit:?} (calendar units are written compactly, e.g. 1M, 1y, 1w)"
                        )));
                    }
                }
            }
        }
    }
    let (ns, next) = parse_interval(input, toks, i)?;
    Ok((ns, None, next))
}

/// Parse a `FROM '…' TO '…'` timestamp string at token `i` (an
/// optional `TIMESTAMP` keyword may precede the string). Returns
/// the naive wall-ns reading and the next token index.
fn parse_sample_timestamp(
    input: &str,
    toks: &[Tok],
    mut i: usize,
    what: &str,
) -> std::result::Result<(i64, usize), Error> {
    if is_word(input, toks.get(i), "TIMESTAMP") {
        i += 1;
    }
    let tok = toks
        .get(i)
        .copied()
        .ok_or_else(|| Error::Parse(format!("SAMPLE BY {what} requires a timestamp string")))?;
    if tok.kind != TokKind::Str {
        return Err(Error::Parse(format!(
            "SAMPLE BY {what} requires a quoted timestamp string"
        )));
    }
    let text = unquote_string_token(tok_text(input, &tok));
    let ns = crate::sql::value::parse_timestamp_ns(&text)
        .map_err(|e| Error::Parse(format!("invalid SAMPLE BY {what} timestamp {text:?}: {e}")))?;
    Ok((ns, i + 1))
}

/// Index just past the balanced `(...)` group starting at token `i`
/// (which must be `(`), or `toks.len()` when unbalanced.
fn skip_balanced(toks: &[Tok], mut i: usize) -> usize {
    let mut depth = 0i32;
    while i < toks.len() {
        match toks[i].kind {
            TokKind::Sym(b'(') => depth += 1,
            TokKind::Sym(b')') => {
                depth -= 1;
                i += 1;
                if depth <= 0 {
                    return i;
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    i
}

/// Keywords that end a table factor / join relation.
fn is_relation_stop_word(word_upper: &str) -> bool {
    matches!(
        word_upper,
        "ON" | "MATCH_CONDITION"
            | "TOLERANCE"
            | "WHERE"
            | "GROUP"
            | "ORDER"
            | "LIMIT"
            | "HAVING"
            | "WINDOW"
            | "UNION"
            | "EXCEPT"
            | "INTERSECT"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "CROSS"
            | "NATURAL"
            | "ASOF"
            | "SPLICE"
            | "RANGE"
            | "TIME"
            | "WJ"
            | "WJ1"
            | "PREVAILING"
            | "LT"
            | "SEMI"
            | "ANTI"
            | "LATERAL"
    )
}

struct Edit {
    start: usize,
    end: usize,
    replacement: String,
}

/// Find the end (token index, exclusive) of the relation factor
/// starting at token `i` (just after `JOIN`).
fn relation_end(input: &str, toks: &[Tok], i: usize) -> usize {
    let mut j = i;
    match toks.get(j) {
        Some(t) if t.kind == TokKind::Sym(b'(') => {
            j = skip_balanced(toks, j);
        }
        Some(t) if t.kind == TokKind::Word || t.kind == TokKind::QIdent => {
            j += 1;
            while is_sym(toks.get(j), b'.')
                && matches!(
                    toks.get(j + 1).map(|t| t.kind),
                    Some(TokKind::Word) | Some(TokKind::QIdent)
                )
            {
                j += 2;
            }
        }
        _ => return j,
    }
    // Optional alias: [AS] name [(cols)].
    if is_word(input, toks.get(j), "AS") {
        j += 1;
        if matches!(
            toks.get(j).map(|t| t.kind),
            Some(TokKind::Word) | Some(TokKind::QIdent)
        ) {
            j += 1;
        }
    } else if let Some(t) = toks.get(j) {
        if t.kind == TokKind::QIdent {
            j += 1;
        } else if t.kind == TokKind::Word {
            let upper = tok_text(input, t).to_ascii_uppercase();
            if !is_relation_stop_word(&upper) {
                j += 1;
            }
        }
    }
    if is_sym(toks.get(j), b'(')
        && !matches!(toks.get(j - 1).map(|t| t.kind), Some(TokKind::Word) if is_relation_stop_word(&tok_text(input, &toks[j-1]).to_ascii_uppercase()))
    {
        // Column-alias list `alias(a, b)` — only when directly after an
        // alias we just consumed (a following `(` here after a bare
        // table name would be a table function; sqlparser will reject
        // that shape anyway, and consuming it is harmless).
        j = skip_balanced(toks, j);
    }
    j
}

struct AsofScan {
    /// Byte position to insert MATCH_CONDITION at.
    insert_at: usize,
    /// Condition text (inside of ON parens, or the raw ON expression).
    cond: String,
    /// Span of the ON clause to delete (tokens ON..end), if any.
    on_span: Option<(usize, usize)>,
    /// Span of the TOLERANCE clause to delete (tokens), if any.
    tol_span: Option<(usize, usize)>,
    tolerance_ns: Option<i64>,
    native: bool,
    /// Bare-column key list from `ON (col[, col ...])` (issue #259),
    /// when the ON group was exactly that shape.
    bare_cols: Vec<String>,
}

/// If tokens `[from, to)` are exactly a bare column list
/// `col[, col ...]` (single identifiers only — no qualifiers,
/// operators or literals), return the normalized column names.
/// `TRUE`/`FALSE` are excluded so a boolean-constant ON keeps its
/// ordinary meaning.
fn bare_col_list(input: &str, toks: &[Tok], from: usize, to: usize) -> Option<Vec<String>> {
    if from >= to || to > toks.len() {
        return None;
    }
    let mut cols = Vec::new();
    let mut expect_ident = true;
    for t in &toks[from..to] {
        if expect_ident {
            match t.kind {
                TokKind::Word => {
                    let raw = tok_text(input, t);
                    if raw.eq_ignore_ascii_case("TRUE") || raw.eq_ignore_ascii_case("FALSE") {
                        return None;
                    }
                    cols.push(raw.to_ascii_lowercase());
                }
                TokKind::QIdent => cols.push(ident_name(input, t)?),
                _ => return None,
            }
            expect_ident = false;
        } else if t.kind == TokKind::Sym(b',') {
            expect_ident = true;
        } else {
            return None;
        }
    }
    if expect_ident {
        return None;
    }
    Some(cols)
}

/// Analyze the tokens after an `ASOF JOIN`/`LT JOIN` (starting just
/// after the JOIN keyword) without consuming them.
fn scan_asof(
    input: &str,
    toks: &[Tok],
    join_kw_idx: usize,
) -> std::result::Result<AsofScan, Error> {
    let rel_end = relation_end(input, toks, join_kw_idx + 1);
    let insert_at = toks
        .get(rel_end.saturating_sub(1))
        .map(|t| t.end)
        .unwrap_or_else(|| input.len());
    let mut j = rel_end;
    let mut depth = 0i32;
    let mut on_span: Option<(usize, usize)> = None;
    let mut tol_span: Option<(usize, usize)> = None;
    let mut cond: Option<String> = None;
    let mut tolerance_ns: Option<i64> = None;
    let mut native = false;
    let mut bare_cols: Vec<String> = Vec::new();
    while j < toks.len() {
        let t = toks[j];
        match t.kind {
            TokKind::Sym(b'(') => depth += 1,
            TokKind::Sym(b')') => {
                if depth == 0 {
                    break;
                }
                depth -= 1;
            }
            TokKind::Sym(b';') => {
                if depth == 0 {
                    break;
                }
            }
            TokKind::Sym(b',') => {
                if depth == 0 {
                    break;
                }
            }
            TokKind::Word if depth == 0 => {
                let upper = tok_text(input, &t).to_ascii_uppercase();
                match upper.as_str() {
                    "MATCH_CONDITION" => {
                        native = true;
                        break;
                    }
                    "USING" | "NATURAL" => {
                        return Err(Error::Unsupported(
                            "ASOF JOIN / LT JOIN / SPLICE JOIN do not support \
                             USING/NATURAL (use ON (<left key> = <right key>, ...))"
                                .to_string(),
                        ));
                    }
                    "ON" => {
                        if on_span.is_none() {
                            let on_start = j;
                            j += 1;
                            if is_sym(toks.get(j), b'(') {
                                let group_end = skip_balanced(toks, j);
                                let open = toks[j];
                                let close_idx = group_end.saturating_sub(1);
                                let close_start =
                                    toks.get(close_idx).map(|x| x.start).unwrap_or(input.len());
                                let inner = input
                                    .get(open.end..close_start)
                                    .unwrap_or("")
                                    .trim()
                                    .to_string();
                                // Bare-column form `ON (col[, col ...])`
                                // (issue #259): carried to the planner,
                                // which expands each name to the
                                // same-named left/right equality. The
                                // MATCH_CONDITION placeholder is TRUE.
                                if let Some(cols) = bare_col_list(input, toks, j + 1, close_idx) {
                                    bare_cols = cols;
                                    cond = Some("TRUE".to_string());
                                } else {
                                    cond = Some(if inner.is_empty() {
                                        "TRUE".to_string()
                                    } else {
                                        bare_in_wrapped(&inner)
                                    });
                                }
                                on_span = Some((on_start, group_end));
                                j = group_end;
                                continue;
                            } else {
                                // Bare ON expression until a boundary.
                                let expr_start =
                                    toks.get(j).map(|x| x.start).unwrap_or(input.len());
                                let mut d = 0i32;
                                let mut k = j;
                                while k < toks.len() {
                                    let tk = toks[k];
                                    if tk.kind == TokKind::Sym(b'(') {
                                        d += 1;
                                    } else if tk.kind == TokKind::Sym(b')') {
                                        if d == 0 {
                                            break;
                                        }
                                        d -= 1;
                                    } else if d == 0 {
                                        match tk.kind {
                                            TokKind::Sym(b';') | TokKind::Sym(b',') => break,
                                            TokKind::Word => {
                                                let w = tok_text(input, &tk).to_ascii_uppercase();
                                                if matches!(
                                                    w.as_str(),
                                                    "TOLERANCE"
                                                        | "WHERE"
                                                        | "GROUP"
                                                        | "ORDER"
                                                        | "LIMIT"
                                                        | "HAVING"
                                                        | "WINDOW"
                                                        | "UNION"
                                                        | "EXCEPT"
                                                        | "INTERSECT"
                                                        | "JOIN"
                                                        | "INNER"
                                                        | "LEFT"
                                                        | "RIGHT"
                                                        | "FULL"
                                                        | "CROSS"
                                                        | "ASOF"
                                                        | "LT"
                                                        | "SPLICE"
                                                ) {
                                                    break;
                                                }
                                            }
                                            _ => {}
                                        }
                                    }
                                    k += 1;
                                }
                                let expr_end = toks
                                    .get(k.saturating_sub(1))
                                    .map(|x| x.end)
                                    .unwrap_or(input.len());
                                let text = input
                                    .get(expr_start..expr_end)
                                    .unwrap_or("")
                                    .trim()
                                    .to_string();
                                // Paren-less bare form `ON col` carries
                                // the same meaning as `ON (col)` (#259).
                                if let Some(cols) = bare_col_list(input, toks, j, k) {
                                    bare_cols = cols;
                                    cond = Some("TRUE".to_string());
                                } else {
                                    cond = Some(if text.is_empty() {
                                        "TRUE".to_string()
                                    } else {
                                        bare_in_wrapped(&text)
                                    });
                                }
                                on_span = Some((on_start, k));
                                j = k;
                                continue;
                            }
                        }
                    }
                    "TOLERANCE" => {
                        let tol_start = j;
                        let (ns, next) = parse_interval(input, toks, j + 1)?;
                        tolerance_ns = Some(ns);
                        tol_span = Some((tol_start, next));
                        j = next;
                        continue;
                    }
                    "WHERE" | "GROUP" | "ORDER" | "LIMIT" | "HAVING" | "WINDOW" | "UNION"
                    | "EXCEPT" | "INTERSECT" | "JOIN" | "INNER" | "LEFT" | "RIGHT" | "FULL"
                    | "CROSS" | "ASOF" | "LT" | "SPLICE" => break,
                    _ => {}
                }
            }
            _ => {}
        }
        j += 1;
    }
    Ok(AsofScan {
        insert_at,
        cond: cond.unwrap_or_else(|| "TRUE".to_string()),
        on_span,
        tol_span,
        tolerance_ns,
        native,
        bare_cols,
    })
}

/// One `RANGE BETWEEN` bound, before position (start/end) checks.
#[derive(Debug, Clone, Copy, PartialEq)]
enum RangeBound {
    Offset(i64),
    UnboundedPreceding,
    UnboundedFollowing,
}

/// Parse one range bound starting at token `j`: `UNBOUNDED PRECEDING`,
/// `UNBOUNDED FOLLOWING`, `CURRENT ROW`, or `<interval> PRECEDING` /
/// `<interval> FOLLOWING`. Returns the bound and the next token index.
fn parse_range_bound(
    input: &str,
    toks: &[Tok],
    j: usize,
) -> std::result::Result<(RangeBound, usize), Error> {
    let bad = || {
        Error::Parse(
            "WINDOW JOIN RANGE bound must be <interval> PRECEDING, <interval> FOLLOWING, \
             CURRENT ROW, UNBOUNDED PRECEDING or UNBOUNDED FOLLOWING"
                .to_string(),
        )
    };
    if is_word(input, toks.get(j), "UNBOUNDED") {
        if is_word(input, toks.get(j + 1), "PRECEDING") {
            return Ok((RangeBound::UnboundedPreceding, j + 2));
        }
        if is_word(input, toks.get(j + 1), "FOLLOWING") {
            return Ok((RangeBound::UnboundedFollowing, j + 2));
        }
        return Err(bad());
    }
    if is_word(input, toks.get(j), "CURRENT") && is_word(input, toks.get(j + 1), "ROW") {
        return Ok((RangeBound::Offset(0), j + 2));
    }
    // `<interval> PRECEDING|FOLLOWING` (also possibly negative-signed:
    // reject the sign with the generic message).
    if is_sym(toks.get(j), b'-') || is_sym(toks.get(j), b'+') {
        return Err(bad());
    }
    let (ns, next) = parse_interval(input, toks, j).map_err(|_| bad())?;
    if is_word(input, toks.get(next), "PRECEDING") {
        return Ok((RangeBound::Offset(-ns), next + 1));
    }
    if is_word(input, toks.get(next), "FOLLOWING") {
        return Ok((RangeBound::Offset(ns), next + 1));
    }
    Err(bad())
}

struct WindowScan {
    insert_at: usize,
    cond: String,
    on_span: Option<(usize, usize)>,
    /// TIME / RANGE / mode-word token spans to delete.
    delete_spans: Vec<(usize, usize)>,
    spec: WindowJoinSpec,
    native: bool,
}

/// Analyze the tokens after a `WINDOW JOIN` (starting just after the
/// JOIN keyword) without consuming them. Grammar (design
/// the window-join design notes §2): relation `[AS] alias`, then in any order
/// before the statement boundary: `[WJ|WJ1]`, `ON (<keys>)` or a bare
/// ON expression, `TIME (<l>, <r>)`, `RANGE BETWEEN <b> AND <b>`, and a
/// trailing mode word.
fn scan_window_join(
    input: &str,
    toks: &[Tok],
    join_kw_idx: usize,
) -> std::result::Result<WindowScan, Error> {
    let rel_end = relation_end(input, toks, join_kw_idx + 1);
    let insert_at = toks
        .get(rel_end.saturating_sub(1))
        .map(|t| t.end)
        .unwrap_or_else(|| input.len());
    let mut j = rel_end;
    let mut depth = 0i32;
    let mut on_span: Option<(usize, usize)> = None;
    let mut delete_spans: Vec<(usize, usize)> = Vec::new();
    let mut cond: Option<String> = None;
    let mut native = false;
    let mut prevailing: Option<bool> = None;
    let mut lo: Option<Option<i64>> = None;
    let mut hi: Option<Option<i64>> = None;
    let mut left_time_text: Option<String> = None;
    let mut right_time_text: Option<String> = None;
    let range_err = || {
        Error::Parse(
            "WINDOW JOIN requires RANGE BETWEEN <bound> AND <bound> \
             (e.g. RANGE BETWEEN 30s PRECEDING AND 30s FOLLOWING)"
                .to_string(),
        )
    };
    while j < toks.len() {
        let t = toks[j];
        match t.kind {
            TokKind::Sym(b'(') => depth += 1,
            TokKind::Sym(b')') => {
                if depth == 0 {
                    break;
                }
                depth -= 1;
            }
            TokKind::Sym(b';') => {
                if depth == 0 {
                    break;
                }
            }
            TokKind::Sym(b',') => {
                if depth == 0 {
                    break;
                }
            }
            TokKind::Word if depth == 0 => {
                let upper = tok_text(input, &t).to_ascii_uppercase();
                match upper.as_str() {
                    // Mode words (before ON or after RANGE).
                    "WJ" | "PREVAILING" => {
                        if prevailing.replace(true).is_some() {
                            return Err(Error::Parse(
                                "WINDOW JOIN has more than one mode word (WJ / WJ1)".to_string(),
                            ));
                        }
                        delete_spans.push((j, j + 1));
                        j += 1;
                        continue;
                    }
                    "WJ1" => {
                        if prevailing.replace(false).is_some() {
                            return Err(Error::Parse(
                                "WINDOW JOIN has more than one mode word (WJ / WJ1)".to_string(),
                            ));
                        }
                        delete_spans.push((j, j + 1));
                        j += 1;
                        continue;
                    }
                    "MATCH_CONDITION" if on_span.is_none() && is_sym(toks.get(j + 1), b'(') => {
                        let group_end = skip_balanced(toks, j + 1);
                        let open = toks[j + 1];
                        let close_idx = group_end.saturating_sub(1);
                        let close_start =
                            toks.get(close_idx).map(|x| x.start).unwrap_or(input.len());
                        let inner = input
                            .get(open.end..close_start)
                            .unwrap_or("")
                            .trim()
                            .to_string();
                        cond = Some(if inner.is_empty() {
                            "TRUE".to_string()
                        } else {
                            bare_in_wrapped(&inner)
                        });
                        native = true;
                        on_span = Some((j, group_end));
                        j = group_end;
                        continue;
                    }
                    "ON" if on_span.is_none() => {
                        let on_start = j;
                        j += 1;
                        if is_sym(toks.get(j), b'(') {
                            let group_end = skip_balanced(toks, j);
                            let open = toks[j];
                            let close_idx = group_end.saturating_sub(1);
                            let close_start =
                                toks.get(close_idx).map(|x| x.start).unwrap_or(input.len());
                            let inner = input
                                .get(open.end..close_start)
                                .unwrap_or("")
                                .trim()
                                .to_string();
                            cond = Some(if inner.is_empty() {
                                "TRUE".to_string()
                            } else {
                                bare_in_wrapped(&inner)
                            });
                            on_span = Some((on_start, group_end));
                            j = group_end;
                            continue;
                        }
                        // Bare ON expression until a boundary.
                        let expr_start = toks.get(j).map(|x| x.start).unwrap_or(input.len());
                        let mut d = 0i32;
                        let mut k = j;
                        while k < toks.len() {
                            let tk = toks[k];
                            if tk.kind == TokKind::Sym(b'(') {
                                d += 1;
                            } else if tk.kind == TokKind::Sym(b')') {
                                if d == 0 {
                                    break;
                                }
                                d -= 1;
                            } else if d == 0 {
                                match tk.kind {
                                    TokKind::Sym(b';') | TokKind::Sym(b',') => break,
                                    TokKind::Word => {
                                        let w = tok_text(input, &tk).to_ascii_uppercase();
                                        if matches!(
                                            w.as_str(),
                                            "RANGE"
                                                | "TIME"
                                                | "WJ"
                                                | "WJ1"
                                                | "PREVAILING"
                                                | "WHERE"
                                                | "GROUP"
                                                | "ORDER"
                                                | "LIMIT"
                                                | "HAVING"
                                                | "WINDOW"
                                                | "UNION"
                                                | "EXCEPT"
                                                | "INTERSECT"
                                                | "JOIN"
                                                | "INNER"
                                                | "LEFT"
                                                | "RIGHT"
                                                | "FULL"
                                                | "CROSS"
                                        ) {
                                            break;
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            k += 1;
                        }
                        let expr_end = toks
                            .get(k.saturating_sub(1))
                            .map(|x| x.end)
                            .unwrap_or(input.len());
                        let text = input
                            .get(expr_start..expr_end)
                            .unwrap_or("")
                            .trim()
                            .to_string();
                        cond = Some(if text.is_empty() {
                            "TRUE".to_string()
                        } else {
                            bare_in_wrapped(&text)
                        });
                        on_span = Some((on_start, k));
                        j = k;
                        continue;
                    }
                    "TIME" if left_time_text.is_none() => {
                        if !is_sym(toks.get(j + 1), b'(') {
                            return Err(Error::Parse(
                                "WINDOW JOIN TIME must be TIME (<left time expr>, <right time expr>)"
                                    .to_string(),
                            ));
                        }
                        let time_start = j;
                        let group_end = skip_balanced(toks, j + 1);
                        // Split the parenthesised group at its single
                        // top-level comma.
                        let mut commas: Vec<usize> = Vec::new();
                        let mut d = 0i32;
                        for (k, tok) in toks
                            .iter()
                            .enumerate()
                            .take(group_end.saturating_sub(1))
                            .skip(j + 2)
                        {
                            match tok.kind {
                                TokKind::Sym(b'(') => d += 1,
                                TokKind::Sym(b')') => d -= 1,
                                TokKind::Sym(b',') if d == 0 => commas.push(k),
                                _ => {}
                            }
                        }
                        if commas.len() != 1 {
                            return Err(Error::Parse(
                                "WINDOW JOIN TIME must be TIME (<left time expr>, <right time expr>)"
                                    .to_string(),
                            ));
                        }
                        let comma = commas[0];
                        let text_of = |from: usize, to: usize| -> String {
                            let s = toks.get(from).map(|x| x.start).unwrap_or(input.len());
                            let e = toks
                                .get(to.saturating_sub(1))
                                .map(|x| x.end)
                                .unwrap_or(input.len());
                            input.get(s..e).unwrap_or("").trim().to_string()
                        };
                        let ltext = text_of(j + 2, comma);
                        let rtext = text_of(comma + 1, group_end.saturating_sub(1));
                        if ltext.is_empty() || rtext.is_empty() {
                            return Err(Error::Parse(
                                "WINDOW JOIN TIME must be TIME (<left time expr>, <right time expr>)"
                                    .to_string(),
                            ));
                        }
                        left_time_text = Some(ltext);
                        right_time_text = Some(rtext);
                        delete_spans.push((time_start, group_end));
                        j = group_end;
                        continue;
                    }
                    "RANGE" => {
                        if lo.is_some() {
                            return Err(Error::Parse(
                                "WINDOW JOIN has more than one RANGE clause".to_string(),
                            ));
                        }
                        if !is_word(input, toks.get(j + 1), "BETWEEN") {
                            return Err(range_err());
                        }
                        let range_start = j;
                        let (start_bound, next1) = parse_range_bound(input, toks, j + 2)?;
                        if !is_word(input, toks.get(next1), "AND") {
                            return Err(range_err());
                        }
                        let (end_bound, next2) = parse_range_bound(input, toks, next1 + 1)?;
                        lo = Some(match start_bound {
                            RangeBound::Offset(v) => Some(v),
                            RangeBound::UnboundedPreceding => None,
                            RangeBound::UnboundedFollowing => {
                                return Err(Error::Parse(
                                    "WINDOW JOIN RANGE cannot start with UNBOUNDED FOLLOWING"
                                        .to_string(),
                                ))
                            }
                        });
                        hi = Some(match end_bound {
                            RangeBound::Offset(v) => Some(v),
                            RangeBound::UnboundedFollowing => None,
                            RangeBound::UnboundedPreceding => {
                                return Err(Error::Parse(
                                    "WINDOW JOIN RANGE cannot end with UNBOUNDED PRECEDING"
                                        .to_string(),
                                ))
                            }
                        });
                        if let (Some(l), Some(h)) = (lo.unwrap_or(None), hi.unwrap_or(None)) {
                            if l > h {
                                return Err(Error::Parse(
                                    "WINDOW JOIN RANGE start is after its end \
                                     (start offset must be <= end offset)"
                                        .to_string(),
                                ));
                            }
                        }
                        delete_spans.push((range_start, next2));
                        j = next2;
                        continue;
                    }
                    "WHERE" | "GROUP" | "ORDER" | "LIMIT" | "HAVING" | "WINDOW" | "UNION"
                    | "EXCEPT" | "INTERSECT" | "JOIN" | "INNER" | "LEFT" | "RIGHT" | "FULL"
                    | "CROSS" | "ASOF" | "SPLICE" => break,
                    _ => {}
                }
            }
            _ => {}
        }
        j += 1;
    }
    let (Some(lo), Some(hi)) = (lo, hi) else {
        return Err(range_err());
    };
    Ok(WindowScan {
        insert_at,
        cond: cond.unwrap_or_else(|| "TRUE".to_string()),
        on_span: if native { None } else { on_span },
        delete_spans,
        spec: WindowJoinSpec {
            lo_offset_ns: lo,
            hi_offset_ns: hi,
            prevailing: prevailing.unwrap_or(true),
            left_time_text,
            right_time_text,
        },
        native,
    })
}

fn unquote_string_token(text: &str) -> String {
    let inner = text
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .unwrap_or(text);
    inner.replace("''", "'")
}

fn parse_number_literal(text: &str) -> std::result::Result<Value, Error> {
    if text.contains('.') || text.contains('e') || text.contains('E') {
        text.parse::<f64>()
            .map(Value::Float)
            .map_err(|_| Error::Parse(format!("invalid numeric literal {text:?}")))
    } else {
        match text.parse::<i64>() {
            Ok(v) => Ok(Value::Long(v)),
            Err(_) => text
                .parse::<f64>()
                .map(Value::Float)
                .map_err(|_| Error::Parse(format!("invalid numeric literal {text:?}"))),
        }
    }
}

/// Parse the inside of `FILL(...)` (token range) into a [`FillSpec`].
fn parse_fill(
    input: &str,
    toks: &[Tok],
    from: usize,
    to: usize,
) -> std::result::Result<FillSpec, Error> {
    let inner: Vec<&Tok> = toks
        .get(from..to)
        .map(|s| s.iter().collect())
        .unwrap_or_default();
    let err = || {
        Error::Unsupported(
            "FILL argument must be one of NONE, NULL, PREV, LINEAR, or a single constant literal"
                .to_string(),
        )
    };
    if inner.is_empty() {
        return Err(err());
    }
    if inner.len() == 1 {
        let t = inner[0];
        return Ok(match t.kind {
            TokKind::Word => {
                let w = tok_text(input, t).to_ascii_uppercase();
                match w.as_str() {
                    "NONE" => FillSpec::None,
                    "NULL" => FillSpec::Null,
                    "PREV" => FillSpec::Prev,
                    "LINEAR" => FillSpec::Linear,
                    "TRUE" => FillSpec::Const(Value::Bool(true)),
                    "FALSE" => FillSpec::Const(Value::Bool(false)),
                    _ => return Err(err()),
                }
            }
            TokKind::Number => FillSpec::Const(parse_number_literal(tok_text(input, t))?),
            TokKind::Str => FillSpec::Const(Value::Text(unquote_string_token(tok_text(input, t)))),
            _ => return Err(err()),
        });
    }
    if inner.len() == 2 {
        let (a, b) = (inner[0], inner[1]);
        if a.kind == TokKind::Sym(b'-') && b.kind == TokKind::Number {
            let text = tok_text(input, b);
            return match parse_number_literal(text)? {
                Value::Long(v) => Ok(FillSpec::Const(Value::Long(-v))),
                Value::Float(f) => Ok(FillSpec::Const(Value::Float(-f))),
                _ => Err(err()),
            };
        }
    }
    Err(err())
}

/// Pre-parse one SQL statement, extracting time-series clauses.
/// Returns the rewritten SQL (clauses removed / ASOF joins rewritten
/// to sqlparser's MATCH_CONDITION form) plus the extracted clauses.
/// Try to read a whole-statement custom `ALTER TABLE` extension
/// form (design §4.2) starting at token `start` (the `ALTER` word).
/// `Ok(None)` means the head is not one of the custom forms — the
/// statement falls through to sqlparser + `plan_statement`. Once a
/// custom head matches, the form is claimed strictly: malformed
/// tails are parse errors here rather than confusing sqlparser
/// errors later. On success returns the spec plus the token index
/// just past the statement (at its `;` or end of input).
fn extract_custom_alter(
    sql: &str,
    toks: &[Tok],
    start: usize,
) -> Result<Option<(AlterSpec, usize)>> {
    if !is_word(sql, toks.get(start + 1), "TABLE") {
        return Ok(None);
    }
    let mut j = start + 2;
    if is_word(sql, toks.get(j), "ONLY") {
        j += 1;
    }
    let ident_at = |idx: usize| -> Option<(String, usize)> {
        toks.get(idx)
            .and_then(|t| ident_name(sql, t))
            .map(|n| (n, idx + 1))
    };
    let Some((mut table, next)) = ident_at(j) else {
        return Ok(None);
    };
    j = next;
    while is_sym(toks.get(j), b'.') {
        let Some((part, next)) = ident_at(j + 1) else {
            return Ok(None);
        };
        table = part;
        j = next;
    }
    let expect_ident = |idx: usize, what: &str| -> Result<(String, usize)> {
        ident_at(idx).ok_or_else(|| Error::Parse(format!("ALTER TABLE ... expects {what}")))
    };
    let expect_end = |idx: usize| -> Result<usize> {
        match toks.get(idx) {
            None => Ok(idx),
            Some(t) if t.kind == TokKind::Sym(b';') => Ok(idx),
            Some(t) => Err(Error::Parse(format!(
                "unexpected token {:?} after ALTER TABLE statement",
                tok_text(sql, t)
            ))),
        }
    };
    let (action, end) = if is_word(sql, toks.get(j), "COPY")
        && is_word(sql, toks.get(j + 1), "COLUMN")
    {
        let (src, n1) = expect_ident(j + 2, "COPY COLUMN source column name")?;
        if !is_word(sql, toks.get(n1), "TO") {
            return Err(Error::Parse(
                "COPY COLUMN expects TO <dst column>".to_string(),
            ));
        }
        let (dst, n2) = expect_ident(n1 + 1, "COPY COLUMN destination column name")?;
        (AlterSpecAction::CopyColumn { src, dst }, expect_end(n2)?)
    } else if is_word(sql, toks.get(j), "REORDER") && is_word(sql, toks.get(j + 1), "COLUMNS") {
        if !is_sym(toks.get(j + 2), b'(') {
            return Err(Error::Parse(
                "REORDER COLUMNS expects (<column>, ...)".to_string(),
            ));
        }
        let mut cols = Vec::new();
        let mut k = j + 3;
        if is_sym(toks.get(k), b')') {
            k += 1;
        } else {
            loop {
                let (name, n) = expect_ident(k, "column name in REORDER COLUMNS")?;
                cols.push(name);
                k = n;
                if is_sym(toks.get(k), b',') {
                    k += 1;
                    continue;
                }
                if is_sym(toks.get(k), b')') {
                    k += 1;
                    break;
                }
                return Err(Error::Parse(
                    "REORDER COLUMNS expects ',' or ')'".to_string(),
                ));
            }
        }
        (AlterSpecAction::ReorderColumns { cols }, expect_end(k)?)
    } else if is_word(sql, toks.get(j), "REPAIR") && is_word(sql, toks.get(j + 1), "PARTITIONS") {
        (AlterSpecAction::RepairPartitions, expect_end(j + 2)?)
    } else if (is_word(sql, toks.get(j), "SET") || is_word(sql, toks.get(j), "DROP"))
        && (is_word(sql, toks.get(j + 1), "SORTED")
            || is_word(sql, toks.get(j + 1), "GROUPED")
            || is_word(sql, toks.get(j + 1), "CLUSTERED"))
    {
        let on = is_word(sql, toks.get(j), "SET");
        let (column, n) = expect_ident(j + 2, "column name after SET/DROP ...")?;
        let action = if is_word(sql, toks.get(j + 1), "SORTED") {
            AlterSpecAction::SetSorted { column, on }
        } else if is_word(sql, toks.get(j + 1), "GROUPED") {
            AlterSpecAction::SetGrouped { column, on }
        } else {
            AlterSpecAction::SetClustered { column, on }
        };
        (action, expect_end(n)?)
    } else {
        return Ok(None);
    };
    Ok(Some((AlterSpec { table, action }, end)))
}

/// Strip an `INSERT INTO t [[AS] alias]` target alias from the
/// statement head: sqlparser's `GenericDialect` does not parse
/// insert table aliases (`supports_insert_table_alias` is false),
/// so the alias tokens are removed by edit here and the normalized
/// alias is recorded in `extras` for INSERT planning. Handles the
/// explicit `AS alias` form and the bare form — a bare identifier
/// is only treated as an alias when it is not a clause keyword and
/// is followed by a column list or a VALUES/SELECT/DEFAULT/WITH
/// source, which keeps ordinary statements untouched.
fn extract_insert_alias(sql: &str, toks: &[Tok], extras: &mut TsExtras, edits: &mut Vec<Edit>) {
    let mut i = 0usize;
    if !is_word(sql, toks.get(i), "INSERT") {
        return;
    }
    i += 1;
    // MySQL-style priority clauses the planner rejects later; skip
    // them so the table position is still found.
    while i < toks.len()
        && (is_word(sql, toks.get(i), "LOW_PRIORITY")
            || is_word(sql, toks.get(i), "DELAYED")
            || is_word(sql, toks.get(i), "HIGH_PRIORITY")
            || is_word(sql, toks.get(i), "IGNORE"))
    {
        i += 1;
    }
    if is_word(sql, toks.get(i), "INTO") {
        i += 1;
    }
    // Target table name: ident ('.' ident)*.
    match toks.get(i) {
        Some(t) if t.kind == TokKind::Word || t.kind == TokKind::QIdent => i += 1,
        _ => return,
    }
    while is_sym(toks.get(i), b'.')
        && matches!(
            toks.get(i + 1).map(|t| t.kind),
            Some(TokKind::Word) | Some(TokKind::QIdent)
        )
    {
        i += 2;
    }
    // Explicit form: AS alias.
    if is_word(sql, toks.get(i), "AS") {
        if let Some(a) = toks.get(i + 1) {
            if a.kind == TokKind::Word || a.kind == TokKind::QIdent {
                if let Some(name) = ident_name(sql, a) {
                    extras.insert_alias = Some(name);
                    edits.push(Edit {
                        start: toks[i].start,
                        end: a.end,
                        replacement: " ".to_string(),
                    });
                }
            }
        }
        return;
    }
    // Bare form: alias not followed by '(' or a source keyword is
    // not an alias (it would be the source/clause start itself).
    let Some(t) = toks.get(i).copied() else {
        return;
    };
    if t.kind != TokKind::Word && t.kind != TokKind::QIdent {
        return;
    }
    if t.kind == TokKind::Word {
        let upper = tok_text(sql, &t).to_ascii_uppercase();
        if matches!(
            upper.as_str(),
            "VALUES"
                | "SELECT"
                | "DEFAULT"
                | "WITH"
                | "TABLE"
                | "SET"
                | "BY"
                | "OVERRIDING"
                | "PARTITION"
                | "FORMAT"
                | "SETTINGS"
                | "ON"
                | "RETURNING"
        ) {
            return;
        }
    }
    let next_ok = match toks.get(i + 1) {
        Some(n) if n.kind == TokKind::Sym(b'(') => true,
        Some(n) => {
            is_word(sql, Some(n), "VALUES")
                || is_word(sql, Some(n), "SELECT")
                || is_word(sql, Some(n), "DEFAULT")
                || is_word(sql, Some(n), "WITH")
        }
        None => false,
    };
    if next_ok {
        if let Some(name) = ident_name(sql, &t) {
            extras.insert_alias = Some(name);
            edits.push(Edit {
                start: t.start,
                end: t.end,
                replacement: " ".to_string(),
            });
        }
    }
}

/// Move a trailing `IF EXISTS` in a TRUNCATE statement to the
/// leading position sqlparser accepts (`TRUNCATE [TABLE] [IF
/// EXISTS] names …`). The user guide documents the trailing
/// placement (`… t1[, t2 …] [RESTART IDENTITY] [IF EXISTS]`), so
/// both placements are accepted: a depth-0 `IF EXISTS` pair after
/// the table list (before/after identity/cascade options or at
/// statement end) is removed and re-inserted after `TABLE` (or
/// after `TRUNCATE` when no TABLE keyword). When the leading form
/// is already present the trailing pair is simply dropped.
fn move_trailing_truncate_if_exists(sql: &str, toks: &[Tok], edits: &mut Vec<Edit>) {
    if !is_word(sql, toks.first(), "TRUNCATE") {
        return;
    }
    let mut idx = 1usize;
    let mut anchor_end = toks[0].end;
    if is_word(sql, toks.get(idx), "TABLE") {
        anchor_end = toks[idx].end;
        idx += 1;
    }
    let mut leading_if_exists = false;
    if is_word(sql, toks.get(idx), "IF") && is_word(sql, toks.get(idx + 1), "EXISTS") {
        leading_if_exists = true;
        idx += 2;
    }
    let mut depth: i32 = 0;
    let mut j = idx;
    while j < toks.len() {
        match toks[j].kind {
            TokKind::Sym(b'(') => depth += 1,
            TokKind::Sym(b')') => depth = (depth - 1).max(0),
            TokKind::Sym(b';') if depth == 0 => break,
            TokKind::Word
                if depth == 0
                    && is_word(sql, toks.get(j), "IF")
                    && is_word(sql, toks.get(j + 1), "EXISTS") =>
            {
                edits.push(Edit {
                    start: toks[j].start,
                    end: toks[j + 1].end,
                    replacement: " ".to_string(),
                });
                if !leading_if_exists {
                    edits.push(Edit {
                        start: anchor_end,
                        end: anchor_end,
                        replacement: " IF EXISTS".to_string(),
                    });
                }
                return;
            }
            _ => {}
        }
        j += 1;
    }
}

/// Rewrite `x BETWEEN SYMMETRIC a AND b` into PostgreSQL's documented
/// `CASE WHEN a <= b THEN x BETWEEN a AND b ELSE x BETWEEN b AND a END`
/// at the text level: sqlparser 0.64's `Between` node has no symmetric
/// flag and GenericDialect does not accept the keyword. The CASE form
/// matters for NULL bounds: a NULL `a <= b` condition takes the ELSE
/// branch, so `5 BETWEEN SYMMETRIC NULL AND 10` is `false`, not NULL
/// (the OR form would give NULL). Only a simple left-hand expression
/// (column, literal or parenthesised expression) is accepted; anything
/// wider is refused clearly.
/// Precision of an interval-IN literal start that carries no
/// `;duration` part: the half-open range is one unit of the
/// literal's own precision (a bare date is a whole day, `YYYY-MM`
/// a whole month, `YYYY` a whole year, a minute timestamp one
/// minute, and so on).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IntervalPrecision {
    Year,
    Month,
    Day,
    Minute,
    Second,
    /// Fractional-second digits given (width = 10^(9-k) ns).
    Frac(usize),
}

fn interval_in_days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

/// Add calendar years/months to a UTC timestamp, clamping the
/// day-of-month to the target month's length (31 Jan + 1M lands on
/// 28/29 Feb, 29 Feb + 1y on 28 Feb). Returns i128 so out-of-range
/// results clamp at the call site instead of wrapping.
fn add_calendar_ns(ns: i64, years: i64, months: i64) -> i128 {
    let (y, mo, d, h, mi, s, sub) = split_ns_pub(ns);
    let total: i128 =
        i128::from(y) * 12 + i128::from(mo) - 1 + i128::from(years) * 12 + i128::from(months);
    let ny = total.div_euclid(12);
    let nmo = total.rem_euclid(12) + 1;
    let nd = i64::from(d).min(interval_in_days_in_month(ny as i64, nmo as i64));
    let days = days_from_civil(ny as i64, nmo as i64, nd);
    i128::from(days) * i128::from(NS_PER_DAY)
        + i128::from(h * 3600 + mi * 60 + s) * 1_000_000_000
        + i128::from(sub)
}

/// Precision of a full timestamp literal (already accepted by
/// [`parse_timestamp_ns`]), from its written shape.
fn interval_precision_of(s: &str) -> IntervalPrecision {
    let Some(sep) = s.find(['T', 't', ' ']) else {
        return IntervalPrecision::Day;
    };
    let time = s[sep + 1..].trim();
    if time.is_empty() {
        return IntervalPrecision::Day;
    }
    // Offset-only time (`+05`): midnight in that offset — day precision.
    if time.starts_with(['+', '-']) {
        return IntervalPrecision::Day;
    }
    let mut core = time;
    if core.ends_with(['Z', 'z']) {
        core = &core[..core.len() - 1];
    } else if let Some(pos) = core.find(['+', '-']) {
        core = &core[..pos];
    }
    if let Some(sp) = core.find(' ') {
        core = core[..sp].trim();
    }
    if let Some((_, frac)) = core.split_once('.') {
        let k = frac.bytes().take_while(|b| b.is_ascii_digit()).count();
        return IntervalPrecision::Frac(k.max(1));
    }
    match core.matches(':').count() {
        0 => IntervalPrecision::Day,
        1 => IntervalPrecision::Minute,
        _ => IntervalPrecision::Second,
    }
}

/// Parse the start part of an interval-IN literal: a year, a
/// year-month, or anything the shared timestamp parser accepts
/// (date, date-time with `T`/space separator, fractional seconds,
/// numeric offsets, trailing `Z`). Returns the start instant (UTC
/// ns) and the literal's precision.
fn parse_interval_start(s: &str) -> std::result::Result<(i64, IntervalPrecision), Error> {
    let bad_date = || {
        Error::Parse(format!(
            "Invalid date: {s:?} in interval literal (expected '<date>[;<interval>]')"
        ))
    };
    let all_digits = |a: &str| !a.is_empty() && a.bytes().all(|b| b.is_ascii_digit());
    let from_days128 = |days: i128| -> std::result::Result<i64, Error> {
        let ns = days * i128::from(NS_PER_DAY);
        if ns < i128::from(i64::MIN) || ns > i128::from(i64::MAX) {
            return Err(Error::Parse(format!(
                "timestamp out of range: {s:?} in interval literal"
            )));
        }
        Ok(ns as i64)
    };
    if s.len() == 4 && all_digits(s) {
        let y: i64 = s.parse().map_err(|_| bad_date())?;
        if !(1..=9999).contains(&y) {
            return Err(bad_date());
        }
        return Ok((
            from_days128(i128::from(days_from_civil(y, 1, 1)))?,
            IntervalPrecision::Year,
        ));
    }
    if s.len() == 7 && s.as_bytes()[4] == b'-' && all_digits(&s[..4]) && all_digits(&s[5..]) {
        let y: i64 = s[..4].parse().map_err(|_| bad_date())?;
        let m: i64 = s[5..].parse().map_err(|_| bad_date())?;
        crate::types::Date::new(y as u16, m as u8, 1).map_err(|_| bad_date())?;
        return Ok((
            from_days128(i128::from(days_from_civil(y, m, 1)))?,
            IntervalPrecision::Month,
        ));
    }
    let ns = parse_timestamp_ns(s).map_err(|_| bad_date())?;
    Ok((ns, interval_precision_of(s)))
}

struct IntervalDuration {
    neg: bool,
    years: i64,
    months: i64,
    fixed_ns: i128,
}

/// Parse a `;duration` body: one or more `<n><unit>` groups with
/// unit in `s m h d w M y` (case-sensitive; `M` is a calendar
/// month, `y` a calendar year), no spaces. Compound forms such as
/// `1h30m` are accepted. An optional leading sign negates the
/// whole duration.
fn parse_interval_duration(s: &str, whole: &str) -> std::result::Result<IntervalDuration, Error> {
    let mut rest = s;
    let mut neg = false;
    if let Some(r) = rest.strip_prefix('-') {
        neg = true;
        rest = r;
    } else if let Some(r) = rest.strip_prefix('+') {
        rest = r;
    }
    let bad_format = || {
        Error::Parse(format!(
            "Invalid interval format: {whole:?} (expected '<date>[;<interval>]')"
        ))
    };
    if rest.is_empty() {
        return Err(bad_format());
    }
    let mut dur = IntervalDuration {
        neg,
        years: 0,
        months: 0,
        fixed_ns: 0,
    };
    let bytes = rest.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let num_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if num_start == i {
            let ch = rest[i..].chars().next().unwrap_or('?');
            return Err(Error::Parse(format!(
                "Expected number before unit '{ch}' in interval literal {whole:?}"
            )));
        }
        let n: i64 = rest[num_start..i]
            .parse()
            .map_err(|_| Error::Parse(format!("interval literal {whole:?} is too large")))?;
        if i >= bytes.len() {
            return Err(bad_format());
        }
        let unit = rest[i..].chars().next().unwrap_or('?');
        i += unit.len_utf8();
        let mult: i128 = match unit {
            's' => 1_000_000_000,
            'm' => 60 * 1_000_000_000,
            'h' => 3_600 * 1_000_000_000i128,
            'd' => 86_400 * 1_000_000_000i128,
            'w' => 604_800 * 1_000_000_000i128,
            'M' => {
                dur.months = dur
                    .months
                    .checked_add(n)
                    .ok_or_else(|| Error::Parse(format!("interval literal {whole:?} is too large")))?;
                continue;
            }
            'y' => {
                dur.years = dur
                    .years
                    .checked_add(n)
                    .ok_or_else(|| Error::Parse(format!("interval literal {whole:?} is too large")))?;
                continue;
            }
            other => {
                return Err(Error::Parse(format!(
                    "Invalid duration unit: {other} in interval literal {whole:?} (supported units: s, m, h, d, w, M, y)"
                )))
            }
        };
        dur.fixed_ns += i128::from(n) * mult;
    }
    Ok(dur)
}

/// Marker type name for the bare (unparenthesised) IN-string form
/// `<expr> [NOT] IN '<string>'` (issues #257, #275, #276): the
/// pre-parser rewrites the bare form to
/// `<expr> IN (__interval_in_257 '<string>')` so sqlparser yields a
/// distinct typed/prefixed literal node, and the planner recognises the
/// marker, deciding from the resolved left-hand type whether to
/// lower to the interval range (TIMESTAMP/TIMESTAMPTZ only) or to
/// ordinary single-string equality (every other type, as reference
/// engine B does). A user-written parenthesised list stays an
/// ordinary `IN` list.
pub(crate) const INTERVAL_IN_MARKER: &str = "__interval_in_257";

/// Parse an interval-IN literal `'<date>[;<interval>]'` into the
/// half-open range `[lo, hi)` of UTC nanoseconds it denotes.
/// Without `;<interval>` the range is one unit of the start
/// literal's precision; a trailing bare `;` is a zero-width range;
/// a negative duration yields an empty range.
pub(crate) fn parse_interval_literal(lit: &str) -> Result<(i64, i64)> {
    let s = lit.trim();
    if s.is_empty() {
        return Err(Error::Parse(
            "empty interval literal (expected '<date>[;<interval>]')".to_string(),
        ));
    }
    let mut parts = s.split(';');
    let start_part = parts.next().unwrap_or("");
    let dur_part = parts.next();
    if parts.next().is_some() {
        return Err(Error::Parse(format!(
            "Invalid interval format: {lit:?} (expected '<date>[;<interval>]')"
        )));
    }
    let (start_ns, prec) = parse_interval_start(start_part.trim())?;
    let end128: i128 = match dur_part {
        None => match prec {
            IntervalPrecision::Year => add_calendar_ns(start_ns, 1, 0),
            IntervalPrecision::Month => add_calendar_ns(start_ns, 0, 1),
            IntervalPrecision::Day => i128::from(start_ns) + i128::from(NS_PER_DAY),
            IntervalPrecision::Minute => i128::from(start_ns) + 60_000_000_000i128,
            IntervalPrecision::Second => i128::from(start_ns) + 1_000_000_000i128,
            IntervalPrecision::Frac(k) => {
                let shift = 9u32.saturating_sub(k as u32);
                i128::from(start_ns) + 10i128.pow(shift)
            }
        },
        Some(d) => {
            let d = d.trim();
            if d.is_empty() {
                i128::from(start_ns)
            } else {
                let dur = parse_interval_duration(d, lit)?;
                let sign: i64 = if dur.neg { -1 } else { 1 };
                // Partial starts (`2026-12`, `2026`) with a duration:
                // reference engine B widens the end by the start's own
                // precision unit minus one day (probed: '2026-12;1M'
                // ends 2027-01-31, '2026-12;1d' ends 2027-01-01,
                // '2026;1d' ends 2027-01-01). Full-date and datetimes
                // keep the plain start+duration end.
                let base: i128 = match prec {
                    IntervalPrecision::Year => {
                        add_calendar_ns(start_ns, 1, 0) - i128::from(NS_PER_DAY)
                    }
                    IntervalPrecision::Month => {
                        add_calendar_ns(start_ns, 0, 1) - i128::from(NS_PER_DAY)
                    }
                    _ => i128::from(start_ns),
                };
                // `base` is midnight-aligned in the partial cases, so
                // the calendar part can be re-added on its i64 form.
                let base_i64 = base.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
                let cal = add_calendar_ns(base_i64, sign * dur.years, sign * dur.months);
                cal + if dur.neg { -dur.fixed_ns } else { dur.fixed_ns }
            }
        }
    };
    let hi = end128.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
    Ok((start_ns, hi))
}

/// End token index (exclusive) of a `::type[::type ...]` cast chain
/// starting at token `i` (the first `:`). Consumes dotted type names,
/// an optional `(...)` typmod/precision group, `[]` array markers and
/// multi-word type continuations (`WITHOUT TIME ZONE`, ...).
fn cast_chain_end(sql: &str, toks: &[Tok], mut i: usize) -> usize {
    while is_sym(toks.get(i), b':') && is_sym(toks.get(i + 1), b':') {
        i += 2;
        if matches!(
            toks.get(i).map(|t| t.kind),
            Some(TokKind::Word) | Some(TokKind::QIdent)
        ) {
            i += 1;
            while is_sym(toks.get(i), b'.')
                && matches!(
                    toks.get(i + 1).map(|t| t.kind),
                    Some(TokKind::Word) | Some(TokKind::QIdent)
                )
            {
                i += 2;
            }
        } else {
            break;
        }
        if is_sym(toks.get(i), b'(') {
            i = skip_balanced(toks, i);
        }
        while is_sym(toks.get(i), b'[') {
            i += 1;
            while i < toks.len() && !is_sym(toks.get(i), b']') {
                i += 1;
            }
            if is_sym(toks.get(i), b']') {
                i += 1;
            }
        }
        loop {
            match toks.get(i) {
                Some(t) if t.kind == TokKind::Word => {
                    let upper = tok_text(sql, t).to_ascii_uppercase();
                    if matches!(
                        upper.as_str(),
                        "WITHOUT" | "WITH" | "TIME" | "ZONE" | "PRECISION"
                    ) {
                        i += 1;
                        continue;
                    }
                    break;
                }
                _ => break,
            }
        }
    }
    i
}

/// End token index (exclusive) of one primary operand starting at
/// token `i`: a literal, a (possibly qualified / called) name, a
/// parenthesised group or a signed primary, plus any trailing cast
/// chain. Used only to find the end of a `||` concatenation operand.
fn primary_end(sql: &str, toks: &[Tok], mut i: usize) -> usize {
    if is_sym(toks.get(i), b'-') || is_sym(toks.get(i), b'+') {
        i += 1;
    }
    match toks.get(i).map(|t| t.kind) {
        Some(TokKind::Sym(b'(')) => {
            i = skip_balanced(toks, i);
        }
        Some(TokKind::Str) | Some(TokKind::Number) | Some(TokKind::Interval) => {
            i += 1;
        }
        Some(TokKind::Word) | Some(TokKind::QIdent) => {
            i += 1;
            while is_sym(toks.get(i), b'.')
                && matches!(
                    toks.get(i + 1).map(|t| t.kind),
                    Some(TokKind::Word) | Some(TokKind::QIdent)
                )
            {
                i += 2;
            }
            if is_sym(toks.get(i), b'(') {
                i = skip_balanced(toks, i);
            }
        }
        _ => return i,
    }
    while is_sym(toks.get(i), b':') && is_sym(toks.get(i + 1), b':') {
        i = cast_chain_end(sql, toks, i);
    }
    i
}

/// Parenthesise the bare interval-IN form `<expr> [NOT] IN '<string>'`
/// (issue #257) for sqlparser, WITHOUT deciding its meaning here
/// (issues #275/#276: the old textual range rewrite claimed every
/// IN-string regardless of column type or trailing operators).
///
/// * A bare trailing string (`IN '<string>'` followed by a syntactic
///   boundary) is wrapped as `IN (__interval_in_257 '<string>')`:
///   a distinct marker node the planner recognises and lowers only
///   when the left-hand side resolves to TIMESTAMP/TIMESTAMPTZ;
///   every other type compares by equality, as reference engine B.
/// * A trailing cast (`IN '<string>'::timestamp`), `||` operand or
///   `COLLATE` belongs to the operand, so the whole operand is
///   wrapped unmarked (`IN ('<string>'::timestamp)`): ordinary IN
///   semantics, the cast/concatenation applied to the value first.
///   A pure string-literal `||` chain keeps the marker on its first
///   literal so the planner can fold it back to the bare string.
/// * `IN` as the `POSITION(substr IN string)` separator is left
///   untouched: string/comment/dollar-quoted bodies never reach
///   this scan as Word tokens, and the enclosing-paren stack skips
///   an `IN` whose innermost function call is `POSITION`.
/// * Parenthesised lists/subqueries are untouched (the token after
///   `IN` is not a bare string token).
fn parenthesize_bare_in(sql: &str, toks: &[Tok], edits: &mut Vec<Edit>) {
    // Function name for each open paren (uppercased, unquoted), so a
    // POSITION(...) separator IN can be recognised at its own level.
    let mut paren_stack: Vec<Option<String>> = Vec::new();
    let mut i = 0usize;
    while i < toks.len() {
        let t = toks[i];
        match t.kind {
            TokKind::Sym(b'(') => {
                let name = if i > 0 {
                    match toks[i - 1].kind {
                        TokKind::Word => Some(tok_text(sql, &toks[i - 1]).to_ascii_uppercase()),
                        TokKind::QIdent => {
                            ident_name(sql, &toks[i - 1]).map(|n| n.to_ascii_uppercase())
                        }
                        _ => None,
                    }
                } else {
                    None
                };
                paren_stack.push(name);
                i += 1;
                continue;
            }
            TokKind::Sym(b')') => {
                paren_stack.pop();
                i += 1;
                continue;
            }
            TokKind::Sym(b';') => {
                paren_stack.clear();
                i += 1;
                continue;
            }
            _ => {}
        }
        if is_word(sql, Some(&t), "IN") && toks.get(i + 1).map(|x| x.kind) == Some(TokKind::Str) {
            if matches!(paren_stack.last(), Some(Some(name)) if name == "POSITION") {
                i += 1;
                continue;
            }
            let str_idx = i + 1;
            let str_tok = toks[str_idx];
            let next = toks.get(str_idx + 1).copied();
            // Trailing cast: the operand is `'<string>'::type...`, an
            // ordinary (unmarked) IN list element.
            if is_sym(next.as_ref(), b':') && is_sym(toks.get(str_idx + 2), b':') {
                let end = cast_chain_end(sql, toks, str_idx + 1);
                edits.push(Edit {
                    start: str_tok.start,
                    end: str_tok.start,
                    replacement: "(".to_string(),
                });
                edits.push(Edit {
                    start: toks[end - 1].end,
                    end: toks[end - 1].end,
                    replacement: ")".to_string(),
                });
                i = end;
                continue;
            }
            // Trailing concatenation: wrap the whole `||` chain; the
            // marker stays on the first literal for planner folding.
            if is_sym(next.as_ref(), b'|') && is_sym(toks.get(str_idx + 2), b'|') {
                let mut end = str_idx + 1;
                while is_sym(toks.get(end), b'|') && is_sym(toks.get(end + 1), b'|') {
                    let p_end = primary_end(sql, toks, end + 2);
                    if p_end == end + 2 {
                        break;
                    }
                    end = p_end;
                }
                if end > str_idx + 1 {
                    let op_end = toks[end - 1].end;
                    let operand = sql.get(str_tok.start..op_end).unwrap_or("");
                    edits.push(Edit {
                        start: str_tok.start,
                        end: op_end,
                        replacement: format!("({INTERVAL_IN_MARKER} {operand})"),
                    });
                    i = end;
                    continue;
                }
            }
            // Trailing COLLATE belongs to the operand (ordinary IN).
            if is_word(sql, next.as_ref(), "COLLATE") {
                let mut end = str_idx + 2;
                if matches!(
                    toks.get(end).map(|x| x.kind),
                    Some(TokKind::Word) | Some(TokKind::QIdent)
                ) {
                    end += 1;
                }
                edits.push(Edit {
                    start: str_tok.start,
                    end: str_tok.start,
                    replacement: "(".to_string(),
                });
                edits.push(Edit {
                    start: toks[end - 1].end,
                    end: toks[end - 1].end,
                    replacement: ")".to_string(),
                });
                i = end;
                continue;
            }
            // Bare form at a syntactic boundary: mark it distinctly
            // for the planner; no range decision is made here.
            edits.push(Edit {
                start: str_tok.start,
                end: str_tok.end,
                replacement: format!("({INTERVAL_IN_MARKER} {})", tok_text(sql, &str_tok)),
            });
            i = str_idx + 1;
            continue;
        }
        i += 1;
    }
}

/// Apply [`parenthesize_bare_in`] to an SQL fragment (used for
/// condition texts copied verbatim into MATCH_CONDITION rewrites,
/// whose source span is deleted by another edit).
fn bare_in_wrapped(text: &str) -> String {
    if !text.contains('\'') {
        return text.to_string();
    }
    let toks = lex(text);
    let mut edits: Vec<Edit> = Vec::new();
    parenthesize_bare_in(text, &toks, &mut edits);
    if edits.is_empty() {
        return text.to_string();
    }
    edits.sort_by_key(|e| (e.start, e.end));
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    for e in &edits {
        if e.start < cursor {
            continue;
        }
        out.push_str(text.get(cursor..e.start).unwrap_or(""));
        out.push_str(&e.replacement);
        cursor = e.end;
    }
    out.push_str(text.get(cursor..).unwrap_or(""));
    out
}

fn rewrite_between_symmetric(sql: &str, toks: &[Tok], edits: &mut Vec<Edit>) -> Result<()> {
    let mut depth = 0i32;
    let mut i = 0usize;
    while i < toks.len() {
        match toks[i].kind {
            TokKind::Sym(b'(') => {
                depth += 1;
                i += 1;
                continue;
            }
            TokKind::Sym(b')') => {
                depth -= 1;
                i += 1;
                continue;
            }
            TokKind::Sym(b';') => {
                depth = 0;
                i += 1;
                continue;
            }
            _ => {}
        }
        if toks[i].kind == TokKind::Word
            && tok_text(sql, &toks[i]).eq_ignore_ascii_case("BETWEEN")
            && is_word(sql, toks.get(i + 1), "SYMMETRIC")
        {
            let at_depth = depth;
            // Find the AND that closes this BETWEEN at the same depth.
            let mut j = i + 2;
            let mut and_pos = None;
            while j < toks.len() {
                match toks[j].kind {
                    TokKind::Sym(b'(') => depth += 1,
                    TokKind::Sym(b')') => {
                        depth -= 1;
                        if depth < at_depth {
                            break;
                        }
                    }
                    TokKind::Sym(b';') if depth == at_depth => break,
                    TokKind::Word if depth == at_depth && is_word(sql, Some(&toks[j]), "AND") => {
                        and_pos = Some(j);
                        break;
                    }
                    _ => {}
                }
                j += 1;
            }
            let Some(and_idx) = and_pos else {
                return Err(Error::Unsupported(
                    "BETWEEN SYMMETRIC requires a matching AND".to_string(),
                ));
            };
            // An AND immediately after SYMMETRIC means there is no lower
            // bound. Refuse it cleanly rather than slicing SYMMETRIC as one.
            if and_idx <= i + 2 {
                return Err(Error::Unsupported(
                    "BETWEEN SYMMETRIC requires a lower bound".to_string(),
                ));
            }
            // End of the high bound: the last token before the next
            // boundary at the same depth. Track an Option so a missing
            // upper bound is a clean error, never `toks[toks.len()]`.
            let mut high_last: Option<usize> = None;
            let mut k = and_idx + 1;
            let mut hdepth = at_depth;
            while k < toks.len() {
                let boundary = match toks[k].kind {
                    TokKind::Sym(b'(') => {
                        hdepth += 1;
                        false
                    }
                    TokKind::Sym(b')') if hdepth > at_depth => {
                        hdepth -= 1;
                        false
                    }
                    TokKind::Sym(b')') | TokKind::Sym(b',') | TokKind::Sym(b';')
                        if hdepth == at_depth =>
                    {
                        true
                    }
                    // Any clause keyword, conjunction, or expression
                    // terminator ends the bound. Without this list the
                    // rewrite swallows AS/FROM/ORDER/... into the bound
                    // and produces unparseable SQL.
                    TokKind::Word
                        if hdepth == at_depth
                            && matches!(
                                tok_text(sql, &toks[k]).to_ascii_uppercase().as_str(),
                                "AND"
                                    | "OR"
                                    | "NOT"
                                    | "WHERE"
                                    | "HAVING"
                                    | "ON"
                                    | "WHEN"
                                    | "THEN"
                                    | "ELSE"
                                    | "END"
                                    | "AS"
                                    | "FROM"
                                    | "GROUP"
                                    | "ORDER"
                                    | "BY"
                                    | "LIMIT"
                                    | "OFFSET"
                                    | "FETCH"
                                    | "FOR"
                                    | "UNION"
                                    | "EXCEPT"
                                    | "INTERSECT"
                                    | "WINDOW"
                                    | "QUALIFY"
                                    | "INTO"
                                    | "RETURNING"
                                    | "JOIN"
                                    | "INNER"
                                    | "LEFT"
                                    | "RIGHT"
                                    | "FULL"
                                    | "OUTER"
                                    | "CROSS"
                                    | "USING"
                                    | "IS"
                                    | "IN"
                                    | "LIKE"
                                    | "BETWEEN"
                                    | "SIMILAR"
                                    | "ESCAPE"
                                    | "COLLATE"
                                    | "CASE"
                                    | "DISTINCT"
                                    | "ALL"
                                    | "SAMPLE"
                                    | "LATEST"
                                    | "ASOF"
                                    | "WITH"
                            ) =>
                    {
                        true
                    }
                    _ => false,
                };
                if boundary {
                    break;
                }
                high_last = Some(k);
                k += 1;
            }
            let Some(high_last) = high_last else {
                return Err(Error::Unsupported(
                    "BETWEEN SYMMETRIC requires an upper bound".to_string(),
                ));
            };
            // Start of the left-hand expression: identifiers, dots or
            // a single parenthesised group immediately before BETWEEN.
            let mut lhs_start = i.saturating_sub(1);
            while lhs_start > 0 {
                let t = toks[lhs_start - 1];
                match t.kind {
                    TokKind::Number | TokKind::Str | TokKind::QIdent => {}
                    TokKind::Word => {
                        // Stop at a clause/operator keyword: only a
                        // simple column or literal is a safe rewrite.
                        let w = tok_text(sql, &t).to_ascii_uppercase();
                        if matches!(
                            w.as_str(),
                            "SELECT"
                                | "WHERE"
                                | "AND"
                                | "OR"
                                | "ON"
                                | "HAVING"
                                | "WHEN"
                                | "THEN"
                                | "ELSE"
                                | "CASE"
                                | "BY"
                                | "FROM"
                                | "AS"
                                | "NOT"
                                | "IS"
                                | "IN"
                                | "LIKE"
                                | "BETWEEN"
                                | "LIMIT"
                                | "OFFSET"
                        ) {
                            break;
                        }
                    }
                    TokKind::Sym(b'.') | TokKind::Sym(b':') => {}
                    _ => break,
                }
                lhs_start -= 1;
            }
            if lhs_start >= i {
                return Err(Error::Unsupported(
                    "BETWEEN SYMMETRIC needs a simple left-hand expression (column or literal)"
                        .to_string(),
                ));
            }
            let lhs = sql[toks[lhs_start].start..toks[i - 1].end].trim();
            let low = sql[toks[i + 2].start..toks[and_idx - 1].end].trim();
            let high = sql[toks[and_idx + 1].start..toks[high_last].end].trim();
            if low.is_empty() || high.is_empty() {
                return Err(Error::Unsupported(
                    "BETWEEN SYMMETRIC has an empty bound".to_string(),
                ));
            }
            // PostgreSQL's CASE form (not OR): a NULL bound makes the
            // `a <= b` condition NULL, which takes the ELSE branch and
            // yields false where the OR form would yield NULL.
            edits.push(Edit {
                start: toks[lhs_start].start,
                end: toks[high_last].end,
                replacement: format!(
                    "(CASE WHEN {low} <= {high} THEN {lhs} BETWEEN {low} AND {high} \
                     ELSE {lhs} BETWEEN {high} AND {low} END)"
                ),
            });
            i = high_last + 1;
            continue;
        }
        i += 1;
    }
    Ok(())
}

/// Rewrite PostgreSQL `ORDER BY <expr> USING <|>|<=|>=` into the
/// equivalent `ASC`/`DESC`, which sqlparser's GenericDialect accepts.
/// Other ordering operators are refused with a clear message.
fn rewrite_order_by_using(sql: &str, toks: &[Tok], edits: &mut Vec<Edit>) -> Result<()> {
    let mut depth = 0i32;
    let mut in_order = false;
    let mut i = 0usize;
    while i < toks.len() {
        match toks[i].kind {
            TokKind::Sym(b'(') => {
                depth += 1;
                i += 1;
                continue;
            }
            TokKind::Sym(b')') => {
                depth -= 1;
                if depth <= 0 {
                    in_order = false;
                }
                i += 1;
                continue;
            }
            TokKind::Sym(b';') => {
                in_order = false;
                i += 1;
                continue;
            }
            _ => {}
        }
        if depth == 0 && toks[i].kind == TokKind::Word {
            let w = tok_text(sql, &toks[i]).to_ascii_uppercase();
            if w == "ORDER" && is_word(sql, toks.get(i + 1), "BY") {
                in_order = true;
                i += 2;
                continue;
            }
            if matches!(
                w.as_str(),
                "LIMIT"
                    | "OFFSET"
                    | "FETCH"
                    | "FOR"
                    | "WHERE"
                    | "GROUP"
                    | "HAVING"
                    | "UNION"
                    | "EXCEPT"
                    | "INTERSECT"
            ) {
                in_order = false;
            }
            if w == "USING" && in_order {
                let next = toks.get(i + 1).map(|t| t.kind);
                let (replacement, span) = match next {
                    Some(TokKind::Sym(b'<')) => {
                        if toks.get(i + 2).map(|t| t.kind) == Some(TokKind::Sym(b'=')) {
                            ("ASC", 2)
                        } else {
                            ("ASC", 1)
                        }
                    }
                    Some(TokKind::Sym(b'>')) => {
                        if toks.get(i + 2).map(|t| t.kind) == Some(TokKind::Sym(b'=')) {
                            ("DESC", 2)
                        } else {
                            ("DESC", 1)
                        }
                    }
                    _ => {
                        return Err(Error::Unsupported(
                            "ORDER BY ... USING supports only <, >, <= and >= (use ASC/DESC)"
                                .to_string(),
                        ))
                    }
                };
                let end_tok = toks[i + span];
                edits.push(Edit {
                    start: toks[i].start,
                    end: end_tok.end,
                    replacement: replacement.to_string(),
                });
                i += span + 1;
                continue;
            }
        }
        i += 1;
    }
    Ok(())
}

/// Extract a `CREATE MATERIALIZED VIEW` spec: scan the statement
/// head (`CREATE [OR REPLACE] MATERIALIZED VIEW [IF NOT EXISTS]
/// <name> [WITH (<options>)] AS <query> [trailing clauses]`),
/// pull `AUTO_REFRESH` out of any `WITH (…)` option list (before
/// `AS` or trailing), strip a trailing `WITH [NO] DATA` / trailing
/// `WITH (AUTO_REFRESH…)` from the text handed onward (sqlparser
/// has no trailing-clause grammar for CREATE VIEW), and capture
/// the defining query's original text. Returns
/// `(rewritten_sql, spec)`; `None` when the statement is not a
/// materialized-view creation.
fn extract_create_matview(sql: &str) -> Option<(String, MatViewCreateSpec)> {
    let toks = lex(sql);
    let mut i = 0usize;
    let word = |i: usize, w: &str| is_word(sql, toks.get(i), w);
    if !word(i, "CREATE") {
        return None;
    }
    i += 1;
    if word(i, "OR") && word(i + 1, "REPLACE") {
        i += 2;
    }
    if !(word(i, "MATERIALIZED") && word(i + 1, "VIEW")) {
        return None;
    }
    i += 2;
    if word(i, "IF") && word(i + 1, "NOT") && word(i + 2, "EXISTS") {
        i += 3;
    }
    // View name: ident (. ident)*
    ident_name(sql, toks.get(i)?)?;
    i += 1;
    while is_sym(toks.get(i), b'.') {
        ident_name(sql, toks.get(i + 1)?)?;
        i += 2;
    }
    let mut auto_refresh_secs: Option<u64> = None;
    // Optional storage options WITH (<k> = <v>, …) before AS:
    // sqlparser parses these into the AST, but the spec captures
    // AUTO_REFRESH uniformly (including the trailing position
    // sqlparser cannot reach).
    if word(i, "WITH") && is_sym(toks.get(i + 1), b'(') {
        let mut depth = 0i32;
        let mut j = i + 1;
        let mut close = None;
        while j < toks.len() {
            match toks[j].kind {
                TokKind::Sym(b'(') => depth += 1,
                TokKind::Sym(b')') => {
                    depth -= 1;
                    if depth == 0 {
                        close = Some(j);
                        break;
                    }
                }
                _ => {}
            }
            j += 1;
        }
        let close = close?;
        auto_refresh_secs = scan_auto_refresh(sql, &toks, i + 2, close);
        i = close + 1;
    }
    // AS <query>
    if !word(i, "AS") {
        return None;
    }
    let query_start = toks[i].end;
    // Trailing clauses: ignore a final ';', then
    //   WITH (…AUTO_REFRESH…)  |  WITH NO DATA  |  WITH DATA
    let mut end_tok = toks.len();
    if end_tok > 0 && toks[end_tok - 1].kind == TokKind::Sym(b';') {
        end_tok -= 1;
    }
    let mut with_data = true;
    let mut strip_from: Option<usize> = None; // token index
    let at = |idx: usize, w: &str| -> bool { idx < end_tok && is_word(sql, toks.get(idx), w) };
    if end_tok >= 3 && at(end_tok - 3, "WITH") && at(end_tok - 2, "NO") && at(end_tok - 1, "DATA") {
        with_data = false;
        strip_from = Some(end_tok - 3);
    } else if end_tok >= 2 && at(end_tok - 2, "WITH") && at(end_tok - 1, "DATA") {
        strip_from = Some(end_tok - 2);
    } else if end_tok >= 1 && toks[end_tok - 1].kind == TokKind::Sym(b')') {
        // Trailing WITH (…) — find its matching '(' and the WITH.
        let mut depth = 0i32;
        let mut j = end_tok;
        let mut open = None;
        while j > 0 {
            j -= 1;
            match toks[j].kind {
                TokKind::Sym(b')') => depth += 1,
                TokKind::Sym(b'(') => {
                    depth -= 1;
                    if depth == 0 {
                        open = Some(j);
                        break;
                    }
                }
                _ => {}
            }
        }
        if let Some(open) = open {
            if open > 0 && is_word(sql, toks.get(open - 1), "WITH") {
                if let Some(secs) = scan_auto_refresh(sql, &toks, open + 1, end_tok - 1) {
                    auto_refresh_secs = Some(secs);
                    strip_from = Some(open - 1);
                }
            }
        }
    }
    let query_end_byte = match strip_from {
        Some(tok_idx) => toks[tok_idx].start,
        None => toks
            .get(end_tok.wrapping_sub(1))
            .map_or(sql.len(), |t| t.end),
    };
    if query_end_byte < query_start {
        return None;
    }
    let raw_query = sql[query_start..query_end_byte].trim();
    if raw_query.is_empty() {
        return None;
    }
    let rewritten = match strip_from {
        Some(tok_idx) => format!(
            "{}{}",
            sql[..toks[tok_idx].start].trim_end(),
            if end_tok < toks.len() { ";" } else { "" }
        ),
        None => sql.to_string(),
    };
    Some((
        rewritten,
        MatViewCreateSpec {
            query_sql: raw_query.to_string(),
            with_data,
            auto_refresh_secs,
        },
    ))
}

/// Scan tokens `[from, to)` for `AUTO_REFRESH = <value>` and parse
/// the value (string literal, number, or interval-ish word).
fn scan_auto_refresh(sql: &str, toks: &[Tok], from: usize, to: usize) -> Option<u64> {
    let mut i = from;
    while i < to {
        if is_word(sql, toks.get(i), "AUTO_REFRESH") {
            let mut j = i + 1;
            if is_sym(toks.get(j), b'=') {
                j += 1;
            }
            let tok = toks.get(j)?;
            let text = tok_text(sql, tok).trim();
            let text = if tok.kind == TokKind::Str {
                unquote_string_token(text)
            } else {
                text.to_string()
            };
            return super::matview::parse_auto_refresh_secs(&text);
        }
        i += 1;
    }
    None
}

pub fn preparse(sql: &str) -> Result<Preparsed> {
    // Statement-form `PIVOT t ON col IN (...) USING agg(col) GROUP BY ...`
    // is not a grammar sqlparser 0.64 can express. Rewrite it to the
    // equivalent SELECT with conditional aggregates (see sql/pivot.rs)
    // before the normal lex/parse pass, exactly like the other custom
    // statement forms handled here.
    if let Some(rewritten) = super::pivot::rewrite_pivot_statement(sql)? {
        return Ok(Preparsed {
            sql: rewritten,
            extras: TsExtras::default(),
        });
    }
    // CREATE MATERIALIZED VIEW: strip the trailing WITH [NO]
    // DATA (and a trailing AUTO_REFRESH option list) sqlparser
    // cannot parse, and capture the defining query's original
    // text (SAMPLE BY survives only here).
    let owned_sql: String;
    let mut mv_spec: Option<MatViewCreateSpec> = None;
    let sql: &str = match extract_create_matview(sql) {
        Some((rewritten, spec)) => {
            owned_sql = rewritten;
            mv_spec = Some(spec);
            &owned_sql
        }
        None => {
            owned_sql = sql.to_string();
            &owned_sql
        }
    };
    let toks = lex(sql);
    let mut extras = TsExtras {
        matview_create: mv_spec,
        ..Default::default()
    };
    let mut edits: Vec<Edit> = Vec::new();
    rewrite_between_symmetric(sql, &toks, &mut edits)?;
    rewrite_order_by_using(sql, &toks, &mut edits)?;
    parenthesize_bare_in(sql, &toks, &mut edits);
    extract_insert_alias(sql, &toks, &mut extras, &mut edits);
    move_trailing_truncate_if_exists(sql, &toks, &mut edits);
    let mut depth: i32 = 0;
    // (scope id, paren depth at the SELECT token); ids assigned in
    // textual SELECT-token order.
    let mut scopes: Vec<(usize, i32)> = Vec::new();
    let mut next_scope: usize = 0;
    let mut asof_ordinals: HashMap<usize, usize> = HashMap::new();
    // ALTER ... TYPE ... USING tracking (design §4.4): whether the
    // current statement is an ALTER TABLE and whether the current
    // comma-separated operation segment has seen a TYPE keyword.
    let mut in_alter_table = false;
    let mut alter_op_has_type = false;
    let mut i = 0usize;
    while i < toks.len() {
        let tok = toks[i];
        if in_alter_table && depth == 0 && tok.kind == TokKind::Sym(b',') {
            alter_op_has_type = false;
        }
        match tok.kind {
            TokKind::Sym(b'(') => {
                depth += 1;
                i += 1;
                continue;
            }
            TokKind::Sym(b')') => {
                depth = (depth - 1).max(0);
                while scopes.last().is_some_and(|&(_, d)| d > depth) {
                    scopes.pop();
                }
                i += 1;
                continue;
            }
            TokKind::Sym(b';') => {
                scopes.clear();
                in_alter_table = false;
                alter_op_has_type = false;
                i += 1;
                continue;
            }
            TokKind::Word => {
                let upper = tok_text(sql, &tok).to_ascii_uppercase();
                if upper == "SELECT" {
                    scopes.push((next_scope, depth));
                    next_scope += 1;
                    i += 1;
                    continue;
                }
                // ---- ALTER TABLE ... [SET DATA] TYPE <t> USING <expr> ----
                // sqlparser 0.64 only parses USING under dialects
                // that opt in; GenericDialect does not, so strip the
                // clause from the text here and queue the expression
                // text for the planner (consumed in operation order).
                // The expression runs to the next depth-0 ',' / ';' /
                // EOF.
                if depth == 0 && upper == "ALTER" && is_word(sql, toks.get(i + 1), "TABLE") {
                    in_alter_table = true;
                    alter_op_has_type = false;
                } else if in_alter_table && depth == 0 && upper == "TYPE" {
                    alter_op_has_type = true;
                } else if in_alter_table && depth == 0 && alter_op_has_type && upper == "USING" {
                    let mut j = i + 1;
                    let mut rel_depth: i32 = 0;
                    while j < toks.len() {
                        match toks[j].kind {
                            TokKind::Sym(b'(') => rel_depth += 1,
                            TokKind::Sym(b')') => {
                                if rel_depth == 0 {
                                    break;
                                }
                                rel_depth -= 1;
                            }
                            TokKind::Sym(b',') | TokKind::Sym(b';') if rel_depth == 0 => break,
                            _ => {}
                        }
                        j += 1;
                    }
                    if j == i + 1 {
                        return Err(Error::Parse(
                            "ALTER ... TYPE ... USING expects an expression".to_string(),
                        ));
                    }
                    let start = toks[i + 1].start;
                    let end = toks[j - 1].end;
                    extras.alter_usings.push(sql[start..end].to_string());
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: " ".to_string(),
                    });
                    i = j;
                    continue;
                }
                // Scope id of the innermost SELECT at this depth.
                let cur_scope: Option<usize> = scopes
                    .last()
                    .filter(|(_, d)| *d == depth)
                    .map(|(id, _)| *id);
                // ---- CLUSTER BY (<col>) in CREATE TABLE (Phase 7a) ----
                if upper == "CLUSTER" && is_word(sql, toks.get(i + 1), "BY") && depth == 0 {
                    // Expect: CLUSTER BY ( <ident> )
                    let open = i + 2;
                    if !is_sym(toks.get(open), b'(') {
                        return Err(Error::Parse(
                            "CLUSTER BY must be followed by (<column>)".to_string(),
                        ));
                    }
                    let col_tok = toks.get(open + 1).copied().ok_or_else(|| {
                        Error::Parse("unterminated CLUSTER BY clause".to_string())
                    })?;
                    let col = ident_name(sql, &col_tok).ok_or_else(|| {
                        Error::Parse("CLUSTER BY expects a single column name".to_string())
                    })?;
                    let after = open + 2;
                    if is_sym(toks.get(after), b',') {
                        return Err(Error::Unsupported(
                            "CLUSTER BY supports a single symbol column".to_string(),
                        ));
                    }
                    if !is_sym(toks.get(after), b')') {
                        return Err(Error::Parse("CLUSTER BY expects (<column>)".to_string()));
                    }
                    if extras.cluster_by.replace(col).is_some() {
                        return Err(Error::Unsupported(
                            "multiple CLUSTER BY clauses in one CREATE TABLE".to_string(),
                        ));
                    }
                    edits.push(Edit {
                        start: tok.start,
                        end: toks[after].end,
                        replacement: " ".to_string(),
                    });
                    i = after + 1;
                    continue;
                }
                // ---- Custom ALTER TABLE forms (design §4.2, B3) ----
                // Whole-statement extraction like SEAL below: only
                // claimed when the head matches a custom form;
                // standard ALTER TABLE falls through to sqlparser.
                if upper == "ALTER" && depth == 0 && extras.alter.is_none() && extras.seal.is_none()
                {
                    if let Some((spec, next)) = extract_custom_alter(sql, &toks, i)? {
                        let end = toks
                            .get(next.saturating_sub(1))
                            .map(|t| t.end)
                            .unwrap_or(sql.len());
                        extras.alter = Some(spec);
                        edits.push(Edit {
                            start: tok.start,
                            end,
                            replacement: "SELECT 1".to_string(),
                        });
                        i = next;
                        continue;
                    }
                }
                // ---- SEAL TABLE <t> [FOR DATE '<date>'] (Phase 7a) ----
                if upper == "SEAL"
                    && depth == 0
                    && is_word(sql, toks.get(i + 1), "TABLE")
                    && extras.seal.is_none()
                {
                    let mut j = i + 2;
                    // Table name: ident [. ident]* — take the last part.
                    let take_name = |j: usize| -> Result<(String, usize)> {
                        let name_tok = toks.get(j).copied().ok_or_else(|| {
                            Error::Parse("SEAL TABLE expects a table name".to_string())
                        })?;
                        let part = ident_name(sql, &name_tok).ok_or_else(|| {
                            Error::Parse("SEAL TABLE expects a table name".to_string())
                        })?;
                        Ok((part, j + 1))
                    };
                    let (mut table, next) = take_name(j)?;
                    j = next;
                    while is_sym(toks.get(j), b'.') {
                        let (part, next) = take_name(j + 1)?;
                        table = part;
                        j = next;
                    }
                    let mut date = None;
                    if is_word(sql, toks.get(j), "FOR") {
                        if !is_word(sql, toks.get(j + 1), "DATE") {
                            return Err(Error::Parse(
                                "SEAL TABLE ... FOR must be followed by DATE".to_string(),
                            ));
                        }
                        let date_tok = toks.get(j + 2).copied().ok_or_else(|| {
                            Error::Parse("FOR DATE expects a date string literal".to_string())
                        })?;
                        if date_tok.kind != TokKind::Str {
                            return Err(Error::Parse(
                                "FOR DATE expects a date string literal like '2026-01-01'"
                                    .to_string(),
                            ));
                        }
                        let raw = unquote_string_token(tok_text(sql, &date_tok));
                        let dotted = raw.replace('-', ".");
                        let parsed = crate::types::Date::parse(&dotted).map_err(|_| {
                            Error::Parse(format!(
                                "invalid FOR DATE {raw:?} (expected 'YYYY-MM-DD')"
                            ))
                        })?;
                        date = Some(parsed);
                        j += 3;
                    }
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(sql.len());
                    extras.seal = Some(SealSpec { table, date });
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: "SELECT 1".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- COMPRESS TABLE <t> [FOR DATE '<date>'] (COMPRESSION §6) ----
                if upper == "COMPRESS"
                    && depth == 0
                    && is_word(sql, toks.get(i + 1), "TABLE")
                    && extras.compress.is_none()
                {
                    let mut j = i + 2;
                    let take_name = |j: usize| -> Result<(String, usize)> {
                        let name_tok = toks.get(j).copied().ok_or_else(|| {
                            Error::Parse("COMPRESS TABLE expects a table name".to_string())
                        })?;
                        let part = ident_name(sql, &name_tok).ok_or_else(|| {
                            Error::Parse("COMPRESS TABLE expects a table name".to_string())
                        })?;
                        Ok((part, j + 1))
                    };
                    let (mut table, next) = take_name(j)?;
                    j = next;
                    while is_sym(toks.get(j), b'.') {
                        let (part, next) = take_name(j + 1)?;
                        table = part;
                        j = next;
                    }
                    let mut date = None;
                    if is_word(sql, toks.get(j), "FOR") {
                        if !is_word(sql, toks.get(j + 1), "DATE") {
                            return Err(Error::Parse(
                                "COMPRESS TABLE ... FOR must be followed by DATE".to_string(),
                            ));
                        }
                        let date_tok = toks.get(j + 2).copied().ok_or_else(|| {
                            Error::Parse("FOR DATE expects a date string literal".to_string())
                        })?;
                        if date_tok.kind != TokKind::Str {
                            return Err(Error::Parse(
                                "FOR DATE expects a date string literal like '2026-01-01'"
                                    .to_string(),
                            ));
                        }
                        let raw = unquote_string_token(tok_text(sql, &date_tok));
                        let dotted = raw.replace('-', ".");
                        let parsed = crate::types::Date::parse(&dotted).map_err(|_| {
                            Error::Parse(format!(
                                "invalid FOR DATE {raw:?} (expected 'YYYY-MM-DD')"
                            ))
                        })?;
                        date = Some(parsed);
                        j += 3;
                    }
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(sql.len());
                    extras.compress = Some(CompressSpec { table, date });
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: "SELECT 1".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- BACKUP TO '<dir>' … (online backup; statement-start only) ----
                if upper == "BACKUP" && depth == 0 && i == 0 && extras.backup.is_none() {
                    // BACKUP TO '<dest>' [INCREMENTAL FROM '<parent>'] [RATE LIMIT <n>]
                    if !is_word(sql, toks.get(i + 1), "TO") {
                        return Err(Error::Parse("BACKUP expects TO '<directory>'".to_string()));
                    }
                    let dest_tok = toks.get(i + 2).copied().ok_or_else(|| {
                        Error::Parse("BACKUP TO expects a destination directory string".to_string())
                    })?;
                    if dest_tok.kind != TokKind::Str {
                        return Err(Error::Parse(
                            "BACKUP TO expects a destination directory string literal".to_string(),
                        ));
                    }
                    let dest = unquote_string_token(tok_text(sql, &dest_tok));
                    if dest.trim().is_empty() {
                        return Err(Error::Parse(
                            "BACKUP TO destination must not be empty".to_string(),
                        ));
                    }
                    let mut j = i + 3;
                    let mut incremental_from: Option<String> = None;
                    let mut rate_limit_mb_s: u64 = 0;
                    let mut allow_corrupt = false;
                    loop {
                        if is_word(sql, toks.get(j), "INCREMENTAL") {
                            if !is_word(sql, toks.get(j + 1), "FROM") {
                                return Err(Error::Parse(
                                    "BACKUP ... INCREMENTAL must be followed by FROM '<parent>'"
                                        .to_string(),
                                ));
                            }
                            let ptok = toks.get(j + 2).copied().ok_or_else(|| {
                                Error::Parse(
                                    "INCREMENTAL FROM expects a backup directory string"
                                        .to_string(),
                                )
                            })?;
                            if ptok.kind != TokKind::Str {
                                return Err(Error::Parse(
                                    "INCREMENTAL FROM expects a backup directory string literal"
                                        .to_string(),
                                ));
                            }
                            incremental_from = Some(unquote_string_token(tok_text(sql, &ptok)));
                            j += 3;
                            continue;
                        }
                        if is_word(sql, toks.get(j), "RATE")
                            && is_word(sql, toks.get(j + 1), "LIMIT")
                        {
                            let ntok = toks.get(j + 2).copied().ok_or_else(|| {
                                Error::Parse("RATE LIMIT expects a number (MiB/s)".to_string())
                            })?;
                            if ntok.kind != TokKind::Number && ntok.kind != TokKind::Interval {
                                return Err(Error::Parse(
                                    "RATE LIMIT expects a number (MiB/s)".to_string(),
                                ));
                            }
                            let raw = tok_text(sql, &ntok);
                            let digits: String =
                                raw.chars().take_while(|c| c.is_ascii_digit()).collect();
                            rate_limit_mb_s = digits.parse::<u64>().map_err(|_| {
                                Error::Parse(format!("invalid RATE LIMIT {raw:?} (expected MiB/s)"))
                            })?;
                            j += 3;
                            // Tolerate an explicit `MB/S` unit.
                            if is_word(sql, toks.get(j), "MB") {
                                j += 1;
                                if is_sym(toks.get(j), b'/') {
                                    j += 1;
                                }
                                if is_word(sql, toks.get(j), "S") {
                                    j += 1;
                                }
                            }
                            continue;
                        }
                        if is_word(sql, toks.get(j), "ALLOW") {
                            // LOW-3: `ALLOW` alone used to
                            // fall out of the clause loop and be
                            // re-parsed as a query alias
                            // (`SELECT 1 ALLOW`), silently accepting
                            // the junk word. It is a syntax error.
                            if !is_word(sql, toks.get(j + 1), "CORRUPT") {
                                return Err(Error::Parse(
                                    "BACKUP ... ALLOW must be followed by CORRUPT".to_string(),
                                ));
                            }
                            allow_corrupt = true;
                            j += 2;
                            continue;
                        }
                        break;
                    }
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(tok.end);
                    extras.backup = Some(BackupSpec {
                        dest,
                        incremental_from,
                        rate_limit_mb_s,
                        allow_corrupt,
                    });
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: "SELECT 1".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- VACUUM … (DELETE design §9; statement-start only) ----
                if upper == "VACUUM" && depth == 0 && i == 0 && extras.vacuum.is_none() {
                    let mut j = i + 1;
                    let mut full = false;
                    // Optional parenthesised options:
                    // (ANALYZE|VERBOSE|FULL [, ...]) — scan the
                    // group for FULL (PostgreSQL 16+ option form).
                    if is_sym(toks.get(j), b'(') {
                        let group_end = skip_balanced(&toks, j);
                        // `skip_balanced` returns `toks.len()` when the
                        // group is unbalanced — which is also the
                        // legitimate end of a group closing on the last
                        // token. Distinguish by the closing token: an
                        // unterminated group (e.g. `VACUUM (`) must
                        // error here, not slice `toks[j+1..end-1]` with
                        // start > end (L2-6 fuzz panic).
                        if group_end > toks.len()
                            || group_end <= j + 1
                            || !is_sym(toks.get(group_end - 1), b')')
                        {
                            return Err(Error::Parse("unterminated VACUUM options".to_string()));
                        }
                        if toks[j + 1..group_end.saturating_sub(1)]
                            .iter()
                            .any(|t| is_word(sql, Some(t), "FULL"))
                        {
                            full = true;
                        }
                        j = group_end;
                    }
                    // Bare option words: VACUUM [FULL] [ANALYZE|VERBOSE]
                    // in any order (legacy PostgreSQL shapes).
                    loop {
                        if is_word(sql, toks.get(j), "FULL") {
                            full = true;
                            j += 1;
                        } else if is_word(sql, toks.get(j), "ANALYZE")
                            || is_word(sql, toks.get(j), "VERBOSE")
                        {
                            j += 1;
                        } else {
                            break;
                        }
                    }
                    if is_word(sql, toks.get(j), "TABLE") {
                        j += 1;
                    }
                    let mut tables: Vec<String> = Vec::new();
                    loop {
                        if j >= toks.len() || is_sym(toks.get(j), b';') {
                            break;
                        }
                        if is_word(sql, toks.get(j), "FOR") {
                            break;
                        }
                        let name_tok = toks.get(j).copied().ok_or_else(|| {
                            Error::Parse("VACUUM expects a table name".to_string())
                        })?;
                        let mut part = ident_name(sql, &name_tok).ok_or_else(|| {
                            Error::Parse("VACUUM expects a table name".to_string())
                        })?;
                        j += 1;
                        while is_sym(toks.get(j), b'.') {
                            let nt = toks.get(j + 1).copied().ok_or_else(|| {
                                Error::Parse("VACUUM expects a table name".to_string())
                            })?;
                            part = ident_name(sql, &nt).ok_or_else(|| {
                                Error::Parse("VACUUM expects a table name".to_string())
                            })?;
                            j += 2;
                        }
                        tables.push(part);
                        if is_sym(toks.get(j), b',') {
                            j += 1;
                            if j >= toks.len() || is_sym(toks.get(j), b';') {
                                return Err(Error::Parse(
                                    "VACUUM table list ends with a comma".to_string(),
                                ));
                            }
                            continue;
                        }
                        break;
                    }
                    let mut date = None;
                    if is_word(sql, toks.get(j), "FOR") {
                        if !is_word(sql, toks.get(j + 1), "DATE") {
                            return Err(Error::Parse(
                                "VACUUM ... FOR must be followed by DATE".to_string(),
                            ));
                        }
                        let date_tok = toks.get(j + 2).copied().ok_or_else(|| {
                            Error::Parse("FOR DATE expects a date string literal".to_string())
                        })?;
                        if date_tok.kind != TokKind::Str {
                            return Err(Error::Parse(
                                "FOR DATE expects a date string literal like '2026-01-01'"
                                    .to_string(),
                            ));
                        }
                        let raw = unquote_string_token(tok_text(sql, &date_tok));
                        let dotted = raw.replace('-', ".");
                        let parsed = crate::types::Date::parse(&dotted).map_err(|_| {
                            Error::Parse(format!(
                                "invalid FOR DATE {raw:?} (expected 'YYYY-MM-DD')"
                            ))
                        })?;
                        date = Some(parsed);
                        j += 3;
                    }
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(tok.end);
                    extras.vacuum = Some(VacuumSpec { tables, date, full });
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: "SELECT 1".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- SAMPLE BY ----
                if upper == "SAMPLE" && is_word(sql, toks.get(i + 1), "BY") {
                    let Some(scope_id) = cur_scope else {
                        return Err(Error::Unsupported(
                            "SAMPLE BY is only allowed directly inside a SELECT".to_string(),
                        ));
                    };
                    let (interval_ns, calendar, mut j) = parse_sample_interval(sql, &toks, i + 2)?;
                    if calendar.is_none() && interval_ns <= 0 {
                        return Err(Error::Parse(
                            "SAMPLE BY interval must be positive".to_string(),
                        ));
                    }
                    if let Some(c) = calendar {
                        let n = match c {
                            SampleCalendar::Months(n)
                            | SampleCalendar::Years(n)
                            | SampleCalendar::Weeks(n) => n,
                        };
                        if n <= 0 {
                            return Err(Error::Parse(
                                "SAMPLE BY interval must be positive".to_string(),
                            ));
                        }
                    }
                    let mut fill = FillSpec::None;
                    let mut align_first = false;
                    let mut zone: Option<String> = None;
                    let mut offset_ns: i64 = 0;
                    let mut align_calendar_seen = false;
                    let mut offset_seen = false;
                    let mut from_wall_ns: Option<i64> = None;
                    let mut to_wall_ns: Option<i64> = None;
                    let mut seen_suffix = false;
                    // Optional FROM '…' TO '…' (only directly after
                    // the interval), then FILL(...) / ALIGN TO ... /
                    // TIME ZONE '…' / WITH OFFSET '…' clauses.
                    loop {
                        if is_word(sql, toks.get(j), "FROM") {
                            if seen_suffix || from_wall_ns.is_some() {
                                return Err(Error::Parse(
                                    "SAMPLE BY FROM ... TO ... must directly follow the SAMPLE BY interval"
                                        .to_string(),
                                ));
                            }
                            let (from_ns, after_from) =
                                parse_sample_timestamp(sql, &toks, j + 1, "FROM")?;
                            if !is_word(sql, toks.get(after_from), "TO") {
                                return Err(Error::Parse(
                                    "SAMPLE BY FROM requires a TO timestamp".to_string(),
                                ));
                            }
                            let (to_ns, after_to) =
                                parse_sample_timestamp(sql, &toks, after_from + 1, "TO")?;
                            if to_ns < from_ns {
                                return Err(Error::Parse(
                                    "TO timestamp must not be earlier than FROM timestamp"
                                        .to_string(),
                                ));
                            }
                            from_wall_ns = Some(from_ns);
                            to_wall_ns = Some(to_ns);
                            seen_suffix = true;
                            j = after_to;
                            continue;
                        }
                        if is_word(sql, toks.get(j), "FILL") && is_sym(toks.get(j + 1), b'(') {
                            let group_end = skip_balanced(&toks, j + 1);
                            let inner_from = j + 2;
                            let inner_to = group_end.saturating_sub(1);
                            if inner_from > inner_to || group_end > toks.len() {
                                return Err(Error::Parse(
                                    "unterminated FILL(...) clause".to_string(),
                                ));
                            }
                            fill = parse_fill(sql, &toks, inner_from, inner_to)?;
                            seen_suffix = true;
                            j = group_end;
                            continue;
                        }
                        if is_word(sql, toks.get(j), "ALIGN") && is_word(sql, toks.get(j + 1), "TO")
                        {
                            if is_word(sql, toks.get(j + 2), "CALENDAR") {
                                align_first = false;
                                align_calendar_seen = true;
                                seen_suffix = true;
                                j += 3;
                                continue;
                            }
                            if is_word(sql, toks.get(j + 2), "FIRST")
                                && is_word(sql, toks.get(j + 3), "OBSERVATION")
                            {
                                align_first = true;
                                align_calendar_seen = false;
                                seen_suffix = true;
                                j += 4;
                                continue;
                            }
                            return Err(Error::Unsupported(
                                "ALIGN TO must be CALENDAR or FIRST OBSERVATION".to_string(),
                            ));
                        }
                        if is_word(sql, toks.get(j), "TIME")
                            && is_word(sql, toks.get(j + 1), "ZONE")
                        {
                            if offset_seen {
                                return Err(Error::Parse(
                                    "SAMPLE BY TIME ZONE must precede WITH OFFSET".to_string(),
                                ));
                            }
                            let zt = toks.get(j + 2).copied().ok_or_else(|| {
                                Error::Parse("TIME ZONE requires a zone name".to_string())
                            })?;
                            let name = match zt.kind {
                                TokKind::Str => {
                                    let text = tok_text(sql, &zt);
                                    text.strip_prefix('\'')
                                        .and_then(|s| s.strip_suffix('\''))
                                        .unwrap_or(text)
                                        .replace("''", "'")
                                }
                                TokKind::Word => tok_text(sql, &zt).to_string(),
                                _ => {
                                    return Err(Error::Parse(
                                        "TIME ZONE requires a quoted zone name".to_string(),
                                    ))
                                }
                            };
                            crate::sql::tz::parse_zone(&name)?;
                            zone = Some(name);
                            seen_suffix = true;
                            j += 3;
                            continue;
                        }
                        if is_word(sql, toks.get(j), "WITH")
                            && is_word(sql, toks.get(j + 1), "OFFSET")
                        {
                            if !align_calendar_seen || align_first || offset_seen {
                                return Err(Error::Parse(
                                    "SAMPLE BY WITH OFFSET requires a preceding ALIGN TO CALENDAR"
                                        .to_string(),
                                ));
                            }
                            let ot = toks.get(j + 2).copied().ok_or_else(|| {
                                Error::Parse(
                                    "WITH OFFSET requires an offset string like '02:00'"
                                        .to_string(),
                                )
                            })?;
                            if ot.kind != TokKind::Str {
                                return Err(Error::Parse(
                                    "WITH OFFSET requires a quoted offset string like '02:00'"
                                        .to_string(),
                                ));
                            }
                            let text = unquote_string_token(tok_text(sql, &ot));
                            offset_ns = parse_offset_ns(&text)?;
                            offset_seen = true;
                            seen_suffix = true;
                            j += 3;
                            continue;
                        }
                        break;
                    }
                    if align_first && from_wall_ns.is_some() {
                        return Err(Error::Unsupported(
                            "ALIGN TO FIRST OBSERVATION is incompatible with FROM-TO".to_string(),
                        ));
                    }
                    // Align-first weeks are plain fixed-width buckets
                    // spaced from the first observation (the ISO
                    // Monday calendar grid applies only to calendar
                    // alignment), so fold them into the fixed path.
                    let (interval_ns, calendar) = if align_first {
                        match calendar {
                            Some(SampleCalendar::Weeks(n)) => {
                                let ns = n
                                    .checked_mul(7)
                                    .and_then(|d| d.checked_mul(crate::sql::value::NS_PER_DAY))
                                    .ok_or_else(|| {
                                        Error::Parse("SAMPLE BY interval is too large".to_string())
                                    })?;
                                (ns, None)
                            }
                            other => (interval_ns, other),
                        }
                    } else {
                        (interval_ns, calendar)
                    };
                    let _ = &mut j;
                    if extras
                        .samples
                        .insert(
                            scope_id,
                            SampleSpec {
                                interval_ns,
                                calendar,
                                fill,
                                align_first,
                                zone,
                                offset_ns,
                                from_wall_ns,
                                to_wall_ns,
                            },
                        )
                        .is_some()
                    {
                        return Err(Error::Unsupported(
                            "multiple SAMPLE BY clauses in one SELECT".to_string(),
                        ));
                    }
                    let start = tok.start;
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(sql.len());
                    edits.push(Edit {
                        start,
                        end,
                        replacement: " ".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- LATEST ON ----
                if upper == "LATEST" && is_word(sql, toks.get(i + 1), "ON") {
                    let Some(scope_id) = cur_scope else {
                        return Err(Error::Unsupported(
                            "LATEST ON is only allowed directly inside a SELECT".to_string(),
                        ));
                    };
                    let col_tok = toks.get(i + 2).copied().ok_or_else(|| {
                        Error::Parse("LATEST ON requires a timestamp column".to_string())
                    })?;
                    let ts_col = ident_name(sql, &col_tok).ok_or_else(|| {
                        Error::Parse("LATEST ON requires a timestamp column name".to_string())
                    })?;
                    let mut j = i + 3;
                    let mut partition_cols = Vec::new();
                    if is_word(sql, toks.get(j), "PARTITION") && is_word(sql, toks.get(j + 1), "BY")
                    {
                        j += 2;
                        loop {
                            let ct = toks.get(j).copied().ok_or_else(|| {
                                Error::Parse(
                                    "PARTITION BY requires at least one column".to_string(),
                                )
                            })?;
                            let name = ident_name(sql, &ct).ok_or_else(|| {
                                Error::Parse("PARTITION BY requires column names".to_string())
                            })?;
                            partition_cols.push(name);
                            j += 1;
                            if is_sym(toks.get(j), b',') {
                                j += 1;
                                continue;
                            }
                            break;
                        }
                    }
                    if extras
                        .latests
                        .insert(
                            scope_id,
                            LatestSpec {
                                ts_col,
                                partition_cols,
                            },
                        )
                        .is_some()
                    {
                        return Err(Error::Unsupported(
                            "multiple LATEST ON clauses in one SELECT".to_string(),
                        ));
                    }
                    let end = toks
                        .get(j.saturating_sub(1))
                        .map(|t| t.end)
                        .unwrap_or(sql.len());
                    edits.push(Edit {
                        start: tok.start,
                        end,
                        replacement: " ".to_string(),
                    });
                    i = j;
                    continue;
                }
                // ---- WINDOW JOIN ----
                if upper == "WINDOW" && is_word(sql, toks.get(i + 1), "JOIN") {
                    let Some(scope_id) = cur_scope else {
                        return Err(Error::Unsupported(
                            "WINDOW JOIN is only allowed in a FROM clause inside a SELECT"
                                .to_string(),
                        ));
                    };
                    let scan = scan_window_join(sql, &toks, i + 1)?;
                    let ord_entry = asof_ordinals.entry(scope_id).or_insert(0);
                    let ord = *ord_entry;
                    *ord_entry = ord + 1;
                    extras.window_joins.insert((scope_id, ord), scan.spec);
                    edits.push(Edit {
                        start: tok.start,
                        end: tok.end,
                        replacement: "ASOF".to_string(),
                    });
                    if !scan.native {
                        edits.push(Edit {
                            start: scan.insert_at,
                            end: scan.insert_at,
                            replacement: format!(" MATCH_CONDITION ({})", scan.cond),
                        });
                    }
                    if let Some((on_from, on_to)) = scan.on_span {
                        let start = toks.get(on_from).map(|t| t.start).unwrap_or(sql.len());
                        let end = toks
                            .get(on_to.saturating_sub(1))
                            .map(|t| t.end)
                            .unwrap_or(sql.len());
                        edits.push(Edit {
                            start,
                            end,
                            replacement: " ".to_string(),
                        });
                    }
                    for (ds, de) in scan.delete_spans {
                        let start = toks.get(ds).map(|t| t.start).unwrap_or(sql.len());
                        let end = toks
                            .get(de.saturating_sub(1))
                            .map(|t| t.end)
                            .unwrap_or(sql.len());
                        edits.push(Edit {
                            start,
                            end,
                            replacement: " ".to_string(),
                        });
                    }
                    i += 1;
                    continue;
                }
                // ---- ASOF JOIN / LT JOIN / SPLICE JOIN ----
                let is_asof = upper == "ASOF" && is_word(sql, toks.get(i + 1), "JOIN");
                let is_lt = upper == "LT" && is_word(sql, toks.get(i + 1), "JOIN");
                let is_splice = upper == "SPLICE" && is_word(sql, toks.get(i + 1), "JOIN");
                if is_asof || is_lt || is_splice {
                    let Some(scope_id) = cur_scope else {
                        return Err(Error::Unsupported(
                            "ASOF JOIN / LT JOIN / SPLICE JOIN is only allowed in a FROM \
                             clause inside a SELECT"
                                .to_string(),
                        ));
                    };
                    let scan = scan_asof(sql, &toks, i + 1)?;
                    let ord_entry = asof_ordinals.entry(scope_id).or_insert(0);
                    let ord = *ord_entry;
                    *ord_entry = ord + 1;
                    extras.asofs.insert(
                        (scope_id, ord),
                        AsofSpec {
                            tolerance_ns: scan.tolerance_ns,
                            strict: is_lt,
                            bare_cols: scan.bare_cols.clone(),
                            splice: is_splice,
                        },
                    );
                    if is_lt || is_splice {
                        edits.push(Edit {
                            start: tok.start,
                            end: tok.end,
                            replacement: "ASOF".to_string(),
                        });
                    }
                    if !scan.native {
                        edits.push(Edit {
                            start: scan.insert_at,
                            end: scan.insert_at,
                            replacement: format!(" MATCH_CONDITION ({})", scan.cond),
                        });
                    }
                    if let Some((on_from, on_to)) = scan.on_span {
                        let start = toks.get(on_from).map(|t| t.start).unwrap_or(sql.len());
                        let end = toks
                            .get(on_to.saturating_sub(1))
                            .map(|t| t.end)
                            .unwrap_or(sql.len());
                        edits.push(Edit {
                            start,
                            end,
                            replacement: " ".to_string(),
                        });
                    }
                    if let Some((tol_from, tol_to)) = scan.tol_span {
                        let start = toks.get(tol_from).map(|t| t.start).unwrap_or(sql.len());
                        let end = toks
                            .get(tol_to.saturating_sub(1))
                            .map(|t| t.end)
                            .unwrap_or(sql.len());
                        edits.push(Edit {
                            start,
                            end,
                            replacement: " ".to_string(),
                        });
                    }
                    i += 1;
                    continue;
                }
            }
            _ => {}
        }
        i += 1;
    }

    // Apply edits in order, skipping any that fall inside an already
    // applied span (e.g. a SAMPLE BY removal inside a deleted ON).
    edits.sort_by_key(|e| (e.start, e.end));
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    for edit in &edits {
        if edit.start < cursor {
            continue;
        }
        if edit.start > sql.len() || edit.end > sql.len() || edit.end < edit.start {
            continue;
        }
        out.push_str(sql.get(cursor..edit.start).unwrap_or(""));
        out.push_str(&edit.replacement);
        cursor = edit.end;
    }
    out.push_str(sql.get(cursor..).unwrap_or(""));
    Ok(Preparsed { sql: out, extras })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keywords_in_strings_and_comments_ignored() {
        let sql = "SELECT 'SAMPLE BY 1m ASOF JOIN' /* LATEST ON x */ FROM t -- SAMPLE BY 1h\n";
        let p = preparse(sql).expect("preparse");
        assert!(p.extras.samples.is_empty());
        assert!(p.extras.latests.is_empty());
        assert!(p.extras.asofs.is_empty());
        assert_eq!(p.sql, sql);
    }

    #[test]
    fn quoted_identifiers_ignored() {
        let p = preparse("SELECT \"sample by\" FROM t").expect("preparse");
        assert!(p.extras.samples.is_empty());
    }

    #[test]
    fn sample_by_extracted_and_removed() {
        let p = preparse(
            "SELECT sym, avg(px) FROM trades SAMPLE BY 1m FILL(NULL) ALIGN TO FIRST OBSERVATION",
        )
        .expect("preparse");
        assert_eq!(p.extras.samples.len(), 1);
        let s = p.extras.samples.values().next().expect("one sample");
        assert_eq!(s.interval_ns, 60 * 1_000_000_000);
        assert_eq!(s.fill, FillSpec::Null);
        assert!(s.align_first);
        assert!(!p.sql.to_ascii_uppercase().contains("SAMPLE BY"));
    }

    #[test]
    fn latest_on_extracted() {
        let p = preparse("SELECT * FROM trades LATEST ON ts PARTITION BY sym, qty WHERE px > 1")
            .expect("preparse");
        assert_eq!(p.extras.latests.len(), 1);
        let l = p.extras.latests.values().next().expect("one latest");
        assert_eq!(l.ts_col, "ts");
        assert_eq!(l.partition_cols, ["sym", "qty"]);
        assert!(p.sql.contains("WHERE px > 1"));
    }

    #[test]
    fn asof_rewritten_to_match_condition() {
        let p = preparse("SELECT * FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 10s WHERE t.px > 1")
            .expect("preparse");
        assert_eq!(p.extras.asofs.len(), 1);
        let a = p.extras.asofs.values().next().expect("one asof");
        assert_eq!(a.tolerance_ns, Some(10 * 1_000_000_000));
        assert!(!a.strict);
        assert!(
            p.sql.contains("MATCH_CONDITION (t.sym = q.sym)"),
            "{}",
            p.sql
        );
        assert!(!p.sql.contains("TOLERANCE"));
    }

    #[test]
    fn lt_join_rewritten_strict() {
        let p = preparse("SELECT * FROM t LT JOIN q ON (t.sym = q.sym)").expect("preparse");
        assert!(p.extras.asofs.values().next().expect("one asof").strict);
        assert!(p.sql.contains("ASOF JOIN q MATCH_CONDITION"));
    }

    #[test]
    fn splice_join_rewritten_to_asof_match_condition() {
        let p = preparse(
            "SELECT * FROM trades t SPLICE JOIN quotes q ON (t.sym = q.sym) WHERE t.px > 1",
        )
        .expect("preparse splice");
        let a = p.extras.asofs.values().next().expect("one splice spec");
        assert!(a.splice, "spec must mark SPLICE JOIN");
        assert!(!a.strict);
        assert!(
            p.sql.contains("MATCH_CONDITION (t.sym = q.sym)"),
            "{}",
            p.sql
        );
        assert!(!p.sql.to_ascii_uppercase().contains("SPLICE"), "{}", p.sql);
        // Unkeyed form and bare-expression ON both rewrite.
        let p = preparse("SELECT * FROM t SPLICE JOIN q").expect("preparse unkeyed");
        assert!(p.extras.asofs.values().next().expect("spec").splice);
        assert!(p.sql.contains("MATCH_CONDITION (TRUE)"), "{}", p.sql);
        // String literals mentioning SPLICE JOIN are untouched.
        let p = preparse("SELECT 'SPLICE JOIN q ON (x)' FROM t").expect("preparse literal");
        assert!(p.extras.asofs.is_empty());
        assert!(p.sql.contains("'SPLICE JOIN q ON (x)'"), "{}", p.sql);
        // Outside a FROM the clause is refused clearly.
        assert!(preparse("SPLICE JOIN q").is_err());
    }

    #[test]
    fn window_join_rewritten_to_asof_match_condition() {
        let p = preparse(
            "SELECT t.ts, COUNT(*) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
             RANGE BETWEEN 30s PRECEDING AND 1m FOLLOWING WJ WHERE t.px > 1",
        )
        .expect("preparse");
        assert_eq!(p.extras.window_joins.len(), 1);
        let w = p
            .extras
            .window_joins
            .values()
            .next()
            .expect("one window join");
        assert_eq!(w.lo_offset_ns, Some(-30 * 1_000_000_000));
        assert_eq!(w.hi_offset_ns, Some(60 * 1_000_000_000));
        assert!(w.prevailing);
        assert_eq!(w.left_time_text, None);
        assert!(
            p.sql
                .contains("ASOF JOIN quotes q MATCH_CONDITION (t.sym = q.sym)"),
            "{}",
            p.sql
        );
        assert!(!p.sql.contains("WINDOW"), "{}", p.sql);
        assert!(!p.sql.contains("RANGE BETWEEN"), "{}", p.sql);
        assert!(!p.sql.contains(" WJ"), "{}", p.sql);
    }

    #[test]
    fn window_join_wj1_and_unbounded_bounds() {
        let p = preparse(
            "SELECT * FROM t WINDOW JOIN q RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW WJ1",
        )
        .expect("preparse");
        let w = p
            .extras
            .window_joins
            .values()
            .next()
            .expect("one window join");
        assert_eq!(w.lo_offset_ns, None);
        assert_eq!(w.hi_offset_ns, Some(0));
        assert!(!w.prevailing);
        assert!(p.sql.contains("MATCH_CONDITION (TRUE)"), "{}", p.sql);
    }

    #[test]
    fn window_join_time_texts_split() {
        let p = preparse(
            "SELECT * FROM t WINDOW JOIN q ON (t.sym = q.sym) \
             TIME (t.ts + INTERVAL '1' SECOND, q.ts) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING",
        )
        .expect("preparse");
        let w = p
            .extras
            .window_joins
            .values()
            .next()
            .expect("one window join");
        assert_eq!(
            w.left_time_text.as_deref(),
            Some("t.ts + INTERVAL '1' SECOND")
        );
        assert_eq!(w.right_time_text.as_deref(), Some("q.ts"));
        assert!(w.prevailing, "WJ is the default mode");
    }

    #[test]
    fn window_join_malformed_range_rejected() {
        // lo > hi
        assert!(preparse(
            "SELECT * FROM t WINDOW JOIN q RANGE BETWEEN 1m FOLLOWING AND 30s PRECEDING"
        )
        .is_err());
        // missing RANGE entirely
        assert!(preparse("SELECT * FROM t WINDOW JOIN q ON (t.sym = q.sym)").is_err());
        // bad bound shape
        assert!(
            preparse("SELECT * FROM t WINDOW JOIN q RANGE BETWEEN 30s AND 1m FOLLOWING").is_err()
        );
        // duplicate mode words
        assert!(preparse(
            "SELECT * FROM t WINDOW JOIN q RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING WJ WJ1"
        )
        .is_err());
    }

    #[test]
    fn window_join_keywords_in_strings_ignored() {
        let p = preparse("SELECT 'WINDOW JOIN q RANGE BETWEEN' FROM t WHERE x = 'WJ1'")
            .expect("preparse");
        assert!(
            p.extras.window_joins.is_empty(),
            "{:?}",
            p.extras.window_joins
        );
    }

    #[test]
    fn scope_keyed_asofs_inner_before_outer() {
        // The projection subquery's ASOF textually precedes the outer
        // FROM ASOF; scope keying must keep them apart: outer scope 0
        // tolerance 3s, inner scope 1 tolerance 7s.
        let p = preparse(
            "SELECT (SELECT y.px FROM trades x ASOF JOIN quotes y ON (x.sym = y.sym) TOLERANCE 7s LIMIT 1) \
             FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 3s",
        )
        .expect("preparse");
        assert_eq!(p.extras.asofs.len(), 2);
        assert_eq!(
            p.extras.asofs.get(&(0, 0)).map(|a| a.tolerance_ns),
            Some(Some(3 * 1_000_000_000))
        );
        assert_eq!(
            p.extras.asofs.get(&(1, 0)).map(|a| a.tolerance_ns),
            Some(Some(7 * 1_000_000_000))
        );
    }

    #[test]
    fn interval_in_bare_form_marked_not_rewritten() {
        // The pre-parser only marks the bare form; the planner decides
        // from the LHS type (issues #275/#276). No range text appears.
        let p = preparse("SELECT * FROM trades WHERE ts IN '2026-12-11'").expect("preparse");
        assert!(
            p.sql.contains("ts IN (__interval_in_257 '2026-12-11')"),
            "{}",
            p.sql
        );
        assert!(!p.sql.contains(">="), "{}", p.sql);
        // NOT IN keeps its negation outside the marked operand.
        let p = preparse("SELECT * FROM trades WHERE ts NOT IN '2026-12-11'").expect("preparse");
        assert!(
            p.sql.contains("ts NOT IN (__interval_in_257 '2026-12-11')"),
            "{}",
            p.sql
        );
        // A trailing cast belongs to the operand: unmarked wrap.
        let p =
            preparse("SELECT * FROM trades WHERE ts IN '2026-12-11'::timestamp").expect("preparse");
        assert!(
            p.sql.contains("ts IN ('2026-12-11'::timestamp)"),
            "{}",
            p.sql
        );
        assert!(!p.sql.contains(INTERVAL_IN_MARKER), "{}", p.sql);
        // A trailing concatenation chain is wrapped with the marker
        // folded on its first literal (planner folds pure literals).
        let p = preparse("SELECT * FROM trades WHERE ts IN '2026-12-11' || ''").expect("preparse");
        assert!(
            p.sql
                .contains("ts IN (__interval_in_257 '2026-12-11' || '')"),
            "{}",
            p.sql
        );
        // Composes after other conjuncts without swallowing them,
        // and before a following comparison.
        let p = preparse(
            "SELECT * FROM trades WHERE sym = 'AAPL' AND ts IN '2026-12-11;1d' ORDER BY ts",
        )
        .expect("preparse");
        assert!(
            p.sql
                .contains("sym = 'AAPL' AND ts IN (__interval_in_257 '2026-12-11;1d')"),
            "{}",
            p.sql
        );
        assert!(p.sql.contains("ORDER BY ts"), "{}", p.sql);
        let p =
            preparse("SELECT * FROM trades WHERE ts IN '2026-12-11' = false").expect("preparse");
        assert!(
            p.sql
                .contains("ts IN (__interval_in_257 '2026-12-11') = false"),
            "{}",
            p.sql
        );
        // The interval range itself is a planner-time parse.
        let (lo, hi) = parse_interval_literal("2026-12").expect("month range");
        assert_eq!(hi - lo, 31 * NS_PER_DAY);
        let (lo, hi) = parse_interval_literal("2026-12-11").expect("day range");
        assert_eq!(hi - lo, NS_PER_DAY);
    }

    #[test]
    fn interval_in_refusals_and_untouched_lists() {
        // Invalid calendar dates / duration shapes are refused by the
        // planner-time interval parse (only reached for a timestamp
        // LHS; a text LHS compares by equality instead).
        for lit in [
            "2026-13-01",
            "2026-02-30",
            "2023-02-29",
            "2026-12-32",
            "junk",
            "",
            "2026-12-11;500ms",
            "2026-12-11;1us",
            "2026-12-11;1min",
            "2026-12-11;1D",
            "2026-12-11;1 day",
            "2026-12-11;1d;3",
            "2026-12-11;1mo",
        ] {
            assert!(
                parse_interval_literal(lit).is_err(),
                "{lit} must be refused"
            );
        }
        // Standard IN lists keep their meaning untouched.
        let p = preparse("SELECT * FROM trades WHERE sym IN ('AAPL', 'MSFT')").expect("preparse");
        assert!(p.sql.contains("sym IN ('AAPL', 'MSFT')"), "{}", p.sql);
        let p = preparse("SELECT * FROM trades WHERE ts IN ('2026-12-11', '2026-12-12')")
            .expect("preparse");
        assert!(
            p.sql.contains("IN ('2026-12-11', '2026-12-12')"),
            "{}",
            p.sql
        );
        // POSITION('<substr>' IN '<string>') keeps its IN separator,
        // plain and with a parenthesised LHS (issues #275).
        let p = preparse("SELECT POSITION('ll' IN 'hello')").expect("preparse");
        assert!(p.sql.contains("POSITION('ll' IN 'hello')"), "{}", p.sql);
        let p = preparse("SELECT POSITION(('ll') IN 'hello')").expect("preparse");
        assert!(p.sql.contains("POSITION(('ll') IN 'hello')"), "{}", p.sql);
        assert!(!p.sql.contains(INTERVAL_IN_MARKER), "{}", p.sql);
        // IN-literal text inside a string literal is not rewritten,
        // and dollar-quoted bodies are opaque string tokens.
        let p =
            preparse("SELECT * FROM trades WHERE note = 'ts IN ''2026-12-11'''").expect("preparse");
        assert!(p.sql.contains("note = 'ts IN ''2026-12-11'''"), "{}", p.sql);
        let sql = "SELECT $$ WHERE ts IN '2026-12-11' $$ AS s";
        let p = preparse(sql).expect("preparse");
        assert_eq!(p.sql, sql);
        let sql = "SELECT $tag$ts IN '2026-12-11'$tag$ AS s";
        let p = preparse(sql).expect("preparse");
        assert_eq!(p.sql, sql);
    }

    #[test]
    fn asof_bare_column_on_captured() {
        let p = preparse("SELECT * FROM trades t ASOF JOIN quotes q ON (sym)").expect("preparse");
        assert_eq!(
            p.extras.asofs.get(&(0, 0)).map(|a| a.bare_cols.clone()),
            Some(vec!["sym".to_string()])
        );
        assert!(p.sql.contains("MATCH_CONDITION (TRUE)"), "{}", p.sql);
        // Two-column and paren-less bare forms, LT included.
        let p =
            preparse("SELECT * FROM trades t ASOF JOIN quotes q ON (sym, s2)").expect("preparse");
        assert_eq!(
            p.extras.asofs.get(&(0, 0)).map(|a| a.bare_cols.clone()),
            Some(vec!["sym".to_string(), "s2".to_string()])
        );
        let p = preparse("SELECT * FROM trades t LT JOIN quotes q ON sym").expect("preparse");
        let spec = p.extras.asofs.get(&(0, 0)).expect("spec");
        assert_eq!(spec.bare_cols, vec!["sym".to_string()]);
        assert!(spec.strict);
        // Qualified form stays a plain condition (no bare list).
        let p = preparse("SELECT * FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym)")
            .expect("preparse");
        assert!(p
            .extras
            .asofs
            .get(&(0, 0))
            .expect("spec")
            .bare_cols
            .is_empty());
        assert!(
            p.sql.contains("MATCH_CONDITION (t.sym = q.sym)"),
            "{}",
            p.sql
        );
        // A boolean-constant ON is not a bare column.
        let p = preparse("SELECT * FROM trades t ASOF JOIN quotes q ON (TRUE)").expect("preparse");
        assert!(p
            .extras
            .asofs
            .get(&(0, 0))
            .expect("spec")
            .bare_cols
            .is_empty());
    }

    #[test]
    fn truncations_never_panic() {
        let samples = [
            "SELECT sym, avg(px) FROM trades SAMPLE BY 1m FILL(NULL) ALIGN TO FIRST OBSERVATION",
            "SELECT * FROM trades LATEST ON ts PARTITION BY sym",
            "SELECT * FROM t ASOF JOIN q ON (t.sym = q.sym AND t.qty > 1) TOLERANCE 500ms WHERE x = 'a''b'",
            "SELECT * FROM (SELECT * FROM t SAMPLE BY 1h) s ASOF JOIN q ON (s.sym = q.sym)",
            "SELECT * FROM trades WHERE ts IN '2026-12-11;1M' AND ts NOT IN '2026-12-25;2d'",
            "SELECT * FROM trades t ASOF JOIN quotes q ON (sym, s2) TOLERANCE 1h",
        ];
        for sql in samples {
            for cut in 0..sql.len() {
                let truncated = &sql[..cut];
                let _ = preparse(truncated);
            }
            // Deleting each byte in turn must also be panic-free.
            for cut in 0..sql.len() {
                let mut mutated = sql.to_string();
                mutated.remove(cut);
                let _ = preparse(&mutated);
            }
        }
    }

    #[test]
    fn misplaced_sample_by_rejected() {
        assert!(preparse("SAMPLE BY 1m").is_err());
        assert!(preparse("SELECT * FROM t WHERE (x SAMPLE BY 1m)").is_err());
    }

    #[test]
    fn custom_alter_forms_extracted() {
        let p = preparse("ALTER TABLE trades COPY COLUMN px TO px2").expect("preparse");
        assert_eq!(
            p.extras.alter,
            Some(AlterSpec {
                table: "trades".to_string(),
                action: AlterSpecAction::CopyColumn {
                    src: "px".to_string(),
                    dst: "px2".to_string(),
                },
            })
        );
        assert_eq!(p.sql, "SELECT 1");

        let p = preparse("ALTER TABLE ONLY public.trades REORDER COLUMNS (sym, ts, px)")
            .expect("preparse");
        assert_eq!(
            p.extras.alter,
            Some(AlterSpec {
                table: "trades".to_string(),
                action: AlterSpecAction::ReorderColumns {
                    cols: vec!["sym".to_string(), "ts".to_string(), "px".to_string()],
                },
            })
        );

        let p = preparse("alter table t repair partitions").expect("preparse");
        assert_eq!(
            p.extras.alter.map(|a| a.action),
            Some(AlterSpecAction::RepairPartitions)
        );

        let p = preparse("ALTER TABLE t SET SORTED ts").expect("preparse");
        assert_eq!(
            p.extras.alter.map(|a| a.action),
            Some(AlterSpecAction::SetSorted {
                column: "ts".to_string(),
                on: true,
            })
        );

        let p = preparse("ALTER TABLE t DROP CLUSTERED sym;").expect("preparse");
        assert_eq!(
            p.extras.alter.map(|a| a.action),
            Some(AlterSpecAction::SetClustered {
                column: "sym".to_string(),
                on: false,
            })
        );
        assert_eq!(p.sql, "SELECT 1;");
    }

    #[test]
    fn standard_alter_not_claimed() {
        // Standard forms fall through to sqlparser + the planner.
        for sql in [
            "ALTER TABLE t ADD COLUMN c LONG",
            "ALTER TABLE t DROP COLUMN c",
            "ALTER TABLE t ALTER COLUMN c SET DEFAULT 1",
            "ALTER TABLE t ALTER COLUMN c TYPE DOUBLE",
            "ALTER TABLE t RENAME TO t2",
            "ALTER TABLE t RENAME COLUMN a TO b",
        ] {
            let p = preparse(sql).expect("preparse");
            assert_eq!(p.extras.alter, None, "claimed unexpectedly: {sql}");
            assert_eq!(p.sql, sql);
        }
    }

    #[test]
    fn malformed_custom_alter_is_parse_error() {
        // Once a custom head matches, a malformed tail is a parse
        // error here, not a confusing sqlparser error later.
        for sql in [
            "ALTER TABLE t COPY COLUMN a",
            "ALTER TABLE t COPY COLUMN a b",
            "ALTER TABLE t REORDER COLUMNS (a, b",
            "ALTER TABLE t SET SORTED",
            "ALTER TABLE t REPAIR PARTITIONS NOW",
        ] {
            assert!(
                matches!(preparse(sql).map(|_| ()), Err(Error::Parse(_))),
                "expected Parse error for {sql:?}"
            );
        }
    }

    #[test]
    fn alter_using_stripped_and_queued() {
        // GenericDialect cannot parse ALTER ... TYPE ... USING ...,
        // so the pre-parser strips the clause and queues its text.
        let p = preparse(
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 2, DROP COLUMN x",
        )
        .expect("preparse");
        assert_eq!(p.extras.alter_usings, vec!["n * 2".to_string()]);
        assert!(!p.sql.to_ascii_uppercase().contains("USING"));
        assert!(p.sql.contains("DROP COLUMN x"), "sql: {}", p.sql);
        // No stripping outside ALTER TABLE ... TYPE segments.
        let p = preparse("SELECT * FROM a JOIN b USING (id)").expect("preparse");
        assert!(p.extras.alter_usings.is_empty());
        assert!(p.sql.contains("USING (id)"), "sql: {}", p.sql);
    }
}
