//! PostgreSQL-compatibility layer for the SQL engine: parameter
//! substitution (`$1..` / `?` placeholders as typed literal AST nodes),
//! PG-ism rewrites (regex operators via planner handling, `COLLATE`
//! unwrapping, `= ANY(array)` to `IN`, `::regclass` resolution,
//! `current_user`-style keywords), plan-only `prepare`/describe, and
//! live virtual `pg_catalog` / `information_schema` tables built from
//! the engine catalog.
//!
//! Parameter values are substituted as typed AST literal nodes — never
//! by SQL string concatenation — so client input cannot change the
//! shape of the parsed statement.

use std::collections::HashSet;
use std::sync::Arc;

use sqlparser::ast as sast;

use crate::error::{Error, Result};
use crate::types::{ColumnDef, ColumnDefault, ColumnType};

use super::catalog::{SymSnapshot, TableHandle};
use super::pg_catalog_schema::{CATALOG_COLUMNS, CATALOG_NAMES};
use super::plan::LogicalPlan;
use super::value::{format_float, format_timestamp_ns, QueryResult, SqlType, Value};

/// One described result column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultColumnDesc {
    /// Output column name.
    pub name: String,
    /// Output column type.
    pub ty: SqlType,
}

/// Result of [`Engine::prepare`]: parameter count/types plus the
/// planned output columns (empty for non-SELECT statements).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prepared {
    /// Number of parameters (`max $n`, or the count of `?`).
    pub param_count: usize,
    /// Per-parameter client type OIDs (`None` = unknown/inferred),
    /// padded to `param_count`.
    pub param_types: Vec<Option<u32>>,
    /// Output columns for `SELECT` (empty otherwise).
    pub result_columns: Vec<ResultColumnDesc>,
}

// PostgreSQL type OIDs used as substitution hints.
const OID_BOOL: u32 = 16;
const OID_INT2: u32 = 21;
const OID_INT4: u32 = 23;
const OID_INT8: u32 = 20;
#[allow(dead_code)]
const OID_OID: u32 = 26;
const OID_FLOAT4: u32 = 700;
const OID_FLOAT8: u32 = 701;
const OID_TEXT: u32 = 25;
const OID_VARCHAR: u32 = 1043;
const OID_BPCHAR: u32 = 1042;
const OID_TIMESTAMP: u32 = 1114;
const OID_TIMESTAMPTZ: u32 = 1184;
const OID_DATE: u32 = 1082;
const OID_TIME: u32 = 1083;
const OID_INTERVAL: u32 = 1186;
const OID_NUMERIC: u32 = 1700;
const OID_UUID: u32 = 2950;

fn is_int_oid(oid: Option<u32>) -> bool {
    matches!(
        oid,
        Some(OID_INT2) | Some(OID_INT4) | Some(OID_INT8) | Some(OID_OID)
    )
}

fn is_float_oid(oid: Option<u32>) -> bool {
    matches!(oid, Some(OID_FLOAT4) | Some(OID_FLOAT8))
}

fn is_text_oid(oid: Option<u32>) -> bool {
    matches!(
        oid,
        Some(OID_TEXT) | Some(OID_VARCHAR) | Some(OID_BPCHAR) | Some(19)
    )
}

fn is_ts_oid(oid: Option<u32>) -> bool {
    matches!(
        oid,
        Some(OID_TIMESTAMP) | Some(OID_TIMESTAMPTZ) | Some(OID_DATE)
    )
}

/// Namespace OIDs for the virtual catalogs.
pub(crate) const NS_PG_CATALOG: i64 = 11;
pub(crate) const NS_PUBLIC: i64 = 2200;
pub(crate) const NS_INFO_SCHEMA: i64 = 16385;

/// User-table OIDs are derived from a stable FNV-1a hash of the table
/// name into `[USER_OID_BASE, USER_OID_BASE + USER_OID_RANGE)`, with
/// linear probing (in sorted-name order) to resolve collisions within
/// the current table set. A table's oid therefore stays the same while
/// it exists, regardless of other tables being created/dropped, and
/// always fits in an unsigned 32-bit PostgreSQL oid. The range avoids
/// built-in type oids (< 16384), namespace oids (11 / 2200 / 16385),
/// the `pg_database` oid (16384) and the virtual-catalog range
/// (100000+). `0` denotes an unknown table.
pub(crate) const USER_OID_BASE: i64 = 20_000;
const USER_OID_RANGE: i64 = 80_000;

fn fnv1a_oid(name: &str) -> i64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    USER_OID_BASE + (h % USER_OID_RANGE as u64) as i64
}

/// Overflow segments for the probed OID classes below. Each class
/// keeps its historical primary range (so a non-colliding object's
/// OID is unchanged) and, only when probing wraps a full primary
/// range, spills into its own disjoint segment here. Segments sit
/// well above every historical range (tables 20k, virtual catalogs
/// 100k/200k, sequences 300k, constraints/backing/secondary/views/
/// attrdef/functions 400k-1M) and far below the unsigned 32-bit
/// PostgreSQL oid limit; they never overlap each other. Total
/// capacity per class is the primary range plus 2,000,000 slots.
pub(crate) const OID_OVERFLOW_TABLES: (i64, i64) = (10_000_000, 12_000_000);
pub(crate) const OID_OVERFLOW_CONSTRAINTS: (i64, i64) = (12_000_000, 14_000_000);
pub(crate) const OID_OVERFLOW_BACKING_INDEXES: (i64, i64) = (14_000_000, 16_000_000);
pub(crate) const OID_OVERFLOW_SECONDARY_INDEXES: (i64, i64) = (16_000_000, 18_000_000);
pub(crate) const OID_OVERFLOW_VIEWS: (i64, i64) = (18_000_000, 20_000_000);
pub(crate) const OID_OVERFLOW_ATTRDEF: (i64, i64) = (20_000_000, 22_000_000);
pub(crate) const OID_OVERFLOW_FUNCTIONS: (i64, i64) = (22_000_000, 24_000_000);

/// Base of the positional `pg_auth_members.oid` counter. Membership
/// rows are not persisted (they are renumbered from this base on
/// every catalog build), so the counter may move freely; it starts
/// at 24_000_000, just above the function overflow segment
/// `[22M, 24M)`, disjoint from every other OID class including the
/// synthetic type input/output fallback at 1_000_000+. It previously
/// started at 900_000, inside the function class `[900k, 1M)`, so a
/// membership row and a user function could share an OID.
pub(crate) const AUTH_MEMBERS_OID_BASE: i64 = 24_000_000;

/// Deterministic collision-free OID assignment for one object class.
///
/// `items` pairs each object's identity key with its historical
/// primary candidate OID. Assignment is a pure function of the
/// object set (independent of creation/enumeration order), so the
/// same schema yields the same OIDs on every engine, after
/// restart, backup/restore and leader change:
///
/// 1. Objects whose primary candidate is unique in the set keep
///    it, unconditionally (their slots are reserved first, so a
///    probing chain from a colliding group can never steal a
///    non-colliding object's historical OID).
/// 2. The remaining colliding objects are processed in sorted key
///    order: the first member of each candidate group keeps the
///    candidate, later members linear-probe (+1, wrapping inside
///    `[lo, hi)`, skipping reserved slots) to the next free slot;
///    a full primary range spills into `[ov_lo, ov_hi)` in
///    increasing order.
///
/// Duplicate keys keep the first assignment in sorted order. If
/// both ranges are exhausted the primary candidate is returned as
/// a last resort (a duplicate, never a hang); capacities above
/// make that unreachable in practice.
pub(crate) fn assign_class_oids<K: Ord + Eq + std::hash::Hash>(
    mut items: Vec<(K, i64)>,
    lo: i64,
    hi: i64,
    ov_lo: i64,
    ov_hi: i64,
) -> std::collections::HashMap<K, i64> {
    items.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    items.dedup_by(|a, b| a.0 == b.0);
    let mut used: std::collections::HashSet<i64> =
        std::collections::HashSet::with_capacity(items.len());
    let mut out: std::collections::HashMap<K, i64> =
        std::collections::HashMap::with_capacity(items.len());
    // Pass 1: reserve the primary candidate of every object whose
    // candidate is unique in the set.
    let mut primary_counts: std::collections::HashMap<i64, usize> =
        std::collections::HashMap::with_capacity(items.len());
    for (_, primary) in &items {
        *primary_counts
            .entry((*primary).clamp(lo, hi - 1))
            .or_insert(0) += 1;
    }
    let mut colliding: Vec<(K, i64)> = Vec::new();
    for (key, primary) in items {
        let start = primary.clamp(lo, hi - 1);
        if primary_counts[&start] == 1 {
            used.insert(start);
            out.insert(key, start);
        } else {
            colliding.push((key, start));
        }
    }
    // Pass 2: colliding groups in sorted key order (items were
    // sorted above, and `colliding` preserves that order). The
    // first member of a group takes the candidate; later members
    // probe forward to a slot that is neither used nor reserved.
    let mut ov_hint = ov_lo;
    for (key, start) in colliding {
        let mut cand = start;
        while used.contains(&cand) {
            cand += 1;
            if cand >= hi {
                cand = lo;
            }
            if cand == start {
                break;
            }
        }
        if used.contains(&cand) {
            // Primary range exhausted: scan the overflow segment
            // from a monotone hint (used slots only grow).
            let ov_start = ov_hint;
            let mut ocand = ov_hint;
            loop {
                if !used.contains(&ocand) {
                    break;
                }
                ocand += 1;
                if ocand >= ov_hi {
                    ocand = ov_lo;
                }
                if ocand == ov_start {
                    break;
                }
            }
            if used.contains(&ocand) {
                cand = start;
            } else {
                cand = ocand;
                ov_hint = ocand + 1;
                if ov_hint >= ov_hi {
                    ov_hint = ov_lo;
                }
            }
        }
        used.insert(cand);
        out.insert(key, cand);
    }
    out
}

/// Assign collision-free user-table oids for `names` (any order; the
/// assignment is deterministic in sorted-name order).
fn assign_user_oids(names: &[String]) -> std::collections::HashMap<String, i64> {
    // Key by the lowercased lookup name: quoted mixed-case tables keep
    // their spelling for display, but catalog lookups are case-insensitive.
    let items: Vec<(String, i64)> = names
        .iter()
        .map(|n| {
            let key = n.to_ascii_lowercase();
            let primary = fnv1a_oid(&key);
            (key, primary)
        })
        .collect();
    assign_class_oids(
        items,
        USER_OID_BASE,
        USER_OID_BASE + USER_OID_RANGE,
        OID_OVERFLOW_TABLES.0,
        OID_OVERFLOW_TABLES.1,
    )
}

/// Stable OID for a user table (see [`assign_user_oids`]). `0` when the
/// table is unknown.
pub fn table_oid(engine: &crate::Engine, name: &str) -> i64 {
    let key = name
        .rsplit('.')
        .next()
        .unwrap_or(name)
        .trim_matches('"')
        .to_ascii_lowercase();
    let names = user_table_names(engine);
    if let Some(oid) = assign_user_oids(&names).get(&key) {
        return *oid;
    }
    virtual_oid(&key)
}

/// Lowercased user-table names in catalog (sorted) order.
pub(crate) fn user_table_names(engine: &crate::Engine) -> Vec<String> {
    let catalog = match engine.catalog().read() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    catalog
        .keys()
        .filter(|k| !is_virtual_name(k.as_str()))
        .cloned()
        .collect()
}

impl crate::Engine {
    /// Plan-only preparation: counts parameters and resolves output
    /// columns without executing. `SELECT` against catalog tables
    /// works because virtual catalogs are refreshed first when the
    /// SQL mentions them.
    pub fn prepare(&self, sql: &str) -> Result<Prepared> {
        self.prepare_typed(sql, &[])
    }

    /// Parameter count/types for a statement WITHOUT planning it:
    /// parse, count placeholders, then run the same cast/column
    /// inference `prepare_typed` performs. The wire layer calls this
    /// at Parse time on every statement; a full `prepare_typed`
    /// (substitute + rewrite + plan, up to six modes) there made
    /// pipelined parameterized execution (executemany) several
    /// times slower than main, which does not prepare at Parse.
    /// `Prepared.param_types` is exactly these inferred hints, so
    /// the results are interchangeable for ParameterDescription
    /// and binary parameter decoding. `None` when the statement
    /// does not parse (or exceeds the placeholder cap); callers
    /// fall back to the client-supplied hints.
    pub fn inferred_param_count_types(
        &self,
        sql: &str,
        param_oids: &[Option<u32>],
    ) -> Option<(usize, Vec<Option<u32>>)> {
        let (stmt, _) = self.parse_one(sql).ok()?;
        self.inferred_param_count_types_parsed(&stmt, param_oids)
    }

    /// [`Self::inferred_param_count_types`] for a statement the caller
    /// has already parsed (the pgwire Parse path parses once for
    /// validation, then infers; re-parsing there cost a full sqlparser
    /// pass per unnamed-protocol execution for point selects
    /// regression measured −9.2% ops vs pristine main).
    pub fn inferred_param_count_types_parsed(
        &self,
        stmt: &sast::Statement,
        param_oids: &[Option<u32>],
    ) -> Option<(usize, Vec<Option<u32>>)> {
        let param_count = placeholder_count(stmt);
        if param_count > MAX_PLACEHOLDER_PARAMS {
            return None;
        }
        let mut hints: Vec<Option<u32>> = (0..param_count)
            .map(|i| param_oids.get(i).copied().flatten())
            .collect();
        infer_param_types(stmt, self, &mut hints);
        Some((param_count, hints))
    }

    /// Like [`Engine::prepare`], with client-supplied parameter type
    /// OID hints (`None` per slot = unknown).
    pub fn prepare_typed(&self, sql: &str, param_oids: &[Option<u32>]) -> Result<Prepared> {
        let (stmt, extras) = self.parse_one(sql)?;
        // Install the virtual catalogs for planning; the merged
        // snapshot itself is only needed by the executing query.
        let _ = maybe_refresh(self, sql)?;
        let param_count = placeholder_count(&stmt);
        if param_count > MAX_PLACEHOLDER_PARAMS {
            return Err(Error::TypeError(format!(
                "statement requires {param_count} parameters, exceeding the maximum of {MAX_PLACEHOLDER_PARAMS}"
            )));
        }
        let mut hints: Vec<Option<u32>> = (0..param_count)
            .map(|i| param_oids.get(i).copied().flatten())
            .collect();
        // asyncpg sends no parameter OIDs: infer typed slots from explicit
        // casts and column comparisons so ParameterDescription is not OID 705.
        // Param inference is not skipped on the
        // prescan-skip path. Measured cost is ~0.11us/call
        // phase timing), far below the rewrite cost the prescan
        // removes, while skipping it breaks typed ParameterDescription
        // for asyncpg/pgjdbc (pgjdbc sends OID 0
        // slots and relies on inference for DATE/TIMESTAMP encoding).
        infer_param_types(&stmt, self, &mut hints);
        // Plan with dummy literals; unknown-typed slots are tried as
        // NULL, then Long, Text and Timestamp so both `WHERE ts > $1`
        // and `LIMIT $1` plan successfully. Later modes (4, 5) retry
        // hinted slots with planning-safe values (step 1 rather than
        // the 0 dummy, which a constant TVF argument such as a
        // `generate_series` step rejects during rewrite) and
        // unhinted slots as Long(1) / array text, so Describe finds a
        // plan whenever the bound statement can plan at all.
        let mut first_err: Option<Error> = None;
        let mut plan: Option<LogicalPlan> = None;
        // The first mode consumes the parsed statement; later modes
        // re-parse `sql` for a fresh tree. Cloning the statement per
        // mode recursed over the whole AST and overflowed the stack
        // on deep expressions such as long AND chains (Finding 8).
        let mut stmt = Some(stmt);
        for mode in 0..6u8 {
            let dummies: Vec<Value> = (0..param_count)
                .map(|i| {
                    let hint = hints.get(i).copied().flatten();
                    let base = dummy_value(hint);
                    if mode >= 4 {
                        return match hint {
                            Some(OID_INT2) | Some(OID_INT4) | Some(OID_INT8) | Some(OID_OID) => {
                                Value::Long(1)
                            }
                            Some(OID_FLOAT4) | Some(OID_FLOAT8) => Value::Float(1.0),
                            Some(OID_BOOL) => Value::Bool(true),
                            Some(_) => {
                                if matches!(base, Value::Null) && mode == 4 {
                                    Value::Long(1)
                                } else if matches!(base, Value::Null) {
                                    Value::Text("{1}".to_string())
                                } else {
                                    base
                                }
                            }
                            None => {
                                if mode == 4 {
                                    Value::Long(1)
                                } else {
                                    Value::Text("{1}".to_string())
                                }
                            }
                        };
                    }
                    match base {
                        Value::Null => match mode {
                            1 => Value::Long(0),
                            2 => Value::Text(String::new()),
                            3 => Value::Timestamp(0),
                            _ => Value::Null,
                        },
                        other => other,
                    }
                })
                .collect();
            let mut attempt = match stmt.take() {
                Some(s) => s,
                None => self.parse_one(sql)?.0,
            };
            if substitute_params(&mut attempt, &dummies, &hints).is_err() {
                continue;
            }
            // Rewrite-time errors (e.g. a dummy zero TVF step) are
            // trial failures, not immediate Describe failures: a
            // later mode may plan. The first error is reported when
            // no mode plans.
            if let Err(e) = rewrite_statement_maybe(self, &mut attempt, sql) {
                if first_err.is_none() {
                    first_err = Some(e);
                }
                continue;
            }
            // N4b: Describe must type `nextval`/`currval`/`setval` without
            // executing them (a dry run that allocates would burn ids).
            if let Err(e) = super::seq_functions::rewrite_plan_only(&mut attempt) {
                if first_err.is_none() {
                    first_err = Some(e);
                }
                continue;
            }
            match self.plan_parsed(&attempt, extras.clone()) {
                Ok(p) => {
                    plan = Some(p);
                    break;
                }
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        let plan = match plan {
            Some(p) => p,
            None => {
                return Err(first_err
                    .unwrap_or_else(|| Error::TypeError("could not plan statement".to_string())));
            }
        };
        let result_columns = match &plan {
            LogicalPlan::Select(qp) => qp
                .output_names()
                .into_iter()
                .zip(qp.output_types())
                .map(|(name, ty)| ResultColumnDesc { name, ty })
                .collect(),
            LogicalPlan::Explain { .. } => vec![ResultColumnDesc {
                name: "QUERY PLAN".to_string(),
                ty: SqlType::Text,
            }],
            LogicalPlan::Backup { .. } => [
                "dest",
                "wal_seq",
                "term",
                "files",
                "bytes",
                "source_corrupt",
                "manifest_sha256",
            ]
            .iter()
            .enumerate()
            .map(|(i, name)| ResultColumnDesc {
                name: name.to_string(),
                ty: if i == 0 || i == 5 || i == 6 {
                    SqlType::Text
                } else {
                    SqlType::Long
                },
            })
            .collect(),
            LogicalPlan::Insert(insert) => insert
                .returning
                .iter()
                .map(|item| ResultColumnDesc {
                    name: item.name.clone(),
                    ty: item.expr.ty(),
                })
                .collect(),
            // `DELETE... RETURNING` also produces rows. Describe (the
            // extended protocol's portal/statement description) derives
            // its RowDescription from these columns; without them a
            // parameterized DELETE RETURNING sends DataRow without a
            // prior RowDescription and libpq/psycopg rejects the stream.
            LogicalPlan::Delete { returning, .. } | LogicalPlan::Update { returning, .. } => {
                returning
                    .iter()
                    .map(|item| ResultColumnDesc {
                        name: item.name.clone(),
                        ty: item.expr.ty(),
                    })
                    .collect()
            }
            _ => Vec::new(),
        };
        Ok(Prepared {
            param_count,
            param_types: hints,
            result_columns,
        })
    }

    /// Execute `sql` with `$1..` (or `?`) parameters substituted as
    /// typed AST literals.
    pub fn execute_params(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.execute_params_typed(sql, params, &[])
    }

    /// Like [`Engine::execute_params`], with per-parameter client type
    /// OID hints. Recorded in the metrics registry like
    /// [`Engine::execute_with_stats`].
    pub fn execute_params_typed(
        &self,
        sql: &str,
        params: &[Value],
        param_oids: &[Option<u32>],
    ) -> Result<QueryResult> {
        self.execute_params_typed_token(sql, params, param_oids, None)
    }

    /// Like [`Engine::execute_params_typed`], cooperatively
    /// cancellable via `token` (see [`Engine::execute_with_cancel`]).
    pub fn execute_params_typed_cancel(
        &self,
        sql: &str,
        params: &[Value],
        param_oids: &[Option<u32>],
        token: std::sync::Arc<crate::sql::CancelToken>,
    ) -> Result<QueryResult> {
        self.execute_params_typed_token(sql, params, param_oids, Some(token))
    }

    /// Like [`Engine::execute_params_typed_cancel`], with an explicit
    /// session id for the session-local `currval` of design §10.6.
    pub fn execute_params_typed_cancel_in_session(
        &self,
        sql: &str,
        params: &[Value],
        param_oids: &[Option<u32>],
        token: std::sync::Arc<crate::sql::CancelToken>,
        session_id: u64,
    ) -> Result<QueryResult> {
        let _session = super::sequences::enter_session(session_id);
        self.execute_params_typed_cancel(sql, params, param_oids, token)
    }

    pub(crate) fn execute_params_typed_token(
        &self,
        sql: &str,
        params: &[Value],
        param_oids: &[Option<u32>],
        token: Option<std::sync::Arc<crate::sql::CancelToken>>,
    ) -> Result<QueryResult> {
        let started = std::time::Instant::now();
        let kind = crate::ops::StatementKind::from_sql(sql);
        match self.execute_params_typed_inner(sql, params, param_oids, token) {
            Ok(r) => {
                let rows = match &r {
                    QueryResult::Command { tag, rows_affected } if tag == "INSERT" => {
                        *rows_affected
                    }
                    _ => 0,
                };
                self.metrics_registry()
                    .record_statement(kind, false, started.elapsed(), rows);
                Ok(r)
            }
            Err(e) => {
                self.metrics_registry()
                    .record_statement(kind, true, started.elapsed(), 0);
                Err(e)
            }
        }
    }

    fn execute_params_typed_inner(
        &self,
        sql: &str,
        params: &[Value],
        param_oids: &[Option<u32>],
        token: Option<std::sync::Arc<crate::sql::CancelToken>>,
    ) -> Result<QueryResult> {
        super::cancel::check_token(token.as_deref())?;
        self.maybe_matview_auto_refresh(sql);
        if let Some(r) = self.try_role_statement(sql, token.as_deref()) {
            return r;
        }
        // Phase 7b fast INSERT for prepared/extended executes:
        // literal+placeholder templates append directly. Parameter
        // count mismatches and other shapes fall back to the AST
        // substitution path below (which produces the proper error).
        // Inside an explicit transaction block the fast path is
        // skipped so the statement stages instead of appending
        // (the transactions design notes); autocommit pays one relaxed atomic load.
        let fast_insert = if self.explicit_tx_is_active_current() {
            None
        } else {
            super::exec::try_fast_insert(self, sql, params, param_oids, token.as_deref())
        };
        if let Some(res) = fast_insert {
            let rows = res?;
            return Ok(QueryResult::Command {
                tag: "INSERT".to_string(),
                rows_affected: rows,
            });
        }
        let (mut stmt, extras) = self.parse_one(sql)?;
        let overlay = maybe_refresh(self, sql)?;
        let param_count = placeholder_count(&stmt);
        if param_count > MAX_PLACEHOLDER_PARAMS {
            return Err(Error::TypeError(format!(
                "statement requires {param_count} parameters, exceeding the maximum of {MAX_PLACEHOLDER_PARAMS}"
            )));
        }
        if params.len() != param_count {
            return Err(Error::TypeError(format!(
                "bind supplies {} parameters, but prepared statement requires {param_count}",
                params.len()
            )));
        }
        let hints: Vec<Option<u32>> = (0..param_count)
            .map(|i| param_oids.get(i).copied().flatten())
            .collect();
        substitute_params(&mut stmt, params, &hints)?;
        rewrite_statement_maybe(self, &mut stmt, sql)?;
        // N4b: the extended protocol has its own parse/execute path, so the
        // sequence-function rewrite and WAL flush must happen here too.
        let touched =
            super::seq_functions::rewrite(self, &mut stmt, super::sequences::current_session_id())?;
        let result = self.execute_parsed(&stmt, extras, token, overlay)?.0;
        if touched {
            super::seq_functions::flush_pending(self)?;
        }
        Ok(result)
    }
}

/// Parse one statement and bind extended-protocol parameters into its
/// AST, returning the rewritten statement plus time-series extras.
/// Shared by the materialised executor and the streaming SELECT path so
/// both plan the *same* statement (errors stay identical when streaming
/// declines a shape and falls back).
pub(crate) fn parse_one_with_params(
    engine: &crate::Engine,
    sql: &str,
    params: &[Value],
    hints: &[Option<u32>],
) -> Result<(sast::Statement, super::ts_syntax::TsExtras)> {
    let (mut stmt, extras) = engine.parse_one(sql)?;
    maybe_refresh(engine, sql)?;
    let count = placeholder_count(&stmt);
    if count > MAX_PLACEHOLDER_PARAMS {
        return Err(Error::TypeError(format!(
            "statement requires {count} parameters, exceeding the maximum of {MAX_PLACEHOLDER_PARAMS}"
        )));
    }
    if params.len() != count {
        return Err(Error::TypeError(format!(
            "bind supplies {} parameters, but prepared statement requires {count}",
            params.len()
        )));
    }
    let hints: Vec<Option<u32>> = (0..count)
        .map(|i| hints.get(i).copied().flatten())
        .collect();
    substitute_params(&mut stmt, params, &hints)?;
    rewrite_statement_maybe(engine, &mut stmt, sql)?;
    Ok((stmt, extras))
}

/// Whether a client type OID is a PostgreSQL array type (the common
/// element types; used for parameter folding in TVF arguments such as
/// a whole-array `unnest($1)` parameter).
pub(crate) fn is_array_oid(oid: u32) -> bool {
    matches!(
        oid,
        1000..=1022
            | 1027
            | 1028
            | 1033
            | 1034
            | 1040
            | 1041
            | 1115
            | 1182
            | 1183
            | 1185
            | 1187
            | 1270
            | 1231
            | 199
            | 2951
            | 3807
            | 3210
    )
}

fn dummy_value(oid: Option<u32>) -> Value {
    match oid {
        Some(o) if is_array_oid(o) => Value::Text("{1}".to_string()),
        Some(OID_BOOL) => Value::Bool(false),
        Some(OID_INT2) | Some(OID_INT4) | Some(OID_INT8) | Some(OID_OID) => Value::Long(0),
        Some(OID_FLOAT4) | Some(OID_FLOAT8) => Value::Float(0.0),
        Some(OID_TIMESTAMP) => Value::Timestamp(0),
        // A timestamptz hint must dummy-plan as timestamptz, or
        // Describe reports OID 1114 for `SELECT $1` and drivers
        // decode the result as a naive timestamp (defect #8).
        Some(OID_TIMESTAMPTZ) => Value::TimestampTz(0),
        Some(OID_TIME) => Value::Time(0),
        Some(OID_INTERVAL) => Value::Interval(crate::sql::tz::PgInterval::ZERO),
        Some(OID_DATE) => Value::Date(0),
        Some(OID_TEXT) | Some(OID_VARCHAR) | Some(OID_BPCHAR) | Some(19) => {
            Value::Text(String::new())
        }
        _ => Value::Null,
    }
}

/// PG parameter OID for a user column, honouring the typmod-encoded
/// temporal kinds (DATE / TIME / TIMESTAMPTZ are all physically TIMESTAMP).
fn column_param_oid(col: &crate::ColumnDef) -> u32 {
    if col.ty == ColumnType::Symbol
        && col.declared_symbol_type() == crate::types::DeclaredSymbolType::Legacy
    {
        return 25;
    }
    col.pg_type_typmod().0
}

/// PG parameter OID for an explicit cast target (`$1::timestamptz`,
/// `$1::int4`, `$1::jsonb`, `$1::text[]`, ...). Mirrors PostgreSQL's
/// parse-time parameter typing.
fn data_type_param_oid(dt: &sast::DataType) -> Option<u32> {
    // Text-family spellings all collapse to SqlType::Text internally;
    // distinguish them from the declared type token.
    let printed = dt.to_string().to_ascii_uppercase();
    let head = match printed.find('(') {
        Some(i) => printed[..i].trim(),
        None => printed.trim(),
    };
    let head = head.rsplit('.').next().unwrap_or(head).trim();
    match head {
        "TEXT" | "STRING" => return Some(25),
        "VARCHAR" | "CHARACTER VARYING" | "CHAR VARYING" | "NVARCHAR" => return Some(1043),
        "CHAR" | "CHARACTER" | "BPCHAR" => return Some(1042),
        "NAME" => return Some(19),
        "INT2VECTOR" => return Some(22),
        "OIDVECTOR" => return Some(30),
        // OID-alias types have their own PostgreSQL OIDs; collapsing them
        // to the internal Long storage type would report int8 (20) and
        // make drivers send integer-looking parameters that PostgreSQL
        // resolves from names (`CAST($1 AS regclass)` with
        // 'pg_catalog.pg_class', SQLAlchemy dialect reflection).
        "OID" => return Some(26),
        "REGCLASS" => return Some(2205),
        "REGPROC" => return Some(24),
        "REGTYPE" => return Some(2206),
        "REGPROCEDURE" => return Some(2202),
        "REGOPERATOR" => return Some(2203),
        "REGOPER" => return Some(2204),
        "REGNAMESPACE" => return Some(4089),
        "REGROLE" => return Some(4096),
        "REGCONFIG" => return Some(3734),
        "REGDICTIONARY" => return Some(3769),
        "REGCOLLATION" => return Some(4191),
        _ => {}
    }
    let ty = crate::sql::plan::sql_type_from_data_type(dt).ok()?;
    Some(match ty {
        crate::SqlType::Bool => 16,
        crate::SqlType::Short => 21,
        crate::SqlType::Int => 23,
        crate::SqlType::Long => 20,
        crate::SqlType::Real => 700,
        crate::SqlType::Float => 701,
        crate::SqlType::Text | crate::SqlType::Symbol => 25,
        crate::SqlType::Timestamp => 1114,
        crate::SqlType::Date => 1082,
        crate::SqlType::Time => 1083,
        crate::SqlType::TimestampTz => 1184,
        crate::SqlType::Interval => 1186,
        crate::SqlType::Json => 114,
        crate::SqlType::Jsonb => 3802,
        crate::SqlType::Array(oid) => oid,
        crate::SqlType::Numeric(_) => 1700,
        crate::SqlType::Uuid => 2950,
        crate::SqlType::TypedText(oid, _) => oid,
        crate::SqlType::Null => return None,
    })
}

fn placeholder_slot(e: &sast::Expr) -> Option<usize> {
    match e {
        sast::Expr::Nested(inner) => placeholder_slot(inner),
        sast::Expr::Value(v) => match &v.value {
            sast::Value::Placeholder(p) => placeholder_index(p).and_then(|n| n.checked_sub(1)),
            _ => None,
        },
        _ => None,
    }
}

/// (optional qualifier, column name) for an identifier expression.
fn column_ref_name(e: &sast::Expr) -> Option<(Option<String>, String)> {
    match e {
        sast::Expr::Identifier(id) => Some((None, id.value.to_ascii_lowercase())),
        sast::Expr::CompoundIdentifier(ids) => {
            let name = ids.last()?.value.to_ascii_lowercase();
            let qual = if ids.len() >= 2 {
                Some(ids[ids.len() - 2].value.to_ascii_lowercase())
            } else {
                None
            };
            Some((qual, name))
        }
        sast::Expr::Nested(inner) => column_ref_name(inner),
        _ => None,
    }
}

/// (alias, columns) for the user tables in a statement's FROM clauses.
/// Resolving against these rather than all tables avoids falsely treating an
/// unqualified `ts` as ambiguous when only one table in the query has it.
fn from_table_columns(
    stmt: &sast::Statement,
    users: &[UserInfo],
) -> Vec<(String, Vec<crate::ColumnDef>)> {
    fn collect(
        q: &sast::Query,
        users: &[UserInfo],
        out: &mut Vec<(String, Vec<crate::ColumnDef>)>,
    ) {
        if let sast::SetExpr::Select(sel) = q.body.as_ref() {
            for tfj in &sel.from {
                let factors =
                    std::iter::once(&tfj.relation).chain(tfj.joins.iter().map(|j| &j.relation));
                for tf in factors {
                    if let sast::TableFactor::Table { name, alias, .. } = tf {
                        let tname = name
                            .0
                            .last()
                            .map(|p| p.to_string().to_ascii_lowercase())
                            .unwrap_or_default();
                        if let Some(u) = users.iter().find(|u| u.name.eq_ignore_ascii_case(&tname))
                        {
                            let a = alias
                                .as_ref()
                                .map(|a| a.name.value.to_ascii_lowercase())
                                .unwrap_or_else(|| tname.clone());
                            out.push((a, u.schema.clone()));
                        }
                    }
                }
            }
        }
    }
    let mut out = Vec::new();
    if let sast::Statement::Query(q) = stmt {
        collect(q, users, &mut out);
    }
    out
}

/// Fill unhinted parameter slots with a type inferred from unambiguous
/// syntactic context. asyncpg sends no parameter OIDs and trusts the server's
/// `ParameterDescription`; without this every parameter is reported as OID
/// 705 (unknown) and asyncpg refuses to bind temporal (and other typed)
/// arguments. Two unambiguous contexts are recognised:
///
///   * an explicit cast — `$1::timestamptz` has type 1184;
///   * a comparison against a typed column — `WHERE ts >= $1` with `ts`
///     TIMESTAMPTZ has type 1184.
///
/// A column whose type differs across the tables referenced by the query is
/// left unknown rather than guessed.
/// Lowercased table names a statement's inference can consult: the
/// FROM/JOIN factors of a top-level SELECT (mirroring
/// [`from_table_columns`]) plus the UPDATE/INSERT target table.
/// Inference never resolves columns of any other table, so gathering
/// every user table (catalog snapshot + per-table schema clones +
/// OID assignment) on each Parse was pure overhead
/// point-select regression.
fn referenced_table_names(stmt: &sast::Statement) -> Vec<String> {
    fn push_name(out: &mut Vec<String>, name: &sast::ObjectName) {
        let t = name
            .0
            .last()
            .map(|p| p.to_string().to_ascii_lowercase())
            .unwrap_or_default();
        if !t.is_empty() && !out.contains(&t) {
            out.push(t);
        }
    }
    let mut out = Vec::new();
    match stmt {
        sast::Statement::Query(q) => {
            if let sast::SetExpr::Select(sel) = q.body.as_ref() {
                for tfj in &sel.from {
                    let factors =
                        std::iter::once(&tfj.relation).chain(tfj.joins.iter().map(|j| &j.relation));
                    for tf in factors {
                        if let sast::TableFactor::Table { name, .. } = tf {
                            push_name(&mut out, name);
                        }
                    }
                }
            }
        }
        sast::Statement::Update(upd) => {
            if let sast::TableFactor::Table { name, .. } = &upd.table.relation {
                push_name(&mut out, name);
            }
        }
        sast::Statement::Insert(ins) => {
            if let sast::TableObject::TableName(name) = &ins.table {
                push_name(&mut out, name);
            }
        }
        _ => {}
    }
    out
}

/// [`gather_users`] restricted to `names` (lowercased catalog keys),
/// inference-only: `row_count` stays 0 and `oid` is the plain FNV
/// candidate (inference never reads either field). Virtual catalog
/// tables are excluded exactly as in `gather_users`, so catalog
/// queries infer nothing from column types — unchanged semantics.
fn gather_named_users(engine: &crate::Engine, names: &[String]) -> Vec<UserInfo> {
    if names.is_empty() {
        return Vec::new();
    }
    let catalog = match engine.catalog().read() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    names
        .iter()
        .filter_map(|n| {
            if is_virtual_name(n) {
                return None;
            }
            let handle = catalog.get(n)?;
            Some(UserInfo {
                name: handle.name().to_string(),
                oid: fnv1a_oid(n),
                schema: handle.schema().to_vec(),
                row_count: 0,
                is_matview: engine.matview_def(n).is_some(),
                populated: engine
                    .matview_def(n)
                    .as_ref()
                    .is_none_or(|def| def.populated),
            })
        })
        .collect()
}

fn infer_param_types(stmt: &sast::Statement, engine: &crate::Engine, hints: &mut [Option<u32>]) {
    // OID 0 in a Parse message means "unspecified" (pgjdbc sends a
    // 0 slot per parameter): normalize it to None so inference runs
    // and can report the real column type. Leaving Some(0) in place
    // made every pgjdbc parameter report OID 705, and pgjdbc then
    // encoded e.g. setDate values as timestamp text (`2024-06-15
    // +01`) that no DATE column accepts.
    for h in hints.iter_mut() {
        if *h == Some(0) {
            *h = None;
        }
    }
    if hints.iter().all(|h| h.is_some()) {
        return;
    }
    // Only the tables this statement references can contribute column
    // types (see `referenced_table_names`); gathering every user
    // table here taxed each Parse/Describe on multi-table catalogs.
    let users = gather_named_users(engine, &referenced_table_names(stmt));
    let mut tables = from_table_columns(stmt, &users);
    // UPDATE/INSERT target columns participate in parameter inference
    // too (`UPDATE t SET col = $1`, `INSERT INTO t (col) VALUES ($1)`).
    let mut update_target: Option<(String, Vec<crate::ColumnDef>)> = None;
    if let sast::Statement::Update(upd) = stmt {
        if let sast::TableFactor::Table { name, alias, .. } = &upd.table.relation {
            let tname = name
                .0
                .last()
                .map(|p| p.to_string().to_ascii_lowercase())
                .unwrap_or_default();
            if let Some(u) = users.iter().find(|u| u.name.eq_ignore_ascii_case(&tname)) {
                let a = alias
                    .as_ref()
                    .map(|a| a.name.value.to_ascii_lowercase())
                    .unwrap_or_else(|| tname.clone());
                tables.push((a, u.schema.clone()));
                update_target = Some((tname, u.schema.clone()));
            }
        }
    }
    if let sast::Statement::Insert(ins) = stmt {
        if let sast::TableObject::TableName(name) = &ins.table {
            let tname = name
                .0
                .last()
                .map(|p| p.to_string().to_ascii_lowercase())
                .unwrap_or_default();
            if let Some(u) = users.iter().find(|u| u.name.eq_ignore_ascii_case(&tname)) {
                let col_names: Vec<String> = if ins.columns.is_empty() {
                    u.schema
                        .iter()
                        .map(|c| c.name.to_ascii_lowercase())
                        .collect()
                } else {
                    ins.columns
                        .iter()
                        .map(|c| {
                            c.0.last()
                                .map(|p| p.to_string().to_ascii_lowercase())
                                .unwrap_or_default()
                        })
                        .collect()
                };
                if let Some(src) = &ins.source {
                    if let sast::SetExpr::Values(vals) = src.body.as_ref() {
                        for row in &vals.rows {
                            for (i, expr) in row.iter().enumerate() {
                                if let Some(slot_idx) = placeholder_slot(expr) {
                                    if let Some(col_name) = col_names.get(i) {
                                        if let Some(c) = u
                                            .schema
                                            .iter()
                                            .find(|c| c.name.eq_ignore_ascii_case(col_name))
                                        {
                                            if let Some(slot) = hints.get_mut(slot_idx) {
                                                if slot.is_none() {
                                                    *slot = Some(column_param_oid(c));
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                tables.push((tname, u.schema.clone()));
            }
        }
    }
    if let Some((_, schema)) = &update_target {
        if let sast::Statement::Update(upd) = stmt {
            for a in &upd.assignments {
                if let sast::AssignmentTarget::ColumnName(name) = &a.target {
                    if let Some(slot_idx) = placeholder_slot(&a.value) {
                        let col_name = name
                            .0
                            .last()
                            .map(|p| p.to_string().to_ascii_lowercase())
                            .unwrap_or_default();
                        if let Some(c) = schema
                            .iter()
                            .find(|c| c.name.eq_ignore_ascii_case(&col_name))
                        {
                            if let Some(slot) = hints.get_mut(slot_idx) {
                                if slot.is_none() {
                                    *slot = Some(column_param_oid(c));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    let resolve = |qualifier: Option<&str>, name: &str| -> Option<u32> {
        let candidates: Vec<&Vec<crate::ColumnDef>> = match qualifier {
            Some(q) => tables
                .iter()
                .filter(|(a, _)| a.eq_ignore_ascii_case(q))
                .map(|(_, cols)| cols)
                .collect(),
            None => tables.iter().map(|(_, cols)| cols).collect(),
        };
        let mut found: Option<u32> = None;
        for cols in candidates {
            if let Some(c) = cols.iter().find(|c| c.name.eq_ignore_ascii_case(name)) {
                let oid = column_param_oid(c);
                match found {
                    None => found = Some(oid),
                    Some(prev) if prev != oid => return None,
                    _ => {}
                }
            }
        }
        found
    };
    let _ = walk_statement(stmt, &mut |e: &sast::Expr| {
        // `$1::type`
        if let sast::Expr::Cast {
            expr, data_type, ..
        } = e
        {
            if let Some(slot) = placeholder_slot(expr).and_then(|i| hints.get_mut(i)) {
                if slot.is_none() {
                    *slot = data_type_param_oid(data_type);
                }
            }
        }
        // `col <cmp> $1` / `$1 <cmp> col`
        if let sast::Expr::BinaryOp { left, op, right } = e {
            let cmp = matches!(
                op,
                sast::BinaryOperator::Eq
                    | sast::BinaryOperator::NotEq
                    | sast::BinaryOperator::Lt
                    | sast::BinaryOperator::LtEq
                    | sast::BinaryOperator::Gt
                    | sast::BinaryOperator::GtEq
            );
            if cmp {
                let pair = [
                    (placeholder_slot(left), column_ref_name(right)),
                    (placeholder_slot(right), column_ref_name(left)),
                ];
                for (slot_idx, col) in pair {
                    if let (Some(i), Some((qual, name))) = (slot_idx, col) {
                        if let Some(slot) = hints.get_mut(i) {
                            if slot.is_none() {
                                if let Some(oid) = resolve(qual.as_deref(), &name) {
                                    *slot = Some(oid);
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    });
}

// ---------------------------------------------------------------------------
// Placeholder substitution / PG rewrites (hand walkers over the AST that
// the planner supports; exotic nodes are left for the planner to reject).
// ---------------------------------------------------------------------------

/// PostgreSQL's hard limit on extended-query parameters (the
/// protocol carries the count in a u16). Wire-supplied `$n` counts
/// above this are rejected before any count-sized allocation
/// (Finding 11).
pub(crate) const MAX_PLACEHOLDER_PARAMS: usize = 65535;

fn placeholder_index(text: &str) -> Option<usize> {
    let t = text.trim();
    if t == "?" {
        return None; // sequential, handled by caller state
    }
    t.strip_prefix('$').and_then(|n| n.parse::<usize>().ok())
}

fn is_placeholder(text: &str) -> bool {
    let t = text.trim();
    t == "?" || (t.starts_with('$') && t[1..].chars().all(|c| c.is_ascii_digit()) && t.len() > 1)
}

/// Maximum `$n` (or count of `?`) in the statement. This walk is
/// deep: it descends into subquery / EXISTS / IN-subquery interiors
/// and `UNNEST` factors, which the generic expression walkers do not
/// (they stop at subquery nodes). Parameters there — a TVF argument
/// inside a scalar subquery or CTE, an element of an `unnest`
/// ARRAY — must count exactly like top-level ones, or the bind
/// parameter count mismatches and the parameters never fold.
pub(crate) fn placeholder_count(stmt: &sast::Statement) -> usize {
    #[derive(Default)]
    struct Counting {
        max_n: usize,
        q_count: usize,
    }
    fn count_one(expr: &sast::Expr, st: &mut Counting) {
        if let sast::Expr::Value(v) = expr {
            if let sast::Value::Placeholder(p) = &v.value {
                if p.trim() == "?" {
                    st.q_count += 1;
                } else if let Some(n) = placeholder_index(p) {
                    st.max_n = st.max_n.max(n);
                }
            }
        }
    }
    fn count_expr(expr: &sast::Expr, st: &mut Counting) {
        let mut subs: Vec<sast::Query> = Vec::new();
        let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
            count_one(e, st);
            match e {
                sast::Expr::Subquery(q) => subs.push((**q).clone()),
                sast::Expr::Exists { subquery, .. } => subs.push((**subquery).clone()),
                sast::Expr::In {
                    target: sast::InTarget::Subquery(q),
                    ..
                } => subs.push((**q).clone()),
                _ => {}
            }
            Ok(())
        });
        for q in &subs {
            count_query(q, st);
        }
    }
    fn count_query(q: &sast::Query, st: &mut Counting) {
        if let Some(with) = &q.with {
            for cte in &with.cte_tables {
                count_query(&cte.query, st);
            }
        }
        count_set_expr(&q.body, st);
        if let Some(order_by) = &q.order_by {
            if let sast::OrderByKind::Expressions(items) = &order_by.kind {
                for item in items {
                    count_expr(&item.expr, st);
                }
            }
        }
        if let Some(lc) = &q.limit_clause {
            match lc {
                sast::LimitClause::LimitOffset {
                    limit,
                    offset,
                    limit_by,
                } => {
                    if let Some(e) = limit {
                        count_expr(e, st);
                    }
                    if let Some(off) = offset {
                        count_expr(&off.value, st);
                    }
                    for e in limit_by {
                        count_expr(e, st);
                    }
                }
                sast::LimitClause::OffsetCommaLimit { offset, limit } => {
                    count_expr(offset, st);
                    count_expr(limit, st);
                }
            }
        }
    }
    fn count_set_expr(body: &sast::SetExpr, st: &mut Counting) {
        match body {
            sast::SetExpr::Select(sel) => count_select(sel, st),
            sast::SetExpr::Query(q) => count_query(q, st),
            sast::SetExpr::SetOperation { left, right, .. } => {
                count_set_expr(left, st);
                count_set_expr(right, st);
            }
            sast::SetExpr::Values(values) => {
                for row in &values.rows {
                    for e in &row.content {
                        count_expr(e, st);
                    }
                }
            }
            _ => {}
        }
    }
    fn count_select(sel: &sast::Select, st: &mut Counting) {
        for item in &sel.projection {
            match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => count_expr(e, st),
                _ => {}
            }
        }
        if let Some(e) = &sel.selection {
            count_expr(e, st);
        }
        for tfj in &sel.from {
            count_twj(tfj, st);
        }
        if let sast::GroupByExpr::Expressions(exprs, _) = &sel.group_by {
            for e in exprs {
                count_expr(e, st);
            }
        }
        if let Some(e) = &sel.having {
            count_expr(e, st);
        }
        if let Some(e) = &sel.qualify {
            count_expr(e, st);
        }
    }
    fn count_twj(tfj: &sast::TableWithJoins, st: &mut Counting) {
        count_factor(&tfj.relation, st);
        for j in &tfj.joins {
            count_factor(&j.relation, st);
            match &j.join_operator {
                sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
                | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
                | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
                | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
                | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) => count_expr(e, st),
                sast::JoinOperator::AsOf {
                    match_condition, ..
                } => count_expr(match_condition, st),
                _ => {}
            }
        }
    }
    fn count_factor(tf: &sast::TableFactor, st: &mut Counting) {
        match tf {
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => count_twj(table_with_joins, st),
            sast::TableFactor::Derived { subquery, .. } => count_query(subquery, st),
            sast::TableFactor::TableFunction { expr, .. } => count_expr(expr, st),
            sast::TableFactor::Function { args, .. } => {
                for a in args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        count_expr(e, st);
                    }
                }
            }
            sast::TableFactor::UNNEST { array_exprs, .. } => {
                for e in array_exprs {
                    count_expr(e, st);
                }
            }
            sast::TableFactor::Table {
                args: Some(targs), ..
            } => {
                for a in &targs.args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        count_expr(e, st);
                    }
                }
            }
            _ => {}
        }
    }
    fn count_stmt(stmt: &sast::Statement, st: &mut Counting) {
        match stmt {
            sast::Statement::Query(q) => count_query(q, st),
            sast::Statement::Insert(ins) => {
                if let Some(src) = &ins.source {
                    count_query(src, st);
                }
                // placeholders in ON CONFLICT DO UPDATE
                // SET/WHERE count toward the bind total too.
                if let Some(sast::OnInsert::OnConflict(oc)) = &ins.on {
                    if let sast::OnConflictAction::DoUpdate(du) = &oc.action {
                        for a in &du.assignments {
                            count_expr(&a.value, st);
                        }
                        if let Some(sel) = &du.selection {
                            count_expr(sel, st);
                        }
                    }
                    if let Some(sast::ConflictTarget::Columns {
                        predicate: Some(p), ..
                    }) = &oc.conflict_target
                    {
                        count_expr(p, st);
                    }
                }
                if let Some(ret) = &ins.returning {
                    for item in ret {
                        match item {
                            sast::SelectItem::ExprWithAlias { expr, .. }
                            | sast::SelectItem::UnnamedExpr(expr) => count_expr(expr, st),
                            _ => {}
                        }
                    }
                }
            }
            sast::Statement::Delete(del) => {
                if let Some(e) = &del.selection {
                    count_expr(e, st);
                }
                if let Some(ret) = &del.returning {
                    for item in ret {
                        match item {
                            sast::SelectItem::ExprWithAlias { expr, .. }
                            | sast::SelectItem::UnnamedExpr(expr) => count_expr(expr, st),
                            _ => {}
                        }
                    }
                }
            }
            sast::Statement::Update(upd) => {
                for a in &upd.assignments {
                    count_expr(&a.value, st);
                }
                if let Some(e) = &upd.selection {
                    count_expr(e, st);
                }
                if let Some(ret) = &upd.returning {
                    for item in ret {
                        match item {
                            sast::SelectItem::ExprWithAlias { expr, .. }
                            | sast::SelectItem::UnnamedExpr(expr) => count_expr(expr, st),
                            _ => {}
                        }
                    }
                }
            }
            sast::Statement::Explain { statement, .. } => count_stmt(statement, st),
            _ => {}
        }
    }
    let mut st = Counting::default();
    count_stmt(stmt, &mut st);
    if st.q_count > 0 {
        st.q_count
    } else {
        st.max_n
    }
}

/// Substitute `$n` / `?` placeholders everywhere they can appear,
/// including inside subquery, EXISTS and IN-subquery interiors,
/// CTE bodies and `UNNEST` factors — the positions the generic
/// statement walkers stop at. Without the deep descent a parameter
/// in a constant-required position (a TVF argument in a subquery,
/// an `unnest` ARRAY element) never folds to a constant.
fn substitute_params(
    stmt: &mut sast::Statement,
    params: &[Value],
    hints: &[Option<u32>],
) -> Result<()> {
    struct Subst<'a> {
        params: &'a [Value],
        hints: &'a [Option<u32>],
        seq: usize, // next index for `?` placeholders
    }
    impl Subst<'_> {
        fn replace_node(&mut self, expr: &mut sast::Expr) -> Result<()> {
            let placeholder: Option<String> = match expr {
                sast::Expr::Value(v) => match &v.value {
                    sast::Value::Placeholder(p) if is_placeholder(p) => Some(p.clone()),
                    _ => None,
                },
                _ => None,
            };
            let Some(p) = placeholder else {
                return Ok(());
            };
            let idx = if p.trim() == "?" {
                let i = self.seq;
                self.seq += 1;
                i + 1 // 1-based
            } else {
                placeholder_index(&p).unwrap_or(0)
            };
            if idx == 0 {
                return Err(Error::Parse(format!("invalid parameter placeholder {p:?}")));
            }
            let slot = idx - 1;
            let value = self.params.get(slot).cloned().ok_or_else(|| {
                Error::TypeError(format!(
                    "bind supplies {} parameters, but prepared statement requires a value for ${idx}",
                    self.params.len()
                ))
            })?;
            let hint = self.hints.get(slot).copied().flatten();
            *expr = value_to_ast_expr(&value, hint);
            Ok(())
        }

        fn stmt(&mut self, stmt: &mut sast::Statement) -> Result<()> {
            match stmt {
                sast::Statement::Query(q) => self.query(q),
                sast::Statement::Insert(ins) => {
                    if let Some(src) = &mut ins.source {
                        self.query(src)?;
                    }
                    // ON CONFLICT DO UPDATE SET/WHERE may bind
                    // parameters too; without this descent they reach
                    // the planner as bare placeholders.
                    if let Some(sast::OnInsert::OnConflict(oc)) = &mut ins.on {
                        if let sast::OnConflictAction::DoUpdate(du) = &mut oc.action {
                            for a in &mut du.assignments {
                                self.expr(&mut a.value)?;
                            }
                            if let Some(sel) = &mut du.selection {
                                self.expr(sel)?;
                            }
                        }
                        if let Some(sast::ConflictTarget::Columns {
                            predicate: Some(p), ..
                        }) = &mut oc.conflict_target
                        {
                            self.expr(p)?;
                        }
                    }
                    if let Some(ret) = &mut ins.returning {
                        for item in ret.iter_mut() {
                            match item {
                                sast::SelectItem::ExprWithAlias { expr, .. }
                                | sast::SelectItem::UnnamedExpr(expr) => self.expr(expr)?,
                                _ => {}
                            }
                        }
                    }
                    Ok(())
                }
                sast::Statement::Delete(del) => {
                    if let Some(e) = &mut del.selection {
                        self.expr(e)?;
                    }
                    if let Some(ret) = &mut del.returning {
                        for item in ret.iter_mut() {
                            match item {
                                sast::SelectItem::ExprWithAlias { expr, .. }
                                | sast::SelectItem::UnnamedExpr(expr) => self.expr(expr)?,
                                _ => {}
                            }
                        }
                    }
                    Ok(())
                }
                sast::Statement::Update(upd) => {
                    for a in &mut upd.assignments {
                        self.expr(&mut a.value)?;
                    }
                    if let Some(e) = &mut upd.selection {
                        self.expr(e)?;
                    }
                    if let Some(ret) = &mut upd.returning {
                        for item in ret.iter_mut() {
                            match item {
                                sast::SelectItem::ExprWithAlias { expr, .. }
                                | sast::SelectItem::UnnamedExpr(expr) => self.expr(expr)?,
                                _ => {}
                            }
                        }
                    }
                    Ok(())
                }
                sast::Statement::Explain { statement, .. } => self.stmt(statement),
                _ => Ok(()),
            }
        }

        fn query(&mut self, q: &mut sast::Query) -> Result<()> {
            if let Some(with) = &mut q.with {
                for cte in with.cte_tables.iter_mut() {
                    self.query(&mut cte.query)?;
                }
            }
            self.set_expr(&mut q.body)?;
            if let Some(order_by) = &mut q.order_by {
                if let sast::OrderByKind::Expressions(items) = &mut order_by.kind {
                    for item in items.iter_mut() {
                        self.expr(&mut item.expr)?;
                    }
                }
            }
            if let Some(lc) = &mut q.limit_clause {
                match lc {
                    sast::LimitClause::LimitOffset {
                        limit,
                        offset,
                        limit_by,
                    } => {
                        if let Some(e) = limit {
                            self.expr(e)?;
                        }
                        if let Some(off) = offset {
                            self.expr(&mut off.value)?;
                        }
                        for e in limit_by.iter_mut() {
                            self.expr(e)?;
                        }
                    }
                    sast::LimitClause::OffsetCommaLimit { offset, limit } => {
                        self.expr(offset)?;
                        self.expr(limit)?;
                    }
                }
            }
            Ok(())
        }

        fn set_expr(&mut self, body: &mut sast::SetExpr) -> Result<()> {
            match body {
                sast::SetExpr::Select(sel) => self.select(sel),
                sast::SetExpr::Query(q) => self.query(q),
                sast::SetExpr::SetOperation { left, right, .. } => {
                    self.set_expr(left)?;
                    self.set_expr(right)
                }
                sast::SetExpr::Values(values) => {
                    for row in values.rows.iter_mut() {
                        for e in row.content.iter_mut() {
                            self.expr(e)?;
                        }
                    }
                    Ok(())
                }
                _ => Ok(()),
            }
        }

        fn select(&mut self, sel: &mut sast::Select) -> Result<()> {
            for item in sel.projection.iter_mut() {
                match item {
                    sast::SelectItem::UnnamedExpr(e)
                    | sast::SelectItem::ExprWithAlias { expr: e, .. } => self.expr(e)?,
                    _ => {}
                }
            }
            if let Some(e) = &mut sel.selection {
                self.expr(e)?;
            }
            for tfj in sel.from.iter_mut() {
                self.twj(tfj)?;
            }
            if let sast::GroupByExpr::Expressions(exprs, _) = &mut sel.group_by {
                for e in exprs.iter_mut() {
                    self.expr(e)?;
                }
            }
            if let Some(e) = &mut sel.having {
                self.expr(e)?;
            }
            if let Some(e) = &mut sel.qualify {
                self.expr(e)?;
            }
            Ok(())
        }

        fn twj(&mut self, tfj: &mut sast::TableWithJoins) -> Result<()> {
            self.factor(&mut tfj.relation)?;
            for j in tfj.joins.iter_mut() {
                self.factor(&mut j.relation)?;
                match &mut j.join_operator {
                    sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
                    | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
                    | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
                    | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
                    | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) => self.expr(e)?,
                    sast::JoinOperator::AsOf {
                        match_condition, ..
                    } => self.expr(match_condition)?,
                    _ => {}
                }
            }
            Ok(())
        }

        fn factor(&mut self, tf: &mut sast::TableFactor) -> Result<()> {
            match tf {
                sast::TableFactor::NestedJoin {
                    table_with_joins, ..
                } => self.twj(table_with_joins),
                sast::TableFactor::Derived { subquery, .. } => self.query(subquery),
                sast::TableFactor::TableFunction { expr, .. } => self.expr(expr),
                sast::TableFactor::Function { args, .. } => {
                    for a in args.iter_mut() {
                        if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                            self.expr(e)?;
                        }
                    }
                    Ok(())
                }
                // `FROM unnest(...)`: the array expressions carry the
                // parameters (elements of ARRAY[...] included).
                sast::TableFactor::UNNEST { array_exprs, .. } => {
                    for e in array_exprs.iter_mut() {
                        self.expr(e)?;
                    }
                    Ok(())
                }
                sast::TableFactor::Table { args, .. } => {
                    if let Some(targs) = args.as_mut() {
                        for a in targs.args.iter_mut() {
                            if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                                self.expr(e)?;
                            }
                        }
                    }
                    Ok(())
                }
                _ => Ok(()),
            }
        }

        fn expr(&mut self, expr: &mut sast::Expr) -> Result<()> {
            match expr {
                sast::Expr::Subquery(q) => self.query(q),
                sast::Expr::Exists { subquery, .. } => self.query(subquery),
                sast::Expr::In {
                    expr: inner,
                    target: sast::InTarget::Subquery(q),
                    ..
                } => {
                    self.expr(inner)?;
                    self.query(q)
                }
                // Flat AND/OR chains: walk the left spine iteratively
                // (operands in textual order) so a long chain cannot
                // recurse once per link.
                sast::Expr::BinaryOp { op, .. }
                    if matches!(op, sast::BinaryOperator::And | sast::BinaryOperator::Or) =>
                {
                    let is_and = matches!(op, sast::BinaryOperator::And);
                    let mut rights: Vec<*mut sast::Expr> = Vec::new();
                    let mut cur_ptr: *mut sast::Expr = std::ptr::from_mut(expr);
                    loop {
                        // SAFETY: `cur_ptr` always points at a node on
                        // the original left spine; `rights` holds the
                        // disjoint right subtrees off that spine.
                        let cur: &mut sast::Expr = unsafe { &mut *cur_ptr };
                        match cur {
                            sast::Expr::BinaryOp {
                                op: cur_op,
                                left,
                                right,
                            } if matches!(cur_op, sast::BinaryOperator::And) == is_and
                                && matches!(
                                    cur_op,
                                    sast::BinaryOperator::And | sast::BinaryOperator::Or
                                ) =>
                            {
                                rights.push(std::ptr::from_mut(&mut **right));
                                cur_ptr = std::ptr::from_mut(&mut **left);
                            }
                            _ => break,
                        }
                    }
                    // SAFETY: see above; the spine leaf is disjoint
                    // from every pointer in `rights`.
                    self.expr(unsafe { &mut *cur_ptr })?;
                    for p in rights.into_iter().rev() {
                        // SAFETY: same disjoint-subtree argument as
                        // `walk_expr_mut`: each pointer is a distinct
                        // right operand subtree; processing one cannot
                        // move another (placeholder replacement drops
                        // only that leaf).
                        self.expr(unsafe { &mut *p })?;
                    }
                    Ok(())
                }
                _ => {
                    let children = expr_child_ptrs_mut(expr);
                    for ch in children {
                        // SAFETY: see `walk_expr_mut`.
                        self.expr(unsafe { &mut *ch })?;
                    }
                    self.replace_node(expr)
                }
            }
        }
    }
    let mut st = Subst {
        params,
        hints,
        seq: 0,
    };
    st.stmt(stmt)
}

/// Element type for the common PostgreSQL array OIDs (for folding a
/// whole-array parameter to a typed array cast; unknown element
/// types stay plain array text).
fn array_elem_data_type(oid: u32) -> Option<sast::DataType> {
    Some(match oid {
        1000 => sast::DataType::Boolean,
        1005 => sast::DataType::SmallInt(None),
        1007 => sast::DataType::Int(None),
        1009 | 1015 | 1014 => sast::DataType::Text,
        // 1020: this engine's legacy int8[] alias (see decode_binary).
        1016 | 1020 => sast::DataType::Int8(None),
        1021 => sast::DataType::Float(sast::ExactNumberInfo::None),
        1022 => sast::DataType::Double(sast::ExactNumberInfo::None),
        1115 => sast::DataType::Timestamp(None, sast::TimezoneInfo::None),
        1185 => sast::DataType::Timestamp(None, sast::TimezoneInfo::WithTimeZone),
        1182 => sast::DataType::Date,
        1183 => sast::DataType::Time(None, sast::TimezoneInfo::None),
        1187 => sast::DataType::Interval {
            fields: None,
            precision: None,
        },
        1231 => sast::DataType::Numeric(sast::ExactNumberInfo::None),
        2951 => sast::DataType::Uuid,
        _ => return None,
    })
}

fn value_to_ast_expr(value: &Value, hint: Option<u32>) -> sast::Expr {
    fn string_value(text: &str) -> sast::Expr {
        sast::Expr::Value(sast::Value::SingleQuotedString(text.to_string()).into())
    }
    fn number_value(text: &str) -> sast::Expr {
        sast::Expr::Value(sast::Value::Number(text.to_string(), false).into())
    }
    fn cast_expr(inner: sast::Expr, data_type: sast::DataType) -> sast::Expr {
        sast::Expr::Cast {
            kind: sast::CastKind::DoubleColon,
            expr: Box::new(inner),
            data_type,
            format: None,
        }
    }
    match value {
        Value::Null => sast::Expr::Value(sast::Value::Null.into()),
        Value::Bool(b) => sast::Expr::Value(sast::Value::Boolean(*b).into()),
        Value::Long(v) => {
            if is_text_oid(hint) {
                string_value(&v.to_string())
            } else {
                number_value(&v.to_string())
            }
        }
        Value::Float(f) => {
            if is_text_oid(hint) {
                string_value(&format_float(*f))
            } else {
                number_value(&format_float(*f))
            }
        }
        Value::Numeric(d) => {
            let text = d.to_display_string();
            if is_text_oid(hint) {
                string_value(&text)
            } else {
                cast_expr(
                    string_value(&text),
                    sast::DataType::Numeric(sast::ExactNumberInfo::None),
                )
            }
        }
        Value::Text(s) => {
            if hint == Some(OID_TIMESTAMPTZ) {
                sast::Expr::TypedString(sast::TypedString {
                    data_type: sast::DataType::Timestamp(None, sast::TimezoneInfo::WithTimeZone),
                    value: sast::Value::SingleQuotedString(s.clone()).into(),
                    uses_odbc_syntax: false,
                })
            } else if let Some(o) = hint.filter(|o| is_array_oid(*o)) {
                // Whole-array parameter (`unnest($1)`, `= ANY($1)`):
                // keep the PostgreSQL array text, cast to the element
                // array type when known so constant folding (and the
                // empty-array template) sees a typed array.
                match array_elem_data_type(o) {
                    Some(elem) => cast_expr(
                        string_value(s),
                        sast::DataType::Array(sast::ArrayElemTypeDef::SquareBracket(
                            Box::new(elem),
                            None,
                        )),
                    ),
                    None => string_value(s),
                }
            } else if is_ts_oid(hint) {
                sast::Expr::TypedString(sast::TypedString {
                    data_type: sast::DataType::Timestamp(None, sast::TimezoneInfo::None),
                    value: sast::Value::SingleQuotedString(s.clone()).into(),
                    uses_odbc_syntax: false,
                })
            } else if is_int_oid(hint) {
                cast_expr(string_value(s), sast::DataType::BigInt(None))
            } else if is_float_oid(hint) {
                cast_expr(
                    string_value(s),
                    sast::DataType::Double(sast::ExactNumberInfo::None),
                )
            } else if hint == Some(OID_BOOL) {
                cast_expr(string_value(s), sast::DataType::Boolean)
            } else if hint == Some(OID_NUMERIC) {
                cast_expr(
                    string_value(s),
                    sast::DataType::Numeric(sast::ExactNumberInfo::None),
                )
            } else {
                string_value(s)
            }
        }
        Value::Timestamp(ns) => {
            let text = format_ts_full(*ns);
            sast::Expr::TypedString(sast::TypedString {
                data_type: sast::DataType::Timestamp(None, sast::TimezoneInfo::None),
                value: sast::Value::SingleQuotedString(text).into(),
                uses_odbc_syntax: false,
            })
        }
        Value::Date(ns) => sast::Expr::TypedString(sast::TypedString {
            data_type: sast::DataType::Date,
            value: sast::Value::SingleQuotedString(crate::sql::value::format_date_ns(*ns)).into(),
            uses_odbc_syntax: false,
        }),
        Value::TimestampTz(ns) => cast_expr(
            string_value(&crate::sql::value::format_timestamptz_ns(
                *ns,
                crate::sql::tz::current_zone(),
            )),
            sast::DataType::Timestamp(None, sast::TimezoneInfo::WithTimeZone),
        ),
        Value::Time(ns) => cast_expr(
            string_value(&crate::sql::value::format_time_ns(*ns)),
            sast::DataType::Time(None, sast::TimezoneInfo::None),
        ),
        Value::Interval(iv) => cast_expr(
            string_value(&crate::sql::tz::format_interval_pg(*iv)),
            sast::DataType::Interval {
                fields: None,
                precision: None,
            },
        ),
        Value::Uuid(u) => {
            if hint == Some(OID_UUID) {
                cast_expr(string_value(&u.to_string()), sast::DataType::Uuid)
            } else {
                string_value(&u.to_string())
            }
        }
    }
}

/// Format `ns` with up to nanosecond precision (µs base + extra digits).
fn format_ts_full(ns: i64) -> String {
    let base = format_timestamp_ns(ns);
    let extra = ns.rem_euclid(1_000);
    if extra == 0 {
        base
    } else {
        format!("{base}{extra:03}")
    }
}

/// --- SQL-text prescan ---------------------------------------------------
/// Cheap case-insensitive SQL-text prescan: when the
/// text contains none of the trigger tokens below, `rewrite_statement`
/// is skipped entirely and the parsed statement is used as-is.
///
/// Token list derived hunk-by-hunk from every rewrite that
/// `rewrite_statement` + `sql::tvf::rewrite` + `rewrite_generate_series`
/// + `rewrite_correlated` can perform:
/// - `pg_`: every virtual catalog name (`pg_class`, ...), `pg_catalog.`
///   qualified names, the size-function folds (`pg_relation_size` etc.),
///   `_pg_expandarray`, and the FROM stubs (`pg_available_extensions`,
///   `pg_get_keywords`).
/// - `information_schema` + the unqualified information-schema relation
///   names in VIRTUAL_NAMES (`from columns`, `join tables`, ...).
/// - `tableoid`: qualified/bare tableoid folds and projection naming.
/// - `regclass`/`regtype`/`regproc`: the cast folds in `rewrite_expr`.
/// - `oid`: catalog oid columns drive several catalog-only shapes.
/// - `current_`: `current_schemas`/`current_schema`/`current_user`/
///   `current_role`/`current_catalog` rewrites; `session_user`/`user`:
///   the bare-keyword identifier rewrites.
/// - `privilege`/`acldefault`/`description`/`format_type`: brief-listed
///   catalog functions (scalar stubs, but catalog-shaped queries must
///   not take the zero-cost path).
/// - `unnest`/`generate_series`/`generate_subscripts`/`expandarray`:
///   TVF/SRF expansions in `tvf.rs` and the legacy series rewrite.
/// - `array`: `ARRAY(SELECT ...)` degradation and `array_upper` fold.
/// - `any(`/`all(` (+ whitespace variants): ANY/ALL literal folds.
/// - `extract`/`date_part`: interval-literal extract folds.
/// - `collate`: the COLLATE-strip rewrite (any collation).
/// - `exists`/`lateral` + `(`-optional-whitespace-`select`: subquery
///   shapes for TVF decorrelation, ANY/ALL subqueries and the legacy
///   correlated rewrite (checked structurally in the scan below).
/// - `distinct`: the `count(DISTINCT (a,b,...))` TVF transform.
///
/// The scan is a single pass over the bytes grouped by first letter
/// (no allocation, no lowercase copy). A hit is conservative: it only
/// means "run the full rewrite", never a correctness change.
fn prescan_starts(b: &[u8], i: usize, tok: &[u8]) -> bool {
    b.len() >= i + tok.len() && b[i..i + tok.len()].eq_ignore_ascii_case(tok)
}

pub(crate) fn sql_may_need_rewrite(sql: &str) -> bool {
    let b = sql.as_bytes();
    let mut i = 0usize;
    while i < b.len() {
        macro_rules! any_tok {
            ($($t:expr),+ $(,)?) => {
                if $(prescan_starts(b, i, $t) ||)+ false { return true; }
            };
        }
        match b[i].to_ascii_lowercase() {
            b'p' => any_tok!(b"pg_", b"privilege"),
            b'i' => any_tok!(b"information_schema"),
            b't' => any_tok!(
                b"tableoid",
                b"tables",
                b"table_constraints",
                b"table_privileges",
                b"triggers"
            ),
            b'r' => any_tok!(
                b"regclass",
                b"regtype",
                b"regproc",
                b"routines",
                b"role_table_grants",
                b"role_column_grants",
                b"referential_constraints"
            ),
            b'o' => any_tok!(b"oid"),
            b'c' => any_tok!(
                b"current_",
                b"collate",
                b"columns",
                b"check_constraints",
                b"constraint_column_usage",
                b"column_privileges"
            ),
            b's' => any_tok!(b"session_user", b"schemata", b"statistics", b"sequences"),
            b'u' => any_tok!(b"user", b"unnest"),
            b'a' => any_tok!(
                b"acldefault",
                b"array",
                b"any(",
                b"any ",
                b"any\t",
                b"any\n",
                b"any\r",
                b"all(",
                b"all ",
                b"all\t",
                b"all\n",
                b"all\r"
            ),
            b'd' => any_tok!(b"description", b"date_part", b"distinct"),
            b'f' => any_tok!(b"format_type"),
            b'e' => any_tok!(b"expandarray", b"extract", b"exists"),
            b'g' => any_tok!(b"generate_series", b"generate_subscripts"),
            b'l' => any_tok!(b"lateral"),
            b'v' => any_tok!(b"views"),
            b'k' => any_tok!(b"key_column_usage"),
            b'(' => {
                // Subquery shape: '(' + optional whitespace + SELECT.
                let mut j = i + 1;
                while j < b.len() && b[j].is_ascii_whitespace() {
                    j += 1;
                }
                if prescan_starts(b, j, b"select") {
                    return true;
                }
            }
            _ => {}
        }
        i += 1;
    }
    false
}

/// Run [`rewrite_statement`] only when the prescan says the SQL text
/// may trigger a rewrite; otherwise the statement is already in its
/// final form and the rewrite is skipped (zero cost).
pub(crate) fn rewrite_statement_maybe(
    engine: &crate::Engine,
    stmt: &mut sast::Statement,
    sql: &str,
) -> Result<()> {
    if sql_may_need_rewrite(sql) {
        rewrite_statement(engine, stmt)
    } else {
        Ok(())
    }
}

/// Apply PG-ism rewrites in place. Idempotent; safe on plain engine SQL.
pub(crate) fn rewrite_statement(engine: &crate::Engine, stmt: &mut sast::Statement) -> Result<()> {
    let mut alias_map: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    collect_table_aliases_stmt(stmt, &mut alias_map);
    // Preserve the `tableoid` output name on unaliased projections before
    // the expression walker rewrites the reference into a bare OID literal.
    // PostgreSQL exposes the system column under that name, and clients such
    // as pg_dump look it up with `PQfnumber(res, "tableoid")`; a literal name
    // (e.g. `100000`) makes that lookup fail and crash the client.
    name_tableoid_projections_stmt(stmt);
    let catalog_only = statement_is_catalog_only(stmt);
    // The relation an unqualified `tableoid` resolves to (pg_dump's pg_type
    // query uses a bare `tableoid`, not `<alias>.tableoid`). Resolve it once
    // from the outermost FROM relation so the expression walker can fold it.
    // Lazy: the fold in `rewrite_expr` only fires for a bare
    // `tableoid` identifier on a catalog-only statement, so resolve the OID
    // only then. `table_oid` snapshots and sorts the whole user catalog
    // (lock + clones + hash maps) and ran on every statement — measured
    // ~4.2µs per rewrite, ~84% of the branch's extended-protocol point-
    // SELECT regression vs pristine main.
    let bare_tableoid_oid = if catalog_only && stmt_has_bare_tableoid(stmt) {
        first_from_table(stmt).map(|base| {
            if is_virtual_name(&base) {
                pg_relation_oid(&base)
                    .or_else(|| real_catalog_oid(&base))
                    .unwrap_or_else(|| virtual_oid(&base))
            } else {
                table_oid(engine, &base)
            }
        })
    } else {
        None
    };
    let top_bases = statement_top_bases(stmt);
    let tainted_ctes = tainted_cte_names(engine, stmt);
    // F8 (constraints4): rewrite `_pg_expandarray` metadata shapes
    // onto `_key_columns` joins BEFORE the degradation walk below
    // would turn them into NULLs. `expand_map` records derived
    // aliases whose exported key column carries attnums (with a
    // sibling ordinality column) for `rewrite_expr` to remap
    // `(D.K).x` / `(D.K).n` field accesses.
    let mut expand_map: ExpandMap = std::collections::HashMap::new();
    rewrite_expandarray_stmt(stmt, &mut expand_map);
    walk_statement_mut(stmt, &mut |expr: &mut sast::Expr| {
        rewrite_expr(
            engine,
            expr,
            &alias_map,
            catalog_only,
            bare_tableoid_oid,
            &tainted_ctes,
            &expand_map,
            &top_bases,
        );
        Ok(())
    })?;
    // Table-valued functions, SELECT-list SRFs, correlated-subquery
    // decorrelation and ANY/ALL subqueries (`sql::tvf`) run before the
    // legacy integer-series expansion below, which stays as a fallback
    // for shapes the newer rewrite leaves alone.
    super::tvf::rewrite(engine, stmt)?;
    rewrite_generate_series(stmt)?;
    rewrite_correlated(stmt);
    Ok(())
}

/// Name unaliased `<qual>.tableoid` projections `tableoid` so the
/// output column keeps the PostgreSQL system-column name after the
/// expression rewrite replaces the reference with a bare OID literal.
fn name_tableoid_projections_stmt(stmt: &mut sast::Statement) {
    match stmt {
        sast::Statement::Query(q) => name_tableoid_query(q),
        sast::Statement::Insert(ins) => {
            if let Some(src) = ins.source.as_mut() {
                name_tableoid_query(src);
            }
            if let Some(ret) = ins.returning.as_mut() {
                name_tableoid_items(ret);
            }
        }
        sast::Statement::Update(upd) => {
            if let Some(ret) = upd.returning.as_mut() {
                name_tableoid_items(ret);
            }
        }
        sast::Statement::Delete(del) => {
            if let Some(ret) = del.returning.as_mut() {
                name_tableoid_items(ret);
            }
        }
        _ => {}
    }
}

/// F8 (constraints4): `(derived_alias, exported_key_column)` ->
/// `(attnum_column, ordinality_column)` for derived selects whose
/// bare `_pg_expandarray(...) AS K` item was rewritten onto a
/// `_key_columns` join (the attnum rides in K itself; a sibling
/// `__ea_n_K` item carries the ordinality).
type ExpandMap = std::collections::HashMap<(String, String), (String, String)>;

fn rewrite_expandarray_stmt(stmt: &mut sast::Statement, map: &mut ExpandMap) {
    match stmt {
        sast::Statement::Query(q) => {
            expand_query(q, map, true);
        }
        sast::Statement::Explain { statement, .. } => rewrite_expandarray_stmt(statement, map),
        _ => {}
    }
}

fn name_tableoid_query(q: &mut sast::Query) {
    if let Some(with) = q.with.as_mut() {
        for cte in with.cte_tables.iter_mut() {
            name_tableoid_query(&mut cte.query);
        }
    }
    name_tableoid_setexpr(&mut q.body);
}

fn name_tableoid_setexpr(body: &mut sast::SetExpr) {
    match body {
        sast::SetExpr::Select(sel) => name_tableoid_items(&mut sel.projection),
        sast::SetExpr::Query(q) => name_tableoid_query(q),
        sast::SetExpr::SetOperation { left, right, .. } => {
            name_tableoid_setexpr(left);
            name_tableoid_setexpr(right);
        }
        _ => {}
    }
}

fn is_tableoid_ref(e: &sast::Expr) -> bool {
    match e {
        sast::Expr::CompoundIdentifier(parts) => {
            parts.len() >= 2
                && parts
                    .last()
                    .is_some_and(|p| p.value.eq_ignore_ascii_case("tableoid"))
        }
        // pg_dump's pg_type query selects a bare `tableoid` (no alias).
        sast::Expr::Identifier(id) => id.value.eq_ignore_ascii_case("tableoid"),
        _ => false,
    }
}

fn name_tableoid_items(items: &mut [sast::SelectItem]) {
    for item in items.iter_mut() {
        if let sast::SelectItem::UnnamedExpr(e) = item {
            if is_tableoid_ref(e) {
                let expr = e.clone();
                *item = sast::SelectItem::ExprWithAlias {
                    expr,
                    alias: sast::Ident::new("tableoid".to_string()),
                };
            }
        }
    }
}

/// Returns the `(key_column_lower, ordinality_column_lower)` pairs
/// the query's top select exports for bare expandarray items.
/// `top_level` selects render a bare `_pg_expandarray(...)` item as
/// the single `(x, n)` record column PostgreSQL returns; derived
/// selects instead export attnum + a sibling ordinality column for
/// outer `(alias.K).x/.n` remapping.
fn expand_query(
    q: &mut sast::Query,
    map: &mut ExpandMap,
    top_level: bool,
) -> Vec<(String, String)> {
    if let Some(with) = &mut q.with {
        for cte in with.cte_tables.iter_mut() {
            expand_query(&mut cte.query, map, true);
        }
    }
    expand_set_expr(&mut q.body, map, top_level)
}

fn expand_set_expr(
    se: &mut sast::SetExpr,
    map: &mut ExpandMap,
    top_level: bool,
) -> Vec<(String, String)> {
    match se {
        sast::SetExpr::Select(sel) => expand_select(sel, map, top_level),
        sast::SetExpr::SetOperation { left, right, .. } => {
            expand_set_expr(left, map, top_level);
            expand_set_expr(right, map, top_level)
        }
        sast::SetExpr::Query(q) => expand_query(q, map, top_level),
        _ => Vec::new(),
    }
}

fn expand_factor(tf: &mut sast::TableFactor, map: &mut ExpandMap) {
    if let sast::TableFactor::Derived {
        subquery: query,
        alias,
        ..
    } = tf
    {
        let exported = expand_query(query, map, false);
        if let Some(a) = alias {
            let an = a.name.value.to_ascii_lowercase();
            for (k, ncol) in exported {
                map.entry((an.clone(), k.clone())).or_insert((k, ncol));
            }
        }
    }
}

/// Whether the statement contains a bare `tableoid` identifier anywhere
/// (the only shape `rewrite_expr`'s bare-tableoid fold can fire on).
fn stmt_has_bare_tableoid(stmt: &sast::Statement) -> bool {
    let mut found = false;
    let _ = walk_statement(stmt, &mut |e: &sast::Expr| {
        if let sast::Expr::Identifier(id) = e {
            if id.value.eq_ignore_ascii_case("tableoid") {
                found = true;
            }
        }
        Ok(())
    });
    found
}

/// Base name of the first FROM relation in statement order — the relation
/// an unqualified `tableoid` system-column reference resolves to (e.g.
/// `pg_dump`'s `SELECT tableoid, ... FROM pg_type`).
fn first_from_table(stmt: &sast::Statement) -> Option<String> {
    match stmt {
        sast::Statement::Query(q) => first_from_query(q),
        sast::Statement::Insert(ins) => ins.source.as_ref().and_then(|q| first_from_query(q)),
        _ => None,
    }
}

/// FROM-factor alias (lowercased), if any.
fn factor_alias_name(tf: &sast::TableFactor) -> Option<String> {
    match tf {
        sast::TableFactor::Table { name, alias, .. } => {
            if let Some(a) = alias {
                Some(a.name.value.to_ascii_lowercase())
            } else {
                name.0.last().and_then(|p| match p {
                    sast::ObjectNamePart::Identifier(id) => Some(id.value.to_ascii_lowercase()),
                    _ => None,
                })
            }
        }
        sast::TableFactor::Derived { alias, .. } => {
            alias.as_ref().map(|a| a.name.value.to_ascii_lowercase())
        }
        _ => None,
    }
}

fn first_from_query(q: &sast::Query) -> Option<String> {
    first_from_setexpr(&q.body)
}

fn first_from_setexpr(body: &sast::SetExpr) -> Option<String> {
    match body {
        sast::SetExpr::Select(sel) => sel.from.iter().find_map(first_from_twj),
        sast::SetExpr::Query(q) => first_from_query(q),
        sast::SetExpr::SetOperation { left, .. } => first_from_setexpr(left),
        _ => None,
    }
}

fn first_from_twj(twj: &sast::TableWithJoins) -> Option<String> {
    first_from_tf(&twj.relation)
}

fn first_from_tf(tf: &sast::TableFactor) -> Option<String> {
    match tf {
        sast::TableFactor::Table { name, .. } => name.0.last().and_then(|p| match p {
            sast::ObjectNamePart::Identifier(id) => Some(id.value.to_ascii_lowercase()),
            _ => None,
        }),
        sast::TableFactor::Derived { subquery, .. } => first_from_query(subquery),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => first_from_twj(table_with_joins),
        _ => None,
    }
}

/// FROM-factor relation name (last part, lowercased) for base tables.
fn factor_rel_name(tf: &sast::TableFactor) -> Option<String> {
    match tf {
        sast::TableFactor::Table { name, .. } => name.0.last().and_then(|p| match p {
            sast::ObjectNamePart::Identifier(id) => Some(id.value.to_ascii_lowercase()),
            _ => None,
        }),
        _ => None,
    }
}

/// Whether a query's outermost SELECT has an `unnest(...)` table function
/// in its FROM (correlated when its argument references an outer row).
fn query_from_has_unnest(q: &sast::Query) -> bool {
    match &*q.body {
        sast::SetExpr::Select(sel) => sel.from.iter().any(|twj| {
            tf_has_unnest(&twj.relation) || twj.joins.iter().any(|j| tf_has_unnest(&j.relation))
        }),
        _ => false,
    }
}

fn tf_has_unnest(tf: &sast::TableFactor) -> bool {
    match tf {
        sast::TableFactor::Table { name, .. } => name
            .0
            .last()
            .and_then(|p| match p {
                sast::ObjectNamePart::Identifier(id) => {
                    Some(id.value.eq_ignore_ascii_case("unnest"))
                }
                _ => None,
            })
            .unwrap_or(false),
        sast::TableFactor::TableFunction { expr, .. } => {
            matches!(expr, sast::Expr::Function(f) if func_last_name(f).eq_ignore_ascii_case("unnest"))
        }
        // `FROM unnest(...)` parses as its own TableFactor variant.
        sast::TableFactor::UNNEST { .. } => true,
        _ => false,
    }
}

fn strip_nested_ref(e: &sast::Expr) -> &sast::Expr {
    match e {
        sast::Expr::Nested(inner) => strip_nested_ref(inner),
        _ => e,
    }
}

/// `(qualifier_lower?, column_lower)` of an expandarray argument.
fn expandarray_arg(arg: &sast::Expr) -> Option<(Option<String>, String)> {
    match arg {
        sast::Expr::Identifier(id) => Some((None, id.value.to_ascii_lowercase())),
        sast::Expr::CompoundIdentifier(parts) if parts.len() >= 2 => Some((
            Some(parts[parts.len() - 2].value.to_ascii_lowercase()),
            parts[parts.len() - 1].value.to_ascii_lowercase(),
        )),
        sast::Expr::CompoundFieldAccess { root, access_chain } if access_chain.len() == 1 => {
            match (&**root, &access_chain[0]) {
                (sast::Expr::Identifier(id), sast::AccessExpr::Dot(f)) => Some((
                    Some(id.value.to_ascii_lowercase()),
                    dot_field_name(f).to_ascii_lowercase(),
                )),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Resolve an expandarray argument against one select's alias map.
/// Returns `(qualifier_alias_lower, is_constraint)` when the alias
/// is a `pg_index`/`pg_constraint` factor and the column is its
/// key vector (`indkey` / `conkey`).
fn expandarray_resolve(
    arg: &sast::Expr,
    alias_rel: &std::collections::HashMap<String, String>,
) -> Option<(String, bool)> {
    let (qual, col) = expandarray_arg(arg)?;
    let (rel, is_constr) = match col.as_str() {
        "indkey" => ("pg_index", false),
        "conkey" => ("pg_constraint", true),
        _ => return None,
    };
    let qual = match qual {
        Some(q) => q,
        None => {
            let mut hits: Vec<&String> = alias_rel
                .iter()
                .filter(|(_, r)| *r == rel)
                .map(|(a, _)| a)
                .collect();
            if hits.len() != 1 {
                return None;
            }
            hits.pop().unwrap().clone()
        }
    };
    if alias_rel.get(&qual).map(String::as_str) == Some(rel) {
        Some((qual, is_constr))
    } else {
        None
    }
}

/// The `_pg_expandarray(...)` call under `e` (through Nested), if
/// this expression is exactly that call. Returns the resolved
/// `(qualifier, is_constraint)` against `alias_rel`.
fn expandarray_call(
    e: &sast::Expr,
    alias_rel: &std::collections::HashMap<String, String>,
) -> Option<(String, bool)> {
    let sast::Expr::Function(f) = strip_nested_ref(e) else {
        return None;
    };
    if func_last_name(f) != "_pg_expandarray" {
        return None;
    }
    let sast::FunctionArguments::List(list) = &f.args else {
        return None;
    };
    let arg = list.args.first()?;
    let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(arg)) = arg else {
        return None;
    };
    expandarray_resolve(arg, alias_rel)
}

fn ea_compound(qual: &str, col: &str) -> sast::Expr {
    sast::Expr::CompoundIdentifier(vec![
        sast::Ident::new(qual.to_string()),
        sast::Ident::new(col.to_string()),
    ])
}

/// Get-or-create the `_key_columns` join alias for `qual` in one
/// select. `needs` holds `(qualifier, alias, is_constraint)`;
/// `taken` holds every alias name already used in that select.
fn ea_join_alias(
    needs: &mut Vec<(String, String, bool)>,
    qual: &str,
    is_constr: bool,
    taken: &mut Vec<String>,
) -> String {
    if let Some((_, u, _)) = needs.iter().find(|(q, _, _)| q == qual) {
        return u.clone();
    }
    let mut cand = "__esuyo_keys".to_string();
    let mut n = 0;
    while taken.iter().any(|t| t == &cand) {
        n += 1;
        cand = format!("__esuyo_keys{n}");
    }
    taken.push(cand.clone());
    needs.push((qual.to_string(), cand.clone(), is_constr));
    cand
}

enum EaHit {
    None,
    /// The whole expression was a bare expandarray call for this
    /// qualifier (already replaced by `U.attnum`).
    Bare(String),
    Done,
}

/// Recursively rewrite expandarray shapes in one expression.
/// Same-select field accesses `(expandarray(C.indkey)).n/.x`
/// become `U.ordinality` / `U.attnum`; a bare call becomes
/// `U.attnum` (reported as [`EaHit::Bare`] only when it is the
/// whole expression).
fn expand_expr(
    e: &mut sast::Expr,
    alias_rel: &std::collections::HashMap<String, String>,
    needs: &mut Vec<(String, String, bool)>,
    taken: &mut Vec<String>,
    map: &mut ExpandMap,
) -> EaHit {
    // Subqueries: transform with their own FROM scope.
    if let sast::Expr::Subquery(q) = e {
        expand_query(q, map, true);
        return EaHit::Done;
    }
    // `(expandarray(...)).x` / `.n` field access.
    let field_hit: Option<(String, bool, String)> = match &*e {
        sast::Expr::CompoundFieldAccess { root, access_chain } if access_chain.len() == 1 => {
            match &access_chain[0] {
                sast::AccessExpr::Dot(field) => {
                    let fname = dot_field_name(field).to_ascii_lowercase();
                    if fname == "x" || fname == "n" {
                        expandarray_call(root, alias_rel).map(|(q, c)| {
                            (
                                q,
                                c,
                                if fname == "n" {
                                    "ordinality".to_string()
                                } else {
                                    "attnum".to_string()
                                },
                            )
                        })
                    } else {
                        None
                    }
                }
                _ => None,
            }
        }
        _ => None,
    };
    if let Some((qual, is_constr, col)) = field_hit {
        let u = ea_join_alias(needs, &qual, is_constr, taken);
        *e = ea_compound(&u, &col);
        return EaHit::Done;
    }
    // Bare expandarray call.
    if let Some((qual, is_constr)) = expandarray_call(e, alias_rel) {
        let u = ea_join_alias(needs, &qual, is_constr, taken);
        *e = ea_compound(&u, "attnum");
        return EaHit::Bare(qual);
    }
    // Otherwise descend.
    let mut hit = EaHit::None;
    for child in expr_child_ptrs_mut(e) {
        // SAFETY: expr_child_ptrs_mut returns disjoint child pointers.
        let child = unsafe { &mut *child };
        match expand_expr(child, alias_rel, needs, taken, map) {
            EaHit::Bare(_) => hit = EaHit::Done,
            EaHit::Done => hit = EaHit::Done,
            EaHit::None => {}
        }
    }
    hit
}

fn expand_select(
    sel: &mut sast::Select,
    map: &mut ExpandMap,
    top_level: bool,
) -> Vec<(String, String)> {
    // Derived factors first: their exports feed `map`.
    for twj in sel.from.iter_mut() {
        expand_factor(&mut twj.relation, map);
        for j in twj.joins.iter_mut() {
            expand_factor(&mut j.relation, map);
        }
    }
    // alias -> relation (lowercased); derived aliases map to "".
    let mut alias_rel: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    let mut taken: Vec<String> = Vec::new();
    let collect = |tf: &sast::TableFactor,
                   alias_rel: &mut std::collections::HashMap<String, String>,
                   taken: &mut Vec<String>| {
        if let Some(a) = factor_alias_name(tf) {
            taken.push(a.clone());
            alias_rel
                .entry(a)
                .or_insert_with(|| factor_rel_name(tf).unwrap_or_default());
        }
    };
    for twj in sel.from.iter() {
        collect(&twj.relation, &mut alias_rel, &mut taken);
        for j in &twj.joins {
            collect(&j.relation, &mut alias_rel, &mut taken);
        }
    }
    let mut needs: Vec<(String, String, bool)> = Vec::new();
    let mut exports: Vec<(String, String)> = Vec::new();
    let mut extra_items: Vec<sast::SelectItem> = Vec::new();
    for item in sel.projection.iter_mut() {
        match item {
            sast::SelectItem::ExprWithAlias { expr, alias } => {
                if let EaHit::Bare(qual) =
                    expand_expr(expr, &alias_rel, &mut needs, &mut taken, map)
                {
                    if let Some((_, u, _)) = needs.iter().find(|(q, _, _)| q == &qual).cloned() {
                        if top_level {
                            // PostgreSQL returns one record column
                            // for a bare expandarray projection
                            // the attnum-only
                            // form plus a leaked sibling column
                            // broke that shape.
                            *expr = make_call(
                                "__expandarray_record",
                                vec![ea_compound(&u, "attnum"), ea_compound(&u, "ordinality")],
                            );
                        } else {
                            let k = alias.value.to_ascii_lowercase();
                            let ncol = format!("__ea_n_{k}");
                            exports.push((k.clone(), ncol.clone()));
                            extra_items.push(sast::SelectItem::ExprWithAlias {
                                expr: ea_compound(&u, "ordinality"),
                                alias: sast::Ident::new(ncol),
                            });
                        }
                    }
                }
            }
            sast::SelectItem::UnnamedExpr(e) => {
                if top_level {
                    if let EaHit::Bare(qual) =
                        expand_expr(e, &alias_rel, &mut needs, &mut taken, map)
                    {
                        if let Some((_, u, _)) = needs.iter().find(|(q, _, _)| q == &qual).cloned()
                        {
                            *e = make_call(
                                "__expandarray_record",
                                vec![ea_compound(&u, "attnum"), ea_compound(&u, "ordinality")],
                            );
                        }
                    }
                } else {
                    expand_expr(e, &alias_rel, &mut needs, &mut taken, map);
                }
            }
            _ => {}
        }
    }
    sel.projection.extend(extra_items);
    if let Some(e) = &mut sel.selection {
        expand_expr(e, &alias_rel, &mut needs, &mut taken, map);
    }
    if let Some(e) = &mut sel.having {
        expand_expr(e, &alias_rel, &mut needs, &mut taken, map);
    }
    if let Some(e) = &mut sel.qualify {
        expand_expr(e, &alias_rel, &mut needs, &mut taken, map);
    }
    // Append one `_key_columns` join per referenced qualifier, in
    // the TableWithJoins that carries the qualifier's factor.
    // When this select joins pg_attribute, correlate attnum with
    // the key's attnum (as tvf::transform_expandarray_srf does for
    // same-select projections) so a pg_attribute join does not
    // cross-product with the key positions (pgjdbc getPrimaryKeys).
    let attr_alias: Option<String> = alias_rel
        .iter()
        .find(|(_, r)| r.as_str() == "pg_attribute")
        .map(|(a, _)| a.clone());
    for (qual, u, is_constr) in &needs {
        let oid_col = if *is_constr { "oid" } else { "indexrelid" };
        let relid_eq = sast::Expr::BinaryOp {
            left: Box::new(ea_compound(u, "relid")),
            op: sast::BinaryOperator::Eq,
            right: Box::new(ea_compound(qual, oid_col)),
        };
        let on = match &attr_alias {
            Some(a) => sast::Expr::BinaryOp {
                left: Box::new(relid_eq),
                op: sast::BinaryOperator::And,
                right: Box::new(sast::Expr::BinaryOp {
                    left: Box::new(ea_compound(a, "attnum")),
                    op: sast::BinaryOperator::Eq,
                    right: Box::new(ea_compound(u, "attnum")),
                }),
            },
            None => relid_eq,
        };
        let join = sast::Join {
            relation: sast::TableFactor::Table {
                name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(sast::Ident::new(
                    "_key_columns".to_string(),
                ))]),
                alias: Some(sast::TableAlias {
                    explicit: false,
                    name: sast::Ident::new(u.clone()),
                    columns: Vec::new(),
                    at: None,
                }),
                args: None,
                with_hints: Vec::new(),
                version: None,
                with_ordinality: false,
                partitions: Vec::new(),
                json_path: None,
                sample: None,
                index_directives: Vec::new(),
                inheritance: None,
            },
            global: false,
            join_operator: sast::JoinOperator::Inner(sast::JoinConstraint::On(on)),
        };
        for twj in sel.from.iter_mut() {
            let here = factor_alias_name(&twj.relation).as_deref() == Some(qual.as_str())
                || twj
                    .joins
                    .iter()
                    .any(|j| factor_alias_name(&j.relation).as_deref() == Some(qual.as_str()));
            if here {
                twj.joins.push(join);
                break;
            }
        }
    }
    exports
}

/// Remap a derived-table expandarray field reference
/// (`(D.K).x`, `(D.K).n`, in either sqlparser shape) using
/// `map`; `None` when the expression is not such a reference.
fn expand_derived_ref(expr: &sast::Expr, map: &ExpandMap) -> Option<sast::Expr> {
    let sast::Expr::CompoundFieldAccess { root, access_chain } = expr else {
        return None;
    };
    // (alias, key_column, field) from either parse shape.
    let (a, k, f): (String, String, String) =
        match (strip_nested_ref(root), access_chain.as_slice()) {
            (sast::Expr::CompoundIdentifier(parts), [sast::AccessExpr::Dot(field)])
                if parts.len() >= 2 =>
            {
                (
                    parts[parts.len() - 2].value.to_ascii_lowercase(),
                    parts[parts.len() - 1].value.to_ascii_lowercase(),
                    dot_field_name(field).to_ascii_lowercase(),
                )
            }
            (
                sast::Expr::Identifier(id),
                [sast::AccessExpr::Dot(kf), sast::AccessExpr::Dot(field)],
            ) => (
                id.value.to_ascii_lowercase(),
                dot_field_name(kf).to_ascii_lowercase(),
                dot_field_name(field).to_ascii_lowercase(),
            ),
            _ => return None,
        };
    let (xcol, ncol) = map.get(&(a.clone(), k))?;
    let col = if f == "x" {
        xcol
    } else if f == "n" {
        ncol
    } else {
        return None;
    };
    Some(ea_compound(&a, col))
}

/// Collect `alias -> base table name` (lowercased) for base-table
/// FROM factors anywhere in the statement (used to resolve the PG
/// system column `tableoid`). Derived/CTE aliases are not recorded --
/// their `tableoid` is a real output column. First mapping wins.
fn collect_table_aliases_stmt(
    stmt: &sast::Statement,
    map: &mut std::collections::HashMap<String, String>,
) {
    match stmt {
        sast::Statement::Query(q) => collect_aliases_query(q, map),
        sast::Statement::Insert(ins) => {
            if let Some(src) = &ins.source {
                collect_aliases_query(src, map);
            }
        }
        _ => {}
    }
}

fn collect_aliases_query(q: &sast::Query, map: &mut std::collections::HashMap<String, String>) {
    if let Some(with) = &q.with {
        for cte in &with.cte_tables {
            collect_aliases_query(&cte.query, map);
        }
    }
    collect_aliases_set_expr(&q.body, map);
}

fn collect_aliases_set_expr(
    body: &sast::SetExpr,
    map: &mut std::collections::HashMap<String, String>,
) {
    match body {
        sast::SetExpr::Select(sel) => {
            for tfj in &sel.from {
                collect_aliases_twj(tfj, map);
            }
            for item in &sel.projection {
                match item {
                    sast::SelectItem::UnnamedExpr(e)
                    | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                        collect_aliases_expr(e, map);
                    }
                    _ => {}
                }
            }
            if let Some(e) = &sel.selection {
                collect_aliases_expr(e, map);
            }
            if let Some(e) = &sel.having {
                collect_aliases_expr(e, map);
            }
        }
        sast::SetExpr::Query(q) => collect_aliases_query(q, map),
        sast::SetExpr::SetOperation { left, right, .. } => {
            collect_aliases_set_expr(left, map);
            collect_aliases_set_expr(right, map);
        }
        _ => {}
    }
}

/// Distinct base relations of the statement's top-level FROM
/// (subqueries excluded). Bare `tableoid` in the outer select
/// refers to the outer relation; the global alias map also
/// collects relations from scalar subqueries in the select list
/// (pg_dump's types query reads `pg_class` in one), which would
/// otherwise make the bare form look ambiguous.
fn statement_top_bases(stmt: &sast::Statement) -> Vec<String> {
    fn factor_base(tf: &sast::TableFactor, out: &mut Vec<String>) {
        match tf {
            sast::TableFactor::Table { name, .. } => {
                if let Some(sast::ObjectNamePart::Identifier(id)) = name.0.last() {
                    out.push(id.value.to_ascii_lowercase());
                }
            }
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => twj_bases(table_with_joins, out),
            _ => {}
        }
    }
    fn twj_bases(tfj: &sast::TableWithJoins, out: &mut Vec<String>) {
        factor_base(&tfj.relation, out);
        for j in &tfj.joins {
            factor_base(&j.relation, out);
        }
    }
    fn set_expr_bases(body: &sast::SetExpr, out: &mut Vec<String>) {
        match body {
            sast::SetExpr::Select(sel) => {
                for tfj in &sel.from {
                    twj_bases(tfj, out);
                }
            }
            sast::SetExpr::SetOperation { left, right, .. } => {
                set_expr_bases(left, out);
                set_expr_bases(right, out);
            }
            sast::SetExpr::Query(q) => query_bases(q, out),
            _ => {}
        }
    }
    fn query_bases(q: &sast::Query, out: &mut Vec<String>) {
        set_expr_bases(&q.body, out);
    }
    fn dedup(mut v: Vec<String>) -> Vec<String> {
        v.sort();
        v.dedup();
        v
    }
    let mut out = Vec::new();
    match stmt {
        sast::Statement::Query(q) => query_bases(q, &mut out),
        sast::Statement::Explain { statement, .. } => {
            out = statement_top_bases(statement);
        }
        sast::Statement::Insert(ins) => {
            if let Some(src) = &ins.source {
                query_bases(src, &mut out);
            }
        }
        _ => {}
    }
    dedup(out)
}

fn collect_aliases_twj(
    tfj: &sast::TableWithJoins,
    map: &mut std::collections::HashMap<String, String>,
) {
    collect_aliases_tf(&tfj.relation, map);
    for j in &tfj.joins {
        collect_aliases_tf(&j.relation, map);
        if let sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
        | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
        | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
        | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) = &j.join_operator
        {
            collect_aliases_expr(e, map);
        }
    }
}

fn collect_aliases_tf(tf: &sast::TableFactor, map: &mut std::collections::HashMap<String, String>) {
    match tf {
        sast::TableFactor::Table { name, alias, .. } => {
            if let Some(sast::ObjectNamePart::Identifier(id)) = name.0.last() {
                let base = id.value.to_ascii_lowercase();
                let key = alias
                    .as_ref()
                    .map_or_else(|| base.clone(), |a| a.name.value.to_ascii_lowercase());
                map.entry(key).or_insert(base);
            }
        }
        sast::TableFactor::Derived { subquery, .. } => {
            collect_aliases_query(subquery, map);
        }
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => collect_aliases_twj(table_with_joins, map),
        sast::TableFactor::TableFunction { expr, .. } => collect_aliases_expr(expr, map),
        _ => {}
    }
}

fn collect_aliases_expr(expr: &sast::Expr, map: &mut std::collections::HashMap<String, String>) {
    // Read-only iterative walk; the previous clone + mutable walk
    // recursed over deep chains (Finding 8).
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        match e {
            sast::Expr::Subquery(q) => collect_aliases_query(q, map),
            sast::Expr::Exists { subquery, .. } => collect_aliases_query(subquery, map),
            _ => {}
        }
        Ok(())
    });
}

fn literal_int(expr: &sast::Expr) -> Option<i64> {
    match expr {
        sast::Expr::Value(v) => match &v.value {
            sast::Value::Number(s, _) => s.parse::<i64>().ok(),
            _ => None,
        },
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Minus,
            expr: inner,
        } => literal_int(inner).map(|n| -n),
        sast::Expr::Nested(inner) => literal_int(inner),
        _ => None,
    }
}

/// `generate_series(lo, hi[, step])` with literal integer bounds becomes
/// a derived `VALUES` table. Table-valued functions in FROM are otherwise
/// unsupported by the planner; pgjdbc's type-cache query
/// (`FROM generate_series(1, array_upper(current_schemas(false), 1))`)
/// needs exactly this. Bounds are capped so adversarial SQL cannot force
/// a huge expansion (non-literal or oversized calls are left to fail in
/// the planner with the usual unsupported error).
fn fn_arg_ints(args: &sast::FunctionArguments) -> Option<Vec<i64>> {
    let sast::FunctionArguments::List(list) = args else {
        return None;
    };
    fn_arg_slice_ints(&list.args)
}

fn fn_arg_slice_ints(args: &[sast::FunctionArg]) -> Option<Vec<i64>> {
    let mut nums: Vec<i64> = Vec::new();
    for a in args {
        match a {
            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                nums.push(literal_int(e)?);
            }
            _ => return None,
        }
    }
    Some(nums)
}

fn generate_series_values_from_nums(nums: &[i64]) -> Option<sast::Query> {
    if nums.len() != 2 && nums.len() != 3 {
        return None;
    }
    let (lo, hi) = (nums[0], nums[1]);
    let step: i64 = if nums.len() == 3 { nums[2] } else { 1 };
    if step == 0 {
        return None;
    }
    // Widen before subtracting: `hi - lo` overflows i64 for extreme
    // bounds (e.g. generate_series(i64::MIN, i64::MAX)) and used to
    // panic in debug builds. The i128 span also avoids `abs()` on
    // i64::MIN. Oversized calls are left to fail in the planner.
    let span = (i128::from(hi) - i128::from(lo)).unsigned_abs();
    let step_abs = i128::from(step).unsigned_abs();
    if span / step_abs > 10_000 {
        return None;
    }
    let mut rows: Vec<String> = Vec::new();
    let mut v = lo;
    loop {
        rows.push(format!("SELECT {v}"));
        if step > 0 && v >= hi {
            break;
        }
        if step < 0 && v <= hi {
            break;
        }
        v += step;
        if rows.len() > 10_000 {
            return None;
        }
    }
    // UNION ALL of SELECTs (bare VALUES bodies are not plannable).
    // Parse in chunks and combine the chunk bodies into a balanced
    // UNION tree (review2, Finding 2): one joined string with up to
    // 10,000 `UNION ALL` legs would build a left-deep SetOperation
    // tree 10,000 deep, whose planner recursion and drop overflow
    // small stacks. UNION ALL is associative, so the balanced tree
    // is equivalent, and each chunk parse stays shallow. Chunks
    // stay small (32 legs): a chunk's UNION tree is left-deep, and
    // planner/drop recursion over the combined tree must stay far
    // inside a 2 MiB stack (task N3 frame growth pushed the old
    // 256-leg chunk depth over it).
    let dialect = sqlparser::dialect::GenericDialect {};
    let mut outer = match sqlparser::parser::Parser::parse_sql(&dialect, "SELECT 1")
        .ok()?
        .into_iter()
        .next()?
    {
        sast::Statement::Query(q) => *q,
        _ => return None,
    };
    let mut bodies: Vec<sast::SetExpr> = Vec::new();
    for chunk in rows.chunks(32) {
        let sql = chunk.join(" UNION ALL ");
        let parsed = sqlparser::parser::Parser::parse_sql(&dialect, &sql).ok()?;
        match parsed.into_iter().next()? {
            sast::Statement::Query(q) => {
                let sast::Query { body, .. } = *q;
                bodies.push(*body);
            }
            _ => return None,
        }
    }
    // Recursive-halving combine: balanced (depth log2 n) and
    // order-preserving. A FIFO-queue combine rotates the rows
    // (generate_series(1,10) came back 5..10,1..4).
    fn combine_halving(mut bodies: Vec<sast::SetExpr>) -> Option<Box<sast::SetExpr>> {
        match bodies.len() {
            0 => None,
            1 => bodies.into_iter().next().map(Box::new),
            n => {
                let right = bodies.split_off(n / 2);
                let left = combine_halving(bodies)?;
                let right = combine_halving(right)?;
                Some(Box::new(sast::SetExpr::SetOperation {
                    left,
                    right,
                    op: sast::SetOperator::Union,
                    set_quantifier: sast::SetQuantifier::All,
                }))
            }
        }
    }
    outer.body = combine_halving(bodies)?;
    Some(outer)
}

fn generate_series_values(expr: &sast::Expr) -> Option<sast::Query> {
    let sast::Expr::Function(f) = expr else {
        return None;
    };
    if func_last_name(f) != "generate_series" {
        return None;
    }
    let nums = fn_arg_ints(&f.args)?;
    generate_series_values_from_nums(&nums)
}

/// Widen the PostgreSQL-only locking-clause strengths sqlparser
/// cannot represent (`FOR NO KEY UPDATE`, `FOR KEY SHARE`) to
/// the `FOR UPDATE` / `FOR SHARE` spellings it parses. The
/// strength distinction collapses (documented in USER-GUIDE):
/// `NO KEY UPDATE` locks as `UPDATE` and `KEY SHARE` as `SHARE`
/// — strictly stronger, never weaker, so a lock that PostgreSQL
/// would grant may block here, but never the reverse. Word
/// sequences inside strings, quoted identifiers, comments and
/// dollar-quoted literals are left untouched.
pub(crate) fn rewrite_lock_clause_strengths(sql: &str) -> String {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("no key") && !lower.contains("key share") {
        return sql.to_string();
    }
    #[derive(PartialEq)]
    enum St {
        Normal,
        Single,
        Double,
        LineComment,
        BlockComment(usize),
        Dollar(Vec<u8>),
    }
    fn dollar_tag(bytes: &[u8], start: usize) -> Option<usize> {
        let mut i = start + 1;
        if bytes.get(i) == Some(&b'$') {
            return Some(2);
        }
        if !matches!(bytes.get(i), Some(b) if b.is_ascii_alphabetic() || *b == b'_') {
            return None;
        }
        while let Some(b) = bytes.get(i) {
            if b.is_ascii_alphanumeric() || *b == b'_' {
                i += 1;
            } else {
                break;
            }
        }
        if bytes.get(i) == Some(&b'$') {
            Some(i + 1 - start)
        } else {
            None
        }
    }
    let bytes = sql.as_bytes();
    let mut words: Vec<(usize, usize, String)> = Vec::new();
    let mut state = St::Normal;
    let mut i = 0usize;
    while i < bytes.len() {
        match &state {
            St::Normal => {
                let b = bytes[i];
                if b == b'\'' {
                    state = St::Single;
                    i += 1;
                } else if b == b'"' {
                    state = St::Double;
                    i += 1;
                } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                    state = St::LineComment;
                    i += 2;
                } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = St::BlockComment(1);
                    i += 2;
                } else if b == b'$' {
                    match dollar_tag(bytes, i) {
                        Some(tag_len) => {
                            state = St::Dollar(bytes[i..i + tag_len].to_vec());
                            i += tag_len;
                        }
                        None => i += 1,
                    }
                } else if b.is_ascii_alphabetic() || b == b'_' {
                    let start = i;
                    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_')
                    {
                        i += 1;
                    }
                    words.push((start, i, sql[start..i].to_ascii_lowercase()));
                } else {
                    i += 1;
                }
            }
            St::Single => {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        state = St::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            St::Double => {
                if bytes[i] == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') {
                        i += 2;
                    } else {
                        state = St::Normal;
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            St::LineComment => {
                if bytes[i] == b'\n' {
                    state = St::Normal;
                }
                i += 1;
            }
            St::BlockComment(depth) => {
                let d = *depth;
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = St::BlockComment(d + 1);
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    state = if d <= 1 {
                        St::Normal
                    } else {
                        St::BlockComment(d - 1)
                    };
                    i += 2;
                } else {
                    i += 1;
                }
            }
            St::Dollar(tag) => {
                if bytes[i..].starts_with(tag.as_slice()) {
                    i += tag.len();
                    state = St::Normal;
                } else {
                    i += 1;
                }
            }
        }
    }
    // Replace non-overlapping FOR-led sequences.
    let mut replacements: Vec<(usize, usize, &'static str)> = Vec::new();
    let mut w = 0usize;
    while w < words.len() {
        if words[w].2 == "for"
            && w + 3 < words.len()
            && words[w + 1].2 == "no"
            && words[w + 2].2 == "key"
            && words[w + 3].2 == "update"
        {
            replacements.push((words[w].0, words[w + 3].1, "FOR UPDATE"));
            w += 4;
        } else if words[w].2 == "for"
            && w + 2 < words.len()
            && words[w + 1].2 == "key"
            && words[w + 2].2 == "share"
        {
            replacements.push((words[w].0, words[w + 2].1, "FOR SHARE"));
            w += 3;
        } else {
            w += 1;
        }
    }
    if replacements.is_empty() {
        return sql.to_string();
    }
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    for (start, end, text) in replacements {
        out.push_str(&sql[cursor..start]);
        out.push_str(text);
        cursor = end;
    }
    out.push_str(&sql[cursor..]);
    out
}

/// Make a FROM-less locking clause (`SELECT 1 FOR UPDATE`, which
/// PostgreSQL accepts) parseable by sqlparser: without a FROM
/// clause sqlparser consumes the `FOR` as a bare column alias
/// and then chokes on `UPDATE`. For every `SELECT` scope that has
/// a top-level locking clause and no top-level `FROM` (including
/// scalar subqueries), insert a dummy one-row FROM source before
/// the first clause keyword (`SELECT 1 FROM (SELECT 1 AS...) AS
///... FOR UPDATE`). The dummy source contributes no locked table
/// (lock acquisition resolves real tables only) and cannot be
/// referenced by the FROM-less projection. Set operations are left
/// unchanged (locking clauses on them are rejected at plan time).
pub(crate) fn rewrite_fromless_locking_clause(sql: &str) -> String {
    #[derive(PartialEq)]
    enum St {
        Normal,
        Single,
        Double,
        LineComment,
        BlockComment(usize),
        Dollar(Vec<u8>),
    }
    fn dollar_tag(bytes: &[u8], start: usize) -> Option<usize> {
        if bytes.get(start) == Some(&b'$') {
            if !matches!(bytes.get(start + 1), Some(b) if b.is_ascii_alphabetic() || *b == b'_')
                && bytes.get(start + 1) != Some(&b'$')
            {
                return None;
            }
            let mut i = start + 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            if bytes.get(i) == Some(&b'$') {
                Some(i + 1 - start)
            } else {
                None
            }
        } else {
            None
        }
    }
    #[derive(Clone, Copy, PartialEq)]
    enum TokKind {
        Word,
        LParen,
        RParen,
        Semi,
    }
    struct Tok {
        start: usize,
        kind: TokKind,
        /// Paren nesting *inside* which this token sits (a closing
        /// paren is recorded at the outer level).
        depth: i32,
        /// Lowercase unquoted word (empty for punctuation).
        word: String,
    }
    let bytes = sql.as_bytes();
    let mut tokens: Vec<Tok> = Vec::new();
    let mut state = St::Normal;
    let mut depth: i32 = 0;
    let mut i = 0usize;
    while i < bytes.len() {
        match &state {
            St::Normal => {
                let b = bytes[i];
                if b == b'\'' {
                    state = St::Single;
                    i += 1;
                } else if b == b'"' {
                    state = St::Double;
                    i += 1;
                } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                    state = St::LineComment;
                    i += 2;
                } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = St::BlockComment(1);
                    i += 2;
                } else if b == b'$' {
                    match dollar_tag(bytes, i) {
                        Some(tag_len) => {
                            state = St::Dollar(bytes[i..i + tag_len].to_vec());
                            i += tag_len;
                        }
                        None => i += 1,
                    }
                } else if b == b'(' {
                    tokens.push(Tok {
                        start: i,
                        kind: TokKind::LParen,
                        depth,
                        word: String::new(),
                    });
                    depth += 1;
                    i += 1;
                } else if b == b')' {
                    depth -= 1;
                    tokens.push(Tok {
                        start: i,
                        kind: TokKind::RParen,
                        depth,
                        word: String::new(),
                    });
                    i += 1;
                } else if b == b';' {
                    tokens.push(Tok {
                        start: i,
                        kind: TokKind::Semi,
                        depth,
                        word: String::new(),
                    });
                    i += 1;
                } else if b.is_ascii_alphabetic() || b == b'_' {
                    let start = i;
                    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_')
                    {
                        i += 1;
                    }
                    tokens.push(Tok {
                        start,
                        kind: TokKind::Word,
                        depth,
                        word: sql[start..i].to_ascii_lowercase(),
                    });
                } else {
                    i += 1;
                }
            }
            St::Single => {
                if bytes[i] == b'\'' && bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                } else {
                    if bytes[i] == b'\'' {
                        state = St::Normal;
                    }
                    i += 1;
                }
            }
            St::Double => {
                if bytes[i] == b'"' && bytes.get(i + 1) == Some(&b'"') {
                    i += 2;
                } else {
                    if bytes[i] == b'"' {
                        state = St::Normal;
                    }
                    i += 1;
                }
            }
            St::LineComment => {
                if bytes[i] == b'\n' {
                    state = St::Normal;
                }
                i += 1;
            }
            St::BlockComment(d) => {
                let d = *d;
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    state = St::BlockComment(d + 1);
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    state = if d <= 1 {
                        St::Normal
                    } else {
                        St::BlockComment(d - 1)
                    };
                    i += 2;
                } else {
                    i += 1;
                }
            }
            St::Dollar(tag) => {
                if bytes[i..].starts_with(tag.as_slice()) {
                    i += tag.len();
                    state = St::Normal;
                } else {
                    i += 1;
                }
            }
        }
    }
    let mut inserts: Vec<usize> = Vec::new();
    for sel_idx in 0..tokens.len() {
        if tokens[sel_idx].kind != TokKind::Word || tokens[sel_idx].word != "select" {
            continue;
        }
        let base = tokens[sel_idx].depth;
        // Scope ends at the enclosing `)` or at a top-level `;`.
        let end = ((sel_idx + 1)..tokens.len())
            .find(|&j| {
                tokens[j].depth < base
                    || (tokens[j].kind == TokKind::Semi && tokens[j].depth == base)
            })
            .unwrap_or(tokens.len());
        let direct: Vec<usize> = (sel_idx..end)
            .filter(|&k| tokens[k].depth == base)
            .collect();
        if direct
            .iter()
            .any(|&k| tokens[k].kind == TokKind::Word && tokens[k].word == "from")
        {
            continue;
        }
        if direct.iter().any(|&k| {
            tokens[k].kind == TokKind::Word
                && matches!(tokens[k].word.as_str(), "union" | "intersect" | "except")
        }) {
            continue;
        }
        let mut has_lock = false;
        for &k in &direct {
            if tokens[k].kind == TokKind::Word && tokens[k].word == "for" {
                if let Some(next) = tokens.get(k + 1) {
                    if next.kind == TokKind::Word
                        && next.depth == base
                        && (next.word == "update" || next.word == "share")
                    {
                        has_lock = true;
                        break;
                    }
                }
            }
        }
        if !has_lock {
            continue;
        }
        const CLAUSE_WORDS: &[&str] = &[
            "from",
            "where",
            "group",
            "having",
            "window",
            "order",
            "limit",
            "offset",
            "fetch",
            "for",
            "union",
            "intersect",
            "except",
        ];
        let Some(first_clause) = direct.iter().copied().find(|&k| {
            tokens[k].kind == TokKind::Word && CLAUSE_WORDS.contains(&tokens[k].word.as_str())
        }) else {
            continue;
        };
        let pos = tokens[first_clause].start;
        if !inserts.contains(&pos) {
            inserts.push(pos);
        }
    }
    if inserts.is_empty() {
        return sql.to_string();
    }
    inserts.sort_unstable();
    let mut out = String::with_capacity(sql.len() + inserts.len() * 64);
    let mut cursor = 0usize;
    for pos in inserts {
        out.push_str(&sql[cursor..pos]);
        out.push_str(" FROM (SELECT 1 AS _esuyo_lock_one) AS _esuyo_lock_src ");
        cursor = pos;
    }
    out.push_str(&sql[cursor..]);
    out
}

/// Rewrite `FROM pg_listening_channels()` table factors to a
/// derived table over the calling session's current channels
/// (the function is session state, so the rows must be baked at
/// parse time for this statement, like `generate_series`).
pub(crate) fn rewrite_listening_channels(
    engine: &crate::Engine,
    stmt: &mut sast::Statement,
) -> Result<()> {
    let channels = engine.notify_listening_current();
    let mut sql = String::new();
    if channels.is_empty() {
        sql.push_str("SELECT NULL AS pg_listening_channels WHERE false");
    } else {
        for (i, ch) in channels.iter().enumerate() {
            let esc = ch.replace('\'', "''");
            if i == 0 {
                sql.push_str(&format!("SELECT '{esc}' AS pg_listening_channels"));
            } else {
                sql.push_str(&format!(" UNION ALL SELECT '{esc}'"));
            }
        }
    }
    let Some(values_q) = parse_query_sql(&sql) else {
        return Ok(());
    };
    fn walk_tf(tf: &mut sast::TableFactor, template: &sast::Query) -> Result<()> {
        let hit = match tf {
            sast::TableFactor::TableFunction {
                expr: sast::Expr::Function(f),
                ..
            } => func_last_name(f) == "pg_listening_channels",
            sast::TableFactor::Function { name, .. } => {
                object_name_last_lower(name) == "pg_listening_channels"
            }
            // sqlparser 0.64 parses `FROM pg_listening_channels()`
            // as a Table factor with args (see tf_walk_tf), not
            // TableFunction — match that shape too.
            sast::TableFactor::Table { name, args, .. } => {
                args.is_some() && object_name_last_lower(name) == "pg_listening_channels"
            }
            _ => false,
        };
        if hit {
            // Replacing the factor with the baked derived table must
            // not drop a decoration (shared guard, issues #298/#300).
            super::table_decorations::refuse_dropped_table_decorations(tf)?;
            let alias = match tf {
                sast::TableFactor::TableFunction { alias, .. } => alias.take(),
                sast::TableFactor::Function { alias, .. } => alias.take(),
                sast::TableFactor::Table { alias, .. } => alias.take(),
                _ => None,
            };
            *tf = sast::TableFactor::Derived {
                lateral: false,
                subquery: Box::new(template.clone()),
                alias,
                sample: None,
            };
        }
        Ok(())
    }
    fn walk_twj(tfj: &mut sast::TableWithJoins, template: &sast::Query) -> Result<()> {
        walk_tf(&mut tfj.relation, template)?;
        for j in &mut tfj.joins {
            walk_tf(&mut j.relation, template)?;
        }
        Ok(())
    }
    fn walk_set(body: &mut sast::SetExpr, template: &sast::Query) -> Result<()> {
        match body {
            sast::SetExpr::Select(sel) => {
                for tfj in sel.from.iter_mut() {
                    walk_twj(tfj, template)?;
                }
                Ok(())
            }
            sast::SetExpr::Query(q) => walk_query(q, template),
            sast::SetExpr::SetOperation { left, right, .. } => {
                walk_set(left, template)?;
                walk_set(right, template)
            }
            _ => Ok(()),
        }
    }
    fn walk_query(q: &mut sast::Query, template: &sast::Query) -> Result<()> {
        if let Some(with) = &mut q.with {
            for cte in with.cte_tables.iter_mut() {
                walk_query(&mut cte.query, template)?;
            }
        }
        walk_set(&mut q.body, template)
    }
    match stmt {
        sast::Statement::Query(q) => walk_query(q, &values_q),
        sast::Statement::Insert(ins) => {
            if let Some(src) = &mut ins.source {
                walk_query(src, &values_q)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// PostgreSQL jsonb existence operators `?`, `?|`, `?&` cannot be
/// tokenised by sqlparser (it stops at `?`), so rewrite them outside
/// string literals/comments to `OPERATOR(pg_catalog.?)` spellings
/// sqlparser does accept (`@@@`/`@@@@` sentinels for `?|`/`?&`, which
/// sqlparser cannot tokenise even inside `OPERATOR(...)`);
/// `plan_binary` lowers those to the internal
/// `__json_exists*` functions (M7). A `?` is only rewritten in
/// operator position (preceded by a value-ending token), so bind
/// placeholders (`= ?`, `(?, ?)`) pass through untouched.
pub(crate) fn rewrite_json_existence_ops(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 16);
    let mut i = 0usize;
    let mut prev_significant: Option<u8> = None;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' => {
                // String literal ('' is an escaped quote).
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
                out.push_str(&sql[start..i]);
                prev_significant = Some(b'\'');
            }
            b'"' => {
                let start = i;
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += 1;
                }
                if i < bytes.len() {
                    i += 1;
                }
                out.push_str(&sql[start..i]);
                prev_significant = Some(b'"');
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                let start = i;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                out.push_str(&sql[start..i]);
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                let start = i;
                let mut depth = 0usize;
                while i < bytes.len() {
                    if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                out.push_str(&sql[start..i]);
            }
            b'?' => {
                let prev_ok = matches!(
                    prev_significant,
                    Some(b'\'') | Some(b'"') | Some(b')') | Some(b']')
                ) || prev_significant
                    .is_some_and(|c| c.is_ascii_alphanumeric() || c == b'_');
                let two = bytes.get(i + 1).copied();
                if prev_ok && two == Some(b'|') {
                    out.push_str(" OPERATOR(pg_catalog.@@@) ");
                    i += 2;
                    prev_significant = Some(b'|');
                } else if prev_ok && two == Some(b'&') {
                    out.push_str(" OPERATOR(pg_catalog.@@@@) ");
                    i += 2;
                    prev_significant = Some(b'&');
                } else if prev_ok {
                    out.push_str(" OPERATOR(pg_catalog.?) ");
                    i += 1;
                    prev_significant = Some(b'?');
                } else {
                    out.push('?');
                    i += 1;
                    prev_significant = Some(b'?');
                }
            }
            _ => {
                let ch_len = utf8_len(b);
                out.push_str(&sql[i..i + ch_len]);
                if !b.is_ascii_whitespace() {
                    prev_significant = Some(b);
                }
                i += ch_len;
            }
        }
    }
    out
}

/// `OPERATOR(pg_catalog.<op>)` with a native comparison/regex op
/// (`=`, `<>`, `~`, …) does not tokenise in sqlparser's generic
/// dialect — the parser stops at the operator character inside the
/// wrapper (pg_dump 18 emits this spelling in its catalog queries,
/// which blocked `pg_dump` against this server even after
/// `set_config` landed, constraints4 F6). Rewrite those spellings
/// to the bare operator outside string literals/comments/quoted
/// identifiers. Non-native operators keep their `OPERATOR(...)`
/// spelling (the planner unwraps `PGCustomBinaryOperator`), and a
/// non-`pg_catalog` qualifier is left untouched.
pub(crate) fn rewrite_qualified_operators(sql: &str) -> String {
    const NATIVE_OPS: [&str; 11] = [
        "=", "<>", "!=", "<", ">", "<=", ">=", "~", "~*", "!~", "!~*",
    ];
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    let mut prev_significant: Option<u8> = None;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' => {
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
                out.push_str(&sql[start..i]);
                prev_significant = Some(b'\'');
            }
            b'"' => {
                let start = i;
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += 1;
                }
                if i < bytes.len() {
                    i += 1;
                }
                out.push_str(&sql[start..i]);
                prev_significant = Some(b'"');
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                let start = i;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                out.push_str(&sql[start..i]);
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                let start = i;
                let mut depth = 0usize;
                while i < bytes.len() {
                    if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                out.push_str(&sql[start..i]);
            }
            _ => {
                // `OPERATOR(` at a word boundary? (immediate byte,
                // so `x OPERATOR(` qualifies but `xOPERATOR(` not)
                let word_boundary =
                    i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
                if word_boundary
                    && bytes.len().saturating_sub(i) >= 9
                    && bytes[i..i + 9].eq_ignore_ascii_case(b"OPERATOR(")
                {
                    let mut j = i + 9;
                    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    let schema_start = j;
                    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_')
                    {
                        j += 1;
                    }
                    let (schema, op_start) = if bytes.get(j) == Some(&b'.') {
                        (&sql[schema_start..j], j + 1)
                    } else {
                        ("", schema_start)
                    };
                    let mut k = op_start;
                    while k < bytes.len() && bytes[k] != b')' && !bytes[k].is_ascii_whitespace() {
                        k += 1;
                    }
                    let op = &sql[op_start..k];
                    while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                        k += 1;
                    }
                    if bytes.get(k) == Some(&b')')
                        && (schema.is_empty() || schema.eq_ignore_ascii_case("pg_catalog"))
                        && NATIVE_OPS.contains(&op)
                    {
                        out.push(' ');
                        out.push_str(op);
                        out.push(' ');
                        prev_significant = op.bytes().last();
                        i = k + 1;
                        continue;
                    }
                    // Not a native spelling: copy verbatim through ')'.
                    let end = if bytes.get(k) == Some(&b')') {
                        k + 1
                    } else {
                        k
                    };
                    out.push_str(&sql[i..end]);
                    prev_significant = Some(b')');
                    i = end;
                    continue;
                }
                let ch_len = utf8_len(b);
                out.push_str(&sql[i..i + ch_len]);
                if !b.is_ascii_whitespace() {
                    prev_significant = Some(b);
                }
                i += ch_len;
            }
        }
    }
    let _ = prev_significant;
    out
}

/// PostgreSQL window frame `EXCLUDE CURRENT ROW|GROUP|TIES` cannot
/// be parsed by sqlparser 0.64 (its `WindowFrame` has no exclude
/// field and the parser stops at `EXCLUDE`). Rewrite each occurrence
/// inside an `OVER (...)` spec by wrapping the window call:
/// `sum(x) OVER (... EXCLUDE TIES)` becomes
/// `__esuyo_win_exclude_ties(sum(x)) OVER (...)` with the EXCLUDE
/// clause deleted; `plan_function` unwraps the wrapper and threads
/// the exclusion into the planned frame (M4). Occurrences outside an
/// OVER spec (CREATE TABLE exclusion constraints, named-window
/// definitions) are left untouched.
pub(crate) fn rewrite_window_exclude(sql: &str) -> String {
    let mut cur = sql.to_string();
    for _ in 0..64 {
        match rewrite_one_window_exclude(&cur) {
            Some(next) => cur = next,
            None => break,
        }
    }
    cur
}

fn is_sql_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

fn skip_ws_comments(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
        } else if bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let mut depth = 0usize;
            while i < bytes.len() {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
        } else {
            break;
        }
    }
    i
}

fn read_sql_word(bytes: &[u8], from: usize) -> Option<(usize, usize)> {
    let start = skip_ws_comments(bytes, from);
    let mut i = start;
    while i < bytes.len() && is_sql_word_byte(bytes[i]) {
        i += 1;
    }
    if i > start {
        Some((start, i))
    } else {
        None
    }
}

fn sql_word_lower(bytes: &[u8], w: (usize, usize)) -> String {
    String::from_utf8_lossy(&bytes[w.0..w.1]).to_ascii_lowercase()
}

/// Paren stack for the EXCLUDE scan: `(open_pos, over_word_start,
/// def_name_range)` per nesting level.
type ExcludeParenStack = Vec<(usize, Option<usize>, Option<(usize, usize)>)>;

fn rewrite_one_window_exclude(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    // Paren stack: (open_pos, Some(over_word_start) if the '(' follows
    // OVER, Some(name_range) if the '(' follows `name AS` — a named
    // window / CTE definition paren). Matching pairs recorded as
    // (close_pos, open_pos) as they close (only pairs closed before
    // the EXCLUDE are needed).
    let mut stack: ExcludeParenStack = Vec::new();
    let mut pairs: Vec<(usize, usize)> = Vec::new();
    let mut last_word: Option<(usize, usize)> = None;
    let mut prev_word: Option<(usize, usize)> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' => {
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
                last_word = None;
            }
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if bytes.get(i + 1) == Some(&b'"') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                last_word = None;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i = skip_ws_comments(bytes, i);
            }
            b'(' => {
                let over = last_word
                    .filter(|w| sql_word_lower(bytes, *w) == "over")
                    .map(|w| w.0);
                // `name AS (...)`: a named-window (or CTE) definition
                // paren — remembered so an EXCLUDE directly inside it
                // can be encoded into the definition name (see
                // `try_named_window_exclude_rewrite`).
                let def_name = match (prev_word, last_word) {
                    (Some(p), Some(l)) if over.is_none() && sql_word_lower(bytes, l) == "as" => {
                        Some(p)
                    }
                    _ => None,
                };
                stack.push((i, over, def_name));
                last_word = None;
                prev_word = None;
                i += 1;
            }
            b')' => {
                if let Some((open, _, _)) = stack.pop() {
                    pairs.push((i, open));
                }
                last_word = None;
                prev_word = None;
                i += 1;
            }
            _ if is_sql_word_byte(b) && !b.is_ascii_digit() => {
                let start = i;
                while i < bytes.len() && is_sql_word_byte(bytes[i]) {
                    i += 1;
                }
                let w = (start, i);
                if sql_word_lower(bytes, w) == "exclude" {
                    if let Some(next) = try_window_exclude_rewrite(sql, bytes, w, &stack, &pairs) {
                        return Some(next);
                    }
                }
                prev_word = last_word;
                last_word = Some(w);
            }
            _ => {
                if !b.is_ascii_whitespace() {
                    last_word = None;
                    prev_word = None;
                }
                i += 1;
            }
        }
    }
    None
}

fn try_window_exclude_rewrite(
    sql: &str,
    bytes: &[u8],
    exclude_word: (usize, usize),
    stack: &ExcludeParenStack,
    pairs: &[(usize, usize)],
) -> Option<String> {
    let (mode_suffix, mode_end) = {
        let w1 = read_sql_word(bytes, exclude_word.1)?;
        match sql_word_lower(bytes, w1).as_str() {
            // `EXCLUDE NO OTHERS` is the default (no exclusion):
            // simply delete the clause — no wrapper needed, in
            // inline frames and named definitions alike (F1).
            "no" => {
                let w2 = read_sql_word(bytes, w1.1)?;
                if sql_word_lower(bytes, w2) != "others" {
                    return None;
                }
                return Some(format!("{}{}", &sql[..exclude_word.0], &sql[w2.1..]));
            }
            "group" => ("_group", w1.1),
            "ties" => ("_ties", w1.1),
            "current" => {
                let w2 = read_sql_word(bytes, w1.1)?;
                if sql_word_lower(bytes, w2) != "row" {
                    return None;
                }
                ("_current_row", w2.1)
            }
            _ => return None,
        }
    };
    // Named-window definition (`WINDOW w AS (... EXCLUDE...)`):
    // the innermost `name AS (` paren is above any OVER paren (or
    // there is none). Encode the exclusion into the definition
    // name and rename references; the planner decodes the suffix
    // back into the frame (F1, round 3).
    let def_idx = stack.iter().rposition(|(_, _, d)| d.is_some());
    let over_idx = stack.iter().rposition(|(_, o, _)| o.is_some());
    if let Some(di) = def_idx {
        if over_idx.is_none_or(|oi| di > oi) {
            let name_range = stack[di].2?;
            return try_named_window_exclude_rewrite(
                sql,
                bytes,
                exclude_word,
                mode_suffix,
                mode_end,
                name_range,
            );
        }
    }
    // Innermost unmatched OVER (...) spec paren.
    let over_start = stack.iter().rev().find_map(|(_, over, _)| *over)?;
    // The token right before OVER must be the call's closing paren.
    let mut j = over_start;
    while j > 0 && bytes[j - 1].is_ascii_whitespace() {
        j -= 1;
    }
    if j == 0 || bytes[j - 1] != b')' {
        return None;
    }
    let close_pos = j - 1;
    let find_open = |close: usize| pairs.iter().find(|(c, _)| *c == close).map(|(_, o)| *o);
    let mut open_pos = find_open(close_pos)?;
    let name_start_of = |open: usize| -> usize {
        // Skip any whitespace between the name and its '(' (e.g.
        // `FILTER (WHERE...)`), then walk back over the possibly
        // schema-qualified name.
        let mut s = open;
        while s > 0 && bytes[s - 1].is_ascii_whitespace() {
            s -= 1;
        }
        while s > 0
            && (is_sql_word_byte(bytes[s - 1]) || bytes[s - 1] == b'.' || bytes[s - 1] == b'"')
        {
            s -= 1;
        }
        s
    };
    let last_component = |from: usize, to: usize| -> String {
        let text = &sql[from..to];
        text.rsplit('.')
            .next()
            .unwrap_or(text)
            .trim()
            .trim_matches('"')
            .to_ascii_lowercase()
    };
    let mut fn_start = name_start_of(open_pos);
    if last_component(fn_start, open_pos) == "filter" {
        // `count(*) FILTER (WHERE...) OVER (...)`: wrap from the
        // aggregate call whose parens precede FILTER.
        let mut k = fn_start;
        while k > 0 && bytes[k - 1].is_ascii_whitespace() {
            k -= 1;
        }
        if k == 0 || bytes[k - 1] != b')' {
            return None;
        }
        open_pos = find_open(k - 1)?;
        fn_start = name_start_of(open_pos);
    }
    if fn_start >= open_pos {
        return None;
    }
    let wrapper = format!("__esuyo_win_exclude{mode_suffix}(");
    let mut out = String::with_capacity(sql.len() + wrapper.len() + 2);
    out.push_str(&sql[..fn_start]);
    out.push_str(&wrapper);
    out.push_str(&sql[fn_start..close_pos + 1]);
    out.push(')');
    out.push_str(&sql[close_pos + 1..exclude_word.0]);
    out.push_str(&sql[mode_end..]);
    Some(out)
}

/// Named-window `EXCLUDE` rewrite (F1): `WINDOW w AS (spec EXCLUDE
/// TIES)` becomes `WINDOW w__esuyo_exclude_ties AS (spec)` with
/// every window reference to `w` renamed to the encoded name; the
/// planner strips the suffix back into `WindowExclude` when the
/// definition is resolved ([`super::plan`] decoding in
/// `resolve_window_spec`). Only unquoted identifiers are renamed;
/// a quoted window name keeps the old `42601` behaviour.
fn try_named_window_exclude_rewrite(
    sql: &str,
    bytes: &[u8],
    exclude_word: (usize, usize),
    mode_suffix: &str,
    mode_end: usize,
    name_range: (usize, usize),
) -> Option<String> {
    let name_text = &sql[name_range.0..name_range.1];
    if !name_text.bytes().all(|b| is_sql_word_byte(b) && b != b'"') || name_text.is_empty() {
        return None;
    }
    let name_lower = name_text.to_ascii_lowercase();
    let new_name = format!("{name_text}__esuyo_exclude{mode_suffix}");
    let mut edits: Vec<(usize, usize, String)> = vec![
        (name_range.0, name_range.1, new_name.clone()),
        (exclude_word.0, mode_end, String::new()),
    ];
    for r in named_window_ref_ranges(sql, bytes, &name_lower, name_range) {
        edits.push((r.0, r.1, new_name.clone()));
    }
    edits.sort_by_key(|e| e.0);
    let mut out = String::with_capacity(sql.len() + 64);
    let mut cur = 0usize;
    for (s, e, rep) in edits {
        if s < cur {
            return None;
        }
        out.push_str(&sql[cur..s]);
        out.push_str(&rep);
        cur = e;
    }
    out.push_str(&sql[cur..]);
    Some(out)
}

/// Word ranges of window *references* to `name_lower` in `sql`:
/// `OVER name`, the first word inside an `OVER (...)` spec or a
/// `name AS (...)` definition paren (chained named windows), and a
/// bare `AS name` inside a `WINDOW` clause. The definition name
/// itself (`def_name_range`) is excluded. Strings, quoted
/// identifiers and comments are skipped.
fn named_window_ref_ranges(
    _sql: &str,
    bytes: &[u8],
    name_lower: &str,
    def_name_range: (usize, usize),
) -> Vec<(usize, usize)> {
    #[derive(Clone, Copy, PartialEq)]
    enum ParenKind {
        Over,
        Def,
        Other,
    }
    let lower = |w: (usize, usize)| sql_word_lower(bytes, w);
    let mut refs = Vec::new();
    let mut stack: Vec<ParenKind> = Vec::new();
    let mut window_stack: Vec<bool> = Vec::new();
    let mut in_window = false;
    let mut last_word: Option<(usize, usize)> = None;
    let mut prev_word: Option<(usize, usize)> = None;
    let mut first_pending = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' => {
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
                last_word = None;
                prev_word = None;
                first_pending = false;
            }
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if bytes.get(i + 1) == Some(&b'"') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                last_word = None;
                prev_word = None;
                first_pending = false;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i = skip_ws_comments(bytes, i);
            }
            b'(' => {
                let kind = if last_word.is_some_and(|w| lower(w) == "over") {
                    ParenKind::Over
                } else if last_word.is_some_and(|w| lower(w) == "as") && prev_word.is_some() {
                    ParenKind::Def
                } else {
                    ParenKind::Other
                };
                stack.push(kind);
                window_stack.push(in_window);
                in_window = false;
                first_pending = true;
                last_word = None;
                prev_word = None;
                i += 1;
            }
            b')' => {
                stack.pop();
                in_window = window_stack.pop().unwrap_or(false);
                first_pending = false;
                last_word = None;
                prev_word = None;
                i += 1;
            }
            _ if is_sql_word_byte(b) && !b.is_ascii_digit() => {
                let start = i;
                while i < bytes.len() && is_sql_word_byte(bytes[i]) {
                    i += 1;
                }
                let w = (start, i);
                let lw = lower(w);
                if lw == name_lower && w != def_name_range {
                    // `OVER name` / `AS name`: the word immediately
                    // before the reference is `last_word`.
                    let last_lw = last_word.map(lower);
                    let is_ref = last_lw.as_deref() == Some("over")
                        || (first_pending
                            && matches!(stack.last(), Some(ParenKind::Over | ParenKind::Def)))
                        || (in_window && last_lw.as_deref() == Some("as"));
                    if is_ref {
                        refs.push(w);
                    }
                }
                match lw.as_str() {
                    "window" => in_window = true,
                    "order" | "group" | "limit" | "offset" | "having" | "fetch" | "union"
                    | "intersect" | "except" => in_window = false,
                    _ => {}
                }
                prev_word = last_word;
                last_word = Some(w);
                first_pending = false;
            }
            _ => {
                if !b.is_ascii_whitespace() {
                    last_word = None;
                    prev_word = None;
                    first_pending = false;
                }
                i += 1;
            }
        }
    }
    refs
}

fn utf8_len(b: u8) -> usize {
    match b {
        0x00..=0x7f => 1,
        0xc0..=0xdf => 2,
        0xe0..=0xef => 3,
        _ => 4,
    }
}

pub(crate) fn rewrite_generate_series(stmt: &mut sast::Statement) -> Result<()> {
    match stmt {
        sast::Statement::Query(q) => tf_walk_query(q),
        sast::Statement::Insert(ins) => {
            if let Some(src) = &mut ins.source {
                tf_walk_query(src)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn tf_walk_query(q: &mut sast::Query) -> Result<()> {
    if let Some(with) = &mut q.with {
        for cte in with.cte_tables.iter_mut() {
            tf_walk_query(&mut cte.query)?;
        }
    }
    tf_walk_set_expr(&mut q.body)
}

fn tf_walk_set_expr(body: &mut sast::SetExpr) -> Result<()> {
    match body {
        sast::SetExpr::Select(sel) => {
            for tfj in sel.from.iter_mut() {
                tf_walk_twj(tfj)?;
            }
            Ok(())
        }
        sast::SetExpr::Query(q) => tf_walk_query(q),
        sast::SetExpr::SetOperation { left, right, .. } => {
            tf_walk_set_expr(left)?;
            tf_walk_set_expr(right)
        }
        _ => Ok(()),
    }
}

fn tf_walk_twj(tfj: &mut sast::TableWithJoins) -> Result<()> {
    tf_walk_tf(&mut tfj.relation)?;
    for j in tfj.joins.iter_mut() {
        tf_walk_tf(&mut j.relation)?;
    }
    Ok(())
}

/// Parse a fixed SQL string into a `Query` (stub derived tables below).
fn parse_query_sql(sql: &str) -> Option<sast::Query> {
    let dialect = sqlparser::dialect::GenericDialect {};
    match sqlparser::parser::Parser::parse_sql(&dialect, sql)
        .ok()?
        .into_iter()
        .next()?
    {
        sast::Statement::Query(q) => Some(*q),
        _ => None,
    }
}

/// Lowercased final component of an object name (`pg_catalog.foo` -> `foo`).
fn object_name_last_lower(name: &sast::ObjectName) -> String {
    match name.0.last() {
        Some(sast::ObjectNamePart::Identifier(id)) => id.value.to_ascii_lowercase(),
        _ => String::new(),
    }
}

/// Stub derived tables for table-valued functions real clients call in
/// FROM with no server state behind them: psql `\dx` lists
/// `pg_available_extensions()` (none installed here, so empty), and
/// pgjdbc `getSQLKeywords()` reads `pg_get_keywords()` filtering out
/// the standard keywords with `<> ALL (...)` — that aggregate NPEs
/// client-side on an empty result, so the stub must yield at least
/// the PostgreSQL-specific (non-standard) keywords pgjdbc expects.
fn tvf_stub_query(name: &str) -> Option<sast::Query> {
    match name {
        "pg_available_extensions" => parse_query_sql(
            "SELECT NULL AS name, NULL AS default_version, NULL AS comment WHERE false",
        ),
        "pg_get_keywords" => {
            const WORDS: &[&str] = &[
                "analyse",
                "concurrently",
                "returning",
                "freeze",
                "ilike",
                "verbose",
                "checkpoint",
                "listen",
                "notify",
                "unlisten",
                "reindex",
                "reset",
                "discard",
                "cluster",
                "comment",
                "vacuum",
                "begin",
                "do",
            ];
            let mut sql =
                String::from("SELECT 'analyse' AS word, 'U' AS catcode, true AS barelabel");
            for word in &WORDS[1..] {
                sql.push_str(&format!(" UNION ALL SELECT '{word}', 'U', true"));
            }
            parse_query_sql(&sql)
        }
        _ => None,
    }
}

fn tf_walk_tf(tf: &mut sast::TableFactor) -> Result<()> {
    match tf {
        sast::TableFactor::TableFunction { expr, alias } => {
            let stub_q = match expr {
                sast::Expr::Function(f) => tvf_stub_query(&func_last_name(f)),
                _ => None,
            };
            let gs_q = generate_series_values(expr);
            let single_col = gs_q.is_some();
            if let Some(values_q) = gs_q.or(stub_q) {
                let mut taken_alias = alias.take();
                // Replacing the factor with a derived table must not
                // drop a decoration (shared guard, issues #298/#300).
                super::table_decorations::refuse_dropped_table_decorations(tf)?;
                // PostgreSQL: a bare table alias on a single-column
                // function renames the output column (`FROM
                // generate_series(1,2) g` – header and reference are
                // `g`); model it with an explicit column alias (M6).
                if single_col {
                    if let Some(a) = &mut taken_alias {
                        if a.columns.is_empty() {
                            a.columns =
                                vec![sast::TableAliasColumnDef::from_name(a.name.value.clone())];
                        }
                    }
                }
                *tf = sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(values_q),
                    alias: taken_alias,
                    sample: None,
                };
            }
        }
        // `FROM pg_available_extensions() ae(...)` also parses as a
        // bare function factor in some shapes.
        sast::TableFactor::Function { name, alias, .. } => {
            let stub_q = tvf_stub_query(&object_name_last_lower(name));
            if let Some(values_q) = stub_q {
                let taken_alias = alias.take();
                // Stub conversion drops every decoration the shared
                // guard does not honour (`WITH ORDINALITY` on a stub
                // has no ordinality column to emit, issue #300).
                super::table_decorations::refuse_dropped_table_decorations(tf)?;
                *tf = sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(values_q),
                    alias: taken_alias,
                    sample: None,
                };
            }
        }
        // sqlparser 0.64 parses `FROM generate_series(1, 3) AS s(r)` as a
        // Table factor with `args` (a table-valued function call), not
        // TableFunction.
        sast::TableFactor::Table {
            name,
            alias,
            args,
            with_ordinality,
            ..
        } => {
            let is_gs = matches!(name.0.last(), Some(sast::ObjectNamePart::Identifier(id)) if id.value.eq_ignore_ascii_case("generate_series"));
            if args.is_some() {
                let stub_q = tvf_stub_query(&object_name_last_lower(name));
                if let Some(values_q) = stub_q {
                    let taken_alias = alias.take();
                    // Stub conversion (issue #300): refuse every
                    // decoration it would drop (sample, ordinality,
                    // hints, `*`, ...) via the shared guard; `ONLY`
                    // passes as a no-op.
                    super::table_decorations::refuse_dropped_table_decorations(tf)?;
                    *tf = sast::TableFactor::Derived {
                        lateral: false,
                        subquery: Box::new(values_q),
                        alias: taken_alias,
                        sample: None,
                    };
                    return Ok(());
                }
            }
            if is_gs {
                if let Some(targs) = args.as_ref() {
                    if let Some(nums) = fn_arg_slice_ints(&targs.args) {
                        if let Some(values_q) = generate_series_values_from_nums(&nums) {
                            let ordinality = *with_ordinality;
                            let taken_alias = alias.take();
                            super::table_decorations::refuse_dropped_table_decorations(tf)?;
                            // This legacy fallback builds a
                            // single-column VALUES list, so it cannot
                            // honour WITH ORDINALITY (the TVF rewrite
                            // above handles that form first); refuse
                            // instead of dropping it.
                            if ordinality {
                                return Err(Error::Unsupported(
                                    "WITH ORDINALITY on generate_series(...) in this form is not supported yet".into(),
                                ));
                            }
                            *tf = sast::TableFactor::Derived {
                                lateral: false,
                                subquery: Box::new(values_q),
                                alias: taken_alias,
                                sample: None,
                            };
                        }
                    }
                }
            }
        }
        sast::TableFactor::Derived { subquery, .. } => tf_walk_query(subquery)?,
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => tf_walk_twj(table_with_joins)?,
        _ => {}
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Correlated scalar / EXISTS subqueries -> LEFT JOIN derived tables
//
// The planner rejects correlated subqueries, but psql's describe queries
// use narrow, predictable shapes, e.g.
//   (SELECT pg_catalog.pg_get_expr(ad.adbin, ad.adrelid)
//      FROM pg_catalog.pg_attrdef ad
//     WHERE ad.adrelid = a.attrelid AND ad.adnum = a.attnum)
//   NOT EXISTS (SELECT 1 FROM pg_type el
//                WHERE el.oid = t.typelem AND el.typarray = t.oid)
// (SELECT c.relkind = 'c' FROM pg_class c WHERE c.oid = t.typrelid)
//
// For a SELECT, each such subquery whose WHERE is a conjunction of
// inner-only conjuncts and `inner = outer` equalities is rewritten to a
// LEFT JOIN against a derived table built from the subquery with the
// correlated conjuncts removed; equality columns are projected from the
// derived table and matched in the JOIN... ON. The subquery expression
// becomes a qualified derived column (scalar) or
// `__pg_exists IS [NOT] NULL` (EXISTS). Uncorrelated subqueries are left
// alone (the
// planner handles those). Shapes outside this pattern are left to fail
// with the usual unsupported error. Derived-row multiplication can only
// occur when several inner rows match the same outer row; for the
// catalog lookups psql performs the correlated columns are unique keys
// (oids / (relid, attnum)), so this does not arise in practice.
// ---------------------------------------------------------------------------

struct CorrPlan {
    derived: sast::Query,
    on: sast::Expr,
    alias: String,
    replacement: sast::Expr,
}

fn corr_aliases_of_tf(tf: &sast::TableFactor, out: &mut HashSet<String>) {
    match tf {
        sast::TableFactor::Table { name, alias, .. } => {
            if let Some(a) = alias {
                out.insert(a.name.value.to_ascii_lowercase());
            } else if let Some(sast::ObjectNamePart::Identifier(id)) = name.0.last() {
                out.insert(id.value.to_ascii_lowercase());
            }
        }
        sast::TableFactor::Derived { alias: Some(a), .. } => {
            out.insert(a.name.value.to_ascii_lowercase());
        }
        sast::TableFactor::TableFunction { alias: Some(a), .. } => {
            out.insert(a.name.value.to_ascii_lowercase());
        }
        sast::TableFactor::Function { name, alias, .. } => {
            if let Some(a) = alias {
                out.insert(a.name.value.to_ascii_lowercase());
            } else if let Some(sast::ObjectNamePart::Identifier(id)) = name.0.last() {
                out.insert(id.value.to_ascii_lowercase());
            }
        }
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => corr_aliases_of_twj(table_with_joins, out),
        _ => {}
    }
}

pub(crate) fn corr_aliases_of_twj(tfj: &sast::TableWithJoins, out: &mut HashSet<String>) {
    corr_aliases_of_tf(&tfj.relation, out);
    for j in &tfj.joins {
        corr_aliases_of_tf(&j.relation, out);
    }
}

pub(crate) fn corr_split_and(expr: &sast::Expr, out: &mut Vec<sast::Expr>) {
    // Iterative in-order flattening of the AND tree (Finding 8);
    // leaves are emitted left-to-right exactly as the recursive form.
    let mut stack: Vec<&sast::Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            sast::Expr::BinaryOp {
                left,
                op: sast::BinaryOperator::And,
                right,
            } => {
                stack.push(right);
                stack.push(left);
            }
            other => out.push(other.clone()),
        }
    }
}

pub(crate) fn corr_and_of(exprs: Vec<sast::Expr>) -> Option<sast::Expr> {
    let mut iter = exprs.into_iter();
    let first = iter.next()?;
    Some(iter.fold(first, |acc, e| sast::Expr::BinaryOp {
        left: Box::new(acc),
        op: sast::BinaryOperator::And,
        right: Box::new(e),
    }))
}

/// (qualified first-components, unqualified identifiers) referenced.
pub(crate) fn corr_refs(expr: &sast::Expr) -> (HashSet<String>, Vec<String>) {
    let mut qualified: HashSet<String> = HashSet::new();
    let mut unqualified: Vec<String> = Vec::new();
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        match e {
            sast::Expr::CompoundIdentifier(parts) => {
                if let Some(first) = parts.first() {
                    // Only the qualifier counts when the identifier is
                    // actually qualified (2+ parts).
                    if parts.len() > 1 {
                        qualified.insert(first.value.to_ascii_lowercase());
                    } else {
                        unqualified.push(first.value.to_ascii_lowercase());
                    }
                }
            }
            sast::Expr::Identifier(id) => {
                unqualified.push(id.value.to_ascii_lowercase());
            }
            _ => {}
        }
        Ok(())
    });
    (qualified, unqualified)
}

fn corr_qualified_ref(
    expr: &sast::Expr,
    inner: &HashSet<String>,
    outer: &HashSet<String>,
) -> (bool, bool, bool) {
    // (has_inner, has_outer, unqualified_only)
    let (qualified, unqualified) = corr_refs(expr);
    let has_inner = qualified.iter().any(|q| inner.contains(q));
    let has_outer = qualified.iter().any(|q| outer.contains(q));
    let unqualified_only = qualified.is_empty() && !unqualified.is_empty();
    (has_inner, has_outer, unqualified_only)
}

#[allow(clippy::too_many_lines)]
fn corr_analyze(
    q: &sast::Query,
    outer: &HashSet<String>,
    alias: &str,
    exists_negated: Option<bool>,
) -> Option<CorrPlan> {
    if q.with.is_some() {
        return None;
    }
    let sast::SetExpr::Select(inner_sel0) = q.body.as_ref() else {
        return None;
    };
    let mut inner_aliases: HashSet<String> = HashSet::new();
    for tfj in &inner_sel0.from {
        corr_aliases_of_twj(tfj, &mut inner_aliases);
    }
    if inner_aliases.is_empty() || inner_aliases.iter().any(|a| outer.contains(a)) {
        return None;
    }
    // Unrewritten table-valued functions in the subquery FROM (e.g.
    // `generate_series(0, array_upper(pr.prattrs, 1))` in psql's
    // publications query — non-literal bounds survive
    // `rewrite_generate_series`) cannot survive the JOIN rewrite:
    // the derived table would still carry the SRF factor and fail
    // planning. Bail so the caller degrades the whole correlated
    // catalog subquery to NULL instead.
    fn tf_is_srf(tf: &sast::TableFactor) -> bool {
        match tf {
            sast::TableFactor::TableFunction { .. } => true,
            sast::TableFactor::Table { args, .. } => {
                matches!(args, Some(a) if !a.args.is_empty())
            }
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                tf_is_srf(&table_with_joins.relation)
                    || table_with_joins
                        .joins
                        .iter()
                        .any(|j| tf_is_srf(&j.relation))
            }
            _ => false,
        }
    }
    if inner_sel0
        .from
        .iter()
        .any(|tfj| tf_is_srf(&tfj.relation) || tfj.joins.iter().any(|j| tf_is_srf(&j.relation)))
    {
        return None;
    }
    let mut conjuncts: Vec<sast::Expr> = Vec::new();
    if let Some(sel) = &inner_sel0.selection {
        corr_split_and(sel, &mut conjuncts);
    }
    let mut inner_only: Vec<sast::Expr> = Vec::new();
    let mut corr_pairs: Vec<(sast::Expr, sast::Expr)> = Vec::new();
    for c in &conjuncts {
        let sast::Expr::BinaryOp {
            left,
            op: sast::BinaryOperator::Eq,
            right,
        } = c
        else {
            // Non-equality conjunct referencing the outer query: bail.
            let (_, has_outer, _) = corr_qualified_ref(c, &inner_aliases, outer);
            if has_outer {
                return None;
            }
            inner_only.push(c.clone());
            continue;
        };
        let (li, lo, lu) = corr_qualified_ref(left, &inner_aliases, outer);
        let (ri, ro, ru) = corr_qualified_ref(right, &inner_aliases, outer);
        if (li && lo) || (ri && ro) {
            return None; // side mixes inner and outer refs
        }
        let left_inner = li && !lo;
        let right_inner = ri && !ro;
        let left_outer_qualified = lo && !li;
        let right_outer_qualified = ro && !ri;
        if left_inner && right_outer_qualified {
            corr_pairs.push(((**left).clone(), (**right).clone()));
        } else if right_inner && left_outer_qualified {
            corr_pairs.push(((**right).clone(), (**left).clone()));
        } else if lu && right_outer_qualified && !ri {
            // Unqualified (inner) column = outer column.
            corr_pairs.push(((**left).clone(), (**right).clone()));
        } else if ru && left_outer_qualified && !li {
            corr_pairs.push(((**right).clone(), (**left).clone()));
        } else if li || ri || lo || ro {
            // References one side only (or unqualified): inner-only.
            if lo || ro {
                return None;
            }
            inner_only.push(c.clone());
        } else {
            inner_only.push(c.clone());
        }
    }
    if corr_pairs.is_empty() {
        return None;
    }
    // Build the derived query from a clone of the subquery.
    let mut derived_sel = inner_sel0.clone();
    let mut proj: Vec<sast::SelectItem> = Vec::new();
    let out_name = match exists_negated {
        None => {
            let only = match derived_sel.projection.as_slice() {
                [sast::SelectItem::UnnamedExpr(e)] => e.clone(),
                _ => return None,
            };
            proj.push(sast::SelectItem::ExprWithAlias {
                expr: only,
                alias: sast::Ident::new("__pg_subq_out"),
            });
            "__pg_subq_out"
        }
        Some(_) => {
            proj.push(sast::SelectItem::ExprWithAlias {
                expr: sast::Expr::Value(sast::Value::Number("1".to_string(), false).into()),
                alias: sast::Ident::new("__pg_exists"),
            });
            "__pg_exists"
        }
    };
    let mut on_parts: Vec<sast::Expr> = Vec::new();
    for (k, (inner_e, outer_e)) in corr_pairs.iter().enumerate() {
        let corr_name = format!("__pg_corr_{k}");
        proj.push(sast::SelectItem::ExprWithAlias {
            expr: inner_e.clone(),
            alias: sast::Ident::new(corr_name.clone()),
        });
        on_parts.push(sast::Expr::BinaryOp {
            left: Box::new(sast::Expr::CompoundIdentifier(vec![
                sast::Ident::new(alias.to_string()),
                sast::Ident::new(corr_name),
            ])),
            op: sast::BinaryOperator::Eq,
            right: Box::new(outer_e.clone()),
        });
    }
    derived_sel.projection = proj;
    derived_sel.selection = corr_and_of(inner_only);
    let mut derived = q.clone();
    derived.body = Box::new(sast::SetExpr::Select(derived_sel));
    let qualified_out = sast::Expr::CompoundIdentifier(vec![
        sast::Ident::new(alias.to_string()),
        sast::Ident::new(out_name),
    ]);
    let replacement = match exists_negated {
        None => qualified_out,
        Some(false) => sast::Expr::IsNotNull(Box::new(qualified_out)),
        Some(true) => sast::Expr::IsNull(Box::new(qualified_out)),
    };
    Some(CorrPlan {
        derived,
        on: corr_and_of(on_parts)?,
        alias: alias.to_string(),
        replacement,
    })
}

fn corr_find(
    expr: &sast::Expr,
    outer: &HashSet<String>,
    alias: &str,
) -> Option<(String, CorrPlan)> {
    let mut found: Option<(String, CorrPlan)> = None;
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        if found.is_some() {
            return Ok(());
        }
        match e {
            sast::Expr::Subquery(q) => {
                if let Some(plan) = corr_analyze(q, outer, alias, None) {
                    found = Some((e.to_string(), plan));
                }
            }
            sast::Expr::Exists { subquery, negated } => {
                if let Some(plan) = corr_analyze(subquery, outer, alias, Some(*negated)) {
                    found = Some((e.to_string(), plan));
                }
            }
            _ => {}
        }
        Ok(())
    });
    found
}

fn corr_replace_once(expr: &mut sast::Expr, text: &str, replacement: &sast::Expr) {
    let mut done = false;
    let _ = walk_expr_mut(expr, &mut |e: &mut sast::Expr| {
        if !done && e.to_string() == text {
            *e = replacement.clone();
            done = true;
        }
        Ok(())
    });
}

fn corr_push_join(sel: &mut sast::Select, plan: CorrPlan) {
    if let Some(first) = sel.from.first_mut() {
        first.joins.push(sast::Join {
            relation: sast::TableFactor::Derived {
                lateral: false,
                subquery: Box::new(plan.derived),
                alias: Some(sast::TableAlias {
                    explicit: false,
                    name: sast::Ident::new(plan.alias),
                    columns: Vec::new(),
                    at: None,
                }),
                sample: None,
            },
            global: false,
            join_operator: sast::JoinOperator::Left(sast::JoinConstraint::On(plan.on)),
        });
    }
}

pub(crate) fn text_refs_alias(text: &str, alias: &str) -> bool {
    let needle = format!("{alias}.");
    let bytes = text.as_bytes();
    let mut start = 0usize;
    while let Some(pos) = text[start..].find(&needle) {
        let at = start + pos;
        let prev_ok = at == 0 || !(bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_');
        if prev_ok {
            return true;
        }
        start = at + needle.len();
    }
    false
}

/// Fallback for correlated catalog subqueries whose shape the JOIN
/// rewrite cannot handle (e.g. psql's `\dD` collation lookup with a
/// `<>` conjunct mixing outer and inner columns): degrade to NULL
/// (scalar) / the empty-table EXISTS outcome. Scoped to subqueries
/// whose FROM tables are all virtual catalogs and which reference an
/// outer alias -- user-table correlated subqueries stay Unsupported.
fn corr_find_catalog_correlated(
    expr: &sast::Expr,
    outer: &HashSet<String>,
) -> Option<(String, sast::Expr)> {
    let mut found: Option<(String, sast::Expr)> = None;
    let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
        if found.is_some() {
            return Ok(());
        }
        let (q_owned, replacement) = match e {
            sast::Expr::Subquery(q) => ((**q).clone(), sast::Expr::Value(sast::Value::Null.into())),
            sast::Expr::Exists { subquery, negated } => (
                (**subquery).clone(),
                sast::Expr::Value(sast::Value::Boolean(*negated).into()),
            ),
            _ => return Ok(()),
        };
        let q = &q_owned;
        let mut bases: std::collections::HashMap<String, String> = std::collections::HashMap::new();
        collect_aliases_query(q, &mut bases);
        let all_catalog = !bases.is_empty()
            && bases.values().all(|b| {
                is_virtual_name(b.as_str())
                    || b.starts_with("pg_")
                    // Table-valued functions (e.g. the publications
                    // query's `generate_series(0, array_upper(...)) s`)
                    // are not relations; their alias mapping must not
                    // defeat the all-catalog check.
                    || matches!(
                        b.as_str(),
                        "generate_series"
                            | "unnest"
                            | "pg_partition_ancestors"
                            | "pg_partition_tree"
                            | "pg_options_to_table"
                            | "ts_token_type"
                    )
            });
        if !all_catalog {
            return Ok(());
        }
        let text_all = q.to_string().to_ascii_lowercase();
        if outer.iter().any(|a| text_refs_alias(&text_all, a)) {
            found = Some((e.to_string(), replacement));
        }
        Ok(())
    });
    found
}

fn corr_degrade_expr(expr: &mut sast::Expr, outer: &HashSet<String>) -> bool {
    let Some((text, replacement)) = corr_find_catalog_correlated(expr, outer) else {
        return false;
    };
    corr_replace_once(expr, &text, &replacement);
    true
}

fn corr_apply_to_expr(
    expr: &mut sast::Expr,
    outer: &HashSet<String>,
    alias: &str,
) -> Option<CorrPlan> {
    let (text, plan) = corr_find(expr, outer, alias)?;
    corr_replace_once(expr, &text, &plan.replacement);
    Some(plan)
}

/// Whether a table factor (recursively through nested joins; derived
/// tables are not descended into) names a virtual catalog relation.
fn corr_tf_mentions_virtual(tf: &sast::TableFactor) -> bool {
    match tf {
        sast::TableFactor::Table { name, .. } => name.0.last().is_some_and(|part| match part {
            sast::ObjectNamePart::Identifier(id) => is_virtual_name(&id.value.to_ascii_lowercase()),
            _ => false,
        }),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            corr_tf_mentions_virtual(&table_with_joins.relation)
                || table_with_joins
                    .joins
                    .iter()
                    .any(|j| corr_tf_mentions_virtual(&j.relation))
        }
        _ => false,
    }
}

fn corr_transform_select(sel: &mut sast::Select) {
    if sel.from.is_empty() {
        return;
    }
    // Wildcard projections (`SELECT *`, `SELECT t.*`) would leak the
    // derived rewrite columns (`__pg_subq_*`/`__pg_corr_*`) into the
    // result, so leave those selects untouched (the planner then
    // reports the correlated subquery as Unsupported, as before).
    // psql describe queries always use explicit projections.
    if sel.projection.iter().any(|item| {
        matches!(
            item,
            sast::SelectItem::Wildcard(_) | sast::SelectItem::QualifiedWildcard(_, _)
        )
    }) {
        return;
    }
    // The LEFT JOIN decorrelation below exists for psql/pgjdbc
    // *catalog* describe queries, where correlated columns are
    // unique keys.  On ordinary user tables several inner rows can
    // match one outer row and the rewrite would silently multiply
    // result rows, so only apply it when this SELECT's FROM touches
    // a virtual catalog relation; user-table correlated subqueries
    // keep the planner's documented Unsupported error.
    let touches_catalog = sel.from.iter().any(|tfj| {
        corr_tf_mentions_virtual(&tfj.relation)
            || tfj
                .joins
                .iter()
                .any(|j| corr_tf_mentions_virtual(&j.relation))
    });
    if !touches_catalog {
        return;
    }
    let mut outer: HashSet<String> = HashSet::new();
    for tfj in &sel.from {
        corr_aliases_of_twj(tfj, &mut outer);
    }
    let mut applied = 0usize;
    'outer_loop: for _ in 0..16 {
        let alias = format!("__pg_subq_{applied}");
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e) => Some(e),
                sast::SelectItem::ExprWithAlias { expr, .. } => Some(expr),
                _ => None,
            };
            if let Some(e) = e {
                if let Some(plan) = corr_apply_to_expr(e, &outer, &alias) {
                    corr_push_join(sel, plan);
                    applied += 1;
                    continue 'outer_loop;
                }
            }
        }
        if let Some(e) = &mut sel.selection {
            if let Some(plan) = corr_apply_to_expr(e, &outer, &alias) {
                corr_push_join(sel, plan);
                applied += 1;
                continue;
            }
        }
        if let Some(e) = &mut sel.having {
            if let Some(plan) = corr_apply_to_expr(e, &outer, &alias) {
                corr_push_join(sel, plan);
                applied += 1;
                continue;
            }
        }
        // No JOIN-rewritable subquery left: degrade any remaining
        // correlated *catalog* subquery to NULL / empty-EXISTS so
        // psql describe listings still render (see
        // corr_find_catalog_correlated).
        let mut degraded = false;
        for item in sel.projection.iter_mut() {
            let e = match item {
                sast::SelectItem::UnnamedExpr(e) => Some(e),
                sast::SelectItem::ExprWithAlias { expr, .. } => Some(expr),
                _ => None,
            };
            if let Some(e) = e {
                degraded |= corr_degrade_expr(e, &outer);
            }
        }
        if let Some(e) = &mut sel.selection {
            degraded |= corr_degrade_expr(e, &outer);
        }
        if let Some(e) = &mut sel.having {
            degraded |= corr_degrade_expr(e, &outer);
        }
        if degraded {
            applied += 1;
            continue;
        }
        let _ = applied;
        break;
    }
}

fn corr_walk_expr_subqueries(expr: &mut sast::Expr) {
    let _ = walk_expr_mut(expr, &mut |e: &mut sast::Expr| {
        match e {
            sast::Expr::Subquery(q) => corr_walk_query(q),
            sast::Expr::Exists { subquery, .. } => corr_walk_query(subquery),
            _ => {}
        }
        Ok(())
    });
}

fn corr_walk_tf(tf: &mut sast::TableFactor) {
    match tf {
        sast::TableFactor::Derived { subquery, .. } => corr_walk_query(subquery),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            corr_walk_tf(&mut table_with_joins.relation);
            for j in table_with_joins.joins.iter_mut() {
                corr_walk_tf(&mut j.relation);
            }
        }
        sast::TableFactor::TableFunction { expr, .. } => corr_walk_expr_subqueries(expr),
        _ => {}
    }
}

fn corr_walk_set_expr(body: &mut sast::SetExpr) {
    match body {
        sast::SetExpr::Select(sel) => {
            corr_transform_select(sel);
            for tfj in sel.from.iter_mut() {
                corr_walk_tf(&mut tfj.relation);
                for j in tfj.joins.iter_mut() {
                    corr_walk_tf(&mut j.relation);
                }
            }
            for item in sel.projection.iter_mut() {
                match item {
                    sast::SelectItem::UnnamedExpr(e)
                    | sast::SelectItem::ExprWithAlias { expr: e, .. } => {
                        corr_walk_expr_subqueries(e);
                    }
                    _ => {}
                }
            }
            if let Some(e) = &mut sel.selection {
                corr_walk_expr_subqueries(e);
            }
            if let Some(e) = &mut sel.having {
                corr_walk_expr_subqueries(e);
            }
        }
        sast::SetExpr::Query(q) => corr_walk_query(q),
        sast::SetExpr::SetOperation { left, right, .. } => {
            corr_walk_set_expr(left);
            corr_walk_set_expr(right);
        }
        _ => {}
    }
}

fn corr_walk_query(q: &mut sast::Query) {
    if let Some(with) = &mut q.with {
        for cte in with.cte_tables.iter_mut() {
            corr_walk_query(&mut cte.query);
        }
    }
    corr_walk_set_expr(&mut q.body);
}

fn rewrite_correlated(stmt: &mut sast::Statement) {
    match stmt {
        sast::Statement::Query(q) => corr_walk_query(q),
        sast::Statement::Insert(ins) => {
            if let Some(src) = &mut ins.source {
                corr_walk_query(src);
            }
        }
        _ => {}
    }
}

pub(crate) fn func_last_name(func: &sast::Function) -> String {
    match func.name.0.last() {
        Some(sast::ObjectNamePart::Identifier(id)) => id.value.to_ascii_lowercase(),
        _ => String::new(),
    }
}

fn fn_first_array_arg(func: &sast::Function) -> Option<usize> {
    if let sast::FunctionArguments::List(list) = &func.args {
        if let Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(sast::Expr::Array(
            arr,
        )))) = list.args.first()
        {
            return Some(arr.elem.len());
        }
    }
    None
}

/// Nanoseconds in one interval unit word (months/years are
/// calendar-dependent and return `None`).
fn interval_unit_ns(unit: &str) -> Option<i128> {
    const SEC: i128 = 1_000_000_000;
    Some(match unit {
        "us" | "µs" | "microsecond" | "microseconds" => 1_000,
        "ms" | "millisecond" | "milliseconds" => 1_000_000,
        "s" | "sec" | "secs" | "second" | "seconds" => SEC,
        "m" | "min" | "mins" | "minute" | "minutes" => 60 * SEC,
        "h" | "hr" | "hrs" | "hour" | "hours" => 3_600 * SEC,
        "d" | "day" | "days" => 86_400 * SEC,
        "w" | "week" | "weeks" => 7 * 86_400 * SEC,
        _ => return None,
    })
}

/// Parse a PostgreSQL interval literal's text into nanoseconds.
/// Accepts the forms clients actually send (`'60 seconds'`, `'1 day'`,
/// `'10m'`, `'1h30m'`, `'01:30:00'`, fractional values, per-field signs).
/// Month/year units return `None` (left unsupported).
pub(crate) fn parse_interval_ns(text: &str) -> Option<i64> {
    let lowered = text.trim().to_ascii_lowercase();
    if lowered.is_empty() {
        return None;
    }
    // Clock form `[days ]HH:MM:SS[.fff]`: a leading sign applies to the
    // whole clock (PostgreSQL's clock input), as before.
    if lowered.contains(':') {
        let (sign, s) = if let Some(rest) = lowered.strip_prefix('-') {
            (-1i128, rest.trim())
        } else if let Some(rest) = lowered.strip_prefix('+') {
            (1i128, rest.trim())
        } else {
            (1i128, lowered.as_str())
        };
        if s.is_empty() {
            return None;
        }
        let mut total: i128 = 0;
        let mut parts = s.split_whitespace();
        let first = parts.next()?;
        let clock = if let Some(second) = parts.next() {
            if parts.next().is_some() {
                return None;
            }
            let days: i128 = first.parse().ok()?;
            total += days * 86_400 * 1_000_000_000;
            second
        } else {
            first
        };
        let mut it = clock.split(':');
        let h: i128 = it.next()?.parse().ok()?;
        let m: i128 = it.next()?.parse().ok()?;
        let sec: f64 = it.next()?.parse().ok()?;
        if it.next().is_some() || !(0..60).contains(&m) || !(0.0..60.0).contains(&sec) {
            return None;
        }
        total += h * 3_600 * 1_000_000_000 + m * 60 * 1_000_000_000 + (sec * 1e9) as i128;
        return i64::try_from(sign * total).ok();
    }
    // Number/unit sequence (`1h30m`, `1 day 2 hours`, bare number =
    // seconds). Each field carries its OWN sign; a leading sign belongs
    // to the first field only. PostgreSQL reads `-1 day 2 hours` as
    // -1 day + 2 hours, not -(1 day 2 hours): applying a single leading
    // sign to the whole total was wrong.
    let bytes = lowered.as_bytes();
    let mut total: f64 = 0.0;
    let mut saw_any = false;
    let mut i = 0usize;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let sign = if bytes[i] == b'-' {
            i += 1;
            -1.0
        } else if bytes[i] == b'+' {
            i += 1;
            1.0
        } else {
            1.0
        };
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let num_start = i;
        let mut seen_dot = false;
        while i < bytes.len() && (bytes[i].is_ascii_digit() || (bytes[i] == b'.' && !seen_dot)) {
            seen_dot = seen_dot || bytes[i] == b'.';
            i += 1;
        }
        if num_start == i {
            return None;
        }
        let number: f64 = lowered[num_start..i].parse().ok()?;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        // Unit letters (and µ for microseconds, 2 bytes in UTF-8).
        let unit_start = i;
        while i < bytes.len() {
            let c = lowered[i..].chars().next()?;
            if c.is_ascii_alphabetic() || c == 'µ' {
                i += c.len_utf8();
            } else {
                break;
            }
        }
        let unit = &lowered[unit_start..i];
        let unit_ns = if unit.is_empty() {
            1_000_000_000i128 // bare number: seconds
        } else {
            interval_unit_ns(unit)?
        };
        total += sign * number * unit_ns as f64;
        saw_any = true;
    }
    if !saw_any || !total.is_finite() || total.abs() > i64::MAX as f64 {
        return None;
    }
    Some(total.round() as i64)
}

/// If `expr` is an interval literal (`interval '…'`, `'…'::interval`,
/// optionally signed/nested), return its length in nanoseconds.
pub(crate) fn interval_literal_ns(expr: &sast::Expr) -> Option<i64> {
    match expr {
        sast::Expr::Nested(inner) => interval_literal_ns(inner),
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Minus,
            expr: inner,
        } => interval_literal_ns(inner).and_then(|ns| ns.checked_neg()),
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Plus,
            expr: inner,
        } => interval_literal_ns(inner),
        sast::Expr::Interval(_) => {
            // Display form is `interval '<text>'`; recover the text
            // without depending on the node's field layout.
            let shown = expr.to_string();
            let first = shown.find('\'')?;
            let last = shown.rfind('\'')?;
            if last <= first {
                return None;
            }
            parse_interval_ns(&shown[first + 1..last].replace("''", "'"))
        }
        sast::Expr::TypedString(ts) => {
            let head = ts.data_type.to_string().to_ascii_uppercase();
            let head = head.rsplit('.').next().unwrap_or(&head).trim();
            if !head.starts_with("INTERVAL") {
                return None;
            }
            parse_interval_ns(&ts.value.clone().into_string()?)
        }
        sast::Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            let head = data_type.to_string().to_ascii_uppercase();
            let head = head.rsplit('.').next().unwrap_or(&head).trim();
            if !head.starts_with("INTERVAL") {
                return None;
            }
            let text = match inner.as_ref() {
                sast::Expr::Value(v) => v.value.clone().into_string()?,
                other => return interval_literal_ns(other),
            };
            parse_interval_ns(&text)
        }
        _ => None,
    }
}

/// Interval typmod field range parsed from a printed type head
/// (`INTERVAL`, `INTERVAL DAY`, `INTERVAL HOUR TO MINUTE`):
/// `(leading, last)` field indexes per
/// [`crate::sql::tz::interval_field_index`].
fn interval_typmod_from_head(head: &str) -> (Option<i64>, Option<i64>) {
    let mut toks = head.split_whitespace();
    let _ = toks.next(); // INTERVAL
    let first = toks.next();
    match first {
        None => (None, None),
        Some(tok) => {
            let lead = crate::sql::tz::interval_field_index(tok);
            let last = match toks.next() {
                Some(to) if to.eq_ignore_ascii_case("to") => {
                    toks.next().and_then(crate::sql::tz::interval_field_index)
                }
                _ => None,
            };
            (lead, last)
        }
    }
}

/// If `expr` is an interval literal (`interval '…'`, `'…'::interval`,
/// optionally signed/nested), return its three-field PostgreSQL
/// value. The `INTERVAL '1' DAY` leading-field form keeps its unit
/// (the quoted text alone would read as seconds), and an explicit
/// field-range typmod masks the value as PostgreSQL does.
pub(crate) fn interval_literal_full(expr: &sast::Expr) -> Option<crate::sql::tz::PgInterval> {
    match expr {
        sast::Expr::Nested(inner) => interval_literal_full(inner),
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Minus,
            expr: inner,
        } => interval_literal_full(inner).map(|iv| iv.negated()),
        sast::Expr::UnaryOp {
            op: sast::UnaryOperator::Plus,
            expr: inner,
        } => interval_literal_full(inner),
        sast::Expr::Interval(iv) => {
            fn text_of(e: &sast::Expr) -> Option<String> {
                match e {
                    sast::Expr::Value(v) => match &**v {
                        sast::Value::SingleQuotedString(s) => Some(s.clone()),
                        sast::Value::Number(s, _) => Some(s.clone()),
                        _ => None,
                    },
                    sast::Expr::Nested(inner) => text_of(inner),
                    _ => None,
                }
            }
            let text = text_of(&iv.value)?;
            // The leading field supplies the unit ONLY for a bare
            // number (`INTERVAL '1' DAY`); a value that already
            // carries units (`INTERVAL '1 day' DAY`) parses as-is.
            // Appending the unit unconditionally produced "1 day day".
            let fs = text.trim();
            let bare_number = fs.parse::<f64>().is_ok();
            let full = match &iv.leading_field {
                Some(lead) if bare_number => {
                    format!("{text} {}", lead.to_string().to_ascii_lowercase())
                }
                _ => text,
            };
            let parsed = crate::sql::tz::parse_interval_full(&full)?;
            // Apply the explicit field-range typmod (leading/last).
            let lead_idx = iv
                .leading_field
                .as_ref()
                .and_then(|f| crate::sql::tz::interval_field_index(&f.to_string()));
            let last_idx = iv
                .last_field
                .as_ref()
                .and_then(|f| crate::sql::tz::interval_field_index(&f.to_string()));
            Some(crate::sql::tz::apply_interval_typmod(
                parsed, lead_idx, last_idx,
            ))
        }
        sast::Expr::TypedString(ts) => {
            let head = ts.data_type.to_string().to_ascii_uppercase();
            let head = head.rsplit('.').next().unwrap_or(&head).trim();
            if !head.starts_with("INTERVAL") {
                return None;
            }
            let text = ts.value.clone().into_string()?;
            let parsed = crate::sql::tz::parse_interval_full(&text)?;
            let (lead, last) = interval_typmod_from_head(head);
            Some(crate::sql::tz::apply_interval_typmod(parsed, lead, last))
        }
        sast::Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            let head = data_type.to_string().to_ascii_uppercase();
            let head = head.rsplit('.').next().unwrap_or(&head).trim();
            if !head.starts_with("INTERVAL") {
                return None;
            }
            let text = match inner.as_ref() {
                sast::Expr::Value(v) => v.value.clone().into_string()?,
                other => return interval_literal_full(other),
            };
            let parsed = crate::sql::tz::parse_interval_full(&text)?;
            let (lead, last) = interval_typmod_from_head(head);
            Some(crate::sql::tz::apply_interval_typmod(parsed, lead, last))
        }
        _ => None,
    }
}

/// `CAST(<ns> AS DOUBLE) / 1000000000.0` — an interval's length in
/// seconds as a float (the `extract(epoch …)` result shape).
fn interval_seconds_expr(ns: i64) -> sast::Expr {
    sast::Expr::BinaryOp {
        left: Box::new(sast::Expr::Cast {
            kind: sast::CastKind::DoubleColon,
            expr: Box::new(sast::Expr::Value(
                sast::Value::Number(ns.to_string(), false).into(),
            )),
            data_type: sast::DataType::Double(sast::ExactNumberInfo::None),
            format: None,
        }),
        op: sast::BinaryOperator::Divide,
        right: Box::new(sast::Expr::Value(
            sast::Value::Number("1000000000.0".to_string(), false).into(),
        )),
    }
}

fn long_literal_expr(v: i64) -> sast::Expr {
    sast::Expr::Value(sast::Value::Number(v.to_string(), false).into())
}

/// Format a nanosecond count as seconds with exactly six fractional
/// digits (the PostgreSQL `extract` scale for epoch/second fields,
/// which are microsecond-quantized), rounding half away from zero.
fn format_seconds_scale6(ns: i128) -> String {
    let us_abs = (ns.unsigned_abs() + 500) / 1_000;
    let sign = if ns < 0 && us_abs > 0 { "-" } else { "" };
    format!("{sign}{}.{:06}", us_abs / 1_000_000, us_abs % 1_000_000)
}

fn numeric_literal_expr(text: String) -> sast::Expr {
    sast::Expr::Value(sast::Value::Number(text, false).into())
}

/// `CAST(<v> AS NUMERIC)` over a long literal (the `extract` result
/// shape for whole-unit fields).
fn numeric_long_expr(v: i64) -> sast::Expr {
    sast::Expr::Cast {
        kind: sast::CastKind::DoubleColon,
        expr: Box::new(long_literal_expr(v)),
        data_type: sast::DataType::Numeric(sast::ExactNumberInfo::None),
        format: None,
    }
}

/// `extract(field FROM interval …)` / `date_part(field, interval …)`
/// rewritten over a known nanosecond length. Returns `None` for
/// fields this does not cover (left to fail as before). `extract`
/// yields numeric (epoch/second at scale 6); `date_part` yields
/// double precision, as in PostgreSQL.
fn interval_extract_expr(field: &str, ns: i64, numeric: bool) -> Option<sast::Expr> {
    const SEC: i128 = 1_000_000_000;
    let total = i128::from(ns);
    let day = 86_400 * SEC;
    let whole = |v: i64| {
        if numeric {
            numeric_long_expr(v)
        } else {
            long_literal_expr(v)
        }
    };
    Some(match field.to_ascii_lowercase().trim() {
        "epoch" => {
            if numeric {
                numeric_literal_expr(format_seconds_scale6(total))
            } else {
                interval_seconds_expr(ns)
            }
        }
        "day" | "days" => whole((total / day) as i64),
        "hour" | "hours" => whole(((total % day) / (3_600 * SEC)) as i64),
        "minute" | "minutes" => whole(((total % (3_600 * SEC)) / (60 * SEC)) as i64),
        "second" | "seconds" => {
            if numeric {
                numeric_literal_expr(format_seconds_scale6(total % (60 * SEC)))
            } else {
                let rem = (total % (60 * SEC)) as f64 / SEC as f64;
                numeric_literal_expr(
                    format!("{rem:.9}")
                        .trim_end_matches('0')
                        .trim_end_matches('.')
                        .to_string(),
                )
            }
        }
        _ => return None,
    })
}

/// Literal string / numeric-oid argument of a size-function call
/// (unwrapping `'x'::regclass` casts). Numeric arguments come back
/// prefixed `\0oid:` so the caller can resolve synthetic oids.
fn size_arg_literal(expr: &sast::Expr) -> Option<String> {
    match expr {
        sast::Expr::Value(v) => match &v.value {
            sast::Value::SingleQuotedString(s) | sast::Value::DoubleQuotedString(s) => {
                Some(s.clone())
            }
            sast::Value::Number(n, _) => Some(format!("\0oid:{n}")),
            _ => None,
        },
        sast::Expr::Cast { expr, .. } => size_arg_literal(expr),
        _ => None,
    }
}

/// Total bytes of every file under a partition directory tree.
fn dir_tree_bytes(dir: &std::path::Path) -> u64 {
    let mut total = 0u64;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            match std::fs::metadata(&path) {
                Ok(m) if m.is_dir() => stack.push(path),
                Ok(m) => total += m.len(),
                Err(_) => {}
            }
        }
    }
    total
}

/// Bytes of `handle`'s on-disk partition data (0 for mem tables).
fn table_dir_bytes(handle: &super::catalog::TableHandle) -> u64 {
    if handle.is_in_memory() {
        return 0;
    }
    let mut total = 0u64;
    if let Ok(dates) = handle.list_dates() {
        for date in dates {
            if let Ok(snap) = handle.disk_snapshot(date) {
                total += dir_tree_bytes(snap.partition.path());
            }
        }
    }
    total
}

/// Measured byte count for a `pg_*_size('<name-or-oid>')` literal
/// call, or `None` to keep the scalar-stub fallback.
fn pg_size_literal(engine: &crate::Engine, fname: &str, arg: &sast::Expr) -> Option<u64> {
    let raw = size_arg_literal(arg)?;
    // Resolve the argument to (index arc, table handle) — exactly
    // one of them where the name/oid is known.
    let (index_arc, table_handle) = if let Some(oid_s) = raw.strip_prefix("\0oid:") {
        let oid: i64 = oid_s.parse().ok()?;
        // Resolve through the same collision-free assignment the
        // catalog views publish (primary range and overflow alike);
        // the plain hash candidate alone no longer identifies an
        // index when two identities share one.
        let arcs = engine.all_indexes();
        let oid_map = secondary_oid_map(&arcs);
        let arc = arcs
            .into_iter()
            .find(|i| oid_map.get(&secondary_index_parts_of(i)) == Some(&oid))?;
        let handle = engine.lookup_table(&arc.def.table).ok()?;
        (Some(arc), Some(handle))
    } else {
        let name = raw.rsplit('.').next().unwrap_or(&raw);
        match engine
            .all_indexes()
            .into_iter()
            .find(|i| i.def.name.eq_ignore_ascii_case(name))
        {
            Some(arc) => {
                let handle = engine.lookup_table(&arc.def.table).ok()?;
                (Some(arc), Some(handle))
            }
            None => match engine.lookup_table(name) {
                Ok(handle) => (None, Some(handle)),
                Err(_) => return None,
            },
        }
    };
    let index_bytes = |arc: &Arc<super::indexes::SecondaryIndex>,
                       h: &super::catalog::TableHandle| { arc.disk_bytes(h) };
    match fname {
        "pg_relation_size" => match (&index_arc, &table_handle) {
            (Some(arc), Some(h)) => Some(index_bytes(arc, h)),
            (None, Some(h)) => Some(table_dir_bytes(h)),
            _ => None,
        },
        "pg_table_size" => match (&index_arc, &table_handle) {
            (None, Some(h)) => Some(table_dir_bytes(h)),
            _ => None,
        },
        "pg_indexes_size" => {
            let h = table_handle?;
            let mut total = 0u64;
            for arc in engine.indexes_for_table(h.name()) {
                total += index_bytes(&arc, &h);
            }
            Some(total)
        }
        "pg_total_relation_size" => match (&index_arc, &table_handle) {
            (Some(arc), Some(h)) => Some(index_bytes(arc, h)),
            (None, Some(h)) => {
                let mut total = table_dir_bytes(h);
                for arc in engine.indexes_for_table(h.name()) {
                    total += index_bytes(&arc, h);
                }
                Some(total)
            }
            _ => None,
        },
        _ => None,
    }
}

fn rewrite_expr(
    engine: &crate::Engine,
    expr: &mut sast::Expr,
    alias_map: &std::collections::HashMap<String, String>,
    catalog_only: bool,
    bare_tableoid_oid: Option<i64>,
    tainted_ctes: &std::collections::HashSet<String>,
    expand_map: &ExpandMap,
    top_bases: &[String],
) {
    // Bare `tableoid` (pg_dump's pg_type query): PostgreSQL exposes the
    // system column without a qualifier when the FROM has a single base
    // relation. Fold it to that relation's real catalog OID. Only do this
    // for catalog-only statements so an ordinary user query keeps its
    // original "unknown column" error.
    if let sast::Expr::Identifier(id) = expr {
        if catalog_only && id.value.eq_ignore_ascii_case("tableoid") {
            if let Some(oid) = bare_tableoid_oid {
                // Same `tableoid(oid)` call form as the qualified
                // path below so the column keeps its name and its
                // Int (OID) wire type.
                *expr = make_one_arg_call(
                    "tableoid",
                    sast::Expr::Value(sast::Value::Number(oid.to_string(), false).into()),
                );
                return;
            }
        }
    }
    // `alias.tableoid`: PostgreSQL exposes every relation's own oid as
    // the system column `tableoid`, but our virtual catalogs have no
    // such column. When the qualifier maps to a base table, substitute
    // that table's catalog oid (describe queries compare it against
    // pg_description.classoid). The substitution is a call to the
    // internal `tableoid(oid)` scalar rather than a bare literal so
    // the output column keeps the name `tableoid` — pg_dump looks
    // columns up by name (PQfnumber) and segfaults on a miss.
    // Bare `tableoid` (pg_dump's types query selects it unqualified
    // from pg_type): substitute when the top-level FROM has a
    // single distinct base relation, mirroring the qualified form.
    // Subquery relations in the global alias map must not make
    // this look ambiguous (types query reads pg_class in a scalar
    // subquery).
    if catalog_only {
        if let sast::Expr::Identifier(id) = expr {
            if id.value.eq_ignore_ascii_case("tableoid") && top_bases.len() == 1 {
                let base = top_bases[0].clone();
                let oid = if is_virtual_name(base.as_str()) {
                    real_catalog_oid(base.as_str()).unwrap_or_else(|| virtual_oid(base.as_str()))
                } else {
                    table_oid(engine, base.as_str())
                };
                *expr = make_one_arg_call(
                    "tableoid",
                    sast::Expr::Value(sast::Value::Number(oid.to_string(), false).into()),
                );
                return;
            }
        }
    }
    if let sast::Expr::CompoundIdentifier(parts) = expr {
        if parts.len() >= 2
            && parts[parts.len() - 1]
                .value
                .eq_ignore_ascii_case("tableoid")
        {
            let qual = parts[parts.len() - 2].value.to_ascii_lowercase();
            if let Some(base) = alias_map.get(&qual) {
                let oid = if is_virtual_name(base.as_str()) {
                    // pg_dump registers catalog objects under PostgreSQL's
                    // built-in relation OIDs (e.g. NamespaceRelationId=2615)
                    // and looks them up with those same constants, so the
                    // `tableoid` column must carry the real OID, not our
                    // internal 100000+ virtual OID.
                    pg_relation_oid(base)
                        .or_else(|| real_catalog_oid(base))
                        .unwrap_or_else(|| virtual_oid(base))
                } else {
                    table_oid(engine, base)
                };
                *expr = make_one_arg_call(
                    "tableoid",
                    sast::Expr::Value(sast::Value::Number(oid.to_string(), false).into()),
                );
                return;
            }
        }
    }
    // Size functions with a literal relation argument fold to the
    // measured byte count at rewrite time (the scalar stubs in
    // `expr.rs` have no engine access and return a placeholder):
    // `pg_relation_size('<index>')` reports the index sidecar /
    // `.gidx` bytes, `pg_indexes_size('<table>')` the sum over the
    // table's indexes, table forms report partition-directory
    // bytes. Non-literal arguments keep the stub behavior.
    if let sast::Expr::Function(f) = expr {
        let fname = f
            .name
            .0
            .last()
            .map(|p| match p {
                sast::ObjectNamePart::Identifier(i) => i.value.to_ascii_lowercase(),
                _ => String::new(),
            })
            .unwrap_or_default();
        if matches!(
            fname.as_str(),
            "pg_relation_size" | "pg_table_size" | "pg_indexes_size" | "pg_total_relation_size"
        ) {
            let first_arg = match &f.args {
                sast::FunctionArguments::List(list) => list.args.first(),
                _ => None,
            };
            if let Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(arg))) = first_arg {
                if let Some(bytes) = pg_size_literal(engine, &fname, arg) {
                    *expr = sast::Expr::Value(sast::Value::Number(bytes.to_string(), false).into());
                    return;
                }
            }
        }
    }
    // Bitwise op over a NULL operand (children are rewritten first,
    // so the degraded `_pg_expandarray`/subscript NULLs from pgjdbc
    // metadata queries land here: `x[i] & 1::smallint`): strict
    // operators propagate NULL. The planner has no bitwise ops.
    // Only in metadata queries: an ordinary user query with a NULL
    // bitwise operand must keep its pre-rewrite Unsupported error.
    if catalog_only {
        let null_bitwise = match expr {
            sast::Expr::BinaryOp { op, left, right } => {
                matches!(
                    op,
                    sast::BinaryOperator::BitwiseAnd
                        | sast::BinaryOperator::BitwiseOr
                        | sast::BinaryOperator::BitwiseXor
                ) && (is_null_expr(left) || is_null_expr(right))
            }
            _ => false,
        };
        if null_bitwise {
            *expr = sast::Expr::Value(sast::Value::Null.into());
            return;
        }
    }
    // Timestamp ± interval literal (Grafana `$__timeFilter` / interval
    // arithmetic) is handled in the PLANNER, where operand types are
    // known: only TIMESTAMP ± interval (and interval + TIMESTAMP) may
    // fold the literal to nanoseconds. Folding it here, syntactically,
    // silently made `long_col + interval '1 day'` valid — a behaviour
    // change for ordinary user queries. `extract`/`date_part` over an
    // interval literal stay here (they are self-typed).
    // `extract(field FROM interval '…')` (older Grafana
    // `$__timeGroup` expands the bucket width this way).
    if let sast::Expr::Extract {
        field, expr: inner, ..
    } = expr
    {
        if let Some(ns) = interval_literal_ns(inner) {
            if let Some(replacement) = interval_extract_expr(&field.to_string(), ns, true) {
                *expr = replacement;
                return;
            }
        }
    }
    // `ARRAY(SELECT...)` (psql parses this as a function call with a
    // subquery argument): describe queries use it inside
    // `array_to_string(ARRAY(SELECT...),...)` over catalog stubs
    // (column privileges, policies, toast options, event-trigger
    // tags) whose real result is an empty array. We have no array
    // subquery evaluation, so degrade to NULL — `array_to_string`
    // and `||` both propagate NULL, which psql renders as a blank
    // cell, exactly like the empty array. User-table ARRAY subqueries
    // are likewise unsupported by the planner today.
    if let sast::Expr::Function(f) = expr {
        if func_last_name(f).eq_ignore_ascii_case("array")
            && matches!(f.args, sast::FunctionArguments::Subquery(_))
        {
            // R6-2: only degrade catalog-only subqueries. A subquery
            // over user tables must reach the planner (which either
            // privilege-checks it or refuses it) — erasing it to NULL
            // here silently bypassed the column-privilege collector.
            // R8-2: the old text-only gate also erased subqueries over
            // CTEs (`WITH q AS (SELECT b FROM t) SELECT
            // ARRAY(SELECT b FROM q)`): `q` is neither virtual nor an
            // existing table, so it slipped through. The gate is now
            // AST-based (every FROM relation of the subquery itself
            // must be virtual/catalog or absent, recursing through
            // derived tables and the subquery's own CTEs), refs to
            // tainted statement CTEs (directly or transitively over
            // user tables) disqualify, and a text scan catches user
            // tables named only inside nested expressions (EXISTS /
            // scalar subqueries in WHERE). Non-degraded subqueries
            // reach the planner and its privilege collector.
            let catalog_only = match &f.args {
                sast::FunctionArguments::Subquery(q) => {
                    query_is_catalog_only_or_no_from(q)
                        && super::roles::extract_from_tables(&q.to_string())
                            .iter()
                            .all(|t| {
                                let tl = t.to_ascii_lowercase();
                                !tainted_ctes.contains(&tl)
                                    && (is_virtual_name(&tl)
                                        || (!engine.table_exists(t) && !engine.view_exists(t)))
                            })
                }
                _ => false,
            };
            if catalog_only {
                *expr = sast::Expr::Value(sast::Value::Null.into());
                return;
            }
        }
    }
    // pgjdbc getTypeInfo shape:
    //  ... AND (t.typrelid = 0 OR (SELECT c.relkind = 'c'
    //        FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid))
    // Correlated scalar subqueries in general are supported: the TVF
    // pass decorrelates equality-correlated scalar/EXISTS/IN/ANY/ALL
    // subqueries (mixed comparisons via per-key summaries), and shapes
    // outside that set are refused with 0A000. This pg_class shape is
    // the exception that remains: it would correlate against the
    // virtual catalog, which has no pg_class rows to join. Every row
    // of our virtual pg_type has typrelid = 0 (base types only, no
    // composites), so the subquery arm is never the deciding one; answer
    // `false` and let the `typrelid = 0` arm carry the predicate.
    if let sast::Expr::Subquery(q) = expr {
        let text = q.to_string().to_ascii_lowercase();
        if text.contains("relkind") && text.contains("typrelid") && text.contains("pg_class") {
            // pgjdbc selects a boolean comparison (`relkind = 'c'`), while
            // pg_dump's pg_type query selects the bare `relkind` column
            // (text) inside a CASE. Preserve each shape's result type so
            // the enclosing CASE/coalesce branches still unify.
            let compact: String = text.chars().filter(|c| !c.is_whitespace()).collect();
            let is_bool_cmp = compact.contains("relkind=")
                || compact.contains("=relkind")
                || compact.contains("relkind<>")
                || compact.contains("relkind!=");
            if is_bool_cmp {
                *expr = sast::Expr::Value(sast::Value::Boolean(false).into());
            } else {
                // Every virtual pg_type row has typrelid = 0, so the CASE
                // ELSE arm is never reached; a text placeholder keeps the
                // branches type-compatible without a correlated subquery.
                *expr = sast::Expr::Value(sast::Value::SingleQuotedString(" ".to_string()).into());
            }
            return;
        }
    }
    // pg_dump's pg_attribute query uses correlated scalar subqueries over
    // `unnest(a.attoptions)` (the attoptions/attversion columns). Our
    // virtual catalog carries no per-attribute options, so the correct
    // result is NULL; degrade instead of failing to plan a correlated
    // table function the executor cannot evaluate.
    if let sast::Expr::Subquery(q) = expr {
        if catalog_only && query_from_has_unnest(q) {
            *expr = sast::Expr::Value(sast::Value::Null.into());
            return;
        }
    }
    // `(pg_catalog.current_schemas(true))[1]` and friends: our search path
    // is just "$user", public, so any element resolves to 'public' for the
    // identity comparisons pgjdbc/psql make.
    // F8 pre-computation (owned replacement; borrows end before the
    // handler below assigns through `expr`).
    let ea_repl: Option<sast::Expr> = if expand_map.is_empty() {
        None
    } else {
        expand_derived_ref(expr, expand_map)
    };
    if let sast::Expr::CompoundFieldAccess { root, access_chain } = expr {
        // Children are rewritten first, so `current_schemas(...)` may
        // already have become ARRAY['pg_catalog','public'] by now.
        fn is_cs_expr(e: &sast::Expr) -> bool {
            match e {
                sast::Expr::Function(f) => func_last_name(f) == "current_schemas",
                sast::Expr::Nested(inner) => is_cs_expr(inner),
                sast::Expr::Array(arr) => {
                    let texts: Vec<String> = arr
                        .elem
                        .iter()
                        .filter_map(|x| match x {
                            sast::Expr::Value(v) => v.value.clone().into_string(),
                            _ => None,
                        })
                        .collect();
                    texts.len() == 2 && texts[0] == "pg_catalog" && texts[1] == "public"
                }
                _ => false,
            }
        }
        let is_cs = is_cs_expr(root);
        if is_cs {
            *expr = sast::Expr::Value(sast::Value::SingleQuotedString("public".to_string()).into());
            return;
        }
        // F8: `(D.K).x` / `(D.K).n` over a derived select whose bare
        // `_pg_expandarray(...) AS K` item was rewritten onto real
        // `_key_columns` columns by the statement pre-pass — remap
        // to the exported attnum / ordinality columns instead of
        // degrading to NULL below.
        if let Some(repl) = ea_repl {
            *expr = repl;
            return;
        }
        // An `_pg_expandarray(...)` composite is expanded into real key rows
        // by the TVF layer (`tvf::transform_expandarray_srf`). Leave its
        // `.x`/`.n` field accesses intact so that rewrite can see them.
        let mut has_expandarray = false;
        let _ = walk_expr_read(root, &mut |x: &sast::Expr| {
            if let sast::Expr::Function(f) = x {
                if func_last_name(f) == "_pg_expandarray" {
                    has_expandarray = true;
                }
            }
            Ok(())
        });
        if has_expandarray {
            return;
        }
        // pgjdbc metadata queries subscript / field-access catalog
        // array columns (`con.confkey[pos.n]`,
        // `(information_schema._pg_expandarray(i.indkey)).n`,
        // `(result.KEYS).x`). The virtual `pg_index`/`pg_constraint`
        // catalogs are empty stubs, so NULL is the correct value for
        // every such row (there are none) — degrade instead of failing
        // with unsupported-expression. A literal array-text subscript
        // with a literal index still resolves to its element.
        // Qualified key-vector subscript `c.conkey[1]`: sqlparser
        // gives root=`c`, chain=[Dot(conkey), Index(1)] (len 2),
        // which the len>1 degradation below would NULL. Normalize
        // to root=CompoundIdentifier([c, conkey]), chain=[Index]
        // so the len-1 exemption (and the planner) treat it like
        // the bare form (any index expression, evaluated by the
        // planner's __array_subscript lowering).
        if catalog_only && access_chain.len() == 2 {
            let normalized = match (&access_chain[0], &access_chain[1]) {
                (
                    sast::AccessExpr::Dot(field),
                    sast::AccessExpr::Subscript(sast::Subscript::Index { index: _ }),
                ) => {
                    let col = dot_field_name(field).to_ascii_lowercase();
                    // `i_indoption` is pgjdbc's derived-table alias
                    // for pg_index.indoption (`tmp.I_INDOPTION[i]`);
                    // column-valued indices execute too (the planner
                    // owns the __array_subscript lowering).
                    if matches!(
                        col.as_str(),
                        "conkey"
                            | "indkey"
                            | "indoption"
                            | "i_indoption"
                            | "indclass"
                            | "indcollation"
                    ) {
                        let mut parts: Vec<sast::Ident> = match &**root {
                            sast::Expr::Identifier(id) => vec![id.clone()],
                            sast::Expr::CompoundIdentifier(ids) => ids.clone(),
                            _ => Vec::new(),
                        };
                        if !parts.is_empty() {
                            parts.push(sast::Ident::new(col));
                            Some(sast::Expr::CompoundFieldAccess {
                                root: Box::new(sast::Expr::CompoundIdentifier(parts)),
                                access_chain: vec![access_chain[1].clone()],
                            })
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                }
                _ => None,
            };
            if let Some(n) = normalized {
                *expr = n;
                return;
            }
        }
        let null_expr = || sast::Expr::Value(sast::Value::Null.into());
        let replacement: Option<sast::Expr> = if !catalog_only {
            None // ordinary query: keep the original Unsupported error
        } else if access_chain.len() == 1 {
            match &access_chain[0] {
                sast::AccessExpr::Subscript(sast::Subscript::Index { index }) => {
                    let root_ref: &sast::Expr = root;
                    let idx_ref: &sast::Expr = index;
                    // pg_dump's `typname[0] = '_'` uses PostgreSQL's 0-based
                    // subscript on the `name` type, yielding the first
                    // character as text. `__array_elem` is 1-based and typed
                    // Long, which would wrongly coerce `'_'` to bigint.
                    let is_typname = matches!(
                        root_ref,
                        sast::Expr::Identifier(id) if id.value.eq_ignore_ascii_case("typname")
                    );
                    let root_col = match root_ref {
                        sast::Expr::CompoundIdentifier(parts) => {
                            parts.last().map(|p| p.value.to_ascii_lowercase())
                        }
                        sast::Expr::Identifier(id) => Some(id.value.to_ascii_lowercase()),
                        _ => None,
                    };
                    // Catalog key-vector subscripts (`conkey[1]` in
                    // psql \d+, `indoption[i]` in pgjdbc) execute for
                    // real via the planner's `__array_subscript`
                    // lowering — leave them untouched
                    // Other subscripts still degrade below.
                    if matches!(
                        root_col.as_deref(),
                        Some(
                            "conkey"
                                | "indkey"
                                | "indoption"
                                | "i_indoption"
                                | "indclass"
                                | "indcollation"
                        )
                    ) {
                        None
                    } else if is_typname && literal_int(idx_ref) == Some(0) {
                        Some(make_call(
                            "substring",
                            vec![
                                root_ref.clone(),
                                sast::Expr::Value(
                                    sast::Value::Number("1".to_string(), false).into(),
                                ),
                                sast::Expr::Value(
                                    sast::Value::Number("1".to_string(), false).into(),
                                ),
                            ],
                        ))
                    } else {
                        let elem = match (literal_array_elems(root_ref), literal_int(idx_ref)) {
                            (Some(elems), Some(pos)) if pos >= 1 => elems
                                .get((pos - 1) as usize)
                                .cloned()
                                .unwrap_or_else(null_expr),
                            // Non-literal subscript of a catalog array/vector
                            // column (e.g. `indkey[pos]`): resolve the element at
                            // runtime instead of collapsing to NULL.
                            _ => make_call("__array_elem", vec![root_ref.clone(), idx_ref.clone()]),
                        };
                        Some(elem)
                    }
                }
                sast::AccessExpr::Dot(field) => {
                    let fname = dot_field_name(field);
                    if fname.eq_ignore_ascii_case("x")
                        || fname.eq_ignore_ascii_case("n")
                        || is_null_expr(root)
                    {
                        Some(null_expr())
                    } else {
                        None
                    }
                }
                sast::AccessExpr::Subscript(sast::Subscript::Slice { .. }) => Some(null_expr()),
            }
        } else if !access_chain.is_empty() {
            let has_subscript = access_chain
                .iter()
                .any(|a| matches!(a, sast::AccessExpr::Subscript(_)));
            let last_is_xy = match access_chain.last() {
                Some(sast::AccessExpr::Dot(field)) => {
                    let fname = dot_field_name(field);
                    fname.eq_ignore_ascii_case("x") || fname.eq_ignore_ascii_case("n")
                }
                _ => false,
            };
            if has_subscript || last_is_xy || is_null_expr(root) {
                Some(null_expr())
            } else {
                None
            }
        } else {
            None
        };
        if let Some(replacement) = replacement {
            *expr = replacement;
            return;
        }
    }
    // Bare `current_schemas(...)` (e.g. `= ANY(current_schemas(true))`):
    // a two-element literal array; the ANY rewrite below turns it into IN.
    if let sast::Expr::Function(f) = expr {
        let name = func_last_name(f);
        // `_pg_expandarray(<catalog key vector>)` is a set-returning
        // function expanded by the TVF layer into `(x, n)` rows over
        // `_key_columns`. Do not degrade it here: pgjdbc's getPrimaryKeys
        // and getIndexInfo rely on `.n` for KEY_SEQ / ORDINAL_POSITION.
        if name == "_pg_expandarray" {
            return;
        }
        // `date_part('epoch', interval '…')` (function form of the
        // Extract rewrite above; older Grafana macro expansions).
        if name == "date_part" {
            if let sast::FunctionArguments::List(list) = &f.args {
                let arg_exprs: Vec<&sast::Expr> = list
                    .args
                    .iter()
                    .filter_map(|a| match a {
                        sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => Some(e),
                        _ => None,
                    })
                    .collect();
                if arg_exprs.len() == 2 {
                    if let Some(field) = literal_string(arg_exprs[0]) {
                        if let Some(ns) = interval_literal_ns(arg_exprs[1]) {
                            if let Some(replacement) = interval_extract_expr(&field, ns, false) {
                                *expr = replacement;
                                return;
                            }
                        }
                    }
                }
            }
        }
        if name == "current_schemas" {
            *expr = sast::Expr::Array(sast::Array {
                elem: vec![
                    sast::Expr::Value(
                        sast::Value::SingleQuotedString("pg_catalog".to_string()).into(),
                    ),
                    sast::Expr::Value(sast::Value::SingleQuotedString("public".to_string()).into()),
                ],
                named: true,
            });
            return;
        }
        if name == "array_upper" {
            if let Some(n) = fn_first_array_arg(f) {
                *expr = sast::Expr::Value(sast::Value::Number(n.to_string(), false).into());
                return;
            }
        }
    }
    // COLLATE pg_catalog.default (and any collation) is ignored.
    if let sast::Expr::Collate { expr: inner, .. } = expr {
        let taken = (**inner).clone();
        *expr = taken;
        return;
    }
    // `'name'::regclass` -> oid literal; other ::oid/::name casts keep
    // planner handling (Long/Text).
    if let sast::Expr::Cast {
        expr: inner,
        data_type,
        ..
    } = expr
    {
        let printed = data_type.to_string().to_ascii_uppercase();
        let head_full = printed.split('(').next().unwrap_or("").trim();
        // Schema-qualified casts (`::pg_catalog.regclass`) resolve by
        // their final component.
        let head = head_full.rsplit('.').next().unwrap_or(head_full).trim();
        // `'pg_catalog.array_in'::regproc`: pgjdbc compares catalog
        // function-oid columns (all 0 in our virtual catalogs) against
        // regproc literals. No function has a real oid here, so a
        // never-equal sentinel (-1) preserves the comparison outcome.
        if head == "REGPROC" {
            if let sast::Expr::Value(v) = inner.as_ref() {
                if let Some(text) = v.value.clone().into_string() {
                    // Known builtin input/output names resolve to their
                    // real PG OIDs, bare or
                    // schema-qualified, so catalog comparisons such as
                    // `typinput = 'boolin'::regproc` and
                    // `typinput = 'pg_catalog.array_in'::regproc` hold.
                    if let Some(oid) = pg_regproc_oid(&text) {
                        *expr =
                            sast::Expr::Value(sast::Value::Number(oid.to_string(), false).into());
                        return;
                    }
                    if text.contains('.') {
                        // Schema-qualified builtin names (pgjdbc
                        // catalog comparisons): keep the never-equal
                        // sentinel so comparisons against our all-zero
                        // function-oid columns stay false.
                        *expr = sast::Expr::UnaryOp {
                            op: sast::UnaryOperator::Minus,
                            expr: Box::new(sast::Expr::Value(
                                sast::Value::Number("1".to_string(), false).into(),
                            )),
                        };
                    } else {
                        // Bare unknown function name (psql `\sf nosuch`
                        // sends `'nosuch'::regproc::oid`): no function
                        // exists in the empty pg_proc, so error exactly
                        // like PG's regproc input function. Routing
                        // through pg_get_functiondef keeps the -1
                        // sentinel from wrapping to 4294967295 in psql.
                        *expr = make_one_arg_call(
                            "pg_get_functiondef",
                            sast::Expr::Value(sast::Value::SingleQuotedString(text).into()),
                        );
                    }
                    return;
                }
            }
        }
        if head == "REGCLASS" {
            if let sast::Expr::Value(v) = inner.as_ref() {
                if let Some(text) = v.value.clone().into_string() {
                    // Strip any schema qualifier / quotes inside.
                    let name = text.rsplit('.').next().unwrap_or(&text).trim_matches('"');
                    // Numeric input is the OID itself (psql \d+
                    // sends `'<oid>'::regclass` after fetching the
                    // oid); name input resolves via the catalog.
                    let oid = match name.parse::<i64>() {
                        Ok(n) if n >= 0 => n,
                        _ => table_oid(engine, name),
                    };
                    *expr = sast::Expr::Value(sast::Value::Number(oid.to_string(), false).into());
                    return;
                }
            }
        }
        // `(<expr>::regtype)::text` / `::varchar`: PostgreSQL renders a
        // regtype OID as format_type(oid, -1). Clients such as
        // pgjdbc compare `t.typname` against `format_type(...)`, which is
        // emitted as this nested cast shape.
        if matches!(head, "TEXT" | "VARCHAR" | "BPCHAR") {
            // The inner cast may be wrapped in Nested by the parser
            // (`('int4'::regtype)::text`).
            let mut inner_probe: &sast::Expr = inner.as_ref();
            while let sast::Expr::Nested(x) = inner_probe {
                inner_probe = x;
            }
            if let sast::Expr::Cast {
                expr: inner2,
                data_type: dt2,
                ..
            } = inner_probe
            {
                let printed2 = dt2.to_string().to_ascii_uppercase();
                let head_full2 = printed2.split('(').next().unwrap_or("").trim();
                let head2 = head_full2.rsplit('.').next().unwrap_or(head_full2).trim();
                if head2 == "REGTYPE" {
                    let mut oid_expr: &sast::Expr = inner2.as_ref();
                    while let sast::Expr::Nested(x) = oid_expr {
                        oid_expr = x;
                    }
                    let oid_expr = match oid_expr {
                        // `'int4'::regtype` is resolved through to_regtype.
                        sast::Expr::Value(v) => match v.value.clone().into_string() {
                            Some(name) => match super::expr::type_name_to_oid(&name) {
                                Some(oid) => sast::Expr::Value(
                                    sast::Value::Number(oid.to_string(), false).into(),
                                ),
                                None => sast::Expr::Value(sast::Value::Null.into()),
                            },
                            None => oid_expr.clone(),
                        },
                        other => other.clone(),
                    };
                    *expr = make_call(
                        "format_type",
                        vec![
                            oid_expr,
                            sast::Expr::Value(sast::Value::Number("-1".to_string(), false).into()),
                        ],
                    );
                    return;
                }
            }
        }
    }
    // `x = ANY(ARRAY[...])` / `x = ANY('{..}'::text[])` -> IN list.
    // Other comparison operators fold to an OR chain, which carries
    // PostgreSQL's three-valued ANY semantics (TRUE if any comparison
    // is true, else NULL if any is NULL, else FALSE; empty -> FALSE).
    if let sast::Expr::AnyOp {
        left,
        compare_op,
        right,
        ..
    } = expr
    {
        if matches!(compare_op, sast::BinaryOperator::Eq) {
            if let Some(elems) = any_array_elems(right) {
                let taken_left = (**left).clone();
                *expr = sast::Expr::In {
                    expr: Box::new(taken_left),
                    target: sast::InTarget::List(elems),
                    negated: false,
                    global: false,
                };
                return;
            }
        } else if let Some(elems) = any_array_elems(right) {
            let taken_left = (**left).clone();
            let cmp = compare_op.clone();
            *expr = fold_any_all_literal(taken_left, cmp, elems, false);
            return;
        }
    }
    // `x <> ALL(ARRAY[...])` / `x <> ALL('{..}'::text[])` -> NOT IN
    // (pgjdbc `getSQLKeywords` filters the keyword stub this way).
    // Other operators fold to an AND chain (FALSE if any comparison
    // is false, else NULL if any is NULL, else TRUE; empty -> TRUE).
    if let sast::Expr::AllOp {
        left,
        compare_op,
        right,
    } = expr
    {
        if matches!(compare_op, sast::BinaryOperator::NotEq) {
            if let Some(elems) = any_array_elems(right) {
                let taken_left = (**left).clone();
                *expr = sast::Expr::In {
                    expr: Box::new(taken_left),
                    target: sast::InTarget::List(elems),
                    negated: true,
                    global: false,
                };
                return;
            }
        } else if let Some(elems) = any_array_elems(right) {
            let taken_left = (**left).clone();
            let cmp = compare_op.clone();
            *expr = fold_any_all_literal(taken_left, cmp, elems, true);
            return;
        }
    }
    // current_user / session_user / user / current_schema keywords.
    if let sast::Expr::Identifier(ident) = expr {
        if ident.quote_style.is_none() {
            let lower = ident.value.to_ascii_lowercase();
            let fname = match lower.as_str() {
                "current_user" => Some("current_user"),
                "current_role" => Some("current_role"),
                "session_user" | "user" => Some("session_user"),
                "current_schema" => Some("current_schema"),
                "current_catalog" => Some("current_database"),
                _ => None,
            };
            if let Some(fname) = fname {
                *expr = make_zero_arg_call(fname);
            }
        }
    }
}

fn make_call(fname: &str, args: Vec<sast::Expr>) -> sast::Expr {
    sast::Expr::Function(sast::Function {
        name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(sast::Ident::new(
            fname.to_string(),
        ))]),
        args: sast::FunctionArguments::List(sast::FunctionArgumentList {
            args: args
                .into_iter()
                .map(|a| sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(a)))
                .collect(),
            clauses: Vec::new(),
            duplicate_treatment: None,
        }),
        over: None,
        filter: None,
        within_group: Vec::new(),
        null_treatment: None,
        parameters: sast::FunctionArguments::None,
        uses_odbc_syntax: false,
    })
}

fn make_one_arg_call(fname: &str, arg: sast::Expr) -> sast::Expr {
    make_call(fname, vec![arg])
}

fn make_zero_arg_call(fname: &str) -> sast::Expr {
    sast::Expr::Function(sast::Function {
        name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(sast::Ident::new(
            fname.to_string(),
        ))]),
        args: sast::FunctionArguments::List(sast::FunctionArgumentList {
            args: Vec::new(),
            clauses: Vec::new(),
            duplicate_treatment: None,
        }),
        over: None,
        filter: None,
        within_group: Vec::new(),
        null_treatment: None,
        parameters: sast::FunctionArguments::None,
        uses_odbc_syntax: false,
    })
}

/// `NULL` literal (optionally nested in parentheses).
fn is_null_expr(expr: &sast::Expr) -> bool {
    match expr {
        sast::Expr::Nested(inner) => is_null_expr(inner),
        sast::Expr::Value(v) => matches!(v.value, sast::Value::Null),
        _ => false,
    }
}

/// Field name of a dot access (`x` in `(expr).x`).
fn dot_field_name(expr: &sast::Expr) -> String {
    match expr {
        sast::Expr::Nested(inner) => dot_field_name(inner),
        sast::Expr::Identifier(id) => id.value.clone(),
        sast::Expr::Value(v) => v.value.clone().into_string().unwrap_or_default(),
        _ => String::new(),
    }
}

/// String literal text of an expression (`'epoch'`), if it is one.
fn literal_string(expr: &sast::Expr) -> Option<String> {
    match expr {
        sast::Expr::Nested(inner) => literal_string(inner),
        sast::Expr::Value(v) => v.value.clone().into_string(),
        _ => None,
    }
}

/// Elements of a literal array (`ARRAY[...]` or a `'{...}'` array-text
/// literal, optionally cast/nested), for literal subscripts.
fn literal_array_elems(expr: &sast::Expr) -> Option<Vec<sast::Expr>> {
    match expr {
        sast::Expr::Nested(inner) => literal_array_elems(inner),
        sast::Expr::Cast { expr: inner, .. } => literal_array_elems(inner),
        sast::Expr::Array(arr) => Some(arr.elem.clone()),
        sast::Expr::Value(v) => {
            let text = v.value.clone().into_string()?;
            parse_pg_array_literal(&text, false)
        }
        _ => None,
    }
}

/// Fold `left <op> ANY/ALL(literal elems)` into an OR/AND chain of the
/// comparison (see the call sites for the 3VL identities; the planner
/// and executor already implement SQL AND/OR three-valued logic).
fn fold_any_all_literal(
    left: sast::Expr,
    compare_op: sast::BinaryOperator,
    elems: Vec<sast::Expr>,
    all: bool,
) -> sast::Expr {
    let joiner = if all {
        sast::BinaryOperator::And
    } else {
        sast::BinaryOperator::Or
    };
    let mut iter = elems.into_iter();
    let Some(first) = iter.next() else {
        // Empty set identities: ANY -> FALSE, ALL -> TRUE.
        return sast::Expr::Value(sast::Value::Boolean(all).into());
    };
    let mut acc = sast::Expr::BinaryOp {
        left: Box::new(left.clone()),
        op: compare_op.clone(),
        right: Box::new(first),
    };
    for elem in iter {
        let cmp = sast::Expr::BinaryOp {
            left: Box::new(left.clone()),
            op: compare_op.clone(),
            right: Box::new(elem),
        };
        acc = sast::Expr::BinaryOp {
            left: Box::new(acc),
            op: joiner.clone(),
            right: Box::new(cmp),
        };
    }
    acc
}

fn any_array_elems(right: &sast::Expr) -> Option<Vec<sast::Expr>> {
    match right {
        sast::Expr::Array(arr) => Some(arr.elem.clone()),
        sast::Expr::Tuple(elems) => Some(elems.clone()),
        sast::Expr::Value(v) => {
            let text = v.value.clone().into_string()?;
            parse_pg_array_literal(&text, false)
        }
        sast::Expr::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            // `'{...}'::text[]`: every element is text — including
            // tokens that merely look like numbers/booleans (`TRUE`,
            // `FALSE` in pgjdbc's keyword list must not become
            // boolean literals compared against a text column).
            let ty = data_type.to_string().to_ascii_uppercase();
            if ty.contains("TEXT[]") || ty.contains("VARCHAR") || ty.contains("CHAR[]") {
                if let Some(text) = literal_string(inner) {
                    return parse_pg_array_literal(&text, true);
                }
            }
            any_array_elems(inner)
        }
        sast::Expr::Nested(inner) => any_array_elems(inner),
        _ => None,
    }
}

fn parse_pg_array_literal(text: &str, as_text: bool) -> Option<Vec<sast::Expr>> {
    let t = text.trim();
    let inner = t.strip_prefix('{')?.strip_suffix('}')?;
    if inner.trim().is_empty() {
        return Some(Vec::new());
    }
    let mut out = Vec::new();
    for token in inner.split(',') {
        let raw = token.trim();
        // A double-quoted `"null"` is the *string* "null", not the SQL
        // NULL value: only an unquoted `null` token is NULL. pgjdbc's
        // getSQLKeywords() filters with `<> ALL ('{...\"null\"...}'::text[])`
        // and would have every row poisoned to NULL by a mistaken NULL
        // element (NOT IN with a NULL is never true), yielding no keywords.
        let quoted = raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"');
        let tok = if quoted { &raw[1..raw.len() - 1] } else { raw };
        if !quoted && tok.eq_ignore_ascii_case("null") {
            out.push(sast::Expr::Value(sast::Value::Null.into()));
        } else if as_text || quoted {
            let unescaped = tok.replace("\\\"", "\"").replace("\\\\", "\\");
            out.push(sast::Expr::Value(
                sast::Value::SingleQuotedString(unescaped).into(),
            ));
        } else if let Ok(i) = tok.parse::<i64>() {
            out.push(sast::Expr::Value(
                sast::Value::Number(i.to_string(), false).into(),
            ));
        } else if let Ok(f) = tok.parse::<f64>() {
            out.push(sast::Expr::Value(
                sast::Value::Number(f.to_string(), false).into(),
            ));
        } else if tok.eq_ignore_ascii_case("true") || tok.eq_ignore_ascii_case("false") {
            out.push(sast::Expr::Value(
                sast::Value::Boolean(tok.eq_ignore_ascii_case("true")).into(),
            ));
        } else {
            out.push(sast::Expr::Value(
                sast::Value::SingleQuotedString(tok.to_string()).into(),
            ));
        }
    }
    Some(out)
}

// ---------------------------------------------------------------------------
// AST walkers (shared by substitution and rewriting)
// ---------------------------------------------------------------------------

fn walk_statement<F>(stmt: &sast::Statement, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    // Read-only walk via a clone-free traversal: reuse the mutable
    // walker on a shallow approach by converting through a helper that
    // only reads. Simplest correct route: implement read traversal
    // alongside the mutable one below by walking the same shapes.
    walk_stmt_read(stmt, f)
}

fn walk_stmt_read<F>(stmt: &sast::Statement, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    match stmt {
        sast::Statement::Query(q) => walk_query_read(q, f),
        sast::Statement::Insert(ins) => {
            walk_insert_source_read(ins, f)?;
            if let Some(ret) = &ins.returning {
                for item in ret {
                    if let sast::SelectItem::ExprWithAlias { expr, .. } = item {
                        walk_expr_read(expr, f)?;
                    } else if let sast::SelectItem::UnnamedExpr(e) = item {
                        walk_expr_read(e, f)?;
                    }
                }
            }
            Ok(())
        }
        sast::Statement::Delete(del) => {
            // DELETE predicates carry $n params like SELECT WHERE
            // (design §2.1): walk the selection (+ RETURNING items,
            // mirroring INSERT) so placeholder counting/substitution
            // sees them. Planner rejection of RETURNING is unchanged.
            if let Some(sel_e) = &del.selection {
                walk_expr_read(sel_e, f)?;
            }
            if let Some(ret) = &del.returning {
                for item in ret {
                    if let sast::SelectItem::ExprWithAlias { expr, .. } = item {
                        walk_expr_read(expr, f)?;
                    } else if let sast::SelectItem::UnnamedExpr(e) = item {
                        walk_expr_read(e, f)?;
                    }
                }
            }
            Ok(())
        }
        sast::Statement::Update(upd) => {
            // UPDATE carries $n params in SET values, the WHERE
            // selection and RETURNING items (design §2.1/§9): walk all
            // of them so counting/substitution sees every placeholder.
            for assignment in &upd.assignments {
                walk_expr_read(&assignment.value, f)?;
            }
            if let Some(sel_e) = &upd.selection {
                walk_expr_read(sel_e, f)?;
            }
            if let Some(ret) = &upd.returning {
                for item in ret {
                    if let sast::SelectItem::ExprWithAlias { expr, .. } = item {
                        walk_expr_read(expr, f)?;
                    } else if let sast::SelectItem::UnnamedExpr(e) = item {
                        walk_expr_read(e, f)?;
                    }
                }
            }
            Ok(())
        }
        sast::Statement::Explain { statement, .. } => walk_stmt_read(statement, f),
        _ => Ok(()),
    }
}

fn walk_insert_source_read<F>(ins: &sast::Insert, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    match &ins.source {
        Some(q) => walk_query_read(q, f),
        None => Ok(()),
    }
}

fn walk_query_read<F>(q: &sast::Query, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    if let Some(with) = &q.with {
        for cte in &with.cte_tables {
            walk_query_read(&cte.query, f)?;
        }
    }
    walk_set_expr_read(&q.body, f)?;
    if let Some(order_by) = &q.order_by {
        if let sast::OrderByKind::Expressions(items) = &order_by.kind {
            for item in items {
                walk_expr_read(&item.expr, f)?;
            }
        }
    }
    if let Some(lc) = &q.limit_clause {
        walk_limit_read(lc, f)?;
    }
    Ok(())
}

/// Depth-validate a parsed query body (used for UDF table-function
/// bodies, whose text arrives inside a dollar-quoted string where
/// the statement-level text guard cannot see it). Iterative over
/// expressions via `walk_query_read`.
pub(crate) fn validate_query_depth(q: &sast::Query) -> Result<()> {
    walk_query_read(q, &mut |_| Ok(()))
}

fn walk_limit_read<F>(lc: &sast::LimitClause, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    match lc {
        sast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        } => {
            if let Some(e) = limit {
                walk_expr_read(e, f)?;
            }
            if let Some(off) = offset {
                walk_expr_read(&off.value, f)?;
            }
            for e in limit_by {
                walk_expr_read(e, f)?;
            }
            Ok(())
        }
        sast::LimitClause::OffsetCommaLimit { offset, limit } => {
            walk_expr_read(offset, f)?;
            walk_expr_read(limit, f)
        }
    }
}

fn walk_set_expr_read<F>(body: &sast::SetExpr, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    match body {
        sast::SetExpr::Select(sel) => walk_select_read(sel, f),
        sast::SetExpr::Query(q) => walk_query_read(q, f),
        sast::SetExpr::SetOperation { left, right, .. } => {
            walk_set_expr_read(left, f)?;
            walk_set_expr_read(right, f)
        }
        sast::SetExpr::Values(values) => {
            for row in &values.rows {
                for e in row.content.iter() {
                    walk_expr_read(e, f)?;
                }
            }
            Ok(())
        }
        sast::SetExpr::Table(tbl) => {
            let _ = tbl;
            Ok(())
        }
        sast::SetExpr::Insert(_)
        | sast::SetExpr::Update(_)
        | sast::SetExpr::Delete(_)
        | sast::SetExpr::Merge(_) => Ok(()),
    }
}

fn walk_select_read<F>(sel: &sast::Select, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    for item in &sel.projection {
        match item {
            sast::SelectItem::UnnamedExpr(e) => walk_expr_read(e, f)?,
            sast::SelectItem::ExprWithAlias { expr, .. } => walk_expr_read(expr, f)?,
            _ => {}
        }
    }
    if let Some(sel_e) = &sel.selection {
        walk_expr_read(sel_e, f)?;
    }
    for tfj in &sel.from {
        walk_table_with_joins_read(tfj, f)?;
    }
    match &sel.group_by {
        sast::GroupByExpr::Expressions(exprs, _) => {
            for e in exprs {
                walk_expr_read(e, f)?;
            }
        }
        sast::GroupByExpr::All(_) => {}
    }
    if let Some(h) = &sel.having {
        walk_expr_read(h, f)?;
    }
    if let Some(q) = &sel.qualify {
        walk_expr_read(q, f)?;
    }
    Ok(())
}

fn walk_table_with_joins_read<F>(tfj: &sast::TableWithJoins, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    walk_table_factor_read(&tfj.relation, f)?;
    for join in &tfj.joins {
        walk_table_factor_read(&join.relation, f)?;
        walk_join_operator_read(&join.join_operator, f)?;
    }
    Ok(())
}

fn walk_join_operator_read<F>(op: &sast::JoinOperator, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    use sast::JoinOperator as J;
    match op {
        J::Join(c)
        | J::Inner(c)
        | J::Left(c)
        | J::LeftOuter(c)
        | J::Right(c)
        | J::RightOuter(c)
        | J::FullOuter(c)
        | J::CrossJoin(c)
        | J::Semi(c)
        | J::LeftSemi(c)
        | J::RightSemi(c)
        | J::Anti(c)
        | J::LeftAnti(c)
        | J::RightAnti(c)
        | J::StraightJoin(c) => walk_join_constraint_read(c, f),
        J::CrossApply | J::OuterApply | J::ArrayJoin | J::LeftArrayJoin | J::InnerArrayJoin => {
            Ok(())
        }
        J::AsOf {
            match_condition,
            constraint,
        } => {
            walk_expr_read(match_condition, f)?;
            walk_join_constraint_read(constraint, f)
        }
    }
}

fn walk_join_constraint_read<F>(c: &sast::JoinConstraint, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    match c {
        sast::JoinConstraint::On(e) => walk_expr_read(e, f),
        sast::JoinConstraint::Using(_) | sast::JoinConstraint::UsingAlias(_, _) => Ok(()),
        sast::JoinConstraint::Natural => Ok(()),
        sast::JoinConstraint::None => Ok(()),
    }
}

fn walk_table_factor_read<F>(tf: &sast::TableFactor, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    match tf {
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => walk_table_with_joins_read(table_with_joins, f),
        sast::TableFactor::Derived { subquery, .. } => walk_query_read(subquery, f),
        sast::TableFactor::TableFunction { expr, .. } => walk_expr_read(expr, f),
        sast::TableFactor::Function { args, .. } => {
            for a in args {
                if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                    walk_expr_read(e, f)?;
                }
            }
            Ok(())
        }
        sast::TableFactor::Table { args, .. } => {
            if let Some(targs) = args.as_ref() {
                for a in &targs.args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        walk_expr_read(e, f)?;
                    }
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Effective expression-depth limit (Finding 8): nesting depth of
/// the expression tree, where the left spine of an AND/OR chain does
/// not add depth (flat chains are planned/evaluated iteratively).
/// A chain such as `1+1+...` is not flattened: the planner and evaluator
/// recurse once per link. Debug builds have much larger frames (96 links
/// overflowed a 2 MiB thread stack); release builds were measured to
/// handle 255 links on the same stack. (Set-operation legs were
/// once allowed to 1024 in release; a 1000-leg UNION ALL aborted a
/// tokio worker on its 2 MiB stack - so the
/// leg bound below is now the same in every profile.)
pub(crate) const MAX_EXPR_DEPTH: usize = if cfg!(debug_assertions) { 64 } else { 256 };
/// Absolute nesting limit (counting every AND/OR link), bounding
/// the recursive mut-walker / clone / drop recursions over the AST.
pub(crate) const MAX_EXPR_RAW_DEPTH: usize = 1024;
/// Maximum number of set-operation legs (`UNION`/`EXCEPT`/`INTERSECT`)
/// in one chain: sqlparser builds them left-deep and the planner recurses
/// once per leg, so a longer chain is refused before the AST exists.
pub(crate) const MAX_SET_LEGS: usize = 128;

pub(crate) fn walk_expr_read<F>(expr: &sast::Expr, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    // Iterative post-order (Finding 8): recursion here used to
    // overflow the stack on long flat operator chains such as
    // `x = 1 AND x = 1 AND...`.
    enum Frame<'a> {
        Enter(&'a sast::Expr, usize, usize),
        Exit(&'a sast::Expr),
    }
    let mut stack = vec![Frame::Enter(expr, 1, 1)];
    while let Some(frame) = stack.pop() {
        match frame {
            Frame::Exit(e) => f(e)?,
            Frame::Enter(e, raw, eff) => {
                if raw > MAX_EXPR_RAW_DEPTH {
                    return Err(Error::StackDepthExceeded(format!(
                        "expression nesting exceeds the maximum raw depth of {MAX_EXPR_RAW_DEPTH}"
                    )));
                }
                if eff > MAX_EXPR_DEPTH {
                    return Err(Error::StackDepthExceeded(format!(
                        "expression nesting exceeds the maximum depth of {MAX_EXPR_DEPTH}"
                    )));
                }
                stack.push(Frame::Exit(e));
                match e {
                    sast::Expr::BinaryOp {
                        op: sast::BinaryOperator::And | sast::BinaryOperator::Or,
                        left,
                        right,
                    } => {
                        stack.push(Frame::Enter(right, raw + 1, eff + 1));
                        stack.push(Frame::Enter(left, raw + 1, eff));
                    }
                    _ => {
                        for child in expr_children_read(e).iter().rev() {
                            stack.push(Frame::Enter(child, raw + 1, eff + 1));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// Reject statements whose expressions exceed the depth limits
/// above. Runs at parse time, before any recursive walker, planner,
/// evaluator, or clone/drop recursion over the AST (Finding 8).
pub(crate) fn validate_expr_depth(stmt: &sast::Statement) -> Result<()> {
    walk_statement(stmt, &mut |_| Ok(()))
}

// ---------------------------------------------------------------------------
// Token-level pre-parse shape bound (review2, Finding 2).
//
// `validate_expr_depth` above runs on the AST, but sqlparser builds
// the whole tree first: a 100k-term flat `x = 1 AND x = 1 AND...`
// chain parses into a deep left-spined tree whose recursive
// drop/clone/Display aborts the process before validation can run.
// The scanner below walks the SQL *text* with an explicit heap stack
// (never the call stack), simulates the AST depth the tokens would
// produce (frame stack for parens/brackets/CASE, a shunting-yard per
// frame for operator precedence, segment resets on commas/clause
// keywords so sibling lists - VALUES rows, IN lists, projections -
// count by their deepest element, not their length), and rejects
// with the same raw-depth error as soon as the simulated depth would
// exceed `MAX_EXPR_RAW_DEPTH`. It runs before `Parser::parse_sql`,
// so an over-deep tree never exists. String literals, quoted
// identifiers, dollar-quoted strings and comments are single tokens
// and never contribute operators or parens.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShapeTokKind {
    Word,
    /// String literal, quoted identifier, number, `$n` placeholder,
    /// or dollar-quoted string: an operand with no inner structure.
    Atom,
    Sym,
}

#[derive(Debug, Clone, Copy)]
struct ShapeTok<'a> {
    kind: ShapeTokKind,
    text: &'a str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShapeFrameKind {
    Root,
    Paren,
    /// Cast type parameters, e.g. the `(10)` in `varchar(10)`: the
    /// result is discarded (the cast itself already counted).
    TypeParen,
    Bracket,
    Case,
}

#[derive(Debug, Clone, Copy)]
struct ShapeOp {
    prec: u8,
    /// `Some(stage)` for BETWEEN: 0 awaits the separating AND,
    /// 1 awaits the upper bound.
    between: Option<u8>,
}

struct ShapeFrame {
    kind: ShapeFrameKind,
    /// Depth of the popped base operand for call parens / subscripts
    /// (the function name or the subscripted value), if any.
    base: Option<usize>,
    /// Depths of operands awaiting reduction in this segment.
    values: Vec<usize>,
    values_max: usize,
    ops: Vec<ShapeOp>,
    /// Pending prefix operators (`NOT`, unary `-`,...) awaiting the
    /// next operand; each adds one depth level to it.
    prefix: usize,
    /// Deepest completed segment in this frame (comma/clause
    /// siblings take the max, never the sum).
    accum: usize,
    expect_operand: bool,
    /// Previous token was `.` in a qualified name: the next token is
    /// part of the same identifier, not a new operand.
    continuation: bool,
    after_select: bool,
    expect_by: bool,
    join_head: bool,
    set_quantifier: bool,
    /// Accumulated left depth for UNION/EXCEPT/INTERSECT chains in
    /// this frame (left-deep, like the AST).
    set_result: Option<usize>,
}

impl ShapeFrame {
    fn new(kind: ShapeFrameKind, base: Option<usize>) -> Self {
        ShapeFrame {
            kind,
            base,
            values: Vec::new(),
            values_max: 0,
            ops: Vec::new(),
            prefix: 0,
            accum: 0,
            expect_operand: true,
            continuation: false,
            after_select: false,
            expect_by: false,
            join_head: false,
            set_quantifier: false,
            set_result: None,
        }
    }
}

fn shape_depth_err() -> Error {
    Error::StackDepthExceeded(format!(
        "expression nesting exceeds the maximum raw depth of {MAX_EXPR_RAW_DEPTH}"
    ))
}

fn shape_recalc(f: &mut ShapeFrame) {
    f.values_max = f.values.iter().copied().max().unwrap_or(0);
}

fn shape_push_value(f: &mut ShapeFrame, depth: usize) -> Result<()> {
    if depth > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    f.values.push(depth);
    f.values_max = f.values_max.max(depth);
    // Pending operators will each wrap the deepest operand.
    if f.values_max + f.ops.len() > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    f.expect_operand = false;
    f.continuation = false;
    f.after_select = false;
    f.expect_by = false;
    f.set_quantifier = false;
    f.join_head = false;
    Ok(())
}

fn shape_apply_postfix(f: &mut ShapeFrame) -> Result<()> {
    if let Some(v) = f.values.last_mut() {
        *v += 1;
        let nv = *v;
        if nv > MAX_EXPR_RAW_DEPTH {
            return Err(shape_depth_err());
        }
        f.values_max = f.values_max.max(nv);
    } else {
        shape_push_value(f, 2)?;
    }
    f.expect_operand = false;
    Ok(())
}

fn shape_reduce_top(f: &mut ShapeFrame) -> Result<()> {
    let Some(op) = f.ops.pop() else {
        return Ok(());
    };
    let result = if op.between == Some(1) {
        let hi = f.values.pop().unwrap_or(1);
        let lo = f.values.pop().unwrap_or(1);
        let left = f.values.pop().unwrap_or(1);
        hi.max(lo).max(left) + 1
    } else {
        let right = f.values.pop().unwrap_or(1);
        let left = f.values.pop().unwrap_or(1);
        right.max(left) + 1
    };
    if result > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    f.values.push(result);
    shape_recalc(f);
    if f.values_max + f.ops.len() > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    Ok(())
}

/// Finish the current comma/clause segment: reduce its operators and
/// fold the result into the frame's running sibling maximum.
fn shape_finalize_segment(f: &mut ShapeFrame) -> Result<()> {
    while !f.ops.is_empty() {
        shape_reduce_top(f)?;
    }
    if f.values_max > f.accum {
        f.accum = f.values_max;
    }
    f.values.clear();
    f.ops.clear();
    f.values_max = 0;
    f.prefix = 0;
    f.expect_operand = true;
    f.continuation = false;
    f.after_select = false;
    f.expect_by = false;
    f.join_head = false;
    f.set_quantifier = false;
    Ok(())
}

fn shape_push_binary(f: &mut ShapeFrame, prec: u8, between: Option<u8>) -> Result<()> {
    if f.values_max.max(1) + f.ops.len() + 1 > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    f.ops.push(ShapeOp { prec, between });
    f.expect_operand = true;
    f.prefix = 0;
    f.continuation = false;
    f.after_select = false;
    f.expect_by = false;
    f.set_quantifier = false;
    f.join_head = false;
    Ok(())
}

fn shape_binary(f: &mut ShapeFrame, prec: u8, between: Option<u8>) -> Result<()> {
    while let Some(top) = f.ops.last() {
        if top.prec >= prec {
            shape_reduce_top(f)?;
        } else {
            break;
        }
    }
    shape_push_binary(f, prec, between)
}

fn shape_and(f: &mut ShapeFrame) -> Result<()> {
    // The AND separating a BETWEEN's bounds is not a logical AND.
    while let Some(top) = f.ops.last().copied() {
        if top.between == Some(0) {
            f.ops.last_mut().expect("shape op").between = Some(1);
            f.expect_operand = true;
            f.prefix = 0;
            return Ok(());
        }
        if top.prec >= 3 {
            shape_reduce_top(f)?;
        } else {
            break;
        }
    }
    shape_push_binary(f, 3, None)
}

/// Depth of a closing frame: deepest segment, plus one level for a
/// pending set-operation combination when present.
fn shape_finish(f: &mut ShapeFrame) -> Result<usize> {
    shape_finalize_segment(f)?;
    let mut result = f.accum.max(1);
    if let Some(left) = f.set_result {
        let combined = left.max(f.accum).max(1) + 1;
        if combined > MAX_EXPR_RAW_DEPTH {
            return Err(shape_depth_err());
        }
        result = result.max(combined);
    }
    if result > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    Ok(result)
}

fn shape_push_frame(
    frames: &mut Vec<ShapeFrame>,
    kind: ShapeFrameKind,
    base: Option<usize>,
) -> Result<()> {
    if frames.len() > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    frames.push(ShapeFrame::new(kind, base));
    Ok(())
}

fn shape_close_frame(
    frames: &mut Vec<ShapeFrame>,
    kinds: &[ShapeFrameKind],
    extra_level: bool,
) -> Result<()> {
    let Some(top) = frames.last() else {
        return Ok(());
    };
    if !kinds.contains(&top.kind) {
        return Ok(()); // unmatched closer: the parser reports it
    }
    let mut frame = frames.pop().expect("shape frame");
    let is_type = frame.kind == ShapeFrameKind::TypeParen;
    let base = frame.base;
    let inner = shape_finish(&mut frame)?;
    if is_type {
        return Ok(()); // type parameters were already counted by `::`
    }
    let mut result = inner.max(base.unwrap_or(0));
    if extra_level {
        result += 1;
    }
    if result > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    let Some(outer) = frames.last_mut() else {
        return Ok(());
    };
    result = result.saturating_add(outer.prefix);
    if result > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    outer.prefix = 0;
    shape_push_value(outer, result)
}

fn shape_set_op(frames: &mut [ShapeFrame]) -> Result<()> {
    let f = frames.last_mut().expect("shape frame");
    shape_finalize_segment(f)?;
    let core = f.accum.max(1);
    let combined = match f.set_result {
        Some(prev) => {
            let c = prev.max(core) + 1;
            if c > MAX_SET_LEGS {
                return Err(Error::StackDepthExceeded(format!(
                    "expression nesting exceeds the maximum raw depth \
                     ({MAX_SET_LEGS} UNION/EXCEPT/INTERSECT legs)"
                )));
            }
            c
        }
        None => core,
    };
    f.set_result = Some(combined);
    f.accum = 0;
    f.expect_operand = true;
    f.prefix = 0;
    f.set_quantifier = true;
    f.after_select = false;
    f.expect_by = false;
    f.join_head = false;
    Ok(())
}

fn shape_prefix_op(frames: &mut [ShapeFrame]) -> Result<()> {
    let f = frames.last_mut().expect("shape frame");
    f.prefix += 1;
    if f.prefix > MAX_EXPR_RAW_DEPTH {
        return Err(shape_depth_err());
    }
    Ok(())
}

fn shape_is(text: &str, kw: &str) -> bool {
    text.eq_ignore_ascii_case(kw)
}

fn shape_word_at<'a>(toks: &[ShapeTok<'a>], pos: usize, off: usize) -> Option<&'a str> {
    match toks.get(pos + off) {
        Some(t) if t.kind == ShapeTokKind::Word => Some(t.text),
        _ => None,
    }
}

fn shape_sym_at<'a>(toks: &[ShapeTok<'a>], pos: usize, off: usize) -> Option<&'a str> {
    match toks.get(pos + off) {
        Some(t) if t.kind == ShapeTokKind::Sym => Some(t.text),
        _ => None,
    }
}

/// Consume a (possibly qualified) name after COLLATE.
fn shape_consume_name(toks: &[ShapeTok<'_>], pos: &mut usize) {
    match toks.get(*pos) {
        Some(t) if t.kind != ShapeTokKind::Sym => *pos += 1,
        _ => return,
    }
    while shape_sym_at(toks, *pos, 0) == Some(".")
        && matches!(toks.get(*pos + 1), Some(t) if t.kind != ShapeTokKind::Sym)
    {
        *pos += 2;
    }
}

/// Consume the type after `::` (already counted as one postfix level
/// by the caller). Parenthesised type parameters push a TypeParen
/// frame for the main loop; each `[...]` array dimension adds one
/// more postfix level, matching the nested `DataType::Array` depth.
fn shape_consume_cast_type(
    toks: &[ShapeTok<'_>],
    pos: &mut usize,
    frames: &mut Vec<ShapeFrame>,
) -> Result<()> {
    if shape_word_at(toks, *pos, 0).is_some_and(|w| shape_is(w, "setof")) {
        *pos += 1;
    }
    match toks.get(*pos) {
        Some(t) if t.kind != ShapeTokKind::Sym => *pos += 1,
        _ => return Ok(()),
    }
    while shape_sym_at(toks, *pos, 0) == Some(".")
        && matches!(toks.get(*pos + 1), Some(t) if t.kind != ShapeTokKind::Sym)
    {
        *pos += 2;
    }
    while let Some(w) = shape_word_at(toks, *pos, 0) {
        if shape_is(w, "precision") || shape_is(w, "varying") {
            *pos += 1;
        } else if shape_is(w, "with") || shape_is(w, "without") {
            *pos += 1;
            if shape_word_at(toks, *pos, 0).is_some_and(|x| shape_is(x, "time")) {
                *pos += 1;
            }
            if shape_word_at(toks, *pos, 0).is_some_and(|x| shape_is(x, "zone")) {
                *pos += 1;
            }
        } else {
            break;
        }
    }
    if shape_sym_at(toks, *pos, 0) == Some("(") {
        *pos += 1;
        return shape_push_frame(frames, ShapeFrameKind::TypeParen, None);
    }
    while shape_sym_at(toks, *pos, 0) == Some("[") {
        let mut depth = 0usize;
        while *pos < toks.len() {
            let t = toks[*pos];
            *pos += 1;
            match t.text {
                "[" => depth += 1,
                "]" => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        break;
                    }
                }
                _ => {}
            }
        }
        let f = frames.last_mut().expect("shape frame");
        shape_apply_postfix(f)?;
    }
    Ok(())
}

/// Handle the tokens after `IS` in operator position: `IS [NOT]
/// DISTINCT FROM x` is a comparison; `IS [NOT] NULL|TRUE|...` is a
/// postfix test on the current operand.
fn shape_is_operator(
    toks: &[ShapeTok<'_>],
    pos: &mut usize,
    frames: &mut [ShapeFrame],
) -> Result<()> {
    let w0 = shape_word_at(toks, *pos, 0);
    let w1 = shape_word_at(toks, *pos, 1);
    let w2 = shape_word_at(toks, *pos, 2);
    let is_word = |w: Option<&str>, kw: &str| w.is_some_and(|x| shape_is(x, kw));
    if (is_word(w0, "distinct") && is_word(w1, "from"))
        || (is_word(w0, "not") && is_word(w1, "distinct") && is_word(w2, "from"))
    {
        *pos += if is_word(w0, "not") { 3 } else { 2 };
        let f = frames.last_mut().expect("shape frame");
        return shape_binary(f, 4, None);
    }
    let postfix = |w: Option<&str>| {
        ["null", "true", "false", "unknown", "document"]
            .iter()
            .any(|kw| is_word(w, kw))
    };
    if postfix(w0) {
        *pos += 1;
    } else if is_word(w0, "not") && postfix(w1) {
        *pos += 2;
    } else {
        return Ok(()); // unrecognised: leave the text to the parser
    }
    let f = frames.last_mut().expect("shape frame");
    shape_apply_postfix(f)
}

fn shape_word(
    text: &str,
    toks: &[ShapeTok<'_>],
    pos: &mut usize,
    frames: &mut Vec<ShapeFrame>,
) -> Result<()> {
    {
        let f = frames.last_mut().expect("shape frame");
        if f.continuation {
            f.continuation = false;
            f.expect_operand = false;
            return Ok(());
        }
    }
    let expect_operand = frames.last().expect("shape frame").expect_operand;
    let top_kind = frames.last().expect("shape frame").kind;
    if shape_is(text, "case") && expect_operand {
        return shape_push_frame(frames, ShapeFrameKind::Case, None);
    }
    if shape_is(text, "end") && top_kind == ShapeFrameKind::Case {
        return shape_close_frame(frames, &[ShapeFrameKind::Case], true);
    }
    if !expect_operand {
        if shape_is(text, "is") {
            return shape_is_operator(toks, pos, frames);
        }
        if shape_is(text, "collate") {
            {
                let f = frames.last_mut().expect("shape frame");
                shape_apply_postfix(f)?;
            }
            shape_consume_name(toks, pos);
            return Ok(());
        }
        if shape_is(text, "at")
            && shape_word_at(toks, *pos, 0).is_some_and(|w| shape_is(w, "time"))
            && shape_word_at(toks, *pos, 1).is_some_and(|w| shape_is(w, "zone"))
        {
            *pos += 2;
            let f = frames.last_mut().expect("shape frame");
            return shape_binary(f, 5, None);
        }
        if shape_is(text, "and") {
            let f = frames.last_mut().expect("shape frame");
            return shape_and(f);
        }
        if shape_is(text, "or") {
            let f = frames.last_mut().expect("shape frame");
            return shape_binary(f, 2, None);
        }
        if shape_is(text, "union") || shape_is(text, "except") || shape_is(text, "intersect") {
            return shape_set_op(frames);
        }
        if shape_is(text, "between") {
            let f = frames.last_mut().expect("shape frame");
            return shape_binary(f, 4, Some(0));
        }
        if shape_is(text, "in") || shape_is(text, "like") || shape_is(text, "ilike") {
            let f = frames.last_mut().expect("shape frame");
            return shape_binary(f, 4, None);
        }
        if shape_is(text, "similar") {
            if shape_word_at(toks, *pos, 0).is_some_and(|w| shape_is(w, "to")) {
                *pos += 1;
            }
            let f = frames.last_mut().expect("shape frame");
            return shape_binary(f, 4, None);
        }
        if shape_is(text, "not") {
            // `NOT IN/LIKE/BETWEEN...` (next token handled as the
            // operator) or a `NOT NULL` constraint: either way the
            // NOT itself does not nest an operand here.
            return Ok(());
        }
    }
    if shape_is(text, "not") && expect_operand {
        return shape_prefix_op(frames);
    }
    if shape_is(text, "exists") && expect_operand {
        return shape_prefix_op(frames);
    }
    if (shape_is(text, "distinct") || shape_is(text, "all"))
        && (frames.last().expect("shape frame").after_select
            || frames.last().expect("shape frame").set_quantifier)
    {
        let f = frames.last_mut().expect("shape frame");
        f.after_select = false;
        f.set_quantifier = false;
        return Ok(());
    }
    if !expect_operand
        && (shape_is(text, "left")
            || shape_is(text, "right")
            || shape_is(text, "full")
            || shape_is(text, "inner")
            || shape_is(text, "outer")
            || shape_is(text, "cross")
            || shape_is(text, "natural"))
    {
        let f = frames.last_mut().expect("shape frame");
        shape_finalize_segment(f)?;
        f.join_head = true;
        return Ok(());
    }
    if shape_is(text, "join") && (!expect_operand || frames.last().expect("shape frame").join_head)
    {
        let f = frames.last_mut().expect("shape frame");
        return shape_finalize_segment(f);
    }
    if shape_is(text, "by") && frames.last().expect("shape frame").expect_by {
        frames.last_mut().expect("shape frame").expect_by = false;
        return Ok(());
    }
    if (shape_is(text, "when") || shape_is(text, "then") || shape_is(text, "else"))
        && top_kind == ShapeFrameKind::Case
    {
        let f = frames.last_mut().expect("shape frame");
        return shape_finalize_segment(f);
    }
    if shape_is(text, "select") {
        let f = frames.last_mut().expect("shape frame");
        shape_finalize_segment(f)?;
        f.after_select = true;
        return Ok(());
    }
    if shape_is(text, "partition") {
        let f = frames.last_mut().expect("shape frame");
        shape_finalize_segment(f)?;
        f.expect_by = true;
        return Ok(());
    }
    if shape_is(text, "from") {
        let f = frames.last_mut().expect("shape frame");
        return shape_finalize_segment(f);
    }
    if !expect_operand
        && (shape_is(text, "where")
            || shape_is(text, "group")
            || shape_is(text, "having")
            || shape_is(text, "order")
            || shape_is(text, "limit")
            || shape_is(text, "offset")
            || shape_is(text, "fetch")
            || shape_is(text, "window")
            || shape_is(text, "returning")
            || shape_is(text, "values")
            || shape_is(text, "into")
            || shape_is(text, "set")
            || shape_is(text, "using")
            || shape_is(text, "for")
            || shape_is(text, "on")
            || shape_is(text, "as")
            || shape_is(text, "escape"))
    {
        let by = shape_is(text, "group") || shape_is(text, "order");
        let f = frames.last_mut().expect("shape frame");
        shape_finalize_segment(f)?;
        if by {
            f.expect_by = true;
        }
        return Ok(());
    }
    // Ordinary identifier/literal keyword operand.
    let f = frames.last_mut().expect("shape frame");
    let depth = 1 + f.prefix;
    f.prefix = 0;
    shape_push_value(f, depth)
}

fn shape_symbol(
    text: &str,
    toks: &[ShapeTok<'_>],
    pos: &mut usize,
    frames: &mut Vec<ShapeFrame>,
) -> Result<()> {
    if text == "*" && frames.last().is_some_and(|f| f.continuation) {
        let f = frames.last_mut().expect("shape frame");
        f.continuation = false;
        f.expect_operand = false;
        return Ok(());
    }
    let expect_operand = frames.last().expect("shape frame").expect_operand;
    match text {
        "(" => {
            let base = {
                let f = frames.last_mut().expect("shape frame");
                if !f.expect_operand && !f.values.is_empty() {
                    let b = f.values.pop();
                    shape_recalc(f);
                    b
                } else {
                    None
                }
            };
            shape_push_frame(frames, ShapeFrameKind::Paren, base)
        }
        ")" => shape_close_frame(
            frames,
            &[ShapeFrameKind::Paren, ShapeFrameKind::TypeParen],
            true,
        ),
        "[" => {
            let base = {
                let f = frames.last_mut().expect("shape frame");
                if !f.expect_operand && !f.values.is_empty() {
                    let b = f.values.pop();
                    shape_recalc(f);
                    b
                } else {
                    None
                }
            };
            shape_push_frame(frames, ShapeFrameKind::Bracket, base)
        }
        "]" => shape_close_frame(frames, &[ShapeFrameKind::Bracket], true),
        "," => {
            let f = frames.last_mut().expect("shape frame");
            shape_finalize_segment(f)
        }
        ";" => {
            if frames.len() == 1 {
                let f = &mut frames[0];
                shape_finish(f)?;
                f.set_result = None;
                f.accum = 0;
                f.values.clear();
                f.ops.clear();
                f.values_max = 0;
                f.prefix = 0;
                f.expect_operand = true;
                f.continuation = false;
                f.after_select = false;
                f.expect_by = false;
                f.join_head = false;
                f.set_quantifier = false;
                Ok(())
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_finalize_segment(f)
            }
        }
        "." => {
            let f = frames.last_mut().expect("shape frame");
            if !f.expect_operand && !f.values.is_empty() {
                f.expect_operand = true;
                f.continuation = true;
            }
            Ok(())
        }
        "::" => {
            if !expect_operand {
                {
                    let f = frames.last_mut().expect("shape frame");
                    shape_apply_postfix(f)?;
                }
                shape_consume_cast_type(toks, pos, frames)?;
                frames.last_mut().expect("shape frame").expect_operand = false;
            }
            Ok(())
        }
        "!" => {
            if expect_operand {
                shape_prefix_op(frames)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_apply_postfix(f)
            }
        }
        "||" => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 6, None)
            }
        }
        "?" => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 5, None)
            }
        }
        "*" => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 8, None)
            }
        }
        "+" | "-" => {
            if expect_operand {
                shape_prefix_op(frames)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 7, None)
            }
        }
        "~" | "@" | "|/" | "||/" => {
            if expect_operand {
                shape_prefix_op(frames)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 5, None)
            }
        }
        "=" | "<" | ">" | "<=" | ">=" | "<>" | "!=" => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 4, None)
            }
        }
        "/" | "%" => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 8, None)
            }
        }
        "^" => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 9, None)
            }
        }
        ":" => {
            if frames.last().expect("shape frame").kind == ShapeFrameKind::Bracket {
                let f = frames.last_mut().expect("shape frame");
                shape_finalize_segment(f)
            } else {
                Ok(())
            }
        }
        _ => {
            if expect_operand {
                let f = frames.last_mut().expect("shape frame");
                let depth = 1 + f.prefix;
                f.prefix = 0;
                shape_push_value(f, depth)
            } else {
                let f = frames.last_mut().expect("shape frame");
                shape_binary(f, 5, None)
            }
        }
    }
}

fn shape_is_word_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

fn shape_is_word_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

/// Scan a plain `'...'` string starting at the opening quote;
/// returns the index just past the closing quote (or EOF).
fn shape_scan_plain_string(bytes: &[u8], mut i: usize) -> usize {
    i += 1;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            if bytes.get(i + 1) == Some(&b'\'') {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    i
}

/// Scan an `E'...'` string starting at the opening quote; backslash
/// escapes the next byte.
fn shape_scan_escape_string(bytes: &[u8], mut i: usize) -> usize {
    i += 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i = (i + 2).min(bytes.len()),
            b'\'' => {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            _ => i += 1,
        }
    }
    i
}

fn shape_tokens(sql: &str) -> Vec<ShapeTok<'_>> {
    const MULTI_OPS: &[&str] = &[
        "!~*", "->>", "#>>", "||/", "->", "#>", "@>", "<@", "@@", "!~", "~*", "||", "::", ":=",
        "<=", ">=", "<>", "!=", "<<", ">>", "|/", "?|", "?&", "=>", "**",
    ];
    let bytes = sql.as_bytes();
    let mut toks: Vec<ShapeTok<'_>> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let c = bytes[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if c == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if c == b'/' && bytes.get(i + 1) == Some(&b'*') {
            // PostgreSQL block comments nest.
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if c == b'\'' {
            let start = i;
            i = shape_scan_plain_string(bytes, i);
            toks.push(ShapeTok {
                kind: ShapeTokKind::Atom,
                text: &sql[start..i],
            });
            continue;
        }
        if c == b'"' || c == b'`' {
            let quote = c;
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
            toks.push(ShapeTok {
                kind: ShapeTokKind::Atom,
                text: &sql[start..i],
            });
            continue;
        }
        if c == b'$' {
            // Dollar-quoted string `$tag$...$tag$` (tag must not
            // start with a digit, so `$1` placeholders stay atoms),
            // a `$n` placeholder, or a lone `$` symbol.
            let mut j = i + 1;
            while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                j += 1;
            }
            let tag_ok = j == i + 1 || !bytes[i + 1].is_ascii_digit();
            if tag_ok && j < bytes.len() && bytes[j] == b'$' {
                let delim = &sql[i..=j];
                let (start, end) = match sql[j + 1..].find(delim) {
                    Some(rel) => (i, j + 1 + rel + delim.len()),
                    None => (i, bytes.len()),
                };
                toks.push(ShapeTok {
                    kind: ShapeTokKind::Atom,
                    text: &sql[start..end],
                });
                i = end;
                continue;
            }
            if j > i + 1 && bytes[i + 1].is_ascii_digit() {
                let mut k = i + 1;
                while k < bytes.len() && bytes[k].is_ascii_digit() {
                    k += 1;
                }
                toks.push(ShapeTok {
                    kind: ShapeTokKind::Atom,
                    text: &sql[i..k],
                });
                i = k;
                continue;
            }
            toks.push(ShapeTok {
                kind: ShapeTokKind::Sym,
                text: "$",
            });
            i += 1;
            continue;
        }
        if shape_is_word_start(c) {
            let start = i;
            while i < bytes.len() && shape_is_word_char(bytes[i]) {
                i += 1;
            }
            let word = &sql[start..i];
            let first = word.as_bytes()[0];
            if word.eq_ignore_ascii_case("u")
                && bytes.get(i) == Some(&b'&')
                && bytes.get(i + 1) == Some(&b'\'')
            {
                i += 1;
                i = shape_scan_plain_string(bytes, i);
                toks.push(ShapeTok {
                    kind: ShapeTokKind::Atom,
                    text: &sql[start..i],
                });
                continue;
            }
            if word.len() == 1 && matches!(first, b'e' | b'E') && bytes.get(i) == Some(&b'\'') {
                i = shape_scan_escape_string(bytes, i);
                toks.push(ShapeTok {
                    kind: ShapeTokKind::Atom,
                    text: &sql[start..i],
                });
                continue;
            }
            if word.len() == 1
                && matches!(first, b'b' | b'B' | b'x' | b'X')
                && bytes.get(i) == Some(&b'\'')
            {
                i = shape_scan_plain_string(bytes, i);
                toks.push(ShapeTok {
                    kind: ShapeTokKind::Atom,
                    text: &sql[start..i],
                });
                continue;
            }
            toks.push(ShapeTok {
                kind: ShapeTokKind::Word,
                text: word,
            });
            continue;
        }
        if c.is_ascii_digit() || (c == b'.' && bytes.get(i + 1).is_some_and(|n| n.is_ascii_digit()))
        {
            let start = i;
            while i < bytes.len() {
                let ch = bytes[i];
                let exponent_sign = (ch == b'+' || ch == b'-')
                    && i > start
                    && matches!(bytes[i - 1], b'e' | b'E')
                    && bytes.get(i + 1).is_some_and(|n| n.is_ascii_digit());
                if ch.is_ascii_alphanumeric() || ch == b'_' || ch == b'.' || exponent_sign {
                    i += 1;
                } else {
                    break;
                }
            }
            toks.push(ShapeTok {
                kind: ShapeTokKind::Atom,
                text: &sql[start..i],
            });
            continue;
        }
        let rest = &sql[i..];
        if let Some(op) = MULTI_OPS.iter().find(|op| rest.starts_with(**op)) {
            toks.push(ShapeTok {
                kind: ShapeTokKind::Sym,
                text: op,
            });
            i += op.len();
            continue;
        }
        let ch_len = rest.chars().next().map(|ch| ch.len_utf8()).unwrap_or(1);
        toks.push(ShapeTok {
            kind: ShapeTokKind::Sym,
            text: &rest[..ch_len],
        });
        i += ch_len;
    }
    toks
}

/// Measured parser-AST cost model for query-shape `VALUES` lists
/// (round 4, B2). A 1M-row single-column list peaks at ~3.3 GB RSS
///,
/// i.e. ~3.3 kB per row/cell for narrow literal rows - the
/// `Vec<Vec<Expr>>` sqlparser AST, which the old flat-plan charge
/// (~40 B/cell) missed entirely. The estimate is
/// `rows * VALUES_AST_BYTES_PER_ROW + atoms_in_rows *
/// VALUES_AST_BYTES_PER_ATOM + atom_text_bytes`.
///
/// Limits-batch (2026-12-17): the per-atom constant is raised from
/// 3072 to 4096 so the *total* peak (AST + flat plan + execution
/// copies coexisting) is covered, not just the AST alone. At the
/// old constants a 1M x 1 list estimated 3.585 GB and was *allowed*
/// under the default 4 GiB per-query budget, allocating its full
/// ~3.3 GB. Now it estimates ~4.6 GB and is refused with `53200`
/// before the AST is built on any host whose default budget is the
/// 4 GiB cap (RAM >= 32 GiB); on a 16 GiB host (2 GiB budget) a 1M
/// list was already refused and ~450k narrow rows still fit.
/// 100k narrow rows (~460 MB estimate) still pass everywhere.
/// The same constants drive the real charge in
/// `plan_values_query` (and `plan_insert`), so the pre-parse
/// refusal and the planning charge agree.
pub(crate) const VALUES_AST_BYTES_PER_ROW: u64 = 512;
pub(crate) const VALUES_AST_BYTES_PER_ATOM: u64 = 4_096;

/// B2 (round 3): refuse an over-cap `VALUES` list from the token
/// stream, BEFORE the parser allocates the row AST. One
/// `VALUES` list may hold at most
/// [`super::plan::MAX_VALUES_ROWS`] rows; the row count is the
/// number of parenthesised groups at the list's own nesting level
/// (commas/expressions inside a row do not count, nested lists
/// inside a row expression are left to the planner's own cap check
/// as a backstop). String literals/comments/quoted identifiers are
/// single `Atom` tokens in this stream and never match. This runs
/// over the already-tokenised shape stream, so it adds no second
/// tokenisation pass; lists over the cap previously allocated
/// ~1.4-3.4 GB of parser/planner rows before the planner refused
/// them with the same `54001` error.
///
/// Round 4: also returns the estimated parser-AST bytes summed
/// over every `VALUES` list in the statement (atoms counted only
/// inside a list's own rows, matching the row-cap scope above), so
/// `Engine::parse_one` can refuse a list whose AST alone would
/// exceed the query memory limit *before* `Parser::parse_sql`
/// builds it.
fn check_values_row_cap(toks: &[ShapeTok]) -> Result<u64> {
    let max_rows = super::plan::MAX_VALUES_ROWS;
    let mut depth: i64 = 0;
    let mut active = false;
    let mut base: i64 = 0;
    let mut in_row = false;
    let mut rows: usize = 0;
    // AST estimate accumulators, summed over all lists.
    let mut total_rows_all: u64 = 0;
    let mut total_atoms: u64 = 0;
    let mut total_atom_bytes: u64 = 0;
    for (idx, tok) in toks.iter().enumerate() {
        match tok.kind {
            ShapeTokKind::Word => {
                let next_is_row_open = matches!(toks.get(idx + 1), Some(t) if t.text == "(")
                    || (matches!(toks.get(idx + 1), Some(t) if t.kind == ShapeTokKind::Word && t.text.eq_ignore_ascii_case("row"))
                        && matches!(toks.get(idx + 2), Some(t) if t.text == "("));
                if tok.text.eq_ignore_ascii_case("values") && !active {
                    if next_is_row_open {
                        active = true;
                        base = depth;
                        in_row = false;
                        rows = 0;
                    }
                } else if active && !in_row && depth == base {
                    // A keyword at list level (ORDER/UNION/SELECT/...)
                    // ends the list — except `ROW(` of the next row in
                    // the `VALUES ROW(...)` spelling.
                    let is_row_kw = tok.text.eq_ignore_ascii_case("row")
                        && matches!(toks.get(idx + 1), Some(t) if t.text == "(");
                    if !is_row_kw {
                        active = false;
                    }
                }
            }
            ShapeTokKind::Sym => match tok.text {
                "(" => {
                    depth += 1;
                    if active && !in_row && depth == base + 1 {
                        rows += 1;
                        total_rows_all += 1;
                        if rows > max_rows {
                            return Err(Error::StackDepthExceeded(format!(
                                "VALUES list has more than {max_rows} rows (refused before parsing)"
                            )));
                        }
                        in_row = true;
                    }
                }
                ")" => {
                    if active && in_row && depth == base + 1 {
                        in_row = false;
                    }
                    depth -= 1;
                    if active && depth < base {
                        active = false;
                    }
                }
                ";" => active = false,
                _ => {}
            },
            ShapeTokKind::Atom => {
                if active && in_row {
                    total_atoms += 1;
                    total_atom_bytes += tok.text.len() as u64;
                }
            }
        }
    }
    Ok(total_rows_all
        .saturating_mul(VALUES_AST_BYTES_PER_ROW)
        .saturating_add(total_atoms.saturating_mul(VALUES_AST_BYTES_PER_ATOM))
        .saturating_add(total_atom_bytes))
}

/// Reject SQL text whose simulated AST depth would exceed
/// `MAX_EXPR_RAW_DEPTH`, before any recursive AST is built from it
/// (review2, Finding 2). Runs on the raw text and again on the
/// pre-parsed text in `Engine::parse_one`.
pub(crate) fn validate_sql_text_shape(sql: &str) -> Result<()> {
    validate_sql_text_shape_estimate(sql)?;
    Ok(())
}

/// [`validate_sql_text_shape`] plus the round-4 estimated
/// parser-AST bytes for the statement's `VALUES` lists (0 when
/// there are none). `Engine::parse_one` uses it to refuse, before
/// building the AST, a statement whose AST alone would exceed the
/// query memory limit.
pub(crate) fn validate_sql_text_shape_estimate(sql: &str) -> Result<u64> {
    let toks = shape_tokens(sql);
    let estimate = check_values_row_cap(&toks)?;
    let mut frames = vec![ShapeFrame::new(ShapeFrameKind::Root, None)];
    let mut pos = 0usize;
    while pos < toks.len() {
        let tok = toks[pos];
        pos += 1;
        match tok.kind {
            ShapeTokKind::Atom => {
                let f = frames.last_mut().expect("shape frame");
                if f.continuation {
                    f.continuation = false;
                    f.expect_operand = false;
                } else {
                    let depth = 1 + f.prefix;
                    f.prefix = 0;
                    shape_push_value(f, depth)?;
                }
            }
            ShapeTokKind::Word => shape_word(tok.text, &toks, &mut pos, &mut frames)?,
            ShapeTokKind::Sym => shape_symbol(tok.text, &toks, &mut pos, &mut frames)?,
        }
    }
    if frames.len() == 1 {
        shape_finish(&mut frames[0])?;
    }
    Ok(estimate)
}

/// True when the statement mentions `esuyo_wait_for_seq` as a function
/// or identifier (or inside a string literal), mirroring the old
/// rendered-SQL substring check in `execute_parsed` without rendering
/// the statement (Finding 8: `Display` recurses over deep trees).
pub(crate) fn stmt_mentions_wait_for_seq(stmt: &sast::Statement) -> bool {
    let mut found = false;
    let _ = walk_statement(stmt, &mut |e: &sast::Expr| {
        if !found {
            found = match e {
                sast::Expr::Function(f) => f.name.0.iter().any(|part| match part {
                    sast::ObjectNamePart::Identifier(id) => {
                        id.value.to_ascii_lowercase().contains("esuyo_wait_for_seq")
                    }
                    _ => false,
                }),
                sast::Expr::Identifier(id) => {
                    id.value.to_ascii_lowercase().contains("esuyo_wait_for_seq")
                }
                sast::Expr::CompoundIdentifier(parts) => parts
                    .iter()
                    .any(|p| p.value.to_ascii_lowercase().contains("esuyo_wait_for_seq")),
                sast::Expr::Value(v) => v
                    .value
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("esuyo_wait_for_seq"),
                _ => false,
            };
        }
        Ok(())
    });
    found
}

pub(crate) fn expr_children_read(expr: &sast::Expr) -> Vec<&sast::Expr> {
    let mut out: Vec<&sast::Expr> = Vec::new();
    collect_children_read(expr, &mut out);
    out
}

fn collect_children_read<'a>(expr: &'a sast::Expr, out: &mut Vec<&'a sast::Expr>) {
    match expr {
        sast::Expr::BinaryOp { left, right, .. } => {
            out.push(left);
            out.push(right);
        }
        sast::Expr::UnaryOp { expr: inner, .. } => out.push(inner),
        sast::Expr::Nested(inner) => out.push(inner),
        sast::Expr::IsNull(inner)
        | sast::Expr::IsNotNull(inner)
        | sast::Expr::IsTrue(inner)
        | sast::Expr::IsNotTrue(inner)
        | sast::Expr::IsFalse(inner)
        | sast::Expr::IsNotFalse(inner)
        | sast::Expr::IsUnknown(inner)
        | sast::Expr::IsNotUnknown(inner) => out.push(inner),
        sast::Expr::In {
            expr: inner,
            target,
            ..
        } => {
            out.push(inner);
            if let sast::InTarget::List(elems) = target {
                for e in elems {
                    out.push(e);
                }
            }
        }
        sast::Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            out.push(inner);
            out.push(low);
            out.push(high);
        }
        sast::Expr::Like {
            expr: inner,
            pattern,
            escape_char,
            ..
        }
        | sast::Expr::ILike {
            expr: inner,
            pattern,
            escape_char,
            ..
        } => {
            out.push(inner);
            out.push(pattern);
            if let Some(e) = escape_char {
                out.push(e);
            }
        }
        sast::Expr::AnyOp { left, right, .. } | sast::Expr::AllOp { left, right, .. } => {
            out.push(left);
            out.push(right);
        }
        sast::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                out.push(o);
            }
            for c in conditions {
                out.push(&c.condition);
                out.push(&c.result);
            }
            if let Some(e) = else_result {
                out.push(e);
            }
        }
        sast::Expr::Cast { expr: inner, .. }
        | sast::Expr::Extract { expr: inner, .. }
        | sast::Expr::Ceil { expr: inner, .. }
        | sast::Expr::Floor { expr: inner, .. }
        | sast::Expr::Collate { expr: inner, .. }
        | sast::Expr::AtTimeZone {
            timestamp: inner, ..
        } => {
            out.push(inner);
            if let sast::Expr::AtTimeZone { time_zone, .. } = expr {
                out.push(time_zone);
            }
        }
        sast::Expr::Function(func) => {
            if let sast::FunctionArguments::List(list) = &func.args {
                for a in &list.args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        out.push(e);
                    }
                }
            }
            if let Some(sast::WindowType::WindowSpec(spec)) = &func.over {
                for e in &spec.partition_by {
                    out.push(e);
                }
                for ob in &spec.order_by {
                    out.push(&ob.expr);
                }
            }
        }
        sast::Expr::Substring {
            expr: inner,
            substring_from,
            substring_for,
            ..
        } => {
            out.push(inner);
            if let Some(e) = substring_from {
                out.push(e);
            }
            if let Some(e) = substring_for {
                out.push(e);
            }
        }
        sast::Expr::Trim {
            trim_what,
            expr: inner,
            trim_characters,
            ..
        } => {
            if let Some(e) = trim_what {
                out.push(e);
            }
            out.push(inner);
            if let Some(list) = trim_characters {
                for e in list {
                    out.push(e);
                }
            }
        }
        sast::Expr::Position { expr: inner, r#in } => {
            out.push(inner);
            out.push(r#in);
        }
        sast::Expr::Array(arr) => {
            for e in &arr.elem {
                out.push(e);
            }
        }
        sast::Expr::Tuple(elems) => {
            for e in elems {
                out.push(e);
            }
        }
        sast::Expr::IsDistinctFrom(a, b) | sast::Expr::IsNotDistinctFrom(a, b) => {
            out.push(a);
            out.push(b);
        }
        sast::Expr::Lambda(l) => out.push(&l.body),
        sast::Expr::MemberOf(m) => {
            out.push(&m.value);
            out.push(&m.array);
        }
        sast::Expr::Overlay {
            expr: inner,
            overlay_what,
            overlay_from,
            overlay_for,
        } => {
            out.push(inner);
            out.push(overlay_what);
            out.push(overlay_from);
            if let Some(e) = overlay_for {
                out.push(e);
            }
        }
        sast::Expr::Exists { .. } | sast::Expr::Subquery(_) => {}
        _ => {}
    }
}

// Mutable walker (post-order), mirroring the read walker shapes.

pub(super) fn walk_statement_mut<F>(stmt: &mut sast::Statement, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    match stmt {
        sast::Statement::Query(q) => walk_query_mut(q, f),
        sast::Statement::Insert(ins) => {
            walk_insert_source_mut(ins, f)?;
            if let Some(ret) = &mut ins.returning {
                for item in ret.iter_mut() {
                    match item {
                        sast::SelectItem::ExprWithAlias { expr, .. } => walk_expr_mut(expr, f)?,
                        sast::SelectItem::UnnamedExpr(e) => walk_expr_mut(e, f)?,
                        _ => {}
                    }
                }
            }
            Ok(())
        }
        sast::Statement::Delete(del) => {
            // Mirror of walk_stmt_read's DELETE arm: substitute
            // $n params in the predicate (design §2.1).
            if let Some(sel_e) = &mut del.selection {
                walk_expr_mut(sel_e, f)?;
            }
            if let Some(ret) = &mut del.returning {
                for item in ret.iter_mut() {
                    match item {
                        sast::SelectItem::ExprWithAlias { expr, .. } => walk_expr_mut(expr, f)?,
                        sast::SelectItem::UnnamedExpr(e) => walk_expr_mut(e, f)?,
                        _ => {}
                    }
                }
            }
            Ok(())
        }
        sast::Statement::Update(upd) => {
            // Mirror of walk_stmt_read's UPDATE arm: substitute $n
            // params in SET values, predicate and RETURNING items.
            for assignment in &mut upd.assignments {
                walk_expr_mut(&mut assignment.value, f)?;
            }
            if let Some(sel_e) = &mut upd.selection {
                walk_expr_mut(sel_e, f)?;
            }
            if let Some(ret) = &mut upd.returning {
                for item in ret.iter_mut() {
                    match item {
                        sast::SelectItem::ExprWithAlias { expr, .. } => walk_expr_mut(expr, f)?,
                        sast::SelectItem::UnnamedExpr(e) => walk_expr_mut(e, f)?,
                        _ => {}
                    }
                }
            }
            Ok(())
        }
        sast::Statement::Explain { statement, .. } => walk_statement_mut(statement, f),
        _ => Ok(()),
    }
}

fn walk_insert_source_mut<F>(ins: &mut sast::Insert, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    match &mut ins.source {
        Some(q) => walk_query_mut(q, f),
        None => Ok(()),
    }
}

fn walk_query_mut<F>(q: &mut sast::Query, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    if let Some(with) = &mut q.with {
        for cte in with.cte_tables.iter_mut() {
            walk_query_mut(&mut cte.query, f)?;
        }
    }
    walk_set_expr_mut(&mut q.body, f)?;
    if let Some(order_by) = &mut q.order_by {
        if let sast::OrderByKind::Expressions(items) = &mut order_by.kind {
            for item in items.iter_mut() {
                walk_expr_mut(&mut item.expr, f)?;
            }
        }
    }
    if let Some(lc) = &mut q.limit_clause {
        walk_limit_mut(lc, f)?;
    }
    Ok(())
}

fn walk_limit_mut<F>(lc: &mut sast::LimitClause, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    match lc {
        sast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        } => {
            if let Some(e) = limit {
                walk_expr_mut(e, f)?;
            }
            if let Some(off) = offset {
                walk_expr_mut(&mut off.value, f)?;
            }
            for e in limit_by.iter_mut() {
                walk_expr_mut(e, f)?;
            }
            Ok(())
        }
        sast::LimitClause::OffsetCommaLimit { offset, limit } => {
            walk_expr_mut(offset, f)?;
            walk_expr_mut(limit, f)
        }
    }
}

fn walk_set_expr_mut<F>(body: &mut sast::SetExpr, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    match body {
        sast::SetExpr::Select(sel) => walk_select_mut(sel, f),
        sast::SetExpr::Query(q) => walk_query_mut(q, f),
        sast::SetExpr::SetOperation { left, right, .. } => {
            walk_set_expr_mut(left, f)?;
            walk_set_expr_mut(right, f)
        }
        sast::SetExpr::Values(values) => {
            for row in values.rows.iter_mut() {
                for e in row.content.iter_mut() {
                    walk_expr_mut(e, f)?;
                }
            }
            Ok(())
        }
        sast::SetExpr::Table(_) => Ok(()),
        sast::SetExpr::Insert(_)
        | sast::SetExpr::Update(_)
        | sast::SetExpr::Delete(_)
        | sast::SetExpr::Merge(_) => Ok(()),
    }
}

fn walk_select_mut<F>(sel: &mut sast::Select, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    for item in sel.projection.iter_mut() {
        match item {
            sast::SelectItem::UnnamedExpr(e) => walk_expr_mut(e, f)?,
            sast::SelectItem::ExprWithAlias { expr, .. } => walk_expr_mut(expr, f)?,
            _ => {}
        }
    }
    if let Some(sel_e) = &mut sel.selection {
        walk_expr_mut(sel_e, f)?;
    }
    for tfj in sel.from.iter_mut() {
        walk_table_with_joins_mut(tfj, f)?;
    }
    match &mut sel.group_by {
        sast::GroupByExpr::Expressions(exprs, _) => {
            for e in exprs.iter_mut() {
                walk_expr_mut(e, f)?;
            }
        }
        sast::GroupByExpr::All(_) => {}
    }
    if let Some(h) = &mut sel.having {
        walk_expr_mut(h, f)?;
    }
    if let Some(q) = &mut sel.qualify {
        walk_expr_mut(q, f)?;
    }
    Ok(())
}

fn walk_table_with_joins_mut<F>(tfj: &mut sast::TableWithJoins, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    walk_table_factor_mut(&mut tfj.relation, f)?;
    for join in tfj.joins.iter_mut() {
        walk_table_factor_mut(&mut join.relation, f)?;
        walk_join_operator_mut(&mut join.join_operator, f)?;
    }
    Ok(())
}

fn walk_join_operator_mut<F>(op: &mut sast::JoinOperator, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    use sast::JoinOperator as J;
    match op {
        J::Join(c)
        | J::Inner(c)
        | J::Left(c)
        | J::LeftOuter(c)
        | J::Right(c)
        | J::RightOuter(c)
        | J::FullOuter(c)
        | J::CrossJoin(c)
        | J::Semi(c)
        | J::LeftSemi(c)
        | J::RightSemi(c)
        | J::Anti(c)
        | J::LeftAnti(c)
        | J::RightAnti(c)
        | J::StraightJoin(c) => walk_join_constraint_mut(c, f),
        J::CrossApply | J::OuterApply | J::ArrayJoin | J::LeftArrayJoin | J::InnerArrayJoin => {
            Ok(())
        }
        J::AsOf {
            match_condition,
            constraint,
        } => {
            walk_expr_mut(match_condition, f)?;
            walk_join_constraint_mut(constraint, f)
        }
    }
}

fn walk_join_constraint_mut<F>(c: &mut sast::JoinConstraint, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    match c {
        sast::JoinConstraint::On(e) => walk_expr_mut(e, f),
        sast::JoinConstraint::Using(_) | sast::JoinConstraint::UsingAlias(_, _) => Ok(()),
        sast::JoinConstraint::Natural => Ok(()),
        sast::JoinConstraint::None => Ok(()),
    }
}

fn walk_table_factor_mut<F>(tf: &mut sast::TableFactor, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    match tf {
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => walk_table_with_joins_mut(table_with_joins, f),
        sast::TableFactor::Derived { subquery, .. } => walk_query_mut(subquery, f),
        sast::TableFactor::TableFunction { expr, .. } => walk_expr_mut(expr, f),
        sast::TableFactor::Function { args, .. } => {
            for a in args.iter_mut() {
                if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                    walk_expr_mut(e, f)?;
                }
            }
            Ok(())
        }
        // Table-valued function call form: `FROM generate_series(1, $1)`.
        sast::TableFactor::Table { args, .. } => {
            if let Some(targs) = args.as_mut() {
                for a in targs.args.iter_mut() {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        walk_expr_mut(e, f)?;
                    }
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn walk_expr_mut<F>(expr: &mut sast::Expr, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    // Iterative post-order traversal (Finding 8): the recursive form
    // overflowed the stack on long flat operator chains such as
    // `x = 1 AND x = 1 AND...`, because every level carried a large
    // debug frame for the full `Expr` match. Children are processed
    // before their parent, exactly as the recursive form did.
    //
    // SAFETY: every pointer in the stack points at a distinct `Expr`
    // node inside the tree rooted at `expr` (children are disjoint
    // subtrees, obtained from unique `&mut` field accesses in
    // `expr_child_ptrs_mut`). A node's pointer sits in an `Exit`
    // frame while its subtree is processed but is not dereferenced
    // until the subtree is done; by then no stack frame points into
    // that subtree. The `Exit` pointer is popped before `f` runs and
    // never used afterwards, so a callback that replaces the visited
    // node (dropping its already-visited children) cannot invalidate
    // any live stack pointer: remaining frames point at ancestors or
    // disjoint sibling subtrees.
    enum Frame {
        Enter(*mut sast::Expr),
        Exit(*mut sast::Expr),
    }
    let mut stack = vec![Frame::Enter(std::ptr::from_mut(expr))];
    while let Some(frame) = stack.pop() {
        match frame {
            Frame::Enter(ptr) => {
                let children = expr_child_ptrs_mut(unsafe { &mut *ptr });
                stack.push(Frame::Exit(ptr));
                for child in children.into_iter().rev() {
                    stack.push(Frame::Enter(child));
                }
            }
            Frame::Exit(ptr) => {
                f(unsafe { &mut *ptr })?;
            }
        }
    }
    Ok(())
}

/// Mutable child pointers of `expr`, in the same field order the old
/// recursive `collect_children_mut` visited them. Only `unsafe` use
/// is the caller's iterative stack (see `walk_expr_mut`).
fn expr_child_ptrs_mut(expr: &mut sast::Expr) -> Vec<*mut sast::Expr> {
    let mut out: Vec<*mut sast::Expr> = Vec::new();
    match expr {
        sast::Expr::BinaryOp { left, right, .. } => {
            out.push(std::ptr::from_mut(&mut **left));
            out.push(std::ptr::from_mut(&mut **right));
        }
        sast::Expr::UnaryOp { expr: inner, .. } => {
            out.push(std::ptr::from_mut(&mut **inner));
        }
        sast::Expr::Nested(inner) => {
            out.push(std::ptr::from_mut(&mut **inner));
        }
        sast::Expr::IsNull(inner)
        | sast::Expr::IsNotNull(inner)
        | sast::Expr::IsTrue(inner)
        | sast::Expr::IsNotTrue(inner)
        | sast::Expr::IsFalse(inner)
        | sast::Expr::IsNotFalse(inner)
        | sast::Expr::IsUnknown(inner)
        | sast::Expr::IsNotUnknown(inner) => {
            out.push(std::ptr::from_mut(&mut **inner));
        }
        sast::Expr::In {
            expr: inner,
            target,
            ..
        } => {
            out.push(std::ptr::from_mut(&mut **inner));
            if let sast::InTarget::List(elems) = target {
                for e in elems.iter_mut() {
                    out.push(std::ptr::from_mut(e));
                }
            }
        }
        sast::Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            out.push(std::ptr::from_mut(&mut **inner));
            out.push(std::ptr::from_mut(&mut **low));
            out.push(std::ptr::from_mut(&mut **high));
        }
        sast::Expr::Like {
            expr: inner,
            pattern,
            escape_char,
            ..
        }
        | sast::Expr::ILike {
            expr: inner,
            pattern,
            escape_char,
            ..
        } => {
            out.push(std::ptr::from_mut(&mut **inner));
            out.push(std::ptr::from_mut(&mut **pattern));
            if let Some(e) = escape_char {
                out.push(std::ptr::from_mut(&mut **e));
            }
        }
        sast::Expr::AnyOp { left, right, .. } | sast::Expr::AllOp { left, right, .. } => {
            out.push(std::ptr::from_mut(&mut **left));
            out.push(std::ptr::from_mut(&mut **right));
        }
        sast::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                out.push(std::ptr::from_mut(&mut **o));
            }
            for c in conditions.iter_mut() {
                out.push(std::ptr::from_mut(&mut c.condition));
                out.push(std::ptr::from_mut(&mut c.result));
            }
            if let Some(e) = else_result {
                out.push(std::ptr::from_mut(&mut **e));
            }
        }
        sast::Expr::Cast { expr: inner, .. }
        | sast::Expr::Extract { expr: inner, .. }
        | sast::Expr::Ceil { expr: inner, .. }
        | sast::Expr::Floor { expr: inner, .. }
        | sast::Expr::Collate { expr: inner, .. } => {
            out.push(std::ptr::from_mut(&mut **inner));
        }
        sast::Expr::AtTimeZone {
            timestamp: inner,
            time_zone,
        } => {
            out.push(std::ptr::from_mut(&mut **inner));
            out.push(std::ptr::from_mut(&mut **time_zone));
        }
        sast::Expr::Function(func) => {
            if let sast::FunctionArguments::List(list) = &mut func.args {
                for a in list.args.iter_mut() {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        out.push(std::ptr::from_mut(e));
                    }
                }
            }
            if let Some(sast::WindowType::WindowSpec(spec)) = &mut func.over {
                for e in spec.partition_by.iter_mut() {
                    out.push(std::ptr::from_mut(e));
                }
                for ob in spec.order_by.iter_mut() {
                    out.push(std::ptr::from_mut(&mut ob.expr));
                }
            }
        }
        sast::Expr::Substring {
            expr: inner,
            substring_from,
            substring_for,
            ..
        } => {
            out.push(std::ptr::from_mut(&mut **inner));
            if let Some(e) = substring_from {
                out.push(std::ptr::from_mut(&mut **e));
            }
            if let Some(e) = substring_for {
                out.push(std::ptr::from_mut(&mut **e));
            }
        }
        sast::Expr::Trim {
            trim_what,
            expr: inner,
            trim_characters,
            ..
        } => {
            if let Some(e) = trim_what {
                out.push(std::ptr::from_mut(&mut **e));
            }
            out.push(std::ptr::from_mut(&mut **inner));
            if let Some(list) = trim_characters {
                for e in list.iter_mut() {
                    out.push(std::ptr::from_mut(e));
                }
            }
        }
        sast::Expr::Position { expr: inner, r#in } => {
            out.push(std::ptr::from_mut(&mut **inner));
            out.push(std::ptr::from_mut(&mut **r#in));
        }
        sast::Expr::Array(arr) => {
            for e in arr.elem.iter_mut() {
                out.push(std::ptr::from_mut(e));
            }
        }
        sast::Expr::Tuple(elems) => {
            for e in elems.iter_mut() {
                out.push(std::ptr::from_mut(e));
            }
        }
        sast::Expr::IsDistinctFrom(a, b) | sast::Expr::IsNotDistinctFrom(a, b) => {
            out.push(std::ptr::from_mut(&mut **a));
            out.push(std::ptr::from_mut(&mut **b));
        }
        sast::Expr::CompoundFieldAccess { root, access_chain } => {
            out.push(std::ptr::from_mut(&mut **root));
            for acc in access_chain.iter_mut() {
                let inner: Option<&mut sast::Expr> = match acc {
                    sast::AccessExpr::Dot(e) => Some(e),
                    sast::AccessExpr::Subscript(sast::Subscript::Index { index }) => Some(index),
                    sast::AccessExpr::Subscript(sast::Subscript::Slice {
                        lower_bound,
                        stride,
                        ..
                    }) => {
                        let mut first: Option<&mut sast::Expr> = None;
                        if let Some(lb) = lower_bound {
                            first = Some(lb);
                        } else if let Some(st) = stride {
                            first = Some(st);
                        }
                        first
                    }
                };
                if let Some(inner) = inner {
                    out.push(std::ptr::from_mut(inner));
                }
            }
        }
        sast::Expr::Lambda(l) => {
            out.push(std::ptr::from_mut(&mut l.body));
        }
        sast::Expr::MemberOf(m) => {
            out.push(std::ptr::from_mut(&mut m.value));
            out.push(std::ptr::from_mut(&mut m.array));
        }
        sast::Expr::Overlay {
            expr: inner,
            overlay_what,
            overlay_from,
            overlay_for,
        } => {
            out.push(std::ptr::from_mut(&mut **inner));
            out.push(std::ptr::from_mut(&mut **overlay_what));
            out.push(std::ptr::from_mut(&mut **overlay_from));
            if let Some(e) = overlay_for {
                out.push(std::ptr::from_mut(&mut **e));
            }
        }
        _ => {}
    }
    out
}

// ---------------------------------------------------------------------------
// Virtual catalogs
// ---------------------------------------------------------------------------

/// Names of virtual tables (also the registered bare aliases).
const VIRTUAL_NAMES: &[&str] = &[
    "pg_namespace",
    "pg_class",
    "pg_attribute",
    "pg_type",
    "pg_database",
    "pg_roles",
    "pg_user",
    "pg_settings",
    "pg_proc",
    "pg_index",
    "pg_constraint",
    "pg_description",
    "pg_attrdef",
    "pg_am",
    "pg_tablespace",
    "pg_tables",
    "pg_extension",
    "pg_views",
    "pg_indexes",
    "pg_matviews",
    "pg_trigger",
    "pg_rewrite",
    "pg_policy",
    "pg_inherits",
    "pg_statistic_ext",
    "pg_publication",
    "pg_publication_rel",
    "tables",
    "columns",
    "schemata",
    // Appended after the information-schema aliases so existing
    // virtual oids (100000 + index) stay stable.
    "pg_operator",
    "pg_cast",
    "pg_language",
    "pg_collation",
    "pg_conversion",
    "pg_aggregate",
    "pg_ts_config",
    "pg_ts_dict",
    "pg_ts_parser",
    "pg_ts_template",
    "pg_foreign_data_wrapper",
    "pg_foreign_server",
    "pg_user_mapping",
    "pg_event_trigger",
    "pg_subscription",
    "pg_largeobject_metadata",
    "pg_foreign_table",
    "pg_db_role_setting",
    "pg_opclass",
    "pg_opfamily",
    // Follow-up #3: remaining describeOneTableDetails stages.
    "pg_statistic_ext_data",
    "pg_publication_namespace",
    "pg_depend",
    // Follow-up #4: system views psql references (empty stubs).
    "pg_shadow",
    "pg_group",
    "pg_policies",
    "pg_rules",
    "pg_user_mappings",
    // Phase 5a: replication status view (appended last; oid stable).
    "esuyo_replication",
    // Client-introspection views. The first six are populated from
    // engine metadata by `build_compat_views`; the rest are truthful
    // empty views where the engine has no corresponding concept.
    "table_constraints",
    "key_column_usage",
    "constraint_column_usage",
    "referential_constraints",
    "views",
    "pg_stat_activity",
    // Appended together so the oids of the names above stay stable.
    "sequences",
    "statistics",
    "routines",
    "parameters",
    "pg_stat_database",
    "pg_stat_user_tables",
    "pg_stat_statements",
    "pg_locks",
    "esuyo_table_info",
    // Internal: key-ordinal rows backing LATERAL unnest(indkey/conkey)
    // reflection queries (appended last so all other oids stay stable).
    "_key_columns",
    // information_schema privilege views (appended after _key_columns
    // so all earlier oids stay stable).
    "role_table_grants",
    "table_privileges",
    "role_column_grants",
    "column_privileges",
    // Secondary-index statistics (appended after `_key_columns` so
    // every oid above stays stable).
    "pg_stat_user_indexes",
    // pg_dump reads security labels from this view; we have none to emit
    // (appended last so every oid above stays stable).
    "pg_seclabels",
    // information_schema constraint/trigger views. The
    // CHECK-constraints view is populated on main (declared CHECK
    // constraints); appended last so every oid above stays stable.
    "check_constraints",
    "triggers",
    // Storage-tier placement (appended last; oid-stable).
    "pg_tier_partitions",
];

/// Information-schema relation names present in [`VIRTUAL_NAMES`].
pub(crate) fn is_information_schema_relation(name: &str) -> bool {
    matches!(
        name,
        "tables"
            | "columns"
            | "schemata"
            | "table_constraints"
            | "key_column_usage"
            | "constraint_column_usage"
            | "referential_constraints"
            | "views"
            | "sequences"
            | "statistics"
            | "routines"
            | "parameters"
            | "check_constraints"
            | "triggers"
    )
}

/// Whether a relation OID is visible for an unqualified lookup
/// (`pg_table_is_visible`): information_schema relations are not in
/// the default search_path.
pub(crate) fn relation_oid_is_visible(oid: i64) -> bool {
    let lo = 100_000i64;
    let hi = lo + VIRTUAL_NAMES.len() as i64;
    if (lo..hi).contains(&oid) {
        let idx = (oid - lo) as usize;
        if let Some(name) = VIRTUAL_NAMES.get(idx) {
            return !is_information_schema_relation(name);
        }
    }
    true
}

/// Whether `name` is a virtual catalog/view relation (legacy list or
/// any generated PG16 catalog).
pub(crate) fn is_virtual_name(name: &str) -> bool {
    VIRTUAL_NAMES.contains(&name) || CATALOG_NAMES.contains(&name)
}

/// Whether a statement's every FROM relation is a virtual catalog /
/// information_schema view or a table function (recursing through derived
/// tables, subqueries and CTEs). Metadata-only degradations in
/// `rewrite_expr` are gated on this so an ordinary user query keeps the
/// exact Unsupported error it produced before those rewrites existed.
/// A statement with no FROM relations is NOT catalog-only.
fn statement_is_catalog_only(stmt: &sast::Statement) -> bool {
    match stmt {
        sast::Statement::Query(q) => query_is_catalog_only(q),
        _ => false,
    }
}

fn query_is_catalog_only(q: &sast::Query) -> bool {
    if let Some(with) = &q.with {
        if !with
            .cte_tables
            .iter()
            .all(|c| query_is_catalog_only(&c.query))
        {
            return false;
        }
    }
    set_expr_is_catalog_only(&q.body)
}

fn set_expr_is_catalog_only(body: &sast::SetExpr) -> bool {
    match body {
        sast::SetExpr::Select(sel) => {
            !sel.from.is_empty() && sel.from.iter().all(twj_is_catalog_only)
        }
        sast::SetExpr::Query(q) => query_is_catalog_only(q),
        sast::SetExpr::SetOperation { left, right, .. } => {
            // A VALUES arm (psql `\d` ends `UNION ALL VALUES ('<oid>')`)
            // carries only literals; it neither qualifies nor
            // disqualifies the statement.
            set_expr_arm_is_catalog_only(left) && set_expr_arm_is_catalog_only(right)
        }
        _ => false,
    }
}

fn set_expr_arm_is_catalog_only(body: &sast::SetExpr) -> bool {
    matches!(body, sast::SetExpr::Values(_)) || set_expr_is_catalog_only(body)
}

fn twj_is_catalog_only(tfj: &sast::TableWithJoins) -> bool {
    tf_is_catalog_only(&tfj.relation) && tfj.joins.iter().all(|j| tf_is_catalog_only(&j.relation))
}

fn tf_is_catalog_only(tf: &sast::TableFactor) -> bool {
    match tf {
        // `args: Some(..)` is a table function written in table
        // position (`generate_series(1, 2) pos(n)` parses as Table
        // with args, not TableFunction).
        sast::TableFactor::Table { name, args, .. } => {
            args.is_some() || is_virtual_name(&object_name_last_lower(name))
        }
        sast::TableFactor::TableFunction { .. }
        | sast::TableFactor::Function { .. }
        | sast::TableFactor::UNNEST { .. } => true,
        sast::TableFactor::Derived { subquery, .. } => query_is_catalog_only(subquery),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => twj_is_catalog_only(table_with_joins),
        _ => false,
    }
}

/// `query_is_catalog_only`, plus subqueries with no FROM relations at
/// all (`ARRAY(SELECT 1)`, `ARRAY(SELECT 'x' WHERE...)`) count as
/// catalog-only: they name no relation, so erasing them cannot hide
/// a user-table read (nested expression subqueries naming user
/// tables are caught separately by the caller's text scan).
fn query_is_catalog_only_or_no_from(q: &sast::Query) -> bool {
    if query_is_catalog_only(q) {
        return true;
    }
    if let Some(with) = &q.with {
        if !with
            .cte_tables
            .iter()
            .all(|c| query_is_catalog_only_or_no_from(&c.query))
        {
            return false;
        }
    }
    set_expr_is_catalog_only_or_no_from(&q.body)
}

fn set_expr_is_catalog_only_or_no_from(body: &sast::SetExpr) -> bool {
    match body {
        sast::SetExpr::Select(sel) => {
            sel.from.is_empty() || sel.from.iter().all(twj_is_catalog_only)
        }
        sast::SetExpr::Values(_) => true,
        sast::SetExpr::Query(q) => query_is_catalog_only_or_no_from(q),
        sast::SetExpr::SetOperation { left, right, .. } => {
            set_expr_is_catalog_only_or_no_from(left) && set_expr_is_catalog_only_or_no_from(right)
        }
        _ => false,
    }
}

/// Names (lowercased) of CTEs defined anywhere in the statement whose
/// bodies reach a user table — directly or transitively through other
/// CTEs. Only structural WITH clauses are collected (see
/// collect_cte_defs_query for why expressions are not walked). Recursive
/// CTEs reference themselves in FROM, so they never qualify as
/// catalog-only and are always tainted (conservative). Used by the
/// ARRAY-subquery gate (R8-2) so a subquery over (or shadowing a
/// virtual name with) a tainted CTE is never erased to NULL.
fn tainted_cte_names(
    engine: &crate::Engine,
    stmt: &sast::Statement,
) -> std::collections::HashSet<String> {
    let mut defs: Vec<(String, sast::Query)> = Vec::new();
    match stmt {
        sast::Statement::Query(q) => collect_cte_defs_query(q, &mut defs),
        sast::Statement::Insert(ins) => {
            if let Some(src) = &ins.source {
                collect_cte_defs_query(src, &mut defs);
            }
        }
        _ => {}
    }
    let mut tainted: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (name, body) in &defs {
        let text_user_table = super::roles::extract_from_tables(&body.to_string())
            .iter()
            .any(|t| {
                !is_virtual_name(&t.to_ascii_lowercase())
                    && (engine.table_exists(t) || engine.view_exists(t))
            });
        if text_user_table || !query_is_catalog_only_or_no_from(body) {
            tainted.insert(name.clone());
        }
    }
    // Transitive: a CTE over a tainted CTE is tainted.
    loop {
        let mut changed = false;
        for (name, body) in &defs {
            if tainted.contains(name) {
                continue;
            }
            if super::roles::extract_from_tables(&body.to_string())
                .iter()
                .any(|t| tainted.contains(&t.to_ascii_lowercase()))
            {
                tainted.insert(name.clone());
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    tainted
}

fn collect_cte_defs_query(q: &sast::Query, out: &mut Vec<(String, sast::Query)>) {
    if let Some(with) = &q.with {
        for cte in &with.cte_tables {
            let name = cte
                .alias
                .name
                .to_string()
                .to_ascii_lowercase()
                .trim_matches('"')
                .to_string();
            out.push((name, (*cte.query).clone()));
            collect_cte_defs_query(&cte.query, out);
        }
    }
    collect_cte_defs_set_expr(&q.body, out);
    // R9 speed fix: deliberately NO walk over this query's
    // expressions. The R8 version called walk_query_read over every
    // expression of every statement just to find WITH clauses inside
    // expression subqueries — a second full AST walk per statement
    // (measured +31.6% on multi-row INSERT... VALUES, scaling with
    // the number of value expressions). CTEs defined inside an
    // expression subquery cannot be referenced from outside it, and
    // inside it the ARRAY gate's own checks apply: the subquery-local
    // AST check (query_is_catalog_only_or_no_from recurses into the
    // subquery's own WITH bodies) plus the gate's text scan over the
    // subquery. Taint is therefore collected only from structural
    // WITH clauses (query/CTE bodies, set-operation arms, FROM
    // derived tables), which is exactly the set of CTE names an
    // ARRAY subquery in this statement can reference by name. For
    // statements without WITH (plain INSERT... VALUES, simple
    // SELECT/UPDATE/DELETE) this costs one structural pass over the
    // FROM tree and collects nothing — no expression visits at all.
}

fn collect_cte_defs_set_expr(body: &sast::SetExpr, out: &mut Vec<(String, sast::Query)>) {
    match body {
        sast::SetExpr::Select(sel) => {
            for tfj in &sel.from {
                collect_cte_defs_twj(tfj, out);
            }
        }
        sast::SetExpr::Query(q) => collect_cte_defs_query(q, out),
        sast::SetExpr::SetOperation { left, right, .. } => {
            collect_cte_defs_set_expr(left, out);
            collect_cte_defs_set_expr(right, out);
        }
        _ => {}
    }
}

fn collect_cte_defs_twj(tfj: &sast::TableWithJoins, out: &mut Vec<(String, sast::Query)>) {
    collect_cte_defs_tf(&tfj.relation, out);
    for j in &tfj.joins {
        collect_cte_defs_tf(&j.relation, out);
    }
}

fn collect_cte_defs_tf(tf: &sast::TableFactor, out: &mut Vec<(String, sast::Query)>) {
    match tf {
        sast::TableFactor::Derived { subquery, .. } => collect_cte_defs_query(subquery, out),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => collect_cte_defs_twj(table_with_joins, out),
        _ => {}
    }
}

/// All virtual relation names: the legacy list first (preserving the
/// historical `100000 + index` oids), then generated PG16 catalogs not
/// already listed.
fn all_virtual_names() -> Vec<&'static str> {
    let mut out: Vec<&'static str> = VIRTUAL_NAMES.to_vec();
    for name in CATALOG_NAMES {
        if !out.contains(name) {
            out.push(name);
        }
    }
    out
}

/// Engine column schema for a PG16 catalog, generated from the
/// upstream headers (`super::pg_catalog_schema`), plus any legacy
/// extra columns in [`catalog_extra_columns`].
fn generated_catalog_schema(name: &str) -> Option<Vec<ColumnDef>> {
    let cols = CATALOG_COLUMNS.iter().find(|(t, _)| *t == name)?.1;
    let mut out: Vec<ColumnDef> = cols
        .iter()
        .map(|(n, ty)| {
            col(
                n,
                match *ty {
                    "Bool" => ColumnType::Bool,
                    "Long" => ColumnType::Long,
                    "Float" => ColumnType::Float,
                    "Timestamp" => ColumnType::Timestamp,
                    _ => ColumnType::Symbol,
                },
            )
        })
        .collect();
    for (n, ty) in catalog_extra_columns(name) {
        if !out.iter().any(|c| c.name == n) {
            out.push(col(n, ty));
        }
    }
    // `pg_index.indkey` is int2vector in PG: carry the
    // declared-symbol typmod so planning/`pg_typeof(indkey)` see it.
    if name == "pg_index" {
        for c in out.iter_mut() {
            if c.name == "indkey" {
                c.typmod = crate::types::SYMBOL_INT2VECTOR_TYPMOD;
            }
        }
    }
    Some(out)
}

/// Legacy columns retained on top of the generated PG16 header schema
/// (appended at the end, matched by name when rows are reordered).
/// Add entries here when a query needs a column the PG16.16 header
/// does not have.
fn catalog_extra_columns(name: &str) -> Vec<(&'static str, ColumnType)> {
    match name {
        // `pronargtypes` was removed from the PG16 pg_proc header
        // but psql `\df` (and older clients) still select it
        // (review N14); the hand-written virtual pg_proc schema
        // already carries it, so planning must agree.
        "pg_proc" => vec![("pronargtypes", ColumnType::Symbol)],
        _ => Vec::new(),
    }
}

/// Re-express rows built against `old` schema under `new` schema
/// (matched by column name; columns absent from `old` get the type's
/// BKI-style zero default — bool columns reject NULL in a virtual
/// table, so `false`/`0`/`0.0` stand in, text/timestamp stay NULL).
fn reorder_rows(
    old: &[ColumnDef],
    rows: Vec<Vec<Value>>,
    new_schema: &[ColumnDef],
) -> Vec<Vec<Value>> {
    rows.into_iter()
        .map(|row| {
            new_schema
                .iter()
                .map(|c| match old.iter().position(|o| o.name == c.name) {
                    Some(i) => row.get(i).cloned().unwrap_or(Value::Null),
                    None => match c.ty {
                        ColumnType::Bool => Value::Bool(false),
                        ColumnType::Short | ColumnType::Int | ColumnType::Long => Value::Long(0),
                        ColumnType::Real | ColumnType::Float => Value::Float(0.0),
                        ColumnType::Numeric
                        | ColumnType::Symbol
                        | ColumnType::Timestamp
                        | ColumnType::Uuid => Value::Null,
                    },
                })
                .collect()
        })
        .collect()
}

fn col(name: &str, ty: ColumnType) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default: None,
        typmod: -1,
    }
}

fn col_t(name: &str, ty: ColumnType, typmod: i32) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default: None,
        typmod,
    }
}

/// Real PostgreSQL 18 `pg_type.typinput`/`typoutput` OIDs per type OID
/// clients such as asyncpg/pgjdbc compare these
/// against `'boolin'::regproc`-style literals and resolve the function
/// names, so synthetic values break the comparison. Verified against a
/// PG 18.7 oracle (`SELECT typinput::regproc::text, typinput, typoutput
/// FROM pg_type`). Array types share `array_in`/`array_out` (750/751).
const PG_TYPE_IO: &[(i64, i64, i64)] = &[
    (16, 1242, 1243),   // bool
    (17, 1244, 31),     // bytea
    (18, 1245, 33),     // "char"
    (19, 34, 35),       // name
    (20, 460, 461),     // int8
    (21, 38, 39),       // int2
    (22, 40, 41),       // int2vector
    (23, 42, 43),       // int4
    (25, 46, 47),       // text
    (26, 1798, 1799),   // oid
    (30, 54, 55),       // oidvector
    (114, 321, 322),    // json
    (700, 200, 201),    // float4
    (701, 214, 215),    // float8
    (869, 910, 911),    // inet
    (1042, 1044, 1045), // bpchar
    (1043, 1046, 1047), // varchar
    (1082, 1084, 1085), // date
    (1083, 1143, 1144), // time
    (1114, 1312, 1313), // timestamp
    (1184, 1150, 1151), // timestamptz
    (1186, 1160, 1161), // interval
    (1266, 1350, 1351), // timetz
    (1700, 1701, 1702), // numeric
    (2950, 2952, 2953), // uuid
    (3802, 3806, 3804), // jsonb
    (705, 109, 110),    // unknown (unknownin/unknownout)
];

fn pg_type_io_oids(type_oid: i64) -> (i64, i64) {
    const ARRAY_OIDS: &[i64] = &[
        199, 1000, 1001, 1002, 1003, 1005, 1006, 1007, 1009, 1013, 1014, 1015, 1016, 1021, 1022,
        1028, 1041, 1115, 1182, 1183, 1185, 1187, 1231, 1270, 2210, 2951, 3807,
    ];
    if ARRAY_OIDS.contains(&type_oid) {
        return (750, 751); // array_in / array_out
    }
    PG_TYPE_IO
        .iter()
        .find(|(oid, _, _)| *oid == type_oid)
        .map(|(_, tin, tout)| (*tin, *tout))
        .unwrap_or((1_000_000 + type_oid * 2, 1_000_001 + type_oid * 2))
}

/// Resolve a builtin input/output function name to its real PostgreSQL
/// OID for `'name'::regproc` literals.
fn pg_regproc_oid(name: &str) -> Option<i64> {
    let n = name.trim().trim_matches('"').to_ascii_lowercase();
    let tail = n.rsplit('.').next().unwrap_or(&n);
    Some(match tail {
        "array_in" => 750,
        "array_out" => 751,
        "boolin" => 1242,
        "boolout" => 1243,
        "byteain" => 1244,
        "byteaout" => 31,
        "charin" => 1245,
        "charout" => 33,
        "namein" => 34,
        "nameout" => 35,
        "int2in" => 38,
        "int2out" => 39,
        "int2vectorin" => 40,
        "int2vectorout" => 41,
        "int4in" => 42,
        "int4out" => 43,
        "textin" => 46,
        "textout" => 47,
        "oidvectorin" => 54,
        "oidvectorout" => 55,
        "float4in" => 200,
        "float4out" => 201,
        "float8in" => 214,
        "float8out" => 215,
        "json_in" => 321,
        "json_out" => 322,
        "int8in" => 460,
        "int8out" => 461,
        "inet_in" => 910,
        "inet_out" => 911,
        "bpcharin" => 1044,
        "bpcharout" => 1045,
        "varcharin" => 1046,
        "varcharout" => 1047,
        "date_in" => 1084,
        "date_out" => 1085,
        "time_in" => 1143,
        "time_out" => 1144,
        "timestamptz_in" => 1150,
        "timestamptz_out" => 1151,
        "interval_in" => 1160,
        "interval_out" => 1161,
        "timetz_in" => 1350,
        "timetz_out" => 1351,
        "numeric_in" => 1701,
        "numeric_out" => 1702,
        "oidin" => 1798,
        "oidout" => 1799,
        "uuid_in" => 2952,
        "uuid_out" => 2953,
        "unknownin" => 109,
        "unknownout" => 110,
        "jsonb_in" => 3806,
        "jsonb_out" => 3804,
        _ => return None,
    })
}

fn txt(s: &str) -> Value {
    Value::Text(s.to_string())
}

/// Session-derived strings (notably `pg_stat_activity.query`) can contain
/// newlines — psql's meta-command SQL is multi-line. Flatten line breaks
/// to spaces for catalog display: the statement text stays visible to
/// clients, just whitespace-normalised. (Stored text columns have been
/// able to hold newlines since disk format v5; this normalisation is a
/// display choice for the catalog view, kept stable for clients.)
fn session_txt(s: &str) -> Value {
    if s.contains('\n') || s.contains('\r') {
        txt(&s.replace(['\n', '\r'], " "))
    } else {
        txt(s)
    }
}

fn lng(v: i64) -> Value {
    Value::Long(v)
}

fn boolean(v: bool) -> Value {
    Value::Bool(v)
}

fn nul() -> Value {
    Value::Null
}

/// SQL literal rendering of a column default for
/// `pg_attribute.attmissingval` / `information_schema.columns
///.column_default` (design §4.9): booleans bare, numbers bare
/// (float specials quoted, as PG renders them), symbols and
/// timestamps single-quoted (embedded quotes doubled).
fn render_column_default(default: &ColumnDefault) -> String {
    match default {
        ColumnDefault::Bool(b) => {
            if *b {
                "true".to_string()
            } else {
                "false".to_string()
            }
        }
        ColumnDefault::Short(n) => n.to_string(),
        ColumnDefault::Int(n) => n.to_string(),
        ColumnDefault::Long(n) => n.to_string(),
        ColumnDefault::Real(f) => {
            let s = format_float(*f as f64);
            if s == "Infinity" || s == "-Infinity" || s == "NaN" {
                format!("'{s}'")
            } else {
                s
            }
        }
        ColumnDefault::Float(f) => {
            let s = format_float(*f);
            if s == "Infinity" || s == "-Infinity" || s == "NaN" {
                format!("'{s}'")
            } else {
                s
            }
        }
        ColumnDefault::Numeric(d) => {
            let s = d.to_display_string();
            if s == "Infinity" || s == "-Infinity" || s == "NaN" {
                format!("'{s}'")
            } else {
                s
            }
        }
        ColumnDefault::Symbol(s) => format!("'{}'", s.replace('\'', "''")),
        ColumnDefault::Timestamp(ns) => format!("'{}'", format_timestamp_ns(*ns)),
        ColumnDefault::Uuid(u) => format!("'{}'::uuid", u),
        ColumnDefault::NextVal(id) => format!("nextval('sequence_{id}')"),
    }
}

fn flt(v: f64) -> Value {
    Value::Float(v)
}

fn pg_type_oid(col: &crate::ColumnDef) -> i64 {
    let (oid, _) = col.pg_type_typmod();
    i64::from(oid)
}

fn pg_type_name(col: &crate::ColumnDef) -> String {
    match col.pg_type_typmod().0 {
        16 => "bool".into(),
        21 => "int2".into(),
        23 => "int4".into(),
        20 => "int8".into(),
        700 => "float4".into(),
        701 => "float8".into(),
        1043 => "varchar".into(),
        1042 => "bpchar".into(),
        25 => "text".into(),
        1114 => "timestamp".into(),
        1082 => "date".into(),
        1083 => "time".into(),
        1184 => "timestamptz".into(),
        1700 => "numeric".into(),
        2950 => "uuid".into(),
        114 => "json".into(),
        3802 => "jsonb".into(),
        19 => "name".into(),
        22 => "int2vector".into(),
        30 => "oidvector".into(),
        other => format!("_oid_{other}"),
    }
}

fn pg_data_type(col: &crate::ColumnDef) -> String {
    // PostgreSQL `information_schema.columns.data_type` is
    // `format_type(atttypid, NULL)`: the undecorated base name, with any
    // typmod carried by the separate precision/length columns (PG16
    // fixture `information_schema.sql`; PG18.7 oracle agrees). Rendering
    // `numeric(786434)`: the raw typmod-minus-4 of
    // `numeric(12,2)` leaked into data_type.
    let (oid, _tm) = col.pg_type_typmod();
    match oid {
        16 => "boolean".into(),
        21 => "smallint".into(),
        23 => "integer".into(),
        20 => "bigint".into(),
        700 => "real".into(),
        701 => "double precision".into(),
        1043 => "character varying".into(),
        1042 => "character".into(),
        25 => "text".into(),
        1114 => "timestamp without time zone".into(),
        1082 => "date".into(),
        1083 => "time without time zone".into(),
        1184 => "timestamp with time zone".into(),
        1700 => "numeric".into(),
        2950 => "uuid".into(),
        114 => "json".into(),
        3802 => "jsonb".into(),
        19 => "name".into(),
        22 => "int2vector".into(),
        30 => "oidvector".into(),
        other => format!(
            "{}{}",
            crate::types::pg_array_elem_name(other)
                .map(|e| format!("{e}[]"))
                .unwrap_or_else(|| format!("_oid_{other}")),
            ""
        ),
    }
}

/// PostgreSQL `information_schema` numeric precision/scale decode for a
/// NUMERIC column typmod (PG16 fixture `_pg_numeric_precision` /
/// `_pg_numeric_scale`): `(precision, scale) = (((tm-4) >> 16) & 0xFFFF,
/// (tm-4) & 0xFFFF)`, both NULL when the typmod is the unconstrained -1.
/// The raw scale field is returned uninterpreted, exactly as PG's view
/// does (a negative declared scale reads back as its stored bit pattern,
/// e.g. 2046 for `numeric(10,-2)` on PG18.7).
fn numeric_precision_scale(col: &crate::ColumnDef) -> Option<(i64, i64)> {
    let tm = col.pg_type_typmod().1;
    if tm < 0 {
        return None;
    }
    let v = tm - 4;
    Some((((v >> 16) & 0xFFFF) as i64, (v & 0xFFFF) as i64))
}

fn typlen(col: &crate::ColumnDef) -> i64 {
    let (oid, _) = col.pg_type_typmod();
    match oid {
        16 => 1,
        21 => 2,
        23 | 700 | 26 | 4 => 4,
        20 | 701 | 1114 | 1184 | 1083 | 8 => 8,
        1082 => 4,
        19 => 64,
        2950 => 16,
        _ => -1,
    }
}

struct UserInfo {
    name: String,
    oid: i64,
    schema: Vec<ColumnDef>,
    row_count: usize,
    /// Catalog entry is a materialized view's storage table
    /// (pg_class relkind 'm', pg_matviews row).
    is_matview: bool,
    /// pg_class.relispopulated: false for a WITH NO DATA materialized
    /// view, true for every other relation kind.
    populated: bool,
}

fn gather_users(engine: &crate::Engine, with_stats: bool) -> Vec<UserInfo> {
    let snapshot: Vec<(String, std::sync::Arc<TableHandle>)> = {
        let catalog = match engine.catalog().read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        catalog
            .iter()
            .filter(|(k, _)| {
                !is_virtual_name(k.as_str()) && !super::matview::is_matview_staging(k.as_str())
            })
            .map(|(k, v)| (k.clone(), std::sync::Arc::clone(v)))
            .collect()
    };
    let oid_map = assign_user_oids(&snapshot.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>());
    snapshot
        .into_iter()
        .map(|(key, handle)| {
            // Materialized views: the catalog key is the logical
            // name while the handle still carries the staging
            // physical name — catalogs must show the logical name.
            // `def.name` preserves quoted/mixed-case spelling.
            let mv_def = engine.matview_def(&key);
            let is_matview = mv_def.is_some();
            let name = match &mv_def {
                Some(def) => def.name.clone(),
                None => handle.name().to_string(),
            };
            UserInfo {
                // `n_live_tup` is a logical estimate: undo the correction from
                // rolled-back non-tx DML while the physical row
                // count reflects those applied statements.
                // `with_stats=false` (parameter-type inference on the
                // per-Parse hot path) skips `row_count_total`, which on
                // disk tables opens a snapshot per date partition —
                // milliseconds of file I/O per parameterized statement.
                // Inference only needs names/schemas; the catalog
                // builder keeps real counts.
                row_count: {
                    if with_stats {
                        let adj = handle.table_stats().live_adjust();
                        let live = handle.row_count_total() as i64 + adj;
                        live.max(0) as usize
                    } else {
                        0
                    }
                },
                schema: handle.schema().to_vec(),
                // The catalog key is lowercased; the handle keeps the exact
                // spelling (quoted mixed-case identifiers retain their case).
                oid: oid_map
                    .get(&name.to_ascii_lowercase())
                    .copied()
                    .unwrap_or(0),
                name,
                is_matview,
                populated: mv_def.as_ref().is_none_or(|def| def.populated),
            }
        })
        .collect()
}

/// Primary oid candidate for a user view (`relkind='v'`): published
/// OIDs come from `assign_class_oids` over this candidate (see
/// `build_virtual_defs`). Range disjoint from user tables
/// (20k–100k), virtual catalogs (100k/200k), sequences (300k) and
/// backing indexes (500k).
fn view_oid(name: &str) -> i64 {
    let mut h: u64 = 1469598103934665603;
    for b in name.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(1099511628211);
    }
    700_000 + (h % 100_000) as i64
}

/// PostgreSQL's built-in relation OIDs for the catalogs we model. pg_dump
/// keys its dumpable-object hash by these constants (`NamespaceRelationId`,
/// `RelationRelationId`, ...), so `tableoid` results for catalog queries must
/// use them rather than the engine's internal 100000+ virtual OIDs.
fn pg_relation_oid(name: &str) -> Option<i64> {
    let oid = match name {
        "pg_default_acl" => 826,
        "pg_tablespace" => 1213,
        "pg_shdepend" => 1214,
        "pg_type" => 1247,
        "pg_attribute" => 1249,
        "pg_proc" => 1255,
        "pg_class" => 1259,
        "pg_authid" => 1260,
        "pg_auth_members" => 1261,
        "pg_database" => 1262,
        "pg_foreign_server" => 1417,
        "pg_user_mapping" => 1418,
        "pg_sequence" => 2224,
        "pg_foreign_data_wrapper" => 2328,
        "pg_shdescription" => 2396,
        "pg_aggregate" => 2600,
        "pg_am" => 2601,
        "pg_amop" => 2602,
        "pg_amproc" => 2603,
        "pg_attrdef" => 2604,
        "pg_cast" => 2605,
        "pg_constraint" => 2606,
        "pg_conversion" => 2607,
        "pg_depend" => 2608,
        "pg_description" => 2609,
        "pg_index" => 2610,
        "pg_inherits" => 2611,
        "pg_language" => 2612,
        "pg_largeobject" => 2613,
        "pg_namespace" => 2615,
        "pg_opclass" => 2616,
        "pg_operator" => 2617,
        "pg_rewrite" => 2618,
        "pg_statistic" => 2619,
        "pg_trigger" => 2620,
        "pg_opfamily" => 2753,
        "pg_db_role_setting" => 2964,
        "pg_largeobject_metadata" => 2995,
        "pg_extension" => 3079,
        "pg_foreign_table" => 3118,
        "pg_policy" => 3256,
        "pg_partitioned_table" => 3350,
        "pg_statistic_ext" => 3381,
        "pg_init_privs" => 3394,
        "pg_statistic_ext_data" => 3429,
        "pg_collation" => 3456,
        "pg_event_trigger" => 3466,
        "pg_enum" => 3501,
        "pg_range" => 3541,
        "pg_transform" => 3576,
        "pg_shseclabel" => 3592,
        "pg_seclabel" => 3596,
        "pg_ts_dict" => 3600,
        "pg_ts_parser" => 3601,
        "pg_ts_config" => 3602,
        "pg_ts_config_map" => 3603,
        "pg_ts_template" => 3764,
        "pg_replication_origin" => 6000,
        "pg_subscription" => 6100,
        "pg_subscription_rel" => 6102,
        "pg_publication" => 6104,
        "pg_publication_rel" => 6106,
        "pg_publication_namespace" => 6237,
        "pg_parameter_acl" => 6243,
        "pg_roles" => 12000,
        "pg_shadow" => 12005,
        "pg_group" => 12010,
        "pg_user" => 12014,
        "pg_policies" => 12018,
        "pg_rules" => 12023,
        "pg_views" => 12028,
        "pg_tables" => 12033,
        "pg_matviews" => 12038,
        "pg_indexes" => 12043,
        "pg_sequences" => 12048,
        "pg_stats" => 12053,
        "pg_stats_ext" => 12058,
        "pg_stats_ext_exprs" => 12063,
        "pg_publication_tables" => 12068,
        "pg_locks" => 12073,
        "pg_cursors" => 12077,
        "pg_settings" => 12104,
        "pg_stat_activity" => 12226,
        _ => return None,
    };
    Some(oid)
}

fn virtual_oid(name: &str) -> i64 {
    if let Some(pos) = VIRTUAL_NAMES.iter().position(|v| *v == name) {
        return 100_000 + pos as i64;
    }
    CATALOG_NAMES
        .iter()
        .position(|v| *v == name)
        .map_or(0, |p| 200_000 + p as i64)
}

/// Real PostgreSQL catalog OID for `tableoid` purposes. pg_dump
/// keys catalog objects by (tableoid, oid) and looks namespaces
/// up under PG_NAMESPACE's oid (2615); our synthetic 100000-range
/// virtual oids make every such lookup miss ("schema with OID
/// 2200 does not exist"). Values oracle-verified against PG 18.7.
fn real_catalog_oid(name: &str) -> Option<i64> {
    Some(match name {
        "pg_default_acl" => 826,
        "pg_tablespace" => 1213,
        "pg_shdepend" => 1214,
        "pg_type" => 1247,
        "pg_attribute" => 1249,
        "pg_proc" => 1255,
        "pg_class" => 1259,
        "pg_authid" | "pg_roles" => 1260,
        "pg_database" => 1262,
        "pg_foreign_server" => 1417,
        "pg_user_mapping" => 1418,
        "pg_sequence" => 2224,
        "pg_foreign_data_wrapper" => 2328,
        "pg_aggregate" => 2600,
        "pg_am" => 2601,
        "pg_cast" => 2605,
        "pg_constraint" => 2606,
        "pg_conversion" => 2607,
        "pg_depend" => 2608,
        "pg_description" => 2609,
        "pg_index" => 2610,
        "pg_language" => 2612,
        "pg_namespace" => 2615,
        "pg_opclass" => 2616,
        "pg_operator" => 2617,
        "pg_rewrite" => 2618,
        "pg_statistic" => 2619,
        "pg_trigger" => 2620,
        "pg_db_role_setting" => 2964,
        "pg_largeobject_metadata" => 2995,
        "pg_extension" => 3079,
        "pg_foreign_table" => 3118,
        "pg_policy" => 3256,
        "pg_partitioned_table" => 3350,
        "pg_statistic_ext" => 3381,
        "pg_statistic_ext_data" => 3429,
        "pg_collation" => 3456,
        "pg_event_trigger" => 3466,
        "pg_enum" => 3501,
        "pg_seclabel" => 3596,
        "pg_ts_dict" => 3600,
        "pg_ts_parser" => 3601,
        "pg_ts_config" => 3602,
        "pg_ts_template" => 3764,
        "pg_replication_origin" => 6000,
        "pg_subscription" => 6100,
        "pg_publication" => 6104,
        _ => return None,
    })
}

/// Refresh virtual catalog tables when `sql` likely references them.
/// Cheap no-op otherwise (substring scan of the SQL text). On a
/// refresh, returns the merged snapshot (database ids + detached
/// catalog overlay) the executing query must resolve symbols
/// against; `Ok(None)` = no catalog involved, use a fresh database
/// snapshot.
pub(crate) fn maybe_refresh(
    engine: &crate::Engine,
    sql: &str,
) -> Result<Option<std::sync::Arc<SymSnapshot>>> {
    let lower = sql.to_ascii_lowercase();
    let needs = lower.contains("pg_")
        || lower.contains("information_schema")
        || lower.contains("pgcatalog")
        || lower.contains("esuyo_replication")
        || sql_mentions_bare_catalog(&lower);
    if !needs {
        return Ok(None);
    }
    refresh(engine).map(Some)
}

fn sql_mentions_bare_catalog(lower: &str) -> bool {
    // `tables` / `columns` / `schemata` as bare relations are common in
    // information_schema queries written without the schema qualifier.
    // A cheap word-boundary-ish scan avoids refreshing on every query
    // that merely contains those substrings inside longer identifiers
    // is not attempted; refreshing is idempotent anyway.
    [
        "from tables",
        "from columns",
        "from schemata",
        "join tables",
        "join columns",
        "from sequences",
        "from table_constraints",
        "from key_column_usage",
        "from pg_stat_activity",
        "from pg_stat_user_tables",
        "from pg_stat_database",
        "from pg_stat_statements",
        "from pg_locks",
        "from esuyo_table_info",
    ]
    .iter()
    .any(|p| lower.contains(p))
}

fn refresh(engine: &crate::Engine) -> Result<std::sync::Arc<SymSnapshot>> {
    let users = gather_users(engine, true);
    let user_names: HashSet<String> = users.iter().map(|u| u.name.clone()).collect();
    let defs = build_virtual_defs(engine, &users);
    // Catalog strings intern into a DETACHED overlay arena, never
    // into the engine's real dictionary (logged-seal problem 1):
    // query-driven interning used to append catalog strings (type
    // names like `name`, column names like `relname`) to this node's
    // dictionary only, so later DATA symbols got different ids here
    // than on other nodes — changing the sealed row order BY symbol
    // id and fencing replicated DELETEs. Strings already in the
    // database dictionary keep their database id; the rest live in
    // the overlay and surface in the returned merged snapshot at
    // `base_len + overlay_idx`, which is the ONLY snapshot this
    // query may resolve/render symbols through.
    let base = engine.symbol_snapshot();
    let base_len = base.base_len();
    let base_shared = base.shared_arena();
    let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::new());
    let overlay_for_intern = std::sync::Arc::clone(&overlay);
    let intern = |s: &str| -> Result<u32> {
        if let Some(idx) = base_shared.resolve_within(s, base_len) {
            return Ok(idx);
        }
        let rel = overlay_for_intern.intern(s)?;
        u32::try_from(base_len)
            .ok()
            .and_then(|base| base.checked_add(rel))
            .ok_or_else(|| {
                Error::InvalidSymbol("symbol dictionary exceeds u32 indexes".to_string())
            })
    };
    let mut handles: Vec<(String, std::sync::Arc<TableHandle>)> = Vec::new();
    for (name, schema, rows) in defs {
        if user_names.contains(&name) {
            continue; // a user table with this name wins
        }
        let handle = TableHandle::virtual_mem(name.clone(), schema, rows, intern)?;
        handles.push((name, handle));
    }
    {
        let mut catalog = match engine.catalog().write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        for (name, handle) in handles {
            catalog.insert(name, handle);
        }
    }
    Ok(std::sync::Arc::new(SymSnapshot::merged(
        base_shared,
        base_len,
        overlay,
    )))
}

type VDef = (String, Vec<ColumnDef>, Vec<Vec<Value>>);

/// Schemas of the small client-introspection views. Kept in one place so
/// `build_virtual_defs` (execution) and `virtual_schema` (Describe) report
/// exactly the same columns/types. All are truthfully empty: another
/// worker owns PRIMARY KEY and view catalog contents, so no constraint
/// or view is invented here.
fn compat_view_schema(name: &str) -> Option<Vec<ColumnDef>> {
    let s = |names: &[(&str, ColumnType)]| {
        Some(
            names
                .iter()
                .map(|(n, t)| col(n, *t))
                .collect::<Vec<ColumnDef>>(),
        )
    };
    let text = ColumnType::Symbol;
    let long = ColumnType::Long;
    match name {
        "pg_seclabels" => s(&[
            ("label", text),
            ("provider", text),
            ("classoid", long),
            ("objoid", long),
            ("objsubid", long),
        ]),
        "table_constraints" => s(&[
            ("constraint_catalog", text),
            ("constraint_schema", text),
            ("constraint_name", text),
            ("table_catalog", text),
            ("table_schema", text),
            ("table_name", text),
            ("constraint_type", text),
            ("is_deferrable", text),
            ("initially_deferred", text),
            ("enforced", text),
        ]),
        "check_constraints" => s(&[
            ("constraint_catalog", text),
            ("constraint_schema", text),
            ("constraint_name", text),
            ("check_clause", text),
        ]),
        "key_column_usage" => s(&[
            ("constraint_catalog", text),
            ("constraint_schema", text),
            ("constraint_name", text),
            ("table_catalog", text),
            ("table_schema", text),
            ("table_name", text),
            ("column_name", text),
            ("ordinal_position", long),
            ("position_in_unique_constraint", long),
        ]),
        "constraint_column_usage" => s(&[
            ("table_catalog", text),
            ("table_schema", text),
            ("table_name", text),
            ("column_name", text),
            ("constraint_catalog", text),
            ("constraint_schema", text),
            ("constraint_name", text),
        ]),
        "referential_constraints" => s(&[
            ("constraint_catalog", text),
            ("constraint_schema", text),
            ("constraint_name", text),
            ("unique_constraint_catalog", text),
            ("unique_constraint_schema", text),
            ("unique_constraint_name", text),
            ("match_option", text),
            ("update_rule", text),
            ("delete_rule", text),
        ]),
        "role_table_grants" | "table_privileges" => s(&[
            ("grantor", text),
            ("grantee", text),
            ("table_catalog", text),
            ("table_schema", text),
            ("table_name", text),
            ("privilege_type", text),
            ("is_grantable", text),
        ]),
        "role_column_grants" | "column_privileges" => s(&[
            ("grantor", text),
            ("grantee", text),
            ("table_catalog", text),
            ("table_schema", text),
            ("table_name", text),
            ("column_name", text),
            ("privilege_type", text),
            ("is_grantable", text),
        ]),
        "views" => s(&[
            ("table_catalog", text),
            ("table_schema", text),
            ("table_name", text),
            ("view_definition", text),
            ("check_option", text),
            ("is_updatable", text),
            ("is_insertable_into", text),
            ("is_trigger_updatable", text),
            ("is_trigger_deletable", text),
            ("is_trigger_insertable_into", text),
        ]),
        "pg_stat_activity" => s(&[
            ("datid", long),
            ("datname", text),
            ("pid", long),
            ("usesysid", long),
            ("usename", text),
            ("application_name", text),
            ("client_addr", text),
            ("client_hostname", text),
            ("client_port", long),
            ("backend_start", ColumnType::Timestamp),
            ("xact_start", ColumnType::Timestamp),
            ("query_start", ColumnType::Timestamp),
            ("state_change", ColumnType::Timestamp),
            ("wait_event_type", text),
            ("wait_event", text),
            ("state", text),
            ("backend_xid", long),
            ("backend_xmin", long),
            ("query", text),
            ("backend_type", text),
        ]),
        "sequences" => s(&[
            ("sequence_catalog", text),
            ("sequence_schema", text),
            ("sequence_name", text),
            ("data_type", text),
            ("numeric_precision", long),
            ("numeric_precision_radix", long),
            ("numeric_scale", long),
            ("start_value", text),
            ("minimum_value", text),
            ("maximum_value", text),
            ("increment", text),
            ("cycle_option", text),
        ]),
        // PostgreSQL has no `information_schema.statistics`; this is the
        // pg_stats-shaped column-statistics view. Empty until ANALYZE
        // statistics exist (this engine collects none).
        "statistics" => s(&[
            ("schemaname", text),
            ("tablename", text),
            ("attname", text),
            ("inherited", text),
            ("null_frac", ColumnType::Float),
            ("avg_width", long),
            ("n_distinct", ColumnType::Float),
            ("correlation", ColumnType::Float),
        ]),
        "routines" => s(&[
            ("routine_catalog", text),
            ("routine_schema", text),
            ("routine_name", text),
            ("routine_type", text),
            ("data_type", text),
            ("routine_definition", text),
            ("is_deterministic", text),
            ("external_language", text),
        ]),
        "parameters" => s(&[
            ("specific_catalog", text),
            ("specific_schema", text),
            ("specific_name", text),
            ("routine_catalog", text),
            ("routine_schema", text),
            ("routine_name", text),
            ("ordinal_position", long),
            ("parameter_mode", text),
            ("data_type", text),
            // Review M4: PG's column clients select by name.
            ("parameter_name", text),
            ("is_result", text),
        ]),
        "triggers" => s(&[
            ("trigger_catalog", text),
            ("trigger_schema", text),
            ("trigger_name", text),
            ("event_manipulation", text),
            ("event_object_catalog", text),
            ("event_object_schema", text),
            ("event_object_table", text),
            ("action_order", long),
            ("action_condition", text),
            ("action_statement", text),
            ("action_orientation", text),
            ("action_timing", text),
            ("action_reference_old_table", text),
            ("action_reference_new_table", text),
            ("action_when", text),
        ]),
        "pg_stat_database" => s(&[
            ("datid", long),
            ("datname", text),
            ("numbackends", long),
            ("xact_commit", long),
            ("xact_rollback", long),
            ("tup_returned", long),
            ("tup_fetched", long),
            ("tup_inserted", long),
            ("tup_updated", long),
            ("tup_deleted", long),
            ("temp_files", long),
            ("temp_bytes", long),
            ("deadlocks", long),
            ("stats_reset", ColumnType::Timestamp),
        ]),
        "pg_stat_user_tables" => s(&[
            ("relid", long),
            ("schemaname", text),
            ("relname", text),
            ("seq_scan", long),
            ("seq_tup_read", long),
            ("idx_scan", long),
            ("idx_tup_fetch", long),
            ("n_tup_ins", long),
            ("n_tup_upd", long),
            ("n_tup_del", long),
            ("n_tup_hot_upd", long),
            ("n_live_tup", long),
            ("n_dead_tup", long),
            ("last_vacuum", ColumnType::Timestamp),
            ("last_autovacuum", ColumnType::Timestamp),
            ("last_analyze", ColumnType::Timestamp),
            ("last_autoanalyze", ColumnType::Timestamp),
            ("vacuum_count", long),
            ("autovacuum_count", long),
            ("analyze_count", long),
            ("autoanalyze_count", long),
        ]),
        "pg_stat_user_indexes" => s(&[
            ("relid", long),
            ("indexrelid", long),
            ("schemaname", text),
            ("relname", text),
            ("indexrelname", text),
            ("idx_scan", long),
            ("idx_tup_read", long),
            ("idx_tup_fetch", long),
        ]),
        "pg_stat_statements" => s(&[
            ("userid", long),
            ("dbid", long),
            ("queryid", long),
            // Statement *kind*, never raw SQL text: the metrics registry
            // deliberately retains no SQL (operability.md privacy rule).
            ("query", text),
            ("calls", long),
            ("total_exec_time", ColumnType::Float),
            ("min_exec_time", ColumnType::Float),
            ("max_exec_time", ColumnType::Float),
            ("mean_exec_time", ColumnType::Float),
            ("rows", long),
        ]),
        "pg_locks" => s(&[
            ("locktype", text),
            ("database", long),
            ("relation", long),
            ("page", long),
            ("tuple", long),
            ("virtualxid", text),
            ("transactionid", long),
            ("classid", long),
            ("objid", long),
            ("objsubid", long),
            ("virtualtransaction", text),
            ("pid", long),
            ("mode", text),
            ("granted", ColumnType::Bool),
            ("fastpath", ColumnType::Bool),
            ("waitstart", ColumnType::Timestamp),
        ]),
        "esuyo_table_info" => s(&[
            ("table_name", text),
            ("designated_timestamp", text),
            ("cluster_by", text),
            ("row_count", long),
            ("partition_count", long),
            ("schema_version", long),
        ]),
        "pg_tier_partitions" => s(&[
            ("partition", text),
            ("tier", text),
            ("bytes", long),
            ("rows", long),
        ]),
        _ => None,
    }
}

/// All declared constraints, read from the table handles rather than
/// guessed from column types. Empty until the keyed-table branch calls
/// `TableHandle::set_constraints` (see `catalog_meta` module docs).
/// SQL text of a column's volatile expression default (stored in the
/// table's enforcement state), for `pg_attribute.atthasdef` /
/// `.attmissingval` and `information_schema.columns.column_default`.
fn expr_column_default(engine: &crate::Engine, table: &str, col: &str) -> Option<String> {
    let cat = engine
        .catalog()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (_, handle) = cat.iter().find(|(n, _)| *n == table)?;
    let state = handle.enforcement();
    let id = handle
        .schema()
        .iter()
        .find(|c| c.name == col)
        .map(|c| c.id)?;
    state
        .expr_defaults
        .iter()
        .find(|(i, _)| *i == id)
        .map(|(_, sql)| sql.clone())
}

/// SQL text of a column's GENERATED ALWAYS AS (...) STORED expression
/// (stored in the table's enforcement state), for pg_attribute,
/// pg_attrdef and information_schema.columns.
fn expr_generated(engine: &crate::Engine, table: &str, col: &str) -> Option<String> {
    let cat = engine
        .catalog()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (_, handle) = cat.iter().find(|(n, _)| *n == table)?;
    let state = handle.enforcement();
    let id = handle
        .schema()
        .iter()
        .find(|c| c.name == col)
        .map(|c| c.id)?;
    state
        .generated
        .iter()
        .find(|(i, _)| *i == id)
        .map(|(_, sql)| sql.clone())
}

fn all_constraints(engine: &crate::Engine) -> Vec<super::catalog_meta::TableConstraint> {
    use super::catalog_meta::TableConstraint;
    let catalog = engine
        .catalog()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut out: Vec<TableConstraint> = Vec::new();
    for (name, handle) in catalog.iter() {
        if is_virtual_name(name) {
            continue;
        }
        out.extend(handle.constraints());
        let state = handle.enforcement();
        // Declared CHECK constraints (named, with their column list)
        // live in the table's enforcement state.
        for check in &state.checks {
            let mut tc = super::catalog_meta::TableConstraint::new(
                handle.name().to_string(),
                super::catalog_meta::ConstraintKind::Check,
                check.columns.clone(),
            );
            tc.name = check.name.clone();
            out.push(tc);
        }
        // PostgreSQL 18 exposes NOT NULL as a named constraint
        // (`<table>_<col>_not_null`, contype 'n'). Esuyo tracks NOT
        // NULL columns in the enforcement state (explicit NOT NULL,
        // PRIMARY KEY columns and SERIAL columns).
        let mut nn_ids: Vec<u32> = state.not_null.clone();
        for def in handle.schema() {
            if matches!(def.default, Some(ColumnDefault::NextVal(_))) && !nn_ids.contains(&def.id) {
                nn_ids.push(def.id);
            }
        }
        for id in nn_ids {
            if let Some(def) = handle.schema().iter().find(|c| c.id == id) {
                out.push(TableConstraint::new(
                    handle.name().to_string(),
                    super::catalog_meta::ConstraintKind::NotNull,
                    vec![def.name.clone()],
                ));
            }
        }
        // Keyed tables (PRIMARY KEY): the key is engine metadata, so the
        // constraint views report it without a separate hook call.
        if handle.is_keyed()
            && !out.iter().any(|c| {
                c.table == handle.name()
                    && c.kind == super::catalog_meta::ConstraintKind::PrimaryKey
            })
        {
            let mut tc = TableConstraint::new(
                handle.name().to_string(),
                super::catalog_meta::ConstraintKind::PrimaryKey,
                handle.primary_key().to_vec(),
            );
            if let Some(n) = &state.pk_name {
                tc.name = n.clone();
            }
            out.push(tc);
        }
        // Declared UNIQUE constraints live in the enforcement state
        // (enforcement itself rides the same-named secondary unique
        // index).
        for u in &state.uniques {
            if !out.iter().any(|c| {
                c.table == handle.name()
                    && c.name == u.name
                    && c.kind == super::catalog_meta::ConstraintKind::Unique
            }) {
                out.push(TableConstraint {
                    table: handle.name().to_string(),
                    name: u.name.clone(),
                    kind: super::catalog_meta::ConstraintKind::Unique,
                    columns: u.columns.clone(),
                    ref_table: None,
                    ref_columns: Vec::new(),
                });
            }
        }
    }
    out.sort_by(|a, b| a.table.cmp(&b.table).then(a.name.cmp(&b.name)));
    out
}

/// Build every client-introspection view from engine metadata.
///
/// Nothing here invents metadata: `table_constraints` etc. are empty when
/// no constraint was declared, `sequences` comes from real SERIAL column
/// defaults, and unavailable statistics stay NULL.
fn build_compat_views(engine: &crate::Engine, users: &[UserInfo]) -> Vec<VDef> {
    use super::catalog_meta::{self, ConstraintKind, SequenceMeta, TableInfo};
    use super::sessions;

    let mut defs: Vec<VDef> = Vec::new();
    let constraints = all_constraints(engine);
    let user_names: std::collections::HashSet<&str> =
        users.iter().map(|u| u.name.as_str()).collect();

    // --- table_constraints ---
    defs.push((
        "table_constraints".into(),
        compat_view_schema("table_constraints").expect("schema"),
        constraints
            .iter()
            .map(|c| {
                vec![
                    txt("esuyo"),
                    txt("public"),
                    txt(&c.name),
                    txt("esuyo"),
                    txt("public"),
                    txt(&c.table),
                    txt(c.kind.info_schema_name()),
                    txt("NO"),
                    txt("NO"),
                    txt("YES"),
                ]
            })
            .collect(),
    ));

    // --- check_constraints ---
    defs.push((
        "check_constraints".into(),
        compat_view_schema("check_constraints").expect("schema"),
        {
            let cat = engine
                .catalog()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut rows: Vec<Vec<Value>> = Vec::new();
            let mut seen: std::collections::HashSet<(String, String)> =
                std::collections::HashSet::new();
            for c in constraints
                .iter()
                .filter(|c| matches!(c.kind, ConstraintKind::Check | ConstraintKind::NotNull))
            {
                let clause = if c.kind == ConstraintKind::NotNull {
                    c.columns
                        .first()
                        .map(|col| format!("{col} IS NOT NULL"))
                        .unwrap_or_default()
                } else {
                    cat.iter()
                        .find(|(n, _)| **n == c.table)
                        .and_then(|(_, h)| {
                            h.enforcement()
                                .checks
                                .iter()
                                .find(|d| d.name == c.name)
                                .map(|d| format!("({})", d.expr_sql))
                        })
                        .unwrap_or_default()
                };
                if !seen.insert((c.name.clone(), clause.clone())) {
                    continue;
                }
                rows.push(vec![
                    txt("esuyo"),
                    txt("public"),
                    txt(&c.name),
                    txt(&clause),
                ]);
            }
            rows
        },
    ));

    // --- key_column_usage ---
    let mut key_rows: Vec<Vec<Value>> = Vec::new();
    for c in &constraints {
        if !matches!(
            c.kind,
            ConstraintKind::PrimaryKey | ConstraintKind::Unique | ConstraintKind::ForeignKey
        ) {
            continue;
        }
        for (i, column) in c.columns.iter().enumerate() {
            key_rows.push(vec![
                txt("esuyo"),
                txt("public"),
                txt(&c.name),
                txt("esuyo"),
                txt("public"),
                txt(&c.table),
                txt(column),
                lng(i as i64 + 1),
                if c.kind == ConstraintKind::ForeignKey {
                    lng(i as i64 + 1)
                } else {
                    nul()
                },
            ]);
        }
    }
    defs.push((
        "key_column_usage".into(),
        compat_view_schema("key_column_usage").expect("schema"),
        key_rows,
    ));

    // --- constraint_column_usage: columns a FOREIGN KEY refers to ---
    let mut ccu_rows: Vec<Vec<Value>> = Vec::new();
    for c in &constraints {
        if c.kind != ConstraintKind::ForeignKey {
            continue;
        }
        if let Some(ref_table) = &c.ref_table {
            for column in &c.ref_columns {
                ccu_rows.push(vec![
                    txt("esuyo"),
                    txt("public"),
                    txt(ref_table),
                    txt(column),
                    txt("esuyo"),
                    txt("public"),
                    txt(&c.name),
                ]);
            }
        }
    }
    defs.push((
        "constraint_column_usage".into(),
        compat_view_schema("constraint_column_usage").expect("schema"),
        ccu_rows,
    ));

    // --- referential_constraints ---
    let unique_name = |table: &str, columns: &[String]| -> Option<String> {
        constraints
            .iter()
            .find(|c| {
                c.table == table
                    && matches!(c.kind, ConstraintKind::PrimaryKey | ConstraintKind::Unique)
                    && c.columns == columns
            })
            .map(|c| c.name.clone())
    };
    let mut rc_rows: Vec<Vec<Value>> = Vec::new();
    for c in &constraints {
        if c.kind != ConstraintKind::ForeignKey {
            continue;
        }
        let referenced = c.ref_table.as_deref().unwrap_or("");
        let unique = unique_name(referenced, &c.ref_columns);
        rc_rows.push(vec![
            txt("esuyo"),
            txt("public"),
            txt(&c.name),
            txt("esuyo"),
            txt("public"),
            match &unique {
                Some(u) => txt(u),
                None => nul(),
            },
            txt("NONE"),
            txt("NO ACTION"),
            txt("NO ACTION"),
        ]);
    }
    defs.push((
        "referential_constraints".into(),
        compat_view_schema("referential_constraints").expect("schema"),
        rc_rows,
    ));

    // --- role_table_grants / table_privileges / column grants ---
    // Rows come from the role catalog; owners implicitly hold every
    // privilege (as in PostgreSQL's information_schema views).
    {
        use super::roles;
        let catalog = engine.roles_snapshot();
        let bootstrap = engine.bootstrap_user();
        let display_grantee = |g: &str| -> String {
            if g == roles::PUBLIC_GRANTEE {
                "PUBLIC".to_string()
            } else {
                g.to_string()
            }
        };
        let bit_names: [u8; 7] = [
            roles::PRIV_SELECT,
            roles::PRIV_INSERT,
            roles::PRIV_UPDATE,
            roles::PRIV_DELETE,
            roles::PRIV_TRUNCATE,
            roles::PRIV_REFERENCES,
            roles::PRIV_TRIGGER,
        ];
        let mut rt_rows: Vec<Vec<Value>> = Vec::new();
        let mut tp_rows: Vec<Vec<Value>> = Vec::new();
        let push_table_priv = |grantor: &str,
                               grantee: &str,
                               table: &str,
                               bits: u8,
                               grantable: bool,
                               rt: &mut Vec<Vec<Value>>,
                               tp: &mut Vec<Vec<Value>>| {
            for bit in bit_names {
                if bits & bit != 0 {
                    let row = vec![
                        txt(grantor),
                        txt(&display_grantee(grantee)),
                        txt("esuyo"),
                        txt("public"),
                        txt(table),
                        txt(roles::priv_name(bit)),
                        txt(if grantable { "YES" } else { "NO" }),
                    ];
                    rt.push(row.clone());
                    tp.push(row);
                }
            }
        };
        for (table, owner) in &catalog.owners {
            if table.starts_with("func:") {
                continue;
            }
            push_table_priv(
                owner,
                owner,
                table,
                roles::PRIV_ALL,
                true,
                &mut rt_rows,
                &mut tp_rows,
            );
        }
        // Objects created before roles existed have no owners entry;
        // their implicit owner is the bootstrap user (as in
        // snapshot_has_table_priv), so they still get owner rows.
        for table in user_table_names(engine)
            .into_iter()
            .chain(engine.view_names())
        {
            if !catalog.owners.contains_key(&table) {
                push_table_priv(
                    &bootstrap,
                    &bootstrap,
                    &table,
                    roles::PRIV_ALL,
                    true,
                    &mut rt_rows,
                    &mut tp_rows,
                );
            }
        }
        for ((table, grantee), (bits, grant_option)) in &catalog.table_grants {
            let grantor = catalog
                .owners
                .get(table)
                .map(|o| o.as_str())
                .unwrap_or(bootstrap.as_str());
            push_table_priv(
                grantor,
                grantee,
                table,
                *bits,
                *grant_option,
                &mut rt_rows,
                &mut tp_rows,
            );
        }
        defs.push((
            "role_table_grants".into(),
            compat_view_schema("role_table_grants").expect("schema"),
            rt_rows,
        ));
        defs.push((
            "table_privileges".into(),
            compat_view_schema("table_privileges").expect("schema"),
            tp_rows,
        ));
        let mut rcg_rows: Vec<Vec<Value>> = Vec::new();
        let mut cp_rows: Vec<Vec<Value>> = Vec::new();
        for ((table, column, grantee), (bits, grant_option)) in &catalog.column_grants {
            let grantor = catalog
                .owners
                .get(table)
                .map(|o| o.as_str())
                .unwrap_or(bootstrap.as_str());
            for bit in bit_names {
                if bits & bit != 0 {
                    let row = vec![
                        txt(grantor),
                        txt(&display_grantee(grantee)),
                        txt("esuyo"),
                        txt("public"),
                        txt(table),
                        txt(column),
                        txt(roles::priv_name(bit)),
                        txt(if *grant_option { "YES" } else { "NO" }),
                    ];
                    rcg_rows.push(row.clone());
                    cp_rows.push(row);
                }
            }
        }
        defs.push((
            "role_column_grants".into(),
            compat_view_schema("role_column_grants").expect("schema"),
            rcg_rows,
        ));
        defs.push((
            "column_privileges".into(),
            compat_view_schema("column_privileges").expect("schema"),
            cp_rows,
        ));
    }

    // --- views: CREATE VIEW definitions from the engine ---
    defs.push((
        "views".into(),
        compat_view_schema("views").expect("schema"),
        engine
            .view_names()
            .into_iter()
            .map(|name| {
                let definition = engine.view_query(&name).unwrap_or_default();
                vec![
                    txt("esuyo"),
                    txt("public"),
                    txt(&name),
                    txt(&definition),
                    txt("NONE"),
                    txt("NO"),
                    txt("NO"),
                    txt("NO"),
                    txt("NO"),
                    txt("NO"),
                ]
            })
            .collect(),
    ));

    // --- pg_stat_activity: live pgwire sessions ---
    let activity: Vec<Vec<Value>> = sessions::registry()
        .snapshot()
        .into_iter()
        .map(|s| {
            vec![
                lng(1),
                txt("esuyo"),
                lng(s.pid as i64),
                lng(0),
                session_txt(&s.user),
                session_txt(&s.application_name),
                session_txt(&s.client_addr),
                nul(),
                match s.client_port {
                    Some(p) => lng(p as i64),
                    None => nul(),
                },
                if s.backend_start_ns == 0 {
                    nul()
                } else {
                    Value::Timestamp(s.backend_start_ns)
                },
                nul(), // xact_start not tracked
                if s.query_start_ns == 0 {
                    nul()
                } else {
                    Value::Timestamp(s.query_start_ns)
                },
                if s.state_change_ns == 0 {
                    nul()
                } else {
                    Value::Timestamp(s.state_change_ns)
                },
                nul(),
                nul(),
                session_txt(&s.state),
                nul(),
                nul(),
                session_txt(&s.query),
                txt("client backend"),
            ]
        })
        .collect();
    defs.push((
        "pg_stat_activity".into(),
        compat_view_schema("pg_stat_activity").expect("schema"),
        activity,
    ));

    // --- information_schema.sequences (SERIAL columns) ---
    let seqs: Vec<SequenceMeta> = catalog_meta::gather_sequences(engine);
    let seq_rows: Vec<Vec<Value>> = seqs
        .iter()
        .map(|q| {
            let (prec, min, max) = match q.ty {
                ColumnType::Short => (16, "1", "32767"),
                ColumnType::Int => (32, "1", "2147483647"),
                _ => (64, "1", "9223372036854775807"),
            };
            vec![
                txt("esuyo"),
                txt("public"),
                txt(&q.name),
                txt(catalog_meta::sequence_pg_type(q.ty)),
                lng(prec),
                lng(2),
                lng(0),
                txt("1"),
                txt(min),
                txt(max),
                txt("1"),
                txt("NO"),
            ]
        })
        .collect();
    defs.push((
        "sequences".into(),
        compat_view_schema("sequences").expect("schema"),
        seq_rows,
    ));

    // --- routines / parameters: no user-defined routines ---
    defs.push((
        "routines".into(),
        compat_view_schema("routines").expect("schema"),
        Vec::new(),
    ));
    defs.push((
        "parameters".into(),
        compat_view_schema("parameters").expect("schema"),
        Vec::new(),
    ));

    // --- triggers: no triggers exist in this engine; truthful
    // empty view. (check_constraints rows are built
    // with the declared CHECK constraints above.)
    defs.push((
        "triggers".into(),
        compat_view_schema("triggers").expect("schema"),
        Vec::new(),
    ));

    // --- statistics (pg_stats shape): no ANALYZE data collected ---
    defs.push((
        "statistics".into(),
        compat_view_schema("statistics").expect("schema"),
        Vec::new(),
    ));

    // --- pg_locks: live table-granularity row locks ---
    // One row per held lock (granted) plus one per blocked waiter
    // (not granted). `relation`/`objid` carry the table's catalog
    // oid — the same stable oid `pg_class` reports via
    // `table_oid` (review N6: never 0 for an existing table).
    // tuple/page are NULL because locks are table-granular in
    // this engine (see sql::locks).
    let lock_rows: Vec<Vec<Value>> = engine
        .lock_rows()
        .into_iter()
        .map(|r| {
            let oid = table_oid(engine, &r.table);
            vec![
                txt("tuple"),
                lng(0),
                lng(oid),
                nul(),
                nul(),
                nul(),
                nul(),
                lng(0),
                lng(oid),
                lng(0),
                nul(),
                lng(r.pid as i64),
                txt(r.mode.pg_name()),
                Value::Bool(r.granted),
                Value::Bool(false),
                nul(),
            ]
        })
        .collect();
    defs.push((
        "pg_locks".into(),
        compat_view_schema("pg_locks").expect("schema"),
        lock_rows,
    ));

    // --- pg_stat_user_tables ---
    let totals = catalog_meta::totals_by_table(engine);
    let mut table_rows: Vec<Vec<Value>> = Vec::new();
    for u in users {
        let (ins, upd, del, last_vacuum, vacuum_count) = totals
            .get(&u.name.to_ascii_lowercase())
            .copied()
            .unwrap_or((0, 0, 0, 0, 0));
        table_rows.push(vec![
            lng(u.oid),
            txt("public"),
            txt(&u.name),
            nul(), // seq_scan
            nul(), // seq_tup_read
            nul(), // idx_scan
            nul(), // idx_tup_fetch
            lng(ins as i64),
            lng(upd as i64),
            lng(del as i64),
            nul(),
            lng(u.row_count as i64),
            nul(),
            if last_vacuum == 0 {
                nul()
            } else {
                Value::Timestamp(last_vacuum)
            },
            nul(),
            nul(),
            nul(),
            lng(vacuum_count as i64),
            nul(), // autovacuum_count: not tracked separately
            nul(),
            nul(),
        ]);
    }
    defs.push((
        "pg_stat_user_tables".into(),
        compat_view_schema("pg_stat_user_tables").expect("schema"),
        table_rows,
    ));

    // --- pg_tier_partitions: storage-tier placement (one row per date) ---
    // Same privilege rule as SHOW TIERS: placement statistics are
    // superuser-only once role enforcement applies to a registered
    // session; other identities see an empty view (embedded/default
    // identities keep the historical behaviour).
    let tier_ident = super::roles::current_identity();
    let tier_visible = !engine.enforcement_active(&tier_ident) || tier_ident.superuser;
    let tier_rows: Vec<Vec<Value>> = (if tier_visible {
        engine.tier_rows().unwrap_or_default()
    } else {
        Vec::new()
    })
    .into_iter()
    .map(|(partition, tier, bytes, rows)| vec![txt(&partition), txt(&tier), lng(bytes), lng(rows)])
    .collect();
    defs.push((
        "pg_tier_partitions".into(),
        compat_view_schema("pg_tier_partitions").expect("schema"),
        tier_rows,
    ));

    // --- pg_stat_database: engine metrics ---
    let m = engine.metrics_registry().snapshot();
    let commits: u64 = crate::ops::StatementKind::ALL
        .iter()
        .filter(|k| {
            **k != crate::ops::StatementKind::Begin
                && **k != crate::ops::StatementKind::Commit
                && **k != crate::ops::StatementKind::Rollback
        })
        .map(|k| m.statement(*k).0)
        .sum();
    let mut db_upd = 0u64;
    let mut db_del = 0u64;
    for (_, up, de, _, _) in totals.values() {
        db_upd += up;
        db_del += de;
    }
    defs.push((
        "pg_stat_database".into(),
        compat_view_schema("pg_stat_database").expect("schema"),
        vec![vec![
            lng(1),
            txt("esuyo"),
            lng(m.connections_current.max(0)),
            lng(commits as i64),
            lng(m.statement(crate::ops::StatementKind::Rollback).1 as i64),
            nul(),
            nul(),
            lng(m.rows_ingested as i64),
            lng(db_upd as i64),
            lng(db_del as i64),
            nul(),
            nul(),
            lng(0),
            nul(),
        ]],
    ));

    // --- pg_stat_statements-shaped view (kinds, never SQL text) ---
    let mut stat_rows: Vec<Vec<Value>> = Vec::new();
    for (i, kind) in crate::ops::StatementKind::ALL.iter().enumerate() {
        let (ok, err) = m.statement(*kind);
        let calls = ok + err;
        if calls == 0 {
            continue;
        }
        let rows = if *kind == crate::ops::StatementKind::Insert {
            m.rows_ingested
        } else {
            0
        };
        let total = m.latency_sum_secs * 1000.0;
        stat_rows.push(vec![
            lng(0),
            lng(1),
            lng(i as i64 + 1),
            txt(kind.as_str()),
            lng(calls as i64),
            flt(total),
            flt(0.0),
            flt(total),
            flt(total / calls as f64),
            lng(rows as i64),
        ]);
    }
    defs.push((
        "pg_stat_statements".into(),
        compat_view_schema("pg_stat_statements").expect("schema"),
        stat_rows,
    ));

    // --- esuyo_table_info: the designated timestamp / partition column ---
    let infos: Vec<TableInfo> = catalog_meta::gather_table_info(engine)
        .into_iter()
        .filter(|t| user_names.contains(t.table.as_str()))
        .collect();
    defs.push((
        "esuyo_table_info".into(),
        compat_view_schema("esuyo_table_info").expect("schema"),
        infos
            .iter()
            .map(|t| {
                vec![
                    txt(&t.table),
                    match &t.designated_ts {
                        Some(s) => txt(s),
                        None => nul(),
                    },
                    match &t.cluster_by {
                        Some(s) => txt(s),
                        None => nul(),
                    },
                    lng(t.row_count as i64),
                    lng(t.partition_count as i64),
                    lng(t.schema_version as i64),
                ]
            })
            .collect(),
    ));

    defs
}

/// Best-effort output columns of a user view, obtained by planning its
/// defining query (N6: view columns must appear in `pg_attribute` and
/// `information_schema.columns`). Returns an empty list on any error or
/// when the view is not a plain SELECT; a recursion guard prevents a view
/// that selects from a virtual catalog from recursing into catalog
/// construction forever.
fn view_output_columns(engine: &crate::Engine, name: &str) -> Vec<(String, SqlType)> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static DEPTH: AtomicUsize = AtomicUsize::new(0);
    if DEPTH.fetch_add(1, Ordering::SeqCst) > 0 {
        DEPTH.fetch_sub(1, Ordering::SeqCst);
        return Vec::new();
    }
    let result = (|| {
        let sql = engine.view_query(name)?;
        let (stmt, extras) = parse_one_with_params(engine, &sql, &[], &[]).ok()?;
        if !matches!(stmt, sast::Statement::Query(_)) {
            return None;
        }
        let cursor = std::sync::Arc::new(std::sync::Mutex::new(super::ts_syntax::TsCursor::new(
            extras,
        )));
        let plan = super::plan::plan_statement(engine, &stmt, cursor).ok()?;
        let LogicalPlan::Select(q) = plan else {
            return None;
        };
        Some(
            q.output_names()
                .into_iter()
                .zip(q.output_types())
                .collect::<Vec<_>>(),
        )
    })();
    DEPTH.fetch_sub(1, Ordering::SeqCst);
    result.unwrap_or_default()
}

/// Primary (pre-probing) synthetic OID candidate for a catalog
/// object: an FNV-1a hash of the object's identity parts, mapped
/// into `[base + 1, base + 90_000]`. Identity-based (not positional)
/// so the same constraint/index in any engine — and in any refresh
/// ordering — starts from the same candidate OID. This replaces the
/// old positional assignment (`400_000 + enumeration index`), whose
/// collisions across engines in one process made the global
/// definition registry in `catalog_meta` serve another engine's
/// definition for a `pg_get_constraintdef`/`pg_get_indexdef` call
/// (the flaky `catalog_reports_constraints_defaults_and_generated_columns`
/// test).
///
/// The candidate alone collides (birthday paradox in a 90,000-value
/// range), so published OIDs come from [`assign_class_oids`], which
/// keeps the candidate for non-colliding objects and probes in
/// sorted identity order when two objects share one. The primary
/// ranges stay disjoint by base and are widened to the next class
/// base: constraints [400k, 500k), constraint backing indexes
/// [500k, 600k), secondary indexes [600k, 700k); views use their
/// own hash into [700k, 800k) in `view_oid`.
pub(crate) fn synthetic_oid(base: i64, parts: &[String]) -> i64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for part in parts {
        for b in part.bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= 0xff;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    base + 1 + (h % 90_000) as i64
}

fn constraint_identity_parts(c: &super::catalog_meta::TableConstraint) -> Vec<String> {
    vec![
        c.table.clone(),
        c.name.clone(),
        c.kind.pg_code().to_string(),
        c.columns.join(","),
        c.ref_table.clone().unwrap_or_default(),
        c.ref_columns.join(","),
    ]
}

/// `pg_constraint.oid` for a constraint (400k range).
fn constraint_oid_of(c: &super::catalog_meta::TableConstraint) -> i64 {
    synthetic_oid(400_000, &constraint_identity_parts(c))
}

/// Backing-index OID for a PRIMARY KEY / UNIQUE constraint (500k
/// range); 0 for every other kind, as before.
fn constraint_index_oid_of(c: &super::catalog_meta::TableConstraint) -> i64 {
    use super::catalog_meta::ConstraintKind;
    if !matches!(c.kind, ConstraintKind::PrimaryKey | ConstraintKind::Unique) {
        return 0;
    }
    synthetic_oid(500_000, &constraint_identity_parts(c))
}

/// Identity parts of a secondary index (the assignment key and the
/// `synthetic_oid` input, kept in one place so every consumer —
/// `pg_class`, `pg_index`, the definition registry and OID-based
/// size lookups — agrees on the same object).
fn secondary_index_parts_of(index: &std::sync::Arc<super::indexes::SecondaryIndex>) -> Vec<String> {
    vec![
        index.def.name.clone(),
        index.def.table.clone(),
        index.def.columns.join(","),
        index.def.unique.to_string(),
    ]
}

/// `pg_index.indexrelid` / `pg_class.oid` primary candidate for a
/// secondary (CREATE INDEX) index (600k range).
fn secondary_index_oid_of(name: &str, table: &str, columns: &[String], unique: bool) -> i64 {
    synthetic_oid(
        600_000,
        &[
            name.to_string(),
            table.to_string(),
            columns.join(","),
            unique.to_string(),
        ],
    )
}

/// Assigned (collision-free) secondary-index OID map for every
/// registered index, including constraint-backed ones (which are
/// not published as secondary pg_class rows but must keep the same
/// assignment everywhere an OID is resolved).
fn secondary_oid_map(
    indexes: &[std::sync::Arc<super::indexes::SecondaryIndex>],
) -> std::collections::HashMap<Vec<String>, i64> {
    assign_class_oids(
        indexes
            .iter()
            .map(|index| {
                (
                    secondary_index_parts_of(index),
                    secondary_index_oid_of(
                        &index.def.name,
                        &index.def.table,
                        &index.def.columns,
                        index.def.unique,
                    ),
                )
            })
            .collect(),
        600_000,
        700_000,
        OID_OVERFLOW_SECONDARY_INDEXES.0,
        OID_OVERFLOW_SECONDARY_INDEXES.1,
    )
}

fn build_virtual_defs(engine: &crate::Engine, users: &[UserInfo]) -> Vec<VDef> {
    use super::catalog_meta::ConstraintKind;
    use super::roles;
    let mut defs: Vec<VDef> = Vec::new();
    // Constraints shared by pg_class / pg_index / pg_constraint so their
    // synthetic oids agree across every reflection join.
    let constraints = all_constraints(engine);
    let index_constraints: Vec<&super::catalog_meta::TableConstraint> = constraints
        .iter()
        .filter(|c| matches!(c.kind, ConstraintKind::PrimaryKey | ConstraintKind::Unique))
        .collect();
    // Collision-free OID assignment per class (see
    // `assign_class_oids`): identity-hashed primary candidates,
    // probed in sorted identity order, so the OID is the same in
    // every engine and refresh and no two published objects share
    // one. Computed once here and shared by pg_class / pg_index /
    // pg_constraint / pg_depend / pg_indexes and the definition
    // registry below so every reflection join agrees.
    let constraint_oids: std::collections::HashMap<Vec<String>, i64> = assign_class_oids(
        constraints
            .iter()
            .map(|c| (constraint_identity_parts(c), constraint_oid_of(c)))
            .collect(),
        400_000,
        500_000,
        OID_OVERFLOW_CONSTRAINTS.0,
        OID_OVERFLOW_CONSTRAINTS.1,
    );
    let constraint_oid_assigned = |c: &super::catalog_meta::TableConstraint| -> i64 {
        constraint_oids
            .get(&constraint_identity_parts(c))
            .copied()
            .unwrap_or_else(|| constraint_oid_of(c))
    };
    let backing_index_oids: std::collections::HashMap<Vec<String>, i64> = assign_class_oids(
        index_constraints
            .iter()
            .map(|c| (constraint_identity_parts(c), constraint_index_oid_of(c)))
            .collect(),
        500_000,
        600_000,
        OID_OVERFLOW_BACKING_INDEXES.0,
        OID_OVERFLOW_BACKING_INDEXES.1,
    );
    let index_oid_of = |c: &super::catalog_meta::TableConstraint| -> i64 {
        backing_index_oids
            .get(&constraint_identity_parts(c))
            .copied()
            .unwrap_or(0)
    };

    // Secondary indexes (CREATE INDEX): identity-hashed candidates
    // (600_000 primary range, see `synthetic_oid`), disjoint from
    // constraint-index oids (500_000+) and constraint oids
    // (400_000+), probed collision-free over the full set.
    let sec_indexes = engine.all_indexes();
    let secondary_oids = secondary_oid_map(&sec_indexes);
    let sec_oid_of = |index: &std::sync::Arc<super::indexes::SecondaryIndex>| -> i64 {
        secondary_oids
            .get(&secondary_index_parts_of(index))
            .copied()
            .unwrap_or_else(|| {
                secondary_index_oid_of(
                    &index.def.name,
                    &index.def.table,
                    &index.def.columns,
                    index.def.unique,
                )
            })
    };
    // User views: same treatment over the view-name set.
    let view_oids: std::collections::HashMap<String, i64> = assign_class_oids(
        engine
            .view_names()
            .into_iter()
            .map(|name| {
                let primary = view_oid(&name);
                (name, primary)
            })
            .collect(),
        700_000,
        800_000,
        OID_OVERFLOW_VIEWS.0,
        OID_OVERFLOW_VIEWS.1,
    );
    let view_oid_assigned = |name: &str| -> i64 {
        view_oids
            .get(name)
            .copied()
            .unwrap_or_else(|| view_oid(name))
    };
    // A declared UNIQUE constraint is enforced by a same-named
    // secondary unique index, but in the catalog views it is ONE
    // relation: the constraint backing index (500_000 range). The
    // secondary-index loops below skip constraint-backed indexes so
    // pg_class / pg_index / pg_indexes never publish the same index
    // twice under two oids.
    let constraint_backed_unique: std::collections::HashSet<(String, String)> = index_constraints
        .iter()
        .filter(|c| c.kind == ConstraintKind::Unique)
        .map(|c| (c.table.clone(), c.name.clone()))
        .collect();
    let is_constraint_backed = |index: &std::sync::Arc<super::indexes::SecondaryIndex>| -> bool {
        constraint_backed_unique.contains(&(index.def.table.clone(), index.def.name.clone()))
    };

    // --- pg_namespace ---
    defs.push((
        "pg_namespace".into(),
        vec![
            col("oid", ColumnType::Long),
            col("nspname", ColumnType::Symbol),
            col("nspowner", ColumnType::Long),
            col("nspacl", ColumnType::Symbol),
        ],
        vec![
            vec![lng(NS_PG_CATALOG), txt("pg_catalog"), lng(10), nul()],
            vec![lng(NS_PUBLIC), txt("public"), lng(10), nul()],
            vec![
                lng(NS_INFO_SCHEMA),
                txt("information_schema"),
                lng(10),
                nul(),
            ],
        ],
    ));

    // Tables whose columns are NOT NULL (primary keys + declared
    // NOT NULL): used by pg_attribute.attnotnull and
    // information_schema.columns.is_nullable.
    let mut pk_cols: HashSet<(String, String)> = constraints
        .iter()
        .filter(|c| matches!(c.kind, ConstraintKind::PrimaryKey))
        .flat_map(|c| {
            let table = c.table.clone();
            c.columns
                .iter()
                .map(move |col| (table.clone(), col.clone()))
        })
        .collect();
    {
        let cat = engine
            .catalog()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (name, handle) in cat.iter() {
            if is_virtual_name(name) {
                continue;
            }
            let state = handle.enforcement();
            let schema = handle.schema();
            for id in &state.not_null {
                if let Some(def) = schema.iter().find(|c| c.id == *id) {
                    pk_cols.insert((handle.name().to_string(), def.name.clone()));
                }
            }
            for def in schema {
                if matches!(def.default, Some(crate::types::ColumnDefault::NextVal(_))) {
                    pk_cols.insert((handle.name().to_string(), def.name.clone()));
                }
            }
        }
    }
    // Tables with a backing index (PK / UNIQUE): used by
    // pg_class.relhasindex (N15), which psql `\d+` relies on.
    let mut indexed_tables: HashSet<String> =
        index_constraints.iter().map(|c| c.table.clone()).collect();
    for index in &sec_indexes {
        indexed_tables.insert(index.def.table.clone());
    }
    // pg_class.relchecks: number of declared CHECK constraints per
    // table (NOT NULL contype 'n' rows are not counted by PG here).
    let mut check_counts: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
    for c in &constraints {
        if c.kind == ConstraintKind::Check {
            *check_counts.entry(c.table.clone()).or_insert(0) += 1;
        }
    }

    // All relations (users + virtuals) for pg_class / pg_attribute.
    #[derive(Clone)]
    struct RelInfo {
        name: String,
        oid: i64,
        namespace: i64,
        kind: &'static str,
        schema: Vec<ColumnDef>,
        rows: usize,
        populated: bool,
    }
    let mut rels: Vec<RelInfo> = users
        .iter()
        .map(|u| RelInfo {
            name: u.name.clone(),
            oid: u.oid,
            namespace: NS_PUBLIC,
            kind: if u.is_matview { "m" } else { "r" },
            schema: u.schema.clone(),
            rows: u.row_count,
            populated: u.populated,
        })
        .collect();
    // SERIAL columns are real sequences: they appear in pg_class with
    // relkind 'S' so psql `\ds` and JDBC getTables('SEQUENCE') see them.
    for q in super::catalog_meta::gather_sequences(engine) {
        rels.push(RelInfo {
            name: q.name.clone(),
            oid: super::catalog_meta::sequence_oid(q.id),
            namespace: NS_PUBLIC,
            kind: "S",
            schema: vec![
                col("last_value", ColumnType::Long),
                col("log_cnt", ColumnType::Int),
                col("is_called", ColumnType::Bool),
            ],
            rows: usize::from(q.last_value.is_some()),
            populated: true,
        });
    }
    // PRIMARY KEY / UNIQUE backing indexes (relkind 'i'). psql `\di`,
    // SQLAlchemy get_indexes and pgjdbc getIndexInfo join pg_class on
    // pg_index.indexrelid, which is exactly `index_oid_of(c)`.
    for c in &index_constraints {
        let schema = users
            .iter()
            .find(|u| u.name == c.table)
            .map_or_else(Vec::new, |u| u.schema.clone());
        rels.push(RelInfo {
            name: c.name.clone(),
            oid: index_oid_of(c),
            namespace: NS_PUBLIC,
            kind: "i",
            schema,
            rows: 0,
            populated: true,
        });
    }
    // Secondary indexes (CREATE INDEX, relkind 'i'): psql `\di`,
    // `\d <table>` and pg_get_indexdef resolve through
    // pg_index.indexrelid, which is exactly `sec_oid_of(index)`.
    for index in sec_indexes.iter() {
        if is_constraint_backed(index) {
            continue;
        }
        let schema = users
            .iter()
            .find(|u| u.name.eq_ignore_ascii_case(&index.def.table))
            .map_or_else(Vec::new, |u| u.schema.clone());
        rels.push(RelInfo {
            name: index.def.name.clone(),
            oid: sec_oid_of(index),
            namespace: NS_PUBLIC,
            kind: "i",
            schema,
            rows: 0,
            populated: true,
        });
    }
    // User views created by CREATE VIEW (relkind 'v'). They are queryable
    // already; now psql `\dv`, SQLAlchemy get_view_names and JDBC
    // getTables(..., 'VIEW') can see them too.
    for vname in engine.view_names() {
        // N6: reflect the view's output columns so `\d vw` and the
        // pg_attribute / information_schema.columns joins return them.
        let schema = view_output_columns(engine, &vname)
            .into_iter()
            .filter_map(|(name, ty)| {
                let ct = ty.to_column_type()?;
                let mut cd = ColumnDef::new(name, ct).ok()?;
                if let SqlType::Numeric(tm) = ty {
                    cd.typmod = tm;
                }
                Some(cd)
            })
            .collect();
        rels.push(RelInfo {
            name: vname.clone(),
            oid: view_oid_assigned(&vname),
            namespace: NS_PUBLIC,
            kind: "v",
            schema,
            rows: 0,
            populated: true,
        });
    }
    for vname in all_virtual_names() {
        if vname == "tables" || vname == "columns" || vname == "schemata" {
            continue; // bare aliases share the info-schema relations below
        }
        // PG-catalog virtuals live in pg_catalog; information-schema
        // compat views live in information_schema as views ('v').
        let info = is_information_schema_relation(vname);
        let ns = if info { NS_INFO_SCHEMA } else { NS_PG_CATALOG };
        rels.push(RelInfo {
            name: vname.to_string(),
            oid: virtual_oid(vname),
            namespace: ns,
            kind: if info { "v" } else { "r" },
            schema: virtual_schema(vname),
            rows: 0,
            populated: true,
        });
    }
    // info-schema relations themselves, in their schema
    for vname in ["tables", "columns", "schemata"] {
        rels.push(RelInfo {
            name: vname.to_string(),
            oid: virtual_oid(vname),
            namespace: NS_INFO_SCHEMA,
            kind: "v",
            schema: virtual_schema(vname),
            rows: 0,
            populated: true,
        });
    }

    // Role catalog for pg_class.relacl / relowner and
    // pg_attribute.attacl (psql \dp / \z read these).
    let role_catalog = engine.roles_snapshot();
    let bootstrap_user = engine.bootstrap_user();

    // --- pg_class ---
    defs.push((
        "pg_class".into(),
        vec![
            col("oid", ColumnType::Long),
            col("relname", ColumnType::Symbol),
            col("relnamespace", ColumnType::Long),
            col("reltype", ColumnType::Long),
            col("reloftype", ColumnType::Long),
            col("relowner", ColumnType::Long),
            col("relam", ColumnType::Long),
            col("relfilenode", ColumnType::Long),
            col("reltablespace", ColumnType::Long),
            col("relpages", ColumnType::Long),
            col("reltuples", ColumnType::Float),
            col("relallvisible", ColumnType::Long),
            col("relallfrozen", ColumnType::Long),
            col("reltoastrelid", ColumnType::Long),
            col("relhasindex", ColumnType::Bool),
            col("relisshared", ColumnType::Bool),
            col("relpersistence", ColumnType::Symbol),
            col("relkind", ColumnType::Symbol),
            col("relnatts", ColumnType::Long),
            col("relchecks", ColumnType::Long),
            col("relhasrules", ColumnType::Bool),
            col("relhastriggers", ColumnType::Bool),
            col("relhassubclass", ColumnType::Bool),
            col("relrowsecurity", ColumnType::Bool),
            col("relforcerowsecurity", ColumnType::Bool),
            col("relfrozenxid", ColumnType::Long),
            col("relminmxid", ColumnType::Long),
            col("relispopulated", ColumnType::Bool),
            col("relreplident", ColumnType::Symbol),
            col("relispartition", ColumnType::Bool),
            col("relrewrite", ColumnType::Long),
            col("relacl", ColumnType::Symbol),
            col("reloptions", ColumnType::Symbol),
        ],
        rels.iter()
            .map(|r| {
                let owner_name: &str = role_catalog
                    .owners
                    .get(&r.name)
                    .map(|o| o.as_str())
                    .unwrap_or(bootstrap_user.as_str());
                let relowner_oid = engine
                    .role_def(owner_name)
                    .map(|d| d.oid as i64)
                    .unwrap_or(10);
                // aclitem[] text for user tables/views: owner first
                // (implicit all privileges), then explicit grants;
                // PUBLIC displays as the empty grantee. Anything else
                // (virtuals, sequences, indexes) keeps NULL (= the
                // default ACL) as before.
                let relacl_value = if r.namespace == NS_PUBLIC && (r.kind == "r" || r.kind == "v") {
                    let mut items: Vec<String> = vec![format!(
                        "{owner_name}={}/{}",
                        roles::acl_privilege_letters(roles::PRIV_ALL, false),
                        owner_name
                    )];
                    for ((table, grantee), (bits, go)) in &role_catalog.table_grants {
                        if table == &r.name && *bits != 0 {
                            let g = if grantee == roles::PUBLIC_GRANTEE {
                                ""
                            } else {
                                grantee.as_str()
                            };
                            items.push(format!(
                                "{}={}/{}",
                                g,
                                roles::acl_privilege_letters(*bits, *go),
                                owner_name
                            ));
                        }
                    }
                    let elems: Vec<String> = items
                        .iter()
                        .map(|i| format!("\"{}\"", i.replace('\\', "\\\\").replace('"', "\\\"")))
                        .collect();
                    txt(&format!("{{{}}}", elems.join(",")))
                } else {
                    nul()
                };
                vec![
                    lng(r.oid),
                    txt(&r.name),
                    lng(r.namespace),
                    lng(0),
                    lng(0),
                    lng(relowner_oid),
                    // Access method: heap (2) for tables/views, btree
                    // (403) for indexes, as in PostgreSQL. pgjdbc's
                    // getIndexInfo joins pg_am on relam.
                    lng(if r.kind == "i" { 403 } else { 2 }),
                    lng(r.oid),
                    lng(0),
                    // relpages: an (empty) btree index occupies one
                    // page in PostgreSQL; tables/views report 0 here.
                    lng(if r.kind == "i" { 1 } else { 0 }),
                    flt(r.rows as f64),
                    lng(0),
                    lng(0),
                    lng(0),
                    boolean(indexed_tables.contains(&r.name)),
                    boolean(false),
                    txt("p"),
                    txt(r.kind),
                    lng(r.schema.len() as i64),
                    lng(check_counts.get(&r.name).copied().unwrap_or(0)),
                    boolean(false),
                    boolean(false),
                    boolean(false),
                    boolean(false),
                    boolean(false),
                    lng(0),
                    lng(0),
                    boolean(r.populated),
                    txt("d"),
                    boolean(false),
                    lng(0),
                    relacl_value,
                    nul(),
                ]
            })
            .collect(),
    ));

    // --- pg_attribute ---
    let mut attr_rows: Vec<Vec<Value>> = Vec::new();
    for rel in &rels {
        // System columns (F10, constraints4): PostgreSQL lists
        // ctid/xmin/cmin/xmax/cmax/tableoid (attnum -1..-6) on
        // every ordinary table, values verified against the PG
        // 18.7 oracle (atttypid: tid 27, xid 28, cid 29, oid 26;
        // all attnotnull). Clients normally filter attnum > 0.
        if rel.kind == "r" {
            const SYSTEM_COLS: [(&str, i64, i64, i64, bool, &str); 6] = [
                ("ctid", -1, 27, 6, false, "p"),
                ("xmin", -2, 28, 4, true, "i"),
                ("cmin", -3, 29, 4, true, "i"),
                ("xmax", -4, 28, 4, true, "i"),
                ("cmax", -5, 29, 4, true, "i"),
                ("tableoid", -6, 26, 4, true, "i"),
            ];
            for (name, attnum, typid, len, byval, align) in SYSTEM_COLS {
                attr_rows.push(vec![
                    lng(rel.oid),
                    txt(name),
                    lng(attnum),
                    boolean(true),
                    lng(typid),
                    lng(len),
                    txt("p"),
                    boolean(byval),
                    txt(align),
                    lng(0),
                    lng(0),
                    lng(-1),
                    nul(),
                    nul(),
                    nul(),
                    nul(),
                    lng(-1),
                    lng(0),
                    txt(""),
                    txt(""),
                    txt(""),
                    boolean(false),
                    boolean(true),
                    lng(0),
                    boolean(false),
                ]);
            }
        }
        for (i, cdef) in rel.schema.iter().enumerate() {
            // attacl: explicit column grants only (NULL = default,
            // owner-implicit), as aclitem[] text for psql \dp.
            let attacl_value = {
                let mut items: Vec<String> = Vec::new();
                if rel.namespace == NS_PUBLIC && (rel.kind == "r" || rel.kind == "v") {
                    let owner_name: &str = role_catalog
                        .owners
                        .get(&rel.name)
                        .map(|o| o.as_str())
                        .unwrap_or(bootstrap_user.as_str());
                    for ((table, column, grantee), (bits, go)) in &role_catalog.column_grants {
                        if table == &rel.name && column == &cdef.name && *bits != 0 {
                            let g = if grantee == roles::PUBLIC_GRANTEE {
                                ""
                            } else {
                                grantee.as_str()
                            };
                            items.push(format!(
                                "{}={}/{}",
                                g,
                                roles::acl_privilege_letters(*bits, *go),
                                owner_name
                            ));
                        }
                    }
                }
                if items.is_empty() {
                    nul()
                } else {
                    let elems: Vec<String> = items
                        .iter()
                        .map(|i| format!("\"{}\"", i.replace('\\', "\\\\").replace('"', "\\\"")))
                        .collect();
                    txt(&format!("{{{}}}", elems.join(",")))
                }
            };
            let generated = expr_generated(engine, &rel.name, &cdef.name);
            let has_expr_default = expr_column_default(engine, &rel.name, &cdef.name).is_some();
            attr_rows.push(vec![
                lng(rel.oid),
                txt(&cdef.name),
                lng(i as i64 + 1),
                // Serial columns carry an implied NOT NULL (decision D9);
                // PRIMARY KEY columns are NOT NULL in PostgreSQL (N4).
                boolean(
                    matches!(cdef.default, Some(ColumnDefault::NextVal(_)))
                        || pk_cols.contains(&(rel.name.clone(), cdef.name.clone())),
                ),
                lng(pg_type_oid(cdef)),
                lng(typlen(cdef)),
                txt(if cdef.ty == ColumnType::Symbol {
                    "x"
                } else {
                    "p"
                }),
                boolean(cdef.ty != ColumnType::Symbol),
                txt("i"),
                lng(0),
                lng(0),
                lng(-1),
                attacl_value,
                nul(),
                nul(),
                // PostgreSQL reports attmissingval NULL for ordinary
                // defaults and generated columns (defaults are exposed
                // via pg_attrdef / information_schema.column_default).
                nul(),
                lng(i64::from(cdef.pg_type_typmod().1)),
                lng(0),
                txt(""),
                txt(if generated.is_some() { "s" } else { "" }),
                txt(""),
                boolean(false),
                boolean(true),
                lng(0),
                boolean(cdef.default.is_some() || has_expr_default || generated.is_some()),
            ]);
        }
    }
    defs.push((
        "pg_attribute".into(),
        vec![
            col("attrelid", ColumnType::Long),
            col("attname", ColumnType::Symbol),
            col("attnum", ColumnType::Long),
            col("attnotnull", ColumnType::Bool),
            col("atttypid", ColumnType::Long),
            col("attlen", ColumnType::Long),
            col("attstorage", ColumnType::Symbol),
            col("attbyval", ColumnType::Bool),
            col("attalign", ColumnType::Symbol),
            col("attndims", ColumnType::Long),
            col("attcollation", ColumnType::Long),
            col("attstattarget", ColumnType::Long),
            col("attacl", ColumnType::Symbol),
            col("attoptions", ColumnType::Symbol),
            col("attfdwoptions", ColumnType::Symbol),
            col("attmissingval", ColumnType::Symbol),
            col("atttypmod", ColumnType::Long),
            col("attcacheoff", ColumnType::Long),
            col("attcompression", ColumnType::Symbol),
            col("attgenerated", ColumnType::Symbol),
            col("attidentity", ColumnType::Symbol),
            col("attisdropped", ColumnType::Bool),
            col("attislocal", ColumnType::Bool),
            col("attinhcount", ColumnType::Long),
            col("atthasdef", ColumnType::Bool),
        ],
        attr_rows,
    ));

    // --- pg_type ---
    let builtin_types: [(i64, &str, i64, &str); 16] = [
        (16, "bool", 1, "B"),
        (20, "int8", 8, "N"),
        (21, "int2", 2, "N"),
        (23, "int4", 4, "N"),
        (25, "text", -1, "S"),
        (700, "float4", 4, "N"),
        (701, "float8", 8, "N"),
        (1042, "bpchar", -1, "S"),
        (1043, "varchar", -1, "S"),
        (19, "name", 64, "S"),
        (26, "oid", 4, "N"),
        (2205, "regclass", 4, "N"),
        (1700, "numeric", -1, "N"),
        (2950, "uuid", 16, "U"),
        // OID 705 (unknown): bare `SELECT ?` and NULL-typed results
        // carry it on the wire; without a pg_type row pgjdbc's
        // TypeInfoCache.getSQLType NPEs. PG: typlen -2,
        // category 'X', pseudo-type.
        (705, "unknown", -2, "X"),
        (17, "bytea", -1, "U"),
    ];
    let typarray_of = |oid: i64| -> i64 {
        match oid {
            16 => 1000,
            21 => 1005,
            23 => 1007,
            20 => 1016,
            700 => 1021,
            701 => 1022,
            25 => 1009,
            1042 => 1014,
            1043 => 1015,
            19 => 1003,
            26 => 1028,
            2205 => 2210,
            1700 => 1231,
            2950 => 2951,
            17 => 1001,
            _ => 0,
        }
    };
    defs.push((
        "pg_type".into(),
        vec![
            col("oid", ColumnType::Long),
            col("typname", ColumnType::Symbol),
            col("typnamespace", ColumnType::Long),
            col("typowner", ColumnType::Long),
            col("typlen", ColumnType::Long),
            col("typbyval", ColumnType::Bool),
            col("typtype", ColumnType::Symbol),
            col("typcategory", ColumnType::Symbol),
            col("typispreferred", ColumnType::Bool),
            col("typisdefined", ColumnType::Bool),
            col("typdelim", ColumnType::Symbol),
            col("typrelid", ColumnType::Long),
            col("typelem", ColumnType::Long),
            col("typarray", ColumnType::Long),
            col("typinput", ColumnType::Long),
            col("typoutput", ColumnType::Long),
            col("typreceive", ColumnType::Long),
            col("typsend", ColumnType::Long),
            col("typmodin", ColumnType::Long),
            col("typmodout", ColumnType::Long),
            col("typanalyze", ColumnType::Long),
            col("typalign", ColumnType::Symbol),
            col("typstorage", ColumnType::Symbol),
            col("typnotnull", ColumnType::Bool),
            col("typbasetype", ColumnType::Long),
            col("typtypmod", ColumnType::Long),
            col("typndims", ColumnType::Long),
            col("typcollation", ColumnType::Long),
            col("typdefaultbin", ColumnType::Symbol),
            col("typdefault", ColumnType::Symbol),
            col("typacl", ColumnType::Symbol),
        ],
        builtin_types
            .iter()
            .map(|(oid, name, len, cat)| {
                // Real PostgreSQL input/output function OIDs
                // follow-up): clients compare `typinput` against builtin
                // regproc literals such as `'boolin'::regproc`.
                let (tin, tout) = pg_type_io_oids(*oid);
                vec![
                    lng(*oid),
                    txt(name),
                    lng(NS_PG_CATALOG),
                    lng(10),
                    lng(*len),
                    boolean(*len > 0),
                    // PG: `unknown` is a pseudo-type (typtype 'p').
                    txt(if *oid == 705 { "p" } else { "b" }),
                    txt(cat),
                    boolean(false),
                    boolean(true),
                    txt(","),
                    lng(0),
                    lng(0),
                    lng(typarray_of(*oid)),
                    lng(tin),
                    lng(tout),
                    lng(0),
                    lng(0),
                    lng(0),
                    lng(0),
                    lng(0),
                    txt("i"),
                    txt("p"),
                    boolean(false),
                    lng(0),
                    lng(-1),
                    lng(0),
                    lng(0),
                    nul(),
                    nul(),
                    nul(),
                ]
            })
            // Extra builtin types asyncpg discovers at connect time. Without
            // these rows `conn.fetchval` for char/int2vector/int2[]/oidvector/
            // oid[]/inet returns None and asyncpg has no codec, even though
            // the column OIDs the wire layer emits are real. `typelem` marks
            // the array/vector element OID; `typinput = -1` is the same
            // never-equal regproc sentinel used for `array_in` elsewhere, so
            // asyncpg's `typinput='pg_catalog.array_in'::regproc` array
            // detection recognises the array forms.
            .chain(
                [
                    // oid, name, typlen, byval, category, typelem, typarray, typinput, align
                    (18i64, "char", 1i64, true, "S", 0i64, 1002i64, 0i64, "c"),
                    (22, "int2vector", -2, false, "A", 21, 1006, 0, "i"),
                    (1005, "_int2", -1, false, "A", 21, 0, -1, "i"),
                    (30, "oidvector", -2, false, "A", 26, 1013, 0, "i"),
                    (1028, "_oid", -1, false, "A", 26, 0, -1, "i"),
                    (869, "inet", -1, false, "I", 0, 1041, 0, "i"),
                    // PG array aliases for name and "char" (asyncpg/SQLAlchemy
                    // resolve these by typname at connect time.
                    (1003, "_name", -1, false, "A", 19, 0, -1, "i"),
                    (1002, "_char", -1, false, "A", 18, 0, -1, "i"),
                    (1041, "_inet", -1, false, "A", 869, 0, -1, "i"),
                    (1006, "_int2vector", -1, false, "A", 22, 0, -1, "i"),
                    (1013, "_oidvector", -1, false, "A", 30, 0, -1, "i"),
                    (2210, "_regclass", -1, false, "A", 2205, 0, -1, "i"),
                    // Temporal scalars. `typelem`/`typarray`
                    // are the real PostgreSQL OIDs so clients that resolve
                    // type names / array element types from pg_type work.
                    // oid, name, typlen, byval, category, typelem, typarray, typinput, align
                    (1082, "date", 4, true, "D", 0, 1182, 0, "i"),
                    (1083, "time", 8, true, "D", 0, 1183, 0, "i"),
                    (1114, "timestamp", 8, true, "D", 0, 1115, 0, "i"),
                    (1184, "timestamptz", 8, true, "D", 0, 1185, 0, "i"),
                    (1186, "interval", 16, false, "T", 0, 1187, 0, "i"),
                    (1266, "timetz", 12, false, "D", 0, 1270, 0, "i"),
                    // Array types (category 'A', typelem = element oid).
                    (1182, "_date", -1, false, "A", 1082, 0, -1, "i"),
                    (1183, "_time", -1, false, "A", 1083, 0, -1, "i"),
                    (1115, "_timestamp", -1, false, "A", 1114, 0, -1, "i"),
                    (1185, "_timestamptz", -1, false, "A", 1184, 0, -1, "i"),
                    (1187, "_interval", -1, false, "A", 1186, 0, -1, "i"),
                    (1270, "_timetz", -1, false, "A", 1266, 0, -1, "i"),
                    (1009, "_text", -1, false, "A", 25, 0, -1, "i"),
                    (1000, "_bool", -1, false, "A", 16, 0, -1, "i"),
                    (1007, "_int4", -1, false, "A", 23, 0, -1, "i"),
                    (1016, "_int8", -1, false, "A", 20, 0, -1, "i"),
                    (1021, "_float4", -1, false, "A", 700, 0, -1, "i"),
                    (1022, "_float8", -1, false, "A", 701, 0, -1, "i"),
                    (1014, "_bpchar", -1, false, "A", 1042, 0, -1, "i"),
                    (1015, "_varchar", -1, false, "A", 1043, 0, -1, "i"),
                    (1231, "_numeric", -1, false, "A", 1700, 0, -1, "i"),
                    (2951, "_uuid", -1, false, "A", 2950, 0, -1, "i"),
                    (1001, "_bytea", -1, false, "A", 17, 0, -1, "i"),
                    // JSON types and their arrays.
                    (114, "json", -1, false, "U", 0, 199, 0, "i"),
                    (3802, "jsonb", -1, false, "U", 0, 3807, 0, "i"),
                    (199, "_json", -1, false, "A", 114, 0, -1, "i"),
                    (3807, "_jsonb", -1, false, "A", 3802, 0, -1, "i"),
                ]
                .into_iter()
                .map(|(oid, name, len, byval, cat, elem, array, _input, align)| {
                    // Arrays: real `array_in`/`array_out` OIDs (750/751),
                    // matching `'pg_catalog.array_in'::regproc` literals
                    //.
                    let (tin, tout) = pg_type_io_oids(oid);
                    vec![
                        lng(oid),
                        txt(name),
                        lng(NS_PG_CATALOG),
                        lng(10),
                        lng(len),
                        boolean(byval),
                        txt("b"),
                        txt(cat),
                        boolean(false),
                        boolean(true),
                        txt(","),
                        lng(0),
                        lng(elem),
                        lng(array),
                        lng(tin),
                        lng(tout),
                        lng(0),
                        lng(0),
                        lng(0),
                        lng(0),
                        lng(0),
                        txt(align),
                        txt("p"),
                        boolean(false),
                        lng(0),
                        lng(-1),
                        lng(0),
                        lng(0),
                        nul(),
                        nul(),
                        nul(),
                    ]
                }),
            )
            .collect(),
    ));

    // --- pg_database ---
    defs.push((
        "pg_database".into(),
        vec![
            col("oid", ColumnType::Long),
            col("datname", ColumnType::Symbol),
            col("datdba", ColumnType::Long),
            col("encoding", ColumnType::Long),
            col("datlocprovider", ColumnType::Symbol),
            col("datistemplate", ColumnType::Bool),
            col("datallowconn", ColumnType::Bool),
            col("datconnlimit", ColumnType::Long),
            col("dattablespace", ColumnType::Long),
            col("datcollate", ColumnType::Symbol),
            col("datctype", ColumnType::Symbol),
            col("datcollversion", ColumnType::Symbol),
            col("datacl", ColumnType::Symbol),
            col("daticulocale", ColumnType::Symbol),
            col("daticurules", ColumnType::Symbol),
        ],
        vec![vec![
            lng(16384),
            txt("esuyo"),
            lng(10),
            lng(6),
            txt("c"),
            boolean(false),
            boolean(true),
            lng(-1),
            lng(1663),
            txt("C.UTF-8"),
            txt("C.UTF-8"),
            nul(),
            nul(),
            nul(),
            nul(),
        ]],
    ));

    // --- pg_roles / pg_user / pg_authid / pg_auth_members ---
    // Real rows from the role catalog (plus the virtual bootstrap
    // superuser when it has no catalog row). Password verifiers are
    // masked (NULL) unless the calling identity is superuser.
    {
        let role_defs = engine.all_role_defs();
        let ident = super::roles::current_identity();
        let show_passwords = ident.superuser;
        let valid_until = |d: &super::roles::RoleDef| match d.valid_until_ns {
            Some(ns) => Value::Timestamp(ns),
            None => nul(),
        };
        let mut pg_roles_rows: Vec<Vec<Value>> = Vec::new();
        let mut pg_user_rows: Vec<Vec<Value>> = Vec::new();
        let mut pg_authid_rows: Vec<Vec<Value>> = Vec::new();
        for d in &role_defs {
            let password = if show_passwords {
                d.pg_verifier().map(|v| txt(&v)).unwrap_or_else(nul)
            } else {
                nul()
            };
            // N6 parity: non-superusers see the PostgreSQL mask
            // (`********`) in pg_roles.rolpassword when a verifier
            // exists, not NULL. pg_user.usepassword stays NULL.
            let roles_password = if show_passwords {
                d.pg_verifier().map(|v| txt(&v)).unwrap_or_else(nul)
            } else if d.pg_verifier().is_some() {
                txt("********")
            } else {
                nul()
            };
            pg_roles_rows.push(vec![
                lng(d.oid as i64),
                txt(&d.name),
                boolean(d.superuser),
                boolean(d.inherit),
                boolean(d.createrole),
                boolean(d.createdb),
                boolean(d.login),
                boolean(false),
                lng(d.connlimit),
                roles_password,
                valid_until(d),
                boolean(false),
                nul(),
            ]);
            pg_user_rows.push(vec![
                lng(d.oid as i64),
                txt(&d.name),
                lng(d.oid as i64),
                boolean(d.createdb),
                boolean(d.superuser),
                boolean(false),
                nul(),
                boolean(false),
                nul(),
                valid_until(d),
                nul(),
            ]);
            pg_authid_rows.push(vec![
                lng(d.oid as i64),
                txt(&d.name),
                boolean(d.superuser),
                boolean(d.inherit),
                boolean(d.createrole),
                boolean(d.createdb),
                boolean(d.login),
                boolean(false),
                boolean(false),
                lng(d.connlimit),
                password,
                valid_until(d),
            ]);
        }
        defs.push((
            "pg_roles".into(),
            vec![
                col("oid", ColumnType::Long),
                col("rolname", ColumnType::Symbol),
                col("rolsuper", ColumnType::Bool),
                col("rolinherit", ColumnType::Bool),
                col("rolcreaterole", ColumnType::Bool),
                col("rolcreatedb", ColumnType::Bool),
                col("rolcanlogin", ColumnType::Bool),
                col("rolreplication", ColumnType::Bool),
                col("rolconnlimit", ColumnType::Long),
                col("rolpassword", ColumnType::Symbol),
                col("rolvaliduntil", ColumnType::Timestamp),
                col("rolbypassrls", ColumnType::Bool),
                col("rolconfig", ColumnType::Symbol),
            ],
            pg_roles_rows,
        ));
        defs.push((
            "pg_user".into(),
            vec![
                col("oid", ColumnType::Long),
                col("usename", ColumnType::Symbol),
                col("usesysid", ColumnType::Long),
                col("usecreatedb", ColumnType::Bool),
                col("usesuper", ColumnType::Bool),
                col("userepl", ColumnType::Bool),
                col("usepassword", ColumnType::Symbol),
                col("usebypassrls", ColumnType::Bool),
                col("passwd", ColumnType::Symbol),
                col("valuntil", ColumnType::Timestamp),
                col("useconfig", ColumnType::Symbol),
            ],
            pg_user_rows,
        ));
        defs.push((
            "pg_authid".into(),
            vec![
                col("oid", ColumnType::Long),
                col("rolname", ColumnType::Symbol),
                col("rolsuper", ColumnType::Bool),
                col("rolinherit", ColumnType::Bool),
                col("rolcreaterole", ColumnType::Bool),
                col("rolcreatedb", ColumnType::Bool),
                col("rolcanlogin", ColumnType::Bool),
                col("rolreplication", ColumnType::Bool),
                col("rolbypassrls", ColumnType::Bool),
                col("rolconnlimit", ColumnType::Long),
                col("rolpassword", ColumnType::Symbol),
                col("rolvaliduntil", ColumnType::Timestamp),
            ],
            pg_authid_rows,
        ));
        let catalog = engine.roles_snapshot();
        let oid_of = |name: &str| -> i64 {
            role_defs
                .iter()
                .find(|d| d.name == name)
                .map(|d| d.oid as i64)
                .unwrap_or(0)
        };
        let mut member_rows: Vec<Vec<Value>> = Vec::new();
        let mut next_oid: i64 = AUTH_MEMBERS_OID_BASE;
        for (member, granted) in &catalog.memberships {
            for (role, admin) in granted {
                member_rows.push(vec![
                    lng(next_oid),
                    lng(oid_of(role)),
                    lng(oid_of(member)),
                    lng(oid_of(&engine.bootstrap_user())),
                    boolean(*admin),
                    boolean(true),
                    boolean(true),
                ]);
                next_oid += 1;
            }
        }
        defs.push((
            "pg_auth_members".into(),
            vec![
                col("oid", ColumnType::Long),
                col("roleid", ColumnType::Long),
                col("member", ColumnType::Long),
                col("grantor", ColumnType::Long),
                col("admin_option", ColumnType::Bool),
                col("inherit_option", ColumnType::Bool),
                col("set_option", ColumnType::Bool),
            ],
            member_rows,
        ));
    }

    // --- pg_settings ---
    // No `is_superuser` row: PostgreSQL's pg_settings (pg_show_all_settings)
    // carries no such entry (verified against PG 18.7); the value is
    // only visible via current_setting/SHOW/ParameterStatus.
    let settings: [(&str, &str, &str); 14] = [
        ("server_version", "16.0 (esuyo-tsdb 0.1)", "string"),
        ("server_encoding", "UTF8", "string"),
        ("client_encoding", "UTF8", "string"),
        ("DateStyle", "ISO, MDY", "string"),
        ("TimeZone", "UTC", "string"),
        ("integer_datetimes", "on", "bool"),
        ("standard_conforming_strings", "on", "bool"),
        ("search_path", "\"$user\", public", "string"),
        ("application_name", "", "string"),
        ("IntervalStyle", "postgres", "string"),
        ("default_transaction_read_only", "off", "bool"),
        ("max_index_keys", "32", "int"),
        ("default_transaction_isolation", "read committed", "string"),
        ("transaction_isolation", "read committed", "string"),
    ];
    defs.push((
        "pg_settings".into(),
        vec![
            col("name", ColumnType::Symbol),
            col("setting", ColumnType::Symbol),
            col("unit", ColumnType::Symbol),
            col("category", ColumnType::Symbol),
            col("short_desc", ColumnType::Symbol),
            col("extra_desc", ColumnType::Symbol),
            col("context", ColumnType::Symbol),
            col("vartype", ColumnType::Symbol),
            col("source", ColumnType::Symbol),
            col("min_val", ColumnType::Symbol),
            col("max_val", ColumnType::Symbol),
            col("enumvals", ColumnType::Symbol),
            col("boot_val", ColumnType::Symbol),
            col("reset_val", ColumnType::Symbol),
            col("sourcefile", ColumnType::Symbol),
            col("sourceline", ColumnType::Long),
        ],
        settings
            .iter()
            .map(|(n, v, t)| {
                // The `setting` column follows the session (#176):
                // a set_config/SET value wins over the boot default;
                // boot_val/reset_val below stay the static defaults.
                let current = super::expr::session_setting_value(n);
                vec![
                    txt(n),
                    txt(&current),
                    nul(),
                    txt("Client Connection Defaults"),
                    txt(n),
                    nul(),
                    txt("user"),
                    txt(t),
                    txt("default"),
                    nul(),
                    nul(),
                    nul(),
                    txt(v),
                    txt(v),
                    nul(),
                    nul(),
                ]
            })
            .collect(),
    ));

    // --- empty stubs with the right columns ---
    defs.push((
        "pg_proc".into(),
        vec![
            col("oid", ColumnType::Long),
            col("proname", ColumnType::Symbol),
            col("pronamespace", ColumnType::Long),
            col("proowner", ColumnType::Long),
            col("prolang", ColumnType::Long),
            col("procost", ColumnType::Float),
            col("prorows", ColumnType::Float),
            col("proparallel", ColumnType::Symbol),
            col("pronargs", ColumnType::Long),
            col("pronargtypes", ColumnType::Symbol),
            col("proargtypes", ColumnType::Symbol),
            col("proallargtypes", ColumnType::Symbol),
            col("proargmodes", ColumnType::Symbol),
            col("proargnames", ColumnType::Symbol),
            col("proargdefaults", ColumnType::Symbol),
            col("protrftypes", ColumnType::Symbol),
            col("prorettype", ColumnType::Long),
            col("prosupport", ColumnType::Long),
            col("prokind", ColumnType::Symbol),
            col("prosecdef", ColumnType::Bool),
            col("proleakproof", ColumnType::Bool),
            col("proisstrict", ColumnType::Bool),
            col("proretset", ColumnType::Bool),
            col("provolatile", ColumnType::Symbol),
            col("prosrc", ColumnType::Symbol),
            col("probin", ColumnType::Symbol),
            col("proconfig", ColumnType::Symbol),
            col("proacl", ColumnType::Symbol),
        ],
        // sql-udf hook: user-defined functions appear as pg_proc
        // rows (builtins stay unenumerated, as before) so psql
        // `\df` lists them.
        super::udf::pg_proc_rows(engine),
    ));
    defs.push((
        "pg_index".into(),
        vec![
            col("indexrelid", ColumnType::Long),
            col("indrelid", ColumnType::Long),
            col("indnatts", ColumnType::Long),
            col("indnattsprops", ColumnType::Long),
            col("indisunique", ColumnType::Bool),
            col("indisprimary", ColumnType::Bool),
            col("indisexclusion", ColumnType::Bool),
            col("indimmediate", ColumnType::Bool),
            col("indisclustered", ColumnType::Bool),
            col("indisvalid", ColumnType::Bool),
            col("indcheckxmin", ColumnType::Bool),
            col("indisready", ColumnType::Bool),
            col("indislive", ColumnType::Bool),
            col("indisreplident", ColumnType::Bool),
            // int2vector (OID 22) in PG: the typmod marker makes
            // `pg_typeof(indkey)` report `int2vector`.
            col_t(
                "indkey",
                ColumnType::Symbol,
                crate::types::SYMBOL_INT2VECTOR_TYPMOD,
            ),
            col("indcollation", ColumnType::Symbol),
            col("indclass", ColumnType::Symbol),
            // int2vector like indkey (PG position, after indclass):
            // pgjdbc getIndexInfo reads indoption[ordinal_position-1]
            // bit 0 for ASC_OR_DESC.
            col_t(
                "indoption",
                ColumnType::Symbol,
                crate::types::SYMBOL_INT2VECTOR_TYPMOD,
            ),
            col("indexprs", ColumnType::Symbol),
            col("indpred", ColumnType::Symbol),
            // PostgreSQL 11+ / 15+ columns read by SQLAlchemy 2.x and
            // pgjdbc. INCLUDE columns are not modelled, so indnkeyatts
            // equals indnatts and NULLS NOT DISTINCT is always false.
            col("indnkeyatts", ColumnType::Long),
            col("indnullsnotdistinct", ColumnType::Bool),
        ],
        // One index per PRIMARY KEY / UNIQUE constraint. Clients
        // (SQLAlchemy get_indexes, pgjdbc getIndexInfo) read these
        // directly; no index is invented for ordinary columns.
        index_constraints
            .iter()
            .map(|c| {
                let relid = users
                    .iter()
                    .find(|u| u.name == c.table)
                    .map_or(0, |u| u.oid);
                let col_positions = users
                    .iter()
                    .find(|u| u.name == c.table)
                    .map(|u| {
                        c.columns
                            .iter()
                            .map(|name| {
                                u.schema
                                    .iter()
                                    .position(|d| d.name == *name)
                                    .map_or(0, |p| p as i64 + 1)
                            })
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                let indkey = col_positions
                    .iter()
                    .map(i64::to_string)
                    .collect::<Vec<_>>()
                    .join(" ");
                // Constraint indexes are ASC NULLS LAST per column.
                let indoption = vec!["0"; col_positions.len()].join(" ");
                // pg_get_indexdef has no engine handle; publish the
                // definition alongside the row it describes.
                super::catalog_meta::set_definition(
                    index_oid_of(c),
                    format!(
                        "CREATE UNIQUE INDEX {} ON public.{} USING btree ({})",
                        c.name,
                        c.table,
                        c.columns.join(", ")
                    ),
                );
                vec![
                    lng(index_oid_of(c)),
                    lng(relid),
                    lng(col_positions.len() as i64),
                    lng(col_positions.len() as i64),
                    boolean(true),
                    boolean(c.kind == super::catalog_meta::ConstraintKind::PrimaryKey),
                    boolean(false),
                    boolean(true),
                    boolean(false),
                    boolean(true),
                    boolean(false),
                    boolean(true),
                    boolean(true),
                    boolean(false),
                    txt(&indkey),
                    nul(),
                    nul(),
                    txt(&indoption),
                    nul(),
                    nul(),
                    lng(col_positions.len() as i64), // indnkeyatts
                    boolean(false),                  // indnullsnotdistinct
                ]
            })
            .collect(),
    ));
    // Secondary-index pg_index rows (appended to the def above):
    // indisunique from the definition; PRIMARY KEY bit always
    // false (a unique index is not a constraint — pg_constraint
    // gains no row). pg_get_indexdef resolves via the side-channel
    // definition registry keyed by the same synthetic oid.
    if let Some(def) = defs.iter_mut().find(|(n, _, _)| n == "pg_index") {
        for index in sec_indexes.iter() {
            if is_constraint_backed(index) {
                continue;
            }
            let table = &index.def.table;
            let owner = users.iter().find(|u| u.name.eq_ignore_ascii_case(table));
            let relid = owner.map_or(0, |u| u.oid);
            let col_positions: Vec<i64> = owner
                .map(|u| {
                    index
                        .def
                        .columns
                        .iter()
                        .map(|name| {
                            u.schema
                                .iter()
                                .position(|d| d.name.eq_ignore_ascii_case(name))
                                .map_or(0, |p| p as i64 + 1)
                        })
                        .collect()
                })
                .unwrap_or_default();
            let indkey = col_positions
                .iter()
                .map(i64::to_string)
                .collect::<Vec<_>>()
                .join(" ");
            super::catalog_meta::set_definition(sec_oid_of(index), index.def.definition_sql());
            def.2.push(vec![
                lng(sec_oid_of(index)),
                lng(relid),
                lng(col_positions.len() as i64),
                lng(col_positions.len() as i64),
                boolean(index.def.unique),
                boolean(false),
                boolean(false),
                boolean(true),
                boolean(false),
                boolean(true),
                boolean(false),
                boolean(true),
                boolean(true),
                boolean(false),
                txt(&indkey),
                nul(),
                nul(),
                txt(&index.def.indoption_sql()),
                nul(),
                nul(),
                lng(col_positions.len() as i64), // indnkeyatts
                boolean(false),                  // indnullsnotdistinct
            ]);
        }
    }
    defs.push((
        "pg_constraint".into(),
        vec![
            col("oid", ColumnType::Long),
            col("conname", ColumnType::Symbol),
            col("connamespace", ColumnType::Long),
            col("contype", ColumnType::Symbol),
            col("condeferrable", ColumnType::Bool),
            col("condeferred", ColumnType::Bool),
            col("convalidated", ColumnType::Bool),
            col("conrelid", ColumnType::Long),
            col("contypid", ColumnType::Long),
            col("conindid", ColumnType::Long),
            col("conparentid", ColumnType::Long),
            col("confrelid", ColumnType::Long),
            col("confupdtype", ColumnType::Symbol),
            col("confdeltype", ColumnType::Symbol),
            col("confmatchtype", ColumnType::Symbol),
            col("conislocal", ColumnType::Bool),
            col("coninhcount", ColumnType::Long),
            col("connoinherit", ColumnType::Bool),
            col("conkey", ColumnType::Symbol),
            col("confkey", ColumnType::Symbol),
            col("conpfeqop", ColumnType::Symbol),
            col("conppeqop", ColumnType::Symbol),
            col("conffeqop", ColumnType::Symbol),
            col("confdelsetcols", ColumnType::Symbol),
            col("conexclop", ColumnType::Symbol),
            col("conbin", ColumnType::Symbol),
        ],
        constraints
            .iter()
            .map(|c| {
                let relid = users
                    .iter()
                    .find(|u| u.name == c.table)
                    .map_or(0, |u| u.oid);
                let confrelid = c
                    .ref_table
                    .as_ref()
                    .and_then(|t| users.iter().find(|u| &u.name == t))
                    .map_or(0, |u| u.oid);
                // conkey/confkey are int2[] columns: PostgreSQL's text output
                // is a brace array literal (`{1,2}`), which pgjdbc splits on
                // commas. confkey is populated only for foreign keys.
                let conkey = users
                    .iter()
                    .find(|u| u.name == c.table)
                    .map(|u| {
                        c.columns
                            .iter()
                            .map(|name| {
                                u.schema
                                    .iter()
                                    .position(|d| d.name == *name)
                                    .map_or(0, |p| p as i64 + 1)
                            })
                            .collect::<Vec<i64>>()
                    })
                    .unwrap_or_default();
                let conkey = format!(
                    "{{{}}}",
                    conkey
                        .iter()
                        .map(i64::to_string)
                        .collect::<Vec<_>>()
                        .join(",")
                );
                let confkey: Option<String> = if c.kind == ConstraintKind::ForeignKey {
                    c.ref_table.as_ref().and_then(|t| {
                        users.iter().find(|u| &u.name == t).map(|u| {
                            let keys: Vec<i64> = c
                                .ref_columns
                                .iter()
                                .map(|name| {
                                    u.schema
                                        .iter()
                                        .position(|d| d.name == *name)
                                        .map_or(0, |p| p as i64 + 1)
                                })
                                .collect();
                            format!(
                                "{{{}}}",
                                keys.iter()
                                    .map(i64::to_string)
                                    .collect::<Vec<_>>()
                                    .join(",")
                            )
                        })
                    })
                } else {
                    None
                };
                // Same definition registry as pg_get_indexdef. CHECK
                // expressions come from the table's enforcement state.
                let check_def = if c.kind == ConstraintKind::Check {
                    let cat = engine
                        .catalog()
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    cat.iter()
                        .find(|(n, _)| **n == c.table)
                        .and_then(|(_, h)| {
                            h.enforcement()
                                .checks
                                .iter()
                                .find(|d| d.name == c.name)
                                .map(|d| d.expr_sql.clone())
                        })
                        .map(|sql| format!("CHECK (({sql}))"))
                } else {
                    None
                };
                let def = match c.kind {
                    ConstraintKind::PrimaryKey => {
                        format!("PRIMARY KEY ({})", c.columns.join(", "))
                    }
                    ConstraintKind::Unique => {
                        format!("UNIQUE ({})", c.columns.join(", "))
                    }
                    ConstraintKind::ForeignKey => format!(
                        "FOREIGN KEY ({}) REFERENCES {}({})",
                        c.columns.join(", "),
                        c.ref_table.as_deref().unwrap_or(""),
                        c.ref_columns.join(", ")
                    ),
                    ConstraintKind::Check => check_def.unwrap_or_default(),
                    ConstraintKind::NotNull => c
                        .columns
                        .first()
                        .map(|col| format!("NOT NULL {col}"))
                        .unwrap_or_default(),
                };
                if !def.is_empty() {
                    super::catalog_meta::set_definition(constraint_oid_assigned(c), def);
                }
                vec![
                    lng(constraint_oid_assigned(c)),
                    txt(&c.name),
                    lng(NS_PUBLIC),
                    txt(c.kind.pg_code()),
                    boolean(false),
                    boolean(false),
                    boolean(true),
                    lng(relid),
                    lng(0),
                    lng(index_oid_of(c)),
                    lng(0),
                    lng(confrelid),
                    txt("a"),
                    txt("a"),
                    txt("s"),
                    boolean(true),
                    lng(0),
                    boolean(!matches!(
                        c.kind,
                        ConstraintKind::Check | ConstraintKind::NotNull
                    )),
                    txt(&conkey),
                    match &confkey {
                        Some(k) => txt(k),
                        None => nul(),
                    },
                    nul(),
                    nul(),
                    nul(),
                    nul(),
                    nul(),
                    nul(),
                ]
            })
            .collect(),
    ));
    // Internal key-ordinal rows. `LATERAL unnest(ix.indkey) WITH
    // ORDINALITY` / `unnest(co.conkey)` from SQLAlchemy and pgjdbc is
    // rewritten (see sql/tvf.rs) into a plain join against this view.
    // Columns are ordered [attnum, ordinality, relid] so an alias of
    // `u(attnum, ordinality)` leaves `relid` available for the link
    // predicate added by the rewrite. Each key ordinal is published
    // under both its backing-index oid and its constraint oid.
    let mut key_rows: Vec<Vec<Value>> = Vec::new();
    for c in constraints.iter() {
        if c.columns.is_empty() {
            continue;
        }
        let col_positions = users
            .iter()
            .find(|u| u.name == c.table)
            .map(|u| {
                c.columns
                    .iter()
                    .map(|name| {
                        u.schema
                            .iter()
                            .position(|d| d.name == *name)
                            .map_or(0, |p| p as i64 + 1)
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let idx_oid = index_oid_of(c);
        for (ord, pos) in col_positions.into_iter().enumerate() {
            let ordinality = ord as i64 + 1;
            if idx_oid != 0 {
                key_rows.push(vec![lng(pos), lng(ordinality), lng(idx_oid)]);
            }
            key_rows.push(vec![
                lng(pos),
                lng(ordinality),
                lng(constraint_oid_assigned(c)),
            ]);
        }
    }
    // Secondary indexes (CREATE INDEX) have no pg_constraint row, but
    // pgjdbc's getIndexInfo expands pg_index.indkey for every index;
    // without rows here the _key_columns join drops secondary indexes
    //.
    for index in sec_indexes.iter() {
        if is_constraint_backed(index) {
            continue;
        }
        let owner = users
            .iter()
            .find(|u| u.name.eq_ignore_ascii_case(&index.def.table));
        let idx_oid = sec_oid_of(index);
        for (ord, name) in index.def.columns.iter().enumerate() {
            let pos = owner
                .map(|u| {
                    u.schema
                        .iter()
                        .position(|d| d.name.eq_ignore_ascii_case(name))
                        .map_or(0, |p| p as i64 + 1)
                })
                .unwrap_or(0);
            key_rows.push(vec![lng(pos), lng(ord as i64 + 1), lng(idx_oid)]);
        }
    }
    defs.push((
        "_key_columns".into(),
        vec![
            col("attnum", ColumnType::Long),
            col("ordinality", ColumnType::Long),
            col("relid", ColumnType::Long),
        ],
        key_rows,
    ));
    defs.push((
        "pg_sequence".into(),
        vec![
            col("seqrelid", ColumnType::Long),
            col("seqtypid", ColumnType::Long),
            col("seqstart", ColumnType::Long),
            col("seqincrement", ColumnType::Long),
            col("seqmax", ColumnType::Long),
            col("seqmin", ColumnType::Long),
            col("seqcache", ColumnType::Long),
            col("seqcycle", ColumnType::Bool),
        ],
        super::catalog_meta::gather_sequences(engine)
            .into_iter()
            .map(|q| {
                let (max, min, typid) = match q.ty {
                    ColumnType::Short => (32767, 1, 21),
                    ColumnType::Int => (2_147_483_647, 1, 23),
                    _ => (9_223_372_036_854_775_807, 1, 20),
                };
                vec![
                    lng(super::catalog_meta::sequence_oid(q.id)),
                    lng(typid),
                    lng(1),
                    lng(1),
                    lng(max),
                    lng(min),
                    lng(1),
                    boolean(false),
                ]
            })
            .collect(),
    ));
    defs.push((
        "pg_description".into(),
        vec![
            col("objoid", ColumnType::Long),
            col("classoid", ColumnType::Long),
            col("objsubid", ColumnType::Long),
            col("description", ColumnType::Symbol),
        ],
        Vec::new(),
    ));
    defs.push((
        "pg_attrdef".into(),
        vec![
            col("oid", ColumnType::Long),
            col("adrelid", ColumnType::Long),
            col("adnum", ColumnType::Long),
            col("adbin", ColumnType::Symbol),
        ],
        {
            // Identity-hashed candidates in their own [800k, 900k)
            // class range, probed collision-free: the previous
            // sequential counter from 700_000 collided with view
            // OIDs and shifted whenever a default was added to an
            // earlier table.
            let mut entries: Vec<(Vec<String>, i64, i64, String)> = Vec::new();
            for u in users {
                for (i, cdef) in u.schema.iter().enumerate() {
                    let expr = if let Some(sql) = expr_generated(engine, &u.name, &cdef.name) {
                        // pg_attrdef holds generated expressions too; PG
                        // displays them parenthesised.
                        Some(format!("({sql})"))
                    } else {
                        let mut expr = expr_column_default(engine, &u.name, &cdef.name);
                        if expr.is_none() {
                            if let Some(default) = cdef.default.as_ref() {
                                expr = Some(render_column_default(default));
                            }
                        }
                        expr
                    };
                    if let Some(sql) = expr {
                        entries.push((
                            vec![u.name.clone(), cdef.name.clone()],
                            u.oid,
                            i as i64 + 1,
                            sql,
                        ));
                    }
                }
            }
            let attrdef_oids: std::collections::HashMap<Vec<String>, i64> = assign_class_oids(
                entries
                    .iter()
                    .map(|(key, _, _, _)| (key.clone(), synthetic_oid(800_000, key)))
                    .collect(),
                800_000,
                900_000,
                OID_OVERFLOW_ATTRDEF.0,
                OID_OVERFLOW_ATTRDEF.1,
            );
            entries
                .into_iter()
                .map(|(key, relid, attnum, sql)| {
                    let oid = attrdef_oids
                        .get(&key)
                        .copied()
                        .unwrap_or_else(|| synthetic_oid(800_000, &key));
                    vec![lng(oid), lng(relid), lng(attnum), txt(&sql)]
                })
                .collect()
        },
    ));

    // --- pg_am / pg_tablespace ---
    defs.push((
        "pg_am".into(),
        vec![
            col("oid", ColumnType::Long),
            col("amname", ColumnType::Symbol),
            col("amhandler", ColumnType::Long),
            col("amtype", ColumnType::Symbol),
        ],
        vec![
            vec![lng(2), txt("heap"), lng(0), txt("t")],
            vec![lng(403), txt("btree"), lng(0), txt("f")],
        ],
    ));
    defs.push((
        "pg_tablespace".into(),
        vec![
            col("oid", ColumnType::Long),
            col("spcname", ColumnType::Symbol),
            col("spcowner", ColumnType::Long),
            col("spcacl", ColumnType::Symbol),
            col("spcoptions", ColumnType::Symbol),
        ],
        vec![
            vec![lng(1663), txt("pg_default"), lng(10), nul(), nul()],
            vec![lng(1664), txt("pg_global"), lng(10), nul(), nul()],
        ],
    ));

    // --- pg_tables view rows ---
    defs.push((
        "pg_tables".into(),
        vec![
            col("schemaname", ColumnType::Symbol),
            col("tablename", ColumnType::Symbol),
            col("tableowner", ColumnType::Symbol),
            col("tablespace", ColumnType::Symbol),
            col("hasindexes", ColumnType::Bool),
            col("hasrules", ColumnType::Bool),
            col("hastriggers", ColumnType::Bool),
            col("rowsecurity", ColumnType::Bool),
        ],
        users
            .iter()
            .filter(|u| !u.is_matview)
            .map(|u| {
                vec![
                    txt("public"),
                    txt(&u.name),
                    txt("esuyo"),
                    nul(),
                    boolean(false),
                    boolean(false),
                    boolean(false),
                    boolean(false),
                ]
            })
            .collect(),
    ));

    // --- pg_matviews rows ---
    defs.push((
        "pg_matviews".into(),
        vec![
            col("schemaname", ColumnType::Symbol),
            col("matviewname", ColumnType::Symbol),
            col("matviewowner", ColumnType::Symbol),
            col("tablespace", ColumnType::Symbol),
            col("hasindexes", ColumnType::Bool),
            col("ispopulated", ColumnType::Bool),
            col("definition", ColumnType::Symbol),
        ],
        engine
            .all_matview_defs()
            .iter()
            .map(|d| {
                vec![
                    txt("public"),
                    txt(&d.name),
                    txt("esuyo"),
                    nul(),
                    boolean(indexed_tables.contains(&d.name)),
                    boolean(d.populated),
                    txt(&d.query_sql),
                ]
            })
            .collect(),
    ));

    // --- information_schema.tables / columns / schemata ---
    // PostgreSQL privilege visibility: a
    // non-superuser sees a user table (and its columns) here only
    // when it owns the table or holds some privilege on it / its
    // columns. pg_class / pg_attribute stay world-readable, exactly
    // as in PostgreSQL. The bootstrap/superuser identity (the
    // default when no session snapshot is installed) sees
    // everything, preserving embedded behaviour.
    let ident = roles::current_identity();
    let info_visible = |table: &str, cols: &[String]| -> bool {
        if ident.superuser {
            return true;
        }
        const BITS: [u8; 6] = [
            roles::PRIV_SELECT,
            roles::PRIV_INSERT,
            roles::PRIV_UPDATE,
            roles::PRIV_DELETE,
            roles::PRIV_TRUNCATE,
            roles::PRIV_REFERENCES,
        ];
        BITS.iter()
            .any(|&b| crate::Engine::snapshot_has_table_priv(&ident, table, b, None))
            || cols.iter().any(|c| {
                BITS.iter().any(|&b| {
                    crate::Engine::snapshot_has_table_priv(
                        &ident,
                        table,
                        b,
                        Some(std::slice::from_ref(c)),
                    )
                })
            })
    };
    let tables_schema = vec![
        col("table_catalog", ColumnType::Symbol),
        col("table_schema", ColumnType::Symbol),
        col("table_name", ColumnType::Symbol),
        col("table_type", ColumnType::Symbol),
        col("self_referencing_column_name", ColumnType::Symbol),
        col("reference_generation", ColumnType::Symbol),
        col("user_defined_type_catalog", ColumnType::Symbol),
        col("user_defined_type_schema", ColumnType::Symbol),
        col("user_defined_type_name", ColumnType::Symbol),
        col("is_insertable_into", ColumnType::Symbol),
        col("is_typed", ColumnType::Symbol),
        col("commit_action", ColumnType::Symbol),
    ];
    let table_rows: Vec<Vec<Value>> = users
        .iter()
        .filter(|u| {
            info_visible(
                &u.name,
                &u.schema.iter().map(|c| c.name.clone()).collect::<Vec<_>>(),
            )
        })
        .map(|u| {
            vec![
                txt("esuyo"),
                txt("public"),
                txt(&u.name),
                // esuyo extension: PostgreSQL omits matviews here;
                // we list them (not insertable) so tools see the
                // relation exists. See USER-GUIDE.
                txt(if u.is_matview {
                    "MATERIALIZED VIEW"
                } else {
                    "BASE TABLE"
                }),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                txt(if u.is_matview { "NO" } else { "YES" }),
                txt("NO"),
                nul(),
            ]
        })
        .chain(
            engine
                .view_names()
                .into_iter()
                .filter(|name| info_visible(name, &[]))
                .map(|name| {
                    // SQLAlchemy / JDBC getTables(..., 'VIEW') and Grafana read
                    // `information_schema.tables` as well as pg_class.relkind.
                    vec![
                        txt("esuyo"),
                        txt("public"),
                        txt(&name),
                        txt("VIEW"),
                        nul(),
                        nul(),
                        nul(),
                        nul(),
                        nul(),
                        txt("NO"),
                        txt("NO"),
                        nul(),
                    ]
                }),
        )
        .chain(
            all_virtual_names()
                .into_iter()
                .filter(|n| is_information_schema_relation(n))
                .map(|name| {
                    vec![
                        txt("esuyo"),
                        txt("information_schema"),
                        txt(name),
                        txt("VIEW"),
                        nul(),
                        nul(),
                        nul(),
                        nul(),
                        nul(),
                        txt("NO"),
                        txt("NO"),
                        nul(),
                    ]
                }),
        )
        .collect();
    defs.push(("tables".into(), tables_schema, table_rows.clone()));

    let columns_schema = vec![
        col("table_catalog", ColumnType::Symbol),
        col("table_schema", ColumnType::Symbol),
        col("table_name", ColumnType::Symbol),
        col("column_name", ColumnType::Symbol),
        col("ordinal_position", ColumnType::Long),
        col("column_default", ColumnType::Symbol),
        col("is_nullable", ColumnType::Symbol),
        col("data_type", ColumnType::Symbol),
        col("character_maximum_length", ColumnType::Long),
        col("character_octet_length", ColumnType::Long),
        col("numeric_precision", ColumnType::Long),
        col("numeric_precision_radix", ColumnType::Long),
        col("numeric_scale", ColumnType::Long),
        col("datetime_precision", ColumnType::Long),
        col("interval_type", ColumnType::Symbol),
        col("interval_precision", ColumnType::Long),
        col("character_set_catalog", ColumnType::Symbol),
        col("character_set_schema", ColumnType::Symbol),
        col("character_set_name", ColumnType::Symbol),
        col("collation_catalog", ColumnType::Symbol),
        col("collation_schema", ColumnType::Symbol),
        col("collation_name", ColumnType::Symbol),
        col("udt_catalog", ColumnType::Symbol),
        col("udt_schema", ColumnType::Symbol),
        col("udt_name", ColumnType::Symbol),
        col("is_updatable", ColumnType::Symbol),
        col("is_insertable", ColumnType::Symbol),
        col("is_generated", ColumnType::Symbol),
        col("generation_expression", ColumnType::Symbol),
        col("is_self_referencing", ColumnType::Symbol),
        col("is_identity", ColumnType::Symbol),
        col("identity_generation", ColumnType::Symbol),
        col("identity_start", ColumnType::Symbol),
        col("identity_increment", ColumnType::Symbol),
        col("identity_maximum", ColumnType::Symbol),
        col("identity_minimum", ColumnType::Symbol),
        col("identity_cycle", ColumnType::Symbol),
    ];
    let mut column_rows: Vec<Vec<Value>> = Vec::new();
    for u in users {
        for (i, cdef) in u.schema.iter().enumerate() {
            if !info_visible(&u.name, std::slice::from_ref(&cdef.name)) {
                continue;
            }
            let is_num = matches!(
                cdef.ty,
                ColumnType::Short
                    | ColumnType::Int
                    | ColumnType::Long
                    | ColumnType::Real
                    | ColumnType::Float
            );
            let generated = expr_generated(engine, &u.name, &cdef.name);
            column_rows.push(vec![
                txt("esuyo"),
                txt("public"),
                txt(&u.name),
                txt(&cdef.name),
                lng(i as i64 + 1),
                if generated.is_some() {
                    nul()
                } else {
                    match &cdef.default {
                        Some(dflt) => txt(&render_column_default(dflt)),
                        None => match expr_column_default(engine, &u.name, &cdef.name) {
                            Some(sql) => txt(&sql),
                            None => nul(),
                        },
                    }
                },
                // Serial columns are NOT NULL (decision D9); primary key
                // columns are NOT NULL in PostgreSQL (N4).
                txt(
                    if matches!(cdef.default, Some(ColumnDefault::NextVal(_)))
                        || pk_cols.contains(&(u.name.clone(), cdef.name.clone()))
                    {
                        "NO"
                    } else {
                        "YES"
                    },
                ),
                txt(&pg_data_type(cdef)),
                nul(),
                nul(),
                // PG information_schema precision (bits for int/float
                // families; PG fixture `_pg_numeric_precision`):
                // int2 16, int4 32, int8 64, float4 24, float8 53.
                match cdef.ty {
                    ColumnType::Short => lng(16),
                    ColumnType::Int => lng(32),
                    ColumnType::Long => lng(64),
                    ColumnType::Real => lng(24),
                    ColumnType::Float => lng(53),
                    // PG16 `_pg_numeric_precision(1700, tm)`: typmod decode,
                    // NULL for unconstrained numeric.
                    ColumnType::Numeric => match numeric_precision_scale(cdef) {
                        Some((p, _)) => lng(p),
                        None => nul(),
                    },
                    _ => nul(),
                },
                // PG16 `_pg_numeric_precision_radix`: 2 for int/float, 10
                // for numeric (constrained or not).
                if is_num {
                    lng(2)
                } else if cdef.ty == ColumnType::Numeric {
                    lng(10)
                } else {
                    nul()
                },
                // PG numeric_scale: 0 for integer types, NULL for floats,
                // typmod decode for numeric (PG16 `_pg_numeric_scale`).
                if matches!(
                    cdef.ty,
                    ColumnType::Short | ColumnType::Int | ColumnType::Long
                ) {
                    lng(0)
                } else if cdef.ty == ColumnType::Numeric {
                    match numeric_precision_scale(cdef) {
                        Some((_, s)) => lng(s),
                        None => nul(),
                    }
                } else {
                    nul()
                },
                if cdef.ty == ColumnType::Timestamp {
                    lng(6)
                } else {
                    nul()
                },
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                txt("pg_catalog"),
                txt("pg_catalog"),
                txt(&pg_type_name(cdef)),
                txt("YES"),
                txt("YES"),
                txt(if generated.is_some() {
                    "ALWAYS"
                } else {
                    "NEVER"
                }),
                match &generated {
                    Some(sql) => txt(&format!("({sql})")),
                    None => nul(),
                },
                txt("NO"),
                txt("NO"),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
            ]);
        }
    }
    // N6: user views expose their output columns through
    // information_schema.columns, mirroring pg_attribute above.
    for vname in engine.view_names() {
        for (i, (cname, sql_ty)) in view_output_columns(engine, &vname).into_iter().enumerate() {
            let ct = match sql_ty.to_column_type() {
                Some(ct) => ct,
                None => continue,
            };
            let mut cd = match ColumnDef::new(cname.clone(), ct) {
                Ok(cd) => cd,
                Err(_) => continue,
            };
            if let SqlType::Numeric(tm) = sql_ty {
                cd.typmod = tm;
            }
            let is_num = matches!(
                ct,
                ColumnType::Short
                    | ColumnType::Int
                    | ColumnType::Long
                    | ColumnType::Real
                    | ColumnType::Float
            );
            column_rows.push(vec![
                txt("esuyo"),
                txt("public"),
                txt(&vname),
                txt(&cname),
                lng(i as i64 + 1),
                nul(),
                txt("YES"),
                txt(&pg_data_type(&cd)),
                nul(),
                nul(),
                match ct {
                    ColumnType::Short => lng(16),
                    ColumnType::Int => lng(32),
                    ColumnType::Long => lng(64),
                    ColumnType::Real => lng(24),
                    ColumnType::Float => lng(53),
                    ColumnType::Numeric => match numeric_precision_scale(&cd) {
                        Some((p, _)) => lng(p),
                        None => nul(),
                    },
                    _ => nul(),
                },
                if is_num {
                    lng(2)
                } else if ct == ColumnType::Numeric {
                    lng(10)
                } else {
                    nul()
                },
                if matches!(ct, ColumnType::Short | ColumnType::Int | ColumnType::Long) {
                    lng(0)
                } else if ct == ColumnType::Numeric {
                    match numeric_precision_scale(&cd) {
                        Some((_, s)) => lng(s),
                        None => nul(),
                    }
                } else {
                    nul()
                },
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                txt("pg_catalog"),
                txt("pg_catalog"),
                txt(&pg_type_name(&cd)),
                txt("NO"),
                txt("NO"),
                txt("NEVER"),
                nul(),
                txt("NO"),
                txt("NO"),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
                nul(),
            ]);
        }
    }
    defs.push(("columns".into(), columns_schema, column_rows));

    let schemata_schema = vec![
        col("catalog_name", ColumnType::Symbol),
        col("schema_name", ColumnType::Symbol),
        col("schema_owner", ColumnType::Symbol),
        col("default_character_set_catalog", ColumnType::Symbol),
        col("default_character_set_name", ColumnType::Symbol),
        col("default_character_set_schema", ColumnType::Symbol),
        col("sql_path", ColumnType::Symbol),
    ];
    defs.push((
        "schemata".into(),
        schemata_schema,
        vec![
            vec![
                txt("esuyo"),
                txt("public"),
                txt("esuyo"),
                nul(),
                nul(),
                nul(),
                nul(),
            ],
            vec![
                txt("esuyo"),
                txt("information_schema"),
                txt("esuyo"),
                nul(),
                nul(),
                nul(),
                nul(),
            ],
            vec![
                txt("esuyo"),
                txt("pg_catalog"),
                txt("esuyo"),
                nul(),
                nul(),
                nul(),
                nul(),
            ],
        ],
    ));

    // --- client-introspection / monitoring views -----------------------
    defs.extend(build_compat_views(engine, users));

    // --- esuyo_replication (Phase 5a) ----------------------------------
    {
        let schema = vec![
            col("name", ColumnType::Symbol),
            col("value", ColumnType::Symbol),
            col("role", ColumnType::Symbol),
            col("term", ColumnType::Long),
            col("node_id", ColumnType::Symbol),
            col("leader", ColumnType::Symbol),
            col("applied_seq", ColumnType::Long),
            col("last_write_seq", ColumnType::Long),
            col("wal_first_seq", ColumnType::Long),
            col("wal_last_seq", ColumnType::Long),
            col("ack_mode", ColumnType::Symbol),
            col("replica_count", ColumnType::Long),
        ];
        let get = |k: &str, rows: &[(String, String)]| -> String {
            rows.iter()
                .find(|(n, _)| n == k)
                .map(|(_, v)| v.clone())
                .unwrap_or_default()
        };
        let parse_i = |s: &str| -> i64 { s.parse::<i64>().unwrap_or(0) };
        let rows: Vec<Vec<Value>> = match engine.replication() {
            Some(state) => {
                let status = state.status_rows();
                let role_s = get("role", &status);
                let term_v = parse_i(&get("term", &status));
                let node_s = get("node_id", &status);
                let leader_s = get("leader", &status);
                let applied_v = parse_i(&get("applied_seq", &status));
                let last_write_v = parse_i(&get("last_write_seq", &status));
                let first_v = parse_i(&get("wal_first_seq", &status));
                let last_v = parse_i(&get("wal_last_seq", &status));
                let ack_s = get("ack_mode", &status);
                let replicas_v = parse_i(&get("replica_count", &status));
                status
                    .iter()
                    .map(|(k, v)| {
                        vec![
                            txt(k),
                            txt(v),
                            txt(&role_s),
                            lng(term_v),
                            txt(&node_s),
                            txt(&leader_s),
                            lng(applied_v),
                            lng(last_write_v),
                            lng(first_v),
                            lng(last_v),
                            txt(&ack_s),
                            lng(replicas_v),
                        ]
                    })
                    .collect()
            }
            None => vec![vec![
                txt("role"),
                txt("standalone"),
                txt("standalone"),
                lng(0),
                txt(""),
                txt(""),
                lng(0),
                lng(0),
                lng(0),
                lng(0),
                txt("local"),
                lng(0),
            ]],
        };
        defs.push(("esuyo_replication".into(), schema, rows));
    }

    // --- pg_indexes ---------------------------------------------------
    // One row per index: constraint backing indexes (PK/UNIQUE)
    // plus every secondary CREATE INDEX definition. Pushed before
    // the empty-stub sweep below so the view carries real rows.
    {
        let mut pg_indexes_rows: Vec<Vec<Value>> = Vec::new();
        for c in &index_constraints {
            pg_indexes_rows.push(vec![
                txt("public"),
                txt(&c.table),
                txt(&c.name),
                nul(),
                txt(&format!(
                    "CREATE UNIQUE INDEX {} ON public.{} USING btree ({})",
                    c.name,
                    c.table,
                    c.columns.join(", ")
                )),
            ]);
        }
        for index in &sec_indexes {
            if is_constraint_backed(index) {
                continue;
            }
            pg_indexes_rows.push(vec![
                txt("public"),
                txt(&index.def.table),
                txt(&index.def.name),
                nul(),
                txt(&index.def.definition_sql()),
            ]);
        }
        defs.push((
            "pg_indexes".into(),
            vec![
                col("schemaname", ColumnType::Symbol),
                col("tablename", ColumnType::Symbol),
                col("indexname", ColumnType::Symbol),
                col("tablespace", ColumnType::Symbol),
                col("indexdef", ColumnType::Symbol),
            ],
            pg_indexes_rows,
        ));
    }

    // --- pg_stat_user_indexes -------------------------------------------
    // One row per secondary CREATE INDEX: cumulative seek counts
    // served by the entry-cache path (grouped-symbol `.gidx` seeks
    // are not counted here — no per-index counter exists on that
    // path — so those rows read 0 until a seek goes through the
    // secondary cache).
    {
        let mut stat_rows: Vec<Vec<Value>> = Vec::new();
        for index in sec_indexes.iter() {
            if is_constraint_backed(index) {
                continue;
            }
            let (idx_scan, idx_tup_read) = index.stats();
            stat_rows.push(vec![
                lng(table_oid(engine, &index.def.table)),
                lng(sec_oid_of(index)),
                txt("public"),
                txt(&index.def.table),
                txt(&index.def.name),
                lng(idx_scan as i64),
                lng(idx_tup_read as i64),
                nul(), // idx_tup_fetch: heap fetches not tracked separately
            ]);
        }
        defs.push((
            "pg_stat_user_indexes".into(),
            compat_view_schema("pg_stat_user_indexes").expect("schema"),
            stat_rows,
        ));
    }

    // --- pg_depend ------------------------------------------------------
    // Relation-level dependency rows: views and materialized views
    // depend on the source relations named by their defining queries;
    // backing/secondary indexes and constraints depend on their table.
    // `classid`/`refclassid` use the PostgreSQL catalog oids (1259 =
    // pg_class, 2606 = pg_constraint).
    {
        const PG_CLASS_OID: i64 = 1259;
        const PG_CONSTRAINT_OID: i64 = 2606;
        let relation_oid = |name: &str| -> Option<i64> {
            if let Some(u) = users.iter().find(|u| u.name == name) {
                return Some(u.oid);
            }
            if let Some(u) = users.iter().find(|u| u.name.eq_ignore_ascii_case(name)) {
                return Some(u.oid);
            }
            let vnames = engine.view_names();
            if let Some(v) = vnames.iter().find(|v| v.as_str() == name) {
                return Some(view_oid_assigned(v));
            }
            vnames
                .iter()
                .find(|v| v.eq_ignore_ascii_case(name))
                .map(|v| view_oid_assigned(v))
        };
        let mut dep_rows: Vec<Vec<Value>> = Vec::new();
        let mut push_dep =
            |classid: i64, objid: i64, refclassid: i64, refobjid: i64, deptype: &str| {
                if objid == 0 || refobjid == 0 || objid == refobjid {
                    return;
                }
                dep_rows.push(vec![
                    lng(classid),
                    lng(objid),
                    lng(0),
                    lng(refclassid),
                    lng(refobjid),
                    lng(0),
                    txt(deptype),
                ]);
            };
        for vname in engine.view_names() {
            let objid = view_oid_assigned(&vname);
            for src in engine.view_sources(&vname) {
                if let Some(refobjid) = relation_oid(&src) {
                    push_dep(PG_CLASS_OID, objid, PG_CLASS_OID, refobjid, "n");
                }
            }
        }
        for def in engine.all_matview_defs() {
            let Some(objid) = relation_oid(&def.name) else {
                continue;
            };
            for src in &def.sources {
                if let Some(refobjid) = relation_oid(src) {
                    push_dep(PG_CLASS_OID, objid, PG_CLASS_OID, refobjid, "n");
                }
            }
        }
        for c in &index_constraints {
            let idx_oid = index_oid_of(c);
            if let Some(refobjid) = relation_oid(&c.table) {
                push_dep(PG_CLASS_OID, idx_oid, PG_CLASS_OID, refobjid, "a");
            }
        }
        for index in sec_indexes.iter() {
            if is_constraint_backed(index) {
                continue;
            }
            if let Some(refobjid) = relation_oid(&index.def.table) {
                push_dep(PG_CLASS_OID, sec_oid_of(index), PG_CLASS_OID, refobjid, "a");
            }
        }
        for c in constraints.iter() {
            if let Some(refobjid) = relation_oid(&c.table) {
                push_dep(
                    PG_CONSTRAINT_OID,
                    constraint_oid_assigned(c),
                    PG_CLASS_OID,
                    refobjid,
                    "a",
                );
            }
        }
        defs.push((
            "pg_depend".into(),
            vec![
                col("classid", ColumnType::Long),
                col("objid", ColumnType::Long),
                col("objsubid", ColumnType::Long),
                col("refclassid", ColumnType::Long),
                col("refobjid", ColumnType::Long),
                col("refobjsubid", ColumnType::Long),
                col("deptype", ColumnType::Symbol),
            ],
            dep_rows,
        ));
    }

    // Definitions for pg_get_viewdef (psql `\d+ <view|matview>` joins
    // pg_class.oid and asks for the definition by oid). Published under
    // the same oids the pg_class rows carry.
    for def in engine.all_matview_defs() {
        if let Some(u) = users
            .iter()
            .find(|u| u.name.eq_ignore_ascii_case(&def.name))
        {
            super::catalog_meta::set_definition(u.oid, def.query_sql.clone());
        }
    }
    for vname in engine.view_names() {
        if let Some(sql) = engine.view_query(&vname) {
            super::catalog_meta::set_definition(view_oid_assigned(&vname), sql);
        }
    }

    // --- empty catalog/view stubs -------------------------------------
    // Every generated PG16 catalog (and legacy stub) not already
    // defined above gets an empty virtual table with the generated
    // header schema.
    for name in all_virtual_names() {
        if defs.iter().any(|(n, _, _)| n == name) {
            continue;
        }
        defs.push((name.to_string(), virtual_schema(name), Vec::new()));
    }

    let _ = engine;

    // Re-express every catalog def under its generated PG16 header
    // schema (header order, superset of the legacy columns): rows are
    // remapped by column name, columns the header lacks are dropped,
    // header-only columns become NULL. Views/info-schema relations
    // keep their hand-built schemas.
    defs.into_iter()
        .map(
            |(name, schema, rows)| match generated_catalog_schema(&name) {
                Some(final_schema) => {
                    let rows = reorder_rows(&schema, rows, &final_schema);
                    (name, final_schema, rows)
                }
                None => (name, schema, rows),
            },
        )
        .collect()
}

fn virtual_schema(name: &str) -> Vec<ColumnDef> {
    if let Some(schema) = compat_view_schema(name) {
        return schema;
    }
    // PG16 catalogs: generated from the upstream headers.
    if let Some(schema) = generated_catalog_schema(name) {
        return schema;
    }
    // Views / information-schema relations and legacy fallbacks
    // (column lists mirroring build_virtual_defs for pg_class rows).
    match name {
        "pg_namespace" => vec![
            col("oid", ColumnType::Long),
            col("nspname", ColumnType::Symbol),
            col("nspowner", ColumnType::Long),
            col("nspacl", ColumnType::Symbol),
        ],
        "pg_class" => vec![
            col("oid", ColumnType::Long),
            col("relname", ColumnType::Symbol),
            col("relnamespace", ColumnType::Long),
            col("reltype", ColumnType::Long),
            col("reloftype", ColumnType::Long),
            col("relowner", ColumnType::Long),
            col("relam", ColumnType::Long),
            col("relfilenode", ColumnType::Long),
            col("reltablespace", ColumnType::Long),
            col("relpages", ColumnType::Long),
            col("reltuples", ColumnType::Float),
            col("relallvisible", ColumnType::Long),
            col("relallfrozen", ColumnType::Long),
            col("reltoastrelid", ColumnType::Long),
            col("relhasindex", ColumnType::Bool),
            col("relisshared", ColumnType::Bool),
            col("relpersistence", ColumnType::Symbol),
            col("relkind", ColumnType::Symbol),
            col("relnatts", ColumnType::Long),
            col("relchecks", ColumnType::Long),
            col("relhasrules", ColumnType::Bool),
            col("relhastriggers", ColumnType::Bool),
            col("relhassubclass", ColumnType::Bool),
            col("relrowsecurity", ColumnType::Bool),
            col("relforcerowsecurity", ColumnType::Bool),
            col("relfrozenxid", ColumnType::Long),
            col("relminmxid", ColumnType::Long),
            col("relispopulated", ColumnType::Bool),
            col("relreplident", ColumnType::Symbol),
            col("relispartition", ColumnType::Bool),
            col("relrewrite", ColumnType::Long),
            col("relacl", ColumnType::Symbol),
            col("reloptions", ColumnType::Symbol),
        ],
        "pg_attribute" => vec![
            col("attrelid", ColumnType::Long),
            col("attname", ColumnType::Symbol),
            col("attnum", ColumnType::Long),
            col("attnotnull", ColumnType::Bool),
            col("atttypid", ColumnType::Long),
            col("attlen", ColumnType::Long),
            col("attstorage", ColumnType::Symbol),
            col("attbyval", ColumnType::Bool),
            col("attalign", ColumnType::Symbol),
            col("attndims", ColumnType::Long),
            col("attcollation", ColumnType::Long),
            col("attstattarget", ColumnType::Long),
            col("attacl", ColumnType::Symbol),
            col("attoptions", ColumnType::Symbol),
            col("attfdwoptions", ColumnType::Symbol),
            col("attmissingval", ColumnType::Symbol),
            col("atttypmod", ColumnType::Long),
            col("attcacheoff", ColumnType::Long),
            col("attcompression", ColumnType::Symbol),
            col("attgenerated", ColumnType::Symbol),
            col("attidentity", ColumnType::Symbol),
            col("attisdropped", ColumnType::Bool),
            col("attislocal", ColumnType::Bool),
            col("attinhcount", ColumnType::Long),
            col("atthasdef", ColumnType::Bool),
        ],
        "pg_type" => vec![
            col("oid", ColumnType::Long),
            col("typname", ColumnType::Symbol),
            col("typnamespace", ColumnType::Long),
            col("typowner", ColumnType::Long),
            col("typlen", ColumnType::Long),
            col("typbyval", ColumnType::Bool),
            col("typtype", ColumnType::Symbol),
            col("typcategory", ColumnType::Symbol),
            col("typispreferred", ColumnType::Bool),
            col("typisdefined", ColumnType::Bool),
            col("typdelim", ColumnType::Symbol),
            col("typrelid", ColumnType::Long),
            col("typelem", ColumnType::Long),
            col("typarray", ColumnType::Long),
            col("typinput", ColumnType::Long),
            col("typoutput", ColumnType::Long),
            col("typreceive", ColumnType::Long),
            col("typsend", ColumnType::Long),
            col("typmodin", ColumnType::Long),
            col("typmodout", ColumnType::Long),
            col("typanalyze", ColumnType::Long),
            col("typalign", ColumnType::Symbol),
            col("typstorage", ColumnType::Symbol),
            col("typnotnull", ColumnType::Bool),
            col("typbasetype", ColumnType::Long),
            col("typtypmod", ColumnType::Long),
            col("typndims", ColumnType::Long),
            col("typcollation", ColumnType::Long),
            col("typdefaultbin", ColumnType::Symbol),
            col("typdefault", ColumnType::Symbol),
            col("typacl", ColumnType::Symbol),
        ],
        "pg_database" => vec![
            col("oid", ColumnType::Long),
            col("datname", ColumnType::Symbol),
            col("datdba", ColumnType::Long),
            col("encoding", ColumnType::Long),
            col("datlocprovider", ColumnType::Symbol),
            col("datistemplate", ColumnType::Bool),
            col("datallowconn", ColumnType::Bool),
            col("datconnlimit", ColumnType::Long),
            col("dattablespace", ColumnType::Long),
            col("datcollate", ColumnType::Symbol),
            col("datctype", ColumnType::Symbol),
            col("datcollversion", ColumnType::Symbol),
            col("datacl", ColumnType::Symbol),
            col("daticulocale", ColumnType::Symbol),
            col("daticurules", ColumnType::Symbol),
        ],
        "pg_roles" => vec![
            col("oid", ColumnType::Long),
            col("rolname", ColumnType::Symbol),
            col("rolsuper", ColumnType::Bool),
            col("rolinherit", ColumnType::Bool),
            col("rolcreaterole", ColumnType::Bool),
            col("rolcreatedb", ColumnType::Bool),
            col("rolcanlogin", ColumnType::Bool),
            col("rolreplication", ColumnType::Bool),
            col("rolconnlimit", ColumnType::Long),
            col("rolpassword", ColumnType::Symbol),
            col("rolvaliduntil", ColumnType::Timestamp),
            col("rolbypassrls", ColumnType::Bool),
        ],
        "pg_user" => vec![
            col("oid", ColumnType::Long),
            col("usename", ColumnType::Symbol),
            col("usesysid", ColumnType::Long),
            col("usecreatedb", ColumnType::Bool),
            col("usesuper", ColumnType::Bool),
            col("userepl", ColumnType::Bool),
            col("usepassword", ColumnType::Symbol),
        ],
        "pg_settings" => vec![
            col("name", ColumnType::Symbol),
            col("setting", ColumnType::Symbol),
            col("unit", ColumnType::Symbol),
            col("category", ColumnType::Symbol),
            col("short_desc", ColumnType::Symbol),
            col("extra_desc", ColumnType::Symbol),
            col("context", ColumnType::Symbol),
            col("vartype", ColumnType::Symbol),
            col("source", ColumnType::Symbol),
            col("min_val", ColumnType::Symbol),
            col("max_val", ColumnType::Symbol),
            col("enumvals", ColumnType::Symbol),
            col("boot_val", ColumnType::Symbol),
            col("reset_val", ColumnType::Symbol),
            col("sourcefile", ColumnType::Symbol),
            col("sourceline", ColumnType::Long),
        ],
        "pg_proc" => vec![
            col("oid", ColumnType::Long),
            col("proname", ColumnType::Symbol),
            col("pronamespace", ColumnType::Long),
            col("proowner", ColumnType::Long),
            col("prolang", ColumnType::Long),
            col("procost", ColumnType::Float),
            col("prorows", ColumnType::Float),
            col("proparallel", ColumnType::Symbol),
            col("pronargs", ColumnType::Long),
            col("pronargtypes", ColumnType::Symbol),
            col("proargtypes", ColumnType::Symbol),
            col("proallargtypes", ColumnType::Symbol),
            col("proargmodes", ColumnType::Symbol),
            col("proargnames", ColumnType::Symbol),
            col("proargdefaults", ColumnType::Symbol),
            col("protrftypes", ColumnType::Symbol),
            col("prorettype", ColumnType::Long),
            col("prosupport", ColumnType::Long),
            col("prokind", ColumnType::Symbol),
            col("prosecdef", ColumnType::Bool),
            col("proleakproof", ColumnType::Bool),
            col("proisstrict", ColumnType::Bool),
            col("proretset", ColumnType::Bool),
            col("provolatile", ColumnType::Symbol),
            col("prosrc", ColumnType::Symbol),
            col("probin", ColumnType::Symbol),
            col("proconfig", ColumnType::Symbol),
            col("proacl", ColumnType::Symbol),
        ],
        "pg_index" => vec![
            col("indexrelid", ColumnType::Long),
            col("indrelid", ColumnType::Long),
            col("indnatts", ColumnType::Long),
            col("indnattsprops", ColumnType::Long),
            col("indisunique", ColumnType::Bool),
            col("indisprimary", ColumnType::Bool),
            col("indisexclusion", ColumnType::Bool),
            col("indimmediate", ColumnType::Bool),
            col("indisclustered", ColumnType::Bool),
            col("indisvalid", ColumnType::Bool),
            col("indcheckxmin", ColumnType::Bool),
            col("indisready", ColumnType::Bool),
            col("indislive", ColumnType::Bool),
            col("indisreplident", ColumnType::Bool),
            // int2vector (OID 22) in PG: the typmod marker makes
            // `pg_typeof(indkey)` report `int2vector`.
            col_t(
                "indkey",
                ColumnType::Symbol,
                crate::types::SYMBOL_INT2VECTOR_TYPMOD,
            ),
            col("indcollation", ColumnType::Symbol),
            col("indclass", ColumnType::Symbol),
            // int2vector like indkey (PG position, after indclass):
            // pgjdbc getIndexInfo reads indoption[ordinal_position-1]
            // bit 0 for ASC_OR_DESC.
            col_t(
                "indoption",
                ColumnType::Symbol,
                crate::types::SYMBOL_INT2VECTOR_TYPMOD,
            ),
            col("indexprs", ColumnType::Symbol),
            col("indpred", ColumnType::Symbol),
            // PostgreSQL 11+ / 15+ columns read by SQLAlchemy 2.x and
            // pgjdbc. INCLUDE columns are not modelled, so indnkeyatts
            // equals indnatts and NULLS NOT DISTINCT is always false.
            col("indnkeyatts", ColumnType::Long),
            col("indnullsnotdistinct", ColumnType::Bool),
        ],
        "pg_constraint" => vec![
            col("oid", ColumnType::Long),
            col("conname", ColumnType::Symbol),
            col("connamespace", ColumnType::Long),
            col("contype", ColumnType::Symbol),
            col("condeferrable", ColumnType::Bool),
            col("condeferred", ColumnType::Bool),
            col("convalidated", ColumnType::Bool),
            col("conrelid", ColumnType::Long),
            col("contypid", ColumnType::Long),
            col("conindid", ColumnType::Long),
            col("conparentid", ColumnType::Long),
            col("confrelid", ColumnType::Long),
            col("confupdtype", ColumnType::Symbol),
            col("confdeltype", ColumnType::Symbol),
            col("confmatchtype", ColumnType::Symbol),
            col("conislocal", ColumnType::Bool),
            col("coninhcount", ColumnType::Long),
            col("connoinherit", ColumnType::Bool),
            col("conkey", ColumnType::Symbol),
            col("confkey", ColumnType::Symbol),
            col("conpfeqop", ColumnType::Symbol),
            col("conppeqop", ColumnType::Symbol),
            col("conffeqop", ColumnType::Symbol),
            col("confdelsetcols", ColumnType::Symbol),
            col("conexclop", ColumnType::Symbol),
            col("conbin", ColumnType::Symbol),
        ],
        "pg_description" => vec![
            col("objoid", ColumnType::Long),
            col("classoid", ColumnType::Long),
            col("objsubid", ColumnType::Long),
            col("description", ColumnType::Symbol),
        ],
        "pg_attrdef" => vec![
            col("oid", ColumnType::Long),
            col("adrelid", ColumnType::Long),
            col("adnum", ColumnType::Long),
            col("adbin", ColumnType::Symbol),
        ],
        "pg_am" => vec![
            col("oid", ColumnType::Long),
            col("amname", ColumnType::Symbol),
            col("amhandler", ColumnType::Long),
            col("amtype", ColumnType::Symbol),
        ],
        "pg_tablespace" => vec![
            col("oid", ColumnType::Long),
            col("spcname", ColumnType::Symbol),
            col("spcowner", ColumnType::Long),
            col("spcacl", ColumnType::Symbol),
            col("spcoptions", ColumnType::Symbol),
        ],
        "pg_tables" => vec![
            col("schemaname", ColumnType::Symbol),
            col("tablename", ColumnType::Symbol),
            col("tableowner", ColumnType::Symbol),
            col("tablespace", ColumnType::Symbol),
            col("hasindexes", ColumnType::Bool),
            col("hasrules", ColumnType::Bool),
            col("hastriggers", ColumnType::Bool),
            col("rowsecurity", ColumnType::Bool),
        ],
        "tables" => vec![
            col("table_catalog", ColumnType::Symbol),
            col("table_schema", ColumnType::Symbol),
            col("table_name", ColumnType::Symbol),
            col("table_type", ColumnType::Symbol),
            col("self_referencing_column_name", ColumnType::Symbol),
            col("reference_generation", ColumnType::Symbol),
            col("user_defined_type_catalog", ColumnType::Symbol),
            col("user_defined_type_schema", ColumnType::Symbol),
            col("user_defined_type_name", ColumnType::Symbol),
            col("is_insertable_into", ColumnType::Symbol),
            col("is_typed", ColumnType::Symbol),
            col("commit_action", ColumnType::Symbol),
        ],
        "columns" => vec![
            col("table_catalog", ColumnType::Symbol),
            col("table_schema", ColumnType::Symbol),
            col("table_name", ColumnType::Symbol),
            col("column_name", ColumnType::Symbol),
            col("ordinal_position", ColumnType::Long),
        ],
        "schemata" => vec![
            col("catalog_name", ColumnType::Symbol),
            col("schema_name", ColumnType::Symbol),
            col("schema_owner", ColumnType::Symbol),
        ],
        "pg_extension" => vec![
            col("oid", ColumnType::Long),
            col("extname", ColumnType::Symbol),
            col("extowner", ColumnType::Long),
            col("extnamespace", ColumnType::Long),
            col("extrelocatable", ColumnType::Bool),
            col("extversion", ColumnType::Symbol),
            col("extconfig", ColumnType::Symbol),
            col("extcondition", ColumnType::Symbol),
        ],
        "pg_views" => vec![
            col("schemaname", ColumnType::Symbol),
            col("viewname", ColumnType::Symbol),
            col("viewowner", ColumnType::Symbol),
            col("definition", ColumnType::Symbol),
        ],
        "pg_indexes" => vec![
            col("schemaname", ColumnType::Symbol),
            col("tablename", ColumnType::Symbol),
            col("indexname", ColumnType::Symbol),
            col("tablespace", ColumnType::Symbol),
            col("indexdef", ColumnType::Symbol),
        ],
        "pg_matviews" => vec![
            col("schemaname", ColumnType::Symbol),
            col("matviewname", ColumnType::Symbol),
            col("matviewowner", ColumnType::Symbol),
            col("tablespace", ColumnType::Symbol),
            col("hasindexes", ColumnType::Bool),
            col("ispopulated", ColumnType::Bool),
            col("definition", ColumnType::Symbol),
        ],
        "pg_trigger" => vec![
            col("oid", ColumnType::Long),
            col("tgname", ColumnType::Symbol),
            col("tgrelid", ColumnType::Long),
            col("tgparentid", ColumnType::Long),
            col("tgfoid", ColumnType::Long),
            col("tgtype", ColumnType::Long),
            col("tgenabled", ColumnType::Symbol),
            col("tgisinternal", ColumnType::Bool),
            col("tgconstrrelid", ColumnType::Long),
            col("tgconstrindid", ColumnType::Long),
            col("tgconstraint", ColumnType::Long),
            col("tgdeferrable", ColumnType::Bool),
            col("tginitdeferred", ColumnType::Bool),
            col("tgnargs", ColumnType::Long),
            col("tgattr", ColumnType::Symbol),
            col("tgargs", ColumnType::Symbol),
            col("tgqual", ColumnType::Symbol),
            col("tgoldtable", ColumnType::Symbol),
            col("tgnewtable", ColumnType::Symbol),
        ],
        "pg_rewrite" => vec![
            col("oid", ColumnType::Long),
            col("rulename", ColumnType::Symbol),
            col("ev_class", ColumnType::Long),
            col("ev_type", ColumnType::Symbol),
            col("ev_enabled", ColumnType::Symbol),
            col("is_instead", ColumnType::Bool),
            col("ev_qual", ColumnType::Symbol),
            col("ev_action", ColumnType::Symbol),
        ],
        "pg_policy" => vec![
            col("oid", ColumnType::Long),
            col("polname", ColumnType::Symbol),
            col("polrelid", ColumnType::Long),
            col("polcmd", ColumnType::Symbol),
            col("polpermissive", ColumnType::Bool),
            col("polroles", ColumnType::Symbol),
            col("polqual", ColumnType::Symbol),
            col("polwithcheck", ColumnType::Symbol),
        ],
        "pg_inherits" => vec![
            col("inhrelid", ColumnType::Long),
            col("inhparent", ColumnType::Long),
            col("inhseqno", ColumnType::Long),
            col("inhdetachpending", ColumnType::Bool),
        ],
        "pg_statistic_ext" => vec![
            col("oid", ColumnType::Long),
            col("stxname", ColumnType::Symbol),
            col("stxnamespace", ColumnType::Long),
            col("stxowner", ColumnType::Long),
            col("stxrelid", ColumnType::Long),
            col("stxstattarget", ColumnType::Long),
            col("stxattrnum", ColumnType::Symbol),
            col("stxdexprs", ColumnType::Symbol),
            col("stxexprs", ColumnType::Symbol),
            col("stxkind", ColumnType::Symbol),
        ],
        "pg_statistic_ext_data" => vec![
            col("stxoid", ColumnType::Long),
            col("stxdstats", ColumnType::Symbol),
        ],
        "pg_publication_namespace" => vec![
            col("pnpubid", ColumnType::Long),
            col("pnnamespace", ColumnType::Long),
        ],
        "pg_depend" => vec![
            col("classid", ColumnType::Long),
            col("objid", ColumnType::Long),
            col("objsubid", ColumnType::Long),
            col("refclassid", ColumnType::Long),
            col("refobjid", ColumnType::Long),
            col("refobjsubid", ColumnType::Long),
            col("deptype", ColumnType::Symbol),
        ],
        "pg_publication" => vec![
            col("oid", ColumnType::Long),
            col("pubname", ColumnType::Symbol),
            col("pubowner", ColumnType::Long),
            col("puballtables", ColumnType::Bool),
            col("pubinsert", ColumnType::Bool),
            col("pubupdate", ColumnType::Bool),
            col("pubdelete", ColumnType::Bool),
            col("pubtruncate", ColumnType::Bool),
            col("pubviaroot", ColumnType::Bool),
            col("pubgenerated", ColumnType::Symbol),
        ],
        "pg_publication_rel" => vec![
            col("prrelid", ColumnType::Long),
            col("prpubid", ColumnType::Long),
            col("prqual", ColumnType::Symbol),
            col("prattrs", ColumnType::Symbol),
        ],
        // Broader psql describe net (\\do, \\dc, \\dL, \\dC, \\da,
        // text-search \\dA*, FDW \\de*, \\dy, \\dRp/\\dRs, \\d...):
        // empty stubs with PG16 column sets.
        "pg_operator" => vec![
            col("oid", ColumnType::Long),
            col("oprname", ColumnType::Symbol),
            col("oprnamespace", ColumnType::Long),
            col("oprkind", ColumnType::Symbol),
            col("oprcanmerge", ColumnType::Bool),
            col("oprcanhash", ColumnType::Bool),
            col("oprleft", ColumnType::Long),
            col("oprright", ColumnType::Long),
            col("oprresult", ColumnType::Long),
            col("oprcom", ColumnType::Long),
            col("oprnegate", ColumnType::Long),
            col("oprcode", ColumnType::Long),
            col("oprrest", ColumnType::Long),
            col("oprjoin", ColumnType::Long),
        ],
        "pg_cast" => vec![
            col("castsource", ColumnType::Long),
            col("casttarget", ColumnType::Long),
            col("castfunc", ColumnType::Long),
            col("castcontext", ColumnType::Symbol),
            col("castmethod", ColumnType::Symbol),
        ],
        "pg_language" => vec![
            col("oid", ColumnType::Long),
            col("lanname", ColumnType::Symbol),
            col("lanowner", ColumnType::Long),
            col("lanispltrusted", ColumnType::Bool),
            col("lanpltrusted", ColumnType::Bool),
            col("lanplcallfoid", ColumnType::Long),
            col("laninline", ColumnType::Long),
            col("lanvalidator", ColumnType::Long),
            col("lanacl", ColumnType::Symbol),
        ],
        "pg_collation" => vec![
            col("oid", ColumnType::Long),
            col("collname", ColumnType::Symbol),
            col("collnamespace", ColumnType::Long),
            col("collowner", ColumnType::Long),
            col("collprovider", ColumnType::Symbol),
            col("collisdeterministic", ColumnType::Bool),
            col("collencoding", ColumnType::Long),
            col("collcollate", ColumnType::Symbol),
            col("collctype", ColumnType::Symbol),
            col("colliculocale", ColumnType::Symbol),
            col("collicurules", ColumnType::Symbol),
            col("collversion", ColumnType::Symbol),
        ],
        "pg_conversion" => vec![
            col("oid", ColumnType::Long),
            col("conname", ColumnType::Symbol),
            col("connamespace", ColumnType::Long),
            col("conowner", ColumnType::Long),
            col("conforserver", ColumnType::Bool),
            col("conproc", ColumnType::Long),
            col("condefault", ColumnType::Bool),
            col("conforencoding", ColumnType::Long),
            col("contoencoding", ColumnType::Long),
        ],
        "pg_aggregate" => vec![
            col("oid", ColumnType::Long),
            col("aggfnoid", ColumnType::Long),
            col("aggkind", ColumnType::Symbol),
            col("aggnumdirectargs", ColumnType::Long),
            col("aggtransfn", ColumnType::Long),
            col("aggfinalfn", ColumnType::Long),
            col("aggcombinefn", ColumnType::Long),
            col("aggserialfn", ColumnType::Long),
            col("aggdeserialfn", ColumnType::Long),
            col("aggfinalextra", ColumnType::Bool),
            col("aggfinalmodify", ColumnType::Symbol),
            col("aggsortop", ColumnType::Long),
            col("aggtranstype", ColumnType::Long),
            col("aggtransspace", ColumnType::Long),
            col("aggmtransfn", ColumnType::Long),
            col("aggminputfn", ColumnType::Long),
            col("aggminvtransfn", ColumnType::Long),
            col("aggmfinalfn", ColumnType::Long),
            col("aggfinalspace", ColumnType::Long),
            col("aggmtransspace", ColumnType::Long),
            col("agginitval", ColumnType::Symbol),
            col("aggminitval", ColumnType::Symbol),
        ],
        "pg_ts_config" => vec![
            col("oid", ColumnType::Long),
            col("cfgname", ColumnType::Symbol),
            col("cfgnamespace", ColumnType::Long),
            col("cfgowner", ColumnType::Long),
            col("cfgparser", ColumnType::Long),
        ],
        "pg_ts_dict" => vec![
            col("oid", ColumnType::Long),
            col("dictname", ColumnType::Symbol),
            col("dictnamespace", ColumnType::Long),
            col("dictowner", ColumnType::Long),
            col("dicttemplate", ColumnType::Long),
            col("dictinitoption", ColumnType::Symbol),
        ],
        "pg_ts_parser" => vec![
            col("oid", ColumnType::Long),
            col("prsname", ColumnType::Symbol),
            col("prsnamespace", ColumnType::Long),
            col("prsstart", ColumnType::Long),
            col("prstoken", ColumnType::Long),
            col("prsend", ColumnType::Long),
            col("prsheadline", ColumnType::Long),
            col("prslextype", ColumnType::Long),
        ],
        "pg_ts_template" => vec![
            col("oid", ColumnType::Long),
            col("tmplname", ColumnType::Symbol),
            col("tmplnamespace", ColumnType::Long),
            col("tmplinit", ColumnType::Long),
            col("tmpllexize", ColumnType::Long),
        ],
        "pg_foreign_data_wrapper" => vec![
            col("oid", ColumnType::Long),
            col("fdwname", ColumnType::Symbol),
            col("fdwowner", ColumnType::Long),
            col("fdwhandler", ColumnType::Long),
            col("fdwvalidator", ColumnType::Long),
            col("fdwacl", ColumnType::Symbol),
            col("fdwoptions", ColumnType::Symbol),
        ],
        "pg_foreign_server" => vec![
            col("oid", ColumnType::Long),
            col("srvname", ColumnType::Symbol),
            col("srvowner", ColumnType::Long),
            col("srvfdw", ColumnType::Long),
            col("srvtype", ColumnType::Symbol),
            col("srvversion", ColumnType::Symbol),
            col("srvacl", ColumnType::Symbol),
            col("srvoptions", ColumnType::Symbol),
        ],
        "pg_user_mapping" => vec![
            col("oid", ColumnType::Long),
            col("umuser", ColumnType::Long),
            col("umserver", ColumnType::Long),
            col("umoptions", ColumnType::Symbol),
        ],
        "pg_event_trigger" => vec![
            col("oid", ColumnType::Long),
            col("evtname", ColumnType::Symbol),
            col("evtevent", ColumnType::Symbol),
            col("evtowner", ColumnType::Long),
            col("evtenabled", ColumnType::Symbol),
            col("evtfoid", ColumnType::Long),
            col("evttags", ColumnType::Symbol),
        ],
        "pg_subscription" => vec![
            col("oid", ColumnType::Long),
            col("subdbid", ColumnType::Long),
            col("subname", ColumnType::Symbol),
            col("subowner", ColumnType::Long),
            col("subenabled", ColumnType::Bool),
            col("subbinary", ColumnType::Bool),
            col("substream", ColumnType::Symbol),
            col("subtwophasestate", ColumnType::Symbol),
            col("subdisableonerr", ColumnType::Bool),
            col("subconninfo", ColumnType::Symbol),
            col("subslotname", ColumnType::Symbol),
            col("subsynccommit", ColumnType::Symbol),
            col("subpublications", ColumnType::Symbol),
        ],
        "pg_largeobject_metadata" => vec![
            col("oid", ColumnType::Long),
            col("lomowner", ColumnType::Long),
            col("lomacl", ColumnType::Symbol),
        ],
        "pg_foreign_table" => vec![
            col("ftrelid", ColumnType::Long),
            col("ftserver", ColumnType::Long),
            col("ftoptions", ColumnType::Symbol),
        ],
        "pg_db_role_setting" => vec![
            col("setdatabase", ColumnType::Long),
            col("setrole", ColumnType::Long),
            col("setconfig", ColumnType::Symbol),
        ],
        "pg_opclass" => vec![
            col("oid", ColumnType::Long),
            col("opcname", ColumnType::Symbol),
            col("opcnamespace", ColumnType::Long),
            col("opcowner", ColumnType::Long),
            col("opcmethod", ColumnType::Long),
            col("opcdefault", ColumnType::Bool),
            col("opckeytype", ColumnType::Long),
        ],
        "pg_opfamily" => vec![
            col("oid", ColumnType::Long),
            col("opfname", ColumnType::Symbol),
            col("opfnamespace", ColumnType::Long),
            col("opfowner", ColumnType::Long),
            col("opfmethod", ColumnType::Long),
        ],
        // system_views.sql views handled as empty stubs (pg_roles /
        // pg_user / pg_tables / pg_settings are populated in
        // build_virtual_defs instead).
        "pg_shadow" => vec![
            col("usename", ColumnType::Symbol),
            col("usesysid", ColumnType::Long),
            col("usecreatedb", ColumnType::Bool),
            col("usesuper", ColumnType::Bool),
            col("userepl", ColumnType::Bool),
            col("usebypassrls", ColumnType::Bool),
            col("passwd", ColumnType::Symbol),
            col("valuntil", ColumnType::Timestamp),
            col("useconfig", ColumnType::Symbol),
        ],
        "pg_group" => vec![
            col("groname", ColumnType::Symbol),
            col("grosysid", ColumnType::Long),
            col("grolist", ColumnType::Symbol),
        ],
        "pg_policies" => vec![
            col("schemaname", ColumnType::Symbol),
            col("tablename", ColumnType::Symbol),
            col("policyname", ColumnType::Symbol),
            col("permissive", ColumnType::Symbol),
            col("roles", ColumnType::Symbol),
            col("cmd", ColumnType::Symbol),
            col("qual", ColumnType::Symbol),
            col("with_check", ColumnType::Symbol),
        ],
        "pg_rules" => vec![
            col("schemaname", ColumnType::Symbol),
            col("tablename", ColumnType::Symbol),
            col("rulename", ColumnType::Symbol),
            col("definition", ColumnType::Symbol),
        ],
        // system_views.sql view over pg_user_mapping/pg_foreign_server
        // (referenced by describe.c's \des listing); empty stub.
        "pg_user_mappings" => vec![
            col("umid", ColumnType::Long),
            col("srvid", ColumnType::Long),
            col("srvname", ColumnType::Symbol),
            col("umuser", ColumnType::Long),
            col("usename", ColumnType::Symbol),
            col("umoptions", ColumnType::Symbol),
        ],
        _ => vec![col("oid", ColumnType::Long)],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholder_count_variants() {
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
            .expect("create");
        let p = e
            .prepare("SELECT x FROM t WHERE ts > $1 AND x < $2")
            .expect("prepare");
        assert_eq!(p.param_count, 2);
        let p2 = e
            .prepare("SELECT x FROM t LIMIT $1")
            .expect("limit prepare");
        assert_eq!(p2.param_count, 1);
    }

    #[test]
    fn fromless_locking_clause_rewrite() {
        // `SELECT 1 FOR UPDATE` is accepted by PostgreSQL but
        // sqlparser eats FOR as a bare alias without a FROM:
        // the rewrite inserts a dummy FROM source.
        let rewritten = rewrite_fromless_locking_clause("SELECT 1 FOR UPDATE");
        assert!(
            rewritten.contains("FROM (SELECT 1 AS _esuyo_lock_one)"),
            "rewritten: {rewritten}"
        );
        assert!(rewritten.trim_end().ends_with("FOR UPDATE"), "{rewritten}");
        // Variants: NOWAIT / SKIP LOCKED / OF / multiple clauses.
        for sql in [
            "SELECT 1 FOR UPDATE NOWAIT",
            "select 1 for share skip locked",
            "SELECT 1 FOR UPDATE OF t",
            "SELECT 1 FOR UPDATE OF \"x\"",
            "SELECT 42 FOR UPDATE; -- trailing comment",
            "SELECT 1 FOR UPDATE LIMIT 1",
            "SELECT 1 LIMIT 1 FOR UPDATE",
            "SELECT (SELECT 1 FOR UPDATE)",
        ] {
            let out = rewrite_fromless_locking_clause(sql);
            assert!(out.contains("_esuyo_lock_src"), "{sql} -> {out}");
        }
        // LIMIT before the locking clause: the dummy FROM goes before
        // LIMIT, not before FOR (review round 2).
        let lim = rewrite_fromless_locking_clause("SELECT 1 LIMIT 1 FOR UPDATE");
        assert!(
            lim.contains("_esuyo_lock_src LIMIT 1 FOR UPDATE"),
            "LIMIT-before-FOR rewrite: {lim}"
        );
        // Multi-clause: only the first FOR gets the dummy FROM.
        let multi = rewrite_fromless_locking_clause("SELECT 1 FOR UPDATE FOR SHARE");
        assert_eq!(multi.matches("_esuyo_lock_src").count(), 1, "{multi}");

        // Unchanged shapes: with FROM, no locking clause, string
        // literals, and non-SELECT statements.
        for sql in [
            "SELECT * FROM t FOR UPDATE",
            "SELECT 1",
            "SELECT 'for update'",
            "SELECT 'x' FOR UPDATE FROM t",
            "UPDATE t SET x = 1 FOR UPDATE",
        ] {
            assert_eq!(rewrite_fromless_locking_clause(sql), sql, "{sql}");
        }
        // Nested FROM-less scalar/derived subqueries are rewritten in
        // place (review round 2: `SELECT (SELECT 1 FOR UPDATE)`).
        let nested = rewrite_fromless_locking_clause("SELECT * FROM (SELECT 1 FOR UPDATE) AS s");
        assert_eq!(nested.matches("_esuyo_lock_src").count(), 1, "{nested}");

        // End to end: the rewritten FROM-less form executes and
        // the plain FROM form still locks (covered on the wire
        // in tests/notify_lock_wire.rs).
        let e = crate::Engine::in_memory();
        for sql in [
            "SELECT 1 FOR UPDATE",
            "SELECT 1 FOR SHARE NOWAIT",
            "SELECT 1 FOR UPDATE LIMIT 1",
            "SELECT 1 LIMIT 1 FOR UPDATE",
            "SELECT (SELECT 1 FOR UPDATE)",
        ] {
            match e.execute(sql).expect("executes") {
                QueryResult::Rows(rs) => assert_eq!(rs.row_count(), 1, "{sql}"),
                other => panic!("{sql}: expected rows, got {other:?}"),
            }
        }
        // Unknown `OF` relation is PostgreSQL's 42P01 (review round
        // 2: was 42804).
        for sql in ["SELECT 1 FOR UPDATE OF x", "SELECT 1 FOR UPDATE OF \"x\""] {
            match e.execute(sql) {
                Err(crate::Error::TableNotFound(name)) => assert_eq!(name, "x", "{sql}"),
                other => panic!("{sql}: expected TableNotFound(x), got {other:?}"),
            }
        }
    }

    /// Prescan: every trigger family must hit the prescan.
    /// Removing a token from `sql_may_need_rewrite` fails the matching
    /// row here (and the differential below), which is the negative
    /// control for the token list.
    #[test]
    fn prescan_hits_every_trigger_family() {
        for sql in [
            "SELECT oid FROM pg_class",
            "SELECT * FROM information_schema.columns",
            "SELECT * FROM columns",
            "SELECT tableoid FROM pg_type",
            "SELECT 't'::regclass",
            "SELECT 'int4'::regtype::text",
            "SELECT 'boolin'::regproc",
            "SELECT current_schema",
            "SELECT current_schemas(true)",
            "SELECT current_user",
            "SELECT session_user",
            "SELECT user",
            "SELECT has_table_privilege('t','SELECT')",
            "SELECT acldefault('r', 10)",
            "SELECT obj_description(1)",
            "SELECT col_description(1,1)",
            "SELECT format_type(20,-1)",
            "SELECT * FROM unnest(ARRAY[1,2])",
            "SELECT * FROM generate_series(1,3)",
            "SELECT generate_subscripts(ARRAY[1],1)",
            "SELECT * FROM _pg_expandarray(x)",
            "SELECT array_upper(ARRAY[1],1)",
            "SELECT ARRAY(SELECT 1)",
            "SELECT * FROM t WHERE x = ANY(ARRAY[1,2])",
            "SELECT * FROM t WHERE x <> ALL(ARRAY[1,2])",
            "SELECT extract(epoch FROM interval '1 day')",
            "SELECT date_part('epoch', interval '1 day')",
            "SELECT 'a' COLLATE \"C\"",
            "SELECT * FROM t WHERE x IN (SELECT x FROM u)",
            "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u)",
            "SELECT * FROM t, LATERAL (SELECT 1) s",
            "SELECT count(DISTINCT (a,b)) FROM t",
            "SELECT pg_relation_size('t')",
            "SELECT * FROM t WHERE x = (SELECT max(y) FROM u)",
        ] {
            assert!(sql_may_need_rewrite(sql), "prescan miss: {sql}");
        }
        for sql in [
            "SELECT px FROM trades WHERE ts = $1 AND sym = $2 LIMIT 1",
            "INSERT INTO insm VALUES ('2026-01-01', 'SYM01', 1.0, 1)",
            "SELECT sym, count(*), avg(px) FROM trades SAMPLE BY 1h",
            "SELECT sym, sum(qty) FROM trades GROUP BY sym",
            "UPDATE t SET x = 1 WHERE y = 2",
            "DELETE FROM t WHERE x = 3",
        ] {
            assert!(!sql_may_need_rewrite(sql), "prescan false hit: {sql}");
        }
    }

    /// Prescan differential: for >=20,000 generated
    /// statements (deterministic template x parameter grid over plain
    /// DML plus every trigger shape), whenever the prescan says
    /// "skip" the full rewrite path must produce byte-identical text.
    /// Any counterexample is a missing token.
    #[test]
    fn prescan_differential_20k() {
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, x LONG, amt DOUBLE)")
            .expect("create t");
        e.execute("CREATE TABLE u (ts TIMESTAMP, sym SYMBOL, y LONG)")
            .expect("create u");
        let templates: &[String] = &[
            "SELECT x FROM t WHERE ts = $1 AND sym = 'S{n}' LIMIT 1".into(),
            "SELECT ts, sym, x + {n}, amt * 2 FROM t WHERE x > {n} ORDER BY ts DESC LIMIT 10".into(),
            "INSERT INTO t VALUES ('2026-01-01 00:00:00','SYM{i}',{n}.5,{n})".into(),
            "INSERT INTO t VALUES ('2026-01-01','A',{n},1),('2026-01-02','B',{m},2),('2026-01-03','C',{k},3)".into(),
            "UPDATE t SET x = x + {n} WHERE sym = 'S{i}'".into(),
            "DELETE FROM t WHERE x BETWEEN {n} AND {m}".into(),
            "SELECT sym, count(*), sum(x), avg(amt) FROM t GROUP BY sym".into(),
            "SELECT sym, count(*) FROM t SAMPLE BY 1h".into(),
            "SELECT x FROM t WHERE sym IN ('A','B','C{i}') AND x <> {n}".into(),
            "SELECT CASE WHEN x > {n} THEN 'big' ELSE 'small' END FROM t".into(),
            "SELECT x FROM t WHERE amt >= {n} OR amt IS NULL".into(),
            "SELECT DISTINCT sym FROM t".into(),
            "SELECT x FROM t WHERE x = ANY (ARRAY[1,2,{n}])".into(),
            "SELECT x FROM t WHERE x <> ALL (ARRAY[1,2])".into(),
            "SELECT extract(epoch FROM interval '1 day') FROM t".into(),
            "SELECT date_part('day', interval '2 days') FROM t".into(),
            "SELECT 'a' COLLATE \"C\" FROM t".into(),
            "SELECT current_schema FROM t".into(),
            "SELECT current_user FROM t".into(),
            "SELECT user FROM t".into(),
            "SELECT 't'::regclass FROM t".into(),
            "SELECT 'int4'::regtype::text FROM t".into(),
            "SELECT * FROM generate_series(1,{n})".into(),
            "SELECT * FROM unnest(ARRAY[1,2,{n}])".into(),
            "SELECT * FROM t WHERE x IN (SELECT y FROM u WHERE y > {n})".into(),
            "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.y = t.x)".into(),
            "SELECT (SELECT max(y) FROM u WHERE u.sym = t.sym) FROM t".into(),
            "SELECT count(DISTINCT (sym, x)) FROM t".into(),
            "SELECT oid, relname FROM pg_class WHERE relname = 't{n}'".into(),
            "SELECT tableoid, typname FROM pg_type".into(),
            "SELECT * FROM information_schema.columns WHERE table_name = 't'".into(),
            "SELECT format_type(20, -1) FROM t".into(),
            "SELECT pg_relation_size('t') FROM t".into(),
            "SELECT * FROM t, LATERAL (SELECT 1 AS one) s".into(),
            "SELECT ARRAY(SELECT 1) FROM t".into(),
            "SELECT x FROM t WHERE x = (SELECT {n})".into(),
        ];
        let total = 20_000usize;
        let mut skipped = 0usize;
        let mut checked = 0usize;
        for idx in 0..total {
            let n = (idx % 97) + 1;
            let m = (idx % 89) + 1;
            let k = (idx % 83) + 1;
            let i = idx % 1000;
            let sql = templates[idx % templates.len()]
                .replace("{n}", &n.to_string())
                .replace("{m}", &m.to_string())
                .replace("{k}", &k.to_string())
                .replace("{i}", &i.to_string());
            let (mut stmt, _) = match e.parse_one(&sql) {
                Ok(v) => v,
                Err(_) => continue,
            };
            checked += 1;
            if sql_may_need_rewrite(&sql) {
                continue;
            }
            skipped += 1;
            let before = stmt.to_string();
            rewrite_statement(&e, &mut stmt)
                .unwrap_or_else(|err| panic!("rewrite failed for skipped sql {sql}: {err}"));
            let after = stmt.to_string();
            assert_eq!(
                before, after,
                "prescan counterexample (missing token?): {sql}"
            );
        }
        assert!(checked >= 20_000 - templates.len(), "checked={checked}");
        assert!(skipped > 1000, "too few skipped statements: {skipped}");
    }

    #[test]
    fn delete_returning_describes_projected_columns() {
        // Describe (extended protocol) derives RowDescription from
        // `prepare_typed`'s result columns. A DELETE RETURNING must
        // describe the projected expressions (not the table, and not
        // NoData), otherwise the following DataRow is rejected by
        // psycopg/libpq with "data without prior row description".
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, x LONG, amt NUMERIC(10,2))")
            .expect("create");

        let p = e
            .prepare("DELETE FROM t WHERE x = $1 RETURNING ts, x, x * 2 AS dbl, amt")
            .expect("prepare delete returning");
        assert_eq!(p.param_count, 1);
        let cols: Vec<(String, SqlType)> = p
            .result_columns
            .iter()
            .map(|c| (c.name.clone(), c.ty))
            .collect();
        assert_eq!(
            cols,
            vec![
                ("ts".to_string(), SqlType::Timestamp),
                ("x".to_string(), SqlType::Long),
                ("dbl".to_string(), SqlType::Long),
                (
                    "amt".to_string(),
                    SqlType::Numeric(crate::types::encode_numeric_typmod(10, 2)),
                ),
            ]
        );

        // `RETURNING *` reports the whole schema in column order.
        let star = e
            .prepare("DELETE FROM t RETURNING *")
            .expect("prepare delete returning star");
        assert_eq!(
            star.result_columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            vec!["ts", "sym", "x", "amt"]
        );

        // A plain DELETE has no rows in its description.
        let plain = e
            .prepare("DELETE FROM t WHERE x = $1")
            .expect("prepare delete");
        assert!(plain.result_columns.is_empty());
    }

    #[test]
    fn placeholder_count_capped_at_pg_limit() {
        // Regression (Finding 11): $999999999 used to drive an
        // 8 GiB hints allocation (then abort) in prepare_typed.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
            .expect("create");
        for n in [65536usize, 70000, 999_999_999] {
            let err = e
                .prepare(&format!("SELECT x FROM t WHERE x = ${n}"))
                .expect_err("over-limit prepare must error");
            assert!(err.to_string().contains("65535"), "{err}");
        }
        e.prepare("SELECT x FROM t WHERE x = $3")
            .expect("within limit");
    }

    #[test]
    fn long_and_chain_does_not_overflow_stack() {
        // Regression (Finding 8): a 500-predicate AND chain aborted
        // with a stack overflow in the planner/evaluator recursion
        // (debug build, 8 MiB stack); absurd chains must error.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
            .expect("create");
        e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
            .expect("insert");
        let chain = |n: usize, sql_op: &str| {
            let mut s = String::from("SELECT x FROM t WHERE ");
            for i in 0..n {
                if i > 0 {
                    s.push_str(sql_op);
                }
                s.push_str("x = 1");
            }
            s
        };
        // Hundreds of ANDed/ORed predicates still work (iterative).
        for op in [" AND ", " OR "] {
            match e.execute(&chain(500, op)) {
                Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1, "op {op}"),
                other => panic!("500-chain op {op}: {other:?}"),
            }
        }
        // The same chain as a boolean projection, in HAVING, and with
        // a substituted parameter (substitute/execute_parsed paths).
        let expr_chain = |n: usize| {
            let mut s = String::from("(");
            for i in 0..n {
                if i > 0 {
                    s.push_str(" AND ");
                }
                s.push_str("x = 1");
            }
            s.push(')');
            s
        };
        match e.execute(&format!("SELECT {} FROM t", expr_chain(500))) {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(rs.row_count(), 1);
                assert_eq!(rs.rows()[0][0], Value::Bool(true));
            }
            other => panic!("bool projection chain: {other:?}"),
        }
        match e.execute(&format!(
            "SELECT x FROM t GROUP BY x HAVING {}",
            expr_chain(500)
        )) {
            Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
            other => panic!("HAVING chain: {other:?}"),
        }
        let mut param_sql = String::from("SELECT x FROM t WHERE x = $1");
        for _ in 0..499 {
            param_sql.push_str(" AND x = 1");
        }
        match e.execute_params(&param_sql, &[Value::Long(1)]) {
            Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
            other => panic!("param chain: {other:?}"),
        }
        let prepared = e.prepare(&param_sql).expect("prepare long chain");
        assert_eq!(prepared.param_count, 1);
        // Absurd flat chains error instead of overflowing.
        assert!(e.execute(&chain(20_000, " AND ")).is_err());
        // Deep non-chain nesting (arithmetic left chain) errors.
        let mut plus = String::from("SELECT x FROM t WHERE x = ");
        for i in 0..2000 {
            if i > 0 {
                plus.push_str(" + ");
            }
            plus.push('0');
        }
        assert!(e.execute(&plus).is_err());
        // Large IN lists still work (elements are siblings, not depth).
        let mut inlist = String::from("SELECT x FROM t WHERE x IN (");
        for i in 0..10_000 {
            if i > 0 {
                inlist.push(',');
            }
            inlist.push('1');
        }
        inlist.push(')');
        match e.execute(&inlist) {
            Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
            other => panic!("large IN list: {other:?}"),
        }
    }

    #[test]
    fn sql_text_shape_ignores_literals_comments_and_quoted_idents() {
        // Junk that looks like deep nesting inside strings, quoted
        // identifiers, dollar-quoted strings and comments must not
        // count toward the token-level depth bound.
        let junk = "(".repeat(5000) + &" AND x = 1 OR ".repeat(5000);
        let sql = format!(
            "SELECT {junk:?} AS \"(((AND\", $$ {junk} $$ FROM t \
             WHERE x = 1 /* {junk} */ AND x = 1 -- {junk}\n"
        );
        validate_sql_text_shape(&sql).expect("literal/comment junk must not count");
        let esc = format!("SELECT E'\\\\' || '{junk}'");
        validate_sql_text_shape(&esc).expect("E-string junk must not count");
        //...but the same tokens as real operators/nesting reject.
        let and_chain = format!(
            "SELECT x FROM t WHERE {}",
            "x = 1 AND ".repeat(5000) + "x = 1"
        );
        let err = validate_sql_text_shape(&and_chain).expect_err("real AND chain must reject");
        assert!(err.to_string().contains("raw depth"), "{err}");
    }

    #[test]
    fn values_row_cap_scan_counts_list_rows_only() {
        // B2: legitimate VALUES shapes (standalone, derived, CTE,
        // set-op operand, INSERT list, ROW spelling, nested list in
        // a row expression, and `values` inside literals or as a
        // plain identifier) pass the pre-parse cap scan; the depth
        // validator alone must accept them.
        for sql in [
            "VALUES (1), (2), (3)",
            "VALUES ROW(1, 2), ROW(3, 4)",
            "SELECT * FROM (VALUES (1), (2)) AS v(a) ORDER BY a",
            "WITH v(a) AS (VALUES (1), (2)) SELECT count(*) FROM v",
            "SELECT 1 UNION ALL VALUES (2), (3)",
            "INSERT INTO t VALUES (1), (2), (3)",
            "SELECT 'VALUES (1), (2)'",
            "SELECT values FROM t",
            "VALUES ((SELECT max(a) FROM (VALUES (1), (2)) AS s(a))), (4)",
        ] {
            validate_sql_text_shape(sql).unwrap_or_else(|e| panic!("{sql:?} must pass: {e}"));
        }
        // Over-cap is refused from tokens alone (the full 1M-row
        // engine-level case is in tests/depth_safety.rs).
        let mut over = String::from("VALUES ");
        for i in 0..=crate::sql::plan::MAX_VALUES_ROWS {
            if i > 0 {
                over.push(',');
            }
            over.push_str("(1)");
        }
        let err = validate_sql_text_shape(&over).expect_err("over-cap VALUES must refuse");
        assert!(err.to_string().contains("more than"), "{err}");
        assert!(matches!(err, Error::StackDepthExceeded(_)), "{err:?}");
    }

    #[test]
    fn values_ast_estimate_matches_measured_cost_model() {
        // (B2): the pre-parse estimate must be in the
        // measured ballpark (limits-batch raised the per-atom
        // constant to 4096 to cover AST + plan + execution peak:
        // rows*512 + atoms*4096 + atom bytes = ~4609 B/row here) so
        // a 1 MiB budget refuses a large list before the AST is
        // built, and a 1M-row list exceeds even the default 4 GiB
        // budget (refused early instead of allocating ~3.3 GB).
        let mut sql = String::from("WITH v(a) AS (VALUES ");
        for i in 0..10_000 {
            if i > 0 {
                sql.push(',');
            }
            sql.push_str("(1)");
        }
        sql.push_str(") SELECT count(*) FROM v");
        let est = validate_sql_text_shape_estimate(&sql).expect("valid shape");
        assert!(
            est > 10_000 * 4_000 && est < 10_000 * 5_000,
            "estimate for 10k narrow rows: {est}"
        );
        // No VALUES list -> no AST estimate.
        assert_eq!(
            validate_sql_text_shape_estimate("SELECT 1").expect("valid shape"),
            0
        );
        // Wider rows estimate more (per-cell atoms dominate).
        let wide = "VALUES (1,2,3,4), (5,6,7,8)";
        let est_wide = validate_sql_text_shape_estimate(wide).expect("valid shape");
        assert!(
            est_wide > 8 * 4_000 && est_wide < 8 * 5_000 + 2 * 512,
            "wide estimate: {est_wide}"
        );
    }

    #[test]
    fn deep_flat_shapes_rejected_on_small_stack() {
        // Regression (review2, Finding 2): a 100k-term flat AND
        // chain aborted the whole process (stack overflow) because
        // the recursive AST was built and dropped before the
        // post-parse depth check could run. Over-deep shapes of
        // every flat flavour must now error from the token-level
        // bound, on a 2 MiB stack, without aborting; legitimate
        // large sibling lists (VALUES rows, IN lists, projections)
        // must still work.
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let e = crate::Engine::in_memory();
                e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
                    .expect("create");
                e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
                    .expect("insert");

                let chain = |n: usize, term: &str, sep: &str| {
                    let mut s = String::new();
                    for i in 0..n {
                        if i > 0 {
                            s.push_str(sep);
                        }
                        s.push_str(term);
                    }
                    s
                };
                let raw_depth_err = |sql: &str, label: &str| match e.execute(sql) {
                    Err(err) => assert!(
                        err.to_string().contains("raw depth"),
                        "{label}: unexpected error: {err}"
                    ),
                    Ok(other) => panic!("{label}: expected rejection, got {other:?}"),
                };

                // Flat operator chains: reject before any AST exists.
                raw_depth_err(
                    &format!("SELECT x FROM t WHERE {}", chain(100_000, "x = 1", " AND ")),
                    "AND 100k",
                );
                raw_depth_err(
                    &format!("SELECT x FROM t WHERE {}", chain(100_000, "x = 1", " OR ")),
                    "OR 100k",
                );
                raw_depth_err(
                    &format!("SELECT x FROM t WHERE x = {}", chain(100_000, "1", " + ")),
                    "plus 100k",
                );
                raw_depth_err(
                    &format!("SELECT {}", chain(100_000, "'a'", " || ")),
                    "concat 100k",
                );
                raw_depth_err(
                    &format!("SELECT x FROM t WHERE {}", chain(100_000, "x < 2", " = ")),
                    "comparison chain",
                );
                // Nested CASE frames.
                let nested_case = |depth: usize| {
                    format!(
                        "SELECT {}x{} FROM t",
                        "CASE WHEN x = 1 THEN ".repeat(depth),
                        " END".repeat(depth)
                    )
                };
                raw_depth_err(&nested_case(5000), "nested CASE 5000");
                // UNION legs accumulate left-deep set-operation depth.
                raw_depth_err(
                    &format!(
                        "SELECT x FROM t{}",
                        " UNION ALL SELECT x FROM t".repeat(5000)
                    ),
                    "UNION 5000",
                );
                // Deep `::` cast chain through the fast-insert path.
                raw_depth_err(
                    &format!(
                        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1{})",
                        "::bigint".repeat(5000)
                    ),
                    "cast chain 5000",
                );
                // Deep parenthesised nesting and prefix chains.
                assert!(e
                    .execute(&format!(
                        "SELECT {}x{} FROM t",
                        "(".repeat(5000),
                        ")".repeat(5000)
                    ))
                    .is_err());
                assert!(e
                    .execute(&format!("SELECT {}x FROM t", "NOT ".repeat(5000)))
                    .is_err());

                // Legitimate shapes still work on the small stack.
                match e.execute(&format!(
                    "SELECT x FROM t WHERE {}",
                    chain(500, "x = 1", " AND ")
                )) {
                    Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
                    other => panic!("500-AND: {other:?}"),
                }
                // (Deeper CASE nesting than this is rejected cleanly
                // by sqlparser's own recursion limit, as before.)
                match e.execute(&nested_case(10)) {
                    Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
                    other => panic!("nested CASE 10: {other:?}"),
                }
                match e.execute(&format!(
                    "SELECT x FROM t{}",
                    " UNION ALL SELECT x FROM t".repeat(99)
                )) {
                    Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 100),
                    other => panic!("UNION 100: {other:?}"),
                }
                // JOIN chains: the AST holds them in a flat Vec, but
                // they plan into a left-deep tree the executor
                // recurses over, so long chains are rejected by the
                // planner bound instead of overflowing the stack.
                let join_sql = |n: usize| {
                    let mut s = String::from("SELECT a0.x FROM t a0");
                    for i in 1..n {
                        s.push_str(&format!(" JOIN t a{i} ON a{i}.x = a{}.x", i - 1));
                    }
                    s
                };
                match e.execute(&join_sql(200)) {
                    Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
                    other => panic!("JOIN chain 200: {other:?}"),
                }
                match e.execute(&join_sql(1000)) {
                    Err(err) => assert!(
                        err.to_string().contains("JOIN chain"),
                        "JOIN chain 1000: {err}"
                    ),
                    Ok(other) => panic!("JOIN chain 1000: expected rejection, got {other:?}"),
                }
                // IN list with 100k literals (siblings, not depth).
                match e.execute(&format!(
                    "SELECT x FROM t WHERE x IN ({})",
                    chain(100_000, "1", ",")
                )) {
                    Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
                    other => panic!("IN 100k: {other:?}"),
                }
                // Strings/comments/quoted identifiers full of fake
                // nesting do not count.
                let junk = "(".repeat(5000) + &" AND x = 1 OR ".repeat(5000);
                match e.execute(&format!(
                    "SELECT x AS \"(((AND\" FROM t WHERE x = 1 /* {junk} */ \
                     AND 'a(((AND' = 'a(((AND' AND $$b(((AND$$ = $$b(((AND$$ -- {junk}\n"
                )) {
                    Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
                    other => panic!("literal junk: {other:?}"),
                }
                // Multi-row INSERT with 100k literal rows (fast path).
                e.execute("CREATE TABLE t_big (ts TIMESTAMP, x LONG)")
                    .expect("create big");
                let mut big = String::from("INSERT INTO t_big VALUES ");
                for i in 0..100_000 {
                    if i > 0 {
                        big.push(',');
                    }
                    big.push_str("('2026-12-11 10:00:00', 1)");
                }
                match e.execute(&big) {
                    Ok(QueryResult::Command { rows_affected, .. }) => {
                        assert_eq!(rows_affected, 100_000);
                    }
                    other => panic!("100k-row INSERT: {other:?}"),
                }
                // Multi-row INSERT through the AST path (expression
                // values defeat the fast path) also stays shallow.
                e.execute("CREATE TABLE t_expr (ts TIMESTAMP, x LONG)")
                    .expect("create expr");
                let mut exprs = String::from("INSERT INTO t_expr VALUES ");
                for i in 0..20_000 {
                    if i > 0 {
                        exprs.push(',');
                    }
                    exprs.push_str("('2026-12-11 10:00:00', 1 + 0)");
                }
                match e.execute(&exprs) {
                    Ok(QueryResult::Command { rows_affected, .. }) => {
                        assert_eq!(rows_affected, 20_000);
                    }
                    other => panic!("20k expression INSERT: {other:?}"),
                }
                // generate_series keeps working far past the UNION
                // depth bound (balanced internal construction).
                match e.execute("SELECT r FROM generate_series(1, 5000) AS s(r)") {
                    Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 5000),
                    other => panic!("generate_series 5000: {other:?}"),
                }
            })
            .expect("spawn 2MiB thread");
        handle.join().expect("2MiB thread panicked");
    }

    #[test]
    fn execute_params_typed_literals() {
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 1.5)")
            .expect("insert");
        let r = e
            .execute_params(
                "SELECT px FROM t WHERE sym = $1 AND px > $2",
                &[Value::Text("AAPL".into()), Value::Float(1.0)],
            )
            .expect("exec params");
        match r {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.row_count(), 1);
                assert_eq!(rs.to_text_rows(), vec![vec![Some("1.5".into())]]);
            }
            other => panic!("expected rows, got {other:?}"),
        }
        // Timestamp-typed parameter via hint.
        let r2 = e
            .execute_params_typed(
                "SELECT count(*) FROM t WHERE ts >= $1",
                &[Value::Timestamp(0)],
                &[Some(OID_TIMESTAMP)],
            )
            .expect("exec ts param");
        match r2 {
            QueryResult::Rows(rs) => assert_eq!(rs.row_count(), 1),
            other => panic!("expected rows, got {other:?}"),
        }
        // Wrong arity is an error, not a panic.
        assert!(e
            .execute_params("SELECT $1, $2", &[Value::Long(1)])
            .is_err());
    }

    #[test]
    fn prepare_typed_temporal_hints_keep_types() {
        // Defect #8: a timestamptz OID hint must dummy-plan as
        // timestamptz so Describe reports OID 1184 (not 1114) and
        // drivers decode an aware value. TIME/INTERVAL hints dummy
        // as their own types for the same reason.
        let e = crate::Engine::in_memory();
        for (oid, want) in [
            (OID_TIMESTAMPTZ, SqlType::TimestampTz),
            (OID_TIMESTAMP, SqlType::Timestamp),
            (OID_TIME, SqlType::Time),
            (OID_INTERVAL, SqlType::Interval),
            (OID_DATE, SqlType::Date),
        ] {
            let p = e
                .prepare_typed("SELECT $1", &[Some(oid)])
                .expect("prepare typed");
            assert_eq!(p.result_columns.len(), 1, "oid {oid}");
            assert_eq!(p.result_columns[0].ty, want, "oid {oid}");
        }
        // Text execution under a timestamptz hint yields a
        // timestamptz-typed result at the right instant.
        let r = e
            .execute_params_typed(
                "SELECT $1",
                &[Value::Text("2024-01-15 12:00:00+05:30".into())],
                &[Some(OID_TIMESTAMPTZ)],
            )
            .expect("exec aware text param");
        match r {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.column_types, vec![SqlType::TimestampTz]);
                assert_eq!(
                    rs.to_text_rows(),
                    vec![vec![Some("2024-01-15 06:30:00+00".into())]]
                );
            }
            other => panic!("expected rows, got {other:?}"),
        }
    }

    #[test]
    fn virtual_catalog_tables() {
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
            .expect("create");
        match e.execute("SELECT relname FROM pg_class WHERE relname = 't'") {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(rs.to_text_rows(), vec![vec![Some("t".into())]]);
            }
            other => panic!("expected rows, got {other:?}"),
        }
        match e.execute(
            "SELECT attname FROM pg_attribute WHERE attrelid = 't'::regclass ORDER BY attnum",
        ) {
            Ok(QueryResult::Rows(rs)) => {
                let rows = rs.to_text_rows();
                // 6 system columns (attnum -6..-1, F10) + 2 user
                // columns, ordered by attnum: tableoid first.
                assert_eq!(rows.len(), 8, "pg_attribute rows: {rows:?}");
                assert_eq!(rows[0], vec![Some("tableoid".to_string())]);
            }
            other => panic!("expected attribute rows, got {other:?}"),
        }
        let oid = table_oid(&e, "t");
        assert!(
            (USER_OID_BASE..USER_OID_BASE + USER_OID_RANGE).contains(&oid),
            "user oid in u32-safe range: {oid}"
        );
        assert!((0..4_294_967_295).contains(&oid));
        // Stable while the table exists, even if an earlier-sorting
        // table appears afterwards.
        e.execute("CREATE TABLE aaa (ts TIMESTAMP, x LONG)")
            .expect("create aaa");
        assert_eq!(table_oid(&e, "t"), oid);
        assert_ne!(table_oid(&e, "aaa"), oid);
    }

    /// One probed OID class at scale: plain primaries collide (the
    /// negative control that makes the uniqueness assertion
    /// meaningful), the probed assignment is unique, independent of
    /// input order, within the class ranges, and preserves every
    /// non-colliding primary candidate.
    fn check_probed_class<K: Ord + Eq + std::hash::Hash + Clone + std::fmt::Debug>(
        items: Vec<(K, i64)>,
        lo: i64,
        hi: i64,
        ov: (i64, i64),
    ) {
        use std::collections::HashSet;
        let n = items.len();
        let primaries: Vec<i64> = items.iter().map(|(_, p)| *p).collect();
        let uniq_primary: HashSet<i64> = primaries.iter().copied().collect();
        assert!(
            uniq_primary.len() < n,
            "negative control: plain primaries must collide at this scale ({} unique of {})",
            uniq_primary.len(),
            n
        );
        let assigned = assign_class_oids(items.clone(), lo, hi, ov.0, ov.1);
        assert_eq!(assigned.len(), n, "one oid per object");
        let vals: HashSet<i64> = assigned.values().copied().collect();
        assert_eq!(vals.len(), n, "assigned oids are unique");
        let mut reversed = items.clone();
        reversed.reverse();
        let assigned_reversed = assign_class_oids(reversed, lo, hi, ov.0, ov.1);
        assert_eq!(assigned, assigned_reversed, "creation-order independent");
        let mut counts: std::collections::HashMap<i64, usize> = std::collections::HashMap::new();
        for p in &primaries {
            *counts.entry(*p).or_insert(0) += 1;
        }
        for (key, primary) in &items {
            if counts[primary] == 1 {
                assert_eq!(assigned[key], *primary, "non-colliding primary preserved");
            }
        }
        for v in &vals {
            assert!(
                (*v >= lo && *v < hi) || (*v >= ov.0 && *v < ov.1),
                "oid {v} inside class ranges"
            );
            assert!(
                *v > 16_384 && *v < 4_294_967_296,
                "oid {v} fits u32 above reserved"
            );
        }
    }

    #[test]
    fn probed_oid_assignment_unique_at_50k_per_class() {
        const N: usize = 50_000;
        // Constraints (400k primaries) and their backing indexes
        // (500k primaries) share the identity parts.
        check_probed_class(
            (0..N)
                .map(|i| {
                    let parts = vec![
                        format!("t{i}"),
                        format!("t{i}_pkey"),
                        "p".to_string(),
                        "a".to_string(),
                        String::new(),
                        String::new(),
                    ];
                    let primary = synthetic_oid(400_000, &parts);
                    (parts, primary)
                })
                .collect(),
            400_000,
            500_000,
            OID_OVERFLOW_CONSTRAINTS,
        );
        check_probed_class(
            (0..N)
                .map(|i| {
                    let parts = vec![
                        format!("t{i}"),
                        format!("t{i}_pkey"),
                        "p".to_string(),
                        "a".to_string(),
                        String::new(),
                        String::new(),
                    ];
                    let primary = synthetic_oid(500_000, &parts);
                    (parts, primary)
                })
                .collect(),
            500_000,
            600_000,
            OID_OVERFLOW_BACKING_INDEXES,
        );
        // Secondary indexes.
        check_probed_class(
            (0..N)
                .map(|i| {
                    let parts = vec![
                        format!("idx{i}"),
                        format!("t{i}"),
                        "a".to_string(),
                        "true".to_string(),
                    ];
                    let primary = synthetic_oid(600_000, &parts);
                    (parts, primary)
                })
                .collect(),
            600_000,
            700_000,
            OID_OVERFLOW_SECONDARY_INDEXES,
        );
        // Views.
        check_probed_class(
            (0..N)
                .map(|i| {
                    let name = format!("v{i}");
                    let primary = view_oid(&name);
                    (name, primary)
                })
                .collect(),
            700_000,
            800_000,
            OID_OVERFLOW_VIEWS,
        );
        // Tables through the production assignment entry point.
        let names: Vec<String> = (0..N).map(|i| format!("t{i}")).collect();
        let table_oids = assign_user_oids(&names);
        assert_eq!(table_oids.len(), N);
        let vals: std::collections::HashSet<i64> = table_oids.values().copied().collect();
        assert_eq!(vals.len(), N, "table oids unique at 50k");
        let mut reversed = names.clone();
        reversed.reverse();
        assert_eq!(assign_user_oids(&reversed), table_oids);
    }

    #[test]
    fn probed_oid_assignment_known_pair_and_overflow_spill() {
        // The pair that collided live under the plain hash (both
        // candidates 600039): the earlier-sorted identity keeps the
        // candidate, the other probes to the next free slot.
        let parts = |name: &str| {
            vec![
                name.to_string(),
                "rv121_oid".to_string(),
                "a".to_string(),
                "true".to_string(),
            ]
        };
        let items: Vec<(Vec<String>, i64)> = ["rv121_oid_i_9", "rv121_oid_i_4612"]
            .iter()
            .map(|name| {
                let p = parts(name);
                let primary = synthetic_oid(600_000, &p);
                assert_eq!(primary, 600_039, "negative control: plain pair collides");
                (p, primary)
            })
            .collect();
        let assigned = assign_class_oids(
            items,
            600_000,
            700_000,
            OID_OVERFLOW_SECONDARY_INDEXES.0,
            OID_OVERFLOW_SECONDARY_INDEXES.1,
        );
        assert_eq!(assigned[&parts("rv121_oid_i_4612")], 600_039);
        assert_eq!(assigned[&parts("rv121_oid_i_9")], 600_040);

        // A colliding group's probe chain must not steal a third
        // object's unique primary: A and B collide at 10, C is
        // unique at 11, so C keeps 11 and B probes past it to 12.
        let chained = assign_class_oids(
            vec![
                ("a".to_string(), 10),
                ("b".to_string(), 10),
                ("c".to_string(), 11),
            ],
            10,
            20,
            100,
            110,
        );
        assert_eq!(chained["a"], 10);
        assert_eq!(
            chained["c"], 11,
            "unique primary never stolen by a probe chain"
        );
        assert_eq!(chained["b"], 12);

        // A full primary range spills into the overflow segment.
        let spilled = assign_class_oids(
            vec![
                ("a".to_string(), 10),
                ("b".to_string(), 10),
                ("c".to_string(), 10),
                ("d".to_string(), 10),
            ],
            10,
            13,
            100,
            110,
        );
        assert_eq!(spilled["a"], 10);
        assert_eq!(spilled["b"], 11);
        assert_eq!(spilled["c"], 12);
        assert_eq!(spilled["d"], 100, "fourth object spills to overflow");
    }

    #[test]
    fn live_secondary_index_oids_are_unique_no_phantom_rows() {
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE rv121_oid (a LONG, b LONG)")
            .expect("create table");
        let mut names: Vec<String> =
            vec!["rv121_oid_i_9".to_string(), "rv121_oid_i_4612".to_string()];
        for i in 0..5_000 {
            names.push(format!("oidx{i}"));
        }
        for name in &names {
            let unique = name.starts_with("rv121_oid_i_");
            e.store_index(&super::super::indexes::IndexDef {
                name: name.clone(),
                table: "rv121_oid".to_string(),
                columns: vec!["a".to_string()],
                unique,
                descending: vec![false],
            })
            .expect("store index");
        }
        match e.execute(
            "SELECT ic.relname, ic.oid FROM pg_index i \
             JOIN pg_class ic ON ic.oid = i.indexrelid \
             JOIN pg_class tc ON tc.oid = i.indrelid \
             WHERE tc.relname = 'rv121_oid' ORDER BY ic.relname",
        ) {
            Ok(QueryResult::Rows(rs)) => {
                let rows = rs.to_text_rows();
                assert_eq!(rows.len(), names.len(), "one pg_index row per index");
                let relnames: std::collections::HashSet<&str> = rows
                    .iter()
                    .map(|r| r[0].as_deref().expect("relname"))
                    .collect();
                let oids: std::collections::HashSet<&str> =
                    rows.iter().map(|r| r[1].as_deref().expect("oid")).collect();
                assert_eq!(relnames.len(), names.len(), "every index published once");
                assert_eq!(oids.len(), names.len(), "every index oid distinct");
            }
            other => panic!("expected pg_index rows, got {other:?}"),
        }
        match e.execute(
            "SELECT pg_get_indexdef(ic.oid) FROM pg_index i \
             JOIN pg_class ic ON ic.oid = i.indexrelid \
             JOIN pg_class tc ON tc.oid = i.indrelid \
             WHERE tc.relname = 'rv121_oid'",
        ) {
            Ok(QueryResult::Rows(rs)) => {
                let rows = rs.to_text_rows();
                let defs: std::collections::HashSet<&str> = rows
                    .iter()
                    .map(|r| r[0].as_deref().expect("definition"))
                    .collect();
                assert_eq!(rows.len(), names.len());
                assert_eq!(defs.len(), names.len(), "definitions unambiguous by oid");
            }
            other => panic!("expected index definitions, got {other:?}"),
        }
    }

    #[test]
    fn catalog_queries_do_not_intern_into_database_dictionary() {
        // Logged-seal problem 1: virtual-catalog queries must intern
        // into a detached overlay only. The database dictionary's
        // length (and therefore every data symbol id) is unchanged
        // by catalog queries, while results stay correct.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, x LONG)")
            .expect("create");
        e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'ZZZ', 1)")
            .expect("insert");
        let before = e.symbol_snapshot().len();
        match e.execute("SELECT typname FROM pg_type WHERE typname = 'name'") {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(rs.to_text_rows(), vec![vec![Some("name".into())]]);
            }
            other => panic!("expected rows, got {other:?}"),
        }
        match e.execute("SELECT relname FROM pg_class WHERE relname = 't'") {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(rs.to_text_rows(), vec![vec![Some("t".into())]]);
            }
            other => panic!("expected rows, got {other:?}"),
        }
        match e.execute("SELECT attname FROM pg_attribute WHERE attname = 'sym'") {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(rs.to_text_rows(), vec![vec![Some("sym".into())]]);
            }
            other => panic!("expected rows, got {other:?}"),
        }
        assert_eq!(
            e.symbol_snapshot().len(),
            before,
            "catalog queries must not append to the database dictionary"
        );
        assert_eq!(e.symbol_snapshot().resolve("name"), None);
        assert_eq!(e.symbol_snapshot().resolve("relname"), None);
    }

    #[test]
    fn pg_isms() {
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create");
        e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0), ('2026-12-11 10:01:00', 'MSFT', 2.0)")
            .expect("insert");
        // regex match via ~ operator
        match e.execute("SELECT sym FROM t WHERE sym ~ '^AA'") {
            Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
            other => panic!("regex: {other:?}"),
        }
        // = ANY(literal array)
        match e.execute("SELECT count(*) FROM t WHERE sym = ANY(ARRAY['AAPL','MSFT'])") {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(rs.to_text_rows(), vec![vec![Some("2".into())]])
            }
            other => panic!("any: {other:?}"),
        }
        // extract epoch is float seconds
        match e.execute("SELECT extract(epoch FROM ts) FROM t ORDER BY ts LIMIT 1") {
            Ok(QueryResult::Rows(rs)) => {
                let rows = rs.to_text_rows();
                assert_eq!(rows.len(), 1);
                let v: f64 = rows[0][0].as_deref().unwrap_or("").parse().unwrap_or(0.0);
                assert!(v > 0.0, "epoch {v}");
            }
            other => panic!("epoch: {other:?}"),
        }
        // COLLATE ignored
        match e.execute("SELECT sym FROM t WHERE sym = 'AAPL' COLLATE pg_catalog.default") {
            Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
            other => panic!("collate: {other:?}"),
        }
        // pgjdbc getSchemas/getTypeInfo shapes: current_schemas subscript
        // and ANY(current_schemas(...)).
        match e.execute(
            "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname <> 'pg_toast' \
             AND (nspname !~ '^pg_temp_' OR nspname = (pg_catalog.current_schemas(true))[1]) \
             AND (nspname !~ '^pg_toast_temp_' \
             OR nspname = replace((pg_catalog.current_schemas(true))[1], 'pg_temp_', 'pg_toast_temp_'))",
        ) {
            Ok(QueryResult::Rows(rs)) => {
                let rows = rs.to_text_rows();
                assert!(
                    rows.iter().any(|r| r[0].as_deref() == Some("public")),
                    "schemas: {rows:?}"
                );
            }
            other => panic!("current_schemas subscript: {other:?}"),
        }
        match e.execute(
            "SELECT typname FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n \
             ON t.typnamespace = n.oid WHERE t.typname = 'float8' \
             AND (n.nspname = 'pg_catalog' OR n.nspname = ANY(current_schemas(true)))",
        ) {
            Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 1),
            other => panic!("ANY current_schemas: {other:?}"),
        }
        // pgjdbc getColumns shape pieces: attisdropped filter + nullif.
        match e.execute(
            "SELECT attname FROM pg_attribute WHERE NOT attisdropped AND attnum > 0 ORDER BY attnum",
        ) {
            Ok(QueryResult::Rows(rs)) => assert!(rs.row_count() >= 3),
            other => panic!("attisdropped: {other:?}"),
        }
        match e.execute("SELECT nullif(attidentity, '') FROM pg_attribute LIMIT 1") {
            Ok(QueryResult::Rows(_)) => {}
            other => panic!("nullif: {other:?}"),
        }
        // generate_series table function + cacheSQLTypes shape.
        match e.execute("SELECT r FROM generate_series(1, 3) AS s(r) ORDER BY r") {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(
                    rs.to_text_rows(),
                    vec![
                        vec![Some("1".into())],
                        vec![Some("2".into())],
                        vec![Some("3".into())]
                    ]
                );
            }
            other => panic!("generate_series: {other:?}"),
        }
        match e.execute(
            "SELECT typinput='pg_catalog.array_in'::regproc AS is_array, typtype, typname, pg_type.oid \
             FROM pg_catalog.pg_type \
             LEFT JOIN (SELECT ns.oid AS nspoid, ns.nspname, r.r FROM pg_namespace AS ns \
             JOIN (SELECT s.r, (current_schemas(false))[s.r] AS nspname \
             FROM generate_series(1, array_upper(current_schemas(false), 1)) AS s(r)) AS r \
             USING (nspname)) AS sp ON sp.nspoid = typnamespace \
             ORDER BY pg_type.oid DESC",
        ) {
            Ok(QueryResult::Rows(rs)) => {
                assert!(rs.row_count() >= 14, "cache rows {}", rs.row_count());
            }
            other => panic!("cacheSQLTypes shape: {other:?}"),
        }
        // pgjdbc getTypeInfo shape: correlated relkind subquery on typrelid.
        match e.execute(
            "SELECT t.typname, t.oid FROM pg_catalog.pg_type t \
             JOIN pg_catalog.pg_namespace n ON (t.typnamespace = n.oid) \
             WHERE n.nspname != 'pg_toast' AND (t.typrelid = 0 OR \
             (SELECT c.relkind = 'c' FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid)) \
             AND has_type_privilege(t.oid, 'USAGE')",
        ) {
            Ok(QueryResult::Rows(rs)) => {
                assert!(rs.row_count() >= 14, "typeinfo rows {}", rs.row_count());
            }
            other => panic!("getTypeInfo shape: {other:?}"),
        }
    }

    #[test]
    fn correlated_subquery_rewrite_and_wildcard_guard() {
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)")
            .expect("create");
        e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 2)")
            .expect("insert");
        // User-table correlated EXISTS with an explicit projection is
        // decorrelated by `sql::tvf` (DISTINCT keys + LEFT JOIN, so
        // at most one derived row matches and rows never multiply);
        // the legacy catalog-only rewrite below remains as fallback.
        match e
            .execute("SELECT x.sym FROM t x WHERE EXISTS (SELECT 1 FROM t y WHERE y.qty = x.qty)")
        {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(rs.row_count(), 1, "correlated EXISTS rows");
            }
            other => panic!("user-table correlated EXISTS must succeed, got {other:?}"),
        }
        // The same shape against virtual catalog relations (the
        // psql describe use case) is still rewritten and returns
        // only the named columns.
        match e.execute(
            "SELECT t.typname FROM pg_catalog.pg_type t \
             WHERE EXISTS (SELECT 1 FROM pg_catalog.pg_type u WHERE u.oid = t.oid)",
        ) {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(
                    rs.column_names()
                        .iter()
                        .map(String::as_str)
                        .collect::<Vec<_>>(),
                    vec!["typname"]
                );
                assert!(
                    rs.row_count() >= 14,
                    "catalog EXISTS rows {}",
                    rs.row_count()
                );
            }
            other => panic!("catalog correlated EXISTS: {other:?}"),
        }
        // Wildcard projection: rewrite is skipped so the derived
        // helper columns cannot leak; the planner reports Unsupported.
        match e.execute("SELECT * FROM t x WHERE EXISTS (SELECT 1 FROM t y WHERE y.qty = x.qty)") {
            Err(crate::Error::Unsupported(_)) => {}
            other => panic!("wildcard correlated EXISTS must be Unsupported, got {other:?}"),
        }
    }

    fn rows_of(e: &crate::Engine, sql: &str) -> Vec<Vec<Value>> {
        match e.execute(sql) {
            Ok(QueryResult::Rows(rs)) => rs.rows().to_vec(),
            other => panic!("{sql}: {other:?}"),
        }
    }

    #[test]
    fn quoted_null_in_text_array_is_not_sql_null() {
        // pgjdbc getSQLKeywords() runs exactly:
        //   select string_agg(word, ',') from pg_get_keywords()
        //   where word <> ALL ('{<standard keywords>,"null",...}'::text[])
        // The double-quoted `"null"` is the literal *string* "null". If
        // it is mistaken for SQL NULL the `<> ALL` (NOT IN) becomes NULL
        // for every row, string_agg returns NULL and pgjdbc caches a
        // null keyword list. Keep it a string so non-standard keywords
        // survive the filter.
        let e = crate::Engine::in_memory();
        let got = rows_of(
            &e,
            "SELECT string_agg(word, ',') FROM pg_get_keywords() \
             WHERE word <> ALL ('{begin,returning,\"null\",TRUE,FALSE}'::text[])",
        );
        match &got[0][0] {
            Value::Text(s) => {
                assert!(s.contains("analyse"), "keyword lost: {s}");
                assert!(!s.contains("returning"), "filtered keyword kept: {s}");
                assert!(!s.contains("begin"), "filtered keyword kept: {s}");
            }
            other => panic!("quoted \"null\" poisoned NOT IN: {other:?}"),
        }
        // Edge: an UNQUOTED `null` really is NULL and, per SQL semantics,
        // poisons NOT IN so no rows survive (string_agg -> NULL).
        let poisoned = rows_of(
            &e,
            "SELECT string_agg(word, ',') FROM pg_get_keywords() \
             WHERE word <> ALL ('{null}'::text[])",
        );
        assert_eq!(poisoned[0][0], Value::Null);
    }

    #[test]
    fn interval_epoch_date_part_and_arithmetic() {
        // Older Grafana `$__timeGroup` / `$__timeFilter` expansions use
        // extract/date_part over interval literals and timestamp ±
        // interval arithmetic.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
            .expect("create");
        e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
            .expect("insert");
        let base = match &rows_of(&e, "SELECT ts FROM t")[0][0] {
            Value::Timestamp(ns) => *ns,
            other => panic!("base ts: {other:?}"),
        };
        assert_eq!(
            rows_of(
                &e,
                "SELECT extract(epoch from interval '60 seconds') FROM t"
            )[0][0]
                .to_text(),
            Some("60.000000".to_string())
        );
        assert_eq!(
            rows_of(&e, "SELECT date_part('epoch', interval '1 hour') FROM t")[0][0],
            Value::Float(3600.0)
        );
        assert_eq!(
            rows_of(
                &e,
                "SELECT extract(day from interval '2 days 3 hours') FROM t"
            )[0][0]
                .to_text(),
            Some("2".to_string())
        );
        assert_eq!(
            rows_of(&e, "SELECT ts + interval '1 day' FROM t")[0][0],
            Value::Timestamp(base + 86_400_000_000_000)
        );
        assert_eq!(
            rows_of(&e, "SELECT ts - interval '1 hour' FROM t")[0][0],
            Value::Timestamp(base - 3_600_000_000_000)
        );
        assert_eq!(
            rows_of(&e, "SELECT interval '30 minutes' + ts FROM t")[0][0],
            Value::Timestamp(base + 1_800_000_000_000)
        );
        // Per-field signs: a leading sign belongs to its own field only
        // (`-1 day 2 hours` is -1 day + 2 hours, as in PostgreSQL).
        assert_eq!(
            rows_of(
                &e,
                "SELECT extract(epoch from interval '-1 day 2 hours') FROM t"
            )[0][0]
                .to_text(),
            Some("-79200.000000".to_string())
        );
        assert_eq!(
            rows_of(
                &e,
                "SELECT extract(epoch from interval '-1 day -2 hours') FROM t"
            )[0][0]
                .to_text(),
            Some("-93600.000000".to_string())
        );
        assert_eq!(
            rows_of(
                &e,
                "SELECT extract(epoch from interval '1 day -2 hours') FROM t"
            )[0][0]
                .to_text(),
            Some("79200.000000".to_string())
        );
        // Calendar units in `epoch` follow PostgreSQL's convention
        // (1 month = 30 days) via PgInterval::total_ns_pg.
        assert_eq!(
            rows_of(&e, "SELECT extract(epoch from interval '1 month') FROM t")[0][0].to_text(),
            Some("2592000.000000".to_string())
        );
    }

    #[test]
    fn qualified_operator_spelling_executes() {
        // pg_dump 18 catalog queries spell comparisons as
        // OPERATOR(pg_catalog.=) / OPERATOR(pg_catalog.~); the
        // generic-dialect parser cannot tokenise those, so the
        // pre-parse rewrite lowers them to the bare operators
        // (constraints4 F6 follow-up).
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG, s SYMBOL)")
            .expect("create");
        e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1, 'abc')")
            .expect("insert");
        assert_eq!(
            rows_of(&e, "SELECT x FROM t WHERE x OPERATOR(pg_catalog.=) 1")[0][0],
            Value::Long(1)
        );
        assert_eq!(
            rows_of(&e, "SELECT x FROM t WHERE s OPERATOR(pg_catalog.~) 'b'")[0][0],
            Value::Long(1)
        );
        // String literals mentioning OPERATOR( are untouched.
        assert_eq!(
            rows_of(&e, "SELECT 'OPERATOR(pg_catalog.=)' FROM t")[0][0].to_text(),
            Some("OPERATOR(pg_catalog.=)".to_string())
        );
    }

    #[test]
    fn pg_attribute_lists_system_columns() {
        // F10 (constraints4): PostgreSQL lists
        // ctid/xmin/cmin/xmax/cmax/tableoid at attnum -1..-6 on
        // ordinary tables (values verified on the PG 18.7 oracle).
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG PRIMARY KEY)")
            .expect("create");
        let rows = rows_of(
            &e,
            "SELECT a.attname, a.attnum FROM pg_attribute a \
             JOIN pg_class c ON a.attrelid = c.oid \
             WHERE c.relname = 't' ORDER BY a.attnum",
        );
        let got: Vec<(String, i64)> = rows
            .iter()
            .map(|r| {
                (
                    r[0].to_text().unwrap(),
                    match &r[1] {
                        Value::Long(n) => *n,
                        other => panic!("attnum: {other:?}"),
                    },
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                ("tableoid".to_string(), -6),
                ("cmax".to_string(), -5),
                ("xmax".to_string(), -4),
                ("cmin".to_string(), -3),
                ("xmin".to_string(), -2),
                ("ctid".to_string(), -1),
                ("ts".to_string(), 1),
                ("x".to_string(), 2),
            ]
        );
    }

    #[test]
    fn pg_get_indexdef_with_attnum_returns_column() {
        // F8 (constraints4): pg_get_indexdef(oid, attnum) returns
        // the indexed column, not the full CREATE INDEX text;
        // the 1-arg form keeps the full definition.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG)")
            .expect("create");
        // Reading pg_index once publishes the definitions.
        let oid = match &rows_of(&e, "SELECT indexrelid FROM pg_index LIMIT 1")[0][0] {
            Value::Long(n) => *n,
            other => panic!("indexrelid: {other:?}"),
        };
        assert_eq!(
            rows_of(&e, &format!("SELECT pg_get_indexdef({oid}, 1)"))[0][0].to_text(),
            Some("id".to_string())
        );
        let full = rows_of(&e, &format!("SELECT pg_get_indexdef({oid})"))[0][0]
            .to_text()
            .unwrap();
        assert!(full.contains("CREATE UNIQUE INDEX"), "{full}");
    }

    #[test]
    fn desc_index_indoption_and_pgjdbc_shape() {
        // pgjdbc getIndexInfo derives ASC_OR_DESC from
        // `indoption[ordinal-1] & 1`, COLUMN_NAME from
        // pg_get_indexdef(oid, attnum), and PAGES from relpages.
        // DESC indexes must read back exactly as in PostgreSQL.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, a LONG, b LONG, c LONG)")
            .expect("create");
        e.execute("CREATE INDEX idx_mixed ON t (a DESC, b ASC)")
            .expect("mixed desc index");
        e.execute("CREATE UNIQUE INDEX idx_c_desc ON t (c DESC)")
            .expect("unique desc index");
        // indoption text (int2vector): DESC = 3, ASC = 0, 0-based.
        let opt = |rel: &str| {
            rows_of(
                &e,
                &format!(
                    "SELECT i.indoption FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid WHERE ic.relname = '{rel}'"
                ),
            )[0][0]
                .to_text()
                .unwrap()
        };
        assert_eq!(opt("idx_mixed"), "3 0");
        assert_eq!(opt("idx_c_desc"), "3");
        // pgjdbc's derived-table shape, verbatim structure.
        let r = rows_of(
            &e,
            "SELECT tmp.INDEX_NAME, tmp.ORDINAL_POSITION, \
             CASE tmp.I_INDOPTION[tmp.ORDINAL_POSITION - 1] & 1::smallint \
               WHEN 1 THEN 'D' ELSE 'A' END \
             FROM (SELECT ci.relname AS INDEX_NAME, \
                    (information_schema._pg_expandarray(i.indkey)).n AS ORDINAL_POSITION, \
                    i.indoption AS I_INDOPTION \
                   FROM pg_catalog.pg_class ct \
                   JOIN pg_catalog.pg_index i ON ct.oid = i.indrelid \
                   JOIN pg_catalog.pg_class ci ON ci.oid = i.indexrelid \
                   WHERE ct.relname = 't') tmp \
             ORDER BY tmp.INDEX_NAME, tmp.ORDINAL_POSITION",
        );
        let got: Vec<(String, String, char)> = r
            .iter()
            .map(|row| {
                (
                    row[0].to_text().unwrap(),
                    row[1].to_text().unwrap(),
                    row[2].to_text().unwrap().chars().next().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                ("idx_c_desc".to_string(), "1".to_string(), 'D'),
                ("idx_mixed".to_string(), "1".to_string(), 'D'),
                ("idx_mixed".to_string(), "2".to_string(), 'A'),
            ],
            "ASC_OR_DESC rows: {r:?}"
        );
        // pg_get_indexdef(oid, attnum) returns the bare column;
        // the 1-arg form keeps DESC in the definition.
        let oid = match &rows_of(
            &e,
            "SELECT indexrelid FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid WHERE ic.relname = 'idx_mixed'",
        )[0][0]
        {
            Value::Long(n) => *n,
            other => panic!("indexrelid: {other:?}"),
        };
        assert_eq!(
            rows_of(&e, &format!("SELECT pg_get_indexdef({oid}, 1)"))[0][0].to_text(),
            Some("a".to_string())
        );
        assert_eq!(
            rows_of(&e, &format!("SELECT pg_get_indexdef({oid}, 2)"))[0][0].to_text(),
            Some("b".to_string())
        );
        let full = rows_of(&e, &format!("SELECT pg_get_indexdef({oid})"))[0][0]
            .to_text()
            .unwrap();
        assert!(full.contains("DESC"), "full def keeps DESC: {full}");
        // Index relpages is 1 (one btree page), as in PostgreSQL.
        assert_eq!(
            rows_of(
                &e,
                "SELECT relpages FROM pg_class WHERE relname = 'idx_c_desc'"
            )[0][0]
                .to_text(),
            Some("1".to_string())
        );
        // Bitwise operators exist for integer operands and refuse
        // text operands instead of silently coercing.
        assert_eq!(
            rows_of(&e, "SELECT 6 & 3, 6 | 3")[0][0].to_text(),
            Some("2".to_string())
        );
        assert_eq!(
            rows_of(&e, "SELECT 6 & 3, 6 | 3")[0][1].to_text(),
            Some("7".to_string())
        );
        assert!(e.execute("SELECT 'x' & 1").is_err());
    }

    #[test]
    fn catalog_key_vector_subscript_executes() {
        // F7 (constraints4): psql \d+ joins pg_attribute on
        // `a.attnum = c.conkey[1]` for named NOT NULL constraints;
        // the subscript must execute, not degrade to NULL.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, id LONG PRIMARY KEY, a LONG NOT NULL)")
            .expect("create");
        // Bare subscript in projection (PK conkey[1] = attnum of id).
        let bare = rows_of(
            &e,
            "SELECT conkey[1] FROM pg_constraint WHERE contype = 'p'",
        );
        assert_eq!(bare[0][0], Value::Long(2), "bare conkey[1]: {bare:?}");
        let rows = rows_of(
            &e,
            "SELECT c.conname, a.attname FROM pg_catalog.pg_constraint c \
             JOIN pg_catalog.pg_attribute a ON \
             (a.attrelid = c.conrelid AND a.attnum = c.conkey[1]) \
             WHERE c.contype = 'n' ORDER BY a.attname",
        );
        let got: Vec<String> = rows
            .iter()
            .map(|r| format!("{}:{}", r[0].to_text().unwrap(), r[1].to_text().unwrap()))
            .collect();
        assert_eq!(
            got,
            vec!["t_a_not_null:a".to_string(), "t_id_not_null:id".to_string()]
        );
        // psql \d+ form: conrelid compared against the fetched oid
        // cast through ::regclass (numeric input = the oid itself).
        let oid = match &rows_of(&e, "SELECT oid FROM pg_class WHERE relname = 't'")[0][0] {
            Value::Long(n) => *n,
            other => panic!("oid: {other:?}"),
        };
        let rows = rows_of(
            &e,
            &format!(
                "SELECT c.conname, a.attname FROM pg_catalog.pg_constraint c \
                 JOIN pg_catalog.pg_attribute a ON \
                 (a.attrelid = c.conrelid AND a.attnum = c.conkey[1]) \
                 WHERE c.contype = 'n' AND c.conrelid = '{oid}'::pg_catalog.regclass \
                 ORDER BY a.attnum"
            ),
        );
        assert_eq!(rows.len(), 2, "regclass-cast form: {rows:?}");
    }

    #[test]
    fn acldefault_returns_owner_acl() {
        // pg_dump selects acldefault('n', owner) for namespaces
        // (constraints4 F6); it must not be an unknown function.
        let e = crate::Engine::in_memory();
        let txt = rows_of(&e, "SELECT acldefault('n', 10)")[0][0]
            .to_text()
            .unwrap();
        assert!(txt.starts_with("{esuyo="), "{txt}");
        assert!(txt.ends_with("/esuyo}"), "{txt}");
    }

    #[test]
    fn acldefault_object_type_letters_match_oracle() {
        // measured on PostgreSQL 18.7 (acldefault_sql):
        // 'S' owner U, 's' owner rwU, 'f' PUBLIC X + owner X,
        // 'd' PUBLIC Tc + owner CTc.
        let e = crate::Engine::in_memory();
        let q = |t: char| {
            rows_of(&e, &format!("SELECT acldefault('{t}', 10)"))[0][0]
                .to_text()
                .unwrap()
        };
        assert_eq!(q('S'), "{esuyo=U/esuyo}");
        assert_eq!(q('s'), "{esuyo=rwU/esuyo}");
        assert_eq!(q('f'), "{=X/esuyo,esuyo=X/esuyo}");
        assert_eq!(q('d'), "{=Tc/esuyo,esuyo=CTc/esuyo}");
    }

    #[test]
    fn information_schema_numeric_typmod_decode() {
        // data_type is format_type(atttypid, NULL) — the
        // undecorated base name — and precision/scale decode from the
        // typmod (PG16 fixture _pg_numeric_precision/_scale; PG18.7
        // oracle: numeric(12,2) -> data_type 'numeric', 12, radix 10, 2).
        // Before the fix data_type rendered `numeric(786434)`.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (a NUMERIC(12,2), b VARCHAR(10), c NUMERIC)")
            .expect("create");
        let rows = rows_of(
            &e,
            "SELECT data_type, numeric_precision, numeric_precision_radix, \
             numeric_scale FROM information_schema.columns \
             WHERE table_name = 't' ORDER BY ordinal_position",
        );
        let cell = |r: usize, c: usize| rows[r][c].to_text();
        assert_eq!(rows.len(), 3, "{rows:?}");
        assert_eq!(cell(0, 0).as_deref(), Some("numeric"));
        assert_eq!(cell(0, 1).as_deref(), Some("12"));
        assert_eq!(cell(0, 2).as_deref(), Some("10"));
        assert_eq!(cell(0, 3).as_deref(), Some("2"));
        assert_eq!(cell(1, 0).as_deref(), Some("character varying"));
        assert_eq!(cell(1, 1), None);
        assert_eq!(cell(1, 2), None);
        assert_eq!(cell(1, 3), None);
        assert_eq!(cell(2, 0).as_deref(), Some("numeric"));
        assert_eq!(cell(2, 1), None, "unconstrained numeric precision");
        assert_eq!(cell(2, 2).as_deref(), Some("10"));
        assert_eq!(cell(2, 3), None, "unconstrained numeric scale");
    }

    #[test]
    fn expandarray_metadata_shapes_execute() {
        // F8 (constraints4): pgjdbc getPrimaryKeys/getIndexInfo
        // `_pg_expandarray` shapes must return real key attnums and
        // ordinals instead of degrading to NULL.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, id LONG PRIMARY KEY, v LONG)")
            .expect("create");
        // Same-select (expandarray).n /.x (getIndexInfo
        // ORDINAL_POSITION).
        let rows = rows_of(
            &e,
            "SELECT (information_schema._pg_expandarray(i.indkey)).n, \
             (information_schema._pg_expandarray(i.indkey)).x \
             FROM pg_index i",
        );
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0][0], Value::Long(1), "ordinality: {rows:?}");
        assert_eq!(rows[0][1], Value::Long(2), "attnum: {rows:?}");
        // Derived-table shape (getIndexInfo legacy): `(i.keys).x`
        // in the outer JOIN ON.
        let rows = rows_of(
            &e,
            "SELECT a.attname FROM pg_catalog.pg_class ct \
             JOIN pg_catalog.pg_attribute a ON (ct.oid = a.attrelid) \
             JOIN (SELECT i.indexrelid, i.indrelid, \
             information_schema._pg_expandarray(i.indkey) AS keys \
             FROM pg_catalog.pg_index i) i \
             ON (a.attnum = (i.keys).x AND a.attrelid = i.indrelid) \
             WHERE ct.relname = 't'",
        );
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0][0].to_text().as_deref(), Some("id"), "{rows:?}");
        // getPrimaryKeys wrapper: inner KEY_SEQ + KEYS items,
        // outer filter on `(result.KEYS).x`.
        let rows = rows_of(
            &e,
            "SELECT result.COLUMN_NAME, result.KEY_SEQ, result.PK_NAME FROM \
             (SELECT a.attname AS COLUMN_NAME, \
             (information_schema._pg_expandarray(i.indkey)).n AS KEY_SEQ, \
             information_schema._pg_expandarray(i.indkey) AS KEYS, \
             a.attnum AS A_ATTNUM, ci.relname AS PK_NAME \
             FROM pg_catalog.pg_class ct \
             JOIN pg_catalog.pg_attribute a ON (ct.oid = a.attrelid) \
             JOIN pg_catalog.pg_index i ON (a.attrelid = i.indrelid) \
             JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid) \
             WHERE i.indisprimary) result \
             WHERE result.A_ATTNUM = (result.KEYS).x",
        );
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0][0].to_text().as_deref(), Some("id"), "{rows:?}");
        assert_eq!(rows[0][1], Value::Long(1), "KEY_SEQ: {rows:?}");
        assert!(
            rows[0][2].to_text().unwrap().ends_with("_pkey"),
            "PK_NAME: {rows:?}"
        );
    }

    #[test]
    fn tableoid_substitution_keeps_column_name() {
        // `alias.tableoid` on a virtual catalog substitutes the
        // relation oid; the output column must still be named
        // `tableoid` (pg_dump looks it up by name and crashes on
        // a miss).
        let e = crate::Engine::in_memory();
        match e.execute("SELECT n.tableoid FROM pg_namespace n ORDER BY n.oid LIMIT 1") {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(
                    rs.column_names().first().map(String::as_str),
                    Some("tableoid")
                );
                // Real PG catalog oid (pg_dump keys objects by
                // (tableoid, oid)).
                assert_eq!(rs.rows()[0][0], Value::Long(2615));
            }
            other => panic!("{other:?}"),
        }
        // Bare `tableoid` from a single-relation catalog query
        // (pg_dump's types query selects it unqualified from
        // pg_type).
        match e.execute("SELECT tableoid FROM pg_type LIMIT 1") {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(
                    rs.column_names().first().map(String::as_str),
                    Some("tableoid")
                );
                assert_eq!(rs.rows()[0][0], Value::Long(1247));
            }
            other => panic!("{other:?}"),
        }
        // pg_dump's types-query shape: bare `tableoid` plus a
        // scalar subquery over a *different* catalog in the select
        // list. The outer relation (pg_type) still owns the bare
        // column; subquery relations must not block substitution.
        match e.execute("SELECT tableoid, (SELECT max(oid) FROM pg_class) FROM pg_type LIMIT 1") {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(
                    rs.column_names().first().map(String::as_str),
                    Some("tableoid")
                );
                assert_eq!(rs.rows()[0][0], Value::Long(1247));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn array_remove_drops_matching_elements() {
        // pg_dump strips check_option entries from reloptions via
        // nested array_remove calls (constraints4 F6).
        let e = crate::Engine::in_memory();
        let v = rows_of(&e, "SELECT array_remove(ARRAY['a','b','a'], 'a')")[0][0]
            .to_text()
            .unwrap();
        assert_eq!(v, "{b}");
        let v = rows_of(&e, "SELECT array_remove(NULL, 'a')")[0][0].clone();
        assert_eq!(v, Value::Null);
    }

    #[test]
    fn lock_table_is_accepted_noop() {
        // pg_dump locks tables (ACCESS SHARE) before COPY; the
        // statement must succeed as a no-op command.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
            .expect("create");
        match e.execute("LOCK TABLE public.t IN ACCESS SHARE MODE") {
            Ok(QueryResult::Command { tag, .. }) => assert_eq!(tag, "LOCK TABLE"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn interval_arithmetic_operand_rules() {
        // Intervals are real engine values now (PgInterval): TIMESTAMP ±
        // interval folds to nanoseconds in the planner where the other
        // operand is a plain timestamp, interval ± interval and bare
        // interval expressions evaluate as intervals, but mixing an
        // interval with a numeric operand must be an error — before the
        // planner fix, the syntactic rewrite folded the literal to a
        // LONG and `x + interval '1 day'` returned x + 86400000000000.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG, d DOUBLE)")
            .expect("create");
        e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1, 1.5)")
            .expect("insert");
        for sql in [
            "SELECT x + interval '1 day' FROM t",
            "SELECT interval '1 day' + x FROM t",
            "SELECT d + interval '1 day' FROM t",
            "SELECT x - interval '1 day' FROM t",
            "SELECT interval '1 day' - ts FROM t",
        ] {
            assert!(e.execute(sql).is_err(), "must error: {sql}");
        }
        // Positive controls still work.
        let base = match &rows_of(&e, "SELECT ts FROM t")[0][0] {
            Value::Timestamp(ns) => *ns,
            other => panic!("base ts: {other:?}"),
        };
        assert_eq!(
            rows_of(&e, "SELECT ts + interval '1 day' FROM t")[0][0],
            Value::Timestamp(base + 86_400_000_000_000)
        );
        assert_eq!(
            rows_of(&e, "SELECT interval '1 day' + ts FROM t")[0][0],
            Value::Timestamp(base + 86_400_000_000_000)
        );
        // Interval ± interval, bare intervals and unary minus evaluate
        // field-wise as PgInterval values (PostgreSQL semantics).
        use crate::sql::tz::PgInterval;
        let hour_ns = 3_600_000_000_000i64;
        assert_eq!(
            rows_of(&e, "SELECT interval '1 day' + interval '1 hour' FROM t")[0][0],
            Value::Interval(PgInterval {
                months: 0,
                days: 1,
                ns: hour_ns,
            })
        );
        assert_eq!(
            rows_of(&e, "SELECT interval '1 day' - interval '1 hour' FROM t")[0][0],
            Value::Interval(PgInterval {
                months: 0,
                days: 1,
                ns: -hour_ns,
            })
        );
        assert_eq!(
            rows_of(&e, "SELECT interval '1 day' FROM t")[0][0],
            Value::Interval(PgInterval {
                months: 0,
                days: 1,
                ns: 0,
            })
        );
        assert_eq!(
            rows_of(&e, "SELECT -interval '1 day' FROM t")[0][0],
            Value::Interval(PgInterval {
                months: 0,
                days: -1,
                ns: 0,
            })
        );
    }

    #[test]
    fn values_union_operand_and_standalone() {
        // psql `\d <table>` ends its describe query with
        // `UNION ALL VALUES ('<oid>'::pg_catalog.regclass)`.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
            .expect("create");
        assert_eq!(
            rows_of(&e, "SELECT 1 AS x UNION ALL VALUES (2), (3)"),
            vec![
                vec![Value::Long(1)],
                vec![Value::Long(2)],
                vec![Value::Long(3)]
            ]
        );
        assert_eq!(rows_of(&e, "VALUES (1), (2)").len(), 2);
        // Edge: arity mismatch between arms is an error, not truncation.
        assert!(e.execute("SELECT 1 AS x UNION ALL VALUES (2, 3)").is_err());
    }

    #[test]
    fn insert_returning_star_and_columns() {
        // pgjdbc `Statement.getGeneratedKeys` appends `RETURNING *`;
        // explicit RETURNING lists must round-trip the stored rows.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, x LONG)")
            .expect("create");
        match e.execute(
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 7), \
             ('2026-12-11 10:01:00', 'MSFT', 8) RETURNING *",
        ) {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(
                    rs.column_names(),
                    &["ts".to_string(), "sym".to_string(), "x".to_string()]
                );
                assert_eq!(rs.row_count(), 2);
                assert_eq!(rs.rows()[0][2], Value::Long(7));
                assert_eq!(rs.rows()[1][2], Value::Long(8));
                assert_eq!(rs.rows()[0][1], Value::Text("AAPL".to_string()));
                assert_eq!(rs.rows()[1][1], Value::Text("MSFT".to_string()));
                assert!(matches!(rs.rows()[0][0], Value::Timestamp(_)));
            }
            other => panic!("RETURNING *: {other:?}"),
        }
        match e.execute(
            "INSERT INTO t (ts, x) VALUES ('2026-12-11 10:02:00', 9) RETURNING x, sym AS s",
        ) {
            Ok(QueryResult::Rows(rs)) => {
                assert_eq!(rs.column_names(), &["x".to_string(), "s".to_string()]);
                assert_eq!(rs.rows()[0], vec![Value::Long(9), Value::Null]);
            }
            other => panic!("RETURNING list: {other:?}"),
        }
        // Edge: unknown RETURNING columns are rejected at plan time.
        assert!(e
            .execute("INSERT INTO t VALUES ('2026-12-11 10:02:00', 'IBM', 1) RETURNING nosuch")
            .is_err());
    }

    #[test]
    fn metadata_expandarray_and_subscript_degrade() {
        // pgjdbc getPrimaryKeys/getIndexInfo/getImportedKeys shapes over
        // the empty virtual pg_index/pg_constraint stubs.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
            .expect("create");
        e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
            .expect("insert");
        for sql in [
            "SELECT (information_schema._pg_expandarray(i.indkey)).n FROM pg_index i",
            "SELECT (information_schema._pg_expandarray(i.indkey)).x FROM pg_index i",
            "SELECT con.confkey[1] FROM pg_constraint con",
            "SELECT i.indoption[i.indnatts - 1] & 1::smallint FROM pg_index i",
            "SELECT con.conkey[pos.n] FROM pg_constraint con, generate_series(1, 2) pos(n)",
        ] {
            match e.execute(sql) {
                Ok(QueryResult::Rows(rs)) => {
                    assert_eq!(rs.row_count(), 0, "{sql}");
                }
                other => panic!("{sql}: {other:?}"),
            }
        }
        // The NULL degradations above are for metadata statements only.
        // An ordinary user query must keep the Unsupported error it had
        // before those rewrites existed: subscripts and `.x`/`.n` field
        // accesses on non-literals, and `_pg_expandarray`, all error.
        for sql in [
            "SELECT x[1] FROM t",
            "SELECT ('{10,20,30}'::long[])[2] FROM t",
            "SELECT (x).x FROM (SELECT 1 AS x) t",
            "SELECT (information_schema._pg_expandarray(x)).n FROM t",
        ] {
            assert!(e.execute(sql).is_err(), "ordinary query must error: {sql}");
        }
        // Literal array-text subscripts still resolve (1-based) in a
        // catalog-only statement.
        assert_eq!(
            rows_of(
                &e,
                "SELECT ('{10,20,30}'::long[])[2] FROM pg_get_keywords() LIMIT 1"
            )[0][0],
            Value::Long(20)
        );
        // Edge: out-of-range literal subscript is NULL, like PostgreSQL.
        assert_eq!(
            rows_of(
                &e,
                "SELECT ('{10,20,30}'::long[])[9] FROM pg_get_keywords() LIMIT 1"
            )[0][0],
            Value::Null
        );
    }

    #[test]
    fn keywords_and_extensions_tvf_stubs() {
        // pgjdbc getSQLKeywords: string_agg over pg_get_keywords()
        // minus the standard keywords via `<> ALL`. psql `\dx` lists
        // pg_available_extensions() with positional alias columns.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
            .expect("create");
        match rows_of(&e, "SELECT string_agg(word, ',') FROM pg_get_keywords()")[0][0].clone() {
            Value::Text(s) => {
                assert!(s.contains("analyse"), "keywords: {s}");
                assert!(s.contains("returning"), "keywords: {s}");
            }
            other => panic!("string_agg keywords: {other:?}"),
        }
        let kept = rows_of(
            &e,
            "SELECT word FROM pg_get_keywords() WHERE word <> ALL ('{analyse}'::text[])",
        );
        assert!(!kept.is_empty(), "some keywords must survive the filter");
        assert!(kept.iter().all(|r| r[0] != Value::Text("analyse".into())));
        // Edge: filtering every stub word leaves zero rows (the
        // string_agg-over-empty NULL is the client's problem, as in PG).
        let none_left = rows_of(
            &e,
            "SELECT word FROM pg_get_keywords() WHERE word <> ALL \
             ('{analyse,concurrently,returning,freeze,ilike,verbose,checkpoint,listen,\
              notify,unlisten,reindex,reset,discard,cluster,comment,vacuum,begin,do,TRUE,FALSE}'::text[])",
        );
        assert_eq!(none_left.len(), 0);
        match e.execute(
            "SELECT ae.name, ae.default_version, ae.comment \
             FROM pg_available_extensions() ae(name, default_version, comment)",
        ) {
            Ok(QueryResult::Rows(rs)) => assert_eq!(rs.row_count(), 0),
            other => panic!("pg_available_extensions: {other:?}"),
        }
    }

    #[test]
    fn array_length_scalar() {
        // psql 17+ `\l`/`\dp` test `array_length(acl, 1) = 0`.
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE t (ts TIMESTAMP, x LONG)")
            .expect("create");
        e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
            .expect("insert");
        assert_eq!(
            rows_of(&e, "SELECT array_length('{1,2,3}', 1) FROM t")[0][0],
            Value::Long(3)
        );
        // Edge: dimensions other than 1 (and NULL arrays) are NULL.
        assert_eq!(
            rows_of(&e, "SELECT array_length('{1,2,3}', 2) FROM t")[0][0],
            Value::Null
        );
        assert_eq!(
            rows_of(&e, "SELECT array_length(NULL, 1) FROM t")[0][0],
            Value::Null
        );
    }

    /// The AST-reuse inference entry point (pgwire Parse
    /// path) must agree with the sql-text version and with
    /// `prepare()`, including INSERT/UPDATE target tables (which the
    /// named-tables gather must include) and the exclusion of
    /// unreferenced and virtual catalog tables. N=10 cases.
    #[test]
    #[allow(clippy::type_complexity)]
    fn inferred_types_parsed_matches_sql_version() {
        let e = crate::Engine::in_memory();
        e.execute("CREATE TABLE pt (ts TIMESTAMP, sym SYMBOL, qty LONG)")
            .expect("create pt");
        e.execute("CREATE TABLE other (ts DOUBLE, qty LONG)")
            .expect("create other");
        let cases: Vec<(&str, &[Option<u32>], Option<(usize, Vec<Option<u32>>)>)> = vec![
            (
                "SELECT qty FROM pt WHERE ts = $1 AND sym = $2",
                &[None, None],
                Some((2, vec![Some(1114), Some(25)])),
            ),
            // Unreferenced table `other` has a conflicting `ts` type;
            // it must not participate (named gather).
            (
                "SELECT qty FROM pt WHERE ts = $1",
                &[None],
                Some((1, vec![Some(1114)])),
            ),
            // Ambiguous unqualified column across both FROM tables.
            (
                "SELECT pt.qty FROM pt JOIN other ON pt.ts = other.ts WHERE ts = $1",
                &[None],
                Some((1, vec![None])),
            ),
            ("SELECT $1::bigint + 1", &[None], Some((1, vec![Some(20)]))),
            ("SELECT $1", &[None], Some((1, vec![None]))),
            (
                "INSERT INTO pt VALUES ($1, $2, $3)",
                &[None, None, None],
                Some((3, vec![Some(1114), Some(25), Some(20)])),
            ),
            (
                "UPDATE pt SET qty = $1 WHERE ts = $2",
                &[None, None],
                Some((2, vec![Some(20), Some(1114)])),
            ),
            // Unknown table: parses, infers nothing.
            (
                "SELECT x FROM nosuch WHERE ts = $1",
                &[None],
                Some((1, vec![None])),
            ),
            // Virtual catalog tables stay excluded from inference.
            (
                "SELECT relname FROM pg_class WHERE relname = $1",
                &[None],
                Some((1, vec![None])),
            ),
            // Explicit client hint wins, other slot still inferred.
            (
                "SELECT qty FROM pt WHERE ts = $1 AND sym = $2",
                &[Some(1184), None],
                Some((2, vec![Some(1184), Some(25)])),
            ),
        ];
        assert_eq!(cases.len(), 10, "N cases examined");
        for (sql, hints, want) in &cases {
            let by_sql = e.inferred_param_count_types(sql, hints);
            assert_eq!(&by_sql, want, "sql-text inference: {sql}");
            let (stmt, _) = e.parse_one(sql).expect("parse");
            let by_ast = e.inferred_param_count_types_parsed(&stmt, hints);
            assert_eq!(&by_ast, want, "parsed inference: {sql}");
        }
    }
}
