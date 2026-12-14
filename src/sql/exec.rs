//! Execution of planned statements.
//!
//! `SELECT` runs over one table (or a `FROM`-less single row) in
//! 256Ki-row chunk tasks distributed with `rayon`. Partitions are pruned by the
//! designated timestamp column's top-level conjuncts, and only referenced
//! columns are opened (column pruning). Tasks are tagged by
//! (partition, chunk) order and their results collected in that order, so
//! merges are deterministic regardless of scheduling.
//!
//! Row queries materialize per-row entries (projected values plus
//! `ORDER BY` keys). Aggregate queries accumulate per-chunk partial
//! aggregates (avg as sum+count, first/last in storage order) and merge
//! them. Most aggregate queries run a typed kernel path: `WHERE` becomes
//! a tri-state mask ([`eval_tri`]), grouping is reduced to dense group
//! ids (dense dictionary-index mapping for symbol keys, one FxHash
//! lookup per row otherwise), and each aggregate definition reduces over
//! typed column views with no per-row `Value` allocation. Queries the
//! typed path cannot represent (distinct aggregates, text min/max,
//! exotic multi-key grouping) fall back to the generic per-row
//! accumulator path, which shares the same merge/finalize pipeline.

use std::collections::hash_map::Entry as MapEntry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;

use rayon::prelude::*;

use crate::decimal::{Decimal, FixedCoeff};
use crate::error::{Error, Result};
use crate::types::{
    checked_int, checked_long, checked_short, ColumnData, ColumnDef, ColumnDefault, ColumnSlice,
    ColumnType, Date, FLOAT_NULL, INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL, REAL_NULL,
    SHORT_NULL, SYMBOL_NULL, TIMESTAMP_NULL,
};

use super::cancel::{check_token, CancelToken};
use super::catalog::{PartitionSource, SymSnapshot, TableHandle};
use super::expr::{
    bool_col, compare_values, eval_expr, eval_group_expr, eval_tri, f64_col, i64_col, sub_slice,
    AggFunc, BinaryOp, BoolCol, ChunkCol, ChunkView, Expr, F64Col, I64Col, ScalarRef, UnaryOp,
    Vector,
};
use super::plan::{
    AggregateDef, AlterPlan, CombinedColumn, FrameBound, InsertPlan, InsertSource, JoinType,
    LogicalPlan, OrderItem, ProjectionItem, QueryPlan, SamplePlan, SelectPlan, SourcePlan,
    UnionPlan, WindowDef, WindowFunc,
};
use super::sequences::SequenceAllocator;
use super::ts_syntax::FillSpec;
use super::value::{
    date_of_timestamp_ns, day_start_ns, decimal_to_i64_round, float_to_i64_round, format_float,
    format_timestamp_ns, parse_timestamp_ns, ExecStats, QueryResult, ResultColumn, ResultSet,
    SqlType, Value,
};

/// Rows per parallel chunk task.
const CHUNK_ROWS: usize = 262_144;

/// `ESUYO_EXEC_PROFILE=1` phase timers for the window/materialise
/// paths (Phase 7d item 5). Checked once per query phase, never
/// per row, so the fields cost nothing on the hot path when off.
fn exec_profile_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("ESUYO_EXEC_PROFILE").is_some())
}

/// Stable sort with cooperative cancellation.
///
/// With no token this is exactly `slice.sort_by(cmp)` (the default
/// library path pays nothing). With a token it runs a bottom-up
/// merge sort, checking the token every chunk of merged output
/// (`CHUNK_ROWS`-bounded counters, never per comparison), so a
/// cancel requested mid-sort frees the thread within one chunk
/// instead of after an uninterruptible O(n log n) library sort.
/// Stability matches `sort_by`, so results are identical either way.
fn merge_sort_cancellable<T: Copy>(
    slice: &mut [T],
    cmp: impl Fn(&T, &T) -> std::cmp::Ordering,
    cancel: Option<&CancelToken>,
) -> Result<()> {
    let Some(token) = cancel else {
        slice.sort_by(|a, b| cmp(a, b));
        return Ok(());
    };
    token.check()?;
    let n = slice.len();
    if n < 2 {
        return Ok(());
    }
    let mut src: Vec<T> = slice.to_vec();
    let mut dst: Vec<T> = src.clone();
    let mut width = 1usize;
    while width < n {
        let mut lo = 0usize;
        while lo < n {
            let mid = (lo + width).min(n);
            let hi = (lo + 2 * width).min(n);
            let mut i = lo;
            let mut j = mid;
            let mut k = lo;
            while k < hi {
                if k & (CHUNK_ROWS - 1) == 0 {
                    token.check()?;
                }
                if j >= hi || (i < mid && cmp(&src[i], &src[j]) != std::cmp::Ordering::Greater) {
                    dst[k] = src[i];
                    i += 1;
                } else {
                    dst[k] = src[j];
                    j += 1;
                }
                k += 1;
            }
            lo += 2 * width;
        }
        std::mem::swap(&mut src, &mut dst);
        width *= 2;
    }
    slice.copy_from_slice(&src);
    Ok(())
}

// ---------------------------------------------------------------------------
// Small shared helpers
// ---------------------------------------------------------------------------

/// Evaluate `expr` over `chunk` and return the per-row keep mask for a
/// `WHERE` clause (only `true` keeps the row; `false`/`NULL` drop it).
/// Uses the typed tri-state evaluator so comparisons over column slices
/// never build per-row values.
fn where_mask(expr: Option<&Expr>, chunk: &ChunkView<'_>) -> Result<Vec<bool>> {
    let mut mask = match expr {
        None => vec![true; chunk.len],
        Some(expr) => eval_tri(expr, chunk)?.into_iter().map(|t| t == 1).collect(),
    };
    // Tombstones AND into every mask (§10.2 generic path): a deleted
    // row is invisible even when the WHERE clause keeps it. No state
    // (`deleted == None`) or no bits in this chunk ⇒ unchanged.
    if chunk.any_deleted() {
        for (i, keep) in mask.iter_mut().enumerate() {
            if *keep && chunk.deleted_at(i) {
                *keep = false;
            }
        }
    }
    Ok(mask)
}

/// Fused single-comparison `WHERE` predicate over a borrowed column
/// slice: the comparison is evaluated inline inside the aggregate
/// kernel loop, so filtered aggregates stream both columns in one
/// pass without materializing (and re-reading) a tri-state mask.
/// NULL operands never keep the row (three-valued semantics).
#[derive(Clone, Copy)]
enum FusedPred<'a> {
    CmpF64(&'a [f64], Option<f64>, BinaryOp),
    CmpI64(&'a [i64], Option<i64>, BinaryOp),
    CmpBool(&'a [u8], Option<bool>, BinaryOp),
    SymCmp(&'a [u32], SymConst, bool),
}

#[derive(Clone, Copy)]
enum SymConst {
    NullConst,
    Known(u32),
    Unknown,
}

impl FusedPred<'_> {
    #[inline]
    fn test(&self, i: usize) -> bool {
        match self {
            FusedPred::CmpF64(s, c, op) => match (s.get(i), c) {
                (Some(&v), Some(c)) if !v.is_nan() => match op {
                    BinaryOp::Eq => v == *c,
                    BinaryOp::NotEq => v != *c,
                    BinaryOp::Lt => v < *c,
                    BinaryOp::LtEq => v <= *c,
                    BinaryOp::Gt => v > *c,
                    BinaryOp::GtEq => v >= *c,
                    _ => false,
                },
                _ => false,
            },
            FusedPred::CmpI64(s, c, op) => match (s.get(i), c) {
                (Some(&v), Some(c)) if v != LONG_NULL => match op {
                    BinaryOp::Eq => v == *c,
                    BinaryOp::NotEq => v != *c,
                    BinaryOp::Lt => v < *c,
                    BinaryOp::LtEq => v <= *c,
                    BinaryOp::Gt => v > *c,
                    BinaryOp::GtEq => v >= *c,
                    _ => false,
                },
                _ => false,
            },
            FusedPred::CmpBool(s, c, op) => match (s.get(i), c) {
                (Some(&v), Some(c)) => {
                    let v = v != 0;
                    match op {
                        BinaryOp::Eq => v == *c,
                        BinaryOp::NotEq => v != *c,
                        BinaryOp::Lt => !v && *c,
                        BinaryOp::LtEq => v <= *c,
                        BinaryOp::Gt => v && !*c,
                        BinaryOp::GtEq => v >= *c,
                        _ => false,
                    }
                }
                _ => false,
            },
            FusedPred::SymCmp(s, kind, negated) => match s.get(i) {
                Some(&idx) if idx != SYMBOL_NULL => match kind {
                    SymConst::NullConst => false,
                    SymConst::Known(r) => (idx == *r) != *negated,
                    SymConst::Unknown => *negated,
                },
                _ => false,
            },
        }
    }
}

/// Row filter for the typed aggregate kernels: either unfiltered,
/// a materialized tri-state mask, or a fused single-comparison
/// predicate evaluated inline in the kernel loop.
enum MaskPred<'a> {
    All,
    Tri(Vec<i8>),
    Pred(FusedPred<'a>),
}

impl MaskPred<'_> {
    #[inline]
    fn test(&self, i: usize) -> bool {
        match self {
            MaskPred::All => true,
            MaskPred::Tri(m) => m.get(i).copied().unwrap_or(0) == 1,
            MaskPred::Pred(p) => p.test(i),
        }
    }

    #[inline]
    fn is_all(&self) -> bool {
        matches!(self, MaskPred::All)
    }
}

#[inline]
fn kept(mask: &MaskPred<'_>, i: usize) -> bool {
    mask.test(i)
}

fn rev_cmp_local(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        BinaryOp::LtEq => BinaryOp::GtEq,
        other => other,
    }
}

/// Build a fused predicate for `col <op> const` (either orientation)
/// over a borrowed slice column, when the shape matches. Anything
/// else returns `Ok(None)` and the caller materializes a tri mask.
fn fused_cmp_pred<'a>(
    op: BinaryOp,
    left: &Expr,
    right: &Expr,
    chunk: &ChunkView<'a>,
) -> Result<Option<FusedPred<'a>>> {
    if !matches!(
        op,
        BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq
    ) {
        return Ok(None);
    }
    let lv = eval_expr(left, chunk)?;
    let rv = eval_expr(right, chunk)?;
    let (col_vec, const_val, eff_op): (&Vector<'a>, &Value, BinaryOp) = match (&lv, &rv) {
        (_, Vector::Const(cv)) => (&lv, cv, op),
        (Vector::Const(cv), _) => (&rv, cv, rev_cmp_local(op)),
        _ => return Ok(None),
    };
    Ok(match col_vec {
        Vector::FloatSlice(s) => {
            super::expr::const_f64_of(const_val).map(|c| FusedPred::CmpF64(s, c, eff_op))
        }
        Vector::LongSlice(s) | Vector::TimestampSlice(s) => {
            super::expr::const_i64_of(const_val).map(|c| FusedPred::CmpI64(s, c, eff_op))
        }
        Vector::BoolSlice(s) => {
            let c = match const_val {
                Value::Bool(b) => Some(Some(*b)),
                Value::Null => Some(None),
                _ => None,
            };
            c.map(|inner| FusedPred::CmpBool(s, inner, eff_op))
        }
        Vector::SymbolSlice(s) if matches!(eff_op, BinaryOp::Eq | BinaryOp::NotEq) => {
            let kind = match const_val {
                Value::Null => SymConst::NullConst,
                Value::Text(t) => match chunk.dict.resolve(t) {
                    Some(idx) => SymConst::Known(idx),
                    None => SymConst::Unknown,
                },
                _ => return Ok(None),
            };
            Some(FusedPred::SymCmp(s, kind, eff_op == BinaryOp::NotEq))
        }
        _ => None,
    })
}

/// Row filter for one chunk's `WHERE` clause: fused predicate for a
/// single comparison, materialized tri-state mask otherwise.
fn where_mask_pred<'a>(expr: Option<&Expr>, chunk: &ChunkView<'a>) -> Result<MaskPred<'a>> {
    // Tombstones in this chunk force a materialized tri mask with
    // deleted rows zeroed (§10.2): never `All` (the unfiltered slice
    // kernels would count deleted rows) and never a fused `Pred`
    // (it cannot see the bitmap). Kernels gated on `mask.is_all()`
    // then decline their slice shortcuts automatically, and
    // `kern_count_star` loops the mask instead of taking `len`.
    if chunk.any_deleted() {
        let mut tri = match expr {
            None => vec![1i8; chunk.len],
            Some(expr) => eval_tri(expr, chunk)?,
        };
        for (i, t) in tri.iter_mut().enumerate() {
            if chunk.deleted_at(i) {
                *t = 0;
            }
        }
        return Ok(MaskPred::Tri(tri));
    }
    let Some(expr) = expr else {
        return Ok(MaskPred::All);
    };
    if let Expr::Binary {
        op, left, right, ..
    } = expr
    {
        if let Some(pred) = fused_cmp_pred(*op, left, right, chunk)? {
            return Ok(MaskPred::Pred(pred));
        }
    }
    Ok(MaskPred::Tri(eval_tri(expr, chunk)?))
}

/// Build a [`ChunkView`] for `range` of `source`, opening only the
/// referenced columns.
fn make_chunk<'a>(
    plan: &'a SelectPlan,
    source: &PartitionSource<'a>,
    range: std::ops::Range<usize>,
    dict: &'a SymSnapshot,
    now_ns: i64,
) -> Result<ChunkView<'a>> {
    let mut slices: Vec<Option<ChunkCol<'_>>> = (0..plan.schema.len()).map(|_| None).collect();
    for &idx in &plan.referenced_columns {
        let slice = source.column_slice(&plan.schema, idx)?;
        slices[idx] = Some(ChunkCol::Storage(sub_slice(slice, range.clone())));
    }
    Ok(ChunkView {
        slices,
        len: range.end.saturating_sub(range.start),
        deleted: source.deleted_state().cloned(),
        base_row: range.start,
        dict,
        now_ns,
    })
}

// ---------------------------------------------------------------------------
// DDL / INSERT execution
// ---------------------------------------------------------------------------

/// Execute a planned statement that is not a `SELECT`.
pub fn execute_plan<'a>(
    engine: &crate::Engine,
    plan: &'a LogicalPlan,
    dict: &'a Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<QueryResult> {
    // Cancellation point for CREATE/DROP/SEAL/INSERT: checked before
    // any logging or apply below, so a cancelled write applies
    // nothing. Once a write is logged/proposed (see
    // `append_partitioned`) it is past the point of cancellation.
    stats.check_cancel()?;
    // Replication: replica/fenced nodes reject writes outright (25006 at
    // the PG layer); leader/standalone-with-WAL nodes log before apply.
    if let Some(state) = engine.replication() {
        let is_write = matches!(
            plan,
            LogicalPlan::Create { .. }
                | LogicalPlan::Drop { .. }
                | LogicalPlan::Insert(_)
                | LogicalPlan::Delete { .. }
                | LogicalPlan::Seal { .. }
                | LogicalPlan::Alter(_)
                | LogicalPlan::RenameTable { .. }
        );
        // Raft mode: the mirrored role can lag a just-completed
        // election; the Raft propose path itself returns 25006
        // (NotLeader, naming the leader) when this node is not the
        // leader, so skip the manual role pre-check there.
        #[cfg(feature = "server")]
        let raft_active = engine.raft_runtime().is_some();
        #[cfg(not(feature = "server"))]
        let raft_active = false;
        if is_write && !raft_active && !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
    }
    match plan {
        LogicalPlan::Create {
            name,
            schema,
            if_not_exists,
            or_replace,
            cluster_by,
        } => {
            // Raft cannot allocate serial values safely (review issue 1).
            reject_serial_in_raft(engine, schema)?;
            if repl_wal_ready(engine)? {
                repl_create(
                    engine,
                    name,
                    schema,
                    *if_not_exists,
                    *or_replace,
                    cluster_by.as_deref(),
                    stats.cancel_token(),
                )
            } else {
                execute_create(
                    engine,
                    name,
                    schema,
                    *if_not_exists,
                    *or_replace,
                    cluster_by.as_deref(),
                )
            }
        }
        LogicalPlan::Seal { table, date } => {
            if repl_wal_ready(engine)? {
                repl_seal(engine, table, *date, stats.cancel_token())
            } else {
                execute_seal(engine, table, *date)
            }
        }
        LogicalPlan::Drop { names, if_exists } => {
            if repl_wal_ready(engine)? {
                repl_drop(engine, names, *if_exists, stats.cancel_token())
            } else {
                execute_drop(engine, names, *if_exists)
            }
        }
        LogicalPlan::Insert(insert) => execute_insert(engine, insert, dict, now_ns, stats),
        // DELETE execution (task 5, design §§5-6): standalone only —
        // replicated modes return a clear Unsupported (tasks 6-7),
        // in-memory tables likewise (task 11). Never a silent no-op.
        LogicalPlan::Delete {
            table,
            where_expr,
            referenced_cols,
        } => execute_delete(
            engine,
            table,
            where_expr.as_ref(),
            referenced_cols,
            dict,
            now_ns,
            stats,
        ),
        // ALTER execution (task B5): leader pre-builds unlocked
        // (INSERTs keep flowing), then the kind-14/15/16 marker
        // (WAL / Raft entry / standalone `.tx` journal) commits and
        // apply publishes. See `execute_alter` below.
        LogicalPlan::Alter(plan) => execute_alter(engine, plan, stats.cancel_token()),
        LogicalPlan::RenameTable { old, new } => {
            execute_rename(engine, old, new, stats.cancel_token())
        }
        LogicalPlan::Select(_) => Err(Error::Unsupported(
            "SELECT is dispatched by the engine entry point".into(),
        )),
    }
}

/// Whether this engine logs writes to a WAL (repl configured + WAL open).
fn repl_wal_ready(engine: &crate::Engine) -> Result<bool> {
    match engine.replication() {
        Some(state) => {
            engine.init_replication()?;
            Ok(state.wal().is_some())
        }
        None => Ok(false),
    }
}

/// Raft mode cannot allocate serial values safely: `SeqAlloc` is not a
/// proposed Raft command, so after a leader change the new leader would
/// count from its own state and hand out ids already handed out by the old
/// leader. Rather than risk duplicates we refuse serial columns in Raft
/// mode with [`Error::Unsupported`] (SQLSTATE `0A000`) — both when creating
/// them and when ingesting into a table that already carries one (e.g. a
/// table created before this node joined the cluster).
pub(crate) fn reject_serial_in_raft(engine: &crate::Engine, schema: &[ColumnDef]) -> Result<()> {
    if engine.replication().is_some_and(|s| s.is_raft_mode())
        && schema
            .iter()
            .any(|c| matches!(c.default, Some(ColumnDefault::NextVal(_))))
    {
        return Err(Error::Unsupported(
            "serial columns are not supported in Raft mode; use standalone or manual replication"
                .into(),
        ));
    }
    Ok(())
}

/// Acquire `repl_write_lock` cancellably: wait for the lock in 1 ms
/// slices, checking the token between slices, plus a final check
/// after acquisition: a statement cancelled while queued on the lock
/// must error before anything is logged. A timed lock wakes as soon
/// as the holder releases; sleeping between `try_lock` polls instead
/// quantised every contended wakeup to 1 ms (4-connection INSERT
/// fell from ~99k to ~73k rows/s).
fn lock_repl_write_cancellable<'a>(
    engine: &'a crate::Engine,
    cancel: Option<&CancelToken>,
) -> Result<parking_lot::MutexGuard<'a, ()>> {
    loop {
        let slice = std::time::Duration::from_millis(1);
        if let Some(guard) = engine.repl_write_lock().try_lock_for(slice) {
            check_token(cancel)?;
            return Ok(guard);
        }
        check_token(cancel)?;
    }
}

fn repl_create(
    engine: &crate::Engine,
    name: &str,
    schema: &[crate::types::ColumnDef],
    if_not_exists: bool,
    or_replace: bool,
    cluster_by: Option<&str>,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        // Raft path: serialize plan->propose->ack on the write gate
        // (NOT repl_write_lock, which the state-machine apply task
        // needs; holding it across the async propose would deadlock).
        // The pipeline barrier additionally drains pipelined appends
        // (which do not take the write gate) and clears their
        // positional counters before the DDL proposes.
        let _gate = rt.lock_write_gate();
        let _barrier = rt.pipeline_barrier_begin(&state)?;
        rt.wait_applied_through_log(&state)?;
        let mut entries: Vec<crate::repl::RecordKind> = Vec::new();
        if engine.table_exists(name) {
            if or_replace {
                let handle = engine.lookup_table(name)?;
                let tname = handle.name().to_string();
                entries.push(crate::repl::RecordKind::DropTable { name: tname });
            } else if if_not_exists {
                return Ok(QueryResult::Command {
                    tag: "CREATE TABLE".to_string(),
                    rows_affected: 0,
                });
            } else {
                return Err(Error::TableExists(name.to_string()));
            }
        }
        entries.push(crate::repl::RecordKind::CreateTable {
            name: name.to_string(),
            schema: schema.to_vec(),
            cluster_by: cluster_by.map(str::to_string),
        });
        check_token(cancel)?;
        rt.propose_blocking(entries)?;
        return Ok(QueryResult::Command {
            tag: "CREATE TABLE".to_string(),
            rows_affected: 0,
        });
    }
    if !state.is_write_allowed() {
        return Err(state.read_only_error());
    }
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    // One statement = one log record: OR REPLACE is Drop+Create in a
    // single Batch frame so a crash cannot leave the table dropped
    // without its replacement (or vice versa).
    let mut entries: Vec<crate::repl::RecordKind> = Vec::new();
    if engine.table_exists(name) {
        if or_replace {
            let handle = engine.lookup_table(name)?;
            let tname = handle.name().to_string();
            entries.push(crate::repl::RecordKind::DropTable { name: tname });
        } else if if_not_exists {
            return Ok(QueryResult::Command {
                tag: "CREATE TABLE".to_string(),
                rows_affected: 0,
            });
        } else {
            return Err(Error::TableExists(name.to_string()));
        }
    }
    // Canonical (catalog) name: the planner already lowercases unquoted
    // names; apply resolves case-insensitively either way.
    entries.push(crate::repl::RecordKind::CreateTable {
        name: name.to_string(),
        schema: schema.to_vec(),
        cluster_by: cluster_by.map(str::to_string),
    });
    let rec = engine.log_and_apply_batch_locked(entries)?;
    engine.wait_ack_mode(rec.seq)?;
    Ok(QueryResult::Command {
        tag: "CREATE TABLE".to_string(),
        rows_affected: 0,
    })
}

/// Seal dates for a `SEAL TABLE` statement: the given date, or every
/// partition date that holds rows, ascending. The empty epoch
/// partition materialised at CREATE is deliberately left out of the
/// unqualified form: it has no rows to seal and must not inflate the
/// partition count reported to users. An explicit `FOR DATE` still
/// targets exactly the requested partition.
fn seal_dates(
    engine: &crate::Engine,
    table: &str,
    date: Option<crate::types::Date>,
) -> Result<Vec<crate::types::Date>> {
    match date {
        Some(d) => Ok(vec![d]),
        None => Ok(engine.lookup_table(table)?.list_dates_with_rows()?),
    }
}

/// The count `SEAL TABLE` reports: how many of `dates` hold rows.
/// `FOR DATE` may name a date without any.
fn partitions_with_rows(
    engine: &crate::Engine,
    table: &str,
    dates: &[crate::types::Date],
) -> Result<u64> {
    let handle = engine.lookup_table(table)?;
    let mut count = 0;
    for d in dates {
        count += u64::from(handle.row_count_for_date(*d)? > 0);
    }
    Ok(count)
}

fn seal_entries(table_name: &str, dates: &[crate::types::Date]) -> Vec<crate::repl::RecordKind> {
    dates
        .iter()
        .map(|d| crate::repl::RecordKind::SealPartition {
            table: table_name.to_string(),
            date: *d,
        })
        .collect()
}

/// Replicated `SEAL TABLE` (Phase 7a): one `SealPartition` log entry
/// per date, applied synchronously (and therefore deterministically)
/// on every node. Sealing rewrites a partition, so applying is
/// heavier than an append — documented in `docs/CLUSTERING.md`.
fn repl_seal(
    engine: &crate::Engine,
    table: &str,
    date: Option<crate::types::Date>,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    let handle = engine.lookup_table(table)?;
    // In-memory tables need table-level CLUSTER BY (no `.attrs`
    // fallback exists) — checked even with zero partitions, where
    // the per-date validation below would vacuously pass.
    if handle.is_in_memory() && handle.cluster_by().is_none() {
        return Err(Error::Unsupported(format!(
            "table {table:?} has no CLUSTER BY column configured"
        )));
    }
    let tname = handle.name().to_string();
    let dates = seal_dates(engine, table, date)?;
    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        let _gate = rt.lock_write_gate();
        let _barrier = rt.pipeline_barrier_begin(&state)?;
        rt.wait_applied_through_log(&state)?;
        // Validate BEFORE proposing (under the gate, against the
        // post-barrier catalog): every date must be sealable —
        // table CLUSTER BY, or a disk partition's own persisted
        // cluster line — exactly what apply will require. An invalid
        // seal must never reach the log (it would wedge replay).
        let handle = engine.lookup_table(table)?;
        for d in &dates {
            handle.validate_sealable(*d)?;
        }
        if dates.is_empty() {
            return Ok(QueryResult::Command {
                tag: "SEAL TABLE".to_string(),
                rows_affected: 0,
            });
        }
        check_token(cancel)?;
        let sealed = partitions_with_rows(engine, table, &dates)?;
        rt.propose_blocking(seal_entries(&tname, &dates))?;
        return Ok(QueryResult::Command {
            tag: "SEAL TABLE".to_string(),
            rows_affected: sealed,
        });
    }
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    if dates.is_empty() {
        return Ok(QueryResult::Command {
            tag: "SEAL TABLE".to_string(),
            rows_affected: 0,
        });
    }
    // Validate BEFORE logging (same rule as the Raft path above, and
    // under the write lock so the catalog cannot change under us).
    let handle = engine.lookup_table(table)?;
    for d in &dates {
        handle.validate_sealable(*d)?;
    }
    let sealed = partitions_with_rows(engine, table, &dates)?;
    let rec = engine.log_and_apply_batch_locked(seal_entries(&tname, &dates))?;
    engine.wait_ack_mode(rec.seq)?;
    Ok(QueryResult::Command {
        tag: "SEAL TABLE".to_string(),
        rows_affected: sealed,
    })
}

/// Standalone (no WAL) `SEAL TABLE`: seal directly, synchronously.
fn execute_seal(
    engine: &crate::Engine,
    table: &str,
    date: Option<crate::types::Date>,
) -> Result<QueryResult> {
    let handle = engine.lookup_table(table)?;
    // In-memory tables need table-level CLUSTER BY even with zero
    // partitions (the per-date validation below would vacuously pass).
    if handle.is_in_memory() && handle.cluster_by().is_none() {
        return Err(Error::Unsupported(format!(
            "table {table:?} has no CLUSTER BY column configured"
        )));
    }
    let dates = seal_dates(engine, table, date)?;
    // Validate every date before sealing any: in-memory tables need
    // table-level CLUSTER BY (no `.attrs` fallback exists); disk
    // tables may fall back to the partition's persisted cluster
    // line. This mirrors `repl_seal`, so a multi-date seal fails
    // atomically instead of sealing a prefix first.
    for d in &dates {
        handle.validate_sealable(*d)?;
    }
    // Design §2.5: standalone seal serializes against whole-
    // statement writers via the table commit lock (reentrant, so
    // the per-partition seal's own guard composes).
    let _commit = handle.commit_guard();
    let sealed = partitions_with_rows(engine, table, &dates)?;
    for d in &dates {
        handle.seal_partition_date(*d)?;
    }
    Ok(QueryResult::Command {
        tag: "SEAL TABLE".to_string(),
        rows_affected: sealed,
    })
}

// ---------------------------------------------------------------------------
// DELETE execution (design §§5-6, task 5 — standalone only)
// ---------------------------------------------------------------------------

/// Test/fault-inject pause hook (design §11): when armed, the
/// DELETE scan pauses deterministically right after its statement
/// snapshot is captured, so a test can append rows *during* the
/// scan and prove they survive. One-shot: arming is consumed by
/// the next DELETE. The pause polls the cancel token and a
/// release flag, with a 60 s safety timeout so a wedged test
/// cannot hang the suite forever.
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_PAUSE_ARMED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Table the pause is armed for: other concurrent DELETEs (e.g.
/// parallel tests) must never consume or stall on an arm meant
/// for one named statement.
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_PAUSE_TABLE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by the pause tests
pub fn arm_delete_pause_for(table: &str) {
    DELETE_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    DELETE_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    *crate::lock(&DELETE_PAUSE_TABLE) = Some(table.to_string());
    DELETE_PAUSE_ARMED.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by the pause tests
pub fn delete_pause_reached() -> bool {
    DELETE_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by the pause tests
pub fn release_delete_pause() {
    DELETE_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn delete_pause_after_snapshot(cancel: Option<&CancelToken>, table: &str) {
    if !DELETE_PAUSE_ARMED.load(std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&DELETE_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return; // armed for another statement; leave the arm in place
        }
    }
    if !DELETE_PAUSE_ARMED.swap(false, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    DELETE_PAUSE_REACHED.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !DELETE_PAUSE_RELEASE.load(std::sync::atomic::Ordering::SeqCst) {
        if check_token(cancel).is_err() {
            break;
        }
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    DELETE_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn delete_pause_after_snapshot(_cancel: Option<&CancelToken>, _table: &str) {}

// ---------------------------------------------------------------------------
// DELETE crash-injection hooks (design §18; mirrors `set_tx_fault`, §1.2).
// ---------------------------------------------------------------------------

/// Arm point: the replicated DELETE's WAL commit marker is durable, but
/// the apply (bitmap/pointer writes + in-memory publish) has not run. A
/// restart replays the record and the DELETE completes — the marker is
/// the single point of no return (§2.5/§6.2/§18).
pub const DELETE_FAULT_AFTER_LOG: u32 = 1;
/// Arm point: before the replicated DELETE logs anything. A crash here
/// leaves no record and no files: nothing was deleted (§18).
pub const DELETE_FAULT_BEFORE_LOG: u32 = 2;
/// Standalone (§6.2 step 2): staging bitmaps durable, marker not written.
pub const DELETE_FAULT_AFTER_STAGING: u32 = 3;
/// Standalone (§6.2 step 3): journal record written, not yet fsynced.
pub const DELETE_FAULT_BEFORE_JOURNAL_FSYNC: u32 = 4;
/// Standalone (§6.2 step 3): marker fsynced, before any pointer flip.
pub const DELETE_FAULT_AFTER_JOURNAL: u32 = 5;
/// Standalone (§6.2 step 4): the first pointer flipped, others pending.
pub const DELETE_FAULT_BETWEEN_FLIPS: u32 = 6;
/// Standalone (§6.2 step 5): all pointers flipped, in-memory map not swapped.
pub const DELETE_FAULT_AFTER_FLIPS: u32 = 7;
/// Standalone (§6.2 step 6): map swapped, journal not yet deleted.
pub const DELETE_FAULT_AFTER_PUBLISH: u32 = 8;
/// Applied `DeleteCommit` (§8.3): bitmaps/pointers written, publish pending.
pub const DELETE_FAULT_BEFORE_APPLY_PUBLISH: u32 = 9;

#[cfg(any(test, feature = "fault-inject"))]
static DELETE_FAULT_POINT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Arm a one-shot DELETE fault (0 = disarms). Test/fault-inject only.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn set_delete_fault(point: u32) {
    DELETE_FAULT_POINT.store(point, std::sync::atomic::Ordering::SeqCst);
}

/// Disarm any armed DELETE fault. Test/fault-inject only.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn delete_fault_checkpoint_disarm() {
    DELETE_FAULT_POINT.store(0, std::sync::atomic::Ordering::SeqCst);
}

pub(crate) fn delete_fault_checkpoint(point: u32) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        if DELETE_FAULT_POINT.load(std::sync::atomic::Ordering::SeqCst) == point {
            DELETE_FAULT_POINT.store(0, std::sync::atomic::Ordering::SeqCst);
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                format!("injected DELETE fault at checkpoint {point}"),
            )));
        }
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    let _ = point;
    Ok(())
}

/// Post-marker faults must surface as outcome-unknown (§6.3): the marker
/// is durable, so an I/O failure here cannot un-delete the statement.
pub(crate) fn delete_fault_after_marker(point: u32, txid: u64) -> Result<()> {
    delete_fault_checkpoint(point).map_err(|e| {
        Error::OutcomeUnknown(format!(
            "DELETE tx {txid} committed but was interrupted at checkpoint {point} ({e}); \
             recovery will complete the delete on next open"
        ))
    })
}

/// Whether the predicate is provably true for every row of
/// partition `date` (design §5.5 whole-partition proof, v1 rules):
/// no WHERE / literal-true always qualifies; otherwise every
/// top-level conjunct must be a designated-timestamp bound with a
/// constant endpoint, and the combined inclusive range must cover
/// the partition's whole day. Any non-ts conjunct, `<>`, `IN`, or
/// non-const bound disqualifies. Tables without a designated ts
/// get only the no-WHERE/true case (their rows all land in the
/// epoch partition, which has no date semantics to cover).
fn whole_partition_proof(
    where_expr: Option<&Expr>,
    designated: Option<usize>,
    date: Date,
    dict: &SymSnapshot,
    now_ns: i64,
) -> bool {
    let Some(expr) = where_expr else {
        return true;
    };
    if matches!(expr, Expr::Literal(Value::Bool(true))) {
        return true;
    }
    let Some(designated_idx) = designated else {
        return false;
    };
    let mut conjuncts = Vec::new();
    collect_conjuncts(expr, &mut conjuncts);
    if conjuncts.is_empty() {
        return false;
    }
    let mut lo: Option<i64> = None;
    let mut hi: Option<i64> = None;
    for conjunct in conjuncts {
        match conjunct {
            Expr::Literal(Value::Bool(true)) => {}
            Expr::Binary {
                op, left, right, ..
            } => {
                let (op, ts) = normalize_cmp(op, left, right, designated_idx, dict, now_ns);
                match (op, ts) {
                    (Some(BinaryOp::Eq), Some(v)) => {
                        raise_lo(&mut lo, v);
                        lower_hi(&mut hi, v);
                    }
                    (Some(BinaryOp::Gt), Some(v)) => raise_lo(&mut lo, v.saturating_add(1)),
                    (Some(BinaryOp::GtEq), Some(v)) => raise_lo(&mut lo, v),
                    (Some(BinaryOp::Lt), Some(v)) => lower_hi(&mut hi, v.saturating_sub(1)),
                    (Some(BinaryOp::LtEq), Some(v)) => lower_hi(&mut hi, v),
                    _ => return false,
                }
            }
            Expr::Between {
                expr: inner,
                low,
                high,
                negated: false,
            } if is_designated_column(inner, designated_idx) => {
                let (Some(l), Some(h)) = (
                    const_timestamp(low, dict, now_ns),
                    const_timestamp(high, dict, now_ns),
                ) else {
                    return false;
                };
                raise_lo(&mut lo, l);
                lower_hi(&mut hi, h);
            }
            _ => return false,
        }
    }
    let (Some(lo), Some(hi)) = (lo, hi) else {
        return false;
    };
    let day_start = day_start_ns(date);
    let day_last = day_start.saturating_add(crate::sql::value::NS_PER_DAY - 1);
    lo <= day_start && hi >= day_last
}

/// One partition's staged DELETE result, ready for the commit
/// sequence (design §6.2).
struct StagedDelete {
    date: Date,
    part_root: std::path::PathBuf,
    pointer: crate::partition::DeletedPointer,
    /// Successor bitmap bytes (design §5.4); `None` in whole mode.
    bitmap: Option<crate::partition::DeletedBitmap>,
    state: crate::partition::DeletedState,
    prev_txid: Option<u64>,
    prev_had_bitmap: bool,
}

/// Best-effort removal of this statement's not-yet-committed
/// bitmap files (pre-marker abort path; recovery GCs leftovers
/// regardless, §18).
fn cleanup_delete_bitmaps(staged: &[StagedDelete], txid: u64) {
    for s in staged {
        if s.pointer.bitmap_len > 0 {
            let _ = std::fs::remove_file(
                s.part_root
                    .join(crate::partition::deleted_bitmap_file_name(txid)),
            );
            let _ = std::fs::remove_file(
                s.part_root
                    .join(crate::partition::deleted_bitmap_staging_name(txid)),
            );
        }
    }
}

/// RAII release of the per-date auto-seal holds taken for a
/// DELETE scan (design §12). Balanced against `set_delete_hold`
/// refcount increments.
struct DeleteHolds<'a> {
    handle: &'a TableHandle,
    dates: Vec<Date>,
}

impl Drop for DeleteHolds<'_> {
    fn drop(&mut self) {
        for date in &self.dates {
            self.handle.set_delete_hold(*date, false);
        }
    }
}

/// Execute a standalone `DELETE` (design §§5-6).
///
/// Flow: per-table delete lock → statement snapshot (visible
/// row counts + pinned tombstone states + gen/layout per
/// partition, one grouped publish-gate read) → auto-seal holds
/// → per-partition whole-proof or chunk scan over referenced
/// columns only (raw predicate eval; existing tombstones are
/// ORed into the successor bitmap and ANDed out of the newly
/// count by hand) → `DELETE 0` fast exit (no files) → write
/// bitmap files → under `commit_guard`: recheck
/// gen/layout/schema/retired, fsync the DELETE journal (the
/// durable point of no return), flip `.deleted` pointers,
/// publish the deleted map under the publish gate → delete
/// journal, GC superseded bitmaps. INSERTs flow throughout:
/// rows appended after snapshot capture sit at positions
/// `>= snapshot_end` and survive (§2.2/§11). A layout event
/// (explicit SEAL/ALTER) racing the scan changes gen/layout/
/// schema and aborts the statement with `SchemaChanged` (§12).
/// Replicated engines and in-memory tables return `Unsupported`
/// (tasks 6-7 / 11) — never a silent no-op.
fn execute_delete(
    engine: &crate::Engine,
    table: &str,
    where_expr: Option<&Expr>,
    referenced_cols: &BTreeSet<usize>,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &ExecStats,
) -> Result<QueryResult> {
    use crate::partition::{
        current_layout_desc, deleted_bitmap_file_name, live_generation_name, write_deleted_bitmap,
        DeleteJournalPartition, DeletedBitmap, DeletedPointer, DeletedState,
    };

    // Standalone, manual WAL and Raft all share this scan (§7); only the
    // commit plumbing forks. Raft proposes the single DeleteCommit through
    // the write gate + pipeline barrier path (task 7), exactly like the
    // other DDL writes; the applier owns the layout fence.
    let handle = engine.lookup_table(table)?;
    // Nodes seal CLUSTER BY partitions on their own schedules, so row
    // positions can differ between them, and a Raft node cannot yet
    // resync when they do.
    if engine.is_raft_mode() && handle.cluster_by().is_some() {
        return Err(Error::Unsupported(
            "DELETE on a CLUSTER BY table is not available in cluster mode yet".into(),
        ));
    }
    // CLUSTER BY tables are supported while serving replicas: row
    // positions are node-local, so a replica whose layout diverged is
    // fenced to a snapshot instead of applying bits to the wrong rows
    // (design §1.7/§8.4). The apply path owns that check.
    if handle.is_in_memory() {
        // In-memory tables have no bitmap files: the statement snapshot
        // is a clone of the partition vectors, and publish filters them
        // in place under one write hold (design §16). Keep this hunk
        // small; the implementation lives in `execute_delete_mem`.
        return execute_delete_mem(
            engine,
            &handle,
            table,
            where_expr,
            referenced_cols,
            dict,
            now_ns,
            stats,
        );
    }
    let cancel = stats.cancel_token();
    // Serialize DELETE vs DELETE on this table (§6.1). INSERT,
    // COPY and SELECT never take this lock.
    let _delete_lock = handle.delete_guard(cancel)?;
    check_token(cancel)?;
    let schema_version = handle.schema_version();
    let designated = handle.designated_ts_index();

    // Pruning (§5.2): an unknown-symbol conjunct empties the
    // whole statement without opening anything.
    let pruning = prune_from_where(where_expr, designated, dict, now_ns);
    let delete_zero = || QueryResult::Command {
        tag: "DELETE".to_string(),
        rows_affected: 0,
    };
    if pruning.unknown_symbol {
        return Ok(delete_zero());
    }
    let dates: Vec<Date> = handle
        .list_dates()?
        .into_iter()
        .filter(|d| date_in_pruning(*d, &pruning))
        .collect();
    if dates.is_empty() {
        return Ok(delete_zero());
    }

    // Statement snapshot (§5.1): one grouped gate read pins each
    // partition's visible row count (= snapshot_end) together
    // with its tombstone state — the exact pair readers pin.
    let mut parts = Vec::with_capacity(dates.len());
    for (date, snap) in dates.iter().zip(handle.disk_snapshots_grouped(&dates)) {
        parts.push((*date, snap?));
    }

    // Auto-seal deferral (§12): background auto-seal must not
    // permute a partition under the open scan. Explicit SEAL is
    // unaffected — it wins via the gen/layout recheck below.
    let hold_dates: Vec<Date> = parts
        .iter()
        .filter(|(_, s)| s.row_count > 0)
        .map(|(d, _)| *d)
        .collect();
    for date in &hold_dates {
        handle.set_delete_hold(*date, true);
    }
    let _holds = DeleteHolds {
        handle: &handle,
        dates: hold_dates,
    };

    // Deterministic pause point for tests (§11): snapshot and
    // holds are in place, the scan has not started.
    delete_pause_after_snapshot(cancel, table);
    check_token(cancel)?;

    let txid = crate::Engine::new_tx_id();
    let mut staged: Vec<StagedDelete> = Vec::new();
    let mut total_newly: u64 = 0;

    for (date, snap) in &parts {
        let snapshot_end = snap.row_count;
        if snapshot_end == 0 {
            continue; // §5.2: nothing visible to delete
        }
        check_token(cancel)?;
        let part_root = snap.partition.path().to_path_buf();
        // Row positions belong to the generation the snapshot reads,
        // which a seal may already have replaced. The commit recheck
        // compares it with the live one.
        let gen_name = snap.partition.generation_name();
        let layout = current_layout_desc(&part_root)?;
        let prev = snap.deleted.clone();
        let prev_txid = prev.as_ref().map(|s| s.txid);
        let prev_had_bitmap = prev.as_ref().is_some_and(|s| !s.bitmap.is_empty());

        if whole_partition_proof(where_expr, designated, *date, dict, now_ns) {
            let prev_deleted = prev.as_ref().map_or(0, |s| s.deleted_below(snapshot_end));
            let newly = snapshot_end.saturating_sub(prev_deleted) as u64;
            if newly == 0 {
                continue; // already dead — no files (§6.4 spirit)
            }
            let pointer =
                DeletedPointer::for_whole_partition(txid, gen_name, layout, snapshot_end as u64);
            let state = DeletedState::from_validated(&pointer, Vec::new());
            staged.push(StagedDelete {
                date: *date,
                part_root,
                pointer,
                bitmap: None,
                state,
                prev_txid,
                prev_had_bitmap,
            });
            total_newly += newly;
            continue;
        }

        // Successor bitmap (§5.4): old bits extended with zeros
        // to the new snapshot_end; whole-mode predecessors expand
        // to an explicit bitmap over their covered prefix.
        let mut bm = DeletedBitmap::new(snapshot_end);
        if let Some(prev_state) = &prev {
            if prev_state.bitmap.is_empty() {
                let upto = prev_state.snapshot_end.min(snapshot_end);
                for row in 0..upto {
                    bm.set(row);
                }
            } else {
                let mut bytes = vec![0u8; bm.len()];
                let n = bytes.len().min(prev_state.bitmap.len());
                bytes[..n].copy_from_slice(&prev_state.bitmap[..n]);
                bm = DeletedBitmap::from_bytes(bytes, snapshot_end)?;
            }
        }

        // Raw chunk scan (§5.3): the ChunkView carries NO
        // tombstone state, so the predicate sees every row in
        // [0, snapshot_end); already-tombstoned rows are ANDed
        // out of the newly count by hand below (and are already
        // set in the successor bitmap).
        let source = PartitionSource::Disk {
            partition: &snap.partition,
            row_count: snapshot_end,
            deleted: None,
        };
        let mut newly: u64 = 0;
        let mut start = 0usize;
        while start < snapshot_end {
            check_token(cancel)?;
            let end = (start + CHUNK_ROWS).min(snapshot_end);
            let range = start..end;
            let mut slices: Vec<Option<ChunkCol<'_>>> =
                (0..handle.schema().len()).map(|_| None).collect();
            for &idx in referenced_cols {
                // A seal also removes the files of the generation it
                // replaced, if this column was not mapped yet.
                let slice = source.column_slice(handle.schema(), idx).map_err(|e| {
                    if live_generation_name(&part_root) == snap.partition.generation_name() {
                        return e;
                    }
                    Error::SchemaChanged(format!(
                        "table {table:?} partition {date} changed layout during DELETE \
                         (a seal raced the scan); retry the statement"
                    ))
                })?;
                slices[idx] = Some(ChunkCol::Storage(sub_slice(slice, range.clone())));
            }
            let chunk = ChunkView {
                slices,
                len: end - start,
                deleted: None,
                base_row: start,
                dict,
                now_ns,
            };
            let tri: Vec<i8> = match where_expr {
                None => vec![1; end - start],
                Some(expr) => eval_tri(expr, &chunk)?,
            };
            for (i, t) in tri.iter().enumerate() {
                if *t != 1 {
                    continue;
                }
                let row = start + i;
                if prev.as_ref().is_some_and(|s| s.is_deleted(row)) {
                    continue;
                }
                if !bm.is_set(row) {
                    bm.set(row);
                    newly += 1;
                }
            }
            start = end;
        }
        if newly == 0 {
            continue;
        }
        let pointer = DeletedPointer::from_bitmap(txid, gen_name, layout, &bm);
        let state = DeletedState::from_validated(&pointer, bm.as_bytes().to_vec());
        staged.push(StagedDelete {
            date: *date,
            part_root,
            pointer,
            bitmap: Some(bm),
            state,
            prev_txid,
            prev_had_bitmap,
        });
        total_newly += newly;
    }

    // §6.4 zero-row fast exit: no journal, no files.
    if total_newly == 0 {
        return Ok(delete_zero());
    }
    check_token(cancel)?;

    // Replicated commit plumbing (§7/§8): a single WAL `DeleteCommit`
    // is the marker; apply is shared with followers and replay. The
    // scan above is byte-for-byte the standalone scan. No bitmap file
    // is written here — the apply arm owns it on every node.
    if engine.replication().is_some() {
        return commit_delete_replicated(
            engine,
            &handle,
            table,
            &staged,
            txid,
            schema_version,
            now_ns,
            total_newly,
            cancel,
        );
    }

    // §6.2 step 2: bitmap files durable before the marker.
    for s in &staged {
        if let Some(bm) = &s.bitmap {
            if let Err(e) = write_deleted_bitmap(&s.part_root, txid, bm.as_bytes()) {
                cleanup_delete_bitmaps(&staged, txid);
                return Err(e);
            }
        }
    }
    delete_fault_checkpoint(DELETE_FAULT_AFTER_STAGING)?;

    let root = engine_disk_root(engine)
        .ok_or_else(|| Error::Unsupported("DELETE requires a disk-backed engine".to_string()))?;
    let table_name = handle.name().to_string();

    // Steps 3-6 under commit_guard: the recheck + journal write
    // are serialized against seal/ALTER publishes (which take
    // the same lock), so gen/layout/schema cannot move between
    // the check and the flips. Lock order commit_guard ->
    // publish_gate matches the ALTER/INSERT publish paths.
    let mut marker_durable = false;
    let commit_outcome: Result<()> = (|| {
        let _commit = handle.commit_guard();
        if handle.is_retired()
            || !engine
                .lookup_table(table)
                .is_ok_and(|h| Arc::ptr_eq(&h, &handle))
        {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} changed during DELETE; retry the statement"
            )));
        }
        if handle.schema_version() != schema_version {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} is at schema version {} (expected {schema_version}); \
                 retry the statement",
                handle.schema_version()
            )));
        }
        for s in &staged {
            let gen_now = live_generation_name(&s.part_root);
            let layout_now = current_layout_desc(&s.part_root)?;
            if gen_now != s.pointer.gen_name || layout_now != s.pointer.layout {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed layout during DELETE \
                     (seal/ALTER raced the scan); retry the statement",
                    s.date
                )));
            }
        }
        // Last pre-marker cancellation point (§2.5): past the
        // fsynced journal the statement commits regardless.
        check_token(cancel)?;

        let tx_dir = root.join(".tx");
        std::fs::create_dir_all(&tx_dir)?;
        let journal_path = tx_dir.join(format!("delete-{txid}"));
        let journal_parts: Vec<DeleteJournalPartition> = staged
            .iter()
            .map(|s| DeleteJournalPartition {
                date: s.date,
                pointer: s.pointer.clone(),
            })
            .collect();
        {
            let mut f = std::fs::File::create(&journal_path)?;
            crate::partition::journal_append_record(
                &mut f,
                &crate::partition::journal_encode_delete_commit(
                    txid,
                    &table_name,
                    schema_version,
                    now_ns,
                    &journal_parts,
                ),
            )?;
            delete_fault_checkpoint(DELETE_FAULT_BEFORE_JOURNAL_FSYNC)?;
            f.sync_all()?;
        }
        // Point of no return (§6.2 step 3): from here, errors
        // surface as OutcomeUnknown and recovery rolls forward
        // from the journal — bitmaps and journal stay in place.
        marker_durable = true;
        crate::partition::sync_dir(&tx_dir).map_err(|e| {
            Error::OutcomeUnknown(format!(
                "DELETE tx {txid} committed but syncing its journal directory \
                 failed ({e}); recovery will complete the delete on next open"
            ))
        })?;
        delete_fault_after_marker(DELETE_FAULT_AFTER_JOURNAL, txid)?;

        // Step 4: flip pointers (temp + fsync + rename + dir sync).
        for (i, s) in staged.iter().enumerate() {
            s.pointer.write_atomic(&s.part_root).map_err(|e| {
                Error::OutcomeUnknown(format!(
                    "DELETE tx {txid} committed but publishing tombstones for \
                     partition {} failed ({e}); recovery will complete the \
                     delete on next open",
                    s.date
                ))
            })?;
            if i + 1 < staged.len() {
                delete_fault_after_marker(DELETE_FAULT_BETWEEN_FLIPS, txid)?;
            }
        }
        delete_fault_after_marker(DELETE_FAULT_AFTER_FLIPS, txid)?;

        // Step 5: publish all partitions under one gate hold.
        let targets: Vec<(Date, Arc<DeletedState>)> = staged
            .iter()
            .map(|s| (s.date, Arc::new(s.state.clone())))
            .collect();
        handle.publish_deleted_batch(&targets);
        delete_fault_after_marker(DELETE_FAULT_AFTER_PUBLISH, txid)?;

        // Step 6 (journal half): the delete is published; a
        // failure here only leaves roll-forward work for the
        // next open (idempotent no-op flips, then deletion).
        let _ = std::fs::remove_file(&journal_path);
        crate::partition::sync_dir_best_effort(&tx_dir);
        Ok(())
    })();

    if let Err(e) = commit_outcome {
        if !marker_durable {
            // Pre-marker failure: nothing was published; staging
            // bitmaps and any torn journal are removed (recovery
            // GCs leftovers either way, §18).
            cleanup_delete_bitmaps(&staged, txid);
            let journal_path = root.join(".tx").join(format!("delete-{txid}"));
            let _ = std::fs::remove_file(&journal_path);
        }
        return Err(e);
    }

    // GC superseded bitmap files (best effort; §18 orphan GC is
    // the backstop).
    for s in &staged {
        if s.prev_had_bitmap {
            if let Some(prev_txid) = s.prev_txid {
                if prev_txid != txid {
                    let _ =
                        std::fs::remove_file(s.part_root.join(deleted_bitmap_file_name(prev_txid)));
                }
            }
        }
    }

    Ok(QueryResult::Command {
        tag: "DELETE".to_string(),
        rows_affected: total_newly,
    })
}

/// Execute `DELETE` on an in-memory table (design §16).
///
/// The statement snapshot is a clone of the affected `MemColumn` vectors
/// taken under one brief read hold; the predicate is evaluated over the
/// clone with no lock held, so INSERT/COPY appends flow throughout. At
/// publish one write hold rechecks the structural-rewrite generation
/// (seal / ALTER / another DELETE moves it; appends do not), filters
/// `[0, snapshot_end)` out of the *current* columns and keeps the append
/// tail verbatim. A moved generation or a swapped table handle yields
/// `SchemaChanged` (40001, retryable) — never a silently half-done delete.
/// Replicated engines log one `DeleteCommit`; the apply path (followers
/// and WAL replay) runs the same filtered publish.
#[allow(clippy::too_many_arguments)]
fn execute_delete_mem(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    table: &str,
    where_expr: Option<&Expr>,
    referenced_cols: &BTreeSet<usize>,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &ExecStats,
) -> Result<QueryResult> {
    use crate::partition::DeletedBitmap;
    use crate::sql::catalog::MemColumn;

    let mem = handle
        .mem_table_arc()
        .ok_or_else(|| Error::TypeError("internal: DELETE on a non-mem handle".into()))?;
    let cancel = stats.cancel_token();
    // Serialize DELETE vs DELETE; INSERT, COPY and SELECT never take it.
    let _delete_lock = handle.delete_guard(cancel)?;
    check_token(cancel)?;
    let schema_version = handle.schema_version();
    let designated = handle.designated_ts_index();

    let pruning = prune_from_where(where_expr, designated, dict, now_ns);
    let delete_zero = || QueryResult::Command {
        tag: "DELETE".to_string(),
        rows_affected: 0,
    };
    if pruning.unknown_symbol {
        return Ok(delete_zero());
    }
    let dates: Vec<Date> = handle
        .list_dates()?
        .into_iter()
        .filter(|d| date_in_pruning(*d, &pruning))
        .collect();
    if dates.is_empty() {
        return Ok(delete_zero());
    }

    // Snapshot: clone under a brief read hold, pin the rewrite gen.
    let gen = mem.rewrite_generation();
    let snapshot = mem.clone_delete_snapshot(&dates);
    delete_pause_after_snapshot(cancel, table);
    check_token(cancel)?;

    let txid = crate::Engine::new_tx_id();
    let mut changes: Vec<(Date, usize, Vec<u8>)> = Vec::with_capacity(dates.len());
    let mut total_newly: u64 = 0;
    let schema = handle.schema();

    for date in &dates {
        let Some(cols) = snapshot.get(date) else {
            continue;
        };
        let snapshot_end = cols.first().map_or(0, MemColumn::len);
        if snapshot_end == 0 {
            continue; // §5.2: nothing visible to delete
        }
        check_token(cancel)?;

        // Whole-partition proof → empty bitmap (delete every row below
        // the snapshot), no vector evaluation needed (§5.5).
        if whole_partition_proof(where_expr, designated, *date, dict, now_ns) {
            changes.push((*date, snapshot_end, Vec::new()));
            total_newly += snapshot_end as u64;
            continue;
        }

        let source = PartitionSource::Mem {
            columns: cols,
            row_count: snapshot_end,
        };
        let mut bm = DeletedBitmap::new(snapshot_end);
        let mut newly = 0u64;
        let mut start = 0usize;
        while start < snapshot_end {
            check_token(cancel)?;
            let end = (start + CHUNK_ROWS).min(snapshot_end);
            let mut slices: Vec<Option<ChunkCol<'_>>> = (0..schema.len()).map(|_| None).collect();
            for &idx in referenced_cols {
                let slice = source.column_slice(schema, idx)?;
                slices[idx] = Some(ChunkCol::Storage(sub_slice(slice, start..end)));
            }
            let chunk = ChunkView {
                slices,
                len: end - start,
                deleted: None,
                base_row: start,
                dict,
                now_ns,
            };
            let tri = match where_expr {
                None => vec![1; end - start],
                Some(expr) => eval_tri(expr, &chunk)?,
            };
            for (i, t) in tri.iter().enumerate() {
                if *t == 1 {
                    bm.set(start + i);
                    newly += 1;
                }
            }
            start = end;
        }
        if newly == 0 {
            continue;
        }
        total_newly += newly;
        changes.push((*date, snapshot_end, bm.as_bytes().to_vec()));
    }

    if total_newly == 0 {
        return Ok(delete_zero());
    }
    check_token(cancel)?;

    // Verify, inside the publish lock, that this handle is still the
    // catalog's table and that ALTER did not move the schema version.
    let verify = || -> Result<()> {
        if handle.is_retired()
            || !engine
                .lookup_table(table)
                .is_ok_and(|h| Arc::ptr_eq(&h, handle))
        {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} changed during DELETE; retry the statement"
            )));
        }
        if handle.schema_version() != schema_version {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} is at schema version {} (expected {schema_version}); \
                 retry the statement",
                handle.schema_version()
            )));
        }
        Ok(())
    };

    // Replicated modes: one durable DeleteCommit is the marker; the
    // apply path (leader + followers + WAL replay) filters the columns.
    if engine.replication().is_some() {
        return commit_delete_mem_replicated(
            engine,
            handle,
            table,
            &changes,
            txid,
            schema_version,
            now_ns,
            total_newly,
            cancel,
            verify,
        );
    }

    // Standalone: one generation-checked write hold publishes all dates.
    if mem.publish_delete(schema, Some(gen), 0, &changes, verify)? {
        Ok(QueryResult::Command {
            tag: "DELETE".to_string(),
            rows_affected: total_newly,
        })
    } else {
        Err(Error::SchemaChanged(format!(
            "table {table:?} layout changed during DELETE (seal/DELETE raced \
             the scan); retry the statement"
        )))
    }
}

/// Replicated commit for a mem DELETE (design §16). The snapshot's
/// generation and the catalog identity are rechecked under the transport
/// write lock before the single `DeleteCommit` is logged; apply then
/// filters the current columns under one write hold, preserving any tail
/// appended after each `snapshot_end`.
#[allow(clippy::too_many_arguments)]
fn commit_delete_mem_replicated<F>(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    table: &str,
    changes: &[(Date, usize, Vec<u8>)],
    txid: u64,
    schema_version: u64,
    now_ns: i64,
    total_newly: u64,
    cancel: Option<&CancelToken>,
    verify: F,
) -> Result<QueryResult>
where
    F: FnOnce() -> Result<()>,
{
    let mem = handle
        .mem_table_arc()
        .ok_or_else(|| Error::TypeError("internal: mem DELETE without a mem table".into()))?;
    let gen = mem.rewrite_generation();

    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let _gate = rt.lock_write_gate();
        let _barrier = rt.pipeline_barrier_begin(&state)?;
        rt.wait_applied_through_log(&state)?;
        verify()?;
        if gen != mem.rewrite_generation() {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} layout changed during DELETE; retry the statement"
            )));
        }
        check_token(cancel)?;
        rt.propose_blocking(vec![delete_mem_record(
            handle,
            txid,
            schema_version,
            now_ns,
            changes,
        )])?;
        return Ok(QueryResult::Command {
            tag: "DELETE".to_string(),
            rows_affected: total_newly,
        });
    }

    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    verify()?;
    if gen != mem.rewrite_generation() {
        return Err(Error::SchemaChanged(format!(
            "table {table:?} layout changed during DELETE; retry the statement"
        )));
    }
    check_token(cancel)?;
    delete_fault_checkpoint(DELETE_FAULT_BEFORE_LOG)?;
    let rec = engine.log_and_apply_locked(delete_mem_record(
        handle,
        txid,
        schema_version,
        now_ns,
        changes,
    ))?;
    engine.wait_ack_mode(rec.seq)?;
    Ok(QueryResult::Command {
        tag: "DELETE".to_string(),
        rows_affected: total_newly,
    })
}

fn delete_mem_record(
    handle: &Arc<TableHandle>,
    txid: u64,
    schema_version: u64,
    now_ns: i64,
    changes: &[(Date, usize, Vec<u8>)],
) -> crate::repl::RecordKind {
    use crate::repl::DeletePartitionCommit;
    let partitions: Vec<DeletePartitionCommit> = changes
        .iter()
        .map(|(date, snapshot_end, bitmap)| DeletePartitionCommit {
            date: *date,
            layout: crate::partition::LayoutDesc::default(),
            snapshot_end: *snapshot_end as u64,
            deleted_count: if bitmap.is_empty() {
                *snapshot_end as u64
            } else {
                // The bitmap was just built; popcount validates cheaply.
                crate::partition::DeletedBitmap::from_bytes(bitmap.clone(), *snapshot_end)
                    .map_or(0, |b| b.popcount() as u64)
            },
            bitmap: bitmap.clone(),
        })
        .collect();
    crate::repl::RecordKind::DeleteCommit {
        txid,
        table: handle.name().to_string(),
        schema_version,
        now_ns,
        partitions,
    }
}

/// Best-effort removal of the bitmap files superseded by a committed
/// DELETE (recovery's orphan-GC is the backstop, §18 step 5).
fn gc_superseded_delete_bitmaps(staged: &[StagedDelete], txid: u64) {
    for s in staged {
        if s.prev_had_bitmap {
            if let Some(prev_txid) = s.prev_txid {
                if prev_txid != txid {
                    let _ = std::fs::remove_file(
                        s.part_root
                            .join(crate::partition::deleted_bitmap_file_name(prev_txid)),
                    );
                }
            }
        }
    }
}

/// Replicated (manual WAL or Raft) commit for a DELETE (design §§7–8).
/// The per-partition successor bitmaps were computed by the shared scan;
/// this commits ONE `DeleteCommit` record (the durable point of no
/// return) and applies it locally through the same path followers and
/// startup replay use. The transport's write gate serialises the layout
/// recheck with the commit, so no seal/ALTER can move a descriptor
/// between the check and the marker (§8.2 step 4).
#[allow(clippy::too_many_arguments)]
fn commit_delete_replicated(
    engine: &crate::Engine,
    handle: &Arc<TableHandle>,
    table: &str,
    staged: &[StagedDelete],
    txid: u64,
    schema_version: u64,
    now_ns: i64,
    total_newly: u64,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    use crate::partition::{current_layout_desc, live_generation_name};
    use crate::repl::{DeletePartitionCommit, RecordKind};

    // The layout/schema recheck is identical for both transports; the
    // caller holds whichever gate serialises layout events (Raft write
    // gate, or the manual repl write lock) while it runs.
    let recheck = || -> Result<()> {
        if handle.is_retired()
            || !engine
                .lookup_table(table)
                .is_ok_and(|h| Arc::ptr_eq(&h, handle))
            || handle.schema_version() != schema_version
        {
            return Err(Error::SchemaChanged(format!(
                "table {table:?} changed during DELETE; retry the statement"
            )));
        }
        for s in staged {
            if live_generation_name(&s.part_root) != s.pointer.gen_name
                || current_layout_desc(&s.part_root)? != s.pointer.layout
            {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed layout during DELETE \
                     (seal/ALTER raced the scan); retry the statement",
                    s.date
                )));
            }
            // A commit that landed since the scan would have its
            // tombstones undone by this bitmap.
            let current = crate::partition::DeletedPointer::read_from(&s.part_root)?;
            if current.map(|p| p.txid) != s.prev_txid {
                return Err(Error::SchemaChanged(format!(
                    "table {table:?} partition {} changed during DELETE; retry the statement",
                    s.date
                )));
            }
        }
        Ok(())
    };

    let partitions: Vec<DeletePartitionCommit> = staged
        .iter()
        .map(|s| DeletePartitionCommit {
            date: s.date,
            layout: s.pointer.layout,
            snapshot_end: s.pointer.snapshot_end,
            deleted_count: s.pointer.deleted_count,
            bitmap: s
                .bitmap
                .as_ref()
                .map(|b| b.as_bytes().to_vec())
                .unwrap_or_default(),
        })
        .collect();
    let kind = RecordKind::DeleteCommit {
        txid,
        table: handle.name().to_string(),
        schema_version,
        now_ns,
        partitions,
    };

    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        // Raft (task 7): one DeleteCommit entry proposed through the
        // same write-gate + pipeline-barrier path as CREATE/SEAL/ALTER.
        // The barrier drains in-flight appends and the applied-through
        // wait ensures the scan planned against an up-to-date catalog;
        // the recheck under the gate aborts with 40001 if a logged
        // seal/ALTER moved a descriptor during the scan. propose_blocking
        // waits for commit AND local apply, so an acked DELETE is never
        // lost and a failed proposal publishes nothing.
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let _gate = rt.lock_write_gate();
        let _barrier = rt.pipeline_barrier_begin(&state)?;
        rt.wait_applied_through_log(&state)?;
        recheck()?;
        for s in staged {
            // The same holds for a partition clustered by hand.
            if s.pointer.layout != crate::partition::LayoutDesc::default() {
                return Err(Error::Unsupported(format!(
                    "DELETE on the clustered partition {} is not available in cluster mode yet",
                    s.date
                )));
            }
        }
        check_token(cancel)?;
        rt.propose_blocking(vec![kind])?;
        gc_superseded_delete_bitmaps(staged, txid);
        return Ok(QueryResult::Command {
            tag: "DELETE".to_string(),
            rows_affected: total_newly,
        });
    }

    // Manual WAL leader: fsync the frame before local apply; a crash in
    // between is healed by WAL replay (§18). No rollback is possible
    // past the marker — a local apply failure poisons the node until
    // restart, which replays the committed record.
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    recheck()?;
    check_token(cancel)?;
    delete_fault_checkpoint(DELETE_FAULT_BEFORE_LOG)?;
    let rec = engine.log_and_apply_locked(kind)?;
    engine.wait_ack_mode(rec.seq)?;

    gc_superseded_delete_bitmaps(staged, txid);
    Ok(QueryResult::Command {
        tag: "DELETE".to_string(),
        rows_affected: total_newly,
    })
}

/// `ALTER TABLE` command result (rows_affected is not meaningful
/// for DDL; mirrors CREATE/DROP tags).
fn alter_command() -> QueryResult {
    QueryResult::Command {
        tag: "ALTER TABLE".to_string(),
        rows_affected: 0,
    }
}

/// Optimistic-concurrency recheck (design §5.2): the catalog must
/// still be at the version the plan/pre-build was made against.
fn check_alter_version(engine: &crate::Engine, table: &str, expected: u64) -> Result<()> {
    let handle = engine.lookup_table(table)?;
    if handle.schema_version() != expected {
        return Err(Error::SchemaChanged(format!(
            "table {table:?} is at schema version {} (expected {expected}); retry the statement",
            handle.schema_version()
        )));
    }
    Ok(())
}

/// Disk root of an engine, if disk-backed (ALTER/RENAME journals
/// and preflights live there; mem engines have neither).
fn engine_disk_root(engine: &crate::Engine) -> Option<std::path::PathBuf> {
    match engine.backend() {
        super::catalog::Backend::Disk { db } => Some(db.root().to_path_buf()),
        super::catalog::Backend::Mem { .. } => None,
    }
}

/// Execute a planned `ALTER TABLE` (design §§4.3/5.4, task B5).
/// The leader pre-builds unlocked first (INSERTs keep flowing;
/// build/conversion errors abort before any marker), then:
///
/// - manual WAL: `repl_write_lock` + version recheck +
///   `log_and_apply_batch_locked([AlterTable])` + ack wait;
/// - Raft: write gate + pipeline barrier + applied-through-log +
///   version recheck + `propose_blocking([AlterTable])` (SM apply
///   errors surface through the propose reply, as for CREATE/SEAL);
/// - standalone: `repl_write_lock` held whole-op (does not block
///   standalone INSERTs, which take only `commit_lock`), journal
///   marker fsynced before publish, deleted after.
fn execute_alter(
    engine: &crate::Engine,
    plan: &AlterPlan,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    if plan.repair_only {
        return execute_repair(engine, plan, cancel);
    }
    if plan.noop {
        // IF EXISTS on a missing table, identity retype, self-
        // rename column: nothing logged, no version bump (§4.2).
        return Ok(alter_command());
    }
    let handle = engine.lookup_table(&plan.table)?;
    // DELETE md §22.2: ALTER preserves row order/count, so committed
    // tombstones are carried into the rewritten generation by the
    // publish path (schema_alter.rs) — no refusal needed here.
    check_alter_version(engine, &plan.table, plan.expected_version)?;
    let txid = crate::schema_alter::next_alter_txid();
    let final_cluster_by = plan
        .final_cluster_by
        .map(|i| plan.final_schema[i as usize].name.clone());
    let kind = crate::repl::RecordKind::AlterTable {
        txid,
        table: plan.table.clone(),
        expected_version: plan.expected_version,
        final_schema: plan.final_schema.clone(),
        final_cluster_by: final_cluster_by.clone(),
        ops: plan.ops.clone(),
    };
    let prebuild = |engine: &crate::Engine| {
        crate::schema_alter::leader_prebuild_alter(
            engine,
            txid,
            &plan.table,
            plan.expected_version,
            &plan.final_schema,
            final_cluster_by.as_deref(),
            &plan.ops,
        )
    };
    let apply_now = |engine: &crate::Engine| {
        crate::schema_alter::apply_alter_table_record(
            engine,
            txid,
            &plan.table,
            plan.expected_version,
            &plan.final_schema,
            final_cluster_by.as_deref(),
            &plan.ops,
        )
    };

    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        // Unlocked pre-build (data-priority: INSERTs flow); build
        // errors abort BEFORE the marker is logged/proposed.
        prebuild(engine)?;
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier = rt.pipeline_barrier_begin(&state)?;
            rt.wait_applied_through_log(&state)?;
            check_alter_version(engine, &plan.table, plan.expected_version)?;
            check_token(cancel)?;
            rt.propose_blocking(vec![kind])?;
            return Ok(alter_command());
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        check_alter_version(engine, &plan.table, plan.expected_version)?;
        check_token(cancel)?;
        let rec = engine.log_and_apply_batch_locked(vec![kind])?;
        engine.wait_ack_mode(rec.seq)?;
        return Ok(alter_command());
    }

    // Standalone: serialize vs other ALTERs/the apply layer with
    // the repl write lock held whole-op; the build runs under it
    // but NOT under commit_lock, so INSERTs keep flowing until
    // the brief publish.
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    check_alter_version(engine, &plan.table, plan.expected_version)?;
    prebuild(engine)?;
    if handle.is_in_memory() {
        apply_now(engine)?;
        return Ok(alter_command());
    }
    let root = engine_disk_root(engine)
        .ok_or_else(|| Error::Unsupported("disk ALTER without a database root".into()))?;
    let journal = crate::schema_alter::write_alter_journal(&root, &kind)?;
    // The journal is for crashes. A statement that REPORTS failure must
    // not take effect at the next open (a failed DROP COLUMN would
    // discard data written since), so once the publish rollback is
    // verified the journal goes too. A partly converted table keeps it
    // and is rolled forward at open.
    if let Err(e) = apply_now(engine) {
        if crate::schema_alter::alter_partitions_at_version(
            &root,
            &plan.table,
            plan.expected_version,
        ) {
            crate::schema_alter::delete_alter_journal(&journal);
        }
        return Err(e);
    }
    crate::schema_alter::delete_alter_journal(&journal);
    Ok(alter_command())
}

/// Execute a standalone `REPAIR PARTITIONS` plan in replicating
/// modes (kind 16); standalone goes through the same apply
/// directly (per-file fills are atomic and idempotent, §4.5).
fn execute_repair(
    engine: &crate::Engine,
    plan: &AlterPlan,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    if plan.if_table_exists && !engine.table_exists(&plan.table) {
        return Ok(alter_command());
    }
    // REPAIR fills missing column files in place; it never flips a
    // generation or moves rows, so tombstones stay live (§22.2).
    // The lookup still validates that the table exists.
    let _handle = engine.lookup_table(&plan.table)?;
    let txid = crate::schema_alter::next_alter_txid();
    let kind = crate::repl::RecordKind::RepairPartitions {
        txid,
        table: plan.table.clone(),
        schema_version: plan.expected_version,
    };
    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier = rt.pipeline_barrier_begin(&state)?;
            rt.wait_applied_through_log(&state)?;
            check_token(cancel)?;
            rt.propose_blocking(vec![kind])?;
            return Ok(alter_command());
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        check_token(cancel)?;
        let rec = engine.log_and_apply_batch_locked(vec![kind])?;
        engine.wait_ack_mode(rec.seq)?;
        return Ok(alter_command());
    }
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    crate::schema_alter::apply_repair_record(engine, txid, &plan.table, plan.expected_version)?;
    Ok(alter_command())
}

/// Execute `ALTER TABLE <old> RENAME TO <new>` (design §4.8,
/// task B5): same three-mode marker flows as ALTER, with the
/// both-names preflight before any marker is written.
fn execute_rename(
    engine: &crate::Engine,
    old: &str,
    new: &str,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    if old.eq_ignore_ascii_case(new) {
        return Ok(alter_command());
    }
    crate::types::validate_name(new)?;
    let handle = engine.lookup_table(old)?;
    if engine.table_exists(new) {
        return Err(Error::TableExists(new.to_string()));
    }
    let txid = crate::schema_alter::next_alter_txid();
    let kind = crate::repl::RecordKind::RenameTable {
        txid,
        table_id: handle.table_id(),
        old_name: handle.name().to_string(),
        new_name: new.to_string(),
    };
    let canonical_old = handle.name().to_string();
    let recheck = |engine: &crate::Engine| -> Result<()> {
        if engine.table_exists(new) {
            return Err(Error::TableExists(new.to_string()));
        }
        if !engine.table_exists(old) {
            return Err(Error::SchemaChanged(format!(
                "table {old:?} changed during RENAME; retry the statement"
            )));
        }
        if let Some(root) = engine_disk_root(engine) {
            crate::schema_alter::rename_preflight_fs(&root, &canonical_old, new)?;
        }
        Ok(())
    };

    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            let _gate = rt.lock_write_gate();
            let _barrier = rt.pipeline_barrier_begin(&state)?;
            rt.wait_applied_through_log(&state)?;
            recheck(engine)?;
            check_token(cancel)?;
            rt.propose_blocking(vec![kind])?;
            return Ok(alter_command());
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        recheck(engine)?;
        check_token(cancel)?;
        let rec = engine.log_and_apply_batch_locked(vec![kind])?;
        engine.wait_ack_mode(rec.seq)?;
        return Ok(alter_command());
    }

    // Standalone: repl lock whole-op, preflight, journal, apply.
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    recheck(engine)?;
    if handle.is_in_memory() {
        crate::schema_alter::apply_rename_table_record(
            engine,
            txid,
            kind_table_id(&kind),
            &canonical_old,
            new,
        )?;
        return Ok(alter_command());
    }
    let root = engine_disk_root(engine)
        .ok_or_else(|| Error::Unsupported("disk RENAME without a database root".into()))?;
    let journal = crate::schema_alter::write_alter_journal(&root, &kind)?;
    match &kind {
        crate::repl::RecordKind::RenameTable {
            txid,
            table_id,
            old_name,
            new_name,
        } => {
            if let Err(e) = crate::schema_alter::apply_rename_table_record(
                engine, *txid, *table_id, old_name, new_name,
            ) {
                // As for ALTER: a reported failure must not replay.
                if crate::schema_alter::rename_fully_undone(&root, new_name) {
                    crate::schema_alter::delete_alter_journal(&journal);
                }
                return Err(e);
            }
        }
        _ => unreachable!("rename kind by construction"),
    }
    crate::schema_alter::delete_alter_journal(&journal);
    Ok(alter_command())
}

fn kind_table_id(kind: &crate::repl::RecordKind) -> u64 {
    match kind {
        crate::repl::RecordKind::RenameTable { table_id, .. } => *table_id,
        _ => 0,
    }
}

fn repl_drop(
    engine: &crate::Engine,
    names: &[String],
    if_exists: bool,
    cancel: Option<&CancelToken>,
) -> Result<QueryResult> {
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    #[cfg(feature = "server")]
    if let Some(rt) = engine.raft_runtime() {
        let _gate = rt.lock_write_gate();
        let _barrier = rt.pipeline_barrier_begin(&state)?;
        rt.wait_applied_through_log(&state)?;
        let mut entries: Vec<crate::repl::RecordKind> = Vec::new();
        for name in names {
            match engine.lookup_table(name) {
                Ok(handle) => {
                    let tname = handle.name().to_string();
                    entries.push(crate::repl::RecordKind::DropTable { name: tname });
                }
                Err(Error::TableNotFound(_)) if if_exists => {}
                Err(e) => return Err(e),
            }
        }
        if !entries.is_empty() {
            check_token(cancel)?;
            rt.propose_blocking(entries)?;
        }
        return Ok(QueryResult::Command {
            tag: "DROP TABLE".to_string(),
            rows_affected: 0,
        });
    }
    if !state.is_write_allowed() {
        return Err(state.read_only_error());
    }
    let _lock = lock_repl_write_cancellable(engine, cancel)?;
    // Collect every drop first, then log the whole statement as one
    // Batch record (atomic: all tables or none after a crash).
    let mut entries: Vec<crate::repl::RecordKind> = Vec::new();
    for name in names {
        match engine.lookup_table(name) {
            Ok(handle) => {
                let tname = handle.name().to_string();
                entries.push(crate::repl::RecordKind::DropTable { name: tname });
            }
            Err(Error::TableNotFound(_)) if if_exists => {}
            Err(e) => return Err(e),
        }
    }
    if !entries.is_empty() {
        let rec = engine.log_and_apply_batch_locked(entries)?;
        engine.wait_ack_mode(rec.seq)?;
    }
    Ok(QueryResult::Command {
        tag: "DROP TABLE".to_string(),
        rows_affected: 0,
    })
}

fn execute_create(
    engine: &crate::Engine,
    name: &str,
    schema: &[crate::types::ColumnDef],
    if_not_exists: bool,
    or_replace: bool,
    cluster_by: Option<&str>,
) -> Result<QueryResult> {
    if engine.table_exists(name) {
        if or_replace {
            let handle = engine.lookup_table(name)?;
            remove_table_everywhere(engine, &handle)?;
        } else if if_not_exists {
            return Ok(QueryResult::Command {
                tag: "CREATE TABLE".to_string(),
                rows_affected: 0,
            });
        } else {
            return Err(Error::TableExists(name.to_string()));
        }
    }
    let handle = engine.make_table_handle_cluster(
        name.to_string(),
        schema.to_vec(),
        cluster_by.map(str::to_string),
    )?;
    if !engine.register_table(handle) {
        if if_not_exists || or_replace {
            return Ok(QueryResult::Command {
                tag: "CREATE TABLE".to_string(),
                rows_affected: 0,
            });
        }
        return Err(Error::TableExists(name.to_string()));
    }
    // Durability ack point (mirrors replicated `CreateTable` apply in
    // `repl/apply.rs`): materialise the empty epoch partition before
    // reporting success, so an acknowledged CREATE with zero rows is
    // discoverable after reopen/snapshot/backup. On failure roll back
    // catalog + partial partitions + `.cluster` so a failed CREATE is
    // never acked and leaves no half-created table behind.
    let handle = match engine.lookup_table(name) {
        Ok(h) => h,
        Err(e) => {
            engine.remove_table(name);
            return Err(e);
        }
    };
    if let Err(e) = handle.ensure_epoch_partition() {
        let _ = remove_table_everywhere(engine, &handle);
        return Err(e);
    }
    Ok(QueryResult::Command {
        tag: "CREATE TABLE".to_string(),
        rows_affected: 0,
    })
}

fn remove_table_everywhere(engine: &crate::Engine, handle: &TableHandle) -> Result<()> {
    if !handle.is_in_memory() {
        if let Some(root) = engine.backend().root() {
            let root = root.to_path_buf();
            handle.remove_disk_partitions(&root)?;
        }
    }
    engine.remove_table(handle.name());
    Ok(())
}

fn execute_drop(engine: &crate::Engine, names: &[String], if_exists: bool) -> Result<QueryResult> {
    for name in names {
        match engine.lookup_table(name) {
            Ok(handle) => remove_table_everywhere(engine, &handle)?,
            Err(Error::TableNotFound(_)) if if_exists => {}
            Err(e) => return Err(e),
        }
    }
    Ok(QueryResult::Command {
        tag: "DROP TABLE".to_string(),
        rows_affected: 0,
    })
}

// ---------------------------------------------------------------------------
// Phase 7b: typed ingest builder + shared append path
// ---------------------------------------------------------------------------

/// One scalar input value for the typed ingest builder (INSERT fast
/// path, COPY). Borrows text where the source allows it so numeric
/// columns never allocate; symbol columns clone at push time.
#[derive(Debug, Clone)]
pub(crate) enum RawScalar<'a> {
    Null,
    Bool(bool),
    Long(i64),
    Float(f64),
    Timestamp(i64),
    Text(&'a str),
    OwnedText(String),
    /// Exact decimal (owned; expression/COPY-decoded values).
    Numeric(Decimal),
}

impl<'a> RawScalar<'a> {
    pub(crate) fn from_value(v: &'a Value) -> Self {
        match v {
            Value::Null => RawScalar::Null,
            Value::Bool(b) => RawScalar::Bool(*b),
            Value::Long(n) => RawScalar::Long(*n),
            Value::Float(f) => RawScalar::Float(*f),
            Value::Text(s) => RawScalar::Text(s.as_str()),
            Value::Timestamp(ns) => RawScalar::Timestamp(*ns),
            Value::Numeric(d) => RawScalar::Numeric(d.clone()),
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            RawScalar::Null => "null",
            RawScalar::Bool(_) => "boolean",
            RawScalar::Long(_) => "long",
            RawScalar::Float(_) => "double",
            RawScalar::Text(_) | RawScalar::OwnedText(_) => "text",
            RawScalar::Timestamp(_) => "timestamp",
            RawScalar::Numeric(_) => "numeric",
        }
    }

    fn as_str(&self) -> Option<&str> {
        match self {
            RawScalar::Text(s) => Some(s),
            RawScalar::OwnedText(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Text rendering matching `Value::to_text` (used when a non-text
    /// scalar lands in a symbol/text column, as the old cast path did).
    fn to_text_string(&self) -> String {
        match self {
            RawScalar::Null => String::new(),
            RawScalar::Bool(b) => if *b { "t" } else { "f" }.to_string(),
            RawScalar::Long(v) => v.to_string(),
            RawScalar::Float(f) => format_float(*f),
            RawScalar::Timestamp(ns) => format_timestamp_ns(*ns),
            RawScalar::Text(s) => (*s).to_string(),
            RawScalar::OwnedText(s) => s.clone(),
            RawScalar::Numeric(d) => d.to_display_string(),
        }
    }
}

/// Materialise a column default as an owned scalar for omission
/// fill (design §4.1). Symbol defaults own their text.
fn default_raw_scalar(default: &ColumnDefault) -> RawScalar<'static> {
    match default {
        ColumnDefault::Bool(b) => RawScalar::Bool(*b),
        ColumnDefault::Short(n) => RawScalar::Long(*n as i64),
        ColumnDefault::Int(n) => RawScalar::Long(*n as i64),
        ColumnDefault::Long(n) => RawScalar::Long(*n),
        ColumnDefault::Real(f) => RawScalar::Float(*f as f64),
        ColumnDefault::Float(f) => RawScalar::Float(*f),
        ColumnDefault::Timestamp(ns) => RawScalar::Timestamp(*ns),
        ColumnDefault::Symbol(s) => RawScalar::OwnedText(s.clone()),
        ColumnDefault::Numeric(d) => RawScalar::Numeric(d.clone()),
        // Serial defaults are allocated by `PartitionedColumns::push_row`
        // with the leader's sequence allocator; this fallback is never
        // used for a serial column (it could become a timestamp only if a
        // serial type were designated, which is impossible).
        ColumnDefault::NextVal(_) => RawScalar::Null,
    }
}

/// Widen a stored short to the executor's `i64` scratch
/// representation, mapping the NULL sentinel across.
fn widen_short(x: i16) -> i64 {
    if x == SHORT_NULL {
        LONG_NULL
    } else {
        x as i64
    }
}

/// [`widen_short`] for stored ints.
fn widen_int(x: i32) -> i64 {
    if x == INT_NULL {
        LONG_NULL
    } else {
        x as i64
    }
}

fn parse_bool_text(t: &str) -> Option<bool> {
    match t.trim().to_ascii_lowercase().as_str() {
        "t" | "true" | "1" | "yes" | "y" | "on" => Some(true),
        "f" | "false" | "0" | "no" | "n" | "off" => Some(false),
        _ => None,
    }
}

pub(crate) fn empty_column(ty: ColumnType) -> ColumnData {
    match ty {
        ColumnType::Bool => ColumnData::Bool(Vec::new()),
        ColumnType::Short => ColumnData::Short(Vec::new()),
        ColumnType::Int => ColumnData::Int(Vec::new()),
        ColumnType::Long => ColumnData::Long(Vec::new()),
        ColumnType::Real => ColumnData::Real(Vec::new()),
        ColumnType::Float => ColumnData::Float(Vec::new()),
        ColumnType::Symbol => ColumnData::SymbolStr(Vec::new()),
        ColumnType::Timestamp => ColumnData::Timestamp(Vec::new()),
        // Tier unknown without the typmod; callers with a column
        // definition use `empty_column_for_def`. This placeholder is
        // only reached for non-schema scratch columns.
        ColumnType::Numeric => ColumnData::Numeric8(Vec::new()),
    }
}

/// [`empty_column`] for a full column definition: picks the numeric
/// tier from the typmod (precision ≤ 18 → 8-byte coefficients).
pub(crate) fn empty_column_for_def(def: &ColumnDef) -> ColumnData {
    if def.ty == ColumnType::Numeric {
        return match def.precision() {
            Some(p) if p >= 19 => ColumnData::Numeric16(Vec::new()),
            _ => ColumnData::Numeric8(Vec::new()),
        };
    }
    empty_column(def.ty)
}

/// Exact-decimal view of an ingest scalar (`None` for SQL NULL).
/// Text parses per PG `numeric_in`; bool/timestamp are type errors.
fn raw_to_decimal(v: &RawScalar<'_>) -> Result<Option<Decimal>> {
    Ok(match v {
        RawScalar::Null => None,
        RawScalar::Long(n) => Some(Decimal::from_i64(*n)),
        RawScalar::Float(f) => Some(Decimal::from_f64(*f)),
        RawScalar::Numeric(d) => Some(d.clone()),
        RawScalar::Text(_) | RawScalar::OwnedText(_) => {
            Some(Decimal::parse(v.as_str().unwrap_or_default())?)
        }
        RawScalar::Bool(_) => {
            return Err(Error::TypeError(
                "cannot insert boolean into NUMERIC column".into(),
            ))
        }
        RawScalar::Timestamp(_) => {
            return Err(Error::TypeError(
                "cannot insert timestamp into NUMERIC column".into(),
            ))
        }
    })
}

fn push_numeric8(out: &mut Vec<i64>, def: &ColumnDef, v: &RawScalar<'_>) -> Result<()> {
    match raw_to_decimal(v)? {
        None => out.push(NUMERIC8_NULL),
        Some(d) => match d.to_fixed_coeff(def.typmod)? {
            FixedCoeff::F8(c) => out.push(c),
            FixedCoeff::F16(_) => return Err(Error::Overflow("numeric field overflow".into())),
        },
    }
    Ok(())
}

fn push_numeric16(out: &mut Vec<i128>, def: &ColumnDef, v: &RawScalar<'_>) -> Result<()> {
    match raw_to_decimal(v)? {
        None => out.push(NUMERIC16_NULL),
        Some(d) => match d.to_fixed_coeff(def.typmod)? {
            FixedCoeff::F16(c) => out.push(c),
            FixedCoeff::F8(c) => out.push(i128::from(c)),
        },
    }
    Ok(())
}

/// Convert one scalar into the typed column vector for `def`,
/// mirroring the old `coerce_for_column` + storage-builder semantics.
pub(crate) fn push_typed(col: &mut ColumnData, def: &ColumnDef, v: &RawScalar<'_>) -> Result<()> {
    match (def.ty, col) {
        (ColumnType::Bool, ColumnData::Bool(out)) => match v {
            RawScalar::Null => {
                return Err(Error::TypeError(format!(
                    "cannot insert NULL into BOOLEAN column {:?}",
                    def.name
                )))
            }
            RawScalar::Bool(b) => out.push(u8::from(*b)),
            RawScalar::Long(n) => out.push(u8::from(*n != 0)),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default();
                match parse_bool_text(t) {
                    Some(b) => out.push(u8::from(b)),
                    None => {
                        return Err(Error::TypeError(format!(
                            "invalid boolean literal: {:?}",
                            t.trim().to_ascii_lowercase()
                        )))
                    }
                }
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into BOOLEAN column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        // Integer targets (Short/Int/Long) share one shape. The
        // `checked_*` calls enforce design §5.1 on this write path:
        // a genuine minimum value (or anything out of range) is
        // `22003`, never a silent NULL; only `RawScalar::Null`
        // writes the sentinel.
        (ColumnType::Short, ColumnData::Short(out)) => match v {
            RawScalar::Null => out.push(SHORT_NULL),
            RawScalar::Long(n) => out.push(checked_short(*n)?),
            RawScalar::Float(f) => out.push(checked_short(float_to_i64_round(*f)?)?),
            RawScalar::Numeric(d) => out.push(checked_short(decimal_to_i64_round(d)?)?),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default().trim();
                match t.parse::<i64>() {
                    Ok(n) => out.push(checked_short(n)?),
                    Err(_) => {
                        return Err(Error::TypeError(format!("invalid smallint literal: {t:?}")))
                    }
                }
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into SMALLINT column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        (ColumnType::Int, ColumnData::Int(out)) => match v {
            RawScalar::Null => out.push(INT_NULL),
            RawScalar::Long(n) => out.push(checked_int(*n)?),
            RawScalar::Float(f) => out.push(checked_int(float_to_i64_round(*f)?)?),
            RawScalar::Numeric(d) => out.push(checked_int(decimal_to_i64_round(d)?)?),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default().trim();
                match t.parse::<i64>() {
                    Ok(n) => out.push(checked_int(n)?),
                    Err(_) => {
                        return Err(Error::TypeError(format!("invalid integer literal: {t:?}")))
                    }
                }
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into INTEGER column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        (ColumnType::Long, ColumnData::Long(out)) => match v {
            RawScalar::Null => out.push(LONG_NULL),
            RawScalar::Long(n) => out.push(checked_long(*n)?),
            RawScalar::Float(f) => out.push(checked_long(float_to_i64_round(*f)?)?),
            RawScalar::Numeric(d) => out.push(checked_long(decimal_to_i64_round(d)?)?),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default().trim();
                match t.parse::<i64>() {
                    Ok(n) => out.push(checked_long(n)?),
                    Err(_) => return Err(Error::TypeError(format!("invalid long literal: {t:?}"))),
                }
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into LONG column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        (ColumnType::Real, ColumnData::Real(out)) => match v {
            RawScalar::Null => out.push(REAL_NULL),
            RawScalar::Float(f) => out.push(if f.is_nan() { REAL_NULL } else { *f as f32 }),
            RawScalar::Long(n) => out.push(*n as f32),
            RawScalar::Numeric(d) => {
                let f = d.to_f64() as f32;
                out.push(if f.is_nan() { REAL_NULL } else { f })
            }
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default().trim();
                match t.parse::<f32>() {
                    Ok(f) => out.push(if f.is_nan() { REAL_NULL } else { f }),
                    Err(_) => return Err(Error::TypeError(format!("invalid real literal: {t:?}"))),
                }
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into REAL column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        (ColumnType::Float, ColumnData::Float(out)) => match v {
            RawScalar::Null => out.push(FLOAT_NULL),
            RawScalar::Float(f) => out.push(*f),
            RawScalar::Long(n) => out.push(*n as f64),
            RawScalar::Numeric(d) => out.push(d.to_f64()),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default().trim();
                match t.parse::<f64>() {
                    Ok(f) => out.push(f),
                    Err(_) => {
                        return Err(Error::TypeError(format!("invalid double literal: {t:?}")))
                    }
                }
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into DOUBLE column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        (ColumnType::Symbol, ColumnData::SymbolStr(out)) => match v {
            RawScalar::Null => out.push(None),
            RawScalar::Text(t) => out.push(Some((*t).to_string())),
            RawScalar::OwnedText(s) => out.push(Some(s.clone())),
            _ => out.push(Some(v.to_text_string())),
        },
        (ColumnType::Timestamp, ColumnData::Timestamp(out)) => match v {
            RawScalar::Null => out.push(TIMESTAMP_NULL),
            RawScalar::Timestamp(ns) => out.push(*ns),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                out.push(parse_timestamp_ns(v.as_str().unwrap_or_default())?)
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into TIMESTAMP column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        // Fixed-tier numeric targets (§5.3): the typmod round+check
        // happens in `to_fixed_coeff`; specials overflow here (the
        // fixed tiers have no special encoding until the variable
        // tier, documented deviation).
        (ColumnType::Numeric, ColumnData::Numeric8(out)) => push_numeric8(out, def, v)?,
        (ColumnType::Numeric, ColumnData::Numeric16(out)) => push_numeric16(out, def, v)?,
        (ColumnType::Numeric, _) => {
            return Err(Error::Unsupported(format!(
                "cannot insert into NUMERIC column {:?} (variable tier, task N6)",
                def.name
            )))
        }
        _ => {
            return Err(Error::TypeError(format!(
                "internal: column {:?} type mismatch in typed ingest",
                def.name
            )))
        }
    }
    Ok(())
}

fn column_len(col: &ColumnData) -> usize {
    match col {
        ColumnData::Bool(v) => v.len(),
        ColumnData::Short(v) => v.len(),
        ColumnData::Int(v) => v.len(),
        ColumnData::Long(v) => v.len(),
        ColumnData::Real(v) => v.len(),
        ColumnData::Float(v) => v.len(),
        ColumnData::SymbolStr(v) => v.len(),
        ColumnData::Symbol(v) => v.len(),
        ColumnData::Timestamp(v) => v.len(),
        ColumnData::Numeric8(v) => v.len(),
        ColumnData::Numeric16(v) => v.len(),
    }
}

fn truncate_column(col: &mut ColumnData, len: usize) {
    match col {
        ColumnData::Bool(v) => v.truncate(len),
        ColumnData::Short(v) => v.truncate(len),
        ColumnData::Int(v) => v.truncate(len),
        ColumnData::Long(v) => v.truncate(len),
        ColumnData::Real(v) => v.truncate(len),
        ColumnData::Float(v) => v.truncate(len),
        ColumnData::SymbolStr(v) => v.truncate(len),
        ColumnData::Symbol(v) => v.truncate(len),
        ColumnData::Timestamp(v) => v.truncate(len),
        ColumnData::Numeric8(v) => v.truncate(len),
        ColumnData::Numeric16(v) => v.truncate(len),
    }
}

/// Accumulates rows into per-date typed columns for one table.
/// Rows are supplied in target-column order; untargeted schema
/// columns receive NULL sentinels. All validation happens here,
/// before anything is appended or logged.
pub(crate) struct PartitionedColumns {
    schema: Vec<ColumnDef>,
    /// schema index -> target position (None = not targeted).
    target_map: Vec<Option<usize>>,
    target_count: usize,
    designated: Option<usize>,
    ordered_dates: Vec<Date>,
    by_date: BTreeMap<Date, Vec<ColumnData>>,
    total_rows: u64,
    /// Leader sequence allocator for serial default substitution. `None`
    /// on builders that cannot allocate (unit tests, in-memory scratch).
    sequences: Option<Arc<SequenceAllocator>>,
    /// Optional schema-order RETURNING capture. Defaults (notably serial
    /// `nextval`) are resolved inside `push_row`, so the returned values
    /// must be captured there rather than from the caller's input row.
    capture: Option<Vec<ColumnData>>,
}

impl PartitionedColumns {
    pub(crate) fn new_with_sequences(
        schema: Vec<ColumnDef>,
        target_indexes: &[usize],
        designated: Option<usize>,
        sequences: Option<Arc<SequenceAllocator>>,
    ) -> Self {
        let mut target_map = vec![None; schema.len()];
        for (pos, &idx) in target_indexes.iter().enumerate() {
            if idx < target_map.len() {
                target_map[idx] = Some(pos);
            }
        }
        PartitionedColumns {
            target_count: target_indexes.len(),
            schema,
            target_map,
            designated,
            ordered_dates: Vec::new(),
            by_date: BTreeMap::new(),
            total_rows: 0,
            sequences,
            capture: None,
        }
    }

    /// Capture the materialised (default-resolved) row of every subsequent
    /// push, in schema order, for `INSERT ... RETURNING`.
    pub(crate) fn enable_returning_capture(&mut self) {
        if self.capture.is_none() {
            self.capture = Some(self.schema.iter().map(empty_column_for_def).collect());
        }
    }

    /// Take the captured RETURNING columns (empty when capture was off).
    pub(crate) fn take_returning_capture(&mut self) -> Vec<ColumnData> {
        self.capture.take().unwrap_or_default()
    }

    pub(crate) fn total_rows(&self) -> u64 {
        self.total_rows
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.total_rows == 0
    }

    /// Returns (partition date, parsed designated-timestamp ns when
    /// the scalar was textual/timestamp, so `push_row` need not parse
    /// the timestamp column a second time).
    fn partition_date(&self, row: &[RawScalar<'_>]) -> Result<(Date, Option<i64>)> {
        match self.designated {
            Some(didx) => {
                let targeted = self
                    .target_map
                    .get(didx)
                    .copied()
                    .flatten()
                    .and_then(|pos| row.get(pos));
                // An untargeted designated column falls back to its
                // schema default for routing (design §4.1 omission
                // fill); an explicitly targeted NULL still errors.
                let default_owned = if targeted.is_none() {
                    self.schema
                        .get(didx)
                        .and_then(|def| def.default.as_ref())
                        .map(default_raw_scalar)
                } else {
                    None
                };
                let scalar: &RawScalar<'_> = targeted
                    .or(default_owned.as_ref())
                    .unwrap_or(&RawScalar::Null);
                match scalar {
                    RawScalar::Null => Err(Error::TypeError(
                        "cannot insert NULL into the designated timestamp column".into(),
                    )),
                    RawScalar::Timestamp(ns) => Ok((date_of_timestamp_ns(*ns)?, Some(*ns))),
                    RawScalar::Text(t) => {
                        let ns = parse_timestamp_ns(t)?;
                        Ok((date_of_timestamp_ns(ns)?, Some(ns)))
                    }
                    RawScalar::OwnedText(t) => {
                        let ns = parse_timestamp_ns(t)?;
                        Ok((date_of_timestamp_ns(ns)?, Some(ns)))
                    }
                    other => Err(Error::TypeError(format!(
                        "designated timestamp column has a {} value",
                        other.kind()
                    ))),
                }
            }
            None => Ok((Date::new(1970, 1, 1)?, None)),
        }
    }

    pub(crate) fn push_row(&mut self, row: &[RawScalar<'_>]) -> Result<()> {
        if row.len() != self.target_count {
            return Err(Error::TypeError(format!(
                "INSERT supplies {} values for {} target columns",
                row.len(),
                self.target_count
            )));
        }
        let (date, ts_ns) = self.partition_date(row)?;
        let cols = match self.by_date.get_mut(&date) {
            Some(cols) => cols,
            None => {
                self.ordered_dates.push(date);
                let cols: Vec<ColumnData> = self.schema.iter().map(empty_column_for_def).collect();
                self.by_date.insert(date, cols);
                self.by_date.get_mut(&date).expect("just inserted")
            }
        };
        // Per-row atomicity: COPY keeps one builder across chunks and
        // flushes the complete rows buffered before a bad row, so a
        // row that fails mid-push must roll back the columns already
        // pushed for it (otherwise column lengths desync and the
        // flushed batch appends a torn row).
        // All columns share one length between rows (the invariant
        // this rollback restores), so a single base length suffices.
        let base_len = cols.first().map_or(0, column_len);
        let capture_base_len = self
            .capture
            .as_ref()
            .map(|c| c.first().map_or(0, column_len))
            .unwrap_or(0);
        let mut push_result: Result<()> = Ok(());
        for (idx, def) in self.schema.iter().enumerate() {
            // Reuse the timestamp parsed for partition routing.
            if self.designated == Some(idx) {
                if let Some(ns) = ts_ns {
                    if let ColumnData::Timestamp(out) = &mut cols[idx] {
                        out.push(ns);
                        // The designated column takes this fast path and
                        // `continue`s below, so mirror the value into the
                        // RETURNING capture too or its columns desync.
                        if let Some(rc) = self.capture.as_mut() {
                            if let ColumnData::Timestamp(cap) = &mut rc[idx] {
                                cap.push(ns);
                            }
                        }
                        continue;
                    }
                }
            }
            // Omission fill (design §4.1): an untargeted column takes
            // its schema default when it has one, else the NULL
            // sentinel — the single point covering VALUES column
            // lists, fast INSERT, executemany and COPY subsets.
            // A serial default is special: the leader allocates a
            // concrete value here, before rows are materialised/logged
            // (design §10.3). An explicit NULL into a serial column is
            // rejected at ingest (decision D9, SQLSTATE 23502).
            let is_serial = matches!(def.default, Some(ColumnDefault::NextVal(_)));
            let (default_owned, use_row) = match self.target_map[idx] {
                Some(_) => (None, true),
                None => match &def.default {
                    Some(ColumnDefault::NextVal(seq_id)) => match &self.sequences {
                        Some(alloc) => match alloc.next_value(*seq_id, def.ty) {
                            Ok(v) => (Some(RawScalar::Long(v)), false),
                            Err(e) => {
                                push_result = Err(e);
                                break;
                            }
                        },
                        // A builder without an allocator (unit-test
                        // scratch) fills NULL; production builders always
                        // carry the engine's allocator.
                        None => (Some(RawScalar::Null), false),
                    },
                    other => (other.as_ref().map(default_raw_scalar), false),
                },
            };
            let scalar: &RawScalar<'_> = if use_row {
                let pos = self.target_map[idx].expect("use_row");
                if is_serial && matches!(row[pos], RawScalar::Null) {
                    push_result = Err(Error::NotNull(format!(
                        "null value in column {:?} violates not-null constraint",
                        def.name
                    )));
                    break;
                }
                &row[pos]
            } else {
                default_owned.as_ref().unwrap_or(&RawScalar::Null)
            };
            if let Err(e) = push_typed(&mut cols[idx], def, scalar) {
                push_result = Err(e);
                break;
            }
            // Capture the SAME resolved scalar that was just stored: an
            // omitted serial column's allocated id lives only in `scalar`
            // here, so a separate capture from the caller's input would
            // return NULL for it.
            if let Some(rc) = self.capture.as_mut() {
                if let Err(e) = push_typed(&mut rc[idx], def, scalar) {
                    push_result = Err(e);
                    break;
                }
            }
        }
        if let Err(e) = push_result {
            for col in cols.iter_mut() {
                truncate_column(col, base_len);
            }
            if let Some(rc) = self.capture.as_mut() {
                for col in rc.iter_mut() {
                    truncate_column(col, capture_base_len);
                }
            }
            return Err(e);
        }
        self.total_rows += 1;
        Ok(())
    }

    /// Snapshot lengths for [`Self::rollback`]: total rows, the
    /// ordered-date count, and each existing partition's base
    /// column length (all columns of a partition share one length
    /// between rows — see `push_row`).
    pub(crate) fn checkpoint(&self) -> (u64, usize, Vec<(Date, usize)>) {
        (
            self.total_rows,
            self.ordered_dates.len(),
            self.by_date
                .iter()
                .map(|(&d, cols)| (d, cols.first().map_or(0, column_len)))
                .collect(),
        )
    }

    /// Undo every row pushed since `checkpoint` (coalesced
    /// executemany building directly into the accumulator: a
    /// failing execute must leave only the committed prefix).
    pub(crate) fn rollback(&mut self, cp: (u64, usize, Vec<(Date, usize)>)) {
        let (total, dates_len, lens) = cp;
        self.total_rows = total;
        let dropped: Vec<Date> = self.ordered_dates.drain(dates_len..).collect();
        for d in dropped {
            self.by_date.remove(&d);
        }
        for (date, len) in lens {
            if let Some(cols) = self.by_date.get_mut(&date) {
                for col in cols.iter_mut() {
                    truncate_column(col, len);
                }
            }
        }
        if let Some(rc) = self.capture.as_mut() {
            for col in rc.iter_mut() {
                truncate_column(col, total as usize);
            }
        }
    }

    /// Drain the accumulated partitions in first-seen date order.
    pub(crate) fn take_partitions(&mut self) -> Vec<(Date, Vec<ColumnData>)> {
        let dates = std::mem::take(&mut self.ordered_dates);
        self.total_rows = 0;
        dates
            .into_iter()
            .filter_map(|d| self.by_date.remove(&d).map(|cols| (d, cols)))
            .collect()
    }
}

/// Resolve INSERT target columns against a schema (shared by the old
/// planner path and the fast literal path).
pub(crate) fn resolve_target_indexes(
    schema: &[ColumnDef],
    target_columns: Option<&[String]>,
) -> Result<Vec<usize>> {
    match target_columns {
        Some(columns) => {
            let mut indexes = Vec::with_capacity(columns.len());
            let mut seen = HashSet::new();
            for name in columns {
                let idx = schema
                    .iter()
                    .position(|c| c.name == *name || c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| Error::UnknownColumn(name.clone()))?;
                if !seen.insert(idx) {
                    return Err(Error::TypeError(format!(
                        "column {name:?} listed twice in INSERT"
                    )));
                }
                indexes.push(idx);
            }
            Ok(indexes)
        }
        None => Ok((0..schema.len()).collect()),
    }
}

/// Append partitioned typed columns through the one shared path:
/// sealed-partition refusal, then (in replication order) Raft
/// pipelined propose, manual WAL batch log+apply+ack, or a direct
/// standalone append. Returns rows appended.
///
/// Cancellation / point of no return: `cancel` is honoured only
/// *before* anything is logged, proposed or appended — at entry,
/// while waiting for the manual-replication write lock, and again
/// just before the WAL batch is logged / the Raft pipeline is
/// submitted. The moment a write is WAL-logged, Raft-proposed or
/// the first standalone partition is appended, the statement is
/// past the point of cancellation: the append runs to completion
/// (success, or the replication layer's outcome-unknown error) so
/// a cancel can never leave a partially applied or partially
/// logged statement. Callers therefore check the token while
/// *building* the rows (all in memory, no side effects) and rely
/// on the entry check here as the last pre-append gate.
pub(crate) fn append_partitioned(
    engine: &crate::Engine,
    handle: &TableHandle,
    partitions: Vec<(Date, Vec<ColumnData>)>,
    cancel: Option<&CancelToken>,
) -> Result<u64> {
    check_token(cancel)?;
    if partitions.is_empty() {
        return Ok(0);
    }
    for (date, _) in &partitions {
        if handle.is_closed(*date) {
            return Err(Error::PartitionClosed(*date));
        }
    }
    // Reject newline-bearing symbols before anything is logged:
    // WAL/Raft encoding refuses them, and the on-disk dictionary is
    // line-based, so this is the one statement-level validation the
    // builders do not already perform.
    for (_, columns) in &partitions {
        for col in columns {
            if let ColumnData::SymbolStr(values) = col {
                if let Some(bad) = values
                    .iter()
                    .flatten()
                    .find(|s| s.contains('\n') || s.contains('\r'))
                {
                    return Err(Error::InvalidSymbol(bad.clone()));
                }
            }
        }
    }
    let total_rows: u64 = partitions
        .iter()
        .map(|(_, cols)| cols.first().map_or(0, ColumnData::len) as u64)
        .sum();
    if total_rows == 0 {
        return Ok(0);
    }
    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            // Pre-proposal gate (again inside `raft_append_partitioned`):
            // after `pipeline_submit` the write is committed to the
            // Raft log and no longer cancellable.
            check_token(cancel)?;
            return raft_append_partitioned(engine, &rt, &state, handle, partitions, cancel)
                .map(|_| total_rows);
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        // A streaming COPY lands only segment files, never live
        // files, so INSERTs never wait for it. The repl write lock
        // serializes reservation against COPY commit merges (which
        // apply under the same lock).
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        check_token(cancel)?;
        // Fresh-handle schema recheck (design §5.2): under the repl
        // write lock no ALTER/Rename apply can interleave, so a
        // handle superseded since statement start (schema/cluster/
        // version moved) fails SchemaChanged here instead of
        // logging a poison Append the apply layer would have to
        // discard. Reserve against the fresh handle.
        let fresh = engine.lookup_table(handle.name())?;
        if fresh.schema() != handle.schema()
            || fresh.cluster_by() != handle.cluster_by()
            || fresh.schema_version() != handle.schema_version()
        {
            return Err(Error::SchemaChanged(format!(
                "table {:?} schema changed; retry the statement",
                handle.name()
            )));
        }
        let handle = fresh.as_ref();
        let mut entries: Vec<crate::repl::RecordKind> = Vec::with_capacity(partitions.len());
        for (date, columns) in &partitions {
            // Positional reservation reads the PHYSICAL count: under
            // the repl write lock held here it equals the visible
            // count, but physical stays correct even if a prior
            // failed apply left an unpublished tail behind.
            let start_row = handle.physical_row_count_for_date(*date)? as u64;
            entries.push(crate::repl::RecordKind::Append {
                table: handle.name().to_string(),
                date: *date,
                start_row,
                columns: columns.clone(),
            });
        }
        if !entries.is_empty() {
            let rec = engine.log_and_apply_batch_locked(entries)?;
            engine.wait_ack_mode(rec.seq)?;
        }
        return Ok(total_rows);
    }

    // Atomic visibility (§3.6): hold the table commit lock for the
    // whole statement, capture each partition's pre-statement
    // visible count, append every partition WITHOUT publishing,
    // then publish all partitions together. Readers acquire the
    // publish-read lock per query (grouped), so they observe either
    // the pre-statement watermarks or the published ones — never a
    // prefix of this statement. A mid-loop failure truncates every
    // successfully appended partition back to its pre-statement visible
    // count (physical rollback, watermark untouched) and reports the
    // original error; a failed rollback is outcome-unknown.
    //
    // Streaming COPYs touch only segment files; the commit lock
    // serializes against the short commit merge+publish window.
    let _commit = handle.commit_guard();
    // An ALTER/RENAME swap retires this handle while holding the SAME
    // commit lock (design §2.5). If the swap landed between statement
    // planning and lock acquisition, no byte of this statement has been
    // written yet — fail retryably before any append instead of failing
    // mid-loop and dragging an impossible rollback behind it.
    if handle.is_retired() {
        return Err(Error::SchemaChanged(format!(
            "table {:?} schema changed; retry the statement",
            handle.name()
        )));
    }
    let mut pre_visible: std::collections::HashMap<Date, usize> = std::collections::HashMap::new();
    for (date, _) in &partitions {
        if !pre_visible.contains_key(date) {
            pre_visible.insert(*date, handle.row_count_for_date(*date)?);
        }
    }
    // A failure below truncates this statement's partitions by
    // position, so none of them may be sealed (permuted) meanwhile.
    // Only a statement spanning several dates can do that to itself:
    // its append to a newer date auto-seals the older ones.
    let held_dates: Vec<Date> = if partitions.len() > 1 {
        partitions.iter().map(|(date, _)| *date).collect()
    } else {
        Vec::new()
    };
    for date in &held_dates {
        handle.set_auto_seal_hold(*date, true);
    }
    let mem_symbols = engine.mem_symbols();
    let mut publish_targets: Vec<(Date, usize)> = Vec::with_capacity(partitions.len());
    for (date, columns) in partitions {
        match handle.append_columns_data(date, columns, mem_symbols.as_deref()) {
            Ok(appended) => {
                let before = pre_visible[&date];
                publish_targets.push((date, before + appended));
            }
            Err(e) => {
                let mut rollback_err: Option<Error> = None;
                // Only partitions that were actually appended need
                // rolling back. `touched` also contains the partition
                // whose append just failed (nothing written there, and
                // an ALTER may already have rewritten its on-disk
                // schema, making a rollback fail spuriously).
                for (done_date, _) in publish_targets.iter().rev() {
                    let keep = pre_visible[done_date] as u64;
                    if let Err(rb) = handle.truncate_partition_date(*done_date, keep) {
                        if rollback_err.is_none() {
                            rollback_err = Some(rb);
                        }
                    }
                }
                for date in &held_dates {
                    handle.set_auto_seal_hold(*date, false);
                }
                return Err(match rollback_err {
                    Some(rb) => Error::OutcomeUnknown(format!(
                        "standalone append failed ({e}); rollback to pre-statement \
                         row counts also failed ({rb}); outcome unknown"
                    )),
                    None => e,
                });
            }
        }
    }
    // ONE publish-write hold for the whole statement (see
    // `TableHandle::publish_visible_batch`).
    handle.publish_visible_batch(&publish_targets);
    for date in &held_dates {
        handle.set_auto_seal_hold(*date, false);
    }
    // Run the seal the hold postponed: nothing can roll back now.
    if let Some(newest) = held_dates.iter().max() {
        handle.auto_seal_older(*newest);
    }
    Ok(total_rows)
}

/// Raft leader append of partitioned typed columns, pipelined
/// (Phase 7b): reserve positional `start_row`s and enqueue the
/// write under the pipeline submit lock (so Raft log order equals
/// reservation order — the SM applies appends positionally), then
/// await THIS write's commit+apply reply WITHOUT holding any lock,
/// letting concurrent writers' commits overlap. Commit-before-apply
/// is unchanged: the reply only arrives after the entry commits and
/// the leader SM applies it, and we additionally wait for
/// `applied >= log_idx + 1` before reporting success. Any failure
/// after reservation poisons the pipeline (see
/// `RaftRuntime::pipeline_complete`); the next reserver drains and
/// reseeds counters from the fully-applied log.
#[cfg(feature = "server")]
fn raft_append_partitioned(
    engine: &crate::Engine,
    rt: &crate::repl::raft::RaftRuntime,
    state: &crate::repl::state::ReplState,
    handle: &TableHandle,
    partitions: Vec<(Date, Vec<ColumnData>)>,
    cancel: Option<&CancelToken>,
) -> Result<u64> {
    rt.ensure_leader_for_write()?;
    let table_name = handle.name().to_string();
    let mut keys_spec: Vec<(String, Date, u64)> = Vec::with_capacity(partitions.len());
    let mut total: u64 = 0;
    for (date, columns) in &partitions {
        let rows = columns.first().map_or(0, ColumnData::len) as u64;
        total += rows;
        keys_spec.push((table_name.clone(), *date, rows));
    }
    let keys: Vec<(String, Date)> = keys_spec.iter().map(|(t, d, _)| (t.clone(), *d)).collect();
    // No token waits: a streaming COPY never touches live files.
    // The submit lock serializes reservation against COPY chunk
    // submits and the commit barrier.
    let prof_submit = crate::repl::raft::RaftProfileTimer::new();
    let rx = {
        rt.ensure_leader_for_write()?;
        check_token(cancel)?;
        let _submit = rt.lock_pipeline_submit();
        // Fresh-handle schema recheck BEFORE reserving (design
        // §5.2): a handle superseded by an ALTER since statement
        // start fails SchemaChanged here — reserving/logging would
        // otherwise land a poison Append that apply discards
        // (silently dropping the leader's own rows). Checked under
        // the submit lock so reservation order == log order holds
        // for the check too.
        {
            let fresh = engine.lookup_table(&table_name)?;
            if fresh.schema() != handle.schema()
                || fresh.cluster_by() != handle.cluster_by()
                || fresh.schema_version() != handle.schema_version()
            {
                return Err(Error::SchemaChanged(format!(
                    "table {table_name:?} schema changed; retry the statement"
                )));
            }
        }
        let starts = rt.pipeline_reserve(state, &keys_spec, &|_t, d| {
            // Positional reservation is physical (see the manual
            // branch in `append_partitioned`).
            handle.physical_row_count_for_date(d).map(|n| n as u64)
        })?;
        let mut entries: Vec<crate::repl::RecordKind> = Vec::with_capacity(partitions.len());
        for ((date, columns), start_row) in partitions.into_iter().zip(starts) {
            entries.push(crate::repl::RecordKind::Append {
                table: table_name.clone(),
                date,
                start_row,
                columns,
            });
        }
        match rt.pipeline_submit(entries) {
            Ok(rx) => rx,
            Err(e) => {
                rt.pipeline_complete(&keys, false);
                return Err(e);
            }
        }
        // `_submit` drops here: reservation + bridge enqueue were
        // atomic w.r.t. other pipelined writers, so log order ==
        // reservation order. The commit/apply wait below holds no lock.
    };
    prof_submit.record(crate::repl::raft::RAFT_PROFILE_ENGINE_SUBMIT);
    let prof_await = crate::repl::raft::RaftProfileTimer::new();
    let reply_res = rt.await_pipeline_reply(rx);
    prof_await.record(crate::repl::raft::RAFT_PROFILE_ENGINE_AWAIT_REPLY);
    let log_idx = match reply_res {
        Ok(idx) => idx,
        Err(e) => {
            rt.pipeline_complete(&keys, false);
            return Err(e);
        }
    };
    // Commit-before-apply, made explicit on our side too: do not
    // report success (or release the reservation as reusable) until
    // the leader SM has applied this entry.
    let prof_applied = crate::repl::raft::RaftProfileTimer::new();
    let applied_ok = state.wait_for_seq(log_idx + 1, std::time::Duration::from_secs(65));
    prof_applied.record(crate::repl::raft::RAFT_PROFILE_ENGINE_WAIT_APPLIED);
    if !applied_ok {
        rt.pipeline_complete(&keys, false);
        return Err(Error::OutcomeUnknown(format!(
            "raft entry {log_idx} committed but not yet applied on this leader; \
             outcome unknown — re-read the linearizable count before retrying"
        )));
    }
    rt.pipeline_complete(&keys, true);
    Ok(total)
}

// ---------------------------------------------------------------------------
// Atomic COPY frontend (design §3, task A3; owner decision: INSERT
// priority): `CopyTxState` drives the TX substrate
// (`crate::sql::tx`) invisibly per chunk and publishes only at the
// single commit marker. The frontend emits `Segment` placement for
// disk tables only (mem tables keep the substrate's in-memory
// `InPlace` staging, which is likewise invisible until commit):
// streaming COPY writes never touch live files, never hold an
// append token, and never block INSERTs — INSERTs keep flowing
// into the same table+date while a COPY streams. Segment start
// rows are allocated at commit apply (deterministically, under
// the mode's commit serialisation), not by reservation while
// streaming. `NewPartition` is never emitted by the frontend.
// ---------------------------------------------------------------------------

use crate::repl::record::{
    RecordKind, TxPartitionChunk, TxPartitionCommit, TxPlacement, TxPurpose, TX_CHUNK_MAX_PAYLOAD,
};
use crate::sql::tx::{CopyJournal, TxOutcome, CURRENT_SCHEMA_VERSION};

/// Which commit-marker transport a COPY transaction uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CopyTxMode {
    Standalone,
    Manual,
    Raft,
}

/// Synchronous mode + role gate for a new COPY transaction (design
/// §3.4: fail before `CopyInResponse`, not at the first chunk).
pub(crate) fn copy_tx_mode(engine: &crate::Engine) -> Result<CopyTxMode> {
    if engine.is_read_only() {
        return Err(Error::ReadOnlyReplica(
            "writes rejected: engine opened read-only".into(),
        ));
    }
    if repl_wal_ready(engine)? {
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        #[cfg(feature = "server")]
        if let Some(rt) = engine.raft_runtime() {
            rt.ensure_leader_for_write()?;
            return Ok(CopyTxMode::Raft);
        }
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        Ok(CopyTxMode::Manual)
    } else {
        Ok(CopyTxMode::Standalone)
    }
}

struct CopyTxTrack {
    placement: TxPlacement,
    start_row: u64,
    rows: u64,
}

/// Frontend state for one atomic COPY transaction. Owned by
/// `CopyInState`; every method runs on the COPY feed thread except
/// `abort_on_drop`'s detached replicated abort.
pub(crate) struct CopyTxState {
    txid: u64,
    mode: CopyTxMode,
    table: String,
    chunk_seq: u64,
    begun: bool,
    resolved: bool,
    journal: Option<CopyJournal>,
    tracks: BTreeMap<Date, CopyTxTrack>,
    landed_rows: u64,
}

#[cfg(feature = "server")]
fn raft_propose_one(
    rt: &crate::repl::raft::RaftRuntime,
    state: &crate::repl::state::ReplState,
    entries: Vec<RecordKind>,
) -> Result<u64> {
    let rx = rt.pipeline_submit(entries)?;
    let idx = rt.await_pipeline_reply(rx)?;
    if !state.wait_for_seq(idx + 1, std::time::Duration::from_secs(65)) {
        return Err(Error::OutcomeUnknown(format!(
            "raft entry {idx} committed but not yet applied on this leader; \
             outcome unknown — re-read the row count before retrying"
        )));
    }
    Ok(idx)
}

/// Propose a `TX_ABORT` under the write gate + pipeline barrier
/// (owner decision, same discipline as the commit): the barrier
/// drains in-flight pipelined appends, waits for apply, and
/// clears reservation counters before the abort proposes.
#[cfg(feature = "server")]
fn raft_abort_tx(engine: &crate::Engine, txid: u64) -> Result<()> {
    let state = engine
        .replication()
        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
    let rt = engine
        .raft_runtime()
        .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
    let _gate = rt.lock_write_gate();
    let _barrier = rt.pipeline_barrier_begin(&state)?;
    raft_propose_one(&rt, &state, vec![RecordKind::TxAbort { txid }])?;
    Ok(())
}

/// Exact encoded size of one value in a `TX_CHUNK` column block
/// (mirrors `record::encode_columns`).
fn copy_row_bytes(columns: &[ColumnData], row: usize) -> usize {
    let mut total = 0usize;
    for col in columns {
        total += match col {
            ColumnData::Bool(_) => 1,
            ColumnData::Short(_) => 2,
            ColumnData::Long(_)
            | ColumnData::Float(_)
            | ColumnData::Timestamp(_)
            | ColumnData::Numeric8(_) => 8,
            ColumnData::Numeric16(_) => 16,
            ColumnData::Int(_) | ColumnData::Real(_) | ColumnData::Symbol(_) => 4,
            ColumnData::SymbolStr(v) => match v.get(row) {
                Some(Some(s)) => 5 + s.len(),
                _ => 1,
            },
        };
    }
    total
}

fn slice_columns_range(columns: &[ColumnData], start: usize, end: usize) -> Vec<ColumnData> {
    columns
        .iter()
        .map(|c| match c {
            ColumnData::Bool(v) => ColumnData::Bool(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::Short(v) => ColumnData::Short(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::Int(v) => ColumnData::Int(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::Real(v) => ColumnData::Real(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::Long(v) => ColumnData::Long(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::Float(v) => ColumnData::Float(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::Symbol(v) => ColumnData::Symbol(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::SymbolStr(v) => {
                ColumnData::SymbolStr(v.get(start..end).unwrap_or(&[]).to_vec())
            }
            ColumnData::Timestamp(v) => {
                ColumnData::Timestamp(v.get(start..end).unwrap_or(&[]).to_vec())
            }
            ColumnData::Numeric8(v) => {
                ColumnData::Numeric8(v.get(start..end).unwrap_or(&[]).to_vec())
            }
            ColumnData::Numeric16(v) => {
                ColumnData::Numeric16(v.get(start..end).unwrap_or(&[]).to_vec())
            }
        })
        .collect()
}

struct CopyLandWork {
    date: Date,
    columns: Vec<ColumnData>,
    offset: usize,
    rows: usize,
}

impl CopyTxState {
    pub(crate) fn new(engine: &crate::Engine, handle: &TableHandle) -> Result<Self> {
        engine.check_writes_allowed()?;
        let state = CopyTxState {
            txid: crate::Engine::new_tx_id(),
            mode: copy_tx_mode(engine)?,
            table: handle.name().to_string(),
            chunk_seq: 0,
            begun: false,
            resolved: false,
            journal: None,
            tracks: BTreeMap::new(),
            landed_rows: 0,
        };
        // Live-frontend registration: the Raft orphan abort skips
        // txids with a live frontend on this node (removed on
        // resolve/drop).
        engine.tx_frontend_register(state.txid);
        Ok(state)
    }

    pub(crate) fn landed_rows(&self) -> u64 {
        self.landed_rows
    }

    pub(crate) fn is_resolved(&self) -> bool {
        self.resolved
    }

    /// Propose/create the transaction's BEGIN marker once, lazily at
    /// the first landed chunk (the synchronous leader check already
    /// ran in `new`). `begun` is set up front: a failed proposal may
    /// still have logged, and aborting an unknown txid is a safe
    /// no-op, so `abort` stays correct on every error path.
    fn ensure_begun(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        if self.begun {
            return Ok(());
        }
        self.begun = true;
        match self.mode {
            CopyTxMode::Standalone => {
                if !handle.is_in_memory() {
                    if let Some(root) = engine.root() {
                        self.journal = Some(CopyJournal::create(
                            root,
                            self.txid,
                            &self.table,
                            CURRENT_SCHEMA_VERSION,
                        )?);
                    }
                }
                engine.tx_begin_local(self.txid, &self.table, CURRENT_SCHEMA_VERSION)
            }
            CopyTxMode::Manual => {
                let state = engine
                    .replication()
                    .ok_or_else(|| Error::Repl("replication not configured".into()))?;
                let _lock = lock_repl_write_cancellable(engine, cancel)?;
                check_token(cancel)?;
                if !state.is_write_allowed() {
                    return Err(state.read_only_error());
                }
                let rec = engine.log_and_apply_batch_locked(vec![RecordKind::TxBegin {
                    txid: self.txid,
                    table: self.table.clone(),
                    schema_version: CURRENT_SCHEMA_VERSION,
                    purpose: TxPurpose::Copy,
                }])?;
                engine.wait_ack_mode(rec.seq)
            }
            CopyTxMode::Raft => {
                #[cfg(feature = "server")]
                {
                    let state = engine
                        .replication()
                        .ok_or_else(|| Error::Repl("replication not configured".into()))?;
                    let rt = engine
                        .raft_runtime()
                        .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
                    raft_propose_one(
                        &rt,
                        &state,
                        vec![RecordKind::TxBegin {
                            txid: self.txid,
                            table: self.table.clone(),
                            schema_version: CURRENT_SCHEMA_VERSION,
                            purpose: TxPurpose::Copy,
                        }],
                    )?;
                    Ok(())
                }
                #[cfg(not(feature = "server"))]
                {
                    let _ = (engine, handle, cancel);
                    Err(Error::Repl("raft mode unavailable".into()))
                }
            }
        }
    }

    /// Land one builder flush invisibly, splitting into `TX_CHUNK`
    /// payloads within `TX_CHUNK_MAX_PAYLOAD`. Returns rows landed.
    pub(crate) fn land(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        partitions: Vec<(Date, Vec<ColumnData>)>,
        cancel: Option<&CancelToken>,
    ) -> Result<u64> {
        let total: usize = partitions
            .iter()
            .map(|(_, cols)| cols.first().map_or(0, ColumnData::len))
            .sum();
        if total == 0 {
            return Ok(0);
        }
        // Early validation exactly as `append_partitioned` does
        // today (authoritative re-checks run at commit apply).
        for (date, _) in &partitions {
            if handle.is_closed(*date) {
                return Err(Error::PartitionClosed(*date));
            }
        }
        for (_, columns) in &partitions {
            for col in columns {
                if let ColumnData::SymbolStr(values) = col {
                    if let Some(bad) = values
                        .iter()
                        .flatten()
                        .find(|s| s.contains('\n') || s.contains('\r'))
                    {
                        return Err(Error::InvalidSymbol(bad.clone()));
                    }
                }
            }
        }
        self.ensure_begun(engine, handle, cancel)?;
        let mut queue: std::collections::VecDeque<CopyLandWork> = partitions
            .into_iter()
            .filter_map(|(date, columns)| {
                let rows = columns.first().map_or(0, ColumnData::len);
                (rows > 0).then_some(CopyLandWork {
                    date,
                    columns,
                    offset: 0,
                    rows,
                })
            })
            .collect();
        let mut landed_this: u64 = 0;
        while !queue.is_empty() {
            // Greedy pack: exact encoded sizes (20 B chunk header;
            // per partition 23 B + 8 B column-block header + 1 B
            // per column tag + value bytes).
            let mut slices: Vec<(Date, Vec<ColumnData>)> = Vec::new();
            let mut est: usize = 20;
            while let Some(mut item) = queue.pop_front() {
                let remaining = item.rows - item.offset;
                if remaining == 0 {
                    continue;
                }
                let overhead = 23 + 8 + item.columns.len();
                if !slices.is_empty() && est.saturating_add(overhead) >= TX_CHUNK_MAX_PAYLOAD {
                    queue.push_front(item);
                    break;
                }
                let budget = TX_CHUNK_MAX_PAYLOAD
                    .saturating_sub(est)
                    .saturating_sub(overhead);
                let mut take = 0usize;
                let mut acc = 0usize;
                while take < remaining {
                    let c = copy_row_bytes(&item.columns, item.offset + take);
                    if take > 0 && acc.saturating_add(c) > budget {
                        break;
                    }
                    acc += c;
                    take += 1;
                }
                // Fast path: a whole-item slice moves the columns
                // instead of cloning every value (symbol strings
                // included) — the common case for one builder flush.
                let sliced = if item.offset == 0 && take == remaining {
                    std::mem::take(&mut item.columns)
                } else {
                    slice_columns_range(&item.columns, item.offset, item.offset + take)
                };
                slices.push((item.date, sliced));
                est += overhead + acc;
                item.offset += take;
                if item.offset < item.rows {
                    queue.push_front(item);
                    break;
                }
            }
            if slices.is_empty() {
                return Err(Error::Repl(
                    "COPY land produced an empty chunk (internal)".into(),
                ));
            }
            check_token(cancel)?;
            landed_this += self.land_subchunk(engine, handle, slices, cancel)?;
        }
        Ok(landed_this)
    }

    fn land_subchunk(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        slices: Vec<(Date, Vec<ColumnData>)>,
        cancel: Option<&CancelToken>,
    ) -> Result<u64> {
        match self.mode {
            CopyTxMode::Standalone => self.land_subchunk_standalone(engine, handle, slices, cancel),
            CopyTxMode::Manual => self.land_subchunk_manual(engine, handle, slices, cancel),
            CopyTxMode::Raft => self.land_subchunk_raft(engine, handle, slices, cancel),
        }
    }

    fn slice_rows(slices: &[(Date, Vec<ColumnData>)]) -> Vec<(Date, u64)> {
        slices
            .iter()
            .map(|(d, cols)| (*d, cols.first().map_or(0, ColumnData::len) as u64))
            .collect()
    }

    fn apply_landed(&mut self, slice_rows: &[(Date, u64)]) {
        let total: u64 = slice_rows.iter().map(|(_, n)| *n).sum();
        for (date, n) in slice_rows {
            if let Some(track) = self.tracks.get_mut(date) {
                track.rows += n;
            }
        }
        self.landed_rows += total;
        self.chunk_seq += 1;
    }

    fn land_subchunk_standalone(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        slices: Vec<(Date, Vec<ColumnData>)>,
        cancel: Option<&CancelToken>,
    ) -> Result<u64> {
        let slice_rows = Self::slice_rows(&slices);
        let mut parts: Vec<TxPartitionChunk> = Vec::with_capacity(slices.len());
        for (date, columns) in slices {
            // Segment-only on disk (owner decision): the chunk
            // lands in `.seg-<txid>--*` files; live files and
            // INSERTs are untouched while streaming. Mem tables
            // keep the substrate's in-memory staging.
            use std::collections::btree_map::Entry;
            if let Entry::Vacant(entry) = self.tracks.entry(date) {
                let (placement, start_row) = if handle.is_in_memory() {
                    (
                        TxPlacement::InPlace,
                        handle.physical_row_count_for_date(date)? as u64,
                    )
                } else {
                    (TxPlacement::Segment, 0)
                };
                entry.insert(CopyTxTrack {
                    placement,
                    start_row,
                    rows: 0,
                });
                // Journal Touch (with fsync) before the first chunk
                // lands on a newly touched partition.
                if let Some(journal) = &mut self.journal {
                    journal.touch(date, placement, start_row)?;
                }
            }
            let track = self.tracks.get(&date).expect("track just inserted");
            parts.push(TxPartitionChunk {
                date,
                placement: track.placement,
                start_row: track.start_row + track.rows,
                columns,
            });
        }
        check_token(cancel)?;
        engine.tx_land_local_chunk(self.txid, self.chunk_seq, &parts)?;
        // Fdatasync the just-landed segment files NOW, while
        // streaming holds no lock INSERTs wait on: the commit-time
        // fsync then finds clean pages instead of flushing the
        // whole COPY under the commit lock (commit-pause budget,
        // design §10). Still outside any lock — INSERT latency is
        // unaffected; throughput pays one fdatasync per chunk.
        if !handle.is_in_memory() {
            if let Some(root) = engine.root() {
                for part in &parts {
                    if part.placement != TxPlacement::Segment {
                        continue;
                    }
                    let part_root = root.join(part.date.to_string()).join(&self.table);
                    for def in handle.schema() {
                        let path =
                            part_root.join(crate::partition::seg_file_name(self.txid, &def.name));
                        let file = std::fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(&path)?;
                        file.sync_data()?;
                    }
                }
            }
        }
        self.apply_landed(&slice_rows);
        Ok(slice_rows.iter().map(|(_, n)| *n).sum())
    }

    fn land_subchunk_manual(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        slices: Vec<(Date, Vec<ColumnData>)>,
        cancel: Option<&CancelToken>,
    ) -> Result<u64> {
        let slice_rows = Self::slice_rows(&slices);
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        check_token(cancel)?;
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let mut parts: Vec<TxPartitionChunk> = Vec::with_capacity(slices.len());
        for (date, columns) in slices {
            // Segment-only on disk: no claim and no positional
            // reservation while streaming (the start allocates
            // at commit apply, deterministically under the repl
            // write lock). Mem tables keep in-memory staging.
            use std::collections::btree_map::Entry;
            if let Entry::Vacant(entry) = self.tracks.entry(date) {
                let (placement, start_row) = if handle.is_in_memory() {
                    (
                        TxPlacement::InPlace,
                        handle.physical_row_count_for_date(date)? as u64,
                    )
                } else {
                    (TxPlacement::Segment, 0)
                };
                entry.insert(CopyTxTrack {
                    placement,
                    start_row,
                    rows: 0,
                });
            }
            let track = self.tracks.get(&date).expect("track just inserted");
            parts.push(TxPartitionChunk {
                date,
                placement: track.placement,
                start_row: track.start_row + track.rows,
                columns,
            });
        }
        let rec = engine.log_and_apply_batch_locked(vec![RecordKind::TxChunk {
            txid: self.txid,
            chunk_seq: self.chunk_seq,
            partitions: parts,
        }])?;
        engine.wait_ack_mode(rec.seq)?;
        self.apply_landed(&slice_rows);
        Ok(slice_rows.iter().map(|(_, n)| *n).sum())
    }

    fn land_subchunk_raft(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        slices: Vec<(Date, Vec<ColumnData>)>,
        cancel: Option<&CancelToken>,
    ) -> Result<u64> {
        #[cfg(feature = "server")]
        {
            let slice_rows = Self::slice_rows(&slices);
            let state = engine
                .replication()
                .ok_or_else(|| Error::Repl("replication not configured".into()))?;
            let rt = engine
                .raft_runtime()
                .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
            rt.ensure_leader_for_write()?;
            // Segment-only on disk: no token claim and no
            // positional reservation while streaming — INSERTs
            // reserve freely against live files this chunk never
            // touches, and the Segment start allocates at commit
            // apply. Mem tables keep in-memory staging.
            for (date, _) in &slices {
                if self.tracks.contains_key(date) {
                    continue;
                }
                let (placement, start_row) = if handle.is_in_memory() {
                    (
                        TxPlacement::InPlace,
                        handle.physical_row_count_for_date(*date)? as u64,
                    )
                } else {
                    (TxPlacement::Segment, 0)
                };
                self.tracks.insert(
                    *date,
                    CopyTxTrack {
                        placement,
                        start_row,
                        rows: 0,
                    },
                );
            }
            let mut parts: Vec<TxPartitionChunk> = Vec::with_capacity(slices.len());
            for (date, columns) in slices {
                let track = self.tracks.get(&date).expect("track just inserted");
                parts.push(TxPartitionChunk {
                    date,
                    placement: track.placement,
                    start_row: track.start_row + track.rows,
                    columns,
                });
            }
            // Enqueue under the submit lock so the chunk cannot slip
            // into the log after a concurrent commit barrier has
            // begun (the barrier holds the same lock): log order
            // stays chunk-before-commit for this transaction. No
            // reservation is taken, so there is nothing to complete.
            let rx = {
                let _submit = rt.lock_pipeline_submit();
                check_token(cancel)?;
                rt.ensure_leader_for_write()?;
                rt.pipeline_submit(vec![RecordKind::TxChunk {
                    txid: self.txid,
                    chunk_seq: self.chunk_seq,
                    partitions: parts,
                }])?
            };
            let log_idx = rt.await_pipeline_reply(rx)?;
            if !state.wait_for_seq(log_idx + 1, std::time::Duration::from_secs(65)) {
                return Err(Error::OutcomeUnknown(format!(
                    "raft entry {log_idx} committed but not yet applied on this leader; \
                     COPY outcome unknown — re-read the row count before retrying"
                )));
            }
            self.apply_landed(&slice_rows);
            Ok(slice_rows.iter().map(|(_, n)| *n).sum())
        }
        #[cfg(not(feature = "server"))]
        {
            let _ = (engine, handle, slices, cancel);
            Err(Error::Repl("raft mode unavailable".into()))
        }
    }

    /// Build the commit record. For disk `Segment` placements the
    /// allocated live start is recorded here, while the mode's commit
    /// serialization is held (manual `repl_write_lock`; Raft write
    /// gate + pipeline barrier), so `visible` cannot move between this
    /// and apply. Carrying the start in the WAL record is what makes
    /// a replay after restart idempotent: the registry and the
    /// `.seg-*--start` meta are garbage-collected before replay, so
    /// without it apply would re-allocate at the *current* visible
    /// count and merge the rows a second time (duplicate rows, then
    /// a divergent-overlap fail-stop on a sealed partition).
    fn commit_parts(&self, handle: &TableHandle) -> Result<Vec<TxPartitionCommit>> {
        self.tracks
            .iter()
            .map(|(date, track)| {
                let start_row = if !handle.is_in_memory() && track.placement == TxPlacement::Segment
                {
                    handle.row_count_for_date(*date)? as u64
                } else {
                    track.start_row
                };
                Ok(TxPartitionCommit {
                    date: *date,
                    placement: track.placement,
                    start_row,
                    row_count: track.rows,
                })
            })
            .collect()
    }

    /// Fsync every landed segment file (and its partition dir) at
    /// commit (standalone journal mode only — the WAL modes skip
    /// this; see `commit_manual`). Runs BEFORE any commit lock/gate
    /// is taken so the INSERT pause stays down to the merge+publish
    /// window itself; per-chunk fdatasyncs during streaming mean
    /// this pass finds clean pages. In standalone mode the journal
    /// COMMIT written right after is the marker that makes these
    /// bytes the recovery source of truth.
    fn fsync_segment_files(&self, engine: &crate::Engine, handle: &TableHandle) -> Result<()> {
        if handle.is_in_memory() {
            return Ok(());
        }
        let Some(root) = engine.root() else {
            return Ok(());
        };
        for (date, track) in &self.tracks {
            if track.placement != TxPlacement::Segment {
                continue;
            }
            let part_root = root.join(date.to_string()).join(&self.table);
            for def in handle.schema() {
                let path = part_root.join(crate::partition::seg_file_name(self.txid, &def.name));
                let file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&path)?;
                file.sync_all()?;
            }
            crate::partition::sync_dir_best_effort(&part_root);
        }
        Ok(())
    }

    fn map_outcome(outcome: Option<TxOutcome>) -> Result<()> {
        match outcome {
            Some(TxOutcome::Committed) => Ok(()),
            Some(TxOutcome::SchemaChanged(msg)) => Err(Error::SchemaChanged(msg)),
            Some(TxOutcome::PartitionClosed(date)) => Err(Error::PartitionClosed(date)),
            Some(TxOutcome::Failed(msg)) => {
                Err(Error::Repl(format!("COPY transaction discarded: {msg}")))
            }
            Some(TxOutcome::Aborted) => Err(Error::Repl("COPY transaction aborted".into())),
            None => Err(Error::OutcomeUnknown(
                "COPY commit applied but no outcome was recorded; outcome unknown \
                 — re-read the row count before retrying"
                    .into(),
            )),
        }
    }

    /// Publish the whole transaction at its single commit marker.
    /// On success `landed_rows` becomes the client's committed
    /// count. Post-marker failures set `resolved` (recovery owns
    /// roll-forward; aborting would contradict the durable marker).
    pub(crate) fn commit(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        if self.resolved {
            return Ok(());
        }
        if self.tracks.is_empty() && !self.begun {
            self.resolved = true;
            engine.tx_frontend_unregister(self.txid);
            return Ok(());
        }
        let result = match self.mode {
            CopyTxMode::Standalone => self.commit_standalone(engine, handle, cancel),
            CopyTxMode::Manual => self.commit_manual(engine, handle, cancel),
            CopyTxMode::Raft => self.commit_raft(engine, handle, cancel),
        };
        // The frontend is done either way (a failed pre-marker
        // commit is followed by `abort`; a post-marker failure is
        // owned by recovery) — the live-frontend registration must
        // not outlive it or the orphan abort would skip a dead tx.
        engine.tx_frontend_unregister(self.txid);
        result
    }

    fn commit_standalone(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        let timing = crate::sql::tx::commit_timing_enabled();
        let t_all = std::time::Instant::now();
        check_token(cancel)?;
        handle.flush_disk()?;
        // Segment bytes durable BEFORE any lock is taken (per-chunk
        // fdatasyncs during streaming already flushed them; this
        // pass is then a cheap belt-and-braces), so the INSERT
        // pause below is only allocation + journal + merge +
        // publish — live-file fsyncs are deferred past unlock.
        self.fsync_segment_files(engine, handle)?;
        if timing {
            eprintln!(
                "[commit-timing] standalone tx {} pre-lock (flush+segment fsync) {:?}",
                self.txid,
                t_all.elapsed()
            );
        }
        check_token(cancel)?;
        // Hold the (reentrant) commit lock across allocation,
        // journal COMMIT, merge and publish: standalone INSERTs
        // take the same lock for their whole statement, so none
        // can move `visible` between allocation and publish (an
        // INSERT publishing over unmerged-but-allocated rows would
        // hide them). INSERTs wait out only this window — never
        // streaming, which held no token at all.
        let t_lock_wait = std::time::Instant::now();
        let _commit = handle.commit_guard();
        if timing {
            eprintln!(
                "[commit-timing] standalone tx {} commit-lock wait {:?}, total so far {:?}",
                self.txid,
                t_lock_wait.elapsed(),
                t_all.elapsed()
            );
        }
        let t_alloc = std::time::Instant::now();
        let mut parts: Vec<TxPartitionCommit> = Vec::with_capacity(self.tracks.len());
        for (date, track) in &self.tracks {
            // Segment starts allocate (and persist their meta)
            // BEFORE the journal COMMIT record; journal recovery
            // merges at the recorded start.
            let start_row = if track.placement == TxPlacement::Segment {
                engine.tx_allocate_segment_start(handle, self.txid, *date)?
            } else {
                track.start_row
            };
            parts.push(TxPartitionCommit {
                date: *date,
                placement: track.placement,
                start_row,
                row_count: track.rows,
            });
        }
        parts.sort_by_key(|p| p.date);
        if let Some(journal) = &mut self.journal {
            journal.commit(&self.table, CURRENT_SCHEMA_VERSION, &parts)?;
        }
        if timing {
            eprintln!(
                "[commit-timing] standalone tx {} allocate+journal {:?}, {} partitions",
                self.txid,
                t_alloc.elapsed(),
                parts.len()
            );
        }
        let t_apply = std::time::Instant::now();
        let targets =
            match engine.tx_commit_local(self.txid, &self.table, CURRENT_SCHEMA_VERSION, &parts) {
                Ok(t) => t,
                Err(e) => {
                    if engine.writes_banned() {
                        // Rollback failed inside apply: physical
                        // state is uncertain and writes are banned.
                        // Keep the journal COMMIT durable — restart
                        // recovery redoes the merge from segments
                        // (or surfaces the damage); never abort over
                        // possibly-published bytes.
                        self.resolved = true;
                        return Err(e);
                    }
                    // Rollback succeeded (or nothing moved): the
                    // COPY fails cleanly. Durably delete the journal
                    // COMMIT and discard the tx NOW, still holding
                    // the commit lock, so no INSERT can interleave
                    // and a restart can never redo rows the client
                    // was told failed. INSERTs continue normally.
                    if let Some(journal) = self.journal.take() {
                        if let Err(je) = journal.discard() {
                            // A durable COMMIT we failed to remove would
                            // be replayed at restart, surfacing rows the
                            // client was told failed. The physical state
                            // is now uncertain: stop accepting writes.
                            engine.ban_writes(format!(
                                "failed COPY tx {} rollback: journal discard failed: {je}",
                                self.txid
                            ));
                            self.resolved = true;
                            return Err(e);
                        }
                    }
                    if let Err(ae) = engine.tx_abort_local(self.txid) {
                        engine.ban_writes(format!(
                            "failed COPY tx {} rollback: abort cleanup failed: {ae}",
                            self.txid
                        ));
                        self.resolved = true;
                        return Err(e);
                    }
                    self.resolved = true;
                    return Err(e);
                }
            };
        if timing {
            eprintln!(
                "[commit-timing] standalone tx {} apply (merge, deferred sync) {:?}",
                self.txid,
                t_apply.elapsed()
            );
        }
        // A discard outcome (PartitionClosed / SchemaChanged /
        // Failed) applies as Ok(empty) with the reason recorded —
        // the client must still fail, with the journal COMMIT
        // deleted under the commit lock so a restart can never
        // redo rows the client was told failed (same discipline
        // as the Err rollback arm above; manual/Raft modes map
        // the outcome via `map_outcome`).
        match engine.take_tx_outcome(self.txid) {
            Some(TxOutcome::Committed) | None => {}
            Some(discard) => {
                if let Some(journal) = self.journal.take() {
                    if let Err(je) = journal.discard() {
                        engine.ban_writes(format!(
                            "failed COPY tx {} rollback: journal discard failed: {je}",
                            self.txid
                        ));
                    }
                }
                self.resolved = true;
                return Self::map_outcome(Some(discard));
            }
        }
        let batch: Vec<(Date, usize)> = targets.iter().map(|(_, d, r)| (*d, *r)).collect();
        if !batch.is_empty() {
            handle.publish_visible_batch(&batch);
        }
        drop(_commit);
        let _ = engine.take_tx_outcome(self.txid);
        // Deferred live fsync AFTER unlock: INSERTs are free again;
        // segments + journal stay on disk until this completes, so
        // a crash here redoes the merge from the journal at restart.
        // Failure bans writes (journal retained for recovery redo).
        let t_sync = std::time::Instant::now();
        if let Err(e) = engine.tx_finish_deferred_sync(handle, self.txid, &parts) {
            engine.ban_writes(format!(
                "deferred live fsync for tx {} failed: {e}",
                self.txid
            ));
            self.resolved = true;
            return Err(e);
        }
        if timing {
            eprintln!(
                "[commit-timing] standalone tx {} deferred live fsync+staging-delete {:?}, total {:?}",
                self.txid,
                t_sync.elapsed(),
                t_all.elapsed()
            );
        }
        if let Some(journal) = self.journal.take() {
            let _ = journal.discard();
        }
        self.resolved = true;
        Ok(())
    }

    fn commit_manual(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        // No commit-time segment fsync in WAL modes (Raft never had
        // one): the chunk records are already durable in the WAL
        // (fsynced before their ack), and replay re-lands the segment
        // files from them, so crash redo never depends on the leader's
        // segment files being flushed. (Standalone journal mode DOES
        // fsync at commit — there the segments are the only copy.)
        // The allocated start is recorded in the commit record under
        // the write lock (`commit_parts`), so no reservation is
        // needed here either.
        let timing = crate::sql::tx::commit_timing_enabled();
        check_token(cancel)?;
        let state = engine
            .replication()
            .ok_or_else(|| Error::Repl("replication not configured".into()))?;
        let t_lock_wait = std::time::Instant::now();
        let _lock = lock_repl_write_cancellable(engine, cancel)?;
        if timing {
            eprintln!(
                "[commit-timing] manual tx {} repl-lock wait {:?} (INSERTs pause from here)",
                self.txid,
                t_lock_wait.elapsed()
            );
        }
        let t_held = std::time::Instant::now();
        check_token(cancel)?;
        if !state.is_write_allowed() {
            return Err(state.read_only_error());
        }
        let rec = engine.log_and_apply_batch_locked(vec![RecordKind::TxCommit {
            txid: self.txid,
            table: self.table.clone(),
            schema_version: CURRENT_SCHEMA_VERSION,
            partitions: self.commit_parts(handle)?,
        }])?;
        if timing {
            eprintln!(
                "[commit-timing] manual tx {} lock-held log+apply {:?}",
                self.txid,
                t_held.elapsed()
            );
        }
        // The record is logged and applied locally; an ack-mode
        // timeout leaves the COPY committed locally (outcome
        // unknown to the client, exactly like a statement ack
        // timeout today).
        let ack = engine.wait_ack_mode(rec.seq);
        let outcome = engine.take_tx_outcome(self.txid);
        self.resolved = true;
        ack?;
        Self::map_outcome(outcome)
    }

    fn commit_raft(
        &mut self,
        engine: &crate::Engine,
        handle: &TableHandle,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        #[cfg(feature = "server")]
        {
            let _ = handle;
            check_token(cancel)?;
            let state = engine
                .replication()
                .ok_or_else(|| Error::Repl("replication not configured".into()))?;
            let rt = engine
                .raft_runtime()
                .ok_or_else(|| Error::Repl("raft runtime missing".into()))?;
            rt.ensure_leader_for_write()?;
            // Commit under the write gate + pipeline barrier
            // (owner decision): the barrier drains in-flight
            // pipelined INSERTs, waits for apply, and clears
            // reservation counters before the commit proposes, so
            // Segment starts allocate at apply against a fully
            // applied log with no INSERT able to interleave
            // between allocation and merge. INSERTs wait only for
            // this short window — streaming held nothing.
            let timing = crate::sql::tx::commit_timing_enabled();
            let t_gate = std::time::Instant::now();
            let _gate = rt.lock_write_gate();
            let t_barrier = std::time::Instant::now();
            let _barrier = rt.pipeline_barrier_begin(&state)?;
            if timing {
                eprintln!(
                    "[commit-timing] raft tx {} gate wait {:?}, barrier {:?} (INSERTs pause from gate)",
                    self.txid,
                    t_barrier.duration_since(t_gate),
                    t_barrier.elapsed()
                );
            }
            let t_prop = std::time::Instant::now();
            raft_propose_one(
                &rt,
                &state,
                vec![RecordKind::TxCommit {
                    txid: self.txid,
                    table: self.table.clone(),
                    schema_version: CURRENT_SCHEMA_VERSION,
                    partitions: self.commit_parts(handle)?,
                }],
            )?;
            if timing {
                eprintln!(
                    "[commit-timing] raft tx {} proposal+apply {:?}",
                    self.txid,
                    t_prop.elapsed()
                );
            }
            let outcome = engine.take_tx_outcome(self.txid);
            self.resolved = true;
            Self::map_outcome(outcome)
        }
        #[cfg(not(feature = "server"))]
        {
            let _ = (engine, handle, cancel);
            Err(Error::Repl("raft mode unavailable".into()))
        }
    }

    /// Best-effort synchronous abort: discard landed bytes (locally
    /// in standalone mode, via a `TX_ABORT` record in replicated
    /// modes — gate+barrier in Raft mode, like the commit), delete
    /// the standalone journal, drop the live-frontend registration.
    /// Idempotent and safe for never-begun transactions.
    pub(crate) fn abort(&mut self, engine: &crate::Engine, _handle: &TableHandle) {
        if self.resolved {
            return;
        }
        self.resolved = true;
        if self.begun {
            match self.mode {
                CopyTxMode::Standalone => {
                    let _ = engine.tx_abort_local(self.txid);
                }
                CopyTxMode::Manual => {
                    let _ = engine.log_and_apply(RecordKind::TxAbort { txid: self.txid });
                }
                CopyTxMode::Raft => {
                    #[cfg(feature = "server")]
                    {
                        let _ = raft_abort_tx(engine, self.txid);
                    }
                }
            }
        }
        if let Some(journal) = self.journal.take() {
            let _ = journal.discard();
        }
        engine.tx_frontend_unregister(self.txid);
    }

    /// `CopyInState::drop` cleanup: standalone aborts are local and
    /// fast (truncate + journal delete inline); replicated aborts
    /// propose `TX_ABORT` from a detached thread so the dropper
    /// (possibly an async task) never blocks on the log. The
    /// live-frontend registration drops immediately either way. A
    /// crash before the detached abort lands is covered by
    /// recovery/orphan-abort.
    pub(crate) fn abort_on_drop(&mut self, engine: &Arc<crate::Engine>, _handle: &TableHandle) {
        if self.resolved {
            return;
        }
        self.resolved = true;
        engine.tx_frontend_unregister(self.txid);
        match self.mode {
            CopyTxMode::Standalone => {
                if self.begun {
                    let _ = engine.tx_abort_local(self.txid);
                }
                if let Some(journal) = self.journal.take() {
                    let _ = journal.discard();
                }
            }
            CopyTxMode::Manual | CopyTxMode::Raft => {
                if self.begun {
                    let engine = Arc::clone(engine);
                    let txid = self.txid;
                    let mode = self.mode;
                    let _ = std::thread::spawn(move || match mode {
                        CopyTxMode::Manual => {
                            let _ = engine.log_and_apply(RecordKind::TxAbort { txid });
                        }
                        #[cfg(feature = "server")]
                        CopyTxMode::Raft => {
                            let _ = raft_abort_tx(&engine, txid);
                        }
                        _ => {}
                    });
                }
            }
        }
    }
}

fn execute_insert<'a>(
    engine: &crate::Engine,
    insert: &'a InsertPlan,
    dict: &'a Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<QueryResult> {
    let handle = engine.lookup_table(&insert.table)?;
    let schema = handle.schema().to_vec();
    // Refuse ingest into a serial table in Raft mode (including tables
    // created before this node joined the cluster).
    reject_serial_in_raft(engine, &schema)?;
    let target_indexes = resolve_target_indexes(&schema, insert.target_columns.as_deref())?;
    let designated = handle.designated_ts_index();
    let mut builder = PartitionedColumns::new_with_sequences(
        schema.clone(),
        &target_indexes,
        designated,
        Some(engine.sequences()),
    );
    // RETURNING capture: the builder records each row's *materialised*
    // values (including defaults such as serial nextval) in schema order.
    let capture_returning = !insert.returning.is_empty();
    if capture_returning {
        builder.enable_returning_capture();
    }

    match &insert.source {
        InsertSource::Values(rows) => {
            let chunk = ChunkView {
                slices: Vec::new(),
                len: 1,
                deleted: None,
                base_row: 0,
                dict: dict.as_ref(),
                now_ns,
            };
            // Building rows is side-effect free, so cancellation is
            // honoured throughout; nothing is appended on cancel.
            for (ri, row) in rows.iter().enumerate() {
                if ri & (CHUNK_ROWS - 1) == 0 {
                    stats.check_cancel()?;
                }
                let mut values = Vec::with_capacity(row.len());
                for expr in row {
                    let vector = eval_expr(expr, &chunk)?;
                    values.push(vector.get_value(0, dict));
                }
                let scalars: Vec<RawScalar<'_>> =
                    values.iter().map(RawScalar::from_value).collect();
                builder.push_row(&scalars)?;
            }
        }
        InsertSource::Query(select) => {
            // Full SELECT first so INSERT INTO t SELECT ... FROM t reads
            // a consistent snapshot. The SELECT runs under the same
            // token; the append below is the point of no return.
            let mut inner_stats = ExecStats {
                cancel_token: stats.cancel_token.clone(),
                ..ExecStats::default()
            };
            let rs = execute_query(engine, select, dict, now_ns, &mut inner_stats)?;
            stats.check_cancel()?;
            for (ri, row) in rs.rows().iter().enumerate() {
                if ri & (CHUNK_ROWS - 1) == 0 {
                    stats.check_cancel()?;
                }
                let scalars: Vec<RawScalar<'_>> = row.iter().map(RawScalar::from_value).collect();
                builder.push_row(&scalars)?;
            }
        }
    }

    let total = builder.total_rows();
    let returning_cols = if capture_returning {
        builder.take_returning_capture()
    } else {
        Vec::new()
    };
    let partitions = builder.take_partitions();
    append_partitioned(engine, &handle, partitions, stats.cancel_token())?;
    if capture_returning {
        return Ok(QueryResult::Rows(insert_returning_result(
            engine,
            &schema,
            &insert.returning,
            &returning_cols,
            total as usize,
            now_ns,
        )?));
    }
    Ok(QueryResult::Command {
        tag: "INSERT".to_string(),
        rows_affected: total,
    })
}

/// Evaluate the RETURNING projection over the captured inserted rows.
/// Runs after the append so a fresh symbol snapshot resolves the
/// just-interned symbol strings.
fn insert_returning_result(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    returning: &[ProjectionItem],
    returning_cols: &[ColumnData],
    total: usize,
    now_ns: i64,
) -> Result<ResultSet> {
    let fresh = engine.symbol_snapshot();
    // Resolve symbol strings first (owned storage), then borrow.
    let mut symbol_ids: Vec<Vec<u32>> = Vec::new();
    for col in returning_cols {
        if let ColumnData::SymbolStr(values) = col {
            symbol_ids.push(
                values
                    .iter()
                    .map(|s| match s {
                        Some(t) => fresh.resolve(t).unwrap_or(SYMBOL_NULL),
                        None => SYMBOL_NULL,
                    })
                    .collect(),
            );
        }
    }
    let mut symbol_iter = symbol_ids.iter();
    let mut slices: Vec<Option<ChunkCol<'_>>> = Vec::with_capacity(returning_cols.len());
    for (col, def) in returning_cols.iter().zip(schema.iter()) {
        slices.push(Some(match col {
            ColumnData::Bool(v) => ChunkCol::Storage(ColumnSlice::Bool(v)),
            ColumnData::Long(v) => ChunkCol::Storage(ColumnSlice::Long(v)),
            ColumnData::Float(v) => ChunkCol::Storage(ColumnSlice::Float(v)),
            ColumnData::Symbol(v) => ChunkCol::Storage(ColumnSlice::Symbol(v)),
            ColumnData::SymbolStr(_) => ChunkCol::Storage(ColumnSlice::Symbol(
                symbol_iter.next().expect("symbol ids built above"),
            )),
            ColumnData::Timestamp(v) => ChunkCol::Storage(ColumnSlice::Timestamp(v)),
            ColumnData::Short(v) => ChunkCol::Storage(ColumnSlice::Short(v)),
            ColumnData::Int(v) => ChunkCol::Storage(ColumnSlice::Int(v)),
            ColumnData::Real(v) => ChunkCol::Storage(ColumnSlice::Real(v)),
            ColumnData::Numeric8(v) => ChunkCol::Storage(ColumnSlice::Numeric8 {
                coeff: v,
                scale: i32::from(def.scale()),
            }),
            ColumnData::Numeric16(v) => ChunkCol::Storage(ColumnSlice::Numeric16 {
                coeff: v,
                scale: i32::from(def.scale()),
            }),
        }));
    }
    let chunk = ChunkView {
        slices,
        len: total,
        deleted: None,
        base_row: 0,
        dict: fresh.as_ref(),
        now_ns,
    };
    let mut columns = Vec::with_capacity(returning.len());
    let mut column_names = Vec::with_capacity(returning.len());
    let mut column_types = Vec::with_capacity(returning.len());
    for item in returning {
        let vector = eval_expr(&item.expr, &chunk)?;
        columns.push(vector_to_result_column(
            &vector,
            item.expr.ty(),
            total,
            &fresh,
        ));
        column_names.push(item.name.clone());
        column_types.push(item.expr.ty());
    }
    Ok(ResultSet {
        column_names,
        columns,
        column_types,
    })
}

// ---------------------------------------------------------------------------
// Phase 7b: fast INSERT literal/param template parser
// ---------------------------------------------------------------------------
//
// A hand-written cursor parser for the ingest shape
// `INSERT INTO t [(cols)] VALUES (...), (...)` with literal values
// (strings incl. `E'...'`, numbers, TRUE/FALSE, NULL, typed strings)
// and `$n` / `?` placeholders, plus trailing `::type` casts. Anything
// else (expressions, RETURNING, ON CONFLICT, INSERT ... SELECT,
// subqueries) returns `None` and the caller falls back to the AST
// path, preserving its exact semantics and errors.

#[derive(Debug, Clone)]
pub(crate) enum FastCast {
    Bool,
    Long,
    Float,
    Text,
    Timestamp,
    Numeric,
}

/// A quoted literal: either a byte range into `FastInsert::sql` (the
/// common case — no escaping) or an owned, unescaped string. Borrowing
/// the range avoids one `String` allocation per text literal per
/// statement (two per trades-style row, 20k for a 10k-row INSERT).
#[derive(Debug, Clone)]
pub(crate) enum FastText {
    Borrowed(usize, usize),
    Owned(String),
}

#[derive(Debug, Clone)]
pub(crate) enum FastValue {
    Null,
    Bool(bool),
    Long(i64),
    Float(f64),
    Text(FastText),
    Param(usize),
    Cast(Box<FastValue>, FastCast),
}

#[derive(Debug, Clone)]
pub(crate) struct FastInsert {
    pub table: String,
    pub target_columns: Option<Vec<String>>,
    pub rows: Vec<Vec<FastValue>>,
    /// Number of bind parameters (`max $n`, or count of `?`).
    pub param_count: usize,
    /// Original SQL: backs the borrowed `FastText::Borrowed` ranges.
    pub sql: String,
}

struct FastCursor<'a> {
    b: &'a [u8],
    pos: usize,
    seq_param: usize,
    saw_q: bool,
    saw_dollar: bool,
    max_dollar: usize,
}

impl<'a> FastCursor<'a> {
    fn new(sql: &'a str) -> Self {
        FastCursor {
            b: sql.as_bytes(),
            pos: 0,
            seq_param: 0,
            saw_q: false,
            saw_dollar: false,
            max_dollar: 0,
        }
    }

    fn peek(&self) -> Option<u8> {
        self.b.get(self.pos).copied()
    }

    fn peek_at(&self, off: usize) -> Option<u8> {
        self.b.get(self.pos + off).copied()
    }

    fn skip_ws(&mut self) {
        loop {
            match self.peek() {
                Some(c) if c.is_ascii_whitespace() => self.pos += 1,
                Some(b'-') if self.peek_at(1) == Some(b'-') => {
                    while let Some(c) = self.peek() {
                        if c == b'\n' {
                            break;
                        }
                        self.pos += 1;
                    }
                }
                Some(b'/') if self.peek_at(1) == Some(b'*') => {
                    self.pos += 2;
                    let mut depth = 1usize;
                    while self.pos < self.b.len() && depth > 0 {
                        if self.peek() == Some(b'/') && self.peek_at(1) == Some(b'*') {
                            depth += 1;
                            self.pos += 2;
                        } else if self.peek() == Some(b'*') && self.peek_at(1) == Some(b'/') {
                            depth -= 1;
                            self.pos += 2;
                        } else {
                            self.pos += 1;
                        }
                    }
                }
                _ => break,
            }
        }
    }

    fn word(&mut self) -> Option<String> {
        self.skip_ws();
        match self.peek()? {
            b'"' => {
                self.pos += 1;
                let mut out = String::new();
                let start = self.pos;
                // collect raw slice then unescape "" -> "
                let mut raw_end = self.pos;
                while raw_end < self.b.len() && self.b[raw_end] != b'"' {
                    raw_end += 1;
                }
                if raw_end >= self.b.len() {
                    return None;
                }
                let raw = std::str::from_utf8(&self.b[start..raw_end]).ok()?;
                out.push_str(&raw.replace("\"\"", "\""));
                self.pos = raw_end + 1;
                Some(out)
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let start = self.pos;
                while let Some(c) = self.peek() {
                    if c.is_ascii_alphanumeric() || c == b'_' || c == b'$' {
                        self.pos += 1;
                    } else {
                        break;
                    }
                }
                Some(
                    std::str::from_utf8(&self.b[start..self.pos])
                        .ok()?
                        .to_string(),
                )
            }
            _ => None,
        }
    }

    fn word_is(&mut self, want: &str) -> bool {
        let save = self.pos;
        match self.word() {
            Some(w) if w.eq_ignore_ascii_case(want) => true,
            _ => {
                self.pos = save;
                false
            }
        }
    }

    /// Plain `'...'` string (already positioned at the opening quote).
    /// A string with no doubled quotes borrows its bytes from the
    /// statement; only `''` doubling needs an owned, unescaped copy.
    fn plain_string(&mut self) -> Option<FastText> {
        if self.peek() != Some(b'\'') {
            return None;
        }
        self.pos += 1;
        let start = self.pos;
        // Scan once for the closing quote and any `''` doubling.
        let end;
        let mut doubled = false;
        loop {
            match self.peek()? {
                b'\'' => {
                    if self.peek_at(1) == Some(b'\'') {
                        doubled = true;
                        self.pos += 2;
                        continue;
                    }
                    end = self.pos;
                    self.pos += 1;
                    break;
                }
                _ => self.pos += 1,
            }
        }
        std::str::from_utf8(&self.b[start..end]).ok()?;
        if !doubled {
            return Some(FastText::Borrowed(start, end));
        }
        // Rare path: rebuild with `''` -> `'`.
        let out = String::from_utf8_lossy(&self.b[start..end]).replace("''", "'");
        Some(FastText::Owned(out))
    }

    /// `E'...'` string with backslash escapes (positioned just after `E`).
    fn escape_string(&mut self) -> Option<FastText> {
        if self.peek() != Some(b'\'') {
            return None;
        }
        self.pos += 1;
        let mut out = String::new();
        loop {
            let c = self.peek()?;
            self.pos += 1;
            match c {
                b'\'' => {
                    if self.peek() == Some(b'\'') {
                        out.push('\'');
                        self.pos += 1;
                        continue;
                    }
                    return Some(FastText::Owned(out));
                }
                b'\\' => {
                    let e = self.peek()?;
                    self.pos += 1;
                    match e {
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'\\' => out.push('\\'),
                        b'\'' => out.push('\''),
                        b'"' => out.push('"'),
                        b'x' => {
                            let mut val: u32 = 0;
                            let mut n = 0;
                            while n < 2 {
                                match self.peek().and_then(|c| (c as char).to_digit(16)) {
                                    Some(d) => {
                                        val = val * 16 + d;
                                        self.pos += 1;
                                        n += 1;
                                    }
                                    None => break,
                                }
                            }
                            out.push(char::from_u32(val).unwrap_or('\u{fffd}'));
                        }
                        b'u' => {
                            let mut val: u32 = 0;
                            for _ in 0..4 {
                                let d = self.peek()?;
                                let d = (d as char).to_digit(16)?;
                                val = val * 16 + d;
                                self.pos += 1;
                            }
                            out.push(char::from_u32(val).unwrap_or('\u{fffd}'));
                        }
                        b'U' => {
                            let mut val: u32 = 0;
                            for _ in 0..8 {
                                let d = self.peek()?;
                                let d = (d as char).to_digit(16)?;
                                val = val * 16 + d;
                                self.pos += 1;
                            }
                            out.push(char::from_u32(val).unwrap_or('\u{fffd}'));
                        }
                        b'0'..=b'7' => {
                            let mut val: u32 = (e - b'0') as u32;
                            for _ in 0..2 {
                                match self.peek() {
                                    Some(c @ b'0'..=b'7') => {
                                        val = val * 8 + (c - b'0') as u32;
                                        self.pos += 1;
                                    }
                                    _ => break,
                                }
                            }
                            out.push(char::from_u32(val).unwrap_or('\u{fffd}'));
                        }
                        _other => {
                            // Decode one UTF-8 char starting at `_other`.
                            let s = std::str::from_utf8(&self.b[self.pos - 1..]).ok()?;
                            let ch = s.chars().next()?;
                            self.pos += ch.len_utf8() - 1;
                            out.push(ch);
                        }
                    }
                }
                _ => {
                    // push the full UTF-8 char
                    let s = std::str::from_utf8(&self.b[self.pos - 1..]).ok()?;
                    let ch = s.chars().next()?;
                    self.pos += ch.len_utf8() - 1;
                    out.push(ch);
                }
            }
        }
    }

    fn number(&mut self) -> Option<FastValue> {
        let start = self.pos;
        if matches!(self.peek(), Some(b'+') | Some(b'-')) {
            self.pos += 1;
        }
        let mut is_float = false;
        let mut saw_digit = false;
        while let Some(c) = self.peek() {
            match c {
                b'0'..=b'9' => {
                    saw_digit = true;
                    self.pos += 1;
                }
                b'_' => self.pos += 1,
                b'.' => {
                    is_float = true;
                    self.pos += 1;
                }
                b'e' | b'E' => {
                    is_float = true;
                    self.pos += 1;
                    if matches!(self.peek(), Some(b'+') | Some(b'-')) {
                        self.pos += 1;
                    }
                }
                _ => break,
            }
        }
        if !saw_digit {
            return None;
        }
        let raw: String = std::str::from_utf8(&self.b[start..self.pos])
            .ok()?
            .chars()
            .filter(|c| *c != '_')
            .collect();
        if is_float {
            raw.parse::<f64>().ok().map(FastValue::Float)
        } else {
            match raw.parse::<i64>() {
                Ok(n) => Some(FastValue::Long(n)),
                Err(_) => raw.parse::<f64>().ok().map(FastValue::Float),
            }
        }
    }

    /// Skip a balanced `(...)` (no strings expected inside type params).
    fn skip_parens(&mut self) -> bool {
        if self.peek() != Some(b'(') {
            return true;
        }
        let mut depth = 0usize;
        while let Some(c) = self.peek() {
            self.pos += 1;
            match c {
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        return true;
                    }
                }
                _ => {}
            }
        }
        false
    }

    fn cast_kind(words: &[String]) -> Option<FastCast> {
        let joined = words.join(" ");
        let w = joined.trim();
        Some(match w {
            "bool" | "boolean" => FastCast::Bool,
            "int2" | "smallint" | "int" | "int4" | "integer" | "bigint" | "int8" => FastCast::Long,
            "float4" | "real" | "float" | "float8" | "double" | "double precision" => {
                FastCast::Float
            }
            "numeric" | "decimal" => FastCast::Numeric,
            "text" | "varchar" | "char" | "character" | "character varying" | "name" | "citext" => {
                FastCast::Text
            }
            "timestamp"
            | "timestamptz"
            | "timestamp without time zone"
            | "timestamp with time zone"
            | "date" => FastCast::Timestamp,
            _ => return None,
        })
    }

    /// Trailing `::type` casts. Returns None when a cast type is not
    /// one we model (caller falls back to the AST path).
    fn casts(&mut self, mut value: FastValue) -> Option<FastValue> {
        // Bound `::type::type...` chains (review2, Finding 2): each
        // cast wraps the previous value in a `Box`, and both
        // `eval_fast_value` and the derived drop recurse over that
        // chain, so an unbounded chain in a VALUES literal aborts
        // the process. Over the bound we fall back to the AST path,
        // whose token-level shape check rejects it cleanly.
        let mut cast_depth = 0usize;
        loop {
            cast_depth += 1;
            if cast_depth > super::pg_compat::MAX_EXPR_RAW_DEPTH {
                return None;
            }
            self.skip_ws();
            if !(self.peek() == Some(b':') && self.peek_at(1) == Some(b':')) {
                return Some(value);
            }
            self.pos += 2;
            let mut words: Vec<String> = Vec::new();
            let mut first = true;
            loop {
                let w = self.word()?;
                let mut lw = w.to_ascii_lowercase();
                // dotted qualifier: keep only the last component
                while self.peek() == Some(b'.') {
                    self.pos += 1;
                    lw = self.word()?.to_ascii_lowercase();
                }
                if !first
                    && !matches!(
                        lw.as_str(),
                        "precision" | "without" | "with" | "time" | "zone" | "varying"
                    )
                {
                    return None;
                }
                first = false;
                words.push(lw);
                self.skip_ws();
                if self.peek() == Some(b'(') {
                    if !self.skip_parens() {
                        return None;
                    }
                    self.skip_ws();
                }
                if self.peek() == Some(b'[') {
                    return None; // array cast: AST path
                }
                // Continue only for filler words; otherwise rewind.
                let save = self.pos;
                match self.word() {
                    Some(next)
                        if matches!(
                            next.to_ascii_lowercase().as_str(),
                            "precision" | "without" | "with" | "time" | "zone" | "varying"
                        ) =>
                    {
                        // Rewind to just after the filler word start:
                        // simplest is to restore and let the loop top
                        // consume it via word() again.
                        self.pos = save;
                    }
                    _ => {
                        self.pos = save;
                        break;
                    }
                }
            }
            let kind = Self::cast_kind(&words)?;
            value = FastValue::Cast(Box::new(value), kind);
        }
    }

    fn value(&mut self) -> Option<FastValue> {
        self.skip_ws();
        let core: FastValue = match self.peek()? {
            b'\'' => FastValue::Text(self.plain_string()?),
            b'$' => {
                // $n placeholder (not dollar-quoting)
                let save = self.pos;
                self.pos += 1;
                let start = self.pos;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
                if start == self.pos {
                    self.pos = save;
                    return None;
                }
                let n: usize = std::str::from_utf8(&self.b[start..self.pos])
                    .ok()?
                    .parse()
                    .ok()?;
                if n == 0 {
                    self.pos = save;
                    return None;
                }
                self.saw_dollar = true;
                self.max_dollar = self.max_dollar.max(n);
                FastValue::Param(n - 1)
            }
            b'?' => {
                self.pos += 1;
                self.saw_q = true;
                let idx = self.seq_param;
                self.seq_param += 1;
                FastValue::Param(idx)
            }
            b'E' | b'e' if self.peek_at(1) == Some(b'\'') => {
                self.pos += 1;
                FastValue::Text(self.escape_string()?)
            }
            b'+' | b'-' => {
                // signed number, or (fallback) signed param/expression
                let save = self.pos;
                match self.number() {
                    Some(v) => v,
                    None => {
                        self.pos = save;
                        return None;
                    }
                }
            }
            c if c.is_ascii_digit()
                || (c == b'.' && matches!(self.peek_at(1), Some(b'0'..=b'9'))) =>
            {
                self.number()?
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let save = self.pos;
                let w = self.word()?;
                let lw = w.to_ascii_lowercase();
                match lw.as_str() {
                    "null" => FastValue::Null,
                    // Only TRUE/FALSE are bare-word boolean literals,
                    // matching the AST parser (and PostgreSQL, where
                    // yes/on/y/t/... are column references). The
                    // wider set remains valid as *text* boolean input
                    // ('yes'::bool, 'yes' into a BOOLEAN column) via
                    // `parse_bool_text`. Anything else falls through
                    // to the typed-string check below and ultimately
                    // to the AST path (returning None here).
                    "true" => FastValue::Bool(true),
                    "false" => FastValue::Bool(false),
                    _ => {
                        // Typed string literal: TYPE '...' (optional
                        // type params), represented as a cast of the
                        // string so downstream typing matches.
                        let after_word = self.pos;
                        self.skip_ws();
                        if self.peek() == Some(b'(') {
                            if !self.skip_parens() {
                                return None;
                            }
                            self.skip_ws();
                        }
                        if self.peek() == Some(b'\'') {
                            let s = self.plain_string()?;
                            let kind = Self::cast_kind(std::slice::from_ref(&lw))?;
                            return self.casts(FastValue::Cast(Box::new(FastValue::Text(s)), kind));
                        }
                        self.pos = after_word;
                        self.pos = save;
                        return None;
                    }
                }
            }
            _ => return None,
        };
        self.casts(core)
    }
}

/// Parse `INSERT INTO t [(cols)] VALUES (...), (...)` with only
/// literal / placeholder values. `None` = not this shape (fallback).
pub(crate) fn parse_fast_insert(sql: &str) -> Option<FastInsert> {
    let mut cur = FastCursor::new(sql);
    if !cur.word_is("insert") {
        return None;
    }
    if !cur.word_is("into") {
        return None;
    }
    // table name (possibly schema-qualified / quoted)
    let mut table = cur.word()?;
    while cur.peek() == Some(b'.') {
        // `word()` skips leading ws but '.' adjacency: check raw
        let save = cur.pos;
        cur.pos += 1;
        match cur.word() {
            Some(part) => table = part,
            None => {
                cur.pos = save;
                break;
            }
        }
    }
    if table.is_empty() {
        return None;
    }
    // optional column list
    let mut target_columns: Option<Vec<String>> = None;
    cur.skip_ws();
    if cur.peek() == Some(b'(') {
        cur.pos += 1;
        let mut cols = Vec::new();
        loop {
            let col = cur.word()?;
            // strip schema/table qualifier if present (a.b -> b)
            let mut col = col;
            while cur.peek() == Some(b'.') {
                cur.pos += 1;
                col = cur.word()?;
            }
            cols.push(col);
            cur.skip_ws();
            match cur.peek() {
                Some(b',') => {
                    cur.pos += 1;
                }
                Some(b')') => {
                    cur.pos += 1;
                    break;
                }
                _ => return None,
            }
        }
        if cols.is_empty() {
            return None;
        }
        target_columns = Some(cols);
    }
    if !cur.word_is("values") {
        return None;
    }
    let mut rows: Vec<Vec<FastValue>> = Vec::new();
    loop {
        cur.skip_ws();
        if cur.peek() != Some(b'(') {
            return None;
        }
        cur.pos += 1;
        let mut row: Vec<FastValue> = Vec::new();
        loop {
            cur.skip_ws();
            if cur.peek() == Some(b')') {
                cur.pos += 1;
                break;
            }
            let v = cur.value()?;
            row.push(v);
            cur.skip_ws();
            match cur.peek() {
                Some(b',') => {
                    cur.pos += 1;
                }
                Some(b')') => {
                    cur.pos += 1;
                    break;
                }
                _ => return None,
            }
        }
        // `VALUES (DEFAULT, ...)` and empty rows fall back.
        if row.is_empty() {
            return None;
        }
        rows.push(row);
        cur.skip_ws();
        match cur.peek() {
            Some(b',') => {
                cur.pos += 1;
            }
            Some(b';') => {
                cur.pos += 1;
                break;
            }
            None => break,
            _ => return None,
        }
    }
    cur.skip_ws();
    if cur.pos != cur.b.len() {
        return None;
    }
    if cur.saw_q && cur.saw_dollar {
        return None;
    }
    let param_count = if cur.saw_q {
        cur.seq_param
    } else {
        cur.max_dollar
    };
    // All rows must have the same arity for the fast path; mixed
    // arity is left to the AST path for its error message.
    if let Some(first) = rows.first() {
        if rows.iter().any(|r| r.len() != first.len()) {
            return None;
        }
    }
    Some(FastInsert {
        table,
        target_columns,
        rows,
        param_count,
        sql: sql.to_string(),
    })
}

fn apply_fast_cast<'a>(raw: RawScalar<'a>, kind: &FastCast) -> Result<RawScalar<'a>> {
    if matches!(raw, RawScalar::Null) {
        return Ok(RawScalar::Null);
    }
    match kind {
        FastCast::Bool => match &raw {
            RawScalar::Bool(b) => Ok(RawScalar::Bool(*b)),
            RawScalar::Long(n) => Ok(RawScalar::Bool(*n != 0)),
            RawScalar::Text(t) => match parse_bool_text(t) {
                Some(b) => Ok(RawScalar::Bool(b)),
                None => Err(Error::TypeError(format!(
                    "invalid boolean literal: {:?}",
                    t.trim().to_ascii_lowercase()
                ))),
            },
            RawScalar::OwnedText(t) => match parse_bool_text(t) {
                Some(b) => Ok(RawScalar::Bool(b)),
                None => Err(Error::TypeError(format!(
                    "invalid boolean literal: {:?}",
                    t.trim().to_ascii_lowercase()
                ))),
            },
            other => Err(Error::TypeError(format!(
                "cannot cast {} to boolean",
                other.kind()
            ))),
        },
        FastCast::Long => match &raw {
            RawScalar::Long(n) => Ok(RawScalar::Long(*n)),
            RawScalar::Float(f) => Ok(RawScalar::Long(float_to_i64_round(*f)?)),
            RawScalar::Numeric(d) => Ok(RawScalar::Long(decimal_to_i64_round(d)?)),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = raw.as_str().unwrap_or_default().trim();
                t.parse::<i64>()
                    .map(RawScalar::Long)
                    .map_err(|_| Error::TypeError(format!("invalid long literal: {t:?}")))
            }
            other => Err(Error::TypeError(format!(
                "cannot cast {} to long",
                other.kind()
            ))),
        },
        FastCast::Float => match &raw {
            RawScalar::Float(f) => Ok(RawScalar::Float(*f)),
            RawScalar::Long(n) => Ok(RawScalar::Float(*n as f64)),
            RawScalar::Numeric(d) => Ok(RawScalar::Float(d.to_f64())),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = raw.as_str().unwrap_or_default().trim();
                t.parse::<f64>()
                    .map(RawScalar::Float)
                    .map_err(|_| Error::TypeError(format!("invalid double literal: {t:?}")))
            }
            other => Err(Error::TypeError(format!(
                "cannot cast {} to double",
                other.kind()
            ))),
        },
        FastCast::Text => Ok(RawScalar::OwnedText(raw.to_text_string())),
        FastCast::Numeric => match &raw {
            RawScalar::Numeric(d) => Ok(RawScalar::Numeric(d.clone())),
            RawScalar::Long(n) => Ok(RawScalar::Numeric(Decimal::from_i64(*n))),
            RawScalar::Float(f) => Ok(RawScalar::Numeric(Decimal::from_f64(*f))),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => Ok(RawScalar::Numeric(Decimal::parse(
                raw.as_str().unwrap_or_default().trim(),
            )?)),
            other => Err(Error::TypeError(format!(
                "cannot cast {} to numeric",
                other.kind()
            ))),
        },
        FastCast::Timestamp => match &raw {
            RawScalar::Timestamp(ns) => Ok(RawScalar::Timestamp(*ns)),
            RawScalar::Text(t) => Ok(RawScalar::Timestamp(parse_timestamp_ns(t)?)),
            RawScalar::OwnedText(t) => Ok(RawScalar::Timestamp(parse_timestamp_ns(t)?)),
            other => Err(Error::TypeError(format!(
                "cannot use {} as a timestamp",
                other.kind()
            ))),
        },
    }
}

/// Convert one decoded bind parameter (+ client OID hint) to a raw
/// scalar, mirroring `pg_compat::value_to_ast_expr` + `cast_scalar`.
pub(crate) fn param_value_to_raw(value: &Value, hint: Option<u32>) -> Result<RawScalar<'static>> {
    const OID_BOOL: u32 = 16;
    const OID_INT: [u32; 4] = [21, 23, 20, 26];
    const OID_FLOAT: [u32; 2] = [700, 701];
    const OID_TEXT: [u32; 5] = [25, 1043, 1042, 19, 18];
    const OID_TS: [u32; 3] = [1114, 1184, 1082];
    Ok(match value {
        Value::Null => RawScalar::Null,
        Value::Bool(b) => RawScalar::Bool(*b),
        Value::Long(n) => {
            if matches!(hint, Some(o) if OID_TEXT.contains(&o)) {
                RawScalar::OwnedText(n.to_string())
            } else {
                RawScalar::Long(*n)
            }
        }
        Value::Float(f) => {
            if matches!(hint, Some(o) if OID_TEXT.contains(&o)) {
                RawScalar::OwnedText(format_float(*f))
            } else {
                RawScalar::Float(*f)
            }
        }
        Value::Text(s) => {
            if matches!(hint, Some(o) if OID_TS.contains(&o)) {
                RawScalar::Timestamp(parse_timestamp_ns(s)?)
            } else if matches!(hint, Some(o) if OID_INT.contains(&o)) {
                RawScalar::Long(s.trim().parse::<i64>().map_err(|_| {
                    Error::TypeError(format!("invalid long literal: {:?}", s.trim()))
                })?)
            } else if matches!(hint, Some(o) if OID_FLOAT.contains(&o)) {
                RawScalar::Float(s.trim().parse::<f64>().map_err(|_| {
                    Error::TypeError(format!("invalid double literal: {:?}", s.trim()))
                })?)
            } else if hint == Some(1700) {
                RawScalar::Numeric(Decimal::parse(s.trim())?)
            } else if hint == Some(OID_BOOL) {
                match parse_bool_text(s) {
                    Some(b) => RawScalar::Bool(b),
                    None => {
                        return Err(Error::TypeError(format!(
                            "invalid boolean literal: {:?}",
                            s.trim().to_ascii_lowercase()
                        )))
                    }
                }
            } else {
                RawScalar::OwnedText(s.clone())
            }
        }
        Value::Timestamp(ns) => RawScalar::Timestamp(*ns),
        Value::Numeric(d) => RawScalar::Numeric(d.clone()),
    })
}

fn eval_fast_value<'a>(
    template: &'a FastValue,
    sql: &'a str,
    params: &[Value],
    hints: &[Option<u32>],
) -> Result<RawScalar<'a>> {
    Ok(match template {
        FastValue::Null => RawScalar::Null,
        FastValue::Bool(b) => RawScalar::Bool(*b),
        FastValue::Long(n) => RawScalar::Long(*n),
        FastValue::Float(f) => RawScalar::Float(*f),
        // Borrow the statement's literal bytes (or the rare unescaped
        // copy) instead of cloning a String per text field per row.
        FastValue::Text(FastText::Borrowed(a, b)) => RawScalar::Text(&sql[*a..*b]),
        FastValue::Text(FastText::Owned(s)) => RawScalar::Text(s.as_str()),
        FastValue::Param(idx) => {
            let value = params.get(*idx).ok_or_else(|| {
                Error::TypeError(format!(
                    "bind supplies {} parameters, but prepared statement requires a value for ${}",
                    params.len(),
                    idx + 1
                ))
            })?;
            let hint = hints.get(*idx).copied().flatten();
            param_value_to_raw(value, hint)?
        }
        FastValue::Cast(inner, kind) => {
            let raw = eval_fast_value(inner, sql, params, hints)?;
            apply_fast_cast(raw, kind)?
        }
    })
}

fn fast_builder(
    engine: &crate::Engine,
    parsed: &FastInsert,
) -> Result<(Arc<TableHandle>, PartitionedColumns)> {
    let handle = engine.lookup_table(&parsed.table)?;
    let schema = handle.schema().to_vec();
    reject_serial_in_raft(engine, &schema)?;
    let target_indexes = resolve_target_indexes(&schema, parsed.target_columns.as_deref())?;
    let designated = handle.designated_ts_index();
    Ok((
        handle,
        PartitionedColumns::new_with_sequences(
            schema,
            &target_indexes,
            designated,
            Some(engine.sequences()),
        ),
    ))
}

fn push_fast_row<'a>(
    builder: &mut PartitionedColumns,
    template_row: &'a [FastValue],
    sql: &'a str,
    params: &[Value],
    hints: &[Option<u32>],
    scalars: &mut Vec<RawScalar<'a>>,
) -> Result<()> {
    // One scratch Vec for the whole statement: a fresh allocation per
    // row (1000/10000 rows per INSERT) showed up as pure overhead.
    scalars.clear();
    for t in template_row {
        scalars.push(eval_fast_value(t, sql, params, hints)?);
    }
    builder.push_row(scalars)
}

/// Manual-replication read-only rejection, mirroring the pre-check in
/// `execute_plan` (which runs before any table lookup on the AST
/// path): a replica/fenced node must report `ReadOnlyReplica` even
/// when the target table does not exist. Raft mode skips this: the
/// propose path itself returns NotLeader (25006).
fn fast_write_reject(engine: &crate::Engine) -> Option<Error> {
    let state = engine.replication()?;
    #[cfg(feature = "server")]
    let raft_active = engine.raft_runtime().is_some();
    #[cfg(not(feature = "server"))]
    let raft_active = false;
    if !raft_active && !state.is_write_allowed() {
        Some(state.read_only_error())
    } else {
        None
    }
}

/// Execute one fast INSERT (single execute). `None` = not eligible
/// (wrong shape or parameter-count mismatch; caller falls back).
pub(crate) fn try_fast_insert(
    engine: &crate::Engine,
    sql: &str,
    params: &[Value],
    hints: &[Option<u32>],
    cancel: Option<&CancelToken>,
) -> Option<Result<u64>> {
    let parsed = parse_fast_insert(sql)?;
    if params.len() != parsed.param_count {
        return None;
    }
    if let Some(e) = fast_write_reject(engine) {
        return Some(Err(e));
    }
    Some((|| {
        check_token(cancel)?;
        let (handle, mut builder) = fast_builder(engine, &parsed)?;
        let mut scalars: Vec<RawScalar<'_>> =
            Vec::with_capacity(parsed.rows.first().map_or(0, Vec::len));
        for (ri, row) in parsed.rows.iter().enumerate() {
            if ri & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            push_fast_row(&mut builder, row, &parsed.sql, params, hints, &mut scalars)?;
        }
        let total = builder.total_rows();
        append_partitioned(engine, &handle, builder.take_partitions(), cancel)?;
        Ok(total)
    })())
}

pub(crate) struct InsertManyOutcome {
    pub per_execute_rows: Vec<u64>,
}

pub(crate) struct InsertManyFailure {
    pub error: Error,
    pub committed_executes: usize,
    pub per_execute_rows: Vec<u64>,
}

/// Execute many parameter sets of one INSERT coalesced into (at most)
/// one append per prefix. On failure of execute `s`, executes `< s`
/// are appended first (per-execute autocommit semantics) and the
/// error reports `committed_executes = s`. `None` = not eligible.
pub(crate) fn try_execute_insert_many(
    engine: &crate::Engine,
    sql: &str,
    param_sets: &[Vec<Value>],
    hints: &[Option<u32>],
    cancel: Option<&CancelToken>,
) -> Option<std::result::Result<InsertManyOutcome, InsertManyFailure>> {
    let parsed = parse_fast_insert(sql)?;
    if param_sets.iter().any(|s| s.len() != parsed.param_count) {
        return None;
    }
    if let Some(e) = fast_write_reject(engine) {
        return Some(Err(InsertManyFailure {
            error: e,
            committed_executes: 0,
            per_execute_rows: Vec::new(),
        }));
    }
    let rows_per_execute = parsed.rows.len() as u64;
    Some((|| {
        let (handle, mut accumulator) = match fast_builder(engine, &parsed) {
            Ok(v) => v,
            Err(e) => {
                return Err(InsertManyFailure {
                    error: e,
                    committed_executes: 0,
                    per_execute_rows: Vec::new(),
                })
            }
        };
        let mut per_execute_rows: Vec<u64> = Vec::with_capacity(param_sets.len());
        let mut scalars: Vec<RawScalar<'_>> =
            Vec::with_capacity(parsed.rows.first().map_or(0, Vec::len));
        for (s, params) in param_sets.iter().enumerate() {
            // Cancellation gate between executes (every 32 sets):
            // sets built so far live only in the in-memory
            // accumulator. On cancel the already-built prefix is
            // appended exactly as on a build error below (each
            // pipelined execute is its own autocommit statement),
            // then the cancel is reported for execute `s`; if the
            // prefix append itself fails, nothing is reported
            // committed. The coalesced single append at the end is
            // the point of no return for the whole batch.
            if s & 31 == 0 {
                if let Err(e) = check_token(cancel) {
                    if !accumulator.is_empty() {
                        if let Err(aerr) =
                            append_partitioned(engine, &handle, accumulator.take_partitions(), None)
                        {
                            return Err(InsertManyFailure {
                                error: aerr,
                                committed_executes: 0,
                                per_execute_rows: Vec::new(),
                            });
                        }
                    }
                    return Err(InsertManyFailure {
                        error: e,
                        committed_executes: s,
                        per_execute_rows,
                    });
                }
            }
            // Build straight into the accumulator (one builder per
            // batch, not per execute — schema clone + target
            // resolution + merge copies dominated at 20k sets).
            // A failing execute rolls back to this checkpoint, so
            // the accumulator holds exactly the committed prefix.
            let cp = accumulator.checkpoint();
            let mut build_err: Option<Error> = None;
            for row in &parsed.rows {
                if let Err(e) = push_fast_row(
                    &mut accumulator,
                    row,
                    &parsed.sql,
                    params,
                    hints,
                    &mut scalars,
                ) {
                    build_err = Some(e);
                    break;
                }
            }
            if let Some(e) = build_err {
                accumulator.rollback(cp);
                if !accumulator.is_empty() {
                    // Prefix commit for executes `< s` (already
                    // accepted): past the cancellation point.
                    if let Err(aerr) =
                        append_partitioned(engine, &handle, accumulator.take_partitions(), None)
                    {
                        return Err(InsertManyFailure {
                            error: aerr,
                            committed_executes: 0,
                            per_execute_rows: Vec::new(),
                        });
                    }
                }
                return Err(InsertManyFailure {
                    error: e,
                    committed_executes: s,
                    per_execute_rows,
                });
            }
            per_execute_rows.push(rows_per_execute);
        }
        let _ = &handle;
        let total_handle = handle.clone();
        if let Err(e) =
            append_partitioned(engine, &total_handle, accumulator.take_partitions(), cancel)
        {
            return Err(InsertManyFailure {
                error: e,
                committed_executes: 0,
                per_execute_rows: Vec::new(),
            });
        }
        Ok(InsertManyOutcome { per_execute_rows })
    })())
}

// ---------------------------------------------------------------------------
// Partition pruning
// ---------------------------------------------------------------------------

/// Constant value of a planned expression, if it has no column references
/// (used for pruning bounds and the unknown-symbol shortcut).
pub(crate) fn const_value(expr: &Expr, dict: &SymSnapshot, now_ns: i64) -> Option<Value> {
    eval_group_expr(expr, &[], &[], &[], dict, now_ns).ok()
}

fn const_timestamp(expr: &Expr, dict: &SymSnapshot, now_ns: i64) -> Option<i64> {
    let value = const_value(expr, dict, now_ns)?;
    match &value {
        Value::Timestamp(ns) => Some(*ns),
        Value::Text(text) => parse_timestamp_ns(text).ok(),
        _ => None,
    }
}

/// Flatten top-level `AND` conjuncts.
fn collect_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    // Iterative in-order flattening (Finding 8); conjuncts are
    // emitted left-to-right exactly as the recursive form did.
    let mut stack: Vec<&'a Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Binary {
                op: BinaryOp::And,
                left,
                right,
                ..
            } => {
                stack.push(right);
                stack.push(left);
            }
            other => out.push(other),
        }
    }
}

struct Pruning {
    /// Inclusive lower bound (ns) on the designated timestamp.
    lo: Option<i64>,
    /// Inclusive upper bound (ns) on the designated timestamp.
    hi: Option<i64>,
    /// Exact partition dates from an `IN` list, when present.
    in_dates: Option<BTreeSet<Date>>,
    /// A top-level `symbol = 'unknown'` (or all-unknown `IN`) conjunct
    /// makes the whole query empty without scanning.
    unknown_symbol: bool,
}

/// Raise the inclusive lower bound.
fn raise_lo(slot: &mut Option<i64>, value: i64) {
    *slot = Some(match *slot {
        None => value,
        Some(current) => current.max(value),
    });
}

/// Lower the inclusive upper bound.
fn lower_hi(slot: &mut Option<i64>, value: i64) {
    *slot = Some(match *slot {
        None => value,
        Some(current) => current.min(value),
    });
}

fn prune_partitions(
    plan: &SelectPlan,
    designated: Option<usize>,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Pruning {
    prune_from_where(plan.where_expr.as_ref(), designated, dict, now_ns)
}

/// Partition pruning from an optional predicate (also used for join
/// leaf scans with pushed-down conjuncts, whose column indexes are
/// leaf-schema indexes just like a single-table `WHERE`).
fn prune_from_where(
    where_expr_opt: Option<&Expr>,
    designated: Option<usize>,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Pruning {
    let mut pruning = Pruning {
        lo: None,
        hi: None,
        in_dates: None,
        unknown_symbol: false,
    };
    let Some(where_expr) = where_expr_opt else {
        return pruning;
    };
    let mut conjuncts = Vec::new();
    collect_conjuncts(where_expr, &mut conjuncts);

    let designated_idx = designated;
    for conjunct in conjuncts {
        // Unknown-symbol shortcut (equality / IN on a symbol column).
        if let Some(unknown) = unknown_symbol_conjunct(conjunct, dict, now_ns) {
            if unknown {
                pruning.unknown_symbol = true;
            }
        }
        let Some(designated_idx) = designated_idx else {
            continue;
        };
        match conjunct {
            Expr::Binary {
                op, left, right, ..
            } => {
                let (op, const_side) = normalize_cmp(
                    op,
                    left.as_ref(),
                    right.as_ref(),
                    designated_idx,
                    dict,
                    now_ns,
                );
                if let (Some(op), Some(ts)) = (op, const_side) {
                    match op {
                        BinaryOp::Eq => {
                            raise_lo(&mut pruning.lo, ts);
                            lower_hi(&mut pruning.hi, ts);
                        }
                        BinaryOp::Gt => raise_lo(&mut pruning.lo, ts.saturating_add(1)),
                        BinaryOp::GtEq => raise_lo(&mut pruning.lo, ts),
                        BinaryOp::Lt => lower_hi(&mut pruning.hi, ts.saturating_sub(1)),
                        BinaryOp::LtEq => lower_hi(&mut pruning.hi, ts),
                        _ => {}
                    }
                }
            }
            Expr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                if is_designated_column(expr, designated_idx) {
                    if let Some(lo) = const_timestamp(low, dict, now_ns) {
                        raise_lo(&mut pruning.lo, lo);
                    }
                    if let Some(hi) = const_timestamp(high, dict, now_ns) {
                        lower_hi(&mut pruning.hi, hi);
                    }
                }
            }
            Expr::InList {
                expr,
                list,
                negated: false,
            } if is_designated_column(expr, designated_idx) => {
                let mut dates = BTreeSet::new();
                let mut all_const = true;
                for elem in list {
                    match const_timestamp(elem, dict, now_ns) {
                        Some(ns) => {
                            if let Ok(date) = date_of_timestamp_ns(ns) {
                                dates.insert(date);
                            }
                        }
                        None => {
                            all_const = false;
                            break;
                        }
                    }
                }
                if all_const {
                    pruning.in_dates = Some(match pruning.in_dates.take() {
                        None => dates,
                        Some(existing) => existing.intersection(&dates).copied().collect(),
                    });
                }
            }
            _ => {}
        }
    }
    pruning
}

fn is_designated_column(expr: &Expr, designated_idx: usize) -> bool {
    matches!(expr, Expr::Column { idx, .. } if *idx == designated_idx)
}

/// If one side is the designated column and the other a constant
/// timestamp, return the operator normalized as `column <op> const`.
fn normalize_cmp(
    op: &BinaryOp,
    left: &Expr,
    right: &Expr,
    designated_idx: usize,
    dict: &SymSnapshot,
    now_ns: i64,
) -> (Option<BinaryOp>, Option<i64>) {
    if is_designated_column(left, designated_idx) {
        if let Some(ts) = const_timestamp(right, dict, now_ns) {
            return (Some(*op), Some(ts));
        }
    }
    if is_designated_column(right, designated_idx) {
        if let Some(ts) = const_timestamp(left, dict, now_ns) {
            let flipped = match op {
                BinaryOp::Gt => BinaryOp::Lt,
                BinaryOp::Lt => BinaryOp::Gt,
                BinaryOp::GtEq => BinaryOp::LtEq,
                BinaryOp::LtEq => BinaryOp::GtEq,
                other => *other,
            };
            return (Some(flipped), Some(ts));
        }
    }
    (None, None)
}

/// Whether a top-level conjunct is `symbol_col = 'text'` (either order)
/// or `symbol_col IN (...)` whose text values are all absent from the
/// dictionary snapshot: no row can satisfy it in this snapshot.
fn unknown_symbol_conjunct(conjunct: &Expr, dict: &SymSnapshot, now_ns: i64) -> Option<bool> {
    let is_symbol_col = |e: &Expr| {
        matches!(
            e,
            Expr::Column {
                ty: SqlType::Symbol,
                ..
            }
        )
    };
    match conjunct {
        Expr::Binary {
            op: BinaryOp::Eq,
            left,
            right,
            ..
        } => {
            let (col, other) = if is_symbol_col(left) {
                (left, right)
            } else if is_symbol_col(right) {
                (right, left)
            } else {
                return None;
            };
            let _ = col;
            match const_value(other, dict, now_ns) {
                Some(Value::Text(text)) => Some(dict.resolve(&text).is_none()),
                _ => None,
            }
        }
        Expr::InList {
            expr,
            list,
            negated: false,
        } => {
            if !is_symbol_col(expr) {
                return None;
            }
            let mut saw_any = false;
            for elem in list {
                match const_value(elem, dict, now_ns) {
                    Some(Value::Text(text)) => {
                        saw_any = true;
                        if dict.resolve(&text).is_some() {
                            return Some(false);
                        }
                    }
                    Some(Value::Null) => return Some(false),
                    _ => return None,
                }
            }
            if saw_any {
                Some(true)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Does partition `date` intersect the pruning bounds?
fn date_in_pruning(date: Date, pruning: &Pruning) -> bool {
    if let Some(dates) = &pruning.in_dates {
        if !dates.contains(&date) {
            return false;
        }
    }
    let start = day_start_ns(date);
    let end_exclusive = start.saturating_add(crate::sql::value::NS_PER_DAY);
    if let Some(hi) = pruning.hi {
        if start > hi {
            return false;
        }
    }
    if let Some(lo) = pruning.lo {
        if end_exclusive <= lo {
            return false;
        }
    }
    true
}

// ---------------------------------------------------------------------------
// Storage attribute selections (sorted ts narrowing / grouped index)
// ---------------------------------------------------------------------------

/// Per-partition row selection produced from storage attributes.
/// `Range` is a contiguous narrowed scan span; `Positions` are sorted
/// storage positions to gather (grouped-index fast path); `Ranges`
/// are several disjoint contiguous spans in scan order (parted
/// symbol slices, Phase 7a).
enum SourceSelection {
    Range(std::ops::Range<usize>),
    Positions(Vec<u32>),
    Ranges(Vec<std::ops::Range<usize>>),
}

impl SourceSelection {
    fn len(&self) -> usize {
        match self {
            SourceSelection::Range(r) => r.end.saturating_sub(r.start),
            SourceSelection::Positions(p) => p.len(),
            SourceSelection::Ranges(rs) => rs.iter().map(|r| r.end.saturating_sub(r.start)).sum(),
        }
    }
}

/// Whether `sel` names any tombstoned row of `source` (design
/// §10.2 gate): range selections popcount the overlapping bitmap
/// bytes; position selections test each named row. Selections that
/// miss every tombstone keep their fast path untouched.
fn selection_intersects_deleted(source: &PartitionSource<'_>, sel: &SourceSelection) -> bool {
    let Some(state) = source.deleted_state() else {
        return false;
    };
    match sel {
        SourceSelection::Range(r) => state.any_deleted_in(r.clone()),
        SourceSelection::Ranges(rs) => rs.iter().any(|r| state.any_deleted_in(r.clone())),
        SourceSelection::Positions(ps) => ps.iter().any(|&p| state.is_deleted(p as usize)),
    }
}

/// Extract `(symbol column index, conjunct index, symbol ids)` from
/// the first usable `sym = 'X'` / `sym IN (...)` conjunct. Unknown
/// texts resolve to no ids (the pruning layer normally
/// short-circuits those queries). The conjunct index lets callers
/// record which conjunct a resulting selection enforces exactly.
fn grouped_symbol_ids(
    conjuncts: &[Expr],
    schema: &[ColumnDef],
    dict: &SymSnapshot,
    now_ns: i64,
) -> Option<(usize, usize, Vec<u32>)> {
    let col_idx = |e: &Expr| -> Option<usize> {
        match e {
            Expr::Column { idx, .. } => schema
                .get(*idx)
                .filter(|c| c.ty == ColumnType::Symbol)
                .map(|_| *idx),
            _ => None,
        }
    };
    for (ci, conjunct) in conjuncts.iter().enumerate() {
        match conjunct {
            Expr::Binary {
                op: BinaryOp::Eq,
                left,
                right,
                ..
            } => {
                let (idx, other) = if let Some(i) = col_idx(left) {
                    (i, right.as_ref())
                } else if let Some(i) = col_idx(right) {
                    (i, left.as_ref())
                } else {
                    continue;
                };
                match const_value(other, dict, now_ns) {
                    Some(Value::Text(text)) => {
                        let ids = dict.resolve(&text).into_iter().collect();
                        return Some((idx, ci, ids));
                    }
                    Some(Value::Null) => return None,
                    _ => continue,
                }
            }
            Expr::InList {
                expr,
                list,
                negated: false,
            } => {
                let Some(idx) = col_idx(expr) else {
                    continue;
                };
                let mut ids: Vec<u32> = Vec::new();
                let mut usable = true;
                for elem in list {
                    match const_value(elem, dict, now_ns) {
                        Some(Value::Text(text)) => {
                            if let Some(id) = dict.resolve(&text) {
                                ids.push(id);
                            }
                        }
                        Some(Value::Null) => {}
                        _ => {
                            usable = false;
                            break;
                        }
                    }
                }
                if usable {
                    // A rewritten IN-subquery list repeats one entry
                    // per matching inner row (and users may repeat
                    // literals); consumers scan one slice per id, so
                    // duplicates would emit rows multiple times.
                    ids.sort_unstable();
                    ids.dedup();
                    return Some((idx, ci, ids));
                }
            }
            _ => {}
        }
    }
    None
}

/// Parted (symbol-clustered) body index for a source, when the
/// partition was sealed clustered: `(cluster column idx, index)`.
/// Disk detection is per-partition (`.attrs` cluster line +
/// `.parted`), independent of table config, so offline-converted
/// partitions qualify too; memory tables use their seal record.
fn source_parted(
    handle: &TableHandle,
    date: Date,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
) -> Option<(usize, std::sync::Arc<crate::attributes::PartedIndex>)> {
    match source {
        PartitionSource::Disk { partition, .. } => {
            let (col, pi) = partition.cluster_parted_index().ok().flatten()?;
            let idx = schema.iter().position(|c| c.name == col)?;
            Some((idx, pi))
        }
        PartitionSource::Mem { .. } => {
            let col_idx = handle.cluster_col_idx()?;
            let pi = handle.parted_index_for(date).ok().flatten()?;
            Some((col_idx, pi))
        }
        PartitionSource::Empty { .. } => None,
    }
}

/// Intersect `range` with `[lo, hi]` epoch bounds via binary search
/// over the (within-slice sorted) timestamp values in `ts[range]`.
fn slice_ts_intersect(
    ts: &[i64],
    range: std::ops::Range<usize>,
    lo: Option<i64>,
    hi: Option<i64>,
) -> std::ops::Range<usize> {
    if lo.is_none() && hi.is_none() {
        return range;
    }
    let seg = ts.get(range.clone()).unwrap_or(&[]);
    let base = range.start;
    let start = lo.map_or(0, |v| seg.partition_point(|&t| t < v));
    let end = hi.map_or(seg.len(), |v| seg.partition_point(|&t| t <= v));
    if end < start {
        return base + start..base + start;
    }
    base + start..base + end
}

/// Whether the partition source's designated-ts storage is ascending
/// (so position order == ts order): disk `.attrs` / mem sorted flag.
fn source_ts_sorted(
    handle: &TableHandle,
    date: Date,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
    designated: Option<usize>,
) -> bool {
    let Some(ti) = designated else {
        return false;
    };
    let Some(def) = schema.get(ti) else {
        return false;
    };
    match source {
        PartitionSource::Disk { partition, .. } => {
            partition.sorted_attr(&def.name).unwrap_or(false)
        }
        PartitionSource::Mem { .. } => handle.mem_sorted_flag(date),
        PartitionSource::Empty { .. } => false,
    }
}

/// Top-K eligibility (Phase 7a B4): `ORDER BY <designated ts>
/// [ASC|DESC] LIMIT k` (no offset) whose WHERE conjuncts are all
/// selection-exact (ts comparisons/between/in against constants, or
/// symbol eq/in). Returns `(desc, k)`.
fn topk_shape(plan: &SelectPlan, designated: Option<usize>) -> Option<(bool, usize)> {
    let ti = designated?;
    if plan.is_aggregate || plan.offset != 0 {
        return None;
    }
    let limit = plan.limit?;
    if limit == 0 || limit > 1_000_000 {
        return None;
    }
    if plan.order_by.len() != 1 {
        return None;
    }
    let item = &plan.order_by[0];
    let desc = match &item.expr {
        Expr::Column { idx, .. } if *idx == ti => item.desc,
        _ => return None,
    };
    // Every conjunct must be one the selections already honour
    // exactly (pruning bounds / symbol slices / grouped positions).
    for conjunct in where_conjuncts(plan) {
        if !conjunct_selection_exact(&conjunct, ti, plan) {
            return None;
        }
    }
    Some((desc, limit))
}

/// A literal (optionally negated) — the only "other side" a
/// selection can honour exactly via pruning/slices.
fn expr_is_literal(e: &Expr) -> bool {
    match e {
        Expr::Literal(_) => true,
        Expr::Unary {
            op: UnaryOp::Minus,
            expr,
            ..
        } => matches!(expr.as_ref(), Expr::Literal(_)),
        _ => false,
    }
}

fn conjunct_selection_exact(conjunct: &Expr, ti: usize, plan: &SelectPlan) -> bool {
    let _ = plan;
    match conjunct {
        Expr::Binary {
            op, left, right, ..
        } if matches!(
            op,
            BinaryOp::Eq | BinaryOp::Gt | BinaryOp::Lt | BinaryOp::GtEq | BinaryOp::LtEq
        ) =>
        {
            // ts-vs-literal (either side): pruning bounds capture it
            // exactly. A non-literal side is NOT captured (pruning
            // skips it), so it must decline the trim — trimming a
            // superset selection before the row filter would drop
            // rows the filter would have kept.
            let is_col =
                |e: &Expr, want: usize| matches!(e, Expr::Column { idx, .. } if *idx == want);
            if (is_col(left, ti) && expr_is_literal(right))
                || (is_col(right, ti) && expr_is_literal(left))
            {
                return true;
            }
            // symbol = literal: exact only for slice/position
            // selections (see `topk_trim_ok`); recorded here as the
            // eligible shape.
            let is_sym = |e: &Expr| {
                matches!(
                    e,
                    Expr::Column {
                        ty: SqlType::Symbol,
                        ..
                    }
                )
            };
            (*op == BinaryOp::Eq)
                && ((is_sym(left) && expr_is_literal(right))
                    || (is_sym(right) && expr_is_literal(left)))
        }
        Expr::Between {
            expr,
            low,
            high,
            negated: false,
            ..
        } => {
            matches!(expr.as_ref(), Expr::Column { idx, .. } if *idx == ti)
                && expr_is_literal(low)
                && expr_is_literal(high)
        }
        Expr::InList {
            expr,
            list,
            negated: false,
            ..
        } => {
            (matches!(expr.as_ref(), Expr::Column { idx, .. } if *idx == ti)
                || matches!(
                    expr.as_ref(),
                    Expr::Column {
                        ty: SqlType::Symbol,
                        ..
                    }
                ))
                && list.iter().all(expr_is_literal)
        }
        _ => false,
    }
}

/// Whether the conjunct mentions only the designated ts column
/// (a ts-window conjunct, enforced by pruning bounds on a `Range`
/// selection; any other conjunct may filter rows the range keeps).
fn conjunct_is_ts_only(conjunct: &Expr, ti: usize) -> bool {
    let on_ts = |e: &Expr| matches!(e, Expr::Column { idx, .. } if *idx == ti);
    match conjunct {
        Expr::Binary {
            op, left, right, ..
        } => {
            matches!(
                op,
                BinaryOp::Eq | BinaryOp::Gt | BinaryOp::Lt | BinaryOp::GtEq | BinaryOp::LtEq
            ) && (on_ts(left) || on_ts(right))
        }
        Expr::Between {
            expr,
            negated: false,
            ..
        }
        | Expr::InList {
            expr,
            negated: false,
            ..
        } => on_ts(expr),
        _ => false,
    }
}

/// Whether `sel` already enforces every WHERE conjunct of a top-k
/// shape, so trimming it cannot discard rows the filter would keep.
/// `Positions`/`Ranges` selections come only from exact symbol
/// slices/positions (intersected with the ts window), so they are
/// always safe to trim. A plain `Range` enforces only ts-window
/// conjuncts (via pruning bounds on sorted storage — and the parted
/// per-slice trim only runs on full ranges, where ts-literal
/// conjuncts would already have produced `Ranges`); with any symbol
/// (or other) conjunct present the range may contain rows the filter
/// rejects, and trimming it to the first k storage rows could drop
/// the answer (e.g. `sym='X' ORDER BY ts LIMIT 1` on a small
/// partition whose grouped selection failed the ≤10% selectivity
/// gate and fell back to the full range).
fn topk_trim_ok(sel: &SourceSelection, plan: &SelectPlan, ti: usize) -> bool {
    match sel {
        SourceSelection::Positions(_) | SourceSelection::Ranges(_) => true,
        SourceSelection::Range(_) => where_conjuncts(plan)
            .iter()
            .all(|c| conjunct_is_ts_only(c, ti)),
    }
}

/// Trim one selection to a per-segment top-k candidate set for
/// `ORDER BY ts [DESC] LIMIT k` (B4). Segments are ts-sorted storage
/// spans (sorted partitions, parted slices); per-segment top-k
/// (with boundary-tie extension, matching the stable finalize sort)
/// is a global superset of the answer. Unsorted segments and
/// segments containing NULL timestamps are left whole.
#[allow(clippy::too_many_arguments)]
fn trim_selection_topk(
    handle: &TableHandle,
    date: Date,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
    sel: SourceSelection,
    designated: Option<usize>,
    desc: bool,
    k: usize,
) -> SourceSelection {
    let Some(ti) = designated else {
        return sel;
    };
    let ts_of = |range: std::ops::Range<usize>| -> Option<std::ops::Range<usize>> {
        let slice = source.column_slice(schema, ti).ok()?;
        let ColumnSlice::Timestamp(ts) = slice else {
            return None;
        };
        let seg = ts.get(range.clone())?;
        if seg.is_empty() || seg.first().copied() == Some(crate::types::TIMESTAMP_NULL) {
            return None; // NULLs present: leave whole (safe)
        }
        let mut start = range.start;
        let mut end = range.end;
        if desc {
            start = end.saturating_sub(k).max(range.start);
            while start > range.start && ts[start - 1] == ts[start] {
                start -= 1;
            }
        } else {
            end = (start + k).min(range.end);
            while end < range.end && ts[end] == ts[end - 1] {
                end += 1;
            }
        }
        Some(start..end)
    };
    match sel {
        SourceSelection::Range(range) => {
            if source_ts_sorted(handle, date, schema, source, designated) {
                return match ts_of(range.clone()) {
                    Some(r) => SourceSelection::Range(r),
                    None => SourceSelection::Range(range),
                };
            }
            // Parted body under a full range: trim per slice.
            if let Some((_, pi)) = source_parted(handle, date, schema, source) {
                let body = pi.body_rows().min(range.end);
                let mut ranges = Vec::new();
                for w in pi.offsets().windows(2) {
                    let sl = w[0] as usize..(w[1] as usize).min(body);
                    if sl.end <= sl.start {
                        continue;
                    }
                    ranges.push(ts_of(sl.clone()).unwrap_or(sl));
                }
                if range.end > body {
                    ranges.push(body..range.end); // tail: whole (unsorted)
                }
                return SourceSelection::Ranges(ranges);
            }
            SourceSelection::Range(range)
        }
        SourceSelection::Ranges(ranges) => {
            let has_null_free = ranges.iter().all(|r| {
                // Cheap null probe via first element only.
                match source.column_slice(schema, ti) {
                    Ok(ColumnSlice::Timestamp(ts)) => {
                        ts.get(r.start).copied() != Some(crate::types::TIMESTAMP_NULL)
                    }
                    _ => false,
                }
            });
            if !has_null_free {
                return SourceSelection::Ranges(ranges);
            }
            SourceSelection::Ranges(
                ranges
                    .into_iter()
                    .map(|r| ts_of(r.clone()).unwrap_or(r))
                    .collect(),
            )
        }
        SourceSelection::Positions(positions) => {
            if positions.len() <= k || !source_ts_sorted(handle, date, schema, source, designated) {
                return SourceSelection::Positions(positions);
            }
            let Ok(slice) = source.column_slice(schema, ti) else {
                return SourceSelection::Positions(positions);
            };
            let ColumnSlice::Timestamp(ts) = slice else {
                return SourceSelection::Positions(positions);
            };
            // Ascending storage positions on a sorted partition are
            // ts-ascending; NULLs (i64::MIN) sit at the front.
            if ts.get(positions[0] as usize).copied() == Some(crate::types::TIMESTAMP_NULL) {
                return SourceSelection::Positions(positions);
            }
            if desc {
                let mut start = positions.len() - k;
                let boundary = ts[positions[start] as usize];
                while start > 0 && ts[positions[start - 1] as usize] == boundary {
                    start -= 1;
                }
                SourceSelection::Positions(positions[start..].to_vec())
            } else {
                let mut end = k.min(positions.len());
                let boundary = ts[positions[end - 1] as usize];
                while end < positions.len() && ts[positions[end] as usize] == boundary {
                    end += 1;
                }
                SourceSelection::Positions(positions[..end].to_vec())
            }
        }
    }
}

/// Whether `conjunct` is a designated-ts bound comparison (or a
/// fully-constant `BETWEEN`) of exactly the forms
/// [`prune_from_where`] folds into the inclusive
/// `[Pruning::lo, Pruning::hi]` bounds. Such a conjunct is enforced
/// by any selection intersected with those bounds — provided a real
/// lower bound (`lo > i64::MIN`) was applied, which also excludes
/// NULL-ts rows (sentinel `i64::MIN` compares below every real bound,
/// but a NULL comparison is UNKNOWN, not true; with no lower bound
/// the intersected slice can still contain NULL-ts rows).
fn conjunct_ts_bound(
    conjunct: &Expr,
    designated: Option<usize>,
    dict: &SymSnapshot,
    now_ns: i64,
) -> bool {
    let Some(ti) = designated else {
        return false;
    };
    match conjunct {
        Expr::Binary {
            op, left, right, ..
        } if matches!(
            op,
            BinaryOp::Eq | BinaryOp::Gt | BinaryOp::Lt | BinaryOp::GtEq | BinaryOp::LtEq
        ) =>
        {
            normalize_cmp(op, left.as_ref(), right.as_ref(), ti, dict, now_ns)
                .0
                .is_some()
        }
        Expr::Between {
            expr,
            low,
            high,
            negated: false,
        } => {
            is_designated_column(expr, ti)
                && const_timestamp(low, dict, now_ns).is_some()
                && const_timestamp(high, dict, now_ns).is_some()
        }
        _ => false,
    }
}

/// Per-conjunct "selection enforces this conjunct exactly" mask for
/// [`attr_selection`]: `ts_exact` marks every [`conjunct_ts_bound`]
/// conjunct (only when the selection was actually intersected with
/// pruning bounds carrying a `> i64::MIN` lower bound);
/// `sym_conjunct` marks the one symbol eq/IN conjunct the selection
/// was built from. Callers may skip re-evaluating masked conjuncts
/// over the selected rows: every selected row satisfies them (the
/// Q11 shape: parted symbol slice intersected with the day window
/// discharges all three WHERE conjuncts).
fn selection_enforced_mask(
    conjuncts: &[Expr],
    designated: Option<usize>,
    dict: &SymSnapshot,
    now_ns: i64,
    ts_exact: bool,
    sym_conjunct: Option<usize>,
) -> Vec<bool> {
    conjuncts
        .iter()
        .enumerate()
        .map(|(i, c)| {
            sym_conjunct == Some(i) || (ts_exact && conjunct_ts_bound(c, designated, dict, now_ns))
        })
        .collect()
}

/// Compute the attribute selection for one partition source. Falls back
/// to the full range whenever attributes are disabled, unavailable, or
/// the grouped candidate is not selective enough (<= 10% of rows).
///
/// Also returns the per-conjunct enforced mask (see
/// [`selection_enforced_mask`]) aligned with `conjuncts`.
#[allow(clippy::too_many_arguments)]
fn attr_selection(
    handle: &TableHandle,
    date: Date,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
    designated: Option<usize>,
    pruning: &Pruning,
    conjuncts: &[Expr],
    dict: &SymSnapshot,
    now_ns: i64,
    use_attributes: bool,
) -> (SourceSelection, Vec<bool>) {
    let rows = source.row_count();
    let full = SourceSelection::Range(0..rows);
    let no_mask = || vec![false; conjuncts.len()];
    if !use_attributes || rows == 0 {
        return (full, no_mask());
    }
    // A ts intersect/trim only discharges ts conjuncts when it
    // applied a lower bound above the NULL sentinel (see
    // `conjunct_ts_bound`).
    let lo_exact = pruning.lo.is_some_and(|v| v != i64::MIN);
    // Sorted-timestamp narrowing.
    let ts_range: Option<std::ops::Range<usize>> = if let (Some(ts_idx), Some(def)) =
        (designated, designated.and_then(|i| schema.get(i)))
    {
        if pruning.lo.is_some() || pruning.hi.is_some() {
            let sorted = match source {
                PartitionSource::Disk { partition, .. } => {
                    partition.sorted_attr(&def.name).unwrap_or(false)
                }
                PartitionSource::Mem { .. } => handle.mem_sorted_flag(date),
                PartitionSource::Empty { .. } => false,
            };
            if sorted {
                match source.column_slice(schema, ts_idx) {
                    Ok(ColumnSlice::Timestamp(v)) => Some(crate::attributes::binary_search_range(
                        v,
                        pruning.lo.unwrap_or(i64::MIN),
                        pruning.hi.unwrap_or(i64::MAX),
                    )),
                    _ => None,
                }
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };
    // Parted body (Phase 7a): exact symbol slices, ts-windowed per
    // slice; a non-empty tail segment unions in as positions.
    if let Some((pcol, pi)) = source_parted(handle, date, schema, source) {
        let body = pi.body_rows().min(rows);
        let tail_nonempty = body < rows;
        // Lazy (Phase 7c Q3cold/Q1): only touch the ts column file
        // when a ts bound actually needs it. Without bounds the
        // slice is unused (symbol slices / tail union are exact
        // without it), and opening it faults in a whole cold column.
        let ts_slice: Option<&[i64]> = match designated {
            Some(ti) if pruning.lo.is_some() || pruning.hi.is_some() => {
                match source.column_slice(schema, ti) {
                    Ok(ColumnSlice::Timestamp(v)) => Some(v),
                    _ => None,
                }
            }
            _ => None,
        };
        if let Some((gcol, gci, ids)) = grouped_symbol_ids(conjuncts, schema, dict, now_ns) {
            if gcol == pcol {
                let (lo, hi) = (pruning.lo, pruning.hi);
                let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
                for &id in &ids {
                    let sl = pi.slice(id);
                    let sl = sl.start..sl.end.min(body);
                    let sl = match ts_slice {
                        Some(ts) => slice_ts_intersect(ts, sl, lo, hi),
                        None => sl,
                    };
                    if sl.end > sl.start {
                        ranges.push(sl);
                    }
                }
                if !tail_nonempty {
                    // Exact symbol slices, ts-intersected when a ts
                    // slice was available: both conjunct kinds are
                    // discharged (ts only under the lo_exact guard).
                    let ts_exact = ts_slice.is_some() && lo_exact;
                    return (
                        SourceSelection::Ranges(ranges),
                        selection_enforced_mask(
                            conjuncts,
                            designated,
                            dict,
                            now_ns,
                            ts_exact,
                            Some(gci),
                        ),
                    );
                }
                let mut positions: Vec<u32> = Vec::new();
                for r in &ranges {
                    positions.extend(r.start as u32..r.end as u32);
                }
                match ts_slice {
                    Some(ts) if lo.is_some() || hi.is_some() => {
                        for (p, &t) in ts.iter().enumerate().take(rows).skip(body) {
                            if lo.is_none_or(|v| t >= v) && hi.is_none_or(|v| t <= v) {
                                positions.push(p as u32);
                            }
                        }
                    }
                    _ => positions.extend(body as u32..rows as u32),
                }
                positions.sort_unstable();
                positions.dedup();
                // Tail rows carry arbitrary symbols, so only the ts
                // conjuncts are discharged here (body slices were
                // intersected and tail rows ts-filtered, both only
                // when `ts_slice` was available).
                let ts_exact = ts_slice.is_some() && lo_exact;
                return (
                    SourceSelection::Positions(positions),
                    selection_enforced_mask(conjuncts, designated, dict, now_ns, ts_exact, None),
                );
            }
        }
        // Timestamp-window-only probe over a fully sealed body.
        if !tail_nonempty && (pruning.lo.is_some() || pruning.hi.is_some()) {
            if let Some(ts) = ts_slice {
                let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
                for w in pi.offsets().windows(2) {
                    let sl = slice_ts_intersect(
                        ts,
                        w[0] as usize..w[1] as usize,
                        pruning.lo,
                        pruning.hi,
                    );
                    if sl.end > sl.start {
                        ranges.push(sl);
                    }
                }
                return (
                    SourceSelection::Ranges(ranges),
                    selection_enforced_mask(conjuncts, designated, dict, now_ns, lo_exact, None),
                );
            }
        }
    }
    // Grouped-index positions for a selective symbol predicate.
    if let Some((col_idx, gci, ids)) = grouped_symbol_ids(conjuncts, schema, dict, now_ns) {
        let col_name = schema.get(col_idx).map(|c| c.name.clone());
        let index: Option<Arc<crate::attributes::GroupIndex>> = match source {
            PartitionSource::Disk { partition, .. } => col_name
                .as_deref()
                .and_then(|n| partition.group_index(n).ok()),
            PartitionSource::Mem { .. } => match source.column_slice(schema, col_idx) {
                Ok(ColumnSlice::Symbol(v)) => handle.mem_group_index(date, col_idx, v),
                _ => None,
            },
            PartitionSource::Empty { .. } => None,
        };
        if let (Some(index), Some(_)) = (index, col_name) {
            let mut positions: Vec<u32> = Vec::new();
            for &id in &ids {
                positions.extend_from_slice(index.positions(id));
            }
            if ids.len() > 1 {
                positions.sort_unstable();
                positions.dedup();
            }
            // Selectivity gate: at most ~10% of the partition.
            if positions.len().saturating_mul(10) <= rows {
                let ts_trimmed = ts_range.is_some();
                if let Some(range) = &ts_range {
                    let start = positions.partition_point(|&p| (p as usize) < range.start);
                    let end = positions.partition_point(|&p| (p as usize) < range.end);
                    positions = positions.get(start..end).unwrap_or(&[]).to_vec();
                }
                return (
                    SourceSelection::Positions(positions),
                    selection_enforced_mask(
                        conjuncts,
                        designated,
                        dict,
                        now_ns,
                        ts_trimmed && lo_exact,
                        Some(gci),
                    ),
                );
            }
        }
    }
    match ts_range {
        Some(r) => (
            SourceSelection::Range(r),
            selection_enforced_mask(conjuncts, designated, dict, now_ns, lo_exact, None),
        ),
        None => (full, no_mask()),
    }
}

/// Fold one selection into the scan statistics.
fn attr_stats_add(stats: &mut ExecStats, rows: usize, sel: &SourceSelection) {
    let kept = sel.len();
    match sel {
        SourceSelection::Range(_) => {
            if kept < rows {
                stats.rows_skipped_by_ts_search += (rows - kept) as u64;
            }
        }
        SourceSelection::Positions(_) | SourceSelection::Ranges(_) => {
            stats.rows_skipped_by_group_index += rows.saturating_sub(kept) as u64;
        }
    }
}

// ---------------------------------------------------------------------------
// Row / entry plumbing
// ---------------------------------------------------------------------------

/// One output row during finalization (projected values + sort keys).
#[derive(Debug)]
struct Entry {
    values: Vec<Value>,
    keys: Vec<Value>,
}

/// Compare two sort keys under one `ORDER BY` item.
fn compare_key(a: &Value, b: &Value, item: &OrderItem, dict: &SymSnapshot) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let nulls_first = item.nulls_first.unwrap_or(item.desc);
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let ord = compare_values(a, b, dict);
            if item.desc {
                ord.reverse()
            } else {
                ord
            }
        }
    }
}

fn sort_entries(
    entries: &mut Vec<Entry>,
    order_by: &[OrderItem],
    dict: &SymSnapshot,
    cancel: Option<&CancelToken>,
) -> Result<()> {
    if order_by.is_empty() || entries.len() < 2 {
        return check_token(cancel);
    }
    // Already-ordered skip (Phase 7c Q11): clustered slices and
    // window outputs arrive ts-ordered; a stable sort would keep
    // that order, so detect it with one linear pass instead of
    // paying O(n log n) comparisons.
    let cmp_pair = |a: &Entry, b: &Entry| -> std::cmp::Ordering {
        for (idx, item) in order_by.iter().enumerate() {
            let ord = compare_key(&a.keys[idx], &b.keys[idx], item, dict);
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    };
    if let Some(token) = cancel {
        token.check()?;
        let mut already = true;
        for (wi, w) in entries.windows(2).enumerate() {
            if wi & (CHUNK_ROWS - 1) == 0 {
                token.check()?;
            }
            if cmp_pair(&w[0], &w[1]) == std::cmp::Ordering::Greater {
                already = false;
                break;
            }
        }
        if already {
            return Ok(());
        }
        // Cancellable path: merge-sort row indexes (checking per
        // chunk of merges), then reorder the entries by permutation.
        let mut perm: Vec<u32> = (0..entries.len() as u32).collect();
        merge_sort_cancellable(
            &mut perm,
            |&a, &b| cmp_pair(&entries[a as usize], &entries[b as usize]),
            cancel,
        )?;
        let mut taken: Vec<Option<Entry>> = std::mem::take(entries).into_iter().map(Some).collect();
        let mut reordered: Vec<Entry> = Vec::with_capacity(taken.len());
        for &i in &perm {
            match taken.get_mut(i as usize).and_then(Option::take) {
                Some(entry) => reordered.push(entry),
                None => return Err(internal_err("sort permutation lost an entry")),
            }
        }
        *entries = reordered;
        return Ok(());
    }
    if entries
        .windows(2)
        .all(|w| cmp_pair(&w[0], &w[1]) != std::cmp::Ordering::Greater)
    {
        return Ok(());
    }
    entries.sort_by(|a, b| cmp_pair(a, b));
    Ok(())
}

fn apply_distinct(entries: Vec<Entry>) -> Vec<Entry> {
    let mut seen: HashSet<Vec<KeyVal>> = HashSet::new();
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        let key: Vec<KeyVal> = entry.values.iter().map(KeyVal::of).collect();
        if seen.insert(key) {
            out.push(entry);
        }
    }
    out
}

fn apply_offset_limit(mut entries: Vec<Entry>, offset: usize, limit: Option<usize>) -> Vec<Entry> {
    if offset >= entries.len() {
        return Vec::new();
    }
    if offset > 0 {
        entries.drain(0..offset);
    }
    if let Some(limit) = limit {
        entries.truncate(limit);
    }
    entries
}

fn entries_to_result_set(plan: &SelectPlan, entries: Vec<Entry>) -> Result<ResultSet> {
    let rows: Vec<Vec<Value>> = entries.into_iter().map(|e| e.values).collect();
    ResultSet::from_owned_rows(plan.output_names(), &plan.output_types(), rows)
}

// ---------------------------------------------------------------------------
// Hashable group keys
// ---------------------------------------------------------------------------

/// Hashable rendering of a [`Value`] for grouping/distinct keys.
#[derive(Clone, PartialEq, Eq, Hash)]
enum KeyVal {
    Null,
    Bool(bool),
    Long(i64),
    /// `f64::to_bits`, with `-0.0` normalized to `0.0`.
    Float(u64),
    Text(String),
    Timestamp(i64),
    /// Canonical decimal key (`Decimal::canonical_key`): equal iff
    /// the values are equal (`1.0` and `1.00` share a key).
    Numeric(String),
}

impl KeyVal {
    fn of(value: &Value) -> KeyVal {
        match value {
            Value::Null => KeyVal::Null,
            Value::Bool(b) => KeyVal::Bool(*b),
            Value::Long(v) => KeyVal::Long(*v),
            Value::Float(f) => KeyVal::Float(if *f == 0.0 {
                0.0f64.to_bits()
            } else {
                f.to_bits()
            }),
            Value::Text(s) => KeyVal::Text(s.clone()),
            Value::Timestamp(ns) => KeyVal::Timestamp(*ns),
            Value::Numeric(d) => KeyVal::Numeric(d.canonical_key()),
        }
    }
}

/// Group identity within (and merged across) chunk tasks.
#[derive(Clone, PartialEq, Eq, Hash)]
enum GroupKey {
    Empty,
    /// Single symbol-column group key: raw dictionary index (fast path).
    Sym(u32),
    Vals(Vec<KeyVal>),
}

// ---------------------------------------------------------------------------
// Aggregate state
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum AggKind {
    Count(u64),
    SumLong(i128, u64),
    SumFloat(f64, u64),
    /// Exact decimal sum for numeric arguments (generic path;
    /// `agg_mode` routes numeric-arg aggregates here).
    SumDecimal(Decimal, u64),
    AvgLong(i128, u64),
    AvgFloat(f64, u64),
    /// Exact decimal sum+count for numeric-argument averages.
    AvgDecimal(Decimal, u64),
    MinMax(Option<Value>, bool),
    First(Option<Value>),
    Last(Option<Value>),
    /// Welford running state `(n, mean, M2)` for stddev/variance;
    /// `sample` selects the n-1 denominator.
    Welford {
        /// Non-NULL count.
        n: u64,
        /// Running mean.
        mean: f64,
        /// Sum of squared deviations from the mean.
        m2: f64,
        /// First sample; `mean` is relative to this shift.
        shift: f64,
        /// `true` = sample (n-1), `false` = population (n).
        sample: bool,
        /// `true` = stddev (sqrt), `false` = variance.
        sqrt: bool,
    },
    /// Collected non-NULL values for `median` (generic path only).
    Median(Vec<Value>),
    /// Collected values (NULLs included) for `array_agg` (generic path).
    List(Vec<Value>),
    /// Collected non-NULL values + literal delimiter for `string_agg`.
    StrList(Vec<Value>, Option<String>),
}

/// Numerically stable Welford update of `(n, mean, m2)` with one
/// value, accumulated on deviations from `shift` (the first sample).
/// Shifting keeps the running mean small, so values clustered around
/// a large offset (e.g. 1e9) keep full precision — unshifted Welford
/// still loses ~ulp(offset) per step in the mean.
fn welford_push(n: &mut u64, mean: &mut f64, m2: &mut f64, shift: &mut f64, x: f64) {
    if *n == 0 {
        *shift = x;
    }
    let y = x - *shift;
    *n += 1;
    let delta = y - *mean;
    *mean += delta / *n as f64;
    *m2 += delta * (y - *mean);
}

/// Chan et al. parallel merge of Welford state `b` into `a`; the two
/// states may use different shifts (`mean` is relative to `shift`).
#[allow(clippy::too_many_arguments)]
fn welford_merge(
    an: &mut u64,
    amean: &mut f64,
    am2: &mut f64,
    ashift: &mut f64,
    bn: u64,
    bmean: f64,
    bm2: f64,
    bshift: f64,
) {
    if bn == 0 {
        return;
    }
    if *an == 0 {
        *an = bn;
        *amean = bmean;
        *am2 = bm2;
        *ashift = bshift;
        return;
    }
    let delta = (bshift + bmean) - (*ashift + *amean);
    let total = *an + bn;
    let actual = (*ashift + *amean) + delta * bn as f64 / total as f64;
    *am2 += bm2 + delta * delta * (*an as f64 * bn as f64 / total as f64);
    *amean = actual - *ashift;
    *an = total;
}

#[derive(Clone)]
struct AggState {
    kind: AggKind,
    /// Distinct-value set, when the aggregate is `DISTINCT`.
    seen: Option<HashSet<KeyVal>>,
}

fn fresh_agg_state(def: &AggregateDef) -> AggState {
    let kind = match def.func {
        AggFunc::Count => AggKind::Count(0),
        AggFunc::Sum => {
            // sum(real) accumulates in f64 and rounds to f32 at
            // finalize/append (§8.3 D16 deviation); sum(float) in f64;
            // integer-family sums accumulate i128 (PG widens to bigint,
            // and sum(bigint) finalizes to numeric via the def type);
            // numeric arguments accumulate exact Decimals (§11.4).
            if matches!(def.ty, SqlType::Float | SqlType::Real) {
                AggKind::SumFloat(0.0, 0)
            } else if matches!(def.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_))) {
                AggKind::SumDecimal(Decimal::zero(0), 0)
            } else {
                AggKind::SumLong(0, 0)
            }
        }
        AggFunc::Avg => {
            if matches!(
                def.arg.as_ref().map(|a| a.ty()),
                Some(SqlType::Float) | Some(SqlType::Real)
            ) {
                AggKind::AvgFloat(0.0, 0)
            } else if matches!(def.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_))) {
                AggKind::AvgDecimal(Decimal::zero(0), 0)
            } else {
                AggKind::AvgLong(0, 0)
            }
        }
        AggFunc::Min => AggKind::MinMax(None, false),
        AggFunc::Max => AggKind::MinMax(None, true),
        AggFunc::First => AggKind::First(None),
        AggFunc::Last => AggKind::Last(None),
        AggFunc::StddevSamp | AggFunc::StddevPop | AggFunc::VarSamp | AggFunc::VarPop => {
            AggKind::Welford {
                n: 0,
                mean: 0.0,
                m2: 0.0,
                shift: 0.0,
                sample: matches!(def.func, AggFunc::StddevSamp | AggFunc::VarSamp),
                sqrt: matches!(def.func, AggFunc::StddevSamp | AggFunc::StddevPop),
            }
        }
        AggFunc::Median => AggKind::Median(Vec::new()),
        AggFunc::ArrayAgg => AggKind::List(Vec::new()),
        AggFunc::StringAgg => AggKind::StrList(Vec::new(), def.delim.clone()),
    };
    AggState {
        kind,
        seen: if def.distinct {
            Some(HashSet::new())
        } else {
            None
        },
    }
}

fn float_value(f: f64) -> Value {
    if f.is_nan() {
        Value::Null
    } else {
        Value::Float(f)
    }
}

fn update_agg(
    state: &mut AggState,
    def: &AggregateDef,
    arg: Option<&Value>,
    dict: &SymSnapshot,
) -> Result<()> {
    match def.func {
        AggFunc::ArrayAgg => {
            // array_agg keeps NULLs (unlike the other aggregates).
            let Some(value) = arg else { return Ok(()) };
            if let AggKind::List(values) = &mut state.kind {
                values.push(value.clone());
            }
            Ok(())
        }
        AggFunc::StringAgg => {
            // string_agg skips NULL inputs (PostgreSQL semantics).
            let Some(value) = arg else { return Ok(()) };
            if value.is_null() {
                return Ok(());
            }
            if let AggKind::StrList(values, _) = &mut state.kind {
                values.push(value.clone());
            }
            Ok(())
        }
        AggFunc::Count => {
            if def.star {
                if let AggKind::Count(n) = &mut state.kind {
                    *n += 1;
                }
                return Ok(());
            }
            let Some(value) = arg else { return Ok(()) };
            if value.is_null() {
                return Ok(());
            }
            if let Some(seen) = &mut state.seen {
                if !seen.insert(KeyVal::of(value)) {
                    return Ok(());
                }
            }
            if let AggKind::Count(n) = &mut state.kind {
                *n += 1;
            }
            Ok(())
        }
        _ => {
            let Some(value) = arg else { return Ok(()) };
            if value.is_null() {
                return Ok(());
            }
            if let Some(seen) = &mut state.seen {
                if !seen.insert(KeyVal::of(value)) {
                    return Ok(());
                }
            }
            match (&mut state.kind, def.func) {
                (AggKind::SumLong(sum, n), AggFunc::Sum) => {
                    let v = match value {
                        Value::Long(x) => i128::from(*x),
                        Value::Float(f) => float_value_to_i128(*f)?,
                        _ => return Err(Error::TypeError("sum requires numeric values".into())),
                    };
                    *sum = sum
                        .checked_add(v)
                        .ok_or_else(|| Error::Overflow("sum overflowed".into()))?;
                    *n += 1;
                }
                (AggKind::SumFloat(sum, n), AggFunc::Sum) => {
                    *sum += value_as_f64(value)?;
                    *n += 1;
                }
                (AggKind::SumDecimal(sum, n), AggFunc::Sum) => {
                    let d = value_to_decimal(value)?;
                    *sum = sum.add(&d)?;
                    *n += 1;
                }
                (AggKind::AvgLong(sum, n), AggFunc::Avg) => {
                    let v = match value {
                        Value::Long(x) => i128::from(*x),
                        Value::Float(f) => float_value_to_i128(*f)?,
                        _ => return Err(Error::TypeError("avg requires numeric values".into())),
                    };
                    *sum = sum
                        .checked_add(v)
                        .ok_or_else(|| Error::Overflow("avg sum overflowed".into()))?;
                    *n += 1;
                }
                (AggKind::AvgFloat(sum, n), AggFunc::Avg) => {
                    *sum += value_as_f64(value)?;
                    *n += 1;
                }
                (AggKind::AvgDecimal(sum, n), AggFunc::Avg) => {
                    let d = value_to_decimal(value)?;
                    *sum = sum.add(&d)?;
                    *n += 1;
                }
                (AggKind::MinMax(best, is_max), AggFunc::Min | AggFunc::Max) => {
                    let replace = match best {
                        None => true,
                        Some(current) => {
                            let ord = compare_values(value, current, dict);
                            if *is_max {
                                ord == std::cmp::Ordering::Greater
                            } else {
                                ord == std::cmp::Ordering::Less
                            }
                        }
                    };
                    if replace {
                        *best = Some(value.clone());
                    }
                }
                (AggKind::First(slot), AggFunc::First) => {
                    if slot.is_none() {
                        *slot = Some(value.clone());
                    }
                }
                (AggKind::Last(slot), AggFunc::Last) => {
                    *slot = Some(value.clone());
                }
                (
                    AggKind::Welford {
                        n, mean, m2, shift, ..
                    },
                    AggFunc::StddevSamp | AggFunc::StddevPop | AggFunc::VarSamp | AggFunc::VarPop,
                ) => {
                    let x = value_as_f64(value)?;
                    welford_push(n, mean, m2, shift, x);
                }
                (AggKind::Median(values), AggFunc::Median) => {
                    values.push(value.clone());
                }
                _ => {
                    return Err(Error::TypeError(
                        "aggregate state kind mismatch (internal)".into(),
                    ))
                }
            }
            Ok(())
        }
    }
}

fn value_as_f64(value: &Value) -> Result<f64> {
    match value {
        Value::Long(x) => Ok(*x as f64),
        Value::Float(f) => Ok(*f),
        Value::Numeric(d) => Ok(d.to_f64()),
        _ => Err(Error::TypeError("expected a numeric value".into())),
    }
}

/// Exact-decimal view of an aggregate input value.
fn value_to_decimal(value: &Value) -> Result<Decimal> {
    Ok(match value {
        Value::Long(x) => Decimal::from_i64(*x),
        Value::Float(f) => Decimal::from_f64(*f),
        Value::Numeric(d) => d.clone(),
        _ => return Err(Error::TypeError("expected a numeric value".into())),
    })
}

fn float_value_to_i128(f: f64) -> Result<i128> {
    if !f.is_finite() {
        return Err(Error::TypeError(format!(
            "cannot accumulate non-finite double {f} in an integer aggregate"
        )));
    }
    Ok(f.trunc() as i128)
}

fn merge_agg(dst: &mut AggState, src: AggState, dict: &SymSnapshot) -> Result<()> {
    if let (Some(dst_seen), Some(src_seen)) = (&mut dst.seen, &src.seen) {
        dst_seen.extend(src_seen.iter().cloned());
    }
    // For COUNT(DISTINCT ..) the merged count is the size of the union,
    // not the sum of per-chunk counts.
    let distinct_count = dst.seen.as_ref().map(|seen| seen.len() as u64);
    match (&mut dst.kind, src.kind) {
        (AggKind::Count(n), AggKind::Count(m)) => {
            *n = distinct_count.unwrap_or(*n + m);
        }
        (AggKind::SumLong(a, x), AggKind::SumLong(b, y)) => {
            *a = a
                .checked_add(b)
                .ok_or_else(|| Error::Overflow("sum overflowed".into()))?;
            *x += y;
        }
        (AggKind::SumFloat(a, x), AggKind::SumFloat(b, y)) => {
            *a += b;
            *x += y;
        }
        (AggKind::AvgLong(a, x), AggKind::AvgLong(b, y)) => {
            *a = a
                .checked_add(b)
                .ok_or_else(|| Error::Overflow("avg sum overflowed".into()))?;
            *x += y;
        }
        (AggKind::AvgFloat(a, x), AggKind::AvgFloat(b, y)) => {
            *a += b;
            *x += y;
        }
        (AggKind::SumDecimal(a, x), AggKind::SumDecimal(b, y)) => {
            *a = a.add(&b)?;
            *x += y;
        }
        (AggKind::AvgDecimal(a, x), AggKind::AvgDecimal(b, y)) => {
            *a = a.add(&b)?;
            *x += y;
        }
        (AggKind::MinMax(dst_best, is_max), AggKind::MinMax(src_best, _)) => {
            if let Some(candidate) = src_best {
                let replace = match dst_best {
                    None => true,
                    Some(current) => {
                        let ord = compare_values(&candidate, current, dict);
                        if *is_max {
                            ord == std::cmp::Ordering::Greater
                        } else {
                            ord == std::cmp::Ordering::Less
                        }
                    }
                };
                if replace {
                    *dst_best = Some(candidate);
                }
            }
        }
        (AggKind::First(dst_slot), AggKind::First(src_slot)) => {
            if dst_slot.is_none() {
                *dst_slot = src_slot;
            }
        }
        (AggKind::Last(dst_slot), AggKind::Last(src_slot)) => {
            if src_slot.is_some() {
                *dst_slot = src_slot;
            }
        }
        (
            AggKind::Welford {
                n, mean, m2, shift, ..
            },
            AggKind::Welford {
                n: bn,
                mean: bmean,
                m2: bm2,
                shift: bshift,
                ..
            },
        ) => {
            welford_merge(n, mean, m2, shift, bn, bmean, bm2, bshift);
        }
        (AggKind::Median(dst), AggKind::Median(mut src)) => {
            dst.append(&mut src);
        }
        (AggKind::List(dst), AggKind::List(mut src)) => {
            dst.append(&mut src);
        }
        (AggKind::StrList(dst, _), AggKind::StrList(mut src, _)) => {
            dst.append(&mut src);
        }
        _ => {
            return Err(Error::TypeError(
                "aggregate state kind mismatch while merging (internal)".into(),
            ))
        }
    }
    Ok(())
}

fn finalize_agg(state: &AggState, def: &AggregateDef, dict: &SymSnapshot) -> Result<Value> {
    Ok(match &state.kind {
        AggKind::Count(n) => Value::Long(i64::try_from(*n).unwrap_or(i64::MAX)),
        AggKind::SumLong(sum, n) => {
            if *n == 0 {
                Value::Null
            } else if matches!(def.ty, SqlType::Numeric(_)) {
                // sum(bigint) → numeric (§11.4).
                Value::Numeric(Decimal::from_i128(*sum))
            } else {
                Value::Long(
                    i64::try_from(*sum)
                        .map_err(|_| Error::Overflow("sum overflowed i64".into()))?,
                )
            }
        }
        AggKind::SumDecimal(sum, n) => {
            if *n == 0 {
                Value::Null
            } else {
                Value::Numeric(sum.clone())
            }
        }
        AggKind::AvgDecimal(sum, n) => {
            if *n == 0 {
                Value::Null
            } else {
                Value::Numeric(sum.div(&Decimal::from_i64(*n as i64))?)
            }
        }
        AggKind::SumFloat(sum, n) => {
            if *n == 0 {
                Value::Null
            } else {
                float_value(*sum)
            }
        }
        AggKind::AvgLong(sum, n) => {
            if *n == 0 {
                Value::Null
            } else if matches!(def.ty, SqlType::Numeric(_)) {
                // avg(integer family) → exact numeric (§11.4).
                Value::Numeric(Decimal::from_i128(*sum).div(&Decimal::from_i64(*n as i64))?)
            } else {
                float_value(*sum as f64 / *n as f64)
            }
        }
        AggKind::AvgFloat(sum, n) => {
            if *n == 0 {
                Value::Null
            } else {
                float_value(sum / *n as f64)
            }
        }
        AggKind::MinMax(best, _) => best.clone().unwrap_or(Value::Null),
        AggKind::First(slot) | AggKind::Last(slot) => slot.clone().unwrap_or(Value::Null),
        AggKind::Welford {
            n,
            mean: _,
            m2,
            sample,
            sqrt,
            ..
        } => {
            let denom = if *sample { (*n).saturating_sub(1) } else { *n };
            if *n == 0 || denom == 0 {
                Value::Null
            } else {
                let var = (*m2 / denom as f64).max(0.0);
                float_value(if *sqrt { var.sqrt() } else { var })
            }
        }
        AggKind::Median(values) => median_value(values, dict)?,
        AggKind::List(values) => {
            if values.is_empty() {
                Value::Null
            } else {
                Value::Text(format_pg_array_literal(values))
            }
        }
        AggKind::StrList(values, delim) => match delim {
            None => Value::Null,
            Some(d) => {
                if values.is_empty() {
                    Value::Null
                } else {
                    let parts: Vec<String> = values
                        .iter()
                        .map(|v| v.to_text().unwrap_or_default())
                        .collect();
                    Value::Text(parts.join(d))
                }
            }
        },
    })
}

// ---------------------------------------------------------------------------
// Typed aggregate kernels (fast path)
// ---------------------------------------------------------------------------

/// Median of collected non-NULL values (sorted copy): odd n takes the
/// middle value, even n averages the two middles for numeric/timestamp
/// inputs and takes the lower middle otherwise. Long middles report as
/// float (matching the planned `median` result type).
fn median_value(values: &[Value], dict: &SymSnapshot) -> Result<Value> {
    if values.is_empty() {
        return Ok(Value::Null);
    }
    let mut sorted: Vec<Value> = values.to_vec();
    sorted.sort_by(|a, b| compare_values(a, b, dict));
    let n = sorted.len();
    let mid = n / 2;
    if n % 2 == 1 {
        return Ok(match &sorted[mid] {
            Value::Long(v) => float_value(*v as f64),
            other => other.clone(),
        });
    }
    let (a, b) = (&sorted[mid - 1], &sorted[mid]);
    Ok(match (a, b) {
        (Value::Long(x), Value::Long(y)) => float_value((*x as f64 + *y as f64) / 2.0),
        (Value::Float(x), Value::Float(y)) => float_value((x + y) / 2.0),
        (Value::Long(x), Value::Float(y)) => float_value((*x as f64 + y) / 2.0),
        (Value::Float(x), Value::Long(y)) => float_value((x + *y as f64) / 2.0),
        (Value::Timestamp(x), Value::Timestamp(y)) => Value::Timestamp(x + (y - x) / 2),
        (Value::Numeric(x), Value::Numeric(y)) => {
            Value::Numeric(x.add(y)?.div(&Decimal::from_i64(2))?)
        }
        _ => a.clone(),
    })
}

/// Render collected values as a PostgreSQL array literal (`{1,2,NULL}`),
/// quoting elements that contain separators/whitespace or read as NULL.
fn format_pg_array_literal(values: &[Value]) -> String {
    let mut out = String::from("{");
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        if v.is_null() {
            out.push_str("NULL");
            continue;
        }
        let s = v.to_text().unwrap_or_default();
        let needs_quote = s.is_empty()
            || s.eq_ignore_ascii_case("NULL")
            || s.chars()
                .any(|c| matches!(c, ',' | '{' | '}' | '"' | '\\') || c.is_whitespace());
        if needs_quote {
            out.push('"');
            for c in s.chars() {
                if c == '"' || c == '\\' {
                    out.push('\\');
                }
                out.push(c);
            }
            out.push('"');
        } else {
            out.push_str(&s);
        }
    }
    out.push('}');
    out
}

fn internal_err(what: &str) -> Error {
    Error::TypeError(format!("internal: {what}"))
}

/// FxHash-style hasher (rotate/xor/multiply over 64-bit words). Much
/// cheaper than SipHash for the short integer/text keys hashed per row
/// in grouping; quality only needs to defend against adversarial inputs
/// within a single query's chunk-local tables, where keys come from the
/// table data itself.
#[derive(Default)]
struct FxHasher {
    hash: u64,
}

const FX_SEED: u64 = 0x517c_c1b7_2722_0a95;

impl FxHasher {
    #[inline]
    fn add(&mut self, word: u64) {
        self.hash = (self.hash.rotate_left(5) ^ word).wrapping_mul(FX_SEED);
    }
}

impl Hasher for FxHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }

    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        while bytes.len() >= 8 {
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&bytes[..8]);
            self.add(u64::from_le_bytes(buf));
            bytes = &bytes[8..];
        }
        if !bytes.is_empty() {
            let mut buf = [0u8; 8];
            buf[..bytes.len()].copy_from_slice(bytes);
            self.add(u64::from_le_bytes(buf));
        }
    }

    #[inline]
    fn write_u8(&mut self, n: u8) {
        self.add(u64::from(n));
    }

    #[inline]
    fn write_u32(&mut self, n: u32) {
        self.add(u64::from(n));
    }

    #[inline]
    fn write_u64(&mut self, n: u64) {
        self.add(n);
    }

    #[inline]
    fn write_usize(&mut self, n: usize) {
        self.add(n as u64);
    }

    #[inline]
    fn write_i64(&mut self, n: i64) {
        self.add(n as u64);
    }
}

type FxBuild = BuildHasherDefault<FxHasher>;
type FxHashMap<K, V> = HashMap<K, V, FxBuild>;

fn fx_map_with_capacity<K, V>(capacity: usize) -> FxHashMap<K, V> {
    HashMap::with_capacity_and_hasher(capacity, FxBuild::default())
}

/// Fixed-size packed group key: up to four 64-bit words plus a NULL
/// bitmask and the arity. Single Long/Timestamp/Bool keys hash their
/// value word directly; multi-key grouping packs each key's word here.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct PackedKey {
    w: [u64; 4],
    nulls: u32,
    len: u32,
}

/// Open-addressing single-word key table for the one-key packed
/// grouping path: 16-byte slots, linear probing, one Fx-style mix per
/// probe. The NULL flag rides in the top bit of the stored gid
/// (`u32::MAX` marks an empty slot; real gids are far below 2^31).
#[derive(Clone, Copy)]
struct SingleSlot {
    word: u64,
    gid: u32,
}

struct SingleTable {
    slots: Vec<SingleSlot>,
    mask: usize,
    used: usize,
}

const SINGLE_EMPTY: u32 = u32::MAX;
const SINGLE_NULL_BIT: u32 = 1 << 31;

impl SingleTable {
    fn new() -> Self {
        let cap = 2048usize;
        SingleTable {
            slots: vec![
                SingleSlot {
                    word: 0,
                    gid: SINGLE_EMPTY
                };
                cap
            ],
            mask: cap - 1,
            used: 0,
        }
    }

    #[inline]
    fn hash(word: u64, is_null: bool) -> usize {
        let mut h = word ^ u64::from(is_null).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        h = h.rotate_left(27).wrapping_mul(FX_SEED);
        h ^= h >> 29;
        h as usize
    }

    /// `(gid, inserted)` for `word`; `new_gid` is stored on a miss.
    fn get_or_insert(&mut self, word: u64, is_null: bool, new_gid: u32) -> (u32, bool) {
        loop {
            let mut idx = Self::hash(word, is_null) & self.mask;
            loop {
                let slot = self.slots[idx];
                if slot.gid == SINGLE_EMPTY {
                    if (self.used + 1) * 10 > self.slots.len() * 7 {
                        self.grow();
                        break;
                    }
                    self.slots[idx] = SingleSlot {
                        word,
                        gid: new_gid | if is_null { SINGLE_NULL_BIT } else { 0 },
                    };
                    self.used += 1;
                    return (new_gid, true);
                }
                if slot.word == word && ((slot.gid >> 31) == u32::from(is_null)) {
                    return (slot.gid & !SINGLE_NULL_BIT, false);
                }
                idx = (idx + 1) & self.mask;
            }
        }
    }

    fn grow(&mut self) {
        let new_cap = self.slots.len() * 2;
        let new_mask = new_cap - 1;
        let mut new_slots = vec![
            SingleSlot {
                word: 0,
                gid: SINGLE_EMPTY
            };
            new_cap
        ];
        for slot in self.slots.iter().filter(|s| s.gid != SINGLE_EMPTY) {
            let is_null = slot.gid & SINGLE_NULL_BIT != 0;
            let mut idx = Self::hash(slot.word, is_null) & new_mask;
            while new_slots[idx].gid != SINGLE_EMPTY {
                idx = (idx + 1) & new_mask;
            }
            new_slots[idx] = *slot;
        }
        self.slots = new_slots;
        self.mask = new_mask;
    }
}

/// Canonical grouping word for a float key (`-0.0` folds into `0.0`,
/// matching `KeyVal::of`).
#[inline]
fn f64_key_word(f: f64) -> u64 {
    if f == 0.0 {
        0.0f64.to_bits()
    } else {
        f.to_bits()
    }
}

/// Symbol dictionary indexes that are NULL or outside the query's
/// dictionary snapshot canonicalize to the NULL group (the generic path
/// resolves missing indexes to NULL values).
#[inline]
fn canon_symbol(idx: u32, dict_len: usize) -> u32 {
    if idx != SYMBOL_NULL && (idx as usize) < dict_len {
        idx
    } else {
        SYMBOL_NULL
    }
}

/// SoA-friendly per-group accumulator for the typed path. First/Last
/// hold a chunk row index during accumulation and are materialized to
/// `Val` once per distinct group at chunk end.
#[derive(Clone)]
enum Acc {
    Count(u64),
    SumLong(i128, u64),
    SumFloat(f64, u64),
    AvgLong(i128, u64),
    AvgFloat(f64, u64),
    MinMaxI(Option<i64>, bool),
    MinMaxTS(Option<i64>, bool),
    MinMaxF(Option<f64>, bool),
    MinMaxB(Option<u8>, bool),
    FirstIdx(Option<usize>),
    LastIdx(Option<usize>),
    /// Materialized first/last value (post-chunk-end).
    Val(Option<Value>),
    /// Welford running state `(n, mean, m2)` for stddev/variance.
    Welford {
        /// Non-NULL count.
        n: u64,
        /// Running mean.
        mean: f64,
        /// Sum of squared deviations.
        m2: f64,
        /// First sample; `mean` is relative to this shift.
        shift: f64,
        /// `true` = sample (n-1), `false` = population (n).
        sample: bool,
        /// `true` = stddev (sqrt), `false` = variance.
        sqrt: bool,
    },
}

fn fresh_acc(def: &AggregateDef) -> Acc {
    match def.func {
        AggFunc::Count => Acc::Count(0),
        AggFunc::Sum => {
            if matches!(def.ty, SqlType::Float | SqlType::Real) {
                Acc::SumFloat(0.0, 0)
            } else {
                Acc::SumLong(0, 0)
            }
        }
        AggFunc::Avg => {
            if matches!(
                def.arg.as_ref().map(|a| a.ty()),
                Some(SqlType::Float) | Some(SqlType::Real)
            ) {
                Acc::AvgFloat(0.0, 0)
            } else {
                Acc::AvgLong(0, 0)
            }
        }
        AggFunc::Min => match def.ty {
            SqlType::Float | SqlType::Real => Acc::MinMaxF(None, false),
            SqlType::Timestamp => Acc::MinMaxTS(None, false),
            SqlType::Bool => Acc::MinMaxB(None, false),
            _ => Acc::MinMaxI(None, false),
        },
        AggFunc::Max => match def.ty {
            SqlType::Float | SqlType::Real => Acc::MinMaxF(None, true),
            SqlType::Timestamp => Acc::MinMaxTS(None, true),
            SqlType::Bool => Acc::MinMaxB(None, true),
            _ => Acc::MinMaxI(None, true),
        },
        AggFunc::First => Acc::FirstIdx(None),
        AggFunc::Last => Acc::LastIdx(None),
        AggFunc::StddevSamp | AggFunc::StddevPop | AggFunc::VarSamp | AggFunc::VarPop => {
            Acc::Welford {
                n: 0,
                mean: 0.0,
                m2: 0.0,
                shift: 0.0,
                sample: matches!(def.func, AggFunc::StddevSamp | AggFunc::VarSamp),
                sqrt: matches!(def.func, AggFunc::StddevSamp | AggFunc::StddevPop),
            }
        }
        // Median/array_agg are routed to the generic path by `agg_mode`.
        AggFunc::Median | AggFunc::ArrayAgg | AggFunc::StringAgg => Acc::Val(None),
    }
}

fn finalize_acc(acc: &Acc, def: &AggregateDef) -> Result<Value> {
    Ok(match acc {
        Acc::Count(n) => Value::Long(i64::try_from(*n).unwrap_or(i64::MAX)),
        Acc::SumLong(sum, n) => {
            if *n == 0 {
                Value::Null
            } else if matches!(def.ty, SqlType::Numeric(_)) {
                Value::Numeric(Decimal::from_i128(*sum))
            } else {
                Value::Long(
                    i64::try_from(*sum)
                        .map_err(|_| Error::Overflow("sum overflowed i64".into()))?,
                )
            }
        }
        Acc::SumFloat(sum, n) => {
            if *n == 0 {
                Value::Null
            } else {
                float_value(*sum)
            }
        }
        Acc::AvgLong(sum, n) => {
            if *n == 0 {
                Value::Null
            } else if matches!(def.ty, SqlType::Numeric(_)) {
                Value::Numeric(Decimal::from_i128(*sum).div(&Decimal::from_i64(*n as i64))?)
            } else {
                float_value(*sum as f64 / *n as f64)
            }
        }
        Acc::AvgFloat(sum, n) => {
            if *n == 0 {
                Value::Null
            } else {
                float_value(sum / *n as f64)
            }
        }
        Acc::MinMaxI(best, _) => best.map_or(Value::Null, Value::Long),
        Acc::MinMaxTS(best, _) => best.map_or(Value::Null, Value::Timestamp),
        Acc::MinMaxF(best, _) => best.map_or(Value::Null, float_value),
        Acc::MinMaxB(best, _) => best.map_or(Value::Null, |b| Value::Bool(b != 0)),
        Acc::Val(v) => v.clone().unwrap_or(Value::Null),
        Acc::FirstIdx(_) | Acc::LastIdx(_) => Value::Null,
        Acc::Welford {
            n,
            m2,
            sample,
            sqrt,
            ..
        } => {
            let denom = if *sample { (*n).saturating_sub(1) } else { *n };
            if *n == 0 || denom == 0 {
                Value::Null
            } else {
                let var = (*m2 / denom as f64).max(0.0);
                float_value(if *sqrt { var.sqrt() } else { var })
            }
        }
    })
}

fn merge_acc(dst: &mut Acc, src: Acc, def: &AggregateDef, dict: &SymSnapshot) -> Result<()> {
    match (dst, src) {
        (Acc::Count(n), Acc::Count(m)) => {
            *n += m;
        }
        (Acc::SumLong(a, x), Acc::SumLong(b, y)) => {
            *a = a
                .checked_add(b)
                .ok_or_else(|| Error::Overflow("sum overflowed".into()))?;
            *x += y;
        }
        (Acc::SumFloat(a, x), Acc::SumFloat(b, y)) => {
            *a += b;
            *x += y;
        }
        (Acc::AvgLong(a, x), Acc::AvgLong(b, y)) => {
            *a = a
                .checked_add(b)
                .ok_or_else(|| Error::Overflow("avg sum overflowed".into()))?;
            *x += y;
        }
        (Acc::AvgFloat(a, x), Acc::AvgFloat(b, y)) => {
            *a += b;
            *x += y;
        }
        (Acc::MinMaxI(db, mx), Acc::MinMaxI(sb, _)) => merge_best_i(db, *mx, sb),
        (Acc::MinMaxTS(db, mx), Acc::MinMaxTS(sb, _)) => merge_best_i(db, *mx, sb),
        (Acc::MinMaxF(db, mx), Acc::MinMaxF(sb, _)) => {
            if let Some(c) = sb.filter(|v| !v.is_nan()) {
                let replace = match db {
                    None => true,
                    Some(cur) => {
                        if *mx {
                            c > *cur
                        } else {
                            c < *cur
                        }
                    }
                };
                if replace {
                    *db = Some(c);
                }
            }
        }
        (Acc::MinMaxB(db, mx), Acc::MinMaxB(sb, _)) => {
            if let Some(c) = sb {
                let replace = match db {
                    None => true,
                    Some(cur) => {
                        if *mx {
                            c > *cur
                        } else {
                            c < *cur
                        }
                    }
                };
                if replace {
                    *db = Some(c);
                }
            }
        }
        (
            Acc::Welford {
                n, mean, m2, shift, ..
            },
            Acc::Welford {
                n: bn,
                mean: bmean,
                m2: bm2,
                shift: bshift,
                ..
            },
        ) => {
            welford_merge(n, mean, m2, shift, bn, bmean, bm2, bshift);
        }
        (Acc::Val(d), Acc::Val(s)) => match def.func {
            AggFunc::First => {
                if d.is_none() {
                    *d = s;
                }
            }
            AggFunc::Last => {
                if s.is_some() {
                    *d = s;
                }
            }
            AggFunc::Min | AggFunc::Max => {
                if let Some(candidate) = s {
                    let is_max = def.func == AggFunc::Max;
                    let replace = match d {
                        None => true,
                        Some(cur) => {
                            let ord = compare_values(&candidate, cur, dict);
                            if is_max {
                                ord == std::cmp::Ordering::Greater
                            } else {
                                ord == std::cmp::Ordering::Less
                            }
                        }
                    };
                    if replace {
                        *d = Some(candidate);
                    }
                }
            }
            _ => return Err(internal_err("unexpected materialized accumulator")),
        },
        _ => return Err(internal_err("accumulator kind mismatch while merging")),
    }
    Ok(())
}

fn merge_best_i(best: &mut Option<i64>, is_max: bool, src: Option<i64>) {
    if let Some(c) = src {
        let replace = match best {
            None => true,
            Some(cur) => {
                if is_max {
                    c > *cur
                } else {
                    c < *cur
                }
            }
        };
        if replace {
            *best = Some(c);
        }
    }
}

/// Typed view over one aggregate argument vector.
enum ArgCol<'a> {
    I(I64Col<'a>),
    F(F64Col<'a>),
    B(BoolCol<'a>),
    Sym(&'a [u32]),
    Text(&'a [Option<String>]),
    Any(&'a Vector<'a>),
}

fn arg_col<'a>(v: &'a Vector<'a>) -> ArgCol<'a> {
    if let Some(c) = i64_col(v) {
        return ArgCol::I(c);
    }
    if let Some(c) = f64_col(v) {
        return ArgCol::F(c);
    }
    if let Some(c) = bool_col(v) {
        return ArgCol::B(c);
    }
    if let Some(s) = v.as_symbol_slice() {
        return ArgCol::Sym(s);
    }
    match v {
        Vector::TextVec(s) => ArgCol::Text(s),
        Vector::TextSlice(s) => ArgCol::Text(s),
        _ => ArgCol::Any(v),
    }
}

#[inline(always)]
fn acc_at(accs: &mut [Acc], idx: usize) -> Result<&mut Acc> {
    accs.get_mut(idx)
        .ok_or_else(|| internal_err("accumulator index out of range"))
}

#[inline(always)]
fn gid_at(gids: Option<&[u32]>, i: usize) -> usize {
    match gids {
        Some(g) => g.get(i).copied().unwrap_or(0) as usize,
        None => 0,
    }
}

fn overflow_msg(is_avg: bool) -> Error {
    if is_avg {
        Error::Overflow("avg sum overflowed".into())
    } else {
        Error::Overflow("sum overflowed".into())
    }
}

fn count_filtered<K: Copy, F: Fn(K) -> bool>(keys: &[K], keep: F) -> u64 {
    keys.iter().filter(|&k| keep(*k)).count() as u64
}

/// Ungrouped `count(*)` under a fused single-comparison filter.
fn count_star_pred(mask: &MaskPred<'_>, len: usize) -> u64 {
    match mask {
        MaskPred::Pred(FusedPred::CmpF64(keys, Some(c), op)) => match op {
            BinaryOp::Eq => count_filtered(keys, |v| !v.is_nan() && v == *c),
            BinaryOp::NotEq => count_filtered(keys, |v| !v.is_nan() && v != *c),
            BinaryOp::Lt => count_filtered(keys, |v| !v.is_nan() && v < *c),
            BinaryOp::LtEq => count_filtered(keys, |v| !v.is_nan() && v <= *c),
            BinaryOp::Gt => count_filtered(keys, |v| !v.is_nan() && v > *c),
            BinaryOp::GtEq => count_filtered(keys, |v| !v.is_nan() && v >= *c),
            _ => 0,
        },
        MaskPred::Pred(FusedPred::CmpI64(keys, Some(c), op)) => match op {
            BinaryOp::Eq => count_filtered(keys, |v| v != LONG_NULL && v == *c),
            BinaryOp::NotEq => count_filtered(keys, |v| v != LONG_NULL && v != *c),
            BinaryOp::Lt => count_filtered(keys, |v| v != LONG_NULL && v < *c),
            BinaryOp::LtEq => count_filtered(keys, |v| v != LONG_NULL && v <= *c),
            BinaryOp::Gt => count_filtered(keys, |v| v != LONG_NULL && v > *c),
            BinaryOp::GtEq => count_filtered(keys, |v| v != LONG_NULL && v >= *c),
            _ => 0,
        },
        MaskPred::Pred(FusedPred::CmpBool(keys, Some(c), op)) => match op {
            BinaryOp::Eq => count_filtered(keys, |v| (v != 0) == *c),
            BinaryOp::NotEq => count_filtered(keys, |v| (v != 0) != *c),
            BinaryOp::Lt => count_filtered(keys, |v| v == 0 && *c),
            BinaryOp::LtEq => count_filtered(keys, |v| (v != 0) <= *c),
            BinaryOp::Gt => count_filtered(keys, |v| v != 0 && !*c),
            BinaryOp::GtEq => count_filtered(keys, |v| (v != 0) >= *c),
            _ => 0,
        },
        MaskPred::Pred(FusedPred::SymCmp(keys, kind, negated)) => keys
            .iter()
            .take(len)
            .filter(|&&k| {
                k != SYMBOL_NULL
                    && match kind {
                        SymConst::NullConst => false,
                        SymConst::Known(r) => (k == *r) != *negated,
                        SymConst::Unknown => *negated,
                    }
            })
            .count() as u64,
        _ => (0..len).filter(|&i| mask.test(i)).count() as u64,
    }
}

fn kern_count_star(
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() {
        let add = match mask {
            // Unfiltered count(*): the chunk length, no per-row loop.
            MaskPred::All => len as u64,
            MaskPred::Tri(m) => m.iter().filter(|&&t| t == 1).count() as u64,
            MaskPred::Pred(_) => count_star_pred(mask, len),
        };
        match acc_at(accs, di)? {
            Acc::Count(n) => *n += add,
            _ => return Err(internal_err("count accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::Count(n) => *n += 1,
            _ => return Err(internal_err("count accumulator mismatch")),
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn kern_count_first_last<F: Fn(usize) -> bool>(
    func: AggFunc,
    is_null: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) || is_null(i) {
            continue;
        }
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::Count(n) if func == AggFunc::Count => *n += 1,
            Acc::FirstIdx(slot) if func == AggFunc::First => {
                if slot.is_none() {
                    *slot = Some(i);
                }
            }
            Acc::LastIdx(slot) if func == AggFunc::Last => *slot = Some(i),
            _ => return Err(internal_err("count/first/last accumulator mismatch")),
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn kern_sum_long<F: Fn(usize) -> Option<Result<i128>>>(
    get: F,
    is_avg: bool,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() {
        // Ungrouped: accumulate in locals, store once.
        let mut sum: i128 = 0;
        let mut count: u64 = 0;
        for i in 0..len {
            if !kept(mask, i) {
                continue;
            }
            if let Some(v) = get(i) {
                sum = sum.checked_add(v?).ok_or_else(|| overflow_msg(is_avg))?;
                count += 1;
            }
        }
        match acc_at(accs, di)? {
            Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                *s = s.checked_add(sum).ok_or_else(|| overflow_msg(is_avg))?;
                *n += count;
            }
            _ => return Err(internal_err("integer sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = get(i) {
            let v = v?;
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                    *s = s.checked_add(v).ok_or_else(|| overflow_msg(is_avg))?;
                    *n += 1;
                }
                _ => return Err(internal_err("integer sum accumulator mismatch")),
            }
        }
    }
    Ok(())
}

fn kern_sum_float<F: Fn(usize) -> Option<Result<f64>>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() {
        let mut sum: f64 = 0.0;
        let mut count: u64 = 0;
        for i in 0..len {
            if !kept(mask, i) {
                continue;
            }
            if let Some(v) = get(i) {
                sum += v?;
                count += 1;
            }
        }
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                *s += sum;
                *n += count;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = get(i) {
            let v = v?;
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                    *s += v;
                    *n += 1;
                }
                _ => return Err(internal_err("float sum accumulator mismatch")),
            }
        }
    }
    Ok(())
}

/// Direct float-slice sum (no per-row enum dispatch). Ungrouped and
/// unfiltered uses four independent accumulators: LLVM will not
/// reassociate a single FP reduction without fast-math, so the four
/// lanes are what break the dependency chain.
fn kern_sum_float_slice(
    slice: &[f64],
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() && mask.is_all() {
        let (mut s0, mut s1, mut s2, mut s3) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
        let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
        let (chunks, remainder) = slice.as_chunks::<4>();
        for &[a, b, c, d] in chunks {
            if !a.is_nan() {
                s0 += a;
                n0 += 1;
            }
            if !b.is_nan() {
                s1 += b;
                n1 += 1;
            }
            if !c.is_nan() {
                s2 += c;
                n2 += 1;
            }
            if !d.is_nan() {
                s3 += d;
                n3 += 1;
            }
        }
        for &v in remainder {
            if !v.is_nan() {
                s0 += v;
                n0 += 1;
            }
        }
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                *s += (s0 + s1) + (s2 + s3);
                *n += n0 + n1 + n2 + n3;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
        return Ok(());
    }
    if gids.is_none() && !mask.is_all() {
        // Filtered ungrouped sum: local accumulator, one store, and a
        // branchless select (filter outcomes are data-random, so a
        // per-row branch would mispredict constantly).
        let mut sum: f64 = 0.0;
        let mut count: u64 = 0;
        for i in 0..len {
            let v = slice.get(i).copied().unwrap_or(f64::NAN);
            let valid = mask.test(i) && !v.is_nan();
            sum += if valid { v } else { 0.0 };
            count += u64::from(valid);
        }
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                *s += sum;
                *n += count;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = match slice.get(i) {
            Some(&v) if !v.is_nan() => v,
            _ => continue,
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                *s += v;
                *n += 1;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
    }
    Ok(())
}

/// Direct `Option<f64>`-slice sum (the `FloatVec` shape produced by
/// arithmetic expressions such as `px * mult`): same four-lane /
/// branchless structure as `kern_sum_float_slice`, without per-row
/// closure/enum dispatch. `Some(NaN)` counts as NULL, matching
/// `F64Col::get` for the `Opt` flavour.
fn kern_sum_float_opt(
    slice: &[Option<f64>],
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() && mask.is_all() {
        let (mut s0, mut s1, mut s2, mut s3) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
        let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
        let lim = len.min(slice.len());
        let (chunks, remainder) = slice[..lim].as_chunks::<4>();
        for &[a, b, c, d] in chunks {
            if let Some(v) = a.filter(|v| !v.is_nan()) {
                s0 += v;
                n0 += 1;
            }
            if let Some(v) = b.filter(|v| !v.is_nan()) {
                s1 += v;
                n1 += 1;
            }
            if let Some(v) = c.filter(|v| !v.is_nan()) {
                s2 += v;
                n2 += 1;
            }
            if let Some(v) = d.filter(|v| !v.is_nan()) {
                s3 += v;
                n3 += 1;
            }
        }
        for &o in remainder {
            if let Some(v) = o.filter(|v| !v.is_nan()) {
                s0 += v;
                n0 += 1;
            }
        }
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                *s += (s0 + s1) + (s2 + s3);
                *n += n0 + n1 + n2 + n3;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
        return Ok(());
    }
    if gids.is_none() && !mask.is_all() {
        let mut sum: f64 = 0.0;
        let mut count: u64 = 0;
        for i in 0..len {
            let v = slice
                .get(i)
                .copied()
                .flatten()
                .filter(|v| !v.is_nan())
                .unwrap_or(0.0);
            let valid =
                mask.test(i) && slice.get(i).copied().flatten().is_some_and(|x| !x.is_nan());
            sum += if valid { v } else { 0.0 };
            count += u64::from(valid);
        }
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                *s += sum;
                *n += count;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = match slice.get(i).copied().flatten() {
            Some(v) if !v.is_nan() => v,
            _ => continue,
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                *s += v;
                *n += 1;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
    }
    Ok(())
}

/// Fused float `sum(a * b)` over two zipped slices (the aggregate
/// argument is a bare `col * col` multiply): reduces in place without
/// materialising the product vector. NaN operands and NaN products
/// (`inf * 0`) are NULL, matching the slice×slice path in
/// `typed_arith`.
#[allow(clippy::too_many_arguments)]
fn kern_sum_float_mul_slice(
    x: &[f64],
    y: &[f64],
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    #[inline(always)]
    fn prod(p: f64, q: f64) -> Option<f64> {
        if p.is_nan() || q.is_nan() {
            None
        } else {
            let v = p * q;
            (!v.is_nan()).then_some(v)
        }
    }
    if gids.is_none() && mask.is_all() {
        let (mut s0, mut s1, mut s2, mut s3) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
        let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
        let lim = len.min(x.len()).min(y.len());
        let (xc, xr) = x[..lim].as_chunks::<4>();
        let (yc, _) = y[..lim].as_chunks::<4>();
        for (xs, ys) in xc.iter().zip(yc.iter()) {
            if let Some(v) = prod(xs[0], ys[0]) {
                s0 += v;
                n0 += 1;
            }
            if let Some(v) = prod(xs[1], ys[1]) {
                s1 += v;
                n1 += 1;
            }
            if let Some(v) = prod(xs[2], ys[2]) {
                s2 += v;
                n2 += 1;
            }
            if let Some(v) = prod(xs[3], ys[3]) {
                s3 += v;
                n3 += 1;
            }
        }
        for (&p, &q) in xr.iter().zip(y[lim - xr.len()..lim].iter()) {
            if let Some(v) = prod(p, q) {
                s0 += v;
                n0 += 1;
            }
        }
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                *s += (s0 + s1) + (s2 + s3);
                *n += n0 + n1 + n2 + n3;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = match (x.get(i).copied(), y.get(i).copied()) {
            (Some(p), Some(q)) => match prod(p, q) {
                Some(v) => v,
                None => continue,
            },
            _ => continue,
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                *s += v;
                *n += 1;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
    }
    Ok(())
}

/// Branchless masked i64 sum over zipped key/value slices (fused
/// single-comparison filter; the operator is matched once by the
/// caller, which passes the comparison as `keep`).
fn sum_long_f64_filtered<F: Fn(f64) -> bool>(vals: &[i64], keys: &[f64], keep: F) -> (i128, u64) {
    let mut sum: i128 = 0;
    let mut count: u64 = 0;
    for (&k, &v) in keys.iter().zip(vals.iter()) {
        let valid = keep(k) && v != LONG_NULL;
        sum += i128::from(v) & -i128::from(valid);
        count += u64::from(valid);
    }
    (sum, count)
}

fn sum_long_i64_filtered<F: Fn(i64) -> bool>(vals: &[i64], keys: &[i64], keep: F) -> (i128, u64) {
    let mut sum: i128 = 0;
    let mut count: u64 = 0;
    for (&k, &v) in keys.iter().zip(vals.iter()) {
        let valid = keep(k) && v != LONG_NULL;
        sum += i128::from(v) & -i128::from(valid);
        count += u64::from(valid);
    }
    (sum, count)
}

fn sum_long_sym_filtered(vals: &[i64], keys: &[u32], kind: SymConst, negated: bool) -> (i128, u64) {
    let mut sum: i128 = 0;
    let mut count: u64 = 0;
    for (&k, &v) in keys.iter().zip(vals.iter()) {
        let key_ok = match kind {
            SymConst::NullConst => false,
            SymConst::Known(r) => (k == r) != negated,
            SymConst::Unknown => negated,
        };
        let valid = k != SYMBOL_NULL && key_ok && v != LONG_NULL;
        sum += i128::from(v) & -i128::from(valid);
        count += u64::from(valid);
    }
    (sum, count)
}

/// Direct i64-slice sum (sentinels are NULL).
#[allow(clippy::too_many_arguments)]
fn kern_sum_long_slice(
    slice: &[i64],
    is_avg: bool,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() && mask.is_all() {
        let (mut s0, mut s1, mut s2, mut s3) = (0i128, 0i128, 0i128, 0i128);
        let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
        let (chunks, remainder) = slice.as_chunks::<4>();
        for &[a, b, c, d] in chunks {
            if a != LONG_NULL {
                s0 += i128::from(a);
                n0 += 1;
            }
            if b != LONG_NULL {
                s1 += i128::from(b);
                n1 += 1;
            }
            if c != LONG_NULL {
                s2 += i128::from(c);
                n2 += 1;
            }
            if d != LONG_NULL {
                s3 += i128::from(d);
                n3 += 1;
            }
        }
        for &v in remainder {
            if v != LONG_NULL {
                s0 += i128::from(v);
                n0 += 1;
            }
        }
        match acc_at(accs, di)? {
            Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                *s = s
                    .checked_add((s0 + s1) + (s2 + s3))
                    .ok_or_else(|| overflow_msg(is_avg))?;
                *n += n0 + n1 + n2 + n3;
            }
            _ => return Err(internal_err("integer sum accumulator mismatch")),
        }
        return Ok(());
    }
    if gids.is_none() && !mask.is_all() {
        // Fused single-comparison filters get a dedicated zipped loop
        // (operator matched once, outside the row loop); everything
        // else goes through the generic masked loop below. Plain i128
        // adds cannot overflow here: at most `len` i64-magnitude terms
        // (len is a chunk length).
        let specialised: Option<(i128, u64)> = match mask {
            MaskPred::Pred(FusedPred::CmpF64(px, Some(c), op)) => match op {
                BinaryOp::Eq => Some(sum_long_f64_filtered(slice, px, |v| !v.is_nan() && v == *c)),
                BinaryOp::NotEq => {
                    Some(sum_long_f64_filtered(slice, px, |v| !v.is_nan() && v != *c))
                }
                BinaryOp::Lt => Some(sum_long_f64_filtered(slice, px, |v| !v.is_nan() && v < *c)),
                BinaryOp::LtEq => {
                    Some(sum_long_f64_filtered(slice, px, |v| !v.is_nan() && v <= *c))
                }
                BinaryOp::Gt => Some(sum_long_f64_filtered(slice, px, |v| !v.is_nan() && v > *c)),
                BinaryOp::GtEq => {
                    Some(sum_long_f64_filtered(slice, px, |v| !v.is_nan() && v >= *c))
                }
                _ => None,
            },
            MaskPred::Pred(FusedPred::CmpI64(px, Some(c), op)) => match op {
                BinaryOp::Eq => Some(sum_long_i64_filtered(slice, px, |v| {
                    v != LONG_NULL && v == *c
                })),
                BinaryOp::NotEq => Some(sum_long_i64_filtered(slice, px, |v| {
                    v != LONG_NULL && v != *c
                })),
                BinaryOp::Lt => Some(sum_long_i64_filtered(slice, px, |v| {
                    v != LONG_NULL && v < *c
                })),
                BinaryOp::LtEq => Some(sum_long_i64_filtered(slice, px, |v| {
                    v != LONG_NULL && v <= *c
                })),
                BinaryOp::Gt => Some(sum_long_i64_filtered(slice, px, |v| {
                    v != LONG_NULL && v > *c
                })),
                BinaryOp::GtEq => Some(sum_long_i64_filtered(slice, px, |v| {
                    v != LONG_NULL && v >= *c
                })),
                _ => None,
            },
            MaskPred::Pred(FusedPred::SymCmp(px, kind, negated)) => {
                Some(sum_long_sym_filtered(slice, px, *kind, *negated))
            }
            _ => None,
        };
        let (mut sum, mut count) = (0i128, 0u64);
        if let Some((s, n)) = specialised {
            sum = s;
            count = n;
        } else {
            for i in 0..len {
                let v = slice.get(i).copied().unwrap_or(LONG_NULL);
                let valid = mask.test(i) && v != LONG_NULL;
                sum += i128::from(v) & -i128::from(valid);
                count += u64::from(valid);
            }
        }
        match acc_at(accs, di)? {
            Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                *s = s.checked_add(sum).ok_or_else(|| overflow_msg(is_avg))?;
                *n += count;
            }
            _ => return Err(internal_err("integer sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = match slice.get(i) {
            Some(&v) if v != LONG_NULL => i128::from(v),
            _ => continue,
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                *s = s.checked_add(v).ok_or_else(|| overflow_msg(is_avg))?;
                *n += 1;
            }
            _ => return Err(internal_err("integer sum accumulator mismatch")),
        }
    }
    Ok(())
}

fn kern_minmax_i<F: Fn(usize) -> Option<i64>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = get(i) {
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::MinMaxI(best, is_max) | Acc::MinMaxTS(best, is_max) => {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                v > *cur
                            } else {
                                v < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
    }
    Ok(())
}

fn kern_minmax_f<F: Fn(usize) -> Option<f64>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = get(i) {
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::MinMaxF(best, is_max) => {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                v > *cur
                            } else {
                                v < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
    }
    Ok(())
}

fn kern_minmax_b<F: Fn(usize) -> Option<u8>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = get(i) {
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::MinMaxB(best, is_max) => {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                v > *cur
                            } else {
                                v < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
    }
    Ok(())
}

/// Direct-slice float min/max kernel: monomorphised element
/// conversion (no per-row column-view dispatch). Ungrouped keeps the
/// running best in a register and stores once; grouped scatters per
/// row exactly like [`kern_minmax_f`] but reads the slice directly.
/// NaN is NULL (storage sentinel), matching `F64Col::get`.
#[allow(clippy::too_many_arguments)]
fn kern_minmax_f_values<T: Copy, F: Fn(T) -> Option<f64>>(
    vals: &[T],
    conv: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    let lim = len.min(vals.len());
    if gids.is_none() {
        let is_max = match accs.get(di) {
            Some(Acc::MinMaxF(_, mx)) => *mx,
            _ => return Err(internal_err("min/max accumulator mismatch")),
        };
        let mut best: Option<f64> = None;
        if mask.is_all() {
            for &raw in &vals[..lim] {
                if let Some(v) = conv(raw) {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if is_max {
                                v > cur
                            } else {
                                v < cur
                            }
                        }
                    };
                    if replace {
                        best = Some(v);
                    }
                }
            }
        } else {
            for (i, &raw) in vals.iter().enumerate().take(lim) {
                if !kept(mask, i) {
                    continue;
                }
                if let Some(v) = conv(raw) {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if is_max {
                                v > cur
                            } else {
                                v < cur
                            }
                        }
                    };
                    if replace {
                        best = Some(v);
                    }
                }
            }
        }
        if let Some(c) = best.filter(|v| !v.is_nan()) {
            match acc_at(accs, di)? {
                Acc::MinMaxF(cur_best, mx) => {
                    let replace = match cur_best {
                        None => true,
                        Some(cur) => {
                            if *mx {
                                c > *cur
                            } else {
                                c < *cur
                            }
                        }
                    };
                    if replace {
                        *cur_best = Some(c);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
        return Ok(());
    }
    for (i, &raw) in vals.iter().enumerate().take(lim) {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = conv(raw) {
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::MinMaxF(best, is_max) => {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                v > *cur
                            } else {
                                v < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
    }
    Ok(())
}

/// Direct-slice integer/timestamp min/max kernel (see
/// [`kern_minmax_f_values`]); the conversion supplies the NULL test
/// (`LONG_NULL` sentinel for storage slices, NaN for float slices
/// converted with `as i64` truncation, as in [`kern_minmax_i`]).
#[allow(clippy::too_many_arguments)]
fn kern_minmax_i_values<T: Copy, F: Fn(T) -> Option<i64>>(
    vals: &[T],
    conv: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    let lim = len.min(vals.len());
    if gids.is_none() {
        let is_max = match accs.get(di) {
            Some(Acc::MinMaxI(_, mx)) | Some(Acc::MinMaxTS(_, mx)) => *mx,
            _ => return Err(internal_err("min/max accumulator mismatch")),
        };
        let mut best: Option<i64> = None;
        if mask.is_all() {
            for &raw in &vals[..lim] {
                if let Some(v) = conv(raw) {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if is_max {
                                v > cur
                            } else {
                                v < cur
                            }
                        }
                    };
                    if replace {
                        best = Some(v);
                    }
                }
            }
        } else {
            for (i, &raw) in vals.iter().enumerate().take(lim) {
                if !kept(mask, i) {
                    continue;
                }
                if let Some(v) = conv(raw) {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if is_max {
                                v > cur
                            } else {
                                v < cur
                            }
                        }
                    };
                    if replace {
                        best = Some(v);
                    }
                }
            }
        }
        if let Some(c) = best {
            match acc_at(accs, di)? {
                Acc::MinMaxI(cur_best, mx) | Acc::MinMaxTS(cur_best, mx) => {
                    let replace = match cur_best {
                        None => true,
                        Some(cur) => {
                            if *mx {
                                c > *cur
                            } else {
                                c < *cur
                            }
                        }
                    };
                    if replace {
                        *cur_best = Some(c);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
        return Ok(());
    }
    for (i, &raw) in vals.iter().enumerate().take(lim) {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = conv(raw) {
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::MinMaxI(best, is_max) | Acc::MinMaxTS(best, is_max) => {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                v > *cur
                            } else {
                                v < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
    }
    Ok(())
}

/// Run one aggregate definition's typed kernel over a chunk. `accs` is
/// the flat per-group accumulator array (stride = number of defs);
/// `gids` is `None` for the ungrouped single-group case.
/// Welford kernel: fold a numeric argument column into per-group
/// `(n, mean, m2)` accumulators without per-row `Value`s.
#[allow(clippy::too_many_arguments)]
fn kern_welford<F: Fn(usize) -> Option<f64>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let Some(x) = get(i) else { continue };
        if !x.is_finite() {
            continue;
        }
        let gid = gid_at(gids, i);
        let slot = di + gid * stride;
        let acc = acc_at(accs, slot)?;
        match acc {
            Acc::Welford {
                n, mean, m2, shift, ..
            } => welford_push(n, mean, m2, shift, x),
            _ => return Err(internal_err("stddev/variance accumulator mismatch")),
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn apply_kernel(
    def: &AggregateDef,
    arg: Option<&ArgCol<'_>>,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
    dict: &SymSnapshot,
) -> Result<()> {
    match def.func {
        AggFunc::Count if def.star => kern_count_star(accs, di, stride, gids, mask, len),
        AggFunc::Count | AggFunc::First | AggFunc::Last => match arg {
            Some(ArgCol::I(c)) => kern_count_first_last(
                def.func,
                |i| c.get(i).is_none(),
                accs,
                di,
                stride,
                gids,
                mask,
                len,
            ),
            Some(ArgCol::F(c)) => kern_count_first_last(
                def.func,
                |i| c.get(i).is_none(),
                accs,
                di,
                stride,
                gids,
                mask,
                len,
            ),
            Some(ArgCol::B(c)) => kern_count_first_last(
                def.func,
                |i| c.get(i).is_none(),
                accs,
                di,
                stride,
                gids,
                mask,
                len,
            ),
            Some(ArgCol::Sym(s)) => kern_count_first_last(
                def.func,
                |i| s.get(i).is_none_or(|&x| x == SYMBOL_NULL),
                accs,
                di,
                stride,
                gids,
                mask,
                len,
            ),
            Some(ArgCol::Text(s)) => kern_count_first_last(
                def.func,
                |i| s.get(i).is_none_or(|o| o.is_none()),
                accs,
                di,
                stride,
                gids,
                mask,
                len,
            ),
            Some(ArgCol::Any(v)) => kern_count_first_last(
                def.func,
                |i| v.get_scalar(i, dict).is_null(),
                accs,
                di,
                stride,
                gids,
                mask,
                len,
            ),
            None => Err(internal_err("aggregate argument missing")),
        },
        AggFunc::Sum | AggFunc::Avg => {
            let is_avg = def.func == AggFunc::Avg;
            let float_acc = matches!(accs.get(di), Some(Acc::SumFloat(..) | Acc::AvgFloat(..)));
            if float_acc {
                if let Some(ArgCol::F(F64Col::Slice(s))) = arg {
                    return kern_sum_float_slice(s, accs, di, stride, gids, mask, len);
                }
                if let Some(ArgCol::F(F64Col::Opt(s))) = arg {
                    return kern_sum_float_opt(s, accs, di, stride, gids, mask, len);
                }
                match arg {
                    Some(ArgCol::I(c)) => kern_sum_float(
                        |i| c.get(i).map(|v| Ok(v as f64)),
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    Some(ArgCol::F(c)) => {
                        kern_sum_float(|i| c.get(i).map(Ok), accs, di, stride, gids, mask, len)
                    }
                    Some(ArgCol::Any(v)) => kern_sum_float(
                        |i| match v.get_scalar(i, dict) {
                            ScalarRef::Long(x) => Some(Ok(x as f64)),
                            ScalarRef::Float(f) => Some(Ok(f)),
                            ScalarRef::Null => None,
                            _ => Some(Err(Error::TypeError("expected a numeric value".into()))),
                        },
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    _ => Err(internal_err("numeric aggregate argument has no typed view")),
                }
            } else {
                if let Some(ArgCol::I(I64Col::Slice(s))) = arg {
                    return kern_sum_long_slice(s, is_avg, accs, di, stride, gids, mask, len);
                }
                match arg {
                    Some(ArgCol::I(c)) => kern_sum_long(
                        |i| c.get(i).map(|v| Ok(i128::from(v))),
                        is_avg,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    Some(ArgCol::F(c)) => kern_sum_long(
                        |i| c.get(i).map(float_value_to_i128),
                        is_avg,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    Some(ArgCol::Any(v)) => kern_sum_long(
                        |i| match v.get_scalar(i, dict) {
                            ScalarRef::Long(x) | ScalarRef::Timestamp(x) => Some(Ok(i128::from(x))),
                            ScalarRef::Float(f) => Some(float_value_to_i128(f)),
                            ScalarRef::Null => None,
                            _ => Some(Err(Error::TypeError("sum requires numeric values".into()))),
                        },
                        is_avg,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    _ => Err(internal_err("numeric aggregate argument has no typed view")),
                }
            }
        }
        AggFunc::StddevSamp | AggFunc::StddevPop | AggFunc::VarSamp | AggFunc::VarPop => {
            match arg {
                Some(ArgCol::I(c)) => kern_welford(
                    |i| c.get(i).map(|v| v as f64),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::F(c)) => kern_welford(|i| c.get(i), accs, di, stride, gids, mask, len),
                Some(ArgCol::Any(v)) => kern_welford(
                    |i| match v.get_scalar(i, dict) {
                        ScalarRef::Long(x) => Some(x as f64),
                        ScalarRef::Float(f) => Some(f),
                        ScalarRef::Null => None,
                        _ => None,
                    },
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                _ => Err(internal_err("stddev/variance argument has no typed view")),
            }
        }
        // Median is routed to the generic path by `agg_mode`; reaching
        // here would require collecting values per group.
        AggFunc::Median => Err(internal_err("median reached the typed kernel")),
        AggFunc::ArrayAgg => Err(internal_err("array_agg reached the typed kernel")),
        AggFunc::StringAgg => Err(internal_err("string_agg reached the typed kernel")),
        AggFunc::Min | AggFunc::Max => match accs.get(di) {
            Some(Acc::MinMaxF(..)) => match arg {
                Some(ArgCol::F(F64Col::Slice(s))) => kern_minmax_f_values(
                    s,
                    |v: f64| (!v.is_nan()).then_some(v),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::I(I64Col::Slice(s))) => kern_minmax_f_values(
                    s,
                    |v: i64| (v != LONG_NULL).then_some(v as f64),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::F(c)) => {
                    kern_minmax_f(|i| c.get(i), accs, di, stride, gids, mask, len)
                }
                Some(ArgCol::I(c)) => kern_minmax_f(
                    |i| c.get(i).map(|v| v as f64),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::Any(v)) => kern_minmax_f(
                    |i| match v.get_scalar(i, dict) {
                        ScalarRef::Long(x) => Some(x as f64),
                        ScalarRef::Float(f) => Some(f),
                        _ => None,
                    },
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                _ => Err(internal_err("min/max argument has no typed view")),
            },
            Some(Acc::MinMaxB(..)) => match arg {
                Some(ArgCol::B(c)) => kern_minmax_b(
                    |i| c.get(i).map(u8::from),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::Any(v)) => kern_minmax_b(
                    |i| match v.get_scalar(i, dict) {
                        ScalarRef::Bool(b) => Some(u8::from(b)),
                        _ => None,
                    },
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                _ => Err(internal_err("min/max argument has no typed view")),
            },
            _ => match arg {
                Some(ArgCol::I(I64Col::Slice(s))) => kern_minmax_i_values(
                    s,
                    |v: i64| (v != LONG_NULL).then_some(v),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::F(F64Col::Slice(s))) => kern_minmax_i_values(
                    s,
                    |v: f64| (!v.is_nan()).then_some(v as i64),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::I(c)) => {
                    kern_minmax_i(|i| c.get(i), accs, di, stride, gids, mask, len)
                }
                Some(ArgCol::F(c)) => kern_minmax_i(
                    |i| c.get(i).map(|f| f as i64),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::Any(v)) => kern_minmax_i(
                    |i| match v.get_scalar(i, dict) {
                        ScalarRef::Long(x) | ScalarRef::Timestamp(x) => Some(x),
                        ScalarRef::Float(f) => Some(f as i64),
                        _ => None,
                    },
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                _ => Err(internal_err("min/max argument has no typed view")),
            },
        },
    }
}

/// Typed group-key column view (mirrors `Vector::get_scalar` null
/// semantics per variant).
enum KeyCol<'a> {
    Sym(&'a [u32]),
    I(I64Col<'a>),
    F(F64Col<'a>),
    B(BoolCol<'a>),
    Text(&'a [Option<String>]),
    Any(&'a Vector<'a>),
}

fn key_col<'a>(v: &'a Vector<'a>) -> KeyCol<'a> {
    match v {
        Vector::SymbolSlice(s) => KeyCol::Sym(s),
        Vector::TextVec(s) => KeyCol::Text(s),
        Vector::TextSlice(s) => KeyCol::Text(s),
        _ => {
            if let Some(c) = i64_col(v) {
                KeyCol::I(c)
            } else if let Some(c) = f64_col(v) {
                KeyCol::F(c)
            } else if let Some(c) = bool_col(v) {
                KeyCol::B(c)
            } else {
                KeyCol::Any(v)
            }
        }
    }
}

impl KeyCol<'_> {
    /// Packed grouping word for row `i`: `(word, is_null)`. `None` for
    /// text keys, which take the dedicated text path (single key).
    fn try_word(&self, i: usize, dict: &SymSnapshot) -> Option<(u64, bool)> {
        match self {
            KeyCol::Sym(s) => match s.get(i) {
                Some(&idx) if canon_symbol(idx, dict.len()) != SYMBOL_NULL => {
                    Some((u64::from(idx), false))
                }
                _ => Some((0, true)),
            },
            KeyCol::I(c) => match c.get(i) {
                Some(v) => Some((v as u64, false)),
                None => Some((0, true)),
            },
            KeyCol::F(c) => match c.get(i) {
                Some(f) => Some((f64_key_word(f), false)),
                None => Some((0, true)),
            },
            KeyCol::B(c) => match c.get(i) {
                Some(b) => Some((u64::from(b), false)),
                None => Some((0, true)),
            },
            KeyCol::Text(_) => None,
            KeyCol::Any(v) => match v.get_scalar(i, dict) {
                ScalarRef::Null => Some((0, true)),
                ScalarRef::Long(x) | ScalarRef::Timestamp(x) => Some((x as u64, false)),
                ScalarRef::Float(f) => Some((f64_key_word(f), false)),
                ScalarRef::Bool(b) => Some((u64::from(b), false)),
                ScalarRef::Symbol(idx) => {
                    if canon_symbol(idx, dict.len()) != SYMBOL_NULL {
                        Some((u64::from(idx), false))
                    } else {
                        Some((0, true))
                    }
                }
                ScalarRef::Text(_) => None,
                // Numeric keys decline the packed-gid fast path.
                ScalarRef::Numeric8(..) | ScalarRef::Numeric16(..) | ScalarRef::Decimal(_) => None,
            },
        }
    }
}

struct GidResult {
    gids: Vec<u32>,
    reps: Vec<usize>,
}

/// Dictionary size at/below which the dense symbol mapping is built.
const DENSE_SYMBOL_LIMIT: usize = 1_000_000;

fn next_gid(reps_len: usize) -> Result<u32> {
    u32::try_from(reps_len).map_err(|_| internal_err("too many groups"))
}

/// Single-key packed gid loop over a prepared `(word, is_null)`
/// iterator (monomorphized per column flavour by the callers).
fn gid_pass_single_words<I>(
    words: I,
    mask: &MaskPred<'_>,
    len: usize,
    gids: &mut [u32],
    reps: &mut Vec<usize>,
) -> Result<()>
where
    I: Iterator<Item = (u64, bool)>,
{
    let mut table = SingleTable::new();
    for (i, (word, is_null)) in words.enumerate() {
        if i >= len {
            break;
        }
        if !kept(mask, i) {
            continue;
        }
        let candidate = next_gid(reps.len())?;
        let (gid, inserted) = table.get_or_insert(word, is_null, candidate);
        if inserted {
            reps.push(i);
        }
        if let Some(slot) = gids.get_mut(i) {
            *slot = gid;
        }
    }
    Ok(())
}

/// Reduce the group-by expressions to dense group ids over `mask`
/// (one hash lookup per kept row). `reps[gid]` is the first row that
/// created the group, used to materialize key values once per group.
// The row loops index several parallel arrays (`gids`, key columns,
// the mask) by the same row index.
#[allow(clippy::needless_range_loop)]
fn compute_gids(
    plan: &SelectPlan,
    keycols: &[KeyCol<'_>],
    mask: &MaskPred<'_>,
    len: usize,
    dict: &SymSnapshot,
) -> Result<GidResult> {
    let mut gids = vec![0u32; len];
    let mut reps: Vec<usize> = Vec::new();
    let nkeys = keycols.len();

    // Single symbol key with a modest dictionary: dense idx -> gid
    // array, no hashing at all.
    if nkeys == 1 {
        if let KeyCol::Sym(slice) = &keycols[0] {
            if dict.len() <= DENSE_SYMBOL_LIMIT
                && dict.len() <= len.saturating_mul(4).saturating_add(8192)
            {
                let dict_len = dict.len();
                let mut dense = vec![u32::MAX; dict_len + 1];
                for i in 0..len {
                    if !kept(mask, i) {
                        continue;
                    }
                    let raw = slice.get(i).copied().unwrap_or(SYMBOL_NULL);
                    let slot = if canon_symbol(raw, dict_len) != SYMBOL_NULL {
                        raw as usize
                    } else {
                        dict_len
                    };
                    let gid = dense[slot];
                    if gid == u32::MAX {
                        let gid = next_gid(reps.len())?;
                        dense[slot] = gid;
                        reps.push(i);
                        gids[i] = gid;
                    } else {
                        gids[i] = gid;
                    }
                }
                return Ok(GidResult { gids, reps });
            }
        }

        // Single text-ish key over a materialized text vector or a
        // constant: probe with `&str`, clone the string only on miss.
        let textish = matches!(plan.group_by[0].ty(), SqlType::Text | SqlType::Symbol);
        if textish {
            match &keycols[0] {
                KeyCol::Text(values) => {
                    let mut map: FxHashMap<String, u32> = fx_map_with_capacity(len.clamp(16, 8192));
                    let mut null_gid: Option<u32> = None;
                    for i in 0..len {
                        if !kept(mask, i) {
                            continue;
                        }
                        match values.get(i) {
                            Some(Some(text)) => match map.get_mut(text.as_str()) {
                                Some(gid) => gids[i] = *gid,
                                None => {
                                    let gid = next_gid(reps.len())?;
                                    map.insert(text.clone(), gid);
                                    reps.push(i);
                                    gids[i] = gid;
                                }
                            },
                            _ => match null_gid {
                                Some(gid) => gids[i] = gid,
                                None => {
                                    let gid = next_gid(reps.len())?;
                                    null_gid = Some(gid);
                                    reps.push(i);
                                    gids[i] = gid;
                                }
                            },
                        }
                    }
                    return Ok(GidResult { gids, reps });
                }
                KeyCol::Any(Vector::Const(_)) => {
                    // Constant key: every kept row lands in group 0.
                    if len > 0 {
                        let rep = (0..len).find(|&i| kept(mask, i)).unwrap_or(0);
                        reps.push(rep);
                    }
                    return Ok(GidResult { gids, reps });
                }
                _ => {}
            }
        }
    }

    // Single-word packed path (custom open-addressing table).
    if nkeys == 1 {
        let dict_len = dict.len();
        match &keycols[0] {
            KeyCol::I(I64Col::Slice(s)) => {
                gid_pass_single_words(
                    s.iter().map(|&v| {
                        if v != LONG_NULL {
                            (v as u64, false)
                        } else {
                            (0, true)
                        }
                    }),
                    mask,
                    len,
                    &mut gids,
                    &mut reps,
                )?;
            }
            KeyCol::F(F64Col::Slice(s)) => {
                gid_pass_single_words(
                    s.iter().map(|&v| {
                        if !v.is_nan() {
                            (f64_key_word(v), false)
                        } else {
                            (0, true)
                        }
                    }),
                    mask,
                    len,
                    &mut gids,
                    &mut reps,
                )?;
            }
            KeyCol::B(BoolCol::Slice(s)) => {
                gid_pass_single_words(
                    s.iter().map(|&v| (u64::from(v != 0), false)),
                    mask,
                    len,
                    &mut gids,
                    &mut reps,
                )?;
            }
            KeyCol::Sym(s) => {
                gid_pass_single_words(
                    s.iter().map(|&idx| {
                        if canon_symbol(idx, dict_len) != SYMBOL_NULL {
                            (u64::from(idx), false)
                        } else {
                            (0, true)
                        }
                    }),
                    mask,
                    len,
                    &mut gids,
                    &mut reps,
                )?;
            }
            _ => {
                let mut table = SingleTable::new();
                for i in 0..len {
                    if !kept(mask, i) {
                        continue;
                    }
                    let (word, is_null) = keycols[0]
                        .try_word(i, dict)
                        .ok_or_else(|| internal_err("text key reached the packed grouping path"))?;
                    let candidate = next_gid(reps.len())?;
                    let (gid, inserted) = table.get_or_insert(word, is_null, candidate);
                    if inserted {
                        reps.push(i);
                    }
                    gids[i] = gid;
                }
            }
        }
        return Ok(GidResult { gids, reps });
    }

    // Packed-key hash path (2..=4 keys — text keys in multi-key
    // grouping are routed to the generic path by `agg_mode`).
    let mut map: FxHashMap<PackedKey, u32> = fx_map_with_capacity(len.clamp(16, 8192));
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let mut pk = PackedKey {
            w: [0; 4],
            nulls: 0,
            len: nkeys as u32,
        };
        for (pos, kc) in keycols.iter().enumerate() {
            let (word, is_null) = kc
                .try_word(i, dict)
                .ok_or_else(|| internal_err("text key reached the packed grouping path"))?;
            pk.w[pos] = word;
            if is_null {
                pk.nulls |= 1 << pos;
            }
        }
        match map.entry(pk) {
            MapEntry::Occupied(entry) => gids[i] = *entry.get(),
            MapEntry::Vacant(entry) => {
                let gid = next_gid(reps.len())?;
                entry.insert(gid);
                reps.push(i);
                gids[i] = gid;
            }
        }
    }
    Ok(GidResult { gids, reps })
}

/// Replace first/last row-index accumulators with materialized values
/// (once per distinct group).
fn materialise_first_last(
    accs: &mut [Acc],
    stride: usize,
    ngroups: usize,
    arg_vecs: &[Option<Vector<'_>>],
    dict: &SymSnapshot,
) {
    if stride == 0 {
        return;
    }
    for g in 0..ngroups {
        for di in 0..stride {
            let idx = g * stride + di;
            let row = match accs.get(idx) {
                Some(Acc::FirstIdx(r)) | Some(Acc::LastIdx(r)) => *r,
                _ => continue,
            };
            let value = row.and_then(|r| {
                arg_vecs
                    .get(di)
                    .and_then(|o| o.as_ref())
                    .map(|v| v.get_value(r, dict))
            });
            if let Some(slot) = accs.get_mut(idx) {
                *slot = Acc::Val(value);
            }
        }
    }
}

struct TypedGroup {
    rep: GroupKey,
    key_values: Vec<Value>,
    accs: Vec<Acc>,
}

struct TypedChunk {
    groups: Vec<TypedGroup>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AggMode {
    Typed,
    Generic,
}

fn is_textish_key(e: &Expr) -> bool {
    matches!(e.ty(), SqlType::Text | SqlType::Symbol)
        && !matches!(
            e,
            Expr::Column {
                ty: SqlType::Symbol,
                ..
            }
        )
}

/// Static typed/generic routing for one aggregate query. The generic
/// path remains the fallback for distinct aggregates, text min/max,
/// wide grouping, and multi-key grouping with a text key.
fn agg_mode(plan: &SelectPlan) -> AggMode {
    if plan.aggregates.iter().any(|d| d.distinct) {
        return AggMode::Generic;
    }
    // Median and array_agg collect values per group in the generic path.
    if plan.aggregates.iter().any(|d| {
        matches!(
            d.func,
            AggFunc::Median | AggFunc::ArrayAgg | AggFunc::StringAgg
        )
    }) {
        return AggMode::Generic;
    }
    if plan.aggregates.iter().any(|d| {
        matches!(d.func, AggFunc::Min | AggFunc::Max)
            && matches!(d.ty, SqlType::Text | SqlType::Symbol)
    }) {
        return AggMode::Generic;
    }
    // Numeric-argument aggregates accumulate exact Decimals in the
    // generic path (the typed Acc kernels have no decimal state).
    // sum(bigint)/avg(int) keep their i128 typed kernels and finalize
    // to numeric via the def result type.
    if plan
        .aggregates
        .iter()
        .any(|d| matches!(d.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_))))
    {
        return AggMode::Generic;
    }
    // Numeric group keys have no packed-word representation (F16
    // coefficients exceed u64, cross-scale keys need canonical
    // decimals); the generic path keys them by canonical string.
    if plan
        .group_by
        .iter()
        .any(|e| matches!(e.ty(), SqlType::Numeric(_)))
    {
        return AggMode::Generic;
    }
    if plan.group_by.len() > 4 {
        return AggMode::Generic;
    }
    if plan.group_by.len() > 1 && plan.group_by.iter().any(is_textish_key) {
        return AggMode::Generic;
    }
    AggMode::Typed
}

/// Whether every aggregate in `plan` can run in the fused
/// single-pass kernel (Phase 7a B2): Count/Sum/Avg/Min/Max over
/// plain typed column views — no Welford stddev, no first/last, no
/// mul-operand fusion (that has its own kernel), no text/Any args.
fn fused_agg_eligible(
    plan: &SelectPlan,
    argcols: &[Option<ArgCol<'_>>],
    mul_arg_vecs: &[Option<(Vector<'_>, Vector<'_>)>],
) -> bool {
    if mul_arg_vecs.iter().any(|m| m.is_some()) {
        return false;
    }
    plan.aggregates.iter().enumerate().all(|(di, def)| {
        let arg = argcols.get(di).and_then(|o| o.as_ref());
        match def.func {
            AggFunc::Count => {
                def.star
                    || matches!(
                        arg,
                        Some(ArgCol::I(_) | ArgCol::F(_) | ArgCol::B(_) | ArgCol::Sym(_))
                    )
            }
            AggFunc::Sum | AggFunc::Avg => match fresh_acc(def) {
                Acc::SumFloat(..) | Acc::AvgFloat(..) => {
                    matches!(arg, Some(ArgCol::F(_) | ArgCol::I(_)))
                }
                _ => matches!(arg, Some(ArgCol::I(_) | ArgCol::F(_))),
            },
            AggFunc::Min | AggFunc::Max => match fresh_acc(def) {
                Acc::MinMaxF(..) => matches!(arg, Some(ArgCol::F(_) | ArgCol::I(_))),
                Acc::MinMaxB(..) => matches!(arg, Some(ArgCol::B(_))),
                _ => matches!(arg, Some(ArgCol::I(_) | ArgCol::F(_))),
            },
            _ => false,
        }
    })
}

/// One row of the fused kernel: update `acc` for aggregate `def`
/// from plain column views at row `i`, mirroring the per-aggregate
/// kernels' NULL/conversion semantics exactly.
#[inline]
fn fused_acc_update(
    acc: &mut Acc,
    def: &AggregateDef,
    arg: Option<&ArgCol<'_>>,
    i: usize,
) -> Result<()> {
    match def.func {
        AggFunc::Count => {
            let inc = match arg {
                None => true, // count(*)
                Some(ArgCol::I(c)) => c.get(i).is_some(),
                Some(ArgCol::F(c)) => c.get(i).is_some(),
                Some(ArgCol::B(c)) => c.get(i).is_some(),
                Some(ArgCol::Sym(s)) => s.get(i).is_some_and(|&x| x != SYMBOL_NULL),
                _ => false,
            };
            if inc {
                if let Acc::Count(n) = acc {
                    *n += 1;
                }
            }
        }
        AggFunc::Sum | AggFunc::Avg => match acc {
            Acc::SumLong(sum, n) | Acc::AvgLong(sum, n) => {
                let v: Option<i128> = match arg {
                    Some(ArgCol::I(c)) => c.get(i).map(i128::from),
                    Some(ArgCol::F(c)) => c.get(i).and_then(|f| float_value_to_i128(f).ok()),
                    _ => None,
                };
                // `float_value_to_i128` errors are propagated by the
                // long kernel; reproduce by re-checking floats here.
                if v.is_none() {
                    if let Some(ArgCol::F(c)) = arg {
                        if let Some(f) = c.get(i) {
                            float_value_to_i128(f)?;
                        }
                    }
                }
                if let Some(v) = v {
                    *sum += v;
                    *n += 1;
                }
            }
            Acc::SumFloat(sum, n) | Acc::AvgFloat(sum, n) => {
                let v: Option<f64> = match arg {
                    Some(ArgCol::F(c)) => c.get(i),
                    Some(ArgCol::I(c)) => c.get(i).map(|x| x as f64),
                    _ => None,
                };
                if let Some(v) = v {
                    *sum += v;
                    *n += 1;
                }
            }
            _ => {}
        },
        AggFunc::Min | AggFunc::Max => match acc {
            Acc::MinMaxF(best, is_max) => {
                let v: Option<f64> = match arg {
                    Some(ArgCol::F(c)) => c.get(i),
                    Some(ArgCol::I(c)) => c.get(i).map(|x| x as f64),
                    _ => None,
                };
                if let Some(v) = v {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                v > *cur
                            } else {
                                v < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
            }
            Acc::MinMaxB(best, is_max) => {
                if let Some(ArgCol::B(c)) = arg {
                    if let Some(v) = c.get(i).map(u8::from) {
                        let replace = match best {
                            None => true,
                            Some(cur) => {
                                if *is_max {
                                    v > *cur
                                } else {
                                    v < *cur
                                }
                            }
                        };
                        if replace {
                            *best = Some(v);
                        }
                    }
                }
            }
            Acc::MinMaxI(best, is_max) | Acc::MinMaxTS(best, is_max) => {
                let v: Option<i64> = match arg {
                    Some(ArgCol::I(c)) => c.get(i),
                    Some(ArgCol::F(c)) => c.get(i).map(|f| f as i64),
                    _ => None,
                };
                if let Some(v) = v {
                    merge_best_i(best, *is_max, Some(v));
                }
            }
            _ => {}
        },
        _ => {}
    }
    Ok(())
}

/// Fused one-pass float-slice aggregates for the ungrouped,
/// unfiltered case: several defs over the *same* plain float column
/// (the Q1 shape — `sum`/`avg`/`min`/`max`/`count(x)` over `px`) in
/// a single scan of the slice. The shape is matched once per group
/// (not per row), and the float sum uses the identical 4-lane
/// assignment as [`kern_sum_float_slice`]'s ungrouped branch, so
/// results are bit-identical to running the per-def kernels.
/// `members` are `(def index, def)` pairs sharing the slice.
fn kern_fused_float_slice(
    slice: &[f64],
    members: &[(usize, &AggregateDef)],
    accs: &mut [Acc],
) -> Result<()> {
    let (mut s0, mut s1, mut s2, mut s3) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
    let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
    let mut best_min: Option<f64> = None;
    let mut best_max: Option<f64> = None;
    let (chunks, remainder) = slice.as_chunks::<4>();
    for &[a, b, c, d] in chunks {
        if !a.is_nan() {
            s0 += a;
            n0 += 1;
            if best_min.is_none_or(|cur| a < cur) {
                best_min = Some(a);
            }
            if best_max.is_none_or(|cur| a > cur) {
                best_max = Some(a);
            }
        }
        if !b.is_nan() {
            s1 += b;
            n1 += 1;
            if best_min.is_none_or(|cur| b < cur) {
                best_min = Some(b);
            }
            if best_max.is_none_or(|cur| b > cur) {
                best_max = Some(b);
            }
        }
        if !c.is_nan() {
            s2 += c;
            n2 += 1;
            if best_min.is_none_or(|cur| c < cur) {
                best_min = Some(c);
            }
            if best_max.is_none_or(|cur| c > cur) {
                best_max = Some(c);
            }
        }
        if !d.is_nan() {
            s3 += d;
            n3 += 1;
            if best_min.is_none_or(|cur| d < cur) {
                best_min = Some(d);
            }
            if best_max.is_none_or(|cur| d > cur) {
                best_max = Some(d);
            }
        }
    }
    for &v in remainder {
        if !v.is_nan() {
            s0 += v;
            n0 += 1;
            if best_min.is_none_or(|cur| v < cur) {
                best_min = Some(v);
            }
            if best_max.is_none_or(|cur| v > cur) {
                best_max = Some(v);
            }
        }
    }
    let total = (s0 + s1) + (s2 + s3);
    let total_n = n0 + n1 + n2 + n3;
    for &(di, def) in members {
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                *s += total;
                *n += total_n;
            }
            Acc::Count(n) => {
                debug_assert_eq!(def.func, AggFunc::Count);
                *n += total_n;
            }
            Acc::MinMaxF(best, is_max) => {
                let cand = if *is_max { best_max } else { best_min };
                if let Some(c) = cand {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                c > *cur
                            } else {
                                c < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(c);
                    }
                }
            }
            _ => return Err(internal_err("fused float accumulator mismatch")),
        }
    }
    Ok(())
}

/// Fused one-pass integer-slice aggregates for the ungrouped,
/// unfiltered case (see [`kern_fused_float_slice`]); the i128 sum
/// uses the identical 4-lane assignment and checked merge as
/// [`kern_sum_long_slice`]'s ungrouped branch. `LONG_NULL`
/// (`i64::MIN`) is the NULL sentinel for both Long and Timestamp
/// storage slices.
fn kern_fused_long_slice(
    slice: &[i64],
    members: &[(usize, &AggregateDef)],
    accs: &mut [Acc],
) -> Result<()> {
    let (mut s0, mut s1, mut s2, mut s3) = (0i128, 0i128, 0i128, 0i128);
    let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
    let mut best_min: Option<i64> = None;
    let mut best_max: Option<i64> = None;
    let (chunks, remainder) = slice.as_chunks::<4>();
    macro_rules! take {
        ($v:expr, $s:ident, $n:ident) => {
            if $v != LONG_NULL {
                $s += i128::from($v);
                $n += 1;
                if best_min.is_none_or(|cur| $v < cur) {
                    best_min = Some($v);
                }
                if best_max.is_none_or(|cur| $v > cur) {
                    best_max = Some($v);
                }
            }
        };
    }
    for &[a, b, c, d] in chunks {
        take!(a, s0, n0);
        take!(b, s1, n1);
        take!(c, s2, n2);
        take!(d, s3, n3);
    }
    for &v in remainder {
        take!(v, s0, n0);
    }
    let total = (s0 + s1) + (s2 + s3);
    let total_n = n0 + n1 + n2 + n3;
    for &(di, def) in members {
        match acc_at(accs, di)? {
            Acc::SumLong(s, n) => {
                *s = s
                    .checked_add(total)
                    .ok_or_else(|| overflow_msg(def.func == AggFunc::Avg))?;
                *n += total_n;
            }
            Acc::AvgLong(s, n) => {
                *s = s
                    .checked_add(total)
                    .ok_or_else(|| overflow_msg(def.func == AggFunc::Avg))?;
                *n += total_n;
            }
            Acc::Count(n) => {
                debug_assert_eq!(def.func, AggFunc::Count);
                *n += total_n;
            }
            Acc::MinMaxI(best, is_max) | Acc::MinMaxTS(best, is_max) => {
                let cand = if *is_max { best_max } else { best_min };
                if let Some(c) = cand {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                c > *cur
                            } else {
                                c < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(c);
                    }
                }
            }
            _ => return Err(internal_err("fused long accumulator mismatch")),
        }
    }
    Ok(())
}

/// `(sum, n, min, max)` over a float slice with the same 4-lane
/// assignment as [`kern_sum_float_slice`]'s ungrouped branch (NaN is
/// NULL). Used by the run-based grouped kernels below.
fn f64_slice_stats(s: &[f64]) -> (f64, u64, Option<f64>, Option<f64>) {
    let (mut s0, mut s1, mut s2, mut s3) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
    let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
    let mut mn: Option<f64> = None;
    let mut mx: Option<f64> = None;
    macro_rules! take {
        ($v:expr, $s:ident, $n:ident) => {
            if !$v.is_nan() {
                $s += $v;
                $n += 1;
                if mn.is_none_or(|c| $v < c) {
                    mn = Some($v);
                }
                if mx.is_none_or(|c| $v > c) {
                    mx = Some($v);
                }
            }
        };
    }
    let (chunks, remainder) = s.as_chunks::<4>();
    for &[a, b, c, d] in chunks {
        take!(a, s0, n0);
        take!(b, s1, n1);
        take!(c, s2, n2);
        take!(d, s3, n3);
    }
    for &v in remainder {
        take!(v, s0, n0);
    }
    ((s0 + s1) + (s2 + s3), n0 + n1 + n2 + n3, mn, mx)
}

/// `(sum, n, min, max)` over an integer slice with the same 4-lane
/// assignment as [`kern_sum_long_slice`]'s ungrouped branch
/// (`LONG_NULL` is NULL).
fn i64_slice_stats(s: &[i64]) -> (i128, u64, Option<i64>, Option<i64>) {
    let (mut s0, mut s1, mut s2, mut s3) = (0i128, 0i128, 0i128, 0i128);
    let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
    let mut mn: Option<i64> = None;
    let mut mx: Option<i64> = None;
    macro_rules! take {
        ($v:expr, $s:ident, $n:ident) => {
            if $v != LONG_NULL {
                $s += i128::from($v);
                $n += 1;
                if mn.is_none_or(|c| $v < c) {
                    mn = Some($v);
                }
                if mx.is_none_or(|c| $v > c) {
                    mx = Some($v);
                }
            }
        };
    }
    let (chunks, remainder) = s.as_chunks::<4>();
    for &[a, b, c, d] in chunks {
        take!(a, s0, n0);
        take!(b, s1, n1);
        take!(c, s2, n2);
        take!(d, s3, n3);
    }
    for &v in remainder {
        take!(v, s0, n0);
    }
    ((s0 + s1) + (s2 + s3), n0 + n1 + n2 + n3, mn, mx)
}

/// Maximal constant-`gid` runs of `gids[..len]`, or `None` when the
/// runs exceed `max_runs` (early exit: interleaved keys stay on the
/// per-row scatter kernels, which are faster there). Caller uses
/// this only under an all-pass mask, where every row's gid is live.
fn gid_runs_capped(
    gids: &[u32],
    len: usize,
    max_runs: usize,
) -> Option<Vec<(u32, std::ops::Range<usize>)>> {
    if len == 0 || gids.len() < len {
        return None;
    }
    let mut runs: Vec<(u32, std::ops::Range<usize>)> = Vec::new();
    let mut start = 0usize;
    let mut cur = gids[0];
    for (i, &g) in gids.iter().enumerate().take(len).skip(1) {
        if g != cur {
            runs.push((cur, start..i));
            if runs.len() > max_runs {
                return None;
            }
            cur = g;
            start = i;
        }
    }
    runs.push((cur, start..len));
    (runs.len() <= max_runs).then_some(runs)
}

/// Run-based grouped kernel for one aggregate: when the group's
/// rows form long contiguous runs in storage order (symbol-clustered
/// slices, sorted keys), accumulate each run with the slice kernels
/// into registers and merge once per run instead of scattering per
/// row. Returns `None` for shapes that keep the per-row kernels
/// (non-slice args, conversions that propagate errors, Welford,
/// first/last, mul-fused operands). Float sums reassociate exactly
/// like the ungrouped slice kernels (4-lane per run); integer sums
/// and min/max are exact.
#[allow(clippy::too_many_arguments)]
fn kern_grouped_runs(
    def: &AggregateDef,
    arg: Option<&ArgCol<'_>>,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    runs: &[(u32, std::ops::Range<usize>)],
) -> Option<Result<()>> {
    match def.func {
        AggFunc::Count if def.star => {
            for &(gid, ref range) in runs {
                match acc_at(accs, gid as usize * stride + di) {
                    Ok(Acc::Count(n)) => *n += (range.end - range.start) as u64,
                    Ok(_) => return Some(Err(internal_err("count accumulator mismatch"))),
                    Err(e) => return Some(Err(e)),
                }
            }
            Some(Ok(()))
        }
        AggFunc::Count => {
            // Non-NULL count over a storage slice, per run.
            enum Cnt<'a> {
                F(&'a [f64]),
                I(&'a [i64]),
                Sym(&'a [u32]),
            }
            let cnt = match arg {
                Some(ArgCol::F(F64Col::Slice(s))) => Cnt::F(s),
                Some(ArgCol::I(I64Col::Slice(s))) => Cnt::I(s),
                Some(ArgCol::Sym(s)) => Cnt::Sym(s),
                _ => return None,
            };
            for &(gid, ref range) in runs {
                let n = match &cnt {
                    Cnt::F(s) => s
                        .get(range.clone())
                        .map_or(0, |v| v.iter().filter(|x| !x.is_nan()).count())
                        as u64,
                    Cnt::I(s) => s
                        .get(range.clone())
                        .map_or(0, |v| v.iter().filter(|x| **x != LONG_NULL).count())
                        as u64,
                    Cnt::Sym(s) => s
                        .get(range.clone())
                        .map_or(0, |v| v.iter().filter(|x| **x != SYMBOL_NULL).count())
                        as u64,
                };
                match acc_at(accs, gid as usize * stride + di) {
                    Ok(Acc::Count(c)) => *c += n,
                    Ok(_) => return Some(Err(internal_err("count accumulator mismatch"))),
                    Err(e) => return Some(Err(e)),
                }
            }
            Some(Ok(()))
        }
        AggFunc::Sum | AggFunc::Avg => {
            let is_avg = def.func == AggFunc::Avg;
            let float_acc = matches!(fresh_acc(def), Acc::SumFloat(..) | Acc::AvgFloat(..));
            if float_acc {
                if let Some(ArgCol::F(F64Col::Slice(s))) = arg {
                    for &(gid, ref range) in runs {
                        let (sum, n, _, _) = f64_slice_stats(s.get(range.clone()).unwrap_or(&[]));
                        match acc_at(accs, gid as usize * stride + di) {
                            Ok(Acc::SumFloat(a, c)) | Ok(Acc::AvgFloat(a, c)) => {
                                *a += sum;
                                *c += n;
                            }
                            Ok(_) => {
                                return Some(Err(internal_err("float sum accumulator mismatch")))
                            }
                            Err(e) => return Some(Err(e)),
                        }
                    }
                    return Some(Ok(()));
                }
                if let Some(ArgCol::I(I64Col::Slice(s))) = arg {
                    for &(gid, ref range) in runs {
                        let mut sum = 0.0f64;
                        let mut n = 0u64;
                        for &v in s.get(range.clone()).unwrap_or(&[]) {
                            if v != LONG_NULL {
                                sum += v as f64;
                                n += 1;
                            }
                        }
                        match acc_at(accs, gid as usize * stride + di) {
                            Ok(Acc::SumFloat(a, c)) | Ok(Acc::AvgFloat(a, c)) => {
                                *a += sum;
                                *c += n;
                            }
                            Ok(_) => {
                                return Some(Err(internal_err("float sum accumulator mismatch")))
                            }
                            Err(e) => return Some(Err(e)),
                        }
                    }
                    return Some(Ok(()));
                }
                return None;
            }
            if let Some(ArgCol::I(I64Col::Slice(s))) = arg {
                for &(gid, ref range) in runs {
                    let (sum, n, _, _) = i64_slice_stats(s.get(range.clone()).unwrap_or(&[]));
                    match acc_at(accs, gid as usize * stride + di) {
                        Ok(Acc::SumLong(a, c)) | Ok(Acc::AvgLong(a, c)) => {
                            match a.checked_add(sum) {
                                Some(v) => *a = v,
                                None => return Some(Err(overflow_msg(is_avg))),
                            }
                            *c += n;
                        }
                        Ok(_) => {
                            return Some(Err(internal_err("integer sum accumulator mismatch")))
                        }
                        Err(e) => return Some(Err(e)),
                    }
                }
                return Some(Ok(()));
            }
            None
        }
        AggFunc::Min | AggFunc::Max => {
            let is_max = def.func == AggFunc::Max;
            // Float accumulator over float / integer slices.
            if matches!(fresh_acc(def), Acc::MinMaxF(..)) {
                if let Some(ArgCol::F(F64Col::Slice(s))) = arg {
                    for &(gid, ref range) in runs {
                        let (_, _, mn, mx) = f64_slice_stats(s.get(range.clone()).unwrap_or(&[]));
                        let cand = if is_max { mx } else { mn };
                        if let Some(c) = cand {
                            match acc_at(accs, gid as usize * stride + di) {
                                Ok(Acc::MinMaxF(best, m)) => {
                                    let replace = match best {
                                        None => true,
                                        Some(cur) => {
                                            if *m {
                                                c > *cur
                                            } else {
                                                c < *cur
                                            }
                                        }
                                    };
                                    if replace {
                                        *best = Some(c);
                                    }
                                }
                                Ok(_) => {
                                    return Some(Err(internal_err("min/max accumulator mismatch")))
                                }
                                Err(e) => return Some(Err(e)),
                            }
                        }
                    }
                    return Some(Ok(()));
                }
                if let Some(ArgCol::I(I64Col::Slice(s))) = arg {
                    for &(gid, ref range) in runs {
                        let (_, _, mn, mx) = i64_slice_stats(s.get(range.clone()).unwrap_or(&[]));
                        let cand = if is_max { mx } else { mn }.map(|v| v as f64);
                        if let Some(c) = cand {
                            match acc_at(accs, gid as usize * stride + di) {
                                Ok(Acc::MinMaxF(best, m)) => {
                                    let replace = match best {
                                        None => true,
                                        Some(cur) => {
                                            if *m {
                                                c > *cur
                                            } else {
                                                c < *cur
                                            }
                                        }
                                    };
                                    if replace {
                                        *best = Some(c);
                                    }
                                }
                                Ok(_) => {
                                    return Some(Err(internal_err("min/max accumulator mismatch")))
                                }
                                Err(e) => return Some(Err(e)),
                            }
                        }
                    }
                    return Some(Ok(()));
                }
                return None;
            }
            // Integer/timestamp accumulator over integer slices;
            // float slices truncate toward zero per element exactly
            // like `kern_minmax_i`'s closure (truncation is monotone,
            // so the extremum converts identically).
            if let Some(ArgCol::I(I64Col::Slice(s))) = arg {
                for &(gid, ref range) in runs {
                    let (_, _, mn, mx) = i64_slice_stats(s.get(range.clone()).unwrap_or(&[]));
                    let cand = if is_max { mx } else { mn };
                    if let Some(c) = cand {
                        match acc_at(accs, gid as usize * stride + di) {
                            Ok(Acc::MinMaxI(best, m)) | Ok(Acc::MinMaxTS(best, m)) => {
                                let replace = match best {
                                    None => true,
                                    Some(cur) => {
                                        if *m {
                                            c > *cur
                                        } else {
                                            c < *cur
                                        }
                                    }
                                };
                                if replace {
                                    *best = Some(c);
                                }
                            }
                            Ok(_) => {
                                return Some(Err(internal_err("min/max accumulator mismatch")))
                            }
                            Err(e) => return Some(Err(e)),
                        }
                    }
                }
                return Some(Ok(()));
            }
            if let Some(ArgCol::F(F64Col::Slice(s))) = arg {
                for &(gid, ref range) in runs {
                    let mut cand: Option<i64> = None;
                    for &v in s.get(range.clone()).unwrap_or(&[]) {
                        if !v.is_nan() {
                            let c = v as i64;
                            let replace = match cand {
                                None => true,
                                Some(cur) => {
                                    if is_max {
                                        c > cur
                                    } else {
                                        c < cur
                                    }
                                }
                            };
                            if replace {
                                cand = Some(c);
                            }
                        }
                    }
                    if let Some(c) = cand {
                        match acc_at(accs, gid as usize * stride + di) {
                            Ok(Acc::MinMaxI(best, m)) | Ok(Acc::MinMaxTS(best, m)) => {
                                let replace = match best {
                                    None => true,
                                    Some(cur) => {
                                        if *m {
                                            c > *cur
                                        } else {
                                            c < *cur
                                        }
                                    }
                                };
                                if replace {
                                    *best = Some(c);
                                }
                            }
                            Ok(_) => {
                                return Some(Err(internal_err("min/max accumulator mismatch")))
                            }
                            Err(e) => return Some(Err(e)),
                        }
                    }
                }
                return Some(Ok(()));
            }
            None
        }
        _ => None,
    }
}

fn run_agg_chunk_typed(plan: &SelectPlan, chunk: &ChunkView<'_>) -> Result<TypedChunk> {
    let dict = chunk.dict;
    let len = chunk.len;
    let mask = where_mask_pred(plan.where_expr.as_ref(), chunk)?;
    let mask_ref = &mask;
    let stride = plan.aggregates.len();

    let mut group_vecs = Vec::with_capacity(plan.group_by.len());
    for expr in &plan.group_by {
        group_vecs.push(eval_expr(expr, chunk)?);
    }
    let mut arg_vecs: Vec<Option<Vector<'_>>> = Vec::with_capacity(stride);
    // Fused `sum(col * col)` / `avg(col * col)` over float slices (see
    // `kern_sum_float_mul_slice`): when both operands evaluate to
    // float slices the operands are kept here alongside a `None` arg
    // vector (the first/last materialisation only reads arg vectors
    // for First/Last defs, never Sum/Avg).
    let mut mul_arg_vecs: Vec<Option<(Vector<'_>, Vector<'_>)>> = Vec::with_capacity(stride);
    for def in &plan.aggregates {
        let fused: Option<(Vector<'_>, Vector<'_>)> = match (&def.func, &def.arg) {
            (
                AggFunc::Sum | AggFunc::Avg,
                Some(Expr::Binary {
                    op: BinaryOp::Multiply,
                    left,
                    right,
                    ty: SqlType::Float,
                }),
            ) if !def.distinct
                && matches!(**left, Expr::Column { .. })
                && matches!(**right, Expr::Column { .. }) =>
            {
                let lv = eval_expr(left, chunk)?;
                let rv = eval_expr(right, chunk)?;
                if matches!(lv, Vector::FloatSlice(_)) && matches!(rv, Vector::FloatSlice(_)) {
                    Some((lv, rv))
                } else {
                    None
                }
            }
            _ => None,
        };
        if fused.is_some() {
            arg_vecs.push(None);
        } else {
            match &def.arg {
                Some(arg) => arg_vecs.push(Some(eval_expr(arg, chunk)?)),
                None => arg_vecs.push(None),
            }
        }
        mul_arg_vecs.push(fused);
    }
    let argcols: Vec<Option<ArgCol<'_>>> =
        arg_vecs.iter().map(|o| o.as_ref().map(arg_col)).collect();
    // NOTE (Phase 7a B2 A/B): a dispatch-per-row fused kernel was
    // measured 2-4x slower than the per-aggregate slice kernels
    // below on the laptop (chunk working sets fit in cache, so
    // extra passes are cheap and autovectorize, while per-row
    // match dispatch on (func, Acc, ArgCol) does not). The fused
    // per-row updater is retained only for the parted SAMPLE BY
    // path, where per-bucket Acc accumulation is inherent.

    if plan.group_by.is_empty() {
        let mut accs: Vec<Acc> = plan.aggregates.iter().map(fresh_acc).collect();
        // Column-fused one-pass kernels for defs sharing one plain
        // slice column (unfiltered only): the dispatch happens once
        // per column group, unlike the per-row fused updater above.
        let mut fused_done = vec![false; stride];
        if mask_ref.is_all() && stride > 1 {
            // (column idx, is_float_slice, member def indices)
            let mut groups: Vec<(usize, bool, Vec<usize>)> = Vec::new();
            for (di, def) in plan.aggregates.iter().enumerate() {
                if mul_arg_vecs.get(di).and_then(|o| o.as_ref()).is_some() {
                    continue;
                }
                let Some(Expr::Column { idx, .. }) = def.arg.as_ref() else {
                    continue;
                };
                if !matches!(
                    def.func,
                    AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max | AggFunc::Count
                ) {
                    continue;
                }
                let is_float = match argcols.get(di).and_then(|o| o.as_ref()) {
                    Some(ArgCol::F(F64Col::Slice(_)))
                        if matches!(
                            fresh_acc(def),
                            Acc::SumFloat(..)
                                | Acc::AvgFloat(..)
                                | Acc::MinMaxF(..)
                                | Acc::Count(_)
                        ) =>
                    {
                        true
                    }
                    Some(ArgCol::I(I64Col::Slice(_)))
                        if matches!(
                            fresh_acc(def),
                            Acc::SumLong(..)
                                | Acc::AvgLong(..)
                                | Acc::MinMaxI(..)
                                | Acc::MinMaxTS(..)
                                | Acc::Count(_)
                        ) =>
                    {
                        false
                    }
                    _ => continue,
                };
                match groups
                    .iter_mut()
                    .find(|(c, f, _)| *c == *idx && *f == is_float)
                {
                    Some((_, _, members)) => members.push(di),
                    None => groups.push((*idx, is_float, vec![di])),
                }
            }
            for (_, is_float, members) in &groups {
                if members.len() < 2 {
                    continue;
                }
                let mem: Vec<(usize, &AggregateDef)> = members
                    .iter()
                    .map(|&di| (di, &plan.aggregates[di]))
                    .collect();
                if *is_float {
                    if let Some(Some(ArgCol::F(F64Col::Slice(s)))) =
                        argcols.get(members[0]).map(|o| o.as_ref())
                    {
                        let s: &[f64] = s;
                        kern_fused_float_slice(s, &mem, &mut accs)?;
                    } else {
                        continue;
                    }
                } else if let Some(Some(ArgCol::I(I64Col::Slice(s)))) =
                    argcols.get(members[0]).map(|o| o.as_ref())
                {
                    let s: &[i64] = s;
                    kern_fused_long_slice(s, &mem, &mut accs)?;
                } else {
                    continue;
                }
                for &di in members {
                    fused_done[di] = true;
                }
            }
        }
        for (di, def) in plan.aggregates.iter().enumerate() {
            if fused_done[di] {
                continue;
            }
            if let Some((Vector::FloatSlice(x), Vector::FloatSlice(y))) =
                mul_arg_vecs.get(di).and_then(|o| o.as_ref())
            {
                kern_sum_float_mul_slice(x, y, &mut accs, di, stride, None, mask_ref, len)?;
                continue;
            }
            apply_kernel(
                def,
                argcols.get(di).and_then(|o| o.as_ref()),
                &mut accs,
                di,
                stride,
                None,
                mask_ref,
                len,
                dict,
            )?;
        }
        materialise_first_last(&mut accs, stride, 1, &arg_vecs, dict);
        return Ok(TypedChunk {
            groups: vec![TypedGroup {
                rep: GroupKey::Empty,
                key_values: Vec::new(),
                accs,
            }],
        });
    }

    let keycols: Vec<KeyCol<'_>> = group_vecs.iter().map(key_col).collect();
    let GidResult { gids, reps } = compute_gids(plan, &keycols, mask_ref, len, dict)?;
    let ngroups = reps.len();

    let mut accs: Vec<Acc> = Vec::with_capacity(ngroups * stride);
    for _ in 0..ngroups {
        for def in &plan.aggregates {
            accs.push(fresh_acc(def));
        }
    }
    // Run-based grouped kernels: long constant-gid runs (clustered
    // slices, sorted keys) accumulate per run instead of scattering
    // per row. Only under an all-pass mask (every gid live); the
    // capped scan falls back to per-row kernels on interleaved keys.
    let runs: Option<Vec<(u32, std::ops::Range<usize>)>> = if mask_ref.is_all() && len >= 16 {
        gid_runs_capped(&gids, len, (len / 8).max(1))
    } else {
        None
    };
    for (di, def) in plan.aggregates.iter().enumerate() {
        if let Some((Vector::FloatSlice(x), Vector::FloatSlice(y))) =
            mul_arg_vecs.get(di).and_then(|o| o.as_ref())
        {
            kern_sum_float_mul_slice(x, y, &mut accs, di, stride, Some(&gids), mask_ref, len)?;
            continue;
        }
        if let Some(runs) = &runs {
            if let Some(res) = kern_grouped_runs(
                def,
                argcols.get(di).and_then(|o| o.as_ref()),
                &mut accs,
                di,
                stride,
                runs,
            ) {
                res?;
                continue;
            }
        }
        apply_kernel(
            def,
            argcols.get(di).and_then(|o| o.as_ref()),
            &mut accs,
            di,
            stride,
            Some(&gids),
            mask_ref,
            len,
            dict,
        )?;
    }
    materialise_first_last(&mut accs, stride, ngroups, &arg_vecs, dict);

    let mut groups: Vec<TypedGroup> = Vec::with_capacity(ngroups);
    let mut acc_iter = accs.into_iter();
    for &rep_row in &reps {
        let key_values: Vec<Value> = group_vecs
            .iter()
            .map(|v| v.get_value(rep_row, dict))
            .collect();
        let rep_key = if keycols.len() == 1 {
            if let KeyCol::Sym(slice) = &keycols[0] {
                let raw = slice.get(rep_row).copied().unwrap_or(SYMBOL_NULL);
                GroupKey::Sym(canon_symbol(raw, dict.len()))
            } else {
                GroupKey::Vals(key_values.iter().map(KeyVal::of).collect())
            }
        } else {
            GroupKey::Vals(key_values.iter().map(KeyVal::of).collect())
        };
        let seg: Vec<Acc> = acc_iter.by_ref().take(stride).collect();
        groups.push(TypedGroup {
            rep: rep_key,
            key_values,
            accs: seg,
        });
    }
    Ok(TypedChunk { groups })
}

// ---------------------------------------------------------------------------
// Chunk tasks
// ---------------------------------------------------------------------------

struct AggGroup {
    key_values: Vec<Value>,
    states: Vec<AggState>,
}

#[derive(Default)]
struct AggChunk {
    order: Vec<GroupKey>,
    groups: HashMap<GroupKey, AggGroup>,
}

fn ensure_group<'r>(
    plan: &SelectPlan,
    key: GroupKey,
    key_values: Vec<Value>,
    result: &'r mut AggChunk,
) -> &'r mut AggGroup {
    match result.groups.entry(key.clone()) {
        MapEntry::Occupied(entry) => entry.into_mut(),
        MapEntry::Vacant(entry) => {
            let states = plan.aggregates.iter().map(fresh_agg_state).collect();
            result.order.push(key);
            entry.insert(AggGroup { key_values, states })
        }
    }
}

/// `Vector::get_value` with a one-entry run memo for symbol
/// scalars (Phase 7d item 5): resolving a symbol id takes two
/// RwLock read locks in the dictionary arena per call, and result
/// columns are typically constant or long runs of one id (a
/// filtered symbol, a clustered slice), so consecutive repeats
/// reuse the previous string instead of re-locking. The memo is a
/// plain local slot — no cross-query state.
fn get_value_run_memo(
    v: &Vector<'_>,
    i: usize,
    dict: &SymSnapshot,
    slot: &mut Option<(u32, Value)>,
) -> Value {
    match v.get_scalar(i, dict) {
        ScalarRef::Symbol(idx) => {
            if let Some((id, val)) = slot.as_ref() {
                if *id == idx {
                    return val.clone();
                }
            }
            let val = dict.get(idx).map_or(Value::Null, Value::Text);
            *slot = Some((idx, val.clone()));
            val
        }
        s => s.to_value(dict),
    }
}

fn run_row_chunk(plan: &SelectPlan, chunk: &ChunkView<'_>) -> Result<Vec<Entry>> {
    let mask = where_mask(plan.where_expr.as_ref(), chunk)?;
    let mut proj_vectors = Vec::with_capacity(plan.projection.len());
    for item in &plan.projection {
        proj_vectors.push(eval_expr(&item.expr, chunk)?);
    }
    let mut order_vectors = Vec::with_capacity(plan.order_by.len());
    for item in &plan.order_by {
        order_vectors.push(eval_expr(&item.expr, chunk)?);
    }
    let mut proj_slots: Vec<Option<(u32, Value)>> = vec![None; proj_vectors.len()];
    let mut order_slots: Vec<Option<(u32, Value)>> = vec![None; order_vectors.len()];
    let mut entries = Vec::with_capacity(mask.iter().filter(|&&k| k).count());
    for (i, &keep) in mask.iter().enumerate() {
        if !keep {
            continue;
        }
        let values: Vec<Value> = proj_vectors
            .iter()
            .zip(proj_slots.iter_mut())
            .map(|(v, slot)| get_value_run_memo(v, i, chunk.dict, slot))
            .collect();
        let keys: Vec<Value> = order_vectors
            .iter()
            .zip(order_slots.iter_mut())
            .map(|(v, slot)| get_value_run_memo(v, i, chunk.dict, slot))
            .collect();
        entries.push(Entry { values, keys });
    }
    Ok(entries)
}

/// One chunk task's direct column-wise row output (Phase 7c Q11):
/// projected columns built typed-vector by typed-vector plus a flat
/// row-major array of ORDER BY key values (`kept * order_by.len()`),
/// avoiding the two heap allocations per row `Entry { values, keys }`
/// cost on large row results (measured ~250ns/row/col).
struct DirectChunk {
    cols: Vec<ResultColumn>,
    keys: Vec<DirectKey>,
    kept: usize,
}

/// One ORDER BY key cell of a [`DirectChunk`]: a materialised
/// [`Value`] for generic expressions, or a raw dictionary id for a
/// plain symbol column (no per-row string clone / dictionary lock;
/// resolved once per column in `finalize_direct_chunks`).
#[derive(Debug, Clone)]
enum DirectKey {
    Val(Value),
    Sym(Option<u32>),
}

/// Lexicographic rank of each distinct symbol id present in one
/// ORDER BY column (rank order == text order), built once per
/// column so the row sort compares `u32` ranks instead of strings.
enum SymRank {
    Dense(Vec<u32>),
    Map(HashMap<u32, u32>),
}

impl SymRank {
    fn rank_of(&self, id: u32) -> Option<u32> {
        match self {
            SymRank::Dense(v) => v.get(id as usize).copied().filter(|&r| r != u32::MAX),
            SymRank::Map(m) => m.get(&id).copied(),
        }
    }

    fn build(dict: &SymSnapshot, flat: &[DirectKey], nk: usize, col: usize, total: usize) -> Self {
        let dict_len = dict.len();
        let mut distinct: Vec<u32> = Vec::new();
        for row in 0..total {
            if let DirectKey::Sym(Some(id)) = flat[row * nk + col] {
                if (id as usize) < dict_len {
                    distinct.push(id);
                }
            }
        }
        distinct.sort_unstable();
        distinct.dedup();
        // Borrowed texts for the distinct ids only: one dictionary
        // lookup per distinct id, none per row or per comparison.
        let mut texts: Vec<(&str, u32)> = Vec::with_capacity(distinct.len());
        for id in distinct {
            if let Some(s) = dict.get_str(id) {
                texts.push((s, id));
            }
        }
        texts.sort_unstable_by(|a, b| a.0.cmp(b.0));
        if dict_len <= 8_000_000 {
            let mut dense = vec![u32::MAX; dict_len];
            for (pos, &(_, id)) in texts.iter().enumerate() {
                dense[id as usize] = pos as u32;
            }
            SymRank::Dense(dense)
        } else {
            SymRank::Map(
                texts
                    .iter()
                    .enumerate()
                    .map(|(pos, &(_, id))| (id, pos as u32))
                    .collect(),
            )
        }
    }
}

/// Build one result column directly from an evaluated vector: one
/// match on the vector kind (not per row), sentinels mapped to NULL.
/// Falls back to per-row `Value` appends when the vector kind does
/// not match the declared output type (numeric unification cases).
/// Symbol ids -> dictionary-carrying result column: copies the
/// `u32` ids only (no per-row string allocation, no dictionary
/// locks); text resolves on demand from the snapshot arena.
fn symbol_slice_to_column(s: &[u32], dict: &SymSnapshot) -> ResultColumn {
    ResultColumn::from_symbol_ids(
        s.iter()
            .map(|&x| if x == SYMBOL_NULL { None } else { Some(x) })
            .collect(),
        dict,
    )
}

fn vector_to_result_column(
    v: &Vector<'_>,
    ty: SqlType,
    len: usize,
    dict: &SymSnapshot,
) -> ResultColumn {
    let expected_text = matches!(ty, SqlType::Symbol | SqlType::Text | SqlType::Null);
    let col = match v {
        Vector::Const(value) => {
            let mut col = ResultColumn::empty_for_type(ty);
            col.reserve(len);
            for _ in 0..len {
                // append_value cannot fail for a well-typed const;
                // keep the row alignment whatever happens.
                let _ = col.append_value(value.clone());
            }
            return col;
        }
        Vector::BoolSlice(s) => ResultColumn::Bool(s.iter().map(|&b| Some(b != 0)).collect()),
        Vector::BoolVec(s) => ResultColumn::Bool(s.clone()),
        Vector::BoolOptSlice(s) => ResultColumn::Bool(s.to_vec()),
        Vector::ShortSlice(s) => ResultColumn::Short(
            s.iter()
                .map(|&x| if x == SHORT_NULL { None } else { Some(x) })
                .collect(),
        ),
        Vector::IntSlice(s) => ResultColumn::Int(
            s.iter()
                .map(|&x| if x == INT_NULL { None } else { Some(x) })
                .collect(),
        ),
        Vector::LongSlice(s) => ResultColumn::Long(
            s.iter()
                .map(|&x| if x == LONG_NULL { None } else { Some(x) })
                .collect(),
        ),
        Vector::LongVec(s) => ResultColumn::Long(s.clone()),
        Vector::RealSlice(s) => ResultColumn::Real(
            s.iter()
                .map(|&x| if x.is_nan() { None } else { Some(x) })
                .collect(),
        ),
        Vector::FloatSlice(s) => ResultColumn::Float(
            s.iter()
                .map(|&x| if x.is_nan() { None } else { Some(x) })
                .collect(),
        ),
        Vector::FloatVec(s) => ResultColumn::Float(s.clone()),
        Vector::TimestampSlice(s) => ResultColumn::Timestamp(
            s.iter()
                .map(|&x| if x == i64::MIN { None } else { Some(x) })
                .collect(),
        ),
        Vector::TimestampVec(s) => ResultColumn::Timestamp(s.clone()),
        Vector::Numeric8Slice { coeff, scale } => ResultColumn::Numeric(
            coeff
                .iter()
                .map(|&c| (c != NUMERIC8_NULL).then(|| Decimal::from_coeff8(c, *scale)))
                .collect(),
        ),
        Vector::Numeric16Slice { coeff, scale } => ResultColumn::Numeric(
            coeff
                .iter()
                .map(|&c| (c != NUMERIC16_NULL).then(|| Decimal::from_coeff16(c, *scale)))
                .collect(),
        ),
        Vector::NumericVec(s) => ResultColumn::Numeric(s.clone()),
        Vector::NumericOptSlice(s) => ResultColumn::Numeric(s.to_vec()),
        Vector::SymbolSlice(s) => symbol_slice_to_column(s, dict),
        Vector::TextVec(s) => ResultColumn::Text(s.clone()),
        Vector::TextSlice(s) => ResultColumn::Text(s.to_vec()),
    };
    let kind_ok = match (&col, ty) {
        (ResultColumn::Bool(_), SqlType::Bool) => true,
        (ResultColumn::Short(_), SqlType::Short) => true,
        (ResultColumn::Int(_), SqlType::Int) => true,
        (ResultColumn::Long(_), SqlType::Long) => true,
        (ResultColumn::Real(_), SqlType::Real) => true,
        (ResultColumn::Float(_), SqlType::Float) => true,
        (ResultColumn::Timestamp(_), SqlType::Timestamp) => true,
        (ResultColumn::Numeric(_), SqlType::Numeric(_)) => true,
        (ResultColumn::Text(_), _) => expected_text,
        (ResultColumn::Symbol { .. }, _) => expected_text,
        _ => false,
    };
    if kind_ok {
        col
    } else {
        // Rare unification fallback: rebuild via values (same
        // conversions as the Entry path's column_append).
        let mut out = ResultColumn::empty_for_type(ty);
        out.reserve(len);
        for i in 0..len {
            let _ = out.append_value(v.get_value(i, dict));
        }
        out
    }
}

/// Keep only `mask`-true rows of a freshly built column (in-place
/// compaction through a fresh vec; only used on filtered chunks).
fn compact_result_column(col: &mut ResultColumn, mask: &[bool], kept: usize) {
    match col {
        ResultColumn::Bool(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Long(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Short(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Int(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Real(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Float(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Timestamp(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Text(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x.clone());
                }
            }
            *v = out;
        }
        ResultColumn::Symbol { ids, .. } => {
            let mut out = Vec::with_capacity(kept);
            for (i, x) in ids.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(*x);
                }
            }
            *ids = out;
        }
        ResultColumn::Numeric(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x.clone());
                }
            }
            *v = out;
        }
    }
}

/// Direct column-wise twin of [`run_row_chunk`].
fn run_row_chunk_direct(plan: &SelectPlan, chunk: &ChunkView<'_>) -> Result<DirectChunk> {
    let prof = exec_profile_enabled();
    let t0 = prof.then(std::time::Instant::now);
    let mask = where_mask(plan.where_expr.as_ref(), chunk)?;
    let kept = mask.iter().filter(|&&k| k).count();
    let all_keep = kept == mask.len();
    let mask_ms = t0.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3);
    let t1 = prof.then(std::time::Instant::now);
    let mut cols: Vec<ResultColumn> = Vec::with_capacity(plan.projection.len());
    for item in &plan.projection {
        let v = eval_expr(&item.expr, chunk)?;
        let mut col = vector_to_result_column(&v, item.expr.ty(), chunk.len, chunk.dict);
        if !all_keep {
            compact_result_column(&mut col, &mask, kept);
        }
        cols.push(col);
    }
    let conv_ms = t1.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3);
    let mut keys: Vec<DirectKey> = Vec::new();
    if !plan.order_by.is_empty() {
        let mut order_vectors = Vec::with_capacity(plan.order_by.len());
        for item in &plan.order_by {
            order_vectors.push(eval_expr(&item.expr, chunk)?);
        }
        keys.reserve(kept * order_vectors.len());
        let mut order_slots: Vec<Option<(u32, Value)>> = vec![None; order_vectors.len()];
        for (i, &keep) in mask.iter().enumerate() {
            if !keep {
                continue;
            }
            for (v, slot) in order_vectors.iter().zip(order_slots.iter_mut()) {
                // Plain symbol columns keep raw ids (4 bytes/row, no
                // string clone, no dictionary lock); finalize ranks
                // them once per column. Everything else materialises
                // as before.
                match v {
                    Vector::SymbolSlice(s) => {
                        let x = s.get(i).copied().unwrap_or(SYMBOL_NULL);
                        keys.push(DirectKey::Sym(if x == SYMBOL_NULL {
                            None
                        } else {
                            Some(x)
                        }));
                    }
                    _ => keys.push(DirectKey::Val(get_value_run_memo(v, i, chunk.dict, slot))),
                }
            }
        }
    }
    if prof {
        eprintln!(
            "[exec-profile] row_chunk_direct len={} mask_ms={mask_ms:.3} conv_ms={conv_ms:.3} keys_ms={:.3}",
            chunk.len,
            t0.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3) - mask_ms - conv_ms
        );
    }
    Ok(DirectChunk { cols, keys, kept })
}

/// Append `src` columns onto `dst` (same projection), moving storage.
fn append_result_columns(dst: &mut Vec<ResultColumn>, src: Vec<ResultColumn>) -> Result<()> {
    if dst.is_empty() {
        dst.extend(src);
        return Ok(());
    }
    if dst.len() != src.len() {
        return Err(Error::TypeError(
            "internal: direct chunk column count mismatch".into(),
        ));
    }
    for (d, s) in dst.iter_mut().zip(src) {
        // Symbol destination meeting a text (or differently-watermarked
        // symbol) chunk: fall back to a materialised text column for
        // the merged column rather than dropping unresolvable texts
        // to NULL. Same-query chunks share one snapshot, so this is
        // only a defensive path.
        let symbol_to_text = match (&*d, &s) {
            (
                ResultColumn::Symbol {
                    symbols: sa,
                    len: la,
                    ..
                },
                ResultColumn::Symbol {
                    symbols: sb,
                    len: lb,
                    ..
                },
            ) => !(Arc::ptr_eq(sa, sb) && la == lb),
            (ResultColumn::Symbol { .. }, ResultColumn::Text(_)) => true,
            _ => false,
        };
        if symbol_to_text {
            let old = std::mem::replace(d, ResultColumn::Bool(Vec::new()));
            let mut texts: Vec<Option<String>> = match old {
                ResultColumn::Symbol { ids, symbols, len } => ids
                    .iter()
                    .map(|id| {
                        id.and_then(|i| symbols.get_str_within(i, len))
                            .map(str::to_string)
                    })
                    .collect(),
                _ => unreachable!(),
            };
            match s {
                ResultColumn::Text(b) => texts.extend(b),
                ResultColumn::Symbol { ids, symbols, len } => texts.extend(ids.iter().map(|id| {
                    id.and_then(|i| symbols.get_str_within(i, len))
                        .map(str::to_string)
                })),
                _ => unreachable!(),
            }
            *d = ResultColumn::Text(texts);
            continue;
        }
        match (d, s) {
            (ResultColumn::Bool(a), ResultColumn::Bool(mut b)) => a.append(&mut b),
            (ResultColumn::Short(a), ResultColumn::Short(mut b)) => a.append(&mut b),
            (ResultColumn::Int(a), ResultColumn::Int(mut b)) => a.append(&mut b),
            (ResultColumn::Long(a), ResultColumn::Long(mut b)) => a.append(&mut b),
            (ResultColumn::Real(a), ResultColumn::Real(mut b)) => a.append(&mut b),
            (ResultColumn::Float(a), ResultColumn::Float(mut b)) => a.append(&mut b),
            (ResultColumn::Timestamp(a), ResultColumn::Timestamp(mut b)) => a.append(&mut b),
            (ResultColumn::Numeric(a), ResultColumn::Numeric(mut b)) => a.append(&mut b),
            (ResultColumn::Text(a), ResultColumn::Text(mut b)) => a.append(&mut b),
            (ResultColumn::Symbol { ids: a, .. }, ResultColumn::Symbol { ids: b, .. }) => {
                a.extend(b)
            }
            (
                ResultColumn::Text(a),
                ResultColumn::Symbol {
                    ids: b,
                    symbols: sb,
                    len: lb,
                },
            ) => {
                for id in b.iter() {
                    a.push(
                        id.and_then(|i| sb.get_str_within(i, lb))
                            .map(str::to_string),
                    );
                }
            }
            _ => {
                return Err(Error::TypeError(
                    "internal: direct chunk column kind mismatch".into(),
                ))
            }
        }
    }
    Ok(())
}

/// Gather `cols` by `perm` into fresh columns.
fn gather_result_columns(
    cols: &[ResultColumn],
    perm: &[u32],
    _types: &[SqlType],
) -> Result<Vec<ResultColumn>> {
    // Built source-kind-first (instead of into `empty_for_type`
    // placeholders) so dictionary-encoded symbol columns stay
    // id-carrying through an ORDER BY gather instead of being
    // materialised to text here.
    let mut out: Vec<ResultColumn> = Vec::with_capacity(cols.len());
    for src in cols {
        out.push(match src {
            ResultColumn::Bool(b) => ResultColumn::Bool(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Long(b) => ResultColumn::Long(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Short(b) => ResultColumn::Short(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Int(b) => ResultColumn::Int(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Real(b) => ResultColumn::Real(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Float(b) => ResultColumn::Float(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Timestamp(b) => ResultColumn::Timestamp(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Text(b) => ResultColumn::Text(
                perm.iter()
                    .map(|&p| b.get(p as usize).cloned().flatten())
                    .collect(),
            ),
            ResultColumn::Numeric(b) => ResultColumn::Numeric(
                perm.iter()
                    .map(|&p| b.get(p as usize).cloned().flatten())
                    .collect(),
            ),
            ResultColumn::Symbol { ids, symbols, len } => ResultColumn::Symbol {
                ids: perm
                    .iter()
                    .map(|&p| ids.get(p as usize).copied().flatten())
                    .collect(),
                symbols: Arc::clone(symbols),
                len: *len,
            },
        });
    }
    Ok(out)
}

/// Copy rows `[start, start+n)` of `rs` into a standalone `ResultSet`.
/// The pending batch is index-addressed (never drained from the front):
/// `Vec::drain(..n)` would shift the whole remaining batch on every
/// emitted chunk and dominated large scans.
fn clone_result_slice(rs: &ResultSet, start: usize, n: usize) -> ResultSet {
    use crate::ResultColumn as RC;
    let end = start.saturating_add(n).min(rs.row_count());
    let columns = rs
        .columns
        .iter()
        .map(|col| match col {
            RC::Bool(v) => RC::Bool(v[start..end].to_vec()),
            RC::Short(v) => RC::Short(v[start..end].to_vec()),
            RC::Int(v) => RC::Int(v[start..end].to_vec()),
            RC::Long(v) => RC::Long(v[start..end].to_vec()),
            RC::Real(v) => RC::Real(v[start..end].to_vec()),
            RC::Float(v) => RC::Float(v[start..end].to_vec()),
            RC::Timestamp(v) => RC::Timestamp(v[start..end].to_vec()),
            RC::Numeric(v) => RC::Numeric(v[start..end].to_vec()),
            RC::Text(v) => RC::Text(v[start..end].to_vec()),
            RC::Symbol { ids, symbols, len } => RC::Symbol {
                ids: ids[start..end].to_vec(),
                symbols: symbols.clone(),
                len: *len,
            },
        })
        .collect();
    ResultSet {
        column_names: rs.column_names.clone(),
        columns,
        column_types: rs.column_types.clone(),
    }
}

/// Drop `offset` rows from every column and cap at `limit`.
fn slice_result_columns(cols: &mut [ResultColumn], offset: usize, limit: Option<usize>) {
    for col in cols.iter_mut() {
        match col {
            ResultColumn::Bool(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Long(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Short(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Int(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Real(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Float(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Timestamp(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Text(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Symbol { ids, .. } => {
                if offset > 0 {
                    ids.drain(0..offset.min(ids.len()));
                }
                if let Some(l) = limit {
                    ids.truncate(l);
                }
            }
            ResultColumn::Numeric(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
        }
    }
}

/// NULL-placement + DESC ordering for an already-extracted optional
/// key (rank or borrowed text), mirroring [`compare_key`].
fn cmp_ordered_opt<T: Ord>(a: Option<T>, b: Option<T>, item: &OrderItem) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let nulls_first = item.nulls_first.unwrap_or(item.desc);
    let ord = match (a, b) {
        (None, None) => return Ordering::Equal,
        (None, Some(_)) => {
            return if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            return if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(x), Some(y)) => x.cmp(&y),
    };
    if item.desc {
        ord.reverse()
    } else {
        ord
    }
}

/// Finalize direct chunks: concat (no ORDER BY) or stable-sort a row
/// permutation over the flattened keys, then apply offset/limit —
/// mirroring the Entry path's observable ordering.
fn finalize_direct_chunks(
    plan: &SelectPlan,
    chunks: Vec<DirectChunk>,
    dict: &SymSnapshot,
    cancel: Option<&CancelToken>,
) -> Result<ResultSet> {
    check_token(cancel)?;
    let types = plan.output_types();
    let total: usize = chunks.iter().map(|c| c.kept).sum();
    if plan.order_by.is_empty() {
        let mut cols: Vec<ResultColumn> = Vec::new();
        for chunk in chunks {
            append_result_columns(&mut cols, chunk.cols)?;
        }
        if cols.is_empty() {
            cols = types
                .iter()
                .map(|t| ResultColumn::empty_for_type(*t))
                .collect();
        }
        if plan.offset > 0 || plan.limit.is_some() {
            slice_result_columns(&mut cols, plan.offset, plan.limit);
        }
        return Ok(ResultSet {
            column_names: plan.output_names(),
            columns: cols,
            column_types: plan.output_types(),
        });
    }
    let nk = plan.order_by.len();
    let mut flat_keys: Vec<DirectKey> = Vec::with_capacity(total * nk);
    let mut all_cols: Vec<ResultColumn> = Vec::new();
    for chunk in chunks {
        flat_keys.extend(chunk.keys);
        append_result_columns(&mut all_cols, chunk.cols)?;
    }
    if all_cols.is_empty() {
        all_cols = types
            .iter()
            .map(|t| ResultColumn::empty_for_type(*t))
            .collect();
    }
    // Classify ORDER BY columns: a column whose cells are all raw
    // symbol ids compares by lexicographic rank (built once over the
    // distinct ids present) instead of by owned strings. A mixed
    // column (defensive; one expression yields one vector kind per
    // query) is materialised back to text values once, here.
    let mut col_sym: Vec<bool> = vec![false; nk];
    let mut sym_ranks: Vec<Option<SymRank>> = (0..nk).map(|_| None).collect();
    if total > 0 {
        for k in 0..nk {
            let (mut has_sym, mut has_val) = (false, false);
            for row in 0..total {
                match flat_keys[row * nk + k] {
                    DirectKey::Sym(_) => has_sym = true,
                    DirectKey::Val(_) => has_val = true,
                }
                if has_sym && has_val {
                    break;
                }
            }
            if has_sym && has_val {
                for row in 0..total {
                    let cell = &mut flat_keys[row * nk + k];
                    let old = std::mem::replace(cell, DirectKey::Val(Value::Null));
                    if let DirectKey::Sym(id) = old {
                        *cell = DirectKey::Val(match id.and_then(|i| dict.get_str(i)) {
                            Some(s) => Value::Text(s.to_string()),
                            None => Value::Null,
                        });
                    }
                }
            } else if has_sym {
                col_sym[k] = true;
                if total >= 4096 {
                    sym_ranks[k] = Some(SymRank::build(dict, &flat_keys, nk, k, total));
                }
            }
        }
    }
    let cmp_rows = |a: usize, b: usize| -> std::cmp::Ordering {
        for (idx, item) in plan.order_by.iter().enumerate() {
            let ord = if let Some(rank) = &sym_ranks[idx] {
                let ra = match &flat_keys[a * nk + idx] {
                    DirectKey::Sym(Some(id)) => rank.rank_of(*id),
                    _ => None,
                };
                let rb = match &flat_keys[b * nk + idx] {
                    DirectKey::Sym(Some(id)) => rank.rank_of(*id),
                    _ => None,
                };
                cmp_ordered_opt(ra, rb, item)
            } else if col_sym[idx] {
                // Small result: compare borrowed texts directly (the
                // rank build would dominate). Out-of-snapshot ids
                // resolve as NULL, as the old text materialisation did.
                let ta = match &flat_keys[a * nk + idx] {
                    DirectKey::Sym(Some(id)) => dict.get_str(*id),
                    _ => None,
                };
                let tb = match &flat_keys[b * nk + idx] {
                    DirectKey::Sym(Some(id)) => dict.get_str(*id),
                    _ => None,
                };
                cmp_ordered_opt(ta, tb, item)
            } else {
                match (&flat_keys[a * nk + idx], &flat_keys[b * nk + idx]) {
                    (DirectKey::Val(va), DirectKey::Val(vb)) => compare_key(va, vb, item, dict),
                    _ => std::cmp::Ordering::Equal,
                }
            };
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    };
    let mut perm: Vec<u32> = (0..total as u32).collect();
    let already = if let Some(token) = cancel {
        let mut already = true;
        for (wi, w) in perm.windows(2).enumerate() {
            if wi & (CHUNK_ROWS - 1) == 0 {
                token.check()?;
            }
            if cmp_rows(w[0] as usize, w[1] as usize) == std::cmp::Ordering::Greater {
                already = false;
                break;
            }
        }
        already
    } else {
        perm.windows(2)
            .all(|w| cmp_rows(w[0] as usize, w[1] as usize) != std::cmp::Ordering::Greater)
    };
    if already {
        // Identity permutation (the common clustered/window case):
        // slice the concatenated columns directly instead of
        // gathering every value through the permutation.
        let mut cols = all_cols;
        if plan.offset > 0 || plan.limit.is_some() {
            slice_result_columns(&mut cols, plan.offset, plan.limit);
        }
        return Ok(ResultSet {
            column_names: plan.output_names(),
            columns: cols,
            column_types: plan.output_types(),
        });
    }
    merge_sort_cancellable(&mut perm, |&a, &b| cmp_rows(a as usize, b as usize), cancel)?;
    if plan.offset > 0 {
        let drop_n = plan.offset.min(perm.len());
        perm.drain(0..drop_n);
    }
    if let Some(l) = plan.limit {
        perm.truncate(l);
    }
    let cols = gather_result_columns(&all_cols, &perm, &types)?;
    Ok(ResultSet {
        column_names: plan.output_names(),
        columns: cols,
        column_types: plan.output_types(),
    })
}

fn run_agg_chunk(plan: &SelectPlan, chunk: &ChunkView<'_>) -> Result<AggChunk> {
    let dict = chunk.dict;
    let mask = where_mask(plan.where_expr.as_ref(), chunk)?;

    let mut group_vectors = Vec::with_capacity(plan.group_by.len());
    for expr in &plan.group_by {
        group_vectors.push(eval_expr(expr, chunk)?);
    }
    let mut arg_vectors: Vec<Option<super::expr::Vector<'_>>> =
        Vec::with_capacity(plan.aggregates.len());
    for def in &plan.aggregates {
        match &def.arg {
            Some(arg) => arg_vectors.push(Some(eval_expr(arg, chunk)?)),
            None => arg_vectors.push(None),
        }
    }

    // Single-symbol-column fast path: group on raw dictionary indexes.
    let sym_slice: Option<&[u32]> = if plan.group_by.len() == 1
        && matches!(
            &plan.group_by[0],
            Expr::Column {
                ty: SqlType::Symbol,
                ..
            }
        ) {
        group_vectors[0].as_symbol_slice()
    } else {
        None
    };

    let mut result = AggChunk::default();

    // A GROUP BY-less aggregate always has its single group, even for an
    // empty chunk.
    if plan.group_by.is_empty() {
        ensure_group(plan, GroupKey::Empty, Vec::new(), &mut result);
    }

    for (i, &keep) in mask.iter().enumerate() {
        if !keep {
            continue;
        }
        let (key, key_values) = if let Some(symbols) = sym_slice {
            let idx = symbols.get(i).copied().unwrap_or(SYMBOL_NULL);
            let value = group_vectors[0].get_value(i, dict);
            (GroupKey::Sym(idx), vec![value])
        } else if plan.group_by.is_empty() {
            (GroupKey::Empty, Vec::new())
        } else {
            let values: Vec<Value> = group_vectors.iter().map(|v| v.get_value(i, dict)).collect();
            let key = GroupKey::Vals(values.iter().map(KeyVal::of).collect());
            (key, values)
        };
        let group = ensure_group(plan, key, key_values, &mut result);
        for (def, (state, arg_vector)) in plan
            .aggregates
            .iter()
            .zip(group.states.iter_mut().zip(arg_vectors.iter()))
        {
            let arg_value;
            let arg_ref = match arg_vector {
                Some(vector) => {
                    arg_value = vector.get_value(i, dict);
                    Some(&arg_value)
                }
                None => None,
            };
            update_agg(state, def, arg_ref, dict)?;
        }
    }
    Ok(result)
}

// ---------------------------------------------------------------------------
// SELECT execution
// ---------------------------------------------------------------------------

/// Execute a planned `SELECT` and fill `stats`.
/// Whether the attribute selections for *every* scanned source
/// enforce *every* WHERE conjunct exactly (the per-conjunct mask
/// from [`attr_selection`]). When true the executor may run the
/// scan with `where_expr = None`: selected rows are precisely the
/// rows the filter would keep, so re-evaluating the predicate per
/// row (tri-state mask / fused-predicate dispatch in every kernel)
/// is redundant work. Conservative guards: no drop when a top-k
/// trim is in play (the trimmed selection is a candidate superset
/// by design, and the generic filter + sort/limit tail is the
/// proved-correct combination there), and no drop unless the mask
/// vector aligns with the conjunct list for every source.
fn all_conjuncts_enforced(
    plan: &SelectPlan,
    conjuncts: &[Expr],
    masks: &[Vec<bool>],
    topk_matched: bool,
) -> bool {
    !topk_matched
        && plan.where_expr.is_some()
        && !conjuncts.is_empty()
        && masks
            .iter()
            .all(|m| m.len() == conjuncts.len() && m.iter().all(|&b| b))
}

pub fn execute_select<'a>(
    engine: &crate::Engine,
    plan: &'a SelectPlan,
    dict: &'a Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    if plan.source.is_some() {
        return execute_select_complex(engine, plan, dict, now_ns, stats);
    }

    // ---- gather sources -----------------------------------------------------
    // Each arm builds its own `PartitionSource` list borrowing data that
    // outlives the arm (the partition objects or the in-memory guard),
    // then hands off to `run_select`.
    match &plan.table {
        None => {
            stats.partitions_total = 0;
            stats.partitions_scanned = 0;
            stats.rows_scanned = 1;
            let sources = vec![PartitionSource::Empty { row_count: 1 }];
            run_select(plan, &sources, None, dict, now_ns, stats)
        }
        Some(table) => {
            let handle = engine.lookup_table(table)?;
            let all_dates = handle.list_dates()?;
            stats.partitions_total = all_dates.len();
            let pruning = prune_partitions(plan, handle.designated_ts_index(), dict_ref, now_ns);
            if pruning.unknown_symbol {
                stats.partitions_scanned = 0;
                stats.rows_scanned = 0;
                stats.columns_opened = plan
                    .referenced_columns
                    .iter()
                    .filter_map(|&idx| plan.schema.get(idx))
                    .map(|c| c.name.clone())
                    .collect();
                return finish_with_no_sources(plan, dict_ref, now_ns);
            }
            let scanned_dates: Vec<Date> = all_dates
                .iter()
                .copied()
                .filter(|date| date_in_pruning(*date, &pruning))
                .collect();
            stats.partitions_scanned = scanned_dates.len();

            if handle.is_in_memory() {
                let guard = handle.mem_guard().ok_or_else(|| {
                    Error::TypeError("internal: missing in-memory table guard".into())
                })?;
                let mut sources: Vec<PartitionSource<'_>> = Vec::new();
                let mut src_dates: Vec<Date> = Vec::new();
                for date in &scanned_dates {
                    if let Some(columns) = guard.get(date) {
                        let row_count = columns.first().map_or(0, super::catalog::MemColumn::len);
                        sources.push(PartitionSource::Mem { columns, row_count });
                        src_dates.push(*date);
                    }
                }
                let conjuncts = where_conjuncts(plan);
                let (mut sels, sel_masks): (Vec<SourceSelection>, Vec<Vec<bool>>) = sources
                    .iter()
                    .zip(src_dates.iter())
                    .map(|(source, date)| {
                        attr_selection(
                            &handle,
                            *date,
                            &plan.schema,
                            source,
                            handle.designated_ts_index(),
                            &pruning,
                            &conjuncts,
                            dict_ref,
                            now_ns,
                            engine.use_attributes(),
                        )
                    })
                    .unzip();
                let topk = if engine.use_attributes() {
                    topk_shape(plan, handle.designated_ts_index())
                } else {
                    None
                };
                if engine.use_attributes() {
                    if let Some((desc, k)) = topk {
                        let designated = handle.designated_ts_index();
                        for (sel, (source, date)) in
                            sels.iter_mut().zip(sources.iter().zip(src_dates.iter()))
                        {
                            let taken = std::mem::replace(sel, SourceSelection::Range(0..0));
                            *sel = match designated {
                                Some(ti) if topk_trim_ok(&taken, plan, ti) => trim_selection_topk(
                                    &handle,
                                    *date,
                                    &plan.schema,
                                    source,
                                    taken,
                                    designated,
                                    desc,
                                    k,
                                ),
                                _ => taken,
                            };
                        }
                    }
                }
                stats.rows_scanned = sels.iter().map(|s| s.len() as u64).sum();
                for (source, sel) in sources.iter().zip(sels.iter()) {
                    attr_stats_add(stats, source.row_count(), sel);
                }
                stats.columns_opened = plan
                    .referenced_columns
                    .iter()
                    .filter_map(|&idx| plan.schema.get(idx))
                    .map(|c| c.name.clone())
                    .collect();
                // Selections enforce the whole WHERE clause for
                // every source: run filter-free (see
                // `all_conjuncts_enforced`).
                let owned_plan: Option<SelectPlan>;
                let eff_plan: &SelectPlan =
                    if all_conjuncts_enforced(plan, &conjuncts, &sel_masks, topk.is_some()) {
                        let mut p = plan.clone();
                        p.where_expr = None;
                        owned_plan = Some(p);
                        owned_plan.as_ref().unwrap()
                    } else {
                        plan
                    };
                run_select(eff_plan, &sources, Some(&sels), dict, now_ns, stats)
            } else {
                let conjuncts = where_conjuncts(plan);
                // Snapshot acquisition is GROUPED under one
                // publish-read hold (atomic visibility, §3.6): a
                // statement publishing mid-query cannot straddle the
                // partitions. Attribute selection then runs in one
                // parallel pass over the acquired snapshots: the two
                // sequential loops made every all-partition query
                // (e.g. a cold-symbol aggregate over 20 daily
                // partitions) pay ~170us of serial open/selection
                // latency per partition before the scan even started.
                // Order is preserved (indexed collect); selections
                // overlap freely.
                let mut snapshots: Vec<Arc<crate::Partition>> =
                    Vec::with_capacity(scanned_dates.len());
                let mut snap_rows: Vec<usize> = Vec::with_capacity(scanned_dates.len());
                for snap in handle.disk_snapshots_grouped(&scanned_dates) {
                    let snap = snap?;
                    snap_rows.push(snap.row_count);
                    snapshots.push(snap.partition);
                }
                let mut sources: Vec<PartitionSource<'_>> = Vec::new();
                for (partition, &rc) in snapshots.iter().zip(snap_rows.iter()) {
                    sources.push(PartitionSource::Disk {
                        partition: partition.as_ref(),
                        row_count: rc,
                        deleted: partition.deleted_state().cloned(),
                    });
                }
                let (mut sels, mut sel_masks): (Vec<SourceSelection>, Vec<Vec<bool>>) = sources
                    .par_iter()
                    .zip(scanned_dates.par_iter())
                    .map(|(source, date)| {
                        attr_selection(
                            &handle,
                            *date,
                            &plan.schema,
                            source,
                            handle.designated_ts_index(),
                            &pruning,
                            &conjuncts,
                            dict_ref,
                            now_ns,
                            engine.use_attributes(),
                        )
                    })
                    .unzip();
                let topk = if engine.use_attributes() {
                    topk_shape(plan, handle.designated_ts_index())
                } else {
                    None
                };
                if engine.use_attributes() {
                    if let Some((desc, k)) = topk {
                        let designated = handle.designated_ts_index();
                        for (sel, (source, date)) in sels
                            .iter_mut()
                            .zip(sources.iter().zip(scanned_dates.iter()))
                        {
                            let taken = std::mem::replace(sel, SourceSelection::Range(0..0));
                            *sel = match designated {
                                Some(ti) if topk_trim_ok(&taken, plan, ti) => trim_selection_topk(
                                    &handle,
                                    *date,
                                    &plan.schema,
                                    source,
                                    taken,
                                    designated,
                                    desc,
                                    k,
                                ),
                                _ => taken,
                            };
                        }
                    }
                }
                // Tombstones inside a selection decline it (§10.2):
                // widen to the full partition range and clear the
                // enforced mask so `all_conjuncts_enforced` cannot
                // strip the WHERE clause — the generic masked path
                // (mask ANDs `!deleted`) then decides every row.
                // Selections missing every tombstone keep full speed.
                for ((sel, mask), source) in sels
                    .iter_mut()
                    .zip(sel_masks.iter_mut())
                    .zip(sources.iter())
                {
                    if selection_intersects_deleted(source, sel) {
                        *sel = SourceSelection::Range(0..source.row_count());
                        for m in mask.iter_mut() {
                            *m = false;
                        }
                    }
                }
                stats.rows_scanned = sels.iter().map(|s| s.len() as u64).sum();
                for (source, sel) in sources.iter().zip(sels.iter()) {
                    attr_stats_add(stats, source.row_count(), sel);
                }
                // Selections enforce the whole WHERE clause for
                // every source: run filter-free (see
                // `all_conjuncts_enforced`).
                let owned_plan: Option<SelectPlan>;
                let eff_plan: &SelectPlan =
                    if all_conjuncts_enforced(plan, &conjuncts, &sel_masks, topk.is_some()) {
                        let mut p = plan.clone();
                        p.where_expr = None;
                        owned_plan = Some(p);
                        owned_plan.as_ref().unwrap()
                    } else {
                        plan
                    };
                let result = run_select(eff_plan, &sources, Some(&sels), dict, now_ns, stats);
                // Column pruning evidence: exactly the files the scan
                // opened, deduped in first-open order.
                let mut opened: Vec<String> = Vec::new();
                for partition in &snapshots {
                    for name in partition.opened_columns() {
                        if !opened.contains(&name) {
                            opened.push(name);
                        }
                    }
                }
                stats.columns_opened = opened;
                result
            }
        }
    }
}

/// One chunk task's output (row mode, generic aggregates, typed aggregates).
enum TaskOutput {
    Rows(Vec<Entry>),
    Direct(DirectChunk),
    Agg(AggChunk),
    Typed(TypedChunk),
}

/// Run chunk tasks over prepared partition sources and finalize the
/// result set (row mode, or aggregate merge + grouping finalization).
fn run_select<'a>(
    plan: &'a SelectPlan,
    sources: &[PartitionSource<'a>],
    sels: Option<&[SourceSelection]>,
    dict: &'a Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();

    // ---- chunk tasks ---------------------------------------------------------
    enum TaskKind<'b> {
        Range(std::ops::Range<usize>),
        Positions(&'b [u32]),
    }
    struct Task<'b> {
        source: usize,
        kind: TaskKind<'b>,
    }
    let mut tasks: Vec<Task<'_>> = Vec::new();
    for (source_idx, source) in sources.iter().enumerate() {
        stats.check_cancel()?;
        let rows = source.row_count();
        let effective: usize;
        match sels.and_then(|s| s.get(source_idx)) {
            Some(SourceSelection::Positions(positions)) => {
                effective = positions.len();
                for chunk_pos in positions.chunks(CHUNK_ROWS) {
                    tasks.push(Task {
                        source: source_idx,
                        kind: TaskKind::Positions(chunk_pos),
                    });
                }
            }
            Some(SourceSelection::Range(range)) => {
                effective = range.len();
                let mut start = range.start;
                while start < range.end {
                    let end = (start + CHUNK_ROWS).min(range.end);
                    tasks.push(Task {
                        source: source_idx,
                        kind: TaskKind::Range(start..end),
                    });
                    start = end;
                }
            }
            Some(SourceSelection::Ranges(ranges)) => {
                effective = ranges.iter().map(|r| r.len()).sum();
                for range in ranges {
                    let mut start = range.start;
                    while start < range.end {
                        let end = (start + CHUNK_ROWS).min(range.end);
                        tasks.push(Task {
                            source: source_idx,
                            kind: TaskKind::Range(start..end),
                        });
                        start = end;
                    }
                }
            }
            None => {
                effective = rows;
                let mut start = 0;
                while start < rows {
                    let end = (start + CHUNK_ROWS).min(rows);
                    tasks.push(Task {
                        source: source_idx,
                        kind: TaskKind::Range(start..end),
                    });
                    start = end;
                }
            }
        }
        if effective == 0 && plan.is_aggregate && plan.group_by.is_empty() {
            // Ensure the single aggregate group exists even when a
            // scanned partition is empty (handled again post-merge).
            tasks.push(Task {
                source: source_idx,
                kind: TaskKind::Range(0..0),
            });
        }
    }

    let mode = if plan.is_aggregate {
        agg_mode(plan)
    } else {
        AggMode::Generic
    };
    // Direct column-wise row output (Phase 7c Q11) for plain row
    // queries; DISTINCT keeps the Entry path (dedup needs rows).
    let direct_rows = !plan.is_aggregate && !plan.distinct;

    let cancel_token = stats.cancel_token.clone();
    let run_task = |task: &Task<'_>| -> Result<TaskOutput> {
        // Per-chunk gate: tasks not yet started bail out immediately
        // on cancel; a running task finishes at most its current
        // CHUNK_ROWS chunk.
        check_token(cancel_token.as_deref())?;
        let source = &sources[task.source];
        match &task.kind {
            TaskKind::Range(range) => {
                let chunk = make_chunk(plan, source, range.clone(), dict_ref, now_ns)?;
                if plan.is_aggregate {
                    Ok(match mode {
                        AggMode::Typed => TaskOutput::Typed(run_agg_chunk_typed(plan, &chunk)?),
                        AggMode::Generic => TaskOutput::Agg(run_agg_chunk(plan, &chunk)?),
                    })
                } else if direct_rows {
                    Ok(TaskOutput::Direct(run_row_chunk_direct(plan, &chunk)?))
                } else {
                    Ok(TaskOutput::Rows(run_row_chunk(plan, &chunk)?))
                }
            }
            TaskKind::Positions(positions) => {
                // Defense in depth (§10.2): index position lists are
                // supersets under a bitmap — never gather a
                // tombstoned row, whatever selection produced them.
                let live_positions: Vec<u32>;
                let positions: &[u32] = match source.deleted_state() {
                    Some(state) => {
                        live_positions = positions
                            .iter()
                            .copied()
                            .filter(|&p| !state.is_deleted(p as usize))
                            .collect();
                        &live_positions
                    }
                    None => positions,
                };
                let mut gathered: Vec<Option<GatheredCol>> =
                    (0..plan.schema.len()).map(|_| None).collect();
                for &idx in &plan.referenced_columns {
                    let slice = source.column_slice(&plan.schema, idx)?;
                    gathered[idx] = Some(gather_probe_slice(&slice, positions));
                }
                let mut slices: Vec<Option<ChunkCol<'_>>> =
                    (0..plan.schema.len()).map(|_| None).collect();
                for (idx, g) in gathered.iter().enumerate() {
                    if let Some(g) = g {
                        slices[idx] = Some(g.chunk_col());
                    }
                }
                let chunk = ChunkView {
                    slices,
                    len: positions.len(),
                    deleted: None,
                    base_row: 0,
                    dict: dict_ref,
                    now_ns,
                };
                if plan.is_aggregate {
                    Ok(match mode {
                        AggMode::Typed => TaskOutput::Typed(run_agg_chunk_typed(plan, &chunk)?),
                        AggMode::Generic => TaskOutput::Agg(run_agg_chunk(plan, &chunk)?),
                    })
                } else if direct_rows {
                    Ok(TaskOutput::Direct(run_row_chunk_direct(plan, &chunk)?))
                } else {
                    Ok(TaskOutput::Rows(run_row_chunk(plan, &chunk)?))
                }
            }
        }
    };

    let outputs: Vec<TaskOutput> = tasks
        .par_iter()
        .map(run_task)
        .collect::<Result<Vec<TaskOutput>>>()?;

    // Disk column-pruning evidence (first-open order across partitions).
    if plan.table.is_some() {
        let mut opened: Vec<String> = Vec::new();
        for source in sources {
            for name in source.opened_columns() {
                if !opened.contains(&name) {
                    opened.push(name);
                }
            }
        }
        if !opened.is_empty() {
            stats.columns_opened = opened;
        }
    }

    finalize_task_outputs(plan, outputs, mode, dict_ref, now_ns, stats.cancel_token())
}

fn finalize_task_outputs(
    plan: &SelectPlan,
    outputs: Vec<TaskOutput>,
    mode: AggMode,
    dict_ref: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<ResultSet> {
    check_token(cancel)?;
    // ---- finalize -------------------------------------------------------------
    if plan.is_aggregate {
        // Merge per-chunk partials into (key_values, agg_values) groups
        // in first-seen order; HAVING/projection/ORDER BY finalization
        // below is shared by both paths.
        let mut merged: Vec<(Vec<Value>, Vec<Value>)> = Vec::new();
        match mode {
            AggMode::Typed => {
                let mut tgroups: Vec<TypedGroup> = Vec::new();
                let mut index: FxHashMap<GroupKey, usize> = fx_map_with_capacity(1024);
                for output in outputs {
                    check_token(cancel)?;
                    let chunk_result = match output {
                        TaskOutput::Typed(chunk_result) => chunk_result,
                        _ => {
                            return Err(Error::TypeError(
                                "internal: non-typed task in a typed aggregate query".into(),
                            ))
                        }
                    };
                    for tg in chunk_result.groups {
                        match index.get(&tg.rep) {
                            None => {
                                index.insert(tg.rep.clone(), tgroups.len());
                                tgroups.push(tg);
                            }
                            Some(&gi) => {
                                let dst = tgroups.get_mut(gi).ok_or_else(|| {
                                    internal_err("merged typed group index out of range")
                                })?;
                                for (def, (dacc, sacc)) in
                                    plan.aggregates.iter().zip(dst.accs.iter_mut().zip(tg.accs))
                                {
                                    merge_acc(dacc, sacc, def, dict_ref)?;
                                }
                            }
                        }
                    }
                }
                for tg in tgroups {
                    let agg_values = tg
                        .accs
                        .iter()
                        .zip(plan.aggregates.iter())
                        .map(|(a, d)| finalize_acc(a, d))
                        .collect::<Result<Vec<Value>>>()?;
                    merged.push((tg.key_values, agg_values));
                }
            }
            AggMode::Generic => {
                let mut order: Vec<GroupKey> = Vec::new();
                let mut groups: HashMap<GroupKey, AggGroup> = HashMap::new();
                for output in outputs {
                    check_token(cancel)?;
                    let mut chunk_result = match output {
                        TaskOutput::Agg(chunk_result) => chunk_result,
                        _ => {
                            return Err(Error::TypeError(
                                "internal: non-generic task in a generic aggregate query".into(),
                            ))
                        }
                    };
                    for key in std::mem::take(&mut chunk_result.order) {
                        match groups.get_mut(&key) {
                            None => {
                                if let Some(group) = chunk_result.groups.remove(&key) {
                                    order.push(key.clone());
                                    groups.insert(key, group);
                                }
                            }
                            Some(existing) => {
                                if let Some(incoming) = chunk_result.groups.remove(&key) {
                                    for (dst, src) in
                                        existing.states.iter_mut().zip(incoming.states)
                                    {
                                        merge_agg(dst, src, dict_ref)?;
                                    }
                                }
                            }
                        }
                    }
                }
                if plan.group_by.is_empty() && groups.is_empty() {
                    order.push(GroupKey::Empty);
                    groups.insert(
                        GroupKey::Empty,
                        AggGroup {
                            key_values: Vec::new(),
                            states: plan.aggregates.iter().map(fresh_agg_state).collect(),
                        },
                    );
                }
                for key in &order {
                    let group = groups
                        .get(key)
                        .ok_or_else(|| internal_err("merged group missing"))?;
                    let agg_values: Vec<Value> = group
                        .states
                        .iter()
                        .zip(plan.aggregates.iter())
                        .map(|(s, d)| finalize_agg(s, d, dict_ref))
                        .collect::<Result<Vec<Value>>>()?;
                    merged.push((group.key_values.clone(), agg_values));
                }
            }
        }
        if plan.group_by.is_empty() && merged.is_empty() {
            // No source produced a task (no partitions at all): the
            // single aggregate group still exists.
            let agg_values: Vec<Value> = plan
                .aggregates
                .iter()
                .map(|d| finalize_acc(&fresh_acc(d), d))
                .collect::<Result<Vec<Value>>>()?;
            merged.push((Vec::new(), agg_values));
        }

        let mut entries: Vec<Entry> = Vec::with_capacity(merged.len());
        for (gi, (key_values, agg_values)) in merged.iter().enumerate() {
            if gi & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            if let Some(having) = &plan.having {
                let verdict = eval_group_expr(
                    having,
                    &plan.group_by,
                    key_values,
                    agg_values,
                    dict_ref,
                    now_ns,
                )?;
                if !matches!(verdict, Value::Bool(true)) {
                    continue;
                }
            }
            let mut values = Vec::with_capacity(plan.projection.len());
            for item in &plan.projection {
                values.push(eval_group_expr(
                    &item.expr,
                    &plan.group_by,
                    key_values,
                    agg_values,
                    dict_ref,
                    now_ns,
                )?);
            }
            let mut keys = Vec::with_capacity(plan.order_by.len());
            for item in &plan.order_by {
                keys.push(eval_group_expr(
                    &item.expr,
                    &plan.group_by,
                    key_values,
                    agg_values,
                    dict_ref,
                    now_ns,
                )?);
            }
            entries.push(Entry { values, keys });
        }
        if plan.distinct {
            // DISTINCT over grouped output: dedupe projected rows.
            let deduped = apply_distinct(entries);
            let mut entries = deduped;
            sort_entries(&mut entries, &plan.order_by, dict_ref, cancel)?;
            let entries = apply_offset_limit(entries, plan.offset, plan.limit);
            return entries_to_result_set(plan, entries);
        }
        sort_entries(&mut entries, &plan.order_by, dict_ref, cancel)?;
        let entries = apply_offset_limit(entries, plan.offset, plan.limit);
        entries_to_result_set(plan, entries)
    } else {
        // Direct column-wise chunks (produced when the plan is a
        // plain row query) finalize without per-row Entry values.
        if outputs.iter().all(|o| matches!(o, TaskOutput::Direct(_))) {
            let mut chunks: Vec<DirectChunk> = Vec::with_capacity(outputs.len());
            for output in outputs {
                match output {
                    TaskOutput::Direct(chunk) => chunks.push(chunk),
                    _ => unreachable!(),
                }
            }
            return finalize_direct_chunks(plan, chunks, dict_ref, cancel);
        }
        let total_rows: usize = outputs
            .iter()
            .map(|o| match o {
                TaskOutput::Rows(rows) => rows.len(),
                _ => 0,
            })
            .sum();
        let mut entries: Vec<Entry> = Vec::with_capacity(total_rows);
        for output in outputs {
            let mut rows = match output {
                TaskOutput::Rows(rows) => rows,
                _ => {
                    return Err(Error::TypeError(
                        "internal: aggregate task produced in a row query".into(),
                    ))
                }
            };
            entries.append(&mut rows);
        }
        if plan.distinct {
            entries = apply_distinct(entries);
        }
        sort_entries(&mut entries, &plan.order_by, dict_ref, cancel)?;
        let entries = apply_offset_limit(entries, plan.offset, plan.limit);
        entries_to_result_set(plan, entries)
    }
}

/// Empty-scan result: row queries yield no rows; a GROUP BY-less
/// aggregate still yields its single group row.
fn finish_with_no_sources(plan: &SelectPlan, dict: &SymSnapshot, now_ns: i64) -> Result<ResultSet> {
    if !plan.is_aggregate || !plan.group_by.is_empty() {
        return entries_to_result_set(plan, Vec::new());
    }
    let states: Vec<AggState> = plan.aggregates.iter().map(fresh_agg_state).collect();
    let agg_values: Vec<Value> = states
        .iter()
        .zip(plan.aggregates.iter())
        .map(|(s, d)| finalize_agg(s, d, dict))
        .collect::<Result<Vec<Value>>>()?;
    if let Some(having) = &plan.having {
        let verdict = eval_group_expr(having, &plan.group_by, &[], &agg_values, dict, now_ns)?;
        if !matches!(verdict, Value::Bool(true)) {
            return entries_to_result_set(plan, Vec::new());
        }
    }
    let mut values = Vec::with_capacity(plan.projection.len());
    for item in &plan.projection {
        values.push(eval_group_expr(
            &item.expr,
            &plan.group_by,
            &[],
            &agg_values,
            dict,
            now_ns,
        )?);
    }
    let mut keys = Vec::with_capacity(plan.order_by.len());
    for item in &plan.order_by {
        keys.push(eval_group_expr(
            &item.expr,
            &plan.group_by,
            &[],
            &agg_values,
            dict,
            now_ns,
        )?);
    }
    let entries = apply_offset_limit(vec![Entry { values, keys }], plan.offset, plan.limit);
    entries_to_result_set(plan, entries)
}

// ---------------------------------------------------------------------------
// Phase 2b: full query dispatch (UNION), subquery rewriting, and the
// materialised-relation executor for joins / derived tables / CTEs.
// ---------------------------------------------------------------------------

/// Execute a planned query (single `SELECT` or `UNION [ALL]`). Scalar
/// and `IN`/`EXISTS` subqueries (already verified uncorrelated by the
/// planner) are executed once here and rewritten to literals before
/// any chunk evaluation, so the hot paths never see them.
pub fn execute_query(
    engine: &crate::Engine,
    plan: &QueryPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    stats.check_cancel()?;
    match plan {
        QueryPlan::Select(sel) => {
            let rewritten = rewrite_select_plan(engine, sel, dict, now_ns, stats)?;
            if rewritten.sample_by.is_some() {
                return execute_sample_by(engine, &rewritten, dict, now_ns, stats);
            }
            if rewritten.latest_on.is_some() {
                return execute_latest_on(engine, &rewritten, dict, now_ns, stats);
            }
            if !rewritten.windows.is_empty() {
                return execute_with_windows(engine, &rewritten, dict, now_ns, stats);
            }
            execute_select(engine, &rewritten, dict, now_ns, stats)
        }
        QueryPlan::Union(union) => execute_union(engine, union, dict, now_ns, stats),
    }
}

/// Top-level `WHERE` conjuncts of a plan.
fn where_conjuncts(plan: &SelectPlan) -> Vec<Expr> {
    match &plan.where_expr {
        Some(w) => {
            let mut v: Vec<&Expr> = Vec::new();
            collect_conjuncts(w, &mut v);
            v.into_iter().cloned().collect()
        }
        None => Vec::new(),
    }
}

/// Run a (possibly transformed) plan over a materialised relation.
/// Whether a [`RelCol`] kind converts 1:1 to a result column of
/// declared type `ty` (mirrors the kind checks in
/// [`vector_to_result_column`]).
fn relcol_matches_ty(col: &RelCol, ty: SqlType) -> bool {
    matches!(
        (col, ty),
        (RelCol::Bool(_), SqlType::Bool)
            | (
                RelCol::Long(_),
                SqlType::Long | SqlType::Short | SqlType::Int
            )
            | (RelCol::Float(_), SqlType::Float | SqlType::Real)
            | (RelCol::Timestamp(_), SqlType::Timestamp)
            | (
                RelCol::Symbol(_),
                SqlType::Symbol | SqlType::Text | SqlType::Null
            )
            | (
                RelCol::Text(_),
                SqlType::Symbol | SqlType::Text | SqlType::Null
            )
            | (RelCol::Numeric(_), SqlType::Numeric(_))
    )
}

/// Typed [`RelCol`] -> [`ResultColumn`] conversion for
/// [`try_plain_relation_result`]; `None` on a kind mismatch.
/// `n` caps the converted prefix (the caller converts only the
/// rows the OFFSET/LIMIT slice can keep, after its keep-all and
/// already-ordered checks over the full relation have passed).
fn relcol_to_result_column(
    col: &RelCol,
    ty: SqlType,
    dict: &SymSnapshot,
    n: usize,
) -> Option<ResultColumn> {
    Some(match (col, ty) {
        (RelCol::Bool(v), SqlType::Bool) => ResultColumn::Bool(v.iter().take(n).copied().collect()),
        (RelCol::Long(v), SqlType::Long) => ResultColumn::Long(
            v.iter()
                .take(n)
                .map(|&x| if x == LONG_NULL { None } else { Some(x) })
                .collect(),
        ),
        (RelCol::Float(v), SqlType::Float) => ResultColumn::Float(
            v.iter()
                .take(n)
                .map(|&x| if x.is_nan() { None } else { Some(x) })
                .collect(),
        ),
        // Widened materialised columns convert back to the narrow
        // result types (range-checked; out-of-range declines so the
        // caller falls back to the checked generic path).
        (RelCol::Long(v), SqlType::Short) => {
            let mut out = Vec::with_capacity(n.min(v.len()));
            for &x in v.iter().take(n) {
                if x == LONG_NULL {
                    out.push(None);
                } else {
                    out.push(Some(checked_short(x).ok()?));
                }
            }
            ResultColumn::Short(out)
        }
        (RelCol::Long(v), SqlType::Int) => {
            let mut out = Vec::with_capacity(n.min(v.len()));
            for &x in v.iter().take(n) {
                if x == LONG_NULL {
                    out.push(None);
                } else {
                    out.push(Some(checked_int(x).ok()?));
                }
            }
            ResultColumn::Int(out)
        }
        (RelCol::Float(v), SqlType::Real) => ResultColumn::Real(
            v.iter()
                .take(n)
                .map(|&x| if x.is_nan() { None } else { Some(x as f32) })
                .collect(),
        ),
        (RelCol::Timestamp(v), SqlType::Timestamp) => ResultColumn::Timestamp(
            v.iter()
                .take(n)
                .map(|&x| if x == i64::MIN { None } else { Some(x) })
                .collect(),
        ),
        (RelCol::Symbol(v), SqlType::Symbol | SqlType::Text | SqlType::Null) => {
            symbol_slice_to_column(&v[..n.min(v.len())], dict)
        }
        (RelCol::Text(v), SqlType::Symbol | SqlType::Text | SqlType::Null) => {
            ResultColumn::Text(v[..n.min(v.len())].to_vec())
        }
        (RelCol::Numeric(v), SqlType::Numeric(_)) => {
            ResultColumn::Numeric(v[..n.min(v.len())].to_vec())
        }
        _ => return None,
    })
}

/// Typed [`compare_key`] over two rows of one relation column
/// (same NULL placement and DESC handling).
fn relcol_key_cmp(
    col: &RelCol,
    a: usize,
    b: usize,
    item: &OrderItem,
    dict: &SymSnapshot,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let (a_null, b_null, ord) = match col {
        RelCol::Bool(v) => {
            let va = v.get(a).copied().flatten();
            let vb = v.get(b).copied().flatten();
            (va.is_none(), vb.is_none(), va.cmp(&vb))
        }
        RelCol::Long(v) => {
            let va = v.get(a).copied().filter(|&x| x != LONG_NULL);
            let vb = v.get(b).copied().filter(|&x| x != LONG_NULL);
            (va.is_none(), vb.is_none(), va.cmp(&vb))
        }
        RelCol::Float(v) => {
            let va = v.get(a).copied().filter(|x| !x.is_nan());
            let vb = v.get(b).copied().filter(|x| !x.is_nan());
            let ord = match (va, vb) {
                (Some(x), Some(y)) => x.partial_cmp(&y).unwrap_or(Ordering::Equal),
                _ => Ordering::Equal,
            };
            (va.is_none(), vb.is_none(), ord)
        }
        RelCol::Timestamp(v) => {
            let va = v.get(a).copied().filter(|&x| x != i64::MIN);
            let vb = v.get(b).copied().filter(|&x| x != i64::MIN);
            (va.is_none(), vb.is_none(), va.cmp(&vb))
        }
        RelCol::Symbol(v) => {
            let va = v.get(a).copied().filter(|&x| x != SYMBOL_NULL);
            let vb = v.get(b).copied().filter(|&x| x != SYMBOL_NULL);
            let ord = match (va, vb) {
                (Some(x), Some(y)) if x == y => Ordering::Equal,
                (Some(x), Some(y)) => match (dict.get_str(x), dict.get_str(y)) {
                    (Some(sx), Some(sy)) => sx.cmp(sy),
                    _ => x.cmp(&y),
                },
                _ => Ordering::Equal,
            };
            (va.is_none(), vb.is_none(), ord)
        }
        RelCol::Text(v) => {
            let va = v.get(a).and_then(|o| o.as_ref());
            let vb = v.get(b).and_then(|o| o.as_ref());
            let ord = match (va, vb) {
                (Some(x), Some(y)) => x.cmp(y),
                _ => Ordering::Equal,
            };
            (va.is_none(), vb.is_none(), ord)
        }
        RelCol::Numeric(v) => {
            let va = v.get(a).and_then(|o| o.as_ref());
            let vb = v.get(b).and_then(|o| o.as_ref());
            let ord = match (va, vb) {
                (Some(x), Some(y)) => x.cmp(y),
                _ => Ordering::Equal,
            };
            (va.is_none(), vb.is_none(), ord)
        }
    };
    let nulls_first = item.nulls_first.unwrap_or(item.desc);
    match (a_null, b_null) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            if item.desc {
                ord.reverse()
            } else {
                ord
            }
        }
    }
}

/// Single-key already-ordered check over a typed `i64` slice
/// (Long / Timestamp; both sentinels are `i64::MIN`), replicating
/// [`relcol_key_cmp`] for one key: ordered iff no adjacent pair is
/// strictly greater under the item's NULL placement / DESC.
fn rel_slice_ordered_i64(
    vals: &[i64],
    item: &OrderItem,
    cancel: Option<&CancelToken>,
) -> Result<bool> {
    let nulls_first = item.nulls_first.unwrap_or(item.desc);
    for (pair, w) in vals.windows(2).enumerate() {
        if pair & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        let (a, b) = (w[0], w[1]);
        let a_null = a == i64::MIN;
        let b_null = b == i64::MIN;
        match (a_null, b_null) {
            (true, true) => {}
            (true, false) => {
                if !nulls_first {
                    return Ok(false);
                }
            }
            (false, true) => {
                if nulls_first {
                    return Ok(false);
                }
            }
            (false, false) => {
                if item.desc {
                    if b > a {
                        return Ok(false);
                    }
                } else if b < a {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

/// Float variant of [`rel_slice_ordered_i64`] (NaN = NULL);
/// non-NaN comparison matches [`relcol_key_cmp`]'s `partial_cmp`
/// (including `-0.0 == 0.0`).
fn rel_slice_ordered_f64(
    vals: &[f64],
    item: &OrderItem,
    cancel: Option<&CancelToken>,
) -> Result<bool> {
    let nulls_first = item.nulls_first.unwrap_or(item.desc);
    for (pair, w) in vals.windows(2).enumerate() {
        if pair & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        let (a, b) = (w[0], w[1]);
        let a_null = a.is_nan();
        let b_null = b.is_nan();
        match (a_null, b_null) {
            (true, true) => {}
            (true, false) => {
                if !nulls_first {
                    return Ok(false);
                }
            }
            (false, true) => {
                if nulls_first {
                    return Ok(false);
                }
            }
            (false, false) => {
                if item.desc {
                    if b > a {
                        return Ok(false);
                    }
                } else if b < a {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

/// Plain-column row-result shortcut over a materialised relation
/// (Phase 7d item 5): when the projection and ORDER BY are plain
/// columns whose kinds convert directly, the WHERE clause keeps
/// every row (pushdown already applied it in the shapes reaching
/// here — verified here, never assumed), and the rows are already
/// in ORDER BY order (one typed adjacent-pair pass, mirroring
/// [`finalize_direct_chunks`]' identity shortcut), build the
/// [`ResultSet`] straight from the relation columns. This skips
/// the per-row `Entry`/`Value` materialisation, ORDER BY key
/// vectors, and the generic sort in `finalize_task_outputs` —
/// the dominant cost of window (Q11) and ASOF-materialised
/// (Q10mat) row results. Any shape mismatch declines (`Ok(None)`)
/// and the caller runs the existing chunk pipeline unchanged.
fn try_plain_relation_result(
    plan: &SelectPlan,
    rel: &Relation,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Option<ResultSet>> {
    check_token(cancel)?;
    if plan.is_aggregate || plan.distinct || plan.having.is_some() || plan.projection.is_empty() {
        return Ok(None);
    }
    let plain_idx = |e: &Expr| match e {
        Expr::Column { idx, .. } => Some(*idx),
        _ => None,
    };
    let mut proj_idx: Vec<usize> = Vec::with_capacity(plan.projection.len());
    for item in &plan.projection {
        match plain_idx(&item.expr) {
            Some(idx) => proj_idx.push(idx),
            None => return Ok(None),
        }
    }
    let mut order_idx: Vec<usize> = Vec::with_capacity(plan.order_by.len());
    for item in &plan.order_by {
        match plain_idx(&item.expr) {
            Some(idx) => order_idx.push(idx),
            None => return Ok(None),
        }
    }
    for (item, &idx) in plan.projection.iter().zip(&proj_idx) {
        match rel.cols.get(idx) {
            Some(col) if relcol_matches_ty(col, item.expr.ty()) => {}
            _ => return Ok(None),
        }
    }
    for &idx in &order_idx {
        if rel.cols.get(idx).is_none() {
            return Ok(None);
        }
    }
    // WHERE must keep every row; a dropping row declines so the
    // generic path applies the filter with compaction.
    if plan.where_expr.is_some() {
        let mut start = 0;
        while start < rel.len {
            check_token(cancel)?;
            let end = (start + CHUNK_ROWS).min(rel.len);
            let chunk = relation_chunk(rel, start..end, dict, now_ns);
            let mask = where_mask(plan.where_expr.as_ref(), &chunk)?;
            if mask.iter().any(|&k| !k) {
                return Ok(None);
            }
            start = end;
        }
    }
    // Already-ordered check over typed values (identity perm).
    // Single Long/Timestamp/Float key: tight typed slice scan;
    // anything else keeps the generic per-pair `relcol_key_cmp`.
    if !order_idx.is_empty() && rel.len > 1 {
        let mut handled = false;
        if order_idx.len() == 1 {
            let item = &plan.order_by[0];
            match &rel.cols[order_idx[0]] {
                RelCol::Long(v) if v.len() >= rel.len => {
                    handled = true;
                    if !rel_slice_ordered_i64(&v[..rel.len], item, cancel)? {
                        return Ok(None);
                    }
                }
                RelCol::Timestamp(v) if v.len() >= rel.len => {
                    handled = true;
                    if !rel_slice_ordered_i64(&v[..rel.len], item, cancel)? {
                        return Ok(None);
                    }
                }
                RelCol::Float(v) if v.len() >= rel.len => {
                    handled = true;
                    if !rel_slice_ordered_f64(&v[..rel.len], item, cancel)? {
                        return Ok(None);
                    }
                }
                _ => {}
            }
        }
        if !handled {
            for pair in 0..rel.len - 1 {
                if pair % CHUNK_ROWS == 0 {
                    check_token(cancel)?;
                }
                for (oi, &idx) in order_idx.iter().enumerate() {
                    let ord =
                        relcol_key_cmp(&rel.cols[idx], pair, pair + 1, &plan.order_by[oi], dict);
                    if ord == std::cmp::Ordering::Greater {
                        return Ok(None);
                    }
                    if ord != std::cmp::Ordering::Equal {
                        break;
                    }
                }
            }
        }
    }
    // Convert only the prefix the OFFSET/LIMIT slice can keep: the
    // keep-all WHERE and already-ordered checks above ran over the
    // full relation, so the first `take` rows are exactly the rows
    // `slice_result_columns` would retain after a full conversion.
    let take = match plan.limit {
        Some(l) => plan.offset.saturating_add(l).min(rel.len),
        None => rel.len,
    };
    let mut cols: Vec<ResultColumn> = Vec::with_capacity(proj_idx.len());
    for (item, &idx) in plan.projection.iter().zip(&proj_idx) {
        match relcol_to_result_column(&rel.cols[idx], item.expr.ty(), dict, take) {
            Some(col) => cols.push(col),
            None => return Ok(None),
        }
    }
    if plan.offset > 0 || plan.limit.is_some() {
        slice_result_columns(&mut cols, plan.offset, plan.limit);
    }
    // Never report success once the deadline/cancel has fired, even
    // if every in-loop check above passed before it expired during
    // the conversion itself.
    check_token(cancel)?;
    Ok(Some(ResultSet {
        column_names: plan.output_names(),
        columns: cols,
        column_types: plan.output_types(),
    }))
}

fn run_plan_over_relation(
    plan: &SelectPlan,
    rel: &Relation,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<ResultSet> {
    check_token(cancel)?;
    let dict_ref: &SymSnapshot = dict.as_ref();
    if let Some(rs) = try_plain_relation_result(plan, rel, dict_ref, now_ns, cancel)? {
        return Ok(rs);
    }
    let mode = if plan.is_aggregate {
        agg_mode(plan)
    } else {
        AggMode::Generic
    };
    let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
    let mut start = 0;
    while start < rel.len {
        let end = (start + CHUNK_ROWS).min(rel.len);
        ranges.push(start..end);
        start = end;
    }
    let prof = exec_profile_enabled();
    let t_chunks = prof.then(std::time::Instant::now);
    let outputs: Vec<TaskOutput> = ranges
        .par_iter()
        .map(|range| -> Result<TaskOutput> {
            check_token(cancel)?;
            let chunk = relation_chunk(rel, range.clone(), dict_ref, now_ns);
            if plan.is_aggregate {
                Ok(match mode {
                    AggMode::Typed => TaskOutput::Typed(run_agg_chunk_typed(plan, &chunk)?),
                    AggMode::Generic => TaskOutput::Agg(run_agg_chunk(plan, &chunk)?),
                })
            } else if !plan.distinct {
                Ok(TaskOutput::Direct(run_row_chunk_direct(plan, &chunk)?))
            } else {
                Ok(TaskOutput::Rows(run_row_chunk(plan, &chunk)?))
            }
        })
        .collect::<Result<Vec<TaskOutput>>>()?;
    if prof {
        eprintln!(
            "[exec-profile] relation_chunks ms={:.3} chunks={}",
            t_chunks.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3),
            outputs.len()
        );
    }
    finalize_task_outputs(plan, outputs, mode, dict_ref, now_ns, cancel)
}

/// Materialise the plan's base rows (source output or single table),
/// already filtered by `WHERE` (via pushed predicates).
fn materialize_base_relation(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Relation> {
    if let Some(src) = &plan.source {
        let needed: std::collections::HashSet<usize> =
            plan.referenced_columns.iter().copied().collect();
        let preds = where_conjuncts(plan);
        return execute_source(engine, src, &needed, &preds, dict, now_ns, stats);
    }
    match &plan.table {
        Some(name) => {
            let needed: std::collections::HashSet<usize> =
                plan.referenced_columns.iter().copied().collect();
            let preds = where_conjuncts(plan);
            materialize_table(engine, name, &needed, &preds, dict, now_ns, stats)
        }
        None => Ok(Relation {
            cols: Vec::new(),
            len: 1,
        }),
    }
}

/// Rewrite an expression tree, replacing nodes for which `f` returns
/// `Some` (subquery interiors are left untouched).
fn rewrite_expr_nodes(expr: &Expr, f: &dyn Fn(&Expr) -> Option<Expr>) -> Expr {
    if let Some(e) = f(expr) {
        return e;
    }
    // Flat AND/OR chains rebuild iteratively along the left spine
    // (Finding 8). `f` is still consulted top-down on every spine
    // node; a replacement cuts the spine there exactly as the
    // recursive form short-circuited the subtree.
    if let Expr::Binary { op, .. } = expr {
        if matches!(op, BinaryOp::And | BinaryOp::Or) {
            let target_op = *op;
            let is_and = matches!(target_op, BinaryOp::And);
            let mut spine: Vec<(&Expr, SqlType)> = Vec::new();
            let mut cur = expr;
            let mut replacement: Option<Expr> = None;
            loop {
                match cur {
                    Expr::Binary {
                        op: spine_op,
                        left,
                        right,
                        ty,
                    } if (is_and && matches!(spine_op, BinaryOp::And))
                        || (!is_and && matches!(spine_op, BinaryOp::Or)) =>
                    {
                        if !std::ptr::eq(cur, expr) {
                            if let Some(e) = f(cur) {
                                replacement = Some(e);
                                break;
                            }
                        }
                        spine.push((right.as_ref(), *ty));
                        cur = left.as_ref();
                    }
                    _ => break,
                }
            }
            let mut acc = match replacement {
                Some(e) => e,
                None => rewrite_expr_nodes(cur, f),
            };
            for (right, ty) in spine.into_iter().rev() {
                let rewritten = rewrite_expr_nodes(right, f);
                acc = Expr::Binary {
                    op: target_op,
                    left: Box::new(acc),
                    right: Box::new(rewritten),
                    ty,
                };
            }
            return acc;
        }
    }
    let rec = |e: &Expr| rewrite_expr_nodes(e, f);
    match expr {
        Expr::Unary { op, expr, ty } => Expr::Unary {
            op: *op,
            expr: Box::new(rec(expr)),
            ty: *ty,
        },
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => Expr::Binary {
            op: *op,
            left: Box::new(rec(left)),
            right: Box::new(rec(right)),
            ty: *ty,
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(rec(expr)),
            negated: *negated,
        },
        Expr::InList {
            expr,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(rec(expr)),
            list: list.iter().map(rec).collect(),
            negated: *negated,
        },
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(rec(expr)),
            low: Box::new(rec(low)),
            high: Box::new(rec(high)),
            negated: *negated,
        },
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => Expr::Like {
            expr: Box::new(rec(expr)),
            pattern: Box::new(rec(pattern)),
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => Expr::Case {
            operand: operand.as_ref().map(|o| Box::new(rec(o))),
            whens: whens.iter().map(|(c, r)| (rec(c), rec(r))).collect(),
            else_result: else_result.as_ref().map(|e| Box::new(rec(e))),
            ty: *ty,
        },
        Expr::Cast { expr, target } => Expr::Cast {
            expr: Box::new(rec(expr)),
            target: *target,
        },
        Expr::Function { name, args, ty } => Expr::Function {
            name: name.clone(),
            args: args.iter().map(rec).collect(),
            ty: *ty,
        },
        Expr::Extract { field, expr } => Expr::Extract {
            field: field.clone(),
            expr: Box::new(rec(expr)),
        },
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => Expr::IsDistinctFrom {
            left: Box::new(rec(left)),
            right: Box::new(rec(right)),
            negated: *negated,
        },
        Expr::InSubquery {
            expr,
            plan,
            negated,
        } => Expr::InSubquery {
            expr: Box::new(rec(expr)),
            plan: plan.clone(),
            negated: *negated,
        },
        other => other.clone(),
    }
}

fn relcol_from_values(vals: &[Value], ty: SqlType) -> RelCol {
    match ty {
        SqlType::Bool => RelCol::Bool(
            vals.iter()
                .map(|v| match v {
                    Value::Bool(b) => Some(*b),
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null => RelCol::Long(
            vals.iter()
                .map(|v| match v {
                    Value::Long(x) => *x,
                    Value::Float(f) => *f as i64,
                    _ => LONG_NULL,
                })
                .collect(),
        ),
        SqlType::Real => RelCol::Float(
            vals.iter()
                .map(|v| match v {
                    Value::Float(f) => f64::from(*f as f32),
                    Value::Long(x) => f64::from(*x as f32),
                    _ => f64::NAN,
                })
                .collect(),
        ),
        SqlType::Float => RelCol::Float(
            vals.iter()
                .map(|v| match v {
                    Value::Float(f) => *f,
                    Value::Long(x) => *x as f64,
                    _ => f64::NAN,
                })
                .collect(),
        ),
        SqlType::Timestamp => RelCol::Timestamp(
            vals.iter()
                .map(|v| match v {
                    Value::Timestamp(ns) => *ns,
                    Value::Long(x) => *x,
                    _ => i64::MIN,
                })
                .collect(),
        ),
        SqlType::Symbol | SqlType::Text => RelCol::Text(
            vals.iter()
                .map(|v| match v {
                    Value::Text(s) => Some(s.clone()),
                    Value::Null => None,
                    other => other.to_text(),
                })
                .collect(),
        ),
        SqlType::Numeric(_) => RelCol::Numeric(
            vals.iter()
                .map(|v| match v {
                    Value::Numeric(d) => Some(d.clone()),
                    Value::Long(x) => Some(Decimal::from_i64(*x)),
                    Value::Float(f) => Some(Decimal::from_f64(*f)),
                    _ => None,
                })
                .collect(),
        ),
    }
}

/// Compute one typed column per registered window function over `rel`
/// (rows are the WHERE-filtered base rows, in storage order).
fn compute_window_columns(
    plan: &SelectPlan,
    rel: &Relation,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Vec<RelCol>> {
    check_token(cancel)?;
    // Typed fast path for covered shapes (single plain partition key,
    // single plain numeric order key, plain-column argument); anything
    // else falls back to the generic Value-based implementation.
    let mut fast: Vec<RelCol> = Vec::with_capacity(plan.windows.len());
    let mut all_fast = true;
    // Phase 7f E (Q11): share the partition permutation/segments
    // across definitions partitioned by the same column instead of
    // rebuilding them (counting sort + packed scan) per function.
    let mut perm_cache = WindowPermCache::new();
    let mut identity_cache = WindowIdentityCache::new();
    for (wi, def) in plan.windows.iter().enumerate() {
        let t0 = exec_profile_enabled().then(std::time::Instant::now);
        let col =
            compute_window_column_fast(def, rel, &mut perm_cache, &mut identity_cache, cancel);
        // The fast path reports cancellation as a decline (`None`);
        // surface it here instead of falling through to generic.
        check_token(cancel)?;
        if let Some(t) = t0 {
            eprintln!(
                "[exec-profile] window[{wi}] func={:?} fast={} ms={:.3}",
                def.func,
                col.is_some(),
                t.elapsed().as_secs_f64() * 1e3
            );
        }
        match col {
            Some(col) => fast.push(col),
            None => {
                all_fast = false;
                break;
            }
        }
    }
    if all_fast {
        return Ok(fast);
    }
    compute_window_columns_generic(plan, rel, dict, now_ns, cancel)
}

/// Typed scalar extracted from a window argument/key column.
#[derive(Clone, Copy, PartialEq)]
enum WVal {
    Null,
    I(i64),
    F(f64),
    B(bool),
    S(u32),
    T(i64),
}

fn win_set(out: &mut RelCol, row: usize, v: WVal) {
    match out {
        RelCol::Bool(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = match v {
                    WVal::B(b) => Some(b),
                    _ => None,
                };
            }
        }
        RelCol::Long(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = match v {
                    WVal::I(x) | WVal::T(x) => x,
                    _ => LONG_NULL,
                };
            }
        }
        RelCol::Float(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = match v {
                    WVal::F(x) => x,
                    WVal::I(x) | WVal::T(x) => x as f64,
                    _ => f64::NAN,
                };
            }
        }
        RelCol::Symbol(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = match v {
                    WVal::S(x) => x,
                    _ => SYMBOL_NULL,
                };
            }
        }
        RelCol::Timestamp(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = match v {
                    WVal::T(x) => x,
                    _ => i64::MIN,
                };
            }
        }
        RelCol::Text(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = None;
            }
        }
        RelCol::Numeric(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = match v {
                    WVal::I(x) => Some(Decimal::from_i64(x)),
                    WVal::F(x) => Some(Decimal::from_f64(x)),
                    _ => None,
                };
            }
        }
    }
}

/// Order-preserving packed bits for a float (with -0.0 normalized).
fn float_ordered_bits(x: f64) -> u64 {
    let x = if x == 0.0 { 0.0 } else { x };
    let bits = x.to_bits();
    if bits >> 63 == 1 {
        !bits
    } else {
        bits | (1u64 << 63)
    }
}

/// Borrowed typed view of a plain relation column (window fast path).
enum WinCol<'a> {
    F(&'a [f64]),
    I(&'a [i64]),
    T(&'a [i64]),
    S(&'a [u32]),
    B(&'a [Option<bool>]),
}

impl WinCol<'_> {
    fn from_rel(rel: &Relation, idx: usize) -> Option<WinCol<'_>> {
        match rel.cols.get(idx)? {
            RelCol::Float(v) => Some(WinCol::F(v)),
            RelCol::Long(v) => Some(WinCol::I(v)),
            RelCol::Timestamp(v) => Some(WinCol::T(v)),
            RelCol::Symbol(v) => Some(WinCol::S(v)),
            RelCol::Bool(v) => Some(WinCol::B(v)),
            RelCol::Text(_) => None,
            RelCol::Numeric(_) => None,
        }
    }

    fn is_null(&self, row: usize) -> bool {
        match self {
            WinCol::F(v) => v.get(row).is_none_or(|x| x.is_nan()),
            WinCol::I(v) => v.get(row).is_none_or(|&x| x == LONG_NULL),
            WinCol::T(v) => v.get(row).is_none_or(|&x| x == i64::MIN),
            WinCol::S(v) => v.get(row).is_none_or(|&x| x == SYMBOL_NULL),
            WinCol::B(v) => v.get(row).is_none_or(|o| o.is_none()),
        }
    }

    /// Packed (order-preserving for numerics) key; `None` = NULL.
    fn packed(&self, row: usize) -> Option<u64> {
        match self {
            WinCol::F(v) => v.get(row).and_then(|x| {
                if x.is_nan() {
                    None
                } else {
                    Some(float_ordered_bits(*x))
                }
            }),
            WinCol::I(v) => v
                .get(row)
                .map(|&x| (x as u64) ^ (1u64 << 63))
                .filter(|_| !self.is_null(row)),
            WinCol::T(v) => v
                .get(row)
                .map(|&x| (x as u64) ^ (1u64 << 63))
                .filter(|_| !self.is_null(row)),
            WinCol::S(v) => v
                .get(row)
                .copied()
                .filter(|&x| x != SYMBOL_NULL)
                .map(u64::from),
            WinCol::B(v) => v.get(row).copied().flatten().map(u64::from),
        }
    }

    fn scalar(&self, row: usize) -> WVal {
        match self {
            WinCol::F(v) => match v.get(row) {
                Some(&x) if !x.is_nan() => WVal::F(x),
                _ => WVal::Null,
            },
            WinCol::I(v) => match v.get(row) {
                Some(&x) if x != LONG_NULL => WVal::I(x),
                _ => WVal::Null,
            },
            WinCol::T(v) => match v.get(row) {
                Some(&x) if x != i64::MIN => WVal::T(x),
                _ => WVal::Null,
            },
            WinCol::S(v) => match v.get(row) {
                Some(&x) if x != SYMBOL_NULL => WVal::S(x),
                _ => WVal::Null,
            },
            WinCol::B(v) => match v.get(row).copied().flatten() {
                Some(b) => WVal::B(b),
                None => WVal::Null,
            },
        }
    }

    fn num_f64(&self, row: usize) -> (f64, u64) {
        match self {
            WinCol::F(v) => match v.get(row) {
                Some(&x) if !x.is_nan() => (x, 1),
                _ => (0.0, 0),
            },
            WinCol::I(v) => match v.get(row) {
                Some(&x) if x != LONG_NULL => (x as f64, 1),
                _ => (0.0, 0),
            },
            WinCol::T(v) => match v.get(row) {
                Some(&x) if x != i64::MIN => (x as f64, 1),
                _ => (0.0, 0),
            },
            _ => (0.0, 0),
        }
    }

    fn num_i128(&self, row: usize) -> (i128, u64) {
        match self {
            WinCol::F(v) => match v.get(row) {
                Some(&x) if !x.is_nan() => (x as i128, 1),
                _ => (0, 0),
            },
            WinCol::I(v) => match v.get(row) {
                Some(&x) if x != LONG_NULL => (i128::from(x), 1),
                _ => (0, 0),
            },
            WinCol::T(v) => match v.get(row) {
                Some(&x) if x != i64::MIN => (i128::from(x), 1),
                _ => (0, 0),
            },
            _ => (0, 0),
        }
    }
}

fn win_plain_column(e: &Expr) -> Option<usize> {
    match e {
        Expr::Column { idx, .. } => Some(*idx),
        _ => None,
    }
}

/// Phase 7f E (Q11): single-entry cache of the pristine
/// (pre-order-sort) partition permutation + segments, shared across
/// window definitions over the same relation with the same partition
/// column. The counting-sort perm + `packed()` segment scan were
/// previously rebuilt per window function (Q11's lag + avg paid it
/// twice). Cloning the perm per definition (~4 B/row memcpy) is far
/// cheaper than the rebuild; the cached copy stays pristine because
/// each definition sorts its own clone in place. `key`: outer `None`
/// = empty cache, `Some(None)` = unpartitioned, `Some(Some(idx))` =
/// partitioned by plain column `idx`. The cache is created fresh per
/// `compute_window_columns` call over one relation, so a key match
/// implies identical partition keys.
struct WindowPermCache {
    key: Option<Option<usize>>,
    perm: Vec<u32>,
    segments: Vec<(usize, usize)>,
}

impl WindowPermCache {
    fn new() -> Self {
        WindowPermCache {
            key: None,
            perm: Vec::new(),
            segments: Vec::new(),
        }
    }
}

/// Single-entry cache for the identity-order verdicts (storage-order
/// partition segments + within-segment order check), shared across
/// window definitions with the same partition column and order key:
/// Q11's lag and avg previously each paid a full segment scan plus a
/// full adjacent-pair order scan over the same slice. `key`:
/// `(partition col, order col, desc, nulls_first)` with `None`
/// components for absent partition/order keys; a `None` outer key
/// means empty cache. Created fresh per `compute_window_columns`
/// call over one relation, so a key match implies identical slices.
type WindowIdentityKey = (Option<usize>, Option<usize>, bool, Option<bool>);

struct WindowIdentityCache {
    key: Option<WindowIdentityKey>,
    segments: Option<Vec<(usize, usize)>>,
    ordered: bool,
}

impl WindowIdentityCache {
    fn new() -> Self {
        WindowIdentityCache {
            key: None,
            segments: None,
            ordered: false,
        }
    }
}

/// Storage-order symbol segment scan for the identity fast path:
/// segments of equal id iff ids are non-decreasing (NULL ==
/// `SYMBOL_NULL` == `u32::MAX` therefore sorts last, matching the
/// counting-sort group order). Outer `None` = cancelled, inner
/// `None` = not grouped (decline to the generic path).
fn identity_symbol_segments(
    ids: &[u32],
    cancel: Option<&CancelToken>,
) -> Option<Option<Vec<(usize, usize)>>> {
    let n = ids.len();
    if n == 0 {
        return Some(Some(vec![(0, 0)]));
    }
    let mut segs: Vec<(usize, usize)> = Vec::new();
    let mut start = 0usize;
    for (i, w) in ids.windows(2).enumerate() {
        let row = i + 1;
        if row & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
            return None;
        }
        let (prev, cur) = (w[0], w[1]);
        if cur < prev {
            return Some(None);
        }
        if cur != prev {
            segs.push((start, row));
            start = row;
        }
    }
    segs.push((start, n));
    Some(Some(segs))
}

/// Within-segment order check over a typed `i64` slice (Long /
/// Timestamp; both use `i64::MIN` as the NULL sentinel), replicating
/// the packed/oriented semantics exactly: NULLs sort first iff
/// `nulls_first_eff`, non-NULLs ascend iff `!desc`. Outer `None` =
/// cancelled. Callers guarantee `vals.len() >= every segment end`.
fn identity_ordered_i64(
    vals: &[i64],
    segs: &[(usize, usize)],
    desc: bool,
    nulls_first_eff: bool,
    cancel: Option<&CancelToken>,
) -> Option<bool> {
    for &(gs, ge) in segs {
        if gs & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
            return None;
        }
        for (i, w) in vals[gs..ge].windows(2).enumerate() {
            let row = gs + i + 1;
            if row & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
                return None;
            }
            let (a, b) = (w[0], w[1]);
            let a_null = a == i64::MIN;
            let b_null = b == i64::MIN;
            match (a_null, b_null) {
                (true, true) => {}
                (true, false) => {
                    if !nulls_first_eff {
                        return Some(false);
                    }
                }
                (false, true) => {
                    if nulls_first_eff {
                        return Some(false);
                    }
                }
                (false, false) => {
                    if desc {
                        if b > a {
                            return Some(false);
                        }
                    } else if b < a {
                        return Some(false);
                    }
                }
            }
        }
    }
    Some(true)
}

/// Float variant of [`identity_ordered_i64`] (NaN = NULL);
/// non-NaN comparison matches the packed-bits order (including
/// `-0.0 == 0.0`).
fn identity_ordered_f64(
    vals: &[f64],
    segs: &[(usize, usize)],
    desc: bool,
    nulls_first_eff: bool,
    cancel: Option<&CancelToken>,
) -> Option<bool> {
    for &(gs, ge) in segs {
        if gs & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
            return None;
        }
        for (i, w) in vals[gs..ge].windows(2).enumerate() {
            let row = gs + i + 1;
            if row & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled()) {
                return None;
            }
            let (a, b) = (w[0], w[1]);
            let a_null = a.is_nan();
            let b_null = b.is_nan();
            match (a_null, b_null) {
                (true, true) => {}
                (true, false) => {
                    if !nulls_first_eff {
                        return Some(false);
                    }
                }
                (false, true) => {
                    if nulls_first_eff {
                        return Some(false);
                    }
                }
                (false, false) => {
                    if desc {
                        if b > a {
                            return Some(false);
                        }
                    } else if b < a {
                        return Some(false);
                    }
                }
            }
        }
    }
    Some(true)
}

/// Typed fast path for one window definition. `None` = shape not
/// covered (caller falls back to the generic implementation).
fn compute_window_column_fast(
    def: &WindowDef,
    rel: &Relation,
    perm_cache: &mut WindowPermCache,
    identity_cache: &mut WindowIdentityCache,
    cancel: Option<&CancelToken>,
) -> Option<RelCol> {
    // Cancellation inside this `Option`-returning fast path is
    // reported as a decline (`None`); `compute_window_columns`
    // checks the token immediately after each call and surfaces
    // `Error::Cancelled` instead of falling back to generic.
    let cancelled_at =
        |i: usize| i & (CHUNK_ROWS - 1) == 0 && cancel.is_some_and(|t| t.is_cancelled());
    let n = rel.len;
    if n > u32::MAX as usize {
        return None;
    }
    // Partition key: none or one plain column.
    let part_col_idx: Option<usize> = match def.partition_by.len() {
        0 => None,
        1 => Some(win_plain_column(&def.partition_by[0])?),
        _ => return None,
    };
    let part_col: Option<WinCol<'_>> = match part_col_idx {
        None => None,
        Some(idx) => Some(WinCol::from_rel(rel, idx)?),
    };
    // Order key: none or one plain numeric column.
    let mut order_col_idx: Option<usize> = None;
    let order: Option<(WinCol<'_>, bool, Option<bool>)> = match def.order_by.len() {
        0 => None,
        1 => {
            let item = &def.order_by[0];
            let oidx = win_plain_column(&item.expr)?;
            order_col_idx = Some(oidx);
            let col = WinCol::from_rel(rel, oidx)?;
            match col {
                WinCol::F(_) | WinCol::I(_) | WinCol::T(_) => {
                    Some((col, item.desc, item.nulls_first))
                }
                _ => return None,
            }
        }
        _ => return None,
    };
    // Argument / default columns.
    let arg_col: Option<WinCol<'_>> = match &def.arg {
        None => None,
        Some(a) => Some(WinCol::from_rel(rel, win_plain_column(a)?)?),
    };
    let default_col: Option<WinCol<'_>> = match &def.default {
        None => None,
        Some(d) => Some(WinCol::from_rel(rel, win_plain_column(d)?)?),
    };
    // Numeric-result windows (sum/avg over bigint or numeric
    // arguments, task N3 §11.4) decline the typed fast path: its
    // WVal writes have no exact-Decimal accumulator (sums beyond
    // i64 must stay exact), so the generic Value path finalizes
    // them. (Numeric *arguments* already decline above via
    // `WinCol::from_rel`.)
    if matches!(def.ty, SqlType::Numeric(_)) {
        return None;
    }
    // Function-specific coverage.
    match &def.func {
        WindowFunc::Agg(AggFunc::Min | AggFunc::Max) => match &arg_col {
            Some(WinCol::F(_)) | Some(WinCol::I(_)) | Some(WinCol::T(_)) => {}
            _ => return None,
        },
        WindowFunc::Agg(AggFunc::Sum | AggFunc::Avg) => match &arg_col {
            Some(WinCol::F(_)) | Some(WinCol::I(_)) | Some(WinCol::T(_)) => {}
            _ => return None,
        },
        WindowFunc::Agg(AggFunc::Count) => {}
        WindowFunc::Agg(_) => return None,
        WindowFunc::Lag | WindowFunc::Lead | WindowFunc::FirstValue | WindowFunc::LastValue => {}
        WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank => {}
    }
    let _ = &part_col;

    // Identity-order fast path (Q11 shape): plain Float argument,
    // rows already grouped by the (symbol) partition key and already
    // ordered by the order key within each group — clustered storage
    // usually guarantees this for a symbol slice, but it is verified
    // here with adjacent-pair passes, never assumed. The kernels
    // then run directly over contiguous slices with exactly the
    // generic path's prefix-sum arithmetic (no permutation
    // build/clone, no per-row enum dispatch). Any shape or ordering
    // mismatch falls through to the generic code below.
    if def.ty == SqlType::Float && default_col.is_none() {
        let float_arg: Option<&[f64]> = match &arg_col {
            Some(WinCol::F(v)) if v.len() >= n => Some(*v),
            _ => None,
        };
        let func_ok = matches!(def.func, WindowFunc::Lag | WindowFunc::Lead)
            || (matches!(def.func, WindowFunc::Agg(AggFunc::Avg | AggFunc::Sum))
                && matches!(&def.frame, Some(fr) if fr.rows));
        if let (Some(vals), true) = (float_arg, func_ok) {
            // Segments + ordered verdict, cached across window
            // definitions sharing this partition+order spec (Q11's
            // lag and avg previously each re-scanned both).
            // Segments: storage-order runs of equal partition key
            // (symbol ids non-decreasing, NULL group last — the same
            // group order the counting-sort permutation produces;
            // SYMBOL_NULL == u32::MAX sorts after every real id).
            let cache_key = (
                part_col_idx,
                order_col_idx,
                order.as_ref().is_some_and(|(_, desc, _)| *desc),
                order.as_ref().and_then(|(_, _, nf)| *nf),
            );
            let (segments, ordered) = if identity_cache.key == Some(cache_key) {
                (identity_cache.segments.clone(), identity_cache.ordered)
            } else {
                let segments: Option<Vec<(usize, usize)>> = match &part_col {
                    None => Some(vec![(0, n)]),
                    Some(WinCol::S(ids)) if ids.len() >= n => {
                        identity_symbol_segments(&ids[..n], cancel)?
                    }
                    _ => None,
                };
                // Storage order == sorted order within every segment
                // (typed slice scans; slices shorter than `n` decline
                // to the generic path via `ordered == false`).
                let ordered_opt: Option<bool> = match (&order, &segments) {
                    (None, Some(_)) => Some(true),
                    (Some((ocol, desc, nulls_first)), Some(segs)) => {
                        let nffe = (*nulls_first).unwrap_or(*desc);
                        match ocol {
                            WinCol::I(v) | WinCol::T(v) if v.len() >= n => {
                                identity_ordered_i64(v, segs, *desc, nffe, cancel)
                            }
                            WinCol::F(v) if v.len() >= n => {
                                identity_ordered_f64(v, segs, *desc, nffe, cancel)
                            }
                            _ => Some(false),
                        }
                    }
                    _ => Some(false),
                };
                let ordered = ordered_opt?;
                identity_cache.key = Some(cache_key);
                identity_cache.segments = segments.clone();
                identity_cache.ordered = ordered;
                (segments, ordered)
            };
            if let (Some(segs), true) = (segments, ordered) {
                let mut outv = vec![f64::NAN; n];
                if matches!(def.func, WindowFunc::Lag | WindowFunc::Lead) {
                    let is_lag = matches!(def.func, WindowFunc::Lag);
                    // u64 compare: an offset above the segment length
                    // (incl. above i64::MAX) stays "always out of
                    // range", never wraps. `outv` is pre-filled with
                    // NaN, so only in-range rows are written; NaNs are
                    // normalized to canonical `f64::NAN` per element,
                    // exactly as the old per-row kernel did.
                    let off = def.offset;
                    for &(gs, ge) in &segs {
                        if cancelled_at(gs) {
                            return None;
                        }
                        let m = ge - gs;
                        if m == 0 || off >= m as u64 {
                            continue;
                        }
                        if off == 0 {
                            for (ci, dst_chunk) in outv[gs..ge].chunks_mut(CHUNK_ROWS).enumerate() {
                                if cancelled_at(gs + ci * CHUNK_ROWS) {
                                    return None;
                                }
                                let src_start = gs + ci * CHUNK_ROWS;
                                let src = &vals[src_start..src_start + dst_chunk.len()];
                                for (d, &s) in dst_chunk.iter_mut().zip(src.iter()) {
                                    *d = if s.is_nan() { f64::NAN } else { s };
                                }
                            }
                        } else {
                            let offu = off as usize;
                            if is_lag {
                                for (ci, dst_chunk) in
                                    outv[gs + offu..ge].chunks_mut(CHUNK_ROWS).enumerate()
                                {
                                    if cancelled_at(gs + offu + ci * CHUNK_ROWS) {
                                        return None;
                                    }
                                    let src_start = gs + ci * CHUNK_ROWS;
                                    let src = &vals[src_start..src_start + dst_chunk.len()];
                                    for (d, &s) in dst_chunk.iter_mut().zip(src.iter()) {
                                        *d = if s.is_nan() { f64::NAN } else { s };
                                    }
                                }
                            } else {
                                for (ci, dst_chunk) in
                                    outv[gs..ge - offu].chunks_mut(CHUNK_ROWS).enumerate()
                                {
                                    if cancelled_at(gs + ci * CHUNK_ROWS) {
                                        return None;
                                    }
                                    let src_start = gs + offu + ci * CHUNK_ROWS;
                                    let src = &vals[src_start..src_start + dst_chunk.len()];
                                    for (d, &s) in dst_chunk.iter_mut().zip(src.iter()) {
                                        *d = if s.is_nan() { f64::NAN } else { s };
                                    }
                                }
                            }
                        }
                    }
                } else if let WindowFunc::Agg(func) = &def.func {
                    let is_avg = matches!(func, AggFunc::Avg);
                    let fr = def.frame.as_ref().unwrap();
                    // Trailing / unbounded frames keep the exact
                    // prefix recurrence (`pref += x or 0`, cnt
                    // likewise, output `pref[r+1] - pref[l]`) while
                    // avoiding the per-segment `m+1` prefix vectors:
                    // `UnboundedPreceding..CurrentRow` (and
                    // `Preceding(k)..CurrentRow` with `k >= m`, where
                    // the frame clamps to the segment start) needs
                    // only running scalars; a smaller `Preceding(k)`
                    // keeps the last `k+1` prefix pairs in a rotating
                    // ring. Offsets above `i64::MAX` keep the old
                    // prefix-vector path below (its `as i64` frame
                    // arithmetic is preserved verbatim there), as do
                    // all other frames.
                    let trailing_k: Option<Option<u64>> = match (&fr.start, &fr.end) {
                        (FrameBound::UnboundedPreceding, FrameBound::CurrentRow) => Some(None),
                        (FrameBound::Preceding(k), FrameBound::CurrentRow)
                            if *k <= i64::MAX as u64 =>
                        {
                            Some(Some(*k))
                        }
                        _ => None,
                    };
                    for &(gs, ge) in &segs {
                        if cancelled_at(gs) {
                            return None;
                        }
                        let m = ge - gs;
                        enum Trail {
                            Unbounded,
                            Ring(usize),
                            Prefix,
                        }
                        let mode = match trailing_k {
                            Some(None) => Trail::Unbounded,
                            Some(Some(k)) if k >= m as u64 => Trail::Unbounded,
                            Some(Some(k)) => Trail::Ring(k as usize),
                            None => Trail::Prefix,
                        };
                        match mode {
                            Trail::Unbounded => {
                                let mut pref = 0f64;
                                let mut cnt = 0u64;
                                for (i, &x) in vals[gs..ge].iter().enumerate() {
                                    if cancelled_at(gs + i) {
                                        return None;
                                    }
                                    pref += if x.is_nan() { 0.0 } else { x };
                                    cnt += if x.is_nan() { 0 } else { 1 };
                                    if cnt > 0 {
                                        outv[gs + i] =
                                            if is_avg { pref / cnt as f64 } else { pref };
                                    }
                                }
                            }
                            Trail::Ring(k) => {
                                // Ring of prefix pairs pref[i] (before
                                // row i); cap k+1 retains pref[i-k]
                                // for the frame start. Slot rotates
                                // per row; the lag slot is
                                // (slot + 1) % cap == (i - k) % cap.
                                let cap = k + 1;
                                let mut ring: Vec<(f64, u64)> = vec![(0.0, 0); cap];
                                let mut pref = 0f64;
                                let mut cnt = 0u64;
                                let mut slot = 0usize;
                                for (i, &x) in vals[gs..ge].iter().enumerate() {
                                    if cancelled_at(gs + i) {
                                        return None;
                                    }
                                    ring[slot] = (pref, cnt);
                                    pref += if x.is_nan() { 0.0 } else { x };
                                    cnt += if x.is_nan() { 0 } else { 1 };
                                    let (lag_pref, lag_cnt) = if i >= k {
                                        let lag_slot = if slot + 1 == cap { 0 } else { slot + 1 };
                                        ring[lag_slot]
                                    } else {
                                        (0.0, 0)
                                    };
                                    let c = cnt - lag_cnt;
                                    if c > 0 {
                                        let s = pref - lag_pref;
                                        outv[gs + i] = if is_avg { s / c as f64 } else { s };
                                    }
                                    slot = if slot + 1 == cap { 0 } else { slot + 1 };
                                }
                            }
                            Trail::Prefix => {
                                // Identical recurrence to the generic
                                // path: pref[i+1] = pref[i] + (x or 0).
                                let mut pref = vec![0f64; m + 1];
                                let mut cnt = vec![0u64; m + 1];
                                for i in 0..m {
                                    if cancelled_at(gs + i) {
                                        return None;
                                    }
                                    let x = vals[gs + i];
                                    let (v, c) = if x.is_nan() { (0.0, 0u64) } else { (x, 1u64) };
                                    pref[i + 1] = pref[i] + v;
                                    cnt[i + 1] = cnt[i] + c;
                                }
                                let mi = m as i64;
                                for i in 0..m {
                                    if cancelled_at(gs + i) {
                                        return None;
                                    }
                                    let ii = i as i64;
                                    let l_raw = match &fr.start {
                                        FrameBound::UnboundedPreceding => 0,
                                        FrameBound::Preceding(k) => ii - *k as i64,
                                        FrameBound::CurrentRow => ii,
                                        FrameBound::Following(k) => ii + *k as i64,
                                        FrameBound::UnboundedFollowing => mi,
                                    };
                                    let r_raw = match &fr.end {
                                        FrameBound::UnboundedPreceding => -1,
                                        FrameBound::Preceding(k) => ii - *k as i64,
                                        FrameBound::CurrentRow => ii,
                                        FrameBound::Following(k) => ii + *k as i64,
                                        FrameBound::UnboundedFollowing => mi - 1,
                                    };
                                    if l_raw <= r_raw && r_raw >= 0 && l_raw < mi {
                                        let l = l_raw.max(0) as usize;
                                        let r = r_raw.min(mi - 1) as usize;
                                        let c = cnt[r + 1] - cnt[l];
                                        if c > 0 {
                                            let s = pref[r + 1] - pref[l];
                                            outv[gs + i] = if is_avg { s / c as f64 } else { s };
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                return Some(RelCol::Float(outv));
            }
        }
    }

    let mut out = RelCol::empty_like(def.ty);
    if n == 0 {
        return Some(out);
    }
    out.extend_nulls(n);

    // Partition permutation (stable: input order inside each group)
    // + segments in perm order. Phase 7f E: reuse across window
    // definitions with the same partition column via `perm_cache`;
    // the local perm is a clone because the per-segment order sort
    // below mutates it in place, and the cached copy must stay
    // pristine. For a symbol partition the segments come straight
    // from the counting-sort offsets (non-empty slots, in slot
    // order) instead of a second `packed()` scan over every row.
    let (mut perm, segments): (Vec<u32>, Vec<(usize, usize)>) =
        if perm_cache.key == Some(part_col_idx) {
            (perm_cache.perm.clone(), perm_cache.segments.clone())
        } else {
            let mut perm: Vec<u32> = Vec::with_capacity(n);
            let mut symbol_segments: Option<Vec<(usize, usize)>> = None;
            match &part_col {
                None => perm.extend(0..n as u32),
                Some(WinCol::S(ids)) => {
                    // Counting sort by symbol id (NULL group last).
                    let mut max_id: Option<u32> = None;
                    for &id in ids.iter().take(n) {
                        if id != SYMBOL_NULL {
                            max_id = Some(max_id.map_or(id, |m: u32| m.max(id)));
                        }
                    }
                    let slots = max_id.map_or(1, |m| m as usize + 2);
                    let mut counts = vec![0usize; slots];
                    let slot_of = |id: u32, slots: usize| -> usize {
                        if id == SYMBOL_NULL {
                            slots - 1
                        } else {
                            id as usize
                        }
                    };
                    for &id in ids.iter().take(n) {
                        counts[slot_of(id, slots)] += 1;
                    }
                    let mut offsets = vec![0usize; slots];
                    let mut run = 0usize;
                    for i in 0..slots {
                        offsets[i] = run;
                        run += counts[i];
                    }
                    // Segments = non-empty slots in slot order
                    // (id ascending, NULL group last) — exactly the
                    // boundaries the old packed() scan found.
                    symbol_segments = Some(
                        (0..slots)
                            .filter(|&i| counts[i] > 0)
                            .map(|i| (offsets[i], offsets[i] + counts[i]))
                            .collect(),
                    );
                    perm.resize(n, 0);
                    let mut cursor = offsets;
                    for (row, &id) in ids.iter().take(n).enumerate() {
                        if cancelled_at(row) {
                            return None;
                        }
                        let slot = slot_of(id, slots);
                        perm[cursor[slot]] = row as u32;
                        cursor[slot] += 1;
                    }
                }
                Some(col) => {
                    perm.extend(0..n as u32);
                    let mut keys: Vec<Option<u64>> = Vec::with_capacity(n);
                    for row in 0..n {
                        if cancelled_at(row) {
                            return None;
                        }
                        keys.push(col.packed(row));
                    }
                    if cancel.is_some() {
                        // Cancellable merge sort replaces the
                        // uninterruptible library sort; the row
                        // tiebreaker keeps the total order identical.
                        if merge_sort_cancellable(
                            &mut perm,
                            |&a, &b| {
                                let ka = keys[a as usize];
                                let kb = keys[b as usize];
                                (ka.is_none(), ka.unwrap_or(0), a).cmp(&(
                                    kb.is_none(),
                                    kb.unwrap_or(0),
                                    b,
                                ))
                            },
                            cancel,
                        )
                        .is_err()
                        {
                            return None;
                        }
                    } else {
                        perm.sort_unstable_by_key(|&row| {
                            let k = keys[row as usize];
                            (k.is_none(), k.unwrap_or(0), row)
                        });
                    }
                }
            }

            let segments = match symbol_segments {
                Some(s) => s,
                None => {
                    // Partition segments in perm order (packed scan).
                    let mut segments: Vec<(usize, usize)> = Vec::new();
                    let mut s = 0usize;
                    while s < n {
                        let mut e = s + 1;
                        if let Some(col) = &part_col {
                            let first = col.packed(perm[s] as usize);
                            while e < n && col.packed(perm[e] as usize) == first {
                                if cancelled_at(e) {
                                    return None;
                                }
                                e += 1;
                            }
                        } else {
                            e = n;
                        }
                        segments.push((s, e));
                        s = e;
                    }
                    segments
                }
            };
            perm_cache.key = Some(part_col_idx);
            perm_cache.perm = perm.clone();
            perm_cache.segments = segments.clone();
            (perm, segments)
        };

    for (gs, ge) in segments {
        if cancelled_at(gs) {
            return None;
        }
        let m = ge - gs;
        if m == 0 {
            continue;
        }
        // Order within the segment: skip the sort when already ordered.
        if let Some((ocol, desc, nulls_first)) = &order {
            let nulls_first_eff = nulls_first.unwrap_or(*desc);
            let oriented = |row: usize| -> (u8, u64) {
                match ocol.packed(row) {
                    None => (if nulls_first_eff { 0 } else { 1 }, 0),
                    Some(p) => (
                        if nulls_first_eff { 1 } else { 0 },
                        if *desc { !p } else { p },
                    ),
                }
            };
            let mut already = true;
            for p in 1..m {
                if cancelled_at(gs + p) {
                    return None;
                }
                if oriented(perm[gs + p] as usize) < oriented(perm[gs + p - 1] as usize) {
                    already = false;
                    break;
                }
            }
            if !already {
                let seg = perm.get_mut(gs..ge)?;
                if cancel.is_some() {
                    // Cancellable merge sort (checked per chunk of
                    // merges); row tiebreaker keeps order identical.
                    if merge_sort_cancellable(
                        seg,
                        |&a, &b| (oriented(a as usize), a).cmp(&(oriented(b as usize), b)),
                        cancel,
                    )
                    .is_err()
                    {
                        return None;
                    }
                } else {
                    seg.sort_unstable_by_key(|&row| (oriented(row as usize), row));
                }
            }
        }
        let sorted = &perm[gs..ge];

        // Peer groups over the order key (when needed).
        let need_peers = matches!(def.func, WindowFunc::Rank | WindowFunc::DenseRank)
            || match &def.frame {
                None => !def.order_by.is_empty(),
                Some(fr) => !fr.rows,
            };
        // Lazy allocation (Phase 7c Q11): ROWS-frame lag/lead/avg
        // never read peer bounds; allocating two m-sized vecs per
        // segment per window was pure overhead there. Consumers use
        // `.get(..).unwrap_or(default)` fallbacks below.
        let mut peer_start: Vec<usize> = if need_peers {
            vec![0usize; m]
        } else {
            Vec::new()
        };
        let mut peer_end: Vec<usize> = if need_peers {
            vec![m - 1; m]
        } else {
            Vec::new()
        };
        if need_peers && m > 0 {
            if let Some((ocol, _, _)) = &order {
                let mut s = 0usize;
                while s < m {
                    if cancelled_at(gs + s) {
                        return None;
                    }
                    let first = ocol.packed(sorted[s] as usize);
                    let mut e = s + 1;
                    while e < m && ocol.packed(sorted[e] as usize) == first {
                        e += 1;
                    }
                    for k in s..e {
                        peer_start[k] = s;
                        peer_end[k] = e - 1;
                    }
                    s = e;
                }
            }
        }

        let frame_raw = |i: usize| -> (i64, i64) {
            let mi = m as i64;
            let ii = i as i64;
            match &def.frame {
                None => {
                    if def.order_by.is_empty() {
                        (0, mi - 1)
                    } else {
                        (0, peer_end.get(i).copied().unwrap_or(m - 1) as i64)
                    }
                }
                Some(fr) if fr.rows => {
                    let start = match fr.start {
                        FrameBound::UnboundedPreceding => 0,
                        FrameBound::Preceding(k) => ii - k as i64,
                        FrameBound::CurrentRow => ii,
                        FrameBound::Following(k) => ii + k as i64,
                        FrameBound::UnboundedFollowing => mi,
                    };
                    let end = match fr.end {
                        FrameBound::UnboundedPreceding => -1,
                        FrameBound::Preceding(k) => ii - k as i64,
                        FrameBound::CurrentRow => ii,
                        FrameBound::Following(k) => ii + k as i64,
                        FrameBound::UnboundedFollowing => mi - 1,
                    };
                    (start, end)
                }
                Some(fr) => {
                    let start = match fr.start {
                        FrameBound::UnboundedPreceding => 0,
                        FrameBound::CurrentRow => peer_start.get(i).copied().unwrap_or(0) as i64,
                        _ => 0,
                    };
                    let end = match fr.end {
                        FrameBound::CurrentRow => peer_end.get(i).copied().unwrap_or(m - 1) as i64,
                        FrameBound::UnboundedFollowing => mi - 1,
                        _ => mi - 1,
                    };
                    (start, end)
                }
            }
        };
        let frame_range = |i: usize| -> Option<(usize, usize)> {
            let (l, r) = frame_raw(i);
            if l > r || r < 0 || l >= m as i64 {
                return None;
            }
            Some((l.max(0) as usize, r.min(m as i64 - 1) as usize))
        };

        match &def.func {
            WindowFunc::RowNumber => {
                for (pos, &row) in sorted.iter().enumerate() {
                    if cancelled_at(pos) {
                        return None;
                    }
                    win_set(&mut out, row as usize, WVal::I(pos as i64 + 1));
                }
            }
            WindowFunc::Rank | WindowFunc::DenseRank => {
                let mut dense: i64 = 0;
                let mut s = 0usize;
                while s < m {
                    if cancelled_at(s) {
                        return None;
                    }
                    dense += 1;
                    let v = if matches!(def.func, WindowFunc::Rank) {
                        WVal::I(s as i64 + 1)
                    } else {
                        WVal::I(dense)
                    };
                    let e = peer_end.get(s).copied().unwrap_or(m - 1);
                    for &row in sorted.iter().skip(s).take(e - s + 1) {
                        win_set(&mut out, row as usize, v);
                    }
                    s = e + 1;
                }
            }
            WindowFunc::Lag | WindowFunc::Lead => {
                let is_lag = matches!(def.func, WindowFunc::Lag);
                let Some(arg) = &arg_col else {
                    return None;
                };
                for (pos, &row) in sorted.iter().enumerate() {
                    if cancelled_at(pos) {
                        return None;
                    }
                    // i128: see the identity-path lag/lead note.
                    let target: i128 = if is_lag {
                        pos as i128 - def.offset as i128
                    } else {
                        pos as i128 + def.offset as i128
                    };
                    let v = if target >= 0 && target < m as i128 {
                        arg.scalar(sorted[target as usize] as usize)
                    } else if let Some(d) = &default_col {
                        d.scalar(row as usize)
                    } else {
                        WVal::Null
                    };
                    win_set(&mut out, row as usize, v);
                }
            }
            WindowFunc::FirstValue | WindowFunc::LastValue => {
                let Some(arg) = &arg_col else {
                    return None;
                };
                let first = matches!(def.func, WindowFunc::FirstValue);
                for (pos, &row) in sorted.iter().enumerate() {
                    if cancelled_at(pos) {
                        return None;
                    }
                    let v = match frame_range(pos) {
                        Some((l, r)) => arg.scalar(sorted[if first { l } else { r }] as usize),
                        None => WVal::Null,
                    };
                    win_set(&mut out, row as usize, v);
                }
            }
            WindowFunc::Agg(func) => match func {
                AggFunc::Count => {
                    if def.star {
                        for (pos, &row) in sorted.iter().enumerate() {
                            if cancelled_at(pos) {
                                return None;
                            }
                            let len = match frame_range(pos) {
                                Some((l, r)) => r - l + 1,
                                None => 0,
                            };
                            win_set(&mut out, row as usize, WVal::I(len as i64));
                        }
                    } else {
                        let Some(arg) = &arg_col else {
                            return None;
                        };
                        let mut pref = vec![0u64; m + 1];
                        for (i, &row) in sorted.iter().enumerate() {
                            if cancelled_at(i) {
                                return None;
                            }
                            pref[i + 1] = pref[i] + if arg.is_null(row as usize) { 0 } else { 1 };
                        }
                        for (pos, &row) in sorted.iter().enumerate() {
                            if cancelled_at(pos) {
                                return None;
                            }
                            let c = match frame_range(pos) {
                                Some((l, r)) => pref[r + 1] - pref[l],
                                None => 0,
                            };
                            win_set(&mut out, row as usize, WVal::I(c as i64));
                        }
                    }
                }
                AggFunc::Sum if matches!(def.ty, SqlType::Float | SqlType::Real) => {
                    let Some(arg) = &arg_col else {
                        return None;
                    };
                    let mut pref = vec![0f64; m + 1];
                    let mut cnt = vec![0u64; m + 1];
                    for (i, &row) in sorted.iter().enumerate() {
                        if cancelled_at(i) {
                            return None;
                        }
                        let (v, c) = arg.num_f64(row as usize);
                        pref[i + 1] = pref[i] + v;
                        cnt[i + 1] = cnt[i] + c;
                    }
                    for (pos, &row) in sorted.iter().enumerate() {
                        if cancelled_at(pos) {
                            return None;
                        }
                        let v = match frame_range(pos) {
                            Some((l, r)) if cnt[r + 1] - cnt[l] > 0 => {
                                WVal::F(pref[r + 1] - pref[l])
                            }
                            _ => WVal::Null,
                        };
                        win_set(&mut out, row as usize, v);
                    }
                }
                AggFunc::Sum => {
                    let Some(arg) = &arg_col else {
                        return None;
                    };
                    let mut pref = vec![0i128; m + 1];
                    let mut cnt = vec![0u64; m + 1];
                    for (i, &row) in sorted.iter().enumerate() {
                        if cancelled_at(i) {
                            return None;
                        }
                        let (v, c) = arg.num_i128(row as usize);
                        pref[i + 1] = pref[i] + v;
                        cnt[i + 1] = cnt[i] + c;
                    }
                    for (pos, &row) in sorted.iter().enumerate() {
                        if cancelled_at(pos) {
                            return None;
                        }
                        let v = match frame_range(pos) {
                            Some((l, r)) if cnt[r + 1] - cnt[l] > 0 => {
                                let s = pref[r + 1] - pref[l];
                                WVal::I(i64::try_from(s).unwrap_or(if s > 0 {
                                    i64::MAX
                                } else {
                                    i64::MIN
                                }))
                            }
                            _ => WVal::Null,
                        };
                        win_set(&mut out, row as usize, v);
                    }
                }
                AggFunc::Avg => {
                    let Some(arg) = &arg_col else {
                        return None;
                    };
                    let mut pref = vec![0f64; m + 1];
                    let mut cnt = vec![0u64; m + 1];
                    for (i, &row) in sorted.iter().enumerate() {
                        if cancelled_at(i) {
                            return None;
                        }
                        let (v, c) = arg.num_f64(row as usize);
                        pref[i + 1] = pref[i] + v;
                        cnt[i + 1] = cnt[i] + c;
                    }
                    for (pos, &row) in sorted.iter().enumerate() {
                        if cancelled_at(pos) {
                            return None;
                        }
                        let v = match frame_range(pos) {
                            Some((l, r)) => {
                                let c = cnt[r + 1] - cnt[l];
                                if c > 0 {
                                    WVal::F((pref[r + 1] - pref[l]) / c as f64)
                                } else {
                                    WVal::Null
                                }
                            }
                            None => WVal::Null,
                        };
                        win_set(&mut out, row as usize, v);
                    }
                }
                AggFunc::Min | AggFunc::Max => {
                    let want_min = matches!(func, AggFunc::Min);
                    let Some(arg) = &arg_col else {
                        return None;
                    };
                    let cmp_at = |a: usize, b: usize| -> std::cmp::Ordering {
                        match arg {
                            WinCol::F(v) => {
                                v[a].partial_cmp(&v[b]).unwrap_or(std::cmp::Ordering::Equal)
                            }
                            WinCol::I(v) => v[a].cmp(&v[b]),
                            WinCol::T(v) => v[a].cmp(&v[b]),
                            _ => std::cmp::Ordering::Equal,
                        }
                    };
                    let mut deque: std::collections::VecDeque<usize> =
                        std::collections::VecDeque::new();
                    let mut inserted: i64 = 0;
                    for pos in 0..m {
                        if cancelled_at(pos) {
                            return None;
                        }
                        let (_, raw_r) = frame_raw(pos);
                        let raw_r = raw_r.min(m as i64 - 1);
                        if raw_r >= inserted {
                            while inserted <= raw_r {
                                let p = inserted as usize;
                                let row_p = sorted[p] as usize;
                                if !arg.is_null(row_p) {
                                    while let Some(&back) = deque.back() {
                                        let ord = cmp_at(sorted[back] as usize, row_p);
                                        let worse = if want_min {
                                            ord == std::cmp::Ordering::Greater
                                        } else {
                                            ord == std::cmp::Ordering::Less
                                        };
                                        if worse {
                                            deque.pop_back();
                                        } else {
                                            break;
                                        }
                                    }
                                    deque.push_back(p);
                                }
                                inserted += 1;
                            }
                        }
                        let row = sorted[pos] as usize;
                        let v = match frame_range(pos) {
                            Some((l, _)) => {
                                while matches!(deque.front(), Some(&f) if f < l) {
                                    deque.pop_front();
                                }
                                match deque.front() {
                                    Some(&f) if f >= l => arg.scalar(sorted[f] as usize),
                                    _ => WVal::Null,
                                }
                            }
                            None => WVal::Null,
                        };
                        win_set(&mut out, row, v);
                    }
                }
                _ => return None,
            },
        }
    }
    Some(out)
}

fn compute_window_columns_generic(
    plan: &SelectPlan,
    rel: &Relation,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Vec<RelCol>> {
    check_token(cancel)?;
    let n = rel.len;
    let mut out_cols: Vec<RelCol> = Vec::with_capacity(plan.windows.len());
    for def in &plan.windows {
        let partition_vals: Vec<Vec<Value>> = def
            .partition_by
            .iter()
            .map(|e| eval_over_relation(rel, e, dict, now_ns, cancel))
            .collect::<Result<Vec<_>>>()?;
        let order_vals: Vec<Vec<Value>> = def
            .order_by
            .iter()
            .map(|i| eval_over_relation(rel, &i.expr, dict, now_ns, cancel))
            .collect::<Result<Vec<_>>>()?;
        let arg_vals: Vec<Value> = match &def.arg {
            Some(a) => eval_over_relation(rel, a, dict, now_ns, cancel)?,
            None => vec![Value::Null; n],
        };
        let default_vals: Option<Vec<Value>> = match &def.default {
            Some(d) => Some(eval_over_relation(rel, d, dict, now_ns, cancel)?),
            None => None,
        };
        let mut result: Vec<Value> = vec![Value::Null; n];

        // Partition groups (first-seen order, input order inside).
        let mut group_order: Vec<Vec<KeyVal>> = Vec::new();
        let mut groups: HashMap<Vec<KeyVal>, Vec<usize>> = HashMap::new();
        for i in 0..n {
            if i & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            let key: Vec<KeyVal> = partition_vals.iter().map(|v| KeyVal::of(&v[i])).collect();
            match groups.get_mut(&key) {
                Some(g) => g.push(i),
                None => {
                    group_order.push(key.clone());
                    groups.insert(key, vec![i]);
                }
            }
        }

        for key in &group_order {
            check_token(cancel)?;
            let mut sorted: Vec<usize> = groups.get(key).cloned().unwrap_or_default();
            if !def.order_by.is_empty() {
                let ord_items: Vec<OrderItem> = def
                    .order_by
                    .iter()
                    .map(|i| OrderItem {
                        expr: i.expr.clone(),
                        desc: i.desc,
                        nulls_first: i.nulls_first,
                    })
                    .collect();
                if cancel.is_some() {
                    // Cancellable stable merge sort (checked per
                    // chunk of merges) instead of the stock sort.
                    merge_sort_cancellable(
                        &mut sorted,
                        |&a, &b| {
                            for (oi, item) in ord_items.iter().enumerate() {
                                let ord =
                                    compare_key(&order_vals[oi][a], &order_vals[oi][b], item, dict);
                                if ord != std::cmp::Ordering::Equal {
                                    return ord;
                                }
                            }
                            std::cmp::Ordering::Equal
                        },
                        cancel,
                    )?;
                } else {
                    sorted.sort_by(|&a, &b| {
                        for (oi, item) in ord_items.iter().enumerate() {
                            let ord =
                                compare_key(&order_vals[oi][a], &order_vals[oi][b], item, dict);
                            if ord != std::cmp::Ordering::Equal {
                                return ord;
                            }
                        }
                        std::cmp::Ordering::Equal
                    });
                }
            }
            let m = sorted.len();
            if m == 0 {
                continue;
            }
            // Peer groups over the window ORDER BY keys.
            let mut peer_start = vec![0usize; m];
            let mut peer_end = vec![0usize; m];
            {
                let mut s = 0usize;
                while s < m {
                    if s & (CHUNK_ROWS - 1) == 0 {
                        check_token(cancel)?;
                    }
                    let mut e = s + 1;
                    while e < m
                        && order_vals.iter().enumerate().all(|(oi, _)| {
                            compare_values(
                                &order_vals[oi][sorted[e]],
                                &order_vals[oi][sorted[s]],
                                dict,
                            ) == std::cmp::Ordering::Equal
                        })
                    {
                        e += 1;
                    }
                    for k in s..e {
                        peer_start[k] = s;
                        peer_end[k] = e - 1;
                    }
                    s = e;
                }
            }
            // Raw (possibly out-of-range) frame bounds per sorted position.
            let frame_raw = |i: usize| -> (i64, i64) {
                let mi = m as i64;
                let ii = i as i64;
                match &def.frame {
                    None => {
                        if def.order_by.is_empty() {
                            (0, mi - 1)
                        } else {
                            (0, peer_end.get(i).copied().unwrap_or(m - 1) as i64)
                        }
                    }
                    Some(fr) if fr.rows => {
                        let start = match fr.start {
                            FrameBound::UnboundedPreceding => 0,
                            FrameBound::Preceding(k) => ii - k as i64,
                            FrameBound::CurrentRow => ii,
                            FrameBound::Following(k) => ii + k as i64,
                            FrameBound::UnboundedFollowing => mi,
                        };
                        let end = match fr.end {
                            FrameBound::UnboundedPreceding => -1,
                            FrameBound::Preceding(k) => ii - k as i64,
                            FrameBound::CurrentRow => ii,
                            FrameBound::Following(k) => ii + k as i64,
                            FrameBound::UnboundedFollowing => mi - 1,
                        };
                        (start, end)
                    }
                    Some(fr) => {
                        let start = match fr.start {
                            FrameBound::UnboundedPreceding => 0,
                            FrameBound::CurrentRow => {
                                peer_start.get(i).copied().unwrap_or(0) as i64
                            }
                            _ => 0,
                        };
                        let end = match fr.end {
                            FrameBound::CurrentRow => {
                                peer_end.get(i).copied().unwrap_or(m - 1) as i64
                            }
                            FrameBound::UnboundedFollowing => mi - 1,
                            _ => mi - 1,
                        };
                        (start, end)
                    }
                }
            };
            let frame_range = |i: usize| -> Option<(usize, usize)> {
                let (l, r) = frame_raw(i);
                if l > r || r < 0 || l >= m as i64 {
                    return None;
                }
                Some((l.max(0) as usize, r.min(m as i64 - 1) as usize))
            };

            match &def.func {
                WindowFunc::RowNumber => {
                    for (pos, &row) in sorted.iter().enumerate() {
                        if pos & (CHUNK_ROWS - 1) == 0 {
                            check_token(cancel)?;
                        }
                        result[row] = Value::Long(pos as i64 + 1);
                    }
                }
                WindowFunc::Rank | WindowFunc::DenseRank => {
                    let mut dense: i64 = 0;
                    let mut s = 0usize;
                    while s < m {
                        if s & (CHUNK_ROWS - 1) == 0 {
                            check_token(cancel)?;
                        }
                        dense += 1;
                        let v = if matches!(def.func, WindowFunc::Rank) {
                            Value::Long(s as i64 + 1)
                        } else {
                            Value::Long(dense)
                        };
                        let e = peer_end.get(s).copied().unwrap_or(m - 1);
                        for k in s..=e {
                            result[sorted[k]] = v.clone();
                        }
                        s = e + 1;
                    }
                }
                WindowFunc::Lag | WindowFunc::Lead => {
                    let is_lag = matches!(def.func, WindowFunc::Lag);
                    for (pos, &row) in sorted.iter().enumerate() {
                        if pos & (CHUNK_ROWS - 1) == 0 {
                            check_token(cancel)?;
                        }
                        // i128: see the identity-path lag/lead note.
                        let target: i128 = if is_lag {
                            pos as i128 - def.offset as i128
                        } else {
                            pos as i128 + def.offset as i128
                        };
                        if target >= 0 && target < m as i128 {
                            result[row] = arg_vals[sorted[target as usize]].clone();
                        } else if let Some(dv) = &default_vals {
                            result[row] = dv[row].clone();
                        } else {
                            result[row] = Value::Null;
                        }
                    }
                }
                WindowFunc::FirstValue => {
                    for (pos, &row) in sorted.iter().enumerate() {
                        if pos & (CHUNK_ROWS - 1) == 0 {
                            check_token(cancel)?;
                        }
                        result[row] = match frame_range(pos) {
                            Some((l, _)) => arg_vals[sorted[l]].clone(),
                            None => Value::Null,
                        };
                    }
                }
                WindowFunc::LastValue => {
                    for (pos, &row) in sorted.iter().enumerate() {
                        if pos & (CHUNK_ROWS - 1) == 0 {
                            check_token(cancel)?;
                        }
                        result[row] = match frame_range(pos) {
                            Some((_, r)) => arg_vals[sorted[r]].clone(),
                            None => Value::Null,
                        };
                    }
                }
                WindowFunc::Agg(func) => match func {
                    AggFunc::Count => {
                        if def.star {
                            for (pos, &row) in sorted.iter().enumerate() {
                                if pos & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                let len = match frame_range(pos) {
                                    Some((l, r)) => r - l + 1,
                                    None => 0,
                                };
                                result[row] = Value::Long(len as i64);
                            }
                        } else {
                            let mut pref = vec![0u64; m + 1];
                            for (i, &row) in sorted.iter().enumerate() {
                                if i & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                pref[i + 1] = pref[i] + if arg_vals[row].is_null() { 0 } else { 1 };
                            }
                            for (pos, &row) in sorted.iter().enumerate() {
                                if pos & (CHUNK_ROWS - 1) == 0 {
                                    check_token(cancel)?;
                                }
                                let c = match frame_range(pos) {
                                    Some((l, r)) => pref[r + 1] - pref[l],
                                    None => 0,
                                };
                                result[row] = Value::Long(c as i64);
                            }
                        }
                    }
                    AggFunc::Sum if matches!(def.ty, SqlType::Float | SqlType::Real) => {
                        let mut pref = vec![0f64; m + 1];
                        let mut cnt = vec![0u64; m + 1];
                        for (i, &row) in sorted.iter().enumerate() {
                            if i & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            let (v, c) = match &arg_vals[row] {
                                Value::Float(f) => (*f, 1u64),
                                Value::Long(x) => (*x as f64, 1u64),
                                _ => (0.0, 0u64),
                            };
                            pref[i + 1] = pref[i] + v;
                            cnt[i + 1] = cnt[i] + c;
                        }
                        for (pos, &row) in sorted.iter().enumerate() {
                            if pos & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            result[row] = match frame_range(pos) {
                                Some((l, r)) if cnt[r + 1] - cnt[l] > 0 => {
                                    Value::Float(pref[r + 1] - pref[l])
                                }
                                _ => Value::Null,
                            };
                        }
                    }
                    AggFunc::Sum => {
                        let mut pref = vec![0i128; m + 1];
                        let mut cnt = vec![0u64; m + 1];
                        for (i, &row) in sorted.iter().enumerate() {
                            if i & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            let (v, c) = match &arg_vals[row] {
                                Value::Long(x) => (i128::from(*x), 1u64),
                                Value::Float(f) => (*f as i128, 1u64),
                                _ => (0i128, 0u64),
                            };
                            pref[i + 1] = pref[i] + v;
                            cnt[i + 1] = cnt[i] + c;
                        }
                        for (pos, &row) in sorted.iter().enumerate() {
                            if pos & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            result[row] = match frame_range(pos) {
                                Some((l, r)) if cnt[r + 1] - cnt[l] > 0 => {
                                    let s = pref[r + 1] - pref[l];
                                    Value::Long(i64::try_from(s).unwrap_or(if s > 0 {
                                        i64::MAX
                                    } else {
                                        i64::MIN
                                    }))
                                }
                                _ => Value::Null,
                            };
                        }
                    }
                    AggFunc::Avg => {
                        let mut pref = vec![0f64; m + 1];
                        let mut cnt = vec![0u64; m + 1];
                        for (i, &row) in sorted.iter().enumerate() {
                            if i & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            let (v, c) = match &arg_vals[row] {
                                Value::Float(f) => (*f, 1u64),
                                Value::Long(x) => (*x as f64, 1u64),
                                _ => (0.0, 0u64),
                            };
                            pref[i + 1] = pref[i] + v;
                            cnt[i + 1] = cnt[i] + c;
                        }
                        for (pos, &row) in sorted.iter().enumerate() {
                            if pos & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            result[row] = match frame_range(pos) {
                                Some((l, r)) => {
                                    let c = cnt[r + 1] - cnt[l];
                                    if c > 0 {
                                        Value::Float((pref[r + 1] - pref[l]) / c as f64)
                                    } else {
                                        Value::Null
                                    }
                                }
                                None => Value::Null,
                            };
                        }
                    }
                    AggFunc::Min | AggFunc::Max => {
                        let want_min = matches!(func, AggFunc::Min);
                        let mut deque: std::collections::VecDeque<usize> =
                            std::collections::VecDeque::new();
                        let mut inserted: i64 = 0;
                        for pos in 0..m {
                            if pos & (CHUNK_ROWS - 1) == 0 {
                                check_token(cancel)?;
                            }
                            let (_, raw_r) = frame_raw(pos);
                            let raw_r = raw_r.min(m as i64 - 1);
                            if raw_r >= inserted {
                                while inserted <= raw_r {
                                    let p = inserted as usize;
                                    let v = &arg_vals[sorted[p]];
                                    if !v.is_null() {
                                        while let Some(&back) = deque.back() {
                                            let bv = &arg_vals[sorted[back]];
                                            let ord = compare_values(bv, v, dict);
                                            let worse = if want_min {
                                                ord == std::cmp::Ordering::Greater
                                            } else {
                                                ord == std::cmp::Ordering::Less
                                            };
                                            if worse {
                                                deque.pop_back();
                                            } else {
                                                break;
                                            }
                                        }
                                        deque.push_back(p);
                                    }
                                    inserted += 1;
                                }
                            }
                            let row = sorted[pos];
                            result[row] = match frame_range(pos) {
                                Some((l, _)) => {
                                    while matches!(deque.front(), Some(&f) if f < l) {
                                        deque.pop_front();
                                    }
                                    match deque.front() {
                                        Some(&f) if f >= l => arg_vals[sorted[f]].clone(),
                                        _ => Value::Null,
                                    }
                                }
                                None => Value::Null,
                            };
                        }
                    }
                    other => {
                        return Err(Error::Unsupported(format!(
                            "window aggregate {}",
                            other.as_str()
                        )));
                    }
                },
            }
            let _ = &peer_start;
        }
        out_cols.push(relcol_from_values(&result, def.ty));
    }
    Ok(out_cols)
}

fn execute_with_windows(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let prof = exec_profile_enabled();
    let t_mat = prof.then(std::time::Instant::now);
    let mut rel = materialize_base_relation(engine, plan, dict, now_ns, stats)?;
    let mat_ms = t_mat.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3);
    let base_width = rel.cols.len();
    let t_win = prof.then(std::time::Instant::now);
    let win_cols = compute_window_columns(plan, &rel, dict_ref, now_ns, stats.cancel_token())?;
    let win_ms = t_win.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3);
    rel.cols.extend(win_cols);
    let mut out = plan.clone();
    out.where_expr = None;
    out.columns.extend(
        plan.windows
            .iter()
            .enumerate()
            .map(|(id, def)| CombinedColumn {
                qualifier: String::new(),
                underlying: None,
                name: format!("__window_{id}"),
                ty: def.ty,
            }),
    );
    for item in &mut out.projection {
        let e = item.expr.clone();
        item.expr = rewrite_expr_nodes(&e, &|node| match node {
            Expr::Window { id, ty } => Some(Expr::Column {
                idx: base_width + id,
                name: format!("__window_{id}"),
                ty: *ty,
            }),
            _ => None,
        });
    }
    for item in &mut out.order_by {
        let e = item.expr.clone();
        item.expr = rewrite_expr_nodes(&e, &|node| match node {
            Expr::Window { id, ty } => Some(Expr::Column {
                idx: base_width + id,
                name: format!("__window_{id}"),
                ty: *ty,
            }),
            _ => None,
        });
    }
    out.windows = Vec::new();
    let t_fin = prof.then(std::time::Instant::now);
    let rs = run_plan_over_relation(&out, &rel, dict, now_ns, stats.cancel_token())?;
    if prof {
        eprintln!(
            "[exec-profile] windows rows={} mat_ms={mat_ms:.3} win_ms={win_ms:.3} fin_ms={:.3}",
            rel.len,
            t_fin.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3)
        );
    }
    Ok(rs)
}

fn bucket_start_ns(ts: i64, interval: i64, anchor: i64) -> i64 {
    anchor.saturating_add(
        ts.saturating_sub(anchor)
            .div_euclid(interval)
            .saturating_mul(interval),
    )
}

/// LINEAR-fill interpolation between two `Numeric` anchors (task
/// N3: `sum(bigint)`/numeric aggregates return `Numeric`, so they
/// must interpolate like `Long` aggregates did). Exact i128
/// coefficient arithmetic at the anchors' common scale when it
/// fits — the same half-away adjustment as the `Long` arm —
/// otherwise exact `Decimal` arithmetic rounded to that scale.
/// `None` when the `Decimal` ops overflow (caller then holds the
/// previous anchor).
fn interp_decimal_fill(a: &Decimal, b: &Decimal, step: i128, total: i128) -> Option<Decimal> {
    let s = a.scale().max(b.scale());
    if let (Some(ai), Some(bi)) = (a.coeff_i128_at_scale(s), b.coeff_i128_at_scale(s)) {
        let adj = div_round_i128(bi.checked_sub(ai)?.checked_mul(step)?, total);
        return Some(Decimal::from_coeff16(ai.checked_add(adj)?, s));
    }
    let delta = b
        .sub(a)
        .ok()?
        .mul(&Decimal::from_i128(step))
        .ok()?
        .div(&Decimal::from_i128(total))
        .ok()?;
    Some(a.add(&delta).ok()?.round(s))
}

fn div_round_i128(num: i128, den: i128) -> i128 {
    if den <= 0 {
        return 0;
    }
    if num >= 0 {
        (num + den / 2) / den
    } else {
        -((-num + den / 2) / den)
    }
}

/// Apply `FILL` semantics to synthetic SAMPLE BY rows
/// (`[bucket, keys..., aggregates...]`).
fn apply_sample_fill(
    rows: Vec<Vec<Value>>,
    sample: &SamplePlan,
    aggregates: &[AggregateDef],
    dict: &SymSnapshot,
) -> Result<Vec<Vec<Value>>> {
    if matches!(sample.fill, FillSpec::None) || rows.is_empty() {
        return Ok(rows);
    }
    let nkeys = sample.key_cols.len();
    let agg_off = 1 + nkeys;
    let mut group_order: Vec<Vec<KeyVal>> = Vec::new();
    let mut groups: HashMap<Vec<KeyVal>, Vec<Vec<Value>>> = HashMap::new();
    for row in rows {
        let key: Vec<KeyVal> = row
            .get(1..agg_off)
            .unwrap_or(&[])
            .iter()
            .map(KeyVal::of)
            .collect();
        if !groups.contains_key(&key) {
            group_order.push(key.clone());
        }
        groups.entry(key).or_default().push(row);
    }
    let mut out: Vec<Vec<Value>> = Vec::new();
    for key in &group_order {
        let mut grows = groups.remove(key).unwrap_or_default();
        grows.sort_by(|a, b| {
            compare_values(
                a.first().unwrap_or(&Value::Null),
                b.first().unwrap_or(&Value::Null),
                dict,
            )
        });
        if grows.is_empty() {
            continue;
        }
        let key_vals: Vec<Value> = grows[0].get(1..agg_off).unwrap_or(&[]).to_vec();
        let first_ts = value_to_ts(grows[0].first().unwrap_or(&Value::Null)).unwrap_or(i64::MIN);
        let last_ts =
            value_to_ts(grows[grows.len() - 1].first().unwrap_or(&Value::Null)).unwrap_or(i64::MIN);
        let total_steps = (last_ts as i128 - first_ts as i128) / sample.interval_ns as i128 + 1;
        if total_steps > 5_000_000 {
            return Err(Error::Unsupported(
                "SAMPLE BY FILL would generate more than 5000000 buckets".to_string(),
            ));
        }
        let make_row = |bucket: i64, agg_vals: Vec<Value>| -> Vec<Value> {
            let mut r = vec![Value::Timestamp(bucket)];
            r.extend(key_vals.iter().cloned());
            r.extend(agg_vals);
            r
        };
        // LINEAR anchors: per aggregate column, the observed values
        // that may anchor interpolation — numeric and non-NULL (a
        // NULL aggregate, e.g. avg over an all-NULL bucket, means
        // "no measurement": interpolation skips over it to the
        // nearest measured buckets instead of treating NULL as a
        // number).  With an anchor on only one side the value is
        // held constant; with none (all-NULL or non-numeric column)
        // the fill falls back to the previous row's value.  See
        // README's FILL description.
        let linear_anchors: Vec<Vec<(i64, Value)>> = (0..aggregates.len())
            .map(|j| {
                grows
                    .iter()
                    .filter_map(|row| {
                        let v = row.get(agg_off + j)?.clone();
                        let numeric = match &v {
                            Value::Long(_) => true,
                            Value::Float(f) => !f.is_nan(),
                            // Task N3: bigint/numeric aggregates now
                            // return `Numeric`; they anchor LINEAR
                            // fill like `Long` did.
                            Value::Numeric(d) => !d.is_special(),
                            _ => false,
                        };
                        numeric.then(|| {
                            (
                                value_to_ts(row.first().unwrap_or(&Value::Null))
                                    .unwrap_or(i64::MIN),
                                v,
                            )
                        })
                    })
                    .collect()
            })
            .collect();
        let fill_agg = |prev: &[Value],
                        _next: &[Value],
                        _step: i128,
                        _total: i128,
                        bucket: i64|
         -> Vec<Value> {
            match &sample.fill {
                FillSpec::Null => aggregates
                    .iter()
                    .map(|d| {
                        if d.func == AggFunc::Count {
                            Value::Long(0)
                        } else {
                            Value::Null
                        }
                    })
                    .collect(),
                FillSpec::Const(v) => aggregates
                    .iter()
                    .map(|d| {
                        if d.func == AggFunc::Count {
                            Value::Long(0)
                        } else {
                            v.clone()
                        }
                    })
                    .collect(),
                FillSpec::Prev => prev.to_vec(),
                FillSpec::Linear => aggregates
                    .iter()
                    .enumerate()
                    .map(|(j, _)| {
                        let pv = prev.get(j).cloned().unwrap_or(Value::Null);
                        let anchors = &linear_anchors[j];
                        let prev_anchor = anchors.iter().rev().find(|(ab, _)| *ab < bucket);
                        let next_anchor = anchors.iter().find(|(ab, _)| *ab > bucket);
                        match (prev_anchor, next_anchor) {
                            (Some((pa_b, pa_v)), Some((na_b, na_v))) => {
                                let step_a = (i128::from(bucket) - i128::from(*pa_b))
                                    / i128::from(sample.interval_ns);
                                let total_a = (i128::from(*na_b) - i128::from(*pa_b))
                                    / i128::from(sample.interval_ns);
                                match (pa_v, na_v) {
                                    (Value::Long(a), Value::Long(b)) => {
                                        let adj = div_round_i128(
                                            (*b as i128 - *a as i128) * step_a,
                                            total_a,
                                        );
                                        let s = *a as i128 + adj;
                                        Value::Long(i64::try_from(s).unwrap_or(if s > 0 {
                                            i64::MAX
                                        } else {
                                            i64::MIN
                                        }))
                                    }
                                    (Value::Float(a), Value::Float(b)) => Value::Float(
                                        a + (b - a) * (step_a as f64) / (total_a as f64),
                                    ),
                                    (Value::Long(a), Value::Float(b)) => Value::Float(
                                        *a as f64
                                            + (b - *a as f64) * (step_a as f64) / (total_a as f64),
                                    ),
                                    (Value::Float(a), Value::Long(b)) => Value::Float(
                                        a + (*b as f64 - a) * (step_a as f64) / (total_a as f64),
                                    ),
                                    (Value::Numeric(a), Value::Numeric(b)) => {
                                        interp_decimal_fill(a, b, step_a, total_a)
                                            .map(Value::Numeric)
                                            .unwrap_or_else(|| pa_v.clone())
                                    }
                                    (Value::Long(a), Value::Numeric(b)) => interp_decimal_fill(
                                        &Decimal::from_i64(*a),
                                        b,
                                        step_a,
                                        total_a,
                                    )
                                    .map(Value::Numeric)
                                    .unwrap_or_else(|| pa_v.clone()),
                                    (Value::Numeric(a), Value::Long(b)) => interp_decimal_fill(
                                        a,
                                        &Decimal::from_i64(*b),
                                        step_a,
                                        total_a,
                                    )
                                    .map(Value::Numeric)
                                    .unwrap_or_else(|| pa_v.clone()),
                                    (Value::Float(a), Value::Numeric(b)) => Value::Float(
                                        a + (b.to_f64() - a) * (step_a as f64) / (total_a as f64),
                                    ),
                                    (Value::Numeric(a), Value::Float(b)) => Value::Float(
                                        a.to_f64()
                                            + (b - a.to_f64()) * (step_a as f64) / (total_a as f64),
                                    ),
                                    _ => pa_v.clone(),
                                }
                            }
                            (Some((_, pa_v)), None) => pa_v.clone(),
                            (None, Some((_, na_v))) => na_v.clone(),
                            (None, None) => pv,
                        }
                    })
                    .collect(),
                FillSpec::None => Vec::new(),
            }
        };
        for seg in 0..grows.len() {
            if seg > 0 {
                let prev_row = &grows[seg - 1];
                let next_row = &grows[seg];
                let pb = value_to_ts(prev_row.first().unwrap_or(&Value::Null)).unwrap_or(i64::MIN);
                let nb = value_to_ts(next_row.first().unwrap_or(&Value::Null)).unwrap_or(i64::MIN);
                let total = ((nb as i128 - pb as i128) / sample.interval_ns as i128).max(0);
                let prev_agg: Vec<Value> = prev_row.get(agg_off..).unwrap_or(&[]).to_vec();
                let next_agg: Vec<Value> = next_row.get(agg_off..).unwrap_or(&[]).to_vec();
                let mut s: i128 = 1;
                while s < total {
                    let b = pb.saturating_add((s as i64).saturating_mul(sample.interval_ns));
                    out.push(make_row(b, fill_agg(&prev_agg, &next_agg, s, total, b)));
                    s += 1;
                }
            }
            out.push(grows[seg].clone());
        }
    }
    Ok(out)
}

/// Build the synthetic SAMPLE BY aggregate plan pieces: bucket
/// expression (over the appended bucket column at `bucket_idx`), the
/// synthetic `group_by` ([bucket, key cols...]) and the output plan
/// (projection/order/having with the ts column replaced by the bucket).
fn sample_synthetic_parts(
    plan: &SelectPlan,
    sample: &SamplePlan,
    bucket_idx: usize,
) -> (String, Expr, Vec<Expr>, SelectPlan) {
    let ts_name = plan
        .columns
        .get(sample.ts_idx)
        .map(|c| c.name.clone())
        .unwrap_or_else(|| "ts".to_string());
    let bucket_expr = Expr::Column {
        idx: bucket_idx,
        name: ts_name.clone(),
        ty: SqlType::Timestamp,
    };
    let replace_ts = |e: &Expr| -> Expr {
        rewrite_expr_nodes(e, &|node| match node {
            Expr::Column { idx, .. } if *idx == sample.ts_idx => Some(bucket_expr.clone()),
            _ => None,
        })
    };
    let mut group_by: Vec<Expr> = vec![bucket_expr.clone()];
    for &ci in &sample.key_cols {
        if let Some(col) = plan.columns.get(ci) {
            group_by.push(Expr::Column {
                idx: ci,
                name: col.name.clone(),
                ty: col.ty,
            });
        }
    }
    let mut out_plan = plan.clone();
    out_plan.where_expr = None;
    out_plan.group_by = group_by.clone();
    out_plan.columns.push(CombinedColumn {
        qualifier: String::new(),
        underlying: None,
        name: ts_name.clone(),
        ty: SqlType::Timestamp,
    });
    for item in &mut out_plan.projection {
        let e = item.expr.clone();
        item.expr = replace_ts(&e);
    }
    for item in &mut out_plan.order_by {
        let e = item.expr.clone();
        item.expr = replace_ts(&e);
    }
    if let Some(h) = &out_plan.having {
        let h2 = replace_ts(h);
        out_plan.having = Some(h2);
    }
    out_plan.sample_by = None;
    out_plan.windows = Vec::new();
    (ts_name, bucket_expr, group_by, out_plan)
}

/// Shared SAMPLE BY tail: HAVING filter (observed groups, before
/// FILL), FILL expansion, default bucket/key ordering, projection and
/// ORDER BY/LIMIT evaluation. `rows` are synthetic
/// `[bucket, keys..., aggregates...]` rows.
#[allow(clippy::too_many_arguments)]
fn finish_sample_by(
    plan: &SelectPlan,
    sample: &SamplePlan,
    group_by: &[Expr],
    out_plan: &SelectPlan,
    rows: Vec<Vec<Value>>,
    dict_ref: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<ResultSet> {
    check_token(cancel)?;
    let nkey = group_by.len();
    let mut observed: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
    for (ri, row) in rows.into_iter().enumerate() {
        if ri & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        if let Some(having) = &out_plan.having {
            // Borrow segments instead of cloning both per row.
            let klen = nkey.min(row.len());
            let agg_values: &[Value] = if row.len() >= nkey { &row[nkey..] } else { &[] };
            let verdict =
                eval_group_expr(having, group_by, &row[..klen], agg_values, dict_ref, now_ns)?;
            if !matches!(verdict, Value::Bool(true)) {
                continue;
            }
        }
        observed.push(row);
    }
    let rows = apply_sample_fill(observed, sample, &plan.aggregates, dict_ref)?;
    let mut filled_rows = rows;
    if plan.order_by.is_empty() {
        // SAMPLE BY default order: bucket, then group keys. With a
        // token, cancellable merge sort over a row permutation.
        let cmp_filled = |a: &Vec<Value>, b: &Vec<Value>| {
            for pos in 0..nkey {
                let ord = compare_values(
                    a.get(pos).unwrap_or(&Value::Null),
                    b.get(pos).unwrap_or(&Value::Null),
                    dict_ref,
                );
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        };
        if cancel.is_some() {
            let mut perm: Vec<u32> = (0..filled_rows.len() as u32).collect();
            merge_sort_cancellable(
                &mut perm,
                |&a, &b| cmp_filled(&filled_rows[a as usize], &filled_rows[b as usize]),
                cancel,
            )?;
            let mut taken: Vec<Option<Vec<Value>>> = std::mem::take(&mut filled_rows)
                .into_iter()
                .map(Some)
                .collect();
            filled_rows = perm
                .iter()
                .map(|&i| taken[i as usize].take().unwrap_or_default())
                .collect();
        } else {
            filled_rows.sort_by(|a, b| cmp_filled(a, b));
        }
    }
    // Fast path (Phase 7c Q9all): when every projection / ORDER BY
    // item resolves directly to a group key or aggregate slot,
    // precompute the resolvers once — `eval_group_expr` otherwise
    // re-searches `group_by` by Expr equality for every item of
    // every row (millions at 1B scale) — and move the row segments
    // instead of cloning them.
    #[derive(Clone, Copy)]
    enum GroupRef {
        Key(usize),
        Agg(usize),
    }
    fn resolve_group_ref(expr: &Expr, group_by: &[Expr]) -> Option<GroupRef> {
        if let Some(pos) = group_by.iter().position(|g| g == expr) {
            return Some(GroupRef::Key(pos));
        }
        match expr {
            Expr::Aggregate { id, .. } => Some(GroupRef::Agg(*id)),
            _ => None,
        }
    }
    let proj_refs: Option<Vec<GroupRef>> = out_plan
        .projection
        .iter()
        .map(|item| resolve_group_ref(&item.expr, group_by))
        .collect();
    let order_refs: Option<Vec<GroupRef>> = out_plan
        .order_by
        .iter()
        .map(|item| resolve_group_ref(&item.expr, group_by))
        .collect();
    let mut entries: Vec<Entry> = Vec::with_capacity(filled_rows.len());
    for (ri, row) in filled_rows.into_iter().enumerate() {
        if ri & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        if let (Some(prefs), Some(orefs)) = (&proj_refs, &order_refs) {
            let mut row_iter = row.into_iter();
            let key_values: Vec<Value> = row_iter.by_ref().take(nkey).collect();
            let agg_values: Vec<Value> = row_iter.collect();
            let pick = |refs: &[GroupRef]| -> Vec<Value> {
                refs.iter()
                    .map(|r| match r {
                        GroupRef::Key(i) => key_values.get(*i).cloned().unwrap_or(Value::Null),
                        GroupRef::Agg(id) => agg_values.get(*id).cloned().unwrap_or(Value::Null),
                    })
                    .collect()
            };
            entries.push(Entry {
                values: pick(prefs),
                keys: pick(orefs),
            });
            continue;
        }
        let key_values: Vec<Value> = row.iter().take(nkey).cloned().collect();
        let agg_values: Vec<Value> = row.iter().skip(nkey).cloned().collect();
        let mut values = Vec::with_capacity(out_plan.projection.len());
        for item in &out_plan.projection {
            values.push(eval_group_expr(
                &item.expr,
                group_by,
                &key_values,
                &agg_values,
                dict_ref,
                now_ns,
            )?);
        }
        let mut keys = Vec::with_capacity(out_plan.order_by.len());
        for item in &out_plan.order_by {
            keys.push(eval_group_expr(
                &item.expr,
                group_by,
                &key_values,
                &agg_values,
                dict_ref,
                now_ns,
            )?);
        }
        entries.push(Entry { values, keys });
    }
    if out_plan.distinct {
        entries = apply_distinct(entries);
    }
    sort_entries(&mut entries, &out_plan.order_by, dict_ref, cancel)?;
    check_token(cancel)?;
    let entries = apply_offset_limit(entries, out_plan.offset, out_plan.limit);
    entries_to_result_set(out_plan, entries)
}

/// Direct typed-slice aggregate over one bucket run (Phase 7c
/// Q9all): mirrors `fused_acc_update` + `finalize_acc` semantics
/// exactly (same null sentinels, same float→i128 error propagation,
/// same fallthroughs for bool/symbol args), but the dispatch happens
/// once per (aggregate, run) instead of once per row.
fn parted_direct_agg(
    def: &AggregateDef,
    arg_ty: Option<SqlType>,
    slice: Option<&ColumnSlice<'_>>,
    range: &std::ops::Range<usize>,
) -> Result<Value> {
    enum RunView<'a> {
        F(&'a [f64]),
        I(&'a [i64], i64),
        S(&'a [i16]),
        I32(&'a [i32]),
        R(&'a [f32]),
        B(&'a [u8]),
        Sym(&'a [u32]),
        None,
    }
    fn sub<'a, T>(v: &'a [T], range: &std::ops::Range<usize>) -> &'a [T] {
        v.get(range.start..range.end).unwrap_or(&[])
    }
    let view = match slice {
        None => RunView::None,
        Some(ColumnSlice::Float(v)) => RunView::F(sub(v, range)),
        Some(ColumnSlice::Long(v)) => RunView::I(sub(v, range), LONG_NULL),
        Some(ColumnSlice::Timestamp(v)) => RunView::I(sub(v, range), i64::MIN),
        Some(ColumnSlice::Bool(v)) => RunView::B(sub(v, range)),
        Some(ColumnSlice::Symbol(v)) => RunView::Sym(sub(v, range)),
        Some(ColumnSlice::Short(v)) => RunView::S(sub(v, range)),
        Some(ColumnSlice::Int(v)) => RunView::I32(sub(v, range)),
        Some(ColumnSlice::Real(v)) => RunView::R(sub(v, range)),
        Some(ColumnSlice::Numeric8 { .. }) | Some(ColumnSlice::Numeric16 { .. }) => RunView::None,
    };
    let run_len = range.end.saturating_sub(range.start);
    match def.func {
        AggFunc::Count => {
            let n: u64 = match &view {
                RunView::None | RunView::B(_) => run_len as u64,
                RunView::F(v) => v.iter().filter(|x| !x.is_nan()).count() as u64,
                RunView::R(v) => v.iter().filter(|x| !x.is_nan()).count() as u64,
                RunView::I(v, null) => v.iter().filter(|x| *x != null).count() as u64,
                RunView::S(v) => v.iter().filter(|x| **x != SHORT_NULL).count() as u64,
                RunView::I32(v) => v.iter().filter(|x| **x != INT_NULL).count() as u64,
                RunView::Sym(v) => v.iter().filter(|x| **x != SYMBOL_NULL).count() as u64,
            };
            finalize_acc(&Acc::Count(n), def)
        }
        AggFunc::Sum | AggFunc::Avg => {
            let float_target = if def.func == AggFunc::Sum {
                matches!(def.ty, SqlType::Float | SqlType::Real)
            } else {
                matches!(arg_ty, Some(SqlType::Float) | Some(SqlType::Real))
            };
            if float_target {
                let (mut sum, mut n) = (0f64, 0u64);
                match &view {
                    RunView::F(v) => {
                        for &x in *v {
                            if !x.is_nan() {
                                sum += x;
                                n += 1;
                            }
                        }
                    }
                    RunView::R(v) => {
                        for &x in *v {
                            if !x.is_nan() {
                                sum += f64::from(x);
                                n += 1;
                            }
                        }
                    }
                    RunView::I(v, null) => {
                        for &x in *v {
                            if x != *null {
                                sum += x as f64;
                                n += 1;
                            }
                        }
                    }
                    RunView::S(v) => {
                        for &x in *v {
                            if x != SHORT_NULL {
                                sum += f64::from(x);
                                n += 1;
                            }
                        }
                    }
                    RunView::I32(v) => {
                        for &x in *v {
                            if x != INT_NULL {
                                sum += f64::from(x);
                                n += 1;
                            }
                        }
                    }
                    _ => {}
                }
                if def.func == AggFunc::Sum {
                    finalize_acc(&Acc::SumFloat(sum, n), def)
                } else {
                    finalize_acc(&Acc::AvgFloat(sum, n), def)
                }
            } else {
                let (mut sum, mut n) = (0i128, 0u64);
                match &view {
                    RunView::I(v, null) => {
                        for &x in *v {
                            if x != *null {
                                sum += i128::from(x);
                                n += 1;
                            }
                        }
                    }
                    RunView::S(v) => {
                        for &x in *v {
                            if x != SHORT_NULL {
                                sum += i128::from(x);
                                n += 1;
                            }
                        }
                    }
                    RunView::I32(v) => {
                        for &x in *v {
                            if x != INT_NULL {
                                sum += i128::from(x);
                                n += 1;
                            }
                        }
                    }
                    RunView::F(v) => {
                        for &x in *v {
                            if !x.is_nan() {
                                sum += float_value_to_i128(x)?;
                                n += 1;
                            }
                        }
                    }
                    _ => {}
                }
                if def.func == AggFunc::Sum {
                    finalize_acc(&Acc::SumLong(sum, n), def)
                } else {
                    finalize_acc(&Acc::AvgLong(sum, n), def)
                }
            }
        }
        AggFunc::Min | AggFunc::Max => {
            let is_max = def.func == AggFunc::Max;
            if matches!(def.ty, SqlType::Float | SqlType::Real) {
                let mut best: Option<f64> = None;
                let mut consider = |x: f64| {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if is_max {
                                x > cur
                            } else {
                                x < cur
                            }
                        }
                    };
                    if replace {
                        best = Some(x);
                    }
                };
                match &view {
                    RunView::F(v) => {
                        for &x in *v {
                            if !x.is_nan() {
                                consider(x);
                            }
                        }
                    }
                    RunView::I(v, null) => {
                        for &x in *v {
                            if x != *null {
                                consider(x as f64);
                            }
                        }
                    }
                    RunView::R(v) => {
                        for &x in *v {
                            if !x.is_nan() {
                                consider(f64::from(x));
                            }
                        }
                    }
                    RunView::S(v) => {
                        for &x in *v {
                            if x != SHORT_NULL {
                                consider(f64::from(x));
                            }
                        }
                    }
                    RunView::I32(v) => {
                        for &x in *v {
                            if x != INT_NULL {
                                consider(f64::from(x));
                            }
                        }
                    }
                    _ => {}
                }
                finalize_acc(&Acc::MinMaxF(best, is_max), def)
            } else if def.ty == SqlType::Bool {
                let mut best: Option<u8> = None;
                if let RunView::B(v) = &view {
                    for &x in *v {
                        let x = u8::from(x != 0);
                        let replace = match best {
                            None => true,
                            Some(cur) => {
                                if is_max {
                                    x > cur
                                } else {
                                    x < cur
                                }
                            }
                        };
                        if replace {
                            best = Some(x);
                        }
                    }
                }
                finalize_acc(&Acc::MinMaxB(best, is_max), def)
            } else {
                let mut best: Option<i64> = None;
                match &view {
                    RunView::I(v, null) => {
                        for &x in *v {
                            if x != *null {
                                merge_best_i(&mut best, is_max, Some(x));
                            }
                        }
                    }
                    RunView::S(v) => {
                        for &x in *v {
                            if x != SHORT_NULL {
                                merge_best_i(&mut best, is_max, Some(i64::from(x)));
                            }
                        }
                    }
                    RunView::I32(v) => {
                        for &x in *v {
                            if x != INT_NULL {
                                merge_best_i(&mut best, is_max, Some(i64::from(x)));
                            }
                        }
                    }
                    RunView::F(v) => {
                        for &x in *v {
                            if !x.is_nan() {
                                merge_best_i(&mut best, is_max, Some(x as i64));
                            }
                        }
                    }
                    _ => {}
                }
                if def.ty == SqlType::Timestamp {
                    finalize_acc(&Acc::MinMaxTS(best, is_max), def)
                } else {
                    finalize_acc(&Acc::MinMaxI(best, is_max), def)
                }
            }
        }
        _ => Err(internal_err("direct parted SAMPLE BY arg shape changed")),
    }
}

/// Per-column statistics for fused direct parted SAMPLE BY runs:
/// one sequential pass over a run computes everything several
/// aggregates over the same column need (Q9all: avg/min/max over
/// `px`). Float summation is sequential in row order, exactly as
/// [`parted_direct_agg`] does per aggregate, so results are
/// identical. The i128 sum (and truncated int min/max) are only
/// accumulated when some grouped def actually needs them, preserving
/// `parted_direct_agg`'s error propagation (no spurious errors from
/// defs that never convert).
struct ColStats {
    f_sum: f64,
    i128_sum: i128,
    n: u64,
    f_min: Option<f64>,
    f_max: Option<f64>,
    i_min: Option<i64>,
    i_max: Option<i64>,
}

fn col_stats_f(v: &[f64], need_i128: bool) -> Result<ColStats> {
    let (mut f_sum, mut n) = (0.0f64, 0u64);
    let (mut f_min, mut f_max): (Option<f64>, Option<f64>) = (None, None);
    let (mut i128_sum, mut i_min, mut i_max): (i128, Option<i64>, Option<i64>) = (0, None, None);
    if need_i128 {
        for &x in v {
            if !x.is_nan() {
                f_sum += x;
                n += 1;
                i128_sum += float_value_to_i128(x)?;
                let xi = x as i64;
                if i_min.is_none_or(|c| xi < c) {
                    i_min = Some(xi);
                }
                if i_max.is_none_or(|c| xi > c) {
                    i_max = Some(xi);
                }
                if f_min.is_none_or(|c| x < c) {
                    f_min = Some(x);
                }
                if f_max.is_none_or(|c| x > c) {
                    f_max = Some(x);
                }
            }
        }
    } else {
        for &x in v {
            if !x.is_nan() {
                f_sum += x;
                n += 1;
                if f_min.is_none_or(|c| x < c) {
                    f_min = Some(x);
                }
                if f_max.is_none_or(|c| x > c) {
                    f_max = Some(x);
                }
            }
        }
    }
    Ok(ColStats {
        f_sum,
        i128_sum,
        n,
        f_min,
        f_max,
        i_min,
        i_max,
    })
}

fn col_stats_i(v: &[i64], null: i64, need_f: bool) -> ColStats {
    let (mut i128_sum, mut n) = (0i128, 0u64);
    let (mut i_min, mut i_max): (Option<i64>, Option<i64>) = (None, None);
    let mut f_sum = 0.0f64;
    if need_f {
        for &x in v {
            if x != null {
                i128_sum += i128::from(x);
                f_sum += x as f64;
                n += 1;
                if i_min.is_none_or(|c| x < c) {
                    i_min = Some(x);
                }
                if i_max.is_none_or(|c| x > c) {
                    i_max = Some(x);
                }
            }
        }
    } else {
        for &x in v {
            if x != null {
                i128_sum += i128::from(x);
                n += 1;
                if i_min.is_none_or(|c| x < c) {
                    i_min = Some(x);
                }
                if i_max.is_none_or(|c| x > c) {
                    i_max = Some(x);
                }
            }
        }
    }
    // int->float conversion is monotone, so float extremes derive
    // from the int extremes without a second accumulation branch.
    ColStats {
        f_sum,
        i128_sum,
        n,
        f_min: i_min.map(|x| x as f64),
        f_max: i_max.map(|x| x as f64),
        i_min,
        i_max,
    }
}

/// Finalize one def from [`ColStats`], mirroring
/// [`parted_direct_agg`] exactly for F/I views.
fn finalize_from_stats(
    def: &AggregateDef,
    arg_ty: Option<SqlType>,
    st: &ColStats,
) -> Result<Value> {
    match def.func {
        AggFunc::Count => finalize_acc(&Acc::Count(st.n), def),
        AggFunc::Sum | AggFunc::Avg => {
            let float_target = if def.func == AggFunc::Sum {
                def.ty == SqlType::Float
            } else {
                arg_ty == Some(SqlType::Float)
            };
            if float_target {
                if def.func == AggFunc::Sum {
                    finalize_acc(&Acc::SumFloat(st.f_sum, st.n), def)
                } else {
                    finalize_acc(&Acc::AvgFloat(st.f_sum, st.n), def)
                }
            } else if def.func == AggFunc::Sum {
                finalize_acc(&Acc::SumLong(st.i128_sum, st.n), def)
            } else {
                finalize_acc(&Acc::AvgLong(st.i128_sum, st.n), def)
            }
        }
        AggFunc::Min | AggFunc::Max => {
            let is_max = def.func == AggFunc::Max;
            if def.ty == SqlType::Float {
                finalize_acc(
                    &Acc::MinMaxF(if is_max { st.f_max } else { st.f_min }, is_max),
                    def,
                )
            } else if def.ty == SqlType::Timestamp {
                finalize_acc(
                    &Acc::MinMaxTS(if is_max { st.i_max } else { st.i_min }, is_max),
                    def,
                )
            } else {
                finalize_acc(
                    &Acc::MinMaxI(if is_max { st.i_max } else { st.i_min }, is_max),
                    def,
                )
            }
        }
        _ => Err(internal_err("direct parted SAMPLE BY arg shape changed")),
    }
}

/// Whether `def` over an F/I slice needs the i128 accumulation
/// (int-target Sum/Avg, or int-target Min/Max derived from floats).
fn def_needs_i128(def: &AggregateDef, arg_ty: Option<SqlType>, is_float_view: bool) -> bool {
    match def.func {
        AggFunc::Sum => def.ty != SqlType::Float,
        AggFunc::Avg => arg_ty != Some(SqlType::Float),
        AggFunc::Min | AggFunc::Max => is_float_view && def.ty != SqlType::Float,
        _ => false,
    }
}

/// Bucket rows for one parted slice via gallop bucket boundaries +
/// [`parted_direct_agg`] (Phase 7c Q9all): no per-chunk `make_chunk` /
/// `eval_expr` / mask, no per-row fused dispatch. Semantics match
/// the fused path it replaces for the eligible shapes (see
/// `parted_sample_direct_ok`). Defs sharing one F/I column are fused
/// into a single sequential stats pass per run; all other shapes
/// fall back to per-def [`parted_direct_agg`].
fn parted_sample_direct_rows(
    plan: &SelectPlan,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
    ts_all: &[i64],
    range: std::ops::Range<usize>,
    key_value: &Value,
    interval: i64,
) -> Result<Vec<Vec<Value>>> {
    let mut arg_slices: Vec<Option<ColumnSlice<'_>>> = Vec::with_capacity(plan.aggregates.len());
    let mut arg_tys: Vec<Option<SqlType>> = Vec::with_capacity(plan.aggregates.len());
    for def in &plan.aggregates {
        match &def.arg {
            Some(Expr::Column { idx, .. }) => {
                arg_slices.push(Some(source.column_slice(schema, *idx)?));
                arg_tys.push(Some(
                    def.arg.as_ref().map(|a| a.ty()).unwrap_or(SqlType::Null),
                ));
            }
            _ => {
                arg_slices.push(None);
                arg_tys.push(None);
            }
        }
    }
    // Fused groups (computed once, not per bucket run): defs sharing
    // one F/I column share one stats pass per run. Groups with <2
    // members and all other shapes use parted_direct_agg as before.
    // (col_idx, is_float_view, null_sentinel, need_i128, need_f)
    let mut groups: Vec<(usize, bool, i64, bool, bool)> = Vec::new();
    let mut group_of: Vec<Option<usize>> = vec![None; plan.aggregates.len()];
    for (di, def) in plan.aggregates.iter().enumerate() {
        if !matches!(
            def.func,
            AggFunc::Count | AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max
        ) {
            continue;
        }
        if (matches!(def.func, AggFunc::Min | AggFunc::Max)) && def.ty == SqlType::Bool {
            continue;
        }
        let (Some(Expr::Column { idx, .. }), Some(Some(slice_ref))) =
            (&def.arg, arg_slices.get(di))
        else {
            continue;
        };
        let (is_float, null) = match slice_ref {
            ColumnSlice::Float(_) => (true, 0i64),
            ColumnSlice::Long(_) => (false, LONG_NULL),
            ColumnSlice::Timestamp(_) => (false, i64::MIN),
            _ => continue,
        };
        let arg_ty = arg_tys.get(di).copied().flatten();
        let need_i = def_needs_i128(def, arg_ty, is_float);
        let need_f = match def.func {
            AggFunc::Sum => def.ty == SqlType::Float,
            AggFunc::Avg => arg_ty == Some(SqlType::Float),
            AggFunc::Min | AggFunc::Max => def.ty == SqlType::Float,
            _ => false,
        };
        match groups
            .iter_mut()
            .position(|(c, f, _, _, _)| *c == *idx && *f == is_float)
        {
            Some(gi) => {
                groups[gi].3 |= need_i;
                groups[gi].4 |= need_f;
                group_of[di] = Some(gi);
            }
            None => {
                groups.push((*idx, is_float, null, need_i, need_f));
                group_of[di] = Some(groups.len() - 1);
            }
        }
    }
    let mut group_counts: Vec<usize> = vec![0; groups.len()];
    for g in group_of.iter().flatten() {
        group_counts[*g] += 1;
    }
    let fused_groups: Vec<bool> = group_counts.iter().map(|&c| c >= 2).collect();
    // Representative def per group (first member).
    let mut group_rep: Vec<usize> = vec![0; groups.len()];
    for (gi, rep) in group_rep.iter_mut().enumerate() {
        *rep = group_of.iter().position(|&g| g == Some(gi)).unwrap_or(0);
    }
    let mut group_stats: Vec<Option<ColStats>> = (0..groups.len()).map(|_| None).collect();
    let mut out_rows: Vec<Vec<Value>> = Vec::new();
    let mut pos = range.start;
    while pos < range.end {
        let ts = ts_all.get(pos).copied().unwrap_or(i64::MIN);
        let bucket = if ts == i64::MIN {
            i64::MIN
        } else {
            bucket_start_ns(ts, interval, 0)
        };
        // Gallop to the run end: ts is ascending in the slice and
        // buckets are epoch-aligned [bucket, bucket+interval) runs.
        let rest = ts_all.get(pos..range.end).unwrap_or(&[]);
        let mut run_end = if ts == i64::MIN {
            pos + rest.partition_point(|&t| t == i64::MIN)
        } else if bucket > i64::MAX - interval {
            pos + rest.partition_point(|&t| bucket_start_ns(t, interval, 0) == bucket)
        } else {
            pos + rest.partition_point(|&t| t < bucket + interval)
        };
        if run_end <= pos {
            run_end = pos + 1;
        }
        let run = pos..run_end;
        let mut row: Vec<Value> = Vec::with_capacity(2 + plan.aggregates.len());
        row.push(if bucket == i64::MIN {
            Value::Null
        } else {
            Value::Timestamp(bucket)
        });
        row.push(key_value.clone());
        for slot in group_stats.iter_mut() {
            *slot = None;
        }
        for (di, def) in plan.aggregates.iter().enumerate() {
            let gi = group_of[di].filter(|&g| fused_groups[g]);
            let value = if let Some(gi) = gi {
                if group_stats[gi].is_none() {
                    let (_, is_float, null, need_i, need_f) = groups[gi];
                    let rep = group_rep[gi];
                    let _ = is_float;
                    let stats = match arg_slices.get(rep).and_then(|s| s.as_ref()) {
                        Some(ColumnSlice::Float(v)) => {
                            col_stats_f(v.get(run.clone()).unwrap_or(&[]), need_i)?
                        }
                        Some(ColumnSlice::Long(v)) => {
                            col_stats_i(v.get(run.clone()).unwrap_or(&[]), null, need_f)
                        }
                        Some(ColumnSlice::Timestamp(v)) => {
                            col_stats_i(v.get(run.clone()).unwrap_or(&[]), null, need_f)
                        }
                        _ => unreachable!("fused group view changed"),
                    };
                    group_stats[gi] = Some(stats);
                }
                finalize_from_stats(
                    def,
                    arg_tys.get(di).copied().flatten(),
                    group_stats[gi].as_ref().unwrap(),
                )?
            } else {
                parted_direct_agg(
                    def,
                    arg_tys.get(di).copied().flatten(),
                    arg_slices.get(di).and_then(|s| s.as_ref()),
                    &run,
                )?
            };
            row.push(value);
        }
        out_rows.push(row);
        pos = run_end;
    }
    Ok(out_rows)
}

/// Eligibility for the direct parted SAMPLE BY kernel: every WHERE
/// conjunct must be provably discharged by partition pruning
/// (ts range bounds), slice intersection, or the grouped-symbol
/// slice filter — the things the fused path's per-row mask would
/// re-check. Anything else (extra predicates, non-const bounds,
/// IN-list on ts, `IS NULL`, negations) stays on the fused path.
fn parted_sample_direct_ok(
    plan: &SelectPlan,
    ts_idx: usize,
    key_idx: usize,
    dict: &SymSnapshot,
    now_ns: i64,
    sym_filter_captured: bool,
) -> bool {
    let conjuncts = where_conjuncts(plan);
    let mut key_refs = 0usize;
    for conj in &conjuncts {
        if matches!(conj, Expr::Literal(Value::Bool(true))) {
            continue;
        }
        let cols = expr_column_set(conj);
        if cols.is_empty() {
            return false;
        }
        if cols.iter().any(|&c| c != ts_idx && c != key_idx) {
            return false;
        }
        if cols.contains(&key_idx) {
            key_refs += 1;
            if key_refs > 1 || !sym_filter_captured {
                return false;
            }
            let ok_form = match conj {
                Expr::Binary {
                    op: BinaryOp::Eq,
                    left,
                    right,
                    ..
                } => {
                    let other = if matches!(left.as_ref(), Expr::Column { idx, .. } if *idx == key_idx)
                    {
                        Some(right.as_ref())
                    } else if matches!(right.as_ref(), Expr::Column { idx, .. } if *idx == key_idx)
                    {
                        Some(left.as_ref())
                    } else {
                        None
                    };
                    matches!(
                        other.and_then(|o| const_value(o, dict, now_ns)),
                        Some(Value::Text(_))
                    )
                }
                Expr::InList {
                    expr,
                    list,
                    negated: false,
                } if matches!(expr.as_ref(), Expr::Column { idx, .. } if *idx == key_idx) => {
                    list.iter().all(|e| {
                        matches!(
                            const_value(e, dict, now_ns),
                            Some(Value::Text(_)) | Some(Value::Null)
                        )
                    })
                }
                _ => false,
            };
            if !ok_form {
                return false;
            }
        }
        if cols.contains(&ts_idx) {
            let ok_form = match conj {
                Expr::Binary {
                    op, left, right, ..
                } if matches!(
                    op,
                    BinaryOp::Eq | BinaryOp::Gt | BinaryOp::GtEq | BinaryOp::Lt | BinaryOp::LtEq
                ) =>
                {
                    normalize_cmp(op, left, right, ts_idx, dict, now_ns)
                        .0
                        .is_some()
                }
                Expr::Between {
                    expr,
                    low,
                    high,
                    negated: false,
                } if matches!(expr.as_ref(), Expr::Column { idx, .. } if *idx == ts_idx) => {
                    const_timestamp(low, dict, now_ns).is_some()
                        && const_timestamp(high, dict, now_ns).is_some()
                }
                _ => false,
            };
            if !ok_form {
                return false;
            }
        }
    }
    true
}

/// Parted SAMPLE BY (Phase 7a): every scanned partition is
/// symbol-clustered with an empty tail and the key is the cluster
/// column, so each symbol slice is ts-ascending and bucket runs are
/// contiguous within a slice. Slices process in parallel; each
/// emits (bucket, sym, aggs) rows via the fused Acc kernel.
/// `finish_sample_by` imposes the documented (bucket, key) order.
fn try_sample_by_parted(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Option<Result<ResultSet>> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let sample = plan.sample_by.as_ref()?;
    if sample.align_first
        || plan.source.is_some()
        || !plan.windows.is_empty()
        || !matches!(sample.fill, FillSpec::None)
    {
        return None;
    }
    if sample.key_cols.len() != 1 {
        return None;
    }
    // This kernel emits one finished row per (partition, symbol)
    // slice.  A bucket that is not contained in a single day —
    // any interval that does not divide a day, e.g. 1w — can span
    // several day partitions and would be emitted once per
    // partition instead of merged.  Decline those shapes and let
    // the generic path handle them.
    if sample.interval_ns <= 0 || crate::sql::value::NS_PER_DAY % sample.interval_ns != 0 {
        return None;
    }
    let key_idx = sample.key_cols[0];
    // Fused-kernel shape: Count/Sum/Avg/Min/Max over plain columns.
    // Numeric-argument aggregates decline to the generic SAMPLE BY
    // path (the direct/fused kernels have no decimal state).
    let fused_shape = plan.aggregates.iter().all(|d| {
        matches!(
            d.func,
            AggFunc::Count | AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max
        ) && !matches!(d.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_)))
            && match &d.arg {
                None => d.func == AggFunc::Count,
                Some(Expr::Column { .. }) => true,
                _ => false,
            }
    });
    if !fused_shape {
        return None;
    }
    let table_name = plan.table.as_ref()?;
    let handle = match engine.lookup_table(table_name) {
        Ok(h) => h,
        Err(e) => return Some(Err(e)),
    };
    let schema = handle.schema().to_vec();
    if handle.designated_ts_index() != Some(sample.ts_idx) {
        return None;
    }
    if schema.get(sample.ts_idx).map(|c| c.ty) != Some(ColumnType::Timestamp) {
        return None;
    }
    if schema.get(key_idx).map(|c| c.ty) != Some(ColumnType::Symbol) {
        return None;
    }
    let saved_stats = stats.clone();
    let all_dates = match handle.list_dates() {
        Ok(d) => d,
        Err(e) => return Some(Err(e)),
    };
    let pruning = prune_partitions(plan, Some(sample.ts_idx), dict_ref, now_ns);
    if pruning.unknown_symbol {
        return None; // streaming path owns the empty-result shortcut
    }
    let scanned_dates: Vec<Date> = all_dates
        .iter()
        .copied()
        .filter(|date| date_in_pruning(*date, &pruning))
        .collect();

    // Gather sources + per-source parted indexes (all must qualify).
    let mut snapshots: Vec<Arc<crate::Partition>> = Vec::new();
    let mut snap_rows: Vec<usize> = Vec::new();
    let mem_guard;
    let mut sources: Vec<PartitionSource<'_>> = Vec::new();
    let mut parteds: Vec<std::sync::Arc<crate::attributes::PartedIndex>> = Vec::new();
    let key_name = schema[key_idx].name.clone();
    if handle.is_in_memory() {
        mem_guard = handle.mem_guard();
        let guard = mem_guard.as_ref()?;
        for date in &scanned_dates {
            let Some(pi) = handle.parted_index_for(*date).ok().flatten() else {
                *stats = saved_stats;
                return None;
            };
            if let Some(columns) = guard.get(date) {
                let row_count = columns.first().map_or(0, super::catalog::MemColumn::len);
                if pi.body_rows() != row_count {
                    *stats = saved_stats;
                    return None;
                }
                sources.push(PartitionSource::Mem { columns, row_count });
                parteds.push(pi);
            }
        }
    } else {
        mem_guard = None;
        for (date, snap) in scanned_dates
            .iter()
            .zip(handle.disk_snapshots_grouped(&scanned_dates))
        {
            let snap = match snap {
                Ok(s) => s,
                Err(e) => return Some(Err(e)),
            };
            let _ = date;
            let pi = match snap.partition.parted_index(&key_name) {
                Ok(Some(pi)) => pi,
                _ => {
                    *stats = saved_stats;
                    return None;
                }
            };
            if pi.body_rows() != snap.row_count {
                *stats = saved_stats;
                return None;
            }
            snap_rows.push(snap.row_count);
            snapshots.push(Arc::clone(&snap.partition));
            parteds.push(pi);
        }
        for (part, &rc) in snapshots.iter().zip(snap_rows.iter()) {
            sources.push(PartitionSource::Disk {
                partition: part.as_ref(),
                row_count: rc,
                deleted: part.deleted_state().cloned(),
            });
        }
    }
    let _ = &mem_guard;
    if sources.len() != parteds.len() || sources.is_empty() {
        *stats = saved_stats;
        return None;
    }
    // Direct slice kernels ignore row masks (§10.2): decline to the
    // generic SAMPLE BY path (materialized, tombstone-filtered)
    // whenever any scanned partition carries tombstones.
    if sources.iter().any(|s| {
        s.deleted_state()
            .is_some_and(|d| d.any_deleted_in(0..s.row_count()))
    }) {
        *stats = saved_stats;
        return None;
    }
    stats.partitions_total += all_dates.len();
    stats.partitions_scanned += sources.len();

    // Symbol eq/in conjunct on the key column restricts which
    // slices are processed at all (e.g. Q9one's `sym = 'S0042'`
    // must not scan every symbol's slice); the WHERE mask still
    // applies to rows inside kept slices.
    let sym_filter_ids: Option<std::collections::HashSet<u32>> = {
        let conjuncts = where_conjuncts(plan);
        match grouped_symbol_ids(&conjuncts, &schema, dict_ref, now_ns) {
            Some((gcol, _, ids)) if gcol == key_idx => Some(ids.into_iter().collect()),
            _ => None,
        }
    };
    // Direct typed-slice kernel when every predicate is discharged
    // by pruning + slice selection (Phase 7c Q9all); otherwise the
    // fused per-row masked path below runs unchanged.
    let direct_ok = parted_sample_direct_ok(
        plan,
        sample.ts_idx,
        key_idx,
        dict_ref,
        now_ns,
        sym_filter_ids.is_some(),
    );

    // Slice work items: (source idx, sym slot (dict id or num_symbols
    // for NULL), ts-windowed range).
    struct SliceWork {
        source: usize,
        sym_slot: usize,
        range: std::ops::Range<usize>,
    }
    let mut work: Vec<SliceWork> = Vec::new();
    let mut scanned_rows: u64 = 0;
    for (si, (source, pi)) in sources.iter().zip(parteds.iter()).enumerate() {
        let ts_all: &[i64] = match source.column_slice(&schema, sample.ts_idx) {
            Ok(ColumnSlice::Timestamp(v)) => v,
            _ => {
                *stats = saved_stats;
                return None;
            }
        };
        let total = source.row_count();
        for (slot, w) in pi.offsets().windows(2).enumerate() {
            if let Some(ids) = &sym_filter_ids {
                if slot >= pi.num_symbols() || !ids.contains(&(slot as u32)) {
                    continue;
                }
            }
            let full = w[0] as usize..(w[1] as usize).min(total);
            if full.end <= full.start {
                continue;
            }
            let range = slice_ts_intersect(ts_all, full.clone(), pruning.lo, pruning.hi);
            if range.end > range.start {
                scanned_rows += (range.end - range.start) as u64;
                work.push(SliceWork {
                    source: si,
                    sym_slot: slot,
                    range,
                });
            }
        }
    }
    stats.rows_scanned += scanned_rows;

    let interval = sample.interval_ns;
    let null_slot = |pi: &crate::attributes::PartedIndex| pi.num_symbols();
    let cancel_token = stats.cancel_token.clone();
    let per_slice: Vec<Vec<Value>> = match work
        .par_iter()
        .map(|w| -> Result<Vec<Vec<Value>>> {
            check_token(cancel_token.as_deref())?;
            let source = &sources[w.source];
            let pi = &parteds[w.source];
            let ts_all: &[i64] = match source.column_slice(&schema, sample.ts_idx) {
                Ok(ColumnSlice::Timestamp(v)) => v,
                _ => return Err(internal_err("sample ts unavailable")),
            };
            let key_value = if w.sym_slot == null_slot(pi) {
                Value::Null
            } else {
                match dict_ref.get_str(w.sym_slot as u32) {
                    Some(s) => Value::Text(s.to_string()),
                    None => Value::Null,
                }
            };
            if direct_ok {
                return parted_sample_direct_rows(
                    plan,
                    &schema,
                    source,
                    ts_all,
                    w.range.clone(),
                    &key_value,
                    interval,
                );
            }
            let mut out_rows: Vec<Vec<Value>> = Vec::new();
            let mut cur_bucket: Option<i64> = None;
            let mut accs: Vec<Acc> = plan.aggregates.iter().map(fresh_acc).collect();
            let flush = |out_rows: &mut Vec<Vec<Value>>,
                         accs: &mut Vec<Acc>,
                         bucket: i64,
                         key_value: &Value|
             -> Result<()> {
                let mut row: Vec<Value> = Vec::with_capacity(2 + accs.len());
                row.push(if bucket == i64::MIN {
                    Value::Null
                } else {
                    Value::Timestamp(bucket)
                });
                row.push(key_value.clone());
                for (acc, def) in accs.iter().zip(plan.aggregates.iter()) {
                    row.push(finalize_acc(acc, def)?);
                }
                out_rows.push(row);
                for (slot, def) in accs.iter_mut().zip(plan.aggregates.iter()) {
                    *slot = fresh_acc(def);
                }
                Ok(())
            };
            let mut start = w.range.start;
            while start < w.range.end {
                check_token(cancel_token.as_deref())?;
                let end = (start + CHUNK_ROWS).min(w.range.end);
                let chunk = make_chunk(plan, source, start..end, dict_ref, now_ns)?;
                // No-WHERE slices skip mask allocation entirely.
                let mask: Option<Vec<bool>> = match &plan.where_expr {
                    None => None,
                    Some(w) => Some(where_mask(Some(w), &chunk)?),
                };
                let mut arg_vecs: Vec<Option<Vector<'_>>> =
                    Vec::with_capacity(plan.aggregates.len());
                for def in &plan.aggregates {
                    match &def.arg {
                        Some(a) => arg_vecs.push(Some(eval_expr(a, &chunk)?)),
                        None => arg_vecs.push(None),
                    }
                }
                let argcols: Vec<Option<ArgCol<'_>>> =
                    arg_vecs.iter().map(|o| o.as_ref().map(arg_col)).collect();
                if !fused_agg_eligible(plan, &argcols, &[]) {
                    return Err(internal_err("parted SAMPLE BY arg shape changed"));
                }
                for i in 0..chunk.len {
                    let keep = mask
                        .as_ref()
                        .is_none_or(|m| m.get(i).copied().unwrap_or(false));
                    if !keep {
                        continue;
                    }
                    let ts = ts_all.get(start + i).copied().unwrap_or(i64::MIN);
                    let bucket = if ts == i64::MIN {
                        i64::MIN
                    } else {
                        bucket_start_ns(ts, interval, 0)
                    };
                    match cur_bucket {
                        None => cur_bucket = Some(bucket),
                        Some(cb) if cb == bucket => {}
                        Some(cb) => {
                            flush(&mut out_rows, &mut accs, cb, &key_value)?;
                            cur_bucket = Some(bucket);
                        }
                    }
                    for (di, def) in plan.aggregates.iter().enumerate() {
                        if let Some(acc) = accs.get_mut(di) {
                            fused_acc_update(
                                acc,
                                def,
                                argcols.get(di).and_then(|o| o.as_ref()),
                                i,
                            )?;
                        }
                    }
                }
                start = end;
            }
            if let Some(cb) = cur_bucket {
                flush(&mut out_rows, &mut accs, cb, &key_value)?;
            }
            Ok(out_rows)
        })
        .collect::<Result<Vec<Vec<Vec<Value>>>>>()
    {
        Ok(per_partition) => per_partition.into_iter().flatten().collect(),
        Err(e) => return Some(Err(e)),
    };
    let rows_out: Vec<Vec<Value>> = per_slice;
    if handle.is_in_memory() {
        stats.columns_opened = plan
            .referenced_columns
            .iter()
            .filter_map(|&idx| plan.schema.get(idx))
            .map(|c| c.name.clone())
            .collect();
    } else {
        let mut opened: Vec<String> = Vec::new();
        for partition in &snapshots {
            for name in partition.opened_columns() {
                if !opened.contains(&name) {
                    opened.push(name);
                }
            }
        }
        stats.columns_opened = opened;
    }
    let (_, _, group_by, out_plan) = sample_synthetic_parts(plan, sample, plan.columns.len());
    Some(finish_sample_by(
        plan,
        sample,
        &group_by,
        &out_plan,
        rows_out,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    ))
}

/// Streaming SAMPLE BY for the covered shape: single base table,
/// calendar alignment, sorted designated-ts partitions, no key columns
/// or one plain symbol key. Rows stream in storage order (bucket runs
/// are contiguous), accumulating per (bucket, symbol) with dense
/// per-symbol slots — no relation materialisation, no bucket column,
/// no per-row grouping hash. Anything else returns `None` (stats are
/// restored) so the caller keeps the materialised executor.
fn try_sample_by_streaming(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Option<Result<ResultSet>> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let sample = plan.sample_by.as_ref()?;
    if sample.align_first || plan.source.is_some() || !plan.windows.is_empty() {
        return None;
    }
    let table_name = plan.table.as_ref()?;
    let handle = match engine.lookup_table(table_name) {
        Ok(h) => h,
        Err(e) => return Some(Err(e)),
    };
    let schema = handle.schema().to_vec();
    if handle.designated_ts_index() != Some(sample.ts_idx) {
        return None;
    }
    if schema.get(sample.ts_idx).map(|c| c.ty) != Some(ColumnType::Timestamp) {
        return None;
    }
    let key_idx: Option<usize> = match sample.key_cols.len() {
        0 => None,
        1 => {
            let k = sample.key_cols[0];
            if schema.get(k).map(|c| c.ty) != Some(ColumnType::Symbol) {
                return None;
            }
            Some(k)
        }
        _ => return None,
    };
    let ts_name = schema[sample.ts_idx].name.clone();

    // Snapshot stats so an abort can fall back cleanly.
    let saved_stats = stats.clone();

    let all_dates = match handle.list_dates() {
        Ok(d) => d,
        Err(e) => return Some(Err(e)),
    };
    let pruning = prune_partitions(plan, Some(sample.ts_idx), dict_ref, now_ns);
    stats.partitions_total += all_dates.len();
    if pruning.unknown_symbol {
        stats.partitions_scanned += 0;
        stats.rows_scanned += 0;
        stats.columns_opened = plan
            .referenced_columns
            .iter()
            .filter_map(|&idx| plan.schema.get(idx))
            .map(|c| c.name.clone())
            .collect();
        let (_, _, group_by, out_plan) = sample_synthetic_parts(plan, sample, plan.columns.len());
        return Some(finish_sample_by(
            plan,
            sample,
            &group_by,
            &out_plan,
            Vec::new(),
            dict_ref,
            now_ns,
            stats.cancel_token(),
        ));
    }
    let scanned_dates: Vec<Date> = all_dates
        .iter()
        .copied()
        .filter(|date| date_in_pruning(*date, &pruning))
        .collect();

    // Gather sources (sorted partitions only; checked before scanning).
    let mut snapshots: Vec<Arc<crate::Partition>> = Vec::new();
    let mut snap_rows: Vec<usize> = Vec::new();
    let mem_guard;
    let mut sources: Vec<PartitionSource<'_>> = Vec::new();
    if handle.is_in_memory() {
        mem_guard = handle.mem_guard();
        let guard = mem_guard.as_ref()?;
        for date in &scanned_dates {
            if !handle.mem_sorted_flag(*date) {
                *stats = saved_stats;
                return None;
            }
            if let Some(columns) = guard.get(date) {
                let row_count = columns.first().map_or(0, super::catalog::MemColumn::len);
                sources.push(PartitionSource::Mem { columns, row_count });
            }
        }
    } else {
        mem_guard = None;
        for (date, snap) in scanned_dates
            .iter()
            .zip(handle.disk_snapshots_grouped(&scanned_dates))
        {
            let snap = match snap {
                Ok(s) => s,
                Err(e) => return Some(Err(e)),
            };
            let _ = date;
            match snap.partition.sorted_attr(&ts_name) {
                Ok(true) => {}
                _ => {
                    *stats = saved_stats;
                    return None;
                }
            }
            snap_rows.push(snap.row_count);
            snapshots.push(Arc::clone(&snap.partition));
        }
        for (part, &rc) in snapshots.iter().zip(snap_rows.iter()) {
            sources.push(PartitionSource::Disk {
                partition: part.as_ref(),
                row_count: rc,
                deleted: part.deleted_state().cloned(),
            });
        }
    }
    let _ = &mem_guard;
    stats.partitions_scanned += sources.len();

    // Dense per-symbol accumulator slots (slot dict_len = NULL key).
    let num_slots = match key_idx {
        Some(_) => dict_ref.len() + 1,
        None => 1,
    };
    let mut states: Vec<Option<Vec<AggState>>> = (0..num_slots).map(|_| None).collect();
    let mut touched: Vec<usize> = Vec::new();
    let mut rows_out: Vec<Vec<Value>> = Vec::new();
    let mut cur_bucket: Option<i64> = None;
    let mut cur_next: i64 = i64::MIN;
    let interval = sample.interval_ns;

    // Flush helper as a macro-free closure over mutable state is awkward
    // with the scan loop; inline the flush via a small fn.
    #[allow(clippy::too_many_arguments)]
    fn flush_bucket(
        rows_out: &mut Vec<Vec<Value>>,
        states: &mut [Option<Vec<AggState>>],
        touched: &mut Vec<usize>,
        bucket: i64,
        has_key: bool,
        null_slot: usize,
        dict: &SymSnapshot,
        defs: &[AggregateDef],
    ) -> Result<()> {
        {
            for &slot in touched.iter() {
                let Some(slot_states) = states.get(slot).and_then(|s| s.as_ref()) else {
                    continue;
                };
                let mut row: Vec<Value> = Vec::with_capacity(1 + slot_states.len() + 1);
                row.push(if bucket == i64::MIN {
                    Value::Null
                } else {
                    Value::Timestamp(bucket)
                });
                if has_key {
                    if slot == null_slot {
                        row.push(Value::Null);
                    } else {
                        row.push(match dict.get_str(slot as u32) {
                            Some(s) => Value::Text(s.to_string()),
                            None => Value::Null,
                        });
                    }
                }
                for (st, def) in slot_states.iter().zip(defs.iter()) {
                    row.push(finalize_agg(st, def, dict)?);
                }
                rows_out.push(row);
            }
        }
        for &slot in touched.iter() {
            if let Some(s) = states.get_mut(slot) {
                *s = None;
            }
        }
        touched.clear();
        Ok(())
    }

    for source in &sources {
        if let Err(e) = stats.check_cancel() {
            return Some(Err(e));
        }
        let ts_all: &[i64] = match source.column_slice(&schema, sample.ts_idx) {
            Ok(ColumnSlice::Timestamp(v)) => v,
            _ => {
                *stats = saved_stats;
                return None;
            }
        };
        let rows_total = source.row_count();
        let range: std::ops::Range<usize> = if pruning.lo.is_some() || pruning.hi.is_some() {
            let r = crate::attributes::binary_search_range(
                ts_all,
                pruning.lo.unwrap_or(i64::MIN),
                pruning.hi.unwrap_or(i64::MAX),
            );
            if r.len() < rows_total {
                stats.rows_skipped_by_ts_search += (rows_total - r.len()) as u64;
            }
            r
        } else {
            0..rows_total
        };
        stats.rows_scanned += range.len() as u64;
        let key_all: Option<&[u32]> = match key_idx {
            Some(k) => match source.column_slice(&schema, k) {
                Ok(ColumnSlice::Symbol(v)) => Some(v),
                _ => {
                    *stats = saved_stats;
                    return None;
                }
            },
            None => None,
        };
        let mut start = range.start;
        while start < range.end {
            if let Err(e) = stats.check_cancel() {
                return Some(Err(e));
            }
            let end = (start + CHUNK_ROWS).min(range.end);
            let chunk = match make_chunk(plan, source, start..end, dict_ref, now_ns) {
                Ok(c) => c,
                Err(e) => return Some(Err(e)),
            };
            let mask = match where_mask(plan.where_expr.as_ref(), &chunk) {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            let mut arg_vecs: Vec<Option<Vector<'_>>> = Vec::with_capacity(plan.aggregates.len());
            for def in &plan.aggregates {
                match &def.arg {
                    Some(a) => match eval_expr(a, &chunk) {
                        Ok(v) => arg_vecs.push(Some(v)),
                        Err(e) => return Some(Err(e)),
                    },
                    None => arg_vecs.push(None),
                }
            }
            let ts_sub = ts_all.get(start..end).unwrap_or(&[]);
            let key_sub: &[u32] = match key_all {
                Some(v) => v.get(start..end).unwrap_or(&[]),
                None => &[],
            };
            for (i, &keep) in mask.iter().enumerate().take(chunk.len) {
                if !keep {
                    continue;
                }
                let ts = ts_sub.get(i).copied().unwrap_or(i64::MIN);
                let bucket = if ts == i64::MIN {
                    i64::MIN
                } else if let Some(cb) = cur_bucket {
                    if ts >= cb && ts < cur_next {
                        cb
                    } else {
                        bucket_start_ns(ts, interval, 0)
                    }
                } else {
                    bucket_start_ns(ts, interval, 0)
                };
                if Some(bucket) != cur_bucket {
                    if let Some(cb) = cur_bucket {
                        if bucket < cb {
                            *stats = saved_stats;
                            return None;
                        }
                        if let Err(e) = flush_bucket(
                            &mut rows_out,
                            &mut states,
                            &mut touched,
                            cb,
                            key_idx.is_some(),
                            num_slots - 1,
                            dict_ref,
                            &plan.aggregates,
                        ) {
                            return Some(Err(e));
                        }
                    }
                    cur_bucket = Some(bucket);
                    cur_next = bucket.saturating_add(interval);
                }
                let slot = match key_idx {
                    None => 0,
                    Some(_) => {
                        let id = key_sub.get(i).copied().unwrap_or(SYMBOL_NULL);
                        if id == SYMBOL_NULL {
                            num_slots - 1
                        } else if (id as usize) < num_slots - 1 {
                            id as usize
                        } else {
                            *stats = saved_stats;
                            return None;
                        }
                    }
                };
                if states[slot].is_none() {
                    states[slot] = Some(plan.aggregates.iter().map(fresh_agg_state).collect());
                    touched.push(slot);
                }
                if let Some(slot_states) = states[slot].as_mut() {
                    for (j, def) in plan.aggregates.iter().enumerate() {
                        let arg_value;
                        let arg_ref = match arg_vecs.get(j).and_then(|v| v.as_ref()) {
                            Some(vec) => {
                                arg_value = vec.get_value(i, dict_ref);
                                Some(&arg_value)
                            }
                            None => None,
                        };
                        if let Some(state) = slot_states.get_mut(j) {
                            if let Err(e) = update_agg(state, def, arg_ref, dict_ref) {
                                return Some(Err(e));
                            }
                        }
                    }
                }
            }
            start = end;
        }
    }
    if let Some(cb) = cur_bucket {
        if let Err(e) = flush_bucket(
            &mut rows_out,
            &mut states,
            &mut touched,
            cb,
            key_idx.is_some(),
            num_slots - 1,
            dict_ref,
            &plan.aggregates,
        ) {
            return Some(Err(e));
        }
    }

    // Column-opened evidence.
    if handle.is_in_memory() {
        stats.columns_opened = plan
            .referenced_columns
            .iter()
            .filter_map(|&idx| plan.schema.get(idx))
            .map(|c| c.name.clone())
            .collect();
    } else {
        let mut opened: Vec<String> = Vec::new();
        for source in &sources {
            for name in source.opened_columns() {
                if !opened.contains(&name) {
                    opened.push(name);
                }
            }
        }
        stats.columns_opened = opened;
    }

    let (_, _, group_by, out_plan) = sample_synthetic_parts(plan, sample, plan.columns.len());
    Some(finish_sample_by(
        plan,
        sample,
        &group_by,
        &out_plan,
        rows_out,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    ))
}

fn execute_sample_by(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let sample = plan
        .sample_by
        .clone()
        .ok_or_else(|| internal_err("SAMPLE BY plan missing"))?;
    // Parted (clustered) path first: per-slice parallel bucketing.
    if let Some(result) = try_sample_by_parted(engine, plan, dict, now_ns, stats) {
        return result;
    }
    // Streaming path for the covered shape (single base table,
    // calendar alignment, sorted partitions, <=1 symbol key).
    if let Some(result) = try_sample_by_streaming(engine, plan, dict, now_ns, stats) {
        return result;
    }
    let mut rel = materialize_base_relation(engine, plan, dict, now_ns, stats)?;

    // Per-row timestamp / key values from the materialised base.
    let ts_vals: Vec<Option<i64>> = (0..rel.len)
        .map(|i| match rel.cols.get(sample.ts_idx) {
            Some(RelCol::Timestamp(v)) => match v.get(i).copied() {
                Some(ns) if ns != i64::MIN => Some(ns),
                _ => None,
            },
            Some(c) => value_to_ts(&relcol_get_value(c, i, dict_ref)),
            None => None,
        })
        .collect();
    // Bucket anchors for ALIGN TO FIRST OBSERVATION: per key group, the
    // minimum observed timestamp.
    let mut anchors: HashMap<Vec<KeyVal>, i64> = HashMap::new();
    if sample.align_first {
        for (i, ts_opt) in ts_vals.iter().copied().enumerate() {
            if i & (CHUNK_ROWS - 1) == 0 {
                stats.check_cancel()?;
            }
            if let Some(ts) = ts_opt {
                let key: Vec<KeyVal> = sample
                    .key_cols
                    .iter()
                    .map(|&ci| match rel.cols.get(ci) {
                        Some(c) => asof_key_val(&relcol_get_value(c, i, dict_ref)),
                        None => KeyVal::Null,
                    })
                    .collect();
                anchors
                    .entry(key)
                    .and_modify(|cur| *cur = (*cur).min(ts))
                    .or_insert(ts);
            }
        }
    }
    let mut buckets: Vec<i64> = Vec::with_capacity(rel.len);
    for (i, ts_opt) in ts_vals.iter().copied().enumerate() {
        if i & (CHUNK_ROWS - 1) == 0 {
            stats.check_cancel()?;
        }
        match ts_opt {
            None => buckets.push(i64::MIN),
            Some(ts) => {
                let anchor = if sample.align_first {
                    let key: Vec<KeyVal> = sample
                        .key_cols
                        .iter()
                        .map(|&ci| match rel.cols.get(ci) {
                            Some(c) => asof_key_val(&relcol_get_value(c, i, dict_ref)),
                            None => KeyVal::Null,
                        })
                        .collect();
                    anchors.get(&key).copied().unwrap_or(ts)
                } else {
                    0
                };
                buckets.push(bucket_start_ns(ts, sample.interval_ns, anchor));
            }
        }
    }
    let bucket_idx = rel.cols.len();
    rel.cols.push(RelCol::Timestamp(buckets));

    let (ts_name, _bucket_expr, group_by, out_plan) =
        sample_synthetic_parts(plan, &sample, bucket_idx);

    // Synthetic identity plan: [group keys..., aggregates...], HAVING
    // applied by finalize before FILL (observed groups only).
    let mut synthetic = out_plan.clone();
    synthetic.projection = group_by
        .iter()
        .enumerate()
        .map(|(i, e)| ProjectionItem {
            expr: e.clone(),
            name: if i == 0 {
                ts_name.clone()
            } else {
                format!("__key_{i}")
            },
        })
        .collect();
    for (id, def) in plan.aggregates.iter().enumerate() {
        synthetic.projection.push(ProjectionItem {
            expr: Expr::Aggregate { id, ty: def.ty },
            name: format!("__agg_{id}"),
        });
    }
    synthetic.order_by = Vec::new();
    synthetic.distinct = false;
    synthetic.limit = None;
    synthetic.offset = 0;
    synthetic.is_aggregate = true;

    let rs = run_plan_over_relation(&synthetic, &rel, dict, now_ns, stats.cancel_token())?;
    finish_sample_by(
        plan,
        &sample,
        &group_by,
        &out_plan,
        rs.rows(),
        dict_ref,
        now_ns,
        stats.cancel_token(),
    )
}

fn execute_latest_on(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    if plan.table.is_some() && plan.source.is_none() {
        if let Some(rs) = try_latest_on_fast(engine, plan, dict, now_ns, stats)? {
            return Ok(rs);
        }
    }
    let latest = plan
        .latest_on
        .clone()
        .ok_or_else(|| internal_err("LATEST ON plan missing"))?;
    let rel = materialize_base_relation(engine, plan, dict, now_ns, stats)?;
    let cell = |ci: usize, i: usize| -> Value {
        match rel.cols.get(ci) {
            Some(c) => relcol_get_value(c, i, dict_ref),
            None => Value::Null,
        }
    };
    let mut best: HashMap<Vec<KeyVal>, (i64, usize)> = HashMap::new();
    for i in 0..rel.len {
        if i & (CHUNK_ROWS - 1) == 0 {
            stats.check_cancel()?;
        }
        let ts = match rel.cols.get(latest.ts_idx) {
            Some(RelCol::Timestamp(v)) => v.get(i).copied().unwrap_or(i64::MIN),
            Some(_) => value_to_ts(&cell(latest.ts_idx, i)).unwrap_or(i64::MIN),
            None => i64::MIN,
        };
        let key: Vec<KeyVal> = latest
            .key_cols
            .iter()
            .map(|&ci| asof_key_val(&cell(ci, i)))
            .collect();
        match best.get(&key) {
            Some(&(bts, _)) if ts < bts => {}
            _ => {
                best.insert(key, (ts, i));
            }
        }
    }
    let mut selected: Vec<usize> = best.values().map(|&(_, i)| i).collect();
    selected.sort_unstable();
    let opt: Vec<Option<usize>> = selected.iter().map(|&i| Some(i)).collect();
    let sub = Relation {
        len: selected.len(),
        cols: rel.cols.iter().map(|c| c.gather(&opt)).collect(),
    };
    let mut out = plan.clone();
    out.where_expr = None;
    out.latest_on = None;
    run_plan_over_relation(&out, &sub, dict, now_ns, stats.cancel_token())
}

/// Winning `(ts, row)` per group key for `latest_on_candidates`.
type LatestWinners = HashMap<Vec<KeyVal>, (usize, usize)>;

/// Fault in the page holding element `pos` of a column slice
/// (Phase 7d item 5, LATEST ON cold): a volatile read the
/// compiler cannot elide. Prefetching slice-tail / winner pages
/// in parallel turns the serial per-symbol page-fault chain of a
/// cold clustered LATEST into overlapped IO; the touch itself is
/// read-only and changes no results.
fn touch_slice_at(slice: &ColumnSlice<'_>, pos: usize) {
    let (len, ptr, stride): (usize, *const u8, usize) = match slice {
        ColumnSlice::Bool(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<u8>()),
        ColumnSlice::Short(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<i16>()),
        ColumnSlice::Int(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<i32>()),
        ColumnSlice::Long(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<i64>()),
        ColumnSlice::Real(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<f32>()),
        ColumnSlice::Float(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<f64>()),
        ColumnSlice::Symbol(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<u32>()),
        ColumnSlice::Timestamp(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<i64>()),
        ColumnSlice::Numeric8 { coeff, .. } => (
            coeff.len(),
            coeff.as_ptr().cast::<u8>(),
            std::mem::size_of::<i64>(),
        ),
        ColumnSlice::Numeric16 { coeff, .. } => (
            coeff.len(),
            coeff.as_ptr().cast::<u8>(),
            std::mem::size_of::<i128>(),
        ),
    };
    if pos < len {
        // SAFETY: `pos` is in bounds for the borrowed slice, so
        // the computed offset stays inside the same allocation.
        unsafe {
            std::hint::black_box(std::ptr::read_volatile(ptr.add(pos * stride)));
        }
    }
}

/// Per-symbol candidate seek for `LATEST ON` (Phase 7a B4): for a
/// single symbol key, take each symbol's last row directly — the
/// tail of its parted slice (clustered partitions) or the last
/// grouped-index position (ts-sorted partitions) — walking backwards
/// only while the `WHERE` mask rejects candidates. Winners merge
/// across partitions by `(ts, partition, position)`, matching the
/// generic executor's replace-on-`>=` semantics. Any unseekable
/// partition (unsorted tail, missing index, key != cluster column
/// on a parted partition) declines the whole path (`Ok(None)`, stats
/// are restored by the caller) so the generic scan stays correct.
#[allow(clippy::too_many_arguments)]
fn latest_on_candidates(
    handle: &TableHandle,
    plan: &SelectPlan,
    latest: &super::plan::LatestPlan,
    dict_ref: &SymSnapshot,
    now_ns: i64,
    sources: &[PartitionSource<'_>],
    src_dates: &[Date],
    disk_parts: &[Arc<crate::Partition>],
    mem_guard: &Option<
        std::sync::RwLockReadGuard<'_, BTreeMap<Date, Vec<super::catalog::MemColumn>>>,
    >,
    pruning: &Pruning,
    stats: &mut ExecStats,
) -> Result<Option<LatestWinners>> {
    if latest.key_cols.len() != 1 {
        return Ok(None);
    }
    let kidx = latest.key_cols[0];
    let is_symbol = plan
        .schema
        .get(kidx)
        .map(|c| c.ty == ColumnType::Symbol)
        .unwrap_or(false);
    if !is_symbol {
        return Ok(None);
    }
    let col_name = plan.schema[kidx].name.clone();
    let conjuncts = where_conjuncts(plan);
    let sym_filter: Option<Vec<u32>> =
        match grouped_symbol_ids(&conjuncts, &plan.schema, dict_ref, now_ns) {
            Some((gcol, _, ids)) if gcol == kidx => Some(ids),
            _ => None,
        };
    // Candidate seeks take slice/index tails directly (§10.2):
    // with tombstones present the no-WHERE shortcut would crown a
    // deleted row. Decline wholesale; the caller's backward scan
    // (mask-filtered via `where_mask`) handles the query instead.
    if sources.iter().any(|s| {
        s.deleted_state()
            .is_some_and(|d| d.any_deleted_in(0..s.row_count()))
    }) {
        return Ok(None);
    }
    // slot (symbol id, None = NULL) -> (ts, source idx, pos)
    let mut best: HashMap<Option<u32>, (i64, usize, usize)> = HashMap::new();
    let consider = |best: &mut HashMap<Option<u32>, (i64, usize, usize)>,
                    slot: Option<u32>,
                    ts: i64,
                    sidx: usize,
                    pos: usize| {
        let cand = (ts, sidx, pos);
        match best.get(&slot) {
            Some(&cur) if cur >= cand => {}
            _ => {
                best.insert(slot, cand);
            }
        }
    };
    let mut examined: u64 = 0;

    for (sidx, (source, date)) in sources.iter().zip(src_dates.iter()).enumerate() {
        stats.check_cancel()?;
        let rows = source.row_count();
        if rows == 0 {
            continue;
        }
        let ts_all: &[i64] = match source.column_slice(&plan.schema, latest.ts_idx) {
            Ok(ColumnSlice::Timestamp(v)) => v,
            _ => return Ok(None),
        };

        // --- Parted (clustered) slice seek ---
        if let Some((pcol, pi)) = source_parted(handle, *date, &plan.schema, source) {
            if pcol != kidx || pi.body_rows() != rows {
                return Ok(None); // tail / wrong key: generic fallback
            }
            let slots: Vec<Option<u32>> = match &sym_filter {
                Some(ids) => ids.iter().map(|&id| Some(id)).collect(),
                None => {
                    let mut v: Vec<Option<u32>> = (0..pi.num_symbols() as u32).map(Some).collect();
                    if !pi.null_slice().is_empty() {
                        v.push(None);
                    }
                    v
                }
            };
            slots.par_iter().for_each(|&slot| {
                let range = match slot {
                    Some(id) => pi.slice(id),
                    None => pi.null_slice(),
                };
                if let Some(last) = range.end.checked_sub(1) {
                    if last >= range.start {
                        touch_slice_at(&ColumnSlice::Timestamp(ts_all), last);
                    }
                }
            });
            for slot in slots {
                stats.check_cancel()?;
                let full = match slot {
                    Some(id) => pi.slice(id),
                    None => pi.null_slice(),
                };
                let range = slice_ts_intersect(ts_all, full, pruning.lo, pruning.hi);
                if range.is_empty() {
                    continue;
                }
                // Seek backwards blockwise (contiguous slice).
                let mut end = range.end;
                let mut found_pos: Option<usize> = None;
                while end > range.start && found_pos.is_none() {
                    stats.check_cancel()?;
                    if plan.where_expr.is_none() {
                        examined += 1;
                        found_pos = Some(end - 1);
                        break;
                    }
                    let block_start = end.saturating_sub(1024).max(range.start);
                    examined += (end - block_start) as u64;
                    let chunk = make_chunk(plan, source, block_start..end, dict_ref, now_ns)?;
                    let mask = where_mask(plan.where_expr.as_ref(), &chunk)?;
                    for i in (0..chunk.len).rev() {
                        if mask.get(i).copied().unwrap_or(false) {
                            found_pos = Some(block_start + i);
                            break;
                        }
                    }
                    end = block_start;
                }
                if let Some(pos) = found_pos {
                    let ts = ts_all.get(pos).copied().unwrap_or(i64::MIN);
                    consider(&mut best, slot, ts, sidx, pos);
                }
            }
            continue;
        }

        // --- Grouped-index seek on a ts-sorted partition ---
        if !source_ts_sorted(handle, *date, &plan.schema, source, Some(latest.ts_idx)) {
            return Ok(None);
        }
        let gi: Arc<crate::attributes::GroupIndex> = if handle.is_in_memory() {
            let Some(guard) = mem_guard.as_ref() else {
                return Ok(None);
            };
            let Some(columns) = guard.get(date) else {
                continue;
            };
            match columns.get(kidx) {
                Some(super::catalog::MemColumn::Symbol(symbols)) => {
                    match handle.mem_group_index(*date, kidx, symbols) {
                        Some(g) => g,
                        None => return Ok(None),
                    }
                }
                _ => return Ok(None),
            }
        } else {
            match disk_parts.get(sidx) {
                Some(p) => match p.group_index(&col_name) {
                    Ok(g) => g,
                    Err(_) => return Ok(None),
                },
                None => return Ok(None),
            }
        };
        let slots: Vec<Option<u32>> = match &sym_filter {
            Some(ids) => ids.iter().map(|&id| Some(id)).collect(),
            None => {
                let mut v: Vec<Option<u32>> = (0..gi.num_symbols() as u32)
                    .filter(|&id| gi.count(id) > 0)
                    .map(Some)
                    .collect();
                if !gi.null_positions().is_empty() {
                    v.push(None);
                }
                v
            }
        };
        slots.par_iter().for_each(|&slot| {
            let positions: &[u32] = match slot {
                Some(id) => gi.positions(id),
                None => gi.null_positions(),
            };
            if let Some(&last) = positions.last() {
                touch_slice_at(&ColumnSlice::Timestamp(ts_all), last as usize);
            }
        });
        for slot in slots {
            stats.check_cancel()?;
            let positions: &[u32] = match slot {
                Some(id) => gi.positions(id),
                None => gi.null_positions(),
            };
            if positions.is_empty() {
                continue;
            }
            // Ts window over ascending positions (sorted partition).
            let ts_at = |p: u32| ts_all.get(p as usize).copied().unwrap_or(i64::MIN);
            let lo_idx = pruning
                .lo
                .map_or(0, |v| positions.partition_point(|&p| ts_at(p) < v));
            let hi_idx = pruning.hi.map_or(positions.len(), |v| {
                positions.partition_point(|&p| ts_at(p) <= v)
            });
            if hi_idx <= lo_idx {
                continue;
            }
            // Walk backwards; single-row mask checks (the first
            // candidate almost always passes).
            let mut found_pos: Option<usize> = None;
            for &p in positions[lo_idx..hi_idx].iter().rev() {
                examined += 1;
                if examined & (CHUNK_ROWS as u64 - 1) == 0 {
                    stats.check_cancel()?;
                }
                if plan.where_expr.is_none() {
                    found_pos = Some(p as usize);
                    break;
                }
                let chunk = make_chunk(plan, source, p as usize..p as usize + 1, dict_ref, now_ns)?;
                let mask = where_mask(plan.where_expr.as_ref(), &chunk)?;
                if mask.first().copied().unwrap_or(false) {
                    found_pos = Some(p as usize);
                    break;
                }
            }
            if let Some(pos) = found_pos {
                consider(&mut best, slot, ts_at(pos as u32), sidx, pos);
            }
        }
    }

    let mut found: HashMap<Vec<KeyVal>, (usize, usize)> = HashMap::with_capacity(best.len());
    for (slot, (_ts, sidx, pos)) in best {
        let value = match slot {
            None => Value::Null,
            Some(id) => match dict_ref.get_str(id) {
                Some(s) => Value::Text(s.to_string()),
                None => Value::Null,
            },
        };
        found.insert(vec![asof_key_val(&value)], (sidx, pos));
    }
    stats.rows_scanned += examined;
    Ok(Some(found))
}

/// Fast path for `LATEST ON` on a single base table with sorted
/// partitions: scan newest→oldest partitions, backward within each,
/// stopping once every key has been found (for a single-symbol key,
/// the expected key set comes from the grouped indexes).
fn try_latest_on_fast(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Option<ResultSet>> {
    if !engine.use_attributes() {
        return Ok(None);
    }
    let Some(table) = &plan.table else {
        return Ok(None);
    };
    let Some(latest) = plan.latest_on.clone() else {
        return Ok(None);
    };
    let handle = match engine.lookup_table(table) {
        Ok(h) => h,
        Err(_) => return Ok(None),
    };
    if handle.designated_ts_index() != Some(latest.ts_idx) {
        return Ok(None);
    }
    let dict_ref: &SymSnapshot = dict.as_ref();
    let pruning = prune_partitions(plan, Some(latest.ts_idx), dict_ref, now_ns);
    if pruning.unknown_symbol {
        return Ok(None);
    }
    let all_dates = match handle.list_dates() {
        Ok(d) => d,
        Err(_) => return Ok(None),
    };
    stats.partitions_total += all_dates.len();
    let scanned: Vec<Date> = all_dates
        .iter()
        .copied()
        .filter(|date| date_in_pruning(*date, &pruning))
        .collect();

    let mem_guard: Option<
        std::sync::RwLockReadGuard<'_, BTreeMap<Date, Vec<super::catalog::MemColumn>>>,
    >;
    let mut disk_parts: Vec<Arc<crate::Partition>> = Vec::new();
    let mut disk_rows: Vec<usize> = Vec::new();
    let mut sources: Vec<PartitionSource<'_>> = Vec::new();
    let mut src_dates: Vec<Date> = Vec::new();
    if handle.is_in_memory() {
        mem_guard = handle.mem_guard();
        let Some(guard) = &mem_guard else {
            return Ok(None);
        };
        for date in &scanned {
            if let Some(columns) = guard.get(date) {
                let rc = columns.first().map_or(0, super::catalog::MemColumn::len);
                sources.push(PartitionSource::Mem {
                    columns,
                    row_count: rc,
                });
                src_dates.push(*date);
            }
        }
    } else {
        mem_guard = None;
        for snap in handle.disk_snapshots_grouped(&scanned) {
            match snap {
                Ok(snap) => {
                    disk_rows.push(snap.row_count);
                    disk_parts.push(snap.partition);
                }
                Err(_) => return Ok(None),
            }
        }
        for ((part, &rc), date) in disk_parts.iter().zip(disk_rows.iter()).zip(scanned.iter()) {
            sources.push(PartitionSource::Disk {
                partition: part.as_ref(),
                row_count: rc,
                deleted: part.deleted_state().cloned(),
            });
            src_dates.push(*date);
        }
    }

    // Per-symbol candidate seek (B4): parted slice tails / grouped
    // index last positions, no symbol-history scan. Declines
    // (`None`) on any unseekable partition -> backward scan below
    // (sorted partitions) or the generic executor.
    {
        let saved_rows_scanned = stats.rows_scanned;
        let candidate = latest_on_candidates(
            &handle,
            plan,
            &latest,
            dict_ref,
            now_ns,
            &sources,
            &src_dates,
            &disk_parts,
            &mem_guard,
            &pruning,
            stats,
        )?;
        if let Some(candidate_found) = candidate {
            stats.partitions_scanned += sources.len();
            let mut selected: Vec<(usize, usize)> = candidate_found.values().copied().collect();
            selected.sort_unstable();
            {
                let mut gi = 0;
                while gi < selected.len() {
                    let sidx = selected[gi].0;
                    let mut gj = gi + 1;
                    while gj < selected.len() && selected[gj].0 == sidx {
                        gj += 1;
                    }
                    let group = &selected[gi..gj];
                    for &j in &plan.referenced_columns {
                        if let Ok(slice) = sources[sidx].column_slice(&plan.schema, j) {
                            group
                                .par_iter()
                                .for_each(|&(_, pos)| touch_slice_at(&slice, pos));
                        }
                    }
                    gi = gj;
                }
            }
            let types: Vec<SqlType> = plan.schema.iter().map(SqlType::from_column_def).collect();
            let mut rel = Relation::empty_with_types(&types);
            for (sidx, pos) in &selected {
                for (j, col) in rel.cols.iter_mut().enumerate() {
                    if plan.referenced_columns.contains(&j) {
                        let slice = sources[*sidx].column_slice(&plan.schema, j)?;
                        push_slice_at(col, &slice, *pos);
                    } else {
                        col.extend_nulls(1);
                    }
                }
                rel.len += 1;
            }
            let mut out = plan.clone();
            out.where_expr = None;
            out.latest_on = None;
            return Ok(Some(run_plan_over_relation(
                &out,
                &rel,
                dict,
                now_ns,
                stats.cancel_token(),
            )?));
        }
        stats.rows_scanned = saved_rows_scanned;
    }

    // Sorted check on every scanned partition.
    let ts_name = plan
        .schema
        .get(latest.ts_idx)
        .map(|c| c.name.clone())
        .unwrap_or_default();
    for (idx, date) in src_dates.iter().enumerate() {
        let sorted = if handle.is_in_memory() {
            handle.mem_sorted_flag(*date)
        } else {
            disk_parts
                .get(idx)
                .map(|p| p.sorted_attr(&ts_name).unwrap_or(false))
                .unwrap_or(false)
        };
        if !sorted {
            return Ok(None);
        }
    }

    // Expected key count (single symbol key via grouped indexes).
    let expected: Option<usize> = if latest.key_cols.is_empty() {
        Some(1)
    } else if latest.key_cols.len() == 1 {
        let kidx = latest.key_cols[0];
        let is_symbol = plan
            .schema
            .get(kidx)
            .map(|c| c.ty == ColumnType::Symbol)
            .unwrap_or(false);
        if !is_symbol {
            None
        } else {
            let col_name = plan.schema[kidx].name.clone();
            let mut syms: std::collections::HashSet<u32> = std::collections::HashSet::new();
            let mut has_null = false;
            let mut ok = true;
            for (idx, date) in src_dates.iter().enumerate() {
                let gi = if handle.is_in_memory() {
                    let Some(guard) = &mem_guard else {
                        ok = false;
                        break;
                    };
                    let Some(columns) = guard.get(date) else {
                        continue;
                    };
                    match columns.get(kidx) {
                        Some(super::catalog::MemColumn::Symbol(symbols)) => {
                            handle.mem_group_index(*date, kidx, symbols)
                        }
                        _ => None,
                    }
                } else {
                    match disk_parts.get(idx) {
                        Some(p) => p.group_index(&col_name).ok(),
                        None => None,
                    }
                };
                match gi {
                    Some(gi) => {
                        for s in 0..gi.num_symbols() {
                            if gi.count(s as u32) > 0 {
                                syms.insert(s as u32);
                            }
                        }
                        if !gi.null_positions().is_empty() {
                            has_null = true;
                        }
                    }
                    None => {
                        ok = false;
                        break;
                    }
                }
            }
            if ok {
                Some(syms.len() + usize::from(has_null))
            } else {
                None
            }
        }
    } else {
        None
    };

    let ts_expr = Expr::Column {
        idx: latest.ts_idx,
        name: ts_name.clone(),
        ty: SqlType::Timestamp,
    };
    let key_exprs: Vec<Expr> = latest
        .key_cols
        .iter()
        .map(|&ci| Expr::Column {
            idx: ci,
            name: plan
                .columns
                .get(ci)
                .map(|c| c.name.clone())
                .unwrap_or_default(),
            ty: plan.columns.get(ci).map(|c| c.ty).unwrap_or(SqlType::Null),
        })
        .collect();

    let mut found: HashMap<Vec<KeyVal>, (usize, usize)> = HashMap::new();
    let mut visited: usize = 0;
    let mut examined: u64 = 0;
    'scan: for sidx in (0..sources.len()).rev() {
        visited += 1;
        stats.check_cancel()?;
        let rows = sources[sidx].row_count();
        let mut chunk_end = rows;
        while chunk_end > 0 {
            stats.check_cancel()?;
            let chunk_start = chunk_end.saturating_sub(CHUNK_ROWS);
            let range = chunk_start..chunk_end;
            let chunk = make_chunk(plan, &sources[sidx], range.clone(), dict_ref, now_ns)?;
            examined += chunk.len as u64;
            let mask = where_mask(plan.where_expr.as_ref(), &chunk)?;
            let key_vecs: Vec<Vector<'_>> = key_exprs
                .iter()
                .map(|e| eval_expr(e, &chunk))
                .collect::<Result<Vec<_>>>()?;
            let _ = eval_expr(&ts_expr, &chunk)?;
            for i in (0..chunk.len).rev() {
                if !mask[i] {
                    continue;
                }
                let key: Vec<KeyVal> = key_vecs
                    .iter()
                    .map(|v| asof_key_val(&v.get_value(i, dict_ref)))
                    .collect();
                if let std::collections::hash_map::Entry::Vacant(entry) = found.entry(key) {
                    entry.insert((sidx, range.start + i));
                    if let Some(exp) = expected {
                        if found.len() >= exp {
                            break 'scan;
                        }
                    }
                }
            }
            chunk_end = chunk_start;
        }
    }
    stats.partitions_scanned += visited;
    stats.rows_scanned += examined;

    let mut selected: Vec<(usize, usize)> = found.values().copied().collect();
    selected.sort_unstable();
    let types: Vec<SqlType> = plan.schema.iter().map(SqlType::from_column_def).collect();
    let mut rel = Relation::empty_with_types(&types);
    for (sidx, pos) in &selected {
        for (j, col) in rel.cols.iter_mut().enumerate() {
            if plan.referenced_columns.contains(&j) {
                let slice = sources[*sidx].column_slice(&plan.schema, j)?;
                push_slice_at(col, &slice, *pos);
            } else {
                col.extend_nulls(1);
            }
        }
        rel.len += 1;
    }
    let mut out = plan.clone();
    out.where_expr = None;
    out.latest_on = None;
    Ok(Some(run_plan_over_relation(
        &out,
        &rel,
        dict,
        now_ns,
        stats.cancel_token(),
    )?))
}

/// Literal for a rewritten scalar-subquery value, cast when its runtime
/// kind does not already match the planned type.
fn literal_for_type(value: Value, ty: SqlType) -> Expr {
    if value.is_null() {
        return Expr::Literal(Value::Null);
    }
    let fits = matches!(
        (ty, &value),
        (SqlType::Bool, Value::Bool(_))
            | (SqlType::Long, Value::Long(_))
            | (SqlType::Float, Value::Float(_))
            | (SqlType::Text, Value::Text(_))
            | (SqlType::Symbol, Value::Text(_))
            | (SqlType::Timestamp, Value::Timestamp(_))
            | (SqlType::Null, _)
    );
    if fits {
        Expr::Literal(value)
    } else {
        Expr::Cast {
            expr: Box::new(Expr::Literal(value)),
            target: ty,
        }
    }
}

/// Rewrite every subquery node in `expr` (executing uncorrelated
/// subqueries once) and rebuild the expression tree.
fn rewrite_expr(
    engine: &crate::Engine,
    expr: &Expr,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Expr> {
    // Flat AND/OR chains rewrite iteratively along the left spine
    // (Finding 8): operands rewrite left-to-right (subqueries in an
    // operand still execute in the same order), then the chain is
    // rebuilt left-leaning with each spine node's own type.
    if let Expr::Binary { op, .. } = expr {
        if matches!(op, BinaryOp::And | BinaryOp::Or) {
            let target_op = *op;
            let is_and = matches!(target_op, BinaryOp::And);
            let mut operands: Vec<&Expr> = Vec::new();
            let mut tys: Vec<SqlType> = Vec::new();
            let mut cur = expr;
            while let Expr::Binary {
                op: spine_op,
                left,
                right,
                ty,
            } = cur
            {
                let same = (is_and && matches!(spine_op, BinaryOp::And))
                    || (!is_and && matches!(spine_op, BinaryOp::Or));
                if !same {
                    break;
                }
                tys.push(*ty);
                operands.push(right.as_ref());
                cur = left.as_ref();
            }
            operands.push(cur);
            operands.reverse();
            tys.reverse();
            let mut iter = operands.into_iter();
            let first = iter.next().expect("non-empty AND/OR spine");
            let mut acc = rewrite_expr(engine, first, dict, now_ns, stats)?;
            for (operand, ty) in iter.zip(tys) {
                let rewritten = rewrite_expr(engine, operand, dict, now_ns, stats)?;
                acc = Expr::Binary {
                    op: target_op,
                    left: Box::new(acc),
                    right: Box::new(rewritten),
                    ty,
                };
            }
            return Ok(acc);
        }
    }
    Ok(match expr {
        Expr::Literal(_) | Expr::Column { .. } | Expr::Aggregate { .. } | Expr::Window { .. } => {
            expr.clone()
        }
        Expr::ScalarSubquery { plan, ty } => {
            let rs = execute_query(engine, plan, dict, now_ns, stats)?;
            let rows = rs.rows();
            if rows.len() > 1 {
                return Err(Error::TypeError(
                    "scalar subquery returned more than one row".into(),
                ));
            }
            let value = rows
                .first()
                .and_then(|r| r.first().cloned())
                .unwrap_or(Value::Null);
            literal_for_type(value, *ty)
        }
        Expr::InSubquery {
            expr: inner,
            plan,
            negated,
        } => {
            let rewritten = rewrite_expr(engine, inner, dict, now_ns, stats)?;
            let rs = execute_query(engine, plan, dict, now_ns, stats)?;
            let list = rs
                .rows()
                .into_iter()
                .map(|r| Expr::Literal(r.into_iter().next().unwrap_or(Value::Null)))
                .collect();
            Expr::InList {
                expr: Box::new(rewritten),
                list,
                negated: *negated,
            }
        }
        Expr::Exists { plan, negated } => {
            let rs = execute_query(engine, plan, dict, now_ns, stats)?;
            Expr::Literal(Value::Bool((rs.row_count() > 0) != *negated))
        }
        Expr::Unary {
            op,
            expr: inner,
            ty,
        } => Expr::Unary {
            op: *op,
            expr: Box::new(rewrite_expr(engine, inner, dict, now_ns, stats)?),
            ty: *ty,
        },
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => Expr::Binary {
            op: *op,
            left: Box::new(rewrite_expr(engine, left, dict, now_ns, stats)?),
            right: Box::new(rewrite_expr(engine, right, dict, now_ns, stats)?),
            ty: *ty,
        },
        Expr::IsNull {
            expr: inner,
            negated,
        } => Expr::IsNull {
            expr: Box::new(rewrite_expr(engine, inner, dict, now_ns, stats)?),
            negated: *negated,
        },
        Expr::InList {
            expr: inner,
            list,
            negated,
        } => {
            let rewritten = rewrite_expr(engine, inner, dict, now_ns, stats)?;
            let mut new_list = Vec::with_capacity(list.len());
            for e in list {
                new_list.push(rewrite_expr(engine, e, dict, now_ns, stats)?);
            }
            Expr::InList {
                expr: Box::new(rewritten),
                list: new_list,
                negated: *negated,
            }
        }
        Expr::Between {
            expr: inner,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(rewrite_expr(engine, inner, dict, now_ns, stats)?),
            low: Box::new(rewrite_expr(engine, low, dict, now_ns, stats)?),
            high: Box::new(rewrite_expr(engine, high, dict, now_ns, stats)?),
            negated: *negated,
        },
        Expr::Like {
            expr: inner,
            pattern,
            negated,
            case_insensitive,
        } => Expr::Like {
            expr: Box::new(rewrite_expr(engine, inner, dict, now_ns, stats)?),
            pattern: Box::new(rewrite_expr(engine, pattern, dict, now_ns, stats)?),
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => {
            let operand = match operand {
                Some(o) => Some(Box::new(rewrite_expr(engine, o, dict, now_ns, stats)?)),
                None => None,
            };
            let mut new_whens = Vec::with_capacity(whens.len());
            for (cond, res) in whens {
                new_whens.push((
                    rewrite_expr(engine, cond, dict, now_ns, stats)?,
                    rewrite_expr(engine, res, dict, now_ns, stats)?,
                ));
            }
            let else_result = match else_result {
                Some(e) => Some(Box::new(rewrite_expr(engine, e, dict, now_ns, stats)?)),
                None => None,
            };
            Expr::Case {
                operand,
                whens: new_whens,
                else_result,
                ty: *ty,
            }
        }
        Expr::Cast {
            expr: inner,
            target,
        } => Expr::Cast {
            expr: Box::new(rewrite_expr(engine, inner, dict, now_ns, stats)?),
            target: *target,
        },
        Expr::Function { name, args, ty } => {
            let mut new_args = Vec::with_capacity(args.len());
            for a in args {
                new_args.push(rewrite_expr(engine, a, dict, now_ns, stats)?);
            }
            Expr::Function {
                name: name.clone(),
                args: new_args,
                ty: *ty,
            }
        }
        Expr::Extract { field, expr: inner } => Expr::Extract {
            field: field.clone(),
            expr: Box::new(rewrite_expr(engine, inner, dict, now_ns, stats)?),
        },
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => Expr::IsDistinctFrom {
            left: Box::new(rewrite_expr(engine, left, dict, now_ns, stats)?),
            right: Box::new(rewrite_expr(engine, right, dict, now_ns, stats)?),
            negated: *negated,
        },
    })
}

/// Rewrite subqueries in a `JOIN ... ON` tree (derived/CTE bodies are
/// rewritten when they execute, via [`execute_query`]).
fn rewrite_source(
    engine: &crate::Engine,
    source: &SourcePlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<SourcePlan> {
    Ok(match source {
        SourcePlan::Join {
            left,
            right,
            join_type,
            on,
            using,
            output,
            tolerance_ns,
            strict,
        } => SourcePlan::Join {
            left: Box::new(rewrite_source(engine, left, dict, now_ns, stats)?),
            right: Box::new(rewrite_source(engine, right, dict, now_ns, stats)?),
            join_type: *join_type,
            on: match on {
                Some(e) => Some(rewrite_expr(engine, e, dict, now_ns, stats)?),
                None => None,
            },
            using: using.clone(),
            output: output.clone(),
            tolerance_ns: *tolerance_ns,
            strict: *strict,
        },
        other => other.clone(),
    })
}

/// Rewrite all expressions of one `SELECT` plan.
fn rewrite_select_plan(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<SelectPlan> {
    let mut out = plan.clone();
    if let Some(w) = &plan.where_expr {
        out.where_expr = Some(rewrite_expr(engine, w, dict, now_ns, stats)?);
    }
    let mut new_group = Vec::with_capacity(plan.group_by.len());
    for e in &plan.group_by {
        new_group.push(rewrite_expr(engine, e, dict, now_ns, stats)?);
    }
    out.group_by = new_group;
    if let Some(h) = &plan.having {
        out.having = Some(rewrite_expr(engine, h, dict, now_ns, stats)?);
    }
    for item in &mut out.projection {
        let e = item.expr.clone();
        item.expr = rewrite_expr(engine, &e, dict, now_ns, stats)?;
    }
    for item in &mut out.order_by {
        let e = item.expr.clone();
        item.expr = rewrite_expr(engine, &e, dict, now_ns, stats)?;
    }
    for def in &mut out.aggregates {
        if let Some(a) = def.arg.clone() {
            def.arg = Some(rewrite_expr(engine, &a, dict, now_ns, stats)?);
        }
    }
    if let Some(src) = &plan.source {
        out.source = Some(Box::new(rewrite_source(engine, src, dict, now_ns, stats)?));
    }
    Ok(out)
}

/// One column of a materialised relation (join / derived input).
/// Long/float/timestamp/symbol use storage sentinels for NULL so rows
/// move as typed slices; bool/text (only ever produced by
/// materialisation, never by storage scans) use `Option` vectors.
/// Symbol ids always index the query's dictionary snapshot: derived
/// symbol outputs arrive as text values and are stored as text.
#[derive(Clone)]
enum RelCol {
    Bool(Vec<Option<bool>>),
    Long(Vec<i64>),
    Float(Vec<f64>),
    Symbol(Vec<u32>),
    Timestamp(Vec<i64>),
    Text(Vec<Option<String>>),
    Numeric(Vec<Option<Decimal>>),
}

impl RelCol {
    /// Empty column (for building up by appends).
    fn empty_like(ty: SqlType) -> RelCol {
        match ty {
            SqlType::Bool => RelCol::Bool(Vec::new()),
            // Materialised relations carry Short/Int widened to Long
            // and Real widened to Float (sentinel-mapped); the declared
            // SqlType converts back at result time.
            SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null => {
                RelCol::Long(Vec::new())
            }
            SqlType::Real | SqlType::Float => RelCol::Float(Vec::new()),
            SqlType::Symbol => RelCol::Symbol(Vec::new()),
            SqlType::Timestamp => RelCol::Timestamp(Vec::new()),
            SqlType::Text => RelCol::Text(Vec::new()),
            SqlType::Numeric(_) => RelCol::Numeric(Vec::new()),
        }
    }

    /// Append `count` NULLs.
    fn extend_nulls(&mut self, count: usize) {
        match self {
            RelCol::Bool(v) => v.resize(v.len() + count, None),
            RelCol::Long(v) => v.resize(v.len() + count, LONG_NULL),
            RelCol::Float(v) => v.resize(v.len() + count, f64::NAN),
            RelCol::Symbol(v) => v.resize(v.len() + count, SYMBOL_NULL),
            RelCol::Timestamp(v) => v.resize(v.len() + count, i64::MIN),
            RelCol::Text(v) => v.resize(v.len() + count, None),
            RelCol::Numeric(v) => v.resize(v.len() + count, None),
        }
    }

    /// Gather rows by optional indexes (`None` yields NULL).
    fn gather(&self, idxs: &[Option<usize>]) -> RelCol {
        match self {
            RelCol::Bool(v) => RelCol::Bool(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).copied().flatten()))
                    .collect(),
            ),
            RelCol::Long(v) => RelCol::Long(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).copied()).unwrap_or(LONG_NULL))
                    .collect(),
            ),
            RelCol::Float(v) => RelCol::Float(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).copied()).unwrap_or(f64::NAN))
                    .collect(),
            ),
            RelCol::Symbol(v) => RelCol::Symbol(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).copied()).unwrap_or(SYMBOL_NULL))
                    .collect(),
            ),
            RelCol::Timestamp(v) => RelCol::Timestamp(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).copied()).unwrap_or(i64::MIN))
                    .collect(),
            ),
            RelCol::Text(v) => RelCol::Text(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).and_then(|x| x.as_ref().cloned())))
                    .collect(),
            ),
            RelCol::Numeric(v) => RelCol::Numeric(
                idxs.iter()
                    .map(|o| o.and_then(|i| v.get(i).cloned().flatten()))
                    .collect(),
            ),
        }
    }
}

/// A materialised relation: column vectors plus row count.
#[derive(Clone)]
struct Relation {
    cols: Vec<RelCol>,
    len: usize,
}

impl Relation {
    fn empty_with_types(types: &[SqlType]) -> Relation {
        Relation {
            cols: types.iter().map(|&t| RelCol::empty_like(t)).collect(),
            len: 0,
        }
    }
}

/// Build a relation from row-wise values with declared types. Symbol
/// outputs become text columns (their ids would not index the query
/// dictionary); `Null`-typed outputs become text columns of NULLs.
fn relation_from_rows(rows: &[Vec<Value>], types: &[SqlType]) -> Relation {
    let mut cols: Vec<RelCol> = types.iter().map(|&t| RelCol::empty_like(t)).collect();
    for row in rows {
        for (j, col) in cols.iter_mut().enumerate() {
            let value = row.get(j).cloned().unwrap_or(Value::Null);
            match (col, value) {
                (RelCol::Bool(v), Value::Bool(b)) => v.push(Some(b)),
                (RelCol::Bool(v), _) => v.push(None),
                (RelCol::Long(v), Value::Long(x)) => v.push(x),
                (RelCol::Long(v), Value::Float(f)) => v.push(f.round_ties_even() as i64),
                (RelCol::Long(v), _) => v.push(LONG_NULL),
                (RelCol::Float(v), Value::Float(f)) => v.push(f),
                (RelCol::Float(v), Value::Long(x)) => v.push(x as f64),
                (RelCol::Float(v), _) => v.push(f64::NAN),
                (RelCol::Symbol(v), Value::Text(_)) => {
                    // Unreachable: Symbol outputs map to Text below.
                    v.push(SYMBOL_NULL)
                }
                (RelCol::Symbol(v), _) => v.push(SYMBOL_NULL),
                (RelCol::Timestamp(v), Value::Timestamp(ns)) => v.push(ns),
                (RelCol::Timestamp(v), Value::Long(x)) => v.push(x),
                (RelCol::Timestamp(v), _) => v.push(i64::MIN),
                (RelCol::Text(v), Value::Text(s)) => v.push(Some(s)),
                (RelCol::Text(v), Value::Null) => v.push(None),
                (RelCol::Text(v), other) => v.push(other.to_text()),
                (RelCol::Numeric(v), Value::Numeric(d)) => v.push(Some(d.clone())),
                (RelCol::Numeric(v), Value::Long(x)) => v.push(Some(Decimal::from_i64(x))),
                (RelCol::Numeric(v), Value::Float(f)) => v.push(Some(Decimal::from_f64(f))),
                (RelCol::Numeric(v), _) => v.push(None),
            }
        }
    }
    // Symbol-typed outputs were built as Symbol columns above only if
    // `empty_like` chose Symbol; rebuild them as Text from the rows.
    for (j, ty) in types.iter().enumerate() {
        if *ty == SqlType::Symbol {
            let mut v: Vec<Option<String>> = Vec::with_capacity(rows.len());
            for row in rows {
                match row.get(j) {
                    Some(Value::Text(s)) => v.push(Some(s.clone())),
                    _ => v.push(None),
                }
            }
            cols[j] = RelCol::Text(v);
        }
    }
    Relation {
        len: rows.len(),
        cols,
    }
}

/// Chunk view over a slice of a materialised relation.
fn relation_chunk<'a>(
    rel: &'a Relation,
    range: std::ops::Range<usize>,
    dict: &'a SymSnapshot,
    now_ns: i64,
) -> ChunkView<'a> {
    fn clamp<'a, T>(v: &'a [T], range: &std::ops::Range<usize>) -> &'a [T] {
        let start = range.start.min(v.len());
        let end = range.end.min(v.len()).max(start);
        v.get(start..end).unwrap_or(&[])
    }
    let len = range.end.saturating_sub(range.start);
    let mut slices: Vec<Option<ChunkCol<'a>>> = Vec::with_capacity(rel.cols.len());
    for col in &rel.cols {
        slices.push(Some(match col {
            RelCol::Bool(v) => ChunkCol::BoolOpt(clamp(v, &range)),
            RelCol::Long(v) => ChunkCol::Storage(ColumnSlice::Long(clamp(v, &range))),
            RelCol::Float(v) => ChunkCol::Storage(ColumnSlice::Float(clamp(v, &range))),
            RelCol::Symbol(v) => ChunkCol::Storage(ColumnSlice::Symbol(clamp(v, &range))),
            RelCol::Timestamp(v) => ChunkCol::Storage(ColumnSlice::Timestamp(clamp(v, &range))),
            RelCol::Text(v) => ChunkCol::Text(clamp(v, &range)),
            RelCol::Numeric(v) => ChunkCol::Numeric(clamp(v, &range)),
        }));
    }
    ChunkView {
        slices,
        len,
        deleted: None,
        base_row: 0,
        dict,
        now_ns,
    }
}

/// Keep only rows where every predicate evaluates to `true`.
fn filter_relation(
    rel: &Relation,
    preds: &[Expr],
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Relation> {
    check_token(cancel)?;
    if preds.is_empty() {
        return Ok(rel.clone());
    }
    let mut keep: Vec<Option<usize>> = Vec::with_capacity(rel.len);
    let mut start = 0;
    while start < rel.len {
        check_token(cancel)?;
        let end = (start + CHUNK_ROWS).min(rel.len);
        let chunk = relation_chunk(rel, start..end, dict, now_ns);
        let mut mask = vec![true; chunk.len];
        for pred in preds {
            let tri = eval_tri(pred, &chunk)?;
            for (i, t) in tri.iter().enumerate() {
                if *t != 1 {
                    mask[i] = false;
                }
            }
        }
        for (i, &k) in mask.iter().enumerate() {
            keep.push(if k { Some(start + i) } else { None });
        }
        start = end;
    }
    let kept: Vec<usize> = keep.into_iter().flatten().collect();
    let opt: Vec<Option<usize>> = kept.iter().map(|&i| Some(i)).collect();
    Ok(Relation {
        len: kept.len(),
        cols: rel.cols.iter().map(|c| c.gather(&opt)).collect(),
    })
}

/// Output schema of a source node (mirrors the planner's computation;
/// join outputs are stored on the node).
fn source_output_columns(
    engine: &crate::Engine,
    source: &SourcePlan,
) -> Result<Vec<CombinedColumn>> {
    Ok(match source {
        SourcePlan::Table {
            name,
            alias,
            column_aliases,
        } => {
            let handle = engine.lookup_table(name)?;
            let qualifier = alias.clone().unwrap_or_else(|| name.clone());
            let underlying = if alias.is_some() {
                Some(name.clone())
            } else {
                None
            };
            let mut cols: Vec<CombinedColumn> = handle
                .schema()
                .iter()
                .map(|c| CombinedColumn {
                    qualifier: qualifier.clone(),
                    underlying: underlying.clone(),
                    name: c.name.clone(),
                    ty: SqlType::from_column_def(c),
                })
                .collect();
            rename_output_columns(&mut cols, column_aliases)?;
            cols
        }
        SourcePlan::Derived {
            query,
            qualifier,
            column_aliases,
        } => {
            let mut cols = query.output_columns();
            for col in &mut cols {
                col.qualifier = qualifier.clone();
            }
            rename_output_columns(&mut cols, column_aliases)?;
            cols
        }
        SourcePlan::CteRef {
            query,
            name,
            alias,
            column_aliases,
            cte_column_aliases,
        } => {
            let mut cols = query.output_columns();
            rename_output_columns(&mut cols, cte_column_aliases)?;
            let qualifier = alias.clone().unwrap_or_else(|| name.clone());
            for col in &mut cols {
                col.qualifier = qualifier.clone();
                col.underlying = Some(name.clone());
            }
            rename_output_columns(&mut cols, column_aliases)?;
            cols
        }
        SourcePlan::Join { output, .. } => output.clone(),
    })
}

fn rename_output_columns(cols: &mut [CombinedColumn], aliases: &[String]) -> Result<()> {
    if aliases.len() > cols.len() {
        return Err(Error::TypeError(format!(
            "table alias has {} column names for {} columns",
            aliases.len(),
            cols.len()
        )));
    }
    for (col, alias) in cols.iter_mut().zip(aliases.iter()) {
        col.name = alias.clone();
    }
    Ok(())
}

/// Append the kept rows of one storage slice to a relation column.
fn append_slice_rows(col: &mut RelCol, slice: &ColumnSlice<'_>, mask: Option<&[bool]>) {
    let n = match slice {
        ColumnSlice::Bool(v) => v.len(),
        ColumnSlice::Short(v) => v.len(),
        ColumnSlice::Int(v) => v.len(),
        ColumnSlice::Long(v) => v.len(),
        ColumnSlice::Real(v) => v.len(),
        ColumnSlice::Float(v) => v.len(),
        ColumnSlice::Symbol(v) => v.len(),
        ColumnSlice::Timestamp(v) => v.len(),
        ColumnSlice::Numeric8 { coeff, .. } => coeff.len(),
        ColumnSlice::Numeric16 { coeff, .. } => coeff.len(),
    };
    let keep_all = mask.is_none_or(|m| m.iter().all(|&k| k));
    match (&mut *col, slice) {
        (RelCol::Bool(out), ColumnSlice::Bool(v)) => {
            if keep_all {
                out.extend(v.iter().map(|&b| Some(b != 0)));
            } else {
                let m = mask.unwrap_or(&[]);
                for (i, &b) in v.iter().enumerate() {
                    if m.get(i).copied().unwrap_or(false) {
                        out.push(Some(b != 0));
                    }
                }
            }
        }
        (RelCol::Long(out), ColumnSlice::Long(v)) => {
            if keep_all {
                out.extend_from_slice(v);
            } else {
                let m = mask.unwrap_or(&[]);
                for (i, &x) in v.iter().enumerate() {
                    if m.get(i).copied().unwrap_or(false) {
                        out.push(x);
                    }
                }
            }
        }
        (RelCol::Float(out), ColumnSlice::Float(v)) => {
            if keep_all {
                out.extend_from_slice(v);
            } else {
                let m = mask.unwrap_or(&[]);
                for (i, &x) in v.iter().enumerate() {
                    if m.get(i).copied().unwrap_or(false) {
                        out.push(x);
                    }
                }
            }
        }
        // Narrow storage widened into the executor's scratch
        // representations (sentinel-mapped); the typed Short/Int/
        // Real relation columns arrive with the SQL layer (task N2).
        (RelCol::Long(out), ColumnSlice::Short(v)) => {
            let m = mask.unwrap_or(&[]);
            for (i, &x) in v.iter().enumerate() {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push(widen_short(x));
                }
            }
        }
        (RelCol::Long(out), ColumnSlice::Int(v)) => {
            let m = mask.unwrap_or(&[]);
            for (i, &x) in v.iter().enumerate() {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push(widen_int(x));
                }
            }
        }
        (RelCol::Float(out), ColumnSlice::Real(v)) => {
            let m = mask.unwrap_or(&[]);
            for (i, &x) in v.iter().enumerate() {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push(x as f64);
                }
            }
        }
        (RelCol::Numeric(out), ColumnSlice::Numeric8 { coeff, scale }) => {
            let m = mask.unwrap_or(&[]);
            for (i, &x) in coeff.iter().enumerate() {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push((x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale)));
                }
            }
        }
        (RelCol::Numeric(out), ColumnSlice::Numeric16 { coeff, scale }) => {
            let m = mask.unwrap_or(&[]);
            for (i, &x) in coeff.iter().enumerate() {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push((x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale)));
                }
            }
        }
        (RelCol::Symbol(out), ColumnSlice::Symbol(v)) => {
            if keep_all {
                out.extend_from_slice(v);
            } else {
                let m = mask.unwrap_or(&[]);
                for (i, &x) in v.iter().enumerate() {
                    if m.get(i).copied().unwrap_or(false) {
                        out.push(x);
                    }
                }
            }
        }
        (RelCol::Timestamp(out), ColumnSlice::Timestamp(v)) => {
            if keep_all {
                out.extend_from_slice(v);
            } else {
                let m = mask.unwrap_or(&[]);
                for (i, &x) in v.iter().enumerate() {
                    if m.get(i).copied().unwrap_or(false) {
                        out.push(x);
                    }
                }
            }
        }
        _ => {
            // Type-mismatched storage (should not happen for base
            // tables): fill NULLs for the kept rows.
            let kept = match mask {
                None => n,
                Some(m) => m.iter().filter(|&&k| k).count(),
            };
            col.extend_nulls(kept);
        }
    }
}

/// Materialise one base table as a relation, opening only `needed`
/// columns (plus predicate columns) and pruning partitions with the
/// pushed-down predicates (leaf-schema indexes).
fn materialize_table(
    engine: &crate::Engine,
    name: &str,
    needed: &std::collections::HashSet<usize>,
    preds: &[Expr],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Relation> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let handle = engine.lookup_table(name)?;
    let schema = handle.schema().to_vec();
    let types: Vec<SqlType> = schema.iter().map(SqlType::from_column_def).collect();
    let mut out = Relation::empty_with_types(&types);

    let mut open: std::collections::BTreeSet<usize> = needed.iter().copied().collect();
    for pred in preds {
        let mut cols = std::collections::BTreeSet::new();
        pred.collect_columns(&mut cols);
        open.extend(cols);
    }

    let combined: Option<Expr> = if preds.is_empty() {
        None
    } else {
        let mut acc = preds[0].clone();
        for p in &preds[1..] {
            acc = Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(acc),
                right: Box::new(p.clone()),
                ty: SqlType::Bool,
            };
        }
        Some(acc)
    };
    let pruning = prune_from_where(
        combined.as_ref(),
        handle.designated_ts_index(),
        dict_ref,
        now_ns,
    );
    let all_dates = handle.list_dates()?;
    stats.partitions_total += all_dates.len();
    if pruning.unknown_symbol {
        return Ok(out);
    }
    let scanned_dates: Vec<Date> = all_dates
        .iter()
        .copied()
        .filter(|date| date_in_pruning(*date, &pruning))
        .collect();
    stats.partitions_scanned += scanned_dates.len();

    // Gather partition sources (mirrors `execute_select` lifetimes).
    let mut snapshots: Vec<Arc<crate::Partition>> = Vec::new();
    let mut snap_rows: Vec<usize> = Vec::new();
    let mem_guard;
    let mut sources: Vec<PartitionSource<'_>> = Vec::new();
    let mut src_dates: Vec<Date> = Vec::new();
    if handle.is_in_memory() {
        mem_guard = handle.mem_guard();
        if let Some(guard) = &mem_guard {
            for date in &scanned_dates {
                if let Some(columns) = guard.get(date) {
                    let row_count = columns.first().map_or(0, super::catalog::MemColumn::len);
                    sources.push(PartitionSource::Mem { columns, row_count });
                    src_dates.push(*date);
                }
            }
        }
    } else {
        for snap in handle.disk_snapshots_grouped(&scanned_dates) {
            let snap = snap?;
            snap_rows.push(snap.row_count);
            snapshots.push(snap.partition);
        }
        for (partition, &rc) in snapshots.iter().zip(snap_rows.iter()) {
            sources.push(PartitionSource::Disk {
                partition: partition.as_ref(),
                row_count: rc,
                deleted: partition.deleted_state().cloned(),
            });
        }
        src_dates = scanned_dates.clone();
    }
    let prof = exec_profile_enabled();
    let t_sel = prof.then(std::time::Instant::now);
    let sel_pairs: Vec<(SourceSelection, Vec<bool>)> = sources
        .iter()
        .zip(src_dates.iter())
        .map(|(source, date)| {
            attr_selection(
                &handle,
                *date,
                &schema,
                source,
                handle.designated_ts_index(),
                &pruning,
                preds,
                dict_ref,
                now_ns,
                engine.use_attributes(),
            )
        })
        .collect();
    stats.rows_scanned += sel_pairs.iter().map(|(s, _)| s.len() as u64).sum::<u64>();
    for (source, (sel, _)) in sources.iter().zip(sel_pairs.iter()) {
        attr_stats_add(stats, source.row_count(), sel);
    }
    let sel_ms = t_sel.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3);
    let t_gather = prof.then(std::time::Instant::now);

    for (src_idx, source) in sources.iter().enumerate() {
        stats.check_cancel()?;
        // Conjuncts the selection already enforces exactly (see
        // `selection_enforced_mask`) are not re-evaluated per row.
        let enforced = &sel_pairs[src_idx].1;
        let live_preds: Vec<&Expr> = if enforced.len() == preds.len() {
            preds
                .iter()
                .zip(enforced.iter())
                .filter(|(_, ex)| !**ex)
                .map(|(p, _)| p)
                .collect()
        } else {
            preds.iter().collect()
        };
        if let SourceSelection::Positions(positions) = &sel_pairs[src_idx].0 {
            for pos_chunk in positions.chunks(CHUNK_ROWS) {
                stats.check_cancel()?;
                // Tombstoned positions never reach the gather (§10.2):
                // index position lists are supersets under a bitmap.
                let owned_positions: Vec<u32>;
                let pos_chunk: &[u32] = if let Some(state) = source.deleted_state() {
                    owned_positions = pos_chunk
                        .iter()
                        .copied()
                        .filter(|&p| !state.is_deleted(p as usize))
                        .collect();
                    &owned_positions
                } else {
                    pos_chunk
                };
                let mut gathered: Vec<Option<GatheredCol>> =
                    (0..schema.len()).map(|_| None).collect();
                for &idx in &open {
                    if idx < schema.len() {
                        let slice = source.column_slice(&schema, idx)?;
                        gathered[idx] = Some(gather_probe_slice(&slice, pos_chunk));
                    }
                }
                let mut slices: Vec<Option<ChunkCol<'_>>> =
                    (0..schema.len()).map(|_| None).collect();
                for (idx, g) in gathered.iter().enumerate() {
                    if let Some(g) = g {
                        slices[idx] = Some(g.chunk_col());
                    }
                }
                let chunk = ChunkView {
                    slices,
                    len: pos_chunk.len(),
                    // Positions above are already live-filtered.
                    deleted: None,
                    base_row: 0,
                    dict: dict_ref,
                    now_ns,
                };
                let mask: Option<Vec<bool>> = if live_preds.is_empty() {
                    None
                } else {
                    let mut m = vec![true; chunk.len];
                    for pred in &live_preds {
                        let tri = eval_tri(pred, &chunk)?;
                        for (i, t) in tri.iter().enumerate() {
                            if *t != 1 {
                                m[i] = false;
                            }
                        }
                    }
                    Some(m)
                };
                let kept_count = match &mask {
                    None => chunk.len,
                    Some(m) => m.iter().filter(|&&k| k).count(),
                };
                for (idx, col) in out.cols.iter_mut().enumerate() {
                    match gathered.get(idx).and_then(|g| g.as_ref()) {
                        Some(g) => {
                            if kept_count == pos_chunk.len() {
                                append_gathered_all(col, g);
                            } else {
                                for i in 0..pos_chunk.len() {
                                    let keep = match &mask {
                                        None => true,
                                        Some(m) => m.get(i).copied().unwrap_or(false),
                                    };
                                    if keep {
                                        push_gathered_at(col, g, i);
                                    }
                                }
                            }
                        }
                        None => col.extend_nulls(kept_count),
                    }
                }
                out.len += kept_count;
            }
            continue;
        }
        let scan_ranges: Vec<std::ops::Range<usize>> = match &sel_pairs[src_idx].0 {
            SourceSelection::Range(r) => vec![r.clone()],
            SourceSelection::Ranges(rs) => rs.clone(),
            SourceSelection::Positions(_) => std::iter::once(0..source.row_count()).collect(),
        };
        for sel_range in &scan_ranges {
            let rows = sel_range.end;
            let mut start = sel_range.start;
            while start < rows {
                stats.check_cancel()?;
                let end = (start + CHUNK_ROWS).min(rows);
                let range = start..end;
                // Chunk view over just the opened columns (for predicates).
                let mut slices: Vec<Option<ChunkCol<'_>>> =
                    (0..schema.len()).map(|_| None).collect();
                let mut slice_map: std::collections::HashMap<usize, ColumnSlice<'_>> =
                    std::collections::HashMap::new();
                for &idx in &open {
                    if idx < schema.len() {
                        let slice = sub_slice(source.column_slice(&schema, idx)?, range.clone());
                        slice_map.insert(idx, slice);
                    }
                }
                for (&idx, slice) in &slice_map {
                    // `ColumnSlice` is not Copy for all variants by
                    // reference sharing; rebuild the borrow via match.
                    slices[idx] = Some(match slice {
                        ColumnSlice::Bool(v) => ChunkCol::Storage(ColumnSlice::Bool(v)),
                        ColumnSlice::Short(v) => ChunkCol::Storage(ColumnSlice::Short(v)),
                        ColumnSlice::Int(v) => ChunkCol::Storage(ColumnSlice::Int(v)),
                        ColumnSlice::Long(v) => ChunkCol::Storage(ColumnSlice::Long(v)),
                        ColumnSlice::Real(v) => ChunkCol::Storage(ColumnSlice::Real(v)),
                        ColumnSlice::Float(v) => ChunkCol::Storage(ColumnSlice::Float(v)),
                        ColumnSlice::Symbol(v) => ChunkCol::Storage(ColumnSlice::Symbol(v)),
                        ColumnSlice::Timestamp(v) => ChunkCol::Storage(ColumnSlice::Timestamp(v)),
                        ColumnSlice::Numeric8 { coeff, scale } => {
                            ChunkCol::Storage(ColumnSlice::Numeric8 {
                                coeff,
                                scale: *scale,
                            })
                        }
                        ColumnSlice::Numeric16 { coeff, scale } => {
                            ChunkCol::Storage(ColumnSlice::Numeric16 {
                                coeff,
                                scale: *scale,
                            })
                        }
                    });
                }
                let chunk = ChunkView {
                    slices,
                    len: range.end - range.start,
                    deleted: source.deleted_state().cloned(),
                    base_row: range.start,
                    dict: dict_ref,
                    now_ns,
                };
                // A selection may already enforce every predicate
                // (`live_preds` empty) yet still name tombstoned
                // rows: build the mask whenever this range has bits.
                let mask: Option<Vec<bool>> = if live_preds.is_empty() && !chunk.any_deleted() {
                    None
                } else {
                    let mut m = vec![true; chunk.len];
                    for pred in &live_preds {
                        let tri = eval_tri(pred, &chunk)?;
                        for (i, t) in tri.iter().enumerate() {
                            if *t != 1 {
                                m[i] = false;
                            }
                        }
                    }
                    if chunk.any_deleted() {
                        for (i, keep) in m.iter_mut().enumerate() {
                            if *keep && chunk.deleted_at(i) {
                                *keep = false;
                            }
                        }
                    }
                    Some(m)
                };
                let kept_count = match &mask {
                    None => chunk.len,
                    Some(m) => m.iter().filter(|&&k| k).count(),
                };
                // Keep-all mask: hand `None` to the append so it
                // copies slices directly instead of re-scanning the
                // mask once per column.
                let append_mask = if kept_count == chunk.len {
                    None
                } else {
                    mask.as_deref()
                };
                for (idx, col) in out.cols.iter_mut().enumerate() {
                    match slice_map.get(&idx) {
                        Some(slice) => append_slice_rows(col, slice, append_mask),
                        None => col.extend_nulls(kept_count),
                    }
                }
                out.len += kept_count;
                start = end;
            }
            if rows == 0 {
                // No rows to copy; nothing to append.
            }
        }
    }

    if prof {
        eprintln!(
            "[exec-profile] materialize_table sel_ms={sel_ms:.3} gather_ms={:.3} rows={}",
            t_gather.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3),
            out.len
        );
    }
    // Column-opened evidence (disk files actually opened; in-memory
    // names of the opened columns).
    if handle.is_in_memory() {
        for &idx in &open {
            if let Some(def) = schema.get(idx) {
                if !stats.columns_opened.contains(&def.name) {
                    stats.columns_opened.push(def.name.clone());
                }
            }
        }
    } else {
        for source in &sources {
            for name in source.opened_columns() {
                if !stats.columns_opened.contains(&name) {
                    stats.columns_opened.push(name);
                }
            }
        }
    }
    Ok(out)
}

/// Materialise a derived table / CTE body by executing its query.
fn materialize_query_relation(
    engine: &crate::Engine,
    query: &QueryPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Relation> {
    let rs = execute_query(engine, query, dict, now_ns, stats)?;
    let types = query.output_types();
    Ok(relation_from_rows(&rs.rows(), &types))
}

/// Rebuild `expr` with column indexes remapped through `map`
/// (`None` leaves the index unchanged; used only for indexes that
/// cannot occur in the expression being remapped).
fn remap_expr_columns(expr: &Expr, map: &[Option<usize>]) -> Expr {
    // Flat AND/OR chains rebuild iteratively along the left spine
    // (Finding 8), preserving each spine node's own type.
    if let Expr::Binary { op, .. } = expr {
        if matches!(op, BinaryOp::And | BinaryOp::Or) {
            let target_op = *op;
            let is_and = matches!(target_op, BinaryOp::And);
            let mut operands: Vec<&Expr> = Vec::new();
            let mut tys: Vec<SqlType> = Vec::new();
            let mut cur = expr;
            while let Expr::Binary {
                op: spine_op,
                left,
                right,
                ty,
            } = cur
            {
                let same = (is_and && matches!(spine_op, BinaryOp::And))
                    || (!is_and && matches!(spine_op, BinaryOp::Or));
                if !same {
                    break;
                }
                tys.push(*ty);
                operands.push(right.as_ref());
                cur = left.as_ref();
            }
            operands.push(cur);
            operands.reverse();
            tys.reverse();
            let mut iter = operands.into_iter();
            let first = iter.next().expect("non-empty AND/OR spine");
            let mut acc = remap_expr_columns(first, map);
            for (operand, ty) in iter.zip(tys) {
                let rewritten = remap_expr_columns(operand, map);
                acc = Expr::Binary {
                    op: target_op,
                    left: Box::new(acc),
                    right: Box::new(rewritten),
                    ty,
                };
            }
            return acc;
        }
    }
    let remap = |e: &Expr| remap_expr_columns(e, map);
    match expr {
        Expr::Column { idx, name, ty } => Expr::Column {
            idx: map.get(*idx).copied().flatten().unwrap_or(*idx),
            name: name.clone(),
            ty: *ty,
        },
        Expr::Unary {
            op,
            expr: inner,
            ty,
        } => Expr::Unary {
            op: *op,
            expr: Box::new(remap(inner)),
            ty: *ty,
        },
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => Expr::Binary {
            op: *op,
            left: Box::new(remap(left)),
            right: Box::new(remap(right)),
            ty: *ty,
        },
        Expr::IsNull {
            expr: inner,
            negated,
        } => Expr::IsNull {
            expr: Box::new(remap(inner)),
            negated: *negated,
        },
        Expr::InList {
            expr: inner,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(remap(inner)),
            list: list.iter().map(&remap).collect(),
            negated: *negated,
        },
        Expr::Between {
            expr: inner,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(remap(inner)),
            low: Box::new(remap(low)),
            high: Box::new(remap(high)),
            negated: *negated,
        },
        Expr::Like {
            expr: inner,
            pattern,
            negated,
            case_insensitive,
        } => Expr::Like {
            expr: Box::new(remap(inner)),
            pattern: Box::new(remap(pattern)),
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => Expr::Case {
            operand: operand.as_ref().map(|o| Box::new(remap(o))),
            whens: whens.iter().map(|(c, r)| (remap(c), remap(r))).collect(),
            else_result: else_result.as_ref().map(|e| Box::new(remap(e))),
            ty: *ty,
        },
        Expr::Cast {
            expr: inner,
            target,
        } => Expr::Cast {
            expr: Box::new(remap(inner)),
            target: *target,
        },
        Expr::Function { name, args, ty } => Expr::Function {
            name: name.clone(),
            args: args.iter().map(&remap).collect(),
            ty: *ty,
        },
        Expr::Extract { field, expr: inner } => Expr::Extract {
            field: field.clone(),
            expr: Box::new(remap(inner)),
        },
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => Expr::IsDistinctFrom {
            left: Box::new(remap(left)),
            right: Box::new(remap(right)),
            negated: *negated,
        },
        other => other.clone(),
    }
}

/// Column indexes referenced by `expr`.
fn expr_column_set(expr: &Expr) -> std::collections::BTreeSet<usize> {
    let mut out = std::collections::BTreeSet::new();
    expr.collect_columns(&mut out);
    out
}

/// Split pushed `WHERE` conjuncts (over a join's output positions)
/// into left-side predicates (left output positions), right-side
/// predicates (remapped to right output positions) and post-join
/// predicates. Mixed predicates and, for `LEFT JOIN`, right-side
/// predicates are never pushed below the join. Shared by the
/// materialised executor and the streaming join pipeline.
fn split_join_where(
    preds: &[Expr],
    lwidth: usize,
    join_type: JoinType,
    right_keep: &[usize],
    output_len: usize,
) -> (Vec<Expr>, Vec<Expr>, Vec<Expr>) {
    let mut left_preds: Vec<Expr> = Vec::new();
    let mut right_preds: Vec<Expr> = Vec::new();
    let mut post_preds: Vec<Expr> = Vec::new();
    let mut right_remap: Vec<Option<usize>> = vec![None; output_len];
    for (rank, &rpos) in right_keep.iter().enumerate() {
        if lwidth + rank < right_remap.len() {
            right_remap[lwidth + rank] = Some(rpos);
        }
    }
    for pred in preds {
        let cols = expr_column_set(pred);
        if cols.is_empty() {
            post_preds.push(pred.clone());
        } else if cols.iter().all(|&c| c < lwidth) {
            left_preds.push(pred.clone());
        } else if cols.iter().all(|&c| c >= lwidth) {
            if join_type == JoinType::Left || join_type == JoinType::Asof {
                post_preds.push(pred.clone());
            } else {
                right_preds.push(remap_expr_columns(pred, &right_remap));
            }
        } else {
            post_preds.push(pred.clone());
        }
    }
    (left_preds, right_preds, post_preds)
}

/// Execute a source tree into a relation. `needed` holds output
/// positions the parent actually uses (column pruning); `preds` are
/// pushed-down conjuncts over this node's output positions.
fn execute_source(
    engine: &crate::Engine,
    source: &SourcePlan,
    needed: &std::collections::HashSet<usize>,
    preds: &[Expr],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Relation> {
    match source {
        SourcePlan::Table { name, .. } => {
            materialize_table(engine, name, needed, preds, dict, now_ns, stats)
        }
        SourcePlan::Derived { query, .. } | SourcePlan::CteRef { query, .. } => {
            let rel = materialize_query_relation(engine, query, dict, now_ns, stats)?;
            filter_relation(&rel, preds, dict.as_ref(), now_ns, stats.cancel_token())
        }
        SourcePlan::Join {
            left,
            right,
            join_type,
            on,
            using,
            output,
            tolerance_ns,
            strict,
        } => {
            if *join_type == JoinType::Asof {
                return execute_asof_join(
                    engine,
                    left,
                    right,
                    on.as_ref(),
                    *tolerance_ns,
                    *strict,
                    needed,
                    preds,
                    dict,
                    now_ns,
                    stats,
                );
            }
            let left_out = source_output_columns(engine, left)?;
            let right_out = source_output_columns(engine, right)?;
            let lwidth = left_out.len();
            // Right positions kept in the output (USING merge drops the rest).
            let right_keep: Vec<usize> = (0..right_out.len())
                .filter(|&rp| !using.iter().any(|u| name_eq(&right_out[rp].name, u)))
                .collect();

            // Split pushed predicates by side; mixed predicates and
            // (for LEFT JOIN) right-side predicates stay post-join.
            let (left_preds, right_preds, post_preds) =
                split_join_where(preds, lwidth, *join_type, &right_keep, output.len());

            // Needed positions per side (+ ON / USING implicit needs).
            let mut left_needed: std::collections::HashSet<usize> =
                std::collections::HashSet::new();
            let mut right_needed: std::collections::HashSet<usize> =
                std::collections::HashSet::new();
            for &p in needed {
                if p < lwidth {
                    left_needed.insert(p);
                } else {
                    let rank = p - lwidth;
                    if let Some(&rpos) = right_keep.get(rank) {
                        right_needed.insert(rpos);
                    }
                }
            }
            if let Some(on_expr) = on {
                for c in expr_column_set(on_expr) {
                    if c < lwidth {
                        left_needed.insert(c);
                    } else {
                        right_needed.insert(c - lwidth);
                    }
                }
            }
            for name in using {
                if let Some(pos) = left_out.iter().position(|c| name_eq(&c.name, name)) {
                    left_needed.insert(pos);
                }
                if let Some(pos) = right_out.iter().position(|c| name_eq(&c.name, name)) {
                    right_needed.insert(pos);
                }
            }

            let left_rel =
                execute_source(engine, left, &left_needed, &left_preds, dict, now_ns, stats)?;
            let right_rel = execute_source(
                engine,
                right,
                &right_needed,
                &right_preds,
                dict,
                now_ns,
                stats,
            )?;
            let joined = execute_join(
                &left_rel,
                &right_rel,
                &left_out,
                &right_out,
                *join_type,
                on.as_ref(),
                using,
                &right_keep,
                dict.as_ref(),
                now_ns,
                stats.cancel_token(),
            )?;
            stats.materialised_join_rows += joined.len as u64;
            filter_relation(
                &joined,
                &post_preds,
                dict.as_ref(),
                now_ns,
                stats.cancel_token(),
            )
        }
    }
}

fn name_eq(a: &str, b: &str) -> bool {
    a == b || a.eq_ignore_ascii_case(b)
}

/// Hashable typed join key (never a per-row `Value` on the probe path).
#[derive(Clone, PartialEq, Eq, Hash)]
enum JoinKey {
    I(i64),
    /// `f64_key_word` bits (NaN already treated as NULL).
    F(u64),
    B(bool),
    /// Raw symbol dictionary index (shared query snapshot only).
    S(u32),
    /// Resolved text (cross-dictionary symbol/text joins).
    T(String),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum KeyMode {
    I64,
    F64,
    BoolK,
    SymRaw,
    Str,
}

fn key_mode_for_cols(l: &RelCol, r: &RelCol) -> KeyMode {
    match (l, r) {
        (RelCol::Symbol(_), RelCol::Symbol(_)) => KeyMode::SymRaw,
        (RelCol::Bool(_), RelCol::Bool(_)) => KeyMode::BoolK,
        (RelCol::Float(_), _) | (_, RelCol::Float(_)) => KeyMode::F64,
        (RelCol::Long(_), RelCol::Long(_))
        | (RelCol::Timestamp(_), RelCol::Timestamp(_))
        | (RelCol::Long(_), RelCol::Timestamp(_))
        | (RelCol::Timestamp(_), RelCol::Long(_)) => KeyMode::I64,
        _ => KeyMode::Str,
    }
}

fn key_mode_for_tys(l: SqlType, r: SqlType) -> KeyMode {
    let numeric = |t: SqlType| t == SqlType::Long || t == SqlType::Timestamp || t == SqlType::Null;
    if l == SqlType::Float || r == SqlType::Float {
        KeyMode::F64
    } else if l == SqlType::Bool && r == SqlType::Bool {
        KeyMode::BoolK
    } else if (l == SqlType::Symbol || l == SqlType::Text)
        && (r == SqlType::Symbol || r == SqlType::Text)
    {
        KeyMode::Str
    } else if numeric(l) && numeric(r) {
        KeyMode::I64
    } else {
        KeyMode::Str
    }
}

/// Per-row keys for one side's key expressions.
fn extract_side_keys(
    rel: &Relation,
    exprs: &[Expr],
    modes: &[KeyMode],
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Vec<Option<Vec<JoinKey>>>> {
    check_token(cancel)?;
    let mut per_col: Vec<Vec<Option<JoinKey>>> = Vec::with_capacity(exprs.len());
    for (expr, &mode) in exprs.iter().zip(modes.iter()) {
        per_col.push(extract_col_keys(rel, expr, mode, dict, now_ns, cancel)?);
    }
    let mut rows: Vec<Option<Vec<JoinKey>>> = Vec::with_capacity(rel.len);
    for i in 0..rel.len {
        if i & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        let mut key: Vec<JoinKey> = Vec::with_capacity(per_col.len());
        let mut ok = true;
        for col in &per_col {
            match col.get(i).and_then(|o| o.as_ref()) {
                Some(k) => key.push(k.clone()),
                None => {
                    ok = false;
                    break;
                }
            }
        }
        rows.push(if ok { Some(key) } else { None });
    }
    Ok(rows)
}

/// Keys for one key expression over one relation (typed column fast
/// path; generic expression evaluation only for non-column keys).
fn extract_col_keys(
    rel: &Relation,
    expr: &Expr,
    mode: KeyMode,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Vec<Option<JoinKey>>> {
    check_token(cancel)?;
    if let Expr::Column { idx, .. } = expr {
        if let Some(col) = rel.cols.get(*idx) {
            let fast: Option<Vec<Option<JoinKey>>> = match (col, mode) {
                (RelCol::Long(v), KeyMode::I64) => Some(
                    v.iter()
                        .map(|&x| (x != LONG_NULL).then_some(JoinKey::I(x)))
                        .collect(),
                ),
                (RelCol::Timestamp(v), KeyMode::I64) => Some(
                    v.iter()
                        .map(|&x| (x != i64::MIN).then_some(JoinKey::I(x)))
                        .collect(),
                ),
                (RelCol::Long(v), KeyMode::F64) => Some(
                    v.iter()
                        .map(|&x| (x != LONG_NULL).then_some(JoinKey::F(f64_key_word(x as f64))))
                        .collect(),
                ),
                (RelCol::Timestamp(v), KeyMode::F64) => Some(
                    v.iter()
                        .map(|&x| (x != i64::MIN).then_some(JoinKey::F(f64_key_word(x as f64))))
                        .collect(),
                ),
                (RelCol::Float(v), KeyMode::F64) => Some(
                    v.iter()
                        .map(|&x| (!x.is_nan()).then_some(JoinKey::F(f64_key_word(x))))
                        .collect(),
                ),
                (RelCol::Bool(v), KeyMode::BoolK) => {
                    Some(v.iter().map(|o| o.map(JoinKey::B)).collect())
                }
                (RelCol::Symbol(v), KeyMode::SymRaw) => Some(
                    v.iter()
                        .map(|&x| (x != SYMBOL_NULL).then_some(JoinKey::S(x)))
                        .collect(),
                ),
                (RelCol::Symbol(v), KeyMode::Str) => Some(
                    v.iter()
                        .map(|&x| {
                            if x == SYMBOL_NULL {
                                None
                            } else {
                                dict.get_str(x).map(|s| JoinKey::T(s.to_string()))
                            }
                        })
                        .collect(),
                ),
                (RelCol::Text(v), KeyMode::Str) => Some(
                    v.iter()
                        .map(|o| o.as_ref().map(|s| JoinKey::T(s.clone())))
                        .collect(),
                ),
                _ => None,
            };
            if let Some(v) = fast {
                return Ok(v);
            }
        }
    }
    // Generic fallback for exotic key expressions: evaluate per chunk
    // and convert scalars (never a `Value` per row on column keys).
    let mut out: Vec<Option<JoinKey>> = Vec::with_capacity(rel.len);
    let mut start = 0;
    while start < rel.len {
        check_token(cancel)?;
        let end = (start + CHUNK_ROWS).min(rel.len);
        let chunk = relation_chunk(rel, start..end, dict, now_ns);
        let vector = eval_expr(expr, &chunk)?;
        for i in 0..chunk.len {
            let scalar = vector.get_scalar(i, dict);
            out.push(match (mode, scalar) {
                (KeyMode::I64, super::expr::ScalarRef::Long(x))
                | (KeyMode::I64, super::expr::ScalarRef::Timestamp(x)) => Some(JoinKey::I(x)),
                (KeyMode::I64, super::expr::ScalarRef::Float(f)) => Some(JoinKey::I(f as i64)),
                (KeyMode::F64, super::expr::ScalarRef::Long(x)) => {
                    Some(JoinKey::F(f64_key_word(x as f64)))
                }
                (KeyMode::F64, super::expr::ScalarRef::Timestamp(x)) => {
                    Some(JoinKey::F(f64_key_word(x as f64)))
                }
                (KeyMode::F64, super::expr::ScalarRef::Float(f)) => {
                    Some(JoinKey::F(f64_key_word(f)))
                }
                (KeyMode::BoolK, super::expr::ScalarRef::Bool(b)) => Some(JoinKey::B(b)),
                (KeyMode::SymRaw, super::expr::ScalarRef::Symbol(idx)) => {
                    (idx != SYMBOL_NULL).then_some(JoinKey::S(idx))
                }
                (KeyMode::Str, super::expr::ScalarRef::Text(s)) => Some(JoinKey::T(s.to_string())),
                (KeyMode::Str, super::expr::ScalarRef::Symbol(idx)) => {
                    if idx == SYMBOL_NULL {
                        None
                    } else {
                        dict.get_str(idx).map(|s| JoinKey::T(s.to_string()))
                    }
                }
                _ => None,
            });
        }
        start = end;
    }
    Ok(out)
}

/// Relation of candidate pairs (`left` rows then `right` rows), for
/// evaluating `ON` / residual predicates over the temp schema.
fn pair_relation(left: &Relation, right: &Relation, pairs: &[(usize, usize)]) -> Relation {
    let lidx: Vec<Option<usize>> = pairs.iter().map(|&(l, _)| Some(l)).collect();
    let ridx: Vec<Option<usize>> = pairs.iter().map(|&(_, r)| Some(r)).collect();
    let mut cols: Vec<RelCol> = left.cols.iter().map(|c| c.gather(&lidx)).collect();
    cols.extend(right.cols.iter().map(|c| c.gather(&ridx)));
    Relation {
        len: pairs.len(),
        cols,
    }
}

/// Row mask of `expr` over a whole relation.
fn eval_mask_relation(
    rel: &Relation,
    expr: &Expr,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Vec<bool>> {
    check_token(cancel)?;
    let mut out = Vec::with_capacity(rel.len);
    let mut start = 0;
    while start < rel.len {
        check_token(cancel)?;
        let end = (start + CHUNK_ROWS).min(rel.len);
        let chunk = relation_chunk(rel, start..end, dict, now_ns);
        let tri = eval_tri(expr, &chunk)?;
        out.extend(tri.iter().map(|t| *t == 1));
        start = end;
    }
    Ok(out)
}

/// Build the join output relation from matched pairs (`None` right =
/// unmatched LEFT row, NULL-filled).
fn build_join_output(
    left: &Relation,
    right: &Relation,
    pairs: &[(usize, Option<usize>)],
    right_keep: &[usize],
) -> Relation {
    let lidx: Vec<Option<usize>> = pairs.iter().map(|&(l, _)| Some(l)).collect();
    let ridx: Vec<Option<usize>> = pairs.iter().map(|&(_, r)| r).collect();
    let mut cols: Vec<RelCol> = left.cols.iter().map(|c| c.gather(&lidx)).collect();
    for &rp in right_keep {
        if let Some(c) = right.cols.get(rp) {
            cols.push(c.gather(&ridx));
        }
    }
    Relation {
        len: pairs.len(),
        cols,
    }
}

/// Classify a join condition into equi-key pairs `(left_expr,
/// right_expr)` (right exprs remapped to right-side positions) plus
/// residual temp-schema (`left ++ right`) conjuncts. Shared by the
/// materialised executor and the streaming join pipeline so both see
/// identical semantics.
/// Join classification result: equi-conjuncts `(left, right)` plus
/// residual `ON` conjuncts.
type ClassifiedJoin = (Vec<(Expr, Expr)>, Vec<Expr>);

fn classify_join(
    left_out: &[CombinedColumn],
    right_out: &[CombinedColumn],
    on: Option<&Expr>,
    using: &[String],
) -> Result<ClassifiedJoin> {
    let lwidth = left_out.len();
    let rwidth = right_out.len();
    let mut equi: Vec<(Expr, Expr)> = Vec::new();
    let mut residual: Vec<Expr> = Vec::new();
    if !using.is_empty() {
        for name in using {
            let lpos = left_out
                .iter()
                .position(|c| name_eq(&c.name, name))
                .ok_or_else(|| Error::TypeError(format!("USING column {name:?} missing")))?;
            let rpos = right_out
                .iter()
                .position(|c| name_eq(&c.name, name))
                .ok_or_else(|| Error::TypeError(format!("USING column {name:?} missing")))?;
            equi.push((
                Expr::Column {
                    idx: lpos,
                    name: left_out[lpos].name.clone(),
                    ty: left_out[lpos].ty,
                },
                Expr::Column {
                    idx: rpos,
                    name: right_out[rpos].name.clone(),
                    ty: right_out[rpos].ty,
                },
            ));
        }
    } else if let Some(on_expr) = on {
        let mut conjuncts: Vec<&Expr> = Vec::new();
        collect_conjuncts(on_expr, &mut conjuncts);
        // Right-side remap: temp idx >= lwidth -> right position.
        let mut rmap: Vec<Option<usize>> = vec![None; lwidth + rwidth];
        for i in 0..rwidth {
            rmap[lwidth + i] = Some(i);
        }
        for conj in conjuncts {
            let mut handled = false;
            if let Expr::Binary {
                op: BinaryOp::Eq,
                left: a,
                right: b,
                ..
            } = conj
            {
                let ca = expr_column_set(a);
                let cb = expr_column_set(b);
                let a_left = !ca.is_empty() && ca.iter().all(|&c| c < lwidth);
                let b_right = !cb.is_empty() && cb.iter().all(|&c| c >= lwidth);
                let a_right = !ca.is_empty() && ca.iter().all(|&c| c >= lwidth);
                let b_left = !cb.is_empty() && cb.iter().all(|&c| c < lwidth);
                if a_left && b_right {
                    equi.push((a.as_ref().clone(), remap_expr_columns(b, &rmap)));
                    handled = true;
                } else if a_right && b_left {
                    equi.push((b.as_ref().clone(), remap_expr_columns(a, &rmap)));
                    handled = true;
                }
            }
            if !handled {
                residual.push(conj.clone());
            }
        }
    }
    Ok((equi, residual))
}

/// Execute one binary join over materialised sides. INNER/CROSS hash
/// joins build on the smaller side and probe in parallel (rayon);
/// LEFT JOIN probes the preserved left side. Non-equi `ON` falls back
/// to a generic nested loop over candidate pairs (exotic only).
#[allow(clippy::too_many_arguments)]
#[allow(clippy::type_complexity)]
fn execute_join(
    left: &Relation,
    right: &Relation,
    left_out: &[CombinedColumn],
    right_out: &[CombinedColumn],
    join_type: JoinType,
    on: Option<&Expr>,
    using: &[String],
    right_keep: &[usize],
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Relation> {
    check_token(cancel)?;
    // --- classify: equi keys (+ residual), nested loop, or cross ----
    let (equi, residual) = classify_join(left_out, right_out, on, using)?;

    let mut out_pairs: Vec<(usize, Option<usize>)> = Vec::new();

    if !equi.is_empty() {
        // ---- hash join ---------------------------------------------
        let modes: Vec<KeyMode> = equi
            .iter()
            .map(|(le, re)| match (le, re) {
                (Expr::Column { idx: li, .. }, Expr::Column { idx: ri, .. }) => {
                    match (left.cols.get(*li), right.cols.get(*ri)) {
                        (Some(lc), Some(rc)) => key_mode_for_cols(lc, rc),
                        _ => key_mode_for_tys(le.ty(), re.ty()),
                    }
                }
                _ => key_mode_for_tys(le.ty(), re.ty()),
            })
            .collect();
        let lexprs: Vec<Expr> = equi.iter().map(|(l, _)| l.clone()).collect();
        let rexprs: Vec<Expr> = equi.iter().map(|(_, r)| r.clone()).collect();
        let left_keys = extract_side_keys(left, &lexprs, &modes, dict, now_ns, cancel)?;
        let right_keys = extract_side_keys(right, &rexprs, &modes, dict, now_ns, cancel)?;

        let build_right = join_type == JoinType::Left || right.len <= left.len;
        let (build_keys, probe_keys): (&[Option<Vec<JoinKey>>], &[Option<Vec<JoinKey>>]) =
            if build_right {
                (&right_keys, &left_keys)
            } else {
                (&left_keys, &right_keys)
            };
        let mut index: std::collections::HashMap<Vec<JoinKey>, Vec<usize>> =
            std::collections::HashMap::new();
        for (row, key) in build_keys.iter().enumerate() {
            if row & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            if let Some(k) = key {
                index.entry(k.clone()).or_default().push(row);
            }
        }
        // Parallel probe (rayon); collect preserves probe order.
        // The closure cannot fail, so on cancel it yields empty
        // matches; the check right after the collect surfaces the
        // cancellation instead of using partial probe results.
        let per_probe: Vec<Vec<usize>> = probe_keys
            .par_iter()
            .map(|key| {
                if cancel.is_some_and(|t| t.is_cancelled()) {
                    return Vec::new();
                }
                match key {
                    Some(k) => index.get(k).cloned().unwrap_or_default(),
                    None => Vec::new(),
                }
            })
            .collect();
        check_token(cancel)?;
        // Candidate pairs normalized to (left, right), probe-major.
        let mut flat: Vec<(usize, usize, usize)> = Vec::new(); // (probe, l, r)
        for (probe, rows) in per_probe.iter().enumerate() {
            if probe & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            for &b in rows {
                flat.push(if build_right {
                    (probe, probe, b)
                } else {
                    (probe, b, probe)
                });
            }
        }
        // Residual filter over candidate pairs (temp schema).
        let kept_flat: Vec<(usize, usize, usize)> = if residual.is_empty() {
            flat
        } else {
            let cand: Vec<(usize, usize)> = flat.iter().map(|&(_, l, r)| (l, r)).collect();
            let temp = pair_relation(left, right, &cand);
            let mut mask = vec![true; cand.len()];
            for res in &residual {
                let m = eval_mask_relation(&temp, res, dict, now_ns, cancel)?;
                for (i, &k) in m.iter().enumerate() {
                    if !k {
                        mask[i] = false;
                    }
                }
            }
            flat.into_iter()
                .zip(mask)
                .filter(|(_, k)| *k)
                .map(|(t, _)| t)
                .collect()
        };
        if join_type == JoinType::Left {
            // Probe side is the preserved left side (probe == l); the
            // flat list is probe-major, i.e. ordered by l.
            let mut cursor = 0;
            for l in 0..left.len {
                if l & (CHUNK_ROWS - 1) == 0 {
                    check_token(cancel)?;
                }
                let mut any = false;
                while cursor < kept_flat.len() && kept_flat[cursor].1 == l {
                    out_pairs.push((l, Some(kept_flat[cursor].2)));
                    any = true;
                    cursor += 1;
                }
                if !any {
                    out_pairs.push((l, None));
                }
            }
        } else {
            out_pairs = kept_flat
                .into_iter()
                .map(|(_, l, r)| (l, Some(r)))
                .collect();
        }
    } else if on.is_some() || join_type == JoinType::Left {
        // ---- nested-loop fallback (non-equi ON / bare LEFT JOIN) ----
        // Generic fallback: cartesian candidates filtered by ON over a
        // gathered pair relation. Correct for exotic conditions; the
        // equi/hash path above covers the common cases.
        let mut cand: Vec<(usize, usize)> = Vec::new();
        for l in 0..left.len {
            if l & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            for r in 0..right.len {
                if r & (CHUNK_ROWS - 1) == 0 {
                    check_token(cancel)?;
                }
                cand.push((l, r));
            }
        }
        let kept: Vec<(usize, usize)> = match on {
            Some(on_expr) => {
                let temp = pair_relation(left, right, &cand);
                let mask = eval_mask_relation(&temp, on_expr, dict, now_ns, cancel)?;
                cand.into_iter()
                    .zip(mask)
                    .filter(|(_, k)| *k)
                    .map(|(p, _)| p)
                    .collect()
            }
            None => cand,
        };
        let mut cursor = 0;
        for l in 0..left.len {
            let mut any = false;
            while cursor < kept.len() && kept[cursor].0 == l {
                out_pairs.push((l, Some(kept[cursor].1)));
                any = true;
                cursor += 1;
            }
            if join_type == JoinType::Left && !any {
                out_pairs.push((l, None));
            }
        }
        if join_type != JoinType::Left {
            // kept is l-major already; nothing extra.
        }
    } else {
        // ---- cross join ---------------------------------------------
        for l in 0..left.len {
            if l & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            for r in 0..right.len {
                if r & (CHUNK_ROWS - 1) == 0 {
                    check_token(cancel)?;
                }
                out_pairs.push((l, Some(r)));
            }
        }
    }

    Ok(build_join_output(left, right, &out_pairs, right_keep))
}

// ---------------------------------------------------------------------------
// Streaming join pipeline
// ---------------------------------------------------------------------------
//
// Covers the common shape
//   scan(probe side, chunked) ⋈ build side (materialised once)
//     → [residual / WHERE] → [project / aggregate / group by]
// where the probe side is a base table scanned partition-by-partition
// in CHUNK_ROWS tasks (rayon, exactly like the single-table path), the
// build side is materialised once (with column pruning and pushed
// predicates) and indexed once, and each probe chunk is joined per
// chunk: probe rows are matched against the build index producing
// `(probe_row, build_row)` u32 index pairs, residual conjuncts are
// evaluated over a chunk-local gathered temp schema, and only the
// columns actually referenced are gathered (typed, chunk-local) into
// a combined chunk fed to the existing typed/generic aggregate kernels
// or the row projector, whose per-chunk partials merge as today.
// Memory is therefore bounded by chunk size plus the build side —
// never by the full join output (tracked by
// `ExecStats::materialised_join_rows`, which stays zero here).
//
// Eligibility (anything else falls back to the materialised executor
// in `execute_source` / `execute_join`, which remains fully tested):
// binary INNER/LEFT join with at least one equi conjunct whose key
// expressions are plain columns on both sides with typed key modes,
// and a base-table probe side (for LEFT JOIN the preserved left side
// must be the table; for INNER the larger table probes, the smaller
// builds). Cross joins, non-equi-only `ON`, non-column key exprs and
// derived/CTE/join probe sides use the materialised path.

const NO_BUILD_ROW: u32 = u32::MAX;

#[derive(Clone, Copy)]
enum SideSrc {
    Probe(usize),
    Build(usize),
}

struct StreamKey {
    probe_leaf: usize,
    build_pos: usize,
    probe_ty: SqlType,
    mode: KeyMode,
}

fn stream_key_mode(probe_ty: SqlType, build_col: &RelCol) -> Option<KeyMode> {
    Some(match (probe_ty, build_col) {
        (SqlType::Symbol, RelCol::Symbol(_)) => KeyMode::SymRaw,
        (SqlType::Symbol | SqlType::Text, RelCol::Text(_)) => KeyMode::Str,
        (SqlType::Bool, RelCol::Bool(_)) => KeyMode::BoolK,
        (SqlType::Float, RelCol::Float(_)) => KeyMode::F64,
        (SqlType::Long | SqlType::Timestamp, RelCol::Long(_) | RelCol::Timestamp(_)) => {
            KeyMode::I64
        }
        (SqlType::Long | SqlType::Timestamp, RelCol::Float(_)) => KeyMode::F64,
        (SqlType::Float, RelCol::Long(_) | RelCol::Timestamp(_)) => KeyMode::F64,
        _ => return None,
    })
}

/// Fx-style hash of a string key (consistent across symbol/text sides).
fn stream_hash_bytes(s: &str) -> u64 {
    let mut h = FxHasher::default();
    h.write(s.as_bytes());
    h.add(s.len() as u64);
    h.finish()
}

fn stream_combine(words: &[u64]) -> u64 {
    let mut h = FxHasher::default();
    for &w in words {
        h.add(w);
    }
    h.finish()
}

fn rel_key_word(col: &RelCol, row: usize, mode: KeyMode, dict: &SymSnapshot) -> Option<u64> {
    Some(match (col, mode) {
        (RelCol::Long(v), KeyMode::I64) => {
            let x = *v.get(row)?;
            if x == LONG_NULL {
                return None;
            }
            x as u64
        }
        (RelCol::Timestamp(v), KeyMode::I64) => {
            let x = *v.get(row)?;
            if x == i64::MIN {
                return None;
            }
            x as u64
        }
        (RelCol::Long(v), KeyMode::F64) => {
            let x = *v.get(row)?;
            if x == LONG_NULL {
                return None;
            }
            f64_key_word(x as f64)
        }
        (RelCol::Timestamp(v), KeyMode::F64) => {
            let x = *v.get(row)?;
            if x == i64::MIN {
                return None;
            }
            f64_key_word(x as f64)
        }
        (RelCol::Float(v), KeyMode::F64) => {
            let x = *v.get(row)?;
            if x.is_nan() {
                return None;
            }
            f64_key_word(x)
        }
        (RelCol::Bool(v), KeyMode::BoolK) => u64::from(v.get(row).copied().flatten()?),
        (RelCol::Symbol(v), KeyMode::SymRaw) => {
            let x = *v.get(row)?;
            if x == SYMBOL_NULL {
                return None;
            }
            u64::from(x)
        }
        (RelCol::Symbol(v), KeyMode::Str) => {
            let x = *v.get(row)?;
            if x == SYMBOL_NULL {
                return None;
            }
            stream_hash_bytes(dict.get_str(x)?)
        }
        (RelCol::Text(v), KeyMode::Str) => stream_hash_bytes(v.get(row).and_then(|o| o.as_ref())?),
        _ => return None,
    })
}

fn rel_key_str<'x>(col: &'x RelCol, row: usize, dict: &'x SymSnapshot) -> Option<&'x str> {
    match col {
        RelCol::Text(v) => v.get(row).and_then(|o| o.as_deref()),
        RelCol::Symbol(v) => {
            let x = *v.get(row)?;
            if x == SYMBOL_NULL {
                None
            } else {
                dict.get_str(x)
            }
        }
        _ => None,
    }
}

#[derive(Clone, Copy)]
struct BuildSlot {
    hash: u64,
    head: i32,
    tail: i32,
}

/// Open-addressing build index: power-of-two slots keyed by the
/// combined key hash (linear probing), each slot heading a chain
/// (`next`) of build rows with exactly that hash in insertion order,
/// verified by exact key comparison at probe time. One hash probe per
/// probe row; no per-row allocation. For a single raw-symbol key a
/// dense `Vec<i32>` indexed directly by dictionary id replaces the
/// hash table (exact by construction, so no verification either);
/// `build_words` caches each build row's encoded key words so
/// verification is a plain slice comparison.
struct BuildTable {
    slots: Vec<Option<BuildSlot>>,
    mask: usize,
    next: Vec<i32>,
    dense: Option<Vec<i32>>,
    build_words: Vec<u64>,
    nkeys: usize,
}

#[inline]
fn build_slot_index(hash: u64, mask: usize) -> usize {
    let mut x = hash ^ (hash >> 29);
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 32;
    (x as usize) & mask
}

impl BuildTable {
    fn build(
        rel: &Relation,
        keys: &[StreamKey],
        dict: &SymSnapshot,
        cancel: Option<&CancelToken>,
    ) -> Result<BuildTable> {
        let cap = (rel.len.saturating_mul(2).max(16)).next_power_of_two();
        let mask = cap - 1;
        let mut slots: Vec<Option<BuildSlot>> = vec![None; cap];
        let mut next: Vec<i32> = vec![-1; rel.len];
        let nkeys = keys.len();
        let mut build_words: Vec<u64> = vec![0; rel.len * nkeys];
        // Dense direct-index fast path for a single raw-symbol key
        // when the dictionary is not absurdly large.
        let mut dense: Option<Vec<i32>> = if nkeys == 1
            && keys[0].mode == KeyMode::SymRaw
            && dict.len() <= (1 << 20)
            && dict.len() <= rel.len.saturating_mul(4).saturating_add(8192)
        {
            Some(vec![-1; dict.len()])
        } else {
            None
        };
        let mut dense_tails: Vec<i32> = match &dense {
            Some(d) => vec![-1; d.len()],
            None => Vec::new(),
        };
        let mut words: Vec<u64> = vec![0; nkeys];
        for row in 0..rel.len {
            if row & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            let mut ok = true;
            for (i, k) in keys.iter().enumerate() {
                match rel
                    .cols
                    .get(k.build_pos)
                    .and_then(|c| rel_key_word(c, row, k.mode, dict))
                {
                    Some(w) => words[i] = w,
                    None => {
                        ok = false;
                        break;
                    }
                }
            }
            if !ok {
                continue;
            }
            build_words[row * nkeys..row * nkeys + nkeys].copy_from_slice(&words);
            if let Some(d) = dense.as_mut() {
                let sym = words[0] as usize;
                if sym < d.len() {
                    // Append at the chain tail (build order preserved).
                    if dense_tails[sym] < 0 {
                        d[sym] = row as i32;
                    } else {
                        next[dense_tails[sym] as usize] = row as i32;
                    }
                    dense_tails[sym] = row as i32;
                    continue;
                }
                // Out-of-range symbol id: fall through to the hash
                // table for this row (head_for_words checks dense
                // bounds first, so keep the hash path consistent by
                // also inserting there).
            }
            let h = stream_combine(&words);
            let mut idx = build_slot_index(h, mask);
            loop {
                match &mut slots[idx] {
                    None => {
                        slots[idx] = Some(BuildSlot {
                            hash: h,
                            head: row as i32,
                            tail: row as i32,
                        });
                        break;
                    }
                    Some(s) if s.hash == h => {
                        next[s.tail as usize] = row as i32;
                        s.tail = row as i32;
                        break;
                    }
                    Some(_) => idx = (idx + 1) & mask,
                }
            }
        }
        Ok(BuildTable {
            slots,
            mask,
            next,
            dense,
            build_words,
            nkeys,
        })
    }

    /// Head of the build-row chain for these probe key words, plus
    /// whether membership already implies exact key equality (dense
    /// single-symbol-key path; hash-path hits still verify).
    fn head_for_words(&self, words: &[u64]) -> (Option<i32>, bool) {
        if let Some(d) = &self.dense {
            let sym = words[0];
            if sym < d.len() as u64 {
                let h = d[sym as usize];
                return ((h >= 0).then_some(h), true);
            }
            // Out-of-range ids were inserted into the hash table.
        }
        let hash = stream_combine(words);
        let mut idx = build_slot_index(hash, self.mask);
        loop {
            match &self.slots[idx] {
                None => return (None, false),
                Some(s) if s.hash == hash => return (Some(s.head), false),
                Some(_) => idx = (idx + 1) & self.mask,
            }
        }
    }
}

/// Chunk-local owned gathered column (typed; borrowed back as a
/// `ChunkCol` slice for the runners).
enum GatheredCol {
    Bool(Vec<u8>),
    BoolOpt(Vec<Option<bool>>),
    Long(Vec<i64>),
    Float(Vec<f64>),
    Symbol(Vec<u32>),
    Timestamp(Vec<i64>),
    Text(Vec<Option<String>>),
    Numeric(Vec<Option<Decimal>>),
}

impl GatheredCol {
    fn null_for(ty: SqlType, n: usize) -> GatheredCol {
        match ty {
            SqlType::Bool => GatheredCol::BoolOpt(vec![None; n]),
            SqlType::Real | SqlType::Float => GatheredCol::Float(vec![f64::NAN; n]),
            SqlType::Symbol => GatheredCol::Symbol(vec![SYMBOL_NULL; n]),
            SqlType::Timestamp => GatheredCol::Timestamp(vec![i64::MIN; n]),
            SqlType::Text => GatheredCol::Text(vec![None; n]),
            SqlType::Numeric(_) => GatheredCol::Numeric(vec![None; n]),
            // Join-gathered columns stay widened (see RelCol).
            SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null => {
                GatheredCol::Long(vec![LONG_NULL; n])
            }
        }
    }

    fn chunk_col(&self) -> ChunkCol<'_> {
        match self {
            GatheredCol::Bool(v) => ChunkCol::Storage(ColumnSlice::Bool(v)),
            GatheredCol::BoolOpt(v) => ChunkCol::BoolOpt(v),
            GatheredCol::Long(v) => ChunkCol::Storage(ColumnSlice::Long(v)),
            GatheredCol::Float(v) => ChunkCol::Storage(ColumnSlice::Float(v)),
            GatheredCol::Symbol(v) => ChunkCol::Storage(ColumnSlice::Symbol(v)),
            GatheredCol::Timestamp(v) => ChunkCol::Storage(ColumnSlice::Timestamp(v)),
            GatheredCol::Text(v) => ChunkCol::Text(v),
            GatheredCol::Numeric(v) => ChunkCol::Numeric(v),
        }
    }
}

fn gather_probe_slice(slice: &ColumnSlice<'_>, positions: &[u32]) -> GatheredCol {
    match slice {
        ColumnSlice::Bool(v) => GatheredCol::Bool(
            positions
                .iter()
                .map(|&i| v.get(i as usize).copied().unwrap_or(0))
                .collect(),
        ),
        ColumnSlice::Long(v) => GatheredCol::Long(
            positions
                .iter()
                .map(|&i| v.get(i as usize).copied().unwrap_or(LONG_NULL))
                .collect(),
        ),
        // Narrow storage widened to executor scratch types until
        // the SQL-layer types land (task N2); sentinel-mapped.
        ColumnSlice::Short(v) => GatheredCol::Long(
            positions
                .iter()
                .map(|&i| {
                    v.get(i as usize)
                        .map(|&x| widen_short(x))
                        .unwrap_or(LONG_NULL)
                })
                .collect(),
        ),
        ColumnSlice::Int(v) => GatheredCol::Long(
            positions
                .iter()
                .map(|&i| {
                    v.get(i as usize)
                        .map(|&x| widen_int(x))
                        .unwrap_or(LONG_NULL)
                })
                .collect(),
        ),
        ColumnSlice::Real(v) => GatheredCol::Float(
            positions
                .iter()
                .map(|&i| v.get(i as usize).map(|&x| x as f64).unwrap_or(f64::NAN))
                .collect(),
        ),
        ColumnSlice::Float(v) => GatheredCol::Float(
            positions
                .iter()
                .map(|&i| v.get(i as usize).copied().unwrap_or(f64::NAN))
                .collect(),
        ),
        ColumnSlice::Symbol(v) => GatheredCol::Symbol(
            positions
                .iter()
                .map(|&i| v.get(i as usize).copied().unwrap_or(SYMBOL_NULL))
                .collect(),
        ),
        ColumnSlice::Timestamp(v) => GatheredCol::Timestamp(
            positions
                .iter()
                .map(|&i| v.get(i as usize).copied().unwrap_or(i64::MIN))
                .collect(),
        ),
        ColumnSlice::Numeric8 { coeff, scale } => GatheredCol::Numeric(
            positions
                .iter()
                .map(|&i| {
                    coeff.get(i as usize).and_then(|&x| {
                        (x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale))
                    })
                })
                .collect(),
        ),
        ColumnSlice::Numeric16 { coeff, scale } => GatheredCol::Numeric(
            positions
                .iter()
                .map(|&i| {
                    coeff.get(i as usize).and_then(|&x| {
                        (x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale))
                    })
                })
                .collect(),
        ),
    }
}

fn gather_build_col(col: &RelCol, rows: &[u32]) -> GatheredCol {
    let at = |idx: u32| -> Option<usize> {
        if idx == NO_BUILD_ROW {
            None
        } else {
            Some(idx as usize)
        }
    };
    match col {
        RelCol::Bool(v) => GatheredCol::BoolOpt(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).copied().flatten()))
                .collect(),
        ),
        RelCol::Long(v) => GatheredCol::Long(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).copied()).unwrap_or(LONG_NULL))
                .collect(),
        ),
        RelCol::Float(v) => GatheredCol::Float(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).copied()).unwrap_or(f64::NAN))
                .collect(),
        ),
        RelCol::Symbol(v) => GatheredCol::Symbol(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).copied()).unwrap_or(SYMBOL_NULL))
                .collect(),
        ),
        RelCol::Timestamp(v) => GatheredCol::Timestamp(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).copied()).unwrap_or(i64::MIN))
                .collect(),
        ),
        RelCol::Text(v) => GatheredCol::Text(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).and_then(|o| o.as_ref().cloned())))
                .collect(),
        ),
        RelCol::Numeric(v) => GatheredCol::Numeric(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).cloned().flatten()))
                .collect(),
        ),
    }
}

/// Gather a probe storage slice as a contiguous prefix copy (the
/// identity-pairs fast path: probe rows map 1:1 in order).
fn gather_probe_prefix(slice: &ColumnSlice<'_>, n: usize) -> GatheredCol {
    match slice {
        ColumnSlice::Bool(v) => GatheredCol::Bool(v[..n.min(v.len())].to_vec()),
        ColumnSlice::Long(v) => GatheredCol::Long(v[..n.min(v.len())].to_vec()),
        ColumnSlice::Short(v) => GatheredCol::Long(
            v[..n.min(v.len())]
                .iter()
                .map(|&x| widen_short(x))
                .collect(),
        ),
        ColumnSlice::Int(v) => {
            GatheredCol::Long(v[..n.min(v.len())].iter().map(|&x| widen_int(x)).collect())
        }
        ColumnSlice::Real(v) => {
            GatheredCol::Float(v[..n.min(v.len())].iter().map(|&x| x as f64).collect())
        }
        ColumnSlice::Float(v) => GatheredCol::Float(v[..n.min(v.len())].to_vec()),
        ColumnSlice::Symbol(v) => GatheredCol::Symbol(v[..n.min(v.len())].to_vec()),
        ColumnSlice::Timestamp(v) => GatheredCol::Timestamp(v[..n.min(v.len())].to_vec()),
        ColumnSlice::Numeric8 { coeff, scale } => GatheredCol::Numeric(
            coeff[..n.min(coeff.len())]
                .iter()
                .map(|&x| (x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale)))
                .collect(),
        ),
        ColumnSlice::Numeric16 { coeff, scale } => GatheredCol::Numeric(
            coeff[..n.min(coeff.len())]
                .iter()
                .map(|&x| (x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale)))
                .collect(),
        ),
    }
}

/// Gather, for every wanted position in `srcs`, the chunk-local typed
/// vector over `pairs` (`(kept-probe index, build row)`).
/// `probe_identity` means probe positions are exactly `0..pairs.len()`
/// (no pushed probe predicates and every kept probe row produced
/// exactly one pair in order), so probe columns gather by prefix copy.
#[allow(clippy::too_many_arguments)]
fn gather_for_sources(
    srcs: &[SideSrc],
    tys: &[SqlType],
    wanted: &[usize],
    probe_chunk: &ChunkView<'_>,
    kept: &[u32],
    pairs: &[(u32, u32)],
    probe_identity: bool,
    build_rel: &Relation,
) -> Vec<GatheredCol> {
    let mut out: Vec<GatheredCol> = tys.iter().map(|&t| GatheredCol::null_for(t, 0)).collect();
    if wanted.is_empty() {
        return out;
    }
    let want_probe = wanted.iter().any(|&p| matches!(srcs[p], SideSrc::Probe(_)));
    let want_build = wanted.iter().any(|&p| matches!(srcs[p], SideSrc::Build(_)));
    let probe_positions: Vec<u32> = if want_probe && !probe_identity {
        pairs.iter().map(|&(ki, _)| kept[ki as usize]).collect()
    } else {
        Vec::new()
    };
    let build_rows: Vec<u32> = if want_build {
        pairs.iter().map(|&(_, b)| b).collect()
    } else {
        Vec::new()
    };
    for &pos in wanted {
        out[pos] = match srcs[pos] {
            SideSrc::Probe(leaf) => match probe_chunk.slices.get(leaf).and_then(|s| s.as_ref()) {
                Some(ChunkCol::Storage(s)) => {
                    if probe_identity {
                        gather_probe_prefix(s, pairs.len())
                    } else {
                        gather_probe_slice(s, &probe_positions)
                    }
                }
                _ => GatheredCol::null_for(tys[pos], pairs.len()),
            },
            SideSrc::Build(bp) => match build_rel.cols.get(bp) {
                Some(c) => gather_build_col(c, &build_rows),
                None => GatheredCol::null_for(tys[pos], pairs.len()),
            },
        };
    }
    out
}

fn chunk_from_gathered<'a>(
    gathered: &'a [GatheredCol],
    wanted: &[usize],
    len: usize,
    dict: &'a SymSnapshot,
    now_ns: i64,
) -> ChunkView<'a> {
    let mut slices: Vec<Option<ChunkCol<'a>>> = (0..gathered.len()).map(|_| None).collect();
    for &pos in wanted {
        if let Some(g) = gathered.get(pos) {
            slices[pos] = Some(g.chunk_col());
        }
    }
    ChunkView {
        slices,
        len,
        deleted: None,
        base_row: 0,
        dict,
        now_ns,
    }
}

/// Per-chunk probe key column accessor (slice variant + key mode
/// resolved once per chunk instead of per row).
enum ProbeCol<'a> {
    I(&'a [i64]),
    F(&'a [f64]),
    LongF(&'a [i64]),
    B(&'a [u8]),
    S(&'a [u32]),
    SS(&'a [u32]),
    /// Narrow storage widened on read (Short/Int as `I64` key words,
    /// Short/Int/Real as `F64` key words), mirroring the build-side
    /// relation widening and `gather_probe_slice`: without these arms
    /// `probe_col_for` fell through to `None` and every probe row was
    /// silently dropped (INNER -> no rows, LEFT -> NULL-extended).
    ShortI(&'a [i16]),
    IntI(&'a [i32]),
    ShortF(&'a [i16]),
    IntF(&'a [i32]),
    RealF(&'a [f32]),
    None,
}

impl ProbeCol<'_> {
    #[inline]
    fn word(&self, pos: usize, dict: &SymSnapshot) -> Option<u64> {
        Some(match self {
            ProbeCol::I(v) => {
                let x = *v.get(pos)?;
                if x == LONG_NULL {
                    return None;
                }
                x as u64
            }
            ProbeCol::F(v) => {
                let x = *v.get(pos)?;
                if x.is_nan() {
                    return None;
                }
                f64_key_word(x)
            }
            ProbeCol::LongF(v) => {
                let x = *v.get(pos)?;
                if x == LONG_NULL {
                    return None;
                }
                f64_key_word(x as f64)
            }
            ProbeCol::B(v) => u64::from(*v.get(pos)? != 0),
            ProbeCol::S(v) => {
                let x = *v.get(pos)?;
                if x == SYMBOL_NULL {
                    return None;
                }
                u64::from(x)
            }
            ProbeCol::SS(v) => {
                let x = *v.get(pos)?;
                if x == SYMBOL_NULL {
                    return None;
                }
                stream_hash_bytes(dict.get_str(x)?)
            }
            ProbeCol::ShortI(v) => {
                let x = *v.get(pos)?;
                if x == SHORT_NULL {
                    return None;
                }
                (x as i64) as u64
            }
            ProbeCol::IntI(v) => {
                let x = *v.get(pos)?;
                if x == INT_NULL {
                    return None;
                }
                (x as i64) as u64
            }
            ProbeCol::ShortF(v) => {
                let x = *v.get(pos)?;
                if x == SHORT_NULL {
                    return None;
                }
                f64_key_word(x as f64)
            }
            ProbeCol::IntF(v) => {
                let x = *v.get(pos)?;
                if x == INT_NULL {
                    return None;
                }
                f64_key_word(x as f64)
            }
            ProbeCol::RealF(v) => {
                let x = *v.get(pos)?;
                if x.is_nan() {
                    return None;
                }
                f64_key_word(x as f64)
            }
            ProbeCol::None => return None,
        })
    }

    fn str_at<'x>(&self, pos: usize, dict: &'x SymSnapshot) -> Option<&'x str> {
        match self {
            ProbeCol::SS(v) => {
                let x = *v.get(pos)?;
                if x == SYMBOL_NULL {
                    None
                } else {
                    dict.get_str(x)
                }
            }
            _ => None,
        }
    }
}

fn probe_col_for<'a>(chunk: &ChunkView<'a>, leaf: usize, mode: KeyMode) -> ProbeCol<'a> {
    let slice = match chunk.slices.get(leaf).and_then(|s| s.as_ref()) {
        Some(ChunkCol::Storage(s)) => s,
        _ => return ProbeCol::None,
    };
    match (slice, mode) {
        (ColumnSlice::Long(v), KeyMode::I64) | (ColumnSlice::Timestamp(v), KeyMode::I64) => {
            ProbeCol::I(v)
        }
        (ColumnSlice::Float(v), KeyMode::F64) => ProbeCol::F(v),
        (ColumnSlice::Long(v), KeyMode::F64) | (ColumnSlice::Timestamp(v), KeyMode::F64) => {
            ProbeCol::LongF(v)
        }
        (ColumnSlice::Bool(v), KeyMode::BoolK) => ProbeCol::B(v),
        (ColumnSlice::Symbol(v), KeyMode::SymRaw) => ProbeCol::S(v),
        (ColumnSlice::Symbol(v), KeyMode::Str) => ProbeCol::SS(v),
        // Narrow storage (Short/Int/Real): widen exactly like the
        // build side's relation materialisation. Falling through to
        // `ProbeCol::None` here silently dropped every probe row.
        (ColumnSlice::Short(v), KeyMode::I64) => ProbeCol::ShortI(v),
        (ColumnSlice::Int(v), KeyMode::I64) => ProbeCol::IntI(v),
        (ColumnSlice::Short(v), KeyMode::F64) => ProbeCol::ShortF(v),
        (ColumnSlice::Int(v), KeyMode::F64) => ProbeCol::IntF(v),
        (ColumnSlice::Real(v), KeyMode::F64) => ProbeCol::RealF(v),
        _ => ProbeCol::None,
    }
}

/// One streaming-probe chunk task: pushed probe predicates → hash
/// probe → residual filter → LEFT fill → gathered combined chunk →
/// existing runners.
#[allow(clippy::too_many_arguments)]
fn stream_join_task(
    source: &PartitionSource<'_>,
    schema: &[ColumnDef],
    range: std::ops::Range<usize>,
    plan: &SelectPlan,
    agg_mode: AggMode,
    probe_open: &[usize],
    probe_preds: &[Expr],
    keys: &[StreamKey],
    build_rel: &Relation,
    build_table: &BuildTable,
    combined_src: &[SideSrc],
    combined_types: &[SqlType],
    referenced: &[usize],
    temp_src: &[SideSrc],
    temp_types: &[SqlType],
    residual: &[Expr],
    residual_cols: &[usize],
    is_left_join: bool,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Result<TaskOutput> {
    let mut slices: Vec<Option<ChunkCol<'_>>> = (0..schema.len()).map(|_| None).collect();
    for &idx in probe_open {
        if idx < schema.len() {
            let slice = sub_slice(source.column_slice(schema, idx)?, range.clone());
            slices[idx] = Some(ChunkCol::Storage(slice));
        }
    }
    let probe_chunk = ChunkView {
        slices,
        len: range.end.saturating_sub(range.start),
        deleted: source.deleted_state().cloned(),
        base_row: range.start,
        dict,
        now_ns,
    };

    // Pushed probe-side predicates (also re-evaluated as part of the
    // full WHERE over the gathered chunk; safe per pushdown rules).
    let mut kept: Vec<u32> = Vec::with_capacity(probe_chunk.len);
    if probe_preds.is_empty() {
        kept.extend(0..probe_chunk.len as u32);
    } else {
        let mut mask = vec![true; probe_chunk.len];
        for pred in probe_preds {
            let tri = eval_tri(pred, &probe_chunk)?;
            for (i, t) in tri.iter().enumerate() {
                if *t != 1 {
                    mask[i] = false;
                }
            }
        }
        for (i, &k) in mask.iter().enumerate() {
            if k {
                kept.push(i as u32);
            }
        }
    }
    // Tombstoned probe rows are invisible to the join (§10.2 JOIN
    // leaf row): drop them from `kept` before probing/gathering, in
    // both the pushed-predicate and the all-rows cases above.
    if let Some(state) = source.deleted_state() {
        kept.retain(|&local| !state.is_deleted(range.start + local as usize));
    }

    // Hash probe: (kept-probe index, build row) pairs, probe-major,
    // build rows in insertion order per key.
    let probe_cols: Vec<ProbeCol<'_>> = keys
        .iter()
        .map(|k| probe_col_for(&probe_chunk, k.probe_leaf, k.mode))
        .collect();
    let mut pairs: Vec<(u32, u32)> = Vec::new();
    let mut words: Vec<u64> = vec![0; keys.len()];
    let mut probe_strs: Vec<Option<&str>> = vec![None; keys.len()];
    for (ki, &pos) in kept.iter().enumerate() {
        let pos = pos as usize;
        let mut ok = true;
        for (i, pc) in probe_cols.iter().enumerate() {
            match pc.word(pos, dict) {
                Some(w) => words[i] = w,
                None => {
                    ok = false;
                    break;
                }
            }
            if keys[i].mode == KeyMode::Str {
                probe_strs[i] = pc.str_at(pos, dict);
                if probe_strs[i].is_none() {
                    ok = false;
                    break;
                }
            }
        }
        if !ok {
            continue;
        }
        let (head, exact) = build_table.head_for_words(&words);
        if let Some(mut row) = head {
            loop {
                let r = row as usize;
                let good = exact
                    || (0..keys.len()).all(|i| {
                        let k = &keys[i];
                        let base = r * build_table.nkeys + i;
                        build_table.build_words[base] == words[i]
                            && (k.mode != KeyMode::Str
                                || rel_key_str(&build_rel.cols[k.build_pos], r, dict)
                                    == probe_strs[i])
                    });
                if good {
                    pairs.push((ki as u32, row as u32));
                }
                row = build_table.next[r];
                if row < 0 {
                    break;
                }
            }
        }
    }

    // Residual conjuncts over a gathered temp-schema (`left ++ right`)
    // candidate chunk.
    if !residual.is_empty() && !pairs.is_empty() {
        let probe_identity = probe_preds.is_empty()
            && kept.iter().enumerate().all(|(i, &p)| p as usize == i)
            && pairs
                .iter()
                .enumerate()
                .all(|(i, &(ki, _))| ki as usize == i);
        let temp_gathered = gather_for_sources(
            temp_src,
            temp_types,
            residual_cols,
            &probe_chunk,
            &kept,
            &pairs,
            probe_identity,
            build_rel,
        );
        let temp_chunk =
            chunk_from_gathered(&temp_gathered, residual_cols, pairs.len(), dict, now_ns);
        let mut mask = vec![true; pairs.len()];
        for res in residual {
            let tri = eval_tri(res, &temp_chunk)?;
            for (i, t) in tri.iter().enumerate() {
                if *t != 1 {
                    mask[i] = false;
                }
            }
        }
        let mut kept_pairs: Vec<(u32, u32)> = Vec::with_capacity(pairs.len());
        for (p, &k) in pairs.iter().zip(mask.iter()) {
            if k {
                kept_pairs.push(*p);
            }
        }
        pairs = kept_pairs;
    }

    // LEFT JOIN: preserved probe rows with no surviving match get one
    // NULL-extended pair.
    let pairs: Vec<(u32, u32)> = if is_left_join {
        let mut out: Vec<(u32, u32)> = Vec::with_capacity(pairs.len() + kept.len());
        let mut cur = 0usize;
        for ki in 0..kept.len() {
            let start = cur;
            while cur < pairs.len() && pairs[cur].0 == ki as u32 {
                cur += 1;
            }
            if start == cur {
                out.push((ki as u32, NO_BUILD_ROW));
            } else {
                out.extend_from_slice(&pairs[start..cur]);
            }
        }
        out
    } else {
        pairs
    };

    if pairs.is_empty() {
        // Empty gathered chunk: return the same empty partials the
        // runners would, without depending on len-0 kernel paths.
        return Ok(match (plan.is_aggregate, agg_mode) {
            (true, AggMode::Typed) => {
                if plan.group_by.is_empty() {
                    TaskOutput::Typed(TypedChunk {
                        groups: vec![TypedGroup {
                            rep: GroupKey::Empty,
                            key_values: Vec::new(),
                            accs: plan.aggregates.iter().map(fresh_acc).collect(),
                        }],
                    })
                } else {
                    TaskOutput::Typed(TypedChunk { groups: Vec::new() })
                }
            }
            (true, AggMode::Generic) => TaskOutput::Agg(AggChunk::default()),
            (false, _) => TaskOutput::Rows(Vec::new()),
        });
    }

    let probe_identity = probe_preds.is_empty()
        && kept.iter().enumerate().all(|(i, &p)| p as usize == i)
        && pairs
            .iter()
            .enumerate()
            .all(|(i, &(ki, _))| ki as usize == i);
    let gathered = gather_for_sources(
        combined_src,
        combined_types,
        referenced,
        &probe_chunk,
        &kept,
        &pairs,
        probe_identity,
        build_rel,
    );
    let chunk = chunk_from_gathered(&gathered, referenced, pairs.len(), dict, now_ns);
    if plan.is_aggregate {
        Ok(match agg_mode {
            AggMode::Typed => TaskOutput::Typed(run_agg_chunk_typed(plan, &chunk)?),
            AggMode::Generic => TaskOutput::Agg(run_agg_chunk(plan, &chunk)?),
        })
    } else {
        Ok(TaskOutput::Rows(run_row_chunk(plan, &chunk)?))
    }
}

/// Estimated row count of a base table (all partitions), for choosing
/// the smaller INNER JOIN build side. `None` on any lookup failure
/// (the caller then falls back to the materialised path, which
/// reports the real error). Deliberately PHYSICAL (§4.4 audit): a
/// planning estimate only — tombstones change build-side cost by a
/// factor the join choice tolerates, and exact live counts would
/// need a snapshot per table on every join.
fn estimate_table_rows(engine: &crate::Engine, name: &str) -> Option<u64> {
    let handle = engine.lookup_table(name).ok()?;
    let dates = handle.list_dates().ok()?;
    let mut total: u64 = 0;
    if handle.is_in_memory() {
        let guard = handle.mem_guard()?;
        for date in &dates {
            if let Some(columns) = guard.get(date) {
                total += columns.first().map_or(0, super::catalog::MemColumn::len) as u64;
            }
        }
    } else {
        // Metadata-only estimate (first column file length / width):
        // opening a `Partition` here would flush and re-read the
        // schema per call, which measurably penalises every join.
        let root = engine.backend().root()?;
        let first = handle.schema().first()?;
        let width = first.width() as u64;
        if width == 0 {
            return None;
        }
        for date in &dates {
            let path = root.join(date.to_string()).join(name).join(&first.name);
            match std::fs::metadata(&path) {
                Ok(m) => total += m.len() / width,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return None,
            }
        }
    }
    Some(total)
}

fn source_contains_asof(source: &SourcePlan) -> bool {
    match source {
        SourcePlan::Join {
            left,
            right,
            join_type,
            ..
        } => {
            *join_type == JoinType::Asof
                || source_contains_asof(left)
                || source_contains_asof(right)
        }
        _ => false,
    }
}

/// Hashable ASOF key value (numeric longs/floats unified when exact).
fn asof_key_val(v: &Value) -> KeyVal {
    match v {
        Value::Long(x) if x.unsigned_abs() < (1u64 << 53) => KeyVal::of(&Value::Float(*x as f64)),
        _ => KeyVal::of(v),
    }
}

fn value_to_ts(v: &Value) -> Option<i64> {
    match v {
        Value::Timestamp(ns) => Some(*ns),
        Value::Long(x) => Some(*x),
        Value::Text(t) => parse_timestamp_ns(t).ok(),
        _ => None,
    }
}

/// Evaluate `expr` over every row of `rel` (chunked), collecting values.
fn eval_over_relation(
    rel: &Relation,
    expr: &Expr,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Vec<Value>> {
    check_token(cancel)?;
    let mut out = Vec::with_capacity(rel.len);
    let mut start = 0;
    while start < rel.len {
        check_token(cancel)?;
        let end = (start + CHUNK_ROWS).min(rel.len);
        let chunk = relation_chunk(rel, start..end, dict, now_ns);
        let vec = eval_expr(expr, &chunk)?;
        for i in 0..chunk.len {
            out.push(vec.get_value(i, dict));
        }
        start = end;
    }
    Ok(out)
}

/// One cell of a relation column as a `Value` (sentinels become NULL).
fn relcol_get_value(col: &RelCol, i: usize, dict: &SymSnapshot) -> Value {
    match col {
        RelCol::Bool(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(Value::Bool)
            .unwrap_or(Value::Null),
        RelCol::Long(v) => match v.get(i).copied() {
            Some(x) if x != LONG_NULL => Value::Long(x),
            _ => Value::Null,
        },
        RelCol::Float(v) => match v.get(i).copied() {
            Some(f) if !f.is_nan() => Value::Float(f),
            _ => Value::Null,
        },
        RelCol::Symbol(v) => match v.get(i).copied() {
            Some(idx) if idx != SYMBOL_NULL => dict
                .get_str(idx)
                .map(|s| Value::Text(s.to_string()))
                .unwrap_or(Value::Null),
            _ => Value::Null,
        },
        RelCol::Timestamp(v) => match v.get(i).copied() {
            Some(ns) if ns != i64::MIN => Value::Timestamp(ns),
            _ => Value::Null,
        },
        RelCol::Text(v) => v
            .get(i)
            .cloned()
            .flatten()
            .map(Value::Text)
            .unwrap_or(Value::Null),
        RelCol::Numeric(v) => v
            .get(i)
            .cloned()
            .flatten()
            .map(Value::Numeric)
            .unwrap_or(Value::Null),
    }
}

/// Push the `pos`-th value of a storage slice onto a relation column.
fn push_slice_at(col: &mut RelCol, slice: &ColumnSlice<'_>, pos: usize) {
    match (&mut *col, slice) {
        (RelCol::Bool(out), ColumnSlice::Bool(v)) => {
            out.push(v.get(pos).map(|&b| Some(b != 0)).unwrap_or(None))
        }
        (RelCol::Long(out), ColumnSlice::Long(v)) => {
            out.push(v.get(pos).copied().unwrap_or(LONG_NULL))
        }
        (RelCol::Long(out), ColumnSlice::Short(v)) => {
            out.push(v.get(pos).map(|&x| widen_short(x)).unwrap_or(LONG_NULL))
        }
        (RelCol::Long(out), ColumnSlice::Int(v)) => {
            out.push(v.get(pos).map(|&x| widen_int(x)).unwrap_or(LONG_NULL))
        }
        (RelCol::Float(out), ColumnSlice::Float(v)) => {
            out.push(v.get(pos).copied().unwrap_or(f64::NAN))
        }
        (RelCol::Float(out), ColumnSlice::Real(v)) => {
            out.push(v.get(pos).map(|&x| x as f64).unwrap_or(f64::NAN))
        }
        (RelCol::Symbol(out), ColumnSlice::Symbol(v)) => {
            out.push(v.get(pos).copied().unwrap_or(SYMBOL_NULL))
        }
        (RelCol::Timestamp(out), ColumnSlice::Timestamp(v)) => {
            out.push(v.get(pos).copied().unwrap_or(i64::MIN))
        }
        (RelCol::Numeric(out), ColumnSlice::Numeric8 { coeff, scale }) => out.push(
            coeff
                .get(pos)
                .and_then(|&x| (x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale))),
        ),
        (RelCol::Numeric(out), ColumnSlice::Numeric16 { coeff, scale }) => out.push(
            coeff
                .get(pos)
                .and_then(|&x| (x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale))),
        ),
        _ => col.extend_nulls(1),
    }
}

/// Push the `i`-th value of a gathered column onto a relation column.
/// Append every row of `g` to `col` in bulk (Phase 7c Q11: when a
/// positions selection passes the predicate mask unchanged, the
/// per-row `push_gathered_at` loop over 100k+ rows was pure overhead
/// next to `extend_from_slice`).
fn append_gathered_all(col: &mut RelCol, g: &GatheredCol) {
    match (&mut *col, g) {
        (RelCol::Bool(out), GatheredCol::Bool(v)) => {
            out.extend(v.iter().map(|&b| Some(b != 0)));
        }
        (RelCol::Bool(out), GatheredCol::BoolOpt(v)) => {
            out.extend(v.iter().copied());
        }
        (RelCol::Long(out), GatheredCol::Long(v)) => out.extend_from_slice(v),
        (RelCol::Float(out), GatheredCol::Float(v)) => out.extend_from_slice(v),
        (RelCol::Symbol(out), GatheredCol::Symbol(v)) => out.extend_from_slice(v),
        (RelCol::Timestamp(out), GatheredCol::Timestamp(v)) => out.extend_from_slice(v),
        (RelCol::Text(out), GatheredCol::Text(v)) => out.extend(v.iter().cloned()),
        (RelCol::Numeric(out), GatheredCol::Numeric(v)) => out.extend(v.iter().cloned()),
        _ => {
            let n = match g {
                GatheredCol::Bool(v) => v.len(),
                GatheredCol::BoolOpt(v) => v.len(),
                GatheredCol::Long(v) => v.len(),
                GatheredCol::Float(v) => v.len(),
                GatheredCol::Symbol(v) => v.len(),
                GatheredCol::Timestamp(v) => v.len(),
                GatheredCol::Text(v) => v.len(),
                GatheredCol::Numeric(v) => v.len(),
            };
            col.extend_nulls(n);
        }
    }
}

fn push_gathered_at(col: &mut RelCol, g: &GatheredCol, i: usize) {
    match (&mut *col, g) {
        (RelCol::Bool(out), GatheredCol::Bool(v)) => {
            out.push(v.get(i).map(|&b| Some(b != 0)).unwrap_or(None))
        }
        (RelCol::Bool(out), GatheredCol::BoolOpt(v)) => out.push(v.get(i).copied().flatten()),
        (RelCol::Long(out), GatheredCol::Long(v)) => {
            out.push(v.get(i).copied().unwrap_or(LONG_NULL))
        }
        (RelCol::Float(out), GatheredCol::Float(v)) => {
            out.push(v.get(i).copied().unwrap_or(f64::NAN))
        }
        (RelCol::Symbol(out), GatheredCol::Symbol(v)) => {
            out.push(v.get(i).copied().unwrap_or(SYMBOL_NULL))
        }
        (RelCol::Timestamp(out), GatheredCol::Timestamp(v)) => {
            out.push(v.get(i).copied().unwrap_or(i64::MIN))
        }
        (RelCol::Text(out), GatheredCol::Text(v)) => out.push(v.get(i).cloned().flatten()),
        (RelCol::Numeric(out), GatheredCol::Numeric(v)) => out.push(v.get(i).cloned().flatten()),
        _ => col.extend_nulls(1),
    }
}

/// Decomposed ASOF/LT match condition.
struct AsofDecomp {
    /// Equality key pairs over (left expr, right expr).
    keys: Vec<(Expr, Expr)>,
    /// Left time expression.
    left_time: Expr,
    /// Right time expression.
    right_time: Expr,
    /// The time comparison was strict (`right < left`).
    strict_op: bool,
    /// Remaining conjuncts (must hold for a candidate right row).
    residuals: Vec<Expr>,
}

fn decompose_asof(
    on: Option<&Expr>,
    lwidth: usize,
    left_out: &[CombinedColumn],
    right_out: &[CombinedColumn],
) -> Result<AsofDecomp> {
    let mut keys: Vec<(Expr, Expr)> = Vec::new();
    let mut time: Option<(Expr, Expr, bool)> = None;
    let mut residuals: Vec<Expr> = Vec::new();
    let side_of = |e: &Expr| -> (bool, bool) {
        // (references only left columns, references only right columns)
        let cols = expr_column_set(e);
        let any_left = cols.iter().any(|&c| c < lwidth);
        let any_right = cols.iter().any(|&c| c >= lwidth);
        (!any_right, !any_left)
    };
    if let Some(on_expr) = on {
        let mut conjuncts: Vec<&Expr> = Vec::new();
        collect_conjuncts(on_expr, &mut conjuncts);
        for conj in conjuncts {
            if matches!(conj, Expr::Literal(Value::Bool(true))) {
                continue;
            }
            match conj {
                Expr::Binary {
                    op, left, right, ..
                } => {
                    let (l_only_a, r_only_a) = side_of(left);
                    let (l_only_b, r_only_b) = side_of(right);
                    let has_a = !expr_column_set(left).is_empty();
                    let has_b = !expr_column_set(right).is_empty();
                    match op {
                        BinaryOp::Eq => {
                            if has_a && has_b && l_only_a && r_only_b {
                                keys.push(((**left).clone(), (**right).clone()));
                            } else if has_a && has_b && r_only_a && l_only_b {
                                keys.push(((**right).clone(), (**left).clone()));
                            } else {
                                residuals.push(conj.clone());
                            }
                        }
                        BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => {
                            let candidate = if has_a && has_b && l_only_a && r_only_b {
                                // left <op> right: need right <= left.
                                match op {
                                    BinaryOp::Gt => Some((true, true)),
                                    BinaryOp::GtEq => Some((false, true)),
                                    _ => None,
                                }
                            } else if has_a && has_b && r_only_a && l_only_b {
                                // right <op> left: need right <= left.
                                match op {
                                    BinaryOp::Lt => Some((true, false)),
                                    BinaryOp::LtEq => Some((false, false)),
                                    _ => None,
                                }
                            } else {
                                None
                            };
                            match candidate {
                                Some((strict, left_is_a)) => {
                                    if time.is_some() {
                                        return Err(Error::Unsupported(
                                            "ASOF JOIN with multiple time comparisons is not supported"
                                                .to_string(),
                                        ));
                                    }
                                    let (le, re) = if left_is_a {
                                        ((**left).clone(), (**right).clone())
                                    } else {
                                        ((**right).clone(), (**left).clone())
                                    };
                                    time = Some((le, re, strict));
                                }
                                None => {
                                    if (has_a && has_b && l_only_a && r_only_b)
                                        || (has_a && has_b && r_only_a && l_only_b)
                                    {
                                        return Err(Error::Unsupported(
                                            "ASOF JOIN time comparison must be of the form right_ts <= left_ts (e.g. t.ts >= q.ts)"
                                                .to_string(),
                                        ));
                                    }
                                    residuals.push(conj.clone());
                                }
                            }
                        }
                        _ => residuals.push(conj.clone()),
                    }
                }
                other => residuals.push(other.clone()),
            }
        }
    }
    let designated = |cols: &[CombinedColumn], off: usize, side: &str| -> Result<Expr> {
        cols.iter()
            .position(|c| c.ty == SqlType::Timestamp)
            .map(|idx| Expr::Column {
                idx: idx + off,
                name: cols[idx].name.clone(),
                ty: cols[idx].ty,
            })
            .ok_or_else(|| {
                Error::Unsupported(format!(
                    "ASOF JOIN requires a time comparison or a designated timestamp column on the {side} side"
                ))
            })
    };
    let (left_time, right_time, strict_op) = match time {
        Some((l, r, s)) => (l, r, s),
        None => (
            designated(left_out, 0, "left")?,
            designated(right_out, lwidth, "right")?,
            false,
        ),
    };
    for (e, side) in [(&left_time, "left"), (&right_time, "right")] {
        match e.ty() {
            SqlType::Timestamp | SqlType::Long | SqlType::Null => {}
            other => {
                return Err(Error::TypeError(format!(
                    "ASOF JOIN {side} time expression must be a timestamp, got {other}"
                )));
            }
        }
    }
    Ok(AsofDecomp {
        keys,
        left_time,
        right_time,
        strict_op,
        residuals,
    })
}

#[allow(clippy::too_many_arguments)]
fn execute_asof_join(
    engine: &crate::Engine,
    left: &SourcePlan,
    right: &SourcePlan,
    on: Option<&Expr>,
    tolerance_ns: Option<i64>,
    strict: bool,
    needed: &std::collections::HashSet<usize>,
    preds: &[Expr],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Relation> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let left_out = source_output_columns(engine, left)?;
    let right_out = source_output_columns(engine, right)?;
    let lwidth = left_out.len();
    let rwidth = right_out.len();
    let decomp = decompose_asof(on, lwidth, &left_out, &right_out)?;
    let effective_strict = strict || decomp.strict_op;

    // Needed positions per side (+ key/time/residual columns).
    let mut left_needed: std::collections::HashSet<usize> =
        needed.iter().copied().filter(|&p| p < lwidth).collect();
    let mut right_needed: std::collections::HashSet<usize> = needed
        .iter()
        .copied()
        .filter(|&p| p >= lwidth)
        .map(|p| p - lwidth)
        .collect();
    for (le, re) in &decomp.keys {
        left_needed.extend(expr_column_set(le).into_iter().filter(|&c| c < lwidth));
        right_needed.extend(
            expr_column_set(re)
                .into_iter()
                .filter(|&c| c >= lwidth)
                .map(|c| c - lwidth),
        );
    }
    left_needed.extend(
        expr_column_set(&decomp.left_time)
            .into_iter()
            .filter(|&c| c < lwidth),
    );
    right_needed.extend(
        expr_column_set(&decomp.right_time)
            .into_iter()
            .filter(|&c| c >= lwidth)
            .map(|c| c - lwidth),
    );
    for r in &decomp.residuals {
        for c in expr_column_set(r) {
            if c < lwidth {
                left_needed.insert(c);
            } else {
                right_needed.insert(c - lwidth);
            }
        }
    }

    let right_keep: Vec<usize> = (0..rwidth).collect();
    let (left_preds, _right_preds, post_preds) =
        split_join_where(preds, lwidth, JoinType::Asof, &right_keep, lwidth + rwidth);

    let left_rel = execute_source(engine, left, &left_needed, &left_preds, dict, now_ns, stats)?;

    // Direct on-disk/in-memory path: binary search the right side's
    // grouped index (or whole sorted partition) without materialising
    // the right table.
    if decomp.residuals.is_empty() {
        if let SourcePlan::Table { name, .. } = right {
            if let Some(result) = try_asof_direct(
                engine,
                name,
                &decomp,
                effective_strict,
                tolerance_ns,
                &left_rel,
                &right_out,
                lwidth,
                &right_needed,
                dict_ref,
                now_ns,
                stats,
            ) {
                let rel = result?;
                return filter_relation(&rel, &post_preds, dict_ref, now_ns, stats.cancel_token());
            }
        }
    }

    // Materialised path: group the right side by key, sort each group
    // by (time, storage order), binary-search per left row (parallel
    // over left rows).
    let right_rel = execute_source(engine, right, &right_needed, &[], dict, now_ns, stats)?;
    stats.materialised_join_rows += left_rel.len as u64;

    let mut left_key_vals: Vec<Vec<Value>> = Vec::with_capacity(decomp.keys.len());
    for (le, _) in &decomp.keys {
        left_key_vals.push(eval_over_relation(
            &left_rel,
            le,
            dict_ref,
            now_ns,
            stats.cancel_token(),
        )?);
    }
    // Right-side expressions carry combined indexes (>= lwidth);
    // remap them to right-local positions for `right_rel`.
    let right_map: Vec<Option<usize>> = (0..lwidth + rwidth)
        .map(|i| if i >= lwidth { Some(i - lwidth) } else { None })
        .collect();
    let right_local = |e: &Expr| -> Expr { remap_expr_columns(e, &right_map) };
    let mut right_key_vals: Vec<Vec<Value>> = Vec::with_capacity(decomp.keys.len());
    for (_, re) in &decomp.keys {
        let local = right_local(re);
        right_key_vals.push(eval_over_relation(
            &right_rel,
            &local,
            dict_ref,
            now_ns,
            stats.cancel_token(),
        )?);
    }
    let left_times: Vec<Option<i64>> = eval_over_relation(
        &left_rel,
        &decomp.left_time,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    )?
    .iter()
    .map(value_to_ts)
    .collect();
    let right_time_local = right_local(&decomp.right_time);
    let right_times: Vec<Option<i64>> = eval_over_relation(
        &right_rel,
        &right_time_local,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    )?
    .iter()
    .map(value_to_ts)
    .collect();

    let mut left_keys: Vec<Vec<KeyVal>> = Vec::with_capacity(left_rel.len);
    if left_key_vals.is_empty() {
        for _ in 0..left_rel.len {
            left_keys.push(Vec::new());
        }
    } else {
        // Transpose the key columns row-wise (all columns have
        // `left_rel.len` entries by construction).
        let mut col_iters: Vec<std::slice::Iter<'_, Value>> =
            left_key_vals.iter().map(|c| c.iter()).collect();
        for (i, _) in left_key_vals[0].iter().enumerate() {
            if i & (CHUNK_ROWS - 1) == 0 {
                stats.check_cancel()?;
            }
            left_keys.push(
                col_iters
                    .iter_mut()
                    .map(|it| asof_key_val(it.next().expect("key column length mismatch")))
                    .collect(),
            );
        }
    }

    let mut groups: HashMap<Vec<KeyVal>, (Vec<usize>, Vec<i64>)> = HashMap::new();
    for j in 0..right_rel.len {
        if j & (CHUNK_ROWS - 1) == 0 {
            stats.check_cancel()?;
        }
        if right_times[j].is_none() {
            continue;
        }
        let mut key: Vec<KeyVal> = Vec::with_capacity(decomp.keys.len());
        let mut has_null = false;
        for (k, _) in decomp.keys.iter().enumerate() {
            let kv = asof_key_val(&right_key_vals[k][j]);
            if kv == KeyVal::Null {
                has_null = true;
            }
            key.push(kv);
        }
        if has_null {
            continue;
        }
        groups.entry(key).or_default().0.push(j);
    }
    for (rows, times) in groups.values_mut() {
        stats.check_cancel()?;
        if stats.cancel_token().is_some() {
            merge_sort_cancellable(
                rows,
                |&a, &b| {
                    right_times[a]
                        .unwrap_or(i64::MIN)
                        .cmp(&right_times[b].unwrap_or(i64::MIN))
                },
                stats.cancel_token(),
            )?;
        } else {
            rows.sort_by_key(|&j| right_times[j].unwrap_or(i64::MIN));
        }
        *times = rows
            .iter()
            .map(|&j| right_times[j].unwrap_or(i64::MIN))
            .collect();
    }

    let residuals = &decomp.residuals;
    let check_residuals = |li: usize, rj: usize| -> Result<bool> {
        if residuals.is_empty() {
            return Ok(true);
        }
        let mut cols: Vec<RelCol> = left_rel
            .cols
            .iter()
            .map(|c| c.gather(std::slice::from_ref(&Some(li))))
            .collect();
        cols.extend(
            right_rel
                .cols
                .iter()
                .map(|c| c.gather(std::slice::from_ref(&Some(rj)))),
        );
        let combined = Relation { cols, len: 1 };
        let chunk = relation_chunk(&combined, 0..1, dict_ref, now_ns);
        for r in residuals {
            if eval_tri(r, &chunk)?.first().copied().unwrap_or(0) != 1 {
                return Ok(false);
            }
        }
        Ok(true)
    };

    let cancel_token = stats.cancel_token.clone();
    let results: Vec<(Option<usize>, u64)> = (0..left_rel.len)
        .into_par_iter()
        .map(|i| -> Result<(Option<usize>, u64)> {
            check_token(cancel_token.as_deref())?;
            let mut examined: u64 = 0;
            let Some(lt) = left_times.get(i).copied().flatten() else {
                return Ok((None, 0));
            };
            if left_keys[i].contains(&KeyVal::Null) {
                return Ok((None, 0));
            }
            let Some((rows, times)) = groups.get(&left_keys[i]) else {
                return Ok((None, 0));
            };
            if !times.is_empty() {
                examined += u64::from((times.len() as u64).ilog2()) + 1;
            }
            let ub = if effective_strict {
                times.partition_point(|&t| t < lt)
            } else {
                times.partition_point(|&t| t <= lt)
            };
            let mut cand = ub;
            while cand > 0 {
                cand -= 1;
                examined += 1;
                let t = times[cand];
                if let Some(tol) = tolerance_ns {
                    if lt - t > tol {
                        return Ok((None, examined));
                    }
                }
                let rj = rows[cand];
                if check_residuals(i, rj)? {
                    return Ok((Some(rj), examined));
                }
            }
            Ok((None, examined))
        })
        .collect::<Result<Vec<(Option<usize>, u64)>>>()?;
    let mut assignments: Vec<Option<usize>> = Vec::with_capacity(results.len());
    for (a, ex) in results {
        stats.asof_right_rows_examined += ex;
        assignments.push(a);
    }

    let mut cols: Vec<RelCol> = left_rel.cols;
    cols.extend(right_rel.cols.iter().map(|c| c.gather(&assignments)));
    let out = Relation {
        len: left_rel.len,
        cols,
    };
    filter_relation(&out, &post_preds, dict_ref, now_ns, stats.cancel_token())
}

/// Direct ASOF path over a base-table right side: per left row, binary
/// search newest→oldest partitions (grouped-index positions for a
/// single symbol key, whole-partition range otherwise). Returns `None`
/// when the shape is not covered (caller falls back to materialising).
#[allow(clippy::too_many_arguments)]
fn try_asof_direct(
    engine: &crate::Engine,
    right_name: &str,
    decomp: &AsofDecomp,
    effective_strict: bool,
    tolerance_ns: Option<i64>,
    left_rel: &Relation,
    right_out: &[CombinedColumn],
    lwidth: usize,
    right_needed: &std::collections::HashSet<usize>,
    dict: &SymSnapshot,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Option<Result<Relation>> {
    // Shape checks.
    let plain_col = |e: &Expr| match e {
        Expr::Column { idx, .. } => Some(*idx),
        _ => None,
    };
    let right_time_idx = plain_col(&decomp.right_time)? - lwidth;
    if right_out.get(right_time_idx).map(|c| c.ty) != Some(SqlType::Timestamp) {
        return None;
    }
    let key_right_idx: Option<usize> = match decomp.keys.len() {
        0 => None,
        1 => {
            let idx = plain_col(&decomp.keys[0].1)? - lwidth;
            if right_out.get(idx).map(|c| c.ty) != Some(SqlType::Symbol) {
                return None;
            }
            Some(idx)
        }
        _ => return None,
    };
    if let Some((le, _)) = decomp.keys.first() {
        plain_col(le)?;
    }
    plain_col(&decomp.left_time)?;
    let handle = match engine.lookup_table(right_name) {
        Ok(h) => h,
        Err(e) => return Some(Err(e)),
    };
    let schema = handle.schema().to_vec();
    let time_col_name = schema.get(right_time_idx)?.name.clone();
    if schema.get(right_time_idx).map(|c| c.ty) != Some(ColumnType::Timestamp) {
        return None;
    }
    let key_col_name: Option<String> = key_right_idx.map(|idx| schema[idx].name.clone());

    let in_memory = handle.is_in_memory();
    let mem_guard;
    let mut disk_partitions: Vec<Arc<crate::Partition>> = Vec::new();
    /// Right-side timestamp storage for one partition. Disk
    /// partitions borrow the mmap slice (the owning `Arc<Partition>`
    /// travels with it): the gallop/binary searches touch only the
    /// matched symbols' slices, so copying every partition's whole
    /// ts column (100M i64 at 1B scale, plus a page fault per page)
    /// was pure overhead. In-memory partitions keep their owned copy.
    enum TsData {
        Owned(Vec<i64>),
        Borrowed {
            _owner: Arc<crate::Partition>,
            // Address (not raw pointer) so `DirectPart` stays `Sync`
            // for the parallel match closures; the cast back happens
            // in `as_slice` under the same safety argument.
            addr: usize,
            len: usize,
        },
    }
    impl TsData {
        fn as_slice(&self) -> &[i64] {
            match self {
                TsData::Owned(v) => v.as_slice(),
                TsData::Borrowed { addr, len, .. } => {
                    // SAFETY: `_owner` keeps the `Partition` (and its
                    // mmap) alive for exactly as long as this
                    // `TsData`; `addr`/`len` were taken from
                    // `Partition::timestamp_column` on that owner and
                    // truncated to the snapshot row count, matching
                    // the old owned-copy semantics. The slice never
                    // outlives `&self`, and snapshot mmaps are
                    // read-only for the query's lifetime.
                    unsafe { std::slice::from_raw_parts(*addr as *const i64, *len) }
                }
            }
        }
    }
    struct DirectPart {
        ts: TsData,
        gi: Option<Arc<crate::attributes::GroupIndex>>,
        pi: Option<Arc<crate::attributes::PartedIndex>>,
        whole_sorted: bool,
        rows: usize,
    }
    let mut parts: Vec<DirectPart> = Vec::new();
    let dates: Vec<Date> = match handle.list_dates() {
        Ok(d) => d,
        Err(e) => return Some(Err(e)),
    };
    if in_memory {
        // Sorted attribute only tracks the designated timestamp.
        if handle.designated_ts_index() != Some(right_time_idx) {
            return None;
        }
        mem_guard = handle.mem_guard();
        let guard = mem_guard.as_ref()?;
        for date in &dates {
            let Some(columns) = guard.get(date) else {
                continue;
            };
            let ts: Vec<i64> = match columns.get(right_time_idx) {
                Some(super::catalog::MemColumn::Timestamp(v)) => v.clone(),
                _ => return None,
            };
            let rows = ts.len();
            let sorted_whole = handle.mem_sorted_flag(*date);
            // Parted route: sealed by the key column, empty tail.
            let pi: Option<Arc<crate::attributes::PartedIndex>> =
                if !sorted_whole && key_right_idx.is_some() {
                    match (handle.cluster_col_idx(), handle.parted_index_for(*date)) {
                        (Some(cidx), Ok(Some(pi)))
                            if Some(cidx) == key_right_idx && pi.body_rows() == rows =>
                        {
                            Some(pi)
                        }
                        (_, Err(e)) => return Some(Err(e)),
                        _ => None,
                    }
                } else {
                    None
                };
            if !sorted_whole && pi.is_none() {
                return None;
            }
            let gi = if pi.is_some() {
                None
            } else {
                match (key_right_idx, key_col_name.as_ref()) {
                    (Some(kidx), _) => match columns.get(kidx) {
                        Some(super::catalog::MemColumn::Symbol(symbols)) => {
                            handle.mem_group_index(*date, kidx, symbols)
                        }
                        _ => return None,
                    },
                    _ => None,
                }
            };
            parts.push(DirectPart {
                ts: TsData::Owned(ts),
                gi,
                pi,
                whole_sorted: sorted_whole,
                rows,
            });
        }
    } else {
        mem_guard = None;
        for (date, snap) in dates.iter().zip(handle.disk_snapshots_grouped(&dates)) {
            let snap = match snap {
                Ok(s) => s,
                Err(e) => return Some(Err(e)),
            };
            let _ = date;
            // Direct position searches ignore the bitmap (§10.2):
            // decline to the materialized ASOF path when this
            // partition carries tombstones.
            if snap
                .deleted
                .as_ref()
                .is_some_and(|d| d.any_deleted_in(0..snap.row_count))
            {
                return None;
            }
            let part = snap.partition.as_ref();
            let sorted_whole = matches!(part.sorted_attr(&time_col_name), Ok(true));
            let ts_full = match part.timestamp_column(&time_col_name) {
                Ok(v) => v,
                Err(e) => return Some(Err(e)),
            };
            let rows = match part.row_count() {
                Ok(n) => n,
                Err(e) => return Some(Err(e)),
            };
            // Parted route: fully-sealed `.parted` for the key
            // column (empty tail required), slices ts-ascending.
            let pi: Option<Arc<crate::attributes::PartedIndex>> = if !sorted_whole {
                match key_col_name.as_ref() {
                    Some(col) => match part.parted_index(col) {
                        Ok(Some(pi)) if pi.body_rows() == rows => Some(pi),
                        Ok(_) => None,
                        Err(e) => return Some(Err(e)),
                    },
                    None => None,
                }
            } else {
                None
            };
            if !sorted_whole && pi.is_none() {
                return None;
            }
            let gi = if pi.is_some() {
                None
            } else {
                match key_col_name.as_ref() {
                    Some(col) => match part.group_index(col) {
                        Ok(g) => Some(g),
                        Err(e) => return Some(Err(e)),
                    },
                    None => None,
                }
            };
            disk_partitions.push(Arc::clone(&snap.partition));
            let n = rows.min(ts_full.len());
            parts.push(DirectPart {
                ts: TsData::Borrowed {
                    _owner: Arc::clone(&snap.partition),
                    addr: ts_full.as_ptr() as usize,
                    len: n,
                },
                gi,
                pi,
                whole_sorted: sorted_whole,
                rows,
            });
        }
    }

    let prof = exec_profile_enabled();
    let t_setup = prof.then(std::time::Instant::now);
    // Left key/time values.
    let left_times: Vec<Option<i64>> = match eval_over_relation(
        left_rel,
        &decomp.left_time,
        dict,
        now_ns,
        stats.cancel_token(),
    ) {
        Ok(vs) => vs.iter().map(value_to_ts).collect(),
        Err(e) => return Some(Err(e)),
    };
    let left_syms: Vec<Option<u32>> = match (key_right_idx, decomp.keys.first()) {
        (Some(_), Some((le, _))) => {
            // Fast path: a plain left symbol column is already raw
            // dictionary ids — never resolve text per row.
            let plain_left = match le {
                Expr::Column { idx, .. } => left_rel.cols.get(*idx).and_then(|c| match c {
                    RelCol::Symbol(v) => Some(
                        v.iter()
                            .map(|&x| if x == SYMBOL_NULL { None } else { Some(x) })
                            .collect::<Vec<Option<u32>>>(),
                    ),
                    _ => None,
                }),
                _ => None,
            };
            match plain_left {
                Some(v) => v,
                None => {
                    match eval_over_relation(left_rel, le, dict, now_ns, stats.cancel_token()) {
                        Ok(vs) => vs
                            .iter()
                            .map(|v| match v {
                                Value::Text(t) => dict.resolve(t),
                                _ => None,
                            })
                            .collect(),
                        Err(e) => return Some(Err(e)),
                    }
                }
            }
        }
        _ => vec![None; left_rel.len],
    };

    // Chunked gallop matching (Phase 7c, mirror of the streaming-agg
    // B3 path): when left times are nondecreasing per symbol, a
    // per-symbol cursor advances through each right sequence once
    // per chunk instead of binary-searching every left row
    // (Q10mat: 1M left rows over ~1k-quote sequences). Eligibility
    // mirrors `try_execute_asof_streaming_agg`.
    let gallop_direct = key_right_idx.is_some()
        && dict.len() <= 65_536
        && !parts.is_empty()
        && parts
            .iter()
            .all(|p| p.rows == 0 || p.pi.is_some() || p.gi.is_some())
        && {
            // Per-symbol monotonicity plus a density gate: a gallop
            // cursor examines every right row it consumes, while
            // binary search examines ~log2(seq) per left row. With
            // few left rows per symbol (sparse left side) the cursor
            // touches far more right rows than it saves; require
            // >=16 keyed left rows per distinct symbol to amortise
            // (scale shapes — Q10mat/Q10agg — are at ~200/symbol).
            let mut last: Vec<Option<i64>> = vec![None; dict.len()];
            let mut ok = true;
            let mut keyed: usize = 0;
            let mut distinct: usize = 0;
            for (ci, (&lt, &sym)) in left_times.iter().zip(left_syms.iter()).enumerate() {
                if ci & (CHUNK_ROWS - 1) == 0 {
                    if let Err(e) = stats.check_cancel() {
                        return Some(Err(e));
                    }
                }
                let (Some(t), Some(s)) = (lt, sym) else {
                    continue;
                };
                keyed += 1;
                let Some(slot) = last.get_mut(s as usize) else {
                    ok = false;
                    break;
                };
                match slot {
                    Some(prev) if t < *prev => {
                        ok = false;
                        break;
                    }
                    Some(_) => *slot = Some(t),
                    slot @ None => {
                        distinct += 1;
                        *slot = Some(t);
                    }
                }
            }
            ok && distinct > 0 && keyed >= distinct.saturating_mul(16)
        };
    if prof {
        eprintln!(
            "[exec-profile] asof_setup ms={:.3} parts={} gallop={}",
            t_setup.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3),
            parts.len(),
            gallop_direct
        );
    }
    let t_match = prof.then(std::time::Instant::now);
    let cancel_token = stats.cancel_token.clone();
    let results: Vec<(Option<(usize, usize)>, u64)> = if gallop_direct {
        let ts_parts: Vec<&[i64]> = parts.iter().map(|p| p.ts.as_slice()).collect();
        let pis: Vec<Option<Arc<crate::attributes::PartedIndex>>> =
            parts.iter().map(|p| p.pi.clone()).collect();
        let gis: Vec<Option<Arc<crate::attributes::GroupIndex>>> =
            parts.iter().map(|p| p.gi.clone()).collect();
        let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
        let mut start = 0;
        while start < left_rel.len {
            let end = (start + CHUNK_ROWS).min(left_rel.len);
            ranges.push(start..end);
            start = end;
        }
        let cancel_token = stats.cancel_token.clone();
        let chunked: Vec<AsofMatchChunk> = match ranges
            .par_iter()
            .map(|range| -> Result<AsofMatchChunk> {
                check_token(cancel_token.as_deref())?;
                let mut cursors: Vec<Option<AsofCursor>> = vec![None; dict.len()];
                let mut out: AsofMatchChunk = Vec::with_capacity(range.end - range.start);
                for i in range.clone() {
                    let (found, ex) = match (left_times[i], left_syms[i]) {
                        (Some(lt), Some(sid)) if (sid as usize) < cursors.len() => {
                            let slot = &mut cursors[sid as usize];
                            let (cand, cand_ts, ex) = match slot {
                                None => {
                                    let (cur, ex) = asof_cursor_init(
                                        &ts_parts,
                                        &pis,
                                        &gis,
                                        sid,
                                        lt,
                                        effective_strict,
                                    );
                                    let r = (cur.cand, cur.cand_ts, ex);
                                    *slot = Some(cur);
                                    r
                                }
                                Some(cur) => {
                                    let ex = asof_cursor_advance(
                                        cur,
                                        &ts_parts,
                                        &pis,
                                        &gis,
                                        sid,
                                        lt,
                                        effective_strict,
                                    );
                                    (cur.cand, cur.cand_ts, ex)
                                }
                            };
                            let m = match cand {
                                Some(c) if tolerance_ns.is_none_or(|tol| lt - cand_ts <= tol) => {
                                    Some(c)
                                }
                                _ => None,
                            };
                            (m, ex)
                        }
                        _ => (None, 0),
                    };
                    out.push((found, ex));
                }
                Ok(out)
            })
            .collect::<Result<Vec<AsofMatchChunk>>>()
        {
            Ok(c) => c,
            Err(e) => return Some(Err(e)),
        };
        chunked.into_iter().flatten().collect()
    } else {
        match (0..left_rel.len)
            .into_par_iter()
            .map(|i| -> Result<(Option<(usize, usize)>, u64)> {
                check_token(cancel_token.as_deref())?;
                let mut examined: u64 = 0;
                let mut found: Option<(usize, usize)> = None;
                if let Some(lt) = left_times[i] {
                    let sym_ok = key_right_idx.is_none() || left_syms[i].is_some();
                    if sym_ok {
                        for pdesc in 0..parts.len() {
                            let pidx = parts.len() - 1 - pdesc;
                            let part = &parts[pidx];
                            if part.rows == 0 {
                                continue;
                            }
                            // Range skip (whole-sorted partitions): all
                            // ts after the bound => no candidate here.
                            if part.whole_sorted {
                                if let Some(&first) = part.ts.as_slice().first() {
                                    let none_here = if effective_strict {
                                        first >= lt
                                    } else {
                                        first > lt
                                    };
                                    if none_here {
                                        continue;
                                    }
                                }
                            }
                            let cand_pos: Option<usize> = if key_right_idx.is_some() {
                                let Some(sym) = left_syms[i] else {
                                    continue;
                                };
                                let seq: Option<AsofSeq<'_>> = match &part.pi {
                                    Some(pi) => Some(AsofSeq::Range(pi.slice(sym))),
                                    None => part
                                        .gi
                                        .as_ref()
                                        .map(|gi| AsofSeq::Positions(gi.positions(sym))),
                                };
                                let Some(seq) = seq else { continue };
                                if seq.len() == 0 {
                                    continue;
                                }
                                // Parted range skip (Phase 7c): slice is
                                // ts-ascending; first ts past the bound
                                // means no candidate in this partition.
                                if let AsofSeq::Range(r) = &seq {
                                    if let Some(&f) = part.ts.as_slice().get(r.start) {
                                        let none_here =
                                            if effective_strict { f >= lt } else { f > lt };
                                        if none_here {
                                            continue;
                                        }
                                    }
                                }
                                examined += u64::from((seq.len() as u64).ilog2()) + 1;
                                let ub = seq.upper_bound(part.ts.as_slice(), lt, effective_strict);
                                ub.checked_sub(1).map(|k| seq.pos_at(k))
                            } else {
                                examined += u64::from((part.rows as u64).ilog2()) + 1;
                                let ub = if effective_strict {
                                    part.ts.as_slice().partition_point(|&t| t < lt)
                                } else {
                                    part.ts.as_slice().partition_point(|&t| t <= lt)
                                };
                                ub.checked_sub(1)
                            };
                            let Some(pos) = cand_pos else { continue };
                            let t = part.ts.as_slice().get(pos).copied().unwrap_or(i64::MIN);
                            if t == i64::MIN {
                                continue;
                            }
                            if let Some(tol) = tolerance_ns {
                                if lt - t > tol {
                                    found = None;
                                    break;
                                }
                            }
                            examined += 1;
                            found = Some((pidx, pos));
                            break;
                        }
                    }
                }
                Ok((found, examined))
            })
            .collect::<Result<Vec<(Option<(usize, usize)>, u64)>>>()
        {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        }
    };
    if prof {
        eprintln!(
            "[exec-profile] asof_match ms={:.3} left_rows={}",
            t_match.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3),
            left_rel.len
        );
    }
    let t_gather = prof.then(std::time::Instant::now);
    let mut assignments: Vec<Option<(usize, usize)>> = Vec::with_capacity(results.len());
    for (a, ex) in results {
        stats.asof_right_rows_examined += ex;
        assignments.push(a);
    }

    // Gather needed right columns per partition for the selected rows.
    let needed_idx: Vec<usize> = {
        let mut v: Vec<usize> = right_needed.iter().copied().collect();
        v.sort_unstable();
        v.retain(|&idx| idx < schema.len());
        v
    };
    // per partition: gathered cols aligned to schema (None = not needed)
    let mut gathered: Vec<Vec<Option<GatheredCol>>> = (0..parts.len())
        .map(|_| (0..schema.len()).map(|_| None).collect())
        .collect();
    // Phase 7f E (Q10mat): bucket positions per partition in ONE
    // pass over assignments. The old per-partition rescan was
    // O(parts × left_rows) (365 right partitions at 1B scale).
    let mut positions_per_part: Vec<Vec<usize>> = vec![Vec::new(); parts.len()];
    for (ai, a) in assignments.iter().enumerate() {
        if ai & (CHUNK_ROWS - 1) == 0 {
            if let Err(e) = stats.check_cancel() {
                return Some(Err(e));
            }
        }
        if let Some((pidx, pos)) = a {
            if let Some(bucket) = positions_per_part.get_mut(*pidx) {
                bucket.push(*pos);
            }
        }
    }
    for (pidx, part) in parts.iter().enumerate() {
        let positions = &positions_per_part[pidx];
        if positions.is_empty() {
            continue;
        }
        let pos32: Vec<u32> = positions.iter().map(|&p| p as u32).collect();
        for &col_idx in &needed_idx {
            let slice = if in_memory {
                let guard = mem_guard.as_ref()?;
                let date = dates[pidx];
                let columns = guard.get(&date)?;
                let s = columns.get(col_idx)?.as_slice();
                s
            } else {
                match disk_partitions[pidx].column(&schema[col_idx].name) {
                    Ok(s) => s,
                    Err(e) => return Some(Err(e)),
                }
            };
            gathered[pidx][col_idx] = Some(gather_probe_slice(&slice, &pos32));
            let _ = part;
        }
    }

    // Assemble output relation. Per-partition cursors replace the
    // old (pidx,pos) HashMap lookup per row (Phase 7c): the gather
    // lists above were built by scanning `assignments` in order, so
    // the k-th assignment for a partition reads gather slot k.
    let mut right_cols: Vec<RelCol> = right_out.iter().map(|c| RelCol::empty_like(c.ty)).collect();
    let mut part_cursors: Vec<usize> = vec![0; parts.len()];
    // Unneeded right columns are pure NULLs: fill them in one bulk
    // `extend_nulls` after the loop instead of per row (Phase 7d
    // item 5; the per-row loop below only maintains needed cols).
    // Phase 7f E (Q10mat): iterate the effective needed column
    // indices directly instead of a per-row HashSet membership test
    // for every right column (6+ lookups × millions of rows). The
    // bool flags drive the final bulk NULL fill for unneeded cols.
    let eff_needed: Vec<usize> = needed_idx
        .iter()
        .copied()
        .filter(|&j| j < right_cols.len())
        .collect();
    let mut needed_flags: Vec<bool> = vec![false; right_cols.len()];
    for &j in &eff_needed {
        needed_flags[j] = true;
    }
    for (ai, a) in assignments.iter().enumerate() {
        if ai & (CHUNK_ROWS - 1) == 0 {
            if let Err(e) = stats.check_cancel() {
                return Some(Err(e));
            }
        }
        match a {
            None => {
                for &j in &eff_needed {
                    right_cols[j].extend_nulls(1);
                }
            }
            Some((pidx, _pos)) => {
                let k = match part_cursors.get_mut(*pidx) {
                    Some(slot) => {
                        let k = *slot;
                        *slot += 1;
                        k
                    }
                    None => 0,
                };
                for &j in &eff_needed {
                    match gathered
                        .get(*pidx)
                        .and_then(|cols| cols.get(j))
                        .and_then(|g| g.as_ref())
                    {
                        Some(g) => push_gathered_at(&mut right_cols[j], g, k),
                        None => right_cols[j].extend_nulls(1),
                    }
                }
            }
        }
    }
    for (j, c) in right_cols.iter_mut().enumerate() {
        if !needed_flags[j] {
            c.extend_nulls(assignments.len());
        }
    }
    let mut cols: Vec<RelCol> = left_rel.cols.clone();
    cols.extend(right_cols);
    if prof {
        eprintln!(
            "[exec-profile] asof_gather ms={:.3}",
            t_gather.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3)
        );
    }
    Some(Ok(Relation {
        len: left_rel.len,
        cols,
    }))
}

/// Try the streaming join pipeline for a join `SELECT`. Returns
/// `None` when the shape is not covered (see the eligibility comment
/// above), in which case the caller uses the materialised executor.
#[allow(clippy::too_many_arguments)]
fn try_execute_join_streaming(
    engine: &crate::Engine,
    plan: &SelectPlan,
    preds: &[Expr],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Option<Result<ResultSet>> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let source = plan.source.as_ref()?;
    if source_contains_asof(source) {
        return None;
    }
    let SourcePlan::Join {
        left,
        right,
        join_type,
        on,
        using,
        output,
        ..
    } = source.as_ref()
    else {
        return None;
    };
    if *join_type == JoinType::Asof {
        return None;
    }
    if *join_type == JoinType::Cross {
        return None;
    }
    let left_out = source_output_columns(engine, left).ok()?;
    let right_out = source_output_columns(engine, right).ok()?;
    let lwidth = left_out.len();
    let rwidth = right_out.len();
    let right_keep: Vec<usize> = (0..rwidth)
        .filter(|&rp| !using.iter().any(|u| name_eq(&right_out[rp].name, u)))
        .collect();

    let (equi, residual) = classify_join(&left_out, &right_out, on.as_ref(), using).ok()?;
    if equi.is_empty() {
        return None;
    }
    // Plain-column keys only on the streaming fast path; exotic key
    // expressions keep the materialised generic path.
    let mut left_keys: Vec<usize> = Vec::with_capacity(equi.len());
    let mut right_keys: Vec<usize> = Vec::with_capacity(equi.len());
    for (le, re) in &equi {
        match (le, re) {
            (Expr::Column { idx: li, .. }, Expr::Column { idx: ri, .. }) => {
                left_keys.push(*li);
                right_keys.push(*ri);
            }
            _ => return None,
        }
    }

    let table_name_of = |src: &SourcePlan| -> Option<String> {
        match src {
            SourcePlan::Table { name, .. } => Some(name.clone()),
            _ => None,
        }
    };
    let (probe_is_left, probe_name, build_source): (bool, String, &SourcePlan) = match join_type {
        JoinType::Left => {
            let n = table_name_of(left)?;
            (true, n, right.as_ref())
        }
        JoinType::Inner => match (table_name_of(left), table_name_of(right)) {
            (Some(ln), Some(rn)) => {
                let le = estimate_table_rows(engine, &ln)?;
                let re = estimate_table_rows(engine, &rn)?;
                if re > le {
                    (false, rn, left.as_ref())
                } else {
                    (true, ln, right.as_ref())
                }
            }
            (Some(ln), None) => (true, ln, right.as_ref()),
            (None, Some(rn)) => (false, rn, left.as_ref()),
            (None, None) => return None,
        },
        JoinType::Cross | JoinType::Asof => return None,
    };

    let handle = engine.lookup_table(&probe_name).ok()?;
    let schema: Vec<ColumnDef> = handle.schema().to_vec();

    // Combined (output) and temp (`left ++ right`) position → side maps.
    let side_src = |is_left: bool, side_pos: usize| -> SideSrc {
        if probe_is_left == is_left {
            SideSrc::Probe(side_pos)
        } else {
            SideSrc::Build(side_pos)
        }
    };
    let mut combined_src: Vec<SideSrc> = Vec::with_capacity(output.len());
    for pos in 0..output.len() {
        if pos < lwidth {
            combined_src.push(side_src(true, pos));
        } else {
            match right_keep.get(pos - lwidth) {
                Some(&rp) => combined_src.push(side_src(false, rp)),
                None => return None,
            }
        }
    }
    let combined_types: Vec<SqlType> = plan.columns.iter().map(|c| c.ty).collect();
    if combined_types.len() != output.len() {
        return None;
    }
    let mut temp_src: Vec<SideSrc> = Vec::with_capacity(lwidth + rwidth);
    for i in 0..lwidth {
        temp_src.push(side_src(true, i));
    }
    for i in 0..rwidth {
        temp_src.push(side_src(false, i));
    }
    let mut temp_types: Vec<SqlType> = left_out.iter().map(|c| c.ty).collect();
    temp_types.extend(right_out.iter().map(|c| c.ty));

    let mut stream_keys: Vec<StreamKey> = Vec::with_capacity(equi.len());
    for i in 0..equi.len() {
        let (probe_leaf, build_pos) = if probe_is_left {
            (left_keys[i], right_keys[i])
        } else {
            (right_keys[i], left_keys[i])
        };
        let probe_ty = schema.get(probe_leaf).map(SqlType::from_column_def)?;
        stream_keys.push(StreamKey {
            probe_leaf,
            build_pos,
            probe_ty,
            mode: KeyMode::I64, // resolved after build materialisation
        });
    }

    let (left_preds, right_preds, _post) =
        split_join_where(preds, lwidth, *join_type, &right_keep, output.len());
    let (probe_preds, build_preds) = if probe_is_left {
        (left_preds, right_preds)
    } else {
        (right_preds, left_preds)
    };

    let mut residual_cols_set: BTreeSet<usize> = BTreeSet::new();
    for r in &residual {
        residual_cols_set.extend(expr_column_set(r));
    }
    let residual_cols: Vec<usize> = residual_cols_set.iter().copied().collect();
    let referenced: Vec<usize> = plan.referenced_columns.iter().copied().collect();

    let mut build_needed: HashSet<usize> = HashSet::new();
    for k in &stream_keys {
        build_needed.insert(k.build_pos);
    }
    let mut probe_open: BTreeSet<usize> = BTreeSet::new();
    for k in &stream_keys {
        probe_open.insert(k.probe_leaf);
    }
    for &pos in &referenced {
        match combined_src.get(pos) {
            Some(SideSrc::Build(bp)) => {
                build_needed.insert(*bp);
            }
            Some(SideSrc::Probe(lp)) => {
                probe_open.insert(*lp);
            }
            None => return None,
        }
    }
    for &t in &residual_cols {
        match temp_src.get(t) {
            Some(SideSrc::Build(bp)) => {
                build_needed.insert(*bp);
            }
            Some(SideSrc::Probe(lp)) => {
                probe_open.insert(*lp);
            }
            None => return None,
        }
    }
    for p in &probe_preds {
        probe_open.extend(expr_column_set(p));
    }
    let probe_open: Vec<usize> = probe_open.iter().copied().collect();

    // Materialise + index the build side once.
    let build_rel = match execute_source(
        engine,
        build_source,
        &build_needed,
        &build_preds,
        dict,
        now_ns,
        stats,
    ) {
        Ok(r) => r,
        Err(e) => return Some(Err(e)),
    };
    for k in &mut stream_keys {
        let col = build_rel.cols.get(k.build_pos)?;
        k.mode = stream_key_mode(k.probe_ty, col)?;
    }
    if build_rel.len > i32::MAX as usize {
        return None;
    }
    let build_table =
        match BuildTable::build(&build_rel, &stream_keys, dict_ref, stats.cancel_token()) {
            Ok(t) => t,
            Err(e) => return Some(Err(e)),
        };

    // Probe-side partition pruning from pushed probe predicates
    // (leaf-schema indexes), mirroring `materialize_table`.
    let combined_probe_pred: Option<Expr> = if probe_preds.is_empty() {
        None
    } else {
        let mut acc = probe_preds[0].clone();
        for p in &probe_preds[1..] {
            acc = Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(acc),
                right: Box::new(p.clone()),
                ty: SqlType::Bool,
            };
        }
        Some(acc)
    };
    let pruning = prune_from_where(
        combined_probe_pred.as_ref(),
        handle.designated_ts_index(),
        dict_ref,
        now_ns,
    );
    let all_dates = match handle.list_dates() {
        Ok(d) => d,
        Err(e) => return Some(Err(e)),
    };
    stats.partitions_total += all_dates.len();
    if pruning.unknown_symbol {
        return Some(finish_with_no_sources(plan, dict_ref, now_ns));
    }
    let scanned_dates: Vec<Date> = all_dates
        .iter()
        .copied()
        .filter(|date| date_in_pruning(*date, &pruning))
        .collect();
    stats.partitions_scanned += scanned_dates.len();

    // Probe partition sources (lifetimes held locally for the scan).
    let mut snapshots: Vec<Arc<crate::Partition>> = Vec::new();
    let mut snap_rows: Vec<usize> = Vec::new();
    let mem_guard;
    let mut sources: Vec<PartitionSource<'_>> = Vec::new();
    let mut total_rows: u64 = 0;
    if handle.is_in_memory() {
        mem_guard = handle.mem_guard();
        if let Some(guard) = &mem_guard {
            for date in &scanned_dates {
                if let Some(columns) = guard.get(date) {
                    let row_count = columns.first().map_or(0, super::catalog::MemColumn::len);
                    total_rows += row_count as u64;
                    sources.push(PartitionSource::Mem { columns, row_count });
                }
            }
        }
    } else {
        for snap in handle.disk_snapshots_grouped(&scanned_dates) {
            match snap {
                Ok(snap) => {
                    snap_rows.push(snap.row_count);
                    snapshots.push(snap.partition);
                }
                Err(e) => return Some(Err(e)),
            }
        }
        for (partition, &rc) in snapshots.iter().zip(snap_rows.iter()) {
            sources.push(PartitionSource::Disk {
                partition: partition.as_ref(),
                row_count: rc,
                deleted: partition.deleted_state().cloned(),
            });
        }
        total_rows = sources.iter().map(|s| s.row_count() as u64).sum();
    }
    stats.rows_scanned += total_rows;

    #[derive(Clone, Copy)]
    struct Task {
        source: usize,
        start: usize,
        end: usize,
    }
    let mut tasks: Vec<Task> = Vec::new();
    for (source_idx, source) in sources.iter().enumerate() {
        let rows = source.row_count();
        let mut start = 0;
        while start < rows {
            let end = (start + CHUNK_ROWS).min(rows);
            tasks.push(Task {
                source: source_idx,
                start,
                end,
            });
            start = end;
        }
    }

    let agg_mode = if plan.is_aggregate {
        agg_mode(plan)
    } else {
        AggMode::Generic
    };
    let is_left_join = *join_type == JoinType::Left;
    let cancel_token = stats.cancel_token.clone();
    let outputs = tasks
        .par_iter()
        .map(|task| {
            check_token(cancel_token.as_deref())?;
            stream_join_task(
                &sources[task.source],
                &schema,
                task.start..task.end,
                plan,
                agg_mode,
                &probe_open,
                &probe_preds,
                &stream_keys,
                &build_rel,
                &build_table,
                &combined_src,
                &combined_types,
                &referenced,
                &temp_src,
                &temp_types,
                &residual,
                &residual_cols,
                is_left_join,
                dict_ref,
                now_ns,
            )
        })
        .collect::<Result<Vec<TaskOutput>>>();
    let outputs = match outputs {
        Ok(o) => o,
        Err(e) => return Some(Err(e)),
    };

    // Column-opened evidence for the probe scan.
    if handle.is_in_memory() {
        for &idx in &probe_open {
            if let Some(def) = schema.get(idx) {
                if !stats.columns_opened.contains(&def.name) {
                    stats.columns_opened.push(def.name.clone());
                }
            }
        }
    } else {
        for source in &sources {
            for name in source.opened_columns() {
                if !stats.columns_opened.contains(&name) {
                    stats.columns_opened.push(name);
                }
            }
        }
    }

    Some(finalize_task_outputs(
        plan,
        outputs,
        agg_mode,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    ))
}

/// One symbol's ts-ascending right-side sequence within a partition:
/// either grouped-index positions (sorted partitions) or a
/// contiguous parted slice (clustered partitions).
enum AsofSeq<'a> {
    Positions(&'a [u32]),
    Range(std::ops::Range<usize>),
}

impl AsofSeq<'_> {
    fn len(&self) -> usize {
        match self {
            AsofSeq::Positions(p) => p.len(),
            AsofSeq::Range(r) => r.len(),
        }
    }
    fn ts_at(&self, ts: &[i64], k: usize) -> i64 {
        match self {
            AsofSeq::Positions(p) => p
                .get(k)
                .and_then(|&pos| ts.get(pos as usize).copied())
                .unwrap_or(i64::MIN),
            AsofSeq::Range(r) => ts.get(r.start + k).copied().unwrap_or(i64::MIN),
        }
    }
    fn pos_at(&self, k: usize) -> usize {
        match self {
            AsofSeq::Positions(p) => p.get(k).copied().unwrap_or(0) as usize,
            AsofSeq::Range(r) => r.start + k,
        }
    }
    /// First index whose ts does not satisfy the ASOF bound.
    fn upper_bound(&self, ts: &[i64], lt: i64, strict: bool) -> usize {
        if strict {
            self.partition_point_ts(ts, |t| t < lt)
        } else {
            self.partition_point_ts(ts, |t| t <= lt)
        }
        .0
    }
    fn partition_point_ts(&self, ts: &[i64], pred: impl Fn(i64) -> bool) -> (usize, usize) {
        // Manual binary search over the virtual sequence (the two
        // representations have different element access).
        let (mut lo, mut hi) = (0usize, self.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if pred(self.ts_at(ts, mid)) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        (lo, self.len())
    }
}

/// The per-symbol sequence for partition `pidx`, if this partition
/// carries one (parted slice preferred over grouped positions).
fn asof_seq_for<'a>(
    pis: &[Option<Arc<crate::attributes::PartedIndex>>],
    gis: &'a [Option<Arc<crate::attributes::GroupIndex>>],
    pidx: usize,
    sym: u32,
) -> Option<AsofSeq<'a>> {
    if let Some(Some(pi)) = pis.get(pidx) {
        let r = pi.slice(sym);
        // PartedIndex::slice is 0..0 for absent/out-of-range ids;
        // the range form still yields the correct empty sequence.
        return Some(AsofSeq::Range(r));
    }
    match gis.get(pidx) {
        Some(Some(gi)) => Some(AsofSeq::Positions(gi.positions(sym))),
        _ => None,
    }
}

/// Gallop cursor over the concatenated per-symbol right sequences
/// (partitions in ascending order). `cand` is the last consumed
/// row satisfying the bound for the previous left time; `k` is the
/// next unconsumed index within partition `pidx` (`pidx == len`
/// means exhausted). Used by the streaming-agg matcher when left
/// times are nondecreasing per symbol (Phase 7a B3).
/// One chunk of direct-ASOF matches: `(match, right rows examined)`
/// per left row.
type AsofMatchChunk = Vec<(Option<(usize, usize)>, u64)>;

#[derive(Clone, Copy)]
struct AsofCursor {
    pidx: usize,
    k: usize,
    cand: Option<(usize, usize)>,
    cand_ts: i64,
}

fn asof_cursor_init(
    ts_parts: &[&[i64]],
    pis: &[Option<Arc<crate::attributes::PartedIndex>>],
    gis: &[Option<Arc<crate::attributes::GroupIndex>>],
    sym: u32,
    lt: i64,
    strict: bool,
) -> (AsofCursor, u64) {
    let mut examined: u64 = 0;
    let mut cand: Option<(usize, usize)> = None;
    let mut cand_ts = i64::MIN;
    for (pidx, &ts_part) in ts_parts.iter().enumerate() {
        let Some(seq) = asof_seq_for(pis, gis, pidx, sym) else {
            continue;
        };
        if seq.len() == 0 {
            continue;
        }
        examined += u64::from((seq.len() as u64).ilog2()) + 1;
        let ub = seq.upper_bound(ts_part, lt, strict);
        if ub == 0 {
            return (
                AsofCursor {
                    pidx,
                    k: 0,
                    cand,
                    cand_ts,
                },
                examined,
            );
        }
        cand = Some((pidx, seq.pos_at(ub - 1)));
        cand_ts = seq.ts_at(ts_part, ub - 1);
        if ub < seq.len() {
            return (
                AsofCursor {
                    pidx,
                    k: ub,
                    cand,
                    cand_ts,
                },
                examined,
            );
        }
    }
    (
        AsofCursor {
            pidx: ts_parts.len(),
            k: 0,
            cand,
            cand_ts,
        },
        examined,
    )
}

fn asof_cursor_advance(
    cur: &mut AsofCursor,
    ts_parts: &[&[i64]],
    pis: &[Option<Arc<crate::attributes::PartedIndex>>],
    gis: &[Option<Arc<crate::attributes::GroupIndex>>],
    sym: u32,
    lt: i64,
    strict: bool,
) -> u64 {
    let mut examined: u64 = 0;
    while cur.pidx < ts_parts.len() {
        let Some(seq) = asof_seq_for(pis, gis, cur.pidx, sym) else {
            cur.pidx += 1;
            cur.k = 0;
            continue;
        };
        if cur.k >= seq.len() {
            cur.pidx += 1;
            cur.k = 0;
            continue;
        }
        examined += 1;
        let t = seq.ts_at(ts_parts[cur.pidx], cur.k);
        let ok = if strict { t < lt } else { t <= lt };
        if !ok {
            break;
        }
        cur.cand = Some((cur.pidx, seq.pos_at(cur.k)));
        cur.cand_ts = t;
        cur.k += 1;
    }
    examined
}

/// Match one left row against the direct-ASOF right partitions
/// (newest→oldest), mirroring `try_asof_direct`'s candidate and
/// tolerance semantics. Returns the match and right rows examined.
/// `whole_sorted[p]` marks partitions whose whole ts slice is
/// ascending, enabling the O(1) range skip (partitions entirely
/// after `lt` contribute no candidate — bit-identical results).
#[allow(clippy::too_many_arguments)]
fn asof_match_row(
    ts_parts: &[&[i64]],
    gis: &[Option<Arc<crate::attributes::GroupIndex>>],
    pis: &[Option<Arc<crate::attributes::PartedIndex>>],
    whole_sorted: &[bool],
    has_key: bool,
    strict: bool,
    tolerance_ns: Option<i64>,
    lt: Option<i64>,
    sym: Option<u32>,
) -> (Option<(usize, usize)>, u64) {
    let mut examined: u64 = 0;
    let Some(lt) = lt else {
        return (None, 0);
    };
    if has_key && sym.is_none() {
        return (None, 0);
    }
    for pdesc in 0..ts_parts.len() {
        let pidx = ts_parts.len() - 1 - pdesc;
        let ts = ts_parts[pidx];
        if ts.is_empty() {
            continue;
        }
        // Range skip: every ts in this (whole-sorted) partition is
        // after the bound, so the binary search would find nothing.
        if whole_sorted.get(pidx).copied().unwrap_or(false) {
            if let Some(&first) = ts.first() {
                let none_here = if strict { first >= lt } else { first > lt };
                if none_here {
                    continue;
                }
            }
        }
        let cand: Option<usize> = if has_key {
            let Some(sym) = sym else { continue };
            let Some(seq) = asof_seq_for(pis, gis, pidx, sym) else {
                continue;
            };
            if seq.len() == 0 {
                continue;
            }
            // Parted range skip (Phase 7c): a clustered slice is
            // ts-ascending, so if its first ts already violates the
            // bound the binary search would find nothing — the
            // mirror of the whole-sorted partition skip above.
            if let AsofSeq::Range(r) = &seq {
                if let Some(&f) = ts.get(r.start) {
                    let none_here = if strict { f >= lt } else { f > lt };
                    if none_here {
                        continue;
                    }
                }
            }
            examined += u64::from((seq.len() as u64).ilog2()) + 1;
            let ub = seq.upper_bound(ts, lt, strict);
            ub.checked_sub(1).map(|k| seq.pos_at(k))
        } else {
            examined += u64::from((ts.len() as u64).ilog2()) + 1;
            let ub = if strict {
                ts.partition_point(|&t| t < lt)
            } else {
                ts.partition_point(|&t| t <= lt)
            };
            ub.checked_sub(1)
        };
        let Some(pos) = cand else { continue };
        let t = ts.get(pos).copied().unwrap_or(i64::MIN);
        if t == i64::MIN {
            continue;
        }
        if let Some(tol) = tolerance_ns {
            if lt - t > tol {
                return (None, examined);
            }
        }
        examined += 1;
        return (Some((pidx, pos)), examined);
    }
    (None, examined)
}

/// Push one right-side storage value (or NULL for an unmatched ASOF
/// row) onto a chunk-local gathered column.
fn push_asof_right_value(g: &mut GatheredCol, slice: Option<&ColumnSlice<'_>>, pos: usize) {
    match g {
        GatheredCol::Bool(out) => match slice {
            Some(ColumnSlice::Bool(v)) => out.push(v.get(pos).copied().unwrap_or(0)),
            _ => out.push(0),
        },
        GatheredCol::BoolOpt(out) => match slice {
            Some(ColumnSlice::Bool(v)) => out.push(v.get(pos).map(|&b| b != 0)),
            _ => out.push(None),
        },
        GatheredCol::Long(out) => match slice {
            Some(ColumnSlice::Long(v)) => out.push(v.get(pos).copied().unwrap_or(LONG_NULL)),
            Some(ColumnSlice::Short(v)) => {
                out.push(v.get(pos).map(|&x| widen_short(x)).unwrap_or(LONG_NULL))
            }
            Some(ColumnSlice::Int(v)) => {
                out.push(v.get(pos).map(|&x| widen_int(x)).unwrap_or(LONG_NULL))
            }
            _ => out.push(LONG_NULL),
        },
        GatheredCol::Float(out) => match slice {
            Some(ColumnSlice::Float(v)) => out.push(v.get(pos).copied().unwrap_or(f64::NAN)),
            Some(ColumnSlice::Real(v)) => {
                out.push(v.get(pos).map(|&x| x as f64).unwrap_or(f64::NAN))
            }
            _ => out.push(f64::NAN),
        },
        GatheredCol::Symbol(out) => match slice {
            Some(ColumnSlice::Symbol(v)) => out.push(v.get(pos).copied().unwrap_or(SYMBOL_NULL)),
            _ => out.push(SYMBOL_NULL),
        },
        GatheredCol::Timestamp(out) => match slice {
            Some(ColumnSlice::Timestamp(v)) => out.push(v.get(pos).copied().unwrap_or(i64::MIN)),
            _ => out.push(i64::MIN),
        },
        GatheredCol::Text(out) => out.push(None),
        GatheredCol::Numeric(out) => {
            let v = match slice {
                Some(ColumnSlice::Numeric8 { coeff, scale }) => coeff
                    .get(pos)
                    .and_then(|&x| (x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale))),
                Some(ColumnSlice::Numeric16 { coeff, scale }) => coeff
                    .get(pos)
                    .and_then(|&x| (x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale))),
                _ => None,
            };
            out.push(v);
        }
    }
}

/// Streaming aggregate over an ASOF join: materialise only the left
/// side (already column-pruned), then per chunk match right rows
/// against the direct matcher (borrowed ts slices + grouped indexes),
/// gather only the referenced right columns for matched rows, and run
/// the synthetic aggregate plan over the combined chunk. The joined
/// relation is never built (`materialised_join_rows` stays zero).
/// Returns `None` for shapes the direct matcher does not cover
/// (residuals, non-plain keys/times, unsorted right side, non-table
/// sides) so the caller keeps the materialised executor.
#[allow(clippy::too_many_arguments, unused_assignments)]
fn try_execute_asof_streaming_agg(
    engine: &crate::Engine,
    plan: &SelectPlan,
    preds: &[Expr],
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Option<Result<ResultSet>> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    if !plan.is_aggregate
        || !plan.windows.is_empty()
        || plan.sample_by.is_some()
        || plan.latest_on.is_some()
        || plan.distinct
    {
        return None;
    }
    let source = plan.source.as_ref()?;
    let SourcePlan::Join {
        left,
        right,
        join_type,
        on,
        using,
        output,
        tolerance_ns,
        strict,
    } = source.as_ref()
    else {
        return None;
    };
    if *join_type != JoinType::Asof || !using.is_empty() {
        return None;
    }
    // Both sides must be base tables (the direct matcher's domain).
    let left_name = match left.as_ref() {
        SourcePlan::Table { name, .. } => name.clone(),
        _ => return None,
    };
    let right_name = match right.as_ref() {
        SourcePlan::Table { name, .. } => name.clone(),
        _ => return None,
    };
    let _ = &left_name;
    let left_out = source_output_columns(engine, left.as_ref()).ok()?;
    let right_out = source_output_columns(engine, right.as_ref()).ok()?;
    let lwidth = left_out.len();
    let rwidth = right_out.len();
    if output.len() != lwidth + rwidth || plan.columns.len() != lwidth + rwidth {
        return None;
    }
    let decomp = match decompose_asof(on.as_ref(), lwidth, &left_out, &right_out) {
        Ok(d) => d,
        Err(_) => return None,
    };
    if !decomp.residuals.is_empty() {
        return None;
    }
    let effective_strict = *strict || decomp.strict_op;

    // Shape checks (mirror `try_asof_direct`).
    let plain_col = |e: &Expr| match e {
        Expr::Column { idx, .. } => Some(*idx),
        _ => None,
    };
    let right_time_local = plain_col(&decomp.right_time)?.checked_sub(lwidth)?;
    if right_out.get(right_time_local).map(|c| c.ty) != Some(SqlType::Timestamp) {
        return None;
    }
    let left_time_local = plain_col(&decomp.left_time)?;
    if left_time_local >= lwidth {
        return None;
    }
    let (key_left_local, key_right_local): (Option<usize>, Option<usize>) = match decomp.keys.len()
    {
        0 => (None, None),
        1 => {
            let li = plain_col(&decomp.keys[0].0)?;
            let ri = plain_col(&decomp.keys[0].1)?.checked_sub(lwidth)?;
            if li >= lwidth
                || right_out.get(ri).map(|c| c.ty) != Some(SqlType::Symbol)
                || left_out.get(li).map(|c| c.ty) != Some(SqlType::Symbol)
            {
                return None;
            }
            (Some(li), Some(ri))
        }
        _ => return None,
    };
    let has_key = key_right_local.is_some();

    let right_handle = match engine.lookup_table(&right_name) {
        Ok(h) => h,
        Err(e) => return Some(Err(e)),
    };
    let right_schema = right_handle.schema().to_vec();
    if right_schema.get(right_time_local).map(|c| c.ty) != Some(ColumnType::Timestamp) {
        return None;
    }
    let time_col_name = right_schema[right_time_local].name.clone();
    let key_col_name: Option<String> = key_right_local.map(|idx| right_schema[idx].name.clone());

    // Combined positions the aggregate chunks must carry.
    let mut wanted: BTreeSet<usize> = plan.referenced_columns.iter().copied().collect();
    if let Some(w) = &plan.where_expr {
        wanted.extend(expr_column_set(w));
    }
    for g in &plan.group_by {
        wanted.extend(expr_column_set(g));
    }
    for a in &plan.aggregates {
        if let Some(arg) = &a.arg {
            wanted.extend(expr_column_set(arg));
        }
    }
    let mut right_wanted: Vec<usize> = wanted
        .iter()
        .copied()
        .filter(|&p| p >= lwidth && p < lwidth + rwidth)
        .map(|p| p - lwidth)
        .collect();
    right_wanted.sort_unstable();
    right_wanted.dedup();

    // Left needed set + pushed predicates (mirror `execute_asof_join`).
    let mut left_needed: HashSet<usize> = plan
        .referenced_columns
        .iter()
        .copied()
        .filter(|&p| p < lwidth)
        .collect();
    left_needed.insert(left_time_local);
    if let Some(li) = key_left_local {
        left_needed.insert(li);
    }
    let right_keep: Vec<usize> = (0..rwidth).collect();
    let (left_preds, _right_preds, _post_preds) =
        split_join_where(preds, lwidth, JoinType::Asof, &right_keep, lwidth + rwidth);

    // Right matcher partitions: whole-ts-sorted partitions (grouped
    // index) or fully-sealed parted partitions (per-symbol slices).
    let dates = match right_handle.list_dates() {
        Ok(d) => d,
        Err(e) => return Some(Err(e)),
    };
    let mut snapshots: Vec<Arc<crate::Partition>> = Vec::new();
    let mut part_rows: Vec<usize> = Vec::new();
    let mut ts_slices: Vec<&[i64]> = Vec::new();
    let mut gis: Vec<Option<Arc<crate::attributes::GroupIndex>>> = Vec::new();
    let mut pis: Vec<Option<Arc<crate::attributes::PartedIndex>>> = Vec::new();
    let mut whole_sorted: Vec<bool> = Vec::new();
    let mut right_slices: Vec<Vec<Option<ColumnSlice<'_>>>> = Vec::new();
    let mem_guard;
    if right_handle.is_in_memory() {
        if right_handle.designated_ts_index() != Some(right_time_local) {
            return None;
        }
        mem_guard = right_handle.mem_guard();
        let guard = mem_guard.as_ref()?;
        for date in &dates {
            let Some(columns) = guard.get(date) else {
                continue;
            };
            let ts: &[i64] = match columns.get(right_time_local) {
                Some(super::catalog::MemColumn::Timestamp(v)) => v,
                _ => return None,
            };
            let sorted_whole = right_handle.mem_sorted_flag(*date);
            // Parted route: sealed partition clustered by the key
            // column with an empty tail.
            let pi_route: Option<Arc<crate::attributes::PartedIndex>> =
                if !sorted_whole && key_right_local.is_some() {
                    match (
                        right_handle.cluster_col_idx(),
                        right_handle.parted_index_for(*date),
                    ) {
                        (Some(cidx), Ok(Some(pi)))
                            if Some(cidx) == key_right_local && pi.body_rows() == ts.len() =>
                        {
                            Some(pi)
                        }
                        (_, Err(e)) => return Some(Err(e)),
                        _ => None,
                    }
                } else {
                    None
                };
            if !sorted_whole && pi_route.is_none() {
                return None;
            }
            let gi = if pi_route.is_some() {
                None
            } else {
                match key_right_local {
                    Some(kidx) => match columns.get(kidx) {
                        Some(super::catalog::MemColumn::Symbol(symbols)) => {
                            right_handle.mem_group_index(*date, kidx, symbols)
                        }
                        _ => return None,
                    },
                    None => None,
                }
            };
            let mut cols: Vec<Option<ColumnSlice<'_>>> = Vec::with_capacity(right_wanted.len());
            for &local in &right_wanted {
                cols.push(columns.get(local).map(|c| c.as_slice()));
            }
            ts_slices.push(ts);
            gis.push(gi);
            pis.push(pi_route);
            whole_sorted.push(sorted_whole);
            right_slices.push(cols);
            part_rows.push(ts.len());
        }
    } else {
        mem_guard = None;
        for (date, snap) in dates
            .iter()
            .zip(right_handle.disk_snapshots_grouped(&dates))
        {
            let snap = match snap {
                Ok(s) => s,
                Err(e) => return Some(Err(e)),
            };
            let _ = date;
            // Direct position searches ignore the bitmap (§10.2):
            // decline to the materialized ASOF path when this
            // partition carries tombstones.
            if snap
                .deleted
                .as_ref()
                .is_some_and(|d| d.any_deleted_in(0..snap.row_count))
            {
                return None;
            }
            let part = snap.partition.as_ref();
            let sorted_whole = matches!(part.sorted_attr(&time_col_name), Ok(true));
            let rows = snap.row_count;
            // Parted route (Phase 7a): fully-sealed `.parted` index
            // for the key column (empty tail required).
            let pi_route: Option<Arc<crate::attributes::PartedIndex>> = if !sorted_whole {
                match key_col_name.as_ref() {
                    Some(col) => match part.parted_index(col) {
                        Ok(Some(pi)) if pi.body_rows() == rows => Some(pi),
                        Ok(_) => None,
                        Err(e) => return Some(Err(e)),
                    },
                    None => None,
                }
            } else {
                None
            };
            if !sorted_whole && pi_route.is_none() {
                return None;
            }
            let gi = if pi_route.is_some() {
                None
            } else {
                match key_col_name.as_ref() {
                    Some(col) => match part.group_index(col) {
                        Ok(g) => Some(g),
                        Err(e) => return Some(Err(e)),
                    },
                    None => None,
                }
            };
            snapshots.push(Arc::clone(&snap.partition));
            part_rows.push(rows);
            gis.push(gi);
            pis.push(pi_route);
            whole_sorted.push(sorted_whole);
        }
        // Second phase (snapshots complete, never mutated again):
        // borrowed ts/value slices into the snapshot partitions.
        for (part, &rows) in snapshots.iter().zip(part_rows.iter()) {
            match part.timestamp_column(&time_col_name) {
                Ok(v) => ts_slices.push(&v[..v.len().min(rows)]),
                Err(e) => return Some(Err(e)),
            }
            let mut cols: Vec<Option<ColumnSlice<'_>>> = Vec::with_capacity(right_wanted.len());
            for &local in &right_wanted {
                let name = &right_schema[local].name;
                match part.column(name) {
                    Ok(s) => cols.push(Some(sub_slice(s, 0..rows))),
                    Err(e) => return Some(Err(e)),
                }
            }
            right_slices.push(cols);
        }
    }
    let _ = part_rows;

    // Materialise the (pruned) left side only.
    let left_rel = match execute_source(
        engine,
        left.as_ref(),
        &left_needed,
        &left_preds,
        dict,
        now_ns,
        stats,
    ) {
        Ok(r) => r,
        Err(e) => return Some(Err(e)),
    };
    if left_rel.len == 0 {
        return Some(finish_with_no_sources(plan, dict_ref, now_ns));
    }

    // Gallop eligibility (B3): per-symbol cursors need nondecreasing
    // left times *per symbol* (Phase 7c: a clustered left side is
    // materialised symbol-grouped — ts ascending inside each group
    // but resetting between groups — which failed the old global
    // monotonicity check and silently demoted the whole 50M-row
    // match to per-row binary searches, 1.87x slower than plain),
    // date-disjoint right partitions (the right time is the
    // designated/indexing column), no NULL right timestamps, and a
    // dense cursor array bounded by dictionary size. Anything else
    // keeps the per-row binary search below.
    let gallop_ok = has_key
        && right_handle.designated_ts_index() == Some(right_time_local)
        && dict_ref.len() <= 65_536
        && !ts_slices.is_empty()
        && ts_slices
            .iter()
            .zip(pis.iter())
            .zip(whole_sorted.iter())
            .zip(gis.iter())
            .all(|(((ts, pi), sorted), gi)| {
                if ts.is_empty() {
                    return true;
                }
                let capable = if *sorted { gi.is_some() } else { pi.is_some() };
                capable
                    && if *sorted {
                        ts.first().copied() != Some(i64::MIN)
                    } else if let Some(pi) = pi {
                        pi.offsets().windows(2).all(|w| {
                            let s = w[0] as usize;
                            (w[1] as usize) <= s || ts.get(s).copied() != Some(i64::MIN)
                        })
                    } else {
                        false
                    }
            })
        && {
            // Per-symbol monotonicity of the materialised left times
            // (NULL times/symbols are skipped — they match nothing
            // and never touch a cursor; symbol ids outside the dense
            // cursor array fall back to the per-row matcher anyway).
            /// `Some((keyed, distinct))` when times are per-symbol
            /// nondecreasing. The density gate mirrors the direct
            // path: gallop cursors only win when left rows per
            // symbol are plentiful (>=16/symbol); sparse left sides
            // keep the per-row binary search, which then examines
            // fewer right rows.
            fn per_sym_stats(
                times: &[i64],
                syms: &[u32],
                null_time: i64,
                dict_len: usize,
            ) -> Option<(usize, usize)> {
                if times.len() != syms.len() {
                    return None;
                }
                let mut last: Vec<Option<i64>> = vec![None; dict_len];
                let (mut keyed, mut distinct) = (0usize, 0usize);
                for (&t, &s) in times.iter().zip(syms.iter()) {
                    if t == null_time || s == SYMBOL_NULL {
                        continue;
                    }
                    let Some(slot) = last.get_mut(s as usize) else {
                        continue;
                    };
                    if slot.is_none() {
                        distinct += 1;
                    }
                    keyed += 1;
                    match slot {
                        Some(prev) if t < *prev => return None,
                        slot => *slot = Some(t),
                    }
                }
                Some((keyed, distinct))
            }
            fn gallop_dense(stats: Option<(usize, usize)>) -> bool {
                stats.is_some_and(|(keyed, distinct)| {
                    distinct > 0 && keyed >= distinct.saturating_mul(16)
                })
            }
            let sym_col = key_left_local.and_then(|li| left_rel.cols.get(li));
            match (left_rel.cols.get(left_time_local), sym_col) {
                (Some(RelCol::Timestamp(t)), Some(RelCol::Symbol(s))) => {
                    gallop_dense(per_sym_stats(t, s, i64::MIN, dict_ref.len()))
                }
                (Some(RelCol::Long(t)), Some(RelCol::Symbol(s))) => {
                    gallop_dense(per_sym_stats(t, s, LONG_NULL, dict_ref.len()))
                }
                (Some(RelCol::Timestamp(v)), _) => v.windows(2).all(|w| w[0] <= w[1]),
                (Some(RelCol::Long(v)), _) => v.windows(2).all(|w| w[0] <= w[1]),
                _ => false,
            }
        };

    let mode = agg_mode(plan);
    let tolerance = *tolerance_ns;
    let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
    let mut start = 0;
    while start < left_rel.len {
        let end = (start + CHUNK_ROWS).min(left_rel.len);
        ranges.push(start..end);
        start = end;
    }
    let cancel_token = stats.cancel_token.clone();
    let chunk_out = ranges
        .par_iter()
        .map(|range| -> Result<(TaskOutput, u64)> {
            check_token(cancel_token.as_deref())?;
            let left_chunk = relation_chunk(&left_rel, range.clone(), dict_ref, now_ns);
            let chunk_len = left_chunk.len;
            // Left times (typed fast path, generic fallback).
            let times: Vec<Option<i64>> = match left_chunk
                .slices
                .get(left_time_local)
                .and_then(|s| s.as_ref())
            {
                Some(ChunkCol::Storage(ColumnSlice::Timestamp(v))) => v
                    .iter()
                    .map(|&x| if x == i64::MIN { None } else { Some(x) })
                    .collect(),
                Some(ChunkCol::Storage(ColumnSlice::Long(v))) => v
                    .iter()
                    .map(|&x| if x == LONG_NULL { None } else { Some(x) })
                    .collect(),
                _ => {
                    let vec = eval_expr(&decomp.left_time, &left_chunk)?;
                    (0..chunk_len)
                        .map(|i| value_to_ts(&vec.get_value(i, dict_ref)))
                        .collect()
                }
            };
            // Left symbols (typed fast path, generic fallback).
            let syms: Vec<Option<u32>> = match key_left_local {
                None => Vec::new(),
                Some(li) => match left_chunk.slices.get(li).and_then(|s| s.as_ref()) {
                    Some(ChunkCol::Storage(ColumnSlice::Symbol(v))) => v
                        .iter()
                        .map(|&x| if x == SYMBOL_NULL { None } else { Some(x) })
                        .collect(),
                    _ => {
                        let le = &decomp.keys[0].0;
                        let vec = eval_expr(le, &left_chunk)?;
                        (0..chunk_len)
                            .map(|i| match vec.get_value(i, dict_ref) {
                                Value::Text(t) => dict_ref.resolve(t.as_str()),
                                _ => None,
                            })
                            .collect()
                    }
                },
            };
            // Match every left row in this chunk.
            let mut assignments: Vec<Option<(usize, usize)>> = Vec::with_capacity(chunk_len);
            let mut examined: u64 = 0;
            // Per-symbol gallop cursors (B3), indexed by dictionary
            // id; allocated only when eligible (see `gallop_ok`).
            let mut cursors: Vec<Option<AsofCursor>> = if gallop_ok {
                vec![None; dict_ref.len()]
            } else {
                Vec::new()
            };
            for i in 0..chunk_len {
                let sym = if has_key {
                    syms.get(i).copied().flatten()
                } else {
                    None
                };
                let lt_opt = times.get(i).copied().flatten();
                let (m, ex) = if gallop_ok {
                    match (lt_opt, sym) {
                        (Some(lt), Some(sym_id)) if (sym_id as usize) < cursors.len() => {
                            let slot = &mut cursors[sym_id as usize];
                            let (cand, cand_ts, ex) = match slot {
                                None => {
                                    let (cur, ex) = asof_cursor_init(
                                        &ts_slices,
                                        &pis,
                                        &gis,
                                        sym_id,
                                        lt,
                                        effective_strict,
                                    );
                                    let r = (cur.cand, cur.cand_ts, ex);
                                    *slot = Some(cur);
                                    r
                                }
                                Some(cur) => {
                                    let ex = asof_cursor_advance(
                                        cur,
                                        &ts_slices,
                                        &pis,
                                        &gis,
                                        sym_id,
                                        lt,
                                        effective_strict,
                                    );
                                    (cur.cand, cur.cand_ts, ex)
                                }
                            };
                            let m = match cand {
                                Some(c) if tolerance.is_none_or(|tol| lt - cand_ts <= tol) => {
                                    Some(c)
                                }
                                _ => None,
                            };
                            (m, ex)
                        }
                        (Some(_lt), sym_any) => {
                            // Symbol id outside the dense cursor
                            // array: per-row matcher. (No key at all
                            // also lands here and yields None there.)
                            asof_match_row(
                                &ts_slices,
                                &gis,
                                &pis,
                                &whole_sorted,
                                has_key,
                                effective_strict,
                                tolerance,
                                lt_opt,
                                sym_any,
                            )
                        }
                        _ => (None, 0),
                    }
                } else {
                    asof_match_row(
                        &ts_slices,
                        &gis,
                        &pis,
                        &whole_sorted,
                        has_key,
                        effective_strict,
                        tolerance,
                        lt_opt,
                        sym,
                    )
                };
                examined += ex;
                assignments.push(m);
            }
            // Gather referenced right columns for matched rows.
            let mut gathered_right: Vec<GatheredCol> = Vec::with_capacity(right_wanted.len());
            for (wi, &local) in right_wanted.iter().enumerate() {
                let ty = right_out[local].ty;
                let mut g = GatheredCol::null_for(ty, 0);
                for a in &assignments {
                    match a {
                        None => push_asof_right_value(&mut g, None, 0),
                        Some((pidx, pos)) => {
                            let sl = right_slices
                                .get(*pidx)
                                .and_then(|cols| cols.get(wi))
                                .and_then(|s| s.as_ref());
                            push_asof_right_value(&mut g, sl, *pos);
                        }
                    }
                }
                gathered_right.push(g);
            }
            // Combined chunk: left slices moved, right slices gathered.
            let mut slices: Vec<Option<ChunkCol<'_>>> =
                (0..lwidth + rwidth).map(|_| None).collect();
            for (i, c) in left_chunk.slices.into_iter().enumerate() {
                if i < lwidth {
                    slices[i] = c;
                }
            }
            for (wi, &local) in right_wanted.iter().enumerate() {
                if let Some(g) = gathered_right.get(wi) {
                    slices[lwidth + local] = Some(g.chunk_col());
                }
            }
            let chunk = ChunkView {
                slices,
                len: chunk_len,
                deleted: None,
                base_row: 0,
                dict: dict_ref,
                now_ns,
            };
            let out = match mode {
                AggMode::Typed => TaskOutput::Typed(run_agg_chunk_typed(plan, &chunk)?),
                AggMode::Generic => TaskOutput::Agg(run_agg_chunk(plan, &chunk)?),
            };
            Ok((out, examined))
        })
        .collect::<Result<Vec<(TaskOutput, u64)>>>();
    let pairs = match chunk_out {
        Ok(v) => v,
        Err(e) => return Some(Err(e)),
    };
    let mut outputs: Vec<TaskOutput> = Vec::with_capacity(pairs.len());
    for (out, ex) in pairs {
        stats.asof_right_rows_examined += ex;
        outputs.push(out);
    }
    // Column-opened evidence for the right side (disk snapshots).
    for part in &snapshots {
        for name in part.opened_columns() {
            if !stats.columns_opened.contains(&name) {
                stats.columns_opened.push(name);
            }
        }
    }
    Some(finalize_task_outputs(
        plan,
        outputs,
        mode,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    ))
}

/// Execute a `SELECT` whose `FROM` is a join / derived table / CTE:
/// materialise the source relation (with column pruning, pushed
/// predicates and partition pruning in the leaves), then run the same
/// chunk tasks / finalization as the single-table path over it. The
/// full `WHERE` is re-evaluated per chunk (pushed conjuncts are safe
/// to reapply under the pushdown rules).
fn execute_select_complex(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let source = plan
        .source
        .as_ref()
        .ok_or_else(|| internal_err("complex select without a source"))?;
    let needed: std::collections::HashSet<usize> =
        plan.referenced_columns.iter().copied().collect();
    let mut preds: Vec<Expr> = Vec::new();
    if let Some(w) = &plan.where_expr {
        let mut conjuncts: Vec<&Expr> = Vec::new();
        collect_conjuncts(w, &mut conjuncts);
        preds = conjuncts.into_iter().cloned().collect();
    }
    // Streaming ASOF aggregate pipeline for covered shapes (never
    // materialises the joined relation).
    if let Some(result) = try_execute_asof_streaming_agg(engine, plan, &preds, dict, now_ns, stats)
    {
        return result;
    }
    // Streaming join pipeline for covered shapes (bounded memory);
    // everything else falls through to the materialised executor.
    if let Some(result) = try_execute_join_streaming(engine, plan, &preds, dict, now_ns, stats) {
        return result;
    }
    let rel = execute_source(engine, source, &needed, &preds, dict, now_ns, stats)?;

    if let Some(rs) = try_plain_relation_result(plan, &rel, dict_ref, now_ns, stats.cancel_token())?
    {
        return Ok(rs);
    }
    let mode = if plan.is_aggregate {
        agg_mode(plan)
    } else {
        AggMode::Generic
    };
    let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
    let mut start = 0;
    while start < rel.len {
        let end = (start + CHUNK_ROWS).min(rel.len);
        ranges.push(start..end);
        start = end;
    }
    let prof = exec_profile_enabled();
    let t_chunks = prof.then(std::time::Instant::now);
    let cancel_token = stats.cancel_token.clone();
    let outputs: Vec<TaskOutput> = ranges
        .par_iter()
        .map(|range| -> Result<TaskOutput> {
            check_token(cancel_token.as_deref())?;
            let chunk = relation_chunk(&rel, range.clone(), dict_ref, now_ns);
            if plan.is_aggregate {
                Ok(match mode {
                    AggMode::Typed => TaskOutput::Typed(run_agg_chunk_typed(plan, &chunk)?),
                    AggMode::Generic => TaskOutput::Agg(run_agg_chunk(plan, &chunk)?),
                })
            } else {
                Ok(TaskOutput::Rows(run_row_chunk(plan, &chunk)?))
            }
        })
        .collect::<Result<Vec<TaskOutput>>>()?;
    if prof {
        eprintln!(
            "[exec-profile] complex_chunks ms={:.3} rows={}",
            t_chunks.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3),
            rel.len
        );
    }
    finalize_task_outputs(plan, outputs, mode, dict_ref, now_ns, stats.cancel_token())
}

/// Execute `left UNION [ALL] right` with whole-result
/// `ORDER BY`/`LIMIT` (planned over the unified output columns).
fn execute_union(
    engine: &crate::Engine,
    union: &UnionPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let left_rs = execute_query(engine, &union.left, dict, now_ns, stats)?;
    let right_rs = execute_query(engine, &union.right, dict, now_ns, stats)?;
    // UNION ALL without ORDER BY: concat column-wise instead of
    // materialising every cell as a `Value` row and rebuilding the
    // columns (three clones per text/symbol cell on the generic
    // path). Only when operand column kinds already match (or are
    // the symbol/text pair `append_result_columns` reconciles);
    // anything needing numeric unification stays on the generic path.
    if union.all && union.order_by.is_empty() {
        let compatible = left_rs.columns.len() == right_rs.columns.len()
            && left_rs
                .columns
                .iter()
                .zip(right_rs.columns.iter())
                .all(|(l, r)| {
                    matches!(
                        (l, r),
                        (ResultColumn::Bool(_), ResultColumn::Bool(_))
                            | (ResultColumn::Long(_), ResultColumn::Long(_))
                            | (ResultColumn::Float(_), ResultColumn::Float(_))
                            | (ResultColumn::Timestamp(_), ResultColumn::Timestamp(_))
                            | (ResultColumn::Text(_), ResultColumn::Text(_))
                            | (ResultColumn::Symbol { .. }, ResultColumn::Symbol { .. })
                            | (ResultColumn::Symbol { .. }, ResultColumn::Text(_))
                            | (ResultColumn::Text(_), ResultColumn::Symbol { .. })
                    )
                });
        if compatible {
            stats.check_cancel()?;
            let names = union.left.output_names();
            let mut cols: Vec<ResultColumn> = Vec::new();
            append_result_columns(&mut cols, left_rs.columns)?;
            stats.check_cancel()?;
            append_result_columns(&mut cols, right_rs.columns)?;
            if cols.is_empty() {
                cols = union
                    .output_types
                    .iter()
                    .map(|t| ResultColumn::empty_for_type(*t))
                    .collect();
            }
            if union.offset > 0 || union.limit.is_some() {
                slice_result_columns(&mut cols, union.offset, union.limit);
            }
            return Ok(ResultSet {
                column_names: names,
                columns: cols,
                column_types: union.output_types.clone(),
            });
        }
    }
    let mut rows = left_rs.rows();
    rows.extend(right_rs.rows());

    if !union.all {
        let mut seen: HashSet<Vec<KeyVal>> = HashSet::new();
        let mut deduped: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
        for (ri, row) in rows.into_iter().enumerate() {
            if ri & (CHUNK_ROWS - 1) == 0 {
                stats.check_cancel()?;
            }
            let key: Vec<KeyVal> = row.iter().map(KeyVal::of).collect();
            if seen.insert(key) {
                deduped.push(row);
            }
        }
        rows = deduped;
    }

    let names = union.left.output_names();
    let types = union.output_types.clone();

    // ORDER BY keys over the unified output (evaluated per chunk over
    // a relation built from the operand rows).
    let keys_per_row: Vec<Vec<Value>> = if union.order_by.is_empty() {
        vec![Vec::new(); rows.len()]
    } else {
        let rel = relation_from_rows(&rows, &types);
        let mut all: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
        let mut start = 0;
        while start < rel.len {
            stats.check_cancel()?;
            let end = (start + CHUNK_ROWS).min(rel.len);
            let chunk = relation_chunk(&rel, start..end, dict_ref, now_ns);
            let mut vecs: Vec<Vector<'_>> = Vec::with_capacity(union.order_by.len());
            for item in &union.order_by {
                vecs.push(eval_expr(&item.expr, &chunk)?);
            }
            for i in 0..chunk.len {
                all.push(vecs.iter().map(|v| v.get_value(i, dict_ref)).collect());
            }
            start = end;
        }
        all
    };

    let mut entries: Vec<Entry> = rows
        .into_iter()
        .zip(keys_per_row)
        .map(|(values, keys)| Entry { values, keys })
        .collect();
    sort_entries(
        &mut entries,
        &union.order_by,
        dict_ref,
        stats.cancel_token(),
    )?;
    let entries = apply_offset_limit(entries, union.offset, union.limit);
    let out_rows: Vec<Vec<Value>> = entries.into_iter().map(|e| e.values).collect();
    ResultSet::from_rows(names, &types, out_rows)
}

// ---------------------------------------------------------------------------
// COPY TO STDOUT streaming scan (bounded memory)
// ---------------------------------------------------------------------------

/// Bounded-memory, partition-by-partition scanner for the simple
/// single-table SELECT shape used by `COPY ... TO STDOUT`.
///
/// The constructor acquires one consistent snapshot of every scanned
/// partition (published watermark + tombstone bitmap) under a single
/// publish-read hold, exactly like the normal SELECT path. The returned
/// `Arc<Partition>`s are immutable generations: they pin the *view*
/// without holding a publish lock, so a slow COPY consumer never blocks
/// INSERT/DELETE/SEAL/ALTER. `next_chunk` runs the same projection and
/// filter kernels as `run_select` over one bounded row range and returns
/// an owned `ResultSet` for just that range.
pub struct CopyOutScanner {
    plan: SelectPlan,
    dict: Arc<SymSnapshot>,
    now_ns: i64,
    token: Option<Arc<CancelToken>>,
    chunk_rows: usize,
    /// Disk snapshots, all acquired up front (one consistent view).
    snapshots: Vec<super::catalog::DiskSnapshot>,
    part_idx: usize,
    row_start: usize,
}

impl CopyOutScanner {
    /// Only the simple single-table, projection + WHERE shape can be
    /// streamed. Everything that needs the whole relation (ORDER BY,
    /// GROUP BY, DISTINCT, LIMIT/OFFSET, aggregates, joins, windows,
    /// SAMPLE BY, LATEST ON) goes through the existing materialised
    /// SELECT path instead.
    pub fn supports(plan: &SelectPlan) -> bool {
        plan.source.is_none()
            && plan.table.is_some()
            && !plan.is_aggregate
            && plan.group_by.is_empty()
            && plan.having.is_none()
            && plan.aggregates.is_empty()
            && !plan.distinct
            && plan.order_by.is_empty()
            && plan.limit.is_none()
            && plan.offset == 0
            && plan.windows.is_empty()
            && plan.sample_by.is_none()
            && plan.latest_on.is_none()
    }

    pub fn new(
        engine: Arc<crate::Engine>,
        plan: SelectPlan,
        dict: Arc<SymSnapshot>,
        now_ns: i64,
        token: Option<Arc<CancelToken>>,
        chunk_rows: usize,
    ) -> Result<Self> {
        if !Self::supports(&plan) {
            return Err(Error::Unsupported(
                "COPY TO STDOUT cannot stream this query".to_string(),
            ));
        }
        let handle = engine.lookup_table(plan.table.as_deref().unwrap_or(""))?;
        let all_dates = handle.list_dates()?;
        let pruning = prune_partitions(&plan, handle.designated_ts_index(), dict.as_ref(), now_ns);
        let scanned_dates: Vec<Date> = if pruning.unknown_symbol {
            Vec::new()
        } else {
            all_dates
                .iter()
                .copied()
                .filter(|date| date_in_pruning(*date, &pruning))
                .collect()
        };
        // An in-memory table has no snapshot that could be held across
        // network waits, and materialising it is consistent.
        if handle.is_in_memory() {
            return Err(Error::Unsupported(
                "COPY TO STDOUT cannot stream an in-memory table".to_string(),
            ));
        }
        let mut snapshots = Vec::with_capacity(scanned_dates.len());
        for snap in handle.disk_snapshots_grouped(&scanned_dates) {
            let snap = snap?;
            // Map the columns now: ALTER, SEAL or DROP may remove a
            // partition's files before the scan reaches it.
            for &idx in &plan.referenced_columns {
                if let Some(column) = plan.schema.get(idx) {
                    snap.partition.column(&column.name)?;
                }
            }
            snapshots.push(snap);
        }
        Ok(Self {
            plan,
            dict,
            now_ns,
            token,
            chunk_rows: chunk_rows.max(1),
            snapshots,
            part_idx: 0,
            row_start: 0,
        })
    }

    /// Next bounded result chunk, or `None` when the scan is complete.
    /// Statement timeout / CancelRequest is checked between chunks.
    pub fn next_chunk(&mut self) -> Result<Option<ResultSet>> {
        check_token(self.token.as_deref())?;
        loop {
            if self.part_idx >= self.snapshots.len() {
                return Ok(None);
            }
            let (next_row, rs) = {
                let mut stats = ExecStats {
                    cancel_token: self.token.clone(),
                    ..ExecStats::default()
                };
                stats.check_cancel()?;
                let snap = &self.snapshots[self.part_idx];
                let rc = snap.row_count;
                if self.row_start >= rc {
                    self.part_idx += 1;
                    self.row_start = 0;
                    continue;
                }
                let end = (self.row_start + self.chunk_rows).min(rc);
                let source = PartitionSource::Disk {
                    partition: snap.partition.as_ref(),
                    row_count: rc,
                    deleted: snap.deleted.clone(),
                };
                let sources = [source];
                let sels = [SourceSelection::Range(self.row_start..end)];
                let rs = run_select(
                    &self.plan,
                    &sources,
                    Some(&sels),
                    &self.dict,
                    self.now_ns,
                    &mut stats,
                )?;
                (end, rs)
            };
            self.row_start = next_row;
            if rs.row_count() == 0 {
                // WHERE filtered every row of this range; try the next.
                continue;
            }
            return Ok(Some(rs));
        }
    }
}

// ---------------------------------------------------------------------------
// SELECT streaming scan (bounded memory, both protocols)
// ---------------------------------------------------------------------------

/// Bounded-memory, partition-by-partition scanner for the simple
/// single-table SELECT shape (projection + WHERE + LIMIT/OFFSET) used by
/// the pgwire SELECT path.
///
/// This is the same consistent-snapshot design as [`CopyOutScanner`]:
/// the constructor acquires one snapshot of every scanned partition
/// under a single publish-read hold and maps every referenced column
/// up front, so a concurrent SEAL/ALTER/DROP cannot invalidate the scan
/// and a slow consumer never holds a publish lock. `next_chunk` runs
/// the ordinary projection/filter kernels over one bounded row range
/// and applies the statement's global OFFSET/LIMIT across chunks,
/// returning an owned `ResultSet` for just that range.
/// Bounded portion of one partition's index-pruned selection. Ranges
/// come from ts/parted pruning; positions come from a grouped-symbol
/// gather. Each becomes exactly one `run_select` task.
#[derive(Clone)]
enum StreamUnit {
    Range(std::ops::Range<usize>),
    Positions(Vec<u32>),
}

/// Consecutive scan units handed to one `run_select` call. Keeping
/// more than one in flight gives rayon the same parallel task pool the
/// materialised path uses, while the emitted `ResultSet` stays bounded
/// by `BATCH_UNITS * chunk_rows` rows.
const STREAM_SCAN_BATCH_UNITS: usize = 16;

pub struct SelectStreamScanner {
    /// Effective plan: a WHERE fully enforced by the index selections
    /// is stripped (exactly as in the materialised executor), and
    /// LIMIT/OFFSET are applied globally by this scanner, not per unit.
    plan: SelectPlan,
    dict: Arc<SymSnapshot>,
    now_ns: i64,
    token: Option<Arc<CancelToken>>,
    snapshots: Vec<super::catalog::DiskSnapshot>,
    /// Ordered `(source, unit)` scan units in row order (partition
    /// order, then selection order) — the order `run_select` finalises.
    units: Vec<(usize, StreamUnit)>,
    unit_idx: usize,
    /// Max rows emitted per `next_chunk` call (the bounded chunk).
    chunk_rows: usize,
    offset: usize,
    limit: Option<usize>,
    rows_skipped: usize,
    rows_taken: usize,
    /// Remainder of the most recent parallel batch, emitted a bounded
    /// chunk at a time; `pending_row` indexes into it without draining.
    pending: Option<ResultSet>,
    pending_row: usize,
    done: bool,
}

impl SelectStreamScanner {
    /// The simple projection + WHERE (+ optional LIMIT/OFFSET) shape
    /// over a single on-disk table can be streamed. Everything that
    /// needs the whole relation (ORDER BY, GROUP BY, DISTINCT,
    /// aggregates, joins, windows, SAMPLE BY, LATEST ON) must
    /// materialise and goes through the existing SELECT path.
    pub fn supports(plan: &SelectPlan) -> bool {
        plan.source.is_none()
            && plan.table.is_some()
            && !plan.is_aggregate
            && plan.group_by.is_empty()
            && plan.having.is_none()
            && plan.aggregates.is_empty()
            && !plan.distinct
            && plan.order_by.is_empty()
            && plan.windows.is_empty()
            && plan.sample_by.is_none()
            && plan.latest_on.is_none()
    }

    pub fn new(
        engine: Arc<crate::Engine>,
        plan: SelectPlan,
        dict: Arc<SymSnapshot>,
        now_ns: i64,
        token: Option<Arc<CancelToken>>,
        chunk_rows: usize,
    ) -> Result<Self> {
        if !Self::supports(&plan) {
            return Err(Error::Unsupported(
                "SELECT cannot stream this query shape".to_string(),
            ));
        }
        if plan.limit == Some(0) {
            // Still build the snapshots below so a zero-limit query
            // observes the same table-existence/DDL errors as the
            // materialised path; the scan itself emits no chunks.
        }
        let handle = engine.lookup_table(plan.table.as_deref().unwrap_or(""))?;
        let all_dates = handle.list_dates()?;
        let pruning = prune_partitions(&plan, handle.designated_ts_index(), dict.as_ref(), now_ns);
        let scanned_dates: Vec<Date> = if pruning.unknown_symbol {
            Vec::new()
        } else {
            all_dates
                .iter()
                .copied()
                .filter(|date| date_in_pruning(*date, &pruning))
                .collect()
        };
        if handle.is_in_memory() {
            return Err(Error::Unsupported(
                "SELECT cannot stream an in-memory table".to_string(),
            ));
        }
        let mut snapshots = Vec::with_capacity(scanned_dates.len());
        for snap in handle.disk_snapshots_grouped(&scanned_dates) {
            let snap = snap?;
            // Map the columns now: ALTER, SEAL or DROP may remove a
            // partition's files before the scan reaches it.
            for &idx in &plan.referenced_columns {
                if let Some(column) = plan.schema.get(idx) {
                    snap.partition.column(&column.name)?;
                }
            }
            snapshots.push(snap);
        }

        // Build the very same index-pruned selections the materialised
        // executor uses. Previously the scanner walked full row ranges
        // one 4096-row chunk at a time, so a grouped-symbol or ts-ranged
        // filter scanned every row and ran a single rayon task per call:
        // measurably slower than the materialised path. Now the pruned
        // positions/ranges become bounded units that `next_chunk`
        // executes in parallel batches.
        let sources: Vec<PartitionSource<'_>> = snapshots
            .iter()
            .map(|snap| PartitionSource::Disk {
                partition: snap.partition.as_ref(),
                row_count: snap.row_count,
                deleted: snap.deleted.clone(),
            })
            .collect();
        let conjuncts = where_conjuncts(&plan);
        let (mut sels, mut sel_masks): (Vec<SourceSelection>, Vec<Vec<bool>>) = sources
            .iter()
            .zip(scanned_dates.iter())
            .map(|(source, date)| {
                attr_selection(
                    &handle,
                    *date,
                    &plan.schema,
                    source,
                    handle.designated_ts_index(),
                    &pruning,
                    &conjuncts,
                    dict.as_ref(),
                    now_ns,
                    engine.use_attributes(),
                )
            })
            .unzip();
        // Tombstones inside a selection widen it to the full partition
        // range and clear the enforced mask, exactly as in execute_select.
        for ((sel, mask), source) in sels
            .iter_mut()
            .zip(sel_masks.iter_mut())
            .zip(sources.iter())
        {
            if selection_intersects_deleted(source, sel) {
                *sel = SourceSelection::Range(0..source.row_count());
                for m in mask.iter_mut() {
                    *m = false;
                }
            }
        }
        let mut plan = plan;
        if all_conjuncts_enforced(&plan, &conjuncts, &sel_masks, false) {
            plan.where_expr = None;
        }
        let offset = plan.offset;
        let limit = plan.limit;
        plan.offset = 0;
        plan.limit = None;

        let unit_rows = chunk_rows.max(1);
        let mut units = Vec::new();
        for (source_idx, sel) in sels.iter().enumerate() {
            match sel {
                SourceSelection::Range(range) => {
                    let mut start = range.start;
                    while start < range.end {
                        let end = (start + unit_rows).min(range.end);
                        units.push((source_idx, StreamUnit::Range(start..end)));
                        start = end;
                    }
                }
                SourceSelection::Ranges(ranges) => {
                    for range in ranges {
                        let mut start = range.start;
                        while start < range.end {
                            let end = (start + unit_rows).min(range.end);
                            units.push((source_idx, StreamUnit::Range(start..end)));
                            start = end;
                        }
                    }
                }
                SourceSelection::Positions(positions) => {
                    for chunk in positions.chunks(unit_rows) {
                        units.push((source_idx, StreamUnit::Positions(chunk.to_vec())));
                    }
                }
            }
        }
        Ok(Self {
            plan,
            dict,
            now_ns,
            token,
            snapshots,
            units,
            unit_idx: 0,
            chunk_rows: unit_rows,
            offset,
            limit,
            rows_skipped: 0,
            rows_taken: 0,
            pending: None,
            pending_row: 0,
            done: false,
        })
    }

    /// Next bounded result chunk, or `None` when the scan is complete.
    /// Statement timeout / CancelRequest is checked between chunks.
    pub fn next_chunk(&mut self) -> Result<Option<ResultSet>> {
        check_token(self.token.as_deref())?;
        if self.limit == Some(0) {
            self.done = true;
            self.pending = None;
            return Ok(None);
        }
        loop {
            // Emit the current parallel batch in bounded pieces before
            // starting the next one (index copy, no front-drain).
            if let Some(pending) = self.pending.as_ref() {
                if self.pending_row < pending.row_count() {
                    let out = clone_result_slice(pending, self.pending_row, self.chunk_rows);
                    self.pending_row += out.row_count();
                    return Ok(Some(out));
                }
            }
            self.pending = None;
            self.pending_row = 0;
            if self.done || self.unit_idx >= self.units.len() {
                self.done = true;
                return Ok(None);
            }
            // One run_select call runs all units of this batch in
            // parallel and finalises them in source/unit order, so the
            // streamed row order is identical to the materialised one.
            let batch = STREAM_SCAN_BATCH_UNITS.min(self.units.len() - self.unit_idx);
            let sources: Vec<PartitionSource<'_>> = self
                .snapshots
                .iter()
                .map(|snap| PartitionSource::Disk {
                    partition: snap.partition.as_ref(),
                    row_count: snap.row_count,
                    deleted: snap.deleted.clone(),
                })
                .collect();
            let mut ranges: Vec<Vec<std::ops::Range<usize>>> =
                (0..sources.len()).map(|_| Vec::new()).collect();
            let mut positions: Vec<Vec<u32>> = (0..sources.len()).map(|_| Vec::new()).collect();
            for (source_idx, unit) in &self.units[self.unit_idx..self.unit_idx + batch] {
                match unit {
                    StreamUnit::Range(r) => ranges[*source_idx].push(r.clone()),
                    StreamUnit::Positions(p) => positions[*source_idx].extend_from_slice(p),
                }
            }
            let sels: Vec<SourceSelection> = (0..sources.len())
                .map(|i| {
                    if !positions[i].is_empty() {
                        SourceSelection::Positions(std::mem::take(&mut positions[i]))
                    } else if !ranges[i].is_empty() {
                        SourceSelection::Ranges(std::mem::take(&mut ranges[i]))
                    } else {
                        SourceSelection::Range(0..0)
                    }
                })
                .collect();
            let mut stats = ExecStats {
                cancel_token: self.token.clone(),
                ..ExecStats::default()
            };
            stats.check_cancel()?;
            let mut rs = run_select(
                &self.plan,
                &sources,
                Some(&sels),
                &self.dict,
                self.now_ns,
                &mut stats,
            )?;
            self.unit_idx += batch;

            // Global OFFSET/LIMIT across batches. The streamed shape has
            // no ORDER BY, so row order is partition order then selection
            // order — identical to the materialised executor's finalisation.
            let available = rs.row_count();
            let skip = self.offset.saturating_sub(self.rows_skipped).min(available);
            self.rows_skipped += skip;
            let kept = available - skip;
            let take = match self.limit {
                Some(l) => l.saturating_sub(self.rows_taken).min(kept),
                None => kept,
            };
            slice_result_columns(&mut rs.columns, skip, Some(take));
            self.rows_taken += take;
            if self.limit.is_some_and(|l| self.rows_taken >= l) {
                self.done = true;
            }
            if take == 0 {
                // WHERE filtered everything, or OFFSET is still eating
                // rows: try the next batch.
                continue;
            }
            self.pending = Some(rs);
            self.pending_row = 0;
            // Loop back to emit this batch in bounded chunks.
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    /// Plan a simple SELECT exactly as the pg SELECT streaming path does.
    fn stream_select_plan(
        engine: &Arc<crate::Engine>,
        sql: &str,
    ) -> (SelectPlan, Arc<SymSnapshot>, i64) {
        let (stmt, extras) = engine.parse_one(sql).expect("parse");
        let cursor = Arc::new(std::sync::Mutex::new(crate::sql::ts_syntax::TsCursor::new(
            extras,
        )));
        let plan = crate::sql::plan::plan_statement(engine, &stmt, cursor.clone()).expect("plan");
        crate::sql::ts_syntax::lock_cursor(&cursor)
            .finish()
            .expect("cursor finish");
        match plan {
            crate::sql::plan::LogicalPlan::Select(qp) => match qp.as_ref() {
                crate::sql::plan::QueryPlan::Select(sel) => (
                    sel.as_ref().clone(),
                    engine.symbol_snapshot(),
                    crate::sql::value::now_ns(),
                ),
                other => panic!("not a single select: {other:?}"),
            },
            other => panic!("not a select: {other:?}"),
        }
    }

    fn seed_stream_table(engine: &Arc<crate::Engine>) {
        engine
            .execute(
                "CREATE TABLE ss (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
            )
            .expect("create");
        for day in 11..=12 {
            let vals = (0..12usize)
                .map(|i| {
                    format!(
                        "('2026-12-{day:02} 10:{:02}:00', 'S{}', {}.0, {})",
                        i / 5,
                        i % 3,
                        i % 3,
                        i
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            engine
                .execute(&format!("INSERT INTO ss VALUES {vals}"))
                .expect("seed");
        }
        // A tombstone so WHERE-over-deleted rows is exercised too.
        engine
            .execute("DELETE FROM ss WHERE qty = 4")
            .expect("delete");
    }

    /// Chunked streaming with global OFFSET/LIMIT yields exactly the
    /// rows of the fully materialised executor, for every chunk size.
    #[test]
    fn select_stream_matches_materialized_with_offset_limit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(crate::Engine::open(dir.path()).expect("open disk engine"));
        seed_stream_table(&engine);

        for sql in [
            "SELECT ts, sym, px, qty FROM ss",
            "SELECT ts, px FROM ss WHERE px >= 1.5",
            "SELECT qty FROM ss WHERE sym = 'S1' LIMIT 5",
            "SELECT qty FROM ss OFFSET 7",
            "SELECT px, qty FROM ss WHERE qty >= 2 LIMIT 6 OFFSET 3",
            "SELECT qty FROM ss LIMIT 0",
            "SELECT qty FROM ss OFFSET 1000",
        ] {
            let expected = match engine.execute(sql).expect("materialized") {
                crate::QueryResult::Rows(rs) => rs.rows(),
                other => panic!("{other:?}"),
            };
            let (sel, dict, now) = stream_select_plan(&engine, sql);
            for chunk_rows in [1usize, 3, 7, 1000] {
                let mut scanner = SelectStreamScanner::new(
                    engine.clone(),
                    sel.clone(),
                    dict.clone(),
                    now,
                    None,
                    chunk_rows,
                )
                .expect("scanner");
                let mut actual = Vec::new();
                let mut chunks = 0usize;
                while let Some(rs) = scanner.next_chunk().expect("chunk") {
                    assert!(rs.row_count() <= chunk_rows, "bounded chunk");
                    actual.extend(rs.rows());
                    chunks += 1;
                }
                assert_eq!(
                    actual, expected,
                    "{sql} / chunk_rows={chunk_rows} ({chunks} chunks)"
                );
            }
        }
    }

    #[test]
    fn select_stream_rejects_full_result_shapes_and_honours_cancel() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(crate::Engine::open(dir.path()).expect("open disk engine"));
        seed_stream_table(&engine);
        for sql in [
            "SELECT px FROM ss ORDER BY px",
            "SELECT sym, SUM(px) FROM ss GROUP BY sym",
            "SELECT DISTINCT sym FROM ss",
            "SELECT COUNT(*) FROM ss",
        ] {
            let (sel, _, _) = stream_select_plan(&engine, sql);
            assert!(!SelectStreamScanner::supports(&sel), "{sql}");
        }
        let (sel, dict, now) = stream_select_plan(&engine, "SELECT qty FROM ss");
        assert!(SelectStreamScanner::supports(&sel));
        let token = Arc::new(crate::CancelToken::new());
        token.cancel();
        let mut scanner = SelectStreamScanner::new(engine.clone(), sel, dict, now, Some(token), 1)
            .expect("scanner");
        assert!(scanner.next_chunk().is_err(), "cancelled SELECT must stop");
    }

    /// A statement's columns are mapped at scanner construction, so a
    /// concurrent SEAL/ALTER/DROP (including on partitions not yet
    /// reached) cannot break the in-flight scan.
    #[test]
    fn select_stream_survives_concurrent_ddl() {
        for ddl in [
            "ALTER TABLE ss DROP COLUMN px",
            "ALTER TABLE ss ALTER COLUMN qty TYPE DOUBLE",
            "SEAL TABLE ss",
            "DROP TABLE ss",
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let engine = Arc::new(crate::Engine::open(dir.path()).expect("open disk engine"));
            seed_stream_table(&engine);
            let (sel, dict, now) =
                stream_select_plan(&engine, "SELECT ts, sym, qty FROM ss WHERE qty >= 0");
            let mut scanner =
                SelectStreamScanner::new(engine.clone(), sel, dict, now, None, 1).expect("scanner");
            let mut rows = scanner
                .next_chunk()
                .expect("first")
                .expect("row")
                .row_count();
            // Vacuum tombstones first: ALTER/DROP refuse them until the
            // partition is sealed. SEAL is itself one of the DDLs under
            // test and remains safe as a no-op here.
            engine.execute("SEAL TABLE ss").expect("seal before ddl");
            engine.execute(ddl).expect(ddl);
            loop {
                match scanner.next_chunk() {
                    Ok(Some(rs)) => rows += rs.row_count(),
                    Ok(None) => break,
                    Err(e) => panic!("after {ddl}: {e}"),
                }
            }
            // 2 days x 12 rows, minus the two tombstoned qty=4 rows.
            assert_eq!(rows, 22, "after {ddl}");
        }
    }

    /// Design §5.1 on the single SQL/COPY ingest point: writing a
    /// type's minimum (or anything out of range) errors `22003`
    /// (`Error::Overflow`), never a silent NULL; an explicit NULL
    /// still writes the sentinel.
    #[test]
    fn push_typed_rejects_minimum_and_out_of_range() {
        fn def(ty: ColumnType) -> ColumnDef {
            ColumnDef::new("c", ty).expect("col def")
        }
        // Short via Long / Float / Text inputs.
        for bad in [
            RawScalar::Long(i16::MIN as i64),
            RawScalar::Long(32768),
            RawScalar::Float(-32768.0),
            RawScalar::Text("-32768"),
        ] {
            let mut col = empty_column(ColumnType::Short);
            let err = push_typed(&mut col, &def(ColumnType::Short), &bad)
                .expect_err("short minimum/range must error");
            assert!(
                matches!(err, Error::Overflow(ref m) if m.contains("smallint out of range")),
                "short {bad:?} -> {err:?}"
            );
            assert_eq!(column_len(&col), 0, "rejected value must not be pushed");
        }
        // Int via Long input.
        for bad in [
            RawScalar::Long(i32::MIN as i64),
            RawScalar::Long(2147483648),
        ] {
            let mut col = empty_column(ColumnType::Int);
            assert!(
                matches!(
                    push_typed(&mut col, &def(ColumnType::Int), &bad),
                    Err(Error::Overflow(_))
                ),
                "int {bad:?} must overflow"
            );
        }
        // Long: only the sentinel itself is rejected, via Long,
        // Float (-2^63 rounds to i64::MIN) and Text inputs.
        for bad in [
            RawScalar::Long(i64::MIN),
            RawScalar::Float(-9223372036854775808.0),
            RawScalar::Text("-9223372036854775808"),
        ] {
            let mut col = empty_column(ColumnType::Long);
            assert!(
                matches!(
                    push_typed(&mut col, &def(ColumnType::Long), &bad),
                    Err(Error::Overflow(_))
                ),
                "long {bad:?} must overflow"
            );
        }
        // Happy paths + NULL sentinel writes.
        let mut col = empty_column(ColumnType::Short);
        push_typed(&mut col, &def(ColumnType::Short), &RawScalar::Long(32767)).expect("max");
        push_typed(&mut col, &def(ColumnType::Short), &RawScalar::Null).expect("null");
        assert!(
            matches!(col, ColumnData::Short(ref v) if v == &[32767, SHORT_NULL]),
            "{col:?}"
        );
        let mut col = empty_column(ColumnType::Int);
        push_typed(&mut col, &def(ColumnType::Int), &RawScalar::Long(-5)).expect("in range");
        push_typed(&mut col, &def(ColumnType::Int), &RawScalar::Null).expect("null");
        assert!(
            matches!(col, ColumnData::Int(ref v) if v == &[-5, INT_NULL]),
            "{col:?}"
        );
        let mut col = empty_column(ColumnType::Long);
        push_typed(&mut col, &def(ColumnType::Long), &RawScalar::Null).expect("null");
        assert!(
            matches!(col, ColumnData::Long(ref v) if v == &[LONG_NULL]),
            "{col:?}"
        );
        let mut col = empty_column(ColumnType::Real);
        push_typed(&mut col, &def(ColumnType::Real), &RawScalar::Float(1.5)).expect("real");
        push_typed(&mut col, &def(ColumnType::Real), &RawScalar::Long(3)).expect("real int");
        push_typed(&mut col, &def(ColumnType::Real), &RawScalar::Null).expect("null");
        match col {
            ColumnData::Real(v) => {
                assert_eq!(v[0], 1.5);
                assert_eq!(v[1], 3.0);
                assert!(v[2].is_nan(), "real null is NaN sentinel");
            }
            other => panic!("expected Real column, got {other:?}"),
        }
    }

    fn repl_test_engine(root: &std::path::Path) -> Arc<crate::Engine> {
        let rcfg = crate::repl::ReplConfig {
            node_id: "ddl-cancel-test".to_string(),
            initial_role: Some(crate::repl::state::Role::Leader),
            ..Default::default()
        };
        let state =
            crate::repl::state::ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        let _ = state.set_role(crate::repl::state::Role::Leader);
        let opts = crate::EngineOptions {
            replication: Some(state),
            ..crate::EngineOptions::default()
        };
        Arc::new(crate::Engine::open_with_options(root, opts).expect("open engine"))
    }

    /// Finding 7 (review2): replicated DDL checks the cancel token
    /// once (in `execute_plan`) and then blocks on
    /// `repl_write_lock` with no token, so a statement cancelled
    /// while queued on the lock still logs and applies once the
    /// lock frees. A cancelled queued CREATE must apply nothing;
    /// a cancelled queued DROP must drop nothing.
    #[test]
    fn ddl_cancelled_while_queued_on_write_lock_applies_nothing() {
        let stamp = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "esuyo-ddl-cancel-test-{}-{stamp}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).expect("root");
        let engine = repl_test_engine(&root);
        // Warm up (initialises replication/WAL) and seed a victim.
        engine
            .execute("CREATE TABLE victim (ts TIMESTAMP, px DOUBLE)")
            .expect("warmup create");

        // CREATE queued behind a held write lock.
        let guard = engine.repl_write_lock().lock();
        let token = Arc::new(CancelToken::new());
        let worker = {
            let engine = engine.clone();
            let token = token.clone();
            std::thread::spawn(move || {
                engine.execute_with_cancel("CREATE TABLE queued (ts TIMESTAMP, px DOUBLE)", token)
            })
        };
        std::thread::sleep(Duration::from_millis(300));
        token.cancel();
        std::thread::sleep(Duration::from_millis(100));
        drop(guard);
        let res = worker.join().expect("worker");
        assert!(
            matches!(res, Err(Error::Cancelled(_))),
            "queued CREATE cancelled while waiting must err Cancelled, got {res:?}"
        );
        assert!(
            !engine.table_exists("queued"),
            "cancelled queued CREATE applied"
        );

        // DROP queued behind a held write lock.
        let guard = engine.repl_write_lock().lock();
        let token = Arc::new(CancelToken::new());
        let worker = {
            let engine = engine.clone();
            let token = token.clone();
            std::thread::spawn(move || engine.execute_with_cancel("DROP TABLE victim", token))
        };
        std::thread::sleep(Duration::from_millis(300));
        token.cancel();
        std::thread::sleep(Duration::from_millis(100));
        drop(guard);
        let res = worker.join().expect("worker");
        assert!(
            matches!(res, Err(Error::Cancelled(_))),
            "queued DROP cancelled while waiting must err Cancelled, got {res:?}"
        );
        assert!(
            engine.table_exists("victim"),
            "cancelled queued DROP applied"
        );

        drop(engine);
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Regression (insert-throughput): acquiring the repl write
    /// lock under contention must still succeed once the holder
    /// releases — past the bounded spin budget the acquisition
    /// falls back to sleep-polling, and the token is honoured in
    /// both phases. The holder here keeps the lock far longer
    /// than the spin budget, so both phases run; an
    /// already-cancelled waiter must error without acquiring.
    #[test]
    fn repl_write_lock_acquire_succeeds_after_contended_release() {
        let stamp = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap_or(0);
        let root = std::env::temp_dir().join(format!(
            "esuyo-repl-lock-acquire-test-{}-{stamp}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).expect("root");
        let engine = repl_test_engine(&root);
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, px DOUBLE)")
            .expect("warmup create");

        // Already-cancelled waiter errors while the lock is held.
        let guard = engine.repl_write_lock().lock();
        let token = Arc::new(CancelToken::new());
        token.cancel();
        let res = lock_repl_write_cancellable(&engine, Some(token.as_ref()));
        assert!(
            matches!(res, Err(Error::Cancelled(_))),
            "cancelled waiter must err Cancelled, got {res:?}"
        );
        drop(res);
        drop(guard);

        // Uncancelled waiter acquires once the holder releases
        // (30 ms hold >> the 2 ms spin budget, so the sleep-poll
        // phase is exercised too).
        let guard = engine.repl_write_lock().lock();
        let worker = {
            let engine = engine.clone();
            std::thread::spawn(move || lock_repl_write_cancellable(&engine, None).map(|_| ()))
        };
        std::thread::sleep(Duration::from_millis(30));
        drop(guard);
        let acquired = worker.join().expect("worker");
        assert!(
            acquired.is_ok(),
            "queued waiter must acquire after release, got {acquired:?}"
        );

        drop(engine);
        let _ = std::fs::remove_dir_all(&root);
    }

    // -----------------------------------------------------------------
    // DELETE tombstone reader integration (§10.2, tasks 3-4): hand-built
    // `.deleted` pointers (no executor yet) must hide exactly the
    // tombstoned physical rows from every read path, while leaving
    // tombstone-free partitions untouched.
    // -----------------------------------------------------------------

    fn tomb_text(engine: &crate::Engine, sql: &str) -> Vec<Vec<Option<String>>> {
        match engine.execute(sql) {
            Ok(crate::QueryResult::Rows(rs)) => rs.to_text_rows(),
            Ok(other) => panic!("expected rows for {sql:?}, got {other:?}"),
            Err(e) => panic!("statement failed: {sql}\nerror: {e}"),
        }
    }

    fn tomb_ok(engine: &crate::Engine, sql: &str) {
        match engine.execute(sql) {
            Ok(_) => {}
            Err(e) => panic!("statement failed: {sql}\nerror: {e}"),
        }
    }

    /// Write a bitmap + live pointer tombstoning `deleted` physical
    /// rows of `<root>/<date>/<table>` (gen/layout derived from the
    /// partition on disk, exactly like a committed DELETE would).
    fn tomb_write(
        root: &std::path::Path,
        date: &str,
        table: &str,
        txid: u64,
        snapshot_end: usize,
        deleted: &[usize],
    ) {
        use crate::partition::{
            current_layout_desc, live_generation_name, write_deleted_bitmap, DeletedBitmap,
            DeletedPointer,
        };
        let part_root = root.join(date).join(table);
        let mut bm = DeletedBitmap::new(snapshot_end);
        for &row in deleted {
            bm.set(row);
        }
        write_deleted_bitmap(&part_root, txid, bm.as_bytes()).expect("write bitmap");
        let ptr = DeletedPointer::from_bitmap(
            txid,
            live_generation_name(&part_root),
            current_layout_desc(&part_root).expect("layout"),
            &bm,
        );
        ptr.write_atomic(&part_root).expect("write pointer");
    }

    /// Storage-order scan of a unique numeric column (`px`/`bid`/`n`):
    /// position `i` in the result is physical row `i`.
    fn tomb_scan_nums(engine: &crate::Engine, sql: &str) -> Vec<i64> {
        tomb_text(engine, sql)
            .iter()
            .map(|r| {
                r[0].as_deref()
                    .expect("non-null scan value")
                    .parse::<f64>()
                    .expect("numeric scan value") as i64
            })
            .collect()
    }

    fn tomb_indices(scan: &[i64], wanted: &[i64]) -> Vec<usize> {
        scan.iter()
            .enumerate()
            .filter(|(_, v)| wanted.contains(v))
            .map(|(i, _)| i)
            .collect()
    }

    fn tomb_some(s: &str) -> Option<String> {
        Some(s.to_string())
    }

    #[test]
    fn tombstoned_rows_never_leak_plain_grouped_window() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let scan: Vec<i64>;
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(
                &engine,
                "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
            );
            // px encodes insertion order; sym alternates AAA/BBB.
            let mut values = String::new();
            for i in 0..10i64 {
                let sym = if i % 2 == 0 { "AAA" } else { "BBB" };
                values.push_str(&format!(
                    "('2026-12-11 10:00:{:02}', '{sym}', {:.1}, {}),",
                    i,
                    (i + 1) * 10,
                    i + 1
                ));
            }
            values.pop();
            tomb_ok(&engine, &format!("INSERT INTO trades VALUES {values}"));
            scan = tomb_scan_nums(&engine, "SELECT px FROM trades");
        }
        // Physical rows holding px=20 (BBB, qty 2) and px=50 (AAA, qty 5).
        let deleted = tomb_indices(&scan, &[20, 50]);
        assert_eq!(deleted.len(), 2);
        tomb_write(&root, "2026.12.11", "trades", 801, 10, &deleted);

        let engine = crate::Engine::open(&root).expect("reopen with tombstones");
        // Plain scan + filtering + top-k never leak tombstoned rows.
        let pxs: Vec<i64> = tomb_text(&engine, "SELECT px FROM trades ORDER BY px")
            .iter()
            .map(|r| r[0].as_deref().unwrap().parse::<f64>().unwrap() as i64)
            .collect();
        assert_eq!(pxs, vec![10, 30, 40, 60, 70, 80, 90, 100]);
        let top: Vec<i64> = tomb_text(&engine, "SELECT px FROM trades ORDER BY px DESC LIMIT 2")
            .iter()
            .map(|r| r[0].as_deref().unwrap().parse::<f64>().unwrap() as i64)
            .collect();
        assert_eq!(top, vec![100, 90]);
        // Unfiltered aggregates (typed kernel) see only live rows.
        assert_eq!(
            tomb_text(
                &engine,
                "SELECT count(*), sum(px), min(px), max(px) FROM trades"
            ),
            vec![vec![
                tomb_some("8"),
                tomb_some("480"),
                tomb_some("10"),
                tomb_some("100")
            ]]
        );
        // Grouped aggregate: AAA qty 1+3+7+9=20, BBB qty 4+6+8+10=28.
        assert_eq!(
            tomb_text(
                &engine,
                "SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym"
            ),
            vec![
                vec![tomb_some("AAA"), tomb_some("4"), tomb_some("20")],
                vec![tomb_some("BBB"), tomb_some("4"), tomb_some("28")],
            ]
        );
        // Equality-filtered scan (attribute selection path).
        assert_eq!(
            tomb_text(
                &engine,
                "SELECT px FROM trades WHERE sym = 'AAA' ORDER BY px"
            ),
            vec![
                vec![tomb_some("10")],
                vec![tomb_some("30")],
                vec![tomb_some("70")],
                vec![tomb_some("90")],
            ]
        );
        // LATEST ON (backward scan on this unclustered table) also
        // skips tombstoned rows: latest live per symbol is px=90/100.
        assert_eq!(
            tomb_text(
                &engine,
                "SELECT sym, px FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym"
            ),
            vec![
                vec![tomb_some("AAA"), tomb_some("90")],
                vec![tomb_some("BBB"), tomb_some("100")],
            ]
        );
        // Window lag walks live rows only.
        assert_eq!(
            tomb_text(
                &engine,
                "SELECT sym, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l \
                 FROM trades ORDER BY sym, ts"
            ),
            vec![
                vec![tomb_some("AAA"), tomb_some("10"), None],
                vec![tomb_some("AAA"), tomb_some("30"), tomb_some("10")],
                vec![tomb_some("AAA"), tomb_some("70"), tomb_some("30")],
                vec![tomb_some("AAA"), tomb_some("90"), tomb_some("70")],
                vec![tomb_some("BBB"), tomb_some("40"), None],
                vec![tomb_some("BBB"), tomb_some("60"), tomb_some("40")],
                vec![tomb_some("BBB"), tomb_some("80"), tomb_some("60")],
                vec![tomb_some("BBB"), tomb_some("100"), tomb_some("80")],
            ]
        );
    }

    #[test]
    fn tombstoned_clustered_sealed_latest_on_and_sample_by() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let scan: Vec<i64>;
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(
                &engine,
                "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) \
                 CLUSTER BY (sym)",
            );
            tomb_ok(
                &engine,
                "INSERT INTO trades VALUES \
                 ('2026-12-11 00:00:10', 'AAA', 10.0, 1), \
                 ('2026-12-11 00:00:20', 'AAA', 20.0, 2), \
                 ('2026-12-11 00:00:30', 'AAA', 30.0, 3), \
                 ('2026-12-11 00:00:10', 'BBB', 40.0, 4), \
                 ('2026-12-11 00:00:20', 'BBB', 50.0, 5), \
                 ('2026-12-11 00:00:30', 'BBB', 60.0, 6)",
            );
            tomb_ok(&engine, "SEAL TABLE trades FOR DATE '2026-12-11'");
            // Physical order after sealing is cluster storage order.
            scan = tomb_scan_nums(&engine, "SELECT px FROM trades");
        }
        // Tombstone each symbol's latest row (px=30 AAA, px=60 BBB).
        let deleted = tomb_indices(&scan, &[30, 60]);
        assert_eq!(deleted.len(), 2);
        tomb_write(&root, "2026.12.11", "trades", 802, 6, &deleted);

        let engine = crate::Engine::open(&root).expect("reopen with tombstones");
        // LATEST ON must fall back to the newest live row per symbol.
        assert_eq!(
            tomb_text(
                &engine,
                "SELECT sym, px FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym"
            ),
            vec![
                vec![tomb_some("AAA"), tomb_some("20")],
                vec![tomb_some("BBB"), tomb_some("50")],
            ]
        );
        // Parted SAMPLE BY over the sealed slices sees live rows only.
        assert_eq!(
            tomb_text(
                &engine,
                "SELECT ts, sym, COUNT(*), SUM(px) FROM trades SAMPLE BY 1h ORDER BY ts, sym"
            ),
            vec![
                vec![
                    tomb_some("2026-12-11 00:00:00.000000"),
                    tomb_some("AAA"),
                    tomb_some("2"),
                    tomb_some("30"),
                ],
                vec![
                    tomb_some("2026-12-11 00:00:00.000000"),
                    tomb_some("BBB"),
                    tomb_some("2"),
                    tomb_some("90"),
                ],
            ]
        );
        assert_eq!(
            tomb_text(&engine, "SELECT count(*) FROM trades"),
            vec![vec![tomb_some("4")]]
        );
    }

    #[test]
    fn tombstoned_quotes_asof_and_inner_join() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let scan: Vec<i64>;
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(
                &engine,
                "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
            );
            tomb_ok(
                &engine,
                "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE)",
            );
            tomb_ok(
                &engine,
                "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:10', 'AAA', 10.0), \
                 ('2026-12-11 10:00:20', 'AAA', 20.0), \
                 ('2026-12-11 10:00:30', 'AAA', 30.0)",
            );
            tomb_ok(
                &engine,
                "INSERT INTO quotes VALUES \
                 ('2026-12-11 10:00:10', 'AAA', 10.0), \
                 ('2026-12-11 10:00:20', 'AAA', 20.0), \
                 ('2026-12-11 10:00:30', 'AAA', 30.0)",
            );
            scan = tomb_scan_nums(&engine, "SELECT bid FROM quotes");
        }
        // Tombstone the newest quote (bid=30 at ts+30s).
        let deleted = tomb_indices(&scan, &[30]);
        assert_eq!(deleted.len(), 1);
        tomb_write(&root, "2026.12.11", "quotes", 803, 3, &deleted);

        let engine = crate::Engine::open(&root).expect("reopen with tombstones");
        // ASOF (direct matcher): the +30s trade falls back to bid=20.
        assert_eq!(
            tomb_text(
                &engine,
                "SELECT t.sym, q.bid FROM trades t ASOF JOIN quotes q \
                 ON (t.sym = q.sym) ORDER BY t.ts, t.sym"
            ),
            vec![
                vec![tomb_some("AAA"), tomb_some("10")],
                vec![tomb_some("AAA"), tomb_some("20")],
                vec![tomb_some("AAA"), tomb_some("20")],
            ]
        );
        // ASOF aggregate (streaming matcher): bids 10+20+20=50, not 60.
        assert_eq!(
            tomb_text(
                &engine,
                "SELECT count(*), count(q.bid), sum(q.bid) FROM trades t \
                 ASOF JOIN quotes q ON (t.sym = q.sym)"
            ),
            vec![vec![tomb_some("3"), tomb_some("3"), tomb_some("50")]]
        );
        // Inner join leaf: the tombstoned quote never probes.
        assert_eq!(
            tomb_text(
                &engine,
                "SELECT t.px, q.bid FROM trades t JOIN quotes q \
                 ON t.ts = q.ts AND t.sym = q.sym ORDER BY t.px"
            ),
            vec![
                vec![tomb_some("10"), tomb_some("10")],
                vec![tomb_some("20"), tomb_some("20")],
            ]
        );
    }

    #[test]
    fn tombstone_count_property_random_bitmaps() {
        const N: usize = 257;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let scan: Vec<i64>;
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
            let mut values = String::new();
            for i in 0..N {
                values.push_str(&format!(
                    "('2026-12-11 10:{:02}:{:02}', {:.1}),",
                    (i / 60) % 60,
                    i % 60,
                    i + 1
                ));
            }
            values.pop();
            tomb_ok(&engine, &format!("INSERT INTO t VALUES {values}"));
            scan = tomb_scan_nums(&engine, "SELECT px FROM t");
        }
        assert_eq!(scan.len(), N);
        // 12 seeded bitmaps; seed 0 is the empty-bitmap iteration
        // (pointer present, zero bits set).
        let mut state: u64 = 0x5EED_1234;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for seed in 0..12u64 {
            let mut logical_deleted: Vec<i64> = Vec::new();
            if seed > 0 {
                for id in 1..=(N as i64) {
                    if next() % 3 == 0 {
                        logical_deleted.push(id);
                    }
                }
            }
            let indices = tomb_indices(&scan, &logical_deleted);
            tomb_write(&root, "2026.12.11", "t", 900 + seed, N, &indices);
            let engine = crate::Engine::open(&root).expect("reopen");
            let expected_count = N - logical_deleted.len();
            let expected_sum: i64 = (1..=(N as i64))
                .filter(|id| !logical_deleted.contains(id))
                .sum();
            assert_eq!(
                tomb_text(&engine, "SELECT count(*), sum(px) FROM t"),
                vec![vec![
                    tomb_some(&expected_count.to_string()),
                    tomb_some(&expected_sum.to_string()),
                ]],
                "seed {seed} ({} deleted)",
                logical_deleted.len()
            );
            drop(engine);
        }
    }

    #[test]
    fn whole_mode_tombstone_hides_entire_partition() {
        use crate::partition::{current_layout_desc, live_generation_name, DeletedPointer};
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 10.0), ('2026-12-11 10:00:01', 20.0), \
                 ('2026-12-11 10:00:02', 30.0), ('2026-12-11 10:00:03', 40.0), \
                 ('2026-12-11 10:00:04', 50.0)",
            );
        }
        let part_root = root.join("2026.12.11").join("t");
        let ptr = DeletedPointer::for_whole_partition(
            804,
            live_generation_name(&part_root),
            current_layout_desc(&part_root).expect("layout"),
            5,
        );
        ptr.write_atomic(&part_root).expect("write pointer");

        let engine = crate::Engine::open(&root).expect("reopen whole-mode");
        assert_eq!(
            tomb_text(&engine, "SELECT count(*) FROM t"),
            vec![vec![tomb_some("0")]]
        );
        assert!(tomb_text(&engine, "SELECT px FROM t").is_empty());
    }

    // -----------------------------------------------------------------
    // Standalone DELETE executor (design §§5-6, task 5): every test
    // deletes, runs the operation under test, restarts the engine,
    // and proves deleted rows stay deleted while the rest survive.
    // -----------------------------------------------------------------

    /// Serializes the pause-hook tests so a pause armed by one can
    /// never be consumed by another test's DELETE.
    static DELETE_PAUSE_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn del_tag(engine: &crate::Engine, sql: &str) -> u64 {
        match engine.execute(sql) {
            Ok(crate::QueryResult::Command { tag, rows_affected }) => {
                assert_eq!(tag, "DELETE", "statement {sql:?}");
                rows_affected
            }
            other => panic!("expected DELETE command for {sql:?}, got {other:?}"),
        }
    }

    fn del_pointer(
        root: &std::path::Path,
        date: &str,
        table: &str,
    ) -> Option<crate::partition::DeletedPointer> {
        let part_root = root.join(date).join(table);
        crate::partition::DeletedPointer::read_from(&part_root).expect("read .deleted pointer")
    }

    fn del_part_files(root: &std::path::Path, date: &str, table: &str) -> Vec<String> {
        let dir = root.join(date).join(table);
        std::fs::read_dir(&dir)
            .expect("partition dir")
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect()
    }

    fn del_wait_pause_reached() {
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !super::delete_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "DELETE pause point never reached"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn delete_basic_predicate_counts_and_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let scan: Vec<i64>;
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(
                &engine,
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
            );
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', 10.0, 1), ('2026-12-11 10:00:01', 'A', 20.0, 2), \
                 ('2026-12-11 10:00:02', 'B', 30.0, 3), ('2026-12-11 10:00:03', 'B', 40.0, 4), \
                 ('2026-12-11 10:00:04', 'B', 50.0, 5), ('2026-12-11 10:00:05', 'B', 60.0, 6)",
            );
            assert_eq!(
                del_tag(&engine, "DELETE FROM t WHERE px >= 30.0 AND px < 50.0"),
                2,
                "tag counts only newly deleted rows"
            );
            scan = tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts");
            assert_eq!(scan, vec![10, 20, 50, 60]);
            assert_eq!(
                tomb_scan_nums(&engine, "SELECT count(*) FROM t"),
                vec![4],
                "count(*) is live, not physical"
            );
            // Re-running deletes nothing new (idempotent retry, §2.2).
            assert_eq!(
                del_tag(&engine, "DELETE FROM t WHERE px >= 30.0 AND px < 50.0"),
                0
            );
        }
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
            scan,
            "deleted rows stay deleted across restart"
        );
    }

    #[test]
    fn delete_whole_table_then_append_and_redelete() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0), \
                 ('2026-12-11 10:00:01', 2.0), ('2026-12-12 10:00:00', 3.0)",
            );
            assert_eq!(del_tag(&engine, "DELETE FROM t"), 3);
            assert!(tomb_text(&engine, "SELECT px FROM t").is_empty());
            for date in ["2026.12.11", "2026.12.12"] {
                let ptr = del_pointer(&root, date, "t").expect("whole-mode pointer");
                assert_eq!(ptr.bitmap_len, 0, "whole mode writes no bitmap ({date})");
                assert_eq!(ptr.deleted_count, ptr.snapshot_end);
            }
            // Rows appended after the statement sit above the
            // tombstone ceiling and are live (§5.5).
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-11 11:00:00', 999.0)",
            );
            assert_eq!(
                tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
                vec![999]
            );
            assert_eq!(del_tag(&engine, "DELETE FROM t"), 1, "re-run catches it");
            assert!(tomb_text(&engine, "SELECT px FROM t").is_empty());
        }
        let engine = crate::Engine::open(&root).expect("reopen");
        assert!(tomb_text(&engine, "SELECT px FROM t").is_empty());
    }

    #[test]
    fn delete_ts_range_whole_proof_and_disqualifiers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-11 08:00:00', 1.0), \
                 ('2026-12-11 09:00:00', 2.0), ('2026-12-11 10:00:00', 3.0), \
                 ('2026-12-12 08:00:00', 4.0), ('2026-12-12 09:00:00', 5.0)",
            );
            // Full-day ts coverage proves day 11 whole; day 12 pruned.
            assert_eq!(
                del_tag(
                    &engine,
                    "DELETE FROM t WHERE ts >= '2026-12-11 00:00:00' \
                     AND ts < '2026-12-12 00:00:00'"
                ),
                3
            );
            let day11 = del_pointer(&root, "2026.12.11", "t").expect("day11 pointer");
            assert_eq!(day11.bitmap_len, 0, "day 11 deleted in whole mode");
            assert!(
                del_pointer(&root, "2026.12.12", "t").is_none(),
                "day 12 untouched"
            );
            // A non-ts conjunct disqualifies the proof: scan path.
            assert_eq!(
                del_tag(
                    &engine,
                    "DELETE FROM t WHERE ts >= '2026-12-12 00:00:00' \
                     AND ts < '2026-12-13 00:00:00' AND px > 4.0"
                ),
                1
            );
            let day12 = del_pointer(&root, "2026.12.12", "t").expect("day12 pointer");
            assert!(day12.bitmap_len > 0, "disqualified proof scans (bitmap)");
            // A half-day range does not cover the partition: scans too.
            tomb_ok(&engine, "INSERT INTO t VALUES ('2026-12-12 13:00:00', 6.0)");
            assert_eq!(
                del_tag(
                    &engine,
                    "DELETE FROM t WHERE ts >= '2026-12-12 12:00:00' \
                     AND ts < '2026-12-13 00:00:00'"
                ),
                1
            );
            assert_eq!(
                tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
                vec![4]
            );
        }
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
            vec![4]
        );
    }

    #[test]
    fn delete_successive_or_merge_and_counts() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
            let mut values = String::new();
            for i in 0..10 {
                if i > 0 {
                    values.push_str(", ");
                }
                values.push_str(&format!("('2026-12-11 10:00:{i:02}', {i}.0)"));
            }
            tomb_ok(&engine, &format!("INSERT INTO t VALUES {values}"));
            assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px < 5.0"), 5);
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-11 11:00:00', 1.0), \
                 ('2026-12-11 11:00:01', 2.0)",
            );
            // Only the two post-snapshot rows are newly deleted.
            assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px < 5.0"), 2);
            assert_eq!(
                tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
                vec![5, 6, 7, 8, 9]
            );
            let ptr = del_pointer(&root, "2026.12.11", "t").expect("pointer");
            assert_eq!(ptr.snapshot_end, 12);
            assert_eq!(ptr.deleted_count, 7, "successor OR-merges both deletes");
        }
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
            vec![5, 6, 7, 8, 9]
        );
    }

    #[test]
    fn delete_zero_writes_no_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(
                &engine,
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
            );
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1.0), \
                 ('2026-12-11 10:00:01', 'A', 2.0), ('2026-12-11 10:00:02', 'A', 3.0)",
            );
            assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px > 1000.0"), 0);
            // Unknown symbol prunes everything (§5.2) — also DELETE 0.
            assert_eq!(del_tag(&engine, "DELETE FROM t WHERE sym = 'ZZZZ'"), 0);
            let files = del_part_files(&root, "2026.12.11", "t");
            assert!(
                !files
                    .iter()
                    .any(|f| f.starts_with(".del-") || f == ".deleted"),
                "DELETE 0 must write no files, found {files:?}"
            );
            assert_eq!(
                tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
                vec![1, 2, 3]
            );
        }
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
            vec![1, 2, 3]
        );
    }

    #[test]
    fn delete_inserted_during_scan_survives() {
        let _serial = crate::lock(&DELETE_PAUSE_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = Arc::new(crate::Engine::open(&root).expect("open"));
        tomb_ok(
            &engine,
            "CREATE TABLE pause_survive_t (ts TIMESTAMP, px DOUBLE)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO pause_survive_t VALUES ('2026-12-11 10:00:00', 10.0), \
             ('2026-12-11 10:00:01', 20.0), ('2026-12-11 10:00:02', 30.0)",
        );
        super::arm_delete_pause_for("pause_survive_t");
        let worker_engine = engine.clone();
        let worker = std::thread::spawn(move || {
            worker_engine.execute_with_cancel(
                "DELETE FROM pause_survive_t WHERE px >= 20.0",
                Arc::new(CancelToken::new()),
            )
        });
        del_wait_pause_reached();
        // INSERTs keep flowing while the scan is paused (§11/D4),
        // and the new row matches the predicate — it must survive
        // because it landed after the statement snapshot (§2.2).
        tomb_ok(
            &engine,
            "INSERT INTO pause_survive_t VALUES ('2026-12-11 10:00:03', 25.0)",
        );
        super::release_delete_pause();
        let res = worker.join().expect("delete worker");
        match res {
            Ok(crate::QueryResult::Command { tag, rows_affected }) => {
                assert_eq!(tag, "DELETE");
                assert_eq!(
                    rows_affected, 2,
                    "px 20 and 30 only; px 25 is post-snapshot"
                );
            }
            other => panic!("delete failed: {other:?}"),
        }
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM pause_survive_t ORDER BY ts"),
            vec![10, 25]
        );
        drop(engine);
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM pause_survive_t ORDER BY ts"),
            vec![10, 25]
        );
    }

    #[test]
    fn delete_cancel_mid_scan_deletes_zero() {
        let _serial = crate::lock(&DELETE_PAUSE_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = Arc::new(crate::Engine::open(&root).expect("open"));
        tomb_ok(
            &engine,
            "CREATE TABLE pause_cancel_t (ts TIMESTAMP, px DOUBLE)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO pause_cancel_t VALUES ('2026-12-11 10:00:00', 10.0), \
             ('2026-12-11 10:00:01', 20.0), ('2026-12-11 10:00:02', 30.0)",
        );
        super::arm_delete_pause_for("pause_cancel_t");
        let token = Arc::new(CancelToken::new());
        let worker_engine = engine.clone();
        let worker_token = token.clone();
        let worker = std::thread::spawn(move || {
            worker_engine.execute_with_cancel("DELETE FROM pause_cancel_t", worker_token)
        });
        del_wait_pause_reached();
        token.cancel();
        let res = worker.join().expect("delete worker");
        assert!(
            matches!(res, Err(Error::Cancelled(_))),
            "cancel mid-scan must error Cancelled, got {res:?}"
        );
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM pause_cancel_t ORDER BY ts"),
            vec![10, 20, 30],
            "cancel before the marker deletes zero rows (§2.5)"
        );
        let files = del_part_files(&root, "2026.12.11", "pause_cancel_t");
        assert!(
            !files
                .iter()
                .any(|f| f.starts_with(".del-") || f == ".deleted"),
            "cancelled DELETE leaves no files, found {files:?}"
        );
        drop(engine);
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM pause_cancel_t ORDER BY ts"),
            vec![10, 20, 30]
        );
    }

    #[test]
    fn delete_closed_partition_allowed_append_still_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = crate::types::Date::new(2026, 12, 11).expect("date");
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0), \
                 ('2026-12-11 10:00:01', 2.0), ('2026-12-11 10:00:02', 3.0)",
            );
            engine.close_partition("t", date).expect("close");
            assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px = 2.0"), 1);
            assert_eq!(
                tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
                vec![1, 3]
            );
            let err = engine
                .execute("INSERT INTO t VALUES ('2026-12-11 10:00:03', 4.0)")
                .expect_err("append to closed partition must fail");
            assert!(
                matches!(err, Error::PartitionClosed(_)),
                "expected PartitionClosed, got {err:?}"
            );
        }
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
            vec![1, 3]
        );
        let err = engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:03', 4.0)")
            .expect_err("closed stays closed after restart");
        assert!(matches!(err, Error::PartitionClosed(_)), "got {err:?}");
    }

    #[test]
    fn delete_then_seal_vacuums_and_reseal_filters() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(
                &engine,
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
            );
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'B', 2.0), \
                 ('2026-12-11 10:00:02', 'A', 3.0), ('2026-12-11 10:00:03', 'B', 4.0)",
            );
            assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px >= 3.0"), 2);
            tomb_ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
            assert_eq!(
                tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY px"),
                vec![1, 2],
                "seal filters tombstones (§9.1); no resurrection"
            );
            assert!(
                del_pointer(&root, "2026.12.11", "t").is_none(),
                "seal GCs the now-inert pointer"
            );
            // Delete on the sealed layout, then seal again: the
            // already-sealed fast path must not skip the filter.
            assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px = 1.0"), 1);
            assert_eq!(
                tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY px"),
                vec![2]
            );
            tomb_ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
            assert_eq!(
                tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY px"),
                vec![2]
            );
            assert!(del_pointer(&root, "2026.12.11", "t").is_none());
        }
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY px"),
            vec![2]
        );
    }

    #[test]
    fn delete_auto_seal_defers_during_scan_then_filters() {
        let _serial = crate::lock(&DELETE_PAUSE_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = Arc::new(crate::Engine::open(&root).expect("open"));
        tomb_ok(
            &engine,
            "CREATE TABLE pause_autoseal_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
        );
        tomb_ok(
            &engine,
            "INSERT INTO pause_autoseal_t VALUES \
             ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'A', 2.0), \
             ('2026-12-11 10:00:02', 'A', 3.0)",
        );
        super::arm_delete_pause_for("pause_autoseal_t");
        let worker_engine = engine.clone();
        let worker = std::thread::spawn(move || {
            worker_engine.execute_with_cancel(
                "DELETE FROM pause_autoseal_t WHERE px >= 2.0",
                Arc::new(CancelToken::new()),
            )
        });
        del_wait_pause_reached();
        // A newer-dated INSERT would normally auto-seal day 11;
        // the open DELETE defers it (§12) and the INSERT flows.
        tomb_ok(
            &engine,
            "INSERT INTO pause_autoseal_t VALUES ('2026-12-12 10:00:00', 'A', 9.0)",
        );
        let day_files = del_part_files(&root, "2026.12.11", "pause_autoseal_t");
        assert!(
            !day_files.iter().any(|f| f.contains("parted")),
            "auto-seal deferred while DELETE open, found {day_files:?}"
        );
        super::release_delete_pause();
        let res = worker.join().expect("delete worker");
        match res {
            Ok(crate::QueryResult::Command { rows_affected, .. }) => {
                assert_eq!(rows_affected, 2, "deferred DELETE still commits its rows")
            }
            other => panic!("delete failed: {other:?}"),
        }
        assert!(
            del_pointer(&root, "2026.12.11", "pause_autoseal_t").is_some(),
            "committed, unsealed"
        );
        // Next date roll auto-seals day 11 — now filtering tombstones.
        tomb_ok(
            &engine,
            "INSERT INTO pause_autoseal_t VALUES ('2026-12-13 10:00:00', 'A', 10.0)",
        );
        assert!(
            del_pointer(&root, "2026.12.11", "pause_autoseal_t").is_none(),
            "auto-seal vacuumed day 11 and GC'd the pointer"
        );
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM pause_autoseal_t ORDER BY ts"),
            vec![1, 9, 10]
        );
        drop(engine);
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM pause_autoseal_t ORDER BY ts"),
            vec![1, 9, 10]
        );
    }

    #[test]
    fn delete_then_clustered_close_filters() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = crate::types::Date::new(2026, 12, 11).expect("date");
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(
                &engine,
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
            );
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'B', 2.0), \
                 ('2026-12-11 10:00:02', 'A', 3.0), ('2026-12-11 10:00:03', 'B', 4.0)",
            );
            assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px >= 3.0"), 2);
            // Clustered close seals first (§13.3): vacuum-on-close
            // is the §9.1 survivor-filtering seal.
            engine.close_partition("t", date).expect("close");
            assert_eq!(
                tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY px"),
                vec![1, 2]
            );
            assert!(del_pointer(&root, "2026.12.11", "t").is_none());
            let err = engine
                .execute("INSERT INTO t VALUES ('2026-12-11 10:00:04', 'A', 5.0)")
                .expect_err("closed partition refuses appends");
            assert!(matches!(err, Error::PartitionClosed(_)), "got {err:?}");
        }
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY px"),
            vec![1, 2]
        );
    }

    #[test]
    fn delete_then_alter_carries_tombstones() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        {
            let engine = crate::Engine::open(&root).expect("open");
            tomb_ok(
                &engine,
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
            );
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES \
                 ('2026-12-11 10:00:00', 'A', 1.0), ('2026-12-11 10:00:01', 'B', 2.0), \
                 ('2026-12-11 10:00:02', 'A', 3.0)",
            );
            assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px = 2.0"), 1);
            // DELETE §22.2: ALTER/REPAIR carry the committed tombstone
            // into the rewritten generation instead of refusing.
            for sql in [
                "ALTER TABLE t ADD COLUMN extra LONG DEFAULT 7",
                "ALTER TABLE t REPAIR PARTITIONS",
            ] {
                tomb_ok(&engine, sql);
                assert_eq!(
                    tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
                    vec![1, 3],
                    "{sql:?} resurrected a deleted row"
                );
            }
            // The new column is present for the surviving rows.
            match engine.execute("SELECT extra FROM t ORDER BY ts") {
                Ok(crate::QueryResult::Rows(rs)) => assert_eq!(rs.rows().len(), 2),
                other => panic!("altered column unreadable: {other:?}"),
            }
        }
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
            vec![1, 3],
            "restart resurrected a deleted row"
        );
    }

    #[test]
    fn delete_replicated_and_mem_succeeds() {
        // Manual WAL (a server with a data directory) is supported:
        // the DELETE commits as one WAL record and survives replay.
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = repl_test_engine(&root);
        tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
        tomb_ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0)");
        match engine.execute("DELETE FROM t").expect("replicated DELETE") {
            crate::QueryResult::Command { tag, rows_affected } => {
                assert_eq!(tag, "DELETE");
                assert_eq!(rows_affected, 1);
            }
            other => panic!("unexpected DELETE result: {other:?}"),
        }
        assert!(tomb_scan_nums(&engine, "SELECT px FROM t").is_empty());
        drop(engine);
        let reopened = repl_test_engine(&root);
        assert!(tomb_scan_nums(&reopened, "SELECT px FROM t").is_empty());
        drop(reopened);

        // In-memory engine: DELETE now works (design task 11).
        let mem = crate::Engine::in_memory();
        tomb_ok(&mem, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
        tomb_ok(&mem, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0)");
        match mem.execute("DELETE FROM t").expect("mem DELETE") {
            crate::QueryResult::Command { tag, rows_affected } => {
                assert_eq!(tag, "DELETE");
                assert_eq!(rows_affected, 1);
            }
            other => panic!("unexpected DELETE result: {other:?}"),
        }
        assert!(tomb_scan_nums(&mem, "SELECT px FROM t").is_empty());
    }

    #[test]
    fn delete_concurrent_insert_stress_smoke() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = Arc::new(crate::Engine::open(&root).expect("open"));
        tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
        let mut values = String::new();
        for i in 0..200 {
            if i > 0 {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-11 10:{:02}:{:02}', {i}.0)",
                i / 60,
                i % 60
            ));
        }
        tomb_ok(&engine, &format!("INSERT INTO t VALUES {values}"));
        let inserter = {
            let engine = engine.clone();
            std::thread::spawn(move || {
                let mut ok = 0u64;
                for i in 0..200 {
                    let px = 1000 + i;
                    let sql = format!(
                        "INSERT INTO t VALUES ('2026-12-11 12:{:02}:{:02}', {px}.0)",
                        i / 60,
                        i % 60
                    );
                    if engine.execute(&sql).is_ok() {
                        ok += 1;
                    }
                }
                ok
            })
        };
        let deleted = del_tag(&engine, "DELETE FROM t WHERE px >= 0.0 AND px < 200.0");
        let inserted = inserter.join().expect("inserter");
        assert_eq!(inserted, 200);
        assert_eq!(deleted, 200, "all pre-snapshot rows deleted exactly once");
        let live = tomb_scan_nums(&engine, "SELECT count(*) FROM t")[0] as u64;
        assert_eq!(
            deleted + live,
            400,
            "every inserted row is either deleted or live — never both/lost"
        );
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT count(*) FROM t WHERE px < 200.0"),
            vec![0]
        );
        drop(engine);
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(tomb_scan_nums(&engine, "SELECT count(*) FROM t"), vec![200]);
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT count(*) FROM t WHERE px < 200.0"),
            vec![0],
            "restart: deleted rows stay deleted under concurrent inserts"
        );
    }

    #[test]
    fn delete_snapshot_carries_tombstones_excludes_staging() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let dest = dir.path().join("snap");
        {
            let engine = repl_test_engine(&root);
            tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0), \
                 ('2026-12-11 10:00:01', 2.0), ('2026-12-11 10:00:02', 3.0), \
                 ('2026-12-11 10:00:03', 4.0)",
            );
            // Hand-built committed tombstone (replicated DELETE is
            // task 6-7; the snapshot mechanics are what is tested).
            tomb_write(&root, "2026.12.11", "t", 4242, 4, &[1]);
            // Unreferenced staging from some other in-flight DELETE:
            // must be excluded (§14.2 interim), never snapshotted.
            let part_root = root.join("2026.12.11").join("t");
            std::fs::write(part_root.join(".del-7777.bm"), [0xFFu8; 1]).expect("orphan bm");
            std::fs::write(part_root.join(".del-7777.bm.tmp"), [0xFFu8; 1]).expect("staging");
            let state = engine.replication().expect("repl state");
            let manifest = crate::repl::snapshot::create_snapshot(&engine, &state, &dest)
                .expect("create snapshot");
            let paths: Vec<&str> = manifest.entries.iter().map(|e| e.path.as_str()).collect();
            assert!(
                paths.contains(&"2026.12.11/t/.deleted"),
                "published pointer snapshotted: {paths:?}"
            );
            assert!(
                paths.contains(&"2026.12.11/t/.del-4242.bm"),
                "referenced bitmap snapshotted: {paths:?}"
            );
            assert!(
                !paths.contains(&"2026.12.11/t/.del-7777.bm"),
                "unreferenced candidate excluded: {paths:?}"
            );
            assert!(
                !paths.contains(&"2026.12.11/t/.del-7777.bm.tmp"),
                "staging excluded: {paths:?}"
            );
        }
        let engine = crate::Engine::open(&dest).expect("open snapshot tree");
        let scan = tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts");
        assert_eq!(scan, vec![1, 3, 4], "snapshot carries the deletion");
    }

    #[test]
    fn delete_backup_restore_preserves_tombstones() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data = dir.path().join("data");
        {
            let engine = crate::Engine::open(&data).expect("open");
            tomb_ok(&engine, "CREATE TABLE t (ts TIMESTAMP, px DOUBLE)");
            tomb_ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.0), \
                 ('2026-12-11 10:00:01', 2.0), ('2026-12-11 10:00:02', 3.0), \
                 ('2026-12-11 10:00:03', 4.0)",
            );
            assert_eq!(del_tag(&engine, "DELETE FROM t WHERE px = 2.0"), 1);
        }
        // Engine dropped (stopped tree); backup takes the writer
        // lock for offline access — retry briefly while the lock
        // release settles.
        let backup = dir.path().join("backup");
        let mut backed_up = false;
        for _ in 0..100 {
            if crate::ops::backup_data_dir(&data, &backup).is_ok() {
                backed_up = true;
                break;
            }
            let _ = std::fs::remove_dir_all(&backup);
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!(backed_up, "backup_data_dir never succeeded on stopped tree");
        let restored = dir.path().join("restored");
        crate::ops::restore_backup(&backup, &restored).expect("restore backup");
        assert!(del_pointer(&restored, "2026.12.11", "t").is_some());
        let engine = crate::Engine::open(&restored).expect("open restored");
        assert_eq!(
            tomb_scan_nums(&engine, "SELECT px FROM t ORDER BY ts"),
            vec![1, 3, 4],
            "restored backup keeps the deletion (§14.1)"
        );
    }

    /// Manual read-speed benchmark (review item 1). Seeds a sealed,
    /// CLUSTER BY, 50M-row table over five days and times the original
    /// materialised executor (`Engine::execute`) against the streaming
    /// scanner on each review shape. "Before" is the materialised
    /// column — the engine path is unchanged by the streaming patch —
    /// and "after" is the scanner column.
    ///
    /// Run (release, exclusive lock):
    ///   flock -x ~/bench/bench.lock cargo test --release --all-features \
    ///     --lib select_stream_read_speed_50m -- --ignored --nocapture
    #[test]
    #[ignore = "manual 50M-row read-speed benchmark"]
    fn select_stream_read_speed_50m() {
        use std::time::Instant;
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(crate::Engine::open(dir.path()).expect("open disk engine"));
        engine
            .execute("CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, pad TEXT) CLUSTER BY (sym)")
            .expect("create");
        // Five days x 10M rows, sealed so CLUSTER BY / parted indexes
        // are fully materialised on disk.
        for day in 11..=15u32 {
            for base in (0usize..10_000_000).step_by(100_000) {
                let vals = (base..base + 100_000)
                    .map(|i| {
                        format!(
                            "('2026-12-{day:02} {:02}:{:02}:{:02}', 'S{}', {}.0, {}, 'pad')",
                            (i / 3600) % 24,
                            (i / 60) % 60,
                            i % 60,
                            i % 20,
                            i % 4,
                            i
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                engine
                    .execute(&format!("INSERT INTO big VALUES {vals}"))
                    .unwrap_or_else(|e| panic!("seed day {day} base {base}: {e}"));
            }
            eprintln!("seeded day {day}");
        }
        engine.execute("SEAL TABLE big").expect("seal");

        let shapes = [
            (
                "WHERE sym = 'S0'",
                "SELECT ts, sym, px, qty, pad FROM big WHERE sym = 'S0'",
            ),
            (
                "WHERE sym IN (...) + ts range",
                "SELECT ts, sym, px, qty, pad FROM big WHERE sym IN ('S0','S1','S2') AND ts >= '2026-12-13' AND ts < '2026-12-14'",
            ),
            (
                "filter matches almost nothing",
                "SELECT ts, sym, px, qty, pad FROM big WHERE qty = 999999999",
            ),
            (
                "filter matches almost everything",
                "SELECT ts, sym, px, qty, pad FROM big WHERE qty >= 0",
            ),
            ("plain SELECT *", "SELECT * FROM big"),
            ("SELECT * LIMIT 10", "SELECT * FROM big LIMIT 10"),
        ];
        eprintln!(
            "shape | materialized_ms | streamed_ms | stream/materialized | mat_rows | stream_rows"
        );
        for (name, sql) in shapes {
            let t0 = Instant::now();
            let mat_rows = match engine.execute(sql).expect("materialised query") {
                crate::QueryResult::Rows(rs) => rs.row_count(),
                _ => 0,
            };
            let mat_ms = t0.elapsed().as_secs_f64() * 1000.0;

            let (plan, dict, now) = stream_select_plan(&engine, sql);
            let mut scanner = SelectStreamScanner::new(engine.clone(), plan, dict, now, None, 4096)
                .expect("scanner");
            let t0 = Instant::now();
            let mut stream_rows = 0usize;
            while let Some(rs) = scanner.next_chunk().expect("chunk") {
                stream_rows += rs.row_count();
            }
            let stream_ms = t0.elapsed().as_secs_f64() * 1000.0;
            eprintln!(
                "{name} | {mat_ms:.1} | {stream_ms:.1} | {:.2}x | {mat_rows} | {stream_rows}",
                stream_ms / mat_ms
            );
            assert_eq!(stream_rows, mat_rows, "{name}: streamed row count differs");
        }
    }
}
