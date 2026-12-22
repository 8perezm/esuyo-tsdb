//! Long-lived `COPY … WITH (SUBSCRIBE)` producer (PUBSUB design §5.3).
//!
//! The producer is a bounded async task (never a parked blocking-pool
//! thread on a full channel). It follows committed rows from a durable
//! `(seq, ordinal)` cursor: hub notifications wake it, the WAL is the
//! authoritative source of row values, and it sleeps on the WAL append
//! notification when caught up. A bounded channel applies backpressure to
//! the client socket only; a lagging subscriber is cut off with a clean
//! end-of-COPY (an in-band `X` control row carries the Notice text — see
//! the design correction in the PUBSUB design notes) rather than ever
//! stalling a writer.

use std::collections::HashSet;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::Stream;
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::copy::CopyData;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tokio::time::interval;

use super::copy::{copy_out_initial_prefix, encode_copy_out_stream_chunk_precision, CopySpec};
use super::{map_engine_error, QueryCancel};
use crate::repl::{LogRecord, RecordKind, Wal};
use crate::sql::expr::{BinaryOp, Expr};
use crate::sql::subscription::columns_to_rows_defs;
use crate::sql::subscription::TickKind;
use crate::sql::value::SqlType;
use crate::sql::TableHandle;
use crate::types::{stable_table_id, ColumnDef, ColumnType};
use crate::{CancelToken, Engine, Error, Result, ResultSet, Value};

/// Channel depth (PUBSUB design §7: reuse `STREAM_QUEUE`).
const STREAM_QUEUE: usize = 8;
/// WAL records read per scan step (`net.rs:965` precedent).
const WAL_SCAN_RECORDS: usize = 128;
/// Fallback wake tick. `Notify` wakeups are the fast path; this guarantees
/// a lost/coalesced notification never leaves a subscription asleep.
const WAKE_TICK: Duration = Duration::from_millis(50);
/// Max rows packed into one live CopyData frame. A small commit still
/// leaves in its own frame (no latency penalty); a large one amortises
/// socket sends. Restores the batching the first cut left disabled.
const SUB_BATCH_ROWS: usize = 256;
/// Byte ceiling for one live CopyData frame.
const SUB_BATCH_BYTES: usize = 64 * 1024;

/// Pack encoded PGCOPY row chunks into fewer CopyData payloads by
/// concatenating them. `encode_copy_out_stream_chunk` folds the header
/// into the first chunk; every remaining chunk is a complete row
/// record, so concatenation is a valid PGCOPY byte stream.
#[cfg(test)]
fn pack_copy_data(chunks: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    pack_copy_data_counts(chunks)
        .into_iter()
        .map(|(bytes, _)| bytes)
        .collect()
}

/// Like [`pack_copy_data`] but each packed frame carries the number of
/// source row-chunks it contains (the stream encoder emits exactly one
/// chunk per row), so the caller can advance the durable cursor after
/// EACH accepted frame instead of crediting the whole batch up front.
fn pack_copy_data_counts(chunks: Vec<Vec<u8>>) -> Vec<(Vec<u8>, usize)> {
    if chunks.len() <= 1 {
        return chunks.into_iter().map(|c| (c, 1)).collect();
    }
    let mut out = Vec::new();
    let mut cur = Vec::new();
    let mut rows = 0usize;
    for chunk in chunks {
        if rows > 0 && (rows >= SUB_BATCH_ROWS || cur.len() + chunk.len() > SUB_BATCH_BYTES) {
            out.push((std::mem::take(&mut cur), rows));
            rows = 0;
        }
        cur.extend_from_slice(&chunk);
        rows += 1;
    }
    if !cur.is_empty() || rows > 0 {
        out.push((cur, rows));
    }
    out
}

/// Cut-off defaults (PUBSUB design §7, owner decision D3). Overridden by
/// `PgConfig` in the server; kept here as the library default.
pub(crate) struct SubLimits {
    pub max_producers: usize,
    pub lag_seq: u64,
    pub lag_secs: u64,
}

impl Default for SubLimits {
    fn default() -> Self {
        SubLimits {
            max_producers: 16,
            lag_seq: 100_000,
            lag_secs: 30,
        }
    }
}

/// True when a `(seq, ordinal)` cursor points before the retained WAL
/// prefix and the commits it still needs have been compacted away.
///
/// A cursor of `(first_seq - 1, 0)` is safe: the producer simply resumes
/// at `first_seq`. A cursor of `(first_seq - 1, n>0)` is not: it still
/// owes rows from a record that no longer exists. Refusing here (rather
/// than jumping to the current publish seq) is what keeps exactly-once
/// honest — a snapshot shortcut would silently skip every row between
/// the cursor and the retained prefix (PUBSUB design §6.3).
fn cursor_compacted(cursor: (u64, u64), first_seq: u64) -> bool {
    if first_seq <= 1 {
        return false;
    }
    let next_seq = cursor.0.saturating_add(1);
    next_seq < first_seq || (next_seq == first_seq && cursor.1 > 0)
}

fn cursor_compacted_error(cursor: (u64, u64), first_seq: u64) -> Error {
    Error::Unsupported(format!(
        "SUBSCRIBE resume cursor (seq {}, ordinal {}) is older than WAL retention (first retained seq {first_seq}); \
         rebaseline with a fresh COPY (SELECT ...) TO STDOUT and resubscribe from its current seq; \
         refusing to skip rows silently",
        cursor.0, cursor.1
    ))
}

fn producer_permits(max: usize) -> Arc<Semaphore> {
    static PERMITS: std::sync::OnceLock<Arc<Semaphore>> = std::sync::OnceLock::new();
    PERMITS
        .get_or_init(|| Arc::new(Semaphore::new(max.max(1))))
        .clone()
}

pub(crate) fn try_producer_permit(limits: &SubLimits) -> Option<OwnedSemaphorePermit> {
    producer_permits(limits.max_producers)
        .try_acquire_owned()
        .ok()
}

/// The `CopyData` stream handed to `Response::CopyOut`.
pub(crate) struct SubscriptionBody {
    rx: Option<mpsc::Receiver<PgWireResult<Vec<Vec<u8>>>>>,
    batch: std::vec::IntoIter<Vec<u8>>,
    arming: Option<QueryCancel>,
}

impl Stream for SubscriptionBody {
    type Item = PgWireResult<CopyData>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(chunk) = self.batch.next() {
                return Poll::Ready(Some(Ok(CopyData::new(Bytes::from(chunk)))));
            }
            let Some(rx) = self.rx.as_mut() else {
                return Poll::Ready(None);
            };
            match rx.poll_recv(cx) {
                Poll::Ready(Some(Ok(batch))) => self.batch = batch.into_iter(),
                Poll::Ready(Some(Err(e))) => {
                    self.rx = None;
                    return Poll::Ready(Some(Err(e)));
                }
                Poll::Ready(None) => {
                    self.rx = None;
                    return Poll::Ready(None);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl Drop for SubscriptionBody {
    fn drop(&mut self) {
        // The producer is parked in a `tokio::select!` when idle: it
        // never writes to the channel, so dropping the receiver alone
        // cannot wake it and its process-global producer permit (and
        // subscriber registration) leak until some later commit wakes
        // it. Cancel the statement token first so the producer observes
        // the cancellation at its next tick (<= WAKE_TICK) and frees
        // both, then disarm cancel routing for this statement.
        if let Some(arming) = self.arming.take() {
            arming.token.cancel();
            arming.abort();
        }
    }
}

/// Live authorization state for the producer: a subscription is
/// authorized at start, then revalidated whenever the role catalog
/// changes (GRANT/REVOKE/role DDL) before any further rows are sent.
struct SubscriptionAuth {
    engine: Arc<Engine>,
    sid: u64,
    /// Query-form subscribe: re-plan/re-check this SELECT on a catalog
    /// change (preserves column-level grant semantics).
    query_sql: Option<String>,
    /// Plain `COPY table [(cols)]`: same column-list form used at start.
    copy_columns: Option<Vec<String>>,
    verified_version: AtomicU64,
}

/// What the producer needs to decode, filter and project commits.
struct Plan {
    handle: Arc<TableHandle>,
    table: String,
    auth: SubscriptionAuth,
    /// Symbol filters extracted from the planned WHERE (conjuncts only):
    /// `(schema column index, allowed values)`; a row must satisfy every
    /// filter. Empty when the query has no WHERE.
    sym_filters: Vec<(usize, HashSet<String>)>,
    targets: Vec<usize>,
    copy_spec: CopySpec,
    defs: Vec<ColumnDef>,
    types: Vec<SqlType>,
    /// Full table schema at subscribe time (numeric scale decoding;
    /// indexes align with WAL column vectors).
    full_defs: Vec<ColumnDef>,
    /// True only when NO WAL is available to re-read commits (standalone
    /// `:memory:` / embedded engines): rows come from the live hub ring.
    /// WAL presence — not table storage kind — decides this, so a mem
    /// table on a WAL engine still replays from the WAL, and a disk
    /// table without a WAL follows the live ring instead of hanging.
    live_only: bool,
    /// True when the client gave no FROM_SEQ: the cursor is captured
    /// from `publish_seq` at attach (atomically with subscriber
    /// registration, under the table commit lock).
    fresh_cursor: bool,
    /// Name intervals `(name, from_seq_inclusive, to_seq_exclusive)` of
    /// the subscribed table identity (formation: rename chain / DROP +
    /// re-CREATE generations). A WAL entry matches when its table name
    /// and seq fall in an interval. Default: the subscribed name for all
    /// seqs; replaced by the generation scan at subscribe when a WAL
    /// and an explicit FROM_SEQ are present.
    intervals: Vec<NameInterval>,
    /// Explicit `FROM_SEQ s, FROM_ORDINAL 0` asks for the record at `s` from
    /// its first row. The producer's internal `(seq, 0)` cursor means
    /// "seq fully consumed" and would otherwise skip the whole record.
    explicit_first_ordinal: bool,
}

impl Plan {
    fn matches(&self, name: &str, seq: u64) -> bool {
        self.intervals
            .iter()
            .any(|(n, from, to)| n.eq_ignore_ascii_case(name) && seq >= *from && seq < *to)
    }

    /// Re-check SELECT/COPY privilege when the role catalog changed since
    /// the last verification. Cheap (one atomic + one catalog version
    /// load) when nothing changed.
    fn check_auth(&self) -> Result<()> {
        let current = self.auth.engine.role_catalog_version();
        if self.auth.verified_version.load(Ordering::Acquire) == current {
            return Ok(());
        }
        match &self.auth.query_sql {
            Some(sql) => {
                planned_and_validated(&self.auth.engine, sql, self.auth.sid)?;
            }
            None => {
                self.auth.engine.check_copy_privilege(
                    self.auth.sid,
                    &self.table,
                    self.auth.copy_columns.as_deref(),
                    false,
                )?;
            }
        }
        self.auth.verified_version.store(current, Ordering::Release);
        Ok(())
    }
}

/// One emitted row: `(seq, ordinal, kind, payload, projected_values)`.
type Emitted = (u64, u64, char, Option<String>, Vec<Value>);

// ---------------------------------------------------------------------------
// Inner-SELECT parsing / validation
// ---------------------------------------------------------------------------

fn parse_projection(sql: &str) -> Option<Vec<String>> {
    let lower = sql.to_ascii_lowercase();
    let sel = lower.find("select")? + "select".len();
    let from = lower[sel..].find(" from ").map(|i| sel + i)?;
    let list = &sql[sel..from];
    if list.trim() == "*" {
        return None;
    }
    Some(
        list.split(',')
            .map(|s| {
                let s = s.trim().trim_matches('"').trim();
                s.rsplit('.').next().unwrap_or(s).to_ascii_lowercase()
            })
            .filter(|s| !s.is_empty())
            .collect(),
    )
}

fn unsupported_where() -> Error {
    Error::Unsupported(
        "SUBSCRIBE WHERE supports only conjuncts of <symbol column> = 'value' / \
         IN ('v', ...) with text literals; refusing a filter shape that cannot \
         be applied exactly to the stream"
            .into(),
    )
}

fn text_literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Literal(Value::Text(s)) => Some(s.clone()),
        Expr::Cast { expr, .. } => text_literal(expr),
        _ => None,
    }
}

fn column_schema_index(expr: &Expr, schema: &[ColumnDef]) -> Option<usize> {
    match expr {
        Expr::Column { name, .. } => schema
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name)),
        Expr::Cast { expr, .. } => column_schema_index(expr, schema),
        _ => None,
    }
}

/// Extract symbol filters from the PLANNED where expression (never from
/// raw text: spacing, quoting, extra predicates and OR branches would
/// otherwise over- or under-deliver silently). Only `AND` conjuncts of
/// `<col> = 'text'` / `<col> IN ('text', ...)` on text/symbol columns
/// are supported; every other WHERE shape is a clear error.
fn extract_sym_filters(expr: &Expr, schema: &[ColumnDef]) -> Result<Vec<(usize, HashSet<String>)>> {
    fn flatten<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
        match expr {
            Expr::Binary {
                op: BinaryOp::And,
                left,
                right,
                ..
            } => {
                flatten(left, out);
                flatten(right, out);
            }
            other => out.push(other),
        }
    }
    let mut conjuncts = Vec::new();
    flatten(expr, &mut conjuncts);
    let mut filters = Vec::new();
    for conj in conjuncts {
        match conj {
            Expr::Binary {
                op: BinaryOp::Eq,
                left,
                right,
                ..
            } => {
                let (col, lit) = match (column_schema_index(left, schema), text_literal(right)) {
                    (Some(i), Some(s)) => (i, s),
                    _ => match (column_schema_index(right, schema), text_literal(left)) {
                        (Some(i), Some(s)) => (i, s),
                        _ => return Err(unsupported_where()),
                    },
                };
                if schema[col].ty != ColumnType::Symbol {
                    return Err(unsupported_where());
                }
                filters.push((col, HashSet::from([lit])));
            }
            Expr::InList {
                expr: inner,
                list,
                negated: false,
            } => {
                let Some(col) = column_schema_index(inner, schema) else {
                    return Err(unsupported_where());
                };
                if schema[col].ty != ColumnType::Symbol {
                    return Err(unsupported_where());
                }
                let mut values = HashSet::new();
                for item in list {
                    match text_literal(item) {
                        Some(s) => {
                            values.insert(s);
                        }
                        None => return Err(unsupported_where()),
                    }
                }
                if values.is_empty() {
                    return Err(unsupported_where());
                }
                filters.push((col, values));
            }
            _ => return Err(unsupported_where()),
        }
    }
    Ok(filters)
}

fn envelope_defs(targets: &[ColumnDef]) -> Vec<ColumnDef> {
    let make = |name: &str, ty: ColumnType| ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default: None,
        typmod: -1,
    };
    let mut defs = vec![
        make("esuyo_seq", ColumnType::Long),
        make("esuyo_ordinal", ColumnType::Long),
        make("esuyo_kind", ColumnType::Symbol),
        make("esuyo_payload", ColumnType::Symbol),
    ];
    defs.extend(targets.iter().cloned());
    defs
}

fn envelope_types(defs: &[ColumnDef]) -> Vec<SqlType> {
    defs.iter()
        .map(|d| {
            if d.ty == ColumnType::Symbol {
                SqlType::Text
            } else {
                SqlType::from_column_def(d)
            }
        })
        .collect()
}

fn planned_and_validated(engine: &Engine, sql: &str, sid: u64) -> Result<(String, Option<Expr>)> {
    let (stmt, extras) = engine.parse_one(sql)?;
    let ts = Arc::new(std::sync::Mutex::new(crate::sql::ts_syntax::TsCursor::new(
        extras,
    )));
    let plan = crate::sql::plan::plan_statement(engine, &stmt, ts.clone())?;
    crate::sql::ts_syntax::lock_cursor(&ts).finish()?;
    engine.check_plan_privileges_for_session(sid, &plan)?;
    match plan {
        crate::sql::plan::LogicalPlan::Select(qp) => match *qp {
            crate::sql::plan::QueryPlan::Select(sel)
                if crate::sql::exec::CopyOutScanner::supports(&sel) =>
            {
                let table = sel.table.clone().ok_or_else(|| {
                    Error::Unsupported("SUBSCRIBE requires a single-table SELECT".into())
                })?;
                Ok((table, sel.where_expr.clone()))
            }
            _ => Err(Error::Unsupported(
                "SUBSCRIBE supports only a single-table projection with a symbol WHERE filter"
                    .into(),
            )),
        },
        _ => Err(Error::Unsupported(
            "SUBSCRIBE requires a SELECT query".into(),
        )),
    }
}

/// One name-interval of a table identity: `(name, from_seq, to_seq_exclusive)`.
type NameInterval = (String, u64, u64);
/// A table identity's lineage: its name intervals plus its current name.
type EntityLineage = (Vec<NameInterval>, Option<String>);

/// Scan the WAL for the identity lineage currently named `table`:
/// Create/Drop boundaries and rename chains define name intervals
/// `[(name, from_seq, to_seq_exclusive)]`, plus `gen_start` (the first
/// seq of the current identity). A resume cursor older than the
/// current generation belongs to a dropped predecessor — matching it
/// by name would silently mix generations, so the caller errors.
fn generation_intervals(wal: &Wal, table: &str) -> Result<(Vec<NameInterval>, u64)> {
    let first = wal.first_seq().max(1);
    let last = wal.last_seq();
    // entity: (intervals, current_name)
    let mut entities: Vec<EntityLineage> = Vec::new();
    let mut active: std::collections::HashMap<String, usize> = Default::default();
    let mut seq = first;
    while seq <= last {
        let records = wal.read_from(seq.saturating_sub(1), 256)?;
        if records.is_empty() {
            break;
        }
        let mut progressed = false;
        for record in &records {
            progressed = true;
            let entries: Vec<&RecordKind> = match &record.kind {
                RecordKind::Batch { entries } => entries.iter().collect(),
                other => vec![other],
            };
            for entry in entries {
                match entry {
                    RecordKind::CreateTable { name, .. } => {
                        let idx = entities.len();
                        entities.push((
                            vec![(name.clone(), record.seq, u64::MAX)],
                            Some(name.clone()),
                        ));
                        active.insert(name.to_ascii_lowercase(), idx);
                    }
                    RecordKind::DropTable { name } => {
                        if let Some(idx) = active.remove(&name.to_ascii_lowercase()) {
                            entities[idx].1 = None;
                            if let Some(iv) = entities[idx].0.last_mut() {
                                if iv.0.eq_ignore_ascii_case(name) {
                                    iv.2 = record.seq;
                                }
                            }
                        }
                    }
                    RecordKind::RenameTable {
                        old_name, new_name, ..
                    } => {
                        if let Some(idx) = active.remove(&old_name.to_ascii_lowercase()) {
                            if let Some(iv) = entities[idx].0.last_mut() {
                                iv.2 = record.seq;
                            }
                            entities[idx]
                                .0
                                .push((new_name.clone(), record.seq, u64::MAX));
                            entities[idx].1 = Some(new_name.clone());
                            active.insert(new_name.to_ascii_lowercase(), idx);
                        } else if new_name.eq_ignore_ascii_case(table) {
                            // Source predates retention: synthesize the
                            // observable part of this lineage.
                            let idx = entities.len();
                            entities.push((
                                vec![
                                    (old_name.clone(), first, record.seq),
                                    (new_name.clone(), record.seq, u64::MAX),
                                ],
                                Some(new_name.clone()),
                            ));
                            active.insert(new_name.to_ascii_lowercase(), idx);
                        }
                    }
                    _ => {}
                }
            }
            seq = record.seq.saturating_add(1);
            if seq > last {
                break;
            }
        }
        if !progressed {
            break;
        }
    }
    if let Some(idx) = active.get(&table.to_ascii_lowercase()) {
        let intervals = entities[*idx].0.clone();
        let gen_start = intervals.first().map_or(first, |iv| iv.1);
        Ok((intervals, gen_start))
    } else {
        Ok((vec![(table.to_string(), first, u64::MAX)], first))
    }
}

fn build_plan(engine: &Arc<Engine>, spec: CopySpec, sid: u64) -> Result<(Plan, (u64, u64))> {
    // Capture before authorization so any catalog mutation racing the
    // initial check forces a re-check in the producer.
    let auth_version = engine.role_catalog_version();
    let auth_query_sql = spec.query.clone();
    let auth_copy_columns = if spec.query.is_some() {
        None
    } else {
        spec.columns.clone()
    };
    let sub = spec.subscribe.expect("subscription spec");
    let (sql, explicit_columns) = match spec.query.as_deref() {
        Some(q) => (q.to_string(), parse_projection(q)),
        None => (String::new(), spec.columns.as_deref().map(|c| c.to_vec())),
    };
    let (table, where_expr) = if spec.query.is_some() {
        let (t, w) = planned_and_validated(engine, &sql, sid)?;
        (t, w)
    } else {
        engine.check_copy_privilege(sid, &spec.table, explicit_columns.as_deref(), false)?;
        (spec.table.clone(), None)
    };
    if table.is_empty() {
        return Err(Error::Unsupported("SUBSCRIBE requires a table".into()));
    }
    let handle = engine.lookup_table(&table)?;
    let schema = handle.schema().to_vec();
    let targets = crate::sql::exec::resolve_target_indexes(&schema, explicit_columns.as_deref())?;
    let target_defs: Vec<ColumnDef> = targets.iter().map(|&i| schema[i].clone()).collect();
    let sym_filters = match &where_expr {
        Some(expr) => extract_sym_filters(expr, &schema)?,
        None => Vec::new(),
    };
    let defs = envelope_defs(&target_defs);
    let types = envelope_types(&defs);
    let has_wal = engine.replication().is_some_and(|s| s.wal().is_some());
    let live_only = !has_wal;
    let cursor = match sub.from_seq {
        Some(s) => (s, sub.from_ordinal),
        None => {
            // LIVE: start at the handle's publish horizon. After a
            // restart at the checkpoint head (or on a handle created
            // by a swap before its first data publish) publish_seq
            // under-reports — it is still 0 while applied_seq is at
            // the WAL head — so floor it at applied_seq: every commit
            // that record covers is already published, and the
            // producer filters by table, so no row for THIS table can
            // hide in (publish_seq, applied_seq]. Without the floor a
            // LIVE subscribe after restart replays the retained WAL
            // history (duplicates) or fails the retention check.
            let mut seq = handle.publish_seq();
            if !handle.is_in_memory() {
                if let Some(state) = engine.replication() {
                    seq = seq.max(state.applied_seq());
                }
            }
            (seq, 0)
        }
    };
    // Generation guard (WAL mode, explicit resume): resolve the name
    // intervals of the CURRENT identity and refuse a cursor that
    // belongs to a dropped/renamed predecessor generation.
    let mut intervals = vec![(table.clone(), 0, u64::MAX)];
    if !live_only && sub.from_seq.is_some() {
        if let Some(wal) = engine.replication().and_then(|s| s.wal()) {
            // Best-effort: a scan failure (e.g. racing compaction left a
            // hole) falls back to name matching; the retention check in
            // `start_subscription` remains the authoritative clear error
            // for cursors older than the retained WAL.
            if let Ok((ivs, gen_start)) = generation_intervals(&wal, &table) {
                // Identity pin check is implicit in the lineage scan; the
                // stable id documents the advisory identity expected.
                let _pinned = if handle.table_id() != 0 {
                    handle.table_id()
                } else {
                    stable_table_id(&table)
                };
                // Seq 0 is the "from the beginning" sentinel (existing
                // clients subscribe with FROM_SEQ 0 on a fresh table whose
                // CREATE sits a few log entries in): no rows are owed before
                // the identity starts, so it is always safe.
                if (cursor.0 < gen_start.saturating_sub(1) && cursor.0 != 0)
                    || (cursor.0 == gen_start.saturating_sub(1) && cursor.1 > 0 && gen_start > 1)
                {
                    return Err(Error::Unsupported(format!(
                        "SUBSCRIBE resume cursor (seq {}, ordinal {}) belongs to a previous \
                     generation of table {table} (current identity starts at seq \
                     {gen_start}); refusing to mix generations silently — rebaseline \
                     with a fresh COPY (SELECT ...) TO STDOUT and resubscribe",
                        cursor.0, cursor.1
                    )));
                }
                intervals = ivs;
            }
        }
    }
    let _ = sql;
    Ok((
        Plan {
            handle,
            table,
            auth: SubscriptionAuth {
                engine: Arc::clone(engine),
                sid,
                query_sql: auth_query_sql,
                copy_columns: auth_copy_columns,
                verified_version: AtomicU64::new(auth_version),
            },
            sym_filters,
            targets,
            copy_spec: spec,
            defs,
            types,
            full_defs: schema,
            live_only,
            fresh_cursor: sub.from_seq.is_none(),
            intervals,
            explicit_first_ordinal: sub.from_seq.is_some() && sub.from_ordinal == 0,
        },
        cursor,
    ))
}

// ---------------------------------------------------------------------------
// WAL decoding
// ---------------------------------------------------------------------------

/// Project one decoded row onto the subscription's target columns.
///
/// `None` means the client's explicit sym filter excluded the row. A target
/// index beyond the decoded row (or a sym-filter column beyond it) is a
/// pre-alter row from an older schema version: the column did not exist at
/// that row's commit, so its value is NULL and it cannot match a filter on
/// that column. This is value-level fidelity, never row loss — the row is
/// still emitted, so no position is skipped.
fn project_row(row: &[Value], plan: &Plan) -> Option<Vec<Value>> {
    for (idx, allowed) in &plan.sym_filters {
        let keep = row
            .get(*idx)
            .and_then(|v| v.to_text())
            .is_some_and(|s| allowed.contains(&s));
        if !keep {
            return None; // filtered by the client's explicit sym filter
        }
    }
    let mut projected = Vec::with_capacity(plan.targets.len());
    for &i in &plan.targets {
        // Pre-alter rows carry fewer columns than the current schema; a
        // newly added column has no value in them, so emit NULL.
        projected.push(row.get(i).cloned().unwrap_or(Value::Null));
    }
    Some(projected)
}

/// Emit one ordinary data row. `ordinal` counts *all* rows in the commit
/// (including filtered/skipped ones) so positions stay stable across
/// reconnect — every resume ordinal addresses the same row.
fn emit_one(
    row: Vec<Value>,
    plan: &Plan,
    seq: u64,
    ordinal: &mut u64,
    skip_below: u64,
    out: &mut Vec<Emitted>,
) -> Result<()> {
    let o = *ordinal;
    *ordinal += 1;
    if o < skip_below {
        return Ok(());
    }
    if let Some(projected) = project_row(&row, plan) {
        out.push((seq, o, 'I', None, projected));
    }
    Ok(())
}

fn emit_control(
    kind: char,
    payload: String,
    plan: &Plan,
    seq: u64,
    ordinal: &mut u64,
    skip_below: u64,
    out: &mut Vec<Emitted>,
) {
    let o = *ordinal;
    *ordinal += 1;
    if o < skip_below {
        return;
    }
    out.push((
        seq,
        o,
        kind,
        Some(payload),
        vec![Value::Null; plan.targets.len()],
    ));
}

/// Does a schema/table event for `name` at `seq` belong to the
/// subscribed identity (inside an alias interval, or exactly at its
/// closing boundary — the DROP/RENAME-AWAY record itself)?
fn event_matches(plan: &Plan, name: &str, seq: u64) -> bool {
    plan.intervals.iter().any(|(n, from, to)| {
        n.eq_ignore_ascii_case(name) && ((seq >= *from && seq < *to) || seq == *to)
    })
}

/// Rows this entry owes the subscription (for resume-ordinal overflow
/// validation). `TxCommit` rows are counted from the commit marker.
fn entry_row_count(entry: &RecordKind, plan: &Plan, seq: u64) -> u64 {
    match entry {
        RecordKind::Append { table, columns, .. } if plan.matches(table, seq) => {
            columns.first().map_or(0, |c| c.len() as u64)
        }
        RecordKind::TxCommit {
            table, partitions, ..
        } if plan.matches(table, seq) => partitions.iter().map(|p| p.row_count).sum(),
        RecordKind::DeleteCommit { table, .. } if plan.matches(table, seq) => 1,
        RecordKind::DeleteCommitMarker { table, .. } if plan.matches(table, seq) => 1,
        RecordKind::UpdateCommit { table, .. } if plan.matches(table, seq) => 1,
        RecordKind::TxDmlCommit(commit) => commit
            .tables
            .iter()
            .filter(|t| plan.matches(&t.table, seq))
            .map(|t| {
                let inserted: u64 = t
                    .inserts
                    .iter()
                    .map(|ins| ins.columns.first().map_or(0, |c| c.len() as u64))
                    .sum();
                inserted + u64::from(!t.deletes.is_empty() || !t.updates.is_empty())
            })
            .sum(),
        RecordKind::AlterTable { table, .. } | RecordKind::DropTable { name: table }
            if event_matches(plan, table, seq) =>
        {
            1
        }
        RecordKind::RenameTable { old_name, .. } if old_name.eq_ignore_ascii_case(&plan.table) => 1,
        _ => 0,
    }
}

fn record_row_total(record: &LogRecord, plan: &Plan) -> u64 {
    match &record.kind {
        RecordKind::Batch { entries } => entries
            .iter()
            .map(|e| entry_row_count(e, plan, record.seq))
            .sum(),
        other => entry_row_count(other, plan, record.seq),
    }
}

/// Decode one non-TxCommit entry into emitted rows, in log order.
/// TxCommit entries are streamed by the producer at their position
/// (their rows live in earlier `TxChunk` records; `emit_tx_commit`
/// re-reads them bounded, so memory stays O(chunk)).
fn decode_entry(
    entry: &RecordKind,
    seq: u64,
    plan: &Plan,
    ordinal: &mut u64,
    skip_below: u64,
    out: &mut Vec<Emitted>,
    end: &mut bool,
) -> Result<()> {
    match entry {
        RecordKind::Append { table, columns, .. } => {
            if plan.matches(table, seq) {
                for row in columns_to_rows_defs(columns, Some(&plan.full_defs)) {
                    emit_one(row, plan, seq, ordinal, skip_below, out)?;
                }
            }
        }
        RecordKind::DeleteCommit { table, .. } | RecordKind::DeleteCommitMarker { table, .. } => {
            if plan.matches(table, seq) {
                emit_control(
                    'D',
                    format!("rebase:{table}:{seq}"),
                    plan,
                    seq,
                    ordinal,
                    skip_below,
                    out,
                );
            }
        }
        RecordKind::UpdateCommit { table, .. } => {
            if plan.matches(table, seq) {
                emit_control(
                    'D',
                    format!("rebase:{table}:{seq}"),
                    plan,
                    seq,
                    ordinal,
                    skip_below,
                    out,
                );
            }
        }
        RecordKind::TxDmlCommit(commit) => {
            for t in &commit.tables {
                if !plan.matches(&t.table, seq) {
                    continue;
                }
                for ins in &t.inserts {
                    for row in columns_to_rows_defs(&ins.columns, Some(&plan.full_defs)) {
                        emit_one(row, plan, seq, ordinal, skip_below, out)?;
                    }
                }
                if !t.deletes.is_empty() || !t.updates.is_empty() {
                    emit_control(
                        'D',
                        format!("rebase:{}:{seq}", t.table),
                        plan,
                        seq,
                        ordinal,
                        skip_below,
                        out,
                    );
                }
            }
        }
        RecordKind::AlterTable { table, .. } | RecordKind::DropTable { name: table }
            if event_matches(plan, table, seq) =>
        {
            emit_control(
                'X',
                format!("invalidated:schema-change:{seq}"),
                plan,
                seq,
                ordinal,
                skip_below,
                out,
            );
            *end = true;
        }
        // Renaming the SUBSCRIBED name away invalidates this stream.
        // Renaming INTO the subscribed name (from an alias) does not:
        // the identity continues under the subscribed name.
        RecordKind::RenameTable { old_name, .. } if old_name.eq_ignore_ascii_case(&plan.table) => {
            emit_control(
                'X',
                format!("invalidated:schema-change:{seq}"),
                plan,
                seq,
                ordinal,
                skip_below,
                out,
            );
            *end = true;
        }
        _ => {}
    }
    Ok(())
}

fn ordinal_overflow_error(seq: u64, ordinal: u64, total: u64) -> Error {
    Error::Unsupported(format!(
        "SUBSCRIBE resume ordinal {ordinal} exceeds the {total} rows committed at seq {seq} \
         for this table; the cursor does not belong to this log (divergent seq reuse, \
         snapshot install or failover); rebaseline with a fresh COPY (SELECT ...) TO STDOUT \
         and resubscribe; refusing to treat the commit as consumed silently"
    ))
}

fn missing_chunks_error(txid: u64, commit_seq: u64, first_seq: u64) -> Error {
    Error::Unsupported(format!(
        "SUBSCRIBE transaction {txid} committed at seq {commit_seq} but its chunk records \
         are no longer in WAL retention (first retained seq {first_seq}); \
         rebaseline with a fresh COPY (SELECT ...) TO STDOUT and resubscribe; \
         refusing to skip rows silently"
    ))
}

/// Ascending WAL seqs of every `TxChunk` belonging to `txid` up to its
/// commit at `commit_seq`. Scans backwards and stops at that tx's
/// `TxBegin` or the retention floor. A hole inside the retained range is
/// a hard error — never a silent truncation. Memory is O(chunks), not
/// O(rows), and independent of concurrent transactions.
fn find_tx_chunk_seqs(wal: &Wal, txid: u64, commit_seq: u64) -> Result<Vec<u64>> {
    let first = wal.first_seq();
    let mut out = Vec::new();
    if commit_seq <= 1 {
        return Ok(out);
    }
    let mut seq = commit_seq - 1;
    loop {
        if seq < first {
            break;
        }
        let record = wal.read_at(seq)?;
        let record = match record {
            Some(r) => r,
            None => {
                return Err(Error::LogGap(format!(
                    "seq {seq} missing while resolving chunks of tx {txid} \
                     (WAL retention [{first}, {}])",
                    wal.last_seq()
                )));
            }
        };
        let entries: Vec<&RecordKind> = match &record.kind {
            RecordKind::Batch { entries } => entries.iter().collect(),
            other => vec![other],
        };
        let mut saw_begin = false;
        for entry in entries {
            match entry {
                RecordKind::TxBegin { txid: t, .. } if *t == txid => saw_begin = true,
                RecordKind::TxChunk { txid: t, .. } if *t == txid => out.push(seq),
                _ => {}
            }
        }
        if saw_begin || seq == first {
            break;
        }
        seq -= 1;
    }
    out.reverse();
    Ok(out)
}

async fn send_error(tx: &mpsc::Sender<PgWireResult<Vec<Vec<u8>>>>, e: &Error) {
    let _ = tx
        .send(Err(PgWireError::UserError(Box::new(map_engine_error(e)))))
        .await;
}

/// Encode and send one bounded batch of emitted rows, attributing them to
/// `seq` and advancing the cursor only after a frame was accepted. This is
/// the single send path for both ordinary records and transaction rows.
async fn flush_emitted(
    emitted: &[Emitted],
    seq: u64,
    plan: &Plan,
    tx: &mpsc::Sender<PgWireResult<Vec<Vec<u8>>>>,
    cursor: &mut (u64, u64),
    prefix: &mut Vec<u8>,
    header_sent: &mut bool,
    handle: &TableHandle,
    limits: &SubLimits,
    started: &Instant,
    lagging_since: &mut Option<Instant>,
    token: &CancelToken,
) -> SendOutcome {
    if emitted.is_empty() {
        return SendOutcome::Sent;
    }
    // Revalidate SELECT/COPY privilege before every flushed batch: a
    // REVOKE that landed after the producer woke must cut the feed
    // (42501) instead of delivering another row.
    if let Err(e) = plan.check_auth() {
        send_error(tx, &e).await;
        return SendOutcome::Stop;
    }
    let chunks = match encode_emitted(
        &plan.copy_spec,
        &plan.defs,
        &plan.types,
        prefix,
        emitted,
        token,
    ) {
        Ok(c) => c,
        Err(e) => {
            send_error(tx, &e).await;
            return SendOutcome::Stop;
        }
    };
    // Advance the cursor after EACH accepted packed frame to just past
    // the last row in that frame — a later frame failing or being cut
    // off must resume exactly after the rows actually delivered.
    let mut delivered = 0usize;
    for (chunk, nrows) in pack_copy_data_counts(chunks) {
        match send_chunk(
            tx,
            Ok(vec![chunk]),
            token,
            cursor,
            handle,
            limits,
            started,
            lagging_since,
        )
        .await
        {
            SendOutcome::Sent => {
                *header_sent = true;
                delivered = (delivered + nrows).min(emitted.len());
                if delivered > 0 {
                    *cursor = (seq, emitted[delivered - 1].1 + 1);
                }
            }
            SendOutcome::Cutoff => {
                if !*header_sent && prefix.is_empty() {
                    *prefix = copy_out_initial_prefix(&plan.copy_spec, &plan.defs);
                }
                emit_cutoff(tx, plan, *cursor, prefix, token).await;
                return SendOutcome::Cutoff;
            }
            SendOutcome::Stop => return SendOutcome::Stop,
        }
    }
    SendOutcome::Sent
}

/// Stream every row of a committed transaction from its WAL chunk
/// records — no row cap, O(chunk) memory — assigning stable ordinals so
/// a resume at any `(commit_seq, ordinal)` continues exactly. If chunks
/// are missing (compacted) this fails loudly; it never ends the feed
/// normally or continues past the hole.
async fn emit_tx_commit(
    wal: &Wal,
    txid: u64,
    commit_seq: u64,
    expected: u64,
    skip: u64,
    base_ordinal: u64,
    plan: &Plan,
    tx: &mpsc::Sender<PgWireResult<Vec<Vec<u8>>>>,
    cursor: &mut (u64, u64),
    prefix: &mut Vec<u8>,
    header_sent: &mut bool,
    handle: &TableHandle,
    limits: &SubLimits,
    started: &Instant,
    lagging_since: &mut Option<Instant>,
    token: &CancelToken,
) -> SendOutcome {
    if skip > expected {
        send_error(
            tx,
            &ordinal_overflow_error(commit_seq, base_ordinal + skip, base_ordinal + expected),
        )
        .await;
        return SendOutcome::Stop;
    }
    let chunk_seqs = match find_tx_chunk_seqs(wal, txid, commit_seq) {
        Ok(s) => s,
        Err(e) => {
            send_error(tx, &e).await;
            return SendOutcome::Stop;
        }
    };
    // Pre-validate BEFORE emitting any row: sum the chunk rows first so
    // a short/compacted transaction fails cleanly instead of streaming
    // a prefix that looks like a successful commit.
    {
        let mut total: u64 = 0;
        for cs in &chunk_seqs {
            let record = match wal.read_at(*cs) {
                Ok(Some(r)) => r,
                Ok(None) => {
                    send_error(tx, &missing_chunks_error(txid, commit_seq, wal.first_seq())).await;
                    return SendOutcome::Stop;
                }
                Err(e) => {
                    send_error(tx, &e).await;
                    return SendOutcome::Stop;
                }
            };
            let entries: Vec<&RecordKind> = match &record.kind {
                RecordKind::Batch { entries } => entries.iter().collect(),
                other => vec![other],
            };
            for entry in entries {
                if let RecordKind::TxChunk {
                    txid: t,
                    partitions,
                    ..
                } = entry
                {
                    if *t == txid {
                        for part in partitions {
                            total += part.columns.first().map_or(0, |c| c.len() as u64);
                        }
                    }
                }
            }
        }
        if total != expected {
            send_error(tx, &missing_chunks_error(txid, commit_seq, wal.first_seq())).await;
            return SendOutcome::Stop;
        }
    }
    let mut ordinal = 0u64;
    let mut batch: Vec<Emitted> = Vec::with_capacity(SUB_BATCH_ROWS);
    for cs in chunk_seqs {
        let record = match wal.read_at(cs) {
            Ok(Some(r)) => r,
            Ok(None) => {
                send_error(tx, &missing_chunks_error(txid, commit_seq, wal.first_seq())).await;
                return SendOutcome::Stop;
            }
            Err(e) => {
                send_error(tx, &e).await;
                return SendOutcome::Stop;
            }
        };
        let entries: Vec<&RecordKind> = match &record.kind {
            RecordKind::Batch { entries } => entries.iter().collect(),
            other => vec![other],
        };
        for entry in entries {
            let RecordKind::TxChunk {
                txid: t,
                partitions,
                ..
            } = entry
            else {
                continue;
            };
            if *t != txid {
                continue;
            }
            for part in partitions {
                for row in columns_to_rows_defs(&part.columns, Some(&plan.full_defs)) {
                    let o = ordinal;
                    ordinal += 1;
                    if o < skip {
                        continue;
                    }
                    let Some(projected) = project_row(&row, plan) else {
                        continue; // excluded by the client's sym filter
                    };
                    batch.push((commit_seq, base_ordinal + o, 'I', None, projected));
                    if batch.len() >= SUB_BATCH_ROWS {
                        let outcome = flush_emitted(
                            &batch,
                            commit_seq,
                            plan,
                            tx,
                            cursor,
                            prefix,
                            header_sent,
                            handle,
                            limits,
                            started,
                            lagging_since,
                            token,
                        )
                        .await;
                        batch.clear();
                        if !matches!(outcome, SendOutcome::Sent) {
                            return outcome;
                        }
                    }
                }
            }
        }
    }
    if !batch.is_empty() {
        let outcome = flush_emitted(
            &batch,
            commit_seq,
            plan,
            tx,
            cursor,
            prefix,
            header_sent,
            handle,
            limits,
            started,
            lagging_since,
            token,
        )
        .await;
        if !matches!(outcome, SendOutcome::Sent) {
            return outcome;
        }
    }
    // The commit marker is authoritative for the row count. Fewer decoded
    // rows means chunks were compacted; fail instead of emitting a short
    // commit that looks successful.
    if ordinal != expected {
        send_error(tx, &missing_chunks_error(txid, commit_seq, wal.first_seq())).await;
        return SendOutcome::Stop;
    }
    // Fully consumed up to base+expected. The caller marks the whole
    // record `(seq, 0)` once every entry of a Batch has streamed; a
    // standalone TxCommit record is that whole record.
    *cursor = (commit_seq, base_ordinal + expected);
    SendOutcome::Sent
}

fn encode_emitted(
    spec: &CopySpec,
    defs: &[ColumnDef],
    types: &[SqlType],
    prefix: &mut Vec<u8>,
    rows: &[Emitted],
    token: &CancelToken,
) -> Result<Vec<Vec<u8>>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let wire_rows: Vec<Vec<Value>> = rows
        .iter()
        .map(|(seq, ordinal, kind, payload, row)| {
            let mut full = vec![
                Value::Long(*seq as i64),
                Value::Long(*ordinal as i64),
                Value::Text(kind.to_string()),
                payload.clone().map_or(Value::Null, Value::Text),
            ];
            full.extend(row.iter().cloned());
            full
        })
        .collect();
    let rs = ResultSet::from_owned_rows(
        defs.iter().map(|d| d.name.clone()).collect(),
        types,
        wire_rows,
    )?;
    // Replication streams have no session intervalstyle (the
    // walsender-style producer thread holds no session context):
    // pass the PostgreSQL default explicitly instead of reading
    // whatever TLS this tokio worker happens to carry (#267 audit).
    encode_copy_out_stream_chunk_precision(
        spec,
        defs,
        &rs,
        prefix,
        Some(token),
        6,
        crate::sql::tz::IntervalStyle::Postgres,
    )
}

// ---------------------------------------------------------------------------
// Producer
// ---------------------------------------------------------------------------

enum SendOutcome {
    Sent,
    Cutoff,
    Stop,
}

/// Start a subscription. `None` means all producer slots are taken.
pub(crate) fn start_subscription(
    engine: Arc<Engine>,
    spec: CopySpec,
    arming: QueryCancel,
    limits: &SubLimits,
    sid: u64,
) -> Result<Option<(SubscriptionBody, u64, usize, i8)>> {
    let Some(permit) = try_producer_permit(limits) else {
        return Ok(None);
    };
    let (plan, mut cursor) = build_plan(&engine, spec, sid)?;

    // A resume cursor that pre-dates WAL retention cannot be honoured:
    // the commits it still owes are gone. Do NOT substitute the current
    // snapshot here — that silently skips rows and breaks exactly-once.
    // Fail with a clear, non-success error so the client must re-scan and
    // resubscribe from a valid position (PUBSUB design §6.3).
    if let Some(wal) = engine.replication().and_then(|s| s.wal()) {
        let first_seq = wal.first_seq();
        if cursor_compacted(cursor, first_seq) {
            return Err(cursor_compacted_error(cursor, first_seq));
        }
    }

    let ncols = plan.defs.len();
    let format_code = plan.copy_spec.format.wire_code();
    let token = arming.token.clone();
    let (tx, rx) = mpsc::channel(STREAM_QUEUE);
    let state = engine.replication();
    let wal = state.as_ref().and_then(|s| s.wal());
    let hub = Arc::clone(&plan.handle.subscription_hub);
    // Register as an attached subscriber and (for a fresh live-only
    // attach) capture the cursor atomically under the table commit
    // lock — the same lock standalone writers hold across their
    // subscriber check, visibility publish and tick feed. A writer
    // that observed zero subscribers is thus serialized entirely
    // before this attach (its rows are visible and its seq already
    // advanced inside the visibility publish, so the captured cursor
    // covers them: they are in this subscriber's baseline) or after
    // it (the writer observes ≥1 and ticks every commit). The guard
    // lives in the producer task below.
    let subscriber_guard = {
        let _commit = plan.handle.commit_guard();
        let guard = hub.register_subscriber();
        if plan.live_only && plan.fresh_cursor {
            cursor = (plan.handle.publish_seq(), 0);
        }
        guard
    };
    let start_cursor = cursor;
    let hub_notify = hub.notify();
    let wal_notify = wal.as_ref().map(|w| w.append_notify());
    let limits = SubLimits {
        max_producers: limits.max_producers,
        lag_seq: limits.lag_seq,
        lag_secs: limits.lag_secs,
    };

    let engine = Arc::clone(&engine);
    tokio::spawn(async move {
        let _permit = permit;
        // Held until the producer exits: standalone writers decode and
        // retain live rows only while this registration is present.
        let _subscriber_guard = subscriber_guard;
        // The durable cursor is a local so it can be advanced while `plan`
        // is borrowed immutably for projection/encoding.
        let mut cursor = cursor;
        // An explicit (seq, 0) cursor still owes the whole record at `seq`;
        // the internal (seq, 0) written after a full record does not. Only
        // the first scan treats `seq` as included, then it is normalised to
        // the internal "consumed through seq" meaning.
        let mut first_inclusive = plan.explicit_first_ordinal;
        let mut tick = interval(WAKE_TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut prefix = copy_out_initial_prefix(&plan.copy_spec, &plan.defs);
        // The PGCOPY header is moved into the first encoded chunk. If that
        // chunk is dropped by a cut-off before it reaches the socket, the
        // header must be regenerated for the in-band control row.
        let mut header_sent = false;
        let mut end = false;
        let mut lagging_since: Option<Instant> = None;
        let started = Instant::now();
        // WAL replacement (snapshot install / reset_to) shrinks
        // last_seq under a live producer: that is a divergent log,
        // not a cursor that can ever be satisfied — fail loudly.
        let mut prev_last_seq: u64 = wal.as_ref().map_or(0, |w| w.last_seq());

        while !end {
            if token.is_cancelled() {
                break;
            }
            // REVOKE/role DDL must also terminate an idle feed: check on
            // every wakeup (catalog version gate is one load when
            // unchanged).
            if let Err(e) = plan.check_auth() {
                send_error(&tx, &e).await;
                break;
            }
            // WAL compaction can overtake a live cursor between wakeups.
            // Never park forever or skip its missing commits: surface the
            // same clear failure as a stale cursor at connect time.
            if !plan.live_only {
                if let Some(wal) = wal.as_ref() {
                    let cur_last = wal.last_seq();
                    if cur_last < prev_last_seq {
                        let e = Error::Unsupported(format!(
                            "SUBSCRIBE WAL was replaced underneath cursor (seq {}, ordinal {}): \
                             last_seq shrank from {prev_last_seq} to {cur_last} (snapshot install \
                             or WAL reset); refusing to mix divergent logs — rebaseline with a \
                             fresh COPY (SELECT ...) TO STDOUT and resubscribe",
                            cursor.0, cursor.1
                        ));
                        send_error(&tx, &e).await;
                        break;
                    }
                    prev_last_seq = cur_last;
                    let first_seq = wal.first_seq();
                    if cursor_compacted(cursor, first_seq) {
                        let e = cursor_compacted_error(cursor, first_seq);
                        send_error(&tx, &e).await;
                        break;
                    }
                }
            }
            if !plan.live_only {
                if let (Some(wal), Some(state)) = (wal.as_ref(), state.as_ref()) {
                    let cap = state.applied_seq().min(wal.last_seq());
                    let from = if cursor.1 > 0 || first_inclusive {
                        cursor.0
                    } else {
                        cursor.0.saturating_add(1)
                    };
                    if from <= cap {
                        let records = match wal.read_from(from.saturating_sub(1), WAL_SCAN_RECORDS)
                        {
                            Ok(r) => r,
                            Err(e) => {
                                send_error(&tx, &e).await;
                                break;
                            }
                        };
                        'records: for record in records {
                            if record.seq > cap {
                                break;
                            }
                            let skip = if record.seq == cursor.0 { cursor.1 } else { 0 };
                            // Resume ordinal beyond this commit's rows means
                            // the cursor belongs to a different log epoch
                            // (ordinal == total is the legitimate boundary).
                            let total = record_row_total(&record, &plan);
                            if skip > total {
                                send_error(&tx, &ordinal_overflow_error(record.seq, skip, total))
                                    .await;
                                end = true;
                                break;
                            }
                            let entries: Vec<&RecordKind> = match &record.kind {
                                RecordKind::Batch { entries } => entries.iter().collect(),
                                other => vec![other],
                            };
                            let mut ordinal: u64 = 0;
                            let mut emitted: Vec<Emitted> = Vec::new();
                            let mut record_failed = false;
                            for entry in entries {
                                if end {
                                    break;
                                }
                                if let RecordKind::TxCommit {
                                    txid,
                                    table: t,
                                    partitions,
                                    ..
                                } = entry
                                {
                                    if !plan.matches(t, record.seq) {
                                        continue;
                                    }
                                    // Flush preceding entries first: log order
                                    // is delivery order, and a TxCommit inside
                                    // a Batch must stream AT its position
                                    // (entries after it are not skipped).
                                    if !emitted.is_empty() {
                                        let outcome = flush_emitted(
                                            &emitted,
                                            record.seq,
                                            &plan,
                                            &tx,
                                            &mut cursor,
                                            &mut prefix,
                                            &mut header_sent,
                                            &plan.handle,
                                            &limits,
                                            &started,
                                            &mut lagging_since,
                                            &token,
                                        )
                                        .await;
                                        emitted.clear();
                                        if !matches!(outcome, SendOutcome::Sent) {
                                            record_failed = true;
                                            break;
                                        }
                                    }
                                    let expected: u64 =
                                        partitions.iter().map(|p| p.row_count).sum();
                                    let skip_local = skip.saturating_sub(ordinal);
                                    let outcome = emit_tx_commit(
                                        wal,
                                        *txid,
                                        record.seq,
                                        expected,
                                        skip_local,
                                        ordinal,
                                        &plan,
                                        &tx,
                                        &mut cursor,
                                        &mut prefix,
                                        &mut header_sent,
                                        &plan.handle,
                                        &limits,
                                        &started,
                                        &mut lagging_since,
                                        &token,
                                    )
                                    .await;
                                    if !matches!(outcome, SendOutcome::Sent) {
                                        record_failed = true;
                                        break;
                                    }
                                    ordinal += expected;
                                    continue;
                                }
                                if let Err(e) = decode_entry(
                                    entry,
                                    record.seq,
                                    &plan,
                                    &mut ordinal,
                                    skip,
                                    &mut emitted,
                                    &mut end,
                                ) {
                                    send_error(&tx, &e).await;
                                    record_failed = true;
                                    break;
                                }
                            }
                            if record_failed {
                                end = true;
                                break 'records;
                            }
                            if !emitted.is_empty() {
                                let outcome = flush_emitted(
                                    &emitted,
                                    record.seq,
                                    &plan,
                                    &tx,
                                    &mut cursor,
                                    &mut prefix,
                                    &mut header_sent,
                                    &plan.handle,
                                    &limits,
                                    &started,
                                    &mut lagging_since,
                                    &token,
                                )
                                .await;
                                if !matches!(outcome, SendOutcome::Sent) {
                                    end = true;
                                    break 'records;
                                }
                            }
                            // Whole record consumed (including a mid-tick
                            // resume that owed nothing new): mark `(seq, 0)`
                            // so the next drain starts at seq+1.
                            cursor = (record.seq, 0);
                            if end {
                                break 'records;
                            }
                        }
                    }
                }
            } else {
                // Live-only (no WAL): ring eviction is unrecoverable, so a
                // cursor behind an evicted tick it still owes is a clear
                // error, never a silent skip.
                let evicted = hub.last_evicted_seq();
                let gap = evicted > cursor.0
                    || ((cursor.1 > 0 || first_inclusive) && evicted == cursor.0 && evicted != 0);
                if gap {
                    let e = Error::Unsupported(format!(
                        "SUBSCRIBE live cursor (seq {}, ordinal {}) fell out of the in-memory \
                         ring (ticks up to seq {evicted} evicted) and this engine has no WAL \
                         to replay from; rebaseline with a fresh COPY (SELECT ...) TO STDOUT \
                         and resubscribe; refusing to skip rows silently",
                        cursor.0, cursor.1
                    ));
                    send_error(&tx, &e).await;
                    break;
                }
                let ticks = hub.live_since_cursor(cursor, WAL_SCAN_RECORDS, first_inclusive);
                let n_ticks = ticks.len();
                for t in ticks {
                    let Some(rows) = t.rows.clone() else {
                        // A seq-only tick on a no-WAL engine carries no rows
                        // to deliver: surface it instead of skipping.
                        let e = Error::Unsupported(format!(
                            "SUBSCRIBE live tick at seq {} was not retained for this no-WAL \
                             feed (no subscriber was attached when it committed, or it \
                             landed before this attach completed) and this engine has no \
                             WAL to re-read it from; rebaseline with a fresh COPY \
                             (SELECT ...) TO STDOUT and resubscribe",
                            t.seq
                        ));
                        send_error(&tx, &e).await;
                        end = true;
                        break;
                    };
                    let skip = if t.seq == cursor.0 { cursor.1 } else { 0 };
                    match t.kind {
                        TickKind::Overflow => {
                            // Standalone COPY committed intact but past
                            // the retention caps: never a partial feed.
                            let e = Error::Unsupported(format!(
                                "SUBSCRIBE live tick at seq {} exceeded the standalone COPY \
                                 retention cap ({} rows / {} bytes); the COPY committed \
                                 unchanged but its rows were not retained for this no-WAL \
                                 feed — rebaseline with a fresh COPY (SELECT ...) TO STDOUT \
                                 and resubscribe",
                                t.seq,
                                crate::sql::subscription::LIVE_COPY_MAX_ROWS,
                                crate::sql::subscription::LIVE_COPY_MAX_BYTES,
                            ));
                            send_error(&tx, &e).await;
                            end = true;
                            break;
                        }
                        TickKind::Rows => {
                            let total = rows.len() as u64;
                            if skip > total {
                                send_error(&tx, &ordinal_overflow_error(t.seq, skip, total)).await;
                                end = true;
                                break;
                            }
                            let mut emitted = Vec::new();
                            for r in rows.iter() {
                                if r.ordinal < skip {
                                    continue;
                                }
                                if let Some(projected) = project_row(&r.values, &plan) {
                                    emitted.push((t.seq, r.ordinal, 'I', None, projected));
                                }
                            }
                            if !emitted.is_empty() {
                                let outcome = flush_emitted(
                                    &emitted,
                                    t.seq,
                                    &plan,
                                    &tx,
                                    &mut cursor,
                                    &mut prefix,
                                    &mut header_sent,
                                    &plan.handle,
                                    &limits,
                                    &started,
                                    &mut lagging_since,
                                    &token,
                                )
                                .await;
                                if !matches!(outcome, SendOutcome::Sent) {
                                    end = true;
                                    break;
                                }
                            }
                        }
                        TickKind::Delete | TickKind::Update => {
                            if skip > 1 {
                                send_error(&tx, &ordinal_overflow_error(t.seq, skip, 1)).await;
                                end = true;
                                break;
                            }
                            if skip == 0 {
                                let emitted = vec![(
                                    t.seq,
                                    0u64,
                                    'D',
                                    Some(format!("rebase:{}:{}", plan.table, t.seq)),
                                    vec![Value::Null; plan.targets.len()],
                                )];
                                let outcome = flush_emitted(
                                    &emitted,
                                    t.seq,
                                    &plan,
                                    &tx,
                                    &mut cursor,
                                    &mut prefix,
                                    &mut header_sent,
                                    &plan.handle,
                                    &limits,
                                    &started,
                                    &mut lagging_since,
                                    &token,
                                )
                                .await;
                                if !matches!(outcome, SendOutcome::Sent) {
                                    end = true;
                                    break;
                                }
                            }
                        }
                        TickKind::Invalidated => {
                            if skip > 1 {
                                send_error(&tx, &ordinal_overflow_error(t.seq, skip, 1)).await;
                                end = true;
                                break;
                            }
                            if skip == 0 {
                                let emitted = vec![(
                                    t.seq,
                                    0u64,
                                    'X',
                                    Some(format!("invalidated:schema-change:{}", t.seq)),
                                    vec![Value::Null; plan.targets.len()],
                                )];
                                let outcome = flush_emitted(
                                    &emitted,
                                    t.seq,
                                    &plan,
                                    &tx,
                                    &mut cursor,
                                    &mut prefix,
                                    &mut header_sent,
                                    &plan.handle,
                                    &limits,
                                    &started,
                                    &mut lagging_since,
                                    &token,
                                )
                                .await;
                                if !matches!(outcome, SendOutcome::Sent) {
                                    end = true;
                                    break;
                                }
                            }
                            cursor = (t.seq, 0);
                            end = true;
                            break;
                        }
                    }
                    cursor = (t.seq, 0);
                    if end {
                        break;
                    }
                }
                // In-memory mode has no WAL records to carry an
                // invalidation: an ALTER/DROP/RENAME swap replaces (or
                // removes) the catalog handle, and feeds into the old
                // hub simply stop. Without this check the stream would
                // hang forever — no rows, no control row, no end.
                // Drain first (only conclude when the ring slice was
                // exhausted), then emit the same X control row the WAL
                // path emits at the schema-change record and end.
                if !end && n_ticks < WAL_SCAN_RECORDS {
                    let superseded = !matches!(
                        engine.lookup_table(&plan.table),
                        Ok(h) if Arc::ptr_eq(&h, &plan.handle)
                    );
                    if superseded {
                        let emitted = vec![(
                            cursor.0,
                            0,
                            'X',
                            Some(format!("invalidated:schema-change:{}", cursor.0)),
                            vec![Value::Null; plan.targets.len()],
                        )];
                        let _ = flush_emitted(
                            &emitted,
                            cursor.0,
                            &plan,
                            &tx,
                            &mut cursor,
                            &mut prefix,
                            &mut header_sent,
                            &plan.handle,
                            &limits,
                            &started,
                            &mut lagging_since,
                            &token,
                        )
                        .await;
                        end = true;
                    }
                }
            }
            // The explicit cursor's first record has now been considered;
            // (seq, 0) resumes its normal internal meaning "consumed through
            // seq" on every later drain.
            first_inclusive = false;

            if end || token.is_cancelled() {
                break;
            }

            let hub_wait = hub_notify.notified();
            let wal_wait = wal_notify.as_ref().map(|n| n.notified());
            tokio::select! {
                _ = tick.tick() => {}
                _ = hub_wait => {}
                _ = async {
                    match wal_wait {
                        Some(w) => w.await,
                        None => std::future::pending::<()>().await,
                    }
                } => {}
            }
        }
        if !prefix.is_empty() {
            let _ = tx.send(Ok(vec![prefix])).await;
        }
    });

    Ok(Some((
        SubscriptionBody {
            rx: Some(rx),
            batch: Vec::new().into_iter(),
            arming: Some(arming),
        },
        start_cursor.0,
        ncols,
        format_code,
    )))
}

async fn send_chunk(
    tx: &mpsc::Sender<PgWireResult<Vec<Vec<u8>>>>,
    item: PgWireResult<Vec<Vec<u8>>>,
    token: &CancelToken,
    cursor: &mut (u64, u64),
    handle: &TableHandle,
    limits: &SubLimits,
    started: &Instant,
    lagging_since: &mut Option<Instant>,
) -> SendOutcome {
    let mut slot = Some(item);
    loop {
        if token.is_cancelled() {
            return SendOutcome::Stop;
        }
        if check_lag(handle, cursor.0, limits, started, lagging_since) {
            return SendOutcome::Cutoff;
        }
        match tx.try_send(slot.take().expect("send value")) {
            Ok(()) => return SendOutcome::Sent,
            Err(mpsc::error::TrySendError::Full(v)) => {
                slot = Some(v);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => return SendOutcome::Stop,
        }
    }
}

fn check_lag(
    handle: &TableHandle,
    cursor_seq: u64,
    limits: &SubLimits,
    _started: &Instant,
    lagging_since: &mut Option<Instant>,
) -> bool {
    let published = handle.publish_seq();
    let seq_lag = published.saturating_sub(cursor_seq);
    if seq_lag > limits.lag_seq {
        return true;
    }
    if seq_lag > 0 {
        if lagging_since.is_none() {
            *lagging_since = Some(Instant::now());
        } else if lagging_since.is_some_and(|t| t.elapsed() >= Duration::from_secs(limits.lag_secs))
        {
            return true;
        }
    } else {
        *lagging_since = None;
    }
    false
}

async fn emit_cutoff(
    tx: &mpsc::Sender<PgWireResult<Vec<Vec<u8>>>>,
    plan: &Plan,
    cursor: (u64, u64),
    prefix: &mut Vec<u8>,
    token: &CancelToken,
) {
    let emitted: Vec<Emitted> = vec![(
        cursor.0,
        0,
        'X',
        Some(format!("SUBSCRIBE lagged at seq {}", cursor.0)),
        vec![Value::Null; plan.targets.len()],
    )];
    if let Ok(chunks) = encode_emitted(
        &plan.copy_spec,
        &plan.defs,
        &plan.types,
        prefix,
        &emitted,
        token,
    ) {
        for chunk in chunks {
            // Best-effort: a client that never reads has a full channel;
            // we must not park the producer there. It reconnects from its
            // durable cursor either way.
            if let Err(mpsc::error::TrySendError::Closed(_)) = tx.try_send(Ok(vec![chunk])) {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projection_and_sym_filter_parse() {
        let schema = vec![
            ColumnDef {
                name: "sym".into(),
                ty: ColumnType::Symbol,
                id: 0,
                default: None,
                typmod: -1,
            },
            ColumnDef {
                name: "px".into(),
                ty: ColumnType::Float,
                id: 1,
                default: None,
                typmod: -1,
            },
        ];
        assert_eq!(
            parse_projection("SELECT sym, px FROM trades WHERE sym IN ('A','C')"),
            Some(vec!["sym".into(), "px".into()])
        );
        let col = |name: &str| Expr::Column {
            idx: 0,
            name: name.into(),
            ty: SqlType::Text,
        };
        let lit = |s: &str| Expr::Literal(Value::Text(s.into()));
        let in_expr = Expr::InList {
            expr: Box::new(col("sym")),
            list: vec![lit("A"), lit("C")],
            negated: false,
        };
        let filters = extract_sym_filters(&in_expr, &schema).expect("filter");
        assert_eq!(filters.len(), 1);
        let (idx, vals) = &filters[0];
        assert_eq!(*idx, 0);
        assert!(vals.contains("A") && vals.contains("C") && !vals.contains("B"));

        // Eq conjuncts accumulate; unsupported shapes error clearly.
        let eq = Expr::Binary {
            op: BinaryOp::Eq,
            left: Box::new(col("sym")),
            right: Box::new(lit("B")),
            ty: SqlType::Bool,
        };
        let both = Expr::Binary {
            op: BinaryOp::And,
            left: Box::new(in_expr.clone()),
            right: Box::new(eq),
            ty: SqlType::Bool,
        };
        assert_eq!(extract_sym_filters(&both, &schema).expect("and").len(), 2);
        let or = Expr::Binary {
            op: BinaryOp::Or,
            left: Box::new(in_expr.clone()),
            right: Box::new(Expr::Literal(Value::Bool(true))),
            ty: SqlType::Bool,
        };
        assert!(extract_sym_filters(&or, &schema).is_err());
        let gt = Expr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(col("px")),
            right: Box::new(Expr::Literal(Value::Float(1.0))),
            ty: SqlType::Bool,
        };
        assert!(extract_sym_filters(&gt, &schema).is_err());
    }

    #[test]
    fn pack_counts_sum_to_rows() {
        let chunks: Vec<Vec<u8>> = (0..600).map(|i| vec![i as u8; 4]).collect();
        let packed = pack_copy_data_counts(chunks);
        assert_eq!(packed.iter().map(|(_, n)| *n).sum::<usize>(), 600);
        assert_eq!(packed.len(), 3);
    }

    #[test]
    fn cursor_compacted_detects_retention_gaps() {
        // No compaction: every cursor is safe.
        assert!(!cursor_compacted((0, 0), 1));
        assert!(!cursor_compacted((50, 7), 1));
        // (first_seq - 1, 0) means "resume at first_seq": safe.
        assert!(!cursor_compacted((99, 0), 100));
        // A partial ordinal on the last retained-minus-one record still
        // owes rows from a compacted record: unsafe.
        assert!(cursor_compacted((99, 3), 100));
        // Anything older than first_seq - 1 is a real gap.
        assert!(cursor_compacted((98, 0), 100));
        assert!(cursor_compacted((1, 0), 100));
        // A cursor on the first retained seq is safe.
        assert!(!cursor_compacted((100, 0), 100));
    }

    #[test]
    fn pack_copy_data_preserves_rows_and_bounds_frames() {
        let chunks: Vec<Vec<u8>> = (0..SUB_BATCH_ROWS * 2 + 5)
            .map(|i| vec![i as u8; 4])
            .collect();
        let flat: Vec<u8> = chunks.iter().flatten().copied().collect();
        let packed = pack_copy_data(chunks);
        // Row boundaries are irrelevant on the wire, but no byte may be
        // lost or reordered, and each frame is bounded.
        let rebuilt: Vec<u8> = packed.iter().flatten().copied().collect();
        assert_eq!(rebuilt, flat);
        assert_eq!(packed.len(), 3);
        assert!(packed.iter().all(|p| p.len() <= SUB_BATCH_BYTES));
        assert_eq!(packed[0].len(), SUB_BATCH_ROWS * 4);
        // Small feeds are not delayed: one frame per commit.
        assert_eq!(pack_copy_data(vec![vec![1], vec![2]]).len(), 1);
        assert_eq!(pack_copy_data(vec![vec![9]]), vec![vec![9]]);
        assert!(pack_copy_data(Vec::new()).is_empty());
    }
}
