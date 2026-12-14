//! Long-lived `COPY … WITH (SUBSCRIBE)` producer (PUBSUB design §5.3).
//!
//! The producer is a bounded async task (never a parked blocking-pool
//! thread on a full channel). It follows committed rows from a durable
//! `(seq, ordinal)` cursor: hub notifications wake it, the WAL is the
//! authoritative source of row values, and it sleeps on the WAL append
//! notification when caught up. A bounded channel applies backpressure to
//! the client socket only; a lagging subscriber is cut off with a clean
//! end-of-COPY (an in-band `X` control row carries the Notice text — see
//! the design correction in docs/design/PUBSUB.md) rather than ever
//! stalling a writer.

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::Stream;
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::copy::CopyData;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tokio::time::interval;

use super::copy::{copy_out_initial_prefix, encode_copy_out_stream_chunk, CopySpec};
use super::{map_engine_error, QueryCancel};
use crate::repl::{LogRecord, RecordKind};
use crate::sql::subscription::columns_to_rows;
use crate::sql::value::SqlType;
use crate::sql::TableHandle;
use crate::types::{ColumnDef, ColumnType};
use crate::{CancelToken, Engine, Error, Result, ResultSet, Value};

/// Channel depth (PUBSUB design §7: reuse `STREAM_QUEUE`).
const STREAM_QUEUE: usize = 8;
/// WAL records read per scan step (`net.rs:965` precedent).
const WAL_SCAN_RECORDS: usize = 128;
/// Fallback wake tick. `Notify` wakeups are the fast path; this guarantees
/// a lost/coalesced notification never leaves a subscription asleep.
const WAKE_TICK: Duration = Duration::from_millis(50);
/// Stitch-buffer cap (PUBSUB design §8: TX_CHUNK_MAX_PAYLOAD × clients).
const STITCH_MAX_ROWS: usize = 1_000_000;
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
fn pack_copy_data(chunks: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    if chunks.len() <= 1 {
        return chunks;
    }
    let mut out = Vec::new();
    let mut cur = Vec::new();
    let mut rows = 0;
    for chunk in chunks {
        if rows > 0 && (rows >= SUB_BATCH_ROWS || cur.len() + chunk.len() > SUB_BATCH_BYTES) {
            out.push(std::mem::take(&mut cur));
            rows = 0;
        }
        cur.extend_from_slice(&chunk);
        rows += 1;
    }
    if !cur.is_empty() {
        out.push(cur);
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
        // Disarming releases the cancel watcher and (by dropping the
        // receiver) lets the producer observe `Closed` and free its
        // permit. No server-side subscription state is left behind.
        if let Some(arming) = self.arming.take() {
            arming.abort();
        }
    }
}

/// What the producer needs to decode, filter and project commits.
struct Plan {
    handle: Arc<TableHandle>,
    table: String,
    sym_filter: Option<(usize, HashSet<String>)>,
    targets: Vec<usize>,
    copy_spec: CopySpec,
    defs: Vec<ColumnDef>,
    types: Vec<SqlType>,
    cursor: (u64, u64),
    in_memory: bool,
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

fn last_ident(head: &str) -> String {
    head.trim_end()
        .rsplit(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .find(|s| !s.is_empty())
        .unwrap_or(head.trim_end())
        .to_ascii_lowercase()
}

/// Extract `WHERE <sym> IN ('A','B')` or `<sym> = 'A'`.
fn parse_sym_filter(sql: &str, schema: &[ColumnDef]) -> Option<(usize, HashSet<String>)> {
    // Keywords/column names are matched case-insensitively, but literal
    // values must keep their original case: SYMBOL equality is exact.
    // `lower` is a 1:1 ASCII mapping so byte offsets align with `sql`.
    let lower = sql.to_ascii_lowercase();
    let where_at = lower.find("where")? + "where".len();
    let lower_rest = &lower[where_at..];
    let rest = &sql[where_at..];
    let (name, values) = if let Some(in_at) = lower_rest.find(" in ") {
        let name = last_ident(&lower_rest[..in_at]);
        let after = &rest[in_at + 4..];
        let mut values = HashSet::new();
        if let Some(open) = after.find('(') {
            let inner = &after[open + 1..];
            if let Some(close) = inner.find(')') {
                let mut cur = &inner[..close];
                while let Some(q) = cur.find('\'') {
                    cur = &cur[q + 1..];
                    if let Some(end) = cur.find('\'') {
                        values.insert(cur[..end].to_string());
                        cur = &cur[end + 1..];
                    } else {
                        break;
                    }
                }
            }
        }
        (name, values)
    } else {
        let eq_at = lower_rest.find(" = ")?;
        let name = last_ident(&lower_rest[..eq_at]);
        let mut values = HashSet::new();
        let after = &rest[eq_at + 3..];
        if let Some(q) = after.find('\'') {
            let inner = &after[q + 1..];
            if let Some(end) = inner.find('\'') {
                values.insert(inner[..end].to_string());
            }
        }
        (name, values)
    };
    if values.is_empty() {
        return None;
    }
    let idx = schema
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(&name))?;
    Some((idx, values))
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

fn planned_and_validated(engine: &Arc<Engine>, sql: &str) -> Result<String> {
    let (stmt, extras) = engine.parse_one(sql)?;
    let ts = Arc::new(std::sync::Mutex::new(crate::sql::ts_syntax::TsCursor::new(
        extras,
    )));
    let plan = crate::sql::plan::plan_statement(engine, &stmt, ts.clone())?;
    crate::sql::ts_syntax::lock_cursor(&ts).finish()?;
    match plan {
        crate::sql::plan::LogicalPlan::Select(qp) => match *qp {
            crate::sql::plan::QueryPlan::Select(sel)
                if crate::sql::exec::CopyOutScanner::supports(&sel) =>
            {
                sel.table.clone().ok_or_else(|| {
                    Error::Unsupported("SUBSCRIBE requires a single-table SELECT".into())
                })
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

fn build_plan(engine: &Arc<Engine>, spec: CopySpec) -> Result<Plan> {
    let sub = spec.subscribe.expect("subscription spec");
    let (sql, explicit_columns) = match spec.query.as_deref() {
        Some(q) => (q.to_string(), parse_projection(q)),
        None => (String::new(), spec.columns.as_deref().map(|c| c.to_vec())),
    };
    let table = if spec.query.is_some() {
        planned_and_validated(engine, &sql)?
    } else {
        spec.table.clone()
    };
    if table.is_empty() {
        return Err(Error::Unsupported("SUBSCRIBE requires a table".into()));
    }
    let handle = engine.lookup_table(&table)?;
    let in_memory = handle.is_in_memory();
    let schema = handle.schema().to_vec();
    let targets = crate::sql::exec::resolve_target_indexes(&schema, explicit_columns.as_deref())?;
    let target_defs: Vec<ColumnDef> = targets.iter().map(|&i| schema[i].clone()).collect();
    let sym_filter = if sql.is_empty() {
        None
    } else {
        parse_sym_filter(&sql, &schema)
    };
    let defs = envelope_defs(&target_defs);
    let types = envelope_types(&defs);
    let cursor = match sub.from_seq {
        Some(s) => (s, sub.from_ordinal),
        None => (handle.publish_seq(), 0),
    };
    Ok(Plan {
        handle,
        table,
        sym_filter,
        targets,
        copy_spec: spec,
        defs,
        types,
        cursor,
        in_memory,
    })
}

// ---------------------------------------------------------------------------
// WAL decoding
// ---------------------------------------------------------------------------

fn emit_one(
    row: Vec<Value>,
    plan: &Plan,
    seq: u64,
    ordinal: &mut u64,
    skip_below: u64,
    out: &mut Vec<Emitted>,
) {
    if let Some((idx, allowed)) = &plan.sym_filter {
        let keep = row
            .get(*idx)
            .and_then(|v| v.to_text())
            .is_some_and(|s| allowed.contains(&s));
        if !keep {
            return;
        }
    }
    let o = *ordinal;
    *ordinal += 1;
    if o < skip_below {
        return;
    }
    let projected = plan
        .targets
        .iter()
        .map(|&i| row.get(i).cloned().unwrap_or(Value::Null))
        .collect();
    out.push((seq, o, 'I', None, projected));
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

#[allow(clippy::too_many_arguments)]
fn decode_record(
    record: &LogRecord,
    plan: &Plan,
    ordinal: &mut u64,
    skip_below: u64,
    out: &mut Vec<Emitted>,
    stitches: &mut HashMap<u64, Vec<Vec<Value>>>,
    end: &mut bool,
) {
    let seq = record.seq;
    let entries: Vec<&RecordKind> = match &record.kind {
        RecordKind::Batch { entries } => entries.iter().collect(),
        other => vec![other],
    };
    for entry in entries {
        match entry {
            RecordKind::Append { table, columns, .. } => {
                if table.eq_ignore_ascii_case(&plan.table) {
                    for row in columns_to_rows(columns) {
                        emit_one(row, plan, seq, ordinal, skip_below, out);
                    }
                }
            }
            RecordKind::TxChunk {
                txid, partitions, ..
            } => {
                let buf = stitches.entry(*txid).or_default();
                if buf.len() < STITCH_MAX_ROWS {
                    for part in partitions {
                        let rows = columns_to_rows(&part.columns);
                        let room = STITCH_MAX_ROWS.saturating_sub(buf.len());
                        buf.extend(rows.into_iter().take(room));
                    }
                }
            }
            RecordKind::TxCommit { txid, table, .. } => {
                if !table.eq_ignore_ascii_case(&plan.table) {
                    continue;
                }
                if let Some(rows) = stitches.remove(txid) {
                    for row in rows {
                        emit_one(row, plan, seq, ordinal, skip_below, out);
                    }
                } else {
                    emit_control(
                        'X',
                        format!("rebase:{table}:{seq}"),
                        plan,
                        seq,
                        ordinal,
                        skip_below,
                        out,
                    );
                }
            }
            RecordKind::TxAbort { txid } => {
                stitches.remove(txid);
            }
            RecordKind::DeleteCommit { table, .. } => {
                if table.eq_ignore_ascii_case(&plan.table) {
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
            RecordKind::AlterTable { table, .. }
            | RecordKind::RenameTable {
                old_name: table, ..
            }
            | RecordKind::DropTable { name: table }
                if table.eq_ignore_ascii_case(&plan.table) =>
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
            _ => {}
        }
    }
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
    encode_copy_out_stream_chunk(spec, defs, &rs, prefix, Some(token))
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
) -> Result<Option<(SubscriptionBody, u64, usize, i8)>> {
    let Some(permit) = try_producer_permit(limits) else {
        return Ok(None);
    };
    let mut plan = build_plan(&engine, spec)?;

    // A resume cursor that pre-dates WAL retention cannot be honoured:
    // the commits it still owes are gone. Do NOT substitute the current
    // snapshot here — that silently skips rows and breaks exactly-once.
    // Fail with a clear, non-success error so the client must re-scan and
    // resubscribe from a valid position (PUBSUB design §6.3).
    if let Some(wal) = engine.replication().and_then(|s| s.wal()) {
        let first_seq = wal.first_seq();
        if cursor_compacted(plan.cursor, first_seq) {
            return Err(cursor_compacted_error(plan.cursor, first_seq));
        }
    }

    let start_cursor = plan.cursor;
    let ncols = plan.defs.len();
    let format_code = plan.copy_spec.format.wire_code();
    let token = arming.token.clone();
    let (tx, rx) = mpsc::channel(STREAM_QUEUE);
    let state = engine.replication();
    let wal = state.as_ref().and_then(|s| s.wal());
    let hub = Arc::clone(&plan.handle.subscription_hub);
    let hub_notify = hub.notify();
    let wal_notify = wal.as_ref().map(|w| w.append_notify());
    let limits = SubLimits {
        max_producers: limits.max_producers,
        lag_seq: limits.lag_seq,
        lag_secs: limits.lag_secs,
    };

    tokio::spawn(async move {
        let _permit = permit;
        let mut tick = interval(WAKE_TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut stitches: HashMap<u64, Vec<Vec<Value>>> = HashMap::new();
        let mut prefix = copy_out_initial_prefix(&plan.copy_spec, &plan.defs);
        // The PGCOPY header is moved into the first encoded chunk. If that
        // chunk is dropped by a cut-off before it reaches the socket, the
        // header must be regenerated for the in-band control row.
        let mut header_sent = false;
        let mut end = false;
        let mut lagging_since: Option<Instant> = None;
        let started = Instant::now();

        while !end {
            if token.is_cancelled() {
                break;
            }
            // WAL compaction can overtake a live cursor between wakeups.
            // Never park forever or skip its missing commits: surface the
            // same clear failure as a stale cursor at connect time.
            if !plan.in_memory {
                if let Some(wal) = wal.as_ref() {
                    let first_seq = wal.first_seq();
                    if cursor_compacted(plan.cursor, first_seq) {
                        let e = cursor_compacted_error(plan.cursor, first_seq);
                        let _ = tx
                            .send(Err(PgWireError::UserError(Box::new(map_engine_error(&e)))))
                            .await;
                        break;
                    }
                }
            }
            if !plan.in_memory {
                if let (Some(wal), Some(state)) = (wal.as_ref(), state.as_ref()) {
                    let cap = state.applied_seq().min(wal.last_seq());
                    let from = if plan.cursor.1 > 0 {
                        plan.cursor.0
                    } else {
                        plan.cursor.0.saturating_add(1)
                    };
                    if from <= cap {
                        let records = match wal.read_from(from.saturating_sub(1), WAL_SCAN_RECORDS)
                        {
                            Ok(r) => r,
                            Err(e) => {
                                let _ = tx
                                    .send(Err(PgWireError::UserError(Box::new(map_engine_error(
                                        &e,
                                    )))))
                                    .await;
                                break;
                            }
                        };
                        for record in records {
                            if record.seq > cap {
                                break;
                            }
                            let skip = if record.seq == plan.cursor.0 {
                                plan.cursor.1
                            } else {
                                0
                            };
                            // Re-decode the whole (immutable) record so every
                            // row keeps its original ordinal, then drop the
                            // prefix already delivered on a prior connection.
                            let mut ordinal = 0;
                            let mut emitted = Vec::new();
                            decode_record(
                                &record,
                                &plan,
                                &mut ordinal,
                                skip,
                                &mut emitted,
                                &mut stitches,
                                &mut end,
                            );
                            if !emitted.is_empty() {
                                match encode_emitted(
                                    &plan.copy_spec,
                                    &plan.defs,
                                    &plan.types,
                                    &mut prefix,
                                    &emitted,
                                    &token,
                                ) {
                                    Ok(chunks) => {
                                        for chunk in pack_copy_data(chunks) {
                                            match send_chunk(
                                                &tx,
                                                Ok(vec![chunk]),
                                                &token,
                                                &mut plan.cursor,
                                                &plan.handle,
                                                &limits,
                                                &started,
                                                &mut lagging_since,
                                            )
                                            .await
                                            {
                                                SendOutcome::Sent => {
                                                    header_sent = true;
                                                }
                                                SendOutcome::Cutoff => {
                                                    if !header_sent && prefix.is_empty() {
                                                        prefix = copy_out_initial_prefix(
                                                            &plan.copy_spec,
                                                            &plan.defs,
                                                        );
                                                    }
                                                    emit_cutoff(&tx, &plan, &mut prefix, &token)
                                                        .await;
                                                    end = true;
                                                    break;
                                                }
                                                SendOutcome::Stop => {
                                                    end = true;
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                    Err(e) => {
                                        let _ = tx
                                            .send(Err(PgWireError::UserError(Box::new(
                                                map_engine_error(&e),
                                            ))))
                                            .await;
                                        end = true;
                                        break;
                                    }
                                }
                            }
                            // A re-read that yields nothing new means this seq
                            // was fully consumed before the disconnect. Mark it
                            // fully consumed as `(seq, 0)` so the next drain
                            // starts at seq+1 (cursor.0 is the last seq fully
                            // accepted) rather than re-polling it on every
                            // wake tick — or, worse, skipping the next seq.
                            plan.cursor = if skip > 0 && emitted.is_empty() {
                                (record.seq, 0)
                            } else {
                                (record.seq, ordinal)
                            };
                            if end {
                                break;
                            }
                        }
                    }
                }
            } else {
                let ticks = hub.live_since(plan.cursor.0, WAL_SCAN_RECORDS);
                for t in ticks {
                    if let Some(rows) = t.rows {
                        let mut emitted = Vec::new();
                        for r in rows.iter() {
                            let keep = plan.sym_filter.as_ref().is_none_or(|(idx, allowed)| {
                                r.values
                                    .get(*idx)
                                    .and_then(|v| v.to_text())
                                    .is_some_and(|s| allowed.contains(&s))
                            });
                            if keep {
                                let projected = plan
                                    .targets
                                    .iter()
                                    .map(|&i| r.values.get(i).cloned().unwrap_or(Value::Null))
                                    .collect();
                                emitted.push((t.seq, r.ordinal, 'I', None, projected));
                            }
                        }
                        if !emitted.is_empty() {
                            if let Ok(chunks) = encode_emitted(
                                &plan.copy_spec,
                                &plan.defs,
                                &plan.types,
                                &mut prefix,
                                &emitted,
                                &token,
                            ) {
                                for chunk in pack_copy_data(chunks) {
                                    match send_chunk(
                                        &tx,
                                        Ok(vec![chunk]),
                                        &token,
                                        &mut plan.cursor,
                                        &plan.handle,
                                        &limits,
                                        &started,
                                        &mut lagging_since,
                                    )
                                    .await
                                    {
                                        SendOutcome::Cutoff => {
                                            if !header_sent && prefix.is_empty() {
                                                prefix = copy_out_initial_prefix(
                                                    &plan.copy_spec,
                                                    &plan.defs,
                                                );
                                            }
                                            emit_cutoff(&tx, &plan, &mut prefix, &token).await;
                                            end = true;
                                            break;
                                        }
                                        SendOutcome::Stop => {
                                            end = true;
                                            break;
                                        }
                                        SendOutcome::Sent => {
                                            header_sent = true;
                                        }
                                    }
                                }
                            }
                        }
                        plan.cursor = (t.seq, 0);
                    }
                    if end {
                        break;
                    }
                }
            }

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

#[allow(clippy::too_many_arguments)]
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
    prefix: &mut Vec<u8>,
    token: &CancelToken,
) {
    let emitted: Vec<Emitted> = vec![(
        plan.cursor.0,
        0,
        'X',
        Some(format!("SUBSCRIBE lagged at seq {}", plan.cursor.0)),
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
        let (idx, vals) =
            parse_sym_filter("SELECT sym, px FROM trades WHERE sym IN ('A','C')", &schema)
                .expect("filter");
        assert_eq!(idx, 0);
        assert!(vals.contains("A") && vals.contains("C") && !vals.contains("B"));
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
