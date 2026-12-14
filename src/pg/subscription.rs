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

use std::collections::HashSet;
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
use crate::repl::{LogRecord, RecordKind, Wal};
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

fn build_plan(engine: &Arc<Engine>, spec: CopySpec) -> Result<(Plan, (u64, u64))> {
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
            if !in_memory {
                if let Some(state) = engine.replication() {
                    seq = seq.max(state.applied_seq());
                }
            }
            (seq, 0)
        }
    };
    Ok((
        Plan {
            handle,
            table,
            sym_filter,
            targets,
            copy_spec: spec,
            defs,
            types,
            in_memory,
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
    if let Some((idx, allowed)) = &plan.sym_filter {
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

/// The `TxCommit` entry of a record, top-level or inside a `Batch`.
/// Returns `(txid, table, total_row_count)`. Callers must handle this
/// before `decode_record`; an unhandled commit is a silent row loss.
fn tx_commit_of(record: &LogRecord, table: &str) -> Result<Option<(u64, u64)>> {
    let entries: Vec<&RecordKind> = match &record.kind {
        RecordKind::Batch { entries } => entries.iter().collect(),
        other => vec![other],
    };
    let mut found: Option<(u64, u64)> = None;
    for entry in entries {
        if let RecordKind::TxCommit {
            txid,
            table: t,
            partitions,
            ..
        } = entry
        {
            if t.eq_ignore_ascii_case(table) {
                if found.is_some() {
                    return Err(Error::Unsupported(format!(
                        "SUBSCRIBE found multiple TxCommit entries for table {table} at seq {}; \
                         refusing to skip rows silently",
                        record.seq
                    )));
                }
                found = Some((*txid, partitions.iter().map(|p| p.row_count).sum()));
            }
        }
    }
    Ok(found)
}

/// Decode an ordinary (non-TxCommit) record into emitted rows.
///
/// Transactions are intentionally absent: their rows live in earlier
/// `TxChunk` records and are streamed from the WAL by `emit_tx_commit`
/// so memory is bounded and any ordinal can resume exactly.
fn decode_record(
    record: &LogRecord,
    plan: &Plan,
    ordinal: &mut u64,
    skip_below: u64,
    out: &mut Vec<Emitted>,
    end: &mut bool,
) -> Result<()> {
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
                        emit_one(row, plan, seq, ordinal, skip_below, out)?;
                    }
                }
            }
            // Chunk bytes are consumed at commit time by re-reading WAL;
            // seeing them here carries no obligation (a subscriber may
            // attach mid-transaction, or replay after a restart).
            RecordKind::TxChunk { .. }
            | RecordKind::TxBegin { .. }
            | RecordKind::TxAbort { .. } => {}
            RecordKind::TxCommit { table: t, .. } if t.eq_ignore_ascii_case(&plan.table) => {
                // Must have been intercepted by the caller. Reaching here
                // (e.g. a commit nested in a Batch) would silently lose the
                // transaction's rows, so refuse instead. A commit for a
                // different table carries no rows we owe and is ignored.
                return Err(Error::Unsupported(format!(
                    "SUBSCRIBE encountered a nested TxCommit at seq {seq} that could not be streamed"
                )));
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
    Ok(())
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
#[allow(clippy::too_many_arguments)]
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
    let end_ordinal = emitted.last().expect("non-empty").1 + 1;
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
    for chunk in pack_copy_data(chunks) {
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
                *cursor = (seq, end_ordinal);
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
#[allow(clippy::too_many_arguments)]
async fn emit_tx_commit(
    wal: &Wal,
    txid: u64,
    commit_seq: u64,
    expected: u64,
    skip: u64,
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
    let chunk_seqs = match find_tx_chunk_seqs(wal, txid, commit_seq) {
        Ok(s) => s,
        Err(e) => {
            send_error(tx, &e).await;
            return SendOutcome::Stop;
        }
    };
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
                for row in columns_to_rows(&part.columns) {
                    let o = ordinal;
                    ordinal += 1;
                    if o < skip {
                        continue;
                    }
                    let Some(projected) = project_row(&row, plan) else {
                        continue; // excluded by the client's sym filter
                    };
                    batch.push((commit_seq, o, 'I', None, projected));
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
    // The commit is now fully consumed (all chunks streamed, prefix skipped
    // on resume, filtered rows excluded). Mark it `(seq, 0)` so the next
    // wakeup advances past it rather than re-reading every wake tick —
    // including when every row was filtered out by the client's sym filter.
    *cursor = (commit_seq, 0);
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
    let (plan, cursor) = build_plan(&engine, spec)?;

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

    // A disk table on an engine with no WAL attached (embedded
    // `Engine::open` without replication state) has no durable seq
    // cursor and the producer's WAL branch can never emit — the
    // subscription would hang silently forever. Fail fast instead.
    if !plan.in_memory && engine.replication().and_then(|s| s.wal()).is_none() {
        return Err(Error::Unsupported(
            "SUBSCRIBE on a disk table requires a WAL-backed engine \
             (no replication state/WAL is attached to this engine)"
                .into(),
        ));
    }

    let start_cursor = cursor;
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

    let engine = Arc::clone(&engine);
    tokio::spawn(async move {
        let _permit = permit;
        // The durable cursor is a local so it can be advanced while `plan`
        // is borrowed immutably for projection/encoding.
        let mut cursor = cursor;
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
                    if cursor_compacted(cursor, first_seq) {
                        let e = cursor_compacted_error(cursor, first_seq);
                        send_error(&tx, &e).await;
                        break;
                    }
                }
            }
            if !plan.in_memory {
                if let (Some(wal), Some(state)) = (wal.as_ref(), state.as_ref()) {
                    let cap = state.applied_seq().min(wal.last_seq());
                    let from = if cursor.1 > 0 {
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
                        for record in records {
                            if record.seq > cap {
                                break;
                            }
                            let skip = if record.seq == cursor.0 { cursor.1 } else { 0 };
                            let commit = match tx_commit_of(&record, &plan.table) {
                                Ok(c) => c,
                                Err(e) => {
                                    send_error(&tx, &e).await;
                                    end = true;
                                    break;
                                }
                            };
                            if let Some((txid, expected)) = commit {
                                // A committed COPY: stream all its rows from
                                // the WAL chunks, bounded, resume-exact.
                                let outcome = emit_tx_commit(
                                    wal,
                                    txid,
                                    record.seq,
                                    expected,
                                    skip,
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
                                continue;
                            }
                            // Re-decode the whole (immutable) record so every
                            // row keeps its original ordinal, then drop the
                            // prefix already delivered on a prior connection.
                            let mut ordinal = 0;
                            let mut emitted = Vec::new();
                            if let Err(e) = decode_record(
                                &record,
                                &plan,
                                &mut ordinal,
                                skip,
                                &mut emitted,
                                &mut end,
                            ) {
                                send_error(&tx, &e).await;
                                end = true;
                                break;
                            }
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
                                break;
                            }
                            // A re-read that yields nothing new means this seq
                            // was fully consumed before the disconnect. Mark it
                            // fully consumed as `(seq, 0)` so the next drain
                            // starts at seq+1 (cursor.0 is the last seq fully
                            // accepted) rather than re-polling it on every
                            // wake tick — or, worse, skipping the next seq.
                            cursor = if skip > 0 && emitted.is_empty() {
                                (record.seq, 0)
                            } else {
                                (record.seq, ordinal)
                            };
                        }
                    }
                }
            } else {
                let ticks = hub.live_since(cursor.0, WAL_SCAN_RECORDS);
                let n_ticks = ticks.len();
                for t in ticks {
                    if let Some(rows) = t.rows {
                        let mut emitted = Vec::new();
                        for r in rows.iter() {
                            if let Some(projected) = project_row(&r.values, &plan) {
                                emitted.push((t.seq, r.ordinal, 'I', None, projected));
                            }
                        }
                        if !emitted.is_empty() {
                            // Route through the single checked send path so an
                            // encoding/cancel error is surfaced, never silently
                            // dropped by `if let Ok(..)`.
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
                    }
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
