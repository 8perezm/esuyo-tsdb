//! Bounded-memory streaming for simple `SELECT` results.
//!
//! The engine scan runs on a blocking thread and pushes encoded row
//! batches through a bounded channel. The returned [`futures::Stream`]
//! yields one pgwire `DataRow` per result row — exactly the framing of
//! the materialised path (same encoder, same field schema) — and only
//! asks the producer for more when pgwire's socket sink is ready, so a
//! slow client applies backpressure without any catalog/publish lock
//! being held by the producer. The consistent-snapshot `Arc<Partition>`
//! generations acquired by [`SelectStreamScanner`] are immutable, so a
//! concurrent INSERT/DELETE/SEAL/ALTER can publish freely while the
//! SELECT is in flight.
//!
//! Two safeguards keep a stalled reader from wedging the server:
//!
//! * The producer never blocks indefinitely on a full channel. It polls
//!   `try_send` with a short sleep, re-checking the statement's cancel
//!   token each time, so `statement_timeout` and CancelRequest end a
//!   stalled stream and release its blocking-thread slot.
//! * At most [`STREAM_MAX_PRODUCERS`] stream producers exist at once,
//!   so many abandoned readers cannot exhaust tokio's blocking pool
//!   and starve unrelated work such as INSERT/DDL execution.
//!
//! The returned stream owns a [`StreamStatementRecorder`], so the
//! statement is counted (success or error, including cancel/timeout)
//! when it finishes — the streamed route is accounted exactly like
//! the materialised `Engine::execute` route.

use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};
use std::time::Duration;

use pgwire::api::results::FieldInfo;
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;
use tokio::sync::mpsc;

use super::{map_engine_error, QueryCancel, StreamStatementRecorder};
use crate::sql::cancel::CancelToken;
use crate::sql::exec::SelectStreamScanner;

/// Channel depth, in row batches. Each batch is at most
/// `SELECT_STREAM_CHUNK_ROWS` DataRows, so the whole queue is bounded
/// regardless of the result size.
const STREAM_QUEUE: usize = 8;

/// Upper bound on simultaneously running stream producers. A producer
/// occupies a `spawn_blocking` thread for the whole stream; capping the
/// count leaves the rest of the pool for writes and DDL even when many
/// clients stop reading mid-stream.
const STREAM_MAX_PRODUCERS: usize = 8;

fn producer_permits() -> &'static std::sync::Arc<tokio::sync::Semaphore> {
    static PERMITS: OnceLock<std::sync::Arc<tokio::sync::Semaphore>> = OnceLock::new();
    PERMITS.get_or_init(|| std::sync::Arc::new(tokio::sync::Semaphore::new(STREAM_MAX_PRODUCERS)))
}

/// The row stream handed to `Response::Query`.
pub(crate) struct SelectRowStream {
    rx: Option<mpsc::Receiver<PgWireResult<Option<Vec<DataRow>>>>>,
    batch: std::vec::IntoIter<DataRow>,
    arming: Option<QueryCancel>,
    /// Allows the consumer to surface `57014` itself when a stalled
    /// stream is cancelled, even though the producer left no queued
    /// error (it exited immediately to free its blocking-thread slot).
    token: std::sync::Arc<CancelToken>,
    cancelled_reported: bool,
    /// Records exactly one SELECT statement when the stream drops.
    metrics: StreamStatementRecorder,
}

impl futures::Stream for SelectRowStream {
    type Item = PgWireResult<DataRow>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // A cancel/timeout that happened while the client was not
        // reading is reported here, when it resumes, so the query fails
        // with 57014 rather than ending early with a success tag.
        if !self.cancelled_reported && self.token.is_cancelled() {
            self.cancelled_reported = true;
            self.metrics.fail();
            self.rx = None;
            self.batch = Vec::new().into_iter();
            let err = map_engine_error(&crate::Error::Cancelled("statement timeout or cancel"));
            return Poll::Ready(Some(Err(PgWireError::UserError(Box::new(err)))));
        }
        loop {
            if let Some(row) = self.batch.next() {
                return Poll::Ready(Some(Ok(row)));
            }
            let Some(rx) = self.rx.as_mut() else {
                return Poll::Ready(None);
            };
            match rx.poll_recv(cx) {
                Poll::Ready(Some(Ok(Some(batch)))) => {
                    self.batch = batch.into_iter();
                }
                Poll::Ready(Some(Ok(None))) => {
                    self.rx = None;
                    return Poll::Ready(None);
                }
                Poll::Ready(Some(Err(e))) => {
                    // Surface the error once, then end the stream.
                    self.rx = None;
                    self.cancelled_reported = true;
                    self.metrics.fail();
                    return Poll::Ready(Some(Err(e)));
                }
                // The channel closed without the end marker: the
                // producer died. A partial result must never look
                // complete.
                Poll::Ready(None) => {
                    self.rx = None;
                    self.cancelled_reported = true;
                    self.metrics.fail();
                    let err = map_engine_error(&crate::Error::TypeError(
                        "internal: result stream ended early".to_string(),
                    ));
                    return Poll::Ready(Some(Err(PgWireError::UserError(Box::new(err)))));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl Drop for SelectRowStream {
    fn drop(&mut self) {
        // Disarm the statement's cancel/timeout watcher when the
        // response finishes (or the client disconnects mid-stream, or
        // a suspended portal is discarded). Dropping the receiver also
        // makes a producer blocked in `try_send` observe `Closed` and
        // exit promptly, releasing its blocking-thread slot and permit.
        if let Some(arming) = self.arming.take() {
            arming.abort();
        }
    }
}

/// Wait for room in the bounded channel without ever blocking forever
/// on a stalled reader. Returns `false` when the statement was cancelled
/// or the receiver was dropped, so the producer exits immediately and
/// releases its blocking-thread slot and semaphore permit. A client
/// that resumes still sees `57014`: `SelectRowStream::poll_next` checks
/// the same token and emits the error itself.
fn send_chunk(
    tx: &mpsc::Sender<PgWireResult<Option<Vec<DataRow>>>>,
    item: PgWireResult<Option<Vec<DataRow>>>,
    token: &CancelToken,
) -> bool {
    let mut slot = Some(item);
    loop {
        if token.is_cancelled() {
            return false;
        }
        match tx.try_send(slot.take().expect("send value")) {
            Ok(()) => return true,
            Err(mpsc::error::TrySendError::Full(v)) => {
                slot = Some(v);
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(mpsc::error::TrySendError::Closed(_)) => return false,
        }
    }
}

/// Start a streaming SELECT. `scanner` owns the consistent snapshot;
/// the blocking producer checks the token between chunks and while it
/// waits for the client, and never holds a lock that could block
/// writers. A semaphore bounds how many producers may run at once.
/// A producer slot, or `None` when all are taken: the caller then uses
/// the materialised path, so stalled readers never block other queries.
pub(crate) fn try_producer_permit() -> Option<tokio::sync::OwnedSemaphorePermit> {
    producer_permits().clone().try_acquire_owned().ok()
}

pub(crate) fn start_select_stream(
    mut scanner: SelectStreamScanner,
    fields: Vec<FieldInfo>,
    arming: QueryCancel,
    permit: tokio::sync::OwnedSemaphorePermit,
    metrics: StreamStatementRecorder,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
    live_session: Option<std::sync::Arc<std::sync::Mutex<super::SessionState>>>,
) -> SelectRowStream {
    let token = arming.token.clone();
    let stream_token = token.clone();
    let (tx, rx) = mpsc::channel(STREAM_QUEUE);
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let hint = super::row_capacity_hint(&fields);
        let field_count = i16::try_from(fields.len()).unwrap_or(i16::MAX);
        loop {
            let (item, last) = match scanner.next_chunk() {
                Ok(Some(rs)) => {
                    // Suspended portal (#267): re-read the style per
                    // chunk produced, so chunks encoded after an
                    // intervening SET render in the style current at
                    // the later Execute (PostgreSQL semantics). Rows
                    // already encoded into the bounded queue
                    // (≤ STREAM_QUEUE chunks) at suspension time keep
                    // the style they were encoded with — the scanner
                    // cannot rewind to re-render them; see the #267
                    // report for this documented residual.
                    let style = match &live_session {
                        Some(sess) => super::resolve_session_interval_style(sess),
                        None => interval_style,
                    };
                    let rows = encode_chunk(&rs, &fields, hint, field_count, digits, style);
                    (Ok(Some(rows)), false)
                }
                Ok(None) => (Ok(None), true),
                Err(e) => {
                    let err = map_engine_error(&e);
                    (Err(PgWireError::UserError(Box::new(err))), true)
                }
            };
            if !send_chunk(&tx, item, &token) || last {
                return;
            }
        }
    });
    SelectRowStream {
        rx: Some(rx),
        batch: Vec::new().into_iter(),
        arming: Some(arming),
        token: stream_token,
        cancelled_reported: false,
        metrics,
    }
}

/// Encode one bounded chunk's rows with the exact same kernel as the
/// materialised `RowBatchStream`, guaranteeing byte-identical DataRows.
fn encode_chunk(
    rs: &crate::ResultSet,
    fields: &[FieldInfo],
    hint: usize,
    field_count: i16,
    digits: usize,
    interval_style: crate::sql::tz::IntervalStyle,
) -> Vec<DataRow> {
    use rayon::prelude::{IntoParallelIterator, ParallelIterator};
    let total = rs.row_count();
    let batches: Vec<bytes::BytesMut> = if total >= super::ROW_BATCH_PARALLEL_MIN {
        (0..total)
            .into_par_iter()
            .map(|i| {
                super::encode_row_with_hint(
                    rs,
                    i,
                    fields,
                    hint,
                    digits,
                    crate::sql::tz::Zone::utc(),
                    interval_style,
                )
                .data
            })
            .collect()
    } else {
        (0..total)
            .map(|i| {
                super::encode_row_with_hint(
                    rs,
                    i,
                    fields,
                    hint,
                    digits,
                    crate::sql::tz::Zone::utc(),
                    interval_style,
                )
                .data
            })
            .collect()
    };
    batches
        .into_iter()
        .map(|data| DataRow::new(data, field_count))
        .collect()
}
