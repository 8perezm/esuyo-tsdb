//! Bounded-memory streaming for `COPY ... TO STDOUT`.
//!
//! The engine scan runs on a blocking thread and pushes encoded row
//! batches through a bounded channel. The returned [`futures::Stream`]
//! yields one `CopyData` message per row (exactly the framing of the
//! materialised path), and only asks the producer for more when pgwire's
//! socket sink is ready — a slow client therefore applies backpressure
//! without any catalog/publish lock being held by the producer. The
//! consistent-snapshot `Arc<Partition>` generations acquired by
//! [`CopyOutScanner`] are immutable, so concurrent INSERT/DELETE/SEAL/
//! ALTER can publish freely while the COPY is in flight.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::Stream;
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::copy::CopyData;
use tokio::sync::mpsc;

use super::{map_engine_error, CopySpec, QueryCancel, StreamStatementRecorder};
use crate::sql::exec::CopyOutScanner;
use crate::types::ColumnDef;
use crate::CancelToken;

/// Channel depth, in row batches. Each batch is at most
/// [`ENCODE_BATCH_ROWS`] CopyData payloads, so the whole queue is a few
/// hundred KiB for typical rows regardless of the result size.
const STREAM_QUEUE: usize = 8;
/// Rows encoded before one channel send. Large enough to amortise the
/// send, small enough that a batch is bounded memory.
const ENCODE_BATCH_ROWS: usize = 4096;

/// The CopyData stream handed to `Response::CopyOut`.
pub(crate) struct CopyOutBody {
    rx: Option<mpsc::Receiver<PgWireResult<Vec<Vec<u8>>>>>,
    batch: std::vec::IntoIter<Vec<u8>>,
    arming: Option<QueryCancel>,
    /// Records exactly one COPY TO statement when the stream drops.
    metrics: StreamStatementRecorder,
}

impl Stream for CopyOutBody {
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
                Poll::Ready(Some(Ok(batch))) => {
                    self.batch = batch.into_iter();
                }
                Poll::Ready(Some(Err(e))) => {
                    // Surface the error once, then end the stream.
                    self.rx = None;
                    self.metrics.fail();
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

impl Drop for CopyOutBody {
    fn drop(&mut self) {
        // Disarm the statement's cancel/timeout watcher when the
        // response finishes (or the client disconnects mid-COPY).
        if let Some(arming) = self.arming.take() {
            arming.abort();
        }
    }
}

/// Start a streaming COPY OUT. `scanner` owns the consistent snapshot;
/// the blocking producer checks the token between chunks and never
/// holds a lock that could block writers while waiting for the client.
pub(crate) fn start_copy_out_stream(
    mut scanner: CopyOutScanner,
    spec: CopySpec,
    defs: Vec<ColumnDef>,
    token: Arc<CancelToken>,
    arming: QueryCancel,
    metrics: StreamStatementRecorder,
    digits: usize,
    zone_name: String,
    interval_style: crate::sql::tz::IntervalStyle,
) -> CopyOutBody {
    let (tx, rx) = mpsc::channel(STREAM_QUEUE);
    tokio::task::spawn_blocking(move || {
        // TIMESTAMPTZ text renders in the session zone (PostgreSQL);
        // the producer thread's thread-local defaults to UTC.
        let _zone_guard = crate::sql::tz::enter_zone(&zone_name);
        let mut prefix = super::copy::copy_out_initial_prefix(&spec, &defs);
        let mut pending: Vec<Vec<u8>> = Vec::with_capacity(ENCODE_BATCH_ROWS);
        loop {
            match scanner.next_chunk() {
                Ok(Some(rs)) => {
                    match super::copy::encode_copy_out_stream_chunk_precision(
                        &spec,
                        &defs,
                        &rs,
                        &mut prefix,
                        Some(&token),
                        digits,
                        interval_style,
                    ) {
                        Ok(chunks) => {
                            pending.extend(chunks);
                            if pending.len() >= ENCODE_BATCH_ROWS
                                && tx.blocking_send(Ok(std::mem::take(&mut pending))).is_err()
                            {
                                // Client gone: stop scanning. No locks held.
                                return;
                            }
                        }
                        Err(e) => {
                            let _ = tx.blocking_send(Err(PgWireError::UserError(Box::new(
                                map_engine_error(&e),
                            ))));
                            return;
                        }
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    let _ = tx
                        .blocking_send(Err(PgWireError::UserError(Box::new(map_engine_error(&e)))));
                    return;
                }
            }
        }
        if !pending.is_empty() {
            let _ = tx.blocking_send(Ok(pending));
        }
        // A zero-row COPY still emits the binary/CSV header chunk,
        // matching `encode_copy_out_rs` byte for byte. The empty-COPY
        // path in `pg/mod.rs` sends these bytes itself so pgwire's
        // CopyData row counter cannot turn the tag into `COPY 1`.
        if !prefix.is_empty() {
            let _ = tx.blocking_send(Ok(vec![prefix]));
        }
    });
    CopyOutBody {
        rx: Some(rx),
        batch: Vec::new().into_iter(),
        arming: Some(arming),
        metrics,
    }
}
