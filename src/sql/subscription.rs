//! Live publish/subscribe hub (PUBSUB design §5.2).
//!
//! The WAL is the durable tick log; this hub is only a bounded, in-memory
//! latency optimisation. Feeding it is O(1) per commit and takes no write
//! lock, publish gate, snapshot gate or WAL lock — the subscription
//! producer re-reads the committed record from the WAL (a read path), so a
//! slow or dead subscriber can never stall an INSERT, COPY, DELETE, seal or
//! fsync.
//!
//! Two kinds of entry live in the ring:
//!
//! * WAL-mode entries carry just a published `seq` (the producer decodes
//!   the record from the WAL itself, keeping all decode work off the write
//!   path and the ring truly O(1) to feed);
//! * live-only entries (`:memory:` / embedded engines with no WAL) carry
//!   the already-decoded rows, because there is no WAL to read back.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use crate::types::{
    ColumnData, ColumnDef, INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL, REAL_NULL,
    SHORT_NULL, SYMBOL_NULL, TIMESTAMP_NULL,
};
use crate::{Decimal, Value};

/// Ring bounds (PUBSUB design §7 defaults). A lagged subscriber whose
/// cursor fell out of the ring simply re-reads from the WAL; the ring is
/// never a correctness dependency.
pub(crate) const RING_MAX_BATCHES: usize = 256;
pub(crate) const RING_MAX_BYTES: usize = 64 * 1024 * 1024;

/// Retention caps for one standalone (no-WAL) COPY transaction's live
/// rows (a producer has no WAL to re-read them from, so they must be
/// held in memory until commit). Over either cap retention stops and
/// the commit publishes an [`TickKind::Overflow`] marker instead: the
/// COPY itself succeeds unchanged, the subscriber gets a clear error.
pub(crate) const LIVE_COPY_MAX_ROWS: u64 = 65_536;
pub(crate) const LIVE_COPY_MAX_BYTES: usize = 16 * 1024 * 1024;

/// What a committed batch represents for the subscription stream.
#[allow(dead_code)] // Delete/Invalidated feeds are reserved for control events
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TickKind {
    /// Ordinary inserted rows.
    Rows,
    /// A DELETE commit: emitted as one layout-independent control row.
    Delete,
    /// An UPDATE commit: emitted as one layout-independent control row
    /// (updated rows are never re-emitted as new ticks, UPDATE §9).
    Update,
    /// A schema/table change invalidated the virtual relation.
    Invalidated,
    /// A standalone COPY exceeded the live-row retention caps: its rows
    /// committed but were not retained for the no-WAL feed. The
    /// subscriber must rebaseline; the COPY is unaffected.
    #[allow(dead_code)] // constructed in exec.rs (server feature)
    Overflow,
}

/// One decoded, owned row. `ordinal` is its 0-based index within the
/// commit (after filtering and partition ordering, §4.2).
#[derive(Debug, Clone)]
pub(crate) struct TickRow {
    pub ordinal: u64,
    pub values: Vec<Value>,
}

/// One entry in the live ring.
#[derive(Debug, Clone)]
pub(crate) struct PublishedTick {
    pub seq: u64,
    #[allow(dead_code)] // consumed by the in-band control-row decoder
    pub kind: TickKind,
    /// Present only for live-only (no-WAL) engines. `None` for WAL modes:
    /// the producer reads `seq` from the WAL instead.
    pub rows: Option<Arc<Vec<TickRow>>>,
}

/// Bounded ring of published commits plus a wakeup handle.
pub(crate) struct SubscriptionHub {
    ring: Mutex<VecDeque<PublishedTick>>,
    ring_bytes: AtomicUsize,
    /// Highest seq ever evicted from this hub's ring (0 = none). A
    /// live-only consumer whose cursor is behind an evicted tick it
    /// still owes must fail loudly instead of silently skipping it:
    /// unlike WAL mode there is no durable log to re-read.
    last_evicted_seq: std::sync::atomic::AtomicU64,
    /// Attached subscription producers on this hub. Standalone (no-WAL)
    /// writers consult it under the table commit lock: at zero they skip
    /// row decoding/retention entirely (rows are in the next baseline),
    /// at ≥1 they decode and tick. Registration takes the same commit
    /// lock (see `start_subscription`), so check-and-commit vs
    /// register-and-capture-cursor are mutually exclusive.
    subscribers: AtomicUsize,
    notify: Arc<Notify>,
}

/// Live subscription registration on a hub. Dropping unregisters.
pub(crate) struct SubscriberGuard {
    hub: Arc<SubscriptionHub>,
}

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        // Balanced against the +1 in register_subscriber (one drop per
        // guard), so the count cannot underflow.
        self.hub.subscribers.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Default for SubscriptionHub {
    fn default() -> Self {
        Self::new()
    }
}

impl SubscriptionHub {
    pub(crate) fn new() -> Self {
        SubscriptionHub {
            ring: Mutex::new(VecDeque::with_capacity(64)),
            ring_bytes: AtomicUsize::new(0),
            last_evicted_seq: std::sync::atomic::AtomicU64::new(0),
            subscribers: AtomicUsize::new(0),
            notify: Arc::new(Notify::new()),
        }
    }

    /// Wakeup handle shared with the producer. `Notify::notify_waiters`
    /// wakes only current waiters; the producer also uses a short periodic
    /// fallback tick, so a coalesced/missed wakeup costs at most one tick.
    pub(crate) fn notify(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
    }

    /// Current attached subscription producers on this hub.
    pub(crate) fn subscriber_count(&self) -> usize {
        self.subscribers.load(Ordering::SeqCst)
    }

    /// Register one attached subscription producer. The guard must live
    /// as long as the producer; dropping it unregisters.
    pub(crate) fn register_subscriber(self: &Arc<Self>) -> SubscriberGuard {
        self.subscribers.fetch_add(1, Ordering::SeqCst);
        SubscriberGuard {
            hub: Arc::clone(self),
        }
    }

    /// Feed a WAL-mode commit (seq only). O(1), best-effort: a full ring
    /// evicts its oldest entry, and a subscriber that missed it re-reads
    /// the WAL from its durable cursor.
    pub(crate) fn publish(&self, seq: u64) {
        self.push(PublishedTick {
            seq,
            kind: TickKind::Rows,
            rows: None,
        });
    }

    pub(crate) fn publish_kind(&self, seq: u64, kind: TickKind, rows: Vec<TickRow>) {
        self.push(PublishedTick {
            seq,
            kind,
            rows: Some(Arc::new(rows)),
        });
    }

    fn push(&self, tick: PublishedTick) {
        let bytes = tick
            .rows
            .as_ref()
            .map_or(64, |r| 64 + r.len().saturating_mul(64));
        {
            let mut ring = crate::lock(&self.ring);
            ring.push_back(tick);
            self.ring_bytes.fetch_add(bytes, Ordering::Relaxed);
            while ring.len() > RING_MAX_BATCHES
                || self.ring_bytes.load(Ordering::Relaxed) > RING_MAX_BYTES
            {
                if let Some(old) = ring.pop_front() {
                    let old_bytes = old
                        .rows
                        .as_ref()
                        .map_or(64, |r| 64 + r.len().saturating_mul(64));
                    self.ring_bytes.fetch_sub(old_bytes, Ordering::Relaxed);
                    let evicted = old.seq;
                    let prev = self.last_evicted_seq.load(Ordering::Relaxed);
                    if evicted > prev {
                        self.last_evicted_seq.store(evicted, Ordering::Relaxed);
                    }
                } else {
                    break;
                }
            }
        }
        self.notify.notify_waiters();
    }

    /// Snapshot the ring for a live-only consumer. Returns every tick
    /// with `seq > after`, up to `max`.
    #[allow(dead_code)] // retained for tests / simple consumers
    pub(crate) fn live_since(&self, after: u64, max: usize) -> Vec<PublishedTick> {
        let ring = crate::lock(&self.ring);
        ring.iter()
            .filter(|t| t.seq > after)
            .take(max)
            .cloned()
            .collect()
    }

    /// Lowest retained seq, if any (used to detect ring gaps).
    #[allow(dead_code)]
    pub(crate) fn front_seq(&self) -> Option<u64> {
        crate::lock(&self.ring).front().map(|t| t.seq)
    }

    /// Highest seq evicted from this hub's ring (0 = none evicted).
    pub(crate) fn last_evicted_seq(&self) -> u64 {
        self.last_evicted_seq.load(Ordering::Relaxed)
    }

    /// Snapshot ticks at/after a `(seq, ordinal)` cursor: the tick AT
    /// `cursor.0` is included when `cursor.1 > 0` (a mid-tick resume
    /// still owes its remainder) or when `first_inclusive` is set (an
    /// explicit `FROM_SEQ s, FROM_ORDINAL 0` still owes all of tick `s`),
    /// ticks after it always. Callers skip rows with `ordinal < cursor.1`
    /// inside the cursor tick.
    pub(crate) fn live_since_cursor(
        &self,
        cursor: (u64, u64),
        max: usize,
        first_inclusive: bool,
    ) -> Vec<PublishedTick> {
        let ring = crate::lock(&self.ring);
        ring.iter()
            .filter(|t| {
                t.seq > cursor.0 || ((cursor.1 > 0 || first_inclusive) && t.seq == cursor.0)
            })
            .take(max)
            .cloned()
            .collect()
    }
}

/// Convert a WAL-decoded column vector to owned `Value`s (one per row).
/// Symbols arrive as strings in the log (never dictionary ids), so the
/// result is layout- and dictionary-independent and identical on every
/// node (PUBSUB design §1.2).
#[allow(dead_code)] // scale-0 convenience used by tests
pub(crate) fn column_to_values(col: &ColumnData) -> Vec<Value> {
    column_to_values_def(col, None)
}

/// [`column_to_values`] with the column definition for scale-aware
/// numeric decoding (`def` is the schema column at this index; `None`
/// decodes fixed numeric tiers at scale 0).
pub(crate) fn column_to_values_def(col: &ColumnData, def: Option<&ColumnDef>) -> Vec<Value> {
    let scale = def.map_or(0, |d| i32::from(d.scale()));
    match col {
        // Bool bytes 0/1 are false/true; the NULL sentinel maps to NULL.
        ColumnData::Bool(v) => v
            .iter()
            .map(|&x| {
                crate::types::bool_from_stored(x)
                    .map(Value::Bool)
                    .unwrap_or(Value::Null)
            })
            .collect(),
        ColumnData::Short(v) => v
            .iter()
            .map(|&x| {
                if x == SHORT_NULL {
                    Value::Null
                } else {
                    Value::Long(i64::from(x))
                }
            })
            .collect(),
        ColumnData::Int(v) => v
            .iter()
            .map(|&x| {
                if x == INT_NULL {
                    Value::Null
                } else {
                    Value::Long(i64::from(x))
                }
            })
            .collect(),
        ColumnData::Long(v) => v
            .iter()
            .map(|&x| {
                if x == LONG_NULL {
                    Value::Null
                } else {
                    Value::Long(x)
                }
            })
            .collect(),
        ColumnData::Real(v) => v
            .iter()
            .map(|&x| {
                if x.is_nan() || (x.to_bits() == REAL_NULL.to_bits()) {
                    Value::Null
                } else {
                    Value::Float(f64::from(x))
                }
            })
            .collect(),
        ColumnData::Uuid(v) => v
            .iter()
            .map(|&x| {
                if x.is_null() {
                    Value::Null
                } else {
                    Value::Uuid(x)
                }
            })
            .collect(),
        ColumnData::Float(v) => v
            .iter()
            .map(|&x| {
                if x.is_nan() {
                    Value::Null
                } else {
                    Value::Float(x)
                }
            })
            .collect(),
        ColumnData::Symbol(v) => v
            .iter()
            .map(|&x| {
                if x == SYMBOL_NULL {
                    Value::Null
                } else {
                    // A raw dictionary id cannot be resolved without the
                    // dictionary; WAL records use SymbolStr instead. Keep
                    // the numeric identity rather than inventing a string.
                    Value::Long(i64::from(x))
                }
            })
            .collect(),
        ColumnData::SymbolStr(v) => v
            .iter()
            .map(|s| s.clone().map_or(Value::Null, Value::Text))
            .collect(),
        ColumnData::Timestamp(v) => v
            .iter()
            .map(|&x| {
                if x == TIMESTAMP_NULL {
                    Value::Null
                } else {
                    Value::Timestamp(x)
                }
            })
            .collect(),
        ColumnData::Numeric8(v) => v
            .iter()
            .map(|&x| {
                if x == NUMERIC8_NULL {
                    Value::Null
                } else {
                    // Stored coeff is value x 10^scale; decode with the
                    // column scale so 1234 at scale 2 is 12.34, not 1234.
                    Value::Numeric(Decimal::from_coeff8(x, scale))
                }
            })
            .collect(),
        ColumnData::Numeric16(v) => v
            .iter()
            .map(|&x| {
                if x == NUMERIC16_NULL {
                    Value::Null
                } else {
                    Value::Numeric(Decimal::from_coeff16(x, scale))
                }
            })
            .collect(),
        ColumnData::NumericVar(v) => v
            .iter()
            .map(|d| d.clone().map_or(Value::Null, Value::Numeric))
            .collect(),
    }
}

/// Rows of `columns` as owned row-wise `Value`s, in column order.
#[allow(dead_code)]
pub(crate) fn columns_to_rows(columns: &[ColumnData]) -> Vec<Vec<Value>> {
    columns_to_rows_defs(columns, None)
}

/// [`columns_to_rows`] threading schema definitions (by index) through
/// so fixed numeric tiers decode at their column scale. Columns beyond
/// `defs` (pre-alter rows are shorter, never longer) fall back to 0.
pub(crate) fn columns_to_rows_defs(
    columns: &[ColumnData],
    defs: Option<&[ColumnDef]>,
) -> Vec<Vec<Value>> {
    let cols: Vec<Vec<Value>> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| column_to_values_def(c, defs.and_then(|d| d.get(i))))
        .collect();
    let n = cols.first().map_or(0, Vec::len);
    (0..n)
        .map(|i| cols.iter().map(|c| c[i].clone()).collect())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hub_evicts_oldest_at_count_bound() {
        let hub = SubscriptionHub::new();
        for seq in 1..=(RING_MAX_BATCHES as u64 + 5) {
            hub.publish(seq);
        }
        assert_eq!(hub.front_seq(), Some(6));
        assert!(hub.live_since(0, usize::MAX).len() <= RING_MAX_BATCHES);
    }

    #[test]
    fn column_decode_handles_symbols_and_nulls() {
        let col = ColumnData::SymbolStr(vec![Some("A".into()), None]);
        let vals = column_to_values(&col);
        assert_eq!(vals[0], Value::Text("A".into()));
        assert_eq!(vals[1], Value::Null);
    }

    #[test]
    fn bool_false_decodes_not_null() {
        let vals = column_to_values(&ColumnData::Bool(vec![0, 1, 0]));
        assert_eq!(vals[0], Value::Bool(false));
        assert_eq!(vals[1], Value::Bool(true));
        assert_eq!(vals[2], Value::Bool(false));
    }

    #[test]
    fn numeric_tiers_decode_with_column_scale() {
        let def8 = ColumnDef {
            name: "p".into(),
            ty: crate::types::ColumnType::Numeric,
            id: 0,
            default: None,
            typmod: crate::types::encode_numeric_typmod(10, 2),
        };
        let vals = column_to_values_def(
            &ColumnData::Numeric8(vec![1234, NUMERIC8_NULL]),
            Some(&def8),
        );
        assert_eq!(vals[0], Value::Numeric(Decimal::from_coeff8(1234, 2)));
        assert_eq!(vals[1], Value::Null);
        assert_eq!(vals[0].to_text().as_deref(), Some("12.34"));

        let def16 = ColumnDef {
            name: "q".into(),
            ty: crate::types::ColumnType::Numeric,
            id: 1,
            default: None,
            typmod: crate::types::encode_numeric_typmod(30, 3),
        };
        let vals = column_to_values_def(
            &ColumnData::Numeric16(vec![-1500, NUMERIC16_NULL]),
            Some(&def16),
        );
        assert_eq!(vals[0], Value::Numeric(Decimal::from_coeff16(-1500, 3)));
        assert_eq!(vals[1], Value::Null);
        assert_eq!(vals[0].to_text().as_deref(), Some("-1.500"));
    }

    #[test]
    fn hub_subscriber_guard_counts_registrations() {
        let hub = Arc::new(SubscriptionHub::new());
        assert_eq!(hub.subscriber_count(), 0);
        let g1 = hub.register_subscriber();
        assert_eq!(hub.subscriber_count(), 1);
        let g2 = hub.register_subscriber();
        assert_eq!(hub.subscriber_count(), 2);
        drop(g1);
        assert_eq!(hub.subscriber_count(), 1);
        drop(g2);
        assert_eq!(hub.subscriber_count(), 0);
    }

    #[test]
    fn hub_live_since_cursor_includes_mid_tick() {
        let hub = SubscriptionHub::new();
        hub.publish_kind(
            5,
            TickKind::Rows,
            vec![TickRow {
                ordinal: 0,
                values: vec![Value::Long(1)],
            }],
        );
        hub.publish_kind(
            7,
            TickKind::Rows,
            vec![TickRow {
                ordinal: 0,
                values: vec![Value::Long(2)],
            }],
        );
        // Fully consumed tick 5 is excluded; mid-tick resume includes it.
        assert!(hub
            .live_since_cursor((5, 0), 10, false)
            .iter()
            .all(|t| t.seq > 5));
        let mid = hub.live_since_cursor((5, 1), 10, false);
        assert_eq!(mid.first().map(|t| t.seq), Some(5));
        // An explicit (5, 0) resume still owes tick 5 from its first row.
        let first = hub.live_since_cursor((5, 0), 10, true);
        assert_eq!(first.first().map(|t| t.seq), Some(5));
        assert_eq!(hub.last_evicted_seq(), 0);
    }
}
