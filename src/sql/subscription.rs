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
    ColumnData, INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL, REAL_NULL, SHORT_NULL,
    SYMBOL_NULL, TIMESTAMP_NULL,
};
use crate::{Decimal, Value};

/// Ring bounds (PUBSUB design §7 defaults). A lagged subscriber whose
/// cursor fell out of the ring simply re-reads from the WAL; the ring is
/// never a correctness dependency.
pub(crate) const RING_MAX_BATCHES: usize = 256;
pub(crate) const RING_MAX_BYTES: usize = 64 * 1024 * 1024;

/// What a committed batch represents for the subscription stream.
#[allow(dead_code)] // Delete/Invalidated feeds are reserved for control events
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TickKind {
    /// Ordinary inserted rows.
    Rows,
    /// A DELETE commit: emitted as one layout-independent control row.
    Delete,
    /// A schema/table change invalidated the virtual relation.
    Invalidated,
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
    notify: Arc<Notify>,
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
            notify: Arc::new(Notify::new()),
        }
    }

    /// Wakeup handle shared with the producer. `Notify::notify_waiters`
    /// wakes only current waiters; the producer also uses a short periodic
    /// fallback tick, so a coalesced/missed wakeup costs at most one tick.
    pub(crate) fn notify(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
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
                } else {
                    break;
                }
            }
        }
        self.notify.notify_waiters();
    }

    /// Snapshot the ring for a live-only consumer. Returns every tick
    /// with `seq > after`, up to `max`.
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
}

/// Convert a WAL-decoded column vector to owned `Value`s (one per row).
/// Symbols arrive as strings in the log (never dictionary ids), so the
/// result is layout- and dictionary-independent and identical on every
/// node (PUBSUB design §1.2).
pub(crate) fn column_to_values(col: &ColumnData) -> Vec<Value> {
    match col {
        ColumnData::Bool(v) => v
            .iter()
            .map(|&x| {
                if x == 0 {
                    Value::Null
                } else {
                    Value::Bool(true)
                }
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
                    Value::Numeric(Decimal::from_i64(x))
                }
            })
            .collect(),
        ColumnData::Numeric16(v) => v
            .iter()
            .map(|&x| {
                if x == NUMERIC16_NULL {
                    Value::Null
                } else {
                    Value::Numeric(Decimal::from_i128(x))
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
pub(crate) fn columns_to_rows(columns: &[ColumnData]) -> Vec<Vec<Value>> {
    let cols: Vec<Vec<Value>> = columns.iter().map(column_to_values).collect();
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
}
