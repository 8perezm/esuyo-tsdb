//! Cooperative scheduling signal for the DELETE scan (design §11 / §19).
//!
//! A DELETE's scan is chunk-parallel on all cores but one so it is as fast
//! as the equivalent SELECT (§19 scan gate).  That burst of runnable
//! threads starves concurrent INSERTs when they share the host, pushing
//! INSERT p99 well above the §11/§19 "statistically unchanged" budget.
//! Raising nice helps but is not enough on a contended node.
//!
//! The fix is adaptive: the engine records a *rate* signal on its
//! per-statement append path ([`note_append`], called from
//! `DiskTable::append_columns_data`, which both SQL INSERT and replicated
//! apply use).  When a stream of small appends is flowing, a DELETE uses a
//! gentle scan pool (few threads, lowest priority, yield between chunks);
//! when it is not, the fast pool is used and the scan gate is unchanged.
//! Bulk seeding through `Table::append` deliberately does not touch this
//! signal, so a scan-vs-SELECT comparison is not misclassified.
//!
//! The signal is process-global and approximate on purpose: it is a
//! scheduling hint, never a correctness input.  False positives cost some
//! scan speed; false negatives fall back to the historical behaviour.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// Minimum appends per window that counts as an active INSERT stream.
/// A bulk seed of a 10M-row table issues ~10 appends; a client INSERT
/// stream issues hundreds to thousands.
pub(crate) const INSERT_STREAM_MIN: u64 = 50;
/// Length of the counting window, in milliseconds.
const WINDOW_MS: u64 = 1000;
/// An append older than this many ms is stale even if the bucket count
/// was high (covers a bucket boundary just after a burst).
const STALE_MS: u64 = 1500;

static BASE: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
static WINDOW_BUCKET: AtomicU64 = AtomicU64::new(u64::MAX);
static WINDOW_COUNT: AtomicU64 = AtomicU64::new(0);
static LAST_APPEND_MS: AtomicU64 = AtomicU64::new(u64::MAX);

/// Test-only clock advance so staleness can be simulated without sleeping.
#[cfg(test)]
static CLOCK_OFFSET_MS: AtomicU64 = AtomicU64::new(0);

#[inline]
fn now_ms() -> u64 {
    let elapsed = BASE.get_or_init(Instant::now).elapsed().as_millis() as u64;
    #[cfg(test)]
    let elapsed = elapsed + CLOCK_OFFSET_MS.load(Ordering::Relaxed);
    elapsed
}

/// Record one per-statement append (SQL INSERT or replicated apply).
#[inline]
pub(crate) fn note_append() {
    let now = now_ms();
    let bucket = now / WINDOW_MS;
    // A bucket rollover resets the count.  A racing reset is harmless:
    // the signal is a hint, and the next append lands in the new bucket.
    if WINDOW_BUCKET.swap(bucket, Ordering::Relaxed) != bucket {
        WINDOW_COUNT.store(1, Ordering::Relaxed);
    } else {
        WINDOW_COUNT.fetch_add(1, Ordering::Relaxed);
    }
    LAST_APPEND_MS.store(now, Ordering::Relaxed);
}

/// True when a steady stream of small INSERTs is currently flowing.
///
/// Public so integration tests can assert the signal; production
/// callers are in `sql::exec`.
pub fn inserts_active() -> bool {
    let now = now_ms();
    let last = LAST_APPEND_MS.load(Ordering::Relaxed);
    if last == u64::MAX || now.saturating_sub(last) > STALE_MS {
        return false;
    }
    let bucket = now / WINDOW_MS;
    if WINDOW_BUCKET.load(Ordering::Relaxed) != bucket {
        return false;
    }
    WINDOW_COUNT.load(Ordering::Relaxed) >= INSERT_STREAM_MIN
}

/// Reset the signal.  Used by unit tests only.
#[cfg(test)]
pub(crate) fn reset_for_test() {
    CLOCK_OFFSET_MS.store(0, Ordering::Relaxed);
    WINDOW_BUCKET.store(u64::MAX, Ordering::Relaxed);
    WINDOW_COUNT.store(0, Ordering::Relaxed);
    LAST_APPEND_MS.store(u64::MAX, Ordering::Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;

    // Both tests below mutate the same process-global signal statics. Rust
    // runs unit tests in parallel, so serialise them or they clobber each
    // other's LAST_APPEND_MS/WINDOW_COUNT and produce false failures.
    static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn small_seed_does_not_trigger_but_insert_stream_does() {
        let _guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        reset_for_test();
        // A bulk seed's handful of appends must not be mistaken for a
        // live INSERT stream (the §19 scan-gate benchmark seeds this way).
        for _ in 0..(INSERT_STREAM_MIN - 1) {
            note_append();
        }
        assert!(
            !inserts_active(),
            "a few appends must not trigger gentle mode"
        );
        // One more crosses the threshold.
        note_append();
        assert!(
            inserts_active(),
            "a steady append stream must trigger gentle mode"
        );
        reset_for_test();
    }

    #[test]
    fn stale_signal_expires() {
        let _guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        reset_for_test();
        for _ in 0..(INSERT_STREAM_MIN + 5) {
            note_append();
        }
        assert!(inserts_active());
        // Advance the clock past the stale window while leaving the high
        // bucket count intact: the signal must expire on the staleness
        // check, not merely on a window rollover.
        CLOCK_OFFSET_MS.store(STALE_MS + 1, Ordering::Relaxed);
        assert!(
            !inserts_active(),
            "an idle engine must use the fast scan pool"
        );
        reset_for_test();
    }
}
