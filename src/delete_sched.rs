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
//! The signal is a rolling count over the last window, kept as a ring of
//! 100 ms sub-buckets: a busy stream that straddles a one-second boundary
//! still reads as busy just after the rollover, instead of the count
//! resetting to zero and the fast pool being picked mid-stream (the
//! original single-bucket bug).  The signal is process-global and
//! approximate on purpose: it is a scheduling hint, never a correctness
//! input.  False positives cost some scan speed; false negatives fall
//! back to the historical behaviour.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// Minimum appends per window that counts as an active INSERT stream.
/// A bulk seed of a 10M-row table issues ~10 appends; a client INSERT
/// stream issues hundreds to thousands.
pub(crate) const INSERT_STREAM_MIN: u64 = 50;
/// Length of the rolling counting window, in milliseconds.
const WINDOW_MS: u64 = 1000;
/// Sub-bucket length: the window is a ring of WINDOW_MS / SUB_BUCKET_MS
/// buckets, so aged-out appends expire gradually instead of all at once
/// on a one-second boundary.
const SUB_BUCKET_MS: u64 = 100;
/// Number of sub-buckets in the rolling window.
const SUB_BUCKETS: usize = (WINDOW_MS / SUB_BUCKET_MS) as usize;
/// An append older than this many ms is stale even if the rolling count
/// was high (covers a burst that just aged out of the window).
const STALE_MS: u64 = 1500;

static BASE: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
/// Sub-bucket index (`now / SUB_BUCKET_MS`) each ring slot belongs to;
/// `u64::MAX` = never written.
static SLOT_BUCKET: [AtomicU64; SUB_BUCKETS] = [const { AtomicU64::new(u64::MAX) }; SUB_BUCKETS];
/// Append count recorded in each ring slot's bucket.
static SLOT_COUNT: [AtomicU64; SUB_BUCKETS] = [const { AtomicU64::new(0) }; SUB_BUCKETS];
static LAST_APPEND_MS: AtomicU64 = AtomicU64::new(u64::MAX);

/// Test-only clock advance so staleness can be simulated without sleeping.
#[cfg(any(test, feature = "fault-inject"))]
static CLOCK_OFFSET_MS: AtomicU64 = AtomicU64::new(0);

/// Advance the scheduler's clock by `ms` (fault-inject builds only):
/// integration tests drive staleness/expiry through this virtual
/// clock instead of sleeping fixed wall-clock delays. Additive, so
/// repeated calls keep moving time forward.
#[cfg(any(test, feature = "fault-inject"))]
pub fn advance_delete_sched_clock_ms(ms: u64) {
    CLOCK_OFFSET_MS.fetch_add(ms, Ordering::Relaxed);
}

#[inline]
fn now_ms() -> u64 {
    let elapsed = BASE.get_or_init(Instant::now).elapsed().as_millis() as u64;
    #[cfg(any(test, feature = "fault-inject"))]
    let elapsed = elapsed + CLOCK_OFFSET_MS.load(Ordering::Relaxed);
    elapsed
}

/// Record one per-statement append (SQL INSERT or replicated apply).
#[inline]
pub(crate) fn note_append() {
    let now = now_ms();
    let bucket = now / SUB_BUCKET_MS;
    let slot = (bucket % SUB_BUCKETS as u64) as usize;
    // A racing reset is harmless: the signal is a hint, and the next
    // append lands in the same slot.  Store the bucket first, then the
    // count, so a reader never pairs a fresh count with a stale bucket
    // for longer than this call.
    if SLOT_BUCKET[slot].swap(bucket, Ordering::Relaxed) != bucket {
        SLOT_COUNT[slot].store(1, Ordering::Relaxed);
    } else {
        SLOT_COUNT[slot].fetch_add(1, Ordering::Relaxed);
    }
    LAST_APPEND_MS.store(now, Ordering::Relaxed);
}

/// True when a steady stream of small INSERTs is currently flowing:
/// at least [`INSERT_STREAM_MIN`] appends in the last [`WINDOW_MS`]
/// (summed over the rolling sub-buckets) and a fresh append within
/// [`STALE_MS`].
///
/// Public so integration tests can assert the signal; production
/// callers are in `sql::exec`.
pub fn inserts_active() -> bool {
    let now = now_ms();
    let last = LAST_APPEND_MS.load(Ordering::Relaxed);
    if last == u64::MAX || now.saturating_sub(last) > STALE_MS {
        return false;
    }
    let bucket = now / SUB_BUCKET_MS;
    let mut total: u64 = 0;
    for slot in 0..SUB_BUCKETS {
        let b = SLOT_BUCKET[slot].load(Ordering::Relaxed);
        // Only buckets inside the rolling window count; a slot reused
        // by a newer bucket after a full ring turn is current by
        // construction, and a slot from before the window is aged out.
        if b != u64::MAX && b <= bucket && bucket - b < SUB_BUCKETS as u64 {
            total += SLOT_COUNT[slot].load(Ordering::Relaxed);
        }
    }
    total >= INSERT_STREAM_MIN
}

/// --- Writer-lane signal (#45) ---------------------------------------------
///
/// [`inserts_active`] counts append *statements*, which misses a
/// large-batch writer stream: a batch1000 INSERT stream at ~48
/// statements/s sits just under [`INSERT_STREAM_MIN`] even though it
/// appends ~48k rows/s and contends hard with scans.  This second
/// signal counts appended *rows* in the same rolling window;
/// [`writer_active`] is true when either signal sees a live writer
/// stream.  Same approximate-hint contract as above.
/// Minimum appended rows per window that counts as an active writer.
pub(crate) const WRITER_ROWS_MIN: u64 = 1000;

static W_SLOT_BUCKET: [AtomicU64; SUB_BUCKETS] = [const { AtomicU64::new(u64::MAX) }; SUB_BUCKETS];
static W_SLOT_COUNT: [AtomicU64; SUB_BUCKETS] = [const { AtomicU64::new(0) }; SUB_BUCKETS];
static W_LAST_APPEND_MS: AtomicU64 = AtomicU64::new(u64::MAX);

/// Record the row count of one per-statement append (called next to
/// [`note_append`] from `append_columns_data`).
#[inline]
pub(crate) fn note_writer_rows(rows: u64) {
    if rows == 0 {
        return;
    }
    let now = now_ms();
    let bucket = now / SUB_BUCKET_MS;
    let slot = (bucket % SUB_BUCKETS as u64) as usize;
    if W_SLOT_BUCKET[slot].swap(bucket, Ordering::Relaxed) != bucket {
        W_SLOT_COUNT[slot].store(rows, Ordering::Relaxed);
    } else {
        W_SLOT_COUNT[slot].fetch_add(rows, Ordering::Relaxed);
    }
    W_LAST_APPEND_MS.store(now, Ordering::Relaxed);
}

/// True when either the per-statement signal ([`inserts_active`]) or
/// the rows signal sees a live writer stream.  Used by the SELECT
/// scan scheduler to reserve CPU for the writer lane (#45) and,
/// indirectly, nothing else: correctness never depends on it.
pub fn writer_active() -> bool {
    // Deterministic test override (#247): forces the writer-lane scan
    // pool so per-chunk thread-local carry can be proved without
    // depending on a neighbouring parallel test's insert stream.
    #[cfg(any(test, feature = "fault-inject"))]
    if FORCE_WRITER_ACTIVE.load(Ordering::Relaxed) != 0 {
        return true;
    }
    if inserts_active() {
        return true;
    }
    let now = now_ms();
    let last = W_LAST_APPEND_MS.load(Ordering::Relaxed);
    if last == u64::MAX || now.saturating_sub(last) > STALE_MS {
        return false;
    }
    let bucket = now / SUB_BUCKET_MS;
    let mut total: u64 = 0;
    for slot in 0..SUB_BUCKETS {
        let b = W_SLOT_BUCKET[slot].load(Ordering::Relaxed);
        if b != u64::MAX && b <= bucket && bucket - b < SUB_BUCKETS as u64 {
            total += W_SLOT_COUNT[slot].load(Ordering::Relaxed);
        }
    }
    total >= WRITER_ROWS_MIN
}

/// The #45 writer-isolation step (dedicated writer lane + capped,
/// lower-priority scan pool while [`writer_active`]) is on unless
/// `ESUYO_WRITER_LANE=0` — the A/B knob for measurement and the
/// operator's opt-out.  Read per statement; the cost is one getenv.
pub(crate) fn writer_lane_enabled() -> bool {
    !std::env::var("ESUYO_WRITER_LANE").is_ok_and(|v| v == "0")
}

/// Forced writer-active override for deterministic tests (#247).
/// Available to unit tests and, via the `fault-inject` feature (always
/// on for integration tests through the self dev-dependency), to wire
/// tests. Never set in production builds.
#[cfg(any(test, feature = "fault-inject"))]
static FORCE_WRITER_ACTIVE: AtomicU64 = AtomicU64::new(0);

/// Force [`writer_active`] on/off deterministically (tests only).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_writer_active_forced_for_test(on: bool) {
    FORCE_WRITER_ACTIVE.store(u64::from(on), Ordering::Relaxed);
}

/// Reset the signal.  Used by unit tests only.
#[cfg(test)]
pub(crate) fn reset_for_test() {
    FORCE_WRITER_ACTIVE.store(0, Ordering::Relaxed);
    CLOCK_OFFSET_MS.store(0, Ordering::Relaxed);
    for slot in 0..SUB_BUCKETS {
        SLOT_BUCKET[slot].store(u64::MAX, Ordering::Relaxed);
        SLOT_COUNT[slot].store(0, Ordering::Relaxed);
    }
    LAST_APPEND_MS.store(u64::MAX, Ordering::Relaxed);
    W_LAST_APPEND_MS.store(u64::MAX, Ordering::Relaxed);
    for slot in 0..SUB_BUCKETS {
        W_SLOT_BUCKET[slot].store(u64::MAX, Ordering::Relaxed);
        W_SLOT_COUNT[slot].store(0, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Both tests below mutate the same process-global signal statics. Rust
    // runs unit tests in parallel, so serialise them or they clobber each
    // other's LAST_APPEND_MS/counts and produce false failures.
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
        // bucket counts intact: the signal must expire on the staleness
        // check, not merely on a window rollover.
        CLOCK_OFFSET_MS.store(STALE_MS + 1, Ordering::Relaxed);
        assert!(
            !inserts_active(),
            "an idle engine must use the fast scan pool"
        );
        reset_for_test();
    }

    #[test]
    fn busy_stream_stays_active_just_after_window_rollover() {
        let _guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        reset_for_test();
        // A steady stream flowing through the end of a one-second
        // window: 55 appends at ~900 ms, then the window rolls over
        // and a single append lands just after it.  The old
        // single-bucket signal reset its count to 1 at the rollover
        // and reported idle mid-stream; the rolling window must still
        // see the stream (900 ms bucket is inside the last second).
        CLOCK_OFFSET_MS.store(900, Ordering::Relaxed);
        for _ in 0..(INSERT_STREAM_MIN + 5) {
            note_append();
        }
        assert!(inserts_active());
        CLOCK_OFFSET_MS.store(1005, Ordering::Relaxed);
        note_append();
        assert!(
            inserts_active(),
            "a stream straddling the window boundary must stay active"
        );
        // And once the stream stops, it expires: 1.6 s past the last
        // append the ORIGINAL 55-append bucket has also aged out of
        // the rolling window, so the stale check and the window agree.
        CLOCK_OFFSET_MS.store(1005 + STALE_MS + 1, Ordering::Relaxed);
        assert!(!inserts_active(), "a stopped stream must expire");
        reset_for_test();
    }

    #[test]
    fn forced_writer_active_override_on_and_off() {
        let _guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        reset_for_test();
        assert!(!writer_active(), "idle engine must not be writer-active");
        set_writer_active_forced_for_test(true);
        assert!(writer_active(), "forced override must report writer-active");
        set_writer_active_forced_for_test(false);
        assert!(!writer_active(), "cleared override must report idle again");
        reset_for_test();
        eprintln!("FORCED_WRITER N=2 on/off transitions verified");
    }

    #[test]
    fn writer_rows_signal_catches_batch_stream_below_statement_threshold() {
        let _guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        reset_for_test();
        // Below both thresholds: no writer stream.
        note_writer_rows(WRITER_ROWS_MIN - 1);
        assert!(!writer_active(), "999 rows/s must not trigger writer mode");
        // One batch1000-style append crosses the rows threshold while
        // the per-statement count (1 append) stays far below
        // INSERT_STREAM_MIN — exactly the batch1000-under-read-load
        // shape from the #45 re-measure (~48 statements/s).
        note_writer_rows(1);
        assert!(!inserts_active());
        assert!(writer_active(), "1000 rows/s must trigger writer mode");
        // Staleness: once the stream stops, the signal expires.
        CLOCK_OFFSET_MS.store(STALE_MS + 1, Ordering::Relaxed);
        assert!(!writer_active(), "a stopped writer stream must expire");
        reset_for_test();
    }
}
